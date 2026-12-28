// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::{PaimonTableScan, PartitionFilter, Plan, ScanTable};
use crate::spec::PartitionEntry;
use crate::table::{system_table::branch_scan::branch_pair, ReadSnapshot};
use crate::Result;
use std::collections::HashSet;
use std::sync::Arc;

pub(super) struct BatchBranches<'a> {
    scans: [PaimonTableScan<'a>; 2],
    current: String,
    preferred: Vec<PartitionEntry>,
    fallback: Vec<PartitionEntry>,
}

impl<'a> PaimonTableScan<'a> {
    pub(super) fn reads_branches(&self) -> bool {
        let options = self.table.schema().options();
        !self.scan_all_files
            && !self.is_streaming()
            && (options.contains_key("scan.primary-branch")
                || options.contains_key("scan.fallback-branch"))
    }

    pub(super) async fn batch_branches(&self) -> Result<Option<BatchBranches<'a>>> {
        let Some(pair) = branch_pair(&self.table, self.snapshot.as_ref()).await? else {
            return Ok(None);
        };
        self.validate_read_options()?;
        if self.global_index_result().is_some()
            || self.row_position_selection().is_some()
            || self.chunk_shuffle().is_some()
        {
            return Err(crate::Error::Unsupported {
                message:
                    "Branch scans cannot use precomputed indexes, row positions or chunk shuffle"
                        .into(),
            });
        }
        let mut scans = pair.map(|(table, snapshot)| Self {
            table: ScanTable::Owned(Arc::new(table)),
            snapshot,
            ..self.clone()
        });
        for scan in &mut scans {
            scan.validate_read_options()?;
            if !scan.full_scan && scan.table.schema().core_options().has_incremental_scan() {
                return Err(crate::Error::Unsupported {
                    message: "Branch scans require snapshot reads".into(),
                });
            }
            // Partition listing and split planning must see the same snapshot.
            if scan.snapshot.is_none() {
                let head = scan.table.resolve_read_snapshot().await?;
                scan.snapshot = Some(ReadSnapshot::new(head.as_ref()));
            }
            if scan
                .snapshot
                .as_ref()
                .and_then(ReadSnapshot::snapshot)
                .is_some()
                && scan.table.schema().fields() != self.table.schema().fields()
            {
                return Err(crate::Error::Unsupported {
                    message: "Branch scans require matching fields and field IDs".into(),
                });
            }
        }
        let (preferred, mut fallback) =
            tokio::try_join!(scans[0].owned_partitions(), scans[1].owned_partitions())?;
        let owned: HashSet<_> = preferred
            .iter()
            .map(|entry| entry.partition.to_serialized_bytes())
            .collect();
        fallback.retain(|entry| !owned.contains(&entry.partition.to_serialized_bytes()));
        Ok(Some(BatchBranches {
            scans,
            current: self.table.branch().to_owned(),
            preferred,
            fallback,
        }))
    }

    async fn owned_partitions(&self) -> Result<Vec<PartitionEntry>> {
        // Data predicates can prune every file without changing partition ownership.
        let mut listing = self.clone();
        listing.data_predicates.clear();
        listing.bucket_predicate = None;
        listing.row_ranges = None;
        listing.limit = None;
        listing
            .partition_entries(self.partition_file_filters())
            .await
    }
}

impl BatchBranches<'_> {
    pub(super) fn entries(mut self) -> Vec<PartitionEntry> {
        self.preferred.extend(self.fallback);
        self.preferred
    }

    pub(super) async fn plan(self) -> Result<Plan> {
        let [first, mut second] = self.scans;
        let mut splits = Vec::new();
        let has_fallback = !self.fallback.is_empty();
        if has_fallback {
            let partitions = self
                .fallback
                .into_iter()
                .map(|e| e.partition.to_serialized_bytes())
                .collect();
            second.partition_filter = Some(PartitionFilter::from_partition_set(
                partitions,
                &second.table.schema().partition_fields(),
            )?);
        }
        for scan in std::iter::once(first).chain(has_fallback.then_some(second)) {
            let mut planned = scan.plan().await?.into_splits();
            if scan.table.branch() != self.current {
                let source = Arc::new((scan.table.branch().to_owned(), scan.table.schema().id()));
                for split in &mut planned {
                    split.read_branch = Some(source.clone());
                }
            }
            splits.extend(planned);
        }
        Ok(Plan::new(splits))
    }
}
