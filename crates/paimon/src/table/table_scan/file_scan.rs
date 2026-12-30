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

//! File metadata planning before row selection and split packing.

use super::{
    read_all_manifest_entries, BucketSelector, CoreOptions, ManifestEntry, ManifestListSource,
    PaimonTableScan, RowRange, ScanSplitSelection, ScanStats, TableScan, TableScanKind,
};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy)]
pub(super) struct FileScanOptions {
    pub(super) skip_level0: bool,
    pub(super) only_read_real_buckets: bool,
}

/// A selected snapshot's filtered files, before split packing or row selection.
#[derive(Debug, Clone)]
pub struct FileScanPlan {
    files: Vec<ManifestEntry>,
    snapshot_id: Option<i64>,
}

impl FileScanPlan {
    pub fn files(&self) -> &[ManifestEntry] {
        &self.files
    }

    /// None for an empty table or a timestamp window with no selected snapshot.
    pub fn snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }
}

impl<'a> TableScan<'a> {
    /// Override file-level policies used by [`Self::plan`] and [`Self::plan_files`].
    /// Snapshot selection and whole-file metadata authorization are unchanged.
    /// Passing None for either filter keeps the batch scan policy for that filter.
    /// Unconfigured queries keep their normal merge-engine and deletion-vector
    /// policies. [`Self::plan_all`] disables the level-zero exclusion while
    /// preserving the configured bucket policy.
    pub fn with_file_filters(
        mut self,
        skip_level0: impl Into<Option<bool>>,
        only_read_real_buckets: impl Into<Option<bool>>,
    ) -> crate::Result<Self> {
        let TableScanKind::Paimon(scan) = &mut self.0 else {
            return Err(crate::Error::Unsupported {
                message: "File filters require a Paimon table".into(),
            });
        };
        let defaults = scan.batch_file_filters();
        scan.file_scan_options = Some(FileScanOptions {
            skip_level0: skip_level0.into().unwrap_or(defaults.skip_level0),
            only_read_real_buckets: only_read_real_buckets
                .into()
                .unwrap_or(defaults.only_read_real_buckets),
        });
        Ok(self)
    }

    /// Plan filtered, merged file entries without applying projections, LIMIT,
    /// row ranges, split distribution, or global-index selections.
    ///
    /// The independent policies match FileStoreScan: skipping level zero never
    /// changes whether pending buckets are visible. Metadata requires an
    /// unrestricted whole-table grant even when the row reader projects fields.
    /// By default include level zero and pending buckets; configured bucket
    /// exclusions also survive [`Self::with_scan_all_files`].
    pub async fn plan_files(&self) -> crate::Result<FileScanPlan> {
        let TableScanKind::Paimon(scan) = &self.0 else {
            return Err(crate::Error::Unsupported {
                message: "Format tables do not have Paimon manifest entries".into(),
            });
        };
        let filters = scan.file_scan_options.unwrap_or(FileScanOptions {
            skip_level0: false,
            only_read_real_buckets: scan.only_real_buckets(),
        });
        let scan = self.authorized_file_scan(filters).await?;
        let plan = scan
            .plan_file_entries(filters.skip_level0, filters.only_read_real_buckets)
            .await?;
        scan.check_planned_files().await?;
        Ok(plan)
    }

    /// Inclusive bounds of overlapping row-tracked files in row-ID order.
    /// Apply file filters before split packing, projection, row selection and LIMIT.
    pub async fn file_group_ranges(&self) -> crate::Result<Vec<RowRange>> {
        let plan = self.plan_files().await?;
        let groups =
            crate::table::source::merge_file_ranges(plan.files().iter().map(|entry| entry.file()))?;
        Ok(groups
            .into_iter()
            .map(|(start, end, _, _)| RowRange::new(start, end))
            .collect())
    }

    pub(super) async fn authorized_file_scan(
        &self,
        filters: FileScanOptions,
    ) -> crate::Result<PaimonTableScan<'a>> {
        let mut requested = self.clone();
        let TableScanKind::Paimon(scan) = &mut requested.0 else {
            unreachable!("file metadata planning only accepts Paimon tables")
        };
        scan.projected_read_field_ids = None;
        scan.row_ranges = None;
        // File plans ignore split distribution, but a physical bucket restricts the file set.
        scan.split_selection = scan.selected_bucket()?.map(|bucket| {
            Box::new(ScanSplitSelection {
                selected_bucket: Some(bucket),
                ..Default::default()
            })
        });
        // Preserve the effective raw-file policy for the shared merge-safe stats
        // rules. Raw defaults include L0 even when ordinary first-row reads do not.
        scan.file_scan_options = Some(filters);
        scan.limit = None;
        // Authorize before turning on trusted metadata-reader behavior.
        scan.scan_all_files = false;
        let authorized = requested.authorize_all_files().await?;
        let TableScanKind::Paimon(scan) = authorized.0 else {
            unreachable!("file metadata planning only accepts Paimon tables")
        };
        Ok(scan)
    }
}

impl PaimonTableScan<'_> {
    pub(super) fn batch_file_filters(&self) -> FileScanOptions {
        self.file_scan_options.unwrap_or_else(|| FileScanOptions {
            skip_level0: !self.scan_all_files
                && !self.is_streaming()
                && self.table.schema().batch_scan_skip_level_zero(),
            only_read_real_buckets: self.only_real_buckets()
                || self.table.schema().core_options().bucket() == crate::spec::POSTPONE_BUCKET,
        })
    }

    pub(super) async fn plan_file_entries(
        &self,
        skip_level0: bool,
        only_read_real_buckets: bool,
    ) -> crate::Result<FileScanPlan> {
        let options = self.table.schema().core_options();
        if !self.full_scan && options.has_incremental_scan() {
            let Some(incremental) = self.configured_incremental_scan().await? else {
                return Ok(FileScanPlan {
                    files: Vec::new(),
                    snapshot_id: None,
                });
            };
            // IncrementalDiffStartingScanner.scanPartitions lists the full end
            // state for a tag pair, including files shared with the start.
            let tag_window = options.incremental_to_auto_tag().is_some()
                || options.incremental_between()?.is_some();
            if let Some((_, end)) = incremental.diff_snapshots().filter(|_| tag_window) {
                let files = self
                    .read_file_entries(
                        ManifestListSource::Snapshot(end, None),
                        skip_level0,
                        only_read_real_buckets,
                    )
                    .await?;
                return Ok(FileScanPlan {
                    files,
                    snapshot_id: Some(end.id()),
                });
            }
            if let Some(end) = incremental.empty_event_end() {
                return Ok(FileScanPlan {
                    files: Vec::new(),
                    snapshot_id: Some(end),
                });
            }
            let (snapshot, lists) = incremental.selected_event_manifest_lists().await?;
            let files = self
                .read_file_entries(
                    ManifestListSource::IncrementalLists(lists),
                    skip_level0,
                    only_read_real_buckets,
                )
                .await?;
            return Ok(FileScanPlan {
                files,
                snapshot_id: Some(snapshot.id()),
            });
        }
        let (snapshot, since) = self.batch_snapshot().await?;
        let Some(snapshot) = snapshot else {
            return Ok(FileScanPlan {
                files: Vec::new(),
                snapshot_id: None,
            });
        };
        let files = self
            .read_file_entries(
                ManifestListSource::Snapshot(&snapshot, since),
                skip_level0,
                only_read_real_buckets,
            )
            .await?;
        Ok(FileScanPlan {
            files,
            snapshot_id: Some(snapshot.id()),
        })
    }

    async fn read_file_entries(
        &self,
        source: ManifestListSource<'_>,
        skip_level0: bool,
        only_read_real_buckets: bool,
    ) -> crate::Result<Vec<ManifestEntry>> {
        let options = CoreOptions::new(self.table.schema().options());
        let primary_key = !self.table.schema().primary_keys().is_empty();
        let data_predicates = if options.data_evolution_enabled() {
            Vec::new()
        } else {
            self.stats_pruning_predicates()
        };
        let key_predicates = self.key_stats_predicates(&data_predicates);
        let bucket_selector = self
            .bucket_predicate
            .as_ref()
            .map(|predicate| BucketSelector::new(&self.table, predicate))
            .transpose()?
            .flatten();
        let entries = read_all_manifest_entries(
            &self.table,
            source,
            skip_level0,
            !only_read_real_buckets,
            primary_key,
            self.partition_filter.as_ref(),
            &self.table.schema().partition_fields(),
            &data_predicates,
            &key_predicates,
            self.table.schema().id(),
            self.table.schema().fields(),
            &self.table.schema().trimmed_primary_keys(),
            bucket_selector.as_ref(),
            self.selected_bucket()?,
            None,
            None,
            options.manifest_sidecar_enabled(),
            options.scan_manifest_parallelism()?,
            &mut ScanStats::default(),
        )
        .await?;
        let mut files = Vec::with_capacity(entries.len());
        let mut schema_cache = HashMap::new();
        for entry in entries {
            if only_read_real_buckets && entry.bucket() < 0 {
                continue;
            }
            // Older-schema stats need the same field-id evolution as row scans.
            if entry.file().schema_id != self.table.schema().id()
                && !data_predicates.is_empty()
                && !super::data_file_matches_predicates_for_table(
                    &self.table,
                    entry.file(),
                    &data_predicates,
                    &key_predicates,
                    &mut schema_cache,
                )
                .await
            {
                continue;
            }
            files.push(entry);
        }
        Ok(files)
    }
}
