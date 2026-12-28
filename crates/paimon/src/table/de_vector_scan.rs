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

//! Plans global-index vector searches against one snapshot and resolves scalar pre-filters.

use crate::spec::{
    CoreOptions, GlobalIndexSearchMode, IndexManifest, IndexManifestEntry, Predicate,
    SCALAR_INDEX_MAX_SELECTION_RANGES,
};
use crate::table::bucket_filter::split_partition_and_data_predicates;
use crate::table::global_index_search_filter::matching_row_ids_for_filter;
use crate::table::partition_filter::PartitionFilter;
use crate::table::vector_scan::Scan;
use crate::table::Table;
use crate::vindex::vector_search_timing_enabled;
use roaring::RoaringTreemap;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A scalar vector pre-filter resolved once against one pinned snapshot.
///
/// Reusing this value avoids repeating the same scalar-index/table read for
/// every input batch of a lateral vector query.
#[derive(Debug, Clone)]
pub struct PreparedVectorSearchFilter {
    pub(super) table: super::SnapshotRead,
    include_row_ids: Arc<RoaringTreemap>,
}

impl PreparedVectorSearchFilter {
    pub fn table(&self) -> &Table {
        &self.table
    }

    pub fn snapshot(&self) -> Option<&crate::spec::Snapshot> {
        self.table.snapshot()
    }

    pub fn include_row_ids(&self) -> &Arc<RoaringTreemap> {
        &self.include_row_ids
    }
}

fn same_vector_search_table(left: &Table, right: &Table) -> bool {
    left.location().trim_end_matches('/') == right.location().trim_end_matches('/')
        && left.branch() == right.branch()
}

impl Table {
    /// Pin and reuse a scalar index answer when it is exact and covers every
    /// snapshot row. Returns `None` for unsupported or partially covered
    /// predicates without reading scalar data files.
    pub async fn try_prepare_indexed_vector_search_filter(
        &self,
        filter: Predicate,
    ) -> crate::Result<Option<PreparedVectorSearchFilter>> {
        self.prepare_indexed_filter_at(filter, None).await
    }

    pub(super) async fn prepare_indexed_filter_at(
        &self,
        filter: Predicate,
        selection: Option<super::ReadSnapshot>,
    ) -> crate::Result<Option<PreparedVectorSearchFilter>> {
        let core = CoreOptions::new(self.schema().options());
        core.ensure_read_authorized()?;
        if !core.data_evolution_enabled() {
            return Ok(None);
        }
        let mut scan = DeVectorScan::new(self, Some(&filter), None, None);
        scan.table.selection = selection;
        let plan = scan.plan().await?;
        if plan.skip_search {
            return Ok(Some(PreparedVectorSearchFilter {
                table: plan.table.with_snapshot(None),
                include_row_ids: Arc::new(RoaringTreemap::new()),
            }));
        }
        let Some(next_row_id) = plan.next_row_id.filter(|id| *id > 0) else {
            return Ok(None);
        };
        let table = &plan.table;
        let evaluation = super::de_vector_read::VectorSearchEvaluation {
            table: Some(table),
            file_io: table.file_io(),
            table_path: table.location(),
            table_options: table.schema().options(),
            schema_fields: table.schema().fields(),
            next_row_id: Some(next_row_id),
            filter: Some(&filter),
            row_range: None,
        };
        let mut leaves = Vec::new();
        crate::arrow::residual::collect_predicate_leaf_refs(&filter, &mut leaves);
        let field_ids = leaves
            .into_iter()
            .filter_map(|(column, _)| super::find_field_id_by_name(table.schema().fields(), column))
            .collect();
        if !super::de_vector_read::scalar_coverage_gaps(
            evaluation,
            &plan.index_entries,
            &field_ids,
            crate::spec::GlobalIndexSearchMode::Full,
            &[],
        )
        .is_empty()
        {
            return Ok(None);
        }
        let Some(scanner) =
            super::de_vector_read::scalar_filter_scanner(evaluation, &plan.index_entries)?
        else {
            return Ok(None);
        };
        let Some(ranges) = scanner
            .matching_exact_ranges(&filter, &[super::RowRange::new(0, next_row_id - 1)])
            .await?
        else {
            return Ok(None);
        };
        let include_row_ids = super::de_vector_read::scalar_row_ids(&ranges)?;
        Ok(Some(PreparedVectorSearchFilter {
            table: plan.table,
            include_row_ids: Arc::new(include_row_ids),
        }))
    }

    /// Resolve a scalar predicate once and pin all later vector-search/read
    /// stages to the same snapshot.
    pub async fn prepare_vector_search_filter(
        &self,
        filter: Predicate,
    ) -> crate::Result<PreparedVectorSearchFilter> {
        let options = CoreOptions::new(self.schema().options());
        options.ensure_read_authorized()?;
        let Some(snapshot) = crate::table::time_travel::resolve_snapshot(self).await? else {
            return Ok(PreparedVectorSearchFilter {
                table: super::SnapshotRead::new(self.clone()).with_snapshot(None),
                include_row_ids: Arc::new(RoaringTreemap::new()),
            });
        };
        let table = super::SnapshotRead::new(self.clone()).with_snapshot(Some(&snapshot));
        // The candidate scan uses the prefilter policy, while the captured table
        // retains its own options for subsequent reads.
        let mode = match options.scalar_prefilter_search_mode()? {
            GlobalIndexSearchMode::Fast => "fast",
            GlobalIndexSearchMode::Full => "full",
            GlobalIndexSearchMode::Detail => "detail",
        };
        // A batch scan fallback could widen FAST candidates beyond index coverage.
        let filter_table = table.copy_with_options(HashMap::from([
            ("scalar-index.search-mode".into(), mode.into()),
            (SCALAR_INDEX_MAX_SELECTION_RANGES.into(), "0".into()),
        ]));
        let filter_table = super::SnapshotRead::new(filter_table).with_snapshot(Some(&snapshot));
        let include_row_ids = matching_row_ids_for_filter(&filter_table, &filter, None).await?;
        Ok(PreparedVectorSearchFilter {
            table,
            include_row_ids: Arc::new(include_row_ids),
        })
    }
}

pub(super) struct DeVectorScan {
    pub(super) table: super::SnapshotRead,
    filter: Option<Predicate>,
    include_row_ids: Option<Arc<RoaringTreemap>>,
    prepared_filter: Option<PreparedVectorSearchFilter>,
}

impl DeVectorScan {
    pub(super) fn new(
        table: &Table,
        filter: Option<&Predicate>,
        include_row_ids: Option<&Arc<RoaringTreemap>>,
        prepared_filter: Option<&PreparedVectorSearchFilter>,
    ) -> Self {
        Self {
            table: super::SnapshotRead::new(table.clone()),
            filter: filter.cloned(),
            include_row_ids: include_row_ids.cloned(),
            prepared_filter: prepared_filter.cloned(),
        }
    }
}

/// One pinned snapshot, its index manifest and resolved row-ID filter.
/// Query vectors and search options belong to the reader, not to this plan.
#[derive(Clone)]
pub(super) struct DeVectorScanPlan {
    pub(super) table: super::SnapshotRead,
    pub(super) index_entries: Vec<IndexManifestEntry>,
    pub(super) include_row_ids: Option<Arc<RoaringTreemap>>,
    pub(super) filter: Option<Predicate>,
    pub(super) timing: Option<DeVectorScanTiming>,
    pub(super) next_row_id: Option<i64>,
    pub(super) skip_search: bool,
    /// Source metadata supplied by a transportable public plan.
    pub(super) source_splits: Option<Vec<crate::table::SearchScanSplit>>,
    pub(super) scalar_prefilter_ranges: Vec<crate::table::RowRange>,
}

impl DeVectorScanPlan {
    fn empty(table: super::SnapshotRead, timing: Option<DeVectorScanTiming>) -> Self {
        Self {
            table,
            skip_search: true,
            index_entries: Vec::new(),
            include_row_ids: None,
            filter: None,
            next_row_id: None,
            timing,
            source_splits: None,
            scalar_prefilter_ranges: vec![],
        }
    }
}

#[derive(Clone)]
pub(super) struct DeVectorScanTiming {
    pub(super) total_start: Instant,
    pub(super) setup: Duration,
    pub(super) snapshot: Duration,
    pub(super) manifest: Duration,
}

impl Scan for DeVectorScan {
    type Plan = DeVectorScanPlan;
    async fn plan(&self) -> crate::Result<DeVectorScanPlan> {
        self.plan_snapshot().await?.prune_indexes().await
    }
}

impl DeVectorScan {
    pub(super) async fn plan_snapshot(&self) -> crate::Result<DeVectorScanPlan> {
        let timing_enabled = vector_search_timing_enabled();
        let total_start = timing_enabled.then(Instant::now);
        // The builder target is authoritative for current auth/type policy.
        // A prepared filter only pins a snapshot and may carry older options.
        CoreOptions::new(self.table.schema().options()).ensure_read_authorized()?;
        if let Some(prepared) = self.prepared_filter.as_ref() {
            if !same_vector_search_table(&self.table, prepared.table()) {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Prepared vector search filter belongs to a different table: builder target is '{}@{}', prepared filter target is '{}@{}'",
                        self.table.location(),
                        self.table.branch(),
                        prepared.table().location(),
                        prepared.table().branch(),
                    ),
                    source: None,
                });
            }
        }
        // Check the pinned execution view as defense in depth before any fast
        // path returns data-derived row ids/scores outside TableScan/TableRead.
        let execution_table = self
            .prepared_filter
            .as_ref()
            .map(|p| &p.table)
            .unwrap_or(&self.table);
        let core = CoreOptions::new(execution_table.schema().options());
        core.ensure_read_authorized()?;
        let mut plan = DeVectorScanPlan::empty(
            execution_table.clone(),
            total_start.map(|total_start| DeVectorScanTiming {
                total_start,
                setup: total_start.elapsed(),
                snapshot: Duration::ZERO,
                manifest: Duration::ZERO,
            }),
        );

        if self
            .prepared_filter
            .as_ref()
            .is_some_and(|prepared| prepared.include_row_ids().is_empty())
        {
            return Ok(plan);
        }

        let snapshot_manager = execution_table.snapshot_manager();
        let snapshot_start = timing_enabled.then(Instant::now);
        let snapshot = execution_table.resolve_read_snapshot().await?;
        if let Some(timing) = &mut plan.timing {
            timing.snapshot = snapshot_start.map_or(Duration::ZERO, |start| start.elapsed());
        }
        let Some(snapshot) = snapshot else {
            return Ok(plan);
        };
        plan.table = execution_table.clone().with_snapshot(Some(&snapshot));
        plan.next_row_id = snapshot.next_row_id();

        plan.filter = self.filter.clone();
        plan.include_row_ids = if let Some(prepared) = self.prepared_filter.as_ref() {
            Some(Arc::clone(prepared.include_row_ids()))
        } else if let Some(include_row_ids) = self.include_row_ids.as_ref() {
            Some(Arc::clone(include_row_ids))
        } else {
            None
        };
        if plan
            .include_row_ids
            .as_ref()
            .is_some_and(|ids| ids.is_empty())
        {
            return Ok(plan);
        }

        let manifest_start = timing_enabled.then(Instant::now);
        plan.index_entries = match snapshot.index_manifest() {
            Some(index_manifest_name) => {
                let manifest_path = snapshot_manager.manifest_path(index_manifest_name);
                IndexManifest::read(execution_table.file_io(), &manifest_path).await?
            }
            None => Vec::new(),
        };
        if let Some(timing) = &mut plan.timing {
            timing.manifest = manifest_start.map_or(Duration::ZERO, |start| start.elapsed());
        }
        plan.skip_search = false;
        Ok(plan)
    }
}

pub(super) fn vector_entries(
    entries: &[IndexManifestEntry],
    field_id: i32,
) -> impl Iterator<Item = &IndexManifestEntry> {
    entries.iter().filter(move |e| {
        e.kind == crate::spec::FileKind::Add
            && crate::vindex::is_vindex_index_type(&e.index_file.index_type)
            && e.index_file
                .global_index_meta
                .as_ref()
                .is_some_and(|m| m.index_field_id == field_id)
    })
}

impl DeVectorScanPlan {
    pub(super) fn metric_source(&self, column: &str) -> crate::Result<Option<IndexManifestEntry>> {
        use super::centroid_index::{Descriptor, Role};
        let Some(field) = super::find_field_id_by_name(self.table.schema().fields(), column) else {
            return Ok(None);
        };
        for entry in vector_entries(&self.index_entries, field) {
            if let Some(desc) = Descriptor::parse(&entry.index_file)? {
                if !matches!(desc.role, Role::Router(n) if n > 0) {
                    continue;
                }
            }
            return Ok(Some(entry.clone()));
        }
        Ok(None)
    }

    pub(super) async fn prune_indexes(mut self) -> crate::Result<Self> {
        if let Some(filter) = &self.filter {
            let (partition, _) = split_partition_and_data_predicates(
                filter.clone(),
                self.table.schema().fields(),
                self.table.schema().partition_keys(),
            );
            if let Some(partition) = partition {
                let fields = self.table.schema().partition_fields();
                let partition = PartitionFilter::from_predicate(partition, &fields);
                let mut entries = Vec::with_capacity(self.index_entries.len());
                for entry in self.index_entries {
                    if partition.matches_entry(&entry.partition)? {
                        entries.push(entry);
                    }
                }
                self.index_entries = entries;
            }
            self.index_entries = super::global_index_schema::GlobalIndexSchema::new(&self.table)
                .filter_entries(self.index_entries, std::slice::from_ref(filter))
                .await;
        }
        Ok(self)
    }
}

#[cfg(test)]
mod tests;
