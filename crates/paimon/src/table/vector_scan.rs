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

//! Vector search planning contract, shared by DE and primary-key scans.

use std::future::Future;
use std::sync::Arc;

use roaring::RoaringTreemap;

use crate::spec::{CoreOptions, Predicate, Snapshot};
use crate::table::de_vector_scan::{DeVectorScan, PreparedVectorSearchFilter};
use crate::table::pk_vector_scan::{PkVectorScan, PkVectorScanPlan};
use crate::table::vector_search_common::{
    targets_primary_key_column, validate_global_vector_index_types,
};
use crate::table::SearchScanSplit;
use crate::table::{find_field_id_by_name, BucketVectorSearchSplit, RowRange, Table};
use std::collections::{HashMap, HashSet};

/// Resolve one snapshot and the work a vector reader will consume.
///
/// The associated plan keeps global row IDs and physical bucket positions in
/// separate types. A reader cannot accidentally consume another route's plan.
pub(super) trait Scan: Sync {
    type Plan;

    fn plan(&self) -> impl Future<Output = crate::Result<Self::Plan>> + Send;
}

/// Snapshot and source work shared by single-query and batch readers.
///
/// A plan is ordinary transportable data. Query vectors, filters, options,
/// authorization and filesystem handles belong to the reader that consumes it.
#[derive(Clone, Debug, serde::Serialize)]
pub struct VectorScanPlan {
    snapshot: Option<Snapshot>,
    pub(super) splits: Vec<SearchScanSplit>,
    /// DE range scans select different sources from ordinary Top-K scans.
    #[serde(skip_serializing_if = "Option::is_none")]
    planned_for_range: Option<bool>,
    /// Only `new` marks caller-supplied splits. Legacy plans omit both markers.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    explicit_splits: bool,
    /// Raw work added solely to cover gaps in the scalar indexes.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    scalar_prefilter_ranges: Vec<RowRange>,
}

impl VectorScanPlan {
    /// Construct a plan from authoritative source work. No table, snapshot
    /// manager or index manifest is consulted. `None` denotes an empty table.
    pub fn new(snapshot: Option<Snapshot>, splits: Vec<SearchScanSplit>) -> crate::Result<Self> {
        let mut plan = Self::from_splits(snapshot, splits)?;
        plan.explicit_splits = true;
        Ok(plan)
    }

    fn from_splits(
        snapshot: Option<Snapshot>,
        splits: Vec<SearchScanSplit>,
    ) -> crate::Result<Self> {
        if snapshot.is_none() && !splits.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: "A vector source plan without a snapshot must be empty".into(),
                source: None,
            });
        }
        let primary_key = splits
            .iter()
            .any(|source| matches!(source, SearchScanSplit::PrimaryKey { .. }));
        if primary_key
            && splits
                .iter()
                .any(|source| !matches!(source, SearchScanSplit::PrimaryKey { .. }))
        {
            return Err(crate::Error::DataInvalid {
                message: "A vector source plan cannot mix global row IDs and primary-key positions"
                    .into(),
                source: None,
            });
        }
        if !primary_key {
            super::search_scan_split::global_entries_from_splits(&splits, false)?;
        }
        if let Some(snapshot) = &snapshot {
            for split in &splits {
                if let SearchScanSplit::PrimaryKey { data_split, .. } = split {
                    if data_split.snapshot_id() != 0 && data_split.snapshot_id() != snapshot.id() {
                        return Err(crate::Error::DataInvalid {
                            message: "Primary-key vector split belongs to another snapshot".into(),
                            source: None,
                        });
                    }
                }
            }
        }
        Ok(Self {
            snapshot,
            splits,
            planned_for_range: None,
            explicit_splits: false,
            scalar_prefilter_ranges: vec![],
        })
    }

    pub(super) fn validate_de_search(&self, range: bool) -> crate::Result<()> {
        match self.planned_for_range {
            Some(planned) if planned != range => Err(crate::Error::ConfigInvalid {
                message: "Cannot reuse a DE vector scan plan across Top-K and range searches. Configure with_distance_range before new_scan and replan".into(),
            }),
            None if range && !self.explicit_splits => Err(crate::Error::ConfigInvalid {
                message: "An unmarked DE vector scan plan may omit unindexed rows. Configure with_distance_range before new_scan and replan".into(),
            }),
            _ => Ok(()),
        }
    }

    /// The complete snapshot captured by planning, including retained tags.
    pub fn snapshot(&self) -> Option<&Snapshot> {
        self.snapshot.as_ref()
    }

    /// The exact sources selected by the planner. An empty or restricted list
    /// never causes the reader to discover additional index or raw sources.
    pub fn splits(&self) -> &[SearchScanSplit] {
        &self.splits
    }

    /// Mark raw ranges used only for scalar filtering when reconstructing an explicit plan.
    pub fn with_scalar_prefilter_ranges(mut self, ranges: Vec<RowRange>) -> Self {
        self.scalar_prefilter_ranges = super::merge_row_ranges(ranges);
        self
    }

    pub fn scalar_prefilter_ranges(&self) -> &[RowRange] {
        &self.scalar_prefilter_ranges
    }

    fn raw_ranges(&self) -> impl Iterator<Item = &[RowRange]> {
        self.splits.iter().filter_map(|split| match split {
            SearchScanSplit::Raw { row_ranges, .. } => Some(row_ranges.as_slice()),
            _ => None,
        })
    }

    /// Attach the plan's scalar-only work to its raw splits before editing or redistribution.
    pub fn raw_split_prefilters(&self) -> Vec<Vec<RowRange>> {
        if self.scalar_prefilter_ranges.is_empty() {
            return vec![Vec::new(); self.raw_ranges().count()];
        }
        self.raw_ranges()
            .map(|ranges| {
                super::row_id_predicate::intersect_sorted_ranges(
                    &super::merge_row_ranges(ranges.to_vec()),
                    &self.scalar_prefilter_ranges,
                )
            })
            .collect()
    }

    /// Rebuild a plan after raw splits have been edited, reordered or combined.
    /// A row requested for scoring by any split must still be scored.
    pub fn with_raw_split_prefilters(
        mut self,
        prefilters: Vec<Vec<RowRange>>,
    ) -> crate::Result<Self> {
        use super::source::exclude_row_ranges;

        if prefilters.len() != self.raw_ranges().count() {
            return Err(crate::Error::DataInvalid {
                message: "Expected one prefilter list per raw vector split".into(),
                source: None,
            });
        }
        let mut raw = Vec::new();
        let mut scoring = Vec::new();
        for (ranges, prefilter) in self.raw_ranges().zip(prefilters) {
            raw.extend_from_slice(ranges);
            scoring.extend(exclude_row_ranges(ranges, &prefilter));
        }
        self.scalar_prefilter_ranges = exclude_row_ranges(&raw, &scoring);
        Ok(self)
    }

    pub fn snapshot_id(&self) -> Option<i64> {
        self.snapshot.as_ref().map(Snapshot::id)
    }
}

impl<'de> serde::Deserialize<'de> for VectorScanPlan {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        struct Sources {
            snapshot: Option<Snapshot>,
            splits: Vec<SearchScanSplit>,
            #[serde(default)]
            planned_for_range: Option<bool>,
            #[serde(default)]
            explicit_splits: bool,
            #[serde(default)]
            scalar_prefilter_ranges: Vec<RowRange>,
        }
        let Sources {
            snapshot,
            splits,
            planned_for_range,
            explicit_splits,
            scalar_prefilter_ranges,
        } = <Sources as serde::Deserialize>::deserialize(deserializer)?;
        if explicit_splits && planned_for_range.is_some() {
            return Err(serde::de::Error::custom(
                "A vector plan cannot be both planner-generated and an explicit split list",
            ));
        }
        let mut plan = Self::from_splits(snapshot, splits).map_err(serde::de::Error::custom)?;
        plan.explicit_splits = explicit_splits;
        plan.planned_for_range = planned_for_range;
        plan.scalar_prefilter_ranges = super::merge_row_ranges(scalar_prefilter_ranges);
        Ok(plan)
    }
}

async fn primary_key_sources(
    table: &Table,
    context: &PlanContext,
    plan: &PkVectorScanPlan,
) -> crate::Result<Vec<SearchScanSplit>> {
    let selected =
        super::pk_vector_read::filtered_row_ranges(table, context.filter.as_ref(), plan).await?;
    plan.splits
        .iter()
        .enumerate()
        .map(|(index, split)| {
            let payloads = plan
                .payloads
                .get(&(
                    split.data_split.partition().to_serialized_bytes(),
                    split.data_split.bucket(),
                ))
                .into_iter()
                .flatten()
                .filter(|payload| {
                    split.ann_segments.iter().any(|segment| {
                        let location = super::index_file_path::IndexFileLocation::BucketLocal {
                            table_path: table.location(),
                            bucket_path: split.data_split.bucket_path(),
                            index_file_in_data_file_dir: table
                                .schema()
                                .core_options()
                                .index_file_in_data_file_dir(),
                        };
                        segment.path
                            == location
                                .resolve(&payload.file_name, payload.external_path.as_deref())
                    })
                })
                .cloned()
                .collect();
            let covered = split
                .ann_segments
                .iter()
                .flat_map(|segment| segment.source_meta.source_files())
                .map(|file| file.file_name())
                .collect::<HashSet<_>>();
            Ok(SearchScanSplit::PrimaryKey {
                data_split: split.data_split.clone(),
                payloads,
                uncovered_data_files: split
                    .active_files
                    .iter()
                    .filter(|file| !covered.contains(file.file_name.as_str()))
                    .map(|file| file.file_name.clone())
                    .collect(),
                row_ranges_by_file: selected
                    .as_ref()
                    .map(|ranges| ranges[index].clone())
                    .unwrap_or_default(),
            })
        })
        .collect()
}

/// Validated reader/scan configuration. This is never part of a source plan.
#[derive(Clone)]
pub(super) struct PlanContext {
    pub(super) column: String,
    pub(super) filter: Option<Predicate>,
    pub(super) include_row_ids: Option<Arc<RoaringTreemap>>,
    pub(super) row_range: Option<RowRange>,
    pub(super) prepared_snapshot: Option<Option<Snapshot>>,
}

impl PlanContext {
    pub(super) fn new(
        table: &Table,
        column: &str,
        filter: Option<&Predicate>,
        include_row_ids: Option<&Arc<RoaringTreemap>>,
        row_range: Option<&RowRange>,
        prepared: Option<&PreparedVectorSearchFilter>,
    ) -> crate::Result<Self> {
        let core = CoreOptions::new(table.schema().options());
        core.ensure_read_authorized()?;
        if let Some(prepared) = prepared {
            if table.location().trim_end_matches('/')
                != prepared.table().location().trim_end_matches('/')
                || table.branch() != prepared.table().branch()
            {
                return Err(crate::Error::DataInvalid {
                    message: "Prepared vector search filter belongs to a different table"
                        .to_string(),
                    source: None,
                });
            }
            CoreOptions::new(prepared.table().schema().options()).ensure_read_authorized()?;
        }
        if column.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "Vector column must be set via with_vector_column()".to_string(),
            });
        }
        if row_range.is_some_and(|r| r.from() < 0) {
            return Err(crate::Error::ConfigInvalid {
                message: "Global row IDs must be nonnegative".into(),
            });
        }
        if targets_primary_key_column(table, column)
            && (row_range.is_some() || include_row_ids.is_some() || prepared.is_some())
        {
            return Err(crate::Error::DataInvalid {
                message: "global row-ID filters cannot be applied to primary-key file positions; use with_filter()".to_string(), source: None,
            });
        }
        Ok(Self {
            column: column.to_string(),
            filter: filter.cloned(),
            row_range: row_range.cloned(),
            include_row_ids: prepared
                .map(PreparedVectorSearchFilter::include_row_ids)
                .or(include_row_ids)
                .cloned(),
            prepared_snapshot: prepared.map(|filter| filter.snapshot().cloned()),
        })
    }
}

/// Creates query-independent plans for DE or primary-key vector search.
pub struct VectorScan {
    pub(super) table: Table,
    context: PlanContext,
    scan: VectorScanKind,
    options: HashMap<String, String>,
    range_search: bool,
}

enum VectorScanKind {
    DataEvolution(Box<DeVectorScan>),
    PrimaryKey(Box<PkVectorScan>),
}

impl VectorScan {
    pub(super) fn new(
        table: &Table,
        column: &str,
        filter: Option<&Predicate>,
        include_row_ids: Option<&Arc<RoaringTreemap>>,
        row_range: Option<&RowRange>,
        prepared: Option<&PreparedVectorSearchFilter>,
    ) -> crate::Result<Self> {
        let context =
            PlanContext::new(table, column, filter, include_row_ids, row_range, prepared)?;
        let core = CoreOptions::new(table.schema().options());
        let scan = if targets_primary_key_column(table, column) {
            let column = core.single_vector_index_column()?;
            let field_id =
                find_field_id_by_name(table.schema().fields(), &column).ok_or_else(|| {
                    crate::Error::DataInvalid {
                        message: format!("PK-vector column '{column}' not found in schema"),
                        source: None,
                    }
                })?;
            VectorScanKind::PrimaryKey(Box::new(PkVectorScan::new(
                table,
                field_id,
                filter.cloned(),
            )))
        } else {
            VectorScanKind::DataEvolution(Box::new(DeVectorScan::new(
                table,
                filter,
                include_row_ids,
                prepared,
            )))
        };
        Ok(Self {
            table: table.clone(),
            context,
            scan,
            options: HashMap::new(),
            range_search: false,
        })
    }

    pub(super) fn with_selection(mut self, head: Option<super::ReadSnapshot>) -> Self {
        match &mut self.scan {
            VectorScanKind::DataEvolution(scan) => scan.table.selection = head,
            VectorScanKind::PrimaryKey(scan) => scan.table.selection = head,
        }
        self
    }

    pub(super) fn with_options(
        mut self,
        options: &HashMap<String, String>,
        range_search: bool,
    ) -> Self {
        self.range_search = range_search;
        self.options = if range_search {
            super::vector_search_common::range_search_options(
                self.table.schema().options(),
                options,
            )
        } else {
            options.clone()
        };
        self
    }

    pub async fn plan(&self) -> crate::Result<VectorScanPlan> {
        if self.range_search {
            super::vector_search_common::validate_range_scan_options(
                &self.table,
                &self.options,
                self.context.prepared_snapshot.is_some(),
            )?;
        }
        match &self.scan {
            VectorScanKind::DataEvolution(scan) => {
                let plan = scan.plan().await?;
                if let Some(field_id) =
                    find_field_id_by_name(plan.table.schema().fields(), &self.context.column)
                {
                    validate_global_vector_index_types(
                        &plan.index_entries,
                        field_id,
                        &self.context.column,
                    )?;
                }
                let snapshot = plan.table.snapshot().cloned();
                let (splits, scalar_prefilter_ranges) = if plan.skip_search {
                    (vec![], vec![])
                } else {
                    super::search_scan_split::global_search_splits(
                        &plan.table,
                        &plan.index_entries,
                        &self.context.column,
                        // Range reads resolve scalar predicates directly against
                        // each vector source and need no scalar coverage fallback.
                        self.context.filter.as_ref().filter(|_| !self.range_search),
                        &self.options,
                        false,
                    )
                    .await?
                };
                let mut sources = VectorScanPlan::from_splits(snapshot, splits)?;
                sources.planned_for_range = Some(self.range_search);
                sources.scalar_prefilter_ranges = scalar_prefilter_ranges;
                Ok(sources)
            }
            VectorScanKind::PrimaryKey(scan) => {
                let plan = scan.plan().await?;
                let splits = primary_key_sources(&self.table, &self.context, &plan).await?;
                VectorScanPlan::from_splits(plan.snapshot, splits)
            }
        }
    }

    /// Adapt Java bucket work to the same transportable source plan. A positive
    /// bucket snapshot ID is loaded directly. Unversioned buckets capture the
    /// scan's configured snapshot once here; the returned plan never follows latest.
    pub async fn plan_from_bucket_splits(
        &self,
        splits: Vec<BucketVectorSearchSplit>,
    ) -> crate::Result<VectorScanPlan> {
        let VectorScanKind::PrimaryKey(scan) = &self.scan else {
            return Err(crate::Error::DataInvalid {
                message: "bucket splits require a primary-key vector scan".into(),
                source: None,
            });
        };
        // Preserve manifest-form payload metadata beside the canonical bucket
        // assembler's validated segments, so the resulting plan is transportable.
        let payloads = splits
            .iter()
            .map(|split| {
                let key = (
                    split.data_split().partition().to_serialized_bytes(),
                    split.data_split().bucket(),
                );
                let files = split
                    .payload_files()
                    .iter()
                    .map(|payload| crate::spec::IndexFileMeta {
                        index_type: payload.index_type().to_string(),
                        file_name: payload.file_name().to_string(),
                        file_size: payload.file_size(),
                        row_count: payload.row_count(),
                        deletion_vectors_ranges: payload.deletion_vectors_ranges().cloned(),
                        external_path: payload.external_path().map(str::to_string),
                        global_index_meta: Some(payload.global_index_meta().clone()),
                    })
                    .collect();
                (key, files)
            })
            .collect();
        let mut plan = scan.plan_for_bucket_vector_splits(splits)?;
        plan.payloads = payloads;
        let snapshot = match scan
            .table
            .snapshot()
            .filter(|snapshot| snapshot.id() == plan.snapshot_id)
        {
            Some(snapshot) => snapshot.clone(),
            None if plan.snapshot_id == 0 => {
                scan.table.resolve_read_snapshot().await?.ok_or_else(|| {
                    crate::Error::DataInvalid {
                        message: "Bucket search sources require a captured table snapshot".into(),
                        source: None,
                    }
                })?
            }
            None => {
                self.table
                    .snapshot_manager()
                    .get_snapshot(plan.snapshot_id)
                    .await?
            }
        };
        let sources = primary_key_sources(&self.table, &self.context, &plan).await?;
        VectorScanPlan::from_splits(Some(snapshot), sources)
    }
}
