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

//! Global-index selections shared by searches and table scans.

pub use super::pk_search_position::PrimaryKeySearchPosition;
use super::{merge_row_ranges, DataSplit, Plan, RowRange, Table};
use crate::table::pk_vector_indexed_split_read::PkVectorIndexedSplit;
use crate::table::pk_vector_orchestrator::{
    build_indexed_splits, PkVectorCandidate, PkVectorSearchSplit,
};
use crate::vector_search::ScoredRowIds;
use crate::vindex::pkvector::metric::VectorSearchMetric;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

mod read;
pub use read::GlobalIndexResultReadBuilder;

/// File positions and snapshot IDs are scoped to one table branch. Preserve
/// that identity across worker transport without serializing a live reader.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct PhysicalSource {
    location: String,
    branch: String,
}

impl PhysicalSource {
    fn new(table: &Table) -> Self {
        Self {
            location: table.location().trim_end_matches('/').to_owned(),
            branch: table.branch().to_owned(),
        }
    }

    pub(super) fn matches(&self, table: &Table) -> bool {
        self.location == table.location().trim_end_matches('/') && self.branch == table.branch()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum GlobalIndexSelection {
    RowRanges(Vec<RowRange>),
    ScoredRowIds(ScoredRowIds),
    Splits {
        splits: Vec<DataSplit>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<PhysicalSource>,
        positions: Option<Vec<PrimaryKeySearchPosition>>,
        // Public cosine scores can round distinct distances to the same value.
        // Keep raw distances for a subsequent physical route ranking.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cosine_distances: Option<Vec<f32>>,
    },
}

/// Context retained only by table searches, for ranked reads without re-searching.
#[derive(Debug, Clone)]
struct IndexReadContext {
    table: Arc<super::SnapshotRead>,
    vector_column: Option<String>,
}

/// An evaluated global-index selection, accepted directly by table scans.
///
/// Data Evolution results address stable global row IDs. Primary-key results
/// retain physical splits and their source snapshot, as in Java's
/// `GlobalIndexSplitResult`. Table searches also retain the context needed by
/// [`new_read_builder`](Self::new_read_builder) to read rows in relevance order.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalIndexResult {
    selection: GlobalIndexSelection,
    snapshot_id: Option<i64>,
    // Transport selection metadata only. Workers supply their own table and read grants.
    #[serde(skip)]
    read_context: Option<IndexReadContext>,
}

impl GlobalIndexResult {
    pub fn from_row_ranges(ranges: Vec<RowRange>) -> Self {
        Self {
            selection: GlobalIndexSelection::RowRanges(merge_row_ranges(ranges)),
            snapshot_id: None,
            read_context: None,
        }
    }

    /// Turn compressed global row IDs into a scan selection without expanding individual rows.
    pub fn from_bitmap(bitmap: &roaring::RoaringTreemap) -> crate::Result<Self> {
        if bitmap.max().is_some_and(|id| id > i64::MAX as u64) {
            return Err(crate::Error::DataInvalid {
                message: "Global row ID exceeds i64".into(),
                source: None,
            });
        }
        Ok(Self::from_row_ranges(
            super::global_index_scanner::bitmap_to_ranges(bitmap),
        ))
    }

    pub fn from_scored_row_ids(hits: ScoredRowIds) -> Self {
        Self {
            selection: GlobalIndexSelection::ScoredRowIds(hits),
            snapshot_id: None,
            read_context: None,
        }
    }

    pub fn from_splits(snapshot_id: Option<i64>, splits: Vec<DataSplit>) -> Self {
        Self {
            selection: GlobalIndexSelection::Splits {
                splits,
                source: None,
                positions: None,
                cosine_distances: None,
            },
            snapshot_id,
            read_context: None,
        }
    }

    pub(super) fn from_row_ids(
        table: Arc<super::SnapshotRead>,
        vector_column: String,
        hits: ScoredRowIds,
    ) -> Self {
        let snapshot_id = table.snapshot().map(|snapshot| snapshot.id());
        Self {
            snapshot_id,
            selection: GlobalIndexSelection::ScoredRowIds(hits),
            read_context: Some(IndexReadContext {
                table,
                vector_column: Some(vector_column),
            }),
        }
    }

    pub(super) fn from_global_search(table: Arc<super::SnapshotRead>, hits: ScoredRowIds) -> Self {
        let snapshot_id = table.snapshot().map(|snapshot| snapshot.id());
        Self {
            snapshot_id,
            selection: GlobalIndexSelection::ScoredRowIds(hits),
            read_context: Some(IndexReadContext {
                table,
                vector_column: None,
            }),
        }
    }

    pub(super) fn from_full_text_primary_key(
        table: Arc<super::SnapshotRead>,
        snapshot_id: i64,
        candidates: Vec<super::pk_full_text_read::PrimaryKeyFullTextCandidate>,
        source_splits: &[super::pk_full_text_scan::PrimaryKeyFullTextSearchSplit],
    ) -> crate::Result<Self> {
        let positions = candidates
            .iter()
            .map(PrimaryKeySearchPosition::from_full_text_candidate)
            .collect::<crate::Result<_>>()?;
        let splits =
            super::pk_full_text_read::build_full_text_indexed_splits(candidates, source_splits)?;
        Self::from_indexed_splits(Some(table), snapshot_id, positions, splits, None, None)
    }

    pub(super) fn from_primary_key(
        table: Arc<Table>,
        snapshot_id: i64,
        candidates: Vec<PkVectorCandidate>,
        source_splits: &[PkVectorSearchSplit],
        metric: VectorSearchMetric,
    ) -> crate::Result<Self> {
        let positions = candidates
            .iter()
            .map(|c| {
                PrimaryKeySearchPosition::from_vector_candidate(
                    c,
                    metric.distance_to_score(c.distance),
                )
            })
            .collect::<crate::Result<_>>()?;
        let distances = (metric == VectorSearchMetric::Cosine)
            .then(|| candidates.iter().map(|c| c.distance).collect());
        let splits = build_indexed_splits(candidates, source_splits, metric)?;
        Self::from_indexed_splits(
            Some(Arc::new(super::SnapshotRead::new(table))),
            snapshot_id,
            positions,
            splits,
            distances,
            None,
        )
    }

    pub(super) fn physical_source(&self) -> Option<&PhysicalSource> {
        match &self.selection {
            GlobalIndexSelection::Splits { source, .. } => source.as_ref(),
            _ => None,
        }
    }

    pub(super) fn cosine_distances(&self) -> Option<&[f32]> {
        match &self.selection {
            GlobalIndexSelection::Splits {
                cosine_distances, ..
            } => cosine_distances.as_deref(),
            _ => None,
        }
    }

    pub(super) fn from_indexed_splits(
        table: Option<Arc<super::SnapshotRead>>,
        snapshot_id: i64,
        positions: Vec<PrimaryKeySearchPosition>,
        splits: Vec<PkVectorIndexedSplit>,
        cosine_distances: Option<Vec<f32>>,
        inherited_source: Option<&PhysicalSource>,
    ) -> crate::Result<Self> {
        let source = inherited_source
            .cloned()
            .or_else(|| table.as_ref().map(|t| PhysicalSource::new(t)));
        let splits = splits
            .into_iter()
            .map(|selected| {
                let split = selected.split.with_selected_row_ranges(selected.row_ranges);
                match selected.scores {
                    Some(scores) => split.with_scores(scores),
                    None => Ok(split),
                }
            })
            .collect::<crate::Result<Vec<_>>>()?;
        #[cfg(feature = "internal-api")]
        let splits = {
            let mut splits = splits;
            if let Some(table) = &table {
                super::internal::capture_split_schema(table.schema(), &mut splits)?;
            }
            splits
        };
        Ok(Self {
            selection: GlobalIndexSelection::Splits {
                splits,
                source,
                positions: Some(positions),
                cosine_distances,
            },
            snapshot_id: (snapshot_id != 0).then_some(snapshot_id),
            read_context: table.map(|table| IndexReadContext {
                table,
                vector_column: None,
            }),
        })
    }

    /// Source snapshot, or `None` when no snapshot was supplied or resolved.
    pub fn snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }

    /// Captured read context for scored rows, when available.
    pub fn read_snapshot(&self) -> Option<&super::ReadSnapshot> {
        self.source_read()?.selection.as_ref()
    }

    pub(super) fn source_read(&self) -> Option<&super::SnapshotRead> {
        self.read_context
            .as_ref()
            .map(|context| context.table.as_ref())
    }

    /// Snapshot IDs are local to a branch. Only live results can prove a shared origin.
    pub(super) fn shares_read_context(&self, other: &Self) -> bool {
        let (Some(left), Some(right)) = (self.source_read(), other.source_read()) else {
            return false;
        };
        // A primary-key hit already carries its physical file and snapshot ID.
        // Global IDs must also refer to the same captured snapshot selection.
        ((self.is_split_result() && other.is_split_result())
            || (left.selection.is_some()
                && right.selection.is_some()
                && left.snapshot() == right.snapshot()))
            && self.snapshot_id == other.snapshot_id
            && left.identifier() == right.identifier()
            && left.location() == right.location()
            && left.file_io().shares_backend(right.file_io())
            && left.branch() == right.branch()
            && left.schema() == right.schema()
    }

    /// Source table retained by a search. External selections have no read context.
    pub fn table(&self) -> Option<&Table> {
        self.read_context
            .as_ref()
            .map(|context| context.table.table.as_ref())
    }

    /// Number of selected rows (a lower bound for splits with unknown row counts).
    pub fn len(&self) -> usize {
        match &self.selection {
            GlobalIndexSelection::RowRanges(ranges) => {
                ranges.iter().fold(0usize, |count, range| {
                    count.saturating_add(
                        usize::try_from(i128::from(range.to()) - i128::from(range.from()) + 1)
                            .unwrap_or(usize::MAX),
                    )
                })
            }
            GlobalIndexSelection::ScoredRowIds(hits) => hits.len(),
            GlobalIndexSelection::Splits { splits, .. } => {
                splits.iter().fold(0usize, |count, split| {
                    count.saturating_add(usize::try_from(split.row_count()).unwrap_or(usize::MAX))
                })
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Scored global row IDs, in relevance order; rejects physical PK selections.
    pub fn row_ids(&self) -> crate::Result<&ScoredRowIds> {
        match &self.selection {
            GlobalIndexSelection::ScoredRowIds(hits) => Ok(hits),
            _ => Err(no_scored_row_ids()),
        }
    }

    /// Construct a scored selection at this result's snapshot, retaining its read context.
    pub fn with_scored_row_ids(&self, hits: ScoredRowIds) -> Self {
        // Direct reads use the ordinal in the scored vectors as the output rank.
        self.with_ranked_rows(if self.read_context.is_some() {
            hits.into_ranked()
        } else {
            hits
        })
    }

    fn with_ranked_rows(&self, hits: ScoredRowIds) -> Self {
        Self {
            selection: GlobalIndexSelection::ScoredRowIds(hits),
            snapshot_id: self.snapshot_id,
            read_context: self.read_context.clone(),
        }
    }

    /// Shift scored IDs and retain the snapshot and read context for subsequent ranking.
    pub fn offset(&self, offset: i64) -> crate::Result<Self> {
        Ok(self.with_ranked_rows(self.row_ids()?.checked_offset(offset)?))
    }

    /// Keep the highest scoring global row IDs and their original read snapshot.
    pub fn top_k(&self, k: usize) -> crate::Result<Self> {
        Ok(self.with_ranked_rows(self.row_ids()?.top_k(k)))
    }

    /// As in Java ScoredGlobalIndexResult.or, the left score wins for shared IDs.
    pub fn or(&self, other: &Self) -> crate::Result<Self> {
        let mut scores = std::collections::HashMap::new();
        for hits in [other.row_ids()?, self.row_ids()?] {
            scores.extend(
                hits.row_ids
                    .iter()
                    .copied()
                    .zip(hits.scores.iter().copied()),
            );
        }
        let hits = ScoredRowIds::from_scored_map(scores);
        Ok(if self.shares_read_context(other) {
            self.with_scored_row_ids(hits)
        } else {
            Self::from_scored_row_ids(hits)
        })
    }

    /// Build a shared scan selection, retaining a snapshot only when all inputs agree.
    pub fn union_row_ids<'a>(results: impl IntoIterator<Item = &'a Self>) -> crate::Result<Self> {
        let mut ranges = Vec::new();
        let mut results = results.into_iter();
        let Some(first) = results.next() else {
            return Ok(Self::from_row_ranges(ranges));
        };
        let mut snapshot_id = first.snapshot_id;
        ranges.extend(first.row_ids()?.to_row_ranges()?);
        for result in results {
            ranges.extend(result.row_ids()?.to_row_ranges()?);
            if snapshot_id.is_some() && !first.shares_read_context(result) {
                snapshot_id = None;
            }
        }
        let mut union = Self::from_row_ranges(ranges);
        union.snapshot_id = snapshot_id;
        Ok(union)
    }

    pub fn into_row_ids(self) -> crate::Result<ScoredRowIds> {
        match self.selection {
            GlobalIndexSelection::ScoredRowIds(hits) => Ok(hits),
            _ => Err(no_scored_row_ids()),
        }
    }

    /// Scored physical positions in relevance order, available on PK search results.
    pub fn positions(&self) -> crate::Result<&[PrimaryKeySearchPosition]> {
        match &self.selection {
            GlobalIndexSelection::Splits { positions, .. } => {
                positions
                    .as_deref()
                    .ok_or_else(|| {
                        crate::Error::Unsupported {
                    message:
                        "Ranked physical positions are only available on primary-key search results"
                            .into(),
                }
                    })
            }
            _ => Err(crate::Error::Unsupported {
                message: "Global row-ID results use global row IDs, not primary-key file positions"
                    .into(),
            }),
        }
    }

    /// Snapshot-scoped PK selections, including ranges and aligned scores.
    pub fn splits(&self) -> crate::Result<&[DataSplit]> {
        match &self.selection {
            GlobalIndexSelection::Splits { splits, .. } => Ok(splits),
            _ => Err(crate::Error::Unsupported {
                message: "Global row-ID results do not carry primary-key indexed splits".into(),
            }),
        }
    }

    /// Snapshot-scoped PK selections in Java SplitSerializer v1 format.
    pub fn serialize_primary_key_splits(&self) -> crate::Result<Vec<Vec<u8>>> {
        self.splits()?
            .iter()
            .map(DataSplit::serialize_split_v1)
            .collect()
    }

    /// Whether this selection addresses physical file positions, including an empty selection.
    pub fn is_split_result(&self) -> bool {
        matches!(self.selection, GlobalIndexSelection::Splits { .. })
    }

    fn indexed_splits(&self) -> crate::Result<Vec<PkVectorIndexedSplit>> {
        self.splits()?
            .iter()
            .map(|split| {
                Ok(PkVectorIndexedSplit {
                    split: split.clone(),
                    row_ranges: split
                        .row_ranges()
                        .ok_or_else(|| crate::Error::DataInvalid {
                            message: "Ranked primary-key splits must carry physical row ranges"
                                .into(),
                            source: None,
                        })?
                        .to_vec(),
                    scores: split.scores().map(<[f32]>::to_vec),
                })
            })
            .collect()
    }

    /// Read selected user columns and scores in relevance order. External selections
    /// must be read through a table scan because they do not retain a source table.
    pub fn new_read_builder(&self) -> GlobalIndexResultReadBuilder<'_> {
        GlobalIndexResultReadBuilder::new(self)
    }

    pub(crate) fn row_ranges(&self) -> crate::Result<Option<Vec<RowRange>>> {
        match &self.selection {
            GlobalIndexSelection::RowRanges(ranges) => Ok(Some(merge_row_ranges(ranges.clone()))),
            GlobalIndexSelection::Splits { .. } => Ok(None),
            GlobalIndexSelection::ScoredRowIds(hits) => {
                if hits.row_ids.len() != hits.scores.len() {
                    return Err(crate::Error::DataInvalid {
                        message: "Scored row IDs and scores must have equal lengths".into(),
                        source: None,
                    });
                }
                let mut ranges = hits
                    .row_ids
                    .iter()
                    .map(|id| {
                        let id = i64::try_from(*id).map_err(|_| crate::Error::DataInvalid {
                            message: "Global row ID exceeds the signed row-range address space"
                                .into(),
                            source: None,
                        })?;
                        Ok(RowRange::new(id, id))
                    })
                    .collect::<crate::Result<Vec<_>>>()?;
                ranges.sort_unstable_by_key(RowRange::from);
                if ranges.windows(2).any(|r| r[0].from() == r[1].from()) {
                    return Err(crate::Error::DataInvalid {
                        message: "Scored global row IDs must be unique".into(),
                        source: None,
                    });
                }
                Ok(Some(merge_row_ranges(ranges)))
            }
        }
    }

    fn score_map(&self) -> crate::Result<Option<std::collections::HashMap<i64, f32>>> {
        let GlobalIndexSelection::ScoredRowIds(hits) = &self.selection else {
            return Ok(None);
        };
        if hits.row_ids.len() != hits.scores.len() {
            return Err(crate::Error::DataInvalid {
                message: "Scored row IDs and scores must have equal lengths".into(),
                source: None,
            });
        }
        let mut scores = std::collections::HashMap::with_capacity(hits.len());
        for (id, score) in hits.row_ids.iter().zip(&hits.scores) {
            let id = i64::try_from(*id).map_err(|_| crate::Error::DataInvalid {
                message: "Global row ID exceeds the signed row-range address space".into(),
                source: None,
            })?;
            if scores.insert(id, *score).is_some() {
                return Err(crate::Error::DataInvalid {
                    message: "Scored global row IDs must be unique".into(),
                    source: None,
                });
            }
        }
        Ok(Some(scores))
    }

    pub(crate) fn attach_scores(&self, plan: Plan) -> crate::Result<Plan> {
        let Some(scores) = self.score_map()? else {
            return Ok(plan);
        };
        plan.map_splits(|splits| {
            splits
                .into_iter()
                .map(|split| {
                    let selected = split
                        .row_ranges()
                        .ok_or_else(|| crate::Error::DataInvalid {
                            message: "Scored global-index splits must carry row ranges".into(),
                            source: None,
                        })?;
                    let mut values = Vec::new();
                    for range in selected {
                        for id in range.from()..=range.to() {
                            values.push(*scores.get(&id).ok_or_else(|| {
                                crate::Error::DataInvalid {
                                    message: format!(
                                        "Missing score for selected global row ID {id}"
                                    ),
                                    source: None,
                                }
                            })?);
                        }
                    }
                    split.with_scores(values)
                })
                .collect::<crate::Result<Vec<_>>>()
        })
    }
}

fn no_scored_row_ids() -> crate::Error {
    crate::Error::Unsupported {
        message: "Scored global row IDs are unavailable for primary-key physical file positions or unscored row ranges".into(),
    }
}

#[cfg(test)]
mod search_tests;
#[cfg(test)]
mod tests;
