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

pub use crate::table::{GlobalIndexResult, GlobalIndexResultReadBuilder, PrimaryKeySearchPosition};

mod distance_range;
pub use distance_range::VectorDistanceRange;
pub(crate) use distance_range::{canonical_distance, RangeCosine, VectorSearchTarget};

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::sync::Arc;

#[derive(Clone)]
pub struct VectorSearch {
    pub vector: Vec<f32>,
    pub limit: usize,
    pub(crate) distance_range: Option<VectorDistanceRange>,
    pub field_name: String,
    pub options: HashMap<String, String>,
    pub expected_distance_metric: Option<String>,
    pub include_row_ids: Option<roaring::RoaringTreemap>,
    pub(crate) shared_include_row_ids: Option<Arc<roaring::RoaringTreemap>>,
}

impl VectorSearch {
    pub fn new(vector: Vec<f32>, limit: usize, field_name: String) -> crate::Result<Self> {
        Self::with_target(vector, limit.into(), field_name)
    }

    pub(crate) fn with_target(
        vector: Vec<f32>,
        target: VectorSearchTarget,
        field_name: String,
    ) -> crate::Result<Self> {
        let limit = target.limit;
        if target.range.is_some() && !vector.iter().all(|x| x.is_finite()) {
            return Err(crate::Error::DataInvalid {
                message: "Vector range search requires finite query components".into(),
                source: None,
            });
        }
        if vector.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: "Search vector cannot be empty".to_string(),
                source: None,
            });
        }
        if limit == 0 || (target.range.is_none() && limit > i32::MAX as usize) {
            return Err(crate::Error::DataInvalid {
                message: format!("Limit must be between 1 and {}, got: {}", i32::MAX, limit),
                source: None,
            });
        }
        if field_name.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: "Field name cannot be null or empty".to_string(),
                source: None,
            });
        }
        Ok(Self {
            vector,
            limit,
            distance_range: target.range,
            field_name,
            options: HashMap::new(),
            expected_distance_metric: None,
            include_row_ids: None,
            shared_include_row_ids: None,
        })
    }

    pub fn with_options(mut self, options: HashMap<String, String>) -> Self {
        self.options = options;
        self
    }

    pub fn with_include_row_ids(mut self, include_row_ids: roaring::RoaringTreemap) -> Self {
        self.include_row_ids = Some(include_row_ids);
        self.shared_include_row_ids = None;
        self
    }

    pub fn with_expected_distance_metric(mut self, metric: String) -> Self {
        self.expected_distance_metric = Some(metric);
        self
    }

    pub(crate) fn ensure_distance_metric(&self, actual: &str) -> crate::Result<()> {
        if let Some(expected) = &self.expected_distance_metric {
            use crate::vindex::pkvector::metric::VectorSearchMetric;
            if VectorSearchMetric::parse(expected)? != VectorSearchMetric::parse(actual)? {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Vector search metric mismatch: query expects {expected}, but index uses {actual}"
                    ),
                    source: None,
                });
            }
        }
        Ok(())
    }

    pub(crate) fn set_shared_include_row_ids(
        &mut self,
        include_row_ids: Arc<roaring::RoaringTreemap>,
    ) {
        self.include_row_ids = None;
        self.shared_include_row_ids = Some(include_row_ids);
    }

    pub(crate) fn effective_include_row_ids(&self) -> Option<&roaring::RoaringTreemap> {
        self.shared_include_row_ids
            .as_deref()
            .or(self.include_row_ids.as_ref())
    }
}

impl std::fmt::Display for VectorSearch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "VectorSearch(field_name={}, limit={})",
            self.field_name, self.limit
        )
    }
}

pub struct GlobalIndexIOMeta {
    pub file_path: String,
    pub file_size: u64,
    pub metadata: Vec<u8>,
}

impl GlobalIndexIOMeta {
    pub fn new(file_path: String, file_size: u64, metadata: Vec<u8>) -> Self {
        Self {
            file_path,
            file_size,
            metadata,
        }
    }
}

/// Global row IDs and aligned scores used by DE index evaluation and ranking.
/// Table searches return [`GlobalIndexResult`], which also represents PK file positions.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ScoredRowIds {
    pub row_ids: Vec<u64>,
    pub scores: Vec<f32>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct ScoredRow {
    row_id: u64,
    score: f32,
}

impl Eq for ScoredRow {}

impl PartialOrd for ScoredRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScoredRow {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.row_id.cmp(&other.row_id))
    }
}

impl ScoredRow {
    fn is_stronger_than(&self, other: &Self) -> bool {
        self.score
            .total_cmp(&other.score)
            .then_with(|| other.row_id.cmp(&self.row_id))
            == Ordering::Greater
    }
}

fn sort_scored_rows_by_rank(rows: &mut [ScoredRow]) {
    rows.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.row_id.cmp(&b.row_id))
    });
}

impl ScoredRowIds {
    pub fn new(row_ids: Vec<u64>, scores: Vec<f32>) -> Self {
        assert_eq!(row_ids.len(), scores.len());
        Self { row_ids, scores }
    }

    pub fn empty() -> Self {
        Self {
            row_ids: Vec::new(),
            scores: Vec::new(),
        }
    }

    /// Restore relevance order after iterating a set of distinct row IDs.
    pub(crate) fn into_ranked(self) -> Self {
        let mut rows: Vec<_> = self
            .row_ids
            .into_iter()
            .zip(self.scores)
            .map(|(row_id, score)| ScoredRow { row_id, score })
            .collect();
        sort_scored_rows_by_rank(&mut rows);
        Self::from_scored_rows(rows)
    }

    pub fn from_scored_map(map: HashMap<u64, f32>) -> Self {
        let mut row_ids = Vec::with_capacity(map.len());
        let mut scores = Vec::with_capacity(map.len());
        for (id, score) in map {
            row_ids.push(id);
            scores.push(score);
        }
        Self { row_ids, scores }
    }

    pub fn len(&self) -> usize {
        self.row_ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.row_ids.is_empty()
    }

    /// Convert local IDs to signed table row IDs without saturation or collisions.
    pub fn checked_offset(&self, offset: i64) -> crate::Result<Self> {
        if self.row_ids.iter().any(|&id| {
            id.checked_add_signed(offset)
                .is_none_or(|value| value > i64::MAX as u64)
        }) {
            return Err(crate::Error::DataInvalid {
                message: "Row ID offset is outside the non-negative int64 range".into(),
                source: None,
            });
        }
        Ok(self.offset(offset))
    }

    pub fn offset(&self, offset: i64) -> Self {
        if offset == 0 {
            return self.clone();
        }
        let row_ids = self
            .row_ids
            .iter()
            .map(|&id| {
                if offset >= 0 {
                    id.saturating_add(offset as u64)
                } else {
                    id.saturating_sub(offset.unsigned_abs())
                }
            })
            .collect();
        Self {
            row_ids,
            scores: self.scores.clone(),
        }
    }

    pub fn or(&self, other: &ScoredRowIds) -> Self {
        let mut row_ids = self.row_ids.clone();
        let mut scores = self.scores.clone();
        row_ids.extend_from_slice(&other.row_ids);
        scores.extend_from_slice(&other.scores);
        Self { row_ids, scores }
    }

    pub fn top_k(&self, k: usize) -> Self {
        if k == 0 {
            return Self::empty();
        }

        let mut best_by_row_id = HashMap::with_capacity(self.row_ids.len());
        for (&row_id, &score) in self.row_ids.iter().zip(&self.scores) {
            let entry = ScoredRow { row_id, score };
            best_by_row_id
                .entry(row_id)
                .and_modify(|best| {
                    if entry.is_stronger_than(best) {
                        *best = entry;
                    }
                })
                .or_insert(entry);
        }

        if best_by_row_id.len() <= k {
            // Still sort best-first: the scored map is unordered, and consumers rely
            // on relevance rank.
            let mut rows: Vec<ScoredRow> = best_by_row_id.into_values().collect();
            sort_scored_rows_by_rank(&mut rows);
            return Self::from_scored_rows(rows);
        }

        let mut heap = BinaryHeap::with_capacity(k + 1);
        for entry in best_by_row_id.into_values() {
            if heap.len() < k {
                heap.push(entry);
            } else if heap
                .peek()
                .is_some_and(|weakest| entry.is_stronger_than(weakest))
            {
                heap.pop();
                heap.push(entry);
            }
        }

        let mut rows = heap.into_vec();
        sort_scored_rows_by_rank(&mut rows);
        Self::from_scored_rows(rows)
    }

    fn from_scored_rows(rows: Vec<ScoredRow>) -> Self {
        let mut row_ids = Vec::with_capacity(rows.len());
        let mut scores = Vec::with_capacity(rows.len());
        for row in rows {
            row_ids.push(row.row_id);
            scores.push(row.score);
        }
        Self { row_ids, scores }
    }

    pub(crate) fn without_deleted_row_ranges(
        &self,
        deleted_rows: Option<&crate::table::global_index_scanner::RowRangeIndex>,
    ) -> crate::Result<Self> {
        let Some(deleted_rows) = deleted_rows else {
            return Ok(self.clone());
        };

        let mut row_ids = Vec::with_capacity(self.row_ids.len());
        let mut scores = Vec::with_capacity(self.scores.len());
        for (&row_id, &score) in self.row_ids.iter().zip(&self.scores) {
            let row_id_i64 = i64::try_from(row_id).map_err(|_| crate::Error::DataInvalid {
                message: format!(
                    "Vector search row id {row_id} exceeds i64::MAX and cannot be checked against deletion vectors"
                ),
                source: None,
            })?;
            if !deleted_rows.intersects(row_id_i64, row_id_i64) {
                row_ids.push(row_id);
                scores.push(score);
            }
        }
        Ok(Self { row_ids, scores })
    }

    pub fn to_row_ranges(&self) -> crate::Result<Vec<crate::table::RowRange>> {
        if self.row_ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut sorted = self
            .row_ids
            .iter()
            .copied()
            .map(|id| {
                i64::try_from(id).map_err(|_| crate::Error::DataInvalid {
                    message: format!(
                        "Vector search row id {id} exceeds i64::MAX and cannot be converted to RowRange"
                    ),
                    source: None,
                })
            })
            .collect::<crate::Result<Vec<_>>>()?;

        sorted.sort_unstable();
        sorted.dedup();
        let mut ranges = Vec::new();
        let mut start = sorted[0];
        let mut end = start;
        for &id in &sorted[1..] {
            if end.checked_add(1) == Some(id) {
                end = id;
            } else {
                ranges.push(crate::table::RowRange::new(start, end));
                start = id;
                end = id;
            }
        }
        ranges.push(crate::table::RowRange::new(start, end));
        Ok(ranges)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vector_search_clone_preserves_include_row_ids() {
        let mut include_row_ids = roaring::RoaringTreemap::new();
        include_row_ids.insert(1);
        include_row_ids.insert(3);

        let vector_search = VectorSearch::new(vec![1.0, 2.0], 10, "embedding".to_string())
            .unwrap()
            .with_include_row_ids(include_row_ids.clone());

        let cloned = vector_search.clone();
        assert_eq!(cloned.vector, vector_search.vector);
        assert_eq!(cloned.limit, vector_search.limit);
        assert_eq!(cloned.field_name, vector_search.field_name);
        assert_eq!(cloned.options, vector_search.options);
        assert_eq!(cloned.include_row_ids.as_ref(), Some(&include_row_ids));
    }

    #[test]
    fn test_search_result_from_scored_map() {
        let mut map = HashMap::new();
        map.insert(1u64, 0.9f32);
        map.insert(2, 0.5);
        let result = ScoredRowIds::from_scored_map(map);
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_search_result_top_k() {
        let result = ScoredRowIds::new(vec![1, 2, 3, 4, 5], vec![0.1, 0.9, 0.5, 0.8, 0.3]);
        let top = result.top_k(2);
        assert_eq!(top.len(), 2);
        assert!(top.row_ids.contains(&2));
        assert!(top.row_ids.contains(&4));
    }

    #[test]
    fn test_search_result_top_k_deduplicates_overlapping_rows() {
        let indexed = ScoredRowIds::new(vec![1], vec![0.9]);
        let fallback = ScoredRowIds::new(vec![1, 2], vec![0.8, 0.7]);

        let merged = indexed.or(&fallback);
        assert_eq!(merged.row_ids, vec![1, 1, 2]);
        assert_eq!(merged.scores, vec![0.9, 0.8, 0.7]);

        let top = merged.top_k(2);
        assert_eq!(top.row_ids, vec![1, 2]);
        assert_eq!(top.scores, vec![0.9, 0.7]);
    }

    #[test]
    fn test_search_result_top_k_keeps_highest_duplicate_score() {
        let result = ScoredRowIds::new(vec![1, 2, 1, 3], vec![0.5, 0.8, 0.9, 0.7]);

        let top = result.top_k(2);
        assert_eq!(top.row_ids, vec![1, 2]);
        assert_eq!(top.scores, vec![0.9, 0.8]);
    }

    #[test]
    fn test_search_result_top_k_sorts_best_first_without_truncation() {
        // Even when k >= candidate count (no truncation), results must be returned
        // best-first by score, not in the input/insertion order.
        let result = ScoredRowIds::new(vec![3, 1, 2], vec![0.1, 0.9, 0.5]);

        let top = result.top_k(3);
        assert_eq!(top.row_ids, vec![1, 2, 3]);
        assert_eq!(top.scores, vec![0.9, 0.5, 0.1]);
    }

    #[test]
    fn test_search_result_top_k_tie_breaks_by_smaller_row_id() {
        let result = ScoredRowIds::new(vec![30, 10, 20], vec![0.9, 0.9, 0.9]);
        let top = result.top_k(2);
        assert_eq!(top.row_ids, vec![10, 20]);
        assert_eq!(top.scores, vec![0.9, 0.9]);
    }

    #[test]
    fn test_search_result_filters_deleted_row_ranges() {
        let result = ScoredRowIds::new(vec![1, 2, 3, 4], vec![0.1, 0.9, 0.8, 0.2]);
        let deleted = crate::table::global_index_scanner::RowRangeIndex::create(vec![
            crate::table::RowRange::new(2, 3),
        ]);

        let filtered = result
            .without_deleted_row_ranges(Some(&deleted))
            .unwrap()
            .top_k(10);
        // Rows 2..3 are deleted; the remaining rows come back best-first by score.
        assert_eq!(filtered.row_ids, vec![4, 1]);
        assert_eq!(filtered.scores, vec![0.2, 0.1]);
    }

    #[test]
    fn test_search_result_offset() {
        let result = ScoredRowIds::new(vec![0, 1], vec![0.5, 0.6]);
        let offset = result.offset(100);
        assert_eq!(offset.row_ids, vec![100, 101]);
        assert_eq!(offset.scores, vec![0.5, 0.6]);
    }

    #[test]
    fn test_search_result_or() {
        let a = ScoredRowIds::new(vec![1, 2], vec![0.5, 0.6]);
        let b = ScoredRowIds::new(vec![3], vec![0.7]);
        let merged = a.or(&b);
        assert_eq!(merged.len(), 3);
    }

    #[test]
    fn test_search_result_to_row_ranges() {
        let result = ScoredRowIds::new(vec![5, 1, 2, 3, 10], vec![0.1; 5]);
        let ranges = result.to_row_ranges().unwrap();
        assert_eq!(ranges.len(), 3);
        assert_eq!(ranges[0].from(), 1);
        assert_eq!(ranges[0].to(), 3);
        assert_eq!(ranges[1].from(), 5);
        assert_eq!(ranges[1].to(), 5);
        assert_eq!(ranges[2].from(), 10);
        assert_eq!(ranges[2].to(), 10);
    }

    #[test]
    fn test_search_result_to_row_ranges_rejects_i64_overflow() {
        let result = ScoredRowIds::new(vec![i64::MAX as u64 + 1], vec![0.1]);
        let err = result.to_row_ranges().unwrap_err();
        assert!(
            err.to_string().contains("exceeds i64::MAX"),
            "unexpected error: {err}"
        );
    }
}
