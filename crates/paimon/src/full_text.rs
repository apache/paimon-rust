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

/// Full-text search predicate.
#[derive(Debug, Clone)]
pub struct FullTextSearch {
    pub query_text: String,
    pub field_name: String,
    pub limit: usize,
    pub include_row_ids: Option<roaring::RoaringTreemap>,
}

impl FullTextSearch {
    pub fn new(query_text: String, limit: usize, field_name: String) -> crate::Result<Self> {
        if query_text.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "Query text cannot be empty".to_string(),
            });
        }
        if limit == 0 {
            return Err(crate::Error::ConfigInvalid {
                message: "Limit must be positive".to_string(),
            });
        }
        if field_name.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "Field name cannot be empty".to_string(),
            });
        }
        Ok(Self {
            query_text,
            field_name,
            limit,
            include_row_ids: None,
        })
    }

    pub fn with_include_row_ids(mut self, include_row_ids: roaring::RoaringTreemap) -> Self {
        self.include_row_ids = Some(include_row_ids);
        self
    }
}

/// Search result containing parallel arrays of row IDs and scores.
#[derive(Debug, Clone)]
pub struct SearchResult {
    pub row_ids: Vec<u64>,
    pub scores: Vec<f32>,
}

impl SearchResult {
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

    pub fn len(&self) -> usize {
        self.row_ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.row_ids.is_empty()
    }

    /// Apply an offset to all row IDs.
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

    /// Merge two search results.
    pub fn or(&self, other: &SearchResult) -> Self {
        let mut row_ids = self.row_ids.clone();
        let mut scores = self.scores.clone();
        row_ids.reserve(other.row_ids.len());
        scores.reserve(other.scores.len());
        let mut seen = row_ids
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>();
        for (&row_id, &score) in other.row_ids.iter().zip(&other.scores) {
            if seen.insert(row_id) {
                row_ids.push(row_id);
                scores.push(score);
            }
        }
        Self { row_ids, scores }
    }

    /// Return top-k results by score (descending).
    pub fn top_k(&self, k: usize) -> Self {
        // Always sort best-first, even when no truncation is needed (len <= k):
        // downstream consumers rely on relevance order, not input/shard order.
        let mut indices: Vec<usize> = (0..self.row_ids.len()).collect();
        // Best-first by score (total_cmp is NaN-safe), then smaller row id. This
        // matches vector_search's top_k and keeps the order deterministic regardless
        // of the input/shard order.
        indices.sort_by(|&a, &b| {
            self.scores[b]
                .total_cmp(&self.scores[a])
                .then_with(|| self.row_ids[a].cmp(&self.row_ids[b]))
        });
        indices.truncate(k);
        let row_ids = indices.iter().map(|&i| self.row_ids[i]).collect();
        let scores = indices.iter().map(|&i| self.scores[i]).collect();
        Self { row_ids, scores }
    }

    pub(crate) fn filter_row_ids(
        &self,
        range: Option<&crate::table::RowRange>,
        deleted_rows: Option<&crate::table::global_index_scanner::RowRangeIndex>,
    ) -> crate::Result<Self> {
        if range.is_none() && deleted_rows.is_none() {
            return Ok(self.clone());
        }

        let mut row_ids = Vec::with_capacity(self.row_ids.len());
        let mut scores = Vec::with_capacity(self.scores.len());
        for (&row_id, &score) in self.row_ids.iter().zip(&self.scores) {
            let row_id_i64 = i64::try_from(row_id).map_err(|_| crate::Error::DataInvalid {
                message: format!(
                    "Full-text search row id {row_id} exceeds i64::MAX and cannot be checked against row filters"
                ),
                source: None,
            })?;
            if range.is_none_or(|r| r.overlaps_inclusive(row_id_i64, row_id_i64))
                && !deleted_rows.is_some_and(|deleted| deleted.intersects(row_id_i64, row_id_i64))
            {
                row_ids.push(row_id);
                scores.push(score);
            }
        }
        Ok(Self { row_ids, scores })
    }

    pub(crate) fn without_row_ranges(
        &self,
        ranges: &[crate::table::RowRange],
    ) -> crate::Result<Self> {
        if ranges.is_empty() {
            return Ok(self.clone());
        }
        let index = crate::table::global_index_scanner::RowRangeIndex::create(ranges.to_vec());
        let mut row_ids = Vec::with_capacity(self.row_ids.len());
        let mut scores = Vec::with_capacity(self.scores.len());
        for (&row_id, &score) in self.row_ids.iter().zip(&self.scores) {
            let row_id_i64 = i64::try_from(row_id).map_err(|_| crate::Error::DataInvalid {
                message: format!(
                    "Full-text search row id {row_id} exceeds i64::MAX and cannot be checked against row ranges"
                ),
                source: None,
            })?;
            if !index.intersects(row_id_i64, row_id_i64) {
                row_ids.push(row_id);
                scores.push(score);
            }
        }
        Ok(Self { row_ids, scores })
    }

    /// Convert to sorted, merged row ranges.
    pub fn to_row_ranges(&self) -> Vec<crate::table::RowRange> {
        if self.row_ids.is_empty() {
            return Vec::new();
        }
        let mut sorted: Vec<u64> = self.row_ids.clone();
        sorted.sort_unstable();
        sorted.dedup();
        let mut ranges = Vec::new();
        let mut start = sorted[0] as i64;
        let mut end = start;
        for &id in &sorted[1..] {
            let id = id as i64;
            if id == end + 1 {
                end = id;
            } else {
                ranges.push(crate::table::RowRange::new(start, end));
                start = id;
                end = id;
            }
        }
        ranges.push(crate::table::RowRange::new(start, end));
        ranges
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_full_text_search_new() {
        let fts = FullTextSearch::new("hello".into(), 10, "text".into()).unwrap();
        assert_eq!(fts.query_text, "hello");
        assert_eq!(fts.limit, 10);
        assert_eq!(fts.field_name, "text");
        assert!(fts.include_row_ids.is_none());
    }

    #[test]
    fn test_full_text_search_clone_preserves_include_row_ids() {
        let mut include_row_ids = roaring::RoaringTreemap::new();
        include_row_ids.insert(42);
        let search = FullTextSearch::new("hello".into(), 10, "text".into())
            .unwrap()
            .with_include_row_ids(include_row_ids.clone());

        assert_eq!(search.clone().include_row_ids, Some(include_row_ids));
    }

    #[test]
    fn test_full_text_search_empty_query() {
        let result = FullTextSearch::new("".into(), 10, "text".into());
        assert!(result.is_err());
    }

    #[test]
    fn test_search_result_filters_deleted_row_ranges() {
        let result = SearchResult::new(vec![1, 2, 3, 4], vec![0.1, 0.9, 0.8, 0.2]);
        let deleted = crate::table::global_index_scanner::RowRangeIndex::create(vec![
            crate::table::RowRange::new(2, 3),
        ]);

        let filtered = result
            .filter_row_ids(None, Some(&deleted))
            .unwrap()
            .top_k(10);
        // Rows 2..3 are deleted; the remaining rows come back best-first by score.
        assert_eq!(filtered.row_ids, vec![4, 1]);
        assert_eq!(filtered.scores, vec![0.2, 0.1]);
    }

    #[test]
    fn test_search_result_top_k_sorts_best_first_without_truncation() {
        // k >= candidate count: results must still be best-first by score, not in
        // input/shard order.
        let result = SearchResult::new(vec![3, 1, 2], vec![0.1, 0.9, 0.5]);

        let top = result.top_k(3);
        assert_eq!(top.row_ids, vec![1, 2, 3]);
        assert_eq!(top.scores, vec![0.9, 0.5, 0.1]);
    }

    #[test]
    fn test_search_result_top_k_tie_breaks_by_smaller_row_id() {
        // Equal scores: order by smaller row id, independent of input order.
        let result = SearchResult::new(vec![30, 10, 20], vec![0.9, 0.9, 0.9]);

        let top = result.top_k(3);
        assert_eq!(top.row_ids, vec![10, 20, 30]);
        assert_eq!(top.scores, vec![0.9, 0.9, 0.9]);
    }

    #[test]
    fn test_search_result_or_preserves_left_score_and_order() {
        let left = SearchResult::new(vec![1, 2], vec![0.4, 0.5]);
        let right = SearchResult::new(vec![2, 3], vec![0.8, 0.6]);

        let merged = left.or(&right);

        assert_eq!(merged.row_ids, vec![1, 2, 3]);
        assert_eq!(merged.scores, vec![0.4, 0.5, 0.6]);
    }

    #[test]
    fn test_search_result_without_row_ranges() {
        let result = SearchResult::new(vec![1, 2, 3, 4], vec![0.1, 0.9, 0.8, 0.2]);

        let filtered = result
            .without_row_ranges(&[crate::table::RowRange::new(2, 3)])
            .unwrap();

        assert_eq!(filtered.row_ids, vec![1, 4]);
        assert_eq!(filtered.scores, vec![0.1, 0.2]);
    }
}
