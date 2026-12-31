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

//! Select rows repeatedly from the same row-tracked read, without scanning manifests.

use std::collections::BTreeMap;

use super::global_index_scanner::RowRangeIndex;
use super::source::is_data_evolution_normal_file;
use super::{merge_row_ranges, DataSplit, RowRange};

/// Read-only index over already planned splits. Unlike a mutation plan this
/// accepts prefiltered ranges, and the same ID may occur in multiple splits.
pub struct RowIdReadIndex {
    splits: Vec<DataSplit>,
    supports_lookup: bool,
    intervals: Vec<(i64, i64, usize)>,
    max_ends: Vec<i64>,
    // Exclusive position end and first row ID, in scan order.
    positions: Option<Vec<(u64, i64)>>,
}

fn ranges_in_read_order(split: &DataSplit) -> Vec<RowRange> {
    let files = split.data_files();
    let file_ranges = files
        .iter()
        .filter_map(|file| file.row_id_range())
        .map(|(start, end)| RowRange::new(start, end));

    // Raw reads follow file order, even when chunk shuffle sorts by name.
    // Data Evolution groups dedicated column files by row ID even for raw splits.
    let out_of_order = split.raw_convertible()
        && !files.is_sorted_by_key(|file| file.first_row_id)
        && files.iter().all(is_data_evolution_normal_file);
    match split.row_ranges() {
        Some(ranges) if out_of_order => {
            // A single selected range can span several files.
            let selected = RowRangeIndex::create(ranges.to_vec());
            file_ranges
                .flat_map(|r| selected.intersected_ranges(r.from(), r.to()))
                .collect()
        }
        Some(ranges) => merge_row_ranges(ranges.to_vec()),
        None if out_of_order => file_ranges.collect(),
        None => merge_row_ranges(file_ranges.collect()),
    }
}

impl RowIdReadIndex {
    /// Build from row-tracked splits in their original scan order.
    pub fn new(splits: Vec<DataSplit>) -> Self {
        let mut intervals = Vec::new();
        let mut supports_lookup = true;
        let mut has_deletions = false;
        for (index, split) in splits.iter().enumerate() {
            // Even an unrestricted grant prevents an ordinary read from projecting _ROW_ID.
            if split.query_auth_required()
                || split.scores().is_some()
                || split
                    .data_files()
                    .iter()
                    .any(|file| file.row_count != 0 && file.first_row_id.is_none())
            {
                supports_lookup = false;
            }
            has_deletions |= split
                .data_deletion_files()
                .is_some_and(|files| files.iter().any(Option::is_some));
            intervals.extend(
                ranges_in_read_order(split)
                    .into_iter()
                    .map(|r| (r.from(), r.to(), index)),
            );
        }
        let positions = if supports_lookup && !has_deletions {
            let mut count = 0_u64;
            intervals
                .iter()
                .map(|&(start, end, _)| {
                    count = count.checked_add(start.abs_diff(end))?.checked_add(1)?;
                    Some((count, start))
                })
                .collect::<Option<Vec<_>>>()
        } else {
            None
        };
        intervals.sort_unstable();
        let disjoint = intervals.windows(2).all(|pair| pair[0].1 < pair[1].0);
        let mut last = i64::MIN;
        let max_ends = intervals
            .iter()
            .map(|&(_, end, _)| {
                last = last.max(end);
                last
            })
            .collect();
        Self {
            splits,
            intervals,
            max_ends,
            supports_lookup,
            positions: if disjoint { positions } else { None },
        }
    }

    /// Original splits, including any authorization and deletion metadata.
    pub fn splits(&self) -> &[DataSplit] {
        &self.splits
    }

    /// Whether a reader can project global row IDs and fetch the corresponding rows again.
    /// Filters, deletion vectors or overlapping ranges may still require reading the visible IDs.
    pub fn supports_lookup(&self) -> bool {
        self.supports_lookup
    }

    /// Positions are available for lookup on disjoint ranges without deletions.
    /// Readers with residual predicates still need to read the visible IDs.
    pub fn position_count(&self) -> Option<u64> {
        let positions = self.positions.as_ref()?;
        Some(positions.last().map_or(0, |&(end, _)| end))
    }

    /// Translate a position in the scan into an ID without expanding the ranges.
    pub fn row_id_at(&self, position: u64) -> Option<i64> {
        let positions = self.positions.as_ref()?;
        let i = positions.partition_point(|&(end, _)| end <= position);
        let &(_, start) = positions.get(i)?;
        let previous = if i == 0 { 0 } else { positions[i - 1].0 };
        start.checked_add_unsigned(position - previous)
    }

    pub fn contains(&self, id: i64) -> bool {
        self.first_match(id).is_some()
    }

    fn first_match(&self, id: i64) -> Option<usize> {
        // The first interval whose prefix reaches id also ends at or after id.
        let i = self.max_ends.partition_point(|&end| end < id);
        (self.intervals.get(i)?.0 <= id).then_some(i)
    }

    /// Intersect the requested IDs with each existing selection. Read a
    /// repeated ID once per split and retain the captured split order.
    pub fn select(&self, row_ids: &[i64]) -> Vec<DataSplit> {
        self.select_impl(row_ids, false)
            .expect("intersection ignores missing IDs")
    }

    /// Select all requested row IDs or return the first ID outside the captured
    /// ranges. Visibility after deletion and residual filtering is checked at read time.
    pub fn select_exact(&self, row_ids: &[i64]) -> Result<Vec<DataSplit>, i64> {
        self.select_impl(row_ids, true)
    }

    fn select_impl(&self, row_ids: &[i64], exact: bool) -> Result<Vec<DataSplit>, i64> {
        let mut selected: BTreeMap<usize, Vec<RowRange>> = BTreeMap::new();
        for &id in row_ids {
            let Some(left) = self.first_match(id) else {
                if exact {
                    return Err(id);
                }
                continue;
            };
            for &(start, end, index) in &self.intervals[left..] {
                if start > id {
                    break;
                }
                if end >= id {
                    selected
                        .entry(index)
                        .or_default()
                        .push(RowRange::new(id, id));
                }
            }
        }
        Ok(selected
            .into_iter()
            .map(|(index, ranges)| {
                self.splits[index]
                    .clone()
                    .with_selected_row_ranges(merge_row_ranges(ranges))
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::DataFileMeta;
    use crate::table::table_read::tests::{file, split};

    fn tracked_file(name: &str, first: i64, row_count: i64) -> DataFileMeta {
        DataFileMeta {
            first_row_id: Some(first),
            row_count,
            ..file(name, 0, None)
        }
    }

    fn assert_positions(index: &RowIdReadIndex, ids: &[i64]) {
        assert_eq!(index.position_count(), Some(ids.len() as u64));
        for (position, &id) in ids.iter().enumerate() {
            assert_eq!(index.row_id_at(position as u64), Some(id));
        }
        assert_eq!(index.row_id_at(ids.len() as u64), None);
    }

    #[test]
    fn append_positions_follow_file_order_without_row_ranges() {
        let files = vec![
            tracked_file("a.parquet", 10, 2),
            tracked_file("b.parquet", 0, 2),
        ];
        let index = RowIdReadIndex::new(vec![split(files, true)]);
        assert_positions(&index, &[10, 11, 0, 1]);
        assert!(!index.contains(2));
    }

    #[test]
    fn append_positions_split_a_merged_selection_at_file_boundaries() {
        let files = vec![
            tracked_file("a.parquet", 3, 3),
            tracked_file("b.parquet", 0, 3),
        ];
        let selected = split(files, true).with_selected_row_ranges(vec![RowRange::new(1, 4)]);
        let index = RowIdReadIndex::new(vec![selected]);
        assert_positions(&index, &[3, 4, 1, 2]);
        assert!(!index.contains(0));
        assert!(!index.contains(5));
    }

    #[test]
    fn data_evolution_positions_count_each_row_once_in_row_id_order() {
        let files = vec![
            tracked_file("a.parquet", 10, 2),
            tracked_file("b.parquet", 0, 2),
            tracked_file("update.parquet", 0, 2),
        ];
        let index = RowIdReadIndex::new(vec![split(files, false)]);
        assert_positions(&index, &[0, 1, 10, 11]);
    }

    #[test]
    fn dedicated_column_files_follow_row_id_order_even_in_raw_splits() {
        let files = vec![
            tracked_file("a.vector.parquet", 10, 2),
            tracked_file("b.vector.parquet", 0, 2),
        ];
        let index = RowIdReadIndex::new(vec![split(files, true)]);
        assert_positions(&index, &[0, 1, 10, 11]);
    }

    #[test]
    fn positions_and_selection_preserve_split_order() {
        let high = split(vec![tracked_file("a.parquet", 10, 2)], true);
        let low = split(vec![tracked_file("b.parquet", 0, 2)], true);
        let index = RowIdReadIndex::new(vec![high, low]);
        assert_positions(&index, &[10, 11, 0, 1]);
        let selected = index.select(&[0, 11]);
        assert_eq!(selected.len(), 2);
        assert_eq!(selected[0].row_ranges().unwrap(), &[RowRange::new(11, 11)]);
        assert_eq!(selected[1].row_ranges().unwrap(), &[RowRange::new(0, 0)]);
    }

    #[test]
    fn lookup_requires_projectable_global_ids_and_no_scores() {
        let tracked = split(vec![tracked_file("a.parquet", 0, 2)], true);
        let protected = tracked.clone().planned(None);
        let scored = tracked
            .clone()
            .with_selected_row_ranges(vec![RowRange::new(0, 1)])
            .with_scores(vec![0.3, 0.7])
            .unwrap();
        let mut untracked = tracked_file("b.parquet", 2, 1);
        untracked.first_row_id = None;
        for other in [protected, scored, split(vec![untracked], true)] {
            let index = RowIdReadIndex::new(vec![tracked.clone(), other]);
            assert!(!index.supports_lookup());
            assert_eq!(index.position_count(), None);
            assert!(index.contains(0));
        }
    }

    #[test]
    fn nested_splits_disable_positions_but_keep_both_matches() {
        let outer = split(vec![tracked_file("a.parquet", 0, 11)], true);
        let inner = split(vec![tracked_file("b.parquet", 2, 3)], true);
        let index = RowIdReadIndex::new(vec![outer, inner]);
        assert!(index.supports_lookup());
        assert_eq!(index.position_count(), None);
        assert_eq!(index.row_id_at(0), None);
        assert!(index.contains(10));
        assert_eq!(index.select(&[10]).len(), 1);
        assert_eq!(index.select(&[3, 3]).len(), 2);
        assert_eq!(index.select_exact(&[3, 3]).unwrap().len(), 2);
        assert_eq!(
            index.select_exact(&[3, i64::MAX, -1]).unwrap_err(),
            i64::MAX
        );
    }

    #[test]
    fn position_count_overflow_preserves_id_lookup() {
        let all =
            split(vec![], true).with_selected_row_ranges(vec![RowRange::new(i64::MIN, i64::MAX)]);
        let index = RowIdReadIndex::new(vec![all]);
        assert_eq!(index.position_count(), None);
        assert_eq!(index.row_id_at(0), None);
        assert!(index.contains(i64::MIN));
        assert!(index.contains(i64::MAX));
    }
}
