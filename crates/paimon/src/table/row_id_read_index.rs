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

use super::{merge_row_ranges, DataSplit, RowRange};

/// Read-only index over already planned splits. Unlike a mutation plan this
/// accepts prefiltered ranges, and the same ID may occur in multiple splits.
pub struct RowIdReadIndex {
    splits: Vec<DataSplit>,
    intervals: Vec<(i64, i64, usize)>,
    max_ends: Vec<i64>,
    // Exclusive position end and first row ID, in original split order.
    positions: Option<Vec<(u64, i64)>>,
}

impl RowIdReadIndex {
    /// Build from row-tracked splits in their original scan order.
    pub fn new(splits: Vec<DataSplit>) -> Self {
        let mut intervals = Vec::new();
        for (index, split) in splits.iter().enumerate() {
            let ranges = match split.row_ranges() {
                Some(ranges) => ranges.to_vec(),
                None => split
                    .data_files()
                    .iter()
                    .filter_map(|file| file.row_id_range())
                    .map(|(start, end)| RowRange::new(start, end))
                    .collect(),
            };
            intervals.extend(
                merge_row_ranges(ranges)
                    .into_iter()
                    .map(|r| (r.from(), r.to(), index)),
            );
        }
        let mut count = 0_u64;
        let positions = intervals
            .iter()
            .map(|&(start, end, _)| {
                count = count.checked_add(start.abs_diff(end))?.checked_add(1)?;
                Some((count, start))
            })
            .collect::<Option<Vec<_>>>();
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
            positions: if disjoint { positions } else { None },
        }
    }

    /// Original splits, including any authorization and deletion metadata.
    pub fn splits(&self) -> &[DataSplit] {
        &self.splits
    }

    /// Number of distinct positions if ranges from separate splits do not overlap.
    /// Readers with residual filters or deletions still need to read the visible IDs.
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
        let i = self.max_ends.partition_point(|&end| end < id);
        self.intervals
            .get(i)
            .is_some_and(|&(start, _, _)| start <= id)
    }

    /// Intersect the requested IDs with each existing selection. Read a
    /// repeated ID once per split and retain the captured split order.
    pub fn select(&self, row_ids: &[i64]) -> Vec<DataSplit> {
        let mut selected: BTreeMap<usize, Vec<RowRange>> = BTreeMap::new();
        for &id in row_ids {
            let left = self.max_ends.partition_point(|&end| end < id);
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
        selected
            .into_iter()
            .map(|(index, ranges)| {
                self.splits[index]
                    .clone()
                    .with_selected_row_ranges(merge_row_ranges(ranges))
            })
            .collect()
    }
}
