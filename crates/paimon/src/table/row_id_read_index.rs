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
        intervals.sort_unstable();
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
        }
    }

    /// Original splits, including any authorization and deletion metadata.
    pub fn splits(&self) -> &[DataSplit] {
        &self.splits
    }

    /// Disjoint intervals in scan order for random sample offsets. Overlaps
    /// between splits require reading the actual IDs instead.
    pub fn disjoint_ranges(&self) -> Option<Vec<RowRange>> {
        if self.intervals.windows(2).any(|pair| pair[0].1 >= pair[1].0) {
            return None;
        }
        let mut intervals = self.intervals.clone();
        intervals.sort_by_key(|&(_, _, i)| i);
        Some(
            intervals
                .into_iter()
                .map(|(first, last, _)| RowRange::new(first, last))
                .collect(),
        )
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
