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

//! Row-range conversion, coverage accounting, and lookup utilities.

use crate::spec::{FileKind, GlobalIndexSearchMode, IndexFileMeta, IndexManifestEntry};
use crate::table::{merge_row_ranges, source, RowRange};
use roaring::{RoaringBitmap, RoaringTreemap};
use std::collections::{BTreeMap, HashMap, HashSet};

fn bitmap_runs(bitmap: &RoaringTreemap) -> impl Iterator<Item = RowRange> + '_ {
    bitmap.bitmaps().flat_map(|(high, low)| {
        let base = u64::from(high) << 32;
        let mut iter = low.iter();
        std::iter::from_fn(move || {
            let range = iter.next_range()?;
            let start = (base | u64::from(*range.start())) as i64;
            let end = (base | u64::from(*range.end())) as i64;
            Some(RowRange::new(start, end))
        })
    })
}

/// Merge adjacent runs (including across high-32 partitions) before counting.
fn collect_ranges(runs: impl Iterator<Item = RowRange>, limit: usize) -> Option<Vec<RowRange>> {
    let mut ranges: Vec<RowRange> = Vec::new();
    for run in runs {
        if let Some(last) = ranges.last_mut() {
            if run.from() <= last.to().saturating_add(1) {
                *last = RowRange::new(last.from(), last.to().max(run.to()));
                continue;
            }
        }
        if ranges.len() == limit {
            return None;
        }
        ranges.push(run);
    }
    Some(ranges)
}

pub(in crate::table) fn bitmap_to_ranges(bitmap: &RoaringTreemap) -> Vec<RowRange> {
    collect_ranges(bitmap_runs(bitmap), usize::MAX).expect("unlimited range collection")
}

/// Intersect one high-32 partition with its matching shards.
fn clip_to_shards(key: u32, hits: &RoaringBitmap, shards: &[RowRange]) -> RoaringBitmap {
    let mut mask = RoaringBitmap::new();
    let (Some(min), Some(max)) = (hits.min(), hits.max()) else {
        return mask;
    };
    let base = i64::from(key) << 32;
    let start = base | i64::from(min);
    let end = base | i64::from(max);
    let first = shards.partition_point(|r| r.to() < start);
    for shard in &shards[first..] {
        let Some(overlap) = shard.intersect_inclusive(start, end) else {
            break;
        };
        if overlap.from() == start && overlap.to() == end {
            return hits.clone();
        }
        let from = overlap.from() as u32;
        let to = overlap.to() as u32;
        // A range mask needs one container per 16-bit block. For sparse spans,
        // copying the hits can be cheaper than allocating containers for gaps.
        let containers = (to >> 16) - (from >> 16) + 1;
        if containers > 1 && hits.range_cardinality(from..=to) < u64::from(containers) {
            mask.extend(hits.range(from..=to));
        } else {
            mask.insert_range(from..=to);
        }
    }
    hits & &mask
}

/// Bounded scans defer expanding index hits until all predicates and coverage
/// gaps have been combined. Keep whole shards and gaps as intervals: a single
/// gap can span billions of row IDs.
#[derive(Default)]
pub(in crate::table) struct IndexRows {
    pub(super) ranges: Vec<RowRange>,
    bitmap: RoaringTreemap,
}

impl IndexRows {
    pub(super) fn is_empty(&self) -> bool {
        self.ranges.is_empty() && self.bitmap.is_empty()
    }

    pub(super) fn add_bitmap(&mut self, bitmap: RoaringTreemap, offset: i64, bounded: bool) {
        if !bounded {
            self.ranges.extend(
                bitmap_to_ranges(&bitmap)
                    .into_iter()
                    .map(|r| RowRange::new(offset + r.from(), offset + r.to())),
            );
        } else if offset == 0 {
            self.bitmap |= bitmap;
        } else {
            for run in bitmap_runs(&bitmap) {
                let start = (offset + run.from()) as u64;
                if run.from() == run.to() {
                    self.bitmap.insert(start);
                } else {
                    self.bitmap.insert_range(start..=(offset + run.to()) as u64);
                }
            }
        }
    }

    pub(super) fn extend(&mut self, other: Self) {
        self.ranges.extend(other.ranges);
        self.bitmap |= other.bitmap;
    }

    pub(super) fn merged(mut self) -> Self {
        self.ranges = merge_row_ranges(self.ranges);
        self
    }

    pub(super) fn intersect(self, other: Self) -> Self {
        if self.ranges.is_empty() && other.ranges.is_empty() {
            return Self {
                ranges: Vec::new(),
                bitmap: self.bitmap & other.bitmap,
            };
        }

        // Pair matching high keys so all unions use RoaringBitmap's ordered container merge.
        let empty = RoaringBitmap::new();
        let mut partitions = BTreeMap::new();
        for (key, hits) in self.bitmap.bitmaps() {
            partitions.insert(key, (hits, &empty));
        }
        for (key, hits) in other.bitmap.bitmaps() {
            partitions.entry(key).or_insert((&empty, &empty)).1 = hits;
        }
        let bitmap = RoaringTreemap::from_bitmaps(partitions.into_iter().filter_map(
            |(key, (left, right))| {
                let mut result = left & right;
                for (hits, shards) in [(left, &other.ranges), (right, &self.ranges)] {
                    let clipped = clip_to_shards(key, hits, shards);
                    if result.is_empty() {
                        result = clipped;
                    } else if !clipped.is_empty() {
                        result = &result | &clipped;
                    }
                }
                (!result.is_empty()).then_some((key, result))
            },
        ));
        Self {
            ranges: intersect_sorted_ranges(&self.ranges, &other.ranges),
            bitmap,
        }
    }

    pub(super) fn try_ranges(&self, limit: usize) -> Option<Vec<RowRange>> {
        let mut intervals = self.ranges.iter().peekable();
        let mut hits = bitmap_runs(&self.bitmap).peekable();
        let runs = std::iter::from_fn(|| match (intervals.peek(), hits.peek()) {
            (Some(a), Some(b)) if a.from() <= b.from() => intervals.next().cloned(),
            (_, Some(_)) => hits.next(),
            _ => intervals.next().cloned(),
        });
        collect_ranges(runs, limit)
    }

    pub(in crate::table) fn intersects(&self, from: i64, to: i64) -> bool {
        if from > to {
            return false;
        }
        let i = self.ranges.partition_point(|r| r.to() < from);
        self.ranges.get(i).is_some_and(|r| r.from() <= to)
            || (to >= 0
                && self
                    .bitmap
                    .range_cardinality(from.max(0) as u64..=to as u64)
                    > 0)
    }
}

/// Intersect two sorted range lists using RowRangeIndex for efficient binary search.
pub(crate) fn intersect_sorted_ranges(a: &[RowRange], b: &[RowRange]) -> Vec<RowRange> {
    let idx = RowRangeIndex::from_sorted_ranges(a.to_vec());
    let mut result = Vec::new();
    for r in b {
        result.extend(idx.intersected_ranges(r.from(), r.to()));
    }
    result
}

pub(super) fn data_ranges_for_search_mode(
    search_mode: GlobalIndexSearchMode,
    next_row_id: Option<i64>,
    data_ranges: &[RowRange],
) -> Option<Vec<RowRange>> {
    match search_mode {
        GlobalIndexSearchMode::Fast => None,
        GlobalIndexSearchMode::Full => match next_row_id {
            Some(next_row_id) if next_row_id > 0 => Some(vec![RowRange::new(0, next_row_id - 1)]),
            _ => None,
        },
        GlobalIndexSearchMode::Detail => {
            if data_ranges.is_empty() {
                None
            } else {
                Some(data_ranges.to_vec())
            }
        }
    }
}

pub(super) fn indexed_ranges_from_coverage(
    coverage_by_field: &HashMap<i32, Vec<RowRange>>,
    field_ids: &HashSet<i32>,
) -> Vec<RowRange> {
    let mut ranges: Option<Vec<RowRange>> = None;
    for field_id in field_ids {
        let Some(field_ranges) = coverage_by_field.get(field_id) else {
            return Vec::new();
        };
        if field_ranges.is_empty() {
            return Vec::new();
        }
        let field_ranges = merge_row_ranges(field_ranges.clone());
        ranges = Some(match ranges {
            None => field_ranges,
            Some(existing) => intersect_sorted_ranges(&existing, &field_ranges),
        });
    }
    ranges.map(merge_row_ranges).unwrap_or_default()
}

pub(super) fn unindexed_ranges_for_coverage(
    coverage_by_field: &HashMap<i32, Vec<RowRange>>,
    field_ids: &HashSet<i32>,
    search_mode: GlobalIndexSearchMode,
    next_row_id: Option<i64>,
    data_ranges: &[RowRange],
) -> Vec<RowRange> {
    let Some(data_ranges) = data_ranges_for_search_mode(search_mode, next_row_id, data_ranges)
    else {
        return Vec::new();
    };
    let indexed_ranges = indexed_ranges_from_coverage(coverage_by_field, field_ids);
    source::exclude_row_ranges(&data_ranges, &indexed_ranges)
}

pub(crate) fn unindexed_ranges_for_indexed_coverage(
    indexed_ranges: &[RowRange],
    search_mode: GlobalIndexSearchMode,
    next_row_id: Option<i64>,
    data_ranges: &[RowRange],
) -> Vec<RowRange> {
    let Some(data_ranges) = data_ranges_for_search_mode(search_mode, next_row_id, data_ranges)
    else {
        return Vec::new();
    };
    source::exclude_row_ranges(&data_ranges, &merge_row_ranges(indexed_ranges.to_vec()))
}

/// Compute row ranges not covered by the selected files' primary fields.
///
/// This mirrors Java `GlobalIndexCoverage`: `full` compares index coverage
/// against `[0, snapshot.next_row_id - 1]`, while `detail` compares against
/// exact data-file row ranges supplied by the caller.
pub(crate) fn unindexed_ranges_for_global_index_entries(
    index_entries: &[IndexManifestEntry],
    field_ids: &HashSet<i32>,
    search_mode: GlobalIndexSearchMode,
    next_row_id: Option<i64>,
    data_ranges: &[RowRange],
    index_file_filter: impl Fn(&IndexFileMeta) -> bool,
) -> Vec<RowRange> {
    let mut coverage_by_field: HashMap<i32, Vec<RowRange>> = HashMap::new();
    for entry in index_entries {
        if entry.kind != FileKind::Add || !index_file_filter(&entry.index_file) {
            continue;
        }
        let Some(global_meta) = entry.index_file.global_index_meta.as_ref() else {
            continue;
        };
        coverage_by_field
            .entry(global_meta.index_field_id)
            .or_default()
            .push(RowRange::new(
                global_meta.row_range_start,
                global_meta.row_range_end,
            ));
    }
    unindexed_ranges_for_coverage(
        &coverage_by_field,
        field_ids,
        search_mode,
        next_row_id,
        data_ranges,
    )
}

/// Index for row ranges. Stores sorted, non-overlapping ranges and supports
/// efficient intersection queries via binary search.
///
/// Reference: [org.apache.paimon.utils.RowRangeIndex](https://github.com/apache/paimon/blob/master/paimon-common/src/main/java/org/apache/paimon/utils/RowRangeIndex.java)
#[derive(Debug, Clone)]
pub(crate) struct RowRangeIndex {
    ranges: Vec<RowRange>,
    starts: Vec<i64>,
    ends: Vec<i64>,
}

impl RowRangeIndex {
    /// Create a new `RowRangeIndex` from a list of ranges.
    /// Ranges are sorted and merged to eliminate overlaps.
    pub fn create(ranges: Vec<RowRange>) -> Self {
        let ranges = merge_row_ranges(ranges);
        Self::from_sorted_ranges(ranges)
    }

    // Internal callers with canonical ranges must not sort and merge them again.
    fn from_sorted_ranges(ranges: Vec<RowRange>) -> Self {
        let starts: Vec<i64> = ranges.iter().map(|r| r.from()).collect();
        let ends: Vec<i64> = ranges.iter().map(|r| r.to()).collect();
        Self {
            ranges,
            starts,
            ends,
        }
    }

    /// Returns the underlying ranges.
    pub fn ranges(&self) -> &[RowRange] {
        &self.ranges
    }

    /// Returns true if the index has any range that intersects `[start, end]`.
    pub fn intersects(&self, start: i64, end: i64) -> bool {
        let candidate = lower_bound(&self.ends, start);
        candidate < self.starts.len() && self.starts[candidate] <= end
    }

    /// Counts rows in this index that intersect `[start, end]`.
    pub fn intersection_row_count(&self, start: i64, end: i64) -> usize {
        if start > end {
            return 0;
        }
        self.intersected_ranges(start, end)
            .into_iter()
            .fold(0usize, |total, range| {
                let len = range.to().saturating_sub(range.from()).saturating_add(1);
                total.saturating_add(usize::try_from(len).unwrap_or(usize::MAX))
            })
    }

    /// Returns the sub-ranges of this index that intersect `[start, end]`,
    /// clipped to the intersection boundaries.
    pub fn intersected_ranges(&self, start: i64, end: i64) -> Vec<RowRange> {
        let left = lower_bound(&self.ends, start);
        if left >= self.ranges.len() || self.starts[left] > end {
            return Vec::new();
        }

        let mut right = lower_bound(&self.ends, end);
        if right >= self.ranges.len() {
            right = self.ranges.len() - 1;
        }

        let mut result = Vec::new();

        // First range: clip from the left
        let first = &self.ranges[left];
        result.push(RowRange::new(start.max(first.from()), end.min(first.to())));

        // Middle ranges: fully included
        if right > left + 1 {
            for r in &self.ranges[left + 1..right] {
                result.push(r.clone());
            }
        }

        // Last range (if different from first): clip from the right
        if right != left {
            let last = &self.ranges[right];
            if last.from() <= end {
                result.push(RowRange::new(start.max(last.from()), end.min(last.to())));
            }
        }

        result
    }
}

pub(crate) fn search_limit_with_deleted_rows(
    limit: usize,
    row_range_start: i64,
    row_range_end: i64,
    deleted_rows: Option<&RowRangeIndex>,
) -> usize {
    let Some(range_len) = row_range_end
        .checked_sub(row_range_start)
        .and_then(|len| len.checked_add(1))
        .and_then(|len| usize::try_from(len).ok())
    else {
        return limit;
    };

    let deleted_count = deleted_rows
        .map(|index| index.intersection_row_count(row_range_start, row_range_end))
        .unwrap_or(0)
        .min(range_len);
    limit.saturating_add(deleted_count).min(range_len)
}

/// Binary search: find the first index where `sorted[index] >= target`.
fn lower_bound(sorted: &[i64], target: i64) -> usize {
    let mut left = 0;
    let mut right = sorted.len();
    while left < right {
        let mid = left + (right - left) / 2;
        if sorted[mid] < target {
            left = mid + 1;
        } else {
            right = mid;
        }
    }
    left
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intersects_handles_reversed_and_negative_bounds() {
        for bounded in [false, true] {
            let mut rows = IndexRows::default();
            rows.add_bitmap([0, 1, 2].into_iter().collect(), 0, bounded);
            assert!(!rows.intersects(2, 1));
            assert!(!rows.intersects(-3, -1));
            assert!(rows.intersects(-1, 0));
        }
    }

    #[test]
    fn range_limit_stops_at_first_disjoint_run_over_budget() {
        let mut runs = (0..100_000).map(|i| RowRange::new(i * 2, i * 2));
        assert_eq!(collect_ranges(&mut runs, 2), None);
        assert_eq!(runs.next(), Some(RowRange::new(6, 6)));
    }

    #[test]
    fn bounded_selection_merges_shards_gaps_and_high_keys() {
        let boundary = 1_i64 << 32;
        let mut rows = IndexRows::default();
        rows.add_bitmap([0, 2, 3].into_iter().collect(), boundary - 3, true);
        rows.add_bitmap([0, 1].into_iter().collect(), boundary, true);
        assert_eq!(rows.try_ranges(1), None);
        rows.ranges.push(RowRange::new(boundary - 2, boundary - 2));
        assert_eq!(
            rows.try_ranges(1),
            Some(vec![RowRange::new(boundary - 3, boundary + 1)])
        );
    }

    #[test]
    fn intersect_mixed_shards_before_counting_ranges() {
        let mut left = IndexRows::default();
        left.add_bitmap([0, 2, 4, 6].into_iter().collect(), 0, true);
        left.ranges.push(RowRange::new(10, 15));
        let mut right = IndexRows::default();
        right.add_bitmap([0, 8, 12].into_iter().collect(), 0, true);
        right
            .ranges
            .extend([RowRange::new(3, 5), RowRange::new(14, 20)]);
        let rows = left.intersect(right);
        assert_eq!(
            rows.try_ranges(4),
            Some(vec![
                RowRange::new(0, 0),
                RowRange::new(4, 4),
                RowRange::new(12, 12),
                RowRange::new(14, 15),
            ])
        );
    }

    #[test]
    fn mixed_intersection_clips_runs_across_shards_and_high_keys() {
        let boundary = 1_i64 << 32;
        let mut hits = IndexRows::default();
        hits.bitmap
            .insert_range((boundary - 10) as u64..=(boundary + 4) as u64);
        hits.bitmap.insert((boundary + 6) as u64);
        hits.bitmap.insert((boundary + 9) as u64);
        let mut shards = IndexRows::default();
        shards.ranges.extend([
            RowRange::new(0, boundary - 12),
            RowRange::new(boundary - 8, boundary - 6),
            RowRange::new(boundary - 2, boundary + 6),
        ]);

        let rows = hits.intersect(shards);
        assert!(rows.try_ranges(2).is_none());
        assert_eq!(
            rows.try_ranges(3),
            Some(vec![
                RowRange::new(boundary - 8, boundary - 6),
                RowRange::new(boundary - 2, boundary + 4),
                RowRange::new(boundary + 6, boundary + 6),
            ])
        );
    }

    #[test]
    fn mixed_intersection_keeps_fully_covered_partitions() {
        let start = 1_i64 << 32;
        let mut hits = IndexRows::default();
        hits.add_bitmap([0, 2, 65_536].into_iter().collect(), start, true);
        hits.bitmap.insert(i64::MAX as u64);
        let mut shards = IndexRows::default();
        shards.ranges.push(RowRange::new(start, start + 65_536));
        shards.bitmap.insert(i64::MAX as u64);

        let expected = hits.bitmap.clone();
        assert_eq!(shards.intersect(hits).bitmap, expected);
    }

    #[test]
    fn mixed_intersection_clips_dense_hits_and_sparse_gaps() {
        let mut expected: RoaringBitmap = (0..200_000).step_by(2).collect();
        let mut hits = expected.clone();
        let mut shards = vec![RowRange::new(0, 199_999)];
        assert_eq!(clip_to_shards(0, &hits, &shards), expected);
        hits.insert(200_000);
        assert_eq!(clip_to_shards(0, &hits, &shards), expected);

        shards.push(RowRange::new(300_000, i64::from(u32::MAX)));
        hits.extend([1 << 31, u32::MAX]);
        expected.extend([1 << 31, u32::MAX]);
        assert_eq!(clip_to_shards(0, &hits, &shards), expected);
    }

    #[test]
    #[ignore = "manual release benchmark; no wall-clock assertions"]
    fn benchmark_mixed_shard_intersection() {
        use std::time::Instant;

        let shard_rows = 25_000_000;
        for count in [64, 128, 256] {
            let mut hits = IndexRows::default();
            let mut shards = IndexRows::default();
            for i in 0..count {
                let start = i * shard_rows;
                let end = start + shard_rows;
                hits.bitmap
                    .extend((start as u64..end as u64).step_by(65_536));
                if i % 2 == 0 {
                    shards.ranges.push(RowRange::new(start, end - 1));
                }
            }
            let expected = hits.bitmap.len() / 2;
            let started = Instant::now();
            let rows = hits.intersect(shards);
            eprintln!("shards={count} intersection={:?}", started.elapsed());
            assert_eq!(rows.bitmap.len(), expected);
        }

        let expected = RoaringTreemap::from_sorted_iter((0..shard_rows as u64).step_by(2)).unwrap();
        for extra in [false, true] {
            let mut hits = IndexRows::default();
            hits.add_bitmap(expected.clone(), 0, true);
            if extra {
                hits.bitmap.insert(shard_rows as u64);
            }
            let mut shards = IndexRows::default();
            shards.ranges.push(RowRange::new(0, shard_rows - 1));
            let started = Instant::now();
            let rows = hits.intersect(shards);
            eprintln!("dense extra={extra} intersection={:?}", started.elapsed());
            assert_eq!(rows.bitmap, expected);
        }
    }
}
