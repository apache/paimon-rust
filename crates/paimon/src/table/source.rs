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

//! Table source types: DataSplit, Plan, DeletionFile, and related structs.
//!
//! Reference: [org.apache.paimon.table.source](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/table/source/).

use crate::spec::{BinaryRow, DataFileMeta, DataFileMetaRowLayout};
use crate::table::dedicated_format_file_writer::is_blob_or_video_file_name;
use crate::table::query_auth::QueryAuthGrant;
use crate::table::stats_filter::group_by_overlapping_row_id;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::sync::Arc;

/// A BLOB or video suffix takes precedence over a marker in the file prefix.
pub(super) fn is_vector_store_file_name(file_name: &str) -> bool {
    file_name.contains(".vector.") && !is_blob_or_video_file_name(file_name)
}

pub(crate) fn is_data_evolution_normal_file(file: &DataFileMeta) -> bool {
    !is_vector_store_file_name(&file.file_name) && !is_blob_or_video_file_name(&file.file_name)
}

/// A group from `group_by_overlapping_row_id` has no holes. Without a
/// normal file, differently rolled column files can each cover only part of it.
pub(crate) fn column_update_range(files: &[DataFileMeta]) -> crate::Result<RowRange> {
    let mut first = i64::MAX;
    let mut last = i64::MIN;
    for file in files {
        let (start, end) = file
            .row_id_range()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: format!("Invalid update row range for {}", file.file_name),
                source: None,
            })?;
        first = first.min(start);
        last = last.max(end);
    }
    if first > last
        || last
            .checked_sub(first)
            .and_then(|n| n.checked_add(1))
            .is_none()
    {
        return Err(crate::Error::DataInvalid {
            message: "Invalid column update row range".into(),
            source: None,
        });
    }
    Ok(RowRange::new(first, last))
}

/// Java DataEvolutionUtils.retrieveAnchorFile orders normal files by sequence and name.
pub(crate) fn data_evolution_anchor_key(file: &DataFileMeta) -> (i64, &str) {
    (file.max_sequence_number, file.file_name.as_str())
}

pub(super) fn data_evolution_anchor_index(files: &[DataFileMeta]) -> Option<usize> {
    files
        .iter()
        .enumerate()
        .filter(|(_, file)| is_data_evolution_normal_file(file))
        .min_by_key(|(_, file)| data_evolution_anchor_key(file))
        .map(|(idx, _)| idx)
}

pub(crate) fn data_evolution_anchor_file(files: &[DataFileMeta]) -> crate::Result<&DataFileMeta> {
    data_evolution_anchor_index(files)
        .map(|idx| &files[idx])
        .ok_or_else(|| crate::Error::DataInvalid {
            message: "Data-evolution deletion vectors require a normal anchor file in each row range group.".to_string(),
            source: None,
        })
}
// ======================= RowRange ===============================

/// An inclusive row range `[from, to]` in the coordinate system of the read
/// path: stable row IDs for row-tracked append/Data Evolution tables,
/// split-local positions for ordinary append tables, or file-local physical
/// positions for primary-key IndexedSplits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowRange {
    from: i64,
    to: i64,
}

impl RowRange {
    pub fn new(from: i64, to: i64) -> Self {
        assert!(from <= to, "RowRange from ({from}) must be <= to ({to})");
        Self { from, to }
    }

    pub fn from(&self) -> i64 {
        self.from
    }

    pub fn to(&self) -> i64 {
        self.to
    }

    pub fn count(&self) -> i64 {
        self.checked_count().unwrap_or(i64::MAX)
    }

    fn checked_count(&self) -> Option<i64> {
        self.to.checked_sub(self.from)?.checked_add(1)
    }

    fn total_count(ranges: &[Self]) -> Option<i64> {
        ranges.iter().try_fold(0i64, |total, range| {
            total.checked_add(range.checked_count()?)
        })
    }

    /// Check overlap with an inclusive file range `[file_start, file_end]`.
    pub fn overlaps_inclusive(&self, file_start: i64, file_end_inclusive: i64) -> bool {
        self.from <= file_end_inclusive && self.to >= file_start
    }

    /// Intersect with an inclusive file range `[file_start, file_end]`.
    pub fn intersect_inclusive(
        &self,
        file_start: i64,
        file_end_inclusive: i64,
    ) -> Option<RowRange> {
        let from = self.from.max(file_start);
        let to = self.to.min(file_end_inclusive);
        if from <= to {
            Some(RowRange::new(from, to))
        } else {
            None
        }
    }
}

/// Returns `true` if the file has no `first_row_id`.
pub fn any_range_overlaps_file(ranges: &[RowRange], file: &DataFileMeta) -> bool {
    match file.row_id_range() {
        None => true,
        Some((file_start, file_end)) => ranges
            .iter()
            .any(|r| r.overlaps_inclusive(file_start, file_end)),
    }
}

pub fn intersect_ranges_with_file(ranges: &[RowRange], file: &DataFileMeta) -> Vec<RowRange> {
    match file.row_id_range() {
        None => Vec::new(),
        Some((file_start, file_end)) => ranges
            .iter()
            .filter_map(|r| r.intersect_inclusive(file_start, file_end))
            .collect(),
    }
}

pub fn merge_row_ranges(mut ranges: Vec<RowRange>) -> Vec<RowRange> {
    if ranges.len() <= 1 {
        return ranges;
    }
    if ranges.windows(2).all(|pair| {
        pair[0]
            .to
            .checked_add(1)
            .is_some_and(|next| next < pair[1].from)
    }) {
        return ranges;
    }
    ranges.sort_by_key(|r| r.from);
    let mut merged: Vec<RowRange> = Vec::with_capacity(ranges.len());
    let mut iter = ranges.into_iter();
    let mut current = iter.next().unwrap();
    for r in iter {
        if r.from <= current.to.saturating_add(1) {
            current.to = current.to.max(r.to);
        } else {
            merged.push(current);
            current = r;
        }
    }
    merged.push(current);
    merged
}

/// Subtract `subtract` from `base`, returning the remaining sorted, non-overlapping
/// inclusive ranges. Mirrors Java `Range.exclude`. Inputs need not be sorted or
/// merged; the result is normalized (sorted, merged-adjacent, non-empty ranges).
pub(crate) fn exclude_row_ranges(base: &[RowRange], subtract: &[RowRange]) -> Vec<RowRange> {
    let base = merge_row_ranges(base.to_vec());
    if base.is_empty() || subtract.is_empty() {
        return base;
    }
    let subtract = merge_row_ranges(subtract.to_vec());
    let mut result = Vec::new();
    // Both lists are sorted and disjoint, so a cut that ends before one
    // segment ends before every later one too. Skipping those once keeps this
    // linear instead of rescanning every cut for each segment.
    let mut first_cut = 0;
    for seg in base {
        while first_cut < subtract.len() && subtract[first_cut].to() < seg.from() {
            first_cut += 1;
        }
        // Current uncovered cursor within [seg.from, seg.to].
        let mut cursor = seg.from();
        // Set once a cut covers through seg.to(); the trailing suffix must then
        // be suppressed. Distinguishing this from `cursor > seg.to()` is what
        // keeps the i64::MAX edge correct: at i64::MAX, `saturating_add(1)`
        // cannot push the cursor past seg.to(), so we rely on this flag instead.
        let mut exhausted = false;
        for cut in &subtract[first_cut..] {
            if cut.from() > seg.to() {
                break; // this and every later cut start beyond this segment
            }
            if cut.from() > cursor {
                // Emit the gap before this cut.
                result.push(RowRange::new(cursor, cut.from() - 1));
            }
            if cut.to() >= seg.to() {
                // The cut reaches or passes the segment end; nothing remains.
                exhausted = true;
                break;
            }
            // Advance the cursor past the cut (never move it backwards).
            cursor = cursor.max(cut.to() + 1);
        }
        if !exhausted && cursor <= seg.to() {
            result.push(RowRange::new(cursor, seg.to()));
        }
    }
    result
}

#[cfg(test)]
mod row_range_tests {
    use super::*;

    fn file_meta_with_row_id(first_row_id: Option<i64>, row_count: i64) -> DataFileMeta {
        DataFileMeta {
            file_name: "test.parquet".into(),
            file_size: 128,
            row_count,
            min_key: Vec::new(),
            max_key: Vec::new(),
            key_stats: crate::spec::stats::BinaryTableStats::new(
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            value_stats: crate::spec::stats::BinaryTableStats::new(
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            min_sequence_number: 0,
            max_sequence_number: 0,
            schema_id: 0,
            level: 0,
            extra_files: Vec::new(),
            creation_time: Some(chrono::Utc::now()),
            delete_row_count: None,
            embedded_index: None,
            first_row_id,
            write_cols: None,
            external_path: None,
            file_source: None,
            value_stats_cols: None,
            column_max_sequence_numbers: None,
        }
    }

    #[test]
    fn test_row_range_overlaps_inclusive_touching() {
        // [5, 10] overlaps [10, 15] because row 10 is in both
        let r = RowRange::new(5, 10);
        assert!(r.overlaps_inclusive(10, 15));
    }

    #[test]
    fn test_row_range_overlaps_inclusive_adjacent_no_overlap() {
        // [5, 9] does NOT overlap [10, 15]
        let r = RowRange::new(5, 9);
        assert!(!r.overlaps_inclusive(10, 15));
    }

    #[test]
    fn test_row_range_overlaps_inclusive_disjoint_before() {
        let r = RowRange::new(5, 8);
        assert!(!r.overlaps_inclusive(10, 15));
    }

    #[test]
    fn test_row_range_overlaps_inclusive_disjoint_after() {
        let r = RowRange::new(20, 30);
        assert!(!r.overlaps_inclusive(10, 15));
    }

    #[test]
    fn test_row_range_overlaps_inclusive_subset() {
        assert!(RowRange::new(12, 14).overlaps_inclusive(10, 15));
    }

    #[test]
    fn test_row_range_overlaps_inclusive_superset() {
        assert!(RowRange::new(5, 20).overlaps_inclusive(10, 15));
    }

    #[test]
    fn test_row_range_overlaps_inclusive_partial_left() {
        assert!(RowRange::new(8, 12).overlaps_inclusive(10, 15));
    }

    #[test]
    fn test_row_range_overlaps_inclusive_partial_right() {
        assert!(RowRange::new(14, 20).overlaps_inclusive(10, 15));
    }

    #[test]
    fn test_row_range_intersect_inclusive_no_overlap() {
        assert_eq!(RowRange::new(0, 5).intersect_inclusive(10, 15), None);
    }

    #[test]
    fn test_row_range_intersect_inclusive_partial() {
        assert_eq!(
            RowRange::new(8, 12).intersect_inclusive(10, 15),
            Some(RowRange::new(10, 12))
        );
    }

    #[test]
    fn test_row_range_intersect_inclusive_subset() {
        assert_eq!(
            RowRange::new(11, 14).intersect_inclusive(10, 15),
            Some(RowRange::new(11, 14))
        );
    }

    #[test]
    fn test_row_range_intersect_inclusive_superset() {
        assert_eq!(
            RowRange::new(5, 20).intersect_inclusive(10, 15),
            Some(RowRange::new(10, 15))
        );
    }

    #[test]
    fn test_row_range_intersect_inclusive_touching_end() {
        assert_eq!(
            RowRange::new(5, 10).intersect_inclusive(10, 15),
            Some(RowRange::new(10, 10))
        );
    }

    #[test]
    fn test_merge_row_ranges_non_overlapping() {
        let merged = merge_row_ranges(vec![RowRange::new(0, 4), RowRange::new(10, 15)]);
        assert_eq!(merged, vec![RowRange::new(0, 4), RowRange::new(10, 15)]);
    }

    #[test]
    fn test_merge_row_ranges_overlapping() {
        let merged = merge_row_ranges(vec![RowRange::new(0, 10), RowRange::new(5, 15)]);
        assert_eq!(merged, vec![RowRange::new(0, 15)]);
    }

    #[test]
    fn test_merge_row_ranges_adjacent() {
        // [0,5] and [6,10] are adjacent and should merge to [0,10]
        let merged = merge_row_ranges(vec![RowRange::new(0, 5), RowRange::new(6, 10)]);
        assert_eq!(merged, vec![RowRange::new(0, 10)]);
    }

    #[test]
    fn test_merge_row_ranges_unsorted() {
        let merged = merge_row_ranges(vec![
            RowRange::new(10, 20),
            RowRange::new(0, 5),
            RowRange::new(3, 12),
        ]);
        assert_eq!(merged, vec![RowRange::new(0, 20)]);
    }

    #[test]
    fn test_merge_row_ranges_single() {
        assert_eq!(
            merge_row_ranges(vec![RowRange::new(5, 10)]),
            vec![RowRange::new(5, 10)]
        );
    }

    #[test]
    fn test_merge_row_ranges_empty() {
        assert!(merge_row_ranges(Vec::new()).is_empty());
    }

    #[test]
    fn test_any_range_overlaps_file_with_overlap() {
        // file row_id_range = [10, 14]
        let file = file_meta_with_row_id(Some(10), 5);
        assert!(any_range_overlaps_file(
            &[RowRange::new(0, 5), RowRange::new(12, 20)],
            &file
        ));
    }

    #[test]
    fn test_any_range_overlaps_file_no_overlap() {
        // file row_id_range = [10, 14]
        let file = file_meta_with_row_id(Some(10), 5);
        assert!(!any_range_overlaps_file(
            &[RowRange::new(0, 5), RowRange::new(20, 30)],
            &file
        ));
    }

    #[test]
    fn test_any_range_overlaps_file_no_first_row_id() {
        let file = file_meta_with_row_id(None, 5);
        assert!(any_range_overlaps_file(&[RowRange::new(0, 5)], &file));
    }

    #[test]
    fn test_intersect_ranges_with_file_partial_overlap() {
        // file row_id_range = [10, 19]
        let file = file_meta_with_row_id(Some(10), 10);
        let result =
            intersect_ranges_with_file(&[RowRange::new(5, 14), RowRange::new(18, 25)], &file);
        assert_eq!(result, vec![RowRange::new(10, 14), RowRange::new(18, 19)]);
    }

    #[test]
    fn test_intersect_ranges_with_file_no_overlap() {
        // file row_id_range = [10, 14]
        let file = file_meta_with_row_id(Some(10), 5);
        assert!(
            intersect_ranges_with_file(&[RowRange::new(0, 5), RowRange::new(20, 30)], &file)
                .is_empty()
        );
    }

    #[test]
    fn test_intersect_ranges_with_file_full_overlap() {
        // file row_id_range = [10, 14]
        let file = file_meta_with_row_id(Some(10), 5);
        assert_eq!(
            intersect_ranges_with_file(&[RowRange::new(0, 100)], &file),
            vec![RowRange::new(10, 14)]
        );
    }

    #[test]
    fn test_intersect_ranges_with_file_no_first_row_id() {
        let file = file_meta_with_row_id(None, 5);
        assert!(intersect_ranges_with_file(&[RowRange::new(0, 100)], &file).is_empty());
    }

    #[test]
    fn test_row_range_count_and_empty() {
        let r = RowRange::new(5, 10);
        assert_eq!(r.count(), 6); // rows 5,6,7,8,9,10
    }
}

// ======================= DeletionFile ===============================

/// Deletion file for a data file: describes a region in a file that stores deletion vector bitmap.
///
/// Format of the region (first 4 bytes length, then magic, then RoaringBitmap content):
/// - First 4 bytes: length (should equal [Self::length]).
/// - Next 4 bytes: magic number (1581511376).
/// - Remaining: serialized RoaringBitmap.
///
/// Reference: [org.apache.paimon.table.source.DeletionFile](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/table/source/DeletionFile.java)
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DeletionFile {
    /// Path of the file containing the deletion vector (e.g. index file path).
    path: String,
    /// Starting offset of the deletion vector data in the file.
    offset: i64,
    /// Length in bytes of the deletion vector data.
    length: i64,
    /// Number of deleted rows (cardinality of the bitmap), if known.
    cardinality: Option<i64>,
}

impl DeletionFile {
    pub fn new(path: String, offset: i64, length: i64, cardinality: Option<i64>) -> Self {
        Self {
            path,
            offset,
            length,
            cardinality,
        }
    }

    /// Path of the file.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Starting offset of data in the file.
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Length of data in the file.
    pub fn length(&self) -> i64 {
        self.length
    }

    /// Number of deleted rows, if known.
    pub fn cardinality(&self) -> Option<i64> {
        self.cardinality
    }
}

// ======================= PartitionBucket ===============================

// Native writers and Java commit messages can encode the same empty BinaryRow
// differently. Keep wire bytes intact and use one key for commits and scans.
pub(super) fn partition_key(partition: &[u8]) -> &[u8] {
    if is_empty_partition(partition) {
        &[]
    } else {
        partition
    }
}

pub(super) fn is_empty_partition(partition: &[u8]) -> bool {
    partition.is_empty()
        || partition == crate::spec::EMPTY_SERIALIZED_ROW.as_slice()
        || partition == [0, 0, 0, 0]
}

/// Key for grouping splits by partition and bucket: (partition bytes, bucket id).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PartitionBucket {
    pub partition: Vec<u8>,
    pub bucket: i32,
}

impl PartitionBucket {
    pub fn new(partition: Vec<u8>, bucket: i32) -> Self {
        Self { partition, bucket }
    }
}

// ======================= DataSplit ===============================

/// A chunk or a positional slice narrows physical I/O after the logical
/// selection. None here means the user requested the entire column group.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ColumnUpdateSelection {
    ranges: Option<Arc<[RowRange]>>,
}

/// Input split for reading: partition + bucket + list of data files and optional deletion files.
///
/// The metadata collections use shared storage so cloning a planned split for an
/// asynchronous reader does not deep-copy every [`DataFileMeta`].
///
/// Reference: [org.apache.paimon.table.source.DataSplit](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/table/source/DataSplit.java)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DataSplit {
    // A PK tag diff is indivisible within a bucket. Only the native
    // transport can carry both states, never silently serialize just the end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) diff_before: Option<Arc<Vec<DataSplit>>>,
    snapshot_id: i64,
    partition: Arc<BinaryRow>,
    /// Optional named values captured by bindings for transport to workers.
    /// The reader and the Java wire format only use the binary partition.
    #[cfg(feature = "internal-api")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) partition_spec: Option<Arc<super::internal::SplitPartition>>,
    /// Only the schema versions used by this split travel with binding pickles.
    #[cfg(feature = "internal-api")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) file_columns: Option<Arc<super::internal::SplitFileColumns>>,
    bucket: i32,
    bucket_path: Arc<str>,
    total_buckets: Option<i32>,
    data_files: Arc<[DataFileMeta]>,
    /// A directory to list when reading an object table split.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    object_location: Option<Arc<str>>,
    /// Deletion file for each data file, same order as `data_files`.
    /// `None` at index `i` means no deletion file for `data_files[i]` (matches Java getDeletionFiles() / List<DeletionFile> with null elements).
    data_deletion_files: Option<Arc<[Option<DeletionFile>]>>,
    /// IndexedSplit-compatible ranges. Append/Data Evolution reads use stable
    /// row IDs when tracked, otherwise split-local positions over `data_files`.
    /// Primary-key IndexedSplits use file-local physical positions, independent
    /// of row tracking.
    row_ranges: Option<Arc<[RowRange]>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    column_update_selection: Option<ColumnUpdateSelection>,
    /// Optional IndexedSplit scores, aligned to expanded row ranges.
    #[serde(default)]
    scores: Option<Arc<[f32]>>,
    /// Whether the split can be read raw, without the merge reader: its
    /// physical rows are exactly its logical rows (modulo deletion files).
    /// Mirrors Java `DataSplit#rawConvertible`.
    raw_convertible: bool,
    #[serde(default)]
    is_streaming: bool,
    /// Live grants are local to a catalog session. Serialized rules remain
    /// metadata until TableRead::authorize_splits validates them and their files.
    #[serde(skip)]
    query_auth_grant: Option<Arc<QueryAuthGrant>>,
    /// That this split came from a `query-auth.enabled` table. Unlike the grant
    /// it survives serialization, so a round-tripped split fails closed.
    #[serde(default)]
    query_auth_required: bool,
    /// Share the captured metadata across chunks, like the file lists.
    /// Transported rules are metadata, never a live catalog grant.
    #[serde(default)]
    query_auth_response: Option<Arc<crate::api::AuthTableQueryResponse>>,
}

impl DataSplit {
    pub(super) fn for_object_location(location: &str) -> crate::Result<Self> {
        let mut split = Self::builder()
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(String::new())
            .with_data_files(Vec::new())
            .with_raw_convertible(false)
            .build()?;
        split.object_location = Some(location.into());
        Ok(split)
    }

    pub(super) fn object_location(&self) -> Option<&str> {
        self.object_location.as_deref()
    }

    /// Whether files contain change events rather than a materialized snapshot.
    pub fn is_streaming(&self) -> bool {
        self.is_streaming
    }

    /// Needs authorization even without a grant, so a plan that produced none
    /// still refuses at the read.
    pub(crate) fn planned(mut self, grant: Option<Arc<QueryAuthGrant>>) -> Self {
        self.query_auth_required = true;
        self.query_auth_response = grant
            .as_ref()
            .and_then(|g| g.response())
            .cloned()
            .map(Arc::new);
        self.query_auth_grant = grant;
        self
    }

    /// Whether this split requires catalog authorization before its files may be opened.
    ///
    /// True for a split that came from a `query-auth.enabled` table, including
    /// after transport: the live grant is skipped on serialization, but this
    /// flag and any captured response survive. The flag stays true after
    /// `TableRead::authorize_splits` attaches a live grant, so it does not mean
    /// "not yet authorized". This is not the same as
    /// [`Self::has_query_auth_rules`]; an unrestricted response still requires
    /// authorization.
    pub fn query_auth_required(&self) -> bool {
        self.query_auth_required
    }

    pub(crate) fn query_auth_grant(&self) -> Option<&Arc<QueryAuthGrant>> {
        self.query_auth_grant.as_ref()
    }

    pub(crate) fn query_auth_response(&self) -> Option<&crate::api::AuthTableQueryResponse> {
        self.query_auth_response.as_deref()
    }

    /// Whether the server attached rules to this split's read: its row counts
    /// and column statistics then describe rows the read will not return as
    /// they are.
    ///
    /// An unrestricted response has no such rules but may still require
    /// authorization; use [`Self::query_auth_required`] for that.
    pub fn has_query_auth_rules(&self) -> bool {
        self.query_auth_grant
            .as_ref()
            .map(|grant| !grant.is_unrestricted())
            .unwrap_or_else(|| {
                self.query_auth_response.as_ref().is_some_and(|response| {
                    response
                        .filter
                        .as_ref()
                        .is_some_and(|filters| !filters.is_empty())
                        || response
                            .column_masking
                            .iter()
                            .flat_map(|masks| masks.keys())
                            .any(|name| !super::query_auth::is_inert_system_mask(name))
                })
            })
    }

    pub fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    pub fn partition(&self) -> &BinaryRow {
        &self.partition
    }
    pub fn bucket(&self) -> i32 {
        self.bucket
    }
    pub fn bucket_path(&self) -> &str {
        &self.bucket_path
    }
    pub fn total_buckets(&self) -> i32 {
        self.total_buckets.unwrap_or(1)
    }

    pub(crate) fn declared_total_buckets(&self) -> Option<i32> {
        self.total_buckets
    }

    pub(crate) fn restore_bucket_layout(mut self, source: &Self) -> Self {
        self.bucket_path = source.bucket_path.clone();
        self.total_buckets = source.total_buckets;
        self
    }

    pub fn data_files(&self) -> &[DataFileMeta] {
        &self.data_files
    }

    /// Physical bytes of the data files, even when the split selects only some rows.
    /// Unknown (negative) sizes contribute zero, as in [`Plan::planned_data_file_bytes`].
    pub fn total_size(&self) -> u64 {
        self.data_files.iter().fold(0_u64, |total, file| {
            total.saturating_add(u64::try_from(file.file_size).unwrap_or(0))
        })
    }

    /// Deletion files for each data file (same order as `data_files`); `None` = no deletion file for that data file.
    pub fn data_deletion_files(&self) -> Option<&[Option<DeletionFile>]> {
        self.data_deletion_files.as_deref()
    }

    pub fn row_ranges(&self) -> Option<&[RowRange]> {
        self.row_ranges.as_deref()
    }

    pub fn scores(&self) -> Option<&[f32]> {
        self.scores.as_deref()
    }

    /// Attach scores in the order of the supplied ranges, ascending within each range, as in Java IndexedSplit.
    pub fn with_scores(mut self, scores: Vec<f32>) -> crate::Result<Self> {
        validate_scores(self.row_ranges(), &scores)?;
        self.scores = Some(scores.into());
        Ok(self)
    }

    pub(super) fn ordered_for_score_projection(&self) -> crate::Result<Cow<'_, Self>> {
        let (Some(ranges), Some(scores)) = (self.row_ranges(), self.scores()) else {
            return Ok(Cow::Borrowed(self));
        };
        validate_scores(Some(ranges), scores)?;
        if ranges
            .iter()
            .any(|range| range.from() < 0 || range.to() < range.from())
        {
            return Err(crate::Error::DataInvalid {
                message: "Scored ranges must be nonnegative and nonempty".into(),
                source: None,
            });
        }
        if ranges.windows(2).all(|pair| pair[0].to() < pair[1].from()) {
            return Ok(Cow::Borrowed(self));
        }

        // Java assigns scores in wire order. Move each range together with its
        // score slice before handing the selection to position-ordered readers.
        let mut remaining = scores;
        let mut spans: Vec<_> = ranges
            .iter()
            .map(|range| {
                let (span, rest) = remaining.split_at(range.count() as usize);
                remaining = rest;
                (range, span)
            })
            .collect();
        spans.sort_unstable_by_key(|(range, _)| range.from());
        if spans
            .windows(2)
            .any(|pair| pair[0].0.to() >= pair[1].0.from())
        {
            return Err(crate::Error::DataInvalid {
                message: "Scored ranges must be disjoint".into(),
                source: None,
            });
        }
        let mut ordered_ranges = Vec::with_capacity(ranges.len());
        let mut ordered_scores = Vec::with_capacity(scores.len());
        for (range, span) in spans {
            ordered_ranges.push(range.clone());
            ordered_scores.extend_from_slice(span);
        }
        let mut ordered = self.clone();
        ordered.row_ranges = Some(ordered_ranges.into());
        ordered.scores = Some(ordered_scores.into());
        Ok(Cow::Owned(ordered))
    }

    pub(super) fn has_unanchored_vectors(&self) -> bool {
        let is_vector = |file: &DataFileMeta| is_vector_store_file_name(&file.file_name);
        let files = self.data_files();
        files.iter().any(is_vector)
            && (!files.iter().any(is_data_evolution_normal_file)
                || group_by_overlapping_row_id(files.to_vec())
                    .iter()
                    .any(|group| {
                        !group.iter().any(is_data_evolution_normal_file)
                            && group.iter().any(is_vector)
                    }))
    }

    pub(super) fn with_column_update_selection(mut self, ranges: Option<Vec<RowRange>>) -> Self {
        // Only unanchored vector merges choose versions from the original
        // selection. Even equal ranges can have competing versions.
        if self.is_streaming && self.data_files.len() > 1 && self.has_unanchored_vectors() {
            self.column_update_selection = Some(ColumnUpdateSelection {
                ranges: ranges.map(Into::into),
            });
        }
        self
    }

    pub(super) fn column_update_ranges<'a>(
        &'a self,
        requested: Option<&'a [RowRange]>,
    ) -> Option<&'a [RowRange]> {
        match &self.column_update_selection {
            Some(selection) => selection.ranges.as_deref(),
            None => requested,
        }
    }

    /// Narrow an already planned split without rebuilding or copying its file
    /// and deletion-vector metadata. Ranges use the same coordinate system as
    /// the existing `row_ranges` field.
    pub(crate) fn with_selected_row_ranges(mut self, ranges: Vec<RowRange>) -> Self {
        // Scores describe the old selection; callers must supply scores for
        // the new one explicitly rather than silently misaligning them.
        self.scores = None;
        self.row_ranges = Some(ranges.into());
        self
    }

    /// Select one data-evolution file group from a live plan. Retain its
    /// authorization and the deletion vector associated with each selected
    /// file; rebuilding a split from metadata would discard the live grant.
    pub(super) fn for_data_evolution_files(&self, files: Vec<DataFileMeta>) -> Self {
        let mut split = self.clone();
        split.data_deletion_files = self.data_deletion_files.as_ref().map(|_| {
            files
                .iter()
                .map(|file| self.deletion_file_for_data_file(file).cloned())
                .collect::<Vec<_>>()
                .into()
        });
        split.raw_convertible = files.len() == 1;
        split.data_files = files.into();
        split.scores = None;
        split
    }

    /// A partial-column rewrite preserves the physical row-ID slots, including
    /// rows already hidden by a deletion vector. The vector stays attached to
    /// the original normal file at commit time, rather than filtering the
    /// ordinary-column input and shifting the replacement column's positions.
    pub(super) fn for_data_evolution_rewrite(&self, files: Vec<DataFileMeta>) -> Self {
        let mut split = self.for_data_evolution_files(files);
        split.data_deletion_files = None;
        split.row_ranges = None;
        split
    }

    /// Java PrimaryKeySortedIndexResult preserves each non-raw split whole,
    /// and turns raw splits into single-file merge-reader inputs. Its ranges
    /// address physical positions, including when the file tracks row IDs.
    pub(crate) fn for_pk_index_file(&self, file_index: usize) -> Self {
        let mut split = self.clone();
        split.data_files = vec![self.data_files[file_index].clone()].into();
        split.data_deletion_files = self
            .data_deletion_files
            .as_ref()
            .map(|files| vec![files[file_index].clone()].into());
        split.row_ranges = None;
        split.scores = None;
        split.raw_convertible = false;
        split
    }

    /// Whether this split can be read raw (no sort-merge needed); see the
    /// field doc. Mirrors Java `DataSplit#rawConvertible`.
    pub fn raw_convertible(&self) -> bool {
        self.raw_convertible
    }

    /// Physical files in scan order, following Java DataSplit.convertToRawFiles.
    /// A file reader still needs to honor the projection and deletion vectors.
    pub fn convert_to_raw_files(&self) -> Option<&[DataFileMeta]> {
        self.raw_convertible().then(|| self.data_files())
    }

    /// Whether this primary-key split is safe to read raw when deletion
    /// vectors provide row-level filtering.
    ///
    /// This is deliberately stronger than [`Self::raw_convertible`]: direct
    /// or deserialized splits may bypass scan planning, so every file must
    /// also be compacted and known not to contain retract rows.
    pub(crate) fn is_fully_materialized_pk_dv(&self) -> bool {
        self.raw_convertible
            && self
                .data_files
                .iter()
                .all(|file| file.level != 0 && file.delete_row_count == Some(0))
    }

    /// Returns the deletion file for the data file at the given index, if any. `None` at that index means no deletion file.
    pub fn deletion_file_for_data_file_index(&self, index: usize) -> Option<&DeletionFile> {
        self.data_deletion_files
            .as_deref()?
            .get(index)
            .and_then(Option::as_ref)
    }

    /// Returns the deletion file for the given data file (by file name), if any.
    pub fn deletion_file_for_data_file(&self, file: &DataFileMeta) -> Option<&DeletionFile> {
        let index = self
            .data_files
            .iter()
            .position(|f| f.file_name == file.file_name)?;
        self.deletion_file_for_data_file_index(index)
    }

    /// Full path for a single data file in this split, respecting `_EXTERNAL_PATH`.
    pub fn data_file_path(&self, file: &DataFileMeta) -> String {
        file.data_file_path(&self.bucket_path)
    }

    /// Sum of the physical row counts this split knows about.
    ///
    /// Files whose count is [`DataFileMeta::ROW_COUNT_UNKNOWN`] contribute
    /// nothing, so the result is a lower bound, not a total. Ask
    /// [`Self::row_counts_known`] before presenting it as one.
    pub fn row_count(&self) -> i64 {
        if let Some(ranges) = &self.row_ranges {
            return RowRange::total_count(ranges).unwrap_or(i64::MAX);
        }
        self.data_files
            .iter()
            .filter(|f| f.row_count_known())
            .fold(0i64, |sum, file| sum.saturating_add(file.row_count))
    }

    /// Whether every file has a real row count and the total fits in an i64.
    ///
    /// False for splits planned without a manifest (`type=format-table`), where
    /// the only honest answer about row counts is "unknown".
    pub fn row_counts_known(&self) -> bool {
        if self.object_location.is_some() {
            return false;
        }
        if let Some(ranges) = &self.row_ranges {
            return RowRange::total_count(ranges).is_some();
        }
        self.data_files
            .iter()
            .try_fold(0i64, |sum, file| {
                file.row_count_known().then_some(())?;
                sum.checked_add(file.row_count)
            })
            .is_some()
    }

    /// Returns the merged row count if it can be computed.
    ///
    /// Two paths, checked in the same order as Java:
    /// 1. Raw convertible splits (with all deletion-file cardinalities known):
    ///    physical row counts equal logical row counts, so sum `row_count`
    ///    minus deleted rows. Splits that need the sort-merge reader may
    ///    collapse multiple versions of a key into one row, so their physical
    ///    counts are only an upper bound and are never reported.
    /// 2. If all files have `first_row_id` (data evolution mode): merge
    ///    overlapping row ID ranges and take max row count per group, or
    ///    the union for streaming groups with only column updates.
    ///
    /// Returns `None` otherwise, and always `None` when any file's row count is
    /// [`DataFileMeta::ROW_COUNT_UNKNOWN`] — no arithmetic over a placeholder
    /// produces a number a caller may trust.
    ///
    /// Also `None` under a query-auth row filter, which drops rows the count
    /// includes, as Java `QueryAuthSplit` does.
    ///
    /// Reference: [DataSplit.mergedRowCount()](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/table/source/DataSplit.java#L133)
    pub fn merged_row_count(&self) -> Option<i64> {
        self.merged_row_count_impl(false)
    }

    pub(super) fn row_count_for_limit(&self) -> Option<i64> {
        self.merged_row_count_impl(true)
    }

    fn merged_row_count_impl(&self, for_limit: bool) -> Option<i64> {
        if self.diff_before.is_some() {
            return None;
        }
        if self.object_location.is_some() {
            return None;
        }
        if self
            .query_auth_grant
            .as_ref()
            .map(|grant| !grant.rules().filters.is_empty())
            .unwrap_or_else(|| {
                self.query_auth_response.as_ref().is_some_and(|response| {
                    response
                        .filter
                        .as_ref()
                        .is_some_and(|filters| !filters.is_empty())
                })
            })
        {
            return None;
        }
        if let Some(ranges) = &self.row_ranges {
            // As in Java IndexedSplit, a DV's cardinality cannot tell us
            // which deleted rows overlap the selected ranges.
            if self
                .data_deletion_files
                .as_ref()
                .is_some_and(|files| files.iter().any(Option::is_some))
            {
                return None;
            }
            return RowRange::total_count(ranges);
        }
        if !self.row_counts_known() {
            return None;
        }
        if let Some(count) = self.raw_merged_row_count() {
            return Some(count);
        }
        self.data_evolution_merged_row_count(for_limit)
    }

    /// Physical row count minus deletions, valid only for raw convertible
    /// splits with all deletion-file cardinalities known.
    ///
    /// Mirrors Java `rawMergedRowCountAvailable` + `rawMergedRowCount`.
    fn raw_merged_row_count(&self) -> Option<i64> {
        if !self.raw_convertible {
            return None;
        }
        match &self.data_deletion_files {
            None => Some(self.row_count()),
            Some(deletion_files) => {
                let mut total = 0i64;
                for (i, file) in self.data_files.iter().enumerate() {
                    let deleted_count = match deletion_files.get(i).and_then(|df| df.as_ref()) {
                        None => 0,
                        Some(df) => df.cardinality()?,
                    };
                    total += file.row_count - deleted_count;
                }
                Some(total)
            }
        }
    }

    /// Check if data evolution merged row count is available and compute it.
    ///
    /// Available when all files have `first_row_id` set. This is used for
    /// data evolution mode where files may have overlapping row ID ranges.
    ///
    /// Normally the longest file anchors a group. A streaming column-only
    /// group instead spans the union of its overlapping row-ID ranges.
    ///
    /// Reference: [DataSplit.dataEvolutionMergedRowCount()](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/table/source/DataSplit.java#L174)
    fn data_evolution_merged_row_count(&self, for_limit: bool) -> Option<i64> {
        // Check all files have first_row_id
        if self.data_files.iter().any(|f| f.first_row_id.is_none()) {
            return None;
        }

        if self.data_files.is_empty() {
            return Some(0);
        }

        let groups = group_by_overlapping_row_id(self.data_files.to_vec());
        let mut sum = 0i64;
        for group in &groups {
            // A superseded vector can extend the union past the rows emitted
            // with a BLOB. Java counts the longest file for LIMIT pushdown.
            let vector_limit = for_limit
                && group
                    .iter()
                    .any(|file| is_vector_store_file_name(&file.file_name));
            let count = if self.is_streaming
                && !vector_limit
                && !group.iter().any(is_data_evolution_normal_file)
            {
                column_update_range(group).ok()?.count()
            } else {
                group.iter().map(|f| f.row_count).max()?
            };
            sum = sum.checked_add(count)?;
        }
        if let Some(deletion_files) = &self.data_deletion_files {
            for deletion_file in deletion_files.iter().flatten() {
                sum -= deletion_file.cardinality()?;
            }
        }

        Some(sum)
    }

    pub fn builder() -> DataSplitBuilder {
        DataSplitBuilder::new()
    }

    pub(super) fn diff_bucket(before: Vec<Self>, after: Vec<Self>) -> Option<Self> {
        // Deleted keys have no after-image.
        let mut split = after.first()?.clone();
        split.data_files = after
            .iter()
            .flat_map(|s| s.data_files().iter().cloned())
            .collect();
        if after.iter().any(|s| s.data_deletion_files.is_some()) {
            split.data_deletion_files = Some(
                after
                    .iter()
                    .flat_map(|s| {
                        (0..s.data_files.len()).map(move |i| {
                            s.data_deletion_files.as_ref().and_then(|dv| dv[i].clone())
                        })
                    })
                    .collect(),
            );
        }
        split.raw_convertible = false;
        split.diff_before = Some(before.into());
        Some(split)
    }

    /// A bare DataSplit frame has no authorization marker and must refuse.
    /// SplitSerializer can instead transport the Java QueryAuthSplit wrapper.
    fn ensure_serializable_without_grant(&self) -> crate::Result<()> {
        if self.diff_before.is_some() {
            return Err(crate::Error::Unsupported {
                message: "Incremental diff pairs require native serialization".into(),
            });
        }
        if self.object_location.is_some() {
            return Err(crate::Error::Unsupported {
                message: "Object table splits require native serialization".into(),
            });
        }
        if self.query_auth_required {
            return Err(crate::table::query_auth::unsupported(
                "a split of such a table cannot be serialized to the cross-language \
                 format, which has no field to carry the authorization with it",
            ));
        }
        Ok(())
    }

    /// Serialize the DataSplit fields to Java `DataSplit#serialize` (version 9) binary.
    /// Byte-compatible with `compatibility/datasplit-v9`. Row ranges are not part of the
    /// format; `serialize_split_v1` wraps a row-range split as an `IndexedSplit` instead.
    pub fn serialize(&self) -> crate::Result<Vec<u8>> {
        self.ensure_serializable_without_grant()?;
        let mut out = Vec::new();
        out.extend_from_slice(&SPLIT_MAGIC.to_be_bytes());
        out.extend_from_slice(&SPLIT_VERSION.to_be_bytes());
        out.extend_from_slice(&self.snapshot_id.to_be_bytes());
        let p = self.partition.to_serialized_bytes(); // serializeBinaryRow: writeInt(len) + [arity+data]
        out.extend_from_slice(&(p.len() as i32).to_be_bytes());
        out.extend_from_slice(&p);
        out.extend_from_slice(&self.bucket.to_be_bytes());
        write_java_utf(&mut out, &self.bucket_path)?;
        match self.total_buckets {
            Some(total) => {
                out.push(1);
                out.extend_from_slice(&total.to_be_bytes());
            }
            None => out.push(0),
        }
        out.extend_from_slice(&0i32.to_be_bytes()); // deprecated beforeFiles count
        out.push(0); // beforeDeletionFiles = null list
        out.extend_from_slice(&(self.data_files.len() as i32).to_be_bytes());
        for f in self.data_files.iter() {
            let d = f.to_serialized_row_data()?;
            out.extend_from_slice(&(d.len() as i32).to_be_bytes());
            out.extend_from_slice(&d);
        }
        write_deletion_list(&mut out, self.data_deletion_files.as_deref())?;
        out.push(u8::from(self.is_streaming));
        out.push(u8::from(self.raw_convertible));
        Ok(out)
    }

    /// Parse a Java DataSplit or IndexedSplit body, or a SplitSerializer v1 frame.
    /// Both the current version and the legacy v8 layout are accepted.
    /// Consumes the entire buffer; trailing bytes are an error.
    pub fn deserialize(data: &[u8]) -> crate::Result<DataSplit> {
        let mut cur = data;
        let split = if data.starts_with(&INDEXED_SPLIT_MAGIC.to_be_bytes()) {
            Self::read_indexed_body(&mut cur)?
        } else if data.starts_with(&SPLIT_SER_MAGIC.to_be_bytes()) {
            return Self::deserialize_split_v1(data);
        } else {
            Self::read_body(&mut cur)?
        };
        if !cur.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: format!("{} trailing bytes after DataSplit", cur.len()),
                source: None,
            });
        }
        Ok(split)
    }

    /// Read a `DataSplit` body from the cursor, leaving it positioned after the body
    /// (used both by `deserialize` and the SPLIT_V1 frame reader).
    pub(super) fn read_body(cur: &mut &[u8]) -> crate::Result<DataSplit> {
        let magic = read_i64(cur)?;
        if magic != SPLIT_MAGIC {
            return Err(crate::Error::DataInvalid {
                message: format!("invalid DataSplit magic: {magic:#018x}"),
                source: None,
            });
        }
        match read_i32(cur)? {
            SPLIT_VERSION => {
                Self::read_body_after_version(cur, DataFileMetaRowLayout::WriteColsSequences)
            }
            SPLIT_VERSION_LEGACY_WRITE_COLS => {
                Self::read_body_after_version(cur, DataFileMetaRowLayout::WriteCols)
            }
            version => Err(crate::Error::Unsupported {
                message: format!(
                    "DataSplit version {version} not supported \
                     (only v{SPLIT_VERSION_LEGACY_WRITE_COLS} and v{SPLIT_VERSION})"
                ),
            }),
        }
    }

    /// Read the fields following the magic + version header of a `DataSplit` body. Only the
    /// per-file `DataFileMeta` row layout varies between the supported versions.
    fn read_body_after_version(
        cur: &mut &[u8],
        file_layout: DataFileMetaRowLayout,
    ) -> crate::Result<DataSplit> {
        let snapshot_id = read_i64(cur)?;

        let part_len = read_i32(cur)?;
        if part_len < 0 {
            return Err(crate::Error::DataInvalid {
                message: "negative partition length".into(),
                source: None,
            });
        }
        let part_bytes = take(cur, part_len as usize)?;
        let partition = BinaryRow::from_serialized_bytes(part_bytes)?;

        let bucket = read_i32(cur)?;
        let bucket_path = read_java_utf(cur)?;

        let total_buckets = if read_u8(cur)? == 0 {
            None
        } else {
            Some(read_i32(cur)?)
        };

        let before_files_n = read_i32(cur)?; // deprecated, always 0 on write
        if before_files_n != 0 {
            return Err(crate::Error::Unsupported {
                message: format!("non-empty beforeFiles ({before_files_n}) not supported"),
            });
        }
        // `beforeDeletionFiles` is always a null list on write; a non-null list
        // is rejected rather than silently dropped (Java treats such a split as
        // invalid), matching the `beforeFiles` handling above.
        if read_deletion_list(cur)?.is_some() {
            return Err(crate::Error::Unsupported {
                message: "non-null beforeDeletionFiles not supported".to_string(),
            });
        }

        let data_files_n = read_i32(cur)?;
        if data_files_n < 0 {
            return Err(crate::Error::DataInvalid {
                message: "negative data_files count".into(),
                source: None,
            });
        }
        // Bound the eager reservation by the remaining bytes: each entry is at least a
        // 4-byte length prefix, so a crafted huge count cannot reserve more than the
        // buffer could ever hold. Underrun is still caught per-element below.
        let mut data_files = Vec::with_capacity((data_files_n as usize).min(cur.len() / 4));
        for _ in 0..data_files_n {
            let len = read_i32(cur)?;
            if len < 0 {
                return Err(crate::Error::DataInvalid {
                    message: "negative DataFileMeta length".into(),
                    source: None,
                });
            }
            let row = take(cur, len as usize)?;
            data_files.push(DataFileMeta::from_serialized_row_data(row, file_layout)?);
        }

        let data_deletion_files = read_deletion_list(cur)?;
        let is_streaming = read_u8(cur)? != 0;
        let raw_convertible = read_u8(cur)? != 0;

        let mut builder = DataSplitBuilder::new()
            .with_snapshot(snapshot_id)
            .with_partition(partition)
            .with_bucket(bucket)
            .with_bucket_path(bucket_path)
            .with_total_buckets(total_buckets.unwrap_or(1))
            .with_data_files(data_files)
            .with_raw_convertible(raw_convertible)
            .with_streaming(is_streaming);
        if let Some(dels) = data_deletion_files {
            builder = builder.with_data_deletion_files(dels);
        }
        let mut split = builder.build()?;
        split.total_buckets = total_buckets;
        Ok(split)
    }

    /// Java `SplitSerializer#serialize` frame: magic + version + type id + body. The cross-language
    /// entry point. A plain split serializes as `DataSplit` (type 1); a split carrying row ranges as
    /// `IndexedSplit` (type 3) wrapping the DataSplit body plus the ranges. Authorized metadata
    /// uses `QueryAuthSplit` (type 5), retaining the complete captured REST response. Byte-compatible with
    /// `compatibility/split-v1-data` / `split-v1-indexed`.
    ///
    /// V1 carries only the physical row ranges. Use native serde to retain
    /// the original column update selection across chunk or slice boundaries.
    pub fn serialize_split_v1(&self) -> crate::Result<Vec<u8>> {
        self.serialize_split_v1_with_scores(self.scores())
    }

    /// Serialize aligned vector scores using Java's IndexedSplit wire format.
    /// Scores belong to the selection, in the order of the supplied ranges, ascending within each range.
    pub fn serialize_split_v1_with_scores(&self, scores: Option<&[f32]>) -> crate::Result<Vec<u8>> {
        if self.query_auth_required {
            let response = self
                .query_auth_grant
                .as_ref()
                .and_then(|grant| grant.response())
                .or(self.query_auth_response.as_deref())
                .ok_or_else(|| {
                    crate::table::query_auth::unsupported(
                        "the split has no live wire authorization",
                    )
                })?;
            // The nested DataSplit contains metadata only. The outer frame
            // carries the rules and cannot decode as an ordinary DataSplit.
            let mut metadata = self.clone();
            metadata.query_auth_required = false;
            metadata.query_auth_grant = None;
            let mut out = Vec::new();
            out.extend_from_slice(&SPLIT_SER_MAGIC.to_be_bytes());
            out.extend_from_slice(&SPLIT_SER_VERSION.to_be_bytes());
            out.extend_from_slice(&SPLIT_SER_TYPE_QUERY_AUTH_SPLIT.to_be_bytes());
            out.extend_from_slice(&metadata.serialize_split_v1_with_scores(scores)?);
            write_auth_response(&mut out, response)?;
            return Ok(out);
        }
        self.ensure_serializable_without_grant()?;
        if let Some(scores) = scores {
            validate_scores(self.row_ranges(), scores)?;
        }
        let mut out = Vec::new();
        out.extend_from_slice(&SPLIT_SER_MAGIC.to_be_bytes());
        out.extend_from_slice(&SPLIT_SER_VERSION.to_be_bytes());
        match &self.row_ranges {
            None => {
                out.extend_from_slice(&SPLIT_SER_TYPE_DATA_SPLIT.to_be_bytes());
                out.extend_from_slice(&self.serialize()?);
            }
            Some(ranges) => {
                out.extend_from_slice(&SPLIT_SER_TYPE_INDEXED_SPLIT.to_be_bytes());
                // IndexedSplit#serialize: magic + version + DataSplit body + ranges + scores.
                out.extend_from_slice(&INDEXED_SPLIT_MAGIC.to_be_bytes());
                out.extend_from_slice(&INDEXED_SPLIT_VERSION.to_be_bytes());
                out.extend_from_slice(&self.serialize()?);
                out.extend_from_slice(&(ranges.len() as i32).to_be_bytes());
                for r in ranges.iter() {
                    out.extend_from_slice(&r.from().to_be_bytes());
                    out.extend_from_slice(&r.to().to_be_bytes());
                }
                match scores {
                    None => out.push(0),
                    Some(scores) => {
                        out.push(1);
                        out.extend_from_slice(&(scores.len() as i32).to_be_bytes());
                        for score in scores {
                            out.extend_from_slice(&score.to_be_bytes());
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    /// Reverse of [`DataSplit::serialize_split_v1`]: parse a Java `SplitSerializer` frame into a
    /// `DataSplit` (type 1), an `IndexedSplit` (type 3, which carries `row_ranges`), or a
    /// `QueryAuthSplit` (type 5, retaining the authorization-required marker without minting
    /// a grant). IndexedSplit scores retain their range alignment. Other type ids are unsupported.
    /// Consumes the entire buffer.
    pub fn deserialize_split_v1(data: &[u8]) -> crate::Result<DataSplit> {
        let mut cur = data;
        let split = Self::read_split_v1(&mut cur, 0)?;
        if !cur.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: format!("{} trailing bytes after SPLIT_V1 frame", cur.len()),
                source: None,
            });
        }
        Ok(split)
    }

    fn read_split_v1(cur: &mut &[u8], depth: usize) -> crate::Result<DataSplit> {
        if depth >= 32 {
            return Err(crate::Error::DataInvalid {
                message: "QueryAuthSplit nesting exceeds 32".into(),
                source: None,
            });
        }
        let magic = read_i64(cur)?;
        if magic != SPLIT_SER_MAGIC {
            return Err(crate::Error::DataInvalid {
                message: format!("invalid SPLIT_V1 magic: {magic:#018x}"),
                source: None,
            });
        }
        let version = read_i32(cur)?;
        if version != SPLIT_SER_VERSION {
            return Err(crate::Error::Unsupported {
                message: format!("SplitSerializer version {version} not supported"),
            });
        }
        let type_id = read_i32(cur)?;
        let split = match type_id {
            SPLIT_SER_TYPE_QUERY_AUTH_SPLIT => {
                let split = Self::read_split_v1(cur, depth + 1)?;
                let response = read_auth_response(cur)?;
                let mut split = split.planned(None);
                split.query_auth_response = Some(Arc::new(response));
                split
            }
            SPLIT_SER_TYPE_DATA_SPLIT => Self::read_body(cur)?,
            SPLIT_SER_TYPE_INDEXED_SPLIT => Self::read_indexed_body(cur)?,
            other => {
                return Err(crate::Error::Unsupported {
                    message: format!("unsupported split type id: {other}"),
                });
            }
        };
        Ok(split)
    }

    fn read_indexed_body(cur: &mut &[u8]) -> crate::Result<DataSplit> {
        let im = read_i64(cur)?;
        if im != INDEXED_SPLIT_MAGIC {
            return Err(crate::Error::DataInvalid {
                message: format!("invalid IndexedSplit magic: {im:#018x}"),
                source: None,
            });
        }
        let iv = read_i32(cur)?;
        if iv != INDEXED_SPLIT_VERSION {
            return Err(crate::Error::Unsupported {
                message: format!("IndexedSplit version {iv} not supported"),
            });
        }
        let body = Self::read_body(cur)?;
        let ranges_n = read_i32(cur)?;
        if ranges_n < 0 {
            return Err(crate::Error::DataInvalid {
                message: "negative row_ranges count".into(),
                source: None,
            });
        }
        // Bound the eager reservation by the remaining bytes: each RowRange is
        // 16 bytes (two i64), so a crafted huge count cannot over-reserve.
        let mut ranges = Vec::with_capacity((ranges_n as usize).min(cur.len() / 16));
        for _ in 0..ranges_n {
            let from = read_i64(cur)?;
            let to = read_i64(cur)?;
            if from > to {
                return Err(crate::Error::DataInvalid {
                    message: format!("row range from {from} > to {to}"),
                    source: None,
                });
            }
            ranges.push(RowRange::new(from, to));
        }
        let mut body = body;
        body.row_ranges = Some(ranges.into());
        if read_u8(cur)? != 0 {
            let count = read_i32(cur)?;
            if count < 0 || count as usize > cur.len() / 4 {
                return Err(crate::Error::DataInvalid {
                    message: "Invalid IndexedSplit scores count".into(),
                    source: None,
                });
            }
            let scores = (0..count)
                .map(|_| read_i32(cur).map(|bits| f32::from_bits(bits as u32)))
                .collect::<crate::Result<Vec<_>>>()?;
            body = body.with_scores(scores)?;
        }
        Ok(body)
    }
}

fn validate_scores(ranges: Option<&[RowRange]>, scores: &[f32]) -> crate::Result<()> {
    let count = ranges.and_then(|ranges| {
        ranges.iter().try_fold(0usize, |count, range| {
            let len = range.to().checked_sub(range.from())?.checked_add(1)?;
            count.checked_add(usize::try_from(len).ok()?)
        })
    });
    if count != Some(scores.len()) || scores.len() > i32::MAX as usize {
        return Err(crate::Error::DataInvalid {
            message: "IndexedSplit scores must align with selected row ranges".into(),
            source: None,
        });
    }
    Ok(())
}

/// Java `DataSplit#MAGIC` / `VERSION` for the serialize format.
const SPLIT_MAGIC: i64 = -2394839472490812314;
const SPLIT_VERSION: i32 = 9;
/// Java bumped `DataSplit#VERSION` to 9 when it appended `_WRITE_COLS_SEQUENCES` to
/// `DataFileMeta.SCHEMA`. The split body is unchanged; only the per-file row grew, so
/// v8 bodies stay readable by decoding their files with the older row layout.
const SPLIT_VERSION_LEGACY_WRITE_COLS: i32 = 8;

/// Java `SplitSerializer` frame: magic "SPLIT_V1", version, and the `DataSplit` type id.
const SPLIT_SER_MAGIC: i64 = 0x53504C49545F5631; // "SPLIT_V1"
const SPLIT_SER_VERSION: i32 = 1;
const SPLIT_SER_TYPE_DATA_SPLIT: i32 = 1;
const SPLIT_SER_TYPE_INDEXED_SPLIT: i32 = 3;
const SPLIT_SER_TYPE_QUERY_AUTH_SPLIT: i32 = 5;

fn write_auth_response(
    out: &mut Vec<u8>,
    response: &crate::api::AuthTableQueryResponse,
) -> crate::Result<()> {
    fn string(out: &mut Vec<u8>, value: &str) -> crate::Result<()> {
        let length = i32::try_from(value.len()).map_err(|e| crate::Error::DataInvalid {
            message: e.to_string(),
            source: None,
        })?;
        out.extend_from_slice(&length.to_be_bytes());
        out.extend_from_slice(value.as_bytes());
        Ok(())
    }
    out.push(1);
    match &response.filter {
        None => out.push(0),
        Some(filters) => {
            out.push(1);
            out.extend_from_slice(&(filters.len() as i32).to_be_bytes());
            for filter in filters {
                string(out, filter)?;
            }
        }
    }
    match &response.column_masking {
        None => out.push(0),
        Some(masks) => {
            out.push(1);
            out.extend_from_slice(&(masks.len() as i32).to_be_bytes());
            let mut masks: Vec<_> = masks.iter().collect();
            // Java's TreeMap compares UTF-16 units, including supplementary keys.
            masks.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            for (name, mask) in masks {
                string(out, name)?;
                string(out, mask)?;
            }
        }
    }
    Ok(())
}

/// Decode captured rules as metadata. A reader must still obtain a live grant.
fn read_auth_response(cur: &mut &[u8]) -> crate::Result<crate::api::AuthTableQueryResponse> {
    fn string(cur: &mut &[u8]) -> crate::Result<String> {
        let length = read_i32(cur)?;
        if length < 0 {
            return Err(crate::Error::DataInvalid {
                message: "NULL authorization rule in QueryAuthSplit".into(),
                source: None,
            });
        }
        let bytes = take(cur, length as usize)?;
        std::str::from_utf8(bytes)
            .map(str::to_string)
            .map_err(|e| crate::Error::DataInvalid {
                message: e.to_string(),
                source: None,
            })
    }
    fn count(cur: &mut &[u8], multiplier: usize) -> crate::Result<usize> {
        let count = read_i32(cur)?;
        if count < 0 || count as usize > cur.len() / (4 * multiplier) {
            return Err(crate::Error::DataInvalid {
                message: "invalid QueryAuthSplit rule count".into(),
                source: None,
            });
        }
        Ok(count as usize)
    }
    let mut response = crate::api::AuthTableQueryResponse {
        filter: None,
        column_masking: None,
    };
    if read_u8(cur)? == 0 {
        return Ok(response);
    }
    if read_u8(cur)? != 0 {
        let mut filters = Vec::new();
        for _ in 0..count(cur, 1)? {
            filters.push(string(cur)?);
        }
        response.filter = Some(filters);
    }
    if read_u8(cur)? != 0 {
        let mut masks = std::collections::HashMap::new();
        for _ in 0..count(cur, 2)? {
            masks.insert(string(cur)?, string(cur)?);
        }
        response.column_masking = Some(masks);
    }
    Ok(response)
}

/// Java `IndexedSplit#MAGIC` / `VERSION`.
const INDEXED_SPLIT_MAGIC: i64 = -938472394838495695;
const INDEXED_SPLIT_VERSION: i32 = 1;

/// Java `DataOutput#writeUTF`: modified UTF-8 over UTF-16 code units, prefixed by the u16
/// byte length. NUL and chars >= U+0800 (incl. surrogates for supplementary chars) take 2-3
/// bytes. Errors if the encoded form exceeds 65535 bytes, as Java throws UTFDataFormatException.
fn write_java_utf(out: &mut Vec<u8>, s: &str) -> crate::Result<()> {
    let byte_len: usize = s
        .encode_utf16()
        .map(|c| {
            if (0x0001..=0x007F).contains(&c) {
                1
            } else if c > 0x07FF {
                3
            } else {
                2
            }
        })
        .sum();
    if byte_len > 0xFFFF {
        return Err(crate::Error::DataInvalid {
            message: format!("string too long for writeUTF: {byte_len} bytes (max 65535)"),
            source: None,
        });
    }
    out.extend_from_slice(&(byte_len as u16).to_be_bytes());
    for c in s.encode_utf16() {
        if (0x0001..=0x007F).contains(&c) {
            out.push(c as u8);
        } else if c > 0x07FF {
            out.push(0xE0 | (c >> 12) as u8);
            out.push(0x80 | ((c >> 6) & 0x3F) as u8);
            out.push(0x80 | (c & 0x3F) as u8);
        } else {
            out.push(0xC0 | (c >> 6) as u8);
            out.push(0x80 | (c & 0x3F) as u8);
        }
    }
    Ok(())
}

/// Java `DeletionFile#serializeList`: `0` = null list; else `1` + count + per entry
/// (`0` = null, or `1` + path + offset + length + cardinality, -1 when absent).
fn write_deletion_list(
    out: &mut Vec<u8>,
    files: Option<&[Option<DeletionFile>]>,
) -> crate::Result<()> {
    match files {
        None => out.push(0),
        Some(list) => {
            out.push(1);
            out.extend_from_slice(&(list.len() as i32).to_be_bytes());
            for f in list {
                match f {
                    None => out.push(0),
                    Some(df) => {
                        out.push(1);
                        write_java_utf(out, df.path())?;
                        out.extend_from_slice(&df.offset().to_be_bytes());
                        out.extend_from_slice(&df.length().to_be_bytes());
                        out.extend_from_slice(&df.cardinality().unwrap_or(-1).to_be_bytes());
                    }
                }
            }
        }
    }
    Ok(())
}

/// Advances `cur` by `n` bytes, returning the consumed slice. Errors on underrun.
pub(super) fn take<'a>(cur: &mut &'a [u8], n: usize) -> crate::Result<&'a [u8]> {
    if cur.len() < n {
        return Err(crate::Error::DataInvalid {
            message: format!("buffer underrun: need {n}, have {}", cur.len()),
            source: None,
        });
    }
    let (head, tail) = cur.split_at(n);
    *cur = tail;
    Ok(head)
}

fn read_u8(cur: &mut &[u8]) -> crate::Result<u8> {
    Ok(take(cur, 1)?[0])
}

fn read_i16(cur: &mut &[u8]) -> crate::Result<i16> {
    Ok(i16::from_be_bytes(take(cur, 2)?.try_into().unwrap()))
}

pub(super) fn read_i32(cur: &mut &[u8]) -> crate::Result<i32> {
    Ok(i32::from_be_bytes(take(cur, 4)?.try_into().unwrap()))
}

pub(super) fn read_i64(cur: &mut &[u8]) -> crate::Result<i64> {
    Ok(i64::from_be_bytes(take(cur, 8)?.try_into().unwrap()))
}

fn utf_err() -> crate::Error {
    crate::Error::DataInvalid {
        message: "invalid modified UTF-8 in split".into(),
        source: None,
    }
}

/// Reverse of [`write_java_utf`]: `u16` byte-length prefix + modified UTF-8. Each UTF-16 code
/// unit is encoded independently, so a supplementary char arrives as two 3-byte surrogate units;
/// collect the raw `u16` units and let [`String::from_utf16`] pair the surrogates.
pub(super) fn read_java_utf(cur: &mut &[u8]) -> crate::Result<String> {
    let len = read_i16(cur)? as u16 as usize;
    let bytes = take(cur, len)?;
    let mut units: Vec<u16> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        let (unit, adv) = if b & 0x80 == 0 {
            // 1-byte: 0xxxxxxx (includes raw 0x00)
            (b as u16, 1)
        } else if b & 0xE0 == 0xC0 {
            // 2-byte: 110xxxxx 10xxxxxx (0xC0 0x80 is Java's encoding of '\0')
            if i + 1 >= bytes.len() || bytes[i + 1] & 0xC0 != 0x80 {
                return Err(utf_err());
            }
            ((((b & 0x1F) as u16) << 6) | (bytes[i + 1] & 0x3F) as u16, 2)
        } else if b & 0xF0 == 0xE0 {
            // 3-byte: 1110xxxx 10xxxxxx 10xxxxxx
            if i + 2 >= bytes.len() || bytes[i + 1] & 0xC0 != 0x80 || bytes[i + 2] & 0xC0 != 0x80 {
                return Err(utf_err());
            }
            (
                (((b & 0x0F) as u16) << 12)
                    | (((bytes[i + 1] & 0x3F) as u16) << 6)
                    | (bytes[i + 2] & 0x3F) as u16,
                3,
            )
        } else {
            return Err(utf_err());
        };
        units.push(unit);
        i += adv;
    }
    String::from_utf16(&units).map_err(|_| utf_err())
}

/// Reverse of [`write_deletion_list`]: `0` = null list; else `1` + count + per entry
/// (`0` = null, or `1` + path + offset + length + cardinality, where `-1` decodes to `None`).
fn read_deletion_list(cur: &mut &[u8]) -> crate::Result<Option<Vec<Option<DeletionFile>>>> {
    if read_u8(cur)? == 0 {
        return Ok(None);
    }
    let count = read_i32(cur)?;
    if count < 0 {
        return Err(crate::Error::DataInvalid {
            message: format!("deletion list count {count} < 0"),
            source: None,
        });
    }
    // Bound the eager reservation by the remaining bytes: each entry is at least a
    // 1-byte null flag, so a crafted huge count cannot over-reserve.
    let mut out = Vec::with_capacity((count as usize).min(cur.len()));
    for _ in 0..count {
        if read_u8(cur)? == 0 {
            out.push(None);
        } else {
            let path = read_java_utf(cur)?;
            let offset = read_i64(cur)?;
            let length = read_i64(cur)?;
            let cardinality = read_i64(cur)?;
            let cardinality = if cardinality == -1 {
                None
            } else {
                Some(cardinality)
            };
            out.push(Some(DeletionFile::new(path, offset, length, cardinality)));
        }
    }
    Ok(Some(out))
}

/// Builder for [DataSplit].
///
/// Reference: [DataSplit.Builder](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/table/source/DataSplit.java)
#[derive(Debug)]
pub struct DataSplitBuilder {
    snapshot_id: i64,
    partition: Option<BinaryRow>,
    bucket: i32,
    bucket_path: Option<String>,
    total_buckets: i32,
    data_files: Option<Vec<DataFileMeta>>,
    /// Same length as data_files; `None` at index i = no deletion file for data_files[i].
    data_deletion_files: Option<Vec<Option<DeletionFile>>>,
    row_ranges: Option<Vec<RowRange>>,
    raw_convertible: bool,
    is_streaming: bool,
}

impl DataSplitBuilder {
    pub fn new() -> Self {
        Self {
            // Java DataSplit defaults to zero when no snapshot was scanned.
            snapshot_id: 0,
            partition: None,
            bucket: -1,
            bucket_path: None,
            total_buckets: -1,
            data_files: None,
            data_deletion_files: None,
            row_ranges: None,
            // Splits with no merge semantics (append tables, single-file
            // utility splits) are raw by nature; the merge-tree and
            // data-evolution scan paths set this explicitly per split group.
            raw_convertible: true,
            is_streaming: false,
        }
    }

    pub fn with_snapshot(mut self, snapshot_id: i64) -> Self {
        self.snapshot_id = snapshot_id;
        self
    }
    pub fn with_partition(mut self, partition: BinaryRow) -> Self {
        self.partition = Some(partition);
        self
    }
    pub fn with_bucket(mut self, bucket: i32) -> Self {
        self.bucket = bucket;
        self
    }
    pub fn with_bucket_path(mut self, bucket_path: String) -> Self {
        self.bucket_path = Some(bucket_path);
        self
    }
    pub fn with_total_buckets(mut self, total_buckets: i32) -> Self {
        self.total_buckets = total_buckets;
        self
    }
    pub fn with_data_files(mut self, data_files: Vec<DataFileMeta>) -> Self {
        self.data_files = Some(data_files);
        self
    }

    /// Sets deletion files; length must match data_files. Use `None` at index i when data_files[i] has no deletion file.
    pub fn with_data_deletion_files(
        mut self,
        data_deletion_files: Vec<Option<DeletionFile>>,
    ) -> Self {
        self.data_deletion_files = Some(data_deletion_files);
        self
    }

    pub fn with_row_ranges(mut self, row_ranges: Vec<RowRange>) -> Self {
        self.row_ranges = Some(row_ranges);
        self
    }

    /// Preserve the Java DataSplit event-reading contract.
    pub fn with_streaming(mut self, is_streaming: bool) -> Self {
        self.is_streaming = is_streaming;
        self
    }

    /// Mark whether the split can be read raw; see [`DataSplit::raw_convertible`].
    pub fn with_raw_convertible(mut self, raw_convertible: bool) -> Self {
        self.raw_convertible = raw_convertible;
        self
    }

    pub fn build(self) -> crate::Result<DataSplit> {
        let partition = self
            .partition
            .ok_or_else(|| crate::Error::UnexpectedError {
                message: "DataSplit requires partition".to_string(),
                source: None,
            })?;
        let bucket_path = self
            .bucket_path
            .ok_or_else(|| crate::Error::UnexpectedError {
                message: "DataSplit requires bucket_path".to_string(),
                source: None,
            })?;
        let data_files = self
            .data_files
            .ok_or_else(|| crate::Error::UnexpectedError {
                message: "DataSplit requires data_files".to_string(),
                source: None,
            })?;
        if self.bucket == -1 {
            return Err(crate::Error::UnexpectedError {
                message: "DataSplit requires bucket != -1".to_string(),
                source: None,
            });
        }
        if let Some(ref data_deletion_files) = self.data_deletion_files {
            if data_deletion_files.len() != data_files.len() {
                return Err(crate::Error::UnexpectedError {
                    message: format!(
                        "DataSplit deletion files length {} must match data_files length {}",
                        data_deletion_files.len(),
                        data_files.len()
                    ),
                    source: None,
                });
            }
        }
        Ok(DataSplit {
            diff_before: None,
            query_auth_grant: None,
            query_auth_required: false,
            query_auth_response: None,
            snapshot_id: self.snapshot_id,
            partition: Arc::new(partition),
            #[cfg(feature = "internal-api")]
            partition_spec: None,
            #[cfg(feature = "internal-api")]
            file_columns: None,
            bucket: self.bucket,
            bucket_path: bucket_path.into(),
            total_buckets: Some(self.total_buckets),
            data_files: data_files.into(),
            object_location: None,
            data_deletion_files: self.data_deletion_files.map(Into::into),
            row_ranges: self.row_ranges.map(Into::into),
            column_update_selection: None,
            scores: None,
            raw_convertible: self.raw_convertible,
            is_streaming: self.is_streaming,
        })
    }
}

impl Default for DataSplitBuilder {
    fn default() -> Self {
        Self::new()
    }
}

// ======================= Plan ===============================

// Branches can share data files, snapshot IDs and even schema IDs. Keep the
// source of a row-tracked scan once per plan, including empty worker plans.
#[derive(Debug)]
#[cfg_attr(feature = "internal-api", derive(Serialize, Deserialize))]
struct RowIdPlanSource {
    location: String,
    branch: String,
    schema_id: i64,
    fields: Vec<crate::spec::DataField>,
}

/// Read plan: splits and the snapshot they were planned from.
///
/// Reference: [org.apache.paimon.table.source.PlanImpl](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/table/source/PlanImpl.java)
#[derive(Debug, Clone)]
#[cfg_attr(feature = "internal-api", derive(serde::Serialize, serde::Deserialize))]
pub struct Plan {
    pub(super) splits: Vec<DataSplit>,
    snapshot_id: Option<i64>,
    scan_stats: super::ScanStats,
    /// Uniform count observed before manifest entries were packed into splits.
    #[cfg_attr(feature = "internal-api", serde(skip))]
    pub(super) snapshot_bucket_count: Option<i32>,
    #[cfg_attr(feature = "internal-api", serde(default))]
    used_global_index: bool,
    #[cfg_attr(
        feature = "internal-api",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    row_id_source: Option<Arc<RowIdPlanSource>>,
    // A split transport carries its snapshot ID. The driver owns the read view.
    #[cfg_attr(feature = "internal-api", serde(skip))]
    snapshot: Option<Arc<crate::spec::Snapshot>>,
}

/// Route mutations against complete file groups, as with Java IndexedSplit.dataSplit().
/// Reads keep their row selection. The mutation baseline still goes through all
/// of RowIdPlan's snapshot, file group and deletion-vector checks.
#[cfg(any(feature = "internal-api", test))]
pub fn row_id_plan_for_scan(mut plan: Plan) -> crate::Result<super::RowIdPlan> {
    for split in &mut plan.splits {
        split.row_ranges = None;
        split.scores = None;
    }
    super::RowIdPlan::from_plan(plan)
}

/// Return (first ID, last ID, file count, bytes) without cloning file metadata.
pub(super) fn merge_file_ranges<'a>(
    files: impl IntoIterator<Item = &'a DataFileMeta>,
) -> crate::Result<Vec<(i64, i64, i64, i64)>> {
    let mut ranges = Vec::new();
    for file in files {
        let (start, end) = file
            .row_id_range()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: format!(
                    "First row id or row count is invalid for file '{}'",
                    file.file_name
                ),
                source: None,
            })?;
        ranges.push((start, end, file.file_size));
    }
    Ok(merge_ranges(&mut ranges))
}

// Merge overlapping files transitively. Adjacent ranges remain independently rewritable.
fn merge_ranges(files: &mut [(i64, i64, i64)]) -> Vec<(i64, i64, i64, i64)> {
    files.sort_unstable();
    let mut groups = Vec::new();
    for &(start, end, bytes) in files.iter() {
        if let Some((_, last, count, size)) = groups.last_mut() {
            if start <= *last {
                *last = end.max(*last);
                *count += 1;
                *size += bytes;
                continue;
            }
        }
        groups.push((start, end, 1, bytes));
    }
    groups
}

impl Plan {
    /// Restore a captured plan from its snapshot and typed splits.
    ///
    /// This transports planning metadata; it does not authorize access to the
    /// referenced files. Readers and mutation workers authorize independently.
    pub fn from_splits(snapshot_id: Option<i64>, splits: Vec<DataSplit>) -> Self {
        let mut plan = Self::new(splits);
        plan.snapshot_id = snapshot_id;
        plan
    }

    pub fn new(splits: Vec<DataSplit>) -> Self {
        let mut plan = Self {
            splits,
            snapshot_id: None,
            scan_stats: super::ScanStats::default(),
            snapshot_bucket_count: None,
            used_global_index: false,
            row_id_source: None,
            snapshot: None,
        };
        plan.refresh_final_stats();
        plan.scan_stats.split_candidates_built = plan.splits.len();
        plan.scan_stats.splits_before_limit = plan.splits.len();
        plan
    }

    /// Whether a scalar global index supplied the selection, even for zero matches.
    /// Explicit row ranges and file statistics alone do not imply an index lookup.
    pub fn used_global_index(&self) -> bool {
        self.used_global_index
    }

    pub(super) fn with_global_index_used(mut self, used: bool) -> Self {
        // Scalar and primary-key pruning contribute independently to the same plan.
        self.used_global_index |= used;
        self
    }

    pub(super) fn with_row_id_source(mut self, table: &super::Table) -> Self {
        let schema = table.schema();
        if schema.core_options().row_tracking_enabled() {
            self.row_id_source = Some(Arc::new(RowIdPlanSource {
                location: table.location().to_owned(),
                branch: table.branch().to_owned(),
                schema_id: schema.id(),
                fields: schema.fields().to_vec(),
            }));
        }
        self
    }

    pub(super) fn matches_row_id_target(&self, table: &super::Table) -> bool {
        // Plans assembled from standalone splits have no scan source. The writer
        // still validates their snapshot, bucket paths and file metadata.
        self.row_id_source.as_ref().is_none_or(|source| {
            source.location == table.location()
                && source.branch == table.branch()
                && source.schema_id == table.schema().id()
                && source.fields == table.schema().fields()
        })
    }

    pub(crate) fn with_snapshot_id(mut self, snapshot_id: i64) -> Self {
        self.snapshot_id = Some(snapshot_id);
        self
    }

    pub(super) fn with_snapshot(mut self, snapshot: Option<crate::spec::Snapshot>) -> Self {
        self.snapshot = snapshot.map(Arc::new);
        self
    }

    /// The read view used by the planner, when available. For incremental
    /// scans the pinned head can differ from the last event's snapshot ID.
    /// A plan restored from split metadata alone has no attached read view.
    pub fn snapshot(&self) -> Option<&crate::spec::Snapshot> {
        self.snapshot.as_deref()
    }

    /// Snapshot selected by the scan, even when pruning leaves no splits.
    ///
    /// Returns `None` when no snapshot exists or the plan does not come from
    /// a Paimon snapshot (for example, a format-table scan).
    pub fn snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }
    pub fn splits(&self) -> &[DataSplit] {
        &self.splits
    }

    /// Lightweight statistics collected in the same planning pass.
    pub fn stats(&self) -> &super::ScanStats {
        &self.scan_stats
    }

    pub(crate) fn with_scan_stats(mut self, mut stats: super::ScanStats) -> Self {
        stats.final_splits = self.scan_stats.final_splits;
        stats.splits_after_limit = self.scan_stats.splits_after_limit;
        stats.final_files = self.scan_stats.final_files;
        stats.planned_data_file_bytes = self.scan_stats.planned_data_file_bytes;
        self.scan_stats = stats;
        self
    }

    fn refresh_final_stats(&mut self) {
        let (files, bytes) = self
            .splits
            .iter()
            .fold((0, 0_u64), |(files, bytes), split| {
                (
                    files + split.data_files().len(),
                    bytes.saturating_add(split.total_size()),
                )
            });
        self.scan_stats.final_splits = self.splits.len();
        self.scan_stats.splits_after_limit = self.splits.len();
        self.scan_stats.final_files = files;
        self.scan_stats.planned_data_file_bytes = bytes;
    }

    /// Derive a selection from this scan. Keep the original planning work and
    /// refresh only the output counters, without copying discarded splits.
    pub fn with_splits(&self, splits: Vec<DataSplit>) -> Self {
        let mut plan = Self {
            splits,
            snapshot_id: self.snapshot_id,
            snapshot: self.snapshot.clone(),
            snapshot_bucket_count: self.snapshot_bucket_count,
            used_global_index: self.used_global_index,
            row_id_source: self.row_id_source.clone(),
            scan_stats: self.scan_stats.clone(),
        };
        plan.refresh_final_stats();
        plan
    }

    /// Transform splits without dropping the snapshot or collected statistics.
    pub(crate) fn map_splits(
        mut self,
        transform: impl FnOnce(Vec<DataSplit>) -> crate::Result<Vec<DataSplit>>,
    ) -> crate::Result<Self> {
        self.splits = transform(self.splits)?;
        self.refresh_final_stats();
        Ok(self)
    }

    /// Stamps the grant every split of this plan was authorized under.
    pub(crate) fn planned(mut self, grant: Option<Arc<QueryAuthGrant>>) -> Self {
        if grant.is_some() {
            self.splits = std::mem::take(&mut self.splits)
                .into_iter()
                .map(|split| split.planned(grant.clone()))
                .collect();
        }
        self
    }

    /// Sum of data-file bytes referenced by this plan.
    ///
    /// Negative file sizes are treated as unknown and do not contribute. The
    /// result is therefore a lower bound when a connector cannot provide every
    /// file size. Totals larger than [`u64::MAX`] saturate at that value so
    /// callers cannot under-count an oversized plan due to integer overflow.
    pub fn planned_data_file_bytes(&self) -> u64 {
        self.scan_stats.planned_data_file_bytes
    }

    /// Consume this plan and return its splits without cloning their file metadata.
    #[must_use = "consuming a plan without using its splits drops the planned work"]
    pub fn into_splits(self) -> Vec<DataSplit> {
        self.splits
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::stats::BinaryTableStats;

    fn file(name: &str, row_count: i64, first_row_id: Option<i64>) -> DataFileMeta {
        DataFileMeta {
            file_name: name.to_string(),
            file_size: 128,
            row_count,
            min_key: Vec::new(),
            max_key: Vec::new(),
            key_stats: BinaryTableStats::new(Vec::new(), Vec::new(), Vec::new()),
            value_stats: BinaryTableStats::new(Vec::new(), Vec::new(), Vec::new()),
            min_sequence_number: 0,
            max_sequence_number: 0,
            schema_id: 0,
            level: 1,
            extra_files: Vec::new(),
            creation_time: None,
            delete_row_count: None,
            embedded_index: None,
            first_row_id,
            write_cols: None,
            external_path: None,
            file_source: None,
            value_stats_cols: None,
            column_max_sequence_numbers: None,
        }
    }

    fn split(files: Vec<DataFileMeta>, raw_convertible: bool) -> DataSplit {
        DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("file:/tmp/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(files)
            .with_raw_convertible(raw_convertible)
            .build()
            .unwrap()
    }

    #[test]
    fn data_split_clone_shares_planned_metadata() {
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("file:/tmp/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![file("a.parquet", 10, Some(0))])
            .with_data_deletion_files(vec![Some(DeletionFile::new(
                "file:/tmp/a.dv".to_string(),
                0,
                64,
                Some(1),
            ))])
            .with_row_ranges(vec![RowRange::new(0, 9)])
            .build()
            .unwrap();

        let cloned = split.clone();

        assert!(Arc::ptr_eq(&split.partition, &cloned.partition));
        assert!(Arc::ptr_eq(&split.bucket_path, &cloned.bucket_path));
        assert!(Arc::ptr_eq(&split.data_files, &cloned.data_files));
        assert!(Arc::ptr_eq(
            split.data_deletion_files.as_ref().unwrap(),
            cloned.data_deletion_files.as_ref().unwrap()
        ));
        assert!(Arc::ptr_eq(
            split.row_ranges.as_ref().unwrap(),
            cloned.row_ranges.as_ref().unwrap()
        ));
    }

    #[test]
    fn row_id_selection_retains_planning_work_and_counts_only_selected_files() {
        let scan = Plan::from_splits(
            Some(1),
            vec![
                split(vec![file("a.parquet", 10, Some(0))], true),
                split(vec![file("b.parquet", 10, Some(10))], true),
            ],
        );
        let routing = row_id_plan_for_scan(scan).unwrap();
        for ids in [vec![12, 12], vec![]] {
            let count = usize::from(!ids.is_empty());
            let selected = routing.select(&arrow_array::Int64Array::from(ids)).unwrap();
            assert_eq!(selected.snapshot_id(), Some(1));
            assert_eq!(selected.stats().split_candidates_built, 2);
            assert_eq!(selected.stats().final_splits, count);
            assert_eq!(selected.stats().final_files, count);
            assert_eq!(selected.stats().planned_data_file_bytes, 128 * count as u64);
        }
        assert_eq!(routing.plan().stats().final_files, 2);
    }

    #[test]
    fn routing_drops_only_the_selection_and_keeps_the_captured_metadata() {
        let selected = split(vec![file("a.parquet", 10, Some(0))], true)
            .with_selected_row_ranges(vec![RowRange::new(2, 3)])
            .with_scores(vec![1.0, 2.0])
            .unwrap();
        let scan = Plan::from_splits(Some(1), vec![selected]);
        let routing = row_id_plan_for_scan(scan.clone()).unwrap();
        assert_eq!(routing.snapshot_id(), Some(1));
        let full = &routing.plan().splits()[0];
        assert!(full.row_ranges().is_none());
        assert!(full.scores().is_none());
        assert_eq!(full.row_count(), 10);
        let original = &scan.splits()[0];
        assert_eq!(original.row_count(), 2);
        assert_eq!(original.scores().unwrap(), &[1.0, 2.0]);
        assert!(Arc::ptr_eq(&original.data_files, &full.data_files));
        assert!(crate::table::RowIdPlan::from_plan(scan).is_err());
        assert_eq!(routing.groups()[0].0, 0);
        assert_eq!(routing.groups()[0].1, 9);
    }

    #[test]
    fn plan_into_splits_preserves_metadata_ownership() {
        let split = split(vec![file("a.parquet", 10, Some(0))], true);
        let data_files = Arc::clone(&split.data_files);

        let splits = Plan::new(vec![split]).into_splits();

        assert_eq!(splits.len(), 1);
        assert!(Arc::ptr_eq(&data_files, &splits[0].data_files));
    }

    #[test]
    fn planned_data_file_bytes_saturates_on_overflow() {
        let mut first = file("a.parquet", 10, Some(0));
        first.file_size = i64::MAX;
        let mut second = file("b.parquet", 10, Some(10));
        second.file_size = i64::MAX;
        let mut overflow = file("c.parquet", 10, Some(20));
        overflow.file_size = 2;
        let mut unknown = file("unknown.parquet", 10, Some(30));
        unknown.file_size = -1;

        let plan = Plan::new(vec![split(vec![first, second, overflow, unknown], true)]);

        assert_eq!(plan.splits()[0].total_size(), u64::MAX);
        assert_eq!(plan.planned_data_file_bytes(), u64::MAX);
        assert_eq!(plan.stats().final_files, 4);
        assert_eq!(plan.stats().planned_data_file_bytes, u64::MAX);
    }

    #[test]
    fn transformed_plan_refreshes_totals_and_preserves_planning_work() {
        let plan = Plan::new(vec![
            split(
                vec![
                    file("a.parquet", 10, Some(0)),
                    file("b.parquet", 10, Some(10)),
                ],
                true,
            ),
            split(vec![file("c.parquet", 10, Some(20))], true),
        ])
        .with_snapshot_id(7)
        .with_scan_stats(super::super::ScanStats {
            manifest_entries_read: 20,
            split_candidates_built: 2,
            splits_before_limit: 2,
            limit_early_stopped: true,
            limit: Some(10),
            ..Default::default()
        });
        assert_eq!(plan.stats().final_files, 3);
        assert_eq!(plan.planned_data_file_bytes(), 384);

        let selected = plan
            .map_splits(|mut splits| Ok(vec![splits.pop().unwrap()]))
            .unwrap();
        assert_eq!(selected.snapshot_id(), Some(7));
        assert_eq!(selected.stats().manifest_entries_read, 20);
        assert_eq!(selected.stats().split_candidates_built, 2);
        assert_eq!(selected.stats().splits_before_limit, 2);
        assert!(selected.stats().limit_early_stopped);
        assert_eq!(selected.stats().limit, Some(10));
        assert_eq!(selected.stats().final_splits, 1);
        assert_eq!(selected.stats().splits_after_limit, 1);
        assert_eq!(selected.stats().final_files, 1);
        assert_eq!(selected.planned_data_file_bytes(), 128);

        let empty = selected.map_splits(|_| Ok(Vec::new())).unwrap();
        assert_eq!(empty.snapshot_id(), Some(7));
        assert_eq!(empty.stats().manifest_entries_read, 20);
        assert_eq!(empty.stats().final_splits, 0);
        assert_eq!(empty.stats().final_files, 0);
        assert_eq!(empty.planned_data_file_bytes(), 0);
    }

    #[test]
    fn staged_splits_round_trip_without_a_captured_snapshot() {
        let builder = || {
            DataSplit::builder()
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path("file:/tmp/bucket-0".to_string())
                .with_data_files(vec![file("staged.parquet", 1, Some(0))])
        };
        // Java defaults to zero. Older PyPaimon writers explicitly serialized -1.
        for (builder, expected) in [(builder(), 0), (builder().with_snapshot(-1), -1)] {
            let bytes = builder.build().unwrap().serialize().unwrap();
            let split = DataSplit::deserialize(&bytes).unwrap();
            assert_eq!(split.snapshot_id(), expected);
            assert_eq!(split.serialize().unwrap(), bytes);

            let plan = Plan::from_splits(Some(expected), vec![split]);
            assert!(crate::table::RowIdPlan::from_plan(plan).is_err());
        }
    }

    #[test]
    fn data_split_serde_json_round_trip() {
        let split = DataSplit::builder()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("file:/tmp/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![])
            .build()
            .unwrap();

        let bytes = serde_json::to_vec(&split).expect("serialize");
        let restored: DataSplit = serde_json::from_slice(&bytes).expect("deserialize");
        assert_eq!(restored.snapshot_id(), split.snapshot_id());
        assert_eq!(restored.bucket(), split.bucket());
        assert_eq!(restored.bucket_path(), split.bucket_path());
    }

    #[test]
    fn data_split_native_round_trip_with_empty_partition() {
        // Generated by Apache Paimon Java 1.4.2 using BinaryRow.EMPTY_ROW and
        // DataSplit#serialize. The partition field is length 12: arity=0 plus
        // the 8-byte fixed part initialized by Java's BinaryRow static block.
        //
        // The split carries no data files, so the only byte that the later version bump
        // moved is the version int itself -- which makes this golden a check of the split
        // body rather than of the per-file row layout.
        let java_golden_v8 = [
            0xde, 0xc3, 0xd2, 0x30, 0x2c, 0x19, 0xec, 0x66, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x0c, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x12,
            0x66, 0x69, 0x6c, 0x65, 0x3a, 0x2f, 0x74, 0x6d, 0x70, 0x2f, 0x62, 0x75, 0x63, 0x6b,
            0x65, 0x74, 0x2d, 0x30, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01,
        ];
        let split = DataSplit::builder()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("file:/tmp/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![])
            .build()
            .unwrap();

        let mut expected = java_golden_v8;
        expected[8..12].copy_from_slice(&SPLIT_VERSION.to_be_bytes());

        let bytes = split.serialize().expect("serialize");
        assert_eq!(bytes, expected);
        // A legacy body still reads, and re-serializing it normalizes to the current version.
        let from_v8 = DataSplit::deserialize(&java_golden_v8).expect("deserialize v8");
        assert_eq!(from_v8.serialize().expect("reserialize v8"), expected);
        let restored = DataSplit::deserialize(&bytes).expect("deserialize");
        assert_eq!(restored.snapshot_id(), split.snapshot_id());
        assert_eq!(restored.partition().arity(), 0);
        assert_eq!(
            restored.partition().to_serialized_bytes(),
            *crate::spec::EMPTY_SERIALIZED_ROW
        );
        assert_eq!(restored.serialize().expect("reserialize"), bytes);
    }

    /// Raw convertible split without deletion files: physical sum is exact.
    #[test]
    fn test_merged_row_count_raw_convertible_sums_physical_rows() {
        let s = split(vec![file("a", 10, None), file("b", 5, None)], true);
        assert_eq!(s.merged_row_count(), Some(15));
    }

    #[tokio::test]
    async fn test_merged_row_count_is_unknown_under_a_row_filter() {
        let table = crate::table::rest_query_auth_table().await;
        let grant = |filters| {
            Some(Arc::new(crate::table::query_auth::QueryAuthGrant::new(
                table.query_auth_session().unwrap(),
                None,
                crate::table::query_auth::Rules {
                    filters,
                    masks: Vec::new(),
                },
            )))
        };
        let s = || split(vec![file("a", 10, None)], true);
        assert_eq!(s().planned(grant(Vec::new())).merged_row_count(), Some(10));
        let filtered = s().planned(grant(vec![crate::spec::Predicate::AlwaysTrue.into()]));
        assert_eq!(filtered.merged_row_count(), None);
        // The physical count stays, as Java's `rowCount` does.
        assert_eq!(filtered.row_count(), 10);
    }

    #[test]
    fn split_counts_do_not_wrap_before_plan_aggregation() {
        let oversized = split(vec![file("a", i64::MAX, None), file("b", 1, None)], true);
        let indexed = split(vec![file("a", 1, None)], true)
            .with_selected_row_ranges(vec![RowRange::new(0, i64::MAX)]);
        let disjoint = split(vec![file("a", 1, None)], true).with_selected_row_ranges(vec![
            RowRange::new(0, i64::MAX - 1),
            RowRange::new(i64::MAX, i64::MAX),
        ]);
        for split in [oversized, indexed, disjoint] {
            assert!(!split.row_counts_known());
            assert_eq!(split.merged_row_count(), None);
            assert_eq!(split.row_count(), i64::MAX);
        }
    }

    /// A placeholder row count must surface as "unknown", not as a number.
    /// Reporting `Some(0)` here lets an engine answer `COUNT(*)` with 0 for a
    /// split that holds data.
    #[test]
    fn test_merged_row_count_unknown_when_a_file_has_no_row_count() {
        let s = split(
            vec![
                file("a", DataFileMeta::ROW_COUNT_UNKNOWN, None),
                file("b", DataFileMeta::ROW_COUNT_UNKNOWN, None),
            ],
            true,
        );
        assert!(!s.row_counts_known());
        assert_eq!(s.merged_row_count(), None);
        assert_eq!(s.row_count(), 0, "unknown files contribute nothing");
    }

    /// One unknown file poisons the whole split: the rest are still a lower
    /// bound, never a total.
    #[test]
    fn test_merged_row_count_unknown_when_mixed_with_known_files() {
        let s = split(
            vec![
                file("a", 10, None),
                file("b", DataFileMeta::ROW_COUNT_UNKNOWN, None),
            ],
            true,
        );
        assert_eq!(s.merged_row_count(), None);
        assert_eq!(s.row_count(), 10);
    }

    /// Unknown row counts must not be rescued by the data-evolution branch.
    #[test]
    fn test_merged_row_count_unknown_beats_data_evolution_branch() {
        let s = split(
            vec![file("a", DataFileMeta::ROW_COUNT_UNKNOWN, Some(0))],
            false,
        );
        assert_eq!(s.merged_row_count(), None);
    }

    /// A file that really holds zero rows stays an exact 0 — "unknown" is a
    /// distinct value, not a synonym for empty.
    #[test]
    fn test_merged_row_count_zero_rows_stays_exact() {
        let s = split(vec![file("a", 0, None)], true);
        assert!(s.row_counts_known());
        assert_eq!(s.merged_row_count(), Some(0));
    }

    #[test]
    fn test_fully_materialized_pk_dv_requires_compacted_files() {
        let mut level_zero = file("a", 10, None);
        level_zero.level = 0;
        level_zero.delete_row_count = Some(0);

        assert!(!split(vec![level_zero], true).is_fully_materialized_pk_dv());
    }

    #[test]
    fn test_fully_materialized_pk_dv_requires_raw_convertible() {
        let mut compacted = file("a", 10, None);
        compacted.delete_row_count = Some(0);

        assert!(!split(vec![compacted], false).is_fully_materialized_pk_dv());
    }

    #[test]
    fn test_fully_materialized_pk_dv_requires_known_zero_delete_rows() {
        let unknown = file("unknown", 10, None);
        let mut retracts = file("retracts", 10, None);
        retracts.delete_row_count = Some(1);
        let mut materialized = file("materialized", 10, None);
        materialized.delete_row_count = Some(0);

        assert!(!split(vec![unknown], true).is_fully_materialized_pk_dv());
        assert!(!split(vec![retracts], true).is_fully_materialized_pk_dv());
        assert!(split(vec![materialized], true).is_fully_materialized_pk_dv());
    }

    #[test]
    fn test_data_file_path_prefers_external_path() {
        let mut f = file("data-0.parquet", 10, None);
        f.external_path = Some("s3://bucket/table-external/data-0.parquet".to_string());
        let s = split(vec![f.clone()], true);
        assert_eq!(
            s.data_file_path(&f),
            "s3://bucket/table-external/data-0.parquet"
        );
    }

    /// Merge-needed split (multiple versions of a key may collapse): the
    /// physical sum is only an upper bound, so the count is unknown.
    /// Mirrors Java `rawMergedRowCountAvailable`.
    #[test]
    fn test_merged_row_count_unknown_for_merge_splits() {
        let s = split(vec![file("a", 10, None), file("b", 5, None)], false);
        assert_eq!(s.merged_row_count(), None);
    }

    /// Non-raw-convertible split where all files carry `first_row_id`: the
    /// data-evolution branch still applies (overlapping row-id groups count
    /// the max row count per group).
    #[test]
    fn test_merged_row_count_data_evolution_branch() {
        let mut a = file("a", 10, Some(0));
        a.row_count = 10;
        let mut b = file("b", 4, Some(0));
        b.row_count = 4;
        let c = file("c", 7, Some(100));
        let s = split(vec![a, b, c], false);
        // a and b share row ids [0, ..): max(10, 4) = 10; c adds 7.
        assert_eq!(s.merged_row_count(), Some(17));
    }

    /// Raw convertible split with a deletion file of known cardinality:
    /// deleted rows are subtracted; unknown cardinality makes the raw branch
    /// unavailable.
    #[test]
    fn test_merged_row_count_with_deletion_files() {
        let s = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("file:/tmp/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![file("a", 10, None)])
            .with_data_deletion_files(vec![Some(DeletionFile::new(
                "file:/tmp/a.dv".to_string(),
                0,
                0,
                Some(3),
            ))])
            .with_raw_convertible(true)
            .build()
            .unwrap();
        assert_eq!(s.merged_row_count(), Some(7));

        let unknown = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("file:/tmp/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![file("a", 10, None)])
            .with_data_deletion_files(vec![Some(DeletionFile::new(
                "file:/tmp/a.dv".to_string(),
                0,
                0,
                None,
            ))])
            .with_raw_convertible(true)
            .build()
            .unwrap();
        assert_eq!(unknown.merged_row_count(), None);
    }

    fn r(from: i64, to: i64) -> RowRange {
        RowRange::new(from, to)
    }

    fn pairs(ranges: &[RowRange]) -> Vec<(i64, i64)> {
        ranges.iter().map(|x| (x.from(), x.to())).collect()
    }

    #[test]
    fn exclude_empty_subtract_returns_base_merged() {
        // No subtraction -> base, normalized (sorted, merged-adjacent).
        let base = vec![r(0, 4), r(5, 9)];
        assert_eq!(pairs(&exclude_row_ranges(&base, &[])), vec![(0, 9)]);
    }

    #[test]
    fn exclude_empty_base_returns_empty() {
        assert!(exclude_row_ranges(&[], &[r(0, 9)]).is_empty());
    }

    #[test]
    fn exclude_no_overlap_returns_base() {
        let base = vec![r(10, 19)];
        let sub = vec![r(0, 9), r(20, 29)];
        assert_eq!(pairs(&exclude_row_ranges(&base, &sub)), vec![(10, 19)]);
    }

    #[test]
    fn exclude_prefix_leaves_suffix() {
        // The core incremental case: indexed [0,2], data [0,9] -> build [3,9].
        let base = vec![r(0, 9)];
        let sub = vec![r(0, 2)];
        assert_eq!(pairs(&exclude_row_ranges(&base, &sub)), vec![(3, 9)]);
    }

    #[test]
    fn exclude_middle_hole_splits_range() {
        let base = vec![r(0, 9)];
        let sub = vec![r(3, 5)];
        assert_eq!(
            pairs(&exclude_row_ranges(&base, &sub)),
            vec![(0, 2), (6, 9)]
        );
    }

    #[test]
    fn exclude_full_cover_returns_empty() {
        let base = vec![r(0, 9)];
        let sub = vec![r(0, 9)];
        assert!(exclude_row_ranges(&base, &sub).is_empty());
    }

    #[test]
    fn exclude_superset_cover_returns_empty() {
        let base = vec![r(2, 7)];
        let sub = vec![r(0, 100)];
        assert!(exclude_row_ranges(&base, &sub).is_empty());
    }

    #[test]
    fn exclude_multiple_subtract_ranges_and_boundaries() {
        // Adjacent subtract ranges must not leave a spurious 1-row gap.
        let base = vec![r(0, 20)];
        let sub = vec![r(0, 4), r(5, 9), r(15, 15)];
        assert_eq!(
            pairs(&exclude_row_ranges(&base, &sub)),
            vec![(10, 14), (16, 20)]
        );
    }

    #[test]
    fn exclude_multi_base_segments() {
        let base = vec![r(0, 4), r(10, 14)];
        let sub = vec![r(2, 11)];
        assert_eq!(
            pairs(&exclude_row_ranges(&base, &sub)),
            vec![(0, 1), (12, 14)]
        );
    }

    #[test]
    fn exclude_saturates_at_i64_max_boundary() {
        // A cut covering through i64::MAX must exhaust the segment, not emit a
        // spurious (i64::MAX, i64::MAX). Guards the shared primitive against the
        // i64::MAX saturation edge (read + write paths both rely on this fn).
        let base = vec![RowRange::new(5, i64::MAX)];
        let sub = vec![RowRange::new(5, i64::MAX)];
        assert!(exclude_row_ranges(&base, &sub).is_empty());

        // Partial cut up to i64::MAX from the middle leaves the prefix only.
        let base = vec![RowRange::new(0, i64::MAX)];
        let sub = vec![RowRange::new(10, i64::MAX)];
        assert_eq!(
            exclude_row_ranges(&base, &sub)
                .iter()
                .map(|r| (r.from(), r.to()))
                .collect::<Vec<_>>(),
            vec![(0, 9)]
        );
    }

    fn single_col(s: &str) -> Vec<u8> {
        let mut b = crate::spec::BinaryRowBuilder::new(1);
        b.write_bytes(0, s.as_bytes());
        b.build_serialized()
    }

    #[test]
    fn serialize_matches_datasplit_v9() {
        // Golden generated by Java (paimon-core DataSplitCompatibleTest) for cross-language parity.
        let expected = include_bytes!("goldens/datasplit_v9.bin");
        let split = sample_v9_split();
        assert_eq!(split.serialize().unwrap().as_slice(), &expected[..]);
    }

    /// The fixture split behind the Java-generated `goldens/datasplit_v*.bin`. The two
    /// goldens describe the same split; only `_WRITE_COLS_SEQUENCES` differs, matching
    /// Java's `testSerializerCompatibleV8` / `testSerializerCompatibleV9`.
    fn sample_split(column_max_sequence_numbers: Option<Vec<i64>>) -> DataSplit {
        use chrono::DateTime;

        let mut pb = crate::spec::BinaryRowBuilder::new(1);
        pb.write_bytes(0, b"aaaaa");

        let file = DataFileMeta {
            file_name: "my_file".to_string(),
            file_size: 1024 * 1024,
            row_count: 1024,
            min_key: single_col("min_key"),
            max_key: single_col("max_key"),
            key_stats: BinaryTableStats::new(
                single_col("min_key"),
                single_col("max_key"),
                vec![Some(0)],
            ),
            value_stats: BinaryTableStats::new(
                single_col("min_value"),
                single_col("max_value"),
                vec![Some(0)],
            ),
            min_sequence_number: 15,
            max_sequence_number: 200,
            schema_id: 5,
            level: 3,
            extra_files: vec!["extra1".to_string(), "extra2".to_string()],
            creation_time: DateTime::from_timestamp_millis(1646252412000),
            delete_row_count: Some(11),
            embedded_index: Some(vec![1, 2, 4]),
            first_row_id: Some(12),
            write_cols: Some(["a", "b", "c", "f"].iter().map(|s| s.to_string()).collect()),
            external_path: Some("hdfs:///path/to/warehouse".to_string()),
            file_source: Some(1),
            value_stats_cols: Some(
                ["field1", "field2", "field3"]
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
            ),
            column_max_sequence_numbers,
        };

        DataSplitBuilder::new()
            .with_snapshot(18)
            .with_partition(pb.build())
            .with_bucket(20)
            .with_total_buckets(32)
            .with_bucket_path("my path".to_string())
            .with_data_files(vec![file])
            .with_data_deletion_files(vec![Some(DeletionFile::new(
                "deletion_file".to_string(),
                100,
                22,
                Some(33),
            ))])
            .with_raw_convertible(false)
            .build()
            .unwrap()
    }

    /// The v8 golden's split: its file predates `_WRITE_COLS_SEQUENCES`.
    fn sample_v8_split() -> DataSplit {
        sample_split(None)
    }

    /// The v9 golden's split: the same file, carrying per-column maximum sequence numbers.
    fn sample_v9_split() -> DataSplit {
        sample_split(Some(vec![15, 100, 150, 200]))
    }

    /// A v8 body stays readable: the split is identical apart from the field that
    /// layout has no slot for.
    #[test]
    fn deserialize_matches_datasplit_v8_golden() {
        let golden = include_bytes!("goldens/datasplit_v8.bin");
        let split = DataSplit::deserialize(golden).unwrap();
        assert_eq!(split, sample_v8_split());
    }

    #[test]
    fn deserialize_matches_datasplit_v9_golden() {
        let golden = include_bytes!("goldens/datasplit_v9.bin");
        let split = DataSplit::deserialize(golden).unwrap();
        assert_eq!(split, sample_v9_split());
    }

    #[test]
    fn deserialize_rejects_unsupported_version() {
        let mut bytes = sample_v9_split().serialize().unwrap();
        bytes[8..12].copy_from_slice(&7i32.to_be_bytes());
        assert!(DataSplit::deserialize(&bytes).is_err());
    }

    #[test]
    fn deserialize_round_trips_serialize() {
        let split = sample_v9_split();
        assert_eq!(
            DataSplit::deserialize(&split.serialize().unwrap()).unwrap(),
            split
        );
    }

    #[test]
    fn deserialize_rejects_trailing_bytes() {
        let mut bytes = sample_v9_split().serialize().unwrap();
        bytes.push(0xFF);
        assert!(DataSplit::deserialize(&bytes).is_err());
    }

    #[test]
    fn deserialize_rejects_bad_magic() {
        let bytes = [0u8; 12];
        assert!(DataSplit::deserialize(&bytes).is_err());
    }

    // A non-null `beforeDeletionFiles` list is rejected rather than silently
    // discarded (Java treats such a split as invalid). Walk the wire layout with
    // the same readers to locate the null-list flag, then flip it to a non-null
    // (empty) list and confirm deserialize fails loudly.
    #[test]
    fn deserialize_rejects_non_null_before_deletion_files() {
        let split = sample_v8_split();
        let bytes = split.serialize().unwrap();
        assert!(DataSplit::deserialize(&bytes).is_ok());

        let mut cur = bytes.as_slice();
        read_i64(&mut cur).unwrap(); // magic
        read_i32(&mut cur).unwrap(); // version
        read_i64(&mut cur).unwrap(); // snapshot_id
        let part_len = read_i32(&mut cur).unwrap() as usize;
        take(&mut cur, part_len).unwrap(); // partition bytes
        read_i32(&mut cur).unwrap(); // bucket
        read_java_utf(&mut cur).unwrap(); // bucket_path
        if read_u8(&mut cur).unwrap() != 0 {
            read_i32(&mut cur).unwrap(); // total_buckets
        }
        read_i32(&mut cur).unwrap(); // beforeFiles count (0)
                                     // `cur` now points at the beforeDeletionFiles null-list flag byte.
        let offset = bytes.len() - cur.len();

        let mut patched = bytes.clone();
        // null-list marker (0x00) -> non-null empty list (0x01 + i32 count 0).
        patched.splice(offset..offset + 1, [1u8, 0, 0, 0, 0]);
        match DataSplit::deserialize(&patched) {
            Err(crate::Error::Unsupported { .. }) => {}
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    #[test]
    fn streaming_split_preserves_java_flag_and_legacy_json_defaults() {
        let batch = sample_v8_split();
        let bytes = batch.serialize().unwrap();
        assert!(!DataSplit::deserialize(&bytes).unwrap().is_streaming());
        let mut streaming_bytes = bytes.clone();
        let pos = streaming_bytes.len() - 2;
        streaming_bytes[pos] = 1;
        let split = DataSplit::deserialize(&streaming_bytes).unwrap();
        assert!(split.is_streaming());
        assert_eq!(split.serialize().unwrap(), streaming_bytes);
        let json = serde_json::to_vec(&split).unwrap();
        assert!(serde_json::from_slice::<DataSplit>(&json)
            .unwrap()
            .is_streaming());
        let mut legacy = serde_json::to_value(batch).unwrap();
        legacy.as_object_mut().unwrap().remove("is_streaming");
        let restored: DataSplit = serde_json::from_value(legacy).unwrap();
        assert!(!restored.is_streaming());
        assert_eq!(restored.serialize().unwrap(), bytes);
    }

    #[test]
    fn deserialize_rejects_huge_data_files_count_without_aborting() {
        // Build a well-formed split with an empty data-file list so the trailing layout
        // after `data_files_n` is fixed: deletion-null (1) + isStreaming (1) +
        // raw_convertible (1) = 3 bytes. Thus `data_files_n` (i32) sits at `len - 7`.
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(crate::spec::BinaryRowBuilder::new(0).build())
            .with_bucket(0)
            .with_bucket_path("p".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![])
            .with_raw_convertible(false)
            .build()
            .unwrap();
        let mut bytes = split.serialize().unwrap();
        // Sanity: unpatched buffer round-trips.
        assert!(DataSplit::deserialize(&bytes).is_ok());

        let pos = bytes.len() - 7;
        bytes[pos..pos + 4].copy_from_slice(&i32::MAX.to_be_bytes());
        match DataSplit::deserialize(&bytes) {
            Err(crate::Error::DataInvalid { .. }) => {}
            other => panic!("expected DataInvalid, got {other:?}"),
        }
    }

    // Same hardening for the IndexedSplit row-ranges count in the SPLIT_V1 frame.
    #[test]
    fn test_a_marked_split_refuses_the_cross_language_formats() {
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(crate::spec::BinaryRowBuilder::new(0).build())
            .with_bucket(0)
            .with_bucket_path("p".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![])
            .with_raw_convertible(false)
            .build()
            .unwrap()
            .planned(None);
        for bytes in [split.serialize(), split.serialize_split_v1()] {
            let Err(err) = bytes else {
                panic!("the marker has nowhere to go in these formats")
            };
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("query-auth.enabled")),
                "{err:?}"
            );
        }
    }

    #[test]
    fn inert_system_mask_stays_inert_after_transport() {
        let response = crate::api::AuthTableQueryResponse {
            filter: None,
            column_masking: Some(std::collections::HashMap::from([(
                "_ROW_ID".into(),
                "{}".into(),
            )])),
        };
        let grant = QueryAuthGrant::parse(&response, 1, None, &[]).unwrap();
        let split = v1_data_split_builder()
            .build()
            .unwrap()
            .planned(Some(Arc::new(grant)));
        assert!(!split.has_query_auth_rules());
        let restored =
            DataSplit::deserialize_split_v1(&split.serialize_split_v1().unwrap()).unwrap();
        assert!(restored.query_auth_required());
        assert!(!restored.has_query_auth_rules());
        #[cfg(feature = "internal-api")]
        {
            let restored: DataSplit =
                serde_json::from_slice(&serde_json::to_vec(&split).unwrap()).unwrap();
            assert!(!restored.has_query_auth_rules());
        }
    }

    #[test]
    fn query_auth_frame_matches_java_and_does_not_restore_a_live_grant() {
        let response = crate::api::AuthTableQueryResponse {
            filter: Some(vec!["row甲🙂\0".into()]),
            column_masking: Some(std::collections::HashMap::from([
                ("\u{e000}".into(), "bmp".into()),
                ("𐀀".into(), "supplementary".into()),
            ])),
        };
        // Captured from Java QueryAuthSplit.serialize: UTF-8 with int length,
        // NUL as one byte, and keys sorted by UTF-16 code units.
        let expected = hex::decode("0101000000010000000b726f77e794b2f09f998200010000000200000004f09080800000000d737570706c656d656e7461727900000003ee808000000003626d70").unwrap();
        let mut tail = Vec::new();
        write_auth_response(&mut tail, &response).unwrap();
        assert_eq!(tail, expected);
        let grant =
            QueryAuthGrant::parse(&crate::api::AuthTableQueryResponse::default(), 1, None, &[])
                .unwrap();
        // Use a valid parsed policy for the live frame. The arbitrary strings
        // above test transport independently of grant validation.
        let mut frame_tail = Vec::new();
        write_auth_response(&mut frame_tail, grant.response().unwrap()).unwrap();
        let ordinary = v1_data_split_builder().build().unwrap();
        let marked = ordinary.clone().planned(Some(Arc::new(grant)));
        assert!(marked.serialize().is_err());
        let frame = marked.serialize_split_v1().unwrap();
        let mut expected_frame = Vec::new();
        expected_frame.extend_from_slice(&SPLIT_SER_MAGIC.to_be_bytes());
        expected_frame.extend_from_slice(&SPLIT_SER_VERSION.to_be_bytes());
        expected_frame.extend_from_slice(&SPLIT_SER_TYPE_QUERY_AUTH_SPLIT.to_be_bytes());
        expected_frame.extend_from_slice(&ordinary.serialize_split_v1().unwrap());
        expected_frame.extend_from_slice(&frame_tail);
        assert_eq!(frame, expected_frame);
        let copy = DataSplit::deserialize_split_v1(&frame).unwrap();
        assert!(copy.query_auth_required());
        assert!(copy.query_auth_grant().is_none());
        assert_eq!(copy.data_files(), ordinary.data_files());
        assert!(copy.serialize().is_err());
        assert_eq!(copy.serialize_split_v1().unwrap(), frame);
    }

    #[test]
    fn deserialize_java_query_auth_golden_keeps_the_required_marker() {
        // Java SplitSerializer(QueryAuthSplit(DataSplit v9, policy)) with BMP,
        // supplementary and NUL text in its policy strings.
        let split =
            DataSplit::deserialize_split_v1(include_bytes!("goldens/split_v1_query_auth.bin"))
                .unwrap();
        assert_eq!(split.bucket(), 3);
        assert_eq!(split.data_files().len(), 2);
        assert!(split.query_auth_required());
        assert!(split.query_auth_grant().is_none());
        assert_eq!(
            split.serialize_split_v1().unwrap(),
            include_bytes!("goldens/split_v1_query_auth.bin")
        );
    }

    #[test]
    fn query_auth_frame_bounds_policy_lengths_and_nesting() {
        let ordinary = v1_data_split_builder()
            .build()
            .unwrap()
            .serialize_split_v1()
            .unwrap();
        let mut prefix = Vec::new();
        prefix.extend_from_slice(&SPLIT_SER_MAGIC.to_be_bytes());
        prefix.extend_from_slice(&SPLIT_SER_VERSION.to_be_bytes());
        prefix.extend_from_slice(&SPLIT_SER_TYPE_QUERY_AUTH_SPLIT.to_be_bytes());
        let mut frame = prefix.clone();
        frame.extend_from_slice(&ordinary);
        let policy_start = frame.len();
        let response = crate::api::AuthTableQueryResponse {
            filter: Some(vec!["甲".repeat(30000)]),
            column_masking: Some(Default::default()),
        };
        write_auth_response(&mut frame, &response).unwrap();
        assert!(DataSplit::deserialize_split_v1(&frame)
            .unwrap()
            .query_auth_required());
        for tail in [
            vec![1, 0],
            vec![1, 1, 0x7f, 0xff, 0xff, 0xff],
            vec![1, 1, 0xff, 0xff, 0xff, 0xff],
            vec![1, 1, 0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff, 0],
        ] {
            frame.truncate(policy_start);
            frame.extend_from_slice(&tail);
            assert!(DataSplit::deserialize_split_v1(&frame).is_err());
        }
        let mut nested = prefix.repeat(33);
        nested.extend_from_slice(&ordinary);
        nested.extend_from_slice(&[0; 33]);
        assert!(DataSplit::deserialize_split_v1(&nested).is_err());
        frame.truncate(policy_start);
        frame.extend_from_slice(&[0, 0]);
        assert!(
            DataSplit::deserialize_split_v1(&frame).is_err(),
            "trailing bytes"
        );
    }

    #[test]
    fn deserialize_split_v1_rejects_huge_ranges_count_without_aborting() {
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(crate::spec::BinaryRowBuilder::new(0).build())
            .with_bucket(0)
            .with_bucket_path("p".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![])
            .with_row_ranges(vec![RowRange::new(0, 5)])
            .with_raw_convertible(false)
            .build()
            .unwrap();
        let mut bytes = split.serialize_split_v1().unwrap();
        assert!(DataSplit::deserialize_split_v1(&bytes).is_ok());

        // Trailing after `ranges_n` (i32): one RowRange (16) + scores flag (1) = 17 bytes.
        let pos = bytes.len() - 21;
        bytes[pos..pos + 4].copy_from_slice(&i32::MAX.to_be_bytes());
        match DataSplit::deserialize_split_v1(&bytes) {
            Err(crate::Error::DataInvalid { .. }) => {}
            other => panic!("expected DataInvalid, got {other:?}"),
        }
    }

    #[test]
    fn write_java_utf_matches_java_modified_utf8() {
        let enc = |s: &str| {
            let mut b = Vec::new();
            write_java_utf(&mut b, s).unwrap();
            b
        };
        // ASCII: u16 length + raw bytes.
        assert_eq!(enc("ab"), vec![0, 2, b'a', b'b']);
        // NUL -> C0 80 (2 bytes), not 0x00.
        assert_eq!(enc("\u{0}"), vec![0, 2, 0xC0, 0x80]);
        // U+00E9 'é' -> 2 bytes C3 A9.
        assert_eq!(enc("\u{00E9}"), vec![0, 2, 0xC3, 0xA9]);
        // U+4E2D '中' -> 3 bytes E4 B8 AD.
        assert_eq!(enc("\u{4E2D}"), vec![0, 3, 0xE4, 0xB8, 0xAD]);
        // U+1F600 -> surrogate pair D83D DE00, each surrogate 3 bytes -> 6 bytes.
        assert_eq!(
            enc("\u{1F600}"),
            vec![0, 6, 0xED, 0xA0, 0xBD, 0xED, 0xB8, 0x80]
        );
        // Overlong -> error (like Java UTFDataFormatException).
        let mut sink = Vec::new();
        assert!(write_java_utf(&mut sink, &"a".repeat(70000)).is_err());
    }

    #[test]
    fn java_utf_round_trips() {
        for s in [
            "",
            "ascii",
            "caf\u{e9}",
            "\0",
            "\u{800}",
            "\u{1F600}emoji",
            &"x".repeat(1000),
        ] {
            let mut out = Vec::new();
            write_java_utf(&mut out, s).unwrap();
            let mut cur = out.as_slice();
            assert_eq!(read_java_utf(&mut cur).unwrap(), s);
            assert!(cur.is_empty(), "should consume exactly the encoded bytes");
        }
    }

    #[test]
    fn java_utf_rejects_truncated() {
        let mut out = Vec::new();
        write_java_utf(&mut out, "hello").unwrap();
        out.truncate(out.len() - 2); // drop tail bytes
        let mut cur = out.as_slice();
        assert!(read_java_utf(&mut cur).is_err());
    }

    #[test]
    fn java_utf_rejects_malformed_continuation() {
        // len=2, lead 0xC0 (2-byte form) followed by 0x41 ('A'), which is NOT a
        // 10xxxxxx continuation byte. Must error, not silently decode to "\u{1}".
        let bytes = [0x00u8, 0x02, 0xC0, 0x41];
        let mut cur = bytes.as_slice();
        assert!(read_java_utf(&mut cur).is_err());
    }

    #[test]
    fn deletion_list_round_trips() {
        for list in [
            None,
            Some(vec![None]),
            Some(vec![
                Some(DeletionFile::new("f.idx".into(), 1, 2, Some(3))),
                None,
            ]),
        ] {
            let mut out = Vec::new();
            write_deletion_list(&mut out, list.as_deref()).unwrap();
            let mut cur = out.as_slice();
            assert_eq!(read_deletion_list(&mut cur).unwrap(), list);
            assert!(cur.is_empty());
        }
    }

    #[test]
    fn deletion_list_cardinality_sentinel_maps_to_none() {
        // A -1 cardinality on the wire must decode back to `None`, matching the
        // forward `unwrap_or(-1)`.
        let list = Some(vec![Some(DeletionFile::new("f.idx".into(), 4, 5, None))]);
        let mut out = Vec::new();
        write_deletion_list(&mut out, list.as_deref()).unwrap();
        let mut cur = out.as_slice();
        let back = read_deletion_list(&mut cur).unwrap().unwrap();
        assert_eq!(back[0].as_ref().unwrap().cardinality(), None);
        assert!(cur.is_empty());
    }

    #[test]
    fn binary_array_str_var_element() {
        // Element > 7 bytes takes the offset+length pointer branch, which datasplit-v8
        // (all elements <= 7, inline) never exercises. Check the pointer resolves to the value.
        let out = crate::spec::serialize_binary_array_str(&["abcdefgh".to_string()]);
        assert_eq!(&out[0..4], &1i32.to_le_bytes()); // element count
        let slot = u64::from_le_bytes(out[8..16].try_into().unwrap());
        let off = (slot >> 32) as usize;
        let len = (slot & 0xFFFF_FFFF) as usize;
        assert_eq!(len, 8);
        assert_eq!(&out[off..off + len], b"abcdefgh");
    }

    #[test]
    fn binary_array_long_multiword_null_bitset() {
        // n > 32 spans a second 4-byte null word; a None at index >= 32 must set the right bit.
        let mut vals: Vec<Option<i64>> = (0..40).map(|i| Some(i as i64)).collect();
        vals[35] = None;
        let out = crate::spec::serialize_binary_array_long(&vals);
        assert_eq!(&out[0..4], &40i32.to_le_bytes()); // element count
        let header = 4 + 40usize.div_ceil(32) * 4; // 12
        assert_eq!(out[4 + 35 / 8] & (1 << (35 % 8)), 1 << (35 % 8)); // null bit in 2nd word
        assert_eq!(out[4] & 1, 0); // element 0 not null
        assert_eq!(
            i64::from_le_bytes(out[header..header + 8].try_into().unwrap()),
            0
        );
    }

    fn int_binary_row(vals: &[i32]) -> BinaryRow {
        let mut b = crate::spec::BinaryRowBuilder::new(vals.len() as i32);
        for (i, v) in vals.iter().enumerate() {
            b.write_int(i, *v);
        }
        b.build()
    }

    // Mirror SplitSerializerTest.dataFile(name, level, minKey, maxKey, maxSequence).
    fn v1_data_file(
        name: &str,
        level: i32,
        min_key: i32,
        max_key: i32,
        max_seq: i64,
    ) -> DataFileMeta {
        let size = (max_key - min_key + 1) as i64;
        DataFileMeta {
            file_name: name.to_string(),
            file_size: size,
            row_count: size,
            min_key: int_binary_row(&[min_key]).to_serialized_bytes(),
            max_key: int_binary_row(&[max_key]).to_serialized_bytes(),
            key_stats: BinaryTableStats::empty(),
            value_stats: BinaryTableStats::empty(),
            min_sequence_number: 0,
            max_sequence_number: max_seq,
            schema_id: 0,
            level,
            extra_files: Vec::new(),
            creation_time: chrono::DateTime::from_timestamp_millis(100),
            delete_row_count: Some(0),
            embedded_index: None,
            file_source: Some(0), // FileSource.APPEND
            value_stats_cols: None,
            external_path: None,
            first_row_id: None,
            write_cols: None,
            column_max_sequence_numbers: None,
        }
    }

    // Mirrors SplitSerializerTest.dataSplit(): two files, EMPTY_STATS, null-padded deletion list.
    fn v1_data_split_builder() -> DataSplitBuilder {
        DataSplitBuilder::new()
            .with_snapshot(42)
            .with_partition(int_binary_row(&[2026, 7]))
            .with_bucket(3)
            .with_total_buckets(8)
            .with_bucket_path("dt=20260706/bucket-3".to_string())
            .with_data_files(vec![
                v1_data_file("file-a", 0, 1, 10, 100),
                v1_data_file("file-b", 1, 11, 20, 200),
            ])
            .with_data_deletion_files(vec![
                None,
                Some(DeletionFile::new("dv/file-b".to_string(), 2, 10, Some(3))),
            ])
            .with_raw_convertible(true)
    }

    #[test]
    fn serialize_split_v1_matches_golden() {
        // Golden generated by Java (paimon-core) for byte-for-byte cross-language compatibility.
        let expected = include_bytes!("goldens/split_v1_data.bin");
        let split = v1_data_split_builder().build().unwrap();
        assert_eq!(
            split.serialize_split_v1().unwrap().as_slice(),
            &expected[..]
        );
    }

    #[test]
    fn serialize_indexed_split_v1_matches_golden() {
        // Row ranges -> IndexedSplit (type 3): same DataSplit as split-v1-data + ranges [1,4],[11,13].
        // The Java golden ends with vector scores, which the Rust split has none of, so compare against
        // the golden up to its scores tail plus a `false` scores flag.
        let golden = include_bytes!("goldens/split_v1_indexed.bin");
        let scores_len = 1 + 4 + 3 * 4; // writeBoolean(true) + count + 3 floats
        let mut expected = golden[..golden.len() - scores_len].to_vec();
        expected.push(0); // scores = false
        let split = v1_data_split_builder()
            .with_row_ranges(vec![RowRange::new(1, 4), RowRange::new(11, 13)])
            .build()
            .unwrap();
        assert_eq!(split.row_count(), 7);
        // The second file has a DV. Its overlap with the selected ranges is unknown.
        assert_eq!(split.merged_row_count(), None);
        assert_eq!(split.row_count_for_limit(), None);
        assert_eq!(split.serialize_split_v1().unwrap(), expected);
    }

    #[test]
    fn indexed_split_with_only_empty_deletion_slots_has_exact_count() {
        let split = v1_data_split_builder()
            .with_data_deletion_files(vec![None, None])
            .with_row_ranges(vec![RowRange::new(1, 4), RowRange::new(11, 13)])
            .build()
            .unwrap();
        assert_eq!(split.merged_row_count(), Some(7));
        assert_eq!(split.row_count_for_limit(), Some(7));
    }

    #[test]
    fn raw_and_framed_indexed_split_decode_the_same_selection() {
        // The Java fixture deliberately has three scores for seven positions.
        let malformed = include_bytes!("goldens/split_v1_indexed.bin");
        assert!(DataSplit::deserialize(malformed).is_err());
        assert!(DataSplit::deserialize(&malformed[16..]).is_err());
        let expected = v1_data_split_builder()
            .with_row_ranges(vec![RowRange::new(1, 3)])
            .build()
            .unwrap()
            .with_scores(vec![0.2, 0.4, 0.6])
            .unwrap();
        let framed = expected.serialize_split_v1().unwrap();
        for bytes in [framed.as_slice(), &framed[16..]] {
            let decoded = DataSplit::deserialize(bytes).unwrap();
            assert_eq!(decoded.row_ranges(), expected.row_ranges());
            assert_eq!(decoded.scores(), expected.scores());
            assert!(DataSplit::deserialize(&bytes[..bytes.len() - 1]).is_err());
            let mut trailing = bytes.to_vec();
            trailing.push(0);
            assert!(DataSplit::deserialize(&trailing).is_err());
        }
    }

    #[test]
    fn serialize_indexed_scores_match_java_wire_layout() {
        let split = v1_data_split_builder()
            .with_row_ranges(vec![RowRange::new(1, 4), RowRange::new(11, 13)])
            .build()
            .unwrap();
        let scores = [1.0f32, 0.75, 0.5, 0.25, 0.0, -0.5, -1.0];
        let mut expected = split.serialize_split_v1().unwrap();
        assert_eq!(expected.pop(), Some(0));
        expected.push(1);
        expected.extend_from_slice(&7i32.to_be_bytes());
        for score in scores {
            expected.extend_from_slice(&score.to_be_bytes());
        }
        assert_eq!(
            split.serialize_split_v1_with_scores(Some(&scores)).unwrap(),
            expected
        );
        assert!(split
            .serialize_split_v1_with_scores(Some(&scores[..6]))
            .is_err());
        assert!(v1_data_split_builder()
            .build()
            .unwrap()
            .serialize_split_v1_with_scores(Some(&scores))
            .is_err());
    }

    // A score-free frame derived from the Java fixture.
    fn indexed_split_v1_no_scores() -> Vec<u8> {
        let golden = include_bytes!("goldens/split_v1_indexed.bin");
        let scores_len = 1 + 4 + 3 * 4; // writeBoolean(true) + count + 3 floats
        let mut bytes = golden[..golden.len() - scores_len].to_vec();
        bytes.push(0); // scores = false
        bytes
    }

    #[test]
    fn deserialize_split_v1_data_golden() {
        // `split_v1_data.bin` is the SPLIT_V1 (type 1) frame produced by `v1_data_split_builder`.
        let golden = include_bytes!("goldens/split_v1_data.bin");
        assert_eq!(
            DataSplit::deserialize_split_v1(golden).unwrap(),
            v1_data_split_builder().build().unwrap()
        );
        // Round-trip gate: bytes -> split -> bytes.
        assert_eq!(
            DataSplit::deserialize_split_v1(golden)
                .unwrap()
                .serialize_split_v1()
                .unwrap()
                .as_slice(),
            &golden[..]
        );
    }

    #[test]
    fn deserialize_split_v1_indexed_golden() {
        // IndexedSplit (type 3) without vector scores, carrying row_ranges.
        let frame = indexed_split_v1_no_scores();
        let split = DataSplit::deserialize_split_v1(&frame).unwrap();
        assert_eq!(
            split.row_ranges(),
            Some([RowRange::new(1, 4), RowRange::new(11, 13)].as_slice())
        );
        // Round-trips back to the same bytes.
        assert_eq!(split.serialize_split_v1().unwrap(), frame);
    }

    #[test]
    fn score_projection_rejects_overlapping_ranges_even_out_of_order() {
        let split = DataSplit::deserialize_split_v1(&indexed_split_v1_no_scores())
            .unwrap()
            .with_selected_row_ranges(vec![RowRange::new(2, 3), RowRange::new(0, 2)])
            .with_scores(vec![0.0; 5])
            .unwrap();
        assert!(matches!(
            split.ordered_for_score_projection(),
            Err(crate::Error::DataInvalid { .. })
        ));
    }

    #[test]
    fn deserialize_split_v1_rejects_misaligned_indexed_scores() {
        // This historical Java fixture has three scores for seven positions.
        let golden = include_bytes!("goldens/split_v1_indexed.bin");
        assert!(matches!(
            DataSplit::deserialize_split_v1(golden),
            Err(crate::Error::DataInvalid { .. })
        ));
    }

    #[test]
    fn indexed_scores_round_trip_and_reject_malformed_payloads() {
        let split = DataSplit::deserialize_split_v1(&indexed_split_v1_no_scores()).unwrap();
        let values = vec![0.5, 1.25, -2.0, 4.0, 5.0, 6.0, 7.0];
        let split = split.with_scores(values.clone()).unwrap();
        let bytes = split.serialize_split_v1().unwrap();
        let restored = DataSplit::deserialize_split_v1(&bytes).unwrap();
        assert_eq!(restored.scores(), Some(values.as_slice()));
        assert_eq!(restored, split);
        assert_eq!(restored.serialize_split_v1().unwrap(), bytes);
        assert_eq!(
            serde_json::from_slice::<DataSplit>(&serde_json::to_vec(&split).unwrap()).unwrap(),
            split
        );
        assert!(restored.clone().with_scores(vec![1.0]).is_err());
        assert!(restored
            .with_selected_row_ranges(vec![RowRange::new(1, 1)])
            .scores()
            .is_none());
        let count_offset = bytes.len() - values.len() * 4 - 4;
        for count in [-1, 0, 6, i32::MAX] {
            let mut malformed = bytes.clone();
            malformed[count_offset..count_offset + 4].copy_from_slice(&count.to_be_bytes());
            assert!(DataSplit::deserialize_split_v1(&malformed).is_err());
        }
        for length in count_offset..bytes.len() {
            assert!(DataSplit::deserialize_split_v1(&bytes[..length]).is_err());
        }
    }

    #[test]
    fn absent_total_buckets_round_trips_without_materializing_a_default() {
        let mut split = v1_data_split_builder().build().unwrap();
        let present_len = split.serialize_split_v1().unwrap().len();
        split.total_buckets = None;
        let bytes = split.serialize_split_v1().unwrap();
        assert_eq!(bytes.len(), present_len - 4);
        let restored = DataSplit::deserialize_split_v1(&bytes).unwrap();
        assert_eq!(restored.total_buckets(), 1);
        assert_eq!(restored.total_buckets, None);
        assert_eq!(restored.serialize_split_v1().unwrap(), bytes);
    }

    #[test]
    fn deserialize_split_v1_rejects_unsupported_type() {
        // hand-build a frame with type id 2
        let mut b = Vec::new();
        b.extend_from_slice(&SPLIT_SER_MAGIC.to_be_bytes());
        b.extend_from_slice(&SPLIT_SER_VERSION.to_be_bytes());
        b.extend_from_slice(&2i32.to_be_bytes());
        assert!(matches!(
            DataSplit::deserialize_split_v1(&b),
            Err(crate::Error::Unsupported { .. })
        ));
    }

    #[test]
    fn deserialize_split_v1_rejects_trailing_bytes() {
        let golden = include_bytes!("goldens/split_v1_data.bin");
        let mut b = golden.to_vec();
        b.push(0xff); // one trailing byte after a complete frame
        assert!(matches!(
            DataSplit::deserialize_split_v1(&b),
            Err(crate::Error::DataInvalid { .. })
        ));
    }

    #[test]
    fn deserialize_split_v1_rejects_inverted_row_range() {
        // Take a valid IndexedSplit frame (first range [1,4]) and flip its bounds to from=5,to=2.
        // `RowRange::new` asserts from <= to, so the loop must reject this before constructing it.
        let mut frame = indexed_split_v1_no_scores();
        let needle: Vec<u8> = 1i64
            .to_be_bytes()
            .iter()
            .chain(4i64.to_be_bytes().iter())
            .copied()
            .collect();
        let pos = frame
            .windows(needle.len())
            .position(|w| w == needle.as_slice())
            .expect("range [1,4] present in indexed frame");
        let mut replacement = 5i64.to_be_bytes().to_vec();
        replacement.extend_from_slice(&2i64.to_be_bytes());
        frame[pos..pos + needle.len()].copy_from_slice(&replacement);
        assert!(matches!(
            DataSplit::deserialize_split_v1(&frame),
            Err(crate::Error::DataInvalid { .. })
        ));
    }
}

#[cfg(test)]
mod file_range_tests {
    use super::*;

    #[test]
    fn bridge_and_adjacent_files() {
        let mut files = [(2, 3, 20), (0, 1, 10), (1, 2, 30), (4, 5, 40)];
        assert_eq!(merge_ranges(&mut files), vec![(0, 3, 3, 60), (4, 5, 1, 40)]);
    }
}
