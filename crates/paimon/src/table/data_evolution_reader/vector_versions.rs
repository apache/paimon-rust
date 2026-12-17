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

//! Range-wise Vector column providers across projections, formats and schemas.

use std::collections::{HashMap, HashSet};

use arrow_array::RecordBatch;
use async_stream::try_stream;
use futures::StreamExt;

use super::{
    dedicated_file_row_range, intersect_local_ranges, is_vector_store_file_name,
    vector_format_suffix, PreparedMergeGroup, ResolvedFileInfo,
};
use crate::spec::{DataField, DataFileMeta};
use crate::table::data_file_reader::DataFileReader;
use crate::table::{ArrowRecordBatchStream, RowRange};
use crate::{DataSplit, Error};

#[cfg(test)]
#[path = "vector_versions_tests.rs"]
mod tests;

/// One lazy reader for all winning ranges of a file. A batch may span several
/// ranges; keep its unused rows while another version supplies the rows between.
struct VectorFileRead {
    file: DataFileMeta,
    ranges: Vec<RowRange>,
    stream: Option<ArrowRecordBatchStream>,
    cursor: Option<(RecordBatch, usize)>,
    remaining_rows: i64,
}

impl VectorFileRead {
    fn new(file: DataFileMeta, ranges: Vec<RowRange>) -> Self {
        let remaining_rows = ranges.iter().map(RowRange::count).sum();
        Self {
            file,
            ranges,
            stream: None,
            cursor: None,
            remaining_rows,
        }
    }

    fn invalid_row_count(&self) -> Error {
        Error::DataInvalid {
            message: format!(
                "Vector file '{}' did not produce its selected row count",
                self.file.file_name
            ),
            source: None,
        }
    }

    async fn next_batch(
        &mut self,
        reader: &DataFileReader,
        split: &DataSplit,
        range_rows: i64,
    ) -> crate::Result<RecordBatch> {
        if self.stream.is_none() {
            let data_fields = reader.derive_data_fields(&self.file).await?;
            self.stream = Some(reader.read_single_file_stream(
                split,
                self.file.clone(),
                data_fields,
                None,
                Some(std::mem::take(&mut self.ranges)),
            )?);
        }
        while self.cursor.is_none() {
            let Some(batch) = self.stream.as_mut().unwrap().next().await else {
                return Err(self.invalid_row_count());
            };
            let batch = batch?;
            if batch.num_rows() > 0 {
                self.cursor = Some((batch, 0));
            }
        }
        let (batch, offset) = self.cursor.as_mut().unwrap();
        let count = range_rows.min((batch.num_rows() - *offset) as i64) as usize;
        let output = batch.slice(*offset, count);
        *offset += count;
        if *offset == batch.num_rows() {
            self.cursor = None;
        }
        self.remaining_rows -= count as i64;
        if self.remaining_rows == 0 {
            if self.cursor.is_some() {
                return Err(self.invalid_row_count());
            }
            // Check EOF (including late errors), then release the reader and
            // its decoded pages as soon as this file's last range is consumed.
            while let Some(batch) = self.stream.as_mut().unwrap().next().await {
                if batch?.num_rows() > 0 {
                    return Err(self.invalid_row_count());
                }
            }
            self.stream = None;
        }
        Ok(output)
    }
}

pub(super) fn first_field<'a>(
    files: &[DataFileMeta],
    infos: &'a [ResolvedFileInfo],
) -> Option<&'a i32> {
    files
        .iter()
        .zip(infos)
        .min_by(|(left, l), (right, r)| {
            left.schema_id
                .cmp(&right.schema_id)
                .then_with(|| {
                    vector_format_suffix(&left.file_name)
                        .encode_utf16()
                        .cmp(vector_format_suffix(&right.file_name).encode_utf16())
                })
                .then_with(|| compare_vector_columns(l, r))
        })
        .and_then(|(_, info)| info.field_ids.first())
}

// VectorStoreBunchKey compares each normalized column with Java String.compareTo.
fn compare_vector_columns(left: &ResolvedFileInfo, right: &ResolvedFileInfo) -> std::cmp::Ordering {
    let left = left.normalized_write_cols.as_deref().unwrap_or_default();
    let right = right.normalized_write_cols.as_deref().unwrap_or_default();
    left.iter()
        .zip(right)
        .map(|(a, b)| a.encode_utf16().cmp(b.encode_utf16()))
        .find(|order| !order.is_eq())
        .unwrap_or_else(|| left.len().cmp(&right.len()))
}

/// Select tracking metadata without opening a vector column that was pruned.
/// Java's sequential VectorFileBunch keeps the first file at a given start,
/// even if an older file at that start covers more rows.
pub(super) fn tracking_files<'a>(
    files: &'a [DataFileMeta],
    infos: &[ResolvedFileInfo],
    id: i32,
    pushed: bool,
) -> (Vec<(&'a DataFileMeta, bool)>, Option<Vec<RowRange>>) {
    let mut kept: Vec<&DataFileMeta> = Vec::new();
    let mut fallback = Vec::new();
    let mut truncated = false;
    for (file, info) in files.iter().zip(infos) {
        if !info.field_ids.contains(&id) {
            // A sparse tracking column can have no value for a selected
            // row. Rust retains the newest other active file in those gaps.
            if pushed {
                fallback.push((file, false));
            }
            continue;
        }
        if let Some(previous) = kept.last() {
            let (start, end) = previous.row_id_range().expect("validated vector range");
            let (first, last) = file.row_id_range().expect("validated vector range");
            if first == start
                || (first <= end && file.max_sequence_number <= previous.max_sequence_number)
            {
                truncated |= last > end;
                continue;
            }
            if pushed && first <= end {
                kept.pop();
                truncated = true;
            }
        }
        kept.push(file);
    }

    // Both a same-start skip and an overlapping replacement can discard
    // an entire file. All other columns must follow the surviving IDs.
    let coverage = truncated.then(|| {
        crate::table::merge_row_ranges(
            kept.iter()
                .map(|file| {
                    let (first, last) = file.row_id_range().expect("validated vector range");
                    RowRange::new(first, last)
                })
                .collect(),
        )
    });
    fallback.extend(kept.into_iter().map(|file| (file, true)));
    (fallback, coverage)
}

pub(super) struct Plan {
    pub versioned: bool,
    pub tracking_prefix: Option<RowRange>,
}

impl Plan {
    const SEQUENTIAL: Self = Self {
        versioned: false,
        tracking_prefix: None,
    };
    const VERSIONED: Self = Self {
        versioned: true,
        tracking_prefix: None,
    };
}

/// Retain the bundled fast path for simple rolled files. A field can otherwise
/// have several schemas/projections, overlapping versions or missing ranges.
pub(super) fn plan(
    group: &PreparedMergeGroup,
    infos: &[ResolvedFileInfo],
    column_only: bool,
    projected: Option<&HashSet<i32>>,
    row_ranges: Option<&[RowRange]>,
) -> Plan {
    let files = &group.files;
    let mut vector_only = column_only;
    let use_write_order = projected.is_some_and(|ids| !ids.is_empty());
    let mut reads_blob = false;
    let mut providers = HashMap::<i32, (usize, Vec<&DataFileMeta>)>::new();
    for (index, (file, info)) in files.iter().zip(infos).enumerate() {
        if !is_vector_store_file_name(&file.file_name) {
            vector_only = false;
            // In a column-only group every other file is a BLOB.
            reads_blob |=
                projected.is_some_and(|ids| info.field_ids.iter().any(|id| ids.contains(id)));
            continue;
        }
        for id in &info.field_ids {
            let (first, ranges) = providers.entry(*id).or_insert_with(|| (index, Vec::new()));
            let previous = &files[*first];
            // Java plans conflicts against each file's projected row type,
            // preserving write order even for the same set of field IDs.
            let different_columns = if use_write_order {
                infos[*first].field_ids != info.field_ids
            } else {
                infos[*first].normalized_write_cols != info.normalized_write_cols
            };
            if different_columns
                || previous.schema_id != file.schema_id
                || vector_format_suffix(&previous.file_name)
                    != vector_format_suffix(&file.file_name)
            {
                return Plan::VERSIONED;
            }
            ranges.push(file);
        }
    }
    // A projected BLOB may cover exactly the same shorter prefix as the
    // retained vectors. The caller intersects only when the bunches agree.
    let tracking_only =
        vector_only && projected.is_some_and(|ids| providers.keys().all(|id| !ids.contains(id)));
    if tracking_only || reads_blob {
        let mut ends = providers
            .values()
            .map(|(_, files)| sequential_end(group, files, true, None, false));
        let common_end = ends
            .next()
            .flatten()
            .filter(|&end| ends.all(|other| other == Some(end)));
        if let Some(end) = common_end {
            if end - group.first_row_id < group.logical_row_count {
                return Plan {
                    versioned: reads_blob,
                    tracking_prefix: Some(RowRange::new(group.first_row_id, end - 1)),
                };
            }
            if tracking_only {
                return Plan::SEQUENTIAL;
            }
        }
    }
    if tracking_only {
        // Retain Rust's sparse fallback. With range pushdown the first
        // bunch and the other active files supply tracking per selected row.
        return if row_ranges.is_some() {
            Plan::SEQUENTIAL
        } else {
            Plan::VERSIONED
        };
    }

    for (id, (_, files)) in providers {
        let read_values = projected.is_none_or(|ids| ids.contains(&id));
        if !read_values && row_ranges.is_some() {
            continue;
        }
        let Some(end) = sequential_end(group, &files, column_only, row_ranges, read_values) else {
            return Plan::VERSIONED;
        };
        if row_ranges.is_none() && end - group.first_row_id != group.logical_row_count {
            return Plan::VERSIONED;
        }
    }
    Plan::SEQUENTIAL
}

// As in Java's DataEvolutionVectorReadPlanner, a completely superseded
// file does not force the range-based plan. The distinction also determines
// which vector bunch supplies row tracking in a column-only delta.
fn sequential_end(
    group: &PreparedMergeGroup,
    files: &[&DataFileMeta],
    column_only: bool,
    selected: Option<&[RowRange]>,
    read_values: bool,
) -> Option<i64> {
    // Row ranges are sorted and merged before planning. A gap [start, end)
    // matters only if it contains a selected row.
    let selects_gap = |start: i64, end: i64| {
        start < end
            && selected.is_none_or(|ranges| {
                let index = ranges.partition_point(|range| range.to() < start);
                ranges.get(index).is_some_and(|range| range.from() < end)
            })
    };
    // normalize_merge_group already orders files by start, newest first.
    let mut next = group.first_row_id;
    let mut latest = i64::MIN;
    let mut skipped = std::collections::BinaryHeap::new();
    for file in files {
        let (from, to) = file.row_id_range()?;
        if column_only && from < next && file.max_sequence_number < latest {
            // An older file may also cover later segments. Each of those
            // must be newer than it for the sequential reader to skip it.
            if read_values && to >= next {
                skipped.push((file.max_sequence_number, to));
            }
            continue;
        }
        while skipped.peek().is_some_and(|(_, end)| *end < from) {
            skipped.pop();
        }
        if from < next
            || selects_gap(next, from)
            || skipped
                .peek()
                .is_some_and(|(seq, _)| *seq >= file.max_sequence_number)
        {
            return None;
        }
        next = to.checked_add(1)?;
        latest = file.max_sequence_number;
    }
    let end = group.first_row_id.checked_add(group.logical_row_count)?;
    (next <= end && (!read_values || !selects_gap(next, end))).then_some(next)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn read(
    reader: DataFileReader,
    split: &DataSplit,
    files: &[DataFileMeta],
    first: i64,
    rows: i64,
    selected: Option<Vec<RowRange>>,
    fields: &[DataField],
    batch_size: Option<usize>,
) -> crate::Result<ArrowRecordBatchStream> {
    let mut files = files.to_vec();
    // The first file claiming a row wins. Java orders equally recent
    // incremental candidates by file name, independent of manifest order.
    files.sort_by(|left, right| {
        right
            .max_sequence_number
            .cmp(&left.max_sequence_number)
            .then_with(|| {
                if split.is_streaming() {
                    left.file_name
                        .encode_utf16()
                        .cmp(right.file_name.encode_utf16())
                } else {
                    left.first_row_id.cmp(&right.first_row_id)
                }
            })
    });
    let selected = selected.unwrap_or_else(|| vec![RowRange::new(first, first + rows - 1)]);
    let mut covered = Vec::new();
    let mut reads = Vec::new();
    let mut file_reads = Vec::new();
    let mut previous_version: Option<(i64, i64)> = None;
    for file in files {
        let range = dedicated_file_row_range(&file)?;
        if range.from() < first || range.to() >= first + rows {
            return Err(Error::DataInvalid {
                message: "Vector version exceeds its normal row-ID range".into(),
                source: None,
            });
        }
        if !split.is_streaming()
            && previous_version.is_some_and(|(sequence, end)| {
                sequence == file.max_sequence_number && range.from() <= end
            })
        {
            return Err(Error::DataInvalid {
                message: "Vector versions at the same sequence overlap for one field".into(),
                source: None,
            });
        }
        previous_version = Some((file.max_sequence_number, range.to()));
        let winning =
            crate::table::source::exclude_row_ranges(std::slice::from_ref(&range), &covered);
        let ranges = intersect_local_ranges(&winning, &selected);
        if !ranges.is_empty() {
            let index = file_reads.len();
            reads.extend(ranges.iter().map(|range| (range.clone(), Some(index))));
            file_reads.push(VectorFileRead::new(file, ranges));
        }
        covered.push(range);
        covered = crate::table::merge_row_ranges(covered);
    }
    let missing = crate::table::source::exclude_row_ranges(&selected, &covered);
    if !missing.is_empty() && fields.iter().any(|field| !field.data_type().is_nullable()) {
        return Err(Error::DataInvalid {
            message: "Vector versions do not cover the requested row-ID range".into(),
            source: None,
        });
    }
    // Normal merges can join ranges predating a nullable field. Reading their
    // missing values is safe; compaction separately requires full field coverage.
    reads.extend(missing.into_iter().map(|range| (range, None)));
    reads.sort_by_key(|(range, _)| range.from());
    // Interleaved readers can deadlock if a paused reader holds the shared
    // prefetch permits needed by the next file.
    let mut started = vec![false; file_reads.len()];
    let mut previous_source = None;
    let interleaved = reads
        .iter()
        .filter_map(|(_, source)| *source)
        .any(|source| {
            if previous_source == Some(source) {
                return false;
            }
            previous_source = Some(source);
            std::mem::replace(&mut started[source], true)
        });
    let reader = if interleaved {
        reader.without_parquet_prefetch()
    } else {
        reader
    };
    let schema = crate::arrow::build_read_arrow_schema(fields)?;
    let batch_size = batch_size.unwrap_or(1024).max(1);
    let split = split.clone();
    Ok(try_stream! {
        for (range, source) in reads {
            if let Some(index) = source {
                let mut left = range.count();
                while left > 0 {
                    let batch = file_reads[index].next_batch(&reader, &split, left).await?;
                    left -= batch.num_rows() as i64;
                    yield batch;
                }
            } else {
                let mut left = range.count();
                while left > 0 {
                    let count = usize::try_from(left).unwrap_or(usize::MAX).min(batch_size);
                    let columns = schema.fields().iter()
                        .map(|field| arrow_array::new_null_array(field.data_type(), count))
                        .collect();
                    yield RecordBatch::try_new(schema.clone(), columns).map_err(|error| {
                        Error::DataInvalid {
                            message: "Cannot build missing Vector rows".into(),
                            source: Some(Box::new(error)),
                        }
                    })?;
                    left -= count as i64;
                }
            }
        }
    }
    .boxed())
}
