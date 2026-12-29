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

//! Physical row filtering for primary-key vector and full-text searches.

use super::data_file_reader::DataFileReader;
use super::search_task::invalid;
use super::{DataSplit, RowRange, Table};
use crate::arrow::format::FilePredicates;
use crate::arrow::residual::{evaluate_predicates_mask, widen_scan_fields};
use crate::deletion_vector::DeletionVector;
use crate::spec::{Predicate, PrimaryKeyIndexSourceFile};
use arrow_array::Array;
use futures::TryStreamExt;
use roaring::RoaringTreemap;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Missing entries are unrestricted. An empty list excludes the file.
/// Non-empty lists contain sorted, merged, inclusive file-local ranges.
pub(crate) type RowRangesByFile = HashMap<String, Vec<RowRange>>;

/// Partition-only conjuncts are handled by the scan or the reader's partition
/// pruner. Mixed disjunctions still need the restored partition values per row.
pub(super) fn split_filter(
    table: &Table,
    filter: Option<&Predicate>,
) -> (Option<Predicate>, Vec<Predicate>) {
    let Some(filter) = filter else {
        return (None, Vec::new());
    };
    super::bucket_filter::split_partition_and_data_predicates(
        filter.clone(),
        table.schema().fields(),
        table.schema().partition_keys(),
    )
}

/// Project just the predicate columns. The physical read itself must not filter
/// rows, since its output order recovers the original file positions.
pub(super) fn predicate_reader(
    table: &Table,
    predicates: Vec<Predicate>,
) -> (DataFileReader, FilePredicates) {
    let residual = FilePredicates {
        predicates,
        row_filter_factory: None,
        file_fields: table.schema().fields().to_vec(),
    };
    let reader = DataFileReader::new(
        table.file_io().clone(),
        table.schema_manager().clone(),
        table.schema().id(),
        table.schema().fields().to_vec(),
        table.data_fields_extractor(),
        widen_scan_fields(&[], Some(&residual)),
        Vec::new(),
    )
    .with_partition_fields(table.schema().partition_fields())
    .with_table_options(table.schema().options().clone());
    (reader, residual)
}

/// Read the plan's allowed physical rows and return merged ranges matching the
/// residual, as in Java `PrimaryKeyVectorRead.residualRowRanges`.
///
/// The reader projects predicate columns without pushing the predicate down, so
/// each emitted row can be mapped back to its physical position. This uses neither
/// `_ROW_ID` nor `first_row_id`. Ascending matches are coalesced as they arrive.
///
/// Missing `allowed_rows` entries permit the entire file; empty ranges skip it
/// without a read. Every active file gets an output entry, including empty results,
/// so a rejected file cannot become unrestricted in the search kernel. Inactive
/// files are not searched and need no residual read.
///
/// `reader` must be predicate-free; `residual.file_fields` resolves predicate
/// indices against each emitted batch by name.
pub(super) async fn residual_row_ranges_by_file(
    reader: &DataFileReader,
    split: &DataSplit,
    active_names: &HashSet<&str>,
    residual: &FilePredicates,
    allowed_rows: Option<&RowRangesByFile>,
) -> crate::Result<RowRangesByFile> {
    let scan_fields = reader.read_type();
    let mut out: RowRangesByFile = HashMap::new();
    for file_meta in split.data_files() {
        if !active_names.contains(file_meta.file_name.as_str()) {
            continue;
        }
        // Register an empty result even when the plan or predicate excludes
        // every row. A missing entry would permit the entire file.
        let ranges = out.entry(file_meta.file_name.clone()).or_default();
        let selection = allowed_rows.and_then(|by_file| by_file.get(&file_meta.file_name));
        if selection.is_some_and(Vec::is_empty) {
            continue;
        }
        let data_fields = reader.derive_data_fields(file_meta).await?;
        let mut stream = match selection {
            Some(ranges) => reader.read_single_file_stream_local_ranges(
                split,
                file_meta.clone(),
                data_fields,
                None,
                ranges.clone(),
            )?,
            None => {
                reader.read_single_file_stream(split, file_meta.clone(), data_fields, None, None)?
            }
        };
        // Rows arrive in ascending physical order, and the read emitted exactly what
        // was selected (no pushdown predicate, no deletion vector), so walking the
        // selection in step with the rows recovers each row's file-local position.
        let mut selected: Box<dyn Iterator<Item = i64> + Send> = match selection {
            Some(ranges) => Box::new(ranges.iter().flat_map(|range| range.from()..=range.to())),
            None => Box::new(0..file_meta.row_count.max(0)),
        };
        while let Some(batch) = stream.try_next().await? {
            let num_rows = batch.num_rows();
            let mask = evaluate_predicates_mask(
                &batch,
                &residual.predicates,
                &residual.file_fields,
                scan_fields,
            )?;
            for row_index in 0..num_rows {
                let position = selected.next().ok_or_else(|| {
                    invalid(format!(
                        "residual scan of '{}' emitted more rows than the selection allows",
                        file_meta.file_name
                    ))
                })?;
                let keep = match &mask {
                    // NULL follows the same NULL -> false convention the Arrow filter
                    // kernel applies, so a null mask slot drops the row.
                    Some(mask) => mask.is_valid(row_index) && mask.value(row_index),
                    // No predicate contributed a mask (identity) -> keep every row.
                    None => true,
                };
                if keep {
                    // Reads return ascending physical positions, so coalesce
                    // consecutive matches directly into Java's range form.
                    match ranges.last_mut() {
                        Some(last) if last.to().checked_add(1) == Some(position) => {
                            *last = RowRange::new(last.from(), position);
                        }
                        _ => ranges.push(RowRange::new(position, position)),
                    }
                }
            }
        }
        if selected.next().is_some() {
            return Err(invalid(format!(
                "residual scan of '{}' emitted fewer rows than the selection allows",
                file_meta.file_name
            )));
        }
    }
    Ok(out)
}

/// Load the snapshot's deletion vectors once for this bucket. Keep the
/// factory's shared vectors instead of copying their bitmaps.
pub(super) async fn bucket_deletion_vectors<'a>(
    reader: &DataFileReader,
    split: &DataSplit,
    names: impl IntoIterator<Item = &'a str>,
) -> crate::Result<HashMap<String, Arc<DeletionVector>>> {
    let Some(factory) = reader.build_split_dv_factory(split).await? else {
        return Ok(HashMap::new());
    };
    let mut dvs = HashMap::new();
    for name in names {
        if let Some(dv) = factory.get_deletion_vector(name) {
            dvs.entry(name.to_owned()).or_insert_with(|| dv.clone());
        }
    }
    Ok(dvs)
}

/// Map file-local selections into the index's concatenated source order.
/// Inactive files still occupy ordinals. Charge every insertion before
/// expanding a range so the ANN backend can enforce its allocation limit.
pub(crate) fn live_row_ids(
    sources: &[PrimaryKeyIndexSourceFile],
    is_active: impl Fn(&str) -> bool,
    dvs: &HashMap<String, Arc<DeletionVector>>,
    selections: Option<&RowRangesByFile>,
    mut charge: impl FnMut(u64) -> crate::Result<()>,
) -> crate::Result<RoaringTreemap> {
    let mut live = RoaringTreemap::new();
    let mut deleted = RoaringTreemap::new();
    let mut offset = 0u64;
    for source in sources {
        let name = source.file_name();
        let rows = u64::try_from(source.row_count())
            .map_err(|_| invalid("index source row count must not be negative"))?;
        let end = offset
            .checked_add(rows)
            .ok_or_else(|| invalid("index source row counts overflow u64"))?;
        if is_active(name) {
            if let Some(ranges) = selections.and_then(|map| map.get(name)) {
                for range in ranges {
                    let (from, to) = (range.from(), range.to());
                    if from < 0 || to < from || to >= source.row_count() {
                        return Err(invalid(format!(
                            "pre-filter range [{from}, {to}] is out of range for source file {name} ({rows} rows)"
                        )));
                    }
                    charge((to - from + 1) as u64)?;
                    live.insert_range((offset + from as u64)..=(offset + to as u64));
                }
            } else if rows > 0 {
                charge(rows)?;
                live.insert_range(offset..end);
            }
            if let Some(dv) = dvs.get(name) {
                for position in dv.iter() {
                    // Check against this file even when the predicate excluded it.
                    // Otherwise an invalid deletion can remove a later file's row.
                    if position >= rows {
                        return Err(invalid(format!(
                            "deleted position {position} is out of range for source file {name} ({rows} rows)"
                        )));
                    }
                    deleted.insert(offset + position);
                }
            }
        }
        offset = end;
    }
    live -= deleted;
    Ok(live)
}
