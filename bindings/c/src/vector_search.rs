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

//! C FFI bindings for vector search.
//!
//! Wraps the Rust vector-search builder over the C ABI: a
//! `paimon_vector_search_builder` is created from a table, then configured with
//! the query vector, target column, distance range, limit, options, and an optional
//! scalar filter. The builder is storage-agnostic — it targets both
//! primary-key and append / data-evolution tables.
//!
//! This module provides the builder constructor, its setters, the terminal
//! that runs the search and returns a streaming Arrow reader, and the free
//! function.

use std::collections::HashMap;
use std::ffi::{c_char, c_void};
use std::sync::Arc;

use arrow_array::{Float32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use futures::stream;
use paimon::vector_search::ScoredRowIds;

use paimon::spec::Predicate;
use paimon::table::{ArrowRecordBatchStream, Table, VectorSearchBuilder};
use paimon::table::{GlobalIndexResult, VectorDistanceRange};

use crate::error::{check_non_null, paimon_error, validate_cstr, PaimonErrorCode};
use crate::result::{
    paimon_result_record_batch_reader, paimon_result_vector_read, paimon_result_vector_scan,
    paimon_result_vector_search_builder,
};
use crate::runtime;
use crate::types::*;

/// Create a new vector-search builder from a Table.
///
/// # Safety
/// `table` must be a valid pointer from `paimon_catalog_get_table` or
/// `paimon_table_from_schema_json`, or null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_table_new_vector_search_builder(
    table: *const paimon_table,
) -> paimon_result_vector_search_builder {
    if let Err(e) = check_non_null(table, "table") {
        return paimon_result_vector_search_builder {
            builder: std::ptr::null_mut(),
            error: e,
        };
    }
    let table_ref = &*((*table).inner as *const Table);
    let state = VectorSearchState {
        table: table_ref.clone(),
        vector_column: None,
        query_vector: None,
        limit: None,
        options: HashMap::new(),
        filter: None,
        row_range: None,
        distance_range: None,
        distance_metric: None,
        projection: None,
    };
    let inner = Box::into_raw(Box::new(state)) as *mut c_void;
    paimon_result_vector_search_builder {
        builder: Box::into_raw(Box::new(paimon_vector_search_builder { inner })),
        error: std::ptr::null_mut(),
    }
}

/// Set the target vector column for a vector-search builder.
///
/// # Safety
/// `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
/// null (returns error). `column` must be a valid C string.
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_with_vector_column(
    b: *mut paimon_vector_search_builder,
    column: *const c_char,
) -> *mut paimon_error {
    if let Err(e) = check_non_null(b, "b") {
        return e;
    }
    let col = match validate_cstr(column, "vector column") {
        Ok(s) => s,
        Err(e) => return e,
    };
    let state = &mut *((*b).inner as *mut VectorSearchState);
    state.vector_column = Some(col);
    std::ptr::null_mut()
}

/// Set the query vector for a vector-search builder.
///
/// The `len` floats at `data` are copied into the builder; the caller retains
/// ownership of `data`. An empty vector (`len == 0`) is rejected.
///
/// # Safety
/// `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
/// null (returns error). `data` must point to `len` `f32` values when `len > 0`.
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_with_query_vector(
    b: *mut paimon_vector_search_builder,
    data: *const f32,
    len: usize,
) -> *mut paimon_error {
    if let Err(e) = check_non_null(b, "b") {
        return e;
    }
    if len == 0 {
        return paimon_error::new(
            PaimonErrorCode::InvalidInput,
            "query vector must not be empty".to_string(),
        );
    }
    if data.is_null() {
        return paimon_error::new(
            PaimonErrorCode::InvalidInput,
            "null query vector pointer with non-zero length".to_string(),
        );
    }
    let state = &mut *((*b).inner as *mut VectorSearchState);
    state.query_vector = Some(std::slice::from_raw_parts(data, len).to_vec());
    std::ptr::null_mut()
}

/// Set the maximum number of results for a vector-search builder.
///
/// # Safety
/// `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
/// null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_with_limit(
    b: *mut paimon_vector_search_builder,
    limit: usize,
) -> *mut paimon_error {
    if let Err(e) = check_non_null(b, "b") {
        return e;
    }
    let state = &mut *((*b).inner as *mut VectorSearchState);
    state.limit = Some(limit);
    std::ptr::null_mut()
}

/// Restrict PK or DE hits to an inclusive distance interval before any limit.
/// Pass NULL for an open end. At least one finite bound is required.
/// Without a limit the search collects every match. For DE queries, set the
/// range before creating the scan so it plans the required sources.
///
/// # Safety
/// A non-null builder must be a live vector-search handle. Each non-null bound
/// must point to a readable double for the duration of this call.
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_with_distance_range(
    b: *mut paimon_vector_search_builder,
    min_distance: *const f64,
    max_distance: *const f64,
) -> *mut paimon_error {
    if let Err(e) = vector_search_state(b) {
        return e;
    }
    let range = match (min_distance.as_ref(), max_distance.as_ref()) {
        (Some(&min), Some(&max)) => VectorDistanceRange::closed(min, max),
        (Some(&min), None) => VectorDistanceRange::at_least(min),
        (None, Some(&max)) => VectorDistanceRange::at_most(max),
        (None, None) => {
            return paimon_error::new(
                PaimonErrorCode::InvalidInput,
                "At least one distance bound is required".to_string(),
            )
        }
    };
    match range {
        Ok(range) => {
            let state = &mut *((*b).inner as *mut VectorSearchState);
            state.distance_range = Some(range);
            std::ptr::null_mut()
        }
        Err(e) => paimon_error::new(PaimonErrorCode::InvalidInput, e.to_string()),
    }
}

/// Restrict candidates to the inclusive global row-ID interval before Top-K.
///
/// # Safety
/// A non-null builder must be a live vector-search handle.
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_with_row_range(
    b: *mut paimon_vector_search_builder,
    from: i64,
    to: i64,
) -> *mut paimon_error {
    if let Err(e) = check_non_null(b, "b") {
        return e;
    }
    if from < 0 || from > to {
        return paimon_error::new(
            PaimonErrorCode::InvalidInput,
            format!("Invalid vector search row range [{from}, {to}]"),
        );
    }
    let state = &mut *((*b).inner as *mut VectorSearchState);
    state.row_range = Some((from, to));
    std::ptr::null_mut()
}

/// Require the persisted vector metric to match the requested metric.
///
/// # Safety
/// A non-null builder must be a live vector-search handle. A non-null metric must be a null-terminated UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_with_distance_metric(
    b: *mut paimon_vector_search_builder,
    metric: *const c_char,
) -> *mut paimon_error {
    if let Err(e) = check_non_null(b, "b") {
        return e;
    }
    let metric = match validate_cstr(metric, "distance metric") {
        Ok(metric) => metric,
        Err(e) => return e,
    };
    let normalized = metric.to_ascii_lowercase().replace('-', "_");
    if !matches!(normalized.as_str(), "l2" | "cosine" | "inner_product") {
        return paimon_error::new(
            PaimonErrorCode::InvalidInput,
            format!("Unknown vector search metric: {metric}"),
        );
    }
    let state = &mut *((*b).inner as *mut VectorSearchState);
    state.distance_metric = Some(normalized);
    std::ptr::null_mut()
}

/// Set scan/search options for a vector-search builder.
///
/// # Safety
/// `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
/// null (returns error). `options` must be a valid pointer to `len`
/// `paimon_option` values, or null when `len` is 0.
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_with_options(
    b: *mut paimon_vector_search_builder,
    options: *const paimon_option,
    len: usize,
) -> *mut paimon_error {
    if let Err(e) = check_non_null(b, "b") {
        return e;
    }
    if options.is_null() && len > 0 {
        return paimon_error::new(
            PaimonErrorCode::InvalidInput,
            "null options pointer with non-zero length".to_string(),
        );
    }
    let mut map = HashMap::with_capacity(len);
    if len > 0 {
        let slice = std::slice::from_raw_parts(options, len);
        for opt in slice {
            let key = match validate_cstr(opt.key, "option key") {
                Ok(s) => s,
                Err(e) => return e,
            };
            let value = match validate_cstr(opt.value, "option value") {
                Ok(s) => s,
                Err(e) => return e,
            };
            map.insert(key, value);
        }
    }
    let state = &mut *((*b).inner as *mut VectorSearchState);
    state.options = map;
    std::ptr::null_mut()
}

/// Set an optional scalar predicate applied before vector Top-K.
///
/// The Rust core resolves the predicate to an allow-list for the selected
/// primary-key or data-evolution/global-index search path.
///
/// The predicate is consumed (ownership transferred to the builder). Pass null
/// to clear any previously set filter.
///
/// # Safety
/// `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
/// null (returns error). `predicate` must be a valid pointer from a
/// `paimon_predicate_*` function, or null.
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_with_filter(
    b: *mut paimon_vector_search_builder,
    predicate: *mut paimon_predicate,
) -> *mut paimon_error {
    if let Err(e) = check_non_null(b, "b") {
        return e;
    }

    let state = &mut *((*b).inner as *mut VectorSearchState);

    if predicate.is_null() {
        state.filter = None;
        return std::ptr::null_mut();
    }

    let pred_wrapper = Box::from_raw(predicate);
    let pred = Box::from_raw(pred_wrapper.inner as *mut Predicate);
    state.filter = Some(*pred);
    std::ptr::null_mut()
}

/// Restrict the columns materialized by `paimon_vector_search_builder_execute_read`
/// to `columns` (plus the always-appended `__paimon_search_score`). Without this
/// call `execute_read` materializes every user table column. Only affects
/// `execute_read`.
///
/// `columns` is a null-terminated array of null-terminated C strings; output
/// order follows the caller-specified order. An empty list is a valid zero-column
/// projection (only the score column is materialized). Pass null to clear any
/// previously set projection.
///
/// Unlike `paimon_read_builder_with_projection`, this does not validate column
/// names eagerly: the vector builder resolves the projection against the schema
/// when the search runs, so an unknown column surfaces as an error from
/// `paimon_vector_search_builder_execute_read`.
///
/// # Safety
/// `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
/// null (returns error). `columns` must be a null-terminated array of
/// null-terminated C strings, or null to clear the projection.
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_with_projection(
    b: *mut paimon_vector_search_builder,
    columns: *const *const c_char,
) -> *mut paimon_error {
    if let Err(e) = check_non_null(b, "b") {
        return e;
    }

    let state = &mut *((*b).inner as *mut VectorSearchState);

    if columns.is_null() {
        state.projection = None;
        return std::ptr::null_mut();
    }

    let mut col_names = Vec::new();
    let mut ptr = columns;
    while !(*ptr).is_null() {
        let c_str = std::ffi::CStr::from_ptr(*ptr);
        match c_str.to_str() {
            Ok(s) => col_names.push(s.to_string()),
            Err(e) => {
                return paimon_error::new(
                    PaimonErrorCode::InvalidInput,
                    format!("Invalid UTF-8 in projection column name: {e}"),
                );
            }
        }
        ptr = ptr.add(1);
    }

    state.projection = Some(col_names);
    std::ptr::null_mut()
}

/// Free a paimon_vector_search_builder.
///
/// # Safety
/// Only call with a builder returned from `paimon_table_new_vector_search_builder`.
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_free(b: *mut paimon_vector_search_builder) {
    if !b.is_null() {
        let wrapper = Box::from_raw(b);
        if !wrapper.inner.is_null() {
            drop(Box::from_raw(wrapper.inner as *mut VectorSearchState));
        }
    }
}

/// Execute the vector search and return a streaming Arrow reader over the
/// materialized rows (projected user columns plus `__paimon_search_score`).
/// Works for both primary-key and data-evolution tables. Consume via
/// `paimon_record_batch_reader_next` and free with `paimon_record_batch_reader_free`.
///
/// # Safety
/// `b` must be a valid pointer from `paimon_table_new_vector_search_builder`, or
/// null (returns an error result).
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_execute_read(
    b: *mut paimon_vector_search_builder,
) -> paimon_result_record_batch_reader {
    let state = match vector_search_state(b) {
        Ok(state) => state,
        Err(error) => {
            return paimon_result_record_batch_reader {
                reader: std::ptr::null_mut(),
                error,
            }
        }
    };
    let builder = configured_builder(state);
    wrap_vector_stream(runtime().block_on(async {
        materialize_search_result(builder.execute().await?, state.projection.as_deref()).await
    }))
}

/// Return an Arrow reader of global Int64 row IDs and Float32 scores. Free the returned reader with paimon_record_batch_reader_free.
///
/// # Safety
/// A non-null builder must be a live vector-search handle.
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_execute_scored(
    b: *mut paimon_vector_search_builder,
) -> paimon_result_record_batch_reader {
    let state = match vector_search_state(b) {
        Ok(state) => state,
        Err(error) => {
            return paimon_result_record_batch_reader {
                reader: std::ptr::null_mut(),
                error,
            }
        }
    };
    let builder = configured_builder(state);
    wrap_vector_stream(
        runtime()
            .block_on(async { scored_row_ids_to_stream(builder.execute().await?.into_row_ids()?) }),
    )
}

fn scored_row_ids_to_stream(result: ScoredRowIds) -> paimon::Result<ArrowRecordBatchStream> {
    let row_ids = result
        .row_ids
        .into_iter()
        .map(|row_id| {
            i64::try_from(row_id).map_err(|_| paimon::Error::DataInvalid {
                message: format!("Vector search row id {row_id} exceeds i64::MAX"),
                source: None,
            })
        })
        .collect::<paimon::Result<Vec<_>>>()?;
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("row_id", ArrowDataType::Int64, false),
        ArrowField::new("score", ArrowDataType::Float32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(row_ids)),
            Arc::new(Float32Array::from(result.scores)),
        ],
    )
    .map_err(|e| paimon::Error::UnexpectedError {
        message: format!("Failed to build scored vector-search batch: {e}"),
        source: Some(Box::new(e)),
    })?;
    if batch.num_rows() == 0 {
        Ok(Box::pin(stream::empty()))
    } else {
        Ok(Box::pin(stream::iter([Ok(batch)])))
    }
}

pub(crate) async fn materialize_search_result(
    result: GlobalIndexResult,
    projection: Option<&[String]>,
) -> paimon::Result<ArrowRecordBatchStream> {
    let mut reader = result.new_read_builder();
    if let Some(cols) = projection {
        let col_refs: Vec<&str> = cols.iter().map(String::as_str).collect();
        reader.with_projection(&col_refs);
    }
    let stream = reader.read().await?;
    Ok(match result.table() {
        Some(table) => {
            crate::table::canonicalize_vector_stream(stream, table.schema().fields(), projection)
        }
        None => stream,
    })
}

pub(crate) fn wrap_vector_stream(
    result: paimon::Result<ArrowRecordBatchStream>,
) -> paimon_result_record_batch_reader {
    match result {
        Ok(stream) => paimon_result_record_batch_reader {
            reader: Box::into_raw(Box::new(paimon_record_batch_reader {
                inner: Box::into_raw(Box::new(stream)) as *mut c_void,
            })),
            error: std::ptr::null_mut(),
        },
        Err(e) => paimon_result_record_batch_reader {
            reader: std::ptr::null_mut(),
            error: paimon_error::from_paimon(e),
        },
    }
}

unsafe fn vector_search_state<'a>(
    builder: *const paimon_vector_search_builder,
) -> Result<&'a VectorSearchState, *mut paimon_error> {
    check_non_null(builder, "builder")?;
    check_non_null((*builder).inner, "builder is not initialized")?;
    Ok(&*((*builder).inner as *const VectorSearchState))
}

fn configured_builder(state: &VectorSearchState) -> VectorSearchBuilder<'_> {
    let mut builder = state.table.new_vector_search_builder();
    if let Some(column) = &state.vector_column {
        builder.with_vector_column(column);
    }
    if let Some(vector) = &state.query_vector {
        builder.with_query_vector(vector.clone());
    }
    if let Some(limit) = state.limit {
        builder.with_limit(limit);
    }
    if let Some(range) = state.distance_range {
        builder.with_distance_range(range);
    }
    builder.with_options(state.options.clone());
    if let Some(filter) = &state.filter {
        builder.with_filter(filter.clone());
    }
    if let Some((from, to)) = state.row_range {
        builder.with_row_range(paimon::table::RowRange::new(from, to));
    }
    if let Some(metric) = &state.distance_metric {
        builder.with_expected_distance_metric(metric);
    }
    builder
}

/// Create an owned DE or PK vector scan. The vector column must be configured;
/// a query vector and limit are not required. Free with paimon_vector_scan_free.
/// # Safety
/// builder must be a live vector-search builder handle, or null (error).
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_new_scan(
    builder: *const paimon_vector_search_builder,
) -> paimon_result_vector_scan {
    let result = vector_search_state(builder).and_then(|state| {
        configured_builder(state)
            .new_scan()
            .map_err(paimon_error::from_paimon)
    });
    match result {
        Ok(scan) => paimon_result_vector_scan {
            scan: Box::into_raw(Box::new(paimon_vector_scan {
                inner: Box::into_raw(Box::new(scan)) as *mut c_void,
            })),
            error: std::ptr::null_mut(),
        },
        Err(error) => paimon_result_vector_scan {
            scan: std::ptr::null_mut(),
            error,
        },
    }
}

/// Create an owned DE or PK reader from configured query parameters and projection.
/// The builder may then be freed. Free the reader with paimon_vector_read_free.
/// # Safety
/// builder must be a live vector-search builder handle, or null (error).
#[no_mangle]
pub unsafe extern "C" fn paimon_vector_search_builder_new_read(
    builder: *const paimon_vector_search_builder,
) -> paimon_result_vector_read {
    let result = vector_search_state(builder).and_then(|state| {
        configured_builder(state)
            .new_read()
            .map(|read| VectorReadState {
                read,
                projection: state.projection.clone(),
            })
            .map_err(paimon_error::from_paimon)
    });
    match result {
        Ok(read) => paimon_result_vector_read {
            read: Box::into_raw(Box::new(paimon_vector_read {
                inner: Box::into_raw(Box::new(read)) as *mut c_void,
            })),
            error: std::ptr::null_mut(),
        },
        Err(error) => paimon_result_vector_read {
            read: std::ptr::null_mut(),
            error,
        },
    }
}

// --- C ABI signature guards -------------------------------------------------
//
// These symbols are called across the FFI boundary with fixed argument counts:
// bindings prepare a libffi call interface (CIF) per symbol, and external
// consumers link against the generated headers (e.g. Doris integrations).
// Adding or reordering a parameter on one of these existing symbols silently
// breaks every such caller — the extra argument is read from an undefined
// register/stack slot at the ABI boundary.
//
// These compile-time assertions pin the existing signatures. To add behavior,
// introduce a new symbol instead of changing one of these; touching a signature
// here will fail to compile.
const _: unsafe extern "C" fn(*const paimon_table) -> paimon_result_vector_search_builder =
    paimon_table_new_vector_search_builder;
const _: unsafe extern "C" fn(
    *mut paimon_vector_search_builder,
    *const c_char,
) -> *mut paimon_error = paimon_vector_search_builder_with_vector_column;
const _: unsafe extern "C" fn(
    *mut paimon_vector_search_builder,
    *const f32,
    usize,
) -> *mut paimon_error = paimon_vector_search_builder_with_query_vector;
const _: unsafe extern "C" fn(*mut paimon_vector_search_builder, usize) -> *mut paimon_error =
    paimon_vector_search_builder_with_limit;
const _: unsafe extern "C" fn(
    *mut paimon_vector_search_builder,
    *const f64,
    *const f64,
) -> *mut paimon_error = paimon_vector_search_builder_with_distance_range;
const _: unsafe extern "C" fn(
    *mut paimon_vector_search_builder,
    *const paimon_option,
    usize,
) -> *mut paimon_error = paimon_vector_search_builder_with_options;
const _: unsafe extern "C" fn(
    *mut paimon_vector_search_builder,
    *mut paimon_predicate,
) -> *mut paimon_error = paimon_vector_search_builder_with_filter;
const _: unsafe extern "C" fn(
    *mut paimon_vector_search_builder,
    *const *const c_char,
) -> *mut paimon_error = paimon_vector_search_builder_with_projection;
const _: unsafe extern "C" fn(*mut paimon_vector_search_builder) =
    paimon_vector_search_builder_free;
const _: unsafe extern "C" fn(
    *mut paimon_vector_search_builder,
) -> paimon_result_record_batch_reader = paimon_vector_search_builder_execute_read;

const _: unsafe extern "C" fn(*const paimon_vector_search_builder) -> paimon_result_vector_scan =
    paimon_vector_search_builder_new_scan;
const _: unsafe extern "C" fn(*const paimon_vector_search_builder) -> paimon_result_vector_read =
    paimon_vector_search_builder_new_read;

const _: unsafe extern "C" fn(*mut paimon_vector_search_builder, i64, i64) -> *mut paimon_error =
    paimon_vector_search_builder_with_row_range;
const _: unsafe extern "C" fn(
    *mut paimon_vector_search_builder,
    *const c_char,
) -> *mut paimon_error = paimon_vector_search_builder_with_distance_metric;
const _: unsafe extern "C" fn(
    *mut paimon_vector_search_builder,
) -> paimon_result_record_batch_reader = paimon_vector_search_builder_execute_scored;
