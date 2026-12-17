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

//! Full-text search over a pinned table. All search and scoring are provided by paimon.

use std::ffi::c_char;
use std::ptr;

use paimon::spec::Predicate;
use paimon::table::{RowRange, Table};

use crate::error::{check_non_null, paimon_error, validate_cstr};
use crate::result::{paimon_result_full_text_search_builder, paimon_result_record_batch_reader};
use crate::runtime;
use crate::search::{copy_row_ids, execute_scored, invalid};
use crate::types::{paimon_full_text_search_builder, paimon_predicate, paimon_table};

/// Create a full-text builder pinned to a positive snapshot ID. The input table
/// may be released afterwards. The snapshot selects the data and the input
/// table supplies the read schema. Free the builder with paimon_full_text_search_builder_free.
///
/// # Safety
/// `table` must be a live table handle or null.
#[no_mangle]
pub unsafe extern "C" fn paimon_table_new_full_text_search_builder(
    table: *const paimon_table,
    snapshot_id: i64,
) -> paimon_result_full_text_search_builder {
    let create = || {
        check_non_null(table, "table")?;
        check_non_null((*table).inner, "table.inner")?;
        if snapshot_id <= 0 {
            return Err(invalid("full-text search requires a positive snapshot ID"));
        }
        let table = &*((*table).inner as *const Table);
        table
            .schema()
            .core_options()
            .ensure_read_authorized()
            .map_err(paimon_error::from_paimon)?;
        let snapshot = runtime()
            .block_on(table.snapshot_manager().get_snapshot(snapshot_id))
            .map_err(paimon_error::from_paimon)?;
        let builder = table
            .copy_with_pinned_snapshot(Some(&snapshot))
            .new_full_text_search_builder()
            .into_owned();
        Ok(paimon_full_text_search_builder(builder))
    };
    match create() {
        Ok(builder) => paimon_result_full_text_search_builder {
            builder: Box::into_raw(Box::new(builder)),
            error: ptr::null_mut(),
        },
        Err(error) => paimon_result_full_text_search_builder {
            builder: ptr::null_mut(),
            error,
        },
    }
}

/// Set the indexed column and JSON query DSL, copying both strings.
///
/// # Safety
/// `b` must be a live, exclusively borrowed builder or null. Non-null strings
/// must be NUL-terminated and valid for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn paimon_full_text_search_builder_with_query(
    b: *mut paimon_full_text_search_builder,
    column: *const c_char,
    query: *const c_char,
) -> *mut paimon_error {
    let Some(b) = b.as_mut() else {
        return invalid("null full-text builder");
    };
    let column = match validate_cstr(column, "text column") {
        Ok(s) => s,
        Err(e) => return e,
    };
    let query = match validate_cstr(query, "full-text query") {
        Ok(s) => s,
        Err(e) => return e,
    };
    if column.is_empty() || query.is_empty() {
        return invalid("empty full-text column or query");
    }
    b.0.with_query(&column, &query);
    ptr::null_mut()
}

/// Set the maximum number of scored hits.
///
/// # Safety
/// `b` must be a live, exclusively borrowed builder or null.
#[no_mangle]
pub unsafe extern "C" fn paimon_full_text_search_builder_with_limit(
    b: *mut paimon_full_text_search_builder,
    limit: usize,
) -> *mut paimon_error {
    let Some(b) = b.as_mut() else {
        return invalid("null full-text builder");
    };
    if limit == 0 {
        return invalid("full-text limit must be positive");
    }
    b.0.with_limit(limit);
    ptr::null_mut()
}

/// Add a scalar predicate before top-K. Consumes the predicate only on success.
///
/// # Safety
/// Both handles must be live and exclusively owned, or null.
#[no_mangle]
pub unsafe extern "C" fn paimon_full_text_search_builder_with_filter(
    b: *mut paimon_full_text_search_builder,
    predicate: *mut paimon_predicate,
) -> *mut paimon_error {
    let Some(b) = b.as_mut() else {
        return invalid("null full-text builder");
    };
    if predicate.is_null() || (*predicate).inner.is_null() {
        return invalid("null full-text predicate");
    }
    let predicate = Box::from_raw(predicate);
    b.0.with_filter(*Box::from_raw(predicate.inner as *mut Predicate));
    ptr::null_mut()
}

/// Replace the explicit IDs. These intersect the interval and predicate before top-K.
/// An empty list is distinct from an unrestricted search.
///
/// # Safety
/// `b` must be a live, exclusively borrowed builder or null. `ids` must point
/// to `len` readable i64s; null is allowed when len is zero.
#[no_mangle]
pub unsafe extern "C" fn paimon_full_text_search_builder_with_include_row_ids(
    b: *mut paimon_full_text_search_builder,
    ids: *const i64,
    len: usize,
) -> *mut paimon_error {
    let Some(b) = b.as_mut() else {
        return invalid("null full-text builder");
    };
    match copy_row_ids(ids, len) {
        Ok(rows) => {
            b.0.with_include_row_ids(rows);
            ptr::null_mut()
        }
        Err(e) => e,
    }
}

/// Set an inclusive global row-ID interval, keeping explicit IDs and predicates.
///
/// # Safety
/// `b` must be a live, exclusively borrowed builder or null.
#[no_mangle]
pub unsafe extern "C" fn paimon_full_text_search_builder_with_row_range(
    b: *mut paimon_full_text_search_builder,
    from: i64,
    to: i64,
) -> *mut paimon_error {
    let Some(b) = b.as_mut() else {
        return invalid("null full-text builder");
    };
    if from < 0 || to < from {
        return invalid("invalid full-text row range");
    }
    b.0.with_row_range(RowRange::new(from, to));
    ptr::null_mut()
}

/// Return an independent Arrow reader of global Int64 row IDs and Float32 scores.
/// Physical PK positions are not global IDs and return an error.
///
/// # Safety
/// `b` must be a live builder handle or null.
#[no_mangle]
pub unsafe extern "C" fn paimon_full_text_search_builder_execute_scored(
    b: *const paimon_full_text_search_builder,
) -> paimon_result_record_batch_reader {
    let Some(b) = b.as_ref() else {
        return paimon_result_record_batch_reader {
            reader: ptr::null_mut(),
            error: invalid("null full-text builder"),
        };
    };
    execute_scored(b.0.execute())
}

/// # Safety
/// `b` must be a live builder returned by paimon_table_new_full_text_search_builder
/// that has not been freed, or null.
#[no_mangle]
pub unsafe extern "C" fn paimon_full_text_search_builder_free(
    b: *mut paimon_full_text_search_builder,
) {
    if !b.is_null() {
        drop(Box::from_raw(b));
    }
}

// Keep the C signatures stable for callers loading the symbols dynamically.
const _: unsafe extern "C" fn(*const paimon_table, i64) -> paimon_result_full_text_search_builder =
    paimon_table_new_full_text_search_builder;
const _: unsafe extern "C" fn(
    *mut paimon_full_text_search_builder,
    *const c_char,
    *const c_char,
) -> *mut paimon_error = paimon_full_text_search_builder_with_query;
const _: unsafe extern "C" fn(*mut paimon_full_text_search_builder, usize) -> *mut paimon_error =
    paimon_full_text_search_builder_with_limit;
const _: unsafe extern "C" fn(
    *mut paimon_full_text_search_builder,
    *mut paimon_predicate,
) -> *mut paimon_error = paimon_full_text_search_builder_with_filter;
const _: unsafe extern "C" fn(
    *mut paimon_full_text_search_builder,
    *const i64,
    usize,
) -> *mut paimon_error = paimon_full_text_search_builder_with_include_row_ids;
const _: unsafe extern "C" fn(*mut paimon_full_text_search_builder, i64, i64) -> *mut paimon_error =
    paimon_full_text_search_builder_with_row_range;
const _: unsafe extern "C" fn(
    *const paimon_full_text_search_builder,
) -> paimon_result_record_batch_reader = paimon_full_text_search_builder_execute_scored;
const _: unsafe extern "C" fn(*mut paimon_full_text_search_builder) =
    paimon_full_text_search_builder_free;
