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

//! Table-level system reads using the core SystemRead schema and execution path.

use std::ffi::{c_char, c_void};
use std::ptr;

use futures::StreamExt;
use paimon::spec::Predicate;
use paimon::table::Table;

use crate::error::{check_non_null, paimon_error, validate_cstr, PaimonErrorCode};
use crate::result::{paimon_result_record_batch_reader, paimon_result_system_read};
use crate::runtime;
use crate::table::{export_arrow_schema, projection_names, wrap_read_stream};
use crate::types::{paimon_system_read, paimon_table};

/// Open a table-level system relation by suffix (e.g. "files", without '$').
/// A null snapshot_id keeps the table's scan settings. A positive ID pins the
/// data snapshot for relations that read one. History tables such as snapshots
/// still list their history. A missing ID is an error.
///
/// The read owns its table view. Free it with paimon_system_read_free.
///
/// # Safety
/// `table` must be live and `name` must be a NUL-terminated UTF-8 string.
/// A non-null snapshot_id must point to a readable i64. All inputs are borrowed.
#[no_mangle]
pub unsafe extern "C" fn paimon_table_new_system_read(
    table: *const paimon_table,
    name: *const c_char,
    snapshot_id: *const i64,
) -> paimon_result_system_read {
    let create = || {
        check_non_null(table, "table")?;
        check_non_null((*table).inner, "table.inner")?;
        let table = &*(*table).inner.cast::<Table>();
        let name = validate_cstr(name, "name")?;
        let mut read = table
            .new_system_read(&name)
            .map_err(paimon_error::from_paimon)?;
        if let Some(&id) = snapshot_id.as_ref() {
            if id <= 0 {
                return Err(paimon_error::new(
                    PaimonErrorCode::InvalidInput,
                    "snapshot ID must be positive".into(),
                ));
            }
            let snapshot = runtime()
                .block_on(table.snapshot_manager().get_snapshot(id))
                .map_err(paimon_error::from_paimon)?;
            read.with_snapshot(Some(&snapshot));
        }
        Ok(paimon_system_read(read))
    };
    match create() {
        Ok(read) => paimon_result_system_read {
            read: Box::into_raw(Box::new(read)),
            error: ptr::null_mut(),
        },
        Err(error) => paimon_result_system_read {
            read: ptr::null_mut(),
            error,
        },
    }
}

/// Export the current output schema, including any projection. Release the
/// independent result with its ArrowSchema release callback.
///
/// # Safety
/// read must be live. schema must point to an initialized writable ArrowSchema
/// with a null release callback. Errors leave it unchanged.
#[no_mangle]
pub unsafe extern "C" fn paimon_system_read_export_arrow_schema(
    read: *const paimon_system_read,
    schema: *mut c_void,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(read, "read") {
        return error;
    }
    export_arrow_schema(schema, &(*read).0.schema())
}

/// Select system columns by exact name, in caller order. A null pointer
/// restores all columns. An empty list preserves row counts with zero columns.
///
/// # Safety
/// read must be exclusively borrowed. Non-null columns must be a null-terminated
/// list of NUL-terminated UTF-8 strings, borrowed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn paimon_system_read_with_projection(
    read: *mut paimon_system_read,
    columns: *const *const c_char,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(read, "read") {
        return error;
    }
    let read = &mut (*read).0;
    let names = if columns.is_null() {
        read.full_row_type()
            .fields()
            .iter()
            .map(|f| f.name().to_owned())
            .collect()
    } else {
        match projection_names(columns) {
            Ok(names) => names,
            Err(error) => return error,
        }
    };
    let columns: Vec<_> = names.iter().map(String::as_str).collect();
    match read.with_projection(&columns) {
        Ok(_) => ptr::null_mut(),
        Err(error) => paimon_error::from_paimon(error),
    }
}

/// Replace the filter with a Paimon REST predicate (LeafPredicate or
/// CompoundPredicate JSON). Field names resolve against the full system
/// schema, including columns absent from the output. Filtering precedes LIMIT.
///
/// # Safety
/// read must be exclusively borrowed. json must be a NUL-terminated UTF-8
/// string borrowed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn paimon_system_read_with_filter_json(
    read: *mut paimon_system_read,
    json: *const c_char,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(read, "read") {
        return error;
    }
    let json = match validate_cstr(json, "json") {
        Ok(json) => json,
        Err(error) => return error,
    };
    let read = &mut (*read).0;
    match Predicate::from_rest_json(&json, read.full_row_type().fields())
        .and_then(|predicate| read.with_filter(predicate))
    {
        Ok(_) => ptr::null_mut(),
        Err(error) => paimon_error::from_paimon(error),
    }
}

/// Replace the maximum number of output rows. Zero selects no rows.
///
/// # Safety
/// read must be exclusively borrowed.
#[no_mangle]
pub unsafe extern "C" fn paimon_system_read_with_limit(
    read: *mut paimon_system_read,
    limit: usize,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(read, "read") {
        return error;
    }
    (*read).0.with_limit(limit);
    ptr::null_mut()
}

/// Execute a whole system read. Core materializes one batch, even for an
/// empty result. The returned reader is independent of the read and table.
/// Use paimon_record_batch_reader_next and paimon_record_batch_reader_free.
///
/// # Safety
/// read must be a live system read borrowed for this call.
#[no_mangle]
pub unsafe extern "C" fn paimon_system_read_to_arrow(
    read: *const paimon_system_read,
) -> paimon_result_record_batch_reader {
    if let Err(error) = check_non_null(read, "read") {
        return paimon_result_record_batch_reader {
            reader: ptr::null_mut(),
            error,
        };
    }
    let read = &(*read).0;
    let batch = runtime().block_on(read.read());
    wrap_read_stream(
        batch.map(|batch| futures::stream::iter([Ok(batch)]).boxed()),
        read.read_type(),
    )
}

/// Free a system read. Null is a no-op.
///
/// # Safety
/// A non-null read must be owned by the caller and freed exactly once.
#[no_mangle]
pub unsafe extern "C" fn paimon_system_read_free(read: *mut paimon_system_read) {
    if !read.is_null() {
        drop(Box::from_raw(read));
    }
}
