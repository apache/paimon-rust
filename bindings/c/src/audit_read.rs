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

//! Audit and binlog reads over assigned splits.

use std::ffi::{c_char, c_void};

use arrow_array::ffi::FFI_ArrowSchema;
use paimon::table::{AuditLogRead, AuditLogTable, Table};
use paimon::{IncrementalPlan, IncrementalScanMode, IncrementalSplit, Plan};

use crate::error::{check_non_null, paimon_error, validate_cstr, PaimonErrorCode};
use crate::result::{paimon_result_plan, paimon_result_record_batch_reader};
use crate::runtime;
use crate::types::*;

/// Export the full audit schema, including rowkind and the
/// optional configured sequence number, through the Arrow C Data Interface.
/// The output remains valid after the table is freed. Release it using its
/// ArrowSchema release callback. Errors leave the output unchanged.
///
/// # Safety
/// `table` must be a live table or null (returns error). `schema` must point to
/// initialized, writable, empty ArrowSchema storage or be null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_table_export_audit_arrow_schema(
    table: *const paimon_table,
    schema: *mut c_void,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(table, "table") {
        return error;
    }
    if let Err(error) = check_non_null(schema, "schema") {
        return error;
    }
    let output = schema.cast::<FFI_ArrowSchema>();
    if (*output).release.is_some() {
        return paimon_error::new(
            PaimonErrorCode::InvalidInput,
            "ArrowSchema output must be empty".into(),
        );
    }
    let table = &*((*table).inner as *const Table);
    let fields = match AuditLogTable::new(table.clone()).fields() {
        Ok(fields) => fields,
        Err(error) => return paimon_error::from_paimon(error),
    };
    let exported = paimon::arrow::build_target_arrow_schema(&fields).and_then(|schema| {
        FFI_ArrowSchema::try_from(schema.as_ref()).map_err(|error| paimon::Error::DataInvalid {
            message: format!("Failed to export audit schema: {error}"),
            source: Some(Box::new(error)),
        })
    });
    match exported {
        Ok(schema) => {
            std::ptr::write(output, schema);
            std::ptr::null_mut()
        }
        Err(error) => paimon_error::from_paimon(error),
    }
}

/// Plan a current-state audit scan using an ordinary ReadBuilder's table view,
/// user-column projection, case sensitivity and filters. Core audit planning
/// preserves retracts and complete merge groups; its LIMIT pruning is disabled.
/// Free the result with `paimon_plan_free`.
///
/// # Safety
/// `builder` must be a live ReadBuilder or null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_read_builder_plan_audit(
    builder: *const paimon_read_builder,
) -> paimon_result_plan {
    if let Err(error) = check_non_null(builder, "builder") {
        return paimon_result_plan {
            plan: std::ptr::null_mut(),
            error,
        };
    }
    let state = &*((*builder).inner as *const ReadBuilderState);
    let planned = (|| {
        let mut read_builder = state.table.new_read_builder();
        read_builder.with_case_sensitive(state.case_sensitive);
        if let Some(columns) = &state.projected_columns {
            let columns = columns.iter().map(String::as_str).collect::<Vec<_>>();
            read_builder.with_projection(&columns)?;
        }
        if let Some(filter) = &state.filter {
            read_builder.with_filter(filter.clone());
        }
        runtime().block_on(read_builder.new_audit_scan().plan())
    })();
    match planned {
        Ok(plan) => paimon_result_plan {
            plan: Box::into_raw(Box::new(paimon_plan {
                inner: Box::into_raw(Box::new(plan)).cast(),
            })),
            error: std::ptr::null_mut(),
        },
        Err(error) => paimon_result_plan {
            plan: std::ptr::null_mut(),
            error: paimon_error::from_paimon(error),
        },
    }
}

/// Read current-state audit rows from the selected logical splits. `plan` can
/// come from audit planning or `paimon_plan_from_split_bytes`; external callers
/// must preserve audit merge groups, including first-row/DV overlap boundaries.
/// This entry point does not interpret incremental or changelog plans.
///
/// The ordinary read selects user columns. Output prepends rowkind and the
/// table-configured optional sequence column; an empty user projection reads
/// only those system columns. Enforce final system-column filters and LIMIT in
/// the caller. Offset/length select complete splits and saturate as for ordinary
/// reads. The stream owns its inputs and outlives the read and plan handles.
///
/// # Safety
/// `read` and `plan` must be live handles or null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_table_read_to_audit_log_arrow(
    read: *const paimon_table_read,
    plan: *const paimon_plan,
    offset: usize,
    length: usize,
) -> paimon_result_record_batch_reader {
    read_log(read, plan, offset, length, LogRead::CurrentAudit)
}

/// Read physical audit events from assigned streaming DataSplits. The planner
/// must supply the resolved mode ("delta" or "changelog") and complete splits
/// from that mode. This call never resolves a snapshot or replans the interval.
/// A DataSplit does not identify which manifest supplied its files.
///
/// Delta on append-only tables yields +I. Primary-key Delta and Changelog
/// preserve physical row kinds, including repeated keys and retracts. Output
/// starts with rowkind and the optional configured _SEQUENCE_NUMBER, followed
/// by the user projection. Apply final filters and LIMIT in the caller.
///
/// Offset and length select whole splits and saturate at the plan boundary.
/// The returned reader owns its inputs. Free with paimon_record_batch_reader_free.
///
/// # Safety
/// `read` and `plan` must be live handles. `mode` must point to a NUL-terminated
/// UTF-8 string borrowed for this call. Null inputs return errors.
#[no_mangle]
pub unsafe extern "C" fn paimon_table_read_to_streaming_audit_log_arrow(
    read: *const paimon_table_read,
    plan: *const paimon_plan,
    offset: usize,
    length: usize,
    mode: *const c_char,
) -> paimon_result_record_batch_reader {
    match streaming_mode(mode) {
        Ok(mode) => read_log(read, plan, offset, length, LogRead::StreamingAudit(mode)),
        Err(error) => read_error(error),
    }
}

/// Read assigned streaming DataSplits in resolved "delta" or "changelog" mode.
/// Within each split, -U and the following row form one event, even across
/// batch boundaries. A trailing -U is a singleton. User columns are lists,
/// rowkind comes from the last image and optional _SEQUENCE_NUMBER from the first.
/// Use an unfiltered read and apply predicates and LIMIT after packing.
///
/// Offset and length select complete splits and saturate at the plan boundary.
/// The reader owns its inputs. Free it with paimon_record_batch_reader_free.
///
/// # Safety
/// `read` and `plan` must be live handles. `mode` must point to a NUL-terminated
/// UTF-8 string borrowed for this call. Null inputs return errors.
#[no_mangle]
pub unsafe extern "C" fn paimon_table_read_to_streaming_binlog_arrow(
    read: *const paimon_table_read,
    plan: *const paimon_plan,
    offset: usize,
    length: usize,
    mode: *const c_char,
) -> paimon_result_record_batch_reader {
    match streaming_mode(mode) {
        Ok(mode) => read_log(read, plan, offset, length, LogRead::StreamingBinlog(mode)),
        Err(error) => read_error(error),
    }
}

enum LogRead {
    CurrentAudit,
    StreamingAudit(IncrementalScanMode),
    StreamingBinlog(IncrementalScanMode),
}

unsafe fn streaming_mode(mode: *const c_char) -> Result<IncrementalScanMode, *mut paimon_error> {
    match validate_cstr(mode, "mode")?.as_str() {
        "delta" => Ok(IncrementalScanMode::Delta),
        "changelog" => Ok(IncrementalScanMode::Changelog),
        _ => Err(paimon_error::new(
            PaimonErrorCode::InvalidInput,
            "Streaming log reads require a resolved delta or changelog mode".into(),
        )),
    }
}

fn read_error(error: *mut paimon_error) -> paimon_result_record_batch_reader {
    paimon_result_record_batch_reader {
        reader: std::ptr::null_mut(),
        error,
    }
}

unsafe fn read_log(
    read: *const paimon_table_read,
    plan: *const paimon_plan,
    offset: usize,
    length: usize,
    kind: LogRead,
) -> paimon_result_record_batch_reader {
    if let Err(error) = check_non_null(read, "read") {
        return read_error(error);
    }
    if let Err(error) = check_non_null(plan, "plan") {
        return read_error(error);
    }
    let state = &*(*read).inner.cast::<TableReadState>();
    let plan = &*(*plan).inner.cast::<Plan>();
    let start = offset.min(plan.splits().len());
    let end = offset.saturating_add(length).min(plan.splits().len());
    let selected = &plan.splits()[start..end];
    let stream = (|| {
        let all_fields = AuditLogTable::new(state.table.clone()).fields()?;
        let system_count = all_fields.len() - state.table.schema().fields().len();
        let mut fields = all_fields[..system_count].to_vec();
        for field in &state.read_type {
            if !fields.iter().any(|selected| selected.id() == field.id()) {
                fields.push(field.clone());
            }
        }
        let stream = if let LogRead::StreamingAudit(mode) | LogRead::StreamingBinlog(mode) = kind {
            if selected.iter().any(|split| !split.is_streaming()) {
                return Err(paimon::Error::DataInvalid {
                    message: "Streaming log reads require streaming DataSplits".into(),
                    source: None,
                });
            }
            if state.index_score_name.is_some() {
                return Err(paimon::Error::Unsupported {
                    message: "Streaming log reads do not produce index scores".into(),
                });
            }
            let events = selected
                .iter()
                .cloned()
                .map(IncrementalSplit::Data)
                .collect();
            let incremental = IncrementalPlan::try_new(mode, events)?;
            // The incremental reader adds the system prefix itself. The
            // current-state reader takes the complete output projection.
            let read = state.table_read(fields[system_count..].to_vec());
            if matches!(kind, LogRead::StreamingBinlog(_)) {
                fields = read.streaming_binlog_read_type()?;
                read.to_streaming_binlog_arrow(&incremental)?
            } else {
                read.to_audit_log_arrow(&incremental)?
            }
        } else {
            AuditLogRead::new(state.table_read(fields.clone()))?.to_arrow(selected)?
        };
        Ok(crate::table::canonicalize_read_stream(stream, fields))
    })();
    match stream {
        Ok(stream) => paimon_result_record_batch_reader {
            reader: Box::into_raw(Box::new(paimon_record_batch_reader {
                inner: Box::into_raw(Box::new(stream)).cast(),
            })),
            error: std::ptr::null_mut(),
        },
        Err(error) => read_error(paimon_error::from_paimon(error)),
    }
}
