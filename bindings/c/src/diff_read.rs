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

//! Bounded primary-key Diff. Each distributed work unit owns both endpoint states.

use std::ptr;

use paimon::spec::MergeEngine;
use paimon::table::{AuditLogTable, Table};
use paimon::{DataSplit, IncrementalPlan, IncrementalScanMode, IncrementalSplit};

use crate::error::paimon_error;
use crate::result::{
    paimon_result_diff_pair, paimon_result_diff_plan, paimon_result_record_batch_reader,
};
use crate::runtime;
use crate::types::*;

fn invalid(message: &str) -> paimon::Error {
    paimon::Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

fn plan_result(result: paimon::Result<IncrementalPlan>) -> paimon_result_diff_plan {
    match result {
        Ok(plan) => paimon_result_diff_plan {
            plan: Box::into_raw(Box::new(paimon_diff_plan(plan))),
            error: ptr::null_mut(),
        },
        Err(error) => paimon_result_diff_plan {
            plan: ptr::null_mut(),
            error: paimon_error::from_paimon(error),
        },
    }
}

/// Compare two retained snapshot IDs on a deduplicate primary-key table.
/// Equal endpoints yield an empty plan. No limit or projection prunes either
/// endpoint. Free the returned plan with paimon_diff_plan_free.
///
/// # Safety
/// `table` must be a live table or null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_table_plan_diff(
    table: *const paimon_table,
    start_exclusive: i64,
    end_inclusive: i64,
) -> paimon_result_diff_plan {
    let Some(table) = table.as_ref() else {
        return plan_result(Err(invalid("null table")));
    };
    let table = &*table.inner.cast::<Table>();
    let scan = table.new_read_builder().new_incremental_scan(
        IncrementalScanMode::Diff,
        start_exclusive,
        end_inclusive,
    );
    plan_result(runtime().block_on(scan.plan()))
}

/// Return the number of independently schedulable partition/bucket pairs.
///
/// # Safety
/// `plan` must be a live Diff plan or null (returns zero).
#[no_mangle]
pub unsafe extern "C" fn paimon_diff_plan_num_pairs(plan: *const paimon_diff_plan) -> usize {
    plan.as_ref().map_or(0, |p| p.0.splits().len())
}

/// # Safety
/// `plan` must be null or an owned Diff plan that has not been freed.
#[no_mangle]
pub unsafe extern "C" fn paimon_diff_plan_free(plan: *mut paimon_diff_plan) {
    if !plan.is_null() {
        drop(Box::from_raw(plan));
    }
}

/// Export one pair as two arrays of Java SplitSerializer v1 DataSplit frames.
/// Send both arrays together. Either side may be empty. Each array is owned
/// independently of the plan and must be freed with paimon_bytes_array_free.
///
/// # Safety
/// `plan` must be a live Diff plan or null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_diff_plan_export_pair(
    plan: *const paimon_diff_plan,
    index: usize,
) -> paimon_result_diff_pair {
    let result = (|| {
        let plan = plan.as_ref().ok_or_else(|| invalid("null Diff plan"))?;
        let Some(IncrementalSplit::DiffPair { before, after }) = plan.0.splits().get(index) else {
            return Err(invalid("Diff pair index out of bounds"));
        };
        let encode = |side: &[DataSplit]| {
            side.iter()
                .map(DataSplit::serialize_split_v1)
                .collect::<paimon::Result<Vec<_>>>()
        };
        Ok((encode(before)?, encode(after)?))
    })();
    match result {
        Ok((before, after)) => paimon_result_diff_pair {
            before: paimon_bytes_array::new(before),
            after: paimon_bytes_array::new(after),
            error: ptr::null_mut(),
        },
        Err(error) => paimon_result_diff_pair {
            before: paimon_bytes_array::empty(),
            after: paimon_bytes_array::empty(),
            error: paimon_error::from_paimon(error),
        },
    }
}

unsafe fn decode_side(data: *const paimon_bytes, len: usize) -> paimon::Result<Vec<DataSplit>> {
    if len == 0 {
        return Ok(Vec::new());
    }
    if data.is_null() {
        return Err(invalid("null Diff split array"));
    }
    std::slice::from_raw_parts(data, len)
        .iter()
        .map(|bytes| {
            if bytes.data.is_null() || bytes.len == 0 {
                return Err(invalid("null or empty Diff split"));
            }
            let split = DataSplit::deserialize(std::slice::from_raw_parts(bytes.data, bytes.len))?;
            if split.is_streaming() || split.snapshot_id() <= 0 || split.data_files().is_empty() {
                return Err(invalid("Diff requires non-empty snapshot DataSplits"));
            }
            Ok(split)
        })
        .collect()
}

/// Import one complete partition/bucket pair. Each side contains all its
/// snapshot DataSplits, including shared files and endpoint-specific deletion
/// vectors. Java IncrementalSplit may omit shared files and is not accepted.
/// The caller guarantees completeness and compatible bucket layouts. Import
/// does not consult table metadata. Free the plan with paimon_diff_plan_free.
///
/// # Safety
/// Each non-empty array must point to the specified number of paimon_bytes.
/// Buffers and arrays are borrowed for this call. Null with nonzero length
/// returns an error. An absent endpoint bucket has length zero.
#[no_mangle]
pub unsafe extern "C" fn paimon_diff_plan_from_pair(
    before: *const paimon_bytes,
    before_len: usize,
    after: *const paimon_bytes,
    after_len: usize,
) -> paimon_result_diff_plan {
    plan_result((|| {
        if before_len == 0 && after_len == 0 {
            return Err(invalid("Diff pair has no splits"));
        }
        let pair = IncrementalSplit::DiffPair {
            before: decode_side(before, before_len)?,
            after: decode_side(after, after_len)?,
        };
        IncrementalPlan::try_new(IncrementalScanMode::Diff, vec![pair])
    })())
}

/// Read inserted and updated after images, omitting deletes. Offset and length
/// select whole pairs and saturate at the end. Filtered reads return Unsupported.
/// Apply predicates to the Diff output in the caller. The reader owns its inputs.
/// Free it with paimon_record_batch_reader_free.
///
/// # Safety
/// `read` and `plan` must be live handles or null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_table_read_to_diff_arrow(
    read: *const paimon_table_read,
    plan: *const paimon_diff_plan,
    offset: usize,
    length: usize,
) -> paimon_result_record_batch_reader {
    read_diff(read, plan, offset, length, false)
}

/// Like paimon_table_read_to_diff_arrow, with Rust audit semantics: +I,
/// -U/+U and -D. Output prepends rowkind and optional _SEQUENCE_NUMBER.
/// Filtered reads return Unsupported. Apply predicates and LIMIT in the caller.
///
/// # Safety
/// `read` and `plan` must be live handles or null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_table_read_to_diff_audit_log_arrow(
    read: *const paimon_table_read,
    plan: *const paimon_diff_plan,
    offset: usize,
    length: usize,
) -> paimon_result_record_batch_reader {
    read_diff(read, plan, offset, length, true)
}

unsafe fn read_diff(
    read: *const paimon_table_read,
    plan: *const paimon_diff_plan,
    offset: usize,
    length: usize,
    audit: bool,
) -> paimon_result_record_batch_reader {
    let result = (|| {
        let read = read.as_ref().ok_or_else(|| invalid("null read"))?;
        let state = &*read.inner.cast::<TableReadState>();
        let plan = plan.as_ref().ok_or_else(|| invalid("null Diff plan"))?;
        // Imported pairs did not pass through the native Diff planner.
        let schema = state.table.schema();
        if schema.primary_keys().is_empty()
            || schema.core_options().merge_engine()? != MergeEngine::Deduplicate
        {
            return Err(paimon::Error::Unsupported {
                message: "Diff requires a deduplicate primary-key table".into(),
            });
        }
        // Filtering either endpoint before comparison can turn an update
        // into an insert or delete, even if the caller filters again.
        if state.filter.is_some() {
            return Err(paimon::Error::Unsupported {
                message: "Diff requires an unfiltered read. Apply predicates to the Diff output."
                    .into(),
            });
        }
        if state.index_score_name.is_some() {
            return Err(paimon::Error::Unsupported {
                message: "Diff does not produce index scores".into(),
            });
        }
        let pairs = plan.0.splits();
        let start = offset.min(pairs.len());
        let end = offset.saturating_add(length).min(pairs.len());
        // The common worker case consumes its entire imported pair.
        let subset;
        let selected = if start == 0 && end == pairs.len() {
            &plan.0
        } else {
            subset =
                IncrementalPlan::try_new(IncrementalScanMode::Diff, pairs[start..end].to_vec())?;
            &subset
        };
        let read = state.table_read(state.read_type.clone());
        let (stream, fields) = if audit {
            let mut fields = AuditLogTable::new(state.table.clone()).fields()?;
            fields.truncate(fields.len() - schema.fields().len());
            fields.extend_from_slice(&state.read_type);
            (read.to_audit_log_arrow(selected)?, fields)
        } else {
            (
                read.to_incremental_arrow(selected)?,
                state.read_type.clone(),
            )
        };
        Ok(crate::table::canonicalize_read_stream(stream, fields))
    })();
    match result {
        Ok(stream) => paimon_result_record_batch_reader {
            reader: Box::into_raw(Box::new(paimon_record_batch_reader {
                inner: Box::into_raw(Box::new(stream)).cast(),
            })),
            error: ptr::null_mut(),
        },
        Err(error) => paimon_result_record_batch_reader {
            reader: ptr::null_mut(),
            error: paimon_error::from_paimon(error),
        },
    }
}
