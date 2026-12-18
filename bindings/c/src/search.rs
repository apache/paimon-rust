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

//! Global row-ID filters and scored Arrow results shared by the search builders.

use std::ffi::c_void;
use std::sync::Arc;

use arrow_array::{Float32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use futures::stream;
use paimon::table::{ArrowRecordBatchStream, GlobalIndexResult};
use paimon::vector_search::ScoredRowIds;

use crate::error::{paimon_error, PaimonErrorCode};
use crate::result::paimon_result_record_batch_reader;
use crate::runtime;
use crate::types::paimon_record_batch_reader;

pub(crate) fn invalid(message: &str) -> *mut paimon_error {
    paimon_error::new(PaimonErrorCode::InvalidInput, message.to_owned())
}

/// Copy a global row-ID allow-list. A zero-length list selects no rows.
///
/// # Safety
/// A nonempty input must point to len initialized, aligned i64 values in one allocation.
pub(crate) unsafe fn copy_row_ids(
    ids: *const i64,
    len: usize,
) -> Result<roaring::RoaringTreemap, *mut paimon_error> {
    let mut rows = roaring::RoaringTreemap::new();
    if len != 0 {
        if ids.is_null() || !ids.is_aligned() || len > isize::MAX as usize / size_of::<i64>() {
            return Err(invalid("invalid row ID array"));
        }
        for &id in std::slice::from_raw_parts(ids, len) {
            rows.insert(u64::try_from(id).map_err(|_| invalid("negative global row ID"))?);
        }
    }
    Ok(rows)
}

pub(crate) fn execute_scored(
    search: impl std::future::Future<Output = paimon::Result<GlobalIndexResult>>,
) -> paimon_result_record_batch_reader {
    wrap_search_stream(
        runtime().block_on(async { scored_row_ids_to_stream(search.await?.into_row_ids()?) }),
    )
}

fn scored_row_ids_to_stream(result: ScoredRowIds) -> paimon::Result<ArrowRecordBatchStream> {
    let row_ids = result
        .row_ids
        .into_iter()
        .map(|row_id| {
            i64::try_from(row_id).map_err(|_| paimon::Error::DataInvalid {
                message: format!("Search row id {row_id} exceeds i64::MAX"),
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
        message: format!("Failed to build scored search batch: {e}"),
        source: Some(Box::new(e)),
    })?;
    if batch.num_rows() == 0 {
        Ok(Box::pin(stream::empty()))
    } else {
        Ok(Box::pin(stream::iter([Ok(batch)])))
    }
}

pub(crate) fn wrap_search_stream(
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
