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

//! Share buffers through the Arrow C Data Interface until DataFusion and
//! Vortex use the same Arrow version. Never cast Rust array trait objects.

use crate::{Error, Result};
use arrow_array::{ffi, Array, RecordBatch, StructArray};
use arrow_array_60::ffi as ffi60;
use arrow_schema::{Field, Schema};
use std::ptr::from_mut;

fn invalid(error: impl std::fmt::Display) -> Error {
    Error::DataInvalid {
        message: format!("Failed to exchange Arrow data with Vortex: {error}"),
        source: None,
    }
}

pub(super) fn struct_field(schema: &Schema, nullable: bool) -> Result<arrow_schema_60::Field> {
    let field = Field::new_struct("", schema.fields().clone(), nullable);
    let mut schema = ffi::FFI_ArrowSchema::try_from(&field).map_err(invalid)?;
    // SAFETY: both schemas implement the ArrowSchema C ABI. from_raw moves the
    // release callback and leaves the source empty.
    let schema = unsafe { ffi60::FFI_ArrowSchema::from_raw(from_mut(&mut schema).cast()) };
    arrow_schema_60::Field::try_from(&schema).map_err(invalid)
}

pub(super) fn to_vortex(batch: &RecordBatch) -> Result<arrow_array_60::ArrayRef> {
    let data = StructArray::from(batch.clone()).into_data();
    let (mut array, mut schema) = ffi::to_ffi(&data).map_err(invalid)?;
    // SAFETY: the matching C array and schema came from a valid Arrow batch.
    // from_raw transfers ownership once. The imported array retains the buffers.
    let data = unsafe {
        let array = ffi60::FFI_ArrowArray::from_raw(from_mut(&mut array).cast());
        let schema = ffi60::FFI_ArrowSchema::from_raw(from_mut(&mut schema).cast());
        ffi60::from_ffi(array, &schema)
    }
    .map_err(invalid)?;
    Ok(arrow_array_60::make_array(data))
}

pub(super) fn from_vortex(array: &arrow_array_60::ArrayRef) -> Result<arrow_array::ArrayRef> {
    let (mut array, mut schema) = ffi60::to_ffi(&array.to_data()).map_err(invalid)?;
    // SAFETY: as above, transfer the matching pair through the C ABI in reverse.
    let data = unsafe {
        let array = ffi::FFI_ArrowArray::from_raw(from_mut(&mut array).cast());
        let schema = ffi::FFI_ArrowSchema::from_raw(from_mut(&mut schema).cast());
        ffi::from_ffi(array, &schema)
    }
    .map_err(invalid)?;
    Ok(arrow_array::make_array(data))
}
