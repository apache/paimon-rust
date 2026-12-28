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

use arrow::array::{
    Array, ArrayRef, MapArray, RecordBatch, RecordBatchOptions, StringArray, StructArray,
    UInt32Array,
};
use arrow::compute::{is_null, nullif, take};
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;

/// Project the authorized stream while preserving aliases and Arrow metadata.
pub(crate) fn project_batch(
    batch: &RecordBatch,
    paths: &[Vec<String>],
    schema: &SchemaRef,
) -> Result<RecordBatch, ArrowError> {
    let mut columns = Vec::with_capacity(paths.len());
    for path in paths {
        let mut array = batch
            .column_by_name(&path[0])
            .ok_or_else(|| ArrowError::SchemaError(format!("Unknown column {}", path[0])))?
            .clone();
        for name in &path[1..] {
            array = child(&array, name)?;
        }
        columns.push(array);
    }
    // List child names (e.g. element vs item) are not part of the
    // projected value type. The output schema owns their spelling.
    let options = RecordBatchOptions::new()
        .with_match_field_names(false)
        .with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema.clone(), columns, &options)
}

fn child(parent: &ArrayRef, name: &str) -> Result<ArrayRef, ArrowError> {
    if let Some(rows) = parent.as_any().downcast_ref::<StructArray>() {
        let field = rows
            .column_by_name(name)
            .ok_or_else(|| ArrowError::SchemaError(format!("Unknown ROW field {name}")))?;
        return if rows.null_count() == 0 {
            Ok(field.clone())
        } else {
            nullif(field, &is_null(rows)?)
        };
    }
    if let Some(map) = parent.as_any().downcast_ref::<MapArray>() {
        let keys = map
            .keys()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| ArrowError::SchemaError("Expected string MAP keys".into()))?;
        // A missing key or a null parent yields NULL. Use the first matching
        // entry and retain the original offsets for sliced arrays.
        let offsets = map.value_offsets();
        let indices = UInt32Array::from_iter((0..map.len()).map(|i| {
            if map.is_null(i) {
                return None;
            }
            (offsets[i]..offsets[i + 1])
                .find(|&j| keys.value(j as usize) == name)
                .map(|j| j as u32)
        }));
        return take(map.values(), &indices, None);
    }
    Err(ArrowError::SchemaError(format!(
        "Cannot select {name} from {}",
        parent.data_type()
    )))
}
