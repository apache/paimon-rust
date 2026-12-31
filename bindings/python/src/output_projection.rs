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
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::error::ArrowError;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString, PyTuple};
use std::sync::Arc;

/// A list preserves column order and repetitions. A dict names each output.
pub(crate) fn projection_columns(
    columns: &Bound<'_, PyAny>,
) -> PyResult<Vec<(String, Vec<String>)>> {
    if let Ok(names) = columns.cast::<PyList>() {
        return names
            .iter()
            .map(|name| {
                if name.is_instance_of::<PyTuple>() {
                    let (alias, path): (String, Vec<String>) = name.extract()?;
                    if path.is_empty() {
                        return Err(PyValueError::new_err("Expected a non-empty column path"));
                    }
                    return Ok((alias, path));
                }
                let name = name.extract::<String>()?;
                Ok((name.clone(), vec![name]))
            })
            .collect();
    }
    columns
        .cast::<PyDict>()?
        .iter()
        .map(|(alias, path)| {
            let path = if path.is_instance_of::<PyString>() {
                vec![path.extract()?]
            } else {
                path.cast::<PyTuple>()?.extract::<Vec<String>>()?
            };
            if path.is_empty() {
                return Err(PyValueError::new_err("Expected a non-empty column path"));
            }
            Ok((alias.extract()?, path))
        })
        .collect()
}

/// Derive fields from the authorized input, including nullability introduced
/// by a parent ROW or a missing MAP key. Renaming retains the leaf metadata.
pub(crate) fn project_schema(
    schema: &Schema,
    columns: &[(String, Vec<String>)],
) -> Result<SchemaRef, ArrowError> {
    let mut fields = Vec::with_capacity(columns.len());
    for (alias, path) in columns {
        let mut field = schema.field_with_name(&path[0])?;
        let mut nullable = field.is_nullable();
        for name in &path[1..] {
            field = match field.data_type() {
                DataType::Struct(children) => children
                    .find(name)
                    .map(|(_, f)| f.as_ref())
                    .ok_or_else(|| ArrowError::SchemaError(format!("Unknown ROW field {name}")))?,
                DataType::Map(entries, _) => {
                    let DataType::Struct(pair) = entries.data_type() else {
                        return Err(ArrowError::SchemaError("Expected MAP entries".into()));
                    };
                    nullable = true;
                    pair[1].as_ref()
                }
                ty => {
                    return Err(ArrowError::SchemaError(format!(
                        "Cannot select {name} from {ty}"
                    )))
                }
            };
            nullable |= field.is_nullable();
        }
        fields.push(field.clone().with_name(alias).with_nullable(nullable));
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

pub(crate) fn project_batch(
    batch: &RecordBatch,
    columns: &[(String, Vec<String>)],
    schema: &SchemaRef,
) -> Result<RecordBatch, ArrowError> {
    let mut arrays = Vec::with_capacity(columns.len());
    for (_, path) in columns {
        let mut array = batch
            .column_by_name(&path[0])
            .ok_or_else(|| ArrowError::SchemaError(format!("Unknown column {}", path[0])))?
            .clone();
        for name in &path[1..] {
            array = child(&array, name)?;
        }
        arrays.push(array);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema.clone(), arrays, &options)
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
