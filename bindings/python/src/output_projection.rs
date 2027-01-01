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
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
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

pub(crate) struct OutputProjection {
    pub(crate) schema: SchemaRef,
    paths: Vec<(usize, Vec<Step>)>,
}

enum Step {
    Field(usize),
    MapKey(String),
}

fn resolve<'a>(fields: &'a [FieldRef], name: &str) -> Result<(usize, &'a Field), ArrowError> {
    let mut matches = fields.iter().enumerate().filter(|(_, f)| f.name() == name);
    let (index, field) = matches
        .next()
        .ok_or_else(|| ArrowError::SchemaError(format!("Unknown column {name}")))?;
    if matches.next().is_some() {
        return Err(ArrowError::SchemaError(format!("Ambiguous column {name}")));
    }
    Ok((index, field))
}

impl OutputProjection {
    /// Resolve names once against the authorized schema, even for empty streams.
    pub(crate) fn new(
        schema: &Schema,
        columns: Vec<(String, Vec<String>)>,
        row_kind_name: Option<&str>,
    ) -> Result<Self, ArrowError> {
        // A data field can also be named rowkind. Keep the leading transport
        // field outside the namespace used to resolve the projection.
        let offset = usize::from(row_kind_name.is_some());
        let mut fields = Vec::with_capacity(columns.len() + offset);
        let mut paths = Vec::with_capacity(columns.len() + offset);
        if let Some(name) = row_kind_name {
            fields.push(schema.field(0).clone().with_name(name));
            paths.push((0, Vec::new()));
        }
        for (alias, path) in columns {
            let mut names = path.into_iter();
            let first = names
                .next()
                .ok_or_else(|| ArrowError::SchemaError("Empty column path".into()))?;
            let (index, mut field) = resolve(&schema.fields()[offset..], &first)?;
            let mut nullable = field.is_nullable();
            let mut steps = Vec::with_capacity(names.len());
            for name in names {
                field = match field.data_type() {
                    DataType::Struct(children) => {
                        let (child, field) = resolve(children, &name)?;
                        steps.push(Step::Field(child));
                        field
                    }
                    DataType::Map(entries, _) => {
                        let DataType::Struct(pair) = entries.data_type() else {
                            return Err(ArrowError::SchemaError("Expected MAP entries".into()));
                        };
                        steps.push(Step::MapKey(name));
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
            paths.push((index + offset, steps));
        }
        Ok(Self {
            schema: Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            paths,
        })
    }

    pub(crate) fn project(&self, batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
        let mut arrays = Vec::with_capacity(self.paths.len());
        for (index, steps) in &self.paths {
            let mut array = batch.column(*index).clone();
            for step in steps {
                array = match step {
                    Step::Field(index) => {
                        let rows = array
                            .as_any()
                            .downcast_ref::<StructArray>()
                            .ok_or_else(|| ArrowError::SchemaError("Expected ROW column".into()))?;
                        let child = rows.column(*index);
                        if rows.null_count() == 0 {
                            child.clone()
                        } else {
                            nullif(child, &is_null(rows)?)?
                        }
                    }
                    Step::MapKey(key) => map_value(&array, key)?,
                };
            }
            arrays.push(array);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(self.schema.clone(), arrays, &options)
    }
}

fn map_value(parent: &ArrayRef, name: &str) -> Result<ArrayRef, ArrowError> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_ambiguous_nested_fields_before_reading() {
        let children = vec![
            Field::new("value", DataType::Int32, true),
            Field::new("value", DataType::Utf8, true),
        ];
        let schema = Schema::new(vec![Field::new(
            "record",
            DataType::Struct(children.into()),
            true,
        )]);
        let columns = vec![("alias".into(), vec!["record".into(), "value".into()])];
        let result = OutputProjection::new(&schema, columns, None);
        assert!(
            matches!(result, Err(ArrowError::SchemaError(message)) if message.contains("Ambiguous column value"))
        );
    }
}
