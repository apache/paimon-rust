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

use arrow::array::{Array, ArrayRef, Int64Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::pyarrow::ToPyArrow;
use arrow::record_batch::RecordBatch;
use paimon::spec::{BlobDescriptor, DataType as PaimonType, TableSchema, ROW_ID_FIELD_NAME};
use pyo3::exceptions::{PyNotImplementedError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{
    PyByteArray, PyBytes, PyDict, PyFrozenSet, PyInt, PyList, PyMemoryView, PyString, PyTuple,
};
use std::collections::HashSet;
use std::sync::Arc;

use crate::error::to_py_err;

// A row constructor may silently narrow a key before the matcher sees it.
// Compare temporal precision directly so that timezone folds retain their instant.
fn exact_key(
    value: &Bound<'_, PyAny>,
    array: &Bound<'_, PyAny>,
    index: usize,
    ty: &DataType,
) -> PyResult<bool> {
    if value.is_none() || (ty.is_integer() && value.is_instance_of::<PyInt>()) {
        return Ok(true);
    }
    let (unit, zoned) = match ty {
        DataType::Timestamp(unit, zone) => (unit, zone.is_some()),
        DataType::Time32(unit) | DataType::Time64(unit) => (unit, false),
        _ => return value.eq(array.get_item(index)?.call_method0("as_py")?),
    };
    let name = if matches!(ty, DataType::Timestamp(..)) {
        "datetime"
    } else {
        "time"
    };
    if !value.is_instance(&value.py().import("datetime")?.getattr(name)?)? {
        return Ok(false);
    }
    let offset = value.call_method0("utcoffset")?;
    if offset.is_none() == zoned {
        return Ok(false);
    }
    let mut nanos = value.getattr("microsecond")?.extract::<i64>()? * 1000;
    if value.hasattr("nanosecond")? {
        nanos += value.getattr("nanosecond")?.extract::<i64>()?;
    }
    if zoned {
        nanos -= offset.getattr("microseconds")?.extract::<i64>()? * 1000;
    }
    Ok(nanos
        % match unit {
            TimeUnit::Second => 1_000_000_000,
            TimeUnit::Millisecond => 1_000_000,
            TimeUnit::Microsecond => 1000,
            TimeUnit::Nanosecond => return Ok(true),
        }
        == 0)
}

// Arrow MAP forbids null keys. Carry BLOB maps as key/value pairs and keep
// the source decimal scale intact until core serializes the selected keys.
fn blob_map_column(
    values: &[Bound<'_, PyAny>],
    fields: &arrow::datatypes::Fields,
) -> PyResult<ArrayRef> {
    let py = values[0].py();
    let mut key = fields[0].as_ref().clone().with_nullable(true);
    let decimal = key.data_type().is_decimal();
    if decimal {
        key = key.with_data_type(DataType::Utf8);
    }
    let pairs = DataType::Struct(vec![Arc::new(key), fields[1].clone()].into());
    let lists = PyList::empty(py);
    for value in values {
        if value.is_none() {
            lists.append(py.None())?;
            continue;
        }
        let items = match value.cast::<PyDict>() {
            Ok(map) => map.items().into_any(),
            Err(_) => value.clone(),
        };
        if !decimal {
            lists.append(items)?;
            continue;
        }
        let entries = PyList::empty(py);
        for item in items.try_iter()? {
            let (key, payload) = item?.extract::<(Bound<'_, PyAny>, Bound<'_, PyAny>)>()?;
            let text = if key.is_none() {
                None
            } else {
                Some(key.call_method1("__format__", ("f",))?)
            };
            entries.append((text, payload))?;
        }
        lists.append(entries)?;
    }
    let ty = DataType::new_list(pairs, true).to_pyarrow(py)?;
    let array = py.import("pyarrow")?.call_method1("array", (lists, ty))?;
    crate::arrow_input::array_from_pyarrow(&array)
}

pub(crate) fn column(
    rows: &[Bound<'_, PyDict>],
    name: &str,
    ty: &DataType,
    key: bool,
) -> PyResult<ArrayRef> {
    let py = rows[0].py();
    let arrow = py.import("pyarrow")?;
    let values = rows
        .iter()
        .map(|row| {
            row.get_item(name)?.ok_or_else(|| {
                PyValueError::new_err(format!("Missing required row field '{name}'"))
            })
        })
        .collect::<PyResult<Vec<_>>>()?;
    if let DataType::Map(entry, _) = ty {
        if let DataType::Struct(fields) = entry.data_type() {
            if !key && fields[1].data_type() == &DataType::LargeBinary {
                return blob_map_column(&values, fields);
            }
        }
    }
    let unsafe_key = || {
        PyNotImplementedError::new_err(format!(
            "Cannot encode upsert key '{name}' without changing its value"
        ))
    };
    let input = arrow
        .call_method1("array", (&values, ty.to_pyarrow(py)?))
        .map_err(|e| {
            if key
                && (e.is_instance_of::<PyValueError>(py)
                    || e.is_instance_of::<pyo3::exceptions::PyTypeError>(py)
                    || e.is_instance_of::<pyo3::exceptions::PyOverflowError>(py))
            {
                unsafe_key()
            } else {
                e
            }
        })?;
    if key {
        for (index, value) in values.iter().enumerate() {
            if !exact_key(value, &input, index, ty)? {
                return Err(unsafe_key());
            }
        }
    }
    crate::arrow_input::array_from_pyarrow(&input)
}

// Internal rows expose positional access. A projected row can supply fields
// in a different order, so only read the requested names at their own positions.
pub(crate) fn selected_row<'py>(
    row: Bound<'py, PyAny>,
    schema: &TableSchema,
    names: Option<&HashSet<&str>>,
) -> PyResult<Bound<'py, PyDict>> {
    // A cursor may reuse its dictionary or positional row on the next iteration.
    let values = PyDict::new(row.py());
    if let Ok(dict) = row.cast::<PyDict>() {
        let Some(names) = names else {
            return dict.copy();
        };
        for &name in names {
            if let Some(value) = dict.get_item(name)? {
                values.set_item(name, value)?;
            }
        }
        return Ok(values);
    }
    let read = |i: usize, name: &str| -> PyResult<()> {
        if names.is_none_or(|names| names.contains(name)) {
            if values.contains(name)? {
                return Err(PyValueError::new_err(format!(
                    "duplicate row field: {name}"
                )));
            }
            values.set_item(name, row.call_method1("get_field", (i,))?)?;
        }
        Ok(())
    };
    if let Some(fields) = row.getattr_opt("fields")?.filter(|f| !f.is_none()) {
        for (i, field) in fields.try_iter()?.enumerate() {
            read(i, &field?.getattr("name")?.extract::<String>()?)?;
        }
    } else {
        if row.len()? != schema.fields().len() {
            return Err(PyValueError::new_err(
                "Rows without field metadata must have the same arity as the table schema",
            ));
        }
        for (i, field) in schema.fields().iter().enumerate() {
            read(i, field.name())?;
        }
    }
    Ok(values)
}

/// Python objects stay live until core selects and consumes their payloads.
/// The caller supplies private dictionaries, never a user's mutable input.
pub(crate) type BlobObjects = Vec<(String, Py<PyAny>)>;

fn blob_value<'py>(
    value: Bound<'py, PyAny>,
    ty: &PaimonType,
    objects: &mut BlobObjects,
) -> PyResult<Bound<'py, PyAny>> {
    let py = value.py();
    let value = if value.hasattr("as_py")? {
        value.call_method0("as_py")?
    } else {
        value
    };
    if value.is_none() || value.is_instance_of::<PyBytes>() {
        return Ok(value);
    }
    let scalar = value.is_instance_of::<PyString>() || value.is_instance_of::<PyByteArray>();
    match ty {
        PaimonType::Array(array) => {
            if scalar {
                return Err(PyValueError::new_err(
                    "ARRAY<BLOB> field value must be a list or tuple.",
                ));
            }
            let result = PyList::empty(py);
            for item in value.try_iter()? {
                result.append(blob_value(item?, array.element_type(), objects)?)?;
            }
            Ok(result.into_any())
        }
        PaimonType::Map(map) => {
            if scalar || !value.hasattr("__iter__")? {
                return Err(PyValueError::new_err(
                    "MAP<X, BLOB> field value must be a mapping or key/value pairs",
                ));
            }
            let entries = if value.hasattr("items")? {
                value.call_method0("items")?
            } else {
                value
            };
            let result = PyList::empty(py);
            for item in entries.try_iter()? {
                let item = item?;
                if !(item.is_instance_of::<PyList>() || item.is_instance_of::<PyTuple>())
                    || item.len()? != 2
                {
                    return Err(PyValueError::new_err(
                        "MAP<X, BLOB> entries must be key/value pairs",
                    ));
                }
                result.append((
                    item.get_item(0)?,
                    blob_value(item.get_item(1)?, map.value_type(), objects)?,
                ))?;
            }
            Ok(result.into_any())
        }
        _ if value.hasattr("new_input_stream")? => {
            if value
                .getattr_opt("PLACE_HOLDER")?
                .is_some_and(|marker| value.is(&marker))
            {
                return Err(PyValueError::new_err(
                    "Blob placeholders are reserved for unchanged rows.",
                ));
            }
            // The optional source is literal bytes or a portable descriptor.
            // Even descriptor-shaped literal bytes must be copied as payload.
            if let Some(source) = value.getattr_opt("blob_source")?.filter(|s| !s.is_none()) {
                if let Ok(bytes) = source.cast::<PyBytes>() {
                    if !crate::blob::is_serialized_descriptor(bytes.as_bytes()) {
                        return Ok(source);
                    }
                } else {
                    let descriptor = BlobDescriptor::new(
                        source.getattr("uri")?.extract()?,
                        source.getattr("offset")?.extract()?,
                        source.getattr("length")?.extract()?,
                    );
                    return Ok(PyBytes::new(py, &descriptor.serialize()).into_any());
                }
            }
            let uri = format!("pypaimon-blob-row://{}", uuid::Uuid::new_v4());
            let bytes = BlobDescriptor::new(uri.clone(), 0, -1).serialize();
            objects.push((uri, value.unbind()));
            Ok(PyBytes::new(py, &bytes).into_any())
        }
        _ => Ok(value),
    }
}

pub(crate) fn encode_blobs(
    schema: &TableSchema,
    rows: &[Bound<'_, PyDict>],
    keys: &[String],
    objects: &mut BlobObjects,
) -> PyResult<()> {
    for field in schema.fields() {
        let name = field.name();
        if !field.data_type().is_blob_file_field() || keys.iter().any(|key| key == name) {
            continue;
        }
        let descriptor = schema
            .core_options()
            .blob_descriptor_fields()
            .contains(name);
        let view = schema.core_options().blob_view_fields().contains(name);
        for row in rows {
            let Some(value) = row.get_item(name)? else {
                continue;
            };
            if value.is_none()
                || value.is_instance_of::<PyBytes>()
                || value.hasattr("__arrow_array__")?
            {
                continue;
            }
            let encoded = if descriptor && value.hasattr("to_descriptor")? {
                value
                    .call_method0("to_descriptor")
                    .and_then(|d| d.call_method0("serialize"))
                    .map_err(|err| {
                        let error = PyValueError::new_err(concat!(
                            "blob-descriptor-field row values must be serialized ",
                            "BlobDescriptor bytes or a Blob with a descriptor."
                        ));
                        error.set_cause(value.py(), Some(err));
                        error
                    })?
            } else if view && value.hasattr("view_struct")? {
                value.getattr("view_struct")?.call_method0("serialize")?
            } else if descriptor || view {
                // Inline fields cannot contain temporary stream references.
                continue;
            } else {
                blob_value(value, field.data_type(), objects)?
            };
            row.set_item(name, encoded)?;
        }
    }
    Ok(())
}

/// Encode each selected value once. Only repeat Arrow values for rows with
/// multiple targets. Core orders the matches within each file group.
pub(crate) fn update_batch(
    schema: &TableSchema,
    rows: &Bound<'_, PyAny>,
    row_ids_by_row: Vec<Vec<i64>>,
    names: &[String],
    objects: &mut BlobObjects,
) -> PyResult<Option<RecordBatch>> {
    if names.is_empty() {
        return Err(PyValueError::new_err("column_names cannot be empty"));
    }
    let length_error =
        || PyValueError::new_err("rows and row_ids_by_row must have the same length");
    let requested = names.iter().map(String::as_str).collect::<HashSet<_>>();
    let mut selected = Vec::with_capacity(row_ids_by_row.len());
    let mut ids = Vec::with_capacity(row_ids_by_row.len());
    let mut indices = row_ids_by_row
        .iter()
        .any(|group| group.len() > 1)
        .then(Vec::new);
    let mut rows = rows.try_iter()?;
    for targets in row_ids_by_row {
        let row = rows.next().transpose()?.ok_or_else(length_error)?;
        if targets.is_empty() {
            continue;
        }
        if let Some(indices) = &mut indices {
            indices.extend(std::iter::repeat_n(selected.len() as u64, targets.len()));
        }
        ids.extend(targets);
        selected.push(selected_row(row, schema, Some(&requested))?);
    }
    if rows.next().transpose()?.is_some() {
        return Err(length_error());
    }
    if selected.is_empty() {
        return Ok(None);
    }
    encode_blobs(schema, &selected, &[], objects)?;
    let indices = indices.map(UInt64Array::from);
    let mut fields = vec![Field::new(ROW_ID_FIELD_NAME, DataType::Int64, false)];
    let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(ids))];
    let mut seen = HashSet::new();
    for name in names {
        if !seen.insert(name) {
            continue;
        }
        let field = schema
            .fields()
            .iter()
            .find(|f| f.name() == name)
            .ok_or_else(|| {
                PyValueError::new_err(format!("Column {name} not found in table schema"))
            })?;
        let ty = paimon::arrow::paimon_type_to_arrow(field.data_type()).map_err(to_py_err)?;
        let mut values = column(&selected, name, &ty, false)?;
        if let Some(indices) = &indices {
            values = arrow::compute::take(values.as_ref(), indices, None)
                .map_err(|err| PyValueError::new_err(err.to_string()))?;
        }
        fields.push(Field::new(name, values.data_type().clone(), true));
        columns.push(values);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map(Some)
        .map_err(|err| PyValueError::new_err(err.to_string()))
}

/// Reuse the target fields and validate key columns separately from payloads.
pub(crate) struct UpsertRows<'a> {
    schema: &'a TableSchema,
    keys: &'a [String],
    fields: Vec<Field>,
    key_schema: Arc<Schema>,
}

impl<'a> UpsertRows<'a> {
    pub(crate) fn new(schema: &'a TableSchema, keys: &'a [String]) -> PyResult<Self> {
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                paimon::arrow::paimon_type_to_arrow_field(field.name(), field.data_type())
                    .map_err(to_py_err)
            })
            .collect::<PyResult<Vec<_>>>()?;
        let key_schema = Schema::new(
            fields
                .iter()
                .filter(|field| {
                    keys.contains(field.name()) || schema.partition_keys().contains(field.name())
                })
                .cloned()
                .collect::<Vec<_>>(),
        );
        Ok(Self {
            schema,
            keys,
            fields,
            key_schema: Arc::new(key_schema),
        })
    }

    pub(crate) fn key_columns(&self, rows: &[Bound<'_, PyDict>]) -> PyResult<RecordBatch> {
        // Validate names even on rows that key compaction will discard.
        let names = PyFrozenSet::new(rows[0].py(), self.fields.iter().map(|f| f.name().as_str()))?;
        for row in rows {
            if !row.call_method0("keys")?.le(&names)? {
                return Err(PyValueError::new_err(
                    "upsert row fields must be in the table schema",
                ));
            }
        }
        let columns = self
            .key_schema
            .fields()
            .iter()
            .map(|field| column(rows, field.name(), field.data_type(), true))
            .collect::<PyResult<Vec<_>>>()?;
        RecordBatch::try_new(self.key_schema.clone(), columns)
            .map_err(|err| PyValueError::new_err(err.to_string()))
    }

    /// Freeze built-in BLOB containers before advancing a reusable cursor.
    /// MAP may be a sequence of pairs, so at most two container levels are
    /// needed. Never advance an iterator or open a stream until selection.
    pub(crate) fn snapshot_payloads(&self, row: &Bound<'_, PyDict>) -> PyResult<()> {
        fn snapshot(value: Bound<'_, PyAny>, depth: usize) -> PyResult<Bound<'_, PyAny>> {
            let py = value.py();
            if let Ok(bytes) = value.cast::<PyByteArray>() {
                return Ok(PyBytes::new(py, &bytes.to_vec()).into_any());
            }
            if value.is_instance_of::<PyMemoryView>() {
                return value.call_method0("tobytes");
            }
            if depth > 0 {
                if let Ok(map) = value.cast::<PyDict>() {
                    let copy = PyDict::new(py);
                    for (key, item) in map.iter() {
                        copy.set_item(key, snapshot(item, depth - 1)?)?;
                    }
                    return Ok(copy.into_any());
                }
                if value.is_instance_of::<PyList>() || value.is_instance_of::<PyTuple>() {
                    let items = value
                        .try_iter()?
                        .map(|item| snapshot(item?, depth - 1))
                        .collect::<PyResult<Vec<_>>>()?;
                    return if value.is_instance_of::<PyTuple>() {
                        Ok(PyTuple::new(py, items)?.into_any())
                    } else {
                        Ok(PyList::new(py, items)?.into_any())
                    };
                }
            }
            Ok(value)
        }

        for field in self.schema.fields() {
            let name = field.name();
            let Some(value) = row.get_item(name)? else {
                continue;
            };
            // Only BLOB buffers are raw bytes. Other Arrow fields can use a
            // typed memoryview as a sequence, e.g. ARRAY<INT>.
            if field.data_type().is_blob_file_field() {
                let frozen = snapshot(value.clone(), 2)?;
                if !frozen.is(&value) {
                    row.set_item(name, frozen)?;
                }
            } else if let Ok(map) = value.cast_exact::<PyDict>() {
                row.set_item(name, map.copy()?)?;
            } else if let Ok(list) = value.cast_exact::<PyList>() {
                row.set_item(name, list.get_slice(0, list.len()))?;
            } else if let Ok(bytes) = value.cast_exact::<PyByteArray>() {
                row.set_item(name, PyBytes::new(row.py(), &bytes.to_vec()))?;
            }
        }
        Ok(())
    }

    /// Keep missing fields absent until last-write-wins selects a row.
    pub(crate) fn batches(
        &self,
        rows: &[Bound<'_, PyDict>],
        encoded: RecordBatch,
        objects: &mut BlobObjects,
    ) -> PyResult<Vec<RecordBatch>> {
        encode_blobs(self.schema, rows, self.keys, objects)?;
        let mut batches = Vec::new();
        let mut start = 0;
        while start < rows.len() {
            let shape = rows[start].keys();
            let mut end = start + 1;
            while end < rows.len() && rows[end].len() == shape.len() {
                if !rows[end]
                    .call_method0("keys")?
                    .eq(rows[start].call_method0("keys")?)?
                {
                    break;
                }
                end += 1;
            }
            let mut selected = Vec::with_capacity(shape.len());
            let mut columns = Vec::with_capacity(shape.len());
            for field in &self.fields {
                let name = field.name();
                if !rows[start].contains(name)? {
                    continue;
                }
                let array = match encoded.column_by_name(name) {
                    Some(key) => key.slice(start, end - start),
                    None => column(&rows[start..end], name, field.data_type(), false)?,
                };
                selected.push(
                    field
                        .clone()
                        .with_data_type(array.data_type().clone())
                        .with_nullable(true),
                );
                columns.push(array);
            }
            batches.push(
                RecordBatch::try_new(Arc::new(Schema::new(selected)), columns)
                    .map_err(|err| PyValueError::new_err(err.to_string()))?,
            );
            start = end;
        }
        Ok(batches)
    }
}
