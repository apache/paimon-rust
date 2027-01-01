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

//! Dictionary-encoded BLOB locations for Arrow consumers and positional reads.

use super::*;
use crate::blob::is_serialized_descriptor;
use arrow::array::{
    ArrayRef, AsArray, Int64Array, LargeBinaryArray, StringDictionaryBuilder, StructArray,
};
use arrow::datatypes::{Field, Int32Type};
use paimon::spec::{BigIntType, BlobDescriptor, ROW_ID_FIELD_ID, ROW_ID_FIELD_NAME};
use paimon::table::RowIdReadIndex;
use pyo3::exceptions::PyMemoryError;

pub(crate) fn binary_values(
    column: &ArrayRef,
) -> PyResult<Box<dyn Iterator<Item = Option<&[u8]>> + '_>> {
    if let Some(array) = column.as_binary_opt::<i32>() {
        Ok(Box::new(array.iter()))
    } else if let Some(array) = column.as_binary_opt::<i64>() {
        Ok(Box::new(array.iter()))
    } else {
        Err(PyTypeError::new_err(
            "Expected a binary or large_binary array",
        ))
    }
}

/// Stop at the first serialized BLOB or video-frame header without opening the file.
#[pyfunction]
pub(crate) fn contains_blob_descriptor(
    py: Python<'_>,
    column: &Bound<'_, PyAny>,
) -> PyResult<bool> {
    if let Ok(value) = column.cast::<PyBytes>() {
        return Ok(is_serialized_descriptor(value.as_bytes()));
    }
    let column = crate::arrow_input::array_from_pyarrow(column)?;
    py.detach(|| {
        Ok(binary_values(&column)?
            .flatten()
            .any(is_serialized_descriptor))
    })
}

/// Decode every non-null descriptor, including legacy values without a magic header.
#[pyfunction]
pub(crate) fn deserialize_blob_descriptors(
    py: Python<'_>,
    column: &Bound<'_, PyAny>,
) -> PyResult<Py<PyAny>> {
    locations(py, column, |_| true)
}

/// Extract only tagged BLOB and video-frame ranges from a mixed column.
#[pyfunction]
pub(crate) fn blob_locations(py: Python<'_>, column: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
    locations(py, column, is_serialized_descriptor)
}

fn locations(
    py: Python<'_>,
    column: &Bound<'_, PyAny>,
    is_descriptor: fn(&[u8]) -> bool,
) -> PyResult<Py<PyAny>> {
    let column = crate::arrow_input::array_from_pyarrow(column)?;
    let locations = py.detach(|| -> PyResult<_> {
        let mut locations = Locations::default();
        for value in binary_values(&column)? {
            locations.push(
                value
                    .filter(|raw| is_descriptor(raw))
                    .map(BlobDescriptor::deserialize_payload)
                    .transpose()
                    .map_err(to_py_err)?,
            )?;
        }
        Ok(locations.finish())
    })?;
    Ok(locations.to_data().to_pyarrow(py)?.unbind())
}

fn unsupported() -> PyErr {
    PyValueError::new_err(
        "Expected an unrestricted row-tracked Data Evolution read with one managed BLOB",
    )
}

fn over_budget() -> PyErr {
    PyMemoryError::new_err("Projected metadata exceeds descriptor_cache_max_bytes")
}

pub(super) fn preload(
    py: Python<'_>,
    read: &PyTableRead,
    index: &RowIdReadIndex,
    max_bytes: usize,
) -> PyResult<Py<PyAny>> {
    let options = read.config.table.schema().core_options();
    if read.config.filter.is_some()
        || read.config.limit.is_some()
        || read.include_row_kind
        || read.config.update_read
        || !options.data_evolution_enabled()
        || !options.row_tracking_enabled()
        || options.query_auth_enabled()
        || options.blob_as_descriptor()
        || index.splits().iter().any(|s| {
            s.is_streaming()
                || s.row_ranges().is_some()
                || s.has_query_auth_rules()
                || s.data_deletion_files()
                    .is_some_and(|files| files.iter().any(Option::is_some))
                || s.data_files()
                    .iter()
                    .any(|file| file.external_path.is_some())
        })
    {
        return Err(unsupported());
    }
    let count = index.position_count().ok_or_else(unsupported)?;
    let table = read.config.table.copy_with_options(HashMap::from([(
        "blob-as-descriptor".into(),
        "true".into(),
    )]));
    let mut builder = read.builder(&table)?;
    let mut fields = builder.new_read().map_err(to_py_err)?.read_type().to_vec();
    let names: std::collections::HashSet<_> = fields.iter().map(|f| f.name()).collect();
    let mut blobs = fields
        .iter()
        .enumerate()
        .filter(|(_, f)| f.data_type().is_blob_type());
    let (blob, field) = blobs.next().ok_or_else(unsupported)?;
    if blobs.next().is_some()
        || names.len() != fields.len()
        || options.blob_descriptor_fields().contains(field.name())
        || options.blob_view_fields().contains(field.name())
        || options.video_frame_fields().contains(field.name())
        || fields.iter().any(|f| {
            matches!(
                f.data_type(),
                DataType::Array(_)
                    | DataType::Map(_)
                    | DataType::Multiset(_)
                    | DataType::Row(_)
                    | DataType::Vector(_)
            )
        })
    {
        return Err(unsupported());
    }
    let blob_name = field.name().to_owned();
    let projected: Vec<_> = (0..fields.len()).filter(|i| *i != blob).collect();
    let row_id = fields
        .iter()
        .position(|f| f.id() == ROW_ID_FIELD_ID)
        .unwrap_or_else(|| {
            fields.push(DataField::new(
                ROW_ID_FIELD_ID,
                ROW_ID_FIELD_NAME.to_owned(),
                DataType::BigInt(BigIntType::new()),
            ));
            fields.len() - 1
        });
    let read = builder
        .with_read_type(fields.clone())
        .new_read()
        .map_err(to_py_err)?
        .with_ordered(true);
    let mut stream = py
        .detach(|| {
            let splits = runtime().block_on(read.authorize_splits(index.splits()))?;
            read.to_arrow(&splits)
        })
        .map_err(to_py_err)?;
    let mut scalars = Vec::new();
    let mut locations = Locations::default();
    let mut bytes = 0;
    while let Some(batch) = py
        .detach(|| runtime().block_on(stream.try_next()))
        .map_err(to_py_err)?
    {
        // Keep scalar chunks as-is so the byte limit matches Table.nbytes,
        // including padding in bit-packed columns from separate batches.
        if !projected.is_empty() {
            let piece = batch
                .project(&projected)
                .map_err(|e| PyValueError::new_err(e.to_string()))?
                .to_pyarrow(py)?;
            bytes += piece.getattr("nbytes")?.extract::<usize>()?;
            scalars.push(piece);
        }
        py.detach(|| {
            locations.append(index, &batch, row_id, blob, max_bytes.saturating_sub(bytes))
        })?;
    }
    if locations.offsets.len() as u64 != count {
        return Err(PyRuntimeError::new_err(
            "Descriptor count differs from index length",
        ));
    }
    let table = py.import("pyarrow")?.getattr("Table")?;
    let locations = locations.finish().to_data().to_pyarrow(py)?;
    let out = if projected.is_empty() {
        table.call_method1("from_arrays", (vec![locations], vec![blob_name]))?
    } else {
        if scalars.is_empty() {
            let schema = paimon::arrow::build_target_arrow_schema(&fields).map_err(to_py_err)?;
            let empty = RecordBatch::new_empty(schema)
                .project(&projected)
                .map_err(|e| PyValueError::new_err(e.to_string()))?;
            scalars.push(empty.to_pyarrow(py)?);
        }
        table
            .call_method1("from_batches", (scalars,))?
            .call_method1("add_column", (blob, blob_name, locations))?
    };
    if out.getattr("nbytes")?.extract::<usize>()? > max_bytes {
        return Err(over_budget());
    }
    Ok(out.unbind())
}

#[derive(Default)]
struct Locations {
    files: StringDictionaryBuilder<Int32Type>,
    paths: i32,
    path_bytes: usize,
    offsets: Vec<i64>,
    lengths: Vec<i64>,
}

impl Locations {
    fn append(
        &mut self,
        index: &RowIdReadIndex,
        batch: &RecordBatch,
        row_id: usize,
        blob: usize,
        budget: usize,
    ) -> PyResult<()> {
        let ids = batch
            .column(row_id)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(unsupported)?;
        let raw = batch
            .column(blob)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .ok_or_else(unsupported)?;
        for (id, value) in ids.iter().zip(raw) {
            let position = self.offsets.len();
            if id.is_none() || index.row_id_at(position as u64) != id {
                return Err(PyRuntimeError::new_err(
                    "Descriptor order differs from index positions",
                ));
            }
            self.push(
                value
                    .map(BlobDescriptor::deserialize)
                    .transpose()
                    .map_err(to_py_err)?,
            )?;
            // Charge a dictionary key, offset and length per row. The final
            // Arrow byte count also includes any validity buffers.
            const LOCATION_BYTES: usize = size_of::<i32>() + 2 * size_of::<i64>();
            if self.path_bytes + self.offsets.len() * LOCATION_BYTES > budget {
                return Err(over_budget());
            }
        }
        Ok(())
    }

    fn push(&mut self, descriptor: Option<BlobDescriptor>) -> PyResult<()> {
        let (offset, length) = if let Some(desc) = descriptor {
            let key = self
                .files
                .append(desc.uri())
                .map_err(|e| PyValueError::new_err(e.to_string()))?;
            if key == self.paths {
                self.paths += 1;
                self.path_bytes += desc.uri().len() + size_of::<i32>();
            }
            (desc.offset(), desc.length())
        } else {
            self.files.append_null();
            (0, 0)
        };
        self.offsets.push(offset);
        self.lengths.push(length);
        Ok(())
    }

    fn finish(mut self) -> ArrayRef {
        let files = self.files.finish();
        let nulls = files.nulls().cloned();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("file", Arc::new(files)),
            ("offset", Arc::new(Int64Array::from(self.offsets))),
            ("length", Arc::new(Int64Array::from(self.lengths))),
        ];
        let fields = columns
            .iter()
            .map(|(name, col)| Field::new(*name, col.data_type().clone(), false))
            .collect::<Vec<_>>();
        Arc::new(StructArray::new(
            fields.into(),
            columns.into_iter().map(|(_, a)| a).collect(),
            nulls,
        ))
    }
}
