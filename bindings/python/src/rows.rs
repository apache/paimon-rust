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

//! Positional row access for Arrow batches. Duplicate names are legal.
use arrow::array::{ArrayData, BinaryArray, LargeBinaryArray, LargeStringArray, StringArray};
use arrow::datatypes::{DataType, FieldRef};
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use arrow::record_batch::RecordBatch;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple};
use std::sync::Arc;

// PyPaimon exposes MAP as an ordered list of key/value records. Reuse
// offsets and null masks, including on sliced and nested arrays.
fn row_layout(data: ArrayData) -> PyResult<ArrayData> {
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(row_layout)
        .collect::<PyResult<Vec<_>>>()?;
    let field = |f: &FieldRef, index: usize| {
        Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(children[index].data_type().clone()),
        )
    };
    let dtype = match data.data_type() {
        DataType::Map(f, _) | DataType::List(f) => DataType::List(field(f, 0)),
        DataType::LargeList(f) => DataType::LargeList(field(f, 0)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(field(f, 0), *n),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .enumerate()
                .map(|(i, f)| field(f, i))
                .collect(),
        ),
        _ => return Ok(data),
    };
    if &dtype == data.data_type() {
        return Ok(data);
    }
    data.into_builder()
        .data_type(dtype)
        .child_data(children)
        .build()
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

fn values<'py>(
    py: Python<'py>,
    column: &dyn arrow::array::Array,
    preserve_map: bool,
) -> PyResult<Bound<'py, PyAny>> {
    macro_rules! scalar {
        ($ty:ty) => {
            if let Some(array) = column.as_any().downcast_ref::<$ty>() {
                return Ok(PyList::new(py, array.iter())?.into_any());
            }
        };
    }
    use arrow::array::{
        BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    };
    scalar!(Int64Array);
    scalar!(Int32Array);
    scalar!(StringArray);
    scalar!(LargeStringArray);
    scalar!(Int8Array);
    scalar!(Int16Array);
    scalar!(BooleanArray);
    scalar!(Float32Array);
    scalar!(Float64Array);
    macro_rules! binary {
        ($ty:ty) => {
            if let Some(array) = column.as_any().downcast_ref::<$ty>() {
                return Ok(
                    PyList::new(py, array.iter().map(|v| v.map(|b| PyBytes::new(py, b))))?
                        .into_any(),
                );
            }
        };
    }
    binary!(BinaryArray);
    binary!(LargeBinaryArray);
    // Arrow owns conversion of decimal, temporal and nested scalars.
    let data = column.to_data();
    let data = if preserve_map {
        data
    } else {
        row_layout(data)?
    };
    data.to_pyarrow(py)?.call_method0("to_pylist")
}

// Convert a bounded slice at a time. chain.from_iterable drives the
// chunk iterator lazily without crossing the Rust boundary for every row.
#[pyclass]
struct RowChunks {
    batch: RecordBatch,
    offset: usize,
    preserve_map: bool,
}

#[pymethods]
impl RowChunks {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let len = (self.batch.num_rows() - self.offset).min(512);
        if len == 0 {
            return Ok(None);
        }
        let batch = self.batch.slice(self.offset, len);
        let columns = batch
            .columns()
            .iter()
            .map(|column| values(py, column.as_ref(), self.preserve_map))
            .collect::<PyResult<Vec<_>>>()?;
        let rows = py
            .import("builtins")?
            .getattr("zip")?
            .call1(PyTuple::new(py, columns)?)?;
        self.offset += len;
        Ok(Some(rows))
    }
}

#[pyfunction]
#[pyo3(signature = (batch, *, preserve_map=false))]
pub(crate) fn iter_rows<'py>(
    py: Python<'py>,
    batch: &Bound<'py, PyAny>,
    preserve_map: bool,
) -> PyResult<Bound<'py, PyAny>> {
    let batch = RecordBatch::from_pyarrow_bound(batch)?;
    if batch.num_columns() == 0 {
        return py
            .import("itertools")?
            .getattr("repeat")?
            .call1((PyTuple::empty(py), batch.num_rows()));
    }
    let chunks = Py::new(
        py,
        RowChunks {
            batch,
            offset: 0,
            preserve_map,
        },
    )?;
    py.import("itertools")?
        .getattr("chain")?
        .call_method1("from_iterable", (chunks,))
}
