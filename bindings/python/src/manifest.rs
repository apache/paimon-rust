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

//! Read-only manifest metadata. Rows are decoded only when their values are requested.
use std::sync::Arc;

use paimon::spec::{BinaryRow, DataField, FileKind, IndexManifestEntry, ManifestFileMeta};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList};

use crate::commit_callback::PyBinaryTableStats;
use crate::error::to_py_err;
use crate::search_plan::PyIndexFileMeta;

pub(crate) fn partition_values<'py>(
    py: Python<'py>,
    data: &[u8],
    fields: &[DataField],
) -> PyResult<Bound<'py, PyList>> {
    let values = PyList::empty(py);
    if fields.is_empty() {
        return Ok(values);
    }
    let row = BinaryRow::from_serialized_bytes(data).map_err(to_py_err)?;
    if row.arity() as usize != fields.len() {
        return Err(PyValueError::new_err(
            "Partition arity does not match the table schema",
        ));
    }
    for (index, field) in fields.iter().enumerate() {
        let array = row
            .field_to_arrow(index, field.data_type())
            .map_err(to_py_err)?;
        values.append(crate::rows::values(py, array.as_ref())?.get_item(0)?)?;
    }
    Ok(values)
}

#[pyclass(name = "IndexManifestEntry", module = "pypaimon_rust", frozen)]
pub struct PyIndexManifestEntry {
    pub(crate) inner: IndexManifestEntry,
    pub(crate) fields: Arc<[DataField]>,
}

#[pymethods]
impl PyIndexManifestEntry {
    fn __eq__(&self, other: &Self) -> bool {
        self.inner == other.inner
    }

    #[getter]
    fn kind(&self) -> i32 {
        i32::from(self.inner.kind == FileKind::Delete)
    }

    #[getter]
    fn partition<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.partition)
    }

    #[getter]
    fn partition_values<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        partition_values(py, &self.inner.partition, &self.fields)
    }

    #[getter]
    fn bucket(&self) -> i32 {
        self.inner.bucket
    }

    #[getter]
    fn index_file(&self) -> PyIndexFileMeta {
        PyIndexFileMeta {
            inner: self.inner.index_file.clone(),
        }
    }
}

#[pyclass(name = "ManifestFile", module = "pypaimon_rust", frozen)]
pub struct PyManifestFile(pub(crate) ManifestFileMeta, pub(crate) Arc<[DataField]>);

#[pymethods]
impl PyManifestFile {
    #[getter]
    fn partition_stats(&self) -> PyBinaryTableStats {
        PyBinaryTableStats {
            inner: self.0.partition_stats().clone(),
            fields: Some(self.1.to_vec()),
        }
    }

    #[getter]
    fn file_name(&self) -> String {
        self.0.file_name().to_owned()
    }
    #[getter]
    fn file_size(&self) -> i64 {
        self.0.file_size()
    }
    #[getter]
    fn num_added_files(&self) -> i64 {
        self.0.num_added_files()
    }
    #[getter]
    fn num_deleted_files(&self) -> i64 {
        self.0.num_deleted_files()
    }
    #[getter]
    fn schema_id(&self) -> i64 {
        self.0.schema_id()
    }
    #[getter]
    fn min_row_id(&self) -> Option<i64> {
        self.0.min_row_id()
    }
    #[getter]
    fn max_row_id(&self) -> Option<i64> {
        self.0.max_row_id()
    }
    #[getter]
    fn min_bucket(&self) -> Option<i32> {
        self.0.min_bucket()
    }
    #[getter]
    fn max_bucket(&self) -> Option<i32> {
        self.0.max_bucket()
    }
    #[getter]
    fn min_level(&self) -> Option<i32> {
        self.0.min_level()
    }
    #[getter]
    fn max_level(&self) -> Option<i32> {
        self.0.max_level()
    }
    #[getter]
    fn total_buckets(&self) -> Option<i32> {
        self.0.total_buckets()
    }
    #[getter]
    fn extra_files(&self) -> Option<Vec<String>> {
        self.0.extra_files().map(<[_]>::to_vec)
    }
}
