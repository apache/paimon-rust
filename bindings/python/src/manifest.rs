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

//! Metadata of an individual manifest file.
use paimon::spec::ManifestFileMeta;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

#[pyclass(name = "ManifestFile", module = "pypaimon_rust", frozen)]
pub struct PyManifestFile(pub(crate) ManifestFileMeta);

type Stats = (Py<PyBytes>, Py<PyBytes>, Vec<Option<i64>>);
#[pymethods]
impl PyManifestFile {
    #[getter]
    fn partition_stats(&self, py: Python<'_>) -> Stats {
        let s = self.0.partition_stats();
        (
            PyBytes::new(py, s.min_values()).unbind(),
            PyBytes::new(py, s.max_values()).unbind(),
            s.null_counts().clone(),
        )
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
