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

use std::collections::HashMap;
use std::sync::Arc;

use paimon::spec::PartitionEntry;
use paimon::table::internal::SplitPartitions;
use paimon::table::PartitionStat;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

#[pyclass(name = "PartitionStat", module = "pypaimon_rust")]
pub struct PyPartitionStat {
    inner: PartitionStat,
}

impl From<PartitionStat> for PyPartitionStat {
    fn from(inner: PartitionStat) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyPartitionStat {
    fn partition(&self) -> HashMap<String, String> {
        self.inner.partition.clone()
    }

    fn record_count(&self) -> i64 {
        self.inner.record_count
    }

    fn file_count(&self) -> u64 {
        self.inner.file_count
    }

    fn total_size_bytes(&self) -> u64 {
        self.inner.total_size_bytes
    }
}

/// A binary partition row and physical file statistics from a batch scan.
#[pyclass(name = "PartitionEntry", module = "pypaimon_rust", frozen)]
pub struct PyPartitionEntry {
    pub(crate) inner: PartitionEntry,
    pub(crate) partitions: Arc<SplitPartitions>,
}

#[pymethods]
impl PyPartitionEntry {
    #[getter]
    fn partition<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.partition.to_serialized_bytes())
    }

    /// Named partition values in schema order.
    #[getter]
    fn spec<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let spec = PyDict::new(py);
        for (key, value) in self
            .partitions
            .values(&self.inner.partition)
            .map_err(crate::error::to_py_err)?
        {
            spec.set_item(key, value)?;
        }
        Ok(spec)
    }

    #[getter]
    fn record_count(&self) -> i64 {
        self.inner.record_count
    }

    #[getter]
    fn file_size_in_bytes(&self) -> i64 {
        self.inner.file_size_in_bytes
    }

    #[getter]
    fn file_count(&self) -> i64 {
        self.inner.file_count
    }

    #[getter]
    fn last_file_creation_time(&self) -> i64 {
        self.inner.last_file_creation_time.unwrap_or(0)
    }

    #[getter]
    fn total_buckets(&self) -> i32 {
        self.inner.total_buckets
    }
}
