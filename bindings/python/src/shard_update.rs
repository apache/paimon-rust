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

//! Arrow transport for core positional shard updates.

use std::sync::Arc;

use arrow::pyarrow::FromPyArrow;
use arrow::record_batch::RecordBatch;
use paimon::table::ShardTableUpdater;
use paimon_datafusion::runtime::runtime;
use pyo3::prelude::*;

use crate::error::to_py_err;
use crate::output_projection::projection_columns;
use crate::read::PyRecordBatchReader;

enum Output {
    Native,
    PyArrow(Option<Vec<(String, Vec<String>)>>),
}
use crate::write::{MessageOrigin, PyCommitMessage};

#[pyclass(name = "ShardTableUpdator", module = "pypaimon_rust")]
pub struct PyShardTableUpdator {
    inner: ShardTableUpdater,
    origin: Arc<MessageOrigin>,
    output: Output,
}

impl PyShardTableUpdator {
    pub(crate) fn new(inner: ShardTableUpdater, origin: Arc<MessageOrigin>) -> Self {
        Self {
            inner,
            origin,
            output: Output::Native,
        }
    }
}

#[pymethods]
impl PyShardTableUpdator {
    /// Export the captured stream as a PyArrow reader, optionally projecting its output first.
    #[pyo3(signature = (projection=None))]
    fn with_pyarrow_reader<'py>(
        mut slf: PyRefMut<'py, Self>,
        projection: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.output = Output::PyArrow(projection.map(projection_columns).transpose()?);
        Ok(slf)
    }

    fn arrow_reader(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let stream =
            paimon::table::internal::shard_arrow_reader(&mut self.inner).map_err(to_py_err)?;
        let mut reader = PyRecordBatchReader::from_stream(stream);
        let Output::PyArrow(projection) = &mut self.output else {
            return Ok(Py::new(py, reader)?.into_any());
        };
        if let Some(columns) = projection.take() {
            reader.project_columns(columns)?;
        }
        py.import("pyarrow")?
            .getattr("RecordBatchReader")?
            .call_method1("from_stream", (reader,))
            .map(Bound::unbind)
    }

    fn update_by_arrow_batch(&mut self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        let batch = RecordBatch::from_pyarrow_bound(data)?;
        py.detach(|| runtime().block_on(self.inner.update_by_arrow_batch(batch)))
            .map_err(to_py_err)
    }

    fn prepare_commit(&mut self, py: Python<'_>) -> PyResult<Vec<PyCommitMessage>> {
        let messages = py
            .detach(|| runtime().block_on(self.inner.prepare_commit()))
            .map_err(to_py_err)?;
        Ok(self.origin.wrap(messages))
    }

    fn close(&mut self) {
        self.inner.close();
    }
}
