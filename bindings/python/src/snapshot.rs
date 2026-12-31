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

use paimon::spec::Snapshot;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyDict;

#[pyclass(name = "Snapshot", module = "pypaimon_rust", subclass)]
pub struct PySnapshot {
    pub(crate) inner: Snapshot,
    // Expose mutable mappings only when requested. File reads continue to share
    // the captured snapshot and its verification state.
    properties: PyOnceLock<Py<PyAny>>,
    log_offsets: PyOnceLock<Py<PyAny>>,
    refresh_state: PyOnceLock<Py<PyAny>>,
    read_snapshot: std::sync::OnceLock<paimon::table::ReadSnapshot>,
}

impl PySnapshot {
    pub fn new(inner: Snapshot) -> Self {
        Self {
            inner,
            properties: PyOnceLock::new(),
            log_offsets: PyOnceLock::new(),
            refresh_state: PyOnceLock::new(),
            read_snapshot: Default::default(),
        }
    }

    pub(crate) fn prepared(&self, py: Python<'_>) -> PyResult<Snapshot> {
        let mut snapshot = self.inner.clone();
        if let Some(value) = self.properties.get(py) {
            snapshot = snapshot.with_properties(value.extract(py)?);
        }
        if let Some(value) = self.log_offsets.get(py) {
            snapshot = snapshot.with_log_offsets(value.extract(py)?);
        }
        if let Some(value) = self.refresh_state.get(py) {
            snapshot = snapshot.with_refresh_state(pythonize::depythonize(value.bind(py))?);
        }
        Ok(snapshot)
    }

    pub(crate) fn read_snapshot(&self) -> paimon::table::ReadSnapshot {
        self.read_snapshot
            .get_or_init(|| paimon::table::ReadSnapshot::new(Some(&self.inner)))
            .clone()
    }
}

#[pymethods]
impl PySnapshot {
    #[staticmethod]
    fn _from_json(value: &str) -> PyResult<Self> {
        serde_json::from_str(value)
            .map(Self::new)
            .map_err(|err| PyValueError::new_err(format!("Invalid snapshot metadata: {err}")))
    }

    fn _to_json(&self, py: Python<'_>) -> PyResult<String> {
        serde_json::to_string(&self.prepared(py)?)
            .map_err(|err| PyValueError::new_err(format!("Cannot serialize snapshot: {err}")))
    }

    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, (String,))> {
        let value = slf.borrow()._to_json(slf.py())?;
        let restore = slf.get_type().getattr("_from_json")?.unbind();
        Ok((restore, (value,)))
    }

    fn __eq__(&self, py: Python<'_>, other: &Self) -> PyResult<bool> {
        Ok(self.prepared(py)? == other.prepared(py)?)
    }

    pub(crate) fn to_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(pythonize::pythonize(py, &self.prepared(py)?)?)
    }

    /// A reconstructed snapshot never inherits the original read verification state.
    #[staticmethod]
    fn from_dict(data: &Bound<'_, PyDict>) -> PyResult<Self> {
        Ok(Self::new(pythonize::depythonize(data)?))
    }

    fn commit_time_ms(&self) -> u64 {
        self.inner.time_millis()
    }

    #[getter]
    fn version(&self) -> i32 {
        self.inner.version()
    }

    #[getter]
    fn id(&self) -> i64 {
        self.inner.id()
    }

    #[getter]
    fn schema_id(&self) -> i64 {
        self.inner.schema_id()
    }

    #[getter]
    fn base_manifest_list(&self) -> &str {
        self.inner.base_manifest_list()
    }

    #[getter]
    fn base_manifest_list_size(&self) -> Option<i64> {
        self.inner.base_manifest_list_size()
    }

    #[getter]
    fn delta_manifest_list(&self) -> &str {
        self.inner.delta_manifest_list()
    }

    #[getter]
    fn delta_manifest_list_size(&self) -> Option<i64> {
        self.inner.delta_manifest_list_size()
    }

    #[getter]
    fn changelog_manifest_list(&self) -> Option<&str> {
        self.inner.changelog_manifest_list()
    }

    #[getter]
    fn changelog_manifest_list_size(&self) -> Option<i64> {
        self.inner.changelog_manifest_list_size()
    }

    #[getter]
    fn index_manifest(&self) -> Option<&str> {
        self.inner.index_manifest()
    }

    #[getter]
    fn commit_user(&self) -> &str {
        self.inner.commit_user()
    }

    #[getter]
    fn commit_identifier(&self) -> i64 {
        self.inner.commit_identifier()
    }

    #[getter]
    fn commit_kind(&self) -> String {
        self.inner.commit_kind().to_string()
    }

    #[getter]
    fn time_millis(&self) -> u64 {
        self.inner.time_millis()
    }

    #[getter]
    fn total_record_count(&self) -> Option<i64> {
        self.inner.total_record_count()
    }

    #[getter]
    fn delta_record_count(&self) -> Option<i64> {
        self.inner.delta_record_count()
    }

    #[getter]
    fn changelog_record_count(&self) -> Option<i64> {
        self.inner.changelog_record_count()
    }

    #[getter]
    fn watermark(&self) -> Option<i64> {
        self.inner.watermark()
    }

    #[getter]
    fn statistics(&self) -> Option<&str> {
        self.inner.statistics()
    }

    #[getter]
    fn next_row_id(&self) -> Option<i64> {
        self.inner.next_row_id()
    }

    #[getter]
    fn uuid(&self) -> Option<&str> {
        self.inner.uuid()
    }

    #[getter]
    fn writer_version(&self) -> Option<&str> {
        self.inner.writer_version()
    }

    #[getter]
    fn operation(&self) -> Option<&str> {
        self.inner.operation()
    }

    #[getter]
    fn properties(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let value = self.properties.get_or_try_init(py, || {
            pythonize::pythonize(py, &self.inner.properties()).map(Bound::unbind)
        })?;
        Ok(value.clone_ref(py))
    }

    #[getter]
    fn log_offsets(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let value = self.log_offsets.get_or_try_init(py, || {
            pythonize::pythonize(py, &self.inner.log_offsets()).map(Bound::unbind)
        })?;
        Ok(value.clone_ref(py))
    }

    #[getter]
    fn refresh_state(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let value = self.refresh_state.get_or_try_init(py, || {
            pythonize::pythonize(py, &self.inner.refresh_state()).map(Bound::unbind)
        })?;
        Ok(value.clone_ref(py))
    }
}
