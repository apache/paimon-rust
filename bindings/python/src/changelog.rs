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

use pyo3::prelude::*;

use crate::catalog::execute;
use crate::snapshot::PySnapshot;
use crate::table::metadata::{convert, Factory};

#[pyclass(name = "ChangelogManager", module = "pypaimon_rust")]
pub(crate) struct PyChangelogManager {
    pub(crate) factory: Factory,
    pub(crate) snapshot_encoder: Factory,
    #[pyo3(get)]
    pub(crate) branch: String,
    pub(crate) inner: paimon::table::ChangelogManager,
}

#[pymethods]
impl PyChangelogManager {
    fn get(&self, py: Python<'_>, id: i64) -> PyResult<Option<PySnapshot>> {
        Ok(execute(py, self.inner.get(id))?.map(PySnapshot::new))
    }

    fn commit(&self, py: Python<'_>, id: i64, snapshot: &PySnapshot) -> PyResult<()> {
        execute(py, self.inner.commit(id, &snapshot.inner))
    }

    fn exists(&self, py: Python<'_>, id: i64) -> PyResult<bool> {
        execute(py, self.inner.exists(id))
    }

    fn list_ids(&self, py: Python<'_>) -> PyResult<Vec<i64>> {
        execute(py, self.inner.list_ids())
    }

    fn list_all(&self, py: Python<'_>) -> PyResult<Vec<PySnapshot>> {
        Ok(execute(py, self.inner.list_all())?
            .into_iter()
            .map(PySnapshot::new)
            .collect())
    }

    fn latest_id(&self, py: Python<'_>) -> PyResult<Option<i64>> {
        execute(py, self.inner.latest_id())
    }

    fn earliest_id(&self, py: Python<'_>) -> PyResult<Option<i64>> {
        execute(py, self.inner.earliest_id())
    }

    #[pyo3(signature = (id))]
    fn set_latest_hint(&self, py: Python<'_>, id: Option<i64>) -> PyResult<()> {
        execute(py, self.inner.set_latest_hint(id))
    }

    #[pyo3(signature = (id))]
    fn set_earliest_hint(&self, py: Python<'_>, id: Option<i64>) -> PyResult<()> {
        execute(py, self.inner.set_earliest_hint(id))
    }

    fn changelog_directory(&self) -> &str {
        self.inner.directory()
    }

    fn long_lived_changelog_path(&self, snapshot_id: i64) -> String {
        self.inner.path(snapshot_id)
    }

    fn latest_long_lived_changelog_id(&self, py: Python<'_>) -> PyResult<Option<i64>> {
        self.latest_id(py)
    }

    fn earliest_long_lived_changelog_id(&self, py: Python<'_>) -> PyResult<Option<i64>> {
        self.earliest_id(py)
    }

    fn long_lived_changelog_exists(&self, py: Python<'_>, snapshot_id: i64) -> PyResult<bool> {
        self.exists(py, snapshot_id)
    }

    fn try_get_changelog(&self, py: Python<'_>, snapshot_id: i64) -> PyResult<Py<PyAny>> {
        let value = self.get(py, snapshot_id)?.ok_or_else(|| {
            pyo3::exceptions::PyFileNotFoundError::new_err(self.inner.path(snapshot_id))
        })?;
        convert(py, &self.factory, value)
    }

    fn changelog(&self, py: Python<'_>, snapshot_id: i64) -> PyResult<Py<PyAny>> {
        let value = self.get(py, snapshot_id)?.ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err(format!(
                "Failed to read changelog from path {}",
                self.inner.path(snapshot_id)
            ))
        })?;
        convert(py, &self.factory, value)
    }

    fn long_lived_changelog(&self, py: Python<'_>, snapshot_id: i64) -> PyResult<Py<PyAny>> {
        self.changelog(py, snapshot_id)
    }

    fn commit_changelog(
        &self,
        py: Python<'_>,
        changelog: &Bound<'_, PyAny>,
        changelog_id: i64,
    ) -> PyResult<()> {
        let snapshot = convert(py, &self.snapshot_encoder, changelog)?;
        self.commit(
            py,
            changelog_id,
            &snapshot.bind(py).cast::<PySnapshot>()?.borrow(),
        )
    }

    fn list_changelog_ids(&self, py: Python<'_>) -> PyResult<Vec<i64>> {
        self.list_ids(py)
    }

    fn safely_get_all_changelogs(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        self.list_all(py)?
            .into_iter()
            .map(|s| convert(py, &self.factory, s))
            .collect()
    }

    fn changelogs(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        let py = slf.py();
        let ids = slf.borrow().list_ids(py)?;
        Ok(py
            .import("builtins")?
            .getattr("map")?
            .call1((slf.getattr("changelog")?, ids))?
            .unbind())
    }

    fn commit_long_lived_changelog_latest_hint(
        &self,
        py: Python<'_>,
        snapshot_id: i64,
    ) -> PyResult<()> {
        self.set_latest_hint(py, Some(snapshot_id))
    }

    fn commit_long_lived_changelog_earliest_hint(
        &self,
        py: Python<'_>,
        snapshot_id: i64,
    ) -> PyResult<()> {
        self.set_earliest_hint(py, Some(snapshot_id))
    }

    fn delete_latest_hint(&self, py: Python<'_>) -> PyResult<()> {
        self.set_latest_hint(py, None)
    }

    fn delete_earliest_hint(&self, py: Python<'_>) -> PyResult<()> {
        self.set_earliest_hint(py, None)
    }
}
