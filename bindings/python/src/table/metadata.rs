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

//! Branch-scoped managers. Optional factories convert only metadata values,
//! leaving all discovery, caching, and publication in the table implementation.

use super::{execute, to_py_err, PySnapshot, PyTable};
use paimon::table::{SnapshotManager, Table};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::sync::Arc;

pub(crate) type Factory = Option<Arc<Py<PyAny>>>;

pub(crate) fn convert<'py>(
    py: Python<'py>,
    factory: &Factory,
    value: impl IntoPyObject<'py>,
) -> PyResult<Py<PyAny>> {
    use pyo3::IntoPyObjectExt;
    let value = value.into_py_any(py)?;
    match factory {
        Some(f) if !value.is_none(py) => f.call1(py, (value,)),
        _ => Ok(value),
    }
}

pub(crate) fn branch_name(name: Option<&str>) -> &str {
    name.filter(|name| !name.trim().is_empty())
        .unwrap_or("main")
}

#[pyclass(name = "BranchManager", module = "pypaimon_rust")]
pub(crate) struct PyBranchManager(pub Py<PyTable>);

#[pymethods]
impl PyBranchManager {
    #[pyo3(signature = (branch_name, tag_name=None, ignore_if_exists=false))]
    fn create_branch(
        &self,
        py: Python<'_>,
        branch_name: &str,
        tag_name: Option<&str>,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        self.0
            .borrow(py)
            .create_branch(py, branch_name, tag_name, ignore_if_exists)
    }

    fn drop_branch(&self, py: Python<'_>, branch_name: &str) -> PyResult<()> {
        self.0.borrow(py).drop_branch(py, branch_name)
    }

    fn rename_branch(&self, py: Python<'_>, from_branch: &str, to_branch: &str) -> PyResult<()> {
        self.0.borrow(py).rename_branch(py, from_branch, to_branch)
    }

    fn branches(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        self.0.borrow(py).list_branches(py)
    }

    fn branch_exists(&self, py: Python<'_>, branch_name: &str) -> PyResult<bool> {
        self.0.borrow(py).branch_exists(py, branch_name)
    }

    fn fast_forward(&self, py: Python<'_>, branch_name: &str) -> PyResult<()> {
        self.0.borrow(py).fast_forward(py, branch_name)
    }
}

#[pyclass(name = "SnapshotCommit", module = "pypaimon_rust")]
pub(crate) struct PySnapshotCommit {
    pub table: Py<PyTable>,
    pub snapshot_encoder: Factory,
    pub statistics_encoder: Factory,
}

#[pymethods]
impl PySnapshotCommit {
    #[pyo3(signature = (base_snapshot_uuid, snapshot, statistics=None))]
    fn commit(
        &self,
        py: Python<'_>,
        base_snapshot_uuid: Option<&str>,
        snapshot: &Bound<'_, PyAny>,
        statistics: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let snapshot = convert(py, &self.snapshot_encoder, snapshot)?;
        let stats =
            convert(py, &self.statistics_encoder, statistics)?.extract::<Option<String>>(py)?;
        self.table.borrow(py).commit_snapshot(
            py,
            base_snapshot_uuid,
            &snapshot.bind(py).cast::<PySnapshot>()?.borrow(),
            stats.as_deref().unwrap_or("[]"),
        )
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __exit__(
        &self,
        _ty: &Bound<'_, PyAny>,
        _value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) {
        self.close();
    }

    fn close(&self) {}
}

#[pyclass(name = "SnapshotManager", module = "pypaimon_rust")]
pub(crate) struct PySnapshotManager {
    pub table: Arc<Table>,
    pub inner: SnapshotManager,
    #[pyo3(get)]
    pub branch: String,
    pub factory: Factory,
}

impl PySnapshotManager {
    fn value(
        &self,
        py: Python<'_>,
        snapshot: Option<paimon::spec::Snapshot>,
    ) -> PyResult<Py<PyAny>> {
        convert(py, &self.factory, snapshot.map(PySnapshot::new))
    }
}

#[pymethods]
impl PySnapshotManager {
    #[pyo3(signature = (branch_name))]
    fn copy_with_branch(&self, branch_name: Option<&str>) -> PyResult<Self> {
        let branch = self::branch_name(branch_name);
        let inner = paimon::table::internal::snapshot_manager_for_branch(&self.table, Some(branch))
            .map_err(to_py_err)?;
        Ok(Self {
            table: self.table.clone(),
            inner,
            branch: branch.to_owned(),
            factory: self.factory.clone(),
        })
    }

    #[getter]
    fn snapshot_dir(&self) -> String {
        self.inner.snapshot_dir()
    }

    #[getter]
    fn latest_file(&self) -> String {
        format!("{}/LATEST", self.snapshot_dir())
    }

    fn get_snapshot_path(&self, snapshot_id: i64) -> String {
        self.inner.snapshot_path(snapshot_id)
    }

    fn get_latest_snapshot(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.value(py, execute(py, self.inner.get_latest_snapshot())?)
    }

    #[pyo3(signature = (max_retries=5))]
    fn read_latest_file(&self, py: Python<'_>, max_retries: usize) -> PyResult<String> {
        let _ = max_retries;
        execute(py, self.inner.get_latest_snapshot())?
            .map(|s| s.id().to_string())
            .ok_or_else(|| {
                PyRuntimeError::new_err(format!(
                    "No snapshot content found in {}",
                    self.snapshot_dir()
                ))
            })
    }

    #[pyo3(signature = (stop_snapshot_id=None))]
    fn try_get_earliest_snapshot(
        &self,
        py: Python<'_>,
        stop_snapshot_id: Option<i64>,
    ) -> PyResult<Py<PyAny>> {
        self.value(
            py,
            execute(py, self.inner.earliest_snapshot(stop_snapshot_id))?,
        )
    }

    fn earlier_or_equal_time_mills(&self, py: Python<'_>, timestamp: i64) -> PyResult<Py<PyAny>> {
        self.value(
            py,
            execute(py, self.inner.earlier_or_equal_time_millis(timestamp))?,
        )
    }

    fn earlier_than_time_mills(&self, py: Python<'_>, timestamp: i64) -> PyResult<Option<i64>> {
        execute(py, self.inner.earlier_than_time_millis(timestamp))
    }

    fn later_or_equal_watermark(&self, py: Python<'_>, watermark: i64) -> PyResult<Py<PyAny>> {
        self.value(
            py,
            execute(py, self.inner.later_or_equal_watermark(watermark))?,
        )
    }

    fn list_snapshot_ids(&self, py: Python<'_>) -> PyResult<Vec<i64>> {
        execute(py, self.inner.list_all_ids())
    }

    fn get_snapshot_by_id(&self, py: Python<'_>, snapshot_id: i64) -> PyResult<Py<PyAny>> {
        self.value(py, execute(py, self.inner.try_get_snapshot(snapshot_id))?)
    }

    #[pyo3(signature = (snapshot_ids, max_workers=4))]
    fn get_snapshots_batch(
        &self,
        py: Python<'_>,
        snapshot_ids: Vec<i64>,
        max_workers: usize,
    ) -> PyResult<Py<PyDict>> {
        if max_workers == 0 {
            return Err(PyValueError::new_err("max_workers must be positive"));
        }
        let values = execute(
            py,
            self.inner
                .snapshots_by_id(snapshot_ids.clone(), max_workers),
        )?;
        let result = PyDict::new(py);
        for (key, value) in snapshot_ids.into_iter().zip(values) {
            result.set_item(key, self.value(py, value)?)?;
        }
        Ok(result.unbind())
    }

    #[pyo3(signature = (limit=None))]
    fn list_snapshots(&self, py: Python<'_>, limit: Option<isize>) -> PyResult<Vec<Py<PyAny>>> {
        let limit = limit.map(|n| n.max(0) as usize);
        let values = execute(
            py,
            paimon::table::internal::list_snapshots(&self.inner, true, limit),
        )?;
        values
            .into_iter()
            .map(|s| self.value(py, Some(s)))
            .collect()
    }
}

#[pyclass(name = "TagManager", module = "pypaimon_rust")]
pub(crate) struct PyTagManager {
    pub table: Py<PyTable>,
    pub factory: Factory,
    pub snapshot_encoder: Factory,
    pub retention_validator: Factory,
}

#[pymethods]
impl PyTagManager {
    #[getter]
    fn branch(&self, py: Python<'_>) -> String {
        self.table.borrow(py).branch().to_owned()
    }

    fn tag_directory(&self, py: Python<'_>) -> PyResult<String> {
        Ok(self
            .table
            .borrow(py)
            .native()?
            .tag_manager()
            .tag_directory())
    }

    fn tag_path(&self, py: Python<'_>, tag_name: &str) -> PyResult<String> {
        Ok(self
            .table
            .borrow(py)
            .native()?
            .tag_manager()
            .tag_path(tag_name))
    }

    fn get(&self, py: Python<'_>, tag_name: &str) -> PyResult<Py<PyAny>> {
        let tag = self.table.borrow(py).get_tag_json(py, tag_name)?;
        convert(py, &self.factory, tag)
    }

    fn get_or_throw(&self, py: Python<'_>, tag_name: &str) -> PyResult<Py<PyAny>> {
        let value = self.get(py, tag_name)?;
        if value.is_none(py) {
            return Err(PyValueError::new_err(format!(
                "Tag '{tag_name}' doesn't exist."
            )));
        }
        Ok(value)
    }

    fn tag_exists(&self, py: Python<'_>, tag_name: &str) -> PyResult<bool> {
        self.table.borrow(py).tag_exists(py, tag_name)
    }

    fn list_tags(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        self.table.borrow(py).list_tag_names(py)
    }

    #[pyo3(signature = (snapshot, tag_name, ignore_if_exists=false, time_retained=None))]
    fn create_tag(
        &self,
        py: Python<'_>,
        snapshot: &Bound<'_, PyAny>,
        tag_name: &str,
        ignore_if_exists: bool,
        time_retained: Option<&str>,
    ) -> PyResult<()> {
        convert(py, &self.retention_validator, time_retained)?;
        let snapshot = convert(py, &self.snapshot_encoder, snapshot)?;
        let snapshot = snapshot
            .bind(py)
            .extract::<Option<PyRef<'_, PySnapshot>>>()?;
        self.table.borrow(py).create_tag(
            py,
            tag_name,
            None,
            ignore_if_exists,
            time_retained,
            snapshot.as_deref(),
        )
    }

    #[pyo3(signature = (snapshot, tag_name, time_retained=None))]
    fn replace_tag(
        &self,
        py: Python<'_>,
        snapshot: &Bound<'_, PyAny>,
        tag_name: &str,
        time_retained: Option<&str>,
    ) -> PyResult<()> {
        convert(py, &self.retention_validator, time_retained)?;
        let snapshot = convert(py, &self.snapshot_encoder, snapshot)?;
        let snapshot = snapshot
            .bind(py)
            .extract::<Option<PyRef<'_, PySnapshot>>>()?;
        self.table
            .borrow(py)
            .replace_tag(py, tag_name, None, time_retained, snapshot.as_deref())
    }

    fn rename_tag(&self, py: Python<'_>, old_name: &str, new_name: &str) -> PyResult<()> {
        self.table.borrow(py).rename_tag(py, old_name, new_name)
    }

    fn delete_tag(&self, py: Python<'_>, tag_name: &str) -> PyResult<bool> {
        self.table.borrow(py).delete_tag(py, tag_name)
    }
}
