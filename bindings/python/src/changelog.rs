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

#[pyclass(name = "ChangelogManager", module = "pypaimon_rust")]
pub(crate) struct PyChangelogManager {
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
}
