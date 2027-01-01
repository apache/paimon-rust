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

use std::collections::BTreeMap;

use pyo3::prelude::*;

use crate::catalog::execute;
use crate::table::metadata::branch_name;

#[pyclass(name = "Consumer", module = "pypaimon_rust", eq, frozen)]
#[derive(PartialEq)]
pub(crate) struct PyConsumer {
    #[pyo3(get)]
    next_snapshot: i64,
}

#[pymethods]
impl PyConsumer {
    #[new]
    fn new(next_snapshot: i64) -> Self {
        Self { next_snapshot }
    }

    fn __getnewargs__(&self) -> (i64,) {
        (self.next_snapshot,)
    }
}

#[pyclass(name = "ConsumerManager", module = "pypaimon_rust")]
pub(crate) struct PyConsumerManager {
    pub(crate) table: std::sync::Arc<paimon::table::Table>,
    pub(crate) inner: paimon::table::ConsumerManager,
}

#[pymethods]
impl PyConsumerManager {
    fn get(&self, py: Python<'_>, consumer_id: &str) -> PyResult<Option<i64>> {
        execute(py, self.inner.get(consumer_id))
    }

    fn reset(&self, py: Python<'_>, consumer_id: &str, next_snapshot: i64) -> PyResult<()> {
        execute(py, self.inner.reset(consumer_id, next_snapshot))
    }

    fn delete(&self, py: Python<'_>, consumer_id: &str) -> PyResult<()> {
        execute(py, self.inner.delete(consumer_id))
    }

    fn list_all_ids(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        execute(py, self.inner.list_all_ids())
    }

    fn list_all(&self, py: Python<'_>) -> PyResult<BTreeMap<String, i64>> {
        Ok(execute(py, self.inner.list_all())?.into_iter().collect())
    }

    fn min_next_snapshot(&self, py: Python<'_>) -> PyResult<Option<i64>> {
        execute(py, self.inner.min_next_snapshot())
    }

    #[pyo3(signature = (including=".*", excluding=None))]
    fn clear(&self, py: Python<'_>, including: &str, excluding: Option<&str>) -> PyResult<()> {
        execute(py, self.inner.clear(Some(including), excluding))
    }

    fn expire(&self, py: Python<'_>, cutoff_millis: &Bound<'_, PyAny>) -> PyResult<()> {
        let millis = if cutoff_millis.hasattr("timestamp")? {
            (cutoff_millis.call_method0("timestamp")?.extract::<f64>()? * 1000.) as i64
        } else {
            cutoff_millis.extract()?
        };
        execute(py, self.inner.expire(millis))
    }

    #[pyo3(signature = (branch))]
    fn with_branch(&self, branch: Option<&str>) -> PyResult<Self> {
        // A switch always starts from the table root, including a return to main.
        let inner = paimon::table::internal::consumer_manager_for_branch(
            &self.table,
            Some(branch_name(branch)),
        )
        .map_err(crate::error::to_py_err)?;
        Ok(Self {
            inner,
            table: self.table.clone(),
        })
    }

    fn consumer(&self, py: Python<'_>, consumer_id: &str) -> PyResult<Option<PyConsumer>> {
        Ok(self.get(py, consumer_id)?.map(PyConsumer::new))
    }

    fn reset_consumer(
        &self,
        py: Python<'_>,
        consumer_id: &str,
        consumer: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let next = consumer.getattr("next_snapshot")?.extract()?;
        self.reset(py, consumer_id, next)
    }

    fn delete_consumer(&self, py: Python<'_>, consumer_id: &str) -> PyResult<()> {
        self.delete(py, consumer_id)
    }

    fn consumers(&self, py: Python<'_>) -> PyResult<BTreeMap<String, i64>> {
        self.list_all(py)
    }

    #[pyo3(signature = (including_pattern, excluding_pattern=None))]
    fn clear_consumers(
        &self,
        py: Python<'_>,
        including_pattern: &str,
        excluding_pattern: Option<&str>,
    ) -> PyResult<()> {
        self.clear(py, including_pattern, excluding_pattern)
    }
}
