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

#[pyclass(name = "ConsumerManager", module = "pypaimon_rust")]
pub(crate) struct PyConsumerManager {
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

    #[pyo3(signature = (including=None, excluding=None))]
    fn clear(
        &self,
        py: Python<'_>,
        including: Option<&str>,
        excluding: Option<&str>,
    ) -> PyResult<()> {
        execute(py, self.inner.clear(including, excluding))
    }

    fn expire(&self, py: Python<'_>, cutoff_millis: i64) -> PyResult<()> {
        execute(py, self.inner.expire(cutoff_millis))
    }
}
