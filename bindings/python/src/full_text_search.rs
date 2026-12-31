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

//! Thin bindings over core full-text Scan -> Plan -> Read.

use crate::error::to_py_err;
use crate::global_index_result::PyGlobalIndexResult;
use crate::predicate::{dict_to_partition_predicate, dict_to_table_predicate};
use crate::search_plan::{full_text_splits_from_python, full_text_splits_to_python};
use crate::search_state::{SearchPickle, SearchSource};
use crate::snapshot::PySnapshot;
use paimon::table::internal::plan_full_text_with_partitions;
use paimon::table::internal::FullTextSearchState;
use paimon::table::{
    FullTextRead, FullTextScan, FullTextScanPlan, FullTextSearchBuilder, HybridSearchRouteBuilder,
    SearchScanSplit, Table,
};
use paimon_datafusion::runtime::runtime;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyTuple};
use std::sync::Arc;

#[pyclass(name = "FullTextSearchBuilder", module = "pypaimon_rust")]
pub struct PyFullTextSearchBuilder {
    table: Arc<Table>,
    origin: Arc<crate::table::Origin>,
    inner: FullTextSearchBuilder<'static>,
}

impl PyFullTextSearchBuilder {
    pub(crate) fn new(table: Arc<Table>, origin: Arc<crate::table::Origin>) -> Self {
        let inner = table.new_full_text_search_builder().into_owned();
        Self {
            table,
            inner,
            origin,
        }
    }

    pub(crate) fn from_hybrid_route(
        route: &HybridSearchRouteBuilder,
        origin: Arc<crate::table::Origin>,
    ) -> PyResult<Self> {
        Ok(Self {
            table: Arc::clone(route.table()),
            origin,
            inner: route.full_text_search_builder().map_err(to_py_err)?,
        })
    }
}

#[pymethods]
impl PyFullTextSearchBuilder {
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<SearchPickle> {
        let builder = slf.borrow();
        SearchSource::new(
            &builder.table,
            &builder.origin,
            FullTextSearchState::capture(&builder.inner),
        )
        .reduce(slf.get_type())
    }

    #[staticmethod]
    fn _restore(table: &crate::table::PyTable, state: &[u8]) -> PyResult<Self> {
        let source: SearchSource<FullTextSearchState> = SearchSource::restore(table, state)?;
        let inner = source.config.bind(&source.table).into_owned();
        Ok(Self {
            table: source.table,
            origin: source.origin,
            inner,
        })
    }

    #[pyo3(signature = (snapshot))]
    fn with_snapshot<'py>(
        mut slf: PyRefMut<'py, Self>,
        snapshot: Option<&PySnapshot>,
    ) -> PyRefMut<'py, Self> {
        let snapshot = snapshot.map(|s| &s.inner);
        slf.inner.with_snapshot(snapshot);
        slf
    }

    fn with_query(
        mut slf: PyRefMut<'_, Self>,
        field_name: String,
        query: String,
    ) -> PyRefMut<'_, Self> {
        slf.inner.with_query(&field_name, &query);
        slf
    }
    fn with_limit(mut slf: PyRefMut<'_, Self>, limit: usize) -> PyRefMut<'_, Self> {
        slf.inner.with_limit(limit);
        slf
    }
    fn with_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: &Bound<'_, PyDict>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let schema = slf.table.schema();
        let filter = if schema.primary_keys().is_empty() {
            dict_to_table_predicate(predicate, schema, true)?
        } else {
            // Java treats every predicate as a data filter without partition keys.
            if schema.partition_keys().is_empty() {
                return Err(pyo3::exceptions::PyNotImplementedError::new_err(
                    "Primary-key full-text search does not support non-partition filters yet.",
                ));
            }
            dict_to_partition_predicate(predicate, schema)?
        };
        slf.inner.with_filter(filter);
        Ok(slf)
    }
    fn with_partition_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: &Bound<'_, PyDict>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let filter = dict_to_table_predicate(predicate, slf.table.schema(), true)?;
        slf.inner.with_partition_filter(filter).map_err(to_py_err)?;
        Ok(slf)
    }
    fn is_primary_key_search(&self) -> bool {
        self.inner.is_primary_key_search()
    }

    fn new_full_text_scan(&self) -> PyResult<PyFullTextScan> {
        Ok(PyFullTextScan {
            source: SearchSource::new(
                &self.table,
                &self.origin,
                FullTextSearchState::capture(&self.inner),
            ),
            inner: self.inner.new_scan().map_err(to_py_err)?,
        })
    }
    fn new_full_text_read(&self) -> PyResult<PyFullTextRead> {
        Ok(PyFullTextRead {
            source: SearchSource::new(
                &self.table,
                &self.origin,
                FullTextSearchState::capture(&self.inner),
            ),
            inner: self.inner.new_read().map_err(to_py_err)?,
        })
    }
    pub(crate) fn execute(&self, py: Python<'_>) -> PyResult<PyGlobalIndexResult> {
        py.detach(|| runtime().block_on(self.inner.execute()))
            .map(PyGlobalIndexResult::new)
            .map_err(to_py_err)
    }
}

#[pyclass(name = "FullTextScan", module = "pypaimon_rust")]
pub struct PyFullTextScan {
    source: SearchSource<FullTextSearchState>,
    inner: FullTextScan,
}
#[pymethods]
impl PyFullTextScan {
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<SearchPickle> {
        slf.borrow().source.reduce(slf.get_type())
    }

    #[staticmethod]
    fn _restore(table: &crate::table::PyTable, state: &[u8]) -> PyResult<Self> {
        let source: SearchSource<FullTextSearchState> = SearchSource::restore(table, state)?;
        let inner = (source.config.bind(&source.table).new_scan()).map_err(to_py_err)?;
        Ok(Self { inner, source })
    }

    fn scan(&self, py: Python<'_>) -> PyResult<PyFullTextScanPlan> {
        py.detach(|| runtime().block_on(plan_full_text_with_partitions(&self.inner)))
            .map(|inner| PyFullTextScanPlan { inner })
            .map_err(to_py_err)
    }
}

#[pyclass(name = "FullTextScanPlan", module = "pypaimon_rust")]
pub struct PyFullTextScanPlan {
    inner: FullTextScanPlan,
}
#[pymethods]
impl PyFullTextScanPlan {
    #[new]
    #[pyo3(signature = (splits, snapshot=None))]
    fn new(splits: &Bound<'_, PyAny>, snapshot: Option<&PySnapshot>) -> PyResult<Self> {
        Ok(Self {
            inner: FullTextScanPlan::new(
                snapshot.map(|snapshot| snapshot.inner.clone()),
                full_text_splits_from_python(splits)?,
            )
            .map_err(to_py_err)?,
        })
    }

    fn snapshot(&self) -> Option<PySnapshot> {
        self.inner.snapshot().cloned().map(PySnapshot::new)
    }

    fn splits(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        full_text_splits_to_python(py, self.inner.splits())
    }

    fn __reduce__(slf: &Bound<'_, Self>, py: Python<'_>) -> PyResult<(Py<PyAny>, Py<PyTuple>)> {
        let plan = slf.borrow();
        let args = (plan.splits(py)?, plan.snapshot())
            .into_pyobject(py)?
            .unbind();
        Ok((slf.get_type().unbind().into_any(), args))
    }
}

#[pyclass(name = "FullTextRead", module = "pypaimon_rust")]
pub struct PyFullTextRead {
    source: SearchSource<FullTextSearchState>,
    inner: FullTextRead,
}
#[pymethods]
impl PyFullTextRead {
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<SearchPickle> {
        slf.borrow().source.reduce(slf.get_type())
    }

    #[staticmethod]
    fn _restore(table: &crate::table::PyTable, state: &[u8]) -> PyResult<Self> {
        let source: SearchSource<FullTextSearchState> = SearchSource::restore(table, state)?;
        let inner = source
            .config
            .bind(&source.table)
            .new_read()
            .map_err(to_py_err)?;
        Ok(Self { inner, source })
    }

    fn read(&self, py: Python<'_>, splits: &Bound<'_, PyAny>) -> PyResult<PyGlobalIndexResult> {
        let splits = full_text_splits_from_python(splits)?;
        let snapshot = self.source.snapshot(py, self.source.config.snapshot())?;
        let snapshot = match (snapshot, splits.first()) {
            (None, Some(SearchScanSplit::PrimaryKey { data_split, .. })) => {
                let id = data_split.snapshot_id();
                if id == 0 || !splits.iter().all(|split| {
                    matches!(split, SearchScanSplit::PrimaryKey { data_split, .. } if data_split.snapshot_id() == id)
                }) {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "Primary-key search splits must share a captured snapshot",
                    ));
                }
                let manager = self.source.table.snapshot_manager();
                Some(crate::catalog::execute(py, manager.get_snapshot(id))?)
            }
            (snapshot, _) => snapshot.map(|s| s.inner),
        };
        let inner = FullTextScanPlan::new(snapshot, splits).map_err(to_py_err)?;
        self.read_plan(py, &PyFullTextScanPlan { inner }, None)
    }

    #[pyo3(signature=(plan, executor=None))]
    fn read_plan(
        &self,
        py: Python<'_>,
        plan: &PyFullTextScanPlan,
        executor: Option<Py<PyAny>>,
    ) -> PyResult<PyGlobalIndexResult> {
        crate::search_task::run_search(
            py,
            executor,
            || self.source.py_table(),
            |executor| match executor {
                None => runtime().block_on(self.inner.read(plan.inner.clone())),
                Some(executor) => {
                    runtime().block_on(paimon::table::internal::read_full_text_with_executor(
                        &self.inner,
                        plan.inner.clone(),
                        executor,
                    ))
                }
            },
        )
        .map(PyGlobalIndexResult::new)
    }
}
