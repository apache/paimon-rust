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

//! Parameter and commit-message wrappers for the core global-index builder.

use std::collections::HashMap;
use std::sync::Arc;

use paimon::spec::Predicate;
use paimon::table::{
    GlobalIndexBuildBuilder, GlobalIndexBuildPlan, GlobalIndexBuildShard, GlobalIndexDropBuilder,
    Table,
};
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

use crate::error::to_py_err;
use crate::predicate::dict_to_table_predicate;
use crate::write::{MessageOrigin, PyCommitMessage};

enum PyIndexColumns {
    Column(String),
    Columns(Vec<String>),
}

#[pyclass(name = "GlobalIndexBuildPlan", module = "pypaimon_rust", frozen)]
pub struct PyGlobalIndexBuildPlan {
    inner: GlobalIndexBuildPlan,
}

#[pyclass(name = "GlobalIndexBuildShard", module = "pypaimon_rust", frozen)]
pub struct PyGlobalIndexBuildShard {
    inner: GlobalIndexBuildShard,
}

// Runtime handles stay in the worker's Table; pickle carries domain metadata.
macro_rules! build_plan_pickle {
    ($class:ident, { $($methods:item)* }) => {
        #[pymethods]
        impl $class {
            $($methods)*

            fn _serialize<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
                let bytes = serde_json::to_vec(&self.inner)
                    .map_err(|error| PyValueError::new_err(error.to_string()))?;
                Ok(PyBytes::new(py, &bytes))
            }

            #[staticmethod]
            fn _deserialize(state: &Bound<'_, PyBytes>) -> PyResult<Self> {
                serde_json::from_slice(state.as_bytes())
                    .map(|inner| Self { inner })
                    .map_err(|error| {
                        PyValueError::new_err(format!(
                            "Invalid global index build metadata: {error}"
                        ))
                    })
            }

            fn __reduce__<'py>(
                slf: &Bound<'py, Self>,
                py: Python<'py>,
            ) -> PyResult<(Py<PyAny>, (Py<PyBytes>,))> {
                let bytes = slf.borrow()._serialize(py)?.unbind();
                Ok((slf.get_type().getattr("_deserialize")?.unbind(), (bytes,)))
            }
        }
    };
}

build_plan_pickle!(PyGlobalIndexBuildPlan, {
    fn snapshot_id(&self) -> Option<i64> {
        self.inner.snapshot_id()
    }

    fn shards(&self) -> Vec<PyGlobalIndexBuildShard> {
        self.inner
            .shards()
            .into_iter()
            .map(|inner| PyGlobalIndexBuildShard { inner })
            .collect()
    }

    fn replacement_messages(&self) -> PyResult<Vec<PyCommitMessage>> {
        let (location, schema) = paimon::table::internal::index_build_source(&self.inner);
        Ok(MessageOrigin::from_schema(location, schema)?.wrap(self.inner.replacement_messages()))
    }
});

build_plan_pickle!(PyGlobalIndexBuildShard, {
    fn snapshot_id(&self) -> i64 {
        self.inner.snapshot_id()
    }

    fn row_range(&self) -> (i64, i64) {
        let range = self.inner.row_range();
        (range.from(), range.to())
    }
});

#[pyclass(name = "GlobalIndexBuildBuilder", module = "pypaimon_rust")]
pub struct PyGlobalIndexBuildBuilder {
    table: Arc<Table>,
    columns: Option<PyIndexColumns>,
    index_type: String,
    options: HashMap<String, String>,
    partition_filters: Vec<Predicate>,
}

impl PyGlobalIndexBuildBuilder {
    pub(crate) fn new(table: Arc<Table>) -> Self {
        Self {
            table,
            columns: None,
            index_type: "btree".into(),
            options: HashMap::new(),
            partition_filters: vec![],
        }
    }

    fn builder(&self) -> paimon::Result<GlobalIndexBuildBuilder<'_>> {
        let mut builder = self.table.new_global_index_build_builder();
        match &self.columns {
            Some(PyIndexColumns::Column(column)) => {
                builder.with_index_column(column);
            }
            Some(PyIndexColumns::Columns(columns)) => {
                builder.with_index_columns(&columns.iter().map(String::as_str).collect::<Vec<_>>());
            }
            None => {}
        }
        builder
            .with_index_type(&self.index_type)
            .with_options(self.options.clone());
        for filter in &self.partition_filters {
            builder.with_partition_filter(filter.clone())?;
        }
        Ok(builder)
    }
}

/// Parameter transport for metadata-only index drops; planning stays in core.
#[pyclass(name = "GlobalIndexDropBuilder", module = "pypaimon_rust")]
pub struct PyGlobalIndexDropBuilder {
    table: Arc<Table>,
    columns: Option<PyIndexColumns>,
    index_type: String,
    partition_filters: Vec<Predicate>,
    dry_run: bool,
}

impl PyGlobalIndexDropBuilder {
    pub(crate) fn new(table: Arc<Table>) -> Self {
        Self {
            table,
            columns: None,
            index_type: "btree".into(),
            partition_filters: vec![],
            dry_run: false,
        }
    }

    fn builder(&self) -> paimon::Result<GlobalIndexDropBuilder<'_>> {
        let mut builder = self.table.new_global_index_drop_builder();
        match &self.columns {
            Some(PyIndexColumns::Column(column)) => {
                builder.with_index_column(column);
            }
            Some(PyIndexColumns::Columns(columns)) => {
                builder.with_index_columns(&columns.iter().map(String::as_str).collect::<Vec<_>>());
            }
            None => {}
        }
        builder
            .with_index_type(&self.index_type)
            .with_dry_run(self.dry_run);
        for filter in &self.partition_filters {
            builder.with_partition_filter(filter.clone())?;
        }
        Ok(builder)
    }
}

#[pymethods]
impl PyGlobalIndexDropBuilder {
    #[staticmethod]
    fn supports_index_type(index_type: &str) -> bool {
        GlobalIndexDropBuilder::supports_index_type(index_type)
    }

    fn with_index_columns(mut slf: PyRefMut<'_, Self>, columns: Vec<String>) -> PyRefMut<'_, Self> {
        slf.columns = Some(PyIndexColumns::Columns(columns));
        slf
    }

    fn with_index_column(mut slf: PyRefMut<'_, Self>, column: String) -> PyRefMut<'_, Self> {
        slf.columns = Some(PyIndexColumns::Column(column));
        slf
    }

    fn with_index_type(mut slf: PyRefMut<'_, Self>, index_type: String) -> PyRefMut<'_, Self> {
        slf.index_type = index_type;
        slf
    }

    fn with_dry_run(mut slf: PyRefMut<'_, Self>, dry_run: bool) -> PyRefMut<'_, Self> {
        slf.dry_run = dry_run;
        slf
    }

    fn with_partition_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: &Bound<'_, PyDict>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let filter = dict_to_table_predicate(predicate, slf.table.schema(), true)?;
        let mut builder = slf.builder().map_err(to_py_err)?;
        builder
            .with_partition_filter(filter.clone())
            .map_err(to_py_err)?;
        slf.partition_filters.push(filter);
        Ok(slf)
    }

    fn build(&self, py: Python<'_>) -> PyResult<Vec<PyCommitMessage>> {
        let builder = self.builder().map_err(to_py_err)?;
        let messages = py
            .detach(|| runtime().block_on(builder.build()))
            .map_err(to_py_err)?;
        Ok(MessageOrigin::for_table(&self.table)?.wrap(messages))
    }

    fn execute(&self, py: Python<'_>) -> PyResult<usize> {
        let builder = self.builder().map_err(to_py_err)?;
        py.detach(|| runtime().block_on(builder.execute()))
            .map_err(to_py_err)
    }
}

#[pymethods]
impl PyGlobalIndexBuildBuilder {
    #[staticmethod]
    fn supports_index_type(index_type: &str) -> bool {
        GlobalIndexBuildBuilder::supports_index_type(index_type)
    }

    fn with_index_columns(mut slf: PyRefMut<'_, Self>, columns: Vec<String>) -> PyRefMut<'_, Self> {
        slf.columns = Some(PyIndexColumns::Columns(columns));
        slf
    }

    fn with_index_column(mut slf: PyRefMut<'_, Self>, column: String) -> PyRefMut<'_, Self> {
        slf.columns = Some(PyIndexColumns::Column(column));
        slf
    }

    fn with_index_type(mut slf: PyRefMut<'_, Self>, index_type: String) -> PyRefMut<'_, Self> {
        slf.index_type = index_type;
        slf
    }

    fn with_options(
        mut slf: PyRefMut<'_, Self>,
        options: HashMap<String, String>,
    ) -> PyRefMut<'_, Self> {
        slf.options = options;
        slf
    }

    fn with_partition_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: &Bound<'_, PyDict>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let filter = dict_to_table_predicate(predicate, slf.table.schema(), true)?;
        // Validation and conjunction belong to the core builder.
        let mut builder = slf.builder().map_err(to_py_err)?;
        builder
            .with_partition_filter(filter.clone())
            .map_err(to_py_err)?;
        slf.partition_filters.push(filter);
        Ok(slf)
    }

    fn build(&self, py: Python<'_>) -> PyResult<Vec<PyCommitMessage>> {
        let builder = self.builder().map_err(to_py_err)?;
        let messages = py
            .detach(|| runtime().block_on(builder.build()))
            .map_err(to_py_err)?;
        Ok(MessageOrigin::for_table(&self.table)?.wrap(messages))
    }

    fn plan(&self, py: Python<'_>) -> PyResult<PyGlobalIndexBuildPlan> {
        let builder = self.builder().map_err(to_py_err)?;
        let inner = py
            .detach(|| runtime().block_on(builder.plan()))
            .map_err(to_py_err)?;
        Ok(PyGlobalIndexBuildPlan { inner })
    }

    fn build_shard(
        &self,
        py: Python<'_>,
        shard: &PyGlobalIndexBuildShard,
    ) -> PyResult<Vec<PyCommitMessage>> {
        let builder = self.table.new_global_index_build_builder();
        let messages = py
            .detach(|| runtime().block_on(builder.build_shard(&shard.inner)))
            .map_err(to_py_err)?;
        Ok(MessageOrigin::for_table(&self.table)?.wrap(messages))
    }

    fn append_shards(&self, py: Python<'_>) -> PyResult<usize> {
        let builder = self.builder().map_err(to_py_err)?;
        py.detach(|| runtime().block_on(builder.append_shards()))
            .map_err(to_py_err)
    }

    fn add_fields(&self, py: Python<'_>) -> PyResult<usize> {
        let builder = self.builder().map_err(to_py_err)?;
        py.detach(|| runtime().block_on(builder.add_fields()))
            .map_err(to_py_err)
    }

    fn drop_fields(&self, py: Python<'_>) -> PyResult<usize> {
        let builder = self.builder().map_err(to_py_err)?;
        py.detach(|| runtime().block_on(builder.drop_fields()))
            .map_err(to_py_err)
    }

    fn execute(&self, py: Python<'_>) -> PyResult<usize> {
        let builder = self.builder().map_err(to_py_err)?;
        py.detach(|| runtime().block_on(builder.execute()))
            .map_err(to_py_err)
    }
}
