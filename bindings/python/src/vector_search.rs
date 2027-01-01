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

use paimon::spec::Predicate;
use paimon::table::internal::plan_vector_with_partitions;
use paimon::table::{
    BatchVectorRead, HybridSearchRouteBuilder, Table, VectorDistanceRange, VectorRead, VectorScan,
    VectorScanPlan, VectorSearchBuilder,
};
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyTuple;

use crate::error::to_py_err;
use crate::global_index_result::PyGlobalIndexResult;
use crate::predicate::{partition_predicate, table_predicate};
use crate::search_plan::{vector_splits_from_python, vector_splits_to_python};
use crate::search_state::{SearchPickle, SearchSource};
use crate::snapshot::PySnapshot;
use paimon::table::internal::VectorSearchState;

fn build_distance_range(
    min_distance: Option<f64>,
    max_distance: Option<f64>,
) -> PyResult<VectorDistanceRange> {
    match (min_distance, max_distance) {
        (Some(min), Some(max)) => VectorDistanceRange::closed(min, max).map_err(to_py_err),
        (Some(min), None) => VectorDistanceRange::at_least(min).map_err(to_py_err),
        (None, Some(max)) => VectorDistanceRange::at_most(max).map_err(to_py_err),
        (None, None) => Err(PyValueError::new_err(
            "At least one of min_distance or max_distance is required",
        )),
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
enum VectorScanState {
    Single(VectorSearchState),
    Batch(SearchConfig),
}

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct SearchConfig {
    snapshot: Option<paimon::table::ReadSnapshot>,
    column: Option<String>,
    limit: Option<usize>,
    distance_range: Option<VectorDistanceRange>,
    options: Vec<HashMap<String, String>>,
    filters: Vec<Predicate>,
    partition_filters: Vec<Predicate>,
}

impl SearchConfig {
    fn batch<'a>(
        &self,
        table: &'a Table,
    ) -> paimon::Result<paimon::table::BatchVectorSearchBuilder<'a>> {
        let mut builder = table.new_batch_vector_search_builder();
        if let Some(snapshot) = &self.snapshot {
            builder.with_snapshot(snapshot.snapshot());
        }
        if let Some(column) = &self.column {
            builder.with_vector_column(column);
        }
        if let Some(limit) = self.limit {
            builder.with_limit(limit);
        }
        if let Some(range) = self.distance_range {
            builder.with_distance_range(range);
        }
        for options in &self.options {
            builder.with_options(options.clone());
        }
        for filter in &self.filters {
            builder.with_filter(filter.clone());
        }
        for filter in &self.partition_filters {
            builder.with_partition_filter(filter.clone())?;
        }
        Ok(builder)
    }
}

#[pyclass(name = "VectorSearchBuilder", module = "pypaimon_rust")]
pub struct PyVectorSearchBuilder {
    table: Arc<Table>,
    origin: Arc<crate::table::Origin>,
    inner: VectorSearchBuilder<'static>,
}

impl PyVectorSearchBuilder {
    pub(crate) fn new(
        table: Arc<Table>,
        origin: Arc<crate::table::Origin>,
        snapshot: Option<&paimon::table::ReadSnapshot>,
    ) -> Self {
        let mut inner = table.new_vector_search_builder().into_owned();
        if let Some(head) = snapshot {
            inner.with_snapshot(head.snapshot());
        }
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
            inner: route.vector_search_builder().map_err(to_py_err)?,
        })
    }
}

#[pymethods]
impl PyVectorSearchBuilder {
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<SearchPickle> {
        let builder = slf.borrow();
        SearchSource::new(
            &builder.table,
            &builder.origin,
            VectorSearchState::capture(&builder.inner, false),
        )
        .reduce(slf.get_type())
    }

    #[staticmethod]
    fn _restore(table: &crate::table::PyTable, state: &[u8]) -> PyResult<Self> {
        let source: SearchSource<VectorSearchState> = SearchSource::restore(table, state)?;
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

    fn with_vector_column(mut slf: PyRefMut<'_, Self>, name: String) -> PyRefMut<'_, Self> {
        slf.inner.with_vector_column(&name);
        slf
    }
    fn with_limit(mut slf: PyRefMut<'_, Self>, limit: usize) -> PyRefMut<'_, Self> {
        slf.inner.with_limit(limit);
        slf
    }
    #[pyo3(signature = (min_distance=None, max_distance=None))]
    fn with_distance_range<'py>(
        mut slf: PyRefMut<'py, Self>,
        min_distance: Option<f64>,
        max_distance: Option<f64>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let range = build_distance_range(min_distance, max_distance)?;
        slf.inner.with_distance_range(range);
        Ok(slf)
    }
    fn with_query_vector(mut slf: PyRefMut<'_, Self>, vector: Vec<f32>) -> PyRefMut<'_, Self> {
        slf.inner.with_query_vector(vector);
        slf
    }
    /// Rank each row's embedding list with cosine MaxSim for a query matrix.
    fn with_multi_vector(
        mut slf: PyRefMut<'_, Self>,
        vectors: Vec<Vec<f32>>,
    ) -> PyRefMut<'_, Self> {
        slf.inner.with_multi_vector(vectors);
        slf
    }

    #[pyo3(signature = (key, value))]
    fn with_option(
        slf: PyRefMut<'_, Self>,
        key: String,
        value: Option<String>,
    ) -> PyRefMut<'_, Self> {
        Self::with_options(slf, HashMap::from([(key, value)]))
    }
    fn with_options(
        mut slf: PyRefMut<'_, Self>,
        options: HashMap<String, Option<String>>,
    ) -> PyRefMut<'_, Self> {
        let mut values = HashMap::new();
        for (key, value) in options {
            if let Some(value) = value {
                values.insert(key, value);
            } else {
                slf.inner.without_option(&key);
            }
        }
        slf.inner.with_options(values);
        slf
    }
    fn with_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let predicate = table_predicate(predicate, slf.table.schema(), true)?;
        slf.inner.with_filter(predicate);
        Ok(slf)
    }
    fn with_partition_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let predicate = partition_predicate(predicate, slf.table.schema())?;
        slf.inner
            .with_partition_filter(predicate)
            .map_err(to_py_err)?;
        Ok(slf)
    }
    fn is_primary_key_search(&self) -> bool {
        self.inner.is_primary_key_search()
    }

    fn new_vector_search_scan(&self) -> PyResult<PyVectorScan> {
        let inner = self.inner.new_scan().map_err(to_py_err)?;
        Ok(PyVectorScan {
            inner,
            source: SearchSource::new(
                &self.table,
                &self.origin,
                VectorScanState::Single(VectorSearchState::capture(&self.inner, true)),
            ),
        })
    }
    fn new_vector_search_read(&self) -> PyResult<PyVectorRead> {
        let inner = self.inner.new_read().map_err(to_py_err)?;
        Ok(PyVectorRead {
            inner,
            source: SearchSource::new(
                &self.table,
                &self.origin,
                VectorSearchState::capture(&self.inner, false),
            ),
        })
    }
    pub(crate) fn execute(&self, py: Python<'_>) -> PyResult<PyGlobalIndexResult> {
        let results = py
            .detach(|| runtime().block_on(self.inner.execute()))
            .map_err(to_py_err)?;
        Ok(PyGlobalIndexResult::new(results))
    }
}

#[pyclass(name = "BatchVectorSearchBuilder", module = "pypaimon_rust")]
pub struct PyBatchVectorSearchBuilder {
    table: Arc<Table>,
    origin: Arc<crate::table::Origin>,
    config: SearchConfig,
    query: Option<Vec<Vec<f32>>>,
}

impl PyBatchVectorSearchBuilder {
    pub(crate) fn new(
        table: Arc<Table>,
        origin: Arc<crate::table::Origin>,
        snapshot: Option<&paimon::table::ReadSnapshot>,
    ) -> Self {
        Self {
            table,
            origin,
            config: SearchConfig {
                snapshot: snapshot.cloned(),
                ..Default::default()
            },
            query: None,
        }
    }
}

#[pymethods]
impl PyBatchVectorSearchBuilder {
    #[pyo3(signature = (snapshot))]
    fn with_snapshot<'py>(
        mut slf: PyRefMut<'py, Self>,
        snapshot: Option<&PySnapshot>,
    ) -> PyRefMut<'py, Self> {
        let snapshot = snapshot.map(|s| &s.inner);
        slf.config.snapshot = Some(paimon::table::ReadSnapshot::new(snapshot));
        slf
    }

    fn with_vector_column(mut slf: PyRefMut<'_, Self>, name: String) -> PyRefMut<'_, Self> {
        slf.config.column = Some(name);
        slf
    }
    fn with_limit(mut slf: PyRefMut<'_, Self>, limit: usize) -> PyRefMut<'_, Self> {
        slf.config.limit = Some(limit);
        slf
    }
    #[pyo3(signature = (min_distance=None, max_distance=None))]
    fn with_distance_range<'py>(
        mut slf: PyRefMut<'py, Self>,
        min_distance: Option<f64>,
        max_distance: Option<f64>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let range = build_distance_range(min_distance, max_distance)?;
        slf.config.distance_range = Some(range);
        Ok(slf)
    }
    fn with_query_vectors(
        mut slf: PyRefMut<'_, Self>,
        vectors: Vec<Vec<f32>>,
    ) -> PyRefMut<'_, Self> {
        slf.query = Some(vectors);
        slf
    }
    fn with_option(mut slf: PyRefMut<'_, Self>, key: String, value: String) -> PyRefMut<'_, Self> {
        slf.config.options.push(HashMap::from([(key, value)]));
        slf
    }
    fn with_options(
        mut slf: PyRefMut<'_, Self>,
        options: HashMap<String, String>,
    ) -> PyRefMut<'_, Self> {
        slf.config.options.push(options);
        slf
    }
    fn with_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let predicate = table_predicate(predicate, slf.table.schema(), true)?;
        slf.config.filters.push(predicate);
        Ok(slf)
    }
    fn with_partition_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let predicate = partition_predicate(predicate, slf.table.schema())?;
        slf.config
            .batch(&slf.table)
            .map_err(to_py_err)?
            .with_partition_filter(predicate.clone())
            .map_err(to_py_err)?;
        slf.config.partition_filters.push(predicate);
        Ok(slf)
    }
    fn is_primary_key_search(&self) -> PyResult<bool> {
        Ok(self
            .config
            .batch(&self.table)
            .map_err(to_py_err)?
            .is_primary_key_search())
    }

    fn new_vector_search_scan(&self) -> PyResult<PyVectorScan> {
        let inner = self
            .config
            .batch(&self.table)
            .map_err(to_py_err)?
            .new_scan()
            .map_err(to_py_err)?;
        Ok(PyVectorScan {
            inner,
            source: SearchSource::new(
                &self.table,
                &self.origin,
                VectorScanState::Batch(self.config.clone()),
            ),
        })
    }
    fn new_batch_vector_search_read(&self) -> PyResult<PyBatchVectorRead> {
        let mut builder = self.config.batch(&self.table).map_err(to_py_err)?;
        if let Some(query) = &self.query {
            builder.with_query_vectors(query.clone());
        }
        let inner = builder.new_read().map_err(to_py_err)?;
        Ok(PyBatchVectorRead {
            inner,
            source: SearchSource::new(
                &self.table,
                &self.origin,
                (self.config.clone(), self.query.clone().unwrap_or_default()),
            ),
        })
    }
    fn execute(&self, py: Python<'_>) -> PyResult<Vec<PyGlobalIndexResult>> {
        let mut builder = self.config.batch(&self.table).map_err(to_py_err)?;
        if let Some(query) = &self.query {
            builder.with_query_vectors(query.clone());
        }
        let results = py
            .detach(|| runtime().block_on(builder.execute()))
            .map_err(to_py_err)?;
        Ok(results.into_iter().map(PyGlobalIndexResult::new).collect())
    }
}

#[pyclass(name = "VectorScan", module = "pypaimon_rust")]
pub struct PyVectorScan {
    source: SearchSource<VectorScanState>,
    inner: VectorScan,
}

#[pymethods]
impl PyVectorScan {
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<SearchPickle> {
        slf.borrow().source.reduce(slf.get_type())
    }

    #[staticmethod]
    fn _restore(table: &crate::table::PyTable, state: &[u8]) -> PyResult<Self> {
        let source: SearchSource<VectorScanState> = SearchSource::restore(table, state)?;
        let inner = (match &source.config {
            VectorScanState::Single(request) => request.bind(&source.table).new_scan(),
            VectorScanState::Batch(request) => {
                request.batch(&source.table).map_err(to_py_err)?.new_scan()
            }
        })
        .map_err(to_py_err)?;
        Ok(Self { inner, source })
    }

    fn scan(&self, py: Python<'_>) -> PyResult<PyVectorScanPlan> {
        let inner = py
            .detach(|| runtime().block_on(plan_vector_with_partitions(&self.inner)))
            .map_err(to_py_err)?;
        Ok(PyVectorScanPlan {
            inner,
            sources: None,
        })
    }
}

#[pyclass(name = "VectorScanPlan", module = "pypaimon_rust")]
pub struct PyVectorScanPlan {
    inner: VectorScanPlan,
    // Preserve the original frozen sources when overlap changes the plan-wide coverage.
    sources: Option<Py<PyTuple>>,
}

#[pymethods]
impl PyVectorScanPlan {
    #[new]
    #[pyo3(signature = (splits, snapshot=None, *, scalar_prefilter_ranges=None))]
    fn new(
        splits: &Bound<'_, PyAny>,
        snapshot: Option<&PySnapshot>,
        scalar_prefilter_ranges: Option<Vec<(i64, i64)>>,
    ) -> PyResult<Self> {
        use crate::search_plan::{split_iter, PyRawVectorSearchSplit};
        use paimon::table::SearchScanSplit;

        let original = PyTuple::new(
            splits.py(),
            split_iter(splits)?.collect::<PyResult<Vec<_>>>()?,
        )?;
        let splits = vector_splits_from_python(original.as_any())?;
        if snapshot.is_none() && matches!(splits.first(), Some(SearchScanSplit::PrimaryKey { .. }))
        {
            return Err(PyValueError::new_err(
                "Primary-key vector search requires a captured plan. Use read_plan() or read_batch_plan().",
            ));
        }
        let mut inner =
            VectorScanPlan::new(snapshot.map(|s| s.inner.clone()), splits).map_err(to_py_err)?;
        let mut sources = None;
        if let Some(ranges) = scalar_prefilter_ranges {
            inner = inner.with_scalar_prefilter_ranges(crate::search_plan::ranges(ranges)?);
        } else {
            let raw: Vec<_> = original
                .iter()
                .filter_map(|s| s.cast_into::<PyRawVectorSearchSplit>().ok())
                .collect();
            if raw.iter().any(|s| !s.get().scalar_only.is_empty()) {
                let scalar =
                    paimon::table::internal::merge_scalar_only_ranges(raw.iter().map(|s| {
                        let split = s.get();
                        let SearchScanSplit::Raw { row_ranges, .. } = &split.inner else {
                            unreachable!()
                        };
                        (row_ranges.as_slice(), split.scalar_only.as_slice())
                    }));
                inner = inner.with_scalar_prefilter_ranges(scalar);
                sources = Some(original.unbind());
            }
        }
        Ok(Self { inner, sources })
    }

    fn scalar_prefilter_ranges(&self) -> Vec<(i64, i64)> {
        crate::search_plan::range_values(self.inner.scalar_prefilter_ranges())
    }

    fn snapshot(&self) -> Option<PySnapshot> {
        self.inner.snapshot().cloned().map(PySnapshot::new)
    }

    fn splits(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        if let Some(sources) = &self.sources {
            return Ok(sources.bind(py).iter().map(Bound::unbind).collect());
        }
        vector_splits_to_python(
            py,
            self.inner.splits(),
            self.inner.scalar_prefilter_ranges(),
        )
    }

    #[staticmethod]
    fn _from_json(value: &str) -> PyResult<Self> {
        let inner = serde_json::from_str(value).map_err(|error| {
            PyValueError::new_err(format!("Invalid vector search plan: {error}"))
        })?;
        Ok(Self {
            inner,
            sources: None,
        })
    }

    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, Py<PyTuple>)> {
        let plan = slf.borrow();
        if let Some(sources) = &plan.sources {
            let args = (sources.bind(slf.py()), plan.snapshot()).into_pyobject(slf.py())?;
            return Ok((slf.get_type().into_any().unbind(), args.unbind()));
        }
        let value = serde_json::to_string(&plan.inner).map_err(|error| {
            PyValueError::new_err(format!("Cannot serialize vector search plan: {error}"))
        })?;
        let restore = slf.get_type().getattr("_from_json")?.unbind();
        Ok((restore, (value,).into_pyobject(slf.py())?.unbind()))
    }
}

#[pyclass(name = "VectorRead", module = "pypaimon_rust")]
pub struct PyVectorRead {
    source: SearchSource<VectorSearchState>,
    inner: VectorRead,
}

#[pymethods]
impl PyVectorRead {
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<SearchPickle> {
        slf.borrow().source.reduce(slf.get_type())
    }

    #[staticmethod]
    fn _restore(table: &crate::table::PyTable, state: &[u8]) -> PyResult<Self> {
        let source: SearchSource<VectorSearchState> = SearchSource::restore(table, state)?;
        let inner = source
            .config
            .bind(&source.table)
            .new_read()
            .map_err(to_py_err)?;
        Ok(Self { inner, source })
    }

    fn read(&self, py: Python<'_>, splits: &Bound<'_, PyAny>) -> PyResult<PyGlobalIndexResult> {
        let snapshot = self.source.snapshot(py, self.source.config.snapshot())?;
        let plan = PyVectorScanPlan::new(splits, snapshot.as_ref(), None)?;
        self.read_plan(py, &plan, None)
    }

    #[pyo3(signature=(plan, executor=None))]
    fn read_plan(
        &self,
        py: Python<'_>,
        plan: &PyVectorScanPlan,
        executor: Option<Py<PyAny>>,
    ) -> PyResult<PyGlobalIndexResult> {
        crate::search_task::run_search(
            py,
            executor,
            || self.source.py_table(),
            |executor| match executor {
                None => runtime().block_on(self.inner.read(plan.inner.clone())),
                Some(executor) => {
                    runtime().block_on(paimon::table::internal::read_vector_with_executor(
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

#[pyclass(name = "BatchVectorRead", module = "pypaimon_rust")]
pub struct PyBatchVectorRead {
    source: SearchSource<(SearchConfig, Vec<Vec<f32>>)>,
    inner: BatchVectorRead,
}

#[pymethods]
impl PyBatchVectorRead {
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<SearchPickle> {
        slf.borrow().source.reduce(slf.get_type())
    }

    #[staticmethod]
    fn _restore(table: &crate::table::PyTable, state: &[u8]) -> PyResult<Self> {
        let source: SearchSource<(SearchConfig, Vec<Vec<f32>>)> =
            SearchSource::restore(table, state)?;
        let inner = (source
            .config
            .0
            .batch(&source.table)
            .map_err(to_py_err)?
            .with_query_vectors(source.config.1.clone())
            .new_read())
        .map_err(to_py_err)?;
        Ok(Self { inner, source })
    }

    fn read_batch(
        &self,
        py: Python<'_>,
        splits: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<PyGlobalIndexResult>> {
        let snapshot = self
            .source
            .snapshot(py, self.source.config.0.snapshot.as_ref())?;
        let plan = PyVectorScanPlan::new(splits, snapshot.as_ref(), None)?;
        self.read_batch_plan(py, &plan, None)
    }

    #[pyo3(signature=(plan, executor=None))]
    fn read_batch_plan(
        &self,
        py: Python<'_>,
        plan: &PyVectorScanPlan,
        executor: Option<Py<PyAny>>,
    ) -> PyResult<Vec<PyGlobalIndexResult>> {
        crate::search_task::run_search(
            py,
            executor,
            || self.source.py_table(),
            |executor| match executor {
                None => runtime().block_on(self.inner.read(plan.inner.clone())),
                Some(executor) => {
                    runtime().block_on(paimon::table::internal::read_batch_vector_with_executor(
                        &self.inner,
                        plan.inner.clone(),
                        executor,
                    ))
                }
            },
        )
        .map(|results| results.into_iter().map(PyGlobalIndexResult::new).collect())
    }
}

#[cfg(test)]
mod source_plan_tests {
    use super::*;
    use crate::search_plan::*;
    use paimon::spec::{BinaryRow, CommitKind, GlobalIndexMeta, IndexFileMeta, Snapshot};
    use paimon::table::{DataSplit, RowRange, SearchScanSplit};
    use pyo3::types::{PyBytes, PyList, PyModule};

    fn snapshot() -> Snapshot {
        Snapshot::builder()
            .version(3)
            .id(7)
            .schema_id(2)
            .base_manifest_list("base".into())
            .delta_manifest_list("delta".into())
            .commit_user("test".into())
            .commit_identifier(1)
            .commit_kind(CommitKind::APPEND)
            .time_millis(0)
            .next_row_id(Some(10))
            .build()
    }

    fn index_file() -> IndexFileMeta {
        IndexFileMeta {
            index_type: "lucene-vector".into(),
            file_name: "index-1".into(),
            file_size: 1024,
            row_count: 10,
            deletion_vectors_ranges: None,
            external_path: Some("s3://bucket/index-1".into()),
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 0,
                row_range_end: 9,
                index_field_id: 2,
                extra_field_ids: Some(vec![3]),
                index_meta: Some(vec![1, 2, 3]),
                source_meta: None,
            }),
        }
    }

    fn module(py: Python<'_>) -> Bound<'_, PyModule> {
        // Initialize the actual binding module in this embedded interpreter.
        // This exercises class registration and pickle names without installing
        // an extension into the PyPaimon test environment.
        let package = PyModule::new(py, "pypaimon_rust").unwrap();
        crate::pypaimon_rust(py, &package).unwrap();
        py.import("sys")
            .unwrap()
            .getattr("modules")
            .unwrap()
            .set_item("pypaimon_rust", &package)
            .unwrap();
        package
    }

    #[test]
    fn source_metadata_reuses_java_index_and_split_codecs() {
        Python::attach(|py| {
            let module = module(py);
            let data_split = DataSplit::builder()
                .with_snapshot(7)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path("file:/tmp/bucket-0".into())
                .with_total_buckets(1)
                .with_data_files(vec![])
                .build()
                .unwrap();
            let sources = vec![
                SearchScanSplit::Index {
                    column: "embedding".into(),
                    row_range: RowRange::new(0, 9),
                    index_files: vec![index_file()],
                    scalar_index_files: vec![],
                },
                SearchScanSplit::Raw {
                    row_ranges: vec![RowRange::new(2, 4)],
                    scalar_index_files: vec![index_file()],
                    index_type: Some("lucene-vector".into()),
                },
                SearchScanSplit::PrimaryKey {
                    data_split: data_split.clone(),
                    payloads: vec![index_file()],
                    uncovered_data_files: vec!["data-1.parquet".into()],
                    row_ranges_by_file: HashMap::from([(
                        "data-1.parquet".into(),
                        vec![RowRange::new(1, 2)],
                    )]),
                },
            ];
            let locals = pyo3::types::PyDict::new(py);
            locals.set_item("sdk", &module).unwrap();
            locals
                .set_item("snapshot", PySnapshot::new(snapshot()))
                .unwrap();
            locals
                .set_item(
                    "index_bytes",
                    PyBytes::new(py, &index_file().to_serialized_row_data().unwrap()),
                )
                .unwrap();
            locals
                .set_item(
                    "split_bytes",
                    PyBytes::new(py, &data_split.serialize_split_v1().unwrap()),
                )
                .unwrap();
            for full_text in [false, true] {
                let objects = if full_text {
                    full_text_splits_to_python(py, &sources).unwrap()
                } else {
                    vector_splits_to_python(py, &sources, &[]).unwrap()
                };
                let values = PyList::new(py, &objects).unwrap();
                let restored = if full_text {
                    full_text_splits_from_python(values.as_any()).unwrap()
                } else {
                    vector_splits_from_python(values.as_any()).unwrap()
                };
                assert_eq!(
                    serde_json::to_value(restored).unwrap(),
                    serde_json::to_value(&sources).unwrap()
                );
                locals.set_item("sources", values).unwrap();
                locals.set_item("full_text", full_text).unwrap();
                py.run(
                    cr#"
import pickle
cls = sdk.FullTextScanPlan if full_text else sdk.VectorScanPlan
pk_cls = sdk.PrimaryKeyFullTextSearchSplit if full_text else sdk.PrimaryKeyVectorSearchSplit
for source in sources:
    copied = pickle.loads(pickle.dumps(source))
    assert type(copied) is type(source)
    assert copied._serialize() == source._serialize()
meta = sdk.IndexFileMeta._deserialize(index_bytes)
assert meta.file_name() == 'index-1'
assert pickle.loads(pickle.dumps(meta))._serialize() == index_bytes
pk = sources[2]
assert pk.data_split().serialize() == split_bytes
rebuilt = pk_cls(pk.data_split(), pk.payloads(), pk.uncovered_data_files(), pk.row_ranges_by_file())
plan = cls([rebuilt], snapshot)
restored = pickle.loads(pickle.dumps(plan))
assert restored.snapshot().id == 7
assert restored.splits()[0].data_split().serialize() == split_bytes
assert restored.splits()[0].payloads()[0]._serialize() == index_bytes
assert restored.splits()[0].row_ranges_by_file() == {'data-1.parquet': [(1, 2)]}
"#,
                    Some(&locals),
                    Some(&locals),
                )
                .unwrap();
            }
        });
    }

    #[test]
    fn python_source_plan_constructors_capture_typed_snapshot_and_splits() {
        Python::attach(|py| {
            let locals = pyo3::types::PyDict::new(py);
            locals.set_item("sdk", module(py)).unwrap();
            locals
                .set_item("snapshot", PySnapshot::new(snapshot()))
                .unwrap();
            locals
                .set_item(
                    "meta",
                    PyIndexFileMeta {
                        inner: index_file(),
                    },
                )
                .unwrap();
            py.run(cr#"
import pickle
for cls, raw_cls, indexed in (
    (sdk.VectorScanPlan, sdk.RawVectorSearchSplit, sdk.IndexVectorSearchSplit(0, 9, [meta])),
    (sdk.FullTextScanPlan, sdk.RawFullTextSearchSplit, sdk.IndexFullTextSearchSplit('body', 0, 9, [meta])),
):
    ranges = [(2, 4)]
    raw = raw_cls(ranges)
    sources = [indexed, raw]
    plan = cls(sources, snapshot)
    sources.clear()
    ranges.clear()
    assert plan.snapshot().id == 7
    assert len(plan.splits()) == 2
    assert plan.splits()[1].row_ranges() == [(2, 4)]
    plan.splits().clear()
    assert len(plan.splits()) == 2
    assert len(cls(tuple(plan.splits()), snapshot).splits()) == 2
    assert len(cls(iter(plan.splits()), snapshot).splits()) == 2
    restored = pickle.loads(pickle.dumps(plan))
    assert restored.snapshot()._to_json() == snapshot._to_json()
    assert restored.splits()[0].row_range_start() == 0
    assert restored.splits()[1].row_ranges() == [(2, 4)]
    assert not hasattr(plan, 'metadata')
    empty = cls([])
    assert empty.snapshot() is None and empty.splits() == []
    assert pickle.loads(pickle.dumps(empty)).snapshot() is None
"#, Some(&locals), Some(&locals)).unwrap();
        });
    }

    #[test]
    fn source_plan_constructors_reject_wire_values_and_wrong_source_types() {
        Python::attach(|py| {
            let locals = pyo3::types::PyDict::new(py);
            locals.set_item("sdk", module(py)).unwrap();
            locals
                .set_item("snapshot", PySnapshot::new(snapshot()))
                .unwrap();
            py.run(
                cr#"
from collections import UserDict

def rejects(error, fn, *args):
    try:
        fn(*args)
    except error:
        return
    raise AssertionError('Invalid source input was accepted')
for cls, raw_cls, wrong_cls in (
    (sdk.VectorScanPlan, sdk.RawVectorSearchSplit, sdk.RawFullTextSearchSplit),
    (sdk.FullTextScanPlan, sdk.RawFullTextSearchSplit, sdk.RawVectorSearchSplit),
):
    rejects(TypeError, cls, '[]', snapshot)
    rejects(TypeError, cls, '', snapshot)
    rejects(TypeError, cls, {}, snapshot)
    rejects(TypeError, cls, UserDict(), snapshot)
    rejects(TypeError, cls, b'', snapshot)
    rejects(TypeError, cls, bytearray(), snapshot)
    rejects(TypeError, cls, [{'kind': 'raw'}], snapshot)
    rejects(TypeError, cls, [wrong_cls([(0, 1)])], snapshot)
    rejects(TypeError, cls, [], '{}')
    rejects(ValueError, cls, [raw_cls([(0, 1)])])
    rejects(ValueError, raw_cls, [(-1, 2)])
    rejects(ValueError, raw_cls, [(2, 1)])
rejects(ValueError, sdk.IndexFileMeta._deserialize, b'bad')
rejects(ValueError, sdk.Split.deserialize, b'bad')
"#,
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn search_builders_expose_only_execute_and_keep_empty_and_invalid_query_semantics() {
        use paimon::catalog::Identifier;
        use paimon::io::FileIOBuilder;
        use paimon::spec::{ArrayType, DataType, FloatType, Schema, TableSchema, VarCharType};

        let schema = Schema::builder()
            .column(
                "embedding",
                DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
            )
            .column("body", DataType::VarChar(VarCharType::string_type()))
            .option("bucket", "-1")
            .option("row-tracking.enabled", "true")
            .option("data-evolution.enabled", "true")
            .option("global-index.enabled", "true")
            .build()
            .unwrap();
        let table = Arc::new(Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "execute_contract"),
            "memory:/execute_contract".into(),
            TableSchema::new(0, &schema),
            None,
        ));
        Python::attach(|py| {
            let locals = pyo3::types::PyDict::new(py);
            locals.set_item("sdk", module(py)).unwrap();
            locals
                .set_item("table", crate::table::PyTable::new(table))
                .unwrap();
            py.run(
                cr#"
for factory, expected in (
    (table.new_vector_search_builder, 'Vector column'),
    (table.new_batch_vector_search_builder, 'Vector column'),
    (table.new_full_text_search_builder, 'Limit must be positive'),
    (table.new_hybrid_search_builder, 'Routes cannot be empty'),
):
    builder = factory()
    assert callable(builder.execute)
    assert not hasattr(builder, 'execute_scored')
    assert not hasattr(builder, 'execute_local')
    assert not hasattr(builder, 'execute_batch_local')
    try:
        builder.execute()
    except Exception as error:
        assert expected in str(error), str(error)
    else:
        raise AssertionError('Unconfigured query was accepted')

single = table.new_vector_search_builder().with_vector_column('embedding').with_query_vector([1., 0.]).with_limit(1)
for factory in (table.new_vector_search_builder, table.new_batch_vector_search_builder, table.new_hybrid_search_builder):
    assert not hasattr(factory(), 'with_vector_index_type')
assert isinstance(single.execute(), sdk.GlobalIndexResult)
assert len(single.execute()) == 0
batch = table.new_batch_vector_search_builder().with_vector_column('embedding').with_query_vectors([[1., 0.], [0., 1.]]).with_limit(1)
results = batch.execute()
assert len(results) == 2 and all(isinstance(result, sdk.GlobalIndexResult) and len(result) == 0 for result in results)
text = table.new_full_text_search_builder().with_query('body', 'needle').with_limit(1)
assert isinstance(text.execute(), sdk.GlobalIndexResult) and len(text.execute()) == 0
hybrid = table.new_hybrid_search_builder().add_vector_route('embedding', [1., 0.], 1).add_full_text_route('body', 'needle', 1).with_limit(1)
assert isinstance(hybrid.execute(), sdk.GlobalIndexResult) and len(hybrid.execute()) == 0
try:
    batch.with_query_vectors([]).execute()
except Exception as error:
    assert 'Query vectors' in str(error), str(error)
else:
    raise AssertionError('Empty batch query was accepted')
"#,
                Some(&locals),
                Some(&locals),
            ).unwrap();
        });
    }
}
