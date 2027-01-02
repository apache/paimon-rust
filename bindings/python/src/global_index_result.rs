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

use crate::bitmap::PyBitmap;
use crate::error::to_py_err;
use crate::read::{extract_splits, PySplit};
use arrow::array::{Array, ArrayData, Float64Array, Int64Array, UInt64Array};
use arrow::datatypes::DataType;
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use futures::TryStreamExt;
use paimon::table::GlobalIndexResult;
use paimon::table::RowRange;
use paimon::vector_search::ScoredRowIds;
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::OnceLock;

pub(crate) fn decode_bitmap(mut bytes: &[u8]) -> PyResult<roaring::RoaringTreemap> {
    let bitmap = roaring::RoaringTreemap::deserialize_from(&mut bytes)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    if !bytes.is_empty() {
        return Err(PyValueError::new_err("Trailing bytes after row-ID bitmap"));
    }
    Ok(bitmap)
}

type ResultPickle = (
    Py<PyAny>,
    (
        Py<PyBytes>,
        Option<Py<PyGlobalIndexResult>>,
        i64,
        Option<Py<PyBitmap>>,
    ),
);

#[pyclass(name = "GlobalIndexResult", module = "pypaimon_rust", frozen)]
pub struct PyGlobalIndexResult {
    inner: GlobalIndexResult,
    rows: OnceLock<Py<PyBitmap>>,
    scores: OnceLock<HashMap<u64, f32>>,
    // Keep one original score getter, even across chained selections. Like Java,
    // offset shifts the current bitmap and looks scores up in source coordinates.
    source: Option<Py<Self>>,
    offset: i64,
}

impl PyGlobalIndexResult {
    pub(crate) fn new(inner: GlobalIndexResult) -> Self {
        Self {
            inner,
            rows: OnceLock::new(),
            scores: OnceLock::new(),
            source: None,
            offset: 0,
        }
    }

    fn score_lookup(&self) -> PyResult<impl Fn(u64) -> Option<f32> + '_> {
        let source = self.source.as_ref().map_or(self, Py::get);
        let hits = source.inner.row_ids().map_err(to_py_err)?;
        let scores = source.scores.get_or_init(|| {
            hits.row_ids
                .iter()
                .copied()
                .zip(hits.scores.iter().copied())
                .collect()
        });
        Ok(move |id: u64| scores.get(&id.checked_sub_signed(self.offset)?).copied())
    }

    // Keep the ranked vectors until the caller edits the shared bitmap.
    pub(crate) fn current(
        &self,
        default_score: Option<f32>,
    ) -> PyResult<Cow<'_, GlobalIndexResult>> {
        let Some(rows) = self.rows.get() else {
            return Ok(Cow::Borrowed(&self.inner));
        };
        rows.get()
            .edited(|ids| {
                if ids.max().is_some_and(|id| id > i64::MAX as u64) {
                    return Err(PyValueError::new_err("Global row ID exceeds i64"));
                }
                let score = self.score_lookup()?;
                let size = ids.len() as usize;
                let mut hits =
                    ScoredRowIds::new(Vec::with_capacity(size), Vec::with_capacity(size));
                for id in ids {
                    hits.row_ids.push(id);
                    hits.scores.push(score(id).or(default_score).ok_or_else(|| {
                        PyValueError::new_err("Missing score for a selected search row.")
                    })?);
                }
                Ok(Cow::Owned(self.inner.with_scored_row_ids(hits)))
            })
            .unwrap_or(Ok(Cow::Borrowed(&self.inner)))
    }

    fn derived(slf: &Bound<'_, Self>, inner: GlobalIndexResult, shift: i64) -> PyResult<Self> {
        let current = slf.get();
        let source = current
            .source
            .as_ref()
            .map_or_else(|| slf.clone().unbind(), |source| source.clone_ref(slf.py()));
        Ok(Self {
            source: Some(source),
            offset: current
                .offset
                .checked_add(shift)
                .ok_or_else(|| PyValueError::new_err("Row ID offset exceeds int64"))?,
            ..Self::new(inner)
        })
    }
}

type Selection = (Py<PyAny>, Py<PyAny>);
type PySearchPosition = (Py<PyBytes>, i32, String, i64, f32);

#[pymethods]
impl PyGlobalIndexResult {
    #[staticmethod]
    fn from_splits(snapshot_id: Option<i64>, splits: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self::new(GlobalIndexResult::from_splits(
            snapshot_id,
            extract_splits(splits, None)?,
        )))
    }

    #[staticmethod]
    fn from_row_ranges(ranges: Vec<(i64, i64)>) -> PyResult<Self> {
        let ranges = ranges
            .into_iter()
            .map(|(from, to)| {
                if from > to {
                    Err(PyValueError::new_err("row range start must be <= end"))
                } else {
                    Ok(RowRange::new(from, to))
                }
            })
            .collect::<PyResult<Vec<_>>>()?;
        Ok(Self::new(GlobalIndexResult::from_row_ranges(ranges)))
    }

    #[staticmethod]
    fn from_bitmap(bitmap: &[u8]) -> PyResult<Self> {
        GlobalIndexResult::from_bitmap(&decode_bitmap(bitmap)?)
            .map(Self::new)
            .map_err(to_py_err)
    }

    #[staticmethod]
    pub(crate) fn from_scored_row_ids(scores: HashMap<u64, f32>) -> Self {
        Self::new(GlobalIndexResult::from_scored_row_ids(
            ScoredRowIds::from_scored_map(scores),
        ))
    }

    #[staticmethod]
    #[pyo3(signature = (state, source=None, offset=0, rows=None))]
    fn _restore(
        state: &[u8],
        source: Option<Py<Self>>,
        offset: i64,
        rows: Option<Py<PyBitmap>>,
    ) -> PyResult<Self> {
        let inner =
            serde_json::from_slice(state).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(Self {
            rows: rows.map(OnceLock::from).unwrap_or_default(),
            source,
            offset,
            ..Self::new(inner)
        })
    }

    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<ResultPickle> {
        let current = slf.get();
        let bytes =
            serde_json::to_vec(&current.inner).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let source = current
            .source
            .as_ref()
            .map(|value| value.clone_ref(slf.py()));
        Ok((
            slf.get_type().getattr("_restore")?.unbind(),
            (
                PyBytes::new(slf.py(), &bytes).unbind(),
                source,
                current.offset,
                current.rows.get().map(|r| r.clone_ref(slf.py())),
            ),
        ))
    }

    /// Shared scan selection for a batch of scored queries.
    #[staticmethod]
    fn union_row_ids(results: Vec<PyRef<'_, Self>>) -> PyResult<Self> {
        let selections = results
            .iter()
            .map(|r| r.current(None))
            .collect::<PyResult<Vec<_>>>()?;
        GlobalIndexResult::union_row_ids(selections.iter().map(|r| r.as_ref()))
            .map(Self::new)
            .map_err(to_py_err)
    }

    fn or_(&self, other: &Self) -> PyResult<Self> {
        self.current(None)?
            .or(other.current(None)?.as_ref())
            .map(Self::new)
            .map_err(to_py_err)
    }

    fn score_getter(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        Ok(slf.getattr("score")?.unbind())
    }

    fn is_empty(&self) -> bool {
        self.__len__() == 0
    }

    fn is_split_result(&self) -> bool {
        self.inner.is_split_result()
    }

    fn is_scored(&self) -> bool {
        self.inner.row_ids().is_ok() || self.inner.positions().is_ok()
    }

    fn score(&self, row_id: i64) -> PyResult<Option<f32>> {
        let Ok(id) = u64::try_from(row_id) else {
            return Ok(None);
        };
        Ok(self.score_lookup()?(id))
    }

    /// Mutable row IDs shared by all consumers of this result.
    fn results(&self, py: Python<'_>) -> PyResult<Py<PyBitmap>> {
        if let Some(rows) = self.rows.get() {
            return Ok(rows.clone_ref(py));
        }
        let hits = self.inner.row_ids().map_err(to_py_err)?;
        let rows = Py::new(
            py,
            PyBitmap::from_ids(hits.row_ids.iter().copied().collect()),
        )?;
        Ok(self.rows.get_or_init(|| rows).clone_ref(py))
    }

    /// Align each result with a shared physical read. Limit precedes optional score ordering.
    #[staticmethod]
    #[pyo3(signature = (results, row_ids, *, limit=None, sort_by_score=false))]
    fn select_rows(
        py: Python<'_>,
        results: Vec<PyRef<'_, Self>>,
        row_ids: &Bound<'_, PyAny>,
        limit: Option<usize>,
        sort_by_score: bool,
    ) -> PyResult<Vec<Selection>> {
        let data = ArrayData::from_pyarrow_bound(row_ids)?;
        if data.data_type() != &DataType::Int64 || data.null_count() != 0 {
            return Err(PyValueError::new_err("Expected non-null int64 row IDs"));
        }
        let ids = Int64Array::from(data);
        let mut positions = HashMap::with_capacity(ids.len());
        for (index, &id) in ids.values().iter().enumerate() {
            let id = u64::try_from(id).map_err(|_| PyValueError::new_err("Negative row ID"))?;
            positions.insert(id, index as u64);
        }
        results
            .iter()
            .map(|result| {
                let current = result.current(None)?;
                let hits = current.row_ids().map_err(to_py_err)?;
                let mut selected: Vec<_> = hits
                    .row_ids
                    .iter()
                    .zip(&hits.scores)
                    .filter_map(|(&id, &score)| positions.get(&id).map(|&pos| (pos, id, score)))
                    .collect();
                selected.sort_unstable_by_key(|row| row.0);
                if let Some(n) = limit {
                    selected.truncate(n);
                }
                if sort_by_score {
                    selected.sort_by(|a, b| b.2.total_cmp(&a.2).then_with(|| a.1.cmp(&b.1)));
                }
                let indices = UInt64Array::from_iter_values(selected.iter().map(|row| row.0));
                let scores =
                    Float64Array::from_iter_values(selected.iter().map(|row| f64::from(row.2)));
                Ok((
                    indices.to_data().to_pyarrow(py)?.unbind(),
                    scores.to_data().to_pyarrow(py)?.unbind(),
                ))
            })
            .collect()
    }

    /// Return metadata-only hits without passing through a Python bitmap.
    #[pyo3(signature = (*, sort_by_score=false))]
    fn scored_rows(&self, py: Python<'_>, sort_by_score: bool) -> PyResult<Selection> {
        let current = self.current(None)?;
        let hits = current.row_ids().map_err(to_py_err)?;
        let mut rows = hits
            .row_ids
            .iter()
            .zip(&hits.scores)
            .map(|(&id, &score)| {
                let id =
                    i64::try_from(id).map_err(|_| PyValueError::new_err("Row ID exceeds int64"))?;
                Ok((id, score))
            })
            .collect::<PyResult<Vec<_>>>()?;
        if sort_by_score {
            rows.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        } else {
            rows.sort_unstable_by_key(|row| row.0);
        }
        let ids = Int64Array::from_iter_values(rows.iter().map(|row| row.0));
        let scores = Float64Array::from_iter_values(rows.iter().map(|row| f64::from(row.1)));
        Ok((
            ids.to_data().to_pyarrow(py)?.unbind(),
            scores.to_data().to_pyarrow(py)?.unbind(),
        ))
    }

    /// Primary-key selections in the same representation used by TableRead.
    fn data_splits(&self) -> PyResult<Vec<PySplit>> {
        Ok(self
            .inner
            .splits()
            .map_err(to_py_err)?
            .iter()
            .cloned()
            .map(|inner| PySplit { inner })
            .collect())
    }

    fn snapshot_id(&self) -> Option<i64> {
        self.inner.snapshot_id()
    }
    fn new_read_builder(&self) -> PyResult<PyGlobalIndexResultReadBuilder> {
        Ok(PyGlobalIndexResultReadBuilder {
            result: self.current(None)?.into_owned(),
            projection: None,
        })
    }
    fn __len__(&self) -> usize {
        self.rows
            .get()
            .map_or_else(|| self.inner.len(), |r| r.get().len())
    }
    fn top_k(slf: &Bound<'_, Self>, k: i64) -> PyResult<Py<Self>> {
        let k = usize::try_from(k).map_err(|_| PyValueError::new_err("k must be non-negative"))?;
        if slf.get().inner.row_ids().is_ok() && slf.get().__len__() <= k {
            return Ok(slf.clone().unbind());
        }
        let current = slf.get().current(None)?;
        let inner = slf.py().detach(|| current.top_k(k)).map_err(to_py_err)?;
        Py::new(slf.py(), Self::derived(slf, inner, 0)?)
    }
    fn offset(slf: &Bound<'_, Self>, offset: i64) -> PyResult<Self> {
        let current = slf.get().current(None)?;
        let inner = slf
            .py()
            .detach(|| current.offset(offset))
            .map_err(to_py_err)?;
        Self::derived(slf, inner, offset)
    }
    fn row_ids(&self) -> PyResult<HashMap<u64, f32>> {
        let current = self.current(None)?;
        let hits = current.row_ids().map_err(to_py_err)?;
        Ok(hits
            .row_ids
            .iter()
            .copied()
            .zip(hits.scores.iter().copied())
            .collect())
    }
    fn positions(&self, py: Python<'_>) -> PyResult<Vec<PySearchPosition>> {
        Ok(self
            .inner
            .positions()
            .map_err(to_py_err)?
            .iter()
            .map(|position| {
                (
                    PyBytes::new(py, &position.partition.to_serialized_bytes()).unbind(),
                    position.bucket,
                    position.data_file_name.clone(),
                    position.row_position,
                    position.score,
                )
            })
            .collect())
    }
    fn splits(&self, py: Python<'_>) -> PyResult<Vec<Py<PyBytes>>> {
        Ok(self
            .inner
            .serialize_primary_key_splits()
            .map_err(to_py_err)?
            .iter()
            .map(|bytes| PyBytes::new(py, bytes).unbind())
            .collect())
    }
}

#[pyclass(name = "GlobalIndexResultReadBuilder", module = "pypaimon_rust")]
pub struct PyGlobalIndexResultReadBuilder {
    result: GlobalIndexResult,
    projection: Option<Vec<String>>,
}

#[pymethods]
impl PyGlobalIndexResultReadBuilder {
    fn with_projection(mut slf: PyRefMut<'_, Self>, columns: Vec<String>) -> PyRefMut<'_, Self> {
        slf.projection = Some(columns);
        slf
    }
    fn read(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        let batches = py
            .detach(|| {
                runtime().block_on(async {
                    let mut builder = self.result.new_read_builder();
                    if let Some(projection) = &self.projection {
                        let columns: Vec<&str> = projection.iter().map(String::as_str).collect();
                        builder.with_projection(&columns);
                    }
                    builder.read().await?.try_collect::<Vec<_>>().await
                })
            })
            .map_err(to_py_err)?;
        batches
            .iter()
            .map(|batch| batch.to_pyarrow(py).map(Bound::unbind))
            .collect()
    }
}
