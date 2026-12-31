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

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use roaring::RoaringTreemap;
use std::sync::{Mutex, MutexGuard};

/// The live row set owned by a scored result. Read-only inspection keeps the
/// original ranked hit vectors usable without sorting or copying them.
#[pyclass(name = "RoaringBitmap64", module = "pypaimon_rust", frozen)]
pub(crate) struct PyBitmap {
    state: Mutex<Rows>,
}

struct Rows {
    ids: RoaringTreemap,
    edited: bool,
}

type BitmapPickle = (Py<PyAny>, (Py<PyBytes>, bool));

impl PyBitmap {
    fn operand(other: &Bound<'_, PyAny>) -> PyResult<RoaringTreemap> {
        if let Ok(bitmap) = other.cast::<Self>() {
            return Ok(bitmap.get().rows().ids.clone());
        }
        other.try_iter()?.map(|v| v?.extract::<u64>()).collect()
    }

    fn encoded(&self) -> PyResult<(Vec<u8>, bool)> {
        let rows = self.rows();
        let mut bytes = Vec::with_capacity(rows.ids.serialized_size());
        rows.ids.serialize_into(&mut bytes)?;
        Ok((bytes, rows.edited))
    }

    pub(crate) fn from_ids(ids: RoaringTreemap) -> Self {
        Self {
            state: Mutex::new(Rows { ids, edited: false }),
        }
    }

    fn rows(&self) -> MutexGuard<'_, Rows> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn edited<T>(&self, f: impl FnOnce(&RoaringTreemap) -> T) -> Option<T> {
        let rows = self.rows();
        rows.edited.then(|| f(&rows.ids))
    }

    fn edit(&self, f: impl FnOnce(&mut RoaringTreemap)) {
        let mut rows = self.rows();
        f(&mut rows.ids);
        rows.edited = true;
    }

    pub(crate) fn len(&self) -> usize {
        self.rows().ids.len() as usize
    }
}

#[pymethods]
impl PyBitmap {
    #[new]
    fn new(values: &Bound<'_, PyAny>) -> PyResult<Self> {
        let ids = values
            .try_iter()?
            .map(|v| v?.extract::<u64>())
            .collect::<PyResult<_>>()?;
        Ok(Self::from_ids(ids))
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn cardinality(&self) -> usize {
        self.len()
    }
    fn contains(&self, value: &Bound<'_, PyAny>) -> bool {
        self.__contains__(value)
    }
    fn __len__(&self) -> usize {
        self.len()
    }
    fn __contains__(&self, value: &Bound<'_, PyAny>) -> bool {
        value
            .extract::<u64>()
            .is_ok_and(|id| self.rows().ids.contains(id))
    }
    fn __iter__(&self) -> RowIds {
        RowIds(self.rows().ids.clone().into_iter())
    }
    fn __eq__(&self, other: &Self) -> bool {
        let right = other.rows().ids.clone();
        self.rows().ids == right
    }

    fn add(&self, value: u64) {
        self.edit(|ids| {
            ids.insert(value);
        });
    }
    fn add_range(&self, start: u64, stop: u64) {
        self.edit(|ids| {
            ids.insert_range(start..stop);
        });
    }
    fn clear(&self) {
        self.edit(RoaringTreemap::clear);
    }
    fn rank(&self, value: u64) -> u64 {
        self.rows().ids.rank(value)
    }
    fn max(&self) -> PyResult<u64> {
        self.rows()
            .ids
            .max()
            .ok_or_else(|| PyValueError::new_err("Empty bitmap"))
    }

    fn intersection_cardinality(&self, other: &Bound<'_, PyAny>) -> PyResult<u64> {
        let right = Self::operand(other)?;
        Ok(self.rows().ids.intersection_len(&right))
    }

    fn range_cardinality(&self, start: u64, end: u64) -> u64 {
        let rows = self.rows();
        rows.ids.rank(end).saturating_sub(
            start
                .checked_sub(1)
                .map_or(0, |before| rows.ids.rank(before)),
        )
    }

    fn to_list(&self) -> Vec<u64> {
        self.rows().ids.iter().collect()
    }

    fn remove_all_inplace(&self, other: &Bound<'_, PyAny>) -> PyResult<()> {
        let right = Self::operand(other)?;
        self.edit(|ids| *ids -= right);
        Ok(())
    }

    fn or_inplace(&self, other: &Bound<'_, PyAny>) -> PyResult<()> {
        let right = Self::operand(other)?;
        self.edit(|ids| *ids |= right);
        Ok(())
    }

    fn __and__(&self, other: &Self) -> Self {
        let right = other.rows().ids.clone();
        Self::from_ids(&self.rows().ids & right)
    }
    fn __or__(&self, other: &Self) -> Self {
        let right = other.rows().ids.clone();
        Self::from_ids(&self.rows().ids | right)
    }
    fn __sub__(&self, other: &Self) -> Self {
        let right = other.rows().ids.clone();
        Self::from_ids(&self.rows().ids - right)
    }
    fn __isub__(&self, other: &Self) {
        let right = other.rows().ids.clone();
        self.edit(|ids| *ids -= right);
    }
    fn __ior__(&self, other: &Self) {
        let right = other.rows().ids.clone();
        self.edit(|ids| *ids |= right);
    }

    fn serialize<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        Ok(PyBytes::new(py, &self.encoded()?.0))
    }

    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<BitmapPickle> {
        let (bytes, edited) = slf.get().encoded()?;
        Ok((
            slf.get_type().getattr("_restore")?.unbind(),
            (PyBytes::new(slf.py(), &bytes).unbind(), edited),
        ))
    }

    #[staticmethod]
    fn _restore(bytes: &[u8], edited: bool) -> PyResult<Self> {
        let ids = crate::global_index_result::decode_bitmap(bytes)?;
        Ok(Self {
            state: Mutex::new(Rows { ids, edited }),
        })
    }
}

#[pyclass]
struct RowIds(roaring::treemap::IntoIter);

#[pymethods]
impl RowIds {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __next__(&mut self) -> Option<u64> {
        self.0.next()
    }
}
