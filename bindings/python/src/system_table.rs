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

//! Thin bindings for core metadata reads.

use crate::error::to_py_err;
use crate::schema::PyDataField;
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use arrow::record_batch::RecordBatch;
use paimon::table::SystemRead;
use paimon_datafusion::runtime::runtime;
use pyo3::prelude::*;
use pyo3::types::PyDict;

#[pyclass(name = "SystemRead", module = "pypaimon_rust")]
pub struct PySystemRead {
    pub(crate) inner: SystemRead,
}

#[pymethods]
impl PySystemRead {
    #[pyo3(signature = (snapshot))]
    fn with_snapshot<'py>(
        mut slf: PyRefMut<'py, Self>,
        snapshot: Option<PyRef<'_, crate::snapshot::PySnapshot>>,
    ) -> PyRefMut<'py, Self> {
        slf.inner
            .with_snapshot(snapshot.as_deref().map(|s| &s.inner));
        slf
    }

    fn read_type(&self) -> Vec<PyDataField> {
        self.inner
            .read_type()
            .into_iter()
            .map(PyDataField::new)
            .collect()
    }

    fn with_projection(
        mut slf: PyRefMut<'_, Self>,
        columns: Vec<String>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        let columns: Vec<_> = columns.iter().map(String::as_str).collect();
        slf.inner.with_projection(&columns).map_err(to_py_err)?;
        Ok(slf)
    }

    fn with_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: &Bound<'_, PyDict>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let predicate = crate::predicate::dict_to_predicate(
            predicate,
            slf.inner.full_row_type().fields(),
            true,
        )?;
        slf.inner.with_filter(predicate).map_err(to_py_err)?;
        Ok(slf)
    }

    fn with_limit(mut slf: PyRefMut<'_, Self>, limit: usize) -> PyRefMut<'_, Self> {
        slf.inner.with_limit(limit);
        slf
    }

    /// Reuse a transported metadata split without opening the catalog or table.
    #[staticmethod]
    #[pyo3(signature = (batch, projection=None, predicate=None, limit=None))]
    fn read_batch(
        py: Python<'_>,
        batch: &Bound<'_, PyAny>,
        projection: Option<Vec<String>>,
        predicate: Option<&Bound<'_, PyDict>>,
        limit: Option<usize>,
    ) -> PyResult<Py<PyAny>> {
        let batch = RecordBatch::from_pyarrow_bound(batch)?;
        let schema = batch.schema();
        let fields = schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        let fields = paimon::arrow::arrow_fields_to_paimon(&fields).map_err(to_py_err)?;
        let predicate = predicate
            .map(|p| crate::predicate::dict_to_predicate(p, &fields, true))
            .transpose()?;
        let projection = projection
            .map(|columns| {
                columns
                    .iter()
                    .map(|name| {
                        schema
                            .index_of(name)
                            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
                    })
                    .collect::<PyResult<Vec<_>>>()
            })
            .transpose()?;
        let output = py
            .detach(|| {
                SystemRead::read_batch(
                    batch,
                    &fields,
                    predicate.as_ref(),
                    projection.as_deref(),
                    limit,
                )
            })
            .map_err(to_py_err)?;
        Ok(output.to_pyarrow(py)?.unbind())
    }

    fn read(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let batch = py
            .detach(|| runtime().block_on(self.inner.read()))
            .map_err(|error| match error {
                paimon::Error::FileIndexFormatInvalid { .. } => {
                    pyo3::exceptions::PyOSError::new_err(error.to_string())
                }
                _ => to_py_err(error),
            })?;
        Ok(batch.to_pyarrow(py)?.unbind())
    }
}
