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

use chrono::{Datelike, NaiveDateTime, TimeDelta, Timelike};
use paimon::table::TagMetadata;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::snapshot::PySnapshot;

pub(crate) fn validate_retention(value: Option<&str>) -> PyResult<()> {
    if let Some(text) = value {
        let duration = paimon::table::internal::parse_tag_time_retained(text)
            .ok_or_else(|| PyValueError::new_err(format!("Invalid tag retention: {text:?}")))?;
        if !duration.subsec_nanos().is_multiple_of(1000) {
            return Err(PyValueError::new_err(
                "Python cannot represent sub-microsecond tag retention",
            ));
        }
    }
    Ok(())
}

#[pyclass(name = "Tag", module = "pypaimon_rust", extends = PySnapshot)]
pub struct PyTag {
    name: String,
    #[pyo3(get)]
    tag_create_time: Option<NaiveDateTime>,
    #[pyo3(get)]
    tag_time_retained: Option<TimeDelta>,
}

impl PyTag {
    pub fn new(
        py: Python<'_>,
        name: String,
        (snapshot, tag_create_time, retained): TagMetadata,
    ) -> PyResult<Py<Self>> {
        let tag_time_retained = retained
            .and_then(|n| n.as_f64())
            .map(|s| TimeDelta::microseconds((s * 1_000_000.0).round() as i64));
        let tag = Self {
            name,
            tag_create_time,
            tag_time_retained,
        };
        Py::new(
            py,
            PyClassInitializer::from(PySnapshot::new(snapshot)).add_subclass(tag),
        )
    }
}

#[pymethods]
impl PyTag {
    #[new]
    #[pyo3(signature = (name, snapshot, tag_create_time=None, tag_time_retained=None))]
    fn from_snapshot(
        py: Python<'_>,
        name: String,
        snapshot: &PySnapshot,
        tag_create_time: Option<NaiveDateTime>,
        tag_time_retained: Option<TimeDelta>,
    ) -> PyResult<PyClassInitializer<Self>> {
        Ok(
            PyClassInitializer::from(PySnapshot::new(snapshot.prepared(py)?)).add_subclass(Self {
                name,
                tag_create_time,
                tag_time_retained,
            }),
        )
    }

    fn __reduce__<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, pyo3::types::PyTuple>> {
        let py = slf.py();
        let tag = slf.borrow();
        let snapshot = PySnapshot::new(tag.as_ref().prepared(py)?);
        (
            slf.get_type(),
            (
                &tag.name,
                snapshot,
                tag.tag_create_time,
                tag.tag_time_retained,
            ),
        )
            .into_pyobject(py)
    }

    fn to_dict(slf: PyRef<'_, Self>) -> PyResult<Py<PyAny>> {
        let data = slf.as_ref().to_dict(slf.py())?;
        if let Some(dt) = slf.tag_create_time {
            data.set_item(
                "tagCreateTime",
                (
                    dt.year(),
                    dt.month(),
                    dt.day(),
                    dt.hour(),
                    dt.minute(),
                    dt.second(),
                    dt.nanosecond(),
                ),
            )?;
        }
        if let Some(duration) = slf.tag_time_retained {
            data.set_item("tagTimeRetained", duration.as_seconds_f64())?;
        }
        Ok(data.unbind())
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn snapshot_id(slf: PyRef<'_, Self>) -> i64 {
        slf.as_ref().inner.id()
    }

    fn trim_to_snapshot(slf: PyRef<'_, Self>) -> PyResult<PySnapshot> {
        Ok(PySnapshot::new(slf.as_ref().prepared(slf.py())?))
    }
}
