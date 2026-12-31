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

use super::{plan_summary::bound_value, PyPlan};
use paimon::table::internal::{group_by_range, RangeInput};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

#[pyclass(name = "RangeGroup", module = "pypaimon_rust", frozen, get_all)]
pub(crate) struct PyRangeGroup {
    lower: Option<Py<PyAny>>,
    upper: Option<Py<PyAny>>,
    left: Py<PyPlan>,
    right: Py<PyPlan>,
}

fn input<'a>(plan: &'a PyPlan, key: &'a str) -> PyResult<RangeInput<'a>> {
    let table = plan
        .table
        .as_deref()
        .ok_or_else(|| PyValueError::new_err("group_by_range requires live scan plans"))?;
    Ok(RangeInput {
        table,
        plan: &plan.inner,
        key,
    })
}

pub(super) fn group(
    py: Python<'_>,
    left: &PyPlan,
    right: &PyPlan,
    left_key: &str,
    right_key: &str,
    count: usize,
) -> PyResult<Vec<PyRangeGroup>> {
    let groups = crate::catalog::execute(
        py,
        group_by_range(input(left, left_key)?, input(right, right_key)?, count),
    )?;
    let mut output = Vec::with_capacity(groups.len());
    let mut lower = None;
    for group in groups {
        let upper = if let Some(cut) = group.upper {
            let Some(value) = bound_value(py, cut)? else {
                // Clipping requires a representable cut. Keep both inputs exactly once.
                return Ok(vec![PyRangeGroup {
                    lower: None,
                    upper: None,
                    left: Py::new(py, left.derived(left.inner.clone()))?,
                    right: Py::new(py, right.derived(right.inner.clone()))?,
                }]);
            };
            Some(value)
        } else {
            None
        };
        output.push(PyRangeGroup {
            lower,
            upper: upper.as_ref().map(|v| v.clone().unbind()),
            left: Py::new(py, left.derived(group.left))?,
            right: Py::new(py, right.derived(group.right))?,
        });
        lower = upper.map(Bound::unbind);
    }
    Ok(output)
}
