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
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

pub(super) type Group = (Option<Py<PyAny>>, Option<Py<PyAny>>, Vec<PyPlan>);

pub(super) fn group(
    py: Python<'_>,
    plans: &[(&PyPlan, &str)],
    count: usize,
) -> PyResult<Vec<Group>> {
    let inputs = plans
        .iter()
        .map(|(plan, column)| {
            let table = plan
                .table
                .as_deref()
                .ok_or_else(|| PyValueError::new_err("group_by_range requires live scan plans"))?;
            Ok((table, &plan.inner, *column))
        })
        .collect::<PyResult<Vec<_>>>()?;
    let distribution =
        crate::catalog::execute(py, paimon::table::internal::group_by_range(&inputs, count))?;
    let mut edges = vec![None];
    for cut in distribution.cuts {
        let Some(value) = bound_value(py, cut)? else {
            // Python cannot clip rows at this cut. Keep each input exactly once.
            let originals = plans
                .iter()
                .map(|(p, _)| p.derived(p.inner.clone()))
                .collect();
            return Ok(vec![(None, None, originals)]);
        };
        edges.push(Some(value));
    }
    edges.push(None);
    Ok(edges
        .windows(2)
        .zip(distribution.groups)
        .map(|(pair, group)| {
            let sides = plans
                .iter()
                .zip(group)
                .map(|((p, _), side)| p.derived(side))
                .collect();
            (
                pair[0].as_ref().map(|x| x.clone().unbind()),
                pair[1].as_ref().map(|x| x.clone().unbind()),
                sides,
            )
        })
        .collect())
}
