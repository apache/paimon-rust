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

//! Project distributed MERGE inputs without evaluating Python assignments.

use paimon_datafusion::{MergeClause, MergePlan};
use pyo3::prelude::*;
use pyo3::types::PyMapping;

use crate::error::to_py_err;
use crate::merge_types::{AssignmentValue, Assignments, PyWhenMatched, PyWhenNotMatched};

fn clause(
    py: Python<'_>,
    condition: &Option<String>,
    assignments: &Assignments,
    delete: bool,
) -> MergeClause {
    let mut clause = MergeClause {
        condition: condition.clone(),
        delete,
        ..Default::default()
    };
    for (name, value) in assignments {
        clause.outputs.push(name.clone());
        match &value.borrow(py).value {
            AssignmentValue::SourceColumn(name) => clause.source_columns.push(name.clone()),
            AssignmentValue::TargetColumn(name) => clause.target_columns.push(name.clone()),
            AssignmentValue::Function(_) => clause.has_function = true,
            AssignmentValue::Literal(_) => {}
        }
    }
    clause
}

/// Plan the scans and worker conditions for a distributed MERGE.
#[pyclass(name = "MergePlan", module = "pypaimon_rust", frozen, get_all)]
pub struct PyMergePlan {
    update_columns: Vec<String>,
    update_target: Vec<String>,
    update_source: Vec<String>,
    delete_target: Vec<String>,
    delete_source: Vec<String>,
    insert_source: Vec<String>,
    source_projection: Vec<String>,
    matched_conditions: Vec<Option<String>>,
    insert_conditions: Vec<Option<String>>,
    has_delete: bool,
}

#[pymethods]
impl PyMergePlan {
    #[new]
    #[pyo3(signature = (target_columns, source_columns, on, when_matched, when_not_matched, read_columns=Vec::new()))]
    fn new(
        py: Python<'_>,
        target_columns: Vec<String>,
        source_columns: Option<Vec<String>>,
        on: &Bound<'_, PyMapping>,
        when_matched: Vec<Py<PyWhenMatched>>,
        when_not_matched: Vec<Py<PyWhenNotMatched>>,
        read_columns: Vec<String>,
    ) -> PyResult<Self> {
        let on: Vec<(String, String)> = on.items()?.extract()?;
        let matched: Vec<_> = when_matched
            .iter()
            .map(|c| {
                let c = c.borrow(py);
                clause(py, &c.condition, &c.assignments, c.delete)
            })
            .collect();
        let inserts: Vec<_> = when_not_matched
            .iter()
            .map(|c| {
                let c = c.borrow(py);
                clause(py, &c.condition, &c.assignments, false)
            })
            .collect();
        let plan = MergePlan::new(
            &target_columns,
            source_columns.as_deref(),
            &on,
            &matched,
            &inserts,
            &read_columns,
        )
        .map_err(to_py_err)?;
        Ok(Self {
            update_columns: plan.update_columns,
            update_target: plan.update_target,
            update_source: plan.update_source,
            delete_target: plan.delete_target,
            delete_source: plan.delete_source,
            insert_source: plan.insert_source,
            source_projection: plan.source_projection,
            matched_conditions: plan.matched_conditions,
            insert_conditions: plan.insert_conditions,
            has_delete: plan.has_delete,
        })
    }
}
