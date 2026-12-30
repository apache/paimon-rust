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

use std::collections::{BTreeSet, HashMap};

use arrow::datatypes::Schema;
use arrow::pyarrow::FromPyArrow;
use paimon::spec::{Datum, Predicate, PredicateOperator as Op};
use paimon_datafusion::MergePlan;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyMapping};

use crate::error::to_py_err;
use crate::merge_types::{AssignmentValue, Assignments, PyWhenMatched, PyWhenNotMatched};

const ROW_ID: &str = "_ROW_ID";

/// Input projections for the UPDATE, DELETE and INSERT joins.
#[pyclass(name = "MergePlan", module = "pypaimon_rust", frozen, get_all)]
pub struct PyMergePlan {
    update_columns: Vec<String>,
    update_target: Vec<String>,
    update_source: Vec<String>,
    delete_target: Option<Vec<String>>,
    delete_source: Vec<String>,
    insert_source: Vec<String>,
    source_projection: Vec<String>,
    scan_predicate: Option<Py<PyDict>>,
}

#[pymethods]
impl PyMergePlan {
    #[staticmethod]
    fn for_join(
        py: Python<'_>,
        target_schema: &Bound<'_, PyAny>,
        source_columns: Vec<String>,
        on: &Bound<'_, PyMapping>,
        when_matched: Vec<Py<PyWhenMatched>>,
        when_not_matched: Vec<Py<PyWhenNotMatched>>,
    ) -> PyResult<Self> {
        let on: Vec<(String, String)> = on.items()?.extract()?;
        if on.is_empty() {
            return Err(PyValueError::new_err("MERGE requires join keys"));
        }
        Self::plan(
            py,
            Schema::from_pyarrow_bound(target_schema)?,
            Some(source_columns),
            on,
            when_matched,
            when_not_matched,
            Vec::new(),
        )
    }

    #[staticmethod]
    #[pyo3(signature = (target_schema, when_matched, read_columns=Vec::new()))]
    fn for_self_merge(
        py: Python<'_>,
        target_schema: &Bound<'_, PyAny>,
        when_matched: Vec<Py<PyWhenMatched>>,
        read_columns: Vec<String>,
    ) -> PyResult<Self> {
        Self::plan(
            py,
            Schema::from_pyarrow_bound(target_schema)?,
            None,
            Vec::new(),
            when_matched,
            Vec::new(),
            read_columns,
        )
    }
}

fn assignments(
    py: Python<'_>,
    plan: &mut MergePlan,
    values: &Assignments,
    target: &[String],
    source: &[String],
) {
    for (_, value) in values {
        match &value.borrow(py).value {
            AssignmentValue::SourceColumn(name) => {
                plan.source_columns.insert(name.clone());
            }
            AssignmentValue::TargetColumn(name) => {
                plan.target_columns.insert(name.clone());
            }
            AssignmentValue::Function(_) => {
                plan.target_columns.extend(target.iter().cloned());
                plan.source_columns.extend(source.iter().cloned());
            }
            AssignmentValue::Literal(_) => {}
        }
    }
}

impl PyMergePlan {
    fn plan(
        py: Python<'_>,
        schema: Schema,
        source: Option<Vec<String>>,
        on: Vec<(String, String)>,
        matched: Vec<Py<PyWhenMatched>>,
        inserts: Vec<Py<PyWhenNotMatched>>,
        read_columns: Vec<String>,
    ) -> PyResult<Self> {
        let target: Vec<_> = schema.fields.iter().map(|f| f.name().clone()).collect();
        let self_merge = source.is_none();
        let source = source.as_deref().unwrap_or(&target);
        let matched = matched.iter().map(|c| c.borrow(py)).collect::<Vec<_>>();
        let inserts = inserts.iter().map(|c| c.borrow(py)).collect::<Vec<_>>();
        let mut update = MergePlan::new(
            matched.iter().map(|c| c.condition.as_deref()),
            self_merge.then_some(&schema),
        )
        .map_err(to_py_err)?;
        let mut insert = MergePlan::new(inserts.iter().map(|c| c.condition.as_deref()), None)
            .map_err(to_py_err)?;
        for (t, s) in on {
            update.target_columns.insert(t);
            insert.source_columns.insert(s.clone());
            update.source_columns.insert(s);
        }
        let project = |columns: &[String], needed: &BTreeSet<String>, side: &str| {
            let selected: Vec<_> = columns
                .iter()
                .filter(|n| needed.contains(*n))
                .cloned()
                .collect();
            if selected.len() != needed.len() {
                if let Some(missing) = needed.iter().find(|name| {
                    !(self_merge && name.as_str() == ROW_ID) && !columns.contains(name)
                }) {
                    return Err(PyValueError::new_err(format!(
                        "unknown {side} column '{missing}'"
                    )));
                }
            }
            Ok(selected)
        };
        let target_projection = |plan: &MergePlan| {
            let mut needed = plan.target_columns.clone();
            if self_merge {
                needed.extend(plan.source_columns.iter().cloned());
            }
            // The target scan always supplies its virtual row ID, including
            // when a different source joins on it.
            needed.remove(ROW_ID);
            let mut result = vec![ROW_ID.to_owned()];
            result.extend(project(&target, &needed, "target")?);
            PyResult::Ok(result)
        };
        // A DELETE consumes preceding UPDATE conditions, never their SET values.
        let (delete_target, delete_source) = if matched.iter().any(|c| c.delete) {
            (
                Some(target_projection(&update)?),
                project(source, &update.source_columns, "source")?,
            )
        } else {
            (None, Vec::new())
        };
        let mut update_columns = Vec::new();
        let mut assigned = HashMap::new();
        let mut updates = 0;
        for clause in matched.iter().filter(|c| !c.delete) {
            updates += 1;
            for (name, _) in &clause.assignments {
                schema
                    .index_of(name)
                    .map_err(|e| PyValueError::new_err(e.to_string()))?;
                let count = assigned.entry(name).or_insert(0);
                if *count == 0 {
                    update_columns.push(name.clone());
                }
                *count += 1;
            }
            if self_merge && !read_columns.is_empty() {
                assignments(py, &mut update, &clause.assignments, &read_columns, &[]);
            } else {
                assignments(py, &mut update, &clause.assignments, &target, source);
            }
        }
        for (name, count) in assigned {
            if count < updates {
                update.target_columns.insert(name.clone());
            }
        }
        for clause in &inserts {
            for (name, _) in &clause.assignments {
                schema
                    .index_of(name)
                    .map_err(|e| PyValueError::new_err(e.to_string()))?;
            }
            assignments(py, &mut insert, &clause.assignments, &[], source);
        }
        if !insert.target_columns.is_empty() {
            return Err(PyValueError::new_err(
                "WhenNotMatched cannot reference target columns (t.*)",
            ));
        }
        let update_target = target_projection(&update)?;
        let update_source = project(source, &update.source_columns, "source")?;
        let insert_source = project(source, &insert.source_columns, "source")?;
        let source_projection = source
            .iter()
            .filter(|n| update.source_columns.contains(*n) || insert.source_columns.contains(*n))
            .cloned()
            .collect();
        let scan_predicate = update
            .scan_predicate
            .as_ref()
            .and_then(|p| scan_filter(py, p))
            .map(Bound::unbind);
        Ok(Self {
            update_columns,
            update_target,
            update_source,
            delete_target,
            delete_source,
            insert_source,
            source_projection,
            scan_predicate,
        })
    }
}

// Keep the existing ReadBuilder.with_filter representation at the Python boundary.
fn scan_filter<'py>(py: Python<'py>, predicate: &Predicate) -> Option<Bound<'py, PyDict>> {
    let result = PyDict::new(py);
    match predicate {
        Predicate::And(children) | Predicate::Or(children) => {
            let children = children
                .iter()
                .map(|p| scan_filter(py, p))
                .collect::<Option<Vec<_>>>()?;
            result
                .set_item(
                    "method",
                    if matches!(predicate, Predicate::And(_)) {
                        "and"
                    } else {
                        "or"
                    },
                )
                .ok()?;
            result.set_item("children", children).ok()?;
        }
        Predicate::Leaf {
            column,
            index,
            op,
            literals,
            ..
        } => {
            let method = match op {
                Op::Eq => "equal",
                Op::NotEq => "notEqual",
                Op::Lt => "lessThan",
                Op::LtEq => "lessOrEqual",
                Op::Gt => "greaterThan",
                Op::GtEq => "greaterOrEqual",
                Op::In => "in",
                Op::NotIn => "notIn",
                Op::Between => "between",
                Op::NotBetween => "notBetween",
                Op::IsNull => "isNull",
                Op::IsNotNull => "isNotNull",
                _ => return None,
            };
            let values = PyList::empty(py);
            for value in literals {
                match value {
                    Datum::Bool(v) => values.append(v),
                    Datum::String(v) => values.append(v),
                    Datum::TinyInt(v) => values.append(v),
                    Datum::SmallInt(v) => values.append(v),
                    Datum::Int(v) => values.append(v),
                    Datum::Long(v) => values.append(v),
                    _ => return None,
                }
                .ok()?;
            }
            result.set_item("method", method).ok()?;
            result.set_item("field", column).ok()?;
            result.set_item("index", index).ok()?;
            result.set_item("literals", values).ok()?;
        }
        _ => return None,
    }
    Some(result)
}
