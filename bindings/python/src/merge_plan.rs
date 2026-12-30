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

use arrow::datatypes::{DataType, Schema};
use arrow::pyarrow::FromPyArrow;
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::{Expr, Operator};
use datafusion::prelude::SessionContext;
use paimon_datafusion::{MergeClause, MergePlan};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyMapping};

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
    scan_predicate: Option<Py<PyDict>>,
}

#[pymethods]
impl PyMergePlan {
    #[new]
    #[pyo3(signature = (target_schema, source_columns, on, when_matched, when_not_matched, read_columns=Vec::new()))]
    fn new(
        py: Python<'_>,
        target_schema: &Bound<'_, PyAny>,
        source_columns: Option<Vec<String>>,
        on: &Bound<'_, PyMapping>,
        when_matched: Vec<Py<PyWhenMatched>>,
        when_not_matched: Vec<Py<PyWhenNotMatched>>,
        read_columns: Vec<String>,
    ) -> PyResult<Self> {
        let schema = Schema::from_pyarrow_bound(target_schema)?;
        let target_columns: Vec<_> = schema.fields.iter().map(|f| f.name().clone()).collect();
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
        let scan_predicate = if source_columns.is_none() {
            scan_predicate(py, &schema, &plan.matched_conditions).map(Bound::unbind)
        } else {
            None
        };
        Ok(Self {
            scan_predicate,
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

// A self-merge reads both aliases from the same physical row. Only prune
// when every clause has a lossless filter. The action executor still checks
// the original conditions, in order, on the selected rows.
fn scan_predicate<'py>(
    py: Python<'py>,
    schema: &Schema,
    conditions: &[Option<String>],
) -> Option<Bound<'py, PyDict>> {
    if conditions.is_empty() || conditions.iter().any(Option::is_none) {
        return None;
    }
    let fields = ["s", "t"].into_iter().flat_map(|alias| {
        schema.fields.iter().map(move |field| {
            field
                .as_ref()
                .clone()
                .with_name(format!("{alias}.{}", field.name()))
        })
    });
    let inputs = DFSchema::try_from(Schema::new(fields.collect::<Vec<_>>())).ok()?;
    let state = SessionContext::new().state();
    let mut filters = Vec::new();
    for sql in conditions.iter().flatten() {
        let expr = state.create_logical_expr(sql, &inputs).ok()?;
        filters.push(filter(py, schema, &expr)?);
    }
    compound(py, "or", filters)
}

fn compound<'py>(
    py: Python<'py>,
    method: &str,
    mut children: Vec<Bound<'py, PyDict>>,
) -> Option<Bound<'py, PyDict>> {
    if children.len() == 1 {
        return children.pop();
    }
    let result = PyDict::new(py);
    result.set_item("method", method).ok()?;
    result.set_item("children", children).ok()?;
    Some(result)
}

fn filter<'py>(py: Python<'py>, schema: &Schema, expr: &Expr) -> Option<Bound<'py, PyDict>> {
    let (method, column, values) = match expr {
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
            // Flatten wide AND/OR chains without recursing once per term.
            let mut children = Vec::new();
            let mut pending = vec![expr];
            while let Some(child) = pending.pop() {
                if let Expr::BinaryExpr(node) = child {
                    if node.op == binary.op {
                        pending.push(node.right.as_ref());
                        pending.push(node.left.as_ref());
                        continue;
                    }
                }
                children.push(filter(py, schema, child)?);
            }
            return compound(
                py,
                if binary.op == Operator::And {
                    "and"
                } else {
                    "or"
                },
                children,
            );
        }
        Expr::BinaryExpr(binary) => {
            let method = match binary.op {
                Operator::Eq => "equal",
                Operator::NotEq => "notEqual",
                Operator::Lt => "lessThan",
                Operator::LtEq => "lessOrEqual",
                Operator::Gt => "greaterThan",
                Operator::GtEq => "greaterOrEqual",
                _ => return None,
            };
            (method, binary.left.as_ref(), vec![binary.right.as_ref()])
        }
        Expr::IsNull(field) => ("isNull", field.as_ref(), vec![]),
        Expr::IsNotNull(field) => ("isNotNull", field.as_ref(), vec![]),
        Expr::InList(list) => (
            if list.negated { "notIn" } else { "in" },
            list.expr.as_ref(),
            list.list.iter().collect(),
        ),
        Expr::Between(range) => (
            if range.negated {
                "notBetween"
            } else {
                "between"
            },
            range.expr.as_ref(),
            vec![range.low.as_ref(), range.high.as_ref()],
        ),
        _ => return None,
    };
    let Expr::Column(column) = column else {
        return None;
    };
    let field = column
        .name
        .strip_prefix("s.")
        .or_else(|| column.name.strip_prefix("t."))?;
    let (index, column) = schema.column_with_name(field)?;
    if column.data_type().is_nested() {
        return None;
    }
    let literals = PyList::empty(py);
    for value in values {
        let Expr::Literal(literal, _) = value else {
            return None;
        };
        match (column.data_type(), literal) {
            (DataType::Boolean, ScalarValue::Boolean(Some(value))) => literals.append(*value),
            (
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
                ScalarValue::Int64(Some(value)),
            ) => literals.append(*value),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                ScalarValue::Utf8(Some(value)) | ScalarValue::Utf8View(Some(value)),
            ) => literals.append(value),
            _ => return None,
        }
        .ok()?;
    }
    let result = PyDict::new(py);
    result.set_item("method", method).ok()?;
    result.set_item("index", index).ok()?;
    result.set_item("field", field).ok()?;
    result.set_item("literals", literals).ok()?;
    Some(result)
}
