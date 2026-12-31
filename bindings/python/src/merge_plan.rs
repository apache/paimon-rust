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

use std::collections::{BTreeMap, BTreeSet};

use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use paimon::spec::{Datum, Predicate, PredicateOperator as Op, ROW_ID_FIELD_NAME as ROW_ID};
use paimon_datafusion::MergePlan;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyMapping};

use crate::error::to_py_err;
use crate::merge_types::{AssignmentValue, Assignments, PyWhenMatched, PyWhenNotMatched};

/// Input columns and the exact Arrow output of one distributed MERGE branch.
#[pyclass(name = "MergeProjection", module = "pypaimon_rust", frozen, get_all)]
pub struct PyMergeProjection {
    target_columns: Vec<String>,
    source_columns: Vec<String>,
    output_schema: Py<PyAny>,
}

pub(crate) fn matched_output_schema(fields: Vec<FieldRef>) -> Schema {
    let row_id = Field::new(ROW_ID, DataType::Int64, false);
    Schema::new(
        std::iter::once(row_id.into())
            .chain(fields)
            .collect::<Vec<_>>(),
    )
}

/// Prepared local clauses never need to be materialized as Python lists.
#[pyclass(name = "PreparedMerge", module = "pypaimon_rust", frozen)]
pub struct PreparedMerge {
    #[pyo3(get)]
    pub(crate) on: Vec<(String, String)>,
    pub(crate) matched: Vec<PyWhenMatched>,
    pub(crate) inserts: Vec<PyWhenNotMatched>,
    #[pyo3(get)]
    pub(crate) self_merge: bool,
}

/// The source scan and the active branches of an ordered MERGE.
#[pyclass(name = "MergePlan", module = "pypaimon_rust", frozen, get_all)]
pub struct PyMergePlan {
    updates: Option<Py<PyMergeProjection>>,
    deletes: Option<Py<PyMergeProjection>>,
    inserts: Option<Py<PyMergeProjection>>,
    source_projection: Vec<String>,
    scan_predicate: Option<Py<PyDict>>,
}

#[pymethods]
impl PyMergePlan {
    /// Keep ON pairs ordered when converting either form of the Python API.
    #[staticmethod]
    fn normalize_on(on: &Bound<'_, PyAny>) -> PyResult<(Vec<String>, Vec<String>)> {
        let (target, source) = if on.hasattr("items")? {
            let pairs: Vec<(String, String)> = on.cast::<PyMapping>()?.items()?.extract()?;
            pairs.into_iter().unzip()
        } else {
            let names = on
                .try_iter()?
                .map(|item| item?.extract::<String>())
                .collect::<PyResult<Vec<_>>>()?;
            (names.clone(), names)
        };
        if target.is_empty() {
            return Err(PyValueError::new_err("'on' must be non-empty."));
        }
        Ok((target, source))
    }

    /// Validate the target before Ray starts reading or shuffling the source.
    #[staticmethod]
    fn distributed_keys(
        table: &crate::table::PyTable,
        on: &Bound<'_, PyAny>,
        same_table: bool,
        has_delete: bool,
    ) -> PyResult<(Vec<String>, Vec<String>, bool)> {
        let (targets, sources) = Self::normalize_on(on)?;
        let options = table.native()?.schema().core_options();
        for (valid, option) in [
            (options.data_evolution_enabled(), "data-evolution.enabled"),
            (options.row_tracking_enabled(), "row-tracking.enabled"),
            (
                !has_delete || options.deletion_vectors_enabled(),
                "deletion-vectors.enabled",
            ),
        ] {
            if !valid {
                return Err(PyValueError::new_err(format!(
                    "merge_into requires '{option}' = 'true'."
                )));
            }
        }
        let self_merge = same_table && targets == [ROW_ID] && sources == [ROW_ID];
        Ok((targets, sources, self_merge))
    }

    /// Metadata columns of a table source are visible only as explicit join keys.
    #[staticmethod]
    #[pyo3(signature = (names, keys, required, *, table_source=false))]
    fn validate_source_columns(
        py: Python<'_>,
        names: Vec<String>,
        keys: Vec<String>,
        mut required: BTreeSet<String>,
        table_source: bool,
    ) -> PyResult<()> {
        let known = names.iter().collect::<BTreeSet<_>>();
        if table_source {
            for key in keys {
                required.remove(&key);
            }
        } else {
            let missing = keys
                .iter()
                .filter(|name| !known.contains(name))
                .collect::<Vec<_>>();
            if !missing.is_empty() {
                return Err(PyValueError::new_err(format!(
                    "'on' columns {} missing from source schema {}.",
                    PyList::new(py, missing)?.repr()?,
                    PyList::new(py, names)?.repr()?
                )));
            }
        }
        required.retain(|name| !known.contains(name));
        if !required.is_empty() {
            let missing = required.into_iter().collect::<Vec<_>>();
            return Err(PyValueError::new_err(format!(
                "source is missing columns {} referenced by SET spec",
                PyList::new(py, missing)?.repr()?
            )));
        }
        Ok(())
    }

    /// Resolve ordered SET specs into typed actions and required source columns.
    #[staticmethod]
    #[pyo3(signature = (target_columns, on, when_matched, when_not_matched, *, partition_keys=Vec::new(), self_merge=false, read_columns=Vec::new()))]
    #[allow(clippy::too_many_arguments)]
    fn prepare_clauses(
        py: Python<'_>,
        target_columns: Vec<String>,
        on: std::collections::HashMap<String, String>,
        when_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        when_not_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        partition_keys: Vec<String>,
        self_merge: bool,
        read_columns: Vec<String>,
    ) -> PyResult<crate::merge_types::PreparedClauses> {
        let unknown = read_columns
            .iter()
            .find(|column| !target_columns.contains(column));
        let result = crate::merge_types::prepare_clauses(
            target_columns,
            on,
            when_matched,
            when_not_matched,
            partition_keys,
            self_merge,
        )?;
        if !read_columns.is_empty() {
            let has_callback = result.0.iter().any(|c| {
                c.assignments
                    .iter()
                    .any(|(_, a)| matches!(&a.borrow(py).value, AssignmentValue::Function(_)))
            });
            if !has_callback {
                return Err(PyValueError::new_err(
                    "read_columns requires a callable SET value.",
                ));
            }
            if let Some(name) = unknown {
                return Err(PyValueError::new_err(format!(
                    "Read column '{name}' is not in target."
                )));
            }
        }
        Ok(result)
    }

    /// Prepare the ordered keys and clauses together for TableUpdate.merge_into.
    /// Only the caller knows if the source and target refer to the same read view.
    #[staticmethod]
    #[pyo3(signature = (target_columns, on, when_matched, when_not_matched, *, partition_keys=Vec::new(), source_columns=None, same_view=false))]
    pub(crate) fn prepare(
        target_columns: Vec<String>,
        on: &Bound<'_, PyAny>,
        when_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        when_not_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        partition_keys: Vec<String>,
        source_columns: Option<Vec<String>>,
        same_view: bool,
    ) -> PyResult<PreparedMerge> {
        let (targets, sources) = Self::normalize_on(on)?;
        let self_merge = same_view && targets == [ROW_ID] && sources == [ROW_ID];
        let pairs = targets
            .into_iter()
            .zip(sources.iter().cloned())
            .collect::<Vec<_>>();
        let (matched, inserts, required) = crate::merge_types::prepare_clauses(
            target_columns,
            pairs.iter().cloned().collect(),
            when_matched,
            when_not_matched,
            partition_keys,
            self_merge,
        )?;
        if let Some(names) = source_columns {
            Self::validate_source_columns(on.py(), names, sources, required, true)?;
        }
        Ok(PreparedMerge {
            on: pairs,
            matched,
            inserts,
            self_merge,
        })
    }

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
        mut schema: Schema,
        source: Option<Vec<String>>,
        on: Vec<(String, String)>,
        matched: Vec<Py<PyWhenMatched>>,
        inserts: Vec<Py<PyWhenNotMatched>>,
        read_columns: Vec<String>,
    ) -> PyResult<Self> {
        // A scan may include the virtual row ID. It is a join key, never a writable field.
        if schema.column_with_name(ROW_ID).is_some() {
            schema.fields = schema
                .fields
                .iter()
                .filter(|f| f.name() != ROW_ID)
                .cloned()
                .collect();
        }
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
        let join_target: Vec<_> = on.iter().map(|(t, _)| t.clone()).collect();
        for (t, s) in on {
            if t != ROW_ID && schema.column_with_name(&t).is_none() {
                return Err(PyValueError::new_err(format!(
                    "unknown target column '{t}'"
                )));
            }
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
        let matched_projection = |plan: &MergePlan, fields: Vec<FieldRef>| {
            let mut needed = plan.target_columns.clone();
            if self_merge {
                needed.extend(plan.source_columns.iter().cloned());
            }
            // The target scan always supplies its virtual row ID, including
            // when a different source joins on it.
            needed.remove(ROW_ID);
            let mut target_columns = vec![ROW_ID.to_owned()];
            target_columns.extend(project(&target, &needed, "target")?);
            let source_columns = if self_merge {
                Vec::new()
            } else {
                project(source, &plan.source_columns, "source")?
            };
            Py::new(
                py,
                PyMergeProjection {
                    target_columns,
                    source_columns,
                    output_schema: matched_output_schema(fields).to_pyarrow(py)?.unbind(),
                },
            )
        };
        // DELETE consumes the same ordered conditions, but no UPDATE assignments.
        let deletes = matched
            .iter()
            .any(|c| c.delete)
            .then(|| matched_projection(&update, Vec::new()))
            .transpose()?;
        // Like Spark's Data Evolution MERGE, emit changed fields in target order.
        let mut assigned = BTreeMap::new();
        let mut update_count = 0;
        for clause in matched.iter().filter(|c| !c.delete) {
            update_count += 1;
            for (name, _) in &clause.assignments {
                let index = schema
                    .index_of(name)
                    .map_err(|e| PyValueError::new_err(e.to_string()))?;
                *assigned.entry(index).or_insert(0) += 1;
            }
            if self_merge && !read_columns.is_empty() {
                assignments(py, &mut update, &clause.assignments, &read_columns, &[]);
            } else {
                assignments(py, &mut update, &clause.assignments, &target, source);
            }
        }
        let mut fields = Vec::with_capacity(assigned.len());
        for (index, count) in assigned {
            let field = &schema.fields()[index];
            if count < update_count {
                update.target_columns.insert(field.name().clone());
            }
            fields.push(field.clone());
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
        // Validate even an identity UPDATE. It can win a WHEN, but writes no column files.
        let has_assignments = !fields.is_empty();
        let updates = (update_count > 0)
            .then(|| matched_projection(&update, fields))
            .transpose()?
            .filter(|_| has_assignments);
        let inserts = if inserts.is_empty() {
            None
        } else {
            Some(Py::new(
                py,
                PyMergeProjection {
                    target_columns: join_target,
                    source_columns: project(source, &insert.source_columns, "source")?,
                    output_schema: schema.to_pyarrow(py)?.unbind(),
                },
            )?)
        };
        let source_projection = if self_merge {
            Vec::new()
        } else {
            source
                .iter()
                .filter(|n| {
                    update.source_columns.contains(*n) || insert.source_columns.contains(*n)
                })
                .cloned()
                .collect()
        };
        let scan_predicate = update
            .scan_predicate
            .as_ref()
            .and_then(|p| scan_filter(py, p))
            .map(Bound::unbind);
        Ok(Self {
            updates,
            deletes,
            inserts,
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
