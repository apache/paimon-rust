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
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use paimon::spec::{Datum, Predicate, PredicateOperator as Op, ROW_ID_FIELD_NAME as ROW_ID};
use paimon::table::MergeSource;
use paimon_datafusion::MergePlan;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyMapping, PyTuple};

use crate::error::to_py_err;
use crate::merge_execution::PyMergeBatchExecution;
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

fn ordered_on(on: &Bound<'_, PyAny>) -> PyResult<Vec<(String, String)>> {
    let pairs = if on.hasattr("items")? {
        on.cast::<PyMapping>()?.items()?.extract()?
    } else {
        on.try_iter()?
            .map(|item| {
                let name = item?.extract::<String>()?;
                Ok((name.clone(), name))
            })
            .collect::<PyResult<Vec<_>>>()?
    };
    if pairs.is_empty() {
        return Err(PyValueError::new_err("'on' must be non-empty."));
    }
    Ok(pairs)
}

/// Target-side actions resolved before a distributed source has to run.
#[pyclass(name = "MergeActions", module = "pypaimon_rust", frozen)]
pub struct PyMergeActions {
    target: Arc<Schema>,
    pub(crate) on: Vec<(String, String)>,
    #[pyo3(get)]
    pub(crate) matched: Vec<Py<PyWhenMatched>>,
    #[pyo3(get)]
    pub(crate) inserts: Vec<Py<PyWhenNotMatched>>,
    required: BTreeSet<String>,
    #[pyo3(get)]
    pub(crate) self_merge: bool,
    read_columns: Vec<String>,
}

impl PyMergeActions {
    pub(crate) fn resolve(
        table: &paimon::table::Table,
        on: &Bound<'_, PyAny>,
        when_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        when_not_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        source: Option<&MergeSource>,
        read_columns: Vec<String>,
    ) -> PyResult<Self> {
        let py = on.py();
        let schema = table.schema();
        let on = ordered_on(on)?;
        for (name, _) in &on {
            if name != ROW_ID && !schema.fields().iter().any(|f| f.name() == name) {
                return Err(PyValueError::new_err(format!(
                    "unknown target column '{name}'"
                )));
            }
        }
        let self_merge =
            source.is_some_and(|s| paimon::table::internal::can_self_merge(table, s, &on));
        let options = schema.core_options();
        let has_delete = when_matched.iter().any(|(_, spec)| spec.is_none());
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
        let (matched, inserts, required) = crate::merge_types::prepare_clauses(
            schema
                .fields()
                .iter()
                .map(|f| f.name().to_owned())
                .collect(),
            on.iter().cloned().collect(),
            when_matched,
            when_not_matched,
            schema.partition_keys().to_vec(),
            self_merge,
        )?;
        if !read_columns.is_empty() {
            let has_callback = matched.iter().any(|c| {
                c.assignments
                    .iter()
                    .any(|(_, a)| matches!(&a.borrow(py).value, AssignmentValue::Function(_)))
            });
            if !has_callback {
                return Err(PyValueError::new_err(
                    "read_columns requires a callable SET value.",
                ));
            }
            if let Some(name) = read_columns.iter().find(|name| {
                !schema
                    .fields()
                    .iter()
                    .any(|field| field.name() == name.as_str())
            }) {
                return Err(PyValueError::new_err(format!(
                    "Read column '{name}' is not in target."
                )));
            }
        }
        Ok(Self {
            target: paimon::arrow::build_target_arrow_schema(schema.fields()).map_err(to_py_err)?,
            on,
            matched: matched
                .into_iter()
                .map(|c| Py::new(py, c))
                .collect::<PyResult<_>>()?,
            inserts: inserts
                .into_iter()
                .map(|c| Py::new(py, c))
                .collect::<PyResult<_>>()?,
            required,
            self_merge,
            read_columns,
        })
    }

    /// A table reader resolves the ON keys, including explicitly requested metadata.
    pub(crate) fn validate_source(
        &self,
        py: Python<'_>,
        names: Vec<&str>,
        table_source: bool,
    ) -> PyResult<()> {
        let mut known = names.iter().copied().collect::<BTreeSet<_>>();
        if table_source {
            known.extend(self.source_keys());
        } else {
            let missing = self
                .source_keys()
                .into_iter()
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
        let missing = self
            .required
            .iter()
            .filter(|name| !known.contains(name.as_str()))
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(PyValueError::new_err(format!(
                "source is missing columns {} referenced by SET spec",
                PyList::new(py, missing)?.repr()?
            )));
        }
        Ok(())
    }
}

#[pymethods]
impl PyMergeActions {
    #[getter]
    fn target_keys(&self) -> Vec<&str> {
        self.on.iter().map(|(t, _)| t.as_str()).collect()
    }

    #[getter]
    fn source_keys(&self) -> Vec<&str> {
        self.on.iter().map(|(_, s)| s.as_str()).collect()
    }

    #[getter]
    fn source_to_target(&self) -> Vec<(&str, &str)> {
        self.on
            .iter()
            .map(|(t, s)| (s.as_str(), t.as_str()))
            .collect()
    }

    /// Validate source references and derive the projections for each active branch.
    #[pyo3(signature = (source_columns=None))]
    fn plan(&self, py: Python<'_>, source_columns: Option<Vec<String>>) -> PyResult<PyMergePlan> {
        let source = if self.self_merge {
            let names = self
                .target
                .fields
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            self.validate_source(py, names, true)?;
            None
        } else {
            let names = source_columns
                .ok_or_else(|| PyValueError::new_err("MERGE join needs source columns"))?;
            self.validate_source(py, names.iter().map(String::as_str).collect(), false)?;
            Some(names)
        };
        PyMergePlan::plan(
            py,
            self.target.as_ref().clone(),
            source,
            &self.on,
            &self.matched,
            &self.inserts,
            &self.read_columns,
        )
    }
}

/// The source scan and the active branches of an ordered MERGE.
#[pyclass(name = "MergePlan", module = "pypaimon_rust", frozen, get_all)]
pub struct PyMergePlan {
    updates: Option<Py<PyMergeProjection>>,
    self_merge_execution: Option<Py<PyMergeBatchExecution>>,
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
        Ok(ordered_on(on)?.into_iter().unzip())
    }

    #[staticmethod]
    #[pyo3(signature = (table, on, *, when_matched=Vec::new(), when_not_matched=Vec::new(), source_read=None, read_columns=Vec::new()))]
    fn resolve(
        table: &crate::table::PyTable,
        on: &Bound<'_, PyAny>,
        when_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        when_not_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        source_read: Option<&crate::read::PyReadBuilder>,
        read_columns: Vec<String>,
    ) -> PyResult<PyMergeActions> {
        let source = source_read
            .map(crate::read::PyReadBuilder::merge_source)
            .transpose()?;
        PyMergeActions::resolve(
            table.native()?,
            on,
            when_matched,
            when_not_matched,
            source.as_ref(),
            read_columns,
        )
    }

    /// Resolve ordered SET specs into typed actions and required source columns.
    #[staticmethod]
    #[pyo3(signature = (target_columns, on, when_matched, when_not_matched, *, partition_keys=Vec::new(), self_merge=false))]
    fn prepare_clauses(
        target_columns: Vec<String>,
        on: std::collections::HashMap<String, String>,
        when_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        when_not_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        partition_keys: Vec<String>,
        self_merge: bool,
    ) -> PyResult<crate::merge_types::PreparedClauses> {
        crate::merge_types::prepare_clauses(
            target_columns,
            on,
            when_matched,
            when_not_matched,
            partition_keys,
            self_merge,
        )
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
            &on,
            &when_matched,
            &when_not_matched,
            &[],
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
            &[],
            &when_matched,
            &[],
            &read_columns,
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
        on: &[(String, String)],
        when_matched: &[Py<PyWhenMatched>],
        inserts: &[Py<PyWhenNotMatched>],
        read_columns: &[String],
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
        let matched = when_matched
            .iter()
            .map(|c| c.borrow(py))
            .collect::<Vec<_>>();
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
            if t != ROW_ID && schema.column_with_name(t).is_none() {
                return Err(PyValueError::new_err(format!(
                    "unknown target column '{t}'"
                )));
            }
            update.target_columns.insert(t.clone());
            insert.source_columns.insert(s.clone());
            update.source_columns.insert(s.clone());
        }
        let project = |columns: &[String], needed: &BTreeSet<String>, side: &str| {
            let selected: Vec<_> = columns
                .iter()
                .filter(|n| needed.contains(*n))
                .cloned()
                .collect();
            if selected.len() != needed.len() {
                if let Some(missing) = needed
                    .iter()
                    .find(|name| !(columns.contains(name) || self_merge && name.as_str() == ROW_ID))
                {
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
                assignments(py, &mut update, &clause.assignments, read_columns, &[]);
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
        // The scan also needs columns used only by conditions or ordinary
        // assignments. Keep the callback's requested order independent of it.
        let self_merge_execution = if let Some(projection) =
            updates.as_ref().or(deletes.as_ref()).filter(|_| self_merge)
        {
            let mut seen = BTreeSet::new();
            let mut columns = Vec::new();
            if !read_columns.is_empty() {
                for name in read_columns {
                    if name != ROW_ID && seen.insert(name) {
                        columns.push(name.clone());
                    }
                }
                columns.push(ROW_ID.to_owned());
            }
            let execution = PyMergeBatchExecution::self_merge(
                projection.borrow(py).output_schema.bind(py),
                PyTuple::new(py, when_matched)?.unbind(),
                columns,
            )?;
            Some(Py::new(py, execution)?)
        } else {
            None
        };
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
            self_merge_execution,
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
