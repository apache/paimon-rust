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

//! Immutable Python descriptions of core MERGE clauses and assignments.

use std::collections::{BTreeSet, HashMap};

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyMapping, PyTuple};
use pyo3::{PyTraverseError, PyVisit};

pub(crate) enum AssignmentValue {
    SourceColumn(String),
    TargetColumn(String),
    Literal(Py<PyAny>),
    Function(Py<PyAny>),
}

/// A typed column reference, literal, or function evaluated for selected rows.
#[pyclass(name = "MergeAssignment", module = "pypaimon_rust", frozen)]
pub struct PyMergeAssignment {
    pub(crate) value: AssignmentValue,
}

impl PyMergeAssignment {
    /// Resolve a SET value without wrapping each column reference in Python.
    /// Use literal() for a literal string starting with "s." or "t.".
    fn from_value(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        if let Ok(text) = value.cast::<pyo3::types::PyString>() {
            let text = text.to_cow()?;
            if let Some(name) = text.strip_prefix("s.") {
                return Ok(Self::source_column(name.to_owned()));
            }
            if let Some(name) = text.strip_prefix("t.") {
                return Ok(Self::target_column(name.to_owned()));
            }
        }
        Ok(Self::literal(value.clone().unbind()))
    }
}

#[pymethods]
impl PyMergeAssignment {
    #[staticmethod]
    fn source_column(name: String) -> Self {
        Self {
            value: AssignmentValue::SourceColumn(name),
        }
    }

    #[staticmethod]
    fn target_column(name: String) -> Self {
        Self {
            value: AssignmentValue::TargetColumn(name),
        }
    }

    #[staticmethod]
    fn literal(value: Py<PyAny>) -> Self {
        Self {
            value: AssignmentValue::Literal(value),
        }
    }

    #[staticmethod]
    fn function(function: Py<PyAny>, py: Python<'_>) -> PyResult<Self> {
        if !function.bind(py).is_callable() {
            return Err(PyTypeError::new_err(
                "MergeAssignment.function requires a callable",
            ));
        }
        Ok(Self {
            value: AssignmentValue::Function(function),
        })
    }

    // Ray transports the already resolved description. Reconstruct through
    // typed factories so escaped literals cannot turn back into references.
    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, Py<PyTuple>)> {
        let (name, args) = match &self.value {
            AssignmentValue::Literal(v) => ("literal", (v,).into_pyobject(py)?),
            AssignmentValue::Function(v) => ("function", (v,).into_pyobject(py)?),
            AssignmentValue::SourceColumn(v) => ("source_column", (v,).into_pyobject(py)?),
            AssignmentValue::TargetColumn(v) => ("target_column", (v,).into_pyobject(py)?),
        };
        Ok((py.get_type::<Self>().getattr(name)?.unbind(), args.unbind()))
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        match &self.value {
            AssignmentValue::Literal(value) | AssignmentValue::Function(value) => visit.call(value),
            AssignmentValue::SourceColumn(_) | AssignmentValue::TargetColumn(_) => Ok(()),
        }
    }
}

pub(crate) type Assignments = Vec<(String, Py<PyMergeAssignment>)>;

fn assignments(values: &Bound<'_, PyMapping>) -> PyResult<Assignments> {
    let entries: Vec<(String, Bound<'_, PyAny>)> = values.items()?.extract()?;
    entries
        .into_iter()
        .map(|(name, value)| {
            let assignment = if let Ok(typed) = value.cast::<PyMergeAssignment>() {
                typed.clone().unbind()
            } else {
                Py::new(values.py(), PyMergeAssignment::from_value(&value)?)?
            };
            Ok((name, assignment))
        })
        .collect()
}

fn assignment_dict<'py>(py: Python<'py>, values: &Assignments) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    for (name, value) in values {
        dict.set_item(name, value)?;
    }
    Ok(dict)
}

pub(crate) type ClauseInput<'py> = (Option<String>, Bound<'py, PyAny>);
pub(crate) type PreparedClauses = (Vec<PyWhenMatched>, Vec<PyWhenNotMatched>, BTreeSet<String>);

/// Resolve the public SET syntax once for both local and distributed plans.
/// DELETE is represented by a missing matched spec. An identity UPDATE must
/// remain in the ordered list even when it writes no columns.
pub(crate) fn prepare_clauses(
    target: Vec<String>,
    on: HashMap<String, String>,
    matched: Vec<ClauseInput<'_>>,
    inserts: Vec<ClauseInput<'_>>,
    partitions: Vec<String>,
    self_merge: bool,
) -> PyResult<PreparedClauses> {
    if matched.is_empty() && inserts.is_empty() {
        return Err(PyValueError::new_err(
            "At least one of when_matched or when_not_matched must be non-empty.",
        ));
    }
    for (label, clauses) in [("when_matched", &matched), ("when_not_matched", &inserts)] {
        if let Some(index) = clauses
            .iter()
            .take(clauses.len().saturating_sub(1))
            .position(|(c, _)| c.is_none())
        {
            return Err(PyValueError::new_err(format!("Only the last {label} clause may omit its condition. Clause at index {index} has no condition, making subsequent clauses unreachable.")));
        }
    }
    if self_merge && !inserts.is_empty() {
        return Err(PyValueError::new_err("Self-merge (source == target with ON _ROW_ID) does not support WHEN NOT MATCHED clauses."));
    }
    let mut required = BTreeSet::new();
    let names = target.iter().collect::<BTreeSet<_>>();
    let mut resolve = |spec: Bound<'_, PyAny>, insert: bool| -> PyResult<Assignments> {
        let py = spec.py();
        let mut values = if spec.cast::<pyo3::types::PyString>().is_ok() && spec.eq("*")? {
            target
                .iter()
                .map(|name| {
                    let src = on.get(name).unwrap_or(name);
                    Ok((
                        name.clone(),
                        Py::new(py, PyMergeAssignment::source_column(src.clone()))?,
                    ))
                })
                .collect::<PyResult<Assignments>>()?
        } else {
            let mapping = spec
                .cast::<PyMapping>()
                .map_err(|_| PyTypeError::new_err("SET spec must be '*' or a mapping"))?;
            let values = assignments(mapping)?;
            if values.is_empty() {
                return Err(PyValueError::new_err("SET spec must not be empty"));
            }
            values
        };
        if insert {
            for name in &target {
                if let Some(source) = on.get(name) {
                    if !values.iter().any(|(key, _)| key == name) {
                        values.push((
                            name.clone(),
                            Py::new(py, PyMergeAssignment::source_column(source.clone()))?,
                        ));
                    }
                }
            }
        }
        let mut result = Vec::with_capacity(values.len());
        for (name, value) in values {
            let check = |key: &String| {
                if names.contains(key) {
                    Ok(())
                } else {
                    Err(PyValueError::new_err(format!(
                        "SET spec references unknown target column '{key}'"
                    )))
                }
            };
            check(&name)?;
            match &value.borrow(py).value {
                AssignmentValue::SourceColumn(column) => {
                    required.insert(column.clone());
                }
                AssignmentValue::TargetColumn(column) => {
                    if insert {
                        return Err(PyValueError::new_err(format!("INSERT spec must not reference target columns (t.*), but found: 't.{column}'")));
                    }
                    check(column)?;
                    if *column == name {
                        continue;
                    }
                }
                _ => {}
            }
            if !insert && partitions.contains(&name) {
                return Err(PyValueError::new_err(format!("merge_into does not support updating partition columns ['{name}']; cross-partition row movement is not implemented.")));
            }
            result.push((name, value));
        }
        Ok(result)
    };
    let mut updates = Vec::with_capacity(matched.len());
    for (condition, spec) in matched {
        updates.push(if spec.is_none() {
            PyWhenMatched::delete(condition)
        } else {
            PyWhenMatched {
                condition,
                delete: false,
                assignments: resolve(spec, false)?,
            }
        });
    }
    let mut appends = Vec::with_capacity(inserts.len());
    for (condition, spec) in inserts {
        appends.push(PyWhenNotMatched {
            condition,
            assignments: resolve(spec, true)?,
        });
    }
    Ok((updates, appends, required))
}

/// An ordered WHEN MATCHED UPDATE or DELETE branch.
#[pyclass(name = "WhenMatched", module = "pypaimon_rust", frozen)]
pub struct PyWhenMatched {
    pub(crate) condition: Option<String>,
    pub(crate) delete: bool,
    pub(crate) assignments: Assignments,
}

#[pymethods]
impl PyWhenMatched {
    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, Py<PyTuple>)> {
        let (name, args) = if self.delete {
            ("delete", (&self.condition,).into_pyobject(py)?)
        } else {
            (
                "update",
                (assignment_dict(py, &self.assignments)?, &self.condition).into_pyobject(py)?,
            )
        };
        Ok((py.get_type::<Self>().getattr(name)?.unbind(), args.unbind()))
    }

    #[staticmethod]
    #[pyo3(signature = (assignments, condition=None))]
    fn update(assignments: &Bound<'_, PyMapping>, condition: Option<String>) -> PyResult<Self> {
        Ok(Self {
            condition,
            delete: false,
            assignments: self::assignments(assignments)?,
        })
    }

    #[staticmethod]
    #[pyo3(signature = (condition=None))]
    fn delete(condition: Option<String>) -> Self {
        Self {
            condition,
            delete: true,
            assignments: Vec::new(),
        }
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for (_, value) in &self.assignments {
            visit.call(value)?;
        }
        Ok(())
    }
}

/// An ordered WHEN NOT MATCHED INSERT branch.
#[pyclass(name = "WhenNotMatched", module = "pypaimon_rust", frozen)]
pub struct PyWhenNotMatched {
    pub(crate) condition: Option<String>,
    pub(crate) assignments: Assignments,
}

#[pymethods]
impl PyWhenNotMatched {
    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, Py<PyTuple>)> {
        let args = (assignment_dict(py, &self.assignments)?, &self.condition).into_pyobject(py)?;
        Ok((py.get_type::<Self>().into_any().unbind(), args.unbind()))
    }

    #[new]
    #[pyo3(signature = (assignments, condition=None))]
    fn new(assignments: &Bound<'_, PyMapping>, condition: Option<String>) -> PyResult<Self> {
        Ok(Self {
            condition,
            assignments: self::assignments(assignments)?,
        })
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for (_, value) in &self.assignments {
            visit.call(value)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::ffi::c_str;

    #[test]
    fn typed_factories_validate_descriptions_and_snapshot_assignments() {
        Python::attach(|py| {
            let locals = pyo3::types::PyDict::new(py);
            locals
                .set_item("MergeAssignment", py.get_type::<PyMergeAssignment>())
                .unwrap();
            locals
                .set_item("WhenMatched", py.get_type::<PyWhenMatched>())
                .unwrap();
            locals
                .set_item("WhenNotMatched", py.get_type::<PyWhenNotMatched>())
                .unwrap();
            py.run(
                c_str!(
                    r#"
from types import MappingProxyType
value = MergeAssignment.source_column('value')
mapping = {'value': value}
matched = WhenMatched.update(MappingProxyType(mapping), condition='"s.value" > 0')
unmatched = WhenNotMatched(mapping)
mapping.clear()
literal_update = WhenMatched.update({'value': 1})
literal_insert = WhenNotMatched({'value': 1})
for make in [
    lambda: MergeAssignment(),
    lambda: MergeAssignment.source_column(1),
    lambda: MergeAssignment.target_column(None),
    lambda: MergeAssignment.function(1),
    lambda: WhenMatched(),
    lambda: WhenMatched.update({1: value}),
    lambda: WhenMatched.update({'value': value}, condition={'sql': 'true'}),
    lambda: WhenMatched.delete(condition={'sql': 'true'}),
    lambda: WhenNotMatched({'value': value}, condition={'sql': 'true'}),
]:
    try:
        make()
    except TypeError:
        pass
    else:
        raise AssertionError('untyped MERGE description was accepted')
for description in [value, matched, unmatched]:
    try:
        description.condition = None
    except AttributeError:
        pass
    else:
        raise AssertionError('MERGE description was mutable')
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let matched = locals
                .get_item("matched")
                .unwrap()
                .unwrap()
                .extract::<PyRef<PyWhenMatched>>()
                .unwrap();
            let unmatched = locals
                .get_item("unmatched")
                .unwrap()
                .unwrap()
                .extract::<PyRef<PyWhenNotMatched>>()
                .unwrap();
            for name in ["literal_update", "literal_insert"] {
                let clause = locals.get_item(name).unwrap().unwrap();
                let assignments = if let Ok(update) = clause.extract::<PyRef<PyWhenMatched>>() {
                    update.assignments[0].1.clone_ref(py)
                } else {
                    clause
                        .extract::<PyRef<PyWhenNotMatched>>()
                        .unwrap()
                        .assignments[0]
                        .1
                        .clone_ref(py)
                };
                let assignment = assignments.borrow(py);
                let AssignmentValue::Literal(value) = &assignment.value else {
                    panic!("expected a literal assignment")
                };
                assert_eq!(value.extract::<i32>(py).unwrap(), 1);
            }
            assert_eq!(matched.assignments.len(), 1);
            assert_eq!(unmatched.assignments.len(), 1);
            assert_eq!(matched.assignments[0].0, "value");
            assert_eq!(unmatched.assignments[0].0, "value");
        });
    }
}
