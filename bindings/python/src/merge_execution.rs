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

//! Arrow and Python transport for the core prejoined MERGE evaluator.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use arrow::record_batch::RecordBatch;
use paimon::spec::ROW_ID_FIELD_NAME as ROW_ID;
use paimon::table::{
    evaluate_merge_actions, MergeActionOutput, MergeAssignment, UpdateAssignment, WhenMatched,
    WhenNotMatched,
};
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyList, PyTuple};

use crate::error::to_py_err;

#[pyclass(name = "MergeBatchExecution", module = "pypaimon_rust")]
pub struct PyMergeBatchExecution {
    input: Option<SchemaRef>,
    output_schema: SchemaRef,
    clauses: Py<PyTuple>,
    output: MergeActionOutput,
    layout: MergeInput,
    compiled: PyOnceLock<CompiledMerge>,
}

/// A self-merge reads one unqualified scan. Joins may coalesce key pairs.
enum MergeInput {
    Joined(Vec<(String, String)>),
    SelfMerge { projection: Vec<String> },
}

struct CompiledMerge {
    input_schema: SchemaRef,
    matched_input: Option<MatchedInput>,
    row_id_index: Option<usize>,
    output_schema: SchemaRef,
    target_schema: SchemaRef,
    matched: Vec<WhenMatched>,
    not_matched: Vec<WhenNotMatched>,
    output: MergeActionOutput,
    callback_error: Arc<Mutex<Option<PyErr>>>,
    execution: Mutex<()>,
}

/// Arrow joins may coalesce ON keys. Resolve source aliases and the action
/// row ID once at compilation, then reuse the input arrays across batches.
struct MatchedInput {
    schema: SchemaRef,
    indices: Vec<usize>,
}

fn unique_row_id(schema: &Schema, name: &str) -> PyResult<Option<usize>> {
    let mut matches = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name() == name);
    let index = matches.next().map(|(index, _)| index);
    if matches.next().is_some() {
        return Err(PyValueError::new_err(format!(
            "Matched MERGE has ambiguous row ID field {name}"
        )));
    }
    Ok(index)
}

fn joined_columns(
    schema: &Schema,
    keys: &[(String, String)],
) -> (Vec<arrow::datatypes::FieldRef>, Vec<usize>) {
    let mut fields = schema.fields().to_vec();
    let mut indices: Vec<_> = (0..fields.len()).collect();
    for (source, target) in keys {
        let target_name = format!("t.{target}");
        let Some((index, _)) = schema.column_with_name(&target_name).or_else(|| {
            if target == ROW_ID {
                schema.column_with_name(target)
            } else {
                None
            }
        }) else {
            continue;
        };
        let alias = format!("s.{source}");
        let field = Arc::new(schema.field(index).clone().with_name(&alias));
        if let Some(existing) = fields.iter().position(|f| f.name() == &alias) {
            fields[existing] = field;
            indices[existing] = index;
        } else {
            fields.push(field);
            indices.push(index);
        }
    }
    (fields, indices)
}

/// Conditions see the full join. All callbacks on each side share one
/// projection, compiled from that side's first batch (local joins can
/// supply a different schema for inserts).
pub(crate) fn project_callbacks(
    matched: &mut [WhenMatched],
    inserts: &mut [WhenNotMatched],
    on: &[(String, String)],
    columns: &[String],
) {
    let keys: Arc<[_]> = on.iter().map(|(t, s)| (s.clone(), t.clone())).collect();
    let columns: Arc<[_]> = columns.into();
    let updates = Arc::new(OnceLock::new());
    let appends = Arc::new(OnceLock::new());
    let assignments = matched
        .iter_mut()
        .map(|c| (&mut c.assignments, &updates, true))
        .chain(
            inserts
                .iter_mut()
                .map(|c| (&mut c.assignments, &appends, false)),
        );
    for (values, projection, matched) in assignments {
        for (_, assignment) in values {
            let MergeAssignment::Value(UpdateAssignment::Function(function)) = assignment else {
                continue;
            };
            let original = function.clone();
            // Inserts have the original source keys and a synthetic action ID.
            let keys = if matched {
                Arc::clone(&keys)
            } else {
                Arc::from([])
            };
            let columns = Arc::clone(&columns);
            let projection = Arc::clone(projection);
            *function = Arc::new(move |batches| {
                let Some(first) = batches.first() else {
                    return original(batches);
                };
                let view = projection
                    .get_or_init(|| MatchedInput::callback(&first.schema(), &keys, &columns))
                    .as_ref()
                    .map_err(|message| paimon::Error::DataInvalid {
                        message: message.clone(),
                        source: None,
                    })?;
                let projected = batches
                    .iter()
                    .map(|batch| {
                        view.apply(batch).map_err(|e| paimon::Error::DataInvalid {
                            message: e.to_string(),
                            source: None,
                        })
                    })
                    .collect::<paimon::Result<Vec<_>>>()?;
                original(&projected)
            });
        }
    }
}

impl MatchedInput {
    fn callback(
        schema: &Schema,
        keys: &[(String, String)],
        columns: &[String],
    ) -> Result<Self, String> {
        let mut view = Vec::new();
        if columns.is_empty() {
            let (fields, indices) = joined_columns(schema, keys);
            view.extend(fields.into_iter().zip(indices).filter(|(field, _)| {
                field.name().starts_with("s.") || field.name().starts_with("t.")
            }));
            view.sort_by(|a, b| a.0.name().cmp(b.0.name()));
        } else {
            for name in columns {
                let (index, field) = schema
                    .column_with_name(&format!("t.{name}"))
                    .ok_or_else(|| format!("Missing MERGE callback input t.{name}"))?;
                view.push((Arc::new(field.clone().with_name(name)), index));
            }
        }
        let (fields, indices): (Vec<_>, Vec<_>) = view.into_iter().unzip();
        Ok(Self {
            schema: Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            indices,
        })
    }

    fn new(schema: &Schema, layout: &MergeInput, row_id: &str) -> PyResult<Self> {
        let canonical = unique_row_id(schema, ROW_ID)?;
        let (mut fields, mut indices, index) = match layout {
            MergeInput::Joined(pairs) => {
                let qualified = format!("t.{row_id}");
                let index = match (canonical, unique_row_id(schema, &qualified)?) {
                    (Some(index), None) if row_id == ROW_ID => index,
                    (None, Some(index)) => index,
                    (None, None) => {
                        return Err(PyValueError::new_err(format!(
                            "Matched MERGE batch needs {qualified}"
                        )))
                    }
                    _ => {
                        return Err(PyValueError::new_err(format!(
                            "Matched MERGE input has ambiguous _ROW_ID and {qualified} fields"
                        )))
                    }
                };
                let (mut fields, mut indices) = joined_columns(schema, pairs);
                // Keep the target alias available to callbacks on canonical ID-only inputs.
                if canonical.is_some() {
                    fields.push(Arc::new(schema.field(index).clone().with_name(qualified)));
                    indices.push(index);
                }
                (fields, indices, index)
            }
            MergeInput::SelfMerge { .. } => {
                let index = canonical
                    .ok_or_else(|| PyValueError::new_err("Self-merge scan needs _ROW_ID"))?;
                // Both aliases point at the same scan arrays, including the join key.
                let mut fields = Vec::new();
                let mut indices = Vec::new();
                for side in ["t", "s"] {
                    for (i, field) in schema.fields().iter().enumerate() {
                        let name = format!("{side}.{}", field.name());
                        fields.push(Arc::new(field.as_ref().clone().with_name(name)));
                        indices.push(i);
                    }
                }
                (fields, indices, index)
            }
        };
        if schema.field(index).data_type() != &DataType::Int64 {
            return Err(PyValueError::new_err(
                "Matched MERGE input needs an Int64 _ROW_ID",
            ));
        }
        if canonical.is_none() || matches!(layout, MergeInput::SelfMerge { .. }) {
            fields.push(Arc::new(schema.field(index).clone().with_name("_ROW_ID")));
            indices.push(index);
        }
        Ok(Self {
            schema: Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            indices,
        })
    }

    fn apply(&self, batch: &RecordBatch) -> arrow::error::Result<RecordBatch> {
        let columns = self
            .indices
            .iter()
            .map(|i| batch.column(*i).clone())
            .collect();
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
    }
}

impl CompiledMerge {
    fn compile(
        py: Python<'_>,
        input_schema: SchemaRef,
        request: &PyMergeBatchExecution,
    ) -> PyResult<Self> {
        let output_schema = request.output_schema.clone();
        let output = request.output;
        let clauses = request.clauses.bind(py);
        // Resolve the physical row ID once. Keep the original joined field visible to
        // conditions and callbacks and expose the canonical action ID only to Core.
        let (row_id_index, matched_input) = if output == MergeActionOutput::Inserts {
            (None, None)
        } else {
            let row_id = output_schema
                .column_with_name("_ROW_ID")
                .map(|(_, field)| field)
                .or_else(|| output_schema.fields().first().map(AsRef::as_ref))
                .filter(|field| field.data_type() == &DataType::Int64)
                .ok_or_else(|| {
                    PyValueError::new_err("Matched MERGE output needs an Int64 _ROW_ID or alias")
                })?;
            (
                unique_row_id(&output_schema, row_id.name())?,
                Some(MatchedInput::new(
                    &input_schema,
                    &request.layout,
                    row_id.name(),
                )?),
            )
        };
        let condition_schema = matched_input
            .as_ref()
            .map_or_else(|| input_schema.clone(), |input| input.schema.clone());
        let target_schema = Arc::new(Schema::new_with_metadata(
            output_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(index, _)| Some(*index) != row_id_index)
                .map(|(_, field)| field.clone())
                .collect::<Vec<_>>(),
            output_schema.metadata().clone(),
        ));
        let callback_error = Arc::new(Mutex::new(None));
        let (mut matched, mut not_matched) = if output == MergeActionOutput::Inserts {
            (
                Vec::new(),
                crate::merge_into::not_matched(
                    py,
                    crate::merge_into::clauses(clauses)?,
                    condition_schema.clone(),
                    target_schema.clone(),
                    callback_error.clone(),
                )?,
            )
        } else {
            (
                crate::merge_into::matched(
                    py,
                    crate::merge_into::clauses(clauses)?,
                    condition_schema.clone(),
                    target_schema.clone(),
                    callback_error.clone(),
                    output != MergeActionOutput::Deletes,
                )?,
                Vec::new(),
            )
        };
        let projection = match &request.layout {
            MergeInput::SelfMerge { projection } => projection.as_slice(),
            MergeInput::Joined(_) => &[],
        };
        project_callbacks(&mut matched, &mut not_matched, &[], projection);
        // Deferred transforms receive a projected join. An omitted column
        // supplies a typed NULL, after resolving coalesced join keys.
        if request.input.is_none() {
            let actions = matched
                .iter_mut()
                .map(|c| &mut c.assignments)
                .chain(not_matched.iter_mut().map(|c| &mut c.assignments));
            for (name, assignment) in actions.flatten() {
                let alias = match assignment {
                    MergeAssignment::SourceColumn(column) => format!("s.{column}"),
                    MergeAssignment::TargetColumn(column) => format!("t.{column}"),
                    MergeAssignment::Value(_) => continue,
                };
                if condition_schema.column_with_name(&alias).is_none() {
                    if let Some((_, field)) = target_schema.column_with_name(name) {
                        *assignment = MergeAssignment::Value(UpdateAssignment::Scalar(
                            arrow::array::new_null_array(field.data_type(), 1),
                        ));
                    }
                }
            }
        }
        if matches!(output, MergeActionOutput::Updates | MergeActionOutput::All) {
            // The explicit output schema may request fields untouched by every
            // clause. Include them in core's shared update-column projection.
            let assigned = matched
                .iter()
                .flat_map(|clause| clause.assignments.iter().map(|(name, _)| name.clone()))
                .collect::<HashSet<_>>();
            if let Some(clause) = matched.iter_mut().find(|clause| !clause.delete) {
                for field in target_schema.fields() {
                    if !assigned.contains(field.name()) {
                        clause.assignments.push((
                            field.name().clone(),
                            MergeAssignment::TargetColumn(field.name().clone()),
                        ));
                    }
                }
            }
        }
        // Reuse core's clause and assignment validation before a worker starts
        // consuming data. Empty input cannot evaluate lazy assignment values.
        py.detach(|| {
            runtime().block_on(evaluate_merge_actions(
                target_schema.clone(),
                Vec::new(),
                Vec::new(),
                &matched,
                &not_matched,
                output,
            ))
        })
        .map_err(to_py_err)?;
        Ok(Self {
            input_schema,
            matched_input,
            row_id_index,
            output_schema,
            target_schema,
            matched,
            not_matched,
            output,
            callback_error,
            execution: Mutex::new(()),
        })
    }
}

impl PyMergeBatchExecution {
    fn prepare(
        py: Python<'_>,
        input: &Bound<'_, PyAny>,
        output_schema: SchemaRef,
        clauses: &Bound<'_, PyAny>,
        output: MergeActionOutput,
        on_pairs: Vec<(String, String)>,
    ) -> PyResult<Self> {
        let input = if input.is_none() {
            None
        } else {
            Some(Arc::new(Schema::from_pyarrow_bound(input)?))
        };
        let clauses =
            PyTuple::new(py, clauses.try_iter()?.collect::<PyResult<Vec<_>>>()?)?.unbind();
        let request = Self {
            input,
            output_schema,
            clauses,
            output,
            layout: MergeInput::Joined(on_pairs),
            compiled: PyOnceLock::new(),
        };
        if let Some(schema) = &request.input {
            request.compile(py, schema.clone())?;
        }
        Ok(request)
    }

    fn compile(&self, py: Python<'_>, schema: SchemaRef) -> PyResult<&CompiledMerge> {
        self.compiled
            .get_or_try_init(py, || CompiledMerge::compile(py, schema, self))
    }
}

#[pymethods]
impl PyMergeBatchExecution {
    #[staticmethod]
    #[pyo3(signature = (input_schema, output_schema, when_matched, on_pairs=Vec::new()))]
    fn for_matched(
        py: Python<'_>,
        input_schema: &Bound<'_, PyAny>,
        output_schema: &Bound<'_, PyAny>,
        when_matched: &Bound<'_, PyAny>,
        on_pairs: Vec<(String, String)>,
    ) -> PyResult<Self> {
        Self::prepare(
            py,
            input_schema,
            Arc::new(Schema::from_pyarrow_bound(output_schema)?),
            when_matched,
            MergeActionOutput::All,
            on_pairs,
        )
    }

    #[staticmethod]
    #[pyo3(signature = (input_schema, output_schema, when_matched, on_pairs=Vec::new()))]
    fn for_updates(
        py: Python<'_>,
        input_schema: &Bound<'_, PyAny>,
        output_schema: &Bound<'_, PyAny>,
        when_matched: &Bound<'_, PyAny>,
        on_pairs: Vec<(String, String)>,
    ) -> PyResult<Self> {
        Self::prepare(
            py,
            input_schema,
            Arc::new(Schema::from_pyarrow_bound(output_schema)?),
            when_matched,
            MergeActionOutput::Updates,
            on_pairs,
        )
    }

    #[staticmethod]
    #[pyo3(signature = (input_schema, when_matched, output_schema=None, on_pairs=Vec::new()))]
    fn for_deletes(
        py: Python<'_>,
        input_schema: &Bound<'_, PyAny>,
        when_matched: &Bound<'_, PyAny>,
        output_schema: Option<&Bound<'_, PyAny>>,
        on_pairs: Vec<(String, String)>,
    ) -> PyResult<Self> {
        let output_schema = Arc::new(match output_schema {
            Some(schema) => {
                let schema = Schema::from_pyarrow_bound(schema)?;
                if schema.fields().len() != 1 {
                    return Err(PyValueError::new_err(
                        "MERGE deletes return only the row ID",
                    ));
                }
                schema
            }
            None => crate::merge_plan::matched_output_schema(Vec::new()),
        });
        Self::prepare(
            py,
            input_schema,
            output_schema,
            when_matched,
            MergeActionOutput::Deletes,
            on_pairs,
        )
    }

    #[staticmethod]
    fn for_inserts(
        py: Python<'_>,
        input_schema: &Bound<'_, PyAny>,
        output_schema: &Bound<'_, PyAny>,
        when_not_matched: &Bound<'_, PyAny>,
    ) -> PyResult<Self> {
        Self::prepare(
            py,
            input_schema,
            Arc::new(Schema::from_pyarrow_bound(output_schema)?),
            when_not_matched,
            MergeActionOutput::Inserts,
            Vec::new(),
        )
    }

    // Only the planner and pickle reconstruction build a scan operator.
    #[staticmethod]
    #[pyo3(name = "_self_merge")]
    pub(crate) fn self_merge(
        output_schema: &Bound<'_, PyAny>,
        clauses: Py<PyTuple>,
        projection: Vec<String>,
    ) -> PyResult<Self> {
        let output_schema = Arc::new(Schema::from_pyarrow_bound(output_schema)?);
        // A delete-only projection contains just the row ID.
        let output = if output_schema.fields().len() == 1 {
            MergeActionOutput::Deletes
        } else {
            MergeActionOutput::All
        };
        Ok(Self {
            input: None,
            output_schema,
            clauses,
            output,
            layout: MergeInput::SelfMerge { projection },
            compiled: PyOnceLock::new(),
        })
    }

    // A worker receives only immutable action descriptions, never compiled callbacks.
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, Py<PyTuple>)> {
        let py = slf.py();
        let request = slf.borrow();
        let input = request
            .input
            .as_ref()
            .map(|s| s.to_pyarrow(py))
            .transpose()?;
        let output = request.output_schema.to_pyarrow(py)?;
        let clauses = request.clauses.bind(py);
        let pairs = match &request.layout {
            MergeInput::Joined(pairs) => pairs,
            MergeInput::SelfMerge { projection } => {
                let args = (output, clauses, projection).into_pyobject(py)?;
                return Ok((
                    slf.get_type().getattr("_self_merge")?.unbind(),
                    args.unbind(),
                ));
            }
        };
        let (factory, args) = match request.output {
            MergeActionOutput::Inserts => {
                ("for_inserts", (input, output, clauses).into_pyobject(py)?)
            }
            MergeActionOutput::Deletes => (
                "for_deletes",
                (input, clauses, output, pairs).into_pyobject(py)?,
            ),
            mode => (
                if mode == MergeActionOutput::All {
                    "for_matched"
                } else {
                    "for_updates"
                },
                (input, output, clauses, pairs).into_pyobject(py)?,
            ),
        };
        Ok((slf.get_type().getattr(factory)?.unbind(), args.unbind()))
    }

    fn __call__(&self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        self.execute(py, batch)
    }

    fn execute(&self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        if self.input.is_none()
            && self.output != MergeActionOutput::All
            && batch.getattr("num_rows")?.extract::<usize>()? == 0
        {
            return Ok(self
                .output_schema
                .to_pyarrow(py)?
                .call_method0("empty_table")?
                .unbind());
        }
        let schema = Schema::from_pyarrow_bound(&batch.getattr("schema")?)?;
        let execution = self.compile(py, Arc::new(schema.clone()))?;
        execution.execute(py, batch, schema)
    }
}

impl CompiledMerge {
    fn execute(
        &self,
        py: Python<'_>,
        batch: &Bound<'_, PyAny>,
        schema: Schema,
    ) -> PyResult<Py<PyAny>> {
        if &schema != self.input_schema.as_ref() {
            return Err(PyValueError::new_err(
                "MERGE batch schema differs from the compiled input schema",
            ));
        }
        let pa = py.import("pyarrow")?;
        let mut batches = if batch.is_instance(&pa.getattr("RecordBatch")?)? {
            vec![crate::arrow_input::batch_from_pyarrow(batch)?]
        } else {
            batch
                .call_method0("to_batches")?
                .try_iter()?
                .map(|batch| crate::arrow_input::batch_from_pyarrow(&batch?))
                .collect::<PyResult<Vec<_>>>()?
        };
        if batches.is_empty() {
            batches.push(RecordBatch::new_empty(self.input_schema.clone()));
        }
        let (matched, unmatched) = match &self.matched_input {
            Some(input) => (
                batches
                    .into_iter()
                    .map(|batch| {
                        input
                            .apply(&batch)
                            .map_err(|e| PyValueError::new_err(e.to_string()))
                    })
                    .collect::<PyResult<_>>()?,
                Vec::new(),
            ),
            None => (Vec::new(), batches),
        };
        let (result, callback_error) = py.detach(|| {
            // Cached operators may be called by multiple Python threads. Take
            // this lock without the GIL so callbacks retain their error owner.
            let _execution = self.execution.lock().unwrap();
            let result = runtime().block_on(evaluate_merge_actions(
                self.target_schema.clone(),
                matched,
                unmatched,
                &self.matched,
                &self.not_matched,
                self.output,
            ));
            (result, self.callback_error.lock().unwrap().take())
        });
        if let Some(error) = callback_error {
            return Err(error);
        }
        let actions = result.map_err(to_py_err)?;
        let mut delete_ids = None;
        let batches = match self.output {
            MergeActionOutput::Updates => actions.updates,
            MergeActionOutput::Inserts => actions.inserts,
            MergeActionOutput::Deletes => vec![RecordBatch::try_new(
                self.output_schema.clone(),
                vec![Arc::new(Int64Array::from(actions.deletes))],
            )
            .map_err(|error| PyValueError::new_err(error.to_string()))?],
            MergeActionOutput::All => {
                // Ray routes all joined rows of a target file group to the same
                // worker. Check the actions that survived ordered WHEN evaluation
                // across the whole group, including separate Arrow chunks.
                let deletes = Int64Array::from(actions.deletes);
                py.detach(|| validate_matched_ids(&actions.updates, &deletes))?;
                delete_ids = Some(deletes.to_data().to_pyarrow(py)?);
                actions.updates
            }
        };
        let batches = batches
            .iter()
            .map(|batch| {
                let columns = self
                    .output_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .map(|(index, field)| {
                        let name = if self.output != MergeActionOutput::Deletes
                            && self.row_id_index == Some(index)
                        {
                            "_ROW_ID"
                        } else {
                            field.name()
                        };
                        batch.column_by_name(name).cloned().ok_or_else(|| {
                            PyValueError::new_err(format!(
                                "Missing MERGE output column {}",
                                field.name()
                            ))
                        })
                    })
                    .collect::<PyResult<_>>()?;
                RecordBatch::try_new(self.output_schema.clone(), columns)
                    .map_err(|error| PyValueError::new_err(error.to_string()))?
                    .to_pyarrow(py)
            })
            .collect::<PyResult<Vec<_>>>()?;
        let table = py
            .import("pyarrow")?
            .getattr("Table")?
            .call_method1(
                "from_batches",
                (
                    PyList::new(py, batches)?,
                    self.output_schema.to_pyarrow(py)?,
                ),
            )?
            .unbind();
        match delete_ids {
            Some(ids) => Ok((table, ids).into_pyobject(py)?.into_any().unbind()),
            None => Ok(table),
        }
    }
}

fn validate_matched_ids(updates: &[RecordBatch], deletes: &Int64Array) -> PyResult<()> {
    let mut seen = HashSet::new();
    for ids in updates
        .iter()
        .map(|batch| {
            batch
                .column_by_name("_ROW_ID")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        })
        .chain(std::iter::once(deletes))
    {
        for &id in ids.values() {
            if !seen.insert(id) {
                return Err(PyValueError::new_err(
                    "MERGE matched multiple source rows to the same target _ROW_ID",
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::ffi::c_str;
    use pyo3::types::PyDict;

    fn locals(py: Python<'_>) -> Bound<'_, PyDict> {
        let locals = PyDict::new(py);
        locals
            .set_item(
                "MergeBatchExecution",
                py.get_type::<PyMergeBatchExecution>(),
            )
            .unwrap();
        locals
            .set_item(
                "MergeAssignment",
                py.get_type::<crate::merge_types::PyMergeAssignment>(),
            )
            .unwrap();
        locals
            .set_item(
                "WhenMatched",
                py.get_type::<crate::merge_types::PyWhenMatched>(),
            )
            .unwrap();
        locals
            .set_item(
                "WhenNotMatched",
                py.get_type::<crate::merge_types::PyWhenNotMatched>(),
            )
            .unwrap();
        locals
    }

    #[test]
    fn ordered_matched_actions_keep_schema_and_callback_grouping() {
        Python::attach(|py| {
            let locals = locals(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
input_schema = pa.schema([
    pa.field('t._ROW_ID', pa.int64(), nullable=False),
    pa.field('t.value', pa.int32()),
    pa.field('s.value', pa.int32()),
    pa.field('t.keep', pa.string()),
    pa.field('t.unassigned', pa.int32()),
], metadata={'input': 'joined'})
first = pa.record_batch([
    pa.array([1, 2, 3], pa.int64()), pa.array([1, 2, 3], pa.int32()),
    pa.array([15, None, 99], pa.int32()), pa.array(['one', 'two', 'three']),
    pa.array([101, 102, 103], pa.int32()),
], schema=input_schema)
second = pa.record_batch([
    pa.array([4, 5], pa.int64()), pa.array([4, 5], pa.int32()),
    pa.array([20, 5], pa.int32()), pa.array(['four', 'five']),
    pa.array([104, 105], pa.int32()),
], schema=input_schema)
joined = pa.Table.from_batches([first, second])
calls = []
def update(rows):
    calls.append(rows['t._ROW_ID'].to_pylist())
    assert rows['s.value'].to_pylist() == [15, 20]
    return pa.chunked_array([pa.array([30]), pa.array([40])])
clauses = [
    WhenMatched.delete(condition='"s.value" >= 90'),
    WhenMatched.update({'value': MergeAssignment.function(update),
                        'keep': MergeAssignment.target_column('keep')},
                       condition='"s.value" > 10'),
    WhenMatched.update({'value': MergeAssignment.literal(50)}),
]
output_schema = pa.schema([
    pa.field('_ROW_ID', pa.int64(), nullable=False),
    pa.field('keep', pa.string(), metadata={'field': 'kept'}),
    pa.field('unassigned', pa.int32()),
    pa.field('value', pa.int32()),
], metadata={'output': 'updates'})
execution = MergeBatchExecution.for_updates(input_schema, output_schema, clauses)
result = execution.execute(joined)
assert result.schema.equals(output_schema, check_metadata=True)
assert result.to_pydict() == {
    '_ROW_ID': [1, 4, 2, 5], 'keep': ['one', 'four', 'two', 'five'],
    'unassigned': [101, 104, 102, 105],
    'value': [30, 40, 50, 50],
}
assert calls == [[1, 4]]
delete_schema = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False)])
deletes = MergeBatchExecution.for_deletes(input_schema, clauses).execute(joined)
assert deletes.schema == delete_schema
assert deletes.to_pydict() == {'_ROW_ID': [3]}
assert calls == [[1, 4]]
assert execution.execute(input_schema.empty_table()).schema.equals(output_schema, check_metadata=True)
assert calls == [[1, 4]]
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn ordered_inserts_preserve_typed_nulls_and_evaluate_selected_rows_once() {
        Python::attach(|py| {
            let locals = locals(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
source = pa.table({'s.value': pa.array([None, 20, 5], pa.int32()),
                   's.id': pa.array([3, 1, 2], pa.int32())})
source = pa.Table.from_batches(source.to_batches(max_chunksize=1))
target = pa.schema([pa.field('label', pa.string()), pa.field('id', pa.int32()),
                    pa.field('value', pa.int32()), pa.field('missing', pa.bool_())],
                   metadata={'output': 'inserts'})
calls = []
def insert(rows):
    calls.append(rows['s.id'].to_pylist())
    return pa.array([21], pa.int32())
clauses = [
    WhenNotMatched({'id': MergeAssignment.source_column('id'),
                    'value': MergeAssignment.function(insert),
                    'label': MergeAssignment.literal('first')},
                   condition='"s.value" > 10'),
    WhenNotMatched({'id': MergeAssignment.source_column('id'),
                    'value': MergeAssignment.literal(7),
                    'label': MergeAssignment.literal('last'),
                    'missing': MergeAssignment.literal(True)}),
]
execution = MergeBatchExecution.for_inserts(source.schema, target, clauses)
result = execution.execute(source)
assert result.schema.equals(target, check_metadata=True)
assert result.to_pydict() == {'label': ['first', 'last', 'last'], 'id': [1, 3, 2],
                            'value': [21, 7, 7], 'missing': [None, True, True]}
assert calls == [[1]]
assert execution.execute(source.slice(0, 0)).schema.equals(target, check_metadata=True)
assert calls == [[1]]
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn callback_errors_keep_identity_and_do_not_poison_cached_execution() {
        Python::attach(|py| {
            let locals = locals(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
joined = pa.table({'t._ROW_ID': pa.array([7], pa.int64()),
                   's.value': pa.array([1], pa.int32())})
output = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False),
                    pa.field('value', pa.int32())])
failure = LookupError('assignment failed')
attempts = []
def assignment(rows):
    attempts.append(rows.num_rows)
    if len(attempts) == 1:
        raise failure
    return pa.array([9], pa.int32())
clauses = [WhenMatched.update({'value': MergeAssignment.function(assignment)})]
execution = MergeBatchExecution.for_updates(joined.schema, output, clauses)
try:
    execution.execute(joined)
except LookupError as error:
    assert error is failure
else:
    raise AssertionError('callback did not raise')
assert execution.execute(joined).to_pydict() == {'_ROW_ID': [7], 'value': [9]}
assert attempts == [1, 1]
assert execution.execute(joined.to_batches()[0]).to_pydict() == {'_ROW_ID': [7], 'value': [9]}
assert attempts == [1, 1, 1]
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn invalid_conditions_lengths_and_schema_changes_fail_before_output() {
        Python::attach(|py| {
            let locals = locals(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
joined = pa.table({'t._ROW_ID': pa.array([1, 2], pa.int64()),
                   's.value': pa.array([2, 3], pa.int32())})
output = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False),
                    pa.field('value', pa.int32())])
def rejected(function, text):
    try:
        function()
    except ValueError as error:
        assert text in str(error), str(error)
    else:
        raise AssertionError('invalid MERGE operation succeeded')
clause = WhenMatched.update({'value': MergeAssignment.literal(1)},
                            condition='"s.absent" > 0')
rejected(lambda: MergeBatchExecution.for_updates(joined.schema, output, [clause]), 'absent')
clause = WhenMatched.update({'value': MergeAssignment.function(
    lambda rows: pa.array([1], pa.int32()))})
execution = MergeBatchExecution.for_updates(joined.schema, output, [clause])
rejected(lambda: execution.execute(joined), 'length')
rejected(lambda: execution.execute(joined.rename_columns(['t._ROW_ID', 's.other'])), 'schema')
rejected(lambda: MergeBatchExecution.for_updates(joined.schema,
    pa.schema([('value', pa.int32())]), [clause]), '_ROW_ID')
rejected(lambda: MergeBatchExecution.for_updates(joined.schema,
    pa.schema([('_ROW_ID', pa.int32()), ('value', pa.int32())]), [clause]), 'Int64')
rejected(lambda: MergeBatchExecution.for_updates(joined.schema, output, [clause, clause]), 'last')
dual_ids = joined.append_column('_ROW_ID', pa.array([99, 98], pa.int64()))
rejected(lambda: MergeBatchExecution.for_updates(dual_ids.schema, output, [clause]), 'ambiguous')
rejected(lambda: MergeBatchExecution.for_deletes(dual_ids.schema, [WhenMatched.delete()]), 'ambiguous')
rejected(lambda: MergeBatchExecution.for_deletes(pa.schema([('s.value', pa.int32())]),
    [WhenMatched.delete()]), '_ROW_ID')
wrong_ids = pa.table({'t._ROW_ID': pa.array([1], pa.int32())})
rejected(lambda: MergeBatchExecution.for_deletes(wrong_ids.schema,
    [WhenMatched.delete()]).execute(wrong_ids), 'Int64')
null_ids = pa.table({'_ROW_ID': pa.array([None], pa.int64())})
rejected(lambda: MergeBatchExecution.for_deletes(null_ids.schema,
    [WhenMatched.delete()]).execute(null_ids), 'NULL')
bad_type = WhenMatched.update({'value': MergeAssignment.function(lambda rows: [1, 2])})
rejected(lambda: MergeBatchExecution.for_updates(joined.schema, output, [bad_type]).execute(joined),
         'pyarrow.Array')
# A no-match clause must not convert an unused literal or invoke a callback.
clause = WhenMatched.update({'value': MergeAssignment.literal(object())},
                            condition='"s.value" < 0')
assert MergeBatchExecution.for_updates(joined.schema, output, [clause]).execute(joined).num_rows == 0
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn named_factories_reject_dictionary_protocol_and_wrong_clause_families() {
        Python::attach(|py| {
            let locals = locals(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
input_schema = pa.schema([('t._ROW_ID', pa.int64()), ('s.value', pa.int32())])
update_schema = pa.schema([('_ROW_ID', pa.int64()), ('value', pa.int32())])
target_schema = pa.schema([('value', pa.int32())])
matched = WhenMatched.update({'value': MergeAssignment.source_column('value')})
not_matched = WhenNotMatched({'value': MergeAssignment.source_column('value')})
legacy = dict(condition=None, delete=False,
              assignments=[('value', 'source', 'value')])
def rejected(function):
    try:
        function()
    except TypeError:
        pass
    else:
        raise AssertionError('untyped MERGE protocol or wrong clause family was accepted')
for clause in [legacy, not_matched]:
    rejected(lambda: MergeBatchExecution.for_updates(input_schema, update_schema, [clause]))
    rejected(lambda: MergeBatchExecution.for_deletes(input_schema, [clause]))
for clause in [legacy, matched]:
    rejected(lambda: MergeBatchExecution.for_inserts(input_schema, target_schema, [clause]))
rejected(lambda: MergeBatchExecution(input_schema, update_schema, [legacy], 'update'))
rejected(lambda: MergeBatchExecution())
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn deletes_keep_update_conditions_without_converting_update_assignments() {
        Python::attach(|py| {
            let locals = locals(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
schema = pa.schema([
    pa.field('_ROW_ID', pa.int64(), nullable=True, metadata={'input': 'row-id'}),
    pa.field('s.value', pa.int32()),
], metadata={'input': 'joined'})
joined = pa.record_batch([pa.array([1, 2, 3], pa.int64()),
                          pa.array([10, 20, 30], pa.int32())], schema=schema)
calls = []
def unused(rows):
    calls.append(rows.num_rows)
    raise AssertionError('DELETE evaluated an UPDATE callback')
clauses = [
    WhenMatched.update({'absent': MergeAssignment.literal(object()),
                        'also_absent': MergeAssignment.source_column('missing')},
                       condition='"_ROW_ID" = 1'),
    WhenMatched.update({'unavailable': MergeAssignment.function(unused)},
                       condition='"s.value" > 20'),
    WhenMatched.delete(),
]
execution = MergeBatchExecution.for_deletes(input_schema=schema, when_matched=clauses)
result = execution.execute(joined)
expected = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False)])
assert result.schema.equals(expected, check_metadata=True)
assert result.to_pydict() == {'_ROW_ID': [2]}
assert execution.execute(schema.empty_table()).schema.equals(expected, check_metadata=True)
assert calls == []
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn cached_execution_keeps_concurrent_callback_errors_with_their_callers() {
        Python::attach(|py| {
            let locals = locals(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
import threading
from concurrent.futures import ThreadPoolExecutor
schema = pa.schema([('t._ROW_ID', pa.int64()), ('s.value', pa.int32())])
output = pa.schema([('_ROW_ID', pa.int64()), ('value', pa.int32())])
failures = {i: LookupError('assignment failed for ' + str(i)) for i in range(4)}
callback_entered = threading.Event()
release_callback = threading.Event()
def assignment(rows):
    row_id = rows['t._ROW_ID'][0].as_py()
    callback_entered.set()
    assert release_callback.wait(timeout=10)
    if row_id in failures:
        raise failures[row_id]
    return pa.array([9], pa.int32())
execution = MergeBatchExecution.for_updates(schema, output,
    [WhenMatched.update({'value': MergeAssignment.function(assignment)})])
barrier = threading.Barrier(4)
def execute(row_id):
    batch = pa.record_batch([pa.array([row_id], pa.int64()), pa.array([1], pa.int32())],
                             schema=schema)
    barrier.wait()
    try:
        execution.execute(batch)
    except LookupError as error:
        return error
    raise AssertionError('callback exception was lost')
with ThreadPoolExecutor(max_workers=4) as threads:
    futures = [threads.submit(execute, row_id) for row_id in range(4)]
    try:
        assert callback_entered.wait(timeout=10)
    finally:
        release_callback.set()
    results = [future.result(timeout=10) for future in futures]
assert all(error is failures[i] for i, error in enumerate(results))
failures.clear()
batch = pa.record_batch([pa.array([7], pa.int64()), pa.array([1], pa.int32())], schema=schema)
assert execution.execute(batch).to_pydict() == {'_ROW_ID': [7], 'value': [9]}
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }
}
