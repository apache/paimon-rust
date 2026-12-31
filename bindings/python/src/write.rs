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

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow::datatypes::{DataType as ArrowDataType, Schema as ArrowSchema};
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use arrow::record_batch::RecordBatch;
use paimon::spec::{
    BlobConsumer, BlobDescriptor, CoreOptions, DataFileMeta, DataType, Datum, RowType, TableSchema,
};
use paimon::table::internal::{BucketPaths, FileColumns};
use paimon::table::{
    CommitCallback, CommitCallbackContext, CommitMessage, PostponeBucketPlan,
    PostponeFixedBucketTableWrite, Table, TableCommit, TableUpdate, TableUpdateByRowId, TableWrite,
    COMMIT_MESSAGE_SERIALIZER_VERSION,
};
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyString, PyType};
use pyo3::{PyTraverseError, PyVisit};

use crate::blob_uri_reader::{
    callback_error, to_callback_error, update_uri_reader_factory, BlobSources,
    PythonUriReaderFactory, PythonUriReferences,
};
use crate::commit_callback::{PyCommitCallbackContext, PyDataFileMeta};
use crate::error::to_py_err;
use crate::predicate::{dict_to_table_predicate, py_to_datum};
use crate::search_plan::{file_values as index_files, PyIndexFileMeta};
use crate::table::boolean_option;

type PartitionSpec = HashMap<String, Option<Datum>>;
pub(crate) type PythonPartitionSpec = HashMap<String, Py<PyAny>>;

/// Shared implementation state; public builders keep batch and stream contracts separate.
#[derive(Clone)]
struct WriteContext {
    source: Option<Arc<Py<crate::table::PyTable>>>,
    table: Arc<Table>,
    commit_user: std::sync::OnceLock<String>,
    restore_snapshot_id: Option<i64>,
}

impl WriteContext {
    fn new(table: Arc<Table>) -> Self {
        Self {
            table,
            source: None,
            commit_user: Default::default(),
            restore_snapshot_id: None,
        }
    }

    fn factory(&self, py: Python<'_>, name: &str) -> PyResult<Py<PyAny>> {
        self.source
            .as_ref()
            .ok_or_else(|| PyTypeError::new_err("Missing source table"))?
            .getattr(py, name)
    }

    fn state(&self) -> (String, Option<i64>) {
        (self.commit_user().to_owned(), self.restore_snapshot_id)
    }

    fn restore(&mut self, (user, snapshot): (String, Option<i64>)) -> PyResult<()> {
        self.set_commit_user(user)?;
        if let Some(id) = snapshot {
            self.with_restore_snapshot(id)?;
        }
        Ok(())
    }

    fn commit_user(&self) -> &str {
        self.commit_user
            .get_or_init(|| paimon::table::internal::new_commit_user(&self.table))
    }

    fn set_commit_user(&mut self, user: String) -> PyResult<()> {
        self.table
            .new_write_builder()
            .with_commit_user(user.clone())
            .map_err(to_py_err)?;
        self.commit_user = user.into();
        Ok(())
    }

    fn with_restore_snapshot(&mut self, snapshot_id: i64) -> PyResult<()> {
        self.table
            .new_write_builder()
            .with_restore_snapshot(snapshot_id)
            .map_err(to_py_err)?;
        self.restore_snapshot_id = Some(snapshot_id);
        Ok(())
    }

    fn builder(&self) -> PyResult<paimon::table::WriteBuilder<'_>> {
        self.table
            .new_write_builder()
            .with_commit_user(self.commit_user())
            .map_err(to_py_err)
    }

    fn new_write(&self, overwrite: bool) -> PyResult<WriteState> {
        let builder = self.builder()?;
        let builder = if overwrite {
            builder.with_overwrite()
        } else {
            builder
        };
        let builder = match self.restore_snapshot_id {
            Some(id) => builder.with_restore_snapshot(id).map_err(to_py_err)?,
            None => builder,
        };
        let origin = if CoreOptions::new(self.table.schema().options()).is_format_table() {
            MessageOrigin::format(
                self.table.location().to_owned(),
                self.commit_user().to_owned(),
            )
        } else {
            MessageOrigin::for_table(&self.table)?
        };
        WriteState::new(
            WriteTarget::Table(Box::new(builder.new_write().map_err(to_py_err)?)),
            self.table.clone(),
            origin,
        )
    }
}

/// Java partition specs encode schema-typed values as strings. Other Python
/// literals use the same schema-driven conversion as the predicate API.
fn partition_value(value: &Bound<'_, PyAny>, data_type: &DataType) -> PyResult<Option<Datum>> {
    if let Ok(text) = value.cast::<PyString>() {
        let text = text.to_str()?;
        return paimon::table::parse_partition_spec_value(text, data_type).map_err(to_py_err);
    }
    py_to_datum(value, data_type).map(Some)
}

pub(crate) fn partition_spec(
    py: Python<'_>,
    table: &Table,
    spec: PythonPartitionSpec,
) -> PyResult<PartitionSpec> {
    let fields = table.schema().partition_fields();
    let default_name = CoreOptions::new(table.schema().options())
        .partition_default_name()
        .to_string();
    spec.into_iter()
        .map(|(key, value)| {
            let field = fields
                .iter()
                .find(|field| field.name() == key)
                .ok_or_else(|| {
                    PyValueError::new_err(format!(
                        "Partition spec key '{key}' is not a partition column"
                    ))
                })?;
            let value = value.bind(py);
            let is_default = value
                .cast::<PyString>()
                .is_ok_and(|s| s.to_str().is_ok_and(|s| s == default_name));
            let datum = if value.is_none() || is_default {
                None
            } else {
                partition_value(value, field.data_type())?
            };
            Ok((key, datum))
        })
        .collect()
}

/// Java BatchWriteBuilder: the overwrite spec configures both writer and committer.
#[pyclass(name = "BatchWriteBuilder", module = "pypaimon_rust")]
pub struct PyBatchWriteBuilder {
    context: WriteContext,
    static_partition: Option<PartitionSpec>,
}

impl PyBatchWriteBuilder {
    pub(crate) fn from_table(table: &Bound<'_, crate::table::PyTable>) -> PyResult<Self> {
        let mut builder = Self::new(table.borrow().write_table(table.py())?.clone());
        builder.context.source = Some(Arc::new(table.clone().unbind()));
        Ok(builder)
    }

    pub fn new(table: Arc<Table>) -> Self {
        Self {
            context: WriteContext::new(table),
            static_partition: None,
        }
    }
}

type BuilderPickle<S> = (Py<PyAny>, Py<pyo3::types::PyTuple>, S);
type BatchState = ((String, Option<i64>), String);
type FixedState = (BatchState, Option<Py<PyAny>>);

impl PyBatchWriteBuilder {
    fn state(&self) -> PyResult<BatchState> {
        Ok((
            self.context.state(),
            serde_json::to_string(&self.static_partition)
                .map_err(|e| PyValueError::new_err(e.to_string()))?,
        ))
    }

    fn restore(&mut self, (context, partition): BatchState) -> PyResult<()> {
        self.context.restore(context)?;
        self.static_partition =
            serde_json::from_str(&partition).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(())
    }
}

#[pymethods]
impl PyBatchWriteBuilder {
    fn __reduce__(&self, py: Python<'_>) -> PyResult<BuilderPickle<BatchState>> {
        Ok((
            self.context.factory(py, "new_batch_write_builder")?,
            pyo3::types::PyTuple::empty(py).unbind(),
            self.state()?,
        ))
    }

    fn __setstate__(&mut self, state: BatchState) -> PyResult<()> {
        self.restore(state)
    }

    fn commit_user(&self) -> &str {
        self.context.commit_user()
    }

    /// Set the commit identity shared by this builder's writers and committers.
    fn with_commit_user(
        mut slf: PyRefMut<'_, Self>,
        commit_user: String,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.context.set_commit_user(commit_user)?;
        Ok(slf)
    }

    /// No argument enables overwrite with an empty spec; explicit None restores append.
    #[pyo3(signature = (static_partition=Some(HashMap::new())))]
    fn with_overwrite<'py>(
        mut slf: PyRefMut<'py, Self>,
        py: Python<'py>,
        static_partition: Option<PythonPartitionSpec>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.static_partition = static_partition
            .map(|spec| partition_spec(py, &slf.context.table, spec))
            .transpose()?;
        Ok(slf)
    }

    fn with_restore_snapshot(
        mut slf: PyRefMut<'_, Self>,
        snapshot_id: i64,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.context.with_restore_snapshot(snapshot_id)?;
        Ok(slf)
    }

    fn new_write(&self) -> PyResult<PyBatchTableWrite> {
        Ok(PyBatchTableWrite {
            state: self.context.new_write(self.static_partition.is_some())?,
            prepared: false,
        })
    }

    #[pyo3(signature = (*, update_cols=None))]
    fn new_update(&self, update_cols: Option<Vec<String>>) -> PyResult<PyBatchTableUpdate> {
        if self.static_partition.is_some() {
            return Err(PyValueError::new_err(
                "BatchTableUpdate does not support overwrite",
            ));
        }
        Ok(PyBatchTableUpdate {
            context: UpdateContext::new(&self.context, update_cols)?,
        })
    }

    fn new_commit(&self) -> PyResult<PyBatchTableCommit> {
        let table = &self.context.table;
        let ignore_empty = boolean_option(table, "snapshot.ignore-empty-commit", true)?;
        // FormatTableCommit resolves dynamic overwrite only when its static
        // prefix is empty. Preserve an explicit spec even for zero input rows.
        let dynamic = !CoreOptions::new(table.schema().options()).is_format_table()
            && boolean_option(table, "dynamic-partition-overwrite", true)?
            && !table.schema().partition_keys().is_empty();
        Ok(PyBatchTableCommit {
            context: CommitContext::new(&self.context, ignore_empty)?,
            overwrite: self.static_partition.is_some(),
            static_partition: if dynamic {
                None
            } else {
                self.static_partition.clone()
            },
            committed: false,
        })
    }
}

/// Java StreamWriteBuilder: stable commit identity belongs on the builder.
#[pyclass(name = "StreamWriteBuilder", module = "pypaimon_rust")]
pub struct PyStreamWriteBuilder {
    context: WriteContext,
}

impl PyStreamWriteBuilder {
    pub(crate) fn from_table(table: &Bound<'_, crate::table::PyTable>) -> PyResult<Self> {
        let mut builder = Self::new(table.borrow().write_table(table.py())?.clone());
        builder.context.source = Some(Arc::new(table.clone().unbind()));
        Ok(builder)
    }

    pub fn new(table: Arc<Table>) -> Self {
        Self {
            context: WriteContext::new(table),
        }
    }
}

#[pymethods]
impl PyStreamWriteBuilder {
    fn __reduce__(&self, py: Python<'_>) -> PyResult<BuilderPickle<(String, Option<i64>)>> {
        Ok((
            self.context.factory(py, "new_stream_write_builder")?,
            pyo3::types::PyTuple::empty(py).unbind(),
            self.context.state(),
        ))
    }

    fn __setstate__(&mut self, state: (String, Option<i64>)) -> PyResult<()> {
        self.context.restore(state)
    }

    fn commit_user(&self) -> &str {
        self.context.commit_user()
    }

    fn with_commit_user(
        mut slf: PyRefMut<'_, Self>,
        commit_user: String,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.context.set_commit_user(commit_user)?;
        Ok(slf)
    }

    fn with_restore_snapshot(
        mut slf: PyRefMut<'_, Self>,
        snapshot_id: i64,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.context.with_restore_snapshot(snapshot_id)?;
        Ok(slf)
    }

    fn new_write(&self) -> PyResult<PyStreamTableWrite> {
        Ok(PyStreamTableWrite {
            state: self.context.new_write(false)?,
        })
    }

    #[pyo3(signature = (*, update_cols=None))]
    fn new_update(&self, update_cols: Option<Vec<String>>) -> PyResult<PyStreamTableUpdate> {
        Ok(PyStreamTableUpdate {
            context: UpdateContext::new(&self.context, update_cols)?,
        })
    }

    fn new_commit(&self) -> PyResult<PyStreamTableCommit> {
        Ok(PyStreamTableCommit {
            context: CommitContext::new(&self.context, false)?,
        })
    }
}

/// Keep conversion, ownership and commit-message wrapping shared by both writers.
/// All routing and validation remain in the Rust core implementations.
enum WriteTarget {
    Table(Box<TableWrite>),
    PostponeFixed(Box<PostponeFixedBucketTableWrite>),
}

impl WriteTarget {
    fn with_blob_uri_reader_factory(
        &mut self,
        factory: Option<Arc<dyn paimon::io::UriReaderFactory>>,
    ) -> paimon::Result<()> {
        match self {
            Self::Table(writer) => {
                writer.with_blob_uri_reader_factory(factory)?;
            }
            Self::PostponeFixed(writer) => {
                writer.with_blob_uri_reader_factory(factory)?;
            }
        }
        Ok(())
    }

    fn with_blob_consumer(
        &mut self,
        consumer: Option<Arc<dyn BlobConsumer>>,
    ) -> paimon::Result<()> {
        match self {
            Self::Table(writer) => {
                writer.with_blob_consumer(consumer)?;
                Ok(())
            }
            Self::PostponeFixed(writer) => {
                writer.with_blob_consumer(consumer)?;
                Ok(())
            }
        }
    }

    fn with_write_type(&mut self, columns: Vec<String>) -> paimon::Result<()> {
        match self {
            Self::Table(writer) => {
                writer.with_write_type(columns)?;
                Ok(())
            }
            Self::PostponeFixed(writer) => {
                writer.with_write_type(columns)?;
                Ok(())
            }
        }
    }

    async fn write_arrow(
        &mut self,
        batches: &[RecordBatch],
        bucket: Option<i32>,
    ) -> paimon::Result<()> {
        match (self, bucket) {
            (Self::Table(writer), bucket) => writer.write_arrow(batches, bucket).await,
            (Self::PostponeFixed(writer), None) => writer.write_arrow(batches).await,
            (Self::PostponeFixed(_), Some(_)) => Err(paimon::Error::DataInvalid {
                message: "Precomputed bucket writes require HASH_FIXED or HASH_DYNAMIC tables"
                    .into(),
                source: None,
            }),
        }
    }

    async fn prepare_commit(
        &mut self,
        commit_identifier: i64,
    ) -> paimon::Result<Vec<CommitMessage>> {
        match self {
            Self::Table(writer) => {
                paimon::table::internal::prepare_commit_with_identifier(writer, commit_identifier)
                    .await
            }
            Self::PostponeFixed(writer) => writer.prepare_commit().await,
        }
    }

    async fn close(&mut self) {
        match self {
            Self::Table(writer) => writer.close().await,
            Self::PostponeFixed(writer) => writer.close().await,
        }
    }
}

/// The public batch contract is shared with PyPaimon's specialized builder.
#[pyclass(name = "PostponeFixedBucketWriteBuilder", module = "pypaimon_rust")]
pub struct PyPostponeFixedBucketWriteBuilder {
    batch: PyBatchWriteBuilder,
    plan: Option<PostponeBucketPlan>,
}

impl PyPostponeFixedBucketWriteBuilder {
    pub(crate) fn from_table(table: &Bound<'_, crate::table::PyTable>) -> PyResult<Self> {
        let mut builder = Self::new(table.borrow().write_table(table.py())?.clone())?;
        builder.batch.context.source = Some(Arc::new(table.clone().unbind()));
        Ok(builder)
    }

    pub fn new(table: Arc<Table>) -> PyResult<Self> {
        table
            .new_postpone_fixed_bucket_write_builder()
            .map_err(to_py_err)?;
        Ok(Self {
            batch: PyBatchWriteBuilder::new(table),
            plan: None,
        })
    }

    fn resolved_plan(&self, py: Python<'_>) -> PyResult<PostponeBucketPlan> {
        let builder = self.builder(None)?;
        py.detach(|| runtime().block_on(builder.resolve_bucket_plan()))
            .map_err(to_py_err)
    }

    fn bucket_plan(&self, plan: &Bound<'_, PyAny>) -> PyResult<PostponeBucketPlan> {
        let batch = RecordBatch::from_pyarrow_bound(plan)?;
        PostponeBucketPlan::from_arrow(self.batch.context.table.schema(), &batch).map_err(to_py_err)
    }

    fn builder(
        &self,
        plan: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<paimon::table::PostponeFixedBucketWriteBuilder<'_>> {
        let mut builder = self
            .batch
            .context
            .table
            .new_postpone_fixed_bucket_write_builder()
            .map_err(to_py_err)?;
        let plan = match plan {
            Some(batch) => Some(self.bucket_plan(batch)?),
            None => self.plan.clone(),
        };
        if let Some(plan) = plan {
            builder = builder.with_bucket_plan(plan);
        }
        if self.batch.static_partition.is_some() {
            builder = builder.with_overwrite();
        }
        Ok(builder)
    }
}

#[pymethods]
impl PyPostponeFixedBucketWriteBuilder {
    fn __reduce__(&self, py: Python<'_>) -> PyResult<BuilderPickle<FixedState>> {
        let context = &self.batch.context;
        let plan = self
            .plan
            .as_ref()
            .map(|plan| {
                plan.to_arrow(context.table.schema())
                    .map_err(to_py_err)?
                    .to_pyarrow(py)
                    .map(Bound::unbind)
            })
            .transpose()?;
        Ok((
            context.factory(py, "new_postpone_fixed_bucket_write_builder")?,
            pyo3::types::PyTuple::empty(py).unbind(),
            (self.batch.state()?, plan),
        ))
    }

    fn __setstate__(&mut self, py: Python<'_>, state: FixedState) -> PyResult<()> {
        self.batch.restore(state.0)?;
        self.plan = state
            .1
            .map(|batch| {
                PostponeBucketPlan::from_arrow(
                    self.batch.context.table.schema(),
                    &RecordBatch::from_pyarrow_bound(batch.bind(py))?,
                )
                .map_err(to_py_err)
            })
            .transpose()?;
        Ok(())
    }

    fn commit_user(&self) -> &str {
        self.batch.commit_user()
    }

    /// Transfer the resolved metadata directly into a distributed planner.
    fn new_bucket_planner(
        &self,
        py: Python<'_>,
    ) -> PyResult<crate::write_routing::PyPostponeBucketPlanner> {
        crate::write_routing::PyPostponeBucketPlanner::from_plan(
            self.batch.context.table.schema(),
            self.resolved_plan(py)?,
        )
    }

    /// Existing partitions and their bucket counts, using writer metadata access.
    fn resolve_bucket_plan(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let table = &self.batch.context.table;
        self.resolved_plan(py)?
            .to_arrow(table.schema())
            .map_err(to_py_err)?
            .to_pyarrow(py)
            .map(Bound::unbind)
    }

    fn with_commit_user(
        mut slf: PyRefMut<'_, Self>,
        commit_user: String,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.batch.context.set_commit_user(commit_user)?;
        Ok(slf)
    }

    /// Partition fields followed by a non-null Int32 total_buckets column.
    fn with_bucket_plan<'py>(
        mut slf: PyRefMut<'py, Self>,
        plan: &Bound<'py, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.plan = Some(slf.bucket_plan(plan)?);
        Ok(slf)
    }

    #[pyo3(signature = (static_partition=Some(HashMap::new())))]
    fn with_overwrite<'py>(
        mut slf: PyRefMut<'py, Self>,
        py: Python<'py>,
        static_partition: Option<PythonPartitionSpec>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.batch.static_partition = static_partition
            .map(|spec| partition_spec(py, &slf.batch.context.table, spec))
            .transpose()?;
        Ok(slf)
    }

    /// A worker's Arrow plan applies only to this writer.
    #[pyo3(signature = (*, bucket_plan=None))]
    fn new_write(&self, bucket_plan: Option<&Bound<'_, PyAny>>) -> PyResult<PyBatchTableWrite> {
        let context = &self.batch.context;
        let builder = self
            .builder(bucket_plan)?
            .with_commit_user(context.commit_user().to_owned())
            .map_err(to_py_err)?;
        Ok(PyBatchTableWrite {
            state: WriteState::new(
                WriteTarget::PostponeFixed(Box::new(builder.new_write().map_err(to_py_err)?)),
                context.table.clone(),
                MessageOrigin::for_table(&context.table)?,
            )?,
            prepared: false,
        })
    }

    fn new_commit(&self) -> PyResult<PyBatchTableCommit> {
        self.batch.new_commit()
    }
}

struct WriteState {
    // Encoders are Send but not Sync. PyO3's exclusive borrow protects methods;
    // get_mut keeps that access lock-free while allowing GC/drop on any thread.
    inner: Mutex<Option<WriteTarget>>,
    table: Arc<Table>,
    origin: Arc<MessageOrigin>,
    // Core keeps prior consumers in captured partition/bucket settings. Expose
    // every owned Python reference to GC, including replaced consumers.
    blob_consumers: Vec<Arc<PythonBlobConsumer>>,
    uri_references: Arc<PythonUriReferences>,
    blobs: Option<Arc<BlobSources>>,
}

/// Descriptor serialization and exception transport only; record boundaries,
/// callback timing and requested flushes belong to Rust core.
struct PythonBlobConsumer {
    callback: Mutex<Option<Py<PyAny>>>,
}

impl BlobConsumer for PythonBlobConsumer {
    fn accept(
        &self,
        field_name: &str,
        descriptor: Option<&BlobDescriptor>,
    ) -> paimon::Result<bool> {
        let result = tokio::task::block_in_place(|| {
            Python::attach(|py| {
                let encoded =
                    descriptor.map(|descriptor| PyBytes::new(py, &descriptor.serialize()));
                let callback = self
                    .callback
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|callback| callback.clone_ref(py))
                    .ok_or_else(|| PyRuntimeError::new_err("Blob consumer has been cleared"))?;
                callback.bind(py).call1((field_name, encoded))?.is_truthy()
            })
        });
        result.map_err(callback_error)
    }
}

fn arrow_table_batches(table: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    let mut batches = table
        .call_method0("to_batches")?
        .try_iter()?
        .map(|batch| crate::arrow_input::write_batch_from_pyarrow(&batch?))
        .collect::<PyResult<Vec<_>>>()?;
    // Preserve empty input schema so core validates columns even with no rows.
    if batches.is_empty() {
        batches.push(RecordBatch::new_empty(Arc::new(
            ArrowSchema::from_pyarrow_bound(&table.getattr("schema")?)?,
        )));
    } else if batches.len() > 1 {
        // One Arrow Table has one schema, even when NULLs occur in only some
        // chunks. The write importer relaxes transport fields per batch; union
        // those flags so core can still require a uniform MERGE source schema.
        let first = batches[0].schema();
        let mut fields = first.fields().to_vec();
        for batch in batches.iter().skip(1) {
            for (field, actual) in fields.iter_mut().zip(batch.schema().fields()) {
                if actual.is_nullable() && !field.is_nullable() {
                    *field = Arc::new(field.as_ref().clone().with_nullable(true));
                }
            }
        }
        let schema = Arc::new(ArrowSchema::new_with_metadata(
            fields,
            first.metadata().clone(),
        ));
        for batch in &mut batches {
            if batch.schema() != schema {
                *batch = RecordBatch::try_new_with_options(
                    schema.clone(),
                    batch.columns().to_vec(),
                    &arrow::array::RecordBatchOptions::default()
                        .with_row_count(Some(batch.num_rows())),
                )
                .map_err(|error| PyValueError::new_err(error.to_string()))?;
            }
        }
    }
    Ok(batches)
}

/// Import every chunk without coalescing the payload columns. Empty tables
/// still carry a schema for routing validation.
pub(crate) fn routing_batches(input: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    if input.hasattr("to_batches")? {
        arrow_table_batches(input)
    } else {
        Ok(vec![crate::arrow_input::write_batch_from_pyarrow(input)?])
    }
}

fn has_blob_fields(schema: &TableSchema) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| field.data_type().is_blob_file_field())
}

/// Preserve each batch's supplied fields; core owns matching, deduplication
/// and the distinction between missing columns and explicit NULL values.
fn add_upsert_input<'py>(
    schema: &paimon::spec::TableSchema,
    input: &Bound<'py, PyAny>,
    keys: &[String],
    writer: &mut paimon::table::TableUpsert,
    objects: &mut crate::row_input::BlobObjects,
) -> PyResult<()> {
    let mut add = |batch| {
        input
            .py()
            .detach(|| writer.add_batch(batch))
            .map_err(to_py_err)
    };
    if input.hasattr("to_batches")? {
        let batches = input.call_method0("to_batches")?;
        if batches.len()? == 0 {
            return add(RecordBatch::new_empty(Arc::new(
                ArrowSchema::from_pyarrow_bound(&input.getattr("schema")?)?,
            )));
        }
        return add_arrow_batches(batches.try_iter()?, add);
    }
    if input.hasattr("__arrow_c_array__")? {
        return add(crate::arrow_input::write_batch_from_pyarrow(input)?);
    }
    let convert = |row| crate::row_input::selected_row(row, schema, None);
    let encoder = crate::row_input::UpsertRows::new(schema, keys)?;
    if input.is_instance_of::<PyDict>() || input.hasattr("get_field")? {
        let rows = [convert(input.clone())?];
        return encoder
            .batches(&rows, encoder.key_columns(&rows)?, objects)?
            .into_iter()
            .try_for_each(add);
    }
    let mut items = input.try_iter()?.peekable();
    match items.peek() {
        None => return Err(PyValueError::new_err("rows must not be empty.")),
        Some(Ok(first)) if first.hasattr("__arrow_c_array__")? => {
            return add_arrow_batches(items, add)
        }
        _ => {}
    }
    // A BLOB cell can itself be a one-shot iterator. Keep it opaque until
    // every match and partition key has validated, even across chunks.
    let defer_payloads = has_blob_fields(schema);
    let mut deferred = Vec::new();
    let mut pending = Vec::with_capacity(4096);
    loop {
        for row in items.by_ref().take(4096) {
            let row = convert(row?)?;
            if defer_payloads {
                encoder.snapshot_payloads(&row)?;
            }
            pending.push(row);
        }
        if pending.is_empty() {
            break;
        }
        let columns = encoder.key_columns(&pending)?;
        if !defer_payloads {
            for batch in encoder.batches(&pending, columns, objects)? {
                input
                    .py()
                    .detach(|| writer.add_batch(batch))
                    .map_err(to_py_err)?;
            }
            pending.clear();
            continue;
        }
        deferred.append(&mut pending);
        let kept = input
            .py()
            .detach(|| paimon::table::internal::add_upsert_batch(writer, columns))
            .map_err(to_py_err)?;
        retain_upsert_rows(&mut deferred, kept);
    }
    if defer_payloads {
        let (batches, kept) = input
            .py()
            .detach(|| paimon::table::internal::select_upsert_keys(writer))
            .map_err(to_py_err)?;
        retain_upsert_rows(&mut deferred, kept);
        let mut rows = deferred.into_iter();
        let mut payloads = Vec::with_capacity(batches.len());
        for keys in batches {
            pending.extend(rows.by_ref().take(keys.num_rows()));
            payloads.extend(encoder.batches(&pending, keys.clone(), objects)?);
            pending.clear();
        }
        paimon::table::internal::attach_upsert_payloads(writer, payloads).map_err(to_py_err)?;
    }
    Ok(())
}

// Core returns sorted positions in the retained input, including the latest
// chunk. Drop superseded Python objects before requesting another chunk.
fn retain_upsert_rows(rows: &mut Vec<Bound<'_, PyDict>>, kept: Option<Vec<usize>>) {
    if let Some(kept) = kept {
        for (to, &from) in kept.iter().enumerate() {
            rows.swap(to, from);
        }
        rows.truncate(kept.len());
    }
}

fn add_arrow_batches<'py>(
    batches: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    mut add: impl FnMut(RecordBatch) -> PyResult<()>,
) -> PyResult<()> {
    for batch in batches {
        add(crate::arrow_input::write_batch_from_pyarrow(&batch?)?)?;
    }
    Ok(())
}

// The same source can be selected for multiple row IDs. Retain it for the
// duration of the update and release only this call's sources on either outcome.
fn with_update_blobs<T>(
    sources: Option<&BlobSources>,
    objects: crate::row_input::BlobObjects,
    update: impl FnOnce() -> T,
) -> T {
    let Some(sources) = sources else {
        return update();
    };
    let keys = sources.register(objects);
    let result = update();
    sources.discard(keys);
    result
}

#[derive(Clone)]
struct UpdateContext {
    blobs: Option<Arc<BlobSources>>,
    inner: TableUpdate,
    builder: WriteContext,
    selection: Option<Arc<Py<PyAny>>>,
    reader_factory: Option<Arc<Py<PyAny>>>,
    origin: Arc<MessageOrigin>,
}

type UpdateState = (Option<Vec<String>>, Option<(Py<PyAny>,)>, Option<Py<PyAny>>);

impl UpdateContext {
    fn reduce(&self, py: Python<'_>, builder: Py<PyAny>) -> PyResult<BuilderPickle<UpdateState>> {
        let state = (
            self.inner.update_columns().map(<[String]>::to_vec),
            self.selection
                .as_ref()
                .map(|selection| (selection.clone_ref(py),)),
            self.reader_factory
                .as_ref()
                .map(|factory| factory.clone_ref(py)),
        );
        Ok((
            builder.getattr(py, "new_update")?,
            pyo3::types::PyTuple::empty(py).unbind(),
            state,
        ))
    }

    fn restore(
        &mut self,
        py: Python<'_>,
        (columns, selection, factory): UpdateState,
    ) -> PyResult<()> {
        if let Some(columns) = columns {
            self.inner.with_update_type(columns).map_err(to_py_err)?;
        }
        if let Some((value,)) = selection {
            if value.is_none(py)
                || value
                    .bind(py)
                    .is_instance_of::<crate::snapshot::PySnapshot>()
            {
                self.set_snapshot(value.bind(py))?;
            } else {
                self.with_plan(value.bind(py))?;
            }
        }
        if factory.is_some() {
            self.with_blob_uri_reader_factory(factory, py)?;
        }
        Ok(())
    }

    fn set_snapshot(&mut self, value: &Bound<'_, PyAny>) -> PyResult<()> {
        let snapshot = value.extract::<Option<PyRef<'_, crate::snapshot::PySnapshot>>>()?;
        self.inner
            .with_snapshot(match snapshot {
                Some(snapshot) => snapshot.read_snapshot(),
                None => paimon::table::ReadSnapshot::new(None),
            })
            .map_err(to_py_err)?;
        self.selection = Some(Arc::new(value.clone().unbind()));
        Ok(())
    }

    fn with_plan(&mut self, plan: &Bound<'_, PyAny>) -> PyResult<()> {
        if let Ok(routing) = plan.extract::<PyRef<crate::read::PyRowIdPlan>>() {
            self.inner.with_row_id_plan(routing.inner.clone())
        } else {
            let plan = plan.extract::<PyRef<crate::read::PyPlan>>()?;
            self.inner.with_plan(plan.inner.clone())
        }
        .map_err(to_py_err)?;
        self.selection = Some(Arc::new(plan.clone().unbind()));
        Ok(())
    }

    // Reject a mismatched operation before consuming a Python input iterator
    // or converting callbacks. Core independently enforces the same contract.
    fn ensure_unplanned(&self) -> PyResult<()> {
        if self.inner.has_plan() {
            return Err(PyValueError::new_err(
                "with_plan supports only row-ID update, delete and shard operations",
            ));
        }
        Ok(())
    }

    fn with_blob_uri_reader_factory(
        &mut self,
        factory: Option<Py<PyAny>>,
        py: Python<'_>,
    ) -> PyResult<()> {
        let reader = update_uri_reader_factory(
            self.blobs.as_ref(),
            factory.as_ref().map(|f| f.clone_ref(py)),
            py,
        )?;
        self.inner.with_blob_uri_reader_factory(reader);
        self.reader_factory = factory.map(Arc::new);
        Ok(())
    }

    fn new(context: &WriteContext, update_cols: Option<Vec<String>>) -> PyResult<Self> {
        let mut inner = context.builder()?.new_update().map_err(to_py_err)?;
        if let Some(columns) = update_cols {
            inner.with_update_type(columns).map_err(to_py_err)?;
        }
        let blobs =
            has_blob_fields(context.table.schema()).then(|| Arc::new(BlobSources::default()));
        if let Some(sources) = &blobs {
            inner.with_blob_uri_reader_factory(Some(sources.factory(None)));
        }
        Ok(Self {
            blobs,
            selection: None,
            reader_factory: None,
            inner,
            builder: context.clone(),
            origin: MessageOrigin::for_table(&context.table)?,
        })
    }

    fn merge_source_schema(
        &self,
        source: &paimon::table::MergeSource,
    ) -> PyResult<Arc<ArrowSchema>> {
        let table = match source {
            paimon::table::MergeSource::Batches(batches) => return Ok(batches[0].schema()),
            paimon::table::MergeSource::Table { table, .. } => table,
            paimon::table::MergeSource::SelfTable => &self.builder.table,
        };
        // Compile conditions against the same metadata schema that core uses
        // when projecting a table source, including independently pinned views.
        paimon::arrow::build_target_arrow_schema(&table.schema().fields_with_read_metadata())
            .map_err(to_py_err)
    }

    fn merge_from(
        &self,
        source: &Bound<'_, PyAny>,
        on: &Bound<'_, PyAny>,
        when_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        when_not_matched: Vec<crate::merge_types::ClauseInput<'_>>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        use paimon::table::MergeSource;

        self.ensure_unplanned()?;
        let py = source.py();
        let table_source = Self::table_source(source)?;
        let actions = crate::merge_plan::PyMergeActions::resolve(
            &self.builder.table,
            on,
            when_matched,
            when_not_matched,
            table_source
                .as_ref()
                .filter(|_| !self.inner.is_snapshot_pinned()),
            Vec::new(),
        )?;
        let mut source = match table_source {
            Some(source) => source,
            None => MergeSource::Batches(arrow_table_batches(source)?),
        };
        if let MergeSource::Table { table, .. } = &source {
            let schema = table.schema();
            actions.validate_source(
                py,
                schema.fields().iter().map(|f| f.name()).collect(),
                true,
            )?;
            if actions.self_merge {
                source = MergeSource::SelfTable;
            } else if !schema.primary_keys().is_empty() && schema.trimmed_primary_keys().is_empty()
            {
                return Err(pyo3::exceptions::PyNotImplementedError::new_err(
                    "MERGE source",
                ));
            }
        }
        self.execute_merge(
            py,
            source,
            actions.on,
            actions.matched.iter().map(|c| c.borrow(py)),
            actions.inserts.iter().map(|c| c.borrow(py)),
            true,
        )
    }

    fn table_source(source: &Bound<'_, PyAny>) -> PyResult<Option<paimon::table::MergeSource>> {
        if let Ok(reader) = source.cast::<crate::read::PyReadBuilder>() {
            return reader.try_borrow()?.merge_source().map(Some);
        }
        if let Ok(table) = source.cast::<crate::table::PyTable>() {
            return Ok(Some(paimon::table::MergeSource::table(
                table.try_borrow()?.native()?.clone(),
            )));
        }
        Ok(None)
    }

    fn merge_source(source: Option<&Bound<'_, PyAny>>) -> PyResult<paimon::table::MergeSource> {
        use paimon::table::MergeSource;
        let Some(source) = source else {
            return Ok(MergeSource::SelfTable);
        };
        match Self::table_source(source)? {
            Some(table) => Ok(table),
            None => Ok(MergeSource::Batches(arrow_table_batches(source)?)),
        }
    }

    fn merge_into(
        &self,
        py: Python<'_>,
        source: Option<&Bound<'_, PyAny>>,
        on: Vec<(String, String)>,
        when_matched: Vec<PyRef<'_, crate::merge_types::PyWhenMatched>>,
        when_not_matched: Vec<PyRef<'_, crate::merge_types::PyWhenNotMatched>>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.ensure_unplanned()?;
        self.execute_merge(
            py,
            Self::merge_source(source)?,
            on,
            when_matched,
            when_not_matched,
            false,
        )
    }

    fn execute_merge(
        &self,
        py: Python<'_>,
        source: paimon::table::MergeSource,
        on: Vec<(String, String)>,
        when_matched: impl IntoIterator<
            Item = impl std::ops::Deref<Target = crate::merge_types::PyWhenMatched>,
        >,
        when_not_matched: impl IntoIterator<
            Item = impl std::ops::Deref<Target = crate::merge_types::PyWhenNotMatched>,
        >,
        coalesce_keys: bool,
    ) -> PyResult<Vec<PyCommitMessage>> {
        let source_schema = self.merge_source_schema(&source)?;
        let errors = Arc::new(Mutex::new(None));
        let (mut matched, mut not_matched) = crate::merge_into::compile(
            py,
            &self.builder.table,
            source_schema,
            when_matched,
            when_not_matched,
            errors.clone(),
        )?;
        if coalesce_keys {
            crate::merge_execution::project_callbacks(&mut matched, &mut not_matched, &on, &[]);
        }
        let result = py
            .detach(|| runtime().block_on(self.inner.merge_into(source, on, matched, not_matched)));
        if let Some(error) = errors.lock().unwrap().take() {
            return Err(error);
        }
        Ok(self.origin.wrap(result.map_err(to_callback_error)?))
    }

    fn update_by_predicate(
        &self,
        py: Python<'_>,
        predicate: Option<&Bound<'_, PyDict>>,
        assignments: &Bound<'_, PyDict>,
        read_columns: Option<Vec<String>>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.ensure_unplanned()?;
        let predicate = predicate
            .map(|predicate| dict_to_table_predicate(predicate, self.builder.table.schema(), true))
            .transpose()?;
        let callback_error = Arc::new(Mutex::new(None));
        let assignments = crate::update_assignment::from_python(
            py,
            assignments,
            self.builder.table.schema().fields(),
            callback_error.clone(),
        )?;
        let result = py.detach(|| {
            runtime().block_on(self.inner.update_by_predicate(
                predicate,
                assignments,
                read_columns.unwrap_or_default(),
            ))
        });
        if let Some(error) = callback_error.lock().unwrap().take() {
            return Err(error);
        }
        Ok(self.origin.wrap(result.map_err(to_callback_error)?))
    }

    fn update_by_arrow_with_row_id(
        &self,
        py: Python<'_>,
        table: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        let batches = arrow_table_batches(table)?;
        let messages = py
            .detach(|| runtime().block_on(self.inner.update_by_arrow_with_row_id(batches)))
            .map_err(to_callback_error)?;
        Ok(self.origin.wrap(messages))
    }

    fn update_by_arrow_batches_with_row_id(
        &self,
        py: Python<'_>,
        tables: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        let input_error = Mutex::new(None);
        let iterator = tables.try_iter()?.unbind();
        let groups = std::iter::from_fn(|| {
            // The generator may itself invoke a native operation. Leave the
            // async execution context while calling Python so nested block_on
            // calls are supported. The outer operation releases the GIL for I/O.
            tokio::task::block_in_place(|| {
                Python::attach(|py| {
                    iterator.bind(py).clone().next().map(|table| {
                        table
                            .and_then(|table| arrow_table_batches(&table))
                            .map_err(|error| {
                                *input_error.lock().unwrap() = Some(error);
                                paimon::Error::DataInvalid {
                                    message: "Failed to read an input Arrow table".into(),
                                    source: None,
                                }
                            })
                    })
                })
            })
        });
        let result = py
            .detach(|| runtime().block_on(self.inner.update_by_arrow_batches_with_row_id(groups)));
        if let Some(error) = input_error.into_inner().unwrap() {
            return Err(error);
        }
        Ok(self.origin.wrap(result.map_err(to_callback_error)?))
    }

    fn new_shard_updator(
        &self,
        py: Python<'_>,
        shard: usize,
        count: usize,
        read_type: Option<&str>,
        projection: Option<Vec<String>>,
    ) -> PyResult<crate::shard_update::PyShardTableUpdator> {
        let read_type = if let Some(names) = projection {
            if read_type.is_some() {
                return Err(PyValueError::new_err(
                    "Specify either projection or read_type",
                ));
            }
            let fields = self.builder.table.schema().fields_with_read_metadata();
            let fields: HashMap<_, _> = fields.iter().map(|f| (f.name(), f)).collect();
            let mut columns = Vec::with_capacity(names.len());
            for name in names {
                let field = fields.get(name.as_str()).ok_or_else(|| {
                    PyValueError::new_err(format!("Unknown projection field '{name}'"))
                })?;
                let ty = field
                    .data_type()
                    .copy_with_nullable(true)
                    .map_err(to_py_err)?;
                columns.push((*field).clone().with_data_type(ty));
            }
            Some(columns)
        } else {
            read_type
                .map(|json| {
                    serde_json::from_str::<RowType>(json)
                        .map(|row| row.fields().to_vec())
                        .map_err(|e| {
                            PyValueError::new_err(format!("invalid Paimon read type: {e}"))
                        })
                })
                .transpose()?
        };
        let inner = py
            .detach(|| runtime().block_on(self.inner.new_shard_updater(shard, count, read_type)))
            .map_err(to_py_err)?;
        Ok(crate::shard_update::PyShardTableUpdator::new(
            inner,
            self.origin.clone(),
        ))
    }

    fn new_update_by_row_id(&self, py: Python<'_>) -> PyResult<PyTableUpdateByRowId> {
        let inner = py
            .detach(|| runtime().block_on(self.inner.new_update_by_row_id()))
            .map_err(to_py_err)?;
        Ok(PyTableUpdateByRowId {
            inner,
            blobs: self.blobs.clone(),
            origin: self.origin.clone(),
            table: self.builder.table.clone(),
        })
    }

    fn upsert_by_key(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        keys: Vec<String>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.ensure_unplanned()?;
        let mut writer = self.inner.new_upsert(keys.clone()).map_err(to_py_err)?;
        let mut objects = Vec::new();
        add_upsert_input(
            self.builder.table.schema(),
            data,
            &keys,
            &mut writer,
            &mut objects,
        )?;
        let messages = with_update_blobs(self.blobs.as_deref(), objects, || {
            py.detach(|| runtime().block_on(writer.prepare_commit()))
        })
        .map_err(to_callback_error)?;
        Ok(self.origin.wrap(messages))
    }

    fn delete_by_predicate(
        &self,
        py: Python<'_>,
        predicate: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.ensure_unplanned()?;
        let predicate = predicate
            .map(|predicate| dict_to_table_predicate(predicate, self.builder.table.schema(), true))
            .transpose()?;
        let messages = py
            .detach(|| runtime().block_on(self.inner.delete_by_predicate(predicate)))
            .map_err(to_py_err)?;
        Ok(self.origin.wrap(messages))
    }

    fn delete_by_row_id(
        &self,
        py: Python<'_>,
        row_ids: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        use crate::arrow_input::RowIdInput;
        let arrays = crate::arrow_input::row_id_chunks(row_ids, RowIdInput::Integers)?;
        let messages = py
            .detach(|| {
                runtime().block_on(
                    self.inner.delete_by_row_id(
                        arrays
                            .iter()
                            .flat_map(|array| array.values().iter().copied()),
                    ),
                )
            })
            .map_err(to_py_err)?;
        Ok(self.origin.wrap(messages))
    }
}

impl WriteState {
    fn new(
        mut writer: WriteTarget,
        table: Arc<Table>,
        origin: Arc<MessageOrigin>,
    ) -> PyResult<Self> {
        let uri_references = Arc::new(PythonUriReferences::default());
        let blobs = if !table.schema().core_options().is_format_table()
            && has_blob_fields(table.schema())
        {
            let sources = Arc::new(BlobSources::tracked(uri_references.clone()));
            writer
                .with_blob_uri_reader_factory(Some(sources.factory(None)))
                .map_err(to_py_err)?;
            Some(sources)
        } else {
            None
        };
        Ok(Self {
            inner: Mutex::new(Some(writer)),
            table,
            origin,
            blob_consumers: Vec::new(),
            uri_references,
            blobs,
        })
    }

    fn writer_mut(&mut self) -> PyResult<&mut WriteTarget> {
        self.inner
            .get_mut()
            .unwrap()
            .as_mut()
            .ok_or_else(|| PyRuntimeError::new_err("TableWrite is closed"))
    }

    fn with_blob_uri_reader_factory(
        &mut self,
        factory: Option<Py<PyAny>>,
        py: Python<'_>,
    ) -> PyResult<()> {
        let factory = factory
            .map(|factory| {
                PythonUriReaderFactory::tracked(factory, py, self.uri_references.clone())
                    .map(|factory| Arc::new(factory) as Arc<dyn paimon::io::UriReaderFactory>)
            })
            .transpose()?;
        let factory = match &self.blobs {
            Some(blobs) => Some(blobs.factory(factory)),
            None => factory,
        };
        let result = self.writer_mut().and_then(|writer| {
            writer
                .with_blob_uri_reader_factory(factory)
                .map_err(to_py_err)
        });
        // A rejected replacement must release its newly registered Python refs too.
        self.prune_callbacks();
        result
    }

    fn with_blob_consumer(&mut self, callback: Option<Py<PyAny>>, py: Python<'_>) -> PyResult<()> {
        let consumer = callback
            .map(|callback| {
                if !callback.bind(py).is_callable() {
                    return Err(PyTypeError::new_err("blob_consumer must be callable"));
                }
                Ok(Arc::new(PythonBlobConsumer {
                    callback: Mutex::new(Some(callback)),
                }))
            })
            .transpose()?;
        self.writer_mut()?
            .with_blob_consumer(
                consumer
                    .clone()
                    .map(|consumer| consumer as Arc<dyn BlobConsumer>),
            )
            .map_err(to_py_err)?;
        // Release replaced callbacks which no bucket has captured. A snapshot
        // retained by core contributes another Arc, without another Py ref.
        self.prune_callbacks();
        if let Some(consumer) = consumer {
            self.blob_consumers.push(consumer);
        }
        Ok(())
    }

    fn prune_callbacks(&mut self) {
        let (retained, retired): (Vec<_>, Vec<_>) = std::mem::take(&mut self.blob_consumers)
            .into_iter()
            .partition(|consumer| Arc::strong_count(consumer) > 1);
        self.blob_consumers = retained;
        self.uri_references.prune();
        // Python destructors can re-enter Native. No callback mutex is held,
        // and the retained references are restored before any destructor runs.
        drop(retired);
    }

    fn traverse_callbacks(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for consumer in &self.blob_consumers {
            visit.call(&*consumer.callback.lock().unwrap())?;
        }
        self.uri_references.traverse(visit)
    }

    fn clear_callbacks(&self) {
        let references = self
            .blob_consumers
            .iter()
            .map(|consumer| consumer.callback.lock().unwrap().take())
            .collect::<Vec<_>>();
        if let Some(blobs) = &self.blobs {
            blobs.clear();
        }
        self.uri_references.clear();
        // Destructors may re-enter Native. Drop Python references outside locks.
        drop(references);
    }

    fn write_result(&self, result: paimon::Result<()>) -> PyResult<()> {
        result.map_err(to_callback_error)
    }

    fn input_schema(&mut self) -> PyResult<ArrowSchema> {
        match self.writer_mut()? {
            WriteTarget::Table(writer) => writer.input_schema(),
            WriteTarget::PostponeFixed(writer) => writer.input_schema(),
        }
        .map_err(to_py_err)
    }

    fn with_write_type(&mut self, columns: Vec<String>) -> PyResult<()> {
        self.writer_mut()?
            .with_write_type(columns)
            .map_err(to_py_err)
    }

    fn write_arrow(
        &mut self,
        py: Python<'_>,
        batch: &Bound<'_, PyAny>,
        bucket: Option<i32>,
    ) -> PyResult<()> {
        if batch.hasattr("to_batches")? {
            let batches = arrow_table_batches(batch)?;
            return self.write_batches(py, &batches, bucket);
        }
        let batch = crate::arrow_input::write_batch_from_pyarrow(batch)?;
        self.write_batches(py, &[batch], bucket)
    }

    fn write_row(
        &mut self,
        py: Python<'_>,
        row: &Bound<'_, PyAny>,
        kind: Option<i8>,
    ) -> PyResult<()> {
        let kind = match kind {
            Some(kind) => kind,
            None => match row.getattr_opt("get_row_kind")? {
                Some(get_kind) => get_kind.call0()?.getattr("value")?.extract()?,
                None => 0,
            },
        };
        // Match the writer's current projection, including routing and event
        // fields. A positional row may expose expensive unselected values.
        let values = match row.cast::<PyDict>() {
            Ok(dict) if self.blobs.is_none() => dict.clone(),
            _ => {
                // Only encode selected values in a private dictionary.
                let input = self.input_schema()?;
                let names = input.fields().iter().map(|f| f.name().as_str()).collect();
                crate::row_input::selected_row(row.clone(), self.table.schema(), Some(&names))?
            }
        };
        let table = self.table.clone();
        let schema = table.schema();
        let has_blobs = self.blobs.is_some();
        let event = schema
            .core_options()
            .rowkind_field()
            .map(|name| {
                values
                    .get_item(name)?
                    .filter(|value| !value.is_none())
                    .ok_or_else(|| {
                        PyValueError::new_err(format!(
                            "Row kind cannot be null. Check field '{name}'."
                        ))
                    })?
                    .extract::<String>()
            })
            .transpose()?;
        let present = values
            .iter()
            .filter(|(_, v)| !v.is_none())
            .map(|(key, _)| key.extract::<String>())
            .collect::<PyResult<_>>()?;
        let with_kind = !schema.primary_keys().is_empty() && event.is_none();
        let header = paimon::spec::RowKind::from_value(kind).map_err(to_py_err)?;
        let row = match self.writer_mut()? {
            WriteTarget::Table(writer) => writer.prepare_row(header, event.as_deref(), &present),
            WriteTarget::PostponeFixed(writer) => {
                writer.prepare_row(header, event.as_deref(), &present)
            }
        };
        let Some((kind, fields)) = row.map_err(to_py_err)? else {
            return Ok(());
        };

        // Ignored events and incomplete rows must never register live BLOBs.
        for field in &fields {
            let name = field.name();
            if !values.contains(name)? {
                return Err(PyValueError::new_err(format!(
                    "write_row requires row field(s) ['{name}']"
                )));
            }
        }
        let mut objects = Vec::new();
        if has_blobs {
            crate::row_input::encode_blobs(
                schema,
                std::slice::from_ref(&values),
                &[],
                &mut objects,
            )?;
        }
        let array = py.import("pyarrow")?.getattr("array")?;
        let mut schema = Vec::with_capacity(fields.len());
        let mut columns = Vec::with_capacity(fields.len());
        for field in fields {
            let value = values.get_item(field.name())?.ok_or_else(|| {
                PyValueError::new_err(format!(
                    "write_row requires row field(s) ['{}']",
                    field.name()
                ))
            })?;
            let is_blob = field.data_type().is_blob_file_field();
            let field = paimon::arrow::paimon_type_to_arrow_field(field.name(), field.data_type())
                .map_err(to_py_err)?;
            let column = if value.hasattr("__arrow_array__")? {
                crate::arrow_input::array_from_pyarrow(&array.call1((value,))?)?
            } else if is_blob && matches!(field.data_type(), ArrowDataType::Map(..)) {
                // Use the same lossless BLOB map transport as row-ID updates.
                crate::row_input::column(
                    std::slice::from_ref(&values),
                    field.name(),
                    field.data_type(),
                    false,
                )?
            } else {
                let column = array.call1((vec![value], field.data_type().to_pyarrow(py)?))?;
                crate::arrow_input::array_from_pyarrow(&column)?
            };
            if column.len() != 1 {
                return Err(PyValueError::new_err("Expected exactly one row"));
            }
            schema.push(
                field
                    .with_data_type(column.data_type().clone())
                    .with_nullable(true),
            );
            columns.push(column);
        }
        if with_kind {
            schema.push(arrow::datatypes::Field::new(
                paimon::spec::VALUE_KIND_FIELD_NAME,
                ArrowDataType::Int8,
                false,
            ));
            columns.push(Arc::new(arrow::array::Int8Array::from(vec![
                kind.to_value()
            ])));
        }
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(schema)), columns)
            .map_err(|err| PyValueError::new_err(err.to_string()))?;
        let Some(sources) = self.blobs.clone().filter(|_| !objects.is_empty()) else {
            return self.write_batches(py, &[batch], None);
        };
        let keys = sources.register(objects);
        let result = self.write_batches(py, &[batch], None);
        if result.is_err() {
            sources.discard(keys);
            self.prune_callbacks();
        }
        result
    }

    fn write_batches(
        &mut self,
        py: Python<'_>,
        batches: &[RecordBatch],
        bucket: Option<i32>,
    ) -> PyResult<()> {
        let inner = self.writer_mut()?;
        let result = py.detach(|| runtime().block_on(inner.write_arrow(batches, bucket)));
        self.prune_callbacks();
        self.write_result(result)
    }

    fn prepare_commit(
        &mut self,
        py: Python<'_>,
        commit_identifier: i64,
    ) -> PyResult<Vec<Py<PyCommitMessage>>> {
        let inner = self.writer_mut()?;
        let result = py.detach(|| runtime().block_on(inner.prepare_commit(commit_identifier)));
        if let Some(blobs) = &self.blobs {
            blobs.clear();
        }
        self.prune_callbacks();
        let messages = result.map_err(to_callback_error)?;
        self.origin
            .wrap(messages)
            .into_iter()
            .map(|message| {
                if paimon::table::internal::format_target_path(&message.inner).is_some() {
                    Ok(Bound::new(py, (PyTwoPhaseCommitMessage, message))?
                        .into_super()
                        .unbind())
                } else {
                    Py::new(py, message)
                }
            })
            .collect()
    }
}

#[pyclass(name = "BatchTableWrite", module = "pypaimon_rust")]
pub struct PyBatchTableWrite {
    state: WriteState,
    prepared: bool,
}

#[pyclass(name = "BatchTableUpdate", module = "pypaimon_rust")]
pub struct PyBatchTableUpdate {
    context: UpdateContext,
}

#[pyclass(name = "TableUpdateByRowId", module = "pypaimon_rust")]
pub struct PyTableUpdateByRowId {
    inner: TableUpdateByRowId,
    blobs: Option<Arc<BlobSources>>,
    origin: Arc<MessageOrigin>,
    table: Arc<Table>,
}

impl PyTableUpdateByRowId {
    fn stage(
        &mut self,
        py: Python<'_>,
        batches: Vec<RecordBatch>,
        objects: crate::row_input::BlobObjects,
        column_names: Vec<String>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        let messages = with_update_blobs(self.blobs.as_deref(), objects, || {
            py.detach(|| runtime().block_on(self.inner.update_columns(batches, column_names)))
        })
        .map_err(to_callback_error)?;
        Ok(self.origin.wrap(messages))
    }
}

#[pymethods]
impl PyTableUpdateByRowId {
    #[pyo3(signature = (factory))]
    fn with_blob_uri_reader_factory(
        mut slf: PyRefMut<'_, Self>,
        factory: Option<Py<PyAny>>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        let factory = update_uri_reader_factory(slf.blobs.as_ref(), factory, slf.py())?;
        slf.inner.with_blob_uri_reader_factory(factory);
        Ok(slf)
    }

    fn update_columns(
        &mut self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        column_names: Vec<String>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.stage(py, arrow_table_batches(data)?, Vec::new(), column_names)
    }

    fn update_row_columns(
        &mut self,
        py: Python<'_>,
        row: Bound<'_, PyAny>,
        row_ids: Vec<i64>,
        column_names: Vec<String>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        let rows = pyo3::types::PyTuple::new(py, [row])?;
        self.update_rows_columns(py, rows.as_any(), vec![row_ids], column_names)
    }

    fn update_rows_columns(
        &mut self,
        py: Python<'_>,
        rows: &Bound<'_, PyAny>,
        row_ids_by_row: Vec<Vec<i64>>,
        column_names: Vec<String>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        let mut objects = Vec::new();
        let Some(batch) = crate::row_input::update_batch(
            self.table.schema(),
            rows,
            row_ids_by_row,
            &column_names,
            &mut objects,
        )?
        else {
            return Ok(Vec::new());
        };
        self.stage(py, vec![batch], objects, column_names)
    }

    #[getter]
    fn commit_messages(&self) -> Vec<PyCommitMessage> {
        self.origin.wrap(self.inner.commit_messages().to_vec())
    }

    fn _abort(&mut self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| runtime().block_on(self.inner.abort()))
            .map_err(to_py_err)
    }
}

#[pyclass(name = "StreamTableUpdate", module = "pypaimon_rust")]
pub struct PyStreamTableUpdate {
    context: UpdateContext,
}

#[pymethods]
impl PyStreamTableUpdate {
    fn __reduce__(&self, py: Python<'_>) -> PyResult<BuilderPickle<UpdateState>> {
        let builder = Py::new(
            py,
            PyStreamWriteBuilder {
                context: self.context.builder.clone(),
            },
        )?;
        self.context.reduce(py, builder.into_any())
    }

    fn __setstate__(&mut self, py: Python<'_>, state: UpdateState) -> PyResult<()> {
        self.context.restore(py, state)
    }

    /// Match rows at this snapshot without changing the table used for publication.
    #[pyo3(signature = (snapshot))]
    fn with_snapshot<'py>(
        mut slf: PyRefMut<'py, Self>,
        snapshot: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.context.set_snapshot(snapshot)?;
        Ok(slf)
    }

    fn with_plan<'py>(
        mut slf: PyRefMut<'py, Self>,
        plan: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.context.with_plan(plan)?;
        Ok(slf)
    }

    #[pyo3(signature = (factory))]
    fn with_blob_uri_reader_factory(
        mut slf: PyRefMut<'_, Self>,
        factory: Option<Py<PyAny>>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        let py = slf.py();
        slf.context.with_blob_uri_reader_factory(factory, py)?;
        Ok(slf)
    }

    /// Prepare and execute a local MERGE using the actual table schemas.
    #[pyo3(signature = (source, *, on, when_matched, when_not_matched))]
    fn merge_from(
        &self,
        source: &Bound<'_, PyAny>,
        on: &Bound<'_, PyAny>,
        when_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        when_not_matched: Vec<crate::merge_types::ClauseInput<'_>>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.context
            .merge_from(source, on, when_matched, when_not_matched)
    }

    #[pyo3(signature = (source, *, on, when_matched, when_not_matched, commit_identifier))]
    fn merge_into(
        &self,
        py: Python<'_>,
        source: Option<&Bound<'_, PyAny>>,
        on: Vec<(String, String)>,
        when_matched: &Bound<'_, PyAny>,
        when_not_matched: &Bound<'_, PyAny>,
        commit_identifier: i64,
    ) -> PyResult<Vec<PyCommitMessage>> {
        // The stream committer applies the identifier to the returned messages.
        let _ = commit_identifier;
        self.context.merge_into(
            py,
            source,
            on,
            crate::merge_into::clauses(when_matched)?,
            crate::merge_into::clauses(when_not_matched)?,
        )
    }

    #[pyo3(signature = (predicate, assignments, commit_identifier, read_columns=None))]
    fn update_by_predicate(
        &self,
        py: Python<'_>,
        predicate: Option<&Bound<'_, PyDict>>,
        assignments: &Bound<'_, PyDict>,
        commit_identifier: i64,
        read_columns: Option<Vec<String>>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        let _ = commit_identifier;
        self.context
            .update_by_predicate(py, predicate, assignments, read_columns)
    }

    fn update_by_arrow_with_row_id(
        &self,
        py: Python<'_>,
        table: &Bound<'_, PyAny>,
        commit_identifier: i64,
    ) -> PyResult<Vec<PyCommitMessage>> {
        let _ = commit_identifier;
        self.context.update_by_arrow_with_row_id(py, table)
    }

    fn new_update_by_row_id(
        &self,
        py: Python<'_>,
        commit_identifier: i64,
    ) -> PyResult<PyTableUpdateByRowId> {
        let _ = commit_identifier;
        self.context.new_update_by_row_id(py)
    }

    #[pyo3(signature = (shard_num, total_shard_count, *, read_type=None, projection=None))]
    fn new_shard_updator(
        &self,
        py: Python<'_>,
        shard_num: usize,
        total_shard_count: usize,
        read_type: Option<&str>,
        projection: Option<Vec<String>>,
    ) -> PyResult<crate::shard_update::PyShardTableUpdator> {
        self.context
            .new_shard_updator(py, shard_num, total_shard_count, read_type, projection)
    }

    /// Copy the configured updater before binding operation-specific inputs.
    fn __copy__(&self) -> Self {
        Self {
            context: self.context.clone(),
        }
    }

    #[getter]
    fn update_columns(&self) -> Option<Vec<String>> {
        self.context.inner.update_columns().map(<[String]>::to_vec)
    }

    fn with_update_type<'py>(
        mut slf: PyRefMut<'py, Self>,
        update_cols: Vec<String>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.context
            .inner
            .with_update_type(update_cols)
            .map_err(to_py_err)?;
        Ok(slf)
    }

    fn upsert_by_key(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        upsert_keys: Vec<String>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.context.upsert_by_key(py, data, upsert_keys)
    }

    #[pyo3(signature = (row_ids, commit_identifier))]
    fn delete_by_row_id(
        &self,
        py: Python<'_>,
        row_ids: &Bound<'_, PyAny>,
        commit_identifier: i64,
    ) -> PyResult<Vec<PyCommitMessage>> {
        // The stream committer applies the identifier to the returned messages.
        let _ = commit_identifier;
        self.context.delete_by_row_id(py, row_ids)
    }

    #[pyo3(signature = (predicate, commit_identifier))]
    fn delete_by_predicate(
        &self,
        py: Python<'_>,
        predicate: Option<&Bound<'_, PyDict>>,
        commit_identifier: i64,
    ) -> PyResult<Vec<PyCommitMessage>> {
        let _ = commit_identifier;
        self.context.delete_by_predicate(py, predicate)
    }
}

#[pymethods]
impl PyBatchTableUpdate {
    fn __reduce__(&self, py: Python<'_>) -> PyResult<BuilderPickle<UpdateState>> {
        let builder = Py::new(
            py,
            PyBatchWriteBuilder {
                context: self.context.builder.clone(),
                static_partition: None,
            },
        )?;
        self.context.reduce(py, builder.into_any())
    }

    fn __setstate__(&mut self, py: Python<'_>, state: UpdateState) -> PyResult<()> {
        self.context.restore(py, state)
    }

    /// Match rows at this snapshot without changing the table used for publication.
    #[pyo3(signature = (snapshot))]
    fn with_snapshot<'py>(
        mut slf: PyRefMut<'py, Self>,
        snapshot: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.context.set_snapshot(snapshot)?;
        Ok(slf)
    }

    fn with_plan<'py>(
        mut slf: PyRefMut<'py, Self>,
        plan: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.context.with_plan(plan)?;
        Ok(slf)
    }

    #[pyo3(signature = (predicate))]
    fn delete_by_predicate(
        &self,
        py: Python<'_>,
        predicate: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.context.delete_by_predicate(py, predicate)
    }

    #[pyo3(signature = (factory))]
    fn with_blob_uri_reader_factory(
        mut slf: PyRefMut<'_, Self>,
        factory: Option<Py<PyAny>>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        let py = slf.py();
        slf.context.with_blob_uri_reader_factory(factory, py)?;
        Ok(slf)
    }

    /// Prepare and execute a local MERGE using the actual table schemas.
    #[pyo3(signature = (source, *, on, when_matched, when_not_matched))]
    fn merge_from(
        &self,
        source: &Bound<'_, PyAny>,
        on: &Bound<'_, PyAny>,
        when_matched: Vec<crate::merge_types::ClauseInput<'_>>,
        when_not_matched: Vec<crate::merge_types::ClauseInput<'_>>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.context
            .merge_from(source, on, when_matched, when_not_matched)
    }

    #[pyo3(signature = (source, *, on, when_matched, when_not_matched))]
    fn merge_into(
        &self,
        py: Python<'_>,
        source: Option<&Bound<'_, PyAny>>,
        on: Vec<(String, String)>,
        when_matched: &Bound<'_, PyAny>,
        when_not_matched: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.context.merge_into(
            py,
            source,
            on,
            crate::merge_into::clauses(when_matched)?,
            crate::merge_into::clauses(when_not_matched)?,
        )
    }

    #[pyo3(signature = (predicate, assignments, read_columns=None))]
    fn update_by_predicate(
        &self,
        py: Python<'_>,
        predicate: Option<&Bound<'_, PyDict>>,
        assignments: &Bound<'_, PyDict>,
        read_columns: Option<Vec<String>>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.context
            .update_by_predicate(py, predicate, assignments, read_columns)
    }

    fn update_by_arrow_with_row_id(
        &self,
        py: Python<'_>,
        table: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.context.update_by_arrow_with_row_id(py, table)
    }

    fn update_by_arrow_batches_with_row_id(
        &self,
        py: Python<'_>,
        tables: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.context.update_by_arrow_batches_with_row_id(py, tables)
    }

    fn new_update_by_row_id(&self, py: Python<'_>) -> PyResult<PyTableUpdateByRowId> {
        self.context.new_update_by_row_id(py)
    }

    #[pyo3(signature = (shard_num, total_shard_count, *, read_type=None, projection=None))]
    fn new_shard_updator(
        &self,
        py: Python<'_>,
        shard_num: usize,
        total_shard_count: usize,
        read_type: Option<&str>,
        projection: Option<Vec<String>>,
    ) -> PyResult<crate::shard_update::PyShardTableUpdator> {
        self.context
            .new_shard_updator(py, shard_num, total_shard_count, read_type, projection)
    }

    /// Copy the configured updater before binding operation-specific inputs.
    fn __copy__(&self) -> Self {
        Self {
            context: self.context.clone(),
        }
    }

    #[getter]
    fn update_columns(&self) -> Option<Vec<String>> {
        self.context.inner.update_columns().map(<[String]>::to_vec)
    }

    fn with_update_type<'py>(
        mut slf: PyRefMut<'py, Self>,
        update_cols: Vec<String>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.context
            .inner
            .with_update_type(update_cols)
            .map_err(to_py_err)?;
        Ok(slf)
    }

    fn upsert_by_key(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        upsert_keys: Vec<String>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.context.upsert_by_key(py, data, upsert_keys)
    }

    #[pyo3(signature = (row_ids))]
    fn delete_by_row_id(
        &self,
        py: Python<'_>,
        row_ids: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<PyCommitMessage>> {
        self.context.delete_by_row_id(py, row_ids)
    }
}

#[pymethods]
impl PyBatchTableWrite {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        self.state.traverse_callbacks(visit)
    }

    fn __clear__(&mut self) {
        self.state.clear_callbacks();
    }

    #[pyo3(signature = (factory))]
    fn with_blob_uri_reader_factory(
        mut slf: PyRefMut<'_, Self>,
        factory: Option<Py<PyAny>>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        let py = slf.py();
        slf.state.with_blob_uri_reader_factory(factory, py)?;
        Ok(slf)
    }

    #[pyo3(signature = (callback))]
    fn with_blob_consumer(
        mut slf: PyRefMut<'_, Self>,
        callback: Option<Py<PyAny>>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        let py = slf.py();
        slf.state.with_blob_consumer(callback, py)?;
        Ok(slf)
    }

    /// Arrow schema required by the current projection, including routing fields.
    fn input_schema(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(self.state.input_schema()?.to_pyarrow(py)?.unbind())
    }

    fn with_write_type(
        mut slf: PyRefMut<'_, Self>,
        columns: Vec<String>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.state.with_write_type(columns)?;
        Ok(slf)
    }

    fn close(&mut self, py: Python<'_>) {
        if let Some(mut writer) = self.state.inner.get_mut().unwrap().take() {
            py.detach(|| runtime().block_on(writer.close()));
        }
        self.state.clear_callbacks();
    }

    /// Read a dictionary or positional row. Explicit kind overrides get_row_kind().
    /// Live BLOB streams are opened only when core writes the selected payload.
    #[pyo3(signature = (values, kind=None))]
    fn write_row(
        &mut self,
        py: Python<'_>,
        values: &Bound<'_, PyAny>,
        kind: Option<i8>,
    ) -> PyResult<()> {
        self.state.write_row(py, values, kind)
    }

    /// Release unprepared output. Prepared messages belong to the committer.
    fn abort(&mut self, py: Python<'_>) {
        self.close(py);
    }

    #[pyo3(signature = (batch, bucket=None))]
    fn write_arrow_batch(
        &mut self,
        py: Python<'_>,
        batch: &Bound<'_, PyAny>,
        bucket: Option<i32>,
    ) -> PyResult<()> {
        self.write_arrow(py, batch, bucket)
    }

    #[pyo3(signature = (batch, bucket=None))]
    fn write_arrow(
        &mut self,
        py: Python<'_>,
        batch: &Bound<'_, PyAny>,
        bucket: Option<i32>,
    ) -> PyResult<()> {
        self.state.write_arrow(py, batch, bucket)
    }

    fn prepare_commit(&mut self, py: Python<'_>) -> PyResult<Vec<Py<PyCommitMessage>>> {
        if self.prepared {
            return Err(PyRuntimeError::new_err(
                "BatchTableWrite only supports one-time committing.",
            ));
        }
        self.prepared = true;
        self.state.prepare_commit(py, i64::MAX)
    }
}

#[pyclass(name = "StreamTableWrite", module = "pypaimon_rust")]
pub struct PyStreamTableWrite {
    state: WriteState,
}

#[pymethods]
impl PyStreamTableWrite {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        self.state.traverse_callbacks(visit)
    }

    fn __clear__(&mut self) {
        self.state.clear_callbacks();
    }

    #[pyo3(signature = (factory))]
    fn with_blob_uri_reader_factory(
        mut slf: PyRefMut<'_, Self>,
        factory: Option<Py<PyAny>>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        let py = slf.py();
        slf.state.with_blob_uri_reader_factory(factory, py)?;
        Ok(slf)
    }

    #[pyo3(signature = (callback))]
    fn with_blob_consumer(
        mut slf: PyRefMut<'_, Self>,
        callback: Option<Py<PyAny>>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        let py = slf.py();
        slf.state.with_blob_consumer(callback, py)?;
        Ok(slf)
    }

    /// Arrow schema required by the current projection, including routing fields.
    fn input_schema(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(self.state.input_schema()?.to_pyarrow(py)?.unbind())
    }

    fn with_write_type(
        mut slf: PyRefMut<'_, Self>,
        columns: Vec<String>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.state.with_write_type(columns)?;
        Ok(slf)
    }

    fn close(&mut self, py: Python<'_>) {
        if let Some(mut writer) = self.state.inner.get_mut().unwrap().take() {
            py.detach(|| runtime().block_on(writer.close()));
        }
        self.state.clear_callbacks();
    }

    /// Read a dictionary or positional row. Explicit kind overrides get_row_kind().
    /// Live BLOB streams are opened only when core writes the selected payload.
    #[pyo3(signature = (values, kind=None))]
    fn write_row(
        &mut self,
        py: Python<'_>,
        values: &Bound<'_, PyAny>,
        kind: Option<i8>,
    ) -> PyResult<()> {
        self.state.write_row(py, values, kind)
    }

    /// Release unprepared output. Prepared messages belong to the committer.
    fn abort(&mut self, py: Python<'_>) {
        self.close(py);
    }

    #[pyo3(signature = (batch, bucket=None))]
    fn write_arrow_batch(
        &mut self,
        py: Python<'_>,
        batch: &Bound<'_, PyAny>,
        bucket: Option<i32>,
    ) -> PyResult<()> {
        self.write_arrow(py, batch, bucket)
    }

    #[pyo3(signature = (batch, bucket=None))]
    fn write_arrow(
        &mut self,
        py: Python<'_>,
        batch: &Bound<'_, PyAny>,
        bucket: Option<i32>,
    ) -> PyResult<()> {
        self.state.write_arrow(py, batch, bucket)
    }

    /// Rust currently flushes synchronously and has no background compaction.
    /// The identifier also bounds retirement of captured bucket configuration.
    #[pyo3(signature = (wait_compaction=None, commit_identifier=None))]
    fn prepare_commit(
        &mut self,
        py: Python<'_>,
        wait_compaction: Option<&Bound<'_, PyAny>>,
        commit_identifier: Option<i64>,
    ) -> PyResult<Vec<Py<PyCommitMessage>>> {
        // Also accept prepare_commit(identifier) for synchronous writers.
        let commit_identifier = match commit_identifier {
            Some(identifier) => {
                if let Some(wait) = wait_compaction {
                    wait.extract::<bool>()?;
                }
                identifier
            }
            // A lone legacy wait flag must not flush checkpoint 0 or 1.
            None => wait_compaction
                .filter(|arg| !arg.is_instance_of::<PyBool>())
                .ok_or_else(|| PyTypeError::new_err("missing commit_identifier"))?
                .extract::<i64>()?,
        };
        self.state.prepare_commit(py, commit_identifier)
    }
}

/// Transport only: publication and retry notification belong to Rust core.
struct PythonCommitCallback {
    paths: Arc<BucketPaths>,
    keys: Option<Arc<FileColumns>>,
    // One Python reference shared by the core hook and the GC-visible wrapper.
    callback: Mutex<Option<Py<PyAny>>>,
}

#[async_trait::async_trait]
impl CommitCallback for PythonCommitCallback {
    async fn call(&self, context: &CommitCallbackContext) -> paimon::Result<()> {
        self.call_shared(&Arc::new(context.clone())).await
    }

    async fn call_shared(&self, context: &Arc<CommitCallbackContext>) -> paimon::Result<()> {
        // Suspend the runtime context so Python can call Native again, for
        // example to read the snapshot which triggered this callback.
        tokio::task::block_in_place(|| {
            Python::attach(|py| {
                let callback = self
                    .callback
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|callback| callback.clone_ref(py));
                let Some(callback) = callback else {
                    return Ok(());
                };
                callback.bind(py).call1((PyCommitCallbackContext::new(
                    Arc::clone(context),
                    Arc::clone(&self.paths),
                    self.keys.clone(),
                ),))?;
                Ok(())
            })
        })
        .map_err(callback_error)
    }
}

struct CommitContext {
    inner: TableCommit,
    paths: Arc<BucketPaths>,
    callbacks: Vec<Arc<PythonCommitCallback>>,
    table: Arc<Table>,
    commit_user: String,
}

impl CommitContext {
    fn new(context: &WriteContext, ignore_empty: bool) -> PyResult<Self> {
        let table = &context.table;
        let commit_user = context.commit_user();
        let inner = context
            .builder()?
            .try_new_commit()
            .map_err(to_py_err)?
            .with_row_id_conflict_rewrite()
            .map_err(to_py_err)?
            .with_ignore_empty_commit(ignore_empty);
        Ok(Self {
            inner,
            callbacks: Vec::new(),
            paths: Arc::new(
                BucketPaths::for_schema(table.location(), table.schema()).map_err(to_py_err)?,
            ),
            table: Arc::clone(table),
            commit_user: commit_user.to_string(),
        })
    }

    fn messages(
        &self,
        messages: &Bound<'_, PyAny>,
        method: &str,
        overwrite: bool,
    ) -> PyResult<Vec<CommitMessage>> {
        let table_location = self.table.location();
        let mut inner_messages = Vec::new();
        let iter = messages.try_iter().map_err(|_| {
            PyTypeError::new_err(format!(
                "{method}() expects a sequence of CommitMessage objects"
            ))
        })?;
        for item in iter {
            let item = item?;
            let msg: PyRef<'_, PyCommitMessage> = item.extract().map_err(|_| {
                PyTypeError::new_err(format!(
                    "{method}() expects a sequence of CommitMessage objects"
                ))
            })?;
            let mut inner = msg.inner.clone();
            if let Some(origin) = &msg.origin {
                if !paimon::table::internal::same_table_location(
                    &origin.table_location,
                    table_location,
                ) {
                    return Err(PyValueError::new_err(format!(
                        "commit message was prepared for a different table \
                         (message table '{}', committer table '{}')",
                        origin.table_location, table_location
                    )));
                }
                if let Some(paths) = &origin.paths {
                    // Different rules can still resolve to the same directory for this partition.
                    if paths != self.paths.as_ref()
                        && msg.bucket_path()?
                            != self
                                .paths
                                .resolve(&inner.partition, inner.bucket)
                                .map_err(to_py_err)?
                    {
                        return Err(PyValueError::new_err(
                            "commit message was prepared for a different bucket path",
                        ));
                    }
                }
                // File-store messages carry partition and bucket changes independently
                // of the committer. Only two-phase files belong to a staging user.
                if origin
                    .staging_user
                    .as_deref()
                    .is_some_and(|user| user != self.commit_user)
                {
                    return Err(PyValueError::new_err(
                        "commit message has a different commit_user \
                         (writer and committer must share one commit_user)"
                            .to_string(),
                    ));
                }
            } else {
                paimon::table::internal::validate_unpartitioned_input(
                    &self.table,
                    &inner.partition,
                )
                .map_err(to_py_err)?;
                if overwrite {
                    // The Java body has no operation flag. Apply the target committer's
                    // mode to imported messages without changing the Python object.
                    inner.mark_fixed_bucket_overwrite();
                }
            }
            inner_messages.push(inner);
        }
        Ok(inner_messages)
    }

    fn abort(&self, py: Python<'_>, messages: &Bound<'_, PyAny>) -> PyResult<()> {
        let messages = self.messages(messages, "abort", false)?;
        py.detach(|| runtime().block_on(self.inner.abort(&messages)))
            .map_err(to_py_err)
    }

    fn add_commit_callback(&mut self, py: Python<'_>, callback: Py<PyAny>) -> PyResult<()> {
        if !callback.bind(py).is_callable() {
            return Err(PyTypeError::new_err("Commit callback must be callable"));
        }
        let callback = Arc::new(PythonCommitCallback {
            paths: Arc::clone(&self.paths),
            keys: FileColumns::keys_only(self.table.schema()),
            callback: Mutex::new(Some(callback)),
        });
        self.inner
            .add_commit_callback(callback.clone())
            .map_err(to_py_err)?;
        self.callbacks.push(callback);
        Ok(())
    }

    fn traverse_callbacks(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for callback in &self.callbacks {
            visit.call(&*callback.callback.lock().unwrap())?;
        }
        Ok(())
    }

    fn clear_callbacks(&self) {
        let references = self
            .callbacks
            .iter()
            .map(|callback| callback.callback.lock().unwrap().take())
            .collect::<Vec<_>>();
        // Destructors can re-enter Native. Release every lock before dropping
        // references. PyPaimon owns close() on the original callback objects.
        drop(references);
    }

    fn committer(&self, properties: Option<HashMap<String, String>>) -> TableCommit {
        // Properties belong to this call, including retries. The reusable
        // stream context must not carry them into a later checkpoint.
        self.inner
            .clone()
            .with_snapshot_properties(properties.unwrap_or_default())
    }
}

#[pyclass(name = "BatchTableCommit", module = "pypaimon_rust")]
pub struct PyBatchTableCommit {
    context: CommitContext,
    overwrite: bool,
    static_partition: Option<PartitionSpec>,
    committed: bool,
}

impl PyBatchTableCommit {
    fn check_committed(&mut self) -> PyResult<()> {
        if self.committed {
            return Err(PyRuntimeError::new_err(
                "BatchTableCommit only supports one-time committing.",
            ));
        }
        self.committed = true;
        Ok(())
    }
}

#[pyclass(name = "RowIdRewriteGroup", module = "pypaimon_rust", frozen, get_all)]
pub struct PyRowIdRewriteGroup {
    columns: Vec<String>,
    staged: Py<crate::read::PyPlan>,
    current: Py<crate::read::PyPlan>,
}

#[pyclass(name = "RowIdRewritePlan", module = "pypaimon_rust", frozen, get_all)]
pub struct PyRowIdRewritePlan {
    remaining_messages: Py<pyo3::types::PyList>,
    rewritten_file_count: usize,
    groups: Py<pyo3::types::PyList>,
}

#[pymethods]
impl PyBatchTableCommit {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        self.context.traverse_callbacks(visit)
    }

    fn __clear__(&mut self) {
        self.context.clear_callbacks();
    }

    /// Register an idempotent callback receiving the committed core context.
    fn add_commit_callback(&mut self, py: Python<'_>, callback: Py<PyAny>) -> PyResult<()> {
        self.context.add_commit_callback(py, callback)
    }

    /// Release callback references; callback resources belong to the caller.
    fn close(&self) {
        self.context.clear_callbacks();
    }

    #[pyo3(signature = (messages, snapshot_properties=None))]
    fn commit(
        &mut self,
        py: Python<'_>,
        messages: &Bound<'_, PyAny>,
        snapshot_properties: Option<HashMap<String, String>>,
    ) -> PyResult<()> {
        let messages = self.context.messages(messages, "commit", self.overwrite)?;
        self.check_committed()?;
        let committer = self.context.committer(snapshot_properties);
        py.detach(|| {
            runtime().block_on(async {
                if self.overwrite {
                    committer
                        .overwrite(messages, self.static_partition.clone())
                        .await
                } else {
                    committer.commit(messages).await
                }
            })
        })
        .map_err(to_callback_error)
    }

    /// Plan distributed recovery without publishing or consuming the committer.
    fn plan_row_id_rewrite(
        &self,
        py: Python<'_>,
        messages: &Bound<'_, PyAny>,
        snapshot: &crate::snapshot::PySnapshot,
    ) -> PyResult<Option<PyRowIdRewritePlan>> {
        let messages = self
            .context
            .messages(messages, "plan_row_id_rewrite", false)?;
        let plan = py
            .detach(|| {
                runtime().block_on(async {
                    let mut plan = self
                        .context
                        .inner
                        .plan_row_id_rewrite(&messages, &snapshot.inner)
                        .await?;
                    if let Some(plan) = &mut plan {
                        for group in &mut plan.groups {
                            for scan in [&mut group.staged, &mut group.current] {
                                paimon::table::internal::capture_plan(&self.context.table, scan)
                                    .await?;
                            }
                        }
                    }
                    Ok(plan)
                })
            })
            .map_err(to_py_err)?;
        let Some(plan) = plan else { return Ok(None) };
        let remaining =
            MessageOrigin::for_table(&self.context.table)?.wrap(plan.remaining_messages);
        let groups = plan
            .groups
            .into_iter()
            .map(|group| {
                Ok(PyRowIdRewriteGroup {
                    columns: group.columns,
                    staged: Py::new(py, crate::read::PyPlan::from(group.staged))?,
                    current: Py::new(py, crate::read::PyPlan::from(group.current))?,
                })
            })
            .collect::<PyResult<Vec<_>>>()?;
        Ok(Some(PyRowIdRewritePlan {
            remaining_messages: pyo3::types::PyList::new(py, remaining)?.unbind(),
            rewritten_file_count: plan.rewritten_file_count,
            groups: pyo3::types::PyList::new(py, groups)?.unbind(),
        }))
    }

    /// Validate logical DML conflicts without publishing or deleting any files.
    fn check_row_id_conflicts(
        &self,
        py: Python<'_>,
        messages: &Bound<'_, PyAny>,
        latest_snapshot_id: i64,
        check_from_snapshot: i64,
    ) -> PyResult<()> {
        let messages = self
            .context
            .messages(messages, "check_row_id_conflicts", false)?;
        py.detach(|| {
            runtime().block_on(self.context.inner.check_row_id_conflicts(
                &messages,
                latest_snapshot_id,
                check_from_snapshot,
            ))
        })
        .map_err(to_py_err)
    }

    fn truncate_table(&mut self, py: Python<'_>) -> PyResult<()> {
        self.check_committed()?;
        py.detach(|| runtime().block_on(self.context.inner.truncate_table()))
            .map_err(to_callback_error)
    }

    fn truncate_partitions(
        &self,
        py: Python<'_>,
        partitions: Vec<PythonPartitionSpec>,
    ) -> PyResult<()> {
        let partitions = partitions
            .into_iter()
            .map(|spec| partition_spec(py, &self.context.table, spec))
            .collect::<PyResult<Vec<_>>>()?;
        py.detach(|| runtime().block_on(self.context.inner.drop_partitions(partitions)))
            .map_err(to_callback_error)
    }

    fn abort(&self, py: Python<'_>, messages: &Bound<'_, PyAny>) -> PyResult<()> {
        self.context.abort(py, messages)
    }
}

#[pyclass(name = "StreamTableCommit", module = "pypaimon_rust")]
pub struct PyStreamTableCommit {
    context: CommitContext,
}

#[pymethods]
impl PyStreamTableCommit {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        self.context.traverse_callbacks(visit)
    }

    fn __clear__(&mut self) {
        self.context.clear_callbacks();
    }

    /// Register an idempotent callback receiving the committed core context.
    fn add_commit_callback(&mut self, py: Python<'_>, callback: Py<PyAny>) -> PyResult<()> {
        self.context.add_commit_callback(py, callback)
    }

    /// Release callback references; callback resources belong to the caller.
    fn close(&self) {
        self.context.clear_callbacks();
    }

    #[pyo3(signature = (commit_identifier, messages, snapshot_properties=None))]
    fn commit(
        &self,
        py: Python<'_>,
        commit_identifier: i64,
        messages: &Bound<'_, PyAny>,
        snapshot_properties: Option<HashMap<String, String>>,
    ) -> PyResult<()> {
        let messages = self.context.messages(messages, "commit", false)?;
        let committer = self.context.committer(snapshot_properties);
        py.detach(|| {
            runtime().block_on(committer.commit_with_identifier(messages, commit_identifier))
        })
        .map_err(to_callback_error)
    }

    /// Sort identifiers, filter already committed groups, and return the number committed.
    fn filter_and_commit(
        &self,
        py: Python<'_>,
        commit_identifiers_and_messages: &Bound<'_, PyDict>,
    ) -> PyResult<usize> {
        let commits = commit_identifiers_and_messages
            .iter()
            .map(|(id, messages)| {
                Ok((
                    id.extract::<i64>()?,
                    self.context
                        .messages(&messages, "filter_and_commit", false)?,
                ))
            })
            .collect::<PyResult<Vec<_>>>()?;
        py.detach(|| runtime().block_on(self.context.inner.filter_and_commit(commits)))
            .map_err(to_callback_error)
    }

    fn abort(&self, py: Python<'_>, messages: &Bound<'_, PyAny>) -> PyResult<()> {
        self.context.abort(py, messages)
    }
}

/// The writer shares one immutable set of partition rules and key types
/// across its messages. Neither a Table nor a catalog is needed on a worker.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct MessageOrigin {
    table_location: String,
    // Staged Format Table files have a separate pickle representation.
    #[serde(skip)]
    staging_user: Option<String>,
    paths: Option<BucketPaths>,
    keys: Option<Arc<FileColumns>>,
}

impl MessageOrigin {
    pub(crate) fn for_table(table: &Table) -> PyResult<Arc<Self>> {
        Self::from_schema(table.location(), table.schema())
    }

    pub(crate) fn from_schema(location: &str, schema: &TableSchema) -> PyResult<Arc<Self>> {
        Ok(Arc::new(Self {
            table_location: location.to_owned(),
            staging_user: None,
            paths: Some(BucketPaths::for_schema(location, schema).map_err(to_py_err)?),
            keys: FileColumns::keys_only(schema),
        }))
    }

    fn format(table_location: String, commit_user: String) -> Arc<Self> {
        Arc::new(Self {
            table_location,
            staging_user: Some(commit_user),
            paths: None,
            keys: None,
        })
    }

    pub(crate) fn wrap(self: &Arc<Self>, messages: Vec<CommitMessage>) -> Vec<PyCommitMessage> {
        messages
            .into_iter()
            .map(|inner| PyCommitMessage {
                inner,
                origin: Some(self.clone()),
            })
            .collect()
    }
}

/// A commit message produced by `prepare_commit` or decoded from the Java v14 body.
/// The Java body contains no table, commit user, or operation context.
#[pyclass(name = "CommitMessage", module = "pypaimon_rust", subclass)]
pub struct PyCommitMessage {
    inner: CommitMessage,
    origin: Option<Arc<MessageOrigin>>,
}

impl PyCommitMessage {
    fn paths(&self) -> PyResult<&BucketPaths> {
        self.origin
            .as_ref()
            .and_then(|origin| origin.paths.as_ref())
            .ok_or_else(|| PyValueError::new_err("Prepared file-store message required"))
    }

    fn files(&self, files: &[DataFileMeta]) -> Vec<PyDataFileMeta> {
        let columns = self.origin.as_ref().and_then(|origin| origin.keys.as_ref());
        files
            .iter()
            .cloned()
            .map(|inner| PyDataFileMeta {
                path: None,
                inner,
                columns: columns.cloned(),
            })
            .collect()
    }

    pub(crate) fn new(inner: CommitMessage) -> Self {
        Self {
            inner,
            origin: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Int64Array};
    use paimon::catalog::Identifier;
    use paimon::io::FileIOBuilder;
    use paimon::spec::{BigIntType, IntType, Schema, TableSchema, VarCharType};
    use pyo3::ffi::c_str;

    fn merge_locals(py: Python<'_>) -> Bound<'_, PyDict> {
        let locals = PyDict::new(py);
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
    fn row_id_delete_inputs_preserve_arrow_chunks_and_integer_values() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
valid = [
    ([2, 1], [2, 1], [2]),
    ((2, 1), [2, 1], [2]),
    (pa.array([None, 2, 1, None], type=pa.int64()).slice(1, 2), [2, 1], [2]),
    (pa.chunked_array([[999, 2], [1, 999]], type=pa.int16()).slice(1, 2), [2, 1], [1, 1]),
    (pa.array([2 ** 63 - 1], type=pa.uint64()), [2 ** 63 - 1], [1]),
    (pa.array([], type=pa.uint32()), [], [0]),
    (pa.chunked_array([], type=pa.int64()), [], []),
]
invalid = [
    (pa.array([None], type=pa.int64()), 'value'),
    (pa.chunked_array([[0], [None]], type=pa.int64()), 'value'),
    (pa.array([2 ** 63], type=pa.uint64()), 'value'),
    (pa.chunked_array([[0], [2 ** 63]], type=pa.uint64()), 'value'),
    (pa.array([1.5]), 'type'),
    (pa.array([True]), 'type'),
    (pa.array([], type=pa.bool_()), 'type'),
    (pa.array([], type=pa.string()), 'type'),
    (pa.chunked_array([], type=pa.float64()), 'type'),
    ([1.5], 'type'),
    ([None], 'value'),
    ([True], 'type'),
    (iter([0, '3']), 'type'),
    ([2 ** 63], 'overflow'),
]
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            for case in locals
                .get_item("valid")
                .unwrap()
                .unwrap()
                .try_iter()
                .unwrap()
            {
                let case = case.unwrap();
                let arrays = crate::arrow_input::row_id_chunks(
                    &case.get_item(0).unwrap(),
                    crate::arrow_input::RowIdInput::Integers,
                )
                .unwrap();
                let values: Vec<i64> = arrays
                    .iter()
                    .flat_map(|array| array.values().iter().copied())
                    .collect();
                let lengths: Vec<usize> = arrays.iter().map(Int64Array::len).collect();
                assert_eq!(
                    values,
                    case.get_item(1).unwrap().extract::<Vec<i64>>().unwrap()
                );
                assert_eq!(
                    lengths,
                    case.get_item(2).unwrap().extract::<Vec<usize>>().unwrap()
                );
            }
            for case in locals
                .get_item("invalid")
                .unwrap()
                .unwrap()
                .try_iter()
                .unwrap()
            {
                let case = case.unwrap();
                let error = crate::arrow_input::row_id_chunks(
                    &case.get_item(0).unwrap(),
                    crate::arrow_input::RowIdInput::Integers,
                )
                .unwrap_err();
                let kind: String = case.get_item(1).unwrap().extract().unwrap();
                assert!(
                    match kind.as_str() {
                        "type" => error.is_instance_of::<PyTypeError>(py),
                        "value" => error.is_instance_of::<PyValueError>(py),
                        "overflow" => error.is_instance_of::<pyo3::exceptions::PyOverflowError>(py),
                        _ => false,
                    },
                    "unexpected {kind} error: {error}"
                );
            }
        });
    }

    #[test]
    fn captured_plan_rejects_other_operations_before_python_input_consumption() {
        Python::attach(|py| {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "planned_binding_boundary"),
                "memory:/planned_binding_boundary".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let locals = PyDict::new(py);
            locals
                .set_item(
                    "batch",
                    Py::new(py, PyBatchWriteBuilder::new(table.clone())).unwrap(),
                )
                .unwrap();
            locals
                .set_item(
                    "stream",
                    Py::new(py, PyStreamWriteBuilder::new(table)).unwrap(),
                )
                .unwrap();
            locals
                .set_item("Plan", py.get_type::<crate::read::PyPlan>())
                .unwrap();
            py.run(c_str!(r#"
class ExplodingInput:
    def __iter__(self):
        raise AssertionError('the supplied plan must reject input before iteration')

for builder, identifier in [(batch, None), (stream, 7)]:
    update = builder.new_update()
    assert update.with_plan(Plan(None, [])) is update
    assert update.with_plan(Plan(None, [])) is update
    options = {} if identifier is None else {'commit_identifier': identifier}
    operations = [
        lambda: update.upsert_by_key(ExplodingInput(), ['id']),
        lambda: update.merge_into(ExplodingInput(), on=[], when_matched=[], when_not_matched=[], **options),
    ]
    for operation in operations:
        try:
            operation()
        except ValueError as error:
            assert 'with_plan supports only row-ID' in str(error), str(error)
        else:
            raise AssertionError('captured plan was silently ignored')
"#),Some(&locals),Some(&locals)).unwrap();
        });
    }

    #[test]
    fn row_id_conflict_check_does_not_publish_or_consume_batch_commit() {
        use arrow::array::{Array, Int32Array, Int64Array};
        use futures::TryStreamExt;

        Python::attach(|py| {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "conflict_check_binding"),
                "memory:/conflict_check_binding".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let messages = py.detach(|| {
                runtime().block_on(async {
                    let mut writer = table.new_write_builder().new_write().unwrap();
                    let batch = RecordBatch::try_new(
                        paimon::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
                        vec![Arc::new(Int32Array::from(vec![1, 2]))],
                    )
                    .unwrap();
                    writer.write_arrow_batch(&batch).await.unwrap();
                    table
                        .new_write_builder()
                        .new_commit()
                        .commit(writer.prepare_commit().await.unwrap())
                        .await
                        .unwrap();
                    writer.close().await;
                    let updates = RecordBatch::try_from_iter(vec![
                        (
                            "_ROW_ID",
                            Arc::new(Int64Array::from(vec![0])) as arrow::array::ArrayRef,
                        ),
                        (
                            "id",
                            Arc::new(Int32Array::from(vec![9])) as arrow::array::ArrayRef,
                        ),
                    ])
                    .unwrap();
                    table
                        .new_write_builder()
                        .new_update()
                        .unwrap()
                        .update_by_arrow_with_row_id(vec![updates])
                        .await
                        .unwrap()
                })
            });
            let messages = messages
                .into_iter()
                .map(PyCommitMessage::new)
                .collect::<Vec<_>>();
            let builder = PyBatchWriteBuilder::new(table.clone());
            let commit = Py::new(py, builder.new_commit().unwrap()).unwrap();
            let locals = PyDict::new(py);
            locals.set_item("commit", commit).unwrap();
            locals.set_item("messages", messages).unwrap();
            py.run(
                c_str!("commit.check_row_id_conflicts(messages, 1, 1)"),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let snapshot = py
                .detach(|| runtime().block_on(table.snapshot_manager().get_latest_snapshot()))
                .unwrap()
                .unwrap();
            assert_eq!(snapshot.id(), 1, "the independent check must not publish");
            py.run(
                c_str!("commit.commit(messages)"),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            py.detach(|| {
                runtime().block_on(async {
                    let snapshot = table
                        .snapshot_manager()
                        .get_latest_snapshot()
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        snapshot.id(),
                        2,
                        "the check must not consume the batch boundary"
                    );
                    let builder = table.new_read_builder();
                    let plan = builder.new_scan().plan().await.unwrap();
                    let batches = builder
                        .new_read()
                        .unwrap()
                        .to_arrow(plan.splits())
                        .unwrap()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap();
                    let mut values = batches
                        .iter()
                        .flat_map(|batch| {
                            let values = batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<Int32Array>()
                                .unwrap();
                            assert_eq!(values.null_count(), 0);
                            values.values().to_vec()
                        })
                        .collect::<Vec<_>>();
                    values.sort_unstable();
                    assert_eq!(values, [2, 9]);
                })
            });
        });
    }

    #[test]
    fn public_uri_factory_and_commit_user_setters_are_chainable() {
        Python::attach(|py| {
            let io = FileIOBuilder::new("memory").build().unwrap();
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                io.clone(),
                Identifier::new("default", "public_uri_setters"),
                "memory:/public_uri_setters".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let fixed_schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("bucket", "-2")
                .build()
                .unwrap();
            let fixed = Arc::new(Table::new(
                io,
                Identifier::new("default", "public_commit_user"),
                "memory:/public_commit_user".into(),
                TableSchema::new(0, &fixed_schema),
                None,
            ));
            let batch = Py::new(py, PyBatchWriteBuilder::new(table.clone())).unwrap();
            let stream = Py::new(py, PyStreamWriteBuilder::new(table)).unwrap();
            let fixed =
                Py::new(py, PyPostponeFixedBucketWriteBuilder::new(fixed).unwrap()).unwrap();
            let locals = PyDict::new(py);
            locals.set_item("batch", batch).unwrap();
            locals.set_item("stream", stream).unwrap();
            locals.set_item("fixed", fixed).unwrap();
            py.run(
                c_str!(
                    r#"
import io

class Reader:
    def new_input_stream(self, uri):
        return io.BytesIO(uri.encode())

class Factory:
    def create(self, uri):
        return Reader()

factory = Factory()
for builder in [batch, stream, fixed]:
    assert builder.with_commit_user('public-job') is builder
    assert not hasattr(builder, '_with_commit_user')
    for invalid in ['', '..', 'name/part']:
        try:
            builder.with_commit_user(invalid)
        except ValueError:
            pass
        else:
            raise AssertionError('invalid commit user accepted')

for builder in [batch, stream]:
    writer = builder.new_write()
    assert writer.with_blob_uri_reader_factory(factory) is writer
    assert writer.with_blob_uri_reader_factory(None) is writer
    writer.close()
    update = builder.new_update()
    row_id = (update.new_update_by_row_id() if builder is batch else
              update.new_update_by_row_id(7))
    for operation in [update, row_id]:
        assert operation.with_blob_uri_reader_factory(factory) is operation
        try:
            operation.with_blob_uri_reader_factory(type('Invalid', (), {'create': None})())
        except TypeError:
            pass
        else:
            raise AssertionError('factory without callable create accepted')
        assert operation.with_blob_uri_reader_factory(None) is operation
        assert not hasattr(operation, '_with_blob_uri_reader_factory')
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn postpone_resolve_bucket_plan_binding_round_trips_arrow_and_overwrite_precedence() {
        Python::attach(|py| {
            let schema = Schema::builder()
                .column("pt", DataType::VarChar(VarCharType::string_type()))
                .column("id", DataType::Int(IntType::new()))
                .partition_keys(["pt"])
                .primary_key(["pt", "id"])
                .option("bucket", "-2")
                .option("postpone.default-bucket-num", "7")
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "bucket_plan_binding"),
                "memory:/bucket_plan_binding".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let builder = Py::new(
                py,
                PyPostponeFixedBucketWriteBuilder::new(table.clone()).unwrap(),
            )
            .unwrap();
            let overwrite =
                Py::new(py, PyPostponeFixedBucketWriteBuilder::new(table).unwrap()).unwrap();
            let locals = PyDict::new(py);
            locals.set_item("builder", builder).unwrap();
            locals.set_item("overwrite", overwrite).unwrap();
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
empty = builder.resolve_bucket_plan()
assert not hasattr(builder, 'bucket_plan')
assert isinstance(empty, pa.RecordBatch)
assert empty.schema.names == ['pt', 'total_buckets']
assert empty.num_rows == 0
assert empty.schema.field('total_buckets') == pa.field('total_buckets', pa.int32(), nullable=False)
plan = pa.RecordBatch.from_arrays([pa.array(['b', 'a']), pa.array([3, 2], type=pa.int32())],
                                 names=['pt', 'total_buckets'])
worker = builder.new_write(bucket_plan=plan)
worker.close()
assert builder.resolve_bucket_plan().num_rows == 0
builder.with_bucket_plan(plan)
assert builder.new_bucket_planner().current_plan().equals(builder.resolve_bucket_plan())
worker = builder.new_write(bucket_plan=plan.slice(0, 1))
worker.close()
try:
    builder.new_write(bucket_plan=plan.select(['pt']))
except ValueError:
    pass
else:
    raise AssertionError("expected invalid worker plan to fail")
assert sorted(zip(*builder.resolve_bucket_plan().to_pydict().values())) == [('a', 2), ('b', 3)]
builder.with_overwrite()
assert builder.resolve_bucket_plan().num_rows == 2
overwrite.with_overwrite()
assert overwrite.resolve_bucket_plan().num_rows == 0
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn replaced_blob_consumers_are_visible_to_writer_cycle_collection() {
        Python::attach(|py| {
            for batch in [false, true] {
                let schema = Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .build()
                    .unwrap();
                let table = Arc::new(Table::new(
                    FileIOBuilder::new("memory").build().unwrap(),
                    Identifier::new("default", "blob_callback_gc"),
                    "memory:/blob_callback_gc".into(),
                    TableSchema::new(0, &schema),
                    None,
                ));
                let context = WriteContext::new(table);
                let writer = if batch {
                    Py::new(
                        py,
                        PyBatchTableWrite {
                            state: context.new_write(false).unwrap(),
                            prepared: false,
                        },
                    )
                    .unwrap()
                    .into_any()
                } else {
                    Py::new(
                        py,
                        PyStreamTableWrite {
                            state: context.new_write(false).unwrap(),
                        },
                    )
                    .unwrap()
                    .into_any()
                };
                let locals = PyDict::new(py);
                locals.set_item("writer", writer).unwrap();
                py.run(
                    c_str!(
                        r#"
import gc
finalized = []
class Callback:
    def __init__(self, writer, label):
        self.writer = writer
        self.label = label
    def __call__(self, field, descriptor):
        return False
    def __del__(self):
        finalized.append(self.label)
writer.with_blob_consumer(Callback(writer, 'first'))
"#
                    ),
                    Some(&locals),
                    Some(&locals),
                )
                .unwrap();
                // Capture the first callback in core without importing PyArrow
                // or building/installing the extension for a Python test.
                let input = RecordBatch::try_from_iter([(
                    "id",
                    Arc::new(arrow::array::Int32Array::from(vec![1])) as arrow::array::ArrayRef,
                )])
                .unwrap();
                let object = locals.get_item("writer").unwrap().unwrap();
                if batch {
                    let mut writer = object.extract::<PyRefMut<'_, PyBatchTableWrite>>().unwrap();
                    let inner = writer.state.writer_mut().unwrap();
                    py.detach(|| {
                        runtime().block_on(inner.write_arrow(std::slice::from_ref(&input), None))
                    })
                    .unwrap();
                } else {
                    let mut writer = object
                        .extract::<PyRefMut<'_, PyStreamTableWrite>>()
                        .unwrap();
                    let inner = writer.state.writer_mut().unwrap();
                    py.detach(|| {
                        runtime().block_on(inner.write_arrow(std::slice::from_ref(&input), None))
                    })
                    .unwrap();
                }
                drop(object);
                py.run(
                    c_str!(
                        r#"
writer.with_blob_consumer(Callback(writer, 'second'))
assert finalized == []
del writer
gc.collect()
assert sorted(finalized) == ['first', 'second'], finalized
"#
                    ),
                    Some(&locals),
                    Some(&locals),
                )
                .unwrap();
            }
        });
    }

    #[test]
    fn idle_bucket_prepare_releases_only_retired_python_blob_consumers() {
        Python::attach(|py| {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("pt", DataType::Int(IntType::new()))
                .partition_keys(["pt"])
                .option("bucket", "-1")
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "retired_callbacks"),
                "memory:/retired_callbacks".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let writer = Py::new(
                py,
                PyStreamTableWrite {
                    state: WriteContext::new(table.clone()).new_write(false).unwrap(),
                },
            )
            .unwrap();
            let locals = PyDict::new(py);
            locals.set_item("writer", &writer).unwrap();
            py.run(
                c_str!(
                    r#"
import gc
import weakref
finalized = []
class Callback:
    def __init__(self, label):
        self.label = label
    def __call__(self, field, descriptor):
        return False
    def __del__(self):
        finalized.append(self.label)
def install(label):
    callback = Callback(label)
    writer.with_blob_consumer(callback)
    return weakref.ref(callback)
first = install('first')
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let write_partition = |partition| {
                let input = RecordBatch::try_from_iter([
                    (
                        "id",
                        Arc::new(arrow::array::Int32Array::from(vec![1])) as arrow::array::ArrayRef,
                    ),
                    (
                        "pt",
                        Arc::new(arrow::array::Int32Array::from(vec![partition]))
                            as arrow::array::ArrayRef,
                    ),
                ])
                .unwrap();
                let mut borrowed = writer.borrow_mut(py);
                let inner = borrowed.state.writer_mut().unwrap();
                py.detach(|| {
                    runtime().block_on(inner.write_arrow(std::slice::from_ref(&input), None))
                })
                .unwrap();
            };
            write_partition(1);
            py.run(
                c_str!("second = install('second')"),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            write_partition(2);
            py.run(
                c_str!("current = install('current')"),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            assert_eq!(
                writer
                    .borrow_mut(py)
                    .state
                    .prepare_commit(py, 1)
                    .unwrap()
                    .len(),
                2
            );
            let prepared_files = py
                .detach(|| {
                    runtime().block_on(table.file_io().list_status_recursive(table.location()))
                })
                .unwrap();
            assert!(!prepared_files.is_empty());
            py.run(
                c_str!("gc.collect(); assert first() is not None and second() is not None and current() is not None"),
                Some(&locals), Some(&locals),
            ).unwrap();
            write_partition(2);
            assert_eq!(
                writer
                    .borrow_mut(py)
                    .state
                    .prepare_commit(py, 2)
                    .unwrap()
                    .len(),
                1
            );
            py.run(
                c_str!("gc.collect(); assert first() is None; assert second() is not None and current() is not None; assert finalized == ['first']"),
                Some(&locals), Some(&locals),
            ).unwrap();
            for file in prepared_files.iter().filter(|file| !file.is_dir) {
                assert!(py
                    .detach(|| runtime().block_on(table.file_io().exists(&file.path)))
                    .unwrap());
            }
            writer.borrow_mut(py).close(py);
            py.run(
                c_str!("gc.collect(); assert second() is None and current() is None"),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            for file in prepared_files.iter().filter(|file| !file.is_dir) {
                assert!(py
                    .detach(|| runtime().block_on(table.file_io().exists(&file.path)))
                    .unwrap());
            }
        });
    }

    #[test]
    fn merge_into_rejects_legacy_dictionary_clauses() {
        Python::attach(|py| {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "typed_merge_clauses"),
                "memory:/typed-merge-clauses".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let update = Py::new(py, PyBatchWriteBuilder::new(table))
                .unwrap()
                .bind(py)
                .call_method0("new_update")
                .unwrap();
            let locals = PyDict::new(py);
            locals.set_item("update", update).unwrap();
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
source = pa.table({'id': pa.array([], pa.int32())})
for matched, unmatched in [
    ([dict(condition=None, delete=False, assignments=[('id', 'source', 'id')])], []),
    ([], [dict(condition=None, assignments=[('id', 'source', 'id')])]),
]:
    try:
        update.merge_into(source, on=[('id', 'id')],
                          when_matched=matched, when_not_matched=unmatched)
    except TypeError:
        pass
    else:
        raise AssertionError('MERGE accepted a legacy dictionary clause')
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn typed_merge_into_preserves_literal_and_callback_evaluation() {
        use arrow::array::Int32Array;
        use futures::TryStreamExt;

        Python::attach(|py| {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "typed_merge_lazy_values"),
                "memory:/typed-merge-lazy-values".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let locals = merge_locals(py);
            locals
                .set_item(
                    "builder",
                    Py::new(py, PyBatchWriteBuilder::new(table.clone())).unwrap(),
                )
                .unwrap();
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
source = pa.table({'id': pa.array([1, 2], pa.int32()),
                   'value': pa.array([10, 20], pa.int32())})
update = builder.new_update()
literal_calls = []
def literal_value(rows):
    literal_calls.append(rows.num_rows)
    return pa.array([99, 99], pa.int32())
unused = WhenNotMatched({'id': MergeAssignment.source_column('id'),
                         'value': MergeAssignment.literal(literal_value)},
                        condition='"s.id" < 0')
assert update.merge_into(source, on=[('id', 'id')], when_matched=[],
                         when_not_matched=[unused]) == []
assert literal_calls == []
selected = WhenNotMatched({'id': MergeAssignment.source_column('id'),
                           'value': MergeAssignment.literal(literal_value)})
try:
    update.merge_into(source, on=[('id', 'id')], when_matched=[],
                      when_not_matched=[selected])
except (TypeError, ValueError):
    pass
else:
    raise AssertionError('callable literal was evaluated as an assignment function')
assert literal_calls == []

failure = LookupError('typed MERGE callback failed')
callback_rows = []
def assignment(rows):
    callback_rows.append(rows['s.id'].to_pylist())
    if len(callback_rows) == 1:
        raise failure
    return pa.chunked_array([pa.array([21], pa.int32())])
assignments = {'id': MergeAssignment.source_column('id'),
               'value': MergeAssignment.function(function=assignment)}
clause = WhenNotMatched(assignments, condition='"s.id" = 2')
assignments.clear()
for attempt in [1, 2]:
    try:
        messages = update.merge_into(source, on=[('id', 'id')], when_matched=[],
                                     when_not_matched=[unused, clause])
    except LookupError as error:
        assert attempt == 1
        assert error is failure
    else:
        assert attempt == 2
        builder.new_commit().commit(messages)
assert callback_rows == [[2], [2]]
assert literal_calls == []
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let batches = py.detach(|| {
                runtime().block_on(async {
                    let builder = table.new_read_builder();
                    let plan = builder.new_scan().plan().await.unwrap();
                    builder
                        .new_read()
                        .unwrap()
                        .to_arrow(plan.splits())
                        .unwrap()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap()
                })
            });
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            assert_eq!(
                batches[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                2
            );
            assert_eq!(
                batches[0]
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                21
            );
        });
    }

    #[test]
    fn merge_table_source_conditions_resolve_read_metadata() {
        Python::attach(|py| {
            for metadata in ["_ROW_ID", "_SEQUENCE_NUMBER"] {
                let schema = Schema::builder()
                    .column("id", DataType::BigInt(BigIntType::new()))
                    .column("value", DataType::Int(IntType::new()))
                    .option("row-tracking.enabled", "true")
                    .option("data-evolution.enabled", "true")
                    .build()
                    .unwrap();
                let file_io = FileIOBuilder::new("memory").build().unwrap();
                let table = Arc::new(Table::new(
                    file_io.clone(),
                    Identifier::new("default", "metadata_merge_target"),
                    "memory:/metadata-merge-target".into(),
                    TableSchema::new(0, &schema),
                    None,
                ));
                let source = Arc::new(Table::new(
                    file_io,
                    Identifier::new("default", "metadata_merge_source"),
                    "memory:/metadata-merge-source".into(),
                    TableSchema::new(0, &schema),
                    None,
                ));
                let source = Py::new(py, crate::table::PyTable::new(source)).unwrap();
                let context = UpdateContext::new(&WriteContext::new(table), None).unwrap();
                let locals = merge_locals(py);
                locals.set_item("metadata", metadata).unwrap();
                py.run(
                    c_str!(
                        r#"
condition = '"s.' + metadata + '" >= 0'
matched = [WhenMatched.update({'value': MergeAssignment.source_column('value')}, condition=condition)]
not_matched = [WhenNotMatched({'id': MergeAssignment.source_column(metadata),
                              'value': MergeAssignment.source_column('value')}, condition=condition)]
"#
                    ),
                    Some(&locals),
                    Some(&locals),
                )
                .unwrap();
                let messages = context
                    .merge_into(
                        py,
                        Some(source.bind(py).as_any()),
                        vec![("id".into(), metadata.into())],
                        crate::merge_into::clauses(&locals.get_item("matched").unwrap().unwrap())
                            .unwrap(),
                        crate::merge_into::clauses(
                            &locals.get_item("not_matched").unwrap().unwrap(),
                        )
                        .unwrap(),
                    )
                    .unwrap();
                // Conditions must compile even when both snapshots are empty;
                // empty input prepares no mutation files or synthetic rows.
                assert!(messages.is_empty());
            }
        });
    }

    #[test]
    fn merge_table_source_metadata_conditions_update_and_insert() {
        use arrow::array::{Array, Int32Array, Int64Array};
        use futures::TryStreamExt;

        async fn seed(table: &Table, ids: Vec<i64>, values: Vec<i32>) {
            let batch = RecordBatch::try_new(
                paimon::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int32Array::from(values)),
                ],
            )
            .unwrap();
            let builder = table.new_write_builder();
            let mut writer = builder.new_write().unwrap();
            writer.write_arrow_batch(&batch).await.unwrap();
            builder
                .new_commit()
                .commit(writer.prepare_commit().await.unwrap())
                .await
                .unwrap();
            writer.close().await;
        }

        async fn read(table: &Table, projection: &[&str]) -> Vec<RecordBatch> {
            let mut builder = table.new_read_builder();
            builder.with_projection(projection).unwrap();
            let plan = builder.new_scan().plan().await.unwrap();
            builder
                .new_read()
                .unwrap()
                .to_arrow(plan.splits())
                .unwrap()
                .try_collect()
                .await
                .unwrap()
        }

        Python::attach(|py| {
            for metadata in ["_ROW_ID", "_SEQUENCE_NUMBER"] {
                let schema = Schema::builder()
                    .column("id", DataType::BigInt(BigIntType::new()))
                    .column("value", DataType::Int(IntType::new()))
                    .option("row-tracking.enabled", "true")
                    .option("data-evolution.enabled", "true")
                    .build()
                    .unwrap();
                let file_io = FileIOBuilder::new("memory").build().unwrap();
                let target = Arc::new(Table::new(
                    file_io.clone(),
                    Identifier::new("default", "metadata_data_target"),
                    "memory:/metadata-data-target".into(),
                    TableSchema::new(0, &schema),
                    None,
                ));
                let source = Arc::new(Table::new(
                    file_io,
                    Identifier::new("default", "metadata_data_source"),
                    "memory:/metadata-data-source".into(),
                    TableSchema::new(0, &schema),
                    None,
                ));
                let (first, second) = py.detach(|| {
                    runtime().block_on(async {
                        seed(&source, vec![9], vec![91]).await;
                        seed(&source, vec![8], vec![82]).await;
                        let mut identities = HashMap::new();
                        for batch in read(&source, &[metadata, "value"]).await {
                            let keys = batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap();
                            let values = batch
                                .column(1)
                                .as_any()
                                .downcast_ref::<Int32Array>()
                                .unwrap();
                            assert_eq!(keys.null_count(), 0);
                            for row in 0..batch.num_rows() {
                                identities.insert(values.value(row), keys.value(row));
                            }
                        }
                        let first = identities[&91];
                        let second = identities[&82];
                        assert_ne!(first, second);
                        seed(&target, vec![first, first + 100], vec![10, 20]).await;
                        (first, second)
                    })
                });
                let source = Py::new(py, crate::table::PyTable::new(source)).unwrap();
                let context = UpdateContext::new(&WriteContext::new(target.clone()), None).unwrap();
                let locals = merge_locals(py);
                locals.set_item("metadata", metadata).unwrap();
                locals.set_item("first", first).unwrap();
                locals.set_item("second", second).unwrap();
                py.run(
                    c_str!(
                        r#"
matched = [WhenMatched.update({'value': MergeAssignment.source_column('value')},
                              condition='"s.' + metadata + '" = ' + str(first))]
not_matched = [WhenNotMatched({'id': MergeAssignment.source_column(metadata),
                              'value': MergeAssignment.source_column('value')},
                             condition='"s.' + metadata + '" = ' + str(second))]
"#
                    ),
                    Some(&locals),
                    Some(&locals),
                )
                .unwrap();
                let messages = context
                    .merge_into(
                        py,
                        Some(source.bind(py).as_any()),
                        vec![("id".into(), metadata.into())],
                        crate::merge_into::clauses(&locals.get_item("matched").unwrap().unwrap())
                            .unwrap(),
                        crate::merge_into::clauses(
                            &locals.get_item("not_matched").unwrap().unwrap(),
                        )
                        .unwrap(),
                    )
                    .unwrap();
                assert!(messages
                    .iter()
                    .any(|message| message.inner.check_from_snapshot == Some(1)));
                assert!(messages.iter().any(|message| {
                    message.inner.check_from_snapshot.is_none()
                        && message
                            .inner
                            .new_files
                            .iter()
                            .all(|file| file.first_row_id.is_none())
                }));
                let rows = py.detach(|| {
                    runtime().block_on(async {
                        target
                            .new_write_builder()
                            .new_commit()
                            .commit(messages.into_iter().map(|message| message.inner).collect())
                            .await
                            .unwrap();
                        let mut rows = Vec::new();
                        for batch in read(&target, &["id", "value", "_ROW_ID"]).await {
                            let ids = batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap();
                            let values = batch
                                .column(1)
                                .as_any()
                                .downcast_ref::<Int32Array>()
                                .unwrap();
                            let row_ids = batch
                                .column(2)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap();
                            for row in 0..batch.num_rows() {
                                rows.push((ids.value(row), values.value(row), row_ids.value(row)));
                            }
                        }
                        rows.sort_by_key(|row| row.2);
                        rows
                    })
                });
                assert_eq!(
                    rows,
                    [(first, 91, 0), (first + 100, 20, 1), (second, 82, 2)]
                );
            }
        });
    }

    #[test]
    fn update_inputs_preserve_source_nulls_until_core_selects_payloads() {
        use arrow::array::{Array, Int32Array};

        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
schema = pa.schema([
    pa.field('id', pa.int32(), nullable=False),
    pa.field('value', pa.int32(), nullable=False),
    pa.field('unused', pa.int32(), nullable=False, metadata={'role': 'unselected'}),
], metadata={'origin': 'update'})
source = pa.Table.from_pylist([
    {'id': 0, 'value': 0, 'unused': 0},
    {'id': 1, 'value': None, 'unused': None},
    {'id': 1, 'value': 42, 'unused': None},
], schema=schema).slice(1, 2)
source.validate(full=True)
batches = source.to_batches()
"#
                ),
                None,
                Some(&locals),
            )
            .unwrap();
            let table = locals.get_item("source").unwrap().unwrap();
            let batches = locals.get_item("batches").unwrap().unwrap();
            let mut imported_batches = Vec::new();
            add_arrow_batches(batches.try_iter().unwrap(), |batch| {
                imported_batches.push(batch);
                Ok(())
            })
            .unwrap();
            for imported in [arrow_table_batches(&table).unwrap(), imported_batches] {
                assert_eq!(imported.len(), 1);
                let batch = &imported[0];
                assert_eq!(batch.num_rows(), 2);
                assert!(!batch.schema().field(0).is_nullable());
                assert!(batch.schema().field(1).is_nullable());
                assert!(batch.schema().field(2).is_nullable());
                assert_eq!(batch.schema().metadata().get("origin").unwrap(), "update");
                assert_eq!(
                    batch.schema().field(2).metadata().get("role").unwrap(),
                    "unselected"
                );
                let values = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                assert!(values.is_null(0));
                assert_eq!(values.value(1), 42);
                assert_eq!(batch.column(2).null_count(), 2);
            }
            let original =
                ArrowSchema::from_pyarrow_bound(&table.getattr("schema").unwrap()).unwrap();
            assert!(original.fields().iter().all(|field| !field.is_nullable()));
        });
    }

    #[test]
    fn upsert_binding_validates_only_surviving_target_values() {
        Python::attach(|py| {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::with_nullable(false)))
                .column("value", DataType::Int(IntType::with_nullable(false)))
                .column("keep", DataType::Int(IntType::with_nullable(false)))
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "upsert_source_nullability"),
                "memory:/upsert-source-nullability".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let context = UpdateContext::new(&WriteContext::new(table), None).unwrap();
            let locals = PyDict::new(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
schema = pa.schema([pa.field(name, pa.int32(), nullable=False)
                    for name in ('id', 'value', 'keep')])
source = pa.Table.from_pylist([
    {'id': 1, 'value': None, 'keep': None},
    {'id': 1, 'value': 42, 'keep': 100},
], schema=schema)
invalid = source.slice(0, 1)
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let source = locals.get_item("source").unwrap().unwrap();
            let messages = context
                .upsert_by_key(py, &source, vec!["id".into()])
                .unwrap();
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].inner.new_files.len(), 1);
            assert_eq!(messages[0].inner.new_files[0].row_count, 1);
            let invalid = locals.get_item("invalid").unwrap().unwrap();
            let error = context
                .upsert_by_key(py, &invalid, vec!["id".into()])
                .err()
                .expect("a surviving NULL must still fail the declared target schema")
                .to_string();
            assert!(error.contains("null"), "{error}");
        });
    }

    #[test]
    fn merge_binding_preserves_one_schema_across_source_chunks() {
        use arrow::array::Int32Array;

        Python::attach(|py| {
            for reverse in [false, true] {
                let schema = Schema::builder()
                    .column("id", DataType::Int(IntType::with_nullable(false)))
                    .column("value", DataType::Int(IntType::with_nullable(false)))
                    .column("keep", DataType::Int(IntType::with_nullable(false)))
                    .option("row-tracking.enabled", "true")
                    .option("data-evolution.enabled", "true")
                    .build()
                    .unwrap();
                let table = Arc::new(Table::new(
                    FileIOBuilder::new("memory").build().unwrap(),
                    Identifier::new("default", "merge_chunk_nullability"),
                    "memory:/merge-chunk-nullability".into(),
                    TableSchema::new(0, &schema),
                    None,
                ));
                let seed = RecordBatch::try_new(
                    paimon::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
                    vec![
                        Arc::new(Int32Array::from(vec![1])),
                        Arc::new(Int32Array::from(vec![10])),
                        Arc::new(Int32Array::from(vec![100])),
                    ],
                )
                .unwrap();
                py.detach(|| {
                    runtime().block_on(async {
                        let builder = table.new_write_builder();
                        let mut writer = builder.new_write().unwrap();
                        writer.write_arrow_batch(&seed).await.unwrap();
                        builder
                            .new_commit()
                            .commit(writer.prepare_commit().await.unwrap())
                            .await
                            .unwrap();
                        writer.close().await;
                    })
                });
                let context = UpdateContext::new(&WriteContext::new(table), None).unwrap();
                let locals = merge_locals(py);
                locals.set_item("reverse", reverse).unwrap();
                py.run(
                    c_str!(
                        r#"
import pyarrow as pa
schema = pa.schema([
    pa.field('id', pa.int32(), nullable=False),
    pa.field('value', pa.int32(), nullable=False),
    pa.field('keep', pa.int32(), nullable=False, metadata={'role': 'unselected'}),
], metadata={'origin': 'chunked-merge'})
def chunk(row):
    return pa.RecordBatch.from_pylist([
        {'id': 0, 'value': 0, 'keep': 0}, row], schema=schema).slice(1)
chunks = [chunk({'id': 1, 'value': 42, 'keep': 100}),
          chunk({'id': 2, 'value': None, 'keep': None}),
          chunk({'id': None, 'value': 30, 'keep': 100})]
source = pa.Table.from_batches(chunks[::-1] if reverse else chunks)
encoded = pa.chunked_array([pa.DictionaryArray.from_arrays(
    pa.array([0], type=pa.int8()), pa.array([None], type=pa.int32())) for _ in chunks])
source = source.append_column(pa.field('encoded_unused', encoded.type, nullable=False), encoded)
assert source.column('encoded_unused').null_count == 0
assert source.column('encoded_unused').to_pylist() == [None, None, None]
matched = [WhenMatched.update({'value': MergeAssignment.source_column('value')})]
not_matched = []
"#
                    ),
                    Some(&locals),
                    Some(&locals),
                )
                .unwrap();
                let source = locals.get_item("source").unwrap().unwrap();
                let matched = locals.get_item("matched").unwrap().unwrap();
                let not_matched = locals.get_item("not_matched").unwrap().unwrap();
                let messages = context
                    .merge_into(
                        py,
                        Some(&source),
                        vec![("id".into(), "id".into())],
                        crate::merge_into::clauses(&matched).unwrap(),
                        crate::merge_into::clauses(&not_matched).unwrap(),
                    )
                    .unwrap();
                assert_eq!(messages.len(), 1);
                assert_eq!(messages[0].inner.new_files.len(), 1);
                let imported = arrow_table_batches(&source).unwrap();
                assert_eq!(imported.len(), 3);
                for batch in &imported {
                    assert_eq!(batch.schema(), imported[0].schema());
                    assert!(batch.schema().fields()[..3]
                        .iter()
                        .all(|field| field.is_nullable()));
                    assert!(!batch.schema().field(3).is_nullable());
                    assert_eq!(
                        batch.schema().metadata().get("origin").unwrap(),
                        "chunked-merge"
                    );
                    assert_eq!(
                        batch.schema().field(2).metadata().get("role").unwrap(),
                        "unselected"
                    );
                }
                let original =
                    ArrowSchema::from_pyarrow_bound(&source.getattr("schema").unwrap()).unwrap();
                assert!(original.fields().iter().all(|field| !field.is_nullable()));
            }
        });
    }

    #[test]
    fn ignored_delete_null_payload_reaches_core_nullability_checks() {
        Python::attach(|py| {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("op", DataType::VarChar(VarCharType::string_type()))
                .column("payload", DataType::Int(IntType::with_nullable(false)))
                .primary_key(["id"])
                .option("bucket", "1")
                .option("rowkind.field", "op")
                .option("ignore-delete", "true")
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "nullable_transport"),
                "memory:/nullable-transport".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let locals = PyDict::new(py);
            for large_string in [false, true] {
                locals.set_item("large_string", large_string).unwrap();
                for (kind, id, payload, error_column) in [
                    ("-D", Some(1), None, None),
                    ("-U", Some(1), None, Some("payload")),
                    ("+I", Some(1), None, Some("payload")),
                    ("-D", None, Some(42), Some("id")),
                ] {
                    locals.set_item("kind", kind).unwrap();
                    locals.set_item("row_id", id).unwrap();
                    locals.set_item("payload", payload).unwrap();
                    py.run(
                        c_str!(
                            r#"
import pyarrow as pa
schema = pa.schema([
    pa.field('id', pa.int32(), nullable=False),
    pa.field('op', pa.large_string() if large_string else pa.string()),
    pa.field('payload', pa.int32(), nullable=False),
])
batch = pa.RecordBatch.from_pylist([
    {'id': row_id, 'op': kind, 'payload': payload},
], schema=schema)
"#
                        ),
                        None,
                        Some(&locals),
                    )
                    .unwrap();
                    let batch = locals.get_item("batch").unwrap().unwrap();
                    let mut state = WriteContext::new(table.clone()).new_write(false).unwrap();
                    let result = state.write_arrow(py, &batch, None);
                    if let Some(column) = error_column {
                        let error = result.unwrap_err().to_string();
                        assert!(
                            error.contains(&format!(
                                "Cannot write null to non-null column({column})"
                            )),
                            "{error}"
                        );
                    } else {
                        result.unwrap();
                    }
                    assert!(state.prepare_commit(py, i64::MAX).unwrap().is_empty());
                }
            }
        });
    }
}

/// A staged Format Table file. Its pickle retains the writer's table and commit user.
#[pyclass(name = "TwoPhaseCommitMessage", module = "pypaimon_rust", extends = PyCommitMessage)]
pub struct PyTwoPhaseCommitMessage;

type FormatMessagePickle = (Py<PyAny>, (Py<PyBytes>, String, String));

#[pymethods]
impl PyTwoPhaseCommitMessage {
    /// Final path after the commit publishes this file.
    fn target_path(slf: PyRef<'_, Self>) -> PyResult<String> {
        paimon::table::internal::format_target_path(&slf.as_super().inner)
            .map(str::to_owned)
            .ok_or_else(|| PyRuntimeError::new_err("Missing staged Format Table file"))
    }

    /// Return the row count and size in bytes of the staged file.
    fn file_stats(slf: PyRef<'_, Self>) -> PyResult<(i64, i64)> {
        paimon::table::internal::format_file_stats(&slf.as_super().inner)
            .ok_or_else(|| PyRuntimeError::new_err("Missing staged Format Table file"))
    }

    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<FormatMessagePickle> {
        let message = slf.as_super().borrow();
        let origin = message
            .origin
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("Missing Format Table writer origin"))?;
        let state =
            paimon::table::internal::format_message_state(&message.inner).map_err(to_py_err)?;
        Ok((
            slf.get_type().getattr("_restore")?.unbind(),
            (
                PyBytes::new(slf.py(), &state).unbind(),
                origin.table_location.clone(),
                origin
                    .staging_user
                    .clone()
                    .ok_or_else(|| PyRuntimeError::new_err("Missing Format Table staging user"))?,
            ),
        ))
    }

    #[classmethod]
    fn _restore(
        cls: &Bound<'_, PyType>,
        state: &[u8],
        table_location: String,
        commit_user: String,
    ) -> PyResult<Py<Self>> {
        let inner = paimon::table::internal::format_message_from_state(state, &table_location)
            .map_err(to_py_err)?;
        let message = PyCommitMessage {
            inner,
            origin: Some(MessageOrigin::format(table_location, commit_user)),
        };
        Py::new(cls.py(), (Self, message))
    }
}

// Each increment keeps its parent alive. Only the requested file list is copied.
#[pyclass(name = "DataIncrement", module = "pypaimon_rust", frozen)]
pub struct PyDataIncrement(Py<PyCommitMessage>);

impl PyDataIncrement {
    fn empty(message: &CommitMessage) -> bool {
        message.new_files.is_empty()
            && message.deleted_files.is_empty()
            && message.new_changelog_files.is_empty()
            && message.new_index_files.is_empty()
            && message.deleted_index_files.is_empty()
    }
}

#[pymethods]
impl PyDataIncrement {
    fn new_files(&self, py: Python<'_>) -> Vec<PyDataFileMeta> {
        let message = self.0.borrow(py);
        message.files(&message.inner.new_files)
    }

    fn deleted_files(&self, py: Python<'_>) -> Vec<PyDataFileMeta> {
        let message = self.0.borrow(py);
        message.files(&message.inner.deleted_files)
    }

    fn changelog_files(&self, py: Python<'_>) -> Vec<PyDataFileMeta> {
        let message = self.0.borrow(py);
        message.files(&message.inner.new_changelog_files)
    }

    fn new_index_files(&self, py: Python<'_>) -> Vec<PyIndexFileMeta> {
        index_files(&self.0.borrow(py).inner.new_index_files)
    }

    fn deleted_index_files(&self, py: Python<'_>) -> Vec<PyIndexFileMeta> {
        index_files(&self.0.borrow(py).inner.deleted_index_files)
    }

    fn is_empty(&self, py: Python<'_>) -> bool {
        Self::empty(&self.0.borrow(py).inner)
    }
}

#[pyclass(name = "CompactIncrement", module = "pypaimon_rust", frozen)]
pub struct PyCompactIncrement(Py<PyCommitMessage>);

impl PyCompactIncrement {
    fn empty(message: &CommitMessage) -> bool {
        message.compact_before.is_empty()
            && message.compact_after.is_empty()
            && message.compact_changelog_files.is_empty()
            && message.compact_new_index_files.is_empty()
            && message.compact_deleted_index_files.is_empty()
    }
}

#[pymethods]
impl PyCompactIncrement {
    fn compact_before(&self, py: Python<'_>) -> Vec<PyDataFileMeta> {
        let message = self.0.borrow(py);
        message.files(&message.inner.compact_before)
    }

    fn compact_after(&self, py: Python<'_>) -> Vec<PyDataFileMeta> {
        let message = self.0.borrow(py);
        message.files(&message.inner.compact_after)
    }

    fn changelog_files(&self, py: Python<'_>) -> Vec<PyDataFileMeta> {
        let message = self.0.borrow(py);
        message.files(&message.inner.compact_changelog_files)
    }

    fn new_index_files(&self, py: Python<'_>) -> Vec<PyIndexFileMeta> {
        index_files(&self.0.borrow(py).inner.compact_new_index_files)
    }

    fn deleted_index_files(&self, py: Python<'_>) -> Vec<PyIndexFileMeta> {
        index_files(&self.0.borrow(py).inner.compact_deleted_index_files)
    }

    fn is_empty(&self, py: Python<'_>) -> bool {
        Self::empty(&self.0.borrow(py).inner)
    }
}

/// Connector statistics without copying a file's keys, statistics or indexes.
#[pyclass(name = "WrittenFile", module = "pypaimon_rust", frozen, get_all)]
pub struct PyWrittenFile {
    file_name: String,
    row_count: i64,
    file_size: i64,
}

type MessagePickle = (Py<PyAny>, (Py<PyBytes>, Py<PyBytes>, bool));

#[pymethods]
impl PyCommitMessage {
    // The Java body does not include the writer's partition rules, key types
    // or overwrite mode. Preserve them separately for Python worker transport.
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<MessagePickle> {
        let message = slf.borrow();
        let origin = serde_json::to_vec(&message.origin)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok((
            slf.get_type().getattr("_restore")?.unbind(),
            (
                message.serialize(slf.py())?.unbind(),
                PyBytes::new(slf.py(), &origin).unbind(),
                message.inner.is_fixed_bucket_overwrite(),
            ),
        ))
    }

    #[staticmethod]
    fn _restore(body: &[u8], origin: &[u8], overwrite: bool) -> PyResult<Self> {
        let mut inner = CommitMessage::deserialize(COMMIT_MESSAGE_SERIALIZER_VERSION, body)
            .map_err(to_py_err)?;
        if overwrite {
            inner.mark_fixed_bucket_overwrite();
        }
        let origin =
            serde_json::from_slice(origin).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(Self { inner, origin })
    }

    fn partition_fields<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(pythonize::pythonize(py, self.paths()?.partition_fields())?)
    }

    fn bucket_path(&self) -> PyResult<String> {
        self.paths()?
            .resolve(&self.inner.partition, self.inner.bucket)
            .map_err(to_py_err)
    }

    fn partition<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.partition)
    }

    fn bucket(&self) -> i32 {
        self.inner.bucket
    }

    fn total_buckets(&self) -> Option<i32> {
        self.inner.total_buckets
    }

    fn check_from_snapshot(&self) -> Option<i64> {
        self.inner.check_from_snapshot
    }

    fn written_files(&self) -> Vec<PyWrittenFile> {
        if let Some(path) = paimon::table::internal::format_target_path(&self.inner) {
            let (row_count, file_size) = paimon::table::internal::format_file_stats(&self.inner)
                .expect("the staged file holds both path and stats");
            return vec![PyWrittenFile {
                file_name: path.rsplit('/').next().unwrap_or(path).to_owned(),
                row_count,
                file_size,
            }];
        }
        self.inner
            .new_files
            .iter()
            .map(|file| PyWrittenFile {
                file_name: file.file_name.clone(),
                row_count: file.row_count,
                file_size: file.file_size,
            })
            .collect()
    }

    fn new_files_row_count(&self) -> i128 {
        paimon::table::internal::format_file_stats(&self.inner).map_or_else(
            || self.inner.new_files_row_count(),
            |(rows, _)| i128::from(rows),
        )
    }

    fn added_index_count(&self) -> usize {
        self.inner.new_index_files.len()
    }

    fn deleted_index_count(&self) -> usize {
        self.inner.deleted_index_files.len()
    }

    fn new_files_increment(slf: &Bound<'_, Self>) -> PyDataIncrement {
        PyDataIncrement(slf.clone().unbind())
    }

    fn compact_increment(slf: &Bound<'_, Self>) -> PyCompactIncrement {
        PyCompactIncrement(slf.clone().unbind())
    }

    fn is_empty(&self) -> bool {
        paimon::table::internal::format_target_path(&self.inner).is_none()
            && PyDataIncrement::empty(&self.inner)
            && PyCompactIncrement::empty(&self.inner)
    }

    /// Keep the original wrappers and their origins. Mixed inputs require the
    /// caller's Python message conversion before they can use this path.
    #[staticmethod]
    fn non_empty(messages: &Bound<'_, PyAny>) -> PyResult<Option<Vec<Py<Self>>>> {
        let mut retained = Vec::new();
        for item in messages.try_iter()? {
            let Ok(message) = item?.cast_into::<Self>() else {
                return Ok(None);
            };
            if !message.borrow().is_empty() {
                retained.push(message.unbind());
            }
        }
        Ok(Some(retained))
    }

    /// Filter opaque worker messages in one call, retaining the original
    /// Python wrappers and their table identity on the coordinator.
    #[staticmethod]
    fn _non_empty_mask(messages: Vec<PyRef<'_, Self>>) -> Vec<bool> {
        messages.iter().map(|message| !message.is_empty()).collect()
    }

    /// Export the Java `CommitMessageSerializer` v14 body (no version header).
    fn serialize<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let bytes = self.inner.serialize().map_err(to_py_err)?;
        Ok(PyBytes::new(py, &bytes))
    }

    /// Decode a Java body independently of a table or write builder.
    #[staticmethod]
    #[pyo3(signature = (data, *, version=COMMIT_MESSAGE_SERIALIZER_VERSION))]
    fn deserialize(data: &Bound<'_, PyBytes>, version: i32) -> PyResult<Self> {
        CommitMessage::deserialize(version, data.as_bytes())
            .map(Self::new)
            .map_err(to_py_err)
    }
}
