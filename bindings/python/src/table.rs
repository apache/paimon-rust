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
use std::sync::Arc;

use paimon::catalog::{Identifier, RESTToken, DEFAULT_MAIN_BRANCH};
use paimon::io::FileIO;
use paimon::spec::{BlobDescriptor, TableSchema, TableType};
use paimon::Options;
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use crate::blob::PyBlobInputStream;
use crate::blob_batch::{into_bytes, PyBlobBatchReader};
use crate::catalog::{execute, resolved_table_identifier};
use crate::catalog_version::PyInstant;
use crate::context::complete_storage_options;
use crate::error::to_py_err;
use crate::partition::PyPartitionStat;
use crate::read::PyReadBuilder;
use crate::schema::PyTableSchema;
use crate::snapshot::PySnapshot;
use crate::tag::PyTag;
use crate::write::{PyBatchWriteBuilder, PyPostponeFixedBucketWriteBuilder, PyStreamWriteBuilder};

type IndexEntry = (
    i32,
    Py<pyo3::types::PyBytes>,
    i32,
    crate::search_plan::PyIndexFileMeta,
);

#[pyclass(name = "Table", module = "pypaimon_rust")]
pub struct PyTable {
    pub(crate) inner: Arc<paimon::table::Table>,
}

impl PyTable {
    pub fn new(inner: Arc<paimon::table::Table>) -> Self {
        Self { inner }
    }

    fn path_file_io(location: &str, options: Option<&Bound<'_, PyDict>>) -> PyResult<FileIO> {
        let properties = complete_storage_options(
            options
                .map(crate::read::extract_options)
                .transpose()?
                .unwrap_or_default(),
        );
        FileIO::from_path(location)
            .and_then(|builder| builder.with_props(properties).build())
            .map_err(to_py_err)
    }

    fn resolved_file_io_path<'a>(schema: &'a TableSchema, location: &'a str) -> &'a str {
        if matches!(
            schema.core_options().table_type(),
            Ok(TableType::ObjectTable)
        ) {
            return schema
                .options()
                .get("path")
                .map(String::as_str)
                .filter(|path| !path.trim().is_empty())
                .unwrap_or(location);
        }
        location
    }

    fn schema_manager(&self, branch: Option<&str>) -> PyResult<paimon::table::SchemaManager> {
        paimon::table::internal::schema_manager_for_branch(&self.inner, branch).map_err(to_py_err)
    }

    fn snapshot_manager(&self, branch: Option<&str>) -> PyResult<paimon::table::SnapshotManager> {
        paimon::table::internal::snapshot_manager_for_branch(&self.inner, branch).map_err(to_py_err)
    }

    async fn tag_snapshot(
        &self,
        snapshot_id: Option<i64>,
        snapshot: Option<&PySnapshot>,
    ) -> paimon::Result<paimon::spec::Snapshot> {
        match (snapshot_id, snapshot) {
            (Some(_), Some(_)) => Err(paimon::Error::DataInvalid {
                message: "Specify only one of snapshot and snapshot_id".into(),
                source: None,
            }),
            (_, Some(snapshot)) => Ok(snapshot.inner.clone()),
            (_, None) => {
                paimon::table::internal::resolve_tag_snapshot(&self.inner, snapshot_id).await
            }
        }
    }
}

pub(crate) fn copy_error(err: paimon::Error) -> PyErr {
    match err {
        paimon::Error::DataInvalid { message, .. } => PyValueError::new_err(message),
        other => to_py_err(other),
    }
}

#[pymethods]
impl PyTable {
    /// Load the latest persisted schema and retain its FileIO for subsequent reads and writes.
    #[staticmethod]
    #[pyo3(signature = (location, *, options=None))]
    fn from_path(
        py: Python<'_>,
        location: String,
        options: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        // Decode a Python file URI once at the table root. FileIO must keep
        // literal percent escapes in local paths and partition directories.
        let location = if location.starts_with("file:/") && location.contains('%') {
            url::Url::parse(&location)
                .ok()
                .and_then(|url| url.to_file_path().ok())
                .and_then(|path| path.into_os_string().into_string().ok())
                .ok_or_else(|| PyValueError::new_err(format!("Invalid file URI: {location}")))?
        } else {
            location
        };
        let file_io = Self::path_file_io(&location, options)?;
        let schemas = paimon::table::SchemaManager::new(file_io.clone(), location.clone());
        let schema = execute(py, schemas.latest())?
            .ok_or_else(|| PyValueError::new_err(format!("No schema found at path: {location}")))?;
        let io_path = Self::resolved_file_io_path(&schema, &location);
        let file_io = if io_path != location {
            Self::path_file_io(io_path, options)?
        } else {
            file_io
        };
        let table = paimon::table::Table::from_resolved_schema(
            file_io,
            Identifier::from_path(&location),
            location,
            Arc::unwrap_or_clone(schema),
            DEFAULT_MAIN_BRANCH,
        )
        .map_err(to_py_err)?;
        Ok(Self::new(Arc::new(table)))
    }

    /// Construct a filesystem table from a Java-format TableSchema JSON document.
    ///
    /// Preserves the caller's resolved schema and complete table options without
    /// loading catalog metadata or resolving a different schema for time travel.
    /// `options` configures FileIO, not table reads. `branch` selects the metadata
    /// namespace. REST authorization and credential refresh require a catalog.
    #[staticmethod]
    #[pyo3(signature = (location, schema_json, *, database=None, table=None, branch=None, options=None))]
    fn from_resolved_schema(
        location: String,
        schema_json: &str,
        database: Option<&str>,
        table: Option<&str>,
        branch: Option<&str>,
        options: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        let (identifier, branch) = match (database, table) {
            (None, None) => (
                Identifier::from_path(&location),
                branch.unwrap_or(DEFAULT_MAIN_BRANCH).to_owned(),
            ),
            _ => resolved_table_identifier(
                &Identifier::new(database.unwrap_or("default"), table.unwrap_or("table")),
                branch,
            )?,
        };
        let schema: TableSchema = serde_json::from_str(schema_json)
            .map_err(|err| PyValueError::new_err(format!("Invalid table schema JSON: {err}")))?;
        let io_path = Self::resolved_file_io_path(&schema, &location);
        let file_io = Self::path_file_io(io_path, options)?;
        let table = paimon::table::Table::from_resolved_schema(
            file_io, identifier, location, schema, branch,
        )
        .map_err(to_py_err)?;
        Ok(Self::new(Arc::new(table)))
    }

    /// Reuse the matching REST table response and merged catalog options.
    /// Skips config/get-table requests, preserving REST snapshots and token refresh.
    #[staticmethod]
    #[pyo3(signature = (response_json, *, database, table, rest_options, initial_data_token=None))]
    fn from_rest_response(
        py: Python<'_>,
        response_json: &str,
        database: &str,
        table: &str,
        rest_options: HashMap<String, String>,
        initial_data_token: Option<(HashMap<String, String>, i64)>,
    ) -> PyResult<Self> {
        let response: paimon::api::GetTableResponse =
            serde_json::from_str(response_json).map_err(|err| {
                PyValueError::new_err(format!("Invalid REST table response JSON: {err}"))
            })?;
        let identifier = Identifier::new(database, table);
        let rest_options = complete_storage_options(rest_options);
        let initial_token =
            initial_data_token.map(|(token, expires_at)| RESTToken::new(token, expires_at));
        let table = py
            .detach(|| {
                runtime().block_on(paimon::table::Table::from_rest_response_with_token(
                    identifier,
                    response,
                    Options::from_map(rest_options),
                    initial_token,
                ))
            })
            .map_err(to_py_err)?;
        Ok(Self::new(Arc::new(table)))
    }

    /// Reuse an already obtained table token during REST table construction.
    /// Rust keeps its normal refresh path when the token expires.
    #[staticmethod]
    #[pyo3(signature = (response_json, *, database, table, rest_options, data_token, expires_at_millis))]
    fn from_rest_response_with_token(
        py: Python<'_>,
        response_json: &str,
        database: &str,
        table: &str,
        rest_options: HashMap<String, String>,
        data_token: HashMap<String, String>,
        expires_at_millis: i64,
    ) -> PyResult<Self> {
        Self::from_rest_response(
            py,
            response_json,
            database,
            table,
            rest_options,
            Some((data_token, expires_at_millis)),
        )
    }

    /// Replace the complete schema while retaining FileIO, REST credentials and branch.
    /// Check historical schemas against catalog metadata before retaining query authorization.
    #[pyo3(signature = (schema_json, *, branch=None))]
    fn copy_with_resolved_schema(
        &self,
        py: Python<'_>,
        schema_json: &str,
        branch: Option<&str>,
    ) -> PyResult<Self> {
        let schema: TableSchema = serde_json::from_str(schema_json)
            .map_err(|err| PyValueError::new_err(format!("Invalid table schema JSON: {err}")))?;
        let table = py
            .detach(|| {
                runtime().block_on(paimon::table::internal::copy_with_resolved_schema(
                    &self.inner,
                    schema,
                    branch.unwrap_or(self.inner.branch()),
                ))
            })
            .map_err(to_py_err)?;
        Ok(Self::new(Arc::new(table)))
    }

    /// Java Table.copy: apply dynamic options and resolve the selected schema.
    fn copy(&self, py: Python<'_>, options: HashMap<String, Option<String>>) -> PyResult<Self> {
        let table = py
            .detach(|| {
                runtime().block_on(paimon::table::internal::copy_with_dynamic_options(
                    &self.inner,
                    options,
                ))
            })
            .map_err(copy_error)?;
        Ok(Self::new(Arc::new(table)))
    }

    /// The declared type, defaulting to TableType.TABLE for a file-store table.
    fn table_type<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let kind = self
            .inner
            .schema()
            .core_options()
            .table_type()
            .map_err(to_py_err)?;
        py.import("pypaimon_rust")?
            .getattr("TableType")?
            .call1((kind.as_str(),))
    }

    fn identifier(&self) -> String {
        self.inner.identifier().full_name()
    }

    /// Unambiguous physical database and object names, including embedded dots.
    fn identifier_parts(&self) -> (&str, &str) {
        let id = self.inner.identifier();
        (id.database(), id.object())
    }

    /// Branch whose schema, snapshots, and tags this table reads.
    fn branch(&self) -> &str {
        self.inner.branch()
    }

    /// Open a seekable stream over a serialized BLOB range using this table's FileIO.
    fn open_blob(&self, descriptor: &[u8]) -> PyResult<PyBlobInputStream> {
        PyBlobInputStream::new(
            self.inner.file_io().clone(),
            BlobDescriptor::deserialize_payload(descriptor).map_err(to_py_err)?,
        )
    }

    /// Fetch BLOB payloads in descriptor order, preserving duplicates.
    #[pyo3(signature = (descriptors, *, parallelism=None))]
    fn read_blobs<'py>(
        &self,
        py: Python<'py>,
        descriptors: Vec<Bound<'py, pyo3::types::PyBytes>>,
        parallelism: Option<usize>,
    ) -> PyResult<Vec<Bound<'py, pyo3::types::PyBytes>>> {
        let mut reader = paimon::table::BlobReader::from_file_io(self.inner.file_io().clone());
        if let Some(parallelism) = parallelism {
            reader = reader.with_parallelism(parallelism).map_err(to_py_err)?;
        }
        let inputs: Vec<_> = descriptors.iter().map(|d| d.as_bytes().to_vec()).collect();
        let bodies = py
            .detach(|| runtime().block_on(reader.read_blobs(&inputs)))
            .map_err(to_py_err)?;
        Ok(into_bytes(py, bodies))
    }

    /// Yield (indices, payloads) as reads complete. Indices refer to the input descriptors.
    #[pyo3(signature = (descriptors, *, max_buffered_bytes=None, parallelism=None))]
    fn stream_blobs(
        &self,
        py: Python<'_>,
        descriptors: Vec<Bound<'_, pyo3::types::PyBytes>>,
        max_buffered_bytes: Option<u64>,
        parallelism: Option<usize>,
    ) -> PyResult<PyBlobBatchReader> {
        let inputs: Vec<_> = descriptors.iter().map(|d| d.as_bytes()).collect();
        let io = self.inner.file_io().clone();
        py.detach(|| PyBlobBatchReader::new(io, inputs, max_buffered_bytes, parallelism))
    }

    fn location(&self) -> String {
        self.inner.location().to_string()
    }

    /// Java Table.uuid(), including the filesystem fallback for unregistered tables.
    fn uuid(&self, py: Python<'_>) -> PyResult<String> {
        execute(py, self.inner.uuid())
    }

    /// Full Java TableSchema, including version, schema ID, field IDs and time.
    fn schema_json(&self) -> PyResult<String> {
        serde_json::to_string(self.inner.schema())
            .map_err(|err| PyValueError::new_err(err.to_string()))
    }

    fn schema(&self) -> PyTableSchema {
        PyTableSchema::new(self.inner.schema().clone())
    }

    /// Refresh this branch's schema, retaining the current options and FileIO.
    fn copy_with_latest_schema(&self, py: Python<'_>) -> PyResult<Self> {
        let table = execute(py, self.inner.copy_with_latest_schema())?;
        Ok(Self::new(Arc::new(table)))
    }

    /// Get a version through the table's schema cache.
    #[pyo3(signature = (schema_id, *, branch=None))]
    fn get_schema(
        &self,
        py: Python<'_>,
        schema_id: i64,
        branch: Option<&str>,
    ) -> PyResult<Option<PyTableSchema>> {
        let manager = self.schema_manager(branch)?;
        Ok(execute(py, manager.schema_if_exists(schema_id))?
            .map(|schema| PyTableSchema::new((*schema).clone())))
    }

    #[pyo3(signature = (*, branch=None))]
    fn latest_schema(
        &self,
        py: Python<'_>,
        branch: Option<&str>,
    ) -> PyResult<Option<PyTableSchema>> {
        let manager = self.schema_manager(branch)?;
        Ok(execute(py, manager.latest())?.map(|schema| PyTableSchema::new((*schema).clone())))
    }

    #[pyo3(signature = (*, branch=None))]
    fn list_schema_ids(&self, py: Python<'_>, branch: Option<&str>) -> PyResult<Vec<i64>> {
        let manager = self.schema_manager(branch)?;
        execute(py, manager.list_all_ids())
    }

    /// Enumerate the persisted schemas in ascending version order.
    #[pyo3(signature = (*, branch=None))]
    fn list_schemas(&self, py: Python<'_>, branch: Option<&str>) -> PyResult<Vec<PyTableSchema>> {
        let manager = self.schema_manager(branch)?;
        Ok(execute(py, manager.list_all())?
            .into_iter()
            .map(|schema| PyTableSchema::new(Arc::unwrap_or_clone(schema)))
            .collect())
    }

    /// Create a [`PyReadBuilder`]. With `options`, resolves scan options (incl.
    /// time travel) before building, so filters validate against the resolved
    /// schema. Empty/absent options are a zero-cost latest read.
    #[pyo3(signature = (options=None))]
    fn new_read_builder(
        &self,
        py: Python<'_>,
        options: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<PyReadBuilder> {
        match options {
            Some(dict) if !dict.is_empty() => {
                let opts = crate::read::extract_options(dict)?;
                let table = Arc::clone(&self.inner);
                py.detach(|| PyReadBuilder::from_options(table, opts))
            }
            _ => Ok(PyReadBuilder::new(Arc::clone(&self.inner))),
        }
    }

    #[pyo3(signature = (name, size=None))]
    fn read_manifest_list(
        &self,
        py: Python<'_>,
        name: &str,
        size: Option<i64>,
    ) -> PyResult<Vec<crate::manifest::PyManifestFile>> {
        Ok(execute(
            py,
            paimon::table::internal::read_manifest_list(&self.inner, name, size),
        )?
        .into_iter()
        .map(crate::manifest::PyManifestFile)
        .collect())
    }

    fn read_manifest(
        &self,
        py: Python<'_>,
        name: &str,
    ) -> PyResult<Vec<crate::commit_callback::PyManifestEntry>> {
        Ok(execute(
            py,
            paimon::table::internal::read_manifest(&self.inner, name, None),
        )?
        .into_iter()
        .map(Into::into)
        .collect())
    }

    fn read_snapshot_entries(
        &self,
        py: Python<'_>,
        snapshot: &PySnapshot,
    ) -> PyResult<Vec<crate::commit_callback::PyManifestEntry>> {
        Ok(execute(
            py,
            paimon::table::internal::read_snapshot_entries(&self.inner, &snapshot.inner),
        )?
        .into_iter()
        .map(Into::into)
        .collect())
    }

    fn read_index_manifest(&self, py: Python<'_>, name: &str) -> PyResult<Vec<IndexEntry>> {
        Ok(execute(
            py,
            paimon::table::internal::read_index_manifest(&self.inner, name),
        )?
        .into_iter()
        .map(|e| {
            (
                i32::from(e.kind == paimon::spec::FileKind::Delete),
                pyo3::types::PyBytes::new(py, &e.partition).unbind(),
                e.bucket,
                crate::search_plan::PyIndexFileMeta {
                    inner: e.index_file,
                },
            )
        })
        .collect())
    }

    /// Read metadata through the core system reader.
    fn new_system_read(&self, name: &str) -> PyResult<crate::system_table::PySystemRead> {
        Ok(crate::system_table::PySystemRead {
            inner: self.inner.new_system_read(name).map_err(to_py_err)?,
        })
    }

    fn _new_system_read_with_catalog_location(
        &self,
        name: &str,
        catalog_location: &str,
    ) -> PyResult<crate::system_table::PySystemRead> {
        Ok(crate::system_table::PySystemRead {
            inner: paimon::table::internal::new_system_read_with_catalog_location(
                &self.inner,
                name,
                catalog_location,
            )
            .map_err(to_py_err)?,
        })
    }

    fn _execute_search_task<'py>(
        &self,
        py: Python<'py>,
        task: &[u8],
        context: &[u8],
    ) -> PyResult<Bound<'py, pyo3::types::PyBytes>> {
        let result = py
            .detach(|| {
                runtime().block_on(paimon::table::internal::execute_search_task(
                    &self.inner,
                    task,
                    context,
                ))
            })
            .map_err(to_py_err)?;
        Ok(pyo3::types::PyBytes::new(py, &result))
    }

    fn new_full_text_search_builder(&self) -> crate::full_text_search::PyFullTextSearchBuilder {
        crate::full_text_search::PyFullTextSearchBuilder::new(Arc::clone(&self.inner))
    }

    fn new_hybrid_search_builder(&self) -> crate::hybrid_search::PyHybridSearchBuilder {
        crate::hybrid_search::PyHybridSearchBuilder::new(Arc::clone(&self.inner))
    }

    fn new_vector_search_builder(&self) -> crate::vector_search::PyVectorSearchBuilder {
        crate::vector_search::PyVectorSearchBuilder::new(Arc::clone(&self.inner))
    }

    fn new_batch_vector_search_builder(&self) -> crate::vector_search::PyBatchVectorSearchBuilder {
        crate::vector_search::PyBatchVectorSearchBuilder::new(Arc::clone(&self.inner))
    }

    fn new_global_index_build_builder(&self) -> crate::index_build::PyGlobalIndexBuildBuilder {
        crate::index_build::PyGlobalIndexBuildBuilder::new(Arc::clone(&self.inner))
    }

    fn new_global_index_drop_builder(&self) -> crate::index_build::PyGlobalIndexDropBuilder {
        crate::index_build::PyGlobalIndexDropBuilder::new(Arc::clone(&self.inner))
    }

    fn _authorize_update(&self, py: Python<'_>) -> PyResult<()> {
        execute(py, paimon::table::internal::authorize_update(&self.inner))
    }

    fn new_batch_write_builder(&self) -> PyBatchWriteBuilder {
        PyBatchWriteBuilder::new(Arc::clone(&self.inner))
    }

    fn changelog_manager(&self) -> crate::changelog::PyChangelogManager {
        crate::changelog::PyChangelogManager {
            inner: self.inner.changelog_manager(),
        }
    }

    #[pyo3(signature = (*, branch=None))]
    fn consumer_manager(
        &self,
        branch: Option<&str>,
    ) -> PyResult<crate::consumer::PyConsumerManager> {
        let inner = paimon::table::internal::consumer_manager_for_branch(&self.inner, branch)
            .map_err(to_py_err)?;
        Ok(crate::consumer::PyConsumerManager { inner })
    }

    fn new_compact_builder(&self) -> crate::compact::PyCompactBuilder {
        crate::compact::PyCompactBuilder::new(Arc::clone(&self.inner))
    }

    fn new_stream_scan(&self) -> PyResult<crate::read::PyStreamTableScan> {
        PyReadBuilder::new(Arc::clone(&self.inner)).new_stream_scan()
    }

    fn new_postpone_fixed_bucket_write_builder(
        &self,
    ) -> PyResult<PyPostponeFixedBucketWriteBuilder> {
        PyPostponeFixedBucketWriteBuilder::new(Arc::clone(&self.inner))
    }

    fn new_stream_write_builder(&self) -> PyStreamWriteBuilder {
        PyStreamWriteBuilder::new(Arc::clone(&self.inner))
    }

    /// Resolve explicit selectors on the current branch, including scan.version tag priority.
    fn snapshot_for_scan(
        &self,
        py: Python<'_>,
        selectors: HashMap<String, String>,
    ) -> PyResult<Option<PySnapshot>> {
        let lookup = paimon::table::internal::snapshot_for_scan(&self.inner, &selectors);
        Ok(execute(py, lookup)?.map(PySnapshot::new))
    }

    // ---------------- #285: observability ----------------
    #[pyo3(signature = (*, branch=None))]
    fn latest_snapshot(
        &self,
        py: Python<'_>,
        branch: Option<&str>,
    ) -> PyResult<Option<PySnapshot>> {
        let sm = self.snapshot_manager(branch)?;
        let snap = py.detach(|| {
            runtime()
                .block_on(sm.get_latest_snapshot())
                .map_err(to_py_err)
        })?;
        Ok(snap.map(PySnapshot::new))
    }

    #[pyo3(signature = (*, branch=None, stop_id=None))]
    fn earliest_snapshot(
        &self,
        py: Python<'_>,
        branch: Option<&str>,
        stop_id: Option<i64>,
    ) -> PyResult<Option<PySnapshot>> {
        let sm = self.snapshot_manager(branch)?;
        Ok(execute(py, sm.earliest_snapshot(stop_id))?.map(PySnapshot::new))
    }

    #[pyo3(signature = (timestamp_millis, *, branch=None))]
    fn earlier_or_equal_time_millis(
        &self,
        py: Python<'_>,
        timestamp_millis: i64,
        branch: Option<&str>,
    ) -> PyResult<Option<PySnapshot>> {
        let sm = self.snapshot_manager(branch)?;
        Ok(execute(py, sm.earlier_or_equal_time_millis(timestamp_millis))?.map(PySnapshot::new))
    }

    #[pyo3(signature = (timestamp_millis, *, branch=None))]
    fn earlier_than_time_millis(
        &self,
        py: Python<'_>,
        timestamp_millis: i64,
        branch: Option<&str>,
    ) -> PyResult<Option<i64>> {
        let sm = self.snapshot_manager(branch)?;
        execute(py, sm.earlier_than_time_millis(timestamp_millis))
    }

    #[pyo3(signature = (watermark, *, branch=None))]
    fn later_or_equal_watermark(
        &self,
        py: Python<'_>,
        watermark: i64,
        branch: Option<&str>,
    ) -> PyResult<Option<PySnapshot>> {
        let sm = self.snapshot_manager(branch)?;
        Ok(execute(py, sm.later_or_equal_watermark(watermark))?.map(PySnapshot::new))
    }

    #[pyo3(signature = (ids, *, branch=None, max_workers=4))]
    fn snapshots_by_id(
        &self,
        py: Python<'_>,
        ids: Vec<i64>,
        branch: Option<&str>,
        max_workers: usize,
    ) -> PyResult<Vec<Option<PySnapshot>>> {
        if max_workers == 0 {
            return Err(PyValueError::new_err("max_workers must be positive"));
        }
        let sm = self.snapshot_manager(branch)?;
        let snapshots = py
            .detach(|| runtime().block_on(sm.snapshots_by_id(ids, max_workers)))
            .map_err(to_py_err)?;
        Ok(snapshots
            .into_iter()
            .map(|snapshot| snapshot.map(PySnapshot::new))
            .collect())
    }

    #[pyo3(signature = (*, branch=None))]
    fn list_snapshot_ids(&self, py: Python<'_>, branch: Option<&str>) -> PyResult<Vec<i64>> {
        let sm = self.snapshot_manager(branch)?;
        py.detach(|| runtime().block_on(sm.list_all_ids()))
            .map_err(to_py_err)
    }

    #[pyo3(signature = (*, branch=None))]
    fn list_snapshots(&self, py: Python<'_>, branch: Option<&str>) -> PyResult<Vec<PySnapshot>> {
        let sm = self.snapshot_manager(branch)?;
        let snaps = py
            .detach(|| runtime().block_on(sm.list_all()))
            .map_err(to_py_err)?;
        Ok(snaps.into_iter().rev().map(PySnapshot::new).collect())
    }

    fn rollback_to(&self, py: Python<'_>, instant: &PyInstant) -> PyResult<()> {
        execute(py, self.inner.rollback_to(&instant.inner))
    }

    fn rollback_to_timestamp(&self, py: Python<'_>, timestamp_millis: i64) -> PyResult<()> {
        execute(py, self.inner.rollback_to_timestamp(timestamp_millis))
    }

    fn tag_exists(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        execute(py, self.inner.tag_manager().tag_exists(name))
    }

    /// Return all tag fields, including the local timestamp and fractional retention.
    fn get_tag_json(&self, py: Python<'_>, name: &str) -> PyResult<Option<String>> {
        execute(py, self.inner.tag_manager().read_tag_file(name))?
            .map(|bytes| {
                std::str::from_utf8(&bytes)
                    .map(str::to_owned)
                    .map_err(|err| PyValueError::new_err(format!("Invalid tag metadata: {err}")))
            })
            .transpose()
    }

    /// Read the tag names without fetching each snapshot file.
    fn list_tag_names(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        execute(py, self.inner.tag_manager().list_all_names())
    }

    #[pyo3(signature = (name, snapshot_id=None, ignore_if_exists=false, time_retained=None, *, snapshot=None))]
    fn create_tag(
        &self,
        py: Python<'_>,
        name: &str,
        snapshot_id: Option<i64>,
        ignore_if_exists: bool,
        time_retained: Option<&str>,
        snapshot: Option<&PySnapshot>,
    ) -> PyResult<()> {
        let manager = self.inner.tag_manager();
        execute(py, async {
            if manager.tag_exists(name).await? {
                return if ignore_if_exists {
                    Ok(())
                } else {
                    Err(paimon::Error::TagAlreadyExist {
                        tag_name: name.to_string(),
                    })
                };
            }
            let snapshot = self.tag_snapshot(snapshot_id, snapshot).await?;
            manager
                .create_with_retention(name, &snapshot, time_retained)
                .await
        })
    }

    #[pyo3(signature = (name, snapshot_id=None, time_retained=None, *, snapshot=None))]
    fn replace_tag(
        &self,
        py: Python<'_>,
        name: &str,
        snapshot_id: Option<i64>,
        time_retained: Option<&str>,
        snapshot: Option<&PySnapshot>,
    ) -> PyResult<()> {
        let manager = self.inner.tag_manager();
        execute(py, async {
            let snapshot = self.tag_snapshot(snapshot_id, snapshot).await?;
            manager.replace(name, &snapshot, time_retained).await
        })
    }

    fn delete_tag(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        let manager = self.inner.tag_manager();
        execute(py, async {
            if !manager.tag_exists(name).await? {
                return Ok(false);
            }
            manager.delete(name).await?;
            Ok(true)
        })
    }

    fn rename_tag(&self, py: Python<'_>, source: &str, target: &str) -> PyResult<()> {
        let manager = self.inner.tag_manager();
        execute(py, manager.rename(source, target))
    }

    #[pyo3(signature = (name, from_tag=None))]
    fn create_branch(&self, py: Python<'_>, name: &str, from_tag: Option<&str>) -> PyResult<()> {
        // Preserve PyPaimon's diagnostic for a blank branch name.
        if name.trim().is_empty() {
            return Err(PyValueError::new_err("Branch name is blank."));
        }
        execute(py, self.inner.create_branch(name, from_tag))
    }

    fn rename_branch(&self, py: Python<'_>, source: &str, target: &str) -> PyResult<()> {
        let branches = self.inner.filesystem_branch_manager().map_err(to_py_err)?;
        execute(py, branches.rename_branch(source, target))
    }

    fn list_branches(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let branches = self.inner.filesystem_branch_manager().map_err(to_py_err)?;
        execute(py, branches.list_all())
    }

    fn branch_exists(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        let branches = self.inner.filesystem_branch_manager().map_err(to_py_err)?;
        execute(py, branches.branch_exists(name))
    }

    fn drop_branch(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        execute(py, self.inner.drop_branch(name))
    }

    fn fast_forward(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        execute(py, self.inner.fast_forward_from_filesystem(name))
    }

    fn list_tags(&self) -> PyResult<Vec<PyTag>> {
        let tm = self.inner.tag_manager();
        let tags = runtime().block_on(tm.list_all()).map_err(to_py_err)?;
        Ok(tags
            .into_iter()
            .map(|(name, snap)| PyTag::new(name, snap.id()))
            .collect())
    }

    fn list_partitions(&self) -> PyResult<Vec<HashMap<String, String>>> {
        let stats = runtime()
            .block_on(self.inner.partition_stats())
            .map_err(to_py_err)?;
        Ok(stats.into_iter().map(|s| s.partition).collect())
    }

    fn partition_stats(&self) -> PyResult<Vec<PyPartitionStat>> {
        let stats = runtime()
            .block_on(self.inner.partition_stats())
            .map_err(to_py_err)?;
        Ok(stats.into_iter().map(PyPartitionStat::from).collect())
    }
}
