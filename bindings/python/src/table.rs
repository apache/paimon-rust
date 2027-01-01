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
use std::path::{Component, Path};
use std::sync::Arc;

use paimon::catalog::{Identifier, RESTToken, DEFAULT_MAIN_BRANCH};
use paimon::spec::{TableSchema, TableType};
use paimon::table::internal::{cached_table_token, TableView};
use paimon::table::RestTableMetadata;
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::{PyNotImplementedError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyBytes;
use pyo3::types::PyDict;

use crate::catalog::{execute, resolved_table_identifier, PaimonCatalog};
use crate::catalog_version::PyInstant;
use crate::error::to_py_err;
use crate::partition::PyPartitionStat;
use crate::read::{read_row_ranges, PyReadBuilder, PySplit};
use crate::schema::PyTableSchema;
use crate::snapshot::PySnapshot;
use crate::tag::PyTag;
use crate::write::{PyBatchWriteBuilder, PyPostponeFixedBucketWriteBuilder, PyStreamWriteBuilder};

#[pyclass(name = "Table", module = "pypaimon_rust")]
pub struct PyTable {
    // A captured read head is distinct from the table's dynamic scan options.
    // The outer Option distinguishes an empty snapshot from an unpinned read.
    read_view: Option<ReadView>,
    source: TableSource,
    write_table: PyOnceLock<Arc<paimon::table::Table>>,
    pub(crate) origin: Arc<Origin>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct ReadView {
    head: paimon::table::ReadSnapshot,
    full_scan: bool,
}

mod diagnostics;
pub(crate) mod metadata;

type Properties = HashMap<String, String>;
type TablePickle = (Py<PyAny>, (Py<PyBytes>, Option<Py<PaimonCatalog>>));

pub(crate) enum Origin {
    Path(Properties),
    Filesystem(Py<PaimonCatalog>),
    Rest(Py<PaimonCatalog>, bool),
}

enum TableSource {
    Native(Arc<paimon::table::Table>),
    Metadata(Box<RestTableMetadata>),
}

// Preserve the two-element pickle for ordinary tables.
#[derive(serde::Serialize, serde::Deserialize)]
struct SerializedTable(
    TableState,
    Option<TableView>,
    #[serde(default, skip_serializing_if = "Option::is_none")] Option<ReadView>,
);

#[derive(serde::Serialize, serde::Deserialize)]
enum TableState {
    Rest(RestTableMetadata, Option<RESTToken>),
    Filesystem {
        id: Identifier,
        location: String,
        schema: TableSchema,
        branch: String,
        options: Properties,
    },
}

#[pyclass(name = "SchemaManager", module = "pypaimon_rust")]
pub struct PySchemaManager {
    inner: paimon::table::SchemaManager,
    table: Arc<paimon::table::Table>,
    origin: Arc<Origin>,
    #[pyo3(get)]
    branch: String,
    read_only: bool,
}

#[pymethods]
impl PySchemaManager {
    /// Run creation validation for dry runs without creating a catalog object.
    #[staticmethod]
    fn validate_schema(schema_json: &str) -> PyResult<()> {
        let schema: paimon::spec::Schema = crate::catalog::decode(schema_json)?;
        schema.into_validated().map(|_| ()).map_err(to_py_err)
    }

    #[pyo3(signature = (branch))]
    fn copy_with_branch(&self, branch: Option<&str>) -> PyResult<Self> {
        let branch = metadata::branch_name(branch);
        Ok(Self {
            inner: paimon::table::internal::schema_manager_for_branch(&self.table, Some(branch))
                .map_err(to_py_err)?,
            branch: branch.to_owned(),
            read_only: self.read_only,
            table: self.table.clone(),
            origin: self.origin.clone(),
        })
    }

    fn schema(&self, py: Python<'_>, schema_id: i64) -> PyResult<Option<PyTableSchema>> {
        Ok(execute(py, self.inner.schema_if_exists(schema_id))?
            .map(|s| PyTableSchema::new(Arc::unwrap_or_clone(s))))
    }

    fn get_schema(&self, py: Python<'_>, schema_id: i64) -> PyResult<Option<PyTableSchema>> {
        self.schema(py, schema_id)
    }

    fn latest(&self, py: Python<'_>) -> PyResult<Option<PyTableSchema>> {
        Ok(execute(py, self.inner.latest())?.map(|s| PyTableSchema::new(Arc::unwrap_or_clone(s))))
    }

    fn list_all_ids(&self, py: Python<'_>) -> PyResult<Vec<i64>> {
        execute(py, self.inner.list_all_ids())
    }

    fn earliest_creation_time(&self, py: Python<'_>) -> PyResult<i64> {
        execute(py, self.inner.earliest_creation_time())
    }

    #[pyo3(signature = (limit=None))]
    fn list_all(&self, py: Python<'_>, limit: Option<isize>) -> PyResult<Vec<PyTableSchema>> {
        let limit = limit.map(|n| n.max(0) as usize).unwrap_or(usize::MAX);
        Ok(execute(py, self.inner.list_all_with_limit(limit))?
            .into_iter()
            .map(|s| PyTableSchema::new(Arc::unwrap_or_clone(s)))
            .collect())
    }

    fn commit_changes(
        &self,
        py: Python<'_>,
        changes: &Bound<'_, PyAny>,
    ) -> PyResult<PyTableSchema> {
        if self.read_only
            || self.table.is_time_traveled()
            || self
                .table
                .schema()
                .core_options()
                .has_time_travel_selector()
        {
            return Err(PyValueError::new_err(
                "Cannot change schema through a historical table",
            ));
        }
        let changes = crate::catalog::records(changes)?;
        let owner = match self.origin.as_ref() {
            Origin::Rest(catalog, _) => Some(catalog),
            #[cfg(feature = "jdbc")]
            Origin::Filesystem(catalog) if catalog.get().as_jdbc().is_some() => Some(catalog),
            _ => None,
        };
        if let Some(catalog) = owner {
            let catalog = catalog.borrow(py).catalog.clone();
            let id = self
                .table
                .identifier()
                .with_branch(&self.branch)
                .map_err(to_py_err)?;
            execute(py, catalog.alter_table(&id, changes, false))?;
            return Ok(PyTableSchema::new(
                execute(py, catalog.get_table(&id))?.schema().clone(),
            ));
        }
        let schema = execute(py, self.inner.commit_changes(changes))?;
        Ok(PyTableSchema::new(Arc::unwrap_or_clone(schema)))
    }
}

impl PyTable {
    #[cfg(test)]
    pub fn new(inner: Arc<paimon::table::Table>) -> Self {
        Self::from_native(inner, Arc::new(Origin::Path(Properties::new())))
    }

    pub(crate) fn from_native(inner: Arc<paimon::table::Table>, origin: Arc<Origin>) -> Self {
        Self {
            source: TableSource::Native(inner),
            read_view: None,
            write_table: PyOnceLock::new(),
            origin,
        }
    }

    pub(crate) fn from_catalog(table: paimon::table::Table, catalog: Py<PaimonCatalog>) -> Self {
        Self::from_native(Arc::new(table), Arc::new(Origin::Filesystem(catalog)))
    }

    pub(crate) fn from_catalog_schema(
        catalog: Py<PaimonCatalog>,
        id: Identifier,
        location: String,
        schema: TableSchema,
        branch: String,
    ) -> PyResult<Self> {
        let owner = catalog.get();
        #[cfg(feature = "jdbc")]
        if let Some(jdbc) = owner.as_jdbc() {
            let table = jdbc
                .table_from_resolved_schema(id, location, schema, branch)
                .map_err(crate::error::to_catalog_py_err)?;
            return Ok(Self::from_catalog(table, catalog));
        }
        let table = if let Some(hive) = owner.as_hive() {
            let io =
                paimon::table::internal::hive_table_file_io(hive, &location).map_err(to_py_err)?;
            paimon::Table::from_resolved_schema(io, id, location, schema, branch)
                .map_err(to_py_err)?
        } else if let Some(fs) = owner.as_filesystem() {
            fs.table_from_resolved_schema(id, location, schema, branch)
                .map_err(crate::error::to_catalog_py_err)?
        } else {
            return Err(PyNotImplementedError::new_err(
                "Expected a filesystem catalog",
            ));
        };
        Ok(Self::from_catalog(table, catalog))
    }

    pub(crate) fn from_rest(
        py: Python<'_>,
        catalog: Py<PaimonCatalog>,
        metadata: RestTableMetadata,
        token: Option<RESTToken>,
    ) -> PyResult<Self> {
        let kind = metadata
            .schema
            .core_options()
            .table_type()
            .map_err(crate::error::to_catalog_py_err)?;
        let external = metadata.is_external;
        let source = if kind.requires_table_engine() && kind != TableType::ObjectTable {
            TableSource::Metadata(Box::new(metadata))
        } else {
            let table = execute(
                py,
                catalog
                    .get()
                    .catalog
                    .table_from_rest_metadata(metadata, token),
            )?;
            TableSource::Native(Arc::new(table))
        };
        Ok(Self {
            source,
            read_view: None,
            write_table: PyOnceLock::new(),
            origin: Arc::new(Origin::Rest(catalog, external)),
        })
    }

    fn with_table(&self, table: paimon::table::Table) -> PyResult<Self> {
        if let Origin::Filesystem(catalog) = self.origin.as_ref() {
            if catalog.get().as_hive().is_some() {
                crate::catalog::validate_hive_scan(table.schema().options())?;
            }
        }
        let mut view = Self::from_native(Arc::new(table), self.origin.clone());
        if view.branch() == self.branch() {
            view.read_view = self.read_view.clone();
        }
        Ok(view)
    }

    // Writers and committers share the same storage and resolved snapshot.
    pub(crate) fn write_table(&self, py: Python<'_>) -> PyResult<&Arc<paimon::table::Table>> {
        self.write_table.get_or_try_init(py, || {
            let inner = self.native()?;
            let changes = self.boolean_changes(&[
                "row-tracking.partition-group-on-commit",
                "data-evolution.row-sidecar.enabled",
            ])?;
            if changes.is_empty() {
                return Ok(inner.clone());
            }
            Ok(self
                .copy_without_time_travel(py, changes)?
                .native()?
                .clone())
        })
    }

    // Normalize Python spellings only on the view that consumes the flags.
    fn boolean_changes(&self, keys: &[&str]) -> PyResult<HashMap<String, Option<String>>> {
        let mut changes = HashMap::new();
        for &key in keys {
            if let Some(value) = self.table_schema().options().get(key) {
                if !matches!(value.as_str(), "true" | "false") {
                    let enabled = boolean_option(self.native()?, key, false)?;
                    changes.insert(key.to_owned(), Some(enabled.to_string()));
                }
            }
        }
        Ok(changes)
    }

    pub(crate) fn bind_view(
        &self,
        py: Python<'_>,
        branch: Option<&str>,
        schema_json: Option<&str>,
    ) -> PyResult<Option<Self>> {
        // A copied FUSE view must first resolve the target branch's catalog identity.
        let switched = branch
            .filter(|name| *name != self.branch())
            .map(|name| self.copy(py, HashMap::from([("branch".into(), Some(name.into()))])))
            .transpose()?;
        let base = switched.as_ref().unwrap_or(self);
        let resolved = schema_json
            .map(|schema| base.copy_with_resolved_schema(py, schema, None))
            .transpose()?
            .or(switched);
        let base = resolved.as_ref().unwrap_or(self);
        let changes = base.boolean_changes(&["query-auth.enabled"])?;
        if changes.is_empty() {
            return Ok(resolved);
        }
        base.copy_without_time_travel(py, changes).map(Some)
    }

    fn state(&self) -> SerializedTable {
        let table = match &self.source {
            TableSource::Metadata(metadata) => {
                return SerializedTable(TableState::Rest((**metadata).clone(), None), None, None)
            }
            TableSource::Native(table) => table,
        };
        let state = match self.origin.as_ref() {
            Origin::Rest(_, external) => TableState::Rest(
                RestTableMetadata::from_table(table, *external),
                cached_table_token(table),
            ),
            origin => TableState::Filesystem {
                id: table.identifier().clone(),
                location: table.location().to_owned(),
                schema: table.schema().clone(),
                branch: table.branch().to_owned(),
                options: match origin {
                    Origin::Path(options) => options.clone(),
                    _ => Properties::new(),
                },
            },
        };
        SerializedTable(
            state,
            Some(TableView::capture(table)),
            self.read_view.clone(),
        )
    }

    fn from_state(
        py: Python<'_>,
        SerializedTable(state, view, read_view): SerializedTable,
        catalog: Option<Py<PaimonCatalog>>,
    ) -> PyResult<Self> {
        let mut result = match state {
            TableState::Rest(metadata, token) => {
                let catalog = catalog
                    .ok_or_else(|| PyValueError::new_err("REST table requires its catalog"))?;
                Self::from_rest(py, catalog, metadata, token)?
            }
            TableState::Filesystem {
                id,
                location,
                schema,
                branch,
                options,
            } => {
                if let Some(catalog) = catalog {
                    Self::from_catalog_schema(catalog, id, location, schema, branch)?
                } else {
                    Self::from_path_schema(id, location, schema, branch, options)?
                }
            }
        };
        result.read_view = read_view;
        if let (TableSource::Native(table), Some(view)) = (&mut result.source, view) {
            view.apply(Arc::make_mut(table));
        }
        Ok(result)
    }

    fn system_read(
        &self,
        mut inner: paimon::table::SystemRead,
    ) -> crate::system_table::PySystemRead {
        if let Some(view) = &self.read_view {
            inner.with_snapshot(view.head.snapshot());
        }
        crate::system_table::PySystemRead { inner }
    }

    fn read_builder(&self) -> PyResult<PyReadBuilder> {
        let mut builder = PyReadBuilder::with_origin(self.native()?.clone(), self.origin.clone());
        if let Some(view) = &self.read_view {
            builder.snapshot = Some(view.head.clone());
            builder.full_scan = view.full_scan;
        }
        Ok(builder)
    }

    pub(crate) fn native(&self) -> PyResult<&Arc<paimon::table::Table>> {
        match &self.source {
            TableSource::Native(table) => Ok(table),
            TableSource::Metadata(metadata) => Err(PyNotImplementedError::new_err(format!(
                "Table '{}' requires an external table engine",
                metadata.identifier.full_name()
            ))),
        }
    }

    // Managed REST tables use the same catalog (including its credentials) on workers.
    fn branch_catalog(&self) -> PyResult<Option<&PaimonCatalog>> {
        match self.origin.as_ref() {
            Origin::Rest(catalog, false) => {
                let kind = self
                    .table_schema()
                    .core_options()
                    .table_type()
                    .map_err(to_py_err)?;
                if !matches!(kind, TableType::Table | TableType::MaterializedTable) {
                    return Err(PyNotImplementedError::new_err(format!(
                        "{kind} does not support branches"
                    )));
                }
                Ok(Some(catalog.get()))
            }
            _ => Ok(None),
        }
    }

    fn historical_branch_error() -> PyErr {
        PyValueError::new_err("Cannot operate on the branch head through a historical table")
    }

    fn require_unpinned_commit(&self) -> PyResult<()> {
        if self.is_snapshot_pinned() {
            return Err(PyValueError::new_err(
                "Cannot commit through a pinned snapshot",
            ));
        }
        Ok(())
    }

    fn require_branch_head(&self) -> PyResult<()> {
        let table = self.native()?;
        if self.is_snapshot_pinned()
            || table.is_time_traveled()
            || table.schema().core_options().has_time_travel_selector()
        {
            return Err(Self::historical_branch_error());
        }
        Ok(())
    }

    fn branch_identifier(&self) -> PyResult<Identifier> {
        self.table_id()
            .with_branch(self.branch())
            .map_err(to_py_err)
    }

    fn table_id(&self) -> &Identifier {
        match &self.source {
            TableSource::Native(table) => table.identifier(),
            TableSource::Metadata(metadata) => &metadata.identifier,
        }
    }

    fn table_schema(&self) -> &TableSchema {
        match &self.source {
            TableSource::Native(table) => table.schema(),
            TableSource::Metadata(metadata) => &metadata.schema,
        }
    }

    fn from_path_schema(
        id: Identifier,
        location: String,
        schema: TableSchema,
        branch: String,
        options: Properties,
    ) -> PyResult<Self> {
        let file_io = crate::file_io::path_file_io(
            Self::resolved_file_io_path(&schema, &location),
            &options,
        )?;
        let table =
            paimon::table::Table::from_resolved_schema(file_io, id, location, schema, branch)
                .map_err(to_py_err)?;
        Ok(Self {
            source: TableSource::Native(Arc::new(table)),
            read_view: None,
            write_table: PyOnceLock::new(),
            origin: Arc::new(Origin::Path(options)),
        })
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

    fn snapshot_manager(&self, branch: Option<&str>) -> PyResult<paimon::table::SnapshotManager> {
        paimon::table::internal::snapshot_manager_for_branch(self.native()?, branch)
            .map_err(to_py_err)
    }

    async fn tag_snapshot(
        table: &paimon::table::Table,
        snapshot_id: Option<i64>,
        snapshot: Option<paimon::spec::Snapshot>,
    ) -> paimon::Result<paimon::spec::Snapshot> {
        match (snapshot_id, snapshot) {
            (Some(_), Some(_)) => Err(paimon::Error::DataInvalid {
                message: "Specify only one of snapshot and snapshot_id".into(),
                source: None,
            }),
            (_, Some(snapshot)) => Ok(snapshot),
            (_, None) => paimon::table::internal::resolve_tag_snapshot(table, snapshot_id).await,
        }
    }
}

pub(crate) fn boolean_option(
    table: &paimon::table::Table,
    key: &str,
    default: bool,
) -> PyResult<bool> {
    let Some(value) = table.schema().options().get(key) else {
        return Ok(default);
    };
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(PyValueError::new_err(format!(
            "Invalid boolean option {key}: {value}"
        ))),
    }
}

pub(crate) fn copy_error(err: paimon::Error) -> PyErr {
    match err {
        paimon::Error::DataInvalid { message, .. } => PyValueError::new_err(message),
        other => to_py_err(other),
    }
}

/// Decode a Python file URI once at the root. Paths inside tables, including
/// escaped partition values, must stay literal.
pub(crate) fn file_uri_path(location: String) -> PyResult<String> {
    let Some(path) = location.strip_prefix("file:") else {
        return Ok(location);
    };
    if !path.starts_with('/') {
        return Ok(percent_encoding::percent_decode_str(path)
            .decode_utf8_lossy()
            .into_owned());
    }
    if !path.contains('%') {
        return Ok(location);
    }
    url::Url::parse(&location)
        .ok()
        .and_then(|url| url.to_file_path().ok())
        .and_then(|path| path.into_os_string().into_string().ok())
        .ok_or_else(|| PyValueError::new_err(format!("Invalid file URI: {location}")))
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
        let mut location = file_uri_path(location)?;
        // Resolve local roots on the driver, before workers change directories.
        let path = Path::new(&location);
        if path.is_relative() && url::Url::parse(&location).is_err() {
            // Resolve '..' lexically like os.path.abspath, even for missing/../table.
            let mut root = std::env::current_dir()?;
            for component in path.components() {
                match component {
                    Component::CurDir => {}
                    Component::ParentDir => {
                        root.pop();
                    }
                    part => root.push(part),
                }
            }
            location = root
                .into_os_string()
                .into_string()
                .map_err(|_| PyValueError::new_err("Table path is not valid UTF-8"))?;
        }
        let options = options
            .map(crate::read::extract_options)
            .transpose()?
            .unwrap_or_default();
        let file_io = crate::file_io::path_file_io(&location, &options)?;
        let schemas = paimon::table::SchemaManager::new(file_io.clone(), location.clone());
        let schema = execute(py, schemas.latest())?
            .ok_or_else(|| PyValueError::new_err(format!("No schema found at path: {location}")))?;
        let io_path = Self::resolved_file_io_path(&schema, &location);
        let file_io = if io_path != location {
            crate::file_io::path_file_io(io_path, &options)?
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
        Ok(Self {
            source: TableSource::Native(Arc::new(table)),
            read_view: None,
            write_table: PyOnceLock::new(),
            origin: Arc::new(Origin::Path(options)),
        })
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
        let options = options
            .map(crate::read::extract_options)
            .transpose()?
            .unwrap_or_default();
        Self::from_path_schema(identifier, location, schema, branch, options)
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
        let metadata =
            RestTableMetadata::from_response(&identifier, response).map_err(to_py_err)?;
        let mut options = rest_options;
        options.insert("metastore".into(), "rest".into());
        let catalog = Py::new(py, PaimonCatalog::_from_options(py, options)?)?;
        let token = initial_data_token.map(|(token, expires_at)| RESTToken::new(token, expires_at));
        Self::from_rest(py, catalog, metadata, token)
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
        let inner = self.native()?;
        let schema: TableSchema = serde_json::from_str(schema_json)
            .map_err(|err| PyValueError::new_err(format!("Invalid table schema JSON: {err}")))?;
        let table = py
            .detach(|| {
                runtime().block_on(paimon::table::internal::copy_with_resolved_schema(
                    inner,
                    schema,
                    branch.unwrap_or(inner.branch()),
                ))
            })
            .map_err(to_py_err)?;
        self.with_table(table)
    }

    /// Pin all reads to a captured head, including an explicitly empty table.
    #[pyo3(signature = (snapshot, *, full_scan=false))]
    fn copy_with_snapshot(
        &self,
        py: Python<'_>,
        snapshot: Option<&PySnapshot>,
        full_scan: bool,
    ) -> PyResult<Self> {
        let table = self.native()?;
        let head = crate::read::capture_snapshot(py, table, snapshot)?;
        let mut result = Self::from_native(table.clone(), self.origin.clone());
        result.read_view = Some(ReadView { head, full_scan });
        Ok(result)
    }

    fn is_snapshot_pinned(&self) -> bool {
        self.read_view.is_some()
    }

    /// Java Table.copy: apply dynamic options and resolve the selected schema.
    fn copy(&self, py: Python<'_>, options: HashMap<String, Option<String>>) -> PyResult<Self> {
        let inner = self.native()?;
        if self.is_snapshot_pinned() && !crate::read::selects_snapshot(&options) {
            return self.copy_without_time_travel(py, options);
        }
        let table = py
            .detach(|| {
                runtime().block_on(paimon::table::internal::copy_with_dynamic_options(
                    inner, options,
                ))
            })
            .map_err(copy_error)?;
        let mut result = self.with_table(table)?;
        result.read_view = None;
        Ok(result)
    }

    /// Keep the resolved schema when editing scan options.
    fn copy_without_time_travel(
        &self,
        py: Python<'_>,
        options: HashMap<String, Option<String>>,
    ) -> PyResult<Self> {
        let inner = self.native()?;
        let reset = crate::read::selects_snapshot(&options);
        let table = py
            .detach(|| {
                runtime().block_on(paimon::table::internal::copy_without_time_travel(
                    inner, options,
                ))
            })
            .map_err(copy_error)?;
        let mut result = self.with_table(table)?;
        if reset {
            result.read_view = None;
        }
        Ok(result)
    }

    /// The declared type, defaulting to TableType.TABLE for a file-store table.
    fn table_type<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let kind = self
            .table_schema()
            .core_options()
            .table_type()
            .map_err(to_py_err)?;
        py.import("pypaimon_rust")?
            .getattr("TableType")?
            .call1((kind.as_str(),))
    }

    fn identifier(&self) -> String {
        self.table_id().full_name()
    }

    /// Unambiguous physical database and object names, including embedded dots.
    fn identifier_parts(&self) -> (&str, &str) {
        let id = self.table_id();
        (id.database(), id.object())
    }

    /// Branch whose schema, snapshots, and tags this table reads.
    fn branch(&self) -> &str {
        match &self.source {
            TableSource::Native(table) => table.branch(),
            TableSource::Metadata(metadata) => metadata
                .schema
                .options()
                .get("branch")
                .map_or(DEFAULT_MAIN_BRANCH, String::as_str),
        }
    }

    /// Share this table's storage, caches and credential provider.
    fn file_io(&self) -> PyResult<crate::file_io::PyFileIO> {
        let io = paimon::table::internal::data_file_io(self.native()?);
        Ok(crate::file_io::PyFileIO(io.clone()))
    }

    pub(crate) fn location(&self) -> String {
        match &self.source {
            TableSource::Native(table) => {
                if let Origin::Filesystem(catalog) = self.origin.as_ref() {
                    if let Some(uri) = catalog.get().display_location(table.location()) {
                        return uri;
                    }
                }
                table.location().to_owned()
            }
            TableSource::Metadata(metadata) => metadata.location.clone(),
        }
    }

    /// Java Table.uuid(), including the filesystem fallback for unregistered tables.
    fn uuid(&self, py: Python<'_>) -> PyResult<String> {
        match &self.source {
            TableSource::Native(table) => execute(py, table.uuid()),
            TableSource::Metadata(metadata) => metadata
                .uuid
                .clone()
                .ok_or_else(|| PyValueError::new_err("Table response missing id (uuid)")),
        }
    }

    /// Whether the catalog registered this table at an external location.
    fn is_external(&self) -> bool {
        matches!(self.origin.as_ref(), Origin::Rest(_, true))
            || matches!(&self.source, TableSource::Native(table) if paimon::table::internal::is_hive_external(table))
    }

    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<TablePickle> {
        let table = slf.borrow();
        let py = slf.py();
        let catalog = match table.origin.as_ref() {
            Origin::Rest(catalog, _) | Origin::Filesystem(catalog) => Some(catalog.clone_ref(py)),
            Origin::Path(_) => None,
        };
        let state =
            serde_json::to_vec(&table.state()).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok((
            slf.get_type().getattr("_restore")?.unbind(),
            (PyBytes::new(py, &state).unbind(), catalog),
        ))
    }

    #[staticmethod]
    #[pyo3(signature = (state, catalog))]
    fn _restore(
        py: Python<'_>,
        state: &[u8],
        catalog: Option<Py<PaimonCatalog>>,
    ) -> PyResult<Self> {
        let state =
            serde_json::from_slice(state).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Self::from_state(py, state, catalog)
    }

    /// Reuse the captured table unless the worker's catalog or view changed.
    #[pyo3(signature = (catalog, *, branch=None, schema_json=None))]
    fn _with_catalog(
        slf: Py<Self>,
        py: Python<'_>,
        catalog: Option<Py<PaimonCatalog>>,
        branch: Option<&str>,
        schema_json: Option<&str>,
    ) -> PyResult<Py<Self>> {
        let table = slf.borrow(py);
        let restored = catalog
            .filter(|catalog| match table.origin.as_ref() {
                Origin::Rest(original, _) | Origin::Filesystem(original) => !original.is(catalog),
                Origin::Path(_) => true,
            })
            .map(|catalog| Self::from_state(py, table.state(), Some(catalog)))
            .transpose()?;
        let base = restored.as_ref().unwrap_or(&table);
        let view = base.bind_view(py, branch, schema_json)?;
        drop(table);
        match view.or(restored) {
            Some(view) => Py::new(py, view),
            None => Ok(slf),
        }
    }

    /// Full Java TableSchema, including version, schema ID, field IDs and time.
    fn schema_json(&self) -> PyResult<String> {
        serde_json::to_string(self.table_schema())
            .map_err(|err| PyValueError::new_err(err.to_string()))
    }

    fn schema(&self) -> PyTableSchema {
        PyTableSchema::new(self.table_schema().clone())
    }

    /// Refresh this branch's schema, retaining the current options and FileIO.
    fn copy_with_latest_schema(&self, py: Python<'_>) -> PyResult<Self> {
        let table = execute(py, self.native()?.copy_with_latest_schema())?;
        self.with_table(table)
    }

    /// Resolve historical fields for an explicit snapshot read, leaving pinning to the builder.
    fn _with_snapshot_schema(&self, py: Python<'_>, snapshot: &PySnapshot) -> PyResult<Self> {
        let view = paimon::table::internal::with_snapshot_schema(self.native()?, &snapshot.inner);
        self.with_table(execute(py, view)?)
    }

    /// Get a version through the table's schema cache.
    #[pyo3(signature = (*, read_only=false))]
    fn schema_manager(&self, read_only: bool) -> PyResult<PySchemaManager> {
        let table = self.native()?.clone();
        Ok(PySchemaManager {
            inner: table.schema_manager().clone(),
            read_only: read_only || self.is_snapshot_pinned(),
            branch: table.branch().to_owned(),
            table,
            origin: self.origin.clone(),
        })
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
        if let Some(dict) = options.filter(|dict| !dict.is_empty()) {
            let opts = crate::read::extract_options(dict)?;
            if self.is_snapshot_pinned() {
                let view = self.copy(py, opts.into_iter().map(|(k, v)| (k, Some(v))).collect())?;
                return view.read_builder();
            }
            let table = Arc::clone(self.native()?);
            let origin = self.origin.clone();
            return py.detach(|| PyReadBuilder::from_options(table, origin, opts));
        }
        self.read_builder()
    }

    /// Intersect the split with inclusive row ranges and half-open file slices.
    /// The result is an ordinary Split, ready to read, count or serialize.
    #[pyo3(signature = (split, *, row_ranges=None, file_slices=HashMap::new()))]
    fn select_split(
        &self,
        py: Python<'_>,
        split: &PySplit,
        row_ranges: Option<Vec<(i64, i64)>>,
        file_slices: HashMap<String, (i64, i64)>,
    ) -> PyResult<PySplit> {
        let table = self.native()?;
        let ranges = row_ranges.map(read_row_ranges).transpose()?;
        let split = split.inner.clone();
        let inner = py
            .detach(|| paimon::table::internal::select_split(table, split, ranges, &file_slices))
            .map_err(to_py_err)?;
        Ok(PySplit { inner })
    }

    fn path_factory(&self) -> PyResult<crate::paths::PyFileStorePathFactory> {
        crate::paths::PyFileStorePathFactory::new(self.native()?)
    }

    #[pyo3(signature = (partition, bucket, *, relative=false))]
    fn bucket_path(
        &self,
        partition: &Bound<'_, PyAny>,
        bucket: i32,
        relative: bool,
    ) -> PyResult<String> {
        let paths = self.path_factory()?;
        if relative {
            paths.relative_bucket_path(partition, bucket)
        } else {
            paths.logical_bucket_path(partition, bucket)
        }
    }

    fn partition_spec(&self, partition: &Bound<'_, PyAny>) -> PyResult<Vec<(String, String)>> {
        self.path_factory()?.values(partition)
    }

    /// List manifest files in snapshot order, retaining the source list and kind.
    #[pyo3(signature = (snapshot, *, kind="all", limit=None))]
    fn list_manifests(
        &self,
        py: Python<'_>,
        snapshot: &PySnapshot,
        kind: &str,
        limit: Option<usize>,
    ) -> PyResult<Vec<Py<PyDict>>> {
        diagnostics::list_manifests(py, self.native()?, &snapshot.inner, kind, limit)
    }

    /// Inspect the original records of a named manifest, including DELETE records.
    fn inspect_manifest(&self, py: Python<'_>, name: &str) -> PyResult<Vec<Py<PyDict>>> {
        diagnostics::inspect_manifest(py, self.native()?, name)
    }

    /// Read metadata through the core system reader.
    fn new_system_read(&self, name: &str) -> PyResult<crate::system_table::PySystemRead> {
        Ok(self.system_read(self.native()?.new_system_read(name).map_err(to_py_err)?))
    }

    fn _new_system_read_with_catalog_location(
        &self,
        name: &str,
        catalog_location: &str,
    ) -> PyResult<crate::system_table::PySystemRead> {
        let inner = paimon::table::internal::new_system_read_with_catalog_location(
            self.native()?,
            name,
            catalog_location,
        )
        .map_err(to_py_err)?;
        Ok(self.system_read(inner))
    }

    fn new_full_text_search_builder(
        &self,
    ) -> PyResult<crate::full_text_search::PyFullTextSearchBuilder> {
        let mut builder = crate::full_text_search::PyFullTextSearchBuilder::new(
            Arc::clone(self.native()?),
            self.origin.clone(),
        );
        if let Some(view) = &self.read_view {
            builder.inner.with_snapshot(view.head.snapshot());
        }
        Ok(builder)
    }

    fn new_hybrid_search_builder(&self) -> PyResult<crate::hybrid_search::PyHybridSearchBuilder> {
        let mut builder = crate::hybrid_search::PyHybridSearchBuilder::new(
            Arc::clone(self.native()?),
            self.origin.clone(),
        );
        if let Some(view) = &self.read_view {
            builder.pinned_snapshot = Some(view.head.snapshot().cloned());
        }
        Ok(builder)
    }

    fn new_vector_search_builder(&self) -> PyResult<crate::vector_search::PyVectorSearchBuilder> {
        let mut builder = crate::vector_search::PyVectorSearchBuilder::new(
            Arc::clone(self.native()?),
            self.origin.clone(),
        );
        if let Some(view) = &self.read_view {
            builder.inner.with_snapshot(view.head.snapshot());
        }
        Ok(builder)
    }

    fn new_batch_vector_search_builder(
        &self,
    ) -> PyResult<crate::vector_search::PyBatchVectorSearchBuilder> {
        let mut builder = crate::vector_search::PyBatchVectorSearchBuilder::new(
            Arc::clone(self.native()?),
            self.origin.clone(),
        );
        if let Some(view) = &self.read_view {
            builder.pin_snapshot(view.head.clone());
        }
        Ok(builder)
    }

    fn new_global_index_build_builder(
        &self,
        py: Python<'_>,
    ) -> PyResult<crate::index_build::PyGlobalIndexBuildBuilder> {
        Ok(crate::index_build::PyGlobalIndexBuildBuilder::new(
            self.write_table(py)?.clone(),
        ))
    }

    fn new_global_index_drop_builder(
        &self,
    ) -> PyResult<crate::index_build::PyGlobalIndexDropBuilder> {
        Ok(crate::index_build::PyGlobalIndexDropBuilder::new(
            Arc::clone(self.native()?),
        ))
    }

    fn _authorize_update(&self, py: Python<'_>) -> PyResult<()> {
        execute(
            py,
            paimon::table::internal::authorize_update(self.native()?),
        )
    }

    fn new_batch_write_builder(slf: &Bound<'_, Self>) -> PyResult<PyBatchWriteBuilder> {
        PyBatchWriteBuilder::from_table(slf)
    }

    /// A caller may have pinned a read view without changing this table's options.
    #[pyo3(signature = (*, pinned=false))]
    fn branch_manager(slf: &Bound<'_, Self>, pinned: bool) -> metadata::PyBranchManager {
        metadata::PyBranchManager {
            table: slf.clone().unbind(),
            pinned: pinned || slf.borrow().is_snapshot_pinned(),
        }
    }

    #[pyo3(name = "snapshot_manager")]
    fn py_snapshot_manager(&self) -> PyResult<metadata::PySnapshotManager> {
        let table = self.native()?;
        Ok(metadata::PySnapshotManager {
            branch: table.branch().to_owned(),
            inner: table.snapshot_manager(),
            table: table.clone(),
        })
    }

    fn new_snapshot_commit(slf: PyRef<'_, Self>) -> PyResult<metadata::PySnapshotCommit> {
        slf.require_unpinned_commit()?;
        Ok(metadata::PySnapshotCommit { table: slf.into() })
    }

    fn tag_manager(slf: Py<Self>) -> metadata::PyTagManager {
        metadata::PyTagManager { table: slf }
    }

    fn changelog_manager(&self) -> PyResult<crate::changelog::PyChangelogManager> {
        Ok(crate::changelog::PyChangelogManager {
            inner: self.native()?.changelog_manager(),
            branch: self.branch().to_owned(),
        })
    }

    #[pyo3(signature = (*, branch=None))]
    fn consumer_manager(
        &self,
        branch: Option<&str>,
    ) -> PyResult<crate::consumer::PyConsumerManager> {
        let inner = paimon::table::internal::consumer_manager_for_branch(self.native()?, branch)
            .map_err(to_py_err)?;
        Ok(crate::consumer::PyConsumerManager {
            table: self.native()?.clone(),
            inner,
        })
    }

    fn new_compact_builder(&self) -> PyResult<crate::compact::PyCompactBuilder> {
        Ok(crate::compact::PyCompactBuilder::new(Arc::clone(
            self.native()?,
        )))
    }

    fn new_stream_scan(&self, py: Python<'_>) -> PyResult<crate::read::PyStreamTableScan> {
        self.read_builder()?.new_stream_scan(py, 1000, None, None)
    }

    fn new_postpone_fixed_bucket_write_builder(
        slf: &Bound<'_, Self>,
    ) -> PyResult<PyPostponeFixedBucketWriteBuilder> {
        PyPostponeFixedBucketWriteBuilder::from_table(slf)
    }

    fn new_stream_write_builder(slf: &Bound<'_, Self>) -> PyResult<PyStreamWriteBuilder> {
        PyStreamWriteBuilder::from_table(slf)
    }

    /// Resolve the snapshot for this table's batch read, including time travel.
    fn resolve_snapshot(&self, py: Python<'_>) -> PyResult<Option<PySnapshot>> {
        if let Some(view) = &self.read_view {
            return Ok(view.head.snapshot().cloned().map(PySnapshot::new));
        }
        let snapshot = paimon::table::internal::resolve_snapshot(self.native()?);
        Ok(execute(py, snapshot)?.map(PySnapshot::new))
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

    #[pyo3(signature = (*, branch=None, ascending=false, limit=None))]
    fn list_snapshots(
        &self,
        py: Python<'_>,
        branch: Option<&str>,
        ascending: bool,
        limit: Option<usize>,
    ) -> PyResult<Vec<PySnapshot>> {
        let sm = self.snapshot_manager(branch)?;
        let snapshots = execute(
            py,
            paimon::table::internal::list_snapshots(&sm, ascending, limit),
        )?;
        Ok(snapshots.into_iter().map(PySnapshot::new).collect())
    }

    /// Publish an already prepared snapshot on the table's own branch.
    #[pyo3(signature = (base_snapshot_uuid, snapshot, statistics=None))]
    fn commit_snapshot(
        &self,
        py: Python<'_>,
        base_snapshot_uuid: Option<&str>,
        snapshot: &PySnapshot,
        statistics: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        self.require_unpinned_commit()?;
        let statistics = statistics
            .map(crate::catalog::records)
            .transpose()?
            .unwrap_or_default();
        let snapshot = snapshot.prepared(py)?;
        execute(
            py,
            self.native()?
                .commit_snapshot(base_snapshot_uuid, &snapshot, &statistics),
        )
    }

    fn rollback_to(&self, py: Python<'_>, instant: &PyInstant) -> PyResult<()> {
        execute(py, self.native()?.rollback_to(&instant.inner))
    }

    fn rollback_to_timestamp(&self, py: Python<'_>, timestamp_millis: i64) -> PyResult<()> {
        execute(py, self.native()?.rollback_to_timestamp(timestamp_millis))
    }

    fn tag_exists(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        execute(py, self.native()?.tag_manager().tag_exists(name))
    }

    fn get_tag(&self, py: Python<'_>, name: &str) -> PyResult<Option<Py<PyTag>>> {
        execute(py, self.native()?.tag_manager().get_with_raw_metadata(name))?
            .map(|metadata| PyTag::new(py, name.to_owned(), metadata))
            .transpose()
    }

    /// Return all tag fields, including the local timestamp and fractional retention.
    fn get_tag_json(&self, py: Python<'_>, name: &str) -> PyResult<Option<String>> {
        execute(py, self.native()?.tag_manager().read_tag_file(name))?
            .map(|bytes| {
                std::str::from_utf8(&bytes)
                    .map(str::to_owned)
                    .map_err(|err| PyValueError::new_err(format!("Invalid tag metadata: {err}")))
            })
            .transpose()
    }

    /// Read the tag names without fetching each snapshot file.
    fn list_tag_names(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        execute(py, self.native()?.tag_manager().list_all_names())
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
        crate::tag::validate_retention(time_retained)?;
        let snapshot = snapshot.map(|s| s.prepared(py)).transpose()?;
        let table = self.native()?;
        let manager = table.tag_manager();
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
            let snapshot = Self::tag_snapshot(table, snapshot_id, snapshot).await?;
            manager
                .create_with_retention(name, &snapshot, time_retained)
                .await
        })
    }

    #[pyo3(signature = (name, snapshot_id=None, time_retained=None, *, snapshot=None))]
    pub(crate) fn replace_tag(
        &self,
        py: Python<'_>,
        name: &str,
        snapshot_id: Option<i64>,
        time_retained: Option<&str>,
        snapshot: Option<&PySnapshot>,
    ) -> PyResult<()> {
        crate::tag::validate_retention(time_retained)?;
        let snapshot = snapshot.map(|s| s.prepared(py)).transpose()?;
        let table = self.native()?;
        let manager = table.tag_manager();
        execute(py, async {
            let snapshot = Self::tag_snapshot(table, snapshot_id, snapshot).await?;
            manager.replace(name, &snapshot, time_retained).await
        })
    }

    fn delete_tag(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        let manager = self.native()?.tag_manager();
        execute(py, async {
            if !manager.tag_exists(name).await? {
                return Ok(false);
            }
            manager.delete(name).await?;
            Ok(true)
        })
    }

    pub(crate) fn rename_tag(&self, py: Python<'_>, source: &str, target: &str) -> PyResult<()> {
        let manager = self.native()?.tag_manager();
        execute(py, manager.rename(source, target))
    }

    #[pyo3(signature = (name, from_tag=None, *, ignore_if_exists=false))]
    fn create_branch(
        &self,
        py: Python<'_>,
        name: &str,
        from_tag: Option<&str>,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        if name.trim().is_empty() {
            return Err(PyValueError::new_err("Branch name is blank."));
        }
        if from_tag.is_none() {
            self.require_branch_head()?;
        }
        if let Some(owner) = self.branch_catalog()? {
            paimon::table::BranchManager::validate_branch_name(name).map_err(to_py_err)?;
            let id = self.branch_identifier()?;
            return execute(py, async {
                if ignore_if_exists
                    && owner
                        .catalog
                        .list_branches(&id)
                        .await?
                        .iter()
                        .any(|s| s == name)
                {
                    return Ok(());
                }
                match owner.catalog.create_branch(&id, name, from_tag).await {
                    Err(paimon::Error::BranchAlreadyExist { .. }) if ignore_if_exists => Ok(()),
                    result => result,
                }
            });
        }
        execute(
            py,
            paimon::table::internal::create_branch(
                self.native()?,
                name,
                from_tag,
                ignore_if_exists,
            ),
        )
    }

    pub(crate) fn rename_branch(&self, py: Python<'_>, source: &str, target: &str) -> PyResult<()> {
        if self.branch_catalog()?.is_some() {
            return Err(PyNotImplementedError::new_err(
                "Only the filesystem catalog supports rename_branch.",
            ));
        }
        let branches = self
            .native()?
            .filesystem_branch_manager()
            .map_err(to_py_err)?;
        execute(py, branches.rename_branch(source, target))
    }

    fn list_branches(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        if let Some(owner) = self.branch_catalog()? {
            return execute(py, owner.catalog.list_branches(&self.branch_identifier()?));
        }
        let branches = self
            .native()?
            .filesystem_branch_manager()
            .map_err(to_py_err)?;
        execute(py, branches.list_all())
    }

    fn branch_exists(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        if self.branch_catalog()?.is_some() {
            return Ok(self.list_branches(py)?.iter().any(|s| s == name));
        }
        let branches = self
            .native()?
            .filesystem_branch_manager()
            .map_err(to_py_err)?;
        execute(py, branches.branch_exists(name))
    }

    fn drop_branch(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        if let Some(owner) = self.branch_catalog()? {
            paimon::table::BranchManager::ensure_branch_deletable(
                self.table_schema().options(),
                name,
            )
            .map_err(to_py_err)?;
            return execute(
                py,
                owner.catalog.drop_branch(&self.branch_identifier()?, name),
            );
        }
        execute(py, self.native()?.drop_branch(name))
    }

    fn fast_forward(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        self.require_branch_head()?;
        if let Some(owner) = self.branch_catalog()? {
            paimon::table::BranchManager::validate_existing_branch_name(name).map_err(to_py_err)?;
            if name == self.branch() {
                return Err(PyValueError::new_err(format!(
                    "Cannot fast-forward from the current branch '{name}'"
                )));
            }
            return owner.fast_forward_table(py, &self.branch_identifier()?, name);
        }
        execute(py, self.native()?.fast_forward_from_filesystem(name))
    }

    fn list_tags(&self, py: Python<'_>) -> PyResult<Vec<Py<PyTag>>> {
        let tm = self.native()?.tag_manager();
        let tags = execute(py, tm.list_all_with_raw_metadata())?;
        tags.into_iter()
            .map(|(name, metadata)| PyTag::new(py, name, metadata))
            .collect()
    }

    fn list_partitions(&self) -> PyResult<Vec<HashMap<String, String>>> {
        let stats = runtime()
            .block_on(self.native()?.partition_stats())
            .map_err(to_py_err)?;
        Ok(stats.into_iter().map(|s| s.partition).collect())
    }

    fn partition_stats(&self) -> PyResult<Vec<PyPartitionStat>> {
        let stats = runtime()
            .block_on(self.native()?.partition_stats())
            .map_err(to_py_err)?;
        Ok(stats.into_iter().map(PyPartitionStat::from).collect())
    }
}
