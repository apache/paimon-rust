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
use crate::commit_callback::PyManifestEntry;
use crate::error::to_py_err;
use crate::partition::PyPartitionStat;
use crate::read::{read_row_ranges, PyReadBuilder, PySplit};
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
    source: TableSource,
    write_table: PyOnceLock<Arc<paimon::table::Table>>,
    pub(crate) origin: Arc<Origin>,
}

pub(crate) mod metadata;
use metadata::{convert, Factory};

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
    factory: Factory,
    changes_encoder: Factory,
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
            factory: self.factory.clone(),
            changes_encoder: self.changes_encoder.clone(),
            read_only: self.read_only,
            table: self.table.clone(),
            origin: self.origin.clone(),
        })
    }

    fn schema(&self, py: Python<'_>, schema_id: i64) -> PyResult<Option<PyTableSchema>> {
        Ok(execute(py, self.inner.schema_if_exists(schema_id))?
            .map(|s| PyTableSchema::new(Arc::unwrap_or_clone(s))))
    }

    fn _to_schema_path(&self, schema_id: i64) -> String {
        self.inner.schema_path(schema_id)
    }

    fn get_schema(&self, py: Python<'_>, schema_id: i64) -> PyResult<Py<PyAny>> {
        convert(py, &self.factory, self.schema(py, schema_id)?)
    }

    fn latest(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let schema =
            execute(py, self.inner.latest())?.map(|s| PyTableSchema::new(Arc::unwrap_or_clone(s)));
        convert(py, &self.factory, schema)
    }

    fn list_all_ids(&self, py: Python<'_>) -> PyResult<Vec<i64>> {
        execute(py, self.inner.list_all_ids())
    }

    fn earliest_creation_time(&self, py: Python<'_>) -> PyResult<i64> {
        execute(py, self.inner.earliest_creation_time())
    }

    #[pyo3(signature = (limit=None))]
    fn list_all(&self, py: Python<'_>, limit: Option<isize>) -> PyResult<Vec<Py<PyAny>>> {
        let limit = limit.map(|n| n.max(0) as usize);
        execute(
            py,
            self.inner.list_all_with_limit(limit.unwrap_or(usize::MAX)),
        )?
        .into_iter()
        .map(|s| {
            convert(
                py,
                &self.factory,
                PyTableSchema::new(Arc::unwrap_or_clone(s)),
            )
        })
        .collect()
    }

    fn commit_changes(
        &self,
        py: Python<'_>,
        changes_json: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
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
        let json = convert(py, &self.changes_encoder, changes_json)?;
        let changes = crate::catalog::decode(&json.extract::<String>(py)?)?;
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
            return convert(
                py,
                &self.factory,
                PyTableSchema::new(execute(py, catalog.get_table(&id))?.schema().clone()),
            );
        }
        let schema = execute(py, self.inner.commit_changes(changes))?;
        convert(
            py,
            &self.factory,
            PyTableSchema::new(Arc::unwrap_or_clone(schema)),
        )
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
        Ok(Self::from_native(Arc::new(table), self.origin.clone()))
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

    fn state(&self) -> (TableState, Option<TableView>) {
        let table = match &self.source {
            TableSource::Metadata(metadata) => {
                return (TableState::Rest((**metadata).clone(), None), None)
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
        (state, Some(TableView::capture(table)))
    }

    fn from_state(
        py: Python<'_>,
        (state, view): (TableState, Option<TableView>),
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
        if let (TableSource::Native(table), Some(view)) = (&mut result.source, view) {
            view.apply(Arc::make_mut(table));
        }
        Ok(result)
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

    fn require_branch_head(&self) -> PyResult<()> {
        let table = self.native()?;
        if table.is_time_traveled() || table.schema().core_options().has_time_travel_selector() {
            return Err(PyValueError::new_err(
                "Cannot operate on the branch head through a historical table",
            ));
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
        snapshot: Option<&PySnapshot>,
    ) -> paimon::Result<paimon::spec::Snapshot> {
        match (snapshot_id, snapshot) {
            (Some(_), Some(_)) => Err(paimon::Error::DataInvalid {
                message: "Specify only one of snapshot and snapshot_id".into(),
                source: None,
            }),
            (_, Some(snapshot)) => Ok(snapshot.inner.clone()),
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

    /// Java Table.copy: apply dynamic options and resolve the selected schema.
    fn copy(&self, py: Python<'_>, options: HashMap<String, Option<String>>) -> PyResult<Self> {
        let inner = self.native()?;
        let table = py
            .detach(|| {
                runtime().block_on(paimon::table::internal::copy_with_dynamic_options(
                    inner, options,
                ))
            })
            .map_err(copy_error)?;
        self.with_table(table)
    }

    /// Keep the resolved schema when editing scan options.
    fn copy_without_time_travel(
        &self,
        py: Python<'_>,
        options: HashMap<String, Option<String>>,
    ) -> PyResult<Self> {
        let inner = self.native()?;
        let table = py
            .detach(|| {
                runtime().block_on(paimon::table::internal::copy_without_time_travel(
                    inner, options,
                ))
            })
            .map_err(copy_error)?;
        self.with_table(table)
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

    /// Get a version through the table's schema cache.
    #[pyo3(signature = (*, factory=None, changes_encoder=None, read_only=false))]
    fn schema_manager(
        &self,
        factory: Option<Py<PyAny>>,
        changes_encoder: Option<Py<PyAny>>,
        read_only: bool,
    ) -> PyResult<PySchemaManager> {
        let table = self.native()?.clone();
        Ok(PySchemaManager {
            inner: table.schema_manager().clone(),
            factory: factory.map(Arc::new),
            changes_encoder: changes_encoder.map(Arc::new),
            read_only,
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
        match options {
            Some(dict) if !dict.is_empty() => {
                let opts = crate::read::extract_options(dict)?;
                let table = Arc::clone(self.native()?);
                let origin = self.origin.clone();
                py.detach(|| PyReadBuilder::from_options(table, origin, opts))
            }
            _ => Ok(PyReadBuilder::with_origin(
                Arc::clone(self.native()?),
                self.origin.clone(),
            )),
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
            paimon::table::internal::read_manifest_list(self.native()?, name, size),
        )?
        .into_iter()
        .map(crate::manifest::PyManifestFile)
        .collect())
    }

    #[pyo3(signature = (name, *, drop_stats=false))]
    fn read_manifest(
        &self,
        py: Python<'_>,
        name: &str,
        drop_stats: bool,
    ) -> PyResult<Vec<PyManifestEntry>> {
        let table = self.native()?;
        execute(py, async {
            let entries =
                paimon::table::internal::read_manifest(table, name, None, drop_stats).await?;
            crate::commit_callback::manifest_entries(table, entries).await
        })
    }

    fn data_file_paths(
        &self,
        py: Python<'_>,
        entries: Vec<Py<PyManifestEntry>>,
    ) -> PyResult<Vec<String>> {
        let table = self.native()?;
        py.detach(|| table.data_file_paths(entries.iter().map(|entry| &entry.get().inner)))
            .map_err(to_py_err)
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

    #[pyo3(signature = (partition, bucket, *, relative=false))]
    fn bucket_path(&self, partition: &[u8], bucket: i32, relative: bool) -> PyResult<String> {
        paimon::table::internal::bucket_path(self.native()?, partition, bucket, relative)
            .map_err(to_py_err)
    }

    fn partition_spec(&self, partition: &[u8]) -> PyResult<Vec<(String, String)>> {
        paimon::table::internal::partition_spec(self.native()?, partition).map_err(to_py_err)
    }

    #[pyo3(signature = (snapshot, *, drop_stats=false))]
    fn read_snapshot_entries(
        &self,
        py: Python<'_>,
        snapshot: &PySnapshot,
        drop_stats: bool,
    ) -> PyResult<Vec<PyManifestEntry>> {
        let table = self.native()?;
        execute(py, async {
            let entries =
                paimon::table::internal::read_snapshot_entries(table, &snapshot.inner, drop_stats)
                    .await?;
            crate::commit_callback::manifest_entries(table, entries).await
        })
    }

    fn read_index_manifest(&self, py: Python<'_>, name: &str) -> PyResult<Vec<IndexEntry>> {
        Ok(execute(
            py,
            paimon::table::internal::read_index_manifest(self.native()?, name),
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
            inner: self.native()?.new_system_read(name).map_err(to_py_err)?,
        })
    }

    fn _new_system_read_with_catalog_location(
        &self,
        name: &str,
        catalog_location: &str,
    ) -> PyResult<crate::system_table::PySystemRead> {
        Ok(crate::system_table::PySystemRead {
            inner: paimon::table::internal::new_system_read_with_catalog_location(
                self.native()?,
                name,
                catalog_location,
            )
            .map_err(to_py_err)?,
        })
    }

    fn new_full_text_search_builder(
        &self,
    ) -> PyResult<crate::full_text_search::PyFullTextSearchBuilder> {
        Ok(crate::full_text_search::PyFullTextSearchBuilder::new(
            Arc::clone(self.native()?),
            self.origin.clone(),
        ))
    }

    fn new_hybrid_search_builder(&self) -> PyResult<crate::hybrid_search::PyHybridSearchBuilder> {
        Ok(crate::hybrid_search::PyHybridSearchBuilder::new(
            Arc::clone(self.native()?),
            self.origin.clone(),
        ))
    }

    fn new_vector_search_builder(&self) -> PyResult<crate::vector_search::PyVectorSearchBuilder> {
        Ok(crate::vector_search::PyVectorSearchBuilder::new(
            Arc::clone(self.native()?),
            self.origin.clone(),
        ))
    }

    fn new_batch_vector_search_builder(
        &self,
    ) -> PyResult<crate::vector_search::PyBatchVectorSearchBuilder> {
        Ok(crate::vector_search::PyBatchVectorSearchBuilder::new(
            Arc::clone(self.native()?),
            self.origin.clone(),
        ))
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

    fn branch_manager(slf: &Bound<'_, Self>) -> metadata::PyBranchManager {
        metadata::PyBranchManager(slf.clone().unbind())
    }

    #[pyo3(name="snapshot_manager", signature = (*, factory=None))]
    fn py_snapshot_manager(
        &self,
        factory: Option<Py<PyAny>>,
    ) -> PyResult<metadata::PySnapshotManager> {
        let table = self.native()?;
        Ok(metadata::PySnapshotManager {
            branch: table.branch().to_owned(),
            inner: table.snapshot_manager(),
            table: table.clone(),
            factory: factory.map(Arc::new),
        })
    }

    #[pyo3(signature = (*, snapshot_encoder=None, statistics_encoder=None))]
    fn new_snapshot_commit(
        slf: &Bound<'_, Self>,
        snapshot_encoder: Option<Py<PyAny>>,
        statistics_encoder: Option<Py<PyAny>>,
    ) -> metadata::PySnapshotCommit {
        metadata::PySnapshotCommit {
            table: slf.clone().unbind(),
            snapshot_encoder: snapshot_encoder.map(Arc::new),
            statistics_encoder: statistics_encoder.map(Arc::new),
        }
    }

    #[pyo3(signature = (*, factory=None, snapshot_encoder=None, retention_validator=None))]
    fn tag_manager(
        slf: &Bound<'_, Self>,
        factory: Option<Py<PyAny>>,
        snapshot_encoder: Option<Py<PyAny>>,
        retention_validator: Option<Py<PyAny>>,
    ) -> metadata::PyTagManager {
        metadata::PyTagManager {
            table: slf.clone().unbind(),
            factory: factory.map(Arc::new),
            snapshot_encoder: snapshot_encoder.map(Arc::new),
            retention_validator: retention_validator.map(Arc::new),
        }
    }

    #[pyo3(signature = (*, factory=None, snapshot_encoder=None))]
    fn changelog_manager(
        &self,
        factory: Option<Py<PyAny>>,
        snapshot_encoder: Option<Py<PyAny>>,
    ) -> PyResult<crate::changelog::PyChangelogManager> {
        Ok(crate::changelog::PyChangelogManager {
            inner: self.native()?.changelog_manager(),
            branch: self.branch().to_owned(),
            factory: factory.map(Arc::new),
            snapshot_encoder: snapshot_encoder.map(Arc::new),
        })
    }

    #[pyo3(signature = (*, branch=None, factory=None))]
    fn consumer_manager(
        &self,
        branch: Option<&str>,
        factory: Option<Py<PyAny>>,
    ) -> PyResult<crate::consumer::PyConsumerManager> {
        let inner = paimon::table::internal::consumer_manager_for_branch(self.native()?, branch)
            .map_err(to_py_err)?;
        Ok(crate::consumer::PyConsumerManager {
            table: self.native()?.clone(),
            inner,
            factory: factory.map(Arc::new),
        })
    }

    fn new_compact_builder(&self) -> PyResult<crate::compact::PyCompactBuilder> {
        Ok(crate::compact::PyCompactBuilder::new(Arc::clone(
            self.native()?,
        )))
    }

    fn new_stream_scan(&self) -> PyResult<crate::read::PyStreamTableScan> {
        PyReadBuilder::with_origin(Arc::clone(self.native()?), self.origin.clone())
            .new_stream_scan()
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
    #[pyo3(signature = (base_snapshot_uuid, snapshot, statistics_json="[]"))]
    fn commit_snapshot(
        &self,
        py: Python<'_>,
        base_snapshot_uuid: Option<&str>,
        snapshot: &PySnapshot,
        statistics_json: &str,
    ) -> PyResult<bool> {
        let statistics: Vec<paimon::spec::PartitionStatistics> =
            crate::catalog::decode(statistics_json)?;
        execute(
            py,
            self.native()?
                .commit_snapshot(base_snapshot_uuid, &snapshot.inner, &statistics),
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

    fn list_tags(&self) -> PyResult<Vec<PyTag>> {
        let tm = self.native()?.tag_manager();
        let tags = runtime().block_on(tm.list_all()).map_err(to_py_err)?;
        Ok(tags
            .into_iter()
            .map(|(name, snap)| PyTag::new(name, snap.id()))
            .collect())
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
