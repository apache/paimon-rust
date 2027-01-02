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

//! Python catalog bindings. All tables loaded here share the core catalog's resources.

mod function;
mod management;
mod metadata;

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;

use datafusion::catalog::CatalogProvider;
use datafusion_ffi::catalog_provider::FFI_CatalogProvider;
use datafusion_ffi::proto::logical_extension_codec::FFI_LogicalExtensionCodec;
use paimon::api::rest_api::RESTApi;
use paimon::api::PagedList;
use paimon::catalog::{FileSystemCatalog, HiveCatalog, Identifier, ParsedObjectName, RESTCatalog};
use paimon::spec::{Schema, SchemaChange};
use paimon::table::{RESTEnv, RestTableMetadata};
use paimon::{Catalog, CatalogFactory, Options};
use paimon_datafusion::runtime::runtime;
use paimon_datafusion::PaimonCatalogProvider;
use pyo3::exceptions::{PyNotImplementedError, PyOverflowError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyTuple};
use serde::{de::DeserializeOwned, Serialize};

use crate::catalog_version::{PyGetTagResponse, PyInstant, PyTableSnapshot};
use crate::context::{complete_rest_storage_options, complete_storage_options};
use crate::error::{to_catalog_py_err, to_py_err};
use crate::file_io::{local_path, same_relative_path};
use crate::read::PyTableQueryAuthResult;
use crate::table::{file_uri_path, resolve_table_path, PyTable};
use function::*;
use management::*;
use metadata::*;

type Properties = HashMap<String, String>;
type Page<T> = (Vec<T>, Option<String>);
type StringPage = Page<String>;

pub(crate) fn execute<T: Send>(
    py: Python<'_>,
    task: impl Future<Output = paimon::Result<T>> + Send,
) -> PyResult<T> {
    py.detach(|| runtime().block_on(task))
        .map_err(to_catalog_py_err)
}

pub(crate) fn decode<T: DeserializeOwned>(value: &str) -> PyResult<T> {
    serde_json::from_str(value).map_err(|err| PyValueError::new_err(err.to_string()))
}

/// Accept the SDK's existing JSON input and structured records from Python callers.
pub(crate) fn records<T: DeserializeOwned>(values: &Bound<'_, PyAny>) -> PyResult<Vec<T>> {
    if let Ok(json) = values.cast::<pyo3::types::PyString>() {
        return decode(json.to_str()?);
    }
    values
        .try_iter()?
        .map(|item| {
            let item = item?;
            let data = if item.is_instance_of::<pyo3::types::PyDict>() {
                item
            } else {
                item.call_method0("to_dict")?
            };
            pythonize::depythonize(&data).map_err(|err| PyValueError::new_err(err.to_string()))
        })
        .collect()
}

pub(crate) fn encode(value: &impl Serialize) -> PyResult<String> {
    serde_json::to_string(value).map_err(|err| PyValueError::new_err(err.to_string()))
}

pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PaimonCatalog>()?;
    m.add_class::<PyFunctionFileResource>()?;
    m.add_class::<PyFunctionDefinition>()?;
    m.add_class::<PyFunction>()?;
    m.add_class::<PyFunctionChange>()?;
    m.add_class::<PyResourceType>()?;
    m.add_class::<PyPolicyType>()?;
    m.add_class::<PyPermissionResource>()?;
    m.add_class::<PyPermissionColumns>()?;
    m.add_class::<PyPermissionAssignment>()?;
    m.add_class::<PyListPermissionsRequest>()?;
    m.add_class::<PyRowFilter>()?;
    m.add_class::<PyColumnMask>()?;
    m.add_class::<PyDataPolicy>()?;
    m.add_class::<PyListPoliciesRequest>()?;
    m.add_class::<PyIdentifier>()?;
    m.add_class::<PyPartition>()?;
    m.add_class::<PyModelField>()?;
    m.add_class::<PyProviderModelDefinition>()?;
    m.add_class::<PyModel>()?;
    m.add_class::<PySemanticViewDefinition>()?;
    m.add_class::<PySemanticView>()?;
    Ok(())
}

fn map_page<T, U>(page: PagedList<T>, wrap: impl FnMut(T) -> U) -> Page<U> {
    (
        page.elements.into_iter().map(wrap).collect(),
        page.next_page_token,
    )
}

// PyPaimon leaves the page size to the server for non-positive limits.
fn function_page_limit(max_results: Option<i64>) -> PyResult<Option<u32>> {
    max_results
        .filter(|&limit| limit > 0)
        .map(u32::try_from)
        .transpose()
        .map_err(|_| PyOverflowError::new_err("max_results exceeds the unsigned 32-bit range"))
}

// The parent is already a URI, but catalog identifiers are literal path components.
fn append_path(parent: &str, child: &str) -> String {
    if parent.starts_with("file:") {
        const ESCAPES: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
            .remove(b'/')
            .remove(b'-')
            .remove(b'.')
            .remove(b'_')
            .remove(b'~');
        // Keep the empty authority in file:/// when joining at the filesystem root.
        let parent = match parent.trim_end_matches('/') {
            "file:" if parent.starts_with("file://") => "file://",
            path => path,
        };
        format!(
            "{parent}/{}",
            percent_encoding::utf8_percent_encode(child, ESCAPES)
        )
    } else {
        format!("{}/{child}", parent.trim_end_matches('/'))
    }
}

impl PaimonCatalog {
    pub(crate) fn fast_forward_table(
        &self,
        py: Python<'_>,
        identifier: &Identifier,
        branch_name: &str,
    ) -> PyResult<()> {
        if self.as_rest().is_none() {
            self.validate_fallback_branch()?;
        }
        py.detach(|| runtime().block_on(self.catalog.fast_forward(identifier, branch_name)))
            .map_err(to_catalog_py_err)
    }

    fn from_catalog(catalog: Arc<dyn Catalog>, options: Properties) -> Self {
        let provider = Arc::new(
            PaimonCatalogProvider::new(
                None,
                Arc::clone(&catalog),
                Default::default(),
                Default::default(),
                None,
            )
            .with_schema_force_view_types(false),
        );
        Self {
            catalog,
            provider,
            options,
        }
    }

    pub(crate) fn as_filesystem(&self) -> Option<&FileSystemCatalog> {
        self.catalog.as_any()?.downcast_ref::<FileSystemCatalog>()
    }

    fn warehouse(&self) -> PyResult<&str> {
        self.options
            .get("warehouse")
            .map(String::as_str)
            .ok_or_else(|| PyValueError::new_err("Missing catalog warehouse"))
    }

    // Keep the spelling used by get_table_path separate from the driver's absolute root.
    fn relative_warehouse(&self) -> Option<(&str, &str)> {
        let root = self.options.get("warehouse")?;
        let warehouse = self.as_filesystem()?.warehouse();
        (!root.starts_with("file:/") && root != warehouse).then_some((root, warehouse))
    }

    pub(crate) fn display_location(&self, location: &str) -> Option<String> {
        let root = self.options.get("warehouse")?;
        if !root.starts_with("file:/") || self.as_hive().is_some() {
            return None;
        }
        let warehouse = file_uri_path(root.clone()).ok()?;
        let suffix = Path::new(local_path(location))
            .strip_prefix(local_path(&warehouse))
            .ok()?;
        if suffix.as_os_str().is_empty() {
            return Some(root.to_owned());
        }
        Some(append_path(root, suffix.to_str()?))
    }

    fn validate_fallback_branch(&self) -> PyResult<()> {
        if self
            .options
            .get("scan.fallback-branch")
            .is_some_and(|value| !value.is_empty() || self.as_filesystem().is_none())
        {
            return Err(PyValueError::new_err(
                "Unsupported CoreOption scan.fallback-branch",
            ));
        }
        Ok(())
    }

    pub(crate) fn hive_for_scan(&self) -> PyResult<Option<&HiveCatalog>> {
        let hive = self.as_hive();
        if hive.is_some() {
            validate_hive_scan(&self.options)?;
        }
        Ok(hive)
    }

    pub(crate) fn as_hive(&self) -> Option<&HiveCatalog> {
        self.catalog.as_any()?.downcast_ref::<HiveCatalog>()
    }

    #[cfg(feature = "jdbc")]
    pub(crate) fn as_jdbc(&self) -> Option<&paimon::JdbcCatalog> {
        self.catalog.as_any()?.downcast_ref::<paimon::JdbcCatalog>()
    }

    fn as_rest(&self) -> Option<&RESTCatalog> {
        self.catalog.as_any()?.downcast_ref::<RESTCatalog>()
    }

    fn require_filesystem(&self, operation: &str) -> PyResult<()> {
        if self.as_filesystem().is_none() {
            return Err(PyNotImplementedError::new_err(format!(
                "Only the filesystem catalog supports {operation}."
            )));
        }
        Ok(())
    }

    fn lists_partitions_in_schema_order(&self) -> bool {
        #[cfg(feature = "jdbc")]
        if self.as_jdbc().is_some() {
            return true;
        }
        self.as_filesystem().is_some()
    }

    fn rest_catalog(&self) -> PyResult<&RESTCatalog> {
        self.as_rest().ok_or_else(|| {
            PyNotImplementedError::new_err(
                "Operation not supported by this catalog. A REST catalog is required.",
            )
        })
    }

    fn rest(&self) -> PyResult<&RESTApi> {
        Ok(self.rest_catalog()?.api())
    }
}

fn build_paimon_catalog(catalog_options: Properties) -> PyResult<Arc<dyn Catalog>> {
    let mut catalog_options = complete_storage_options(catalog_options);
    let kind = match catalog_options.get("metastore").map(String::as_str) {
        None | Some("filesystem") => Some("Filesystem"),
        Some("jdbc") => Some("JDBC"),
        _ => None,
    };
    if let Some(kind) = kind {
        let warehouse = catalog_options
            .remove("warehouse")
            .filter(|p| !p.is_empty())
            .ok_or_else(|| PyValueError::new_err(format!("{kind} catalog requires a warehouse")))?;
        catalog_options.insert("warehouse".to_owned(), file_uri_path(warehouse)?);
    }
    runtime()
        .block_on(CatalogFactory::create(Options::from_map(catalog_options)))
        .map_err(to_catalog_py_err)
}

fn ffi_logical_codec_from_pycapsule(obj: Bound<'_, PyAny>) -> PyResult<FFI_LogicalExtensionCodec> {
    let attr_name = "__datafusion_logical_extension_codec__";
    let capsule = if obj.hasattr(attr_name)? {
        obj.getattr(attr_name)?.call0()?
    } else {
        obj
    };

    let capsule = capsule.cast::<PyCapsule>()?;
    let expected_name = c"datafusion_logical_extension_codec";
    let ptr = capsule.pointer_checked(Some(expected_name))?;
    let codec = unsafe { ptr.cast::<FFI_LogicalExtensionCodec>().as_ref() };

    Ok(codec.clone())
}

/// A Paimon catalog for native table operations and DataFusion integration.
#[pyclass(name = "PaimonCatalog", module = "pypaimon_rust", frozen)]
pub struct PaimonCatalog {
    pub(crate) catalog: Arc<dyn Catalog>,
    options: Properties,
    provider: Arc<PaimonCatalogProvider>,
}

impl PyIdentifier {
    fn into_table(self) -> PyResult<Identifier> {
        parse_table_name(&self.0)?;
        Ok(self.0)
    }
}

fn parse_table_name(identifier: &Identifier) -> PyResult<ParsedObjectName> {
    let parsed = identifier.parsed_object_name().map_err(to_py_err)?;
    if parsed.system_table().is_some() {
        return Err(PyValueError::new_err(
            "Catalog table operations do not support system-table identifiers",
        ));
    }
    Ok(parsed)
}

pub(crate) fn validate_hive_scan(options: &Properties) -> PyResult<()> {
    for key in ["scan.primary-branch", "scan.fallback-branch"] {
        if options.get(key).is_some_and(|value| !value.is_empty()) {
            return Err(PyValueError::new_err(format!(
                "Unsupported Hive scan option: {key}"
            )));
        }
    }
    Ok(())
}

// Resolved tables take a physical identifier and a separate metadata branch.
pub(crate) fn resolved_table_identifier(
    identifier: &Identifier,
    branch: Option<&str>,
) -> PyResult<(Identifier, String)> {
    let parsed = parse_table_name(identifier)?;
    if let (Some(suffix), Some(explicit)) = (parsed.branch(), branch) {
        if suffix != explicit {
            return Err(PyValueError::new_err(format!(
                "Branch '{explicit}' conflicts with identifier branch '{suffix}'"
            )));
        }
    }
    Ok((
        Identifier::new(identifier.database(), parsed.table()),
        branch.unwrap_or(parsed.branch_or_default()).to_owned(),
    ))
}

#[pymethods]
impl PaimonCatalog {
    /// Create a Paimon catalog that can be registered into a DataFusion session.
    #[new]
    fn new(py: Python<'_>, catalog_options: Properties) -> PyResult<Self> {
        let catalog = py.detach(|| build_paimon_catalog(catalog_options.clone()))?;
        let options = catalog
            .as_any()
            .and_then(|c| c.downcast_ref::<RESTCatalog>())
            .map(|rest| rest.options().to_map().clone())
            .unwrap_or(catalog_options);
        Ok(Self::from_catalog(catalog, options))
    }

    // Pickle memoizes this loader across tables. Workers open one client from the
    // merged options, without another config request or inherited runtime handles.
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, Py<PyTuple>)> {
        let catalog = slf.get();
        let py = slf.py();
        let options = catalog.options.clone();
        if let Some((_, warehouse)) = catalog.relative_warehouse() {
            return Ok((
                slf.get_type().getattr("_restore_filesystem")?.unbind(),
                (options, warehouse).into_pyobject(py)?.unbind(),
            ));
        }
        Ok((
            slf.get_type().getattr("_from_options")?.unbind(),
            (options,).into_pyobject(py)?.unbind(),
        ))
    }

    #[staticmethod]
    fn _restore_filesystem(
        py: Python<'_>,
        options: Properties,
        warehouse: String,
    ) -> PyResult<Self> {
        let mut resolved = options.clone();
        resolved.insert("warehouse".into(), warehouse);
        let catalog = py.detach(|| build_paimon_catalog(resolved))?;
        Ok(Self::from_catalog(catalog, options))
    }

    #[staticmethod]
    pub(crate) fn _from_options(py: Python<'_>, options: Properties) -> PyResult<Self> {
        if options.get("metastore").map(String::as_str) != Some("rest") {
            return Self::new(py, options);
        }
        py.detach(|| {
            let options = Options::from_map(complete_rest_storage_options(options));
            let rest = runtime()
                .block_on(RESTCatalog::new(options, false))
                .map_err(to_catalog_py_err)?;
            let options = rest.options().clone();
            let catalog = paimon::catalog::CachingCatalog::wrap(Arc::new(rest), &options)
                .map_err(to_catalog_py_err)?;
            Ok(Self::from_catalog(catalog, options.to_map().clone()))
        })
    }

    /// Effective catalog properties, including any server defaults and overrides.
    fn options(&self) -> Properties {
        self.options.clone()
    }

    fn supports_version_management(&self) -> bool {
        self.as_rest().is_some()
    }

    fn get_database_path(&self, py: Python<'_>, name: &str) -> PyResult<String> {
        if let Some(hive) = self.as_hive() {
            let database = execute(py, hive.get_database(name))?;
            if let Some(location) = database
                .options
                .get(paimon::catalog::DB_LOCATION_PROP)
                .filter(|s| !s.is_empty())
            {
                return Ok(location.clone());
            }
        }
        Ok(append_path(
            self.warehouse()?,
            &format!("{name}{}", paimon::catalog::DB_SUFFIX),
        ))
    }

    fn get_table_path(&self, py: Python<'_>, identifier: PyIdentifier) -> PyResult<String> {
        let id = identifier.0;
        let name = id.parsed_object_name().map_err(to_py_err)?;
        if let Some(hive) = self.as_hive() {
            let table = id
                .with_branch(name.branch_or_default())
                .map_err(to_py_err)?;
            return Ok(execute(py, hive.get_table(&table))?.location().to_owned());
        }
        Ok(append_path(
            &self.get_database_path(py, id.database())?,
            name.table(),
        ))
    }

    /// Export this catalog as a DataFusion catalog provider PyCapsule.
    fn __datafusion_catalog_provider__<'py>(
        &self,
        py: Python<'py>,
        session: Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let name = cr"datafusion_catalog_provider";
        let provider = Arc::clone(&self.provider) as Arc<dyn CatalogProvider + Send>;
        let codec = ffi_logical_codec_from_pycapsule(session)?;
        let provider = FFI_CatalogProvider::new_with_ffi_codec(provider, Some(runtime()), codec);
        PyCapsule::new_with_value(py, provider, name)
    }

    /// List all databases in this catalog.
    fn list_databases(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let catalog = Arc::clone(&self.catalog);
        py.detach(|| {
            runtime()
                .block_on(catalog.list_databases())
                .map_err(to_catalog_py_err)
        })
    }

    /// List all tables in the given database.
    fn list_tables(&self, py: Python<'_>, database_name: &str) -> PyResult<Vec<String>> {
        let catalog = Arc::clone(&self.catalog);
        let database_name = database_name.to_string();
        py.detach(|| {
            runtime()
                .block_on(catalog.list_tables(&database_name))
                .map_err(to_catalog_py_err)
        })
    }

    /// Get a table by "db.table" or a (database, table) tuple.
    /// Tuple components preserve dots; the table can include a branch suffix.
    fn get_table(slf: Py<Self>, py: Python<'_>, identifier: PyIdentifier) -> PyResult<PyTable> {
        let id = identifier.into_table()?;
        if let Some(rest) = slf.get().as_rest() {
            let response = execute(py, RESTEnv::fetch_table_response(&id, rest.api()))?;
            let metadata =
                RestTableMetadata::from_response(&id, response).map_err(to_catalog_py_err)?;
            return PyTable::from_rest(py, slf, metadata, None);
        }
        let catalog = slf.get();
        let hive = catalog.hive_for_scan()?;
        if hive.is_none() {
            catalog.validate_fallback_branch()?;
        }
        let table = execute(py, catalog.catalog.get_table(&id))?;
        if hive.is_some() {
            validate_hive_scan(table.schema().options())?;
        }
        Ok(PyTable::from_catalog(table, slf))
    }

    /// Warehouse storage shared by file-backed catalogs.
    fn file_io(&self) -> PyResult<crate::file_io::PyFileIO> {
        if let Some(fs) = self.as_filesystem() {
            return Ok(crate::file_io::PyFileIO::for_catalog(
                fs.file_io(),
                fs.warehouse(),
                self.warehouse()?,
            ));
        }
        #[cfg(feature = "jdbc")]
        if let Some(jdbc) = self.as_jdbc() {
            let warehouse = self.warehouse()?;
            return Ok(crate::file_io::PyFileIO::for_catalog(
                jdbc.file_io(),
                &file_uri_path(warehouse.to_owned())?,
                warehouse,
            ));
        }
        Err(PyNotImplementedError::new_err(
            "Expected a filesystem catalog",
        ))
    }

    /// Effective options after applying REST defaults and overrides.
    fn rest_options(&self) -> PyResult<Properties> {
        Ok(self.rest_catalog()?.options().to_map().clone())
    }

    /// Resolve by UUID without a second lookup by name.
    fn get_table_by_id(slf: Py<Self>, py: Python<'_>, table_id: &str) -> PyResult<PyTable> {
        let response = execute(py, slf.get().rest()?.get_table_by_id(table_id))?;
        let (Some(database), Some(name)) = (&response.database, &response.name) else {
            return Err(PyValueError::new_err(
                "Table response missing database or name",
            ));
        };
        let id = Identifier::new(database, name);
        parse_table_name(&id)?;
        let metadata =
            RestTableMetadata::from_response(&id, response).map_err(to_catalog_py_err)?;
        PyTable::from_rest(py, slf, metadata, None)
    }

    /// Restore the captured schema with the catalog's storage and snapshot owner.
    #[pyo3(signature = (identifier, location, schema_json, *, branch=None))]
    fn table_from_resolved_schema(
        slf: Py<Self>,
        py: Python<'_>,
        identifier: PyIdentifier,
        location: String,
        schema_json: &str,
        branch: Option<&str>,
    ) -> PyResult<PyTable> {
        if slf.get().as_rest().is_some() || slf.get().as_hive().is_some() {
            // A FUSE mount may belong to a different source branch. Load the
            // source first, then switch branches before applying the view.
            let table = Self::get_table(slf, py, identifier)?;
            if table.location() != location {
                return Err(PyRuntimeError::new_err(
                    "Native catalog resolved a different table location",
                ));
            }
            let view = table.bind_view(py, branch, Some(schema_json))?;
            return Ok(view.unwrap_or(table));
        }
        let (id, branch) = resolved_table_identifier(&identifier.0, branch)?;
        let location = match slf.get().relative_warehouse() {
            Some((_, root))
                if same_relative_path(&location, &slf.get().get_table_path(py, identifier)?) =>
            {
                format!(
                    "{root}/{}{}/{}",
                    id.database(),
                    paimon::catalog::DB_SUFFIX,
                    id.object()
                )
            }
            _ => resolve_table_path(location)?,
        };
        PyTable::from_catalog_schema(slf, id, location, decode(schema_json)?, branch)
    }

    #[pyo3(signature = (max_results=None, page_token=None, database_name_pattern=None))]
    fn list_databases_paged(
        &self,
        py: Python<'_>,
        max_results: Option<&Bound<'_, PyAny>>,
        page_token: Option<&str>,
        database_name_pattern: Option<&str>,
    ) -> PyResult<StringPage> {
        if self.as_rest().is_none() {
            if database_name_pattern.is_some() {
                return Err(PyNotImplementedError::new_err(
                    "Filesystem catalogs do not support listing filters",
                ));
            }
            return Ok((self.list_databases(py)?, None));
        }
        let result = execute(
            py,
            self.rest_catalog()?.list_databases_paged(
                max_results.map(|limit| limit.extract()).transpose()?,
                page_token,
                database_name_pattern,
            ),
        )?;
        Ok((result.elements, result.next_page_token))
    }

    #[pyo3(signature = (name, ignore_if_exists=false, properties=None))]
    fn create_database(
        &self,
        py: Python<'_>,
        name: &str,
        ignore_if_exists: bool,
        properties: Option<Properties>,
    ) -> PyResult<()> {
        execute(
            py,
            self.catalog
                .create_database(name, ignore_if_exists, properties.unwrap_or_default()),
        )
    }

    fn get_database(&self, py: Python<'_>, name: &str) -> PyResult<Properties> {
        Ok(execute(py, self.catalog.get_database(name))?.options)
    }

    fn alter_database(
        &self,
        py: Python<'_>,
        name: &str,
        removals: Vec<String>,
        updates: Properties,
    ) -> PyResult<()> {
        #[cfg(feature = "jdbc")]
        if let Some(jdbc) = self.as_jdbc() {
            return execute(py, jdbc.alter_database(name, removals, updates));
        }
        execute(py, self.rest()?.alter_database(name, removals, updates))
    }

    #[pyo3(signature = (name, ignore_if_not_exists=false, cascade=false))]
    fn drop_database(
        &self,
        py: Python<'_>,
        name: &str,
        ignore_if_not_exists: bool,
        cascade: bool,
    ) -> PyResult<()> {
        execute(
            py,
            self.catalog
                .drop_database(name, ignore_if_not_exists, cascade),
        )
    }

    #[pyo3(signature = (database_name, max_results=None, page_token=None, table_name_pattern=None, table_type=None))]
    fn list_tables_paged(
        &self,
        py: Python<'_>,
        database_name: &str,
        max_results: Option<&Bound<'_, PyAny>>,
        page_token: Option<&str>,
        table_name_pattern: Option<&str>,
        table_type: Option<&str>,
    ) -> PyResult<StringPage> {
        if self.as_rest().is_none() {
            if table_name_pattern.is_some() || table_type.is_some() {
                return Err(PyNotImplementedError::new_err(
                    "Filesystem catalogs do not support listing filters",
                ));
            }
            return Ok((self.list_tables(py, database_name)?, None));
        }
        let result = execute(
            py,
            self.rest()?.list_tables_paged(
                database_name,
                max_results.map(|limit| limit.extract()).transpose()?,
                page_token,
                table_name_pattern,
                table_type,
            ),
        )?;
        Ok((result.elements, result.next_page_token))
    }

    #[pyo3(signature = (identifier, schema_json, ignore_if_exists=false))]
    fn create_table(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        schema_json: &str,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        let id = identifier.into_table()?;
        let schema: Schema = decode(schema_json)?;
        execute(py, self.catalog.create_table(&id, schema, ignore_if_exists))
    }

    #[pyo3(signature = (identifier, changes, ignore_if_not_exists=false))]
    fn alter_table(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        changes: &Bound<'_, PyAny>,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let id = identifier.into_table()?;
        let changes: Vec<SchemaChange> = records(changes)?;
        execute(
            py,
            self.catalog.alter_table(&id, changes, ignore_if_not_exists),
        )
    }

    #[pyo3(signature = (source, target, ignore_if_not_exists=false))]
    fn rename_table(
        &self,
        py: Python<'_>,
        source: PyIdentifier,
        target: PyIdentifier,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let source = source.into_table()?;
        let target = target.into_table()?;
        execute(
            py,
            self.catalog
                .rename_table(&source, &target, ignore_if_not_exists),
        )
    }

    #[pyo3(signature = (identifier, ignore_if_not_exists=false))]
    fn drop_table(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let id = identifier.into_table()?;
        execute(py, self.catalog.drop_table(&id, ignore_if_not_exists))
    }

    #[pyo3(signature = (identifier, partitions, ignore_if_exists=true))]
    fn create_partitions(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        partitions: Vec<Properties>,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        let id = identifier.into_table()?;
        // Java RESTApi sends the entire list in one CreatePartitionsRequest.
        execute(
            py,
            self.rest()?
                .create_partitions(&id, partitions, ignore_if_exists),
        )
    }

    fn drop_partitions(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        partitions: Vec<Properties>,
    ) -> PyResult<()> {
        let id = identifier.into_table()?;
        execute(py, self.catalog.drop_partitions(&id, partitions))
    }

    #[pyo3(signature = (identifier, max_results=None, page_token=None, partition_name_pattern=None))]
    fn list_partitions_paged(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        max_results: Option<&Bound<'_, PyAny>>,
        page_token: Option<&str>,
        partition_name_pattern: Option<&str>,
    ) -> PyResult<Page<PyPartition>> {
        let id = identifier.into_table()?;
        if self.lists_partitions_in_schema_order() {
            if partition_name_pattern.is_some() {
                return Err(PyNotImplementedError::new_err(
                    "Filesystem catalog does not support partition name patterns.",
                ));
            }
            let table = execute(py, self.catalog.load_table(&id))?;
            let partitions = execute(py, table.ordered_file_system_partitions(&id))?;
            return Ok((PyPartition::collect(py, partitions)?, None));
        }
        let max_results = max_results.map(|limit| limit.extract()).transpose()?;
        let page = if let Some(pattern) = partition_name_pattern {
            execute(
                py,
                self.rest_catalog()?.list_partitions_by_pattern(
                    &id,
                    max_results,
                    page_token,
                    Some(pattern),
                ),
            )?
        } else {
            execute(
                py,
                self.catalog
                    .list_partitions_paged(&id, max_results, page_token),
            )?
        };
        Ok((
            PyPartition::collect(py, page.elements)?,
            page.next_page_token,
        ))
    }

    fn list_partitions_by_names(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        partitions: Vec<Properties>,
    ) -> PyResult<Vec<PyPartition>> {
        let id = identifier.into_table()?;
        PyPartition::collect(
            py,
            execute(py, self.catalog.list_partitions_by_names(&id, partitions))?,
        )
    }

    #[pyo3(signature = (identifier, filter, max_results=None, page_token=None, partition_name_pattern=None))]
    fn list_partitions_by_filter_paged(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        filter: &str,
        max_results: Option<u32>,
        page_token: Option<&str>,
        partition_name_pattern: Option<&str>,
    ) -> PyResult<Page<PyPartition>> {
        let id = identifier.into_table()?;
        let page = execute(
            py,
            self.rest()?.list_partitions_by_filter_paged(
                &id,
                filter,
                max_results,
                page_token,
                partition_name_pattern,
            ),
        )?;
        Ok((
            PyPartition::collect(py, page.elements)?,
            page.next_page_token,
        ))
    }

    fn commit_snapshot(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        table_uuid: Option<&str>,
        base_snapshot_uuid: Option<&str>,
        snapshot: &crate::snapshot::PySnapshot,
        statistics: &Bound<'_, PyAny>,
    ) -> PyResult<bool> {
        let id = identifier.into_table()?;
        let snapshot = snapshot.prepared(py)?;
        let statistics = records(statistics)?;
        execute(
            py,
            self.rest()?.commit_snapshot(
                &id,
                table_uuid,
                base_snapshot_uuid,
                &snapshot,
                &statistics,
            ),
        )
    }

    #[pyo3(signature = (identifier, model, ignore_if_exists=false))]
    fn create_model(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        model: &PyModel,
        ignore_if_exists: bool,
    ) -> PyResult<PyModel> {
        let id = identifier.0;
        if id != model.identifier {
            return Err(PyValueError::new_err(
                "Model identifier must match the model metadata",
            ));
        }
        let stored = execute(
            py,
            self.rest_catalog()?
                .create_model(&id, &model.inner, ignore_if_exists),
        )?;
        Ok(PyModel::from_model(id.database(), stored))
    }

    fn get_model(&self, py: Python<'_>, identifier: PyIdentifier) -> PyResult<PyModel> {
        let id = identifier.0;
        Ok(PyModel::from_model(
            id.database(),
            execute(py, self.rest()?.get_model(&id))?,
        ))
    }

    fn list_models(&self, py: Python<'_>, database_name: &str) -> PyResult<Vec<PyModel>> {
        Ok(execute(py, self.rest()?.list_models(database_name))?
            .into_iter()
            .map(|model| PyModel::from_model(database_name, model))
            .collect())
    }

    #[pyo3(signature = (identifier, ignore_if_not_exists=false))]
    fn drop_model(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let id = identifier.0;
        execute(
            py,
            self.rest_catalog()?.drop_model(&id, ignore_if_not_exists),
        )
    }

    #[pyo3(signature = (identifier, select=None))]
    fn auth_table_query(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        select: Option<Vec<String>>,
    ) -> PyResult<PyTableQueryAuthResult> {
        let id = identifier.into_table()?;
        execute(py, self.rest()?.auth_table_query(&id, select)).map(Into::into)
    }

    /// Persistent SQL views are distinct from semantic views.
    #[pyo3(signature = (identifier, schema_json, ignore_if_exists=false))]
    fn create_view(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        schema_json: &str,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        let id = identifier.0;
        execute(
            py,
            self.catalog
                .create_view(&id, decode(schema_json)?, ignore_if_exists),
        )
    }

    #[pyo3(signature = (identifier, changes_json, ignore_if_not_exists=false))]
    fn alter_view(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        changes_json: &str,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        execute(
            py,
            self.catalog
                .alter_view(&identifier.0, decode(changes_json)?, ignore_if_not_exists),
        )
    }

    #[pyo3(signature = (source, target, ignore_if_not_exists=false))]
    fn rename_view(
        &self,
        py: Python<'_>,
        source: PyIdentifier,
        target: PyIdentifier,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        execute(
            py,
            self.catalog
                .rename_view(&source.0, &target.0, ignore_if_not_exists),
        )
    }

    fn list_views(&self, py: Python<'_>, database_name: &str) -> PyResult<Vec<String>> {
        execute(py, self.catalog.list_views(database_name))
    }

    #[pyo3(signature = (database_name, max_results=None, page_token=None, view_name_pattern=None))]
    fn list_views_paged(
        &self,
        py: Python<'_>,
        database_name: &str,
        max_results: Option<u32>,
        page_token: Option<&str>,
        view_name_pattern: Option<&str>,
    ) -> PyResult<StringPage> {
        #[cfg(feature = "jdbc")]
        if let Some(jdbc) = self.as_jdbc() {
            let page = execute(
                py,
                jdbc.list_views_paged(database_name, max_results, page_token, view_name_pattern),
            )?;
            return Ok((page.elements, page.next_page_token));
        }
        let page = execute(
            py,
            self.rest()?.list_views_paged(
                database_name,
                max_results,
                page_token,
                view_name_pattern,
            ),
        )?;
        Ok((page.elements, page.next_page_token))
    }

    fn upsert_semantic_view(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        definition: &PySemanticViewDefinition,
    ) -> PyResult<PySemanticView> {
        let id = identifier.0;
        execute(py, self.rest()?.upsert_semantic_view(&id, &definition.0)).map(PySemanticView)
    }

    fn get_semantic_view(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
    ) -> PyResult<PySemanticView> {
        let id = identifier.0;
        execute(py, self.rest()?.get_semantic_view(&id)).map(PySemanticView)
    }

    #[pyo3(signature = (database_name, max_results=None, page_token=None))]
    fn list_semantic_views_paged(
        &self,
        py: Python<'_>,
        database_name: &str,
        max_results: Option<i32>,
        page_token: Option<&str>,
    ) -> PyResult<StringPage> {
        let page = execute(
            py,
            self.rest()?
                .list_semantic_views_paged(database_name, max_results, page_token),
        )?;
        Ok((page.elements, page.next_page_token))
    }

    fn delete_semantic_view(&self, py: Python<'_>, identifier: PyIdentifier) -> PyResult<()> {
        let id = identifier.0;
        execute(py, self.rest()?.delete_semantic_view(&id))
    }

    fn get_view(&self, py: Python<'_>, identifier: PyIdentifier) -> PyResult<String> {
        let id = identifier.0;
        #[cfg(feature = "jdbc")]
        if let Some(jdbc) = self.as_jdbc() {
            let view = execute(py, jdbc.get_view(&id))?;
            return encode(&serde_json::json!({"name": view.name(), "schema": view.schema()}));
        }
        encode(&execute(py, self.rest()?.get_view(&id))?)
    }

    #[pyo3(signature = (identifier, ignore_if_not_exists=false))]
    fn drop_view(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let id = identifier.0;
        execute(py, self.catalog.drop_view(&id, ignore_if_not_exists))
    }

    fn list_functions(&self, py: Python<'_>, database_name: &str) -> PyResult<Vec<String>> {
        execute(py, self.catalog.list_functions(database_name))
    }

    #[pyo3(signature = (database_name, max_results=None, page_token=None, function_name_pattern=None))]
    fn list_functions_paged(
        &self,
        py: Python<'_>,
        database_name: &str,
        max_results: Option<i64>,
        page_token: Option<&str>,
        function_name_pattern: Option<&str>,
    ) -> PyResult<StringPage> {
        let result = execute(
            py,
            self.rest()?.list_functions_paged(
                database_name,
                function_page_limit(max_results)?,
                page_token,
                function_name_pattern,
            ),
        )?;
        Ok((result.elements, result.next_page_token))
    }

    #[pyo3(signature = (database_name_pattern=None, function_name_pattern=None, max_results=None, page_token=None))]
    fn list_functions_paged_globally(
        &self,
        py: Python<'_>,
        database_name_pattern: Option<&str>,
        function_name_pattern: Option<&str>,
        max_results: Option<i64>,
        page_token: Option<&str>,
    ) -> PyResult<Page<PyIdentifier>> {
        let page = execute(
            py,
            self.rest()?.list_functions_paged_globally(
                database_name_pattern,
                function_name_pattern,
                function_page_limit(max_results)?,
                page_token,
            ),
        )?;
        Ok(map_page(page, PyIdentifier))
    }

    #[pyo3(signature = (database_name, max_results=None, page_token=None, function_name_pattern=None))]
    fn list_function_details_paged(
        &self,
        py: Python<'_>,
        database_name: &str,
        max_results: Option<i64>,
        page_token: Option<&str>,
        function_name_pattern: Option<&str>,
    ) -> PyResult<Page<PyFunction>> {
        let page = execute(
            py,
            self.rest_catalog()?.list_function_details_paged(
                database_name,
                function_page_limit(max_results)?,
                page_token,
                function_name_pattern,
            ),
        )?;
        Ok(map_page(page, PyFunction))
    }

    #[pyo3(signature = (identifier, changes, ignore_if_not_exists=false))]
    fn alter_function(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        changes: Vec<PyFunctionChange>,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let id = identifier.0;
        execute(
            py,
            self.rest_catalog()?.alter_function(
                &id,
                changes.into_iter().map(|c| c.0).collect(),
                ignore_if_not_exists,
            ),
        )
    }

    fn get_function(&self, py: Python<'_>, identifier: PyIdentifier) -> PyResult<PyFunction> {
        let id = identifier.0;
        execute(py, self.catalog.get_function(&id)).map(PyFunction)
    }

    #[pyo3(signature = (function, ignore_if_exists=false))]
    fn create_function(
        &self,
        py: Python<'_>,
        function: &PyFunction,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        execute(
            py,
            self.catalog.create_function(&function.0, ignore_if_exists),
        )
    }

    #[pyo3(signature = (identifier, ignore_if_not_exists=false))]
    fn drop_function(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let id = identifier.0;
        execute(py, self.catalog.drop_function(&id, ignore_if_not_exists))
    }

    fn list_permissions(
        &self,
        py: Python<'_>,
        request: &PyListPermissionsRequest,
    ) -> PyResult<Page<PyPermissionAssignment>> {
        let page = execute(py, self.rest_catalog()?.list_permissions_paged(&request.0))?;
        Ok(map_page(page, PyPermissionAssignment))
    }

    fn grant_permission(
        &self,
        py: Python<'_>,
        assignment: &PyPermissionAssignment,
    ) -> PyResult<()> {
        execute(py, self.rest_catalog()?.grant_permission(&assignment.0))
    }

    fn revoke_permission(
        &self,
        py: Python<'_>,
        resource: &PyPermissionResource,
        access: &str,
        principal: &str,
    ) -> PyResult<()> {
        execute(
            py,
            self.rest_catalog()?
                .revoke_permission(&resource.0, access, principal),
        )
    }

    fn list_policies(
        &self,
        py: Python<'_>,
        request: &PyListPoliciesRequest,
    ) -> PyResult<Page<PyDataPolicy>> {
        let page = execute(py, self.rest_catalog()?.list_policies_paged(&request.0))?;
        Ok(map_page(page, PyDataPolicy))
    }

    fn create_policy(&self, py: Python<'_>, policy: &PyDataPolicy) -> PyResult<()> {
        execute(py, self.rest_catalog()?.create_policy(&policy.0))
    }

    #[pyo3(signature = (resource, policy_type, principal, column=None, ignore_if_not_exists=false))]
    fn drop_policy(
        &self,
        py: Python<'_>,
        resource: &PyPermissionResource,
        policy_type: &PyPolicyType,
        principal: &str,
        column: Option<&str>,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        execute(
            py,
            self.rest_catalog()?.drop_policy(
                &resource.0,
                policy_type.0,
                principal,
                column,
                ignore_if_not_exists,
            ),
        )
    }

    /// Create an empty branch or one initialized from a tag through the catalog.
    #[pyo3(signature = (identifier, branch_name, from_tag=None))]
    fn create_branch(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        branch_name: &str,
        from_tag: Option<&str>,
    ) -> PyResult<()> {
        let identifier = identifier.into_table()?;
        if let Some(fs) = self.as_filesystem() {
            if parse_table_name(&identifier)?.branch().is_some() {
                let source = execute(py, fs.get_table(&identifier))?;
                return execute(py, source.create_branch(branch_name, from_tag));
            }
        }
        execute(
            py,
            self.catalog
                .create_branch(&identifier, branch_name, from_tag),
        )
    }

    fn rename_branch(
        slf: Py<Self>,
        py: Python<'_>,
        identifier: PyIdentifier,
        source: &str,
        target: &str,
    ) -> PyResult<()> {
        slf.get().require_filesystem("rename_branch")?;
        Self::get_table(slf, py, identifier)?.rename_branch(py, source, target)
    }

    fn rename_tag(
        slf: Py<Self>,
        py: Python<'_>,
        identifier: PyIdentifier,
        source: &str,
        target: &str,
    ) -> PyResult<()> {
        slf.get().require_filesystem("rename_tag")?;
        Self::get_table(slf, py, identifier)?.rename_tag(py, source, target)
    }

    #[pyo3(signature = (identifier, name, snapshot_id=None, time_retained=None))]
    fn replace_tag(
        slf: Py<Self>,
        py: Python<'_>,
        identifier: PyIdentifier,
        name: &str,
        snapshot_id: Option<i64>,
        time_retained: Option<&str>,
    ) -> PyResult<()> {
        slf.get().require_filesystem("replace_tag")?;
        Self::get_table(slf, py, identifier)?.replace_tag(
            py,
            name,
            snapshot_id,
            time_retained,
            None,
        )
    }

    /// Delete branch metadata through its owning catalog.
    fn drop_branch(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        branch_name: &str,
    ) -> PyResult<()> {
        let identifier = identifier.into_table()?;
        py.detach(|| runtime().block_on(self.catalog.drop_branch(&identifier, branch_name)))
            .map_err(to_catalog_py_err)
    }

    /// Fast-forward the identifier's current branch through its owning catalog.
    fn fast_forward(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        branch_name: &str,
    ) -> PyResult<()> {
        let identifier = identifier.into_table()?;
        self.fast_forward_table(py, &identifier, branch_name)
    }

    /// List branch names in catalog order.
    fn list_branches(&self, py: Python<'_>, identifier: PyIdentifier) -> PyResult<Vec<String>> {
        let identifier = identifier.into_table()?;
        py.detach(|| runtime().block_on(self.catalog.list_branches(&identifier)))
            .map_err(to_catalog_py_err)
    }

    /// Create a tag through core catalog handling, including optional retention.
    #[pyo3(signature = (identifier, tag_name, snapshot_id=None, time_retained=None, ignore_if_exists=false))]
    fn create_tag(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
        time_retained: Option<&str>,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        crate::tag::validate_retention(time_retained)?;
        let identifier = identifier.0;
        py.detach(|| {
            runtime().block_on(self.catalog.create_tag_with_retention(
                &identifier,
                tag_name,
                snapshot_id,
                time_retained,
                ignore_if_exists,
            ))
        })
        .map_err(to_catalog_py_err)
    }

    fn get_tag(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        tag_name: &str,
    ) -> PyResult<PyGetTagResponse> {
        let identifier = identifier.0;
        let inner = py
            .detach(|| runtime().block_on(self.catalog.get_tag(&identifier, tag_name)))
            .map_err(to_catalog_py_err)?;
        Ok(PyGetTagResponse { inner })
    }

    #[pyo3(signature = (identifier, max_results=None, page_token=None, tag_name_prefix=None))]
    fn list_tags_paged(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        max_results: Option<i32>,
        page_token: Option<&str>,
        tag_name_prefix: Option<&str>,
    ) -> PyResult<(Vec<String>, Option<String>)> {
        let identifier = identifier.0;
        let page = py
            .detach(|| {
                runtime().block_on(self.catalog.list_tags_paged(
                    &identifier,
                    max_results,
                    page_token,
                    tag_name_prefix,
                ))
            })
            .map_err(to_catalog_py_err)?;
        Ok((page.elements, page.next_page_token))
    }

    fn delete_tag(&self, py: Python<'_>, identifier: PyIdentifier, tag_name: &str) -> PyResult<()> {
        let identifier = identifier.0;
        py.detach(|| runtime().block_on(self.catalog.delete_tag(&identifier, tag_name, false)))
            .map_err(to_catalog_py_err)
    }

    fn load_snapshot(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
    ) -> PyResult<Option<PyTableSnapshot>> {
        let identifier = identifier.0;
        py.detach(|| runtime().block_on(self.catalog.load_snapshot(&identifier)))
            .map(|snapshot| snapshot.map(|inner| PyTableSnapshot { inner }))
            .map_err(to_catalog_py_err)
    }

    #[pyo3(signature = (identifier, instant, from_snapshot=None, *, table_uuid=None))]
    fn rollback_to(
        &self,
        py: Python<'_>,
        identifier: PyIdentifier,
        instant: &PyInstant,
        from_snapshot: Option<i64>,
        table_uuid: Option<&str>,
    ) -> PyResult<()> {
        let identifier = identifier.0;
        py.detach(|| {
            runtime().block_on(self.catalog.rollback_to(
                &identifier,
                &instant.inner,
                from_snapshot,
                table_uuid,
            ))
        })
        .map_err(to_catalog_py_err)
    }
}
