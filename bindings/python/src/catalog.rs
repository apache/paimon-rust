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

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use datafusion::catalog::CatalogProvider;
use datafusion_ffi::catalog_provider::FFI_CatalogProvider;
use datafusion_ffi::proto::logical_extension_codec::FFI_LogicalExtensionCodec;
use paimon::api::rest_api::RESTApi;
use paimon::api::{CreateFunctionRequest, ListPermissionsRequest, ListPoliciesRequest, PagedList};
use paimon::catalog::{FileSystemCatalog, Function, Identifier, ParsedObjectName, RESTCatalog};
use paimon::spec::{Schema, SchemaChange};
use paimon::table::{RESTEnv, RestTableMetadata};
use paimon::{Catalog, CatalogFactory, Options};
use paimon_datafusion::runtime::runtime;
use paimon_datafusion::PaimonCatalogProvider;
use pyo3::exceptions::{PyNotImplementedError, PyOverflowError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use pythonize::{depythonize, pythonize};
use serde::{de::DeserializeOwned, Serialize};

use crate::catalog_version::{PyGetTagResponse, PyInstant, PyTableSnapshot};
use crate::context::complete_storage_options;
use crate::error::{to_catalog_py_err, to_py_err};
use crate::table::PyTable;

type Properties = HashMap<String, String>;
type StringPage = (Vec<String>, Option<String>);

pub(crate) fn execute<T: Send>(
    py: Python<'_>,
    task: impl Future<Output = paimon::Result<T>> + Send,
) -> PyResult<T> {
    py.detach(|| runtime().block_on(task))
        .map_err(to_catalog_py_err)
}

fn decode<T: DeserializeOwned>(value: &str) -> PyResult<T> {
    serde_json::from_str(value).map_err(|err| PyValueError::new_err(err.to_string()))
}

fn encode(value: &impl Serialize) -> PyResult<String> {
    serde_json::to_string(value).map_err(|err| PyValueError::new_err(err.to_string()))
}

fn records<T: Serialize>(
    py: Python<'_>,
    result: PagedList<T>,
) -> PyResult<(Py<PyAny>, Option<String>)> {
    Ok((
        pythonize(py, &result.elements)?.unbind(),
        result.next_page_token,
    ))
}

// PyPaimon leaves the page size to the server for non-positive limits.
fn function_page_limit(max_results: Option<i64>) -> PyResult<Option<u32>> {
    max_results
        .filter(|&limit| limit > 0)
        .map(u32::try_from)
        .transpose()
        .map_err(|_| PyOverflowError::new_err("max_results exceeds the unsigned 32-bit range"))
}

impl PaimonCatalog {
    pub(crate) fn filesystem(&self) -> PyResult<&FileSystemCatalog> {
        self.catalog
            .as_any()
            .and_then(|catalog| catalog.downcast_ref::<FileSystemCatalog>())
            .ok_or_else(|| PyNotImplementedError::new_err("Expected a filesystem catalog"))
    }

    fn as_rest(&self) -> Option<&RESTCatalog> {
        self.catalog.as_any()?.downcast_ref::<RESTCatalog>()
    }

    fn rest_catalog(&self) -> PyResult<&RESTCatalog> {
        self.as_rest()
            .ok_or_else(|| PyNotImplementedError::new_err("Expected a REST catalog"))
    }

    fn rest(&self) -> PyResult<&RESTApi> {
        Ok(self.rest_catalog()?.api())
    }
}

fn build_paimon_catalog(
    catalog_options: HashMap<String, String>,
    config_required: bool,
) -> PyResult<Arc<dyn Catalog>> {
    let catalog_options = complete_storage_options(catalog_options);
    let rt = runtime();
    rt.block_on(async {
        let options = Options::from_map(catalog_options);
        let catalog: Arc<dyn Catalog> =
            if !config_required && options.get("metastore").map(String::as_str) == Some("rest") {
                let catalog = paimon::catalog::RESTCatalog::new(options, false)
                    .await
                    .map_err(to_catalog_py_err)?;
                let options = catalog.options().clone();
                paimon::catalog::CachingCatalog::wrap(Arc::new(catalog), &options)
                    .map_err(to_catalog_py_err)?
            } else {
                CatalogFactory::create(options)
                    .await
                    .map_err(to_catalog_py_err)?
            };
        Ok::<_, PyErr>(catalog)
    })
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

fn catalog_identifier(identifier: &Bound<'_, PyAny>) -> PyResult<Identifier> {
    let (database, object_name) = if let Ok(name) = identifier.extract::<String>() {
        let (database, table) = name.split_once('.').ok_or_else(|| {
            PyValueError::new_err(format!(
                "expected identifier in 'db.table' format, got '{name}'"
            ))
        })?;
        (database.to_string(), table.to_string())
    } else {
        identifier.extract::<(String, String)>()?
    };
    if database.is_empty() || object_name.is_empty() {
        return Err(PyValueError::new_err(
            "database and table names must not be empty",
        ));
    }
    Ok(Identifier::new(&database, &object_name))
}

fn catalog_table_identifier(identifier: &Bound<'_, PyAny>) -> PyResult<Identifier> {
    let identifier = catalog_identifier(identifier)?;
    parse_table_name(&identifier)?;
    Ok(identifier)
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
    #[pyo3(signature = (catalog_options, *, config_required=true))]
    pub(crate) fn new(
        py: Python<'_>,
        catalog_options: HashMap<String, String>,
        config_required: bool,
    ) -> PyResult<Self> {
        let catalog =
            py.detach(|| build_paimon_catalog(catalog_options.clone(), config_required))?;
        let options = catalog
            .as_any()
            .and_then(|c| c.downcast_ref::<RESTCatalog>())
            .map(|rest| rest.options().to_map().clone())
            .unwrap_or(catalog_options);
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
        Ok(Self {
            catalog,
            provider,
            options,
        })
    }

    // Pickle memoizes this loader across tables. Workers open one client from the
    // merged options, without another config request or inherited runtime handles.
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, (Properties,))> {
        Ok((
            slf.get_type().getattr("_from_options")?.unbind(),
            (slf.get().options.clone(),),
        ))
    }

    #[staticmethod]
    fn _from_options(py: Python<'_>, options: Properties) -> PyResult<Self> {
        Self::new(py, options, false)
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
    fn get_table(
        slf: Py<Self>,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
    ) -> PyResult<PyTable> {
        let id = catalog_table_identifier(identifier)?;
        if let Some(rest) = slf.get().as_rest() {
            let response = execute(py, RESTEnv::fetch_table_response(&id, rest.api()))?;
            let metadata =
                RestTableMetadata::from_response(&id, response).map_err(to_catalog_py_err)?;
            return PyTable::from_rest(py, slf, metadata, None);
        }
        let table = execute(py, slf.get().catalog.get_table(&id))?;
        Ok(PyTable::from_catalog(table, slf))
    }

    /// Effective options after applying REST defaults and overrides.
    fn rest_options(&self) -> PyResult<Properties> {
        Ok(self.rest_catalog()?.options().to_map().clone())
    }

    fn load_table_token(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let id = catalog_table_identifier(identifier)?;
        Ok(pythonize(py, &execute(py, self.rest()?.load_table_token(&id))?)?.unbind())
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

    /// Restore a filesystem table in a worker without loading a newer schema.
    #[pyo3(signature = (identifier, location, schema_json, *, branch=None))]
    fn table_from_resolved_schema(
        slf: Py<Self>,
        identifier: &Bound<'_, PyAny>,
        location: String,
        schema_json: &str,
        branch: Option<&str>,
    ) -> PyResult<PyTable> {
        let catalog = slf.get().filesystem()?;
        let (id, branch) = resolved_table_identifier(&catalog_identifier(identifier)?, branch)?;
        let table = catalog
            .table_from_resolved_schema(id, location, decode(schema_json)?, branch)
            .map_err(to_catalog_py_err)?;
        Ok(PyTable::from_catalog(table, slf))
    }

    #[pyo3(signature = (max_results=None, page_token=None, database_name_pattern=None))]
    fn list_databases_paged(
        &self,
        py: Python<'_>,
        max_results: Option<u32>,
        page_token: Option<&str>,
        database_name_pattern: Option<&str>,
    ) -> PyResult<StringPage> {
        let result = execute(
            py,
            self.rest_catalog()?.list_databases_paged(
                max_results,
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
        max_results: Option<u32>,
        page_token: Option<&str>,
        table_name_pattern: Option<&str>,
        table_type: Option<&str>,
    ) -> PyResult<StringPage> {
        let result = execute(
            py,
            self.rest()?.list_tables_paged(
                database_name,
                max_results,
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
        identifier: &Bound<'_, PyAny>,
        schema_json: &str,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        let id = catalog_table_identifier(identifier)?;
        let schema: Schema = decode(schema_json)?;
        execute(py, self.catalog.create_table(&id, schema, ignore_if_exists))
    }

    #[pyo3(signature = (identifier, changes_json, ignore_if_not_exists=false))]
    fn alter_table(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        changes_json: &str,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let id = catalog_table_identifier(identifier)?;
        let changes: Vec<SchemaChange> = decode(changes_json)?;
        execute(
            py,
            self.catalog.alter_table(&id, changes, ignore_if_not_exists),
        )
    }

    #[pyo3(signature = (source, target, ignore_if_not_exists=false))]
    fn rename_table(
        &self,
        py: Python<'_>,
        source: &Bound<'_, PyAny>,
        target: &Bound<'_, PyAny>,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let source = catalog_table_identifier(source)?;
        let target = catalog_table_identifier(target)?;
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
        identifier: &Bound<'_, PyAny>,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let id = catalog_table_identifier(identifier)?;
        execute(py, self.catalog.drop_table(&id, ignore_if_not_exists))
    }

    #[pyo3(signature = (identifier, partitions, ignore_if_exists=true))]
    fn create_partitions(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        partitions: Vec<Properties>,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        let id = catalog_table_identifier(identifier)?;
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
        identifier: &Bound<'_, PyAny>,
        partitions: Vec<Properties>,
    ) -> PyResult<()> {
        let id = catalog_table_identifier(identifier)?;
        execute(py, self.catalog.drop_partitions(&id, partitions))
    }

    #[pyo3(signature = (identifier, max_results=None, page_token=None, partition_name_pattern=None))]
    fn list_partitions_paged(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        max_results: Option<u32>,
        page_token: Option<&str>,
        partition_name_pattern: Option<&str>,
    ) -> PyResult<(Py<PyAny>, Option<String>)> {
        let id = catalog_table_identifier(identifier)?;
        if let Some(pattern) = partition_name_pattern {
            let rest = self.rest_catalog()?;
            return records(
                py,
                execute(
                    py,
                    rest.list_partitions_by_pattern(&id, max_results, page_token, Some(pattern)),
                )?,
            );
        }
        if self.filesystem().is_ok() {
            let table = execute(py, self.catalog.load_table(&id))?;
            let partitions = execute(py, table.ordered_file_system_partitions(&id))?;
            return Ok((pythonize(py, &partitions)?.unbind(), None));
        }
        records(
            py,
            execute(
                py,
                self.catalog
                    .list_partitions_paged(&id, max_results, page_token),
            )?,
        )
    }

    fn list_partitions_by_names(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        partitions: Vec<Properties>,
    ) -> PyResult<Py<PyAny>> {
        let id = catalog_table_identifier(identifier)?;
        Ok(pythonize(
            py,
            &execute(py, self.catalog.list_partitions_by_names(&id, partitions))?,
        )?
        .unbind())
    }

    #[pyo3(signature = (identifier, filter, max_results=None, page_token=None, partition_name_pattern=None))]
    fn list_partitions_by_filter_paged(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        filter: &str,
        max_results: Option<u32>,
        page_token: Option<&str>,
        partition_name_pattern: Option<&str>,
    ) -> PyResult<(Py<PyAny>, Option<String>)> {
        let id = catalog_table_identifier(identifier)?;
        records(
            py,
            execute(
                py,
                self.rest()?.list_partitions_by_filter_paged(
                    &id,
                    filter,
                    max_results,
                    page_token,
                    partition_name_pattern,
                ),
            )?,
        )
    }

    fn commit_snapshot(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        table_uuid: Option<&str>,
        base_snapshot_uuid: Option<&str>,
        snapshot_json: &str,
        statistics_json: &str,
    ) -> PyResult<bool> {
        let id = catalog_table_identifier(identifier)?;
        let snapshot = decode(snapshot_json)?;
        let statistics: Vec<paimon::spec::PartitionStatistics> = decode(statistics_json)?;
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

    fn create_model(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        model: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let id = catalog_identifier(identifier)?;
        let request = depythonize(model)?;
        Ok(pythonize(py, &execute(py, self.rest()?.create_model(&id, &request))?)?.unbind())
    }

    fn get_model(&self, py: Python<'_>, identifier: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let id = catalog_identifier(identifier)?;
        Ok(pythonize(py, &execute(py, self.rest()?.get_model(&id))?)?.unbind())
    }

    fn list_models(&self, py: Python<'_>, database_name: &str) -> PyResult<Py<PyAny>> {
        Ok(pythonize(py, &execute(py, self.rest()?.list_models(database_name))?)?.unbind())
    }

    fn drop_model(&self, py: Python<'_>, identifier: &Bound<'_, PyAny>) -> PyResult<()> {
        let id = catalog_identifier(identifier)?;
        execute(py, self.rest()?.drop_model(&id))
    }

    #[pyo3(signature = (identifier, select=None))]
    fn auth_table_query(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        select: Option<Vec<String>>,
    ) -> PyResult<Py<PyAny>> {
        let id = catalog_table_identifier(identifier)?;
        Ok(pythonize(
            py,
            &execute(py, self.rest()?.auth_table_query(&id, select))?,
        )?
        .unbind())
    }

    /// Persistent SQL views are distinct from semantic views.
    #[pyo3(signature = (identifier, schema_json, ignore_if_exists=false))]
    fn create_view(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        schema_json: &str,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        let id = catalog_identifier(identifier)?;
        execute(
            py,
            self.catalog
                .create_view(&id, decode(schema_json)?, ignore_if_exists),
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
        identifier: &Bound<'_, PyAny>,
        definition: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let id = catalog_identifier(identifier)?;
        let definition = depythonize(definition)?;
        Ok(pythonize(
            py,
            &execute(py, self.rest()?.upsert_semantic_view(&id, &definition))?,
        )?
        .unbind())
    }

    fn get_semantic_view(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let id = catalog_identifier(identifier)?;
        Ok(pythonize(py, &execute(py, self.rest()?.get_semantic_view(&id))?)?.unbind())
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

    fn delete_semantic_view(&self, py: Python<'_>, identifier: &Bound<'_, PyAny>) -> PyResult<()> {
        let id = catalog_identifier(identifier)?;
        execute(py, self.rest()?.delete_semantic_view(&id))
    }

    fn get_view(&self, py: Python<'_>, identifier: &Bound<'_, PyAny>) -> PyResult<String> {
        let id = catalog_identifier(identifier)?;
        encode(&execute(py, self.rest()?.get_view(&id))?)
    }

    #[pyo3(signature = (identifier, ignore_if_not_exists=false))]
    fn drop_view(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let id = catalog_identifier(identifier)?;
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
    ) -> PyResult<(Py<PyAny>, Option<String>)> {
        records(
            py,
            execute(
                py,
                self.rest()?.list_functions_paged_globally(
                    database_name_pattern,
                    function_name_pattern,
                    function_page_limit(max_results)?,
                    page_token,
                ),
            )?,
        )
    }

    #[pyo3(signature = (database_name, max_results=None, page_token=None, function_name_pattern=None))]
    fn list_function_details_paged(
        &self,
        py: Python<'_>,
        database_name: &str,
        max_results: Option<i64>,
        page_token: Option<&str>,
        function_name_pattern: Option<&str>,
    ) -> PyResult<(Py<PyAny>, Option<String>)> {
        records(
            py,
            execute(
                py,
                self.rest()?.list_function_details_paged(
                    database_name,
                    function_page_limit(max_results)?,
                    page_token,
                    function_name_pattern,
                ),
            )?,
        )
    }

    fn alter_function(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        changes: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let id = catalog_identifier(identifier)?;
        execute(py, self.rest()?.alter_function(&id, depythonize(changes)?))
    }

    fn get_function(&self, py: Python<'_>, identifier: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let id = catalog_identifier(identifier)?;
        Ok(pythonize(py, &execute(py, self.rest()?.get_function(&id))?)?.unbind())
    }

    #[pyo3(signature = (identifier, function, ignore_if_exists=false))]
    fn create_function(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        function: &Bound<'_, PyAny>,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        let id = catalog_identifier(identifier)?;
        let request: CreateFunctionRequest = depythonize(function)?;
        if request.name != id.object() {
            return Err(PyValueError::new_err(
                "Function name does not match its identifier",
            ));
        }
        let function = Function::new(
            id,
            request.input_params,
            request.return_params,
            request.deterministic,
            request.definitions,
            request.comment,
            request.options,
        );
        execute(
            py,
            self.catalog.create_function(&function, ignore_if_exists),
        )
    }

    #[pyo3(signature = (identifier, ignore_if_not_exists=false))]
    fn drop_function(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        let id = catalog_identifier(identifier)?;
        execute(py, self.catalog.drop_function(&id, ignore_if_not_exists))
    }

    #[pyo3(signature = (resource, principal=None, access=None, max_results=None, page_token=None))]
    fn list_permissions(
        &self,
        py: Python<'_>,
        resource: &Bound<'_, PyAny>,
        principal: Option<String>,
        access: Option<String>,
        max_results: Option<u32>,
        page_token: Option<String>,
    ) -> PyResult<(Py<PyAny>, Option<String>)> {
        let request = ListPermissionsRequest {
            resource: depythonize(resource)?,
            principal,
            access,
            max_results,
            page_token,
        };
        records(
            py,
            execute(py, self.rest_catalog()?.list_permissions_paged(&request))?,
        )
    }

    fn grant_permission(&self, py: Python<'_>, assignment: &Bound<'_, PyAny>) -> PyResult<()> {
        execute(
            py,
            self.rest_catalog()?
                .grant_permission(&depythonize(assignment)?),
        )
    }

    fn revoke_permission(
        &self,
        py: Python<'_>,
        resource: &Bound<'_, PyAny>,
        access: &str,
        principal: &str,
    ) -> PyResult<()> {
        execute(
            py,
            self.rest_catalog()?
                .revoke_permission(&depythonize(resource)?, access, principal),
        )
    }

    #[pyo3(signature = (resource, policy_type=None, principal=None, column=None, max_results=None, page_token=None))]
    #[allow(clippy::too_many_arguments)]
    fn list_policies(
        &self,
        py: Python<'_>,
        resource: &Bound<'_, PyAny>,
        policy_type: Option<&str>,
        principal: Option<String>,
        column: Option<String>,
        max_results: Option<u32>,
        page_token: Option<String>,
    ) -> PyResult<(Py<PyAny>, Option<String>)> {
        let request = ListPoliciesRequest {
            resource: depythonize(resource)?,
            policy_type: policy_type
                .map(str::parse)
                .transpose()
                .map_err(to_catalog_py_err)?,
            principal,
            column,
            max_results,
            page_token,
        };
        records(
            py,
            execute(py, self.rest_catalog()?.list_policies_paged(&request))?,
        )
    }

    fn create_policy(&self, py: Python<'_>, policy: &Bound<'_, PyAny>) -> PyResult<()> {
        execute(
            py,
            self.rest_catalog()?.create_policy(&depythonize(policy)?),
        )
    }

    #[pyo3(signature = (resource, policy_type, principal, column=None, ignore_if_not_exists=false))]
    fn drop_policy(
        &self,
        py: Python<'_>,
        resource: &Bound<'_, PyAny>,
        policy_type: &str,
        principal: &str,
        column: Option<&str>,
        ignore_if_not_exists: bool,
    ) -> PyResult<()> {
        execute(
            py,
            self.rest_catalog()?.drop_policy(
                &depythonize(resource)?,
                policy_type.parse().map_err(to_catalog_py_err)?,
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
        identifier: &Bound<'_, PyAny>,
        branch_name: &str,
        from_tag: Option<&str>,
    ) -> PyResult<()> {
        let identifier = catalog_table_identifier(identifier)?;
        py.detach(|| {
            runtime().block_on(
                self.catalog
                    .create_branch(&identifier, branch_name, from_tag),
            )
        })
        .map_err(to_catalog_py_err)
    }

    /// Delete branch metadata through its owning catalog.
    fn drop_branch(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        branch_name: &str,
    ) -> PyResult<()> {
        let identifier = catalog_table_identifier(identifier)?;
        py.detach(|| runtime().block_on(self.catalog.drop_branch(&identifier, branch_name)))
            .map_err(to_catalog_py_err)
    }

    /// Fast-forward the identifier's current branch through its owning catalog.
    fn fast_forward(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        branch_name: &str,
    ) -> PyResult<()> {
        let identifier = catalog_table_identifier(identifier)?;
        py.detach(|| runtime().block_on(self.catalog.fast_forward(&identifier, branch_name)))
            .map_err(to_catalog_py_err)
    }

    /// List branch names in catalog order.
    fn list_branches(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<String>> {
        let identifier = catalog_table_identifier(identifier)?;
        py.detach(|| runtime().block_on(self.catalog.list_branches(&identifier)))
            .map_err(to_catalog_py_err)
    }

    /// Create a tag through core catalog handling, including optional retention.
    #[pyo3(signature = (identifier, tag_name, snapshot_id=None, time_retained=None, ignore_if_exists=false))]
    fn create_tag(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        tag_name: &str,
        snapshot_id: Option<i64>,
        time_retained: Option<&str>,
        ignore_if_exists: bool,
    ) -> PyResult<()> {
        let identifier = catalog_identifier(identifier)?;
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
        identifier: &Bound<'_, PyAny>,
        tag_name: &str,
    ) -> PyResult<PyGetTagResponse> {
        let identifier = catalog_identifier(identifier)?;
        let inner = py
            .detach(|| runtime().block_on(self.catalog.get_tag(&identifier, tag_name)))
            .map_err(to_catalog_py_err)?;
        Ok(PyGetTagResponse { inner })
    }

    #[pyo3(signature = (identifier, max_results=None, page_token=None, tag_name_prefix=None))]
    fn list_tags_paged(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        max_results: Option<i32>,
        page_token: Option<&str>,
        tag_name_prefix: Option<&str>,
    ) -> PyResult<(Vec<String>, Option<String>)> {
        let identifier = catalog_identifier(identifier)?;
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

    fn delete_tag(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        tag_name: &str,
    ) -> PyResult<()> {
        let identifier = catalog_identifier(identifier)?;
        py.detach(|| runtime().block_on(self.catalog.delete_tag(&identifier, tag_name, false)))
            .map_err(to_catalog_py_err)
    }

    fn load_snapshot(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
    ) -> PyResult<Option<PyTableSnapshot>> {
        let identifier = catalog_identifier(identifier)?;
        py.detach(|| runtime().block_on(self.catalog.load_snapshot(&identifier)))
            .map(|snapshot| snapshot.map(|inner| PyTableSnapshot { inner }))
            .map_err(to_catalog_py_err)
    }

    #[pyo3(signature = (identifier, instant, from_snapshot=None, *, table_uuid=None))]
    fn rollback_to(
        &self,
        py: Python<'_>,
        identifier: &Bound<'_, PyAny>,
        instant: &PyInstant,
        from_snapshot: Option<i64>,
        table_uuid: Option<&str>,
    ) -> PyResult<()> {
        let identifier = catalog_identifier(identifier)?;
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
