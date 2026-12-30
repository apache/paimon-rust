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

//! REST catalog implementation for Apache Paimon.
//!
//! This module provides a REST-based catalog that communicates with
//! a Paimon REST catalog server for database and table CRUD operations.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;

use crate::api::model::Model;
use crate::api::rest_api::RESTApi;
use crate::api::rest_error::RestError;
use crate::api::{
    DataPolicy, GetTagResponse, ListPermissionsRequest, ListPoliciesRequest, PagedList,
    PermissionAssignment, PermissionResource, PolicyType,
};
use crate::catalog::{
    list_partitions_from_file_system, Catalog, Database, Function, FunctionChange, Identifier,
    LoadedTable, ViewChange, DB_LOCATION_PROP, TABLE_DEFAULT_OPTION_PREFIX,
};
use crate::common::{CatalogOptions, Options};
use crate::error::Error;
use crate::io::cache::{create_local_cache_with_namespace_async, LocalCache};
use crate::io::{FileIO, FileIOCacheContext};
use crate::spec::{CoreOptions, Partition, PartitionStatistics, Schema, SchemaChange, TableType};
use crate::table::{RESTEnv, SchemaManager, Table};
use crate::Result;

const PARTITION_BATCH_SIZE: usize = 1000;

/// REST catalog implementation.
///
/// This catalog communicates with a Paimon REST catalog server
/// for all metadata operations (database and table CRUD).
///
/// Corresponds to Python `RESTCatalog` in `pypaimon/catalog/rest/rest_catalog.py`.
pub struct RESTCatalog {
    fuse_resolver: Arc<super::FusePathResolver>,
    /// The REST API client (shared with RESTEnv).
    api: Arc<RESTApi>,
    /// Catalog configuration options.
    options: Options,
    table_defaults: HashMap<String, String>,
    /// Warehouse path.
    warehouse: String,
    /// Whether data token is enabled for FileIO construction.
    data_token_enabled: bool,
    /// Catalog-scoped cache shared by all table FileIO instances.
    local_cache: Option<Arc<LocalCache>>,
    file_io_cache: FileIOCacheContext,
}

impl RESTCatalog {
    /// Create a new REST catalog.
    ///
    /// # Arguments
    /// * `options` - Configuration options containing URI, warehouse, etc.
    /// * `config_required` - Whether to fetch config from server and merge with options.
    ///
    /// # Errors
    /// Returns an error if required options are missing or if initialization fails.
    pub async fn new(options: Options, config_required: bool) -> Result<Self> {
        let api = Arc::new(RESTApi::new(options.clone(), config_required).await?);

        let data_token_enabled = api
            .options()
            .get(CatalogOptions::DATA_TOKEN_ENABLED)
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);

        let api_options = api.options().clone();
        let warehouse = api_options
            .get(CatalogOptions::WAREHOUSE)
            .cloned()
            .unwrap_or_default();
        let local_cache =
            create_local_cache_with_namespace_async(&api_options, &api_options).await?;
        let file_io_cache = FileIOCacheContext::from_props(api_options.to_map())?;

        let fuse_resolver = Arc::new(super::FusePathResolver::new(&api_options));
        Ok(Self {
            fuse_resolver,
            api,
            table_defaults: api_options.extract_prefix_map(TABLE_DEFAULT_OPTION_PREFIX),
            options: api_options,
            warehouse,
            data_token_enabled,
            local_cache,
            file_io_cache,
        })
    }

    /// Get the warehouse path.
    pub fn warehouse(&self) -> &str {
        &self.warehouse
    }

    /// Get the catalog options.
    pub fn options(&self) -> &Options {
        &self.options
    }

    /// Shared transport for binding operations that need the full REST response.
    #[cfg(feature = "internal-api")]
    pub fn api(&self) -> &RESTApi {
        &self.api
    }

    /// Whether data token is enabled.
    pub fn data_token_enabled(&self) -> bool {
        self.data_token_enabled
    }

    async fn infer_schema_if_external_table(&self, schema: Schema) -> Result<Schema> {
        let options = CoreOptions::new(schema.options());
        let Some(path) = options.path() else {
            return Ok(schema);
        };
        if options.table_type()? != TableType::Table {
            return Ok(schema);
        }

        // Registration reads the existing location with catalog credentials.
        // No table token is available until the table has been registered.
        let file_io = FileIO::from_path(path)?
            .with_props(self.options.to_map())
            .with_cache_context(self.file_io_cache.clone())
            .with_local_cache(self.local_cache.clone())
            .build()?;
        let manager = SchemaManager::new(file_io, path.to_string());
        match manager.latest().await? {
            Some(latest) => schema.resolve_external_table(&latest),
            None => Ok(schema),
        }
    }

    async fn build_table(
        &self,
        metadata: crate::table::RestTableMetadata,
        token: Option<super::RESTToken>,
    ) -> Result<Table> {
        RESTEnv::build_table_with_token(
            metadata,
            self.api.clone(),
            self.options.clone(),
            self.data_token_enabled,
            self.local_cache.clone(),
            self.file_io_cache.clone(),
            token,
            self.fuse_resolver.clone(),
        )
        .await
    }

    #[cfg(test)]
    fn has_local_cache(&self) -> bool {
        self.local_cache.is_some()
    }

    /// List databases with pagination.
    pub async fn list_databases_paged(
        &self,
        max_results: Option<u32>,
        page_token: Option<&str>,
        database_name_pattern: Option<&str>,
    ) -> Result<PagedList<String>> {
        self.api
            .list_databases_paged(max_results, page_token, database_name_pattern)
            .await
    }

    /// List a partition page with Java's optional name pattern. A server that
    /// lacks this endpoint can still serve a file store table through manifests.
    pub async fn list_partitions_by_pattern(
        &self,
        identifier: &Identifier,
        max_results: Option<u32>,
        page_token: Option<&str>,
        pattern: Option<&str>,
    ) -> Result<PagedList<Partition>> {
        match self
            .api
            .list_partitions_paged(identifier, max_results, page_token, pattern)
            .await
        {
            Ok(page) => Ok(page),
            Err(
                error @ Error::RestApi {
                    source: RestError::NotImplemented { .. },
                },
            ) => {
                let table = self.get_table(identifier).await?;
                if table.has_catalog_managed_partitions() {
                    return Err(error);
                }
                let parts = list_partitions_from_file_system(&table).await?;
                Ok(PagedList::new(parts, None))
            }
            Err(e) => Err(map_rest_error_for_table(e, identifier)),
        }
    }

    /// Resolve each returned name against the requested database, like RESTCatalog.listFunctionDetailsPaged.
    pub async fn list_function_details_paged(
        &self,
        database: &str,
        max_results: Option<u32>,
        page_token: Option<&str>,
        pattern: Option<&str>,
    ) -> Result<PagedList<Function>> {
        let page = self
            .api
            .list_function_details_paged(database, max_results, page_token, pattern)
            .await?;
        let functions = page
            .elements
            .into_iter()
            .map(|mut response| {
                let name = response.name.take().ok_or_else(|| Error::UnexpectedError {
                    message: "Missing name in function details".into(),
                    source: None,
                })?;
                Ok(response.into_function(Identifier::new(database, name)))
            })
            .collect::<Result<_>>()?;
        Ok(PagedList::new(functions, page.next_page_token))
    }

    /// A missing definition is an error even when a missing function can be ignored.
    pub async fn alter_function(
        &self,
        identifier: &Identifier,
        changes: Vec<FunctionChange>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        match self.api.alter_function(identifier, changes).await {
            Err(Error::RestApi {
                source: RestError::NoSuchResource { resource_type, .. },
            }) if ignore_if_not_exists && resource_type.as_deref() != Some("DEFINITION") => Ok(()),
            result => result,
        }
    }

    /// Return the persisted model, including when an existing one is kept.
    pub async fn create_model(
        &self,
        identifier: &Identifier,
        model: &Model,
        ignore_if_exists: bool,
    ) -> Result<Model> {
        match self.api.create_model(identifier, model).await {
            Err(Error::RestApi {
                source: RestError::AlreadyExists { .. },
            }) if ignore_if_exists => self.api.get_model(identifier).await,
            result => result,
        }
    }

    /// Ignore a missing model only, never a missing database.
    pub async fn drop_model(
        &self,
        identifier: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        match self.api.drop_model(identifier).await {
            Err(Error::RestApi {
                source: RestError::NoSuchResource { resource_type, .. },
            }) if ignore_if_not_exists && resource_type.as_deref() == Some("MODEL") => Ok(()),
            result => result,
        }
    }

    // ======================= permission management ==========================
    //
    // Like Java's `RESTCatalog.permissionManagement()`, these live on the REST catalog only
    // and are deliberately not part of the `Catalog` trait.

    pub async fn list_permissions_paged(
        &self,
        request: &ListPermissionsRequest,
    ) -> Result<PagedList<PermissionAssignment>> {
        self.api.list_permissions_paged(request).await
    }

    pub async fn grant_permission(&self, assignment: &PermissionAssignment) -> Result<()> {
        self.api.grant_permission(assignment).await
    }

    pub async fn revoke_permission(
        &self,
        resource: &PermissionResource,
        access: &str,
        principal: &str,
    ) -> Result<()> {
        self.api
            .revoke_permission(resource, access, principal)
            .await
    }

    // ======================= policy management ==============================
    //
    // Java `RESTCatalog.policyManagement()`.

    pub async fn list_policies_paged(
        &self,
        request: &ListPoliciesRequest,
    ) -> Result<PagedList<DataPolicy>> {
        self.api.list_policies_paged(request).await
    }

    pub async fn create_policy(&self, policy: &DataPolicy) -> Result<()> {
        self.api.create_policy(policy).await
    }

    pub async fn drop_policy(
        &self,
        resource: &PermissionResource,
        policy_type: PolicyType,
        principal: &str,
        column: Option<&str>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        self.api
            .drop_policy(
                resource,
                policy_type,
                principal,
                column,
                ignore_if_not_exists,
            )
            .await
    }
}

// ============================================================================
// Catalog trait implementation
// ============================================================================

#[async_trait]
impl Catalog for RESTCatalog {
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    // ======================= database methods ===============================

    async fn list_databases(&self) -> Result<Vec<String>> {
        self.api.list_databases().await
    }

    async fn create_database(
        &self,
        name: &str,
        ignore_if_exists: bool,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        let result = self
            .api
            .create_database(name, Some(properties))
            .await
            .map_err(|e| map_rest_error_for_database(e, name));
        ignore_error_if(result, |e| {
            ignore_if_exists && matches!(e, Error::DatabaseAlreadyExist { .. })
        })
    }

    async fn get_database(&self, name: &str) -> Result<Database> {
        let response = self
            .api
            .get_database(name)
            .await
            .map_err(|e| map_rest_error_for_database(e, name))?;

        let mut options = response.options;
        if let Some(location) = response.location {
            options.insert(DB_LOCATION_PROP.to_string(), location);
        }
        response.audit.put_audit_options_to(&mut options);

        Ok(Database::new(name.to_string(), options, None))
    }

    async fn drop_database(
        &self,
        name: &str,
        ignore_if_not_exists: bool,
        cascade: bool,
    ) -> Result<()> {
        // If not cascade, check if database is empty first
        if !cascade {
            let tables = match self.api.list_tables(name).await {
                Ok(tables) => tables,
                Err(err) => {
                    return ignore_error_if(Err(map_rest_error_for_database(err, name)), |e| {
                        ignore_if_not_exists && matches!(e, Error::DatabaseNotExist { .. })
                    });
                }
            };
            if !tables.is_empty() {
                return Err(Error::DatabaseNotEmpty {
                    database: name.to_string(),
                });
            }
        }

        let result = self
            .api
            .drop_database(name)
            .await
            .map_err(|e| map_rest_error_for_database(e, name));
        ignore_error_if(result, |e| {
            ignore_if_not_exists && matches!(e, Error::DatabaseNotExist { .. })
        })
    }

    // ======================= table methods ===============================

    async fn get_table(&self, identifier: &Identifier) -> Result<Table> {
        RESTEnv::load_table(
            identifier,
            self.api.clone(),
            self.options.clone(),
            self.data_token_enabled,
            self.local_cache.clone(),
            self.file_io_cache.clone(),
            self.fuse_resolver.clone(),
        )
        .await
    }

    #[cfg(feature = "internal-api")]
    async fn table_from_rest_metadata(
        &self,
        metadata: crate::table::RestTableMetadata,
        token: Option<super::RESTToken>,
    ) -> Result<Table> {
        metadata.identifier.validate()?;
        self.build_table(metadata, token).await
    }

    async fn load_table(&self, identifier: &Identifier) -> Result<LoadedTable> {
        identifier.validate()?;
        let response = RESTEnv::fetch_table_response(identifier, &self.api).await?;
        if let Some(schema) = response.schema.as_ref() {
            let options = CoreOptions::new(schema.options());
            let declared = options.table_type()?;
            if declared.requires_table_engine() && declared != TableType::ObjectTable {
                return LoadedTable::external_with_fields(
                    declared,
                    schema.fields().to_vec(),
                    &options,
                    &identifier.full_name(),
                );
            }
        }
        self.build_table(
            crate::table::RestTableMetadata::from_response(identifier, response)?,
            None,
        )
        .await
        .map(Table::into_loaded_table)
    }

    async fn list_tables(&self, database_name: &str) -> Result<Vec<String>> {
        self.api
            .list_tables(database_name)
            .await
            .map_err(|e| map_rest_error_for_database(e, database_name))
    }

    async fn create_table(
        &self,
        identifier: &Identifier,
        creation: Schema,
        ignore_if_exists: bool,
    ) -> Result<()> {
        identifier.validate_new_table_name()?;
        let creation = creation.with_table_defaults(&self.table_defaults)?;
        let creation = self.infer_schema_if_external_table(creation).await?;
        let request = match RESTApi::prepare_create_table(identifier, creation) {
            Ok(request) => request,
            Err(error) if ignore_if_exists => {
                // IF NOT EXISTS can succeed without publishing the unchecked definition.
                return match self.api.get_table(identifier).await {
                    Ok(_) => Ok(()),
                    Err(Error::RestApi {
                        source: RestError::NoSuchResource { resource_type, .. },
                    }) if resource_type
                        .as_deref()
                        .is_none_or(|kind| kind.eq_ignore_ascii_case("table")) =>
                    {
                        Err(error)
                    }
                    Err(other) => Err(other),
                };
            }
            Err(error) => return Err(error),
        };
        let result = self
            .api
            .send_create_table(&request)
            .await
            .map_err(|error| match error {
                // Legacy create endpoints can omit the missing database's type.
                Error::RestApi {
                    source:
                        RestError::NoSuchResource {
                            ref resource_type, ..
                        },
                } if resource_type
                    .as_deref()
                    .is_none_or(|kind| kind.eq_ignore_ascii_case("database")) =>
                {
                    Error::DatabaseNotExist {
                        database: identifier.database().to_string(),
                    }
                }
                typed @ Error::RestApi {
                    source: RestError::NoSuchResource { .. },
                } => typed,
                other => map_rest_error_for_table(other, identifier),
            });
        ignore_error_if(result, |e| {
            ignore_if_exists && matches!(e, Error::TableAlreadyExist { .. })
        })
    }

    async fn drop_table(&self, identifier: &Identifier, ignore_if_not_exists: bool) -> Result<()> {
        let result = self
            .api
            .drop_table(identifier)
            .await
            .map_err(|e| map_rest_error_for_table(e, identifier));
        ignore_error_if(result, |e| {
            ignore_if_not_exists && matches!(e, Error::TableNotExist { .. })
        })
    }

    async fn rename_table(
        &self,
        from: &Identifier,
        to: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        to.validate_new_table_name()?;
        let result = self
            .api
            .rename_table(from, to)
            .await
            .map_err(|e| map_rest_error_for_table(e, from))
            // Remap TableAlreadyExist to use destination identifier
            .map_err(|e| match e {
                Error::TableAlreadyExist { .. } => Error::TableAlreadyExist {
                    full_name: to.full_name(),
                },
                other => other,
            });
        ignore_error_if(result, |e| {
            ignore_if_not_exists && matches!(e, Error::TableNotExist { .. })
        })
    }

    async fn alter_table(
        &self,
        identifier: &Identifier,
        changes: Vec<SchemaChange>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let result = self
            .api
            .alter_table(identifier, changes)
            .await
            .map_err(|e| map_rest_error_for_table(e, identifier));
        ignore_error_if(result, |e| {
            // `ignore_if_not_exists` is the `ALTER TABLE IF EXISTS` *table* flag,
            // matching `FileSystemCatalog` and the `Catalog::alter_table`
            // contract: it swallows only a missing table. A `ColumnNotExist` from
            // an existing table is a real schema failure (e.g. DROP of an absent
            // column, or a batch the server rejected atomically) and must surface,
            // or a caller would believe a column change persisted when it did not.
            ignore_if_not_exists && matches!(e, Error::TableNotExist { .. })
        })
    }

    async fn load_snapshot(
        &self,
        identifier: &Identifier,
    ) -> Result<Option<crate::api::TableSnapshot>> {
        match self.api.load_snapshot(identifier).await {
            Err(Error::RestApi {
                source: RestError::NoSuchResource { resource_type, .. },
            }) if resource_type.as_deref() == Some("SNAPSHOT") => Ok(None),
            result => result.map_err(|error| map_table_not_exist(error, identifier)),
        }
    }

    async fn rollback_to(
        &self,
        identifier: &Identifier,
        instant: &crate::table::Instant,
        from_snapshot: Option<i64>,
        table_uuid: Option<&str>,
    ) -> Result<()> {
        self.api
            .rollback_to(identifier, instant, from_snapshot, table_uuid)
            .await
            .map_err(|error| map_rest_error_for_rollback(error, identifier, instant))
    }

    async fn list_tags_paged(
        &self,
        identifier: &Identifier,
        max_results: Option<i32>,
        page_token: Option<&str>,
        tag_name_prefix: Option<&str>,
    ) -> Result<PagedList<String>> {
        self.api
            .list_tags_paged(identifier, max_results, page_token, tag_name_prefix)
            .await
            .map_err(|error| map_table_not_exist(error, identifier))
    }

    async fn create_tag(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        self.create_tag_with_retention(identifier, tag_name, snapshot_id, None, ignore_if_exists)
            .await
    }

    async fn create_tag_with_retention(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
        time_retained: Option<&str>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let result = self
            .api
            .create_tag_with_retention(identifier, tag_name, snapshot_id, time_retained)
            .await
            .map_err(|error| map_rest_error_for_tag(error, identifier, tag_name, snapshot_id));
        ignore_error_if(result, |error| {
            ignore_if_exists && matches!(error, Error::TagAlreadyExist { .. })
        })
    }

    async fn get_tag(&self, identifier: &Identifier, tag_name: &str) -> Result<GetTagResponse> {
        self.api
            .get_tag(identifier, tag_name)
            .await
            .map_err(|error| map_rest_error_for_tag(error, identifier, tag_name, None))
    }

    async fn delete_tag(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let result = self
            .api
            .delete_tag(identifier, tag_name)
            .await
            .map_err(|error| map_rest_error_for_tag(error, identifier, tag_name, None));
        ignore_error_if(result, |error| {
            ignore_if_not_exists && matches!(error, Error::TagNotExist { .. })
        })
    }

    async fn create_view(
        &self,
        identifier: &Identifier,
        schema: crate::catalog::ViewSchema,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let result = self
            .api
            .create_view(identifier, schema)
            .await
            .map_err(|error| map_rest_error_for_create_view(error, identifier));
        ignore_error_if(result, |error| {
            ignore_if_exists && matches!(error, Error::ViewAlreadyExist { .. })
        })
    }

    async fn create_branch(
        &self,
        identifier: &Identifier,
        branch_name: &str,
        from_tag: Option<&str>,
    ) -> Result<()> {
        self.api
            .create_branch(identifier, branch_name, from_tag)
            .await
            .map_err(|error| match error {
                Error::RestApi {
                    source:
                        RestError::NoSuchResource {
                            resource_type: Some(kind),
                            ..
                        },
                } if kind == "TABLE" => Error::TableNotExist {
                    full_name: identifier.full_name(),
                },
                Error::RestApi {
                    source:
                        RestError::NoSuchResource {
                            resource_type: Some(kind),
                            ..
                        },
                } if kind == "TAG" => Error::TagNotExist {
                    tag_name: from_tag.unwrap_or_default().to_string(),
                },
                Error::RestApi {
                    source: RestError::AlreadyExists { .. },
                } => Error::BranchAlreadyExist {
                    full_name: identifier.full_name(),
                    branch_name: branch_name.to_string(),
                },
                Error::RestApi {
                    source: RestError::BadRequest { message },
                } => Error::DataInvalid {
                    message,
                    source: None,
                },
                other => other,
            })
    }

    async fn drop_branch(&self, identifier: &Identifier, branch_name: &str) -> Result<()> {
        self.api
            .drop_branch(identifier, branch_name)
            .await
            .map_err(|error| map_rest_error_for_branch(error, identifier, branch_name))
    }

    async fn fast_forward(&self, identifier: &Identifier, branch_name: &str) -> Result<()> {
        self.api
            .fast_forward(identifier, branch_name)
            .await
            .map_err(|error| map_rest_error_for_branch(error, identifier, branch_name))
    }

    async fn list_branches(&self, identifier: &Identifier) -> Result<Vec<String>> {
        self.api
            .list_branches(identifier)
            .await
            .map_err(|error| match error {
                Error::RestApi {
                    source: RestError::NoSuchResource { .. },
                } => Error::TableNotExist {
                    full_name: identifier.full_name(),
                },
                other => other,
            })
    }

    async fn list_views(&self, database_name: &str) -> Result<Vec<String>> {
        self.api
            .list_views(database_name)
            .await
            .map_err(|e| map_unsupported_endpoint(e, "view"))
    }

    async fn get_view(&self, identifier: &Identifier) -> Result<crate::catalog::View> {
        let response = self
            .api
            .get_view(identifier)
            .await
            .map_err(|e| map_rest_error_for_view(e, identifier))?;
        Ok(crate::catalog::View::new(
            identifier.clone(),
            response.schema,
        ))
    }

    async fn alter_view(
        &self,
        identifier: &Identifier,
        changes: Vec<ViewChange>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let result = self
            .api
            .alter_view(identifier, changes)
            .await
            .map_err(|error| map_rest_error_for_alter_view(error, identifier));
        ignore_error_if(result, |error| {
            ignore_if_not_exists && matches!(error, Error::ViewNotExist { .. })
        })
    }

    async fn rename_view(
        &self,
        source: &Identifier,
        destination: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let result = self
            .api
            .rename_view(source, destination)
            .await
            .map_err(|error| match error {
                Error::RestApi {
                    source: RestError::AlreadyExists { .. },
                } => Error::ViewAlreadyExist {
                    full_name: destination.full_name(),
                },
                other => map_rest_error_for_view(other, source),
            });
        ignore_error_if(result, |error| {
            ignore_if_not_exists && matches!(error, Error::ViewNotExist { .. })
        })
    }

    async fn drop_view(&self, identifier: &Identifier, ignore_if_not_exists: bool) -> Result<()> {
        let result = self
            .api
            .drop_view(identifier)
            .await
            .map_err(|error| map_rest_error_for_view(error, identifier));
        ignore_error_if(result, |error| {
            ignore_if_not_exists && matches!(error, Error::ViewNotExist { .. })
        })
    }

    async fn list_functions(&self, database_name: &str) -> Result<Vec<String>> {
        self.api
            .list_functions(database_name)
            .await
            .map_err(|e| map_unsupported_endpoint(e, "function"))
    }

    async fn create_function(
        &self,
        function: &crate::catalog::Function,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let result = self
            .api
            .create_function(function)
            .await
            .map_err(|error| map_rest_error_for_create_function(error, function.identifier()));
        ignore_error_if(result, |error| {
            ignore_if_exists && matches!(error, Error::FunctionAlreadyExist { .. })
        })
    }

    async fn drop_function(
        &self,
        identifier: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let result = self
            .api
            .drop_function(identifier)
            .await
            .map_err(|error| map_rest_error_for_function(error, identifier));
        ignore_error_if(result, |error| {
            ignore_if_not_exists && matches!(error, Error::FunctionNotExist { .. })
        })
    }

    async fn get_function(&self, identifier: &Identifier) -> Result<crate::catalog::Function> {
        let response = self
            .api
            .get_function(identifier)
            .await
            .map_err(|e| map_rest_error_for_function(e, identifier))?;
        Ok(response.into_function(identifier.clone()))
    }

    async fn create_partitions_with_statistics(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
        ignore_if_exists: bool,
        statistics: Option<Vec<PartitionStatistics>>,
        replace_statistics: bool,
    ) -> Result<()> {
        let statistics = statistics
            .map(|statistics| index_statistics_by_spec(identifier, &partition_specs, statistics))
            .transpose()?;
        if partition_specs.is_empty() {
            return Ok(());
        }
        // A strict create is rejected whole when any partition already exists, so it is never
        // split; an idempotent one is sent in bounded batches, each with its own statistics.
        let batch_size = if ignore_if_exists {
            PARTITION_BATCH_SIZE
        } else {
            partition_specs.len()
        };
        for batch in partition_specs.chunks(batch_size) {
            let batch_statistics = statistics.as_ref().map(|by_spec| {
                batch
                    .iter()
                    .filter_map(|spec| by_spec.get(&spec_key(spec)).cloned())
                    .collect::<Vec<_>>()
            });
            self.api
                .create_partitions_with_statistics(
                    identifier,
                    batch.to_vec(),
                    ignore_if_exists,
                    batch_statistics,
                    replace_statistics,
                )
                .await
                .map_err(|error| map_rest_error_for_create_partitions(error, identifier))?;
        }
        Ok(())
    }

    async fn drop_partitions(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
    ) -> Result<()> {
        if partition_specs.is_empty() {
            return Ok(());
        }
        let loaded = self.load_table(identifier).await?;
        // Only a catalog-managed Format Table uses the metadata-only REST endpoint.
        if !matches!(&loaded, LoadedTable::Paimon(table) if table.has_catalog_managed_partitions())
        {
            return crate::catalog::truncate_partitions(loaded, partition_specs).await;
        }
        for batch in partition_specs.chunks(PARTITION_BATCH_SIZE) {
            self.api
                .drop_partitions(identifier, batch.to_vec(), true)
                .await
                .map_err(|error| map_rest_error_for_partition_request(error, identifier))?;
        }
        Ok(())
    }

    async fn list_partitions_by_names(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
    ) -> Result<Vec<Partition>> {
        let mut partitions = Vec::new();
        for batch in partition_specs.chunks(PARTITION_BATCH_SIZE) {
            match self
                .api
                .list_partitions_by_names(identifier, batch.to_vec())
                .await
            {
                Ok(found) => partitions.extend(found),
                // A catalog without the lookup still answers the plain listing. That listing
                // never stands in directories for the registrations of a table whose catalog
                // manages its partitions, so neither does this lookup.
                Err(Error::RestApi {
                    source: RestError::NotImplemented { .. },
                }) => {
                    return Ok(self
                        .list_partitions(identifier)
                        .await?
                        .into_iter()
                        .filter(|partition| partition_specs.contains(&partition.spec))
                        .collect());
                }
                Err(error) => return Err(map_rest_error_for_table(error, identifier)),
            }
        }
        Ok(partitions)
    }

    async fn list_partitions(&self, identifier: &Identifier) -> Result<Vec<Partition>> {
        match self.api.list_partitions(identifier).await {
            Ok(parts) => Ok(parts),
            Err(
                error @ Error::RestApi {
                    source: RestError::NotImplemented { .. },
                },
            ) => {
                let table = self.get_table(identifier).await?;
                // The registrations of a catalog-managed table are its partitions; the
                // directories under it are not a substitute for them.
                if table.has_catalog_managed_partitions() {
                    return Err(error);
                }
                list_partitions_from_file_system(&table).await
            }
            Err(e) => Err(map_rest_error_for_table(e, identifier)),
        }
    }

    async fn list_partitions_paged(
        &self,
        identifier: &Identifier,
        max_results: Option<u32>,
        page_token: Option<&str>,
    ) -> Result<PagedList<Partition>> {
        self.list_partitions_by_pattern(identifier, max_results, page_token, None)
            .await
    }
}
// ============================================================================
// Error mapping helpers
// ============================================================================

fn map_rest_error_for_branch(error: Error, identifier: &Identifier, branch_name: &str) -> Error {
    match error {
        Error::RestApi {
            source: RestError::NoSuchResource { .. },
        } => Error::BranchNotExist {
            full_name: identifier.full_name(),
            branch_name: branch_name.to_string(),
        },
        other => other,
    }
}

/// Map a REST API error to a catalog-level database error.
///
/// Converts `RestError::NoSuchResource` -> `Error::DatabaseNotExist`,
/// `RestError::AlreadyExists` -> `Error::DatabaseAlreadyExist`,
/// and passes through other errors via `Error::RestApi`.
fn map_rest_error_for_database(err: Error, database_name: &str) -> Error {
    match err {
        Error::RestApi {
            source: RestError::NoSuchResource { .. },
        } => Error::DatabaseNotExist {
            database: database_name.to_string(),
        },
        Error::RestApi {
            source: RestError::AlreadyExists { .. },
        } => Error::DatabaseAlreadyExist {
            database: database_name.to_string(),
        },
        other => other,
    }
}

/// Map a REST API error to a catalog-level table error.
///
/// Converts `RestError::NoSuchResource` -> `Error::TableNotExist`,
/// `RestError::AlreadyExists` -> `Error::TableAlreadyExist`,
/// and passes through other errors via `Error::RestApi`.
///
/// Errors carrying a `column` resource type are restored to
/// `Error::ColumnNotExist` / `Error::ColumnAlreadyExist` so that a missing or
/// duplicate column is not reported as a table-level error (matching the
/// filesystem catalog).
fn map_rest_error_for_table(err: Error, identifier: &Identifier) -> Error {
    match err {
        Error::RestApi {
            source:
                RestError::NoSuchResource {
                    resource_type,
                    resource_name,
                    ..
                },
        } if resource_type
            .as_deref()
            .is_some_and(|kind| kind.eq_ignore_ascii_case("column")) =>
        {
            Error::ColumnNotExist {
                full_name: identifier.full_name(),
                column: resource_name.unwrap_or_default(),
            }
        }
        Error::RestApi {
            source:
                RestError::AlreadyExists {
                    resource_type,
                    resource_name,
                    ..
                },
        } if resource_type
            .as_deref()
            .is_some_and(|kind| kind.eq_ignore_ascii_case("column")) =>
        {
            Error::ColumnAlreadyExist {
                full_name: identifier.full_name(),
                column: resource_name.unwrap_or_default(),
            }
        }
        Error::RestApi {
            source: RestError::NoSuchResource { .. },
        } => Error::TableNotExist {
            full_name: identifier.full_name(),
        },
        Error::RestApi {
            source: RestError::AlreadyExists { .. },
        } => Error::TableAlreadyExist {
            full_name: identifier.full_name(),
        },
        other => other,
    }
}

fn map_table_not_exist(error: Error, identifier: &Identifier) -> Error {
    match error {
        Error::RestApi {
            source: RestError::NoSuchResource { .. },
        } => Error::TableNotExist {
            full_name: identifier.full_name(),
        },
        other => other,
    }
}

fn map_rest_error_for_rollback(
    error: Error,
    identifier: &Identifier,
    instant: &crate::table::Instant,
) -> Error {
    if let Error::RestApi {
        source:
            RestError::NoSuchResource {
                resource_type,
                resource_name,
                ..
            },
    } = &error
    {
        if resource_type.as_deref() == Some("SNAPSHOT") {
            let snapshot_id = resource_name
                .as_deref()
                .and_then(|name| name.parse().ok())
                .or(match instant {
                    crate::table::Instant::Snapshot { snapshot_id } => Some(*snapshot_id),
                    _ => None,
                });
            return snapshot_id
                .map(|snapshot_id| Error::SnapshotNotExist { snapshot_id })
                .unwrap_or(error);
        }
        if resource_type.as_deref() == Some("TAG") {
            let tag_name = resource_name
                .clone()
                .or_else(|| match instant {
                    crate::table::Instant::Tag { tag_name } => Some(tag_name.clone()),
                    _ => None,
                })
                .unwrap_or_default();
            return Error::TagNotExist { tag_name };
        }
        return Error::TableNotExist {
            full_name: identifier.full_name(),
        };
    }
    error
}

fn map_rest_error_for_tag(
    error: Error,
    identifier: &Identifier,
    tag_name: &str,
    snapshot_id: Option<i64>,
) -> Error {
    match error {
        Error::RestApi {
            source: RestError::AlreadyExists { .. },
        } => Error::TagAlreadyExist {
            tag_name: tag_name.to_string(),
        },
        Error::RestApi {
            source:
                RestError::NoSuchResource {
                    resource_type,
                    resource_name,
                    message,
                },
        } if resource_type.as_deref() == Some("SNAPSHOT") => {
            match snapshot_id.or_else(|| {
                resource_name
                    .as_deref()
                    .and_then(|value| value.parse().ok())
            }) {
                Some(snapshot_id) => Error::SnapshotNotExist { snapshot_id },
                None => Error::RestApi {
                    source: RestError::NoSuchResource {
                        resource_type,
                        resource_name,
                        message,
                    },
                },
            }
        }
        Error::RestApi {
            source: RestError::NoSuchResource { resource_type, .. },
        } if resource_type.as_deref() == Some("TAG") => Error::TagNotExist {
            tag_name: tag_name.to_string(),
        },
        Error::RestApi {
            source: RestError::NoSuchResource { .. },
        } => Error::TableNotExist {
            full_name: identifier.full_name(),
        },
        Error::RestApi {
            source: RestError::BadRequest { message },
        } => Error::DataInvalid {
            message,
            source: None,
        },
        // Preserve HTTP status and resource metadata for catalog clients. A
        // remote 501 is not a locally unsupported operation eligible for fallback.
        other => other,
    }
}

/// A partition spec in a form that can key a map.
fn spec_key(spec: &HashMap<String, String>) -> Vec<(String, String)> {
    let mut entries = spec
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<Vec<_>>();
    entries.sort_unstable();
    entries
}

/// Index reported statistics by the spec they describe, before anything is sent.
///
/// A partition registered twice is rejected: every occurrence would carry the same report, so a
/// spec repeated across batches would have an additive report applied once per batch. A report
/// for a partition that is not being created and a partition reported twice are rejected too: the
/// catalog cannot tell which of two reports is meant.
///
/// Mirrors Java `CatalogFormatTablePartitionManager.validateAndIndexStatistics`.
fn index_statistics_by_spec(
    identifier: &Identifier,
    partition_specs: &[HashMap<String, String>],
    statistics: Vec<PartitionStatistics>,
) -> Result<HashMap<Vec<(String, String)>, PartitionStatistics>> {
    let mut requested = std::collections::HashSet::with_capacity(partition_specs.len());
    for spec in partition_specs {
        if !requested.insert(spec_key(spec)) {
            return Err(Error::DataInvalid {
                message: format!(
                    "Partition {spec:?} of table {} is registered twice in one request that \
                     reports statistics; report each partition once",
                    identifier.full_name()
                ),
                source: None,
            });
        }
    }
    let mut by_spec = HashMap::with_capacity(statistics.len());
    for statistic in statistics {
        let key = spec_key(&statistic.spec);
        if !requested.contains(&key) {
            return Err(Error::DataInvalid {
                message: format!(
                    "Partition statistics were reported for {:?} of table {}, which is not among \
                     the partitions being created",
                    statistic.spec,
                    identifier.full_name()
                ),
                source: None,
            });
        }
        let spec = statistic.spec.clone();
        if by_spec.insert(key, statistic).is_some() {
            return Err(Error::DataInvalid {
                message: format!(
                    "Partition statistics were reported twice for {spec:?} of table {}",
                    identifier.full_name()
                ),
                source: None,
            });
        }
    }
    Ok(by_spec)
}

fn map_rest_error_for_create_partitions(err: Error, identifier: &Identifier) -> Error {
    match err {
        Error::RestApi {
            source: RestError::AlreadyExists { message, .. },
        } => Error::DataInvalid {
            message: format!(
                "One or more partitions already exist for table {}: {message}",
                identifier.full_name()
            ),
            source: None,
        },
        other => map_rest_error_for_partition_request(other, identifier),
    }
}

/// Map a REST API error from a partition request other than a create conflict.
fn map_rest_error_for_partition_request(err: Error, identifier: &Identifier) -> Error {
    match err {
        Error::RestApi {
            source: RestError::BadRequest { message },
        } => Error::DataInvalid {
            message: format!(
                "Invalid partition request for table {}: {message}",
                identifier.full_name()
            ),
            source: None,
        },
        other => map_rest_error_for_table(other, identifier),
    }
}

/// Map a REST API error from creating a persistent view.
fn map_rest_error_for_create_view(err: Error, identifier: &Identifier) -> Error {
    match err {
        Error::RestApi {
            source: RestError::NoSuchResource { .. },
        } => Error::DatabaseNotExist {
            database: identifier.database().to_string(),
        },
        other => map_rest_error_for_view(other, identifier),
    }
}

/// A missing dialect is an error even when the caller ignores missing views.
fn map_rest_error_for_alter_view(err: Error, identifier: &Identifier) -> Error {
    match err {
        Error::RestApi {
            source: RestError::AlreadyExists { resource_name, .. },
        } => Error::DialectAlreadyExist {
            full_name: identifier.full_name(),
            dialect: resource_name.unwrap_or_default(),
        },
        Error::RestApi {
            source:
                RestError::NoSuchResource {
                    resource_type: Some(kind),
                    resource_name,
                    ..
                },
        } if kind.eq_ignore_ascii_case("DIALECT") => Error::DialectNotExist {
            full_name: identifier.full_name(),
            dialect: resource_name.unwrap_or_default(),
        },
        other => map_rest_error_for_view(other, identifier),
    }
}

/// Map a REST API error to a catalog-level view error.
fn map_rest_error_for_view(err: Error, identifier: &Identifier) -> Error {
    match err {
        Error::RestApi {
            source: RestError::AlreadyExists { .. },
        } => Error::ViewAlreadyExist {
            full_name: identifier.full_name(),
        },
        Error::RestApi {
            source: RestError::NoSuchResource { .. },
        } => Error::ViewNotExist {
            full_name: identifier.full_name(),
        },
        other => map_unsupported_endpoint(other, "view"),
    }
}

/// Map a REST API error to a catalog-level function error.
fn map_rest_error_for_function(err: Error, identifier: &Identifier) -> Error {
    match err {
        Error::RestApi {
            source: RestError::NoSuchResource { .. },
        } => Error::FunctionNotExist {
            full_name: identifier.full_name(),
        },
        other => map_unsupported_endpoint(other, "function"),
    }
}

/// Map a REST API error from creating a persistent function.
fn map_rest_error_for_create_function(err: Error, identifier: &Identifier) -> Error {
    match err {
        Error::RestApi {
            source: RestError::NoSuchResource { .. },
        } => Error::DatabaseNotExist {
            database: identifier.database().to_string(),
        },
        Error::RestApi {
            source: RestError::AlreadyExists { .. },
        } => Error::FunctionAlreadyExist {
            full_name: identifier.full_name(),
        },
        other => map_unsupported_endpoint(other, "function"),
    }
}

fn map_unsupported_endpoint(err: Error, object_type: &str) -> Error {
    match err {
        Error::RestApi {
            source: RestError::NotImplemented { message },
        } => Error::Unsupported {
            message: format!("REST catalog {object_type} endpoint is not supported: {message}"),
        },
        other => other,
    }
}

/// Execute a fallible operation and ignore a specific error variant.
///
/// If the operation succeeds, returns `Ok(())`.
/// If it fails with an error that `should_ignore` returns `true` for, returns `Ok(())`.
/// Otherwise, returns the error.
fn ignore_error_if<F>(result: Result<()>, should_ignore: F) -> Result<()>
where
    F: Fn(&Error) -> bool,
{
    result.or_else(|err| {
        if should_ignore(&err) {
            Ok(())
        } else {
            Err(err)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn catalog_forwards_java_view_changes_and_rename() {
        use axum::http::{StatusCode, Uri};
        use axum::routing::{get, post};
        use axum::{Json, Router};
        use serde_json::{json, Value};

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let app = Router::new()
            .route(
                "/v1/config",
                get(|| async { Json(json!({"defaults": {"prefix": "tenant"}, "overrides": {}})) }),
            )
            .route(
                "/v1/tenant/*path",
                post(move |uri: Uri, Json(body): Json<Value>| async move {
                    tx.send((uri.path().to_string(), body)).unwrap();
                    StatusCode::NO_CONTENT
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut options = Options::new();
        options.set(CatalogOptions::METASTORE, "rest");
        options.set(CatalogOptions::URI, format!("http://{address}"));
        options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
        options.set(CatalogOptions::TOKEN, "test-token");
        let catalog = crate::CatalogFactory::create(options).await.unwrap();
        let source = Identifier::new("db", "v+1");
        let destination = Identifier::new("other", "v2");
        let changes = json!([
            {"action": "setOption", "key": "x", "value": "1"},
            {"action": "removeOption", "key": "y"},
            {"action": "updateComment", "comment": null},
            {"action": "addDialect", "dialect": "spark", "query": "SELECT 2"},
            {"action": "updateDialect", "dialect": "spark", "query": "SELECT 3"},
            {"action": "dropDialect", "dialect": "spark"}
        ]);
        catalog
            .alter_view(
                &source,
                serde_json::from_value(changes.clone()).unwrap(),
                false,
            )
            .await
            .unwrap();
        let (path, body) = rx.try_recv().unwrap();
        assert_eq!(path, "/v1/tenant/databases/db/views/v%2B1");
        assert_eq!(body, json!({"changes": changes}));

        catalog
            .rename_view(&source, &destination, false)
            .await
            .unwrap();
        let (path, body) = rx.try_recv().unwrap();
        assert_eq!(path, "/v1/tenant/views/rename");
        assert_eq!(
            body,
            json!({
                "source": {"database": "db", "object": "v+1"},
                "destination": {"database": "other", "object": "v2"}
            })
        );
        assert!(rx.try_recv().is_err());
        server.abort();
    }

    #[tokio::test]
    async fn create_table_applies_merged_rest_defaults_before_sending() {
        use crate::spec::{DataType, IntType};
        use axum::routing::{get, post};
        use axum::{Json, Router};
        use serde_json::{json, Value};

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let app = Router::new()
            .route(
                "/v1/config",
                get(|| async {
                    Json(json!({
                        "defaults": {
                            "table-default.file.format": "parquet",
                            "table-default.owner": "server"
                        },
                        "overrides": {
                            "table-default.bucket": "-1",
                            "table-default.target-file-row-num": "0",
                            "table-default.removed": null
                        }
                    }))
                }),
            )
            .route(
                "/v1/databases/db/tables",
                post(move |Json(body): Json<Value>| async move {
                    tx.send(body["schema"]["options"].clone()).unwrap();
                    Json(json!({}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut options = Options::new();
        options.set(CatalogOptions::URI, format!("http://{address}"));
        options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
        options.set(CatalogOptions::TOKEN, "test-token");
        options.set("table-default.owner", "client");
        options.set("table-default.bucket", "8");
        options.set("table-default.removed", "client");
        let catalog = RESTCatalog::new(options, true).await.unwrap();
        let id = Identifier::new("db", "t");
        let schema = || Schema::builder().column("id", DataType::Int(IntType::new()));
        let err = catalog
            .create_table(&id, schema().build().unwrap(), false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("target-file-row-num"), "{err}");
        assert!(rx.try_recv().is_err());

        let explicit = schema().option("target-file-row-num", "5").build().unwrap();
        catalog.create_table(&id, explicit, false).await.unwrap();
        assert_eq!(
            rx.recv().await.unwrap(),
            json!({
                "file.format": "parquet",
                "owner": "client",
                "bucket": "-1",
                "target-file-row-num": "5"
            })
        );
        server.abort();
    }

    #[tokio::test]
    async fn register_external_table_uses_latest_schema_without_writing_it() {
        use crate::spec::{DataField, DataType, IntType, RowType, TableSchema};
        use axum::routing::post;
        use axum::{Json, Router};
        use serde_json::{json, Value};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let schema_dir = dir.path().join("schema");
        std::fs::create_dir(&schema_dir).unwrap();
        let stored = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "payload",
                DataType::Row(RowType::with_nullable(
                    true,
                    vec![DataField::new(
                        3,
                        "value".into(),
                        DataType::Int(IntType::new()),
                    )],
                )),
            )
            .option("owner", "original")
            .option("bucket", "-1")
            .comment(Some("stored comment".into()))
            .build()
            .unwrap();
        let bytes = serde_json::to_vec(&TableSchema::new(2, &stored)).unwrap();
        std::fs::write(schema_dir.join("schema-2"), &bytes).unwrap();
        std::fs::write(schema_dir.join("schema-0"), b"not the latest").unwrap();

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let app = Router::new().route(
            "/v1/databases/:db/tables",
            post(move |Json(body): Json<Value>| async move {
                tx.send(body["schema"].clone()).unwrap();
                Json(json!({}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut options = Options::new();
        options.set(CatalogOptions::URI, format!("http://{address}"));
        options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
        options.set(CatalogOptions::TOKEN, "test-token");
        options.set("table-default.owner", "catalog");
        let catalog = RESTCatalog::new(options, false).await.unwrap();
        let id = Identifier::new("db", "external");
        let request = Schema::builder().option("path", path).build().unwrap();
        catalog.create_table(&id, request, false).await.unwrap();
        let mut expected = serde_json::to_value(&stored).unwrap();
        expected["options"]["path"] = json!(path);
        expected["options"]["owner"] = json!("catalog");
        assert_eq!(rx.recv().await.unwrap(), expected);

        let mut explicit = expected.clone();
        explicit["fields"][0]["id"] = json!(100);
        explicit["fields"][1]["type"]["fields"][0]["id"] = json!(101);
        explicit["options"]["owner"] = json!("new");
        explicit["comment"] = json!("ignored");
        catalog
            .create_table(
                &id,
                serde_json::from_value(explicit.clone()).unwrap(),
                false,
            )
            .await
            .unwrap();
        expected["options"]["owner"] = json!("new");
        assert_eq!(rx.recv().await.unwrap(), expected);

        for (pointer, value) in [
            ("/fields/1/type/fields/0/name", json!("other")),
            ("/primaryKeys", json!(["id"])),
            ("/partitionKeys", json!(["id"])),
            ("/options/bucket", json!("2")),
        ] {
            let mut invalid = explicit.clone();
            *invalid.pointer_mut(pointer).unwrap() = value;
            let schema = serde_json::from_value(invalid).unwrap();
            assert!(matches!(
                catalog.create_table(&id, schema, true).await,
                Err(Error::ConfigInvalid { .. })
            ));
        }
        assert!(rx.try_recv().is_err());
        assert_eq!(std::fs::read(schema_dir.join("schema-2")).unwrap(), bytes);
        assert_eq!(std::fs::read_dir(&schema_dir).unwrap().count(), 2);
        server.abort();
    }

    #[tokio::test]
    async fn create_table_maps_http_errors_by_resource() {
        use crate::spec::{DataType, IntType};
        use axum::extract::Path;
        use axum::http::StatusCode;
        use axum::response::IntoResponse;
        use axum::routing::{get, post};
        use axum::{Json, Router};

        let app = Router::new()
            .route(
                "/v1/config",
                get(|| async { Json(serde_json::json!({"defaults": {}, "overrides": {}})) }),
            )
            .route(
                "/v1/databases/:db/tables",
                post(|Path(database): Path<String>| async move {
                    let (status, resource_type, resource_name) = match database.as_str() {
                        "missing" => (StatusCode::NOT_FOUND, "DATABASE", "missing"),
                        "column" => (StatusCode::NOT_FOUND, "COLUMN", "age"),
                        "table" => (StatusCode::NOT_FOUND, "table", "source_table"),
                        "catalog" => (StatusCode::NOT_FOUND, "CATALOG", "warehouse"),
                        "duplicate" => (StatusCode::CONFLICT, "TABLE", "new_table"),
                        "legacy" => return (StatusCode::NOT_FOUND, "not found").into_response(),
                        "malformed" => return (StatusCode::NOT_FOUND, "{").into_response(),
                        _ => return (StatusCode::FORBIDDEN, "access denied").into_response(),
                    };
                    (
                        status,
                        Json(serde_json::json!({
                            "message": if status == StatusCode::CONFLICT {
                                "already exists"
                            } else {
                                "missing resource"
                            },
                            "resourceType": resource_type,
                            "resourceName": resource_name,
                        })),
                    )
                        .into_response()
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut options = Options::new();
        options.set(CatalogOptions::URI, format!("http://{address}"));
        options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
        options.set(CatalogOptions::TOKEN, "test-token");
        let catalog = RESTCatalog::new(options, true).await.unwrap();
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        for ignore_if_exists in [false, true] {
            for database in [
                "missing",
                "legacy",
                "malformed",
                "column",
                "table",
                "catalog",
                "duplicate",
                "denied",
            ] {
                let identifier = Identifier::new(database, "new_table");
                let result = catalog
                    .create_table(&identifier, schema.clone(), ignore_if_exists)
                    .await;
                if database == "duplicate" && ignore_if_exists {
                    result.unwrap();
                    continue;
                }
                let error = result.unwrap_err();
                match database {
                    "missing" | "legacy" | "malformed" => assert!(
                        matches!(&error, Error::DatabaseNotExist { database: name } if name == database),
                        "{error:?}"
                    ),
                    "column" | "table" | "catalog" => {
                        let (kind, name) = match database {
                            "column" => ("COLUMN", "age"),
                            "table" => ("table", "source_table"),
                            _ => ("CATALOG", "warehouse"),
                        };
                        assert!(
                            matches!(&error, Error::RestApi {
                                source: RestError::NoSuchResource { resource_type, resource_name, message }
                            } if resource_type.as_deref() == Some(kind)
                                && resource_name.as_deref() == Some(name)
                                && message == "missing resource"),
                            "{error:?}"
                        );
                    }
                    "duplicate" => assert!(
                        matches!(&error, Error::TableAlreadyExist { full_name }
                            if full_name == "duplicate.new_table"),
                        "{error:?}"
                    ),
                    _ => assert!(
                        matches!(
                            &error,
                            Error::RestApi {
                                source: RestError::Forbidden { .. }
                            }
                        ),
                        "{error:?}"
                    ),
                }
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn test_rest_catalog_optional_warehouse() {
        use axum::extract::Query;
        use axum::routing::get;
        use axum::{Json, Router};

        let app = Router::new().route(
            "/v1/config",
            get(|Query(query): Query<HashMap<String, String>>| async move {
                if let Some(warehouse) = query.get("warehouse") {
                    assert_eq!(warehouse, "explicit");
                }
                Json(serde_json::json!({
                    "defaults": {"warehouse": "server-default"}, "overrides": {}
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for warehouse in [None, Some(""), Some("explicit")] {
            let mut options = Options::new();
            options.set(CatalogOptions::URI, format!("http://{address}"));
            options.set("token.provider", "bear");
            options.set("token", "test-token");
            if let Some(value) = warehouse {
                options.set(CatalogOptions::WAREHOUSE, value);
            }
            let catalog = RESTCatalog::new(options, true).await.unwrap();
            assert_eq!(catalog.warehouse(), warehouse.unwrap_or("server-default"));
        }
        server.abort();
    }

    #[tokio::test]
    async fn test_server_cache_options_share_one_catalog_cache_across_table_loads() {
        use crate::spec::{DataType, IntType};
        use axum::routing::get;
        use axum::{Json, Router};

        let directory = tempfile::tempdir().unwrap();
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let response = serde_json::json!({
            "id": "table-uuid", "database": "default", "name": "t",
            "path": directory.path().to_str().unwrap(), "isExternal": false,
            "schemaId": 0, "schema": schema
        });
        // Defaults are overridden by the client, while server overrides win over both.
        for (client_enabled, server_override, expected_enabled) in [
            (None, None, true),
            (Some("false"), None, false),
            (Some("true"), Some("false"), false),
            (Some("false"), Some("true"), true),
        ] {
            let mut overrides = HashMap::new();
            if let Some(value) = server_override {
                overrides.insert(CatalogOptions::LOCAL_CACHE_ENABLED, value);
            }
            let config = serde_json::json!({
                "defaults": {"local-cache.enabled": "true", "local-cache.max-size": "1 MiB"},
                "overrides": overrides
            });
            let table_response = response.clone();
            let app = Router::new()
                .route("/v1/config", get(move || async move { Json(config) }))
                .route(
                    "/v1/databases/default/tables/t",
                    get(move || async move { Json(table_response) }),
                );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let mut options = Options::new();
            options.set(CatalogOptions::URI, format!("http://{address}"));
            options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
            options.set(CatalogOptions::TOKEN, "test-token");
            if let Some(value) = client_enabled {
                options.set(CatalogOptions::LOCAL_CACHE_ENABLED, value);
            }
            let catalog = RESTCatalog::new(options, true).await.unwrap();
            let identifier = Identifier::new("default", "t");
            let first = catalog.get_table(&identifier).await.unwrap();
            let second = catalog.get_table(&identifier).await.unwrap();
            let first_cache = first.file_io().local_cache();
            let second_cache = second.file_io().local_cache();
            assert_eq!(catalog.local_cache.is_some(), expected_enabled);
            assert_eq!(first_cache.is_some(), expected_enabled);
            assert_eq!(second_cache.is_some(), expected_enabled);
            if let Some(cache) = &catalog.local_cache {
                // Sharing this manager also shares its configured capacity budget.
                assert!(Arc::ptr_eq(cache, first_cache.as_ref().unwrap()));
                assert!(Arc::ptr_eq(cache, second_cache.as_ref().unwrap()));
                assert_eq!(
                    catalog
                        .options
                        .get(CatalogOptions::LOCAL_CACHE_MAX_SIZE)
                        .unwrap(),
                    "1 MiB"
                );
            }
            server.abort();
        }
    }

    #[tokio::test]
    async fn test_rest_catalog_builds_local_cache_from_client_options() {
        let mut options = Options::new();
        options.set(CatalogOptions::URI, "http://localhost:1");
        options.set(CatalogOptions::WAREHOUSE, "test-warehouse");
        options.set("token.provider", "bear");
        options.set("token", "test-token");
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");

        let catalog = RESTCatalog::new(options, false).await.unwrap();

        assert!(catalog.has_local_cache());
    }

    #[test]
    fn test_shared_cache_catalog_init_does_not_block_current_thread_runtime() {
        use std::fs::File;
        use std::sync::mpsc;
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let mut options = Options::new();
        options.set(CatalogOptions::URI, "http://localhost:1");
        options.set(CatalogOptions::WAREHOUSE, "test-warehouse");
        options.set("token.provider", "bear");
        options.set("token", "test-token");
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        options.set(CatalogOptions::LOCAL_CACHE_SHARED, "true");
        options.set(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "1 MiB");
        options.set(
            CatalogOptions::LOCAL_CACHE_DIR,
            directory.path().to_str().unwrap(),
        );
        drop(crate::io::cache::create_local_cache_with_namespace(&options, &options).unwrap());
        let gate = File::open(
            directory
                .path()
                .join("paimon-shared-local-cache-v1/directory.lock"),
        )
        .unwrap();
        gate.lock().unwrap();

        let (tx, rx) = mpsc::channel();
        let catalog_thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    tx.send(()).unwrap();
                });
                RESTCatalog::new(options, false).await.unwrap();
            });
        });
        let runtime_progressed = rx.recv_timeout(Duration::from_secs(2)).is_ok();
        drop(gate);
        catalog_thread.join().unwrap();
        assert!(
            runtime_progressed,
            "catalog initialization blocked the runtime"
        );
    }

    #[test]
    fn test_tag_error_mapping() {
        let identifier = Identifier::new("db", "table");
        let error = |resource_type: &str| Error::RestApi {
            source: RestError::NoSuchResource {
                resource_type: Some(resource_type.to_string()),
                resource_name: None,
                message: "missing".to_string(),
            },
        };

        assert!(matches!(
            map_rest_error_for_tag(error("TAG"), &identifier, "release", None),
            Error::TagNotExist { .. }
        ));
        assert!(matches!(
            map_rest_error_for_tag(error("SNAPSHOT"), &identifier, "release", Some(7)),
            Error::SnapshotNotExist { snapshot_id: 7 }
        ));
        // Java compares resource types exactly. Other 404 resources describe
        // a missing table, including noncanonical lowercase names.
        for resource_type in ["TABLE", "OTHER", "tag", "snapshot"] {
            assert!(matches!(
                map_rest_error_for_tag(error(resource_type), &identifier, "release", None),
                Error::TableNotExist { full_name } if full_name == "db.table"
            ));
        }
    }

    #[test]
    fn test_tag_error_mapping_preserves_missing_latest_snapshot() {
        let identifier = Identifier::new("db", "table");
        for name in [None, Some("null"), Some("7")] {
            let error = Error::RestApi {
                source: RestError::NoSuchResource {
                    resource_type: Some("SNAPSHOT".to_string()),
                    resource_name: name.map(str::to_string),
                    message: "missing latest snapshot".to_string(),
                },
            };
            let mapped = map_rest_error_for_tag(error, &identifier, "release", None);
            if name == Some("7") {
                assert!(matches!(mapped, Error::SnapshotNotExist { snapshot_id: 7 }));
            } else {
                assert!(matches!(mapped, Error::RestApi {
                    source: RestError::NoSuchResource { resource_type, resource_name, message }
                } if resource_type.as_deref() == Some("SNAPSHOT")
                    && resource_name.as_deref() == name
                    && message == "missing latest snapshot"));
            }
        }
    }

    #[test]
    fn test_tag_error_mapping_preserves_unimplemented_endpoint() {
        let error = Error::RestApi {
            source: RestError::NotImplemented {
                message: "tag endpoint unavailable".to_string(),
            },
        };
        assert!(matches!(
            map_rest_error_for_tag(error, &Identifier::new("db", "table"), "release", None),
            Error::RestApi { source: RestError::NotImplemented { message } }
                if message == "tag endpoint unavailable"
        ));
    }

    #[test]
    fn test_column_error_mapping() {
        let identifier = Identifier::new("db", "table");

        let not_exist = Error::RestApi {
            source: RestError::NoSuchResource {
                resource_type: Some("column".to_string()),
                resource_name: Some("age".to_string()),
                message: "missing".to_string(),
            },
        };
        match map_rest_error_for_table(not_exist, &identifier) {
            Error::ColumnNotExist { full_name, column } => {
                assert_eq!(full_name, "db.table");
                assert_eq!(column, "age");
            }
            other => panic!("expected ColumnNotExist, got {other:?}"),
        }

        let already_exist = Error::RestApi {
            source: RestError::AlreadyExists {
                resource_type: Some("COLUMN".to_string()),
                resource_name: Some("age".to_string()),
                message: "exists".to_string(),
            },
        };
        match map_rest_error_for_table(already_exist, &identifier) {
            Error::ColumnAlreadyExist { full_name, column } => {
                assert_eq!(full_name, "db.table");
                assert_eq!(column, "age");
            }
            other => panic!("expected ColumnAlreadyExist, got {other:?}"),
        }

        // A table-level 404 (no `column` resource type) must still map to
        // `TableNotExist`, not a column error.
        let table_missing = Error::RestApi {
            source: RestError::NoSuchResource {
                resource_type: None,
                resource_name: None,
                message: "missing".to_string(),
            },
        };
        assert!(matches!(
            map_rest_error_for_table(table_missing, &identifier),
            Error::TableNotExist { .. }
        ));
    }

    #[tokio::test]
    async fn test_rest_rejects_reserved_table_names_before_sending_requests() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::spec::{DataType, IntType};
        use axum::{http::StatusCode, Router};

        let requests = Arc::new(AtomicUsize::new(0));
        let captured = Arc::clone(&requests);
        let app = Router::new().fallback(move || async move {
            captured.fetch_add(1, Ordering::Relaxed);
            StatusCode::BAD_REQUEST
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut options = Options::new();
        options.set(CatalogOptions::URI, format!("http://{address}"));
        options.set(CatalogOptions::WAREHOUSE, "test-warehouse");
        options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
        options.set(CatalogOptions::TOKEN, "test-token");
        let catalog = RESTCatalog::new(options, false).await.unwrap();
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let source = Identifier::new("default", "events");

        for name in ["events$branch_dev", "events$snapshots"] {
            let destination = Identifier::new("default", name);
            let creation = catalog
                .create_table(&destination, schema.clone(), true)
                .await;
            let rename = catalog.rename_table(&source, &destination, true).await;
            assert!(
                matches!(creation, Err(Error::IdentifierInvalid { .. })),
                "{creation:?}"
            );
            assert!(
                matches!(rename, Err(Error::IdentifierInvalid { .. })),
                "{rename:?}"
            );
        }
        assert_eq!(requests.load(Ordering::Relaxed), 0);
        server.abort();
    }
}
