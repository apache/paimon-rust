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

//! REST API implementation for Paimon.
//!
//! This module provides a REST API client for interacting with
//! Paimon rest catalog services, supporting database operations.

use std::collections::{HashMap, HashSet};

use crate::api::rest_client::HttpClient;
use crate::catalog::{Function, FunctionChange, Identifier, ViewChange, ViewSchema};
use crate::common::{CatalogOptions, Options};
use crate::spec::{Partition, PartitionStatistics, Schema, SchemaChange, Snapshot};
use crate::Result;

use super::api_request::{
    AlterDatabaseRequest, AlterTableRequest, AlterViewRequest, AuthTableQueryRequest,
    CreateBranchRequest, CreateDatabaseRequest, CreateFunctionRequest, CreatePartitionsRequest,
    CreateTableRequest, CreateTagRequest, CreateViewRequest, DropPartitionsRequest,
    DropPolicyRequest, ForwardBranchRequest, ListPartitionsByFilterRequest,
    ListPartitionsByNamesRequest, PolicyRequest, RenameTableRequest, RevokePermissionRequest,
    RollbackTableRequest,
};
use super::api_response::{
    AuthTableQueryResponse, ConfigResponse, ErrorResponse, GetDatabaseResponse,
    GetFunctionResponse, GetTableResponse, GetTagResponse, GetViewResponse, ListBranchesResponse,
    ListDatabasesResponse, ListFunctionDetailsResponse, ListFunctionsResponse,
    ListPartitionsResponse, ListPermissionsResponse, ListPoliciesResponse, ListTablesResponse,
    ListTagsResponse, ListViewsResponse, PagedList,
};
use super::auth::{AuthProviderFactory, RESTAuthFunction};
use super::management::{
    bad_request, DataPolicy, ListPermissionsRequest, ListPoliciesRequest, PermissionAssignment,
    PermissionResource, PolicyType,
};
use super::model::Model;
use super::resource_paths::ResourcePaths;
use super::rest_error::RestError;
use super::rest_util::RESTUtil;

mod semantic_view;
pub use semantic_view::{GetSemanticViewResponse, SemanticViewDefinition};

/// Validate that a string is not empty after trimming.
///
/// # Arguments
/// * `value` - The string to validate.
/// * `field_name` - The name of the field for error messages.
///
/// # Returns
/// `Ok(())` if valid, `Err` if empty.
fn validate_non_empty(value: &str, field_name: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(crate::Error::ConfigInvalid {
            message: format!("{field_name} cannot be empty"),
        });
    }
    Ok(())
}

/// Validate that multiple strings are not empty after trimming.
///
/// # Arguments
/// * `values` - Slice of (value, field_name) pairs to validate.
///
/// # Returns
/// `Ok(())` if all valid, `Err` if any is empty.
fn validate_non_empty_multi(values: &[(&str, &str)]) -> Result<()> {
    for (value, field_name) in values {
        validate_non_empty(value, field_name)?;
    }
    Ok(())
}

/// `url` normalizes dot segments even when their dots are percent encoded.
/// Reject them before a metadata request can be redirected to a parent resource.
fn validate_resource_path(values: &[(&str, &str)]) -> Result<()> {
    validate_non_empty_multi(values)?;
    for (value, field_name) in values {
        if matches!(*value, "." | "..") {
            return Err(crate::Error::ConfigInvalid {
                message: format!("{field_name} must not be a dot path segment"),
            });
        }
    }
    Ok(())
}

/// The canonical `(database, table)` of a policy resource, shared by all three calls.
fn policy_table(resource: PermissionResource) -> Result<(String, String)> {
    resource.validate_policy_attachment()?;
    let resource = resource.canonicalized()?;
    match (resource.database_name(), resource.table_name()) {
        (Some(database), Some(table)) => Ok((database.to_string(), table.to_string())),
        _ => Err(bad_request(
            "A TABLE resource needs both database and table.",
        )),
    }
}

/// REST API wrapper for Paimon catalog operations.
///
/// This struct provides methods for database and table CRUD operations
/// through a REST API client.
pub struct RESTApi {
    client: HttpClient,
    resource_paths: ResourcePaths,
    options: Options,
}

impl RESTApi {
    // Constants for query parameters and headers
    pub const READ_VIA_HEADER: &'static str = "X-Paimon-Read-Via";
    pub const HEADER_PREFIX: &'static str = "header.";
    pub const MAX_RESULTS: &'static str = "maxResults";
    pub const PAGE_TOKEN: &'static str = "pageToken";
    pub const DATABASE_NAME_PATTERN: &'static str = "databaseNamePattern";
    pub const TABLE_NAME_PATTERN: &'static str = "tableNamePattern";
    pub const VIEW_NAME_PATTERN: &'static str = "viewNamePattern";
    pub const FUNCTION_NAME_PATTERN: &'static str = "functionNamePattern";
    pub const PARTITION_NAME_PATTERN: &'static str = "partitionNamePattern";
    /// Bounds one request: catalog services cap the partitions a single call may carry.
    const PARTITION_REQUEST_SIZE: u32 = 1000;
    pub const TABLE_TYPE: &'static str = "tableType";

    /// Create a new RESTApi from options.
    ///
    /// # Arguments
    /// * `options` - The configuration options containing URI, warehouse, etc.
    /// * `config_required` - Whether to fetch config from server and merge with options.
    ///
    /// # Returns
    /// A new RESTApi instance.
    ///
    /// # Errors
    /// Returns an error if required options are missing or if config fetch fails.
    pub async fn new(options: Options, config_required: bool) -> Result<Self> {
        Self::with_auth_factory(
            options,
            config_required,
            AuthProviderFactory::create_auth_provider,
        )
        .await
    }

    pub(super) async fn with_auth_factory(
        options: Options,
        config_required: bool,
        factory: impl FnOnce(&Options) -> Result<Box<dyn super::AuthProvider>>,
    ) -> Result<Self> {
        let uri = options
            .get(CatalogOptions::URI)
            .ok_or_else(|| crate::Error::ConfigInvalid {
                message: "URI cannot be empty".to_string(),
            })?;

        if uri.trim().is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "URI cannot be empty".to_string(),
            });
        }

        let auth_provider = factory(&options)?;
        let mut base_headers: HashMap<String, String> =
            RESTUtil::extract_prefix_map(&options, Self::HEADER_PREFIX);
        // Create auth function first, before making any requests
        let rest_auth_function = RESTAuthFunction::new(base_headers.clone(), auth_provider);

        let mut client = HttpClient::with_user_agent(
            uri,
            Some(rest_auth_function),
            &super::user_agent::rest_user_agent(&options),
        )?;

        let options = if config_required {
            // Match Java: omit missing or empty warehouse query parameters.
            let query_params: Vec<(&str, String)> = options
                .get(CatalogOptions::WAREHOUSE)
                .filter(|warehouse| !warehouse.is_empty())
                .map(|warehouse| (CatalogOptions::WAREHOUSE, warehouse.clone()))
                .into_iter()
                .collect();
            let mut config_response: ConfigResponse = client
                .get(&ResourcePaths::config(), Some(&query_params))
                .await?;

            // Worker reconstruction must retain the catalog type. Protect the
            // destination and identity when the provider requires it.
            let protect_auth =
                AuthProviderFactory::protect_auth_options(&options, &config_response);
            let client_owned = |key: &str| {
                key == CatalogOptions::METASTORE
                    || (protect_auth
                        && (key == CatalogOptions::URI
                            || key.eq_ignore_ascii_case("header.host")
                            || AuthProviderFactory::is_auth_option(key)))
            };
            config_response.defaults.retain(|key, _| !client_owned(key));
            config_response
                .overrides
                .retain(|key, _| !client_owned(key));
            let merged = config_response.merge_options(&options);
            base_headers.extend(RESTUtil::extract_prefix_map(&merged, Self::HEADER_PREFIX));
            if AuthProviderFactory::reuse_after_config(&options) {
                // Keep the session acquired by the config request.
                client.set_auth_headers(base_headers);
            } else {
                let auth_provider = AuthProviderFactory::create_auth_provider(&merged)?;
                client.set_auth_function(RESTAuthFunction::new(base_headers, auth_provider));
            }
            // Server config may carry user-agent.* options; header.User-Agent still wins per request.
            client.set_user_agent(&super::user_agent::rest_user_agent(&merged))?;

            merged
        } else {
            options
        };

        let resource_paths = ResourcePaths::for_catalog_properties(&options);

        Ok(RESTApi {
            client,
            resource_paths,
            options,
        })
    }

    /// Get the options (potentially merged with server config).
    pub fn options(&self) -> &Options {
        &self.options
    }

    // ==================== Database Operations ====================

    /// List all databases.
    pub async fn list_databases(&self) -> Result<Vec<String>> {
        let mut results = Vec::new();
        let mut page_token: Option<String> = None;

        loop {
            let paged = self
                .list_databases_paged(None, page_token.as_deref(), None)
                .await?;
            let is_empty = paged.elements.is_empty();
            results.extend(paged.elements);
            page_token = paged.next_page_token;
            if page_token.is_none() || is_empty {
                break;
            }
        }

        Ok(results)
    }

    /// List databases with pagination.
    pub async fn list_databases_paged(
        &self,
        max_results: Option<u32>,
        page_token: Option<&str>,
        database_name_pattern: Option<&str>,
    ) -> Result<PagedList<String>> {
        let path = self.resource_paths.databases();
        let mut params: Vec<(&str, String)> = Vec::new();

        if let Some(max) = max_results {
            params.push((Self::MAX_RESULTS, max.to_string()));
        }

        if let Some(token) = page_token {
            params.push((Self::PAGE_TOKEN, token.to_string()));
        }

        if let Some(pattern) = database_name_pattern {
            params.push((Self::DATABASE_NAME_PATTERN, pattern.to_string()));
        }

        let response: ListDatabasesResponse = if params.is_empty() {
            self.client.get(&path, None::<&[(&str, &str)]>).await?
        } else {
            self.client.get(&path, Some(&params)).await?
        };

        Ok(PagedList::new(response.databases, response.next_page_token))
    }

    /// Create a new database.
    pub async fn create_database(
        &self,
        name: &str,
        options: Option<HashMap<String, String>>,
    ) -> Result<()> {
        validate_non_empty(name, "database name")?;
        let path = self.resource_paths.databases();
        let request = CreateDatabaseRequest::new(name.to_string(), options.unwrap_or_default());
        let _resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(())
    }

    /// Get database information.
    pub async fn get_database(&self, name: &str) -> Result<GetDatabaseResponse> {
        validate_non_empty(name, "database name")?;
        let path = self.resource_paths.database(name);
        self.client.get(&path, None::<&[(&str, &str)]>).await
    }

    /// Alter database configuration.
    pub async fn alter_database(
        &self,
        name: &str,
        removals: Vec<String>,
        updates: HashMap<String, String>,
    ) -> Result<()> {
        validate_non_empty(name, "database name")?;
        let path = self.resource_paths.database(name);
        let request = AlterDatabaseRequest::new(removals, updates);
        let _resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(())
    }

    /// Drop a database.
    pub async fn drop_database(&self, name: &str) -> Result<()> {
        validate_non_empty(name, "database name")?;
        let path = self.resource_paths.database(name);
        let _resp: serde_json::Value = self.client.delete(&path, None::<&[(&str, &str)]>).await?;
        Ok(())
    }

    // ==================== Model Operations ====================

    /// Create a model and return the metadata stored by the server.
    pub async fn create_model(&self, identifier: &Identifier, request: &Model) -> Result<Model> {
        validate_resource_path(&[
            (identifier.database(), "database name"),
            (identifier.object(), "model name"),
        ])?;
        if request.name != identifier.object() {
            return Err(crate::Error::ConfigInvalid {
                message: "Model request name must match the identifier".into(),
            });
        }
        request.validate()?;
        let path = self.resource_paths.models(identifier.database());
        let model: Model = self.client.post(&path, request).await?;
        model.validate()?;
        Ok(model)
    }

    /// Read the complete model definition.
    pub async fn get_model(&self, identifier: &Identifier) -> Result<Model> {
        validate_resource_path(&[
            (identifier.database(), "database name"),
            (identifier.object(), "model name"),
        ])?;
        let path = self
            .resource_paths
            .model(identifier.database(), identifier.object());
        let model: Model = self.client.get(&path, None::<&[(&str, &str)]>).await?;
        model.validate()?;
        Ok(model)
    }

    /// Follow the cursor even on empty pages, as in Java RESTApi.listDataFromPageApi.
    /// Reject repeated tokens so a malformed response cannot loop forever.
    pub async fn list_models(&self, database: &str) -> Result<Vec<Model>> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ListModelsResponse {
            models: Option<Vec<Model>>,
            next_page_token: Option<String>,
        }

        validate_resource_path(&[(database, "database name")])?;
        let path = self.resource_paths.models(database);
        let mut result = Vec::new();
        let mut params = Vec::new();
        let mut seen_page_tokens = HashSet::new();
        loop {
            let page: ListModelsResponse = self.client.get(&path, Some(&params)).await?;
            for model in page.models.unwrap_or_default() {
                model.validate()?;
                result.push(model);
            }
            let Some(token) = page.next_page_token.filter(|t| !t.is_empty()) else {
                return Ok(result);
            };
            if !seen_page_tokens.insert(token.clone()) {
                return Err(crate::Error::UnexpectedError {
                    message: format!(
                        "REST catalog repeated a model page token for database {database}"
                    ),
                    source: None,
                });
            }
            params = vec![(Self::PAGE_TOKEN, token)];
        }
    }

    /// Delete one model.
    pub async fn drop_model(&self, identifier: &Identifier) -> Result<()> {
        validate_resource_path(&[
            (identifier.database(), "database name"),
            (identifier.object(), "model name"),
        ])?;
        let path = self
            .resource_paths
            .model(identifier.database(), identifier.object());
        self.client.delete_without_response(&path).await
    }

    // ==================== Table Operations ====================

    /// List all tables in a database.
    pub async fn list_tables(&self, database: &str) -> Result<Vec<String>> {
        validate_non_empty(database, "database name")?;

        let mut results = Vec::new();
        let mut page_token: Option<String> = None;

        loop {
            let paged = self
                .list_tables_paged(database, None, page_token.as_deref(), None, None)
                .await?;
            let is_empty = paged.elements.is_empty();
            results.extend(paged.elements);
            page_token = paged.next_page_token;
            if page_token.is_none() || is_empty {
                break;
            }
        }

        Ok(results)
    }

    /// List tables with pagination.
    pub async fn list_tables_paged(
        &self,
        database: &str,
        max_results: Option<u32>,
        page_token: Option<&str>,
        table_name_pattern: Option<&str>,
        table_type: Option<&str>,
    ) -> Result<PagedList<String>> {
        validate_non_empty(database, "database name")?;
        let path = self.resource_paths.tables(Some(database));
        let mut params: Vec<(&str, String)> = Vec::new();

        if let Some(max) = max_results {
            params.push((Self::MAX_RESULTS, max.to_string()));
        }

        if let Some(token) = page_token {
            params.push((Self::PAGE_TOKEN, token.to_string()));
        }

        if let Some(pattern) = table_name_pattern {
            params.push((Self::TABLE_NAME_PATTERN, pattern.to_string()));
        }

        if let Some(ttype) = table_type {
            params.push((Self::TABLE_TYPE, ttype.to_string()));
        }

        let response: ListTablesResponse = if params.is_empty() {
            self.client.get(&path, None::<&[(&str, &str)]>).await?
        } else {
            self.client.get(&path, Some(&params)).await?
        };

        Ok(PagedList::new(
            response.tables.unwrap_or_default(),
            response.next_page_token,
        ))
    }

    /// Create a new table.
    pub async fn create_table(&self, identifier: &Identifier, schema: Schema) -> Result<()> {
        let request = Self::prepare_create_table(identifier, schema)?;
        self.send_create_table(&request).await
    }

    pub(crate) fn prepare_create_table(
        identifier: &Identifier,
        schema: Schema,
    ) -> Result<CreateTableRequest> {
        validate_non_empty_multi(&[
            (identifier.database(), "database name"),
            (identifier.object(), "table name"),
        ])?;
        schema.validate_fields_for_create()?;
        Ok(CreateTableRequest::new(identifier.clone(), schema))
    }

    pub(crate) async fn send_create_table(&self, request: &CreateTableRequest) -> Result<()> {
        let path = self
            .resource_paths
            .tables(Some(request.identifier.database()));
        let _resp: serde_json::Value = self.client.post(&path, request).await?;
        Ok(())
    }

    /// Alter a table's schema by applying a list of schema changes.
    pub async fn alter_table(
        &self,
        identifier: &Identifier,
        changes: Vec<SchemaChange>,
    ) -> Result<()> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        let path = self.resource_paths.table(database, table);
        for change in &changes {
            if let SchemaChange::SetOption { key, .. } = change {
                crate::spec::validate_schema_option(key)?;
            }
        }
        let request = AlterTableRequest::new(changes);
        let _resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(())
    }

    /// Get table information.
    pub async fn get_table(&self, identifier: &Identifier) -> Result<GetTableResponse> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        let path = self.resource_paths.table(database, table);
        self.client.get(&path, None::<&[(&str, &str)]>).await
    }

    /// Resolve a table by its catalog UUID without a second lookup by name.
    pub async fn get_table_by_id(&self, table_id: &str) -> Result<GetTableResponse> {
        validate_non_empty(table_id, "table id")?;
        let path = self.resource_paths.table_by_id(table_id);
        self.client.get(&path, None::<&[(&str, &str)]>).await
    }

    /// Load the latest snapshot and statistics from the catalog.
    pub async fn load_snapshot(
        &self,
        identifier: &Identifier,
    ) -> Result<Option<super::TableSnapshot>> {
        validate_resource_path(&[
            (identifier.database(), "database name"),
            (identifier.object(), "table name"),
        ])?;
        let path = self
            .resource_paths
            .table_snapshot(identifier.database(), identifier.object());
        let response: Option<super::GetTableSnapshotResponse> =
            self.client.get(&path, None::<&[(&str, &str)]>).await?;
        Ok(response.and_then(|response| response.snapshot))
    }

    /// Rename a table.
    pub async fn rename_table(&self, source: &Identifier, destination: &Identifier) -> Result<()> {
        validate_non_empty_multi(&[
            (source.database(), "source database name"),
            (source.object(), "source table name"),
            (destination.database(), "destination database name"),
            (destination.object(), "destination table name"),
        ])?;
        let path = self.resource_paths.rename_table();
        let request = RenameTableRequest::new(source.clone(), destination.clone());
        let _resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(())
    }

    /// Drop a table.
    pub async fn drop_table(&self, identifier: &Identifier) -> Result<()> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        let path = self.resource_paths.table(database, table);
        let _resp: serde_json::Value = self.client.delete(&path, None::<&[(&str, &str)]>).await?;
        Ok(())
    }

    // ==================== View Operations ====================

    /// Create a persistent view.
    pub async fn create_view(&self, identifier: &Identifier, schema: ViewSchema) -> Result<()> {
        let database = identifier.database();
        let view = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (view, "view name")])?;
        let path = self.resource_paths.views(database);
        let request = CreateViewRequest::new(identifier.clone(), schema);
        let _resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(())
    }

    /// Apply all changes to the view in one ordered request.
    pub async fn alter_view(
        &self,
        identifier: &Identifier,
        changes: Vec<ViewChange>,
    ) -> Result<()> {
        let database = identifier.database();
        let view = identifier.object();
        validate_resource_path(&[(database, "database name"), (view, "view name")])?;
        let path = self.resource_paths.view(database, view);
        self.client
            .post_without_response(&path, &AlterViewRequest { changes })
            .await
    }

    /// Rename a persistent view using Java's shared rename request.
    pub async fn rename_view(&self, source: &Identifier, destination: &Identifier) -> Result<()> {
        validate_non_empty_multi(&[
            (source.database(), "source database name"),
            (source.object(), "source view name"),
            (destination.database(), "destination database name"),
            (destination.object(), "destination view name"),
        ])?;
        let path = self.resource_paths.rename_view();
        let request = RenameTableRequest::new(source.clone(), destination.clone());
        self.client.post_without_response(&path, &request).await
    }

    /// List persistent views in a database.
    pub async fn list_views(&self, database: &str) -> Result<Vec<String>> {
        validate_non_empty(database, "database name")?;
        let mut results = Vec::new();
        let mut page_token = None;
        loop {
            let page = self
                .list_views_paged(database, None, page_token.as_deref(), None)
                .await?;
            let is_empty = page.elements.is_empty();
            results.extend(page.elements);
            page_token = page.next_page_token;
            if page_token.is_none() || is_empty {
                break;
            }
        }
        Ok(results)
    }

    /// List persistent views in a database with pagination.
    pub async fn list_views_paged(
        &self,
        database: &str,
        max_results: Option<u32>,
        page_token: Option<&str>,
        view_name_pattern: Option<&str>,
    ) -> Result<PagedList<String>> {
        validate_non_empty(database, "database name")?;
        let path = self.resource_paths.views(database);
        let mut params = Vec::new();
        if let Some(max_results) = max_results {
            params.push((Self::MAX_RESULTS, max_results.to_string()));
        }
        if let Some(page_token) = page_token {
            params.push((Self::PAGE_TOKEN, page_token.to_string()));
        }
        if let Some(view_name_pattern) = view_name_pattern {
            params.push((Self::VIEW_NAME_PATTERN, view_name_pattern.to_string()));
        }
        let response: ListViewsResponse = if params.is_empty() {
            self.client.get(&path, None::<&[(&str, &str)]>).await?
        } else {
            self.client.get(&path, Some(&params)).await?
        };
        Ok(PagedList::new(
            response.views.unwrap_or_default(),
            response.next_page_token,
        ))
    }

    /// Get persistent view information.
    pub async fn get_view(&self, identifier: &Identifier) -> Result<GetViewResponse> {
        let database = identifier.database();
        let view = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (view, "view name")])?;
        let path = self.resource_paths.view(database, view);
        self.client.get(&path, None::<&[(&str, &str)]>).await
    }

    /// Drop a persistent view.
    pub async fn drop_view(&self, identifier: &Identifier) -> Result<()> {
        let database = identifier.database();
        let view = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (view, "view name")])?;
        let path = self.resource_paths.view(database, view);
        let _resp: serde_json::Value = self.client.delete(&path, None::<&[(&str, &str)]>).await?;
        Ok(())
    }

    // ==================== Branch Operations ====================

    /// Create an empty branch or create one from a tag, as in Java `RESTApi`.
    pub async fn create_branch(
        &self,
        identifier: &Identifier,
        branch_name: &str,
        from_tag: Option<&str>,
    ) -> Result<()> {
        validate_resource_path(&[
            (identifier.database(), "database name"),
            (identifier.object(), "table name"),
        ])?;
        let path = self
            .resource_paths
            .branches(identifier.database(), identifier.object());
        let request = CreateBranchRequest {
            branch: branch_name.to_string(),
            from_tag: from_tag.map(str::to_string),
        };
        self.client.post_without_response(&path, &request).await
    }

    /// Drop branch metadata through the catalog's publication protocol.
    pub async fn drop_branch(&self, identifier: &Identifier, branch_name: &str) -> Result<()> {
        validate_resource_path(&[
            (identifier.database(), "database name"),
            (identifier.object(), "table name"),
            (branch_name, "branch name"),
        ])?;
        let path =
            self.resource_paths
                .branch(identifier.database(), identifier.object(), branch_name);
        self.client.delete_without_response(&path).await
    }

    /// Ask the server to fast-forward from a branch. No files are changed locally.
    pub async fn fast_forward(&self, identifier: &Identifier, branch_name: &str) -> Result<()> {
        validate_resource_path(&[
            (identifier.database(), "database name"),
            (identifier.object(), "table name"),
            (branch_name, "branch name"),
        ])?;
        let path = self.resource_paths.forward_branch(
            identifier.database(),
            identifier.object(),
            branch_name,
        );
        self.client
            .post_without_response(&path, &ForwardBranchRequest {})
            .await
    }

    /// List the server's branches, preserving its order and null-list behavior.
    pub async fn list_branches(&self, identifier: &Identifier) -> Result<Vec<String>> {
        validate_resource_path(&[
            (identifier.database(), "database name"),
            (identifier.object(), "table name"),
        ])?;
        let path = self
            .resource_paths
            .branches(identifier.database(), identifier.object());
        let response: ListBranchesResponse =
            self.client.get(&path, None::<&[(&str, &str)]>).await?;
        Ok(response.branches.unwrap_or_default())
    }

    // ==================== Function Operations ====================

    /// Create a persistent function.
    pub async fn create_function(&self, function: &Function) -> Result<()> {
        let database = function.identifier().database();
        validate_resource_path(&[
            (database, "database name"),
            (function.name(), "function name"),
        ])?;
        let path = self.resource_paths.functions(database);
        let request = CreateFunctionRequest::from_function(function);
        let _resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(())
    }

    /// Apply the changes in order in one request, including comment removal.
    pub async fn alter_function(
        &self,
        identifier: &Identifier,
        changes: Vec<FunctionChange>,
    ) -> Result<()> {
        #[derive(serde::Serialize)]
        struct AlterFunctionRequest {
            changes: Vec<FunctionChange>,
        }

        let database = identifier.database();
        let function = identifier.object();
        validate_resource_path(&[(database, "database name"), (function, "function name")])?;
        // RESTFunctionValidator requires at least one letter and a restricted alphabet.
        if !function.bytes().any(|b| b.is_ascii_alphabetic())
            || !function
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Invalid function name: {function}"),
            });
        }
        let path = self.resource_paths.function(database, function);
        self.client
            .post_without_response(&path, &AlterFunctionRequest { changes })
            .await
    }

    /// List persistent functions in a database.
    pub async fn list_functions(&self, database: &str) -> Result<Vec<String>> {
        validate_non_empty(database, "database name")?;
        let mut results = Vec::new();
        let mut page_token = None;
        loop {
            let page = self
                .list_functions_paged(database, None, page_token.as_deref(), None)
                .await?;
            let is_empty = page.elements.is_empty();
            results.extend(page.elements);
            page_token = page.next_page_token;
            if page_token.is_none() || is_empty {
                break;
            }
        }
        Ok(results)
    }

    /// List persistent functions in a database with pagination.
    pub async fn list_functions_paged(
        &self,
        database: &str,
        max_results: Option<u32>,
        page_token: Option<&str>,
        function_name_pattern: Option<&str>,
    ) -> Result<PagedList<String>> {
        validate_resource_path(&[(database, "database name")])?;
        let path = self.resource_paths.functions(database);
        let params = Self::function_params(max_results, page_token, None, function_name_pattern);
        let response: ListFunctionsResponse = self.client.get(&path, Some(&params)).await?;
        Ok(Self::function_page(
            response.functions,
            response.next_page_token,
        ))
    }

    /// List function identifiers across databases without fetching each function.
    pub async fn list_functions_paged_globally(
        &self,
        database_name_pattern: Option<&str>,
        function_name_pattern: Option<&str>,
        max_results: Option<u32>,
        page_token: Option<&str>,
    ) -> Result<PagedList<Identifier>> {
        let path = self.resource_paths.global_functions();
        let params = Self::function_params(
            max_results,
            page_token,
            database_name_pattern,
            function_name_pattern,
        );
        let response: ListFunctionsResponse<Identifier> =
            self.client.get(&path, Some(&params)).await?;
        Ok(Self::function_page(
            response.functions,
            response.next_page_token,
        ))
    }

    /// Read one page of complete function metadata in a single request.
    pub async fn list_function_details_paged(
        &self,
        database: &str,
        max_results: Option<u32>,
        page_token: Option<&str>,
        function_name_pattern: Option<&str>,
    ) -> Result<PagedList<GetFunctionResponse>> {
        validate_resource_path(&[(database, "database name")])?;
        let path = self.resource_paths.function_details(database);
        let params = Self::function_params(max_results, page_token, None, function_name_pattern);
        let response: ListFunctionDetailsResponse = self.client.get(&path, Some(&params)).await?;
        Ok(Self::function_page(
            response.function_details,
            response.next_page_token,
        ))
    }

    fn function_page<T>(items: Option<Vec<T>>, token: Option<String>) -> PagedList<T> {
        // Java treats a null collection as the end, but an empty page can have a cursor.
        match items {
            Some(items) => PagedList::new(items, token),
            None => PagedList::new(Vec::new(), None),
        }
    }

    fn function_params(
        max_results: Option<u32>,
        page_token: Option<&str>,
        database_pattern: Option<&str>,
        function_pattern: Option<&str>,
    ) -> Vec<(&'static str, String)> {
        let mut params = Vec::new();
        if let Some(limit) = max_results.filter(|limit| *limit > 0) {
            params.push((Self::MAX_RESULTS, limit.to_string()));
        }
        if let Some(token) = page_token {
            params.push((Self::PAGE_TOKEN, token.to_string()));
        }
        for (key, pattern) in [
            (Self::DATABASE_NAME_PATTERN, database_pattern),
            (Self::FUNCTION_NAME_PATTERN, function_pattern),
        ] {
            if let Some(pattern) = pattern.filter(|s| !s.is_empty()) {
                params.push((key, pattern.to_string()));
            }
        }
        params
    }

    /// Get persistent function information.
    pub async fn get_function(&self, identifier: &Identifier) -> Result<GetFunctionResponse> {
        let database = identifier.database();
        let function = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (function, "function name")])?;
        let path = self.resource_paths.function(database, function);
        self.client.get(&path, None::<&[(&str, &str)]>).await
    }

    /// Drop a persistent function.
    pub async fn drop_function(&self, identifier: &Identifier) -> Result<()> {
        let database = identifier.database();
        let function = identifier.object();
        validate_resource_path(&[(database, "database name"), (function, "function name")])?;
        let path = self.resource_paths.function(database, function);
        self.client.delete_without_response(&path).await
    }

    // ==================== Partition Operations ====================

    /// Create table partitions in a single REST request.
    pub async fn create_partitions(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        self.create_partitions_with_statistics(
            identifier,
            partition_specs,
            ignore_if_exists,
            None,
            false,
        )
        .await
    }

    /// Create table partitions and report statistics for them in a single REST request.
    ///
    /// Statistics are matched to the specs by spec and may cover only some of them.
    /// `replace_statistics` says whether they replace what the catalog holds or add to it, and is
    /// not sent when no statistics are.
    pub async fn create_partitions_with_statistics(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
        ignore_if_exists: bool,
        statistics: Option<Vec<PartitionStatistics>>,
        replace_statistics: bool,
    ) -> Result<()> {
        self.create_partitions_with_options(
            identifier,
            partition_specs,
            ignore_if_exists,
            statistics,
            replace_statistics,
            None,
        )
        .await
    }

    /// Create partitions with aligned statistics and per-partition catalog options.
    pub async fn create_partitions_with_options(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
        ignore_if_exists: bool,
        statistics: Option<Vec<PartitionStatistics>>,
        replace_statistics: bool,
        partition_options: Option<Vec<HashMap<String, String>>>,
    ) -> Result<()> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        if partition_options
            .as_ref()
            .is_some_and(|options| options.len() != partition_specs.len())
        {
            return Err(crate::Error::DataInvalid {
                message: "Partition options must align with partition specs".into(),
                source: None,
            });
        }
        let path = self.resource_paths.partitions(database, table);
        let mut request = CreatePartitionsRequest::new(partition_specs, ignore_if_exists);
        if let Some(statistics) = statistics {
            request = request.with_statistics(statistics, replace_statistics);
        }
        if let Some(options) = partition_options {
            request = request.with_partition_options(options);
        }
        let _resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(())
    }

    /// Unregister table partitions in a single REST request.
    ///
    /// The REST service removes metadata only; it does not delete partition
    /// directories or data files.
    pub async fn drop_partitions(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        let path = self.resource_paths.drop_partitions(database, table);
        let request = DropPartitionsRequest::new(partition_specs, ignore_if_not_exists);
        let _resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(())
    }

    /// List all partitions of a table, paging internally.
    pub async fn list_partitions(&self, identifier: &Identifier) -> Result<Vec<Partition>> {
        self.drain_partitions(identifier, None, None, None).await
    }

    /// List partitions, asking the catalog to return only those whose partition name
    /// matches `partition_name_pattern`.
    ///
    /// The pattern is a pushdown hint: a catalog may apply it partially or not at all, so
    /// the result is a superset of the matching partitions and never misses one. Callers
    /// keep applying their own filter to what comes back.
    pub async fn list_partitions_by_name_pattern(
        &self,
        identifier: &Identifier,
        partition_name_pattern: Option<&str>,
    ) -> Result<Vec<Partition>> {
        self.drain_partitions(
            identifier,
            Some(Self::PARTITION_REQUEST_SIZE),
            partition_name_pattern,
            None,
        )
        .await
    }

    /// List partitions, asking the catalog to return only those matching `filter`, a partition
    /// predicate in the REST catalog predicate JSON format, together with
    /// `partition_name_pattern` when one is given.
    ///
    /// Like the pattern, the filter is a pushdown hint: a catalog may apply it partially or not
    /// at all, so callers keep applying their own filter to what comes back.
    pub async fn list_partitions_by_filter(
        &self,
        identifier: &Identifier,
        filter: &str,
        partition_name_pattern: Option<&str>,
    ) -> Result<Vec<Partition>> {
        self.drain_partitions(
            identifier,
            Some(Self::PARTITION_REQUEST_SIZE),
            partition_name_pattern,
            Some(filter),
        )
        .await
    }

    /// List one page of partitions matching `filter`. See [`Self::list_partitions_by_filter`].
    pub async fn list_partitions_by_filter_paged(
        &self,
        identifier: &Identifier,
        filter: &str,
        max_results: Option<u32>,
        page_token: Option<&str>,
        partition_name_pattern: Option<&str>,
    ) -> Result<PagedList<Partition>> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        let path = self
            .resource_paths
            .list_partitions_by_filter(database, table);
        let request = ListPartitionsByFilterRequest::new(
            filter.to_string(),
            partition_name_pattern
                .filter(|pattern| !pattern.is_empty())
                .map(str::to_string),
            max_results,
            page_token.map(str::to_string),
        );
        let response: ListPartitionsResponse = self.client.post(&path, &request).await?;
        Ok(PagedList::new(
            response.partitions.unwrap_or_default(),
            response.next_page_token,
        ))
    }

    /// Return those of the given complete partition specs that are registered.
    ///
    /// The specs go out in one request, so callers bound how many they send at once.
    pub async fn list_partitions_by_names(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
    ) -> Result<Vec<Partition>> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        let path = self
            .resource_paths
            .list_partitions_by_names(database, table);
        let request = ListPartitionsByNamesRequest::new(partition_specs);
        let response: ListPartitionsResponse = self.client.post(&path, &request).await?;
        Ok(response.partitions.unwrap_or_default())
    }

    async fn drain_partitions(
        &self,
        identifier: &Identifier,
        max_results: Option<u32>,
        partition_name_pattern: Option<&str>,
        filter: Option<&str>,
    ) -> Result<Vec<Partition>> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;

        let mut results = Vec::new();
        let mut page_token: Option<String> = None;
        let mut seen_page_tokens = HashSet::new();

        loop {
            let paged = match filter {
                Some(filter) => {
                    self.list_partitions_by_filter_paged(
                        identifier,
                        filter,
                        max_results,
                        page_token.as_deref(),
                        partition_name_pattern,
                    )
                    .await?
                }
                None => {
                    self.list_partitions_paged(
                        identifier,
                        max_results,
                        page_token.as_deref(),
                        partition_name_pattern,
                    )
                    .await?
                }
            };
            results.extend(paged.elements);

            let Some(next_page_token) = paged.next_page_token.filter(|token| !token.is_empty())
            else {
                break;
            };
            if !seen_page_tokens.insert(next_page_token.clone()) {
                return Err(crate::Error::UnexpectedError {
                    message: format!(
                        "REST catalog returned partition page token '{next_page_token}' more than \
                         once for table {}",
                        identifier.full_name()
                    ),
                    source: None,
                });
            }
            page_token = Some(next_page_token);
        }

        Ok(results)
    }

    /// List partitions with pagination.
    ///
    /// `partition_name_pattern` is a SQL LIKE pattern over partition names, where `%` is
    /// the only wildcard. Like [`Self::list_partitions_by_name_pattern`], it is a hint the
    /// catalog may ignore.
    pub async fn list_partitions_paged(
        &self,
        identifier: &Identifier,
        max_results: Option<u32>,
        page_token: Option<&str>,
        partition_name_pattern: Option<&str>,
    ) -> Result<PagedList<Partition>> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        let path = self.resource_paths.partitions(database, table);
        let mut params: Vec<(&str, String)> = Vec::new();

        if let Some(max) = max_results {
            params.push((Self::MAX_RESULTS, max.to_string()));
        }
        if let Some(token) = page_token {
            params.push((Self::PAGE_TOKEN, token.to_string()));
        }
        if let Some(pattern) = partition_name_pattern.filter(|pattern| !pattern.is_empty()) {
            params.push((Self::PARTITION_NAME_PATTERN, pattern.to_string()));
        }

        let response: ListPartitionsResponse = if params.is_empty() {
            self.client.get(&path, None::<&[(&str, &str)]>).await?
        } else {
            self.client.get(&path, Some(&params)).await?
        };

        Ok(PagedList::new(
            response.partitions.unwrap_or_default(),
            response.next_page_token,
        ))
    }

    // ==================== Token Operations ====================

    /// Load table token for data access.
    ///
    /// Corresponds to Python `RESTApi.load_table_token`.
    pub async fn load_table_token(
        &self,
        identifier: &Identifier,
    ) -> Result<super::api_response::GetTableTokenResponse> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        let path = self.resource_paths.table_token(database, table);
        self.client.get(&path, None::<&[(&str, &str)]>).await
    }

    /// Fetch the per-user row filter and column masking for a `query-auth.enabled`
    /// table. `select` is the query's projected columns (`None` = all columns).
    pub async fn auth_table_query(
        &self,
        identifier: &Identifier,
        select: Option<Vec<String>>,
    ) -> Result<AuthTableQueryResponse> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        let path = self.resource_paths.auth_table(database, table);
        let request = AuthTableQueryRequest::new(select);
        self.client.post(&path, &request).await
    }

    // ==================== Permission Management ====================
    //
    // Experimental REST management API (Java `RESTPermissionManagement`).

    /// List the direct assignments on one exact resource or scope: the server synthesizes none
    /// of those inherited through `CATALOG_ALL` / `DATABASE_ALL`, and may still list expired ones.
    pub async fn list_permissions_paged(
        &self,
        request: &ListPermissionsRequest,
    ) -> Result<PagedList<PermissionAssignment>> {
        let params = request.query_params()?;
        let response: ListPermissionsResponse = self
            .client
            .get(&self.resource_paths.permissions(), Some(&params))
            .await?;
        Ok(PagedList::new(
            response.permissions,
            response.next_page_token,
        ))
    }

    /// Grant an assignment, replacing the expiry and column range of an identical one.
    pub async fn grant_permission(&self, assignment: &PermissionAssignment) -> Result<()> {
        let assignment = assignment.clone().canonicalized()?;
        let path = self.resource_paths.grant_permission();
        let _resp: serde_json::Value = self.client.post(&path, &assignment).await?;
        Ok(())
    }

    /// Revoke an assignment by identity; revoking an absent one succeeds.
    pub async fn revoke_permission(
        &self,
        resource: &PermissionResource,
        access: &str,
        principal: &str,
    ) -> Result<()> {
        let request = RevokePermissionRequest::new(resource.clone(), access, principal)?;
        let path = self.resource_paths.revoke_permission();
        let _resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(())
    }

    // ==================== Tag Operations ====================

    pub async fn create_tag(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
    ) -> Result<()> {
        self.create_tag_with_retention(identifier, tag_name, snapshot_id, None)
            .await
    }

    /// Create a tag, forwarding the optional retention string to the server unchanged.
    pub async fn create_tag_with_retention(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
        time_retained: Option<&str>,
    ) -> Result<()> {
        let database = identifier.database();
        let table = identifier.object();
        // Get and delete put the name in the URL path, so reject dot segments here too.
        validate_resource_path(&[
            (database, "database name"),
            (table, "table name"),
            (tag_name, "tag name"),
        ])?;
        let path = self.resource_paths.tags(database, table);
        let mut request = CreateTagRequest::new(tag_name.to_string(), snapshot_id);
        request.time_retained = time_retained.map(str::to_string);
        self.client.post_without_response(&path, &request).await
    }

    pub async fn get_tag(&self, identifier: &Identifier, tag_name: &str) -> Result<GetTagResponse> {
        let database = identifier.database();
        let table = identifier.object();
        validate_resource_path(&[
            (database, "database name"),
            (table, "table name"),
            (tag_name, "tag name"),
        ])?;
        let path = self.resource_paths.tag(database, table, tag_name);
        let response: GetTagResponse = self.client.get(&path, None::<&[(&str, &str)]>).await?;
        if response.tag_name != tag_name {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "REST catalog returned tag '{}' for requested tag '{tag_name}'",
                    response.tag_name
                ),
                source: None,
            });
        }
        Ok(response)
    }

    /// List every tag name of a table, following nonempty continuation tokens.
    /// Empty pages end listing, as in Java's `PagedList.listAllFromPagedApi`.
    /// Repeated tokens are rejected so a malformed response cannot loop forever.
    pub async fn list_tags(&self, identifier: &Identifier) -> Result<Vec<String>> {
        let mut results = Vec::new();
        let mut page_token: Option<String> = None;
        let mut seen_page_tokens = HashSet::new();
        loop {
            let paged = self
                .list_tags_paged(identifier, None, page_token.as_deref(), None)
                .await?;
            if paged.elements.is_empty() {
                break;
            }
            results.extend(paged.elements);
            let Some(next_page_token) = paged.next_page_token.filter(|token| !token.is_empty())
            else {
                break;
            };
            if !seen_page_tokens.insert(next_page_token.clone()) {
                return Err(crate::Error::UnexpectedError {
                    message: format!(
                        "REST catalog returned tag page token '{next_page_token}' more than \
                         once for table {}",
                        identifier.full_name()
                    ),
                    source: None,
                });
            }
            page_token = Some(next_page_token);
        }
        Ok(results)
    }

    /// Fetch one tag-name page, preserving server ordering and opaque tokens.
    pub async fn list_tags_paged(
        &self,
        identifier: &Identifier,
        max_results: Option<i32>,
        page_token: Option<&str>,
        tag_name_prefix: Option<&str>,
    ) -> Result<PagedList<String>> {
        validate_resource_path(&[
            (identifier.database(), "database name"),
            (identifier.object(), "table name"),
        ])?;
        let mut params = Vec::new();
        if let Some(max_results) = max_results.filter(|value| *value > 0) {
            params.push((Self::MAX_RESULTS, max_results.to_string()));
        }
        if let Some(page_token) = page_token {
            params.push((Self::PAGE_TOKEN, page_token.to_string()));
        }
        if let Some(prefix) = tag_name_prefix.filter(|value| !value.is_empty()) {
            params.push(("tagNamePrefix", prefix.to_string()));
        }
        let path = self
            .resource_paths
            .tags(identifier.database(), identifier.object());
        let response: ListTagsResponse = self.client.get(&path, Some(&params)).await?;
        // Java ends pagination when the response has no tags field, including
        // explicit null, even if a server also returned a continuation token.
        Ok(match response.tags {
            Some(tags) => PagedList::new(tags, response.next_page_token),
            None => PagedList::new(Vec::new(), None),
        })
    }

    pub async fn delete_tag(&self, identifier: &Identifier, tag_name: &str) -> Result<()> {
        let database = identifier.database();
        let table = identifier.object();
        validate_resource_path(&[
            (database, "database name"),
            (table, "table name"),
            (tag_name, "tag name"),
        ])?;
        let path = self.resource_paths.tag(database, table, tag_name);
        self.client.delete_without_response(&path).await
    }

    // ==================== Policy Management ====================
    //
    // Experimental REST management API (Java `RESTPolicyManagement`).

    pub async fn list_policies_paged(
        &self,
        request: &ListPoliciesRequest,
    ) -> Result<PagedList<DataPolicy>> {
        let params = request.query_params()?;
        let (database, table) = policy_table(request.resource.clone())?;
        let path = self.resource_paths.policies(&database, &table);
        let response: ListPoliciesResponse = if params.is_empty() {
            self.client.get(&path, None::<&[(&str, &str)]>).await?
        } else {
            self.client.get(&path, Some(&params)).await?
        };
        Ok(PagedList::new(response.policies, response.next_page_token))
    }

    /// Create a policy on its table. A policy with the same identity surfaces as
    /// `RestError::AlreadyExists` whose `resource_type` is `POLICY`.
    pub async fn create_policy(&self, policy: &DataPolicy) -> Result<()> {
        let (database, table) = policy_table(policy.resource().clone())?;
        let request = PolicyRequest::from(policy);
        let path = self.resource_paths.policies(&database, &table);
        let _resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(())
    }

    /// Drop one policy by identity. `ignore_if_not_exists` swallows a 404 on the policy only:
    /// a 404 on the table still surfaces.
    pub async fn drop_policy(
        &self,
        resource: &PermissionResource,
        policy_type: PolicyType,
        principal: &str,
        column: Option<&str>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let (database, table) = policy_table(resource.clone())?;
        let request = DropPolicyRequest::new(policy_type, principal, column)?;
        let path = self.resource_paths.drop_policy(&database, &table);
        match self
            .client
            .post::<serde_json::Value, _>(&path, &request)
            .await
        {
            Ok(_) => Ok(()),
            Err(crate::Error::RestApi {
                source:
                    RestError::NoSuchResource {
                        resource_type: Some(resource_type),
                        ..
                    },
            }) if ignore_if_not_exists && resource_type == ErrorResponse::RESOURCE_TYPE_POLICY => {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    // ==================== Commit Operations ====================

    pub(crate) async fn commit_lock(
        &self,
        identifier: &Identifier,
        table_uuid: &str,
        commit_user: &str,
        suffix: &str,
    ) -> Result<serde_json::Value> {
        let database = identifier.database();
        let table = identifier.object();
        validate_resource_path(&[(database, "database name"), (table, "table name")])?;
        let path = self.resource_paths.table(database, table);
        let body = serde_json::json!({"tableId": table_uuid, "commitUser": commit_user});
        self.client
            .post(&format!("{path}/commit-lock{suffix}"), &body)
            .await
    }

    /// Commit a snapshot for a table.
    ///
    /// Java RESTApi.commitSnapshot accepts a nullable table UUID. Pass the
    /// UUID from the loaded table whenever available to guard against recreation.
    pub async fn commit_snapshot<'a>(
        &self,
        identifier: &Identifier,
        table_uuid: impl Into<Option<&'a str>>,
        base_snapshot_uuid: Option<&str>,
        snapshot: &Snapshot,
        statistics: &[PartitionStatistics],
    ) -> Result<bool> {
        let database = identifier.database();
        let table = identifier.object();
        validate_non_empty_multi(&[(database, "database name"), (table, "table name")])?;
        let path = self.resource_paths.commit_table(database, table);
        let request = serde_json::json!({
            "tableId": table_uuid.into(),
            "baseSnapshotUuid": base_snapshot_uuid,
            "snapshot": snapshot,
            "statistics": statistics,
        });
        let resp: serde_json::Value = self.client.post(&path, &request).await?;
        Ok(resp
            .get("success")
            .and_then(|v| v.as_bool())
            .unwrap_or(false))
    }

    /// Roll back a table through the server, optionally comparing its identity
    /// and current head. Omitted guards stay omitted on the wire, as in Java.
    pub async fn rollback_to(
        &self,
        identifier: &Identifier,
        instant: &crate::table::Instant,
        from_snapshot: Option<i64>,
        table_uuid: Option<&str>,
    ) -> Result<()> {
        validate_resource_path(&[
            (identifier.database(), "database name"),
            (identifier.object(), "table name"),
        ])?;
        if let crate::table::Instant::Tag { tag_name } = instant {
            validate_non_empty(tag_name, "tag name")?;
        }
        let request = RollbackTableRequest {
            instant: instant.clone(),
            from_snapshot,
            table_id: table_uuid.map(str::to_string),
        };
        let path = self
            .resource_paths
            .rollback(identifier.database(), identifier.object());
        self.client.post_without_response(&path, &request).await
    }
}
