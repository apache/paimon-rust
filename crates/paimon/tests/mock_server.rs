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

//! Mock REST server for testing.
//!
//! This module provides a mock HTTP server that simulates the Paimon REST API
//! for testing purposes.

use axum::{
    extract::{Extension, Json, OriginalUri, Path, Query},
    http::{HeaderMap, StatusCode, Uri},
    response::IntoResponse,
    routing::{delete, get, post},
    serve, Router,
};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::task::JoinHandle;

use paimon::api::{
    AlterDatabaseRequest, AlterTableRequest, AuditRESTResponse, AuthTableQueryResponse,
    ConfigResponse, CreateBranchRequest, CreateFunctionRequest, CreatePartitionsRequest,
    CreateTagRequest, CreateViewRequest, DataPolicy, DropPartitionsRequest, DropPolicyRequest,
    ErrorResponse, GetDatabaseResponse, GetFunctionResponse, GetTableResponse, GetTagResponse,
    GetViewResponse, ListBranchesResponse, ListDatabasesResponse, ListFunctionsResponse,
    ListPartitionsByFilterRequest, ListPartitionsByNamesRequest, ListPartitionsResponse,
    ListPermissionsResponse, ListPoliciesResponse, ListTablesResponse, ListViewsResponse,
    PermissionAssignment, PermissionResource, PolicyRequest, PolicyType, RESTUtil,
    RenameTableRequest, ResourcePaths, ResourceType, RevokePermissionRequest, RollbackTableRequest,
};
use paimon::catalog::{Function, Identifier};
use paimon::io::FileIO;
use paimon::spec::{CommitKind, Partition, Snapshot};
use paimon::table::{Instant, TagManager};

type PartitionPageResponse = (Vec<Partition>, Option<String>);
type PartitionSpecPageResponse = (Vec<HashMap<String, String>>, Option<String>);

fn branch_name_from_uri(uri: &Uri) -> String {
    resource_name_from_uri(uri, "/branches/")
}

fn tag_name_from_uri(uri: &Uri) -> String {
    resource_name_from_uri(uri, "/tags/")
}

fn resource_name_from_uri(uri: &Uri, marker: &str) -> String {
    // Branch and tag paths use Java's form encoding. Decode the raw segment so
    // spaces (`+`) remain distinct from literal plus signs (`%2B`), unlike Axum's Path.
    let (_, suffix) = uri.path().rsplit_once(marker).unwrap();
    RESTUtil::decode_string(suffix.split('/').next().unwrap())
}

#[derive(Clone, Debug, Default)]
struct MockState {
    next_published_error: Option<String>,
    databases: HashMap<String, GetDatabaseResponse>,
    tables: HashMap<String, GetTableResponse>,
    create_table_bodies: Vec<serde_json::Value>,
    get_table_call_counts: HashMap<String, usize>,
    views: HashMap<String, GetViewResponse>,
    functions: HashMap<String, GetFunctionResponse>,
    tags: HashMap<String, GetTagResponse>,
    tags_replaced_on_rollback: HashMap<(String, bool), (String, Snapshot)>,
    catalog_snapshots: HashMap<String, Snapshot>,
    rollback_snapshots: HashMap<(String, i64), Snapshot>,
    create_tag_calls: Vec<(String, String, CreateTagRequest)>,
    get_tag_calls: Vec<(String, String, String)>,
    delete_tag_calls: Vec<(String, String, String)>,
    tag_mutation_error: Option<ErrorResponse>,
    tag_read_error: Option<ErrorResponse>,
    branches: HashMap<String, Vec<String>>,
    drop_branch_calls: Vec<(String, String, String)>,
    fast_forward_calls: Vec<(String, String, String)>,
    branch_mutation_error: Option<ErrorResponse>,
    list_branches_error: Option<ErrorResponse>,
    partitions: HashMap<String, Vec<Partition>>,
    partition_page_responses: HashMap<String, Vec<PartitionPageResponse>>,
    partition_list_call_counts: HashMap<String, usize>,
    partition_list_name_patterns: HashMap<String, Vec<Option<String>>>,
    partition_list_by_names_calls: HashMap<String, Vec<Vec<HashMap<String, String>>>>,
    partition_list_by_filter_requests: HashMap<String, Vec<ListPartitionsByFilterRequest>>,
    list_partitions_by_names_error_status: Option<StatusCode>,
    list_partitions_by_filter_error_status: Option<StatusCode>,
    view_function_endpoints_unsupported: bool,
    drop_view_error_status: Option<StatusCode>,
    drop_function_error_status: Option<StatusCode>,
    list_page_size: Option<usize>,
    no_permission_databases: HashSet<String>,
    no_permission_tables: HashSet<String>,
    table_read_via: HashMap<String, String>,
    create_partitions_calls: Vec<(String, String, CreatePartitionsRequest)>,
    drop_partitions_calls: Vec<(String, String, DropPartitionsRequest)>,
    create_partitions_error_status: Option<StatusCode>,
    create_partitions_statistics_error_status: Option<StatusCode>,
    list_partitions_error_status: Option<StatusCode>,
    permissions: Vec<PermissionAssignment>,
    list_permissions_queries: Vec<HashMap<String, String>>,
    grant_permission_bodies: Vec<serde_json::Value>,
    revoke_permission_bodies: Vec<serde_json::Value>,
    grant_permission_error_status: Option<StatusCode>,
    /// Policies per `"{db}.{table}"`.
    policies: HashMap<String, Vec<DataPolicy>>,
    list_policies_queries: Vec<HashMap<String, String>>,
    create_policy_bodies: Vec<serde_json::Value>,
    drop_policy_bodies: Vec<serde_json::Value>,
    create_policy_error: Option<ErrorResponse>,
    drop_policy_error: Option<ErrorResponse>,
    auth_responses: HashMap<String, AuthTableQueryResponse>,
    column_auth: HashMap<String, Vec<String>>,
    /// The `select` of every auth request, per `"{db}.{table}"`.
    auth_selects: HashMap<String, Vec<Option<Vec<String>>>>,
    uuid_after_auth: HashMap<String, String>,
    uuid_after_calls: HashMap<String, (String, usize)>,
    /// ECS metadata role name (for token loader testing)
    ecs_role_name: Option<String>,
    /// ECS metadata token (for token loader testing)
    ecs_token: Option<serde_json::Value>,
}

/// Match a partition spec against a partition-name pattern the way a catalog would.
///
/// Only the pattern shape clients send is understood: `key=value` segments joined by `/`,
/// optionally ending in a `/%` wildcard. Values are compared unescaped, so a test that
/// needs escaping should assert the pattern the client sent instead of the rows returned.
fn partition_spec_matches_name_pattern(spec: &HashMap<String, String>, pattern: &str) -> bool {
    let prefix = pattern.strip_suffix("/%");
    let segments = prefix.unwrap_or(pattern).split('/').collect::<Vec<_>>();
    if prefix.is_none() && segments.len() != spec.len() {
        return false;
    }
    segments.iter().all(|segment| {
        segment
            .split_once('=')
            .is_some_and(|(key, value)| spec.get(key).map(String::as_str) == Some(value))
    })
}

fn partition_from_spec(spec: HashMap<String, String>) -> Partition {
    Partition {
        spec,
        record_count: Partition::UNKNOWN,
        file_size_in_bytes: Partition::UNKNOWN,
        file_count: Partition::UNKNOWN,
        last_file_creation_time: Partition::UNKNOWN,
        total_buckets: 0,
        done: false,
        created_at: None,
        created_by: None,
        updated_at: None,
        updated_by: None,
        options: None,
    }
}

fn tag_snapshot(id: i64) -> Snapshot {
    Snapshot::builder()
        .version(3)
        .id(id)
        .schema_id(0)
        .base_manifest_list("base-list".to_string())
        .delta_manifest_list("delta-list".to_string())
        .commit_user("test-user".to_string())
        .commit_identifier(0)
        .commit_kind(CommitKind::APPEND)
        .time_millis(1000)
        .build()
}

fn resource_error(
    status: StatusCode,
    resource_type: &str,
    resource_name: &str,
) -> axum::response::Response {
    let message = if status == StatusCode::CONFLICT {
        "Already Exists"
    } else {
        "Not Found"
    };
    let error = ErrorResponse::new(
        Some(resource_type.to_string()),
        Some(resource_name.to_string()),
        Some(message.to_string()),
        Some(status.as_u16() as i32),
    );
    (status, Json(error)).into_response()
}

fn paginate<T: Clone>(
    items: Vec<T>,
    params: &HashMap<String, String>,
    page_size: Option<usize>,
) -> (Vec<T>, Option<String>) {
    let Some(page_size) = page_size else {
        return (items, None);
    };
    let offset = params
        .get("pageToken")
        .and_then(|token| token.parse::<usize>().ok())
        .unwrap_or(0)
        .min(items.len());
    let end = (offset + page_size).min(items.len());
    let next_page_token = (end < items.len()).then(|| end.to_string());
    (items[offset..end].to_vec(), next_page_token)
}

#[derive(Clone)]
pub struct RESTServer {
    warehouse: String,
    _data_path: String,
    config: ConfigResponse,
    inner: Arc<Mutex<MockState>>,
    resource_paths: ResourcePaths,
    addr: Option<SocketAddr>,
    server_handle: Option<Arc<JoinHandle<()>>>,
}

#[allow(dead_code)]
impl RESTServer {
    /// Create a new RESTServer with initial databases.
    pub fn new(
        warehouse: String,
        _data_path: String,
        config: ConfigResponse,
        initial_dbs: Vec<String>,
    ) -> Self {
        let prefix = config.defaults.get("prefix").cloned().unwrap_or_default();

        // Create database set for initial databases
        let databases: HashMap<String, GetDatabaseResponse> = initial_dbs
            .into_iter()
            .map(|name| {
                let response = GetDatabaseResponse::new(
                    Some(name.clone()),
                    Some(name.clone()),
                    None,
                    HashMap::new(),
                    AuditRESTResponse::new(None, None, None, None, None),
                );
                (name, response)
            })
            .collect();

        RESTServer {
            _data_path,
            config,
            warehouse,
            inner: Arc::new(Mutex::new(MockState {
                databases,
                ..Default::default()
            })),
            resource_paths: ResourcePaths::new(&prefix),
            addr: None,
            server_handle: None,
        }
    }

    // ==================== HTTP Handlers ====================

    /// Handle GET /v1/config - return config for RESTApi initialization.
    pub async fn get_config(
        Query(params): Query<HashMap<String, String>>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        // Check if warehouse parameter matches
        let warehouse_param = params.get("warehouse");
        if let Some(warehouse) = warehouse_param {
            if warehouse != &state.warehouse {
                let err = ErrorResponse::new(
                    None,
                    None,
                    Some(format!("Warehouse {warehouse} not found")),
                    Some(404),
                );
                return (StatusCode::NOT_FOUND, Json(err)).into_response();
            }
        }
        (StatusCode::OK, Json(state.config.clone())).into_response()
    }

    /// Handle GET /databases - list all databases.
    pub async fn list_databases(Extension(state): Extension<Arc<RESTServer>>) -> impl IntoResponse {
        let s = state.inner.lock().unwrap();
        let mut dbs: Vec<String> = s.databases.keys().cloned().collect();
        dbs.sort();
        let response = ListDatabasesResponse::new(dbs, None);
        (StatusCode::OK, Json(response))
    }
    /// Handle POST /databases - create a new database.
    pub async fn create_database(
        Extension(state): Extension<Arc<RESTServer>>,
        Json(payload): Json<serde_json::Value>,
    ) -> impl IntoResponse {
        let name = match payload.get("name").and_then(|n| n.as_str()) {
            Some(n) => n.to_string(),
            None => {
                let err =
                    ErrorResponse::new(None, None, Some("Missing name".to_string()), Some(400));
                return (StatusCode::BAD_REQUEST, Json(err)).into_response();
            }
        };

        let mut s = state.inner.lock().unwrap();
        if let std::collections::hash_map::Entry::Vacant(e) = s.databases.entry(name.clone()) {
            let response = GetDatabaseResponse::new(
                Some(name.clone()),
                Some(name.clone()),
                None,
                HashMap::new(),
                AuditRESTResponse::new(None, None, None, None, None),
            );
            e.insert(response);
            (StatusCode::OK, Json(serde_json::json!(""))).into_response()
        } else {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(name),
                Some("Already Exists".to_string()),
                Some(409),
            );
            (StatusCode::CONFLICT, Json(err)).into_response()
        }
    }
    /// Handle GET /databases/:name - get a specific database.
    pub async fn get_database(
        Path(name): Path<String>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let s = state.inner.lock().unwrap();

        if s.no_permission_databases.contains(&name) {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(name.clone()),
                Some("No Permission".to_string()),
                Some(403),
            );
            return (StatusCode::FORBIDDEN, Json(err)).into_response();
        }

        if let Some(response) = s.databases.get(&name) {
            (StatusCode::OK, Json(response.clone())).into_response()
        } else {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(name.clone()),
                Some("Not Found".to_string()),
                Some(404),
            );
            (StatusCode::NOT_FOUND, Json(err)).into_response()
        }
    }

    /// Handle POST /databases/:name - alter database configuration.
    pub async fn alter_database(
        Path(name): Path<String>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<AlterDatabaseRequest>,
    ) -> impl IntoResponse {
        let mut s = state.inner.lock().unwrap();

        if s.no_permission_databases.contains(&name) {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(name.clone()),
                Some("No Permission".to_string()),
                Some(403),
            );
            return (StatusCode::FORBIDDEN, Json(err)).into_response();
        }

        if let Some(response) = s.databases.get_mut(&name) {
            // Apply removals
            for key in &request.removals {
                response.options.remove(key);
            }
            // Apply updates
            response.options.extend(request.updates);
            (StatusCode::OK, Json(serde_json::json!(""))).into_response()
        } else {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(name.clone()),
                Some("Not Found".to_string()),
                Some(404),
            );
            (StatusCode::NOT_FOUND, Json(err)).into_response()
        }
    }

    /// Handle DELETE /databases/:name - drop a database.
    pub async fn drop_database(
        Path(name): Path<String>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let mut s = state.inner.lock().unwrap();

        if s.no_permission_databases.contains(&name) {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(name.clone()),
                Some("No Permission".to_string()),
                Some(403),
            );
            return (StatusCode::FORBIDDEN, Json(err)).into_response();
        }

        if s.databases.remove(&name).is_some() {
            // Also remove all tables in this database
            let prefix = format!("{name}.");
            s.tables.retain(|key, _| !key.starts_with(&prefix));
            s.partitions.retain(|key, _| !key.starts_with(&prefix));
            s.partition_page_responses
                .retain(|key, _| !key.starts_with(&prefix));
            s.partition_list_call_counts
                .retain(|key, _| !key.starts_with(&prefix));
            s.no_permission_tables
                .retain(|key| !key.starts_with(&prefix));
            (StatusCode::OK, Json(serde_json::json!(""))).into_response()
        } else {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(name.clone()),
                Some("Not Found".to_string()),
                Some(404),
            );
            (StatusCode::NOT_FOUND, Json(err)).into_response()
        }
    }

    /// Handle GET /databases/:db/tables - list all tables in a database.
    pub async fn list_tables(
        Path(db): Path<String>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let s = state.inner.lock().unwrap();

        if s.no_permission_databases.contains(&db) {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(db.clone()),
                Some("No Permission".to_string()),
                Some(403),
            );
            return (StatusCode::FORBIDDEN, Json(err)).into_response();
        }

        if !s.databases.contains_key(&db) {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(db.clone()),
                Some("Not Found".to_string()),
                Some(404),
            );
            return (StatusCode::NOT_FOUND, Json(err)).into_response();
        }

        let prefix = format!("{db}.");
        let mut tables: Vec<String> = s
            .tables
            .keys()
            .filter_map(|key| {
                if key.starts_with(&prefix) {
                    Some(key[prefix.len()..].to_string())
                } else {
                    None
                }
            })
            .collect();
        tables.sort();

        let response = ListTablesResponse::new(Some(tables), None);
        (StatusCode::OK, Json(response)).into_response()
    }

    /// Handle GET /databases/:db/views/:view - get a persistent view.
    pub async fn get_view(
        Path((db, view)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let s = state.inner.lock().unwrap();
        if s.view_function_endpoints_unsupported {
            let err = ErrorResponse::new(
                Some("view".to_string()),
                Some(view),
                Some("Not Implemented".to_string()),
                Some(501),
            );
            return (StatusCode::NOT_IMPLEMENTED, Json(err)).into_response();
        }
        let key = format!("{db}.{view}");
        if let Some(response) = s.views.get(&key) {
            (StatusCode::OK, Json(response.clone())).into_response()
        } else {
            let err = ErrorResponse::new(
                Some("view".to_string()),
                Some(view),
                Some("Not Found".to_string()),
                Some(404),
            );
            (StatusCode::NOT_FOUND, Json(err)).into_response()
        }
    }

    /// Handle DELETE /databases/:db/views/:view - drop a persistent view.
    pub async fn drop_view(
        Path((db, view)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let mut s = state.inner.lock().unwrap();
        if s.view_function_endpoints_unsupported {
            let err = ErrorResponse::new(
                Some("view".to_string()),
                Some(view),
                Some("Not Implemented".to_string()),
                Some(501),
            );
            return (StatusCode::NOT_IMPLEMENTED, Json(err)).into_response();
        }
        if let Some(status) = s.drop_view_error_status {
            let err = ErrorResponse::new(
                Some("view".to_string()),
                Some(view),
                status.canonical_reason().map(ToString::to_string),
                Some(status.as_u16() as i32),
            );
            return (status, Json(err)).into_response();
        }
        let key = format!("{db}.{view}");
        if s.views.remove(&key).is_some() {
            (StatusCode::OK, Json(serde_json::json!(""))).into_response()
        } else {
            let err = ErrorResponse::new(
                Some("view".to_string()),
                Some(view),
                Some("Not Found".to_string()),
                Some(404),
            );
            (StatusCode::NOT_FOUND, Json(err)).into_response()
        }
    }

    /// Handle GET /databases/:db/views - list persistent views.
    pub async fn list_views(
        Path(db): Path<String>,
        Query(params): Query<HashMap<String, String>>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let s = state.inner.lock().unwrap();
        if s.view_function_endpoints_unsupported {
            let err = ErrorResponse::new(
                Some("view".to_string()),
                None,
                Some("Not Implemented".to_string()),
                Some(501),
            );
            return (StatusCode::NOT_IMPLEMENTED, Json(err)).into_response();
        }
        let prefix = format!("{db}.");
        let mut views: Vec<String> = s
            .views
            .keys()
            .filter_map(|key| key.strip_prefix(&prefix).map(ToString::to_string))
            .collect();
        views.sort();
        let (views, next_page_token) = paginate(views, &params, s.list_page_size);
        (
            StatusCode::OK,
            Json(ListViewsResponse::new(views, next_page_token)),
        )
            .into_response()
    }

    /// Handle POST /databases/:db/views - create a persistent view.
    pub async fn create_view(
        Path(db): Path<String>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<CreateViewRequest>,
    ) -> impl IntoResponse {
        let mut s = state.inner.lock().unwrap();
        let view = request.identifier.object().to_string();
        if s.view_function_endpoints_unsupported {
            let err = ErrorResponse::new(
                Some("view".to_string()),
                Some(view),
                Some("Not Implemented".to_string()),
                Some(501),
            );
            return (StatusCode::NOT_IMPLEMENTED, Json(err)).into_response();
        }
        if !s.databases.contains_key(&db) {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(db.clone()),
                Some("Not Found".to_string()),
                Some(404),
            );
            return (StatusCode::NOT_FOUND, Json(err)).into_response();
        }
        let key = format!("{db}.{view}");
        if s.views.contains_key(&key) {
            let err = ErrorResponse::new(
                Some("view".to_string()),
                Some(view),
                Some("Already Exists".to_string()),
                Some(409),
            );
            return (StatusCode::CONFLICT, Json(err)).into_response();
        }
        let response = GetViewResponse::new(
            Some(view.clone()),
            Some(view),
            request.schema,
            AuditRESTResponse::new(None, None, None, None, None),
        );
        s.views.insert(key, response);
        (StatusCode::OK, Json(serde_json::json!(""))).into_response()
    }

    /// Handle GET /databases/:db/functions/:function - get a persistent function.
    pub async fn get_function(
        Path((db, function)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let s = state.inner.lock().unwrap();
        if s.view_function_endpoints_unsupported {
            let err = ErrorResponse::new(
                Some("function".to_string()),
                Some(function),
                Some("Not Implemented".to_string()),
                Some(501),
            );
            return (StatusCode::NOT_IMPLEMENTED, Json(err)).into_response();
        }
        let key = format!("{db}.{function}");
        if let Some(response) = s.functions.get(&key) {
            (StatusCode::OK, Json(response.clone())).into_response()
        } else {
            let err = ErrorResponse::new(
                Some("function".to_string()),
                Some(function),
                Some("Not Found".to_string()),
                Some(404),
            );
            (StatusCode::NOT_FOUND, Json(err)).into_response()
        }
    }

    /// Handle DELETE /databases/:db/functions/:function - drop a persistent function.
    pub async fn drop_function(
        Path((db, function)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let mut s = state.inner.lock().unwrap();
        let status = if s.view_function_endpoints_unsupported {
            Some(StatusCode::NOT_IMPLEMENTED)
        } else {
            s.drop_function_error_status
        };
        if let Some(status) = status {
            let err = ErrorResponse::new(
                Some("function".to_string()),
                Some(function),
                status.canonical_reason().map(ToString::to_string),
                Some(status.as_u16() as i32),
            );
            return (status, Json(err)).into_response();
        }
        if s.functions.remove(&format!("{db}.{function}")).is_some() {
            StatusCode::NO_CONTENT.into_response()
        } else {
            let err = ErrorResponse::new(
                Some("function".to_string()),
                Some(function),
                Some("Not Found".to_string()),
                Some(404),
            );
            (StatusCode::NOT_FOUND, Json(err)).into_response()
        }
    }

    /// Handle GET /databases/:db/functions - list persistent functions.
    pub async fn list_functions(
        Path(db): Path<String>,
        Query(params): Query<HashMap<String, String>>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let s = state.inner.lock().unwrap();
        if s.view_function_endpoints_unsupported {
            let err = ErrorResponse::new(
                Some("function".to_string()),
                None,
                Some("Not Implemented".to_string()),
                Some(501),
            );
            return (StatusCode::NOT_IMPLEMENTED, Json(err)).into_response();
        }
        let prefix = format!("{db}.");
        let mut functions: Vec<String> = s
            .functions
            .keys()
            .filter_map(|key| key.strip_prefix(&prefix).map(ToString::to_string))
            .collect();
        functions.sort();
        let (functions, next_page_token) = paginate(functions, &params, s.list_page_size);
        (
            StatusCode::OK,
            Json(ListFunctionsResponse::new(functions, next_page_token)),
        )
            .into_response()
    }

    /// Handle POST /databases/:db/functions - create a persistent function.
    pub async fn create_function(
        Path(db): Path<String>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<CreateFunctionRequest>,
    ) -> impl IntoResponse {
        let mut s = state.inner.lock().unwrap();
        let function_name = request.name.clone();
        if s.view_function_endpoints_unsupported {
            let err = ErrorResponse::new(
                Some("function".to_string()),
                Some(function_name),
                Some("Not Implemented".to_string()),
                Some(501),
            );
            return (StatusCode::NOT_IMPLEMENTED, Json(err)).into_response();
        }
        if !s.databases.contains_key(&db) {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(db),
                Some("Not Found".to_string()),
                Some(404),
            );
            return (StatusCode::NOT_FOUND, Json(err)).into_response();
        }
        let key = format!("{db}.{function_name}");
        if s.functions.contains_key(&key) {
            let err = ErrorResponse::new(
                Some("function".to_string()),
                Some(function_name),
                Some("Already Exists".to_string()),
                Some(409),
            );
            return (StatusCode::CONFLICT, Json(err)).into_response();
        }
        let function = Function::new(
            Identifier::new(&db, &request.name),
            request.input_params,
            request.return_params,
            request.deterministic,
            request.definitions,
            request.comment,
            request.options,
        );
        s.functions.insert(
            key,
            GetFunctionResponse::from_function(
                &function,
                AuditRESTResponse::new(None, None, None, None, None),
            ),
        );
        (StatusCode::OK, Json(json!({"function": function_name}))).into_response()
    }

    /// Handle POST /databases/:db/tables - create a new table.
    pub async fn create_table(
        Path(db): Path<String>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(payload): Json<serde_json::Value>,
    ) -> impl IntoResponse {
        // Extract table name from payload
        let table_name = payload
            .get("identifier")
            .and_then(|id| id.get("object"))
            .and_then(|o| o.as_str())
            .map(|s| s.to_string());

        let table_name = match table_name {
            Some(name) => name,
            None => {
                let err = ErrorResponse::new(
                    None,
                    None,
                    Some("Missing table name in identifier".to_string()),
                    Some(400),
                );
                return (StatusCode::BAD_REQUEST, Json(err)).into_response();
            }
        };

        let mut s = state.inner.lock().unwrap();
        s.create_table_bodies.push(payload);

        // Check database exists
        if !s.databases.contains_key(&db) {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(db.clone()),
                Some("Not Found".to_string()),
                Some(404),
            );
            return (StatusCode::NOT_FOUND, Json(err)).into_response();
        }

        let key = format!("{db}.{table_name}");
        if s.tables.contains_key(&key) {
            let err = ErrorResponse::new(
                Some("table".to_string()),
                Some(table_name),
                Some("Already Exists".to_string()),
                Some(409),
            );
            return (StatusCode::CONFLICT, Json(err)).into_response();
        }

        // Create table response
        let response = GetTableResponse::new(
            Some(table_name.clone()),
            Some(db.clone()),
            Some(table_name),
            None,
            Some(true),
            None,
            None,
            AuditRESTResponse::new(None, None, None, None, None),
        );
        s.tables.insert(key, response);
        (StatusCode::OK, Json(serde_json::json!(""))).into_response()
    }

    /// Load a registered catalog snapshot, or use the filesystem fixtures.
    pub async fn load_snapshot(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let snapshot = state
            .inner
            .lock()
            .unwrap()
            .catalog_snapshots
            .get(&format!("{db}.{table}"))
            .cloned();
        if let Some(snapshot) = snapshot {
            return (
                StatusCode::OK,
                Json(json!({"snapshot": {"snapshot": snapshot}})),
            )
                .into_response();
        }
        let identifier = Identifier::new(&db, &table);
        let parsed = identifier.parsed_object_name().unwrap();
        let key = format!("{db}.{}", parsed.table());
        let response = state.inner.lock().unwrap().tables.get(&key).cloned();
        let Some(response) = response else {
            return resource_error(StatusCode::NOT_FOUND, "TABLE", &table);
        };
        let location = response.path.unwrap();
        let file_io = paimon::io::FileIO::from_path(&location)
            .unwrap()
            .build()
            .unwrap();
        let manager = paimon::table::SnapshotManager::new(file_io, location)
            .with_branch(parsed.branch_or_default());
        match manager.get_latest_snapshot().await {
            Ok(snapshot) => (
                StatusCode::OK,
                Json(json!({
                    "snapshot": snapshot.map(|snapshot| json!({"snapshot": snapshot}))
                })),
            )
                .into_response(),
            Err(error) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({
                    "code": 500, "message": error.to_string()
                })),
            )
                .into_response(),
        }
    }

    /// Publish a snapshot against the catalog identity and filesystem head.
    pub async fn commit_snapshot(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<serde_json::Value>,
    ) -> impl IntoResponse {
        let identifier = Identifier::new(&db, &table);
        let parsed = identifier.parsed_object_name().unwrap();
        let response = state
            .inner
            .lock()
            .unwrap()
            .tables
            .get(&format!("{db}.{table}"))
            .cloned();
        let Some(response) = response else {
            return resource_error(StatusCode::NOT_FOUND, "TABLE", &table);
        };
        if response.id.as_deref() != request.get("tableId").and_then(|id| id.as_str()) {
            return (StatusCode::OK, Json(json!({"success": false}))).into_response();
        }
        let snapshot: Snapshot = match serde_json::from_value(request["snapshot"].clone()) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"code": 400, "message": error.to_string()})),
                )
                    .into_response();
            }
        };
        let location = response.path.unwrap();
        let file_io = paimon::io::FileIO::from_path(&location)
            .unwrap()
            .build()
            .unwrap();
        let manager = paimon::table::SnapshotManager::new(file_io, location)
            .with_branch(parsed.branch_or_default());
        let published = async {
            let latest = manager.get_latest_snapshot().await?;
            if latest.as_ref().and_then(Snapshot::uuid)
                != request
                    .get("baseSnapshotUuid")
                    .and_then(|uuid| uuid.as_str())
                || snapshot.id() != latest.as_ref().map_or(1, |head| head.id() + 1)
            {
                return Ok(false);
            }
            manager.commit_snapshot(&snapshot).await
        }
        .await;
        match published {
            Ok(true) => match state.inner.lock().unwrap().next_published_error.take() {
                Some(message) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"code": 500, "message": message})),
                )
                    .into_response(),
                None => Json(json!({"success": true})).into_response(),
            },
            Ok(false) => Json(json!({"success": false})).into_response(),
            Err(error) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"code": 500, "message": error.to_string()})),
            )
                .into_response(),
        }
    }

    pub fn fail_after_next_publication(&self, message: &str) {
        self.inner.lock().unwrap().next_published_error = Some(message.to_owned());
    }

    /// Handle GET /databases/:db/tables/:table - get a specific table.
    pub async fn get_table(
        headers: HeaderMap,
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let mut s = state.inner.lock().unwrap();

        let key = format!("{db}.{table}");
        *s.get_table_call_counts.entry(key.clone()).or_default() += 1;
        if let Some(expected) = s.table_read_via.get(&key) {
            if headers
                .get("X-Paimon-Read-Via")
                .and_then(|value| value.to_str().ok())
                != Some(expected)
            {
                return (
                    StatusCode::FORBIDDEN,
                    Json(ErrorResponse::new(
                        Some("table".to_string()),
                        Some(table.clone()),
                        Some("Dependency requires Read-Via".to_string()),
                        Some(403),
                    )),
                )
                    .into_response();
            }
        }
        if s.no_permission_tables.contains(&key) {
            let err = ErrorResponse::new(
                Some("table".to_string()),
                Some(table.clone()),
                Some("No Permission".to_string()),
                Some(403),
            );
            return (StatusCode::FORBIDDEN, Json(err)).into_response();
        }

        if let Some((uuid, remaining)) = s.uuid_after_calls.get_mut(&key) {
            if *remaining == 0 {
                let uuid = uuid.clone();
                s.uuid_after_calls.remove(&key);
                if let Some(t) = s.tables.get_mut(&key) {
                    t.id = Some(uuid);
                }
            } else {
                *remaining -= 1;
            }
        }

        if let Some(response) = s.tables.get(&key) {
            return (StatusCode::OK, Json(response.clone())).into_response();
        }

        if !s.databases.contains_key(&db) {
            let err = ErrorResponse::new(
                Some("database".to_string()),
                Some(db),
                Some("Not Found".to_string()),
                Some(404),
            );
            return (StatusCode::NOT_FOUND, Json(err)).into_response();
        }

        let err = ErrorResponse::new(
            Some("table".to_string()),
            Some(table),
            Some("Not Found".to_string()),
            Some(404),
        );
        (StatusCode::NOT_FOUND, Json(err)).into_response()
    }

    pub async fn auth_table_query(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<paimon::api::AuthTableQueryRequest>,
    ) -> impl IntoResponse {
        let mut s = state.inner.lock().unwrap();
        let key = format!("{db}.{table}");
        s.auth_selects
            .entry(key.clone())
            .or_default()
            .push(request.select.clone());

        // Mirrors the reference server: a null select means the real schema
        // fields, and any column outside the grant denies the query.
        if let Some(allowed) = s.column_auth.get(&key) {
            let requested = request.select.clone().unwrap_or_else(|| {
                s.tables
                    .get(&key)
                    .and_then(|t| t.schema.as_ref())
                    .map(|schema| {
                        schema
                            .fields()
                            .iter()
                            .map(|f| f.name().to_string())
                            .collect()
                    })
                    .unwrap_or_default()
            });
            if let Some(denied) = requested.iter().find(|c| !allowed.contains(c)) {
                return (
                    StatusCode::FORBIDDEN,
                    Json(ErrorResponse::new(
                        Some("table".to_string()),
                        Some(denied.clone()),
                        Some(format!("no permission for column '{denied}'")),
                        Some(403),
                    )),
                )
                    .into_response();
            }
        }

        let response = s.auth_responses.get(&key).cloned().unwrap_or_default();
        drop(s);
        let mut s = state.inner.lock().unwrap();
        if let Some(uuid) = s.uuid_after_auth.remove(&key) {
            if let Some(existing) = s.tables.get_mut(&key) {
                existing.id = Some(uuid);
            }
        }
        (StatusCode::OK, Json(response)).into_response()
    }

    pub fn set_table_uuid_after_calls(
        &self,
        database: &str,
        table: &str,
        uuid: &str,
        after: usize,
    ) {
        let mut s = self.inner.lock().unwrap();
        s.uuid_after_calls
            .insert(format!("{database}.{table}"), (uuid.to_string(), after));
    }

    pub fn set_table_uuid_after_auth(&self, database: &str, table: &str, uuid: &str) {
        let mut s = self.inner.lock().unwrap();
        s.uuid_after_auth
            .insert(format!("{database}.{table}"), uuid.to_string());
    }

    pub fn set_column_auth(&self, database: &str, table: &str, columns: Vec<String>) {
        let mut s = self.inner.lock().unwrap();
        s.column_auth.insert(format!("{database}.{table}"), columns);
    }

    pub fn auth_selects(&self, database: &str, table: &str) -> Vec<Option<Vec<String>>> {
        let s = self.inner.lock().unwrap();
        s.auth_selects
            .get(&format!("{database}.{table}"))
            .cloned()
            .unwrap_or_default()
    }

    /// Handle DELETE /databases/:db/tables/:table - drop a table.
    pub async fn drop_table(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let mut s = state.inner.lock().unwrap();

        let key = format!("{db}.{table}");
        if s.no_permission_tables.contains(&key) {
            let err = ErrorResponse::new(
                Some("table".to_string()),
                Some(table.clone()),
                Some("No Permission".to_string()),
                Some(403),
            );
            return (StatusCode::FORBIDDEN, Json(err)).into_response();
        }

        if s.tables.remove(&key).is_some() {
            s.partitions.remove(&key);
            s.partition_page_responses.remove(&key);
            s.partition_list_call_counts.remove(&key);
            s.no_permission_tables.remove(&key);
            (StatusCode::OK, Json(serde_json::json!(""))).into_response()
        } else {
            let err = ErrorResponse::new(
                Some("table".to_string()),
                Some(table),
                Some("Not Found".to_string()),
                Some(404),
            );
            (StatusCode::NOT_FOUND, Json(err)).into_response()
        }
    }

    /// Handle POST /databases/:db/tables/:table - alter a table.
    ///
    /// The mock does not mutate the stored schema; it only validates that the
    /// table exists, which is enough to exercise the client's alter-table path
    /// (request serialization + 2xx handling).
    pub async fn alter_table(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(_request): Json<AlterTableRequest>,
    ) -> impl IntoResponse {
        let s = state.inner.lock().unwrap();
        let key = format!("{db}.{table}");
        if s.no_permission_tables.contains(&key) {
            let err = ErrorResponse::new(
                Some("table".to_string()),
                Some(table),
                Some("No Permission".to_string()),
                Some(403),
            );
            return (StatusCode::FORBIDDEN, Json(err)).into_response();
        }
        if s.tables.contains_key(&key) {
            (StatusCode::OK, Json(serde_json::json!(""))).into_response()
        } else {
            let err = ErrorResponse::new(
                Some("table".to_string()),
                Some(table),
                Some("Not Found".to_string()),
                Some(404),
            );
            (StatusCode::NOT_FOUND, Json(err)).into_response()
        }
    }

    pub async fn create_tag(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<CreateTagRequest>,
    ) -> impl IntoResponse {
        let key = format!("{db}.{table}.{}", request.tag_name);
        let (location, catalog_snapshot) = {
            let mut state = state.inner.lock().unwrap();
            state
                .create_tag_calls
                .push((db.clone(), table.clone(), request.clone()));
            if let Some(error) = state.tag_mutation_error.clone() {
                return Self::error_response(error);
            }
            let Some(response) = state.tables.get(&format!("{db}.{table}")) else {
                return resource_error(StatusCode::NOT_FOUND, "table", &table);
            };
            let location = response.path.clone();
            if state.tags.contains_key(&key) {
                return resource_error(StatusCode::CONFLICT, "TAG", &request.tag_name);
            }
            let catalog_snapshot = state
                .catalog_snapshots
                .get(&format!("{db}.{table}"))
                .cloned();
            (location, catalog_snapshot)
        };
        let Some(snapshot) =
            Self::tag_target(location.clone(), catalog_snapshot, request.snapshot_id).await
        else {
            let snapshot_id = request.snapshot_id.unwrap_or(1);
            return resource_error(StatusCode::NOT_FOUND, "SNAPSHOT", &snapshot_id.to_string());
        };
        if let Some(manager) = Self::tag_manager(location.as_deref(), &table) {
            if let Err(error) = manager
                .create_with_retention(
                    &request.tag_name,
                    &snapshot,
                    request.time_retained.as_deref(),
                )
                .await
            {
                return Self::error_response(ErrorResponse::new(
                    None,
                    None,
                    Some(error.to_string()),
                    Some(400),
                ));
            }
        }

        let mut state = state.inner.lock().unwrap();
        if state.tags.contains_key(&key) {
            return resource_error(StatusCode::CONFLICT, "TAG", &request.tag_name);
        }
        state.tags.insert(
            key,
            GetTagResponse {
                tag_name: request.tag_name,
                snapshot,
                tag_create_time: None,
                tag_time_retained: request.time_retained,
            },
        );
        (StatusCode::OK, Json(json!(""))).into_response()
    }

    fn tag_manager(location: Option<&str>, table: &str) -> Option<TagManager> {
        let location = location?;
        let path = location.strip_prefix("file://").unwrap_or(location);
        if !std::path::Path::new(path).is_absolute() {
            return None;
        }
        let file_io = FileIO::from_path(path).unwrap().build().unwrap();
        let tags = TagManager::new(file_io, path.to_string());
        let identifier = Identifier::new("test", table);
        match identifier.parsed_object_name().unwrap().branch() {
            Some(branch) if branch != "main" => Some(tags.with_branch(branch)),
            _ => Some(tags),
        }
    }

    fn store_test_tag(
        state: &mut MockState,
        table_key: &str,
        table: &str,
        tag_name: &str,
        snapshot: Snapshot,
    ) {
        let location = state.tables.get(table_key).and_then(|r| r.path.as_deref());
        if let Some(manager) = Self::tag_manager(location, table) {
            assert!(!tag_name.contains('/'));
            std::fs::create_dir_all(manager.tag_directory()).unwrap();
            std::fs::write(
                manager.tag_path(tag_name),
                serde_json::to_vec(&snapshot).unwrap(),
            )
            .unwrap();
        }
        state.tags.insert(
            format!("{table_key}.{tag_name}"),
            GetTagResponse {
                tag_name: tag_name.to_string(),
                snapshot,
                tag_create_time: None,
                tag_time_retained: None,
            },
        );
    }

    /// The snapshot a new tag points at: the catalog's current snapshot when no
    /// id is requested or the id matches it, then table storage when the table
    /// has snapshot files, otherwise a placeholder snapshot 1.
    async fn tag_target(
        location: Option<String>,
        catalog_snapshot: Option<Snapshot>,
        snapshot_id: Option<i64>,
    ) -> Option<Snapshot> {
        if let Some(snapshot) =
            catalog_snapshot.filter(|snapshot| snapshot_id.is_none_or(|id| id == snapshot.id()))
        {
            return Some(snapshot);
        }
        let file_io = location
            .as_deref()
            .and_then(|location| paimon::io::FileIO::from_path(location).ok()?.build().ok());
        if let (Some(location), Some(file_io)) = (location, file_io) {
            let manager = paimon::table::SnapshotManager::new(file_io, location);
            if !manager.list_all_ids().await.unwrap_or_default().is_empty() {
                return match snapshot_id {
                    None => manager.get_latest_snapshot().await.ok().flatten(),
                    Some(id) => manager.get_snapshot(id).await.ok(),
                };
            }
        }
        (snapshot_id.unwrap_or(1) == 1).then(|| tag_snapshot(1))
    }

    /// List tag names in pages of `maxResults` (default 2, so clients must
    /// follow tokens). The token is the last name of the previous page.
    pub async fn list_tags(
        Path((db, table)): Path<(String, String)>,
        Query(params): Query<HashMap<String, String>>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let state = state.inner.lock().unwrap();
        if let Some(error) = state.tag_read_error.clone() {
            return Self::error_response(error);
        }
        if !state.tables.contains_key(&format!("{db}.{table}")) {
            return resource_error(StatusCode::NOT_FOUND, "TABLE", &table);
        }
        let prefix = format!("{db}.{table}.");
        let mut names: Vec<String> = state
            .tags
            .keys()
            .filter_map(|key| key.strip_prefix(&prefix))
            .map(str::to_string)
            .collect();
        names.sort();
        let page_size = params
            .get("maxResults")
            .and_then(|value| value.parse().ok())
            .unwrap_or(2);
        let mut remaining = names
            .into_iter()
            .filter(|name| params.get("pageToken").is_none_or(|token| name > token));
        let page: Vec<String> = remaining.by_ref().take(page_size).collect();
        let next_page_token = remaining.next().and_then(|_| page.last().cloned());
        let response = paimon::api::ListTagsResponse {
            tags: Some(page),
            next_page_token,
        };
        (StatusCode::OK, Json(response)).into_response()
    }

    pub async fn get_tag(
        Path((db, table, _)): Path<(String, String, String)>,
        OriginalUri(uri): OriginalUri,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let tag = tag_name_from_uri(&uri);
        let mut state = state.inner.lock().unwrap();
        state
            .get_tag_calls
            .push((db.clone(), table.clone(), tag.clone()));
        if let Some(error) = state.tag_read_error.clone() {
            return Self::error_response(error);
        }
        if !state.tables.contains_key(&format!("{db}.{table}")) {
            return resource_error(StatusCode::NOT_FOUND, "table", &table);
        }
        match state.tags.get(&format!("{db}.{table}.{tag}")) {
            Some(tag) => (StatusCode::OK, Json(tag.clone())).into_response(),
            None => resource_error(StatusCode::NOT_FOUND, "TAG", &tag),
        }
    }

    pub async fn rollback(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<RollbackTableRequest>,
    ) -> impl IntoResponse {
        let mut state = state.inner.lock().unwrap();
        let key = format!("{db}.{table}");
        let by_tag = matches!(&request.instant, Instant::Tag { .. });
        if let Some((name, snapshot)) = state
            .tags_replaced_on_rollback
            .remove(&(key.clone(), by_tag))
        {
            Self::store_test_tag(&mut state, &key, &table, &name, snapshot);
        }
        let Some(head) = state.catalog_snapshots.get(&key) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if request
            .from_snapshot
            .is_some_and(|expected| head.id() != expected)
            || request.table_id.as_ref()
                != state.tables.get(&key).and_then(|table| table.id.as_ref())
        {
            return StatusCode::CONFLICT.into_response();
        }
        let snapshot = match request.instant {
            Instant::Snapshot { snapshot_id } if snapshot_id == head.id() => head.clone(),
            Instant::Snapshot { snapshot_id } => {
                let Some(snapshot) = state.rollback_snapshots.get(&(key.clone(), snapshot_id))
                else {
                    return resource_error(
                        StatusCode::NOT_FOUND,
                        "SNAPSHOT",
                        &snapshot_id.to_string(),
                    );
                };
                snapshot.clone()
            }
            Instant::Tag { tag_name } => {
                let Some(tag) = state.tags.get(&format!("{key}.{tag_name}")) else {
                    return resource_error(StatusCode::NOT_FOUND, "TAG", &tag_name);
                };
                tag.snapshot.clone()
            }
        };
        let tag_prefix = format!("{key}.");
        let location = state.tables.get(&key).and_then(|r| r.path.as_deref());
        let manager = Self::tag_manager(location, &table);
        state.tags.retain(|key, tag| {
            if key.starts_with(&tag_prefix) && tag.snapshot.id() > snapshot.id() {
                if let Some(manager) = &manager {
                    Self::remove_tag_file(manager, &tag.tag_name);
                }
                return false;
            }
            true
        });
        state.catalog_snapshots.insert(key, snapshot);
        StatusCode::OK.into_response()
    }

    pub async fn delete_tag(
        Path((db, table, _)): Path<(String, String, String)>,
        OriginalUri(uri): OriginalUri,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let tag = tag_name_from_uri(&uri);
        let mut state = state.inner.lock().unwrap();
        state
            .delete_tag_calls
            .push((db.clone(), table.clone(), tag.clone()));
        if let Some(error) = state.tag_mutation_error.clone() {
            return Self::error_response(error);
        }
        let key = format!("{db}.{table}");
        let Some(response) = state.tables.get(&key) else {
            return resource_error(StatusCode::NOT_FOUND, "table", &table);
        };
        let manager = Self::tag_manager(response.path.as_deref(), &table);
        if state.tags.remove(&format!("{key}.{tag}")).is_some() {
            if let Some(manager) = &manager {
                Self::remove_tag_file(manager, &tag);
            }
            (StatusCode::OK, Json(json!(""))).into_response()
        } else {
            resource_error(StatusCode::NOT_FOUND, "TAG", &tag)
        }
    }

    fn remove_tag_file(manager: &TagManager, tag: &str) {
        if let Err(error) = std::fs::remove_file(manager.tag_path(tag)) {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        }
    }

    pub async fn list_branches(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let state = state.inner.lock().unwrap();
        if let Some(error) = state.list_branches_error.clone() {
            return Self::error_response(error);
        }
        let key = format!("{db}.{table}");
        if !state.tables.contains_key(&key) {
            return resource_error(StatusCode::NOT_FOUND, "TABLE", &table);
        }
        let branches = state.branches.get(&key).cloned().unwrap_or_default();
        let response = ListBranchesResponse {
            branches: Some(branches),
        };
        (StatusCode::OK, Json(response)).into_response()
    }

    pub async fn create_branch(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<CreateBranchRequest>,
    ) -> impl IntoResponse {
        let mut state = state.inner.lock().unwrap();
        if let Some(error) = state.branch_mutation_error.clone() {
            return Self::error_response(error);
        }
        let key = format!("{db}.{table}");
        if !state.tables.contains_key(&key) {
            return resource_error(StatusCode::NOT_FOUND, "TABLE", &table);
        }
        if let Some(tag) = &request.from_tag {
            if !state.tags.contains_key(&format!("{key}.{tag}")) {
                return resource_error(StatusCode::NOT_FOUND, "TAG", tag);
            }
        }
        let branches = state.branches.entry(key).or_default();
        if branches.contains(&request.branch) {
            return resource_error(StatusCode::CONFLICT, "BRANCH", &request.branch);
        }
        branches.push(request.branch);
        (StatusCode::OK, Json(json!(""))).into_response()
    }

    pub async fn drop_branch(
        Path((db, table, _)): Path<(String, String, String)>,
        OriginalUri(uri): OriginalUri,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let mut state = state.inner.lock().unwrap();
        let branch = branch_name_from_uri(&uri);
        state
            .drop_branch_calls
            .push((db.clone(), table.clone(), branch.clone()));
        if let Some(error) = state.branch_mutation_error.clone() {
            return Self::error_response(error);
        }
        let key = format!("{db}.{table}");
        if !state.tables.contains_key(&key) {
            return resource_error(StatusCode::NOT_FOUND, "TABLE", &table);
        }
        let removed = state.branches.get_mut(&key).is_some_and(|branches| {
            let before = branches.len();
            branches.retain(|name| name != &branch);
            branches.len() < before
        });
        if !removed {
            return resource_error(StatusCode::NOT_FOUND, "BRANCH", &branch);
        }
        (StatusCode::OK, Json(json!(""))).into_response()
    }

    pub async fn fast_forward(
        Path((db, table, _)): Path<(String, String, String)>,
        OriginalUri(uri): OriginalUri,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let mut state = state.inner.lock().unwrap();
        if let Some(error) = state.branch_mutation_error.clone() {
            return Self::error_response(error);
        }
        let branch = branch_name_from_uri(&uri);
        let key = format!("{db}.{table}");
        if !state.tables.contains_key(&key) {
            return resource_error(StatusCode::NOT_FOUND, "TABLE", &table);
        }
        if !state
            .branches
            .get(&key)
            .is_some_and(|branches| branches.contains(&branch))
        {
            return resource_error(StatusCode::NOT_FOUND, "BRANCH", &branch);
        }
        state.fast_forward_calls.push((db, table, branch));
        (StatusCode::OK, Json(json!(""))).into_response()
    }

    /// Handle POST /databases/:db/tables/:table/partitions - create partitions.
    pub async fn create_partitions(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<CreatePartitionsRequest>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        inner
            .create_partitions_calls
            .push((db.clone(), table.clone(), request.clone()));
        if let Some(status) = inner.create_partitions_error_status {
            let message = if status == StatusCode::CONFLICT {
                "Some partitions already exist"
            } else {
                "Invalid partition request"
            };
            let error = ErrorResponse::new(
                Some("partition".to_string()),
                Some(table.clone()),
                Some(message.to_string()),
                Some(status.as_u16() as i32),
            );
            return (status, Json(error)).into_response();
        }

        let key = format!("{db}.{table}");
        if !inner.tables.contains_key(&key) {
            let error = ErrorResponse::new(
                Some("table".to_string()),
                Some(table),
                Some("Not Found".to_string()),
                Some(404),
            );
            return (StatusCode::NOT_FOUND, Json(error)).into_response();
        }

        let statistics_error = inner.create_partitions_statistics_error_status;
        let registered_partitions = inner.partitions.entry(key).or_default();
        let has_conflict = request
            .partition_specs
            .iter()
            .enumerate()
            .any(|(index, spec)| {
                registered_partitions
                    .iter()
                    .any(|partition| partition.spec == *spec)
                    || request.partition_specs[..index].contains(spec)
            });
        if has_conflict && !request.ignore_if_exists {
            let error = ErrorResponse::new(
                Some("partition".to_string()),
                Some(table),
                Some("Some partitions already exist".to_string()),
                Some(StatusCode::CONFLICT.as_u16() as i32),
            );
            return (StatusCode::CONFLICT, Json(error)).into_response();
        }

        for (index, spec) in request.partition_specs.into_iter().enumerate() {
            let position = registered_partitions
                .iter()
                .position(|partition| partition.spec == spec);
            let partition = if let Some(position) = position {
                &mut registered_partitions[position]
            } else {
                registered_partitions.push(partition_from_spec(spec));
                registered_partitions.last_mut().unwrap()
            };
            if let Some(options) = request
                .partition_options
                .as_ref()
                .and_then(|options| options.get(index))
            {
                partition.options = Some(options.clone());
            }
        }
        if request.partition_statistics.is_some() {
            if let Some(status) = statistics_error {
                return (status, Json(json!({"message": "Statistics update failed"})))
                    .into_response();
            }
        }
        // As the catalog does: a negative field was never measured and leaves the stored value
        // alone; a replacing report overwrites what is stored, any other is added to it.
        let replace = request.replace_statistics.unwrap_or(false);
        for statistic in request.partition_statistics.unwrap_or_default() {
            let Some(partition) = registered_partitions
                .iter_mut()
                .find(|partition| partition.spec == statistic.spec)
            else {
                continue;
            };
            for (stored, reported) in [
                (&mut partition.record_count, statistic.record_count),
                (
                    &mut partition.file_size_in_bytes,
                    statistic.file_size_in_bytes,
                ),
                (&mut partition.file_count, statistic.file_count),
            ] {
                if reported >= 0 {
                    *stored = if replace {
                        reported
                    } else {
                        (*stored).max(0) + reported
                    };
                }
            }
            if statistic.last_file_creation_time >= 0 {
                partition.last_file_creation_time = if replace {
                    statistic.last_file_creation_time
                } else {
                    partition
                        .last_file_creation_time
                        .max(statistic.last_file_creation_time)
                };
            }
        }
        let response = json!({"success": true});
        (StatusCode::OK, Json(response)).into_response()
    }

    /// Handle GET /databases/:db/tables/:table/partitions - list partitions.
    pub async fn list_partitions(
        Path((db, table)): Path<(String, String)>,
        Query(params): Query<HashMap<String, String>>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        let key = format!("{db}.{table}");
        let name_pattern = params.get("partitionNamePattern").cloned();
        inner
            .partition_list_name_patterns
            .entry(key.clone())
            .or_default()
            .push(name_pattern.clone());
        if !inner.tables.contains_key(&key) {
            let error = ErrorResponse::new(
                Some("table".to_string()),
                Some(table),
                Some("Not Found".to_string()),
                Some(404),
            );
            return (StatusCode::NOT_FOUND, Json(error)).into_response();
        }
        if let Some(status) = inner.list_partitions_error_status {
            let error = ErrorResponse::new(
                Some("partition".to_string()),
                Some(table),
                Some("Partition listing is not implemented".to_string()),
                Some(status.as_u16() as i32),
            );
            return (status, Json(error)).into_response();
        }
        if inner.partition_page_responses.contains_key(&key) {
            let request_index = {
                let calls = inner
                    .partition_list_call_counts
                    .entry(key.clone())
                    .or_default();
                let request_index = *calls;
                *calls += 1;
                request_index
            };
            let responses = &inner.partition_page_responses[&key];
            let expected_token = request_index
                .checked_sub(1)
                .and_then(|index| responses.get(index))
                .and_then(|(_, token)| token.clone());
            let actual_token = params.get("pageToken").cloned();
            if actual_token != expected_token || request_index >= responses.len() {
                let error = ErrorResponse::new(
                    Some("partition".to_string()),
                    Some(table),
                    Some(format!(
                        "Invalid page token: expected {expected_token:?}, got {actual_token:?}"
                    )),
                    Some(StatusCode::BAD_REQUEST.as_u16() as i32),
                );
                return (StatusCode::BAD_REQUEST, Json(error)).into_response();
            }
            let (partitions, next_page_token) = responses[request_index].clone();
            return (
                StatusCode::OK,
                Json(ListPartitionsResponse::new(
                    Some(partitions),
                    next_page_token,
                )),
            )
                .into_response();
        }
        let mut partitions = inner.partitions.get(&key).cloned().unwrap_or_default();
        if let Some(pattern) = name_pattern {
            partitions
                .retain(|partition| partition_spec_matches_name_pattern(&partition.spec, &pattern));
        }
        (
            StatusCode::OK,
            Json(ListPartitionsResponse::new(Some(partitions), None)),
        )
            .into_response()
    }

    /// Handle POST /databases/:db/tables/:table/partitions/drop - drop partitions.
    pub async fn drop_partitions(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<DropPartitionsRequest>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        inner
            .drop_partitions_calls
            .push((db.clone(), table.clone(), request.clone()));

        let key = format!("{db}.{table}");
        if !inner.tables.contains_key(&key) {
            let error = ErrorResponse::new(
                Some("table".to_string()),
                Some(table),
                Some("Not Found".to_string()),
                Some(404),
            );
            return (StatusCode::NOT_FOUND, Json(error)).into_response();
        }

        let registered_partitions = inner.partitions.entry(key).or_default();
        let has_missing = request.partition_specs.iter().any(|spec| {
            !registered_partitions
                .iter()
                .any(|partition| partition.spec == *spec)
        });
        if has_missing && !request.ignore_if_not_exists {
            let error = ErrorResponse::new(
                Some("partition".to_string()),
                Some(table),
                Some("Some partitions do not exist".to_string()),
                Some(StatusCode::NOT_FOUND.as_u16() as i32),
            );
            return (StatusCode::NOT_FOUND, Json(error)).into_response();
        }

        registered_partitions
            .retain(|partition| !request.partition_specs.contains(&partition.spec));
        let response = json!({"success": true});
        (StatusCode::OK, Json(response)).into_response()
    }

    /// Handle POST /databases/:db/tables/:table/partitions/list-by-names - look up partitions.
    pub async fn list_partitions_by_names(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<ListPartitionsByNamesRequest>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        let key = format!("{db}.{table}");
        inner
            .partition_list_by_names_calls
            .entry(key.clone())
            .or_default()
            .push(request.specs.clone());
        if !inner.tables.contains_key(&key) {
            let error = ErrorResponse::new(
                Some("table".to_string()),
                Some(table),
                Some("Not Found".to_string()),
                Some(404),
            );
            return (StatusCode::NOT_FOUND, Json(error)).into_response();
        }
        if let Some(status) = inner.list_partitions_by_names_error_status {
            let error = ErrorResponse::new(
                Some("partition".to_string()),
                Some(table),
                Some("Listing partitions by names is not implemented".to_string()),
                Some(status.as_u16() as i32),
            );
            return (status, Json(error)).into_response();
        }
        let partitions = inner
            .partitions
            .get(&key)
            .map(|partitions| {
                partitions
                    .iter()
                    .filter(|partition| request.specs.contains(&partition.spec))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        (
            StatusCode::OK,
            Json(ListPartitionsResponse::new(Some(partitions), None)),
        )
            .into_response()
    }

    /// Handle POST /databases/:db/tables/:table/partitions/list-by-filter - list partitions.
    ///
    /// Like a catalog that does not evaluate predicates yet, this applies the name pattern only
    /// and returns every other registered partition, which the endpoint contract allows.
    pub async fn list_partitions_by_filter(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<ListPartitionsByFilterRequest>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        let key = format!("{db}.{table}");
        inner
            .partition_list_by_filter_requests
            .entry(key.clone())
            .or_default()
            .push(request.clone());
        if !inner.tables.contains_key(&key) {
            let error = ErrorResponse::new(
                Some("table".to_string()),
                Some(table),
                Some("Not Found".to_string()),
                Some(404),
            );
            return (StatusCode::NOT_FOUND, Json(error)).into_response();
        }
        if let Some(status) = inner.list_partitions_by_filter_error_status {
            let error = ErrorResponse::new(
                Some("partition".to_string()),
                Some(table),
                Some("Listing partitions by filter is not implemented".to_string()),
                Some(status.as_u16() as i32),
            );
            return (status, Json(error)).into_response();
        }
        let mut partitions = inner.partitions.get(&key).cloned().unwrap_or_default();
        if let Some(pattern) = &request.partition_name_pattern {
            partitions
                .retain(|partition| partition_spec_matches_name_pattern(&partition.spec, pattern));
        }
        (
            StatusCode::OK,
            Json(ListPartitionsResponse::new(Some(partitions), None)),
        )
            .into_response()
    }

    // ==================== Permission management ====================

    fn same_assignment_identity(left: &PermissionAssignment, right: &PermissionAssignment) -> bool {
        left.resource() == right.resource()
            && left.access() == right.access()
            && left.principal() == right.principal()
    }

    fn bad_request(message: String) -> axum::response::Response {
        let error = ErrorResponse::new(None, None, Some(message), Some(400));
        (StatusCode::BAD_REQUEST, Json(error)).into_response()
    }

    /// Handle GET {prefix}/permissions - direct assignments on the exact resource in the query.
    pub async fn list_permissions(
        Query(params): Query<HashMap<String, String>>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        inner.list_permissions_queries.push(params.clone());
        let Some(resource_type) = params
            .get("resourceType")
            .and_then(|value| value.parse::<ResourceType>().ok())
        else {
            return Self::bad_request("resourceType is required".to_string());
        };
        let locator = |name: &str| params.get(name).map(String::as_str);
        let resource = match PermissionResource::new(
            resource_type,
            locator("database"),
            locator("table"),
            locator("function"),
            locator("view"),
        ) {
            Ok(resource) => resource,
            Err(error) => return Self::bad_request(error.to_string()),
        };
        let matching: Vec<PermissionAssignment> = inner
            .permissions
            .iter()
            .filter(|assignment| assignment.resource() == &resource)
            .filter(|assignment| {
                params
                    .get("principal")
                    .is_none_or(|p| p == assignment.principal())
            })
            .filter(|assignment| {
                params
                    .get("access")
                    .is_none_or(|a| a == assignment.access())
            })
            .cloned()
            .collect();
        let page_size = params
            .get("maxResults")
            .and_then(|value| value.parse().ok());
        let (permissions, next_page_token) = paginate(matching, &params, page_size);
        (
            StatusCode::OK,
            Json(ListPermissionsResponse::new(permissions, next_page_token)),
        )
            .into_response()
    }

    /// Handle POST {prefix}/permissions/grant - upsert by (resource, access, principal).
    pub async fn grant_permission(
        Extension(state): Extension<Arc<RESTServer>>,
        Json(body): Json<serde_json::Value>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        inner.grant_permission_bodies.push(body.clone());
        if let Some(status) = inner.grant_permission_error_status {
            let error = ErrorResponse::new(
                None,
                None,
                Some("forbidden".to_string()),
                Some(status.as_u16() as i32),
            );
            return (status, Json(error)).into_response();
        }
        let assignment: PermissionAssignment = match serde_json::from_value(body) {
            Ok(assignment) => assignment,
            Err(error) => return Self::bad_request(error.to_string()),
        };
        inner
            .permissions
            .retain(|existing| !Self::same_assignment_identity(existing, &assignment));
        inner.permissions.push(assignment);
        StatusCode::OK.into_response()
    }

    /// Handle POST {prefix}/permissions/revoke - idempotent removal by identity.
    pub async fn revoke_permission(
        Extension(state): Extension<Arc<RESTServer>>,
        Json(body): Json<serde_json::Value>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        inner.revoke_permission_bodies.push(body.clone());
        let request: RevokePermissionRequest = match serde_json::from_value(body) {
            Ok(request) => request,
            Err(error) => return Self::bad_request(error.to_string()),
        };
        inner.permissions.retain(|existing| {
            !(existing.resource() == &request.resource
                && existing.access() == request.access
                && existing.principal() == request.principal)
        });
        StatusCode::OK.into_response()
    }

    // ==================== Policy management ====================

    fn policy_identity(policy: &DataPolicy) -> (PolicyType, String, Option<String>) {
        (
            policy.policy_type(),
            policy.principal().to_string(),
            policy
                .column_mask()
                .map(|mask| mask.on_column().to_string()),
        )
    }

    fn error_response(error: ErrorResponse) -> axum::response::Response {
        let status = StatusCode::from_u16(error.code.unwrap_or(500) as u16)
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(error)).into_response()
    }

    fn table_not_found(table: &str) -> axum::response::Response {
        Self::error_response(ErrorResponse::new(
            Some("TABLE".to_string()),
            Some(table.to_string()),
            Some("Table not found".to_string()),
            Some(404),
        ))
    }

    /// Handle GET .../tables/{table}/policies - policies on the table, filtered by identity parts.
    pub async fn list_policies(
        Path((db, table)): Path<(String, String)>,
        Query(params): Query<HashMap<String, String>>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        inner.list_policies_queries.push(params.clone());
        let key = format!("{db}.{table}");
        if !inner.tables.contains_key(&key) {
            return Self::table_not_found(&table);
        }
        let matching: Vec<DataPolicy> = inner
            .policies
            .get(&key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|policy| {
                params
                    .get("type")
                    .is_none_or(|t| t == policy.policy_type().as_str())
            })
            .filter(|policy| {
                params
                    .get("principal")
                    .is_none_or(|p| p == policy.principal())
            })
            .filter(|policy| {
                params.get("column").is_none_or(|column| {
                    policy
                        .column_mask()
                        .is_some_and(|mask| mask.on_column() == column)
                })
            })
            .collect();
        let page_size = params
            .get("maxResults")
            .and_then(|value| value.parse().ok());
        let (policies, next_page_token) = paginate(matching, &params, page_size);
        (
            StatusCode::OK,
            Json(ListPoliciesResponse::new(policies, next_page_token)),
        )
            .into_response()
    }

    /// Handle POST .../tables/{table}/policies - 404 TABLE for an unknown table, 409 POLICY
    /// for a second policy with the same identity.
    pub async fn create_policy(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(body): Json<serde_json::Value>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        inner.create_policy_bodies.push(body.clone());
        if let Some(error) = inner.create_policy_error.clone() {
            return Self::error_response(error);
        }
        let request: PolicyRequest = match serde_json::from_value(body) {
            Ok(request) => request,
            Err(error) => return Self::bad_request(error.to_string()),
        };
        let key = format!("{db}.{table}");
        if !inner.tables.contains_key(&key) {
            return Self::table_not_found(&table);
        }
        let resource = PermissionResource::table(db, table);
        let policy = match (request.row_filter, request.column_mask) {
            (Some(row_filter), None) => {
                DataPolicy::new_row_filter(resource, row_filter, &request.principal)
            }
            (None, Some(column_mask)) => {
                DataPolicy::new_column_mask(resource, column_mask, &request.principal)
            }
            _ => return Self::bad_request("exactly one of rowFilter and columnMask".to_string()),
        };
        let policy = match policy {
            Ok(policy) => policy,
            Err(error) => return Self::bad_request(error.to_string()),
        };
        let existing = inner.policies.entry(key).or_default();
        if existing
            .iter()
            .any(|candidate| Self::policy_identity(candidate) == Self::policy_identity(&policy))
        {
            let (policy_type, principal, column) = Self::policy_identity(&policy);
            let name = match column {
                Some(column) => format!("{policy_type}:{principal}:{column}"),
                None => format!("{policy_type}:{principal}"),
            };
            return Self::error_response(ErrorResponse::new(
                Some(ErrorResponse::RESOURCE_TYPE_POLICY.to_string()),
                Some(name),
                Some("Policy already exists.".to_string()),
                Some(409),
            ));
        }
        existing.push(policy);
        StatusCode::OK.into_response()
    }

    /// Handle POST .../tables/{table}/policies/drop - 404 POLICY when the identity is absent.
    pub async fn drop_policy(
        Path((db, table)): Path<(String, String)>,
        Extension(state): Extension<Arc<RESTServer>>,
        Json(body): Json<serde_json::Value>,
    ) -> impl IntoResponse {
        let mut inner = state.inner.lock().unwrap();
        inner.drop_policy_bodies.push(body.clone());
        if let Some(error) = inner.drop_policy_error.clone() {
            return Self::error_response(error);
        }
        let request: DropPolicyRequest = match serde_json::from_value(body) {
            Ok(request) => request,
            Err(error) => return Self::bad_request(error.to_string()),
        };
        let key = format!("{db}.{table}");
        if !inner.tables.contains_key(&key) {
            return Self::table_not_found(&table);
        }
        let identity = (
            request.policy_type,
            request.principal.clone(),
            request.column.clone(),
        );
        let policies = inner.policies.entry(key).or_default();
        let before = policies.len();
        policies.retain(|policy| Self::policy_identity(policy) != identity);
        if policies.len() == before {
            return Self::error_response(ErrorResponse::new(
                Some(ErrorResponse::RESOURCE_TYPE_POLICY.to_string()),
                Some(format!("{}:{}", request.policy_type, request.principal)),
                Some("Policy does not exist.".to_string()),
                Some(404),
            ));
        }
        StatusCode::OK.into_response()
    }

    /// Handle POST /rename-table - rename a table.
    pub async fn rename_table(
        Extension(state): Extension<Arc<RESTServer>>,
        Json(request): Json<RenameTableRequest>,
    ) -> impl IntoResponse {
        let mut s = state.inner.lock().unwrap();

        let source_key = format!("{}.{}", request.source.database(), request.source.object());
        let dest_key = format!(
            "{}.{}",
            request.destination.database(),
            request.destination.object()
        );

        // Check source table permission
        if s.no_permission_tables.contains(&source_key) {
            let err = ErrorResponse::new(
                Some("table".to_string()),
                Some(request.source.object().to_string()),
                Some("No Permission".to_string()),
                Some(403),
            );
            return (StatusCode::FORBIDDEN, Json(err)).into_response();
        }

        // Check if source table exists
        if let Some(table_response) = s.tables.remove(&source_key) {
            // Check if destination already exists
            if s.tables.contains_key(&dest_key) {
                // Restore source table
                s.tables.insert(source_key, table_response);
                let err = ErrorResponse::new(
                    Some("table".to_string()),
                    Some(dest_key.clone()),
                    Some("Already Exists".to_string()),
                    Some(409),
                );
                return (StatusCode::CONFLICT, Json(err)).into_response();
            }

            // Update the table name in response and insert at new location
            let new_table_response = GetTableResponse::new(
                Some(request.destination.object().to_string()),
                Some(request.destination.database().to_string()),
                Some(request.destination.object().to_string()),
                table_response.path,
                table_response.is_external,
                table_response.schema_id,
                table_response.schema,
                table_response.audit,
            );
            s.tables.insert(dest_key.clone(), new_table_response);

            // Update permission tracking if needed
            if s.no_permission_tables.remove(&source_key) {
                s.no_permission_tables.insert(dest_key.clone());
            }
            (StatusCode::OK, Json(serde_json::json!(""))).into_response()
        } else {
            let err = ErrorResponse::new(
                Some("table".to_string()),
                Some(source_key),
                Some("Not Found".to_string()),
                Some(404),
            );
            (StatusCode::NOT_FOUND, Json(err)).into_response()
        }
    }
    // ====================== Server Control ====================
    /// Add a database to the server state.
    pub fn add_database(&self, name: &str) {
        let mut s = self.inner.lock().unwrap();
        s.databases.entry(name.to_string()).or_insert_with(|| {
            GetDatabaseResponse::new(
                Some(name.to_string()),
                Some(name.to_string()),
                None,
                HashMap::new(),
                AuditRESTResponse::new(None, None, None, None, None),
            )
        });
    }
    /// Override the database location used to validate FUSE mounts.
    pub fn set_database_location(&self, name: &str, location: Option<&str>) {
        self.inner
            .lock()
            .unwrap()
            .databases
            .get_mut(name)
            .unwrap()
            .location = location.map(str::to_string);
    }

    /// Add a no-permission database to the server state.
    pub fn add_no_permission_database(&self, name: &str) {
        let mut s = self.inner.lock().unwrap();
        s.no_permission_databases.insert(name.to_string());
    }

    /// Add a table to the server state.
    pub fn add_table(&self, database: &str, table: &str) {
        let mut s = self.inner.lock().unwrap();
        s.databases.entry(database.to_string()).or_insert_with(|| {
            // Auto-create database if not exists
            GetDatabaseResponse::new(
                Some(database.to_string()),
                Some(database.to_string()),
                None,
                HashMap::new(),
                AuditRESTResponse::new(None, None, None, None, None),
            )
        });

        let key = format!("{database}.{table}");
        s.tables.entry(key).or_insert_with(|| {
            GetTableResponse::new(
                Some(table.to_string()),
                Some(database.to_string()),
                Some(table.to_string()),
                None,
                Some(true),
                None,
                None,
                AuditRESTResponse::new(None, None, None, None, None),
            )
        });
    }

    /// Add a persistent view to the server state.
    pub fn add_view(&self, database: &str, view: &str, schema: paimon::catalog::ViewSchema) {
        let mut s = self.inner.lock().unwrap();
        let key = format!("{database}.{view}");
        s.views.insert(
            key,
            GetViewResponse::new(
                Some(view.to_string()),
                Some(view.to_string()),
                schema,
                AuditRESTResponse::new(None, None, None, None, None),
            ),
        );
    }

    /// Add a persistent function to the server state.
    pub fn add_function(&self, function: Function) {
        let key = function.full_name();
        let response = GetFunctionResponse::from_function(
            &function,
            AuditRESTResponse::new(None, None, None, None, None),
        );
        self.inner.lock().unwrap().functions.insert(key, response);
    }

    /// Force list-view and list-function handlers to paginate at this size.
    pub fn set_list_page_size(&self, page_size: usize) {
        self.inner.lock().unwrap().list_page_size = Some(page_size.max(1));
    }

    /// Make persistent view and function endpoints return HTTP 501.
    pub fn set_view_function_endpoints_unsupported(&self) {
        self.inner
            .lock()
            .unwrap()
            .view_function_endpoints_unsupported = true;
    }

    /// Make the drop-view endpoint return the given status.
    pub fn set_drop_view_error_status(&self, status: Option<StatusCode>) {
        self.inner.lock().unwrap().drop_view_error_status = status;
    }

    /// Make the drop-function endpoint return the given status.
    pub fn set_drop_function_error_status(&self, status: Option<StatusCode>) {
        self.inner.lock().unwrap().drop_function_error_status = status;
    }

    /// Make the create-partitions endpoint return the given status.
    pub fn set_create_partitions_error_status(&self, status: Option<StatusCode>) {
        self.inner.lock().unwrap().create_partitions_error_status = status;
    }

    /// Fail only statistics-bearing partition requests, after registration.
    pub fn set_create_partitions_statistics_error_status(&self, status: Option<StatusCode>) {
        self.inner
            .lock()
            .unwrap()
            .create_partitions_statistics_error_status = status;
    }

    /// Require the dependency identity on get-table requests for this table.
    pub fn require_table_read_via(&self, database: &str, table: &str, read_via: String) {
        self.inner
            .lock()
            .unwrap()
            .table_read_via
            .insert(format!("{database}.{table}"), read_via);
    }

    /// Make the list-partitions endpoint return the given status.
    pub fn set_list_partitions_error_status(&self, status: Option<StatusCode>) {
        self.inner.lock().unwrap().list_partitions_error_status = status;
    }

    /// Make the list-partitions-by-names endpoint return the given status.
    pub fn set_list_partitions_by_names_error_status(&self, status: Option<StatusCode>) {
        self.inner
            .lock()
            .unwrap()
            .list_partitions_by_names_error_status = status;
    }

    /// Make the list-partitions-by-filter endpoint return the given status.
    pub fn set_list_partitions_by_filter_error_status(&self, status: Option<StatusCode>) {
        self.inner
            .lock()
            .unwrap()
            .list_partitions_by_filter_error_status = status;
    }

    /// Return the specs of every list-by-names request the table received, in order.
    pub fn table_partition_list_by_names_calls(
        &self,
        database: &str,
        table: &str,
    ) -> Vec<Vec<HashMap<String, String>>> {
        self.inner
            .lock()
            .unwrap()
            .partition_list_by_names_calls
            .get(&format!("{database}.{table}"))
            .cloned()
            .unwrap_or_default()
    }

    /// Return every list-by-filter request the table received, in order.
    pub fn table_partition_list_by_filter_requests(
        &self,
        database: &str,
        table: &str,
    ) -> Vec<ListPartitionsByFilterRequest> {
        self.inner
            .lock()
            .unwrap()
            .partition_list_by_filter_requests
            .get(&format!("{database}.{table}"))
            .cloned()
            .unwrap_or_default()
    }

    /// Add a managed table with schema and path to the server state.
    ///
    /// This is needed for `RESTCatalog::get_table` which requires
    /// the response to contain `schema` and `path`.
    pub fn add_table_with_schema(
        &self,
        database: &str,
        table: &str,
        schema: paimon::spec::Schema,
        path: &str,
    ) {
        let mut s = self.inner.lock().unwrap();
        s.databases.entry(database.to_string()).or_insert_with(|| {
            GetDatabaseResponse::new(
                Some(database.to_string()),
                Some(database.to_string()),
                None,
                HashMap::new(),
                AuditRESTResponse::new(None, None, None, None, None),
            )
        });

        let key = format!("{database}.{table}");
        // A `t$branch_x` registration reports an id of its own: whether a real
        // server shares the base table's is not something the client may assume.
        let uuid = table.to_string();
        s.tables.insert(
            key,
            GetTableResponse::new(
                Some(uuid),
                Some(database.to_string()),
                Some(table.to_string()),
                Some(path.to_string()),
                Some(false),
                Some(0),
                Some(schema),
                AuditRESTResponse::new(None, None, None, None, None),
            ),
        );
    }

    /// Return the same canonical table metadata for a differently cased lookup.
    pub fn add_table_lookup_alias(&self, database: &str, table: &str, alias: &str) {
        let mut s = self.inner.lock().unwrap();
        let response = s.tables[&format!("{database}.{table}")].clone();
        s.tables.insert(format!("{database}.{alias}"), response);
    }

    pub fn clear_table_identity(&self, database: &str, table: &str) {
        let mut s = self.inner.lock().unwrap();
        if let Some(existing) = s.tables.get_mut(&format!("{database}.{table}")) {
            existing.id = None;
            existing.schema_id = None;
        }
    }

    pub fn set_table_uuid(&self, database: &str, table: &str, uuid: &str) {
        let mut s = self.inner.lock().unwrap();
        if let Some(existing) = s.tables.get_mut(&format!("{database}.{table}")) {
            existing.id = Some(uuid.to_string());
        }
    }

    pub fn set_table_schema_id(
        &self,
        database: &str,
        table: &str,
        schema: paimon::spec::Schema,
        schema_id: i64,
    ) {
        let mut s = self.inner.lock().unwrap();
        let key = format!("{database}.{table}");
        if let Some(existing) = s.tables.get_mut(&key) {
            existing.schema_id = Some(schema_id);
            existing.schema = Some(schema);
        }
    }

    pub fn set_auth_response(&self, database: &str, table: &str, response: AuthTableQueryResponse) {
        let mut s = self.inner.lock().unwrap();
        s.auth_responses
            .insert(format!("{database}.{table}"), response);
    }

    /// Add a no-permission table to the server state.
    pub fn add_no_permission_table(&self, database: &str, table: &str) {
        let mut s = self.inner.lock().unwrap();
        s.no_permission_tables.insert(format!("{database}.{table}"));
    }

    /// Set the catalog-registered partitions for a table.
    pub fn set_table_partitions(
        &self,
        database: &str,
        table: &str,
        partition_specs: Vec<HashMap<String, String>>,
    ) {
        let partitions = partition_specs
            .into_iter()
            .map(partition_from_spec)
            .collect();
        let key = format!("{database}.{table}");
        let mut inner = self.inner.lock().unwrap();
        assert!(
            inner.tables.contains_key(&key),
            "table {key} does not exist"
        );
        inner.partitions.insert(key.clone(), partitions);
        inner.partition_page_responses.remove(&key);
        inner.partition_list_call_counts.remove(&key);
    }

    /// Return the partition specs registered for a table, in registration order.
    pub fn table_partition_specs(
        &self,
        database: &str,
        table: &str,
    ) -> Vec<HashMap<String, String>> {
        self.inner
            .lock()
            .unwrap()
            .partitions
            .get(&format!("{database}.{table}"))
            .map(|partitions| {
                partitions
                    .iter()
                    .map(|partition| partition.spec.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Return the partitions registered for a table, statistics included, in registration order.
    pub fn table_partitions(&self, database: &str, table: &str) -> Vec<Partition> {
        self.inner
            .lock()
            .unwrap()
            .partitions
            .get(&format!("{database}.{table}"))
            .cloned()
            .unwrap_or_default()
    }

    /// Set whether a stored table is external.
    pub fn set_table_external(&self, database: &str, table: &str, is_external: bool) {
        let key = format!("{database}.{table}");
        let mut state = self.inner.lock().unwrap();
        state
            .tables
            .get_mut(&key)
            .unwrap_or_else(|| panic!("table {key} does not exist"))
            .is_external = Some(is_external);
    }

    /// Attach catalog options, such as a custom `path`, to a registered partition.
    pub fn set_table_partition_options(
        &self,
        database: &str,
        table: &str,
        spec: &HashMap<String, String>,
        options: HashMap<String, String>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let partition = inner
            .partitions
            .get_mut(&format!("{database}.{table}"))
            .and_then(|partitions| {
                partitions
                    .iter_mut()
                    .find(|partition| &partition.spec == spec)
            })
            .unwrap_or_else(|| panic!("partition {spec:?} is not registered"));
        partition.options = Some(options);
    }

    /// Set explicit list-partitions pages and response tokens in request order.
    pub fn set_table_partition_page_responses(
        &self,
        database: &str,
        table: &str,
        responses: Vec<PartitionSpecPageResponse>,
    ) {
        let responses = responses
            .into_iter()
            .map(|(specs, token)| (specs.into_iter().map(partition_from_spec).collect(), token))
            .collect();
        let key = format!("{database}.{table}");
        let mut inner = self.inner.lock().unwrap();
        assert!(
            inner.tables.contains_key(&key),
            "table {key} does not exist"
        );
        inner
            .partition_page_responses
            .insert(key.clone(), responses);
        inner.partition_list_call_counts.remove(&key);
    }

    /// Return the `partitionNamePattern` of every partition-list request the table
    /// received, in order, with `None` where the client sent no pattern.
    pub fn table_partition_list_name_patterns(
        &self,
        database: &str,
        table: &str,
    ) -> Vec<Option<String>> {
        self.inner
            .lock()
            .unwrap()
            .partition_list_name_patterns
            .get(&format!("{database}.{table}"))
            .cloned()
            .unwrap_or_default()
    }

    pub fn create_table_bodies(&self) -> Vec<serde_json::Value> {
        self.inner.lock().unwrap().create_table_bodies.clone()
    }

    /// Return how many get-table requests the table received.
    pub fn table_get_call_count(&self, database: &str, table: &str) -> usize {
        self.inner
            .lock()
            .unwrap()
            .get_table_call_counts
            .get(&format!("{database}.{table}"))
            .copied()
            .unwrap_or_default()
    }

    /// Return how many paged partition-list requests the table received.
    pub fn table_partition_list_call_count(&self, database: &str, table: &str) -> usize {
        self.inner
            .lock()
            .unwrap()
            .partition_list_call_counts
            .get(&format!("{database}.{table}"))
            .copied()
            .unwrap_or_default()
    }

    /// Every query string received by `GET /permissions`.
    pub fn list_permissions_queries(&self) -> Vec<HashMap<String, String>> {
        self.inner.lock().unwrap().list_permissions_queries.clone()
    }

    /// Raw JSON bodies received by `POST /permissions/grant`.
    pub fn grant_permission_bodies(&self) -> Vec<serde_json::Value> {
        self.inner.lock().unwrap().grant_permission_bodies.clone()
    }

    /// Raw JSON bodies received by `POST /permissions/revoke`.
    pub fn revoke_permission_bodies(&self) -> Vec<serde_json::Value> {
        self.inner.lock().unwrap().revoke_permission_bodies.clone()
    }

    pub fn permissions(&self) -> Vec<PermissionAssignment> {
        self.inner.lock().unwrap().permissions.clone()
    }

    /// Make every grant fail with `status` (e.g. 403) instead of storing it.
    pub fn set_grant_permission_error_status(&self, status: Option<StatusCode>) {
        self.inner.lock().unwrap().grant_permission_error_status = status;
    }

    /// Every query string received by `GET .../tables/{table}/policies`.
    pub fn list_policies_queries(&self) -> Vec<HashMap<String, String>> {
        self.inner.lock().unwrap().list_policies_queries.clone()
    }

    /// Raw JSON bodies received by `POST .../tables/{table}/policies`.
    pub fn create_policy_bodies(&self) -> Vec<serde_json::Value> {
        self.inner.lock().unwrap().create_policy_bodies.clone()
    }

    /// Raw JSON bodies received by `POST .../tables/{table}/policies/drop`.
    pub fn drop_policy_bodies(&self) -> Vec<serde_json::Value> {
        self.inner.lock().unwrap().drop_policy_bodies.clone()
    }

    pub fn table_policies(&self, database: &str, table: &str) -> Vec<DataPolicy> {
        self.inner
            .lock()
            .unwrap()
            .policies
            .get(&format!("{database}.{table}"))
            .cloned()
            .unwrap_or_default()
    }

    /// Make every create-policy call answer with `error` (status from its `code`).
    pub fn set_create_policy_error(&self, error: Option<ErrorResponse>) {
        self.inner.lock().unwrap().create_policy_error = error;
    }

    /// Make every drop-policy call answer with `error` (status from its `code`).
    pub fn set_drop_policy_error(&self, error: Option<ErrorResponse>) {
        self.inner.lock().unwrap().drop_policy_error = error;
    }

    /// Register a tag of `database.table` pointing at snapshot 1.
    pub fn add_tag(&self, database: &str, table: &str, tag: &str) {
        self.set_tag_snapshot(database, table, tag, tag_snapshot(1));
    }

    pub fn set_tag_snapshot(&self, database: &str, table: &str, tag: &str, snapshot: Snapshot) {
        Self::store_test_tag(
            &mut self.inner.lock().unwrap(),
            &format!("{database}.{table}"),
            table,
            tag,
            snapshot,
        );
    }

    /// Repoint a tag once the next rollback request of the chosen type arrives.
    pub fn replace_tag_on_rollback(
        &self,
        database: &str,
        table: &str,
        tag: &str,
        by_tag: bool,
        snapshot_id: i64,
    ) {
        self.inner.lock().unwrap().tags_replaced_on_rollback.insert(
            (format!("{database}.{table}"), by_tag),
            (tag.to_string(), tag_snapshot(snapshot_id)),
        );
    }

    pub fn add_rollback_snapshot(&self, database: &str, table: &str, snapshot: Snapshot) {
        self.inner
            .lock()
            .unwrap()
            .rollback_snapshots
            .insert((format!("{database}.{table}"), snapshot.id()), snapshot);
    }

    /// Serve a current snapshot from the catalog independently of table storage.
    pub fn set_catalog_snapshot(&self, database: &str, table: &str, snapshot: Snapshot) {
        self.inner
            .lock()
            .unwrap()
            .catalog_snapshots
            .insert(format!("{database}.{table}"), snapshot);
    }

    /// Make tag reads and listings answer with `error` (status from its `code`).
    pub fn set_tag_read_error(&self, error: Option<ErrorResponse>) {
        self.inner.lock().unwrap().tag_read_error = error;
    }

    /// Tags of `database.table` known to the catalog, sorted by name.
    pub fn tags(&self, database: &str, table: &str) -> Vec<GetTagResponse> {
        let prefix = format!("{database}.{table}.");
        let mut tags: Vec<_> = self
            .inner
            .lock()
            .unwrap()
            .tags
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .map(|(_, tag)| tag.clone())
            .collect();
        tags.sort_by(|a, b| a.tag_name.cmp(&b.tag_name));
        tags
    }

    /// Tag-create attempts received by the server, including failed requests.
    pub fn create_tag_calls(&self) -> Vec<(String, String, CreateTagRequest)> {
        self.inner.lock().unwrap().create_tag_calls.clone()
    }

    /// Tag-get attempts received by the server, including failed requests.
    pub fn get_tag_calls(&self) -> Vec<(String, String, String)> {
        self.inner.lock().unwrap().get_tag_calls.clone()
    }

    /// Tag-delete attempts received by the server, including failed requests.
    pub fn delete_tag_calls(&self) -> Vec<(String, String, String)> {
        self.inner.lock().unwrap().delete_tag_calls.clone()
    }

    /// Make every tag create or delete answer with `error` (status from its `code`).
    pub fn set_tag_mutation_error(&self, error: Option<ErrorResponse>) {
        self.inner.lock().unwrap().tag_mutation_error = error;
    }

    /// Register a branch of `database.table` in the catalog.
    pub fn add_branch(&self, database: &str, table: &str, branch: &str) {
        self.inner
            .lock()
            .unwrap()
            .branches
            .entry(format!("{database}.{table}"))
            .or_default()
            .push(branch.to_string());
    }

    /// Branches of `database.table` known to the catalog, in creation order.
    pub fn branches(&self, database: &str, table: &str) -> Vec<String> {
        self.inner
            .lock()
            .unwrap()
            .branches
            .get(&format!("{database}.{table}"))
            .cloned()
            .unwrap_or_default()
    }

    /// Branch-drop attempts received by the server, including failed requests.
    pub fn drop_branch_calls(&self) -> Vec<(String, String, String)> {
        self.inner.lock().unwrap().drop_branch_calls.clone()
    }

    /// Successful fast-forward calls, as `(db, table, branch)`.
    pub fn fast_forward_calls(&self) -> Vec<(String, String, String)> {
        self.inner.lock().unwrap().fast_forward_calls.clone()
    }

    /// Make every branch mutation answer with `error` (status from its `code`).
    pub fn set_branch_mutation_error(&self, error: Option<ErrorResponse>) {
        self.inner.lock().unwrap().branch_mutation_error = error;
    }

    /// Make every list-branches call answer with `error` (status from its `code`).
    pub fn set_list_branches_error(&self, error: Option<ErrorResponse>) {
        self.inner.lock().unwrap().list_branches_error = error;
    }

    /// Return all create-partitions calls received by the server.
    pub fn create_partitions_calls(&self) -> Vec<(String, String, CreatePartitionsRequest)> {
        self.inner.lock().unwrap().create_partitions_calls.clone()
    }

    /// Return all drop-partitions calls received by the server.
    pub fn drop_partitions_calls(&self) -> Vec<(String, String, DropPartitionsRequest)> {
        self.inner.lock().unwrap().drop_partitions_calls.clone()
    }

    /// Get the server URL.
    pub fn url(&self) -> Option<String> {
        self.addr.map(|a| format!("http://{a}"))
    }
    /// Get the warehouse path.
    pub fn warehouse(&self) -> &str {
        &self.warehouse
    }

    /// Get the resource paths.
    pub fn resource_paths(&self) -> &ResourcePaths {
        &self.resource_paths
    }
    /// Get the server address.
    pub fn addr(&self) -> Option<SocketAddr> {
        self.addr
    }

    /// Set ECS metadata role name and token for token loader testing.
    pub fn set_ecs_metadata(&self, role_name: &str, token: serde_json::Value) {
        let mut s = self.inner.lock().unwrap();
        s.ecs_role_name = Some(role_name.to_string());
        s.ecs_token = Some(token);
    }

    /// Handle GET /ram/security-credential/:role - ECS metadata endpoint.
    pub async fn get_ecs_metadata(
        Path(role): Path<String>,
        Extension(state): Extension<Arc<RESTServer>>,
    ) -> impl IntoResponse {
        let s = state.inner.lock().unwrap();

        // If role_name is set and matches, return the token
        if let Some(expected_role) = &s.ecs_role_name {
            if &role == expected_role {
                if let Some(token) = &s.ecs_token {
                    return (StatusCode::OK, Json(token.clone())).into_response();
                }
            }
        }

        (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "Role not found"})),
        )
            .into_response()
    }

    /// Handle GET /ram/security-credential/ - ECS metadata endpoint (list roles).
    pub async fn list_ecs_roles(Extension(state): Extension<Arc<RESTServer>>) -> impl IntoResponse {
        let s = state.inner.lock().unwrap();

        if let Some(role_name) = &s.ecs_role_name {
            (StatusCode::OK, role_name.clone()).into_response()
        } else {
            (
                StatusCode::NOT_FOUND,
                Json(json!({"error": "No role configured"})),
            )
                .into_response()
        }
    }
}

impl Drop for RESTServer {
    fn drop(&mut self) {
        if let Some(handle) = &self.server_handle {
            handle.abort();
        }
    }
}

/// Start a mock REST server with configuration.
///
/// # Arguments
/// * `warehouse` - Warehouse path.
/// * `data_path` - Data path for storage.
/// * `config` - Configuration response containing defaults like prefix.
/// * `initial_dbs` - Initial databases to create.
///
/// # Returns
/// A RESTServer with address and control.
pub async fn start_mock_server(
    warehouse: String,
    data_path: String,
    config: ConfigResponse,
    initial_dbs: Vec<String>,
) -> RESTServer {
    let mut server = RESTServer::new(warehouse, data_path, config, initial_dbs);

    // Build routes based on prefix from config
    let prefix = server.resource_paths().base_path();
    let state = Arc::new(server.clone());
    let app = Router::new()
        // Config endpoint (for RESTApi initialization)
        .route("/v1/config", get(RESTServer::get_config))
        .route(
            &format!("{prefix}/databases/:db/tables/:table/snapshot"),
            get(RESTServer::load_snapshot),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/commit"),
            post(RESTServer::commit_snapshot),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/rollback"),
            post(RESTServer::rollback),
        )
        // Database routes
        .route(
            &format!("{prefix}/databases"),
            get(RESTServer::list_databases).post(RESTServer::create_database),
        )
        .route(
            &format!("{prefix}/databases/:name"),
            get(RESTServer::get_database)
                .post(RESTServer::alter_database)
                .delete(RESTServer::drop_database),
        )
        .route(
            &format!("{prefix}/databases/:db/tables"),
            get(RESTServer::list_tables).post(RESTServer::create_table),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table"),
            get(RESTServer::get_table)
                .post(RESTServer::alter_table)
                .delete(RESTServer::drop_table),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/tags"),
            get(RESTServer::list_tags).post(RESTServer::create_tag),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/tags/:tag"),
            get(RESTServer::get_tag).delete(RESTServer::delete_tag),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/branches"),
            get(RESTServer::list_branches).post(RESTServer::create_branch),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/branches/:branch"),
            delete(RESTServer::drop_branch),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/branches/:branch/forward"),
            post(RESTServer::fast_forward),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/partitions"),
            get(RESTServer::list_partitions).post(RESTServer::create_partitions),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/partitions/drop"),
            post(RESTServer::drop_partitions),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/partitions/list-by-names"),
            post(RESTServer::list_partitions_by_names),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/partitions/list-by-filter"),
            post(RESTServer::list_partitions_by_filter),
        )
        .route(
            &format!("{prefix}/databases/:db/views"),
            get(RESTServer::list_views).post(RESTServer::create_view),
        )
        .route(
            &format!("{prefix}/databases/:db/views/:view"),
            get(RESTServer::get_view).delete(RESTServer::drop_view),
        )
        .route(
            &format!("{prefix}/databases/:db/functions"),
            get(RESTServer::list_functions).post(RESTServer::create_function),
        )
        .route(
            &format!("{prefix}/databases/:db/functions/:function"),
            get(RESTServer::get_function).delete(RESTServer::drop_function),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/auth"),
            post(RESTServer::auth_table_query),
        )
        .route(
            &format!("{prefix}/tables/rename"),
            post(RESTServer::rename_table),
        )
        .route(
            &format!("{prefix}/permissions"),
            get(RESTServer::list_permissions),
        )
        .route(
            &format!("{prefix}/permissions/grant"),
            post(RESTServer::grant_permission),
        )
        .route(
            &format!("{prefix}/permissions/revoke"),
            post(RESTServer::revoke_permission),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/policies"),
            get(RESTServer::list_policies).post(RESTServer::create_policy),
        )
        .route(
            &format!("{prefix}/databases/:db/tables/:table/policies/drop"),
            post(RESTServer::drop_policy),
        )
        // ECS metadata endpoints (for token loader testing)
        .route(
            "/ram/security-credentials/",
            get(RESTServer::list_ecs_roles),
        )
        .route(
            "/ram/security-credentials/:role",
            get(RESTServer::get_ecs_metadata),
        )
        .layer(Extension(state));

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind failed");
    let addr = listener.local_addr().unwrap();

    let server_handle = tokio::spawn(async move {
        if let Err(e) = serve(listener, app.into_make_service()).await {
            eprintln!("mock server error: {e}");
        }
    });

    server.addr = Some(addr);
    server.server_handle = Some(Arc::new(server_handle));
    server
}
