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

//! A real Paimon REST catalog server backed by [`FileSystemCatalog`].
//!
//! Unlike the in-memory mock used by `paimon`'s own tests, this server maps the
//! Paimon REST protocol onto a real [`FileSystemCatalog`], so the client-side
//! [`RESTCatalog`](paimon::catalog::RESTCatalog) can be exercised end to end:
//! metadata CRUD, plus append write + commit + read back (the commit endpoint
//! persists the posted snapshot via [`paimon::table::SnapshotManager`]).
//!
//! Because both the server and the client point at the *same* local warehouse,
//! the client writes data files directly while the server only persists the
//! snapshot metadata it receives on the commit endpoint.
//! Views live in memory for the lifetime of this test server.
//!
//! # Example
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
//! let server = paimon_rest_server::FsRestCatalogServer::start("/tmp/paimon-wh", "").await?;
//! println!("listening on {}", server.url());
//! # Ok(()) }
//! ```

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    extract::{Extension, FromRequestParts, Json, MatchedPath, Query},
    http::request::Parts,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    serve, Router,
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Mutex;

use paimon::api::{
    AlterDatabaseRequest, AlterTableRequest, AlterViewRequest, AuditRESTResponse, ConfigResponse,
    CreateTableRequest, CreateViewRequest, ErrorResponse, GetDatabaseResponse, GetTableResponse,
    GetTableSnapshotResponse, GetViewResponse, ListDatabasesResponse, ListPartitionsResponse,
    ListTablesResponse, ListViewsResponse, RESTUtil, RenameTableRequest, ResourcePaths,
    TableSnapshot,
};
use paimon::catalog::{list_partitions_from_file_system, Catalog, Identifier, ViewSchema};
use paimon::common::{CatalogOptions, Options};
use paimon::spec::{Snapshot, TableType};
use paimon::{Error, FileSystemCatalog};

/// Convenience boxed error type for server construction (covers both
/// [`paimon::Error`] from catalog setup and [`std::io::Error`] from binding).
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Shared server state handed to every request handler.
struct AppState {
    catalog: FileSystemCatalog,
    config: ConfigResponse,
    // Hold this lock across table and view name checks so they share a namespace.
    views: Mutex<BTreeMap<Identifier, ViewSchema>>,
}

/// A running FileSystemCatalog-backed REST catalog server.
///
/// The server runs on a background Tokio task and is aborted on drop, so a
/// test can simply let it go out of scope when finished.
pub struct FsRestCatalogServer {
    addr: SocketAddr,
    handle: tokio::task::JoinHandle<()>,
}

impl FsRestCatalogServer {
    /// Start a server on an OS-assigned port (`127.0.0.1:0`).
    ///
    /// `warehouse` is the local warehouse root; `prefix` is the REST resource
    /// prefix (pass `""` for none, mirroring `/v1/...`).
    pub async fn start(warehouse: impl Into<String>, prefix: &str) -> Result<Self, BoxError> {
        Self::start_on(warehouse, prefix, "127.0.0.1", 0).await
    }

    /// Start a server bound to an explicit host and port.
    pub async fn start_on(
        warehouse: impl Into<String>,
        prefix: &str,
        host: &str,
        port: u16,
    ) -> Result<Self, BoxError> {
        let warehouse = warehouse.into();

        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, warehouse.clone());
        let catalog = FileSystemCatalog::new(options)?;

        // Advertise the prefix (and warehouse) to clients via GET /v1/config.
        let mut defaults = HashMap::new();
        if !prefix.is_empty() {
            defaults.insert(CatalogOptions::PREFIX.to_string(), prefix.to_string());
        }
        defaults.insert(CatalogOptions::WAREHOUSE.to_string(), warehouse);
        let config = ConfigResponse::new(defaults);

        let state = Arc::new(AppState {
            catalog,
            config,
            views: Mutex::default(),
        });
        let app = build_router(prefix, state);

        let listener = tokio::net::TcpListener::bind((host, port)).await?;
        let addr = listener.local_addr()?;
        let handle = tokio::spawn(async move {
            if let Err(e) = serve(listener, app.into_make_service()).await {
                eprintln!("paimon-rest-server error: {e}");
            }
        });

        Ok(Self { addr, handle })
    }

    /// The bound socket address.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The base URL clients should connect to (e.g. `http://127.0.0.1:54321`).
    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for FsRestCatalogServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Build the axum router, wiring every endpoint under the given prefix.
fn build_router(prefix: &str, state: Arc<AppState>) -> Router {
    let paths = ResourcePaths::new(prefix);
    let base = paths.base_path();

    Router::new()
        // Config endpoint is always at the fixed /v1/config path.
        .route("/v1/config", get(get_config))
        .route(
            &format!("{base}/databases"),
            get(list_databases).post(create_database),
        )
        .route(
            &format!("{base}/databases/:db"),
            get(get_database).post(alter_database).delete(drop_database),
        )
        .route(
            &format!("{base}/databases/:db/tables"),
            get(list_tables).post(create_table),
        )
        .route(
            &format!("{base}/databases/:db/tables/:table"),
            get(get_table).post(alter_table).delete(drop_table),
        )
        .route(
            &format!("{base}/databases/:db/tables/:table/snapshot"),
            get(load_snapshot),
        )
        .route(&format!("{base}/tables/rename"), post(rename_table))
        .route(
            &format!("{base}/databases/:db/views"),
            get(list_views).post(create_view),
        )
        .route(
            &format!("{base}/databases/:db/views/:view"),
            get(get_view).post(alter_view).delete(drop_view),
        )
        .route(&format!("{base}/views/rename"), post(rename_view))
        .route(
            &format!("{base}/databases/:db/tables/:table/commit"),
            post(commit),
        )
        .route(
            &format!("{base}/databases/:db/tables/:table/partitions"),
            get(list_partitions),
        )
        // Token endpoint is never hit when `data-token.enabled=false` (default),
        // but we serve a stub so a misconfigured client gets a clear 501.
        .route(
            &format!("{base}/databases/:db/tables/:table/token"),
            get(table_token_stub),
        )
        // Tags are not served yet. Answer 501 rather than an untyped 404, which
        // a client would read as a missing table.
        .route(
            &format!("{base}/databases/:db/tables/:table/tags"),
            get(tags_stub).post(tags_stub),
        )
        .route(
            &format!("{base}/databases/:db/tables/:table/tags/:tag"),
            get(tags_stub).delete(tags_stub),
        )
        .layer(Extension(state))
}

// ============================================================================
// Error mapping: paimon::Error -> (HTTP status, ErrorResponse)
//
// The client reconstructs the original error solely from the HTTP status code
// (see `crates/paimon/src/api/rest_error.rs`), so the code below MUST line the
// status codes up with `RestError::from_error_response`.
//
// `resourceType` is part of the same contract for a *Java* client, which
// dispatches on it: `RESTCatalog#alterTable` only raises
// `TableNotExistException` when it equals `ErrorResponse.RESOURCE_TYPE_TABLE`,
// and `StringUtils#equals` compares char by char, so the case has to match.
// ============================================================================

/// Mirrors Java `ErrorResponse.RESOURCE_TYPE_DATABASE`.
const RESOURCE_TYPE_DATABASE: &str = "DATABASE";
/// Mirrors Java `ErrorResponse.RESOURCE_TYPE_TABLE`.
const RESOURCE_TYPE_TABLE: &str = "TABLE";
/// Mirrors Java `ErrorResponse.RESOURCE_TYPE_COLUMN`.
const RESOURCE_TYPE_COLUMN: &str = "COLUMN";

fn error_response(e: Error) -> Response {
    let (status, resource_type, resource_name) = match &e {
        Error::DatabaseNotExist { database } => (
            StatusCode::NOT_FOUND,
            Some(RESOURCE_TYPE_DATABASE.to_string()),
            Some(database.clone()),
        ),
        Error::TableNotExist { full_name } => (
            StatusCode::NOT_FOUND,
            Some(RESOURCE_TYPE_TABLE.to_string()),
            Some(full_name.clone()),
        ),
        Error::ViewNotExist { full_name } => (
            StatusCode::NOT_FOUND,
            Some("VIEW".into()),
            Some(full_name.clone()),
        ),
        Error::ViewAlreadyExist { full_name } => (
            StatusCode::CONFLICT,
            Some("VIEW".into()),
            Some(full_name.clone()),
        ),
        Error::DialectNotExist { dialect, .. } => (
            StatusCode::NOT_FOUND,
            Some("DIALECT".into()),
            Some(dialect.clone()),
        ),
        Error::DialectAlreadyExist { dialect, .. } => (
            StatusCode::CONFLICT,
            Some("DIALECT".into()),
            Some(dialect.clone()),
        ),
        Error::DatabaseAlreadyExist { database } => (
            StatusCode::CONFLICT,
            Some(RESOURCE_TYPE_DATABASE.to_string()),
            Some(database.clone()),
        ),
        Error::TableAlreadyExist { full_name } => (
            StatusCode::CONFLICT,
            Some(RESOURCE_TYPE_TABLE.to_string()),
            Some(full_name.clone()),
        ),
        Error::DatabaseNotEmpty { database } => (
            StatusCode::CONFLICT,
            Some(RESOURCE_TYPE_DATABASE.to_string()),
            Some(database.clone()),
        ),
        // Column errors carry the `COLUMN` resource type and 404/409 (mirroring
        // Java `ErrorResponse`), so the Rust client's `map_rest_error_for_table`
        // can restore `ColumnNotExist` / `ColumnAlreadyExist` from `resourceType`
        // instead of collapsing them into a table error.
        Error::ColumnNotExist { column, .. } => (
            StatusCode::NOT_FOUND,
            Some(RESOURCE_TYPE_COLUMN.to_string()),
            Some(column.clone()),
        ),
        Error::ColumnAlreadyExist { column, .. } => (
            StatusCode::CONFLICT,
            Some(RESOURCE_TYPE_COLUMN.to_string()),
            Some(column.clone()),
        ),
        Error::IdentifierInvalid { .. } | Error::ConfigInvalid { .. } => {
            (StatusCode::BAD_REQUEST, None, None)
        }
        Error::Unsupported { .. } => (StatusCode::NOT_IMPLEMENTED, None, None),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, None, None),
    };

    let body = ErrorResponse::new(
        resource_type,
        resource_name,
        Some(e.to_string()),
        Some(status.as_u16() as i32),
    );
    (status, Json(body)).into_response()
}

/// A 2xx response with an empty JSON body, for operations whose REST contract
/// returns nothing meaningful (the client deserializes these as `Value`).
fn ok_empty() -> Response {
    (StatusCode::OK, Json(json!({}))).into_response()
}

// ============================================================================
// Path parameter decoding
//
// The client (`ResourcePaths`) builds path segments with `RESTUtil::encode_string`
// (`application/x-www-form-urlencoded`), so e.g. a space becomes `+`. Axum's own
// `Path`/`RawPathParams` extractors percent-decode `%xx` but leave `+` untouched,
// which makes catalog names containing spaces unaddressable through `RESTCatalog`.
//
// We therefore decode the *raw* (still percent-encoded) URI segments with the
// same `RESTUtil` codec, mirroring Java's `RESTCatalogServer`, which calls
// `RESTUtil.decodeString` on the raw segments. Decoding the raw segment (rather
// than post-processing Axum's already percent-decoded value) is the only way to
// recover names correctly for all inputs — a literal `+` (encoded as `%2B`) and
// a real space (encoded as `+`) are indistinguishable once `%xx` is decoded.
// ============================================================================

/// Path parameters captured from the matched route, decoded with the REST codec.
struct RestPath(HashMap<String, String>);

impl RestPath {
    /// The decoded value of a captured parameter (empty string if absent).
    fn get(&self, key: &str) -> String {
        self.0.get(key).cloned().unwrap_or_default()
    }
}

#[async_trait::async_trait]
impl<S: Send + Sync> FromRequestParts<S> for RestPath {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        // The route pattern (e.g. `/v1/databases/:db/tables/:table`) is recorded
        // by Axum in the request extensions once a route matches.
        let pattern = parts
            .extensions
            .get::<MatchedPath>()
            .map(|m| m.as_str().to_string());
        // `parts.uri.path()` is the original, still-percent-encoded request path.
        let raw_path = parts.uri.path().to_string();

        let mut params = HashMap::new();
        if let Some(pattern) = pattern {
            for (pat_seg, raw_seg) in pattern.split('/').zip(raw_path.split('/')) {
                if let Some(name) = pat_seg.strip_prefix(':') {
                    params.insert(name.to_string(), RESTUtil::decode_string(raw_seg));
                }
            }
        }
        Ok(RestPath(params))
    }
}

// ============================================================================
// Handlers
// ============================================================================

async fn get_config(
    Query(_params): Query<HashMap<String, String>>,
    Extension(state): Extension<Arc<AppState>>,
) -> Response {
    (StatusCode::OK, Json(state.config.clone())).into_response()
}

async fn list_databases(Extension(state): Extension<Arc<AppState>>) -> Response {
    match state.catalog.list_databases().await {
        Ok(mut dbs) => {
            dbs.sort();
            (StatusCode::OK, Json(ListDatabasesResponse::new(dbs, None))).into_response()
        }
        Err(e) => error_response(e),
    }
}

async fn create_database(
    Extension(state): Extension<Arc<AppState>>,
    Json(payload): Json<paimon::api::CreateDatabaseRequest>,
) -> Response {
    match state
        .catalog
        .create_database(&payload.name, false, payload.options)
        .await
    {
        Ok(()) => ok_empty(),
        Err(e) => error_response(e),
    }
}

async fn get_database(path: RestPath, Extension(state): Extension<Arc<AppState>>) -> Response {
    let db = path.get("db");
    match state.catalog.get_database(&db).await {
        Ok(database) => {
            let response = GetDatabaseResponse::new(
                Some(database.name.clone()),
                Some(database.name),
                None,
                database.options,
                empty_audit(),
            );
            (StatusCode::OK, Json(response)).into_response()
        }
        Err(e) => error_response(e),
    }
}

/// Alter database: `FileSystemCatalog` does not persist database properties,
/// and the `Catalog` trait has no `alter_database`, so no client path reaches
/// this. We only validate that the database exists and return OK; the request
/// is intentionally a no-op.
async fn alter_database(
    path: RestPath,
    Extension(state): Extension<Arc<AppState>>,
    Json(_request): Json<AlterDatabaseRequest>,
) -> Response {
    let db = path.get("db");
    match state.catalog.get_database(&db).await {
        Ok(_) => ok_empty(),
        Err(e) => error_response(e),
    }
}

async fn drop_database(path: RestPath, Extension(state): Extension<Arc<AppState>>) -> Response {
    let db = path.get("db");
    // The client (`RESTCatalog::drop_database`) already enforces the non-cascade
    // "database must be empty" check before issuing the DELETE, so the server
    // force-drops with cascade=true.
    let mut views = state.views.lock().await;
    match state.catalog.drop_database(&db, false, true).await {
        Ok(()) => {
            views.retain(|id, _| id.database() != db);
            ok_empty()
        }
        Err(e) => error_response(e),
    }
}

async fn list_tables(path: RestPath, Extension(state): Extension<Arc<AppState>>) -> Response {
    let db = path.get("db");
    match state.catalog.list_tables(&db).await {
        Ok(mut tables) => {
            tables.sort();
            (
                StatusCode::OK,
                Json(ListTablesResponse::new(Some(tables), None)),
            )
                .into_response()
        }
        Err(e) => error_response(e),
    }
}

async fn create_table(
    path: RestPath,
    Extension(state): Extension<Arc<AppState>>,
    Json(request): Json<CreateTableRequest>,
) -> Response {
    // Trust the path's database; take the table name from the request body.
    let identifier = Identifier::new(path.get("db"), request.identifier.object().to_string());
    let views = state.views.lock().await;
    if views.contains_key(&identifier) {
        return error_response(Error::TableAlreadyExist {
            full_name: identifier.full_name(),
        });
    }
    match state
        .catalog
        .create_table(&identifier, request.schema, false)
        .await
    {
        Ok(()) => ok_empty(),
        Err(e) => error_response(e),
    }
}

async fn get_table(path: RestPath, Extension(state): Extension<Arc<AppState>>) -> Response {
    let table = path.get("table");
    let identifier = Identifier::new(path.get("db"), table.clone());
    // Raw metadata, not a constructed table: engine-served types must stay
    // describable so clients can route them.
    let (location, table_schema) = match state.catalog.fetch_table_schema(&identifier).await {
        Ok(loaded) => loaded,
        Err(e) => return error_response(e),
    };
    let options = table_schema.core_options();
    let location = if matches!(options.table_type(), Ok(TableType::ObjectTable)) {
        options
            .path()
            .filter(|path| !path.trim().is_empty())
            .map(str::to_owned)
            .unwrap_or(location)
    } else {
        location
    };
    let schema = table_schema.to_schema();

    let response = GetTableResponse::new(
        // FileSystemCatalog has no UUID concept; the full name is a stable id
        // that satisfies the client's RESTEnv requirement.
        Some(identifier.full_name()),
        Some(identifier.database().to_string()),
        Some(table),
        Some(location),
        Some(false),
        Some(table_schema.id()),
        Some(schema),
        empty_audit(),
    );
    (StatusCode::OK, Json(response)).into_response()
}

async fn drop_table(path: RestPath, Extension(state): Extension<Arc<AppState>>) -> Response {
    let identifier = Identifier::new(path.get("db"), path.get("table"));
    match state.catalog.drop_table(&identifier, false).await {
        Ok(()) => ok_empty(),
        Err(e) => error_response(e),
    }
}

async fn alter_table(
    path: RestPath,
    Extension(state): Extension<Arc<AppState>>,
    Json(request): Json<AlterTableRequest>,
) -> Response {
    let identifier = Identifier::new(path.get("db"), path.get("table"));
    match state
        .catalog
        .alter_table(&identifier, request.changes, false)
        .await
    {
        Ok(()) => ok_empty(),
        Err(e) => error_response(e),
    }
}

async fn rename_table(
    Extension(state): Extension<Arc<AppState>>,
    Json(request): Json<RenameTableRequest>,
) -> Response {
    let views = state.views.lock().await;
    if views.contains_key(&request.destination) {
        return error_response(Error::TableAlreadyExist {
            full_name: request.destination.full_name(),
        });
    }
    match state
        .catalog
        .rename_table(&request.source, &request.destination, false)
        .await
    {
        Ok(()) => ok_empty(),
        Err(e) => error_response(e),
    }
}

// Views are held by the test server because FileSystemCatalog has no view storage.
async fn check_view_target(
    catalog: &FileSystemCatalog,
    views: &BTreeMap<Identifier, ViewSchema>,
    id: &Identifier,
) -> paimon::Result<()> {
    if views.contains_key(id)
        || catalog
            .list_tables(id.database())
            .await?
            .iter()
            .any(|name| name == id.object())
    {
        return Err(Error::ViewAlreadyExist {
            full_name: id.full_name(),
        });
    }
    Ok(())
}

fn missing_view(id: &Identifier) -> Response {
    error_response(Error::ViewNotExist {
        full_name: id.full_name(),
    })
}

async fn create_view(
    path: RestPath,
    Extension(state): Extension<Arc<AppState>>,
    Json(request): Json<CreateViewRequest>,
) -> Response {
    let id = Identifier::new(path.get("db"), request.identifier.object());
    let mut views = state.views.lock().await;
    if let Err(e) = check_view_target(&state.catalog, &views, &id).await {
        return error_response(e);
    }
    views.insert(id, request.schema);
    ok_empty()
}

async fn list_views(path: RestPath, Extension(state): Extension<Arc<AppState>>) -> Response {
    let db = path.get("db");
    let views = state.views.lock().await;
    if let Err(e) = state.catalog.get_database(&db).await {
        return error_response(e);
    }
    let names = views
        .keys()
        .filter(|id| id.database() == db)
        .map(|id| id.object().to_string())
        .collect();
    Json(ListViewsResponse {
        views: Some(names),
        next_page_token: None,
    })
    .into_response()
}

async fn get_view(path: RestPath, Extension(state): Extension<Arc<AppState>>) -> Response {
    let id = Identifier::new(path.get("db"), path.get("view"));
    let views = state.views.lock().await;
    let Some(schema) = views.get(&id) else {
        return missing_view(&id);
    };
    Json(GetViewResponse {
        // Java RESTCatalog overlays the audit owner on the schema's options.
        audit: AuditRESTResponse {
            owner: schema.options().get("owner").cloned(),
            ..empty_audit()
        },
        id: None,
        name: Some(id.object().to_string()),
        schema: schema.clone(),
    })
    .into_response()
}

async fn alter_view(
    path: RestPath,
    Extension(state): Extension<Arc<AppState>>,
    Json(request): Json<AlterViewRequest>,
) -> Response {
    let id = Identifier::new(path.get("db"), path.get("view"));
    let mut views = state.views.lock().await;
    let Some(schema) = views.get_mut(&id) else {
        return missing_view(&id);
    };
    match schema.clone().with_changes(&id, request.changes) {
        Ok(updated) => {
            *schema = updated;
            ok_empty()
        }
        Err(e) => error_response(e),
    }
}

async fn rename_view(
    Extension(state): Extension<Arc<AppState>>,
    Json(request): Json<RenameTableRequest>,
) -> Response {
    let mut views = state.views.lock().await;
    if !views.contains_key(&request.source) {
        return missing_view(&request.source);
    }
    if let Err(e) = check_view_target(&state.catalog, &views, &request.destination).await {
        return error_response(e);
    }
    let schema = views
        .remove(&request.source)
        .expect("source view was checked under the same lock");
    views.insert(request.destination, schema);
    ok_empty()
}

async fn drop_view(path: RestPath, Extension(state): Extension<Arc<AppState>>) -> Response {
    let id = Identifier::new(path.get("db"), path.get("view"));
    if state.views.lock().await.remove(&id).is_none() {
        return missing_view(&id);
    }
    ok_empty()
}

/// Request body posted by the client's `RESTSnapshotCommit` (see
/// `crates/paimon/src/api/rest_api.rs::commit_snapshot`).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommitRequest {
    #[serde(default)]
    table_uuid: Option<String>,
    snapshot: Snapshot,
    #[serde(default)]
    statistics: serde_json::Value,
}

async fn commit(
    path: RestPath,
    Extension(state): Extension<Arc<AppState>>,
    Json(request): Json<CommitRequest>,
) -> Response {
    let _ = (request.table_uuid, request.statistics);
    let identifier = Identifier::new(path.get("db"), path.get("table"));

    // Resolve the table's FileIO and on-disk location, then persist the posted
    // snapshot exactly like the filesystem catalog's own commit path does.
    let resolved = match state.catalog.get_table(&identifier).await {
        Ok(t) => t,
        Err(e) => return error_response(e),
    };
    match resolved
        .snapshot_manager()
        .commit_snapshot(&request.snapshot)
        .await
    {
        Ok(success) => (StatusCode::OK, Json(json!({ "success": success }))).into_response(),
        Err(e) => error_response(e),
    }
}

/// Load the latest snapshot from the filesystem catalog, respecting branch suffixes.
async fn load_snapshot(path: RestPath, Extension(state): Extension<Arc<AppState>>) -> Response {
    let identifier = Identifier::new(path.get("db"), path.get("table"));
    let parsed = match identifier.parsed_object_name() {
        Ok(parsed) if parsed.system_table().is_none() => parsed,
        Ok(_) => {
            return error_response(Error::Unsupported {
                message: "System tables do not expose a table snapshot".to_string(),
            })
        }
        Err(error) => return error_response(error),
    };
    let base = Identifier::new(identifier.database(), parsed.table());
    let table = match state.catalog.get_table(&base).await {
        Ok(table) => table,
        Err(error) => return error_response(error),
    };
    let manager = table
        .snapshot_manager()
        .with_branch(parsed.branch_or_default());
    match manager.get_latest_snapshot().await {
        Ok(snapshot) => {
            let response = GetTableSnapshotResponse {
                snapshot: snapshot.map(|snapshot| TableSnapshot {
                    record_count: snapshot.total_record_count(),
                    snapshot,
                    // The snapshot alone does not contain these statistics.
                    file_size_in_bytes: None,
                    file_count: None,
                    last_file_creation_time: None,
                }),
            };
            (StatusCode::OK, Json(response)).into_response()
        }
        Err(error) => error_response(error),
    }
}

/// List a table's partitions, computed from the latest snapshot on disk.
///
/// Mirrors `Catalog::list_partitions`: resolve the table, then derive partition
/// aggregates from the filesystem via [`list_partitions_from_file_system`]. The
/// pagination params (`maxResults`/`pageToken`) are accepted but ignored — the
/// whole set is returned in one page (`nextPageToken = null`).
async fn list_partitions(
    path: RestPath,
    Query(_params): Query<HashMap<String, String>>,
    Extension(state): Extension<Arc<AppState>>,
) -> Response {
    let identifier = Identifier::new(path.get("db"), path.get("table"));
    let resolved = match state.catalog.get_table(&identifier).await {
        Ok(t) => t,
        Err(e) => return error_response(e),
    };
    match list_partitions_from_file_system(&resolved).await {
        Ok(partitions) => (
            StatusCode::OK,
            Json(ListPartitionsResponse::new(Some(partitions), None)),
        )
            .into_response(),
        Err(e) => error_response(e),
    }
}

async fn table_token_stub() -> Response {
    let body = ErrorResponse::new(
        None,
        None,
        Some(
            "Data token is not supported by paimon-rest-server; \
             set data-token.enabled=false (the default)."
                .to_string(),
        ),
        Some(StatusCode::NOT_IMPLEMENTED.as_u16() as i32),
    );
    (StatusCode::NOT_IMPLEMENTED, Json(body)).into_response()
}

async fn tags_stub() -> Response {
    let body = ErrorResponse::new(
        None,
        None,
        Some("Tags are not supported by paimon-rest-server.".to_string()),
        Some(StatusCode::NOT_IMPLEMENTED.as_u16() as i32),
    );
    (StatusCode::NOT_IMPLEMENTED, Json(body)).into_response()
}

fn empty_audit() -> AuditRESTResponse {
    AuditRESTResponse::new(None, None, None, None, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn resource_type_of(error: Error) -> (StatusCode, Option<String>) {
        let response = error_response(error);
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let json: serde_json::Value = serde_json::from_slice(&bytes).expect("parse body");
        let resource_type = json
            .get("resourceType")
            .and_then(|value| value.as_str())
            .map(str::to_string);
        (status, resource_type)
    }

    /// A Java client keys off `resourceType` and compares it case-sensitively, so
    /// these are wire values, not free-form labels.
    #[tokio::test]
    async fn database_and_table_errors_use_javas_uppercase_resource_type() {
        for (error, expected_status, expected_type) in [
            (
                Error::DatabaseNotExist {
                    database: "db".to_string(),
                },
                StatusCode::NOT_FOUND,
                "DATABASE",
            ),
            (
                Error::TableNotExist {
                    full_name: "db.t".to_string(),
                },
                StatusCode::NOT_FOUND,
                "TABLE",
            ),
            (
                Error::DatabaseAlreadyExist {
                    database: "db".to_string(),
                },
                StatusCode::CONFLICT,
                "DATABASE",
            ),
            (
                Error::TableAlreadyExist {
                    full_name: "db.t".to_string(),
                },
                StatusCode::CONFLICT,
                "TABLE",
            ),
            (
                Error::DatabaseNotEmpty {
                    database: "db".to_string(),
                },
                StatusCode::CONFLICT,
                "DATABASE",
            ),
        ] {
            let label = expected_type;
            let (status, resource_type) = resource_type_of(error).await;
            assert_eq!(status, expected_status, "{label}");
            assert_eq!(resource_type.as_deref(), Some(expected_type), "{label}");
        }
    }
}
