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
//! persists the posted snapshot through the filesystem catalog).
//!
//! Because both the server and the client point at the *same* local warehouse,
//! the client writes data files directly while the server only persists the
//! snapshot metadata it receives on the commit endpoint.
//!
//! # Example
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
//! let server = paimon_rest_server::FsRestCatalogServer::start("/tmp/paimon-wh", "").await?;
//! println!("listening on {}", server.url());
//! # Ok(()) }
//! ```

use std::collections::HashMap;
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

use paimon::api::{
    AlterDatabaseRequest, AlterTableRequest, AuditRESTResponse, ConfigResponse, CreateTableRequest,
    ErrorResponse, GetDatabaseResponse, GetTableResponse, GetTableSnapshotResponse,
    ListDatabasesResponse, ListPartitionsResponse, ListTablesResponse, RESTUtil,
    RenameTableRequest, ResourcePaths, TableSnapshot,
};
use paimon::catalog::{list_partitions_from_file_system, Catalog, Identifier};
use paimon::common::{CatalogOptions, Options};
use paimon::spec::{Schema, Snapshot, TableSchema};
use paimon::{Error, FileSystemCatalog};

/// Convenience boxed error type for server construction (covers both
/// [`paimon::Error`] from catalog setup and [`std::io::Error`] from binding).
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Shared server state handed to every request handler.
struct AppState {
    catalog: FileSystemCatalog,
    config: ConfigResponse,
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

        let state = Arc::new(AppState { catalog, config });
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
            &format!("{base}/databases/:db/exclusive-tables"),
            post(create_table_exclusive),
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
    match state.catalog.drop_database(&db, false, true).await {
        Ok(()) => ok_empty(),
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
    let identifier = Identifier::new(path.get("db"), path.get("table"));
    // Raw metadata, not a constructed table: engine-served types must stay
    // describable so clients can route them.
    let (location, schema, uuid) = match state.catalog.fetch_table_schema_with_id(&identifier).await
    {
        Ok(loaded) => loaded,
        Err(e) => return error_response(e),
    };
    match table_metadata(&identifier, location, &schema, uuid) {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(error) => error_response(error),
    }
}

async fn create_table_exclusive(
    path: RestPath,
    Extension(state): Extension<Arc<AppState>>,
    Json(request): Json<CreateTableRequest>,
) -> Response {
    let identifier = Identifier::new(path.get("db"), request.identifier.object());
    let table = match state
        .catalog
        .create_table_exclusive(&identifier, request.schema)
        .await
    {
        Ok(table) => table,
        Err(error) => return error_response(error),
    };
    let Some(uuid) = table.creation_uuid() else {
        return error_response(Error::DataInvalid {
            message: "Exclusive creation did not produce a table identity".to_string(),
            source: None,
        });
    };
    match table_metadata(
        &identifier,
        table.location().to_string(),
        table.schema(),
        uuid.to_owned(),
    ) {
        Ok(response) => (StatusCode::CREATED, Json(response)).into_response(),
        Err(error) => error_response(error),
    }
}

fn table_metadata(
    identifier: &Identifier,
    location: String,
    table_schema: &TableSchema,
    uuid: String,
) -> Result<GetTableResponse, Error> {
    // Convert the stored `TableSchema` into the DDL `Schema` the response
    // carries. `Schema` is a field subset of `TableSchema` (both camelCase),
    // and serde ignores the extra keys, preserving field ids exactly.
    let schema = serde_json::to_value(table_schema)
        .and_then(serde_json::from_value::<Schema>)
        .map_err(|error| Error::DataInvalid {
            message: format!("Failed to convert table schema: {error}"),
            source: Some(Box::new(error)),
        })?;

    Ok(GetTableResponse::new(
        Some(uuid),
        Some(identifier.database().to_string()),
        Some(identifier.object().to_string()),
        Some(location),
        Some(false),
        Some(table_schema.id()),
        Some(schema),
        empty_audit(),
    ))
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
    match state
        .catalog
        .rename_table(&request.source, &request.destination, false)
        .await
    {
        Ok(()) => ok_empty(),
        Err(e) => error_response(e),
    }
}

/// Request body posted by the client's `RESTSnapshotCommit` (see
/// `crates/paimon/src/api/rest_api.rs::commit_snapshot`).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommitRequest {
    #[serde(default, alias = "tableUuid")]
    table_id: Option<String>,
    base_snapshot_uuid: Option<String>,
    snapshot: Snapshot,
}

async fn commit(
    path: RestPath,
    Extension(state): Extension<Arc<AppState>>,
    Json(request): Json<CommitRequest>,
) -> Response {
    let identifier = Identifier::new(path.get("db"), path.get("table"));

    match state
        .catalog
        .commit_snapshot_for_table(
            &identifier,
            request.table_id.as_deref(),
            request.base_snapshot_uuid.as_deref(),
            &request.snapshot,
        )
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
