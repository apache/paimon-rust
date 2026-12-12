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

//! Schema manager for reading versioned table schemas.
//!
//! Reference: [org.apache.paimon.schema.SchemaManager](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java)

use crate::io::FileIO;
use crate::spec::TableSchema;
use futures::future::try_join_all;
use opendal::raw::get_basename;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::OnceCell;

const SCHEMA_DIR: &str = "schema";
const SCHEMA_PREFIX: &str = "schema-";

#[derive(Debug, Default)]
struct SchemaCache {
    resolved: HashMap<i64, Arc<TableSchema>>,
    loading: HashMap<i64, PendingLoad>,
}

type LoadResult = Result<Arc<TableSchema>, Arc<crate::Error>>;

#[derive(Debug, Default)]
struct PendingLoad {
    result: Arc<OnceCell<LoadResult>>,
    callers: usize,
}

struct SchemaLoad<'a> {
    schema_id: i64,
    result: Arc<OnceCell<LoadResult>>,
    cache: &'a Mutex<SchemaCache>,
}

impl Drop for SchemaLoad<'_> {
    fn drop(&mut self) {
        if self.result.initialized() {
            return;
        }
        // Only cancellations need cleanup. Completion may have detached this
        // batch and a new caller may already be retrying the same schema.
        let mut cache = self.cache.lock().unwrap();
        let Some(pending) = cache.loading.get_mut(&self.schema_id) else {
            return;
        };
        if !Arc::ptr_eq(&pending.result, &self.result) {
            return;
        }
        pending.callers -= 1;
        if pending.callers == 0 {
            cache.loading.remove(&self.schema_id);
        }
    }
}

// Error is not Clone. Keep the original cause and storage retry classification
// when multiple callers need owned errors from the same read.
fn shared_schema_error(error: Arc<crate::Error>) -> crate::Error {
    use crate::Error;
    let error = match Arc::try_unwrap(error) {
        Ok(original) => return original,
        Err(shared) => shared,
    };
    match error.as_ref() {
        Error::RestApi { source } => Error::RestApi {
            source: source.clone(),
        },
        Error::IoUnexpected { message, source } => Error::IoUnexpected {
            message: message.clone(),
            source: Box::new(
                opendal::Error::new(source.kind(), source.message())
                    .with_temporary(source.is_temporary())
                    .with_persistent(source.is_persistent())
                    .set_source(error),
            ),
        },
        Error::DataInvalid { message, .. } => Error::DataInvalid {
            message: message.clone(),
            source: Some(Box::new(error)),
        },
        Error::ProcessForkUnsupported { message } => Error::ProcessForkUnsupported {
            message: message.clone(),
        },
        Error::IoUnsupported { message } => Error::IoUnsupported {
            message: message.clone(),
        },
        Error::ConfigInvalid { message } => Error::ConfigInvalid {
            message: message.clone(),
        },
        Error::Unsupported { message } => Error::Unsupported {
            message: message.clone(),
        },
        _ => Error::UnexpectedError {
            message: error.to_string(),
            source: Some(Box::new(error)),
        },
    }
}

/// Manager for versioned table schema files.
///
/// Each table stores schema versions as JSON files under `{table_path}/schema/schema-{id}`.
/// When a schema evolution occurs (e.g. ADD COLUMN, ALTER COLUMN TYPE), a new schema file
/// is written with an incremented ID. Data files record which schema they were written with
/// via `DataFileMeta.schema_id`.
///
/// The schema cache is shared across clones via `Arc`, so multiple readers
/// (e.g. parallel split streams) benefit from a single cache.
///
/// Reference: [org.apache.paimon.schema.SchemaManager](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java)
#[derive(Debug, Clone)]
pub struct SchemaManager {
    file_io: FileIO,
    table_path: String,
    /// Shared cache of loaded schemas by ID.
    cache: Arc<Mutex<SchemaCache>>,
}

impl SchemaManager {
    pub fn new(file_io: FileIO, table_path: String) -> Self {
        Self {
            file_io,
            table_path,
            cache: Arc::new(Mutex::new(SchemaCache::default())),
        }
    }

    /// Retain a trusted schema already resolved by this table's catalog.
    /// REST catalogs need not expose these definitions as filesystem files.
    pub(super) fn cache_resolved_schema(&self, schema: TableSchema) {
        self.cache
            .lock()
            .unwrap()
            .resolved
            .entry(schema.id())
            .or_insert_with(|| Arc::new(schema));
    }

    pub(super) fn cached_schema(&self, schema_id: i64) -> Option<Arc<TableSchema>> {
        self.cache.lock().unwrap().resolved.get(&schema_id).cloned()
    }

    /// Carry immutable, already loaded metadata to a same-table read view.
    /// Copy the source under its lock before locking the destination so clones
    /// sharing one cache cannot deadlock each other.
    pub(super) fn inherit_cached_schemas(&self, source: &Self) -> crate::Result<()> {
        if self.table_path != source.table_path {
            return Err(crate::Error::DataInvalid {
                message: "Cannot share schema metadata across tables or branches".into(),
                source: None,
            });
        }
        let schemas = source.cache.lock().unwrap().resolved.clone();
        let mut cache = self.cache.lock().unwrap();
        for (id, schema) in schemas {
            cache.resolved.entry(id).or_insert(schema);
        }
        Ok(())
    }

    /// Path to the schema directory (e.g. `{table_path}/schema`).
    fn schema_directory(&self) -> String {
        format!("{}/{}", self.table_path.trim_end_matches('/'), SCHEMA_DIR)
    }

    /// Create a SchemaManager for a branch of this table.
    pub fn with_branch(&self, branch_name: &str) -> Self {
        let branch_path = format!(
            "{}/branch/branch-{}",
            self.table_path.trim_end_matches('/'),
            branch_name
        );
        Self::new(self.file_io.clone(), branch_path)
    }

    /// Path to a specific schema file (e.g. `{table_path}/schema/schema-0`).
    pub fn schema_path(&self, schema_id: i64) -> String {
        format!("{}/{}{}", self.schema_directory(), SCHEMA_PREFIX, schema_id)
    }

    /// List all schema ids sorted ascending. Returns an empty vector if the
    /// schema directory is missing or empty.
    ///
    /// Mirrors Java [SchemaManager.listAllIds()](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java).
    pub async fn list_all_ids(&self) -> crate::Result<Vec<i64>> {
        let mut ids: Vec<i64> = self
            .file_io
            .list_status(&self.schema_directory())
            .await?
            .into_iter()
            .filter(|s| !s.is_dir)
            .filter_map(|s| {
                get_basename(s.path.as_str())
                    .strip_prefix(SCHEMA_PREFIX)?
                    .parse::<i64>()
                    .ok()
            })
            .collect();
        ids.sort_unstable();
        Ok(ids)
    }

    /// List all schemas sorted by id ascending.
    ///
    /// Mirrors Java [SchemaManager.listAll()](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java).
    pub async fn list_all(&self) -> crate::Result<Vec<Arc<TableSchema>>> {
        let ids = self.list_all_ids().await?;
        // Catalog-resolved schemas can have synthetic timestamps. Enumerated
        // schema files are authoritative for the persisted schema history.
        let stored = Self::new(self.file_io.clone(), self.table_path.clone());
        try_join_all(ids.into_iter().map(|id| stored.schema(id))).await
    }

    /// Return the schema with the highest id, or `None` when no schema files
    /// exist under the schema directory.
    ///
    /// Mirrors Java [SchemaManager.latest()](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java).
    pub async fn latest(&self) -> crate::Result<Option<Arc<TableSchema>>> {
        let ids = self.list_all_ids().await?;
        match ids.last() {
            Some(&max_id) => Ok(Some(self.schema(max_id).await?)),
            None => Ok(None),
        }
    }

    /// Load a schema by ID. Returns cached version if available.
    ///
    /// The cache is shared across all clones of this `SchemaManager`, so loading
    /// a schema in one stream makes it available to all other streams reading
    /// from the same table.
    ///
    /// Reference: [SchemaManager.schema(long)](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java)
    pub async fn schema(&self, schema_id: i64) -> crate::Result<Arc<TableSchema>> {
        let load = {
            let mut cache = self.cache.lock().unwrap();
            if let Some(schema) = cache.resolved.get(&schema_id) {
                return Ok(schema.clone());
            }
            let pending = cache.loading.entry(schema_id).or_default();
            pending.callers += 1;
            SchemaLoad {
                schema_id,
                result: pending.result.clone(),
                cache: &self.cache,
            }
        };
        let result = load
            .result
            .get_or_init(|| self.load_schema(schema_id))
            .await
            .clone();
        drop(load);
        result.map_err(shared_schema_error)
    }

    async fn load_schema(&self, schema_id: i64) -> LoadResult {
        let result = match self.cached_schema(schema_id) {
            Some(schema) => Ok(schema),
            None => self.read_schema(schema_id).await.map(Arc::new),
        };
        let mut cache = self.cache.lock().unwrap();
        // Existing callers retain the cell. A later caller can retry a failure
        // immediately, even before all waiters have observed it.
        cache.loading.remove(&schema_id);
        // Prefer a catalog result supplied while the file read was in flight.
        if let Some(schema) = cache.resolved.get(&schema_id) {
            return Ok(schema.clone());
        }
        let schema = result.map_err(Arc::new)?;
        cache.resolved.insert(schema_id, schema.clone());
        Ok(schema)
    }

    async fn read_schema(&self, schema_id: i64) -> crate::Result<TableSchema> {
        let path = self.schema_path(schema_id);
        let input = self.file_io.new_input(&path)?;
        let bytes = input.read().await?;
        serde_json::from_slice(&bytes).map_err(|e| crate::Error::DataInvalid {
            message: format!("Failed to parse schema file: {path}"),
            source: Some(Box::new(e)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::{FileIOBuilder, FileIOProvider};
    use crate::spec::Schema;
    use bytes::Bytes;
    use opendal::Operator;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::{Notify, Semaphore};

    #[derive(Debug)]
    struct CountingSchemaProvider {
        operator: Operator,
        loads: AtomicUsize,
        entered: Notify,
        gate: Semaphore,
    }

    #[async_trait::async_trait]
    impl FileIOProvider for CountingSchemaProvider {
        async fn create(&self, path: &str) -> crate::Result<(Operator, String)> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.gate.acquire().await.unwrap().forget();
            Ok((
                self.operator.clone(),
                path.strip_prefix("memory:/").unwrap().to_string(),
            ))
        }
    }

    fn counting_schema_manager() -> (SchemaManager, Arc<CountingSchemaProvider>) {
        let provider = Arc::new(CountingSchemaProvider {
            operator: Operator::new(opendal::services::Memory::default()).unwrap(),
            loads: AtomicUsize::new(0),
            entered: Notify::new(),
            gate: Semaphore::new(0),
        });
        let file_io = FileIOBuilder::new("memory")
            .with_provider(provider.clone())
            .build()
            .unwrap();
        (
            SchemaManager::new(file_io, "memory:/table".to_string()),
            provider,
        )
    }

    #[tokio::test]
    async fn concurrent_schema_misses_load_once_per_id_across_clones() {
        let (manager, provider) = counting_schema_manager();
        let schema = Schema::builder().build().unwrap();
        for id in [0, 1] {
            provider
                .operator
                .write(
                    &format!("table/schema/schema-{id}"),
                    serde_json::to_vec(&TableSchema::new(id, &schema)).unwrap(),
                )
                .await
                .unwrap();
        }
        let started = Arc::new(AtomicUsize::new(0));
        let all_started = Arc::new(Notify::new());
        let tasks = (0..32)
            .map(|index| {
                let manager = manager.clone();
                let started = started.clone();
                let all_started = all_started.clone();
                tokio::spawn(async move {
                    if started.fetch_add(1, Ordering::SeqCst) == 31 {
                        all_started.notify_one();
                    }
                    manager.schema(index % 2).await.unwrap()
                })
            })
            .collect::<Vec<_>>();
        all_started.notified().await;
        // Both IDs load independently while callers of the same ID wait.
        assert_eq!(provider.loads.load(Ordering::SeqCst), 2);
        provider.gate.add_permits(32);
        for (index, task) in tasks.into_iter().enumerate() {
            let schema = task.await.unwrap();
            assert!(Arc::ptr_eq(
                &schema,
                &manager.schema(index as i64 % 2).await.unwrap()
            ));
        }
        assert_eq!(provider.loads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn catalog_schema_survives_a_concurrent_missing_file() {
        let (manager, provider) = counting_schema_manager();
        let mut loading = Box::pin(manager.schema(0));
        let mut waiting = Box::pin(manager.schema(0));
        assert!(futures::poll!(&mut loading).is_pending());
        assert!(futures::poll!(&mut waiting).is_pending());

        manager.cache_resolved_schema(TableSchema::new(0, &Schema::builder().build().unwrap()));
        let resolved = manager.cached_schema(0).unwrap();
        assert!(Arc::ptr_eq(&resolved, &manager.schema(0).await.unwrap()));

        provider.gate.add_permits(2);
        assert!(Arc::ptr_eq(&resolved, &loading.await.unwrap()));
        assert!(Arc::ptr_eq(&resolved, &waiting.await.unwrap()));
        assert!(Arc::ptr_eq(&resolved, &manager.schema(0).await.unwrap()));
        assert_eq!(provider.loads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn simultaneous_cancellations_remove_the_pending_load() {
        let (manager, provider) = counting_schema_manager();
        let barrier = std::sync::Barrier::new(8);
        let mut reads = Vec::new();
        for _ in 0..8 {
            let mut read = Box::pin(manager.schema(0));
            assert!(futures::poll!(&mut read).is_pending());
            reads.push(read);
        }
        std::thread::scope(|scope| {
            for read in reads {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    drop(read);
                });
            }
        });
        assert!(manager.cache.lock().unwrap().loading.is_empty());
        assert_eq!(provider.loads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn concurrent_missing_schema_reads_share_one_failure_then_retry() {
        let (manager, provider) = counting_schema_manager();
        let mut reads = Vec::new();
        for _ in 0..32 {
            let mut read = Box::pin(manager.schema(0));
            assert!(futures::poll!(&mut read).is_pending());
            reads.push(read);
        }
        // Allow even the uncoalesced case to finish so the count catches retries.
        provider.gate.add_permits(32);
        for read in reads {
            let crate::Error::IoUnexpected { source, .. } = read.await.unwrap_err() else {
                panic!("expected a storage error");
            };
            assert_eq!(source.kind(), opendal::ErrorKind::NotFound);
        }
        assert_eq!(provider.loads.load(Ordering::SeqCst), 1);
        assert!(manager.cache.lock().unwrap().loading.is_empty());

        let schema = TableSchema::new(0, &Schema::builder().build().unwrap());
        provider
            .operator
            .write(
                "table/schema/schema-0",
                serde_json::to_vec(&schema).unwrap(),
            )
            .await
            .unwrap();
        provider.gate.add_permits(1);
        assert_eq!(manager.schema(0).await.unwrap().id(), 0);
        assert_eq!(provider.loads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn shared_schema_reads_preserve_rest_token_refresh_errors() {
        use crate::api::rest_api::RESTApi;
        use crate::api::rest_error::RestError;
        use crate::api::GetTableTokenResponse;
        use crate::catalog::{Identifier, RESTTokenFileIO};
        use crate::common::{CatalogOptions, Options};
        use crate::io::FileIOCacheContext;
        use axum::extract::State;
        use axum::http::StatusCode;
        use axum::routing::get;
        use axum::{Json, Router};

        async fn token(
            State(requests): State<Arc<AtomicUsize>>,
        ) -> Result<Json<GetTableTokenResponse>, (StatusCode, &'static str)> {
            if requests.fetch_add(1, Ordering::SeqCst) == 0 {
                // Build the table FileIO with a token that requires immediate refresh.
                return Ok(Json(GetTableTokenResponse {
                    token: HashMap::new(),
                    expires_at_millis: Some(0),
                }));
            }
            Err((StatusCode::FORBIDDEN, "schema token refresh denied"))
        }

        let requests = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/v1/databases/db/tables/t/token", get(token))
            .with_state(requests.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut options = Options::new();
        options.set(CatalogOptions::URI, format!("http://{address}"));
        options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
        options.set(CatalogOptions::TOKEN, "test-token");
        let api = Arc::new(RESTApi::new(options.clone(), false).await.unwrap());
        let cache = FileIOCacheContext::from_props(options.to_map()).unwrap();
        let provider = Arc::new(RESTTokenFileIO::new(
            Identifier::new("db", "t"),
            "memory:/table".into(),
            options,
            api,
            None,
            cache,
        ));
        let manager = SchemaManager::new(
            provider.build_file_io().await.unwrap(),
            "memory:/table".into(),
        );

        let (first, waiter) = tokio::join!(manager.schema(0), manager.schema(0));
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        let retry = manager.schema(0).await;
        server.abort();
        assert_eq!(requests.load(Ordering::SeqCst), 3);
        for result in [first, waiter, retry] {
            assert!(matches!(result.unwrap_err(), crate::Error::RestApi {
                source: RestError::Forbidden { message },
            } if message == "schema token refresh denied"));
        }
    }

    #[tokio::test]
    async fn retry_does_not_replace_a_pending_waiters_failure() {
        let (manager, provider) = counting_schema_manager();
        provider
            .operator
            .write("table/schema/schema-0", "invalid JSON")
            .await
            .unwrap();
        let mut first = Box::pin(manager.schema(0));
        let mut waiter = Box::pin(manager.schema(0));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut waiter).is_pending());
        provider.gate.add_permits(1);
        assert!(matches!(first.await, Err(crate::Error::DataInvalid { .. })));

        let mut retry = Box::pin(manager.schema(0));
        assert!(futures::poll!(&mut retry).is_pending());
        assert_eq!(provider.loads.load(Ordering::SeqCst), 2);
        assert!(matches!(
            futures::poll!(&mut waiter),
            std::task::Poll::Ready(Err(crate::Error::DataInvalid { .. }))
        ));
        assert!(manager.cache.lock().unwrap().loading.contains_key(&0));
        drop(retry);
        assert!(manager.cache.lock().unwrap().loading.is_empty());
    }

    #[tokio::test]
    async fn failed_schema_loads_are_retried() {
        let (manager, provider) = counting_schema_manager();
        provider.gate.add_permits(3);
        assert!(manager.schema(0).await.is_err());
        assert!(manager.cache.lock().unwrap().loading.is_empty());
        provider
            .operator
            .write("table/schema/schema-0", "invalid JSON")
            .await
            .unwrap();
        assert!(manager.schema(0).await.is_err());
        assert!(manager.cached_schema(0).is_none());
        assert!(manager.cache.lock().unwrap().loading.is_empty());
        let schema = TableSchema::new(0, &Schema::builder().build().unwrap());
        provider
            .operator
            .write(
                "table/schema/schema-0",
                serde_json::to_vec(&schema).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(manager.schema(0).await.unwrap().id(), 0);
        assert_eq!(provider.loads.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn cancelled_schema_load_can_be_retried_and_is_not_inherited() {
        let (manager, provider) = counting_schema_manager();
        let schema = TableSchema::new(0, &Schema::builder().build().unwrap());
        provider
            .operator
            .write(
                "table/schema/schema-0",
                serde_json::to_vec(&schema).unwrap(),
            )
            .await
            .unwrap();
        let loading = manager.clone();
        let task = tokio::spawn(async move { loading.schema(0).await });
        provider.entered.notified().await;

        let view = SchemaManager::new(manager.file_io.clone(), manager.table_path.clone());
        view.inherit_cached_schemas(&manager).unwrap();
        assert!(view.cache.lock().unwrap().resolved.is_empty());
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(manager.cache.lock().unwrap().loading.is_empty());

        provider.gate.add_permits(1);
        let schema = tokio::time::timeout(std::time::Duration::from_secs(5), manager.schema(0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(provider.loads.load(Ordering::SeqCst), 2);
        view.inherit_cached_schemas(&manager).unwrap();
        assert!(Arc::ptr_eq(&schema, &view.schema(0).await.unwrap()));
        assert_eq!(provider.loads.load(Ordering::SeqCst), 2);
    }

    fn memory_file_io() -> FileIO {
        FileIOBuilder::new("memory").build().unwrap()
    }

    async fn write_schema_file(file_io: &FileIO, dir: &str, id: i64) {
        let schema = Schema::builder().build().unwrap();
        let table_schema = TableSchema::new(id, &schema);
        let json = serde_json::to_vec(&table_schema).unwrap();
        let path = format!("{dir}/{SCHEMA_PREFIX}{id}");
        let out = file_io.new_output(&path).unwrap();
        out.write(Bytes::from(json)).await.unwrap();
    }

    #[tokio::test]
    async fn legacy_schema_defaults_apply_to_historical_files() {
        let file_io = memory_file_io();
        let table_path = "memory:/legacy_schema_history";
        let manager = SchemaManager::new(file_io.clone(), table_path.into());
        file_io
            .mkdirs(&format!("{table_path}/schema"))
            .await
            .unwrap();
        let schema = Schema::builder().build().unwrap();
        let mut legacy = serde_json::to_value(TableSchema::new(0, &schema)).unwrap();
        legacy.as_object_mut().unwrap().remove("version");
        file_io
            .new_output(&manager.schema_path(0))
            .unwrap()
            .write(serde_json::to_vec(&legacy).unwrap().into())
            .await
            .unwrap();
        write_schema_file(&file_io, &format!("{table_path}/schema"), 1).await;

        let latest = manager.latest().await.unwrap().unwrap();
        assert_eq!(latest.id(), 1);
        assert_eq!(latest.version(), TableSchema::CURRENT_VERSION);
        assert_eq!(latest.core_options().file_format(), "parquet");
        let historical = manager.schema(0).await.unwrap();
        assert_eq!(historical.version(), 1);
        assert_eq!(historical.core_options().bucket(), 1);
        assert_eq!(historical.core_options().file_format(), "orc");
        assert!(Arc::ptr_eq(&historical, &manager.schema(0).await.unwrap()));
    }

    #[tokio::test]
    async fn list_all_ids_returns_empty_for_missing_directory() {
        let file_io = memory_file_io();
        let sm = SchemaManager::new(file_io, "memory:/list_missing".to_string());
        assert!(sm.list_all_ids().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn list_all_ids_returns_empty_for_empty_directory() {
        let file_io = memory_file_io();
        let table_path = "memory:/list_empty";
        let dir = format!("{table_path}/{SCHEMA_DIR}");
        file_io.mkdirs(&dir).await.unwrap();

        let sm = SchemaManager::new(file_io, table_path.to_string());
        assert!(sm.list_all_ids().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn list_all_ids_sorts_ascending() {
        let file_io = memory_file_io();
        let table_path = "memory:/list_sorted";
        let dir = format!("{table_path}/{SCHEMA_DIR}");
        file_io.mkdirs(&dir).await.unwrap();
        for id in [3, 0, 2, 1] {
            write_schema_file(&file_io, &dir, id).await;
        }

        let sm = SchemaManager::new(file_io, table_path.to_string());
        assert_eq!(sm.list_all_ids().await.unwrap(), vec![0, 1, 2, 3]);
    }

    #[tokio::test]
    async fn list_all_ids_ignores_unrelated_files() {
        let file_io = memory_file_io();
        let table_path = "memory:/list_filter";
        let dir = format!("{table_path}/{SCHEMA_DIR}");
        file_io.mkdirs(&dir).await.unwrap();
        write_schema_file(&file_io, &dir, 0).await;
        // `schema-foo` starts with the prefix but is not an i64.
        let junk = file_io
            .new_output(&format!("{dir}/{SCHEMA_PREFIX}foo"))
            .unwrap();
        junk.write(Bytes::from("{}")).await.unwrap();
        // A completely unrelated file.
        let other = file_io.new_output(&format!("{dir}/README")).unwrap();
        other.write(Bytes::from("hi")).await.unwrap();

        let sm = SchemaManager::new(file_io, table_path.to_string());
        assert_eq!(sm.list_all_ids().await.unwrap(), vec![0]);
    }

    #[tokio::test]
    async fn list_all_loads_schemas_in_order() {
        let file_io = memory_file_io();
        let table_path = "memory:/list_all_load";
        let dir = format!("{table_path}/{SCHEMA_DIR}");
        file_io.mkdirs(&dir).await.unwrap();
        for id in [0, 2, 1] {
            write_schema_file(&file_io, &dir, id).await;
        }

        let sm = SchemaManager::new(file_io, table_path.to_string());
        let schemas = sm.list_all().await.unwrap();
        let ids: Vec<i64> = schemas.iter().map(|s| s.id()).collect();
        assert_eq!(ids, vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn list_all_reads_persisted_schema_after_catalog_cache_seed() {
        let file_io = memory_file_io();
        let path = "memory:/persisted_schema";
        let sm = SchemaManager::new(file_io.clone(), path.to_string());
        let schema = Schema::builder().build().unwrap();
        let mut stored = serde_json::to_value(TableSchema::new(0, &schema)).unwrap();
        stored["timeMillis"] = serde_json::json!(1234);
        file_io
            .new_output(&sm.schema_path(0))
            .unwrap()
            .write(Bytes::from(serde_json::to_vec(&stored).unwrap()))
            .await
            .unwrap();
        let mut resolved = stored.clone();
        resolved["timeMillis"] = serde_json::json!(5678);
        sm.cache_resolved_schema(serde_json::from_value(resolved).unwrap());

        assert_eq!(sm.schema(0).await.unwrap().time_millis(), 5678);
        let schemas = sm.list_all().await.unwrap();
        assert_eq!(schemas.len(), 1);
        assert_eq!(schemas[0].time_millis(), 1234);
        assert_eq!(sm.schema(0).await.unwrap().time_millis(), 5678);
    }

    #[tokio::test]
    async fn latest_returns_none_when_no_schemas() {
        let file_io = memory_file_io();
        let sm = SchemaManager::new(file_io, "memory:/latest_none".to_string());
        assert!(sm.latest().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn latest_returns_max_id_schema() {
        let file_io = memory_file_io();
        let table_path = "memory:/latest_max";
        let dir = format!("{table_path}/{SCHEMA_DIR}");
        file_io.mkdirs(&dir).await.unwrap();
        for id in [0, 5, 2] {
            write_schema_file(&file_io, &dir, id).await;
        }

        let sm = SchemaManager::new(file_io, table_path.to_string());
        let latest = sm.latest().await.unwrap().expect("latest");
        assert_eq!(latest.id(), 5);
    }
}
