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

const SCHEMA_DIR: &str = "schema";
const SCHEMA_PREFIX: &str = "schema-";
const BRANCH_CREATION_MARKER: &str = ".creating";
pub(super) const INITIAL_LAYOUT_MARKER: &str = ".initial-layout";

/// Keep the storage operation and its cleanup together even if the client
/// drops its request while a conditional write is in flight.
pub(super) async fn finish_publication<T: Send + 'static>(
    publish: impl std::future::Future<Output = crate::Result<T>> + Send + 'static,
) -> crate::Result<T> {
    tokio::spawn(publish)
        .await
        .map_err(|error| crate::Error::DataInvalid {
            message: format!("Metadata publication task failed: {error}"),
            source: Some(Box::new(error)),
        })?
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
    cache: Arc<Mutex<HashMap<i64, Arc<TableSchema>>>>,
}

impl SchemaManager {
    pub fn new(file_io: FileIO, table_path: String) -> Self {
        Self {
            file_io,
            table_path,
            cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Retain a trusted schema already resolved by this table's catalog.
    /// REST catalogs need not expose these definitions as filesystem files.
    pub(super) fn cache_resolved_schema(&self, schema: TableSchema) {
        self.cache
            .lock()
            .unwrap()
            .entry(schema.id())
            .or_insert_with(|| Arc::new(schema));
    }

    pub(super) fn cached_schema(&self, schema_id: i64) -> Option<Arc<TableSchema>> {
        self.cache.lock().unwrap().get(&schema_id).cloned()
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
        let schemas = source.cache.lock().unwrap().clone();
        let mut cache = self.cache.lock().unwrap();
        for (id, schema) in schemas {
            cache.entry(id).or_insert(schema);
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

    pub(super) fn branch_creation_marker(&self) -> String {
        format!("{}/{}", self.schema_directory(), BRANCH_CREATION_MARKER)
    }

    /// The first snapshot and a layout-changing ALTER publish *different*
    /// files. Each must recheck the other file while holding the same lock.
    /// Return None if a concurrent publisher owns the lock.
    pub(crate) async fn with_initial_layout_lock<T: Send + 'static, F>(
        &self,
        publish: F,
    ) -> crate::Result<Option<T>>
    where
        F: std::future::Future<Output = crate::Result<T>> + Send + 'static,
    {
        let manager = self.clone();
        finish_publication(async move { manager.publish_locked(publish).await }).await
    }

    async fn publish_locked<T>(
        &self,
        publish: impl std::future::Future<Output = crate::Result<T>>,
    ) -> crate::Result<Option<T>> {
        // An advisory lock on the schema directory is released even if the
        // process exits before publication. It leaves no files for Java.
        #[cfg(all(feature = "storage-fs", unix))]
        if let Ok((op, relative)) = self.file_io.create_static(&self.schema_directory()) {
            if op.info().scheme() == "fs" {
                use opendal::raw::{new_std_io_error, normalize_path};
                let path = std::path::Path::new(&op.info().root()).join(normalize_path(&relative));
                let dir = tokio::fs::File::open(path)
                    .await
                    .map_err(new_std_io_error)?
                    .into_std()
                    .await;
                match dir.try_lock() {
                    Ok(()) => return publish.await.map(Some),
                    Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
                    Err(std::fs::TryLockError::Error(e)) => return Err(new_std_io_error(e).into()),
                }
            }
        }

        let marker = format!("{}/{INITIAL_LAYOUT_MARKER}", self.schema_directory());
        if !self
            .file_io
            .write_atomic_if_not_exists(&marker, bytes::Bytes::from_static(b"1"))
            .await?
        {
            return Ok(None);
        }
        let result = publish.await;
        self.file_io.delete_file(&marker).await?;
        result.map(Some)
    }

    // Read the marker and schemas in the same listing. A branch under
    // construction must not expose an intermediate schema as its head.
    pub(super) async fn stored_schema_ids(&self) -> crate::Result<(bool, Vec<i64>)> {
        let mut creating = false;
        let mut ids = Vec::new();
        for status in self.file_io.list_status(&self.schema_directory()).await? {
            if status.is_dir {
                continue;
            }
            let name = get_basename(&status.path);
            if name == BRANCH_CREATION_MARKER {
                creating = true;
            } else if let Some(id) = name
                .strip_prefix(SCHEMA_PREFIX)
                .and_then(|s| s.parse().ok())
            {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        Ok((creating, ids))
    }

    /// List all schema ids sorted ascending. Returns an empty vector if the
    /// schema directory is missing or empty.
    ///
    /// Mirrors Java [SchemaManager.listAllIds()](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java).
    pub async fn list_all_ids(&self) -> crate::Result<Vec<i64>> {
        let (creating, ids) = self.stored_schema_ids().await?;
        Ok(if creating { Vec::new() } else { ids })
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
        // Fast path: check cache under a short lock.
        {
            let cache = self.cache.lock().unwrap();
            if let Some(schema) = cache.get(&schema_id) {
                return Ok(schema.clone());
            }
        }

        // Cache miss — load from file (no lock held during I/O).
        let path = self.schema_path(schema_id);
        let input = self.file_io.new_input(&path)?;
        let bytes = input.read().await?;
        let schema: TableSchema =
            serde_json::from_slice(&bytes).map_err(|e| crate::Error::DataInvalid {
                message: format!("Failed to parse schema file: {path}"),
                source: Some(Box::new(e)),
            })?;
        // ALTER derives its next file name from the stored ID. A lower ID
        // would make it retry the same occupied version indefinitely.
        if schema.id() != schema_id {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Expected schema {schema_id} in '{path}', found {}",
                    schema.id()
                ),
                source: None,
            });
        }
        let schema = Arc::new(schema);

        // Insert into shared cache (short lock).
        {
            let mut cache = self.cache.lock().unwrap();
            cache.entry(schema_id).or_insert_with(|| schema.clone());
        }

        Ok(schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIOBuilder;
    use crate::spec::Schema;
    use bytes::Bytes;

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
    async fn cancelling_client_does_not_abandon_the_initial_layout_lock() {
        let manager = SchemaManager::new(memory_file_io(), "memory:/cancel".into());
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, finish) = tokio::sync::oneshot::channel();
        let writer = manager.clone();
        let client = tokio::spawn(async move {
            writer
                .with_initial_layout_lock(async move {
                    started.send(()).unwrap();
                    finish.await.unwrap();
                    Ok(())
                })
                .await
        });
        ready.await.unwrap();
        client.abort();
        assert!(client.await.unwrap_err().is_cancelled());
        assert!(manager
            .with_initial_layout_lock(async { Ok(()) })
            .await
            .unwrap()
            .is_none());
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while manager
                .with_initial_layout_lock(async { Ok(()) })
                .await
                .unwrap()
                .is_none()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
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
    async fn latest_rejects_a_schema_with_a_mismatched_id_before_caching() {
        let io = memory_file_io();
        let manager = SchemaManager::new(io.clone(), "memory:/wrong_id".into());
        let schema = TableSchema::new(0, &Schema::builder().build().unwrap());
        io.new_output(&manager.schema_path(1))
            .unwrap()
            .write(serde_json::to_vec(&schema).unwrap().into())
            .await
            .unwrap();
        assert!(matches!(
            manager.latest().await,
            Err(crate::Error::DataInvalid { .. })
        ));
        assert!(manager.cached_schema(1).is_none());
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
