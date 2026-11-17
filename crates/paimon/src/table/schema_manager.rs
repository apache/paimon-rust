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

use crate::error::{Error, Result};
use crate::io::FileIO;
use crate::spec::{
    CoreOptions, SchemaChange, TableSchema, TableType, INDEX_FILE_IN_DATA_FILE_DIR_OPTION,
    PRIMARY_KEY_NULLABLE_OPTION, TABLE_TYPE_OPTION,
};
use futures::future::try_join_all;
use opendal::raw::get_basename;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::Mutex as AsyncMutex;

const SCHEMA_DIR: &str = "schema";
const SCHEMA_PREFIX: &str = "schema-";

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
    /// Conclusive LTZ history by (current schema ID, index field ID).
    ltz_history: Arc<Mutex<HashMap<(i64, i32), bool>>>,
    /// Per-ID locks that coalesce concurrent cache misses across clones.
    loading: Arc<Mutex<HashMap<i64, Arc<AsyncMutex<()>>>>>,
}

/// Removes a per-ID load lock once no caller holds it any more.
struct LoadTicket<'a> {
    schema_id: i64,
    /// Taken in `Drop` so the last reference is released under the map guard.
    lock: Option<Arc<AsyncMutex<()>>>,
    loading: &'a Mutex<HashMap<i64, Arc<AsyncMutex<()>>>>,
}

impl LoadTicket<'_> {
    fn lock(&self) -> Arc<AsyncMutex<()>> {
        self.lock
            .as_ref()
            .expect("load ticket lock is only taken on drop")
            .clone()
    }
}

impl Drop for LoadTicket<'_> {
    fn drop(&mut self) {
        let mut loading = self.loading.lock().unwrap();
        let Some(lock) = self.lock.take() else {
            return;
        };
        if !loading
            .get(&self.schema_id)
            .is_some_and(|entry| Arc::ptr_eq(entry, &lock))
        {
            return;
        }
        // Every ticket releases its reference while holding this mutex, so the
        // count below accounts for all other live tickets.
        drop(lock);
        if loading
            .get(&self.schema_id)
            .is_some_and(|entry| Arc::strong_count(entry) == 1)
        {
            loading.remove(&self.schema_id);
        }
    }
}

fn option_change(change: &SchemaChange) -> Option<(&str, Option<&str>)> {
    match change {
        SchemaChange::SetOption { key, value } => Some((key, Some(value))),
        SchemaChange::RemoveOption { key } => Some((key, None)),
        _ => None,
    }
}

// Primary/partition keys are stored in dedicated fields. Replaying those or
// the default table type must not add an option or publish a new schema.
fn unchanged_option(schema: &TableSchema, key: &str, value: &str) -> bool {
    let old = schema.options().get(key).map(String::as_str);
    if key == TABLE_TYPE_OPTION {
        return value.eq_ignore_ascii_case(old.unwrap_or(TableType::default().as_str()));
    }
    if let Some(old) = old {
        return value == old;
    }
    let keys = match key {
        "primary-key" => schema.primary_keys(),
        "partition" => schema.partition_keys(),
        _ => return false,
    };
    value
        .split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .eq(keys.iter().map(String::as_str))
}

/// Mirror SchemaManagerUtils.checkAlterTableOption and checkResetTableOption.
/// Type and physical file locations can already be in use without a snapshot.
pub(crate) fn check_alter_option(
    options: &HashMap<String, String>,
    key: &str,
    value: Option<&str>,
    has_snapshots: bool,
) -> Result<()> {
    let old = options.get(key).map(String::as_str);
    let unsupported = |message: String| Err(Error::Unsupported { message });
    // Java's template strategy changes how external paths are interpreted.
    // Switching to or from it is forbidden even before the first snapshot.
    if key == "data-file.external-paths.strategy" {
        let template = |strategy: Option<&str>| {
            strategy.is_some_and(|s| s.eq_ignore_ascii_case("entropy-inject-template"))
        };
        if template(old) != template(value) {
            return unsupported(
                "Switching to or from entropy-inject-template is not supported.".into(),
            );
        }
    }
    if key == TABLE_TYPE_OPTION
        || (matches!(
            key,
            INDEX_FILE_IN_DATA_FILE_DIR_OPTION | "data-file.path-directory"
        ) && (value.is_some() || old.is_some()))
    {
        return unsupported(format!("Change '{key}' is not supported yet."));
    }
    if !has_snapshots {
        return Ok(());
    }
    let enabled = |s: Option<&str>| s.is_some_and(|s| s.eq_ignore_ascii_case("true"));
    match key {
        "bucket-key"
        | "bucket-function.type"
        | "bucket-function.provider"
        | "merge-engine"
        | "sequence.snapshot-ordering"
        | "aggregation.remove-record-on-delete"
        | "partial-update.remove-record-on-sequence-group"
        | "rowkind.field"
        | "primary-key"
        | PRIMARY_KEY_NULLABLE_OPTION
        | "partition"
        | "dynamic-bucket.initial-buckets"
        | "force-lookup"
        | "row-tracking.enabled"
        | "data-evolution.enabled"
        | "blob-field"
        | "video-frame-field"
        | "blob-descriptor-field"
        | "blob-view-field"
        | "pk-clustering-override" => unsupported(format!("Change '{key}' is not supported yet.")),
        "bucket" if value.is_none() => unsupported("Cannot reset bucket.".into()),
        "bucket" if CoreOptions::new(options).bucket() == -1 => {
            unsupported("Cannot change bucket when it is -1.".into())
        }
        "bucket" if value.and_then(|v| v.parse::<i32>().ok()) == Some(-1) => {
            unsupported("Cannot change bucket to -1.".into())
        }
        "deletion-vectors.enabled"
            if enabled(old) != enabled(value)
                && !enabled(
                    options
                        .get("deletion-vectors.modifiable")
                        .map(String::as_str),
                ) =>
        {
            unsupported(format!(
                "Cannot change deletion vectors mode from {} to {}.",
                enabled(old),
                enabled(value)
            ))
        }
        "data-evolution.nested-field.enabled" if enabled(old) && !enabled(value) => {
            unsupported(format!("Cannot disable table option '{key}'."))
        }
        "ignore-delete" | "ignore-update-before" | "partial-update.remove-record-on-delete"
            if enabled(old) && !enabled(value) =>
        {
            unsupported(format!("Cannot change {key} from true to false."))
        }
        "clustering.columns" if options.contains_key("pk-clustering-override") => unsupported(
            "Cannot change clustering.columns when pk-clustering-override enabled.".into(),
        ),
        _ => Ok(()),
    }
}

impl SchemaManager {
    pub fn new(file_io: FileIO, table_path: String) -> Self {
        Self {
            file_io,
            table_path,
            cache: Arc::new(Mutex::new(HashMap::new())),
            ltz_history: Arc::default(),
            loading: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn load_ticket(&self, schema_id: i64) -> LoadTicket<'_> {
        let mut loading = self.loading.lock().unwrap();
        let lock = loading
            .entry(schema_id)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone();
        LoadTicket {
            schema_id,
            lock: Some(lock),
            loading: &self.loading,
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

    pub(super) fn cached_ltz_history(&self, schema_id: i64, field_id: i32) -> Option<bool> {
        self.ltz_history
            .lock()
            .unwrap()
            .get(&(schema_id, field_id))
            .copied()
    }

    pub(super) fn cache_ltz_history(
        &self,
        schema_id: i64,
        results: impl Iterator<Item = (i32, bool)>,
    ) {
        self.ltz_history
            .lock()
            .unwrap()
            .extend(results.map(|(field_id, had_ltz)| ((schema_id, field_id), had_ltz)));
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

    pub(crate) async fn publish_schema(&self, schema: &TableSchema) -> Result<bool> {
        let content = serde_json::to_vec(schema).map_err(|e| Error::DataInvalid {
            message: format!("Failed to serialize schema: {e}"),
            source: Some(Box::new(e)),
        })?;
        self.file_io
            .write_atomic_if_not_exists(&self.schema_path(schema.id()), content.into())
            .await
    }

    /// Apply changes to the latest persisted schema, retrying concurrent publications.
    pub async fn commit_changes(&self, changes: Vec<SchemaChange>) -> Result<Arc<TableSchema>> {
        // Match FileSystemSchemaManager.commitChanges. A concurrent change
        // wins the version, so re-apply against its result before publishing.
        loop {
            let current = self.latest().await?.ok_or_else(|| Error::TableNotExist {
                full_name: crate::catalog::Identifier::from_path(&self.table_path).full_name(),
            })?;
            // SchemaManagerUtils compares every SET with the pre-alter schema,
            // even after a SET or RESET of the same key in this batch.
            let mut has_option_changes = false;
            let mut batch = Vec::with_capacity(changes.len());
            for change in &changes {
                if let Some((key, value)) = option_change(change) {
                    if value.is_some_and(|v| unchanged_option(&current, key, v)) {
                        continue;
                    }
                    has_option_changes = true;
                }
                batch.push(change.clone());
            }
            if batch.is_empty() {
                return Ok(current);
            }
            if has_option_changes {
                let snapshots =
                    super::SnapshotManager::new(self.file_io.clone(), self.table_path.clone());
                let has_snapshots = snapshots.get_latest_snapshot().await?.is_some();
                for (key, value) in batch.iter().filter_map(option_change) {
                    check_alter_option(current.options(), key, value, has_snapshots)?;
                }
            }
            let next = current.apply_changes(batch)?;
            if current.highest_field_id() == next.highest_field_id()
                && current.to_schema() == next.to_schema()
            {
                return Ok(current);
            }
            if self.publish_schema(&next).await? {
                return Ok(Arc::new(next));
            }
        }
    }

    /// Path to the schema directory (e.g. `{table_path}/schema`).
    pub(crate) fn schema_directory(&self) -> String {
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

    /// Java FileSystemSchemaManager uses the file modification time, not the
    /// timestamp in the schema JSON. Branches may start above schema zero.
    pub async fn earliest_creation_time(&self) -> crate::Result<i64> {
        let mut path = self.schema_path(0);
        if !self.file_io.exists_file(&path).await? {
            let ids = self.list_all_ids().await?;
            let id = ids.first().ok_or_else(|| crate::Error::DataInvalid {
                message: format!("No schema found for table '{}'", self.table_path),
                source: None,
            })?;
            path = self.schema_path(*id);
        }
        let status = self.file_io.new_input(&path)?.metadata().await?;
        status
            .last_modified
            .map(|time| time.timestamp_millis())
            .ok_or_else(|| crate::Error::DataInvalid {
                message: format!("Missing modification time for '{path}'"),
                source: None,
            })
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
        self.list_all_with_limit(usize::MAX).await
    }

    /// Read at most the first `limit` persisted schemas in version order.
    pub async fn list_all_with_limit(&self, limit: usize) -> crate::Result<Vec<Arc<TableSchema>>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut ids = self.list_all_ids().await?;
        ids.truncate(limit);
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

    /// Look up an optional version without an extra existence check on cache hits.
    /// Invalid schemas and storage errors other than a missing file still fail.
    pub async fn schema_if_exists(
        &self,
        schema_id: i64,
    ) -> crate::Result<Option<Arc<TableSchema>>> {
        match self.schema(schema_id).await {
            Ok(schema) => Ok(Some(schema)),
            Err(crate::Error::IoUnexpected { ref source, .. })
                if source.kind() == opendal::ErrorKind::NotFound =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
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
        if let Some(schema) = self.cache.lock().unwrap().get(&schema_id) {
            return Ok(schema.clone());
        }

        // Only one caller per schema ID reads the file at a time. Other IDs use
        // their own lock and do not wait for this read.
        let ticket = self.load_ticket(schema_id);
        let _guard = ticket.lock().lock_owned().await;

        // A concurrent caller may have populated the cache while we waited.
        if let Some(schema) = self.cache.lock().unwrap().get(&schema_id) {
            return Ok(schema.clone());
        }

        let loaded = self.read_schema(schema_id).await;
        let mut cache = self.cache.lock().unwrap();
        // A catalog may have resolved this schema while the read was in flight.
        if let Some(schema) = cache.get(&schema_id) {
            return Ok(schema.clone());
        }
        let schema = Arc::new(loaded?);
        cache.insert(schema_id, schema.clone());
        Ok(schema)
    }

    async fn read_schema(&self, schema_id: i64) -> crate::Result<TableSchema> {
        // Called with the per-ID load lock held, but no cache lock.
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
        Ok(schema)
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
    use tokio::sync::Semaphore;

    #[derive(Debug)]
    struct CountingProvider {
        operator: Operator,
        loads: AtomicUsize,
        entered: Semaphore,
        gate: Semaphore,
    }

    #[async_trait::async_trait]
    impl FileIOProvider for CountingProvider {
        async fn create(&self, path: &str) -> crate::Result<(Operator, String)> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            self.entered.add_permits(1);
            self.gate.acquire().await.unwrap().forget();
            Ok((
                self.operator.clone(),
                path.strip_prefix("memory:/").unwrap().to_string(),
            ))
        }
    }

    fn counting_schema_manager() -> (SchemaManager, Arc<CountingProvider>) {
        let provider = Arc::new(CountingProvider {
            operator: Operator::new(opendal::services::Memory::default()).unwrap(),
            loads: AtomicUsize::new(0),
            entered: Semaphore::new(0),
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

    fn schema_for(id: i64) -> TableSchema {
        TableSchema::new(id, &Schema::builder().build().unwrap())
    }

    #[test]
    fn concurrent_ticket_drops_remove_idle_locks() {
        let manager = SchemaManager::new(memory_file_io(), "memory:/ticket_drops".into());
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                let manager = manager.clone();
                let barrier = &barrier;
                scope.spawn(move || {
                    for id in 0..50_000 {
                        let ticket = manager.load_ticket(id);
                        barrier.wait();
                        drop(ticket);
                        barrier.wait();
                    }
                });
            }
        });
        assert!(manager.loading.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cold_string_history_bounds_reads_and_caches_by_schema_and_field() {
        use crate::spec::{DataType, VarCharType};
        use crate::table::global_index_search_filter::historical_ltz_keys;
        use crate::table::Table;

        let (manager, provider) = counting_schema_manager();
        let schema = Schema::builder()
            .column("body", DataType::VarChar(VarCharType::string_type()))
            .build()
            .unwrap();
        let table = |version| {
            Table::new(
                manager.file_io.clone(),
                crate::catalog::Identifier::new("db", "history"),
                manager.table_path.clone(),
                TableSchema::new(version, &schema),
                None,
            )
        };
        let mut current = table(32);
        current.schema_manager = manager.clone();
        let id = current.schema().fields()[0].id();
        for version in 0..32 {
            provider
                .operator
                .write(
                    &format!("table/schema/schema-{version}"),
                    serde_json::to_vec(&TableSchema::new(version, &schema)).unwrap(),
                )
                .await
                .unwrap();
        }

        // The provider blocks every read until released. A serial walk
        // starts only one read, and an unbounded one starts all 32.
        let mut cold = Box::pin(historical_ltz_keys(&current, [id].into()));
        assert!(futures::poll!(&mut cold).is_pending());
        assert_eq!(provider.loads.load(Ordering::SeqCst), 8);
        provider.gate.add_permits(32);
        assert!(cold.await.is_empty());
        assert_eq!(provider.loads.load(Ordering::SeqCst), 32);

        // Evict the raw schemas so a second traversal would block.
        manager.cache.lock().unwrap().clear();
        let clone = current.clone();
        let mut warm = Box::pin(historical_ltz_keys(&clone, [id].into()));
        assert!(matches!(futures::poll!(&mut warm), std::task::Poll::Ready(ids) if ids.is_empty()));
        assert_eq!(provider.loads.load(Ordering::SeqCst), 32);
        assert_eq!(manager.cached_ltz_history(32, id), Some(false));
        assert_eq!(manager.cached_ltz_history(32, id + 1), None);

        // A newer view must check its own history. Missing version 32
        // keeps the candidate but must not poison the next lookup.
        let mut newer = table(33);
        newer.schema_manager = manager.clone();
        provider.gate.add_permits(33);
        assert!(historical_ltz_keys(&newer, [id].into()).await.contains(&id));
        assert_eq!(manager.cached_ltz_history(33, id), None);
        let former = Schema::builder()
            .column("body", DataType::LocalZonedTimestamp(Default::default()))
            .build()
            .unwrap();
        manager.cache_resolved_schema(TableSchema::new(32, &former));
        assert!(historical_ltz_keys(&newer, [id].into()).await.contains(&id));
        assert_eq!(manager.cached_ltz_history(33, id), Some(true));
    }

    #[tokio::test]
    async fn concurrent_misses_load_once_per_id_across_clones() {
        let (manager, provider) = counting_schema_manager();
        for id in [0, 1] {
            provider
                .operator
                .write(
                    &format!("table/schema/schema-{id}"),
                    serde_json::to_vec(&schema_for(id)).unwrap(),
                )
                .await
                .unwrap();
        }
        let mut reads: Vec<_> = (0..32)
            .map(|index| {
                let manager = manager.clone();
                Box::pin(async move { manager.schema(index % 2).await })
            })
            .collect();
        for read in &mut reads {
            assert!(futures::poll!(read).is_pending());
        }
        // One read per ID; both IDs reach the backend while gated, so neither
        // waits for the other.
        assert_eq!(provider.loads.load(Ordering::SeqCst), 2);

        provider.gate.add_permits(32);
        for (index, read) in reads.into_iter().enumerate() {
            let schema = read.await.unwrap();
            let cached = manager.schema(index as i64 % 2).await.unwrap();
            assert!(Arc::ptr_eq(&schema, &cached));
        }
        assert_eq!(provider.loads.load(Ordering::SeqCst), 2);
        assert!(manager.loading.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn catalog_resolved_schema_wins_over_an_in_flight_read() {
        let (manager, provider) = counting_schema_manager();
        let mut loading = Box::pin(manager.schema(0));
        let mut waiter = Box::pin(manager.schema(0));
        assert!(futures::poll!(&mut loading).is_pending());
        assert!(futures::poll!(&mut waiter).is_pending());
        assert_eq!(provider.loads.load(Ordering::SeqCst), 1);

        manager.cache_resolved_schema(schema_for(0));
        let resolved = manager.cached_schema(0).unwrap();
        provider.gate.add_permits(1);
        assert!(Arc::ptr_eq(&resolved, &loading.await.unwrap()));
        assert!(Arc::ptr_eq(&resolved, &waiter.await.unwrap()));
        assert!(Arc::ptr_eq(&resolved, &manager.schema(0).await.unwrap()));
        assert_eq!(provider.loads.load(Ordering::SeqCst), 1);
        assert!(manager.loading.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn failed_schema_load_is_retried() {
        let (manager, provider) = counting_schema_manager();
        provider.gate.add_permits(1);
        assert!(manager.schema(0).await.is_err());
        assert!(manager.cached_schema(0).is_none());
        assert!(manager.loading.lock().unwrap().is_empty());

        provider
            .operator
            .write(
                "table/schema/schema-0",
                serde_json::to_vec(&schema_for(0)).unwrap(),
            )
            .await
            .unwrap();
        provider.gate.add_permits(1);
        assert_eq!(manager.schema(0).await.unwrap().id(), 0);
        assert_eq!(provider.loads.load(Ordering::SeqCst), 2);
        assert!(manager.loading.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancelled_schema_load_is_retryable_and_not_inherited() {
        let (manager, provider) = counting_schema_manager();
        provider
            .operator
            .write(
                "table/schema/schema-0",
                serde_json::to_vec(&schema_for(0)).unwrap(),
            )
            .await
            .unwrap();

        let loading = manager.clone();
        let task = tokio::spawn(async move { loading.schema(0).await });
        provider.entered.acquire().await.unwrap().forget();
        assert!(manager.loading.lock().unwrap().contains_key(&0));
        let view = SchemaManager::new(manager.file_io.clone(), manager.table_path.clone());
        view.inherit_cached_schemas(&manager).unwrap();
        assert!(view.cached_schema(0).is_none());

        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(manager.cached_schema(0).is_none());
        assert!(manager.loading.lock().unwrap().is_empty());

        provider.gate.add_permits(1);
        let schema = tokio::time::timeout(std::time::Duration::from_secs(5), manager.schema(0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(provider.loads.load(Ordering::SeqCst), 2);
        assert!(manager.loading.lock().unwrap().is_empty());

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
    async fn latest_rejects_a_schema_with_a_mismatched_id() {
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
