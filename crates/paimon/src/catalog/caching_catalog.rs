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

//! Catalog wrapper sharing bounded tag metadata with native table reads.

use super::*;
use crate::api::RestError;
use crate::common::Options;
use lru::LruCache;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::OnceCell;

type TagLoad = Arc<OnceCell<(Instant, CachedTag)>>;

enum CachedTag {
    Found(Box<GetTagResponse>),
    Missing {
        name: Option<String>,
        message: String,
    },
}

struct TagEntry {
    value: TagLoad,
    last_access: Instant,
}

/// A catalog wrapper sharing cached tag lookups across native table reads.
/// Direct catalog lookups are delegated without caching.
///
/// Enabled by default, matching Java CatalogOptions (`cache-enabled`).
/// Entries expire after access or write, so hot tags cannot hide external
/// changes indefinitely. Catalog
/// mutations and explicit invalidation discard in-flight entries as well.
/// Query authorization is never cached. Instances do not share credentials or
/// entries with other catalogs.
pub struct CachingCatalog {
    wrapped: Arc<dyn Catalog>,
    tags: Arc<TagCache>,
}

impl CachingCatalog {
    /// Wrap a catalog when enabled, otherwise return it unchanged.
    pub fn wrap(wrapped: Arc<dyn Catalog>, options: &Options) -> Result<Arc<dyn Catalog>> {
        Ok(match TagCache::from_options(options)? {
            Some(tags) => Arc::new(Self { wrapped, tags }),
            None => wrapped,
        })
    }

    /// Discard cached tags, including entries being loaded concurrently.
    pub fn invalidate_all(&self) {
        self.tags.invalidate_all();
    }
}

pub(crate) struct InvalidateOnDrop<'a>(pub(crate) &'a TagCache);

impl Drop for InvalidateOnDrop<'_> {
    fn drop(&mut self) {
        self.0.invalidate_all();
    }
}

pub(crate) struct TagCache {
    expire_after_write: Duration,
    expire_after_access: Duration,
    entries: Mutex<LruCache<(Identifier, String, String), TagEntry>>,
}

impl TagCache {
    pub(crate) fn from_options(options: &Options) -> Result<Option<Arc<Self>>> {
        let invalid = |key: &str| Error::ConfigInvalid {
            message: format!("Invalid catalog option '{key}'"),
        };
        let enabled = options
            .get("cache-enabled")
            .map(|v| v.to_ascii_lowercase().parse::<bool>())
            .transpose()
            .map_err(|_| invalid("cache-enabled"))?
            .unwrap_or(true);
        if !enabled {
            return Ok(None);
        }
        let duration = |key: &str, fallback: Option<&str>, default: &str| {
            let value = options
                .get(key)
                .or_else(|| fallback.and_then(|k| options.get(k)));
            let millis =
                crate::spec::parse_duration_millis(value.map(String::as_str).unwrap_or(default))
                    .filter(|millis| *millis > 0)
                    .ok_or_else(|| invalid(key))?;
            Ok::<_, Error>(Duration::from_millis(millis))
        };
        let expire_after_write = duration("cache.expire-after-write", None, "30 min")?;
        let expire_after_access = duration(
            "cache.expire-after-access",
            Some("cache.expiration-interval"),
            "10 min",
        )?;
        let capacity = options
            .get("cache.tag.max-num")
            .map(|v| v.parse::<usize>())
            .transpose()
            .map_err(|_| invalid("cache.tag.max-num"))?
            .unwrap_or(1024);
        let Some(capacity) = NonZeroUsize::new(capacity) else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            expire_after_write,
            expire_after_access,
            entries: Mutex::new(LruCache::new(capacity)),
        })))
    }

    pub(crate) fn invalidate_all(&self) {
        self.entries.lock().unwrap().clear();
    }

    pub(crate) async fn get<F, Fut>(
        &self,
        identifier: &Identifier,
        table_uuid: &str,
        tag_name: &str,
        load: F,
    ) -> Result<GetTagResponse>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<GetTagResponse>>,
    {
        let key = (
            identifier.clone(),
            table_uuid.to_owned(),
            tag_name.to_owned(),
        );
        let entry = {
            let mut entries = self.entries.lock().unwrap();
            if let Some(entry) = entries.get(&key) {
                if entry.value.get().is_some_and(|(written, _)| {
                    written.elapsed() >= self.expire_after_write
                        || entry.last_access.max(*written).elapsed() >= self.expire_after_access
                }) {
                    entries.pop(&key);
                }
            }
            let entry = entries.get_or_insert_mut(key.clone(), || TagEntry {
                value: Arc::new(OnceCell::new()),
                last_access: Instant::now(),
            });
            entry.last_access = Instant::now();
            entry.value.clone()
        };
        // Current waiters share missing results; later callers must retry.
        let (_, value) = entry
            .get_or_try_init(|| async {
                let value = match load().await {
                    Ok(value) => CachedTag::Found(Box::new(value)),
                    Err(Error::RestApi {
                        source:
                            RestError::NoSuchResource {
                                resource_type,
                                resource_name,
                                message,
                            },
                    }) if resource_type.as_deref() == Some("TAG") => CachedTag::Missing {
                        name: resource_name,
                        message,
                    },
                    Err(error) => return Err(error),
                };
                Ok::<_, Error>((Instant::now(), value))
            })
            .await?;
        match value {
            CachedTag::Found(value) => Ok((**value).clone()),
            CachedTag::Missing { name, message } => {
                let mut entries = self.entries.lock().unwrap();
                // An invalidated load must not remove its replacement.
                if entries
                    .peek(&key)
                    .is_some_and(|current| Arc::ptr_eq(&current.value, &entry))
                {
                    entries.pop(&key);
                }
                Err(Error::RestApi {
                    source: RestError::NoSuchResource {
                        resource_type: Some("TAG".into()),
                        resource_name: name.clone(),
                        message: message.clone(),
                    },
                })
            }
        }
    }
}

#[async_trait]
impl Catalog for CachingCatalog {
    fn invalidate_table(&self, identifier: &Identifier) {
        self.invalidate_all();
        self.wrapped.invalidate_table(identifier);
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        self.wrapped.as_any()
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        self.wrapped.list_databases().await
    }

    async fn create_database(
        &self,
        name: &str,
        ignore_if_exists: bool,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .create_database(name, ignore_if_exists, properties)
            .await
    }

    async fn get_database(&self, name: &str) -> Result<Database> {
        self.wrapped.get_database(name).await
    }

    async fn drop_database(
        &self,
        name: &str,
        ignore_if_not_exists: bool,
        cascade: bool,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .drop_database(name, ignore_if_not_exists, cascade)
            .await
    }

    async fn get_table(&self, identifier: &Identifier) -> Result<Table> {
        Ok(self
            .wrapped
            .get_table(identifier)
            .await?
            .with_tag_cache(Some(self.tags.clone())))
    }

    async fn load_table(&self, identifier: &Identifier) -> Result<LoadedTable> {
        let loaded = self.wrapped.load_table(identifier).await?;
        Ok(match loaded {
            LoadedTable::Paimon(table) => {
                LoadedTable::Paimon(Box::new((*table).with_tag_cache(Some(self.tags.clone()))))
            }
            other => other,
        })
    }

    async fn list_tables(&self, database_name: &str) -> Result<Vec<String>> {
        self.wrapped.list_tables(database_name).await
    }

    async fn create_table(
        &self,
        identifier: &Identifier,
        creation: Schema,
        ignore_if_exists: bool,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .create_table(identifier, creation, ignore_if_exists)
            .await
    }

    async fn drop_table(&self, identifier: &Identifier, ignore_if_not_exists: bool) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .drop_table(identifier, ignore_if_not_exists)
            .await
    }

    async fn rename_table(
        &self,
        from: &Identifier,
        to: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .rename_table(from, to, ignore_if_not_exists)
            .await
    }

    async fn alter_table(
        &self,
        identifier: &Identifier,
        changes: Vec<SchemaChange>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .alter_table(identifier, changes, ignore_if_not_exists)
            .await
    }

    async fn create_tag(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .create_tag(identifier, tag_name, snapshot_id, ignore_if_exists)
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
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .create_tag_with_retention(
                identifier,
                tag_name,
                snapshot_id,
                time_retained,
                ignore_if_exists,
            )
            .await
    }

    async fn get_tag(&self, identifier: &Identifier, tag_name: &str) -> Result<GetTagResponse> {
        // A direct catalog lookup has no bound table identity. Preserve the
        // delegate's lightweight path and typed errors; only table-bound native
        // reads use the UUID-scoped cache.
        self.wrapped.get_tag(identifier, tag_name).await
    }

    async fn delete_tag(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .delete_tag(identifier, tag_name, ignore_if_not_exists)
            .await
    }

    async fn load_snapshot(
        &self,
        identifier: &Identifier,
    ) -> Result<Option<crate::api::TableSnapshot>> {
        self.wrapped.load_snapshot(identifier).await
    }

    async fn rollback_to(
        &self,
        identifier: &Identifier,
        instant: &crate::table::Instant,
        from_snapshot: Option<i64>,
        table_uuid: Option<&str>,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .rollback_to(identifier, instant, from_snapshot, table_uuid)
            .await
    }

    async fn list_tags_paged(
        &self,
        identifier: &Identifier,
        max_results: Option<i32>,
        page_token: Option<&str>,
        tag_name_prefix: Option<&str>,
    ) -> Result<PagedList<String>> {
        self.wrapped
            .list_tags_paged(identifier, max_results, page_token, tag_name_prefix)
            .await
    }

    async fn create_branch(
        &self,
        identifier: &Identifier,
        branch_name: &str,
        from_tag: Option<&str>,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .create_branch(identifier, branch_name, from_tag)
            .await
    }

    async fn drop_branch(&self, identifier: &Identifier, branch_name: &str) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped.drop_branch(identifier, branch_name).await
    }

    async fn fast_forward(&self, identifier: &Identifier, branch_name: &str) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped.fast_forward(identifier, branch_name).await
    }

    async fn list_branches(&self, identifier: &Identifier) -> Result<Vec<String>> {
        self.wrapped.list_branches(identifier).await
    }

    async fn create_view(
        &self,
        identifier: &Identifier,
        schema: ViewSchema,
        ignore_if_exists: bool,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .create_view(identifier, schema, ignore_if_exists)
            .await
    }

    async fn drop_view(&self, identifier: &Identifier, ignore_if_not_exists: bool) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .drop_view(identifier, ignore_if_not_exists)
            .await
    }

    async fn list_views(&self, database_name: &str) -> Result<Vec<String>> {
        self.wrapped.list_views(database_name).await
    }

    async fn get_view(&self, identifier: &Identifier) -> Result<View> {
        self.wrapped.get_view(identifier).await
    }

    async fn create_function(&self, function: &Function, ignore_if_exists: bool) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .create_function(function, ignore_if_exists)
            .await
    }

    async fn drop_function(
        &self,
        identifier: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .drop_function(identifier, ignore_if_not_exists)
            .await
    }

    async fn list_functions(&self, database_name: &str) -> Result<Vec<String>> {
        self.wrapped.list_functions(database_name).await
    }

    async fn get_function(&self, identifier: &Identifier) -> Result<Function> {
        self.wrapped.get_function(identifier).await
    }

    async fn create_partitions(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .create_partitions(identifier, partition_specs, ignore_if_exists)
            .await
    }

    async fn create_partitions_with_statistics(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
        ignore_if_exists: bool,
        statistics: Option<Vec<crate::spec::PartitionStatistics>>,
        replace_statistics: bool,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .create_partitions_with_statistics(
                identifier,
                partition_specs,
                ignore_if_exists,
                statistics,
                replace_statistics,
            )
            .await
    }

    async fn drop_partitions(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
    ) -> Result<()> {
        self.invalidate_all();
        let _invalidate = InvalidateOnDrop(&self.tags);
        self.wrapped
            .drop_partitions(identifier, partition_specs)
            .await
    }

    async fn list_partitions_by_names(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
    ) -> Result<Vec<Partition>> {
        self.wrapped
            .list_partitions_by_names(identifier, partition_specs)
            .await
    }

    async fn list_partitions(&self, identifier: &Identifier) -> Result<Vec<Partition>> {
        self.wrapped.list_partitions(identifier).await
    }

    async fn list_partitions_paged(
        &self,
        identifier: &Identifier,
        max_results: Option<u32>,
        page_token: Option<&str>,
    ) -> Result<PagedList<Partition>> {
        self.wrapped
            .list_partitions_paged(identifier, max_results, page_token)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{CommitKind, Snapshot};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn response(id: i64) -> GetTagResponse {
        GetTagResponse {
            tag_name: "tag".into(),
            snapshot: Snapshot::builder()
                .version(3)
                .id(id)
                .schema_id(0)
                .base_manifest_list("base".into())
                .delta_manifest_list("delta".into())
                .commit_user("test".into())
                .commit_identifier(0)
                .commit_kind(CommitKind::APPEND)
                .time_millis(0)
                .build(),
            tag_create_time: None,
            tag_time_retained: None,
        }
    }

    fn cache() -> Arc<TagCache> {
        TagCache::from_options(&Options::from_map(HashMap::from([(
            "cache-enabled".into(),
            "true".into(),
        )])))
        .unwrap()
        .unwrap()
    }

    #[tokio::test]
    async fn coalesces_concurrent_loads() {
        let cache = cache();
        let loads = AtomicUsize::new(0);
        let id = Identifier::new("db", "table");
        let reads = (0..16).map(|_| {
            cache.get(&id, "uuid", "tag", || async {
                loads.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
                Ok(response(1))
            })
        });
        let result = futures::future::try_join_all(reads).await.unwrap();
        assert_eq!(result.len(), 16);
        assert_eq!(loads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn invalidated_in_flight_load_cannot_repopulate_cache() {
        let cache = cache();
        let id = Identifier::new("db", "table");
        let started = Arc::new(tokio::sync::Notify::new());
        let finish = Arc::new(tokio::sync::Notify::new());
        let task = {
            let (cache, id, started, finish) =
                (cache.clone(), id.clone(), started.clone(), finish.clone());
            tokio::spawn(async move {
                cache
                    .get(&id, "uuid", "tag", || async {
                        started.notify_one();
                        finish.notified().await;
                        Ok(response(1))
                    })
                    .await
                    .unwrap()
            })
        };
        started.notified().await;
        cache.invalidate_all();
        assert_eq!(
            cache
                .get(&id, "uuid", "tag", || async { Ok(response(2)) })
                .await
                .unwrap()
                .snapshot
                .id(),
            2
        );
        finish.notify_one();
        assert_eq!(task.await.unwrap().snapshot.id(), 1);
        assert_eq!(
            cache
                .get(&id, "uuid", "tag", || async { panic!("cached") })
                .await
                .unwrap()
                .snapshot
                .id(),
            2
        );
    }

    #[tokio::test]
    async fn invalidated_missing_load_preserves_replacement() {
        let cache = cache();
        let id = Identifier::new("db", "table");
        let started = Arc::new(tokio::sync::Notify::new());
        let finish = Arc::new(tokio::sync::Notify::new());
        let task = {
            let (cache, id, started, finish) =
                (cache.clone(), id.clone(), started.clone(), finish.clone());
            tokio::spawn(async move {
                cache
                    .get(&id, "uuid", "tag", || async {
                        started.notify_one();
                        finish.notified().await;
                        Err(Error::RestApi {
                            source: RestError::NoSuchResource {
                                resource_type: Some("TAG".into()),
                                resource_name: Some("tag".into()),
                                message: "missing tag".into(),
                            },
                        })
                    })
                    .await
            })
        };
        started.notified().await;
        cache.invalidate_all();
        cache
            .get(&id, "uuid", "tag", || async { Ok(response(2)) })
            .await
            .unwrap();
        finish.notify_one();
        assert!(matches!(task.await.unwrap(), Err(Error::RestApi {
            source: RestError::NoSuchResource { resource_name: Some(name), message, .. }
        }) if name == "tag" && message == "missing tag"));
        assert_eq!(
            cache
                .get(&id, "uuid", "tag", || async { panic!("cached") })
                .await
                .unwrap()
                .snapshot
                .id(),
            2
        );
    }

    #[tokio::test]
    async fn cancelled_load_can_be_retried() {
        let cache = cache();
        let id = Identifier::new("db", "table");
        let started = Arc::new(tokio::sync::Notify::new());
        let task = {
            let (cache, id, started) = (cache.clone(), id.clone(), started.clone());
            tokio::spawn(async move {
                cache
                    .get(&id, "uuid", "tag", || async {
                        started.notify_one();
                        std::future::pending::<Result<GetTagResponse>>().await
                    })
                    .await
            })
        };
        started.notified().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            cache
                .get(&id, "uuid", "tag", || async { Ok(response(2)) })
                .await
                .unwrap()
                .snapshot
                .id(),
            2
        );
    }

    #[test]
    fn cache_enabled_matches_java_case_insensitive_booleans() {
        for value in [
            "true", "TRUE", "True", "tRuE", "false", "FALSE", "False", "fAlSe",
        ] {
            let options =
                Options::from_map(HashMap::from([("cache-enabled".into(), value.into())]));
            assert_eq!(
                TagCache::from_options(&options).unwrap().is_some(),
                value.eq_ignore_ascii_case("true")
            );
        }
        for value in ["1", "yes", " true", "false ", ""] {
            let options =
                Options::from_map(HashMap::from([("cache-enabled".into(), value.into())]));
            assert!(TagCache::from_options(&options).is_err());
        }
    }

    #[test]
    fn cache_is_enabled_by_default_and_configuration_is_validated() {
        assert!(TagCache::from_options(&Options::new()).unwrap().is_some());
        for (key, value) in [("cache-enabled", "false"), ("cache.tag.max-num", "0")] {
            let mut options =
                Options::from_map(HashMap::from([("cache-enabled".into(), "true".into())]));
            options.set(key, value);
            assert!(TagCache::from_options(&options).unwrap().is_none());
        }
        for (key, value) in [
            ("cache-enabled", "invalid"),
            ("cache.tag.max-num", "-1"),
            ("cache.expire-after-write", "forever"),
            ("cache.expire-after-write", "0 ms"),
            ("cache.expire-after-access", "0 ms"),
            ("cache.expire-after-access", "-1 min"),
        ] {
            let mut options =
                Options::from_map(HashMap::from([("cache-enabled".into(), "true".into())]));
            options.set(key, value);
            assert!(TagCache::from_options(&options).is_err());
        }
    }
    #[tokio::test]
    async fn database_branch_table_and_tag_are_separate_keys() {
        let cache = cache();
        for (i, (db, table, tag)) in [
            ("db", "table", "tag"),
            ("db2", "table", "tag"),
            ("db", "table2", "tag"),
            ("db", "table$branch_dev", "tag"),
            ("db", "table", "tag2"),
        ]
        .into_iter()
        .enumerate()
        {
            let id = Identifier::new(db, table);
            let value = cache
                .get(&id, "uuid", tag, || async { Ok(response(i as i64)) })
                .await
                .unwrap();
            assert_eq!(value.snapshot.id(), i as i64);
            assert_eq!(
                cache
                    .get(&id, "uuid", tag, || async { panic!("must reuse key") })
                    .await
                    .unwrap(),
                value
            );
        }
    }
    #[test]
    fn expiration_defaults_and_legacy_alias_match_java() {
        let cache = cache();
        assert_eq!(cache.expire_after_access, Duration::from_secs(600));
        assert_eq!(cache.expire_after_write, Duration::from_secs(1800));
        let mut options = Options::new();
        options.set("cache.expiration-interval", "2 min");
        assert_eq!(
            TagCache::from_options(&options)
                .unwrap()
                .unwrap()
                .expire_after_access,
            Duration::from_secs(120)
        );
        options.set("cache.expire-after-access", "3 min");
        assert_eq!(
            TagCache::from_options(&options)
                .unwrap()
                .unwrap()
                .expire_after_access,
            Duration::from_secs(180)
        );
    }

    #[tokio::test]
    async fn access_refreshes_idle_deadline_but_not_write_deadline() {
        let cache = cache();
        let id = Identifier::new("db", "table");
        let key = (id.clone(), "uuid".to_owned(), "tag".to_owned());
        let now = Instant::now();
        // Seed timestamps instead of sleeping: old but recently accessed, idle,
        // and frequently accessed past the maximum write age.
        for (written_age, access_age, expected) in [(1200, 60, 1), (1200, 660, 2), (1860, 0, 2)] {
            let cell = OnceCell::new();
            assert!(cell
                .set((
                    now - Duration::from_secs(written_age),
                    CachedTag::Found(Box::new(response(1))),
                ))
                .is_ok());
            cache.entries.lock().unwrap().put(
                key.clone(),
                TagEntry {
                    value: Arc::new(cell),
                    last_access: now - Duration::from_secs(access_age),
                },
            );
            let before = Instant::now();
            let value = cache
                .get(&id, "uuid", "tag", || async { Ok(response(2)) })
                .await
                .unwrap();
            assert_eq!(value.snapshot.id(), expected);
            let mut entries = cache.entries.lock().unwrap();
            let entry = entries.get(&key).unwrap();
            assert!(entry.last_access >= before);
            if expected == 1 {
                assert_eq!(
                    entry.value.get().unwrap().0,
                    now - Duration::from_secs(written_age)
                );
            }
        }
    }
}
