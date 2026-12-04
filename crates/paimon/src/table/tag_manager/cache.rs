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

//! Bounded cache for snapshots loaded from tag files.

use crate::catalog::Identifier;
use crate::common::Options;
use crate::spec::Snapshot;
use crate::{Error, Result};
use lru::LruCache;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::OnceCell;

type TagLoad = Arc<OnceCell<(Instant, Option<Snapshot>)>>;

struct TagEntry {
    value: TagLoad,
    last_access: Instant,
}

pub(crate) struct InvalidateOnDrop<'a>(&'a TagCache);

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

    pub(crate) fn invalidate_on_drop(&self) -> InvalidateOnDrop<'_> {
        self.invalidate_all();
        InvalidateOnDrop(self)
    }

    pub(super) async fn get<F, Fut>(
        &self,
        identifier: &Identifier,
        table_uuid: &str,
        tag_name: &str,
        load: F,
    ) -> Result<Option<Snapshot>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<Snapshot>>>,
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
                let value = load().await?;
                Ok::<_, Error>((Instant::now(), value))
            })
            .await?;
        if value.is_none() {
            let mut entries = self.entries.lock().unwrap();
            // An invalidated load must not remove its replacement.
            if entries
                .peek(&key)
                .is_some_and(|current| Arc::ptr_eq(&current.value, &entry))
            {
                entries.pop(&key);
            }
        }
        Ok(value.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::CommitKind;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn snapshot(id: i64) -> Snapshot {
        Snapshot::builder()
            .version(3)
            .id(id)
            .schema_id(0)
            .base_manifest_list("base".into())
            .delta_manifest_list("delta".into())
            .commit_user("test".into())
            .commit_identifier(0)
            .commit_kind(CommitKind::APPEND)
            .time_millis(0)
            .build()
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
                Ok(Some(snapshot(1)))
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
                        Ok(Some(snapshot(1)))
                    })
                    .await
                    .unwrap()
            })
        };
        started.notified().await;
        cache.invalidate_all();
        assert_eq!(
            cache
                .get(&id, "uuid", "tag", || async { Ok(Some(snapshot(2))) })
                .await
                .unwrap()
                .unwrap()
                .id(),
            2
        );
        finish.notify_one();
        assert_eq!(task.await.unwrap().unwrap().id(), 1);
        assert_eq!(
            cache
                .get(&id, "uuid", "tag", || async { panic!("cached") })
                .await
                .unwrap()
                .unwrap()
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
                        Ok(None)
                    })
                    .await
            })
        };
        started.notified().await;
        cache.invalidate_all();
        cache
            .get(&id, "uuid", "tag", || async { Ok(Some(snapshot(2))) })
            .await
            .unwrap();
        finish.notify_one();
        assert!(task.await.unwrap().unwrap().is_none());
        assert_eq!(
            cache
                .get(&id, "uuid", "tag", || async { panic!("cached") })
                .await
                .unwrap()
                .unwrap()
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
                        std::future::pending::<Result<Option<Snapshot>>>().await
                    })
                    .await
            })
        };
        started.notified().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            cache
                .get(&id, "uuid", "tag", || async { Ok(Some(snapshot(2))) })
                .await
                .unwrap()
                .unwrap()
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
                .get(&id, "uuid", tag, || async { Ok(Some(snapshot(i as i64))) })
                .await
                .unwrap();
            assert_eq!(value.as_ref().unwrap().id(), i as i64);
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
                .set((now - Duration::from_secs(written_age), Some(snapshot(1))))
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
                .get(&id, "uuid", "tag", || async { Ok(Some(snapshot(2))) })
                .await
                .unwrap();
            assert_eq!(value.unwrap().id(), expected);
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
