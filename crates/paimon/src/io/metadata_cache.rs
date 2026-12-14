// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use lru::LruCache;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::OnceCell;

#[derive(Clone, Eq, Hash, PartialEq)]
pub(crate) enum FormatKey {
    Parquet {
        file: Arc<str>,
        size: u64,
        column_index: u8,
        offset_index: u8,
    },
    Row {
        file: Arc<str>,
        size: u64,
    },
    Blob {
        file: Arc<str>,
        size: u64,
    },
}

// The result type is part of the key. Different decoders can safely address
// the same file and byte range in a heterogeneous pool.
type Key<K> = (TypeId, K);
type Value = Arc<dyn Any + Send + Sync>;
type Load = OnceCell<Value>;

type CachePools<T> = HashMap<(u32, usize), Weak<T>>;

/// Pool lifetimes follow their readers. The registry neither owns entries nor
/// participates in cache hits, loads, or eviction.
pub(super) struct SharedCacheRegistry<T>(Mutex<Option<CachePools<T>>>);

impl<T> SharedCacheRegistry<T> {
    pub(super) const fn new() -> Self {
        Self(Mutex::new(None))
    }

    #[cfg(test)]
    pub(super) fn lock_for_test(&self) -> impl Drop + '_ {
        self.0.lock().unwrap()
    }

    pub(super) fn acquire(&self, max_bytes: usize, create: impl FnOnce() -> T) -> Arc<T> {
        // A child must never block on a registry lock inherited across fork.
        let Ok(mut registry) = self.0.try_lock() else {
            return Arc::new(create());
        };
        let pools = registry.get_or_insert_with(HashMap::new);
        pools.retain(|_, pool| pool.strong_count() > 0);
        let key = (std::process::id(), max_bytes);
        if let Some(pool) = pools.get(&key).and_then(Weak::upgrade) {
            return pool;
        }
        let pool = Arc::new(create());
        pools.insert(key, Arc::downgrade(&pool));
        pool
    }
}

/// Only live keys (including pending loads) keep an identity alive. A separate
/// file-count LRU would orphan decoded entries that still fit the byte budget.
#[derive(Default)]
struct FileIds {
    by_path: HashMap<String, Vec<(String, Weak<str>)>>,
    next_sweep: usize,
}

impl FileIds {
    fn resolve(&mut self, path: &str, identity: String) -> Arc<str> {
        if let Some(ids) = self.by_path.get_mut(path) {
            ids.retain(|(_, id)| id.strong_count() != 0);
            if let Some(id) =
                ids.iter()
                    .find_map(|(key, id)| if *key == identity { id.upgrade() } else { None })
            {
                return id;
            }
        }
        // Amortize cleanup without scanning all file names on a cache hit.
        if self.by_path.len() >= self.next_sweep {
            self.by_path.retain(|_, ids| {
                ids.retain(|(_, id)| id.strong_count() != 0);
                !ids.is_empty()
            });
            self.next_sweep = self.by_path.len().saturating_mul(2).max(1024);
        }
        let id: Arc<str> = uuid::Uuid::new_v4().to_string().into();
        self.by_path
            .entry(path.to_owned())
            .or_default()
            .push((identity, Arc::downgrade(&id)));
        id
    }
}

struct Entry {
    load: Arc<Load>,
    weight: usize,
}

struct Pending {
    load: Arc<Load>,
    users: usize,
}

struct State<K> {
    entries: LruCache<Key<K>, Entry>,
    pending: HashMap<Key<K>, Pending>,
    weight: usize,
}

/// One byte-bounded LRU for all decoded types in a pool. Only completed
/// loads occupy capacity. No lock is held while reading or decoding a file.
pub(crate) struct FileMetadataCache<K> {
    max_bytes: usize,
    state: Mutex<State<K>>,
    shared: bool,
    file_ids: Mutex<FileIds>,
    local_caches: Mutex<Vec<Weak<super::cache::LocalCache>>>,
}

struct EntryGuard<'a, K: Eq + Hash> {
    cache: &'a FileMetadataCache<K>,
    key: Key<K>,
    load: Arc<Load>,
    finished: bool,
}

impl<K: Eq + Hash> Drop for EntryGuard<'_, K> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut state = self.cache.state.lock().unwrap();
        if let Some(pending) = state.pending.get_mut(&self.key) {
            if Arc::ptr_eq(&pending.load, &self.load) {
                pending.users -= 1;
                if pending.users == 0 {
                    state.pending.remove(&self.key);
                }
            }
        }
    }
}

fn typed<V: Send + Sync + 'static>(value: &Value) -> Arc<V> {
    Arc::clone(value)
        .downcast()
        .expect("cache key includes the value type")
}

impl<K: Clone + Eq + Hash> FileMetadataCache<K> {
    #[cfg(test)]
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self::with_sharing(max_bytes, false)
    }

    pub(super) fn with_sharing(max_bytes: usize, shared: bool) -> Self {
        Self {
            max_bytes,
            shared,
            file_ids: Mutex::default(),
            local_caches: Mutex::default(),
            state: Mutex::new(State {
                entries: LruCache::unbounded(),
                pending: HashMap::new(),
                weight: 0,
            }),
        }
    }

    pub(crate) fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    #[cfg(test)]
    pub(crate) fn is_shared(&self) -> bool {
        self.shared
    }

    /// A generation belongs to the pool, so a replacement by any participant
    /// also invalidates other catalogs' hits and loads still in flight.
    pub(super) fn file_id(&self, reader: &dyn super::FileRead, size: u64) -> Option<Arc<str>> {
        let key = reader.cache_key().filter(|key| !key.is_empty())?;
        let (prefix, path) = reader
            .file_format_metadata_cache()
            .and_then(|ctx| ctx.downcast_ref::<super::FileFormatMetadataCacheContext>())
            .map_or(("", key), |ctx| ctx.split_memory_key(key));
        let identity = format!("{size}:{prefix}");
        Some(self.file_ids.lock().unwrap().resolve(path, identity))
    }

    pub(super) fn invalidate_file(&self, path: &str) {
        self.file_ids.lock().unwrap().by_path.remove(path);
    }

    pub(super) fn invalidate_prefix(&self, prefix: &str) {
        self.file_ids
            .lock()
            .unwrap()
            .by_path
            .retain(|p, _| !p.starts_with(prefix));
    }

    // A peer with private disk blocks must not refill a new decoded generation
    // with old bytes. Only writers need to enumerate the participating caches.
    pub(super) fn register_local_cache(&self, cache: &Arc<super::cache::LocalCache>) {
        if self.shared {
            let mut caches = self.local_caches.lock().unwrap();
            caches.retain(|c| c.strong_count() != 0);
            if !caches.iter().any(|c| c.as_ptr() == Arc::as_ptr(cache)) {
                caches.push(Arc::downgrade(cache));
            }
        }
    }

    pub(super) fn collect_local_caches(&self, caches: &mut Vec<Arc<super::cache::LocalCache>>) {
        if self.shared {
            for cache in self
                .local_caches
                .lock()
                .unwrap()
                .iter()
                .filter_map(Weak::upgrade)
            {
                if !caches.iter().any(|c| Arc::ptr_eq(c, &cache)) {
                    caches.push(cache);
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.state.lock().unwrap().weight
    }

    pub(crate) fn entry_weight(key_heap_bytes: usize, value_weight: usize) -> usize {
        std::mem::size_of::<Key<K>>()
            .saturating_add(std::mem::size_of::<Entry>())
            .saturating_add(std::mem::size_of::<Load>())
            .saturating_add(key_heap_bytes)
            .saturating_add(value_weight)
    }

    fn admit(&self, state: &mut State<K>, key: Key<K>, load: Arc<Load>, weight: usize) {
        if weight > self.max_bytes {
            return;
        }
        if let Some(old) = state.entries.pop(&key) {
            state.weight -= old.weight;
        }
        while state.weight > self.max_bytes - weight {
            let Some((_, old)) = state.entries.pop_lru() else {
                break;
            };
            state.weight -= old.weight;
        }
        state.weight += weight;
        state.entries.put(key, Entry { load, weight });
    }

    pub(crate) fn get<V: Send + Sync + 'static>(&self, key: K) -> Option<Arc<V>> {
        let mut state = self.state.lock().unwrap();
        let entry = state.entries.get(&(TypeId::of::<V>(), key))?;
        entry.load.get().map(typed)
    }

    #[cfg(test)]
    pub(crate) fn contains<V: Send + Sync + 'static>(&self, key: K) -> bool {
        self.state
            .lock()
            .unwrap()
            .entries
            .contains(&(TypeId::of::<V>(), key))
    }

    pub(crate) async fn get_or_try_insert_with<V, E, Fut>(
        &self,
        key: Option<K>,
        key_heap_bytes: usize,
        load: impl FnOnce() -> Fut,
        value_weight: impl FnOnce(&V) -> usize,
    ) -> Result<Arc<V>, E>
    where
        V: Send + Sync + 'static,
        Fut: Future<Output = Result<Arc<V>, E>>,
    {
        self.get_or_try_insert_with_admission(key, key_heap_bytes, load, |value| {
            Some(value_weight(value))
        })
        .await
    }

    pub(crate) async fn get_or_try_insert_with_admission<V, E, Fut>(
        &self,
        key: Option<K>,
        key_heap_bytes: usize,
        load: impl FnOnce() -> Fut,
        admitted_weight: impl FnOnce(&V) -> Option<usize>,
    ) -> Result<Arc<V>, E>
    where
        V: Send + Sync + 'static,
        Fut: Future<Output = Result<Arc<V>, E>>,
    {
        let Some(key) = key else {
            return load().await;
        };
        let base_weight = Self::entry_weight(key_heap_bytes, 0);
        if base_weight > self.max_bytes {
            return load().await;
        }
        let key = (TypeId::of::<V>(), key);
        let mut guard = {
            let mut state = self.state.lock().unwrap();
            if let Some(hit) = state.entries.get(&key) {
                return Ok(typed(
                    hit.load.get().expect("only completed loads are admitted"),
                ));
            }
            let pending = state.pending.entry(key.clone()).or_insert_with(|| Pending {
                load: Arc::new(OnceCell::new()),
                users: 0,
            });
            pending.users += 1;
            EntryGuard {
                cache: self,
                key,
                load: Arc::clone(&pending.load),
                finished: false,
            }
        };
        // Only the initializer weighs the value and removes the pending entry,
        // even when the admission callback rejects the value.
        let mut admission = None;
        let value = guard
            .load
            .get_or_try_init(|| async {
                let value = load().await?;
                admission = Some(admitted_weight(&value));
                Ok::<_, E>(value as Value)
            })
            .await?;
        guard.finished = true;
        let value = typed(value);
        let Some(weight) = admission else {
            return Ok(value);
        };
        let mut state = self.state.lock().unwrap();
        if state
            .pending
            .get(&guard.key)
            .is_some_and(|p| Arc::ptr_eq(&p.load, &guard.load))
        {
            state.pending.remove(&guard.key);
            if let Some(bytes) = weight {
                self.admit(
                    &mut state,
                    guard.key.clone(),
                    Arc::clone(&guard.load),
                    base_weight.saturating_add(bytes),
                );
            }
        }
        Ok(value)
    }
}

impl FileMetadataCache<FormatKey> {
    pub(crate) fn format_file_key(&self, reader: &dyn super::FileRead) -> Option<Arc<str>> {
        if self.shared {
            // FormatKey carries the file size separately.
            self.file_id(reader, 0)
        } else {
            reader
                .cache_key()
                .filter(|key| !key.is_empty())
                .map(Arc::from)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::convert::Infallible;
    use std::future::pending;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn resident_file_keys_survive_large_sequential_scans() {
        #[derive(Debug)]
        struct File(String);
        #[async_trait::async_trait]
        impl crate::io::FileRead for File {
            async fn read(&self, _: std::ops::Range<u64>) -> crate::Result<bytes::Bytes> {
                unreachable!()
            }
            fn cache_key(&self) -> Option<&str> {
                Some(&self.0)
            }
        }
        let cache = FileMetadataCache::<FormatKey>::with_sharing(64 * 1024 * 1024, true);
        let count = 16385;
        for pass in 0..2 {
            let mut misses = 0;
            for i in 0..count {
                let f = File(format!("file:/table/data-{i}.blob"));
                let file = cache.format_file_key(&f).unwrap();
                let size = file.len();
                let k = FormatKey::Blob { file, size: 30 };
                cache
                    .get_or_try_insert_with(
                        Some(k),
                        size,
                        || {
                            misses += 1;
                            async { Ok::<_, std::convert::Infallible>(Arc::new(17usize)) }
                        },
                        |_| 128,
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(misses, if pass == 0 { count } else { 0 });
        }
    }

    #[tokio::test]
    async fn shared_formats_use_one_budget_and_eviction_order() {
        let shared = SharedCacheRegistry::new();
        let weight = FileMetadataCache::<FormatKey>::entry_weight(1, 1024);
        let acquire = || shared.acquire(2 * weight, || FileMetadataCache::new(2 * weight));
        let first = acquire();
        let second = acquire();
        let parquet = FormatKey::Parquet {
            file: "f".into(),
            size: 1,
            column_index: 0,
            offset_index: 0,
        };
        let row = FormatKey::Row {
            file: "f".into(),
            size: 1,
        };
        let blob = FormatKey::Blob {
            file: "f".into(),
            size: 1,
        };
        let load = || async { Ok::<_, Infallible>(Arc::new(42u64)) };
        let a = first
            .get_or_try_insert_with(Some(parquet.clone()), 1, load, |_| 1024)
            .await
            .unwrap();
        let b = second
            .get_or_try_insert_with(Some(parquet.clone()), 1, load, |_| 1024)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        let r = first
            .get_or_try_insert_with(Some(row.clone()), 1, load, |_| 1024)
            .await
            .unwrap();
        let other = second
            .get_or_try_insert_with(Some(row.clone()), 1, load, |_| 1024)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&r, &other));
        assert_eq!(first.retained_bytes(), 2 * weight);
        assert_eq!(second.retained_bytes(), 2 * weight);
        // Touch Parquet before admitting BLOB. Both catalogs see the same eviction.
        assert!(first.get::<u64>(parquet.clone()).is_some());
        first
            .get_or_try_insert_with(Some(blob.clone()), 1, load, |_| 1024)
            .await
            .unwrap();
        assert!(!first.contains::<u64>(row.clone()));
        assert!(!second.contains::<u64>(row));
        assert!(first.contains::<u64>(parquet.clone()));
        assert!(first.contains::<u64>(blob.clone()));
        assert!(second.contains::<u64>(blob));
        // The weak registry releases the pool with its last owner.
        drop(first);
        drop(second);
        let third = acquire();
        let c = third
            .get_or_try_insert_with(Some(parquet), 1, load, |_| 1024)
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&a, &c));
    }

    #[tokio::test]
    async fn different_decoders_can_share_the_same_key() {
        let cache = FileMetadataCache::new(1024);
        for _ in 0..2 {
            let number = cache
                .get_or_try_insert_with(
                    Some("file"),
                    0,
                    || async { Ok::<_, Infallible>(Arc::new(17u64)) },
                    |_| 8,
                )
                .await
                .unwrap();
            let text = cache
                .get_or_try_insert_with(
                    Some("file"),
                    0,
                    || async { Ok::<_, Infallible>(Arc::new("decoded")) },
                    |_| 16,
                )
                .await
                .unwrap();
            assert_eq!(*number, 17);
            assert_eq!(*text, "decoded");
        }
        assert_eq!(cache.state.lock().unwrap().entries.len(), 2);
    }

    #[tokio::test]
    async fn evicts_least_recently_used_entry_by_bytes() {
        let cache =
            FileMetadataCache::<String>::new(2 * FileMetadataCache::<String>::entry_weight(6, 1));
        let loads = AtomicUsize::new(0);

        for key in ["first", "second", "third", "first"] {
            cache
                .get_or_try_insert_with(
                    Some(key.to_string()),
                    key.len(),
                    || async {
                        loads.fetch_add(1, Ordering::Relaxed);
                        Ok::<_, Infallible>(Arc::new(1usize))
                    },
                    |_| 1,
                )
                .await
                .unwrap();
        }

        assert_eq!(loads.load(Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn cache_hit_does_not_recalculate_weight() {
        let cache = FileMetadataCache::<String>::new(1024);
        let loads = AtomicUsize::new(0);
        let weights = AtomicUsize::new(0);

        for _ in 0..2 {
            cache
                .get_or_try_insert_with(
                    Some("shared".to_string()),
                    6,
                    || async {
                        loads.fetch_add(1, Ordering::Relaxed);
                        Ok::<_, Infallible>(Arc::new(7usize))
                    },
                    |_| {
                        weights.fetch_add(1, Ordering::Relaxed);
                        7
                    },
                )
                .await
                .unwrap();
        }

        assert_eq!(loads.load(Ordering::Relaxed), 1);
        assert_eq!(weights.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn coalesced_load_calculates_weight_once() {
        let cache = FileMetadataCache::new(1024);
        let weights = AtomicUsize::new(0);
        let read = || {
            cache.get_or_try_insert_with(
                Some("shared"),
                0,
                || async {
                    // Let the other reader join the pending load before it completes.
                    tokio::task::yield_now().await;
                    Ok::<_, Infallible>(Arc::new(7usize))
                },
                |value| {
                    weights.fetch_add(1, Ordering::Relaxed);
                    *value
                },
            )
        };

        let (first, second) = tokio::try_join!(read(), read()).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(weights.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn removes_cancelled_load() {
        let cache = Arc::new(FileMetadataCache::<String>::new(1024));
        let task_cache = Arc::clone(&cache);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();

        let task = tokio::spawn(async move {
            task_cache
                .get_or_try_insert_with(
                    Some("cancelled".to_string()),
                    9,
                    || async move {
                        started_tx.send(()).unwrap();
                        pending::<Result<Arc<usize>, Infallible>>().await
                    },
                    |_| 1,
                )
                .await
        });
        started_rx.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());

        let state = cache.state.lock().unwrap();
        assert!(state.entries.is_empty());
        assert!(state.pending.is_empty());
        assert_eq!(state.weight, 0);
    }

    #[tokio::test]
    async fn waiter_caches_value_after_initializer_is_cancelled() {
        let cache = Arc::new(FileMetadataCache::<String>::new(1024));
        let loads = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();

        let first_cache = Arc::clone(&cache);
        let first_loads = Arc::clone(&loads);
        let first = tokio::spawn(async move {
            first_cache
                .get_or_try_insert_with(
                    Some("shared".to_string()),
                    6,
                    || async move {
                        first_loads.fetch_add(1, Ordering::Relaxed);
                        started_tx.send(()).unwrap();
                        pending::<Result<Arc<usize>, Infallible>>().await
                    },
                    |_| 1,
                )
                .await
        });
        started_rx.await.unwrap();

        let second_cache = Arc::clone(&cache);
        let second_loads = Arc::clone(&loads);
        let (waiting_tx, waiting_rx) = tokio::sync::oneshot::channel();
        let second = tokio::spawn(async move {
            waiting_tx.send(()).unwrap();
            second_cache
                .get_or_try_insert_with(
                    Some("shared".to_string()),
                    6,
                    || async move {
                        second_loads.fetch_add(1, Ordering::Relaxed);
                        Ok::<_, Infallible>(Arc::new(7usize))
                    },
                    |_| 1,
                )
                .await
        });
        waiting_rx.await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let users = cache
                    .state
                    .lock()
                    .unwrap()
                    .pending
                    .iter()
                    .next()
                    .unwrap()
                    .1
                    .users;
                if users == 2 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert_eq!(*second.await.unwrap().unwrap(), 7);

        let third_loads = Arc::clone(&loads);
        let value = cache
            .get_or_try_insert_with(
                Some("shared".to_string()),
                6,
                || async move {
                    third_loads.fetch_add(1, Ordering::Relaxed);
                    Ok::<_, Infallible>(Arc::new(8usize))
                },
                |_| 1,
            )
            .await
            .unwrap();

        assert_eq!(*value, 7);
        assert_eq!(loads.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn oversized_load_does_not_evict_cached_entries() {
        let cache = FileMetadataCache::<String>::new(512);
        let small_loads = AtomicUsize::new(0);
        let oversized_loads = AtomicUsize::new(0);

        for _ in 0..2 {
            cache
                .get_or_try_insert_with(
                    Some("small".to_string()),
                    5,
                    || async {
                        small_loads.fetch_add(1, Ordering::Relaxed);
                        Ok::<_, Infallible>(Arc::new(1))
                    },
                    |value| *value,
                )
                .await
                .unwrap();

            cache
                .get_or_try_insert_with(
                    Some("oversized".to_string()),
                    9,
                    || async {
                        oversized_loads.fetch_add(1, Ordering::Relaxed);
                        Ok::<_, Infallible>(Arc::new(1024))
                    },
                    |value| *value,
                )
                .await
                .unwrap();
        }

        assert_eq!(small_loads.load(Ordering::Relaxed), 1);
        assert_eq!(oversized_loads.load(Ordering::Relaxed), 2);
    }
}
