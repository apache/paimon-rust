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

use bytes::Bytes;
use lru::LruCache;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use tokio::sync::OnceCell;

#[derive(Clone, Eq, Hash, PartialEq)]
pub(crate) enum FormatKey {
    Manifest {
        file: String,
        size: Option<u64>,
    },
    Parquet {
        file: String,
        size: u64,
        column_index: u8,
        offset_index: u8,
    },
    Row {
        file: String,
        size: u64,
    },
    Blob {
        file: String,
        size: u64,
    },
    ParquetFile {
        file: String,
        size: u64,
    },
}

// The result type is part of the key. Different decoders can safely address
// the same file and byte range in a heterogeneous pool.
type Key<K> = (TypeId, K);
type Value = Arc<dyn Any + Send + Sync>;
type Load = OnceCell<Value>;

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
    // Allocate the lower-priority LRU only for pools that cache file contents.
    files: Option<LruCache<K, (Bytes, usize)>>,
    pending: HashMap<Key<K>, Pending>,
    weight: usize,
}

impl<K: Eq + Hash> State<K> {
    fn evict_files_until(&mut self, limit: usize) {
        while self.weight > limit {
            let Some((_, (_, weight))) = self.files.as_mut().and_then(LruCache::pop_lru) else {
                break;
            };
            self.weight -= weight;
        }
    }
}

/// One byte budget for decoded metadata and optional file contents.
/// File contents are always evicted before metadata. Only completed
/// loads occupy capacity. No lock is held while reading or decoding a file.
pub(crate) struct FileMetadataCache<K> {
    max_bytes: usize,
    state: Mutex<State<K>>,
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
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            state: Mutex::new(State {
                entries: LruCache::unbounded(),
                files: None,
                pending: HashMap::new(),
                weight: 0,
            }),
        }
    }

    pub(crate) fn max_bytes(&self) -> usize {
        self.max_bytes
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
        state.evict_files_until(self.max_bytes - weight);
        while state.weight > self.max_bytes - weight {
            let Some((_, old)) = state.entries.pop_lru() else {
                break;
            };
            state.weight -= old.weight;
        }
        state.weight += weight;
        state.entries.put(key, Entry { load, weight });
    }

    // FM demand paging can decode several adjacent blocks on a single miss.
    pub(crate) fn get<V: Send + Sync + 'static>(&self, key: K) -> Option<Arc<V>> {
        let mut state = self.state.lock().unwrap();
        let entry = state.entries.get(&(TypeId::of::<V>(), key))?;
        entry.load.get().map(typed)
    }

    pub(crate) fn contains<V: Send + Sync + 'static>(&self, key: K) -> bool {
        self.state
            .lock()
            .unwrap()
            .entries
            .contains(&(TypeId::of::<V>(), key))
    }

    pub(crate) fn insert<V: Send + Sync + 'static>(&self, key: K, value: Arc<V>, bytes: usize) {
        let weight = Self::entry_weight(0, bytes);
        if weight <= self.max_bytes {
            let load = Arc::new(OnceCell::new_with(Some(value as Value)));
            let mut state = self.state.lock().unwrap();
            self.admit(&mut state, (TypeId::of::<V>(), key), load, weight);
        }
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
    pub(crate) fn file_bytes(&self, key: &FormatKey) -> Option<Bytes> {
        let mut state = self.state.lock().unwrap();
        let (value, _) = state.files.as_mut()?.get(key)?;
        Some(value.clone())
    }

    // File bytes can displace other file bytes but never a parsed footer.
    // Admission and eviction share the metadata lock and the same byte counter.
    pub(crate) fn insert_file_bytes(&self, key: FormatKey, key_bytes: usize, value: Bytes) {
        let weight = Self::entry_weight(
            key_bytes,
            value.len().saturating_add(std::mem::size_of::<Bytes>()),
        );
        let Some(limit) = self.max_bytes.checked_sub(weight) else {
            return;
        };
        let mut state = self.state.lock().unwrap();
        if let Some((_, old)) = state.files.as_mut().and_then(|files| files.pop(&key)) {
            state.weight -= old;
        }
        state.evict_files_until(limit);
        if state.weight <= limit {
            state.weight += weight;
            state
                .files
                .get_or_insert_with(LruCache::unbounded)
                .put(key, (value, weight));
        }
    }

    pub(crate) fn format_file_key(&self, reader: &dyn super::FileRead) -> Option<String> {
        reader
            .cache_key()
            .filter(|key| !key.is_empty())
            .map(str::to_owned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::convert::Infallible;
    use std::future::pending;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn whole_files_use_only_the_space_not_needed_by_metadata() {
        let weight =
            FileMetadataCache::<FormatKey>::entry_weight(1, 64 + std::mem::size_of::<Bytes>());
        let cache = FileMetadataCache::new(3 * weight);
        let file = |name: &str| FormatKey::ParquetFile {
            file: name.into(),
            size: 64,
        };
        let data = Bytes::from_static(&[1; 64]);
        let metadata = |name: &str| FormatKey::Row {
            file: name.into(),
            size: 123,
        };
        let put = |name| {
            cache.insert(
                metadata(name),
                Arc::new(1u64),
                1 + 64 + std::mem::size_of::<Bytes>(),
            )
        };
        put("a");
        for name in ["b", "c", "c"] {
            cache.insert_file_bytes(file(name), 1, data.clone());
        }
        assert_eq!(cache.retained_bytes(), 3 * weight);
        assert_eq!(cache.file_bytes(&file("b")).unwrap(), data);
        cache.insert_file_bytes(file("d"), 1, data.clone());
        assert!(cache.file_bytes(&file("c")).is_none());
        assert!(cache.file_bytes(&file("b")).is_some());
        put("e");
        assert!(cache.file_bytes(&file("d")).is_none());
        put("f");
        cache.insert_file_bytes(file("b"), 1, data);
        assert!(cache.file_bytes(&file("b")).is_none());
        for name in ["a", "e", "f"] {
            assert!(cache.contains::<u64>(metadata(name)));
        }
        assert_eq!(cache.retained_bytes(), 3 * weight);
    }

    #[tokio::test]
    async fn formats_use_one_budget_and_eviction_order() {
        let weight = FileMetadataCache::<FormatKey>::entry_weight(1, 1024);
        let cache = FileMetadataCache::new(2 * weight);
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
        for key in [parquet.clone(), row.clone()] {
            cache
                .get_or_try_insert_with(Some(key), 1, load, |_| 1024)
                .await
                .unwrap();
        }
        assert_eq!(cache.retained_bytes(), 2 * weight);
        // Touch Parquet before admitting BLOB, making ROW the eviction candidate.
        assert!(cache.get::<u64>(parquet.clone()).is_some());
        cache
            .get_or_try_insert_with(Some(blob.clone()), 1, load, |_| 1024)
            .await
            .unwrap();
        assert!(!cache.contains::<u64>(row));
        assert!(cache.contains::<u64>(parquet));
        assert!(cache.contains::<u64>(blob));
        assert_eq!(cache.retained_bytes(), 2 * weight);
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
