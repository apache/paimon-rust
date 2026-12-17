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

use crate::io::index_cache::{IndexFileCache, IndexKey, IndexReadContext};
use crate::io::metadata_cache::FileMetadataCache;
use crate::io::FileRead;
use bytes::Bytes;
use lru::LruCache;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

/// Byte-bounded cache for standalone readers in one storage/authorization context.
/// Names must identify immutable files uniquely within this cache's context.
/// The budget accounts for file blocks, excluding map/key overhead.
pub struct RTreePageCache {
    capacity: usize,
    state: Mutex<CacheState>,
    loads: PageLoads,
}

struct CacheState {
    blocks: LruCache<IndexKey, Bytes>,
    bytes: usize,
}

impl RTreePageCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            state: Mutex::new(CacheState {
                blocks: LruCache::unbounded(),
                bytes: 0,
            }),
            loads: PageLoads::default(),
        }
    }

    pub fn cached_page_bytes(&self) -> usize {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).bytes
    }

    fn put(&self, key: IndexKey, bytes: Bytes) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.blocks.contains(&key) {
            return;
        }
        while state.bytes > self.capacity - bytes.len() {
            let (_, removed) = state.blocks.pop_lru().expect("cached blocks");
            state.bytes -= removed.len();
        }
        state.bytes += bytes.len();
        state.blocks.put(key, bytes);
    }
}

// Give verified R-tree bytes their own type in the heterogeneous index cache.
struct VerifiedBlock(Bytes);

pub(super) enum FileCache {
    Standalone {
        key: Arc<str>,
        cache: Arc<RTreePageCache>,
    },
    Catalog(IndexFileCache),
}

impl FileCache {
    pub(super) fn catalog(context: &IndexReadContext, reader: &dyn FileRead, size: u64) -> Self {
        let mut file = context.for_file(reader, size);
        if file.key.is_empty() {
            // The disabled pools normally skip key construction. Pending reads still
            // need a unique identity, even when no completed pages will be retained.
            file.key = match reader.cache_key().filter(|key| !key.is_empty()) {
                Some(key) => format!("{size}:{key}").into(),
                None => uuid::Uuid::new_v4().to_string().into(),
            };
        }
        Self::Catalog(file)
    }

    pub(super) fn key(&self, offset: u64, length: usize) -> IndexKey {
        let path = match self {
            Self::Standalone { key, .. } => key,
            Self::Catalog(file) => &file.key,
        };
        IndexKey::Block(Arc::clone(path), offset, length)
    }

    fn pool(file: &IndexFileCache, metadata: bool) -> &FileMetadataCache<IndexKey> {
        if metadata {
            &file.metadata
        } else {
            &file.content.entries
        }
    }

    fn weight(&self, length: usize, metadata: bool) -> Option<usize> {
        match self {
            Self::Standalone { cache, .. } => (length <= cache.capacity).then_some(length),
            Self::Catalog(file) => {
                let weight = file
                    .key
                    .len()
                    .saturating_add(size_of::<VerifiedBlock>())
                    .saturating_add(length);
                (FileMetadataCache::<IndexKey>::entry_weight(0, weight)
                    <= Self::pool(file, metadata).max_bytes())
                .then_some(weight)
            }
        }
    }

    pub(super) fn get(&self, key: &IndexKey, length: usize, metadata: bool) -> Option<Bytes> {
        self.weight(length, metadata)?;
        match self {
            Self::Standalone { cache, .. } => cache
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .blocks
                .get(key)
                .cloned(),
            Self::Catalog(file) => Self::pool(file, metadata)
                .get::<VerifiedBlock>(key.clone())
                .map(|v| v.0.clone()),
        }
    }

    // A returned range can pin the whole backing file or batch. Only copy blocks
    // that can actually be admitted, and charge the allocation to the right pool.
    pub(super) fn put(&self, key: &IndexKey, bytes: Bytes, metadata: bool) -> Bytes {
        let Some(weight) = self.weight(bytes.len(), metadata) else {
            return bytes;
        };
        let block = Bytes::copy_from_slice(&bytes);
        match self {
            Self::Standalone { cache, .. } => cache.put(key.clone(), block.clone()),
            Self::Catalog(file) => Self::pool(file, metadata).insert(
                key.clone(),
                Arc::new(VerifiedBlock(block.clone())),
                weight,
            ),
        }
        block
    }

    fn loads(&self) -> &PageLoads {
        match self {
            Self::Standalone { cache, .. } => &cache.loads,
            Self::Catalog(file) => &file.content.rtree_page_loads,
        }
    }

    // Do not widen a local read across a page already owned by another scan.
    pub(super) fn overlaps_load(&self, offset: u64, size: usize, count: usize) -> bool {
        let pending = self.loads().pending.lock().unwrap();
        !pending.is_empty()
            && (0..count).any(|i| pending.contains_key(&self.key(offset + (i * size) as u64, size)))
    }

    // Reserve one contiguous prefix. Subscribe to every overlapping page before
    // waiting, since a completed batch may leave no resident pages behind.
    pub(super) fn reserve(
        &self,
        offset: u64,
        size: usize,
        count: usize,
        metadata: bool,
    ) -> Batch<'_> {
        let loads = self.loads();
        let mut batch = Batch::default();
        let mut pending = loads.pending.lock().unwrap();
        for index in 0..count {
            let key = self.key(offset + (index * size) as u64, size);
            match pending.entry(key.clone()) {
                Entry::Occupied(mut entry) => {
                    let sender = entry
                        .get_mut()
                        .get_or_insert_with(|| broadcast::channel(1).0);
                    batch.waiters.push(sender.subscribe());
                }
                Entry::Vacant(entry) => {
                    if !batch.waiters.is_empty() {
                        break;
                    }
                    // Recheck after the planning lookup, under the reservation lock.
                    if let Some(hit) = self.get(&key, size, metadata) {
                        batch.hit = Some(hit);
                        break;
                    }
                    entry.insert(None);
                    batch.reads.push(PageLoad {
                        loads,
                        key,
                        completed: false,
                    });
                }
            }
        }
        batch
    }
}

pub(super) type PageResult = Result<Bytes, Arc<std::io::Error>>;

/// Allocate a channel only on contention. Dropping a receiver unsubscribes it.
#[derive(Default)]
pub(crate) struct PageLoads {
    pending: Mutex<HashMap<IndexKey, Option<broadcast::Sender<PageResult>>>>,
}

#[derive(Default)]
pub(super) struct Batch<'a> {
    pub(super) reads: Vec<PageLoad<'a>>,
    pub(super) hit: Option<Bytes>,
    pub(super) waiters: Vec<broadcast::Receiver<PageResult>>,
}

pub(super) struct PageLoad<'a> {
    loads: &'a PageLoads,
    pub(super) key: IndexKey,
    completed: bool,
}

impl PageLoad<'_> {
    pub(super) fn publish(mut self, result: PageResult) {
        let waiting = self
            .loads
            .pending
            .lock()
            .unwrap()
            .remove(&self.key)
            .unwrap();
        self.completed = true;
        if let Some(sender) = waiting {
            let _ = sender.send(result);
        }
    }
}

impl Drop for PageLoad<'_> {
    fn drop(&mut self) {
        if !self.completed {
            // A cancelled or failed read leaves its waiters free to retry.
            let waiting = self.loads.pending.lock().unwrap().remove(&self.key);
            drop(waiting);
        }
    }
}
