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

use super::format::{
    get_box, int, long, page_bytes, tree_shape, verify, Metadata, CRC_SIZE, ENTRY_SIZE, FOOTER_SIZE,
};
use super::{invalid, BoundingBox, RTreeFileMeta};
use crate::io::FileRead;
use bytes::Bytes;
use futures::stream::FuturesUnordered;
use futures::{stream, StreamExt, TryStreamExt};
use lru::LruCache;
use roaring::RoaringTreemap;
use std::borrow::Cow;
use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};
use tokio::sync::{OnceCell, Semaphore};

/// An immutable index file and the storage reader authorized to access it.
pub struct RTreeFileSource {
    pub meta: RTreeFileMeta,
    pub reader: Arc<dyn FileRead>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct FileIdentity {
    name: String,
    footer: [u8; FOOTER_SIZE],
    size: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Block {
    Footer,
    Page(u64),
    Bitmap(bool),
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct BlockKey {
    file: Arc<FileIdentity>,
    block: Block,
}

struct CachePool {
    blocks: LruCache<BlockKey, Bytes>,
    capacity: usize,
    bytes: usize,
}

impl CachePool {
    fn new(capacity: usize) -> Self {
        Self {
            blocks: LruCache::unbounded(),
            capacity,
            bytes: 0,
        }
    }

    fn put(&mut self, key: BlockKey, bytes: Bytes) {
        if bytes.len() > self.capacity || self.blocks.contains(&key) {
            return;
        }
        while self.bytes > self.capacity - bytes.len() {
            let (_, removed) = self.blocks.pop_lru().expect("cached blocks");
            self.bytes -= removed.len();
        }
        self.bytes += bytes.len();
        self.blocks.put(key, bytes);
    }
}

struct CacheState {
    regular: CachePool,
    priority: Option<CachePool>,
}

impl CacheState {
    fn pool(&mut self, high_priority: bool) -> &mut CachePool {
        match (&mut self.priority, high_priority) {
            (Some(priority), true) => priority,
            _ => &mut self.regular,
        }
    }
}

/// Byte-bounded cache shared by readers in one storage/authorization context.
/// Names must identify immutable files uniquely within this cache's context.
/// The budget accounts for file blocks, excluding map/key overhead.
pub struct RTreePageCache {
    state: Mutex<CacheState>,
}

impl RTreePageCache {
    pub fn new(capacity: usize) -> Self {
        Self::with_priority_pool(capacity, 0.0)
    }

    pub(super) fn with_priority_pool(capacity: usize, ratio: f64) -> Self {
        let priority_capacity = (capacity as f64 * ratio) as usize;
        Self {
            state: Mutex::new(CacheState {
                regular: CachePool::new(capacity - priority_capacity),
                priority: (ratio != 0.0).then(|| CachePool::new(priority_capacity)),
            }),
        }
    }

    fn get(&self, key: &BlockKey, high_priority: bool) -> Option<Bytes> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pool(high_priority)
            .blocks
            .get(key)
            .cloned()
    }

    fn cache_block(&self, key: BlockKey, bytes: Bytes, high_priority: bool) -> Bytes {
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let pool = state.pool(high_priority);
            if bytes.len() > pool.capacity {
                return bytes;
            }
            if let Some(cached) = pool.blocks.get(&key) {
                return cached.clone();
            }
        }
        // A range read may be a slice of a much larger allocation. Copy only
        // cacheable blocks so retained bytes match the cache's accounting.
        let bytes = Bytes::copy_from_slice(&bytes);
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pool(high_priority)
            .put(key, bytes.clone());
        bytes
    }

    pub fn cached_page_bytes(&self) -> usize {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.regular.bytes + state.priority.as_ref().map_or(0, |pool| pool.bytes)
    }
}

struct File {
    metadata: Metadata,
    identity: Arc<FileIdentity>,
    reader: Arc<dyn FileRead>,
    verified_footer: OnceCell<()>,
    null_bitmap: OnceCell<RoaringTreemap>,
    non_null_bitmap: OnceCell<RoaringTreemap>,
}

#[derive(Clone, Copy)]
enum Predicate {
    Bounds(BoundingBox),
    Nulls(bool),
}

impl Predicate {
    fn matches(self, meta: &Metadata) -> bool {
        match self {
            Self::Bounds(query) => meta.bounds.intersects(&query),
            Self::Nulls(true) => meta.nulls != 0,
            Self::Nulls(false) => meta.non_nulls != 0,
        }
    }
}

/// Demand-loaded, Java-compatible R-tree reader. File IO is asynchronous and
/// batches merge adjacent pages and read at most four disjoint ranges at once.
pub struct RTreeIndexReader {
    files: Vec<File>,
    total_rows: u64,
    cache: Arc<RTreePageCache>,
    batch_bytes: usize,
    file_concurrency: usize,
    permits: Semaphore,
}

impl RTreeIndexReader {
    /// Default maximum simultaneously visited files across queries on this reader.
    pub const DEFAULT_FILE_CONCURRENCY: usize = 4;
    pub(crate) const DEFAULT_BATCH_BYTES: usize = 1 << 20;

    /// Set the maximum number of file traversals in flight across queries on this reader.
    pub fn with_file_concurrency(mut self, limit: usize) -> io::Result<Self> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&limit) {
            return Err(invalid("R-tree read file concurrency must be positive"));
        }
        self.file_concurrency = limit;
        self.permits = Semaphore::new(limit);
        Ok(self)
    }

    /// Validate all container metadata before any optional range pruning or IO.
    /// Dropping this reader does not clear the caller-owned shared cache.
    pub fn new(
        files: Vec<RTreeFileSource>,
        total_rows: u64,
        cache: Arc<RTreePageCache>,
        batch_bytes: usize,
    ) -> io::Result<Self> {
        if !(4096..=16 * 1024 * 1024).contains(&batch_bytes) {
            return Err(invalid("R-tree read batch size must be in [4 KiB, 16 MiB]"));
        }
        if files.is_empty() && total_rows > 0 {
            return Err(invalid("R-tree index files are missing"));
        }
        let files = files
            .into_iter()
            .map(|source| {
                let metadata = Metadata::parse(&source.meta, total_rows)?;
                let identity = Arc::new(FileIdentity {
                    name: source.meta.name,
                    footer: source.meta.footer,
                    size: source.meta.file_size,
                });
                Ok(File {
                    metadata,
                    identity,
                    reader: source.reader,
                    verified_footer: OnceCell::new(),
                    null_bitmap: OnceCell::new(),
                    non_null_bitmap: OnceCell::new(),
                })
            })
            .collect::<io::Result<_>>()?;
        Ok(Self {
            files,
            total_rows,
            cache,
            batch_bytes,
            file_concurrency: Self::DEFAULT_FILE_CONCURRENCY,
            permits: Semaphore::new(Self::DEFAULT_FILE_CONCURRENCY),
        })
    }

    pub async fn query(&self, query: BoundingBox) -> io::Result<RoaringTreemap> {
        self.search(Predicate::Bounds(query)).await
    }

    pub async fn query_nulls(&self, nulls: bool) -> io::Result<RoaringTreemap> {
        self.search(Predicate::Nulls(nulls)).await
    }

    async fn search(&self, predicate: Predicate) -> io::Result<RoaringTreemap> {
        let mut files = self.files.iter().filter(|f| predicate.matches(&f.metadata));
        let mut active = FuturesUnordered::new();
        for file in files.by_ref().take(self.file_concurrency) {
            active.push(self.search_file(file, predicate));
        }
        let mut result = RoaringTreemap::new();
        let mut failure = None;
        while let Some(part) = active.next().await {
            match part {
                Ok(rows) if failure.is_none() => {
                    match rows {
                        Cow::Owned(rows) => result |= rows,
                        Cow::Borrowed(rows) => result |= rows,
                    }
                    if let Some(file) = files.next() {
                        active.push(self.search_file(file, predicate));
                    }
                }
                Err(err) if failure.is_none() => failure = Some(err),
                _ => {}
            }
        }
        failure.map_or(Ok(result), Err)
    }

    async fn search_file<'a>(
        &self,
        file: &'a File,
        predicate: Predicate,
    ) -> io::Result<Cow<'a, RoaringTreemap>> {
        let _permit = self.permits.acquire().await.map_err(io::Error::other)?;
        self.verify_footer(file).await?;
        let meta = &file.metadata;
        match predicate {
            Predicate::Bounds(query) => {
                let mut result = RoaringTreemap::new();
                let mut children = RoaringTreemap::new();
                let (_, levels) = tree_shape(meta.items, meta.page_size);
                let mut pending = vec![(meta.pages - 1, levels - 1)];
                let batch_pages = (self.batch_bytes / page_bytes(meta.page_size)).max(1);
                while !pending.is_empty() {
                    let mut nodes = pending.split_off(pending.len().saturating_sub(batch_pages));
                    nodes.reverse();
                    let pages = self.pages(file, &nodes).await?;
                    for (page_id, expected_level) in nodes {
                        let bytes = &pages[&page_id];
                        let count = int(bytes, 0) as usize;
                        let level = int(bytes, 4);
                        if count == 0 || count > meta.page_size || level != expected_level {
                            return Err(invalid("Invalid R-tree page header"));
                        }
                        for index in 0..count {
                            // Push children in reverse so the stack follows their entry order.
                            let index = if level == 0 { index } else { count - 1 - index };
                            let at = 8 + index * ENTRY_SIZE;
                            let bounds = get_box(&bytes[at..at + 32])?;
                            let id = long(bytes, at + 32);
                            if level == 0 {
                                self.validate_row(meta, id)?;
                            } else if id >= page_id || !children.insert(id) {
                                return Err(invalid("Invalid R-tree child page"));
                            }
                            if bounds.intersects(&query) {
                                if level == 0 {
                                    result.insert(id);
                                } else {
                                    pending.push((id, level - 1));
                                }
                            }
                        }
                    }
                }
                Ok(Cow::Owned(result))
            }
            Predicate::Nulls(nulls) => self.read_bitmap(file, nulls).await.map(Cow::Borrowed),
        }
    }

    async fn verify_footer(&self, file: &File) -> io::Result<()> {
        file.verified_footer
            .get_or_try_init(|| async {
                let key = file.key(Block::Footer);
                if self.cache.get(&key, true).is_none() {
                    let bytes = file
                        .read(file.identity.size - FOOTER_SIZE as u64, FOOTER_SIZE)
                        .await?;
                    if bytes[..] != file.identity.footer {
                        return Err(invalid(
                            "R-tree file footer disagrees with container metadata",
                        ));
                    }
                    self.cache.cache_block(key, bytes, true);
                }
                Ok(())
            })
            .await
            .map(|_| ())
    }

    async fn read_bitmap<'a>(&self, file: &'a File, nulls: bool) -> io::Result<&'a RoaringTreemap> {
        let meta = &file.metadata;
        let (bitmap, offset, size, count) = if nulls {
            (
                &file.null_bitmap,
                meta.rows_offset(),
                meta.null_block_size,
                meta.nulls,
            )
        } else {
            (
                &file.non_null_bitmap,
                meta.rows_offset() + meta.null_block_size as u64,
                meta.non_null_block_size,
                meta.non_nulls,
            )
        };
        bitmap
            .get_or_try_init(|| async {
                let key = file.key(Block::Bitmap(nulls));
                let (bytes, was_cached) = match self.cache.get(&key, false) {
                    Some(bytes) => (bytes, true),
                    None => {
                        let bytes = file.read(offset, size).await?;
                        verify(&bytes)?;
                        (bytes, false)
                    }
                };
                let mut payload = &bytes[..size - CRC_SIZE];
                let rows = RoaringTreemap::deserialize_from(&mut payload)?;
                if !payload.is_empty() || rows.len() != count {
                    return Err(invalid("Invalid R-tree bitmap row count or length"));
                }
                self.validate_row(meta, rows.min().expect("non-empty bitmap selected"))?;
                self.validate_row(meta, rows.max().expect("non-empty bitmap selected"))?;
                if !was_cached {
                    self.cache.cache_block(key, bytes, false);
                }
                Ok(rows)
            })
            .await
    }

    fn validate_row(&self, meta: &Metadata, id: u64) -> io::Result<()> {
        if id < meta.first || id > meta.last || id >= self.total_rows {
            return Err(invalid("Invalid R-tree row ID"));
        }
        Ok(())
    }

    async fn pages(&self, file: &File, nodes: &[(u64, u32)]) -> io::Result<HashMap<u64, Bytes>> {
        let meta = &file.metadata;
        let page_size = page_bytes(meta.page_size);
        let mut pages = HashMap::with_capacity(nodes.len());
        let mut missing = Vec::new();
        for &(page, level) in nodes {
            if page >= meta.pages {
                return Err(invalid("Invalid R-tree page ID"));
            }
            let key = file.key(Block::Page(page));
            if let Some(bytes) = self.cache.get(&key, level > 0) {
                pages.insert(page, bytes);
            } else {
                missing.push((page, level));
            }
        }
        if missing.is_empty() {
            return Ok(pages);
        }
        missing.sort_unstable();
        let mut ranges = Vec::new();
        let mut at = 0;
        while at < missing.len() {
            let mut end = at + 1;
            while end < missing.len() && missing[end].0 == missing[end - 1].0 + 1 {
                end += 1;
            }
            ranges.push((at, end));
            at = end;
        }
        // FileRead uses immutable positioned ranges, so concurrent queries never share a cursor.
        let missing_pages = &missing;
        let mut fetched = stream::iter(ranges)
            .map(|(first, end)| async move {
                let offset = missing_pages[first].0 * page_size as u64;
                let bytes = file.read(offset, (end - first) * page_size).await?;
                Ok::<_, io::Error>((first, end, bytes))
            })
            .buffer_unordered(4)
            .try_collect::<Vec<_>>()
            .await?;
        fetched.sort_unstable_by_key(|(first, _, _)| *first);
        for (first, end, merged) in fetched {
            for (index, &(page, level)) in missing.iter().enumerate().take(end).skip(first) {
                let at = (index - first) * page_size;
                let bytes = merged.slice(at..at + page_size);
                verify(&bytes)?;
                let bytes = self
                    .cache
                    .cache_block(file.key(Block::Page(page)), bytes, level > 0);
                pages.insert(page, bytes);
            }
        }
        Ok(pages)
    }
}

impl File {
    fn key(&self, block: Block) -> BlockKey {
        BlockKey {
            file: Arc::clone(&self.identity),
            block,
        }
    }

    async fn read(&self, offset: u64, length: usize) -> io::Result<Bytes> {
        let bytes = self
            .reader
            .read(offset..offset + length as u64)
            .await
            .map_err(io::Error::other)?;
        if bytes.len() != length {
            return Err(invalid("Truncated R-tree read"));
        }
        Ok(bytes)
    }
}
