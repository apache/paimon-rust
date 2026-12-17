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

use super::cache::FileCache;
use super::format::{
    get_box, int, long, page_bytes, tree_shape, verify, Metadata, CRC_SIZE, ENTRY_SIZE, FOOTER_SIZE,
};
use super::{invalid, BoundingBox, RTreeFileMeta, RTreePageCache};
use crate::io::index_cache::IndexReadContext;
use crate::io::FileRead;
use bytes::Bytes;
use futures::stream::FuturesUnordered;
use futures::{stream, StreamExt, TryStreamExt};
use roaring::RoaringTreemap;
use std::borrow::Cow;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use tokio::sync::{OnceCell, Semaphore};

/// An immutable index file and the storage reader authorized to access it.
pub struct RTreeFileSource {
    pub meta: RTreeFileMeta,
    pub reader: Arc<dyn FileRead>,
}

const MAX_BATCH_BYTES: u64 = 512 << 10;
const MAX_BATCH_PAGES: usize = 64;

struct File {
    metadata: Metadata,
    footer: [u8; FOOTER_SIZE],
    size: u64,
    cache: FileCache,
    block_size: Option<u64>,
    reader: Arc<dyn FileRead>,
    verified_footer: OnceCell<()>,
    null_bitmap: OnceCell<RoaringTreemap>,
    non_null_bitmap: OnceCell<RoaringTreemap>,
}

#[derive(Clone, Copy, PartialEq)]
enum BlockKind {
    Metadata,
    Leaf,
    Bitmap,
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
    batch_bytes: usize,
    file_concurrency: usize,
    permits: Semaphore,
}

impl RTreeIndexReader {
    /// Default maximum simultaneously visited files across queries on this reader.
    pub const DEFAULT_FILE_CONCURRENCY: usize = 4;
    const DEFAULT_BATCH_BYTES: usize = 1 << 20;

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
        Self::build(files, total_rows, batch_bytes, None, |source| {
            FileCache::Standalone {
                key: format!("{}:{}", source.meta.file_size, source.meta.name).into(),
                cache: Arc::clone(&cache),
            }
        })
    }

    pub(crate) fn with_context(
        source: RTreeFileSource,
        total_rows: u64,
        context: &IndexReadContext,
        block_size: Option<u64>,
    ) -> io::Result<Self> {
        Self::build(
            vec![source],
            total_rows,
            Self::DEFAULT_BATCH_BYTES,
            block_size,
            |source| FileCache::catalog(context, source.reader.as_ref(), source.meta.file_size),
        )
    }

    fn build(
        files: Vec<RTreeFileSource>,
        total_rows: u64,
        batch_bytes: usize,
        block_size: Option<u64>,
        file_cache: impl Fn(&RTreeFileSource) -> FileCache,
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
                Ok(File {
                    metadata,
                    cache: file_cache(&source),
                    footer: source.meta.footer,
                    size: source.meta.file_size,
                    block_size,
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
                        let entries = &bytes[8..8 + count * ENTRY_SIZE];
                        if level == 0 {
                            self.scan_leaf(meta, entries, &query, &mut result)?;
                            continue;
                        }
                        // Push children in reverse so the stack follows their entry order.
                        for entry in entries.as_chunks::<ENTRY_SIZE>().0.iter().rev() {
                            let bounds = get_box(&entry[..32])?;
                            let id = long(entry, 32);
                            if id >= page_id || !children.insert(id) {
                                return Err(invalid("Invalid R-tree child page"));
                            }
                            if bounds.intersects(&query) {
                                pending.push((id, level - 1));
                            }
                        }
                    }
                }
                Ok(Cow::Owned(result))
            }
            Predicate::Nulls(nulls) => self.read_bitmap(file, nulls).await.map(Cow::Borrowed),
        }
    }

    fn scan_leaf(
        &self,
        meta: &Metadata,
        entries: &[u8],
        query: &BoundingBox,
        result: &mut RoaringTreemap,
    ) -> io::Result<()> {
        // Each leaf entry contains four big-endian coordinates and one row ID.
        // Validate even entries outside the query, as in the branch decoder.
        let (fields, _) = entries.as_chunks::<8>();
        for entry in fields.as_chunks::<{ ENTRY_SIZE / 8 }>().0 {
            let min_x = f64::from_be_bytes(entry[0]);
            let min_y = f64::from_be_bytes(entry[1]);
            let max_x = f64::from_be_bytes(entry[2]);
            let max_y = f64::from_be_bytes(entry[3]);
            if !(min_x <= max_x
                && min_y <= max_y
                && min_x.is_finite()
                && min_y.is_finite()
                && max_x.is_finite()
                && max_y.is_finite())
            {
                return Err(invalid("Invalid R-tree bounding box"));
            }
            let row = u64::from_be_bytes(entry[4]);
            self.validate_row(meta, row)?;
            if min_x <= query.max_x()
                && max_x >= query.min_x()
                && min_y <= query.max_y()
                && max_y >= query.min_y()
            {
                result.insert(row);
            }
        }
        Ok(())
    }

    async fn verify_footer(&self, file: &File) -> io::Result<()> {
        file.verified_footer
            .get_or_try_init(|| async {
                let offset = file.size - FOOTER_SIZE as u64;
                let key = file.cache.key(offset, FOOTER_SIZE);
                let footer = match file.cache.get(&key, FOOTER_SIZE, true) {
                    Some(hit) => hit,
                    None => file.block(offset, FOOTER_SIZE, BlockKind::Metadata).await?,
                };
                // The cache holds the physical footer. Each scan has its own manifest.
                if footer[..] != file.footer {
                    return Err(invalid(
                        "R-tree file footer disagrees with container metadata",
                    ));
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
                let key = file.cache.key(offset, size);
                let (bytes, cached) = match file.cache.get(&key, size, false) {
                    Some(hit) => (hit, true),
                    None => (file.block(offset, size, BlockKind::Bitmap).await?, false),
                };
                let mut payload = &bytes[..size - CRC_SIZE];
                let rows = RoaringTreemap::deserialize_from(&mut payload)?;
                if !payload.is_empty() || rows.len() != count {
                    return Err(invalid("Invalid R-tree bitmap row count or length"));
                }
                self.validate_row(meta, rows.min().expect("non-empty bitmap selected"))?;
                self.validate_row(meta, rows.max().expect("non-empty bitmap selected"))?;
                // A valid checksum alone does not establish that the bitmap is decodable.
                if !cached {
                    file.cache.put(&key, bytes, false);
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
            let key = file.cache.key(page * page_size as u64, page_size);
            if let Some(bytes) = file.cache.get(&key, page_size, level > 0) {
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
            let (first, level) = missing[at];
            let mut end = at + 1;
            while end < missing.len()
                && missing[end].1 == level
                && missing[end].0 == missing[end - 1].0 + 1
            {
                end += 1;
            }
            let offset = first * page_size as u64;
            let window = file
                .block_size
                .filter(|&block| {
                    page_size as u64 <= block
                        && end - at > file.batch_limit(offset, page_size)
                        && !file.cache.overlaps_load(offset, page_size, end - at)
                })
                .map(|block| Arc::new(ReadWindow::new(offset, (end - at) * page_size, block)));
            while at < end {
                let page = missing[at].0;
                let count = file
                    .batch_limit(page * page_size as u64, page_size)
                    .min(end - at);
                ranges.push((page, count, level > 0, window.clone()));
                at += count;
            }
        }
        // Reserve only when a worker is ready to issue its IO. Sparse branches
        // retain the reader's bounded parallelism for disjoint ranges.
        let mut fetched = stream::iter(ranges)
            .map(|(page, count, metadata, window)| async move {
                let offset = page * page_size as u64;
                let kind = if metadata {
                    BlockKind::Metadata
                } else {
                    BlockKind::Leaf
                };
                let blocks = file
                    .blocks(offset, page_size, count, kind, window.as_deref())
                    .await?;
                Ok::<_, io::Error>((page, blocks))
            })
            .buffer_unordered(4);
        while let Some((first, blocks)) = fetched.try_next().await? {
            pages.extend((first..).zip(blocks));
        }
        Ok(pages)
    }
}

impl File {
    fn batch_limit(&self, offset: u64, size: usize) -> usize {
        let mut remaining = MAX_BATCH_BYTES - offset % MAX_BATCH_BYTES;
        if let Some(block) = self.block_size {
            remaining = remaining.min(block - offset % block);
        }
        // Pages straddling either boundary are read on their own.
        (remaining as usize / size).clamp(1, MAX_BATCH_PAGES)
    }

    async fn block(&self, offset: u64, length: usize, kind: BlockKind) -> io::Result<Bytes> {
        Ok(self
            .blocks(offset, length, 1, kind, None)
            .await?
            .pop()
            .unwrap())
    }

    async fn blocks(
        &self,
        offset: u64,
        size: usize,
        count: usize,
        kind: BlockKind,
        window: Option<&ReadWindow>,
    ) -> io::Result<Vec<Bytes>> {
        let metadata = kind == BlockKind::Metadata;
        let mut blocks = vec![Bytes::new(); count];
        let mut next = 0;
        let mut retry = Vec::new();
        while next < count || !retry.is_empty() {
            // Complete all subscriptions in order, even if an earlier owner was cancelled.
            // A failed range cannot identify a bad page. Retry just the missing pages singly.
            let (mut index, remaining, shared) = match retry.pop() {
                Some(index) => (index, 1, None),
                None => (next, count - next, window),
            };
            let start = offset + (index * size) as u64;
            let batch = self.cache.reserve(start, size, remaining, metadata);
            if !batch.reads.is_empty() {
                let length = batch.reads.len() * size;
                let merged = match shared {
                    Some(window) if batch.reads.len() == remaining => {
                        window.read(self, start, length).await?
                    }
                    _ => self.read(start, length).await?,
                };
                for (i, load) in batch.reads.into_iter().enumerate() {
                    let page = merged.slice(i * size..(i + 1) * size);
                    if let Err(err) = verify(&page) {
                        // A checksum failure belongs to this page, not to its siblings.
                        let err = Arc::new(err);
                        load.publish(Err(Arc::clone(&err)));
                        return Err(io::Error::new(err.kind(), err));
                    }
                    let page = if kind == BlockKind::Bitmap {
                        page
                    } else {
                        self.cache.put(&load.key, page, metadata)
                    };
                    load.publish(Ok(page.clone()));
                    blocks[index] = page;
                    index += 1;
                }
            }
            if let Some(hit) = batch.hit {
                blocks[index] = hit;
                index += 1;
            }
            // All our reservations have been released before we await another read.
            for mut waiter in batch.waiters {
                match waiter.recv().await {
                    Ok(Ok(page)) => blocks[index] = page,
                    Ok(Err(err)) => return Err(io::Error::new(err.kind(), err)),
                    Err(_) => retry.push(index),
                }
                index += 1;
            }
            next = next.max(index);
        }
        Ok(blocks)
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

/// Adjacent page batches can use the same local cache block. Read the selected
/// portion once and share slices only within this run of consecutive misses.
/// The enclosing traversal already bounds the run by the reader's byte budget.
struct ReadWindow {
    start: u64,
    end: u64,
    block: u64,
    parts: Vec<OnceCell<Bytes>>,
}

impl ReadWindow {
    fn new(start: u64, length: usize, block: u64) -> Self {
        let end = start + length as u64;
        let parts = (start / block..end.div_ceil(block))
            .map(|_| OnceCell::new())
            .collect();
        Self {
            start,
            end,
            block,
            parts,
        }
    }

    async fn part(&self, file: &File, start: u64, end: u64) -> io::Result<Bytes> {
        let index = start / self.block;
        let from = self.start.max(index * self.block);
        let to = self.end.min((index + 1) * self.block);
        let bytes = self.parts[(index - self.start / self.block) as usize]
            .get_or_try_init(|| file.read(from, (to - from) as usize))
            .await?;
        Ok(bytes.slice((start - from) as usize..(end - from) as usize))
    }

    async fn read(&self, file: &File, start: u64, length: usize) -> io::Result<Bytes> {
        let end = start + length as u64;
        let boundary = start + (self.block - start % self.block);
        if end <= boundary {
            return self.part(file, start, end).await;
        }
        // Only a single page can cross a block boundary.
        let left = self.part(file, start, boundary).await?;
        let right = self.part(file, boundary, end).await?;
        let mut page = Vec::with_capacity(length);
        page.extend_from_slice(&left);
        page.extend_from_slice(&right);
        Ok(page.into())
    }
}
