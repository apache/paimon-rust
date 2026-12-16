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

use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};

use crate::io::FileRead;

use super::{CacheBackend, CacheReadToken, LocalCache};

pub(crate) struct CachedFileReader {
    delegate: Arc<dyn FileRead>,
    path: String,
    file_size: u64,
    cache: Arc<LocalCache>,
    read_token: CacheReadToken,
}

impl CachedFileReader {
    #[cfg(test)]
    pub(crate) fn new(
        delegate: Arc<dyn FileRead>,
        path: impl Into<String>,
        file_size: u64,
        cache: Arc<LocalCache>,
    ) -> Self {
        let path = path.into();
        let read_token = cache.read_token(&path);
        Self::new_with_token(delegate, path, file_size, cache, read_token)
    }

    pub(in crate::io) fn new_with_token(
        delegate: Arc<dyn FileRead>,
        path: impl Into<String>,
        file_size: u64,
        cache: Arc<LocalCache>,
        read_token: CacheReadToken,
    ) -> Self {
        Self {
            delegate,
            path: path.into(),
            file_size,
            cache,
            read_token,
        }
    }

    pub(in crate::io) fn block_size(&self) -> u64 {
        self.cache.block_size()
    }

    /// Cache a prefix at its own size while reusing any ordinary cached blocks that cover it.
    pub(in crate::io) async fn read_prefix(&self, length: u64) -> crate::Result<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let block_size = self.cache.block_size();
        if length == block_size.min(self.file_size) {
            return self.read_block(0, block_size).await;
        }
        if matches!(self.cache.backend, CacheBackend::External(_)) {
            // External slots are addressed by path and offset and expect aligned blocks.
            return match self.read_cached_range(0..length).await {
                Some(payload) => Ok(payload),
                None => self.delegate.read(0..length).await,
            };
        }
        self.read_block(0, length).await
    }

    async fn read_block(&self, block_index: u64, block_size: u64) -> crate::Result<Bytes> {
        let key = self
            .cache
            .block_key_with_size(&self.path, block_index, block_size);
        let start = block_index * block_size;
        let end = start.saturating_add(block_size).min(self.file_size);
        let expected_len = usize::try_from(end - start).map_err(|_| crate::Error::DataInvalid {
            message: format!("Cache block is too large for '{}'", self.path),
            source: None,
        })?;
        if let Some(payload) = self
            .cache
            .get_block(&key, expected_len, &self.read_token)
            .await
        {
            if payload.len() == expected_len {
                return Ok(payload);
            }
            self.cache.remove_block(&key).await;
        }
        if block_size != self.cache.block_size() {
            if let Some(payload) = self.read_cached_range(start..end).await {
                return Ok(payload);
            }
        }

        let load_lock = self.cache.block_load_lock(&key).await;
        let load_guard = load_lock.clone().lock_owned().await;
        let shared_guard = self.cache.shared_load_lock(&key).await;
        let result = if let Some(payload) = self
            .cache
            .get_block(&key, expected_len, &self.read_token)
            .await
        {
            if payload.len() == expected_len {
                Ok(payload)
            } else {
                self.cache.remove_block(&key).await;
                Err(crate::Error::DataInvalid {
                    message: format!(
                        "Cached block {} for '{}' has length {}, expected {}",
                        block_index,
                        self.path,
                        payload.len(),
                        expected_len
                    ),
                    source: None,
                })
            }
        } else {
            match self.delegate.read(start..end).await {
                Ok(payload) if payload.len() == expected_len => {
                    if let Some(slot) = self.cache.background_fill_slot() {
                        let cache = self.cache.clone();
                        let token = self.read_token.clone();
                        let fill_payload = payload.clone();
                        // Hold download guards until publication completes.
                        tokio::spawn(async move {
                            let _slot = slot;
                            let _shared_guard = shared_guard;
                            cache.put_block(&key, fill_payload, &token).await;
                            drop(load_guard);
                            cache.release_block_load_lock(&key, &load_lock).await;
                        });
                        return Ok(payload);
                    }
                    self.cache
                        .put_block(&key, payload.clone(), &self.read_token)
                        .await;
                    Ok(payload)
                }
                Ok(payload) => Err(crate::Error::DataInvalid {
                    message: format!(
                        "Source block {} for '{}' has length {}, expected {}",
                        block_index,
                        self.path,
                        payload.len(),
                        expected_len
                    ),
                    source: None,
                }),
                Err(error) => Err(error),
            }
        };
        drop(shared_guard);
        drop(load_guard);
        self.cache.release_block_load_lock(&key, &load_lock).await;
        result
    }

    async fn read_blocks(&self, first: u64, last: u64) -> crate::Result<Vec<Bytes>> {
        let size = self.cache.block_size();
        if first == last {
            return Ok(vec![self.read_block(first, size).await?]);
        }
        let mut blocks = Vec::new();
        let mut locks = Vec::new();
        // Acquire missing-block locks in offset order, including overlapping reads.
        for index in first..=last {
            let key = self.cache.block_key(&self.path, index);
            let len = (self.file_size - index * size).min(size) as usize;
            let mut block = self.cache.get_block(&key, len, &self.read_token).await;
            if block.as_ref().is_some_and(|b| b.len() != len) {
                self.cache.remove_block(&key).await;
                block = None;
            }
            if block.is_none() {
                let lock = self.cache.block_load_lock(&key).await;
                let guard = lock.clone().lock_owned().await;
                block = self.cache.get_block(&key, len, &self.read_token).await;
                if block.as_ref().is_some_and(|b| b.len() != len) {
                    self.cache.remove_block(&key).await;
                    block = None;
                }
                locks.push(Some((key, lock, guard)));
            } else {
                locks.push(None);
            }
            blocks.push(block);
        }
        // Try shared stripes after local locks; collisions must not stall a batch.
        let keys: Vec<_> = locks
            .iter()
            .flatten()
            .map(|(key, _, _)| key.clone())
            .collect();
        let shared_guards = Arc::new(self.cache.shared_load_locks(&keys).await);
        for (index, entry) in locks.iter().enumerate() {
            if let Some((key, _, _)) = entry {
                let len = (self.file_size - (first + index as u64) * size).min(size) as usize;
                let block = self.cache.get_block(key, len, &self.read_token).await;
                if block.as_ref().is_some_and(|b| b.len() != len) {
                    self.cache.remove_block(key).await;
                    blocks[index] = None;
                } else {
                    blocks[index] = block;
                }
            }
        }
        let result = async {
            let mut i = 0;
            while i < blocks.len() {
                if blocks[i].is_some() {
                    i += 1;
                    continue;
                }
                let begin = i;
                while i < blocks.len() && blocks[i].is_none() {
                    i += 1;
                }
                let start = (first + begin as u64) * size;
                let end = (first + i as u64).saturating_mul(size).min(self.file_size);
                let payload = self.delegate.read(start..end).await?;
                if payload.len() as u64 != end - start {
                    return Err(crate::Error::DataInvalid {
                        message: "Truncated cache range read".to_string(),
                        source: None,
                    });
                }
                for (offset, slot) in blocks[begin..i].iter_mut().enumerate() {
                    let lo = offset * size as usize;
                    let hi = (lo + size as usize).min(payload.len());
                    // Each cached block owns only its bytes, not the entire fetched range.
                    let block = Bytes::copy_from_slice(&payload[lo..hi]);
                    let key = self
                        .cache
                        .block_key(&self.path, first + (begin + offset) as u64);
                    if let Some(fill_slot) = self.cache.background_fill_slot() {
                        let (_, lock, guard) = locks[begin + offset].take().unwrap();
                        let shared_guards = shared_guards.clone();
                        let cache = self.cache.clone();
                        let token = self.read_token.clone();
                        let fill_block = block.clone();
                        tokio::spawn(async move {
                            let _slot = fill_slot;
                            let _shared_guards = shared_guards;
                            cache.put_block(&key, fill_block, &token).await;
                            drop(guard);
                            cache.release_block_load_lock(&key, &lock).await;
                        });
                    } else {
                        self.cache
                            .put_block(&key, block.clone(), &self.read_token)
                            .await;
                    }
                    *slot = Some(block);
                }
            }
            Ok(blocks.into_iter().map(Option::unwrap).collect())
        }
        .await;
        for (key, lock, guard) in locks.into_iter().flatten() {
            drop(guard);
            self.cache.release_block_load_lock(&key, &lock).await;
        }
        result
    }

    pub(crate) async fn read_full(&self) -> crate::Result<Bytes> {
        if self.file_size == 0 {
            return Ok(Bytes::new());
        }
        self.read_full_inner(false, async {
            let payload = self.delegate.read(0..self.file_size).await?;
            if payload.len() as u64 != self.file_size {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Source file '{}' has length {}, expected {}",
                        self.path,
                        payload.len(),
                        self.file_size
                    ),
                    source: None,
                });
            }
            Ok(payload)
        })
        .await
    }

    /// Only publish the length and blocks after the source has confirmed EOF.
    pub(in crate::io) async fn read_full_with_hint(
        self,
        load: impl Future<Output = crate::Result<Bytes>>,
    ) -> crate::Result<Bytes> {
        self.read_full_inner(true, load).await
    }

    async fn read_cached_full(&self, hinted: bool) -> Option<Bytes> {
        if !hinted {
            return self.read_cached_range(0..self.file_size).await;
        }
        if let Some(size) = self.cache.file_size(&self.path, &self.read_token).await {
            return self.read_cached_range_for_size(0..size, size).await;
        }
        // A short native block proves EOF. For aligned files the shared cache
        // stores an empty tail, so check one block beyond the hinted range.
        // Never evict a good block based on a stale hint.
        // External caches can slice blocks to the requested length.
        if matches!(self.cache.backend, CacheBackend::External(_)) {
            return None;
        }
        let block_size = self.cache.block_size();
        let block_len = usize::try_from(block_size).ok()?;
        let mut output = BytesMut::new();
        for index in 0..=self.file_size.div_ceil(block_size) {
            let key = self.cache.block_key(&self.path, index);
            let block = self
                .cache
                .get_block(&key, block_len, &self.read_token)
                .await?;
            if index == 0 && block.len() < block_len {
                return Some(block);
            }
            output.extend_from_slice(&block);
            if block.len() < block_len {
                return Some(output.freeze());
            }
        }
        None
    }

    async fn read_full_inner(
        &self,
        hinted: bool,
        load: impl Future<Output = crate::Result<Bytes>>,
    ) -> crate::Result<Bytes> {
        if let Some(payload) = self.read_cached_full(hinted).await {
            return Ok(payload);
        }

        let first_key = self.cache.block_key(&self.path, 0);
        let load_lock = self.cache.block_load_lock(&first_key).await;
        let load_guard = load_lock.lock().await;
        let _shared_guard = self.cache.shared_load_lock(&first_key).await;
        let result = async {
            if let Some(payload) = self.read_cached_full(hinted).await {
                return Ok(payload);
            }
            let payload = load.await?;
            let chunk_size = usize::try_from(self.cache.block_size()).map_err(|_| {
                crate::Error::DataInvalid {
                    message: format!("Cache block size is too large for '{}'", self.path),
                    source: None,
                }
            })?;
            for (block_index, block) in payload.chunks(chunk_size).enumerate() {
                let block_index =
                    u64::try_from(block_index).map_err(|_| crate::Error::DataInvalid {
                        message: format!("Too many cache blocks for '{}'", self.path),
                        source: None,
                    })?;
                let key = self.cache.block_key(&self.path, block_index);
                self.cache
                    .put_block(&key, Bytes::copy_from_slice(block), &self.read_token)
                    .await;
            }
            // Shared caches cannot rely on process-local lengths. Publish EOF
            // under the same generation as the data, only after a full read.
            if matches!(self.cache.backend, CacheBackend::SharedDisk(_))
                && payload.len().is_multiple_of(chunk_size)
            {
                let tail = self
                    .cache
                    .block_key(&self.path, (payload.len() / chunk_size) as u64);
                self.cache
                    .put_block(&tail, Bytes::new(), &self.read_token)
                    .await;
            }
            self.cache
                .put_file_size(&self.path, payload.len() as u64, &self.read_token)
                .await;
            Ok(payload)
        }
        .await;
        drop(load_guard);
        self.cache
            .release_block_load_lock(&first_key, &load_lock)
            .await;
        result
    }

    /// Read an already cached range without loading missing blocks.
    pub(in crate::io) async fn read_cached_range(&self, range: Range<u64>) -> Option<Bytes> {
        self.read_cached_range_for_size(range, self.file_size).await
    }

    async fn read_cached_range_for_size(&self, range: Range<u64>, size: u64) -> Option<Bytes> {
        if range.start > range.end || range.end > size {
            return None;
        }
        if range.is_empty() {
            return Some(Bytes::new());
        }
        let block_size = self.cache.block_size();
        let output_len = usize::try_from(range.end - range.start).ok()?;
        let mut output = BytesMut::with_capacity(output_len);
        for block_index in range.start / block_size..range.end.div_ceil(block_size) {
            let key = self.cache.block_key(&self.path, block_index);
            let start = block_index * block_size;
            let expected_len = usize::try_from((size - start).min(block_size)).ok()?;
            let payload = self
                .cache
                .get_block(&key, expected_len, &self.read_token)
                .await?;
            if payload.len() != expected_len {
                self.cache.remove_block(&key).await;
                return None;
            }
            let from = (range.start.max(start) - start) as usize;
            let to = (range.end - start).min(expected_len as u64) as usize;
            output.extend_from_slice(&payload[from..to]);
        }
        Some(output.freeze())
    }
}

#[async_trait::async_trait]
impl FileRead for CachedFileReader {
    async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
        if range.start > range.end || range.end > self.file_size {
            return self.delegate.read(range).await;
        }
        let end = range.end;
        if range.start >= end {
            return Ok(Bytes::new());
        }

        let block_size = self.cache.block_size();
        let first_block = range.start / block_size;
        let last_block = (end - 1) / block_size;
        let output_len =
            usize::try_from(end - range.start).map_err(|_| crate::Error::DataInvalid {
                message: format!("File read range is too large for '{}'", self.path),
                source: None,
            })?;
        let mut output = BytesMut::with_capacity(output_len);

        // Bound both temporary bytes and the number of held block locks.
        let batch_size = (8 * 1024 * 1024 / block_size).clamp(1, 32);
        let mut first = first_block;
        while first <= last_block {
            let last = first.saturating_add(batch_size - 1).min(last_block);
            for (offset, block) in self.read_blocks(first, last).await?.into_iter().enumerate() {
                let block_start = (first + offset as u64) * block_size;
                let copy_start = range.start.max(block_start) - block_start;
                let copy_end = end.min(block_start + block.len() as u64) - block_start;
                output.extend_from_slice(&block[copy_start as usize..copy_end as usize]);
            }
            first = last + 1;
        }

        Ok(output.freeze())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::super::{FileType, LocalCache, LocalCacheConfig};
    use super::*;
    use crate::common::{CatalogOptions, Options};
    use crate::io::cache::create_local_cache;

    #[derive(Debug)]
    struct CountingReader {
        data: Bytes,
        reads: AtomicUsize,
    }

    fn test_cache() -> Arc<LocalCache> {
        Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: false,
                dir: None,
                namespace: "test".into(),
                max_size: None,
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn test_coalesced_misses_preserve_warm_holes_and_partial_tail() {
        let delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"abcdefghijklmn"),
            reads: AtomicUsize::new(0),
        });
        let reader = CachedFileReader::new(delegate.clone(), "snapshot-1", 14, test_cache());
        assert_eq!(
            reader.read(4..8).await.unwrap(),
            Bytes::from_static(b"efgh")
        );
        assert_eq!(
            reader.read(1..14).await.unwrap(),
            Bytes::from_static(b"bcdefghijklmn")
        );
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 3);
        reader.read(0..14).await.unwrap();
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_coalesced_misses_bound_batch_size() {
        let delegate = Arc::new(CountingReader {
            data: Bytes::from(vec![42; 160]),
            reads: AtomicUsize::new(0),
        });
        let reader = CachedFileReader::new(delegate.clone(), "snapshot-1", 160, test_cache());
        assert_eq!(reader.read(0..160).await.unwrap(), delegate.data);
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_coalesced_overlapping_reads_share_missing_blocks() {
        let delegate = Arc::new(SlowCountingReader {
            data: Bytes::from_static(b"abcdefghijkl"),
            reads: AtomicUsize::new(0),
        });
        let reader = CachedFileReader::new(delegate.clone(), "snapshot-1", 12, test_cache());
        let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::join!(reader.read(0..12), reader.read(4..12))
        })
        .await
        .unwrap();
        assert_eq!(a.unwrap(), Bytes::from_static(b"abcdefghijkl"));
        assert_eq!(b.unwrap(), Bytes::from_static(b"efghijkl"));
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_coalesced_truncated_read_releases_locks() {
        let reader = CachedFileReader::new(Arc::new(ShortReader), "snapshot-1", 12, test_cache());
        for _ in 0..2 {
            assert!(
                tokio::time::timeout(std::time::Duration::from_secs(2), reader.read(0..12))
                    .await
                    .unwrap()
                    .is_err()
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn coalesced_shared_stripe_collisions_preserve_data_and_cache_hits() {
        let directory = tempfile::tempdir().unwrap();
        let block_size = 256 * 1024;
        let data = Bytes::from(vec![42; 32 * block_size]);
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: true,
                dir: Some(directory.path().to_path_buf()),
                namespace: "test".into(),
                max_size: Some(16 * 1024 * 1024),
                block_size: block_size as u64,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        for (a, b) in [(15, 27), (20, 28), (16, 31)] {
            let a = cache.block_key("snapshot-1", a).cache_relative_path();
            let b = cache.block_key("snapshot-1", b).cache_relative_path();
            assert_eq!(a.components().next(), b.components().next());
        }
        let delegate = Arc::new(CountingReader {
            data: data.clone(),
            reads: AtomicUsize::new(0),
        });
        let reader = CachedFileReader::new(
            delegate.clone(),
            "snapshot-1",
            data.len() as u64,
            cache.clone(),
        );
        // The focused batch_download_locks_deduplicate_and_skip_busy_stripes test
        // checks lock behavior. This end-to-end read also publishes 32 disk blocks;
        // allow slower CI filesystems the same budget as the disjoint-read fixture.
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            reader.read(0..data.len() as u64),
        )
        .await
        .expect("coalesced shared read must complete")
        .unwrap();
        assert_eq!(result, data);
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
        let _fills = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            cache.fill_slots.clone().acquire_many_owned(8),
        )
        .await
        .expect("shared cache background fills must complete")
        .unwrap();
        assert_eq!(reader.read(0..data.len() as u64).await.unwrap(), data);
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_coalesced_miss_does_not_republish_after_invalidation() {
        let cache = test_cache();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let old = CachedFileReader::new(
            Arc::new(BlockingReader {
                data: Bytes::from_static(b"old!old!old!"),
                started: started.clone(),
                release: release.clone(),
            }),
            "snapshot-1",
            12,
            cache.clone(),
        );
        let loading = tokio::spawn(async move { old.read(0..12).await });
        started.notified().await;
        cache.invalidate_path("snapshot-1").await.unwrap();
        release.notify_one();
        assert_eq!(
            loading.await.unwrap().unwrap(),
            Bytes::from_static(b"old!old!old!")
        );
        let delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"new!new!new!"),
            reads: AtomicUsize::new(0),
        });
        let current = CachedFileReader::new(delegate.clone(), "snapshot-1", 12, cache);
        assert_eq!(
            current.read(0..12).await.unwrap(),
            Bytes::from_static(b"new!new!new!")
        );
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[async_trait::async_trait]
    impl FileRead for CountingReader {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(self.data.slice(range.start as usize..range.end as usize))
        }
    }

    #[tokio::test]
    async fn test_cached_range_reader_reads_unaligned_blocks_and_reuses_them() {
        let delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"abcdefghijkl"),
            reads: AtomicUsize::new(0),
        });
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: false,
                dir: None,
                namespace: "test".to_string(),
                max_size: None,
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let reader = CachedFileReader::new(
            delegate.clone(),
            "s3://bucket/table/snapshot/snapshot-1",
            12,
            cache,
        );

        assert_eq!(
            reader.read(2..10).await.unwrap(),
            Bytes::from_static(b"cdefghij")
        );
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
        assert_eq!(
            reader.read(2..10).await.unwrap(),
            Bytes::from_static(b"cdefghij")
        );
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_data_reads_do_not_evict_cached_snapshot_block() {
        let delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"data"),
            reads: AtomicUsize::new(0),
        });
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: false,
                dir: None,
                namespace: "test".to_string(),
                max_size: Some(16),
                block_size: 4,
                whitelist: std::collections::HashSet::from([
                    FileType::Meta,
                    FileType::StructuredData,
                ]),
            })
            .unwrap(),
        );
        let snapshot = CachedFileReader::new(
            delegate.clone(),
            "s3://bucket/table/snapshot/snapshot-1",
            4,
            cache.clone(),
        );
        snapshot.read(0..4).await.unwrap();
        for index in 1..=4 {
            let reader = CachedFileReader::new(
                delegate.clone(),
                format!("s3://bucket/table/data/data-{index}.parquet"),
                4,
                cache.clone(),
            );
            reader.read(0..4).await.unwrap();
        }
        snapshot.read(0..4).await.unwrap();

        assert_eq!(delegate.reads.load(Ordering::SeqCst), 5);
    }

    #[derive(Debug)]
    struct ConcurrentReader {
        barrier: tokio::sync::Barrier,
        reads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl FileRead for ConcurrentReader {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.barrier.wait().await;
            Ok(Bytes::from(vec![42; (range.end - range.start) as usize]))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn coalesced_disjoint_shared_reads_remain_concurrent() {
        let directory = tempfile::tempdir().unwrap();
        let size = 8 * 1024 * 1024;
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: true,
                dir: Some(directory.path().to_path_buf()),
                namespace: "test".into(),
                max_size: Some(128 * 1024 * 1024),
                block_size: 256 * 1024,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let source = Arc::new(ConcurrentReader {
            // Observe all eight source reads before allowing any of them to finish.
            barrier: tokio::sync::Barrier::new(9),
            reads: AtomicUsize::new(0),
        });
        let reader = Arc::new(CachedFileReader::new(
            source.clone(),
            "snapshot-1",
            8 * size,
            cache.clone(),
        ));
        let reads = tokio::spawn(async move {
            let reads = (0..8).map(|i| {
                let reader = reader.clone();
                async move {
                    let data = reader.read(i * size..(i + 1) * size).await.unwrap();
                    assert_eq!(data.len(), size as usize);
                    assert!(data.iter().all(|byte| *byte == 42));
                }
            });
            futures::future::join_all(reads).await;
        });
        // Bound deadlock detection, not the subsequent 64 MiB of copying and cache I/O.
        tokio::time::timeout(std::time::Duration::from_secs(30), source.barrier.wait())
            .await
            .expect("all eight disjoint source reads must overlap");
        tokio::time::timeout(std::time::Duration::from_secs(30), reads)
            .await
            .expect("coalesced reads must finish after the source barrier is released")
            .unwrap();
        assert_eq!(source.reads.load(Ordering::SeqCst), 8);
        let _fills = cache
            .fill_slots
            .clone()
            .acquire_many_owned(8)
            .await
            .unwrap();
    }

    #[derive(Debug)]
    struct SlowCountingReader {
        data: Bytes,
        reads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl FileRead for SlowCountingReader {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            Ok(self.data.slice(range.start as usize..range.end as usize))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_fill_returns_before_publication_and_preserves_single_flight() {
        let directory = tempfile::tempdir().unwrap();
        let delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"abcdefgh"),
            reads: AtomicUsize::new(0),
        });
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: true,
                dir: Some(directory.path().to_path_buf()),
                namespace: "test".into(),
                max_size: Some(4096),
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let reader = CachedFileReader::new(delegate.clone(), "data.parquet", 8, cache.clone());
        let gate = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(
                directory
                    .path()
                    .join("paimon-shared-local-cache-v1/directory.lock"),
            )
            .unwrap();
        gate.lock().unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_millis(500), reader.read(0..4))
                .await
                .unwrap()
                .unwrap(),
            "abcd"
        );
        assert_eq!(cache.fill_slots.available_permits(), 7);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), reader.read(0..4))
                .await
                .is_err()
        );
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
        drop(gate);
        assert_eq!(reader.read(0..4).await.unwrap(), "abcd");
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
        let permits = cache
            .fill_slots
            .clone()
            .acquire_many_owned(8)
            .await
            .unwrap();
        assert!(cache.background_fill_slot().is_none());
        drop(permits);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn coalesced_shared_fill_preserves_single_flight() {
        let directory = tempfile::tempdir().unwrap();
        let delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"abcdefgh"),
            reads: AtomicUsize::new(0),
        });
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: true,
                dir: Some(directory.path().to_path_buf()),
                namespace: "test".into(),
                max_size: Some(4096),
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let reader = CachedFileReader::new(delegate.clone(), "data.parquet", 8, cache.clone());
        let gate = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(
                directory
                    .path()
                    .join("paimon-shared-local-cache-v1/directory.lock"),
            )
            .unwrap();
        gate.lock().unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_millis(500), reader.read(0..8))
                .await
                .unwrap()
                .unwrap(),
            "abcdefgh"
        );
        assert_eq!(cache.fill_slots.available_permits(), 6);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), reader.read(0..8))
                .await
                .is_err()
        );
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
        drop(gate);
        assert_eq!(reader.read(0..8).await.unwrap(), "abcdefgh");
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
        let permits = cache
            .fill_slots
            .clone()
            .acquire_many_owned(8)
            .await
            .unwrap();
        assert!(cache.background_fill_slot().is_none());
        drop(permits);
    }

    #[test]
    fn shared_fill_does_not_block_reads_on_another_runtime() {
        let directory = tempfile::tempdir().unwrap();
        let delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"abcdefgh"),
            reads: AtomicUsize::new(0),
        });
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: true,
                dir: Some(directory.path().to_path_buf()),
                namespace: "test".into(),
                max_size: Some(4096),
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let reader = CachedFileReader::new(delegate.clone(), "data.parquet", 8, cache);
        let first_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert_eq!(first_runtime.block_on(reader.read(0..4)).unwrap(), "abcd");

        // Keep the first runtime alive without driving its background tasks.
        let second_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let second = second_runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_millis(500), reader.read(0..4)).await
        });
        assert_eq!(
            second
                .expect("read must not wait for an idle runtime")
                .unwrap(),
            "abcd"
        );
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_cached_range_single_flight_reads_cold_block_once() {
        let delegate = Arc::new(SlowCountingReader {
            data: Bytes::from_static(b"abcdefgh"),
            reads: AtomicUsize::new(0),
        });
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: false,
                dir: None,
                namespace: "test".to_string(),
                max_size: None,
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let reader = CachedFileReader::new(
            delegate.clone(),
            "s3://bucket/table/snapshot/snapshot-1",
            8,
            cache,
        );

        let (first, second) = tokio::join!(reader.read(0..4), reader.read(0..4));

        assert_eq!(first.unwrap(), Bytes::from_static(b"abcd"));
        assert_eq!(second.unwrap(), Bytes::from_static(b"abcd"));
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_cached_range_single_flight_is_shared_across_cache_instances() {
        let directory = tempfile::tempdir().unwrap();
        let delegate = Arc::new(SlowCountingReader {
            data: Bytes::from_static(b"abcdefgh"),
            reads: AtomicUsize::new(0),
        });
        let config = || LocalCacheConfig {
            shared: false,
            dir: Some(directory.path().to_path_buf()),
            namespace: "test".to_string(),
            max_size: None,
            block_size: 4,
            whitelist: std::collections::HashSet::from([FileType::Meta]),
        };
        let first_reader = CachedFileReader::new(
            delegate.clone(),
            "s3://bucket/table/snapshot/snapshot-1",
            8,
            Arc::new(LocalCache::new(config()).unwrap()),
        );
        let second_reader = CachedFileReader::new(
            delegate.clone(),
            "s3://bucket/table/snapshot/snapshot-1",
            8,
            Arc::new(LocalCache::new(config()).unwrap()),
        );

        let (first, second) = tokio::join!(first_reader.read(0..4), second_reader.read(0..4));

        assert_eq!(first.unwrap(), Bytes::from_static(b"abcd"));
        assert_eq!(second.unwrap(), Bytes::from_static(b"abcd"));
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[derive(Debug)]
    struct BlockingReader {
        data: Bytes,
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl FileRead for BlockingReader {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(self.data.slice(range.start as usize..range.end as usize))
        }
    }

    #[tokio::test]
    async fn test_in_flight_miss_does_not_republish_after_invalidation() {
        let path = "s3://bucket/table/snapshot/snapshot-1";
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: false,
                dir: None,
                namespace: "test".to_string(),
                max_size: None,
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let old_reader = CachedFileReader::new(
            Arc::new(BlockingReader {
                data: Bytes::from_static(b"old!"),
                started: started.clone(),
                release: release.clone(),
            }),
            path,
            4,
            cache.clone(),
        );
        let old_load = tokio::spawn(async move { old_reader.read(0..4).await });

        started.notified().await;
        cache.invalidate_path(path).await.unwrap();
        release.notify_one();
        assert_eq!(
            old_load.await.unwrap().unwrap(),
            Bytes::from_static(b"old!")
        );

        let current_delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"new!"),
            reads: AtomicUsize::new(0),
        });
        let current_reader =
            CachedFileReader::new(current_delegate.clone(), path, 4, cache.clone());
        assert_eq!(
            current_reader.read(0..4).await.unwrap(),
            Bytes::from_static(b"new!")
        );
        assert_eq!(current_delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_in_flight_miss_cannot_republish_across_shared_cache_instances() {
        let directory = tempfile::tempdir().unwrap();
        let path = "s3://bucket/table/snapshot/snapshot-1";
        let cache_a = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: false,
                dir: Some(directory.path().to_path_buf()),
                namespace: "test".to_string(),
                max_size: None,
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let cache_b = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: false,
                dir: Some(directory.path().to_path_buf()),
                namespace: "test".to_string(),
                max_size: None,
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let old_reader = CachedFileReader::new(
            Arc::new(BlockingReader {
                data: Bytes::from_static(b"old!"),
                started: started.clone(),
                release: release.clone(),
            }),
            path,
            4,
            cache_a,
        );
        let old_load = tokio::spawn(async move { old_reader.read(0..4).await });

        started.notified().await;
        cache_b.invalidate_path(path).await.unwrap();
        release.notify_one();
        assert_eq!(
            old_load.await.unwrap().unwrap(),
            Bytes::from_static(b"old!")
        );

        let current_delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"new!"),
            reads: AtomicUsize::new(0),
        });
        let current_reader =
            CachedFileReader::new(current_delegate.clone(), path, 4, cache_b.clone());
        assert_eq!(
            current_reader.read(0..4).await.unwrap(),
            Bytes::from_static(b"new!")
        );
        assert_eq!(current_delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_prefix_invalidation_cannot_hit_old_block_while_waiting_on_sibling() {
        let directory = tempfile::tempdir().unwrap();
        let prefix = "s3://bucket/table/snapshot";
        let first_path = "s3://bucket/table/snapshot/snapshot-1";
        let observed_path = "s3://bucket/table/snapshot/snapshot-2";
        let blocked_path = "s3://bucket/table/snapshot/snapshot-3";
        let config = || LocalCacheConfig {
            shared: false,
            dir: Some(directory.path().to_path_buf()),
            namespace: "test".to_string(),
            max_size: None,
            block_size: 4,
            whitelist: std::collections::HashSet::from([FileType::Meta]),
        };
        let cache_a = Arc::new(LocalCache::new(config()).unwrap());
        let cache_b = Arc::new(LocalCache::new(config()).unwrap());
        let old_reader = CachedFileReader::new(
            Arc::new(CountingReader {
                data: Bytes::from_static(b"old!"),
                reads: AtomicUsize::new(0),
            }),
            first_path,
            4,
            cache_a.clone(),
        );
        assert_eq!(
            old_reader.read(0..4).await.unwrap(),
            Bytes::from_static(b"old!")
        );
        let warm_size_token = cache_a.read_token(first_path);
        cache_a.put_file_size(first_path, 4, &warm_size_token).await;
        drop(warm_size_token);
        drop(old_reader);

        let observed_token = cache_a.read_token(observed_path);
        let blocked_token = cache_a.read_token(blocked_path);
        let blocked_guard = blocked_token.publish_guard().await;
        let invalidating_cache = cache_b;
        let invalidation =
            tokio::spawn(async move { invalidating_cache.invalidate_prefix(prefix).await });
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while observed_token.is_current() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let current_delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"new!"),
            reads: AtomicUsize::new(0),
        });
        let current_reader =
            CachedFileReader::new(current_delegate.clone(), first_path, 4, cache_a.clone());
        let mut current_load = tokio::spawn(async move { current_reader.read(0..4).await });
        let size_cache = cache_a;
        let mut current_size = tokio::spawn(async move {
            let token = size_cache.read_token(first_path);
            size_cache.file_size(first_path, &token).await
        });

        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut current_load)
                .await
                .is_err(),
            "cache read completed before prefix invalidation removed the old block"
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut current_size)
                .await
                .is_err(),
            "file-size lookup completed before prefix invalidation removed the old entry"
        );
        drop(blocked_guard);
        invalidation.await.unwrap().unwrap();
        assert_eq!(
            current_load.await.unwrap().unwrap(),
            Bytes::from_static(b"new!")
        );
        assert_eq!(current_size.await.unwrap(), None);
        assert_eq!(current_delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_catalog_namespace_prevents_cross_catalog_cache_hits() {
        let directory = tempfile::tempdir().unwrap();
        let path = "s3://bucket/table/snapshot/snapshot-1";
        let mut first_options = Options::new();
        first_options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        first_options.set(
            CatalogOptions::LOCAL_CACHE_DIR,
            directory.path().to_string_lossy(),
        );
        first_options.set(CatalogOptions::URI, "https://catalog-a.example");
        let first_cache = create_local_cache(&first_options).unwrap().unwrap();
        let first_reader = CachedFileReader::new(
            Arc::new(CountingReader {
                data: Bytes::from_static(b"from"),
                reads: AtomicUsize::new(0),
            }),
            path,
            4,
            first_cache,
        );
        assert_eq!(
            first_reader.read(0..4).await.unwrap(),
            Bytes::from_static(b"from")
        );

        let mut second_options = first_options;
        second_options.set(CatalogOptions::URI, "https://catalog-b.example");
        let second_cache = create_local_cache(&second_options).unwrap().unwrap();
        let second_delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"new!"),
            reads: AtomicUsize::new(0),
        });
        let second_reader = CachedFileReader::new(second_delegate.clone(), path, 4, second_cache);

        assert_eq!(
            second_reader.read(0..4).await.unwrap(),
            Bytes::from_static(b"new!")
        );
        assert_eq!(second_delegate.reads.load(Ordering::SeqCst), 1);
    }

    #[derive(Debug)]
    struct BoundedReader {
        data: Bytes,
    }

    #[async_trait::async_trait]
    impl FileRead for BoundedReader {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            if range.end > self.data.len() as u64 {
                return Err(crate::Error::DataInvalid {
                    message: "range exceeds file size".to_string(),
                    source: None,
                });
            }
            if range.start > range.end {
                return Ok(Bytes::new());
            }
            Ok(self.data.slice(range.start as usize..range.end as usize))
        }
    }

    #[tokio::test]
    async fn test_cached_range_reader_preserves_delegate_boundary_semantics() {
        let directory = tempfile::tempdir().unwrap();
        let delegate = Arc::new(BoundedReader {
            data: Bytes::from_static(b"abcde"),
        });
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: false,
                dir: Some(directory.path().to_path_buf()),
                namespace: "test".to_string(),
                max_size: None,
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let reader = CachedFileReader::new(delegate, "snapshot-1", 5, cache);

        assert!(reader.read(3..8).await.is_err());
        let reversed_start = 4;
        let reversed_end = 3;
        assert_eq!(
            reader.read(reversed_start..reversed_end).await.unwrap(),
            Bytes::new()
        );
    }

    #[derive(Debug)]
    struct ShortReader;

    #[async_trait::async_trait]
    impl FileRead for ShortReader {
        async fn read(&self, _range: Range<u64>) -> crate::Result<Bytes> {
            Ok(Bytes::from_static(b"x"))
        }
    }

    #[tokio::test]
    async fn test_cached_reader_rejects_short_reads() {
        let directory = tempfile::tempdir().unwrap();
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: false,
                dir: Some(directory.path().to_path_buf()),
                namespace: "test".to_string(),
                max_size: None,
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let reader = CachedFileReader::new(Arc::new(ShortReader), "snapshot-1", 8, cache);

        assert!(reader.read(2..4).await.is_err());
        assert!(matches!(
            reader.read_full().await,
            Err(crate::Error::DataInvalid { .. })
        ));
    }

    #[tokio::test]
    async fn shared_full_reads_reuse_short_and_aligned_tails_across_reopens() {
        let directory = tempfile::tempdir().unwrap();
        let open_cache = || {
            Arc::new(
                LocalCache::new(LocalCacheConfig {
                    shared: true,
                    dir: Some(directory.path().to_path_buf()),
                    namespace: "test".into(),
                    max_size: Some(16 * 1024 * 1024),
                    block_size: 4,
                    whitelist: std::collections::HashSet::from([FileType::Meta]),
                })
                .unwrap(),
            )
        };
        let path = "manifest-1";
        for size in [4, 6, 8] {
            let delegate = Arc::new(CountingReader {
                data: Bytes::from_static(b"abcdefgh").slice(..size as usize),
                reads: AtomicUsize::new(0),
            });
            for hint in [size, size, size - 1, size + 1, size] {
                let reader = CachedFileReader::new(delegate.clone(), path, hint, open_cache());
                let bytes = reader
                    .read_full_with_hint(delegate.read(0..size))
                    .await
                    .unwrap();
                assert_eq!(bytes, delegate.data);
            }
            assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
            open_cache().invalidate_path(path).await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_cached_full_reader_loads_source_once_then_hits_blocks() {
        let delegate = Arc::new(CountingReader {
            data: Bytes::from_static(b"abcdefghijkl"),
            reads: AtomicUsize::new(0),
        });
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig {
                shared: false,
                dir: None,
                namespace: "test".to_string(),
                max_size: None,
                block_size: 4,
                whitelist: std::collections::HashSet::from([FileType::Meta]),
            })
            .unwrap(),
        );
        let reader = CachedFileReader::new(delegate.clone(), "snapshot-1", 12, cache.clone());

        assert_eq!(
            reader.read_full().await.unwrap(),
            Bytes::from_static(b"abcdefghijkl")
        );
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
        assert_eq!(
            reader.read_full().await.unwrap(),
            Bytes::from_static(b"abcdefghijkl")
        );
        assert_eq!(delegate.reads.load(Ordering::SeqCst), 1);
    }
}
