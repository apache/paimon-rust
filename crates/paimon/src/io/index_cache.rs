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

//! Decoded global index metadata and blocks, optionally shared across catalogs.

use super::metadata_cache::FileMetadataCache;
use super::FileRead;
use std::sync::{Arc, OnceLock};

const MAX_CONCURRENT_FM_FILE_READS: usize = 8;

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum IndexKey {
    File(Arc<str>),
    Block(Arc<str>, u64, usize),
    Fm(crate::fm_index::FMCacheKey),
}

/// FM demand reads coalesce in the same scope as the decoded blocks.
pub(crate) struct IndexContentCache {
    pub(crate) entries: FileMetadataCache<IndexKey>,
    pub(crate) fm_page_loads: crate::fm_index::FMPageLoads,
}

impl IndexContentCache {
    pub(super) fn new(max_bytes: usize, shared: bool) -> Self {
        Self {
            entries: FileMetadataCache::with_sharing(max_bytes, shared),
            fm_page_loads: Default::default(),
        }
    }
}

/// Index families share the LRU within each pool. Loading data blocks cannot
/// evict the directories needed to locate them.
pub(crate) struct GlobalIndexCacheContext {
    process_id: u32,
    pub(crate) metadata: Arc<FileMetadataCache<IndexKey>>,
    pub(crate) content: Arc<IndexContentCache>,
}

impl GlobalIndexCacheContext {
    pub(crate) fn new(metadata_bytes: usize, content_bytes: usize) -> Self {
        Self::from_pools(
            Arc::new(FileMetadataCache::new(metadata_bytes)),
            Arc::new(IndexContentCache::new(content_bytes, false)),
        )
    }

    pub(super) fn from_pools(
        metadata: Arc<FileMetadataCache<IndexKey>>,
        content: Arc<IndexContentCache>,
    ) -> Self {
        Self {
            process_id: std::process::id(),
            metadata,
            content,
        }
    }

    pub(crate) fn context(self: &Arc<Self>) -> IndexReadContext {
        IndexReadContext {
            catalog: Arc::clone(self),
            local: OnceLock::new(),
            fm_file_reads: tokio::sync::Semaphore::new(MAX_CONCURRENT_FM_FILE_READS),
        }
    }

    pub(crate) fn for_key(&self, key: &str) -> IndexFileCache {
        let key = Arc::<str>::from(key);
        IndexFileCache {
            metadata: Arc::clone(&self.metadata),
            metadata_key: Arc::clone(&key),
            content: Arc::clone(&self.content),
            content_key: key,
        }
    }
}

impl std::fmt::Debug for GlobalIndexCacheContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlobalIndexCacheContext")
            .field("metadata_max_bytes", &self.metadata.max_bytes())
            .field("content_max_bytes", &self.content.entries.max_bytes())
            .finish()
    }
}

#[cfg(test)]
impl Default for GlobalIndexCacheContext {
    fn default() -> Self {
        Self::new(
            super::file_io::DEFAULT_GLOBAL_INDEX_METADATA_CACHE_MAX_BYTES,
            super::file_io::DEFAULT_GLOBAL_INDEX_CONTENT_CACHE_MAX_BYTES,
        )
    }
}

pub(crate) struct IndexFileCache {
    pub(crate) metadata: Arc<FileMetadataCache<IndexKey>>,
    pub(crate) metadata_key: Arc<str>,
    pub(crate) content: Arc<IndexContentCache>,
    pub(crate) content_key: Arc<str>,
}

pub(crate) struct IndexReadContext {
    catalog: Arc<GlobalIndexCacheContext>,
    local: OnceLock<GlobalIndexCacheContext>,
    pub(crate) fm_file_reads: tokio::sync::Semaphore,
}

impl IndexReadContext {
    /// Resolve identities independently. A catalog may share only one pool,
    /// and each pool tracks its own generations for replacement and eviction.
    pub(crate) fn for_file(&self, reader: &dyn FileRead, size: u64) -> IndexFileCache {
        let catalog = self.catalog.as_ref();
        let current_process = catalog.process_id == std::process::id();
        let resolve = |pool: &FileMetadataCache<IndexKey>| {
            if current_process {
                if pool.max_bytes() == 0 {
                    return (catalog, Arc::from(""));
                }
                if let Some(id) = pool.file_id(reader) {
                    return (catalog, Arc::from(format!("{size}:{id}")));
                }
            }
            // Keep unkeyed reads within the scan under the same capacity limits.
            let local = self.local.get_or_init(|| {
                GlobalIndexCacheContext::new(
                    catalog.metadata.max_bytes(),
                    catalog.content.entries.max_bytes(),
                )
            });
            (local, Arc::from(uuid::Uuid::new_v4().to_string()))
        };
        let (metadata, metadata_key) = resolve(&catalog.metadata);
        let (content, content_key) = resolve(&catalog.content.entries);
        IndexFileCache {
            metadata: Arc::clone(&metadata.metadata),
            metadata_key,
            content: Arc::clone(&content.content),
            content_key,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fm_index::FMCacheKey;

    #[test]
    fn eviction_is_independent_across_pools_and_shared_across_index_types() {
        let weight = FileMetadataCache::<IndexKey>::entry_weight(0, 1024);
        let cache = GlobalIndexCacheContext::new(weight, 2 * weight);
        let metadata = &cache.metadata;
        let content = &cache.content.entries;
        let file = IndexKey::File(Arc::from("index"));
        let block = IndexKey::Block(Arc::from("index"), 0, 10);
        let fm = IndexKey::Fm(FMCacheKey::Partitions([1; 32]));
        metadata.insert(file.clone(), Arc::new(10u32), 1024);
        // Different decoders can use the same address without aliasing.
        content.insert(block.clone(), Arc::new(20u32), 1024);
        content.insert(block.clone(), Arc::new(30u64), 1024);
        assert_eq!(*content.get::<u32>(block.clone()).unwrap(), 20);
        let other = IndexKey::Block(Arc::from("other"), 0, 10);
        content.insert(other, Arc::new(40u32), 1024);
        assert!(!content.contains::<u64>(block.clone()));
        assert!(metadata.contains::<u32>(file.clone()));
        metadata.insert(fm.clone(), Arc::new(50u32), 1024);
        assert!(!metadata.contains::<u32>(file));
        assert!(metadata.contains::<u32>(fm));
        assert!(content.contains::<u32>(block));
        assert_eq!(metadata.retained_bytes(), weight);
        assert_eq!(content.retained_bytes(), 2 * weight);
    }
}
