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

/// All index families, directories and data blocks compete in one byte LRU.
pub(crate) struct GlobalIndexCacheContext {
    process_id: u32,
    pub(crate) entries: FileMetadataCache<IndexKey>,
    pub(crate) fm_page_loads: crate::fm_index::FMPageLoads,
}

impl GlobalIndexCacheContext {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self::with_sharing(max_bytes, false)
    }

    pub(super) fn with_sharing(max_bytes: usize, shared: bool) -> Self {
        Self {
            process_id: std::process::id(),
            entries: FileMetadataCache::with_sharing(max_bytes, shared),
            fm_page_loads: Default::default(),
        }
    }

    pub(crate) fn context(self: &Arc<Self>) -> IndexReadContext {
        IndexReadContext {
            catalog: Arc::clone(self),
            local: OnceLock::new(),
            fm_file_reads: tokio::sync::Semaphore::new(MAX_CONCURRENT_FM_FILE_READS),
        }
    }
}

impl std::fmt::Debug for GlobalIndexCacheContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlobalIndexCacheContext")
            .field("max_bytes", &self.entries.max_bytes())
            .finish()
    }
}

#[cfg(test)]
impl Default for GlobalIndexCacheContext {
    fn default() -> Self {
        Self::new(super::file_io::DEFAULT_GLOBAL_INDEX_CACHE_MAX_BYTES)
    }
}

pub(crate) struct IndexReadContext {
    catalog: Arc<GlobalIndexCacheContext>,
    local: OnceLock<Arc<GlobalIndexCacheContext>>,
    pub(crate) fm_file_reads: tokio::sync::Semaphore,
}

impl IndexReadContext {
    /// Only decoded file contents are shared. Manifest bounds, comparators,
    /// row offsets and storage handles belong to the current read.
    pub(crate) async fn for_file(
        &self,
        reader: &dyn FileRead,
        size: u64,
    ) -> crate::Result<(Arc<GlobalIndexCacheContext>, Arc<str>)> {
        let max_bytes = self.catalog.entries.max_bytes();
        if max_bytes > 0 && self.catalog.process_id == std::process::id() {
            if let Some(key) = reader.cache_key().filter(|key| !key.is_empty()) {
                // Authorize once per open, before using any directory or block.
                // A block can outlive its directory in the same LRU.
                if !self.catalog.entries.is_shared()
                    || reader.check_shared_metadata_access().await?
                {
                    let id = self.catalog.entries.file_id(reader, key);
                    return Ok((Arc::clone(&self.catalog), Arc::from(format!("{size}:{id}"))));
                }
            }
        }
        // Unkeyed providers may resolve the same path differently on every open.
        // Keep block reuse within the reader and a single budget for the scan.
        let cache = self
            .local
            .get_or_init(|| Arc::new(GlobalIndexCacheContext::new(max_bytes)));
        let key = if max_bytes == 0 {
            Arc::from("")
        } else {
            Arc::from(uuid::Uuid::new_v4().to_string())
        };
        Ok((Arc::clone(cache), key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fm_index::FMCacheKey;

    #[test]
    fn one_lru_spans_index_types_directories_and_blocks() {
        let weight = FileMetadataCache::<IndexKey>::entry_weight(0, 1024);
        let cache = GlobalIndexCacheContext::new(2 * weight);
        let entries = &cache.entries;
        let file = IndexKey::File(Arc::from("index"));
        let block = IndexKey::Block(Arc::from("index"), 0, 10);
        let fm = IndexKey::Fm(FMCacheKey::Partitions([1; 32]));
        // Different decoder types can read the same address without aliasing.
        entries.insert(file.clone(), Arc::new(10u32), 1024);
        entries.insert(file.clone(), Arc::new(20u64), 1024);
        assert_eq!(*entries.get::<u32>(file.clone()).unwrap(), 10);
        entries.insert(block.clone(), Arc::new(30u32), 1024);
        assert!(!entries.contains::<u64>(file.clone()));
        assert!(entries.contains::<u32>(file.clone()));
        entries.insert(fm.clone(), Arc::new(40u32), 1024);
        assert!(!entries.contains::<u32>(file));
        assert_eq!(entries.retained_bytes(), 2 * weight);
        assert!(entries.contains::<u32>(block));
        assert!(entries.contains::<u32>(fm.clone()));
        // A single family may occupy the entire budget.
        entries.insert(fm.clone(), Arc::new(50u32), 1024 + weight);
        assert_eq!(entries.retained_bytes(), 2 * weight);
        assert_eq!(*entries.get::<u32>(fm).unwrap(), 50);
    }
}
