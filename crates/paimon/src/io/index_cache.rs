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

//! Catalog-scoped caches for decoded global index metadata and blocks.

use super::metadata_cache::FileMetadataCache;
use super::{FileFormatMetadataCacheContext, FileRead};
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
        Self {
            process_id: std::process::id(),
            entries: FileMetadataCache::new(max_bytes),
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

/// A keyed provider promises immutable objects. FileIO also tracks replacements
/// through its writers so a new object at the same path cannot hit an old block.
fn index_file_key(reader: &dyn FileRead, size: u64) -> Option<Arc<str>> {
    let key = reader.cache_key().filter(|key| !key.is_empty())?;
    let identity = match reader
        .file_format_metadata_cache()
        .and_then(|context| context.downcast_ref::<FileFormatMetadataCacheContext>())
    {
        Some(context) => format!("{size}:id:{}", context.immutable_file_id(key)?),
        None => format!("{size}:key:{key}"),
    };
    Some(Arc::from(identity))
}

pub(crate) struct IndexReadContext {
    catalog: Arc<GlobalIndexCacheContext>,
    local: OnceLock<Arc<GlobalIndexCacheContext>>,
    pub(crate) fm_file_reads: tokio::sync::Semaphore,
}

impl IndexReadContext {
    /// Only decoded file contents are shared. Manifest bounds, comparators,
    /// row offsets and storage handles belong to the current read.
    pub(crate) fn for_file(
        &self,
        reader: &dyn FileRead,
        size: u64,
    ) -> (Arc<GlobalIndexCacheContext>, Arc<str>) {
        let max_bytes = self.catalog.entries.max_bytes();
        if max_bytes > 0 && self.catalog.process_id == std::process::id() {
            if let Some(key) = index_file_key(reader, size) {
                return (Arc::clone(&self.catalog), key);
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
        (Arc::clone(cache), key)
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
