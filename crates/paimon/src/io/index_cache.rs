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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct IndexCacheBudget {
    pub(crate) metadata: usize,
    pub(crate) blocks: usize,
}

impl IndexCacheBudget {
    fn split(total: usize) -> Self {
        let metadata = total.div_ceil(10);
        Self {
            metadata,
            blocks: total - metadata,
        }
    }
}

/// One stable set of decoded caches for the lifetime of a catalog.
pub(crate) struct GlobalIndexCacheContext {
    pub(crate) btree: Arc<crate::btree::BTreeCache>,
    pub(crate) bitmap: Arc<crate::table::BitmapCache>,
    pub(crate) fm: Arc<crate::fm_index::FMIndexCache>,
}

impl GlobalIndexCacheContext {
    pub(crate) fn new(total: usize) -> Self {
        let quarter = total / 4;
        Self {
            btree: Arc::new(IndexCache::new(IndexCacheBudget::split(
                total - 2 * quarter,
            ))),
            bitmap: Arc::new(IndexCache::new(IndexCacheBudget::split(quarter))),
            fm: Arc::new(crate::fm_index::FMIndexCache::new(quarter)),
        }
    }
}

impl std::fmt::Debug for GlobalIndexCacheContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlobalIndexCacheContext")
            .field("btree", &self.btree.budget)
            .field("bitmap", &self.bitmap.budget)
            .field("fm", &self.fm.budget)
            .finish()
    }
}

pub(crate) struct IndexCache<M, B> {
    process_id: u32,
    pub(crate) budget: IndexCacheBudget,
    pub(crate) metadata: FileMetadataCache<Arc<str>, M>,
    pub(crate) blocks: FileMetadataCache<(Arc<str>, u64, usize), B>,
}

impl<M, B> IndexCache<M, B> {
    pub(crate) fn new(budget: IndexCacheBudget) -> Self {
        Self {
            process_id: std::process::id(),
            budget,
            metadata: FileMetadataCache::new(budget.metadata, usize::MAX),
            blocks: FileMetadataCache::new(budget.blocks, usize::MAX),
        }
    }

    pub(crate) fn context(self: &Arc<Self>) -> IndexReadContext<M, B> {
        IndexReadContext {
            catalog: Arc::clone(self),
            local: OnceLock::new(),
        }
    }
}

/// A keyed provider promises immutable objects. FileIO also tracks replacements
/// through its writers so a new object at the same path cannot hit an old block.
pub(crate) fn index_file_key(reader: &dyn FileRead, size: u64) -> Option<Arc<str>> {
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

pub(crate) struct IndexReadContext<M, B> {
    catalog: Arc<IndexCache<M, B>>,
    local: OnceLock<Arc<IndexCache<M, B>>>,
}

impl<M, B> IndexReadContext<M, B> {
    /// Only decoded file contents are shared. Manifest bounds, comparators,
    /// row offsets and storage handles belong to the current read.
    pub(crate) fn for_file(
        &self,
        reader: &dyn FileRead,
        size: u64,
    ) -> (Arc<IndexCache<M, B>>, Arc<str>) {
        if self.catalog.budget != IndexCacheBudget::default()
            && self.catalog.process_id == std::process::id()
        {
            if let Some(key) = index_file_key(reader, size) {
                return (Arc::clone(&self.catalog), key);
            }
        }
        // Unkeyed providers may resolve the same path differently on every open.
        // Keep block reuse within the reader and a single budget for the scan.
        let cache = self.local.get_or_init(|| {
            Arc::new(IndexCache::new(IndexCacheBudget {
                metadata: 0,
                blocks: self.catalog.budget.blocks,
            }))
        });
        let key = if self.catalog.budget.blocks == 0 {
            Arc::from("")
        } else {
            Arc::from(uuid::Uuid::new_v4().to_string())
        };
        (Arc::clone(cache), key)
    }
}
