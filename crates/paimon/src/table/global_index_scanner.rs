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

//! Global index scanner: evaluates predicates against queryable global indexes
//! to produce row ID ranges for data evolution tables.
//!
//! Reference: [org.apache.paimon.index.GlobalIndexScanner](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/index/GlobalIndexScanner.java)

mod all_match;
mod composite;
mod deletion_vectors;
mod entry;
mod evaluator;
mod predicates;
mod query_plan;
mod reader;
mod row_ranges;

pub(crate) use deletion_vectors::deleted_row_ranges_for_data_evolution_dvs;
use entry::{validate_fm_file_sets, GlobalIndexEntry, GlobalIndexEntryMeta, GlobalIndexFileKind};
pub(super) use row_ranges::intersect_sorted_ranges;
pub(crate) use row_ranges::{
    search_limit_with_deleted_rows, unindexed_ranges_for_global_index_entries,
    unindexed_ranges_for_indexed_coverage, RowRangeIndex,
};

use super::global_index_types::{
    normalize_queryable_global_index_type, BITMAP_GLOBAL_INDEX_TYPE, BTREE_GLOBAL_INDEX_TYPE,
    FM_GLOBAL_INDEX_TYPE, MULTIVALUE_GLOBAL_INDEX_TYPE,
};
use crate::btree::{BTreeDataBlockCache, BTreeIndexMeta, BTreeIndexReader};
use crate::fm_index::{manifest_row_range, FMReadContext, FMReadOptions};
use crate::io::FileIO;
use crate::spec::{
    BTreeCacheBudget, DataField, DataType, FileKind, GlobalIndexSearchMode, IndexManifestEntry,
    Predicate,
};
use crate::table::RowRange;
use crate::{Error, Result};
use lru::LruCache;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;

#[cfg(test)]
use std::sync::atomic::{
    AtomicBool as TestAtomicBool, AtomicUsize as TestAtomicUsize, Ordering as TestOrdering,
};

type BoxedCmp = Box<dyn Fn(&[u8], &[u8]) -> Result<Ordering> + Send + Sync>;

type ReaderKey = (String, DataType);
type CachedReader = (BTreeIndexReader<BoxedCmp>, usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ReaderCacheVersion {
    pub(super) epoch: u64,
    pub(super) budget: BTreeCacheBudget,
}

impl ReaderCacheVersion {
    fn reader_limit(self) -> usize {
        self.budget.reader_bytes.unwrap_or(self.budget.data_bytes)
    }
}

/// Reuses immutable BTree index metadata between scans of a table handle.
/// Readers are exclusive while in use. A storage credential generation change
/// drops idle readers, and in-flight scans cannot return older readers.
pub(super) struct SharedBTreeReaderCache {
    state: Mutex<ReaderCacheState>,
}

struct ReaderCacheState {
    readers: LruCache<ReaderKey, CachedReader>,
    bytes: usize,
    version: Option<ReaderCacheVersion>,
    data_blocks: Option<Arc<BTreeDataBlockCache>>,
}

impl std::fmt::Debug for SharedBTreeReaderCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedBTreeReaderCache")
            .finish_non_exhaustive()
    }
}

impl SharedBTreeReaderCache {
    #[cfg(test)]
    pub(super) fn retained_bytes(&self) -> (usize, usize) {
        let state = self.state.lock().unwrap();
        (
            state.bytes,
            state
                .data_blocks
                .as_ref()
                .map_or(0, |blocks| blocks.retained_bytes()),
        )
    }

    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(ReaderCacheState {
                readers: LruCache::unbounded(),
                bytes: 0,
                version: None,
                data_blocks: None,
            }),
        }
    }

    // Select readers and blocks atomically: the same path can resolve to
    // different index contents after the storage credentials change.
    fn attach(&self, version: ReaderCacheVersion, blocks: &mut Arc<BTreeDataBlockCache>) {
        let mut state = self.state.lock().unwrap();
        if let Some(active) = state.version {
            if version.epoch < active.epoch {
                return;
            }
            if version == active {
                if let Some(cache) = &state.data_blocks {
                    *blocks = Arc::clone(cache);
                }
                return;
            }
        }
        // A table copy can change either pool even without a credential refresh.
        state.readers.clear();
        state.bytes = 0;
        state.version = Some(version);
        state.data_blocks = Some(Arc::clone(blocks));
    }

    fn take(
        &self,
        key: &ReaderKey,
        version: Option<ReaderCacheVersion>,
    ) -> Option<BTreeIndexReader<BoxedCmp>> {
        let mut state = self.state.lock().unwrap();
        if state.version != version {
            return None;
        }
        let (reader, weight) = state.readers.pop(key)?;
        state.bytes = state.bytes.saturating_sub(weight);
        state.update_shared_pool();
        Some(reader)
    }

    fn put(
        &self,
        key: ReaderKey,
        mut reader: BTreeIndexReader<BoxedCmp>,
        version: Option<ReaderCacheVersion>,
    ) {
        let max_bytes = version.map_or(usize::MAX, ReaderCacheVersion::reader_limit);
        let weight = reader.cache_weight().saturating_add(key.0.capacity());
        if weight > max_bytes {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if state.version != version {
            return;
        }
        if let Some(cache) = &state.data_blocks {
            reader.set_data_block_cache(Arc::clone(cache));
        }
        if let Some((_, old_weight)) = state.readers.pop(&key) {
            state.bytes = state.bytes.saturating_sub(old_weight);
        }
        state.bytes = state.bytes.saturating_add(weight);
        state.readers.put(key, (reader, weight));
        while state.bytes > max_bytes {
            let Some((_, (_, old_weight))) = state.readers.pop_lru() else {
                break;
            };
            state.bytes = state.bytes.saturating_sub(old_weight);
        }
        state.update_shared_pool();
    }
}

impl ReaderCacheState {
    fn update_shared_pool(&self) {
        if let (Some(version), Some(blocks)) = (self.version, &self.data_blocks) {
            if version.budget.reader_bytes.is_none() {
                blocks.reserve_reader_bytes(self.bytes);
            }
        }
    }
}

const DELETION_VECTORS_INDEX_TYPE: &str = "DELETION_VECTORS";

#[cfg(test)]
#[derive(Default)]
struct QueryIoProbe {
    active: TestAtomicUsize,
    peak: TestAtomicUsize,
    evaluate_futures: TestAtomicUsize,
    predicate_queries: TestAtomicUsize,
    range_queries: TestAtomicUsize,
    btree_opens: TestAtomicUsize,
    pause_on_enter: TestAtomicBool,
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[cfg(test)]
impl QueryIoProbe {
    async fn enter(&self) -> QueryIoProbeGuard<'_> {
        let current = self.active.fetch_add(1, TestOrdering::SeqCst) + 1;
        self.peak.fetch_max(current, TestOrdering::SeqCst);
        let guard = QueryIoProbeGuard { probe: self };
        if self.pause_on_enter.load(TestOrdering::SeqCst) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        tokio::task::yield_now().await;
        guard
    }

    fn peak(&self) -> usize {
        self.peak.load(TestOrdering::SeqCst)
    }
}

#[cfg(test)]
struct QueryIoProbeGuard<'a> {
    probe: &'a QueryIoProbe,
}

#[cfg(test)]
impl Drop for QueryIoProbeGuard<'_> {
    fn drop(&mut self) {
        self.probe.active.fetch_sub(1, TestOrdering::SeqCst);
    }
}

/// Evaluates global index predicates and returns matching row ranges.
///
/// The scanner filters index manifest entries for global index files,
/// uses type-specific metadata for file-level pruning, then reads matching
/// BTree, bitmap, multivalue, FM, or R-tree files to evaluate predicates and collect row IDs.
/// Opened BTreeIndexReaders are cached for reuse across evaluations.
pub(crate) struct GlobalIndexScanner {
    file_io: FileIO,
    table_path: String,
    global_index_thread_num: usize,
    /// Scan-scoped shard I/O budget shared by all indexed fields.
    query_semaphore: Arc<Semaphore>,
    btree_fallback_scan_max_size: i64,
    btree_data_block_cache: Arc<BTreeDataBlockCache>,
    btree_data_block_cache_size: usize,
    bitmap_fallback_scan_max_size: i64,
    fm_read_options: FMReadOptions,
    fm_read_context: Arc<FMReadContext>,
    rtree: Arc<crate::rtree::RTreeReadContext>,
    field_read_options: HashMap<String, Arc<FieldReadOptions>>,
    /// Global index entries grouped by field_id.
    entries_by_field: Vec<(i32, Vec<GlobalIndexEntry>)>,
    /// Composite BTree files grouped by the full ordered definition. These
    /// must never be passed to a scalar reader for their leading column.
    composite_entries: Vec<(Vec<i32>, Vec<GlobalIndexEntry>)>,
    /// Indexed row-id coverage grouped by field_id.
    #[cfg(test)]
    coverage_by_field: HashMap<i32, Vec<RowRange>>,
    /// Schema fields for field_id lookup.
    schema_fields: Vec<DataField>,
    /// Cache of opened BTree readers, keyed by resolved path and key type.
    reader_cache: Arc<SharedBTreeReaderCache>,
    reader_cache_version: Option<ReaderCacheVersion>,
    /// Serialize use of each BTree reader across concurrent predicate branches.
    btree_file_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    #[cfg(test)]
    query_io_probe: Option<Arc<QueryIoProbe>>,
}

struct FieldReadOptions {
    rtree: Option<Arc<crate::rtree::RTreeReadContext>>,
    btree_fallback: i64,
    bitmap_fallback: i64,
    btree_cache: Arc<BTreeDataBlockCache>,
    share_reader: bool,
    fm_options: FMReadOptions,
    fm_context: Arc<FMReadContext>,
}

impl GlobalIndexScanner {
    /// Create a scanner from index manifest entries.
    /// Returns `Ok(None)` if there are no global index entries.
    #[cfg(test)]
    pub(crate) fn create(
        file_io: &FileIO,
        table_path: &str,
        global_index_thread_num: usize,
        btree_fallback_scan_max_size: i64,
        bitmap_fallback_scan_max_size: i64,
        index_entries: &[IndexManifestEntry],
        schema_fields: &[DataField],
    ) -> Result<Option<Self>> {
        Self::create_with_fm_options(
            file_io,
            table_path,
            global_index_thread_num,
            btree_fallback_scan_max_size,
            128 * 1024 * 1024,
            bitmap_fallback_scan_max_size,
            index_entries,
            schema_fields,
            FMReadOptions::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn create_with_fm_options(
        file_io: &FileIO,
        table_path: &str,
        global_index_thread_num: usize,
        btree_fallback_scan_max_size: i64,
        btree_data_block_cache_size: usize,
        bitmap_fallback_scan_max_size: i64,
        index_entries: &[IndexManifestEntry],
        schema_fields: &[DataField],
        fm_read_options: FMReadOptions,
    ) -> Result<Option<Self>> {
        if global_index_thread_num == 0 {
            return Err(Error::DataInvalid {
                message: "Global index thread count must be greater than 0".to_string(),
                source: None,
            });
        }
        if global_index_thread_num > Semaphore::MAX_PERMITS {
            return Err(Error::DataInvalid {
                message: format!(
                    "Global index thread count must not exceed {}",
                    Semaphore::MAX_PERMITS
                ),
                source: None,
            });
        }
        let mut entries_by_field: std::collections::HashMap<i32, Vec<GlobalIndexEntry>> =
            std::collections::HashMap::new();
        let mut composite_entries: HashMap<Vec<i32>, Vec<GlobalIndexEntry>> = HashMap::new();
        #[cfg(test)]
        let mut coverage_by_field: HashMap<i32, Vec<RowRange>> = HashMap::new();

        for entry in index_entries {
            if entry.kind != FileKind::Add {
                continue;
            }
            let Some(index_type) =
                normalize_queryable_global_index_type(&entry.index_file.index_type)
            else {
                continue;
            };
            let global_meta =
                entry
                    .index_file
                    .global_index_meta
                    .as_ref()
                    .ok_or_else(|| Error::DataInvalid {
                        message: format!(
                            "Missing global index metadata for queryable index file '{}'",
                            entry.index_file.file_name
                        ),
                        source: None,
                    })?;

            let index_meta = global_meta
                .index_meta
                .as_ref()
                .ok_or_else(|| Error::DataInvalid {
                    message: format!(
                        "Missing queryable global index metadata for file '{}'",
                        entry.index_file.file_name
                    ),
                    source: None,
                })?;
            let kind = match index_type {
                BTREE_GLOBAL_INDEX_TYPE => GlobalIndexFileKind::BTree,
                BITMAP_GLOBAL_INDEX_TYPE => GlobalIndexFileKind::Bitmap,
                MULTIVALUE_GLOBAL_INDEX_TYPE => GlobalIndexFileKind::Multivalue,
                "rtree" => GlobalIndexFileKind::RTree,
                FM_GLOBAL_INDEX_TYPE => GlobalIndexFileKind::FM,
                _ => unreachable!("normalized queryable global index type"),
            };
            let parsed_meta = if kind == GlobalIndexFileKind::RTree {
                let (meta, footer) = super::rtree_manifest::file_metadata(&entry.index_file)?;
                GlobalIndexEntryMeta::RTree(meta, footer)
            } else if kind == GlobalIndexFileKind::FM {
                let (first_row_id, row_count) =
                    manifest_row_range(index_meta).map_err(|error| Error::DataInvalid {
                        message: format!(
                            "Invalid FM global index metadata for file '{}'",
                            entry.index_file.file_name
                        ),
                        source: Some(Box::new(error)),
                    })?;
                let manifest_row_count =
                    i64::try_from(row_count).map_err(|_| Error::DataInvalid {
                        message: format!(
                            "FM global index row count does not fit i64 for file '{}'",
                            entry.index_file.file_name
                        ),
                        source: None,
                    })?;
                if entry.index_file.row_count != manifest_row_count {
                    return Err(Error::DataInvalid {
                        message: format!(
                            "FM global index row count mismatch for file '{}': manifest={}, file={}",
                            entry.index_file.file_name, row_count, entry.index_file.row_count
                        ),
                        source: None,
                    });
                }
                GlobalIndexEntryMeta::FM {
                    bytes: index_meta.clone(),
                    first_row_id,
                    row_count,
                }
            } else {
                GlobalIndexEntryMeta::Sorted(BTreeIndexMeta::deserialize(index_meta).map_err(
                    |error| Error::DataInvalid {
                        message: format!(
                            "Invalid sorted global index metadata for file '{}'",
                            entry.index_file.file_name
                        ),
                        source: Some(Box::new(error)),
                    },
                )?)
            };

            let resolved = GlobalIndexEntry {
                file_name: entry.index_file.file_name.clone(),
                index_type: kind,
                file_size: entry.index_file.file_size,
                row_count: entry.index_file.row_count,
                row_range_start: global_meta.row_range_start,
                row_range_end: global_meta.row_range_end,
                external_path: entry.index_file.external_path.clone(),
                meta: parsed_meta,
            };

            if kind == GlobalIndexFileKind::BTree
                && global_meta
                    .extra_field_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.is_empty())
            {
                let mut ids = vec![global_meta.index_field_id];
                ids.extend(global_meta.extra_field_ids.as_ref().unwrap());
                composite_entries.entry(ids).or_default().push(resolved);
            } else {
                #[cfg(test)]
                coverage_by_field
                    .entry(global_meta.index_field_id)
                    .or_default()
                    .push(RowRange::new(
                        global_meta.row_range_start,
                        global_meta.row_range_end,
                    ));
                entries_by_field
                    .entry(global_meta.index_field_id)
                    .or_default()
                    .push(resolved);
            }
        }

        validate_fm_file_sets(&entries_by_field)?;

        if entries_by_field.is_empty() && composite_entries.is_empty() {
            return Ok(None);
        }

        Ok(Some(Self {
            file_io: file_io.clone(),
            table_path: table_path.trim_end_matches('/').to_string(),
            global_index_thread_num,
            query_semaphore: Arc::new(Semaphore::new(global_index_thread_num)),
            btree_fallback_scan_max_size,
            btree_data_block_cache: Arc::new(BTreeDataBlockCache::new(btree_data_block_cache_size)),
            btree_data_block_cache_size,
            bitmap_fallback_scan_max_size,
            fm_read_options,
            fm_read_context: Arc::new(FMReadContext::new(
                fm_read_options.cache_size,
                Arc::clone(&file_io.fm_index_cache),
            )),
            rtree: Arc::new(crate::rtree::RTreeReadContext::default()),
            field_read_options: HashMap::new(),
            entries_by_field: entries_by_field.into_iter().collect(),
            composite_entries: composite_entries.into_iter().collect(),
            #[cfg(test)]
            coverage_by_field,
            schema_fields: schema_fields.to_vec(),
            reader_cache: Arc::new(SharedBTreeReaderCache::new()),
            reader_cache_version: None,
            btree_file_locks: Mutex::new(HashMap::new()),
            #[cfg(test)]
            query_io_probe: None,
        }))
    }

    fn with_reader_cache(
        mut self,
        cache: Arc<SharedBTreeReaderCache>,
        version: ReaderCacheVersion,
    ) -> Self {
        cache.attach(version, &mut self.btree_data_block_cache);
        self.reader_cache = cache;
        self.reader_cache_version = Some(version);
        self
    }

    /// Bootstrap shared reader resources from effective field settings. An
    /// overridden invalid table default must not fail before field resolution.
    pub(super) fn read_defaults(
        options: &HashMap<String, String>,
        entries: &[IndexManifestEntry],
        fields: &[DataField],
    ) -> Result<HashMap<String, String>> {
        let mut defaults = options.clone();
        let mut kinds = HashSet::new();
        for entry in entries.iter().filter(|entry| entry.kind == FileKind::Add) {
            let Some(kind) = normalize_queryable_global_index_type(&entry.index_file.index_type)
            else {
                continue;
            };
            let Some(meta) = entry.index_file.global_index_meta.as_ref() else {
                continue;
            };
            let Some(field) = fields
                .iter()
                .find(|field| field.id() == meta.index_field_id)
            else {
                continue;
            };
            if !kinds.insert(kind) {
                continue;
            }
            let resolved =
                crate::spec::CoreOptions::new(options).global_index_options(kind, field.name())?;
            if kind == "multivalue" {
                if let Some(value) = resolved.get("multivalue-index.fallback-scan-max-size") {
                    defaults.insert("bitmap-index.fallback-scan-max-size".into(), value.clone());
                }
            }
            let prefix = format!("{kind}-index.");
            defaults.extend(
                resolved
                    .into_iter()
                    .filter(|(key, _)| key.starts_with(&prefix)),
            );
        }
        Ok(defaults)
    }

    /// Resolve each column/profile once, sharing equal-budget caches across columns and shards.
    pub(super) fn with_field_options(
        mut self,
        options: &HashMap<String, String>,
        entries: &[IndexManifestEntry],
    ) -> Result<Self> {
        let mut resolved = HashMap::new();
        let mut btree_caches = HashMap::from([(
            self.btree_data_block_cache_size,
            Arc::clone(&self.btree_data_block_cache),
        )]);
        let mut fm_contexts = HashMap::from([(
            self.fm_read_options.cache_size,
            Arc::clone(&self.fm_read_context),
        )]);
        for entry in entries.iter().filter(|entry| entry.kind == FileKind::Add) {
            let Some(kind) = normalize_queryable_global_index_type(&entry.index_file.index_type)
            else {
                continue;
            };
            let Some(meta) = entry.index_file.global_index_meta.as_ref() else {
                continue;
            };
            let Some(field) = self
                .schema_fields
                .iter()
                .find(|f| f.id() == meta.index_field_id)
            else {
                continue;
            };
            let keys = [
                format!("fields.{}.pk-{kind}.index.options", field.name()),
                format!("fields.{}.global-index.{kind}.index-options", field.name()),
                format!("fields.{}.index-options", field.name()),
            ];
            let key = (
                keys.iter()
                    .any(|key| options.contains_key(key))
                    .then_some(field.id()),
                kind,
            );
            let settings = match resolved.get(&key) {
                Some(settings) => Arc::clone(settings),
                None => {
                    let mut map = crate::spec::CoreOptions::new(options)
                        .global_index_options(kind, field.name())?;
                    if kind == "multivalue" {
                        if let Some(value) =
                            map.get("multivalue-index.fallback-scan-max-size").cloned()
                        {
                            map.insert("bitmap-index.fallback-scan-max-size".into(), value);
                        }
                    }
                    let core = crate::spec::CoreOptions::new(&map);
                    let fm = if kind == "fm" {
                        crate::fm_index::FMOptions::from_options(&map)?.read
                    } else {
                        self.fm_read_options
                    };
                    let budget = (kind == "btree")
                        .then(|| core.btree_index_cache_budget())
                        .transpose()?;
                    let settings = Arc::new(FieldReadOptions {
                        share_reader: self
                            .reader_cache_version
                            .is_none_or(|v| Some(v.budget) == budget),
                        rtree: (kind == "rtree")
                            .then(|| {
                                crate::rtree::RTreeReadContext::from_options(&map).map(Arc::new)
                            })
                            .transpose()?,
                        btree_fallback: if kind == "btree" {
                            core.btree_index_fallback_scan_max_size()?
                        } else {
                            self.btree_fallback_scan_max_size
                        },
                        bitmap_fallback: if matches!(kind, "bitmap" | "multivalue") {
                            core.bitmap_index_fallback_scan_max_size()?
                        } else {
                            self.bitmap_fallback_scan_max_size
                        },
                        btree_cache: if let Some(budget) = budget {
                            let size = budget.data_bytes;
                            Arc::clone(
                                btree_caches
                                    .entry(size)
                                    .or_insert_with(|| Arc::new(BTreeDataBlockCache::new(size))),
                            )
                        } else {
                            Arc::clone(&self.btree_data_block_cache)
                        },
                        fm_options: fm,
                        fm_context: Arc::clone(fm_contexts.entry(fm.cache_size).or_insert_with(
                            || {
                                Arc::new(FMReadContext::new(
                                    fm.cache_size,
                                    Arc::clone(&self.file_io.fm_index_cache),
                                ))
                            },
                        )),
                    });
                    resolved.insert(key, Arc::clone(&settings));
                    settings
                }
            };
            let path = super::index_file_path::IndexFileLocation::Global {
                table_path: &self.table_path,
            }
            .resolve(
                &entry.index_file.file_name,
                entry.index_file.external_path.as_deref(),
            );
            self.field_read_options.insert(path, settings);
        }
        Ok(self)
    }

    fn field_options(&self, entry: &GlobalIndexEntry) -> Option<&FieldReadOptions> {
        self.field_read_options
            .get(&entry.resolved_path(&self.table_path))
            .map(Arc::as_ref)
    }

    fn btree_fallback_limit(&self, entry: &GlobalIndexEntry) -> i64 {
        self.field_options(entry)
            .map_or(self.btree_fallback_scan_max_size, |s| s.btree_fallback)
    }

    fn btree_file_lock(&self, entry: &GlobalIndexEntry) -> Arc<tokio::sync::Mutex<()>> {
        let path = entry.resolved_path(&self.table_path);
        let mut locks = self.btree_file_locks.lock().unwrap();
        Arc::clone(
            locks
                .entry(path)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Scalar candidates and Java's exactness contract for searches which rank
    /// rows before applying the row predicate. The third value lists the rows
    /// that are only candidates; the answer is exact for the rows a caller
    /// keeps only if `exact` is true and none of them fall in those ranges.
    pub(super) async fn matching_ranges_with_exactness(
        &self,
        predicate: &Predicate,
    ) -> Result<Option<(Vec<RowRange>, bool, Vec<RowRange>)>> {
        let Some(result) = self.evaluate(predicate).await? else {
            return Ok(None);
        };
        let exact = result.fully_evaluated
            && self.is_exact_predicate(predicate, &result.evaluated_field_ids);
        Ok(Some((result.row_ranges, exact, result.candidate_ranges)))
    }

    /// Coverage of indexes which actually contributed to this evaluation.
    pub(super) async fn matching_indexed_coverage(
        &self,
        predicate: &Predicate,
    ) -> Result<Option<Vec<RowRange>>> {
        Ok(self
            .evaluate(predicate)
            .await?
            .map(|result| result.indexed_coverage))
    }

    /// An exact reusable answer must also cover every row the caller can read.
    pub(super) async fn matching_exact_ranges(
        &self,
        predicate: &Predicate,
        required_coverage: &[RowRange],
    ) -> Result<Option<Vec<RowRange>>> {
        let Some(result) = self.evaluate(predicate).await? else {
            return Ok(None);
        };
        if !result.fully_evaluated
            || !self.is_exact_predicate(predicate, &result.evaluated_field_ids)
            || !result.candidate_ranges.is_empty()
            || !super::source::exclude_row_ranges(required_coverage, &result.indexed_coverage)
                .is_empty()
        {
            return Ok(None);
        }
        Ok(Some(result.row_ranges))
    }

    fn is_exact_predicate(
        &self,
        predicate: &Predicate,
        evaluated_fields: &std::collections::HashSet<i32>,
    ) -> bool {
        use crate::spec::PredicateOperator;
        match predicate {
            Predicate::NestedLeaf { .. } => false,
            Predicate::Leaf { column, op, .. } => {
                predicates::is_sorted_global_index_supported_op(*op)
                    && !matches!(
                        op,
                        PredicateOperator::Contains
                            | PredicateOperator::EndsWith
                            | PredicateOperator::Like
                    )
                    && crate::table::find_field_id_by_name(&self.schema_fields, column)
                        .is_some_and(|id| evaluated_fields.contains(&id))
            }
            Predicate::And(children) | Predicate::Or(children) => children
                .iter()
                .all(|child| self.is_exact_predicate(child, evaluated_fields)),
            // The index evaluator declines NOT; its child's contributing
            // field IDs cannot prove that this conjunct was evaluated.
            Predicate::Not(_) | Predicate::AlwaysFalse => false,
            Predicate::AlwaysTrue => true,
        }
    }

    /// Matching positions without data-evolution's unindexed row-id extension.
    /// Source-backed PK indexes cover a validated immutable source group.
    pub(super) async fn matching_ranges(
        &self,
        predicate: &Predicate,
    ) -> Result<Option<Vec<RowRange>>> {
        Ok(self
            .evaluate(predicate)
            .await?
            .map(|result| result.row_ranges))
    }
}

/// Create a GlobalIndexScanner and evaluate predicates, returning row ranges.
/// This is the main entry point for the table scan integration.
///
/// Returns `None` if global index is not available or predicates can't be evaluated.
pub(crate) struct GlobalIndexEvaluation<'a> {
    pub(crate) file_io: &'a FileIO,
    pub(crate) table_path: &'a str,
    pub(crate) index_entries: &'a [IndexManifestEntry],
    pub(crate) predicates: &'a [Predicate],
    pub(crate) schema_fields: &'a [DataField],
    pub(crate) search_mode: GlobalIndexSearchMode,
    pub(crate) global_index_thread_num: usize,
    pub(crate) btree_fallback_scan_max_size: i64,
    pub(crate) btree_data_block_cache_size: usize,
    pub(crate) bitmap_fallback_scan_max_size: i64,
    pub(crate) fm_read_options: FMReadOptions,
    pub(crate) next_row_id: Option<i64>,
    pub(crate) data_ranges: &'a [RowRange],
}

#[cfg(test)]
pub(crate) async fn evaluate_global_index(
    evaluation: GlobalIndexEvaluation<'_>,
) -> Result<Option<Vec<RowRange>>> {
    evaluate_global_index_impl(evaluation, None, None).await
}

pub(crate) async fn evaluate_global_index_with_options(
    evaluation: GlobalIndexEvaluation<'_>,
    options: &HashMap<String, String>,
) -> Result<Option<Vec<RowRange>>> {
    evaluate_global_index_impl(evaluation, Some(options), None).await
}

pub(super) async fn evaluate_global_index_with_options_cached(
    evaluation: GlobalIndexEvaluation<'_>,
    options: &HashMap<String, String>,
    reader_cache: Arc<SharedBTreeReaderCache>,
    reader_cache_version: ReaderCacheVersion,
) -> Result<Option<Vec<RowRange>>> {
    evaluate_global_index_impl(
        evaluation,
        Some(options),
        Some((reader_cache, reader_cache_version)),
    )
    .await
}

async fn evaluate_global_index_impl(
    evaluation: GlobalIndexEvaluation<'_>,
    options: Option<&HashMap<String, String>>,
    reader_cache: Option<(Arc<SharedBTreeReaderCache>, ReaderCacheVersion)>,
) -> Result<Option<Vec<RowRange>>> {
    let scanner = match GlobalIndexScanner::create_with_fm_options(
        evaluation.file_io,
        evaluation.table_path,
        evaluation.global_index_thread_num,
        evaluation.btree_fallback_scan_max_size,
        evaluation.btree_data_block_cache_size,
        evaluation.bitmap_fallback_scan_max_size,
        evaluation.index_entries,
        evaluation.schema_fields,
        evaluation.fm_read_options,
    )? {
        Some(s) => {
            let scanner = if let Some((cache, version)) = reader_cache {
                s.with_reader_cache(cache, version)
            } else {
                s
            };
            if let Some(options) = options {
                scanner.with_field_options(options, evaluation.index_entries)?
            } else {
                scanner
            }
        }
        None => return Ok(None),
    };
    let combined = Predicate::and(evaluation.predicates.to_vec());

    let scan_result = match scanner.evaluate(&combined).await? {
        Some(scan_result) => scan_result,
        None => return Ok(None),
    };
    let mut row_ranges = scan_result.row_ranges;
    row_ranges.extend(unindexed_ranges_for_indexed_coverage(
        &scan_result.indexed_coverage,
        evaluation.search_mode,
        evaluation.next_row_id,
        evaluation.data_ranges,
    ));
    Ok(Some(super::merge_row_ranges(row_ranges)))
}

#[cfg(test)]
mod tests;
