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
pub(super) use row_ranges::{intersect_sorted_ranges, IndexRows};
pub(crate) use row_ranges::{
    search_limit_with_deleted_rows, unindexed_ranges_for_global_index_entries,
    unindexed_ranges_for_indexed_coverage, RowRangeIndex,
};

use super::global_index_types::{
    normalize_queryable_global_index_type, BITMAP_GLOBAL_INDEX_TYPE, BTREE_GLOBAL_INDEX_TYPE,
    FM_GLOBAL_INDEX_TYPE, FULL_TEXT_GLOBAL_INDEX_TYPE, MULTIVALUE_GLOBAL_INDEX_TYPE,
};
use crate::btree::{BTreeIndexMeta, BTreeIndexReader};
use crate::fm_index::{manifest_row_range, FMReadOptions};
use crate::io::index_cache::IndexReadContext;
use crate::io::FileIO;
use crate::spec::{
    DataField, DataType, Datum, FileKind, GlobalIndexSearchMode, IndexFileMeta, IndexManifestEntry,
    Predicate, PredicateOperator,
};
use crate::table::RowRange;
use crate::{Error, Result};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;

#[cfg(test)]
use std::sync::atomic::{
    AtomicBool as TestAtomicBool, AtomicUsize as TestAtomicUsize, Ordering as TestOrdering,
};

type BoxedCmp = Box<dyn Fn(&[u8], &[u8]) -> Result<Ordering> + Send + Sync>;

pub(super) struct IndexedPredicateMatches {
    pub(super) ranges: Vec<RowRange>,
    pub(super) indexed_coverage: Vec<RowRange>,
    pub(super) exact: bool,
    pub(super) candidate_ranges: Vec<RowRange>,
}

const DELETION_VECTORS_INDEX_TYPE: &str = "DELETION_VECTORS";

pub(super) fn normalize_scan_index_type(index_type: &str) -> Option<&'static str> {
    normalize_queryable_global_index_type(index_type).or_else(|| {
        index_type
            .eq_ignore_ascii_case(FULL_TEXT_GLOBAL_INDEX_TYPE)
            .then_some(FULL_TEXT_GLOBAL_INDEX_TYPE)
    })
}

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
    /// Only ordinary bounded batch scans defer expansion. Search prefilters
    /// need exactness metadata and always use the original range path.
    defer_bitmap_ranges: bool,
    /// Search prefilters follow Java's per-range reader budgets and exact string matches.
    search_ranges: Option<Vec<RowRange>>,
    /// Scan-scoped shard I/O budget shared by all indexed fields.
    query_semaphore: Arc<Semaphore>,
    btree_fallback_scan_max_size: i64,
    index_context: Arc<IndexReadContext>,
    bitmap_fallback_scan_max_size: i64,
    fm_read_options: FMReadOptions,
    field_read_options: HashMap<String, Arc<FieldReadOptions>>,
    verified_source: bool,
    historical_ltz: HashSet<i32>,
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
    /// Cache of opened BTree readers, keyed by resolved path.
    reader_cache: Mutex<HashMap<String, BTreeIndexReader<BoxedCmp>>>,
    /// Serialize use of each BTree reader across concurrent predicate branches.
    btree_file_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    #[cfg(test)]
    query_io_probe: Option<Arc<QueryIoProbe>>,
}

struct FieldReadOptions {
    btree_fallback: i64,
    bitmap_fallback: i64,
    fm_options: FMReadOptions,
}

/// Search prefilters evaluate single fields. Composite keys and ARRAY<ROW>
/// child indexes must also be excluded when computing their coverage.
pub(super) fn scalar_search_field_id(file: &IndexFileMeta, fields: &[DataField]) -> Option<i32> {
    let meta = file.global_index_meta.as_ref()?;
    (meta.extra_field_ids.as_ref().is_none_or(Vec::is_empty)
        && !is_array_row_multivalue(file, fields))
    .then_some(meta.index_field_id)
}

pub(super) fn is_array_row_multivalue(file: &IndexFileMeta, fields: &[DataField]) -> bool {
    if !file
        .index_type
        .eq_ignore_ascii_case(MULTIVALUE_GLOBAL_INDEX_TYPE)
    {
        return false;
    }
    let Some(meta) = &file.global_index_meta else {
        return false;
    };
    let ty = fields
        .iter()
        .find(|f| f.id() == meta.index_field_id)
        .map(DataField::data_type);
    matches!(ty, Some(DataType::Array(a)) if matches!(a.element_type(), DataType::Row(_)))
}

pub(super) fn sorted_file_meta(file_name: &str, bytes: &[u8]) -> Result<BTreeIndexMeta> {
    BTreeIndexMeta::deserialize(bytes).map_err(|error| Error::DataInvalid {
        message: format!("Invalid sorted global index metadata for file '{file_name}'"),
        source: Some(Box::new(error)),
    })
}

/// Multivalue files use the Bitmap reader but have their own fallback threshold.
fn apply_multivalue_options(map: &mut HashMap<String, String>) {
    if let Some(value) = map.get("multivalue-index.fallback-scan-max-size").cloned() {
        map.insert("bitmap-index.fallback-scan-max-size".into(), value);
    }
}

impl GlobalIndexScanner {
    #[cfg(test)]
    pub(super) fn test_index_context(&self) -> &IndexReadContext {
        &self.index_context
    }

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
        bitmap_fallback_scan_max_size: i64,
        index_entries: &[IndexManifestEntry],
        schema_fields: &[DataField],
        fm_read_options: FMReadOptions,
    ) -> Result<Option<Self>> {
        Self::create_with_context(
            file_io,
            table_path,
            global_index_thread_num,
            btree_fallback_scan_max_size,
            bitmap_fallback_scan_max_size,
            index_entries,
            schema_fields,
            fm_read_options,
            Arc::new(file_io.global_index_cache.context()),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn create_with_context(
        file_io: &FileIO,
        table_path: &str,
        global_index_thread_num: usize,
        btree_fallback_scan_max_size: i64,
        bitmap_fallback_scan_max_size: i64,
        index_entries: &[IndexManifestEntry],
        schema_fields: &[DataField],
        fm_read_options: FMReadOptions,
        index_context: Arc<IndexReadContext>,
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
            let Some(index_type) = normalize_scan_index_type(&entry.index_file.index_type) else {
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

            let kind = match index_type {
                BTREE_GLOBAL_INDEX_TYPE => GlobalIndexFileKind::BTree,
                BITMAP_GLOBAL_INDEX_TYPE => GlobalIndexFileKind::Bitmap,
                MULTIVALUE_GLOBAL_INDEX_TYPE => GlobalIndexFileKind::Multivalue,
                "rtree" => GlobalIndexFileKind::RTree,
                FM_GLOBAL_INDEX_TYPE => GlobalIndexFileKind::FM,
                FULL_TEXT_GLOBAL_INDEX_TYPE => GlobalIndexFileKind::FullText,
                _ => unreachable!("normalized queryable global index type"),
            };
            let parsed_meta = match (kind, global_meta.index_meta.as_deref()) {
                (GlobalIndexFileKind::FullText, bytes) => {
                    let options = bytes.and_then(crate::ftindex::build_options_json);
                    GlobalIndexEntryMeta::FullText(options)
                }
                (_, None) => {
                    return Err(Error::DataInvalid {
                        message: format!(
                            "Missing queryable global index metadata for file '{}'",
                            entry.index_file.file_name
                        ),
                        source: None,
                    });
                }
                (GlobalIndexFileKind::RTree, Some(_)) => {
                    let (meta, footer) = super::rtree_manifest::file_metadata(&entry.index_file)?;
                    GlobalIndexEntryMeta::RTree(meta, footer)
                }
                (GlobalIndexFileKind::FM, Some(index_meta)) => {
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
                        bytes: index_meta.to_vec(),
                        first_row_id,
                        row_count,
                    }
                }
                (_, Some(index_meta))
                    if is_array_row_multivalue(&entry.index_file, schema_fields) =>
                {
                    entry::array_row_meta(&entry.index_file.file_name, index_meta)?
                }
                (_, Some(index_meta)) => GlobalIndexEntryMeta::Sorted(sorted_file_meta(
                    &entry.index_file.file_name,
                    index_meta,
                )?),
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
            defer_bitmap_ranges: false,
            search_ranges: None,
            query_semaphore: Arc::new(Semaphore::new(global_index_thread_num)),
            btree_fallback_scan_max_size,
            index_context,
            bitmap_fallback_scan_max_size,
            fm_read_options,
            field_read_options: HashMap::new(),
            verified_source: false,
            historical_ltz: HashSet::new(),
            entries_by_field: entries_by_field.into_iter().collect(),
            composite_entries: composite_entries.into_iter().collect(),
            #[cfg(test)]
            coverage_by_field,
            schema_fields: schema_fields.to_vec(),
            reader_cache: Mutex::new(HashMap::new()),
            btree_file_locks: Mutex::new(HashMap::new()),
            #[cfg(test)]
            query_io_probe: None,
        }))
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
            let prefix = format!("{kind}-index.");
            defaults.extend(
                resolved
                    .into_iter()
                    .filter(|(key, _)| key.starts_with(&prefix)),
            );
            if kind == "multivalue" {
                apply_multivalue_options(&mut defaults);
            }
        }
        Ok(defaults)
    }

    /// Source-backed PK lookups check the physical file and reader zone
    /// before consulting their scanner. Row-ID indexes lack that provenance.
    pub(super) fn with_verified_source(mut self) -> Self {
        self.verified_source = true;
        self
    }

    pub(super) fn with_historical_ltz(mut self, fields: HashSet<i32>) -> Self {
        self.historical_ltz = fields;
        self
    }

    /// Resolve column-specific read settings once per profile.
    pub(super) fn with_field_options(
        mut self,
        options: &HashMap<String, String>,
        entries: &[IndexManifestEntry],
    ) -> Result<Self> {
        let mut resolved = HashMap::new();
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
                        apply_multivalue_options(&mut map);
                    }
                    let core = crate::spec::CoreOptions::new(&map);
                    let fm = if kind == "fm" {
                        crate::fm_index::FMOptions::from_options(&map)?.read
                    } else {
                        self.fm_read_options
                    };
                    let settings = Arc::new(FieldReadOptions {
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
                        fm_options: fm,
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

    fn entries_for_predicates<'a>(
        &self,
        entries: &'a [GlobalIndexEntry],
        predicates: &[(PredicateOperator, &[Datum], &DataType)],
    ) -> Vec<&'a GlobalIndexEntry> {
        // A search may have disjoint Bitmap and FM partitions.
        // Preferring FM globally would lose matches in the other partitions.
        if self.search_ranges.is_some() {
            predicates::compatible_entries(entries, predicates)
        } else {
            predicates::select_entries_for_predicates(entries, predicates)
        }
    }

    /// Search only probes scalar indexes overlapping its indexed splits.
    /// The input ranges are sorted and disjoint.
    pub(super) fn for_search_ranges(mut self, ranges: &[RowRange]) -> Self {
        self.search_ranges = Some(ranges.to_vec());
        for (_, entries) in &mut self.entries_by_field {
            entries.retain(|entry| {
                let i = ranges.partition_point(|r| r.to() < entry.row_range_start);
                ranges
                    .get(i)
                    .is_some_and(|r| r.from() <= entry.row_range_end)
            });
        }
        self.entries_by_field
            .retain(|(_, entries)| !entries.is_empty());
        self
    }

    /// Scalar candidates and Java's exactness contract for searches which rank
    /// rows before applying the row predicate. The third value lists the rows
    /// that are only candidates; the answer is exact for the rows a caller
    /// keeps only if `exact` is true and none of them fall in those ranges.
    pub(super) async fn matching_ranges_with_exactness(
        &self,
        predicate: &Predicate,
    ) -> Result<Option<(Vec<RowRange>, bool, Vec<RowRange>)>> {
        Ok(self
            .indexed_predicate_matches(predicate)
            .await?
            .map(|matches| (matches.ranges, matches.exact, matches.candidate_ranges)))
    }

    pub(super) async fn indexed_predicate_matches(
        &self,
        predicate: &Predicate,
    ) -> Result<Option<IndexedPredicateMatches>> {
        let Some(result) = self.evaluate(predicate).await? else {
            return Ok(None);
        };
        let exact = result.fully_evaluated
            && !result
                .string_candidates
                .iter()
                .any(|r| result.rows.intersects(r.from(), r.to()));
        Ok(Some(IndexedPredicateMatches {
            ranges: result.rows.ranges,
            indexed_coverage: result.indexed_coverage,
            exact,
            candidate_ranges: result.candidate_ranges,
        }))
    }

    /// Whether any leaf has partial predicate-compatible coverage, without opening index files.
    pub(super) fn has_partial_leaf_coverage(
        &self,
        predicate: &Predicate,
        search_mode: GlobalIndexSearchMode,
        next_row_id: Option<i64>,
        data_ranges: &[RowRange],
    ) -> bool {
        row_ranges::data_ranges_for_search_mode(search_mode, next_row_id, data_ranges)
            .map(crate::table::merge_row_ranges)
            .is_some_and(|ranges| self.has_partial_leaf_in_ranges(predicate, &ranges))
    }

    fn has_partial_leaf_in_ranges(&self, predicate: &Predicate, data_ranges: &[RowRange]) -> bool {
        match predicate {
            Predicate::And(children) | Predicate::Or(children) => children
                .iter()
                .any(|child| self.has_partial_leaf_in_ranges(child, data_ranges)),
            Predicate::Not(inner) => self.has_partial_leaf_in_ranges(inner, data_ranges),
            Predicate::Leaf {
                column,
                op,
                literals,
                data_type,
                ..
            } => {
                let Some((_, entries)) = self.indexed_leaf(column, *op, literals) else {
                    return false;
                };
                let selected =
                    self.entries_for_predicates(entries, &[(*op, literals.as_slice(), data_type)]);
                let covered = crate::table::merge_row_ranges(
                    selected
                        .into_iter()
                        .map(|entry| RowRange::new(entry.row_range_start, entry.row_range_end))
                        .collect(),
                );
                let gaps = super::source::exclude_row_ranges(data_ranges, &covered);
                !gaps.is_empty() && gaps != data_ranges
            }
            Predicate::NestedLeaf { .. } | Predicate::AlwaysTrue | Predicate::AlwaysFalse => false,
        }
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
            || !result.candidate_ranges.is_empty()
            || !super::source::exclude_row_ranges(required_coverage, &result.indexed_coverage)
                .is_empty()
        {
            return Ok(None);
        }
        Ok(Some(result.rows.ranges))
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
            .map(|result| result.rows.ranges))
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
    pub(crate) bitmap_fallback_scan_max_size: i64,
    pub(crate) fm_read_options: FMReadOptions,
    pub(crate) next_row_id: Option<i64>,
    pub(crate) data_ranges: &'a [RowRange],
}

#[cfg(test)]
pub(crate) async fn evaluate_global_index(
    evaluation: GlobalIndexEvaluation<'_>,
) -> Result<Option<Vec<RowRange>>> {
    Ok(
        evaluate_global_index_impl(evaluation, None, false, HashSet::new())
            .await?
            .map(|rows| rows.ranges),
    )
}

pub(super) enum ScalarSelection {
    Ranges(Vec<RowRange>),
    FileGroups(IndexRows),
}

pub(super) async fn evaluate_global_index_with_options(
    evaluation: GlobalIndexEvaluation<'_>,
    options: &HashMap<String, String>,
    limit: usize,
    historical_ltz: HashSet<i32>,
) -> Result<Option<ScalarSelection>> {
    let mode = evaluation.search_mode;
    let Some(rows) =
        evaluate_global_index_impl(evaluation, Some(options), limit > 0, historical_ltz).await?
    else {
        return Ok(None);
    };
    if limit == 0 {
        return Ok(Some(ScalarSelection::Ranges(rows.ranges)));
    }
    Ok(match rows.try_ranges(limit) {
        Some(ranges) => Some(ScalarSelection::Ranges(ranges)),
        // FAST candidates cannot safely prune groups outside index coverage.
        None if mode == GlobalIndexSearchMode::Fast => None,
        None => Some(ScalarSelection::FileGroups(rows)),
    })
}

async fn evaluate_global_index_impl(
    evaluation: GlobalIndexEvaluation<'_>,
    options: Option<&HashMap<String, String>>,
    defer_bitmap_ranges: bool,
    historical_ltz: HashSet<i32>,
) -> Result<Option<IndexRows>> {
    let mut scanner = match GlobalIndexScanner::create_with_fm_options(
        evaluation.file_io,
        evaluation.table_path,
        evaluation.global_index_thread_num,
        evaluation.btree_fallback_scan_max_size,
        evaluation.bitmap_fallback_scan_max_size,
        evaluation.index_entries,
        evaluation.schema_fields,
        evaluation.fm_read_options,
    )? {
        Some(s) => {
            if let Some(options) = options {
                s.with_field_options(options, evaluation.index_entries)?
            } else {
                s
            }
        }
        None => return Ok(None),
    }
    .with_historical_ltz(historical_ltz);
    scanner.defer_bitmap_ranges = defer_bitmap_ranges;
    let combined = Predicate::and(evaluation.predicates.to_vec());

    let scan_result = match scanner.evaluate(&combined).await? {
        Some(scan_result) => scan_result,
        None => return Ok(None),
    };
    let mut rows = scan_result.rows;
    rows.ranges.extend(unindexed_ranges_for_indexed_coverage(
        &scan_result.indexed_coverage,
        evaluation.search_mode,
        evaluation.next_row_id,
        evaluation.data_ranges,
    ));
    Ok(Some(rows.merged()))
}

#[cfg(test)]
mod cache_tests;
#[cfg(test)]
mod tests;
