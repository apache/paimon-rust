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

//! Full-text search builder for Paimon tables.
//!
//! Reference: [FullTextSearchBuilderImpl.java](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/table/source/FullTextSearchBuilderImpl.java)

use crate::full_text::{FullTextSearch, SearchResult};
use crate::io::FileIO;
use crate::spec::{
    CoreOptions, DataField, FileKind, GlobalIndexSearchMode, IndexFileMeta, IndexManifest,
    IndexManifestEntry, Predicate, ROW_ID_FIELD_NAME,
};
use crate::table::full_text_index_adapter::{search_full_text_file, search_full_text_index_top_k};
use crate::table::global_index_scanner::{
    deleted_row_ranges_for_data_evolution_dvs, unindexed_ranges_for_global_index_entries,
    RowRangeIndex,
};
use crate::table::index_file_path::IndexFileLocation;
use crate::table::pk_full_text_read::PrimaryKeyFullTextRead;
use crate::table::pk_full_text_scan::PrimaryKeyFullTextScan;
use crate::table::{
    find_field_id_by_name, merge_row_ranges, ArrowRecordBatchStream, RowRange, Table,
};
use arrow_array::{Array, Int64Array, LargeStringArray, RecordBatch, StringArray};
use futures::{StreamExt, TryStreamExt};
use paimon_ftindex_core::io::PosWriter;
use paimon_ftindex_core::{FullTextIndexConfig, FullTextIndexWriter};
use roaring::RoaringTreemap;
use serde_json::json;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

const FULL_TEXT_INDEX_TYPE: &str = "full-text";
mod execution;
mod filter;
mod read;
mod scan;
#[cfg(any(feature = "internal-api", test))]
pub(super) use execution::execute_search_task;
pub use read::FullTextRead;
pub use scan::{FullTextScan, FullTextScanPlan};

/// Builder for executing full-text search on a Paimon table.
///
/// Clones share configuration. Setters update every handle, and each execution
/// captures the current configuration before planning its sources.
///
/// Usage:
/// ```ignore
/// let result = table.new_full_text_search_builder()
///     .with_text_column("content")
///     .with_query_text("hello world")
///     .with_limit(10)
///     .execute()
///     .await?;
/// ```
///
/// Reference: `org.apache.paimon.table.source.FullTextSearchBuilder`
#[derive(Clone)]
pub struct FullTextSearchBuilder<'a> {
    table: Cow<'a, Table>,
    snapshot: Option<super::ReadSnapshot>,
    config: Arc<RwLock<FullTextSearchConfig>>,
}

#[derive(Clone, Default)]
struct FullTextSearchConfig {
    text_column: Option<String>,
    query_text: Option<String>,
    query_is_dsl: bool,
    limit: Option<usize>,
    include_row_ids: Option<RoaringTreemap>,
    row_range: Option<RowRange>,
    filter: Option<Predicate>,
}

impl<'a> FullTextSearchBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self {
            table: Cow::Borrowed(table),
            snapshot: None,
            config: Arc::new(RwLock::new(FullTextSearchConfig::default())),
        }
    }

    pub(crate) fn from_owned(table: Arc<Table>) -> FullTextSearchBuilder<'static> {
        FullTextSearchBuilder {
            table: Cow::Owned(table.as_ref().clone()),
            snapshot: None,
            config: Arc::new(RwLock::new(FullTextSearchConfig::default())),
        }
    }

    /// Own the table handle while preserving shared configuration with clones.
    pub fn into_owned(self) -> FullTextSearchBuilder<'static> {
        FullTextSearchBuilder {
            table: Cow::Owned(self.table.into_owned()),
            snapshot: self.snapshot,
            config: self.config,
        }
    }

    fn config_snapshot(&self) -> FullTextSearchConfig {
        self.config
            .read()
            .expect("full-text search configuration lock poisoned")
            .clone()
    }

    pub fn with_snapshot(&mut self, snapshot: Option<&crate::spec::Snapshot>) -> &mut Self {
        self.snapshot = Some(super::ReadSnapshot::new(snapshot));
        self
    }

    /// Set the text column to search.
    pub fn with_text_column(&mut self, name: &str) -> &mut Self {
        self.config.write().unwrap().text_column = Some(name.to_string());
        self
    }

    /// Set the query text to search for.
    pub fn with_query_text(&mut self, query: &str) -> &mut Self {
        let mut config = self.config.write().unwrap();
        config.query_text = Some(query.to_string());
        config.query_is_dsl = false;
        drop(config);
        self
    }

    /// Set candidate row IDs to include in the search.
    pub fn with_include_row_ids(&mut self, include_row_ids: RoaringTreemap) -> &mut Self {
        self.config.write().unwrap().include_row_ids = Some(include_row_ids);
        self
    }

    /// Restrict global row IDs to an inclusive interval before Top-K.
    /// Replaces the previous interval and intersects any explicit IDs and predicates.
    pub fn with_row_range(&mut self, range: RowRange) -> &mut Self {
        self.config.write().unwrap().row_range = Some(range);
        self
    }

    /// Set the top-k limit for results.
    pub fn with_limit(&mut self, limit: usize) -> &mut Self {
        self.config.write().unwrap().limit = Some(limit);
        self
    }

    /// Search one snapshot without materializing user columns. Results carry
    /// global row IDs or primary-key file positions and can be read later with
    /// [`crate::table::GlobalIndexResult::new_read_builder`].
    pub async fn execute(&self) -> crate::Result<crate::table::GlobalIndexResult> {
        let (scan, read) = self.new_scan_and_read()?;
        read.read(scan.scan().await?).await
    }

    /// Configure the queried field and query, matching Java withQuery.
    pub fn with_query(&mut self, field_name: &str, query: &str) -> &mut Self {
        let mut config = self.config.write().unwrap();
        config.text_column = Some(field_name.to_string());
        config.query_text = Some(query.to_string());
        config.query_is_dsl = true;
        drop(config);
        self
    }

    /// Exclude rows before Top-K. Partition conjuncts prune the manifest.
    /// On primary-key tables the reader evaluates other predicates against
    /// indexed data files, without requiring scalar indexes. Only visible
    /// matching positions compete for Top-K, with their original BM25 scores.
    pub fn with_filter(&mut self, filter: Predicate) -> &mut Self {
        super::vector_search_common::add_filter(&mut self.config.write().unwrap().filter, filter);
        self
    }

    pub fn with_partition_filter(&mut self, filter: Predicate) -> crate::Result<&mut Self> {
        super::partition_filter::validate_partition_filter(&self.table, &filter)?;
        Ok(self.with_filter(filter))
    }

    pub fn new_scan(&self) -> crate::Result<FullTextScan> {
        FullTextScan::new(&self.table, &self.config_snapshot(), self.snapshot.clone())
    }

    pub fn new_read(&self) -> crate::Result<FullTextRead> {
        FullTextRead::new(&self.table, &self.config_snapshot())
    }

    pub(crate) fn new_scan_and_read(&self) -> crate::Result<(FullTextScan, FullTextRead)> {
        let config = self.config_snapshot();
        let read = FullTextRead::new(&self.table, &config)?;
        let scan = FullTextScan::new(&self.table, &config, self.snapshot.clone())?;
        Ok((scan, read))
    }

    /// Run the full-text search and materialize the matching rows as Arrow batches,
    /// ordered best-score-first with a `__paimon_search_score` column appended (the
    /// internal `_PKEY_VECTOR_POSITION` column is never exposed).
    ///
    /// Only the primary-key full-text path can materialize rows: it produces
    /// physical `(data file, row position)` hits that a subsequent read turns into
    /// table rows. Dispatch mirrors Java `primaryKeyFullTextDefinition` — the PK
    /// path is taken only when data-evolution is DISABLED and the queried column is
    /// a configured `pk-full-text.index.columns` entry. The PK full-text read is
    /// FAST-mode only; `FULL`/`DETAIL` fail loud (no silent degrade). A query that
    /// does not resolve to the PK path also fails loud rather than silently
    /// returning nothing, since the append/data-evolution materialized read is not
    /// supported here.
    pub async fn execute_read(&self) -> crate::Result<ArrowRecordBatchStream> {
        // Fail closed: returns data outside `TableScan`/`TableRead`.
        let core = CoreOptions::new(self.table.schema().options());
        core.ensure_read_authorized()?;
        let config = self.config_snapshot();
        let text_column =
            config
                .text_column
                .as_deref()
                .ok_or_else(|| crate::Error::ConfigInvalid {
                    message: "Text column must be set via with_text_column()".to_string(),
                })?;

        if !resolves_to_pk_full_text_path(
            &core,
            text_column,
            !self.table.schema().primary_keys().is_empty(),
        ) {
            return Err(crate::Error::Unsupported {
                message: "materialized full-text read (execute_read) is only supported on the \
                          primary-key full-text path (data-evolution disabled and the column \
                          configured in pk-full-text.index.columns)"
                    .to_string(),
            });
        }

        let read = FullTextRead::new(&self.table, &config)?;
        let scan = FullTextScan::new(&self.table, &config, self.snapshot.clone())?;
        read.read(scan.scan().await?)
            .await?
            .new_read_builder()
            .read()
            .await
    }
}

/// Whether a query on `text_column` resolves to the primary-key full-text read
/// path. Mirrors Java `primaryKeyFullTextDefinition`: taken only when
/// data-evolution is DISABLED and the column is a configured
/// `pk-full-text.index.columns` entry (membership via the non-erroring accessor so
/// a malformed config cannot abort an unrelated append/DE query).
fn resolves_to_pk_full_text_path(
    core: &CoreOptions<'_>,
    text_column: &str,
    primary_key: bool,
) -> bool {
    primary_key
        && !core.data_evolution_enabled()
        && core
            .full_text_index_columns()
            .iter()
            .any(|c| c == text_column)
}

/// Evaluate a full-text search query against full-text indexes found in the index manifest.
struct FullTextSearchEvaluation<'a> {
    table: Option<&'a super::SnapshotRead>,
    file_io: &'a FileIO,
    table_path: &'a str,
    table_options: &'a HashMap<String, String>,
    schema_fields: &'a [DataField],
    next_row_id: Option<i64>,
    partition_filter: Option<&'a Predicate>,
    row_filter: Option<&'a Predicate>,
    row_range: Option<&'a RowRange>,
    source_splits: Option<&'a [crate::table::SearchScanSplit]>,
    allow_top_k: bool,
}

#[cfg(test)]
async fn evaluate_full_text_search(
    evaluation: FullTextSearchEvaluation<'_>,
    index_entries: &[IndexManifestEntry],
    search: &FullTextSearch,
) -> crate::Result<SearchResult> {
    evaluate_full_text_search_with_executor(evaluation, index_entries, search, None).await
}

async fn evaluate_full_text_search_with_executor(
    evaluation: FullTextSearchEvaluation<'_>,
    index_entries: &[IndexManifestEntry],
    search: &FullTextSearch,
    executor: Option<&dyn crate::table::SearchTaskExecutor>,
) -> crate::Result<SearchResult> {
    let table_path = evaluation.table_path.trim_end_matches('/');
    let core_options = CoreOptions::new(evaluation.table_options);
    let search_mode = core_options.full_text_index_search_mode()?;

    let field_id = match find_field_id_by_name(evaluation.schema_fields, &search.field_name) {
        Some(id) => id,
        None => return Ok(SearchResult::empty()),
    };

    // Collect full-text entries for the target field.
    let fulltext_entries: Vec<_> = index_entries
        .iter()
        .filter(|e| {
            e.kind == FileKind::Add
                && e.index_file.index_type == FULL_TEXT_INDEX_TYPE
                && e.index_file
                    .global_index_meta
                    .as_ref()
                    .is_some_and(|m| m.index_field_id == field_id)
        })
        .collect();
    let has_fulltext_entries = !fulltext_entries.is_empty();

    if !has_fulltext_entries && evaluation.source_splits.is_none() {
        return Ok(SearchResult::empty());
    }
    if evaluation
        .source_splits
        .is_some_and(|splits| splits.is_empty())
    {
        return Ok(SearchResult::empty());
    }

    let deleted_row_index = if core_options.deletion_vectors_enabled() {
        match evaluation.table {
            Some(table) => {
                let ranges = if evaluation.source_splits.is_some() {
                    super::search_scan_split::deleted_row_ranges_for_search_sources(table).await?
                } else {
                    deleted_row_ranges_for_data_evolution_dvs(table, index_entries).await?
                };
                (!ranges.is_empty()).then(|| RowRangeIndex::create(ranges))
            }
            None => None,
        }
    } else {
        None
    };

    let mut indexed_search = search.clone();
    if let Some(filter) = evaluation.row_filter {
        let matched = filter::matching_indexed_rows(
            &evaluation,
            index_entries,
            &fulltext_entries,
            filter,
            deleted_row_index.as_ref(),
        )
        .await?;
        indexed_search.include_row_ids = Some(filter::intersect_include(
            search.include_row_ids.as_ref(),
            matched,
        ));
    }
    if let (Some(_), Some(partition)) = (evaluation.source_splits, evaluation.partition_filter) {
        let table = evaluation.table.ok_or_else(|| crate::Error::DataInvalid {
            message: "Full-text partition filtering requires table context".into(),
            source: None,
        })?;
        let ranges = fulltext_entries
            .iter()
            .map(|entry| {
                let meta = entry.index_file.global_index_meta.as_ref().unwrap();
                RowRange::new(meta.row_range_start, meta.row_range_end)
            })
            .collect();
        let matched = super::search_scan_split::partition_row_ids_for_search_sources(
            table, partition, ranges,
        )
        .await?;
        indexed_search.include_row_ids = Some(filter::intersect_include(
            indexed_search.include_row_ids.as_ref(),
            matched,
        ));
    }
    let mut merged = SearchResult::empty();
    if !fulltext_entries.is_empty() {
        let mut plans = plan_full_text_index_searches(
            fulltext_entries,
            indexed_search.include_row_ids.as_ref(),
        )?;
        // Keep the range as two bounds. Expanding a global interval into a
        // bitmap can be arbitrarily expensive on sparse row-ID spaces.
        if let Some(range) = evaluation.row_range {
            plans.retain(|plan| {
                // The planner has already validated the metadata and bounds.
                let meta = plan.entry.index_file.global_index_meta.as_ref().unwrap();
                range.overlaps_inclusive(meta.row_range_start, meta.row_range_end)
            });
        }
        // Raw fallback can replace indexed hits, and deletion vectors are applied
        // after the shard searches. Those paths require exhaustive candidates.
        if evaluation.allow_top_k
            && search_mode == GlobalIndexSearchMode::Fast
            && deleted_row_index.is_none()
            && !core_options.deletion_vectors_enabled()
            && evaluation.source_splits.is_none_or(|splits| {
                splits
                    .iter()
                    .all(|split| !matches!(split, crate::table::SearchScanSplit::Raw { .. }))
            })
            && disjoint_full_text_ranges(&plans)
        {
            // Only a partially covered shard can lose its best hits to the
            // row-range filter applied after merging.
            for plan in &mut plans {
                if evaluation.row_range.is_none_or(|range| {
                    let meta = plan.entry.index_file.global_index_meta.as_ref().unwrap();
                    range.from() <= meta.row_range_start && range.to() >= meta.row_range_end
                }) {
                    plan.top_k = Some(search.limit);
                }
            }
        }
        // A STRING cast from legacy ORC LTZ can have different terms in each
        // reader zone. Use the planned shards for coverage (including FAST),
        // but rebuild their documents from the visible text. Keep each shard's
        // scoring corpus and the same row filters as the indexed search.
        let read_visible_text = match evaluation.table {
            Some(table) if !plans.is_empty() && table.schema().id() > 0 => {
                super::global_index_search_filter::historical_ltz_keys(
                    table,
                    HashSet::from([field_id]),
                )
                .await
                .contains(&field_id)
            }
            _ => false,
        };
        let results = if read_visible_text {
            let mut results = Vec::with_capacity(plans.len());
            for plan in plans {
                let meta = plan.entry.index_file.global_index_meta.as_ref().unwrap();
                let range = RowRange::new(meta.row_range_start, meta.row_range_end);
                // Build overrides belong to each shard and can differ from
                // the current table defaults, even when the zone is unchanged.
                let options = meta
                    .index_meta
                    .as_deref()
                    .map(full_text_shard_options)
                    .transpose()?;
                results.push(
                    search_visible_rows(
                        &evaluation,
                        &indexed_search,
                        &[range],
                        options.as_ref().unwrap_or(evaluation.table_options),
                        executor,
                    )
                    .await?,
                );
            }
            results
        } else if let Some(executor) = executor {
            let table = evaluation.table.ok_or_else(|| crate::Error::DataInvalid {
                message: "Scheduled full-text search requires table context".into(),
                source: None,
            })?;
            execution::search_indexes(table, plans, &search.query_text, executor).await?
        } else {
            let results = plans
                .into_iter()
                .map(|plan| {
                    let entry = plan.entry;
                    let global_meta = entry.index_file.global_index_meta.as_ref().unwrap();
                    let path = IndexFileLocation::Global { table_path }.resolve(
                        &entry.index_file.file_name,
                        entry.index_file.external_path.as_deref(),
                    );
                    let file_name = entry.index_file.file_name.clone();
                    let query_text = search.query_text.clone();
                    let local_filter = plan.local_filter;
                    let row_range_start = global_meta.row_range_start;
                    let row_range_end = global_meta.row_range_end;
                    // The native engine evaluates the complete query before selecting hits.
                    let limit = candidate_limit(row_range_start, row_range_end)?;
                    Ok::<_, crate::Error>(async move {
                        let input = evaluation.file_io.new_input(&path)?;
                        let reader = Box::new(input.reader().await?);
                        let result = search_full_text_index_top_k(
                            reader,
                            file_name,
                            query_text,
                            limit,
                            local_filter,
                            plan.top_k,
                        )
                        .await?;
                        Ok::<_, crate::Error>(
                            search_result_from_core(result)?.offset(row_range_start),
                        )
                    })
                })
                .collect::<crate::Result<Vec<_>>>()?
                .into_iter();
            futures::stream::iter(results)
                .buffered(core_options.global_index_thread_num()?)
                .try_collect::<Vec<_>>()
                .await?
        };
        for r in &results {
            merged = merged.or(r);
        }
    }

    if evaluation.source_splits.is_some()
        || search_mode != GlobalIndexSearchMode::Fast && has_fulltext_entries
    {
        let detail_ranges = if evaluation.source_splits.is_none()
            && search_mode == GlobalIndexSearchMode::Detail
        {
            let table = evaluation.table.ok_or_else(|| crate::Error::DataInvalid {
                message: "Full-text raw search in detail mode requires table context".to_string(),
                source: None,
            })?;
            detail_data_ranges_for_table(table, evaluation.partition_filter).await?
        } else {
            Vec::new()
        };
        let field_ids = HashSet::from([field_id]);
        let raw_ranges = if let Some(splits) = evaluation.source_splits {
            merge_row_ranges(
                splits
                    .iter()
                    .flat_map(|split| match split {
                        crate::table::SearchScanSplit::Raw { row_ranges, .. } => row_ranges.clone(),
                        _ => vec![],
                    })
                    .collect(),
            )
        } else {
            unindexed_ranges_for_global_index_entries(
                index_entries,
                &field_ids,
                search_mode,
                evaluation.next_row_id,
                &detail_ranges,
                is_full_text_index_file,
            )
        };
        if !raw_ranges.is_empty() {
            let mut raw_search = search.clone();
            if let Some(filter) = evaluation.row_filter {
                let matched =
                    filter::matching_rows(&evaluation, filter, raw_ranges.clone()).await?;
                raw_search.include_row_ids = Some(filter::intersect_include(
                    search.include_row_ids.as_ref(),
                    matched,
                ));
            }
            let raw_result = search_visible_rows(
                &evaluation,
                &raw_search,
                &raw_ranges,
                evaluation.table_options,
                executor,
            )
            .await?;
            merged = merged.without_row_ranges(&raw_ranges)?;
            merged = merged.or(&raw_result);
        }
    }

    Ok(merged
        // Keep the original raw corpus for BM25 statistics, then restrict both
        // raw and indexed hits before selecting the final top K.
        .filter_row_ids(evaluation.row_range, deleted_row_index.as_ref())?
        .top_k(search.limit))
}

struct FullTextIndexSearchPlan {
    entry: IndexManifestEntry,
    local_filter: Option<RoaringTreemap>,
    top_k: Option<usize>,
}

/// The index manifest stores the effective native options without the
/// full-text prefix. Reuse the raw search's option format for local and
/// scheduled execution. Even an empty stored map selects the build defaults.
fn full_text_shard_options(bytes: &[u8]) -> crate::Result<HashMap<String, String>> {
    let native: HashMap<String, String> =
        serde_json::from_slice(bytes).map_err(|error| crate::Error::DataInvalid {
            message: "Invalid full-text build options in index metadata".into(),
            source: Some(Box::new(error)),
        })?;
    Ok(native
        .into_iter()
        .map(|(key, value)| (format!("full-text.{key}"), value))
        .collect())
}

async fn search_visible_rows(
    evaluation: &FullTextSearchEvaluation<'_>,
    search: &FullTextSearch,
    ranges: &[RowRange],
    options: &HashMap<String, String>,
    executor: Option<&dyn crate::table::SearchTaskExecutor>,
) -> crate::Result<SearchResult> {
    let table = evaluation.table.ok_or_else(|| crate::Error::DataInvalid {
        message: "Full-text raw search requires table context".to_string(),
        source: None,
    })?;
    if let Some(executor) = executor {
        execution::search_raw_rows(
            table,
            search,
            ranges,
            options,
            evaluation.partition_filter,
            executor,
        )
        .await
    } else {
        read_raw_full_text_search_filtered(
            table,
            search,
            ranges,
            options,
            evaluation.partition_filter,
        )
        .await
    }
}

fn disjoint_full_text_ranges(plans: &[FullTextIndexSearchPlan]) -> bool {
    let mut ranges = plans
        .iter()
        .filter_map(|plan| plan.entry.index_file.global_index_meta.as_ref())
        .map(|meta| (meta.row_range_start, meta.row_range_end))
        .collect::<Vec<_>>();
    ranges.sort_unstable();
    ranges.windows(2).all(|pair| pair[0].1 < pair[1].0)
}

fn plan_full_text_index_searches(
    entries: Vec<&IndexManifestEntry>,
    include_row_ids: Option<&RoaringTreemap>,
) -> crate::Result<Vec<FullTextIndexSearchPlan>> {
    let mut ranges = Vec::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let meta = entry.index_file.global_index_meta.as_ref().ok_or_else(|| {
            crate::Error::DataInvalid {
                message: format!(
                    "Full-text index '{}' is missing global index metadata",
                    entry.index_file.file_name
                ),
                source: None,
            }
        })?;
        if meta.row_range_start < 0 || meta.row_range_end < meta.row_range_start {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Invalid full-text row range [{}, {}] for '{}'",
                    meta.row_range_start, meta.row_range_end, entry.index_file.file_name
                ),
                source: None,
            });
        }
        ranges.push((
            meta.row_range_start as u64,
            meta.row_range_end as u64,
            index,
        ));
    }
    ranges.sort_unstable_by_key(|(start, _, _)| *start);

    let Some(include_row_ids) = include_row_ids else {
        return Ok(entries
            .into_iter()
            .map(|entry| FullTextIndexSearchPlan {
                entry: entry.clone(),
                local_filter: None,
                top_k: None,
            })
            .collect());
    };

    let mut local_filters = (0..entries.len())
        .map(|_| RoaringTreemap::new())
        .collect::<Vec<_>>();
    let mut active = Vec::<usize>::new();
    let mut next_range = 0usize;
    for row_id in include_row_ids.iter() {
        while next_range < ranges.len() && ranges[next_range].0 <= row_id {
            active.push(next_range);
            next_range += 1;
        }
        active.retain(|range_index| ranges[*range_index].1 >= row_id);
        for range_index in &active {
            let (start, _, original_index) = ranges[*range_index];
            local_filters[original_index].insert(row_id - start);
        }
        if next_range == ranges.len() && active.is_empty() {
            break;
        }
    }

    let mut plans = Vec::with_capacity(entries.len());
    for (entry, local_filter) in entries.into_iter().zip(local_filters) {
        if local_filter.is_empty() {
            continue;
        }
        plans.push(FullTextIndexSearchPlan {
            entry: entry.clone(),
            local_filter: Some(local_filter),
            top_k: None,
        });
    }
    Ok(plans)
}

fn is_full_text_index_file(index_file: &IndexFileMeta) -> bool {
    index_file.index_type == FULL_TEXT_INDEX_TYPE
}

async fn detail_data_ranges_for_table(
    table: &super::SnapshotRead,
    partition_filter: Option<&Predicate>,
) -> crate::Result<Vec<RowRange>> {
    let mut builder = table.new_read_builder();
    if let Some(filter) = partition_filter {
        builder.with_filter(filter.clone());
    }
    let plan = builder.new_scan().with_scan_all_files().plan().await?;
    let mut ranges = Vec::new();
    for split in plan.splits() {
        for file in split.data_files() {
            if let Some((from, to)) = file.row_id_range() {
                ranges.push(RowRange::new(from, to));
            }
        }
    }
    Ok(merge_row_ranges(ranges))
}

#[cfg(test)]
async fn read_raw_full_text_search(
    table: &super::SnapshotRead,
    search: &FullTextSearch,
    raw_ranges: &[RowRange],
    table_options: &HashMap<String, String>,
) -> crate::Result<SearchResult> {
    read_raw_full_text_search_filtered(table, search, raw_ranges, table_options, None).await
}

async fn read_raw_full_text_search_filtered(
    table: &super::SnapshotRead,
    search: &FullTextSearch,
    raw_ranges: &[RowRange],
    table_options: &HashMap<String, String>,
    partition_filter: Option<&Predicate>,
) -> crate::Result<SearchResult> {
    if raw_ranges.is_empty() {
        return Ok(SearchResult::empty());
    }
    let splits = plan_raw_full_text_splits(table, search, raw_ranges, partition_filter).await?;
    read_raw_full_text_splits(
        table,
        search,
        raw_ranges,
        table_options,
        &splits,
        partition_filter,
    )
    .await
}

async fn plan_raw_full_text_splits(
    table: &super::SnapshotRead,
    search: &FullTextSearch,
    raw_ranges: &[RowRange],
    partition_filter: Option<&Predicate>,
) -> crate::Result<Vec<crate::table::DataSplit>> {
    let mut read_builder = table.new_read_builder();
    read_builder
        .with_projection(&[search.field_name.as_str(), ROW_ID_FIELD_NAME])?
        .with_row_ranges(merge_row_ranges(raw_ranges.to_vec()));
    if let Some(filter) = partition_filter {
        read_builder.with_filter(filter.clone());
    }
    Ok(read_builder.new_scan().plan().await?.splits().to_vec())
}

async fn read_raw_full_text_splits(
    table: &super::SnapshotRead,
    search: &FullTextSearch,
    raw_ranges: &[RowRange],
    table_options: &HashMap<String, String>,
    splits: &[crate::table::DataSplit],
    partition_filter: Option<&Predicate>,
) -> crate::Result<SearchResult> {
    if raw_ranges.is_empty() || splits.is_empty() {
        return Ok(SearchResult::empty());
    }
    let raw_ranges = merge_row_ranges(raw_ranges.to_vec());
    let row_range_start = raw_ranges.first().map(RowRange::from).unwrap_or(0);
    let row_range_end = raw_ranges
        .last()
        .map(RowRange::to)
        .unwrap_or(row_range_start);

    let mut read_builder = table.new_read_builder();
    read_builder
        .with_projection(&[search.field_name.as_str(), ROW_ID_FIELD_NAME])?
        .with_row_ranges(raw_ranges);
    if let Some(filter) = partition_filter {
        read_builder.with_filter(filter.clone());
    }
    let read = read_builder.new_read()?;
    let mut stream = read.to_arrow(splits)?;

    let config = raw_full_text_config(table_options, &search.field_name)?;
    let mut writer = tokio::task::spawn_blocking(move || {
        FullTextIndexWriter::new(config).map_err(full_text_error)
    })
    .await
    .map_err(raw_index_task_error)??;
    let mut document_count = 0usize;
    while let Some(batch) = stream.try_next().await? {
        let documents = raw_full_text_batch_documents(&batch, search, row_range_start)?;
        document_count += documents.len();
        writer = tokio::task::spawn_blocking(move || {
            for (row_id, text) in documents {
                writer.add_document(row_id, text).map_err(full_text_error)?;
            }
            Ok::<_, crate::Error>(writer)
        })
        .await
        .map_err(raw_index_task_error)??;
    }

    if document_count == 0 {
        return Ok(SearchResult::empty());
    }
    let temporary_index = tokio::task::spawn_blocking(move || {
        let mut temporary_index =
            tempfile::NamedTempFile::new().map_err(|error| crate::Error::UnexpectedError {
                message: format!("Failed to create temporary full-text index: {error}"),
                source: None,
            })?;
        writer
            .write(&mut PosWriter::new(temporary_index.as_file_mut()))
            .map_err(full_text_error)?;
        temporary_index.as_file_mut().sync_all().map_err(|error| {
            crate::Error::UnexpectedError {
                message: format!("Failed to flush temporary full-text index: {error}"),
                source: None,
            }
        })?;
        Ok::<_, crate::Error>(temporary_index)
    })
    .await
    .map_err(raw_index_task_error)??;
    let index_file = temporary_index
        .reopen()
        .map_err(|error| crate::Error::UnexpectedError {
            message: format!("Failed to reopen temporary full-text index: {error}"),
            source: None,
        })?;
    let local_filter = match search.include_row_ids.as_ref() {
        Some(include_row_ids) => Some(local_filter(
            include_row_ids,
            row_range_start,
            row_range_end,
        )?),
        None => None,
    };
    let result = search_full_text_file(
        index_file,
        "raw-full-text.index".to_string(),
        search.query_text.clone(),
        candidate_limit(row_range_start, row_range_end)?,
        local_filter,
    )
    .await?;
    search_result_from_core(result).map(|result| result.offset(row_range_start))
}

fn raw_index_task_error(error: tokio::task::JoinError) -> crate::Error {
    crate::Error::UnexpectedError {
        message: format!("Full-text raw index task failed: {error}"),
        source: None,
    }
}

fn candidate_limit(from: i64, to: i64) -> crate::Result<usize> {
    if from < 0 || to < from {
        return Err(crate::Error::DataInvalid {
            message: format!("Invalid full-text row range [{from}, {to}]"),
            source: None,
        });
    }
    usize::try_from(to as u64 - from as u64 + 1).map_err(|_| crate::Error::DataInvalid {
        message: "Full-text row range exceeds the native candidate limit".into(),
        source: None,
    })
}

fn raw_full_text_batch_documents(
    batch: &RecordBatch,
    search: &FullTextSearch,
    row_range_start: i64,
) -> crate::Result<Vec<(i64, String)>> {
    let text_index =
        batch
            .schema()
            .index_of(&search.field_name)
            .map_err(|e| crate::Error::DataInvalid {
                message: format!(
                    "Full-text column '{}' not found in raw search batch: {}",
                    search.field_name, e
                ),
                source: None,
            })?;
    let row_id_index =
        batch
            .schema()
            .index_of(ROW_ID_FIELD_NAME)
            .map_err(|e| crate::Error::DataInvalid {
                message: format!("_ROW_ID column not found in raw search batch: {e}"),
                source: None,
            })?;
    let row_ids = batch
        .column(row_id_index)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| crate::Error::DataInvalid {
            message: "Full-text raw search requires non-null Int64 _ROW_ID".to_string(),
            source: None,
        })?;
    let column = batch.column(text_index);

    if let Some(strings) = column.as_any().downcast_ref::<StringArray>() {
        let mut documents = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            if let Some(document) = raw_full_text_document(
                row_ids,
                row,
                get_string_value(strings, row),
                row_range_start,
            )? {
                documents.push(document);
            }
        }
        return Ok(documents);
    }

    if let Some(strings) = column.as_any().downcast_ref::<LargeStringArray>() {
        let mut documents = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            if let Some(document) = raw_full_text_document(
                row_ids,
                row,
                get_large_string_value(strings, row),
                row_range_start,
            )? {
                documents.push(document);
            }
        }
        return Ok(documents);
    }

    Err(crate::Error::DataInvalid {
        message: "Full-text raw search requires Utf8 or LargeUtf8 text column".to_string(),
        source: None,
    })
}

fn get_string_value(strings: &StringArray, row: usize) -> Option<&str> {
    if strings.is_null(row) {
        None
    } else {
        Some(strings.value(row))
    }
}

fn get_large_string_value(strings: &LargeStringArray, row: usize) -> Option<&str> {
    if strings.is_null(row) {
        None
    } else {
        Some(strings.value(row))
    }
}

fn raw_full_text_document(
    row_ids: &Int64Array,
    row: usize,
    text: Option<&str>,
    row_range_start: i64,
) -> crate::Result<Option<(i64, String)>> {
    if row_ids.is_null(row) {
        return Err(crate::Error::DataInvalid {
            message: "Full-text raw search found null _ROW_ID".to_string(),
            source: None,
        });
    }
    let row_id = row_ids.value(row);
    if row_id < 0 {
        return Err(crate::Error::DataInvalid {
            message: format!("Negative _ROW_ID {row_id} cannot be used for global index search"),
            source: None,
        });
    }
    match text {
        Some(text) => {
            let local_row_id =
                row_id
                    .checked_sub(row_range_start)
                    .ok_or_else(|| crate::Error::DataInvalid {
                        message: format!(
                        "Raw full-text row id {row_id} is before row range start {row_range_start}"
                    ),
                        source: None,
                    })?;
            Ok(Some((local_row_id, text.to_string())))
        }
        None => Ok(None),
    }
}

fn raw_full_text_config(
    table_options: &HashMap<String, String>,
    column: &str,
) -> crate::Result<FullTextIndexConfig> {
    let mut options = table_options.clone();
    options.extend(super::global_index_options::field_index_options(
        table_options,
        column,
        "full-text",
        "full-text",
    )?);
    let native_options: HashMap<String, String> = options
        .iter()
        .filter_map(|(key, value)| {
            key.strip_prefix("full-text.")
                .map(|native_key| (native_key.to_string(), value.clone()))
        })
        .collect();
    FullTextIndexConfig::from_options(&native_options).map_err(full_text_error)
}

fn local_filter(
    global: &RoaringTreemap,
    row_range_start: i64,
    row_range_end: i64,
) -> crate::Result<RoaringTreemap> {
    if row_range_start < 0 || row_range_end < row_range_start {
        return Err(crate::Error::DataInvalid {
            message: format!("Invalid full-text row range [{row_range_start}, {row_range_end}]"),
            source: None,
        });
    }

    let start = u64::try_from(row_range_start).map_err(|_| crate::Error::DataInvalid {
        message: format!("Invalid negative row range start {row_range_start}"),
        source: None,
    })?;
    let end = u64::try_from(row_range_end).map_err(|_| crate::Error::DataInvalid {
        message: format!("Invalid negative row range end {row_range_end}"),
        source: None,
    })?;
    let mut local = RoaringTreemap::new();
    for row_id in global
        .iter()
        .filter(|row_id| *row_id >= start && *row_id <= end)
    {
        local.insert(row_id - start);
    }
    Ok(local)
}

fn normalize_query_text(query_text: &str, _field_name: &str) -> crate::Result<String> {
    if is_full_text_query_dsl(query_text) {
        return Ok(query_text.to_string());
    }
    serde_json::to_string(&json!({
        "match": {
            "query": query_text,
        }
    }))
    .map_err(|e| crate::Error::ConfigInvalid {
        message: format!("Failed to build full-text query JSON: {e}"),
    })
}

fn is_full_text_query_dsl(query_text: &str) -> bool {
    let Ok(serde_json::Value::Object(object)) =
        serde_json::from_str::<serde_json::Value>(query_text)
    else {
        return false;
    };
    object.keys().any(|key| {
        matches!(
            key.as_str(),
            "match" | "multi_match" | "match_phrase" | "phrase" | "boolean" | "boost"
        )
    })
}

fn search_result_from_core(
    result: paimon_ftindex_core::FullTextSearchResult,
) -> crate::Result<SearchResult> {
    let mut row_ids = Vec::with_capacity(result.row_ids.len());
    for row_id in result.row_ids {
        row_ids.push(
            u64::try_from(row_id).map_err(|_| crate::Error::DataInvalid {
                message: format!("Full-text index returned negative row id {row_id}"),
                source: None,
            })?,
        );
    }
    Ok(SearchResult::new(row_ids, result.scores))
}

fn full_text_error(error: impl std::fmt::Display) -> crate::Error {
    crate::Error::UnexpectedError {
        message: format!("Full-text index error: {error}"),
        source: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Identifier;
    use crate::io::FileIOBuilder;
    use crate::spec::{DataType, GlobalIndexMeta, IntType, Schema, TableSchema, VarCharType};
    use crate::table::table_write::TableWrite;
    use crate::table::TableCommit;
    use arrow_array::StringArray;
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use bytes::Bytes;
    use paimon_ftindex_core::io::SliceReader;
    use paimon_ftindex_core::FullTextIndexReader;
    use roaring::RoaringTreemap;
    use std::sync::Arc;

    #[tokio::test]
    async fn test_evaluate_full_mode_without_fulltext_entries_returns_empty() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let fields = vec![DataField::new(
            1,
            "body".to_string(),
            DataType::Int(IntType::default()),
        )];
        let search = FullTextSearch::new("hello".to_string(), 10, "body".to_string()).unwrap();
        let options = HashMap::from([(
            "full-text-index.search-mode".to_string(),
            "full".to_string(),
        )]);

        let result = evaluate_full_text_search(
            FullTextSearchEvaluation {
                table: None,
                file_io: &file_io,
                table_path: "memory:///test_table",
                table_options: &options,
                schema_fields: &fields,
                next_row_id: Some(10),
                partition_filter: None,
                row_filter: None,
                row_range: None,
                source_splits: None,
                allow_top_k: true,
            },
            &[],
            &search,
        )
        .await
        .unwrap();
        assert!(result.is_empty());
    }

    #[tokio::test]
    async fn test_execute_full_mode_without_index_manifest_returns_empty() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/full_text_raw_no_manifest";
        setup_dirs(&file_io, table_path).await;
        let table = full_text_raw_table(&file_io, table_path);

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&text_batch(vec![
                "alphaft lakehouse",
                "betafft gammaft",
                "alphaft indexed",
                "gammaft fallback",
                "alphaft queried",
            ]))
            .await
            .unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(messages)
            .await
            .unwrap();

        let mut builder = table.new_full_text_search_builder();
        builder
            .with_text_column("body")
            .with_query_text("alphaft")
            .with_limit(10);
        let row_ranges = builder.execute().await.unwrap();

        assert!(row_ranges.is_empty());
    }

    #[tokio::test]
    async fn test_raw_full_text_search_applies_include_row_ids() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/full_text_raw_with_filter";
        setup_dirs(&file_io, table_path).await;
        let table = full_text_raw_table(&file_io, table_path);

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&text_batch(vec!["hello world", "hello filtered"]))
            .await
            .unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(messages)
            .await
            .unwrap();

        let mut filter = RoaringTreemap::new();
        filter.insert(1);

        let search = FullTextSearch::new(
            r#"{"match":{"column":"text","query":"hello"}}"#.to_string(),
            10,
            "body".to_string(),
        )
        .unwrap()
        .with_include_row_ids(filter);
        let row_ranges = read_raw_full_text_search(
            &super::super::SnapshotRead::new(table.clone()),
            &search,
            &[RowRange::new(0, 1)],
            table.schema().options(),
        )
        .await
        .unwrap()
        .to_row_ranges();

        assert_eq!(row_ranges, vec![RowRange::new(1, 1)]);

        // Restrict raw hits without rebuilding BM25 statistics on just that interval.
        let plan = FullTextScanPlan::new(
            table.resolve_read_snapshot().await.unwrap(),
            vec![crate::table::SearchScanSplit::Raw {
                row_ranges: vec![RowRange::new(0, 1)],
                scalar_index_files: vec![],
                index_type: Some(FULL_TEXT_INDEX_TYPE.into()),
            }],
        )
        .unwrap();
        let mut builder = table.new_full_text_search_builder();
        builder.with_query("body", &search.query_text).with_limit(2);
        let all = builder
            .new_read()
            .unwrap()
            .read(plan.clone())
            .await
            .unwrap()
            .into_row_ids()
            .unwrap();
        let position = all.row_ids.iter().position(|&id| id == 1).unwrap();
        builder.with_row_range(RowRange::new(1, 1)).with_limit(1);
        let hit = builder
            .new_read()
            .unwrap()
            .read(plan)
            .await
            .unwrap()
            .into_row_ids()
            .unwrap();
        assert_eq!(hit.row_ids, [1]);
        assert_eq!(hit.scores, [all.scores[position]]);
    }

    #[tokio::test]
    async fn test_evaluate_reads_new_full_text_index_file() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/full_text_indexed";
        setup_dirs(&file_io, table_path).await;
        file_io
            .mkdirs(&format!("{table_path}/index/"))
            .await
            .unwrap();

        let mut writer =
            FullTextIndexWriter::new(FullTextIndexConfig::new().with_text_fields(["body"]))
                .unwrap();
        writer
            .add_document_fields(0, [("body", "hello world")])
            .unwrap();
        writer
            .add_document_fields(1, [("body", "goodbye")])
            .unwrap();
        let mut index_bytes = Vec::new();
        writer.write(&mut PosWriter::new(&mut index_bytes)).unwrap();
        file_io
            .new_output(&format!("{table_path}/index/ft-0"))
            .unwrap()
            .write(Bytes::from(index_bytes.clone()))
            .await
            .unwrap();

        let fields = vec![DataField::new(
            1,
            "body".to_string(),
            DataType::VarChar(VarCharType::string_type()),
        )];
        let search = FullTextSearch::new(
            normalize_query_text("hello", "body").unwrap(),
            10,
            "body".to_string(),
        )
        .unwrap();
        let entry = IndexManifestEntry {
            kind: FileKind::Add,
            partition: Vec::new(),
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: FULL_TEXT_INDEX_TYPE.to_string(),
                file_name: "ft-0".to_string(),
                file_size: i64::try_from(index_bytes.len()).unwrap(),
                row_count: 2,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: Some(GlobalIndexMeta {
                    row_range_start: 100,
                    row_range_end: 101,
                    index_field_id: 1,
                    extra_field_ids: None,
                    index_meta: None,
                    source_meta: None,
                }),
            },
            version: 1,
        };
        let result = evaluate_full_text_search(
            FullTextSearchEvaluation {
                table: None,
                file_io: &file_io,
                table_path,
                table_options: &HashMap::new(),
                schema_fields: &fields,
                next_row_id: Some(102),
                partition_filter: None,
                row_filter: None,
                row_range: None,
                source_splits: None,
                allow_top_k: true,
            },
            &[entry],
            &search,
        )
        .await
        .unwrap();

        assert_eq!(result.row_ids, vec![100]);
    }

    #[tokio::test]
    async fn test_indexed_full_text_search_offsets_include_row_ids() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/full_text_indexed_filter";
        setup_dirs(&file_io, table_path).await;
        file_io
            .mkdirs(&format!("{table_path}/index/"))
            .await
            .unwrap();

        let mut writer =
            FullTextIndexWriter::new(FullTextIndexConfig::new().with_text_fields(["body"]))
                .unwrap();
        writer
            .add_document_fields(0, [("body", "hello world")])
            .unwrap();
        writer
            .add_document_fields(1, [("body", "hello world")])
            .unwrap();
        let mut index_bytes = Vec::new();
        writer.write(&mut PosWriter::new(&mut index_bytes)).unwrap();
        file_io
            .new_output(&format!("{table_path}/index/ft-filter"))
            .unwrap()
            .write(Bytes::from(index_bytes.clone()))
            .await
            .unwrap();

        let fields = vec![DataField::new(
            1,
            "body".to_string(),
            DataType::VarChar(VarCharType::string_type()),
        )];
        let mut filter = RoaringTreemap::new();
        filter.insert(101);
        let search = FullTextSearch::new(
            normalize_query_text("hello", "body").unwrap(),
            10,
            "body".to_string(),
        )
        .unwrap()
        .with_include_row_ids(filter);
        let entry = IndexManifestEntry {
            kind: FileKind::Add,
            partition: Vec::new(),
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: FULL_TEXT_INDEX_TYPE.to_string(),
                file_name: "ft-filter".to_string(),
                file_size: i64::try_from(index_bytes.len()).unwrap(),
                row_count: 2,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: Some(GlobalIndexMeta {
                    row_range_start: 100,
                    row_range_end: 101,
                    index_field_id: 1,
                    extra_field_ids: None,
                    index_meta: None,
                    source_meta: None,
                }),
            },
            version: 1,
        };
        let missing_empty_filter_entry = full_text_index_entry("missing-filtered-shard", 200, 201);

        let result = evaluate_full_text_search(
            FullTextSearchEvaluation {
                table: None,
                file_io: &file_io,
                table_path,
                table_options: &HashMap::new(),
                schema_fields: &fields,
                next_row_id: Some(102),
                partition_filter: None,
                row_filter: None,
                row_range: None,
                source_splits: None,
                allow_top_k: true,
            },
            &[entry, missing_empty_filter_entry],
            &search,
        )
        .await
        .unwrap();

        assert_eq!(result.row_ids, vec![101]);
    }

    #[test]
    fn test_normalize_query_text_only_passes_query_dsl_objects() {
        let normalized = normalize_query_text("123", "body").unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&normalized).unwrap(),
            serde_json::json!({"match": {"query": "123"}})
        );

        let normalized = normalize_query_text("\"hello\"", "body").unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&normalized).unwrap(),
            serde_json::json!({"match": {"query": "\"hello\""}})
        );

        let dsl = r#"{"match":{"query":"hello"}}"#;
        assert_eq!(normalize_query_text(dsl, "body").unwrap(), dsl);
    }

    #[test]
    fn json_encoded_flat_analyzer_collections_match_field_json() {
        for options in [
            HashMap::from([
                (
                    "full-text.stop-words".into(),
                    r#"["paimon","index"]"#.into(),
                ),
                ("full-text.columns".into(), r#"["body","title"]"#.into()),
            ]),
            HashMap::from([
                (
                    "full-text.stop-words".into(),
                    r#"["paimon","index"]"#.into(),
                ),
                ("full-text.text_fields".into(), r#"["body","title"]"#.into()),
            ]),
            HashMap::from([
                (
                    "full-text.stop-words".into(),
                    r#"["paimon","index"]"#.into(),
                ),
                ("full-text.text-fields".into(), r#"["body","title"]"#.into()),
            ]),
            HashMap::from([(
                "fields.body.index-options".into(),
                r#"{"stop-words":["paimon","index"],"text-fields":["body","title"]}"#.into(),
            )]),
        ] {
            let config = raw_full_text_config(&options, "body").unwrap();
            assert_eq!(config.text_fields, vec!["body", "title"]);
            assert_eq!(config.tokenizer.stop_words, vec!["paimon", "index"]);
            let defaults = super::super::global_index_options::field_index_options(
                &options,
                "body",
                "full-text",
                "full-text",
            )
            .unwrap();
            let mut merged = options.clone();
            merged.extend(defaults);
            let native = super::super::index_build::full_text::native_full_text_options(&merged);
            for (key, value) in &native {
                match key.replace('_', "-").as_str() {
                    "stop-words" => assert_eq!(value, "paimon;index"),
                    "text-fields" | "columns" => assert_eq!(value, "body;title"),
                    _ => (),
                }
            }
        }
    }

    #[test]
    fn test_raw_full_text_config_preserves_native_text_fields() {
        let options = HashMap::from([(
            "full-text.text-fields".to_string(),
            "native_text,secondary".to_string(),
        )]);

        let config = raw_full_text_config(&options, "body").unwrap();

        assert_eq!(config.text_fields, vec!["native_text", "secondary"]);
        assert_eq!(config.default_text_field(), "native_text");
    }

    #[test]
    fn test_raw_batches_keep_one_bm25_corpus_and_configured_field() {
        let options = HashMap::from([(
            "full-text.text-field".to_string(),
            "native_text".to_string(),
        )]);
        let config = raw_full_text_config(&options, "body").unwrap();
        let search = FullTextSearch::new(
            r#"{"match":{"column":"native_text","query":"rare common"}}"#.to_string(),
            10,
            "body".to_string(),
        )
        .unwrap();
        let batches = [
            raw_text_batch(&[10, 11], &["rare common", "common common common common"]),
            raw_text_batch(&[20, 21], &["rare", "unrelated"]),
        ];

        let mut batched_writer = FullTextIndexWriter::new(config.clone()).unwrap();
        let mut all_documents = Vec::new();
        for batch in &batches {
            let documents = raw_full_text_batch_documents(batch, &search, 10).unwrap();
            for (row_id, text) in &documents {
                batched_writer.add_document(*row_id, text).unwrap();
            }
            all_documents.extend(documents);
        }
        let mut reference_writer = FullTextIndexWriter::new(config).unwrap();
        for (row_id, text) in all_documents {
            reference_writer.add_document(row_id, text).unwrap();
        }

        let query = search.query_text.as_str();
        let batched_result = write_and_search_test_index(&mut batched_writer, query);
        let reference_result = write_and_search_test_index(&mut reference_writer, query);

        assert!(!batched_result.row_ids.is_empty());
        assert_eq!(batched_result.row_ids, reference_result.row_ids);
        assert_eq!(batched_result.scores, reference_result.scores);
    }

    fn raw_text_batch(row_ids: &[i64], texts: &[&str]) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("body", ArrowDataType::Utf8, true),
            ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(texts.to_vec())),
                Arc::new(Int64Array::from(row_ids.to_vec())),
            ],
        )
        .unwrap()
    }

    fn write_and_search_test_index(
        writer: &mut FullTextIndexWriter,
        query: &str,
    ) -> paimon_ftindex_core::FullTextSearchResult {
        FullTextIndexReader::open(SliceReader::new(write_test_index(writer)))
            .unwrap()
            .search(query, 10)
            .unwrap()
    }

    fn write_test_index(writer: &mut FullTextIndexWriter) -> Vec<u8> {
        let mut bytes = Vec::new();
        writer.write(&mut PosWriter::new(&mut bytes)).unwrap();
        bytes
    }

    #[test]
    fn top_k_requires_disjoint_inclusive_shard_ranges() {
        let entries = [
            full_text_index_entry("a", 0, 9),
            full_text_index_entry("b", 10, 19),
        ];
        let plans = plan_full_text_index_searches(entries.iter().collect(), None).unwrap();
        assert!(disjoint_full_text_ranges(&plans));
        let entries = [
            full_text_index_entry("a", 0, 9),
            full_text_index_entry("b", 9, 19),
        ];
        let plans = plan_full_text_index_searches(entries.iter().collect(), None).unwrap();
        assert!(!disjoint_full_text_ranges(&plans));
    }

    #[test]
    fn test_plan_full_text_index_searches_partitions_once_and_preserves_order() {
        let entries = [
            full_text_index_entry("first", 100, 109),
            full_text_index_entry("second", 0, 9),
            full_text_index_entry("overlap", 104, 106),
            full_text_index_entry("empty", 200, 209),
        ];
        let mut include_row_ids = RoaringTreemap::new();
        include_row_ids.insert(1);
        include_row_ids.insert(105);
        include_row_ids.insert(999);

        let plans = plan_full_text_index_searches(entries.iter().collect(), Some(&include_row_ids))
            .unwrap();

        assert_eq!(
            plans
                .iter()
                .map(|plan| plan.entry.index_file.file_name.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "second", "overlap"]
        );
        let decoded = plans
            .iter()
            .map(|plan| {
                plan.local_filter
                    .as_ref()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(decoded, vec![vec![5], vec![1], vec![1]]);
    }

    fn full_text_index_entry(name: &str, start: i64, end: i64) -> IndexManifestEntry {
        IndexManifestEntry {
            kind: FileKind::Add,
            partition: Vec::new(),
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: FULL_TEXT_INDEX_TYPE.to_string(),
                file_name: name.to_string(),
                file_size: 0,
                row_count: end - start + 1,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: Some(GlobalIndexMeta {
                    row_range_start: start,
                    row_range_end: end,
                    index_field_id: 1,
                    extra_field_ids: None,
                    index_meta: None,
                    source_meta: None,
                }),
            },
            version: 1,
        }
    }

    async fn setup_dirs(file_io: &FileIO, table_path: &str) {
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{table_path}/manifest/"))
            .await
            .unwrap();
    }

    fn full_text_raw_table(file_io: &FileIO, table_path: &str) -> Table {
        let schema = Schema::builder()
            .column("body", DataType::VarChar(VarCharType::string_type()))
            .option("row-tracking.enabled", "true")
            .option("global-index.search-mode", "full")
            .build()
            .unwrap();
        Table::new(
            file_io.clone(),
            Identifier::new("default", "full_text_raw_no_manifest"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        )
    }

    fn text_batch(values: Vec<&str>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "body",
            ArrowDataType::Utf8,
            false,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(values))]).unwrap()
    }

    #[tokio::test]
    async fn test_execute_fails_closed_when_query_auth_enabled() {
        let table = crate::table::query_auth_table();
        let err = table
            .new_full_text_search_builder()
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::Unsupported { ref message } if message.contains("query-auth.enabled")),
            "full-text search must fail closed for a query-auth table"
        );
    }

    /// A primary-key full-text table: data-evolution off, `body` configured as a
    /// `pk-full-text.index.columns` entry, so a `body` query resolves to the PK
    /// full-text path. `extra` appends/overrides options (e.g. the search mode).
    fn pk_full_text_table(name: &str, extra: &[(&str, &str)]) -> Table {
        let mut builder = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("body", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("deletion-vectors.enabled", "true")
            .option("pk-full-text.index.columns", "body");
        for (k, v) in extra {
            builder = builder.option(*k, *v);
        }
        let schema = builder.build().unwrap();
        Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", name),
            format!("memory:/{name}"),
            TableSchema::new(0, &schema),
            None,
        )
    }

    #[test]
    fn pk_full_text_prefilter_rejects_rows_that_need_read_time_merging() {
        let table = pk_full_text_table("pk_ft_merge", &[]);
        let filter = crate::spec::PredicateBuilder::new(table.schema().fields())
            .equal("id", crate::spec::Datum::Int(1))
            .unwrap();
        for (key, value) in [
            ("deletion-vectors.enabled", "false"),
            ("deletion-vectors.merge-on-read", "true"),
        ] {
            let view = table.copy_with_options(HashMap::from([(key.into(), value.into())]));
            let mut builder = view.new_full_text_search_builder();
            builder
                .with_query("body", r#"{"match":{"query":"alpha"}}"#)
                .with_limit(1)
                .with_filter(filter.clone());
            assert!(matches!(
                builder.new_scan(),
                Err(crate::Error::DataInvalid { .. })
            ));
            assert!(matches!(
                builder.new_read(),
                Err(crate::Error::DataInvalid { .. })
            ));
        }
    }

    #[test]
    fn pk_full_text_rejects_a_global_row_range() {
        let table = pk_full_text_table("pk_ft_global_range", &[]);
        let mut builder = table.new_full_text_search_builder();
        builder
            .with_query("body", r#"{"match":{"query":"alpha"}}"#)
            .with_limit(1)
            .with_row_range(RowRange::new(0, 1));
        assert!(matches!(
            builder.new_scan(),
            Err(crate::Error::Unsupported { .. })
        ));
        assert!(matches!(
            builder.new_read(),
            Err(crate::Error::Unsupported { .. })
        ));
    }

    #[tokio::test]
    async fn pk_full_text_scan_and_read_accept_an_empty_pk_table() {
        let table = pk_full_text_table("pk_ft_plan_read_empty", &[]);
        let mut builder = table.new_full_text_search_builder();
        builder
            .with_query("body", r#"{"match":{"query":"alpha"}}"#)
            .with_limit(10);
        let plan = builder.new_scan().unwrap().scan().await.unwrap();
        assert_eq!(plan.snapshot_id(), None);
        assert!(builder
            .new_read()
            .unwrap()
            .read(plan)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn pk_full_text_source_plan_resolves_unknown_split_snapshot_from_capture() {
        let table = pk_full_text_table("pk_ft_unknown_split_snapshot", &[]);
        let snapshot = crate::spec::Snapshot::builder()
            .version(3)
            .id(7)
            .schema_id(0)
            .base_manifest_list(String::new())
            .delta_manifest_list(String::new())
            .commit_user("capture".into())
            .commit_identifier(1)
            .commit_kind(crate::spec::CommitKind::APPEND)
            .time_millis(0)
            .build();
        let split = |snapshot_id| crate::table::SearchScanSplit::PrimaryKey {
            data_split: crate::table::DataSplitBuilder::new()
                .with_snapshot(snapshot_id)
                .with_partition(crate::spec::BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(format!("{}/bucket-0", table.location()))
                .with_data_files(vec![])
                .build()
                .unwrap(),
            payloads: vec![],
            uncovered_data_files: vec![],
            row_ranges_by_file: Default::default(),
        };
        assert!(FullTextScanPlan::new(Some(snapshot.clone()), vec![split(8)]).is_err());
        assert!(FullTextScanPlan::new(None, vec![split(0)]).is_err());
        let plan = FullTextScanPlan::new(Some(snapshot), vec![split(0)]).unwrap();
        let plan: FullTextScanPlan =
            serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
        let result = table
            .new_full_text_search_builder()
            .with_query("body", r#"{"match":{"query":"alpha"}}"#)
            .with_limit(10)
            .new_read()
            .unwrap()
            .read(plan)
            .await
            .unwrap();
        assert_eq!(result.snapshot_id(), Some(7));
        assert!(result.positions().unwrap().is_empty());
    }

    fn pk_full_text_indexed_plan(table: &Table) -> FullTextScanPlan {
        let snapshot = crate::spec::Snapshot::builder()
            .version(3)
            .id(7)
            .schema_id(0)
            .base_manifest_list(String::new())
            .delta_manifest_list(String::new())
            .commit_user("capture".into())
            .commit_identifier(1)
            .commit_kind(crate::spec::CommitKind::APPEND)
            .time_millis(0)
            .build();
        let data_file = crate::spec::DataFileMeta {
            file_name: "d0".into(),
            file_size: 1,
            row_count: 2,
            min_key: Vec::new(),
            max_key: Vec::new(),
            key_stats: crate::spec::stats::BinaryTableStats::empty(),
            value_stats: crate::spec::stats::BinaryTableStats::empty(),
            min_sequence_number: 0,
            max_sequence_number: 0,
            schema_id: 0,
            level: 1,
            extra_files: Vec::new(),
            creation_time: None,
            delete_row_count: None,
            embedded_index: None,
            file_source: Some(1),
            value_stats_cols: None,
            external_path: None,
            first_row_id: None,
            write_cols: None,
            column_max_sequence_numbers: None,
        };
        let mut payload = full_text_index_entry("pk-ft", 0, 1).index_file;
        // Java source metadata: version, level, file count, UTF name, row count.
        payload.global_index_meta.as_mut().unwrap().source_meta = Some(
            [
                1i32.to_be_bytes().as_slice(),
                1i32.to_be_bytes().as_slice(),
                1i32.to_be_bytes().as_slice(),
                2u16.to_be_bytes().as_slice(),
                b"d0",
                2i64.to_be_bytes().as_slice(),
            ]
            .concat(),
        );
        let split = crate::table::SearchScanSplit::PrimaryKey {
            data_split: crate::table::DataSplitBuilder::new()
                .with_snapshot(7)
                .with_partition(crate::spec::BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(format!("{}/bucket-0", table.location()))
                .with_data_files(vec![data_file])
                .build()
                .unwrap(),
            payloads: vec![payload],
            uncovered_data_files: vec![],
            row_ranges_by_file: Default::default(),
        };
        FullTextScanPlan::new(Some(snapshot), vec![split]).unwrap()
    }

    #[tokio::test]
    async fn pk_full_text_source_plan_rejects_incompatible_payloads_before_io() {
        let table = pk_full_text_table("pk_ft_wrong_source", &[]);
        let mut builder = table.new_full_text_search_builder();
        builder
            .with_query("body", r#"{"match":{"query":"alpha"}}"#)
            .with_limit(10);
        let reader = builder.new_read().unwrap();
        let source = pk_full_text_indexed_plan(&table);
        for invalid in ["field", "type", "missing-meta"] {
            let mut splits = source.splits().to_vec();
            let crate::table::SearchScanSplit::PrimaryKey { payloads, .. } = &mut splits[0] else {
                unreachable!()
            };
            match invalid {
                "field" => {
                    payloads[0]
                        .global_index_meta
                        .as_mut()
                        .unwrap()
                        .index_field_id = 0
                }
                "type" => payloads[0].index_type = "lucene-vector".into(),
                _ => payloads[0].global_index_meta = None,
            }
            let plan = FullTextScanPlan::new(source.snapshot().cloned(), splits).unwrap();
            let error = reader.read(plan).await.unwrap_err();
            assert!(
                matches!(error, crate::Error::DataInvalid { ref message, .. }
                    if message.contains("does not match the reader's field and index type")),
                "{invalid}: {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn pk_full_text_source_plan_reads_matching_payload_from_captured_snapshot() {
        let table = pk_full_text_table("pk_ft_matching_source", &[]);
        let mut writer = FullTextIndexWriter::new(FullTextIndexConfig::new()).unwrap();
        writer.add_document(0, "alpha").unwrap();
        writer.add_document(1, "beta").unwrap();
        table
            .file_io()
            .new_output(&format!("{}/index/pk-ft", table.location()))
            .unwrap()
            .write(Bytes::from(write_test_index(&mut writer)))
            .await
            .unwrap();
        let plan = pk_full_text_indexed_plan(&table);
        let plan: FullTextScanPlan =
            serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
        let result = table
            .new_full_text_search_builder()
            .with_query("body", r#"{"match":{"query":"alpha"}}"#)
            .with_limit(10)
            .new_read()
            .unwrap()
            .read(plan)
            .await
            .unwrap();
        assert_eq!(result.snapshot_id(), Some(7));
        let positions = result.positions().unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].data_file_name, "d0");
        assert_eq!(positions[0].row_position, 0);
        assert!(positions[0].score > 0.0);
    }

    #[tokio::test]
    async fn scheduled_full_text_rejects_primary_key_plans() {
        struct NoScheduling;
        #[async_trait::async_trait]
        impl crate::table::SearchTaskExecutor for NoScheduling {
            async fn execute(
                &self,
                _: Vec<crate::table::SearchTask>,
            ) -> crate::Result<Vec<crate::table::SearchTaskResult>> {
                panic!("a primary-key plan must fail before scheduling");
            }
        }
        let table = pk_full_text_table("pk_ft_scheduled_unsupported", &[]);
        let mut builder = table.new_full_text_search_builder();
        builder
            .with_query("body", r#"{"match":{"query":"alpha"}}"#)
            .with_limit(10);
        let plan = builder.new_scan().unwrap().scan().await.unwrap();
        let error = builder
            .new_read()
            .unwrap()
            .read_with_executor(plan, &NoScheduling)
            .await
            .unwrap_err();
        assert!(
            matches!(error, crate::Error::Unsupported { ref message }
            if message.contains("data-evolution")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn pk_full_text_result_rejects_global_row_id_conversion() {
        let table = pk_full_text_table("pk_ft_execute_loud", &[]);
        let result = table
            .new_full_text_search_builder()
            .with_text_column("body")
            .with_query_text(r#"{"match":{"query":"alpha"}}"#)
            .with_limit(10)
            .execute()
            .await
            .unwrap();
        let err = result.row_ids().unwrap_err();
        assert!(
            matches!(&err, crate::Error::Unsupported { message } if message.contains("physical file positions")),
            "global row ID conversion must reject primary-key file positions, got: {err}"
        );
    }

    #[tokio::test]
    async fn pk_full_text_empty_result_keeps_its_address_space() {
        let table = pk_full_text_table("pk_ft_scored_loud", &[]);
        let result = table
            .new_full_text_search_builder()
            .with_text_column("body")
            .with_query_text(r#"{"match":{"query":"alpha"}}"#)
            .with_limit(10)
            .execute()
            .await
            .unwrap();
        assert_eq!(result.snapshot_id(), None);
        assert!(result.positions().unwrap().is_empty());
        assert!(result.row_ids().is_err());
        assert!(result.serialize_primary_key_splits().unwrap().is_empty());
    }

    // (c) FAST-only: FULL / DETAIL global-index search modes must fail loud on the
    // PK full-text read rather than silently degrade.
    #[tokio::test]
    async fn pk_full_text_execute_read_rejects_full_mode() {
        let table = pk_full_text_table("pk_ft_full_mode", &[("global-index.search-mode", "full")]);
        let err = match table
            .new_full_text_search_builder()
            .with_text_column("body")
            .with_query_text(r#"{"match":{"query":"alpha"}}"#)
            .with_limit(10)
            .execute_read()
            .await
        {
            Ok(_) => panic!("FULL mode PK full-text read must fail loud"),
            Err(e) => e,
        };
        assert!(
            matches!(&err, crate::Error::DataInvalid { message, .. } if message.contains("FAST")),
            "FULL mode PK full-text read must fail loud, got: {err}"
        );
    }

    #[tokio::test]
    async fn pk_full_text_execute_read_rejects_detail_mode() {
        let table = pk_full_text_table(
            "pk_ft_detail_mode",
            &[("global-index.search-mode", "detail")],
        );
        let err = match table
            .new_full_text_search_builder()
            .with_text_column("body")
            .with_query_text(r#"{"match":{"query":"alpha"}}"#)
            .with_limit(10)
            .execute_read()
            .await
        {
            Ok(_) => panic!("DETAIL mode PK full-text read must fail loud"),
            Err(e) => e,
        };
        assert!(
            matches!(&err, crate::Error::DataInvalid { message, .. } if message.contains("FAST")),
            "DETAIL mode PK full-text read must fail loud, got: {err}"
        );
    }

    // (e) A non-PK (append) table: execute_read is unsupported and must fail loud
    // rather than silently return nothing; the append execute path
    // stays unaffected (exercised by the raw-search tests above).
    #[tokio::test]
    async fn append_execute_read_fails_loud_unsupported() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table = full_text_raw_table(&file_io, "memory:/append_ft_execute_read");
        let err = match table
            .new_full_text_search_builder()
            .with_text_column("body")
            .with_query_text(r#"{"match":{"query":"alpha"}}"#)
            .with_limit(10)
            .execute_read()
            .await
        {
            Ok(_) => panic!("append full-text execute_read must fail loud"),
            Err(e) => e,
        };
        assert!(
            matches!(&err, crate::Error::Unsupported { message } if message.contains("primary-key full-text path")),
            "append full-text execute_read must fail loud as unsupported, got: {err}"
        );
    }

    // Dispatch: with data-evolution ENABLED, a configured pk-full-text column must
    // NOT resolve to the PK path (mirrors Java `primaryKeyFullTextDefinition`), so
    // execute returns global row IDs rather than physical PK positions.
    #[tokio::test]
    async fn data_evolution_enabled_does_not_take_pk_path() {
        let de_on = HashMap::from([
            ("pk-full-text.index.columns".to_string(), "body".to_string()),
            ("data-evolution.enabled".to_string(), "true".to_string()),
        ]);
        let core = CoreOptions::new(&de_on);
        assert!(
            !resolves_to_pk_full_text_path(&core, "body", true),
            "data-evolution on must not resolve to the PK full-text path"
        );
        // Off + configured column -> PK path; a non-configured column -> not PK.
        let de_off =
            HashMap::from([("pk-full-text.index.columns".to_string(), "body".to_string())]);
        let core_off = CoreOptions::new(&de_off);
        assert!(resolves_to_pk_full_text_path(&core_off, "body", true));
        assert!(!resolves_to_pk_full_text_path(&core_off, "other", true));
        assert!(!resolves_to_pk_full_text_path(&core_off, "body", false));
    }

    // A non-positive limit must fail loud at construction, even on an empty table
    // (before the empty-plan fast path).
    #[tokio::test]
    async fn pk_full_text_execute_read_rejects_zero_limit() {
        let table = pk_full_text_table("pk_ft_zero_limit", &[]);
        let err = match table
            .new_full_text_search_builder()
            .with_text_column("body")
            .with_query_text(r#"{"match":{"query":"alpha"}}"#)
            .with_limit(0)
            .execute_read()
            .await
        {
            Ok(_) => panic!("zero limit PK full-text read must fail loud"),
            Err(e) => e,
        };
        assert!(
            matches!(&err, crate::Error::ConfigInvalid { message } if message.contains("positive")),
            "zero limit must fail loud, got: {err}"
        );
    }
}

#[cfg(test)]
mod parity_tests;
