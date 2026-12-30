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

//! Reads global vector indexes, scores raw vectors, and materializes global-row-ID results.

use crate::io::FileIO;
use crate::spec::{
    row_id_data_field, CoreOptions, DataField, DataType, FileKind, GlobalIndexSearchMode,
    IndexFileMeta, IndexManifestEntry, Predicate, ROW_ID_FIELD_NAME,
};
use crate::table::de_vector_scan::DeVectorScanPlan;
use crate::table::global_index_scanner::{
    deleted_row_ranges_for_data_evolution_dvs, scalar_search_field_id,
    search_limit_with_deleted_rows, unindexed_ranges_for_global_index_entries,
    unindexed_ranges_for_indexed_coverage, GlobalIndexScanner, RowRangeIndex,
};
use crate::table::global_index_search_filter::matching_row_ids_for_filter;
use crate::table::global_index_types::normalize_queryable_global_index_type;
use crate::table::index_file_path::IndexFileLocation;
use crate::table::pk_vector_position_read::SEARCH_SCORE_COLUMN;
use crate::table::row_id_predicate::intersect_sorted_ranges;
use crate::table::search_task::{
    execute_tasks, SearchTask, SearchTaskExecutor, SEARCH_TASK_WINDOW,
};
use crate::table::vector_read::Read;
use crate::table::vector_search_common::{
    indexed_search_limit, log_vindex_range_io_stats, normalize_metric, read_shard_metrics,
    resolve_materialize_read_type, resolve_vector_search_options, vindex_concurrency_limits,
    VectorSearchOptions,
};
use crate::table::{
    find_field_id_by_name, merge_row_ranges, ArrowRecordBatchStream, RowRange, Table,
};
use crate::vector_index::is_vector_index_type;
use crate::vector_search::{
    GlobalIndexIOMeta, GlobalIndexResult, RangeCosine, ScoredRowIds, VectorSearch,
    VectorSearchTarget,
};
use crate::vindex::executor::{
    acquire_process_global_search_permit, drain_indexed_jobs,
    ensure_global_index_executor_capacity, execute_global_index_with_guard,
};
use crate::vindex::pkvector::metric::{cosine_norm, cosine_similarity, CosineDot, CosineOutput};
use crate::vindex::range_reader::{RangeReadLimiter, VindexFileReader};
use crate::vindex::reader::VindexVectorGlobalIndexReader;
use crate::vindex::vector_search_timing_enabled;
use arrow_array::{Array, FixedSizeListArray, Float32Array, Int64Array, ListArray, RecordBatch};
use arrow_select::interleave::interleave_record_batch;
use futures::{stream, TryStreamExt};
use paimon_vindex_core::blas::sgemm_a_bt;
use paimon_vindex_core::distance::{fvec_inner_product, fvec_l2sqr, MetricType};
use paimon_vindex_core::io::SeekRead;
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::cell::OnceCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Cursor;
use std::sync::Arc;
use std::time::{Duration, Instant};

mod centroid;
mod multi_vector;
mod post_filter;
use multi_vector::{ListScorer, ListScoring};

/// Owns the queries and executes the snapshot-scoped plan from `DeVectorScan`.
pub(super) struct DeVectorRead {
    row_range: Option<RowRange>,
    vector_searches: Vec<VectorSearch>,
    max_sim: bool,
}

impl DeVectorRead {
    pub(super) fn is_range_search(&self) -> bool {
        self.vector_searches[0].distance_range.is_some()
    }

    /// Validate query parameters before planning, including for empty tables and
    /// filters. Snapshot-dependent row-ID filters are supplied by the plan.
    pub(super) fn new(
        vector_column: &str,
        queries: &[&[f32]],
        target: impl Into<VectorSearchTarget>,
        options: &HashMap<String, String>,
    ) -> crate::Result<Self> {
        if vector_column.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "Vector column must be set via with_vector_column()".to_string(),
            });
        }
        if queries.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "Query vectors must be set via with_query_vectors()".to_string(),
            });
        }
        let target = target.into();
        let vector_searches = queries
            .iter()
            .map(|query| {
                VectorSearch::with_target(query.to_vec(), target, vector_column.to_string())
                    .map(|search| search.with_options(options.clone()))
            })
            .collect::<crate::Result<_>>()?;
        Ok(Self {
            vector_searches,
            max_sim: false,
            row_range: None,
        })
    }

    pub(super) fn with_max_sim(mut self) -> Self {
        self.max_sim = true;
        self
    }

    pub(super) fn with_row_range(mut self, range: Option<RowRange>) -> Self {
        self.row_range = range;
        self
    }

    pub(super) fn with_expected_distance_metric(mut self, metric: Option<&str>) -> Self {
        for search in &mut self.vector_searches {
            search.expected_distance_metric = metric.map(str::to_string);
        }
        self
    }

    /// Validate a result read, including projections over an empty result.
    pub(super) fn read_type(
        table: &Table,
        vector_column: &str,
        projection: Option<&[String]>,
    ) -> crate::Result<Vec<DataField>> {
        // Validate the target column exists and is a vector-bearing type before any
        // work. The data-evolution search returns an empty result for an unknown
        // field (its scored-path behavior), which would make a typo'd or scalar
        // column look like a normal empty read here — violating the result reader's
        // fail-loud contract (a C/Doris caller would see EOF, not an input error).
        // Reject it up front instead.
        let field = table
            .schema()
            .fields()
            .iter()
            .find(|f| f.name() == vector_column)
            .ok_or_else(|| crate::Error::DataInvalid {
                message: format!("vector search column '{vector_column}' does not exist"),
                source: None,
            })?;
        // Require a FLOAT-element vector column: `ARRAY<FLOAT>` or `VECTOR<FLOAT>`,
        // matching the element type the vector index/search operates on. An
        // `ARRAY<INT>` (or any non-float element) is not a searchable vector column.
        let is_float_vector = match field.data_type() {
            DataType::Vector(t) => matches!(t.element_type(), DataType::Float(_)),
            DataType::Array(t) => matches!(t.element_type(), DataType::Float(_)),
            _ => false,
        };
        if !is_float_vector
            && crate::vindex::multi_vector::embedding_type(field.data_type()).is_none()
        {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "vector search column '{vector_column}' must be a FLOAT vector column \
                     (ARRAY<FLOAT> or VECTOR<FLOAT>), got {:?}",
                    field.data_type()
                ),
                source: None,
            });
        }

        resolve_materialize_read_type(table, projection)
    }
}

pub(super) async fn materialize_row_ids(
    pinned_table: &super::SnapshotRead,
    sr: &ScoredRowIds,
    mut read_type: Vec<DataField>,
) -> crate::Result<ArrowRecordBatchStream> {
    if sr.is_empty() {
        return Ok(Box::pin(stream::empty()));
    }
    // rank = ordinal in the best-first scored result; score = the aligned score.
    // Build ranges first (validates ids fit in i64::MAX) before constructing the map.
    let ranges = sr.to_row_ranges()?;
    let mut rank_score_of: HashMap<i64, (usize, f32)> = HashMap::new();
    for (rank, (&id, &score)) in sr.row_ids.iter().zip(sr.scores.iter()).enumerate() {
        rank_score_of.insert(id as i64, (rank, score));
    }

    // Add _ROW_ID as the join key for score alignment; it is stripped before output.
    if !read_type.iter().any(|f| f.name() == ROW_ID_FIELD_NAME) {
        read_type.push(row_id_data_field());
    }

    let mut read_builder = pinned_table.new_read_builder();
    read_builder
        .with_read_type(read_type)
        .with_row_ranges(ranges);
    let scan = read_builder.new_scan();
    let plan = scan.plan().await?;
    let table_read = read_builder.new_read()?;
    let mut stream = table_read.to_arrow(plan.splits())?;

    let mut batches: Vec<RecordBatch> = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        batches.push(batch);
    }
    let output = attach_scores_by_row_id(&batches, &rank_score_of, sr.len())?;
    Ok(Box::pin(stream::iter(output.into_iter().map(Ok))))
}

impl Read for DeVectorRead {
    type Plan = DeVectorScanPlan;

    async fn read(&self, plan: DeVectorScanPlan) -> crate::Result<Vec<GlobalIndexResult>> {
        self.read_with_executor(plan, None).await
    }
}

impl DeVectorRead {
    pub(super) async fn read_with_executor(
        &self,
        plan: DeVectorScanPlan,
        executor: Option<&dyn SearchTaskExecutor>,
    ) -> crate::Result<Vec<GlobalIndexResult>> {
        if executor.is_some()
            && !CoreOptions::new(plan.table.schema().options()).data_evolution_enabled()
        {
            return Err(crate::Error::Unsupported {
                message: "Scheduled vector search requires data evolution".into(),
            });
        }
        let DeVectorScanPlan {
            table,
            index_entries,
            include_row_ids,
            filter,
            next_row_id,
            timing,
            skip_search,
            source_splits,
            scalar_prefilter_ranges,
        } = plan;
        let table = Arc::new(table);
        let make_results = |results: Vec<ScoredRowIds>| {
            results
                .into_iter()
                .zip(&self.vector_searches)
                .map(|(hits, query)| {
                    GlobalIndexResult::from_row_ids(table.clone(), query.field_name.clone(), hits)
                })
                .collect()
        };
        let pinned_table = &table;
        let timing_enabled = timing.is_some();
        let (total_start, setup, snapshot_elapsed, manifest) = match timing {
            Some(timing) => (
                Some(timing.total_start),
                timing.setup,
                timing.snapshot,
                timing.manifest,
            ),
            None => (None, Duration::ZERO, Duration::ZERO, Duration::ZERO),
        };
        let evaluate_start = (timing_enabled && !skip_search).then(Instant::now);
        let results = if skip_search {
            vec![
                ScoredRowIds::empty();
                if self.max_sim {
                    1
                } else {
                    self.vector_searches.len()
                }
            ]
        } else {
            let mut vector_searches = Cow::Borrowed(self.vector_searches.as_slice());
            if let Some(include_row_ids) = include_row_ids {
                for search in vector_searches.to_mut() {
                    search.set_shared_include_row_ids(Arc::clone(&include_row_ids));
                }
            }
            evaluate_batch_vector_search_with_executor(
                VectorSearchEvaluation {
                    table: Some(pinned_table),
                    file_io: pinned_table.file_io(),
                    table_path: pinned_table.location(),
                    table_options: pinned_table.schema().options(),
                    schema_fields: pinned_table.schema().fields(),
                    next_row_id,
                    filter: filter.as_ref(),
                    row_range: self.row_range.as_ref(),
                },
                &index_entries,
                &vector_searches,
                executor,
                source_splits.as_deref(),
                &scalar_prefilter_ranges,
                self.max_sim,
            )
            .await?
        };
        if let Some(total_start) = total_start {
            let total = total_start.elapsed();
            let evaluate = evaluate_start.map_or(Duration::ZERO, |start| start.elapsed());
            let children = setup
                .saturating_add(snapshot_elapsed)
                .saturating_add(manifest)
                .saturating_add(evaluate);
            let result_count = results
                .iter()
                .map(|result| result.row_ids.len())
                .sum::<usize>();
            log::debug!(
                target: "paimon::vector_search",
                "event=paimon_vector_search_api nq={} index_entries={} result_count={} total_ms={:.3} setup_ms={:.3} snapshot_ms={:.3} manifest_ms={:.3} evaluate_ms={:.3} unattributed_ms={:.3}",
                self.vector_searches.len(),
                index_entries.len(),
                result_count,
                total.as_secs_f64() * 1000.0,
                setup.as_secs_f64() * 1000.0,
                snapshot_elapsed.as_secs_f64() * 1000.0,
                manifest.as_secs_f64() * 1000.0,
                evaluate.as_secs_f64() * 1000.0,
                total.saturating_sub(children).as_secs_f64() * 1000.0,
            );
        }
        Ok(make_results(results))
    }
}

async fn execute_vector_file_work(
    evaluation: VectorSearchEvaluation<'_>,
    work: VectorIndexWork,
    metric_check: VectorMetricCheck,
    range_read_limiter: RangeReadLimiter,
    batch_index_parallelism: usize,
    allow_buffered_read: bool,
) -> crate::Result<(Vec<ScoredRowIds>, IndexSearchTiming)> {
    execute_vector_file_probes(
        evaluation,
        work,
        metric_check,
        range_read_limiter,
        batch_index_parallelism,
        vec![],
        allow_buffered_read,
    )
    .await
}

async fn execute_vector_file_probes(
    evaluation: VectorSearchEvaluation<'_>,
    work: VectorIndexWork,
    metric_check: VectorMetricCheck,
    range_read_limiter: RangeReadLimiter,
    batch_index_parallelism: usize,
    probes: Vec<centroid::Probe>,
    allow_buffered_read: bool,
) -> crate::Result<(Vec<ScoredRowIds>, IndexSearchTiming)> {
    let timing_enabled = vector_search_timing_enabled();
    let concurrency = CoreOptions::new(evaluation.table_options).global_index_thread_num()?;
    let file = &work.entry.index_file;
    let global_meta = file.global_index_meta.as_ref().ok_or_else(|| {
        crate::table::search_task::invalid("Vector task is missing index metadata")
    })?;
    if !is_vector_index_type(&file.index_type) {
        return Err(crate::table::search_task::invalid(
            "Unsupported vector task index",
        ));
    }
    let list_row_count = evaluation
        .schema_fields
        .iter()
        .find(|field| field.id() == global_meta.index_field_id)
        .and_then(|field| crate::vindex::multi_vector::embedding_type(field.data_type()))
        .map(|_| {
            global_meta
                .row_range_end
                .checked_sub(global_meta.row_range_start)
                .and_then(|count| count.checked_add(1))
                .filter(|&count| count > 0 && global_meta.row_range_start >= 0)
                .map(|count| count as u64)
                .ok_or_else(|| {
                    crate::vindex::multi_vector::invalid("Invalid MultiVector source row range")
                })
        })
        .transpose()?;
    let metric_file = VectorMetricCheck::file_key(file).to_owned();
    let descriptor = super::centroid_index::Descriptor::parse(file)?;
    let batch_range = descriptor
        .and_then(|descriptor| descriptor.batch)
        .map(|batch| batch.row_range(global_meta))
        .transpose()?;
    let row_range_start = batch_range
        .as_ref()
        .map_or(global_meta.row_range_start, RowRange::from);
    let max_centroid_label = batch_range.map(|range| range.to().abs_diff(range.from()));
    let mut vector_searches = work.queries;
    if work.resolved.index_type.as_deref() != Some(file.index_type.as_str()) {
        return Err(crate::table::search_task::invalid(
            "Captured vector configuration does not match payload type",
        ));
    }
    let options = work.resolved.options;
    let targets: Vec<_> = vector_searches.iter().map(|query| query.limit).collect();
    if work.filter.is_some() {
        if work.top_ks.len() != vector_searches.len() || work.top_ks.contains(&0) {
            return Err(crate::table::search_task::invalid(
                "Post-filtering requires each original Top-K",
            ));
        }
        let factor = post_filter::candidates_factor(&options)?;
        let from = u64::try_from(row_range_start)
            .map_err(|_| crate::table::search_task::invalid("Invalid vector shard start"))?;
        let shard_size = u64::try_from(global_meta.row_range_end)
            .ok()
            .and_then(|to| to.checked_sub(from))
            .and_then(|count| count.checked_add(1))
            .ok_or_else(|| crate::table::search_task::invalid("Invalid vector shard range"))?;
        for (query, &top_k) in vector_searches.iter_mut().zip(&work.top_ks) {
            query.limit = post_filter::candidate_limit(top_k, factor, query.limit, shard_size);
        }
    }
    let post_filter = work
        .filter
        .as_ref()
        .map(|predicate| {
            Ok::<_, crate::Error>(VectorIndexPostFilter {
                table: evaluation
                    .table
                    .ok_or_else(|| {
                        crate::table::search_task::invalid(
                            "Vector post-filter requires table context",
                        )
                    })?
                    .clone(),
                predicate: predicate.clone(),
                proven: work.proven,
                from: row_range_start as u64,
                to: global_meta.row_range_end as u64,
                targets,
                concurrency,
            })
        })
        .transpose()?;
    if vector_searches.iter().all(|search| {
        search
            .effective_include_row_ids()
            .is_some_and(|row_ids| row_ids.is_empty())
    }) {
        return Ok((
            vec![ScoredRowIds::empty(); vector_searches.len()],
            IndexSearchTiming::default(),
        ));
    }
    let permit_start = timing_enabled.then(Instant::now);
    let permit = acquire_process_global_search_permit(concurrency).await?;
    let permit_wait = permit_start.map_or(Duration::ZERO, |start| start.elapsed());
    let table_path = evaluation.table_path.trim_end_matches('/');
    if let Some(factory) = crate::vector_index::factory(&file.index_type) {
        if list_row_count.is_some()
            || descriptor.is_some()
            || post_filter.is_some()
            || vector_searches.iter().any(|q| q.distance_range.is_some())
        {
            return Err(crate::Error::Unsupported {
                message: "Custom vector indexes only support single-vector Top-K with prefilters"
                    .into(),
            });
        }
        let (indexer, inputs) = crate::vector_index::for_read(
            evaluation.file_io,
            table_path,
            factory.as_ref(),
            evaluation.schema_fields,
            file,
            &work.extra_files,
            &options,
        )
        .await?;
        let metric = RawVectorMetric::from_vindex(indexer.metric());
        for query in &vector_searches {
            query.ensure_distance_metric(metric.as_str())?;
        }
        metric_check.check(&metric_file, metric)?;
        let results = crate::vector_index::search_shard(
            indexer.as_ref(),
            inputs,
            global_meta,
            &vector_searches,
        )
        .await?;
        return Ok((
            results,
            IndexSearchTiming {
                permit_wait,
                ..Default::default()
            },
        ));
    }
    let path = IndexFileLocation::Global { table_path }
        .resolve(&file.file_name, file.external_path.as_deref());
    let input = evaluation.file_io.new_input(&path)?;
    let file_name = file.file_name.clone();
    let file_size = file.file_size as u64;
    let query_count = vector_searches.len();
    let mut file_reader_open = Duration::ZERO;
    let mut full_file_read = None;
    let io_meta = GlobalIndexIOMeta::new(file_name.clone(), file_size, Vec::new());
    let results = match tokio::runtime::Handle::try_current() {
        Ok(runtime) => {
            let file_reader_open_start = timing_enabled.then(Instant::now);
            let file_reader = input
                .reader()
                .await
                .map_err(|e| crate::Error::DataInvalid {
                    message: format!(
                        "Failed to open vindex file '{}' for range reads: {}",
                        file_name, e
                    ),
                    source: None,
                })?;
            file_reader_open =
                file_reader_open_start.map_or(Duration::ZERO, |start| start.elapsed());
            let source = VindexFileReader::new_with_limiter(
                Arc::new(file_reader),
                runtime,
                range_read_limiter,
                file_size,
                file_name.clone(),
            );
            let range_io_stats = source.range_io_stats();
            let results = execute_vindex_searches(
                io_meta,
                options,
                vector_searches,
                source,
                file_name.clone(),
                VectorIndexSearchContext {
                    parallelism: batch_index_parallelism,
                    list_row_count,
                    metrics: metric_check,
                    metric_file,
                    post_filter,
                    probes,
                },
                permit,
            )
            .await?;
            if let Some(stats) = range_io_stats {
                log_vindex_range_io_stats(&file_name, query_count, &stats);
            }
            results
        }
        Err(_) if allow_buffered_read => {
            let read_start = timing_enabled.then(Instant::now);
            let data = input.read().await.map_err(|e| crate::Error::DataInvalid {
                message: format!("Failed to read vindex index file '{}': {}", file_name, e),
                source: None,
            })?;
            if let Some(start) = read_start {
                full_file_read = Some((start.elapsed(), data.len()));
            }
            execute_vindex_searches(
                io_meta,
                options,
                vector_searches,
                Cursor::new(data),
                file_name.clone(),
                VectorIndexSearchContext {
                    parallelism: batch_index_parallelism,
                    list_row_count,
                    metrics: metric_check,
                    metric_file,
                    post_filter,
                    probes,
                },
                permit,
            )
            .await?
        }
        Err(error) => {
            return Err(crate::Error::UnexpectedError {
                message: "Vector index range reader requires a Tokio runtime".to_string(),
                source: Some(Box::new(error)),
            });
        }
    };
    if let Some((read, returned_bytes)) = full_file_read {
        log::debug!(
            target: "paimon::vector_search",
            "event=paimon_vector_full_file_io backend=vindex file={} nq={} requested_bytes={} returned_bytes={} read_ms={:.3}",
            file_name,
            query_count,
            file_size,
            returned_bytes,
            read.as_secs_f64() * 1000.0,
        );
    }
    if results.len() != query_count {
        return Err(crate::Error::DataInvalid {
            message: format!(
                "Batch vector search backend returned {} results for {} query vectors",
                results.len(),
                query_count
            ),
            source: None,
        });
    }

    let convert = |result: centroid::NativeMatches| match result {
        Some(scored_map) => {
            if max_centroid_label
                .is_some_and(|max_label| scored_map.keys().any(|&id| id > max_label))
            {
                return Err(super::centroid_index::invalid(format!(
                    "Vector candidate in '{file_name}' lies outside its centroid shard"
                )));
            }
            Ok(ScoredRowIds::from_scored_map(scored_map).offset(row_range_start))
        }
        None => Ok(ScoredRowIds::empty()),
    };
    let results = results
        .into_iter()
        .map(convert)
        .collect::<crate::Result<Vec<_>>>()?;
    Ok::<_, crate::Error>((
        results,
        IndexSearchTiming {
            permit_wait,
            file_reader_open,
        },
    ))
}

const RAW_SCORE_MATRIX_MIN_QUERY_COUNT: usize = 4;

const RAW_SCORE_MATRIX_TARGET_ELEMENTS: usize = 1 << 20;
const RAW_COSINE_ABSOLUTE_BLOCK_VECTORS: usize = 256;
const RAW_COSINE_ABSOLUTE_BLOCK_VALUES: usize = 384 * 1024;

const RAW_TOP_K_MIN_PARTITION_SIZE: usize = 1 << 12;

async fn execute_vindex_searches<S: SeekRead + 'static, G: Send + 'static>(
    io_meta: GlobalIndexIOMeta,
    options: HashMap<String, String>,
    vector_searches: Vec<VectorSearch>,
    source: S,
    file_name: String,
    context: VectorIndexSearchContext,
    guard: G,
) -> crate::Result<Vec<centroid::NativeMatches>> {
    if context.post_filter.is_some() {
        return execute_post_filter_vindex_searches(
            io_meta,
            options,
            vector_searches,
            source,
            context,
            guard,
        )
        .await;
    }
    let panic_context = if vector_searches.len() > 1 {
        "vindex global-index batch search task failed"
    } else {
        "vindex global-index search task failed"
    };
    execute_global_index_with_guard(panic_context, guard, move || {
        let mut reader = VindexVectorGlobalIndexReader::new(io_meta, options)
            .with_batch_index_parallelism(context.parallelism)
            .with_list_row_count(context.list_row_count);
        centroid::search_file(
            &mut reader,
            &vector_searches,
            &context.probes,
            source,
            |metadata| {
                context.metrics.check(
                    &context.metric_file,
                    RawVectorMetric::from_vindex(metadata.metric),
                )
            },
        )
        .map_err(|e| crate::Error::DataInvalid {
            message: format!("Failed to read vindex index file '{}': {}", file_name, e),
            source: Some(Box::new(e)),
        })
    })
    .await
}

async fn execute_post_filter_vindex_searches<S: SeekRead + 'static, G: Send + 'static>(
    io_meta: GlobalIndexIOMeta,
    options: HashMap<String, String>,
    vector_searches: Vec<VectorSearch>,
    source: S,
    context: VectorIndexSearchContext,
    guard: G,
) -> crate::Result<Vec<Option<HashMap<u64, f32>>>> {
    let filter = context.post_filter.unwrap();
    let batch_size =
        post_filter::batch_size(vector_searches.iter().map(|q| q.limit).max().unwrap_or(1));
    let mut queries = vector_searches.into_iter().zip(filter.targets);
    let mut reader = VindexVectorGlobalIndexReader::new(io_meta, options)
        .with_batch_index_parallelism(context.parallelism)
        .with_list_row_count(context.list_row_count);
    let mut source = Some(source);
    let mut first_guard = Some(guard);
    let mut results = Vec::new();
    loop {
        let (batch, targets): (Vec<_>, Vec<_>) = queries.by_ref().take(batch_size).unzip();
        if batch.is_empty() {
            return Ok(results);
        }
        let source = source.take();
        let metrics = context.metrics.clone();
        let metric_file = context.metric_file.clone();
        let proven = filter.proven.clone();
        let task = move || {
            let mut rows = reader.visit_batch_vector_search_validated(
                &batch,
                |_| {
                    source.ok_or_else(|| {
                        crate::table::search_task::invalid("Vector reader was not retained")
                    })
                },
                |metadata| {
                    metrics.check(&metric_file, RawVectorMetric::from_vindex(metadata.metric))
                },
            )?;
            if rows.len() != targets.len() {
                return Err(crate::table::search_task::invalid(
                    "Vector index returned wrong query count",
                ));
            }
            if let Some(extra) =
                post_filter::additional_queries(&batch, &targets, proven.as_ref(), |i, ids| {
                    rows[i].as_ref().is_some_and(|scores| {
                        scores.len() as u64 >= ids.len()
                            && ids.iter().all(|id| scores.contains_key(&id))
                    })
                })
            {
                let additional = reader.search_loaded_batch(&extra, None)?;
                if additional.len() != rows.len() {
                    return Err(crate::table::search_task::invalid(
                        "Vector index returned wrong query count",
                    ));
                }
                for (hits, more) in rows.iter_mut().zip(additional) {
                    if let Some(more) = more {
                        hits.get_or_insert_with(HashMap::new).extend(more);
                    }
                }
            }
            Ok((rows, reader, targets))
        };
        // Keep the loaded reader between chunks, but release its search permit
        // before awaiting scalar I/O. Each input query belongs to one chunk.
        let (rows, retained_reader, targets) = if let Some(guard) = first_guard.take() {
            execute_global_index_with_guard("vindex post-filter search failed", guard, task).await?
        } else {
            let permit = acquire_process_global_search_permit(filter.concurrency).await?;
            execute_global_index_with_guard("vindex post-filter search failed", permit, task)
                .await?
        };
        reader = retained_reader;
        let mut candidates = RoaringTreemap::new();
        for scores in rows.iter().flatten() {
            for &id in scores.keys() {
                let global = id
                    .checked_add(filter.from)
                    .filter(|id| *id <= filter.to)
                    .ok_or_else(|| {
                        crate::table::search_task::invalid(
                            "Vector candidate lies outside its shard",
                        )
                    })?;
                candidates.insert(global);
            }
        }
        let matched = post_filter::matching_candidates(
            &filter.table,
            &filter.predicate,
            filter.from,
            filter.proven.as_deref(),
            candidates,
        )
        .await?;
        for (scores, target) in rows.into_iter().zip(targets) {
            results.push(scores.map(|mut scores| {
                scores.retain(|id, _| matched.contains(filter.from + id));
                let retained = ScoredRowIds::from_scored_map(scores).top_k(target);
                retained.row_ids.into_iter().zip(retained.scores).collect()
            }));
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct VectorSearchEvaluation<'a> {
    pub(super) table: Option<&'a super::SnapshotRead>,
    pub(super) file_io: &'a FileIO,
    pub(super) table_path: &'a str,
    pub(super) table_options: &'a HashMap<String, String>,
    pub(super) schema_fields: &'a [DataField],
    pub(super) next_row_id: Option<i64>,
    pub(super) filter: Option<&'a Predicate>,
    pub(super) row_range: Option<&'a RowRange>,
}

#[derive(Default)]
struct VectorMetricState {
    persisted: Option<RawVectorMetric>,
    validated_files: HashSet<String>,
    resolved: Option<RawVectorMetric>,
}

#[derive(Clone)]
struct VectorMetricCheck {
    state: Arc<std::sync::Mutex<VectorMetricState>>,
    requested: Option<RawVectorMetric>,
}

impl VectorMetricCheck {
    fn file_key(file: &IndexFileMeta) -> &str {
        file.external_path.as_deref().unwrap_or(&file.file_name)
    }

    fn lock_state(&self) -> crate::Result<std::sync::MutexGuard<'_, VectorMetricState>> {
        self.state
            .lock()
            .map_err(|error| crate::Error::UnexpectedError {
                message: format!("Vector metric validation lock poisoned: {error}"),
                source: None,
            })
    }

    fn check(&self, file: &str, metric: RawVectorMetric) -> crate::Result<()> {
        if self.requested.is_some_and(|requested| requested != metric) {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Query vector metric {:?} does not match index metric {metric:?}",
                    self.requested
                ),
            });
        }
        let mut state = self.lock_state()?;
        if state.persisted.is_some_and(|previous| previous != metric) {
            return Err(crate::Error::DataInvalid {
                message: "Cannot merge vector indexes with different metrics".to_string(),
                source: None,
            });
        }
        state.persisted = Some(metric);
        if !state.validated_files.contains(file) {
            state.validated_files.insert(file.to_owned());
        }
        Ok(())
    }
}

struct VectorIndexSearchContext {
    parallelism: usize,
    list_row_count: Option<u64>,
    probes: Vec<centroid::Probe>,
    metrics: VectorMetricCheck,
    metric_file: String,
    post_filter: Option<VectorIndexPostFilter>,
}

struct VectorIndexPostFilter {
    proven: Option<Arc<RoaringTreemap>>,
    table: super::SnapshotRead,
    predicate: Predicate,
    from: u64,
    to: u64,
    targets: Vec<usize>,
    concurrency: usize,
}

#[derive(Default)]
struct IndexSearchTiming {
    permit_wait: Duration,
    file_reader_open: Duration,
}

#[cfg(test)]
async fn evaluate_vector_search(
    evaluation: VectorSearchEvaluation<'_>,
    index_entries: &[IndexManifestEntry],
    vector_search: &VectorSearch,
) -> crate::Result<Vec<RowRange>> {
    let results = evaluate_batch_vector_search(
        evaluation,
        index_entries,
        std::slice::from_ref(vector_search),
    )
    .await?;
    crate::table::vector_search_common::take_only_result(results, "vector search")?.to_row_ranges()
}

/// Search pre-filters and coverage planning use the same single-field indexes.
pub(super) fn scalar_filter_scanner(
    evaluation: VectorSearchEvaluation<'_>,
    entries: &[IndexManifestEntry],
) -> crate::Result<Option<GlobalIndexScanner>> {
    // Restrict scanner validation to metadata and options for referenced fields.
    let field_ids = evaluation.filter.map(|filter| {
        let mut leaf_refs = Vec::new();
        crate::arrow::residual::collect_predicate_leaf_refs(filter, &mut leaf_refs);
        leaf_refs
            .into_iter()
            .filter_map(|(column, _)| find_field_id_by_name(evaluation.schema_fields, column))
            .collect::<HashSet<_>>()
    });
    if field_ids.as_ref().is_some_and(HashSet::is_empty) {
        return Ok(None);
    }
    // Java search pre-filters use per-column coverage and exclude multi-field
    // definitions, even though ordinary table scans can use composite indexes.
    let scalar_entries: Vec<_> = entries
        .iter()
        .filter(|entry| entry.kind == FileKind::Add)
        .filter(|entry| {
            scalar_search_field_id(&entry.index_file, evaluation.schema_fields)
                .is_some_and(|id| field_ids.as_ref().is_none_or(|ids| ids.contains(&id)))
        })
        .cloned()
        .collect();
    if scalar_entries.is_empty() {
        return Ok(None);
    }
    let resolved = GlobalIndexScanner::read_defaults(
        evaluation.table_options,
        &scalar_entries,
        evaluation.schema_fields,
    )?;
    let core = CoreOptions::new(&resolved);
    let scanner = GlobalIndexScanner::create_with_fm_options(
        evaluation.file_io,
        evaluation.table_path,
        core.global_index_thread_num()?,
        core.btree_index_fallback_scan_max_size()?,
        core.bitmap_index_fallback_scan_max_size()?,
        &scalar_entries,
        evaluation.schema_fields,
        if scalar_entries
            .iter()
            .any(|entry| entry.index_file.index_type.eq_ignore_ascii_case("fm"))
        {
            crate::fm_index::FMOptions::from_options(&resolved)?.read
        } else {
            crate::fm_index::FMReadOptions::default()
        },
    )?;
    scanner
        .map(|scanner| scanner.with_field_options(evaluation.table_options, &scalar_entries))
        .transpose()
}

/// None selects one ANN query followed by exact candidate filtering.
async fn scalar_matched_row_ids(
    evaluation: VectorSearchEvaluation<'_>,
    entries: &[IndexManifestEntry],
    vector_ranges: &[RowRange],
    filter: &Predicate,
    planned_raw_ranges: Option<&[RowRange]>,
    proven: &mut RoaringTreemap,
) -> crate::Result<Option<RoaringTreemap>> {
    let evaluation = VectorSearchEvaluation {
        filter: Some(filter),
        ..evaluation
    };
    let Some(scanner) = scalar_filter_scanner(evaluation, entries)? else {
        return Ok(None);
    };
    let scanner = scanner.for_search_ranges(vector_ranges);
    let Some(answer) = scanner.indexed_predicate_matches(filter).await? else {
        *proven = post_filter::proven_matches(&scanner, filter, vector_ranges).await?;
        return Ok(None);
    };
    let ranges = intersect_sorted_ranges(&answer.ranges, vector_ranges);
    // With an exact answer, only rows in `candidate_ranges` still need the data;
    // the rest are proven matches whether or not refinement is enabled.
    let (mut matched, mut candidates) = if answer.exact {
        let candidates = intersect_sorted_ranges(&answer.candidate_ranges, &ranges);
        let mut matched = scalar_row_ids(&ranges)?;
        matched -= scalar_row_ids(&candidates)?;
        (matched, candidates)
    } else {
        (RoaringTreemap::new(), ranges)
    };
    if !candidates.is_empty()
        && !CoreOptions::new(evaluation.table_options).global_index_filter_refine_from_data()
    {
        matched |= post_filter::proven_matches(&scanner, filter, vector_ranges).await?;
        log::warn!("Scalar global index only provides candidates for {filter:?}; global-index.filter.refine-from-data is false, so indexed candidates are excluded");
        candidates.clear();
    }
    // A late filter can expose gaps the planner could not have scheduled.
    // Only refine rows inside the selected vector splits, excluding raw work
    // the plan already owns. These rows need a data read even without refinement.
    if let Some(raw) = planned_raw_ranges {
        let gaps = super::source::exclude_row_ranges(vector_ranges, &answer.indexed_coverage);
        candidates.extend(super::source::exclude_row_ranges(&gaps, raw));
    }
    if candidates.is_empty() {
        return Ok(Some(matched));
    }
    let table = evaluation.table.ok_or_else(|| crate::Error::DataInvalid {
        message: "Scalar vector filter refinement requires table context".to_string(),
        source: None,
    })?;
    let table = table.with_options(HashMap::from([(
        "scalar-index.search-mode".into(),
        "full".into(),
    )]));
    matched |=
        matching_row_ids_for_filter(&table, filter, Some(merge_row_ranges(candidates))).await?;
    Ok(Some(matched))
}

pub(super) fn scalar_row_ids(ranges: &[RowRange]) -> crate::Result<RoaringTreemap> {
    let mut row_ids = RoaringTreemap::new();
    for range in ranges {
        let start = u64::try_from(range.from()).map_err(|_| crate::Error::DataInvalid {
            message: "Scalar vector index returned a negative row ID".to_string(),
            source: None,
        })?;
        let end = u64::try_from(range.to()).map_err(|_| crate::Error::DataInvalid {
            message: "Scalar vector index returned a negative row ID".to_string(),
            source: None,
        })?;
        row_ids.insert_range(start..=end);
    }
    Ok(row_ids)
}

#[cfg(test)]
async fn evaluate_batch_vector_search(
    evaluation: VectorSearchEvaluation<'_>,
    index_entries: &[IndexManifestEntry],
    vector_searches: &[VectorSearch],
) -> crate::Result<Vec<ScoredRowIds>> {
    evaluate_batch_vector_search_with_executor(
        evaluation,
        index_entries,
        vector_searches,
        None,
        None,
        &[],
        false,
    )
    .await
}

async fn evaluate_batch_vector_search_with_executor(
    evaluation: VectorSearchEvaluation<'_>,
    index_entries: &[IndexManifestEntry],
    vector_searches: &[VectorSearch],
    executor: Option<&dyn SearchTaskExecutor>,
    sources: Option<&[crate::table::SearchScanSplit]>,
    scalar_prefilter_ranges: &[RowRange],
    max_sim: bool,
) -> crate::Result<Vec<ScoredRowIds>> {
    let row_range = evaluation.row_range;
    let timing_enabled = vector_search_timing_enabled();
    let total_start = timing_enabled.then(Instant::now);
    if vector_searches.is_empty() {
        return Ok(Vec::new());
    }

    let core_options = CoreOptions::new(evaluation.table_options);
    let field_name = &vector_searches[0].field_name;
    if vector_searches
        .iter()
        .any(|vector_search| vector_search.field_name != *field_name)
    {
        return Err(crate::Error::DataInvalid {
            message: "Batch vector search requires all query vectors to use the same field"
                .to_string(),
            source: None,
        });
    }
    let range_search = vector_searches[0].distance_range.is_some();
    let search_options = vector_searches[0].options.clone();
    if vector_searches
        .iter()
        .any(|vector_search| vector_search.options != search_options)
    {
        return Err(crate::Error::DataInvalid {
            message: "Batch vector search requires all query vectors to use the same options"
                .to_string(),
            source: None,
        });
    }

    // Java's scan overlays query options for the vector/scalar search modes.
    let mut effective_options = evaluation.table_options.clone();
    effective_options.extend(search_options.clone());
    let effective_core = CoreOptions::new(&effective_options);
    let search_mode = effective_core.vector_index_search_mode()?;

    let result_count = if max_sim { 1 } else { vector_searches.len() };
    let Some(field) = evaluation
        .schema_fields
        .iter()
        .find(|field| field.name() == field_name)
    else {
        return Ok(vec![ScoredRowIds::empty(); result_count]);
    };
    let field_id = field.id();
    let list_scoring = crate::vindex::multi_vector::embedding_type(field.data_type()).map(|_| {
        if max_sim {
            ListScoring::MaxSim
        } else {
            ListScoring::Independent
        }
    });

    // A range can contain only raw rows. Their scores still use the column's
    // persisted metric, including indexes outside the requested interval.
    let mut vector_entries = vector_candidates(index_entries, field_id);
    let (mut vector_search_entries, mut centroid_files) = centroid::plan(&vector_entries)?;
    let raw_index_type = sources
        .into_iter()
        .flatten()
        .find_map(|source| match source {
            crate::table::SearchScanSplit::Raw { index_type, .. } => index_type.as_deref(),
            _ => None,
        });
    let mut configurations = search_configurations(
        evaluation.table_options,
        &search_options,
        field_name,
        &vector_search_entries,
        raw_index_type,
    )?;
    if let Some(range) = row_range {
        let overlaps = |entry: &&IndexManifestEntry| {
            let meta = entry.index_file.global_index_meta.as_ref().unwrap();
            range.overlaps_inclusive(meta.row_range_start, meta.row_range_end)
        };
        vector_entries.retain(overlaps);
        vector_search_entries.retain(overlaps);
        centroid_files.retain(|_, group| overlaps(&group.router));
    }

    if sources.is_none() && vector_entries.is_empty() && search_mode == GlobalIndexSearchMode::Fast
    {
        return Ok(vec![ScoredRowIds::empty(); result_count]);
    }

    let mut extra_files = crate::vector_index::group_files(&mut vector_search_entries);
    let index_ranges = |entries: &[&IndexManifestEntry]| {
        merge_row_ranges(
            entries
                .iter()
                .map(|entry| {
                    let meta = entry.index_file.global_index_meta.as_ref().unwrap();
                    RowRange::new(meta.row_range_start, meta.row_range_end)
                })
                .collect(),
        )
    };
    let vector_ranges = index_ranges(&vector_entries);
    let mut indexed_searches = Cow::Borrowed(vector_searches);
    // Source plans carry global payload addresses, without retaining the
    // planner's partition predicate or its serialized partition rows. Restrict
    // ANN candidates from fixed-snapshot data metadata; the raw path applies
    // the full predicate itself and must keep its original source ranges.
    if sources.is_some() && !vector_ranges.is_empty() {
        if let (Some(table), Some(filter)) = (evaluation.table, evaluation.filter) {
            let (partition, _) = crate::table::bucket_filter::split_partition_and_data_predicates(
                filter.clone(),
                table.schema().fields(),
                table.schema().partition_keys(),
            );
            if let Some(partition) = partition {
                // The split helper projects onto the partition row, while the
                // source scan expects positions in the complete table schema.
                let mapping = table
                    .schema()
                    .partition_keys()
                    .iter()
                    .map(|name| {
                        table
                            .schema()
                            .fields()
                            .iter()
                            .position(|field| field.name() == name)
                    })
                    .collect::<Vec<_>>();
                let partition = partition.remap_field_index(&mapping).ok_or_else(|| {
                    crate::Error::DataInvalid {
                        message: "Cannot map source partition filter to table fields".into(),
                        source: None,
                    }
                })?;
                let partition_ids = Arc::new(
                    super::search_scan_split::partition_row_ids_for_search_sources(
                        table,
                        &partition,
                        vector_ranges.clone(),
                    )
                    .await?,
                );
                for search in indexed_searches.to_mut() {
                    let selected = match search.effective_include_row_ids() {
                        Some(include) => Arc::new(partition_ids.as_ref() & include),
                        None => Arc::clone(&partition_ids),
                    };
                    search.set_shared_include_row_ids(selected);
                }
            }
        }
    }
    if !range_search {
        post_filter::candidates_factor(&effective_options)?;
    }
    let mut post_filter_predicate = None;
    let mut proven = RoaringTreemap::new();
    // Partition predicates have already pruned manifest entries. They do not
    // make an otherwise exact scalar lookup candidate-only.
    let scalar_filter = evaluation.filter.and_then(|filter| match evaluation.table {
        Some(table) => {
            let data = crate::table::bucket_filter::split_partition_and_data_predicates(
                filter.clone(),
                table.schema().fields(),
                table.schema().partition_keys(),
            )
            .1;
            (!data.is_empty()).then(|| Predicate::and(data))
        }
        None => Some(filter.clone()),
    });
    let scalar_search_mode = scalar_filter
        .as_ref()
        .map(|_| effective_core.scalar_prefilter_search_mode())
        .transpose()?;
    let mut centroid_filters = HashMap::new();
    if let (Some(table), Some(filter)) = (evaluation.table, &scalar_filter) {
        let mut catalog_schema = None;
        for (&name, group) in &centroid_files {
            if let Some(bound) = super::centroid_scalar::ScalarPredicate::for_generation(
                table,
                group,
                filter,
                &mut catalog_schema,
            )
            .await?
            {
                centroid_filters.insert(name, bound);
            }
        }
    }
    let vector_entry_count = vector_search_entries.len();
    let (prefiltered_entries, regular_entries): (Vec<_>, Vec<_>) = vector_search_entries
        .into_iter()
        .partition(|entry| centroid_filters.contains_key(entry.index_file.file_name.as_str()));
    // A centroid bitmap filters only its own index, even when another shard covers the same rows.
    let centroid_filter_ranges = index_ranges(&prefiltered_entries);
    let regular_ranges = if prefiltered_entries.is_empty() {
        vector_ranges.clone()
    } else {
        index_ranges(&regular_entries)
    };
    let deletion_vector_start = timing_enabled.then(Instant::now);
    let deleted_row_index = if core_options.deletion_vectors_enabled() {
        match evaluation.table {
            Some(table) => {
                let ranges = if sources.is_some() {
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
    let deletion_vector = deletion_vector_start.map_or(Duration::ZERO, |start| start.elapsed());

    // Java only probes scalar index files intersecting live vector rows.
    // A fully deleted range must not veto a lookup in another range.
    let regular_ranges = match &deleted_row_index {
        Some(deleted) => super::source::exclude_row_ranges(&regular_ranges, deleted.ranges()),
        None => regular_ranges,
    };
    let planned_raw_ranges = sources.map(|sources| {
        sources
            .iter()
            .filter_map(|source| match source {
                crate::table::SearchScanSplit::Raw { row_ranges, .. } => {
                    Some(row_ranges.as_slice())
                }
                _ => None,
            })
            .flatten()
            .cloned()
            .collect::<Vec<_>>()
    });
    let before_scalar_filter = (!centroid_filters.is_empty()).then(|| indexed_searches.clone());
    if let Some(filter) = scalar_filter
        .as_ref()
        .filter(|_| !regular_ranges.is_empty())
    {
        let mut matches = if range_search {
            None
        } else {
            scalar_matched_row_ids(
                evaluation,
                index_entries,
                &regular_ranges,
                filter,
                planned_raw_ranges
                    .as_deref()
                    .filter(|_| scalar_search_mode != Some(GlobalIndexSearchMode::Fast)),
                &mut proven,
            )
            .await?
        };
        // Range searches and plugins need exact include IDs before ranking.
        if matches.is_none()
            && (range_search
                || regular_entries
                    .iter()
                    .any(|e| crate::vector_index::factory(&e.index_file.index_type).is_some()))
        {
            let table = evaluation
                .table
                .ok_or_else(|| crate::Error::ConfigInvalid {
                    message: "Vector prefiltering requires table context".into(),
                })?;
            matches = Some(matching_row_ids_for_filter(table, filter, Some(regular_ranges)).await?);
        }
        match matches {
            Some(row_ids) => {
                let row_ids = Arc::new(row_ids);
                for search in indexed_searches.to_mut() {
                    if let Some(include) = search.effective_include_row_ids() {
                        search.set_shared_include_row_ids(Arc::new(row_ids.as_ref() & include));
                    } else {
                        search.set_shared_include_row_ids(Arc::clone(&row_ids));
                    }
                }
            }
            None => post_filter_predicate = evaluation.filter.cloned(),
        }
    }

    let max_limit = vector_searches
        .iter()
        .map(|vector_search| vector_search.limit)
        .max()
        .unwrap_or(0);
    let mut refine_factor = 0;
    let mut requested_metric = None;
    for group in configurations.values_mut() {
        let config = &group.options;
        let kind = config.resolved.index_type.as_deref();
        if let Some(metric) =
            resolved_vector_metric_override(&config.query_options, field_name, kind)?
        {
            if requested_metric
                .replace(metric)
                .is_some_and(|previous| previous != metric)
            {
                return Err(crate::Error::ConfigInvalid {
                    message: "Conflicting query vector metrics".into(),
                });
            }
        }
        if let Some(kind) = kind.filter(|_| !range_search && vector_entry_count > 0) {
            group.refine_factor = super::vector_search_common::resolved_refine_factor(
                &config.query_options,
                &config.resolved.options,
                field_name,
                kind,
            )?;
        }
        if group.refine_factor == 0 && list_scoring.is_some() {
            group.refine_factor = if max_sim { 4 } else { 1 };
        }
        refine_factor = refine_factor.max(group.refine_factor);
    }
    let index_search_limit = indexed_search_limit(max_limit, refine_factor)?;

    let mut vector_search_plans = localize_vector_plans(&regular_entries, &indexed_searches)?;
    if let Some(before_scalar_filter) = &before_scalar_filter {
        vector_search_plans.extend(localize_vector_plans(
            &prefiltered_entries,
            before_scalar_filter,
        )?);
    }
    if list_scoring.is_some()
        && requested_metric.is_some_and(|metric| metric != RawVectorMetric::Cosine)
    {
        return Err(crate::vindex::multi_vector::invalid(
            "MultiVector searches require cosine similarity",
        ));
    }
    let metric_check = VectorMetricCheck {
        state: Default::default(),
        requested: list_scoring
            .map(|_| RawVectorMetric::Cosine)
            .or(requested_metric),
    };
    let mut permit_wait = Duration::ZERO;
    let mut file_reader_open = Duration::ZERO;
    let mut index_search = Duration::ZERO;
    let mut merge = Duration::ZERO;
    let mut refine = Duration::ZERO;
    let mut raw_fallback = Duration::ZERO;
    let mut merged = vec![ScoredRowIds::empty(); vector_searches.len()];
    if !vector_search_plans.is_empty() {
        let index_search_start = timing_enabled.then(Instant::now);
        let concurrency = core_options.global_index_thread_num()?;
        if concurrency > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Global index thread count must not exceed {}",
                    tokio::sync::Semaphore::MAX_PERMITS
                ),
                source: None,
            });
        }
        ensure_global_index_executor_capacity(concurrency);
        let (batch_index_parallelism, range_read_concurrency) =
            vindex_concurrency_limits(&core_options, vector_entries.len(), concurrency)?;
        let range_read_limiter = RangeReadLimiter::new(range_read_concurrency);
        // Keep the proof with its shard so the worker can skip covered
        // searches and avoid fetching already confirmed rows.
        let proven_by_shard = if proven.is_empty() {
            Vec::new()
        } else {
            let ranges = vector_search_plans
                .iter()
                .map(|(entry, _)| {
                    let meta = entry.index_file.global_index_meta.as_ref().unwrap();
                    (meta.row_range_start, meta.row_range_end)
                })
                .collect::<Vec<_>>();
            localize_shared_include_row_ids(&proven, &ranges)?
        };
        let mut proofs = proven_by_shard.into_iter();
        let mut works = vector_search_plans
            .into_iter()
            .map(|(entry, shared_local_filter)| {
                let proven = proofs.next().flatten().map(Arc::new);
                let name = entry.index_file.file_name.as_str();
                let centroid_files: Vec<_> = centroid_files
                    .remove(name)
                    .map(|group| group.files.into_iter().cloned().collect())
                    .unwrap_or_default();
                let meta = entry.index_file.global_index_meta.as_ref().unwrap();
                let prefilter_deleted =
                    range_search || !centroid_files.is_empty() || list_scoring.is_some();
                let deleted = deleted_row_index.as_ref();
                let centroid_filter =
                    centroid_filters
                        .remove(name)
                        .map(|predicate| centroid::ScalarWork {
                            predicate,
                            deleted: deleted
                                .map(|index| {
                                    index.intersected_ranges(
                                        meta.row_range_start,
                                        meta.row_range_end,
                                    )
                                })
                                .unwrap_or_default(),
                        });
                // Reserve centroid and MultiVector candidate budgets for live rows.
                let live_rows = if prefilter_deleted && centroid_filter.is_none() {
                    deleted
                        .and_then(|deleted| {
                            local_live_row_ids(deleted, meta.row_range_start, meta.row_range_end)
                        })
                        .map(Arc::new)
                } else {
                    None
                };
                let group = &configurations[&Some(entry.index_file.index_type.as_str())];
                let group_limit = indexed_search_limit(max_limit, group.refine_factor)?;
                let (searches, filter, index_limit) = if centroid_filter.is_some() {
                    (
                        before_scalar_filter.as_ref().unwrap().as_ref(),
                        None,
                        group_limit,
                    )
                } else {
                    let limit = search_limit_with_deleted_rows(
                        group_limit,
                        meta.row_range_start,
                        meta.row_range_end,
                        if prefilter_deleted { None } else { deleted },
                    );
                    (
                        indexed_searches.as_ref(),
                        post_filter_predicate.clone(),
                        limit,
                    )
                };
                let index_limit = if range_search {
                    index_limit
                } else {
                    index_limit.min(i32::MAX as usize)
                };
                let mut searches = searches.to_vec();
                let restrict_to_live = |rows| {
                    Arc::new(match &live_rows {
                        Some(live) => rows & live.as_ref(),
                        None => rows,
                    })
                };
                let shared_local_filter = shared_local_filter.map(&restrict_to_live);
                for search in &mut searches {
                    search.limit = index_limit;
                    let local = match shared_local_filter.as_ref() {
                        Some(local) => Some(Arc::clone(local)),
                        None => search
                            .effective_include_row_ids()
                            .map(|include| {
                                localize_include_row_ids(
                                    include,
                                    meta.row_range_start,
                                    meta.row_range_end,
                                )
                            })
                            .transpose()?
                            .map(&restrict_to_live)
                            .or_else(|| live_rows.clone()),
                    };
                    // Work in local index coordinates. A range covering the whole shard
                    // needs no bitmap, even when its upper bound is i64::MAX.
                    let local = if let Some(range) = row_range
                        .filter(|r| r.from() > meta.row_range_start || r.to() < meta.row_range_end)
                    {
                        let from =
                            (range.from().max(meta.row_range_start) - meta.row_range_start) as u64;
                        let to = (range.to().min(meta.row_range_end) - meta.row_range_start) as u64;
                        let scoped = if let Some(local) = local {
                            let mut bitmap = (*local).clone();
                            bitmap.remove_range(..from);
                            bitmap.remove_range(to + 1..);
                            bitmap
                        } else {
                            let mut bitmap = RoaringTreemap::new();
                            bitmap.insert_range(from..=to);
                            bitmap
                        };
                        Some(Arc::new(scoped))
                    } else {
                        local
                    };
                    if let Some(local) = local {
                        search.set_shared_include_row_ids(local);
                    }
                }
                Ok::<_, crate::Error>(VectorIndexWork {
                    proven,
                    entry: entry.clone(),
                    extra_files: extra_files.remove(name).unwrap_or_default(),
                    centroid_files,
                    centroid_filter,
                    queries: searches,
                    resolved: group.options.resolved.clone(),
                    top_ks: if filter.is_some() {
                        vector_searches.iter().map(|query| query.limit).collect()
                    } else {
                        Vec::new()
                    },
                    filter,
                })
            });
        let results = if let Some(executor) = executor {
            let table = evaluation.table.ok_or_else(|| {
                crate::table::search_task::invalid("Remote vector search needs a table")
            })?;
            let mut results = Vec::new();
            loop {
                let mut tasks = Vec::new();
                let mut metric_files = Vec::new();
                for work in works.by_ref().take(SEARCH_TASK_WINDOW) {
                    let work = work?;
                    metric_files
                        .push(VectorMetricCheck::file_key(&work.entry.index_file).to_owned());
                    let mut proven = Vec::new();
                    if let Some(ids) = work.proven {
                        ids.serialize_into(&mut proven).map_err(|error| {
                            crate::table::search_task::invalid(error.to_string())
                        })?;
                    }
                    let work = VectorIndexTask {
                        proven,
                        entry: work.entry,
                        extra_files: work.extra_files,
                        centroid_files: work.centroid_files,
                        centroid_filter: work.centroid_filter,
                        queries: TaskVectorQueries::capture(&work.queries)?,
                        resolved: work.resolved,
                        filter: work.filter,
                        top_ks: work.top_ks,
                    };
                    tasks.push(SearchTask::new(
                        table,
                        if range_search && work.centroid_filter.is_some() {
                            "vector-range-index-centroid-scalar"
                        } else if range_search {
                            "vector-range-index"
                        } else if work.centroid_filter.is_some() {
                            "vector-index-centroid-scalar"
                        } else if !work.centroid_files.is_empty() {
                            "vector-index-centroid"
                        } else if list_scoring.is_some() {
                            "vector-index-multivector"
                        } else if work.filter.is_some() {
                            "vector-index-filtered"
                        } else {
                            "vector-index"
                        },
                        serde_json::to_value(work).map_err(|error| {
                            crate::table::search_task::invalid(error.to_string())
                        })?,
                    )?);
                }
                if tasks.is_empty() {
                    break;
                }
                for (file, value) in metric_files
                    .iter()
                    .zip(execute_tasks(executor, tasks).await?)
                {
                    let result: VectorTaskScores = serde_json::from_value(value)
                        .map_err(|error| crate::table::search_task::invalid(error.to_string()))?;
                    let rows = result.restore_index_scores(file, &metric_check, vector_searches)?;
                    if rows.len() != vector_searches.len() {
                        return Err(crate::table::search_task::invalid(
                            "Vector index task returned wrong query count",
                        ));
                    }
                    results.push((rows, IndexSearchTiming::default()));
                }
            }
            results
        } else {
            let futures = works.map(|work| {
                let metric_check = metric_check.clone();
                let range_read_limiter = range_read_limiter.clone();
                async move {
                    centroid::execute_work(
                        evaluation,
                        work?,
                        metric_check,
                        range_read_limiter,
                        batch_index_parallelism,
                    )
                    .await
                }
            });
            drain_indexed_jobs(futures, concurrency).await?
        };
        index_search = index_search_start.map_or(Duration::ZERO, |start| start.elapsed());
        let merge_start = timing_enabled.then(Instant::now);
        for (per_entry, entry_timing) in results {
            permit_wait = permit_wait.saturating_add(entry_timing.permit_wait);
            file_reader_open = file_reader_open.saturating_add(entry_timing.file_reader_open);
            for (merged, mut result) in merged.iter_mut().zip(per_entry) {
                merged.row_ids.append(&mut result.row_ids);
                merged.scores.append(&mut result.scores);
            }
        }
        merge = merge_start.map_or(Duration::ZERO, |start| start.elapsed());
    }

    if let Some(mode) = list_scoring {
        let refine_start = timing_enabled.then(Instant::now);
        let candidates = merged
            .into_iter()
            .map(|result| {
                let result = result.without_deleted_row_ranges(deleted_row_index.as_ref())?;
                Ok(match mode {
                    ListScoring::Independent => result.top_k(index_search_limit),
                    ListScoring::MaxSim => result,
                })
            })
            .collect::<crate::Result<Vec<_>>>()?;
        merged =
            rerank_list_candidates(evaluation, vector_searches, mode, candidates, executor).await?;
        refine = refine_start.map_or(Duration::ZERO, |start| start.elapsed());
    } else if refine_factor != 0 {
        let refine_start = timing_enabled.then(Instant::now);
        if let Some(deleted) = deleted_row_index.as_ref() {
            for result in &mut merged {
                *result = result.without_deleted_row_ranges(Some(deleted))?;
            }
        }
        merged = maybe_rerank_indexed_batch_results(
            evaluation,
            index_entries,
            field_id,
            &metric_check,
            vector_searches,
            merged,
            index_search_limit,
            executor,
            &configurations,
        )
        .await?;
        refine = refine_start.map_or(Duration::ZERO, |start| start.elapsed());
    }

    if sources.is_some()
        || search_mode != GlobalIndexSearchMode::Fast
        || scalar_search_mode.is_some_and(|mode| mode != GlobalIndexSearchMode::Fast)
    {
        let raw_fallback_start = timing_enabled.then(Instant::now);
        let mut raw_ranges = if let Some(raw_ranges) = planned_raw_ranges {
            raw_ranges
        } else {
            let detail_ranges = if search_mode == GlobalIndexSearchMode::Detail
                || scalar_search_mode == Some(GlobalIndexSearchMode::Detail)
            {
                let table = evaluation.table.ok_or_else(|| crate::Error::DataInvalid {
                    message: "Vector raw search in detail mode requires table context".to_string(),
                    source: None,
                })?;
                detail_data_ranges_for_table(table).await?
            } else {
                Vec::new()
            };
            let field_ids = HashSet::from([field_id]);
            let mut ranges = unindexed_ranges_for_global_index_entries(
                index_entries,
                &field_ids,
                search_mode,
                evaluation.next_row_id,
                &detail_ranges,
                is_vector_global_index_file,
            );
            if let (Some(filter), Some(scalar_mode), None) =
                (&scalar_filter, scalar_search_mode, &post_filter_predicate)
            {
                let mut scalar_ranges = scalar_unindexed_ranges(
                    evaluation,
                    index_entries,
                    filter,
                    scalar_mode,
                    &detail_ranges,
                )
                .await?;
                // Scalar FULL/DETAIL also recover gaps inside vector coverage. In
                // vector FAST they must not expand beyond the indexed corpus.
                if search_mode == GlobalIndexSearchMode::Fast {
                    scalar_ranges = intersect_sorted_ranges(&scalar_ranges, &vector_ranges);
                }
                ranges.extend(super::source::exclude_row_ranges(
                    &scalar_ranges,
                    &centroid_filter_ranges,
                ));
            }
            ranges
        };
        if let Some(range) = row_range {
            raw_ranges = raw_ranges
                .iter()
                .filter_map(|r| r.intersect_inclusive(range.from(), range.to()))
                .collect();
        }
        raw_ranges = merge_row_ranges(raw_ranges);
        if !scalar_prefilter_ranges.is_empty() && !centroid_filter_ranges.is_empty() {
            let covered = intersect_sorted_ranges(scalar_prefilter_ranges, &centroid_filter_ranges);
            raw_ranges = super::source::exclude_row_ranges(&raw_ranges, &covered);
        }
        if !raw_ranges.is_empty() {
            let table = evaluation.table.ok_or_else(|| crate::Error::DataInvalid {
                message: "Vector raw search requires table context".to_string(),
                source: None,
            })?;
            let metric_start = timing_enabled.then(Instant::now);
            let metric = if list_scoring.is_some() {
                RawVectorMetric::Cosine
            } else {
                resolve_raw_vector_metric_resolved(
                    evaluation,
                    &configurations,
                    index_entries,
                    field_id,
                    field_name,
                    &metric_check,
                )
                .await?
            };
            let metric_resolve = metric_start.map_or(Duration::ZERO, |start| start.elapsed());
            let (raw_results, raw_timing) = read_raw_vector_scores(
                table,
                vector_searches,
                &raw_ranges,
                metric,
                evaluation.filter,
                executor,
                list_scoring,
            )
            .await?;
            if let Some(raw_timing) = raw_timing {
                log::debug!(
                    target: "paimon::vector_search",
                    "event=paimon_vector_raw_fallback nq={} row_ranges={} metric_resolve_ms={:.3} raw_plan_ms={:.3} split_count={} file_count={} raw_stream_wait_ms={:.3} raw_score_cpu_ms={:.3} arrow_batches={} arrow_rows={} total_raw_read_ms={:.3}",
                    vector_searches.len(),
                    raw_ranges.len(),
                    metric_resolve.as_secs_f64() * 1000.0,
                    raw_timing.plan.as_secs_f64() * 1000.0,
                    raw_timing.split_count,
                    raw_timing.file_count,
                    raw_timing.stream_wait.as_secs_f64() * 1000.0,
                    raw_timing.score_cpu.as_secs_f64() * 1000.0,
                    raw_timing.batch_count,
                    raw_timing.row_count,
                    raw_timing.total.as_secs_f64() * 1000.0,
                );
            }
            for (query_index, result) in raw_results.iter().enumerate() {
                merged[query_index] = merged[query_index].or(result);
            }
        }
        raw_fallback = raw_fallback_start.map_or(Duration::ZERO, |start| start.elapsed());
    }

    let finalize_start = timing_enabled.then(Instant::now);
    let results = merged
        .into_iter()
        .zip(vector_searches)
        .map(|(result, vector_search)| {
            Ok(result
                .without_deleted_row_ranges(deleted_row_index.as_ref())?
                .top_k(vector_search.limit))
        })
        .collect::<crate::Result<Vec<_>>>()?;
    let finalize = finalize_start.map_or(Duration::ZERO, |start| start.elapsed());
    if let Some(total_start) = total_start {
        let total = total_start.elapsed();
        let children = deletion_vector
            .saturating_add(index_search)
            .saturating_add(merge)
            .saturating_add(refine)
            .saturating_add(raw_fallback)
            .saturating_add(finalize);
        let result_count = results
            .iter()
            .map(|result| result.row_ids.len())
            .sum::<usize>();
        log::debug!(
            target: "paimon::vector_search",
            "event=paimon_vector_search_evaluate nq={} index_entries={} index_files={} result_count={} refine_factor={} total_ms={:.3} deletion_vector_ms={:.3} index_search_ms={:.3} global_permit_wait_sum_ms={:.3} file_reader_open_sum_ms={:.3} merge_ms={:.3} refine_ms={:.3} raw_fallback_ms={:.3} finalize_ms={:.3} unattributed_ms={:.3}",
            vector_searches.len(),
            index_entries.len(),
            vector_entry_count,
            result_count,
            refine_factor,
            total.as_secs_f64() * 1000.0,
            deletion_vector.as_secs_f64() * 1000.0,
            index_search.as_secs_f64() * 1000.0,
            permit_wait.as_secs_f64() * 1000.0,
            file_reader_open.as_secs_f64() * 1000.0,
            merge.as_secs_f64() * 1000.0,
            refine.as_secs_f64() * 1000.0,
            raw_fallback.as_secs_f64() * 1000.0,
            finalize.as_secs_f64() * 1000.0,
            total.saturating_sub(children).as_secs_f64() * 1000.0,
        );
    }
    Ok(results)
}

/// Recover partial row coverage only when an index can evaluate the predicate.
/// An unsupported predicate uses post-filtering and needs no scalar-gap scan.
pub(super) async fn scalar_unindexed_ranges(
    evaluation: VectorSearchEvaluation<'_>,
    entries: &[IndexManifestEntry],
    filter: &Predicate,
    search_mode: GlobalIndexSearchMode,
    data_ranges: &[RowRange],
) -> crate::Result<Vec<RowRange>> {
    if search_mode == GlobalIndexSearchMode::Fast {
        return Ok(Vec::new());
    }
    let evaluation = VectorSearchEvaluation {
        filter: Some(filter),
        ..evaluation
    };
    let data_ranges = scalar_coverage_gaps(
        evaluation,
        entries,
        &HashSet::new(),
        search_mode,
        data_ranges,
    );
    if data_ranges.is_empty() {
        return Ok(Vec::new());
    }
    let Some(scanner) = scalar_filter_scanner(evaluation, entries)? else {
        return Ok(Vec::new());
    };
    // Coverage and execution must agree on compatible readers and budgets.
    let scanner = scanner.for_search_ranges(&data_ranges);
    if !scanner.has_partial_leaf_coverage(filter, search_mode, evaluation.next_row_id, &data_ranges)
    {
        return Ok(Vec::new());
    }
    let Some(coverage) = scanner.matching_indexed_coverage(filter).await? else {
        return Ok(Vec::new());
    };
    Ok(unindexed_ranges_for_indexed_coverage(
        &coverage,
        search_mode,
        evaluation.next_row_id,
        &data_ranges,
    ))
}

pub(super) fn scalar_coverage_gaps(
    evaluation: VectorSearchEvaluation<'_>,
    entries: &[IndexManifestEntry],
    field_ids: &HashSet<i32>,
    search_mode: GlobalIndexSearchMode,
    data_ranges: &[RowRange],
) -> Vec<RowRange> {
    let text_match = evaluation
        .filter
        .is_some_and(Predicate::contains_text_match);
    unindexed_ranges_for_global_index_entries(
        entries,
        field_ids,
        search_mode,
        evaluation.next_row_id,
        data_ranges,
        |file| {
            (normalize_queryable_global_index_type(&file.index_type).is_some()
                || (text_match && file.index_type.eq_ignore_ascii_case("full-text")))
                && scalar_search_field_id(file, evaluation.schema_fields).is_some()
        },
    )
}

fn is_vector_global_index_file(index_file: &IndexFileMeta) -> bool {
    CoreOptions::is_vector_index_type(&index_file.index_type)
}

/// Collect materialized DE rows, join each row's `(rank, score)` by its global
/// `_ROW_ID`, reorder to the search rank order, append the `__paimon_search_score`
/// column, and drop `_ROW_ID`. Every row must map to a search candidate and the
/// total materialized count must equal `expected_len`; a miss or count mismatch
/// fails loud rather than silently dropping or NaN-scoring a row. Empty input
/// yields no batches.
fn attach_scores_by_row_id(
    batches: &[RecordBatch],
    rank_score_of: &HashMap<i64, (usize, f32)>,
    expected_len: usize,
) -> crate::Result<Vec<RecordBatch>> {
    // (rank, batch_index, row_index, score) per materialized row.
    let mut ranked: Vec<(usize, usize, usize, f32)> = Vec::new();
    for (batch_index, batch) in batches.iter().enumerate() {
        let row_id_idx =
            batch
                .schema()
                .index_of(ROW_ID_FIELD_NAME)
                .map_err(|_| crate::Error::DataInvalid {
                    message: format!("materialized batch missing {ROW_ID_FIELD_NAME} column"),
                    source: None,
                })?;
        let col = batch.column(row_id_idx);
        let ids =
            col.as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: format!("{ROW_ID_FIELD_NAME} column is not Int64"),
                    source: None,
                })?;
        for row_index in 0..batch.num_rows() {
            if ids.is_null(row_index) {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "materialized DE vector row has null {ROW_ID_FIELD_NAME}; cannot align score"
                    ),
                    source: None,
                });
            }
            let id = ids.value(row_index);
            let (rank, score) =
                *rank_score_of
                    .get(&id)
                    .ok_or_else(|| crate::Error::DataInvalid {
                        message: format!(
                        "materialized DE vector row (row id {id}) has no matching search candidate"
                    ),
                        source: None,
                    })?;
            ranked.push((rank, batch_index, row_index, score));
        }
    }

    if ranked.len() != expected_len {
        return Err(crate::Error::DataInvalid {
            message: format!(
                "DE vector materialization produced {} rows but search returned {expected_len}",
                ranked.len()
            ),
            source: None,
        });
    }
    if ranked.is_empty() {
        return Ok(Vec::new());
    }

    ranked.sort_by_key(|r| r.0);
    let indices: Vec<(usize, usize)> = ranked.iter().map(|r| (r.1, r.2)).collect();
    let refs: Vec<&RecordBatch> = batches.iter().collect();
    let reordered =
        interleave_record_batch(&refs, &indices).map_err(|e| crate::Error::DataInvalid {
            message: format!("failed to reorder DE vector search rows: {e}"),
            source: None,
        })?;

    // Drop _ROW_ID.
    let row_id_idx = reordered
        .schema()
        .index_of(ROW_ID_FIELD_NAME)
        .map_err(|_| crate::Error::DataInvalid {
            message: format!("reordered batch missing {ROW_ID_FIELD_NAME} column"),
            source: None,
        })?;
    let keep: Vec<usize> = (0..reordered.num_columns())
        .filter(|i| *i != row_id_idx)
        .collect();
    let stripped = reordered
        .project(&keep)
        .map_err(|e| crate::Error::DataInvalid {
            message: format!("failed to drop {ROW_ID_FIELD_NAME} column: {e}"),
            source: None,
        })?;

    // Append the score column in rank order.
    let scores: Vec<f32> = ranked.iter().map(|r| r.3).collect();
    let score_array: Arc<dyn Array> = Arc::new(Float32Array::from(scores));
    let mut fields: Vec<Arc<arrow_schema::Field>> =
        stripped.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(arrow_schema::Field::new(
        SEARCH_SCORE_COLUMN,
        arrow_schema::DataType::Float32,
        false,
    )));
    let out_schema = Arc::new(arrow_schema::Schema::new(fields));
    let mut columns = stripped.columns().to_vec();
    columns.push(score_array);
    let out = RecordBatch::try_new(out_schema, columns).map_err(|e| crate::Error::DataInvalid {
        message: format!("failed to append DE vector score column: {e}"),
        source: None,
    })?;
    Ok(vec![out])
}

async fn rerank_list_candidates(
    evaluation: VectorSearchEvaluation<'_>,
    searches: &[VectorSearch],
    mode: ListScoring,
    candidates: Vec<ScoredRowIds>,
    executor: Option<&dyn SearchTaskExecutor>,
) -> crate::Result<Vec<ScoredRowIds>> {
    let union: RoaringTreemap = candidates
        .iter()
        .flat_map(|hits| hits.row_ids.iter().copied())
        .collect();
    if union.is_empty() {
        return Ok(vec![
            ScoredRowIds::empty();
            mode.result_count(searches.len())
        ]);
    }
    let ranges = sorted_row_ids_to_row_ranges(union.iter())?;
    let table = evaluation.table.ok_or_else(|| {
        crate::vindex::multi_vector::invalid("MultiVector reranking requires table context")
    })?;
    let mut searches = searches.to_vec();
    for (search, hits) in searches.iter_mut().zip(candidates) {
        match mode {
            ListScoring::Independent => {
                search.set_shared_include_row_ids(Arc::new(hits.row_ids.into_iter().collect()));
            }
            ListScoring::MaxSim => {
                // The read ranges already contain exactly the union of candidates.
                search.include_row_ids = None;
                search.shared_include_row_ids = None;
            }
        }
    }
    let (results, _) = read_raw_vector_scores(
        table,
        &searches,
        &ranges,
        RawVectorMetric::Cosine,
        None,
        executor,
        Some(mode),
    )
    .await?;
    Ok(results)
}

#[allow(clippy::too_many_arguments)]
async fn maybe_rerank_indexed_batch_results(
    evaluation: VectorSearchEvaluation<'_>,
    index_entries: &[IndexManifestEntry],
    field_id: i32,
    metric_check: &VectorMetricCheck,
    vector_searches: &[VectorSearch],
    results: Vec<ScoredRowIds>,
    index_search_limit: usize,
    executor: Option<&dyn SearchTaskExecutor>,
    configurations: &SearchConfigurations<'_>,
) -> crate::Result<Vec<ScoredRowIds>> {
    let timing_enabled = vector_search_timing_enabled();
    let total_start = timing_enabled.then(Instant::now);
    let mut candidate_searches = Vec::with_capacity(vector_searches.len());
    let mut candidate_results = Vec::with_capacity(vector_searches.len());
    let mut union_candidates = RoaringTreemap::new();
    let mut candidate_references = 0usize;

    for (result, vector_search) in results.into_iter().zip(vector_searches) {
        let candidates = result.top_k(index_search_limit);
        candidate_references = candidate_references.saturating_add(candidates.row_ids.len());
        let mut include_row_ids = RoaringTreemap::new();
        for &row_id in &candidates.row_ids {
            include_row_ids.insert(row_id);
            union_candidates.insert(row_id);
        }

        let mut candidate_search = vector_search.clone();
        candidate_search.set_shared_include_row_ids(Arc::new(include_row_ids));
        candidate_searches.push(candidate_search);
        candidate_results.push(candidates);
    }

    if union_candidates.iter().next().is_none() {
        return Ok(candidate_results);
    }

    let table = evaluation.table.ok_or_else(|| crate::Error::DataInvalid {
        message: "Vector index rerank requires table context".to_string(),
        source: None,
    })?;
    let unique_candidates = union_candidates.len();
    let raw_ranges = sorted_row_ids_to_row_ranges(union_candidates.iter())?;
    let metric_start = timing_enabled.then(Instant::now);
    let field_name = &vector_searches[0].field_name;
    let metric = resolve_raw_vector_metric_resolved(
        evaluation,
        configurations,
        index_entries,
        field_id,
        field_name,
        metric_check,
    )
    .await?;
    let metric_resolve = metric_start.map_or(Duration::ZERO, |start| start.elapsed());

    let (results, raw_timing) = read_raw_batch_vector_search_with_executor(
        table,
        &candidate_searches,
        &raw_ranges,
        metric,
        None,
        executor,
    )
    .await?;
    if let (Some(total_start), Some(raw_timing)) = (total_start, raw_timing) {
        log::debug!(
            target: "paimon::vector_search",
            "event=paimon_vector_refine nq={} candidate_references={} unique_candidates={} row_ranges={} metric_resolve_ms={:.3} raw_plan_ms={:.3} split_count={} file_count={} raw_stream_wait_ms={:.3} raw_score_cpu_ms={:.3} arrow_batches={} arrow_rows={} total_refine_ms={:.3}",
            vector_searches.len(),
            candidate_references,
            unique_candidates,
            raw_ranges.len(),
            metric_resolve.as_secs_f64() * 1000.0,
            raw_timing.plan.as_secs_f64() * 1000.0,
            raw_timing.split_count,
            raw_timing.file_count,
            raw_timing.stream_wait.as_secs_f64() * 1000.0,
            raw_timing.score_cpu.as_secs_f64() * 1000.0,
            raw_timing.batch_count,
            raw_timing.row_count,
            total_start.elapsed().as_secs_f64() * 1000.0,
        );
    }
    Ok(results)
}

fn sorted_row_ids_to_row_ranges(
    row_ids: impl IntoIterator<Item = u64>,
) -> crate::Result<Vec<RowRange>> {
    let mut row_ids = row_ids.into_iter();
    let Some(first) = row_ids.next() else {
        return Ok(Vec::new());
    };
    let mut start = row_id_to_i64_for_range(first)?;
    let mut end = start;
    let mut ranges = Vec::new();
    for row_id in row_ids {
        let row_id = row_id_to_i64_for_range(row_id)?;
        if end.checked_add(1) == Some(row_id) {
            end = row_id;
        } else {
            ranges.push(RowRange::new(start, end));
            start = row_id;
            end = row_id;
        }
    }
    ranges.push(RowRange::new(start, end));
    Ok(ranges)
}

fn row_id_to_i64_for_range(row_id: u64) -> crate::Result<i64> {
    i64::try_from(row_id).map_err(|_| crate::Error::DataInvalid {
        message: format!(
            "Vector search row id {row_id} exceeds i64::MAX and cannot be converted to RowRange"
        ),
        source: None,
    })
}

fn shared_batch_include_row_ids(vector_searches: &[VectorSearch]) -> Option<&Arc<RoaringTreemap>> {
    let first = vector_searches.first()?.shared_include_row_ids.as_ref()?;
    vector_searches
        .iter()
        .skip(1)
        .all(|search| {
            search
                .shared_include_row_ids
                .as_ref()
                .is_some_and(|include_row_ids| Arc::ptr_eq(first, include_row_ids))
        })
        .then_some(first)
}

fn prune_raw_ranges_by_include_row_ids(
    raw_ranges: &[RowRange],
    vector_searches: &[VectorSearch],
) -> crate::Result<Vec<RowRange>> {
    if vector_searches
        .iter()
        .any(|search| search.effective_include_row_ids().is_none())
    {
        return Ok(raw_ranges.to_vec());
    }

    let include_ranges =
        if let Some(include_row_ids) = shared_batch_include_row_ids(vector_searches) {
            sorted_row_ids_to_row_ranges(include_row_ids.iter())?
        } else {
            let mut union = RoaringTreemap::new();
            for include_row_ids in vector_searches
                .iter()
                .filter_map(VectorSearch::effective_include_row_ids)
            {
                for row_id in include_row_ids.iter() {
                    union.insert(row_id);
                }
            }
            sorted_row_ids_to_row_ranges(union.iter())?
        };
    Ok(intersect_sorted_ranges(raw_ranges, &include_ranges))
}

type LocalizedVectorPlan<'a> = (&'a IndexManifestEntry, Option<RoaringTreemap>);

fn localize_vector_plans<'a>(
    entries: &[&'a IndexManifestEntry],
    searches: &[VectorSearch],
) -> crate::Result<Vec<LocalizedVectorPlan<'a>>> {
    Ok(
        if let Some(include_row_ids) = shared_batch_include_row_ids(searches) {
            let ranges = entries
                .iter()
                .map(|entry| {
                    let meta = entry.index_file.global_index_meta.as_ref().ok_or_else(|| {
                        crate::Error::DataInvalid {
                            message: format!(
                                "Vector index '{}' is missing global index metadata",
                                entry.index_file.file_name
                            ),
                            source: None,
                        }
                    })?;
                    Ok((meta.row_range_start, meta.row_range_end))
                })
                .collect::<crate::Result<Vec<_>>>()?;
            entries
                .iter()
                .copied()
                .zip(localize_shared_include_row_ids(
                    include_row_ids.as_ref(),
                    &ranges,
                )?)
                .filter_map(|(entry, local_filter)| {
                    local_filter.map(|filter| (entry, Some(filter)))
                })
                .collect::<Vec<_>>()
        } else {
            entries
                .iter()
                .copied()
                .map(|entry| (entry, None))
                .collect::<Vec<_>>()
        },
    )
}

fn local_live_row_ids(deleted: &RowRangeIndex, from: i64, to: i64) -> Option<RoaringTreemap> {
    let deleted = deleted.intersected_ranges(from, to);
    if deleted.is_empty() {
        return None;
    }
    let mut live = RoaringTreemap::new();
    live.insert_range(0..=(to - from) as u64);
    for range in deleted {
        live.remove_range((range.from() - from) as u64..=(range.to() - from) as u64);
    }
    Some(live)
}

fn localize_include_row_ids(
    include_row_ids: &RoaringTreemap,
    row_range_start: i64,
    row_range_end: i64,
) -> crate::Result<RoaringTreemap> {
    let start = u64::try_from(row_range_start).map_err(|_| crate::Error::DataInvalid {
        message: format!("Negative vector index row range start: {row_range_start}"),
        source: None,
    })?;
    let end = u64::try_from(row_range_end).map_err(|_| crate::Error::DataInvalid {
        message: format!("Negative vector index row range end: {row_range_end}"),
        source: None,
    })?;
    let mut localized = RoaringTreemap::new();
    for row_id in include_row_ids.iter() {
        if row_id >= start && row_id <= end {
            localized.insert(row_id - start);
        }
    }
    Ok(localized)
}

fn localize_shared_include_row_ids(
    include_row_ids: &RoaringTreemap,
    ranges: &[(i64, i64)],
) -> crate::Result<Vec<Option<RoaringTreemap>>> {
    let mut validated_ranges = Vec::with_capacity(ranges.len());
    for (index, &(start, end)) in ranges.iter().enumerate() {
        if start < 0 || end < start {
            return Err(crate::Error::DataInvalid {
                message: format!("Invalid vector index row range [{start}, {end}]"),
                source: None,
            });
        }
        validated_ranges.push((start as u64, end as u64, index));
    }
    validated_ranges.sort_unstable_by_key(|(start, _, _)| *start);

    let mut localized = (0..ranges.len())
        .map(|_| RoaringTreemap::new())
        .collect::<Vec<_>>();
    let mut active = Vec::<usize>::new();
    let mut next_range = 0usize;
    for row_id in include_row_ids.iter() {
        while next_range < validated_ranges.len() && validated_ranges[next_range].0 <= row_id {
            active.push(next_range);
            next_range += 1;
        }
        active.retain(|range_index| validated_ranges[*range_index].1 >= row_id);
        for range_index in &active {
            let (start, _, original_index) = validated_ranges[*range_index];
            localized[original_index].insert(row_id - start);
        }
        if next_range == validated_ranges.len() && active.is_empty() {
            break;
        }
    }

    Ok(localized
        .into_iter()
        .map(|filter| (!filter.is_empty()).then_some(filter))
        .collect())
}

pub(super) async fn detail_data_ranges_for_table(
    table: &super::SnapshotRead,
) -> crate::Result<Vec<RowRange>> {
    let plan = table
        .new_read_builder()
        .new_scan()
        .with_scan_all_files()
        .plan()
        .await?;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum RawVectorMetric {
    L2,
    Cosine,
    InnerProduct,
}

impl RawVectorMetric {
    fn as_str(self) -> &'static str {
        match self {
            Self::L2 => "l2",
            Self::Cosine => "cosine",
            Self::InnerProduct => "inner_product",
        }
    }

    fn parse(value: &str) -> crate::Result<Self> {
        Self::parse_normalized(&normalize_metric(value)).ok_or_else(|| crate::Error::DataInvalid {
            message: format!("Unknown vector search metric: {value}"),
            source: None,
        })
    }

    fn parse_normalized(value: &str) -> Option<Self> {
        match value {
            "l2" => Some(Self::L2),
            "cosine" => Some(Self::Cosine),
            "inner_product" => Some(Self::InnerProduct),
            _ => None,
        }
    }

    fn from_vindex(metric: MetricType) -> Self {
        match metric {
            MetricType::L2 => Self::L2,
            MetricType::Cosine => Self::Cosine,
            MetricType::InnerProduct => Self::InnerProduct,
        }
    }
}

fn vector_candidates(
    index_entries: &[IndexManifestEntry],
    field_id: i32,
) -> Vec<&IndexManifestEntry> {
    index_entries
        .iter()
        .filter(|entry| {
            let file = &entry.index_file;
            entry.kind == FileKind::Add
                && CoreOptions::is_vector_index_type(&file.index_type)
                && file
                    .global_index_meta
                    .as_ref()
                    .is_some_and(|m| m.index_field_id == field_id)
        })
        .collect()
}

struct IndexSearchConfig {
    options: VectorSearchOptions,
    refine_factor: usize,
}

type SearchConfigurations<'a> = BTreeMap<Option<&'a str>, IndexSearchConfig>;

fn search_configurations<'a>(
    table_options: &HashMap<String, String>,
    query_options: &HashMap<String, String>,
    column: &str,
    entries: &[&'a IndexManifestEntry],
    raw_type: Option<&'a str>,
) -> crate::Result<SearchConfigurations<'a>> {
    let resolve = |kind| -> crate::Result<_> {
        Ok(IndexSearchConfig {
            options: resolve_vector_search_options(
                table_options,
                query_options,
                column,
                kind,
                kind.is_some_and(|name| crate::vector_index::factory(name).is_some()),
            )?,
            refine_factor: 0,
        })
    };
    let mut configs = BTreeMap::new();
    for entry in entries {
        let kind = Some(entry.index_file.index_type.as_str());
        if let std::collections::btree_map::Entry::Vacant(slot) = configs.entry(kind) {
            slot.insert(resolve(kind)?);
        }
    }
    if configs.is_empty() {
        configs.insert(raw_type, resolve(raw_type)?);
    }
    Ok(configs)
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn resolve_raw_vector_metric(
    file_io: &FileIO,
    table_path: &str,
    table_options: &HashMap<String, String>,
    search_options: &HashMap<String, String>,
    index_entries: &[IndexManifestEntry],
    field_id: i32,
    field_name: &str,
    source_index_type: Option<&str>,
) -> crate::Result<RawVectorMetric> {
    let entries = vector_candidates(index_entries, field_id);
    let configurations = search_configurations(
        table_options,
        search_options,
        field_name,
        &entries,
        source_index_type,
    )?;
    let configuration = &configurations.first_key_value().unwrap().1.options;
    let check = VectorMetricCheck {
        state: Default::default(),
        requested: resolved_vector_metric_override(
            &configuration.query_options,
            field_name,
            configuration.resolved.index_type.as_deref(),
        )?,
    };
    let evaluation = VectorSearchEvaluation {
        table: None,
        file_io,
        table_path,
        table_options,
        schema_fields: &[],
        next_row_id: None,
        filter: None,
        row_range: None,
    };
    resolve_raw_vector_metric_resolved(
        evaluation,
        &configurations,
        index_entries,
        field_id,
        field_name,
        &check,
    )
    .await
}

async fn resolve_raw_vector_metric_resolved(
    evaluation: VectorSearchEvaluation<'_>,
    configurations: &SearchConfigurations<'_>,
    index_entries: &[IndexManifestEntry],
    field_id: i32,
    field_name: &str,
    check: &VectorMetricCheck,
) -> crate::Result<RawVectorMetric> {
    let (unchecked, extra_files) = {
        let state = check.lock_state()?;
        if let Some(metric) = state.resolved {
            return Ok(metric);
        }
        // Filtered ANN work can skip shards whose metric must still agree.
        // Only populated centroid ranges contribute a metric, just as in search.
        let candidates = vector_candidates(index_entries, field_id);
        let (mut entries, _) = centroid::plan(&candidates)?;
        let extra_files = crate::vector_index::group_files(&mut entries);
        let unchecked = entries
            .into_iter()
            .filter(|entry| {
                !state
                    .validated_files
                    .contains(VectorMetricCheck::file_key(&entry.index_file))
            })
            .collect::<Vec<_>>();
        (unchecked, extra_files)
    };
    if !unchecked.is_empty() {
        let options = CoreOptions::new(evaluation.table_options);
        let concurrency = options
            .global_index_thread_num()?
            .min(options.global_index_vindex_read_thread_num()?);
        let table_path = evaluation.table_path.trim_end_matches('/');
        for batch in unchecked.chunks(concurrency) {
            let metrics = read_shard_metrics(
                evaluation.file_io,
                table_path,
                evaluation.schema_fields,
                batch,
                &extra_files,
                |kind| {
                    Ok(Cow::Borrowed(
                        &configurations[&Some(kind)].options.resolved.options,
                    ))
                },
            )
            .await?;
            for (entry, metric) in batch.iter().zip(metrics) {
                if let Some(metric) = metric {
                    check.check(
                        VectorMetricCheck::file_key(&entry.index_file),
                        RawVectorMetric::from_vindex(metric),
                    )?;
                }
            }
        }
    }
    // A raw-only worker needs the pinned snapshot's metric, never its search work.
    if check.lock_state()?.persisted.is_none() {
        if let Some(table) = evaluation.table {
            check_snapshot_metric(table, field_id, check).await?;
        }
    }
    let mut state = check.lock_state()?;
    let configuration = &configurations.first_key_value().unwrap().1.options;
    let metric = if let Some(metric) = state.persisted.or(check.requested) {
        metric
    } else if configuration.resolved.index_type.is_some() {
        RawVectorMetric::parse(&configuration.resolved.metric)?
    } else {
        resolved_vector_metric_override(evaluation.table_options, field_name, None)?
            .unwrap_or(RawVectorMetric::L2)
    };
    state.resolved = Some(metric);
    Ok(metric)
}

async fn check_snapshot_metric(
    table: &super::SnapshotRead,
    field_id: i32,
    check: &VectorMetricCheck,
) -> crate::Result<()> {
    let Some(name) = table.snapshot().and_then(|s| s.index_manifest()) else {
        return Ok(());
    };
    let path = table.snapshot_manager().manifest_path(name);
    let entries = crate::spec::IndexManifest::read(table.file_io(), &path).await?;
    for entry in vector_candidates(&entries, field_id) {
        let file = &entry.index_file;
        let metric = if let Some(meta) = crate::vector_index::RangeMeta::read(file) {
            RawVectorMetric::parse(meta.scoring_metric()?.as_str())?
        } else if let Some(metric) = super::vector_search_common::read_index_vector_metric(
            table.file_io(),
            table.location().trim_end_matches('/'),
            entry,
        )
        .await?
        {
            RawVectorMetric::from_vindex(metric)
        } else {
            continue;
        };
        return check.check(VectorMetricCheck::file_key(file), metric);
    }
    Ok(())
}

fn resolved_vector_metric_override(
    options: &HashMap<String, String>,
    field_name: &str,
    index_type: Option<&str>,
) -> crate::Result<Option<RawVectorMetric>> {
    // A known index family determines its own defaults and option namespace.
    // Only a search without a family may infer a metric from suffixes.
    if let Some(kind) = index_type {
        direct_raw_vector_metric_override(options, field_name, Some(kind))
    } else {
        if options.contains_key(&format!("fields.{field_name}.index-options")) {
            // Like Java, use the logical family only to parse explicit field
            // parameters. It does not select a native backend or default metric.
            let resolved = CoreOptions::new(options).vector_index_options(
                Some("vector"),
                field_name,
                false,
            )?;
            if let Some(metric) = resolved.options.get("vector.metric") {
                return RawVectorMetric::parse(metric).map(Some);
            }
        }
        configured_raw_vector_metric_override(options, field_name)
    }
}

fn configured_raw_vector_metric_override(
    options: &HashMap<String, String>,
    field_name: &str,
) -> crate::Result<Option<RawVectorMetric>> {
    if let Some(metric) = direct_raw_vector_metric_override(options, field_name, None)? {
        return Ok(Some(metric));
    }
    let mut inferred = None;
    for (key, value) in options {
        if !(key.ends_with(".distance.metric") || key.ends_with(".metric")) {
            continue;
        }
        let normalized = normalize_metric(value);
        let Some(metric) = RawVectorMetric::parse_normalized(&normalized) else {
            continue;
        };
        if let Some(existing) = inferred {
            if existing != metric {
                return Ok(None);
            }
        } else {
            inferred = Some(metric);
        }
    }
    Ok(inferred)
}

fn direct_raw_vector_metric_override(
    options: &HashMap<String, String>,
    field_name: &str,
    index_type: Option<&str>,
) -> crate::Result<Option<RawVectorMetric>> {
    let mut direct_keys = vec![
        format!("fields.{field_name}.distance.metric"),
        format!("fields.{field_name}.metric"),
    ];
    if let Some(index_type) = index_type {
        direct_keys.push(format!("{index_type}.distance.metric"));
        direct_keys.push(format!("{index_type}.metric"));
    }
    direct_keys.extend([
        "test.vector.metric".to_string(),
        "distance.metric".to_string(),
        "metric".to_string(),
    ]);
    for key in direct_keys {
        if let Some(value) = options.get(&key) {
            return RawVectorMetric::parse(value).map(Some);
        }
    }

    Ok(None)
}

#[derive(Default)]
struct RawVectorReadTiming {
    plan: Duration,
    stream_wait: Duration,
    score_cpu: Duration,
    total: Duration,
    split_count: usize,
    file_count: usize,
    batch_count: usize,
    row_count: usize,
}

// Merge each window before scheduling more splits. Holding all split results
// would multiply the query top-K state by the entire table's split count.
async fn execute_raw_vector_tasks(
    table: &super::SnapshotRead,
    splits: &[crate::table::DataSplit],
    vector_searches: &[VectorSearch],
    metric: RawVectorMetric,
    executor: &dyn SearchTaskExecutor,
    list_scoring: Option<ListScoring>,
) -> crate::Result<Vec<ScoredRowIds>> {
    let queries = TaskVectorQueries::capture(vector_searches)?;
    let range_search = vector_searches
        .first()
        .is_some_and(|q| q.distance_range.is_some());
    let result_count = list_scoring.map_or(vector_searches.len(), |mode| {
        mode.result_count(vector_searches.len())
    });
    let mut merged = vec![ScoredRowIds::empty(); result_count];
    for window in splits.chunks(SEARCH_TASK_WINDOW) {
        let tasks = window
            .iter()
            .map(|split| {
                let work = VectorRowsTask {
                    splits: vec![split.clone()],
                    queries: queries.clone(),
                    metric,
                    list_scoring,
                };
                SearchTask::new(
                    table,
                    if range_search {
                        "vector-range-rows"
                    } else if list_scoring.is_some() {
                        "vector-list-rows"
                    } else {
                        "vector-rows"
                    },
                    serde_json::to_value(work)
                        .map_err(|error| crate::table::search_task::invalid(error.to_string()))?,
                )
            })
            .collect::<crate::Result<Vec<_>>>()?;
        for value in execute_tasks(executor, tasks).await? {
            let result: VectorTaskScores = serde_json::from_value(value)
                .map_err(|error| crate::table::search_task::invalid(error.to_string()))?;
            let result = result.restore()?;
            if result.len() != merged.len() {
                return Err(crate::table::search_task::invalid(
                    "Vector task returned wrong query count",
                ));
            }
            for ((merged, result), search) in merged.iter_mut().zip(result).zip(vector_searches) {
                *merged = merged.or(&result).top_k(search.limit);
            }
        }
    }
    Ok(merged)
}

async fn read_raw_batch_vector_search_with_executor(
    table: &super::SnapshotRead,
    vector_searches: &[VectorSearch],
    raw_ranges: &[RowRange],
    metric: RawVectorMetric,
    filter: Option<&Predicate>,
    executor: Option<&dyn SearchTaskExecutor>,
) -> crate::Result<(Vec<ScoredRowIds>, Option<RawVectorReadTiming>)> {
    read_raw_vector_scores(
        table,
        vector_searches,
        raw_ranges,
        metric,
        filter,
        executor,
        None,
    )
    .await
}

async fn read_raw_vector_scores(
    table: &super::SnapshotRead,
    vector_searches: &[VectorSearch],
    raw_ranges: &[RowRange],
    metric: RawVectorMetric,
    filter: Option<&Predicate>,
    executor: Option<&dyn SearchTaskExecutor>,
    list_scoring: Option<ListScoring>,
) -> crate::Result<(Vec<ScoredRowIds>, Option<RawVectorReadTiming>)> {
    let result_count = list_scoring.map_or(vector_searches.len(), |mode| {
        mode.result_count(vector_searches.len())
    });
    for search in vector_searches {
        search.ensure_distance_metric(metric.as_str())?;
    }
    let timing_enabled = vector_search_timing_enabled();
    let total_start = timing_enabled.then(Instant::now);
    if vector_searches.is_empty() {
        return Ok((Vec::new(), None));
    }
    if raw_ranges.is_empty() {
        return Ok((vec![ScoredRowIds::empty(); result_count], None));
    }
    let raw_ranges = prune_raw_ranges_by_include_row_ids(raw_ranges, vector_searches)?;
    if raw_ranges.is_empty() {
        return Ok((vec![ScoredRowIds::empty(); result_count], None));
    }

    let field_name = &vector_searches[0].field_name;
    if vector_searches
        .iter()
        .any(|vector_search| vector_search.field_name != *field_name)
    {
        return Err(crate::Error::DataInvalid {
            message: "Batch vector raw search requires all query vectors to use the same field"
                .to_string(),
            source: None,
        });
    }

    let plan_start = timing_enabled.then(Instant::now);
    let mut read_builder = table.new_read_builder();
    read_builder
        .with_projection(&[field_name.as_str(), ROW_ID_FIELD_NAME])?
        .with_row_ranges(raw_ranges.clone());
    if let Some(filter) = filter {
        read_builder.with_filter(filter.clone());
    }
    let plan = read_builder.new_scan().plan().await?;
    let plan_elapsed = plan_start.map_or(Duration::ZERO, |start| start.elapsed());
    let split_count = plan.splits().len();
    let file_count = plan
        .splits()
        .iter()
        .map(|split| split.data_files().len())
        .sum();
    if plan.splits().is_empty() {
        return Ok((
            vec![ScoredRowIds::empty(); result_count],
            total_start.map(|start| RawVectorReadTiming {
                plan: plan_elapsed,
                total: start.elapsed(),
                ..RawVectorReadTiming::default()
            }),
        ));
    }
    if let Some(executor) = executor {
        let mut searches = vector_searches.to_vec();
        if let Some(filter) = filter {
            // Resolve once for the whole pinned raw range, not once per worker.
            // Transport row IDs rather than narrowing supported predicate types.
            let matched =
                matching_row_ids_for_filter(table, filter, Some(raw_ranges.clone())).await?;
            let matched = Arc::new(matched);
            let shared = shared_batch_include_row_ids(&searches)
                .map(|include| Arc::new(include.as_ref() & matched.as_ref()));
            for search in &mut searches {
                let eligible = match &shared {
                    Some(shared) => Arc::clone(shared),
                    None => match search.effective_include_row_ids() {
                        Some(include) => Arc::new(include & matched.as_ref()),
                        None => Arc::clone(&matched),
                    },
                };
                search.set_shared_include_row_ids(eligible);
            }
        }
        let merged = execute_raw_vector_tasks(
            table,
            plan.splits(),
            &searches,
            metric,
            executor,
            list_scoring,
        )
        .await?;
        return Ok((merged, None));
    }
    let read = read_builder.new_read()?;
    let mut stream = read.to_arrow(plan.splits())?;

    let scoring_plan = RawBatchScoring::new(vector_searches, metric, list_scoring)?;
    let mut top_k = vector_searches
        .iter()
        .take(result_count)
        .map(|vector_search| RawScoreTopK::new(vector_search.limit))
        .collect::<Vec<_>>();
    let mut timing = timing_enabled.then(|| RawVectorReadTiming {
        plan: plan_elapsed,
        split_count,
        file_count,
        ..RawVectorReadTiming::default()
    });
    loop {
        let stream_wait_start = timing_enabled.then(Instant::now);
        let batch = stream.try_next().await?;
        if let (Some(timing), Some(stream_wait_start)) = (&mut timing, stream_wait_start) {
            timing.stream_wait = timing
                .stream_wait
                .saturating_add(stream_wait_start.elapsed());
        }
        let Some(batch) = batch else {
            break;
        };
        if let Some(timing) = &mut timing {
            timing.batch_count += 1;
            timing.row_count = timing.row_count.saturating_add(batch.num_rows());
        }
        let score_start = timing_enabled.then(Instant::now);
        scoring_plan.collect(&batch, vector_searches, metric, &mut top_k)?;
        if let (Some(timing), Some(score_start)) = (&mut timing, score_start) {
            timing.score_cpu = timing.score_cpu.saturating_add(score_start.elapsed());
        }
    }

    if let (Some(timing), Some(total_start)) = (&mut timing, total_start) {
        timing.total = total_start.elapsed();
    }
    Ok((
        top_k
            .into_iter()
            .map(RawScoreTopK::into_search_result)
            .collect(),
        timing,
    ))
}

enum RawBatchScoring {
    Vector(RawScoringPlan),
    List(ListScorer),
}

impl RawBatchScoring {
    fn new(
        searches: &[VectorSearch],
        metric: RawVectorMetric,
        list_scoring: Option<ListScoring>,
    ) -> crate::Result<Self> {
        match list_scoring {
            Some(mode) => Ok(Self::List(ListScorer::new(mode, searches)?)),
            None => Ok(Self::Vector(RawScoringPlan::new(searches, metric))),
        }
    }

    fn collect(
        &self,
        batch: &RecordBatch,
        searches: &[VectorSearch],
        metric: RawVectorMetric,
        top_k: &mut [RawScoreTopK],
    ) -> crate::Result<()> {
        match self {
            Self::Vector(plan) => {
                collect_raw_batch_vector_batch(batch, searches, metric, plan, top_k)
            }
            Self::List(scorer) => scorer.collect(batch, searches, top_k),
        }
    }
}

struct RawScoringPlan {
    all_query_indices: Vec<usize>,
    shared_filter_groups: Vec<SharedRawFilterGroup>,
    candidate_query_indices: HashMap<u64, Vec<usize>>,
    query_norms: RawVectorNorms,
    dense_query_dimension: Option<usize>,
    dense_query_matrix: Option<DenseVectorMatrix>,
}

struct SharedRawFilterGroup {
    include_row_ids: Arc<RoaringTreemap>,
    query_indices: Vec<usize>,
}

#[derive(Default)]
struct RawVectorNorms {
    l2_squared: Vec<f32>,
    cosine: Vec<f64>,
}

impl RawVectorNorms {
    fn new<'a>(vectors: impl Iterator<Item = &'a [f32]>, metric: RawVectorMetric) -> Self {
        let mut norms = Self::default();
        match metric {
            RawVectorMetric::L2 => {
                norms.l2_squared = vectors
                    .map(|vector| vector.iter().map(|value| value * value).sum())
                    .collect();
            }
            RawVectorMetric::Cosine => {
                norms.cosine = vectors.map(cosine_norm).collect();
            }
            RawVectorMetric::InnerProduct => {}
        }
        norms
    }
}

enum DenseVectorMatrix {
    F32(Vec<f32>),
    F64(Vec<f64>),
}

impl DenseVectorMatrix {
    fn with_capacity(metric: RawVectorMetric, len: usize) -> Self {
        match metric {
            RawVectorMetric::Cosine => Self::F64(Vec::with_capacity(len)),
            _ => Self::F32(Vec::with_capacity(len)),
        }
    }

    fn append(&mut self, vector: &[f32]) {
        match self {
            Self::F32(matrix) => matrix.extend_from_slice(vector),
            Self::F64(matrix) => matrix.extend(vector.iter().copied().map(f64::from)),
        }
    }
}

impl RawScoringPlan {
    fn new(vector_searches: &[VectorSearch], metric: RawVectorMetric) -> Self {
        let mut all_query_indices = Vec::new();
        let mut shared_filter_groups = Vec::new();
        let mut candidate_query_indices: HashMap<u64, Vec<usize>> = HashMap::new();
        let query_norms = RawVectorNorms::new(
            vector_searches
                .iter()
                .map(|search| search.vector.as_slice()),
            metric,
        );

        if let Some(include_row_ids) = shared_batch_include_row_ids(vector_searches) {
            shared_filter_groups.push(SharedRawFilterGroup {
                include_row_ids: Arc::clone(include_row_ids),
                query_indices: (0..vector_searches.len()).collect(),
            });
        } else {
            for (query_index, vector_search) in vector_searches.iter().enumerate() {
                if let Some(include_row_ids) = vector_search.effective_include_row_ids() {
                    for row_id in include_row_ids.iter() {
                        candidate_query_indices
                            .entry(row_id)
                            .or_default()
                            .push(query_index);
                    }
                } else {
                    all_query_indices.push(query_index);
                }
            }
        }

        let dense_query_dimension = all_query_indices
            .first()
            .map(|&query_index| vector_searches[query_index].vector.len());
        let dense_query_matrix = dense_query_dimension.and_then(|dimension| {
            all_query_indices
                .iter()
                .all(|&query_index| vector_searches[query_index].vector.len() == dimension)
                .then(|| {
                    let mut matrix = DenseVectorMatrix::with_capacity(
                        metric,
                        all_query_indices.len().saturating_mul(dimension),
                    );
                    for &query_index in &all_query_indices {
                        matrix.append(&vector_searches[query_index].vector);
                    }
                    matrix
                })
        });

        Self {
            all_query_indices,
            shared_filter_groups,
            candidate_query_indices,
            query_norms,
            dense_query_dimension,
            dense_query_matrix,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct RawScoredRow {
    row_id: u64,
    score: f32,
}

impl RawScoredRow {
    fn strongest_first(a: &Self, b: &Self) -> Ordering {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.row_id.cmp(&b.row_id))
    }
}

struct RawScoreTopK {
    limit: usize,
    candidates: Vec<RawScoredRow>,
}

impl RawScoreTopK {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            candidates: Vec::with_capacity(limit.min(1024).saturating_add(1)),
        }
    }

    fn offer(&mut self, row_id: u64, score: f32) {
        if self.limit == 0 {
            return;
        }
        self.candidates.push(RawScoredRow { row_id, score });
        if self.candidates.len() >= self.partition_size() {
            self.reduce_to_limit();
        }
    }

    fn offer_many<I>(&mut self, candidates: I)
    where
        I: IntoIterator<Item = RawScoredRow>,
    {
        if self.limit == 0 {
            return;
        }
        self.candidates.extend(candidates);
        if self.candidates.len() >= self.partition_size() {
            self.reduce_to_limit();
        }
    }

    fn partition_size(&self) -> usize {
        self.limit
            .saturating_mul(2)
            .max(RAW_TOP_K_MIN_PARTITION_SIZE)
    }

    fn reduce_to_limit(&mut self) {
        if self.candidates.len() <= self.limit {
            return;
        }
        // Partition only after a substantial candidate block has accumulated.
        // Each partition is linear in its input, so all reductions are O(n)
        // amortized; only the final K survivors are fully sorted.
        self.candidates
            .select_nth_unstable_by(self.limit, RawScoredRow::strongest_first);
        self.candidates.truncate(self.limit);
    }

    fn into_search_result(mut self) -> ScoredRowIds {
        self.reduce_to_limit();
        self.candidates
            .sort_unstable_by(RawScoredRow::strongest_first);
        let rows = self.candidates;
        let mut row_ids = Vec::with_capacity(rows.len());
        let mut scores = Vec::with_capacity(rows.len());
        for row in rows {
            row_ids.push(row.row_id);
            scores.push(row.score);
        }
        ScoredRowIds::new(row_ids, scores)
    }
}

fn collect_raw_batch_vector_batch(
    batch: &RecordBatch,
    vector_searches: &[VectorSearch],
    metric: RawVectorMetric,
    scoring_plan: &RawScoringPlan,
    top_k_out: &mut [RawScoreTopK],
) -> crate::Result<()> {
    if vector_searches.is_empty() {
        return Ok(());
    }
    if top_k_out.len() != vector_searches.len() {
        return Err(crate::Error::DataInvalid {
            message: "Raw batch vector search output buffers must match query vector count"
                .to_string(),
            source: None,
        });
    }

    let field_name = &vector_searches[0].field_name;
    if vector_searches
        .iter()
        .any(|vector_search| vector_search.field_name != *field_name)
    {
        return Err(crate::Error::DataInvalid {
            message: "Batch vector raw search requires all query vectors to use the same field"
                .to_string(),
            source: None,
        });
    }

    let vector_index =
        batch
            .schema()
            .index_of(field_name)
            .map_err(|e| crate::Error::DataInvalid {
                message: format!(
                    "Vector column '{}' not found in raw search batch: {}",
                    field_name, e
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
            message: "Vector raw search requires non-null Int64 _ROW_ID".to_string(),
            source: None,
        })?;

    let column = batch.column(vector_index);
    enum VectorLayout<'a> {
        List(&'a ListArray),
        Fixed(&'a FixedSizeListArray),
    }
    let layout = if let Some(a) = column.as_any().downcast_ref::<ListArray>() {
        VectorLayout::List(a)
    } else if let Some(a) = column.as_any().downcast_ref::<FixedSizeListArray>() {
        VectorLayout::Fixed(a)
    } else {
        return Err(crate::Error::DataInvalid {
            message: "Vector raw search requires Arrow List<Float32> or FixedSizeList<Float32>"
                .to_string(),
            source: None,
        });
    };
    let values = match layout {
        VectorLayout::List(a) => a.values(),
        VectorLayout::Fixed(a) => a.values(),
    }
    .as_any()
    .downcast_ref::<Float32Array>()
    .ok_or_else(|| crate::Error::DataInvalid {
        message: "Vector raw search requires Float32 vector elements".to_string(),
        source: None,
    })?;

    let mut range_cosine = (metric == RawVectorMetric::Cosine
        && vector_searches[0].distance_range.is_some())
    .then(|| RangeCosine::new(vector_searches.iter().map(|s| s.vector.as_slice())))
    .transpose()?;
    // The dense kernel produces scores only. Applying the bounds to a
    // reconstructed distance would lose precision near zero.
    let use_dense_matrix = scoring_plan.all_query_indices.len() >= RAW_SCORE_MATRIX_MIN_QUERY_COUNT
        && vector_searches[0].distance_range.is_none();
    let dense_dimension = use_dense_matrix
        .then_some(scoring_plan.dense_query_dimension)
        .flatten();
    let mut dense_row_ids = Vec::with_capacity(batch.num_rows());
    let mut dense_vectors = DenseVectorMatrix::with_capacity(
        metric,
        batch
            .num_rows()
            .saturating_mul(dense_dimension.unwrap_or_default()),
    );
    for row in 0..batch.num_rows() {
        if row_ids.is_null(row) {
            return Err(crate::Error::DataInvalid {
                message: "Vector raw search found null _ROW_ID".to_string(),
                source: None,
            });
        }
        let row_id = row_id_to_u64(row_ids.value(row))?;
        let candidate_queries = scoring_plan.candidate_query_indices.get(&row_id);
        let mut shared_filter_groups = scoring_plan
            .shared_filter_groups
            .iter()
            .filter(|group| group.include_row_ids.contains(row_id))
            .peekable();
        if scoring_plan.all_query_indices.is_empty()
            && candidate_queries.is_none()
            && shared_filter_groups.peek().is_none()
        {
            continue;
        }
        let is_null = match layout {
            VectorLayout::List(a) => a.is_null(row),
            VectorLayout::Fixed(a) => a.is_null(row),
        };
        if is_null {
            continue;
        }

        let (start, end) = match layout {
            VectorLayout::List(a) => {
                let offsets = a.value_offsets();
                (offsets[row] as usize, offsets[row + 1] as usize)
            }
            VectorLayout::Fixed(a) => {
                let len = a.value_length() as usize;
                let start = a.value_offset(row) as usize;
                (start, start + len)
            }
        };
        ensure_raw_vector_values_not_null(values, start, end)?;

        if let Some(cosine) = &mut range_cosine {
            cosine.set_row(&values.values()[start..end])?;
        }
        let raw_row = RawVectorRow {
            range_cosine: range_cosine.as_ref(),
            row_id,
            values,
            start,
            end,
        };
        if let Some(dimension) = dense_dimension {
            ensure_raw_vector_dimension(end - start, dimension)?;
            if scoring_plan.dense_query_matrix.is_none() {
                let &query_index = scoring_plan
                    .all_query_indices
                    .iter()
                    .find(|&&query_index| vector_searches[query_index].vector.len() != dimension)
                    .expect("a missing dense matrix requires inconsistent query dimensions");
                ensure_raw_vector_dimension(dimension, vector_searches[query_index].vector.len())?;
            }
            dense_row_ids.push(row_id);
            dense_vectors.append(&values.values()[start..end]);
        } else {
            for &query_index in &scoring_plan.all_query_indices {
                offer_raw_vector_score(
                    raw_row,
                    query_index,
                    metric,
                    vector_searches,
                    scoring_plan,
                    top_k_out,
                )?;
            }
        }
        if let Some(query_indices) = candidate_queries {
            for &query_index in query_indices {
                offer_raw_vector_score(
                    raw_row,
                    query_index,
                    metric,
                    vector_searches,
                    scoring_plan,
                    top_k_out,
                )?;
            }
        }
        for group in shared_filter_groups {
            for &query_index in &group.query_indices {
                offer_raw_vector_score(
                    raw_row,
                    query_index,
                    metric,
                    vector_searches,
                    scoring_plan,
                    top_k_out,
                )?;
            }
        }
    }

    if !dense_row_ids.is_empty() {
        let query_matrix = scoring_plan
            .dense_query_matrix
            .as_ref()
            .expect("dense query dimensions were validated above");
        let dimension = dense_dimension.expect("dense rows require dense queries");
        let stored_cosine_norms: Vec<_> = match &dense_vectors {
            DenseVectorMatrix::F32(_) => Vec::new(),
            DenseVectorMatrix::F64(rows) => rows
                .chunks_exact(dimension)
                .map(DenseCosineNorm::new)
                .collect(),
        };
        let queries_per_chunk = (RAW_SCORE_MATRIX_TARGET_ELEMENTS / dense_row_ids.len())
            .max(1)
            .min(scoring_plan.all_query_indices.len());
        for (query_chunk_index, query_indices) in scoring_plan
            .all_query_indices
            .chunks(queries_per_chunk)
            .enumerate()
        {
            let query_start = query_chunk_index * queries_per_chunk * dimension;
            let query_end = query_start + query_indices.len() * dimension;
            let scores = match (&dense_vectors, query_matrix) {
                (DenseVectorMatrix::F32(rows), DenseVectorMatrix::F32(queries)) => {
                    compute_raw_vector_score_matrix(
                        rows,
                        dense_row_ids.len(),
                        &queries[query_start..query_end],
                        query_indices.len(),
                        dimension,
                        &scoring_plan.query_norms,
                        query_indices,
                        metric,
                    )?
                }
                (DenseVectorMatrix::F64(rows), DenseVectorMatrix::F64(queries)) => {
                    compute_raw_cosine_score_matrix(
                        rows,
                        &stored_cosine_norms,
                        &queries[query_start..query_end],
                        &scoring_plan.query_norms.cosine,
                        query_indices,
                        dimension,
                    )?
                }
                _ => unreachable!("stored and query matrices use the same metric"),
            };
            for (matrix_query_index, &query_index) in query_indices.iter().enumerate() {
                let query_scores = &scores[matrix_query_index * dense_row_ids.len()
                    ..(matrix_query_index + 1) * dense_row_ids.len()];
                top_k_out[query_index].offer_many(
                    dense_row_ids
                        .iter()
                        .zip(query_scores)
                        .map(|(&row_id, &score)| RawScoredRow { row_id, score }),
                );
            }
        }
    }

    Ok(())
}

fn ensure_raw_vector_dimension(stored_len: usize, query_len: usize) -> crate::Result<()> {
    if stored_len != query_len {
        return Err(crate::Error::DataInvalid {
            message: format!(
                "Query vector dimension mismatch: raw row has {}, but query has {}",
                stored_len, query_len
            ),
            source: None,
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn compute_raw_vector_score_matrix(
    stored_vectors: &[f32],
    row_count: usize,
    query_vectors: &[f32],
    query_count: usize,
    dimension: usize,
    query_norms: &RawVectorNorms,
    query_indices: &[usize],
    metric: RawVectorMetric,
) -> crate::Result<Vec<f32>> {
    let score_count = raw_score_matrix_size(row_count, query_count)?;
    debug_assert_eq!(stored_vectors.len(), row_count * dimension);
    debug_assert_eq!(query_vectors.len(), query_count * dimension);
    debug_assert_eq!(query_indices.len(), query_count);

    let mut scores = vec![0.0; score_count];
    // Query × stored-vector^T produces a query-major score matrix. Each query's
    // scores are contiguous, which feeds partial Top-K without strided reads.
    sgemm_a_bt(
        query_count,
        row_count,
        dimension,
        1.0,
        query_vectors,
        stored_vectors,
        0.0,
        &mut scores,
    );
    if metric == RawVectorMetric::InnerProduct {
        return Ok(scores);
    }

    debug_assert_eq!(metric, RawVectorMetric::L2);
    let stored_norms = RawVectorNorms::new(stored_vectors.chunks_exact(dimension), metric);
    for (matrix_query_index, &query_index) in query_indices.iter().enumerate() {
        let query_l2_squared_norm = query_norms.l2_squared[query_index];
        for (row_index, &stored_l2_squared_norm) in stored_norms.l2_squared.iter().enumerate() {
            let score = &mut scores[matrix_query_index * row_count + row_index];
            let squared_distance = stored_l2_squared_norm + query_l2_squared_norm - 2.0 * *score;
            // The norm/dot reconstruction loses the low-order difference when two
            // large vectors are close. Estimate a conservative accumulation-error
            // bound and preserve the former scalar semantics inside that region.
            let roundoff_bound =
                (stored_l2_squared_norm.abs() + query_l2_squared_norm.abs() + 2.0 * score.abs())
                    * f32::EPSILON
                    * (dimension as f32 + 2.0)
                    * 4.0;
            *score = if !squared_distance.is_finite() || squared_distance <= roundoff_bound {
                let stored = &stored_vectors[row_index * dimension..(row_index + 1) * dimension];
                let query = &query_vectors
                    [matrix_query_index * dimension..(matrix_query_index + 1) * dimension];
                compute_raw_vector_l2_score(query, stored)
            } else {
                1.0 / (1.0 + squared_distance)
            };
        }
    }
    Ok(scores)
}

struct DenseCosineNorm {
    length: f64,
    mixed_signs: bool,
    at_most_one_nonzero: bool,
    scaled_integer_max: OnceCell<Option<f64>>,
}

impl DenseCosineNorm {
    fn new(vector: &[f64]) -> Self {
        Self {
            length: cosine_norm(vector),
            mixed_signs: has_mixed_signs(vector),
            at_most_one_nonzero: has_at_most_one_nonzero(vector),
            scaled_integer_max: OnceCell::new(),
        }
    }
}

fn has_mixed_signs(vector: &[f64]) -> bool {
    vector.iter().any(|&value| value < 0.0) && vector.iter().any(|&value| value > 0.0)
}

fn has_at_most_one_nonzero(vector: &[f64]) -> bool {
    vector
        .iter()
        .filter(|&&value| value != 0.0)
        .nth(1)
        .is_none()
}

/// Largest absolute coefficient after dividing a vector by the common power
/// of two at its least significant set bit.
fn scaled_integer_max(vector: &[f64]) -> Option<f64> {
    const FRACTION_BITS: u32 = f64::MANTISSA_DIGITS - 1;
    const FRACTION_MASK: u64 = (1 << FRACTION_BITS) - 1;
    const EXPONENT_BIAS: i32 = 1023;
    let mut maximum = 0_u64;
    let mut least_exponent = i32::MAX;
    for &value in vector {
        let magnitude = value.abs().to_bits();
        if magnitude == 0 {
            continue;
        }
        let exponent = (magnitude >> FRACTION_BITS) as i32;
        // Nonzero finite f32 coordinates are normal after widening to f64.
        if exponent == 0 || exponent == 0x7ff {
            return None;
        }
        let low_bit = magnitude.trailing_zeros().min(FRACTION_BITS);
        least_exponent =
            least_exponent.min(exponent - EXPONENT_BIAS - (FRACTION_BITS - low_bit) as i32);
        maximum = maximum.max(magnitude);
    }
    if maximum == 0 {
        return Some(0.0);
    }
    let scaled_exponent = (maximum >> FRACTION_BITS) as i32 - least_exponent;
    if scaled_exponent >= EXPONENT_BIAS + f64::MANTISSA_DIGITS as i32 {
        return None;
    }
    Some(f64::from_bits(
        ((scaled_exponent as u64) << FRACTION_BITS) | (maximum & FRACTION_MASK),
    ))
}

fn integer_dot_is_exact(query_max: Option<f64>, stored_max: Option<f64>, dimension: usize) -> bool {
    // All products share a power-of-two scale. Every partial sum of their
    // integer coefficients fits in f64 when the absolute sum is below 2^53.
    const F64_INTEGER_LIMIT: f64 = (1_u64 << f64::MANTISSA_DIGITS) as f64;
    query_max
        .zip(stored_max)
        .is_some_and(|(q, s)| q * s * (dimension as f64) < F64_INTEGER_LIMIT)
}

fn compute_raw_cosine_score_matrix(
    stored_vectors: &[f64],
    stored_norms: &[DenseCosineNorm],
    query_vectors: &[f64],
    query_norms: &[f64],
    query_indices: &[usize],
    dimension: usize,
) -> crate::Result<Vec<f32>> {
    let row_count = stored_vectors.len() / dimension;
    let query_count = query_vectors.len() / dimension;
    debug_assert_eq!(stored_norms.len(), row_count);
    debug_assert_eq!(query_indices.len(), query_count);
    let dots = compute_raw_cosine_dot_matrix(query_vectors, stored_vectors, dimension)?;
    if dots.is_empty() {
        return Ok(Vec::new());
    }

    let similarity = CosineOutput::Similarity;
    let mut scores = Vec::with_capacity(dots.len());
    let mut partials = Vec::new();
    let mut needs_tighter_bound = Vec::new();
    for ((query, &query_index), query_dots) in query_vectors
        .chunks_exact(dimension)
        .zip(query_indices)
        .zip(dots.chunks_exact(row_count))
    {
        let query_norm = query_norms[query_index];
        let query_mixed_signs = has_mixed_signs(query);
        let query_at_most_one_nonzero = has_at_most_one_nonzero(query);
        let query_scaled_integer_max = OnceCell::new();
        for ((stored, stored_norm), &dot) in stored_vectors
            .chunks_exact(dimension)
            .zip(stored_norms)
            .zip(query_dots)
        {
            let norm_product = query_norm * stored_norm.length;
            // A single product is exact.
            // With uniform product signs, estimate the absolute sum from the
            // dot. Otherwise use the norm product (Cauchy-Schwarz).
            let exact = query_at_most_one_nonzero || stored_norm.at_most_one_nonzero;
            let may_cancel = !exact && (query_mixed_signs || stored_norm.mixed_signs);
            let dot_product = if exact {
                CosineDot::Exact(dot)
            } else {
                CosineDot::Approximate {
                    value: dot,
                    absolute_sum_bound: if may_cancel { norm_product } else { dot.abs() },
                }
            };
            let score = match similarity.try_round_from_dot(dot_product, norm_product, dimension) {
                Ok(score) => score,
                Err(_)
                    if !exact
                        && integer_dot_is_exact(
                            *query_scaled_integer_max.get_or_init(|| scaled_integer_max(query)),
                            *stored_norm
                                .scaled_integer_max
                                .get_or_init(|| scaled_integer_max(stored)),
                            dimension,
                        ) =>
                {
                    similarity.round_from_dot(
                        CosineDot::Exact(dot),
                        norm_product,
                        query,
                        stored,
                        &mut partials,
                    )
                }
                Err(_) if may_cancel => {
                    needs_tighter_bound.push(scores.len());
                    0.0
                }
                Err(bounds) => similarity.round_exact(
                    dot_product,
                    norm_product,
                    query,
                    stored,
                    bounds,
                    &mut partials,
                ),
            };
            scores.push(score);
        }
    }

    let mut refine = |position: usize, absolute_sum: Option<f64>| {
        let query_index = position / row_count;
        let row_index = position % row_count;
        let query = &query_vectors[query_index * dimension..][..dimension];
        let stored = &stored_vectors[row_index * dimension..][..dimension];
        let absolute_sum_bound = absolute_sum
            .unwrap_or_else(|| query.iter().zip(stored).map(|(q, s)| (q * s).abs()).sum());
        let norm_product = query_norms[query_indices[query_index]] * stored_norms[row_index].length;
        scores[position] = similarity.round_from_dot(
            CosineDot::Approximate {
                value: dots[position],
                absolute_sum_bound,
            },
            norm_product,
            query,
            stored,
            &mut partials,
        );
    };

    // Refine a few uncertain pairs directly. Limit each temporary coordinate
    // copy to a block of queries or rows when batching their refinement.
    if needs_tighter_bound.len() >= dots.len().div_ceil(8).max(32) {
        let block_size = (RAW_COSINE_ABSOLUTE_BLOCK_VALUES / dimension)
            .clamp(1, RAW_COSINE_ABSOLUTE_BLOCK_VECTORS);
        let mut blocks = BTreeMap::<(usize, usize), Vec<usize>>::new();
        for position in needs_tighter_bound {
            let query_block = position / row_count / block_size;
            let row_block = (position % row_count) / block_size;
            blocks
                .entry((query_block, row_block))
                .or_default()
                .push(position);
        }
        let mut absolute_queries = Vec::with_capacity(block_size.min(query_count) * dimension);
        let mut absolute_rows = Vec::with_capacity(block_size.min(row_count) * dimension);
        let mut previous_query_block = None;
        for ((query_block, row_block), positions) in blocks {
            let query_start = query_block * block_size;
            let row_start = row_block * block_size;
            let row_end = (row_start + block_size).min(row_count);
            if previous_query_block != Some(query_block) {
                let query_end = (query_start + block_size).min(query_count);
                absolute_queries.clear();
                absolute_queries.extend(
                    query_vectors[query_start * dimension..query_end * dimension]
                        .iter()
                        .map(|value| value.abs()),
                );
                previous_query_block = Some(query_block);
            }
            absolute_rows.clear();
            absolute_rows.extend(
                stored_vectors[row_start * dimension..row_end * dimension]
                    .iter()
                    .map(|value| value.abs()),
            );
            let absolute_dots =
                compute_raw_cosine_dot_matrix(&absolute_queries, &absolute_rows, dimension)?;
            for position in positions {
                let local_query = position / row_count - query_start;
                let local_row = position % row_count - row_start;
                refine(
                    position,
                    Some(absolute_dots[local_query * (row_end - row_start) + local_row]),
                );
            }
        }
    } else {
        for position in needs_tighter_bound {
            refine(position, None);
        }
    }
    Ok(scores)
}

fn compute_raw_cosine_dot_matrix(
    query_vectors: &[f64],
    stored_vectors: &[f64],
    dimension: usize,
) -> crate::Result<Vec<f64>> {
    let row_count = stored_vectors.len() / dimension;
    let query_count = query_vectors.len() / dimension;
    let mut dots = vec![0.0; raw_score_matrix_size(row_count, query_count)?];
    if dots.is_empty() {
        return Ok(dots);
    }

    // Queries index rows of the output and stored vectors index columns.
    // SAFETY: Each dimension is derived from the backing slices, so the input
    // strides stay within the respective buffers and the output strides are
    // disjoint within the checked query_count * row_count allocation.
    unsafe {
        matrixmultiply::dgemm(
            query_count,
            dimension,
            row_count,
            1.0,
            query_vectors.as_ptr(),
            dimension as isize,
            1,
            stored_vectors.as_ptr(),
            1,
            dimension as isize,
            0.0,
            dots.as_mut_ptr(),
            row_count as isize,
            1,
        );
    }
    Ok(dots)
}

fn raw_score_matrix_size(row_count: usize, query_count: usize) -> crate::Result<usize> {
    row_count
        .checked_mul(query_count)
        .ok_or_else(|| crate::Error::DataInvalid {
            message: "Vector raw search score matrix is too large".to_string(),
            source: None,
        })
}

fn ensure_raw_vector_values_not_null(
    values: &Float32Array,
    start: usize,
    end: usize,
) -> crate::Result<()> {
    if values.null_count() == 0 {
        return Ok(());
    }
    for value_index in start..end {
        if values.is_null(value_index) {
            return Err(crate::Error::DataInvalid {
                message: "Vector raw search found null vector element".to_string(),
                source: None,
            });
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct RawVectorRow<'a> {
    range_cosine: Option<&'a RangeCosine>,
    row_id: u64,
    values: &'a Float32Array,
    start: usize,
    end: usize,
}

fn offer_raw_vector_score(
    row: RawVectorRow<'_>,
    query_index: usize,
    metric: RawVectorMetric,
    vector_searches: &[VectorSearch],
    scoring_plan: &RawScoringPlan,
    top_k_out: &mut [RawScoreTopK],
) -> crate::Result<()> {
    let vector_search = &vector_searches[query_index];
    let stored_len = row.end - row.start;
    ensure_raw_vector_dimension(stored_len, vector_search.vector.len())?;
    if let Some(range) = vector_search.distance_range {
        let stored = &row.values.values()[row.start..row.end];
        // Match IVF-Flat's accumulation order at inclusive distance bounds.
        let (distance, score) = match metric {
            RawVectorMetric::L2 => {
                let distance = fvec_l2sqr(&vector_search.vector, stored);
                (distance, 1.0 / (1.0 + distance))
            }
            RawVectorMetric::Cosine => {
                let distance = row
                    .range_cosine
                    .expect("prepared cosine range")
                    .distance(query_index);
                (distance, 1.0 - distance)
            }
            RawVectorMetric::InnerProduct => {
                let score = fvec_inner_product(&vector_search.vector, stored);
                (-score, score)
            }
        };
        if range.matches_exact(distance, metric == RawVectorMetric::L2)? {
            top_k_out[query_index].offer(row.row_id, score);
        }
        return Ok(());
    }
    let score = compute_raw_vector_score_from_values(
        &vector_search.vector,
        scoring_plan.query_norms.cosine.get(query_index).copied(),
        row.values,
        row.start,
        row.end,
        metric,
    );
    top_k_out[query_index].offer(row.row_id, score);
    Ok(())
}

fn compute_raw_vector_score_from_values(
    query: &[f32],
    query_cosine_norm: Option<f64>,
    values: &Float32Array,
    start: usize,
    end: usize,
    metric: RawVectorMetric,
) -> f32 {
    debug_assert_eq!(query.len(), end - start);
    match metric {
        RawVectorMetric::L2 => compute_raw_vector_l2_score(query, &values.values()[start..end]),
        RawVectorMetric::Cosine => cosine_similarity(
            query,
            query_cosine_norm.expect("cosine searches have a query norm"),
            &values.values()[start..end],
        ),
        RawVectorMetric::InnerProduct => query
            .iter()
            .zip(start..end)
            .map(|(q, value_index)| q * values.value(value_index))
            .sum(),
    }
}

fn compute_raw_vector_l2_score(query: &[f32], stored: &[f32]) -> f32 {
    1.0 / (1.0 + squared_l2(query, stored))
}

fn squared_l2(query: &[f32], stored: &[f32]) -> f32 {
    query
        .iter()
        .zip(stored)
        .map(|(query_value, stored_value)| {
            let difference = query_value - stored_value;
            difference * difference
        })
        .sum::<f32>()
}

fn row_id_to_u64(row_id: i64) -> crate::Result<u64> {
    u64::try_from(row_id).map_err(|_| crate::Error::DataInvalid {
        message: format!("Negative _ROW_ID {row_id} cannot be used for global index search"),
        source: None,
    })
}

#[cfg(test)]
fn compute_raw_vector_score(query: &[f32], stored: &[f32], metric: RawVectorMetric) -> f32 {
    match metric {
        RawVectorMetric::L2 => compute_raw_vector_l2_score(query, stored),
        RawVectorMetric::Cosine => cosine_similarity(query, cosine_norm(query), stored),
        RawVectorMetric::InnerProduct => query.iter().zip(stored.iter()).map(|(q, s)| q * s).sum(),
    }
}

#[cfg(test)]
mod tests;

#[derive(Clone, Serialize, Deserialize)]
struct TaskVectorSearch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    distance_range: Option<(Option<u64>, Option<u64>)>,
    vector: Vec<u32>,
    limit: usize,
    field: String,
    options: HashMap<String, String>,
    #[serde(default)]
    expected_distance_metric: Option<String>,
    include: Option<usize>,
}
#[derive(Clone, Serialize, Deserialize)]
struct TaskVectorQueries {
    queries: Vec<TaskVectorSearch>,
    filters: Vec<Vec<u8>>,
}
impl TaskVectorQueries {
    fn capture(searches: &[VectorSearch]) -> crate::Result<Self> {
        let mut filters = Vec::new();
        let mut positions = HashMap::<*const RoaringTreemap, usize>::new();
        let queries = searches
            .iter()
            .map(|search| {
                let include = search
                    .effective_include_row_ids()
                    .map(|rows| {
                        let key = rows as *const RoaringTreemap;
                        if let Some(index) = positions.get(&key) {
                            return Ok::<_, crate::Error>(*index);
                        }
                        let index = filters.len();
                        let mut bytes = Vec::new();
                        rows.serialize_into(&mut bytes).map_err(|error| {
                            crate::table::search_task::invalid(error.to_string())
                        })?;
                        filters.push(bytes);
                        positions.insert(key, index);
                        Ok(index)
                    })
                    .transpose()?;
                Ok(TaskVectorSearch {
                    distance_range: search.distance_range.map(|range| {
                        (
                            range.min_distance().map(f64::to_bits),
                            range.max_distance().map(f64::to_bits),
                        )
                    }),
                    vector: search.vector.iter().map(|value| value.to_bits()).collect(),
                    limit: search.limit,
                    field: search.field_name.clone(),
                    options: search.options.clone(),
                    expected_distance_metric: search.expected_distance_metric.clone(),
                    include,
                })
            })
            .collect::<crate::Result<Vec<_>>>()?;
        Ok(Self { queries, filters })
    }
    #[cfg(any(feature = "internal-api", test))]
    fn restore(&self, range_search: bool) -> crate::Result<Vec<VectorSearch>> {
        let filters = self
            .filters
            .iter()
            .map(|bytes| {
                RoaringTreemap::deserialize_from(bytes.as_slice())
                    .map(Arc::new)
                    .map_err(|error| crate::table::search_task::invalid(error.to_string()))
            })
            .collect::<crate::Result<Vec<_>>>()?;
        self.queries
            .iter()
            .map(|query| {
                if query.distance_range.is_some() != range_search {
                    return Err(crate::table::search_task::invalid(
                        "Vector task kind and distance bounds disagree",
                    ));
                }
                let range = query
                    .distance_range
                    .map(|(min, max)| {
                        crate::vector_search::VectorDistanceRange::new(
                            min.map(f64::from_bits),
                            max.map(f64::from_bits),
                        )
                    })
                    .transpose()?;
                let mut search = VectorSearch::with_target(
                    query
                        .vector
                        .iter()
                        .map(|bits| f32::from_bits(*bits))
                        .collect(),
                    VectorSearchTarget {
                        limit: query.limit,
                        range,
                    },
                    query.field.clone(),
                )?
                .with_options(query.options.clone());
                search.expected_distance_metric = query.expected_distance_metric.clone();
                if let Some(index) = query.include {
                    let shared = filters.get(index).ok_or_else(|| {
                        crate::table::search_task::invalid(
                            "Vector task bitmap reference is invalid",
                        )
                    })?;
                    search.set_shared_include_row_ids(Arc::clone(shared));
                }
                Ok(search)
            })
            .collect()
    }
}
#[derive(Serialize, Deserialize)]
struct VectorIndexTask {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    proven: Vec<u8>,
    entry: IndexManifestEntry,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    extra_files: Vec<IndexFileMeta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    centroid_files: Vec<IndexManifestEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    centroid_filter: Option<centroid::ScalarWork>,
    queries: TaskVectorQueries,
    resolved: crate::spec::VectorIndexOptions,
    #[serde(skip_serializing_if = "Option::is_none")]
    filter: Option<Predicate>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    top_ks: Vec<usize>,
}
struct VectorIndexWork {
    proven: Option<Arc<RoaringTreemap>>,
    entry: IndexManifestEntry,
    extra_files: Vec<IndexFileMeta>,
    centroid_files: Vec<IndexManifestEntry>,
    centroid_filter: Option<centroid::ScalarWork>,
    queries: Vec<VectorSearch>,
    resolved: crate::spec::VectorIndexOptions,
    filter: Option<Predicate>,
    top_ks: Vec<usize>,
}

#[derive(Serialize, Deserialize)]
struct VectorRowsTask {
    splits: Vec<crate::table::DataSplit>,
    queries: TaskVectorQueries,
    metric: RawVectorMetric,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    list_scoring: Option<ListScoring>,
}
#[derive(Serialize, Deserialize)]
struct TaskScoredRows {
    row_ids: Vec<u64>,
    score_bits: Vec<u32>,
}
#[derive(Serialize, Deserialize)]
struct VectorTaskScores {
    metric: Option<RawVectorMetric>,
    results: Vec<TaskScoredRows>,
}
impl VectorTaskScores {
    #[cfg(any(feature = "internal-api", test))]
    fn capture(results: Vec<ScoredRowIds>, metric: Option<RawVectorMetric>) -> Self {
        Self {
            metric,
            results: results
                .into_iter()
                .map(|result| TaskScoredRows {
                    row_ids: result.row_ids,
                    score_bits: result.scores.into_iter().map(f32::to_bits).collect(),
                })
                .collect(),
        }
    }
    fn restore_index_scores(
        self,
        file: &str,
        metrics: &VectorMetricCheck,
        searches: &[VectorSearch],
    ) -> crate::Result<Vec<ScoredRowIds>> {
        if let Some(metric) = self.metric {
            for search in searches {
                search.ensure_distance_metric(metric.as_str())?;
            }
            metrics.check(file, metric)?;
        } else if searches
            .iter()
            .any(|search| search.expected_distance_metric.is_some())
            && self.results.iter().any(|result| !result.row_ids.is_empty())
        {
            return Err(crate::table::search_task::invalid(
                "Cannot validate scored index results without a persisted metric",
            ));
        }
        self.restore()
    }

    fn restore(self) -> crate::Result<Vec<ScoredRowIds>> {
        self.results
            .into_iter()
            .map(|result| {
                if result.row_ids.len() != result.score_bits.len() {
                    return Err(crate::table::search_task::invalid(
                        "Vector task scores are not aligned",
                    ));
                }
                Ok(ScoredRowIds::new(
                    result.row_ids,
                    result.score_bits.into_iter().map(f32::from_bits).collect(),
                ))
            })
            .collect()
    }
}

#[cfg(any(feature = "internal-api", test))]
pub(super) async fn execute_search_task(
    table: &super::SnapshotRead,
    kind: &str,
    payload: &serde_json::Value,
) -> crate::Result<serde_json::Value> {
    let scores = match kind {
        "vector-index"
        | "vector-range-index"
        | "vector-range-index-centroid-scalar"
        | "vector-index-filtered"
        | "vector-index-centroid"
        | "vector-index-centroid-scalar"
        | "vector-index-multivector" => {
            let work: VectorIndexTask = serde_json::from_value(payload.clone())
                .map_err(|error| crate::table::search_task::invalid(error.to_string()))?;
            let range_search = kind.starts_with("vector-range-");
            if kind.ends_with("-centroid-scalar") != work.centroid_filter.is_some() {
                return Err(crate::table::search_task::invalid(
                    "Invalid centroid scalar work",
                ));
            }
            if kind == "vector-index-filtered" && work.filter.is_none() {
                return Err(crate::table::search_task::invalid(
                    "Filtered vector task is missing its predicate",
                ));
            }
            if work.queries.queries.is_empty() {
                return Err(crate::table::search_task::invalid(
                    "Vector task has no queries",
                ));
            }
            let metric_check = VectorMetricCheck {
                state: Default::default(),
                requested: None,
            };
            let evaluation = VectorSearchEvaluation {
                table: Some(table),
                file_io: table.file_io(),
                table_path: table.location(),
                table_options: table.schema().options(),
                schema_fields: table.schema().fields(),
                next_row_id: None,
                filter: None,
                row_range: None,
            };
            let core = CoreOptions::new(table.schema().options());
            let (parallelism, range_concurrency) =
                vindex_concurrency_limits(&core, 1, core.global_index_thread_num()?)?;
            let (results, _) = centroid::execute_work(
                evaluation,
                VectorIndexWork {
                    proven: if work.proven.is_empty() {
                        None
                    } else {
                        Some(Arc::new(
                            RoaringTreemap::deserialize_from(work.proven.as_slice()).map_err(
                                |error| crate::table::search_task::invalid(error.to_string()),
                            )?,
                        ))
                    },
                    entry: work.entry,
                    extra_files: work.extra_files,
                    centroid_files: work.centroid_files,
                    centroid_filter: work.centroid_filter,
                    queries: work.queries.restore(range_search)?,
                    resolved: work.resolved,
                    filter: work.filter,
                    top_ks: work.top_ks,
                },
                metric_check.clone(),
                RangeReadLimiter::new(range_concurrency),
                parallelism,
            )
            .await?;
            let metric = metric_check.lock_state()?.persisted;
            VectorTaskScores::capture(results, metric)
        }
        "vector-rows" | "vector-range-rows" | "vector-list-rows" => {
            let work: VectorRowsTask = serde_json::from_value(payload.clone())
                .map_err(|error| crate::table::search_task::invalid(error.to_string()))?;
            let searches = work.queries.restore(kind == "vector-range-rows")?;
            if searches.is_empty() {
                return Err(crate::table::search_task::invalid(
                    "Vector task has no queries",
                ));
            }
            let mut builder = table.new_read_builder();
            builder.with_projection(&[searches[0].field_name.as_str(), ROW_ID_FIELD_NAME])?;
            let read = builder.new_read()?;
            let mut stream = read.to_arrow(&work.splits)?;
            if (kind == "vector-list-rows") != work.list_scoring.is_some() {
                return Err(crate::table::search_task::invalid(
                    "Invalid MultiVector scoring task",
                ));
            }
            let scoring = RawBatchScoring::new(&searches, work.metric, work.list_scoring)?;
            let result_count = work
                .list_scoring
                .map_or(searches.len(), |mode| mode.result_count(searches.len()));
            let mut top_k = searches
                .iter()
                .take(result_count)
                .map(|search| RawScoreTopK::new(search.limit))
                .collect::<Vec<_>>();
            while let Some(batch) = stream.try_next().await? {
                scoring.collect(&batch, &searches, work.metric, &mut top_k)?;
            }
            VectorTaskScores::capture(
                top_k
                    .into_iter()
                    .map(RawScoreTopK::into_search_result)
                    .collect(),
                Some(work.metric),
            )
        }
        _ => {
            return Err(crate::table::search_task::invalid(
                "Unknown vector search task",
            ))
        }
    };
    serde_json::to_value(scores)
        .map_err(|error| crate::table::search_task::invalid(error.to_string()))
}
