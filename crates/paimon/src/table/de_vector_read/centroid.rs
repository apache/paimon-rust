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

use super::{
    execute_vector_file_probes, execute_vector_file_work, post_filter, IndexSearchTiming,
    RangeReadLimiter, RawVectorMetric, VectorIndexWork, VectorMetricCheck, VectorSearchEvaluation,
};
use crate::spec::{IndexManifestEntry, VectorIndexOptions};
use crate::table::centroid_index::{self, Descriptor, Generation, Role, Router};
use crate::table::centroid_scalar::{relative_rows, rows_for_centroid, ScalarPredicate};
use crate::table::RowRange;
use crate::vector_search::{ScoredRowIds, VectorSearch};
use crate::vindex::reader::VindexVectorGlobalIndexReader;
use crate::{Error, Result};
use paimon_vindex_core::distance::MetricType;
use paimon_vindex_core::index::VectorIndexMetadata;
use paimon_vindex_core::io::SeekRead;
use roaring::RoaringTreemap;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

type CentroidFiles<'a> = HashMap<&'a str, Generation<'a>>;

pub(super) fn plan<'a>(
    entries: &[&'a IndexManifestEntry],
) -> Result<(Vec<&'a IndexManifestEntry>, CentroidFiles<'a>)> {
    let mut plans = entries
        .iter()
        .copied()
        .filter(|entry| !Descriptor::is_wrapped(&entry.index_file))
        .collect::<Vec<_>>();
    let mut files = HashMap::new();
    for group in centroid_index::group(entries.iter().copied())? {
        if group.vector_count != 0 {
            plans.push(group.router);
            files.insert(group.router.index_file.file_name.as_str(), group);
        }
    }
    Ok((plans, files))
}

const ROUTER_LISTS: usize = 64;
const AUTOMATIC_WIDTH: usize = 8;
const JOINT_OUTER_PROBES: usize = 4;
const JOINT_INNER_PROBES: usize = 16;
const SHARD_LISTS: usize = 64;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Probe {
    Standard,
    Joint,
}

pub(super) type NativeMatches = Option<HashMap<u64, f32>>;

pub(super) fn search_file<S: SeekRead + 'static>(
    reader: &mut VindexVectorGlobalIndexReader,
    searches: &[VectorSearch],
    probes: &[Probe],
    source: S,
    validate: impl FnOnce(&VectorIndexMetadata) -> Result<()>,
) -> Result<Vec<NativeMatches>> {
    if probes.is_empty() {
        return reader.visit_batch_vector_search_validated(searches, |_| Ok(source), validate);
    }

    debug_assert_eq!(searches.len(), probes.len());
    reader.load_validated(|_| Ok(source), validate)?;
    let mut standard_queries = Vec::new();
    let mut standard_indices = Vec::new();
    let mut joint_queries = Vec::new();
    let mut joint_indices = Vec::new();
    for (index, (query, probe)) in searches.iter().zip(probes).enumerate() {
        match probe {
            Probe::Standard => {
                standard_queries.push(query);
                standard_indices.push(index);
            }
            Probe::Joint => {
                joint_queries.push(query);
                joint_indices.push(index);
            }
        }
    }

    let mut results = vec![None; searches.len()];
    if !standard_queries.is_empty() {
        let hits = reader.search_loaded_batch(&standard_queries, None)?;
        for (index, hits) in standard_indices.into_iter().zip(hits) {
            results[index] = hits;
        }
    }
    if joint_queries.is_empty() {
        return Ok(results);
    }

    // Java retries an incomplete local joint probe at the ordinary width.
    let joint_hits = reader.search_loaded_batch(&joint_queries, Some(JOINT_INNER_PROBES))?;
    let mut retry = Vec::new();
    for (index, hits) in joint_indices.into_iter().zip(joint_hits) {
        if hits.as_ref().map_or(0, HashMap::len) < searches[index].limit {
            retry.push(index);
        } else {
            results[index] = hits;
        }
    }
    if !retry.is_empty() {
        let queries = retry
            .iter()
            .map(|&index| &searches[index])
            .collect::<Vec<_>>();
        for (index, hits) in retry
            .into_iter()
            .zip(reader.search_loaded_batch(&queries, None)?)
        {
            results[index] = hits;
        }
    }
    Ok(results)
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct ScalarWork {
    pub(super) predicate: ScalarPredicate,
    pub(super) deleted: Vec<RowRange>,
}

impl ScalarWork {
    fn shard_rows(
        &self,
        rows: &RoaringTreemap,
        range: &RowRange,
        centroid: usize,
    ) -> RoaringTreemap {
        let mut rows = rows_for_centroid(rows, range.to().abs_diff(range.from()) + 1, centroid);
        for deleted in &self.deleted {
            if let Some(overlap) = deleted.intersect_inclusive(range.from(), range.to()) {
                rows.remove_range(
                    (overlap.from() - range.from()) as u64..=(overlap.to() - range.from()) as u64,
                );
            }
        }
        rows
    }
}

struct Route {
    nearest: Vec<usize>,
    visited: usize,
    width: usize,
    limit: usize,
    hits: ScoredRowIds,
    joint: bool,
}

pub(super) async fn execute_work(
    evaluation: VectorSearchEvaluation<'_>,
    mut work: VectorIndexWork,
    metric_check: VectorMetricCheck,
    range_read_limiter: RangeReadLimiter,
    batch_parallelism: usize,
) -> Result<(Vec<ScoredRowIds>, IndexSearchTiming)> {
    // A proven OR arm carries its filter entirely in the included row IDs,
    // including after the task has been serialized and restored.
    let allow_buffered_read = work.queries.len() > 1
        || work.filter.is_some()
        || work.centroid_filter.is_some()
        || work
            .queries
            .iter()
            .any(|query| query.effective_include_row_ids().is_some());
    if work.centroid_files.is_empty() {
        if Descriptor::is_wrapped(&work.entry.index_file) || work.centroid_filter.is_some() {
            return Err(centroid_index::invalid(
                "Expected a complete centroid generation",
            ));
        }
        return execute_vector_file_work(
            evaluation,
            work,
            metric_check,
            range_read_limiter,
            batch_parallelism,
            allow_buffered_read,
        )
        .await;
    }

    if work.filter.is_some()
        && (work.top_ks.len() != work.queries.len() || work.top_ks.contains(&0))
    {
        return Err(centroid_index::invalid(
            "Post-filtering requires each original Top-K",
        ));
    }
    let groups = centroid_index::group(&work.centroid_files)?;
    let [group] = groups.as_slice() else {
        return Err(centroid_index::invalid(
            "Expected a single centroid generation",
        ));
    };
    if group.router != &work.entry {
        return Err(centroid_index::invalid(
            "Centroid work does not match its router",
        ));
    }
    let meta = group.router.index_file.global_index_meta.as_ref().unwrap();
    if work
        .centroid_filter
        .as_ref()
        .is_some_and(|centroid_filter| {
            centroid_filter.deleted.iter().any(|range| {
                range.from() < meta.row_range_start
                    || range.to() > meta.row_range_end
                    || range.from() > range.to()
            })
        })
    {
        return Err(centroid_index::invalid(
            "Invalid deletion range for centroid scalar task",
        ));
    }
    let Role::Router(nlist) = group.descriptor.role else {
        unreachable!()
    };
    if group.vector_count == 0 {
        return Ok((
            vec![ScoredRowIds::empty(); work.queries.len()],
            IndexSearchTiming::default(),
        ));
    }
    let configuration = &work.resolved;
    let explicit_width = configuration
        .options
        .get("centroid.nprobe")
        .map(|value| {
            value
                .parse::<i32>()
                .ok()
                .filter(|value| *value > 0)
                .map(|width| (width as usize).min(nlist))
                .ok_or_else(|| Error::ConfigInvalid {
                    message: "'centroid.nprobe' must be a positive integer".into(),
                })
        })
        .transpose()?
        // Range queries probe all centers unless the user restricts them.
        .or_else(|| work.queries[0].distance_range.map(|_| nlist));
    if work.entry.index_file.index_type == "diskann"
        && configuration.options.contains_key("ivf.nprobe")
    {
        return Err(Error::ConfigInvalid {
            message: "Use 'centroid.nprobe' and 'diskann.l_search' for centroid-sharded DiskANN"
                .into(),
        });
    }
    let router = Router::load(
        evaluation.file_io,
        evaluation.table_path.trim_end_matches('/'),
        &group.router.index_file,
        &group.descriptor,
    )
    .await?;
    metric_check.check(
        VectorMetricCheck::file_key(&group.router.index_file),
        RawVectorMetric::from_vindex(router.metric),
    )?;
    if work
        .queries
        .iter()
        .any(|query| query.vector.len() != router.model.dimension())
    {
        return Err(centroid_index::invalid(format!(
            "Query vector dimension mismatch: centroid router expects {}",
            router.model.dimension()
        )));
    }

    let joint_enabled = explicit_width.is_none()
        && nlist == ROUTER_LISTS
        && router.metric == MetricType::L2
        && work.filter.is_none()
        && work.centroid_filter.is_none()
        && matches!(
            work.entry.index_file.index_type.as_str(),
            "ivf-flat" | "ivf-pq"
        )
        && [
            "ivf.nprobe",
            "diskann.l_search",
            "ivf.max_initial_filter_expansion_factor",
        ]
        .iter()
        .all(|option| !configuration.options.contains_key(*option));
    let search = RoutedSearch {
        evaluation,
        group,
        router: &router,
        configuration,
        explicit_width,
        metric_check,
        range_read_limiter,
        batch_parallelism,
        allow_buffered_read,
        joint_enabled,
        centroid_filter: work.centroid_filter.as_ref(),
    };
    let Some(predicate) = work.filter else {
        let mut timing = IndexSearchTiming::default();
        let results = search.execute_batch(&work.queries, &mut timing).await?;
        return Ok((results, timing));
    };
    let table = evaluation
        .table
        .ok_or_else(|| centroid_index::invalid("Vector post-filter requires table context"))?;
    let factor = post_filter::candidates_factor(&configuration.options)?;
    let range_size = meta.row_range_end.abs_diff(meta.row_range_start) + 1;
    let targets: Vec<_> = work.queries.iter().map(|query| query.limit).collect();
    for (query, &original_top_k) in work.queries.iter_mut().zip(&work.top_ks) {
        query.limit = post_filter::candidate_limit(original_top_k, factor, query.limit, range_size);
    }
    let max_candidates = work
        .queries
        .iter()
        .map(|query| query.limit)
        .max()
        .unwrap_or(1);
    let batch_size = post_filter::batch_size(max_candidates);
    let mut timing = IndexSearchTiming::default();
    let mut results = Vec::with_capacity(work.queries.len());
    for (queries, targets) in work
        .queries
        .chunks(batch_size)
        .zip(targets.chunks(batch_size))
    {
        let mut candidates = search.execute_batch(queries, &mut timing).await?;
        let from = meta.row_range_start as u64;
        if let Some(extra) =
            post_filter::additional_queries(queries, targets, work.proven.as_ref(), |i, ids| {
                let hits = &candidates[i].row_ids;
                hits.len() as u64 >= ids.len() && {
                    let found: RoaringTreemap = hits.iter().copied().collect();
                    ids.iter().all(|id| found.contains(from + id))
                }
            })
        {
            let additional = search.execute_batch(&extra, &mut timing).await?;
            for (hits, more) in candidates.iter_mut().zip(additional) {
                *hits = hits.or(&more);
            }
        }
        let candidate_ids: RoaringTreemap = candidates
            .iter()
            .flat_map(|hits| hits.row_ids.iter().copied())
            .collect();
        let matching = post_filter::matching_candidates(
            table,
            &predicate,
            from,
            work.proven.as_deref(),
            candidate_ids,
        )
        .await?;
        results.extend(candidates.into_iter().zip(targets).map(|(hits, &target)| {
            let (ids, scores) = hits
                .row_ids
                .into_iter()
                .zip(hits.scores)
                .filter(|(id, _)| matching.contains(*id))
                .unzip();
            // A hit returned by both searches occupies only one Top-K slot.
            ScoredRowIds::new(ids, scores).top_k(target)
        }));
    }
    Ok((results, timing))
}

struct RoutedSearch<'a> {
    evaluation: VectorSearchEvaluation<'a>,
    group: &'a Generation<'a>,
    router: &'a Router,
    configuration: &'a VectorIndexOptions,
    explicit_width: Option<usize>,
    metric_check: VectorMetricCheck,
    range_read_limiter: RangeReadLimiter,
    batch_parallelism: usize,
    allow_buffered_read: bool,
    joint_enabled: bool,
    centroid_filter: Option<&'a ScalarWork>,
}

impl RoutedSearch<'_> {
    async fn execute_batch(
        &self,
        queries: &[VectorSearch],
        timing: &mut IndexSearchTiming,
    ) -> Result<Vec<ScoredRowIds>> {
        let group = self.group;
        let router = self.router;
        let nlist = router.model.nlist();
        let explicit_width = self.explicit_width;
        let mut routes = Vec::with_capacity(queries.len());
        for search in queries {
            let matching = search.effective_include_row_ids().map(|ids| ids.len());
            let limit = matching
                .unwrap_or(u64::MAX)
                .min(group.vector_count)
                .min(search.limit as u64) as usize;
            let width = if limit == 0 {
                0
            } else {
                explicit_width.unwrap_or_else(|| {
                    centroid_index::automatic_width(
                        nlist,
                        group.vector_count,
                        search.limit,
                        matching,
                        router.metric,
                    )
                })
            };
            let nearest = if width == 0 {
                vec![]
            } else if explicit_width.is_none() && router.metric == MetricType::InnerProduct {
                (0..nlist).collect()
            } else {
                router
                    .model
                    .find_nearest_centroids(&search.vector, explicit_width.unwrap_or(nlist))
                    .map_err(centroid_index::router_error)?
            };
            routes.push(Route {
                nearest,
                visited: 0,
                width,
                limit,
                hits: ScoredRowIds::empty(),
                joint: false,
            });
        }

        if self.joint_enabled {
            self.resolve_joint_routes(queries, &mut routes);
        }

        let meta = group.router.index_file.global_index_meta.as_ref().unwrap();
        let mut batches_by_centroid = HashMap::<_, Vec<_>>::new();
        for (&range, batch) in &group.batches {
            for (&id, &shard) in &batch.shards {
                batches_by_centroid
                    .entry(id)
                    .or_default()
                    .push((range, batch, shard));
            }
        }
        let mut scalar_matches = HashMap::new();
        let mut shard_scalar_matches = HashMap::new();
        let include_ordinals = include_filter_ordinals(queries);
        let mut localized_includes = HashMap::new();
        loop {
            let mut queries_by_centroid = BTreeMap::<_, Vec<_>>::new();
            for (index, route) in routes.iter_mut().enumerate() {
                let probe = if route.joint {
                    Probe::Joint
                } else {
                    Probe::Standard
                };
                for &centroid in &route.nearest[route.visited..route.width] {
                    if batches_by_centroid.contains_key(&centroid) {
                        queries_by_centroid
                            .entry(centroid)
                            .or_default()
                            .push((index, probe));
                    }
                }
                route.visited = route.width;
            }
            for (centroid, pending) in queries_by_centroid {
                let (indices, probes): (Vec<_>, Vec<_>) = pending.into_iter().unzip();
                let probes = if probes.contains(&Probe::Joint) {
                    probes
                } else {
                    vec![]
                };
                for &(range, batch, entry) in &batches_by_centroid[&centroid] {
                    let mut shard_queries = Vec::with_capacity(indices.len());
                    let start = range.offset as u64;
                    let end = start + range.size as u64 - 1;
                    for &index in &indices {
                        let mut query = queries[index].clone();
                        if let Some(include) = query.effective_include_row_ids() {
                            if start != 0 || include.max().is_some_and(|last| last > end) {
                                let local = localized_includes
                                    .entry((range, include_ordinals[index]))
                                    .or_insert_with(|| {
                                        Arc::new(relative_rows(include, start, end))
                                    });
                                query.set_shared_include_row_ids(Arc::clone(local));
                            }
                        }
                        shard_queries.push(query);
                    }
                    if shard_queries.iter().all(|query| {
                        query
                            .effective_include_row_ids()
                            .is_some_and(RoaringTreemap::is_empty)
                    }) {
                        continue;
                    }
                    if let Some(centroid_filter) = self.centroid_filter {
                        let table = self.evaluation.table.ok_or_else(|| {
                            centroid_index::invalid("Centroid scalar search requires table context")
                        })?;
                        let rows = match scalar_matches.entry(range) {
                            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                                centroid_filter
                                    .predicate
                                    .matching(table, batch, range.size as u64)
                                    .await?,
                            ),
                        };
                        let shard_range = range.row_range(meta)?;
                        let filter = shard_scalar_matches
                            .entry((range, centroid))
                            .or_insert_with(|| {
                                Arc::new(centroid_filter.shard_rows(rows, &shard_range, centroid))
                            });
                        if filter.is_empty() {
                            continue;
                        }
                        let mut shard_includes = HashMap::new();
                        for (&index, query) in indices.iter().zip(&mut shard_queries) {
                            let eligible = query.effective_include_row_ids().map_or_else(
                                || Arc::clone(filter),
                                |include| {
                                    Arc::clone(
                                        shard_includes
                                            .entry(include_ordinals[index])
                                            .or_insert_with(|| Arc::new(include & filter.as_ref())),
                                    )
                                },
                            );
                            query.set_shared_include_row_ids(eligible);
                        }
                    }
                    let shard = VectorIndexWork {
                        extra_files: vec![],
                        proven: None,
                        entry: entry.clone(),
                        centroid_files: vec![],
                        centroid_filter: None,
                        queries: shard_queries,
                        resolved: self.configuration.clone(),
                        filter: None,
                        top_ks: vec![],
                    };
                    let (results, stats) = execute_vector_file_probes(
                        self.evaluation,
                        shard,
                        self.metric_check.clone(),
                        self.range_read_limiter.clone(),
                        self.batch_parallelism,
                        probes.clone(),
                        self.allow_buffered_read,
                    )
                    .await?;
                    add_timing(timing, stats);
                    for (&index, hits) in indices.iter().zip(results) {
                        let route = &mut routes[index];
                        route.hits = route.hits.or(&hits).top_k(route.limit);
                    }
                }
            }

            let mut expand = false;
            if explicit_width.is_none() {
                for route in &mut routes {
                    if route.width > 0
                        && route.width < nlist
                        && route.hits.row_ids.len() < route.limit
                    {
                        route.width = route.width.saturating_mul(2).min(nlist);
                        route.joint = false;
                        expand = true;
                    }
                }
            }
            if !expand {
                break;
            }
        }
        Ok(routes.into_iter().map(|route| route.hits).collect())
    }

    fn resolve_joint_routes(&self, queries: &[VectorSearch], routes: &mut [Route]) {
        for (route, query) in routes.iter_mut().zip(queries) {
            if route.width != AUTOMATIC_WIDTH
                || !(10..=100).contains(&query.limit)
                || query.effective_include_row_ids().is_some()
            {
                continue;
            }
            let compatible = route.nearest[..JOINT_OUTER_PROBES].iter().all(|id| {
                let mut shards = self.group.batches.values().filter_map(|batch| {
                    batch
                        .shards
                        .get(id)
                        .map(|entry| (entry, batch.local_nlists.get(id)))
                });
                matches!(shards.next(), Some((entry, Some(&SHARD_LISTS)))
                    if entry.index_file.row_count >= (JOINT_INNER_PROBES * query.limit) as i64)
                    && shards.next().is_none()
            });
            if compatible {
                route.width = JOINT_OUTER_PROBES;
                route.joint = true;
            }
        }
    }
}

fn include_filter_ordinals(queries: &[VectorSearch]) -> Vec<usize> {
    let mut shared_ordinals = HashMap::new();
    queries
        .iter()
        .enumerate()
        .map(|(index, query)| {
            query.shared_include_row_ids.as_ref().map_or(index, |rows| {
                *shared_ordinals.entry(Arc::as_ptr(rows)).or_insert(index)
            })
        })
        .collect()
}

fn add_timing(timing: &mut IndexSearchTiming, stats: IndexSearchTiming) {
    timing.permit_wait = timing.permit_wait.saturating_add(stats.permit_wait);
    timing.file_reader_open = timing
        .file_reader_open
        .saturating_add(stats.file_reader_open);
}

#[cfg(test)]
#[path = "centroid_joint_tests.rs"]
mod joint_tests;
