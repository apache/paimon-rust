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

//! Run one batch per captured bucket. Only the coordinator bounds the global
//! ANN pool and reranks it, just as it does for local execution.

use super::*;
use crate::table::pk_vector_orchestrator::validate_row_position;
use crate::table::search_task::{
    execute_tasks, invalid, SearchTask, SearchTaskExecutor, SEARCH_TASK_WINDOW,
};
use crate::table::SearchScanSplit;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

#[derive(Serialize, Deserialize)]
struct BucketSearch<'a> {
    column: String,
    queries: Cow<'a, [Vec<f32>]>,
    limit: usize,
    range: Option<(Option<f64>, Option<f64>)>,
    filter: Option<Predicate>,
    options: HashMap<String, String>,
    index_type: Option<String>,
    index_metric: String,
}

#[derive(Serialize, Deserialize)]
struct Hit {
    file: String,
    position: i64,
    distance: u32,
}

impl From<PkVectorCandidate> for Hit {
    fn from(candidate: PkVectorCandidate) -> Self {
        Self {
            file: candidate.data_file_name,
            position: candidate.row_position,
            distance: candidate.distance.to_bits(),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Matches {
    indexed: Vec<Hit>,
    exact: Vec<Hit>,
}

#[cfg(any(feature = "internal-api", test))]
pub(in crate::table) async fn execute_bucket(
    table: &crate::table::SnapshotRead,
    payload: &serde_json::Value,
) -> crate::Result<serde_json::Value> {
    let (source, task): (SearchScanSplit, BucketSearch<'_>) =
        Deserialize::deserialize(payload).map_err(invalid_json)?;
    let plan = crate::table::pk_vector_scan::plan_from_search_splits(
        table,
        &task.column,
        task.filter.as_ref(),
        table.snapshot().cloned(),
        &[source],
    )?;
    let queries: Vec<_> = task.queries.iter().map(Vec::as_slice).collect();
    let target = crate::vector_search::VectorSearchTarget {
        limit: task.limit,
        range: task
            .range
            .map(|(min, max)| crate::vector_search::VectorDistanceRange::new(min, max))
            .transpose()?,
    };
    let mut params = PkVectorSearchParams::resolve(
        table,
        &task.options,
        task.filter.as_ref(),
        &task.column,
        &queries,
        target,
        task.index_type.as_deref(),
    )?;
    params.index_metric = VectorSearchMetric::parse(&task.index_metric)?;
    let searches = search_pk_raw_candidates_batch_with_plan(
        table,
        task.filter.as_ref(),
        &table.schema().core_options(),
        &task.column,
        &queries,
        task.limit,
        &plan,
        &params,
    )
    .await?;
    serde_json::to_value(
        searches
            .into_iter()
            .map(|search| Matches {
                indexed: search.indexed.into_iter().map(Hit::from).collect(),
                exact: search.exact.into_iter().map(Hit::from).collect(),
            })
            .collect::<Vec<_>>(),
    )
    .map_err(invalid_json)
}

fn invalid_json(error: serde_json::Error) -> crate::Error {
    invalid(format!(
        "Invalid primary-key vector task or result: {error}"
    ))
}

impl PkVectorRead {
    pub(super) async fn search_buckets(
        &self,
        executor: &dyn SearchTaskExecutor,
        sources: &[SearchScanSplit],
        plan: &PkVectorScanPlan,
        params: &PkVectorSearchParams,
    ) -> crate::Result<Vec<OrchestratorSearchResult>> {
        // Planning can prune partitions or reorder buckets. Re-associate by
        // the physical bucket key instead of using the input ordinal.
        let key = |split: &DataSplit| (split.partition().to_serialized_bytes(), split.bucket());
        let mut by_bucket = HashMap::new();
        for source in sources {
            if let SearchScanSplit::PrimaryKey { data_split, .. } = source {
                by_bucket.insert(key(data_split), source);
            }
        }
        let table = crate::table::SnapshotRead::new(self.table.clone())
            .with_snapshot(plan.snapshot.as_ref());
        let search = BucketSearch {
            column: self.vector_column.clone(),
            queries: Cow::Borrowed(&self.queries),
            limit: self.target.limit,
            range: self
                .target
                .range
                .map(|r| (r.min_distance(), r.max_distance())),
            filter: self.filter.clone(),
            options: self.options.clone(),
            index_type: params.vector_options.index_type.clone(),
            index_metric: params.index_metric.as_str().into(),
        };
        let mut searches = self
            .queries
            .iter()
            .map(|_| OrchestratorSearchResult {
                indexed: vec![],
                exact: vec![],
            })
            .collect::<Vec<_>>();
        // Bound both the expanded JSON query matrices and outstanding results.
        // Carry only the global Top-K pools across windows.
        for (window, splits) in plan.splits.chunks(SEARCH_TASK_WINDOW).enumerate() {
            let mut tasks = Vec::with_capacity(splits.len());
            for split in splits {
                let source = by_bucket
                    .remove(&key(&split.data_split))
                    .ok_or_else(|| invalid("Missing source for primary-key vector bucket"))?;
                tasks.push(SearchTask::new(
                    &table,
                    "pk-vector-bucket",
                    serde_json::to_value((source, &search)).map_err(invalid_json)?,
                )?);
            }
            let start = window * SEARCH_TASK_WINDOW;
            for (split_index, payload) in (start..).zip(execute_tasks(executor, tasks).await?) {
                merge_bucket(
                    &mut searches,
                    &plan.splits[split_index].data_split,
                    split_index,
                    serde_json::from_value(payload).map_err(invalid_json)?,
                    params.indexed_limit,
                    self.target.limit,
                )?;
            }
        }
        Ok(searches)
    }
}

fn merge_bucket(
    searches: &mut [OrchestratorSearchResult],
    split: &DataSplit,
    split_index: usize,
    results: Vec<Matches>,
    indexed_limit: usize,
    exact_limit: usize,
) -> crate::Result<()> {
    if searches.len() != results.len() {
        return Err(invalid(
            "Primary-key vector worker returned the wrong query count",
        ));
    }
    let files = split
        .data_files()
        .iter()
        .map(|f| (f.file_name.as_str(), f.row_count))
        .collect::<HashMap<_, _>>();
    for (search, hits) in searches.iter_mut().zip(results) {
        for (candidates, hits, limit) in [
            (&mut search.indexed, hits.indexed, indexed_limit),
            (&mut search.exact, hits.exact, exact_limit),
        ] {
            if hits.len() > limit {
                return Err(invalid("Too many primary-key vector candidates"));
            }
            let mut incoming = Vec::with_capacity(hits.len());
            for hit in hits {
                let count = files
                    .get(hit.file.as_str())
                    .ok_or_else(|| invalid("Unknown primary-key vector data file"))?;
                validate_row_position(&hit.file, hit.position, *count)?;
                incoming.push(PkVectorCandidate {
                    split_index,
                    partition: split.partition().clone(),
                    bucket: split.bucket(),
                    data_file_name: hit.file,
                    row_position: hit.position,
                    distance: f32::from_bits(hit.distance),
                });
            }
            *candidates = merge_candidates(std::mem::take(candidates), incoming, limit);
        }
    }
    Ok(())
}
