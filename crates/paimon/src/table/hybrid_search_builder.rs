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

//! Hybrid search builder for combining multiple search routes.
//!
//! Reference: `org.apache.paimon.table.source.HybridSearchBuilder`.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

#[cfg(test)]
use arrow_array::RecordBatch;
use futures::{stream, StreamExt, TryStreamExt};

#[cfg(test)]
use crate::spec::SCAN_SNAPSHOT_ID_OPTION;
use crate::spec::{CoreOptions, Predicate, Snapshot};
use crate::table::pk_search_position::PrimaryKeySearchPosition;
use crate::table::pk_search_ranker::{self, Ranking};
use crate::table::pk_vector_indexed_split_read::PkVectorIndexedSplit;
use crate::table::source::DataSplit;
use crate::table::vector_search_common::ensure_no_reserved_read_columns;
use crate::table::{ArrowRecordBatchStream, GlobalIndexResult, RowRange, Table};
use crate::vector_search::ScoredRowIds;

const RRF_K: f32 = 60.0;
const MAX_ROUTE_WORKERS: usize = 4;

#[cfg(test)]
mod parity_tests;

#[cfg(test)]
mod phased_tests;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HybridSearchRanker {
    Rrf,
    WeightedScore,
    Mrr,
}

impl HybridSearchRanker {
    pub const RRF: &'static str = "rrf";
    pub const WEIGHTED_SCORE: &'static str = "weighted_score";
    pub const MRR: &'static str = "mrr";

    pub fn parse(ranker: &str) -> crate::Result<Self> {
        match ranker.trim().to_ascii_lowercase().as_str() {
            "" | Self::RRF => Ok(Self::Rrf),
            Self::WEIGHTED_SCORE => Ok(Self::WeightedScore),
            Self::MRR => Ok(Self::Mrr),
            _ => Err(crate::Error::ConfigInvalid {
                message: format!("Unsupported hybrid ranker: {ranker}"),
            }),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rrf => Self::RRF,
            Self::WeightedScore => Self::WEIGHTED_SCORE,
            Self::Mrr => Self::MRR,
        }
    }

    /// Fuse scored results from one address space without resolving a table or executing queries.
    /// A shared captured table remains attached when every nonempty input uses
    /// the same read view. External or conflicting views retain only scores.
    pub fn rank(
        &self,
        results: &[HybridSearchWeightedResult],
        limit: usize,
    ) -> crate::Result<GlobalIndexResult> {
        if limit == 0 {
            return Err(crate::Error::ConfigInvalid {
                message: "Limit must be positive".into(),
            });
        }
        if results.iter().any(|r| r.result.is_split_result()) {
            if results.iter().any(|r| !r.result.is_split_result()) {
                return Err(mixed_routes());
            }
            return self.rank_physical(results, limit);
        }
        let weighted = results
            .iter()
            .map(|result| {
                Ok(WeightedRouteResult {
                    result: result.result.row_ids()?.clone(),
                    weight: result.weight,
                })
            })
            .collect::<crate::Result<Vec<_>>>()?;
        let hits = rank_results(*self, &weighted, limit);
        Ok(match rank_read_table(results) {
            Some(table) => GlobalIndexResult::from_global_search(Arc::new(table.clone()), hits),
            None => GlobalIndexResult::from_scored_row_ids(hits),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HybridSearchRouteKind {
    Vector,
    FullText,
}

#[derive(Clone, Debug)]
pub struct HybridSearchRoute {
    kind: HybridSearchRouteKind,
    field_name: String,
    vector: Option<Vec<f32>>,
    full_text_query: Option<String>,
    limit: usize,
    weight: f32,
    options: HashMap<String, String>,
}

impl HybridSearchRoute {
    pub fn vector(
        field_name: impl Into<String>,
        vector: Vec<f32>,
        limit: usize,
        weight: f32,
        options: HashMap<String, String>,
    ) -> crate::Result<Self> {
        let field_name = field_name.into();
        Self::validate_common(&field_name, limit, weight)?;
        Ok(Self {
            kind: HybridSearchRouteKind::Vector,
            field_name,
            vector: Some(vector),
            full_text_query: None,
            limit,
            weight,
            options,
        })
    }

    pub fn full_text(
        field_name: impl Into<String>,
        query: impl Into<String>,
        limit: usize,
        weight: f32,
        options: HashMap<String, String>,
    ) -> crate::Result<Self> {
        if !options.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "Full-text hybrid route options are not supported yet".to_string(),
            });
        }

        let field_name = field_name.into();
        let query = query.into();
        Self::validate_common(&field_name, limit, weight)?;

        Ok(Self {
            kind: HybridSearchRouteKind::FullText,
            field_name,
            vector: None,
            full_text_query: Some(query),
            limit,
            weight,
            options,
        })
    }

    fn validate_common(field_name: &str, limit: usize, weight: f32) -> crate::Result<()> {
        if field_name.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: "Field name cannot be null or empty".to_string(),
                source: None,
            });
        }
        if limit == 0 {
            return Err(crate::Error::ConfigInvalid {
                message: "Limit must be positive".to_string(),
            });
        }
        if !weight.is_finite() || weight <= 0.0 {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Weight must be finite and positive, got: {weight}"),
            });
        }
        Ok(())
    }

    pub fn kind(&self) -> HybridSearchRouteKind {
        self.kind
    }

    pub fn field_name(&self) -> &str {
        &self.field_name
    }

    pub fn vector_value(&self) -> Option<&[f32]> {
        self.vector.as_deref()
    }

    pub fn full_text_query(&self) -> Option<&str> {
        self.full_text_query.as_deref()
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn weight(&self) -> f32 {
        self.weight
    }

    pub fn options(&self) -> &HashMap<String, String> {
        &self.options
    }
}

/// An independently executable route retaining the hybrid search's captured view.
///
/// Typed builder handles share each route's live configuration and captured
/// table, so edits through a getter affect later executions of the route.
#[derive(Clone)]
pub struct HybridSearchRouteBuilder {
    table: Arc<Table>,
    snapshot: super::ReadSnapshot,
    route: HybridSearchRoute,
    builder: RouteSearchBuilder,
}

#[derive(Clone)]
enum RouteSearchBuilder {
    Vector(super::VectorSearchBuilder<'static>),
    FullText(super::FullTextSearchBuilder<'static>),
}

impl fmt::Debug for HybridSearchRouteBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HybridSearchRouteBuilder")
            .field("table", &self.table)
            .field("route", &self.route)
            .finish()
    }
}

impl HybridSearchRouteBuilder {
    pub fn route(&self) -> &HybridSearchRoute {
        &self.route
    }

    pub fn snapshot(&self) -> Option<&Snapshot> {
        self.snapshot.snapshot()
    }

    pub fn table(&self) -> &Arc<Table> {
        &self.table
    }

    pub fn vector_search_builder(&self) -> crate::Result<super::VectorSearchBuilder<'static>> {
        self.require_kind(HybridSearchRouteKind::Vector)?;
        match &self.builder {
            RouteSearchBuilder::Vector(builder) => Ok(builder.clone()),
            _ => unreachable!("validated vector route"),
        }
    }

    pub fn full_text_search_builder(&self) -> crate::Result<super::FullTextSearchBuilder<'static>> {
        self.require_kind(HybridSearchRouteKind::FullText)?;
        match &self.builder {
            RouteSearchBuilder::FullText(builder) => Ok(builder.clone()),
            _ => unreachable!("validated full-text route"),
        }
    }

    /// Execute this route against the same view as every sibling route.
    pub async fn execute(&self) -> crate::Result<GlobalIndexResult> {
        self.prepare(None)?.await
    }

    fn require_kind(&self, expected: HybridSearchRouteKind) -> crate::Result<()> {
        if self.route.kind != expected {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Hybrid route is {:?}, expected {expected:?}",
                    self.route.kind
                ),
            });
        }
        Ok(())
    }

    // Validate all routes before scheduling any work, using the exact
    // scan/read pair captured for execution.
    fn prepare<'a>(
        &self,
        executor: Option<&'a dyn super::SearchTaskExecutor>,
    ) -> crate::Result<futures::future::BoxFuture<'a, crate::Result<GlobalIndexResult>>> {
        match &self.builder {
            RouteSearchBuilder::Vector(builder) => {
                let (scan, read) = builder.new_scan_and_read()?;
                Ok(Box::pin(async move {
                    let plan = scan.plan().await?;
                    match executor {
                        Some(executor) => read.read_with_executor(plan, executor).await,
                        None => read.read(plan).await,
                    }
                }))
            }
            RouteSearchBuilder::FullText(builder) => {
                let (scan, read) = builder.new_scan_and_read()?;
                Ok(Box::pin(async move {
                    let plan = scan.scan().await?;
                    match executor {
                        Some(executor) => read.read_with_executor(plan, executor).await,
                        None => read.read(plan).await,
                    }
                }))
            }
        }
    }
}

/// A scored global selection and its positive fusion weight.
#[derive(Clone, Debug)]
pub struct HybridSearchWeightedResult {
    result: GlobalIndexResult,
    weight: f32,
}

impl HybridSearchWeightedResult {
    pub fn new(result: GlobalIndexResult, weight: f32) -> crate::Result<Self> {
        if !weight.is_finite() || weight <= 0.0 {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Weight must be finite and positive, got: {weight}"),
            });
        }
        if result.is_split_result() && result.positions().is_err() {
            return Err(crate::Error::Unsupported {
                message: "Hybrid route ranking requires scored primary-key physical results".into(),
            });
        }
        let result = if result.is_split_result() || result.row_ids().is_ok() {
            result
        } else if result.is_empty() {
            GlobalIndexResult::from_scored_row_ids(ScoredRowIds::empty())
        } else {
            return Err(crate::Error::Unsupported {
                message: "Hybrid search requires scored index results".into(),
            });
        };
        Ok(Self { result, weight })
    }

    pub fn weight(&self) -> f32 {
        self.weight
    }

    pub fn result(&self) -> &GlobalIndexResult {
        &self.result
    }
}

/// A checked scored global result with its route's configuration.
#[derive(Clone, Debug)]
pub struct HybridSearchRouteResult {
    route: HybridSearchRoute,
    weighted: HybridSearchWeightedResult,
}

impl HybridSearchRouteResult {
    pub fn new(route: HybridSearchRoute, result: GlobalIndexResult) -> crate::Result<Self> {
        let weighted = HybridSearchWeightedResult::new(result, route.weight)?;
        Ok(Self { route, weighted })
    }

    pub fn route(&self) -> &HybridSearchRoute {
        &self.route
    }

    pub fn result(&self) -> &GlobalIndexResult {
        self.weighted.result()
    }
}

pub struct HybridSearchBuilder<'a> {
    table: &'a Table,
    routes: Vec<HybridSearchRoute>,
    limit: Option<usize>,
    ranker: HybridSearchRanker,
    filter: Option<Predicate>,
    pinned_snapshot: Option<Option<Snapshot>>,
}

impl<'a> HybridSearchBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self {
            table,
            routes: Vec::new(),
            limit: None,
            ranker: HybridSearchRanker::Rrf,
            filter: None,
            pinned_snapshot: None,
        }
    }

    pub fn add_route(&mut self, route: HybridSearchRoute) -> &mut Self {
        self.routes.push(route);
        self
    }

    pub fn add_vector_route(
        &mut self,
        field_name: &str,
        vector: Vec<f32>,
        limit: usize,
        weight: f32,
        options: HashMap<String, String>,
    ) -> crate::Result<&mut Self> {
        self.routes.push(HybridSearchRoute::vector(
            field_name, vector, limit, weight, options,
        )?);
        Ok(self)
    }

    pub fn add_full_text_route(
        &mut self,
        field_name: &str,
        query: &str,
        limit: usize,
        weight: f32,
        options: HashMap<String, String>,
    ) -> crate::Result<&mut Self> {
        self.routes.push(HybridSearchRoute::full_text(
            field_name, query, limit, weight, options,
        )?);
        Ok(self)
    }

    pub fn with_limit(&mut self, limit: usize) -> &mut Self {
        self.limit = Some(limit);
        self
    }

    /// Reuse a read view already resolved by the caller, preserving the current
    /// query schema. `None` pins an empty view even if a later commit appears.
    pub fn with_snapshot(&mut self, snapshot: Option<&Snapshot>) -> &mut Self {
        self.pinned_snapshot = Some(snapshot.cloned());
        self
    }

    /// Apply the same pre-filter to every route before its own Top-K.
    /// Partition conjuncts are pruned by each route's scan. On primary-key
    /// tables, each route evaluates the remaining predicates on its source
    /// rows before ranking. Only visible matches contribute to fusion.
    pub fn with_filter(&mut self, filter: Predicate) -> &mut Self {
        super::vector_search_common::add_filter(&mut self.filter, filter);
        self
    }

    /// Add a partition-only predicate, using table field indices like other builders.
    pub fn with_partition_filter(&mut self, filter: Predicate) -> crate::Result<&mut Self> {
        super::partition_filter::validate_partition_filter(self.table, &filter)?;
        Ok(self.with_filter(filter))
    }

    pub fn with_ranker(&mut self, ranker: &str) -> crate::Result<&mut Self> {
        self.ranker = HybridSearchRanker::parse(ranker)?;
        Ok(self)
    }

    pub fn with_rrf_ranker(&mut self) -> &mut Self {
        self.ranker = HybridSearchRanker::Rrf;
        self
    }

    pub fn with_weighted_score_ranker(&mut self) -> &mut Self {
        self.ranker = HybridSearchRanker::WeightedScore;
        self
    }

    pub fn with_mrr_ranker(&mut self) -> &mut Self {
        self.ranker = HybridSearchRanker::Mrr;
        self
    }

    /// Configure every route against one captured snapshot, including an
    /// explicitly empty view. Queries may be completed on the returned builders;
    /// routes remain usable after this builder is dropped.
    pub async fn route_builders(&self) -> crate::Result<Vec<HybridSearchRouteBuilder>> {
        self.validate_configuration()?;
        let table = self
            .route_read()
            .await?
            .unwrap_or_else(|| super::SnapshotRead::new(self.table.clone()).with_snapshot(None));
        Ok(self.owned_route_builders(&table))
    }

    pub fn to_route_result(
        &self,
        route: &HybridSearchRouteBuilder,
        result: GlobalIndexResult,
    ) -> crate::Result<HybridSearchRouteResult> {
        HybridSearchRouteResult::new(route.route.clone(), result)
    }

    /// Fuse already evaluated routes without reading table metadata or
    /// re-running a search. Preserve the shared captured read context, if any.
    pub fn rank(
        &self,
        route_results: &[HybridSearchRouteResult],
    ) -> crate::Result<GlobalIndexResult> {
        let limit = self.validate_search()?;
        let weighted = route_results
            .iter()
            .map(|route| route.weighted.clone())
            .collect::<Vec<_>>();
        self.ranker.rank(&weighted, limit)
    }

    /// Execute and fuse routes, retaining scores and the captured read view.
    pub async fn execute(&self) -> crate::Result<super::GlobalIndexResult> {
        self.execute_internal(None).await
    }

    /// Schedule each route's shard work while preserving one shared snapshot
    /// and the configured core fusion ranker.
    #[cfg(any(feature = "internal-api", test))]
    pub(crate) async fn execute_with_executor(
        &self,
        executor: &dyn super::SearchTaskExecutor,
    ) -> crate::Result<super::GlobalIndexResult> {
        self.execute_internal(Some(executor)).await
    }

    async fn execute_internal(
        &self,
        executor: Option<&dyn super::SearchTaskExecutor>,
    ) -> crate::Result<super::GlobalIndexResult> {
        let core = CoreOptions::new(self.table.schema().options());
        core.ensure_read_authorized()?;
        if executor.is_some() && !core.data_evolution_enabled() {
            return Err(crate::Error::Unsupported {
                message: "Scheduled hybrid search requires a data-evolution table".into(),
            });
        }
        let routes = self.route_builders().await?;
        let work = routes
            .iter()
            .map(|route| route.prepare(executor))
            .collect::<crate::Result<Vec<_>>>()?;
        // Bound concurrent route work while retaining input order for fusion.
        let results = stream::iter(work)
            .buffered(MAX_ROUTE_WORKERS)
            .try_collect::<Vec<_>>()
            .await?;
        let results = routes
            .iter()
            .zip(results)
            .map(|(route, result)| self.to_route_result(route, result))
            .collect::<crate::Result<Vec<_>>>()?;
        self.rank(&results)
    }

    fn validate_search(&self) -> crate::Result<usize> {
        if self.routes.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "Routes cannot be empty".into(),
            });
        }
        self.limit
            .filter(|limit| *limit > 0)
            .ok_or_else(|| crate::Error::ConfigInvalid {
                message: "Limit must be positive, set via with_limit()".into(),
            })
    }

    fn validate_configuration(&self) -> crate::Result<()> {
        let core = CoreOptions::new(self.table.schema().options());
        core.ensure_read_authorized()?;
        self.validate_search()?;
        self.classify_routes(&core)?;
        for route in &self.routes {
            if route.kind == HybridSearchRouteKind::Vector
                && !self
                    .table
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| field.name() == route.field_name)
            {
                return Err(crate::Error::ConfigInvalid {
                    message: format!("Vector column '{}' does not exist", route.field_name),
                });
            }
        }
        Ok(())
    }

    fn owned_route_builders(&self, read: &super::SnapshotRead) -> Vec<HybridSearchRouteBuilder> {
        self.routes
            .iter()
            .map(|route| {
                let builder = match route.kind {
                    HybridSearchRouteKind::Vector => {
                        RouteSearchBuilder::Vector(configure_vector_route_builder(
                            {
                                let mut builder =
                                    super::VectorSearchBuilder::from_owned(read.table.clone());
                                builder.with_snapshot(read.snapshot());
                                builder
                            },
                            route,
                            self.filter.as_ref(),
                        ))
                    }
                    HybridSearchRouteKind::FullText => {
                        RouteSearchBuilder::FullText(configure_full_text_route_builder(
                            {
                                let mut builder =
                                    super::FullTextSearchBuilder::from_owned(read.table.clone());
                                builder.with_snapshot(read.snapshot());
                                builder
                            },
                            route,
                            self.filter.as_ref(),
                        ))
                    }
                };
                HybridSearchRouteBuilder {
                    table: read.table.clone(),
                    snapshot: read.selection.clone().expect("route has a captured read"),
                    route: route.clone(),
                    builder,
                }
            })
            .collect()
    }

    #[cfg(test)]
    fn vector_route_builder<'t>(
        &self,
        table: &'t Table,
        route: &HybridSearchRoute,
    ) -> super::VectorSearchBuilder<'t> {
        configure_vector_route_builder(
            table.new_vector_search_builder(),
            route,
            self.filter.as_ref(),
        )
    }

    /// Materialize the fused hybrid search hits into Arrow rows, best-fused-score
    /// first, with a `__paimon_search_score` column appended. Only the primary-key
    /// hybrid path can materialize rows: every route must resolve to a physical
    /// primary-key route (vector column configured in `pk-vector.index.columns`,
    /// full-text column in `pk-full-text.index.columns` with data-evolution
    /// disabled). A mixed PK/global set of routes fails loud, and an all-global
    /// (append/data-evolution) hybrid is unsupported here — those use
    /// `execute`. Mirrors Java `HybridSearchBuilderImpl` PK path.
    pub async fn execute_read(&self) -> crate::Result<ArrowRecordBatchStream> {
        let core = CoreOptions::new(self.table.schema().options());
        core.ensure_read_authorized()?;
        self.validate_search()?;

        match self.classify_routes(&core)? {
            HybridAddressSpace::PrimaryKey => {
                ensure_no_reserved_read_columns(self.table.schema().fields())?;
                self.execute().await?.new_read_builder().read().await
            }
            HybridAddressSpace::Global => Err(crate::Error::Unsupported {
                message: "materialized hybrid read (execute_read) is only supported on the \
                          primary-key hybrid path; use execute for the \
                          append/data-evolution path"
                    .to_string(),
            }),
        }
    }

    /// Classify the route set as an all-primary-key or an all-global hybrid,
    /// failing loud when the two address spaces are mixed (mirrors Java `rank`).
    fn classify_routes(&self, core: &CoreOptions<'_>) -> crate::Result<HybridAddressSpace> {
        let mut any_pk = false;
        let mut any_global = false;
        for route in &self.routes {
            if route_is_primary_key(core, route, !self.table.schema().primary_keys().is_empty()) {
                any_pk = true;
            } else {
                any_global = true;
            }
        }
        if any_pk && any_global {
            return Err(mixed_routes());
        }
        Ok(if any_pk {
            HybridAddressSpace::PrimaryKey
        } else {
            HybridAddressSpace::Global
        })
    }

    /// Resolve the ONE snapshot every route must plan against, as an
    /// optional pinned table copy. Mirrors Java
    /// `HybridSearchBuilderImpl.routeBuilders()`, which resolves a single snapshot
    /// up front and injects it into every route builder.
    ///
    /// Cache the resolved snapshot rather than just its id: retained tags must
    /// remain readable even when the original snapshot file has expired.
    /// `None` means the one resolved view is empty.
    async fn route_read(&self) -> crate::Result<Option<super::SnapshotRead>> {
        let snapshot = match &self.pinned_snapshot {
            Some(head) => head.clone(),
            None => self.table.resolve_read_snapshot().await?,
        };
        Ok(snapshot
            .as_ref()
            .map(|s| super::SnapshotRead::new(self.table.clone()).with_snapshot(Some(s))))
    }
}

fn mixed_routes() -> crate::Error {
    crate::Error::Unsupported {
        message: "Hybrid search cannot combine physical primary-key positions and global row-id address spaces.".into(),
    }
}

impl HybridSearchRanker {
    fn rank_physical(
        &self,
        routes: &[HybridSearchWeightedResult],
        limit: usize,
    ) -> crate::Result<GlobalIndexResult> {
        let snapshot_id =
            check_single_snapshot(routes.iter().map(|r| r.result.snapshot_id().unwrap_or(0)))?
                .unwrap_or(0);
        let mut sources = routes.iter().filter_map(|r| r.result.physical_source());
        let source = sources.next();
        if sources.any(|other| Some(other) != source) {
            return Err(crate::Error::ConfigInvalid {
                message: "Primary-key hybrid routes must use the same table and branch".into(),
            });
        }
        let mut rankings = Vec::with_capacity(routes.len());
        for route in routes {
            let mut positions = route.result.positions()?.to_vec();
            if positions.is_empty() {
                continue;
            }
            let distances = route.result.cosine_distances();
            if let Some(distances) = distances {
                // Negation preserves order for RRF/MRR and the relative scale for weighted scores.
                for (position, distance) in positions.iter_mut().zip(distances) {
                    position.score = -distance;
                }
            }
            rankings.push(
                Ranking::new(positions, route.weight as f64)?
                    .with_cosine_distance_scores(distances.is_some()),
            );
        }
        let fused = match self {
            Self::Rrf => pk_search_ranker::weighted_rrf(&rankings, limit),
            Self::WeightedScore => pk_search_ranker::weighted_score(&rankings, limit),
            Self::Mrr => pk_search_ranker::weighted_mrr(&rankings, limit),
        }?;
        let sources = collect_physical_sources(routes)?;
        let splits = build_hybrid_indexed_splits(&fused, &sources)?;
        let table = rank_read_table(routes).cloned().map(Arc::new);
        GlobalIndexResult::from_indexed_splits(table, snapshot_id, fused, splits, None, source)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HybridAddressSpace {
    PrimaryKey,
    Global,
}

/// Whether a route resolves to a physical primary-key route. Vector: the queried
/// column is a configured `pk-vector.index.columns` entry (membership via the
/// non-erroring accessor so a malformed config cannot misclassify an unrelated
/// route). Full-text: data-evolution disabled AND the column configured in
/// `pk-full-text.index.columns`.
fn route_is_primary_key(
    core: &CoreOptions<'_>,
    route: &HybridSearchRoute,
    primary_key: bool,
) -> bool {
    if !primary_key || core.data_evolution_enabled() {
        return false;
    }
    match route.kind {
        HybridSearchRouteKind::Vector => {
            core.vector_index_enabled()
                && core
                    .vector_index_columns()
                    .iter()
                    .any(|c| c == route.field_name())
        }
        HybridSearchRouteKind::FullText => {
            !core.data_evolution_enabled()
                && core
                    .full_text_index_columns()
                    .iter()
                    .any(|c| c == route.field_name())
        }
    }
}

/// Assert every primary-key route pinned the same snapshot, returning it. Mirrors
/// the `checkArgument` in Java `rankPhysical`: fusing across snapshots would
/// search/materialize physical rows against inconsistent versions.
fn check_single_snapshot(
    snapshot_ids: impl IntoIterator<Item = i64>,
) -> crate::Result<Option<i64>> {
    let mut pinned: Option<i64> = None;
    for snapshot_id in snapshot_ids {
        match pinned {
            None => pinned = Some(snapshot_id),
            Some(existing) if existing != snapshot_id => {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "primary-key hybrid routes must use the same snapshot, but found {existing} and {snapshot_id}"
                    ),
                    source: None,
                });
            }
            _ => {}
        }
    }
    Ok(pinned)
}

/// Physical file identity for the physical-sources map: `(partition bytes, bucket,
/// data file name)`.
type PhysicalFileKey = (Vec<u8>, i32, String);

/// Collect the single-file source splits across all routes into a map keyed by
/// physical file identity, validating that a file appearing in more than one route
/// carries consistent metadata and deletion-file state. Mirrors Java
/// `physicalSources`'s duplicate-consistency guard.
fn collect_physical_sources(
    routes: &[HybridSearchWeightedResult],
) -> crate::Result<HashMap<PhysicalFileKey, DataSplit>> {
    let mut available: HashMap<PhysicalFileKey, DataSplit> = HashMap::new();
    for route in routes {
        for split in route.result.splits()? {
            if split.data_files().len() != 1 {
                return Err(crate::Error::DataInvalid {
                    message: "primary-key scored source split must contain exactly one data file"
                        .to_string(),
                    source: None,
                });
            }
            let file = &split.data_files()[0];
            let key = (
                split.partition().to_serialized_bytes(),
                split.bucket(),
                file.file_name.clone(),
            );
            match available.get(&key) {
                None => {
                    available.insert(key, split.clone());
                }
                Some(previous) => {
                    let prev_file = &previous.data_files()[0];
                    let prev_dv = previous
                        .data_deletion_files()
                        .and_then(|dfs| dfs.first().cloned().flatten());
                    let cur_dv = split
                        .data_deletion_files()
                        .and_then(|dfs| dfs.first().cloned().flatten());
                    let consistent = previous.snapshot_id() == split.snapshot_id()
                        && previous.bucket_path() == split.bucket_path()
                        && previous.total_buckets() == split.total_buckets()
                        && prev_file.file_size == file.file_size
                        && prev_file.row_count == file.row_count
                        && prev_dv == cur_dv;
                    if !consistent {
                        return Err(crate::Error::DataInvalid {
                            message: format!(
                                "primary-key hybrid routes contain inconsistent metadata for data file {}",
                                file.file_name
                            ),
                            source: None,
                        });
                    }
                }
            }
        }
    }
    Ok(available)
}

/// Group the fused positions by physical file, look up each file's single-file
/// source split, and build one `PkVectorIndexedSplit` per file carrying the FUSED
/// raw scores aligned to ascending position order. A fused position referencing a
/// file no route sourced fails loud (mirrors Java `physicalSources`'s selection).
fn build_hybrid_indexed_splits(
    fused: &[PrimaryKeySearchPosition],
    available: &HashMap<PhysicalFileKey, DataSplit>,
) -> crate::Result<Vec<PkVectorIndexedSplit>> {
    // BTreeMap keeps a deterministic ascending group order. Value: (position, score).
    let mut groups: BTreeMap<PhysicalFileKey, Vec<(i64, f32)>> = BTreeMap::new();
    for position in fused {
        let key = (
            position.partition().to_serialized_bytes(),
            position.bucket(),
            position.data_file_name().to_string(),
        );
        groups
            .entry(key)
            .or_default()
            .push((position.row_position(), position.score()));
    }

    let mut out = Vec::with_capacity(groups.len());
    for (key, mut hits) in groups {
        let source = available
            .get(&key)
            .ok_or_else(|| crate::Error::DataInvalid {
                message: format!(
                    "primary-key hybrid result references unknown data file {}",
                    key.2
                ),
                source: None,
            })?;
        // Fused positions are physically unique, so no duplicate position within a
        // file; sort ascending and coalesce into inclusive ranges with aligned
        // fused scores.
        hits.sort_by_key(|(pos, _)| *pos);
        let mut row_ranges: Vec<RowRange> = Vec::new();
        let mut scores: Vec<f32> = Vec::with_capacity(hits.len());
        let mut start = hits[0].0;
        let mut end = hits[0].0;
        scores.push(hits[0].1);
        for &(pos, score) in &hits[1..] {
            if pos == end + 1 {
                end = pos;
            } else {
                row_ranges.push(RowRange::new(start, end));
                start = pos;
                end = pos;
            }
            scores.push(score);
        }
        row_ranges.push(RowRange::new(start, end));

        out.push(PkVectorIndexedSplit {
            split: source.clone(),
            row_ranges,
            scores: Some(scores),
        });
    }
    Ok(out)
}

fn configure_vector_route_builder<'t>(
    mut builder: super::VectorSearchBuilder<'t>,
    route: &HybridSearchRoute,
    filter: Option<&Predicate>,
) -> super::VectorSearchBuilder<'t> {
    builder
        .with_vector_column(&route.field_name)
        .with_query_vector(route.vector.clone().expect("validated vector route"))
        .with_limit(route.limit)
        .with_options(route.options.clone());
    if let Some(filter) = filter {
        builder.with_filter(filter.clone());
    }
    builder
}

#[cfg(test)]
fn full_text_route_builder<'t>(
    table: &'t Table,
    route: &HybridSearchRoute,
    filter: Option<&Predicate>,
) -> super::FullTextSearchBuilder<'t> {
    configure_full_text_route_builder(table.new_full_text_search_builder(), route, filter)
}

fn configure_full_text_route_builder<'t>(
    mut builder: super::FullTextSearchBuilder<'t>,
    route: &HybridSearchRoute,
    filter: Option<&Predicate>,
) -> super::FullTextSearchBuilder<'t> {
    builder
        .with_query(
            &route.field_name,
            route
                .full_text_query
                .as_deref()
                .expect("validated full-text route"),
        )
        .with_limit(route.limit);
    if let Some(filter) = filter {
        builder.with_filter(filter.clone());
    }
    builder
}

struct WeightedRouteResult {
    result: ScoredRowIds,
    weight: f32,
}

fn rank_read_table(results: &[HybridSearchWeightedResult]) -> Option<&super::SnapshotRead> {
    let mut nonempty = results.iter().filter(|result| !result.result.is_empty());
    let Some(first) = nonempty.next() else {
        return results.iter().find_map(|r| {
            r.result
                .source_read()
                .filter(|table| r.result.is_split_result() || table.selection.is_some())
        });
    };
    let table = first.result.source_read()?;
    if !first.result.is_split_result() {
        table.selection.as_ref()?;
    }
    for result in nonempty {
        if !first.result.shares_read_context(&result.result) {
            return None;
        }
    }
    Some(table)
}

fn rank_results(
    ranker: HybridSearchRanker,
    route_results: &[WeightedRouteResult],
    limit: usize,
) -> ScoredRowIds {
    match ranker {
        HybridSearchRanker::Rrf => rrf(route_results, limit),
        HybridSearchRanker::WeightedScore => weighted_score(route_results, limit),
        HybridSearchRanker::Mrr => mrr(route_results, limit),
    }
}

fn rrf(route_results: &[WeightedRouteResult], limit: usize) -> ScoredRowIds {
    let mut scores = HashMap::new();
    for route_result in route_results {
        for (rank, (row_id, _score)) in ranked_row_ids(&route_result.result).iter().enumerate() {
            let contribution = route_result.weight / (RRF_K + rank as f32 + 1.0);
            add_score(&mut scores, *row_id, contribution);
        }
    }
    top_k(scores, limit)
}

fn mrr(route_results: &[WeightedRouteResult], limit: usize) -> ScoredRowIds {
    let mut scores = HashMap::new();
    for route_result in route_results {
        for (rank, (row_id, _score)) in ranked_row_ids(&route_result.result).iter().enumerate() {
            let contribution = route_result.weight / (rank as f32 + 1.0);
            add_score(&mut scores, *row_id, contribution);
        }
    }
    top_k(scores, limit)
}

fn weighted_score(route_results: &[WeightedRouteResult], limit: usize) -> ScoredRowIds {
    let mut scores = HashMap::new();
    for route_result in route_results {
        let ranked = ranked_row_ids(&route_result.result);
        if ranked.is_empty() {
            continue;
        }

        let (mut min, mut max) = (f32::INFINITY, f32::NEG_INFINITY);
        for (_row_id, score) in &ranked {
            min = min.min(*score);
            max = max.max(*score);
        }
        for (row_id, score) in ranked {
            let normalized = normalize_route_score(score, min, max);
            add_score(&mut scores, row_id, route_result.weight * normalized);
        }
    }
    top_k(scores, limit)
}

/// Min-max normalizes a route score. A route with no spread maps to one.
pub(super) fn normalize_route_score(score: f32, min: f32, max: f32) -> f32 {
    let range = max - min;
    if range.is_infinite() && min.is_finite() && max.is_finite() {
        return ((f64::from(score) - f64::from(min)) / (f64::from(max) - f64::from(min))) as f32;
    }
    if range > 0.0 {
        (score - min) / range
    } else {
        1.0
    }
}

fn ranked_row_ids(result: &ScoredRowIds) -> Vec<(u64, f32)> {
    let mut best_scores = HashMap::new();
    for (&row_id, &score) in result.row_ids.iter().zip(&result.scores) {
        best_scores
            .entry(row_id)
            .and_modify(|old: &mut f32| {
                if score.total_cmp(old).is_gt() {
                    *old = score;
                }
            })
            .or_insert(score);
    }

    let mut ranked: Vec<_> = best_scores.into_iter().collect();
    ranked.sort_by(|(left_id, left_score), (right_id, right_score)| {
        right_score
            .total_cmp(left_score)
            .then_with(|| left_id.cmp(right_id))
    });
    ranked
}

fn add_score(scores: &mut HashMap<u64, f32>, row_id: u64, score: f32) {
    scores
        .entry(row_id)
        .and_modify(|old_score| *old_score += score)
        .or_insert(score);
}

fn top_k(scores: HashMap<u64, f32>, limit: usize) -> ScoredRowIds {
    if scores.is_empty() || limit == 0 {
        return ScoredRowIds::empty();
    }

    let mut entries: Vec<_> = scores.into_iter().collect();
    entries.sort_by(|(left_id, left_score), (right_id, right_score)| {
        right_score
            .total_cmp(left_score)
            .then_with(|| left_id.cmp(right_id))
    });
    entries.truncate(limit);

    let (row_ids, scores): (Vec<_>, Vec<_>) = entries.into_iter().unzip();
    ScoredRowIds::new(row_ids, scores)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route_result(row_ids: Vec<u64>, scores: Vec<f32>, weight: f32) -> WeightedRouteResult {
        WeightedRouteResult {
            result: ScoredRowIds::new(row_ids, scores),
            weight,
        }
    }

    #[test]
    fn test_rrf_prefers_overlap() {
        let ranked = rank_results(
            HybridSearchRanker::Rrf,
            &[
                route_result(vec![1, 2], vec![0.9, 0.8], 1.0),
                route_result(vec![2, 3], vec![0.95, 0.1], 1.0),
            ],
            1,
        );

        assert_eq!(ranked.row_ids, vec![2]);
    }

    #[test]
    fn rank_based_fusion_preserves_vector_top_k_score_order() {
        let route = route_result(vec![1, 2, 3], vec![-0.0, 0.0, 0.0], 1.0);
        let expected = route.result.top_k(1).row_ids;
        assert_eq!(expected, vec![2]);

        for ranker in [HybridSearchRanker::Rrf, HybridSearchRanker::Mrr] {
            let ranked = rank_results(ranker, std::slice::from_ref(&route), 1);
            assert_eq!(ranked.row_ids, expected);
        }
    }

    #[test]
    fn test_weighted_score_min_max_normalizes_per_route() {
        let ranked = rank_results(
            HybridSearchRanker::WeightedScore,
            &[
                route_result(vec![1, 2, 3], vec![10.0, 5.0, 0.0], 2.0),
                route_result(vec![1, 2, 3], vec![100.0, 50.0, 0.0], 1.0),
            ],
            3,
        );

        let scores: HashMap<_, _> = ranked.row_ids.into_iter().zip(ranked.scores).collect();
        assert!((scores[&1] - 3.0).abs() < 1e-6);
        assert!((scores[&2] - 1.5).abs() < 1e-6);
        assert!((scores[&3] - 0.0).abs() < 1e-6);
    }

    #[test]
    fn test_weighted_score_handles_finite_scores_with_overflowing_range() {
        let ranked = rank_results(
            HybridSearchRanker::WeightedScore,
            &[
                route_result(vec![1, 2, 3], vec![-f32::MAX, 0.0, f32::MAX], 4.0),
                route_result(vec![1, 2, 3], vec![1.0, 0.0, 0.0], 1.0),
            ],
            2,
        );

        assert_eq!(ranked.row_ids, vec![3, 2]);
        assert_eq!(ranked.scores, vec![4.0, 2.0]);
    }

    #[test]
    fn test_mrr_uses_reciprocal_rank_without_constant() {
        let ranked = rank_results(
            HybridSearchRanker::Mrr,
            &[
                route_result(vec![1, 2], vec![0.9, 0.8], 1.0),
                route_result(vec![2, 3], vec![0.95, 0.1], 1.0),
            ],
            2,
        );

        assert_eq!(ranked.row_ids[0], 2);
        assert!(ranked.scores[0] > ranked.scores[1]);
    }

    // (b) Snapshot pinning: routes that pinned different snapshots must fail loud
    // (mirror Java `rankPhysical`'s mismatch guard); equal snapshots are accepted.
    #[test]
    fn check_single_snapshot_rejects_mismatch() {
        assert_eq!(check_single_snapshot(std::iter::empty()).unwrap(), None);
        assert_eq!(check_single_snapshot([7, 7, 7]).unwrap(), Some(7));
        let err = check_single_snapshot([7, 8]).unwrap_err();
        assert!(
            format!("{err:?}").contains("same snapshot"),
            "snapshot mismatch must fail loud, got: {err:?}"
        );
    }
}

#[cfg(test)]
mod pk_hybrid_tests {
    use super::*;
    use crate::catalog::Identifier;
    use crate::io::{FileIO, FileIOBuilder};
    use crate::spec::{
        DataFileMeta, DataType, FloatType, GlobalIndexMeta, IndexFileMeta, IntType, Schema,
        TableSchema, VarCharType, VectorType,
    };
    use crate::table::pk_full_text_bucket_state::PK_FULL_TEXT_INDEX_TYPE;
    use crate::table::pk_vector_position_read::{PKEY_VECTOR_POSITION_COLUMN, SEARCH_SCORE_COLUMN};
    use crate::table::schema_manager::SchemaManager;
    use crate::table::{CommitMessage, Table, TableCommit};
    use arrow_array::{
        builder::{FixedSizeListBuilder, Float32Builder},
        Array, ArrayRef, Float32Array, Int32Array, RecordBatch, StringArray,
    };
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use bytes::Bytes;
    use paimon_ftindex_core::io::PosWriter as FtPosWriter;
    use paimon_ftindex_core::{FullTextIndexConfig, FullTextIndexWriter};
    use paimon_vindex_core::index::{VectorIndexConfig, VectorIndexTrainer, VectorIndexWriter};
    use paimon_vindex_core::io::PosWriter as VindexPosWriter;
    use std::collections::HashMap as StdHashMap;
    use std::sync::Arc;

    const DIM: usize = 4;
    const VECTOR_COLUMN: &str = "embedding";
    const TEXT_COLUMN: &str = "body";
    const VECTOR_INDEX_TYPE: &str = "ivf-flat";

    /// Table options routing BOTH a vector column and a text column to the
    /// primary-key physical read paths (data-evolution left off).
    fn table_options() -> Vec<(String, String)> {
        vec![
            ("bucket".to_string(), "1".to_string()),
            ("deletion-vectors.enabled".to_string(), "true".to_string()),
            (
                "pk-vector.index.columns".to_string(),
                VECTOR_COLUMN.to_string(),
            ),
            (
                format!("fields.{VECTOR_COLUMN}.pk-vector.index.type"),
                VECTOR_INDEX_TYPE.to_string(),
            ),
            (
                format!("fields.{VECTOR_COLUMN}.pk-vector.distance.metric"),
                "l2".to_string(),
            ),
            (
                "pk-full-text.index.columns".to_string(),
                TEXT_COLUMN.to_string(),
            ),
        ]
    }

    fn pk_schema(extra: &[(&str, &str)]) -> TableSchema {
        let mut builder = Schema::builder()
            .option("write-only", "true")
            .column("id", DataType::Int(IntType::new()))
            .column(
                VECTOR_COLUMN,
                DataType::Vector(
                    VectorType::try_new(true, DIM as u32, DataType::Float(FloatType::new()))
                        .unwrap(),
                ),
            )
            .column(TEXT_COLUMN, DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"]);
        for (k, v) in table_options() {
            builder = builder.option(k, v);
        }
        for (k, v) in extra {
            builder = builder.option(*k, *v);
        }
        TableSchema::new(0, &builder.build().unwrap())
    }

    fn data_batch(ids: &[i32], vectors: &[[f32; DIM]], texts: &[&str]) -> RecordBatch {
        let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
        let mut vector_builder = FixedSizeListBuilder::new(Float32Builder::new(), DIM as i32)
            .with_field(element_field.clone());
        for vector in vectors {
            for &value in vector {
                vector_builder.values().append_value(value);
            }
            vector_builder.append(true);
        }
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new(
                VECTOR_COLUMN,
                ArrowDataType::FixedSizeList(element_field, DIM as i32),
                true,
            ),
            ArrowField::new(TEXT_COLUMN, ArrowDataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef,
                Arc::new(vector_builder.finish()) as ArrayRef,
                Arc::new(StringArray::from(texts.to_vec())) as ArrayRef,
            ],
        )
        .unwrap()
    }

    fn java_write_utf(s: &str) -> Vec<u8> {
        let mut body = Vec::new();
        for c in s.encode_utf16() {
            if (0x0001..=0x007F).contains(&c) {
                body.push(c as u8);
            } else if c > 0x07FF {
                body.push(0xE0 | (c >> 12) as u8);
                body.push(0x80 | ((c >> 6) & 0x3F) as u8);
                body.push(0x80 | (c & 0x3F) as u8);
            } else {
                body.push(0xC0 | (c >> 6) as u8);
                body.push(0x80 | (c & 0x3F) as u8);
            }
        }
        let mut out = (body.len() as u16).to_be_bytes().to_vec();
        out.extend_from_slice(&body);
        out
    }

    fn source_meta_bytes(data_level: i32, files: &[(&str, i64)]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&1i32.to_be_bytes());
        out.extend_from_slice(&data_level.to_be_bytes());
        out.extend_from_slice(&(files.len() as i32).to_be_bytes());
        for (name, rows) in files {
            out.extend_from_slice(&java_write_utf(name));
            out.extend_from_slice(&rows.to_be_bytes());
        }
        out
    }

    async fn write_bytes(file_io: &FileIO, path: &str, bytes: Vec<u8>) {
        file_io
            .new_output(path)
            .unwrap()
            .write(Bytes::from(bytes))
            .await
            .unwrap();
    }

    /// Build a real vindex IVF-flat ANN segment over `vectors` (label == physical
    /// position); `nlist = 1` keeps the search exact.
    async fn write_ann_segment(
        file_io: &FileIO,
        location: &str,
        file_name: &str,
        vectors: &[[f32; DIM]],
        metric: &str,
    ) -> u64 {
        let n = vectors.len();
        let flat: Vec<f32> = vectors.iter().flat_map(|v| v.iter().copied()).collect();
        let ids: Vec<i64> = (0..n as i64).collect();
        let native_options = StdHashMap::from([
            ("index.type".to_string(), "ivf_flat".to_string()),
            ("dimension".to_string(), DIM.to_string()),
            ("nlist".to_string(), "1".to_string()),
            ("metric".to_string(), metric.to_string()),
        ]);
        let config = VectorIndexConfig::from_options(&native_options).unwrap();
        let training = VectorIndexTrainer::train(config, &flat, n).unwrap();
        let mut writer = VectorIndexWriter::new(training);
        writer.add_vectors(&ids, &flat, n).unwrap();
        let mut bytes = Vec::new();
        {
            let mut output = VindexPosWriter::new(&mut bytes);
            writer.write(&mut output).unwrap();
        }
        let file_size = bytes.len() as u64;
        write_bytes(file_io, &format!("{location}/index/{file_name}"), bytes).await;
        file_size
    }

    /// Build a full-text archive (row id == physical position) via the native core.
    fn build_archive(docs: &[(i64, &str)]) -> Vec<u8> {
        let mut writer = FullTextIndexWriter::new(FullTextIndexConfig::new()).unwrap();
        for (row_id, text) in docs {
            writer.add_document(*row_id, (*text).to_string()).unwrap();
        }
        let mut out = FtPosWriter::new(Vec::<u8>::new());
        writer.write(&mut out).unwrap();
        out.into_inner()
    }

    async fn open_table(file_io: &FileIO, location: &str) -> Table {
        let schema = SchemaManager::new(file_io.clone(), location.to_string())
            .latest()
            .await
            .expect("failed to list schemas")
            .expect("table has no schema");
        Table::new(
            file_io.clone(),
            Identifier::new("default", "pk_hybrid"),
            location.to_string(),
            (*schema).clone(),
            None,
        )
    }

    /// Build a complete self-contained primary-key hybrid table on an in-memory
    /// FileIO: persist the schema, write a real data file, build+commit a real
    /// vindex ANN segment AND a full-text archive over the SAME compacted data
    /// file. Returns the opened table.
    async fn build_hybrid_table(
        location: &str,
        ids: &[i32],
        vectors: &[[f32; DIM]],
        texts: &[&str],
        extra_options: &[(&str, &str)],
    ) -> Table {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        for dir in ["schema", "snapshot", "manifest", "index"] {
            file_io.mkdirs(&format!("{location}/{dir}")).await.unwrap();
        }
        let schema = pk_schema(extra_options);
        write_bytes(
            &file_io,
            &format!("{location}/schema/schema-{}", schema.id()),
            serde_json::to_vec(&schema).unwrap(),
        )
        .await;

        let table = open_table(&file_io, location).await;

        // Write a real data file via the public write path.
        let write_builder = table.new_write_builder();
        let mut writer = write_builder.new_write().unwrap();
        writer
            .write_arrow_batch(&data_batch(ids, vectors, texts))
            .await
            .unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1, "single bucket -> one write message");
        let written = &messages[0];
        assert_eq!(written.new_files.len(), 1, "single data file expected");
        let base_meta = written.new_files[0].clone();
        let bucket = written.bucket;
        let partition = written.partition.clone();
        let data_file_name = base_meta.file_name.clone();
        let row_count = base_meta.row_count;

        // Only a compacted, non-level-0 file backs the primary-key indices.
        let indexed_meta = DataFileMeta {
            level: 1,
            file_source: Some(1),
            first_row_id: Some(0),
            ..base_meta
        };

        let vector_field_id = schema
            .fields()
            .iter()
            .find(|f| f.name() == VECTOR_COLUMN)
            .unwrap()
            .id();
        let text_field_id = schema
            .fields()
            .iter()
            .find(|f| f.name() == TEXT_COLUMN)
            .unwrap()
            .id();

        // Vector ANN segment.
        let vector_index_name = "vector-ivf-flat-pk-hybrid.index".to_string();
        let metric =
            &schema.options()[&format!("fields.{VECTOR_COLUMN}.pk-vector.distance.metric")];
        let vector_index_size =
            write_ann_segment(&file_io, location, &vector_index_name, vectors, metric).await;
        let vector_index = IndexFileMeta {
            index_type: VECTOR_INDEX_TYPE.to_string(),
            file_name: vector_index_name,
            file_size: i64::try_from(vector_index_size).unwrap(),
            row_count,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 0,
                row_range_end: row_count - 1,
                index_field_id: vector_field_id,
                extra_field_ids: None,
                source_meta: Some(source_meta_bytes(
                    indexed_meta.level,
                    &[(&data_file_name, row_count)],
                )),
                index_meta: None,
            }),
        };

        // Full-text archive (row id == physical position).
        let ft_index_name = "full-text-pk-hybrid.index".to_string();
        let docs: Vec<(i64, &str)> = texts
            .iter()
            .enumerate()
            .map(|(pos, text)| (pos as i64, *text))
            .collect();
        let archive = build_archive(&docs);
        write_bytes(
            &file_io,
            &format!("{location}/index/{ft_index_name}"),
            archive,
        )
        .await;
        let ft_index = IndexFileMeta {
            index_type: PK_FULL_TEXT_INDEX_TYPE.to_string(),
            file_name: ft_index_name,
            file_size: 1,
            row_count,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 0,
                row_range_end: row_count - 1,
                index_field_id: text_field_id,
                extra_field_ids: None,
                source_meta: Some(source_meta_bytes(1, &[(&data_file_name, row_count)])),
                index_meta: None,
            }),
        };

        let mut message = CommitMessage::new(partition, bucket, vec![indexed_meta]);
        message.new_index_files = vec![vector_index, ft_index];
        TableCommit::new(table.clone(), "pk-hybrid".to_string())
            .commit(vec![message])
            .await
            .unwrap();

        table
    }

    fn column_i32(batches: &[RecordBatch], name: &str) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|b| {
                let idx = b.schema().index_of(name).unwrap();
                b.column(idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    fn column_f32(batches: &[RecordBatch], name: &str) -> Vec<f32> {
        batches
            .iter()
            .flat_map(|b| {
                let idx = b.schema().index_of(name).unwrap();
                b.column(idx)
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    // (a) End-to-end PK hybrid: fuse a vector route and a full-text route, best
    // fused first, with the score column and without the internal position column.
    // Data is chosen so the fused order differs from BOTH route-only orders,
    // proving the ranker actually combines the two routes.
    #[tokio::test]
    async fn end_to_end_pk_hybrid_fuses_vector_and_full_text() {
        // Vector nearest -> pos0,1,2,3 (query [10,0,0,0]).
        let vectors = vec![
            [10.0, 0.0, 0.0, 0.0], // pos0 dist 0
            [9.0, 0.0, 0.0, 0.0],  // pos1 dist 1
            [8.0, 0.0, 0.0, 0.0],  // pos2 dist 4
            [7.0, 0.0, 0.0, 0.0],  // pos3 dist 9
        ];
        // Full-text "alpha" -> pos2 (tf 3) then pos0 (tf 1).
        let texts = vec!["alpha", "beta", "alpha alpha alpha", "gamma"];
        let ids = [100, 101, 102, 103];
        let table = build_hybrid_table("memory:/pk_hybrid_e2e", &ids, &vectors, &texts, &[]).await;

        let mut builder = table.new_hybrid_search_builder();
        builder
            .add_vector_route(
                VECTOR_COLUMN,
                vec![10.0, 0.0, 0.0, 0.0],
                4,
                1.0,
                HashMap::new(),
            )
            .unwrap()
            .add_full_text_route(
                TEXT_COLUMN,
                r#"{"match":{"query":"alpha"}}"#,
                4,
                1.0,
                HashMap::new(),
            )
            .unwrap();
        builder.with_limit(3).with_rrf_ranker();

        let batches = builder
            .execute_read()
            .await
            .expect("pk hybrid execute_read failed")
            .try_collect::<Vec<_>>()
            .await
            .expect("collecting hybrid read batches failed");

        // RRF: pos0 = 1/61 + 1/62 (vec r1, ft r2); pos2 = 1/63 + 1/61 (vec r3, ft r1);
        // pos1 = 1/62 (vec r2). Fused best-first: 100, 102, 101. This differs from
        // the vector-only order (100,101,102) and the full-text-only order (102,100),
        // so it can only come from fusing BOTH routes.
        let ids_out = column_i32(&batches, "id");
        assert_eq!(ids_out, vec![100, 102, 101], "fused best-first order");

        // The unified score column is present, descending (best first); the internal
        // position column is stripped.
        let scores = column_f32(&batches, SEARCH_SCORE_COLUMN);
        assert_eq!(scores.len(), 3);
        assert!(
            scores[0] >= scores[1] && scores[1] >= scores[2],
            "scores must be best-first: {scores:?}"
        );
        for batch in &batches {
            assert!(
                batch
                    .schema()
                    .index_of(PKEY_VECTOR_POSITION_COLUMN)
                    .is_err(),
                "internal position column must be stripped"
            );
            assert!(
                batch.schema().index_of(SEARCH_SCORE_COLUMN).is_ok(),
                "score column must be present"
            );
        }
        builder.with_snapshot(None);
        let empty: Vec<RecordBatch> = builder
            .execute_read()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(
            empty.is_empty(),
            "a pinned empty view must not observe the existing rows"
        );
    }

    #[tokio::test]
    async fn pk_hybrid_preserves_cosine_distance_order_after_reranking() {
        let query = [3.0, 4.0, 0.0, 0.0];
        let table = build_hybrid_table(
            "memory:/pk_hybrid_cosine_order",
            &[0, 1, 2],
            &[[3.0015, 4.0, 0.0, 0.0], query, [4.0, -3.0, 0.0, 0.0]],
            &["nearby", "exact", "orthogonal"],
            &[("fields.embedding.pk-vector.distance.metric", "cosine")],
        )
        .await;

        for (ranker, include_text) in [
            (HybridSearchRanker::Rrf, false),
            (HybridSearchRanker::Mrr, false),
            (HybridSearchRanker::WeightedScore, false),
            (HybridSearchRanker::WeightedScore, true),
        ] {
            for route_limit in [1, 2, 3] {
                let mut builder = table.new_hybrid_search_builder();
                builder
                    .add_vector_route(
                        VECTOR_COLUMN,
                        query.to_vec(),
                        route_limit,
                        1.0,
                        HashMap::from([(
                            "fields.embedding.ivf.refine-factor".to_string(),
                            "2".to_string(),
                        )]),
                    )
                    .unwrap();
                if include_text {
                    builder
                        .add_full_text_route(
                            TEXT_COLUMN,
                            r#"{"match":{"query":"orthogonal"}}"#,
                            1,
                            0.5,
                            HashMap::new(),
                        )
                        .unwrap();
                }
                builder.with_limit(1).with_ranker(ranker.as_str()).unwrap();
                let batches = builder
                    .execute_read()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                assert_eq!(
                    column_i32(&batches, "id"),
                    vec![1],
                    "{ranker:?}, limit={route_limit}, full text={include_text}"
                );
                let expected_score = if ranker == HybridSearchRanker::Rrf {
                    (1.0 / (f64::from(pk_search_ranker::DEFAULT_RRF_K) + 1.0)) as f32
                } else {
                    1.0
                };
                assert_eq!(
                    column_f32(&batches, SEARCH_SCORE_COLUMN),
                    vec![expected_score]
                );
            }
        }
    }

    #[tokio::test]
    async fn pk_hybrid_weighted_cosine_breaks_equal_totals_by_position_in_either_route_order() {
        let a = [1.0, 0.0, 0.0, 0.0];
        let b = [0.0, 1.0, 0.0, 0.0];
        let middle = [1.0, 1.0, 0.0, 0.0];
        let table = build_hybrid_table(
            "memory:/pk_hybrid_weighted_cosine_route_order",
            &[0, 1, 2],
            &[a, b, [-1.0, -1.0, 15.0, 0.0]],
            &["alpha", "beta", "gamma"],
            &[("fields.embedding.pk-vector.distance.metric", "cosine")],
        )
        .await;

        let mut scores = Vec::new();
        for queries in [[a, middle, b], [b, middle, a]] {
            let mut builder = table.new_hybrid_search_builder();
            for query in queries {
                builder
                    .add_vector_route(
                        VECTOR_COLUMN,
                        query.to_vec(),
                        3,
                        1.0,
                        HashMap::from([("fields.embedding.ivf.refine-factor".into(), "2".into())]),
                    )
                    .unwrap();
            }
            builder.with_limit(1).with_weighted_score_ranker();
            let batches = builder
                .execute_read()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(column_i32(&batches, "id"), [0], "queries={queries:?}");
            scores.push(column_f32(&batches, SEARCH_SCORE_COLUMN));
        }
        assert_eq!(scores[0], scores[1]);
    }

    #[tokio::test]
    async fn pk_hybrid_weighted_cosine_preserves_tiny_distance_with_a_full_text_route() {
        let query = [1.0, 0.0, 0.0, 0.0];
        let table = build_hybrid_table(
            "memory:/pk_hybrid_weighted_cosine_tiny_distance",
            &[0, 1, 2],
            &[
                [1.0, 2.0_f32.powi(-30), 0.0, 0.0],
                query,
                [0.0, 1.0, 0.0, 0.0],
            ],
            &["nearby", "exact", "orthogonal"],
            &[("fields.embedding.pk-vector.distance.metric", "cosine")],
        )
        .await;
        let mut builder = table.new_hybrid_search_builder();
        builder
            .add_vector_route(
                VECTOR_COLUMN,
                query.to_vec(),
                3,
                1.0,
                HashMap::from([("fields.embedding.ivf.refine-factor".into(), "2".into())]),
            )
            .unwrap()
            .with_limit(1)
            .with_weighted_score_ranker();

        for include_text in [false, true] {
            if include_text {
                builder
                    .add_full_text_route(
                        TEXT_COLUMN,
                        r#"{"match":{"query":"orthogonal"}}"#,
                        1,
                        0.5,
                        HashMap::new(),
                    )
                    .unwrap();
            }
            let batches = builder
                .execute_read()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(column_i32(&batches, "id"), [1], "full text={include_text}");
            assert_eq!(column_f32(&batches, SEARCH_SCORE_COLUMN), [1.0]);
        }
    }

    #[tokio::test]
    async fn pk_hybrid_weighted_score_uses_vector_scores_and_reads_in_fused_order() {
        let table = build_hybrid_table(
            "memory:/pk_hybrid_weighted_vector",
            &[100, 101, 102],
            &[
                [8.0, 0.0, 0.0, 0.0],
                [10.0, 0.0, 0.0, 0.0],
                [9.0, 0.0, 0.0, 0.0],
            ],
            &["alpha", "beta", "gamma"],
            &[],
        )
        .await;
        let mut builder = table.new_hybrid_search_builder();
        builder
            .add_vector_route(
                VECTOR_COLUMN,
                vec![10.0, 0.0, 0.0, 0.0],
                3,
                2.0,
                HashMap::new(),
            )
            .unwrap()
            .with_limit(3)
            .with_weighted_score_ranker();

        let batches: Vec<RecordBatch> = builder
            .execute_read()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(column_i32(&batches, "id"), vec![101, 102, 100]);
        // L2 distances [0, 1, 4] become scores [1, .5, .2]. Min-max normalization
        // with weight 2 yields [2, .75, 0]. Raw distances or a second distance-to-
        // score conversion would change both the order and these scores.
        let scores = column_f32(&batches, SEARCH_SCORE_COLUMN);
        assert_eq!(scores.len(), 3);
        for (score, expected) in scores.into_iter().zip([2.0, 0.75, 0.0]) {
            assert!(
                (score - expected).abs() < 1e-6,
                "expected {expected}, got {score}"
            );
        }
    }

    // (c) A mixed PK/global route set must fail loud on execute_read.
    #[tokio::test]
    async fn mixed_pk_and_global_routes_fail_loud() {
        let table = build_hybrid_table(
            "memory:/pk_hybrid_mixed",
            &[100, 101],
            &[[10.0, 0.0, 0.0, 0.0], [9.0, 0.0, 0.0, 0.0]],
            &["alpha", "beta"],
            &[],
        )
        .await;

        // The vector route is a PK route; the full-text route targets a column NOT
        // configured for PK full-text -> global address space -> mixed -> fail loud.
        let mut builder = table.new_hybrid_search_builder();
        builder
            .add_vector_route(
                VECTOR_COLUMN,
                vec![10.0, 0.0, 0.0, 0.0],
                2,
                1.0,
                HashMap::new(),
            )
            .unwrap()
            .add_full_text_route(
                "not_indexed",
                r#"{"match":{"query":"alpha"}}"#,
                2,
                1.0,
                HashMap::new(),
            )
            .unwrap();
        builder.with_limit(2);

        let err = match builder.execute_read().await {
            Ok(_) => panic!("mixed PK/global routes must fail loud"),
            Err(e) => e,
        };
        assert!(
            format!("{err:?}").contains("address spaces"),
            "mixed PK/global must fail loud, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn pk_hybrid_phases_match_execution_and_reject_mixed_results() {
        let table = build_hybrid_table(
            "memory:/pk_hybrid_guard",
            &[100, 101],
            &[[10.0, 0.0, 0.0, 0.0], [9.0, 0.0, 0.0, 0.0]],
            &["alpha", "beta"],
            &[],
        )
        .await;

        let mut builder = table.new_hybrid_search_builder();
        builder
            .add_vector_route(
                VECTOR_COLUMN,
                vec![10.0, 0.0, 0.0, 0.0],
                2,
                1.0,
                HashMap::new(),
            )
            .unwrap()
            .add_full_text_route(
                TEXT_COLUMN,
                r#"{"match":{"query":"alpha"}}"#,
                2,
                1.0,
                HashMap::new(),
            )
            .unwrap();
        builder.with_limit(2);

        let direct = builder.execute().await.unwrap();
        assert!(direct.row_ids().is_err());
        assert_eq!(direct.snapshot_id(), Some(1));
        let splits = direct.splits().unwrap();
        assert!(!splits.is_empty());
        assert!(splits.iter().all(|split| split.snapshot_id() == 1));
        let hits = direct.positions().unwrap();
        assert_eq!(hits.len(), 2);
        let batches: Vec<RecordBatch> = direct
            .new_read_builder()
            .with_projection(&["id"])
            .read()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches[0].num_columns(), 2);
        assert_eq!(column_i32(&batches, "id"), [100, 101]);
        assert_eq!(
            column_f32(&batches, SEARCH_SCORE_COLUMN),
            [hits[0].score, hits[1].score]
        );

        let mut results = Vec::new();
        for route in builder.route_builders().await.unwrap() {
            let result = route.execute().await.unwrap();
            results.push(builder.to_route_result(&route, result).unwrap());
        }
        let fused = builder.rank(&results).unwrap();
        assert!(fused.table().is_some());
        assert_eq!(direct.positions().unwrap(), fused.positions().unwrap());
        let other = build_hybrid_table(
            "memory:/pk_other_guard",
            &[100],
            &[[10.0, 0.0, 0.0, 0.0]],
            &["alpha"],
            &[],
        )
        .await;
        let other_hit = other
            .new_vector_search_builder()
            .with_vector_column(VECTOR_COLUMN)
            .with_query_vector(vec![10.0, 0.0, 0.0, 0.0])
            .with_limit(1)
            .execute()
            .await
            .unwrap();
        let mut mixed = results.clone();
        mixed[1].weighted.result =
            serde_json::from_slice(&serde_json::to_vec(&other_hit).unwrap()).unwrap();
        assert_eq!(
            mixed[0].result().snapshot_id(),
            mixed[1].result().snapshot_id()
        );
        assert!(builder
            .rank(&mixed)
            .unwrap_err()
            .to_string()
            .contains("same table and branch"));
        assert!(other
            .new_read_builder()
            .new_scan()
            .with_global_index_result(fused.clone())
            .is_err());

        let mut empty = results.clone();
        let no_hits = table
            .new_full_text_search_builder()
            .with_query(TEXT_COLUMN, r#"{"match":{"query":"missing"}}"#)
            .with_limit(2)
            .execute()
            .await
            .unwrap();
        assert!(no_hits.is_empty());
        empty[0].weighted.result =
            serde_json::from_slice(&serde_json::to_vec(&no_hits).unwrap()).unwrap();
        assert!(builder.rank(&empty).unwrap().table().is_some());

        let mut transported = results.clone();
        let encoded = serde_json::to_vec(transported[1].result()).unwrap();
        transported[1].weighted.result = serde_json::from_slice(&encoded).unwrap();
        let detached = builder.rank(&transported).unwrap();
        assert!(detached.table().is_none());
        assert_eq!(detached.positions().unwrap(), fused.positions().unwrap());
        for (actual, expected) in detached
            .positions()
            .unwrap()
            .iter()
            .zip(direct.positions().unwrap())
        {
            assert_eq!(actual.score, expected.score);
        }
        assert_eq!(
            direct.serialize_primary_key_splits().unwrap(),
            fused.serialize_primary_key_splits().unwrap()
        );
        let global = GlobalIndexResult::from_scored_row_ids(ScoredRowIds::empty());
        results.push(HybridSearchRouteResult::new(builder.routes[0].clone(), global).unwrap());
        assert!(builder
            .rank(&results)
            .unwrap_err()
            .to_string()
            .contains("address spaces"));

        let empty = builder.with_snapshot(None).execute().await.unwrap();
        assert!(empty.positions().unwrap().is_empty());
        assert!(empty.row_ids().is_err());
        assert!(empty.snapshot_id().is_none());
    }

    /// A primary-key hybrid table whose user schema carries an extra column named
    /// `reserved`, used to prove the materialized read rejects a reserved metadata
    /// name arriving via the default (all-columns) projection.
    ///
    /// Deserialized from JSON rather than built through `Schema::builder`, because
    /// `Schema::new` rejects reserved system field names at create time. The read
    /// guard exists for exactly this case: metadata written by another engine.
    fn pk_hybrid_table_with_reserved_column(reserved: &str) -> Table {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let options: HashMap<String, String> = table_options().into_iter().collect();
        let schema: TableSchema = serde_json::from_value(serde_json::json!({
            "version": TableSchema::CURRENT_VERSION,
            "id": 0,
            "fields": [
                {"id": 0, "name": "id", "type": "INT NOT NULL"},
                {
                    "id": 1,
                    "name": VECTOR_COLUMN,
                    "type": {"type": "VECTOR", "element": "FLOAT", "length": DIM},
                },
                {"id": 2, "name": TEXT_COLUMN, "type": "STRING"},
                {"id": 3, "name": reserved, "type": "STRING"},
            ],
            "highestFieldId": 3,
            "partitionKeys": [],
            "primaryKeys": ["id"],
            "options": options,
            "timeMillis": 0,
        }))
        .expect("reserved-column schema should deserialize");
        Table::new(
            file_io,
            Identifier::new("default", "pk_hybrid_reserved"),
            "memory:/pk_hybrid_reserved".to_string(),
            schema,
            None,
        )
    }

    // A user column colliding with an injected metadata column
    // (`_PKEY_VECTOR_POSITION`, `__paimon_search_score`, or `_ROW_ID`) must make the
    // primary-key hybrid materialized read fail loud up front — before any route
    // runs and regardless of results — mirroring the primary-key vector read guard.
    #[tokio::test]
    async fn pk_hybrid_read_rejects_reserved_user_column() {
        for reserved in ["_PKEY_VECTOR_POSITION", "__paimon_search_score", "_ROW_ID"] {
            let table = pk_hybrid_table_with_reserved_column(reserved);
            let mut builder = table.new_hybrid_search_builder();
            builder
                .add_vector_route(
                    VECTOR_COLUMN,
                    vec![1.0, 0.0, 0.0, 0.0],
                    2,
                    1.0,
                    HashMap::new(),
                )
                .unwrap();
            builder.with_limit(2);
            let err = builder
                .execute_read()
                .await
                .err()
                .expect("reserved user column must fail loud");
            assert!(
                matches!(&err, crate::Error::DataInvalid { message, .. }
                    if message.contains("reserved column")),
                "unexpected error for {reserved}: {err:?}"
            );
        }
    }

    // (e) DE regression: a hybrid over non-PK routes (no PK configs) still takes the
    // global-row-id execute path unchanged. An empty table yields an empty
    // result without hitting the PK guard.
    #[tokio::test]
    async fn global_hybrid_execute_retains_global_result() {
        // A table without any PK index configuration: both routes resolve to the
        // append/data-evolution global path.
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column(VECTOR_COLUMN, {
                    DataType::Vector(
                        VectorType::try_new(true, DIM as u32, DataType::Float(FloatType::new()))
                            .unwrap(),
                    )
                })
                .column(TEXT_COLUMN, DataType::VarChar(VarCharType::string_type()))
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "global_hybrid"),
            "memory:/global_hybrid".to_string(),
            schema,
            None,
        );

        let mut builder = table.new_hybrid_search_builder();
        builder
            .add_vector_route(
                VECTOR_COLUMN,
                vec![1.0, 0.0, 0.0, 0.0],
                2,
                1.0,
                HashMap::new(),
            )
            .unwrap()
            .add_full_text_route(
                TEXT_COLUMN,
                r#"{"match":{"query":"alpha"}}"#,
                2,
                1.0,
                HashMap::new(),
            )
            .unwrap();
        builder.with_limit(2);

        // No snapshot -> both routes empty -> fused empty; the DE path must NOT hit
        // the PK fail-loud guard.
        let result = builder.execute().await.expect("DE hybrid path failed");
        assert!(
            result.is_empty(),
            "empty table yields empty DE hybrid result"
        );
    }

    // (f) FAST-only guard: a primary-key hybrid with a full-text route under a
    // non-FAST global-index search mode (FULL) must fail loud, mirroring
    // `full_text_search_builder::execute_read` and Java `PrimaryKeyFullTextRead`.
    #[tokio::test]
    async fn pk_hybrid_full_text_route_rejects_non_fast_mode() {
        let table = build_hybrid_table(
            "memory:/pk_hybrid_full_mode",
            &[100, 101, 102, 103],
            &[
                [10.0, 0.0, 0.0, 0.0],
                [9.0, 0.0, 0.0, 0.0],
                [8.0, 0.0, 0.0, 0.0],
                [7.0, 0.0, 0.0, 0.0],
            ],
            &["alpha", "beta", "alpha alpha alpha", "gamma"],
            &[("full-text-index.search-mode", "full")],
        )
        .await;

        let mut builder = table.new_hybrid_search_builder();
        builder
            .add_vector_route(
                VECTOR_COLUMN,
                vec![10.0, 0.0, 0.0, 0.0],
                4,
                1.0,
                HashMap::new(),
            )
            .unwrap()
            .add_full_text_route(
                TEXT_COLUMN,
                r#"{"match":{"query":"alpha"}}"#,
                4,
                1.0,
                HashMap::new(),
            )
            .unwrap();
        builder.with_limit(3);

        let err = match builder.execute_read().await {
            Ok(_) => panic!("non-FAST global-index search mode must fail loud"),
            Err(e) => e,
        };
        assert!(
            format!("{err:?}").contains("FAST"),
            "PK hybrid full-text route under FULL mode must fail loud, got: {err:?}"
        );
        builder.with_snapshot(None);
        let err = builder
            .execute_read()
            .await
            .err()
            .expect("empty views must still validate the mode");
        assert!(err.to_string().contains("FAST"));
    }

    // (g) Snapshot pinning: the read-latest path resolves ONE snapshot up front and
    // passes it to every route (mirror Java `routeBuilders()`). The pinned table
    // carries `scan.snapshot-id` set to the resolved latest snapshot, so both
    // routes plan against the same version instead of each re-resolving latest.
    #[tokio::test]
    async fn pk_hybrid_read_latest_pins_one_snapshot_for_all_routes() {
        let table = build_hybrid_table(
            "memory:/pk_hybrid_pin",
            &[100, 101],
            &[[10.0, 0.0, 0.0, 0.0], [9.0, 0.0, 0.0, 0.0]],
            &["alpha", "beta"],
            &[],
        )
        .await;

        let mut builder = table.new_hybrid_search_builder();
        builder
            .add_vector_route(
                VECTOR_COLUMN,
                vec![10.0, 0.0, 0.0, 0.0],
                2,
                1.0,
                HashMap::new(),
            )
            .unwrap();
        builder.with_limit(2);

        let pinned = builder
            .route_read()
            .await
            .expect("pinning must succeed")
            .expect("read-latest path must pin a snapshot");
        assert_eq!(pinned.snapshot().unwrap().id(), 1);
        assert!(!pinned
            .schema()
            .options()
            .contains_key(SCAN_SNAPSHOT_ID_OPTION));
        let route = builder.route_builders().await.unwrap()[0]
            .execute()
            .await
            .unwrap();
        assert_eq!(route.snapshot_id(), Some(1));
        assert_eq!(route.positions().unwrap().len(), 2);
        assert_eq!(route.splits().unwrap().len(), 1);
        assert_eq!(route.splits().unwrap()[0].snapshot_id(), 1);
    }
}
