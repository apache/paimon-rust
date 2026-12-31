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

//! Configures vector queries and dispatches to global-index or primary-key readers.

use crate::spec::{CoreOptions, Predicate};
use crate::table::vector_read::{BatchVectorRead, VectorRead};
use crate::table::vector_scan::{PlanContext, VectorScan};
use crate::table::vector_search_common::{add_filter, validate_partition_filter};
use crate::table::{RowRange, Table};
use crate::vector_search::{GlobalIndexResult, VectorDistanceRange, VectorSearchTarget};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Configures a vector query. Clones share the same live configuration.
///
/// Each scan, reader, or execution captures its settings before performing I/O;
/// later edits affect future requests without changing work already created.
#[derive(Clone)]
pub struct VectorSearchBuilder<'a> {
    table: Cow<'a, Table>,
    snapshot: Option<super::ReadSnapshot>,
    config: Arc<RwLock<VectorSearchConfig>>,
}

#[derive(Clone, Default)]
#[cfg_attr(feature = "internal-api", derive(serde::Serialize, serde::Deserialize))]
struct VectorSearchConfig {
    vector_column: Option<String>,
    query_vectors: Option<Vec<Vec<f32>>>,
    max_sim: bool,
    limit: Option<usize>,
    distance_range: Option<VectorDistanceRange>,
    options: HashMap<String, String>,
    filter: Option<Predicate>,
    include_row_ids: Option<Arc<roaring::RoaringTreemap>>,
    expected_distance_metric: Option<String>,
    row_range: Option<RowRange>,
}

/// A frozen search request. Workers bind it to their own table and read session.
#[cfg(feature = "internal-api")]
#[derive(serde::Serialize, serde::Deserialize)]
pub struct VectorSearchState {
    snapshot: Option<super::ReadSnapshot>,
    config: VectorSearchConfig,
}

#[cfg(feature = "internal-api")]
impl VectorSearchState {
    pub fn capture(builder: &VectorSearchBuilder<'_>, scan: bool) -> Self {
        let mut config = builder.config.read().unwrap().clone();
        // A scan selects sources independently of the query vectors.
        if scan {
            config.query_vectors = None;
        }
        Self {
            snapshot: builder.snapshot.clone(),
            config,
        }
    }

    pub fn snapshot(&self) -> Option<&super::ReadSnapshot> {
        self.snapshot.as_ref()
    }

    pub fn bind<'a>(&self, table: &'a Table) -> VectorSearchBuilder<'a> {
        VectorSearchBuilder {
            table: Cow::Borrowed(table),
            snapshot: self.snapshot.clone(),
            config: Arc::new(RwLock::new(self.config.clone())),
        }
    }
}

impl<'a> VectorSearchBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self {
            table: Cow::Borrowed(table),
            snapshot: None,
            config: Arc::new(RwLock::new(VectorSearchConfig::default())),
        }
    }

    pub(crate) fn from_owned(table: Arc<Table>) -> VectorSearchBuilder<'static> {
        VectorSearchBuilder {
            table: Cow::Owned(table.as_ref().clone()),
            snapshot: None,
            config: Arc::new(RwLock::new(VectorSearchConfig::default())),
        }
    }

    /// Retain this builder's table and shared configuration without a borrow.
    pub fn into_owned(self) -> VectorSearchBuilder<'static> {
        VectorSearchBuilder {
            table: Cow::Owned(self.table.into_owned()),
            snapshot: self.snapshot,
            config: self.config,
        }
    }

    pub fn with_snapshot(&mut self, snapshot: Option<&crate::spec::Snapshot>) -> &mut Self {
        self.snapshot = Some(super::ReadSnapshot::new(snapshot));
        self
    }

    /// Whether the configured column uses primary-key file positions instead of global row IDs.
    pub fn is_primary_key_search(&self) -> bool {
        self.config
            .read()
            .unwrap()
            .vector_column
            .as_deref()
            .is_some_and(|column| {
                super::vector_search_common::targets_primary_key_column(&self.table, column)
            })
    }

    pub fn with_vector_column(&mut self, name: &str) -> &mut Self {
        self.config.write().unwrap().vector_column = Some(name.to_string());
        self
    }

    pub fn with_query_vector(&mut self, vector: Vec<f32>) -> &mut Self {
        let mut config = self.config.write().unwrap();
        config.query_vectors = Some(vec![vector]);
        config.max_sim = false;
        drop(config);
        self
    }

    /// Query a list of embeddings with MaxSim, returning a single ranked result.
    /// Each query vector contributes its highest cosine similarity per row.
    pub fn with_multi_vector(&mut self, vectors: Vec<Vec<f32>>) -> &mut Self {
        let mut config = self.config.write().unwrap();
        config.query_vectors = Some(vectors);
        config.max_sim = true;
        drop(config);
        self
    }

    pub fn with_limit(&mut self, limit: usize) -> &mut Self {
        self.config.write().unwrap().limit = Some(limit);
        self
    }

    /// Search a single-vector column by inclusive distance bounds. Without
    /// `with_limit`, materialize every match. With a limit, rank only matches
    /// inside the range and retain the best K per query.
    /// For DE tables set the range before `new_scan` so planning includes
    /// eligible raw sources. Endpoints can change between range reads.
    pub fn with_distance_range(&mut self, range: VectorDistanceRange) -> &mut Self {
        self.config.write().unwrap().distance_range = Some(range);
        self
    }

    pub fn with_options(&mut self, options: HashMap<String, String>) -> &mut Self {
        self.config.write().unwrap().options.extend(options);
        self
    }

    /// Remove a query override, restoring the table's setting on this live builder.
    pub fn without_option(&mut self, key: &str) -> &mut Self {
        self.config.write().unwrap().options.remove(key);
        self
    }

    /// Attach a scalar predicate applied before vector Top-K. Range searches
    /// restrict the eligible rows before evaluating the distance interval.
    ///
    /// On the primary-key vector path this remains a residual allow-list over
    /// physical positions, mirroring Java `PrimaryKeyVectorRead`. On the
    /// data-evolution/global-index path an exact scalar-index lookup supplies
    /// the vector backend's row-ID include filter. Candidate-only answers are
    /// refined against snapshot-pinned data when
    /// `global-index.filter.refine-from-data=true`; otherwise those candidates
    /// are excluded. If no scalar index can evaluate the predicate, indexed
    /// searches retrieve ANN candidates once and check their scalar values
    /// against the pinned data before the final Top-K. Candidate count is the
    /// original Top-K times `vector-index.post-filter.candidates-factor`
    /// (default 10), with at least the required reranking/deletion allowance.
    /// Results may contain fewer than Top-K matches, including zero; there is
    /// no retry or automatic raw scoring of indexed ranges. Approximate recall
    /// is retained. Raw sources outside index coverage follow the search mode.
    pub fn with_filter(&mut self, filter: Predicate) -> &mut Self {
        add_filter(&mut self.config.write().unwrap().filter, filter);
        self
    }

    pub fn with_include_row_ids(&mut self, include_row_ids: roaring::RoaringTreemap) -> &mut Self {
        self.config.write().unwrap().include_row_ids = Some(Arc::new(include_row_ids));
        self
    }

    /// Restrict candidates to an inclusive interval of global row IDs before Top-K.
    /// Replaces an earlier interval and intersects any scalar or bitmap filter.
    pub fn with_row_range(&mut self, range: RowRange) -> &mut Self {
        self.config.write().unwrap().row_range = Some(range);
        self
    }

    pub fn with_expected_distance_metric(&mut self, metric: &str) -> &mut Self {
        self.config.write().unwrap().expected_distance_metric = Some(metric.to_string());
        self
    }

    /// Add a partition-only predicate expressed against the table schema.
    pub fn with_partition_filter(&mut self, filter: Predicate) -> crate::Result<&mut Self> {
        validate_partition_filter(&self.table, &filter)?;
        Ok(self.with_filter(filter))
    }

    /// Create a scan without a query vector or limit. Configure the column,
    /// range search (if applicable), filters and source options before scanning.
    pub fn new_scan(&self) -> crate::Result<VectorScan> {
        let config = self.config.read().unwrap().clone();
        self.scan_with_config(&config)
    }

    fn scan_with_config(&self, config: &VectorSearchConfig) -> crate::Result<VectorScan> {
        CoreOptions::new(self.table.schema().options()).ensure_read_authorized()?;
        let column =
            config
                .vector_column
                .as_deref()
                .ok_or_else(|| crate::Error::ConfigInvalid {
                    message: "Vector column must be set via with_vector_column()".to_string(),
                })?;
        if config.max_sim {
            super::vector_read::embedding_list_type(&self.table, column, true)?;
        }
        VectorScan::new(
            &self.table,
            column,
            config.filter.as_ref(),
            config.include_row_ids.as_ref(),
            config.row_range.as_ref(),
            None,
        )
        .map(|scan| {
            scan.with_selection(self.snapshot.clone())
                .with_options(&config.options, config.distance_range.is_some())
        })
    }

    /// Create an owned reader; query errors are reported before planning.
    pub fn new_read(&self) -> crate::Result<VectorRead> {
        let config = self.config.read().unwrap().clone();
        self.read_with_config(&config)
    }

    fn read_with_config(&self, config: &VectorSearchConfig) -> crate::Result<VectorRead> {
        let (column, queries, target) = self.query(config)?;
        if config.max_sim && target.range.is_some() {
            return Err(crate::Error::Unsupported {
                message: "Vector distance ranges require a single-vector column".into(),
            });
        }
        let context = PlanContext::new(
            &self.table,
            column,
            config.filter.as_ref(),
            config.include_row_ids.as_ref(),
            config.row_range.as_ref(),
            None,
        )?;
        let queries = queries.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let batch = if config.max_sim {
            BatchVectorRead::new_max_sim(
                &self.table,
                column,
                &queries,
                target.limit,
                &config.options,
                config.expected_distance_metric.as_deref(),
                context,
            )?
        } else {
            BatchVectorRead::new(
                &self.table,
                &queries,
                target,
                &config.options,
                config.filter.as_ref(),
                config.expected_distance_metric.as_deref(),
                context,
            )?
        };
        Ok(VectorRead { batch })
    }

    pub(crate) fn new_scan_and_read(&self) -> crate::Result<(VectorScan, VectorRead)> {
        let config = self.config.read().unwrap().clone();
        let read = self.read_with_config(&config)?;
        Ok((self.scan_with_config(&config)?, read))
    }

    /// Search locally using the same Scan -> Plan -> Read API exposed to engines.
    /// Use the result's `new_read_builder()` to materialize projected columns.
    pub async fn execute(&self) -> crate::Result<GlobalIndexResult> {
        let (scan, read) = self.new_scan_and_read()?;
        read.read(scan.plan().await?).await
    }

    fn query<'c>(
        &self,
        config: &'c VectorSearchConfig,
    ) -> crate::Result<(&'c str, &'c [Vec<f32>], VectorSearchTarget)> {
        CoreOptions::new(self.table.schema().options()).ensure_read_authorized()?;
        let column =
            config
                .vector_column
                .as_deref()
                .ok_or_else(|| crate::Error::ConfigInvalid {
                    message: "Vector column must be set via with_vector_column()".to_string(),
                })?;
        let queries =
            config
                .query_vectors
                .as_deref()
                .ok_or_else(|| crate::Error::ConfigInvalid {
                    message: "Query vector must be set via with_query_vector()".to_string(),
                })?;
        let target = VectorSearchTarget::new(config.limit, config.distance_range)?;
        Ok((column, queries, target))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod index_options_tests;
