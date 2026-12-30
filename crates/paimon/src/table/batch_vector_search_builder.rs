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

//! Configures batch vector queries and dispatches to DE or primary-key readers.

use crate::spec::{CoreOptions, Predicate};
use crate::table::de_vector_scan::PreparedVectorSearchFilter;
use crate::table::vector_read::BatchVectorRead;
use crate::table::vector_scan::{PlanContext, VectorScan};
use crate::table::vector_search_common::{add_filter, validate_partition_filter};
use crate::table::Table;
use crate::vector_search::{GlobalIndexResult, VectorDistanceRange, VectorSearchTarget};
use roaring::RoaringTreemap;
use std::collections::HashMap;
use std::sync::Arc;

pub struct BatchVectorSearchBuilder<'a> {
    table: &'a Table,
    snapshot: Option<super::ReadSnapshot>,
    vector_column: Option<String>,
    query_vectors: Option<Vec<Vec<f32>>>,
    limit: Option<usize>,
    distance_range: Option<VectorDistanceRange>,
    options: HashMap<String, String>,
    filter: Option<Predicate>,
    include_row_ids: Option<Arc<RoaringTreemap>>,
    prepared_filter: Option<PreparedVectorSearchFilter>,
}

impl<'a> BatchVectorSearchBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self {
            table,
            snapshot: None,
            vector_column: None,
            query_vectors: None,
            limit: None,
            distance_range: None,
            options: HashMap::new(),
            filter: None,
            include_row_ids: None,
            prepared_filter: None,
        }
    }

    /// Whether the configured column uses primary-key file positions instead of global row IDs.
    pub fn is_primary_key_search(&self) -> bool {
        self.vector_column.as_deref().is_some_and(|column| {
            super::vector_search_common::targets_primary_key_column(self.table, column)
        })
    }

    pub fn with_vector_column(&mut self, name: &str) -> &mut Self {
        self.vector_column = Some(name.to_string());
        self
    }

    pub fn with_query_vectors(&mut self, vectors: Vec<Vec<f32>>) -> &mut Self {
        self.query_vectors = Some(vectors);
        self
    }

    pub fn with_snapshot(&mut self, snapshot: Option<&crate::spec::Snapshot>) -> &mut Self {
        self.snapshot = Some(super::ReadSnapshot::new(snapshot));
        self
    }

    pub fn with_limit(&mut self, limit: usize) -> &mut Self {
        self.limit = Some(limit);
        self
    }

    /// Search a single-vector column by inclusive distance bounds. Without
    /// `with_limit`, materialize every match. With a limit, rank only matches
    /// inside the range and retain the best K per query.
    /// For DE tables set the range before `new_scan` so planning includes
    /// eligible raw sources. Endpoints can change between range reads.
    pub fn with_distance_range(&mut self, range: VectorDistanceRange) -> &mut Self {
        self.distance_range = Some(range);
        self
    }

    pub fn with_options(&mut self, options: HashMap<String, String>) -> &mut Self {
        self.options.extend(options);
        self
    }

    /// Attach one scalar predicate shared by every query in the batch and applied
    /// before vector Top-K. See [`crate::table::VectorSearchBuilder::with_filter`] for the
    /// primary-key and data-evolution execution semantics.
    pub fn with_filter(&mut self, filter: Predicate) -> &mut Self {
        add_filter(&mut self.filter, filter);
        self.include_row_ids = None;
        self.prepared_filter = None;
        self
    }

    /// Add a partition-only predicate expressed against the table schema.
    pub fn with_partition_filter(&mut self, filter: Predicate) -> crate::Result<&mut Self> {
        validate_partition_filter(self.table, &filter)?;
        Ok(self.with_filter(filter))
    }

    /// Attach a prepared scalar pre-filter together with the exact table
    /// snapshot against which its row-ID allow-list was evaluated.
    pub fn with_prepared_filter(
        &mut self,
        prepared_filter: PreparedVectorSearchFilter,
    ) -> &mut Self {
        self.prepared_filter = Some(prepared_filter);
        self.filter = None;
        self.include_row_ids = None;
        self
    }

    /// Attach a caller-managed row-ID allow-list.
    ///
    /// This low-level API does not bind the allow-list to a table snapshot.
    /// Use [`Self::with_filter`] to let the planner choose a filtering strategy,
    /// or [`Self::with_prepared_filter`] to reuse an explicitly resolved set.
    pub fn with_include_row_ids(&mut self, include_row_ids: RoaringTreemap) -> &mut Self {
        self.include_row_ids = Some(Arc::new(include_row_ids));
        self.filter = None;
        self.prepared_filter = None;
        self
    }

    /// Create the same query-independent scan used by a single-vector builder.
    pub fn new_scan(&self) -> crate::Result<VectorScan> {
        let column = self.column()?;
        VectorScan::new(
            self.table,
            column,
            self.filter.as_ref(),
            self.include_row_ids.as_ref(),
            None,
            self.prepared_filter.as_ref(),
        )
        .map(|scan| {
            scan.with_selection(self.snapshot.clone())
                .with_options(&self.options, self.distance_range.is_some())
        })
    }

    /// Create an owned batch reader; result i belongs to input query i.
    pub fn new_read(&self) -> crate::Result<BatchVectorRead> {
        let column = self.column()?;
        let context = PlanContext::new(
            self.table,
            column,
            self.filter.as_ref(),
            self.include_row_ids.as_ref(),
            None,
            self.prepared_filter.as_ref(),
        )?;
        let queries = self
            .query_vectors
            .as_deref()
            .filter(|queries| !queries.is_empty())
            .ok_or_else(|| crate::Error::ConfigInvalid {
                message: "Query vectors must be set via with_query_vectors()".to_string(),
            })?;
        let target = VectorSearchTarget::new(self.limit, self.distance_range)?;
        let query_refs: Vec<&[f32]> = queries.iter().map(Vec::as_slice).collect();
        BatchVectorRead::new(
            self.table,
            &query_refs,
            target,
            &self.options,
            self.filter.as_ref(),
            None,
            context,
        )
    }

    /// Search every query against one plan, including empty per-query results.
    pub async fn execute(&self) -> crate::Result<Vec<GlobalIndexResult>> {
        let read = self.new_read()?;
        read.read(self.new_scan()?.plan().await?).await
    }

    fn column(&self) -> crate::Result<&str> {
        CoreOptions::new(self.table.schema().options()).ensure_read_authorized()?;
        self.vector_column
            .as_deref()
            .ok_or_else(|| crate::Error::ConfigInvalid {
                message: "Vector column must be set via with_vector_column()".to_string(),
            })
    }
}

#[cfg(test)]
mod tests;
