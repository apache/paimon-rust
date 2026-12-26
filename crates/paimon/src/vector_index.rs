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

//! Process-local providers for range-sharded Data Evolution vector indexes.

use crate::io::{InputFile, OutputFile};
use crate::table::ArrowRecordBatchStream;
use crate::vector_search::ScoredRowIds;
use crate::{Error, Result};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, RwLock};

pub use paimon_vindex_core::distance::MetricType;

/// An algorithm and file format identified by one stable name and metric.
/// Register the same implementation in every planner and worker process.
#[async_trait::async_trait]
pub trait VectorIndexProvider: Send + Sync {
    fn identifier(&self) -> &'static str;

    /// Determines how Paimon scores rows outside index coverage.
    fn metric(&self) -> MetricType;

    /// Write one file. Batches contain the vector and _ROW_ID, in that order.
    /// Store offsets relative to first_row_id, preserving gaps for null vectors.
    async fn build(
        &self,
        batches: ArrowRecordBatchStream,
        first_row_id: i64,
        options: &HashMap<String, String>,
        output: OutputFile,
    ) -> Result<()>;

    /// Return one result per query, with shard-local IDs and higher-is-better
    /// scores: dot product, cosine similarity, or 1 / (1 + squared L2).
    /// Apply the optional ID filter before selecting top K.
    async fn search(
        &self,
        input: InputFile,
        queries: &[VectorIndexQuery<'_>],
        options: &HashMap<String, String>,
    ) -> Result<Vec<ScoredRowIds>>;
}

/// One local Top-K request within a shard.
pub struct VectorIndexQuery<'a> {
    pub vector: &'a [f32],
    pub limit: usize,
    pub include_row_ids: Option<&'a roaring::RoaringTreemap>,
}

type Providers = HashMap<&'static str, Arc<dyn VectorIndexProvider>>;
static PROVIDERS: LazyLock<RwLock<Providers>> = LazyLock::new(Default::default);

/// Register a provider once, before building or reading tables. Built-in
/// names and previously registered providers cannot be replaced.
pub fn register_vector_index(provider: Arc<dyn VectorIndexProvider>) -> Result<()> {
    let name = provider.identifier();
    if name.is_empty()
        || name == "vector"
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        || crate::table::normalize_global_index_type(name).is_some()
    {
        return Err(Error::ConfigInvalid {
            message: format!("Invalid or reserved vector index type: {name}"),
        });
    }
    let mut providers = PROVIDERS.write().unwrap();
    if providers.contains_key(name) {
        return Err(Error::ConfigInvalid {
            message: format!("Vector index already registered: {name}"),
        });
    }
    providers.insert(name, provider);
    Ok(())
}

pub(crate) fn provider(name: &str) -> Option<Arc<dyn VectorIndexProvider>> {
    PROVIDERS.read().unwrap().get(name).cloned()
}

pub(crate) fn is_vector_index_type(name: &str) -> bool {
    crate::vindex::is_vindex_index_type(name) || provider(name).is_some()
}

pub(crate) async fn search_shard(
    provider: &dyn VectorIndexProvider,
    input: InputFile,
    searches: &[crate::vector_search::VectorSearch],
    options: &HashMap<String, String>,
    start: i64,
    end: i64,
) -> Result<Vec<ScoredRowIds>> {
    let invalid = |reason: &str| Error::DataInvalid {
        message: format!("Invalid {} vector index: {reason}", provider.identifier()),
        source: None,
    };
    if start < 0 || end < start {
        return Err(invalid("invalid row range"));
    }
    let queries: Vec<_> = searches
        .iter()
        .map(|q| VectorIndexQuery {
            vector: &q.vector,
            limit: q.limit,
            include_row_ids: q.effective_include_row_ids(),
        })
        .collect();
    let mut results = provider.search(input, &queries, options).await?;
    if results.len() != queries.len() {
        return Err(invalid("expected one result per query"));
    }
    for (hits, query) in results.iter_mut().zip(queries) {
        if hits.len() != hits.scores.len() || hits.len() > query.limit {
            return Err(invalid("invalid hit count"));
        }
        for id in &mut hits.row_ids {
            if *id > (end - start) as u64
                || query.include_row_ids.is_some_and(|ids| !ids.contains(*id))
            {
                return Err(invalid("row ID outside the requested range or filter"));
            }
            *id += start as u64;
        }
    }
    Ok(results)
}
