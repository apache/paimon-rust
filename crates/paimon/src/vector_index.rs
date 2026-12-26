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

//! Process-local factories for range-sharded Data Evolution vector indexes.

use crate::io::{InputFile, OutputFile};
use crate::spec::{DataField, GlobalIndexMeta};
use crate::table::ArrowRecordBatchStream;
use crate::vector_search::ScoredRowIds;
use crate::{Error, Result};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, RwLock};

pub use paimon_vindex_core::distance::MetricType;

/// Vector-only subset of Java's GlobalIndexerFactory. Fields are in index order.
pub trait GlobalIndexerFactory: Send + Sync {
    fn identifier(&self) -> &'static str;

    fn create(
        &self,
        fields: &[DataField],
        options: &HashMap<String, String>,
    ) -> Result<Box<dyn VectorGlobalIndexer>>;

    /// Bind scoring to the persisted settings when the metric is configurable.
    fn create_for_read(
        &self,
        fields: &[DataField],
        options: &HashMap<String, String>,
        _index_meta: Option<&[u8]>,
    ) -> Result<Box<dyn VectorGlobalIndexer>> {
        self.create(fields, options)
    }
}

pub trait VectorGlobalIndexer: Send + Sync {
    fn metric(&self) -> MetricType;
    fn create_writer(&self, output: OutputFile) -> Result<Box<dyn GlobalIndexWriter>>;
    fn create_reader(&self, input: InputFile) -> Result<Box<dyn GlobalIndexReader>>;
}

#[async_trait::async_trait]
pub trait GlobalIndexWriter: Send {
    /// Batches contain the vector and _ROW_ID. Preserve gaps for null vectors.
    async fn write(&mut self, batches: ArrowRecordBatchStream, first_row_id: i64) -> Result<()>;

    /// Finish the file and return its opaque manifest metadata.
    async fn finish(self: Box<Self>) -> Result<Vec<u8>>;
}

#[async_trait::async_trait]
pub trait GlobalIndexReader: Send + Sync {
    /// Apply the ID filter before Top-K. Return shard-local IDs and scores
    /// (dot product, cosine similarity, or 1 / (1 + squared L2)) per query.
    async fn visit_batch_vector_search(
        &self,
        queries: &[VectorIndexQuery<'_>],
    ) -> Result<Vec<ScoredRowIds>>;
}

/// One local Top-K request within a shard.
pub struct VectorIndexQuery<'a> {
    pub vector: &'a [f32],
    pub limit: usize,
    pub include_row_ids: Option<&'a roaring::RoaringTreemap>,
}

type Factories = HashMap<&'static str, Arc<dyn GlobalIndexerFactory>>;
static FACTORIES: LazyLock<RwLock<Factories>> = LazyLock::new(Default::default);

/// Register a factory once, before building or reading tables. Built-in
/// names and previously registered factories cannot be replaced.
pub fn register_vector_index(factory: Arc<dyn GlobalIndexerFactory>) -> Result<()> {
    let name = factory.identifier();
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
    let mut factories = FACTORIES.write().unwrap();
    if factories.contains_key(name) {
        return Err(Error::ConfigInvalid {
            message: format!("Vector index already registered: {name}"),
        });
    }
    factories.insert(name, factory);
    Ok(())
}

pub(crate) fn factory(name: &str) -> Option<Arc<dyn GlobalIndexerFactory>> {
    FACTORIES.read().unwrap().get(name).cloned()
}

pub(crate) fn is_vector_index_type(name: &str) -> bool {
    crate::vindex::is_vindex_index_type(name) || factory(name).is_some()
}

pub(crate) fn for_read(
    factory: &dyn GlobalIndexerFactory,
    fields: &[DataField],
    meta: &GlobalIndexMeta,
    options: &HashMap<String, String>,
) -> Result<Box<dyn VectorGlobalIndexer>> {
    let field = fields
        .iter()
        .find(|f| f.id() == meta.index_field_id)
        .ok_or_else(|| Error::DataInvalid {
            message: format!("Unknown vector field {}", meta.index_field_id),
            source: None,
        })?;
    factory.create_for_read(
        std::slice::from_ref(field),
        options,
        meta.index_meta.as_deref(),
    )
}

pub(crate) async fn search_shard(
    reader: &dyn GlobalIndexReader,
    searches: &[crate::vector_search::VectorSearch],
    start: i64,
    end: i64,
) -> Result<Vec<ScoredRowIds>> {
    let invalid = |reason: &str| Error::DataInvalid {
        message: format!("Invalid vector index: {reason}"),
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
    let mut results = reader.visit_batch_vector_search(&queries).await?;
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
