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

use crate::io::{FileIO, InputFile, OutputFile};
use crate::spec::{DataField, GlobalIndexMeta, IndexFileMeta, IndexManifestEntry};
use crate::table::ArrowRecordBatchStream;
use crate::vector_search::{ScoredRowIds, VectorSearch};
use crate::vindex::pkvector::metric::VectorSearchMetric;
use crate::{Error, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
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

    /// Create an indexer for existing files using resolved table and query options.
    fn create_for_read(
        &self,
        fields: &[DataField],
        options: &HashMap<String, String>,
    ) -> Result<Box<dyn VectorGlobalIndexer>> {
        self.create(fields, options)
    }
}

#[async_trait::async_trait]
pub trait VectorGlobalIndexer: Send + Sync {
    /// Restore shard settings from metadata or the corresponding input files, in the same order.
    async fn for_read(&mut self, _inputs: &[InputFile], _files: &[&IndexFileMeta]) -> Result<()> {
        Ok(())
    }

    fn metric(&self) -> MetricType;
    fn create_writer<'a>(
        &self,
        files: &'a mut dyn GlobalIndexFileWriter,
    ) -> Result<Box<dyn GlobalIndexWriter + 'a>>;
    /// Files follow the order passed to for_read and share one local ID space.
    fn create_reader(
        &self,
        files: Vec<InputFile>,
        total_row_count: i64,
    ) -> Result<Box<dyn GlobalIndexReader>>;
}

#[async_trait::async_trait]
pub trait GlobalIndexFileWriter: Send {
    /// Allocate a private output in the table's configured index storage.
    async fn new_output(&mut self) -> Result<OutputFile>;
}

/// One file in a shard. Use the path returned by OutputFile::location.
pub struct ResultEntry {
    pub file_path: String,
    pub row_count: i64,
    pub meta: Option<Vec<u8>>,
}

#[async_trait::async_trait]
pub trait GlobalIndexWriter: Send {
    /// Batches contain the vector and _ROW_ID. Preserve gaps for null vectors.
    async fn write(&mut self, batches: ArrowRecordBatchStream, first_row_id: i64) -> Result<()>;

    /// Return every allocated file once, with its own manifest metadata.
    async fn finish(self: Box<Self>) -> Result<Vec<ResultEntry>>;
}

#[async_trait::async_trait]
pub trait GlobalIndexReader: Send + Sync {
    /// Apply [`VectorSearch::effective_include_row_ids`] before Top-K.
    /// Return shard-local IDs and scores
    /// (dot product, cosine similarity, or 1 / (1 + squared L2)) per query.
    async fn visit_batch_vector_search(
        &self,
        queries: &[VectorSearch],
    ) -> Result<Vec<ScoredRowIds>>;
}

type Factories = HashMap<&'static str, Arc<dyn GlobalIndexerFactory>>;
static FACTORIES: LazyLock<RwLock<Factories>> = LazyLock::new(Default::default);

/// Register a factory once, before building or reading tables. Built-in
/// names and previously registered factories cannot be replaced.
pub fn register_vector_index(factory: Arc<dyn GlobalIndexerFactory>) -> Result<()> {
    let name = factory.identifier();
    if name.is_empty()
        || matches!(
            name,
            "vector" | "hash" | "deletion-vectors" | "deletion_vectors"
        )
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        || crate::table::builtin_global_index_type(name).is_some()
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

/// Files returned by a single writer share the indexed field and row range.
pub(crate) fn shard_range(file: &IndexFileMeta) -> Option<(&str, i32, i64, i64)> {
    let meta = file.global_index_meta.as_ref()?;
    if meta
        .extra_field_ids
        .as_ref()
        .is_some_and(|ids| !ids.is_empty())
    {
        return None;
    }
    Some((
        &file.index_type,
        meta.index_field_id,
        meta.row_range_start,
        meta.row_range_end,
    ))
}

/// Keep one work item per custom shard. The caller selects a single column.
pub(crate) fn group_files<'a>(
    entries: &mut Vec<&'a IndexManifestEntry>,
) -> HashMap<&'a str, Vec<IndexFileMeta>> {
    let mut first = HashMap::new();
    let mut extra = HashMap::<_, Vec<_>>::new();
    entries.retain(|entry| {
        let file = &entry.index_file;
        if crate::vindex::is_vindex_index_type(&file.index_type) {
            return true;
        }
        let Some(key) = shard_range(file) else {
            return true;
        };
        match first.entry(key) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(file.file_name.as_str());
                true
            }
            std::collections::hash_map::Entry::Occupied(slot) => {
                extra.entry(*slot.get()).or_default().push(file.clone());
                false
            }
        }
    });
    extra
}

pub(crate) fn index_field(fields: &[DataField], id: i32) -> Result<&DataField> {
    fields
        .iter()
        .find(|f| f.id() == id)
        .ok_or_else(|| Error::DataInvalid {
            message: format!("Unknown vector field {id}"),
            source: None,
        })
}

// Java VectorIndexMeta uses a JSON string map. Keep opaque provider bytes alongside
// the metric so committers can validate v14 messages without loading the provider.
#[derive(serde::Deserialize, serde::Serialize)]
pub(crate) struct RangeMeta {
    metric: String,
    #[serde(rename = "providerMeta", skip_serializing_if = "Option::is_none")]
    provider_meta: Option<String>,
    #[serde(rename = "fileCount", skip_serializing_if = "Option::is_none")]
    pub(crate) file_count: Option<String>,
    #[serde(rename = "fileOrdinal", skip_serializing_if = "Option::is_none")]
    pub(crate) file_ordinal: Option<String>,
}

impl RangeMeta {
    pub(crate) fn scoring_metric(&self) -> Result<VectorSearchMetric> {
        if self.metric.eq_ignore_ascii_case("ip") {
            return Ok(VectorSearchMetric::InnerProduct);
        }
        VectorSearchMetric::parse(&self.metric)
    }

    pub(crate) fn read(file: &IndexFileMeta) -> Option<Self> {
        let bytes = file.global_index_meta.as_ref()?.index_meta.as_deref()?;
        serde_json::from_slice(bytes).ok()
    }

    pub(crate) fn write(
        file: &mut IndexFileMeta,
        metric: &str,
        custom: bool,
        ordinal: usize,
        count: usize,
    ) {
        let meta = file.global_index_meta.as_mut().expect("vector shard");
        let payload = meta
            .index_meta
            .as_ref()
            .filter(|_| custom)
            .map(|b| STANDARD.encode(b));
        meta.index_meta = Some(
            serde_json::to_vec(&RangeMeta {
                metric: metric.into(),
                provider_meta: payload,
                file_count: (custom && count > 1).then(|| count.to_string()),
                file_ordinal: (custom && count > 1).then(|| ordinal.to_string()),
            })
            .expect("string metadata"),
        );
    }
}

pub(crate) fn validate_shard_files(files: &[&IndexFileMeta]) -> Result<()> {
    let mut numbered = 0;
    let mut names = std::collections::HashSet::new();
    for (position, file) in files.iter().enumerate() {
        if !names.insert(&file.file_name) {
            return Err(Error::DataInvalid {
                message: format!("Duplicate vector shard file: {}", file.file_name),
                source: None,
            });
        }
        let Some(meta) = RangeMeta::read(file) else {
            continue;
        };
        if meta.file_count.is_none() && meta.file_ordinal.is_none() {
            continue;
        }
        numbered += 1;
        if meta.file_count.as_deref().and_then(|v| v.parse().ok()) != Some(files.len())
            || meta.file_ordinal.as_deref().and_then(|v| v.parse().ok()) != Some(position)
        {
            return Err(Error::DataInvalid {
                message: format!(
                    "Incomplete vector shard or invalid ordinal for {}",
                    file.file_name
                ),
                source: None,
            });
        }
    }
    if numbered != 0 && numbered != files.len() {
        return Err(Error::DataInvalid {
            message: "Incomplete vector shard metadata".into(),
            source: None,
        });
    }
    Ok(())
}

fn provider_file(file: &IndexFileMeta) -> Result<IndexFileMeta> {
    let mut restored = file.clone();
    if let Some(meta) = RangeMeta::read(file) {
        restored.global_index_meta.as_mut().unwrap().index_meta = meta
            .provider_meta
            .map(|s| STANDARD.decode(s))
            .transpose()
            .map_err(|e| Error::DataInvalid {
                message: format!("Invalid vector provider metadata: {e}"),
                source: None,
            })?;
    }
    Ok(restored)
}

pub(crate) async fn for_read(
    io: &FileIO,
    table_path: &str,
    factory: &dyn GlobalIndexerFactory,
    fields: &[DataField],
    file: &IndexFileMeta,
    extra: &[IndexFileMeta],
    options: &HashMap<String, String>,
) -> Result<(Box<dyn VectorGlobalIndexer>, Vec<InputFile>)> {
    let meta = file
        .global_index_meta
        .as_ref()
        .expect("selected global index");
    let field = index_field(fields, meta.index_field_id)?;
    let files = std::iter::once(file).chain(extra).collect::<Vec<_>>();
    validate_shard_files(&files)?;
    let files = files
        .into_iter()
        .map(provider_file)
        .collect::<Result<Vec<_>>>()?;
    let mut indexer = factory.create_for_read(std::slice::from_ref(field), options)?;
    let location = crate::table::index_file_path::IndexFileLocation::Global { table_path };
    let inputs = files
        .iter()
        .map(|f| io.new_input(&location.resolve(&f.file_name, f.external_path.as_deref())))
        .collect::<Result<Vec<_>>>()?;
    indexer
        .for_read(&inputs, &files.iter().collect::<Vec<_>>())
        .await?;
    Ok((indexer, inputs))
}

pub(crate) async fn search_shard(
    indexer: &dyn VectorGlobalIndexer,
    files: Vec<InputFile>,
    meta: &GlobalIndexMeta,
    queries: &[VectorSearch],
) -> Result<Vec<ScoredRowIds>> {
    let invalid = |reason: &str| Error::DataInvalid {
        message: format!("Invalid vector index: {reason}"),
        source: None,
    };
    let start = meta.row_range_start;
    let end = meta.row_range_end;
    if start < 0 || end < start {
        return Err(invalid("invalid row range"));
    }
    let count = (end - start)
        .checked_add(1)
        .ok_or_else(|| invalid("row count overflow"))?;
    let reader = indexer.create_reader(files, count)?;
    let mut results = reader.visit_batch_vector_search(queries).await?;
    if results.len() != queries.len() {
        return Err(invalid("expected one result per query"));
    }
    for (hits, query) in results.iter_mut().zip(queries) {
        if hits.len() != hits.scores.len() || hits.len() > query.limit {
            return Err(invalid("invalid hit count"));
        }
        for id in &mut hits.row_ids {
            if *id > (end - start) as u64
                || query
                    .effective_include_row_ids()
                    .is_some_and(|ids| !ids.contains(*id))
            {
                return Err(invalid("row ID outside the requested range or filter"));
            }
            *id += start as u64;
        }
    }
    Ok(results)
}
