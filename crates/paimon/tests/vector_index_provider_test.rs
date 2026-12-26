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
//   Unless required by applicable law or agreed to in writing,
//   software distributed under the License is distributed on an
//   "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
//   KIND, either express or implied.  See the License for the
//   specific language governing permissions and limitations
//   under the License.

mod common;

use arrow_array::{types::Float32Type, Array, Float32Array, Int64Array, ListArray, RecordBatch};
use common::incremental_helpers::{memory_table, persist_table_schema, setup_dirs, write_batch};
use futures::TryStreamExt;
use paimon::io::InputFile;
use paimon::spec::{ArrayType, DataField, DataType, FloatType, IndexFileMeta, Schema, TableSchema};
use paimon::table::{ArrowRecordBatchStream, CommitMessage, Table, TableCommit};
use paimon::vector_index::{
    register_vector_index, GlobalIndexFileWriter, GlobalIndexReader, GlobalIndexWriter,
    GlobalIndexerFactory, MetricType, ResultEntry, VectorGlobalIndexer, VectorIndexQuery,
};
use paimon::vector_search::ScoredRowIds;
use paimon::Result;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

// One-dimensional exact search with a provider-owned file format.
struct Linear {
    name: &'static str,
    searches: Arc<AtomicUsize>,
}

impl Linear {
    fn new(name: &'static str) -> Arc<Self> {
        Arc::new(Self {
            name,
            searches: Arc::default(),
        })
    }
}

impl GlobalIndexerFactory for Linear {
    fn identifier(&self) -> &'static str {
        self.name
    }

    fn create(
        &self,
        fields: &[DataField],
        options: &HashMap<String, String>,
    ) -> Result<Box<dyn VectorGlobalIndexer>> {
        assert_eq!(fields[0].name(), "embedding");
        let metric = match options.get("test-linear.metric").map(String::as_str) {
            Some("l2") => MetricType::L2,
            None => panic!("missing default metric"),
            Some("inner_product") => MetricType::InnerProduct,
            Some(other) => {
                return Err(paimon::Error::ConfigInvalid {
                    message: format!("Unsupported metric {other}"),
                })
            }
        };
        Ok(Box::new(LinearIndex(
            metric,
            self.searches.clone(),
            options.contains_key("test-linear.fail"),
        )))
    }

    fn create_for_read(
        &self,
        fields: &[DataField],
        _: &HashMap<String, String>,
        files: &[&IndexFileMeta],
    ) -> Result<Box<dyn VectorGlobalIndexer>> {
        assert_eq!(fields[0].name(), "embedding");
        let mut metric = None;
        for file in files {
            let meta = file
                .global_index_meta
                .as_ref()
                .unwrap()
                .index_meta
                .as_ref()
                .unwrap();
            assert_eq!(meta[1] as usize, files.len());
            assert!(file.file_size > 0);
            assert_eq!(file.row_count, 2);
            metric = MetricType::from_code(meta[0] as u32);
        }
        Ok(Box::new(LinearIndex(
            metric.unwrap(),
            self.searches.clone(),
            false,
        )))
    }
}

struct LinearIndex(MetricType, Arc<AtomicUsize>, bool);
struct Writer<'a> {
    files: &'a mut dyn GlobalIndexFileWriter,
    metric: MetricType,
    fail: bool,
    results: Vec<ResultEntry>,
}
struct Reader(Vec<InputFile>, MetricType, Arc<AtomicUsize>);

impl VectorGlobalIndexer for LinearIndex {
    fn metric(&self) -> MetricType {
        self.0
    }
    fn create_writer<'a>(
        &self,
        files: &'a mut dyn GlobalIndexFileWriter,
    ) -> Result<Box<dyn GlobalIndexWriter + 'a>> {
        Ok(Box::new(Writer {
            files,
            metric: self.0,
            fail: self.2,
            results: vec![],
        }))
    }
    fn create_reader(
        &self,
        files: Vec<InputFile>,
        total_row_count: i64,
    ) -> Result<Box<dyn GlobalIndexReader>> {
        assert_eq!(total_row_count, 2);
        Ok(Box::new(Reader(files, self.0, self.1.clone())))
    }
}

#[async_trait::async_trait]
impl GlobalIndexWriter for Writer<'_> {
    async fn write(&mut self, mut batches: ArrowRecordBatchStream, first: i64) -> Result<()> {
        let mut count = 0;
        let mut rows = vec![];
        while let Some(batch) = batches.try_next().await? {
            count += batch.num_rows() as i64;
            let vectors = batch
                .column(0)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                if vectors.is_valid(i) {
                    let vector = vectors.value(i);
                    let value = vector
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .unwrap()
                        .value(0);
                    rows.push(((ids.value(i) - first) as u64, value));
                }
            }
        }
        // One posting per file. Keep shard-local IDs across files.
        for row in &rows {
            let output = self.files.new_output().await?;
            output
                .write(serde_json::to_vec(row).unwrap().into())
                .await?;
            self.results.push(ResultEntry {
                file_path: output.location().into(),
                row_count: count,
                meta: Some(vec![self.metric as u8, rows.len() as u8]),
            });
        }
        Ok(())
    }

    async fn finish(self: Box<Self>) -> Result<Vec<ResultEntry>> {
        if self.fail {
            return Err(paimon::Error::ConfigInvalid {
                message: "finish failed".into(),
            });
        }
        Ok(self.results)
    }
}

#[async_trait::async_trait]
impl GlobalIndexReader for Reader {
    async fn visit_batch_vector_search(
        &self,
        queries: &[VectorIndexQuery<'_>],
    ) -> Result<Vec<ScoredRowIds>> {
        let mut rows: Vec<(u64, f32)> = vec![];
        for file in &self.0 {
            rows.push(serde_json::from_slice(&file.read().await?).unwrap());
        }
        self.2.fetch_add(1, Ordering::Relaxed);
        Ok(queries
            .iter()
            .map(|q| {
                let (ids, scores) = rows
                    .iter()
                    .filter(|(id, _)| q.include_row_ids.is_none_or(|filter| filter.contains(*id)))
                    .map(|(id, value)| {
                        (
                            *id,
                            match self.1 {
                                MetricType::L2 => 1. / (1. + (value - q.vector[0]).powi(2)),
                                _ => value * q.vector[0],
                            },
                        )
                    })
                    .unzip();
                ScoredRowIds::new(ids, scores).top_k(q.limit)
            })
            .collect())
    }
}

#[test]
fn cannot_replace_builtin_indexes() {
    for name in ["btree", "ivf-flat", "diskann", "full-text"] {
        assert!(register_vector_index(Linear::new(name)).is_err());
    }
}

#[tokio::test]
async fn custom_index_build_search_and_drop() {
    let provider = Linear::new("test-linear");
    register_vector_index(provider.clone()).unwrap();
    assert!(register_vector_index(Linear::new("test-linear")).is_err());
    let schema = || {
        Schema::builder()
            .column(
                "embedding",
                DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
            )
            .option("row-tracking.enabled", "true")
            .option("data-evolution.enabled", "true")
            .option("global-index.enabled", "true")
            .option("global-index.row-count-per-shard", "2")
    };
    let configured = schema()
        .option(
            "fields.embedding.index-options",
            r#"{"metric":"inner_product"}"#,
        )
        .build()
        .unwrap();
    let (_, configured_table) = memory_table(
        "memory:/configured_metric",
        TableSchema::new(0, &configured),
    );
    // Explicit build options override the field's JSON defaults.
    let result = configured_table
        .new_global_index_build_builder()
        .with_index_type("test-linear")
        .with_index_column("embedding")
        .with_options(HashMap::from([(
            "test-linear.metric".into(),
            "cosine".into(),
        )]))
        .plan()
        .await;
    assert!(
        matches!(result, Err(paimon::Error::ConfigInvalid { message }) if message.contains("Unsupported metric cosine"))
    );

    let schema = schema().build().unwrap();
    let path = "memory:/custom_vector";
    let (io, table) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_type("test-linear")
        .with_index_column("embedding");
    build.with_options(HashMap::from([("sharding".into(), "centroid".into())]));
    assert!(build.plan().await.is_err());
    let append = |pair: [Option<f32>; 2]| {
        let array = ListArray::from_iter_primitive::<Float32Type, _, _>(
            pair.map(|v| v.map(|x| vec![Some(x)])),
        );
        let batch =
            RecordBatch::try_from_iter([("embedding", Arc::new(array) as arrow_array::ArrayRef)])
                .unwrap();
        let table = &table;
        async move { write_batch(table, &batch).await }
    };
    append([Some(2.), Some(8.)]).await;
    build.with_options(HashMap::from([("test-linear.fail".into(), "true".into())]));
    assert!(build
        .execute()
        .await
        .unwrap_err()
        .to_string()
        .contains("finish failed"));
    assert!(io
        .list_status(&format!("{path}/index"))
        .await
        .unwrap()
        .is_empty());
    build.with_options(HashMap::new());
    commit_multi_file_shard(&table, build.build().await.unwrap()).await;
    append([None, Some(6.)]).await;
    assert_eq!(build.execute().await.unwrap(), 1);
    assert_eq!(build.execute().await.unwrap(), 0);
    append([Some(9.), Some(4.)]).await; // Leave the tail for full-mode scoring.
    build.with_options(HashMap::from([("test-linear.metric".into(), "l2".into())]));
    assert!(build
        .plan()
        .await
        .err()
        .unwrap()
        .to_string()
        .contains("Cannot change the metric"));
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2);
    let hits = search.execute().await.unwrap();
    assert_eq!(hits.row_ids().unwrap().row_ids, vec![1, 3]);
    assert_eq!(provider.searches.load(Ordering::Relaxed), 2);
    search.with_include_row_ids([0, 3].into_iter().collect());
    let hits = search.execute().await.unwrap();
    assert_eq!(hits.row_ids().unwrap().row_ids, vec![3, 0]);
    let full = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.], vec![-1.]])
        .with_limit(2)
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "full".into(),
        )]))
        .execute()
        .await
        .unwrap();
    assert_eq!(full[0].row_ids().unwrap().row_ids, vec![4, 1]);
    assert_eq!(full[1].row_ids().unwrap().row_ids, vec![0, 5]);
    search.with_expected_distance_metric("cosine");
    assert!(search
        .execute()
        .await
        .unwrap_err()
        .to_string()
        .contains("metric mismatch"));
    assert_eq!(
        table
            .new_global_index_drop_builder()
            .with_index_column("embedding")
            .with_index_type("test-linear")
            .execute()
            .await
            .unwrap(),
        3
    );

    // Reuse the factory with a different build-only metric.
    assert!(build.execute().await.unwrap() > 0);
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2);
    let hits = search.execute().await.unwrap();
    assert_eq!(hits.row_ids().unwrap().row_ids, vec![0, 5]);

    append([Some(3.), Some(7.)]).await;
    // Only the unindexed tail passes the filter. Use the persisted L2 metric.
    let hits = search
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "full".into(),
        )]))
        .with_include_row_ids([6, 7].into_iter().collect())
        .execute()
        .await
        .unwrap();
    assert_eq!(hits.row_ids().unwrap().row_ids, vec![6, 7]);
}

async fn commit_multi_file_shard(table: &Table, prepared: Vec<CommitMessage>) {
    assert_eq!(prepared.len(), 1);
    assert_eq!(prepared[0].new_index_files.len(), 2);
    let commit = |user: &str| TableCommit::new(table.clone(), user.to_owned());
    let mut separate = prepared.clone();
    let mut second = separate[0].clone();
    second.new_index_files.remove(0);
    separate[0].new_index_files.pop();
    separate.push(second);
    assert!(commit("duplicate")
        .commit(separate)
        .await
        .unwrap_err()
        .to_string()
        .contains("Multiple tasks"));
    let mut overlap = prepared.clone();
    overlap[0].new_index_files[1]
        .global_index_meta
        .as_mut()
        .unwrap()
        .row_range_start = 1;
    assert!(commit("overlap")
        .commit(overlap)
        .await
        .unwrap_err()
        .to_string()
        .contains("overlapping row range"));
    commit("build").commit(prepared.clone()).await.unwrap();
    assert!(commit("repeat")
        .commit(prepared)
        .await
        .unwrap_err()
        .to_string()
        .contains("overlapping row range"));
    let mut drop = table.new_global_index_drop_builder();
    drop.with_index_type("test-linear")
        .with_index_column("embedding");
    let mut partial = drop.build().await.unwrap();
    partial[0].deleted_index_files.pop();
    assert!(commit("partial")
        .commit(partial)
        .await
        .unwrap_err()
        .to_string()
        .contains("partially delete"));
}
