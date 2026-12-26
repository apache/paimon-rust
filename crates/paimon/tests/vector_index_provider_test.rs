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
use paimon::io::{InputFile, OutputFile};
use paimon::spec::{ArrayType, DataField, DataType, FloatType, Schema, TableSchema};
use paimon::table::ArrowRecordBatchStream;
use paimon::vector_index::{
    register_vector_index, GlobalIndexReader, GlobalIndexWriter, GlobalIndexerFactory, MetricType,
    VectorGlobalIndexer, VectorIndexQuery,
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
            None | Some("inner_product") => MetricType::InnerProduct,
            Some(other) => {
                return Err(paimon::Error::ConfigInvalid {
                    message: format!("Unsupported metric {other}"),
                })
            }
        };
        Ok(Box::new(LinearIndex(metric, self.searches.clone())))
    }

    fn create_for_read(
        &self,
        fields: &[DataField],
        _: &HashMap<String, String>,
        meta: Option<&[u8]>,
    ) -> Result<Box<dyn VectorGlobalIndexer>> {
        assert_eq!(fields[0].name(), "embedding");
        let metric = MetricType::from_code(meta.unwrap()[0] as u32).unwrap();
        Ok(Box::new(LinearIndex(metric, self.searches.clone())))
    }
}

struct LinearIndex(MetricType, Arc<AtomicUsize>);
struct Writer(OutputFile, MetricType);
struct Reader(InputFile, MetricType, Arc<AtomicUsize>);

impl VectorGlobalIndexer for LinearIndex {
    fn metric(&self) -> MetricType {
        self.0
    }
    fn create_writer(&self, output: OutputFile) -> Result<Box<dyn GlobalIndexWriter>> {
        Ok(Box::new(Writer(output, self.0)))
    }
    fn create_reader(&self, input: InputFile) -> Result<Box<dyn GlobalIndexReader>> {
        Ok(Box::new(Reader(input, self.0, self.1.clone())))
    }
}

#[async_trait::async_trait]
impl GlobalIndexWriter for Writer {
    async fn write(&mut self, mut batches: ArrowRecordBatchStream, first: i64) -> Result<()> {
        let mut rows = vec![];
        while let Some(batch) = batches.try_next().await? {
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
        self.0
            .write(serde_json::to_vec(&rows).unwrap().into())
            .await
    }

    async fn finish(self: Box<Self>) -> Result<Vec<u8>> {
        Ok(vec![self.1 as u8])
    }
}

#[async_trait::async_trait]
impl GlobalIndexReader for Reader {
    async fn visit_batch_vector_search(
        &self,
        queries: &[VectorIndexQuery<'_>],
    ) -> Result<Vec<ScoredRowIds>> {
        let rows: Vec<(u64, f32)> = serde_json::from_slice(&self.0.read().await?).unwrap();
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
    let schema = Schema::builder()
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("global-index.enabled", "true")
        .option("global-index.row-count-per-shard", "2")
        .option(
            "fields.embedding.index-options",
            r#"{"metric":"inner_product"}"#,
        )
        .build()
        .unwrap();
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
    // Explicit build options override the field's JSON defaults.
    build.with_options(HashMap::from([(
        "test-linear.metric".into(),
        "cosine".into(),
    )]));
    assert!(
        matches!(build.plan().await, Err(paimon::Error::ConfigInvalid { message }) if message.contains("Unsupported metric cosine"))
    );
    build.with_options(HashMap::new());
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
    for pair in [[Some(2.), Some(8.)], [None, Some(6.)]] {
        append(pair).await;
        assert_eq!(build.execute().await.unwrap(), 1);
        assert_eq!(build.execute().await.unwrap(), 0);
    }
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
        2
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
