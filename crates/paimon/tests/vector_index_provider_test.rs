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
use paimon::spec::{ArrayType, DataType, FloatType, Schema, TableSchema};
use paimon::table::ArrowRecordBatchStream;
use paimon::vector_index::{
    register_vector_index, MetricType, VectorIndexProvider, VectorIndexQuery,
};
use paimon::vector_search::ScoredRowIds;
use paimon::Result;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

// One-dimensional exact inner product with a provider-owned file format.
struct Linear {
    name: &'static str,
    searches: AtomicUsize,
}

impl Linear {
    fn new(name: &'static str) -> Arc<Self> {
        Arc::new(Self {
            name,
            searches: AtomicUsize::new(0),
        })
    }
}

#[async_trait::async_trait]
impl VectorIndexProvider for Linear {
    fn identifier(&self) -> &'static str {
        self.name
    }

    fn metric(&self) -> MetricType {
        MetricType::InnerProduct
    }

    async fn build(
        &self,
        mut batches: ArrowRecordBatchStream,
        first: i64,
        _: &HashMap<String, String>,
        output: OutputFile,
    ) -> Result<()> {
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
        output
            .write(serde_json::to_vec(&rows).unwrap().into())
            .await
    }

    async fn search(
        &self,
        input: InputFile,
        queries: &[VectorIndexQuery<'_>],
        _: &HashMap<String, String>,
    ) -> Result<Vec<ScoredRowIds>> {
        let rows: Vec<(u64, f32)> = serde_json::from_slice(&input.read().await?).unwrap();
        self.searches.fetch_add(1, Ordering::Relaxed);
        Ok(queries
            .iter()
            .map(|q| {
                let (ids, scores) = rows
                    .iter()
                    .filter(|(id, _)| q.include_row_ids.is_none_or(|filter| filter.contains(*id)))
                    .map(|(id, value)| (*id, value * q.vector[0]))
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
    for (key, value) in [("sharding", "centroid"), ("test-linear.metric", "cosine")] {
        build.with_options(HashMap::from([(key.into(), value.into())]));
        assert!(build.plan().await.is_err());
    }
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
}
