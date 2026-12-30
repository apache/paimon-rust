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
use paimon::io::{FileRead, InputFile};
use paimon::spec::{ArrayType, DataField, DataType, FloatType, IndexFileMeta, Schema, TableSchema};
use paimon::table::{ArrowRecordBatchStream, CommitMessage, Table, TableCommit};
use paimon::vector_index::{
    register_vector_index, GlobalIndexFileWriter, GlobalIndexReader, GlobalIndexWriter,
    GlobalIndexerFactory, MetricType, ResultEntry, VectorGlobalIndexer,
};
use paimon::vector_search::{ScoredRowIds, VectorSearch};
use paimon::Result;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

// One-dimensional exact search with a provider-owned file format.
struct Linear {
    name: &'static str,
    beam: AtomicUsize,
    searches: Arc<AtomicUsize>,
    read_indexers: Arc<AtomicUsize>,
}

impl Linear {
    fn new(name: &'static str) -> Arc<Self> {
        Arc::new(Self {
            name,
            beam: AtomicUsize::default(),
            searches: Arc::default(),
            read_indexers: Arc::default(),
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
        if let Some(value) = options.get(&format!("{}.beam", self.name)) {
            self.beam.store(value.parse().unwrap(), Ordering::Relaxed);
        }
        let metric = match options
            .get(&format!("{}.metric", self.name))
            .map(String::as_str)
        {
            Some("l2") => MetricType::L2,
            None => panic!("missing default metric"),
            Some("inner_product") => MetricType::InnerProduct,
            Some(other) => {
                return Err(paimon::Error::ConfigInvalid {
                    message: format!("Unsupported metric {other}"),
                })
            }
        };
        Ok(Box::new(LinearIndex {
            metric,
            searches: self.searches.clone(),
            read_indexers: self.read_indexers.clone(),
            fail: options.get("test-linear.fail").cloned(),
        }))
    }
}

struct LinearIndex {
    metric: MetricType,
    searches: Arc<AtomicUsize>,
    read_indexers: Arc<AtomicUsize>,
    fail: Option<String>,
}
struct Writer<'a> {
    files: &'a mut dyn GlobalIndexFileWriter,
    metric: MetricType,
    fail: Option<String>,
    results: Vec<ResultEntry>,
}
struct Reader(Vec<InputFile>, MetricType, Arc<AtomicUsize>);

#[async_trait::async_trait]
impl VectorGlobalIndexer for LinearIndex {
    async fn for_read(&mut self, inputs: &[InputFile], files: &[&IndexFileMeta]) -> Result<()> {
        self.read_indexers.fetch_add(1, Ordering::Relaxed);
        assert!(!files.is_empty());
        assert_eq!(inputs.len(), files.len());
        for (input, file) in inputs.iter().zip(files) {
            let header = input.reader().await?.read(0..1).await?;
            let meta = file
                .global_index_meta
                .as_ref()
                .unwrap()
                .index_meta
                .as_ref()
                .unwrap();
            assert_eq!(meta[0] as usize, files.len());
            assert!(file.file_size > 0);
            assert_eq!(file.row_count, 2);
            self.metric = MetricType::from_code(header[0] as u32).unwrap();
        }
        Ok(())
    }

    fn metric(&self) -> MetricType {
        self.metric
    }
    fn create_writer<'a>(
        &self,
        files: &'a mut dyn GlobalIndexFileWriter,
    ) -> Result<Box<dyn GlobalIndexWriter + 'a>> {
        Ok(Box::new(Writer {
            files,
            metric: self.metric,
            fail: self.fail.clone(),
            results: vec![],
        }))
    }
    fn create_reader(
        &self,
        files: Vec<InputFile>,
        total_row_count: i64,
    ) -> Result<Box<dyn GlobalIndexReader>> {
        assert_eq!(total_row_count, 2);
        Ok(Box::new(Reader(files, self.metric, self.searches.clone())))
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
            if self.fail.as_deref() != Some("stat") || self.results.is_empty() {
                let mut bytes = vec![self.metric as u8];
                serde_json::to_writer(&mut bytes, row).unwrap();
                output.write(bytes.into()).await?;
            }
            self.results.push(ResultEntry {
                file_path: output.location().into(),
                row_count: count,
                meta: Some(vec![rows.len() as u8]),
            });
        }
        Ok(())
    }

    async fn finish(mut self: Box<Self>) -> Result<Vec<ResultEntry>> {
        match self.fail.as_deref() {
            Some("finish") => {
                return Err(paimon::Error::ConfigInvalid {
                    message: "finish failed".into(),
                })
            }
            Some("duplicate") => self.results[1].file_path = self.results[0].file_path.clone(),
            Some("missing") => self.results.truncate(1),
            Some("stat") | None => {}
            Some(path) => self.results[1].file_path = path.into(),
        }
        Ok(self.results)
    }
}

#[async_trait::async_trait]
impl GlobalIndexReader for Reader {
    async fn visit_batch_vector_search(
        &self,
        queries: &[VectorSearch],
    ) -> Result<Vec<ScoredRowIds>> {
        let mut rows: Vec<(u64, f32)> = vec![];
        for file in &self.0 {
            rows.push(serde_json::from_slice(&file.read().await?[1..]).unwrap());
        }
        self.2.fetch_add(1, Ordering::Relaxed);
        Ok(queries
            .iter()
            .map(|q| {
                let (ids, scores) = rows
                    .iter()
                    .filter(|(id, _)| {
                        q.effective_include_row_ids()
                            .is_none_or(|filter| filter.contains(*id))
                    })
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
    for name in [
        "btree",
        "ivf-flat",
        "diskann",
        "full-text",
        "hash",
        "deletion-vectors",
        "deletion_vectors",
    ] {
        assert!(register_vector_index(Linear::new(name)).is_err());
    }
}

fn vector_schema() -> paimon::spec::SchemaBuilder {
    Schema::builder()
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("global-index.enabled", "true")
        .option("global-index.row-count-per-shard", "2")
}

async fn metric_table(path: &str, batches: usize) -> Table {
    let schema = vector_schema().build().unwrap();
    let (io, table) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    for _ in 0..batches {
        append_metric_batch(&table).await;
    }
    table
}

async fn append_metric_batch(table: &Table) {
    let array =
        ListArray::from_iter_primitive::<Float32Type, _, _>([2., 8.].map(|v| Some(vec![Some(v)])));
    let batch =
        RecordBatch::try_from_iter([("embedding", Arc::new(array) as arrow_array::ArrayRef)])
            .unwrap();
    write_batch(table, &batch).await;
}

fn metric_builder<'a>(
    table: &'a Table,
    kind: &str,
    metric: &str,
) -> paimon::table::GlobalIndexBuildBuilder<'a> {
    let mut builder = table.new_global_index_build_builder();
    let mut opts = HashMap::from([(format!("{kind}.metric"), metric.into())]);
    if kind.starts_with("ivf-") {
        opts.insert(format!("{kind}.dimension"), "1".into());
        opts.insert(format!("{kind}.nlist"), "1".into());
    }
    builder
        .with_index_type(kind)
        .with_index_column("embedding")
        .with_options(opts);
    builder
}

#[tokio::test]
async fn reject_conflicting_metrics_across_index_types() {
    register_vector_index(Linear::new("linear-a")).unwrap();
    register_vector_index(Linear::new("linear-b")).unwrap();
    for (first, second) in [
        ("linear-a", "linear-b"),
        ("linear-a", "ivf-flat"),
        ("ivf-flat", "linear-b"),
        ("ivf-flat", "ivf-sq"),
    ] {
        let path = format!("memory:/metrics-{first}-{second}");
        let table = metric_table(&path, 1).await;
        let build = |kind: &str, metric: &str| metric_builder(&table, kind, metric);
        let snapshots = table.snapshot_manager();
        let initial = snapshots.get_latest_snapshot_id().await.unwrap();
        let mut messages = build(first, "inner_product").build().await.unwrap();
        messages.extend(build(second, "l2").build().await.unwrap());
        let commit = TableCommit::new(table.clone(), "mixed".into());
        let transported = round_trip(&messages);
        for batch in [messages.clone(), transported] {
            let error = commit.commit(batch).await.unwrap_err();
            assert!(error.to_string().contains("different metrics"), "{error}");
        }
        assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), initial);
        commit.abort(&messages).await.unwrap();

        // Both builds planned against the same empty index manifest.
        let first_build = build(first, "inner_product").build().await.unwrap();
        let stale = build(second, "l2").build().await.unwrap();
        commit.commit(first_build).await.unwrap();
        let after_first = snapshots.get_latest_snapshot_id().await.unwrap();
        let later = TableCommit::new(table.clone(), "later".into());
        let error = later.commit(round_trip(&stale)).await.unwrap_err();
        assert!(
            matches!(error, paimon::Error::CommitConflict { .. }),
            "{error}"
        );
        assert_eq!(
            snapshots.get_latest_snapshot_id().await.unwrap(),
            after_first
        );
        later.abort(&stale).await.unwrap();
        let mut query = table.new_vector_search_builder();
        query
            .with_vector_column("embedding")
            .with_query_vector(vec![1.])
            .with_limit(2);
        assert_eq!(
            query.execute().await.unwrap().row_ids().unwrap().row_ids,
            vec![1, 0]
        );

        table
            .new_global_index_drop_builder()
            .with_index_type(first)
            .with_index_column("embedding")
            .execute()
            .await
            .unwrap();
        let mut compatible = build(first, "inner_product").build().await.unwrap();
        compatible.extend(build(second, "inner_product").build().await.unwrap());
        TableCommit::new(table.clone(), "compatible".into())
            .commit(round_trip(&compatible))
            .await
            .unwrap();
        table
            .new_global_index_drop_builder()
            .with_index_column("embedding")
            .with_index_type(second)
            .execute()
            .await
            .unwrap();
        let before = snapshots.get_latest_snapshot_id().await.unwrap();
        let error = build(second, "l2").execute().await.unwrap_err();
        assert!(
            error.to_string().contains("Cannot change the metric"),
            "{error}"
        );
        assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), before);
        assert_eq!(
            query.execute().await.unwrap().row_ids().unwrap().row_ids,
            vec![1, 0]
        );
        build(second, "inner_product").execute().await.unwrap();
        assert_eq!(
            query.execute().await.unwrap().row_ids().unwrap().row_ids,
            vec![1, 0]
        );
    }
}

#[tokio::test]
async fn commit_shards_across_unrelated_index_changes() {
    register_vector_index(Linear::new("linear-shards")).unwrap();
    let path = "memory:/independent_indexes";
    let schema = vector_schema()
        .column(
            "other",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .build()
        .unwrap();
    let (io, table) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    let vectors = Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(
        [1., 2.].map(|v| Some(vec![Some(v)])),
    )) as arrow_array::ArrayRef;
    let batch =
        RecordBatch::try_from_iter([("embedding", vectors.clone()), ("other", vectors)]).unwrap();
    write_batch(&table, &batch).await;
    write_batch(&table, &batch).await;
    let build_ivf = |column: &str| {
        let mut builder = table.new_global_index_build_builder();
        builder
            .with_index_column(column)
            .with_index_type("ivf-flat")
            .with_options(HashMap::from([
                ("ivf-flat.dimension".into(), "1".into()),
                ("ivf-flat.nlist".into(), "1".into()),
                ("ivf-flat.metric".into(), "inner_product".into()),
            ]));
        async move { builder.execute().await }
    };
    build_ivf("embedding").await.unwrap();
    let messages = table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("linear-shards")
        .build()
        .await
        .unwrap();
    assert_eq!(messages.len(), 2);
    build_ivf("other").await.unwrap();
    for (i, message) in round_trip(&messages).into_iter().enumerate() {
        TableCommit::new(table.clone(), format!("shard-{i}"))
            .commit(vec![message])
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn custom_index_build_search_and_drop() {
    let provider = Linear::new("test-linear");
    register_vector_index(provider.clone()).unwrap();
    let error = register_vector_index(Linear::new("test-linear")).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Vector index already registered: test-linear"),
        "{error}"
    );
    let configured = vector_schema()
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

    let schema = vector_schema().build().unwrap();
    let path = "memory:/custom_vector";
    let (io, table) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    let prepared = prepare_custom_index(&table, &io, path).await;
    commit_multi_file_shard(&table, prepared).await;
    check_external_index(&table, &provider).await;
    check_incremental_search(&table, &provider).await;
}

async fn append_pair(table: &Table, pair: [Option<f32>; 2]) {
    let array =
        ListArray::from_iter_primitive::<Float32Type, _, _>(pair.map(|v| v.map(|x| vec![Some(x)])));
    let batch =
        RecordBatch::try_from_iter([("embedding", Arc::new(array) as arrow_array::ArrayRef)])
            .unwrap();
    write_batch(table, &batch).await;
}

async fn prepare_custom_index(
    table: &Table,
    io: &paimon::io::FileIO,
    path: &str,
) -> Vec<CommitMessage> {
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_type("test-linear")
        .with_index_column("embedding");
    build.with_options(HashMap::from([("sharding".into(), "centroid".into())]));
    assert!(build.plan().await.is_err());
    append_pair(table, [Some(2.), Some(8.)]).await;
    let unrelated = format!("{path}/other.index");
    io.new_output(&unrelated)
        .unwrap()
        .write("old".into())
        .await
        .unwrap();
    for (failure, expected) in [
        ("finish", "finish failed"),
        ("stat", "Failed to get file status"),
        ("duplicate", "one result per allocated"),
        ("missing", "one result per allocated"),
        (unrelated.as_str(), "one result per allocated"),
    ] {
        build.with_options(HashMap::from([("test-linear.fail".into(), failure.into())]));
        assert!(build
            .execute()
            .await
            .unwrap_err()
            .to_string()
            .contains(expected));
        assert!(io
            .list_status(&format!("{path}/index"))
            .await
            .unwrap()
            .is_empty());
        assert!(io.exists(&unrelated).await.unwrap());
    }
    build.with_options(HashMap::new());
    // A transported shard keeps the planned provider and options.
    let shards = build.plan().await.unwrap().shards();
    assert_eq!(shards.len(), 1);
    let mut task = serde_json::to_value(&shards[0]).unwrap();
    let shard = serde_json::from_value(task.clone()).unwrap();
    task["context"]["index_type"] = "missing-provider".into();
    let missing = serde_json::from_value(task).unwrap();
    let error = build.build_shard(&missing).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Unsupported global index build shard type: missing-provider"),
        "{error}"
    );
    let prepared = table
        .new_global_index_build_builder()
        .with_index_type("ivf-flat")
        .with_options(HashMap::from([(
            "test-linear.fail".into(),
            "finish".into(),
        )]))
        .build_shard(&shard)
        .await
        .unwrap();
    let mut duplicate = prepared.clone();
    duplicate.extend(build.build().await.unwrap());
    assert!(TableCommit::new(table.clone(), "duplicate".into())
        .commit(duplicate)
        .await
        .unwrap_err()
        .to_string()
        .contains("Multiple tasks"));
    prepared
}

async fn check_external_index(table: &Table, provider: &Linear) {
    // Simulate a second provider whose factory is absent in the dropping process.
    register_vector_index(Linear::new("linear-staging")).unwrap();
    let mut external = table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("linear-staging")
        .build()
        .await
        .unwrap();
    for file in &mut external[0].new_index_files {
        file.index_type = "external-index".into();
    }
    TableCommit::new(table.clone(), "external".into())
        .commit(external)
        .await
        .unwrap();
    append_pair(table, [None, Some(6.)]).await;
    let mut mixed = table.new_vector_search_builder();
    mixed
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(4)
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "full".into(),
        )]));
    let plan = mixed.new_scan().unwrap().plan().await.unwrap();
    let (raw, indexes) = plan.splits().split_last().unwrap();
    assert!(
        matches!(raw, paimon::table::SearchScanSplit::Raw { index_type: Some(kind), .. } if kind == "external-index")
    );
    assert_eq!(indexes.len(), 2);
    for split in indexes {
        let paimon::table::SearchScanSplit::Index { index_files, .. } = split else {
            panic!("expected an index split")
        };
        assert_eq!(index_files.len(), 2);
        assert_eq!(index_files[0].index_type, index_files[1].index_type);
    }
    let reader = mixed.new_read().unwrap();
    let error = reader.read(plan.clone()).await.err().unwrap();
    assert!(
        error
            .to_string()
            .contains("Unsupported vector index type for embedding: external-index"),
        "{error}"
    );
    let mut drop = table.new_global_index_drop_builder();
    drop.with_index_column("embedding")
        .with_index_type(" External-Index ");
    assert_eq!(drop.with_dry_run(true).execute().await.unwrap(), 2);
    assert_eq!(drop.with_dry_run(false).execute().await.unwrap(), 2);
    assert_eq!(drop.execute().await.unwrap(), 0);

    // Read the pinned plan after the worker loads the missing provider.
    let external = Linear::new("external-index");
    register_vector_index(external.clone()).unwrap();
    mixed.with_options(HashMap::from([
        ("external-index.metric".into(), "l2".into()),
        ("test-linear.metric".into(), "inner_product".into()),
    ]));
    let error = mixed
        .new_read()
        .unwrap()
        .read(plan.clone())
        .await
        .err()
        .unwrap();
    assert!(
        error
            .to_string()
            .contains("Conflicting query vector metrics"),
        "{error}"
    );
    let hits = reader.read(plan).await.unwrap();
    assert_eq!(hits.row_ids().unwrap().row_ids, vec![1, 3, 0]);
    assert_eq!(external.searches.load(Ordering::Relaxed), 1);
    assert_eq!(provider.searches.load(Ordering::Relaxed), 1);
}

async fn check_incremental_search(table: &Table, provider: &Linear) {
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_type("test-linear")
        .with_index_column("embedding");
    assert_eq!(build.execute().await.unwrap(), 1);
    let reads = provider.read_indexers.load(Ordering::Relaxed);
    build.with_options(HashMap::from([("test-linear.metric".into(), "l2".into())]));
    assert_eq!(build.execute().await.unwrap(), 0);
    assert_eq!(provider.read_indexers.load(Ordering::Relaxed), reads);

    append_pair(table, [Some(9.), Some(4.)]).await; // Leave the tail for full-mode scoring.
    let snapshots = table.snapshot_manager();
    let before = snapshots.get_latest_snapshot_id().await.unwrap();
    assert!(build
        .execute()
        .await
        .unwrap_err()
        .to_string()
        .contains("Cannot change the metric"));
    assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), before);
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2);
    let hits = search.execute().await.unwrap();
    assert_eq!(hits.row_ids().unwrap().row_ids, vec![1, 3]);
    assert_eq!(provider.searches.load(Ordering::Relaxed), 3);
    search.with_include_row_ids([0, 3].into_iter().collect());
    let hits = search.execute().await.unwrap();
    assert_eq!(hits.row_ids().unwrap().row_ids, vec![3, 0]);
    // Both queries share a filter that excludes the highest inner product.
    let filtered = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.], vec![-1.]])
        .with_include_row_ids([0, 3].into_iter().collect())
        .with_limit(1)
        .execute()
        .await
        .unwrap();
    assert_eq!(filtered[0].row_ids().unwrap().row_ids, vec![3]);
    assert_eq!(filtered[1].row_ids().unwrap().row_ids, vec![0]);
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

    append_pair(table, [Some(3.), Some(7.)]).await;
    // Only the unindexed tail passes the filter. Use the persisted L2 metric.
    let searches = provider.searches.load(Ordering::Relaxed);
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
    assert_eq!(provider.searches.load(Ordering::Relaxed), searches);
}

fn round_trip(messages: &[CommitMessage]) -> Vec<CommitMessage> {
    messages
        .iter()
        .map(|message| {
            CommitMessage::deserialize(
                paimon::table::COMMIT_MESSAGE_SERIALIZER_VERSION,
                &message.serialize().unwrap(),
            )
            .unwrap()
        })
        .collect()
}

async fn commit_multi_file_shard(table: &Table, prepared: Vec<CommitMessage>) {
    assert_eq!(prepared.len(), 1);
    assert_eq!(prepared[0].new_index_files.len(), 2);
    let commit = |user: &str| TableCommit::new(table.clone(), user.to_owned());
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
        .contains("Incomplete vector shard"));
    let mut incomplete = round_trip(&prepared);
    incomplete[0].new_index_files.pop();
    assert!(commit("missing")
        .commit(incomplete)
        .await
        .unwrap_err()
        .to_string()
        .contains("Incomplete vector shard"));
    let mut ordinal = round_trip(&prepared);
    ordinal[0].new_index_files[1].global_index_meta =
        ordinal[0].new_index_files[0].global_index_meta.clone();
    assert!(commit("ordinal")
        .commit(ordinal)
        .await
        .unwrap_err()
        .to_string()
        .contains("invalid ordinal"));
    let mut duplicate = round_trip(&prepared);
    duplicate[0].new_index_files[1] = duplicate[0].new_index_files[0].clone();
    assert!(commit("duplicate")
        .commit(duplicate)
        .await
        .unwrap_err()
        .to_string()
        .contains("Duplicate vector shard"));
    let restored = round_trip(&prepared);
    commit("build").commit(restored).await.unwrap();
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

#[tokio::test]
async fn centroid_bitmap_does_not_bypass_overlapping_range_filter() {
    use paimon::spec::{Datum, IntType, PredicateBuilder};
    let provider = Linear::new("linear-filter");
    register_vector_index(provider.clone()).unwrap();
    for kind in ["ivf-sq", "linear-filter"] {
        let path = "memory:/overlapping_filter";
        let schema = vector_schema()
            .column("status", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let (io, table) = memory_table(path, TableSchema::new(0, &schema));
        setup_dirs(&io, path).await;
        persist_table_schema(&io, path, table.schema()).await;
        let vectors = ListArray::from_iter_primitive::<Float32Type, _, _>(
            [2., 8.].map(|v| Some(vec![Some(v)])),
        );
        let batch = RecordBatch::try_from_iter([
            ("embedding", Arc::new(vectors) as arrow_array::ArrayRef),
            (
                "status",
                Arc::new(arrow_array::Int32Array::from(vec![1, 0])) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        write_batch(&table, &batch).await;
        table
            .new_global_index_build_builder()
            .with_index_column("embedding")
            .with_index_type("ivf-flat")
            .with_options(HashMap::from([
                ("ivf-flat.sharding".into(), "centroid".into()),
                ("ivf-flat.centroid.nlist".into(), "1".into()),
                ("ivf-flat.nlist".into(), "1".into()),
                ("ivf-flat.dimension".into(), "1".into()),
                ("ivf-flat.metric".into(), "inner_product".into()),
                ("extra_fields".into(), r#"{"status":"bitmap"}"#.into()),
            ]))
            .execute()
            .await
            .unwrap();
        metric_builder(&table, kind, "inner_product")
            .execute()
            .await
            .unwrap();
        let mut query = table.new_vector_search_builder();
        query
            .with_vector_column("embedding")
            .with_query_vector(vec![1.])
            .with_limit(1)
            .with_filter(
                PredicateBuilder::new(table.schema().fields())
                    .equal("status", Datum::Int(1))
                    .unwrap(),
            );
        // Row 1 scores higher but fails the filter, with or without a standalone bitmap.
        for with_bitmap in [false, true] {
            if with_bitmap {
                table
                    .new_global_index_build_builder()
                    .with_index_column("status")
                    .with_index_type("bitmap")
                    .execute()
                    .await
                    .unwrap();
            }
            assert_eq!(
                query.execute().await.unwrap().row_ids().unwrap().row_ids,
                vec![0]
            );
        }
    }
    assert_eq!(provider.searches.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn reject_mixed_metrics_between_shards_of_one_type() {
    register_vector_index(Linear::new("linear-metric")).unwrap();
    for kind in ["linear-metric", "ivf-flat"] {
        let path = format!("memory:/shard-metrics-{kind}");
        let table = metric_table(&path, 2).await;
        let build = |metric: &str| metric_builder(&table, kind, metric);
        let plan = build("inner_product").plan().await.unwrap();
        let builder = build("l2");
        let other = builder.plan().await.unwrap();
        let mut first = builder.build_shard(&plan.shards()[0]).await.unwrap();
        if kind == "linear-metric" {
            // JSON serializers may escape slashes in base64 provider metadata.
            for file in &mut first[0].new_index_files {
                file.global_index_meta.as_mut().unwrap().index_meta =
                    Some(br#"{"metric":"IP","providerMeta":"Av\/\/"}"#.to_vec());
            }
        }
        let second = builder.build_shard(&plan.shards()[1]).await.unwrap();
        let wrong = builder.build_shard(&other.shards()[1]).await.unwrap();
        let snapshots = table.snapshot_manager();
        let before = snapshots.get_latest_snapshot_id().await.unwrap();
        let commit = |user: &str| TableCommit::new(table.clone(), user.into());
        let mixed = [first.clone(), wrong.clone()].concat();
        let error = commit("combined")
            .commit(round_trip(&mixed))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("different metrics"), "{error}");
        assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), before);
        let mut legacy = mixed;
        for file in legacy.iter_mut().flat_map(|m| &mut m.new_index_files) {
            file.global_index_meta.as_mut().unwrap().index_meta = None;
        }
        let error = commit("legacy")
            .commit(round_trip(&legacy))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("unknown metrics"), "{error}");
        commit("first").commit(round_trip(&first)).await.unwrap();
        let after = snapshots.get_latest_snapshot_id().await.unwrap();
        let error = commit("stale")
            .commit(round_trip(&wrong))
            .await
            .unwrap_err();
        assert!(
            matches!(error, paimon::Error::CommitConflict { .. }),
            "{error}"
        );
        assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), after);
        let error = builder
            .plan()
            .await
            .expect_err("incompatible incremental build");
        assert!(
            error.to_string().contains("Cannot change the metric"),
            "{error}"
        );
        commit("second").commit(round_trip(&second)).await.unwrap();
        let mut query = table.new_vector_search_builder();
        query
            .with_vector_column("embedding")
            .with_query_vector(vec![1.])
            .with_limit(4);
        assert_eq!(
            query.execute().await.unwrap().row_ids().unwrap().row_ids,
            vec![1, 3, 0, 2]
        );
    }
}

#[tokio::test]
async fn check_metrics_against_surviving_shards_on_every_snapshot() {
    use paimon::spec::DataEvolutionIndexSourceMeta;
    let table = metric_table("memory:/surviving-metrics", 2).await;
    let ip = metric_builder(&table, "ivf-flat", "inner_product");
    let l2 = metric_builder(&table, "ivf-flat", "l2");
    let mut first = ip.build().await.unwrap();
    let mut replacement = l2.build().await.unwrap();
    let mut tail = replacement[1].clone();
    first.truncate(1);
    first[0].new_index_files[0]
        .global_index_meta
        .as_mut()
        .unwrap()
        .index_meta = Some(br#"{"metric":"INNER_PRODUCT"}"#.to_vec());
    let commit = |user: &str| TableCommit::new(table.clone(), user.into());
    commit("first").commit(first.clone()).await.unwrap();
    let snapshots = table.snapshot_manager();
    let baseline = snapshots.get_latest_snapshot_id().await.unwrap().unwrap();
    let mut legacy = tail.clone();
    legacy.new_index_files[0]
        .global_index_meta
        .as_mut()
        .unwrap()
        .index_meta = None;
    let error = commit("legacy")
        .commit(round_trip(&[legacy]))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("Replan the index build"),
        "{error}"
    );
    let source = DataEvolutionIndexSourceMeta::new(baseline)
        .unwrap()
        .serialize();
    for (user, source_meta) in [
        ("current", Some(source.clone())),
        ("planned", Some(source)),
        ("untagged", None),
    ] {
        if user == "planned" {
            append_metric_batch(&table).await;
        }
        tail.new_index_files[0]
            .global_index_meta
            .as_mut()
            .unwrap()
            .source_meta = source_meta;
        let before = snapshots.get_latest_snapshot_id().await.unwrap();
        let error = commit(user)
            .commit(round_trip(&[tail.clone()]))
            .await
            .unwrap_err();
        assert!(
            matches!(error, paimon::Error::CommitConflict { .. }),
            "{error}"
        );
        assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), before);
    }
    assert!(!ip.plan().await.unwrap().shards().is_empty());
    replacement[0].deleted_index_files = first.remove(0).new_index_files;
    commit("replace")
        .commit(round_trip(&replacement))
        .await
        .unwrap();
    assert!(l2.plan().await.is_ok());
}

#[tokio::test]
async fn recover_legacy_range_shards_without_manifest_metrics() {
    let table = metric_table("memory:/legacy-shards", 3).await;
    let build = |metric| metric_builder(&table, "ivf-flat", metric);
    let legacy = |mut messages: Vec<CommitMessage>| {
        for file in messages.iter_mut().flat_map(|m| &mut m.new_index_files) {
            file.global_index_meta.as_mut().unwrap().index_meta = Some(b"{}".to_vec());
        }
        messages[0].new_index_files[0].index_type = "Ivf-Flat".into();
        round_trip(&messages)
    };
    let mut shards = legacy(build("inner_product").build().await.unwrap());
    let mut other = legacy(build("l2").build().await.unwrap());
    let commit = TableCommit::new(table.clone(), "legacy".into());
    let error = commit
        .commit(vec![shards[0].clone(), other.remove(1)])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("different metrics"), "{error}");
    let tail = shards.split_off(2);
    let checkpoints = vec![(1, shards), (2, tail)];
    assert_eq!(
        commit.filter_and_commit(checkpoints.clone()).await.unwrap(),
        2
    );
    assert_eq!(commit.filter_and_commit(checkpoints).await.unwrap(), 0);
    assert!(build("inner_product")
        .plan()
        .await
        .unwrap()
        .shards()
        .is_empty());
}

#[tokio::test]
async fn external_scalar_shards_do_not_require_vector_metrics() {
    use paimon::spec::IntType;
    let path = "memory:/external-scalar";
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("global-index.enabled", "true")
        .option("global-index.row-count-per-shard", "2")
        .build()
        .unwrap();
    let (io, table) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    let batch = RecordBatch::try_from_iter([(
        "id",
        Arc::new(arrow_array::Int32Array::from(vec![1, 2])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    for _ in 0..3 {
        write_batch(&table, &batch).await;
    }
    let mut messages = Vec::new();
    for start in [0, 2, 4] {
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_column("id").with_index_type("btree");
        let mut message = builder.build().await.unwrap().remove(0);
        let file = &mut message.new_index_files[0];
        file.index_type = "external-scalar".into();
        let meta = file.global_index_meta.as_mut().unwrap();
        meta.row_range_start = start;
        meta.row_range_end = start + 1;
        meta.index_meta = None;
        messages.push(message);
    }
    let tail = messages.split_off(2);
    TableCommit::new(table.clone(), "first".into())
        .commit(round_trip(&messages))
        .await
        .unwrap();
    TableCommit::new(table, "tail".into())
        .commit(round_trip(&tail))
        .await
        .unwrap();
}

#[tokio::test]
async fn full_search_uses_persisted_metric_outside_indexed_range() {
    use paimon::table::{SearchScanSplit, VectorScanPlan};

    register_vector_index(Linear::new("linear-tail")).unwrap();
    for kind in ["ivf-flat", "linear-tail"] {
        let table = metric_table(&format!("memory:/tail-{kind}"), 1).await;
        metric_builder(&table, kind, "l2").execute().await.unwrap();
        append_metric_batch(&table).await;
        let search = || {
            let mut builder = table.new_vector_search_builder();
            builder
                .with_vector_column("embedding")
                .with_query_vector(vec![1.])
                .with_limit(2)
                .with_options(HashMap::from([(
                    "vector-index.search-mode".into(),
                    "full".into(),
                )]));
            builder
        };
        let ids = search()
            .with_include_row_ids([2, 3].into_iter().collect())
            .execute()
            .await
            .unwrap();
        let range = search()
            .with_row_range(paimon::table::RowRange::new(2, 3))
            .execute()
            .await
            .unwrap();
        let expected = ids.row_ids().unwrap();
        let actual = range.row_ids().unwrap();
        assert_eq!(expected.row_ids, vec![2, 3]);
        assert_eq!(expected.scores, vec![0.5, 0.02]);
        assert_eq!(actual.row_ids, expected.row_ids, "{kind}");
        assert_eq!(actual.scores, expected.scores, "{kind}");

        // A worker can receive just the unindexed tail.
        let plan = search().new_scan().unwrap().plan().await.unwrap();
        let raw = plan
            .splits()
            .iter()
            .filter(|split| matches!(split, SearchScanSplit::Raw { .. }))
            .cloned()
            .collect();
        let worker = VectorScanPlan::new(plan.snapshot().cloned(), raw).unwrap();
        let wire = serde_json::to_vec(&worker).unwrap();
        // The worker must use the plan snapshot even after the index is dropped.
        table
            .new_global_index_drop_builder()
            .with_index_column("embedding")
            .with_index_type(kind)
            .execute()
            .await
            .unwrap();
        let result = search()
            .new_read()
            .unwrap()
            .read(serde_json::from_slice(&wire).unwrap())
            .await
            .unwrap();
        let hits = result.row_ids().unwrap();
        assert_eq!(hits.row_ids, expected.row_ids, "{kind}");
        assert_eq!(hits.scores, expected.scores, "{kind}");

        let error = search()
            .with_options(HashMap::from([("metric".into(), "inner_product".into())]))
            .new_read()
            .unwrap()
            .read(worker)
            .await
            .err()
            .unwrap();
        assert!(
            error.to_string().contains("does not match index metric"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn query_options_override_provider_field_defaults() {
    let provider = Linear::new("linear-beam");
    register_vector_index(provider.clone()).unwrap();
    let path = "memory:/provider-options";
    let schema = vector_schema()
        .option("fields.embedding.index-options", r#"{"beam":3}"#)
        .build()
        .unwrap();
    let (io, table) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    append_metric_batch(&table).await;
    metric_builder(&table, "linear-beam", "inner_product")
        .execute()
        .await
        .unwrap();
    assert_eq!(provider.beam.load(Ordering::Relaxed), 3);
    table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(1)
        .with_options(HashMap::from([("linear-beam.beam".into(), "88".into())]))
        .execute()
        .await
        .unwrap();
    assert_eq!(provider.beam.load(Ordering::Relaxed), 88);
}

#[tokio::test]
async fn raw_partition_uses_snapshot_metric() {
    use paimon::spec::{Datum, IntType, PredicateBuilder};
    register_vector_index(Linear::new("linear-partition")).unwrap();
    let path = "memory:/raw-partition";
    let schema = vector_schema()
        .column("pt", DataType::Int(IntType::new()))
        .partition_keys(["pt"])
        .build()
        .unwrap();
    let (io, table) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    for pt in [1, 2] {
        let array = ListArray::from_iter_primitive::<Float32Type, _, _>(
            [2., 8.].map(|v| Some(vec![Some(v)])),
        );
        let batch = RecordBatch::try_from_iter([
            ("embedding", Arc::new(array) as arrow_array::ArrayRef),
            ("pt", Arc::new(arrow_array::Int32Array::from(vec![pt; 2]))),
        ])
        .unwrap();
        write_batch(&table, &batch).await;
        if pt == 1 {
            metric_builder(&table, "linear-partition", "inner_product")
                .execute()
                .await
                .unwrap();
        }
    }
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2)
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "full".into(),
        )]))
        .with_filter(
            PredicateBuilder::new(table.schema().fields())
                .equal("pt", Datum::Int(2))
                .unwrap(),
        );
    let result = search.execute().await.unwrap();
    let hits = result.row_ids().unwrap();
    assert_eq!(hits.row_ids, vec![3, 2]);
    assert_eq!(hits.scores, vec![8., 2.]);
}

#[tokio::test]
async fn reject_incomplete_vector_shard_before_opening_provider() {
    use paimon::table::{SearchScanSplit, VectorScanPlan};

    let provider = Linear::new("linear-incomplete");
    register_vector_index(provider.clone()).unwrap();
    let table = metric_table("memory:/incomplete-read", 1).await;
    metric_builder(&table, provider.name, "l2")
        .execute()
        .await
        .unwrap();

    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2);
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let reader = search.new_read().unwrap();
    let mut split = plan.splits()[0].clone();
    let SearchScanSplit::Index { index_files, .. } = &mut split else {
        panic!("expected an index split");
    };
    assert_eq!(index_files.len(), 2);
    index_files.pop();
    let partial = VectorScanPlan::new(plan.snapshot().cloned(), vec![split]).unwrap();
    let error = reader.read(partial).await.err().unwrap();
    assert!(
        error.to_string().contains("Incomplete vector shard"),
        "{error}"
    );
    assert_eq!(provider.read_indexers.load(Ordering::Relaxed), 0);
    assert_eq!(
        reader.read(plan).await.unwrap().row_ids().unwrap().row_ids,
        [0, 1]
    );
}
