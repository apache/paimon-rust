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

use arrow_array::{types::Float32Type, ListArray, RecordBatch};
use common::incremental_helpers::{memory_table, persist_table_schema, setup_dirs, write_batch};
use paimon::spec::{ArrayType, DataType, FloatType, Schema, TableSchema};
use paimon::table::{CommitMessage, SearchScanSplit, Table, TableCommit, VectorScanPlan};
use std::collections::HashMap;
use std::sync::Arc;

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

fn metric_batch() -> RecordBatch {
    let array =
        ListArray::from_iter_primitive::<Float32Type, _, _>([2., 8.].map(|v| Some(vec![Some(v)])));
    RecordBatch::try_from_iter([("embedding", Arc::new(array) as arrow_array::ArrayRef)]).unwrap()
}

async fn append_metric_batch(table: &Table) {
    write_batch(table, &metric_batch()).await;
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
    let (first, second) = ("ivf-flat", "ivf-sq");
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
    assert_metric_conflict(error);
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

fn assert_metric_conflict(error: paimon::Error) {
    assert!(
        matches!(error, paimon::Error::CommitConflict { .. })
            && error.to_string().contains("different metrics"),
        "{error}"
    );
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_legacy_builds_validate_surviving_metrics() {
    let table = metric_table("memory:/concurrent-metrics", 1).await;
    let mut ip = metric_builder(&table, "ivf-flat", "inner_product")
        .build()
        .await
        .unwrap();
    let mut l2 = metric_builder(&table, "ivf-sq", "l2")
        .build()
        .await
        .unwrap();
    for file in ip
        .iter_mut()
        .chain(&mut l2)
        .flat_map(|m| &mut m.new_index_files)
    {
        file.global_index_meta.as_mut().unwrap().index_meta = None;
    }
    let start = Arc::new(tokio::sync::Barrier::new(2));
    let submit = |user: &str, messages| {
        let commit = TableCommit::new(table.clone(), user.into());
        let start = start.clone();
        tokio::spawn(async move {
            start.wait().await;
            commit.commit(messages).await
        })
    };
    let (a, b) = tokio::join!(submit("ip", round_trip(&ip)), submit("l2", round_trip(&l2)));
    let (winner, mut replacement, error, expected) = match (a.unwrap(), b.unwrap()) {
        (Ok(_), Err(e)) => (ip, l2, e, vec![1, 0]),
        (Err(e), Ok(_)) => (l2, ip, e, vec![0, 1]),
        _ => panic!("exactly one commit should succeed"),
    };
    assert_metric_conflict(error);
    let mut query = table.new_vector_search_builder();
    query
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2);
    assert_eq!(
        query.execute().await.unwrap().row_ids().unwrap().row_ids,
        expected
    );

    // Replacing the entire index may change the metric.
    replacement[0].deleted_index_files =
        winner.into_iter().flat_map(|m| m.new_index_files).collect();
    TableCommit::new(table.clone(), "replace".into())
        .commit(replacement)
        .await
        .unwrap();
    assert_eq!(
        query.execute().await.unwrap().row_ids().unwrap().row_ids,
        vec![expected[1], expected[0]]
    );
}

#[tokio::test]
async fn reject_mixed_metrics_between_shards_of_one_type() {
    let kind = "ivf-flat";
    let path = format!("memory:/shard-metrics-{kind}");
    let table = metric_table(&path, 2).await;
    let build = |metric: &str| metric_builder(&table, kind, metric);
    let plan = build("inner_product").plan().await.unwrap();
    let builder = build("l2");
    let other = builder.plan().await.unwrap();
    let first = builder.build_shard(&plan.shards()[0]).await.unwrap();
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
    assert!(error.to_string().contains("different metrics"), "{error}");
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
    let incremental = builder.build().await.unwrap();
    assert_eq!(incremental.len(), 1);
    let retry = commit("incremental");
    assert_metric_conflict(retry.commit(round_trip(&incremental)).await.unwrap_err());
    assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), after);
    retry.abort(&incremental).await.unwrap();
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

#[tokio::test]
async fn recover_legacy_range_shards_without_manifest_metrics() {
    let table = metric_table("memory:/legacy-shards", 3).await;
    let build = |metric| metric_builder(&table, "ivf-flat", metric);
    let legacy = |mut messages: Vec<CommitMessage>| {
        for file in messages.iter_mut().flat_map(|m| &mut m.new_index_files) {
            file.global_index_meta.as_mut().unwrap().index_meta = Some(b"{}".to_vec());
            file.index_type = "Ivf-Flat".into();
        }
        round_trip(&messages)
    };
    let mut shards = legacy(build("inner_product").build().await.unwrap());
    let mut other = legacy(build("l2").build().await.unwrap());
    let commit = TableCommit::new(table.clone(), "legacy".into());
    let tail = shards.split_off(1);

    // A conflict in checkpoint 2 must not prevent checkpoint 1 from committing.
    let mixed = vec![tail[0].clone(), other.remove(2)];
    let error = commit
        .filter_and_commit(vec![(1, shards.clone()), (2, mixed)])
        .await
        .unwrap_err();
    let checkpoints = vec![(1, shards), (2, tail)];
    assert!(error.to_string().contains("different metrics"), "{error}");
    assert_eq!(
        commit.filter_and_commit(checkpoints.clone()).await.unwrap(),
        1
    );
    assert_eq!(commit.filter_and_commit(checkpoints).await.unwrap(), 0);
    let added = metric_builder(&table, "ivf-sq", "l2")
        .build()
        .await
        .unwrap();
    let later = TableCommit::new(table.clone(), "later".into());
    assert_metric_conflict(later.commit(round_trip(&added)).await.unwrap_err());
    later.abort(&added).await.unwrap();
    assert!(build("inner_product")
        .plan()
        .await
        .unwrap()
        .shards()
        .is_empty());
}

#[tokio::test]
async fn mixed_case_vector_types_in_manifest_and_transported_plan() {
    use paimon::spec::IndexManifest;

    let table = metric_table("memory:/mixed-case-vector", 1).await;
    metric_builder(&table, "ivf-flat", "l2")
        .execute()
        .await
        .unwrap();
    append_metric_batch(&table).await;

    // Current commits canonicalize type names. Simulate an older manifest.
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    let path = manager.manifest_path(snapshot.index_manifest().unwrap());
    let mut entries = IndexManifest::read(table.file_io(), &path).await.unwrap();
    entries[0].index_file.index_type = "Ivf-Flat".into();
    IndexManifest::write(table.file_io(), &path, &entries)
        .await
        .unwrap();

    let mut query = table.new_vector_search_builder();
    query
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2)
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "fast".into(),
        )]));
    let plan = query.new_scan().unwrap().plan().await.unwrap();
    let [SearchScanSplit::Index { index_files, .. }] = plan.splits() else {
        panic!("expected only the indexed rows");
    };
    assert_eq!(index_files[0].index_type, "ivf-flat");
    let wire = serde_json::to_string(&plan).unwrap();
    let legacy = wire.replace(r#""ivf-flat""#, r#""IVF-FLAT""#);
    assert_ne!(legacy, wire);
    let worker: VectorScanPlan = serde_json::from_str(&legacy).unwrap();
    assert!(
        matches!(worker.splits(), [SearchScanSplit::Index { index_files, .. }] if index_files[0].index_type == "ivf-flat")
    );
    for source in [plan, worker] {
        let result = query.new_read().unwrap().read(source).await.unwrap();
        let hits = result.row_ids().unwrap();
        assert_eq!(hits.row_ids, vec![0, 1]);
        assert_eq!(hits.scores, vec![0.5, 0.02]);
    }
    build_centroid(&table, "l2").await;
}

async fn build_centroid(table: &Table, metric: &str) {
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(HashMap::from([
            ("ivf-flat.sharding".into(), "centroid".into()),
            ("ivf-flat.centroid.nlist".into(), "1".into()),
            ("ivf-flat.nlist".into(), "1".into()),
            ("ivf-flat.dimension".into(), "1".into()),
            ("ivf-flat.metric".into(), metric.into()),
        ]))
        .execute()
        .await
        .unwrap();
}

#[tokio::test]
async fn add_index_alongside_mixed_case_centroid_generation() {
    use paimon::spec::IndexManifest;

    for (router, shard) in [
        ("Ivf-Flat", "Ivf-Flat"),
        ("Ivf-Flat", "ivf-flat"),
        ("ivf-flat", "Ivf-Flat"),
    ] {
        let table = metric_table("memory:/legacy-centroid", 1).await;
        build_centroid(&table, "l2").await;
        let manager = table.snapshot_manager();
        let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
        let path = manager.manifest_path(snapshot.index_manifest().unwrap());
        let mut entries = IndexManifest::read(table.file_io(), &path).await.unwrap();
        assert_eq!(entries.len(), 2);
        for entry in &mut entries {
            let file = &mut entry.index_file;
            file.index_type = if file.file_name.contains("training-model") {
                router
            } else {
                shard
            }
            .into();
        }
        IndexManifest::write(table.file_io(), &path, &entries)
            .await
            .unwrap();

        metric_builder(&table, "ivf-sq", "l2")
            .execute()
            .await
            .unwrap();
        let mut query = table.new_vector_search_builder();
        query
            .with_vector_column("embedding")
            .with_query_vector(vec![1.])
            .with_limit(2);
        let result = query.execute().await.unwrap();
        assert_eq!(result.row_ids().unwrap().row_ids, vec![0, 1]);
    }
}

#[tokio::test]
async fn empty_centroid_router_does_not_set_search_or_commit_metric() {
    use paimon::spec::IndexManifest;

    let table = metric_table("memory:/empty-router", 1).await;
    build_centroid(&table, "inner_product").await;
    let other = || metric_builder(&table, "ivf-sq", "l2");
    assert_metric_conflict(other().execute().await.unwrap_err());
    append_metric_batch(&table).await;
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    let path = manager.manifest_path(snapshot.index_manifest().unwrap());
    let mut entries = IndexManifest::read(table.file_io(), &path).await.unwrap();
    // A trained router can remain without any populated shards.
    entries.retain(|e| e.index_file.file_name.contains("training-model"));
    assert_eq!(entries.len(), 1);
    IndexManifest::write(table.file_io(), &path, &entries)
        .await
        .unwrap();

    let mut query = table.new_vector_search_builder();
    query
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2)
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "full".into(),
        )]));
    let plan = query.new_scan().unwrap().plan().await.unwrap();
    let worker = serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
    let local = query.new_read().unwrap().read(plan).await.unwrap();
    let remote = query.new_read().unwrap().read(worker).await.unwrap();
    let expected = local.row_ids().unwrap();
    let actual = remote.row_ids().unwrap();
    assert_eq!(expected.row_ids.len(), 2);
    assert_eq!(actual.row_ids, expected.row_ids);
    assert_eq!(actual.scores, expected.scores);

    other().execute().await.unwrap();
}

fn raw_only_plan(plan: &VectorScanPlan) -> VectorScanPlan {
    let raw = plan
        .splits()
        .iter()
        .filter(|split| matches!(split, SearchScanSplit::Raw { .. }))
        .cloned()
        .collect();
    VectorScanPlan::new(plan.snapshot().cloned(), raw).unwrap()
}

#[tokio::test]
async fn workers_do_not_scan_unassigned_legacy_shards() {
    let table = metric_table("memory:/worker-metric", 2).await;
    let mut shards = metric_builder(&table, "ivf-flat", "l2")
        .build()
        .await
        .unwrap();
    for file in shards.iter_mut().flat_map(|m| &mut m.new_index_files) {
        file.global_index_meta.as_mut().unwrap().index_meta = None;
    }
    TableCommit::new(table.clone(), "legacy".into())
        .commit(shards)
        .await
        .unwrap();
    append_metric_batch(&table).await;
    let mut query = table.new_vector_search_builder();
    query
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2)
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "full".into(),
        )]));
    let plan = query.new_scan().unwrap().plan().await.unwrap();
    let snapshot = plan.snapshot().unwrap();
    let path = table
        .snapshot_manager()
        .manifest_path(snapshot.index_manifest().unwrap());
    let files = paimon::spec::IndexManifest::read(table.file_io(), &path)
        .await
        .unwrap();
    assert_eq!(files.len(), 2);
    // Only the first header is needed to score the raw tail.
    table
        .file_io()
        .delete_file(&format!(
            "{}/index/{}",
            table.location(),
            files[1].index_file.file_name
        ))
        .await
        .unwrap();
    let raw = query
        .new_read()
        .unwrap()
        .read(raw_only_plan(&plan))
        .await
        .unwrap();
    assert_eq!(raw.row_ids().unwrap().scores, vec![0.5, 0.02]);

    // The worker with the first shard needs neither the manifest nor its peer.
    table.file_io().delete_file(&path).await.unwrap();
    let split = plan
        .splits()
        .iter()
        .find(|s| {
            matches!(s, SearchScanSplit::Index { index_files, .. }
        if index_files[0].file_name == files[0].index_file.file_name)
        })
        .unwrap();
    let worker = VectorScanPlan::new(Some(snapshot.clone()), vec![split.clone()]).unwrap();
    let result = query.new_read().unwrap().read(worker).await.unwrap();
    assert_eq!(result.row_ids().unwrap().scores, vec![0.5, 0.02]);
}

async fn legacy_metric_manifest(
    table: &Table,
    tail: &RecordBatch,
) -> (String, Vec<paimon::spec::IndexManifestEntry>) {
    use paimon::spec::IndexManifest;
    metric_builder(table, "ivf-flat", "inner_product")
        .execute()
        .await
        .unwrap();
    let sq = metric_builder(table, "ivf-sq", "l2").build().await.unwrap();
    write_batch(table, tail).await;

    // Simulate old range shards with different metrics stored only in the file headers.
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    let path = manager.manifest_path(snapshot.index_manifest().unwrap());
    let mut entries = IndexManifest::read(table.file_io(), &path).await.unwrap();
    entries.sort_by_key(|e| {
        e.index_file
            .global_index_meta
            .as_ref()
            .unwrap()
            .row_range_start
    });
    entries[1].index_file = sq
        .into_iter()
        .flat_map(|m| m.new_index_files)
        .find(|f| f.global_index_meta.as_ref().unwrap().row_range_start == 2)
        .unwrap();
    for entry in &mut entries {
        entry
            .index_file
            .global_index_meta
            .as_mut()
            .unwrap()
            .index_meta = Some(b"{}".to_vec());
    }
    (path, entries)
}

#[tokio::test]
async fn planning_rejects_conflicting_legacy_metrics_before_dispatch() {
    use paimon::spec::IndexManifest;

    let table = metric_table("memory:/mixed-legacy-tail", 2).await;
    let (path, mut entries) = legacy_metric_manifest(&table, &metric_batch()).await;
    let mut query = table.new_vector_search_builder();
    query
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2)
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "full".into(),
        )]));
    for _ in 0..2 {
        IndexManifest::write(table.file_io(), &path, &entries)
            .await
            .unwrap();
        let error = query.new_scan().unwrap().plan().await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Cannot merge vector indexes with different metrics"),
            "{error}"
        );
        entries.reverse();
    }
}

async fn partitioned_metric_table(path: &str) -> Table {
    use paimon::spec::IntType;

    let schema = vector_schema()
        .column("pt", DataType::Int(IntType::new()))
        .partition_keys(["pt"])
        .build()
        .unwrap();
    let (io, table) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    table
}

fn partition_batch(pt: i32) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("embedding", metric_batch().column(0).clone()),
        (
            "pt",
            Arc::new(arrow_array::Int32Array::from(vec![pt; 2])) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap()
}

fn partition_search(
    table: &Table,
    pt: Option<i32>,
    start: i64,
) -> paimon::table::VectorSearchBuilder<'_> {
    use paimon::spec::{Datum, PredicateBuilder};

    let mut query = table.new_vector_search_builder();
    query
        .with_vector_column("embedding")
        .with_query_vector(vec![1.])
        .with_limit(2)
        .with_row_range(paimon::table::RowRange::new(start, start + 1))
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "full".into(),
        )]));
    if let Some(pt) = pt {
        query.with_filter(
            PredicateBuilder::new(table.schema().fields())
                .equal("pt", Datum::Int(pt))
                .unwrap(),
        );
    }
    query
}

async fn assert_raw_scores(
    query: paimon::table::VectorSearchBuilder<'_>,
    ids: [u64; 2],
    scores: [f32; 2],
) {
    let plan = query.new_scan().unwrap().plan().await.unwrap();
    let wire = serde_json::to_vec(&raw_only_plan(&plan)).unwrap();
    for work in [plan, serde_json::from_slice(&wire).unwrap()] {
        let result = query.new_read().unwrap().read(work).await.unwrap();
        let hits = result.row_ids().unwrap();
        assert_eq!(hits.row_ids, ids);
        assert_eq!(hits.scores, scores);
    }
}

#[tokio::test]
async fn raw_worker_ignores_empty_partition_router() {
    let table = partitioned_metric_table("memory:/empty-partition-router").await;
    write_batch(&table, &partition_batch(1)).await;
    let batch = partition_batch(2);
    let nulls = arrow_array::new_null_array(batch.column(0).data_type(), 2);
    let empty = RecordBatch::try_from_iter([("embedding", nulls), ("pt", batch.column(1).clone())])
        .unwrap();
    write_batch(&table, &empty).await;
    build_centroid(&table, "inner_product").await;
    assert!(automatic_files(&table)
        .await
        .iter()
        .any(|e| e.index_file.file_size == 0 && e.index_file.file_name.contains("training-model")));
    write_batch(&table, &batch).await;

    for pt in [None, Some(2)] {
        assert_raw_scores(partition_search(&table, pt, 4), [5, 4], [8., 2.]).await;
    }
}

#[tokio::test]
async fn raw_worker_uses_metric_from_selected_partition() {
    use paimon::spec::IndexManifest;

    let table = partitioned_metric_table("memory:/partitioned-metrics").await;
    write_batch(&table, &partition_batch(0)).await;
    write_batch(&table, &partition_batch(1)).await;
    let (manifest, mut entries) = legacy_metric_manifest(&table, &partition_batch(1)).await;
    for _ in 0..2 {
        IndexManifest::write(table.file_io(), &manifest, &entries)
            .await
            .unwrap();
        assert_raw_scores(partition_search(&table, Some(1), 4), [4, 5], [0.5, 0.02]).await;
        entries.reverse();
    }

    // No local shard can disambiguate the column metric for a new partition.
    write_batch(&table, &partition_batch(2)).await;
    let error = partition_search(&table, Some(2), 6)
        .execute()
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("different metrics"), "{error}");
}

#[tokio::test]
async fn full_search_uses_persisted_metric_outside_indexed_range() {
    let kind = "ivf-flat";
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
    let worker = raw_only_plan(&plan);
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

#[tokio::test]
async fn centroid_bitmap_does_not_bypass_overlapping_range_filter() {
    use paimon::spec::{Datum, IntType, PredicateBuilder};
    let path = "memory:/overlapping_filter";
    let schema = vector_schema()
        .column("status", DataType::Int(IntType::new()))
        .build()
        .unwrap();
    let (io, table) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    let vectors =
        ListArray::from_iter_primitive::<Float32Type, _, _>([2., 8.].map(|v| Some(vec![Some(v)])));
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
    metric_builder(&table, "ivf-sq", "inner_product")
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

    // Transported filtered plans already carry all index files for this column.
    let plan = query.new_scan().unwrap().plan().await.unwrap();
    let wire = serde_json::to_vec(&plan).unwrap();
    let manifest = plan.snapshot().unwrap().index_manifest().unwrap();
    table
        .file_io()
        .delete_file(&table.snapshot_manager().manifest_path(manifest))
        .await
        .unwrap();
    let hits = query
        .new_read()
        .unwrap()
        .read(serde_json::from_slice(&wire).unwrap())
        .await
        .unwrap();
    assert_eq!(hits.row_ids().unwrap().row_ids, vec![0]);
}

fn auto_schema(id: i64, kind: &str, metric: &str) -> TableSchema {
    let schema = vector_schema()
        .option("write-only", "false")
        .option("global-index.vector.index-columns", "embedding")
        .option("fields.embedding.global-index.vector.index-type", kind)
        .option(
            "fields.embedding.global-index.vector.distance-metric",
            metric,
        )
        .option(
            "fields.embedding.global-index.vector.index-options",
            r#"{"dimension":1,"nlist":1}"#,
        )
        .build()
        .unwrap();
    TableSchema::new(id, &schema)
}

#[tokio::test]
async fn automatic_maintenance_preserves_manual_vector_index() {
    for centroid in [false, true] {
        let path = "memory:/auto-and-manual";
        let (io, table) = memory_table(path, auto_schema(0, "ivf-sq", "l2"));
        setup_dirs(&io, path).await;
        persist_table_schema(&io, path, table.schema()).await;
        append_metric_batch(&table).await;
        if centroid {
            build_centroid(&table, "l2").await;
        } else {
            metric_builder(&table, "ivf-flat", "l2")
                .execute()
                .await
                .unwrap();
        }
        let before = automatic_files(&table).await;
        append_metric_batch(&table).await;
        let after = automatic_files(&table).await;
        let manual = before
            .iter()
            .filter(|e| e.index_file.index_type == "ivf-flat")
            .collect::<Vec<_>>();
        assert!(!manual.is_empty());
        assert!(manual.iter().all(|entry| after.contains(entry)));
        assert_eq!(
            after
                .iter()
                .filter(|e| e.index_file.index_type == "ivf-sq")
                .count(),
            2
        );
        for mode in ["fast", "full"] {
            let result = table
                .new_vector_search_builder()
                .with_vector_column("embedding")
                .with_query_vector(vec![1.])
                .with_limit(4)
                .with_options(HashMap::from([(
                    "vector-index.search-mode".into(),
                    mode.into(),
                )]))
                .execute()
                .await
                .unwrap();
            assert_eq!(result.row_ids().unwrap().row_ids, vec![0, 2, 1, 3]);
        }
    }
}

#[tokio::test]
async fn switching_automatic_type_preserves_manual_centroids() {
    let path = "memory:/auto-switch-centroid";
    let (io, table) = memory_table(path, auto_schema(0, "ivf-flat", "l2"));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    append_metric_batch(&table).await;
    build_centroid(&table, "l2").await;
    let before = automatic_files(&table).await;
    assert!(before.len() > 1);
    let schema = auto_schema(1, "ivf-sq", "l2");
    persist_table_schema(&io, path, &schema).await;
    let changed = table.copy_with_resolved_schema(schema, "main").unwrap();
    append_metric_batch(&changed).await;
    let after = automatic_files(&table).await;
    assert!(before.iter().all(|e| after.contains(e)));
    assert!(after.iter().any(|e| e.index_file.index_type == "ivf-sq"));
}

async fn automatic_flat_table(legacy: bool) -> (Table, String) {
    use paimon::spec::IndexManifest;
    let path = "memory:/auto-legacy";
    let (io, table) = memory_table(path, auto_schema(0, "ivf-flat", "inner_product"));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    append_metric_batch(&table).await;
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    let manifest = manager.manifest_path(snapshot.index_manifest().unwrap());
    let mut entries = IndexManifest::read(&io, &manifest).await.unwrap();
    let file = &mut entries[0].index_file;
    file.index_type = "Ivf-Flat".into();
    if legacy {
        // DEIX v1 stored the scan snapshot ID without a schema ID.
        let meta = file.global_index_meta.as_mut().unwrap();
        let source = meta.source_meta.as_mut().unwrap();
        source[4..8].copy_from_slice(&1i32.to_be_bytes());
        source.truncate(16);
        meta.index_meta = Some(b"{}".to_vec());
    }
    IndexManifest::write(&io, &manifest, &entries)
        .await
        .unwrap();
    (table, entries[0].index_file.file_name.clone())
}

async fn automatic_files(table: &Table) -> Vec<paimon::spec::IndexManifestEntry> {
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    paimon::spec::IndexManifest::read(
        table.file_io(),
        &manager.manifest_path(snapshot.index_manifest().unwrap()),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn automatic_maintenance_reuses_mixed_case_shard() {
    let (table, original) = automatic_flat_table(false).await;
    append_metric_batch(&table).await;
    let entries = automatic_files(&table).await;
    assert_eq!(entries.len(), 2);
    assert!(entries.iter().any(|e| e.index_file.file_name == original));
}

async fn switch_to_sq(table: &Table, metric: &str) -> Table {
    let schema = auto_schema(1, "ivf-sq", metric);
    persist_table_schema(table.file_io(), table.location(), &schema).await;
    table.copy_with_resolved_schema(schema, "main").unwrap()
}

#[tokio::test]
async fn automatic_maintenance_replaces_mixed_case_legacy_index() {
    for (legacy, old_writer) in [(false, false), (true, false), (true, true)] {
        let (table, _) = automatic_flat_table(legacy).await;
        let changed = switch_to_sq(&table, "l2").await;
        append_metric_batch(if old_writer { &table } else { &changed }).await;
        let entries = automatic_files(&changed).await;
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(|e| e.index_file.index_type == "ivf-sq"));
        let hits = changed
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![1.])
            .with_limit(4)
            .execute()
            .await
            .unwrap();
        assert_eq!(hits.row_ids().unwrap().row_ids, vec![0, 2, 1, 3]);
    }
}

async fn expired_source_table() -> (Table, String) {
    let (table, original) = automatic_flat_table(true).await;
    let manager = table.snapshot_manager();
    table
        .file_io()
        .delete_file(&manager.snapshot_path(1))
        .await
        .unwrap();
    (table, original)
}

#[tokio::test]
async fn compatible_switch_preserves_unknown_legacy_shard() {
    let (table, original) = expired_source_table().await;
    let changed = switch_to_sq(&table, "inner_product").await;
    append_metric_batch(&changed).await;
    let entries = automatic_files(&changed).await;
    assert!(entries.iter().any(|e| e.index_file.file_name == original));
    assert_eq!(
        entries
            .iter()
            .filter(|e| e.index_file.index_type == "ivf-sq")
            .count(),
        2
    );
}

#[tokio::test]
async fn ambiguous_legacy_switch_fails_before_append() {
    let (table, original) = expired_source_table().await;
    let manager = table.snapshot_manager();
    let before = manager.get_latest_snapshot_id().await.unwrap();
    let changed = switch_to_sq(&table, "l2").await;
    for writer_table in [&changed, &table] {
        let builder = writer_table.new_write_builder();
        let mut writer = builder.new_write().unwrap();
        writer.write_arrow_batch(&metric_batch()).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        let error = builder.new_commit().commit(messages).await.unwrap_err();
        assert_eq!(manager.get_latest_snapshot_id().await.unwrap(), before);
        assert!(error.to_string().contains("metric"), "{error}");
        assert_eq!(
            automatic_files(&table).await[0].index_file.file_name,
            original
        );
    }
}
