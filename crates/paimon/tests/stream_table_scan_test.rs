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

mod common;

use common::incremental_helpers::{
    make_batch, make_batch_with_kinds, memory_table, persist_table_schema, setup_dirs, write_batch,
};
use futures::TryStreamExt;
use paimon::spec::{DataType, IntType, Schema, TableSchema};
use paimon::table::{Plan, StreamTableScan, Table};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

async fn table(name: &str, producer: &str) -> Table {
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .primary_key(["id"])
        .option("bucket", "1")
        .option("changelog-producer", producer)
        .build()
        .unwrap();
    let (file_io, table) = memory_table(name, TableSchema::new(0, &schema));
    setup_dirs(&file_io, name).await;
    persist_table_schema(&file_io, name, table.schema()).await;
    table
}

async fn events(table: &Table, plan: Plan) -> Vec<(String, i32, i32)> {
    use arrow_array::{Int32Array, StringArray};
    let batches: Vec<_> = table
        .new_read_builder()
        .new_read()
        .unwrap()
        .to_arrow_with_row_kind(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut events = Vec::new();
    for batch in batches {
        let kinds = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let vals = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        events.extend((0..batch.num_rows()).map(|row| {
            (
                kinds.value(row).to_string(),
                ids.value(row),
                vals.value(row),
            )
        }));
    }
    events.sort_unstable();
    events
}

async fn values(table: &Table, plan: Plan) -> Vec<(i32, i32)> {
    let mut values: Vec<_> = events(table, plan)
        .await
        .into_iter()
        .map(|(_, id, value)| (id, value))
        .collect();
    values.sort_unstable();
    values
}

async fn patch_snapshot(table: &Table, id: i64, key: &str, value: serde_json::Value) {
    let path = table.snapshot_manager().snapshot_path(id);
    let bytes = table
        .file_io()
        .new_input(&path)
        .unwrap()
        .read()
        .await
        .unwrap();
    let mut snapshot: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    snapshot[key] = value;
    table
        .file_io()
        .new_output(&path)
        .unwrap()
        .write(serde_json::to_vec(&snapshot).unwrap().into())
        .await
        .unwrap();
}

fn with_options(table: &Table, options: &[(&str, &str)]) -> Table {
    table.copy_with_options(
        options
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    )
}

async fn input_table_with_commits(name: &str, count: i32) -> Table {
    let table = table(name, "input").await;
    for id in 1..=count {
        write_batch(&table, &make_batch(vec![id], vec![id * 10])).await;
    }
    table
}

async fn expire_into_changelog(table: &Table, id: i64) {
    let snapshots = table.snapshot_manager();
    let snapshot = snapshots.get_snapshot(id).await.unwrap();
    table
        .changelog_manager()
        .commit(id, &snapshot)
        .await
        .unwrap();
    snapshots.delete_snapshot(id).await.unwrap();
}

async fn assert_data_invalid_at(scan: &mut StreamTableScan, id: i64) {
    assert!(matches!(
        scan.plan().await,
        Err(paimon::Error::DataInvalid { .. })
    ));
    assert_eq!(scan.checkpoint(), Some(id));
}

async fn assert_expired_checkpoint(scan: &mut StreamTableScan, id: i64) {
    for _ in 0..15 {
        assert!(scan.plan().await.unwrap().is_none());
        assert_eq!(scan.checkpoint(), Some(id));
    }
    assert_data_invalid_at(scan, id).await;
}

#[tokio::test]
async fn empty_poll_then_full_initial_and_follow_up() {
    let table = table("memory:/stream-phases", "none").await;
    let mut scan = table.new_stream_scan().unwrap();
    assert!(scan.plan().await.unwrap().is_none());
    assert_eq!(scan.checkpoint(), None);
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    patch_snapshot(&table, 1, "watermark", 42.into()).await;
    let full = scan.plan().await.unwrap().unwrap();
    assert!(!full.splits()[0].is_streaming());
    assert_eq!(values(&table, full).await, vec![(1, 10)]);
    assert_eq!(scan.checkpoint(), Some(2));
    assert_eq!(scan.watermark(), Some(42));
    assert!(scan.plan().await.unwrap().is_none());
    write_batch(&table, &make_batch(vec![1], vec![11])).await;
    let next = scan.plan().await.unwrap().unwrap();
    assert!(next.splits()[0].is_streaming());
    assert_eq!(values(&table, next).await, vec![(1, 11)]);
    assert_eq!(scan.checkpoint(), Some(3));
    scan.restore(Some(1)).unwrap();
    assert_eq!(scan.plan().await.unwrap().unwrap().snapshot_id(), Some(1));
}

#[tokio::test]
async fn stream_scan_owns_table_and_read_configuration() {
    let table = table("memory:/stream-owned", "input").await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    let mut scan = {
        let copy = table.clone();
        let builder = copy.new_read_builder();
        builder.new_stream_scan().unwrap()
    };
    assert_eq!(scan.plan().await.unwrap().unwrap().snapshot_id(), Some(1));
    scan.restore(Some(1)).unwrap();
    assert_eq!(
        values(&table, scan.plan().await.unwrap().unwrap()).await,
        vec![(1, 10)]
    );
}

#[tokio::test]
async fn cloned_scan_keeps_independent_progress_watermarks_and_configuration() {
    let table = table("memory:/stream-cloned-state", "none").await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    patch_snapshot(&table, 1, "watermark", 100.into()).await;
    write_batch(&table, &make_batch(vec![1], vec![20])).await;
    patch_snapshot(&table, 2, "watermark", 200.into()).await;
    let mut original = table.new_stream_scan().unwrap();
    original.with_consumer_id("original").unwrap();
    original.restore(Some(1)).unwrap();
    assert_eq!(
        values(&table, original.plan().await.unwrap().unwrap()).await,
        vec![(1, 10)]
    );
    let mut copy = original.clone();
    assert_eq!(copy.checkpoint(), Some(2));
    assert_eq!(copy.watermark(), Some(100));

    copy.with_consumer_id("copy").unwrap();
    copy.with_bucket_filter(|_| Ok(false));
    assert!(copy.plan().await.unwrap().is_none());
    assert_eq!(copy.checkpoint(), Some(3));
    assert_eq!(copy.watermark(), Some(200));
    assert_eq!(original.checkpoint(), Some(2));
    assert_eq!(original.watermark(), Some(100));
    assert_eq!(
        values(&table, original.plan().await.unwrap().unwrap()).await,
        vec![(1, 20)]
    );

    original.restore(Some(1)).unwrap();
    assert_eq!(copy.checkpoint(), Some(3));
    assert_eq!(copy.watermark(), Some(200));
    copy.with_bucket_filter(|_| Ok(true));
    copy.restore(Some(1)).unwrap();
    assert_eq!(
        values(&table, copy.plan().await.unwrap().unwrap()).await,
        vec![(1, 10)]
    );
    assert_eq!(copy.watermark(), Some(100));
    assert_eq!(original.checkpoint(), Some(1));
    assert_eq!(original.watermark(), Some(200));

    original.with_bucket_filter(|_| Ok(false));
    assert!(original.plan().await.unwrap().is_none());
    assert_eq!(original.checkpoint(), Some(3));
    assert_eq!(copy.checkpoint(), Some(2));
    original
        .notify_checkpoint_complete(original.checkpoint())
        .await
        .unwrap();
    copy.notify_checkpoint_complete(copy.checkpoint())
        .await
        .unwrap();
    let consumers = table.consumer_manager();
    assert_eq!(consumers.get("original").await.unwrap(), Some(3));
    assert_eq!(consumers.get("copy").await.unwrap(), Some(2));

    // Resetting one copy restores its own acknowledged consumer checkpoint.
    copy.restore(None).unwrap();
    assert_eq!(copy.plan().await.unwrap().unwrap().snapshot_id(), Some(2));
    assert_eq!(copy.checkpoint(), Some(3));
    assert_eq!(copy.watermark(), Some(200));
    assert_eq!(original.checkpoint(), Some(3));
    assert_eq!(consumers.get("original").await.unwrap(), Some(3));
}

#[tokio::test]
async fn initial_shards_merge_all_key_versions_and_follow_up_shards_keep_events() {
    for (engine, dv, bucket, producer, expected) in [
        ("first-row", false, "1", "none", 10),
        ("first-row", false, "-2", "none", 10),
        ("deduplicate", true, "1", "none", 13),
        ("deduplicate", true, "-2", "none", 13),
        ("deduplicate", true, "1", "input", 13),
    ] {
        for count in [2, 3] {
            let table = table(
                &format!("memory:/stream-shards-{engine}-{producer}-{bucket}-{count}"),
                producer,
            )
            .await
            .copy_with_options(HashMap::from([
                ("merge-engine".into(), engine.into()),
                ("deletion-vectors.enabled".into(), dv.to_string()),
                ("bucket".into(), bucket.into()),
            ]));
            for version in 0..4 {
                let builder = table.new_write_builder();
                let mut writer = builder.new_write().unwrap();
                writer
                    .write_arrow_batch(&make_batch(vec![1], vec![10 + version]))
                    .await
                    .unwrap();
                let mut messages = writer.prepare_commit().await.unwrap();
                // Deterministic names distribute consecutive versions to
                // different file-name shards, independent of writer UUIDs.
                for message in &mut messages {
                    let bucket_path = format!(
                        "{}/{}",
                        table.location(),
                        paimon::spec::bucket_dir_name(message.bucket)
                    );
                    for (prefix, files) in [
                        ("data", &mut message.new_files),
                        ("changelog", &mut message.new_changelog_files),
                    ] {
                        for (index, file) in files.iter_mut().enumerate() {
                            let old_path = file.data_file_path(&bucket_path);
                            let bytes = table
                                .file_io()
                                .new_input(&old_path)
                                .unwrap()
                                .read()
                                .await
                                .unwrap();
                            file.file_name = format!("{prefix}-{version}-{index}.parquet");
                            table
                                .file_io()
                                .new_output(&file.data_file_path(&bucket_path))
                                .unwrap()
                                .write(bytes)
                                .await
                                .unwrap();
                        }
                    }
                }
                builder.new_commit().commit(messages).await.unwrap();
            }
            let full = table
                .new_stream_scan()
                .unwrap()
                .plan()
                .await
                .unwrap()
                .unwrap();
            let expected_rows = values(&table, full).await;
            assert_eq!(expected_rows, vec![(1, expected)]);
            let mut initial_union = Vec::new();
            let mut event_union = Vec::new();
            for index in 0..count {
                let mut scan = table.new_stream_scan().unwrap();
                scan.with_shard(index, count).unwrap();
                let initial = scan.plan().await.unwrap().unwrap();
                assert_eq!(initial.snapshot_id(), Some(4));
                initial_union.extend(values(&table, initial).await);
                scan.restore(Some(1)).unwrap();
                let mut events = Vec::new();
                while let Some(plan) = scan.plan().await.unwrap() {
                    assert!(plan.splits().iter().all(|split| split.is_streaming()));
                    events.extend(values(&table, plan).await);
                }
                if count == 2 {
                    assert!(!events.is_empty(), "physical events should use both shards");
                }
                assert_eq!(scan.checkpoint(), Some(5));
                event_union.extend(events);
            }
            initial_union.sort_unstable();
            assert_eq!(
                initial_union, expected_rows,
                "{engine}, {producer}, bucket={bucket}, count={count}"
            );
            event_union.sort_unstable();
            assert_eq!(
                event_union,
                (10..14).map(|value| (1, value)).collect::<Vec<_>>()
            );
        }
    }
}

#[tokio::test]
async fn delta_follow_up_skips_overwrite_and_compact_commits() {
    let table = table("memory:/stream-delta-selection", "none").await;
    for id in 1..=4 {
        write_batch(&table, &make_batch(vec![id], vec![id * 10])).await;
    }
    patch_snapshot(&table, 2, "commitKind", "OVERWRITE".into()).await;
    patch_snapshot(&table, 3, "commitKind", "COMPACT".into()).await;
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(2)).unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(4));
    assert_eq!(values(&table, plan).await, vec![(4, 40)]);
    assert_eq!(scan.checkpoint(), Some(5));
}

#[tokio::test]
async fn changelog_follow_up_consumes_overwrite_physical_events() {
    let table = table("memory:/stream-changelog-selection", "input").await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    write_batch(&table, &make_batch(vec![2], vec![20])).await;
    let first = table.snapshot_manager().get_snapshot(1).await.unwrap();
    patch_snapshot(&table, 2, "commitKind", "OVERWRITE".into()).await;
    patch_snapshot(
        &table,
        2,
        "changelogManifestList",
        first.changelog_manifest_list().unwrap().into(),
    )
    .await;
    patch_snapshot(
        &table,
        2,
        "changelogManifestListSize",
        serde_json::json!(first.changelog_manifest_list_size()),
    )
    .await;
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(2)).unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(2));
    assert_eq!(values(&table, plan).await, vec![(1, 10)]);
}

#[tokio::test]
async fn empty_follow_up_is_skipped_and_initial_empty_plan_is_returned() {
    let table = table("memory:/stream-empty-selection", "none").await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    write_batch(&table, &make_batch(vec![2], vec![20])).await;
    let mut scan = table.new_stream_scan().unwrap();
    scan.with_bucket_filter(|_| Ok(false));
    let initial = scan.plan().await.unwrap().unwrap();
    assert!(initial.splits().is_empty());
    assert_eq!(initial.snapshot_id(), Some(2));
    scan.restore(Some(1)).unwrap();
    assert!(scan.plan().await.unwrap().is_none());
    assert_eq!(scan.checkpoint(), Some(3));
}

#[tokio::test]
async fn callback_failure_keeps_the_selected_snapshot_retryable() {
    for initial in [false, true] {
        let table = table(&format!("memory:/stream-retry-{initial}"), "none").await;
        write_batch(&table, &make_batch(vec![1], vec![10])).await;
        let fail = Arc::new(AtomicBool::new(true));
        let flag = Arc::clone(&fail);
        let mut scan = table.new_stream_scan().unwrap();
        scan.with_bucket_filter(move |_| {
            if flag.swap(false, Ordering::SeqCst) {
                return Err(paimon::Error::Unsupported {
                    message: "retry this frame".into(),
                });
            }
            Ok(true)
        });
        let checkpoint = if initial { None } else { Some(1) };
        scan.restore(checkpoint).unwrap();
        assert!(scan.plan().await.is_err());
        assert_eq!(scan.checkpoint(), checkpoint);
        assert_eq!(scan.plan().await.unwrap().unwrap().snapshot_id(), Some(1));
    }
}

#[tokio::test]
async fn large_gap_preserves_every_changelog_frame() {
    let table = table("memory:/stream-long-gap", "input").await;
    for value in 1..=24 {
        write_batch(&table, &make_batch(vec![1], vec![value])).await;
    }
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    for id in 1..=24 {
        let plan = scan.plan().await.unwrap().unwrap();
        assert_eq!(plan.snapshot_id(), Some(id));
        assert_eq!(values(&table, plan).await, vec![(1, id as i32)]);
    }
    assert!(scan.plan().await.unwrap().is_none());
    assert_eq!(scan.checkpoint(), Some(25));
}

#[tokio::test]
async fn restore_replays_retained_events_then_live_and_new_snapshots() {
    let table = table("memory:/stream-retained-events", "input").await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    write_batch(
        &table,
        &make_batch_with_kinds(vec![1, 1], vec![10, 11], vec![1, 2]),
    )
    .await;
    write_batch(&table, &make_batch_with_kinds(vec![1], vec![11], vec![3])).await;
    write_batch(&table, &make_batch(vec![2], vec![20])).await;
    for id in 1..=4 {
        patch_snapshot(&table, id, "watermark", (100 * id).into()).await;
        if id < 4 {
            expire_into_changelog(&table, id).await;
        }
    }

    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    for (id, expected) in [
        (1, vec![("+I".into(), 1, 10)]),
        (2, vec![("+U".into(), 1, 11), ("-U".into(), 1, 10)]),
        (3, vec![("-D".into(), 1, 11)]),
        (4, vec![("+I".into(), 2, 20)]),
    ] {
        let plan = scan.plan().await.unwrap().unwrap();
        assert_eq!(plan.snapshot_id(), Some(id));
        assert!(plan.splits().iter().all(|split| split.is_streaming()));
        assert_eq!(events(&table, plan).await, expected);
        assert_eq!(scan.watermark(), Some(100 * id));
        assert_eq!(scan.checkpoint(), Some(id + 1));
    }
    assert!(scan.plan().await.unwrap().is_none());
    write_batch(&table, &make_batch(vec![3], vec![30])).await;
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(5));
    assert_eq!(events(&table, plan).await, vec![("+I".into(), 3, 30)]);
    assert_eq!(scan.checkpoint(), Some(6));
}

#[tokio::test]
async fn consumer_resumes_retained_changelogs_unless_progress_is_ignored() {
    let table = input_table_with_commits("memory:/stream-retained-consumer", 3).await;
    expire_into_changelog(&table, 1).await;
    expire_into_changelog(&table, 2).await;
    let consumers = table.consumer_manager();
    consumers.reset("job", 1).await.unwrap();
    let selected = with_options(&table, &[("consumer-id", "job")]);
    let mut scan = selected.new_stream_scan().unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(1));
    assert_eq!(values(&table, plan).await, vec![(1, 10)]);
    assert_eq!(consumers.get("job").await.unwrap(), Some(1));
    scan.notify_checkpoint_complete(scan.checkpoint())
        .await
        .unwrap();
    assert_eq!(consumers.get("job").await.unwrap(), Some(2));

    let mut resumed = selected.new_stream_scan().unwrap();
    assert_eq!(
        resumed.plan().await.unwrap().unwrap().snapshot_id(),
        Some(2)
    );
    let mut ignored = with_options(&selected, &[("consumer.ignore-progress", "true")])
        .new_stream_scan()
        .unwrap();
    let full = ignored.plan().await.unwrap().unwrap();
    assert_eq!(full.snapshot_id(), Some(3));
    assert!(!full.splits()[0].is_streaming());
    ignored.restore(Some(1)).unwrap();
    assert_eq!(
        ignored.plan().await.unwrap().unwrap().snapshot_id(),
        Some(1)
    );
}

#[tokio::test]
async fn running_scan_follows_snapshots_that_expire_between_plans() {
    let table = input_table_with_commits("memory:/stream-expire-between-plans", 4).await;
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    assert_eq!(scan.plan().await.unwrap().unwrap().snapshot_id(), Some(1));
    for id in 1..=3 {
        expire_into_changelog(&table, id).await;
    }
    for id in 2..=4 {
        let plan = scan.plan().await.unwrap().unwrap();
        assert_eq!(plan.snapshot_id(), Some(id));
        assert_eq!(
            values(&table, plan).await,
            vec![(id as i32, id as i32 * 10)]
        );
        assert_eq!(scan.checkpoint(), Some(id + 1));
    }
}

#[tokio::test]
async fn snapshot_takes_precedence_even_when_corrupt() {
    let table = input_table_with_commits("memory:/stream-retained-precedence", 1).await;
    let snapshots = table.snapshot_manager();
    let first = snapshots.get_snapshot(1).await.unwrap();
    table.changelog_manager().commit(1, &first).await.unwrap();
    patch_snapshot(&table, 1, "watermark", 42.into()).await;
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    assert_eq!(scan.plan().await.unwrap().unwrap().snapshot_id(), Some(1));
    assert_eq!(scan.watermark(), Some(42));

    scan.restore(Some(1)).unwrap();
    patch_snapshot(&table, 1, "id", 2.into()).await;
    assert_data_invalid_at(&mut scan, 1).await;
    table
        .file_io()
        .new_output(&snapshots.snapshot_path(1))
        .unwrap()
        .write("invalid".into())
        .await
        .unwrap();
    assert_data_invalid_at(&mut scan, 1).await;
}

#[tokio::test]
async fn invalid_retained_metadata_keeps_the_checkpoint_retryable() {
    let table = input_table_with_commits("memory:/stream-invalid-retained", 2).await;
    let snapshots = table.snapshot_manager();
    let first = snapshots.get_snapshot(1).await.unwrap();
    snapshots.delete_snapshot(1).await.unwrap();
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    let output = table
        .file_io()
        .new_output(&format!("{}/changelog/changelog-1", table.location()))
        .unwrap();
    output.write(" \n".into()).await.unwrap();
    assert!(scan.plan().await.unwrap().is_none());
    assert_eq!(scan.checkpoint(), Some(1));
    output.write("invalid".into()).await.unwrap();
    assert_data_invalid_at(&mut scan, 1).await;

    let changelogs = table.changelog_manager();
    changelogs
        .commit(1, &snapshots.get_snapshot(2).await.unwrap())
        .await
        .unwrap();
    assert_data_invalid_at(&mut scan, 1).await;
    changelogs.commit(1, &first).await.unwrap();
    assert_eq!(scan.plan().await.unwrap().unwrap().snapshot_id(), Some(1));
}

#[tokio::test]
async fn missing_retained_manifest_can_be_retried() {
    use paimon::spec::ManifestList;

    let table = input_table_with_commits("memory:/stream-retained-manifest", 1).await;
    let first = table.snapshot_manager().get_snapshot(1).await.unwrap();
    let dir = format!("{}/manifest", table.location());
    let list = format!("{dir}/{}", first.changelog_manifest_list().unwrap());
    let io = table.file_io();
    let manifests = ManifestList::read(io, &list).await.unwrap();
    let path = format!("{dir}/{}", manifests[0].file_name());
    let bytes = io.new_input(&path).unwrap().read().await.unwrap();
    expire_into_changelog(&table, 1).await;
    io.delete_file(&path).await.unwrap();
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    assert!(scan.plan().await.is_err());
    assert_eq!(scan.checkpoint(), Some(1));
    io.new_output(&path).unwrap().write(bytes).await.unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(values(&table, plan).await, vec![(1, 10)]);
    assert_eq!(scan.checkpoint(), Some(2));
}

#[tokio::test]
async fn checkpoint_before_retained_history_does_not_skip_ahead() {
    let table = input_table_with_commits("memory:/stream-before-retained", 3).await;
    table.snapshot_manager().delete_snapshot(1).await.unwrap();
    expire_into_changelog(&table, 2).await;
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    assert_expired_checkpoint(&mut scan, 1).await;
}

#[tokio::test]
async fn gap_between_retained_changelogs_and_snapshots_is_not_skipped() {
    let table = input_table_with_commits("memory:/stream-retained-gap", 5).await;
    expire_into_changelog(&table, 1).await;
    expire_into_changelog(&table, 2).await;
    table.snapshot_manager().delete_snapshot(3).await.unwrap();
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    for id in 1..=2 {
        assert_eq!(scan.plan().await.unwrap().unwrap().snapshot_id(), Some(id));
    }
    assert_expired_checkpoint(&mut scan, 3).await;
}

#[tokio::test]
async fn retained_changelog_without_snapshots_resets_missing_polls() {
    let table = input_table_with_commits("memory:/stream-retained-only", 1).await;
    let snapshots = table.snapshot_manager();
    let first = snapshots.get_snapshot(1).await.unwrap();
    snapshots.delete_snapshot(1).await.unwrap();
    table
        .file_io()
        .delete_file(&format!("{}/LATEST", snapshots.snapshot_dir()))
        .await
        .unwrap();
    assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), None);
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    for _ in 0..5 {
        assert!(scan.plan().await.unwrap().is_none());
    }
    table.changelog_manager().commit(1, &first).await.unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(1));
    assert_eq!(values(&table, plan).await, vec![(1, 10)]);
    assert_expired_checkpoint(&mut scan, 2).await;
}

#[tokio::test]
async fn retained_commit_without_changelog_skips_its_nonempty_delta() {
    let table = input_table_with_commits("memory:/stream-retained-empty", 3).await;
    patch_snapshot(&table, 1, "changelogManifestList", serde_json::Value::Null).await;
    expire_into_changelog(&table, 1).await;
    expire_into_changelog(&table, 2).await;
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(2));
    assert_eq!(values(&table, plan).await, vec![(2, 20)]);
    assert_eq!(scan.checkpoint(), Some(3));
}

#[tokio::test]
async fn delta_follow_up_requires_a_snapshot() {
    let table = table("memory:/stream-retained-delta", "none").await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    write_batch(&table, &make_batch(vec![2], vec![20])).await;
    expire_into_changelog(&table, 1).await;
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    assert_expired_checkpoint(&mut scan, 1).await;
}

#[tokio::test]
async fn startup_uses_live_snapshots_even_with_retained_changelogs() {
    let table = input_table_with_commits("memory:/stream-retained-startup", 3).await;
    expire_into_changelog(&table, 1).await;
    let mut latest = with_options(&table, &[("scan.mode", "latest-full")])
        .new_stream_scan()
        .unwrap();
    let full = latest.plan().await.unwrap().unwrap();
    assert_eq!(full.snapshot_id(), Some(3));
    assert!(!full.splits()[0].is_streaming());
    assert_eq!(values(&table, full).await, vec![(1, 10), (2, 20), (3, 30)]);

    for (mode, expected) in [
        ("from-snapshot-full", vec![(1, 10), (2, 20)]),
        ("from-snapshot", vec![(2, 20)]),
    ] {
        let mut scan = with_options(&table, &[("scan.mode", mode), ("scan.snapshot-id", "1")])
            .new_stream_scan()
            .unwrap();
        let plan = scan.plan().await.unwrap().unwrap();
        assert_eq!(plan.snapshot_id(), Some(2));
        assert_eq!(plan.splits()[0].is_streaming(), mode == "from-snapshot");
        assert_eq!(values(&table, plan).await, expected);
    }
}

#[tokio::test]
async fn fast_forward_replacement_discards_only_replaced_changelogs() {
    for earliest in [1, 2] {
        let main = input_table_with_commits("memory:/stream-fast-forward", 3).await;
        let base = main
            .snapshot_manager()
            .get_snapshot(earliest)
            .await
            .unwrap();
        main.tag_manager().create("base", &base).await.unwrap();
        main.create_branch("dev", Some("base")).await.unwrap();
        for id in 1..=2 {
            expire_into_changelog(&main, id).await;
        }
        main.fast_forward_from_filesystem("dev").await.unwrap();

        let main = main.copy_with_latest_schema().await.unwrap();
        assert_eq!(
            main.changelog_manager().list_ids().await.unwrap(),
            (1..earliest).collect::<Vec<_>>()
        );
        let mut scan = main.new_stream_scan().unwrap();
        let full = scan.plan().await.unwrap().unwrap();
        assert_eq!(full.snapshot_id(), Some(earliest));
        assert!(!full.splits()[0].is_streaming());
        let expected = (1..=earliest as i32)
            .map(|id| (id, id * 10))
            .collect::<Vec<_>>();
        assert_eq!(values(&main, full).await, expected);
        assert!(scan.plan().await.unwrap().is_none());
        assert_eq!(scan.checkpoint(), Some(earliest + 1));

        write_batch(&main, &make_batch(vec![4], vec![40])).await;
        let next = scan.plan().await.unwrap().unwrap();
        assert_eq!(next.snapshot_id(), Some(earliest + 1));
        assert_eq!(values(&main, next).await, vec![(4, 40)]);
        assert_eq!(scan.checkpoint(), Some(earliest + 2));
    }
}

#[tokio::test]
async fn retained_changelog_lookup_is_branch_local() {
    let main = input_table_with_commits("memory:/stream-retained-branch", 1).await;
    let branch = main
        .copy_with_resolved_schema(main.schema().clone(), "dev")
        .unwrap();
    let branch_path = format!("{}/branch/branch-dev", main.location());
    setup_dirs(main.file_io(), &branch_path).await;
    persist_table_schema(main.file_io(), &branch_path, branch.schema()).await;
    patch_snapshot(&main, 1, "watermark", 42.into()).await;
    let dev_snapshot = main.snapshot_manager().get_snapshot(1).await.unwrap();
    patch_snapshot(&main, 1, "watermark", 99.into()).await;
    expire_into_changelog(&main, 1).await;

    let mut scan = branch.new_stream_scan().unwrap();
    scan.restore(Some(1)).unwrap();
    assert!(scan.plan().await.unwrap().is_none());
    assert_eq!(scan.checkpoint(), Some(1));
    branch
        .changelog_manager()
        .commit(1, &dev_snapshot)
        .await
        .unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(scan.watermark(), Some(42));
    assert_eq!(values(&branch, plan).await, vec![(1, 10)]);
}

#[tokio::test]
async fn consumer_acknowledgement_and_explicit_restore() {
    let table = table("memory:/stream-consumer", "none").await;
    for id in 1..=2 {
        write_batch(&table, &make_batch(vec![id], vec![id * 10])).await;
    }
    let mut scan = table.new_stream_scan().unwrap();
    scan.with_consumer_id("job")
        .unwrap()
        .restore(Some(1))
        .unwrap();
    scan.plan().await.unwrap().unwrap();
    assert_eq!(table.consumer_manager().get("job").await.unwrap(), None);
    scan.notify_checkpoint_complete(scan.checkpoint())
        .await
        .unwrap();
    assert_eq!(table.consumer_manager().get("job").await.unwrap(), Some(2));
    let mut resumed = table.new_stream_scan().unwrap();
    resumed.with_consumer_id("job").unwrap();
    let plan = resumed.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(2));
    assert!(plan.splits()[0].is_streaming());
    resumed.restore(Some(1)).unwrap();
    assert_eq!(
        resumed.plan().await.unwrap().unwrap().snapshot_id(),
        Some(1)
    );
}

#[tokio::test]
async fn missing_checkpoints_wait_without_skipping_a_hole() {
    let table = table("memory:/stream-missing", "none").await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    let mut scan = table.new_stream_scan().unwrap();
    scan.restore(Some(100)).unwrap();
    for _ in 0..15 {
        assert!(scan.plan().await.unwrap().is_none());
    }
    assert!(scan.plan().await.is_err());
    assert_eq!(scan.checkpoint(), Some(100));
    scan.restore(Some(2)).unwrap();
    for _ in 0..16 {
        assert!(scan.plan().await.unwrap().is_none());
    }
    assert_eq!(scan.checkpoint(), Some(2));
}

#[tokio::test]
async fn query_auth_is_checked_before_empty_polling() {
    let table = table("memory:/stream-query-auth", "none").await;
    let table = table.copy_with_options(HashMap::from([(
        "query-auth.enabled".into(),
        "true".into(),
    )]));
    let mut scan = table.new_stream_scan().unwrap();
    assert!(scan.plan().await.is_err());
    assert_eq!(scan.checkpoint(), None);
}

#[tokio::test]
async fn producer_configuration_uses_typed_case_insensitive_parsing() {
    for producer in ["none", "NONE", "input", "INPUT"] {
        let table = table(&format!("memory:/stream-producer-{producer}"), producer).await;
        write_batch(&table, &make_batch(vec![1], vec![10])).await;
        let mut scan = table.new_stream_scan().unwrap();
        scan.restore(Some(1)).unwrap();
        assert_eq!(
            values(&table, scan.plan().await.unwrap().unwrap()).await,
            vec![(1, 10)]
        );
    }
    let table = table("memory:/stream-invalid-producer", "invalid").await;
    assert!(table.new_stream_scan().is_err());
}

#[tokio::test]
async fn initial_lookup_and_full_compaction_select_java_levels_only_once() {
    use paimon::spec::{Manifest, ManifestEntry, ManifestList};
    let table = table("memory:/stream-initial-levels", "input").await;
    for (id, level) in [0, 1, 5].into_iter().enumerate() {
        write_batch(&table, &make_batch(vec![id as i32], vec![id as i32 * 10])).await;
        let snapshot = table
            .snapshot_manager()
            .get_snapshot(id as i64 + 1)
            .await
            .unwrap();
        let list_path = format!(
            "{}/manifest/{}",
            table.location(),
            snapshot.delta_manifest_list()
        );
        let mut metas = ManifestList::read(table.file_io(), &list_path)
            .await
            .unwrap();
        for meta in &mut metas {
            let path = format!("{}/manifest/{}", table.location(), meta.file_name());
            let entries = Manifest::read(table.file_io(), &path).await.unwrap();
            let entries: Vec<ManifestEntry> = entries
                .into_iter()
                .map(|entry| {
                    let mut value = serde_json::to_value(entry).unwrap();
                    value["_FILE"]["_LEVEL"] = level.into();
                    serde_json::from_value(value).unwrap()
                })
                .collect();
            Manifest::write(table.file_io(), &path, &entries)
                .await
                .unwrap();
            let size = table
                .file_io()
                .new_input(&path)
                .unwrap()
                .metadata()
                .await
                .unwrap()
                .size;
            let mut value = serde_json::to_value(&*meta).unwrap();
            value["_FILE_SIZE"] = size.into();
            *meta = serde_json::from_value(value).unwrap();
        }
        ManifestList::write(table.file_io(), &list_path, &metas)
            .await
            .unwrap();
        let size = table.file_io().get_status(&list_path).await.unwrap().size;
        patch_snapshot(&table, snapshot.id(), "deltaManifestListSize", size.into()).await;
    }
    for (producer, levels, expected) in [
        ("lookup", None, vec![(1, 10), (2, 20)]),
        ("full-compaction", None, vec![(2, 20)]),
        ("full-compaction", Some("2"), vec![(1, 10)]),
    ] {
        let mut options = HashMap::from([("changelog-producer".into(), producer.into())]);
        if let Some(levels) = levels {
            options.insert("num-levels".into(), levels.into());
        }
        let copy = table.copy_with_options(options);
        let mut scan = copy.new_stream_scan().unwrap();
        assert_eq!(
            values(&copy, scan.plan().await.unwrap().unwrap()).await,
            expected
        );
        // The initial level restriction must not hide L0 changelog events.
        scan.restore(Some(1)).unwrap();
        assert_eq!(
            values(&copy, scan.plan().await.unwrap().unwrap()).await,
            vec![(0, 0)]
        );
    }
    for (producer, levels, expected) in [
        ("lookup", None, vec![(1, 10)]),
        ("full-compaction", None, vec![]),
        ("full-compaction", Some("2"), vec![(1, 10)]),
    ] {
        let mut options = HashMap::from([
            ("changelog-producer".into(), producer.into()),
            ("scan.mode".into(), "from-snapshot-full".into()),
            ("scan.snapshot-id".into(), "2".into()),
        ]);
        if let Some(levels) = levels {
            options.insert("num-levels".into(), levels.into());
        }
        let copy = table.copy_with_options(options);
        let mut scan = copy.new_stream_scan().unwrap();
        let plan = scan.plan().await.unwrap().unwrap();
        assert_eq!(plan.snapshot_id(), Some(2));
        assert_eq!(values(&copy, plan).await, expected, "{producer}/{levels:?}");
        assert_eq!(scan.checkpoint(), Some(3));
    }
    for producer in ["lookup", "full-compaction"] {
        for (options, expected) in [
            (&[("scan.mode", "latest")][..], vec![]),
            (&[("scan.snapshot-id", "2")][..], vec![(1, 10), (2, 20)]),
            (
                &[("scan.timestamp-millis", "1")][..],
                vec![(0, 0), (1, 10), (2, 20)],
            ),
        ] {
            let copy = with_options(
                &table,
                &[options, &[("changelog-producer", producer)]].concat(),
            );
            let mut scan = copy.new_stream_scan().unwrap();
            let mut rows = Vec::new();
            while let Some(plan) = scan.plan().await.unwrap() {
                assert!(plan.splits().iter().all(|split| split.is_streaming()));
                rows.extend(values(&copy, plan).await);
            }
            assert_eq!(rows, expected, "{producer}/{options:?}");
            assert_eq!(scan.checkpoint(), Some(4), "{producer}/{options:?}");
        }
    }
}

#[tokio::test]
async fn startup_modes_wait_on_an_empty_table() {
    for (index, (options, checkpoint, full)) in [
        (&[("scan.mode", "latest")][..], Some(1), false),
        (&[("scan.snapshot-id", "1")][..], None, false),
        (&[("scan.timestamp-millis", "1")][..], None, false),
        (
            &[
                ("scan.mode", "from-snapshot-full"),
                ("scan.snapshot-id", "1"),
            ][..],
            None,
            true,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let table = table(&format!("memory:/stream-empty-start-{index}"), "none").await;
        let mut scan = with_options(&table, options).new_stream_scan().unwrap();
        assert!(scan.plan().await.unwrap().is_none(), "{options:?}");
        assert_eq!(scan.checkpoint(), checkpoint, "{options:?}");
        write_batch(&table, &make_batch(vec![1], vec![10])).await;
        let plan = scan.plan().await.unwrap().unwrap();
        assert_eq!(plan.snapshot_id(), Some(1), "{options:?}");
        assert!(
            plan.splits()
                .iter()
                .all(|split| split.is_streaming() != full),
            "{options:?}"
        );
        assert_eq!(values(&table, plan).await, vec![(1, 10)], "{options:?}");
        assert_eq!(scan.checkpoint(), Some(2), "{options:?}");
    }
}

#[tokio::test]
async fn latest_and_from_snapshot_start_without_an_initial_state() {
    for producer in ["none", "input"] {
        let table = table(
            &format!("memory:/stream-from-snapshot-{producer}"),
            producer,
        )
        .await;
        for id in 1..=3 {
            write_batch(&table, &make_batch(vec![id], vec![id * 10])).await;
        }
        let mut latest = with_options(&table, &[("scan.mode", "latest")])
            .new_stream_scan()
            .unwrap();
        assert!(latest.plan().await.unwrap().is_none(), "{producer}");
        assert_eq!(latest.checkpoint(), Some(4), "{producer}");
        for options in [
            &[("scan.mode", "from-snapshot"), ("scan.snapshot-id", "2")][..],
            &[("scan.snapshot-id", "2")][..],
        ] {
            let selected = with_options(&table, options);
            let mut scan = selected.new_stream_scan().unwrap();
            let plan = scan.plan().await.unwrap().unwrap();
            assert_eq!(plan.snapshot_id(), Some(2), "{producer}/{options:?}");
            assert!(plan.splits().iter().all(|split| split.is_streaming()));
            assert_eq!(values(&selected, plan).await, vec![(2, 20)], "{producer}");
            let plan = scan.plan().await.unwrap().unwrap();
            assert_eq!(values(&selected, plan).await, vec![(3, 30)], "{producer}");
            assert_eq!(scan.checkpoint(), Some(4));
        }

        for (id, fails) in [(4, false), (5, true)] {
            let mut scan = with_options(&table, &[("scan.snapshot-id", &id.to_string())])
                .new_stream_scan()
                .unwrap();
            for _ in 0..15 {
                assert!(scan.plan().await.unwrap().is_none(), "{producer}/{id}");
            }
            let result = scan.plan().await;
            if fails {
                let error = result.unwrap_err().to_string();
                assert!(error.contains("outside the available snapshots"), "{error}");
            } else {
                assert!(result.unwrap().is_none(), "{producer}/{id}");
            }
            assert_eq!(scan.checkpoint(), Some(id), "{producer}/{id}");
        }
        let result = with_options(
            &table,
            &[
                ("scan.mode", "from-snapshot-full"),
                ("scan.snapshot-id", "4"),
            ],
        )
        .new_stream_scan()
        .unwrap()
        .plan()
        .await;
        assert!(
            matches!(
                result,
                Err(paimon::Error::SnapshotNotExist { snapshot_id: 4 })
            ),
            "{producer}: {result:?}"
        );

        let manager = table.snapshot_manager();
        manager.delete_snapshot(1).await.unwrap();
        manager.write_earliest_hint(2).await.unwrap();
        for mode in ["from-snapshot", "from-snapshot-full"] {
            let selected = with_options(&table, &[("scan.mode", mode), ("scan.snapshot-id", "1")]);
            let mut scan = selected.new_stream_scan().unwrap();
            let plan = scan.plan().await.unwrap().unwrap();
            assert_eq!(plan.snapshot_id(), Some(2), "{producer}/{mode}");
            assert_eq!(scan.checkpoint(), Some(3), "{producer}/{mode}");
        }

        write_batch(&table, &make_batch(vec![4], vec![40])).await;
        let plan = latest.plan().await.unwrap().unwrap();
        assert_eq!(plan.snapshot_id(), Some(4), "{producer}");
        assert!(plan.splits().iter().all(|split| split.is_streaming()));
        assert_eq!(values(&table, plan).await, vec![(4, 40)], "{producer}");
        assert_eq!(latest.checkpoint(), Some(5), "{producer}");
    }
}

#[tokio::test]
async fn from_timestamp_starts_at_the_first_snapshot_at_or_after_it() {
    let table = table("memory:/stream-from-timestamp", "none").await;
    for id in 1..=4 {
        write_batch(&table, &make_batch(vec![id], vec![id * 10])).await;
    }
    for (id, time) in [(1, 1000), (2, 2000), (3, 2000), (4, 3000)] {
        patch_snapshot(&table, id, "timeMillis", time.into()).await;
    }
    for (timestamp, first, checkpoint) in [
        ("500", Some(1), Some(2)),
        ("2000", Some(2), Some(3)),
        ("2001", Some(4), Some(5)),
        ("3001", None, Some(5)),
    ] {
        for options in [
            &[
                ("scan.mode", "from-timestamp"),
                ("scan.timestamp-millis", timestamp),
            ][..],
            &[("scan.timestamp-millis", timestamp)][..],
        ] {
            let mut scan = with_options(&table, options).new_stream_scan().unwrap();
            let plan = scan.plan().await.unwrap();
            assert_eq!(
                plan.as_ref().and_then(Plan::snapshot_id),
                first,
                "{options:?}"
            );
            assert!(plan
                .iter()
                .flat_map(|plan| plan.splits())
                .all(|split| split.is_streaming()));
            assert_eq!(scan.checkpoint(), checkpoint, "{options:?}");
        }
    }

    table.snapshot_manager().delete_snapshot(3).await.unwrap();
    let mut scan = with_options(&table, &[("scan.timestamp-millis", "2500")])
        .new_stream_scan()
        .unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(4));
    assert_eq!(values(&table, plan).await, vec![(4, 40)]);
    assert_eq!(scan.checkpoint(), Some(5));
}

#[tokio::test]
async fn from_snapshot_full_keeps_row_kinds_across_restore() {
    let event = |kind: &str, id: i32, value: i32| (kind.to_string(), id, value);
    for producer in ["none", "input"] {
        for dv in ["false", "true"] {
            let name = format!("memory:/stream-row-kinds-{producer}-{dv}");
            let table = with_options(
                &table(&name, producer).await,
                &[("deletion-vectors.enabled", dv), ("write-only", "true")],
            );
            write_batch(&table, &make_batch(vec![1, 2], vec![10, 20])).await;
            write_batch(&table, &make_batch_with_kinds(vec![1], vec![11], vec![2])).await;
            write_batch(&table, &make_batch_with_kinds(vec![2], vec![20], vec![3])).await;
            let selected = with_options(
                &table,
                &[
                    ("scan.mode", "from-snapshot-full"),
                    ("scan.snapshot-id", "2"),
                ],
            );
            let mut scan = selected.new_stream_scan().unwrap();
            let plan = scan.plan().await.unwrap().unwrap();
            assert_eq!(plan.snapshot_id(), Some(2));
            assert!(plan.splits().iter().all(|split| !split.is_streaming()));
            assert_eq!(
                events(&selected, plan).await,
                vec![event("+I", 1, 11), event("+I", 2, 20)],
                "{producer}/{dv}"
            );
            let plan = scan.plan().await.unwrap().unwrap();
            assert!(plan.splits().iter().all(|split| split.is_streaming()));
            assert_eq!(
                events(&selected, plan).await,
                vec![event("-D", 2, 20)],
                "{producer}/{dv}"
            );

            write_batch(&table, &make_batch_with_kinds(vec![1], vec![12], vec![2])).await;
            let mut restored = selected.new_stream_scan().unwrap();
            restored.restore(scan.checkpoint()).unwrap();
            let plan = restored.plan().await.unwrap().unwrap();
            assert_eq!(
                events(&selected, plan).await,
                vec![event("+U", 1, 12)],
                "{producer}/{dv}"
            );
        }
    }
}

#[tokio::test]
async fn consumer_progress_overrides_the_startup_mode() {
    let table = table("memory:/stream-consumer-startup", "none").await;
    for id in 1..=3 {
        write_batch(&table, &make_batch(vec![id], vec![id * 10])).await;
    }
    table.consumer_manager().reset("job", 2).await.unwrap();
    for options in [
        &[("scan.mode", "latest")][..],
        &[
            ("scan.mode", "latest"),
            ("consumer.ignore-progress", "false"),
        ][..],
        &[
            ("scan.mode", "from-snapshot-full"),
            ("scan.snapshot-id", "1"),
        ][..],
        &[("scan.timestamp-millis", "1")][..],
        &[("scan.tag-name", "t")][..],
    ] {
        let selected = with_options(&table, &[options, &[("consumer-id", "job")]].concat());
        let mut scan = selected.new_stream_scan().unwrap();
        let plan = scan.plan().await.unwrap().unwrap();
        assert_eq!(plan.snapshot_id(), Some(2), "{options:?}");
        assert!(plan.splits().iter().all(|split| split.is_streaming()));
    }
}

#[tokio::test]
async fn ignoring_consumer_progress_uses_scan_mode_unless_explicitly_restored() {
    let table = table("memory:/stream-ignore-progress", "none").await;
    for id in 1..=3 {
        write_batch(&table, &make_batch(vec![id], vec![id * 10])).await;
    }
    let consumers = table.consumer_manager();
    consumers.reset("job", 100).await.unwrap();
    let selected = with_options(
        &table,
        &[
            ("consumer-id", "job"),
            ("consumer.ignore-progress", "true"),
            ("scan.mode", "from-snapshot"),
            ("scan.snapshot-id", "2"),
        ],
    );
    let mut scan = selected.new_stream_scan().unwrap();
    let mut restored = scan.clone();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(2));
    assert!(plan.splits()[0].is_streaming());
    assert_eq!(consumers.get("job").await.unwrap(), Some(100));

    restored.restore(Some(3)).unwrap();
    assert_eq!(
        restored.plan().await.unwrap().unwrap().snapshot_id(),
        Some(3)
    );
    restored.restore(None).unwrap();
    assert_eq!(
        restored.plan().await.unwrap().unwrap().snapshot_id(),
        Some(2)
    );

    scan.notify_checkpoint_complete(scan.checkpoint())
        .await
        .unwrap();
    assert_eq!(consumers.get("job").await.unwrap(), Some(3));

    let mut resumed = with_options(&table, &[("consumer-id", "job")])
        .new_stream_scan()
        .unwrap();
    let plan = resumed.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(3));
    assert!(plan.splits()[0].is_streaming());
}

#[tokio::test]
async fn ignoring_progress_with_consumer_id_still_persists_acknowledgements() {
    let table = table("memory:/stream-ignore-progress-ack", "none").await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    write_batch(&table, &make_batch(vec![2], vec![20])).await;
    let consumers = table.consumer_manager();
    consumers.reset("job", 1).await.unwrap();
    let selected = with_options(
        &table,
        &[
            ("consumer.ignore-progress", "TRUE"),
            ("scan.mode", "latest-full"),
        ],
    );
    let mut scan = selected.new_stream_scan().unwrap();
    scan.with_consumer_id("job").unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(2));
    assert!(!plan.splits()[0].is_streaming());
    assert_eq!(values(&table, plan).await, vec![(1, 10), (2, 20)]);
    assert_eq!(consumers.get("job").await.unwrap(), Some(1));
    scan.notify_checkpoint_complete(scan.checkpoint())
        .await
        .unwrap();
    assert_eq!(consumers.get("job").await.unwrap(), Some(3));
}

#[tokio::test]
async fn ignoring_consumer_progress_exposes_invalid_stream_startup_options() {
    let table = table("memory:/stream-ignore-progress-errors", "none").await;
    table.consumer_manager().reset("job", 1).await.unwrap();
    let selected = with_options(
        &table,
        &[
            ("consumer-id", "job"),
            ("consumer.ignore-progress", "true"),
            ("scan.tag-name", "t"),
        ],
    );
    let mut scan = selected.new_stream_scan().unwrap();
    assert!(matches!(
        scan.plan().await,
        Err(paimon::Error::DataInvalid { .. })
    ));
}

#[tokio::test]
async fn consumer_ignore_progress_is_parsed_only_when_restoring_consumer_progress() {
    let table = table("memory:/stream-invalid-ignore-progress", "none").await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    let selected = with_options(&table, &[("consumer.ignore-progress", "yes")]);
    let mut scan = selected.new_stream_scan().unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(1));
    assert!(!plan.splits()[0].is_streaming());

    let configured = with_options(&selected, &[("consumer-id", "job")]);
    let mut explicit = selected.new_stream_scan().unwrap();
    explicit.with_consumer_id("job").unwrap();
    for mut scan in [configured.new_stream_scan().unwrap(), explicit] {
        // A failed attempt must not mark consumer progress as restored.
        for _ in 0..2 {
            assert!(matches!(
                scan.plan().await,
                Err(paimon::Error::ConfigInvalid { .. })
            ));
        }
    }

    let mut restored = configured.new_stream_scan().unwrap();
    restored.restore(Some(1)).unwrap();
    let plan = restored.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(1));
    assert!(plan.splits()[0].is_streaming());
}

#[tokio::test]
async fn ignoring_consumer_progress_skips_a_corrupt_consumer_file() {
    let table = table("memory:/stream-corrupt-consumer", "none").await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    let directory = format!("{}/consumer", table.location());
    let file_io = table.file_io();
    file_io.mkdirs(&directory).await.unwrap();
    file_io
        .new_output(&format!("{directory}/consumer-job"))
        .unwrap()
        .write(bytes::Bytes::from_static(b"{"))
        .await
        .unwrap();

    let configured = with_options(&table, &[("consumer-id", "job")]);
    let disabled = with_options(&configured, &[("consumer.ignore-progress", "false")]);
    for selected in [&configured, &disabled] {
        let mut scan = selected.new_stream_scan().unwrap();
        assert!(matches!(
            scan.plan().await,
            Err(paimon::Error::DataInvalid { .. })
        ));
    }

    let mut scan = with_options(&configured, &[("consumer.ignore-progress", "true")])
        .new_stream_scan()
        .unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(1));
    assert!(!plan.splits()[0].is_streaming());
}

#[tokio::test]
async fn startup_options_fail_at_startup_and_invalid_ones_also_on_restore() {
    let table = table("memory:/stream-startup-errors", "none").await;
    for (options, unsupported, restorable) in [
        (&[("scan.mode", "from-snapshot-full")][..], false, false),
        (
            &[("scan.mode", "from-snapshot"), ("scan.tag-name", "t")][..],
            false,
            true,
        ),
        (&[("scan.tag-name", "t")][..], false, true),
        (&[("scan.watermark", "5")][..], false, true),
        (&[("scan.snapshot-id", "x")][..], false, true),
        (
            &[
                ("scan.mode", "incremental"),
                ("incremental-between-timestamp", "1,2"),
            ][..],
            false,
            true,
        ),
        (&[("incremental-between-timestamp", "1,2")][..], false, true),
        (&[("incremental-between", "1,2")][..], false, true),
        (&[("scan.mode", "latest-delta")][..], false, true),
        (&[("scan.version", "1")][..], true, true),
        (&[("scan.file-creation-time-millis", "1")][..], true, true),
        (&[("scan.creation-time-millis", "1")][..], true, true),
        // A single creation-time selector can be skipped on restore. Conflicting
        // selectors fail shared scan validation even with a checkpoint.
        (
            &[
                ("scan.snapshot-id", "1"),
                ("scan.file-creation-time-millis", "1"),
            ][..],
            false,
            false,
        ),
        (
            &[
                ("scan.timestamp-millis", "1"),
                ("scan.creation-time-millis", "1"),
            ][..],
            false,
            false,
        ),
        (&[("scan.mode", "compacted-full")][..], true, false),
    ] {
        let selected = with_options(&table, options);
        let result = selected.new_stream_scan().unwrap().plan().await;
        if unsupported {
            assert!(
                matches!(result, Err(paimon::Error::Unsupported { .. })),
                "{options:?}: {result:?}"
            );
        } else {
            assert!(
                matches!(result, Err(paimon::Error::DataInvalid { .. })),
                "{options:?}: {result:?}"
            );
        }
        let mut restored = selected.new_stream_scan().unwrap();
        restored.restore(Some(1)).unwrap();
        assert_eq!(restored.plan().await.is_ok(), restorable, "{options:?}");
    }
}

#[tokio::test]
async fn append_table_streams_from_each_startup_mode() {
    let name = "memory:/stream-append-startup";
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .build()
        .unwrap();
    let (file_io, table) = memory_table(name, TableSchema::new(0, &schema));
    setup_dirs(&file_io, name).await;
    persist_table_schema(&file_io, name, table.schema()).await;
    for id in 1..=3 {
        write_batch(&table, &make_batch(vec![id], vec![id * 10])).await;
    }
    let mut waiting = Vec::new();
    for (options, first, full, expected, checkpoint) in [
        (&[][..], Some(3), true, vec![(1, 10), (2, 20), (3, 30)], 4),
        (&[("scan.mode", "latest")][..], None, false, vec![], 4),
        (
            &[("scan.snapshot-id", "2")][..],
            Some(2),
            false,
            vec![(2, 20)],
            3,
        ),
        (
            &[
                ("scan.mode", "from-snapshot-full"),
                ("scan.snapshot-id", "2"),
            ][..],
            Some(2),
            true,
            vec![(1, 10), (2, 20)],
            3,
        ),
        (
            &[("scan.timestamp", "2000-01-01 00:00:00")][..],
            Some(1),
            false,
            vec![(1, 10)],
            2,
        ),
        (
            &[("scan.timestamp", "2999-01-01")][..],
            None,
            false,
            vec![],
            4,
        ),
    ] {
        let selected = with_options(&table, options);
        let mut scan = selected.new_stream_scan().unwrap();
        let plan = scan.plan().await.unwrap();
        assert_eq!(
            plan.as_ref().and_then(Plan::snapshot_id),
            first,
            "{options:?}"
        );
        assert_eq!(scan.checkpoint(), Some(checkpoint), "{options:?}");
        if let Some(plan) = plan {
            assert!(
                plan.splits()
                    .iter()
                    .all(|split| split.is_streaming() != full),
                "{options:?}"
            );
            assert_eq!(values(&selected, plan).await, expected, "{options:?}");
        } else {
            waiting.push((options, scan));
        }
    }
    write_batch(&table, &make_batch(vec![4], vec![40])).await;
    for (options, mut scan) in waiting {
        let plan = scan.plan().await.unwrap().unwrap();
        assert_eq!(plan.snapshot_id(), Some(4), "{options:?}");
        assert_eq!(values(&table, plan).await, vec![(4, 40)], "{options:?}");
    }
}

#[tokio::test]
async fn append_overwrite_follow_up_streams_added_files_only_when_enabled() {
    let name = "memory:/stream-append-overwrite";
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .build()
        .unwrap();
    let (file_io, table) = memory_table(name, TableSchema::new(0, &schema));
    setup_dirs(&file_io, name).await;
    persist_table_schema(&file_io, name, table.schema()).await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    let builder = table.new_write_builder().with_overwrite();
    let mut writer = builder.new_write().unwrap();
    writer
        .write_arrow_batch(&make_batch(vec![2], vec![20]))
        .await
        .unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    builder
        .new_commit()
        .overwrite(messages, None)
        .await
        .unwrap();

    let mut default_scan = table.new_stream_scan().unwrap();
    default_scan.restore(Some(2)).unwrap();
    assert!(default_scan.plan().await.unwrap().is_none());
    assert_eq!(default_scan.checkpoint(), Some(3));

    let enabled = with_options(&table, &[("streaming-read-append-overwrite", "true")]);
    let mut scan = enabled.new_stream_scan().unwrap();
    scan.restore(Some(2)).unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.snapshot_id(), Some(2));
    assert_eq!(values(&enabled, plan).await, vec![(2, 20)]);
    assert_eq!(scan.checkpoint(), Some(3));

    expire_into_changelog(&table, 2).await;
    scan.restore(Some(2)).unwrap();
    assert!(scan.plan().await.unwrap().is_none());
    assert_eq!(scan.checkpoint(), Some(2));

    // Dynamically override the producer to exercise the !stream_append_overwrite
    // guard independently of the append table's default Delta mode.
    let mut scan = with_options(&enabled, &[("changelog-producer", "input")])
        .new_stream_scan()
        .unwrap();
    scan.restore(Some(2)).unwrap();
    assert!(scan.plan().await.unwrap().is_none());
    assert_eq!(scan.checkpoint(), Some(2));
}
