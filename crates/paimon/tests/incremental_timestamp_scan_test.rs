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

use arrow_array::RecordBatch;
use common::incremental_helpers::{
    make_batch, make_batch_with_kinds, memory_table, persist_table_schema, pk_schema, setup_dirs,
    write_batch,
};
use futures::TryStreamExt;
use paimon::spec::{DataType, IntType, Schema, TableSchema};
use paimon::table::{GlobalIndexResult, Plan, ReadBuilder};
use paimon::table::{MergeAssignment, MergeSource, Table, WhenMatched, WhenNotMatched};
use paimon::Error::{DataInvalid, Unsupported};
use paimon::Result;
use std::collections::HashMap;
use std::sync::Arc;

async fn table(name: &str, mode: &str, producer: &str) -> Table {
    let mut schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .option("changelog-producer", producer);
    if mode == "pk" {
        schema = schema.primary_key(["id"]).option("bucket", "1");
    } else if mode == "partitioned" {
        schema = schema.partition_keys(["value"]);
    } else if mode == "evolution" {
        schema = schema
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true");
    }
    table_with_schema(name, TableSchema::new(0, &schema.build().unwrap())).await
}

async fn table_with_schema(name: &str, schema: TableSchema) -> Table {
    let path = format!("memory:/timestamp/{name}");
    let (io, table) = memory_table(&path, schema);
    setup_dirs(&io, &path).await;
    persist_table_schema(&io, &path, table.schema()).await;
    table
}

async fn set_time(table: &Table, time: i64) {
    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let mut json = serde_json::to_value(&snapshot).unwrap();
    json["timeMillis"] = time.into();
    table
        .file_io()
        .new_output(&table.snapshot_manager().snapshot_path(snapshot.id()))
        .unwrap()
        .write(serde_json::to_vec(&json).unwrap().into())
        .await
        .unwrap();
}

async fn append(table: &Table, time: i64, ids: Vec<i32>, values: Vec<i32>) {
    write_batch(table, &make_batch(ids, values)).await;
    set_time(table, time).await;
}

fn window(table: &Table, start: i64, end: i64) -> Table {
    table.copy_with_options(HashMap::from([
        ("scan.mode".into(), "incremental".into()),
        (
            "incremental-between-timestamp".into(),
            format!("{start},{end}"),
        ),
    ]))
}

async fn read(table: &Table, all_files: bool) -> (Option<i64>, Vec<(i32, i32)>) {
    read_batch(&table.new_read_builder(), all_files).await
}

async fn read_batch(
    builder: &paimon::table::ReadBuilder<'_>,
    all_files: bool,
) -> (Option<i64>, Vec<(i32, i32)>) {
    let scan = builder.new_scan();
    let scan = if all_files {
        scan.with_scan_all_files()
    } else {
        scan
    };
    let plan = scan.plan().await.unwrap();
    read_plan(builder, &plan).await
}

async fn read_plan(builder: &ReadBuilder<'_>, plan: &Plan) -> (Option<i64>, Vec<(i32, i32)>) {
    let batches: Vec<RecordBatch> = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        rows.extend(
            ids.values()
                .iter()
                .copied()
                .zip(values.values().iter().copied()),
        );
    }
    rows.sort_unstable();
    (plan.snapshot_id(), rows)
}

#[tokio::test]
async fn pinned_batch_scans_keep_their_files_and_events_after_an_append() {
    for mode in ["append", "pk", "evolution"] {
        let t = table(&format!("pinned-{mode}"), mode, "none").await;
        let write = |id, time| {
            let t = &t;
            async move {
                let builder = t.new_write_builder();
                let mut writer = builder.new_write().unwrap();
                writer
                    .write_arrow_batch(&make_batch(vec![id], vec![id * 10]))
                    .await
                    .unwrap();
                let mut messages = writer.prepare_commit().await.unwrap();
                messages[0].new_files[0].creation_time =
                    chrono::DateTime::from_timestamp_millis(time);
                let epoch = messages[0].new_files[0]
                    .creation_time_epoch_millis()
                    .unwrap()
                    .unwrap();
                builder.new_commit().commit(messages).await.unwrap();
                writer.close().await;
                set_time(t, epoch).await;
                epoch
            }
        };
        let base = write(1, 1_000_000_000_000).await;
        let second = write(2, 1_000_000_001_000).await;
        let head = t.snapshot_manager().get_snapshot(2).await.unwrap();
        let select =
            |key: &str, value: &str| t.copy_with_options([(key.into(), value.into())].into());
        let future = select("scan.creation-time-millis", &(base + 2000).to_string());
        let delta = select("scan.mode", "latest-delta");
        let mut empty = delta.new_read_builder();
        empty.with_snapshot(None);
        let mut fixed = delta.new_read_builder();
        fixed.with_snapshot(Some(&head));
        write(3, 1_000_000_002_000).await;
        assert_eq!(read(&delta, false).await.1, [(3, 30)]);
        assert_eq!(read_batch(&empty, false).await, (None, vec![]));
        assert_eq!(read_batch(&fixed, false).await.1, [(2, 20)]);
        assert_eq!(
            read_batch(future.new_read_builder().with_snapshot(Some(&head)), false).await,
            (Some(2), vec![])
        );
        for view in [
            select("scan.mode", "latest-delta"),
            select("scan.file-creation-time-millis", &second.to_string()),
            select("incremental-between", "1,2"),
            select("incremental-between", "1,3"),
            window(&t, base, base + 3000),
        ] {
            let mut builder = view.new_read_builder();
            builder.with_snapshot(Some(&head));
            assert_eq!(
                read_batch(&builder, false).await,
                (Some(2), vec![(2, 20)]),
                "{mode} {:?}",
                view.schema().options()
            );
            let files = builder.new_scan().plan_files().await.unwrap();
            assert_eq!(files.snapshot_id(), Some(2));
            assert_eq!(files.files().len(), 1);
        }
        assert_eq!(
            read_batch(t.new_read_builder().with_snapshot(Some(&head)), false)
                .await
                .1,
            [(1, 10), (2, 20)]
        );
    }
}

#[tokio::test]
async fn creation_time_search_starts_at_the_retained_branch_history() {
    let table = table("creation_retained", "append", "none").await;
    // The old branch's prefix can have later timestamps than the retained snapshots.
    for (id, time) in (1..).zip([100, 800, 900, 1000, 400, 500]) {
        append(&table, time, vec![id], vec![id * 10]).await;
    }
    table
        .snapshot_manager()
        .write_earliest_hint(5)
        .await
        .unwrap();
    let view = table.copy_with_options(HashMap::from([(
        "scan.creation-time-millis".into(),
        "450".into(),
    )]));
    let scan = view.new_read_builder().new_scan();
    assert_eq!(scan.plan().await.unwrap().snapshot_id(), Some(6));
    assert_eq!(scan.plan_files().await.unwrap().snapshot_id(), Some(6));
}

#[tokio::test]
async fn timestamp_window_excludes_files_before_fast_forward_boundary() {
    let table = table("retained", "append", "none").await;
    for id in 1..=4 {
        append(&table, i64::from(id) * 100, vec![id], vec![id * 10]).await;
    }
    // Fast-forward can leave older snapshot files in the directory.
    table
        .snapshot_manager()
        .write_earliest_hint(3)
        .await
        .unwrap();
    for mode in ["delta", "auto", "changelog"] {
        let selected = window(&table, 100, 400).copy_with_options(HashMap::from([(
            "incremental-between-scan-mode".into(),
            mode.into(),
        )]));
        let files = selected
            .new_read_builder()
            .new_scan()
            .plan_files()
            .await
            .unwrap();
        let expected = if mode == "changelog" {
            vec![]
        } else {
            vec![(3, 30), (4, 40)]
        };
        assert_eq!(files.snapshot_id(), Some(4));
        assert_eq!(files.files().len(), expected.len());
        assert_eq!(read(&selected, false).await, (Some(4), expected));
    }
}

#[tokio::test]
async fn timestamp_options_select_events_and_preserve_end_snapshot() {
    for mode in ["append", "pk", "evolution"] {
        let table = table(mode, mode, "none").await;
        append(&table, 100, vec![1, 2], vec![10, 20]).await;
        append(&table, 200, vec![1, 3], vec![11, 30]).await;
        append(&table, 200, vec![1, 4], vec![12, 40]).await;
        let builder = table.new_write_builder().with_overwrite();
        let mut writer = builder.new_write().unwrap();
        writer
            .write_arrow_batch(&make_batch(vec![9], vec![90]))
            .await
            .unwrap();
        builder
            .new_commit()
            .overwrite(writer.prepare_commit().await.unwrap(), None)
            .await
            .unwrap();
        writer.close().await;
        set_time(&table, 300).await;
        append(&table, 400, vec![5], vec![50]).await;
        let head = table.snapshot_manager().get_snapshot(5).await.unwrap();
        for (start, end, snapshot, expected) in [
            (100, 200, Some(3), vec![(1, 11), (1, 12), (3, 30), (4, 40)]),
            (200, 300, Some(4), vec![]),
            (100, 300, Some(4), vec![(1, 11), (1, 12), (3, 30), (4, 40)]),
            (100, 150, Some(1), vec![]),
            (0, 100, Some(1), vec![(1, 10), (2, 20)]),
            (200, 400, Some(5), vec![(5, 50)]),
            (100, 100, None, vec![]),
            (400, 500, Some(5), vec![]),
            (500, 600, None, vec![]),
            (0, 50, None, vec![]),
        ] {
            let selected = window(&table, start, end);
            let mut pinned = selected.new_read_builder();
            pinned.with_snapshot(Some(&head));
            assert_eq!(
                read_batch(&pinned, false).await,
                (snapshot, expected.clone())
            );
            for all_files in [false, true] {
                let (actual_snapshot, rows) = read(&selected, all_files).await;
                assert_eq!(actual_snapshot, snapshot, "{mode}: ({start},{end}]");
                assert_eq!(rows, expected, "{mode}: ({start},{end}]");
            }
            let plan = selected.new_read_builder().new_scan().plan().await.unwrap();
            let files = selected
                .new_read_builder()
                .new_scan()
                .plan_files()
                .await
                .unwrap();
            assert_eq!(files.snapshot_id(), snapshot);
            let mut actual_names = files
                .files()
                .iter()
                .map(|entry| entry.file().file_name.clone())
                .collect::<Vec<_>>();
            let mut expected_names = plan
                .splits()
                .iter()
                .flat_map(|split| split.data_files())
                .map(|file| file.file_name.clone())
                .collect::<Vec<_>>();
            actual_names.sort();
            expected_names.sort();
            assert_eq!(
                actual_names, expected_names,
                "file events {mode}: ({start},{end}]"
            );
            let scan_stats = plan.stats().clone();
            assert_eq!(plan.snapshot_id(), snapshot);
            assert_eq!(scan_stats.final_splits, plan.splits().len());
            assert_eq!(
                scan_stats.planned_data_file_bytes,
                plan.planned_data_file_bytes()
            );
        }
    }
}

#[tokio::test]
async fn timestamp_auto_uses_physical_changelog_and_preserves_retracts() {
    let table = table("changelog", "pk", "input").await;
    append(&table, 100, vec![1], vec![10]).await;
    write_batch(
        &table,
        &make_batch_with_kinds(vec![1, 1, 2], vec![10, 11, 20], vec![1, 2, 0]),
    )
    .await;
    set_time(&table, 200).await;
    append(&table, 300, vec![3], vec![30]).await;
    let selected = window(&table, 100, 300);
    let builder = selected.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let files = builder.new_scan().plan_files().await.unwrap();
    assert_eq!(files.snapshot_id(), Some(3));
    let actual_names = files
        .files()
        .iter()
        .map(|entry| entry.file().file_name.as_str())
        .collect::<Vec<_>>();
    let expected_names = plan
        .splits()
        .iter()
        .flat_map(|split| split.data_files())
        .map(|file| file.file_name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        actual_names, expected_names,
        "AUTO must select physical changelog files"
    );
    let scan_stats = plan.stats().clone();
    assert_eq!(plan.snapshot_id(), Some(3));
    assert!(plan.splits().iter().all(|split| split.snapshot_id() == 3));
    assert!(scan_stats.manifest_entries_read >= 2);
    let batches: Vec<RecordBatch> = builder
        .new_read()
        .unwrap()
        .to_arrow_with_row_kind(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut kinds = Vec::new();
    for batch in batches {
        kinds.extend(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .iter()
                .map(|kind| kind.unwrap().to_owned()),
        );
    }
    kinds.sort();
    assert_eq!(kinds, vec!["+I", "+I", "+U", "-U"]);
    assert_eq!(
        read(&window(&table, 100, 200), false).await,
        (Some(2), vec![(1, 10), (1, 11), (2, 20)])
    );
    assert_eq!(read(&table, false).await.1, vec![(1, 11), (2, 20), (3, 30)]);
}

#[tokio::test]
async fn timestamp_windows_are_validated_before_reading_current_data() {
    let table = table("validation", "append", "none").await;
    append(&table, 100, vec![1], vec![10]).await;
    for options in [
        HashMap::from([("incremental-between-timestamp".into(), "200,100".into())]),
        HashMap::from([("incremental-between-timestamp".into(), "one,200".into())]),
        HashMap::from([("incremental-between-timestamp".into(), "100,200,300".into())]),
        HashMap::from([("scan.mode".into(), "incremental".into())]),
        HashMap::from([
            ("incremental-between-timestamp".into(), "0,200".into()),
            ("scan.snapshot-id".into(), "1".into()),
        ]),
        HashMap::from([
            ("incremental-between-timestamp".into(), "0,200".into()),
            ("scan.mode".into(), "from-timestamp".into()),
        ]),
    ] {
        let selected = table.copy_with_options(options);
        let error = selected
            .new_read_builder()
            .new_scan()
            .plan()
            .await
            .unwrap_err();
        assert!(matches!(error, paimon::Error::DataInvalid { .. }));
    }
    let selected = table
        .copy_with_time_travel(HashMap::from([(
            "incremental-between-timestamp".into(),
            "0,100".into(),
        )]))
        .await
        .unwrap();
    assert_eq!(read(&selected, false).await.1, vec![(1, 10)]);
}

#[tokio::test]
async fn empty_and_equal_windows_do_not_select_latest_data() {
    let table = table("empty", "append", "none").await;
    for (start, end) in [(100, 100), (0, 100), (200, 100)] {
        assert_eq!(
            read(&window(&table, start, end), false).await,
            (None, vec![])
        );
    }
    append(&table, 100, vec![1], vec![10]).await;
    assert_eq!(read(&window(&table, 100, 100), false).await, (None, vec![]));
    let selected = window(&table, 100, 100).copy_with_options(HashMap::from([(
        "query-auth.enabled".into(),
        "true".into(),
    )]));
    assert!(selected.new_read_builder().new_scan().plan().await.is_err());
}

#[tokio::test]
async fn core_merge_reads_only_the_timestamp_window_and_keeps_source_independent() {
    let target = table("merge_target", "evolution", "none").await;
    let source = table("merge_source", "append", "none").await;
    append(&target, 100, vec![1], vec![10]).await;
    append(&source, 100, vec![1], vec![-1]).await;
    append(&source, 200, vec![1, 2], vec![11, 20]).await;
    append(&source, 300, vec![3], vec![30]).await;
    let builder = target.new_write_builder();
    let messages = builder
        .new_update()
        .unwrap()
        .merge_into(
            MergeSource::table(Arc::new(window(&source, 100, 200))),
            vec![("id".into(), "id".into())],
            vec![WhenMatched {
                condition: None,
                delete: false,
                assignments: vec![(
                    "value".into(),
                    MergeAssignment::SourceColumn("value".into()),
                )],
            }],
            vec![WhenNotMatched {
                condition: None,
                assignments: vec![
                    ("id".into(), MergeAssignment::SourceColumn("id".into())),
                    (
                        "value".into(),
                        MergeAssignment::SourceColumn("value".into()),
                    ),
                ],
            }],
        )
        .await
        .unwrap();
    builder.new_commit().commit(messages).await.unwrap();
    assert_eq!(read(&target, false).await.1, vec![(1, 11), (2, 20)]);
    assert_eq!(
        read(&source, false).await.1,
        vec![(1, -1), (1, 11), (2, 20), (3, 30)]
    );
}

#[tokio::test]
async fn expired_prefix_is_excluded_from_timestamp_history() {
    let table = table("expired_prefix", "append", "none").await;
    for (time, id) in [(100, 1), (200, 2), (300, 3)] {
        append(&table, time, vec![id], vec![id * 10]).await;
    }
    table
        .file_io()
        .delete_file(&table.snapshot_manager().snapshot_path(1))
        .await
        .unwrap();
    assert_eq!(
        read(&window(&table, 0, 250), false).await,
        (Some(2), vec![(2, 20)])
    );
}

#[tokio::test]
async fn invalid_source_window_fails_before_target_file_staging() {
    let target = table("failed_merge_target", "evolution", "none").await;
    let source = table("failed_merge_source", "append", "none").await;
    append(&target, 100, vec![1], vec![10]).await;
    append(&source, 100, vec![1], vec![11]).await;
    let builder = target.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let bucket_path = plan.splits()[0].bucket_path();
    let before_files = target
        .file_io()
        .list_status(bucket_path)
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.path)
        .collect::<std::collections::HashSet<_>>();
    let error = target
        .new_write_builder()
        .new_update()
        .unwrap()
        .merge_into(
            MergeSource::table(Arc::new(window(&source, 200, 100))),
            vec![("id".into(), "id".into())],
            vec![WhenMatched {
                condition: None,
                delete: false,
                assignments: vec![(
                    "value".into(),
                    MergeAssignment::SourceColumn("value".into()),
                )],
            }],
            Vec::new(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, paimon::Error::DataInvalid { message, .. } if message.contains("Ending timestamp"))
    );
    assert_eq!(
        target
            .snapshot_manager()
            .get_latest_snapshot_id()
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        target
            .file_io()
            .list_status(bucket_path)
            .await
            .unwrap()
            .into_iter()
            .map(|s| s.path)
            .collect::<std::collections::HashSet<_>>(),
        before_files
    );
}

async fn bucket_record_count(table: &Table) -> i64 {
    let rows = table
        .new_system_read("buckets")
        .unwrap()
        .read()
        .await
        .unwrap();
    let counts = rows
        .column_by_name("record_count")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    counts.values().iter().sum()
}

#[tokio::test]
async fn buckets_ignore_file_creation_time() {
    let t = table("buckets", "append", "none").await;
    write_batch(&t, &make_batch(vec![1], vec![10])).await;
    assert_eq!(bucket_record_count(&t).await, 1);
    let selected = t.copy_with_options(HashMap::from([(
        "scan.file-creation-time-millis".into(),
        "9999999999999".into(),
    )]));
    assert!(selected
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .unwrap()
        .splits()
        .is_empty());
    assert_eq!(bucket_record_count(&selected).await, 1);
}

#[tokio::test]
async fn buckets_report_the_complete_snapshot_for_incremental_reads() {
    let t = table("buckets-delta", "append", "none").await;
    write_batch(&t, &make_batch(vec![1], vec![10])).await;
    write_batch(&t, &make_batch(vec![2], vec![20])).await;
    assert_eq!(bucket_record_count(&t).await, 2);
    let selected = t.copy_with_options(HashMap::from([(
        "incremental-between".into(),
        "1,2".into(),
    )]));
    assert_eq!(bucket_record_count(&selected).await, 2);
}

#[tokio::test]
async fn manual_compaction_includes_pk_files_before_the_incremental_window() {
    let t = table("compact", "pk", "none").await;
    write_batch(&t, &make_batch(vec![1], vec![10])).await;
    write_batch(&t, &make_batch(vec![1], vec![20])).await;
    let selected = t.copy_with_options(HashMap::from([(
        "incremental-between".into(),
        "1,2".into(),
    )]));
    let compact = selected.new_compact_builder();
    let plan = compact.new_planner().unwrap().plan().await.unwrap();
    assert_eq!(plan.tasks().len(), 1);
    let task = &plan.tasks()[0];
    assert_eq!(task.files().len(), 2);
    compact.new_executor().unwrap().execute(task).await.unwrap();
}

async fn tag(table: &Table, name: &str, id: i64) -> paimon::spec::Snapshot {
    let snapshot = table.snapshot_manager().get_snapshot(id).await.unwrap();
    table.tag_manager().create(name, &snapshot).await.unwrap();
    snapshot
}

fn with_option(table: &Table, key: &str, value: &str) -> Table {
    table.copy_with_options([(key.into(), value.into())].into())
}

fn between(table: &Table, range: &str) -> Table {
    with_option(table, "incremental-between", range)
}

fn diff_mode(table: &Table) -> Table {
    with_option(table, "incremental-between-scan-mode", "diff")
}

#[track_caller]
fn assert_unsupported<T>(result: Result<T>) {
    let error = result.err().expect("expected an unsupported scan");
    assert!(matches!(error, Unsupported { .. }), "{error}");
}

async fn assert_same_snapshot_diff(reader: &ReadBuilder<'_>, id: i64, count: usize) -> Result<()> {
    let scan = reader.new_scan();
    let plan = scan.plan().await?;
    assert_eq!(plan.snapshot_id(), Some(id));
    assert!(plan.splits().is_empty());
    assert_eq!(plan.stats().manifest_entries_read, 0);
    let files = scan.plan_files().await?;
    assert_eq!(
        (files.snapshot_id(), files.files().len()),
        (Some(id), count)
    );
    assert!(!scan.list_partition_entries().await?.is_empty());
    Ok(())
}

async fn assert_pk_row_id_filter_rejected(diff: &Table) {
    use paimon::spec::{BigIntType, Datum, Predicate, PredicateOperator};

    let mut filtered = diff.new_read_builder();
    filtered.with_filter(Predicate::Leaf {
        column: "_ROW_ID".into(),
        index: 2,
        data_type: DataType::BigInt(BigIntType::new()),
        op: PredicateOperator::Eq,
        literals: vec![Datum::Long(1)],
    });
    let err = filtered.new_scan().plan().await.unwrap_err();
    assert!(matches!(err, Unsupported { message } if message.contains("_ROW_ID")));
}

#[tokio::test]
async fn configured_diff_compares_endpoints_and_respects_the_captured_head() -> Result<()> {
    for kind in ["append", "pk"] {
        let t = table(&format!("diff-{kind}"), kind, "none").await;
        append(&t, 100, vec![1, 2, 3], vec![10, 20, 30]).await;
        append(&t, 200, vec![1, 2], vec![11, 21]).await;
        let expected = if kind == "pk" {
            // Key 1 changes twice, key 2 reverts, key 3 is deleted and key 4 is new.
            let changes =
                make_batch_with_kinds(vec![1, 2, 3, 4], vec![12, 20, 30, 40], vec![2, 2, 3, 0]);
            write_batch(&t, &changes).await;
            vec![(1, 12), (4, 40)]
        } else {
            write_batch(&t, &make_batch(vec![4], vec![40])).await;
            vec![(1, 11), (2, 21), (4, 40)]
        };
        set_time(&t, 300).await;
        append(&t, 400, vec![5], vec![50]).await;
        let first = tag(&t, "before_release", 1).await;
        let mid = tag(&t, "mid", 2).await;
        tag(&t, "alias", 1).await;
        let third = tag(&t, "after_release", 3).await;
        let diff = diff_mode(&t);
        for view in [between(&diff, "1,3"), window(&diff, 100, 300)] {
            let mut reader = view.new_read_builder();
            let plan = reader.new_scan().plan().await?;
            assert_eq!(read_plan(&reader, &plan).await, (Some(3), expected.clone()));
            assert!(plan.splits().iter().all(|s| !s.is_streaming()));
            if kind == "pk" {
                assert_unsupported(plan.splits()[0].serialize_split_v1());
            }
            reader.with_snapshot(Some(&mid));
            assert_eq!(
                read_batch(&reader, false).await,
                (Some(2), vec![(1, 11), (2, 21)])
            );
            let files = reader.new_scan().plan_files().await?;
            assert_eq!((files.snapshot_id(), files.files().len()), (Some(2), 2));
            reader.with_snapshot(Some(&first));
            assert_same_snapshot_diff(&reader, 1, 1).await?;
        }
        let full = window(&diff, 0, 300);
        let after = if kind == "pk" {
            vec![(1, 12), (2, 20), (4, 40)]
        } else {
            vec![(1, 10), (1, 11), (2, 20), (2, 21), (3, 30), (4, 40)]
        };
        assert_eq!(read(&full, false).await, (Some(3), after));
        let future = between(&diff, "2,3");
        let mut reader = future.new_read_builder();
        reader.with_snapshot(Some(&first));
        assert_eq!(read_batch(&reader, false).await, (None, vec![]));
        let scan = reader.new_scan();
        let files = scan.plan_files().await?;
        assert_eq!(files.snapshot_id(), None);
        assert!(files.files().is_empty());
        assert!(scan.list_partition_entries().await?.is_empty());

        // The captured end and both tags survive expiration of the snapshot files.
        for id in [1, 3] {
            t.snapshot_manager().delete_snapshot(id).await?;
        }
        let changes = if kind == "pk" {
            vec![(1, 12), (2, 20), (4, 40)]
        } else {
            vec![(4, 40)]
        };
        for pinned in [between(&diff, "2,4"), window(&diff, 200, 400)] {
            let mut reader = pinned.new_read_builder();
            reader.with_snapshot(Some(&third));
            assert_eq!(read_batch(&reader, false).await, (Some(3), changes.clone()));
            let files = reader.new_scan().plan_files().await?;
            assert_eq!((files.snapshot_id(), files.files().len()), (Some(3), 3));
        }
        for (start, end, id, count) in [(200, 250, 2, 2), (300, 400, 3, 3)] {
            let pinned = window(&diff, start, end);
            let mut reader = pinned.new_read_builder();
            reader.with_snapshot(Some(&third));
            assert_same_snapshot_diff(&reader, id, count).await?;
        }
        let missing = between(&diff, "3,4");
        assert!(matches!(
            missing.new_read_builder().new_scan().plan().await,
            Err(paimon::Error::SnapshotNotExist { snapshot_id: 3 })
        ));
        let mut reader = missing.new_read_builder();
        reader.with_snapshot(Some(&third));
        assert_same_snapshot_diff(&reader, 3, 3).await?;

        let release = "before_release,after_release";
        for (range, head, end, count, rows) in [
            (release, None, Some(3), 3, expected),
            (release, Some(&mid), Some(2), 2, vec![(1, 11), (2, 21)]),
            (release, Some(&first), None, 0, vec![]),
            ("mid,after_release", Some(&first), None, 0, vec![]),
            ("before_release,alias", None, None, 0, vec![]),
        ] {
            let view = between(&t, range);
            let mut reader = view.new_read_builder();
            if let Some(head) = head {
                reader.with_snapshot(Some(head));
            }
            let scan = reader.new_scan();
            let plan = scan.plan().await?;
            let actual = read_plan(&reader, &plan).await;
            assert_eq!(actual, (end, rows), "{kind} {range}");
            assert!(plan.splits().iter().all(|s| !s.is_streaming()));
            let files = scan.plan_files().await?;
            assert_eq!((files.snapshot_id(), files.files().len()), (end, count));
            if kind == "pk" && end.is_some() {
                assert_unsupported(plan.splits()[0].serialize_split_v1());
            }
        }
        let reversed = between(&t, "after_release,before_release");
        let result = reversed.new_read_builder().new_scan().plan().await;
        assert!(matches!(result, Err(DataInvalid { message, .. }) if message.contains("Tag end")));
    }
    Ok(())
}

#[tokio::test]
async fn timestamp_diff_keeps_the_captured_first_snapshot_after_expiration() -> Result<()> {
    async fn assert_only_first(reader: &ReadBuilder<'_>) -> Result<()> {
        assert_eq!(read_batch(reader, false).await, (Some(1), vec![(1, 10)]));
        let files = reader.new_scan().plan_files().await?;
        assert_eq!((files.snapshot_id(), files.files().len()), (Some(1), 1));
        Ok(())
    }

    for kind in ["append", "pk", "evolution"] {
        let t = table(&format!("pinned-first-{kind}"), kind, "none").await;
        append(&t, 100, vec![1], vec![10]).await;
        let first = tag(&t, "keep", 1).await;
        append(&t, 200, vec![2], vec![20]).await;

        let diff = diff_mode(&t);
        let full = window(&diff, 0, 250);
        let mut reader = full.new_read_builder();
        reader.with_snapshot(Some(&first));
        assert_only_first(&reader).await?;
        t.snapshot_manager().delete_snapshot(1).await?;
        assert_only_first(&reader).await?;

        let same = window(&diff, 100, 250);
        let mut reader = same.new_read_builder();
        reader.with_snapshot(Some(&first));
        assert_same_snapshot_diff(&reader, 1, 1).await?;

        for empty in [window(&diff, 150, 250), window(&diff, 0, 50)] {
            let mut reader = empty.new_read_builder();
            reader.with_snapshot(Some(&first));
            assert_eq!(read_batch(&reader, false).await, (None, vec![]));
            let files = reader.new_scan().plan_files().await?;
            assert_eq!((files.snapshot_id(), files.files().len()), (None, 0));
        }

        let reversed = window(&diff, 250, 0);
        let mut reader = reversed.new_read_builder();
        reader.with_snapshot(Some(&first));
        let scan = reader.new_scan();
        assert!(matches!(scan.plan().await, Err(DataInvalid { .. })));
        assert!(matches!(scan.plan_files().await, Err(DataInvalid { .. })));
    }
    Ok(())
}

#[tokio::test]
async fn configured_diff_checks_retention_and_empty_windows() -> Result<()> {
    async fn assert_empty(view: &Table) -> Result<()> {
        let scan = view.new_read_builder().new_scan();
        let plan = scan.plan().await?;
        assert_eq!(plan.snapshot_id(), None);
        assert!(plan.splits().is_empty());
        let files = scan.plan_files().await?;
        assert_eq!(files.snapshot_id(), None);
        assert!(files.files().is_empty());
        assert!(view.list_partitions().await?.is_empty());
        Ok(())
    }

    for kind in ["append", "pk", "evolution"] {
        let t = table(&format!("diff-retention-{kind}"), kind, "none").await;
        let diff = diff_mode(&t);
        assert_empty(&between(&diff, "1,2")).await?;
        assert_empty(&window(&diff, 100, 200)).await?;
        for id in 1..=3 {
            append(&t, i64::from(id) * 100, vec![id], vec![id * 10]).await;
        }
        for (view, reason) in [
            (between(&diff, "0,2"), "out of available snapshotId range"),
            (between(&diff, "1,4"), "out of available snapshotId range"),
            (between(&diff, "2,1"), "Ending snapshotId"),
            (window(&diff, 200, 100), "Ending timestamp"),
        ] {
            let scan = view.new_read_builder().new_scan();
            for err in [scan.plan().await.err(), scan.plan_files().await.err()] {
                assert!(
                    matches!(err, Some(DataInvalid { message, .. }) if message.contains(reason))
                );
            }
        }
        for empty in [
            between(&diff, "1,1"),
            window(&diff, 100, 100),
            window(&diff, 0, 90),
            window(&diff, 310, 400),
        ] {
            assert_empty(&empty).await?;
        }
        let same = window(&diff, 110, 190);
        assert_same_snapshot_diff(&same.new_read_builder(), 1, 1).await?;
        assert_eq!(same.list_partitions().await?.len(), 1);
        let first = t.snapshot_manager().get_snapshot(1).await?;
        let ids = between(&diff, "1,3");
        let mut pinned = ids.new_read_builder();
        pinned.with_snapshot(Some(&first));
        assert_same_snapshot_diff(&pinned, 1, 1).await?;
        let full = window(&diff, 0, 250);
        assert_eq!(read(&full, false).await, (Some(2), vec![(1, 10), (2, 20)]));
        t.snapshot_manager().delete_snapshot(1).await?;
        let expired = between(&diff, "1,3");
        let scan = expired.new_read_builder().new_scan();
        let err = scan.plan().await.unwrap_err();
        assert!(matches!(err, DataInvalid { message, .. } if message.contains("range [2, 3]")));
        // Event scans can still start at EARLIEST - 1.
        assert_eq!(
            read(&between(&t, "1,3"), false).await,
            (Some(3), vec![(2, 20), (3, 30)])
        );
        assert_same_snapshot_diff(&full.new_read_builder(), 2, 2).await?;
        assert_eq!(full.list_partitions().await?.len(), 1);
        for view in [between(&diff, "2,3"), window(&diff, 0, 300)] {
            assert_eq!(read(&view, false).await, (Some(3), vec![(3, 30)]));
        }
    }
    Ok(())
}

#[tokio::test]
async fn configured_diff_checks_restrictions_before_skipping_equal_endpoints() -> Result<()> {
    for kind in ["append", "pk", "evolution"] {
        let t = table(&format!("diff-equal-{kind}"), kind, "none").await;
        append(&t, 100, vec![1], vec![10]).await;
        append(&t, 200, vec![2], vec![20]).await;
        let same = diff_mode(&window(&t, 110, 190));
        let reader = same.new_read_builder();

        // Only file planning needs the end manifest list for equal endpoints.
        let manager = t.snapshot_manager();
        let first = manager.get_snapshot(1).await?;
        t.file_io()
            .delete_file(&manager.manifest_path(first.delta_manifest_list()))
            .await?;
        let scan = reader.new_scan();
        let plan = scan.plan().await?;
        assert_eq!(plan.snapshot_id(), Some(1));
        assert!(plan.splits().is_empty());
        assert!(scan.plan_files().await.is_err());

        let shuffle = reader.new_scan().with_chunk_shuffle(1, 2);
        if kind == "evolution" {
            assert_unsupported(shuffle?.plan().await);
            continue;
        }
        assert_unsupported(reader.new_scan().with_row_ranges(vec![]).plan().await);
        if kind == "pk" {
            assert_unsupported(shuffle);
            assert_unsupported(reader.new_scan().with_shard(0, 2)?.plan().await);
            assert_pk_row_id_filter_rejected(&same).await;
            let partial = with_option(&same, "merge-engine", "partial-update");
            assert_unsupported(partial.new_read_builder().new_scan().plan().await);
            assert_unsupported(same.new_system_read("audit_log")?.read().await);
        }
    }
    Ok(())
}

#[tokio::test]
async fn configured_diff_lists_all_end_partitions_including_unchanged_files() -> Result<()> {
    let t = table("tag-parts", "partitioned", "none").await;
    append(&t, 100, vec![1], vec![1]).await;
    append(&t, 200, vec![2], vec![2]).await;
    let expected = t.list_partitions().await?;
    // DIFF sees the replacement file, while the event scan sees the original append.
    let builder = t.new_write_builder().with_overwrite();
    let mut writer = builder.new_write()?;
    let batch = make_batch(vec![20], vec![2]);
    writer.write_arrow_batch(&batch).await?;
    let messages = writer.prepare_commit().await?;
    builder.new_commit().overwrite(messages, None).await?;
    writer.close().await;
    set_time(&t, 300).await;
    let end_files = t.new_read_builder().new_scan().plan_files().await?;
    append(&t, 400, vec![3], vec![3]).await;
    tag(&t, "start", 1).await;
    tag(&t, "end", 3).await;
    let tagged = between(&t, "start,end");
    let diff = diff_mode(&t);
    let same = window(&diff, 310, 390);
    assert_eq!(same.list_partitions().await?, expected);
    let files = same.new_read_builder().new_scan().plan_files().await?;
    assert_eq!(files.files(), end_files.files());
    for view in [
        tagged.clone(),
        between(&diff, "1,3"),
        window(&diff, 100, 300),
    ] {
        assert_eq!(read(&view, false).await, (Some(3), vec![(20, 2)]));
        assert_eq!(view.list_partitions().await?, expected);
        let files = view.new_read_builder().new_scan().plan_files().await?;
        assert_eq!(files.snapshot_id(), Some(3));
        assert_eq!(files.files(), end_files.files());
    }
    let full = window(&diff, 0, 300);
    assert_eq!(read(&full, false).await, (Some(3), vec![(1, 1), (20, 2)]));
    assert_eq!(full.list_partitions().await?, expected);
    let files = full.new_read_builder().new_scan().plan_files().await?;
    assert_eq!(files.files(), end_files.files());
    let events = with_option(&tagged, "incremental-between-tag-to-snapshot", "true");
    assert_eq!(read(&events, false).await, (Some(3), vec![(2, 2)]));
    assert_eq!(events.list_partitions().await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn tag_diff_modes_are_resolved_after_tag_lookup() -> Result<()> {
    let mode = |t: &Table, value: &str| with_option(t, "incremental-between-scan-mode", value);
    for kind in ["append", "pk", "evolution"] {
        let t = table(&format!("tag-modes-{kind}"), kind, "none").await;
        for id in 1..=3 {
            append(&t, i64::from(id) * 100, vec![id], vec![id * 10]).await;
        }
        for (view, expected) in [
            (between(&t, "1,2"), vec![(2, 20)]),
            (window(&t, 100, 200), vec![(2, 20)]),
            (window(&t, 0, 200), vec![(1, 10), (2, 20)]),
        ] {
            let diff = diff_mode(&view);
            assert_eq!(read(&diff, false).await, (Some(2), expected));
            let files = diff.new_read_builder().new_scan().plan_files().await?;
            assert_eq!((files.snapshot_id(), files.files().len()), (Some(2), 2));
            assert_eq!(diff.list_partitions().await?.len(), 1);
        }

        // Numeric-looking tags take precedence over the snapshot IDs.
        tag(&t, "1", 2).await;
        tag(&t, "2", 3).await;
        let tagged = between(&t, "1,2");
        for value in ["auto", "delta", "changelog", "diff"] {
            let view = mode(&tagged, value);
            assert_eq!(read(&view, false).await, (Some(3), vec![(3, 30)]));
        }
        let files = tagged.new_read_builder().new_scan().plan_files().await?;
        assert_eq!(files.files().len(), 3);
        let events = with_option(&tagged, "incremental-between-tag-to-snapshot", "true");
        let scan = events.new_read_builder().new_scan();
        assert!(scan.plan().await?.splits()[0].is_streaming());
        assert_eq!(scan.plan_files().await?.files().len(), 1);
        let invalid = mode(&events, "diff");
        let scan = invalid.new_read_builder().new_scan();
        assert_unsupported(scan.plan().await);
        assert_unsupported(scan.plan_files().await);

        for (range, value, reason) in [
            ("1,missing_tag", "diff", "Didn't find two tags"),
            ("3,1", "diff", "Ending snapshotId"),
            ("1,2", "invalid", "incremental-between-scan-mode"),
        ] {
            let view = mode(&between(&t, range), value);
            let scan = view.new_read_builder().new_scan();
            for err in [scan.plan().await.err(), scan.plan_files().await.err()] {
                let err = err.expect("expected an invalid range or scan mode");
                assert!(matches!(err, DataInvalid { message, .. } if message.contains(reason)));
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn configured_diff_validates_split_selections_and_merge_engines() -> Result<()> {
    for kind in ["append", "pk"] {
        let t = table(&format!("tag-selections-{kind}"), kind, "none").await;
        append(&t, 100, vec![1], vec![10]).await;
        append(&t, 200, vec![2, 3, 4, 5], vec![20, 30, 40, 50]).await;
        tag(&t, "2026-02-01", 1).await;
        tag(&t, "2026-02-02", 2).await;
        let tagged = between(&t, "2026-02-01,2026-02-02");
        let ids = between(&t, "1,2");
        let supplied = GlobalIndexResult::from_splits(Some(1), vec![]);
        assert_unsupported(
            ids.new_read_builder()
                .new_scan()
                .with_global_index_result(supplied),
        );
        let auto = with_option(&t, "incremental-to-auto-tag", "2026-02-02");
        let all = [(1, 10), (2, 20), (3, 30), (4, 40), (5, 50)];
        let changed = &all[1..];
        for (diff, expected) in [
            (tagged, changed),
            (auto, changed),
            (diff_mode(&ids), changed),
            (diff_mode(&window(&t, 100, 200)), changed),
            (diff_mode(&window(&t, 0, 200)), &all[..]),
        ] {
            let reader = diff.new_read_builder();
            for supplied in [
                GlobalIndexResult::from_splits(Some(1), vec![]),
                GlobalIndexResult::from_row_ranges(vec![]),
            ] {
                assert_unsupported(reader.new_scan().with_global_index_result(supplied));
            }
            assert_unsupported(reader.new_scan().with_row_ranges(vec![]).plan().await);
            let slice = reader.new_scan().with_row_position_slice(1, 3);
            let shard = reader.new_scan().with_row_position_shard(1, 2);
            let shuffled = reader.new_scan().with_chunk_shuffle(1, 2);
            let first = reader.new_scan().with_shard(0, 2)?.plan().await;
            if kind == "pk" {
                for view in [
                    with_option(&diff, "merge-engine", "partial-update"),
                    with_option(&diff, "pk-clustering-override", "true"),
                ] {
                    assert_unsupported(view.new_read_builder().new_scan().plan().await);
                }
                assert_pk_row_id_filter_rejected(&diff).await;
                assert_unsupported(slice);
                assert_unsupported(shard);
                assert_unsupported(shuffled);
                assert_unsupported(first);
                continue;
            }
            let chunks = expected.len().div_ceil(2);
            for (selection, count, selected) in [
                (slice?, 1, &expected[1..3]),
                (shard?, 1, &expected[chunks..]),
                (shuffled?, chunks, expected),
            ] {
                let plan = selection.plan().await?;
                assert_eq!(plan.splits().len(), count);
                assert_eq!(read_plan(&reader, &plan).await.1, selected);
            }
            let second = reader.new_scan().with_shard(1, 2)?.plan().await?;
            let mut rows = read_plan(&reader, &first?).await.1;
            rows.extend(read_plan(&reader, &second).await.1);
            rows.sort_unstable();
            assert_eq!(rows, expected);
        }
    }
    Ok(())
}

#[tokio::test]
async fn tag_diff_filters_both_snapshots_by_physical_bucket() -> Result<()> {
    let schema = pk_schema(&[("bucket", "2"), ("bucket-function.type", "mod")]);
    let t = table_with_schema("tag-buckets", schema).await;
    write_batch(&t, &make_batch(vec![0, 1, 2, 3], vec![10, 20, 30, 40])).await;
    write_batch(&t, &make_batch(vec![0, 1], vec![11, 21])).await;
    tag(&t, "start", 1).await;
    tag(&t, "end", 2).await;
    let diff = between(&t, "start,end");
    let reader = diff.new_read_builder();
    for (bucket, value) in [(0, 11), (1, 21)] {
        let scan = reader.new_scan().with_bucket(bucket)?;
        let plan = scan.plan().await?;
        assert_eq!(read_plan(&reader, &plan).await.1, [(bucket, value)]);
        let configured = with_option(&diff, "scan.bucket", &bucket.to_string());
        assert_eq!(read(&configured, false).await.1, [(bucket, value)]);
        let files = scan.plan_files().await?;
        assert_eq!(files.files().len(), 2);
        assert!(files.files().iter().all(|file| file.bucket() == bucket));
    }
    Ok(())
}

#[tokio::test]
async fn configured_diff_rejects_postpone_rescale_with_unchanged_schema() -> Result<()> {
    use paimon::spec::{Datum, PredicateBuilder};

    let schema = pk_schema(&[("bucket", "-2"), ("bucket-function.type", "mod")]);
    let t = table_with_schema("tag-rescale", schema).await;
    let batch = make_batch(vec![0, 1, 2, 6], vec![0, 10, 20, 60]);
    for count in [2, 3] {
        let view = with_option(&t, "postpone.default-bucket-num", &count.to_string());
        let write = view.new_postpone_fixed_bucket_write_builder()?;
        let builder = write.with_overwrite();
        let mut writer = builder.new_write()?;
        writer.write_arrow_batch(&batch).await?;
        let messages = writer.prepare_commit().await?;
        assert!(messages.iter().all(|m| m.total_buckets == Some(count)));
        builder.new_commit().commit(messages).await?;
        writer.close().await;
        set_time(&t, i64::from(count) * 100).await;
    }
    let start = tag(&t, "start", 1).await;
    let end = tag(&t, "end", 2).await;
    assert_eq!(start.schema_id(), end.schema_id());
    let diff = between(&t, "start,end");
    let configured = with_option(&diff, "scan.bucket", "2");
    let ids = diff_mode(&between(&t, "1,2"));
    let times = diff_mode(&window(&t, 200, 300));
    let reader = diff.new_read_builder();
    // Only bucket 0 spans key 3, which hashes to bucket 1 before and 0 after.
    let mut filtered = diff.new_read_builder();
    filtered.with_filter(PredicateBuilder::new(t.schema().fields()).equal("id", Datum::Int(3))?);
    for scan in [
        reader.new_scan(),
        reader.new_scan().with_bucket(2)?,
        configured.new_read_builder().new_scan(),
        filtered.new_scan(),
        ids.new_read_builder().new_scan(),
        times.new_read_builder().new_scan(),
    ] {
        let err = scan.plan().await.unwrap_err();
        assert!(matches!(err, DataInvalid { message, .. } if message.contains("bucket counts")));
    }
    Ok(())
}

#[tokio::test]
async fn tag_bounds_reject_invalid_tag_to_snapshot_boolean() {
    let t = table("invalid-tag-mode", "append", "none").await;
    write_batch(&t, &make_batch(vec![1], vec![10])).await;
    let snapshot = t.snapshot_manager().get_snapshot(1).await.unwrap();
    for tag in ["A", "B"] {
        t.tag_manager().create(tag, &snapshot).await.unwrap();
    }
    let selected = t.copy_with_options(HashMap::from([
        ("incremental-between".into(), "A,B".into()),
        ("incremental-between-tag-to-snapshot".into(), "tru".into()),
    ]));
    let scan = selected.new_read_builder().new_scan();
    for error in [scan.plan().await.err(), scan.plan_files().await.err()] {
        assert!(
            matches!(error, Some(paimon::Error::DataInvalid { message, .. })
            if message.contains("incremental-between-tag-to-snapshot"))
        );
    }
}

#[tokio::test]
async fn partition_listing_uses_the_same_window_as_row_and_file_plans() {
    use paimon::catalog::Identifier;
    use paimon::{Catalog, CatalogOptions, FileSystemCatalog, Options};
    let tmp = tempfile::tempdir().unwrap();
    let mut options = Options::new();
    options.set(
        CatalogOptions::WAREHOUSE,
        tmp.path().to_string_lossy().to_string(),
    );
    let catalog = FileSystemCatalog::new(options).unwrap();
    catalog
        .create_database("default", true, HashMap::new())
        .await
        .unwrap();
    for (name, key, value, expected) in [
        ("window_parts", "incremental-between", "1,2", 1),
        (
            "creation_parts",
            "scan.file-creation-time-millis",
            "9223372036854775807",
            0,
        ),
    ] {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .partition_keys(["value"])
            .option("write-only", "true")
            .option(key, value)
            .build()
            .unwrap();
        let id = Identifier::new("default", name);
        catalog.create_table(&id, schema, false).await.unwrap();
        let t = catalog.get_table(&id).await.unwrap();
        for i in 1..=2 {
            write_batch(&t, &make_batch(vec![i], vec![i])).await;
        }
        let table = catalog.get_table(&id).await.unwrap();
        let scan = table.new_read_builder().new_scan();
        assert_eq!(scan.plan().await.unwrap().splits().len(), expected);
        assert_eq!(scan.plan_files().await.unwrap().files().len(), expected);
        let parts = catalog.list_partitions(&id).await.unwrap();
        let system = table
            .new_system_read("partitions")
            .unwrap()
            .read()
            .await
            .unwrap()
            .num_rows();
        assert_eq!(parts.len(), expected, "{key}");
        assert_eq!(system, expected, "{key}");
        assert_eq!(table.partition_stats().await.unwrap().len(), expected);
        if expected == 1 {
            assert_eq!(parts[0].spec["value"], "2");
            assert_eq!(parts[0].record_count, 1);
        }
    }
}

#[tokio::test]
async fn file_creation_time_is_checked_before_file_statistics() {
    use paimon::spec::{Datum, PredicateBuilder};
    let t = table("missing_time_stats", "append", "none").await;
    let builder = t.new_write_builder();
    let mut write = builder.new_write().unwrap();
    write
        .write_arrow_batch(&make_batch(vec![1, 2], vec![10, 20]))
        .await
        .unwrap();
    let mut msgs = write.prepare_commit().await.unwrap();
    msgs[0].new_files[0].creation_time = None;
    builder.new_commit().commit(msgs).await.unwrap();
    let t = t.copy_with_options(HashMap::from([(
        "scan.file-creation-time-millis".into(),
        "1".into(),
    )]));
    let mut builder = t.new_read_builder();
    assert!(builder.new_scan().plan().await.is_err());
    builder.with_filter(
        PredicateBuilder::new(t.schema().fields())
            .equal("id", Datum::Int(99))
            .unwrap(),
    );
    let scan = builder.new_scan();
    for error in [
        scan.plan().await.unwrap_err(),
        scan.plan_files().await.unwrap_err(),
    ] {
        assert!(
            error.to_string().contains("Missing creation time"),
            "{error}"
        );
    }
}

async fn table_with_separate_blob_commit() -> Table {
    use arrow_array::{ArrayRef, Int32Array, LargeBinaryArray};
    use paimon::spec::BlobType;
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("left_blob", DataType::Blob(BlobType::new()))
        .column("right_blob", DataType::Blob(BlobType::new()))
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("write-only", "true")
        .build()
        .unwrap();
    let path = "memory:/de-window-blobs";
    let (io, t) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, t.schema()).await;
    let builder = t.new_write_builder();
    let mut write = builder.new_write().unwrap();
    let blob = |a: u8, b: u8| {
        Arc::new(LargeBinaryArray::from(vec![Some(&[a][..]), Some(&[b][..])])) as ArrayRef
    };
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef),
        ("left_blob", blob(1, 2)),
        ("right_blob", blob(3, 4)),
    ])
    .unwrap();
    write.write_arrow_batch(&batch).await.unwrap();
    let mut msgs = write.prepare_commit().await.unwrap();
    let mut second = msgs.clone();
    msgs[0]
        .new_files
        .retain(|f| !f.file_name.ends_with(".blob"));
    second[0]
        .new_files
        .retain(|f| f.file_name.ends_with(".blob"));
    assert_eq!(msgs[0].new_files.len(), 1);
    assert_eq!(second[0].new_files.len(), 2);
    for file in &mut msgs[0].new_files {
        file.creation_time = chrono::DateTime::from_timestamp(1_000_000_000, 0);
    }
    for file in &mut second[0].new_files {
        file.first_row_id = Some(0);
        file.creation_time = chrono::DateTime::from_timestamp(1_200_000_000, 0);
    }
    builder.new_commit().commit(msgs).await.unwrap();
    builder.new_commit().commit(second).await.unwrap();
    t
}

#[tokio::test]
async fn creation_window_keeps_deletions_from_an_omitted_anchor() {
    use arrow_array::LargeBinaryArray;
    use paimon::spec::{Datum, PredicateBuilder};
    let t = table_with_separate_blob_commit()
        .await
        .copy_with_options(HashMap::from([(
            "deletion-vectors.enabled".into(),
            "true".into(),
        )]));
    let builder = t.new_write_builder();
    let predicate = PredicateBuilder::new(t.schema().fields())
        .equal("id", Datum::Int(1))
        .unwrap();
    let messages = builder
        .new_update()
        .unwrap()
        .delete_by_predicate(Some(predicate))
        .await
        .unwrap();
    builder.new_commit().commit(messages).await.unwrap();
    let window = t.copy_with_options(HashMap::from([(
        "scan.file-creation-time-millis".into(),
        "1100000000000".into(),
    )]));
    let mut read = window.new_read_builder();
    read.with_projection(&["left_blob"]).unwrap();
    let chunks = read
        .new_scan()
        .with_chunk_shuffle(42, 1)
        .unwrap()
        .plan()
        .await
        .unwrap();
    assert_eq!(chunks.splits().len(), 1);
    assert_eq!(chunks.splits()[0].row_ranges().unwrap()[0].from(), 1);
    let plan = read.new_scan().plan().await.unwrap();
    let batches = read
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let values: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .iter()
        })
        .collect();
    assert_eq!(values, vec![Some(&[2u8][..])]);
}

#[tokio::test]
async fn creation_window_ignores_scalar_index_on_an_omitted_column() {
    use paimon::spec::PredicateBuilder;
    let t = table_with_separate_blob_commit().await;
    t.new_global_index_build_builder()
        .with_index_column("id")
        .with_index_type("bitmap")
        .execute()
        .await
        .unwrap();
    let window = t.copy_with_options(HashMap::from([(
        "scan.file-creation-time-millis".into(),
        "1100000000000".into(),
    )]));
    let mut read = window.new_read_builder();
    read.with_projection(&["id", "left_blob"]).unwrap();
    read.with_filter(
        PredicateBuilder::new(window.schema().fields())
            .is_null("id")
            .unwrap(),
    );
    let plan = read.new_scan().plan().await.unwrap();
    let batches = read
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        batches
            .iter()
            .map(|b| b.column(0).null_count())
            .sum::<usize>(),
        2
    );
}

#[tokio::test]
async fn window_can_read_two_blob_columns_without_the_normal_file() {
    use arrow_array::LargeBinaryArray;

    let t = table_with_separate_blob_commit().await;
    for (key, value, count) in [
        ("scan.file-creation-time-millis", "0", 3),
        ("incremental-between", "1,2", 2),
        ("scan.file-creation-time-millis", "1100000000000", 2),
    ] {
        let table = t.copy_with_options(HashMap::from([(key.into(), value.into())]));
        let mut read = table.new_read_builder();
        read.with_projection(&["left_blob", "right_blob"]).unwrap();
        let scan = read.new_scan();
        let files = scan.plan_files().await.unwrap();
        assert_eq!(files.files().len(), count);
        let plan = scan.plan().await.unwrap();
        let batches = read
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        for (index, expected) in [(0, [1u8, 2]), (1, [3u8, 4])] {
            let values = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<LargeBinaryArray>()
                        .unwrap()
                        .iter()
                })
                .collect::<Vec<_>>();
            assert_eq!(
                values,
                [Some(&expected[..1]), Some(&expected[1..])],
                "{key}={value}"
            );
        }
    }
}

#[tokio::test]
async fn creation_time_retries_when_earliest_expires_before_open() {
    use paimon::catalog::Identifier;
    use paimon::io::{FileIOBuilder, FileIOProvider};
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[derive(Debug)]
    struct Expiring {
        op: opendal::Operator,
        step: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl FileIOProvider for Expiring {
        async fn create(&self, path: &str) -> paimon::Result<(opendal::Operator, String)> {
            let path = path.strip_prefix("memory:/").unwrap();
            if path == "window/snapshot/snapshot-1"
                && self.step.load(Ordering::SeqCst) > 0
                && self.step.fetch_add(1, Ordering::SeqCst) == 2
            {
                self.op.delete(path).await.unwrap();
            }
            Ok((self.op.clone(), path.to_owned()))
        }
    }
    let provider = Arc::new(Expiring {
        op: opendal::Operator::from_config(opendal::services::MemoryConfig::default()).unwrap(),
        step: AtomicUsize::new(0),
    });
    let io = FileIOBuilder::new("memory")
        .with_provider(provider.clone())
        .build()
        .unwrap();
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .option("write-only", "true")
        .build()
        .unwrap();
    let t = Table::new(
        io.clone(),
        Identifier::new("default", "expires"),
        "memory:/window".into(),
        TableSchema::new(0, &schema),
        None,
    );
    setup_dirs(&io, t.location()).await;
    persist_table_schema(&io, t.location(), t.schema()).await;
    for i in 1..=3 {
        append(&t, i * 100, vec![i as i32], vec![i as i32]).await;
    }
    t.snapshot_manager().write_earliest_hint(1).await.unwrap();
    let view = t.copy_with_options(HashMap::from([(
        "scan.creation-time-millis".into(),
        "200".into(),
    )]));
    let builder = view.new_read_builder();
    let scan = builder.new_scan();
    assert_eq!(scan.plan().await.unwrap().snapshot_id(), Some(2));
    // Let the EARLIEST hint check succeed, then expire snapshot 1 on open.
    provider.step.store(1, Ordering::SeqCst);
    let result = scan.plan().await;
    assert!(provider.step.load(Ordering::SeqCst) >= 3);
    assert_eq!(scan.plan().await.unwrap().snapshot_id(), Some(2));
    assert_eq!(result.unwrap().snapshot_id(), Some(2));
}

async fn blob_only_window() -> Table {
    let t = table_with_separate_blob_commit().await;
    t.copy_with_options(HashMap::from([(
        "incremental-between".into(),
        "1,2".into(),
    )]))
}

async fn project_blob_window(t: &Table, fields: &[&str]) -> Vec<RecordBatch> {
    let mut rb = t.new_read_builder();
    rb.with_projection(fields).unwrap();
    let plan = rb.new_scan().plan().await.unwrap();
    let batches = rb
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        2,
        "{fields:?}"
    );
    batches
}

#[tokio::test]
async fn blob_only_window_preserves_rows_when_projected_column_is_absent() {
    let t = blob_only_window().await;
    let single = project_blob_window(&t, &["left_blob"]).await;
    assert!(single.iter().all(|b| b.column(0).null_count() == 0));
    let wide = project_blob_window(&t, &["id", "left_blob", "right_blob"]).await;
    assert_eq!(
        wide.iter().map(|b| b.column(0).null_count()).sum::<usize>(),
        2
    );
    let just_id = project_blob_window(&t, &["id"]).await;
    assert_eq!(
        just_id
            .iter()
            .map(|b| b.column(0).null_count())
            .sum::<usize>(),
        2
    );
}

#[tokio::test]
async fn blob_only_window_supplies_row_tracking_metadata() {
    let t = blob_only_window().await;
    let row_ids = project_blob_window(&t, &["_ROW_ID"]).await;
    assert!(row_ids.iter().all(|b| b.column(0).null_count() == 0));
    let rows = project_blob_window(&t, &["left_blob", "right_blob", "_SEQUENCE_NUMBER"]).await;
    let files = t.new_read_builder().new_scan().plan_files().await.unwrap();
    let sequence = files.files()[0].file().max_sequence_number;
    for batch in rows {
        let numbers = batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert!(numbers.iter().all(|value| value == Some(sequence)));
    }
}

#[tokio::test]
async fn window_partitions_exclude_postponed_buckets() {
    let path = "memory:/pending_window";
    let (io, t) = memory_table(
        path,
        common::incremental_helpers::pk_schema(&[("bucket", "-2")]),
    );
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, t.schema()).await;
    write_batch(&t, &make_batch(vec![1], vec![10])).await;
    for (key, value) in [
        ("incremental-between", "0,1"),
        ("scan.file-creation-time-millis", "1"),
    ] {
        let w = t.copy_with_options([(key.into(), value.into())].into());
        let scan = w.new_read_builder().new_scan();
        assert!(scan.plan().await.unwrap().splits().is_empty());
        assert!(scan
            .with_file_filters(false, true)
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .files()
            .is_empty());
        let catalog = w.partition_stats().await.unwrap().len();
        let system = w
            .new_system_read("partitions")
            .unwrap()
            .read()
            .await
            .unwrap()
            .num_rows();
        assert_eq!((catalog, system), (0, 0), "{key}");
    }
}

#[tokio::test]
async fn window_partitions_ignore_missing_creation_time_in_postponed_bucket() {
    let path = "memory:/pending_without_time";
    let (io, t) = memory_table(
        path,
        common::incremental_helpers::pk_schema(&[("bucket", "-2")]),
    );
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, t.schema()).await;
    let builder = t.new_write_builder();
    let mut write = builder.new_write().unwrap();
    write
        .write_arrow_batch(&make_batch(vec![1], vec![10]))
        .await
        .unwrap();
    let mut msgs = write.prepare_commit().await.unwrap();
    assert_eq!(msgs[0].bucket, -2);
    msgs[0].new_files[0].creation_time = None;
    builder.new_commit().commit(msgs).await.unwrap();
    let w = t.copy_with_options([("scan.file-creation-time-millis".into(), "1".into())].into());
    assert!(w
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .unwrap()
        .splits()
        .is_empty());
    assert!(w.partition_stats().await.unwrap().is_empty());
}

#[tokio::test]
async fn incremental_row_and_file_plans_respect_scan_bucket() {
    let path = "memory:/window_fixed";
    let (io, t) = memory_table(
        path,
        common::incremental_helpers::pk_schema(&[("bucket", "2")]),
    );
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, t.schema()).await;
    let ids = (1..=10).collect::<Vec<i32>>();
    write_batch(&t, &make_batch(ids.clone(), ids)).await;
    let window = t.copy_with_options(HashMap::from([(
        "incremental-between".into(),
        "0,1".into(),
    )]));
    let w = window.copy_with_options(HashMap::from([("scan.bucket".into(), "0".into())]));
    let builder = w.new_read_builder();
    let control = window
        .new_read_builder()
        .new_scan()
        .with_bucket(0)
        .unwrap()
        .plan()
        .await
        .unwrap();
    let scan = builder.new_scan();
    let actual = scan.plan().await.unwrap();
    let files = scan.plan_files().await.unwrap();
    assert_eq!(actual.splits().len(), 1);
    assert_eq!(actual.splits()[0].bucket(), 0);
    assert_eq!(files.files().len(), 1);
    assert_eq!(files.files()[0].bucket(), 0);
    assert_eq!(
        actual.splits()[0].data_files(),
        control.splits()[0].data_files()
    );
    let rows = read(&w, false).await.1;
    let selected = builder
        .new_read()
        .unwrap()
        .to_arrow(control.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let selected_count = selected.iter().map(RecordBatch::num_rows).sum::<usize>();
    assert!(selected_count > 0 && selected_count < 10);
    assert_eq!(rows.len(), selected_count);

    let bucket = t.copy_with_options(HashMap::from([("scan.bucket".into(), "0".into())]));
    let events = bucket.new_read_builder().new_incremental_scan(
        paimon::table::IncrementalScanMode::Delta,
        0,
        1,
    );
    let per_commit = events.plan().await.unwrap().data_splits();
    assert_eq!(per_commit.len(), 1);
    assert_eq!(per_commit[0].bucket(), 0);
    assert_eq!(
        bucket
            .new_system_read("files")
            .unwrap()
            .read()
            .await
            .unwrap()
            .num_rows(),
        1
    );
    assert!(bucket
        .new_read_builder()
        .new_scan()
        .with_shard(0, 2)
        .is_err());
    bucket.new_write_builder().new_update().unwrap();

    let unmatched = window.copy_with_options(HashMap::from([("scan.bucket".into(), "2".into())]));
    assert!(read(&unmatched, false).await.1.is_empty());
    let malformed = window.copy_with_options(HashMap::from([("scan.bucket".into(), "bad".into())]));
    assert!(malformed
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .is_err());
}
