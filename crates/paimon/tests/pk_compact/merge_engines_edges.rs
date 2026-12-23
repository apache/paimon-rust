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

use super::*;

async fn first_value_table(function: &str) -> Table {
    partial(&[
        ("fields.version.sequence-group", "value"),
        ("partial-update.remove-record-on-sequence-group", "version"),
        ("fields.value.aggregate-function", function),
    ])
    .await
}

#[tokio::test]
async fn first_value_compacts_many_versions_in_one_flush() {
    let table = first_value_table("first_value").await;
    write_batch(&table, &update(Some(1), Some(10), None, 0)).await;
    let adds = (2..=257)
        .map(|version| update(Some(version), Some(version), None, 0))
        .collect::<Vec<_>>();
    let batch = arrow_select::concat::concat_batches(&adds[0].schema(), &adds).unwrap();
    write_batch(&table, &batch).await;

    let metrics = compact(&table).await;
    assert_eq!(metrics.files_removed, 2);
    assert_eq!(metrics.rows_written, 1);
    assert_eq!(state(&table).await, vec![(Some(257), Some(10), None)]);
}

#[tokio::test]
async fn first_value_compacts_adds_that_cross_an_earlier_sequence() {
    for kind in [0, 3] {
        let table = first_value_table("first_value").await;
        write_batch(&table, &update(Some(150), None, None, kind)).await;
        let adds = (1..=300)
            .map(|version| update(Some(version), Some(version), None, 0))
            .collect::<Vec<_>>();
        let batch = arrow_select::concat::concat_batches(&adds[0].schema(), &adds).unwrap();
        write_batch(&table, &batch).await;
        // The last reversed input wins before the forward inputs resume.
        let expected = vec![(Some(300), Some(149), None)];
        assert_eq!(state(&table).await, expected);
        assert!(compact(&table).await.files_removed <= 4);
        assert_eq!(state(&table).await, expected);
    }
}

async fn reversed_updates_table() -> Table {
    partial(&[
        ("fields.version.sequence-group", "value,other"),
        ("partial-update.remove-record-on-sequence-group", "version"),
        ("fields.value.aggregate-function", "first_value"),
        ("fields.other.aggregate-function", "last_non_null_value"),
    ])
    .await
}

#[tokio::test]
async fn concurrent_reversed_updates_remain_compactable() {
    let table = reversed_updates_table().await;
    write_batch(&table, &update(Some(500), Some(10), None, 0)).await;
    let prepare = |versions: std::ops::RangeInclusive<i32>| async {
        let builder = table.new_write_builder();
        let mut writer = builder.new_write().unwrap();
        let updates = versions
            .map(|v| update(Some(v), Some(v), Some(v), 0))
            .collect::<Vec<_>>();
        let batch = arrow_select::concat::concat_batches(&updates[0].schema(), &updates).unwrap();
        writer.write_arrow_batch(&batch).await.unwrap();
        (builder.new_commit(), writer.prepare_commit().await.unwrap())
    };
    // Both writers prepared against just the initial file.
    let (a, first) = prepare(1..=128).await;
    let (b, second) = prepare(129..=256).await;
    a.commit(first).await.unwrap();
    let error = b.commit(second.clone()).await.unwrap_err();
    assert!(
        error.to_string().contains("257 overlapping sorted runs"),
        "{error}"
    );
    b.abort(&second).await.unwrap();
    assert_eq!(compact(&table).await.rows_written, 1);
    assert_eq!(state(&table).await, vec![(Some(500), Some(128), Some(1))]);

    let (b, second) = prepare(129..=256).await;
    b.commit(second).await.unwrap();
    assert_eq!(compact(&table).await.rows_written, 1);
    assert_eq!(state(&table).await, vec![(Some(500), Some(256), Some(1))]);
}

#[tokio::test]
async fn reversed_updates_preserve_other_aggregates_across_prepares() {
    let table = reversed_updates_table().await;
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer
        .write_arrow_batch(&update(Some(10), Some(10), None, 0))
        .await
        .unwrap();
    let first = writer.prepare_commit().await.unwrap();
    let updates = (1..=6)
        .map(|v| update(Some(v), Some(v), Some(v), 0))
        .collect::<Vec<_>>();
    let batch = arrow_select::concat::concat_batches(&updates[0].schema(), &updates).unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    let second = writer.prepare_commit().await.unwrap();
    let commit = builder.new_commit();
    commit.commit(first).await.unwrap();
    commit.commit(second).await.unwrap();

    // The last reversed input replaces first_value, but only the first
    // non-null reversed input can fill the other column.
    let expected = vec![(Some(10), Some(6), Some(1))];
    assert_eq!(state(&table).await, expected);
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    assert_eq!(compact(&table).await.rows_written, 1);
    assert_eq!(state(&table).await, expected);

    // A retained writer must not need the compacted files after they expire.
    for split in plan.splits() {
        for file in split.data_files() {
            table
                .file_io()
                .delete_file(&split.data_file_path(file))
                .await
                .unwrap();
        }
    }
    writer.write_arrow_batch(&batch).await.unwrap();
    commit
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
    assert_eq!(state(&table).await, expected);
}

#[tokio::test]
async fn first_value_compacts_repeated_resets_in_one_flush() {
    let table = first_value_table("first_value").await;
    write_batch(&table, &update(Some(1), Some(10), None, 0)).await;
    let rows = (2..=301)
        .map(|version| {
            let kind = if version % 2 == 0 { 3 } else { 0 };
            update(Some(version), Some(version), None, kind)
        })
        .collect::<Vec<_>>();
    let batch = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
    write_batch(&table, &batch).await;
    assert!(compact(&table).await.files_removed <= 3);
    assert_eq!(state(&table).await, vec![(Some(301), Some(301), None)]);
}

#[tokio::test]
async fn stale_ignored_deletes_do_not_create_a_run_per_retraction() {
    let table = partial(&[
        ("fields.version.sequence-group", "value"),
        ("partial-update.remove-record-on-sequence-group", "version"),
        ("fields.value.aggregate-function", "first_value"),
        ("fields.value.ignore-retract", "true"),
    ])
    .await;
    write_batch(&table, &update(Some(500), Some(10), None, 0)).await;
    let mut rows = (1..=256)
        .map(|version| update(Some(version), None, None, 3))
        .collect::<Vec<_>>();
    rows.push(update(Some(501), Some(20), None, 0));
    let batch = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
    write_batch(&table, &batch).await;
    assert!(compact(&table).await.files_removed <= 3);
    assert_eq!(state(&table).await, vec![(Some(501), Some(10), None)]);
}

#[tokio::test]
async fn fail_before_publishing_more_ordered_retracts_than_the_reader_can_merge() {
    let table = partial(&[
        ("fields.version.sequence-group", "value,other"),
        ("partial-update.remove-record-on-sequence-group", "version"),
        ("fields.value.aggregate-function", "first_value"),
        ("fields.value.ignore-retract", "true"),
        ("fields.other.aggregate-function", "sum"),
    ])
    .await;
    let rows = (1..=257)
        .map(|version| update(Some(version), None, Some(1), 1))
        .collect::<Vec<_>>();
    let batch = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
    let mut writer = table.new_write_builder().new_write().unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    let result = writer.prepare_commit().await;
    assert!(result.is_err_and(|e| e.to_string().contains("overlapping sorted runs")));
}

#[tokio::test]
async fn first_value_compacts_delete_and_reinsert_in_one_flush() {
    for function in [
        "first_value",
        "first_non_null_value",
        "first_not_null_value",
    ] {
        let table = first_value_table(function).await;
        let rows = [
            update(Some(10), Some(70), None, 0),
            update(Some(11), None, None, 3),
            update(Some(12), Some(80), None, 0),
        ];
        let batch = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
        write_batch(&table, &batch).await;
        assert_eq!(state(&table).await, vec![(Some(12), Some(80), None)]);
        assert_eq!(compact(&table).await.rows_written, 1);
        assert_eq!(state(&table).await, vec![(Some(12), Some(80), None)]);
        write_batch(&table, &update(Some(13), Some(90), None, 0)).await;
        assert_eq!(state(&table).await, vec![(Some(13), Some(80), None)]);
    }
}

#[tokio::test]
async fn partitioned_first_value_compacts_delete_and_reinsert_in_one_flush() {
    // The default function must not reach the partition key column.
    let schema = Schema::builder()
        .column("pt", DataType::VarChar(VarCharType::string_type()))
        .column("id", DataType::Int(IntType::new()))
        .column("version", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .column("other", DataType::Int(IntType::new()))
        .primary_key(["pt", "id"])
        .partition_keys(["pt"])
        .option("bucket", "1")
        .option("merge-engine", "partial-update")
        .option("fields.version.sequence-group", "value,other")
        .option("partial-update.remove-record-on-sequence-group", "version")
        .option("fields.default-aggregate-function", "first_value")
        .build()
        .unwrap();
    let table = table_with_schema(TableSchema::new(0, &schema)).await;
    let in_partition = |batch: RecordBatch| {
        let mut fields = vec![Arc::new(arrow_schema::Field::new(
            "pt",
            arrow_schema::DataType::Utf8,
            false,
        ))];
        fields.extend(batch.schema().fields().iter().cloned());
        let mut columns: Vec<Arc<dyn Array>> =
            vec![Arc::new(StringArray::from(vec!["a"; batch.num_rows()]))];
        columns.extend(batch.columns().iter().cloned());
        RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).unwrap()
    };
    let rows = [
        update(Some(10), Some(70), Some(7), 0),
        update(Some(11), None, None, 3),
        update(Some(12), Some(80), Some(8), 0),
    ];
    let batch = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
    write_batch(&table, &in_partition(batch)).await;
    let expected = vec![(Some(12), Some(80), Some(8))];
    assert_eq!(state(&table).await, expected);
    assert_eq!(compact(&table).await.rows_written, 1);
    assert_eq!(state(&table).await, expected);
    write_batch(
        &table,
        &in_partition(update(Some(13), Some(90), Some(9), 0)),
    )
    .await;
    assert_eq!(state(&table).await, vec![(Some(13), Some(80), Some(8))]);
}

#[tokio::test]
async fn first_non_null_delete_payload_is_not_an_initialized_first_value() {
    let table = first_value_table("first_non_null_value").await;
    write_batch(&table, &update(Some(10), Some(70), None, 3)).await;
    write_batch(&table, &update(Some(11), None, None, 0)).await;
    assert_eq!(state(&table).await, vec![(Some(11), Some(70), None)]);
    assert_unsafe_aggregate_compaction_rejected(&table).await;
    write_batch(&table, &update(Some(12), Some(80), None, 0)).await;
    assert_eq!(state(&table).await, vec![(Some(12), Some(80), None)]);
    assert_eq!(compact(&table).await.rows_written, 1);
    assert_eq!(state(&table).await, vec![(Some(12), Some(80), None)]);
}

async fn assert_unsafe_aggregate_compaction_rejected(table: &Table) {
    let builder = table.new_compact_builder();
    let plan = builder.new_planner().unwrap().plan().await.unwrap();
    let before = table
        .file_io()
        .list_status_recursive(table.location())
        .await
        .unwrap()
        .len();
    let error = builder
        .new_executor()
        .unwrap()
        .execute(&plan.tasks()[0])
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("Compaction cannot preserve"),
        "{error}"
    );
    assert_eq!(
        table
            .file_io()
            .list_status_recursive(table.location())
            .await
            .unwrap()
            .len(),
        before
    );
}

#[tokio::test]
async fn partial_update_retract_only_aggregate_state_refuses_lossy_compaction() {
    for aggregate_option in [
        "fields.value.aggregate-function",
        "fields.default-aggregate-function",
    ] {
        let options = [
            ("fields.version.sequence-group", "value,other"),
            (aggregate_option, "sum"),
        ];
        let control = partial(&options).await;
        let rewritten = partial(&options).await;
        for table in [&control, &rewritten] {
            write_batch(table, &update(Some(10), Some(10), None, 3)).await;
            write_batch(table, &update(Some(11), Some(5), None, 3)).await;
        }
        let builder = rewritten.new_compact_builder();
        let plan = builder.new_planner().unwrap().plan().await.unwrap();
        let paths_before = rewritten
            .file_io()
            .list_status_recursive(rewritten.location())
            .await
            .unwrap();
        let error = builder
            .new_executor()
            .unwrap()
            .execute(&plan.tasks()[0])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("DELETE aggregate state"));
        assert_eq!(
            rewritten
                .file_io()
                .list_status_recursive(rewritten.location())
                .await
                .unwrap()
                .len(),
            paths_before.len()
        );
        for table in [&control, &rewritten] {
            write_batch(table, &update(Some(12), Some(3), None, 0)).await;
        }
        assert_eq!(state(&control).await, vec![(Some(12), Some(-2), None)]);
        assert_eq!(state(&rewritten).await, state(&control).await);
    }
}

#[tokio::test]
async fn partial_update_aggregate_delete_state_refuses_lossy_compaction() {
    let options = [
        ("fields.version.sequence-group", "value,other"),
        ("partial-update.remove-record-on-sequence-group", "version"),
        ("fields.value.aggregate-function", "first_value"),
    ];
    let control = partial(&options).await;
    let rewritten = partial(&options).await;
    for table in [&control, &rewritten] {
        write_batch(table, &update(Some(1), Some(10), None, 0)).await;
        write_batch(table, &update(Some(2), Some(20), None, 3)).await;
    }
    assert_unsafe_aggregate_compaction_rejected(&rewritten).await;
    for table in [&control, &rewritten] {
        write_batch(table, &update(Some(3), Some(30), None, 0)).await;
    }
    assert_eq!(state(&control).await, vec![(Some(3), Some(30), None)]);
    assert_eq!(state(&rewritten).await, state(&control).await);
}

#[tokio::test]
async fn aggregation_delete_state_refuses_lossy_compaction() {
    let options = [
        ("merge-engine", "aggregation"),
        ("fields.value.aggregate-function", "first_value"),
        ("aggregation.remove-record-on-delete", "true"),
    ];
    let control = table(&options).await;
    let rewritten = table(&options).await;
    for table in [&control, &rewritten] {
        write_batch(table, &make_batch(vec![1], vec![10])).await;
        write_batch(table, &make_batch_with_kinds(vec![1], vec![20], vec![3])).await;
    }
    assert_unsafe_aggregate_compaction_rejected(&rewritten).await;
    for table in [&control, &rewritten] {
        write_batch(table, &make_batch(vec![1], vec![30])).await;
    }
    // Java PR 10952: the insert after the DELETE starts a new aggregate.
    assert_eq!(rows(&control).await, vec![(1, 30)]);
    assert_eq!(rows(&rewritten).await, rows(&control).await);
}

#[tokio::test]
async fn first_non_null_aggregate_rejects_retract_state_even_when_output_is_insert() {
    for function in ["first_non_null_value", "first_not_null_value"] {
        let table = table(&[
            ("merge-engine", "aggregation"),
            ("fields.value.aggregate-function", function),
            ("aggregation.remove-record-on-delete", "true"),
        ])
        .await;
        write_batch(&table, &make_batch_with_kinds(vec![1], vec![20], vec![3])).await;
        let null_insert = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![1])) as arrow_array::ArrayRef,
            ),
            (
                "value",
                Arc::new(Int32Array::from(vec![None])) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        write_batch(&table, &null_insert).await;
        // Java PR 10952: the insert after the DELETE starts a new aggregate.
        let output = read(&table, None).await;
        assert_eq!(output[0].num_rows(), 1);
        assert!(output[0].column_by_name("value").unwrap().is_null(0));
        assert_unsafe_aggregate_compaction_rejected(&table).await;
        write_batch(&table, &make_batch(vec![1], vec![30])).await;
        assert_eq!(rows(&table).await, vec![(1, 30)]);
    }
}

#[tokio::test]
async fn aggregation_replay_guard_uses_effective_functions() {
    for ignored in [
        "fields.default-aggregate-function",
        "fields.id.aggregate-function",
    ] {
        let table = table(&[
            ("merge-engine", "aggregation"),
            (ignored, "first_value"),
            ("fields.value.aggregate-function", "sum"),
        ])
        .await;
        write_batch(&table, &make_batch(vec![1], vec![10])).await;
        write_batch(&table, &make_batch_with_kinds(vec![1], vec![3], vec![1])).await;
        compact(&table).await;
        assert_eq!(rows(&table).await, vec![(1, 7)]);
        write_batch(&table, &make_batch(vec![1], vec![5])).await;
        assert_eq!(rows(&table).await, vec![(1, 12)]);
    }
}

#[tokio::test]
async fn listagg_rejects_raw_delete_state_that_an_insert_would_normalize() {
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::VarChar(VarCharType::string_type()))
        .primary_key(["id"])
        .option("bucket", "1")
        .option("merge-engine", "aggregation")
        .option("fields.value.aggregate-function", "listagg")
        .option("aggregation.remove-record-on-delete", "true")
        .build()
        .unwrap();
    let table = table_with_schema(TableSchema::new(0, &schema)).await;
    let batch = |value: Option<&str>, kind: i8| {
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![1])) as arrow_array::ArrayRef,
            ),
            (
                "value",
                Arc::new(StringArray::from(vec![value])) as arrow_array::ArrayRef,
            ),
            (
                "_VALUE_KIND",
                Arc::new(Int8Array::from(vec![kind])) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap()
    };
    write_batch(&table, &batch(Some(" "), 3)).await;
    write_batch(&table, &batch(None, 0)).await;
    assert_unsafe_aggregate_compaction_rejected(&table).await;
    write_batch(&table, &batch(None, 0)).await;
    // Java PR 10952: the inserts after the DELETE start a new aggregate.
    let output = read(&table, None).await;
    assert_eq!(output[0].num_rows(), 1);
    assert!(output[0].column(1).is_null(0));
}

#[tokio::test]
async fn partial_update_replay_guard_allows_ignored_legacy_retracts() {
    let table = partial(&[
        ("fields.version.sequence-group", "value,other"),
        ("fields.value.aggregate-function", "first_value"),
        ("ignore-delete", "true"),
    ])
    .await;
    write_batch(&table, &update(Some(1), Some(10), None, 0)).await;
    let legacy = table.copy_with_options(std::collections::HashMap::from([(
        "ignore-delete".into(),
        "false".into(),
    )]));
    write_batch(&legacy, &update(Some(2), Some(20), None, 3)).await;
    compact(&table).await;
    assert_eq!(state(&table).await, vec![(Some(1), Some(10), None)]);
    write_batch(&table, &update(Some(3), Some(30), None, 0)).await;
    assert_eq!(state(&table).await, vec![(Some(3), Some(10), None)]);
}

#[tokio::test]
async fn ignored_legacy_retracts_can_compact_to_empty_and_accept_new_records() {
    for engine in ["first-row", "partial-update"] {
        let table = table(&[("merge-engine", engine), ("ignore-delete", "true")]).await;
        let legacy = table.copy_with_options(std::collections::HashMap::from([
            ("merge-engine".into(), "deduplicate".into()),
            ("ignore-delete".into(), "false".into()),
        ]));
        for kind in [1, 3] {
            write_batch(
                &legacy,
                &make_batch_with_kinds(vec![1], vec![10], vec![kind]),
            )
            .await;
        }
        assert!(all_rows(&table).await.is_empty());
        let metrics = compact(&table).await;
        assert_eq!(
            (
                metrics.files_removed,
                metrics.files_added,
                metrics.rows_written
            ),
            (2, 0, 0),
            "{engine}"
        );
        assert!(rows(&table).await.is_empty());
        write_batch(&table, &make_batch(vec![1], vec![20])).await;
        compact(&table).await;
        assert_eq!(rows(&table).await, vec![(1, 20)], "{engine}");
    }
}

#[tokio::test]
async fn aggregation_compaction_keeps_listagg_state_across_formats() {
    for format in ["parquet", "orc", "avro", "row"] {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("merge-engine", "aggregation")
            .option("fields.value.aggregate-function", "listagg")
            .option("fields.value.list-agg-delimiter", "|")
            .option("file.format", format)
            .option("file.compression", "none")
            .build()
            .unwrap();
        let table = table_with_schema(TableSchema::new(0, &schema)).await;
        let batch = |text: &str| {
            RecordBatch::try_new(
                Arc::new(arrow_schema::Schema::new(vec![
                    arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
                    arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, true),
                ])),
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(StringArray::from(vec![text])),
                ],
            )
            .unwrap()
        };
        write_batch(&table, &batch("a")).await;
        write_batch(&table, &batch("b")).await;
        compact(&table).await;
        write_batch(&table, &batch("c")).await;
        compact(&table).await;
        let result = read(&table, None).await;
        assert_eq!(
            result.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            1
        );
        assert_eq!(
            result[0]
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "a|b|c",
            "{format}"
        );
    }
}

#[tokio::test]
async fn aggregation_unsupported_retract_aborts_already_written_outputs() {
    let table = table(&[
        ("merge-engine", "aggregation"),
        ("fields.value.aggregate-function", "min"),
        ("write-buffer-size", "1 B"),
        ("read.batch-size", "1"),
    ])
    .await;
    write_batch(&table, &make_batch(vec![1, 2], vec![10, 20])).await;
    write_batch(
        &table,
        &make_batch_with_kinds(vec![1, 2], vec![11, 5], vec![0, 3]),
    )
    .await;
    let builder = table.new_compact_builder();
    let plan = builder.new_planner().unwrap().plan().await.unwrap();
    let before = table
        .file_io()
        .list_status_recursive(table.location())
        .await
        .unwrap()
        .len();
    let error = builder
        .new_executor()
        .unwrap()
        .execute(&plan.tasks()[0])
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not support retract"),
        "{error}"
    );
    assert_eq!(
        table
            .file_io()
            .list_status_recursive(table.location())
            .await
            .unwrap()
            .len(),
        before
    );
    assert_eq!(
        table
            .snapshot_manager()
            .get_latest_snapshot_id()
            .await
            .unwrap(),
        Some(2)
    );
}
