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

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int32Array, Int8Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema as ArrowSchema};
use common::incremental_helpers::{memory_table, persist_table_schema, setup_dirs};
use futures::TryStreamExt;
use paimon::spec::{DataType, IntType, RowKind, Schema, TableSchema, VALUE_KIND_FIELD_NAME};
use paimon::table::{
    CommitMessage, Table, TableCommit, TableWrite, COMMIT_MESSAGE_SERIALIZER_VERSION,
};

const FIELDS: [&str; 6] = [
    "id",
    "seq_left",
    "left_value",
    "seq_right",
    "right_value",
    "seq_tie",
];

#[derive(Clone, Copy, Debug)]
struct Event {
    values: [Option<i32>; 6],
    kind: RowKind,
}

const INITIAL: Event = Event {
    values: [Some(1), Some(1), Some(10), Some(1), Some(20), Some(1)],
    kind: RowKind::Insert,
};
const DELETED: Event = Event {
    values: [Some(1), Some(2), Some(10), None, None, Some(1)],
    kind: RowKind::Delete,
};
const RESTORED: Event = Event {
    values: [Some(1), Some(3), Some(40), None, None, Some(1)],
    kind: RowKind::Insert,
};

fn event(
    kind: RowKind,
    left: (Option<i32>, Option<i32>),
    right: (Option<i32>, Option<i32>),
    tie: Option<i32>,
) -> Event {
    Event {
        values: [Some(1), left.0, left.1, right.0, right.1, tie],
        kind,
    }
}

fn group_options(composite: bool, aggregate: bool) -> Vec<(&'static str, &'static str)> {
    let mut options = vec![
        (
            if composite {
                "fields.seq_left,seq_tie.sequence-group"
            } else {
                "fields.seq_left.sequence-group"
            },
            "left_value",
        ),
        ("fields.seq_right.sequence-group", "right_value"),
        ("partial-update.remove-record-on-sequence-group", "seq_left"),
    ];
    if aggregate {
        options.push(("fields.right_value.aggregate-function", "sum"));
    }
    options
}

async fn table(options: &[(&str, &str)]) -> Table {
    table_with_partitions(options, &[]).await
}

async fn table_with_partitions(options: &[(&str, &str)], partitions: &[&str]) -> Table {
    let mut builder = Schema::builder()
        .partition_keys(partitions.iter().copied())
        .primary_key(partitions.iter().copied().chain(["id"]))
        .option("bucket", "1")
        .option("merge-engine", "partial-update");
    for field in FIELDS {
        builder = builder.column(field, DataType::Int(IntType::new()));
    }
    for (key, value) in options {
        builder = builder.option(*key, *value);
    }
    let schema = TableSchema::new(0, &builder.build().unwrap());
    let path = format!("memory:/partial-update-delete-{}", uuid::Uuid::new_v4());
    let (file_io, table) = memory_table(&path, schema);
    setup_dirs(&file_io, &path).await;
    persist_table_schema(&file_io, &path, table.schema()).await;
    table
}

async fn write(table: &Table, events: &[Event]) {
    write_with_kinds(table, events, event_kinds(events)).await;
}

fn event_kinds(events: &[Event]) -> Int8Array {
    Int8Array::from_iter_values(events.iter().map(|event| event.kind.to_value()))
}

async fn write_with_kinds(table: &Table, events: &[Event], kinds: Int8Array) {
    let (commit, messages) = prepare(table, events, kinds).await;
    commit.commit(messages).await.unwrap();
}

fn event_batch(events: &[Event], kinds: Int8Array) -> RecordBatch {
    let mut fields = FIELDS
        .iter()
        .map(|name| Field::new(*name, ArrowType::Int32, *name != "id"))
        .collect::<Vec<_>>();
    fields.push(Field::new(
        VALUE_KIND_FIELD_NAME,
        ArrowType::Int8,
        kinds.null_count() > 0,
    ));
    let mut columns = (0..FIELDS.len())
        .map(|index| {
            Arc::new(Int32Array::from(
                events
                    .iter()
                    .map(|event| event.values[index])
                    .collect::<Vec<_>>(),
            )) as ArrayRef
        })
        .collect::<Vec<_>>();
    columns.push(Arc::new(kinds));
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap()
}

async fn prepare(
    table: &Table,
    events: &[Event],
    kinds: Int8Array,
) -> (TableCommit, Vec<CommitMessage>) {
    let batch = event_batch(events, kinds);
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    (builder.new_commit(), writer.prepare_commit().await.unwrap())
}

async fn write_layout(table: &Table, events: &[Event], boundaries: usize) {
    let mut start = 0;
    for end in 1..=events.len() {
        if end == events.len() || boundaries & (1 << (end - 1)) != 0 {
            write(table, &events[start..end]).await;
            start = end;
        }
    }
}

async fn assert_projections(table: &Table, expected: Option<[Option<i32>; 6]>, boundaries: usize) {
    assert_rows(table, expected.as_slice(), boundaries).await;
}

async fn assert_rows(table: &Table, expected: &[[Option<i32>; 6]], boundaries: usize) {
    for projection in [FIELDS.to_vec(), vec!["id"], vec!["right_value"], vec![]] {
        let mut builder = table.new_read_builder();
        builder.with_projection(&projection).unwrap();
        let plan = builder.new_scan().plan().await.unwrap();
        let batches: Vec<RecordBatch> = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut actual = Vec::new();
        for batch in batches {
            for row_index in 0..batch.num_rows() {
                actual.push(
                    batch
                        .columns()
                        .iter()
                        .map(|column| {
                            let array = column.as_any().downcast_ref::<Int32Array>().unwrap();
                            (!array.is_null(row_index)).then(|| array.value(row_index))
                        })
                        .collect::<Vec<_>>(),
                );
            }
        }
        let mut expected_rows: Vec<Vec<Option<i32>>> = expected
            .iter()
            .map(|values| {
                projection
                    .iter()
                    .map(|name| values[FIELDS.iter().position(|field| field == name).unwrap()])
                    .collect()
            })
            .collect();
        actual.sort_unstable();
        expected_rows.sort_unstable();
        assert_eq!(
            actual, expected_rows,
            "boundaries={boundaries:b}, projection={projection:?}"
        );
    }
}

async fn assert_deleted_then_restored(
    options: &[(&str, &str)],
    events: &[Event],
    restored: Event,
    expected: [Option<i32>; 6],
) {
    for boundaries in 0..(1 << (events.len() - 1)) {
        let table = table(options).await;
        write_layout(&table, events, boundaries).await;
        assert_projections(&table, None, boundaries).await;
        write(&table, &[restored]).await;
        assert_projections(&table, Some(expected), boundaries).await;
    }
}

async fn assert_all_layouts(
    options: &[(&str, &str)],
    events: &[Event],
    expected: [Option<i32>; 6],
) {
    for boundaries in 0..(1 << (events.len() - 1)) {
        let table = table(options).await;
        write_layout(&table, events, boundaries).await;
        assert_projections(&table, Some(expected), boundaries).await;
    }
}

#[tokio::test]
async fn delete_state_survives_other_group_updates() {
    for composite in [false, true] {
        for kind in [RowKind::Insert, RowKind::UpdateAfter] {
            let trailing = event(kind, (None, None), (Some(3), Some(30)), None);
            assert_deleted_then_restored(
                &group_options(composite, false),
                &[INITIAL, DELETED, trailing],
                RESTORED,
                [Some(1), Some(3), Some(40), Some(3), Some(30), Some(1)],
            )
            .await;
        }
    }
}

#[tokio::test]
async fn delete_state_survives_old_selected_group_updates() {
    for composite in [false, true] {
        for kind in [RowKind::Insert, RowKind::UpdateAfter] {
            let trailing = event(kind, (Some(1), Some(99)), (None, None), Some(1));
            assert_deleted_then_restored(
                &group_options(composite, false),
                &[INITIAL, DELETED, trailing],
                RESTORED,
                RESTORED.values,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn delete_state_survives_subsequent_retractions() {
    for composite in [false, true] {
        for kind in [RowKind::Delete, RowKind::UpdateBefore] {
            for (trailing, right_sequence) in [
                (
                    event(kind, (None, None), (Some(3), Some(30)), None),
                    Some(3),
                ),
                (
                    event(kind, (Some(1), Some(99)), (None, None), Some(1)),
                    None,
                ),
                (event(kind, (None, None), (None, None), None), None),
            ] {
                assert_deleted_then_restored(
                    &group_options(composite, false),
                    &[INITIAL, DELETED, trailing],
                    RESTORED,
                    [Some(1), Some(3), Some(40), right_sequence, None, Some(1)],
                )
                .await;
            }
        }
    }
}

#[tokio::test]
async fn whole_row_delete_keeps_update_before_payload() {
    // Java PR 11178: after a DELETE, an UPDATE_BEFORE keeps the row removed
    // and still applies its non-null fields, so they are the baseline of the
    // restored row.
    let before = event(
        RowKind::UpdateBefore,
        (Some(9), Some(99)),
        (Some(9), Some(99)),
        Some(9),
    );
    let restored = event(RowKind::Insert, (None, None), (Some(3), Some(30)), None);
    assert_deleted_then_restored(
        &[("partial-update.remove-record-on-delete", "true")],
        &[INITIAL, DELETED, before],
        restored,
        [Some(1), Some(9), Some(99), Some(3), Some(30), Some(9)],
    )
    .await;
}

// Java PR 11178 handles an UPDATE_BEFORE under remove-record-on-delete as a
// retraction: it marks the row removed without re-initializing it and applies
// its own non-null fields, and a merge result removed only by UPDATE_BEFORE
// stays UPDATE_BEFORE. Every split of the events into commits, each flushed
// through the writer's pre-merge, must read the same row. One writer owns
// left_value, another writer owns right_value.
const OTHER_WRITER: Event = Event {
    values: [Some(1), None, None, None, Some(20), None],
    kind: RowKind::Insert,
};

fn left(kind: RowKind, value: i32) -> Event {
    event(kind, (None, Some(value)), (None, None), None)
}

#[tokio::test]
async fn update_before_pair_keeps_other_writer_fields() {
    // The +U brings the row back on top of the kept right_value = 20.
    assert_all_layouts(
        &[("partial-update.remove-record-on-delete", "true")],
        &[
            OTHER_WRITER,
            left(RowKind::Insert, 10),
            left(RowKind::UpdateBefore, 10),
            left(RowKind::UpdateAfter, 11),
        ],
        [Some(1), None, Some(11), None, Some(20), None],
    )
    .await;
}

#[tokio::test]
async fn lone_update_before_removes_row_until_restored() {
    // A key that ends with a lone -U reads no row. When the other writer
    // restores it, the kept left_value = 10 comes back, as after a DELETE.
    assert_deleted_then_restored(
        &[("partial-update.remove-record-on-delete", "true")],
        &[
            OTHER_WRITER,
            left(RowKind::Insert, 10),
            left(RowKind::UpdateBefore, 10),
        ],
        event(RowKind::Insert, (None, None), (None, Some(30)), None),
        [Some(1), None, Some(10), None, Some(30), None],
    )
    .await;
}

#[tokio::test]
async fn update_before_only_merge_keeps_older_fields() {
    // Two -U merged without an add stay UPDATE_BEFORE rather than DELETE, so a
    // later merge does not re-initialize the row and drop right_value = 20.
    assert_deleted_then_restored(
        &[("partial-update.remove-record-on-delete", "true")],
        &[
            OTHER_WRITER,
            left(RowKind::UpdateBefore, 10),
            left(RowKind::UpdateBefore, 11),
        ],
        left(RowKind::Insert, 12),
        [Some(1), None, Some(12), None, Some(20), None],
    )
    .await;
}

#[tokio::test]
async fn mixed_delete_add_and_update_before_keeps_other_writer_fields() {
    // Java PR 11178: over a committed right_value = 20 from another writer, an
    // add after DELETE clears the DELETE state, so -D, +I/+U, -U in one commit
    // persists UPDATE_BEFORE instead of DELETE and matches flushing after the
    // add.
    let options = &[("partial-update.remove-record-on-delete", "true")];
    let expected = Some([Some(1), None, Some(11), None, Some(20), None]);

    for add_kind in [RowKind::Insert, RowKind::UpdateAfter] {
        // Layout 1: -D, +I/+U, -U pre-merged in one commit, then +U.
        let combined = table(options).await;
        write(&combined, &[OTHER_WRITER]).await;
        write(
            &combined,
            &[
                left(RowKind::Delete, 5),
                left(add_kind, 10),
                left(RowKind::UpdateBefore, 10),
            ],
        )
        .await;
        assert_projections(&combined, None, 0b00).await;
        write(&combined, &[left(RowKind::UpdateAfter, 11)]).await;
        assert_projections(&combined, expected, 0b00).await;

        // Layout 2: flushed after +I/+U, then -U, then +U.
        let split = table(options).await;
        write(&split, &[OTHER_WRITER]).await;
        write(&split, &[left(RowKind::Delete, 5), left(add_kind, 10)]).await;
        write(&split, &[left(RowKind::UpdateBefore, 10)]).await;
        assert_projections(&split, None, 0b10).await;
        write(&split, &[left(RowKind::UpdateAfter, 11)]).await;
        assert_projections(&split, expected, 0b10).await;
    }
}

#[tokio::test]
async fn accepted_group_updates_restore_all_fields_across_merge_boundaries() {
    let other = event(RowKind::Insert, (None, None), (Some(3), Some(30)), None);
    for composite in [false, true] {
        for kind in [RowKind::Insert, RowKind::UpdateAfter] {
            for (sequence, tie) in [(2, 1), (2, 2), (3, 0)] {
                let restored = event(kind, (Some(sequence), Some(40)), (None, None), Some(tie));
                let old_delete = event(RowKind::Delete, (Some(1), Some(99)), (None, None), Some(1));
                assert_all_layouts(
                    &group_options(composite, false),
                    &[INITIAL, DELETED, other, restored, old_delete],
                    [
                        Some(1),
                        Some(sequence),
                        Some(40),
                        Some(3),
                        Some(30),
                        Some(tie),
                    ],
                )
                .await;
            }
        }
    }
}

#[tokio::test]
async fn deleted_aggregate_state_survives_merge_boundaries() {
    let other = event(RowKind::Insert, (None, None), (Some(3), Some(30)), None);
    let retract = event(RowKind::Delete, (None, None), (Some(4), Some(5)), None);
    for composite in [false, true] {
        assert_deleted_then_restored(
            &group_options(composite, true),
            &[INITIAL, DELETED, other, retract],
            RESTORED,
            [Some(1), Some(3), Some(40), Some(4), Some(25), Some(1)],
        )
        .await;
    }
}

#[tokio::test]
async fn ignore_delete_preserves_existing_group_values() {
    let mut options = group_options(true, false);
    options.retain(|(key, _)| *key != "partial-update.remove-record-on-sequence-group");
    options.push(("ignore-delete", "true"));
    let other = event(RowKind::Insert, (None, None), (Some(3), Some(30)), None);
    assert_all_layouts(
        &options,
        &[INITIAL, DELETED, other],
        [Some(1), Some(1), Some(10), Some(3), Some(30), Some(1)],
    )
    .await;
}

#[tokio::test]
async fn whole_row_delete_precedes_aggregate_retraction() {
    // The groups are visited in name order. The last case has two delete
    // groups: the first is stale and the second accepts an equal version.
    for (delete_groups, max_field, left_version, right_version) in [
        ("seq_left", "fields.right_value.aggregate-function", 2, 2),
        ("seq_right", "fields.left_value.aggregate-function", 2, 2),
        (
            "seq_left,seq_right",
            "fields.left_value.aggregate-function",
            0,
            1,
        ),
    ] {
        let options = [
            ("fields.seq_left.sequence-group", "left_value"),
            ("fields.seq_right.sequence-group", "right_value"),
            (
                "partial-update.remove-record-on-sequence-group",
                delete_groups,
            ),
            (max_field, "max"),
        ];
        let mut other_key = INITIAL;
        other_key.values[0] = Some(2);
        let delete = event(
            RowKind::Delete,
            (Some(left_version), Some(10)),
            (Some(right_version), Some(20)),
            None,
        );
        for boundaries in [0, 0b10] {
            let table = table(&options).await;
            write_layout(&table, &[INITIAL, other_key, delete], boundaries).await;
            assert_projections(&table, Some(other_key.values), boundaries).await;
        }
    }
}

#[tokio::test]
async fn aggregate_retraction_without_whole_row_delete() {
    for (kind, delete_version) in [
        (RowKind::Delete, Some(0)),
        (RowKind::Delete, None),
        (RowKind::UpdateBefore, Some(2)),
    ] {
        let table = table(&[
            ("fields.seq_left.sequence-group", "left_value"),
            ("fields.seq_right.sequence-group", "right_value"),
            (
                "partial-update.remove-record-on-sequence-group",
                "seq_right",
            ),
            ("fields.left_value.aggregate-function", "max"),
        ])
        .await;
        write(&table, &[INITIAL]).await;
        let retract = event(kind, (Some(2), Some(10)), (delete_version, Some(20)), None);
        write(&table, &[retract]).await;
        let builder = table.new_read_builder();
        let plan = builder.new_scan().plan().await.unwrap();
        let error = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Aggregate function 'max' does not support retract"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn whole_row_delete_restarts_first_value_aggregation() {
    // Java PartialUpdateMergeFunctionTest.testFirstNonNullValueAfterSequenceGroupDelete
    // (apache/paimon#10990): the whole-row delete resets the field
    // aggregators, so the reinserted row starts a new first value. In the
    // second case the removed value came from an older record.
    let left = |kind, sequence, value| event(kind, (Some(sequence), value), (None, None), None);
    let delete = left(RowKind::Delete, 11, None);
    let restored = left(RowKind::Insert, 12, Some(80));
    for function in ["first_non_null_value", "first_value"] {
        let options = [
            ("fields.seq_left.sequence-group", "left_value"),
            ("fields.seq_right.sequence-group", "right_value"),
            ("partial-update.remove-record-on-sequence-group", "seq_left"),
            ("fields.left_value.aggregate-function", function),
        ];
        for mut events in [
            vec![left(RowKind::Insert, 10, Some(70)), delete],
            vec![
                left(RowKind::Insert, 10, None),
                left(RowKind::Insert, 4, Some(70)),
                delete,
            ],
        ] {
            assert_deleted_then_restored(&options, &events, restored, restored.values).await;
            events.push(restored);
            assert_all_layouts(&options, &events, restored.values).await;
        }
    }
}

fn stale_delete_options() -> Vec<(&'static str, &'static str)> {
    let mut options = group_options(false, true);
    options.extend([
        (
            "fields.left_value.aggregate-function",
            "first_non_null_value",
        ),
        ("fields.left_value.ignore-retract", "true"),
    ]);
    options
}

fn stale_delete_history() -> [Event; 4] {
    [
        event(
            RowKind::Insert,
            (Some(10), Some(70)),
            (Some(1), Some(20)),
            None,
        ),
        event(RowKind::Insert, (None, None), (Some(2), Some(10)), None),
        event(RowKind::Delete, (Some(3), None), (Some(3), Some(5)), None),
        event(
            RowKind::Insert,
            (Some(11), Some(80)),
            (Some(4), Some(7)),
            None,
        ),
    ]
}

async fn prepare_first_partition() -> (Table, TableCommit, Vec<CommitMessage>) {
    let mut options = stale_delete_options();
    options.push(("write-only", "true"));
    let table = table_with_partitions(&options, &["seq_tie"]).await;
    let first = [INITIAL, RESTORED];
    let (commit, messages) = prepare(&table, &first, event_kinds(&first)).await;
    assert_eq!(messages[0].check_from_snapshot, Some(0));
    let initial = event(
        RowKind::Insert,
        (Some(500), Some(10)),
        (None, None),
        Some(2),
    );
    write(&table, &[initial]).await;
    (table, commit, messages)
}

#[tokio::test]
async fn mixed_partitions_reject_stale_reduction_after_truncate() {
    let (table, commit, mut messages) = prepare_first_partition().await;
    let left = |kind, seq, value| event(kind, (Some(seq), value), (None, None), Some(2));
    let updates = [
        left(RowKind::Insert, 1, Some(11)),
        left(RowKind::Delete, 2, None),
        left(RowKind::Insert, 3, Some(33)),
        left(RowKind::Insert, 4, Some(44)),
    ];
    let (_, second) = prepare(&table, &updates, event_kinds(&updates)).await;
    assert_eq!(second[0].check_from_snapshot, Some(1));
    messages.extend(second);
    commit.truncate_table().await.unwrap();

    // The DELETE was stale at snapshot 1, but must remove the prefix now.
    let result = commit.commit(messages.clone()).await;
    assert_projections(&table, None, 0).await;
    let error = result.unwrap_err();
    assert!(
        error.to_string().contains("Partial-update bucket changed"),
        "{error}"
    );
    commit.abort(&messages).await.unwrap();
    write(&table, &updates).await;
    assert_projections(&table, Some(left(RowKind::Insert, 4, Some(33)).values), 0).await;
}

#[tokio::test]
async fn mixed_partitions_accept_fresh_raw_and_reduced_updates() {
    let updates = [501, 502, 503, 504].map(|seq| {
        event(
            RowKind::Insert,
            (Some(seq), Some(20)),
            (None, None),
            Some(2),
        )
    });
    for (rows, baseline) in [(&updates[..1], None), (&updates[..], Some(1))] {
        let (table, commit, mut messages) = prepare_first_partition().await;
        let (_, second) = prepare(&table, rows, event_kinds(rows)).await;
        assert_eq!(second[0].check_from_snapshot, baseline);
        messages.extend(second);
        commit.commit(messages).await.unwrap();
        let first = [Some(1), Some(3), Some(10), Some(1), Some(20), Some(1)];
        let mut second = rows.last().unwrap().values;
        second[2] = Some(10);
        assert_rows(&table, &[first, second], 0).await;
    }
}

#[tokio::test]
async fn mixed_partitions_keep_sequence_check_with_unrelated_delete() {
    use paimon::spec::{Datum, PredicateBuilder};

    let (table, commit, mut messages) = prepare_first_partition().await;
    let insert = |partition, seq| {
        event(
            RowKind::Insert,
            (Some(seq), Some(seq)),
            (None, None),
            Some(partition),
        )
    };
    let row = [insert(2, 504)];
    let (_, raw) = prepare(&table, &row, event_kinds(&row)).await;
    assert_eq!(raw[0].check_from_snapshot, None);
    messages.extend(raw);

    // Partition 2 has advanced past the prepared file's sequence. Deleting
    // partition 3 in the same commit must not let that file interleave.
    write(&table, &[insert(2, 501), insert(2, 502), insert(3, 1)]).await;
    let predicate = PredicateBuilder::new(table.schema().fields())
        .equal("seq_tie", Datum::Int(3))
        .unwrap();
    let removed = table
        .new_write_builder()
        .new_update()
        .unwrap()
        .delete_by_predicate(Some(predicate))
        .await
        .unwrap();
    assert!(!removed[0].deleted_files.is_empty());
    messages.extend(removed);
    let error = commit.commit(messages).await.unwrap_err();
    assert!(
        error.to_string().contains("Partial-update bucket changed"),
        "{error}"
    );
}

async fn dynamic_bucket_table() -> Table {
    let mut options = stale_delete_options();
    options.extend([("bucket", "-1"), ("write-only", "true")]);
    table(&options).await
}

async fn prepare_checkpoint(writer: &mut TableWrite, events: &[Event]) -> Vec<CommitMessage> {
    let batch = event_batch(events, event_kinds(events));
    writer.write_arrow(&[batch], Some(7)).await.unwrap();
    writer.prepare_commit().await.unwrap()
}

fn left_event(kind: RowKind, sequence: i32, value: Option<i32>) -> Event {
    event(kind, (Some(sequence), value), (None, None), None)
}

// The DELETE at 2 is stale after sequence 500, but removes the row otherwise.
fn conditional_delete() -> [Event; 4] {
    [
        left_event(RowKind::Insert, 1, Some(11)),
        left_event(RowKind::Delete, 2, None),
        left_event(RowKind::Insert, 3, Some(33)),
        left_event(RowKind::Insert, 4, Some(44)),
    ]
}

#[tokio::test]
async fn restored_writer_does_not_reduce_against_an_unpublished_checkpoint() {
    for (truncate, expected) in [
        (true, left_event(RowKind::Insert, 4, Some(33))),
        (false, left_event(RowKind::Insert, 500, Some(44))),
    ] {
        let table = dynamic_bucket_table().await;
        let builder = table.new_write_builder().with_restore_snapshot(0).unwrap();
        let mut writer = builder.new_write().unwrap();
        let initial = left_event(RowKind::Insert, 500, Some(10));
        let first = prepare_checkpoint(&mut writer, &[initial]).await;
        let second = prepare_checkpoint(&mut writer, &conditional_delete()).await;

        let commit = builder.new_commit();
        commit.commit_with_identifier(first, 1).await.unwrap();
        if truncate {
            let other = table.new_write_builder().new_commit();
            other.truncate_table().await.unwrap();
        }
        commit.commit_with_identifier(second, 2).await.unwrap();
        assert_projections(&table, Some(expected.values), 0).await;
    }
}

#[tokio::test]
async fn restored_writer_reduces_against_its_published_checkpoint() {
    let table = dynamic_bucket_table().await;
    let builder = table.new_write_builder().with_restore_snapshot(0).unwrap();
    let mut writer = builder.new_write().unwrap();
    let commit = builder.new_commit();
    let initial = left_event(RowKind::Insert, 1, Some(10));
    let first = prepare_checkpoint(&mut writer, &[initial]).await;
    commit.commit_with_identifier(first, 1).await.unwrap();
    for id in 1..=2 {
        let updates = [2, 3, 4, 5].map(|n| {
            let sequence = (id - 1) * 4 + n;
            left_event(RowKind::Insert, sequence, Some(sequence * 10))
        });
        let messages = prepare_checkpoint(&mut writer, &updates).await;
        assert_eq!(messages[0].check_from_snapshot, Some(id.into()));
        assert_eq!(messages[0].new_files.len(), 1);
        let next = i64::from(id) + 1;
        commit.commit_with_identifier(messages, next).await.unwrap();
        let expected = left_event(RowKind::Insert, id * 4 + 1, Some(10));
        assert_projections(&table, Some(expected.values), 0).await;
    }

    // Every version so far precedes this DELETE. It becomes the first one if
    // the table is truncated, so the reduction must not be published then.
    let mut stale = conditional_delete();
    stale[3] = left_event(RowKind::Insert, 100, Some(44));
    let messages = prepare_checkpoint(&mut writer, &stale).await;
    assert_eq!(messages[0].check_from_snapshot, Some(3));
    let other = table.new_write_builder().new_commit();
    other.truncate_table().await.unwrap();
    let error = commit
        .commit_with_identifier(messages, 4)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("Partial-update bucket changed"),
        "{error}"
    );
    assert_projections(&table, None, 0).await;
}

#[tokio::test]
async fn overwrite_writer_does_not_reduce_against_an_earlier_prepare() {
    for (together, expected) in [
        (true, left_event(RowKind::Insert, 500, Some(44))),
        (false, left_event(RowKind::Insert, 4, Some(33))),
    ] {
        let table = dynamic_bucket_table().await;
        let builder = table.new_write_builder().with_overwrite();
        let mut writer = builder.new_write().unwrap();
        let initial = left_event(RowKind::Insert, 500, Some(10));
        let mut first = prepare_checkpoint(&mut writer, &[initial]).await;
        let second = prepare_checkpoint(&mut writer, &conditional_delete()).await;

        let commit = builder.new_commit();
        if together {
            first.extend(second);
            commit.overwrite(first, None).await.unwrap();
        } else {
            commit.overwrite(first, None).await.unwrap();
            commit.overwrite(second, None).await.unwrap();
        }
        assert_projections(&table, Some(expected.values), 0).await;
    }
}

#[tokio::test]
async fn concurrent_insert_makes_prepared_delete_stale() {
    // Reserve sequence zero for another key so the concurrent INSERT sorts
    // before every prepared update to id 1. The padding tombstone stays hidden.
    let mut padding = DELETED;
    padding.values[0] = Some(2);
    let [initial, prefix, delete, restored] = stale_delete_history();
    let events = [
        padding,
        prefix,
        delete,
        restored,
        event(
            RowKind::Insert,
            (Some(12), Some(90)),
            (Some(5), Some(9)),
            None,
        ),
    ];
    // If the reduction is published first, an older prepared INSERT must
    // not be allowed to sort ahead of the DELETE that discarded its prefix.
    let reverse = table(&stale_delete_options()).await;
    let (other, insert) = prepare(&reverse, &[initial], event_kinds(&[initial])).await;
    write(&reverse, &events).await;
    let error = other.commit(insert).await.unwrap_err();
    assert!(
        error.to_string().contains("Partial-update bucket changed"),
        "{error}"
    );

    let table = table(&stale_delete_options()).await;
    let (commit, prepared) = prepare(&table, &events, event_kinds(&events)).await;
    let decoded = CommitMessage::deserialize(
        COMMIT_MESSAGE_SERIALIZER_VERSION,
        &prepared[0].serialize().unwrap(),
    )
    .unwrap();
    let (other, insert) = prepare(&table, &[initial], event_kinds(&[initial])).await;
    // Submitting both writers in one commit must not bypass the conflict check.
    let combined = [insert.clone(), prepared.clone()].concat();
    let error = commit.commit(combined).await.unwrap_err();
    assert!(
        error.to_string().contains("same partition and bucket"),
        "{error}"
    );
    other.commit(insert).await.unwrap();
    let error = commit.commit(vec![decoded]).await.unwrap_err();
    assert!(
        error.to_string().contains("Partial-update bucket changed"),
        "{error}"
    );
    assert_projections(&table, Some(initial.values), 0).await;
    commit.abort(&prepared).await.unwrap();

    // The DELETE at 3 can only retract 5. It cannot discard the preceding 10.
    write(&table, &events).await;
    let expected = [Some(1), Some(12), Some(70), Some(5), Some(41), None];
    assert_projections(&table, Some(expected), 1).await;
}

#[tokio::test]
async fn stale_delete_preserves_updates_before_it_across_merge_boundaries() {
    let options = stale_delete_options();
    // Sequence 10 makes the DELETE at 3 a retraction even when the writer
    // only sees the right group's update before it. Keep 20 + 10 - 5 + 7.
    let events = stale_delete_history();
    let expected = [Some(1), Some(11), Some(70), Some(4), Some(32), None];
    assert_all_layouts(&options, &events, expected).await;

    // A null kind also means INSERT when the prefix is written separately.
    let table = table(&options).await;
    write(&table, &events[..1]).await;
    write_with_kinds(
        &table,
        &events[1..],
        Int8Array::from(vec![None, Some(3), Some(0)]),
    )
    .await;
    assert_projections(&table, Some(expected), 1).await;
}

#[tokio::test]
async fn descending_composite_first_value_keeps_the_last_older_non_null_input() {
    let mut options = group_options(true, true);
    options.extend([
        (
            "fields.seq_left,seq_tie.sequence-group.sort-order",
            "descending",
        ),
        (
            "fields.left_value.aggregate-function",
            "first_non_null_value",
        ),
    ]);
    let add = |tie, value, seq, amount| {
        event(
            RowKind::Insert,
            (Some(10), value),
            (Some(seq), Some(amount)),
            Some(tie),
        )
    };
    // With tie 5 in a previous file, 9 and 8 are older, 7 is null, and
    // 4 advances the sequence. All five inputs contribute to the sum.
    let events = [
        add(5, Some(70), 1, 20),
        add(9, Some(90), 2, 2),
        add(8, Some(80), 3, 3),
        add(7, None, 4, 4),
        add(4, Some(40), 5, 5),
    ];
    assert_all_layouts(
        &options,
        &events,
        [Some(1), Some(10), Some(80), Some(5), Some(34), Some(4)],
    )
    .await;
}

#[tokio::test]
async fn older_insert_after_delete_initializes_first_value_across_merge_boundaries() {
    let mut options = group_options(false, false);
    options.push(("fields.left_value.aggregate-function", "first_value"));
    // The older insert initializes first_value with the DELETE's null
    // without restoring the row. The insert at 12 must keep that null.
    let events = [
        event(RowKind::Delete, (Some(11), None), (None, None), None),
        event(RowKind::Insert, (Some(9), Some(60)), (None, None), None),
        event(RowKind::Insert, (Some(12), Some(80)), (None, None), None),
    ];
    assert_all_layouts(
        &options,
        &events,
        [Some(1), Some(12), None, None, None, None],
    )
    .await;
}

#[tokio::test]
async fn reinsert_applies_delete_payload_once_across_merge_boundaries() {
    let mut options = group_options(false, true);
    options.push((
        "fields.left_value.aggregate-function",
        "first_not_null_value",
    ));
    let delete = event(
        RowKind::Delete,
        (Some(2), Some(10)),
        (Some(2), Some(5)),
        None,
    );
    let restored = event(
        RowKind::UpdateAfter,
        (Some(3), Some(40)),
        (Some(3), Some(7)),
        None,
    );
    let later = event(
        RowKind::Insert,
        (Some(4), Some(50)),
        (Some(4), Some(8)),
        None,
    );
    assert_all_layouts(
        &options,
        &[INITIAL, delete, restored, later],
        [Some(1), Some(4), Some(40), Some(4), Some(20), None],
    )
    .await;
}

#[tokio::test]
async fn retraction_between_delete_and_reinsert_applies_once_across_merge_boundaries() {
    // The UPDATE_BEFORE retracts 2 from the DELETE payload's sum of 5 before
    // the reinsert adds 7, and the reinsert restarts the first non-null value.
    let mut options = group_options(false, true);
    options.push((
        "fields.left_value.aggregate-function",
        "first_non_null_value",
    ));
    let events = [
        INITIAL,
        event(
            RowKind::Delete,
            (Some(2), Some(10)),
            (Some(2), Some(5)),
            None,
        ),
        event(
            RowKind::UpdateBefore,
            (None, None),
            (Some(3), Some(2)),
            None,
        ),
        event(
            RowKind::Insert,
            (Some(4), Some(40)),
            (Some(4), Some(7)),
            None,
        ),
    ];
    assert_all_layouts(
        &options,
        &events,
        [Some(1), Some(4), Some(40), Some(4), Some(10), None],
    )
    .await;
}
