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

//! A partial-update merge that starts with a retraction must not count the
//! retracted value twice (apache/paimon#11273).

mod common;

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Decimal128Array, Int32Array, Int64Array, Int8Array, RecordBatch,
};
use arrow_schema::{DataType as ArrowType, Field, Schema as ArrowSchema};
use common::incremental_helpers::{memory_table, persist_table_schema, setup_dirs};
use futures::TryStreamExt;
use paimon::spec::{
    BigIntType, DataType, DecimalType, IntType, RowKind, Schema, TableSchema, VALUE_KIND_FIELD_NAME,
};
use paimon::table::{CommitMessage, CompactResult, Table};
use RowKind::{Delete, Insert, UpdateAfter, UpdateBefore};

async fn table(required: bool) -> Table {
    table_with(required, &[("bucket", "1")]).await
}

async fn table_with(required: bool, options: &[(&str, &str)]) -> Table {
    let mut schema = Schema::builder()
        .primary_key(["id"])
        .option("merge-engine", "partial-update")
        .option("fields.seq.sequence-group", "amount")
        .option("fields.amount.aggregate-function", "sum")
        .column("id", DataType::Int(IntType::with_nullable(false)))
        .column(
            "amount",
            DataType::BigInt(BigIntType::with_nullable(!required)),
        )
        .column("seq", DataType::Int(IntType::new()));
    for (key, value) in options {
        schema = schema.option(*key, *value);
    }
    let schema = schema.build().unwrap();
    let path = format!("memory:/pu-first-retract-{}", uuid::Uuid::new_v4());
    let (file_io, table) = memory_table(&path, TableSchema::new(0, &schema));
    setup_dirs(&file_io, &path).await;
    persist_table_schema(&file_io, &path, table.schema()).await;
    table
}

async fn write(table: &Table, rows: &[(RowKind, i64, Option<i32>)], required: bool) {
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer
        .write_arrow_batch(&batch(rows, required))
        .await
        .unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();
}

fn batch(rows: &[(RowKind, i64, Option<i32>)], required: bool) -> RecordBatch {
    keyed_batch(1, rows, required)
}

fn keyed_batch(id: i32, rows: &[(RowKind, i64, Option<i32>)], required: bool) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", ArrowType::Int32, false),
        Field::new("amount", ArrowType::Int64, !required),
        Field::new("seq", ArrowType::Int32, true),
        Field::new(VALUE_KIND_FIELD_NAME, ArrowType::Int8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![id; rows.len()])) as ArrayRef,
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
            Arc::new(Int8Array::from(
                rows.iter().map(|row| row.0.to_value()).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

async fn compact(table: &Table) {
    let builder = table.new_compact_builder();
    let plan = builder.new_planner().unwrap().plan().await.unwrap();
    let executor = builder.new_executor().unwrap();
    let mut results: Vec<CompactResult> = Vec::new();
    for task in plan.tasks() {
        results.push(executor.execute(task).await.unwrap());
    }
    builder
        .new_commit()
        .unwrap()
        .commit_compact(results)
        .await
        .unwrap();
}

async fn amounts(table: &Table) -> Vec<Option<i64>> {
    try_amounts(table).await.unwrap()
}

async fn try_amounts(table: &Table) -> paimon::Result<Vec<Option<i64>>> {
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await?;
    let batches: Vec<RecordBatch> = builder
        .new_read()?
        .to_arrow(plan.splits())?
        .try_collect()
        .await?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            let amounts = batch
                .column_by_name("amount")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone();
            (0..amounts.len()).map(move |row| (!amounts.is_null(row)).then(|| amounts.value(row)))
        })
        .collect())
}

#[tokio::test]
async fn retraction_and_update_in_one_commit() {
    for (required, compacted, amount) in [
        (false, false, 90),
        (false, false, 60),
        (true, false, 60),
        (false, true, 60),
    ] {
        let table = table(required).await;
        write(&table, &[(Insert, 90, Some(1))], required).await;
        if compacted {
            compact(&table).await;
        }
        write(
            &table,
            &[(UpdateBefore, 90, Some(2)), (UpdateAfter, amount, Some(3))],
            required,
        )
        .await;
        assert_eq!(amounts(&table).await, vec![Some(amount)]);
        compact(&table).await;
        assert_eq!(amounts(&table).await, vec![Some(amount)]);
    }
}

#[tokio::test]
async fn retraction_only_commit_before_update() {
    for required in [false, true] {
        let table = table(required).await;
        write(
            &table,
            &[(Insert, 40, Some(1)), (Insert, 50, Some(2))],
            required,
        )
        .await;
        write(
            &table,
            &[(UpdateBefore, 40, Some(3)), (UpdateBefore, 50, Some(4))],
            required,
        )
        .await;
        assert_eq!(amounts(&table).await, vec![Some(0)]);
        write(&table, &[(UpdateAfter, 60, Some(5))], required).await;
        assert_eq!(amounts(&table).await, vec![Some(60)]);
        compact(&table).await;
        assert_eq!(amounts(&table).await, vec![Some(60)]);
    }
}

/// UPDATE_BEFORE rows merged in one flush stay UPDATE_BEFORE, so a sequence
/// group that removes the row on DELETE still subtracts them later.
#[tokio::test]
async fn retraction_only_commit_with_remove_record_on_sequence_group() {
    for (together, compacted) in [(false, false), (true, false), (false, true), (true, true)] {
        let table = table_with(
            false,
            &[
                ("bucket", "1"),
                ("partial-update.remove-record-on-sequence-group", "seq"),
            ],
        )
        .await;
        write(
            &table,
            &[(Insert, 40, Some(1)), (Insert, 50, Some(2))],
            false,
        )
        .await;
        let retractions = [(UpdateBefore, 40, Some(3)), (UpdateBefore, 50, Some(4))];
        if together {
            write(&table, &retractions, false).await;
        } else {
            for retraction in retractions {
                write(&table, &[retraction], false).await;
            }
        }
        let case = format!("together={together}, compacted={compacted}");
        assert_eq!(amounts(&table).await, vec![Some(0)], "{case}");
        if compacted {
            compact(&table).await;
            assert_eq!(amounts(&table).await, vec![Some(0)], "{case}");
        }
        write(&table, &[(UpdateAfter, 60, Some(5))], false).await;
        assert_eq!(amounts(&table).await, vec![Some(60)], "{case}");
        compact(&table).await;
        assert_eq!(amounts(&table).await, vec![Some(60)], "{case}");
    }
}

/// Retractions whose sequence group is skipped leave a required sum unchanged.
#[tokio::test]
async fn required_sum_with_skipped_sequence_group() {
    let table = table(true).await;
    write(&table, &[(Insert, 17, Some(1))], true).await;
    write(
        &table,
        &[(UpdateBefore, 1, None), (UpdateBefore, 2, None)],
        true,
    )
    .await;
    assert_eq!(amounts(&table).await, vec![Some(17)]);
    write(
        &table,
        &[(UpdateBefore, 3, None), (UpdateAfter, 5, Some(2))],
        true,
    )
    .await;
    assert_eq!(amounts(&table).await, vec![Some(22)]);
}

/// Retractions that sum to the minimum of a checked sum merge with the
/// inserts of the same commit. When a key only has such retractions, no
/// one retraction can represent them, so the flush writes them as they are
/// and reads like separate commits, which still fail to negate the minimum
/// (apache/paimon#11636).
#[tokio::test]
async fn checked_sum_retracted_to_its_minimum() {
    let inserts = [
        (Insert, -1, Some(1)),
        (Insert, i64::MAX, Some(2)),
        (Insert, 1, Some(3)),
    ];
    let retractions = [
        (UpdateBefore, i64::MAX, Some(4)),
        (UpdateBefore, 1, Some(5)),
    ];
    let options = [
        ("bucket", "1"),
        ("fields.amount.sum.fail-on-overflow", "true"),
    ];
    for required in [false, true] {
        let table = table_with(required, &options).await;
        write(&table, &[&inserts[..], &retractions[..]].concat(), required).await;
        assert_eq!(amounts(&table).await, vec![Some(-1)]);
        compact(&table).await;
        assert_eq!(amounts(&table).await, vec![Some(-1)]);
        write(&table, &[(UpdateBefore, -1, Some(6))], required).await;
        assert_eq!(amounts(&table).await, vec![Some(0)]);

        let mut reads = Vec::new();
        for split in [false, true] {
            let table = table_with(required, &options).await;
            if split {
                for row in retractions {
                    write(&table, &[row], required).await;
                }
            } else {
                write(&table, &retractions, required).await;
            }
            reads.push(try_amounts(&table).await.map_err(|error| error.to_string()));
        }
        assert!(reads[0].is_err(), "{reads:?}");
        assert_eq!(reads[0], reads[1]);
    }
}

/// The postpone writer checks that a retraction is supported without summing it.
#[tokio::test]
async fn postpone_writer_keeps_a_retraction_of_the_minimum() {
    let table = table_with(
        true,
        &[
            ("bucket", "-2"),
            ("fields.amount.sum.fail-on-overflow", "true"),
        ],
    )
    .await;
    write(&table, &[(Insert, i64::MIN, Some(1))], true).await;
    let mut writer = table.new_write_builder().new_write().unwrap();
    writer
        .write_arrow_batch(&batch(&[(UpdateBefore, i64::MIN, Some(2))], true))
        .await
        .unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    assert_eq!(messages[0].new_files[0].delete_row_count, Some(1));
}

/// A NULL sequence leaves the group untouched, so the postpone writer accepts
/// a retraction of the minimum that no merge would negate.
#[tokio::test]
async fn postpone_writer_commits_a_null_sequence_retraction_of_the_minimum() {
    let table = table_with(
        true,
        &[
            ("bucket", "-2"),
            ("fields.amount.sum.fail-on-overflow", "true"),
        ],
    )
    .await;
    write(&table, &[(UpdateBefore, i64::MIN, None)], true).await;
}

/// A checked sum whose update pair passes through `0 - i64::MIN` in one
/// commit keeps the value, as it does when the pair is split.
#[tokio::test]
async fn checked_sum_update_pair_of_the_minimum() {
    let options = [
        ("bucket", "1"),
        ("fields.amount.sum.fail-on-overflow", "true"),
    ];
    let pair = [
        (UpdateBefore, i64::MIN, Some(2)),
        (UpdateAfter, i64::MIN, Some(3)),
    ];
    for required in [false, true] {
        for split in [false, true] {
            let table = table_with(required, &options).await;
            write(&table, &[(Insert, i64::MIN, Some(1))], required).await;
            if split {
                for row in pair {
                    write(&table, &[row], required).await;
                }
            } else {
                write(&table, &pair, required).await;
            }
            assert_eq!(amounts(&table).await, vec![Some(i64::MIN)]);
            compact(&table).await;
            assert_eq!(amounts(&table).await, vec![Some(i64::MIN)]);
        }
    }
}

async fn decimal_table(precision: u32) -> Table {
    decimal_table_with(precision, &[]).await
}

async fn decimal_table_with(precision: u32, options: &[(&str, &str)]) -> Table {
    let mut schema = Schema::builder()
        .primary_key(["id"])
        .option("bucket", "1")
        .option("merge-engine", "partial-update")
        .option("fields.seq.sequence-group", "amount")
        .option("fields.amount.aggregate-function", "sum")
        .column("id", DataType::Int(IntType::with_nullable(false)))
        .column(
            "amount",
            DataType::Decimal(DecimalType::new(precision, 0).unwrap()),
        )
        .column("seq", DataType::Int(IntType::new()));
    for (key, value) in options {
        schema = schema.option(*key, *value);
    }
    let schema = schema.build().unwrap();
    let path = format!("memory:/pu-first-retract-decimal-{}", uuid::Uuid::new_v4());
    let (file_io, table) = memory_table(&path, TableSchema::new(0, &schema));
    setup_dirs(&file_io, &path).await;
    persist_table_schema(&file_io, &path, table.schema()).await;
    table
}

async fn write_decimal(table: &Table, precision: u8, rows: &[(RowKind, i128, i32)]) {
    try_write_decimal(table, precision, rows).await.unwrap();
}

async fn try_write_decimal(
    table: &Table,
    precision: u8,
    rows: &[(RowKind, i128, i32)],
) -> paimon::Result<()> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", ArrowType::Int32, false),
        Field::new("amount", ArrowType::Decimal128(precision, 0), true),
        Field::new("seq", ArrowType::Int32, true),
        Field::new(VALUE_KIND_FIELD_NAME, ArrowType::Int8, false),
    ]));
    let amounts = Decimal128Array::from(rows.iter().map(|row| row.1).collect::<Vec<_>>())
        .with_precision_and_scale(precision, 0)
        .unwrap();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1; rows.len()])) as ArrayRef,
            Arc::new(amounts),
            Arc::new(Int32Array::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
            Arc::new(Int8Array::from(
                rows.iter().map(|row| row.0.to_value()).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&batch).await?;
    let messages = writer.prepare_commit().await?;
    builder.new_commit().commit(messages).await
}

async fn decimal_amounts(table: &Table) -> Vec<Option<i128>> {
    try_decimal_amounts(table).await.unwrap()
}

async fn try_decimal_amounts(table: &Table) -> paimon::Result<Vec<Option<i128>>> {
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await?;
    let batches: Vec<RecordBatch> = builder
        .new_read()?
        .to_arrow(plan.splits())?
        .try_collect()
        .await?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            let amounts = batch
                .column_by_name("amount")
                .unwrap()
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .clone();
            (0..amounts.len()).map(move |row| (!amounts.is_null(row)).then(|| amounts.value(row)))
        })
        .collect())
}

/// A flush that starts with a retraction keeps its rows when a partial sum
/// such as 160 does not fit DECIMAL(2, 0), so nothing is lost.
#[tokio::test]
async fn decimal_sum_leaves_its_precision_within_a_commit() {
    let retractions = [
        (UpdateBefore, -80, 2),
        (UpdateBefore, -80, 3),
        (UpdateBefore, 60, 4),
        (UpdateBefore, 60, 5),
    ];
    let updates = [
        (UpdateBefore, -80, 2),
        (UpdateAfter, 60, 3),
        (UpdateBefore, 60, 4),
        (UpdateAfter, -70, 5),
    ];
    for (rows, expected) in [(retractions, -40), (updates, -70)] {
        for split in [false, true] {
            let table = decimal_table(2).await;
            write_decimal(&table, 2, &[(Insert, -80, 1)]).await;
            if split {
                for row in rows {
                    write_decimal(&table, 2, &[row]).await;
                }
            } else {
                write_decimal(&table, 2, &rows).await;
            }
            assert_eq!(decimal_amounts(&table).await, vec![Some(expected)]);
            compact(&table).await;
            assert_eq!(decimal_amounts(&table).await, vec![Some(expected)]);
        }
    }
}

/// A partial sum of a DECIMAL(38, 0) update within one commit can leave
/// i128 although the change and every stored amount fit.
#[tokio::test]
async fn decimal_sum_leaves_i128_within_a_commit() {
    let u = 10i128.pow(36);
    for sign in [1, -1] {
        let updates = [
            (UpdateBefore, -90 * u * sign, 2),
            (UpdateAfter, 90 * u * sign, 3),
            (UpdateBefore, 90 * u * sign, 4),
            (UpdateAfter, -70 * u * sign, 5),
        ];
        for split in [false, true] {
            let table = decimal_table(38).await;
            write_decimal(&table, 38, &[(Insert, -90 * u * sign, 1)]).await;
            if split {
                for row in updates {
                    write_decimal(&table, 38, &[row]).await;
                }
            } else {
                write_decimal(&table, 38, &updates).await;
            }
            let expected = vec![Some(-70 * u * sign)];
            assert_eq!(decimal_amounts(&table).await, expected, "split={split}");
            compact(&table).await;
            assert_eq!(decimal_amounts(&table).await, expected, "split={split}");
        }
    }
}

type Row = (RowKind, i64, Option<i32>);

async fn try_compact(table: &Table) -> paimon::Result<()> {
    let builder = table.new_compact_builder();
    let plan = builder.new_planner()?.plan().await?;
    let executor = builder.new_executor()?;
    let mut results: Vec<CompactResult> = Vec::new();
    for task in plan.tasks() {
        results.push(executor.execute(task).await?);
    }
    builder.new_commit()?.commit_compact(results).await?;
    Ok(())
}

/// Retractions of an aggregate whose retract state cannot be replayed from
/// one row stay in their files, so compaction does not change what a later
/// insert reads.
#[tokio::test]
async fn retractions_without_replayable_state_are_not_compacted() {
    let cases = [
        ("product", None, (Insert, 12, Some(4))),
        (
            "last_non_null_value",
            Some(("sequence.field", "seq")),
            (Insert, 99, Some(1)),
        ),
    ];
    for (function, extra, late) in cases {
        let mut expected = None;
        for compacted in [false, true] {
            let mut options = vec![
                ("bucket", "1"),
                ("write-only", "true"),
                ("fields.amount.aggregate-function", function),
            ];
            options.extend(extra);
            let table = table_with(false, &options).await;
            write(&table, &[(UpdateBefore, 2, Some(2))], false).await;
            write(&table, &[(UpdateBefore, 3, Some(3))], false).await;
            if compacted {
                // Refusing the rewrite of product keeps the inputs, like main
                // does. One retraction replays last_non_null_value.
                let _ = try_compact(&table).await;
            }
            write(&table, &[late], false).await;
            let read = amounts(&table).await;
            match &expected {
                None => expected = Some(read),
                Some(expected) => assert_eq!(&read, expected, "{function}"),
            }
        }
    }
}

/// A removing DELETE followed by an insert in one commit resets the row, as
/// it does when the two are committed separately, even when an earlier file
/// retracted the sum.
#[tokio::test]
async fn removing_delete_and_insert_in_one_commit() {
    let cases: [(&[Row], i64); 5] = [
        (&[(Delete, 0, Some(2)), (Insert, 20, Some(3))], 20),
        (&[(Delete, 5, Some(2)), (Insert, 20, Some(3))], 25),
        (
            &[
                (Insert, 7, Some(2)),
                (Delete, 0, Some(3)),
                (Insert, 20, Some(4)),
            ],
            20,
        ),
        (
            &[
                (Delete, 0, Some(2)),
                (UpdateBefore, 4, Some(3)),
                (Insert, 20, Some(4)),
            ],
            16,
        ),
        (
            &[
                (Delete, 0, Some(2)),
                (Insert, 3, Some(3)),
                (Delete, 5, Some(4)),
                (Insert, 20, Some(5)),
            ],
            25,
        ),
    ];
    for (rows, amount) in cases {
        for together in [true, false] {
            let table = table_with(
                false,
                &[
                    ("bucket", "1"),
                    ("write-only", "true"),
                    ("partial-update.remove-record-on-sequence-group", "seq"),
                ],
            )
            .await;
            write(&table, &[(UpdateBefore, 10, Some(1))], false).await;
            if together {
                write(&table, rows, false).await;
            } else {
                for row in rows {
                    write(&table, &[*row], false).await;
                }
            }
            let case = format!("{rows:?}, together={together}");
            assert_eq!(amounts(&table).await, vec![Some(amount)], "{case}");
            compact(&table).await;
            assert_eq!(amounts(&table).await, vec![Some(amount)], "{case}");
            write(&table, &[(UpdateAfter, 1, Some(9))], false).await;
            assert_eq!(amounts(&table).await, vec![Some(amount + 1)], "{case}");
        }
    }
}

const REMOVE_ON_SEQ: [(&str, &str); 3] = [
    ("bucket", "1"),
    ("write-only", "true"),
    ("partial-update.remove-record-on-sequence-group", "seq"),
];

/// The rows after a removing DELETE are kept as they are when the flush
/// writes them, so their sum need not fit the type on its own.
#[tokio::test]
async fn removing_delete_whose_later_rows_overflow_alone() {
    let rows = [(Delete, 900, 2), (UpdateBefore, 600, 3), (Insert, -600, 4)];
    for together in [true, false] {
        let table = decimal_table_with(3, &REMOVE_ON_SEQ).await;
        write_decimal(&table, 3, &[(Insert, 10, 1)]).await;
        if together {
            write_decimal(&table, 3, &rows).await;
        } else {
            for row in rows {
                write_decimal(&table, 3, &[row]).await;
            }
        }
        assert_eq!(
            decimal_amounts(&table).await,
            vec![Some(-300)],
            "{together}"
        );
        compact(&table).await;
        assert_eq!(
            decimal_amounts(&table).await,
            vec![Some(-300)],
            "{together}"
        );
    }
}

/// A DELETE that removes the row within a flush may not remove it after an
/// earlier file with a higher sequence, so the rows before it are kept.
#[tokio::test]
async fn delete_that_cannot_reset_earlier_files() {
    let cases: [(&[Row], i64); 4] = [
        (
            &[
                (Insert, 4, Some(2)),
                (Delete, 5, Some(3)),
                (Insert, 7, Some(11)),
            ],
            16,
        ),
        (&[(Insert, 4, Some(2)), (Delete, 5, Some(3))], 9),
        (
            &[
                (Insert, 4, Some(2)),
                (Insert, 1, Some(3)),
                (Delete, 5, Some(4)),
                (Insert, 7, Some(11)),
            ],
            17,
        ),
        (
            &[
                (Delete, 1, Some(2)),
                (Insert, 4, Some(3)),
                (Delete, 5, Some(4)),
                (Insert, 7, Some(11)),
            ],
            15,
        ),
    ];
    for (rows, amount) in cases {
        for together in [true, false] {
            let table = table_with(false, &REMOVE_ON_SEQ).await;
            write(&table, &[(Insert, 10, Some(10))], false).await;
            if together {
                write(&table, rows, false).await;
            } else {
                for row in rows {
                    write(&table, &[*row], false).await;
                }
            }
            let case = format!("{rows:?}, together={together}");
            assert_eq!(amounts(&table).await, vec![Some(amount)], "{case}");
            compact(&table).await;
            assert_eq!(amounts(&table).await, vec![Some(amount)], "{case}");
        }
    }
}

/// Rows whose merged sum does not fit the type, although every running value
/// does, are written as they are, so one flush reads like separate commits.
#[tokio::test]
async fn flush_whose_merged_sum_leaves_the_precision() {
    let cases: [&[(RowKind, i128, i32)]; 3] = [
        &[(UpdateBefore, 600, 2), (UpdateBefore, 600, 3)],
        &[
            (Insert, 1, 2),
            (UpdateBefore, 600, 3),
            (UpdateBefore, 600, 4),
        ],
        &[
            (UpdateBefore, 600, 2),
            (Insert, 1, 3),
            (UpdateBefore, 601, 4),
        ],
    ];
    for rows in cases {
        for together in [true, false] {
            for compact_between in [false, true] {
                let table = decimal_table_with(3, &[("write-only", "true")]).await;
                write_decimal(&table, 3, &[(Insert, 900, 1)]).await;
                if together {
                    write_decimal(&table, 3, rows).await;
                } else {
                    for row in rows {
                        write_decimal(&table, 3, &[*row]).await;
                    }
                }
                let case = format!("{rows:?}, together={together}, compact={compact_between}");
                let expected = 900
                    + rows
                        .iter()
                        .map(|row| if row.0.is_add() { row.1 } else { -row.1 })
                        .sum::<i128>();
                assert_eq!(
                    decimal_amounts(&table).await,
                    vec![Some(expected)],
                    "{case}"
                );
                if compact_between {
                    compact(&table).await;
                    assert_eq!(
                        decimal_amounts(&table).await,
                        vec![Some(expected)],
                        "{case}"
                    );
                }
                write_decimal(&table, 3, &[(Insert, 1, 9)]).await;
                assert_eq!(
                    decimal_amounts(&table).await,
                    vec![Some(expected + 1)],
                    "{case}"
                );
                compact(&table).await;
                assert_eq!(
                    decimal_amounts(&table).await,
                    vec![Some(expected + 1)],
                    "{case}"
                );
            }
        }
    }
}

/// The rows after a removing DELETE are merged into one row, so a long flush
/// adds two files and stays compactable.
#[tokio::test]
async fn removing_delete_and_many_inserts_stay_compactable() {
    let table = table_with(false, &REMOVE_ON_SEQ).await;
    write(&table, &[(Insert, 10, Some(1))], false).await;
    let mut rows = vec![(Delete, 0, Some(2))];
    rows.extend((3..=257).map(|seq| (Insert, 1, Some(seq))));
    write(&table, &rows, false).await;
    assert_eq!(amounts(&table).await, vec![Some(255)]);
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let files: usize = plan
        .splits()
        .iter()
        .map(|split| split.data_files().len())
        .sum();
    assert_eq!(files, 3);
    try_compact(&table).await.unwrap();
    assert_eq!(amounts(&table).await, vec![Some(255)]);
}

/// When the last removing DELETE of a key resets the row, the rows before it
/// do not matter, and when it does not, the DELETEs before it are older than
/// the row too and only retract. So the rows before it merge into one row, and
/// a flush of many removals of one key writes three rows.
#[tokio::test]
async fn many_removing_deletes_of_one_key_in_one_flush() {
    let rows: Vec<Row> = (0..64)
        .flat_map(|i| [(Delete, 2, Some(2 + 2 * i)), (Insert, 1, Some(3 + 2 * i))])
        .collect();
    // The stored row is older than every DELETE, or newer than all of them.
    for stored in [1, 1000] {
        let mut reads = Vec::new();
        for together in [true, false] {
            let table = table_with(false, &REMOVE_ON_SEQ).await;
            write(&table, &[(Insert, 10, Some(stored))], false).await;
            if together {
                write(&table, &rows, false).await;
                let plan = table.new_read_builder().new_scan().plan().await.unwrap();
                let files: usize = plan
                    .splits()
                    .iter()
                    .map(|split| split.data_files().len())
                    .sum();
                assert_eq!(files, 4);
                let read = amounts(&table).await;
                try_compact(&table).await.unwrap();
                assert_eq!(amounts(&table).await, read);
            } else {
                for row in &rows {
                    write(&table, &[*row], false).await;
                }
            }
            reads.push(amounts(&table).await);
        }
        assert_eq!(reads[0], reads[1], "{stored}");
        // The last DELETE resets the row to its payload, or every DELETE
        // retracts its amount and every insert adds one.
        let expected = if stored == 1 { 2 + 1 } else { 10 - 64 };
        assert_eq!(reads[0], vec![Some(expected)], "{stored}");
    }
}

/// An add older than a removed row does not revive it, so a flush whose
/// highest sequence is a retraction does not merge into a reviving INSERT.
#[tokio::test]
async fn older_add_and_newer_retraction_do_not_revive_a_removed_row() {
    let rows = [(Insert, 4, Some(3)), (UpdateBefore, 1, Some(6))];
    let mut reads = Vec::new();
    for together in [true, false] {
        let table = table_with(false, &REMOVE_ON_SEQ).await;
        write(&table, &[(Insert, 10, Some(1))], false).await;
        write(&table, &[(Delete, 0, Some(5))], false).await;
        if together {
            write(&table, &rows, false).await;
        } else {
            for row in rows {
                write(&table, &[row], false).await;
            }
        }
        assert_eq!(
            amounts(&table).await,
            Vec::<Option<i64>>::new(),
            "{together}"
        );
        // A newer add revives it with the retained sum.
        write(&table, &[(Insert, 2, Some(7))], false).await;
        let read = amounts(&table).await;
        let _ = try_compact(&table).await;
        assert_eq!(amounts(&table).await, read, "{together}");
        reads.push(read);
    }
    assert_eq!(reads[0], reads[1]);
}

/// Removing DELETE and INSERT pairs of key 1 from sequence `first` on.
fn pairs(first: i32, count: i32) -> Vec<Row> {
    (0..count)
        .flat_map(|pair| {
            let s = first + 2 * pair;
            [(Delete, 0, Some(s)), (Insert, 1, Some(s + 1))]
        })
        .collect()
}

/// Write each batch with one writer and return its prepared messages.
async fn prepare_batches(
    table: &Table,
    batches: Vec<Vec<Row>>,
) -> paimon::Result<Vec<CommitMessage>> {
    let mut writer = table.new_write_builder().new_write()?;
    for rows in &batches {
        writer.write_arrow_batch(&batch(rows, false)).await?;
    }
    writer.prepare_commit().await
}

async fn write_batches(table: Table, batches: Vec<Vec<Row>>) -> paimon::Result<()> {
    let messages = prepare_batches(&table, batches).await?;
    table
        .new_write_builder()
        .new_commit()
        .commit(messages)
        .await
}

async fn file_count(table: Table) -> usize {
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    plan.splits()
        .iter()
        .map(|split| split.data_files().len())
        .sum::<usize>()
}

/// Options that flush after every batch.
fn flush_every_batch() -> Vec<(&'static str, &'static str)> {
    let mut options = REMOVE_ON_SEQ.to_vec();
    options.push(("write.parquet-buffer-size", "1 B"));
    options
}

/// The flushes of one writer may each write further files. The commit counts
/// them with the other files of their bucket, so keys in different flushes
/// do not limit each other.
#[tokio::test]
async fn many_flushes_of_one_writer_stay_compactable() {
    let options = flush_every_batch();
    // Each of 16 flushes writes one key as a DELETE and an INSERT, two files.
    let table = table_with(false, &options).await;
    let mut writer = table.new_write_builder().new_write().unwrap();
    for id in 1..=16 {
        let rows = [(Delete, 0, Some(1)), (Insert, 1, Some(2))];
        let batch = keyed_batch(id, &rows, false);
        writer.write_arrow_batch(&batch).await.unwrap();
    }
    let messages = writer.prepare_commit().await.unwrap();
    let commit = table.new_write_builder().new_commit();
    commit.commit(messages).await.unwrap();
    assert_eq!(file_count(table.clone()).await, 32);
    assert_eq!(amounts(&table).await, vec![Some(1); 16]);
    try_compact(&table).await.unwrap();
    assert_eq!(amounts(&table).await, vec![Some(1); 16]);

    // The same for one key: 1 + 2 * 16 overlapping files.
    let table = table_with(false, &options).await;
    write(&table, &[(Insert, 10, Some(1))], false).await;
    let batches = (0..16).map(|index| pairs(2 + 2 * index, 1)).collect();
    write_batches(table.clone(), batches).await.unwrap();
    assert_eq!(file_count(table.clone()).await, 33);
    assert_eq!(amounts(&table).await, vec![Some(1)]);
    try_compact(&table).await.unwrap();
    assert_eq!(amounts(&table).await, vec![Some(1)]);
}

/// One flush writes at most 15 further files for one key.
#[tokio::test]
async fn one_flush_writes_at_most_15_further_files_per_key() {
    // Retractions of product that no row can replay are written one by one.
    let retractions = |count: i32| -> Vec<Mixed> {
        (0..count)
            .map(|index| (UpdateBefore, 1, 1, 2 + index))
            .collect()
    };
    let table = mixed_table("product", false).await;
    commit_mixed(&table, &[vec![(Insert, 90, 1, 1)]]).await;
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer
        .write_arrow_batch(&mixed_batch(&retractions(17)))
        .await
        .unwrap();
    let error = writer.prepare_commit().await.unwrap_err();
    assert!(error.to_string().contains("15 further files"), "{error}");
    assert_eq!(amounts(&table).await, vec![Some(90)]);

    commit_mixed(&table, &[retractions(16)]).await;
    assert_eq!(amounts(&table).await, vec![Some(74)]);
    try_compact(&table).await.unwrap();
    assert_eq!(amounts(&table).await, vec![Some(74)]);
}

fn plain(first: i32, count: i32) -> Vec<Vec<Row>> {
    (first..first + count)
        .map(|s| vec![(Insert, 1, Some(s))])
        .collect()
}

/// `count` plain flushes from sequence `first` on, then 15 flushes of one
/// pair each, which write two files each.
fn plain_then_pairs(first: i32, count: i32) -> Vec<Vec<Row>> {
    let mut batches = plain(first, count);
    batches.extend((0..15).map(|index| pairs(first + count + 2 * index, 1)));
    batches
}

async fn disk_files(table: &Table) -> usize {
    table
        .file_io()
        .list_status_recursive(table.location())
        .await
        .unwrap()
        .len()
}

/// A publication that adds files to a partial-update bucket fails before
/// it changes the snapshot when the bucket would then hold more sorted runs
/// than compaction merges.
#[tokio::test]
async fn further_files_past_256_runs_fail_before_publication() {
    let options = flush_every_batch();
    // 1 + 226 + 2 * 15 = 257 runs fail, and abort leaves no file behind.
    let table = table_with(false, &options).await;
    write(&table, &[(Insert, 10, Some(1))], false).await;
    let stored = disk_files(&table).await;
    let messages = prepare_batches(&table, plain_then_pairs(2, 226))
        .await
        .unwrap();
    let commit = table.new_write_builder().new_commit();
    let error = commit.commit(messages.clone()).await.unwrap_err();
    assert!(
        error.to_string().contains("257 overlapping sorted runs"),
        "{error}"
    );
    assert_eq!(amounts(&table).await, vec![Some(10)]);
    commit.abort(&messages).await.unwrap();
    assert_eq!(disk_files(&table).await, stored);
    try_compact(&table).await.unwrap();
    assert_eq!(amounts(&table).await, vec![Some(10)]);
}

#[tokio::test]
async fn further_files_up_to_256_runs_compact() {
    let options = flush_every_batch();
    // 255 and 256 runs fit and compact.
    for count in [224, 225] {
        let table = table_with(false, &options).await;
        write(&table, &[(Insert, 10, Some(1))], false).await;
        write_batches(table.clone(), plain_then_pairs(2, count))
            .await
            .unwrap();
        assert_eq!(file_count(table.clone()).await, 1 + count as usize + 30);
        assert_eq!(amounts(&table).await, vec![Some(1)]);
        try_compact(&table).await.unwrap();
        assert_eq!(amounts(&table).await, vec![Some(1)]);
    }
}

#[tokio::test]
async fn a_compacted_file_is_one_run() {
    let options = flush_every_batch();
    // A compacted file is one run.
    let table = table_with(false, &options).await;
    write_batches(table.clone(), plain(1, 200)).await.unwrap();
    try_compact(&table).await.unwrap();
    write_batches(table.clone(), plain_then_pairs(201, 225))
        .await
        .unwrap();
    assert_eq!(amounts(&table).await, vec![Some(1)]);
    try_compact(&table).await.unwrap();
    assert_eq!(amounts(&table).await, vec![Some(1)]);
}

#[tokio::test]
async fn the_commit_counts_the_latest_snapshot() {
    let options = flush_every_batch();
    // The commit counts the files it would publish to, not those its writer
    // saw: 1 + 26 + 200 + 2 * 15 = 257 after another commit.
    for retry in [false, true] {
        let table = table_with(false, &options).await;
        write(&table, &[(Insert, 10, Some(1))], false).await;
        let messages = prepare_batches(&table, plain_then_pairs(100, 200))
            .await
            .unwrap();
        let prepared = disk_files(&table).await;
        write_batches(table.clone(), plain(2, 26)).await.unwrap();
        let other = disk_files(&table).await - prepared;
        let commit = table.new_write_builder().new_commit();
        let error = commit.commit(messages.clone()).await.unwrap_err();
        assert!(
            error.to_string().contains("257 overlapping sorted runs"),
            "{error}"
        );
        assert_eq!(amounts(&table).await, vec![Some(36)]);
        if retry {
            // After compaction the same messages fit.
            try_compact(&table).await.unwrap();
            commit.commit(messages).await.unwrap();
            assert_eq!(amounts(&table).await, vec![Some(1)]);
            try_compact(&table).await.unwrap();
            assert_eq!(amounts(&table).await, vec![Some(1)]);
        } else {
            commit.abort(&messages).await.unwrap();
            let written = prepared - disk_files(&table).await + other;
            assert_eq!(written, 230);
        }
    }
}

#[tokio::test]
async fn an_ordinary_commit_after_further_files_is_counted() {
    let options = flush_every_batch();
    // An ordinary commit after one with further files is counted too.
    let table = table_with(false, &options).await;
    write_batches(table.clone(), plain(1, 254)).await.unwrap();
    write_batches(table.clone(), vec![pairs(255, 1)])
        .await
        .unwrap();
    assert_eq!(file_count(table.clone()).await, 256);
    let error = write_batches(table.clone(), plain(257, 1))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("257 overlapping sorted runs"),
        "{error}"
    );
    try_compact(&table).await.unwrap();
    assert_eq!(amounts(&table).await, vec![Some(1)]);
}

#[tokio::test]
async fn messages_through_java_format_are_counted() {
    let options = flush_every_batch();
    // So are messages that went through Java's format.
    let table = table_with(false, &options).await;
    write_batches(table.clone(), plain(1, 254)).await.unwrap();
    let messages = prepare_batches(&table, vec![pairs(300, 1)]).await.unwrap();
    write_batches(table.clone(), plain(255, 1)).await.unwrap();
    let restored = messages
        .iter()
        .map(|message| CommitMessage::deserialize(14, &message.serialize().unwrap()).unwrap())
        .collect::<Vec<_>>();
    let commit = table.new_write_builder().new_commit();
    let error = commit.commit(restored).await.unwrap_err();
    assert!(
        error.to_string().contains("257 overlapping sorted runs"),
        "{error}"
    );
    assert_eq!(file_count(table.clone()).await, 255);
    commit.abort(&messages).await.unwrap();
}

#[tokio::test]
async fn plain_flushes_stop_at_256_runs() {
    let options = flush_every_batch();
    // Plain flushes alone stop at 256 runs too.
    let table = table_with(false, &options).await;
    write(&table, &[(Insert, 10, Some(1))], false).await;
    write_batches(table.clone(), plain(2, 255)).await.unwrap();
    assert!(write_batches(table.clone(), plain(257, 1)).await.is_err());
    assert_eq!(file_count(table.clone()).await, 256);
    try_compact(&table).await.unwrap();
    assert_eq!(amounts(&table).await, vec![Some(265)]);
}

#[tokio::test]
async fn an_overwrite_counts_only_the_files_it_keeps() {
    let options = flush_every_batch();
    // An overwrite counts only the files it keeps.
    let table = table_with(false, &options).await;
    write_batches(table.clone(), plain(1, 255)).await.unwrap();
    let builder = table.new_write_builder().with_overwrite();
    let mut writer = builder.new_write().unwrap();
    writer
        .write_arrow_batch(&batch(&pairs(300, 1), false))
        .await
        .unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    builder
        .new_commit()
        .overwrite(messages, None)
        .await
        .unwrap();
    assert_eq!(file_count(table.clone()).await, 2);
    assert_eq!(amounts(&table).await, vec![Some(1)]);
    try_compact(&table).await.unwrap();
    assert_eq!(amounts(&table).await, vec![Some(1)]);
}

/// Retractions of a sum next to an aggregate that one row cannot replay,
/// such as product or last_non_null_value, keep their sign
/// (apache/paimon-rust#1549).
type Mixed = (RowKind, i64, i64, i32);

fn mixed_batch(rows: &[Mixed]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", ArrowType::Int32, false),
        Field::new("amount", ArrowType::Int64, true),
        Field::new("other", ArrowType::Int64, true),
        Field::new("seq", ArrowType::Int32, true),
        Field::new(VALUE_KIND_FIELD_NAME, ArrowType::Int8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1; rows.len()])) as ArrayRef,
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|row| row.3).collect::<Vec<_>>(),
            )),
            Arc::new(Int8Array::from(
                rows.iter().map(|row| row.0.to_value()).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// A table whose sequence group holds a sum and `other`.
async fn mixed_table(other: &str, remove: bool) -> Table {
    let mut schema = Schema::builder()
        .primary_key(["id"])
        .option("bucket", "1")
        .option("write-only", "true")
        .option("merge-engine", "partial-update")
        .option("fields.seq.sequence-group", "amount,other")
        .option("fields.amount.aggregate-function", "sum")
        .option("fields.other.aggregate-function", other)
        .column("id", DataType::Int(IntType::with_nullable(false)))
        .column("amount", DataType::BigInt(BigIntType::new()))
        .column("other", DataType::BigInt(BigIntType::new()))
        .column("seq", DataType::Int(IntType::new()));
    if remove {
        schema = schema.option("partial-update.remove-record-on-sequence-group", "seq");
    }
    let schema = schema.build().unwrap();
    let path = format!("memory:/pu-mixed-{}", uuid::Uuid::new_v4());
    let (file_io, table) = memory_table(&path, TableSchema::new(0, &schema));
    setup_dirs(&file_io, &path).await;
    persist_table_schema(&file_io, &path, table.schema()).await;
    table
}

async fn commit_mixed(table: &Table, commits: &[Vec<Mixed>]) {
    for rows in commits {
        let builder = table.new_write_builder();
        let mut writer = builder.new_write().unwrap();
        writer.write_arrow_batch(&mixed_batch(rows)).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        builder.new_commit().commit(messages).await.unwrap();
    }
}

async fn amounts_and_others(table: &Table) -> Vec<(Option<i64>, Option<i64>)> {
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let batches: Vec<RecordBatch> = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let column = |batch: &RecordBatch, name: &str| {
        let values = batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone();
        (0..values.len())
            .map(|row| (!values.is_null(row)).then(|| values.value(row)))
            .collect::<Vec<_>>()
    };
    batches
        .iter()
        .flat_map(|batch| {
            column(batch, "amount")
                .into_iter()
                .zip(column(batch, "other"))
        })
        .collect()
}

#[tokio::test]
async fn retractions_next_to_other_aggregates() {
    for other in ["product", "last_non_null_value"] {
        for remove in [false, true] {
            for together in [false, true] {
                let table = mixed_table(other, remove).await;
                let commits: Vec<Vec<Mixed>> = if together {
                    vec![
                        vec![(Insert, 90, 1, 1)],
                        vec![(UpdateBefore, 20, 1, 2), (UpdateBefore, 10, 1, 3)],
                        vec![(UpdateAfter, 5, 1, 4)],
                    ]
                } else {
                    vec![
                        vec![(Insert, 90, 1, 1)],
                        vec![(UpdateBefore, 20, 1, 2)],
                        vec![(UpdateBefore, 10, 1, 3)],
                        vec![(UpdateAfter, 5, 1, 4)],
                    ]
                };
                commit_mixed(&table, &commits).await;
                let case = format!("{other} remove={remove} together={together}");
                assert_eq!(amounts(&table).await, vec![Some(65)], "{case}");
                try_compact(&table).await.unwrap();
                assert_eq!(amounts(&table).await, vec![Some(65)], "{case}");
            }
        }
    }
}

/// A DELETE splits the flush, and the part after it starts with an
/// UPDATE_BEFORE, which must retract the product of the rows before it.
#[tokio::test]
async fn a_split_part_keeps_its_leading_retraction() {
    let rows: Vec<Mixed> = vec![
        (Insert, -1, 1, 1),
        (Delete, 23, 2, 3),
        (UpdateBefore, 12, 2, 5),
        (Insert, -10, 3, 7),
        (UpdateAfter, 28, 2, 9),
        (Insert, 7, 1, 11),
    ];
    for other in ["product", "last_non_null_value"] {
        for remove in [false, true] {
            let case = format!("{other} remove={remove}");
            let expected = mixed_table(other, remove).await;
            let per_row: Vec<Vec<Mixed>> = rows.iter().map(|row| vec![*row]).collect();
            commit_mixed(&expected, &per_row).await;
            let expected = amounts_and_others(&expected).await;
            let table = mixed_table(other, remove).await;
            commit_mixed(&table, std::slice::from_ref(&rows)).await;
            assert_eq!(amounts_and_others(&table).await, expected, "{case}");
            try_compact(&table).await.unwrap();
            assert_eq!(amounts_and_others(&table).await, expected, "{case}");
        }
    }
}

const CHECKED_SUM: [(&str, &str); 3] = [
    ("bucket", "1"),
    ("write-only", "true"),
    ("fields.amount.sum.fail-on-overflow", "true"),
];

/// A checked sum that overflows within a flush fails the write, so it cannot
/// make the table unreadable.
#[tokio::test]
async fn checked_sum_overflow_of_inserts_fails_the_write() {
    let inserts = [(Insert, i64::MAX, Some(2)), (Insert, 1, Some(3))];
    let cases: [Vec<Row>; 3] = [
        inserts.to_vec(),
        [&inserts[..], &[(UpdateBefore, 1, Some(4))]].concat(),
        [&[(UpdateBefore, 0, Some(1))], &inserts[..]].concat(),
    ];
    for rows in cases {
        let table = table_with(false, &CHECKED_SUM).await;
        let error = write_batches(table.clone(), vec![rows.clone()])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("overflowed"), "{error}");
        assert_eq!(amounts(&table).await, vec![], "{rows:?}");
    }
}

/// A DECIMAL sum restarts after a partial sum that leaves the precision, in
/// one flush as in one commit per row.
#[tokio::test]
async fn decimal_sum_restarts_in_every_layout() {
    for last in [(Insert, -70, 3), (UpdateBefore, 70, 3)] {
        let rows = [(Insert, 80, 1), (Insert, 80, 2), last];
        for together in [true, false] {
            let table = decimal_table_with(2, &[("write-only", "true")]).await;
            if together {
                write_decimal(&table, 2, &rows).await;
            } else {
                for row in rows {
                    write_decimal(&table, 2, &[row]).await;
                }
            }
            let case = format!("{last:?}, together={together}");
            assert_eq!(decimal_amounts(&table).await, vec![Some(-70)], "{case}");
            compact(&table).await;
            assert_eq!(decimal_amounts(&table).await, vec![Some(-70)], "{case}");
        }
    }
}

/// A retraction of zero before the adds does not hide that the sum overflows
/// between them.
#[tokio::test]
async fn zero_retraction_before_an_overflow() {
    let rows = [
        (UpdateBefore, 0, 2),
        (UpdateAfter, 80, 3),
        (Insert, 80, 4),
        (Insert, -70, 5),
    ];
    for together in [true, false] {
        let table = decimal_table_with(2, &[("write-only", "true")]).await;
        write_decimal(&table, 2, &[(Insert, 0, 1)]).await;
        if together {
            write_decimal(&table, 2, &rows).await;
        } else {
            for row in rows {
                write_decimal(&table, 2, &[row]).await;
            }
        }
        assert_eq!(decimal_amounts(&table).await, vec![Some(-70)], "{together}");
        compact(&table).await;
        assert_eq!(decimal_amounts(&table).await, vec![Some(-70)], "{together}");
    }

    // A checked sum fails the write, also when only the value before the
    // retraction makes it overflow.
    for (stored, max) in [(0, i64::MAX), (5, i64::MAX)] {
        let table = table_with(false, &CHECKED_SUM).await;
        write(&table, &[(Insert, stored, Some(1))], false).await;
        let rows = vec![
            (UpdateBefore, stored, Some(2)),
            (UpdateAfter, max, Some(3)),
            (Insert, 1, Some(4)),
            (Insert, -1, Some(5)),
        ];
        let error = write_batches(table.clone(), vec![rows]).await.unwrap_err();
        assert!(error.to_string().contains("overflowed"), "{error}");
        assert_eq!(amounts(&table).await, vec![Some(stored)]);
    }
}

/// DECIMAL sums and products with and without `fail-on-overflow`. `Some` is the
/// amount in every layout, and `None` an overflow. It fails a flush that sums the
/// rows, and otherwise the reads.
#[tokio::test]
async fn decimal_overflow_options_in_every_layout() {
    type Case = (
        &'static str,
        i128,
        &'static [(RowKind, i128, i32)],
        Option<Option<i128>>,
        Option<Option<i128>>,
    );
    let cases: [Case; 6] = [
        // The history fits, although the flush alone passes 140.
        (
            "sum",
            -80,
            &[
                (UpdateBefore, -80, 2),
                (UpdateAfter, 60, 3),
                (UpdateBefore, 60, 4),
                (UpdateAfter, -70, 5),
            ],
            Some(Some(-70)),
            Some(Some(-70)),
        ),
        (
            "sum",
            90,
            &[(UpdateBefore, 60, 2), (UpdateBefore, 60, 3)],
            Some(Some(-30)),
            Some(Some(-30)),
        ),
        // The history overflows.
        (
            "sum",
            0,
            &[
                (UpdateBefore, 0, 2),
                (UpdateAfter, 80, 3),
                (Insert, 80, 4),
                (Insert, -70, 5),
            ],
            Some(Some(-70)),
            None,
        ),
        (
            "sum",
            0,
            &[(Insert, 80, 2), (Insert, 80, 3), (Insert, -70, 4)],
            Some(Some(-70)),
            None,
        ),
        (
            "product",
            6,
            &[(UpdateBefore, 3, 2), (UpdateAfter, 5, 3), (Insert, 7, 4)],
            Some(Some(70)),
            Some(Some(70)),
        ),
        (
            "product",
            60,
            &[(UpdateBefore, 3, 2), (UpdateAfter, 7, 3)],
            Some(None),
            None,
        ),
    ];
    for (function, stored, rows, unchecked, checked) in cases {
        for (fail, expected) in [("false", unchecked), ("true", checked)] {
            for together in [true, false] {
                let case = format!("{function} {rows:?}, fail={fail}, together={together}");
                let option = format!("fields.amount.{function}.fail-on-overflow");
                let table = decimal_table_with(
                    2,
                    &[
                        ("write-only", "true"),
                        ("fields.amount.aggregate-function", function),
                        (&option, fail),
                    ],
                )
                .await;
                write_decimal(&table, 2, &[(Insert, stored, 1)]).await;
                let written = if together {
                    try_write_decimal(&table, 2, rows).await
                } else {
                    for row in rows {
                        write_decimal(&table, 2, &[*row]).await;
                    }
                    Ok(())
                };
                let Some(expected) = expected else {
                    let error = if together && function == "sum" {
                        assert_eq!(decimal_amounts(&table).await, vec![Some(stored)], "{case}");
                        written.unwrap_err()
                    } else {
                        written.unwrap();
                        try_decimal_amounts(&table).await.unwrap_err()
                    };
                    assert!(error.to_string().contains("overflowed"), "{case}: {error}");
                    continue;
                };
                written.unwrap_or_else(|error| panic!("{case}: {error}"));
                assert_eq!(decimal_amounts(&table).await, vec![expected], "{case}");
                compact(&table).await;
                assert_eq!(decimal_amounts(&table).await, vec![expected], "{case}");
            }
        }
    }
}

/// The two retractions are merged separately from the adds here. Without the
/// product before them, they would divide 1 by 3.
#[tokio::test]
async fn product_retractions_after_the_last_add() {
    let rows = [
        (Insert, 7, 2),
        (Insert, 3, 3),
        (UpdateBefore, 7, 4),
        (UpdateBefore, 3, 5),
    ];
    for fail in ["false", "true"] {
        let table = decimal_table_with(
            2,
            &[
                ("write-only", "true"),
                ("partial-update.remove-record-on-sequence-group", "seq"),
                ("fields.amount.aggregate-function", "product"),
                ("fields.amount.product.fail-on-overflow", fail),
            ],
        )
        .await;
        write_decimal(&table, 2, &[(Insert, 2, 1)]).await;
        write_decimal(&table, 2, &rows).await;
        assert_eq!(decimal_amounts(&table).await, vec![Some(2)], "fail={fail}");
        compact(&table).await;
        assert_eq!(decimal_amounts(&table).await, vec![Some(2)], "fail={fail}");
    }
}

/// A removing DELETE leaves its own value in the sum, so the rows after it can
/// overflow although their sum alone fits.
#[tokio::test]
async fn overflow_after_a_removing_delete() {
    let rows = [
        (UpdateBefore, -3, 2),
        (Delete, 99, 3),
        (UpdateAfter, 99, 4),
        (UpdateBefore, 99, 5),
        (UpdateAfter, 1, 6),
    ];
    for together in [true, false] {
        let table = decimal_table_with(2, &REMOVE_ON_SEQ).await;
        write_decimal(&table, 2, &[(Insert, -3, 1)]).await;
        if together {
            write_decimal(&table, 2, &rows).await;
        } else {
            for row in rows {
                write_decimal(&table, 2, &[row]).await;
            }
        }
        assert_eq!(decimal_amounts(&table).await, vec![Some(-98)], "{together}");
        compact(&table).await;
        assert_eq!(decimal_amounts(&table).await, vec![Some(-98)], "{together}");
    }
}

/// A flush keeps up to 16 rows of a key whose merged sum would not fit, and
/// fails with more, instead of storing another amount.
#[tokio::test]
async fn overflowing_flush_with_history_is_exact_or_fails() {
    for retractions in [14, 15] {
        let mut rows = vec![(Insert, 80, 1), (Insert, 80, 2)];
        rows.extend((0..retractions).map(|i| (UpdateBefore, 1, 3 + i)));
        let table = decimal_table_with(2, &[("write-only", "true")]).await;
        write_decimal(&table, 2, &[(Insert, -80, 0)]).await;
        let written = try_write_decimal(&table, 2, &rows).await;
        if retractions == 15 {
            let error = written.unwrap_err();
            assert!(error.to_string().contains("further files"), "{error}");
            assert_eq!(decimal_amounts(&table).await, vec![Some(-80)]);
            // Smaller commits work, as the message says.
            for rows in rows.chunks(10) {
                write_decimal(&table, 2, rows).await;
            }
        }
        let expected = vec![Some(80 - i128::from(retractions))];
        assert_eq!(decimal_amounts(&table).await, expected);
        compact(&table).await;
        assert_eq!(decimal_amounts(&table).await, expected);
    }
}

/// Records the data manifests that are opened.
#[derive(Debug)]
struct ManifestCounter {
    operator: opendal::Operator,
    opened: std::sync::Mutex<std::collections::HashSet<String>>,
}

#[async_trait::async_trait]
impl paimon::io::FileIOProvider for ManifestCounter {
    async fn create(&self, path: &str) -> paimon::Result<(opendal::Operator, String)> {
        let name = path.rsplit('/').next().unwrap();
        if name.starts_with("manifest-") && !name.starts_with("manifest-list-") {
            self.opened.lock().unwrap().insert(name.to_string());
        }
        let relative = path.strip_prefix("memory:/").unwrap();
        Ok((self.operator.clone(), relative.to_string()))
    }
}

/// An append opens the earlier data manifests only when the manifest list
/// does not rule out that its bucket holds too many files.
#[tokio::test]
async fn an_ordinary_append_opens_no_earlier_data_manifest() {
    let counter = Arc::new(ManifestCounter {
        operator: opendal::Operator::from_config(opendal::services::MemoryConfig::default())
            .unwrap(),
        opened: Default::default(),
    });
    let file_io = paimon::io::FileIOBuilder::new("application-storage")
        .with_provider(counter.clone())
        .build()
        .unwrap();
    let schema = Schema::builder()
        .primary_key(["id", "amount"])
        .partition_keys(["id"])
        .option("bucket", "1")
        .option("write-only", "true")
        .option("merge-engine", "partial-update")
        .column("id", DataType::Int(IntType::with_nullable(false)))
        .column("amount", DataType::BigInt(BigIntType::with_nullable(false)))
        .column("seq", DataType::Int(IntType::new()))
        .build()
        .unwrap();
    let path = "memory:/pu-append-manifests";
    let table = Table::new(
        file_io.clone(),
        paimon::catalog::Identifier::new("default", "append_manifests"),
        path.to_string(),
        TableSchema::new(0, &schema),
        None,
    );
    setup_dirs(&file_io, path).await;
    persist_table_schema(&file_io, path, table.schema()).await;
    // Commits one row for each partition and returns the earlier data
    // manifests that the commit opened.
    let append = |ids: std::ops::Range<i32>, seq: i32| {
        let (table, counter) = (table.clone(), counter.clone());
        async move {
            let builder = table.new_write_builder();
            let mut writer = builder.new_write().unwrap();
            for id in ids {
                let batch = keyed_batch(id, &[(Insert, i64::from(seq), Some(seq))], true);
                writer.write_arrow_batch(&batch).await.unwrap();
            }
            let messages = writer.prepare_commit().await.unwrap();
            let earlier = manifests(&table).await;
            counter.opened.lock().unwrap().clear();
            builder.new_commit().commit(messages).await.unwrap();
            let opened = counter.opened.lock().unwrap().clone();
            opened.intersection(&earlier).count()
        }
    };
    for id in 0..13 {
        assert_eq!(append(id..id + 1, 1).await, 0, "partition {id}");
    }
    for seq in 2..6 {
        assert_eq!(append(0..1, seq).await, 0, "sequence {seq}");
    }
    // 300 more files, all in partitions 1000 to 1299.
    append(1000..1300, 1).await;
    assert_eq!(append(2000..2001, 1).await, 0);
    assert_eq!(append(1000..1001, 2).await, 1);
}

/// The names of the data manifests that the latest snapshot lists.
async fn manifests(table: &Table) -> std::collections::HashSet<String> {
    let directory = format!("{}/manifest", table.location());
    table
        .file_io()
        .list_status(&directory)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|status| status.path.rsplit('/').next().map(str::to_string))
        .collect()
}

/// Retractions that clear a value merge into one, however many there are.
#[tokio::test]
async fn many_clearing_retractions_in_one_flush() {
    for function in ["last_value", "last_non_null_value"] {
        for remove in [false, true] {
            for reinserts in [false, true] {
                let mut options = CHECKED_SUM[..2].to_vec();
                options.push(("fields.amount.aggregate-function", function));
                if remove {
                    options.push(("partial-update.remove-record-on-sequence-group", "seq"));
                }
                let mut rows: Vec<Row> = Vec::new();
                for seq in 2..=18 {
                    if remove && reinserts {
                        rows.push((Insert, 7, Some(seq)));
                    }
                    rows.push((Delete, i64::from(seq), Some(seq)));
                }
                // An earlier row that is older, and one that is newer.
                for stored in [1, 100] {
                    let case = format!("{function}, {remove}, {reinserts}, stored={stored}");
                    let mut reads = Vec::new();
                    for together in [true, false] {
                        let table = table_with(false, &options).await;
                        write(&table, &[(Insert, 90, Some(stored))], false).await;
                        if together {
                            write(&table, &rows, false).await;
                            assert!(file_count(table.clone()).await <= 3, "{case}");
                        } else {
                            for row in &rows {
                                write(&table, &[*row], false).await;
                            }
                        }
                        let before = amounts(&table).await;
                        write(&table, &[(Insert, 45, Some(101))], false).await;
                        assert_eq!(amounts(&table).await, vec![Some(45)], "{case}");
                        try_compact(&table).await.unwrap();
                        assert_eq!(amounts(&table).await, vec![Some(45)], "{case}");
                        reads.push(before);
                    }
                    assert_eq!(reads[0], reads[1], "{case}");
                }
            }
        }
    }
}
