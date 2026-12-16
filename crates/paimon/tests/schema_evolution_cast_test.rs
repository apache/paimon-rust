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

use arrow_array::{
    Array, ArrayRef, Int32Array, Int64Array, Int8Array, RecordBatch, Time32MillisecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampSecondArray,
};
use futures::TryStreamExt;
use paimon::spec::{
    BigIntType, DataType, Datum, IntType, LocalZonedTimestampType, Predicate, PredicateBuilder,
    Schema, SchemaChange, TableSchema, TimeType, TimestampType, TinyIntType,
};
use paimon::table::Table;

use common::incremental_helpers::{memory_table, persist_table_schema, setup_dirs, write_batch};

async fn ids(table: &Table, predicate: Predicate) -> Vec<i32> {
    let mut builder = table.new_read_builder();
    builder
        .with_filter(predicate)
        .with_projection(&["id"])
        .unwrap();
    let plan = builder.new_scan().plan().await.unwrap();
    let batches = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut ids = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn zero_precision_read_batches_can_be_written_back_and_auto_compacted() {
    for format in ["avro", "row", "parquet", "mosaic"] {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("t", DataType::Timestamp(TimestampType::new(0).unwrap()))
            .column(
                "ltz",
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(0).unwrap()),
            )
            .option("file.format", format)
            .option("bucket", "-1")
            .option("write-only", "false")
            .option("compaction.min.file-num", "2")
            .build()
            .unwrap();
        let (io, table) = memory_table(
            &format!("memory:/seconds_{format}"),
            TableSchema::new(0, &schema),
        );
        setup_dirs(&io, table.location()).await;
        persist_table_schema(&io, table.location(), table.schema()).await;
        let seconds = TimestampSecondArray::from(vec![Some(-2), None]);
        let input = RecordBatch::try_new(
            paimon::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(seconds.clone()),
                Arc::new(seconds.with_timezone("UTC")),
            ],
        )
        .unwrap();
        write_batch(&table, &input).await;
        let first = read_all(&table).await;
        assert_eq!(first.len(), 1);
        // The second append triggers compaction, which bypasses TableWrite.
        write_batch(&table, &first[0]).await;
        let batches = read_all(&table).await;
        for index in [1, 2] {
            let mut values: Vec<_> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap()
                        .iter()
                })
                .collect();
            values.sort_unstable();
            assert_eq!(values, [None, None, Some(-2000), Some(-2000)], "{format}");
        }
        assert!(
            table
                .new_compact_builder()
                .new_planner()
                .unwrap()
                .plan()
                .await
                .unwrap()
                .tasks()
                .is_empty(),
            "{format}"
        );
    }
}

async fn read_all(table: &Table) -> Vec<RecordBatch> {
    let reader = table.new_read_builder();
    let plan = reader.new_scan().plan().await.unwrap();
    reader
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

#[tokio::test]
async fn compacted_time_keeps_milliseconds_when_timestamp_precision_increases() {
    for (format, pk) in [
        ("parquet", false),
        ("mosaic", false),
        ("avro", false),
        ("row", false),
        ("avro", true),
        ("row", true),
    ] {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("v", DataType::Time(TimeType::new(3).unwrap()))
            .option("file.format", format)
            .option("compaction.min.file-num", "2");
        let schema = if pk {
            schema.primary_key(["id"]).option("bucket", "1")
        } else {
            schema.option("bucket", "-1")
        }
        .build()
        .unwrap();
        let (io, old) = memory_table(
            &format!("memory:/time_{format}_{pk}"),
            TableSchema::new(0, &schema),
        );
        setup_dirs(&io, old.location()).await;
        persist_table_schema(&io, old.location(), old.schema()).await;
        let batch = |id, v: ArrayRef| {
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int32Array::from(vec![id])) as ArrayRef),
                ("v", v),
            ])
            .unwrap()
        };
        write_batch(
            &old,
            &batch(1, Arc::new(Time32MillisecondArray::from(vec![45_296_123]))),
        )
        .await;
        let alter = |table: &Table, precision| {
            let schema = table
                .schema()
                .apply_changes(vec![SchemaChange::update_column_type(
                    "v".into(),
                    DataType::Timestamp(TimestampType::new(precision).unwrap()),
                )])
                .unwrap();
            table.copy_with_resolved_schema(schema, "main").unwrap()
        };
        let seconds = alter(&old, 0);
        persist_table_schema(&io, old.location(), seconds.schema()).await;
        write_batch(
            &seconds,
            &batch(2, Arc::new(TimestampSecondArray::from(vec![8]))),
        )
        .await;
        let compact = seconds.new_compact_builder();
        let plan = compact.new_planner().unwrap().plan().await.unwrap();
        assert_eq!(plan.tasks().len(), 1, "{format}");
        let result = compact
            .new_executor()
            .unwrap()
            .execute(&plan.tasks()[0])
            .await
            .unwrap();
        compact
            .new_commit()
            .unwrap()
            .commit_compact(vec![result])
            .await
            .unwrap();
        let widened = alter(&seconds, 3);
        persist_table_schema(&io, old.location(), widened.schema()).await;
        for table in [&seconds, &widened] {
            let mut values: Vec<_> = read_all(table)
                .await
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            values.sort_unstable();
            assert_eq!(values, [8000, 45_296_123], "{format}");
            let pb = PredicateBuilder::new(table.schema().fields());
            let eq = |millis| {
                pb.equal("v", Datum::Timestamp { millis, nanos: 0 })
                    .unwrap()
            };
            assert_eq!(ids(table, eq(45_296_123)).await, [1], "{format}");
            assert!(ids(table, eq(45_296_000)).await.is_empty(), "{format}");
        }
    }
}

#[tokio::test]
async fn converted_predicates_filter_after_schema_evolution_for_every_table_mode() {
    for mode in ["append", "pk", "de"] {
        let mut schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("v", DataType::BigInt(BigIntType::new()))
            .column("t", DataType::Timestamp(TimestampType::new(3).unwrap()))
            .option("read.batch-size", "1");
        if mode == "pk" {
            schema = schema.primary_key(["id"]).option("bucket", "1");
        }
        if mode == "de" {
            schema = schema
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true");
        }
        let (io, old) = memory_table(
            &format!("memory:/evolution_cast_{mode}"),
            TableSchema::new(0, &schema.build().unwrap()),
        );
        setup_dirs(&io, old.location()).await;
        persist_table_schema(&io, old.location(), old.schema()).await;
        write_batch(
            &old,
            &RecordBatch::try_from_iter([
                ("id", Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef),
                (
                    "v",
                    Arc::new(Int64Array::from(vec![Some(128), Some(-129), None])) as ArrayRef,
                ),
                (
                    "t",
                    Arc::new(TimestampMillisecondArray::from(vec![
                        Some(123),
                        Some(-1),
                        None,
                    ])) as ArrayRef,
                ),
            ])
            .unwrap(),
        )
        .await;
        // A single-value file's bounds must not prune values after truncation
        // or wrapping. A wide old-file range can hide this stats regression.
        write_batch(
            &old,
            &RecordBatch::try_from_iter([
                ("id", Arc::new(Int32Array::from(vec![5])) as ArrayRef),
                ("v", Arc::new(Int64Array::from(vec![128])) as ArrayRef),
                (
                    "t",
                    Arc::new(TimestampMillisecondArray::from(vec![123])) as ArrayRef,
                ),
            ])
            .unwrap(),
        )
        .await;
        let schema = old
            .schema()
            .apply_changes(vec![
                SchemaChange::update_column_type("v".into(), DataType::TinyInt(TinyIntType::new())),
                SchemaChange::update_column_type(
                    "t".into(),
                    DataType::Timestamp(TimestampType::new(1).unwrap()),
                ),
            ])
            .unwrap();
        persist_table_schema(&io, old.location(), &schema).await;
        let current = old.copy_with_resolved_schema(schema, "main").unwrap();
        write_batch(
            &current,
            &RecordBatch::try_from_iter([
                ("id", Arc::new(Int32Array::from(vec![4])) as ArrayRef),
                ("v", Arc::new(Int8Array::from(vec![7])) as ArrayRef),
                (
                    "t",
                    Arc::new(TimestampMillisecondArray::from(vec![500])) as ArrayRef,
                ),
            ])
            .unwrap(),
        )
        .await;
        let pb = PredicateBuilder::new(current.schema().fields());
        let narrowed = pb.equal("v", Datum::TinyInt(-128)).unwrap();
        let truncated = pb
            .equal(
                "t",
                Datum::Timestamp {
                    millis: 100,
                    nanos: 0,
                },
            )
            .unwrap();
        assert_eq!(
            ids(&current, narrowed.clone()).await,
            vec![1, 5],
            "{mode} numeric"
        );
        assert_eq!(
            ids(&current, truncated.clone()).await,
            vec![1, 5],
            "{mode} timestamp"
        );
        assert_eq!(
            ids(&current, Predicate::and(vec![narrowed, truncated])).await,
            vec![1, 5],
            "{mode} compound"
        );
        assert_eq!(
            ids(&current, pb.is_null("v").unwrap()).await,
            vec![3],
            "{mode} NULL"
        );
    }
}

#[tokio::test]
async fn epoch_seconds_evolution_reads_mixed_files_and_filters_for_every_table_mode() {
    for mode in ["append", "pk", "de"] {
        let mut schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("t", DataType::Timestamp(TimestampType::new(6).unwrap()))
            .column(
                "l",
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(6).unwrap()),
            )
            .column("s", DataType::BigInt(BigIntType::new()))
            .option("read.batch-size", "1");
        if mode == "pk" {
            schema = schema.primary_key(["id"]).option("bucket", "1");
        }
        if mode == "de" {
            schema = schema
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true");
        }
        let (io, old) = memory_table(
            &format!("memory:/epoch_seconds_{mode}"),
            TableSchema::new(0, &schema.build().unwrap()),
        );
        setup_dirs(&io, old.location()).await;
        persist_table_schema(&io, old.location(), old.schema()).await;
        let times = TimestampMicrosecondArray::from(vec![
            Some(42_000_001),
            Some(-1),
            None,
            Some(42_000_001),
        ]);
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            ),
            ("t", Arc::new(times.clone()) as ArrayRef),
            ("l", Arc::new(times.with_timezone("UTC")) as ArrayRef),
            (
                "s",
                Arc::new(Int64Array::from(vec![
                    Some(42),
                    Some(-42),
                    None,
                    Some(i64::MAX),
                ])) as ArrayRef,
            ),
        ])
        .unwrap();
        write_batch(&old, &batch.slice(0, 3)).await;
        // A single-value old file must survive stats pruning in the new units.
        write_batch(&old, &batch.slice(3, 1)).await;
        let schema = old
            .schema()
            .apply_changes(vec![
                SchemaChange::update_column_type("t".into(), DataType::BigInt(BigIntType::new())),
                SchemaChange::update_column_type("l".into(), DataType::BigInt(BigIntType::new())),
                SchemaChange::update_column_type(
                    "s".into(),
                    DataType::Timestamp(TimestampType::new(6).unwrap()),
                ),
            ])
            .unwrap();
        persist_table_schema(&io, old.location(), &schema).await;
        let current = old.copy_with_resolved_schema(schema, "main").unwrap();
        write_batch(
            &current,
            &RecordBatch::try_from_iter([
                ("id", Arc::new(Int32Array::from(vec![5])) as ArrayRef),
                ("t", Arc::new(Int64Array::from(vec![42])) as ArrayRef),
                ("l", Arc::new(Int64Array::from(vec![42])) as ArrayRef),
                (
                    "s",
                    Arc::new(TimestampMicrosecondArray::from(vec![42_000_000])) as ArrayRef,
                ),
            ])
            .unwrap(),
        )
        .await;

        let builder = current.new_read_builder();
        let plan = builder.new_scan().plan().await.unwrap();
        let batches = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let raw = batch
                .columns()
                .iter()
                .skip(1)
                .map(|array| arrow_cast::cast(array, &arrow_schema::DataType::Int64).unwrap())
                .collect::<Vec<_>>();
            let values = raw
                .iter()
                .map(|array| array.as_any().downcast_ref::<Int64Array>().unwrap())
                .collect::<Vec<_>>();
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for index in 0..batch.num_rows() {
                let value = |column: usize| {
                    values[column]
                        .is_valid(index)
                        .then(|| values[column].value(index))
                };
                rows.push((ids.value(index), value(0), value(1), value(2)));
            }
        }
        rows.sort_unstable_by_key(|row| row.0);
        assert_eq!(
            rows,
            vec![
                (1, Some(42), Some(42), Some(42_000_000)),
                (2, Some(-1), Some(-1), Some(-42_000_000)),
                (3, None, None, None),
                (4, Some(42), Some(42), Some(-1_000_000)),
                (5, Some(42), Some(42), Some(42_000_000)),
            ],
            "{mode}"
        );
        let pb = PredicateBuilder::new(current.schema().fields());
        for name in ["t", "l"] {
            assert_eq!(
                ids(&current, pb.equal(name, Datum::Long(42)).unwrap()).await,
                vec![1, 4, 5],
                "{mode} {name} predicate-only field"
            );
            assert_eq!(
                ids(&current, pb.less_than(name, Datum::Long(0)).unwrap()).await,
                vec![2],
                "{mode} {name} pre-epoch"
            );
        }
        assert_eq!(
            ids(
                &current,
                pb.equal(
                    "s",
                    Datum::Timestamp {
                        millis: -1000,
                        nanos: 0
                    }
                )
                .unwrap()
            )
            .await,
            vec![4],
            "{mode} wrapped single-value file"
        );
        assert_eq!(
            ids(&current, pb.is_null("s").unwrap()).await,
            vec![3],
            "{mode} NULL"
        );
    }
}
