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

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch};
use bytes::Bytes;
use common::incremental_helpers::{memory_table, persist_table_schema, setup_dirs};
use futures::TryStreamExt;
use paimon::io::FileBlockCache;
use paimon::spec::{DataType, Datum, IntType, PredicateBuilder, Schema, SchemaChange, TableSchema};
use paimon::table::{BranchManager, CommitMessage, Table};

fn batch(extra: bool, values: &[[i32; 4]]) -> RecordBatch {
    let names = if extra {
        &["id", "pt", "value", "extra"][..]
    } else {
        &["id", "pt", "value"][..]
    };
    RecordBatch::try_from_iter(names.iter().enumerate().map(|(index, name)| {
        (
            *name,
            Arc::new(Int32Array::from(
                values.iter().map(|row| row[index]).collect::<Vec<_>>(),
            )) as ArrayRef,
        )
    }))
    .unwrap()
}

async fn write(table: &Table, data: RecordBatch, overwrite: bool) -> Vec<CommitMessage> {
    let builder = table.new_write_builder();
    let builder = if overwrite {
        builder.with_overwrite()
    } else {
        builder
    };
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&data).await.unwrap();
    writer.prepare_commit().await.unwrap()
}

async fn publish(table: &Table, messages: Vec<CommitMessage>) {
    table
        .new_write_builder()
        .try_new_commit()
        .unwrap()
        .commit(messages)
        .await
        .unwrap();
}

async fn rows(table: &Table) -> Vec<Vec<Option<i32>>> {
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let batches: Vec<_> = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        let column = column.as_any().downcast_ref::<Int32Array>().unwrap();
                        column.is_valid(row).then(|| column.value(row))
                    })
                    .collect::<Vec<_>>(),
            );
        }
    }
    rows.sort();
    rows
}

async fn evolved(path: &str, mode: &str) -> (Table, Table, Vec<CommitMessage>) {
    let schema = |extra| {
        let mut builder = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("pt", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .partition_keys(["pt"]);
        if mode == "pk" {
            builder = builder.primary_key(["id", "pt"]).option("bucket", "1");
        } else if mode == "de" {
            builder = builder
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true");
        }
        if extra {
            builder = builder.column("extra", DataType::Int(IntType::new()));
        }
        TableSchema::new(i64::from(extra), &builder.build().unwrap())
    };
    let (io, original) = memory_table(path, schema(false));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, original.schema()).await;
    publish(
        &original,
        write(&original, batch(false, &[[1, 1, 10, 0]]), false).await,
    )
    .await;
    let latest_schema = schema(true);
    persist_table_schema(&io, path, &latest_schema).await;
    let latest = original
        .copy_with_resolved_schema(latest_schema, "main")
        .unwrap();
    let mut values = vec![[2, 1, 20, 200], [4, 2, 40, 400]];
    if mode == "pk" {
        values.push([1, 1, 25, 250]);
    }
    let messages = write(&latest, batch(true, &values), false).await;
    publish(&latest, messages.clone()).await;
    let historical = latest
        .copy_with_time_travel(HashMap::from([("scan.snapshot-id".into(), "1".into())]))
        .await
        .unwrap();
    assert_eq!(historical.schema().id(), 0);
    assert_eq!(
        rows(&historical).await,
        vec![vec![Some(1), Some(1), Some(10)]]
    );
    (latest, historical, messages)
}

#[tokio::test]
async fn historical_writers_and_committers_use_latest_publication_state() {
    for mode in ["append", "de", "pk"] {
        for operation in ["append", "commit", "overwrite", "truncate", "partitions"] {
            let (latest, historical, _) = evolved(
                &format!("memory:/historical_write_{mode}_{operation}"),
                mode,
            )
            .await;
            let before = latest
                .snapshot_manager()
                .get_latest_snapshot_id()
                .await
                .unwrap()
                .unwrap();
            let mut expected = rows(&latest).await;
            if operation == "truncate" {
                historical
                    .new_write_builder()
                    .try_new_commit()
                    .unwrap()
                    .truncate_table()
                    .await
                    .unwrap();
                expected.clear();
            } else if operation == "partitions" {
                historical
                    .new_write_builder()
                    .try_new_commit()
                    .unwrap()
                    .truncate_partitions(vec![HashMap::from([("pt".into(), Some(Datum::Int(1)))])])
                    .await
                    .unwrap();
                expected.retain(|row| row[1] != Some(1));
            } else {
                let current_input = operation == "commit";
                let messages = write(
                    if current_input { &latest } else { &historical },
                    batch(current_input, &[[3, 1, 30, 300]]),
                    operation == "overwrite",
                )
                .await;
                assert!(messages
                    .iter()
                    .flat_map(|message| &message.new_files)
                    .all(|file| file.schema_id == i64::from(current_input)));
                if operation == "overwrite" {
                    historical
                        .new_write_builder()
                        .try_new_commit()
                        .unwrap()
                        .overwrite(
                            messages,
                            Some(HashMap::from([("pt".into(), Some(Datum::Int(1)))])),
                        )
                        .await
                        .unwrap();
                    expected.retain(|row| row[1] != Some(1));
                } else {
                    publish(&historical, messages).await;
                }
                expected.push(vec![
                    Some(3),
                    Some(1),
                    Some(30),
                    current_input.then_some(300),
                ]);
                expected.sort();
            }
            assert_eq!(rows(&latest).await, expected, "{mode} {operation}");
            let snapshot = latest
                .snapshot_manager()
                .get_latest_snapshot()
                .await
                .unwrap()
                .unwrap();
            // One data transaction, optionally followed by automatic COMPACT.
            let data_snapshot = if snapshot.commit_kind() == &paimon::spec::CommitKind::COMPACT {
                latest
                    .snapshot_manager()
                    .get_snapshot(snapshot.id() - 1)
                    .await
                    .unwrap()
            } else {
                snapshot.clone()
            };
            assert_eq!(data_snapshot.id(), before + 1);
            assert_eq!(snapshot.schema_id(), 1);
            // Publication does not change the writer handle's selected read view.
            assert_eq!(
                rows(&historical).await,
                vec![vec![Some(1), Some(1), Some(10)]]
            );
        }
    }
}

#[tokio::test]
async fn reselecting_a_snapshot_rebuilds_sequence_group_options_from_the_loaded_table() {
    let path = "memory:/reselect_group";
    let default = "fields.default-aggregate-function";
    let aggregate = "fields.value.aggregate-function";
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("pt", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .primary_key(["id"])
        .option("bucket", "1")
        .option("merge-engine", "partial-update")
        .option("fields.pt.sequence-group", "value")
        .option(default, "sum")
        .build()
        .unwrap();
    let (io, original) = memory_table(path, TableSchema::new(0, &schema));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, original.schema()).await;
    for row in [[1, 100, 7, 0], [1, 101, 5, 0]] {
        publish(
            &original,
            write(&original, batch(false, &[row]), false).await,
        )
        .await;
    }
    let max = original
        .schema()
        .apply_changes(vec![
            SchemaChange::remove_option(default.into()),
            SchemaChange::set_option(aggregate.into(), "max".into()),
        ])
        .unwrap();
    persist_table_schema(&io, path, &max).await;
    let intermediate = original.copy_with_resolved_schema(max, "main").unwrap();
    let data = batch(false, &[[2, 102, 1, 0]]);
    publish(&intermediate, write(&intermediate, data, false).await).await;
    let renamed = intermediate
        .schema()
        .apply_changes(vec![SchemaChange::rename_column(
            "value".into(),
            "total".into(),
        )])
        .unwrap();
    persist_table_schema(&io, path, &renamed).await;
    let latest = original.copy_with_resolved_schema(renamed, "main").unwrap();
    let version = |n: &str| HashMap::from([("scan.version".into(), n.into())]);
    let sum = latest
        .copy_with_time_travel_strict(version("2"))
        .await
        .unwrap();
    let max = latest
        .copy_with_time_travel_strict(version("3"))
        .await
        .unwrap();
    assert_eq!(rows(&sum).await[0][2], Some(12));
    assert_eq!(rows(&max).await[0][2], Some(7));

    let forward = sum.copy_with_time_travel(version("3")).await.unwrap();
    let back = max
        .copy_with_resolved_snapshot(sum.travel_snapshot().unwrap())
        .await
        .unwrap();
    assert_eq!(rows(&forward).await, rows(&max).await);
    assert_eq!(rows(&back).await, rows(&sum).await);

    // A default expanded for the historical read is still an inherited value.
    let overridden = sum.copy_with_options(HashMap::from([(default.into(), "max".into())]));
    assert_eq!(rows(&overridden).await[0][2], Some(7));
}

#[tokio::test]
async fn historical_primary_key_writer_restores_latest_sequence_numbers() {
    let (latest, historical, recent) = evolved("memory:/historical_pk_sequences", "pk").await;
    let latest_sequence = recent
        .iter()
        .flat_map(|message| &message.new_files)
        .filter(|file| file.max_sequence_number >= 0)
        .map(|file| file.max_sequence_number)
        .max()
        .unwrap();
    let messages = write(&historical, batch(false, &[[1, 1, 99, 0]]), false).await;
    assert!(messages
        .iter()
        .flat_map(|message| &message.new_files)
        .all(|file| file.min_sequence_number > latest_sequence));
    publish(&historical, messages).await;
    assert!(rows(&latest)
        .await
        .contains(&vec![Some(1), Some(1), Some(99), None]));
}

#[tokio::test]
async fn captured_empty_writer_keeps_its_empty_read_view() {
    for mode in ["append", "de", "pk"] {
        let (latest, historical, _) =
            evolved(&format!("memory:/captured_empty_write_{mode}"), mode).await;
        let empty = historical.copy_with_pinned_snapshot(None);
        assert!(rows(&empty).await.is_empty());
        let before = rows(&latest).await.len();
        publish(
            &empty,
            write(&empty, batch(false, &[[3, 1, 30, 0]]), false).await,
        )
        .await;
        assert!(rows(&empty).await.is_empty());
        assert_eq!(rows(&latest).await.len(), before + 1);
        assert_eq!(
            latest
                .snapshot_manager()
                .get_latest_snapshot()
                .await
                .unwrap()
                .unwrap()
                .schema_id(),
            1
        );
    }
}

// Always miss and record the first block of each completed schema read.
// A single file read can issue multiple cache lookups.
#[derive(Debug, Default)]
struct SchemaReads(Mutex<Vec<String>>);

#[async_trait::async_trait]
impl FileBlockCache for SchemaReads {
    async fn get(&self, _path: &str, _range: Range<u64>) -> Option<Bytes> {
        None
    }

    async fn put(&self, path: &str, offset: u64, _data: Bytes) {
        if offset == 0 && path.contains("/schema/schema-") {
            self.0.lock().unwrap().push(path.to_owned());
        }
    }

    async fn invalidate_path(&self, _path: &str) {}
    async fn invalidate_prefix(&self, _prefix: &str) {}
}

// A fresh schema manager keeps earlier projections from warming the cache.
fn track_schema_reads(table: &Table) -> (Table, Arc<SchemaReads>) {
    let reads = Arc::new(SchemaReads::default());
    let io = table
        .file_io()
        .clone()
        .with_file_block_cache(reads.clone(), 64 * 1024, "meta")
        .unwrap();
    let table = Table::from_resolved_schema(
        io,
        table.identifier().clone(),
        table.location().into(),
        table.schema().clone(),
        table.branch(),
    )
    .unwrap();
    (table, reads)
}

#[tokio::test]
async fn files_and_key_ranges_skip_unneeded_schema_reads() {
    for mode in ["append", "de", "pk"] {
        let (main, _, _) = evolved(&format!("memory:/file_metadata_{mode}"), mode).await;
        let snapshot = main.snapshot_manager().get_snapshot(2).await.unwrap();
        main.tag_manager().create("base", &snapshot).await.unwrap();
        BranchManager::new(main.file_io().clone(), main.location().into())
            .create_branch_from_tag("dev", "base")
            .await
            .unwrap();
        let branch = main.copy_with_branch("dev").await.unwrap();

        for (name, bound) in [("files", "max_value_stats"), ("file_key_ranges", "max_key")] {
            let metadata = &["file_path", "record_count", "first_row_id"][..];
            for (columns, filter, expected_reads) in [
                (metadata, "schema_id", 0),
                (&[], "schema_id", 0),
                (&["min_key"], "schema_id", 1),
                (&[bound], "schema_id", 1),
                (&["min_key", bound], "schema_id", 1),
                (&["record_count"], bound, 1),
            ] {
                let (table, reads) = track_schema_reads(&branch);
                let mut read = table.new_system_read(name).unwrap();
                let predicates = PredicateBuilder::new(read.full_row_type().fields());
                let predicate = if filter == "schema_id" {
                    predicates.equal(filter, Datum::Long(0)).unwrap()
                } else {
                    predicates.is_not_null(filter).unwrap()
                };
                read.with_filter(predicate).unwrap();
                read.with_projection(columns).unwrap();
                let batch = read.read().await.unwrap();
                assert_eq!(batch.schema(), read.schema());
                if filter == "schema_id" {
                    assert_eq!(batch.num_rows(), 1);
                }
                let paths = reads.0.lock().unwrap();
                assert_eq!(
                    paths.len(),
                    expected_reads,
                    "{mode} {name} {columns:?} {filter}: {paths:?}"
                );
                for path in paths.iter() {
                    assert!(
                        path.ends_with("/branch/branch-dev/schema/schema-0"),
                        "{path}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn historical_branch_publication_keeps_main_isolated() {
    let (main, _, _) = evolved("memory:/historical_write_branch", "de").await;
    let snapshot = main
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    main.tag_manager().create("base", &snapshot).await.unwrap();
    BranchManager::new(main.file_io().clone(), main.location().into())
        .create_branch_from_tag("dev", "base")
        .await
        .unwrap();
    let branch = main.copy_with_branch("dev").await.unwrap();
    let historical = branch
        .copy_with_time_travel(HashMap::from([("scan.snapshot-id".into(), "2".into())]))
        .await
        .unwrap();
    let main_rows = rows(&main).await;
    publish(
        &branch,
        write(&branch, batch(true, &[[5, 1, 50, 500]]), false).await,
    )
    .await;
    publish(
        &historical,
        write(&historical, batch(true, &[[6, 1, 60, 600]]), false).await,
    )
    .await;
    assert_eq!(rows(&main).await, main_rows);
    assert_eq!(rows(&branch).await.len(), 5);
    historical
        .new_write_builder()
        .try_new_commit()
        .unwrap()
        .truncate_table()
        .await
        .unwrap();
    assert!(rows(&branch).await.is_empty());
    assert_eq!(rows(&main).await, main_rows);
}
