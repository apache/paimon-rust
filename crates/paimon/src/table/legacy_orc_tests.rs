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

//! Legacy TIMESTAMP_LTZ behavior with physical ORC inputs.
use crate::catalog::{Catalog, FileSystemCatalog};
use crate::spec::{
    BigIntType, BinaryRow, DataFileMeta, DataType, Datum, IntType, LocalZonedTimestampType,
    Predicate, PredicateBuilder, Schema, TableSchema,
};
use crate::table::data_file_index_writer::FileIndexOptions;
use crate::table::Table;
use arrow_array::{Int32Array, RecordBatch, TimestampMillisecondArray};
use futures::TryStreamExt;
use std::collections::HashMap;
use std::sync::Arc;

async fn test_table(schema: Schema) -> Table {
    let (table, _) = super::maintenance_test_utils::table(TableSchema::new(0, &schema)).await;
    table
        .file_io()
        .mkdirs(&format!("{}/manifest", table.location()))
        .await
        .unwrap();
    table
}

pub(super) async fn commit_orc_batch(table: &Table, batch: &RecordBatch) -> DataFileMeta {
    commit_orc_file(table, batch, 0, None).await
}

pub(super) async fn commit_orc_file(
    table: &Table,
    batch: &RecordBatch,
    bucket_id: i32,
    first_row_id: Option<i64>,
) -> DataFileMeta {
    use crate::spec::{BinaryTableStats, EMPTY_SERIALIZED_ROW};
    use crate::table::CommitMessage;

    // Encode the physical UTC instants directly, as in a file from an external writer.
    let mut bytes = Vec::new();
    let mut orc = orc_rust::ArrowWriterBuilder::new(&mut bytes, batch.schema())
        .try_build()
        .unwrap();
    orc.write(batch).unwrap();
    orc.close().unwrap();
    let embedded_index = FileIndexOptions::parse(table.schema().options(), table.schema().fields())
        .unwrap()
        .map(|options| {
            let mut index = options.create_writer().unwrap();
            index.write(batch).unwrap();
            index.serialize().unwrap().to_vec()
        });
    let file = DataFileMeta {
        file_name: format!("part-{}.orc", uuid::Uuid::new_v4()),
        file_size: bytes.len() as i64,
        row_count: batch.num_rows() as i64,
        schema_id: table.schema().id(),
        min_key: EMPTY_SERIALIZED_ROW.clone(),
        max_key: EMPTY_SERIALIZED_ROW.clone(),
        key_stats: BinaryTableStats::empty(),
        value_stats: BinaryTableStats::empty(),
        min_sequence_number: 0,
        max_sequence_number: 0,
        level: 0,
        extra_files: vec![],
        creation_time: None,
        delete_row_count: Some(0),
        embedded_index,
        file_source: Some(0), // APPEND
        value_stats_cols: Some(vec![]),
        external_path: None,
        first_row_id,
        write_cols: first_row_id.map(|_| {
            batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        }),
        column_max_sequence_numbers: None,
    };
    let schema = table.schema();
    let fields = schema.fields();
    let keys = schema.partition_keys();
    let positions = keys
        .iter()
        .map(|key| fields.iter().position(|field| field.name() == key).unwrap())
        .collect::<Vec<_>>();
    let partition = BinaryRow::from_arrow(batch, 0, &positions, fields)
        .unwrap()
        .to_serialized_bytes();
    let bucket = table.data_file_bucket_path(&partition, bucket_id).unwrap();
    table.file_io().mkdirs(&bucket).await.unwrap();
    table
        .file_io()
        .new_output(&file.data_file_path(&bucket))
        .unwrap()
        .write(bytes.into())
        .await
        .unwrap();
    table
        .new_write_builder()
        .new_commit()
        .commit(vec![CommitMessage::new(
            partition,
            bucket_id,
            vec![file.clone()],
        )])
        .await
        .unwrap();
    file
}

pub(super) async fn read_orc_ids(table: &Table, predicate: Predicate) -> Vec<i32> {
    let mut read = table.new_read_builder();
    read.with_projection(&["id"]).unwrap();
    read.with_filter(predicate);
    let plan = read.new_scan().plan().await.unwrap();
    let batches: Vec<_> = read
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect()
}

#[tokio::test]
async fn data_evolution_ltz_indexes_preserve_matches_across_reader_zones() {
    use arrow_array::TimestampNanosecondArray;

    const STORED: i64 = 1_730_613_600_000; // 2024-11-03 06:00 UTC
    const LOCAL: i64 = STORED - 5 * 3_600_000;
    const ZONE: &str = "orc.timestamp-ltz.legacy.time-zone";
    for kind in ["btree", "bitmap"] {
        for build_zone in ["UTC", "America/New_York"] {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column(
                    "ts",
                    DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap()),
                )
                .option("file.format", "orc")
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .option("global-index.enabled", "true")
                .build()
                .unwrap();
            let table = test_table(schema).await;
            let batch = RecordBatch::try_new(
                crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(
                        TimestampNanosecondArray::from(vec![STORED * 1_000_000])
                            .with_timezone("UTC"),
                    ),
                ],
            )
            .unwrap();
            commit_orc_batch(&table, &batch).await;
            let build_table =
                table.copy_with_options(HashMap::from([(ZONE.into(), build_zone.into())]));
            let mut build = build_table.new_global_index_build_builder();
            build.with_index_column("ts").with_index_type(kind);
            assert_eq!(build.execute().await.unwrap(), 1);
            assert!(build.build().await.unwrap().is_empty());

            // Compare both views of the same indexed snapshot, including the reverse override.
            let pb = PredicateBuilder::new(table.schema().fields());
            for (zone, visible) in [("UTC", STORED), ("America/New_York", LOCAL)] {
                for enabled in ["false", "true"] {
                    let reader = table.copy_with_options(HashMap::from([
                        (ZONE.into(), zone.into()),
                        ("global-index.enabled".into(), enabled.into()),
                    ]));
                    for millis in [STORED, LOCAL] {
                        let filter = pb
                            .equal("ts", Datum::LocalZonedTimestamp { millis, nanos: 0 })
                            .unwrap();
                        let expected = if millis == visible { vec![1] } else { vec![] };
                        assert_eq!(
                            read_orc_ids(&reader, filter).await,
                            expected,
                            "{kind}, build={build_zone}, read={zone}, enabled={enabled}, millis={millis}"
                        );
                    }
                }
            }
        }
    }
}

const ZONE_OPTION: &str = "orc.timestamp-ltz.legacy.time-zone";
const STORED_MILLIS: i64 = 1_705_321_800_000;
const VISIBLE_MILLIS: i64 = STORED_MILLIS - 5 * 3_600_000;

fn timestamp_filter(table: &Table, millis: i64) -> Predicate {
    PredicateBuilder::new(table.schema().fields())
        .equal("ts", Datum::LocalZonedTimestamp { millis, nanos: 0 })
        .unwrap()
}

fn timestamp_batch(table: &Table) -> RecordBatch {
    RecordBatch::try_new(
        crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(TimestampMillisecondArray::from(vec![STORED_MILLIS]).with_timezone("UTC")),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn orc_partition_filter_matches_the_visible_column() {
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "ts",
            DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
        )
        .partition_keys(["ts"])
        .option("file.format", "orc")
        .build()
        .unwrap();
    let table = test_table(schema).await;
    commit_orc_batch(&table, &timestamp_batch(&table)).await;
    for (zone, visible) in [("UTC", STORED_MILLIS), ("America/New_York", VISIBLE_MILLIS)] {
        let view = table.copy_with_options(HashMap::from([(ZONE_OPTION.into(), zone.into())]));
        let read = view.new_read_builder();
        let plan = read.new_scan().plan().await.unwrap();
        let batches: Vec<_> = read
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let column = batches[0]
            .column_by_name("ts")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(column.value(0), visible);
        for millis in [STORED_MILLIS, VISIBLE_MILLIS] {
            let filter = timestamp_filter(&view, millis);
            assert_eq!(read.is_exact_filter_pushdown(&filter), zone == "UTC");
            let ids = read_orc_ids(&view, filter).await;
            assert_eq!(ids, if millis == visible { vec![1] } else { vec![] });
        }
    }
}

#[tokio::test]
async fn compact_cannot_move_a_visible_timestamp_to_the_wrong_bucket() {
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "ts",
            DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
        )
        .option("file.format", "parquet")
        .option(ZONE_OPTION, "America/New_York")
        .option("bucket", "4")
        .option("bucket-key", "ts")
        .option("bucket-append-ordered", "false")
        // Keep both ORC files for the explicit compaction below.
        .option("write-only", "true")
        .option("compaction.min.file-num", "2")
        .build()
        .unwrap();
    let table = test_table(schema).await;
    for _ in 0..2 {
        commit_orc_file(&table, &timestamp_batch(&table), 3, None).await;
    }
    let builder = table.new_compact_builder();
    let plan = builder.new_planner().unwrap().plan().await.unwrap();
    assert_eq!(plan.tasks().len(), 1);
    let result = builder
        .new_executor()
        .unwrap()
        .execute(&plan.tasks()[0])
        .await;
    assert!(
        matches!(result, Err(crate::Error::Unsupported { message }) if message.contains("bucket key 'ts'"))
    );
    let utc = table.copy_with_options(HashMap::from([(ZONE_OPTION.into(), "UTC".into())]));
    for (reader, millis) in [(&table, VISIBLE_MILLIS), (&utc, STORED_MILLIS)] {
        assert_eq!(
            read_orc_ids(reader, timestamp_filter(reader, millis)).await,
            [1, 1]
        );
    }
}

#[tokio::test]
async fn append_full_text_ltz_filter_matches_plain_scan_with_and_without_btree() {
    for alter in [false, true] {
        check_full_text_ltz_filter(alter).await;
    }
}

async fn check_full_text_ltz_filter(alter: bool) {
    use crate::spec::VarCharType;
    use arrow_array::StringArray;

    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("text", DataType::VarChar(VarCharType::string_type()))
        .column(
            "ts",
            DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
        )
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "false")
        .option("file.format", "parquet")
        .option("global-index.enabled", "true")
        .option("full-text-index.search-mode", "fast")
        .option("scalar-index.search-mode", "full")
        .build()
        .unwrap();
    let (catalog, table) = catalog_table(schema).await;
    let stored = 1_730_613_600_000;
    let visible = stored - 5 * 3_600_000;
    let batch = RecordBatch::try_new(
        crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
        vec![
            Arc::new(Int32Array::from(vec![0])),
            Arc::new(StringArray::from(vec!["paimon"])),
            Arc::new(TimestampMillisecondArray::from(vec![stored]).with_timezone("UTC")),
        ],
    )
    .unwrap();
    commit_orc_batch(&table, &batch).await;
    let table = if alter {
        alter_ts(&catalog, &table, DataType::BigInt(BigIntType::new())).await
    } else {
        table
    };
    for (kind, column) in [("full-text", "text"), ("btree", "ts")] {
        let count = table
            .new_global_index_build_builder()
            .with_index_type(kind)
            .with_index_column(column)
            .execute()
            .await
            .unwrap();
        assert!(count > 0);
        let snapshot = table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap();
        let view = table
            .copy_with_options(HashMap::from([(
                ZONE_OPTION.into(),
                "America/New_York".into(),
            )]))
            .copy_with_pinned_snapshot(Some(&snapshot));
        let plain = view.copy_with_options(HashMap::from([(
            "global-index.enabled".into(),
            "false".into(),
        )]));
        for millis in [visible, stored] {
            let filter = if alter {
                PredicateBuilder::new(view.schema().fields())
                    .equal("ts", Datum::Long(millis / 1000))
                    .unwrap()
            } else {
                timestamp_filter(&view, millis)
            };
            let expected = read_orc_ids(&plain, filter.clone()).await;
            assert_eq!(expected, if millis == visible { vec![0] } else { vec![] });
            let result = view
                .new_full_text_search_builder()
                .with_query("text", r#"{"match":{"query":"paimon"}}"#)
                .with_filter(filter)
                .with_limit(1)
                .execute()
                .await
                .unwrap();
            assert_eq!(
                result.into_row_ids().unwrap().row_ids,
                expected.into_iter().map(|id| id as u64).collect::<Vec<_>>(),
                "{kind} {millis}"
            );
        }
    }
}

pub(super) async fn catalog_table(schema: Schema) -> (FileSystemCatalog, Table) {
    let mut options = crate::Options::new();
    options.set(
        "warehouse",
        format!("memory:/altered-orc-{}", uuid::Uuid::new_v4()),
    );
    let catalog = FileSystemCatalog::new(options).unwrap();
    let id = crate::catalog::Identifier::new("db", "events");
    catalog
        .create_database("db", false, HashMap::new())
        .await
        .unwrap();
    catalog.create_table(&id, schema, false).await.unwrap();
    let table = catalog.get_table(&id).await.unwrap();
    (catalog, table)
}

pub(super) async fn alter_ts(
    catalog: &FileSystemCatalog,
    table: &Table,
    target: DataType,
) -> Table {
    catalog
        .alter_table(
            table.identifier(),
            vec![crate::spec::SchemaChange::update_column_type(
                "ts".into(),
                target,
            )],
            false,
        )
        .await
        .unwrap();
    catalog.get_table(table.identifier()).await.unwrap()
}

async fn altered_orc_table(de: bool, target: DataType, files: usize) -> (FileSystemCatalog, Table) {
    let mut builder = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "ts",
            DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
        )
        .option("file.format", "orc")
        .option("file.compression", "none")
        .option("write-only", "true")
        .option("compaction.min.file-num", "2");
    if de {
        builder = builder
            .option("row-tracking.enabled", "true")
            .option("data-evolution.enabled", "true")
            .option("global-index.enabled", "true");
    }
    let (catalog, original) = catalog_table(builder.build().unwrap()).await;
    for _ in 0..files {
        commit_orc_batch(&original, &timestamp_batch(&original)).await;
    }
    let table = alter_ts(&catalog, &original, target).await;
    (catalog, table)
}

#[tokio::test]
async fn orc_to_orc_compaction_checks_the_physical_type_before_casting() {
    let (catalog, table) = altered_orc_table(false, DataType::BigInt(BigIntType::new()), 2).await;
    let temporary = table.copy_with_options(HashMap::from([(
        ZONE_OPTION.into(),
        "America/New_York".into(),
    )]));
    for (view, reject) in [(&temporary, true), (&table, false)] {
        let builder = view.new_compact_builder();
        let plan = builder.new_planner().unwrap().plan().await.unwrap();
        assert_eq!(plan.tasks().len(), 1);
        let result = builder
            .new_executor()
            .unwrap()
            .execute(&plan.tasks()[0])
            .await;
        if reject {
            assert!(
                matches!(result,Err(crate::Error::Unsupported{message}) if message.contains("temporary"))
            );
        } else {
            builder
                .new_commit()
                .unwrap()
                .commit_compact(vec![result.unwrap()])
                .await
                .unwrap();
        }
        let reopened = catalog.get_table(table.identifier()).await.unwrap();
        let filter = PredicateBuilder::new(reopened.schema().fields())
            .equal("ts", Datum::Long(STORED_MILLIS / 1000))
            .unwrap();
        assert_eq!(read_orc_ids(&reopened, filter).await, [1, 1]);
    }
}

#[tokio::test]
async fn bigint_indexes_refine_historical_orc_timestamps() {
    for kind in ["btree", "bitmap"] {
        let (_, table) = altered_orc_table(true, DataType::BigInt(BigIntType::new()), 1).await;
        table
            .new_global_index_build_builder()
            .with_index_column("ts")
            .with_index_type(kind)
            .execute()
            .await
            .unwrap();
        let snapshot = table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap();
        let view = table
            .copy_with_options(HashMap::from([(
                ZONE_OPTION.into(),
                "America/New_York".into(),
            )]))
            .copy_with_pinned_snapshot(Some(&snapshot));
        let plain = view.copy_with_options(HashMap::from([(
            "global-index.enabled".into(),
            "false".into(),
        )]));
        for millis in [VISIBLE_MILLIS, STORED_MILLIS] {
            let filter = PredicateBuilder::new(table.schema().fields())
                .equal("ts", Datum::Long(millis / 1000))
                .unwrap();
            let expected = read_orc_ids(&plain, filter.clone()).await;
            assert_eq!(
                expected,
                if millis == VISIBLE_MILLIS {
                    vec![1]
                } else {
                    vec![]
                }
            );
            assert_eq!(
                read_orc_ids(&view, filter).await,
                expected,
                "{kind} {millis}"
            );
        }
    }
}

#[tokio::test]
async fn retained_indexes_refine_cast_ltz_values_after_de_compaction() {
    for kind in ["btree", "bitmap"] {
        let (catalog, table) =
            altered_orc_table(true, DataType::BigInt(BigIntType::new()), 2).await;
        table
            .copy_with_options(HashMap::from([(
                ZONE_OPTION.into(),
                "America/New_York".into(),
            )]))
            .new_global_index_build_builder()
            .with_index_column("ts")
            .with_index_type(kind)
            .execute()
            .await
            .unwrap();
        let builder = table.new_compact_builder();
        let plan = builder.new_planner().unwrap().plan().await.unwrap();
        assert_eq!(plan.tasks().len(), 1);
        let result = builder
            .new_executor()
            .unwrap()
            .execute(&plan.tasks()[0])
            .await
            .unwrap();
        builder
            .new_commit()
            .unwrap()
            .commit_compact(vec![result])
            .await
            .unwrap();
        let view = catalog.get_table(table.identifier()).await.unwrap();
        let plain = view.copy_with_options(HashMap::from([(
            "global-index.enabled".into(),
            "false".into(),
        )]));
        for millis in [STORED_MILLIS, VISIBLE_MILLIS] {
            let filter = PredicateBuilder::new(view.schema().fields())
                .equal("ts", Datum::Long(millis / 1000))
                .unwrap();
            let expected = read_orc_ids(&plain, filter.clone()).await;
            assert_eq!(
                expected,
                if millis == STORED_MILLIS {
                    vec![1, 1]
                } else {
                    vec![]
                }
            );
            assert_eq!(
                read_orc_ids(&view, filter).await,
                expected,
                "{kind} {millis}"
            );
        }
    }
}

#[tokio::test]
async fn string_and_timestamp_indexes_follow_the_visible_orc_value_after_alter() {
    use crate::spec::{TimestampType, VarCharType};
    for target in [
        DataType::VarChar(VarCharType::string_type()),
        DataType::Timestamp(TimestampType::new(3).unwrap()),
    ] {
        for kind in ["btree", "bitmap"] {
            let (_, table) = altered_orc_table(true, target.clone(), 1).await;
            table
                .new_global_index_build_builder()
                .with_index_column("ts")
                .with_index_type(kind)
                .execute()
                .await
                .unwrap();
            let view = table.copy_with_options(HashMap::from([(
                ZONE_OPTION.into(),
                "America/New_York".into(),
            )]));
            let plain = view.copy_with_options(HashMap::from([(
                "global-index.enabled".into(),
                "false".into(),
            )]));
            // Derive the literal from a plain projection, independently of the host zone.
            let mut read = plain.new_read_builder();
            read.with_projection(&["ts"]).unwrap();
            let plan = read.new_scan().plan().await.unwrap();
            let mut stream = read.new_read().unwrap().to_arrow(plan.splits()).unwrap();
            let batch = stream.try_next().await.unwrap().unwrap();
            let value = crate::spec::extract_datum_from_arrow(&batch, 0, 0, &target)
                .unwrap()
                .unwrap();
            let filter = PredicateBuilder::new(view.schema().fields())
                .equal("ts", value)
                .unwrap();
            assert_eq!(read_orc_ids(&plain, filter.clone()).await, [1]);
            assert_eq!(read_orc_ids(&view, filter).await, [1], "{kind} {target}");
        }
    }
}
