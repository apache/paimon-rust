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

use crate::catalog::Identifier;
use crate::io::FileIOBuilder;
use crate::spec::{
    ArrayType, BigIntType, DataField, DataType, Datum, IndexFileMeta, IndexManifest, IntType,
    PredicateBuilder, RowType, Schema, SchemaChange, TableSchema, TimestampType, VarCharType,
    ROW_ID_FIELD_NAME,
};
use crate::table::{Table, TableCommit, TableWrite};
use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
use futures::TryStreamExt;
use std::collections::HashMap;
use std::sync::Arc;

const SELECTOR: &str = "fields.items.index-options";

pub(super) fn table(automatic: bool, partitioned: bool) -> Table {
    let fields = vec![
        DataField::new(2, "key".into(), DataType::Int(IntType::new())),
        DataField::new(
            3,
            "label".into(),
            DataType::VarChar(VarCharType::string_type()),
        ),
        DataField::new(
            4,
            "stamp".into(),
            DataType::Timestamp(TimestampType::new(9).unwrap()),
        ),
    ];
    let mut schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "items",
            DataType::Array(ArrayType::new(DataType::Row(RowType::new(fields)))),
        )
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("global-index.enabled", "true")
        .option("global-index.column-update-action", "IGNORE")
        .option("sorted-index.records-per-file", "4")
        .option(SELECTOR, r#"{"fields":"key,stamp"}"#);
    if partitioned {
        schema = schema
            .column("pt", DataType::Int(IntType::new()))
            .partition_keys(vec!["pt"]);
    }
    if automatic {
        schema = schema
            .option("global-index.multivalue.index-columns", "items")
            .option("write-only", "false");
    }
    Table::new(
        FileIOBuilder::new("memory").build().unwrap(),
        Identifier::new("default", "items"),
        format!("memory:/native-array-row-index-{}", uuid::Uuid::new_v4()),
        TableSchema::new(0, &schema.build().unwrap()),
        None,
    )
}

fn batch(table: &Table, json: &str) -> RecordBatch {
    let schema = crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap();
    arrow_json::ReaderBuilder::new(schema)
        .build(std::io::Cursor::new(json))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
}

pub(super) async fn append(table: &Table, user: &str, rows: &str) {
    let mut writer = TableWrite::new(table, user.into()).unwrap();
    writer.write_arrow_batch(&batch(table, rows)).await.unwrap();
    TableCommit::new(table.clone(), user.into())
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
}

async fn build(table: &Table) -> usize {
    table
        .new_global_index_build_builder()
        .with_index_column("items")
        .with_index_type("multivalue")
        .execute()
        .await
        .unwrap()
}

pub(super) async fn files(table: &Table) -> Vec<IndexFileMeta> {
    let manager = table.snapshot_manager();
    let latest = manager.get_latest_snapshot().await.unwrap().unwrap();
    let path = manager.manifest_path(latest.index_manifest().unwrap());
    let mut files: Vec<_> = IndexManifest::read(table.file_io(), &path)
        .await
        .unwrap()
        .into_iter()
        .map(|entry| entry.index_file)
        .collect();
    files.sort_by_key(|file| file.global_index_meta.as_ref().unwrap().row_range_start);
    files
}

pub(super) async fn matching_ids(
    table: &Table,
    child: &str,
    literal: Datum,
    search_mode: &str,
) -> Vec<i32> {
    let table = table.copy_with_options(HashMap::from([(
        "scalar-index.search-mode".into(),
        search_mode.into(),
    )]));
    let builder = PredicateBuilder::new(table.schema().fields());
    let child = builder.nested_field("items", &[child]).unwrap();
    let mut read = table.new_read_builder();
    read.with_projection(&["id"]).unwrap();
    read.with_filter(builder.array_contains(child, literal).unwrap());
    let plan = read.new_scan().plan().await.unwrap();
    let batches = read
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut ids = Vec::new();
    for batch in batches {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        ids.extend_from_slice(array.values());
    }
    ids.sort_unstable();
    ids
}

pub(super) fn check_file(file: &IndexFileMeta, source_rows: i64, child_ids: &[i32]) {
    assert_eq!(file.row_count, source_rows);
    let meta = file
        .global_index_meta
        .as_ref()
        .unwrap()
        .index_meta
        .as_ref()
        .unwrap();
    let words = meta
        .as_chunks::<4>()
        .0
        .iter()
        .copied()
        .map(i32::from_be_bytes);
    let expected = [1, child_ids.len() as i32]
        .into_iter()
        .chain(child_ids.iter().copied());
    assert_eq!(
        words.take(2 + child_ids.len()).collect::<Vec<_>>(),
        expected.collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn array_row_ltz_index_refines_child_values_before_binary_encoding() {
    for alter in [false, true] {
        check_array_row_ltz_index(alter).await;
    }
}

async fn check_array_row_ltz_index(alter: bool) {
    use crate::catalog::Catalog;
    use crate::spec::LocalZonedTimestampType;
    let stamp = DataField::new(
        2,
        "stamp".into(),
        DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap()),
    );
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "items",
            DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![stamp])))),
        )
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("write-only", "true")
        .option("file.format", "orc")
        .option("file.compression", "none")
        .option("orc.timestamp-ltz.legacy.type", "false")
        .option("global-index.enabled", "true")
        .option(SELECTOR, r#"{"fields":"stamp"}"#)
        .build()
        .unwrap();
    let (catalog, table) = crate::table::legacy_orc_tests::catalog_table(schema).await;
    append(
        &table,
        "ltz",
        r#"{"id":1,"items":[{"stamp":"2024-01-15T12:30:00Z"}]}"#,
    )
    .await;
    let table = if alter {
        catalog
            .alter_table(
                table.identifier(),
                vec![SchemaChange::UpdateColumnType {
                    field_names: vec!["items".into(), "element".into(), "stamp".into()],
                    new_data_type: DataType::BigInt(BigIntType::new()),
                    keep_nullability: false,
                }],
                false,
            )
            .await
            .unwrap();
        catalog.get_table(table.identifier()).await.unwrap()
    } else {
        table
    };
    assert_eq!(build(&table).await, 1);
    let local = table.copy_with_options(HashMap::from([
        ("orc.timestamp-ltz.legacy.type".into(), "true".into()),
        (
            "orc.timestamp-ltz.legacy.time-zone".into(),
            "America/New_York".into(),
        ),
    ]));
    let plain = local.copy_with_options(HashMap::from([(
        "global-index.enabled".into(),
        "false".into(),
    )]));
    for (millis, expected) in [(1_705_303_800_000, vec![1]), (1_705_321_800_000, vec![])] {
        let value = if alter {
            Datum::Long(millis / 1000)
        } else {
            Datum::LocalZonedTimestamp { millis, nanos: 0 }
        };
        assert_eq!(
            matching_ids(&plain, "stamp", value.clone(), "full").await,
            expected
        );
        for mode in ["full", "fast"] {
            assert_eq!(
                matching_ids(&local, "stamp", value.clone(), mode).await,
                expected
            );
        }
    }
}

#[tokio::test]
async fn primitive_array_index_refines_ltz_elements_after_alter() {
    use crate::catalog::Catalog;
    use crate::spec::LocalZonedTimestampType;
    use crate::table::legacy_orc_tests::{catalog_table, read_orc_ids};

    let stamp = DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap());
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("items", DataType::Array(ArrayType::new(stamp)))
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("write-only", "true")
        .option("file.format", "orc")
        .option("file.compression", "none")
        .option("orc.timestamp-ltz.legacy.type", "false")
        .option("global-index.enabled", "true")
        .build()
        .unwrap();
    let (catalog, table) = catalog_table(schema).await;
    append(
        &table,
        "ltz",
        r#"{"id":1,"items":["2024-01-15T12:30:00Z"]}"#,
    )
    .await;
    catalog
        .alter_table(
            table.identifier(),
            vec![SchemaChange::UpdateColumnType {
                field_names: vec!["items".into(), "element".into()],
                new_data_type: DataType::BigInt(BigIntType::new()),
                keep_nullability: false,
            }],
            false,
        )
        .await
        .unwrap();
    let table = catalog.get_table(table.identifier()).await.unwrap();
    assert_eq!(build(&table).await, 1);
    let local = table.copy_with_options(HashMap::from([
        ("orc.timestamp-ltz.legacy.type".into(), "true".into()),
        (
            "orc.timestamp-ltz.legacy.time-zone".into(),
            "America/New_York".into(),
        ),
    ]));
    let plain = local.copy_with_options(HashMap::from([(
        "global-index.enabled".into(),
        "false".into(),
    )]));
    let builder = PredicateBuilder::new(local.schema().fields());
    for (seconds, expected) in [(1_705_303_800, vec![1]), (1_705_321_800, vec![])] {
        let filter = builder
            .array_contains("items", Datum::Long(seconds))
            .unwrap();
        assert_eq!(read_orc_ids(&plain, filter.clone()).await, expected);
        for mode in ["full", "fast"] {
            let view = local.copy_with_options(HashMap::from([(
                "scalar-index.search-mode".into(),
                mode.into(),
            )]));
            assert_eq!(
                read_orc_ids(&view, filter.clone()).await,
                expected,
                "{mode}"
            );
        }
    }
}

#[tokio::test]
async fn array_row_multivalue_build_and_incremental_child_coverage() {
    let table = table(false, false);
    append(
        &table,
        "initial-items",
        r#"
          {"id":0,"items":[{"key":7,"label":"match","stamp":"1970-01-01T00:00:00.000000101"},{"key":7}]}
          {"id":1,"items":null}
          {"id":2,"items":[]}
          {"id":3,"items":[null,{"key":null}]}
        "#,
    )
    .await;
    assert_eq!(build(&table).await, 1);
    let initial = files(&table).await;
    check_file(&initial[0], 4, &[2, 4]);
    assert_eq!(
        matching_ids(
            &table,
            "stamp",
            Datum::Timestamp {
                millis: 0,
                nanos: 101
            },
            "fast"
        )
        .await,
        [0]
    );

    let changed = table.copy_with_options(HashMap::from([(
        SELECTOR.into(),
        r#"{"fields":"label,key"}"#.into(),
    )]));
    assert_eq!(build(&changed).await, 0);
    append(
        &changed,
        "more-items",
        r#"
          {"id":4,"items":[{"key":7,"label":"match"}]}
          {"id":5,"items":[]}
          {"id":6,"items":[]}
          {"id":7,"items":[null]}
          {"id":8,"items":null}
        "#,
    )
    .await;
    assert_eq!(build(&changed).await, 2);
    let added = files(&changed).await;
    assert_eq!(added[0].file_name, initial[0].file_name);
    check_file(&added[1], 4, &[2, 3]);
    check_file(&added[2], 1, &[2, 3]);
    assert_eq!(
        matching_ids(&changed, "key", Datum::Int(7), "fast").await,
        [0, 4]
    );
    let label = Datum::String("match".into());
    assert_eq!(
        matching_ids(&changed, "label", label.clone(), "fast").await,
        [4]
    );
    assert_eq!(matching_ids(&changed, "label", label, "full").await, [0, 4]);

    let widened = widen_key(&changed).await;
    assert_eq!(build(&widened).await, 3);
    let rebuilt = files(&widened).await;
    assert_eq!(rebuilt.len(), added.len());
    for (new_file, old_file) in rebuilt.iter().zip(&added) {
        assert_ne!(new_file.file_name, old_file.file_name);
        check_file(new_file, old_file.row_count, &[2, 3]);
    }
    assert_eq!(
        matching_ids(&widened, "key", Datum::Long(7), "fast").await,
        [0, 4]
    );
}

async fn widen_key(table: &Table) -> Table {
    let previous = table.schema();
    table
        .file_io()
        .new_output(&table.schema_manager().schema_path(previous.id()))
        .unwrap()
        .write(serde_json::to_vec(previous).unwrap().into())
        .await
        .unwrap();
    let widened = previous
        .apply_changes(vec![SchemaChange::UpdateColumnType {
            field_names: vec!["items".into(), "element".into(), "key".into()],
            new_data_type: DataType::BigInt(BigIntType::new()),
            keep_nullability: false,
        }])
        .unwrap();
    Table::new(
        table.file_io().clone(),
        table.identifier().clone(),
        table.location().to_string(),
        widened,
        None,
    )
}

#[tokio::test]
async fn array_row_multivalue_rebuild_retires_only_selected_partitions() {
    let table = table(false, true);
    append(&table, "first", r#"{"id":0,"items":[{"key":7}],"pt":10}"#).await;
    append(&table, "second", r#"{"id":1,"items":[{"key":7}],"pt":20}"#).await;
    assert_eq!(build(&table).await, 2);
    let original = files(&table).await;
    let widened = widen_key(&table).await;
    let filter = PredicateBuilder::new(widened.schema().fields())
        .equal("pt", Datum::Int(10))
        .unwrap();
    let mut builder = widened.new_global_index_build_builder();
    builder
        .with_index_column("items")
        .with_index_type("multivalue")
        .with_partition_filter(filter)
        .unwrap();
    assert_eq!(builder.execute().await.unwrap(), 1);
    let refreshed = files(&widened).await;
    assert_eq!(refreshed.len(), 2);
    assert_ne!(refreshed[0].file_name, original[0].file_name);
    assert_eq!(refreshed[1].file_name, original[1].file_name);
    assert_eq!(
        matching_ids(&widened, "key", Datum::Long(7), "fast").await,
        [0]
    );
}

#[tokio::test]
async fn array_row_multivalue_refreshes_updated_source_ranges() {
    for automatic in [false, true] {
        let table = table(automatic, false);
        append(
            &table,
            "first",
            r#"
          {"id":0,"items":[{"key":7}]}
          {"id":1,"items":[]}
          {"id":2,"items":null}
          {"id":3,"items":[]}
        "#,
        )
        .await;
        append(&table, "second", r#"{"id":4,"items":[{"key":7}]}"#).await;
        if !automatic {
            assert_eq!(build(&table).await, 2);
        }
        let initial = files(&table).await;
        assert_eq!(
            matching_ids(&table, "key", Datum::Int(7), "fast").await,
            [0, 4]
        );

        let changed = batch(&table, r#"{"id":0,"items":[{"key":9}]}"#);
        let update = RecordBatch::try_from_iter([
            (
                ROW_ID_FIELD_NAME,
                Arc::new(Int64Array::from(vec![0])) as ArrayRef,
            ),
            ("items", changed.column(1).clone()),
        ])
        .unwrap();
        let update = table
            .new_write_builder()
            .new_update()
            .unwrap()
            .update_by_arrow_with_row_id(vec![update])
            .await
            .unwrap();
        TableCommit::new(table.clone(), "changed-items".into())
            .commit(update)
            .await
            .unwrap();
        if !automatic {
            assert_eq!(build(&table).await, 1);
        }
        let refreshed = files(&table).await;
        assert_ne!(refreshed[0].file_name, initial[0].file_name);
        assert_eq!(refreshed[1].file_name, initial[1].file_name);
        assert_eq!(
            matching_ids(&table, "key", Datum::Int(9), "fast").await,
            [0]
        );
        assert_eq!(
            matching_ids(&table, "key", Datum::Int(7), "fast").await,
            [4]
        );
    }
}

#[test]
fn array_row_index_selector_is_validated_with_schema_changes() {
    let table = table(false, false);
    let rename = SchemaChange::RenameColumn {
        field_names: vec!["items".into(), "element".into(), "key".into()],
        new_name: "code".into(),
    };
    assert!(table.schema().apply_changes(vec![rename.clone()]).is_err());
    let changed = table
        .schema()
        .apply_changes(vec![
            rename,
            SchemaChange::set_option(SELECTOR.into(), r#"{"fields":"code,stamp"}"#.into()),
        ])
        .unwrap();
    assert!(changed
        .apply_changes(vec![SchemaChange::set_option(
            SELECTOR.into(),
            r#"{"fields":"code,code"}"#.into(),
        )])
        .is_err());
}
