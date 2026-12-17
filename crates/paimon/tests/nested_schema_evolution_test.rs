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

//! Regression coverage for schema evolution *inside* a ROW column.
//!
//! Mirrors a primary-key table whose `ALTER TABLE ... ADD COLUMN
//! media.color_transfer` landed as a new schema version: data files written
//! before the change carry a struct with fewer children than the table schema
//! declares. Reading them must fill the added child with NULL instead of
//! failing, which is what Java does via
//! `SchemaEvolutionUtil.createRowCastExecutor`.

// Gated off Windows: the fixture table location is a `file://` URL built from a
// temp dir path, which `FileIO` cannot derive on Windows (see #397). The sibling
// `pk_vector_baseline_test` / `rest_catalog_test` gate their `file://` tempdir
// tests the same way.
#![cfg(not(windows))]

use arrow_array::{
    cast::AsArray, new_null_array, types::Int32Type, types::Time32MillisecondType, Array, ArrayRef,
    Int32Array, RecordBatch, StringArray, StructArray, Time32MillisecondArray,
    TimestampMillisecondArray,
};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use bytes::Bytes;
use futures::TryStreamExt;
use paimon::arrow::variant_arrow_type;
use paimon::catalog::{Catalog, FileSystemCatalog, Identifier};
use paimon::common::Options;
use paimon::io::{FileIO, FileIOBuilder};
use paimon::spec::{
    DataField, DataType, DoubleType, IntType, RowType, Schema, SchemaChange, TimeType,
    TimestampType, VarCharType, VariantType,
};
use paimon::table::{SchemaManager, Table, TableCommit};
use std::sync::Arc;

/// schema-0: `id INT NOT NULL` (pk) + `media ROW<codec STRING>`.
fn schema_v0() -> serde_json::Value {
    serde_json::json!({
        "version": 3,
        "id": 0,
        "fields": [
            {"id": 0, "name": "id", "type": "INT NOT NULL"},
            {"id": 1, "name": "media", "type": {
                "type": "ROW",
                "fields": [{"id": 2, "name": "codec", "type": "STRING"}]
            }}
        ],
        "highestFieldId": 2,
        "partitionKeys": [],
        "primaryKeys": ["id"],
        "options": {"bucket": "1"},
        "timeMillis": 1_700_000_000_000i64
    })
}

/// schema-1: adds `media.color_transfer STRING` (field id 3) inside the ROW.
fn schema_v1() -> serde_json::Value {
    serde_json::json!({
        "version": 3,
        "id": 1,
        "fields": [
            {"id": 0, "name": "id", "type": "INT NOT NULL"},
            {"id": 1, "name": "media", "type": {
                "type": "ROW",
                "fields": [
                    {"id": 2, "name": "codec", "type": "STRING"},
                    {"id": 3, "name": "color_transfer", "type": "STRING"}
                ]
            }}
        ],
        "highestFieldId": 3,
        "partitionKeys": [],
        "primaryKeys": ["id"],
        "options": {"bucket": "1"},
        "timeMillis": 1_700_000_001_000i64
    })
}

async fn write_schema(file_io: &FileIO, location: &str, schema: serde_json::Value) {
    let id = schema.get("id").and_then(|v| v.as_i64()).unwrap();
    file_io
        .new_output(&format!("{location}/schema/schema-{id}"))
        .unwrap()
        .write(Bytes::from(serde_json::to_vec(&schema).unwrap()))
        .await
        .unwrap();
}

async fn open_table(file_io: &FileIO, location: &str) -> Table {
    let schema = SchemaManager::new(file_io.clone(), location.to_string())
        .latest()
        .await
        .expect("failed to list schemas")
        .expect("table has no schema");
    Table::new(
        file_io.clone(),
        Identifier::new("default", "nested_evo"),
        location.to_string(),
        (*schema).clone(),
        None,
    )
}

/// One row whose `media` struct has only `codec` (the schema-0 shape).
fn batch_v0(id: i32, codec: &str) -> RecordBatch {
    let media_fields = vec![ArrowField::new("codec", ArrowDataType::Utf8, true)];
    let media: ArrayRef = Arc::new(StructArray::from(vec![(
        Arc::new(media_fields[0].clone()),
        Arc::new(StringArray::from(vec![Some(codec)])) as ArrayRef,
    )]));
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("media", ArrowDataType::Struct(media_fields.into()), true),
    ]));
    RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![id])), media]).unwrap()
}

/// One row whose `media` struct has both children (the schema-1 shape).
fn batch_v1(id: i32, codec: &str, color_transfer: &str) -> RecordBatch {
    let media_fields = vec![
        ArrowField::new("codec", ArrowDataType::Utf8, true),
        ArrowField::new("color_transfer", ArrowDataType::Utf8, true),
    ];
    let media: ArrayRef = Arc::new(StructArray::from(vec![
        (
            Arc::new(media_fields[0].clone()),
            Arc::new(StringArray::from(vec![Some(codec)])) as ArrayRef,
        ),
        (
            Arc::new(media_fields[1].clone()),
            Arc::new(StringArray::from(vec![Some(color_transfer)])) as ArrayRef,
        ),
    ]));
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("media", ArrowDataType::Struct(media_fields.into()), true),
    ]));
    RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![id])), media]).unwrap()
}

async fn commit(table: &Table, batch: &RecordBatch) {
    let write_builder = table.new_write_builder();
    let mut writer = write_builder.new_write().unwrap();
    writer.write_arrow_batch(batch).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    TableCommit::new(table.clone(), "nested-evo".to_string())
        .commit(messages)
        .await
        .unwrap();
}

#[tokio::test]
async fn java_string_and_timestamp_casts_preserve_old_values_across_parquet_files() {
    use arrow_array::{BinaryArray, TimestampSecondArray};
    use paimon::spec::{Datum, PredicateBuilder, VarBinaryType};

    let tmp = tempfile::tempdir().unwrap();
    let mut options = Options::new();
    options.set("warehouse", format!("file://{}", tmp.path().display()));
    let catalog = FileSystemCatalog::new(options).unwrap();
    catalog
        .create_database("db", false, Default::default())
        .await
        .unwrap();
    let id = Identifier::new("db", "mixed_casts");
    let bytes = DataType::VarBinary(VarBinaryType::new(VarBinaryType::MAX_LENGTH).unwrap());
    let schema = Schema::builder()
        .column(
            "v",
            DataType::Row(RowType::new(vec![DataField::new(1, "n".into(), bytes)])),
        )
        .column("clock", DataType::Time(TimeType::new(3).unwrap()))
        .option("file.format", "parquet")
        .build()
        .unwrap();
    catalog.create_table(&id, schema, false).await.unwrap();
    let original = catalog.get_table(&id).await.unwrap();
    let v = StructArray::from(vec![(
        Arc::new(ArrowField::new("n", ArrowDataType::Binary, true)),
        Arc::new(BinaryArray::from(vec![&[0xff, b'a'][..]])) as ArrayRef,
    )]);
    let old = RecordBatch::try_from_iter([
        ("v", Arc::new(v) as ArrayRef),
        (
            "clock",
            Arc::new(Time32MillisecondArray::from(vec![45_296_123])) as ArrayRef,
        ),
    ])
    .unwrap();
    commit(&original, &old).await;

    catalog
        .alter_table(
            &id,
            vec![
                SchemaChange::update_column_type(
                    "v".into(),
                    DataType::VarChar(VarCharType::string_type()),
                ),
                SchemaChange::update_column_type(
                    "clock".into(),
                    DataType::Timestamp(TimestampType::new(0).unwrap()),
                ),
            ],
            false,
        )
        .await
        .unwrap();
    let latest = catalog.get_table(&id).await.unwrap();
    let new = RecordBatch::try_new(
        paimon::arrow::build_target_arrow_schema(latest.schema().fields()).unwrap(),
        vec![
            Arc::new(StringArray::from(vec!["new"])),
            Arc::new(TimestampSecondArray::from(vec![7])),
        ],
    )
    .unwrap();
    commit(&latest, &new).await;

    let reader = latest.new_read_builder();
    let plan = reader.new_scan().plan().await.unwrap();
    let batches: Vec<RecordBatch> = reader
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let expected_schema =
        paimon::arrow::build_target_arrow_schema(latest.schema().fields()).unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        assert_eq!(batch.schema(), expected_schema);
        let rendered = batch.column(0).as_string::<i32>();
        let clock = batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampSecondArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push((clock.value(i), rendered.value(i)));
        }
    }
    rows.sort_unstable();
    // The Java Arrow writer exposes both the evolved TIME and new values in seconds.
    assert_eq!(rows, [(7, "new"), (45_296, "{�a}")]);

    // A predicate on the evolved column must see the same seconds,
    // even when only the string is projected.
    let predicates = PredicateBuilder::new(latest.schema().fields());
    for (millis, count) in [(45_296_000, 1), (45_297_000, 0)] {
        let mut reader = latest.new_read_builder();
        reader
            .with_filter(
                predicates
                    .equal("clock", Datum::Timestamp { millis, nanos: 0 })
                    .unwrap(),
            )
            .with_projection(&["v"])
            .unwrap();
        let plan = reader.new_scan().plan().await.unwrap();
        let filtered = reader
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            filtered.iter().map(RecordBatch::num_rows).sum::<usize>(),
            count,
            "millis={millis}"
        );
    }
}

#[tokio::test]
async fn nested_alter_checks_casts_before_commit_and_reads_old_parquet() {
    let tmp = tempfile::tempdir().unwrap();
    let mut options = Options::new();
    options.set("warehouse", format!("file://{}", tmp.path().display()));
    let catalog = FileSystemCatalog::new(options).unwrap();
    catalog
        .create_database("db", false, Default::default())
        .await
        .unwrap();
    let id = Identifier::new("db", "nested_casts");
    let string = DataType::VarChar(VarCharType::string_type());
    let timestamp = DataType::Timestamp(TimestampType::new(3).unwrap());
    let variant = DataType::Variant(VariantType::new());
    let v = RowType::new(vec![
        DataField::new(1, "ts".into(), timestamp),
        DataField::new(2, "clock".into(), string.clone()),
    ]);
    let payload = RowType::new(vec![DataField::new(4, "data".into(), variant)]);
    let schema = Schema::builder()
        .column("v", DataType::Row(v))
        .column("payload", DataType::Row(payload))
        .option("file.format", "parquet")
        .build()
        .unwrap();
    catalog.create_table(&id, schema, false).await.unwrap();
    let table = catalog.get_table(&id).await.unwrap();
    let child = |name: &str, array: ArrayRef| {
        (
            Arc::new(ArrowField::new(name, array.data_type().clone(), true)),
            array,
        )
    };
    let v = StructArray::from(vec![
        child(
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![12_345])),
        ),
        child("clock", Arc::new(StringArray::from(vec!["12:34:56"]))),
    ]);
    // The ROW is present, but its VARIANT child has no value to convert.
    let payload = StructArray::from(vec![child(
        "data",
        new_null_array(&variant_arrow_type(), 1),
    )]);
    let batch = RecordBatch::try_from_iter([
        ("v", Arc::new(v) as ArrayRef),
        ("payload", Arc::new(payload) as ArrayRef),
    ])
    .unwrap();
    commit(&table, &batch).await;

    let change = |name: &str, new_data_type| SchemaChange::UpdateColumnType {
        field_names: vec!["v".into(), name.into()],
        new_data_type,
        keep_nullability: false,
    };
    let rejected = vec![
        SchemaChange::update_column_comment("v".into(), "uncommitted".into()),
        change("ts", DataType::Double(DoubleType::new())),
    ];
    assert!(matches!(
        catalog.alter_table(&id, rejected, false).await,
        Err(paimon::Error::Unsupported { message }) if message.contains("v.ts")
    ));
    let unchanged = catalog.get_table(&id).await.unwrap();
    assert_eq!(unchanged.schema().id(), 0);
    assert_eq!(unchanged.schema().fields(), table.schema().fields());

    let changes = vec![
        change("ts", DataType::Int(IntType::new())),
        change("clock", DataType::Time(TimeType::new(0).unwrap())),
        SchemaChange::update_column_type("payload".into(), string),
    ];
    catalog.alter_table(&id, changes, false).await.unwrap();
    let latest = catalog.get_table(&id).await.unwrap();
    assert_eq!(latest.schema().id(), 1);
    let builder = latest.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let stream = builder.new_read().unwrap().to_arrow(plan.splits()).unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let row = batches[0].column(0).as_struct();
    assert_eq!(
        row.column(0).as_primitive::<Int32Type>(),
        &Int32Array::from(vec![12])
    );
    assert_eq!(
        row.column(1).as_primitive::<Time32MillisecondType>(),
        &Time32MillisecondArray::from(vec![45_296_000])
    );
    assert_eq!(
        batches[0].column(1).as_string::<i32>(),
        &StringArray::from(vec!["{null}"])
    );
}

#[tokio::test]
async fn added_nested_field_reads_as_null_in_older_files() {
    let tmp = tempfile::tempdir().unwrap();
    let location = format!("file://{}", tmp.path().display());
    let file_io = FileIOBuilder::new("file").build().unwrap();
    for dir in ["schema", "snapshot", "manifest"] {
        file_io.mkdirs(&format!("{location}/{dir}")).await.unwrap();
    }

    // Snapshot 1 under schema-0: `media` has only `codec`.
    write_schema(&file_io, &location, schema_v0()).await;
    let table_v0 = open_table(&file_io, &location).await;
    assert_eq!(table_v0.schema().id(), 0);
    commit(&table_v0, &batch_v0(1, "h264")).await;

    // ALTER TABLE ... ADD COLUMN media.color_transfer -> schema-1, then a second
    // snapshot whose file carries the wider struct.
    write_schema(&file_io, &location, schema_v1()).await;
    let table_v1 = open_table(&file_io, &location).await;
    assert_eq!(table_v1.schema().id(), 1);
    commit(&table_v1, &batch_v1(2, "h265", "bt709")).await;

    // Full read across both files.
    let read_builder = table_v1.new_read_builder();
    let scan = read_builder.new_scan();
    let plan = scan.plan().await.unwrap();
    let read = read_builder.new_read().unwrap();
    let stream = read.to_arrow(plan.splits()).unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();

    let mut rows: Vec<(i32, String, Option<String>)> = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(batch.schema().index_of("id").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .clone();
        let media = batch
            .column(batch.schema().index_of("media").unwrap())
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .clone();
        let codec = media
            .column_by_name("codec")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone();
        let color = media
            .column_by_name("color_transfer")
            .expect("color_transfer must be present in the read output")
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone();
        for i in 0..batch.num_rows() {
            rows.push((
                ids.value(i),
                codec.value(i).to_string(),
                if color.is_null(i) {
                    None
                } else {
                    Some(color.value(i).to_string())
                },
            ));
        }
    }
    rows.sort_by_key(|r| r.0);

    assert_eq!(
        rows,
        vec![
            (1, "h264".to_string(), None),
            (2, "h265".to_string(), Some("bt709".to_string())),
        ]
    );
}
