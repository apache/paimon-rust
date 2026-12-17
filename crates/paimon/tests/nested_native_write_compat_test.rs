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

use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Int32Array, ListArray, MapArray,
    RecordBatch, StringArray, StructArray,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use common::incremental_helpers::{memory_table, persist_table_schema, setup_dirs};
use futures::TryStreamExt;
use paimon::spec::{
    ArrayType, BinaryType, DataField, DataType, IntType, MapType, RowType, Schema, TableSchema,
    VarCharType,
};
use std::sync::Arc;

fn input_batch() -> RecordBatch {
    // PyArrow names list children `item`; the Paimon table schema names them
    // `element`. The nested ROW exercises the same normalization recursively.
    let item = Arc::new(ArrowField::new("item", ArrowDataType::Int32, true));
    let item_type = ArrowDataType::List(item.clone());
    let ids: ArrayRef = Arc::new(Int32Array::from(vec![2, 1]));
    let items: ArrayRef = Arc::new(ListArray::new(
        item.clone(),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 3])),
        Arc::new(Int32Array::from(vec![20, 21, 10])),
        None,
    ));
    let tags: ArrayRef = Arc::new(ListArray::new(
        item,
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 3])),
        Arc::new(Int32Array::from(vec![200, 100, 101])),
        None,
    ));
    let tags_field = Arc::new(ArrowField::new("tags", item_type.clone(), true));
    let payload: ArrayRef = Arc::new(StructArray::from(vec![(tags_field.clone(), tags)]));
    let raw: ArrayRef = Arc::new(
        FixedSizeBinaryArray::try_from_iter([b"two!".as_slice(), b"one!".as_slice()].into_iter())
            .unwrap(),
    );
    let map_values: ArrayRef = Arc::new(ListArray::new(
        Arc::new(ArrowField::new("item", ArrowDataType::Int32, true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 3])),
        Arc::new(Int32Array::from(vec![200, 100, 101])),
        None,
    ));
    let map_entries = StructArray::try_new(
        vec![
            Arc::new(ArrowField::new("key", ArrowDataType::Utf8, false)),
            Arc::new(ArrowField::new("value", item_type.clone(), true)),
        ]
        .into(),
        vec![Arc::new(StringArray::from(vec!["two", "one"])), map_values],
        None,
    )
    .unwrap();
    let map_entries_field = Arc::new(ArrowField::new(
        "entries",
        map_entries.data_type().clone(),
        false,
    ));
    let attributes: ArrayRef = Arc::new(
        MapArray::try_new(
            map_entries_field.clone(),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 2])),
            map_entries,
            None,
            false,
        )
        .unwrap(),
    );

    RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, true),
            ArrowField::new("items", item_type, true),
            ArrowField::new(
                "payload",
                ArrowDataType::Struct(vec![tags_field].into()),
                true,
            ),
            ArrowField::new("raw", ArrowDataType::FixedSizeBinary(4), true),
            ArrowField::new(
                "attributes",
                ArrowDataType::Map(map_entries_field, false),
                true,
            ),
        ])),
        vec![ids, items, payload, raw, attributes],
    )
    .unwrap()
}

async fn check_nested_write(primary_key: bool) {
    let path = if primary_key {
        "memory:/nested_native_compat/pk"
    } else {
        "memory:/nested_native_compat/append"
    };
    let mut schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "items",
            DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
        )
        .column(
            "payload",
            DataType::Row(RowType::new(vec![DataField::new(
                3,
                "tags".into(),
                DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
            )])),
        )
        .column("raw", DataType::Binary(BinaryType::new(4).unwrap()))
        .column(
            "attributes",
            DataType::Map(MapType::new(
                DataType::VarChar(VarCharType::string_type()),
                DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
            )),
        )
        .option("bucket", "1");
    if primary_key {
        schema = schema.primary_key(["id"]);
    } else {
        schema = schema.option("bucket-key", "id");
    }
    let (io, table) = memory_table(path, TableSchema::new(0, &schema.build().unwrap()));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;

    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&input_batch()).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();

    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let batches: Vec<RecordBatch> = table
        .new_read_builder()
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let items = batch
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let payload = batch
            .column(2)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let raw = batch
            .column(3)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let attributes = batch.column(4).as_any().downcast_ref::<MapArray>().unwrap();
        let attribute_values = attributes
            .entries()
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let ArrowDataType::List(attribute_item) = attribute_values.data_type() else {
            unreachable!()
        };
        assert_eq!(attribute_item.name(), "element");
        let ArrowDataType::List(item_field) = items.data_type() else {
            unreachable!()
        };
        assert_eq!(item_field.name(), "element");
        let tags = payload
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let ArrowDataType::List(tag_field) = tags.data_type() else {
            unreachable!()
        };
        assert_eq!(tag_field.name(), "element");
        for row in 0..batch.num_rows() {
            match ids.value(row) {
                1 => {
                    assert_eq!(items.value(row).len(), 1);
                    assert_eq!(tags.value(row).len(), 2);
                    assert_eq!(raw.value(row), b"one!");
                    assert_eq!(attributes.value_length(row), 1);
                }
                2 => {
                    assert_eq!(items.value(row).len(), 2);
                    assert_eq!(tags.value(row).len(), 1);
                    assert_eq!(raw.value(row), b"two!");
                    assert_eq!(attributes.value_length(row), 1);
                }
                id => panic!("unexpected id {id}"),
            }
        }
    }
}

#[tokio::test]
async fn row_files_keep_java_defaults_with_null_children() {
    use common::incremental_helpers::write_batch;
    let int = DataType::Int(IntType::new());
    let required = int.copy_with_nullable(false).unwrap();
    let map = DataType::Map(MapType::new(int.clone(), int.clone()));
    let schema = Schema::builder()
        .field(
            DataField::new(0, "m".into(), map.clone())
                .with_default_value(Some("{1 -> null}".into())),
        )
        .field(
            DataField::new(
                1,
                "a".into(),
                DataType::Array(ArrayType::new(required.clone())),
            )
            .with_default_value(Some("[1,null]".into())),
        )
        .field(
            DataField::new(
                2,
                "r".into(),
                DataType::Row(RowType::new(vec![DataField::new(3, "n".into(), required)])),
            )
            .with_default_value(Some("{}".into())),
        )
        .field(DataField::new(4, "missing".into(), map).with_default_value(Some("NULL".into())))
        .option("file.format", "row")
        .build()
        .unwrap();
    let table_schema = TableSchema::new(0, &schema);
    let json = serde_json::to_value(&table_schema).unwrap();
    assert_eq!(
        json["fields"],
        serde_json::to_value(schema.fields()).unwrap()
    );
    let restored: TableSchema = serde_json::from_value(json).unwrap();
    assert_eq!(restored.fields(), schema.fields());
    let (io, table) = memory_table("memory:/row_default_nulls", restored);
    setup_dirs(&io, table.location()).await;
    persist_table_schema(&io, table.location(), table.schema()).await;
    let declared = paimon::arrow::build_target_arrow_schema(table.schema().fields()).unwrap();
    // Supply a non-null second row in the ordinary declared layout.
    let columns = table
        .schema()
        .fields()
        .iter()
        .zip(["{3 -> 9}", "[5]", "{8}", "NULL"])
        .map(|(field, text)| {
            let explicit = field.clone().with_default_value(Some(text.into()));
            let supplied = paimon::table::column_default_value(&explicit)
                .unwrap()
                .unwrap();
            let missing = arrow_array::new_null_array(supplied.data_type(), 1);
            arrow_select::concat::concat(&[missing.as_ref(), supplied.as_ref()]).unwrap()
        })
        .collect();
    let input = RecordBatch::try_new(declared, columns).unwrap();
    write_batch(&table, &input).await;
    let read = table.new_read_builder();
    let plan = read.new_scan().plan().await.unwrap();
    let output: Vec<RecordBatch> = read
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(output.len(), 1);
    let batch = &output[0];
    assert_eq!(batch.num_rows(), 2);
    let m = batch.column(0).as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(m.value_offsets(), &[0, 1, 2]);
    assert_eq!(m.keys().as_ref(), &Int32Array::from(vec![1, 3]));
    assert_eq!(m.values().as_ref(), &Int32Array::from(vec![None, Some(9)]));
    let a = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(
        a.values().as_ref(),
        &Int32Array::from(vec![Some(1), None, Some(5)])
    );
    let r = batch
        .column(2)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(r.null_count(), 0);
    assert_eq!(r.column(0).as_ref(), &Int32Array::from(vec![None, Some(8)]));
    assert!(matches!(
        batch.column(3).data_type(),
        ArrowDataType::Map(..)
    ));
    assert_eq!(batch.column(3).null_count(), 2);
    write_batch(&table, batch).await;
    // Java checks top-level nullability and preserves nested .row NULLs
    // even when the caller supplies a value different from the default.
    let mut columns = batch.columns().to_vec();
    let ArrowDataType::List(child) = a.data_type() else {
        unreachable!()
    };
    columns[1] = Arc::new(ListArray::new(
        child.clone(),
        a.offsets().clone(),
        Arc::new(Int32Array::from(vec![Some(9), None, Some(5)])),
        None,
    ));
    let explicit = RecordBatch::try_new(batch.schema(), columns).unwrap();
    write_batch(&table, &explicit).await;
}

#[tokio::test]
async fn explicit_maps_do_not_materialize_a_default_with_a_null_key() {
    for format in ["parquet", "row"] {
        check_explicit_map(format).await;
    }
}

async fn check_explicit_map(format: &str) {
    use common::incremental_helpers::write_batch;
    let int = DataType::Int(IntType::new());
    let field = DataField::new(0, "m".into(), DataType::Map(MapType::new(int.clone(), int)))
        .with_default_value(Some("{null -> 7}".into()));
    let schema = Schema::builder()
        .field(field.clone())
        .option("file.format", format)
        .option("bucket", "-1")
        .option("write-only", "false")
        .option("compaction.min.file-num", "2")
        .build()
        .unwrap();
    let (io, table) = memory_table("memory:/explicit_map", TableSchema::new(0, &schema));
    setup_dirs(&io, table.location()).await;
    persist_table_schema(&io, table.location(), table.schema()).await;
    let declared = paimon::arrow::build_target_arrow_schema(table.schema().fields()).unwrap();
    let explicit =
        paimon::table::column_default_value(&field.with_default_value(Some("{3 -> 9}".into())))
            .unwrap()
            .unwrap();
    let missing = arrow_array::new_null_array(explicit.data_type(), 1);
    let invalid = RecordBatch::try_new(declared.clone(), vec![missing]).unwrap();
    let mut writer = table.new_write_builder().new_write().unwrap();
    let err = writer.write_arrow_batch(&invalid).await.unwrap_err();
    assert!(err.to_string().contains("null MAP key"), "{err}");
    writer.close().await;
    let input = RecordBatch::try_new(declared, vec![explicit]).unwrap();
    write_batch(&table, &input).await;
    for count in [1, 2] {
        let read = table.new_read_builder();
        let plan = read.new_scan().plan().await.unwrap();
        let output: Vec<RecordBatch> = read
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(output.len(), 1);
        let batch = &output[0];
        assert_eq!(batch.num_rows(), count);
        assert_eq!(
            batch.column(0).slice(0, 1).to_data(),
            input.column(0).to_data()
        );
        if count == 1 {
            write_batch(&table, batch).await;
        }
    }
}

#[tokio::test]
async fn append_accepts_pyarrow_list_alias_and_fixed_binary() {
    check_nested_write(false).await;
}

#[tokio::test]
async fn primary_key_accepts_pyarrow_list_alias_and_fixed_binary() {
    check_nested_write(true).await;
}
