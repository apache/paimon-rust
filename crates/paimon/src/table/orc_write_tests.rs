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

use super::table_write::tests::{make_batch, test_file_io};
use super::Table;
use crate::catalog::Identifier;
use crate::spec::{
    ArrayType, CharType, DataField, DataType, DecimalType, FloatType, IntType,
    LocalZonedTimestampType, MapType, RowType, Schema, TableSchema, TimestampType, VarCharType,
    VariantType, VectorType,
};
use arrow_array::{
    Array, ArrayRef, Int32Array, ListArray, MapArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::DataType as ArrowType;
use futures::TryStreamExt;
use std::sync::Arc;

fn table(schema: Schema) -> Table {
    Table::new(
        test_file_io(),
        Identifier::new("default", "orc_writes"),
        "memory:/orc_writes".into(),
        TableSchema::new(0, &schema),
        None,
    )
}

async fn read(table: &Table) -> RecordBatch {
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let mut batches = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    batches.remove(0)
}

async fn write_and_commit(table: &Table, batch: &RecordBatch) -> bytes::Bytes {
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(batch).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    let file = &messages[0].new_files[0];
    let path = format!("{}/bucket-0/{}", table.location(), file.file_name);
    builder.new_commit().commit(messages).await.unwrap();
    table
        .file_io()
        .new_input(&path)
        .unwrap()
        .read()
        .await
        .unwrap()
}

#[tokio::test]
async fn orc_nested_timestamp_units_preserve_wide_values_and_nulls() {
    // The top level has no timestamp. Both the map value and the struct
    // field must be decoded without narrowing to epoch nanoseconds.
    let dates = DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
        DataField::new(
            2,
            "ts".into(),
            DataType::Timestamp(TimestampType::new(3).unwrap()),
        ),
    ]))));
    let instants = DataType::Map(MapType::new(
        DataType::Int(IntType::new()),
        DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(6).unwrap()),
    ));
    let table = table(
        Schema::builder()
            .column("dates", dates)
            .column("instants", instants)
            .option("file.format", "orc")
            .option("orc.timestamp-ltz.legacy.type", "false")
            .build()
            .unwrap(),
    );
    let schema = crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap();
    let ArrowType::List(element) = schema.field(0).data_type() else {
        unreachable!()
    };
    let ArrowType::Struct(fields) = element.data_type() else {
        unreachable!()
    };
    let rows = StructArray::new(
        fields.clone(),
        vec![Arc::new(TimestampMillisecondArray::from(vec![
            Some(253_402_300_799_999),
            None,
            Some(-62_135_596_800_000),
        ]))],
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let dates = ListArray::new(
        element.clone(),
        OffsetBuffer::new(vec![0, 2, 2, 3].into()),
        Arc::new(rows),
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let ArrowType::Map(entries, _) = schema.field(1).data_type() else {
        unreachable!()
    };
    let ArrowType::Struct(fields) = entries.data_type() else {
        unreachable!()
    };
    let kv = StructArray::new(
        fields.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(253_402_300_799_999_999), None])
                    .with_timezone("UTC"),
            ),
        ],
        None,
    );
    let instants = MapArray::new(
        entries.clone(),
        OffsetBuffer::new(vec![0, 1, 1, 2].into()),
        kv,
        None,
        false,
    );
    let batch = RecordBatch::try_new(schema, vec![Arc::new(dates), Arc::new(instants)]).unwrap();
    write_and_commit(&table, &batch).await;
    assert_eq!(read(&table).await.columns(), batch.columns());
}

#[tokio::test]
async fn orc_bounded_strings_use_java_character_widths() {
    for codec in ["none", "lzo"] {
        let table = table(
            Schema::builder()
                .column("code", DataType::Char(CharType::new(3).unwrap()))
                .column(
                    "words",
                    DataType::Array(ArrayType::new(DataType::VarChar(
                        VarCharType::new(2).unwrap(),
                    ))),
                )
                .option("file.format", "orc")
                .option("file.compression", codec)
                .build()
                .unwrap(),
        );
        let schema = crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap();
        let ArrowType::List(element) = schema.field(1).data_type() else {
            unreachable!()
        };
        let words = ListArray::new(
            element.clone(),
            OffsetBuffer::new(vec![0, 2, 3].into()),
            Arc::new(StringArray::from(vec![Some("北🙂京"), None, Some("x y")])),
            None,
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["文", "abcd"])),
                Arc::new(words),
            ],
        )
        .unwrap();
        let file = write_and_commit(&table, &batch).await;
        let reader = orc_rust::ArrowReaderBuilder::try_new(file).unwrap();
        use orc_rust::schema::DataType as OrcType;
        let columns = reader.file_metadata().root_data_type().children();
        assert!(matches!(
            columns[0].data_type(),
            OrcType::Char { max_length: 3, .. }
        ));
        assert!(matches!(
            columns[1].data_type(),
            OrcType::List { child, .. } if matches!(child.as_ref(), OrcType::Varchar { max_length: 2, .. })
        ));
        let physical = reader.build().next().unwrap().unwrap();
        assert_eq!(
            physical.column(0).as_ref(),
            &StringArray::from(vec!["文  ", "abc"])
        );
        let result = read(&table).await;
        assert_eq!(
            result.column(0).as_ref(),
            &StringArray::from(vec!["文", "abc"])
        );
        let words = result
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(
            words.values().as_ref(),
            &StringArray::from(vec![Some("北🙂"), None, Some("x ")])
        );
    }
}

#[test]
fn orc_rejects_incompatible_logical_types_before_opening_files() {
    for ty in [
        DataType::Decimal(crate::spec::DecimalType::new(39, 0).unwrap()),
        DataType::Array(ArrayType::new(DataType::Decimal(
            crate::spec::DecimalType::new(76, 38).unwrap(),
        ))),
        DataType::Vector(VectorType::try_new(true, 2, DataType::Float(FloatType::new())).unwrap()),
        DataType::Variant(VariantType::new()),
        DataType::Geometry(crate::spec::GeometryType::default()),
        DataType::Geography(crate::spec::GeographyType::default()),
        DataType::Array(ArrayType::new(DataType::Variant(VariantType::new()))),
        DataType::Row(RowType::new(vec![])),
        DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![])))),
    ] {
        // Dynamic overrides must still be checked by the writer after schema validation.
        let table = table(Schema::builder().column("x", ty.clone()).build().unwrap())
            .copy_with_options([("file.format".into(), "orc".into())].into());
        let error = table
            .new_write_builder()
            .new_write()
            .err()
            .unwrap_or_else(|| panic!("accepted {ty}"));
        assert!(matches!(error, crate::Error::Unsupported { .. }), "{error}");
    }
    let table = table(
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("v", DataType::Variant(VariantType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("changelog-producer", "input")
            .option("changelog-file.format", "orc")
            .build()
            .unwrap(),
    );
    let builder = table.new_write_builder();
    assert!(matches!(
        builder.new_write(),
        Err(crate::Error::Unsupported { .. })
    ));
    builder.with_overwrite().new_write().unwrap();
}

#[tokio::test]
async fn orc_changelog_does_not_change_parquet_primary_keys() {
    let table = table(
        Schema::builder()
            .column("code", DataType::VarChar(VarCharType::new(2).unwrap()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["code"])
            .option("bucket", "1")
            .option("file.format", "parquet")
            .option("changelog-producer", "input")
            .option("changelog-file.format", "orc")
            .build()
            .unwrap(),
    );
    let batch = RecordBatch::try_new(
        crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
        vec![
            Arc::new(StringArray::from(vec!["abc", "abd"])),
            Arc::new(Int32Array::from(vec![1, 2])),
        ],
    )
    .unwrap();
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    let message = &messages[0];
    // Only the ORC encoder applies VARCHAR(2). Both keys must survive KV deduplication.
    assert_eq!(message.new_files[0].row_count, 2);
    let log = &message.new_changelog_files[0];
    let path = format!("{}/bucket-0/{}", table.location(), log.file_name);
    let bytes = table
        .file_io()
        .new_input(&path)
        .unwrap()
        .read()
        .await
        .unwrap();
    let changelog = orc_rust::ArrowReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(
        changelog.column_by_name("code").unwrap().as_ref(),
        &StringArray::from(vec!["ab", "ab"])
    );
    builder.new_commit().commit(messages).await.unwrap();
    assert_eq!(read(&table).await.columns(), batch.columns());
}

#[tokio::test]
async fn orc_invalid_timestamp_remains_data_invalid() {
    for codec in ["none", "lzo"] {
        let table = table(
            Schema::builder()
                .column("ts", DataType::Timestamp(TimestampType::new(3).unwrap()))
                .option("file.format", "orc")
                .option("file.compression", codec)
                .build()
                .unwrap(),
        );
        let batch = RecordBatch::try_from_iter([(
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![-1])) as ArrayRef,
        )])
        .unwrap();
        let mut writer = table.new_write_builder().new_write().unwrap();
        let error = match writer.write_arrow_batch(&batch).await {
            Err(e) => e,
            Ok(()) => writer.prepare_commit().await.unwrap_err(),
        };
        assert!(matches!(error, crate::Error::DataInvalid { .. }), "{error}");
    }
}

#[tokio::test]
async fn orc_append_validates_only_the_selected_columns() {
    let table = table(
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "amount",
                DataType::Decimal(DecimalType::new(10, 2).unwrap()),
            )
            .option("file.format", "orc")
            .option("file.compression", "none")
            .build()
            .unwrap(),
    );
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.with_write_type(vec!["id".into()]).unwrap();
    let ids: ArrayRef = Arc::new(Int32Array::from(vec![42]));
    let batch = RecordBatch::try_from_iter([("id", ids.clone())]).unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();
    let result = read(&table).await;
    assert_eq!(result.column(0), &ids);
    assert!(result.column(1).is_null(0));
}

#[tokio::test]
async fn orc_time_uses_java_integer_milliseconds() {
    use crate::spec::TimeType;
    use arrow_array::Time32MillisecondArray;

    let table = table(
        Schema::builder()
            .column("clock", DataType::Time(TimeType::new(3).unwrap()))
            .option("file.format", "orc")
            .build()
            .unwrap(),
    );
    let times = Time32MillisecondArray::from(vec![Some(0), None, Some(86_399_999)]);
    let batch = RecordBatch::try_from_iter([("clock", Arc::new(times) as ArrayRef)]).unwrap();
    let bytes = write_and_commit(&table, &batch).await;
    let physical = orc_rust::ArrowReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(physical.column(0).data_type(), &ArrowType::Int32);
    assert_eq!(read(&table).await.column(0), batch.column(0));
}

#[tokio::test]
async fn orc_timestamp_units_round_trip_in_one_file() {
    let table = table(
        Schema::builder()
            .column("sec", DataType::Timestamp(TimestampType::new(0).unwrap()))
            .column("ms", DataType::Timestamp(TimestampType::new(3).unwrap()))
            .column("us", DataType::Timestamp(TimestampType::new(6).unwrap()))
            .column("ns", DataType::Timestamp(TimestampType::new(9).unwrap()))
            .column(
                "ltz",
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
            )
            .option("file.format", "orc")
            .option("orc.timestamp-ltz.legacy.type", "false")
            .build()
            .unwrap(),
    );
    // Years 0001 and 9999 exceed Arrow's nanosecond range. The ns column
    // must still preserve sub-microsecond precision in the same stripe.
    let batch = RecordBatch::try_from_iter([
        (
            "sec",
            Arc::new(TimestampSecondArray::from(vec![
                -62_135_596_800,
                253_402_300_799,
            ])) as ArrayRef,
        ),
        (
            "ms",
            Arc::new(TimestampMillisecondArray::from(vec![
                None,
                Some(253_402_300_799_999),
            ])),
        ),
        (
            "us",
            Arc::new(TimestampMicrosecondArray::from(vec![
                -62_135_596_800_000_000,
                253_402_300_799_999_999,
            ])),
        ),
        (
            "ns",
            Arc::new(TimestampNanosecondArray::from(vec![
                1,
                1_660_000_000_123_456_789,
            ])),
        ),
        (
            "ltz",
            Arc::new(
                TimestampMillisecondArray::from(vec![0, 253_402_300_799_999]).with_timezone("UTC"),
            ),
        ),
    ])
    .unwrap();
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();
    assert_eq!(read(&table).await.columns(), batch.columns());
}

#[test]
fn orc_ltz_requires_explicit_instant_semantics() {
    for legacy in [None, Some("true"), Some("false")] {
        let mut schema = Schema::builder()
            .column(
                "ts",
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
            )
            .option("file.format", "orc");
        if let Some(value) = legacy {
            schema = schema.option("orc.timestamp-ltz.legacy.type", value);
        }
        let table = table(schema.build().unwrap());
        let result = table.new_write_builder().new_write();
        if legacy == Some("false") {
            result.unwrap();
        } else {
            let error = result.err().unwrap();
            assert!(matches!(error, crate::Error::Unsupported { .. }));
            assert!(error.to_string().contains("orc.timestamp-ltz.legacy.type"));
        }
    }
}

#[tokio::test]
async fn orc_codec_override_reaches_data_and_input_changelog() {
    let table = table(
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("file.format", "orc")
            .option("changelog-producer", "input")
            .option("changelog-file.compression", "lzo")
            .option("orc.compress", "zlib")
            .option("file.compression.zstd-level", "9")
            .build()
            .unwrap(),
    );
    let mut writer = table.new_write_builder().new_write().unwrap();
    writer
        .write_arrow_batch(&make_batch(vec![1], vec![2]))
        .await
        .unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    let message = &messages[0];
    for file in [&message.new_files[0], &message.new_changelog_files[0]] {
        let path = format!("{}/bucket-0/{}", table.location(), file.file_name);
        let mut bytes = table
            .file_io()
            .new_input(&path)
            .unwrap()
            .read()
            .await
            .unwrap();
        let metadata = orc_rust::reader::metadata::read_metadata(&mut bytes).unwrap();
        assert_eq!(
            metadata
                .compression()
                .unwrap()
                .compression_type()
                .to_string(),
            "Zlib"
        );
    }
}

#[test]
fn orc_rejects_unsupported_explicit_zstd_levels_before_write() {
    for key in ["file.compression.zstd-level", "orc.compression.zstd.level"] {
        let table = table(
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("file.format", "orc")
                .option(key, "9")
                .build()
                .unwrap(),
        );
        let error = table.new_write_builder().new_write().err().unwrap();
        assert!(matches!(error, crate::Error::Unsupported { .. }));
        assert!(error.to_string().contains(key), "{error}");
    }
}

#[tokio::test]
async fn orc_changelog_is_inactive_only_for_pending_buckets() {
    let table = table(
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "-2")
            .option("changelog-producer", "input")
            .option("changelog-file.format", "orc")
            .option("changelog-file.compression", "invalid-codec")
            .build()
            .unwrap(),
    );
    let mut writer = table.new_write_builder().new_write().unwrap();
    writer
        .write_arrow_batch(&make_batch(vec![1], vec![2]))
        .await
        .unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    assert_eq!(messages[0].bucket, crate::spec::POSTPONE_BUCKET);
    assert_eq!(messages[0].new_files.len(), 1);
    assert!(messages[0].new_changelog_files.is_empty());

    let fixed = table.new_postpone_fixed_bucket_write_builder().unwrap();
    let error = fixed.new_write().err().unwrap();
    assert!(error.to_string().contains("invalid-codec"), "{error}");
    fixed.with_overwrite().new_write().unwrap();
}
