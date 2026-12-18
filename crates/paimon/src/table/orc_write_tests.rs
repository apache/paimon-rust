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
    DataType, DecimalType, IntType, LocalZonedTimestampType, Schema, TableSchema, TimestampType,
};
use arrow_array::{
    Array, ArrayRef, Int32Array, RecordBatch, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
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
