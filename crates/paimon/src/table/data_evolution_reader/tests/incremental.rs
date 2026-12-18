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

use super::*;
use crate::table::IncrementalScanMode::Delta;
use BlobFixtureValue::{Null, Placeholder, Value};

// Scans start after snapshot 1, so its normal file cannot anchor the delta.
async fn table_with_updates(
    root: &Path,
    updates: impl FnOnce(&Path) -> Vec<Vec<DataFileMeta>>,
) -> Table {
    let bucket = root.join("bucket-0");
    for dir in ["bucket-0", "snapshot", "manifest"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    let schema = Schema::builder()
        .column(
            "id",
            DataType::Int(IntType::new())
                .copy_with_nullable(false)
                .unwrap(),
        )
        .column("payload", DataType::Blob(BlobType::new()))
        .column("v1", vector_float_type(2))
        .column("v2", vector_float_type(2))
        .column("v𠀀", vector_float_type(2))
        .column("vＡ", vector_float_type(2))
        .column("v3", vector_float_type(2))
        .column("regular", DataType::Int(IntType::new()))
        .option("data-evolution.enabled", "true")
        .option("row-tracking.enabled", "true")
        .option("vector.file.format", "parquet")
        .build()
        .unwrap();
    // Field IDs 1 and 17 share the same bucket in Java's default HashMap.
    let mut fields = schema.fields().to_vec();
    fields.push(DataField::new(
        17,
        "payload2".into(),
        DataType::Blob(BlobType::new()),
    ));
    let schema = TableSchema::new(0, &schema.copy(crate::spec::RowType::new(fields)).unwrap());
    let table = Table::new(
        FileIOBuilder::new("file").build().unwrap(),
        Identifier::new("default", "column_updates"),
        local_file_path(root),
        schema,
        None,
    );
    write_schema_file(&table, table.schema()).await;
    write_int_parquet_file(
        &bucket.join("base.parquet"),
        vec![("id", vec![0, 1, 2, 3])],
        None,
    );
    let mut base = data_file("base.parquet", 0, 4, 1, Some(vec!["id"]));
    base.first_row_id = None;
    let commits = std::iter::once(vec![base]).chain(updates(&bucket));
    for (i, mut files) in commits.enumerate() {
        for file in &mut files {
            file.file_source = Some(0);
            file.file_size = bucket.join(&file.file_name).metadata().unwrap().len() as i64;
        }
        TableCommit::new(table.clone(), format!("column-updates-{i}"))
            .commit(vec![CommitMessage::new(
                BinaryRowBuilder::new(0).build_serialized(),
                0,
                files,
            )])
            .await
            .unwrap();
    }
    table
}

fn vector(bucket: &Path, column: &str, sequence: i64) -> DataFileMeta {
    vector_segment(bucket, column, sequence, 0, 4)
}

fn normal_update(bucket: &Path, name: &str) -> DataFileMeta {
    write_int_parquet_file(
        &bucket.join(name),
        vec![("regular", vec![20, 21, 22, 23])],
        None,
    );
    data_file(name, 0, 4, 2, Some(vec!["regular"]))
}

fn vector_pair(bucket: &Path, sequence: i64, columns: [&str; 2], rows: usize) -> DataFileMeta {
    let name = format!("pair-{sequence}.vector.parquet");
    write_fixed_size_list_columns_parquet(
        &bucket.join(&name),
        &columns,
        2,
        &vec![Some(vec![1., 2.]); rows],
    );
    data_file(&name, 0, rows as i64, sequence, Some(columns.to_vec()))
}

fn vector_segment(
    bucket: &Path,
    column: &str,
    sequence: i64,
    first: i64,
    rows: usize,
) -> DataFileMeta {
    let name = format!("{column}-{sequence}-{first}.vector.parquet");
    write_fixed_size_list_parquet(
        &bucket.join(&name),
        column,
        2,
        &vec![Some(vec![1., 2.]); rows],
    );
    data_file(&name, first, rows as i64, sequence, Some(vec![column]))
}

fn vector_values(
    bucket: &Path,
    name: &str,
    column: &str,
    sequence: i64,
    first: i64,
    values: &[f32],
) -> DataFileMeta {
    let rows = values
        .iter()
        .map(|&v| Some(vec![v, 0.]))
        .collect::<Vec<_>>();
    write_fixed_size_list_parquet(&bucket.join(name), column, 2, &rows);
    data_file(name, first, rows.len() as i64, sequence, Some(vec![column]))
}

fn blob(bucket: &Path, sequence: i64, first: i64, values: &[BlobFixtureValue<'_>]) -> DataFileMeta {
    blob_column(bucket, "payload", sequence, first, values)
}

fn blob_column(
    bucket: &Path,
    column: &str,
    sequence: i64,
    first: i64,
    values: &[BlobFixtureValue<'_>],
) -> DataFileMeta {
    let name = format!("{column}-{sequence}-{first}.blob");
    write_blob_file_with_values(&bucket.join(&name), values);
    data_file(
        &name,
        first,
        values.len() as i64,
        sequence,
        Some(vec![column]),
    )
}

async fn combined(table: &Table, end: i64, columns: &[&str]) -> (Vec<DataSplit>, Vec<RecordBatch>) {
    combined_with_ranges(table, end, columns, None).await
}

async fn combined_with_ranges(
    table: &Table,
    end: i64,
    columns: &[&str],
    ranges: Option<Vec<RowRange>>,
) -> (Vec<DataSplit>, Vec<RecordBatch>) {
    let mut builder = table.new_read_builder();
    builder.with_projection(columns).unwrap();
    if let Some(ranges) = ranges {
        builder.with_row_ranges(ranges);
    }
    read_combined(&builder, end).await
}

async fn read_combined(
    builder: &crate::table::ReadBuilder<'_>,
    end: i64,
) -> (Vec<DataSplit>, Vec<RecordBatch>) {
    let splits = builder
        .new_incremental_scan(Delta, 1, end)
        .plan_combined_delta()
        .await
        .unwrap()
        .into_splits();
    let batches = builder
        .new_read()
        .unwrap()
        .to_arrow(&splits)
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    (splits, batches)
}

async fn read_batches(table: &Table, columns: &[&str], splits: &[DataSplit]) -> Vec<RecordBatch> {
    let mut builder = table.new_read_builder();
    builder.with_projection(columns).unwrap();
    builder
        .new_read()
        .unwrap()
        .to_arrow(splits)
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

#[tokio::test]
async fn batch_reads_dedicated_files_without_time_filters_or_streaming_flags() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector_segment(bucket, "v1", 3, 0, 2)],
            vec![blob(bucket, 4, 0, &[Value(b"A"), Value(b"B")])],
        ]
    })
    .await;
    for end in [2, 3, 4] {
        let columns = &["regular", "payload", "v1", "_ROW_ID", "_SEQUENCE_NUMBER"];
        let (splits, expected) = combined(&table, end, columns).await;
        let batch: Vec<_> = splits
            .iter()
            .map(|s| {
                DataSplitBuilder::new()
                    .with_snapshot(s.snapshot_id())
                    .with_partition(s.partition().clone())
                    .with_bucket(s.bucket())
                    .with_bucket_path(s.bucket_path().to_owned())
                    .with_total_buckets(1)
                    .with_data_files(s.data_files().to_vec())
                    .build()
                    .unwrap()
            })
            .collect();
        let rows = read_batches(&table, columns, &batch).await;
        assert!(!rows.is_empty());
        assert_eq!(rows, expected);
        assert!(rows
            .iter()
            .all(|b| b.column(0).null_count() == b.num_rows()));
    }
}

#[tokio::test]
async fn blob_preselection_keeps_projected_vector_tail_without_sequence() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector_values(
                bucket,
                "old.vector.parquet",
                "v1",
                2,
                0,
                &[10., 11., 12.],
            )],
            vec![vector_values(
                bucket,
                "new.vector.parquet",
                "v1",
                3,
                0,
                &[20., 21.],
            )],
            vec![blob(bucket, 4, 3, &[Value(b"D")])],
        ]
    })
    .await;
    // Dropping v1 during BLOB preselection would lose row 2 from the older file.
    let mut builder = table.new_read_builder();
    builder
        .with_projection(&["_ROW_ID", "v1", "payload"])
        .unwrap();
    let predicate = PredicateBuilder::new(&table.schema().fields_with_read_metadata())
        .greater_or_equal("_ROW_ID", Datum::Long(0))
        .unwrap();
    builder.with_filter(predicate.clone());
    let (splits, rows) = read_combined(&builder, 4).await;
    assert_eq!(splits.len(), 1);
    assert_eq!(collect_long_values(&rows, "_ROW_ID"), [0, 1, 2, 3]);
    assert_fixed_size_list(
        &rows,
        "v1",
        2,
        &[
            Some(vec![20., 0.]),
            Some(vec![21., 0.]),
            Some(vec![12., 0.]),
            None,
        ],
    );
    assert_eq!(
        collect_binary_values(&rows, "payload"),
        [None, None, None, Some(vec![b'D'])]
    );

    // A creation-time window can contain the same updates in a non-streaming
    // split. A DV for an excluded file leaves only None entries in the split.
    let files = splits[0].data_files();
    let window = DataSplitBuilder::new()
        .with_snapshot(4)
        .with_partition(BinaryRow::new(0))
        .with_bucket(0)
        .with_bucket_path(splits[0].bucket_path().into())
        .with_data_files(files.to_vec())
        .with_data_deletion_files(vec![None; files.len()])
        .build()
        .unwrap();
    let table = table.copy_with_options(HashMap::from([(
        "scan.file-creation-time-millis".into(),
        "1".into(),
    )]));
    let mut builder = table.new_read_builder();
    builder
        .with_projection(&["_ROW_ID", "v1", "payload"])
        .unwrap()
        .with_filter(predicate);
    let rows = builder
        .new_read()
        .unwrap()
        .to_arrow(&[window])
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_long_values(&rows, "_ROW_ID"), [0, 1, 2, 3]);
}

#[tokio::test]
async fn reversed_vector_write_order_changes_the_tracking_provider() {
    for reversed in [false, true] {
        let temp = tempdir().unwrap();
        let table = table_with_updates(temp.path(), |bucket| {
            let second = if reversed { ["v2", "v1"] } else { ["v1", "v2"] };
            vec![
                vec![vector_pair(bucket, 2, ["v1", "v2"], 4)],
                vec![vector_pair(bucket, 3, second, 4)],
                vec![vector(bucket, "v3", 4)],
            ]
        })
        .await;
        let columns = ["_ROW_ID", "_SEQUENCE_NUMBER"];
        let (_, rows) = combined(&table, 4, &columns).await;
        assert_eq!(
            collect_long_values(&rows, "_SEQUENCE_NUMBER"),
            [if reversed { 4 } else { 3 }; 4]
        );
        let mut builder = table.new_read_builder();
        let predicate = PredicateBuilder::new(&table.schema().fields_with_read_metadata())
            .equal("_SEQUENCE_NUMBER", Datum::Long(4))
            .unwrap();
        builder
            .with_projection(&columns)
            .unwrap()
            .with_filter(predicate);
        let (_, filtered) = read_combined(&builder, 4).await;
        let expected: &[i64] = if reversed { &[0, 1, 2, 3] } else { &[] };
        assert_eq!(collect_long_values(&filtered, "_ROW_ID"), expected);
    }
}

#[tokio::test]
async fn empty_projection_keeps_its_row_count_when_write_order_changes() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector_pair(bucket, 2, ["v1", "v2"], 4)],
            vec![vector_pair(bucket, 3, ["v2", "v1"], 2)],
        ]
    })
    .await;
    let (_, empty) = combined(&table, 3, &[]).await;
    assert_eq!(empty.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let (_, ids) = combined(&table, 3, &["_ROW_ID"]).await;
    assert_eq!(collect_long_values(&ids, "_ROW_ID"), [0, 1, 2, 3]);
}

#[tokio::test]
async fn projected_blob_shares_the_shorter_retained_vector_range() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector_segment(bucket, "v1", 3, 0, 2)],
            vec![blob(bucket, 4, 0, &[Value(b"A"), Value(b"B")])],
        ]
    })
    .await;
    let (_, payload) = combined(&table, 4, &["payload"]).await;
    assert_eq!(
        collect_binary_values(&payload, "payload"),
        b"AB".map(|v| Some(vec![v]))
    );
    for ranges in [None, Some(vec![RowRange::new(0, 3)])] {
        let (_, rows) = combined_with_ranges(
            &table,
            4,
            &["payload", "_ROW_ID", "_SEQUENCE_NUMBER"],
            ranges,
        )
        .await;
        assert_eq!(collect_long_values(&rows, "_ROW_ID"), [0, 1]);
        assert_eq!(collect_long_values(&rows, "_SEQUENCE_NUMBER"), [4, 4]);
    }
    let (_, both) = combined(&table, 4, &["v1", "payload", "_ROW_ID"]).await;
    assert_eq!(collect_long_values(&both, "_ROW_ID"), [0, 1]);
    // Projecting only v1 still reads its older tail.
    let (_, vectors) = combined(&table, 4, &["v1"]).await;
    assert_fixed_size_list(&vectors, "v1", 2, &vec![Some(vec![1., 2.]); 4]);
}

#[tokio::test]
async fn unprojected_longer_blob_keeps_the_sparse_fallback() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector_segment(bucket, "v1", 2, 0, 2)],
            vec![blob(bucket, 3, 0, &[Value(b"A"), Value(b"B")])],
            vec![blob_column(bucket, "payload2", 4, 0, &[Value(b"C"); 4])],
        ]
    })
    .await;
    let (_, rows) = combined(&table, 4, &["payload"]).await;
    assert_eq!(
        collect_binary_values(&rows, "payload"),
        [Some(vec![b'A']), Some(vec![b'B']), None, None]
    );
}

#[tokio::test]
async fn blob_limit_counts_only_the_rows_retained_by_the_merge() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector_segment(bucket, "v1", 2, 0, 3)],
            vec![vector_segment(bucket, "v1", 3, 0, 2)],
            vec![blob(bucket, 4, 0, &[Value(b"A"), Value(b"B")])],
            vec![blob(bucket, 5, 3, &[Value(b"D")])],
        ]
    })
    .await;
    for filtered in [false, true] {
        let table = table.copy_with_options(HashMap::from([(
            "source.split.target-size".into(),
            if filtered { "128 mb" } else { "1 b" }.into(),
        )]));
        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["_ROW_ID", "payload"])
            .unwrap()
            .with_limit(3);
        if filtered {
            let pred = PredicateBuilder::new(&table.schema().fields_with_read_metadata())
                .greater_or_equal("_ROW_ID", Datum::Long(0))
                .unwrap();
            builder.with_filter(pred);
        } else {
            builder.with_row_ranges(vec![RowRange::new(0, 3)]);
        }
        let (_, rows) = read_combined(&builder, 5).await;
        assert_eq!(collect_long_values(&rows, "_ROW_ID"), [0, 1, 3]);
    }
}

#[tokio::test]
async fn mixed_delta_limit_uses_the_longest_file_without_changing_the_range_union() {
    for (first, expected) in [(1, &[0, 1, 3][..]), (0, &[0, 1][..])] {
        let temp = tempdir().unwrap();
        let table = table_with_updates(temp.path(), |bucket| {
            vec![
                vec![vector_segment(bucket, "v1", 2, first, (3 - first) as usize)],
                vec![vector_segment(bucket, "v1", 3, 0, 2)],
                vec![blob(bucket, 4, 0, &[Value(b"A"), Value(b"B")])],
                vec![blob(bucket, 5, 3, &[Value(b"D")])],
            ]
        })
        .await
        .copy_with_options(HashMap::from([(
            "source.split.target-size".into(),
            "1 b".into(),
        )]));
        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["_ROW_ID", "payload"])
            .unwrap()
            .with_limit(3);
        let (splits, batches) = read_combined(&builder, 5).await;
        // Both unions span 0..=2. Only the second layout has a three-row file,
        // so only that layout reaches Java's pushdown limit in the first split.
        assert_eq!(splits[0].merged_row_count(), Some(3));
        assert_eq!(collect_long_values(&batches, "_ROW_ID"), expected);
        assert_eq!(
            collect_binary_values(&batches, "payload"),
            b"ABD"[..expected.len()]
                .iter()
                .map(|&b| Some(vec![b]))
                .collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn blob_preselection_keeps_the_original_vector_projection_and_ranges() {
    for shared in [true, false] {
        let temp = tempdir().unwrap();
        let table = table_with_updates(temp.path(), |bucket| {
            let initial = if shared {
                // Sharing v2 with a later file forces per-range resolution.
                vector_pair(bucket, 2, ["v1", "v2"], 3)
            } else {
                vector_segment(bucket, "v1", 2, 0, 3)
            };
            vec![
                vec![initial],
                vec![vector_segment(
                    bucket,
                    "v2",
                    3,
                    0,
                    if shared { 3 } else { 2 },
                )],
                vec![blob(bucket, 4, 3, &[Value(b"Z")])],
            ]
        })
        .await;
        let columns: &[&str] = if shared {
            &["v1", "payload", "_ROW_ID", "_SEQUENCE_NUMBER"]
        } else {
            &["v1", "v2", "payload", "_ROW_ID", "_SEQUENCE_NUMBER"]
        };
        for seq in [2, 3, 4] {
            let mut builder = table.new_read_builder();
            let pred = PredicateBuilder::new(&table.schema().fields_with_read_metadata())
                .equal("_SEQUENCE_NUMBER", Datum::Long(seq))
                .unwrap();
            builder.with_projection(columns).unwrap().with_filter(pred);
            let plan = builder
                .new_incremental_scan(Delta, 1, 4)
                .plan_combined_delta()
                .await
                .unwrap();
            let batches = builder
                .new_read()
                .unwrap()
                .to_arrow(plan.splits())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let expected: &[i64] = match (shared, seq) {
                (true, 2) => &[0, 1, 2],
                (true, 3) => &[],
                (false, 2) => &[2],
                (false, 3) => &[0, 1],
                _ => &[3],
            };
            assert_eq!(collect_long_values(&batches, "_ROW_ID"), expected);
            assert_eq!(
                collect_long_values(&batches, "_SEQUENCE_NUMBER"),
                vec![seq; expected.len()]
            );
        }
    }
}

#[tokio::test]
async fn unprojected_rolled_vectors_use_the_files_kept_in_the_first_bunch() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![
                vector_segment(bucket, "v1", 2, 0, 2),
                vector_segment(bucket, "v1", 2, 2, 2),
            ],
            vec![vector(bucket, "v1", 3)],
            vec![vector_segment(bucket, "v1", 4, 0, 2)],
            vec![vector(bucket, "v2", 5)],
        ]
    })
    .await;
    // Java skips the entire older v1@3 file with the same start as v1@4.
    let columns = ["v2", "_ROW_ID", "_SEQUENCE_NUMBER"];
    for ranges in [None, Some(vec![RowRange::new(0, 3)])] {
        let (_, batches) = combined_with_ranges(&table, 5, &columns, ranges).await;
        assert_eq!(
            collect_long_values(&batches, "_SEQUENCE_NUMBER"),
            [4, 4, 2, 2]
        );
    }
    let (_, batches) = combined_with_ranges(
        &table,
        5,
        &columns,
        Some(vec![RowRange::new(0, 0), RowRange::new(3, 3)]),
    )
    .await;
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [4, 2]);

    // Position assignment still counts all files. Afterwards the caller's
    // [2,3] range excludes v1@4, so the complete v1@3 must now win.
    let mut builder = table.new_read_builder();
    builder
        .with_projection(&columns)
        .unwrap()
        .with_row_ranges(vec![RowRange::new(2, 3)]);
    let plan = builder
        .new_incremental_scan(Delta, 1, 5)
        .with_row_position_slice(2, 4)
        .unwrap()
        .plan_combined_delta()
        .await
        .unwrap();
    let batches = read_batches(&table, &columns, plan.splits()).await;
    assert_eq!(collect_long_values(&batches, "_ROW_ID"), [2, 3]);
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [3, 3]);
}

#[tokio::test]
async fn same_start_shorter_vector_supplies_only_its_own_tracking_rows() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector_segment(bucket, "v1", 3, 0, 2)],
        ]
    })
    .await;
    for ranges in [None, Some(vec![RowRange::new(0, 3)])] {
        let (_, metadata) =
            combined_with_ranges(&table, 3, &["_ROW_ID", "_SEQUENCE_NUMBER"], ranges.clone()).await;
        assert_eq!(collect_long_values(&metadata, "_ROW_ID"), [0, 1]);
        assert_eq!(collect_long_values(&metadata, "_SEQUENCE_NUMBER"), [3, 3]);
        // Reading the vector itself instead needs a versioned plan.
        let (_, values) =
            combined_with_ranges(&table, 3, &["v1", "_ROW_ID", "_SEQUENCE_NUMBER"], ranges).await;
        assert_eq!(collect_long_values(&values, "_ROW_ID"), [0, 1, 2, 3]);
        assert_eq!(
            collect_long_values(&values, "_SEQUENCE_NUMBER"),
            [3, 3, 2, 2]
        );
    }
}

#[tokio::test]
async fn paired_shorter_vectors_share_the_retained_tracking_range() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector(bucket, "v2", 3)],
            vec![vector_segment(bucket, "v1", 4, 0, 2)],
            vec![vector_segment(bucket, "v2", 5, 0, 2)],
        ]
    })
    .await;
    let columns = ["_ROW_ID", "_SEQUENCE_NUMBER"];
    // Both Java bunches discard their longer, older file. The first bunch
    // supplies the sequence, including when the predicate needs it.
    for ranges in [None, Some(vec![RowRange::new(0, 3)])] {
        let (_, batches) = combined_with_ranges(&table, 5, &columns, ranges).await;
        assert_eq!(collect_long_values(&batches, "_ROW_ID"), [0, 1]);
        assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [4, 4]);
    }
    for seq in [3, 4, 5] {
        let mut builder = table.new_read_builder();
        let predicate = PredicateBuilder::new(&table.schema().fields_with_read_metadata())
            .equal("_SEQUENCE_NUMBER", Datum::Long(seq))
            .unwrap();
        builder
            .with_projection(&columns)
            .unwrap()
            .with_filter(predicate);
        let plan = builder
            .new_incremental_scan(Delta, 1, 5)
            .plan_combined_delta()
            .await
            .unwrap();
        let batches = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let expected: &[i64] = if seq == 4 { &[0, 1] } else { &[] };
        assert_eq!(collect_long_values(&batches, "_ROW_ID"), expected);
    }
}

#[tokio::test]
async fn common_tracking_prefix_can_be_shortened_by_a_later_bunch() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v2", 2)],
            vec![vector_segment(bucket, "v1", 3, 0, 2)],
            vec![vector_segment(bucket, "v2", 4, 0, 2)],
        ]
    })
    .await;
    // v1 supplies tracking, but only v2 has a superseded tail.
    for ranges in [None, Some(vec![RowRange::new(0, 3)])] {
        let (_, batches) =
            combined_with_ranges(&table, 4, &["_ROW_ID", "_SEQUENCE_NUMBER"], ranges).await;
        assert_eq!(collect_long_values(&batches, "_ROW_ID"), [0, 1]);
        assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [3, 3]);
    }
}

#[tokio::test]
async fn tracking_range_applies_without_projecting_the_sequence() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector_segment(bucket, "v1", 3, 0, 2)],
        ]
    })
    .await;
    for ranges in [None, Some(vec![RowRange::new(0, 3)])] {
        let (_, ids) = combined_with_ranges(&table, 3, &["_ROW_ID"], ranges.clone()).await;
        assert_eq!(collect_long_values(&ids, "_ROW_ID"), [0, 1]);
        let (_, missing) = combined_with_ranges(&table, 3, &["v2"], ranges.clone()).await;
        assert_fixed_size_list(&missing, "v2", 2, &[None, None]);
        let (_, empty) = combined_with_ranges(&table, 3, &[], ranges).await;
        assert_eq!(empty.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    }
}

#[tokio::test]
async fn limit_does_not_count_superseded_vector_rows_toward_the_next_split() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector_segment(bucket, "v1", 2, 1, 2)],
            vec![vector_segment(bucket, "v1", 3, 0, 2)],
            vec![vector_segment(bucket, "v1", 4, 3, 1)],
        ]
    })
    .await
    .copy_with_options(HashMap::from([(
        "source.split.target-size".into(),
        "1 b".into(),
    )]));
    let columns = ["_ROW_ID", "_SEQUENCE_NUMBER"];
    let (splits, all) = combined(&table, 4, &columns).await;
    assert_eq!(splits.len(), 2);
    // The first split still reports the union [0,2], but only emits [0,1].
    assert_eq!(splits[0].merged_row_count(), Some(3));
    assert_eq!(collect_long_values(&all, "_ROW_ID"), [0, 1, 3]);
    for limit in [2, 3] {
        let mut builder = table.new_read_builder();
        builder.with_projection(&columns).unwrap().with_limit(limit);
        let plan = builder
            .new_incremental_scan(Delta, 1, 4)
            .plan_combined_delta()
            .await
            .unwrap();
        let batches = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_long_values(&batches, "_ROW_ID"), [0, 1, 3][..limit]);
        assert_eq!(
            collect_long_values(&batches, "_SEQUENCE_NUMBER"),
            [3, 3, 4][..limit]
        );
    }
}

#[tokio::test]
async fn vector_marker_in_normal_file_prefix_keeps_ordinary_values() {
    for name in ["etl.vector.0.parquet", "etl.VECTOR.0.parquet"] {
        let temp = tempdir().unwrap();
        let table = table_with_updates(temp.path(), |bucket| {
            vec![vec![normal_update(bucket, name)]]
        })
        .await;
        let mut builder = table.new_read_builder();
        builder.with_projection(&["regular"]).unwrap();
        let plan = builder
            .new_incremental_scan(Delta, 1, 2)
            .plan()
            .await
            .unwrap();
        let read = builder.new_read().unwrap();
        let (_, batches) = read_combined(&builder, 2).await;
        assert_eq!(collect_int_values(&batches, "regular"), [20, 21, 22, 23]);
        for stream in [
            read.to_incremental_arrow(&plan),
            read.to_audit_log_arrow(&plan),
        ] {
            let rows = stream.unwrap().try_collect::<Vec<_>>().await.unwrap();
            assert_eq!(collect_int_values(&rows, "regular"), [20, 21, 22, 23]);
        }
    }
}

#[tokio::test]
async fn vector_marker_in_a_single_file_preserves_non_nullable_and_tracking_columns() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        let name = "etl.vector.0.parquet";
        write_int_parquet_file(&bucket.join(name), vec![("id", vec![20, 21, 22, 23])], None);
        vec![vec![data_file(name, 0, 4, 2, Some(vec!["id"]))]]
    })
    .await;
    let (_, rows) = combined(&table, 2, &["id", "_ROW_ID", "_SEQUENCE_NUMBER"]).await;
    assert_eq!(collect_int_values(&rows, "id"), [20, 21, 22, 23]);
    assert_eq!(collect_long_values(&rows, "_ROW_ID"), [0, 1, 2, 3]);
    assert_eq!(collect_long_values(&rows, "_SEQUENCE_NUMBER"), [2; 4]);
}

#[tokio::test]
async fn blob_suffix_takes_precedence_over_a_vector_marker_in_the_prefix() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        let name = "etl.vector.1.blob";
        write_blob_file_with_values(&bucket.join(name), &[Value(b"A"), Value(b"B")]);
        vec![vec![data_file(name, 0, 2, 2, Some(vec!["payload"]))]]
    })
    .await;
    let (_, rows) = combined(&table, 2, &["payload", "_SEQUENCE_NUMBER"]).await;
    assert_eq!(
        collect_binary_values(&rows, "payload"),
        [Some(vec![b'A']), Some(vec![b'B'])]
    );
    assert_eq!(collect_long_values(&rows, "_SEQUENCE_NUMBER"), [2, 2]);
}

#[tokio::test]
async fn unused_blob_overlap_does_not_reject_a_vector_projection() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![vec![
            blob(bucket, 2, 0, &[Value(b"A"), Value(b"B"), Value(b"C")]),
            blob(bucket, 2, 2, &[Value(b"D"), Value(b"E")]),
            vector(bucket, "v1", 2),
        ]]
    })
    .await;
    let (splits, rows) = combined(&table, 2, &["v1"]).await;
    assert_fixed_size_list(&rows, "v1", 2, &vec![Some(vec![1., 2.]); 4]);
    // Java still rejects the overlap when it actually opens the BLOB reader.
    let mut builder = table.new_read_builder();
    builder.with_projection(&["payload"]).unwrap();
    let error = builder
        .new_read()
        .unwrap()
        .to_arrow(&splits)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("same max sequence group"));
}

#[tokio::test]
async fn tied_vector_versions_resolve_overlaps_by_file_name() {
    for (reverse, with_normal) in [(false, false), (true, false), (false, true), (true, true)] {
        let temp = tempdir().unwrap();
        let table = table_with_updates(temp.path(), |bucket| {
            // The later start has the smaller name and wins the overlap at 2.
            let mut files = vec![
                vector_values(bucket, "z.vector.parquet", "v1", 2, 0, &[10., 11., 12.]),
                vector_values(bucket, "a.vector.parquet", "v1", 2, 2, &[22., 23.]),
            ];
            if with_normal {
                files.push(normal_update(bucket, "normal.parquet"));
            }
            if reverse {
                files.reverse();
            }
            vec![files]
        })
        .await;
        let columns = ["v1", "_ROW_ID", "_SEQUENCE_NUMBER"];
        let (_, all) = combined(&table, 2, &columns).await;
        assert_eq!(collect_long_values(&all, "_ROW_ID"), [0, 1, 2, 3]);
        assert_eq!(collect_long_values(&all, "_SEQUENCE_NUMBER"), [2; 4]);
        assert_fixed_size_list(
            &all,
            "v1",
            2,
            &[10., 11., 22., 23.].map(|v| Some(vec![v, 0.])),
        );
        let (_, selected) =
            combined_with_ranges(&table, 2, &columns, Some(vec![RowRange::new(2, 2)])).await;
        assert_fixed_size_list(&selected, "v1", 2, &[Some(vec![22., 0.])]);
    }
}

#[tokio::test]
async fn sparse_tracking_bunch_falls_back_to_another_active_vector() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector_segment(bucket, "v1", 2, 1, 2)],
            vec![vector(bucket, "v2", 3)],
        ]
    })
    .await;
    let (_, batches) = combined_with_ranges(
        &table,
        3,
        &["v2", "_ROW_ID", "_SEQUENCE_NUMBER"],
        Some(vec![RowRange::new(0, 3)]),
    )
    .await;
    assert_eq!(collect_long_values(&batches, "_ROW_ID"), [0, 1, 2, 3]);
    assert_eq!(
        collect_long_values(&batches, "_SEQUENCE_NUMBER"),
        [3, 2, 2, 3]
    );
}

#[tokio::test]
async fn system_only_reads_ignore_version_conflicts_in_later_vector_bunches() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector_segment(bucket, "v2", 3, 2, 2)],
            vec![vector(bucket, "v2", 4)],
            vec![vector_segment(bucket, "v2", 5, 0, 2)],
        ]
    })
    .await;
    let (_, batches) = combined(&table, 5, &["_ROW_ID", "_SEQUENCE_NUMBER"]).await;
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [2; 4]);
}

#[tokio::test]
async fn stream_prunes_dedicated_columns_but_combined_delta_keeps_changed_rows() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![vec![
            vector(bucket, "v1", 2),
            vector_segment(bucket, "v2", 2, 1, 2),
        ]]
    })
    .await;
    let columns = ["v2", "_ROW_ID", "_SEQUENCE_NUMBER"];
    let mut builder = table.new_read_builder();
    builder.with_projection(&columns).unwrap();
    let mut scan = builder.new_stream_scan().unwrap();
    scan.restore(Some(2)).unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.splits()[0].data_files().len(), 1);
    let batches = read_batches(&table, &columns, plan.splits()).await;
    assert_eq!(collect_long_values(&batches, "_ROW_ID"), [1, 2]);
    let (_, all) = combined(&table, 2, &columns).await;
    assert_eq!(collect_long_values(&all, "_ROW_ID"), [0, 1, 2, 3]);
}

#[tokio::test]
async fn per_commit_projection_drops_unrequested_blob_placeholders() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![vec![
            blob(
                bucket,
                2,
                0,
                &[Placeholder, Value(b"A"), Value(b"B"), Value(b"C")],
            ),
            vector(bucket, "v1", 2),
        ]]
    })
    .await;
    let mut builder = table.new_read_builder();
    builder
        .with_projection(&["v1", "_SEQUENCE_NUMBER"])
        .unwrap();
    let plan = builder
        .new_incremental_scan(Delta, 1, 2)
        .plan()
        .await
        .unwrap();
    let batches = builder
        .new_read()
        .unwrap()
        .to_incremental_arrow(&plan)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [2; 4]);
}

#[tokio::test]
async fn singleton_blob_preserves_payload_ids_and_rejects_a_missing_required_column() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![vec![blob_column(
            bucket,
            "payload2",
            2,
            0,
            &[Value(b"A"); 4],
        )]]
    })
    .await;
    let (splits, batches) = combined(&table, 2, &["payload", "payload2", "_SEQUENCE_NUMBER"]).await;
    let mut builder = table.new_read_builder();
    builder.with_projection(&["id", "payload2"]).unwrap();
    let error = builder
        .new_read()
        .unwrap()
        .to_arrow(&splits)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Column 'id' is declared as non-nullable"),
        "{error}"
    );

    assert_eq!(collect_binary_values(&batches, "payload"), vec![None; 4]);
    assert_eq!(
        collect_binary_values(&batches, "payload2"),
        vec![Some(vec![b'A']); 4]
    );
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [2; 4]);
}

#[tokio::test]
async fn vector_column_names_follow_java_utf16_order() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v𠀀", 2)],
            vec![vector(bucket, "vＡ", 3)],
        ]
    })
    .await;
    let (_, batches) = combined(&table, 3, &["vＡ", "v𠀀", "_SEQUENCE_NUMBER"]).await;
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [2; 4]);
}

#[tokio::test]
async fn anchored_vectors_need_only_the_physical_slice() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![normal_update(bucket, "data.parquet")],
            vec![vector(bucket, "v1", 3)],
        ]
    })
    .await;
    let columns = ["regular", "v1", "_SEQUENCE_NUMBER"];
    let mut builder = table.new_read_builder();
    builder.with_projection(&columns).unwrap();
    let plan = builder
        .new_incremental_scan(Delta, 1, 3)
        .with_row_position_slice(0, 2)
        .unwrap()
        .plan_combined_delta()
        .await
        .unwrap();
    let split = &plan.splits()[0];
    assert_eq!(split.row_ranges(), Some(&[RowRange::new(0, 1)][..]));
    assert!(serde_json::to_value(split)
        .unwrap()
        .get("column_update_selection")
        .is_none());
    let rows = read_batches(&table, &columns, plan.splits()).await;
    assert_eq!(collect_long_values(&rows, "_SEQUENCE_NUMBER"), [2, 2]);
}

#[tokio::test]
async fn slicing_tied_vectors_preserves_tracking_even_when_all_ranges_match() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![
                vector_values(bucket, "a.vector.parquet", "v2", 3, 0, &[1.; 4]),
                vector_values(bucket, "b.vector.parquet", "v2", 3, 0, &[2.; 4]),
            ],
        ]
    })
    .await;
    check_vector_slices(&table, &["_ROW_ID", "_SEQUENCE_NUMBER"], [3; 4]).await;
}

#[tokio::test]
async fn shuffled_and_positional_reads_keep_the_original_vector_sequences() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector_segment(bucket, "v2", 3, 0, 2)],
        ]
    })
    .await;
    check_vector_slices(
        &table,
        &["v1", "v2", "_ROW_ID", "_SEQUENCE_NUMBER"],
        [3, 3, 2, 2],
    )
    .await;
}

async fn check_vector_slices(table: &Table, columns: &[&str], expected: [i64; 4]) {
    let (_, all) = combined(table, 3, columns).await;
    assert_eq!(collect_long_values(&all, "_SEQUENCE_NUMBER"), expected);
    let mut builder = table.new_read_builder();
    builder.with_projection(columns).unwrap();
    let scan = || builder.new_incremental_scan(Delta, 1, 3);
    for (scan, count) in [
        (scan().with_chunk_shuffle(0, 2).unwrap(), 4),
        (scan().with_row_position_slice(0, 2).unwrap(), 2),
    ] {
        let plan = scan.plan_combined_delta().await.unwrap();
        // Native split transport (including Python pickle) must retain the
        // distinction between a physical slice and a requested row range.
        let restored: Vec<DataSplit> =
            serde_json::from_slice(&serde_json::to_vec(plan.splits()).unwrap()).unwrap();
        let batches = read_batches(table, columns, &restored).await;
        let mut rows = collect_long_values(&batches, "_ROW_ID")
            .into_iter()
            .zip(collect_long_values(&batches, "_SEQUENCE_NUMBER"))
            .collect::<Vec<_>>();
        rows.sort_unstable();
        assert_eq!(rows, (0..).zip(expected).take(count).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn shuffle_preserves_insertion_order_of_colliding_blob_fields() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![vec![
            blob_column(
                bucket,
                "payload2",
                2,
                0,
                &[Placeholder, Value(b"B"), Value(b"B"), Value(b"B")],
            ),
            blob(bucket, 2, 0, &[Value(b"A"); 4]),
        ]]
    })
    .await;
    let columns = ["payload", "payload2", "_SEQUENCE_NUMBER"];
    let mut builder = table.new_read_builder();
    builder.with_projection(&columns).unwrap();
    let plan = builder
        .new_incremental_scan(Delta, 1, 2)
        .with_chunk_shuffle(0, 4)
        .unwrap()
        .plan_combined_delta()
        .await
        .unwrap();
    let batches = read_batches(&table, &columns, plan.splits()).await;
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [2; 4]);
}

fn first_blob_field(ids: &[i32]) -> i32 {
    let mut sources = HashMap::new();
    for (i, &id) in ids.iter().enumerate() {
        sources.entry(id).or_insert(i);
    }
    ids[blob_order::first_source(&sources, ids.iter().copied()).unwrap()]
}

#[test]
fn treeified_blob_bucket_visits_the_java_tree_root_first() {
    let ids = (0..10).rev().map(|i| 1 + 64 * i).collect::<Vec<_>>();
    assert_eq!(first_blob_field(&ids), 193);
}

#[test]
fn first_blob_follows_java_bucket_order() {
    assert_eq!(first_blob_field(&[1, 16]), 16);
    assert_eq!(first_blob_field(&[17, 1]), 1);
}

#[test]
fn blob_bucket_growth_matches_compute_if_absent() {
    assert_eq!(first_blob_field(&[1, 17, 33, 49, 65, 81, 97, 113]), 97);
    let mut ids = (1..=12).collect::<Vec<_>>();
    ids.push(16);
    assert_eq!(first_blob_field(&ids), 16);
    // Even a lookup of an existing field triggers a pending resize.
    ids.push(16);
    assert_eq!(first_blob_field(&ids), 1);
}

#[tokio::test]
async fn colliding_blob_fields_use_java_sequence_provider() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![blob(bucket, 2, 0, &[Value(b"A"); 4])],
            vec![blob_column(bucket, "payload2", 3, 0, &[Value(b"B"); 4])],
        ]
    })
    .await;
    // Files are ordered newest first. Java visits the second insertion
    // (field 1, sequence 2) first when both keys hash to the same bucket.
    let (_, batches) = combined(&table, 3, &["payload2", "payload", "_SEQUENCE_NUMBER"]).await;
    assert_eq!(
        collect_binary_values(&batches, "payload"),
        vec![Some(vec![b'A']); 4]
    );
    assert_eq!(
        collect_binary_values(&batches, "payload2"),
        vec![Some(vec![b'B']); 4]
    );
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [2; 4]);
}

#[tokio::test]
async fn per_commit_delta_merges_columns_within_each_snapshot() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![vec![
            blob(
                bucket,
                2,
                0,
                &[Value(b"A"), Value(b"B"), Value(b"C"), Value(b"D")],
            ),
            vector(bucket, "v1", 2),
        ]]
    })
    .await;
    let mut builder = table.new_read_builder();
    builder
        .with_projection(&["v1", "payload", "_ROW_ID"])
        .unwrap();
    let plan = builder
        .new_incremental_scan(Delta, 1, 2)
        .plan()
        .await
        .unwrap();
    let read = builder.new_read().unwrap();
    for stream in [
        read.to_incremental_arrow(&plan),
        read.to_audit_log_arrow(&plan),
    ] {
        let batches = stream.unwrap().try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(collect_long_values(&batches, "_ROW_ID"), [0, 1, 2, 3]);
        assert_fixed_size_list(&batches, "v1", 2, &vec![Some(vec![1., 2.]); 4]);
        assert_eq!(
            collect_binary_values(&batches, "payload"),
            b"ABCD".map(|v| Some(vec![v]))
        );
    }
}

#[tokio::test]
async fn blob_sequence_follows_fallback_but_explicit_null_wins() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![blob(
                bucket,
                2,
                0,
                &[Value(b"A"), Value(b"B"), Value(b"C"), Value(b"D")],
            )],
            vec![blob(
                bucket,
                3,
                0,
                &[Value(b"X"), Placeholder, Null, Value(b"Z")],
            )],
        ]
    })
    .await;
    let (splits, batches) = combined(&table, 3, &["payload", "_ROW_ID", "_SEQUENCE_NUMBER"]).await;
    assert_eq!(collect_long_values(&batches, "_ROW_ID"), [0, 1, 2, 3]);
    assert_eq!(
        collect_binary_values(&batches, "payload"),
        [Some(vec![b'X']), Some(vec![b'B']), None, Some(vec![b'Z'])]
    );
    assert_eq!(
        collect_long_values(&batches, "_SEQUENCE_NUMBER"),
        [3, 2, 3, 3]
    );

    // A single file supplies its own sequence without opening the payload.
    let (_, metadata) = combined(&table, 2, &["_SEQUENCE_NUMBER"]).await;
    assert_eq!(collect_long_values(&metadata, "_SEQUENCE_NUMBER"), [2; 4]);

    // The sequence also needs to follow placeholders when no payload is requested.
    let mut builder = table.new_read_builder();
    builder
        .with_projection(&["_SEQUENCE_NUMBER", "_ROW_ID"])
        .unwrap();
    let split = splits[0]
        .clone()
        .with_selected_row_ranges(vec![RowRange::new(1, 1), RowRange::new(3, 3)]);
    let batches = builder
        .new_read()
        .unwrap()
        .to_arrow(&[split])
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_long_values(&batches, "_ROW_ID"), [1, 3]);
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [2, 3]);
}

#[tokio::test]
async fn vector_sequence_uses_first_bunch_in_java_key_order() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![vec![vector(bucket, "v1", 2)], vec![vector(bucket, "v2", 3)]]
    })
    .await;
    let (_, batches) = combined(&table, 3, &["v1", "_ROW_ID", "_SEQUENCE_NUMBER"]).await;
    assert_eq!(collect_long_values(&batches, "_ROW_ID"), [0, 1, 2, 3]);
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [2; 4]);
    // Bunch order is independent of which vector columns are projected.
    let (_, metadata) = combined(&table, 3, &["_SEQUENCE_NUMBER"]).await;
    assert_eq!(collect_long_values(&metadata, "_SEQUENCE_NUMBER"), [2; 4]);
}

#[tokio::test]
async fn vector_format_order_preserves_case_when_filtering_by_sequence() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector_values(
                bucket,
                "two.vector.PARQUET",
                "v2",
                3,
                0,
                &[4., 5., 6., 7.],
            )],
        ]
    })
    .await;
    let mut builder = table.new_read_builder();
    let predicate = PredicateBuilder::new(&table.schema().fields_with_read_metadata())
        .equal("_SEQUENCE_NUMBER", Datum::Long(3))
        .unwrap();
    builder
        .with_projection(&["v1", "v2", "_ROW_ID", "_SEQUENCE_NUMBER"])
        .unwrap()
        .with_filter(predicate);
    let (_, rows) = read_combined(&builder, 3).await;
    assert_eq!(collect_long_values(&rows, "_ROW_ID"), [0, 1, 2, 3]);
    assert_eq!(collect_long_values(&rows, "_SEQUENCE_NUMBER"), [3; 4]);
}

#[tokio::test]
async fn vector_tracking_ignores_compression_in_bunch_keys() {
    use std::io::Write;

    for overwrite in [false, true] {
        let temp = tempdir().unwrap();
        let table = table_with_updates(temp.path(), |bucket| {
            let file = |column: &str, seq: i64, compressed: bool| {
                let suffix = if compressed { "json.gz" } else { "json" };
                let name = format!("{column}-{seq}.vector.{suffix}");
                let path = bucket.join(&name);
                let rows = format!("{{\"{column}\":[1.0,2.0]}}\n").repeat(4);
                if compressed {
                    let mut gzip = flate2::write::GzEncoder::new(
                        fs::File::create(path).unwrap(),
                        flate2::Compression::default(),
                    );
                    gzip.write_all(rows.as_bytes()).unwrap();
                    gzip.finish().unwrap();
                } else {
                    fs::write(path, rows).unwrap();
                }
                data_file(&name, 0, 4, seq, Some(vec![column]))
            };
            let mut updates = vec![vec![file("v1", 2, false)]];
            if overwrite {
                updates.push(vec![file("v1", 3, true)]);
                updates.push(vec![file("v2", 4, false)]);
            } else {
                updates.push(vec![file("v2", 3, true)]);
            }
            updates
        })
        .await;
        let end = if overwrite { 4 } else { 3 };
        let (_, rows) = combined(&table, end, &["_ROW_ID", "_SEQUENCE_NUMBER"]).await;
        assert_eq!(collect_long_values(&rows, "_SEQUENCE_NUMBER"), [end - 1; 4]);

        // A real vector-only commit needs no JSON row selection for metadata.
        let (_, rows) = combined_with_ranges(
            &table,
            2,
            &["_ROW_ID", "_SEQUENCE_NUMBER"],
            Some(vec![RowRange::new(1, 2)]),
        )
        .await;
        assert_eq!(collect_long_values(&rows, "_ROW_ID"), [1, 2]);
        assert_eq!(collect_long_values(&rows, "_SEQUENCE_NUMBER"), [2, 2]);
    }
}

#[tokio::test]
async fn pruning_rolled_vectors_preserves_the_first_bunch_sequence() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![
                vector_segment(bucket, "v2", 3, 0, 2),
                vector_segment(bucket, "v2", 3, 2, 2),
            ],
        ]
    })
    .await;
    let columns = ["v1", "v2", "_ROW_ID", "_SEQUENCE_NUMBER"];
    let (_, all) = combined(&table, 3, &columns).await;
    assert_eq!(collect_long_values(&all, "_SEQUENCE_NUMBER"), [2; 4]);
    for first in [0, 2] {
        let ranges = vec![RowRange::new(first, first + 1)];
        let (splits, selected) = combined_with_ranges(&table, 3, &columns, Some(ranges)).await;
        assert_eq!(splits[0].data_files().len(), 2);
        assert_eq!(
            collect_long_values(&selected, "_ROW_ID"),
            [first, first + 1]
        );
        assert_eq!(collect_long_values(&selected, "_SEQUENCE_NUMBER"), [2; 2]);
    }
}

#[tokio::test]
async fn only_selected_vector_gaps_require_range_planning() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector_segment(bucket, "v2", 3, 1, 2)],
        ]
    })
    .await;
    let columns = ["v1", "v2", "_ROW_ID", "_SEQUENCE_NUMBER"];
    let (_, all) = combined(&table, 3, &columns).await;
    assert_eq!(collect_long_values(&all, "_SEQUENCE_NUMBER"), [2, 3, 3, 2]);
    let (_, selected) =
        combined_with_ranges(&table, 3, &columns, Some(vec![RowRange::new(1, 2)])).await;
    assert_eq!(collect_long_values(&selected, "_ROW_ID"), [1, 2]);
    assert_eq!(collect_long_values(&selected, "_SEQUENCE_NUMBER"), [2, 2]);
}

#[tokio::test]
async fn vector_limit_does_not_change_the_sequence_provider() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector_segment(bucket, "v2", 3, 0, 2)],
        ]
    })
    .await;
    let columns = ["v1", "v2", "_SEQUENCE_NUMBER"];
    let (splits, all) = combined(&table, 3, &columns).await;
    assert_eq!(collect_long_values(&all, "_SEQUENCE_NUMBER"), [3, 3, 2, 2]);
    let mut builder = table.new_read_builder();
    builder.with_projection(&columns).unwrap().with_limit(2);
    let limited = builder
        .new_read()
        .unwrap()
        .to_arrow(&splits)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_long_values(&limited, "_SEQUENCE_NUMBER"), [3, 3]);
}

#[tokio::test]
async fn unprojected_vector_versions_can_still_provide_row_tracking() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector_values(
                bucket,
                "v2.vector.parquet",
                "v2",
                3,
                0,
                &[30., 31., 32., 33.],
            )],
            vec![vector_segment(bucket, "v1", 4, 1, 2)],
        ]
    })
    .await;
    // With pushdown Java replaces the overlapping first file as a whole.
    for range in [RowRange::new(1, 2), RowRange::new(0, 3)] {
        let (_, ids) =
            combined_with_ranges(&table, 4, &["_ROW_ID"], Some(vec![range.clone()])).await;
        assert_eq!(collect_long_values(&ids, "_ROW_ID"), [1, 2]);
        let (_, selected) = combined_with_ranges(
            &table,
            4,
            &["v2", "_ROW_ID", "_SEQUENCE_NUMBER"],
            Some(vec![range]),
        )
        .await;
        assert_eq!(collect_long_values(&selected, "_ROW_ID"), [1, 2]);
        assert_eq!(collect_long_values(&selected, "_SEQUENCE_NUMBER"), [4, 4]);
        assert_fixed_size_list(
            &selected,
            "v2",
            2,
            &[Some(vec![31., 0.]), Some(vec![32., 0.])],
        );
    }
    // With no sequence request, v2 supplies all four rows. Synthesizing
    // row IDs must not change which values belong to them.
    for projection in [&["v2"][..], &["v2", "_ROW_ID"][..]] {
        let (_, values) =
            combined_with_ranges(&table, 4, projection, Some(vec![RowRange::new(0, 3)])).await;
        assert_fixed_size_list(
            &values,
            "v2",
            2,
            &[30., 31., 32., 33.].map(|v| Some(vec![v, 0.])),
        );
        if projection.contains(&"_ROW_ID") {
            assert_eq!(collect_long_values(&values, "_ROW_ID"), [0, 1, 2, 3]);
        }
    }
}

#[tokio::test]
async fn rolled_updates_count_the_union_of_overlapping_ranges() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![
                blob(bucket, 2, 0, &[Value(b"A"), Value(b"B")]),
                blob(bucket, 2, 2, &[Value(b"C"), Value(b"D")]),
            ],
            vec![
                blob(bucket, 3, 0, &[Value(b"X"), Placeholder, Null]),
                blob(bucket, 3, 3, &[Value(b"Z")]),
            ],
        ]
    })
    .await;
    let (splits, batches) = combined(&table, 3, &["payload", "_ROW_ID", "_SEQUENCE_NUMBER"]).await;
    assert_eq!(splits.len(), 1);
    assert_eq!(
        collect_long_values(&batches, "_SEQUENCE_NUMBER"),
        [3, 2, 3, 3]
    );
    assert_eq!(collect_long_values(&batches, "_ROW_ID"), [0, 1, 2, 3]);
    assert_eq!(splits[0].merged_row_count(), Some(4));
}

#[tokio::test]
async fn shuffle_slices_vector_delta_without_normal_file() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| vec![vec![vector(bucket, "v1", 2)]]).await;
    let mut builder = table.new_read_builder();
    builder.with_projection(&["v1", "_ROW_ID"]).unwrap();
    let plan = builder
        .new_incremental_scan(Delta, 1, 2)
        .with_chunk_shuffle(0, 2)
        .unwrap()
        .plan_combined_delta()
        .await
        .unwrap();
    assert_eq!(plan.splits().len(), 2);
    let batches = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut ids = collect_long_values(&batches, "_ROW_ID");
    ids.sort_unstable();
    assert_eq!(ids, [0, 1, 2, 3]);
}

#[tokio::test]
async fn overwritten_vector_versions_keep_the_first_bunch_as_sequence_provider() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![vector(bucket, "v1", 2)],
            vec![vector(bucket, "v1", 3)],
            vec![vector(bucket, "v2", 4)],
        ]
    })
    .await;
    let (_, batches) = combined(&table, 4, &["v2", "_SEQUENCE_NUMBER", "v1"]).await;
    assert_eq!(collect_long_values(&batches, "_SEQUENCE_NUMBER"), [3; 4]);
}

#[tokio::test]
async fn sparse_blob_sequence_marks_missing_and_all_placeholder_rows() {
    let temp = tempdir().unwrap();
    let table = table_with_updates(temp.path(), |bucket| {
        vec![
            vec![blob(bucket, 2, 1, &[Placeholder, Value(b"B")])],
            vec![vector(bucket, "v1", 3)],
        ]
    })
    .await;
    let (_, batches) = combined(&table, 3, &["_SEQUENCE_NUMBER", "payload", "v1"]).await;
    assert_eq!(
        collect_binary_values(&batches, "payload"),
        [None, None, Some(vec![b'B']), None]
    );
    assert_eq!(
        collect_long_values(&batches, "_SEQUENCE_NUMBER"),
        [-1, -1, 2, -1]
    );
    let (_, metadata) = combined(&table, 3, &["_SEQUENCE_NUMBER"]).await;
    assert_eq!(
        collect_long_values(&metadata, "_SEQUENCE_NUMBER"),
        [-1, -1, 2, -1]
    );
}
