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

// Snapshot 1 owns the normal file. All scans below start after it, so the
// planner and reader must use only the dedicated files in the requested delta.
async fn table_with_updates(
    root: &Path,
    updates: impl FnOnce(&Path) -> Vec<Vec<DataFileMeta>>,
) -> Table {
    let bucket = root.join("bucket-0");
    for dir in ["bucket-0", "snapshot", "manifest"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("payload", DataType::Blob(BlobType::new()))
        .column("v1", vector_float_type(2))
        .column("v2", vector_float_type(2))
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

#[test]
fn first_blob_follows_java_bucket_order() {
    // Field 16 occupies the first bucket, ahead of field 1.
    assert_eq!(
        first_blob_source(&HashMap::from([(1, 0), (16, 1)]), 16),
        Some(1)
    );
    // computeIfAbsent prepends to a bucket, so field 1 is visited first.
    assert_eq!(
        first_blob_source(&HashMap::from([(17, 0), (1, 1)]), 16),
        Some(1)
    );
}

#[test]
fn blob_bucket_growth_matches_compute_if_absent() {
    let mut sources = HashMap::new();
    let mut buckets = 16;
    for (index, id) in [1, 17, 33, 49, 65, 81, 97, 113].into_iter().enumerate() {
        buckets = blob_bucket_count_for_lookup(&sources, id, buckets);
        sources.insert(id, index);
    }
    assert_eq!(buckets, 32);
    assert_eq!(first_blob_source(&sources, buckets), Some(6));

    let mut sources = (1..=12)
        .map(|id| (id, id as usize))
        .collect::<HashMap<_, _>>();
    assert_eq!(blob_bucket_count_for_lookup(&sources, 16, 16), 16);
    sources.insert(16, 13);
    assert_eq!(first_blob_source(&sources, 16), Some(13));
    assert_eq!(blob_bucket_count_for_lookup(&sources, 16, 16), 32);
    assert_eq!(first_blob_source(&sources, 32), Some(1));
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
            vec![vector(bucket, "v2", 3)],
            vec![vector_segment(bucket, "v1", 4, 1, 2)],
        ]
    })
    .await;
    let ranges = vec![RowRange::new(1, 2)];
    let (_, selected) = combined_with_ranges(
        &table,
        4,
        &["v2", "_ROW_ID", "_SEQUENCE_NUMBER"],
        Some(ranges),
    )
    .await;
    assert_eq!(collect_long_values(&selected, "_ROW_ID"), [1, 2]);
    assert_eq!(collect_long_values(&selected, "_SEQUENCE_NUMBER"), [4, 4]);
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
