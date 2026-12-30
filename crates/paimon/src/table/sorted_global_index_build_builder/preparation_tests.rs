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
use crate::catalog::Identifier;
use crate::io::FileIOBuilder;
use crate::spec::{
    IntType, PredicateBuilder, Schema, TableSchema, VarCharType, SCALAR_INDEX_MAX_SELECTION_RANGES,
};
use crate::table::{GlobalIndexResult, TableCommit, TableWrite};
use arrow_array::{Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Schema as ArrowSchema};
use futures::TryStreamExt;
use std::sync::Arc;

mod publication;

fn table(partitioned: bool, external: bool) -> Table {
    let location = format!("memory:/index-preparation-{}", uuid::Uuid::new_v4());
    let mut options = HashMap::from([
        ("row-tracking.enabled".into(), "true".into()),
        ("data-evolution.enabled".into(), "true".into()),
        ("global-index.enabled".into(), "true".into()),
        ("global-index.search-mode".into(), "full".into()),
        ("sorted-index.records-per-range".into(), "2".into()),
    ]);
    if external {
        options.insert(
            "global-index.external-path".into(),
            format!("{location}-external"),
        );
    }
    let mut schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .column("pt", DataType::Int(IntType::new()))
        .options(options);
    if partitioned {
        schema = schema.partition_keys(vec!["pt"]);
    }
    Table::new(
        FileIOBuilder::new("memory").build().unwrap(),
        Identifier::new("default", "indexes"),
        location,
        TableSchema::new(0, &schema.build().unwrap()),
        None,
    )
}

async fn append(table: &Table, ids: Vec<i32>, names: Vec<Option<&str>>, pts: Vec<Option<i32>>) {
    let messages = prepare_append(table, ids, names, pts).await;
    TableCommit::new(table.clone(), "data".into())
        .commit(messages)
        .await
        .unwrap();
}

async fn prepare_append(
    table: &Table,
    ids: Vec<i32>,
    names: Vec<Option<&str>>,
    pts: Vec<Option<i32>>,
) -> Vec<CommitMessage> {
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowType::Int32, true),
            Field::new("name", ArrowType::Utf8, true),
            Field::new("pt", ArrowType::Int32, true),
        ])),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(names)),
            Arc::new(Int32Array::from(pts)),
        ],
    )
    .unwrap();
    let mut writer = TableWrite::new(table, "data".into()).unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    writer.prepare_commit().await.unwrap()
}

async fn read_ids(table: &Table, predicate: Predicate) -> Vec<i32> {
    plan_and_read_ids(table, predicate).await.1
}

async fn plan_and_read_ids(table: &Table, predicate: Predicate) -> (crate::table::Plan, Vec<i32>) {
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
                .to_vec()
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    (plan, ids)
}

fn limited_scan(table: &Table, mode: &str, limit: &str) -> Table {
    table.copy_with_options(HashMap::from([
        ("scalar-index.search-mode".into(), mode.into()),
        (SCALAR_INDEX_MAX_SELECTION_RANGES.into(), limit.into()),
    ]))
}

#[tokio::test]
async fn scalar_range_limit_counts_merged_candidates_with_partial_coverage() {
    for kind in ["btree", "bitmap"] {
        let table = table(true, false);
        append(&table, vec![0], vec![Some("a")], vec![Some(0)]).await;
        append(
            &table,
            (1..=6).collect(),
            [Some("b"), Some("a")].repeat(3),
            vec![Some(1); 6],
        )
        .await;
        let pb = PredicateBuilder::new(table.schema().fields());
        table
            .new_global_index_build_builder()
            .with_index_column("name")
            .with_index_type(kind)
            .with_partition_filter(pb.equal("pt", Datum::Int(1)).unwrap())
            .unwrap()
            .execute()
            .await
            .unwrap();
        let predicate = pb.equal("name", Datum::String("a".into())).unwrap();
        let all = &[0, 2, 4, 6][..];
        for (mode, limit, indexed, expected) in [
            ("full", "4", true, all),
            ("full", "3", false, all),
            ("full", "0", true, all),
            ("detail", "3", false, all),
            ("fast", "3", true, &[2, 4, 6]),
            ("fast", "2", false, all),
        ] {
            let scan = limited_scan(&table, mode, limit);
            let (plan, ids) = plan_and_read_ids(&scan, predicate.clone()).await;
            assert_eq!(ids, expected, "{kind} {mode} {limit}");
            assert!(
                plan.splits()
                    .iter()
                    .all(|s| s.row_ranges().is_some() == indexed),
                "{kind} {mode} {limit}"
            );
        }

        // The uncovered prefix and all matching shards form one contiguous selection.
        let compact = pb
            .is_in(
                "name",
                vec![Datum::String("a".into()), Datum::String("b".into())],
            )
            .unwrap();
        let (plan, ids) = plan_and_read_ids(&limited_scan(&table, "full", "1"), compact).await;
        assert_eq!(ids, (0..=6).collect::<Vec<_>>());
        assert!(plan.splits().iter().all(|s| s.row_ranges().is_some()));

        let invalid = limited_scan(&table, "full", "-1");
        let mut read = invalid.new_read_builder();
        read.with_filter(predicate);
        assert!(read.new_scan().plan().await.is_err());
        let ranges = vec![RowRange::new(0, 0), RowRange::new(2, 2)];
        let supplied = read
            .new_scan()
            .with_global_index_result(GlobalIndexResult::from_row_ranges(ranges.clone()))
            .unwrap()
            .plan()
            .await
            .unwrap();
        read.with_row_ranges(ranges.clone());
        let plan = read.new_scan().plan().await.unwrap();
        assert_eq!(supplied.splits(), plan.splits());
        assert_eq!(
            plan.splits()
                .iter()
                .flat_map(|s| s.row_ranges().unwrap())
                .cloned()
                .collect::<Vec<_>>(),
            ranges
        );
    }
}

#[tokio::test]
async fn scalar_range_limit_applies_after_combining_index_results() {
    let table = table(false, false);
    append(
        &table,
        (0..6).collect(),
        [Some("m"), Some("x")].repeat(3),
        vec![None; 6],
    )
    .await;
    for (column, kind) in [("name", "bitmap"), ("id", "btree")] {
        table
            .new_global_index_build_builder()
            .with_index_column(column)
            .with_index_type(kind)
            .execute()
            .await
            .unwrap();
    }
    let pb = PredicateBuilder::new(table.schema().fields());
    let even = pb.equal("name", Datum::String("m".into())).unwrap();
    let odd = pb
        .is_in("id", vec![Datum::Int(1), Datum::Int(3), Datum::Int(5)])
        .unwrap();
    let point = pb.equal("id", Datum::Int(2)).unwrap();
    let scan = limited_scan(&table, "full", "1");
    for (predicate, expected) in [
        (
            Predicate::or(vec![even.clone(), odd]),
            (0..6).collect::<Vec<_>>(),
        ),
        (Predicate::and(vec![even, point]), vec![2]),
    ] {
        let (plan, ids) = plan_and_read_ids(&scan, predicate).await;
        assert_eq!(ids, expected);
        assert!(plan.splits().iter().all(|s| s.row_ranges().is_some()));
    }
}

#[tokio::test]
async fn composite_range_limit_includes_uncovered_matches_on_overflow() {
    let table = table(false, false);
    append(
        &table,
        (0..6).collect(),
        [Some("m"), Some("x")].repeat(3),
        vec![None; 6],
    )
    .await;
    table
        .new_global_index_build_builder()
        .with_index_columns(&["name", "id"])
        .execute()
        .await
        .unwrap();
    append(
        &table,
        vec![6, 7],
        vec![Some("m"), Some("x")],
        vec![None; 2],
    )
    .await;
    let pb = PredicateBuilder::new(table.schema().fields());
    let predicate = Predicate::and(vec![
        pb.equal("name", Datum::String("m".into())).unwrap(),
        pb.greater_than("id", Datum::Int(1)).unwrap(),
    ]);
    let all = &[2, 4, 6][..];
    for (mode, limit, indexed, expected) in [
        ("full", "3", true, all),
        ("full", "2", false, all),
        ("fast", "2", true, &[2, 4]),
        ("fast", "1", false, all),
    ] {
        let (plan, ids) =
            plan_and_read_ids(&limited_scan(&table, mode, limit), predicate.clone()).await;
        assert_eq!(ids, expected, "{mode} {limit}");
        assert!(plan
            .splits()
            .iter()
            .all(|s| s.row_ranges().is_some() == indexed));
    }
}

#[tokio::test]
async fn fast_range_overflow_matches_ordinary_scan_with_partial_indexes() {
    let table = table(true, false);
    for pt in 0..4 {
        append(
            &table,
            (pt * 4..pt * 4 + 4).collect(),
            [Some("m"), Some("x")].repeat(2),
            vec![Some(pt); 4],
        )
        .await;
    }
    let pb = PredicateBuilder::new(table.schema().fields());
    for (column, kind, partitions) in [("name", "bitmap", [0, 1]), ("id", "btree", [1, 2])] {
        table
            .new_global_index_build_builder()
            .with_index_column(column)
            .with_index_type(kind)
            .with_partition_filter(pb.is_in("pt", partitions.map(Datum::Int).to_vec()).unwrap())
            .unwrap()
            .execute()
            .await
            .unwrap();
    }
    let left = pb.equal("name", Datum::String("m".into())).unwrap();
    let right = pb
        .is_in("id", [0, 4, 6, 9, 12].map(Datum::Int).to_vec())
        .unwrap();
    let capped = limited_scan(&table, "fast", "1");
    let ordinary = capped.copy_with_options(HashMap::from([(
        "global-index.enabled".into(),
        "false".into(),
    )]));
    for (predicate, indexed) in [
        (
            Predicate::and(vec![left.clone(), right.clone()]),
            vec![4, 6],
        ),
        (Predicate::or(vec![left, right]), vec![0, 2, 4, 6, 9]),
    ] {
        assert_eq!(
            read_ids(&limited_scan(&table, "fast", "0"), predicate.clone()).await,
            indexed
        );
        let (expected, all) = plan_and_read_ids(&ordinary, predicate.clone()).await;
        let (plan, ids) = plan_and_read_ids(&capped, predicate).await;
        assert!(all.contains(&12));
        assert_eq!(ids, all);
        assert_eq!(plan.splits(), expected.splits());
    }
}

#[tokio::test]
async fn scalar_range_overflow_preserves_snapshot_groups_and_residual() {
    for kind in ["btree", "bitmap"] {
        let table = table(false, false);
        append(
            &table,
            (0..8).collect(),
            [Some("m"), Some("x")].repeat(4),
            vec![None; 8],
        )
        .await;
        // The update file must stay with its base even though row 0 no longer matches.
        TableCommit::new(table.clone(), "update".into())
            .commit(update_name(&table, "x").await)
            .await
            .unwrap();
        // Stats admit "m", but this group has no matching index hits.
        append(
            &table,
            vec![8, 9],
            vec![Some("a"), Some("z")],
            vec![None; 2],
        )
        .await;
        table
            .new_global_index_build_builder()
            .with_index_column("name")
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
        append(
            &table,
            vec![10, 11],
            vec![Some("m"), Some("x")],
            vec![None; 2],
        )
        .await;
        let predicate = PredicateBuilder::new(table.schema().fields())
            .equal("name", Datum::String("m".into()))
            .unwrap();
        let pinned = table.copy_with_options(HashMap::from([(
            "scan.snapshot-id".into(),
            snapshot.id().to_string(),
        )]));
        for mode in ["full", "detail", "fast"] {
            let (plan, ids) =
                plan_and_read_ids(&limited_scan(&pinned, mode, "2"), predicate.clone()).await;
            assert_eq!(ids, vec![2, 4, 6]);
            assert!(plan
                .splits()
                .iter()
                .all(|s| s.snapshot_id() == snapshot.id() && s.row_ranges().is_none()));
        }
        for mode in ["full", "detail", "fast"] {
            let (plan, ids) =
                plan_and_read_ids(&limited_scan(&table, mode, "2"), predicate.clone()).await;
            assert_eq!(ids, vec![2, 4, 6, 10]);
            assert!(plan.splits().iter().all(|s| s.row_ranges().is_none()));
            let mut starts = plan
                .splits()
                .iter()
                .flat_map(|s| s.data_files())
                .map(|f| f.first_row_id.unwrap())
                .collect::<Vec<_>>();
            starts.sort_unstable();
            assert_eq!(
                starts,
                if mode == "fast" {
                    vec![0, 0, 8, 10]
                } else {
                    vec![0, 0, 10]
                }
            );
        }

        let dv = table.copy_with_options(HashMap::from([(
            "deletion-vectors.enabled".into(),
            "true".into(),
        )]));
        let write = dv.new_write_builder();
        let deletes = write
            .new_update()
            .unwrap()
            .delete_by_row_id([2, 8])
            .await
            .unwrap();
        write.new_commit().commit(deletes).await.unwrap();
        for mode in ["full", "detail"] {
            let (plan, ids) =
                plan_and_read_ids(&limited_scan(&dv, mode, "1"), predicate.clone()).await;
            assert_eq!(ids, [4, 6, 10]);
            assert!(plan.splits().iter().all(|s| s.row_ranges().is_none()));
            assert_eq!(plan.stats().data_evolution_groups_pruned_by_row_ranges, 1);
            let updated = plan
                .splits()
                .iter()
                .find(|s| s.data_files().len() == 2)
                .unwrap();
            assert!(updated
                .data_files()
                .iter()
                .all(|f| f.first_row_id == Some(0)));
            assert!(matches!(
                updated.data_deletion_files(),
                Some([Some(_), None])
            ));
        }
    }
}

async fn update_name(table: &Table, value: &str) -> Vec<CommitMessage> {
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("_ROW_ID", ArrowType::Int64, false),
            Field::new("name", ArrowType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(StringArray::from(vec![value])),
        ],
    )
    .unwrap();
    table
        .new_write_builder()
        .new_update()
        .unwrap()
        .update_by_arrow_with_row_id(vec![batch])
        .await
        .unwrap()
}

#[tokio::test]
async fn rtree_refreshes_only_shards_with_changed_geometry_under_ignore() {
    use crate::spec::{GeometryType, IndexManifest, ROW_ID_FIELD_NAME};
    use arrow_array::{ArrayRef, BinaryArray};
    use std::collections::BTreeMap;

    fn points(xs: &[f64]) -> BinaryArray {
        BinaryArray::from_iter_values(xs.iter().map(|&x| {
            let mut wkb = vec![1, 1, 0, 0, 0];
            wkb.extend_from_slice(&x.to_le_bytes());
            wkb.extend_from_slice(&0.0_f64.to_le_bytes());
            wkb
        }))
    }

    async fn index_files(table: &Table) -> BTreeMap<i64, String> {
        let manager = table.snapshot_manager();
        let latest = manager.get_latest_snapshot().await.unwrap().unwrap();
        let path = manager.manifest_path(latest.index_manifest().unwrap());
        let entries = IndexManifest::read(table.file_io(), &path).await.unwrap();
        let count = entries.len();
        let by_start = entries
            .into_iter()
            .map(|entry| {
                let file = entry.index_file;
                let meta = file.global_index_meta.unwrap();
                (meta.row_range_start, file.file_name)
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(by_start.len(), count);
        by_start
    }

    async fn write_update(table: &Table, id: &str, batch: RecordBatch) {
        let update = table.new_write_builder().new_update().unwrap();
        let messages = update
            .update_by_arrow_with_row_id(vec![batch])
            .await
            .unwrap();
        TableCommit::new(table.clone(), id.into())
            .commit(messages)
            .await
            .unwrap();
    }

    for auto_index in [false, true] {
        let mut schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "geom",
                DataType::Geometry(GeometryType::new("EPSG:3857").unwrap()),
            )
            .option("row-tracking.enabled", "true")
            .option("data-evolution.enabled", "true")
            .option("global-index.column-update-action", "IGNORE")
            .option("scalar-index.search-mode", "fast")
            .option("rtree-index.records-per-file", "2");
        if auto_index {
            schema = schema
                .option("global-index.rtree.index-columns", "geom")
                .option("write-only", "false");
        }
        let table = Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "spatial_refresh"),
            format!("memory:/rtree-refresh-{auto_index}"),
            TableSchema::new(0, &schema.build().unwrap()),
            None,
        );
        // An update rewrites the projected column over its source file's range.
        // Use a separate source file for each shard so the second stays untouched.
        for (first, xs) in [(0, [10.0, 0.0]), (2, [0.0, 30.0])] {
            let batch = RecordBatch::try_new(
                crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
                vec![
                    Arc::new(Int32Array::from(vec![first, first + 1])),
                    Arc::new(points(&xs)),
                ],
            )
            .unwrap();
            let user = format!("insert-{first}");
            let mut writer = TableWrite::new(&table, user.clone()).unwrap();
            writer.write_arrow_batch(&batch).await.unwrap();
            TableCommit::new(table.clone(), user)
                .commit(writer.prepare_commit().await.unwrap())
                .await
                .unwrap();
        }
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_column("geom").with_index_type("rtree");
        if !auto_index {
            assert_eq!(builder.execute().await.unwrap(), 2);
        }

        let bounds = PredicateBuilder::new(table.schema().fields())
            .bbox_intersects("geom", 0.0, 0.0, 0.0, 0.0)
            .unwrap();
        assert_eq!(read_ids(&table, bounds.clone()).await, vec![1, 2]);
        let original = index_files(&table).await;
        assert_eq!(original.keys().copied().collect::<Vec<_>>(), [0, 2]);

        write_update(
            &table,
            "update-id",
            RecordBatch::try_from_iter([
                (
                    ROW_ID_FIELD_NAME,
                    Arc::new(Int64Array::from(vec![0])) as ArrayRef,
                ),
                ("id", Arc::new(Int32Array::from(vec![10])) as ArrayRef),
            ])
            .unwrap(),
        )
        .await;
        if !auto_index {
            assert_eq!(builder.execute().await.unwrap(), 0);
        }
        assert_eq!(index_files(&table).await, original);

        write_update(
            &table,
            "update-geometry",
            RecordBatch::try_from_iter([
                (
                    ROW_ID_FIELD_NAME,
                    Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef,
                ),
                ("geom", Arc::new(points(&[0.0, 100.0])) as ArrayRef),
            ])
            .unwrap(),
        )
        .await;
        if !auto_index {
            assert_eq!(builder.execute().await.unwrap(), 1);
        }
        let refreshed = index_files(&table).await;
        assert_ne!(refreshed[&0], original[&0]);
        assert_eq!(refreshed[&2], original[&2]);
        assert_eq!(read_ids(&table, bounds).await, vec![2, 10]);
        assert_eq!(builder.execute().await.unwrap(), 0);
    }
}

#[tokio::test]
async fn duplicate_sorted_index_builds_cannot_be_published_as_one_run() {
    for kind in ["btree", "bitmap"] {
        let table = table(false, false);
        append(
            &table,
            vec![1, 2],
            vec![Some("a"), Some("b")],
            vec![None; 2],
        )
        .await;
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_column("id").with_index_type(kind);
        let messages = builder.build().await.unwrap();
        let mut duplicates = messages.clone();
        duplicates.extend(builder.build().await.unwrap());
        let commit = TableCommit::new(table.clone(), "publish".into());
        let error = commit.commit(duplicates).await.unwrap_err();
        assert!(matches!(error, Error::DataInvalid { .. }), "{error}");
        commit.commit(messages).await.unwrap();
    }
}

// Java emits one commit message per rotated file. Row IDs in each file
// are relative to the start of the entire run.
async fn rotated_index_messages(table: &Table, kind: &str) -> Vec<CommitMessage> {
    sorted_index_messages(table, kind, &[&[Some("a")], &[Some("b")], &[Some("c")]]).await
}

async fn sorted_index_messages(
    table: &Table,
    kind: &str,
    pieces: &[&[Option<&str>]],
) -> Vec<CommitMessage> {
    sorted_messages_for_field(table, kind, 1, pieces).await
}

async fn sorted_messages_for_field<K: AsRef<[u8]>>(
    table: &Table,
    kind: &str,
    field: usize,
    pieces: &[&[Option<K>]],
) -> Vec<CommitMessage> {
    use crate::btree::{BTreeIndexWriter, BlockCompressionType};
    use crate::spec::{DataEvolutionIndexSourceMeta, GlobalIndexMeta, IndexFileMeta};
    use crate::table::bitmap_global_index_writer::BitmapGlobalIndexWriter;
    use crate::table::index_file_path::new_global_index_file_name;

    let snapshot_id = table
        .snapshot_manager()
        .get_latest_snapshot_id()
        .await
        .unwrap()
        .unwrap();
    let mut messages = Vec::new();
    let width: usize = pieces.iter().map(|keys| keys.len()).sum();
    let mut ids = 0i64..;
    for keys in pieces {
        let file_name = new_global_index_file_name(kind);
        let path = format!("{}/index/{file_name}", table.location());
        let output = table.file_io().new_output(&path).unwrap();
        let writer = output.writer().await.unwrap();
        let meta = if kind == "btree" {
            let mut writer = BTreeIndexWriter::new(writer, 64, BlockCompressionType::None);
            for (key, id) in keys.iter().zip(&mut ids) {
                writer
                    .write(key.as_ref().map(AsRef::as_ref), id)
                    .await
                    .unwrap();
            }
            writer.finish().await.unwrap().meta
        } else {
            let mut writer =
                BitmapGlobalIndexWriter::new(writer, 64, BlockCompressionType::None, |a, b| {
                    Ok(a.cmp(b))
                });
            for (key, id) in keys.iter().zip(&mut ids) {
                writer.write(key.as_ref().map(AsRef::as_ref), id).unwrap();
            }
            writer.finish().await.unwrap().meta
        };
        let mut message = CommitMessage::new(crate::spec::EMPTY_SERIALIZED_ROW.to_vec(), 0, vec![]);
        message.new_index_files.push(IndexFileMeta {
            index_type: kind.into(),
            file_name,
            file_size: table.file_io().get_status(&path).await.unwrap().size as i64,
            row_count: keys.len() as i64,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 0,
                row_range_end: width as i64 - 1,
                index_field_id: table.schema().fields()[field].id(),
                index_meta: Some(meta.serialize()),
                extra_field_ids: None,
                source_meta: Some(
                    DataEvolutionIndexSourceMeta::new_with_schema_id(snapshot_id, 0)
                        .unwrap()
                        .serialize(),
                ),
            }),
        });
        messages.push(message);
    }
    messages
}

#[tokio::test]
async fn bitmap_lookup_requires_all_key_files_for_a_row_range() {
    use crate::spec::{DataEvolutionIndexSourceMeta, Datum, IndexManifest};
    let table = table(false, false).copy_with_options(HashMap::from([(
        "deletion-vectors.enabled".into(),
        "true".into(),
    )]));
    append(
        &table,
        vec![1, 2, 3],
        vec![Some("a"), Some("b"), Some("c")],
        vec![None; 3],
    )
    .await;
    let messages = rotated_index_messages(&table, "bitmap").await;
    table
        .new_write_builder()
        .new_commit()
        .commit(messages)
        .await
        .unwrap();
    let snapshot = table.resolve_read_snapshot().await.unwrap().unwrap();
    let path = table
        .snapshot_manager()
        .manifest_path(snapshot.index_manifest().unwrap());
    let mut entries = IndexManifest::read(table.file_io(), &path).await.unwrap();
    let filter = PredicateBuilder::new(table.schema().fields())
        .equal("name", Datum::String("b".into()))
        .unwrap();
    let predicates = std::slice::from_ref(&filter);
    assert_eq!(
        GlobalIndexSchema::new(&table)
            .filter_entries(entries.clone(), predicates)
            .await
            .len(),
        3
    );
    // Transported search splits can carry a mixture of source metadata.
    let meta = entries[1].index_file.global_index_meta.as_mut().unwrap();
    meta.source_meta = Some(
        DataEvolutionIndexSourceMeta::new(snapshot.id())
            .unwrap()
            .serialize(),
    );
    assert!(GlobalIndexSchema::new(&table)
        .filter_entries(entries, predicates)
        .await
        .is_empty());
}

#[tokio::test]
async fn rotated_sorted_index_requires_all_physical_rows_before_publication() {
    for kind in ["btree", "bitmap"] {
        let table = table(false, false).copy_with_options(HashMap::from([(
            "deletion-vectors.enabled".into(),
            "true".into(),
        )]));
        append(
            &table,
            vec![1, 2, 3],
            vec![Some("a"), Some("b"), Some("c")],
            vec![None; 3],
        )
        .await;
        let messages = rotated_index_messages(&table, kind).await;
        let commit = TableCommit::new(table.clone(), "publish".into());
        let retry = rotated_index_messages(&table, kind).await;
        // The right number of records can still miss a row if two tasks
        // publish different attempts at the same fragment.
        let mixed = vec![messages[0].clone(), retry[0].clone(), messages[2].clone()];
        let error = commit.commit(mixed).await.unwrap_err();
        assert!(matches!(error, Error::DataInvalid { .. }), "{error}");
        let delete = table.new_write_builder().new_update().unwrap();
        commit
            .commit(delete.delete_by_row_id(vec![1]).await.unwrap())
            .await
            .unwrap();
        for count in [1, 2] {
            let error = commit.commit(messages[..count].to_vec()).await.unwrap_err();
            assert!(matches!(error, Error::DataInvalid { .. }), "{error}");
        }
        // The omitted row was live in the build snapshot.
        let mut sparse = messages.clone();
        sparse.remove(1);
        assert!(commit.commit(sparse).await.is_err());
        commit.commit(messages).await.unwrap();
        let predicates = PredicateBuilder::new(table.schema().fields());
        for (key, expected) in [("a", vec![1]), ("b", vec![]), ("c", vec![3])] {
            let predicate = predicates.equal("name", Datum::String(key.into())).unwrap();
            assert_eq!(read_ids(&table, predicate).await, expected);
        }
    }
}

#[tokio::test]
async fn spark_sorted_index_can_omit_only_rows_deleted_in_the_build_snapshot() {
    for kind in ["btree", "bitmap"] {
        for deleted in [vec![1], vec![0, 1]] {
            let table = table(false, false).copy_with_options(HashMap::from([(
                "deletion-vectors.enabled".into(),
                "true".into(),
            )]));
            append(
                &table,
                vec![1, 2, 3],
                vec![Some("a"), Some("b"), Some("c")],
                vec![None; 3],
            )
            .await;
            let commit = TableCommit::new(table.clone(), "publish".into());
            let delete = table.new_write_builder().new_update().unwrap();
            commit
                .commit(delete.delete_by_row_id(deleted.clone()).await.unwrap())
                .await
                .unwrap();
            let mut messages = rotated_index_messages(&table, kind).await;
            let error = commit
                .commit(messages[..3 - deleted.len()].to_vec())
                .await
                .unwrap_err();
            assert!(matches!(error, Error::DataInvalid { .. }), "{error}");
            for row_id in deleted.into_iter().rev() {
                messages.remove(row_id as usize);
            }
            commit.commit(messages).await.unwrap();
            let predicate = PredicateBuilder::new(table.schema().fields())
                .equal("name", Datum::String("c".into()))
                .unwrap();
            assert_eq!(read_ids(&table, predicate).await, vec![3]);
        }
    }
}

#[tokio::test]
async fn sparse_sorted_index_accepts_a_deleted_row_across_the_u32_boundary() {
    // Only the upper 32-bit bucket contains a deletion. Seeking to the start
    // of the run must still find it, even though its low bits are smaller.
    let start = (1_i64 << 32) - 2;
    let names = [Some("a"), Some("b"), Some("c"), Some("d"), Some("e")];
    for kind in ["btree", "bitmap"] {
        let table = table(false, false).copy_with_options(HashMap::from([(
            "deletion-vectors.enabled".into(),
            "true".into(),
        )]));
        let mut data =
            prepare_append(&table, vec![1, 2, 3, 4, 5], names.to_vec(), vec![None; 5]).await;
        data[0].new_files[0].first_row_id = Some(start);
        let commit = table.new_write_builder().new_commit();
        commit.commit(data).await.unwrap();
        let delete = table.new_write_builder().new_update().unwrap();
        commit
            .commit(delete.delete_by_row_id([start + 3]).await.unwrap())
            .await
            .unwrap();

        // Omit "d" while keeping the local row ID of "e" at 4.
        let mut messages =
            sorted_index_messages(&table, kind, &[&names[..3], &names[3..4], &names[4..]]).await;
        messages.remove(1);
        for message in &mut messages {
            let meta = message.new_index_files[0]
                .global_index_meta
                .as_mut()
                .unwrap();
            meta.row_range_start += start;
            meta.row_range_end += start;
        }
        commit.commit(messages).await.unwrap();

        let predicates = PredicateBuilder::new(table.schema().fields());
        for (key, expected) in [("d", vec![]), ("e", vec![5])] {
            let predicate = predicates.equal("name", Datum::String(key.into())).unwrap();
            assert_eq!(read_ids(&table, predicate).await, expected);
        }
    }
}

#[tokio::test]
async fn rotated_index_without_source_cannot_hide_a_concurrent_update() {
    for kind in ["btree", "bitmap"] {
        let table = table(false, false);
        append(
            &table,
            vec![1, 2, 3],
            vec![Some("a"), Some("b"), Some("c")],
            vec![None; 3],
        )
        .await;
        let mut messages = rotated_index_messages(&table, kind).await;
        for message in &mut messages {
            message.new_index_files[0]
                .global_index_meta
                .as_mut()
                .unwrap()
                .source_meta = None;
        }
        let commit = TableCommit::new(table.clone(), "publish".into());
        commit
            .commit(update_name(&table, "changed").await)
            .await
            .unwrap();
        let error = commit.commit(messages).await.unwrap_err();
        assert!(matches!(error, Error::DataInvalid { .. }), "{error}");
        let predicate = PredicateBuilder::new(table.schema().fields())
            .equal("name", Datum::String("changed".into()))
            .unwrap();
        assert_eq!(read_ids(&table, predicate).await, vec![1]);
    }
}

#[tokio::test]
async fn rotated_run_requires_complete_source_snapshot_history() {
    for missing in [1, 2] {
        let table = table(false, false);
        append(
            &table,
            vec![1, 2, 3],
            vec![Some("a"), Some("b"), Some("c")],
            vec![None; 3],
        )
        .await;
        let messages = rotated_index_messages(&table, "btree").await;
        append(&table, vec![4], vec![Some("d")], vec![None]).await;
        append(&table, vec![5], vec![Some("e")], vec![None]).await;
        table
            .snapshot_manager()
            .delete_snapshot(missing)
            .await
            .unwrap();
        let commit = TableCommit::new(table.clone(), "publish".into());
        let error = commit.commit(messages).await.unwrap_err();
        assert!(
            matches!(error, Error::SnapshotNotExist { snapshot_id } if snapshot_id == missing),
            "{error}"
        );
    }
}

#[tokio::test]
async fn sorted_run_must_be_retired_as_a_whole() {
    for kind in ["btree", "bitmap"] {
        // Row tracking enables the build even when DE reads are disabled.
        for de in [true, false] {
            let table = table(false, false).copy_with_options(HashMap::from([(
                "data-evolution.enabled".into(),
                de.to_string(),
            )]));
            append(
                &table,
                vec![1, 2, 3],
                vec![Some("a"), Some("b"), Some("c")],
                vec![None; 3],
            )
            .await;
            let mut messages = rotated_index_messages(&table, kind).await;
            let commit = TableCommit::new(table.clone(), "publish".into());
            commit.commit(messages.clone()).await.unwrap();
            for message in &mut messages {
                message.deleted_index_files = std::mem::take(&mut message.new_index_files);
            }
            let error = commit.commit(vec![messages[1].clone()]).await.unwrap_err();
            assert!(error.to_string().contains("partial"), "{error}");
            let predicate = PredicateBuilder::new(table.schema().fields())
                .equal("name", Datum::String("b".into()))
                .unwrap();
            assert_eq!(read_ids(&table, predicate.clone()).await, vec![2]);

            // Retire the old run together with all the pieces of its replacement.
            let mut replacement = rotated_index_messages(&table, kind).await;
            replacement.extend(messages);
            commit.commit(replacement).await.unwrap();
            assert_eq!(read_ids(&table, predicate).await, vec![2]);
        }
    }
}

#[tokio::test]
async fn sorted_type_casing_cannot_bypass_coverage_or_retained_overlap() {
    for kind in ["btree", "bitmap"] {
        let table = table(false, false);
        append(
            &table,
            vec![1, 2, 3],
            vec![Some("a"), Some("b"), Some("c")],
            vec![None; 3],
        )
        .await;
        let mut messages = rotated_index_messages(&table, kind).await;
        messages[0].new_index_files[0].index_type = kind.to_ascii_uppercase();
        let commit = TableCommit::new(table.clone(), "publish".into());
        let error = commit.commit(vec![messages[0].clone()]).await.unwrap_err();
        assert!(matches!(error, Error::DataInvalid { .. }), "{error}");
        commit.commit(messages.clone()).await.unwrap();
        let manager = table.snapshot_manager();
        let latest = manager.get_latest_snapshot().await.unwrap().unwrap();
        let path = manager.manifest_path(latest.index_manifest().unwrap());
        let entries = crate::spec::IndexManifest::read(table.file_io(), &path)
            .await
            .unwrap();
        assert_eq!(entries.len(), 3);
        assert!(entries
            .iter()
            .all(|entry| entry.index_file.index_type == kind));
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_column("name").with_index_type(kind);
        assert!(builder.build().await.unwrap().is_empty());
        let mut retry = rotated_index_messages(&table, kind).await;
        for message in &mut retry {
            message.new_index_files[0].index_type = kind.to_ascii_uppercase();
        }
        let error = commit.commit(retry).await.unwrap_err();
        assert!(
            error.to_string().contains("overlapping row range"),
            "{error}"
        );

        // The original mixed-case descriptors must still retire every file
        // when the indexed column changes in the same commit.
        for message in &mut messages {
            message.deleted_index_files = std::mem::take(&mut message.new_index_files);
        }
        messages.extend(update_name(&table, "changed").await);
        commit.commit(messages).await.unwrap();
        let latest = manager.get_latest_snapshot().await.unwrap().unwrap();
        assert!(latest.index_manifest().is_none());
    }
}

#[tokio::test]
async fn complete_sorted_file_requires_valid_source_and_index_metadata() {
    for kind in ["btree", "bitmap"] {
        let table = table(false, false);
        append(
            &table,
            vec![1, 2],
            vec![Some("a"), Some("b")],
            vec![None; 2],
        )
        .await;
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_column("name").with_index_type(kind);
        let messages = builder.build().await.unwrap();
        let commit = TableCommit::new(table.clone(), "publish".into());
        for missing in ["global", "both", "bounds", "asymmetric", "no keys or nulls"] {
            let mut invalid = messages.clone();
            let file = &mut invalid[0].new_index_files[0];
            if missing == "global" {
                file.global_index_meta = None;
            } else {
                let meta = file.global_index_meta.as_mut().unwrap();
                if missing == "both" {
                    meta.source_meta = None;
                }
                use crate::btree::BTreeIndexMeta;
                meta.index_meta = match missing {
                    "asymmetric" => {
                        Some(BTreeIndexMeta::new(None, Some(vec![1]), true).serialize())
                    }
                    "no keys or nulls" => Some(BTreeIndexMeta::new(None, None, false).serialize()),
                    _ => None,
                };
            }
            let error = commit.commit(invalid).await.unwrap_err();
            assert!(
                matches!(error, Error::DataInvalid { .. }),
                "{missing}: {error}"
            );
        }
        commit
            .commit(update_name(&table, "changed").await)
            .await
            .unwrap();
        for source in [None, Some(vec![1])] {
            let mut invalid = messages.clone();
            invalid[0].new_index_files[0]
                .global_index_meta
                .as_mut()
                .unwrap()
                .source_meta = source;
            assert!(matches!(
                commit.commit(invalid).await,
                Err(Error::DataInvalid { .. })
            ));
        }
        let error = commit.commit(messages).await.unwrap_err();
        assert!(matches!(error, Error::CommitConflict { .. }), "{error}");
        assert!(
            error.to_string().contains("indexed values changed"),
            "{error}"
        );
        let predicate = PredicateBuilder::new(table.schema().fields())
            .equal("name", Datum::String("changed".into()))
            .unwrap();
        assert_eq!(read_ids(&table, predicate).await, vec![1]);
    }
}

#[tokio::test]
async fn legacy_sorted_bounds_preserve_empty_strings_and_nulls() {
    for kind in ["btree", "bitmap"] {
        for second in [Some(""), None] {
            let table = table(false, false);
            append(
                &table,
                vec![1, 2, 3],
                vec![None, second, Some("c")],
                vec![None; 3],
            )
            .await;
            let mut messages =
                sorted_index_messages(&table, kind, &[&[None, second], &[Some("c")]]).await;
            // Legacy Java encoded both absent and zero-length keys with length zero.
            let meta = messages[0].new_index_files[0]
                .global_index_meta
                .as_mut()
                .unwrap();
            meta.index_meta = Some(vec![0, 0, 0, 0, 0, 0, 0, 0, 1]);
            TableCommit::new(table.clone(), "publish".into())
                .commit(messages)
                .await
                .unwrap();
            let predicates = PredicateBuilder::new(table.schema().fields());
            let empty = predicates
                .equal("name", Datum::String(String::new()))
                .unwrap();
            assert_eq!(
                read_ids(&table, empty).await,
                if second.is_some() { vec![2] } else { vec![] }
            );
            let nulls = predicates.is_null("name").unwrap();
            assert_eq!(
                read_ids(&table, nulls).await,
                if second.is_some() {
                    vec![1]
                } else {
                    vec![1, 2]
                }
            );
        }
    }
}

#[tokio::test]
async fn staged_indexes_reject_target_column_changes_and_preserve_files() {
    for kind in ["btree", "bitmap"] {
        for same_commit in [false, true] {
            let table = table(false, false);
            append(
                &table,
                vec![1, 2],
                vec![Some("a"), Some("b")],
                vec![None; 2],
            )
            .await;
            let mut builder = table.new_global_index_build_builder();
            builder.with_index_column("name").with_index_type(kind);
            let mut messages = builder.build().await.unwrap();
            let file = messages[0].new_index_files[0].clone();
            let updates = update_name(&table, "changed").await;
            let commit = TableCommit::new(table.clone(), "publish".into());
            if same_commit {
                messages.extend(updates);
            } else {
                commit.commit(updates).await.unwrap();
            }
            let before = table
                .snapshot_manager()
                .get_latest_snapshot()
                .await
                .unwrap()
                .unwrap()
                .id();
            assert!(commit
                .commit(messages)
                .await
                .unwrap_err()
                .to_string()
                .contains("Global index source conflict"));
            assert_eq!(
                table
                    .snapshot_manager()
                    .get_latest_snapshot()
                    .await
                    .unwrap()
                    .unwrap()
                    .id(),
                before
            );
            assert!(table
                .file_io()
                .exists(&format!("{}/index/{}", table.location(), file.file_name))
                .await
                .unwrap());
        }
    }
}

#[tokio::test]
async fn staged_indexes_reject_deleted_partial_columns_and_removed_source_ranges() {
    for kind in ["btree", "bitmap"] {
        for remove_all in [false, true] {
            let table = table(false, false);
            append(
                &table,
                vec![1, 2],
                vec![Some("a"), Some("b")],
                vec![None; 2],
            )
            .await;
            let updates = update_name(&table, "changed").await;
            let commit = TableCommit::new(table.clone(), "update".into());
            commit.commit(updates.clone()).await.unwrap();
            let mut builder = table.new_global_index_build_builder();
            builder.with_index_column("name").with_index_type(kind);
            let messages = builder.build().await.unwrap();
            if remove_all {
                commit.overwrite(vec![], None).await.unwrap();
            } else {
                let deletions = updates
                    .into_iter()
                    .map(|update| {
                        let mut message =
                            CommitMessage::new(update.partition, update.bucket, vec![]);
                        message.deleted_files = update.new_files;
                        message
                    })
                    .collect();
                commit.commit(deletions).await.unwrap();
            }
            let error = commit.commit(messages).await.unwrap_err().to_string();
            assert!(
                error.contains(if remove_all {
                    "Global index row ID existence conflict"
                } else {
                    "Global index source conflict"
                }),
                "{error}"
            );
        }
    }
}

#[tokio::test]
async fn staged_index_survives_append_and_unrelated_column_update() {
    let table = table(false, false);
    append(
        &table,
        vec![1, 2],
        vec![Some("a"), Some("b")],
        vec![None; 2],
    )
    .await;
    let mut builder = table.new_global_index_build_builder();
    builder.with_index_column("name");
    let messages = builder.build().await.unwrap();
    assert_eq!(
        crate::spec::DataEvolutionIndexSourceMeta::deserialize(
            messages[0].new_index_files[0]
                .global_index_meta
                .as_ref()
                .unwrap()
                .source_meta
                .as_ref()
                .unwrap()
        )
        .unwrap()
        .scan_snapshot_id(),
        1
    );
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("_ROW_ID", ArrowType::Int64, false),
            Field::new("id", ArrowType::Int32, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int32Array::from(vec![10])),
        ],
    )
    .unwrap();
    let updates = table
        .new_write_builder()
        .new_update()
        .unwrap()
        .update_by_arrow_with_row_id(vec![batch])
        .await
        .unwrap();
    let commit = TableCommit::new(table.clone(), "data".into());
    commit.commit(updates).await.unwrap();
    append(&table, vec![3], vec![Some("a")], vec![None]).await;
    commit.commit(messages).await.unwrap();
    let predicate = PredicateBuilder::new(table.schema().fields())
        .equal("name", Datum::String("a".into()))
        .unwrap();
    assert_eq!(read_ids(&table, predicate).await, vec![3, 10]);
}

#[tokio::test]
async fn equivalent_empty_partition_encodings_share_source_checks() {
    for partition in [
        vec![],
        vec![0, 0, 0, 0],
        crate::spec::EMPTY_SERIALIZED_ROW.to_vec(),
    ] {
        for changed in [false, true] {
            let table = table(false, false);
            append(&table, vec![1], vec![Some("a")], vec![None]).await;
            let mut builder = table.new_global_index_build_builder();
            builder.with_index_column("name");
            let mut messages = builder.build().await.unwrap();
            for message in &mut messages {
                message.partition = partition.clone();
            }
            let commit = TableCommit::new(table.clone(), "publish".into());
            if changed {
                commit
                    .commit(update_name(&table, "changed").await)
                    .await
                    .unwrap();
                assert!(commit
                    .commit(messages)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("Global index source conflict"));
            } else {
                commit.commit(messages).await.unwrap();
                let predicate = PredicateBuilder::new(table.schema().fields())
                    .equal("name", Datum::String("a".into()))
                    .unwrap();
                assert_eq!(read_ids(&table, predicate).await, vec![1]);
            }
        }
    }
}

#[tokio::test]
async fn sorted_build_validates_parallelism_before_planning() {
    let key = "global-index.build.parallelism";
    let table = table(false, false).copy_with_options(HashMap::from([(key.into(), "0".into())]));
    for kind in ["btree", "bitmap"] {
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_column("id").with_index_type(kind);
        assert!(builder.build().await.unwrap_err().to_string().contains(key));
        for value in ["-1", "invalid"] {
            builder.with_options(HashMap::from([(key.into(), value.into())]));
            assert!(builder.build().await.unwrap_err().to_string().contains(key));
        }
        builder.with_options(HashMap::from([(key.into(), "1".into())]));
        assert!(builder.build().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn parallel_sorted_build_overlaps_index_writes_and_preserves_plan_order() {
    use opendal::{services::MemoryConfig, Operator};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Barrier;

    #[derive(Debug)]
    struct Storage {
        op: Operator,
        opens: AtomicUsize,
        writers: Barrier,
    }

    #[async_trait::async_trait]
    impl crate::io::FileIOProvider for Storage {
        async fn create(&self, path: &str) -> Result<(Operator, String)> {
            if path.ends_with(".index") && self.opens.fetch_add(1, Ordering::SeqCst) < 2 {
                // The first writer can't finish until a second shard starts writing.
                self.writers.wait().await;
            }
            Ok((
                self.op.clone(),
                path.strip_prefix("memory:/").unwrap().into(),
            ))
        }
    }

    for kind in ["btree", "bitmap"] {
        let base = table(false, true);
        let storage = Arc::new(Storage {
            op: Operator::from_config(MemoryConfig::default()).unwrap(),
            opens: AtomicUsize::new(0),
            writers: Barrier::new(2),
        });
        let table = Table::new(
            base.file_io().clone().with_provider(storage.clone()),
            base.identifier().clone(),
            base.location().into(),
            base.schema().clone(),
            None,
        );
        append(&table, (0..6).collect(), vec![None; 6], vec![None; 6]).await;
        let mut builder = table.new_global_index_build_builder();
        builder
            .with_index_column("id")
            .with_index_type(kind)
            .with_options(HashMap::from([(
                "global-index.build.parallelism".into(),
                "2".into(),
            )]));
        let messages = tokio::time::timeout(std::time::Duration::from_secs(10), builder.build())
            .await
            .expect("two index shards must run concurrently")
            .unwrap();
        assert!(storage.opens.load(Ordering::SeqCst) >= 2);
        let starts: Vec<_> = messages
            .iter()
            .map(|message| {
                let file = &message.new_index_files[0];
                assert!(file.external_path.is_some());
                file.global_index_meta.as_ref().unwrap().row_range_start
            })
            .collect();
        assert_eq!(starts, [0, 2, 4]);
    }
}

#[tokio::test]
async fn prepared_files_are_invisible_until_explicit_commit() {
    for kind in ["btree", "bitmap"] {
        let table = table(false, false);
        append(
            &table,
            vec![3, 1, 2, 4],
            vec![Some("c"), Some("a"), None, Some("a")],
            vec![None; 4],
        )
        .await;
        let before = table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap();
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_column("name").with_index_type(kind);
        let messages = builder.build().await.unwrap();
        assert_eq!(messages.len(), 2);
        assert!(messages
            .iter()
            .all(|m| m.new_files.is_empty() && m.new_index_files.len() == 1));
        let after_build = table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before.id(), after_build.id());
        assert!(after_build.index_manifest().is_none());
        for message in &messages {
            let file = &message.new_index_files[0];
            assert_eq!(file.index_type, kind);
            assert_eq!(file.row_count, 2);
            assert!(table
                .file_io()
                .exists(&format!("{}/index/{}", table.location(), file.file_name))
                .await
                .unwrap());
            assert_eq!(
                CommitMessage::deserialize(14, &message.serialize().unwrap())
                    .unwrap()
                    .new_index_files,
                message.new_index_files
            );
        }
        TableCommit::new(table.clone(), "publish".into())
            .commit(messages)
            .await
            .unwrap();
        let after = table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.id(), before.id() + 1);
        assert!(after.index_manifest().is_some());
        let predicate = PredicateBuilder::new(table.schema().fields())
            .equal("name", Datum::String("a".into()))
            .unwrap();
        assert_eq!(read_ids(&table, predicate).await, vec![1, 4]);
        assert!(builder.build().await.unwrap().is_empty());
        assert_eq!(builder.execute().await.unwrap(), 0);
        assert_eq!(
            table
                .snapshot_manager()
                .get_latest_snapshot()
                .await
                .unwrap()
                .unwrap()
                .id(),
            after.id()
        );
    }
}

#[tokio::test]
async fn caller_can_abort_prepared_files_without_changing_snapshot() {
    for kind in ["btree", "bitmap"] {
        let table = table(false, true);
        append(&table, vec![1, 2], vec![Some("a"), None], vec![None; 2]).await;
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_column("name").with_index_type(kind);
        let messages = builder.build().await.unwrap();
        let path = messages[0].new_index_files[0]
            .external_path
            .as_ref()
            .unwrap();
        assert!(path.starts_with(
            table
                .schema()
                .options()
                .get("global-index.external-path")
                .unwrap()
        ));
        assert!(table.file_io().exists(path).await.unwrap());
        assert!(!table
            .file_io()
            .exists(&format!(
                "{}/index/{}",
                table.location(),
                messages[0].new_index_files[0].file_name
            ))
            .await
            .unwrap());
        TableCommit::new(table.clone(), "discard".into())
            .abort(&messages)
            .await
            .unwrap();
        assert!(!table.file_io().exists(path).await.unwrap());
        assert_eq!(
            table
                .snapshot_manager()
                .get_latest_snapshot()
                .await
                .unwrap()
                .unwrap()
                .id(),
            1
        );
        let replacements = builder.build().await.unwrap();
        TableCommit::new(table.clone(), "publish".into())
            .commit(replacements)
            .await
            .unwrap();
        let predicate = PredicateBuilder::new(table.schema().fields())
            .is_null("name")
            .unwrap();
        assert_eq!(read_ids(&table, predicate).await, vec![2]);
    }
}

#[tokio::test]
async fn partition_builds_only_cover_selected_partitions_and_new_rows() {
    for kind in ["btree", "bitmap"] {
        let table = table(true, false);
        append(
            &table,
            vec![1, 2, 3],
            vec![Some("a"), Some("b"), Some("c")],
            vec![Some(0), Some(1), None],
        )
        .await;
        let predicates = PredicateBuilder::new(table.schema().fields());
        let selected = predicates.equal("pt", Datum::Int(1)).unwrap();
        let mut builder = table.new_global_index_build_builder();
        builder
            .with_index_column("id")
            .with_index_type(kind)
            .with_partition_filter(selected.clone())
            .unwrap();
        let first = builder.build().await.unwrap();
        assert_eq!(
            first
                .iter()
                .map(|m| m.new_index_files.iter().map(|f| f.row_count).sum::<i64>())
                .sum::<i64>(),
            1
        );
        TableCommit::new(table.clone(), "partition-one".into())
            .commit(first)
            .await
            .unwrap();
        assert!(builder.build().await.unwrap().is_empty());
        append(
            &table,
            vec![4, 5],
            vec![Some("d"), Some("e")],
            vec![Some(1), Some(0)],
        )
        .await;
        assert_eq!(builder.execute().await.unwrap(), 1);
        assert!(builder.build().await.unwrap().is_empty());

        let mut all = table.new_global_index_build_builder();
        all.with_index_column("id").with_index_type(kind);
        let remaining = all.build().await.unwrap();
        assert_eq!(
            remaining
                .iter()
                .flat_map(|m| &m.new_index_files)
                .map(|f| f.row_count)
                .sum::<i64>(),
            3
        );
        TableCommit::new(table.clone(), "all-partitions".into())
            .commit(remaining)
            .await
            .unwrap();
        assert!(all.build().await.unwrap().is_empty());
        assert_eq!(read_ids(&table, selected).await, vec![2, 4]);
    }
}

#[tokio::test]
async fn empty_and_disjoint_partition_builds_publish_nothing() {
    let table = table(true, false);
    let mut builder = table.new_global_index_build_builder();
    builder.with_index_column("id");
    assert!(builder.build().await.unwrap().is_empty());
    assert_eq!(builder.execute().await.unwrap(), 0);
    assert!(table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .is_none());
    append(&table, vec![1], vec![Some("a")], vec![Some(1)]).await;
    let predicates = PredicateBuilder::new(table.schema().fields());
    for value in [1, 2] {
        builder
            .with_partition_filter(predicates.equal("pt", Datum::Int(value)).unwrap())
            .unwrap();
    }
    assert!(builder.build().await.unwrap().is_empty());
    assert_eq!(builder.execute().await.unwrap(), 0);
    assert_eq!(
        table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap()
            .id(),
        1
    );
    let data_filter = predicates.equal("id", Datum::Int(1)).unwrap();
    assert!(builder.with_partition_filter(data_filter).is_err());
    let unpartitioned = self::table(false, false);
    let filter = PredicateBuilder::new(unpartitioned.schema().fields())
        .is_null("pt")
        .unwrap();
    assert!(unpartitioned
        .new_global_index_build_builder()
        .with_partition_filter(filter)
        .is_err());
}

#[tokio::test]
async fn single_sorted_shard_overlaps_source_reads_and_preserves_row_ids() {
    use crate::table::maintenance_test_utils::table as counted_table;

    for kind in ["btree", "bitmap"] {
        let (table, counter) = counted_table(table(false, false).schema().clone()).await;
        for id in [17, 3] {
            append(&table, vec![id], vec![None], vec![None]).await;
        }
        let paths = counter
            .observed_paths()
            .into_iter()
            .filter(|path| path.ends_with(".parquet"))
            .collect::<Vec<_>>();
        assert_eq!(paths.len(), 2);
        counter.watch(paths);
        let paused = counter.pause_watched_reads();
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_column("id").with_index_type(kind);
        // Hold both files at open to distinguish overlap from serial reads.
        let (built, _) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(builder.execute(), async {
                paused.started.acquire_many(2).await.unwrap().forget();
                assert!(counter.counts().values().all(|&count| count == 1));
                counter.watch(vec![]);
                paused.release.add_permits(2);
            })
        })
        .await
        .expect("one index shard should read independent source splits concurrently");
        assert_eq!(built.unwrap(), 1);
        let predicate = PredicateBuilder::new(table.schema().fields())
            .equal("id", Datum::Int(3))
            .unwrap();
        let (plan, ids) = plan_and_read_ids(&table, predicate).await;
        assert_eq!(ids, [3]);
        assert!(plan.splits().iter().all(|s| s.row_ranges().is_some()));
    }
}
