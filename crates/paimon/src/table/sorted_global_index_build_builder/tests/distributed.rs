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

use super::super::array_row_tests;
use super::*;
use crate::spec::{DataEvolutionIndexSourceMeta, GeometryType};
use crate::table::{GlobalIndexBuildShard, COMMIT_MESSAGE_SERIALIZER_VERSION};
use arrow_array::BinaryArray;

async fn write(table: &Table, batch: &RecordBatch) {
    let mut writer = TableWrite::new(table, "seed".into()).unwrap();
    writer.write_arrow_batch(batch).await.unwrap();
    TableCommit::new(table.clone(), "seed".into())
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
}

async fn publish(table: &Table, plan: &GlobalIndexBuildPlan) {
    let plan: GlobalIndexBuildPlan =
        serde_json::from_slice(&serde_json::to_vec(plan).unwrap()).unwrap();
    let mut messages = plan.replacement_messages();
    let worker = table.copy_with_options(HashMap::from([(
        "sorted-index.records-per-file".into(),
        "invalid".into(),
    )]));
    let mut builder = worker.new_global_index_build_builder();
    builder
        .with_index_type("unknown")
        .with_index_column("missing");
    for shard in plan.shards().into_iter().rev() {
        let shard: GlobalIndexBuildShard =
            serde_json::from_slice(&serde_json::to_vec(&shard).unwrap()).unwrap();
        let built = builder.build_shard(&shard).await.unwrap();
        assert_eq!(built.len(), 1);
        assert!(built[0].deleted_index_files.is_empty());
        let file = &built[0].new_index_files[0];
        let meta = file.global_index_meta.as_ref().unwrap();
        assert_eq!(
            RowRange::new(meta.row_range_start, meta.row_range_end),
            shard.row_range()
        );
        let source =
            DataEvolutionIndexSourceMeta::deserialize(meta.source_meta.as_ref().unwrap()).unwrap();
        assert_eq!(source.scan_snapshot_id(), shard.snapshot_id());
        assert_eq!(source.source_schema_id(), table.schema().id());
        messages.extend(built);
    }
    TableCommit::new(table.clone(), "publish".into())
        .commit_if_latest_snapshot(messages, plan.snapshot_id().unwrap())
        .await
        .unwrap();
}

async fn scalar_table() -> Table {
    scalar_table_with_options(HashMap::new()).await
}

async fn scalar_table_with_options(options: HashMap<String, String>) -> Table {
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("a,b", DataType::VarChar(VarCharType::string_type()))
        .column("rank", DataType::Int(IntType::new()))
        .column(
            "geom",
            DataType::Geometry(GeometryType::new("EPSG:3857").unwrap()),
        )
        .options(table_options("10"))
        .option("scalar-index.search-mode", "fast")
        .option("fm-index.locate-cost-ratio", "1")
        .option("fields.geom.index-options", r#"{"records-per-file":2}"#)
        .options(options)
        .build()
        .unwrap();
    let table = Table::new(
        FileIOBuilder::new("memory").build().unwrap(),
        Identifier::new("default", "distributed"),
        format!("memory:/distributed-{}", uuid::Uuid::new_v4()),
        TableSchema::new(0, &schema),
        None,
    );
    let points = BinaryArray::from_iter_values([0., 8., 1., 9.].into_iter().map(|x: f64| {
        let mut point = vec![1, 1, 0, 0, 0];
        point.extend(x.to_le_bytes());
        point.extend(x.to_le_bytes());
        point
    }));
    let batch = RecordBatch::try_new(
        crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
        vec![
            Arc::new(Int32Array::from_iter_values(0..4)),
            Arc::new(StringArray::from(vec!["alpha", "beta", "alpha", "beta"])),
            Arc::new(Int32Array::from(vec![1, 1, 2, 2])),
            Arc::new(points),
        ],
    )
    .unwrap();
    write(&table, &batch).await;
    table
}

#[tokio::test]
async fn scalar_shards_preserve_columns_options_and_query_results() {
    for (kind, columns) in [
        ("btree", vec!["rank"]),
        ("btree", vec!["a,b"]),
        ("btree", vec!["a,b", "rank", "id"]),
        ("bitmap", vec!["a,b"]),
        ("fm", vec!["a,b"]),
        ("rtree", vec!["geom"]),
    ] {
        let table = scalar_table().await;
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_type(kind);
        if columns.len() == 1 {
            builder.with_index_column(columns[0]);
        } else {
            builder.with_index_columns(&columns);
        }
        if kind != "rtree" {
            builder.with_options(HashMap::from([(
                "sorted-index.records-per-file".into(),
                "2".into(),
            )]));
        }
        let plan = builder.plan().await.unwrap();
        assert_eq!(plan.snapshot_id(), Some(1));
        let shards = plan.shards();
        assert_eq!(
            shards
                .iter()
                .map(GlobalIndexBuildShard::row_range)
                .collect::<Vec<_>>(),
            [RowRange::new(0, 1), RowRange::new(2, 3)]
        );
        assert!(plan.replacement_messages().is_empty());
        for json in [
            serde_json::to_value(&plan).unwrap(),
            serde_json::to_value(&shards[0]).unwrap(),
        ] {
            let context = &json["context"];
            assert_eq!(context["column"], columns[0]);
            if columns.len() == 1 {
                assert!(context.get("extra_columns").is_none());
            } else {
                assert_eq!(context["extra_columns"], serde_json::json!(["rank", "id"]));
            }
        }
        publish(&table, &plan).await;
        let current = builder.plan().await.unwrap();
        assert!(current.shards().is_empty());
        assert!(current.replacement_messages().is_empty());
        let predicates = PredicateBuilder::new(table.schema().fields());
        let equal = || {
            predicates
                .equal("a,b", Datum::String("alpha".into()))
                .unwrap()
        };
        let (predicate, expected) = match kind {
            "rtree" => (
                predicates.bbox_intersects("geom", 0., 0., 1., 1.).unwrap(),
                vec![0, 2],
            ),
            "fm" => (
                predicates
                    .contains("a,b", Datum::String("lph".into()))
                    .unwrap(),
                vec![0, 2],
            ),
            "btree" if columns[0] == "rank" => {
                (predicates.equal("rank", Datum::Int(2)).unwrap(), vec![2, 3])
            }
            "btree" if columns.len() > 1 => {
                let (_, entries) = composite_entries(&table).await;
                assert!(entries.iter().all(|entry| entry
                    .index_file
                    .global_index_meta
                    .as_ref()
                    .unwrap()
                    .extra_field_ids
                    .as_deref()
                    == Some(&[2, 0])));
                (
                    Predicate::and(vec![
                        equal(),
                        predicates.equal("rank", Datum::Int(2)).unwrap(),
                        predicates.equal("id", Datum::Int(2)).unwrap(),
                    ]),
                    vec![2],
                )
            }
            _ => (equal(), vec![0, 2]),
        };
        assert_eq!(
            scan_ids(&table, predicate).await,
            expected,
            "{kind} {columns:?}"
        );
    }
}

#[tokio::test]
async fn rtree_builds_ignore_inherited_centroid_extra_fields() {
    let extra_fields = r#"{"id":"bitmap"}"#;
    let table = scalar_table_with_options(HashMap::from([
        ("extra_fields".into(), extra_fields.into()),
        ("global-index.rtree.index-columns".into(), "geom".into()),
        ("write-only".into(), "false".into()),
    ]))
    .await;
    let (snapshot, entries) = composite_entries(&table).await;
    assert_eq!(snapshot.id(), 2);
    assert_eq!(entries.len(), 2);
    assert!(entries
        .iter()
        .all(|entry| entry.index_file.index_type == "rtree"));

    // Clear automatic coverage so both explicit builds have real work.
    table
        .new_global_index_drop_builder()
        .with_index_type("rtree")
        .with_index_column("geom")
        .execute()
        .await
        .unwrap();
    let mut builder = table.new_global_index_build_builder();
    builder.with_index_type("rtree").with_index_column("geom");
    let local = builder.build().await.unwrap();
    assert_eq!(local.len(), 2);
    table
        .new_write_builder()
        .new_commit()
        .abort(&local)
        .await
        .unwrap();

    let plan = builder.plan().await.unwrap();
    assert_eq!(plan.shards().len(), 2);
    let context = &serde_json::to_value(&plan).unwrap()["context"];
    assert_eq!(context["schema"]["options"]["extra_fields"], extra_fields);
    assert!(context["options"].get("extra_fields").is_none());
    assert_eq!(context["options"]["rtree-index.records-per-file"], "2");
    publish(&table, &plan).await;

    let mut shard = serde_json::to_value(&plan.shards()[0]).unwrap();
    shard["context"]["options"]["extra_fields"] = extra_fields.into();
    let tampered = serde_json::from_value(shard).unwrap();
    builder.with_options(HashMap::from([(
        "extra_fields".into(),
        extra_fields.into(),
    )]));
    for error in [
        builder.plan().await.unwrap_err(),
        builder.build().await.unwrap_err(),
        builder.build_shard(&tampered).await.unwrap_err(),
    ] {
        assert!(error.to_string().contains("extra_fields"), "{error}");
    }
}

#[tokio::test]
async fn legacy_unpartitioned_shard_produces_a_serializable_commit_message() {
    let table = test_table_with_path("memory:/legacy-partition", table_options("2"));
    let mut writer = TableWrite::new(&table, "seed".into()).unwrap();
    writer
        .write_arrow_batch(&data_batch(vec![1, 2], vec!["a", "b"]))
        .await
        .unwrap();
    let mut messages = writer.prepare_commit().await.unwrap();
    messages[0].partition = vec![0; 4];
    TableCommit::new(table.clone(), "seed".into())
        .commit(messages)
        .await
        .unwrap();

    let mut builder = table.new_global_index_build_builder();
    builder.with_index_column("id");
    let plan = builder.plan().await.unwrap();
    assert_eq!(plan.raw_shards()[0].partition_bytes, [0; 4]);
    let messages = builder.build_shard(&plan.shards()[0]).await.unwrap();
    let bytes = messages[0].serialize().unwrap();
    let message = CommitMessage::deserialize(COMMIT_MESSAGE_SERIALIZER_VERSION, &bytes).unwrap();
    assert_eq!(message.partition.len(), 12);
    assert_eq!(message.partition, BinaryRow::new(0).to_serialized_bytes());
    TableCommit::new(table.clone(), "publish".into())
        .commit(vec![message])
        .await
        .unwrap();
    assert!(builder.plan().await.unwrap().shards().is_empty());
}

#[tokio::test]
async fn scalar_workers_reject_ranges_crossing_a_shard_boundary() {
    let table = scalar_table().await;
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_column("id")
        .with_options(HashMap::from([(
            "sorted-index.records-per-file".into(),
            "2".into(),
        )]));
    let shards = builder.plan().await.unwrap().shards();
    assert_eq!(shards[0].row_range(), RowRange::new(0, 1));
    assert_eq!(shards[1].row_range(), RowRange::new(2, 3));
    let mut widened = serde_json::to_value(&shards[0]).unwrap();
    widened["shard"]["row_range_end"] = 3.into();
    let invalid = serde_json::from_value(widened).unwrap();
    let files = || table.file_io().list_status_recursive(table.location());
    let before = files().await.unwrap().len();
    let error = builder.build_shard(&invalid).await.unwrap_err();
    assert!(
        error.to_string().contains("crosses shard boundary (2)"),
        "{error}"
    );
    assert_eq!(files().await.unwrap().len(), before);

    let mut partial = serde_json::to_value(&shards[1]).unwrap();
    partial["shard"]["row_range_end"] = 2.into();
    let partial = serde_json::from_value(partial).unwrap();
    for (shard, rows) in [(&shards[0], 2), (&partial, 1)] {
        let built = builder.build_shard(shard).await.unwrap();
        assert_eq!(built[0].new_index_files[0].row_count, rows);
    }
}

#[tokio::test]
async fn multivalue_shards_preserve_element_and_row_field_selection() {
    let table = multivalue_table("memory:/distributed-elements");
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_column("items")
        .with_index_type("multivalue")
        .with_options(HashMap::from([(
            "sorted-index.records-per-file".into(),
            "2".into(),
        )]));
    let empty = builder.plan().await.unwrap();
    assert_eq!(empty.snapshot_id(), None);
    assert!(empty.shards().is_empty());
    assert!(empty.replacement_messages().is_empty());
    write(&table, &multivalue_batch()).await;
    let plan = builder.plan().await.unwrap();
    assert_eq!(plan.shards().len(), 3);
    publish(&table, &plan).await;
    let predicate = PredicateBuilder::new(table.schema().fields())
        .array_contains("items", Datum::Int(30))
        .unwrap();
    assert_eq!(scan_ids(&table, predicate).await, [4, 5]);

    let table = array_row_tests::table(false, false);
    array_row_tests::append(
        &table,
        "rows",
        r#"
        {"id":0,"items":[{"key":7,"label":"match"}]}
        {"id":1,"items":[]}
        {"id":2,"items":[{"key":9,"label":"match"}]}
    "#,
    )
    .await;
    let plan = table
        .new_global_index_build_builder()
        .with_index_column("items")
        .with_index_type("multivalue")
        .with_options(HashMap::from([
            (
                "fields.items.index-options".into(),
                r#"{"fields":"label,key"}"#.into(),
            ),
            ("sorted-index.records-per-file".into(), "2".into()),
        ]))
        .plan()
        .await
        .unwrap();
    assert_eq!(plan.shards().len(), 2);
    publish(&table, &plan).await;
    let files = array_row_tests::files(&table).await;
    array_row_tests::check_file(&files[0], 2, &[2, 3]);
    array_row_tests::check_file(&files[1], 1, &[2, 3]);
    assert_eq!(
        array_row_tests::matching_ids(&table, "label", Datum::String("match".into()), "fast").await,
        [0, 2]
    );
}

#[tokio::test]
async fn transported_scalar_shards_revalidate_configuration() {
    let table = scalar_table().await;
    let mut builder = table.new_global_index_build_builder();
    builder.with_index_type("bitmap").with_index_column("a,b");
    let shard = &builder.plan().await.unwrap().shards()[0];
    let json = serde_json::to_value(shard).unwrap();
    let files = || table.file_io().list_status_recursive(table.location());
    let before = files().await.unwrap().len();
    for kind in ["bitmap", "full-text", "ivf-flat"] {
        let mut value = json.clone();
        value["context"]["index_type"] = kind.into();
        value["context"]["extra_columns"] = serde_json::json!(["id"]);
        let invalid = serde_json::from_value(value).unwrap();
        let error = builder.build_shard(&invalid).await.unwrap_err();
        assert!(error.to_string().contains("Only BTree"), "{error}");
    }
    for (key, value, expected) in [
        ("row-tracking.enabled", "false", "row-tracking.enabled"),
        ("bucket", "2", "unaware-bucket"),
    ] {
        let mut value_json = json.clone();
        value_json["context"]["schema"]["options"][key] = value.into();
        let invalid = serde_json::from_value(value_json).unwrap();
        let error = builder.build_shard(&invalid).await.unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
    let mut invalid = json;
    invalid["context"]["options"]["extra_fields"] = "id".into();
    let shard = serde_json::from_value(invalid).unwrap();
    builder.with_options(HashMap::from([("extra_fields".into(), "id".into())]));
    for error in [
        builder.plan().await.unwrap_err(),
        builder.build_shard(&shard).await.unwrap_err(),
    ] {
        assert!(error.to_string().contains("extra_fields"), "{error}");
    }
    assert_eq!(files().await.unwrap().len(), before);
}

async fn legacy_indexes(kind: &str, column: &str, partitioned: bool) -> Table {
    let table = array_row_tests::table(false, partitioned);
    array_row_tests::append(
        &table,
        "first",
        r#"
        {"id":1,"items":[{"key":7}],"pt":10}
        {"id":2,"items":[{"key":8}],"pt":10}
    "#,
    )
    .await;
    if partitioned {
        array_row_tests::append(&table, "second", r#"{"id":3,"items":[{"key":9}],"pt":20}"#).await;
    }
    let mut messages = table
        .new_global_index_build_builder()
        .with_index_column(column)
        .with_index_type(kind)
        .build()
        .await
        .unwrap();
    for file in messages
        .iter_mut()
        .flat_map(|message| &mut message.new_index_files)
    {
        let meta = file.global_index_meta.as_mut().unwrap();
        let source =
            DataEvolutionIndexSourceMeta::deserialize(meta.source_meta.as_ref().unwrap()).unwrap();
        meta.source_meta = Some(
            DataEvolutionIndexSourceMeta::new(source.scan_snapshot_id())
                .unwrap()
                .serialize(),
        );
    }
    TableCommit::new(table.clone(), "legacy".into())
        .commit(messages)
        .await
        .unwrap();
    table
}

fn first_partition(table: &Table) -> Predicate {
    PredicateBuilder::new(table.schema().fields())
        .equal("pt", Datum::Int(10))
        .unwrap()
}

#[tokio::test]
async fn bitmap_replacements_are_limited_to_rebuilt_buckets() {
    let table = legacy_indexes("bitmap", "id", true).await;
    let (_, mut original) = composite_entries(&table).await;
    original.sort_by_key(|entry| {
        entry
            .index_file
            .global_index_meta
            .as_ref()
            .unwrap()
            .row_range_start
    });
    assert_eq!(original.len(), 2);
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_column("id")
        .with_index_type("bitmap")
        .with_options(HashMap::from([
            ("sorted-index.records-per-file".into(), "1".into()),
            ("global-index.build.parallelism".into(), "2".into()),
        ]))
        .with_partition_filter(first_partition(&table))
        .unwrap();
    let plan = builder.plan().await.unwrap();
    assert_eq!(plan.shards().len(), 2);
    let replacements = plan.replacement_messages();
    assert_eq!(replacements.len(), 1);
    assert_eq!(replacements[0].partition, original[0].partition);
    assert_eq!(
        replacements[0].deleted_index_files,
        [original[0].index_file.clone()]
    );
    let local = builder.build().await.unwrap();
    assert_eq!(local.len(), 2);
    assert_eq!(
        local[0].deleted_index_files,
        replacements[0].deleted_index_files
    );
    assert!(local[1].deleted_index_files.is_empty());
    TableCommit::new(table.clone(), "abort-local".into())
        .abort(&local)
        .await
        .unwrap();

    publish(&table, &plan).await;
    let (_, current) = composite_entries(&table).await;
    assert_eq!(current.len(), 3);
    assert!(!current.contains(&original[0]));
    assert!(current.contains(&original[1]));
    let covered = builder.plan().await.unwrap();
    assert!(covered.shards().is_empty());
    assert!(covered.replacement_messages().is_empty());
}

#[tokio::test]
async fn only_array_row_can_retire_indexes_without_new_shards() {
    for partitioned in [false, true] {
        for (kind, column) in [("multivalue", "items"), ("bitmap", "id")] {
            let table = legacy_indexes(kind, column, partitioned).await;
            let (snapshot, original) = composite_entries(&table).await;
            let files = table
                .new_read_builder()
                .new_scan()
                .with_scan_all_files()
                .plan_manifest_entries(&snapshot)
                .await
                .unwrap();
            let deletes = files
                .into_iter()
                .filter(|entry| entry.file().first_row_id == Some(0))
                .map(|file| {
                    let (partition, bucket, _, file) = file.into_parts();
                    let mut message = CommitMessage::new(partition, bucket, vec![]);
                    message.deleted_files.push(file);
                    message
                })
                .collect();
            TableCommit::new(table.clone(), "remove-data".into())
                .commit(deletes)
                .await
                .unwrap();
            let mut builder = table.new_global_index_build_builder();
            builder.with_index_column(column).with_index_type(kind);
            if partitioned {
                let both = builder.plan().await.unwrap();
                assert_eq!(both.shards().len(), 1);
                assert_eq!(
                    both.replacement_messages().len(),
                    if kind == "bitmap" { 1 } else { 2 }
                );
                builder
                    .with_partition_filter(first_partition(&table))
                    .unwrap();
            }
            let plan = builder.plan().await.unwrap();
            assert!(plan.shards().is_empty());
            let replacements = plan.replacement_messages();
            let local = builder.build().await.unwrap();
            if kind == "bitmap" {
                assert!(replacements.is_empty());
                assert!(local.is_empty());
                continue;
            }
            assert_eq!(replacements.len(), 1);
            assert_eq!(local.len(), 1);
            assert_eq!(
                local[0].deleted_index_files,
                replacements[0].deleted_index_files
            );
            assert_eq!(local[0].partition, replacements[0].partition);
            assert_eq!(replacements[0].deleted_index_files.len(), 1);
            assert_eq!(
                replacements[0].deleted_index_files[0]
                    .global_index_meta
                    .as_ref()
                    .unwrap()
                    .row_range_start,
                0
            );
            if !partitioned {
                let mut legacy = original[0].clone();
                legacy.partition = vec![0; 4];
                let mut empty = original[0].clone();
                empty.partition.clear();
                let normalized = plan
                    .clone()
                    .with_replacements(vec![legacy, empty])
                    .replacement_messages();
                assert_eq!(normalized.len(), 1);
                assert_eq!(normalized[0].deleted_index_files.len(), 2);
                assert_eq!(
                    normalized[0].partition,
                    BinaryRow::new(0).to_serialized_bytes()
                );
                assert_eq!(normalized[0].partition.len(), 12);
                normalized[0].serialize().unwrap();
            }
            publish(&table, &plan).await;
            let view = GlobalIndexBuildView::resolve(&table, None).await.unwrap();
            assert_eq!(view.index_entries().len(), usize::from(partitioned));
            assert!(view
                .index_entries()
                .iter()
                .all(|entry| entry.partition != replacements[0].partition));
        }
    }
}
