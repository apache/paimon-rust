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

use super::{native_full_text_options, serialize_index_meta, ShardCursor};
use crate::catalog::Identifier;
use crate::io::FileIOBuilder;
use crate::spec::{
    DataEvolutionIndexSourceMeta, DataType, Datum, IndexManifest, IndexManifestEntry, IntType,
    PredicateBuilder, Schema, TableSchema, VarCharType, ROW_ID_FIELD_NAME,
};
use crate::table::{
    GlobalIndexBuildPlan, GlobalIndexBuildShard, RowRange, SnapshotManager, Table, TableCommit,
    TableWrite,
};
use crate::Error;
use arrow_array::{ArrayRef, Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use std::collections::HashMap;
use std::sync::Arc;

fn table_options(rows_per_shard: &str) -> HashMap<String, String> {
    HashMap::from([
        ("row-tracking.enabled".to_string(), "true".to_string()),
        ("data-evolution.enabled".to_string(), "true".to_string()),
        ("global-index.enabled".to_string(), "true".to_string()),
        (
            "global-index.row-count-per-shard".to_string(),
            rows_per_shard.to_string(),
        ),
    ])
}

fn test_table(table_path: &str, options: HashMap<String, String>) -> Table {
    test_table_with_partitions(table_path, options, vec![])
}

fn test_table_with_partitions(
    table_path: &str,
    options: HashMap<String, String>,
    partitions: Vec<&str>,
) -> Table {
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .partition_keys(partitions)
        .options(options)
        .build()
        .unwrap();
    Table::new(
        FileIOBuilder::new("memory").build().unwrap(),
        Identifier::new("default", "test_table"),
        table_path.to_string(),
        TableSchema::new(0, &schema),
        None,
    )
}

async fn setup_dirs(table: &Table) {
    for dir in ["snapshot", "manifest"] {
        table
            .file_io()
            .mkdirs(&format!("{}/{dir}/", table.location()))
            .await
            .unwrap();
    }
}

fn name_batch(ids: Vec<i32>, names: Vec<Option<&str>>) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(names)) as ArrayRef,
        ],
    )
    .unwrap()
}

async fn write_rows(table: &Table, ids: Vec<i32>, names: Vec<Option<&str>>) {
    let mut table_write = TableWrite::new(table, "test-user".to_string()).unwrap();
    table_write
        .write_arrow_batch(&name_batch(ids, names))
        .await
        .unwrap();
    let messages = table_write.prepare_commit().await.unwrap();
    TableCommit::new(table.clone(), "test-user".to_string())
        .commit(messages)
        .await
        .unwrap();
}

async fn full_text_entries(table: &Table) -> Vec<IndexManifestEntry> {
    let snapshot = SnapshotManager::new(table.file_io().clone(), table.location().to_string())
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let Some(index_manifest) = snapshot.index_manifest() else {
        return Vec::new();
    };
    let mut entries = IndexManifest::read(
        table.file_io(),
        &format!("{}/manifest/{index_manifest}", table.location()),
    )
    .await
    .unwrap()
    .into_iter()
    .filter(|entry| entry.index_file.index_type == "full-text")
    .collect::<Vec<_>>();
    entries.sort_by_key(|entry| {
        entry
            .index_file
            .global_index_meta
            .as_ref()
            .unwrap()
            .row_range_start
    });
    entries
}

async fn search(table: &Table, query: &str) -> Vec<RowRange> {
    table
        .new_full_text_search_builder()
        .with_text_column("name")
        .with_query_text(query)
        .with_limit(10)
        .execute()
        .await
        .unwrap()
        .row_ids()
        .unwrap()
        .to_row_ranges()
        .unwrap()
}

fn text_batch(row_ids: Vec<i64>, names: Vec<Option<&str>>) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("name", ArrowDataType::Utf8, true),
        ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(names)) as ArrayRef,
            Arc::new(Int64Array::from(row_ids)) as ArrayRef,
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn many_shards_share_plan_context_and_move_the_raw_buffer() {
    let mut options = table_options("1");
    options.insert("global-index.build.parallelism".into(), "1".into());
    let table = test_table("memory:/ft_many_planned_shards", options);
    setup_dirs(&table).await;
    write_rows(&table, (0..1000).collect(), vec![Some("paimon"); 1000]).await;

    let plan = table
        .new_global_index_build_builder()
        .with_index_type("full-text")
        .with_index_column("name")
        .plan()
        .await
        .unwrap();
    let snapshot_id = plan.snapshot_id().unwrap();
    let json = serde_json::to_value(&plan).unwrap();
    assert!(json["context"].get("extra_columns").is_none());
    let expected = serde_json::json!({
        "context": json["context"],
        "shard": json["shards"][0],
    });
    let restored: GlobalIndexBuildPlan = serde_json::from_value(json).unwrap();
    for mut plan in [plan, restored] {
        let shards = plan.shards();
        assert_eq!(shards.len(), 1000);
        for shard in &shards {
            assert!(plan.shares_context_with(shard));
            assert!(plan.shares_schema_fields_with(shard));
        }

        let json = serde_json::to_value(&shards[0]).unwrap();
        assert_eq!(json, expected);
        let transported: GlobalIndexBuildShard = serde_json::from_value(json).unwrap();
        assert_eq!(serde_json::to_value(&transported).unwrap(), expected);
        assert!(!plan.shares_context_with(&transported));
        assert!(!plan.shares_schema_fields_with(&transported));

        let ptr = plan.raw_shards().as_ptr();
        let raw = plan.take_shards();
        assert_eq!(raw.as_ptr(), ptr);
        assert_eq!(raw.len(), 1000);
        assert!(plan.raw_shards().is_empty());
        assert_eq!(plan.snapshot_id(), Some(snapshot_id));
    }
}

#[tokio::test]
async fn execute_builds_many_searchable_shards_with_parallelism_one() {
    let mut options = table_options("1");
    options.insert("global-index.build.parallelism".into(), "1".into());
    let table = test_table("memory:/ft_many_local_shards", options);
    setup_dirs(&table).await;
    let mut names = vec![Some("lake"); 64];
    for row in [0, 31, 63] {
        names[row] = Some("paimon");
    }
    write_rows(&table, (0..64).collect(), names).await;

    let count = table
        .new_global_index_build_builder()
        .with_index_type("full-text")
        .with_index_column("name")
        .execute()
        .await
        .unwrap();
    assert_eq!(count, 64);
    assert_eq!(full_text_entries(&table).await.len(), 64);
    assert_eq!(
        search(&table, "paimon").await,
        vec![
            RowRange::new(0, 0),
            RowRange::new(31, 31),
            RowRange::new(63, 63)
        ]
    );
}

#[tokio::test]
async fn planned_shard_keeps_snapshot_options_and_physical_rows_after_append() {
    let mut options = table_options("10");
    options.insert("deletion-vectors.enabled".into(), "true".into());
    let table = test_table("memory:/ft_planned_shard", options);
    setup_dirs(&table).await;
    write_rows(&table, vec![1, 2, 3, 4], vec![Some("Running"); 4]).await;
    let write = table.new_write_builder();
    let deletes = write
        .new_update()
        .unwrap()
        .delete_by_row_id(vec![1])
        .await
        .unwrap();
    write.new_commit().commit(deletes).await.unwrap();

    let mut builder = table.new_global_index_build_builder();
    let options = HashMap::from([
        ("global-index.row-count-per-shard".into(), "2".into()),
        ("full-text.stem".into(), "false".into()),
    ]);
    builder
        .with_index_type(" Full-Text ")
        .with_index_column("name")
        .with_options(options.clone());
    let plan = builder.plan().await.unwrap();
    let snapshot_id = plan.snapshot_id().unwrap();
    let plan: GlobalIndexBuildPlan =
        serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
    let shards = plan.shards();
    assert_eq!(shards.len(), 2);
    assert_eq!(shards[0].snapshot_id(), snapshot_id);
    assert_eq!(shards[0].row_range(), RowRange::new(0, 1));
    assert!(plan.replacement_messages().is_empty());

    builder
        .with_index_column("id")
        .with_options(HashMap::from([("full-text.stem".into(), "true".into())]));
    write_rows(&table, vec![5], vec![Some("Running")]).await;
    let messages = builder.build_shard(&shards[0]).await.unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].bucket, 0);
    assert_eq!(messages[0].new_index_files.len(), 1);
    let file = &messages[0].new_index_files[0];
    assert_eq!(file.row_count, 2, "physical coverage includes deleted rows");
    let meta = file.global_index_meta.as_ref().unwrap();
    assert_eq!(
        (
            meta.row_range_start,
            meta.row_range_end,
            meta.index_field_id
        ),
        (0, 1, 1)
    );
    assert_eq!(
        meta.index_meta.as_deref(),
        Some(br#"{"stem":"false"}"#.as_slice())
    );
    let source =
        DataEvolutionIndexSourceMeta::deserialize(meta.source_meta.as_deref().unwrap()).unwrap();
    assert_eq!(source.scan_snapshot_id(), snapshot_id);
    assert!(full_text_entries(&table).await.is_empty());
    assert_eq!(
        table
            .file_io()
            .list_status(&format!("{}/index/", table.location()))
            .await
            .unwrap()
            .iter()
            .filter(|s| s.path.contains("full-text-global-index-"))
            .count(),
        1
    );

    write.new_commit().commit(messages).await.unwrap();
    assert_eq!(search(&table, "running").await, vec![RowRange::new(0, 0)]);
    assert!(search(&table, "run").await.is_empty());
    let next = builder
        .with_index_column("name")
        .with_options(options)
        .plan()
        .await
        .unwrap();
    assert_eq!(
        next.shards()
            .iter()
            .map(|s| s.row_range())
            .collect::<Vec<_>>(),
        vec![RowRange::new(2, 3), RowRange::new(4, 4)]
    );
}

#[tokio::test]
async fn plan_respects_partition_filter_and_skips_empty_or_covered_ranges() {
    let table =
        test_table_with_partitions("memory:/ft_partition_plan", table_options("10"), vec!["id"]);
    setup_dirs(&table).await;
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type("full-text")
        .with_index_column("name");
    let empty = builder.plan().await.unwrap();
    assert_eq!(empty.snapshot_id(), None);
    assert!(empty.shards().is_empty());

    write_rows(&table, vec![1], vec![Some("first")]).await;
    write_rows(&table, vec![2], vec![Some("second")]).await;
    let filter = PredicateBuilder::new(table.schema().fields())
        .equal("id", Datum::Int(2))
        .unwrap();
    builder.with_partition_filter(filter).unwrap();
    let shards = builder.plan().await.unwrap().shards();
    assert_eq!(shards.len(), 1);
    assert_eq!(shards[0].row_range(), RowRange::new(1, 1));
    let messages = builder.build_shard(&shards[0]).await.unwrap();
    table
        .new_write_builder()
        .new_commit()
        .commit(messages)
        .await
        .unwrap();
    assert_eq!(search(&table, "second").await, vec![RowRange::new(1, 1)]);
    let covered = builder.plan().await.unwrap();
    assert!(covered.snapshot_id().is_some());
    assert!(covered.shards().is_empty());
}

#[tokio::test]
async fn local_and_transported_shards_resolve_field_defaults_and_procedure_overrides() {
    let table = test_table("memory:/ft_declared_options", table_options("10"));
    setup_dirs(&table).await;
    write_rows(
        &table,
        vec![1, 2],
        vec![Some("Running paimon"), Some("lake")],
    )
    .await;
    let table = table.copy_with_options(HashMap::from([
        ("global-index.full-text.index-columns".into(), "name".into()),
        (
            "fields.name.index-options".into(),
            r#"{"stem":true,"stop-words":["paimon","lake"]}"#.into(),
        ),
        ("full-text.columns".into(), r#"["name"]"#.into()),
        ("write-only".into(), "true".into()),
        ("full-text-index.search-mode".into(), "fast".into()),
    ]));
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type("full-text")
        .with_index_column("name")
        .with_options(HashMap::from([("full-text.stem".into(), "false".into())]));
    let local = builder.build().await.unwrap();
    let plan = builder.plan().await.unwrap();
    let shard = serde_json::from_value(serde_json::to_value(&plan.shards()[0]).unwrap()).unwrap();
    let messages = builder.build_shard(&shard).await.unwrap();
    let meta = messages[0].new_index_files[0]
        .global_index_meta
        .as_ref()
        .unwrap();
    assert_eq!(
        Some(meta),
        local[0].new_index_files[0].global_index_meta.as_ref()
    );
    assert_eq!(
        meta.index_meta.as_deref(),
        Some(br#"{"columns":"name","stem":"false","stop-words":"paimon;lake"}"#.as_slice())
    );
    table
        .new_write_builder()
        .new_commit()
        .commit(messages)
        .await
        .unwrap();
    assert_eq!(search(&table, "running").await, vec![RowRange::new(0, 0)]);
    assert!(search(&table, "paimon").await.is_empty());
    assert!(builder.plan().await.unwrap().shards().is_empty());
}

#[tokio::test]
async fn plan_and_validate_reject_invalid_options_before_snapshot_io() {
    let table = test_table("memory:/ft_bad_plan", table_options("10"))
        .copy_with_options(HashMap::from([("scan.snapshot-id".into(), "999".into())]));
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type("full-text")
        .with_index_column("name");
    for (key, value, expected) in [
        ("extra_fields", "id", "extra_fields"),
        ("global-index.build.parallelism", "0", "parallelism"),
        (
            "full-text.tokenizer",
            "invalid",
            "Invalid full-text index options",
        ),
    ] {
        builder.with_options(HashMap::from([(key.into(), value.into())]));
        for error in [
            builder.validate().await.unwrap_err(),
            builder.plan().await.unwrap_err(),
        ] {
            assert!(error.to_string().contains(expected), "{error}");
        }
    }
}

#[tokio::test]
async fn transported_shard_checks_index_type_worker_identity_and_query_auth() {
    let table = test_table("memory:/ft_shard_checks", table_options("10"));
    setup_dirs(&table).await;
    write_rows(&table, vec![1], vec![Some("paimon")]).await;
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type("full-text")
        .with_index_column("name");
    let shard = &builder.plan().await.unwrap().shards()[0];
    for kind in ["hash", "unknown"] {
        let mut json = serde_json::to_value(shard).unwrap();
        json["context"]["index_type"] = kind.into();
        let changed = serde_json::from_value(json).unwrap();
        assert!(matches!(
            builder.build_shard(&changed).await,
            Err(Error::Unsupported { .. })
        ));
    }
    for (worker, expected) in [
        (
            test_table("memory:/other_table", table_options("10")),
            "different table",
        ),
        (
            table.copy_with_options(HashMap::from([(
                "query-auth.enabled".into(),
                "true".into(),
            )])),
            "query-auth",
        ),
    ] {
        let error = worker
            .new_global_index_build_builder()
            .build_shard(shard)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }

    let mut extra_json = serde_json::to_value(shard).unwrap();
    extra_json["context"]["options"]["extra_fields"] = "id".into();
    let extra_shard = serde_json::from_value(extra_json).unwrap();
    let error = builder.build_shard(&extra_shard).await.unwrap_err();
    assert!(error.to_string().contains("extra_fields"), "{error}");

    for (key, value, expected) in [
        ("row-tracking.enabled", "false", "row-tracking.enabled"),
        ("bucket", "4", "unaware-bucket"),
    ] {
        let mut json = serde_json::to_value(shard).unwrap();
        json["context"]["schema"]["options"][key] = value.into();
        let invalid = serde_json::from_value(json).unwrap();
        let error = builder.build_shard(&invalid).await.unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[tokio::test]
async fn field_json_external_path_applies_to_local_and_transported_full_text_builds() {
    let external = "memory:/ft_field_external_path";
    let table = test_table("memory:/ft_field_external_table", table_options("10"));
    setup_dirs(&table).await;
    write_rows(&table, vec![1, 2], vec![Some("paimon"), Some("lake")]).await;
    let table = table.copy_with_options(HashMap::from([
        (
            "fields.name.index-options".into(),
            format!(r#"{{"global-index.external-path":"{external}"}}"#),
        ),
        ("full-text-index.search-mode".into(), "fast".into()),
    ]));

    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type("full-text")
        .with_index_column("name");

    let local = builder.build().await.unwrap();
    let local_path = local[0].new_index_files[0]
        .external_path
        .as_deref()
        .unwrap();
    assert!(
        local_path.starts_with(&format!("{external}/full-text-global-index-")),
        "{local_path}"
    );
    assert!(table.file_io().exists(local_path).await.unwrap());

    let plan = builder.plan().await.unwrap();
    let shard = serde_json::from_value(serde_json::to_value(&plan.shards()[0]).unwrap()).unwrap();
    let messages = builder.build_shard(&shard).await.unwrap();
    let planned_path = messages[0].new_index_files[0]
        .external_path
        .as_deref()
        .unwrap();
    assert!(
        planned_path.starts_with(&format!("{external}/full-text-global-index-")),
        "{planned_path}"
    );
    assert!(table.file_io().exists(planned_path).await.unwrap());
    assert!(!table
        .file_io()
        .exists(&format!(
            "{}/index/{}",
            table.location(),
            messages[0].new_index_files[0].file_name
        ))
        .await
        .unwrap());

    table
        .new_write_builder()
        .new_commit()
        .commit(messages)
        .await
        .unwrap();
    assert_eq!(search(&table, "paimon").await, vec![RowRange::new(0, 0)]);
}

#[tokio::test]
async fn undeclared_table_json_arrays_and_echoed_overrides_match_full_text_contract() {
    for echo_schema in [false, true] {
        let table = test_table(
            &format!("memory:/ft_undeclared_arrays_{echo_schema}"),
            table_options("10"),
        );
        setup_dirs(&table).await;
        write_rows(
            &table,
            vec![1, 2],
            vec![Some("paimon running"), Some("lake")],
        )
        .await;
        let table = table.copy_with_options(HashMap::from([
            ("full-text.stop-words".into(), r#"["paimon","lake"]"#.into()),
            ("full-text.columns".into(), r#"["name"]"#.into()),
            ("full-text-index.search-mode".into(), "fast".into()),
        ]));
        let mut builder = table.new_global_index_build_builder();
        builder
            .with_index_type("full-text")
            .with_index_column("name");
        if echo_schema {
            builder.with_options(table.schema().options().clone());
        }
        let local = builder.build().await.unwrap();
        let shard = serde_json::from_value(
            serde_json::to_value(&builder.plan().await.unwrap().shards()[0]).unwrap(),
        )
        .unwrap();
        let messages = builder.build_shard(&shard).await.unwrap();
        let meta = messages[0].new_index_files[0]
            .global_index_meta
            .as_ref()
            .unwrap();
        assert_eq!(
            Some(meta),
            local[0].new_index_files[0].global_index_meta.as_ref()
        );
        assert_eq!(
            meta.index_meta.as_deref(),
            Some(br#"{"columns":"name","stop-words":"paimon;lake"}"#.as_slice())
        );
        table
            .new_write_builder()
            .new_commit()
            .commit(messages)
            .await
            .unwrap();
        assert!(search(&table, "paimon").await.is_empty());
        assert_eq!(search(&table, "running").await, vec![RowRange::new(0, 0)]);

        let empty_stops = table.copy_with_options(HashMap::from([
            ("full-text.stop-words".into(), "[]".into()),
            ("full-text.remove-stop-words".into(), "false".into()),
        ]));
        let mut empty_stops_builder = empty_stops.new_global_index_build_builder();
        empty_stops_builder
            .with_index_type("full-text")
            .with_index_column("name");
        if echo_schema {
            empty_stops_builder.with_options(empty_stops.schema().options().clone());
        }
        assert!(empty_stops_builder.plan().await.is_ok());
        assert!(empty_stops_builder.build().await.is_ok());
    }

    for field_key in [
        "fields.name.global-index.full-text.index-options",
        "fields.name.pk-full-text.index.options",
    ] {
        let table = test_table("memory:/ft_echoed_non_shared", table_options("10"));
        setup_dirs(&table).await;
        write_rows(&table, vec![1], vec![Some("Running")]).await;
        let table = table.copy_with_options(HashMap::from([(
            field_key.into(),
            r#"{"stem":true}"#.into(),
        )]));
        let mut echoed = table.schema().options().clone();
        echoed.insert("full-text.stem".into(), "false".into());
        let mut builder = table.new_global_index_build_builder();
        builder
            .with_index_type("full-text")
            .with_index_column("name")
            .with_options(echoed);
        let shard = serde_json::from_value(
            serde_json::to_value(&builder.plan().await.unwrap().shards()[0]).unwrap(),
        )
        .unwrap();
        let messages = builder.build_shard(&shard).await.unwrap();
        assert_eq!(
            messages[0].new_index_files[0]
                .global_index_meta
                .as_ref()
                .unwrap()
                .index_meta
                .as_deref(),
            Some(br#"{"stem":"false"}"#.as_slice())
        );
    }

    let table = test_table("memory:/ft_echoed_shared_override", table_options("10"));
    setup_dirs(&table).await;
    write_rows(&table, vec![1, 2, 3], vec![Some("a"), Some("b"), Some("c")]).await;
    let table = table.copy_with_options(HashMap::from([
        (
            "fields.name.index-options".into(),
            r#"{"tokenizer":"simple"}"#.into(),
        ),
        (
            "fields.name.global-index.row-count-per-shard".into(),
            "1".into(),
        ),
    ]));
    let mut bad_echoed = table.schema().options().clone();
    bad_echoed.insert("full-text.tokenizer".into(), "invalid".into());
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type("full-text")
        .with_index_column("name")
        .with_options(bad_echoed);
    assert!(builder.plan().await.is_err());
    assert!(builder.build().await.is_err());

    let shards = table
        .new_global_index_build_builder()
        .with_index_type("full-text")
        .with_index_column("name")
        .plan()
        .await
        .unwrap()
        .shards();
    assert_eq!(
        shards.iter().map(|s| s.row_range()).collect::<Vec<_>>(),
        vec![
            RowRange::new(0, 0),
            RowRange::new(1, 1),
            RowRange::new(2, 2)
        ]
    );

    let mut shard_override = table.schema().options().clone();
    shard_override.insert("global-index.row-count-per-shard".into(), "2".into());
    let shards = table
        .new_global_index_build_builder()
        .with_index_type("full-text")
        .with_index_column("name")
        .with_options(shard_override)
        .plan()
        .await
        .unwrap()
        .shards();
    assert_eq!(
        shards.iter().map(|s| s.row_range()).collect::<Vec<_>>(),
        vec![RowRange::new(0, 1), RowRange::new(2, 2)]
    );
}

#[tokio::test]
async fn test_execute_builds_shards_readable_by_full_text_search() {
    let table = test_table("memory:/test_full_text_build_e2e", table_options("2"));
    setup_dirs(&table).await;
    write_rows(
        &table,
        vec![1, 2, 3, 4, 5],
        vec![
            Some("apache paimon lake"),
            Some("rust engine"),
            None,
            Some("paimon rust reader"),
            Some("streaming lake"),
        ],
    )
    .await;
    assert!(search(&table, "paimon").await.is_empty());

    let file_count = table
        .new_global_index_build_builder()
        .with_index_type("full-text")
        .with_index_column("name")
        .execute()
        .await
        .unwrap();
    assert_eq!(file_count, 3);

    let entries = full_text_entries(&table).await;
    let shards = entries
        .iter()
        .map(|entry| {
            let meta = entry.index_file.global_index_meta.as_ref().unwrap();
            (
                meta.row_range_start,
                meta.row_range_end,
                entry.index_file.row_count,
            )
        })
        .collect::<Vec<_>>();
    // NULL text (row 2) still counts towards the shard's row count, like Java.
    assert_eq!(shards, vec![(0, 1, 2), (2, 3, 2), (4, 4, 1)]);
    for entry in &entries {
        let file = &entry.index_file;
        assert!(file.file_name.starts_with("full-text-global-index-"));
        assert!(file.file_size > 0);
        let meta = file.global_index_meta.as_ref().unwrap();
        assert_eq!(meta.index_field_id, 1);
        assert_eq!(meta.index_meta.as_deref(), Some(b"{}".as_slice()));
        assert!(table
            .file_io()
            .exists(&format!("{}/index/{}", table.location(), file.file_name))
            .await
            .unwrap());
    }

    assert_eq!(
        search(&table, "paimon").await,
        vec![RowRange::new(0, 0), RowRange::new(3, 3)]
    );
    assert_eq!(
        search(&table, "lake").await,
        vec![RowRange::new(0, 0), RowRange::new(4, 4)]
    );
}

#[tokio::test]
async fn test_execute_only_indexes_new_rows() {
    let table = test_table(
        "memory:/test_full_text_build_incremental",
        table_options("100"),
    );
    setup_dirs(&table).await;
    write_rows(&table, vec![1, 2], vec![Some("paimon one"), Some("other")]).await;

    let builder = || {
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_type("full-text");
        builder.with_index_column("name");
        builder
    };
    assert_eq!(builder().execute().await.unwrap(), 1);
    // Nothing new to index.
    assert_eq!(builder().execute().await.unwrap(), 0);

    write_rows(&table, vec![3, 4], vec![Some("paimon two"), None]).await;
    assert_eq!(builder().execute().await.unwrap(), 1);

    let ranges = full_text_entries(&table)
        .await
        .iter()
        .map(|entry| {
            let meta = entry.index_file.global_index_meta.as_ref().unwrap();
            (meta.row_range_start, meta.row_range_end)
        })
        .collect::<Vec<_>>();
    assert_eq!(ranges, vec![(0, 1), (2, 3)]);
    assert_eq!(
        search(&table, "paimon").await,
        vec![RowRange::new(0, 0), RowRange::new(2, 2)]
    );
}

#[tokio::test]
async fn test_execute_indexes_all_null_shard() {
    let table = test_table("memory:/test_full_text_build_all_null", table_options("2"));
    setup_dirs(&table).await;
    write_rows(&table, vec![1, 2, 3], vec![None, None, Some("paimon")]).await;

    // Java's writer counts NULL rows, so an all-NULL shard still yields an
    // (empty) index file that marks the range as indexed.
    let file_count = table
        .new_global_index_build_builder()
        .with_index_type("full-text")
        .with_index_column("name")
        .execute()
        .await
        .unwrap();
    assert_eq!(file_count, 2);
    assert_eq!(search(&table, "paimon").await, vec![RowRange::new(2, 2)]);
}

#[tokio::test]
async fn test_execute_passes_prefixed_options_to_native_writer() {
    let table = test_table("memory:/test_full_text_build_options", table_options("10"));
    setup_dirs(&table).await;
    write_rows(&table, vec![1], vec![Some("Running Paimon")]).await;

    let file_count = table
        .new_global_index_build_builder()
        .with_index_type("full-text")
        .with_index_column("name")
        .with_options(HashMap::from([
            ("full-text.stem".to_string(), "false".to_string()),
            (
                "global-index.row-count-per-shard".to_string(),
                "1".to_string(),
            ),
        ]))
        .execute()
        .await
        .unwrap();
    assert_eq!(file_count, 1);

    let entries = full_text_entries(&table).await;
    let meta = entries[0].index_file.global_index_meta.as_ref().unwrap();
    assert_eq!(
        meta.index_meta.as_deref(),
        Some(br#"{"stem":"false"}"#.as_slice())
    );
    // Without stemming, "run" no longer matches "Running".
    assert!(search(&table, "run").await.is_empty());
    assert_eq!(search(&table, "running").await, vec![RowRange::new(0, 0)]);
}

#[tokio::test]
async fn test_icu_split_search_before_and_after_index_build() {
    let table = test_table("memory:/test_full_text_icu_split", table_options("10"))
        .copy_with_options(HashMap::from([
            ("global-index.full-text.index-columns".into(), "name".into()),
            ("write-only".into(), "true".into()),
            ("full-text.tokenizer".into(), "icu/split".into()),
            ("full-text.stem".into(), "false".into()),
            ("full-text.remove-stop-words".into(), "false".into()),
            ("full-text-index.search-mode".into(), "full".into()),
        ]));
    setup_dirs(&table).await;
    write_rows(
        &table,
        vec![1, 2, 3],
        vec![
            Some("Paimon支持中文搜索 hello_world alpha.beta getUserName"),
            Some("Paimon支持英文搜索 hello_planet alpha.gamma"),
            Some("中文 hello brave world alpha delta"),
        ],
    )
    .await;
    assert!(full_text_entries(&table).await.is_empty());

    for indexed in [false, true] {
        let table = if indexed {
            assert_eq!(
                table
                    .new_global_index_build_builder()
                    .with_index_type("full-text")
                    .with_index_column("name")
                    .execute()
                    .await
                    .unwrap(),
                1
            );
            // Fast mode requires persisted index hits.
            table.copy_with_options(HashMap::from([(
                "full-text-index.search-mode".into(),
                "fast".into(),
            )]))
        } else {
            table.clone()
        };
        for (query, expected) in [
            ("中文", vec![RowRange::new(0, 0), RowRange::new(2, 2)]),
            ("world", vec![RowRange::new(0, 0), RowRange::new(2, 2)]),
            ("beta", vec![RowRange::new(0, 0)]),
            (
                r#"{"match_phrase":{"query":"hello world"}}"#,
                vec![RowRange::new(0, 0)],
            ),
            ("getUserName", vec![RowRange::new(0, 0)]),
            ("user", vec![]),
            ("missingtoken", vec![]),
        ] {
            assert_eq!(
                search(&table, query).await,
                expected,
                "query={query}, indexed={indexed}"
            );
        }
    }
}

#[tokio::test]
async fn test_execute_rejects_invalid_native_options_before_reading() {
    let table = test_table(
        "memory:/test_full_text_build_bad_options",
        table_options("10"),
    );
    setup_dirs(&table).await;

    let err = table
        .new_global_index_build_builder()
        .with_index_type("full-text")
        .with_index_column("name")
        .with_options(HashMap::from([(
            "full-text.tokenizer".to_string(),
            "no-such-tokenizer".to_string(),
        )]))
        .execute()
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::ConfigInvalid { ref message } if message.contains("Invalid full-text index options")),
        "{err:?}"
    );
}

#[tokio::test]
async fn test_execute_rejects_unsupported_tables_and_columns() {
    let expect_err = |table: Table, column: &'static str| async move {
        table
            .new_global_index_build_builder()
            .with_index_type("full-text")
            .with_index_column(column)
            .execute()
            .await
            .unwrap_err()
    };

    let mut options = table_options("10");
    // The schema itself refuses data evolution without row tracking.
    options.remove("row-tracking.enabled");
    options.remove("data-evolution.enabled");
    let err = expect_err(test_table("memory:/ft_no_row_tracking", options), "name").await;
    assert!(
        matches!(err, Error::DataInvalid { ref message, .. } if message.contains("row-tracking.enabled")),
        "{err:?}"
    );

    let err = expect_err(
        test_table("memory:/ft_int_column", table_options("10")),
        "id",
    )
    .await;
    assert!(
        matches!(err, Error::Unsupported { ref message } if message.contains("character string column")),
        "{err:?}"
    );

    let err = expect_err(
        test_table("memory:/ft_missing", table_options("10")),
        "nope",
    )
    .await;
    assert!(matches!(err, Error::ColumnNotExist { .. }), "{err:?}");

    let pk_schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .primary_key(["id"])
        .build()
        .unwrap();
    let pk_table = Table::new(
        FileIOBuilder::new("memory").build().unwrap(),
        Identifier::new("default", "pk_table"),
        "memory:/ft_pk".to_string(),
        TableSchema::new(0, &pk_schema),
        None,
    );
    let err = expect_err(pk_table, "name").await;
    assert!(
        matches!(err, Error::Unsupported { ref message } if message.contains("primary-key")),
        "{err:?}"
    );
}

#[tokio::test]
async fn test_execute_requires_index_column() {
    let table = test_table("memory:/ft_no_column", table_options("10"));
    let err = table
        .new_global_index_build_builder()
        .with_index_type("full-text")
        .execute()
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::DataInvalid { ref message, .. } if message.contains("column is required")),
        "{err:?}"
    );
}

#[test]
fn test_cursor_uses_shard_relative_ids_and_counts_nulls() {
    let mut cursor = ShardCursor::new(10, 13);
    let documents = cursor
        .documents(
            &text_batch(vec![10, 11, 12], vec![Some("a"), None, Some("c")]),
            "name",
        )
        .unwrap();
    assert_eq!(documents, vec![(0, "a".to_string()), (2, "c".to_string())]);
    assert_eq!(cursor.row_count, 3);
}

#[test]
fn test_cursor_skips_rows_outside_the_shard() {
    let mut cursor = ShardCursor::new(10, 11);
    let documents = cursor
        .documents(
            &text_batch(
                vec![8, 10, 11, 12],
                vec![Some("x"), Some("a"), Some("b"), Some("y")],
            ),
            "name",
        )
        .unwrap();
    assert_eq!(documents, vec![(0, "a".to_string()), (1, "b".to_string())]);
    assert_eq!(cursor.row_count, 2);
}

#[test]
fn test_cursor_rejects_decreasing_row_ids_across_batches() {
    let mut cursor = ShardCursor::new(0, 10);
    cursor
        .documents(&text_batch(vec![0, 5], vec![Some("a"), Some("b")]), "name")
        .unwrap();
    let err = cursor
        .documents(&text_batch(vec![4], vec![Some("c")]), "name")
        .unwrap_err();
    assert!(
        matches!(err, Error::DataInvalid { ref message, .. } if message.contains("not monotonically increasing")),
        "{err:?}"
    );
}

#[test]
fn test_cursor_rejects_null_row_id() {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("name", ArrowDataType::Utf8, true),
        ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![Some("a")])) as ArrayRef,
            Arc::new(Int64Array::from(vec![None::<i64>])) as ArrayRef,
        ],
    )
    .unwrap();
    let err = ShardCursor::new(0, 10)
        .documents(&batch, "name")
        .unwrap_err();
    assert!(
        matches!(err, Error::DataInvalid { ref message, .. } if message.contains("null _ROW_ID")),
        "{err:?}"
    );
}

#[test]
fn test_cursor_accepts_large_utf8_and_rejects_non_string() {
    let large = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("name", ArrowDataType::LargeUtf8, true),
            ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, false),
        ])),
        vec![
            Arc::new(LargeStringArray::from(vec![Some("a")])) as ArrayRef,
            Arc::new(Int64Array::from(vec![0])) as ArrayRef,
        ],
    )
    .unwrap();
    assert_eq!(
        ShardCursor::new(0, 0).documents(&large, "name").unwrap(),
        vec![(0, "a".to_string())]
    );

    let ints = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("name", ArrowDataType::Int32, true),
            ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, false),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(Int64Array::from(vec![0])) as ArrayRef,
        ],
    )
    .unwrap();
    let err = ShardCursor::new(0, 0).documents(&ints, "name").unwrap_err();
    assert!(
        matches!(err, Error::DataInvalid { ref message, .. } if message.contains("requires a string column")),
        "{err:?}"
    );
}

#[test]
fn test_native_options_strip_prefix_and_meta_is_sorted_flat_json() {
    let native = native_full_text_options(&HashMap::from([
        ("full-text.tokenizer".to_string(), "jieba".to_string()),
        ("full-text.lower-case".to_string(), "false".to_string()),
        (
            "full-text-index.search-mode".to_string(),
            "full".to_string(),
        ),
        ("bucket".to_string(), "-1".to_string()),
    ]));
    assert_eq!(
        native,
        HashMap::from([
            ("tokenizer".to_string(), "jieba".to_string()),
            ("lower-case".to_string(), "false".to_string()),
        ])
    );
    assert_eq!(
        serialize_index_meta(&native).unwrap(),
        br#"{"lower-case":"false","tokenizer":"jieba"}"#.to_vec()
    );
}

#[tokio::test]
async fn test_build_search_and_drop_through_the_catalog_snapshot() {
    use crate::api::rest_api::RESTApi;
    use crate::common::Options;
    use crate::spec::Snapshot;
    use axum::{
        body::Bytes,
        http::{Method, Uri},
        Json, Router,
    };
    use std::sync::Mutex;

    // A REST-managed table whose catalog reports snapshot 7 while the file
    // system only holds snapshot-1 with the same content.
    let path = "memory:/test_full_text_build_rest";
    let seed = test_table(path, table_options("10"));
    setup_dirs(&seed).await;
    write_rows(&seed, vec![1, 2], vec![Some("paimon rest"), Some("other")]).await;
    let seed_snapshot = seed
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let mut value = serde_json::to_value(&seed_snapshot).unwrap();
    value["id"] = 7.into();
    let catalog_snapshot = Arc::new(Mutex::new(
        serde_json::from_value::<Snapshot>(value).unwrap(),
    ));
    let published = Arc::new(Mutex::new(None::<Snapshot>));

    let handler_snapshot = catalog_snapshot.clone();
    let handler_published = published.clone();
    let app = Router::new().fallback(move |method: Method, uri: Uri, body: Bytes| {
        let snapshot = handler_snapshot.clone();
        let published = handler_published.clone();
        async move {
            let response = if method == Method::POST && uri.path().ends_with("/commit") {
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let next: Snapshot = serde_json::from_value(request["snapshot"].clone()).unwrap();
                assert_eq!(next.id(), snapshot.lock().unwrap().id() + 1);
                *snapshot.lock().unwrap() = next.clone();
                *published.lock().unwrap() = Some(next);
                serde_json::json!({"success": true})
            } else if uri.path().ends_with("/snapshot") {
                serde_json::json!({"snapshot": {"snapshot": *snapshot.lock().unwrap(), "recordCount": 2}})
            } else {
                serde_json::json!({"schemaId": 0})
            };
            Json(response)
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut options = Options::new();
    options.set("uri", format!("http://{}", listener.local_addr().unwrap()));
    options.set("prefix", "test");
    options.set("token.provider", "bear");
    options.set("token", "test-token");
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let api = Arc::new(RESTApi::new(options.clone(), false).await.unwrap());
    let identifier = Identifier::new("default", "test_table");
    let file_io_cache = crate::io::FileIOCacheContext::from_props(options.to_map()).unwrap();
    let env = crate::table::RESTEnv::new(
        identifier.clone(),
        "uuid".into(),
        api,
        options,
        false,
        None,
        file_io_cache,
    );
    let table = Table::new(
        seed.file_io().clone(),
        identifier,
        path.to_string(),
        seed.schema().clone(),
        Some(env),
    );

    let file_count = table
        .new_global_index_build_builder()
        .with_index_type("full-text")
        .with_index_column("name")
        .execute()
        .await
        .unwrap();
    assert_eq!(file_count, 1);
    let built = published
        .lock()
        .unwrap()
        .clone()
        .expect("committed through the catalog");
    assert_eq!(built.id(), 8, "planned against catalog snapshot 7");
    assert!(built.index_manifest().is_some());
    assert_eq!(search(&table, "paimon").await, vec![RowRange::new(0, 0)]);

    // The drop must also see catalog snapshot 8, not file system snapshot 1.
    let dropped = table
        .new_global_index_drop_builder()
        .with_index_column("name")
        .with_index_type("full-text")
        .execute()
        .await
        .unwrap();
    assert_eq!(dropped, 1);
    let after_drop = published.lock().unwrap().clone().unwrap();
    assert_eq!(
        after_drop.id(),
        9,
        "the drop is published through the catalog"
    );
    assert!(search(&table, "paimon").await.is_empty());
    server.abort();
}
