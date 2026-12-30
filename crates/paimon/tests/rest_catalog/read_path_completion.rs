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
use paimon::table::DataSplit;

#[tokio::test]
async fn historical_authorization_filters_and_masks_pinned_snapshots() {
    let g = written(
        "read_history",
        people,
        vec![people_rows(1..=2), people_rows(3..=4)],
    )
    .await;
    g.set_rules(
        &[int_leaf(0, "id", "GREATER_THAN", 1)],
        &[("name", upper(1, "name"))],
    );
    for snapshot_id in [None, Some(1), Some(2)] {
        let snapshot = match snapshot_id {
            Some(id) => Some(g.table.snapshot_manager().get_snapshot(id).await.unwrap()),
            None => None,
        };
        let rows = read_all(g.table.new_read_builder().with_snapshot(snapshot.as_ref()))
            .await
            .unwrap();
        let expected = match snapshot_id {
            None => vec![],
            Some(1) => vec![(2, Some("BOB".into()))],
            _ => vec![
                (2, Some("BOB".into())),
                (3, Some("CAROL".into())),
                (4, Some("DAVE".into())),
            ],
        };
        assert_eq!(id_names(&rows), expected);
    }
}

#[tokio::test]
async fn transported_splits_keep_captured_rules_and_require_live_authorization() {
    let g = written("transport", people, vec![people_rows(1..=3)]).await;
    g.set_rules(
        &[int_leaf(0, "id", "GREATER_THAN", 1)],
        &[("name", upper(1, "name"))],
    );
    let builder = g.table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let splits: Vec<_> = plan
        .splits()
        .iter()
        .map(|s| DataSplit::deserialize_split_v1(&s.serialize_split_v1().unwrap()).unwrap())
        .collect();
    let read = builder.new_read().unwrap();
    assert!(
        read.to_arrow(&splits).is_err(),
        "bytes alone do not grant access"
    );
    for relaxed in [false, true] {
        if relaxed {
            g.set_rules(&[], &[]);
        }
        let restored = read.authorize_splits(&splits).await.unwrap();
        let batches = read
            .to_arrow(&restored)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            id_names(&batches),
            [(2, Some("BOB".into())), (3, Some("CAROL".into()))]
        );
    }
    g.set_rules(&[int_leaf(0, "id", "EQUAL", 1)], &[]);
    assert!(
        read.authorize_splits(&splits).await.is_err(),
        "changed restrictions require a new plan"
    );
}

#[tokio::test]
async fn python_planned_data_splits_obtain_current_rules() {
    let g = written("unwrapped", people, vec![people_rows(1..=3)]).await;
    let plan = g.table.new_read_builder().new_scan().plan().await.unwrap();
    let mut splits = Vec::new();
    for split in plan.splits() {
        let mut json = serde_json::to_value(split).unwrap();
        json["query_auth_required"] = serde_json::json!(false);
        json["query_auth_response"] = serde_json::Value::Null;
        splits.push(serde_json::from_value(json).unwrap());
    }
    g.set_rules(&[int_leaf(0, "id", "EQUAL", 2)], &[]);
    let builder = g.table.new_read_builder();
    let read = builder.new_read().unwrap();
    let splits = read.authorize_splits(&splits).await.unwrap();
    let batches = read
        .to_arrow(&splits)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(ids(&batches), [2]);
}

#[tokio::test]
async fn old_files_with_dropped_stats_columns_remain_readable() {
    let g = written("dropped_stats", people, vec![people_rows(1..=3)]).await;
    let current = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .option("query-auth.enabled", "true")
        .build()
        .unwrap();
    g.ctx
        .server
        .set_table_schema_id("default", "dropped_stats", current, 1);
    let table = g.ctx.catalog.get_table(&g.identifier).await.unwrap();
    g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 1)], &[]);
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    assert!(plan
        .splits()
        .iter()
        .all(|s| s.data_files().iter().all(|f| f.schema_id == 0)));
    let rows = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(ids(&rows), [2, 3]);
}

#[tokio::test]
async fn branch_authorization_uses_the_decorated_identifier() {
    let g = guarded("main_auth", &["id"]).await;
    g.ctx.server.add_table_with_schema(
        "default",
        "main_auth$branch_dev",
        schema_of(&["id"], GUARDED),
        g.table.location(),
    );
    let branch = g
        .ctx
        .catalog
        .get_table(&Identifier::new("default", "main_auth$branch_dev"))
        .await
        .unwrap();
    branch.new_read_builder().new_scan().plan().await.unwrap();
    assert_eq!(
        g.ctx.server.auth_selects("default", "main_auth$branch_dev"),
        [None]
    );
    assert!(g.ctx.server.auth_selects("default", "main_auth").is_empty());
}

#[tokio::test]
async fn write_planning_rejects_rules_and_keeps_all_file_scan_guard() {
    let g = written("write_plan", people, vec![people_rows(1..=2)]).await;
    assert!(!g
        .table
        .new_read_builder()
        .new_scan()
        .plan_all()
        .await
        .unwrap()
        .splits()
        .is_empty());
    g.ctx
        .server
        .set_column_auth("default", "write_plan", vec!["id".into()]);
    let mut projected = g.table.new_read_builder();
    projected.with_projection(&["id"]).unwrap();
    assert_forbidden(projected.new_scan().plan_all().await.unwrap_err());
    g.ctx
        .server
        .set_column_auth("default", "write_plan", vec!["id".into(), "name".into()]);
    g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 1)], &[]);
    assert!(g
        .table
        .new_read_builder()
        .new_scan()
        .plan_all()
        .await
        .is_err());
    assert!(g
        .table
        .new_read_builder()
        .new_scan()
        .with_scan_all_files()
        .plan()
        .await
        .is_err());
}

#[cfg(feature = "internal-api")]
#[tokio::test]
async fn restore_historical_schema_without_startup_selectors() {
    let g = written("restore_schema", people, vec![people_rows(1..=3)]).await;
    let snapshot = g.table.resolve_read_snapshot().await.unwrap().unwrap();
    let schema = g.table.schema().clone();
    g.ctx
        .server
        .set_table_schema_id("default", "restore_schema", people(GUARDED), 1);
    let latest = g.ctx.catalog.get_table(&g.identifier).await.unwrap();
    assert_ne!(schema.id(), latest.schema().id());
    let restored = paimon::table::internal::copy_with_resolved_schema(&latest, schema, "main")
        .await
        .unwrap();
    g.set_rules(&[int_leaf(0, "id", "EQUAL", 2)], &[]);
    let mut builder = restored.new_read_builder();
    builder.with_snapshot(Some(&snapshot));
    assert_eq!(ids(&read_all(&builder).await.unwrap()), [2]);

    // An unrecognized definition must never inherit the catalog's grant.
    let changed = paimon::spec::TableSchema::new(0, &schema_of(&["id", "secret"], GUARDED));
    let changed = paimon::table::internal::copy_with_resolved_schema(&latest, changed, "main")
        .await
        .unwrap();
    assert_refused(
        changed
            .new_read_builder()
            .new_scan()
            .plan()
            .await
            .unwrap_err(),
    );
}

#[tokio::test]
async fn historical_schema_rules_use_null_for_new_columns_and_reject_renames() {
    let g = written("schema_history", people, vec![people_rows(1..=3)]).await;
    let mut value = serde_json::to_value(people(GUARDED)).unwrap();
    value["fields"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"id":2,"name":"n","type":"INT"}));
    let current: Schema = serde_json::from_value(value.clone()).unwrap();
    g.ctx
        .server
        .set_table_schema_id("default", "schema_history", current, 1);
    let latest = g.ctx.catalog.get_table(&g.identifier).await.unwrap();
    let historical = latest
        .copy_with_time_travel_strict(HashMap::from([("scan.snapshot-id".into(), "1".into())]))
        .await
        .unwrap();
    assert_eq!(historical.schema().id(), 0);
    assert_eq!(historical.schema().fields().len(), 2);
    g.set_rules(&[serde_json::json!({"kind":"LEAF","function":"IS_NULL","literals":[],"transform":{"name":"FIELD_REF","fieldRef":{"name":"n","type":"INT","index":2}}})], &[]);
    assert_eq!(
        ids(&read_all(&historical.new_read_builder()).await.unwrap()),
        [1, 2, 3]
    );
    g.set_rules(&[int_leaf(2, "n", "GREATER_THAN", 1)], &[]);
    assert!(ids(&read_all(&historical.new_read_builder()).await.unwrap()).is_empty());
    value["fields"][0]["name"] = serde_json::json!("renamed");
    g.ctx.server.set_table_schema_id(
        "default",
        "schema_history",
        serde_json::from_value(value).unwrap(),
        2,
    );
    g.set_rules(&[int_leaf(0, "renamed", "GREATER_THAN", 1)], &[]);
    assert!(historical
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .is_err());
}

#[tokio::test]
async fn fuse_file_io_keeps_rest_identity_and_original_metadata_paths() {
    for mode in ["pvfs", "raw"] {
        let g = written("mount_read", people, vec![people_rows(1..=3)]).await;
        let snapshot = g.table.snapshot_manager().get_snapshot(1).await.unwrap();
        let local = std::path::PathBuf::from(g.table.location());
        let root = g._tmp.path().join("fuse mount%");
        let mounted = match mode {
            "pvfs" => root.join("default/mount_read"),
            _ => root.join("warehouse/default/mount_read"),
        };
        std::fs::create_dir_all(mounted.parent().unwrap()).unwrap();
        std::fs::rename(local, &mounted).unwrap();
        let remote = "memory:/warehouse/default/mount_read";
        g.ctx
            .server
            .add_table_with_schema("default", "mount_read", people(GUARDED), remote);
        g.ctx
            .server
            .set_table_external("default", "mount_read", false);
        let mut options = g.ctx.catalog.options().clone();
        options.set("fuse.enabled", "true");
        let root_option = if mode == "raw" {
            url::Url::from_file_path(&root).unwrap().to_string()
        } else {
            root.to_str().unwrap().to_string()
        };
        options.set("fuse.root", root_option);
        options.set("fuse.mode", mode);
        options.set("fuse.validation-mode", "none");
        // There is no token endpoint: any accidental token request fails.
        options.set("data-token.enabled", "true");
        let catalog = RESTCatalog::new(options.clone(), false).await.unwrap();
        let response = catalog
            .get_table(&g.identifier)
            .await
            .unwrap()
            .rest_env()
            .unwrap()
            .api()
            .get_table(&g.identifier)
            .await
            .unwrap();
        let tables = [
            catalog.get_table(&g.identifier).await.unwrap(),
            Table::from_rest_response(g.identifier.clone(), response, options)
                .await
                .unwrap(),
        ];
        g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 1)], &[]);
        for table in tables {
            // A Python-resolved snapshot must still read all files through FUSE.
            assert_eq!(table.location(), remote);
            assert_eq!(table.rest_env().unwrap().identifier(), &g.identifier);
            assert_eq!(
                ids(
                    &read_all(table.new_read_builder().with_snapshot(Some(&snapshot)))
                        .await
                        .unwrap()
                ),
                [2, 3]
            );
            table
                .file_io()
                .new_output(&format!("{remote}/sidecar"))
                .unwrap()
                .write(bytes::Bytes::from_static(b"mounted write"))
                .await
                .unwrap();
            assert_eq!(
                std::fs::read(mounted.join("sidecar")).unwrap(),
                b"mounted write"
            );
        }
    }
}

#[tokio::test]
async fn fuse_validation_modes_control_mount_fallback() {
    for mode in ["strict", "warn", "none"] {
        let g = written("fuse_validation", people, vec![people_rows(1..=2)]).await;
        g.ctx
            .server
            .set_table_external("default", "fuse_validation", false);
        g.ctx
            .server
            .set_database_location("default", Some("memory:/warehouse/default"));
        let mut options = g.ctx.catalog.options().clone();
        options.set("fuse.enabled", "true");
        options.set("fuse.root", g._tmp.path().join("missing").to_str().unwrap());
        options.set("fuse.validation-mode", mode);
        let catalog = RESTCatalog::new(options, false).await.unwrap();
        match mode {
            "strict" => assert!(catalog
                .get_table(&g.identifier)
                .await
                .unwrap_err()
                .to_string()
                .contains("FUSE local path validation failed")),
            "warn" => {
                let table = catalog.get_table(&g.identifier).await.unwrap();
                assert_eq!(
                    ids(&read_all(&table.new_read_builder()).await.unwrap()),
                    [1, 2]
                );
                // A failed validation is cached; do not retry it on every table.
                g.ctx.server.add_no_permission_database("default");
                catalog.get_table(&g.identifier).await.unwrap();
                table
                    .rest_env()
                    .unwrap()
                    .get_table(&g.identifier)
                    .await
                    .unwrap();
            }
            _ => {
                g.ctx.server.add_no_permission_database("default");
                catalog.get_table(&g.identifier).await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn fuse_validation_caches_success_but_never_swallows_rest_errors() {
    let g = written("fuse_validation", people, vec![]).await;
    g.ctx
        .server
        .set_table_external("default", "fuse_validation", false);
    g.ctx
        .server
        .set_database_location("default", Some("memory:/warehouse/default"));
    let root = g._tmp.path().join("fuse mount%");
    std::fs::create_dir_all(root.join("default")).unwrap();
    let mut options = g.ctx.catalog.options().clone();
    options.set("fuse.enabled", "true");
    options.set(
        "fuse.root",
        url::Url::from_file_path(&root).unwrap().to_string(),
    );
    let catalog = RESTCatalog::new(options.clone(), false).await.unwrap();
    let table = catalog.get_table(&g.identifier).await.unwrap();
    g.ctx.server.add_no_permission_database("default");
    catalog.get_table(&g.identifier).await.unwrap();
    table
        .rest_env()
        .unwrap()
        .get_table(&g.identifier)
        .await
        .unwrap();
    for mode in ["strict", "warn"] {
        options.set("fuse.validation-mode", mode);
        let fresh = RESTCatalog::new(options.clone(), false).await.unwrap();
        let error = fresh.get_table(&g.identifier).await.unwrap_err();
        assert!(matches!(error, paimon::Error::RestApi { .. }));
    }
}

#[tokio::test]
async fn external_tables_ignore_fuse_and_invalid_fuse_options_fail_for_internal_tables() {
    let g = written("external_fuse", people, vec![]).await;
    g.ctx
        .server
        .set_table_external("default", "external_fuse", true);
    let mut options = g.ctx.catalog.options().clone();
    options.set("fuse.enabled", "true");
    let catalog = RESTCatalog::new(options.clone(), false).await.unwrap();
    // The fixture is external. Its normal FileIO never resolves a FUSE mount.
    catalog.get_table(&g.identifier).await.unwrap();
    g.ctx
        .server
        .set_table_external("default", "external_fuse", false);
    assert!(catalog
        .get_table(&g.identifier)
        .await
        .unwrap_err()
        .to_string()
        .contains("fuse.root"));
    options.set("fuse.root", g._tmp.path().to_str().unwrap());
    options.set("fuse.validation-mode", "invalid");
    let catalog = RESTCatalog::new(options, false).await.unwrap();
    assert!(catalog
        .get_table(&g.identifier)
        .await
        .unwrap_err()
        .to_string()
        .contains("fuse.validation-mode"));
}

pub(super) fn transport(plan: &paimon::table::Plan) -> Vec<DataSplit> {
    plan.splits()
        .iter()
        .map(|split| DataSplit::deserialize_split_v1(&split.serialize_split_v1().unwrap()).unwrap())
        .collect()
}

#[tokio::test]
async fn restored_splits_cannot_substitute_paths_metadata_vectors_or_raw_mode() {
    let g = written("restore_provenance", people, vec![people_rows(1..=2)]).await;
    let builder = g.table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let read = builder.new_read().unwrap();
    let splits = transport(&plan);
    for (field, value) in [
        (
            "bucket_path",
            serde_json::json!("file:///other/table/bucket-0"),
        ),
        ("snapshot_id", serde_json::json!(5678)),
        (
            "data_deletion_files",
            serde_json::json!([{"path":"file:///other/dv","offset":0,"length":1}]),
        ),
    ] {
        let mut json = serde_json::to_value(&splits[0]).unwrap();
        json[field] = value;
        let forged: DataSplit = serde_json::from_value(json).unwrap();
        assert!(read.authorize_splits(&[forged]).await.is_err(), "{field}");
    }
    for field in ["_FILE_NAME", "_EXTERNAL_PATH"] {
        let mut json = serde_json::to_value(&splits[0]).unwrap();
        json["data_files"][0][field] = serde_json::json!("file:///other/private.parquet");
        let forged: DataSplit = serde_json::from_value(json).unwrap();
        assert!(read.authorize_splits(&[forged]).await.is_err(), "{field}");
    }
}

#[tokio::test]
async fn authorized_pinned_snapshots_must_match_the_tables_snapshot() {
    let g = written(
        "pinned_metadata",
        people,
        vec![people_rows(1..=1), people_rows(2..=2)],
    )
    .await;
    let first = g.table.snapshot_manager().get_snapshot(1).await.unwrap();
    let second = g.table.snapshot_manager().get_snapshot(2).await.unwrap();
    let mut metadata = serde_json::to_value(&first).unwrap();
    // A captured snapshot id must not accidentally be paired with another
    // snapshot's manifest list when crossing the JSON boundary.
    metadata["deltaManifestList"] = serde_json::json!(second.delta_manifest_list());
    metadata["deltaManifestListSize"] = serde_json::json!(second.delta_manifest_list_size());
    let mixed: paimon::spec::Snapshot = serde_json::from_value(metadata).unwrap();
    let error = g
        .table
        .new_read_builder()
        .with_snapshot(Some(&mixed))
        .new_scan()
        .plan()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("pinned snapshot"), "{error}");
}

#[tokio::test]
async fn authorized_pinned_snapshot_can_verify_a_retained_tag_after_expiry_or_id_reuse() {
    for replaced in [false, true] {
        let g = written(
            "pinned_tag",
            people,
            vec![people_rows(1..=1), people_rows(2..=2)],
        )
        .await;
        let snapshot = g.table.snapshot_manager().get_snapshot(1).await.unwrap();
        g.ctx
            .catalog
            .create_tag(&g.identifier, "before", Some(snapshot.id()), false)
            .await
            .unwrap();
        let path = g.table.snapshot_manager().snapshot_path(1);
        if replaced {
            let later = g.table.snapshot_manager().get_snapshot(2).await.unwrap();
            let mut json = serde_json::to_value(later).unwrap();
            json["id"] = serde_json::json!(1);
            g.table
                .file_io()
                .new_output(&path)
                .unwrap()
                .write(bytes::Bytes::from(serde_json::to_vec(&json).unwrap()))
                .await
                .unwrap();
        } else {
            g.table.file_io().delete_file(&path).await.unwrap();
        }
        let retained = g
            .ctx
            .catalog
            .get_tag(&g.identifier, "before")
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&retained.snapshot).unwrap(),
            serde_json::to_value(&snapshot).unwrap()
        );
        let rows = read_all(g.table.new_read_builder().with_snapshot(Some(&snapshot)))
            .await
            .unwrap();
        assert_eq!(ids(&rows), [1]);
    }
}

#[tokio::test]
async fn authorized_pinned_latest_can_use_rest_when_tag_metadata_is_unavailable() {
    let g = written("pinned_rest", people, vec![people_rows(1..=1)]).await;
    g.ctx
        .server
        .set_table_external("default", "pinned_rest", false);
    let snapshot = g.table.snapshot_manager().get_snapshot(1).await.unwrap();
    let source = std::path::PathBuf::from(g.table.location());
    let root = tempfile::tempdir().unwrap();
    let mounted = root.path().join("default/pinned_rest");
    for directory in ["manifest", "bucket-0"] {
        let destination = mounted.join(directory);
        std::fs::create_dir_all(&destination).unwrap();
        for file in std::fs::read_dir(source.join(directory)).unwrap() {
            let file = file.unwrap();
            std::fs::copy(file.path(), destination.join(file.file_name())).unwrap();
        }
    }
    // The mount exposes data/manifests but no snapshot directory. A broken
    // tag file must not block validation against the current catalog snapshot.
    std::fs::create_dir_all(mounted.join("tag")).unwrap();
    std::fs::write(mounted.join("tag/tag-broken"), "not snapshot JSON").unwrap();
    let mut options = g.ctx.catalog.options().clone();
    options.set("fuse.enabled", "true");
    options.set("fuse.root", root.path().to_str().unwrap());
    options.set("fuse.validation-mode", "none");
    let table = RESTCatalog::new(options, false)
        .await
        .unwrap()
        .get_table(&g.identifier)
        .await
        .unwrap();
    let error = table.tag_manager().list_all().await.unwrap_err();
    assert!(
        error.to_string().contains("tag 'broken' JSON invalid"),
        "{error}"
    );
    let rows = read_all(table.new_read_builder().with_snapshot(Some(&snapshot)))
        .await
        .unwrap();
    assert_eq!(ids(&rows), [1]);
}

#[tokio::test]
async fn authorized_repin_ignores_log_offsets_absent_from_the_python_transport() {
    let g = written(
        "pinned_offsets",
        people,
        vec![people_rows(1..=1), people_rows(2..=2)],
    )
    .await;
    let snapshot = g.table.snapshot_manager().get_snapshot(1).await.unwrap();
    let mut json = serde_json::to_value(&snapshot).unwrap();
    json["logOffsets"] = serde_json::json!({"0": 42});
    g.table
        .file_io()
        .new_output(&g.table.snapshot_manager().snapshot_path(1))
        .unwrap()
        .write(bytes::Bytes::from(serde_json::to_vec(&json).unwrap()))
        .await
        .unwrap();
    let view = g
        .table
        .copy_with_time_travel_strict(HashMap::from([("scan.snapshot-id".into(), "1".into())]))
        .await
        .unwrap();
    let rows = read_all(&view.new_read_builder()).await.unwrap();
    assert_eq!(ids(&rows), [1]);
    g.table
        .file_io()
        .delete_file(&g.table.snapshot_manager().snapshot_path(1))
        .await
        .unwrap();
    // Snapshot is the equivalent Python read view, without logOffsets.
    let rows = read_all(view.new_read_builder().with_snapshot(Some(&snapshot)))
        .await
        .unwrap();
    assert_eq!(ids(&rows), [1]);
}

#[tokio::test]
async fn retained_snapshot_authorization_and_selector_replacement() {
    let g = written(
        "retained",
        people,
        vec![people_rows(1..=1), people_rows(2..=2)],
    )
    .await;
    let snapshot = g.table.snapshot_manager().get_snapshot(1).await.unwrap();
    let head = paimon::table::ReadSnapshot::new(Some(&snapshot));
    let mut builder = g.table.new_read_builder();
    builder.with_snapshot(head.clone());
    let plan = builder.new_scan().plan().await.unwrap();
    let read = builder.new_read().unwrap();
    let splits = transport(&plan);
    let other = g.table.snapshot_manager().get_snapshot(2).await.unwrap();
    assert!(g
        .table
        .new_read_builder()
        .with_snapshot(Some(&other))
        .new_read()
        .unwrap()
        .authorize_splits(&splits)
        .await
        .is_err());
    g.table
        .file_io()
        .delete_file(&g.table.snapshot_manager().snapshot_path(1))
        .await
        .unwrap();
    let rows = read_all(g.table.new_read_builder().with_snapshot(head))
        .await
        .unwrap();
    assert_eq!(ids(&rows), [1]);
    let restored = read.authorize_splits(&splits).await.unwrap();
    let rows = read
        .to_arrow(&restored)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(ids(&rows), [1]);
}

#[tokio::test]
async fn restored_partition_predicates_require_permission_and_unmasked_values() {
    let schema = |options: &[(&str, &str)]| {
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("region", DataType::VarChar(VarCharType::string_type()))
            .partition_keys(["region"])
            .options(
                options
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.to_string())),
            )
            .build()
            .unwrap()
    };
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from(vec![1, 2])) as arrow_array::ArrayRef,
        ),
        (
            "region",
            Arc::new(StringArray::from(vec!["secret", "public"])) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    let g = written("restore_partition", schema, vec![batch]).await;
    let plan = g.table.new_read_builder().new_scan().plan().await.unwrap();
    let splits = transport(&plan);
    // A transported split still requires rules when this freshly loaded
    // reader predates/does not enable query-auth locally. Its partition
    // predicate follows the ordinary split-metadata path.
    g.ctx
        .server
        .set_table_schema_id("default", "restore_partition", schema(&[]), 0);
    let unmarked = g.ctx.catalog.get_table(&g.identifier).await.unwrap();
    let pb = PredicateBuilder::new(unmarked.schema().fields());
    let mut builder = unmarked.new_read_builder();
    builder
        .with_projection(&["id"])
        .unwrap()
        .with_filter(pb.equal("region", Datum::String("secret".into())).unwrap());
    let read = builder.new_read().unwrap();
    g.ctx
        .server
        .set_column_auth("default", "restore_partition", vec!["id".into()]);
    assert!(read.authorize_splits(&splits).await.is_err());
    g.ctx.server.set_column_auth(
        "default",
        "restore_partition",
        vec!["id".into(), "region".into()],
    );
    g.set_rules(&[], &[("region", upper(1, "region"))]);
    let restored = read.authorize_splits(&splits).await.unwrap_err();
    assert!(restored.to_string().contains("transported rules differ"));
    let current = transport(&g.table.new_read_builder().new_scan().plan().await.unwrap());
    assert!(
        read.authorize_splits(&current).await.is_err(),
        "raw partition selection must not bypass masking"
    );
}

#[tokio::test]
async fn transported_batch_events_keep_their_configured_window() {
    let g = written(
        "event_restore",
        people,
        vec![people_rows(1..=2), people_rows(3..=4)],
    )
    .await;
    g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 1)], &[]);
    let view = |range: &str| {
        g.table.copy_with_options(HashMap::from([(
            "incremental-between".into(),
            range.into(),
        )]))
    };
    let selected = view("0,2");
    let builder = selected.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let splits = transport(&plan);
    let read = builder.new_read().unwrap();
    let restored = read.authorize_splits(&splits).await.unwrap();
    let rows = read
        .to_arrow(&restored)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(ids(&rows), [2, 3, 4]);
    let narrower = view("1,2");
    let read = narrower.new_read_builder().new_read().unwrap();
    assert!(read.authorize_splits(&splits).await.is_err());
}

#[tokio::test]
async fn transported_stream_delta_is_verified_separately_from_snapshot_mode() {
    let g = written(
        "stream_restore",
        people,
        vec![people_rows(1..=2), people_rows(3..=4)],
    )
    .await;
    g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 1)], &[]);
    let mut scan = g.table.new_stream_scan().unwrap();
    scan.restore(Some(2)).unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert!(plan.splits().iter().all(DataSplit::is_streaming));
    let splits = transport(&plan);
    let builder = g.table.new_read_builder();
    let read = builder.new_read().unwrap();
    let restored = read.authorize_splits(&splits).await.unwrap();
    let rows = read
        .to_arrow(&restored)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(ids(&rows), [3, 4]);
    // An ordinary state file not emitted by snapshot 2's delta cannot be
    // relabelled as a streaming event, even after a valid snapshot split.
    let full = transport(&builder.new_scan().plan().await.unwrap());
    let old = full
        .iter()
        .find(|s| s.data_files().iter().any(|f| f.min_sequence_number == 0))
        .unwrap();
    let mut json = serde_json::to_value(old).unwrap();
    json["is_streaming"] = serde_json::json!(true);
    let fake: DataSplit = serde_json::from_value(json).unwrap();
    assert!(read.authorize_splits(&[old.clone(), fake]).await.is_err());
}

fn pk_people(options: &[(&str, &str)]) -> Schema {
    Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .primary_key(["id"])
        .option("bucket", "1")
        .options(
            options
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string())),
        )
        .build()
        .unwrap()
}

async fn assert_restored_ids(
    builder: &paimon::table::ReadBuilder<'_>,
    plan: &paimon::table::Plan,
    expected: &[i32],
) {
    let read = builder.new_read().unwrap();
    let restored = read.authorize_splits(&transport(plan)).await.unwrap();
    for files in [plan.splits(), restored.as_slice()] {
        let rows = read
            .to_arrow(files)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(ids(&rows), expected);
    }
}

async fn writer_table(g: &Guarded) -> Table {
    let mut options = Options::new();
    options.set(
        CatalogOptions::WAREHOUSE,
        g._tmp.path().to_string_lossy().replace('\\', "/"),
    );
    FileSystemCatalog::new(options)
        .unwrap()
        .get_table(&g.identifier)
        .await
        .unwrap()
}

#[tokio::test]
async fn transported_timestamp_window_keeps_its_end_after_an_append() {
    let g = written("timestamp_append", people, vec![people_rows(1..=2)]).await;
    let selected = g.table.copy_with_options(HashMap::from([(
        "incremental-between-timestamp".into(),
        format!("0,{}", i64::MAX),
    )]));
    let writer = writer_table(&g).await;
    let builder = selected.new_read_builder();
    let reader = builder.new_read().unwrap();
    // Cover both a single delta and a combined batch containing older files.
    for (end, next, expected) in [(1, 3..=4, &[1, 2][..]), (2, 5..=6, &[1, 2, 3, 4][..])] {
        let plan = builder.new_scan().plan().await.unwrap();
        assert_eq!(plan.snapshot_id(), Some(end));
        let splits = transport(&plan);
        reader.authorize_splits(&splits).await.unwrap();
        write_batch(&writer, people_rows(next), &format!("writer-{end}")).await;
        assert_eq!(
            builder.new_scan().plan().await.unwrap().snapshot_id(),
            Some(end + 1)
        );
        let restored = reader.authorize_splits(&splits).await.unwrap();
        let rows = reader
            .to_arrow(&restored)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(ids(&rows), expected);
    }
}

#[tokio::test]
async fn transported_timestamp_window_uses_the_next_retained_snapshot() {
    let g = written(
        "timestamp_gap",
        people,
        (1..=5).map(|id| people_rows(id..=id)).collect(),
    )
    .await;
    let writer = writer_table(&g).await;
    for id in 1..=5 {
        set_snapshot_time(&writer, id, id * 100).await;
    }
    let manager = writer.snapshot_manager();
    manager.delete_snapshot(3).await.unwrap();
    let head = manager.get_snapshot(5).await.unwrap();
    let window = |end| {
        g.table.copy_with_options(HashMap::from([(
            "incremental-between-timestamp".into(),
            format!("0,{end}"),
        )]))
    };
    let table = window(350);
    let mut builder = table.new_read_builder();
    builder.with_snapshot(Some(&head));
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.snapshot_id(), Some(2));
    assert_restored_ids(&builder, &plan, &[1, 2]).await;

    // The same end is invalid if the next retained commit also falls in range.
    let wider = window(450);
    let mut read = wider.new_read_builder();
    read.with_snapshot(Some(&head));
    let err = read
        .new_read()
        .unwrap()
        .authorize_splits(&transport(&plan))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("incremental window"), "{err}");
}

#[tokio::test]
async fn transported_timestamp_window_preserves_exact_match_among_ties() {
    let commits = (1..=7).map(|id| people_rows(id..=id)).collect();
    let g = written("timestamp_ties", people, commits).await;
    let table = writer_table(&g).await;
    for (id, time) in (1..).zip([100, 100, 100, 200, 300, 400, 500]) {
        set_snapshot_time(&table, id, time).await;
    }
    // Java stops at the first exact match encountered in the full history.
    // The tie can be at either the inclusive end or the exclusive start.
    for (range, end, ids) in [("0,100", 2, &[1, 2][..]), ("100,300", 5, &[3, 4, 5][..])] {
        let selected = g.table.copy_with_options(HashMap::from([(
            "incremental-between-timestamp".into(),
            range.into(),
        )]));
        let builder = selected.new_read_builder();
        let plan = builder.new_scan().plan().await.unwrap();
        assert_eq!(plan.snapshot_id(), Some(end));
        assert_restored_ids(&builder, &plan, ids).await;
    }
}

#[tokio::test]
async fn transported_stream_uses_checkpoint_even_with_batch_options() {
    let g = written(
        "stream_with_window",
        people,
        vec![people_rows(1..=2), people_rows(3..=4)],
    )
    .await;
    for (range, mode) in [("0,1", "auto"), ("0,2", "changelog")] {
        let selected = g.table.copy_with_options(HashMap::from([
            ("incremental-between".into(), range.into()),
            ("incremental-between-scan-mode".into(), mode.into()),
        ]));
        let mut scan = selected.new_stream_scan().unwrap();
        scan.restore(Some(2)).unwrap();
        let plan = scan.plan().await.unwrap().unwrap();
        assert_eq!(plan.snapshot_id(), Some(2));
        assert_restored_ids(&selected.new_read_builder(), &plan, &[3, 4]).await;
    }
}

#[tokio::test]
async fn transported_pk_stream_at_batch_end_reads_only_checkpoint_delta() {
    let g = written(
        "stream_pk_window",
        pk_people,
        vec![people_rows(1..=2), people_rows(1..=2)],
    )
    .await;
    let selected = g.table.copy_with_options(HashMap::from([(
        "incremental-between".into(),
        "0,2".into(),
    )]));
    let mut scan = selected.new_stream_scan().unwrap();
    scan.restore(Some(2)).unwrap();
    let plan = scan.plan().await.unwrap().unwrap();
    assert_eq!(plan.splits()[0].data_files().len(), 1);
    let builder = selected.new_read_builder();
    assert_restored_ids(&builder, &plan, &[1, 2]).await;

    // A non-raw batch still needs both versions of these keys, even if
    // the remaining file on its own would be a valid checkpoint delta.
    let batch = builder.new_scan().plan().await.unwrap();
    let [split] = batch.splits() else {
        panic!("expected one merge group")
    };
    assert!(!split.raw_convertible());
    assert_restored_ids(&builder, &batch, &[1, 1, 2, 2]).await;
    let mut partial = serde_json::to_value(&transport(&batch)[0]).unwrap();
    partial["data_files"] = serde_json::to_value(plan.splits()[0].data_files()).unwrap();
    let partial = serde_json::from_value(partial).unwrap();
    assert!(builder
        .new_read()
        .unwrap()
        .authorize_splits(&[partial])
        .await
        .is_err());
}

#[tokio::test]
async fn transported_incremental_projection_omits_unread_blob_file() {
    let batch = blob_batch(vec![1, 2], vec!["a", "b"], vec![vec![1], vec![2]]);
    let g = written("projection_window", blob_schema, vec![batch]).await;
    let selected = g.table.copy_with_options(HashMap::from([(
        "incremental-between".into(),
        "0,1".into(),
    )]));
    let full = selected.new_read_builder().new_scan().plan().await.unwrap();
    assert_eq!(full.splits()[0].data_files().len(), 2);
    let mut builder = selected.new_read_builder();
    builder.with_projection(&["id"]).unwrap();
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.splits()[0].data_files().len(), 1);
    assert_restored_ids(&builder, &plan, &[1, 2]).await;
    let full_read = selected.new_read_builder().new_read().unwrap();
    assert!(full_read.authorize_splits(&transport(&plan)).await.is_err());
}

#[tokio::test]
async fn transported_incremental_pk_scan_accepts_key_pruning() {
    for second in [3..=4, 2..=3] {
        let g = written(
            "pruned_pk_window",
            pk_people,
            vec![people_rows(1..=2), people_rows(second)],
        )
        .await;
        let selected = g.table.copy_with_options(HashMap::from([(
            "incremental-between-timestamp".into(),
            format!("0,{}", i64::MAX),
        )]));
        let full = selected.new_read_builder().new_scan().plan().await.unwrap();
        for key in [3, 1] {
            let mut builder = selected.new_read_builder();
            builder.with_filter(
                PredicateBuilder::new(selected.schema().fields())
                    .equal("id", Datum::Int(key))
                    .unwrap(),
            );
            let plan = builder.new_scan().plan().await.unwrap();
            assert_eq!(plan.splits().len(), 1);
            assert_eq!(plan.splits()[0].data_files().len(), 1);
            assert_restored_ids(&builder, &plan, &[key]).await;
            // A filtered reader may also consume a complete, unpruned plan.
            assert_restored_ids(&builder, &full, &[key]).await;
        }
    }
}

#[tokio::test]
async fn transported_pk_scan_keeps_file_creation_filter_before_merging() {
    let g = written("pk_creation_time", pk_people, vec![people_rows(1..=2)]).await;
    let table = writer_table(&g).await;
    let first = table.new_read_builder().new_scan().plan().await.unwrap();
    let created = first.splits()[0].data_files()[0].creation_time.unwrap();
    // Control the metadata explicitly so both writes may finish in one millisecond.
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&people_rows(1..=2)).await.unwrap();
    let mut messages = writer.prepare_commit().await.unwrap();
    let file = &mut messages[0].new_files[0];
    file.creation_time = Some(created + chrono::Duration::seconds(1));
    let boundary = file.creation_time_epoch_millis().unwrap().unwrap();
    builder.new_commit().commit(messages).await.unwrap();
    let full = g.table.new_read_builder().new_scan().plan().await.unwrap();
    assert_eq!(full.splits()[0].data_files().len(), 2);
    let selected = g.table.copy_with_options(HashMap::from([(
        "scan.file-creation-time-millis".into(),
        boundary.to_string(),
    )]));
    let builder = selected.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.splits().len(), 1);
    assert_eq!(plan.splits()[0].data_files().len(), 1);
    assert_restored_ids(&builder, &plan, &[1, 2]).await;
    assert!(builder
        .new_read()
        .unwrap()
        .authorize_splits(&transport(&full))
        .await
        .is_err());
}

#[tokio::test]
async fn transported_primary_key_splits_cannot_drop_merge_inputs_or_read_them_raw() {
    let g = written(
        "pk_restore",
        pk_people,
        vec![people_rows(1..=2), people_rows(1..=2)],
    )
    .await;
    let builder = g.table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let splits = transport(&plan);
    assert_eq!(splits.len(), 1);
    assert!(!splits[0].raw_convertible());
    let read = builder.new_read().unwrap();
    for mode in ["raw", "omit", "duplicate"] {
        let mut json = serde_json::to_value(&splits[0]).unwrap();
        match mode {
            "raw" => json["raw_convertible"] = serde_json::json!(true),
            "omit" => {
                json["data_files"].as_array_mut().unwrap().pop();
            }
            _ => {
                let file = json["data_files"][0].clone();
                json["data_files"].as_array_mut().unwrap().push(file);
            }
        }
        let forged: DataSplit = serde_json::from_value(json).unwrap();
        assert!(read.authorize_splits(&[forged]).await.is_err());
    }
    let restored = read.authorize_splits(&splits).await.unwrap();
    assert_eq!(
        ids(&read
            .to_arrow(&restored)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()),
        [1, 2]
    );
}

#[tokio::test]
async fn transported_rules_allow_reordered_equivalent_conjunctions() {
    let g = written("reordered_rules", people, vec![people_rows(1..=4)]).await;
    let a = int_leaf(0, "id", "GREATER_THAN", 1);
    let b = int_leaf(0, "id", "LESS_THAN", 4);
    g.set_rules(&[a.clone(), b.clone()], &[]);
    let builder = g.table.new_read_builder();
    let splits = transport(&builder.new_scan().plan().await.unwrap());
    let reader = builder.new_read().unwrap();
    for filters in [
        vec![b.clone(), a.clone()],
        vec![
            serde_json::json!({"kind":"COMPOUND","function":"AND","children":[b.clone(),a.clone()]}),
        ],
    ] {
        g.set_rules(&filters, &[]);
        let restored = reader.authorize_splits(&splits).await.unwrap();
        assert_eq!(
            ids(&reader
                .to_arrow(&restored)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()),
            [2, 3]
        );
    }
}

#[tokio::test]
async fn transported_optional_bucket_layout_uses_canonical_snapshot_paths() {
    let g = written("optional_layout", people, vec![people_rows(1..=2)]).await;
    let builder = g.table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let mut splits = transport(&plan);
    for split in &mut splits {
        let mut json = serde_json::to_value(&split).unwrap();
        json["total_buckets"] = serde_json::Value::Null;
        if split.bucket_path().starts_with('/') {
            json["bucket_path"] = serde_json::json!(format!("file://{}", split.bucket_path()));
        }
        *split = serde_json::from_value(json).unwrap();
    }
    let reader = builder.new_read().unwrap();
    let restored = reader.authorize_splits(&splits).await.unwrap();
    assert!(restored
        .iter()
        .zip(plan.splits())
        .all(|(restored, original)| { restored.bucket_path() == original.bucket_path() }));
    assert_eq!(
        ids(&reader
            .to_arrow(&restored)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()),
        [1, 2]
    );
}

#[tokio::test]
async fn file_scan_requires_unrestricted_whole_table_authorization() {
    let g = written("raw_files", people, vec![people_rows(1..=2)]).await;
    let mut projected = g.table.new_read_builder();
    projected.with_projection(&["id"]).unwrap().with_limit(0);
    let files = projected.new_scan().plan_files().await.unwrap();
    assert_eq!(files.snapshot_id(), Some(1));
    assert!(
        !files.files().is_empty(),
        "row LIMIT must not hide metadata"
    );
    assert_eq!(
        g.ctx.server.auth_selects("default", "raw_files").last(),
        Some(&None)
    );

    g.ctx
        .server
        .set_column_auth("default", "raw_files", vec!["id".into()]);
    assert_forbidden(projected.new_scan().plan_files().await.unwrap_err());
    g.ctx
        .server
        .set_column_auth("default", "raw_files", vec!["id".into(), "name".into()]);
    for (filters, masks) in [
        (vec![int_leaf(0, "id", "GREATER_THAN", 1)], vec![]),
        (vec![], vec![("name", upper(1, "name"))]),
    ] {
        g.set_rules(&filters, &masks);
        assert!(projected.new_scan().plan_files().await.is_err());
        let empty = g.table.copy_with_options(HashMap::from([
            ("incremental-between-timestamp".into(), "100,100".into()),
            ("scan.mode".into(), "incremental".into()),
        ]));
        assert!(
            empty
                .new_read_builder()
                .new_scan()
                .plan_files()
                .await
                .is_err(),
            "empty timestamp windows must authorize before returning metadata"
        );
    }
}

#[tokio::test]
async fn file_scan_refuses_a_replaced_schema() {
    let g = guarded("file_schema", &["id"]).await;
    let replaced = g
        .table
        .copy_with_resolved_schema(
            paimon::spec::TableSchema::new(0, &schema_of(&["id", "secret"], GUARDED)),
            "main",
        )
        .unwrap();
    assert_refused(
        replaced
            .new_read_builder()
            .new_scan()
            .plan_files()
            .await
            .unwrap_err(),
    );
    g.ctx.server.set_table_schema_id(
        "default",
        "file_schema",
        schema_of(&["id", "extra"], GUARDED),
        0,
    );
    assert_drifted(
        g.table
            .new_read_builder()
            .new_scan()
            .plan_files()
            .await
            .unwrap_err(),
        "serves other columns",
    );
}

#[tokio::test]
async fn file_scan_checks_identity_after_planning_empty_file_sets() {
    for timestamp_window in [false, true] {
        let name = if timestamp_window {
            "empty_file_window"
        } else {
            "empty_file_table"
        };
        let g = guarded(name, &["id"]).await;
        let selected = if timestamp_window {
            g.table.copy_with_options(HashMap::from([
                ("incremental-between-timestamp".into(), "100,100".into()),
                ("scan.mode".into(), "incremental".into()),
            ]))
        } else {
            g.table.clone()
        };
        g.ctx
            .server
            .set_table_uuid_after_calls("default", name, "replacement-after-grant", 2);
        assert_drifted(
            selected
                .new_read_builder()
                .new_scan()
                .plan_files()
                .await
                .unwrap_err(),
            "now resolves to uuid",
        );
    }
}

async fn set_snapshot_time(table: &Table, id: i64, time: i64) {
    let manager = table.snapshot_manager();
    let mut json = serde_json::to_value(manager.get_snapshot(id).await.unwrap()).unwrap();
    json["timeMillis"] = time.into();
    table
        .file_io()
        .new_output(&manager.snapshot_path(id))
        .unwrap()
        .write(serde_json::to_vec(&json).unwrap().into())
        .await
        .unwrap();
}

#[tokio::test]
async fn transported_timestamp_window_keeps_tied_start_after_append_above_end() {
    for (name, times, added, expected, new_ids) in [
        (
            "tied_start_append",
            &[100, 100, 100, 200][..],
            &[300][..],
            &[3, 4][..],
            &[4][..],
        ),
        // Neither the current history nor its prefix ending at snapshot 3
        // has the same binary-search midpoint as the original five commits.
        (
            "tied_start_middle",
            &[100, 100, 200, 300, 400][..],
            &[500, 600][..],
            &[2, 3][..],
            &[3][..],
        ),
    ] {
        let g = written(
            name,
            people,
            (1..=times.len() as i32)
                .map(|id| people_rows(id..=id))
                .collect(),
        )
        .await;
        let writer = writer_table(&g).await;
        for (id, &time) in (1..).zip(times) {
            set_snapshot_time(&writer, id, time).await;
        }
        let table = g.table.copy_with_options(HashMap::from([(
            "incremental-between-timestamp".into(),
            "100,200".into(),
        )]));
        let builder = table.new_read_builder();
        let plan = builder.new_scan().plan().await.unwrap();
        assert_restored_ids(&builder, &plan, expected).await;
        for (id, &time) in (times.len() as i32 + 1..).zip(added) {
            write_batch(&writer, people_rows(id..=id), "later").await;
            set_snapshot_time(&writer, i64::from(id), time).await;
        }
        let fresh = builder.new_scan().plan().await.unwrap();
        assert_eq!(fresh.snapshot_id(), plan.snapshot_id());
        assert_restored_ids(&builder, &fresh, new_ids).await;
        assert_restored_ids(&builder, &plan, expected).await;
    }

    // A shorter history would add commit 4 to the overlapping primary-key
    // group. Only 5 and 6 were selected by the original binary search.
    let g = written(
        "tied_start_pk",
        pk_people,
        (1..=7).map(|_| people_rows(1..=1)).collect(),
    )
    .await;
    let writer = writer_table(&g).await;
    for (id, time) in (1..).zip([100, 100, 100, 100, 200, 200, 300]) {
        set_snapshot_time(&writer, id, time).await;
    }
    let table = g.table.copy_with_options(HashMap::from([(
        "incremental-between-timestamp".into(),
        "100,200".into(),
    )]));
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.snapshot_id(), Some(6));
    assert_restored_ids(&builder, &plan, &[1, 1]).await;
}

#[tokio::test]
async fn transported_full_scan_retains_its_mode_on_a_windowed_table() {
    let g = written(
        "full_target",
        people,
        vec![people_rows(1..=2), people_rows(3..=4)],
    )
    .await;
    let head = g.table.resolve_read_snapshot().await.unwrap().unwrap();
    for (key, value) in [
        ("incremental-between", "1,2"),
        ("scan.file-creation-time-millis", "4102444800000"),
    ] {
        let table = g
            .table
            .copy_with_options(HashMap::from([(key.into(), value.into())]));
        let mut builder = table.new_read_builder();
        builder.with_snapshot(Some(&head));
        let window = builder.new_read().unwrap();
        let plan = builder.with_full_scan().new_scan().plan().await.unwrap();
        assert_restored_ids(&builder, &plan, &[1, 2, 3, 4]).await;
        assert!(window.authorize_splits(&transport(&plan)).await.is_err());
    }
}

#[tokio::test]
async fn transported_creation_time_below_pinned_head_survives_expiration() {
    let g = written(
        "creation_pinned",
        people,
        (1..=3).map(|i| people_rows(i..=i)).collect(),
    )
    .await;
    let writer = writer_table(&g).await;
    for id in 1..=3 {
        set_snapshot_time(&writer, id, id * 100).await;
    }
    let table = g.table.copy_with_options(HashMap::from([(
        "scan.creation-time-millis".into(),
        "150".into(),
    )]));
    let head = writer.snapshot_manager().get_snapshot(3).await.unwrap();
    let mut builder = table.new_read_builder();
    builder.with_snapshot(Some(&head));
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.snapshot_id(), Some(2));
    writer
        .snapshot_manager()
        .write_earliest_hint(2)
        .await
        .unwrap();
    writer.snapshot_manager().delete_snapshot(1).await.unwrap();
    assert_eq!(
        builder.new_scan().plan().await.unwrap().snapshot_id(),
        Some(3)
    );
    assert_restored_ids(&builder, &plan, &[1, 2]).await;
}

#[tokio::test]
async fn transported_creation_time_keeps_snapshot_after_earliest_advances() {
    let g = written(
        "creation_earliest",
        people,
        vec![people_rows(1..=2), people_rows(3..=4)],
    )
    .await;
    let writer = writer_table(&g).await;
    let complete = writer.new_read_builder().new_scan().plan().await.unwrap();
    let boundary = complete
        .splits()
        .iter()
        .flat_map(DataSplit::data_files)
        .map(|f| f.creation_time_epoch_millis().unwrap().unwrap())
        .max()
        .unwrap()
        + 100;
    set_snapshot_time(&writer, 1, boundary - 1).await;
    set_snapshot_time(&writer, 2, boundary + 1).await;
    let table = g.table.copy_with_options(HashMap::from([(
        "scan.creation-time-millis".into(),
        boundary.to_string(),
    )]));
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.snapshot_id(), Some(2));
    assert_restored_ids(&builder, &plan, &[1, 2, 3, 4]).await;
    writer
        .snapshot_manager()
        .write_earliest_hint(2)
        .await
        .unwrap();
    assert!(builder.new_scan().plan().await.unwrap().splits().is_empty());
    assert_restored_ids(&builder, &plan, &[1, 2, 3, 4]).await;

    // A later snapshot cannot have been the first at or after the cutoff.
    // Its complete inventory must still fail the creation-time filter.
    write_batch(&writer, people_rows(5..=6), "later").await;
    set_snapshot_time(&writer, 3, boundary + 2).await;
    let full = g.table.new_read_builder().new_scan().plan().await.unwrap();
    assert!(builder
        .new_read()
        .unwrap()
        .authorize_splits(&transport(&full))
        .await
        .is_err());
}

#[tokio::test]
async fn configured_diff_rejects_restricted_query_authorization() {
    for (name, schema) in [
        ("tag_diff_append", people as fn(&[(&str, &str)]) -> Schema),
        ("tag_diff_pk", pk_people),
        ("diff_evolution", |options| {
            let mut options = options.to_vec();
            options.extend([
                ("data-evolution.enabled", "true"),
                ("row-tracking.enabled", "true"),
            ]);
            people(&options)
        }),
    ] {
        let g = written(name, schema, vec![people_rows(1..=1), people_rows(2..=2)]).await;
        let writer = writer_table(&g).await;
        for (tag, id) in [("A", 1), ("B", 2)] {
            set_snapshot_time(&writer, id, id * 100).await;
            let snapshot = writer.snapshot_manager().get_snapshot(id).await.unwrap();
            writer.tag_manager().create(tag, &snapshot).await.unwrap();
        }
        g.set_rules(&[int_leaf(0, "id", "EQUAL", 2)], &[]);
        let diff = g.table.copy_with_options(HashMap::from([(
            "incremental-between-scan-mode".into(),
            "diff".into(),
        )]));
        for (source, key, range) in [
            (&g.table, "incremental-between", "A,B"),
            (&diff, "incremental-between", "1,2"),
            (&diff, "incremental-between-timestamp", "100,200"),
            (&diff, "incremental-between-timestamp", "110,190"),
            (&diff, "incremental-between-timestamp", "0,200"),
        ] {
            let view = source.copy_with_options([(key.into(), range.into())].into());
            let scan = view.new_read_builder().new_scan();
            assert_refused(scan.plan().await.unwrap_err());
            assert_refused(scan.plan_files().await.unwrap_err());
        }
    }
}

#[tokio::test]
async fn transported_batch_events_cannot_restore_as_diff() {
    let g = written(
        "diff_restore",
        people,
        vec![people_rows(1..=1), people_rows(2..=2)],
    )
    .await;
    let writer = writer_table(&g).await;
    set_snapshot_time(&writer, 1, 100).await;
    set_snapshot_time(&writer, 2, 200).await;
    let head = writer.snapshot_manager().get_snapshot(2).await.unwrap();
    for (key, range) in [
        ("incremental-between", "1,2"),
        ("incremental-between-timestamp", "0,200"),
    ] {
        let events = g
            .table
            .copy_with_options([(key.into(), range.into())].into());
        let mut builder = events.new_read_builder();
        builder.with_snapshot(Some(&head));
        let plan = builder.new_scan().plan().await.unwrap();
        let splits = transport(&plan);
        assert!(!splits.is_empty() && splits.iter().all(DataSplit::is_streaming));
        builder
            .new_read()
            .unwrap()
            .authorize_splits(&splits)
            .await
            .unwrap();

        let diff = events
            .copy_with_options([("incremental-between-scan-mode".into(), "diff".into())].into());
        let mut builder = diff.new_read_builder();
        builder.with_snapshot(Some(&head));
        let read = builder.new_read().unwrap();
        let err = read.authorize_splits(&splits).await.unwrap_err();
        assert!(err.to_string().contains("incremental window"), "{err}");
    }
}

#[tokio::test]
async fn transported_tag_range_can_end_before_the_pinned_snapshot() {
    let g = written(
        "tag_range",
        people,
        (1..=4).map(|id| people_rows(id..=id)).collect(),
    )
    .await;
    let writer = writer_table(&g).await;
    let tags = writer.tag_manager();
    for (tag, id) in [("A", 1), ("B", 3)] {
        tags.create(
            tag,
            &writer.snapshot_manager().get_snapshot(id).await.unwrap(),
        )
        .await
        .unwrap();
    }
    let table = g.table.copy_with_options(HashMap::from([
        ("incremental-between".into(), "A,B".into()),
        ("incremental-between-tag-to-snapshot".into(), "true".into()),
    ]));
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.snapshot_id(), Some(3));
    assert_restored_ids(&builder, &plan, &[2, 3]).await;
    let head = writer.snapshot_manager().get_snapshot(4).await.unwrap();
    let mut pinned_builder = table.new_read_builder();
    pinned_builder.with_snapshot(Some(&head));
    let pinned_plan = pinned_builder.new_scan().plan().await.unwrap();
    assert_eq!(pinned_plan.snapshot_id(), Some(3));
    assert_restored_ids(&pinned_builder, &pinned_plan, &[2, 3]).await;

    // A different batch below the same head must still fail authorization.
    let other = g.table.copy_with_options(HashMap::from([(
        "incremental-between".into(),
        "1,2".into(),
    )]));
    let other_plan = other.new_read_builder().new_scan().plan().await.unwrap();
    assert!(pinned_builder
        .new_read()
        .unwrap()
        .authorize_splits(&transport(&other_plan))
        .await
        .is_err());
}

#[tokio::test]
async fn transported_creation_filter_skips_unselected_buckets() {
    let g = written(
        "filtered_bucket",
        |opts| {
            let mut options = opts.to_vec();
            options.push(("bucket", "2"));
            options.push(("bucket-key", "id"));
            people(&options)
        },
        vec![],
    )
    .await;
    let writer = writer_table(&g).await;
    let w = writer.new_write_builder();
    let mut write = w.new_write().unwrap();
    write.write_arrow_batch(&people_rows(1..=10)).await.unwrap();
    let mut messages = write.prepare_commit().await.unwrap();
    assert_eq!(messages.len(), 2);
    for m in &mut messages {
        if m.bucket == 1 {
            m.new_files[0].creation_time = None;
        }
    }
    w.new_commit().commit(messages).await.unwrap();
    let table = g.table.copy_with_options(HashMap::from([(
        "scan.file-creation-time-millis".into(),
        "1".into(),
    )]));
    let builder = table.new_read_builder();
    let plan = builder
        .new_scan()
        .with_bucket(0)
        .unwrap()
        .plan()
        .await
        .unwrap();
    let reader = builder.new_read().unwrap();
    let direct = ids(&reader
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap());
    assert_eq!(direct, [1, 2, 4, 5, 6, 8, 10]);
    assert_restored_ids(&builder, &plan, &direct).await;
}

#[tokio::test]
async fn transported_first_row_events_allow_file_shards() {
    let g = written(
        "first_row_shard",
        |opts| {
            let mut options = opts.to_vec();
            options.push(("merge-engine", "first-row"));
            pk_people(&options)
        },
        vec![people_rows(1..=2), people_rows(1..=2)],
    )
    .await;
    let table = g.table.copy_with_options(HashMap::from([(
        "incremental-between".into(),
        "0,2".into(),
    )]));
    let builder = table.new_read_builder();
    let full = builder.new_scan().plan().await.unwrap();
    let mut files: Vec<_> = full
        .splits()
        .iter()
        .flat_map(DataSplit::data_files)
        .collect();
    files.sort_by_key(|f| f.min_sequence_number);
    assert_eq!(files.len(), 2);
    let hash = |name: &str| {
        name.encode_utf16()
            .fold(0i32, |h, u| h.wrapping_mul(31).wrapping_add(i32::from(u)))
            .unsigned_abs() as usize
    };
    let a = hash(&files[0].file_name);
    let b = hash(&files[1].file_name);
    let count = (2..100).find(|n| a % n != b % n).unwrap();
    let plan = builder
        .new_scan()
        .with_shard(a % count, count)
        .unwrap()
        .plan()
        .await
        .unwrap();
    assert_eq!(plan.splits()[0].data_files(), &[files[0].clone()]);
    assert_restored_ids(&builder, &plan, &[1, 2]).await;
}

#[tokio::test]
async fn transported_pk_events_resolve_numeric_tags_before_snapshot_ids() {
    let g = written(
        "numeric_pk",
        pk_people,
        (1..=4).map(|_| people_rows(1..=1)).collect(),
    )
    .await;
    let writer = writer_table(&g).await;
    let tags = writer.tag_manager();
    for (name, id) in [("1", 2), ("4", 4)] {
        tags.create(
            name,
            &writer.snapshot_manager().get_snapshot(id).await.unwrap(),
        )
        .await
        .unwrap();
    }
    let table = g.table.copy_with_options(HashMap::from([
        ("incremental-between".into(), "1,4".into()),
        ("incremental-between-tag-to-snapshot".into(), "true".into()),
    ]));
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.splits()[0].data_files().len(), 2);
    assert_restored_ids(&builder, &plan, &[1, 1]).await;
}

#[tokio::test]
async fn transported_numeric_bounds_use_tags_only_for_a_pair() {
    let g = written(
        "numeric_tag",
        people,
        (1..=3).map(|i| people_rows(i..=i)).collect(),
    )
    .await;
    let writer = writer_table(&g).await;
    let tags = writer.tag_manager();
    for (name, id) in [("20261201", 1), ("20261202", 3)] {
        tags.create(
            name,
            &writer.snapshot_manager().get_snapshot(id).await.unwrap(),
        )
        .await
        .unwrap();
    }
    let table = g.table.copy_with_options(HashMap::from([
        ("incremental-between".into(), "20261201,20261202".into()),
        ("incremental-between-tag-to-snapshot".into(), "true".into()),
    ]));
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    assert_restored_ids(&builder, &plan, &[2, 3]).await;

    // Only one numeric tag exists. Java treats both bounds as IDs and
    // does not consult the tag-to-snapshot boolean in that case.
    tags.create(
        "3",
        &writer.snapshot_manager().get_snapshot(2).await.unwrap(),
    )
    .await
    .unwrap();
    for flag in ["true", "invalid"] {
        let literal = g.table.copy_with_options(HashMap::from([
            ("incremental-between".into(), "0,3".into()),
            ("incremental-between-tag-to-snapshot".into(), flag.into()),
        ]));
        let scan = literal.new_read_builder();
        let ids = scan.new_scan().plan().await.unwrap();
        assert_restored_ids(&scan, &ids, &[1, 2, 3]).await;
    }
}

#[tokio::test]
async fn transported_tied_start_survives_expiration_of_excluded_commits() {
    let g = written(
        "tied_expire",
        people,
        (1..=4).map(|i| people_rows(i..=i)).collect(),
    )
    .await;
    let writer = writer_table(&g).await;
    for (id, time) in (1..).zip([100, 100, 100, 200]) {
        set_snapshot_time(&writer, id, time).await;
    }
    let table = g.table.copy_with_options(HashMap::from([(
        "incremental-between-timestamp".into(),
        "100,200".into(),
    )]));
    let builder = table.new_read_builder();
    let head = writer.snapshot_manager().get_snapshot(4).await.unwrap();
    let mut pinned = builder.clone();
    pinned.with_snapshot(Some(&head));
    let pinned_plan = pinned.new_scan().plan().await.unwrap();
    let plan = builder.new_scan().plan().await.unwrap();
    assert_restored_ids(&builder, &plan, &[3, 4]).await;
    writer
        .snapshot_manager()
        .write_earliest_hint(3)
        .await
        .unwrap();
    writer.snapshot_manager().delete_snapshot(1).await.unwrap();
    writer.snapshot_manager().delete_snapshot(2).await.unwrap();
    let fresh = builder.new_scan().plan().await.unwrap();
    assert_restored_ids(&builder, &fresh, &[4]).await;
    assert_restored_ids(&builder, &plan, &[3, 4]).await;
    assert_restored_ids(&pinned, &pinned_plan, &[3, 4]).await;
}

#[tokio::test]
async fn transported_partial_update_singleton_matches_java_raw_flag() {
    let g = written(
        "partial_events",
        |opts| {
            let mut options = opts.to_vec();
            options.push(("merge-engine", "partial-update"));
            pk_people(&options)
        },
        vec![people_rows(1..=1), people_rows(2..=2)],
    )
    .await;
    let table = g.table.copy_with_options(HashMap::from([
        ("incremental-between".into(), "0,2".into()),
        ("source.split.target-size".into(), "1b".into()),
    ]));
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.splits().len(), 2);
    assert_restored_ids(&builder, &plan, &[1, 2]).await;
    let mut events = transport(&plan);
    events.sort_by_key(|s| s.data_files()[0].min_sequence_number);
    let first = &events[0];
    assert_eq!(first.data_files().len(), 1);
    assert_eq!(
        first.data_files()[0].delete_row_count.unwrap_or_default(),
        0
    );
    // Java MergeTreeSplitGenerator marks this singleton as raw even for
    // partial-update. Also verify it can be restored independently.
    assert!(first.raw_convertible());
    let read = builder.new_read().unwrap();
    let restored = read
        .authorize_splits(std::slice::from_ref(first))
        .await
        .unwrap();
    let batches = read
        .to_arrow(&restored)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(ids(&batches), [1]);
}

#[tokio::test]
async fn transported_events_survive_expiration_of_pruned_snapshot_prefix() {
    let g = written(
        "static_pruned",
        people,
        (1..=3).map(|i| people_rows(i..=i)).collect(),
    )
    .await;
    let writer = writer_table(&g).await;
    let table = g
        .table
        .copy_with_options([("incremental-between".into(), "0,3".into())].into());
    let mut builder = table.new_read_builder();
    builder.with_filter(
        PredicateBuilder::new(table.schema().fields())
            .greater_or_equal("id", Datum::Int(2))
            .unwrap(),
    );
    let head = writer.snapshot_manager().get_snapshot(3).await.unwrap();
    let mut pinned = builder.clone();
    pinned.with_snapshot(Some(&head));
    let pinned_plan = pinned.new_scan().plan().await.unwrap();
    let plan = builder.new_scan().plan().await.unwrap();
    let files = plan
        .splits()
        .iter()
        .map(|s| s.data_files().len())
        .sum::<usize>();
    assert_eq!(files, 2);
    assert_restored_ids(&builder, &plan, &[2, 3]).await;
    writer
        .snapshot_manager()
        .write_earliest_hint(2)
        .await
        .unwrap();
    writer.snapshot_manager().delete_snapshot(1).await.unwrap();
    assert!(builder.new_scan().plan().await.is_err());
    assert_restored_ids(&builder, &plan, &[2, 3]).await;
    assert_restored_ids(&pinned, &pinned_plan, &[2, 3]).await;
}
