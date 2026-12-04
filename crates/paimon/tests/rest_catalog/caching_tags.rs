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
use paimon::catalog::CachingCatalog;

fn cache_options() -> Options {
    Options::from_map(HashMap::from([
        ("cache-enabled".into(), "true".into()),
        ("cache.expire-after-write".into(), "30 min".into()),
    ]))
}

fn register_tag_table(ctx: &TestContext, table: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    ctx.server.add_table_with_schema(
        "default",
        table,
        test_schema(),
        dir.path().to_str().unwrap(),
    );
    dir
}

#[tokio::test]
async fn native_tables_share_catalog_cache_and_invalidation() {
    let ctx = setup_catalog(vec!["default"]).await;
    let _dir = register_tag_table(&ctx, "managed_table");
    ctx.server.add_tag("default", "managed_table", "frozen");
    let id = Identifier::new("default", "managed_table");
    let mut options = ctx.catalog.options().clone();
    options.set("metastore", "rest");
    let catalog = paimon::catalog::CatalogFactory::create(options)
        .await
        .unwrap();
    let table = catalog.get_table(&id).await.unwrap();
    let other = catalog.get_table(&id).await.unwrap();
    let tags = table.tag_manager();
    let other_tags = other.tag_manager();
    let table_calls = || ctx.server.table_get_call_count("default", "managed_table");
    let before = table_calls();
    let (a, b) = tokio::join!(other_tags.get("frozen"), tags.get("frozen"));
    assert_eq!(a.unwrap().unwrap().id(), 1);
    assert_eq!(b.unwrap().unwrap().id(), 1);
    for _ in 0..4 {
        table.tag_manager().get("frozen").await.unwrap();
        other_tags.get("frozen").await.unwrap();
    }
    assert_eq!(table_calls(), before + 2);
    catalog.delete_tag(&id, "frozen", false).await.unwrap();
    assert!(table.tag_manager().get("frozen").await.unwrap().is_none());
    catalog
        .create_tag(&id, "frozen", Some(1), false)
        .await
        .unwrap();
    assert!(table.tag_manager().get("frozen").await.unwrap().is_some());
    assert_eq!(table_calls(), before + 5);
    catalog.invalidate_table(&id);
    tags.get("frozen").await.unwrap();
    assert_eq!(table_calls(), before + 7);
    assert!(ctx.server.get_tag_calls().is_empty());

    let original = other_tags.get("frozen").await.unwrap().unwrap();
    let mut replacement = serde_json::to_value(original).unwrap();
    replacement["id"] = serde_json::json!(2);
    tags.replace(
        "frozen",
        &serde_json::from_value(replacement).unwrap(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(other_tags.get("frozen").await.unwrap().unwrap().id(), 2);
    other_tags.rename("frozen", "renamed").await.unwrap();
    assert!(tags.get("frozen").await.unwrap().is_none());
    assert_eq!(tags.get("renamed").await.unwrap().unwrap().id(), 2);
    other_tags.delete("renamed").await.unwrap();
    assert!(tags.get("renamed").await.unwrap().is_none());

    // Table-level mutations use files even on a REST-backed table.
    assert_eq!(ctx.server.create_tag_calls().len(), 1);
    assert_eq!(ctx.server.delete_tag_calls().len(), 1);
}

#[tokio::test]
async fn cached_tag_errors_are_retryable_and_expire_without_sliding() {
    let ctx = setup_catalog(vec!["default"]).await;
    let _dir = register_tag_table(&ctx, "managed_table");
    let id = Identifier::new("default", "managed_table");
    let mut options = cache_options();
    options.set("cache.expire-after-write", "20 ms");
    let catalog = CachingCatalog::wrap(Arc::new(ctx.catalog), &options).unwrap();
    let table = catalog.get_table(&id).await.unwrap();
    let tags = table.tag_manager();
    let table_calls = || ctx.server.table_get_call_count("default", "managed_table");
    let before = table_calls();
    assert!(tags.get("frozen").await.unwrap().is_none());
    ctx.server.add_tag("default", "managed_table", "frozen");
    assert!(tags.get("frozen").await.unwrap().is_some());
    assert_eq!(table_calls(), before + 3);
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    tags.get("frozen").await.unwrap();
    assert_eq!(table_calls(), before + 5);
}

#[tokio::test]
async fn cached_tag_capacity_and_catalog_isolation() {
    let ctx = setup_catalog(vec!["default"]).await;
    let _dir = register_tag_table(&ctx, "managed_table");
    for name in ["a", "b"] {
        ctx.server.add_tag("default", "managed_table", name);
    }
    let id = Identifier::new("default", "managed_table");
    let mut options = cache_options();
    options.set("cache.tag.max-num", "1");
    let raw = Arc::new(ctx.catalog);
    let first = CachingCatalog::wrap(raw.clone(), &options).unwrap();
    let second = CachingCatalog::wrap(raw, &options).unwrap();
    let first_table = first.get_table(&id).await.unwrap();
    let second_table = second.get_table(&id).await.unwrap();
    let before = ctx.server.table_get_call_count("default", "managed_table");
    for name in ["a", "b", "a"] {
        first_table.tag_manager().get(name).await.unwrap();
    }
    second_table.tag_manager().get("a").await.unwrap();
    assert_eq!(
        ctx.server.table_get_call_count("default", "managed_table"),
        before + 8
    );
}

#[tokio::test]
async fn from_rest_response_repeated_scans_share_tag_cache() {
    let g = written("cached_plan", people, vec![people_rows(1..=2)]).await;
    g.ctx
        .catalog
        .create_tag(&g.identifier, "frozen", Some(1), false)
        .await
        .unwrap();
    let options = g.ctx.catalog.options().clone();
    let response = g
        .table
        .rest_env()
        .unwrap()
        .api()
        .get_table(&g.identifier)
        .await
        .unwrap();
    let table = Table::from_rest_response(g.identifier.clone(), response, options)
        .await
        .unwrap();
    // The Python bridge supplies the resolved schema/options, without a pinned snapshot.
    let schema = table
        .schema()
        .copy_with_options(HashMap::from([("scan.tag-name".into(), "frozen".into())]));
    for attempt in 0..3 {
        let view = table
            .copy_with_resolved_schema(schema.clone(), "main")
            .unwrap();
        let rows = read_all(&view.new_read_builder()).await.unwrap();
        assert_eq!(id_names(&rows).len(), 2);
        if attempt == 0 {
            g.ctx
                .catalog
                .delete_tag(&g.identifier, "frozen", false)
                .await
                .unwrap();
        }
    }
    assert!(g.ctx.server.get_tag_calls().is_empty());
}

#[tokio::test]
async fn referenced_files_use_fresh_tags_after_external_retagging() {
    use paimon::table::referenced_files::collect_table_referenced_files_summary;

    let g = written(
        "retagged_references",
        people,
        vec![people_rows(1..=1), people_rows(2..=2)],
    )
    .await;
    let raw = Arc::new(g.ctx.catalog);
    raw.create_tag(&g.identifier, "release", Some(2), false)
        .await
        .unwrap();
    let cached = CachingCatalog::wrap(raw.clone(), &cache_options()).unwrap();
    let table = cached.get_table(&g.identifier).await.unwrap();
    assert_eq!(
        table
            .tag_manager()
            .get("release")
            .await
            .unwrap()
            .unwrap()
            .id(),
        2
    );

    // A different client retags after rollback and retirement of snapshot 2.
    // The cache is still warm, while only snapshot 1 remains referenced.
    raw.delete_tag(&g.identifier, "release", false)
        .await
        .unwrap();
    let first = table.snapshot_manager().get_snapshot(1).await.unwrap();
    g.ctx
        .server
        .set_catalog_snapshot("default", "retagged_references", first);
    table
        .file_io()
        .delete_file(&table.snapshot_manager().snapshot_path(2))
        .await
        .unwrap();
    raw.create_tag(&g.identifier, "release", Some(1), false)
        .await
        .unwrap();

    let fresh = raw.get_table(&g.identifier).await.unwrap();
    let expected = collect_table_referenced_files_summary(&fresh)
        .await
        .unwrap();
    let actual = collect_table_referenced_files_summary(&table)
        .await
        .unwrap();
    assert_eq!(expected[0].data_file_count, 1);
    assert_eq!(actual[0].data_file_count, expected[0].data_file_count);
    assert_eq!(actual[0].data_file_size, expected[0].data_file_size);
    assert_eq!(
        actual[0].manifest_file_count,
        expected[0].manifest_file_count
    );
    // Reference collection bypasses, rather than discards, the scan cache.
    assert_eq!(
        table
            .tag_manager()
            .get("release")
            .await
            .unwrap()
            .unwrap()
            .id(),
        2
    );
}

#[tokio::test]
async fn recreated_table_does_not_share_tags_with_old_handle() {
    let g = written(
        "recreated_tags",
        people,
        vec![people_rows(1..=1), people_rows(2..=2)],
    )
    .await;
    let raw = Arc::new(g.ctx.catalog);
    raw.create_tag(&g.identifier, "release", Some(2), false)
        .await
        .unwrap();
    let catalog = CachingCatalog::wrap(raw.clone(), &cache_options()).unwrap();
    let old = catalog.get_table(&g.identifier).await.unwrap();
    assert_eq!(
        old.tag_manager()
            .get("release")
            .await
            .unwrap()
            .unwrap()
            .id(),
        2
    );
    // Simulate the external replacement's new entity identity and tag contents.
    raw.delete_tag(&g.identifier, "release", false)
        .await
        .unwrap();
    g.ctx
        .server
        .set_table_uuid("default", "recreated_tags", "replacement-uuid");
    raw.create_tag(&g.identifier, "release", Some(1), false)
        .await
        .unwrap();
    let new = catalog.get_table(&g.identifier).await.unwrap();
    assert_ne!(old.rest_table_uuid(), new.rest_table_uuid());
    assert_eq!(
        new.tag_manager()
            .get("release")
            .await
            .unwrap()
            .unwrap()
            .id(),
        1
    );
    assert_eq!(
        old.tag_manager()
            .get("release")
            .await
            .unwrap()
            .unwrap()
            .id(),
        2
    );
    assert_eq!(
        catalog
            .get_tag(&g.identifier, "release")
            .await
            .unwrap()
            .snapshot
            .id(),
        1
    );
    let paimon::catalog::LoadedTable::Paimon(loaded) =
        catalog.load_table(&g.identifier).await.unwrap()
    else {
        panic!("paimon table expected")
    };
    assert_eq!(
        loaded
            .tag_manager()
            .get("release")
            .await
            .unwrap()
            .unwrap()
            .id(),
        1
    );
    // A stale handle must not refill its old UUID entry from the replacement.
    catalog.invalidate_table(&g.identifier);
    assert!(old.tag_manager().get("release").await.is_err());
    assert_eq!(
        new.tag_manager()
            .get("release")
            .await
            .unwrap()
            .unwrap()
            .id(),
        1
    );
}

#[tokio::test]
async fn copied_branches_share_tag_cache() {
    let ctx = setup_catalog(vec!["default"]).await;
    let dir = tempfile::tempdir().unwrap();
    for name in ["branch_cache", "branch_cache$branch_dev"] {
        ctx.server.add_table_with_schema(
            "default",
            name,
            test_schema(),
            dir.path().to_str().unwrap(),
        );
        ctx.server.add_tag("default", name, "release");
    }
    let catalog = CachingCatalog::wrap(Arc::new(ctx.catalog), &cache_options()).unwrap();
    let table = catalog
        .get_table(&Identifier::new("default", "branch_cache"))
        .await
        .unwrap();
    table.tag_manager().get("release").await.unwrap();
    for attempt in 0..3 {
        let branch = table.copy_with_branch("dev").await.unwrap();
        for _ in 0..3 {
            assert_eq!(
                branch
                    .tag_manager()
                    .get("release")
                    .await
                    .unwrap()
                    .unwrap()
                    .id(),
                1
            );
        }
        if attempt == 0 {
            std::fs::remove_file(dir.path().join("branch/branch-dev/tag/tag-release")).unwrap();
        }
    }
    assert!(ctx.server.get_tag_calls().is_empty());
}

#[tokio::test]
async fn replacement_during_tag_load_is_not_cached() {
    let ctx = setup_catalog(vec!["default"]).await;
    let _dir = register_tag_table(&ctx, "tag_race");
    ctx.server.add_tag("default", "tag_race", "release");
    let catalog = CachingCatalog::wrap(Arc::new(ctx.catalog), &cache_options()).unwrap();
    let id = Identifier::new("default", "tag_race");
    let old = catalog.get_table(&id).await.unwrap();
    ctx.server
        .set_table_uuid_after_calls("default", "tag_race", "new-uuid", 1);
    assert!(old.tag_manager().get("release").await.is_err());
    assert!(old.tag_manager().get("release").await.is_err());
    let new = catalog.get_table(&id).await.unwrap();
    for _ in 0..3 {
        new.tag_manager().get("release").await.unwrap();
    }
    assert!(ctx.server.get_tag_calls().is_empty());
}

#[tokio::test]
async fn direct_catalog_get_tag_preserves_not_found_type() {
    let ctx = setup_catalog(vec!["default"]).await;
    let _dir = register_tag_table(&ctx, "direct_tags");
    let catalog = CachingCatalog::wrap(Arc::new(ctx.catalog), &cache_options()).unwrap();
    let error = catalog
        .get_tag(&Identifier::new("default", "direct_tags"), "missing")
        .await
        .unwrap_err();
    assert!(
        matches!(error, paimon::Error::TagNotExist { ref tag_name } if tag_name == "missing"),
        "{error:?}"
    );
    assert_eq!(ctx.server.table_get_call_count("default", "direct_tags"), 0);
    assert_eq!(ctx.server.get_tag_calls().len(), 1);
}

#[tokio::test]
async fn direct_catalog_get_tag_does_not_load_table_even_when_native_cache_is_warm() {
    let ctx = setup_catalog(vec!["default"]).await;
    let _dir = register_tag_table(&ctx, "direct_tags");
    ctx.server.add_tag("default", "direct_tags", "release");
    let id = Identifier::new("default", "direct_tags");
    let catalog = CachingCatalog::wrap(Arc::new(ctx.catalog), &cache_options()).unwrap();
    let table = catalog.get_table(&id).await.unwrap();
    let tags = table.tag_manager();
    assert!(ctx.server.get_tag_calls().is_empty());
    tags.get("release").await.unwrap();
    let table_calls = ctx.server.table_get_call_count("default", "direct_tags");
    for _ in 0..3 {
        assert_eq!(
            catalog.get_tag(&id, "release").await.unwrap().snapshot.id(),
            1
        );
        assert_eq!(tags.get("release").await.unwrap().unwrap().id(), 1);
    }
    assert_eq!(
        ctx.server.table_get_call_count("default", "direct_tags"),
        table_calls
    );
    assert_eq!(ctx.server.get_tag_calls().len(), 3);
}

#[tokio::test]
async fn tag_metadata_listing_bypasses_warm_scan_cache() {
    let g = written(
        "retagged_listing",
        people,
        vec![people_rows(1..=1), people_rows(2..=2)],
    )
    .await;
    g.ctx.server.add_table_with_schema(
        "default",
        "retagged_listing",
        people(&[]),
        g.table.location(),
    );
    let raw = Arc::new(g.ctx.catalog);
    raw.create_tag(&g.identifier, "release", Some(2), false)
        .await
        .unwrap();
    let catalog = CachingCatalog::wrap(raw.clone(), &cache_options()).unwrap();
    let table = catalog.get_table(&g.identifier).await.unwrap();
    assert_eq!(
        table
            .tag_manager()
            .get("release")
            .await
            .unwrap()
            .unwrap()
            .id(),
        2
    );
    raw.delete_tag(&g.identifier, "release", false)
        .await
        .unwrap();
    raw.create_tag(&g.identifier, "release", Some(1), false)
        .await
        .unwrap();
    let reloaded = catalog.get_table(&g.identifier).await.unwrap();
    let metadata = reloaded
        .tag_manager()
        .list_all_with_metadata()
        .await
        .unwrap();
    assert_eq!(metadata.len(), 1);
    assert_eq!(metadata[0].1.id(), 1);
    let batch = reloaded
        .new_system_read("tags")
        .unwrap()
        .read()
        .await
        .unwrap();
    assert_eq!(
        batch
            .column_by_name("snapshot_id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
    // Metadata reads must not evict the scan cache.
    let calls = g.ctx.server.get_tag_calls().len();
    assert_eq!(
        table
            .tag_manager()
            .get("release")
            .await
            .unwrap()
            .unwrap()
            .id(),
        2
    );
    assert_eq!(g.ctx.server.get_tag_calls().len(), calls);
}

#[tokio::test]
async fn concurrent_missing_tags_share_requests_but_do_not_negative_cache() {
    let ctx = setup_catalog(vec!["default"]).await;
    let _dir = register_tag_table(&ctx, "missing_tags");
    let catalog = CachingCatalog::wrap(Arc::new(ctx.catalog), &cache_options()).unwrap();
    let table = catalog
        .get_table(&Identifier::new("default", "missing_tags"))
        .await
        .unwrap();
    let tags = table.tag_manager();
    let before = ctx.server.table_get_call_count("default", "missing_tags");
    let results = futures::future::try_join_all((0..8).map(|_| tags.get("release")))
        .await
        .unwrap();
    assert!(results.iter().all(Option::is_none));
    assert!(ctx.server.get_tag_calls().is_empty());
    assert_eq!(
        ctx.server.table_get_call_count("default", "missing_tags"),
        before + 1
    );
    ctx.server.add_tag("default", "missing_tags", "release");
    assert!(tags.get("release").await.unwrap().is_some());
    assert!(ctx.server.get_tag_calls().is_empty());
}

#[tokio::test]
async fn pinned_snapshot_authorization_rejects_stale_cached_tag() {
    let g = written(
        "retagged_auth",
        people,
        vec![people_rows(1..=1), people_rows(2..=2)],
    )
    .await;
    let raw = Arc::new(g.ctx.catalog);
    raw.create_tag(&g.identifier, "release", Some(2), false)
        .await
        .unwrap();
    let cached = CachingCatalog::wrap(raw.clone(), &cache_options()).unwrap();
    let table = cached.get_table(&g.identifier).await.unwrap();
    let snapshot = table.tag_manager().get("release").await.unwrap().unwrap();
    assert_eq!(snapshot.id(), 2);

    raw.delete_tag(&g.identifier, "release", false)
        .await
        .unwrap();
    raw.create_tag(&g.identifier, "release", Some(1), false)
        .await
        .unwrap();
    let first = table.snapshot_manager().get_snapshot(1).await.unwrap();
    g.ctx
        .server
        .set_catalog_snapshot("default", "retagged_auth", first);
    table
        .file_io()
        .delete_file(&table.snapshot_manager().snapshot_path(2))
        .await
        .unwrap();

    // The supplied snapshot has never passed authorization on this handle.
    let view = table.copy_with_pinned_snapshot(Some(&snapshot));
    let error = view.new_read_builder().new_scan().plan().await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("cannot verify the pinned snapshot"),
        "{error}"
    );
    // Validation must not evict the independently retained scan cache.
    let calls = g.ctx.server.get_tag_calls().len();
    assert_eq!(
        table
            .tag_manager()
            .get("release")
            .await
            .unwrap()
            .unwrap()
            .id(),
        2
    );
    assert_eq!(g.ctx.server.get_tag_calls().len(), calls);
}
