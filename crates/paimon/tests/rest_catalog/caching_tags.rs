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
        ("cache.enabled".into(), "true".into()),
        ("cache.expire-after-write".into(), "1 min".into()),
    ]))
}

#[tokio::test]
async fn catalog_and_native_tag_readers_share_cache_and_invalidation() {
    let ctx = setup_catalog(vec!["default"]).await;
    ctx.server.add_table_with_schema(
        "default",
        "managed_table",
        test_schema(),
        "file:///tmp/tag-cache-table",
    );
    ctx.server.add_tag("default", "managed_table", "frozen");
    let id = Identifier::new("default", "managed_table");
    let mut options = ctx.catalog.options().clone();
    options.set("metastore", "rest");
    options.set("cache.enabled", "true");
    let catalog = paimon::catalog::CatalogFactory::create(options)
        .await
        .unwrap();
    let table = catalog.get_table(&id).await.unwrap();
    let tags = table.tag_manager();
    let (a, b) = tokio::join!(catalog.get_tag(&id, "frozen"), tags.get("frozen"));
    assert_eq!(a.unwrap().snapshot.id(), 1);
    assert_eq!(b.unwrap().unwrap().id(), 1);
    for _ in 0..4 {
        table.tag_manager().get("frozen").await.unwrap();
        catalog.get_tag(&id, "frozen").await.unwrap();
    }
    assert_eq!(ctx.server.get_tag_calls().len(), 1);
    catalog.delete_tag(&id, "frozen", false).await.unwrap();
    assert!(table.tag_manager().get("frozen").await.unwrap().is_none());
    catalog
        .create_tag(&id, "frozen", Some(1), false)
        .await
        .unwrap();
    assert!(table.tag_manager().get("frozen").await.unwrap().is_some());
    assert_eq!(ctx.server.get_tag_calls().len(), 3);
    catalog.invalidate_table(&id);
    catalog.get_tag(&id, "frozen").await.unwrap();
    assert_eq!(ctx.server.get_tag_calls().len(), 4);
}

#[tokio::test]
async fn cached_tag_errors_are_retryable_and_expire_without_sliding() {
    let ctx = setup_catalog(vec!["default"]).await;
    ctx.server.add_table("default", "managed_table");
    let id = Identifier::new("default", "managed_table");
    let mut options = cache_options();
    options.set("cache.expire-after-write", "20 ms");
    let catalog = CachingCatalog::wrap(Arc::new(ctx.catalog), &options).unwrap();
    assert!(catalog.get_tag(&id, "frozen").await.is_err());
    ctx.server.add_tag("default", "managed_table", "frozen");
    assert!(catalog.get_tag(&id, "frozen").await.is_ok());
    assert_eq!(ctx.server.get_tag_calls().len(), 2);
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    catalog.get_tag(&id, "frozen").await.unwrap();
    assert_eq!(ctx.server.get_tag_calls().len(), 3);
}

#[tokio::test]
async fn cached_tag_capacity_and_catalog_isolation() {
    let ctx = setup_catalog(vec!["default"]).await;
    ctx.server.add_table("default", "managed_table");
    for name in ["a", "b"] {
        ctx.server.add_tag("default", "managed_table", name);
    }
    let id = Identifier::new("default", "managed_table");
    let mut options = cache_options();
    options.set("cache.tag.max-num", "1");
    let raw = Arc::new(ctx.catalog);
    let first = CachingCatalog::wrap(raw.clone(), &options).unwrap();
    let second = CachingCatalog::wrap(raw, &options).unwrap();
    for name in ["a", "b", "a"] {
        first.get_tag(&id, name).await.unwrap();
    }
    second.get_tag(&id, "a").await.unwrap();
    assert_eq!(ctx.server.get_tag_calls().len(), 4);
}

#[tokio::test]
async fn from_rest_response_repeated_scans_share_tag_cache() {
    let g = written("cached_plan", people, vec![people_rows(1..=2)]).await;
    g.ctx
        .catalog
        .create_tag(&g.identifier, "frozen", Some(1), false)
        .await
        .unwrap();
    let mut options = g.ctx.catalog.options().clone();
    options.set("cache.enabled", "true");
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
    for _ in 0..3 {
        let view = table
            .copy_with_resolved_schema(schema.clone(), "main")
            .unwrap();
        let rows = read_all(&view.new_read_builder()).await.unwrap();
        assert_eq!(id_names(&rows).len(), 2);
    }
    assert_eq!(g.ctx.server.get_tag_calls().len(), 1);
}
