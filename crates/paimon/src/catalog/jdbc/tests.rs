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
use crate::spec::{CommitKind, DataType, IntType, Snapshot};
use crate::CatalogFactory;

fn options(dir: &tempfile::TempDir) -> Options {
    let mut opts = Options::new();
    opts.set("warehouse", dir.path().join("warehouse").to_str().unwrap());
    opts.set("metastore", "jdbc");
    opts.set(
        "uri",
        format!("jdbc:sqlite:{}/catalog.db", dir.path().display()),
    );
    opts
}

fn schema() -> Schema {
    Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("p", DataType::Int(IntType::new()))
        .primary_key(["id", "p"])
        .partition_keys(["p"])
        .option("bucket", "4")
        .build()
        .unwrap()
}

fn view() -> ViewSchema {
    ViewSchema::new(
        vec![],
        "SELECT '?' FROM other.t".into(),
        HashMap::from([("spark".into(), "SELECT 1".into())]),
        None,
        HashMap::new(),
    )
}

async fn properties(catalog: &JdbcCatalog, id: &Identifier) -> HashMap<String, String> {
    sqlx::query_as::<_, (String, String)>(
        "SELECT property_key, property_value FROM paimon_table_properties
        WHERE catalog_key=? AND database_name=? AND table_name=?",
    )
    .bind(catalog.catalog_key())
    .bind(id.database())
    .bind(id.object())
    .fetch_all(&catalog.pool)
    .await
    .unwrap()
    .into_iter()
    .collect()
}

#[tokio::test]
async fn database_properties_reload_and_catalog_key_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    let catalog = JdbcCatalog::new(opts.clone()).await.unwrap();
    assert_eq!(catalog.catalog_key(), "jdbc");
    let name = "db'1";
    catalog
        .create_database(name, false, HashMap::from([("owner".into(), "a'b".into())]))
        .await
        .unwrap();
    catalog
        .create_database(name, true, HashMap::new())
        .await
        .unwrap();
    assert!(matches!(
        catalog.create_database(name, false, HashMap::new()).await,
        Err(Error::DatabaseAlreadyExist { .. })
    ));
    let db = catalog.get_database(name).await.unwrap();
    assert_eq!(db.options["owner"], "a'b");
    assert_eq!(
        db.options["location"],
        dir.path().join("warehouse/db'1.db").to_str().unwrap()
    );
    assert!(!db.options.contains_key("exists"));
    catalog
        .alter_database(
            name,
            vec!["owner".into()],
            HashMap::from([("comment".into(), "new".into())]),
        )
        .await
        .unwrap();
    let reloaded = CatalogFactory::create(opts.clone()).await.unwrap();
    let db = reloaded.get_database(name).await.unwrap();
    assert_eq!(db.options["comment"], "new");
    assert!(!db.options.contains_key("owner"));
    opts.set("catalog-key", "other");
    let other = CatalogFactory::create(opts).await.unwrap();
    assert!(other.list_databases().await.unwrap().is_empty());
    assert!(matches!(
        other.list_tables(name).await,
        Err(Error::DatabaseNotExist { .. })
    ));
    other
        .create_database(name, false, HashMap::new())
        .await
        .unwrap();
    other.drop_database(name, false, true).await.unwrap();
    assert_eq!(reloaded.list_databases().await.unwrap(), [name]);
    assert!(catalog
        .create_database("sys", false, HashMap::new())
        .await
        .is_err());
}

#[tokio::test]
async fn table_lifecycle_sync_and_repair() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    opts.set("table-default.bucket", "8");
    opts.set("table-default.file.format", "parquet");
    opts.set("lock.enabled", "true");
    opts.set("client-pool-size", "1");
    let catalog = JdbcCatalog::new(opts.clone()).await.unwrap();
    let from = Identifier::new("d", "t");
    let to = Identifier::new("other", "new");
    assert!(matches!(
        catalog.create_table(&from, schema(), false).await,
        Err(Error::DatabaseNotExist { .. })
    ));
    catalog
        .create_database("d", false, HashMap::new())
        .await
        .unwrap();
    catalog.create_table(&from, schema(), false).await.unwrap();
    let props = properties(&catalog, &from).await;
    assert_eq!(props["primary-key"], "id,p");
    assert_eq!(props["partition"], "p");
    assert_eq!(props["bucket-key"], "id");
    assert_eq!(props["bucket"], "4");
    assert_eq!(props["file.format"], "parquet");
    assert!(matches!(
        catalog.rename_table(&from, &to, false).await,
        Err(Error::DatabaseNotExist { .. })
    ));
    catalog
        .create_database("other", false, HashMap::new())
        .await
        .unwrap();
    catalog
        .alter_table(
            &from,
            vec![SchemaChange::set_option("file.format".into(), "orc".into())],
            false,
        )
        .await
        .unwrap();
    catalog.rename_table(&from, &to, false).await.unwrap();
    assert_eq!(properties(&catalog, &to).await["file.format"], "orc");
    assert!(properties(&catalog, &from).await.is_empty());
    let reload = CatalogFactory::create(opts).await.unwrap();
    assert_eq!(reload.list_tables("other").await.unwrap(), ["new"]);
    let table = reload.get_table(&to).await.unwrap();
    assert_eq!(table.schema().id(), 1);
    assert_eq!(table.schema().options()["file.format"], "orc");
    assert!(matches!(
        reload.drop_database("other", false, false).await,
        Err(Error::DatabaseNotEmpty { .. })
    ));
    reload.drop_database("other", false, true).await.unwrap();
    assert!(properties(&catalog, &to).await.is_empty());
    assert!(matches!(
        reload.get_table(&to).await,
        Err(Error::TableNotExist { .. })
    ));
    reload.drop_table(&to, true).await.unwrap();
    assert!(catalog.fs.table_exists(&to).await.unwrap());
    catalog.repair_catalog().await.unwrap();
    assert_eq!(properties(&catalog, &to).await["file.format"], "orc");
    reload.drop_table(&to, false).await.unwrap();
    assert!(properties(&catalog, &to).await.is_empty());
    assert!(!catalog.fs.table_exists(&to).await.unwrap());
}

#[tokio::test]
async fn repair_rechecks_files_after_waiting_for_a_writer() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    opts.set("client-pool-size", "1");
    let catalog = JdbcCatalog::new(opts).await.unwrap();
    let id = Identifier::new("d", "t");
    catalog
        .fs
        .create_database("d", false, HashMap::new())
        .await
        .unwrap();
    catalog.fs.create_table(&id, schema(), false).await.unwrap();

    // Occupy the only connection while a concurrent writer removes the table.
    let writer = catalog.begin().await.unwrap();
    let (result, _) = tokio::join!(catalog.repair_table(&id), async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        catalog.fs.drop_table(&id, false).await.unwrap();
        writer.commit().await.unwrap();
    });
    assert!(matches!(result, Err(Error::TableNotExist { .. })));
    assert!(catalog.list_databases().await.unwrap().is_empty());
    catalog.fs.create_table(&id, schema(), false).await.unwrap();
    catalog.repair_table(&id).await.unwrap();
    assert_eq!(catalog.list_tables("d").await.unwrap(), ["t"]);
}

#[tokio::test]
async fn sqlite_memory_uri_keeps_one_connection() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    opts.set("uri", "jdbc:sqlite:file::memory:?cache=private");
    let catalog = JdbcCatalog::new(opts).await.unwrap();
    assert_eq!(catalog.pool.options().get_max_connections(), 1);
    catalog
        .create_database("db", false, HashMap::new())
        .await
        .unwrap();
    assert_eq!(catalog.list_databases().await.unwrap(), ["db"]);
}

#[tokio::test]
async fn disabled_property_sync_and_main_branch_only() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    opts.set("uri", "jdbc:sqlite::memory:");
    opts.set("sync-all-properties", "false");
    let catalog = JdbcCatalog::new(opts).await.unwrap();
    assert!(sqlx::query(
        "SELECT name FROM sqlite_master WHERE name IN
        ('paimon_table_properties','paimon_distributed_locks')"
    )
    .fetch_all(&catalog.pool)
    .await
    .unwrap()
    .is_empty());
    let id = Identifier::new("d", "t");
    catalog
        .create_database("d", false, HashMap::new())
        .await
        .unwrap();
    catalog.create_table(&id, schema(), false).await.unwrap();
    let main = Identifier::new("d", "t$branch_main");
    assert_eq!(catalog.get_table(&main).await.unwrap().identifier(), &id);
    assert!(matches!(
        catalog.get_table(&id.with_branch("dev").unwrap()).await,
        Err(Error::Unsupported { .. })
    ));
    assert!(catalog.drop_table(&main, false).await.is_err());
    assert!(catalog
        .create_table(&Identifier::new("d", "../bad"), schema(), false)
        .await
        .is_err());
    assert!(catalog
        .alter_table(
            &id,
            vec![SchemaChange::set_option(
                "scan.tag-name".into(),
                "v1".into()
            )],
            false
        )
        .await
        .is_err());
    assert_eq!(catalog.get_table(&id).await.unwrap().schema().id(), 0);
    catalog.fs.drop_table(&id, false).await.unwrap();
    catalog.drop_table(&id, false).await.unwrap();
    catalog.drop_database("d", false, false).await.unwrap();
}

#[tokio::test]
async fn views_share_table_names_and_keep_java_json() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = JdbcCatalog::new(options(&dir)).await.unwrap();
    let id = Identifier::new("d", "v1");
    catalog
        .create_database("d", false, HashMap::new())
        .await
        .unwrap();
    catalog.create_view(&id, view(), false).await.unwrap();
    assert_eq!(catalog.get_view(&id).await.unwrap().schema(), &view());
    assert!(matches!(
        catalog.create_table(&id, schema(), false).await,
        Err(Error::TableAlreadyExist { .. })
    ));
    catalog.create_table(&id, schema(), true).await.unwrap();
    assert!(catalog.list_tables("d").await.unwrap().is_empty());
    sqlx::query("INSERT INTO paimon_views VALUES ('jdbc','legacy','v',?)")
        .bind(r#"{"fields":[],"query":"SELECT 1","dialects":{},"options":{}}"#)
        .execute(&catalog.pool)
        .await
        .unwrap();
    assert_eq!(catalog.list_databases().await.unwrap(), ["d", "legacy"]);
    assert_eq!(
        catalog.get_database("legacy").await.unwrap().options["location"],
        "legacy.db"
    );
    assert_eq!(
        catalog
            .get_view(&Identifier::new("legacy", "v"))
            .await
            .unwrap()
            .schema()
            .query(),
        "SELECT 1"
    );
    assert!(matches!(
        catalog.drop_database("legacy", false, false).await,
        Err(Error::DatabaseNotEmpty { .. })
    ));
    catalog.drop_database("legacy", false, true).await.unwrap();
    for name in ["v2", "x"] {
        catalog
            .create_view(&Identifier::new("d", name), view(), false)
            .await
            .unwrap();
    }
    let page = catalog
        .list_views_paged("d", Some(1), None, Some("v%"))
        .await
        .unwrap();
    assert_eq!(page.elements, ["v1"]);
    assert_eq!(page.next_page_token.as_deref(), Some("v1"));
    let next = catalog
        .list_views_paged("d", Some(1), page.next_page_token.as_deref(), Some("v%"))
        .await
        .unwrap();
    assert_eq!(next.elements, ["v2"]);
    assert_eq!(next.next_page_token, None);
    assert!(catalog.list_views("sys").await.unwrap().is_empty());
    let moved = Identifier::new("other", "v");
    assert!(matches!(
        catalog.rename_view(&id, &moved, false).await,
        Err(Error::DatabaseNotExist { .. })
    ));
    catalog
        .create_database("other", false, HashMap::new())
        .await
        .unwrap();
    catalog.rename_view(&id, &moved, false).await.unwrap();
    catalog
        .alter_view(
            &moved,
            vec![
                ViewChange::SetOption {
                    key: "owner".into(),
                    value: "a".into(),
                },
                ViewChange::UpdateDialect {
                    dialect: "spark".into(),
                    query: "SELECT 2".into(),
                },
            ],
            false,
        )
        .await
        .unwrap();
    let failed = catalog
        .alter_view(
            &moved,
            vec![
                ViewChange::RemoveOption {
                    key: "owner".into(),
                },
                ViewChange::DropDialect {
                    dialect: "missing".into(),
                },
            ],
            false,
        )
        .await;
    assert!(matches!(
        failed,
        Err(Error::DialectNotExist { full_name, dialect }) if full_name == "other.v" && dialect == "missing"
    ));
    let details = catalog
        .list_view_details_paged("other", None, None, None)
        .await
        .unwrap();
    assert_eq!(details.elements[0].query_for("spark"), "SELECT 2");
    assert_eq!(details.elements[0].schema().options()["owner"], "a");
    catalog.rename_view(&moved, &id, false).await.unwrap();
    catalog.drop_view(&id, false).await.unwrap();
    assert!(matches!(
        catalog.drop_view(&id, false).await,
        Err(Error::ViewNotExist { .. })
    ));
}

#[tokio::test]
async fn concurrent_table_and_view_creation_across_catalogs() {
    let dir = tempfile::tempdir().unwrap();
    let a = JdbcCatalog::new(options(&dir)).await.unwrap();
    let b = JdbcCatalog::new(options(&dir)).await.unwrap();
    a.create_database("d", false, HashMap::new()).await.unwrap();
    let id = Identifier::new("d", "t");
    let (table, view) = tokio::join!(
        a.create_table(&id, schema(), false),
        b.create_view(&id, view(), false)
    );
    assert!(
        matches!(
            (&table, &view),
            (Ok(()), Err(Error::ViewAlreadyExist { .. }))
                | (Err(Error::TableAlreadyExist { .. }), Ok(()))
        ),
        "{table:?}, {view:?}"
    );
}

#[tokio::test]
async fn failed_sql_and_rename_do_not_publish_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = JdbcCatalog::new(options(&dir)).await.unwrap();
    catalog
        .create_database("d", false, HashMap::new())
        .await
        .unwrap();
    let id = Identifier::new("d", "t");
    sqlx::query(
        "CREATE TRIGGER fail BEFORE INSERT ON paimon_table_properties
        BEGIN SELECT RAISE(ABORT,'property error'); END",
    )
    .execute(&catalog.pool)
    .await
    .unwrap();
    assert!(catalog.create_table(&id, schema(), false).await.is_err());
    assert!(catalog.list_tables("d").await.unwrap().is_empty());
    assert!(!catalog.fs.table_exists(&id).await.unwrap());
    sqlx::query("DROP TRIGGER fail")
        .execute(&catalog.pool)
        .await
        .unwrap();
    catalog.create_table(&id, schema(), false).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_alter BEFORE INSERT ON paimon_table_properties
        BEGIN SELECT RAISE(ABORT,'property error'); END",
    )
    .execute(&catalog.pool)
    .await
    .unwrap();
    let change = SchemaChange::set_option("owner".into(), "new".into());
    assert!(catalog.alter_table(&id, vec![change], false).await.is_err());
    assert_eq!(catalog.get_table(&id).await.unwrap().schema().id(), 0);
    assert_eq!(properties(&catalog, &id).await["bucket"], "4");
    let target = Identifier::new("d", "target");
    catalog
        .fs
        .create_table(&target, schema(), false)
        .await
        .unwrap();
    assert!(catalog.rename_table(&id, &target, false).await.is_err());
    assert_eq!(catalog.list_tables("d").await.unwrap(), ["t"]);
    assert_eq!(properties(&catalog, &id).await["bucket"], "4");
    assert!(properties(&catalog, &target).await.is_empty());
}

#[tokio::test]
async fn java_table_type_and_rename_guards() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = JdbcCatalog::new(options(&dir)).await.unwrap();
    catalog
        .create_database("d", false, HashMap::new())
        .await
        .unwrap();
    let id = Identifier::new("d", "t");
    let with_option = |k: &str, v: &str| {
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option(k, v)
            .build()
            .unwrap()
    };
    let format = with_option("type", "format-table");
    assert!(matches!(
        catalog.create_table(&id, format, false).await,
        Err(Error::Unsupported { .. })
    ));
    assert!(catalog.list_tables("d").await.unwrap().is_empty());
    assert!(!catalog.fs.table_exists(&id).await.unwrap());
    catalog
        .create_table(&id, with_option("lakestream.enabled", "true"), false)
        .await
        .unwrap();
    let to = Identifier::new("d", "renamed");
    assert!(catalog.rename_table(&id, &to, false).await.is_err());
    assert_eq!(catalog.list_tables("d").await.unwrap(), ["t"]);
    assert!(catalog.fs.table_exists(&id).await.unwrap());
}

#[tokio::test]
async fn rename_with_identical_java_lock_keys() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    opts.set("lock.enabled", "true");
    opts.set("lock-acquire-timeout", "2 s");
    let catalog = JdbcCatalog::new(opts).await.unwrap();
    for db in ["a", "a.b"] {
        catalog
            .create_database(db, false, HashMap::new())
            .await
            .unwrap();
    }
    let from = Identifier::new("a", "b.c");
    let to = Identifier::new("a.b", "c");
    catalog.create_view(&from, view(), false).await.unwrap();
    catalog.rename_view(&from, &to, false).await.unwrap();
    assert_eq!(catalog.get_view(&to).await.unwrap().schema(), &view());
}

#[tokio::test]
async fn reader_cannot_block_drop_after_files_are_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    opts.set("client-pool-size", "1");
    let catalog = JdbcCatalog::new(opts.clone()).await.unwrap();
    let reader = JdbcCatalog::new(opts).await.unwrap();
    catalog
        .create_database("d", false, HashMap::new())
        .await
        .unwrap();
    let id = Identifier::new("d", "t");
    catalog.create_table(&id, schema(), false).await.unwrap();
    sqlx::query("PRAGMA busy_timeout=1")
        .execute(&catalog.pool)
        .await
        .unwrap();
    let mut tx = reader.pool.begin().await.unwrap();
    sqlx::query("SELECT table_name FROM paimon_tables")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert!(catalog.drop_table(&id, false).await.is_err());
    tx.rollback().await.unwrap();
    assert_eq!(catalog.get_table(&id).await.unwrap().schema().id(), 0);
    catalog.drop_table(&id, false).await.unwrap();
}

#[tokio::test]
async fn busy_writer_retries_until_lock_available() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    opts.set("lock.enabled", "true");
    opts.set("client-pool-size", "1");
    opts.set("lock-acquire-timeout", "5 s");
    let a = JdbcCatalog::new(opts.clone()).await.unwrap();
    let b = JdbcCatalog::new(opts).await.unwrap();
    a.create_database("d", false, HashMap::new()).await.unwrap();
    sqlx::query("PRAGMA busy_timeout=1")
        .execute(&b.pool)
        .await
        .unwrap();
    let writer = a.begin().await.unwrap();
    let id = Identifier::new("d", "v");
    let (result, _) = tokio::join!(b.create_view(&id, view(), false), async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        writer.rollback().await.unwrap();
    });
    result.unwrap();
}

#[tokio::test]
async fn honors_live_and_expired_java_locks_on_snapshot_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    opts.set("lock.enabled", "true");
    let catalog = JdbcCatalog::new(opts).await.unwrap();
    let id = Identifier::new("d", "t");
    catalog
        .create_database("d", false, HashMap::new())
        .await
        .unwrap();
    catalog.create_table(&id, schema(), false).await.unwrap();
    let table = catalog
        .get_table(&id)
        .await
        .unwrap()
        .copy_with_options(HashMap::new());
    sqlx::query(
        "INSERT INTO paimon_distributed_locks (lock_id,expire_time_seconds,lock_owner)
        VALUES ('jdbc.d.t',60,'java')",
    )
    .execute(&catalog.pool)
    .await
    .unwrap();
    let snapshot = Snapshot::builder()
        .version(3)
        .id(1)
        .schema_id(0)
        .base_manifest_list("base".into())
        .delta_manifest_list("delta".into())
        .commit_user("test".into())
        .commit_identifier(1)
        .commit_kind(CommitKind::APPEND)
        .time_millis(1000)
        .build();
    assert!(catalog
        .try_lock(&["jdbc.d.t".into()])
        .await
        .unwrap()
        .is_none());
    sqlx::query("UPDATE paimon_distributed_locks SET acquired_at='2000-01-01 00:00:00' WHERE lock_owner='java'")
        .execute(&catalog.pool).await.unwrap();
    assert!(table.commit_snapshot(None, &snapshot, &[]).await.unwrap());
    assert!(sqlx::query("SELECT lock_id FROM paimon_distributed_locks")
        .fetch_all(&catalog.pool)
        .await
        .unwrap()
        .is_empty());
}

#[test]
fn driver_options_and_parameters() {
    let mut opts = Options::new();
    assert!(sql::connection_url(&opts).is_err());
    opts.set("uri", "jdbc:postgresql://localhost/db?sslmode=require");
    opts.set("jdbc.username", "u@a");
    opts.set("jdbc.password", "p@ss/%2F?");
    let (dialect, url) = sql::connection_url(&opts).unwrap();
    assert_eq!(url.username(), "u%40a");
    assert_eq!(url.password(), Some("p%40ss%2F%252F%3F"));
    assert_eq!(url.query(), Some("sslmode=require"));
    assert_eq!(dialect.sql("a=? AND b=?").as_str(), "a=$1 AND b=$2");
    opts.set(
        "uri",
        "jdbc:postgresql://localhost/db?currentSchema=tenant&ssl=true",
    );
    let (_, url) = sql::connection_url(&opts).unwrap();
    let pg = url
        .as_str()
        .parse::<sqlx::postgres::PgConnectOptions>()
        .unwrap();
    assert_eq!(pg.get_options(), Some("-c search_path=tenant"));
    assert!(matches!(
        pg.get_ssl_mode(),
        sqlx::postgres::PgSslMode::VerifyFull
    ));
    opts.set(
        "uri",
        "jdbc:mysql://localhost/db?user=test&sslMode=VERIFY_IDENTITY",
    );
    let (dialect, url) = sql::connection_url(&opts).unwrap();
    let mysql = url
        .as_str()
        .parse::<sqlx::mysql::MySqlConnectOptions>()
        .unwrap();
    assert!(matches!(
        mysql.get_ssl_mode(),
        sqlx::mysql::MySqlSslMode::VerifyIdentity
    ));
    assert_eq!(url.username(), "test");
    assert_eq!(dialect.sql("a=?").as_str(), "a=?");
    opts.set("uri", "jdbc:unknown://user:password@host/db");
    assert!(!sql::connection_url(&opts)
        .unwrap_err()
        .to_string()
        .contains("password"));
}
