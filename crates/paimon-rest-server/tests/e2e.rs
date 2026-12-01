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

//! End-to-end tests for the FileSystemCatalog-backed REST catalog server.
//!
//! Each test spins up a real [`FsRestCatalogServer`] over a temporary warehouse
//! and drives it through the client-side [`RESTCatalog`], covering metadata CRUD
//! and a full append write + commit + read-back round trip.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use tempfile::TempDir;

use paimon::catalog::{Catalog, Identifier, RESTCatalog};
use paimon::common::{CatalogOptions, Options};
use paimon::spec::{BigIntType, DataType, IntType, Schema, SchemaChange, Snapshot, VarCharType};

use paimon_rest_server::FsRestCatalogServer;

/// Holds the temp warehouse and the running server so they outlive the catalog.
struct TestContext {
    _warehouse: TempDir,
    _server: FsRestCatalogServer,
    catalog: RESTCatalog,
}

async fn setup() -> TestContext {
    let warehouse = TempDir::new().expect("create temp warehouse");
    let warehouse_path = warehouse.path().to_str().unwrap().to_string();

    let server = FsRestCatalogServer::start(warehouse_path.clone(), "")
        .await
        .expect("start server");

    let mut options = Options::new();
    options.set(CatalogOptions::METASTORE, "rest");
    options.set(CatalogOptions::URI, server.url());
    options.set(CatalogOptions::WAREHOUSE, &warehouse_path);
    options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
    options.set(CatalogOptions::TOKEN, "dummy-token");

    let catalog = RESTCatalog::new(options, true)
        .await
        .expect("create RESTCatalog");

    TestContext {
        _warehouse: warehouse,
        _server: server,
        catalog,
    }
}

fn append_only_schema() -> Schema {
    Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::new(255).unwrap()))
        .option("bucket", "1")
        .option("bucket-key", "id")
        .build()
        .expect("build schema")
}

fn sample_batch() -> RecordBatch {
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, true),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["alice", "bob", "carol"])),
        ],
    )
    .expect("build batch")
}

fn partitioned_schema() -> Schema {
    Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("region", DataType::VarChar(VarCharType::new(255).unwrap()))
        .partition_keys(["region"])
        .option("bucket", "1")
        .option("bucket-key", "id")
        .build()
        .expect("build schema")
}

fn partitioned_batch() -> RecordBatch {
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, true),
        ArrowField::new("region", ArrowDataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["us", "eu", "us"])),
        ],
    )
    .expect("build batch")
}

// ==================== Database metadata ====================

#[tokio::test]
async fn test_database_crud() {
    let ctx = setup().await;
    let cat = &ctx.catalog;

    // Initially empty.
    assert!(cat.list_databases().await.unwrap().is_empty());

    // Create + list + get.
    cat.create_database("db1", false, HashMap::new())
        .await
        .unwrap();
    let dbs = cat.list_databases().await.unwrap();
    assert_eq!(dbs, vec!["db1".to_string()]);
    let db = cat.get_database("db1").await.unwrap();
    assert_eq!(db.name, "db1");

    // Duplicate without ignore_if_exists -> error; with ignore -> ok.
    assert!(cat
        .create_database("db1", false, HashMap::new())
        .await
        .is_err());
    cat.create_database("db1", true, HashMap::new())
        .await
        .unwrap();

    // Get missing -> error.
    assert!(cat.get_database("nope").await.is_err());

    // Drop + verify; ignore_if_not_exists semantics.
    cat.drop_database("db1", false, false).await.unwrap();
    assert!(cat.list_databases().await.unwrap().is_empty());
    assert!(cat.drop_database("db1", false, false).await.is_err());
    cat.drop_database("db1", true, false).await.unwrap();
}

// ==================== Table metadata ====================

#[tokio::test]
async fn test_table_crud_and_rename() {
    let ctx = setup().await;
    let cat = &ctx.catalog;
    cat.create_database("db", false, HashMap::new())
        .await
        .unwrap();

    let users = Identifier::new("db", "users");
    cat.create_table(&users, append_only_schema(), false)
        .await
        .unwrap();
    assert_eq!(
        cat.list_tables("db").await.unwrap(),
        vec!["users".to_string()]
    );

    // Duplicate create errors unless ignored.
    assert!(cat
        .create_table(&users, append_only_schema(), false)
        .await
        .is_err());
    cat.create_table(&users, append_only_schema(), true)
        .await
        .unwrap();

    // get_table returns a usable table with the right schema/location.
    let table = cat.get_table(&users).await.unwrap();
    assert_eq!(table.schema().fields().len(), 2);
    assert!(table.location().ends_with("db.db/users"));

    // Rename round trip.
    let renamed = Identifier::new("db", "users_renamed");
    cat.rename_table(&users, &renamed, false).await.unwrap();
    assert_eq!(
        cat.list_tables("db").await.unwrap(),
        vec!["users_renamed".to_string()]
    );
    assert!(cat.get_table(&users).await.is_err());
    cat.rename_table(&renamed, &users, false).await.unwrap();

    // Drop + missing semantics.
    cat.drop_table(&users, false).await.unwrap();
    assert!(cat.list_tables("db").await.unwrap().is_empty());
    assert!(cat.drop_table(&users, false).await.is_err());
    cat.drop_table(&users, true).await.unwrap();
}

#[tokio::test]
async fn test_get_table_missing() {
    let ctx = setup().await;
    let cat = &ctx.catalog;
    cat.create_database("db", false, HashMap::new())
        .await
        .unwrap();
    assert!(cat
        .get_table(&Identifier::new("db", "ghost"))
        .await
        .is_err());
}

// ==================== Full write + commit + read ====================

#[tokio::test]
async fn test_write_commit_read_roundtrip() {
    let ctx = setup().await;
    let cat = &ctx.catalog;

    cat.create_database("smoke_db", false, HashMap::new())
        .await
        .unwrap();
    let ident = Identifier::new("smoke_db", "users");
    cat.create_table(&ident, append_only_schema(), false)
        .await
        .unwrap();

    // Append write + commit through RESTSnapshotCommit (-> server commit endpoint).
    let table = cat.get_table(&ident).await.unwrap();
    let write_builder = table.new_write_builder();
    let mut writer = write_builder.new_write().unwrap();
    writer.write_arrow_batch(&sample_batch()).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    assert!(!messages.is_empty(), "expected at least one commit message");
    write_builder.new_commit().commit(messages).await.unwrap();

    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let env = table.rest_env().unwrap();
    assert!(env
        .api()
        .commit_snapshot(
            &ident,
            env.uuid(),
            None,
            &proposed_snapshot(&snapshot, snapshot.id() + 1),
            &[],
        )
        .await
        .unwrap());

    // Read back.
    let table = cat.get_table(&ident).await.unwrap();
    let read_builder = table.new_read_builder();
    let plan = read_builder.new_scan().plan().await.unwrap();
    let read = read_builder.new_read().unwrap();
    let mut stream = read.to_arrow(plan.splits()).unwrap();

    let mut total = 0usize;
    while let Some(batch) = stream.try_next().await.unwrap() {
        total += batch.num_rows();
    }
    assert_eq!(total, 3, "expected 3 rows read back, got {total}");
}

fn proposed_snapshot(snapshot: &Snapshot, id: i64) -> Snapshot {
    let mut value = serde_json::to_value(snapshot).unwrap();
    value["id"] = serde_json::json!(id);
    value["uuid"] = serde_json::json!(format!("proposed-{id}"));
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn exclusive_create_and_commit_use_the_created_table_identity() {
    let ctx = setup().await;
    let catalog = &ctx.catalog;
    catalog
        .create_database("ctas_db", false, HashMap::new())
        .await
        .unwrap();
    let identifier = Identifier::new("ctas_db", "target");
    let (first, second) = tokio::join!(
        catalog.create_table_exclusive(&identifier, append_only_schema()),
        catalog.create_table_exclusive(&identifier, append_only_schema()),
    );
    let table = match (first, second) {
        (Ok(table), Err(paimon::Error::TableAlreadyExist { .. }))
        | (Err(paimon::Error::TableAlreadyExist { .. }), Ok(table)) => table,
        results => panic!("expected one exclusive creator, got {results:?}"),
    };
    let uuid = table.creation_uuid().unwrap();
    table.check_creation_identity().await.unwrap();
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&sample_batch()).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();
    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let api = table.rest_env().unwrap().api();
    for (id, base_uuid) in [
        (snapshot.id() + 1, Some("stale-base")),
        (snapshot.id() + 1, None),
        (snapshot.id() + 2, snapshot.uuid()),
    ] {
        let accepted = api
            .commit_snapshot(
                &identifier,
                uuid,
                base_uuid,
                &proposed_snapshot(&snapshot, id),
                &[],
            )
            .await
            .unwrap();
        assert!(!accepted, "accepted snapshot {id} with base {base_uuid:?}");
    }
    assert_eq!(
        table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap()
            .id(),
        snapshot.id()
    );

    catalog
        .alter_table(
            &identifier,
            vec![SchemaChange::update_column_comment(
                "id".into(),
                "row id".into(),
            )],
            false,
        )
        .await
        .unwrap();
    let reloaded = catalog.get_table(&identifier).await.unwrap();
    assert_eq!(reloaded.schema().id(), 1);
    assert_eq!(reloaded.rest_env().unwrap().uuid(), uuid);
    let builder = reloaded.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&sample_batch()).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();
    assert_eq!(
        reloaded
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap()
            .id(),
        snapshot.id() + 1
    );

    catalog.drop_table(&identifier, false).await.unwrap();
    let replacement = catalog
        .create_table_exclusive(&identifier, append_only_schema())
        .await
        .unwrap();
    assert_ne!(replacement.creation_uuid(), Some(uuid));
    assert!(table.check_creation_identity().await.is_err());
    let error = api
        .commit_snapshot(&identifier, uuid, None, &snapshot, &[])
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("changed before snapshot publication"),
        "{error}"
    );
    assert!(replacement
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn test_scan_version_without_tag_endpoint() {
    let ctx = setup().await;
    let cat = &ctx.catalog;

    cat.create_database("tt_db", false, HashMap::new())
        .await
        .unwrap();
    let ident = Identifier::new("tt_db", "users");
    cat.create_table(&ident, append_only_schema(), false)
        .await
        .unwrap();
    for _ in 0..2 {
        let table = cat.get_table(&ident).await.unwrap();
        let write_builder = table.new_write_builder();
        let mut writer = write_builder.new_write().unwrap();
        writer.write_arrow_batch(&sample_batch()).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        write_builder.new_commit().commit(messages).await.unwrap();
    }

    let table = cat.get_table(&ident).await.unwrap();
    let travel = |version: &str| {
        table.copy_with_time_travel_strict(HashMap::from([(
            "scan.version".to_string(),
            version.to_string(),
        )]))
    };
    let snapshot_1 = travel("1").await.unwrap();
    let read_builder = snapshot_1.new_read_builder();
    let plan = read_builder.new_scan().plan().await.unwrap();
    let read = read_builder.new_read().unwrap();
    let mut stream = read.to_arrow(plan.splits()).unwrap();
    let mut total = 0usize;
    while let Some(batch) = stream.try_next().await.unwrap() {
        total += batch.num_rows();
    }
    assert_eq!(total, 3, "snapshot 1 holds one of the two batches");

    for error in [
        travel("release").await.unwrap_err(),
        cat.create_tag(&ident, "release", None, false)
            .await
            .unwrap_err(),
        cat.delete_tag(&ident, "release", true).await.unwrap_err(),
    ] {
        let error = error.to_string();
        assert!(error.contains("Tags are not supported"), "{error}");
    }
}

// ==================== alter table over REST ====================

#[tokio::test]
async fn test_alter_table_columns() {
    let ctx = setup().await;
    let cat = &ctx.catalog;

    cat.create_database("db", false, HashMap::new())
        .await
        .unwrap();
    let ident = Identifier::new("db", "events");
    cat.create_table(&ident, append_only_schema(), false)
        .await
        .unwrap();

    // Apply a batch of column changes through the REST alter_table path.
    cat.alter_table(
        &ident,
        vec![
            SchemaChange::add_column("age".to_string(), DataType::Int(IntType::new())),
            SchemaChange::rename_column("name".to_string(), "full_name".to_string()),
            SchemaChange::update_column_comment("id".to_string(), "the id".to_string()),
            SchemaChange::update_column_type(
                "age".to_string(),
                DataType::BigInt(BigIntType::new()),
            ),
        ],
        false,
    )
    .await
    .unwrap();

    // The server persisted a new schema version; get_table reflects it.
    let table = cat.get_table(&ident).await.unwrap();
    let schema = table.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name()).collect();
    assert_eq!(names, vec!["id", "full_name", "age"]);

    let id_field = schema.fields().iter().find(|f| f.name() == "id").unwrap();
    assert_eq!(id_field.description(), Some("the id"));
    let age_field = schema.fields().iter().find(|f| f.name() == "age").unwrap();
    assert!(matches!(age_field.data_type(), DataType::BigInt(_)));

    // alter on a missing table: ignored vs. error.
    let missing = Identifier::new("db", "nope");
    cat.alter_table(
        &missing,
        vec![SchemaChange::update_column_comment(
            "id".to_string(),
            "x".to_string(),
        )],
        true,
    )
    .await
    .unwrap();
    assert!(cat
        .alter_table(
            &missing,
            vec![SchemaChange::update_column_comment(
                "id".to_string(),
                "x".to_string(),
            )],
            false,
        )
        .await
        .is_err());

    // Column errors survive the REST round trip as column errors (not table
    // errors): adding an existing column yields `ColumnAlreadyExist`, and a
    // change touching a missing column yields `ColumnNotExist`.
    let dup = cat
        .alter_table(
            &ident,
            vec![SchemaChange::add_column(
                "age".to_string(),
                DataType::Int(IntType::new()),
            )],
            false,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(dup, paimon::Error::ColumnAlreadyExist { .. }),
        "adding an existing column should map to ColumnAlreadyExist, got {dup:?}"
    );

    let missing_col = cat
        .alter_table(
            &ident,
            vec![SchemaChange::drop_column("ghost".to_string())],
            false,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(missing_col, paimon::Error::ColumnNotExist { .. }),
        "dropping a missing column should map to ColumnNotExist, got {missing_col:?}"
    );

    // On an existing table, `ignore_if_not_exists` is the `ALTER TABLE IF EXISTS`
    // *table* flag; it must NOT swallow a column error. Dropping a missing column
    // still fails, so a caller is never told a schema change persisted when it
    // did not.
    let still_fails = cat
        .alter_table(
            &ident,
            vec![SchemaChange::drop_column("ghost".to_string())],
            true,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(still_fails, paimon::Error::ColumnNotExist { .. }),
        "ignore_if_not_exists must not swallow a column error on an existing table, got {still_fails:?}"
    );

    // A batch mixing a valid change with a missing-column change is rejected
    // atomically and surfaces the column error even under ignore_if_not_exists;
    // the valid change must not persist.
    let batch_err = cat
        .alter_table(
            &ident,
            vec![
                SchemaChange::add_column("extra".to_string(), DataType::Int(IntType::new())),
                SchemaChange::drop_column("ghost".to_string()),
            ],
            true,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(batch_err, paimon::Error::ColumnNotExist { .. }),
        "a batch touching a missing column must fail, got {batch_err:?}"
    );
    let reloaded = cat.get_table(&ident).await.unwrap();
    assert!(
        !reloaded
            .schema()
            .fields()
            .iter()
            .any(|f| f.name() == "extra"),
        "the atomically-rejected batch must not add column 'extra'"
    );
}

// ==================== list partitions over REST ====================

#[tokio::test]
async fn test_list_partitions() {
    let ctx = setup().await;
    let cat = &ctx.catalog;

    cat.create_database("db", false, HashMap::new())
        .await
        .unwrap();
    let ident = Identifier::new("db", "events");
    cat.create_table(&ident, partitioned_schema(), false)
        .await
        .unwrap();

    // Write rows spanning two partitions (region=us has 2 rows, region=eu 1),
    // then commit through the server's commit endpoint.
    let table = cat.get_table(&ident).await.unwrap();
    let write_builder = table.new_write_builder();
    let mut writer = write_builder.new_write().unwrap();
    writer
        .write_arrow_batch(&partitioned_batch())
        .await
        .unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    assert!(!messages.is_empty(), "expected at least one commit message");
    write_builder.new_commit().commit(messages).await.unwrap();

    // The partitions endpoint must serve the two partitions (no 404 fallback);
    // the client receives them directly from the server.
    let partitions = cat.list_partitions(&ident).await.unwrap();
    assert_eq!(partitions.len(), 2, "expected two partitions");

    let mut regions: Vec<String> = partitions
        .iter()
        .map(|p| p.spec.get("region").cloned().unwrap_or_default())
        .collect();
    regions.sort();
    assert_eq!(regions, vec!["eu".to_string(), "us".to_string()]);

    let total: i64 = partitions.iter().map(|p| p.record_count).sum();
    assert_eq!(total, 3, "partition record counts should sum to all rows");

    let us = partitions
        .iter()
        .find(|p| p.spec.get("region").map(String::as_str) == Some("us"))
        .expect("us partition present");
    assert_eq!(us.record_count, 2, "region=us holds two rows");
}

// ==================== Path codec round trip ====================

/// Database/table names with characters the REST path codec encodes specially
/// must survive the client encode -> server decode round trip.
///
/// The client builds path segments with `RESTUtil::encode_string`
/// (`application/x-www-form-urlencoded`), so a space becomes `+` and a literal
/// `+` becomes `%2B`. The server must decode them back to the exact original
/// names; otherwise these databases/tables are unaddressable through
/// `RESTCatalog`. A literal `+` additionally proves the server decodes the raw
/// segment (not Axum's already percent-decoded value), since `+` and a space
/// would otherwise be indistinguishable.
#[tokio::test]
async fn test_special_char_names() {
    let ctx = setup().await;
    let cat = &ctx.catalog;

    // Two databases: one with a space, one with a literal `+`.
    let space_db = "sales db";
    let plus_db = "a+b";
    cat.create_database(space_db, false, HashMap::new())
        .await
        .unwrap();
    cat.create_database(plus_db, false, HashMap::new())
        .await
        .unwrap();

    let mut dbs = cat.list_databases().await.unwrap();
    dbs.sort();
    assert_eq!(dbs, vec![plus_db.to_string(), space_db.to_string()]);

    // get_database must address each one by its exact name.
    assert_eq!(cat.get_database(space_db).await.unwrap().name, space_db);
    assert_eq!(cat.get_database(plus_db).await.unwrap().name, plus_db);

    // A table whose name also contains a space, under the space database.
    let ident = Identifier::new(space_db, "my table");
    cat.create_table(&ident, append_only_schema(), false)
        .await
        .unwrap();
    assert_eq!(
        cat.list_tables(space_db).await.unwrap(),
        vec!["my table".to_string()]
    );
    let table = cat.get_table(&ident).await.unwrap();
    assert_eq!(table.schema().fields().len(), 2);

    // Drop the table and both databases by their exact names.
    cat.drop_table(&ident, false).await.unwrap();
    cat.drop_database(space_db, false, false).await.unwrap();
    cat.drop_database(plus_db, false, false).await.unwrap();
    assert!(cat.list_databases().await.unwrap().is_empty());
}

#[tokio::test]
async fn declared_engine_type_routes_through_the_rest_catalog() {
    use paimon::catalog::LoadedTable;
    use paimon::spec::TableType;

    let ctx = setup().await;
    ctx.catalog
        .create_database("db", false, HashMap::new())
        .await
        .expect("create database");

    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .option("type", "iceberg-table")
        .build()
        .expect("build schema");
    let identifier = Identifier::new("db", "ice_t");
    ctx.catalog
        .create_table(&identifier, schema, false)
        .await
        .expect("create table");

    let routed = ctx
        .catalog
        .load_table(&identifier)
        .await
        .expect("routing must reach the declared type");
    assert!(
        matches!(routed, LoadedTable::External(ref e) if e.declared() == TableType::IcebergTable),
        "{routed:?}"
    );

    let err = ctx
        .catalog
        .get_table(&identifier)
        .await
        .expect_err("an engine-served table must not construct as Paimon");
    assert!(
        err.to_string().contains("cannot be read as a Paimon table"),
        "{err}"
    );
}

#[tokio::test]
async fn creating_a_table_with_an_unknown_type_is_rejected() {
    let ctx = setup().await;
    ctx.catalog
        .create_database("db", false, HashMap::new())
        .await
        .expect("create database");

    let mut payload = serde_json::to_value(append_only_schema()).expect("serialize schema");
    payload["options"]["type"] = serde_json::json!("iceberg-tabel");
    let schema: Schema = serde_json::from_value(payload).expect("deserialize schema");
    let identifier = Identifier::new("db", "typo_t");

    ctx.catalog
        .create_table(&identifier, schema, false)
        .await
        .expect_err("a misspelled type must not create a table");
    let tables = ctx.catalog.list_tables("db").await.expect("list tables");
    assert!(!tables.contains(&"typo_t".to_string()), "{tables:?}");
}

#[tokio::test]
async fn altering_the_declared_type_is_rejected() {
    use paimon::spec::SchemaChange;

    let ctx = setup().await;
    ctx.catalog
        .create_database("db", false, HashMap::new())
        .await
        .expect("create database");
    let identifier = Identifier::new("db", "t");
    ctx.catalog
        .create_table(&identifier, append_only_schema(), false)
        .await
        .expect("create table");

    ctx.catalog
        .alter_table(
            &identifier,
            vec![SchemaChange::set_option(
                "type".to_string(),
                "iceberg-table".to_string(),
            )],
            false,
        )
        .await
        .expect_err("changing 'type' over REST must be rejected");
    ctx.catalog
        .get_table(&identifier)
        .await
        .expect("still readable");
}

#[tokio::test]
async fn test_load_snapshot_empty_latest_and_branch() {
    use paimon::spec::{CommitKind, Snapshot};
    let ctx = setup().await;
    ctx.catalog
        .create_database("db", false, HashMap::new())
        .await
        .unwrap();
    let identifier = Identifier::new("db", "snapshots");
    ctx.catalog
        .create_table(&identifier, append_only_schema(), false)
        .await
        .unwrap();
    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    let api = table.rest_env().unwrap().api();
    assert!(api.load_snapshot(&identifier).await.unwrap().is_none());
    for id in [1, 2] {
        let snapshot = Snapshot::builder()
            .version(3)
            .id(id)
            .schema_id(0)
            .base_manifest_list("base".into())
            .delta_manifest_list("delta".into())
            .commit_user("test".into())
            .commit_identifier(id)
            .commit_kind(CommitKind::APPEND)
            .time_millis(1000)
            .total_record_count(Some(id * 3))
            .build();
        table
            .snapshot_manager()
            .commit_snapshot(&snapshot)
            .await
            .unwrap();
        if id == 1 {
            table
                .snapshot_manager()
                .with_branch("dev")
                .commit_snapshot(&snapshot)
                .await
                .unwrap();
        }
    }
    let snapshot = api.load_snapshot(&identifier).await.unwrap().unwrap();
    assert_eq!(snapshot.snapshot.id(), 2);
    assert_eq!(snapshot.record_count, Some(6));
    assert_eq!(snapshot.file_count, None);
    let branch = api
        .load_snapshot(&Identifier::new("db", "snapshots$branch_dev"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(branch.snapshot.id(), 1);
    assert!(api
        .load_snapshot(&Identifier::new("db", "snapshots$branch_empty"))
        .await
        .unwrap()
        .is_none());
    assert!(api
        .load_snapshot(&Identifier::new("db", "missing"))
        .await
        .is_err());
}
