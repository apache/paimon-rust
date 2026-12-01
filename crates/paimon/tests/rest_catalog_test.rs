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

//! Integration tests for RESTCatalog.
//!
//! These tests use a mock server to verify the RESTCatalog behavior
//! through the Catalog trait interface.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, Int32Array, Int64Array, LargeBinaryArray, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use axum::http::StatusCode;
use futures::TryStreamExt;
use paimon::api::ConfigResponse;
use paimon::api::{
    DataPolicy, ListPermissionsRequest, ListPoliciesRequest, PermissionAssignment,
    PermissionResource, PolicyType, RowFilter,
};
use paimon::catalog::{Catalog, Function, FunctionDefinition, Identifier, RESTCatalog, ViewSchema};
use paimon::common::Options;
use paimon::spec::{
    BigIntType, BlobType, BlobViewStruct, DataField, DataType, Datum, IntType, PartitionStatistics,
    Predicate, PredicateBuilder, PredicateOperator, Schema, SchemaChange, VarCharType,
};
use paimon::{CatalogOptions, FileSystemCatalog, Table};

mod mock_server;
use mock_server::{start_mock_server, RESTServer};

/// Helper struct to hold test resources.
struct TestContext {
    server: RESTServer,
    catalog: RESTCatalog,
}

/// Helper function to set up a test environment with RESTCatalog.
async fn setup_catalog(initial_dbs: Vec<&str>) -> TestContext {
    let prefix = "mock-test";
    let mut defaults = HashMap::new();
    defaults.insert("prefix".to_string(), prefix.to_string());
    let config = ConfigResponse::new(defaults);

    let initial: Vec<String> = initial_dbs.iter().map(|s| s.to_string()).collect();
    let server = start_mock_server(
        "test_warehouse".to_string(),
        "/tmp/test_warehouse".to_string(),
        config,
        initial,
    )
    .await;

    let url = server.url().expect("Failed to get server URL");
    let mut options = Options::new();
    options.set("uri", &url);
    options.set("warehouse", "test_warehouse");
    options.set("token.provider", "bear");
    options.set("token", "test_token");

    let catalog = RESTCatalog::new(options, true)
        .await
        .expect("Failed to create RESTCatalog");

    TestContext { server, catalog }
}

/// Helper to build a simple test schema.
fn test_schema() -> Schema {
    Schema::builder()
        .column("id", DataType::BigInt(BigIntType::new()))
        .column("name", DataType::VarChar(VarCharType::new(255).unwrap()))
        .build()
        .expect("Failed to build schema")
}

/// A Parquet Format Table partitioned by `dt` whose partitions the catalog manages, unless
/// `options` says otherwise.
fn format_table_schema(options: &[(&str, &str)]) -> Schema {
    let mut builder = Schema::builder()
        .column("dt", DataType::VarChar(VarCharType::new(255).unwrap()))
        .column("id", DataType::BigInt(BigIntType::new()))
        .partition_keys(["dt"])
        .option("type", "format-table")
        .option("file.format", "parquet")
        .option("metastore.partitioned-table", "true");
    for (key, value) in options {
        builder = builder.option(*key, *value);
    }
    builder.build().unwrap()
}

/// Register a fixture whose metadata belongs to the REST catalog.
fn add_internal_table_with_schema(
    server: &RESTServer,
    table: &str,
    schema: Schema,
    location: &str,
) {
    server.add_table_with_schema("default", table, schema, location);
    server.set_table_external("default", table, false);
}

fn blob_schema(options: &[(&str, &str)]) -> Schema {
    let mut builder = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::new(255).unwrap()))
        .column("picture", DataType::Blob(BlobType::new()))
        .option("data-evolution.enabled", "true")
        .option("row-tracking.enabled", "true");
    for (key, value) in options {
        builder = builder.option(*key, *value);
    }
    builder.build().expect("Failed to build blob schema")
}

fn blob_batch(ids: Vec<i32>, names: Vec<&str>, pictures: Vec<Vec<u8>>) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
        ArrowField::new("picture", ArrowDataType::LargeBinary, true),
    ]));
    let picture_refs = pictures
        .iter()
        .map(|bytes| Some(bytes.as_slice()))
        .collect::<Vec<_>>();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(names)),
            Arc::new(LargeBinaryArray::from(picture_refs)),
        ],
    )
    .unwrap()
}

async fn write_batch(table: &Table, batch: RecordBatch, commit_user: &str) {
    let write_builder = table
        .new_write_builder()
        .with_commit_user(commit_user)
        .expect("valid commit user");
    let mut write = write_builder.new_write().expect("create writer");
    write.write_arrow_batch(&batch).await.expect("write batch");
    let messages = write.prepare_commit().await.expect("prepare commit");
    write_builder
        .new_commit()
        .commit(messages)
        .await
        .expect("commit batch");
}

fn collect_blob_rows(batches: &[RecordBatch]) -> Vec<(i32, String, Option<Vec<u8>>)> {
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let pictures = batch
            .column(2)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                names.value(row).to_string(),
                if pictures.is_null(row) {
                    None
                } else {
                    Some(pictures.value(row).to_vec())
                },
            ));
        }
    }
    rows.sort_by_key(|(id, _, _)| *id);
    rows
}

// ==================== Partition Tests ====================

#[tokio::test]
async fn test_rest_catalog_skips_empty_and_batches_idempotent_create_partitions() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "managed_table");
    ctx.server.add_table("default", "managed_table");
    let partition_specs = (0..1001)
        .map(|value| HashMap::from([("dt".to_string(), value.to_string())]))
        .collect::<Vec<_>>();

    ctx.catalog
        .create_partitions(&identifier, Vec::new(), false)
        .await
        .unwrap();
    ctx.catalog
        .create_partitions(&identifier, partition_specs.clone(), true)
        .await
        .unwrap();

    let calls = ctx.server.create_partitions_calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].2.partition_specs, partition_specs[..1000]);
    assert_eq!(calls[1].2.partition_specs, partition_specs[1000..]);
    assert!(calls.iter().all(|(_, _, request)| request.ignore_if_exists));
}

#[tokio::test]
async fn test_rest_catalog_keeps_non_idempotent_create_in_one_request() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "managed_table");
    ctx.server.add_table("default", "managed_table");
    let partition_specs = (0..2500)
        .map(|value| HashMap::from([("dt".to_string(), value.to_string())]))
        .collect::<Vec<_>>();

    ctx.catalog
        .create_partitions(&identifier, partition_specs.clone(), false)
        .await
        .unwrap();

    let calls = ctx.server.create_partitions_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].2.partition_specs, partition_specs);
    assert!(!calls[0].2.ignore_if_exists);
}

#[tokio::test]
async fn test_rest_catalog_sends_partition_statistics_with_their_batch() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "managed_table");
    ctx.server.add_table("default", "managed_table");
    let specs = (0..1001)
        .map(|value| HashMap::from([("dt".to_string(), value.to_string())]))
        .collect::<Vec<_>>();
    let statistic = |spec: &HashMap<String, String>| PartitionStatistics {
        spec: spec.clone(),
        record_count: 1,
        file_size_in_bytes: 2,
        file_count: 3,
        last_file_creation_time: 4,
        total_buckets: -1,
    };

    // Reported for the last partition and the first, in that order.
    ctx.catalog
        .create_partitions_with_statistics(
            &identifier,
            specs.clone(),
            true,
            Some(vec![statistic(&specs[1000]), statistic(&specs[0])]),
            true,
        )
        .await
        .unwrap();

    let calls = ctx.server.create_partitions_calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0].2.partition_statistics,
        Some(vec![statistic(&specs[0])])
    );
    assert_eq!(
        calls[1].2.partition_statistics,
        Some(vec![statistic(&specs[1000])])
    );
    assert!(calls
        .iter()
        .all(|(_, _, request)| request.replace_statistics == Some(true)));

    // A report the catalog could not place is refused before anything is sent.
    let unknown = HashMap::from([("dt".to_string(), "x".to_string())]);
    for statistics in [
        vec![statistic(&unknown)],
        vec![statistic(&specs[0]), statistic(&specs[0])],
    ] {
        let error = ctx
            .catalog
            .create_partitions_with_statistics(
                &identifier,
                specs.clone(),
                true,
                Some(statistics),
                true,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, paimon::Error::DataInvalid { .. }),
            "{error}"
        );
    }
    assert_eq!(ctx.server.create_partitions_calls().len(), 2);
}

#[tokio::test]
async fn test_rest_catalog_refuses_a_partition_registered_twice_with_statistics() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "managed_table");
    ctx.server.add_table("default", "managed_table");
    // The first and the last spec name the same partition, so they land in different batches.
    let mut specs = (0..1000)
        .map(|value| HashMap::from([("dt".to_string(), value.to_string())]))
        .collect::<Vec<_>>();
    specs.push(specs[0].clone());
    let additive = PartitionStatistics {
        spec: specs[0].clone(),
        record_count: 7,
        file_size_in_bytes: 70,
        file_count: 1,
        last_file_creation_time: 4,
        total_buckets: -1,
    };

    // Both batches would carry the one report, and an additive catalog would apply it twice.
    let error = ctx
        .catalog
        .create_partitions_with_statistics(
            &identifier,
            specs.clone(),
            true,
            Some(vec![additive]),
            false,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, paimon::Error::DataInvalid { message, .. } if message.contains("registered twice")),
        "{error}"
    );
    assert!(ctx.server.create_partitions_calls().is_empty());

    // Without statistics a repeated spec carries nothing that could be counted twice.
    ctx.catalog
        .create_partitions(&identifier, specs, true)
        .await
        .unwrap();
    assert_eq!(ctx.server.create_partitions_calls().len(), 2);
}

#[tokio::test]
async fn test_rest_catalog_maps_create_partition_conflict() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "managed_table");
    ctx.server
        .set_create_partitions_error_status(Some(StatusCode::CONFLICT));

    let error = ctx
        .catalog
        .create_partitions(
            &identifier,
            vec![HashMap::from([(
                "dt".to_string(),
                "2026-07-22".to_string(),
            )])],
            false,
        )
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::DataInvalid { message, .. }
            if message.contains("default.managed_table")
                && message.contains("already exist")
    ));
}

#[tokio::test]
async fn test_rest_catalog_maps_invalid_partition_request() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "managed_table");
    ctx.server
        .set_create_partitions_error_status(Some(StatusCode::BAD_REQUEST));

    let error = ctx
        .catalog
        .create_partitions(
            &identifier,
            vec![HashMap::from([(
                "unknown".to_string(),
                "value".to_string(),
            )])],
            false,
        )
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::DataInvalid { message, .. }
            if message.contains("default.managed_table")
    ));
}

#[tokio::test]
async fn test_rest_catalog_create_partitions_maps_missing_table() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "missing");

    let error = ctx
        .catalog
        .create_partitions(
            &identifier,
            vec![HashMap::from([(
                "dt".to_string(),
                "2026-07-22".to_string(),
            )])],
            false,
        )
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::TableNotExist { full_name } if full_name == "default.missing"
    ));
}

#[tokio::test]
async fn test_rest_catalog_drop_partitions_maps_missing_table() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "missing");

    let error = ctx
        .catalog
        .drop_partitions(
            &identifier,
            vec![HashMap::from([(
                "dt".to_string(),
                "2026-07-22".to_string(),
            )])],
        )
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::TableNotExist { full_name } if full_name == "default.missing"
    ));
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_rest_catalog_skips_empty_and_batches_drop_partitions() {
    let tmp = tempfile::tempdir().unwrap();
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "managed_table");
    add_internal_table_with_schema(
        &ctx.server,
        "managed_table",
        format_table_schema(&[]),
        &format!("file://{}", tmp.path().display()),
    );
    let partition_specs = (0..1001)
        .map(|value| HashMap::from([("dt".to_string(), value.to_string())]))
        .collect::<Vec<_>>();
    ctx.server
        .set_table_partitions("default", "managed_table", partition_specs.clone());

    ctx.catalog
        .drop_partitions(&identifier, Vec::new())
        .await
        .unwrap();
    ctx.catalog
        .drop_partitions(&identifier, partition_specs.clone())
        .await
        .unwrap();

    let calls = ctx.server.drop_partitions_calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].2.partition_specs, partition_specs[..1000]);
    assert_eq!(calls[1].2.partition_specs, partition_specs[1000..]);
    assert!(calls
        .iter()
        .all(|(_, _, request)| request.ignore_if_not_exists));
}

#[tokio::test]
async fn test_rest_catalog_refuses_to_drop_partitions_it_does_not_manage() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "paimon_table");
    let schema = Schema::builder()
        .column("dt", DataType::VarChar(VarCharType::new(255).unwrap()))
        .column("id", DataType::BigInt(BigIntType::new()))
        .partition_keys(["dt"])
        .build()
        .unwrap();
    ctx.server.add_table_with_schema(
        "default",
        "paimon_table",
        schema,
        "file:///tmp/test_warehouse/default.db/paimon_table",
    );

    // Unregistering would report success and leave every data file of a Paimon table in place.
    let error = ctx
        .catalog
        .drop_partitions(
            &identifier,
            vec![HashMap::from([(
                "dt".to_string(),
                "2026-07-22".to_string(),
            )])],
        )
        .await
        .unwrap_err();

    assert!(
        matches!(
            &error,
            paimon::Error::Unsupported { message } if message.contains("default.paimon_table")
        ),
        "{error}"
    );
    assert!(ctx.server.drop_partitions_calls().is_empty());
}

#[tokio::test]
async fn test_rest_catalog_looks_up_partitions_by_names_in_batches() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "managed_table");
    ctx.server.add_table("default", "managed_table");
    let spec = |value: usize| HashMap::from([("dt".to_string(), value.to_string())]);
    let registered = (0..2500).step_by(2).map(spec).collect::<Vec<_>>();
    ctx.server
        .set_table_partitions("default", "managed_table", registered.clone());
    let requested = (0..2500).map(spec).collect::<Vec<_>>();

    assert!(ctx
        .catalog
        .list_partitions_by_names(&identifier, Vec::new())
        .await
        .unwrap()
        .is_empty());
    let found = ctx
        .catalog
        .list_partitions_by_names(&identifier, requested.clone())
        .await
        .unwrap();

    assert_eq!(
        found
            .into_iter()
            .map(|partition| partition.spec)
            .collect::<Vec<_>>(),
        registered
    );
    let calls = ctx
        .server
        .table_partition_list_by_names_calls("default", "managed_table");
    assert_eq!(
        calls.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![1000, 1000, 500]
    );
    assert_eq!(calls.concat(), requested);
}

#[tokio::test]
async fn test_rest_catalog_looks_up_partitions_by_names_through_the_listing_when_unsupported() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "managed_table");
    ctx.server.add_table("default", "managed_table");
    let registered = HashMap::from([("dt".to_string(), "2026-07-22".to_string())]);
    let missing = HashMap::from([("dt".to_string(), "2026-07-23".to_string())]);
    ctx.server
        .set_table_partitions("default", "managed_table", vec![registered.clone()]);
    ctx.server
        .set_list_partitions_by_names_error_status(Some(StatusCode::NOT_IMPLEMENTED));

    let found = ctx
        .catalog
        .list_partitions_by_names(&identifier, vec![registered.clone(), missing])
        .await
        .unwrap();

    assert_eq!(
        found
            .into_iter()
            .map(|partition| partition.spec)
            .collect::<Vec<_>>(),
        vec![registered]
    );
    assert_eq!(
        ctx.server
            .table_partition_list_by_names_calls("default", "managed_table")
            .len(),
        1
    );
    assert_eq!(
        ctx.server
            .table_partition_list_name_patterns("default", "managed_table"),
        vec![None]
    );
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_rest_catalog_keeps_managed_partitions_off_the_filesystem_when_listing_is_unsupported()
{
    let tmp = tempfile::tempdir().unwrap();
    let partition_dir = tmp.path().join("dt=2026-07-22");
    std::fs::create_dir_all(&partition_dir).unwrap();
    std::fs::write(partition_dir.join("part-0.parquet"), b"listed, never read").unwrap();
    let location = format!("file://{}", tmp.path().display());
    let ctx = setup_catalog(vec!["default"]).await;
    add_internal_table_with_schema(
        &ctx.server,
        "managed_table",
        format_table_schema(&[]),
        &location,
    );
    add_internal_table_with_schema(
        &ctx.server,
        "unmanaged_table",
        format_table_schema(&[("metastore.partitioned-table", "false")]),
        &location,
    );
    ctx.server
        .set_list_partitions_error_status(Some(StatusCode::NOT_IMPLEMENTED));
    ctx.server
        .set_list_partitions_by_names_error_status(Some(StatusCode::NOT_IMPLEMENTED));
    let managed = Identifier::new("default", "managed_table");
    let partition = HashMap::from([("dt".to_string(), "2026-07-22".to_string())]);
    let is_not_implemented = |error: paimon::Error| {
        matches!(
            error,
            paimon::Error::RestApi {
                source: paimon::api::RestError::NotImplemented { .. }
            }
        )
    };

    // The directory is there, but it is not a registration of a catalog-managed table.
    assert!(is_not_implemented(
        ctx.catalog.list_partitions(&managed).await.unwrap_err()
    ));
    assert!(is_not_implemented(
        ctx.catalog
            .list_partitions_paged(&managed, None, None)
            .await
            .unwrap_err()
    ));
    assert!(is_not_implemented(
        ctx.catalog
            .list_partitions_by_names(&managed, vec![partition.clone()])
            .await
            .unwrap_err()
    ));

    // A table whose partitions the catalog does not manage still falls back to the file system
    // listing rather than failing.
    ctx.catalog
        .list_partitions(&Identifier::new("default", "unmanaged_table"))
        .await
        .unwrap();
}

// ==================== Database Tests ====================

#[tokio::test]
async fn test_catalog_list_databases() {
    let ctx = setup_catalog(vec!["default", "test_db1", "prod_db"]).await;

    let dbs = ctx.catalog.list_databases().await.unwrap();

    assert!(dbs.contains(&"default".to_string()));
    assert!(dbs.contains(&"test_db1".to_string()));
    assert!(dbs.contains(&"prod_db".to_string()));
}

#[tokio::test]
async fn test_catalog_create_database() {
    let ctx = setup_catalog(vec!["default"]).await;

    // Create new database
    let result = ctx
        .catalog
        .create_database("new_db", false, HashMap::new())
        .await;
    assert!(result.is_ok(), "failed to create database: {result:?}");

    // Verify creation
    let dbs = ctx.catalog.list_databases().await.unwrap();
    assert!(dbs.contains(&"new_db".to_string()));
}

#[tokio::test]
async fn test_catalog_create_database_already_exists() {
    let ctx = setup_catalog(vec!["default"]).await;

    // Duplicate creation with ignore_if_exists=false should fail
    let result = ctx
        .catalog
        .create_database("default", false, HashMap::new())
        .await;
    assert!(
        result.is_err(),
        "creating duplicate database should fail when ignore_if_exists=false"
    );
}

#[tokio::test]
async fn test_catalog_create_database_ignore_if_exists() {
    let ctx = setup_catalog(vec!["default"]).await;

    // Duplicate creation with ignore_if_exists=true should succeed
    let result = ctx
        .catalog
        .create_database("default", true, HashMap::new())
        .await;
    assert!(
        result.is_ok(),
        "creating duplicate database should succeed when ignore_if_exists=true"
    );
}

#[tokio::test]
async fn test_catalog_drop_database() {
    let ctx = setup_catalog(vec!["default", "to_drop"]).await;

    // Verify database exists
    let dbs = ctx.catalog.list_databases().await.unwrap();
    assert!(dbs.contains(&"to_drop".to_string()));

    // Drop database (cascade=true to skip empty check)
    let result = ctx.catalog.drop_database("to_drop", false, true).await;
    assert!(result.is_ok(), "failed to drop database: {result:?}");

    // Verify database is gone
    let dbs = ctx.catalog.list_databases().await.unwrap();
    assert!(!dbs.contains(&"to_drop".to_string()));
}

#[tokio::test]
async fn test_catalog_drop_database_not_exists() {
    let ctx = setup_catalog(vec!["default"]).await;

    // Dropping non-existent database with ignore_if_not_exists=false should fail
    let result = ctx.catalog.drop_database("non_existent", false, true).await;
    assert!(
        result.is_err(),
        "dropping non-existent database should fail when ignore_if_not_exists=false"
    );
}

#[tokio::test]
async fn test_catalog_drop_database_ignore_if_not_exists() {
    let ctx = setup_catalog(vec!["default"]).await;

    // Dropping non-existent database with ignore_if_not_exists=true should succeed
    let result = ctx.catalog.drop_database("non_existent", true, true).await;
    assert!(
        result.is_ok(),
        "dropping non-existent database should succeed when ignore_if_not_exists=true"
    );
}

#[tokio::test]
async fn test_catalog_drop_database_not_empty_no_cascade() {
    let ctx = setup_catalog(vec!["default"]).await;

    // Add a table to the database
    ctx.server.add_table("default", "some_table");

    // Drop database with cascade=false should fail because it's not empty
    let result = ctx.catalog.drop_database("default", false, false).await;
    assert!(
        result.is_err(),
        "dropping non-empty database should fail when cascade=false"
    );
}

#[tokio::test]
async fn test_catalog_drop_database_not_empty_cascade() {
    let ctx = setup_catalog(vec!["default"]).await;

    // Add a table to the database
    ctx.server.add_table("default", "some_table");

    // Drop database with cascade=true should succeed
    let result = ctx.catalog.drop_database("default", false, true).await;
    assert!(
        result.is_ok(),
        "dropping non-empty database should succeed when cascade=true"
    );

    // Verify database is gone
    let dbs = ctx.catalog.list_databases().await.unwrap();
    assert!(!dbs.contains(&"default".to_string()));
}

// ==================== Table Tests ====================

#[tokio::test]
async fn test_catalog_list_tables() {
    let ctx = setup_catalog(vec!["default"]).await;

    // Add tables
    ctx.server.add_table("default", "table1");
    ctx.server.add_table("default", "table2");

    // List tables
    let tables = ctx.catalog.list_tables("default").await.unwrap();
    assert!(tables.contains(&"table1".to_string()));
    assert!(tables.contains(&"table2".to_string()));
}

#[tokio::test]
async fn test_catalog_list_tables_empty() {
    let ctx = setup_catalog(vec!["default"]).await;

    let tables = ctx.catalog.list_tables("default").await.unwrap();
    assert!(
        tables.is_empty(),
        "expected empty tables list, got: {tables:?}"
    );
}

#[tokio::test]
async fn test_catalog_get_table() {
    let ctx = setup_catalog(vec!["default"]).await;
    let schema: Schema =
        serde_json::from_str(include_str!("fixtures/generated_column_schema.json")).unwrap();
    ctx.server.add_table_with_schema(
        "default",
        "my_table",
        schema.clone(),
        "file:///tmp/test_warehouse/default.db/my_table",
    );

    let identifier = Identifier::new("default", "my_table");
    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    assert_eq!(table.schema().fields(), schema.fields());
    assert_eq!(
        table.schema().fields()[1].generation_expression(),
        Some("YEAR(event_time)")
    );
}

#[tokio::test]
async fn test_rest_env_get_table_reuses_catalog_environment() {
    let ctx = setup_catalog(vec!["default"]).await;

    ctx.server.add_table_with_schema(
        "default",
        "current_table",
        test_schema(),
        "file:///tmp/test_warehouse/default.db/current_table",
    );
    ctx.server.add_table_with_schema(
        "default",
        "upstream_table",
        test_schema(),
        "file:///tmp/test_warehouse/default.db/upstream_table",
    );

    let current = ctx
        .catalog
        .get_table(&Identifier::new("default", "current_table"))
        .await
        .expect("current table should load");
    let upstream = current
        .rest_env()
        .expect("REST table should carry RESTEnv")
        .get_table(&Identifier::new("default", "upstream_table"))
        .await
        .expect("upstream table should load via RESTEnv");

    assert_eq!(upstream.identifier().full_name(), "default.upstream_table");
    assert!(upstream.rest_env().is_some());
}

// This regression uses FileSystemCatalog to write real table files before reading
// them back through RESTCatalog. FileSystemCatalog directory listing is skipped
// on Windows elsewhere for the same opendal `fs` StripPrefixError.
#[cfg(not(windows))]
#[tokio::test]
async fn test_blob_view_limit_only_resolves_selected_references() {
    let tmp = tempfile::tempdir().unwrap();
    let warehouse = format!("file://{}", tmp.path().display());

    let mut fs_options = Options::new();
    fs_options.set(CatalogOptions::WAREHOUSE, &warehouse);
    let fs_catalog = FileSystemCatalog::new(fs_options).expect("create filesystem catalog");
    fs_catalog
        .create_database("default", true, HashMap::new())
        .await
        .unwrap();

    // This is payload, not another reference to decode. Both the ordinary
    // and authorized view pipelines below must return these bytes unchanged.
    let first_payload =
        paimon::spec::BlobDescriptor::new("memory:/not-an-upstream-payload".to_string(), 0, 4)
            .serialize();
    let payload_path = tmp.path().join("descriptor-payload");
    std::fs::write(&payload_path, &first_payload).unwrap();
    let first_input = paimon::spec::BlobDescriptor::new(
        format!("file://{}", payload_path.display()),
        0,
        first_payload.len() as i64,
    )
    .serialize();
    let source_id = Identifier::new("default", "blob_source");
    let source_schema = blob_schema(&[]);
    fs_catalog
        .create_table(&source_id, source_schema.clone(), false)
        .await
        .unwrap();
    let source = fs_catalog.get_table(&source_id).await.unwrap();
    write_batch(
        &source,
        blob_batch(
            vec![1, 2],
            vec!["Alice", "Bob"],
            vec![first_input, b"bob".to_vec()],
        ),
        "source-writer",
    )
    .await;

    let view_id = Identifier::new("default", "blob_view_target");
    let view_schema = blob_schema(&[("blob-view-field", "picture"), ("read.batch-size", "1")]);
    fs_catalog
        .create_table(&view_id, view_schema.clone(), false)
        .await
        .unwrap();
    let view = fs_catalog.get_table(&view_id).await.unwrap();

    let picture_field_id = source
        .schema()
        .fields()
        .iter()
        .find(|field| field.name() == "picture")
        .unwrap()
        .id();
    let kept_ref = BlobViewStruct::new(source_id.clone(), picture_field_id, 1)
        .serialize()
        .unwrap();
    let filtered_out_bad_ref = BlobViewStruct::new(source_id.clone(), picture_field_id, 99)
        .serialize()
        .unwrap();
    write_batch(
        &view,
        blob_batch(
            vec![1, 2, 3, 4],
            vec!["Kept", "Repeated", "Repeated again", "Filtered"],
            vec![
                kept_ref.clone(),
                kept_ref.clone(),
                kept_ref,
                filtered_out_bad_ref,
            ],
        ),
        "view-writer",
    )
    .await;

    let prefix = "mock-test";
    let mut defaults = HashMap::new();
    defaults.insert("prefix".to_string(), prefix.to_string());
    let server = start_mock_server(
        "test_warehouse".to_string(),
        warehouse.clone(),
        ConfigResponse::new(defaults),
        vec!["default".to_string()],
    )
    .await;
    server.add_table_with_schema("default", "blob_source", source_schema, source.location());
    server.add_table_with_schema("default", "blob_view_target", view_schema, view.location());
    server.set_table_external("default", "blob_source", true);

    let url = server.url().expect("Failed to get server URL");
    let mut rest_options = Options::new();
    rest_options.set("uri", &url);
    rest_options.set("warehouse", "test_warehouse");
    rest_options.set("token.provider", "bear");
    rest_options.set("token", "test_token");
    let rest_catalog = RESTCatalog::new(rest_options, true)
        .await
        .expect("create rest catalog");

    let read_via = paimon::api::RESTUtil::encode_string(&serde_json::to_string(&view_id).unwrap());
    server.require_table_read_via("default", "blob_source", read_via);
    let rest_view = rest_catalog.get_table(&view_id).await.unwrap();
    let predicate = PredicateBuilder::new(rest_view.schema().fields())
        .equal("id", Datum::Int(1))
        .unwrap();
    let mut read_builder = rest_view.new_read_builder();
    read_builder.with_filter(predicate);
    let plan = read_builder.new_scan().plan().await.unwrap();
    let read = read_builder.new_read().unwrap();
    let batches = read
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();

    assert_eq!(
        collect_blob_rows(&batches),
        vec![(1, "Kept".to_string(), Some(b"bob".to_vec()))]
    );

    // LIMIT alone must not resolve the invalid reference in the fourth row.
    // The repeated reference is read from the lookup cache in a later batch.
    let mut limited_builder = rest_view.new_read_builder();
    limited_builder.with_limit(2);
    let limited_plan = limited_builder.new_scan().plan().await.unwrap();
    let limited = limited_builder
        .new_read()
        .unwrap()
        .to_arrow(limited_plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        collect_blob_rows(&limited),
        vec![
            (1, "Kept".to_string(), Some(b"bob".to_vec())),
            (2, "Repeated".to_string(), Some(b"bob".to_vec())),
        ]
    );

    // A predicate on the resolved view needs candidate lookups. With batches
    // of two, the final batch must not resolve the invalid fourth reference
    // after the third match reaches LIMIT.
    let predicate_view = rest_view.copy_with_options(HashMap::from([(
        "read.batch-size".to_string(),
        "2".to_string(),
    )]));
    let mut filtered_builder = predicate_view.new_read_builder();
    filtered_builder.with_limit(3);
    filtered_builder.with_filter(
        PredicateBuilder::new(predicate_view.schema().fields())
            .is_not_null("picture")
            .unwrap(),
    );
    let filtered_plan = filtered_builder.new_scan().plan().await.unwrap();
    let filtered = filtered_builder
        .new_read()
        .unwrap()
        .to_arrow(filtered_plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        collect_blob_rows(&filtered),
        vec![
            (1, "Kept".to_string(), Some(b"bob".to_vec())),
            (2, "Repeated".to_string(), Some(b"bob".to_vec())),
            (3, "Repeated again".to_string(), Some(b"bob".to_vec())),
        ]
    );

    // Partial files force the multi-provider merge and its View prescan.
    // The invalid, unmatched reference must be copied without resolving it.
    let replacement = BlobViewStruct::new(source_id, picture_field_id, 0)
        .serialize()
        .unwrap();
    let builder = view.new_write_builder();
    let update = builder.new_update().unwrap();
    let batch = RecordBatch::try_from_iter(vec![
        (
            "_ROW_ID",
            Arc::new(Int64Array::from(vec![0, 1])) as Arc<dyn Array>,
        ),
        (
            "picture",
            Arc::new(LargeBinaryArray::from(vec![
                Some(replacement.as_slice()),
                None,
            ])) as Arc<dyn Array>,
        ),
    ])
    .unwrap();
    let messages = update
        .update_by_arrow_with_row_id(vec![batch])
        .await
        .unwrap();
    builder.new_commit().commit(messages).await.unwrap();

    let batch = RecordBatch::try_from_iter(vec![
        (
            "_ROW_ID",
            Arc::new(Int64Array::from(vec![0])) as Arc<dyn Array>,
        ),
        (
            "name",
            Arc::new(StringArray::from(vec!["Updated"])) as Arc<dyn Array>,
        ),
    ])
    .unwrap();
    let messages = update
        .update_by_arrow_with_row_id(vec![batch])
        .await
        .unwrap();
    builder.new_commit().commit(messages).await.unwrap();

    let mut builder = rest_view.new_read_builder();
    builder.with_limit(3);
    let plan = builder.new_scan().plan().await.unwrap();
    let batches = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        collect_blob_rows(&batches),
        vec![
            (1, "Updated".to_string(), Some(first_payload.clone())),
            (2, "Repeated".to_string(), None),
            (3, "Repeated again".to_string(), Some(b"bob".to_vec())),
        ]
    );

    // The same selection must protect view lookups under server authorization,
    // including the multi-provider read after the partial-column updates.
    server.add_table_with_schema(
        "default",
        "blob_view_target",
        blob_schema(&[
            ("blob-view-field", "picture"),
            ("query-auth.enabled", "true"),
        ]),
        view.location(),
    );
    server.set_auth_response(
        "default",
        "blob_view_target",
        rules(&[int_leaf(0, "id", "LESS_THAN", 4)], &[]),
    );
    let authorized = rest_catalog.get_table(&view_id).await.unwrap();
    assert_eq!(
        collect_blob_rows(&read_all(&authorized.new_read_builder()).await.unwrap()),
        vec![
            (1, "Updated".to_string(), Some(first_payload.clone())),
            (2, "Repeated".to_string(), None),
            (3, "Repeated again".to_string(), Some(b"bob".to_vec())),
        ]
    );
    let plan = authorized
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .unwrap();
    let mut filtered = authorized.new_read_builder();
    filtered.with_projection(&["id"]).unwrap().with_filter(
        PredicateBuilder::new(authorized.schema().fields())
            .equal("picture", Datum::Bytes(first_payload.clone()))
            .unwrap(),
    );
    let rows: Vec<RecordBatch> = filtered
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(ids(&rows), vec![1]);

    // Descriptor reads still translate a view reference before user predicates.
    let descriptors = authorized.copy_with_options(HashMap::from([(
        "blob-as-descriptor".to_string(),
        "true".to_string(),
    )]));
    let batches = read_all(&descriptors.new_read_builder()).await.unwrap();
    let descriptor = collect_blob_rows(&batches)
        .into_iter()
        .find(|row| row.0 == 1)
        .unwrap()
        .2
        .unwrap();
    paimon::spec::BlobDescriptor::deserialize(&descriptor).unwrap();
    let plan = descriptors
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .unwrap();
    let mut filtered = descriptors.new_read_builder();
    filtered.with_projection(&["id"]).unwrap().with_filter(
        PredicateBuilder::new(descriptors.schema().fields())
            .equal("picture", Datum::Bytes(descriptor.clone()))
            .unwrap(),
    );
    let rows: Vec<RecordBatch> = filtered
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(ids(&rows), vec![1]);

    let mut filtered = descriptors.new_read_builder();
    filtered.with_filter(
        PredicateBuilder::new(descriptors.schema().fields())
            .equal("picture", Datum::Bytes(descriptor))
            .unwrap(),
    );
    assert_eq!(ids(&read_all(&filtered).await.unwrap()), vec![1]);

    // Masked views resolve once when their values are read.
    for (mask, expected) in [
        (serde_json::json!({"name": "NULL"}), vec![None, None, None]),
        (
            field_ref_mask(2, "picture", "BLOB"),
            vec![Some(first_payload.clone()), None, Some(b"bob".to_vec())],
        ),
    ] {
        server.set_auth_response(
            "default",
            "blob_view_target",
            rules(&[int_leaf(0, "id", "LESS_THAN", 4)], &[("picture", mask)]),
        );
        let rows = collect_blob_rows(&read_all(&authorized.new_read_builder()).await.unwrap());
        assert_eq!(
            rows.into_iter().map(|row| row.2).collect::<Vec<_>>(),
            expected
        );
        let mut filtered = authorized.new_read_builder();
        filtered.with_projection(&["id"]).unwrap().with_filter(
            PredicateBuilder::new(authorized.schema().fields())
                .equal("picture", Datum::Bytes(first_payload.clone()))
                .unwrap(),
        );
        assert_eq!(
            ids(&read_all(&filtered).await.unwrap()),
            if expected[0].is_some() {
                vec![1]
            } else {
                vec![]
            },
        );
    }

    // LIMIT stops before the invalid fourth reference.
    server.set_auth_response(
        "default",
        "blob_view_target",
        rules(&[int_leaf(0, "id", "LESS_THAN", 5)], &[]),
    );
    let mut limited = authorized.new_read_builder();
    limited.with_limit(2);
    limited.with_filter(
        PredicateBuilder::new(authorized.schema().fields())
            .is_not_null("picture")
            .unwrap(),
    );
    assert_eq!(
        collect_blob_rows(&read_all(&limited).await.unwrap()),
        vec![
            (1, "Updated".to_string(), Some(first_payload.clone())),
            (3, "Repeated again".to_string(), Some(b"bob".to_vec())),
        ]
    );

    // A view reference and its upstream BLOB can disagree on nullness.
    // Until rules can resolve that dependency safely, reject instead of
    // authorizing rows by the reference bytes.
    for function in ["IS_NULL", "IS_NOT_NULL"] {
        server.set_auth_response(
            "default",
            "blob_view_target",
            rules(
                &[serde_json::json!({
                    "kind": "LEAF",
                    "transform": {"name": "FIELD_REF", "fieldRef": {
                        "index": 2, "name": "picture", "type": "BLOB",
                    }},
                    "function": function, "literals": [],
                })],
                &[],
            ),
        );
        assert!(matches!(read_all(&authorized.new_read_builder()).await,
            Err(paimon::Error::Unsupported { message })
                if message.contains("row filter reads resolving BLOB view")));
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_rest_catalog_reads_format_table_with_bearer_and_local_file_dlf_auth() {
    use parquet::arrow::ArrowWriter;
    use std::fs::File;

    let tmp = tempfile::tempdir().unwrap();
    let format_path = format!("file://{}", tmp.path().display());

    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int64, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        arrow_schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["alice", "bob"])),
        ],
    )
    .unwrap();
    let file = File::create(tmp.path().join("part-0.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, arrow_schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = Schema::builder()
        .column("id", DataType::BigInt(BigIntType::new()))
        .column("name", DataType::VarChar(VarCharType::new(255).unwrap()))
        .option("type", "format-table")
        .option("file.format", "parquet")
        .build()
        .unwrap();
    let identifier = Identifier::new("default", "format_users");
    ctx.server
        .add_table_with_schema("default", "format_users", schema, &format_path);
    ctx.server
        .set_table_external("default", "format_users", true);

    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    assert_eq!(table.location(), format_path);
    assert_eq!(table.schema().options().get("path"), Some(&format_path));
    assert!(table.new_write_builder().new_write().is_ok());

    let read_builder = table.new_read_builder();
    let plan = read_builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.splits().len(), 1);

    let read = read_builder.new_read().unwrap();
    let batches = read
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);

    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let names = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values(), &[1, 2]);
    assert_eq!(names.value(0), "alice");
    assert_eq!(names.value(1), "bob");

    let mut limited_builder = table.new_read_builder();
    limited_builder.with_limit(1);
    let limited_plan = limited_builder.new_scan().plan().await.unwrap();
    let limited_read = limited_builder.new_read().unwrap();
    let limited_batches = limited_read
        .to_arrow(limited_plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        limited_batches
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        1
    );

    let token_path = tmp.path().join("dlf-token.json");
    tokio::fs::write(
        &token_path,
        r#"{"AccessKeyId":"test-ak","AccessKeySecret":"test-sk","SecurityToken":"test-sts"}"#,
    )
    .await
    .unwrap();
    let mut dlf_options = Options::new();
    dlf_options.set(CatalogOptions::URI, ctx.server.url().unwrap());
    dlf_options.set(CatalogOptions::WAREHOUSE, "test_warehouse");
    dlf_options.set(CatalogOptions::TOKEN_PROVIDER, "dlf");
    dlf_options.set(CatalogOptions::DLF_REGION, "cn-hangzhou");
    dlf_options.set(CatalogOptions::DLF_TOKEN_LOADER, "local_file");
    dlf_options.set(
        CatalogOptions::DLF_TOKEN_PATH,
        token_path.display().to_string(),
    );
    let dlf_catalog = RESTCatalog::new(dlf_options, true).await.unwrap();
    let dlf_table = dlf_catalog.get_table(&identifier).await.unwrap();
    let dlf_builder = dlf_table.new_read_builder();
    let dlf_plan = dlf_builder.new_scan().plan().await.unwrap();
    let dlf_batches = dlf_builder
        .new_read()
        .unwrap()
        .to_arrow(dlf_plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        dlf_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        2
    );
}

#[tokio::test]
async fn test_rest_catalog_validates_dynamic_managed_partition_options() {
    let ctx = setup_catalog(vec!["default"]).await;
    let schema = format_table_schema(&[]);
    let identifier = Identifier::new("default", "managed_format");
    add_internal_table_with_schema(
        &ctx.server,
        "managed_format",
        schema,
        "memory:/managed_format",
    );

    let table = ctx.catalog.get_table(&identifier).await.unwrap();

    assert!(table.has_catalog_managed_partitions());
    for (key, value) in [
        ("metastore.partitioned-table", "false"),
        ("format-table.partition-path-only-value", "true"),
        ("format-table.implementation", "engine"),
        ("type", "table"),
        ("path", "memory:/elsewhere"),
        ("file.format", "orc"),
    ] {
        let error = table
            .copy_with_time_travel(HashMap::from([(key.to_string(), value.to_string())]))
            .await
            .unwrap_err();
        assert!(
            matches!(error, paimon::Error::DataInvalid { .. }) && error.to_string().contains(key),
            "expected {key} validation error, got: {error}"
        );
    }

    let copied = table
        .copy_with_time_travel(HashMap::from([
            (
                "metastore.partitioned-table".to_string(),
                "TRUE".to_string(),
            ),
            (
                "format-table.partition-path-only-value".to_string(),
                "false".to_string(),
            ),
            (
                "format-table.implementation".to_string(),
                "PAIMON".to_string(),
            ),
            (
                "format-table.scan.list-parallelism".to_string(),
                "8".to_string(),
            ),
        ]))
        .await
        .unwrap();
    assert!(copied.has_catalog_managed_partitions());
    assert!(copied
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .unwrap()
        .splits()
        .is_empty());
}

#[tokio::test]
async fn test_rest_catalog_rejects_enabling_managed_partitions_in_dynamic_options() {
    let ctx = setup_catalog(vec!["default"]).await;
    let schema = format_table_schema(&[("metastore.partitioned-table", "false")]);
    let identifier = Identifier::new("default", "unmanaged_format");
    add_internal_table_with_schema(
        &ctx.server,
        "unmanaged_format",
        schema,
        "memory:/unmanaged_format",
    );

    for is_external in [false, true] {
        ctx.server
            .set_table_external("default", "unmanaged_format", is_external);
        let table = ctx.catalog.get_table(&identifier).await.unwrap();
        assert!(!table.has_catalog_managed_partitions());

        let error = table
            .copy_with_time_travel(HashMap::from([(
                "metastore.partitioned-table".to_string(),
                "true".to_string(),
            )]))
            .await
            .unwrap_err();
        assert!(
            matches!(error, paimon::Error::DataInvalid { .. })
                && error.to_string().contains("metastore.partitioned-table"),
            "expected partition source validation error, got: {error}"
        );
    }
}

#[tokio::test]
async fn test_rest_catalog_rejects_external_catalog_managed_format_table() {
    let ctx = setup_catalog(vec!["default"]).await;
    let schema = format_table_schema(&[]);
    let identifier = Identifier::new("default", "external_managed_format");
    ctx.server.add_table_with_schema(
        "default",
        "external_managed_format",
        schema,
        "memory:/external_managed_format",
    );
    ctx.server
        .set_table_external("default", "external_managed_format", true);

    let error = ctx.catalog.get_table(&identifier).await.unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::DataInvalid { message, .. }
            if message.contains("default.external_managed_format")
                && message.contains("internal")
    ));
}

#[tokio::test]
async fn test_rest_catalog_rejects_engine_managed_format_table() {
    let ctx = setup_catalog(vec!["default"]).await;
    let schema = format_table_schema(&[("format-table.implementation", "engine")]);
    let identifier = Identifier::new("default", "engine_managed_format");
    add_internal_table_with_schema(
        &ctx.server,
        "engine_managed_format",
        schema,
        "memory:/engine_managed_format",
    );

    let error = ctx.catalog.get_table(&identifier).await.unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::DataInvalid { message, .. }
            if message.contains("metastore.partitioned-table")
                && message.contains("format-table.implementation=engine")
    ));
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_managed_format_scan_uses_registered_partition_paths_once() {
    let tmp = tempfile::tempdir().unwrap();
    for dt in ["2026-07-21", "2026-07-22"] {
        let partition_dir = tmp.path().join(format!("dt={dt}"));
        std::fs::create_dir_all(&partition_dir).unwrap();
        std::fs::write(partition_dir.join("part-0.parquet"), b"data").unwrap();
    }
    let table_path = format!("file://{}", tmp.path().display());

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = format_table_schema(&[]);
    let identifier = Identifier::new("default", "managed_visibility");
    add_internal_table_with_schema(&ctx.server, "managed_visibility", schema, &table_path);
    ctx.server.set_table_partitions(
        "default",
        "managed_visibility",
        vec![
            HashMap::from([("dt".to_string(), "2026-07-22".to_string())]),
            HashMap::from([("dt".to_string(), "2026-07-22".to_string())]),
        ],
    );

    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();

    // `dt=2026-07-21` holds a file but is not registered; the repeated registration is read once.
    assert_eq!(plan.splits().len(), 1);
    assert!(plan.splits()[0].bucket_path().ends_with("/dt=2026-07-22"));
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_managed_format_scan_treats_registered_missing_directory_as_empty() {
    let tmp = tempfile::tempdir().unwrap();
    let table_path = format!("file://{}", tmp.path().display());

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = format_table_schema(&[]);
    let identifier = Identifier::new("default", "managed_missing_directory");
    add_internal_table_with_schema(
        &ctx.server,
        "managed_missing_directory",
        schema,
        &table_path,
    );
    ctx.server.set_table_partitions(
        "default",
        "managed_missing_directory",
        vec![HashMap::from([(
            "dt".to_string(),
            "2026-07-22".to_string(),
        )])],
    );

    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();

    assert!(plan.splits().is_empty());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_managed_format_scan_propagates_partition_listing_error() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(tmp.path().join("dt=2026-07-22")).unwrap();
    std::fs::write(
        tmp.path().join("dt=2026-07-22").join("part-0.parquet"),
        b"data",
    )
    .unwrap();
    let table_path = format!("file://{}", tmp.path().display());

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = format_table_schema(&[]);
    let identifier = Identifier::new("default", "managed_scan_error");
    add_internal_table_with_schema(&ctx.server, "managed_scan_error", schema, &table_path);
    ctx.server
        .set_list_partitions_error_status(Some(StatusCode::NOT_IMPLEMENTED));

    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    let error = table
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .unwrap_err();

    // The directory is not read in place of the registrations the catalog could not list.
    assert!(matches!(
        error,
        paimon::Error::RestApi {
            source: paimon::api::RestError::NotImplemented { .. }
        }
    ));
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_managed_format_scan_reports_table_for_malformed_partition_metadata() {
    let tmp = tempfile::tempdir().unwrap();
    let table_path = format!("file://{}", tmp.path().display());

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = format_table_schema(&[]);
    let identifier = Identifier::new("default", "managed_corrupt_metadata");
    add_internal_table_with_schema(&ctx.server, "managed_corrupt_metadata", schema, &table_path);
    ctx.server.set_table_partitions(
        "default",
        "managed_corrupt_metadata",
        vec![HashMap::from([
            ("dt".to_string(), "2026-07-22".to_string()),
            ("unexpected".to_string(), "value".to_string()),
        ])],
    );

    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    let error = table
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .unwrap_err();

    match error {
        paimon::Error::DataInvalid {
            message,
            source: Some(source),
        } => {
            assert!(message.contains("invalid partition metadata"));
            assert!(message.contains("default.managed_corrupt_metadata"));
            let cause = source.to_string();
            assert!(cause.contains("unexpected"), "unexpected cause: {cause}");
            assert!(cause.contains("dt"), "unexpected cause: {cause}");
        }
        other => panic!("expected invalid partition metadata, got: {other}"),
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_rest_catalog_prunes_format_table_partition_filter() {
    use parquet::arrow::ArrowWriter;
    use std::fs::{create_dir_all, File};

    let tmp = tempfile::tempdir().unwrap();
    let format_path = format!("file://{}", tmp.path().display());
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int64, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    for (dt, id, name) in [("2024-01-01", 1_i64, "alice"), ("2024-01-02", 2_i64, "bob")] {
        let dir = tmp.path().join(format!("dt={dt}"));
        create_dir_all(&dir).unwrap();
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(StringArray::from(vec![name])),
            ],
        )
        .unwrap();
        let file = File::create(dir.join("part-0.parquet")).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = Schema::builder()
        .column("dt", DataType::VarChar(VarCharType::new(32).unwrap()))
        .column("id", DataType::BigInt(BigIntType::new()))
        .column("name", DataType::VarChar(VarCharType::new(255).unwrap()))
        .partition_keys(["dt"])
        .option("type", "format-table")
        .option("file.format", "parquet")
        .build()
        .unwrap();
    let identifier = Identifier::new("default", "format_partitioned_users");
    ctx.server
        .add_table_with_schema("default", "format_partitioned_users", schema, &format_path);

    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    let predicate = PredicateBuilder::new(table.schema().fields())
        .equal("dt", Datum::String("2024-01-02".to_string()))
        .unwrap();
    let mut read_builder = table.new_read_builder();
    read_builder.with_filter(predicate);
    let plan = read_builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.splits().len(), 1);
    assert!(plan.splits()[0].bucket_path().contains("dt=2024-01-02"));

    let read = read_builder.new_read().unwrap();
    let batches = read
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    let dts = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let ids = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(dts.value(0), "2024-01-02");
    assert_eq!(ids.value(0), 2);

    let missing_predicate = PredicateBuilder::new(table.schema().fields())
        .equal("dt", Datum::String("2024-01-03".to_string()))
        .unwrap();
    let mut read_builder = table.new_read_builder();
    read_builder.with_filter(missing_predicate);
    let plan = read_builder.new_scan().plan().await.unwrap();
    assert!(plan.splits().is_empty());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_rest_catalog_reads_format_table_value_only_partition_path() {
    use parquet::arrow::ArrowWriter;
    use std::fs::{create_dir_all, File};

    let tmp = tempfile::tempdir().unwrap();
    let format_path = format!("file://{}", tmp.path().display());
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int64, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    for (dt, id, name) in [("2024-01-01", 1_i64, "alice"), ("2024-01-02", 2_i64, "bob")] {
        let dir = tmp.path().join(dt);
        create_dir_all(&dir).unwrap();
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(StringArray::from(vec![name])),
            ],
        )
        .unwrap();
        let file = File::create(dir.join("part-0.parquet")).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = Schema::builder()
        .column("dt", DataType::VarChar(VarCharType::new(32).unwrap()))
        .column("id", DataType::BigInt(BigIntType::new()))
        .column("name", DataType::VarChar(VarCharType::new(255).unwrap()))
        .partition_keys(["dt"])
        .option("type", "format-table")
        .option("file.format", "parquet")
        .option("format-table.partition-path-only-value", "true")
        .build()
        .unwrap();
    let identifier = Identifier::new("default", "format_value_only_partitioned_users");
    ctx.server.add_table_with_schema(
        "default",
        "format_value_only_partitioned_users",
        schema,
        &format_path,
    );

    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    let predicate = PredicateBuilder::new(table.schema().fields())
        .equal("dt", Datum::String("2024-01-02".to_string()))
        .unwrap();
    let mut read_builder = table.new_read_builder();
    read_builder.with_filter(predicate);
    let plan = read_builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.splits().len(), 1);
    assert!(plan.splits()[0].bucket_path().ends_with("/2024-01-02"));

    let read = read_builder.new_read().unwrap();
    let batches = read
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let dts = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(dts.value(0), "2024-01-02");
}

#[tokio::test]
async fn test_catalog_get_table_not_found() {
    let ctx = setup_catalog(vec!["default"]).await;

    let identifier = Identifier::new("default", "non_existent");
    let result = ctx.catalog.get_table(&identifier).await;
    assert!(result.is_err(), "getting non-existent table should fail");
}

/// When no data token is vended (`data_token_enabled=false` or external
/// table), `get_table` must propagate catalog options to FileIO so an
/// OSS-pathed table picks up `fs.oss.*` keys. Java parity:
/// `RESTCatalog.fileIOFromOptions`.
#[tokio::test]
async fn test_catalog_get_table_propagates_oss_options_in_else_branch() {
    let prefix = "mock-test";
    let mut defaults = HashMap::new();
    defaults.insert("prefix".to_string(), prefix.to_string());
    let config = ConfigResponse::new(defaults);

    let server = start_mock_server(
        "test_warehouse".to_string(),
        "/tmp/test_warehouse".to_string(),
        config,
        vec!["default".to_string()],
    )
    .await;

    let url = server.url().expect("Failed to get server URL");
    let mut options = Options::new();
    options.set("uri", &url);
    options.set("warehouse", "test_warehouse");
    options.set("token.provider", "bear");
    options.set("token", "test_token");
    options.set("fs.oss.endpoint", "https://oss-cn-shanghai.aliyuncs.com");
    options.set("fs.oss.accessKeyId", "test-ak");
    options.set("fs.oss.accessKeySecret", "test-sk");

    let catalog = RESTCatalog::new(options, true)
        .await
        .expect("create catalog");

    let schema = test_schema();
    server.add_table_with_schema(
        "default",
        "oss_table",
        schema,
        "oss://test-bucket/warehouse/default.db/oss_table",
    );

    let identifier = Identifier::new("default", "oss_table");
    let result = catalog.get_table(&identifier).await;
    assert!(
        result.is_ok(),
        "expected get_table to succeed when fs.oss.* keys are present in catalog options; \
         got {result:?}"
    );
}

#[tokio::test]
async fn test_catalog_create_table() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "new_table");
    ctx.catalog
        .create_table(&identifier, test_schema(), false)
        .await
        .unwrap();
    for result in [
        ctx.catalog
            .create_table(&identifier, test_schema(), false)
            .await,
        ctx.catalog
            .create_table_exclusive(&identifier, test_schema())
            .await
            .map(|_| ()),
    ] {
        assert!(matches!(
            result,
            Err(paimon::Error::TableAlreadyExist { full_name }) if full_name == identifier.full_name()
        ));
    }
    ctx.catalog
        .create_table(&identifier, test_schema(), true)
        .await
        .unwrap();
    assert_eq!(
        ctx.catalog.list_tables("default").await.unwrap(),
        ["new_table"]
    );
    let missing = Identifier::new("missing_db", "new_table");
    assert!(matches!(
        ctx.catalog.create_table_exclusive(&missing, test_schema()).await,
        Err(paimon::Error::DatabaseNotExist { database }) if database == missing.database()
    ));
}

#[tokio::test]
async fn rest_ctas_validates_target_lookup_and_creation() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::extract::Path;
    use axum::http::Method;
    use axum::response::{IntoResponse, Redirect};
    use axum::routing::{any, get, post};
    use axum::{Json, Router};
    use paimon::api::CreateTableRequest;
    use serde_json::json;

    let followed = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/v1/config",
            get(|| async { Json(ConfigResponse::new(HashMap::new())) }),
        )
        .route(
            "/v1/databases/default/tables",
            post(|Json(request): Json<CreateTableRequest>| async move {
                match request.identifier.object() {
                    "see_other" => Redirect::to("/result").into_response(),
                    "different_conflict" => (
                        StatusCode::CONFLICT,
                        Json(json!({"resourceType": "TABLE", "resourceName": "other", "code": 409})),
                    ).into_response(),
                    other => panic!("unexpected ordinary create target {other}"),
                }
            }),
        )
        .route(
            "/v1/databases/default/exclusive-tables",
            post(|Json(request): Json<CreateTableRequest>| async move {
                let conflict = |resource_name: &str| {
                    (
                        StatusCode::CONFLICT,
                        Json(json!({
                            "resourceType": "TABLE",
                            "resourceName": resource_name,
                            "code": 409,
                            "message": "Already exists",
                        })),
                    )
                        .into_response()
                };
                match request.identifier.object() {
                    "created" => (StatusCode::CREATED, Json(json!({
                        "id": "created-id", "database": "default", "name": "created",
                        "path": "memory:/created", "isExternal": false, "schemaId": 0, "schema": request.schema,
                    }))).into_response(),
                    "created_as_format" => {
                        let mut schema = serde_json::to_value(request.schema).unwrap();
                        schema["options"]["type"] = json!("format-table");
                        (StatusCode::CREATED, Json(json!({
                            "id": "format-id", "database": "default", "name": "created_as_format",
                            "path": "memory:/format", "isExternal": false, "schemaId": 0, "schema": schema,
                        }))).into_response()
                    }
                    "created_invalid_body" => (StatusCode::OK, "Created").into_response(),
                    "created_without_body" => StatusCode::NO_CONTENT.into_response(),
                    "legacy_only" => StatusCode::NOT_FOUND.into_response(),
                    "method_unsupported" => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                    "bare_conflict" => StatusCode::CONFLICT.into_response(),
                    "qualified_conflict" => conflict("DEFAULT.Qualified_Conflict"),
                    "different_conflict" => conflict("other"),
                    "see_other" => Redirect::to("/result").into_response(),
                    "temporary_redirect" => Redirect::temporary("/result").into_response(),
                    "accepted" => (StatusCode::ACCEPTED, Json(json!(null))).into_response(),
                    "multi_status" => StatusCode::MULTI_STATUS.into_response(),
                    "unavailable" => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({"resourceType": "TABLE", "code": 409, "message": "Already exists"})),
                    )
                        .into_response(),
                    other => panic!("unexpected create target {other}"),
                }
            }),
        )
        .route(
            "/v1/databases/default/tables/:table",
            get(|Path(table): Path<String>| async move {
                let lookup_error = |status, resource_name: Option<&str>| {
                    (
                        status,
                        Json(json!({
                            "resourceType": "TABLE",
                            "resourceName": resource_name,
                            "code": 404,
                            "message": "Table lookup failed",
                        })),
                    )
                        .into_response()
                };
                let metadata = match table.as_str() {
                    "canonical.name" => json!({"database": "DEFAULT", "name": "Canonical.Name"}),
                    "different_table" => json!({"database": "default", "name": "other"}),
                    "missing_name" => json!({}),
                    "bare_missing" => return StatusCode::NOT_FOUND.into_response(),
                    "missing" => return lookup_error(StatusCode::NOT_FOUND, None),
                    "named_missing" => {
                        return lookup_error(StatusCode::NOT_FOUND, Some("DEFAULT.Named_Missing"));
                    }
                    "different_missing" => return lookup_error(StatusCode::NOT_FOUND, Some("other")),
                    "redirected_missing" => return Redirect::temporary("/missing").into_response(),
                    "denied" => return lookup_error(StatusCode::FORBIDDEN, None),
                    other => panic!("unexpected lookup target {other}"),
                };
                Json(metadata).into_response()
            }),
        )
        .route("/missing", get(|| async { StatusCode::NOT_FOUND }))
        .route(
            "/result",
            any({
                let followed = followed.clone();
                move |method: Method| async move {
                    followed.fetch_add(1, Ordering::SeqCst);
                    if method == Method::GET {
                        Json(json!(null)).into_response()
                    } else {
                        StatusCode::CONFLICT.into_response()
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut options = Options::new();
    options.set(
        CatalogOptions::URI,
        format!("http://{}", listener.local_addr().unwrap()),
    );
    options.set(CatalogOptions::WAREHOUSE, "test_warehouse");
    options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
    options.set(CatalogOptions::TOKEN, "test_token");
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let catalog = RESTCatalog::new(options, true).await.unwrap();
    for (identifier, field) in [
        (Identifier::new("default", "."), "table"),
        (Identifier::new("default", ".."), "table"),
        (Identifier::new(".", "created"), "database"),
        (Identifier::new("..", "created"), "database"),
    ] {
        let expected = format!("{field} name must not be a dot path segment");
        for result in [
            catalog.check_table_exists(&identifier).await,
            catalog
                .create_table_exclusive(&identifier, test_schema())
                .await
                .map(|_| ()),
        ] {
            let error = result.unwrap_err();
            assert!(
                matches!(&error, paimon::Error::ConfigInvalid { message } if *message == expected),
                "{}: {error}",
                identifier.full_name()
            );
        }
    }
    catalog
        .check_table_exists(&Identifier::new("default", "canonical.name"))
        .await
        .unwrap();
    for (table, expected) in [
        ("different_table", "does not match requested identifier"),
        ("missing_name", "missing name"),
    ] {
        let error = catalog
            .check_table_exists(&Identifier::new("default", table))
            .await
            .unwrap_err();
        assert!(
            matches!(error, paimon::Error::DataInvalid { ref message, .. }
                if message.contains(expected)),
            "{table}: {error}"
        );
    }
    for table in ["bare_missing", "missing", "named_missing"] {
        let identifier = Identifier::new("default", table);
        assert!(matches!(
            catalog.check_table_exists(&identifier).await,
            Err(paimon::Error::TableNotExist { full_name }) if full_name == identifier.full_name()
        ));
    }
    let error = catalog
        .check_table_exists(&Identifier::new("default", "different_missing"))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, paimon::Error::RestApi {
            source: paimon::api::RestError::NoSuchResource { resource_name: Some(name), .. }
        } if name == "other"),
        "{error}"
    );
    let error = catalog
        .check_table_exists(&Identifier::new("default", "redirected_missing"))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, paimon::Error::UnexpectedError { message, .. }
            if message.contains("HTTP 404 from a different URL")),
        "{error}"
    );
    let error = catalog
        .check_table_exists(&Identifier::new("default", "denied"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            paimon::Error::RestApi {
                source: paimon::api::rest_error::RestError::Forbidden { .. },
            }
        ),
        "{error}"
    );
    let created = tokio::time::timeout(
        Duration::from_secs(5),
        catalog.create_table_exclusive(&Identifier::new("default", "created"), test_schema()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(created.creation_uuid(), Some("created-id"));
    let mut format_schema = serde_json::to_value(test_schema()).unwrap();
    format_schema["options"]["type"] = json!("format-table");
    let error = catalog
        .create_table_exclusive(
            &Identifier::new("default", "reject_before_request"),
            serde_json::from_value(format_schema).unwrap(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, paimon::Error::Unsupported { ref message }
        if message.contains("requires a native Paimon table")));
    let error = catalog
        .create_table_exclusive(
            &Identifier::new("default", "created_as_format"),
            test_schema(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, paimon::Error::DataInvalid { ref message, .. }
        if message.contains("managed native Paimon table") && message.contains("may have been created"))
    );
    let error = catalog
        .create_table_exclusive(
            &Identifier::new("default", "created_invalid_body"),
            test_schema(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, paimon::Error::UnexpectedError { .. }));
    for table in ["legacy_only", "method_unsupported"] {
        let error = catalog
            .create_table_exclusive(&Identifier::new("default", table), test_schema())
            .await
            .unwrap_err();
        assert!(
            matches!(error, paimon::Error::Unsupported { ref message }
                if message.contains("exclusive table creation")),
            "{table}: {error}"
        );
    }
    for table in ["bare_conflict", "qualified_conflict"] {
        let identifier = Identifier::new("default", table);
        assert!(matches!(
            catalog.create_table_exclusive(&identifier, test_schema()).await,
            Err(paimon::Error::TableAlreadyExist { full_name }) if full_name == identifier.full_name()
        ));
    }
    let identifier = Identifier::new("default", "different_conflict");
    for result in [
        catalog
            .create_table_exclusive(&identifier, test_schema())
            .await
            .map(|_| ()),
        catalog.create_table(&identifier, test_schema(), true).await,
    ] {
        let error = result.unwrap_err();
        assert!(
            matches!(&error, paimon::Error::RestApi {
                source: paimon::api::RestError::AlreadyExists { resource_name: Some(name), .. }
            } if name == "other"),
            "{error}"
        );
    }
    for (table, status) in [
        ("see_other", 303),
        ("temporary_redirect", 307),
        ("accepted", 202),
        ("multi_status", 207),
        ("created_without_body", 204),
        ("unavailable", 503),
    ] {
        let result = catalog
            .create_table_exclusive(&Identifier::new("default", table), test_schema())
            .await;
        let error = result.expect_err(table);
        assert!(
            matches!(error, paimon::Error::UnexpectedError { ref message, .. }
                if message.contains(&format!("HTTP {status}")) && message.contains("outcome is unknown")),
            "{table}: {error}"
        );
    }
    assert_eq!(followed.load(Ordering::SeqCst), 0);
    catalog
        .create_table(
            &Identifier::new("default", "see_other"),
            test_schema(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(followed.load(Ordering::SeqCst), 1);
    server.abort();
}

#[tokio::test]
async fn test_catalog_create_table_ignore_if_exists() {
    let ctx = setup_catalog(vec!["default"]).await;
    let generated: Schema =
        serde_json::from_str(include_str!("fixtures/generated_column_schema.json")).unwrap();
    let id = Identifier::new("default", "existing_table");
    for ignore_if_exists in [false, true] {
        assert!(matches!(
            ctx.catalog.create_table(&id, generated.clone(), ignore_if_exists).await,
            Err(paimon::Error::Unsupported { message }) if message.contains("event_year")
        ));
    }
    assert!(ctx.catalog.list_tables("default").await.unwrap().is_empty());
    ctx.server.add_table("default", "existing_table");
    for schema in [test_schema(), generated.clone()] {
        ctx.catalog.create_table(&id, schema, true).await.unwrap();
    }
    ctx.server
        .add_no_permission_table("default", "existing_table");
    assert!(matches!(
        ctx.catalog.create_table(&id, generated, true).await,
        Err(paimon::Error::RestApi {
            source: paimon::api::RestError::Forbidden { .. }
        })
    ));
}

#[tokio::test]
async fn test_catalog_drop_table() {
    let ctx = setup_catalog(vec!["default"]).await;

    // Add a table
    ctx.server.add_table("default", "table_to_drop");

    let identifier = Identifier::new("default", "table_to_drop");

    // Drop table
    let result = ctx.catalog.drop_table(&identifier, false).await;
    assert!(result.is_ok(), "failed to drop table: {result:?}");

    // Verify table is gone
    let tables = ctx.catalog.list_tables("default").await.unwrap();
    assert!(!tables.contains(&"table_to_drop".to_string()));
}

#[tokio::test]
async fn test_catalog_drop_table_not_found() {
    let ctx = setup_catalog(vec!["default"]).await;

    let identifier = Identifier::new("default", "non_existent");

    // Drop with ignore_if_not_exists=false should fail
    let result = ctx.catalog.drop_table(&identifier, false).await;
    assert!(
        result.is_err(),
        "dropping non-existent table should fail when ignore_if_not_exists=false"
    );
}

#[tokio::test]
async fn test_catalog_drop_table_ignore_if_not_exists() {
    let ctx = setup_catalog(vec!["default"]).await;

    let identifier = Identifier::new("default", "non_existent");

    // Drop with ignore_if_not_exists=true should succeed
    let result = ctx.catalog.drop_table(&identifier, true).await;
    assert!(
        result.is_ok(),
        "dropping non-existent table should succeed when ignore_if_not_exists=true"
    );
}

// ==================== Rename Table Tests ====================

#[tokio::test]
async fn test_catalog_rename_table() {
    let ctx = setup_catalog(vec!["default"]).await;

    // Add a table
    ctx.server.add_table("default", "old_table");

    let from = Identifier::new("default", "old_table");
    let to = Identifier::new("default", "new_table");

    // Rename table
    let result = ctx.catalog.rename_table(&from, &to, false).await;
    assert!(result.is_ok(), "failed to rename table: {result:?}");

    // Verify old table is gone and new table exists
    let tables = ctx.catalog.list_tables("default").await.unwrap();
    assert!(!tables.contains(&"old_table".to_string()));
    assert!(tables.contains(&"new_table".to_string()));
}

#[tokio::test]
async fn test_catalog_rename_table_not_found() {
    let ctx = setup_catalog(vec!["default"]).await;

    let from = Identifier::new("default", "non_existent");
    let to = Identifier::new("default", "new_name");

    // Rename with ignore_if_not_exists=false should fail
    let result = ctx.catalog.rename_table(&from, &to, false).await;
    assert!(
        result.is_err(),
        "renaming non-existent table should fail when ignore_if_not_exists=false"
    );
}

#[tokio::test]
async fn test_catalog_rename_table_ignore_if_not_exists() {
    let ctx = setup_catalog(vec!["default"]).await;

    let from = Identifier::new("default", "non_existent");
    let to = Identifier::new("default", "new_name");

    // Rename with ignore_if_not_exists=true should succeed
    let result = ctx.catalog.rename_table(&from, &to, true).await;
    assert!(
        result.is_ok(),
        "renaming non-existent table should succeed when ignore_if_not_exists=true"
    );
}

// ==================== Alter Table Tests ====================

#[tokio::test]
async fn test_catalog_alter_table() {
    let ctx = setup_catalog(vec!["default"]).await;

    let identifier = Identifier::new("default", "some_table");
    ctx.catalog
        .create_table(&identifier, test_schema(), false)
        .await
        .unwrap();

    // alter_table on an existing table succeeds (client builds the request and
    // POSTs it; the mock accepts it).
    let changes = vec![SchemaChange::update_column_comment(
        "id".to_string(),
        "the id".to_string(),
    )];
    let result = ctx.catalog.alter_table(&identifier, changes, false).await;
    assert!(result.is_ok(), "alter_table should succeed: {result:?}");

    // alter_table on a missing table: error, unless ignore_if_not_exists.
    let missing = Identifier::new("default", "ghost");
    assert!(ctx
        .catalog
        .alter_table(&missing, vec![], false)
        .await
        .is_err());
    ctx.catalog
        .alter_table(&missing, vec![], true)
        .await
        .unwrap();
}

#[tokio::test]
async fn test_catalog_create_tag_with_retention() {
    let ctx = setup_catalog(vec!["default"]).await;
    ctx.server.add_table("default", "managed_table");
    let identifier = Identifier::new("default", "managed_table");
    let catalog: &dyn Catalog = &ctx.catalog;
    for (name, snapshot_id, retention) in [
        ("explicit", Some(1), Some("1d")),
        ("latest", None, Some(" 12 HOURS ")),
        ("micro", Some(1), Some("500micro")),
        ("plain", None, None),
    ] {
        catalog
            .create_tag_with_retention(&identifier, name, snapshot_id, retention, false)
            .await
            .unwrap();
        let tag = catalog.get_tag(&identifier, name).await.unwrap();
        assert_eq!(tag.snapshot.id(), 1);
        assert_eq!(tag.tag_time_retained.as_deref(), retention);
    }

    assert!(matches!(
        catalog
            .create_tag_with_retention(&identifier, "explicit", Some(1), Some("12h"), false)
            .await,
        Err(paimon::Error::TagAlreadyExist { .. })
    ));
    catalog
        .create_tag_with_retention(&identifier, "explicit", Some(1), Some("12h"), true)
        .await
        .unwrap();
    catalog
        .create_tag(&identifier, "explicit", Some(1), true)
        .await
        .unwrap();
    assert_eq!(
        catalog
            .get_tag(&identifier, "explicit")
            .await
            .unwrap()
            .tag_time_retained
            .as_deref(),
        Some("1d")
    );
    assert!(matches!(
        catalog
            .create_tag_with_retention(&identifier, "missing", Some(2), Some("1d"), false)
            .await,
        Err(paimon::Error::SnapshotNotExist { snapshot_id: 2 })
    ));
    assert!(matches!(
        catalog
            .create_tag_with_retention(
                &Identifier::new("default", "missing"),
                "tag",
                None,
                Some("1d"),
                false
            )
            .await,
        Err(paimon::Error::TableNotExist { .. })
    ));
}

#[tokio::test]
async fn test_catalog_tag_lifecycle() {
    let ctx = setup_catalog(vec!["default"]).await;
    ctx.server.add_table("default", "managed_table");
    let identifier = Identifier::new("default", "managed_table");

    ctx.catalog
        .create_tag(&identifier, "release-1", Some(1), false)
        .await
        .unwrap();
    let tag = ctx.catalog.get_tag(&identifier, "release-1").await.unwrap();
    assert_eq!(tag.tag_name, "release-1");
    assert_eq!(tag.snapshot.id(), 1);

    assert!(matches!(
        ctx.catalog
            .create_tag(&identifier, "release-1", Some(1), false)
            .await,
        Err(paimon::Error::TagAlreadyExist { .. })
    ));
    ctx.catalog
        .create_tag(&identifier, "release-1", Some(1), true)
        .await
        .unwrap();
    assert!(matches!(
        ctx.catalog
            .create_tag(&identifier, "missing", Some(2), false)
            .await,
        Err(paimon::Error::SnapshotNotExist { snapshot_id: 2 })
    ));

    ctx.catalog
        .delete_tag(&identifier, "release-1", false)
        .await
        .unwrap();
    assert!(matches!(
        ctx.catalog.get_tag(&identifier, "release-1").await,
        Err(paimon::Error::TagNotExist { .. })
    ));
    assert!(matches!(
        ctx.catalog
            .delete_tag(&identifier, "release-1", false)
            .await,
        Err(paimon::Error::TagNotExist { .. })
    ));
    ctx.catalog
        .delete_tag(&identifier, "release-1", true)
        .await
        .unwrap();
}

// ==================== Multiple Databases Tests ====================

#[tokio::test]
async fn test_catalog_multiple_databases_with_tables() {
    let ctx = setup_catalog(vec!["db1", "db2"]).await;

    // Add tables to different databases
    ctx.server.add_table("db1", "table1_db1");
    ctx.server.add_table("db1", "table2_db1");
    ctx.server.add_table("db2", "table1_db2");

    // Verify db1 tables
    let tables_db1 = ctx.catalog.list_tables("db1").await.unwrap();
    assert_eq!(tables_db1.len(), 2);
    assert!(tables_db1.contains(&"table1_db1".to_string()));
    assert!(tables_db1.contains(&"table2_db1".to_string()));

    // Verify db2 tables
    let tables_db2 = ctx.catalog.list_tables("db2").await.unwrap();
    assert_eq!(tables_db2.len(), 1);
    assert!(tables_db2.contains(&"table1_db2".to_string()));
}

#[tokio::test]
async fn test_catalog_get_view() {
    let ctx = setup_catalog(vec!["default"]).await;
    let schema: ViewSchema = serde_json::from_value(serde_json::json!({
        "fields": [{"id": 0, "name": "id", "type": "INT"}],
        "query": "SELECT id FROM source",
        "dialects": {"datafusion": "SELECT id FROM source WHERE id > 0"},
        "comment": null,
        "options": {}
    }))
    .unwrap();
    ctx.server.add_view("default", "active_ids", schema);

    let view = ctx
        .catalog
        .get_view(&Identifier::new("default", "active_ids"))
        .await
        .unwrap();

    assert_eq!(view.full_name(), "default.active_ids");
    assert_eq!(
        view.query_for("datafusion"),
        "SELECT id FROM source WHERE id > 0"
    );
}

#[tokio::test]
async fn test_catalog_create_view() {
    let ctx = setup_catalog(vec!["default"]).await;
    let schema = ViewSchema::new(
        serde_json::from_value(serde_json::json!([
            {"id": 0, "name": "id", "type": "INT"}
        ]))
        .unwrap(),
        "SELECT id FROM source".to_string(),
        HashMap::from([(
            "datafusion".to_string(),
            "SELECT id FROM source".to_string(),
        )]),
        None,
        HashMap::new(),
    );
    let identifier = Identifier::new("default", "active_ids");

    ctx.catalog
        .create_view(&identifier, schema, false)
        .await
        .unwrap();

    let view = ctx.catalog.get_view(&identifier).await.unwrap();
    assert_eq!(view.query_for("datafusion"), "SELECT id FROM source");
}

#[tokio::test]
async fn test_catalog_drop_view() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "active_ids");
    ctx.catalog
        .create_view(
            &identifier,
            ViewSchema::new(
                Vec::new(),
                "SELECT 1".to_string(),
                HashMap::new(),
                None,
                HashMap::new(),
            ),
            false,
        )
        .await
        .unwrap();

    ctx.catalog.drop_view(&identifier, false).await.unwrap();

    assert!(ctx.catalog.list_views("default").await.unwrap().is_empty());
    assert!(matches!(
        ctx.catalog.get_view(&identifier).await.unwrap_err(),
        paimon::Error::ViewNotExist { full_name } if full_name == "default.active_ids"
    ));
}

#[tokio::test]
async fn test_catalog_drop_missing_view_honors_ignore_if_not_exists() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "missing");

    assert!(matches!(
        ctx.catalog.drop_view(&identifier, false).await.unwrap_err(),
        paimon::Error::ViewNotExist { full_name } if full_name == "default.missing"
    ));
    ctx.catalog.drop_view(&identifier, true).await.unwrap();
}

#[tokio::test]
async fn test_catalog_drop_view_if_exists_does_not_hide_other_errors() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "active_ids");

    ctx.server
        .set_drop_view_error_status(Some(StatusCode::FORBIDDEN));
    assert!(matches!(
        ctx.catalog.drop_view(&identifier, true).await.unwrap_err(),
        paimon::Error::RestApi {
            source: paimon::api::RestError::Forbidden { .. }
        }
    ));

    ctx.server
        .set_drop_view_error_status(Some(StatusCode::INTERNAL_SERVER_ERROR));
    assert!(matches!(
        ctx.catalog.drop_view(&identifier, true).await.unwrap_err(),
        paimon::Error::RestApi {
            source: paimon::api::RestError::ServiceFailure { .. }
        }
    ));
}

#[tokio::test]
async fn test_catalog_create_view_missing_database() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("missing_db", "active_ids");
    let schema = ViewSchema::new(
        Vec::new(),
        "SELECT 1".to_string(),
        HashMap::new(),
        None,
        HashMap::new(),
    );

    let error = ctx
        .catalog
        .create_view(&identifier, schema, false)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::DatabaseNotExist { database } if database == "missing_db"
    ));
}

#[tokio::test]
async fn test_catalog_create_view_already_exists() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "active_ids");
    let schema = ViewSchema::new(
        Vec::new(),
        "SELECT 1".to_string(),
        HashMap::new(),
        None,
        HashMap::new(),
    );
    ctx.catalog
        .create_view(&identifier, schema.clone(), false)
        .await
        .unwrap();

    let error = ctx
        .catalog
        .create_view(&identifier, schema, false)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::ViewAlreadyExist { full_name } if full_name == "default.active_ids"
    ));
}

#[tokio::test]
async fn test_catalog_create_view_ignore_if_exists() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "active_ids");
    let schema = ViewSchema::new(
        Vec::new(),
        "SELECT 1".to_string(),
        HashMap::new(),
        None,
        HashMap::new(),
    );
    ctx.catalog
        .create_view(&identifier, schema.clone(), false)
        .await
        .unwrap();

    ctx.catalog
        .create_view(&identifier, schema, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn test_catalog_list_views() {
    let ctx = setup_catalog(vec!["default"]).await;
    let schema: ViewSchema = serde_json::from_value(serde_json::json!({
        "fields": [{"id": 0, "name": "id", "type": "INT"}],
        "query": "SELECT 1 AS id",
        "dialects": {},
        "comment": null,
        "options": {}
    }))
    .unwrap();
    ctx.server.add_view("default", "v2", schema.clone());
    ctx.server.add_view("default", "v1", schema);

    assert_eq!(
        ctx.catalog.list_views("default").await.unwrap(),
        vec!["v1", "v2"]
    );
}

#[tokio::test]
async fn test_catalog_get_function() {
    let ctx = setup_catalog(vec!["default"]).await;
    let input_params: Vec<DataField> = serde_json::from_value(serde_json::json!([
        {"id": 0, "name": "x", "type": "INT"}
    ]))
    .unwrap();
    let return_params: Vec<DataField> = serde_json::from_value(serde_json::json!([
        {"id": 0, "name": "result", "type": "INT"}
    ]))
    .unwrap();
    ctx.server.add_function(Function::new(
        Identifier::new("default", "plus_one"),
        Some(input_params),
        Some(return_params),
        true,
        HashMap::from([(
            "datafusion".to_string(),
            FunctionDefinition::Sql {
                definition: "x + 1".to_string(),
            },
        )]),
        None,
        HashMap::new(),
    ));

    let function = ctx
        .catalog
        .get_function(&Identifier::new("default", "plus_one"))
        .await
        .unwrap();

    assert_eq!(function.full_name(), "default.plus_one");
    assert_eq!(
        function
            .definition("datafusion")
            .and_then(FunctionDefinition::sql),
        Some("x + 1")
    );
}

#[tokio::test]
async fn test_catalog_create_function() {
    let ctx = setup_catalog(vec!["default"]).await;
    let function = Function::new(
        Identifier::new("default", "plus_one"),
        Some(
            serde_json::from_value(serde_json::json!([
                {"id": 0, "name": "x", "type": "BIGINT"}
            ]))
            .unwrap(),
        ),
        Some(
            serde_json::from_value(serde_json::json!([
                {"id": 0, "name": "result", "type": "BIGINT"}
            ]))
            .unwrap(),
        ),
        true,
        HashMap::from([(
            "datafusion".to_string(),
            FunctionDefinition::Sql {
                definition: "x + 1".to_string(),
            },
        )]),
        None,
        HashMap::new(),
    );

    ctx.catalog.create_function(&function, false).await.unwrap();

    let stored = ctx
        .catalog
        .get_function(function.identifier())
        .await
        .unwrap();
    assert_eq!(stored, function);
}

#[tokio::test]
async fn test_catalog_drop_function() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "answer");
    let function = Function::new(
        identifier.clone(),
        None,
        None,
        true,
        HashMap::new(),
        None,
        HashMap::new(),
    );
    ctx.catalog.create_function(&function, false).await.unwrap();

    ctx.catalog.drop_function(&identifier, false).await.unwrap();

    assert!(ctx
        .catalog
        .list_functions("default")
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        ctx.catalog.get_function(&identifier).await.unwrap_err(),
        paimon::Error::FunctionNotExist { full_name } if full_name == "default.answer"
    ));
    assert!(matches!(
        ctx.catalog.drop_function(&identifier, false).await.unwrap_err(),
        paimon::Error::FunctionNotExist { full_name } if full_name == "default.answer"
    ));
    ctx.catalog.drop_function(&identifier, true).await.unwrap();
}

#[tokio::test]
async fn test_catalog_drop_function_if_exists_preserves_other_errors() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "answer");
    for status in [
        StatusCode::FORBIDDEN,
        StatusCode::INTERNAL_SERVER_ERROR,
        StatusCode::NOT_IMPLEMENTED,
    ] {
        ctx.server.set_drop_function_error_status(Some(status));
        let error = ctx
            .catalog
            .drop_function(&identifier, true)
            .await
            .unwrap_err();
        match status {
            StatusCode::FORBIDDEN => assert!(matches!(
                error,
                paimon::Error::RestApi {
                    source: paimon::api::RestError::Forbidden { .. }
                }
            )),
            StatusCode::INTERNAL_SERVER_ERROR => assert!(matches!(
                error,
                paimon::Error::RestApi {
                    source: paimon::api::RestError::ServiceFailure { .. }
                }
            )),
            StatusCode::NOT_IMPLEMENTED => {
                assert!(matches!(error, paimon::Error::Unsupported { .. }))
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn test_catalog_create_function_already_exists() {
    let ctx = setup_catalog(vec!["default"]).await;
    let function = Function::new(
        Identifier::new("default", "answer"),
        Some(Vec::new()),
        Some(
            serde_json::from_value(serde_json::json!([
                {"id": 0, "name": "result", "type": "INT"}
            ]))
            .unwrap(),
        ),
        true,
        HashMap::from([(
            "datafusion".to_string(),
            FunctionDefinition::Sql {
                definition: "42".to_string(),
            },
        )]),
        None,
        HashMap::new(),
    );
    ctx.catalog.create_function(&function, false).await.unwrap();

    let error = ctx
        .catalog
        .create_function(&function, false)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::FunctionAlreadyExist { full_name }
            if full_name == "default.answer"
    ));
}

#[tokio::test]
async fn test_catalog_create_function_ignore_if_exists() {
    let ctx = setup_catalog(vec!["default"]).await;
    let function = Function::new(
        Identifier::new("default", "answer"),
        Some(Vec::new()),
        Some(Vec::new()),
        true,
        HashMap::new(),
        None,
        HashMap::new(),
    );
    ctx.catalog.create_function(&function, false).await.unwrap();

    ctx.catalog.create_function(&function, true).await.unwrap();
}

#[tokio::test]
async fn test_catalog_create_function_missing_database() {
    let ctx = setup_catalog(vec!["default"]).await;
    let function = Function::new(
        Identifier::new("missing_db", "answer"),
        Some(Vec::new()),
        Some(Vec::new()),
        true,
        HashMap::new(),
        None,
        HashMap::new(),
    );

    let error = ctx
        .catalog
        .create_function(&function, false)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::DatabaseNotExist { database } if database == "missing_db"
    ));
}

#[tokio::test]
async fn test_catalog_list_functions() {
    let ctx = setup_catalog(vec!["default"]).await;
    let return_params: Vec<DataField> = serde_json::from_value(serde_json::json!([
        {"id": 0, "name": "result", "type": "INT"}
    ]))
    .unwrap();
    for name in ["zeta", "alpha"] {
        ctx.server.add_function(Function::new(
            Identifier::new("default", name),
            Some(Vec::new()),
            Some(return_params.clone()),
            true,
            HashMap::from([(
                "datafusion".to_string(),
                FunctionDefinition::Sql {
                    definition: "1".to_string(),
                },
            )]),
            None,
            HashMap::new(),
        ));
    }

    assert_eq!(
        ctx.catalog.list_functions("default").await.unwrap(),
        vec!["alpha", "zeta"]
    );
}

#[tokio::test]
async fn test_catalog_get_missing_view_maps_error() {
    let ctx = setup_catalog(vec!["default"]).await;

    let error = ctx
        .catalog
        .get_view(&Identifier::new("default", "missing"))
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::ViewNotExist { full_name } if full_name == "default.missing"
    ));
}

#[tokio::test]
async fn test_catalog_get_missing_function_maps_error() {
    let ctx = setup_catalog(vec!["default"]).await;

    let error = ctx
        .catalog
        .get_function(&Identifier::new("default", "missing"))
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        paimon::Error::FunctionNotExist { full_name } if full_name == "default.missing"
    ));
}

#[tokio::test]
async fn test_catalog_maps_unsupported_view_and_function_endpoints() {
    let ctx = setup_catalog(vec!["default"]).await;
    ctx.server.set_view_function_endpoints_unsupported();

    assert!(matches!(
        ctx.catalog
            .create_view(
                &Identifier::new("default", "view"),
                ViewSchema::new(
                    Vec::new(),
                    "SELECT 1".to_string(),
                    HashMap::new(),
                    None,
                    HashMap::new(),
                ),
                false,
            )
            .await
            .unwrap_err(),
        paimon::Error::Unsupported { .. }
    ));
    assert!(matches!(
        ctx.catalog.list_views("default").await.unwrap_err(),
        paimon::Error::Unsupported { .. }
    ));
    assert!(matches!(
        ctx.catalog
            .get_view(&Identifier::new("default", "view"))
            .await
            .unwrap_err(),
        paimon::Error::Unsupported { .. }
    ));
    assert!(matches!(
        ctx.catalog
            .drop_view(&Identifier::new("default", "view"), true)
            .await
            .unwrap_err(),
        paimon::Error::Unsupported { .. }
    ));
    assert!(matches!(
        ctx.catalog.list_functions("default").await.unwrap_err(),
        paimon::Error::Unsupported { .. }
    ));
    assert!(matches!(
        ctx.catalog
            .create_function(
                &Function::new(
                    Identifier::new("default", "function"),
                    Some(Vec::new()),
                    Some(Vec::new()),
                    true,
                    HashMap::new(),
                    None,
                    HashMap::new(),
                ),
                false,
            )
            .await
            .unwrap_err(),
        paimon::Error::Unsupported { .. }
    ));
    assert!(matches!(
        ctx.catalog
            .get_function(&Identifier::new("default", "function"))
            .await
            .unwrap_err(),
        paimon::Error::Unsupported { .. }
    ));
}

#[tokio::test]
async fn test_load_table_returns_external_for_declared_type() {
    use paimon::catalog::LoadedTable;
    use paimon::spec::TableType;

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = Schema::builder()
        .column("id", DataType::BigInt(BigIntType::new()))
        .option("type", "iceberg-table")
        .build()
        .unwrap();
    ctx.server
        .add_table_with_schema("default", "ice_t", schema, "file:///unused");

    let identifier = Identifier::new("default", "ice_t");
    let routed = ctx.catalog.load_table(&identifier).await.unwrap();
    assert!(
        matches!(routed, LoadedTable::External(ref e) if e.declared() == TableType::IcebergTable),
        "{routed:?}"
    );
}

#[tokio::test]
async fn test_load_table_constructs_native_object_table() {
    use paimon::catalog::LoadedTable;

    let object_dir = tempfile::TempDir::new().unwrap();
    std::fs::write(object_dir.path().join("object.txt"), b"object").unwrap();
    let object_location = format!("file://{}", object_dir.path().display());

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = Schema::builder()
        .column("ignored", DataType::BigInt(BigIntType::new()))
        .option("type", "object-table")
        .build()
        .unwrap();
    ctx.server
        .add_table_with_schema("default", "objects", schema, &object_location);

    let loaded = ctx
        .catalog
        .load_table(&Identifier::new("default", "objects"))
        .await
        .unwrap();
    let LoadedTable::Object(table) = loaded else {
        panic!("expected a native object table, got {loaded:?}");
    };
    assert_eq!(table.location(), object_location);
    #[cfg(not(windows))]
    assert_eq!(
        table
            .list_objects()
            .await
            .unwrap()
            .iter()
            .map(|entry| entry.path())
            .collect::<Vec<_>>(),
        vec!["object.txt"]
    );
}

#[tokio::test]
async fn test_load_table_fails_closed_on_query_auth() {
    let ctx = setup_catalog(vec!["default"]).await;
    let schema = Schema::builder()
        .column("id", DataType::BigInt(BigIntType::new()))
        .option("type", "iceberg-table")
        .option("query-auth.enabled", "true")
        .build()
        .unwrap();
    ctx.server
        .add_table_with_schema("default", "authed_ice_t", schema, "file:///unused");

    let identifier = Identifier::new("default", "authed_ice_t");
    let err = ctx.catalog.load_table(&identifier).await.unwrap_err();
    assert!(
        matches!(err, paimon::Error::Unsupported { ref message } if message.contains("query-auth")),
        "{err:?}"
    );
}

#[tokio::test]
async fn test_load_table_constructs_paimon_for_undeclared_type() {
    use paimon::catalog::LoadedTable;

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = Schema::builder()
        .column("id", DataType::BigInt(BigIntType::new()))
        .build()
        .unwrap();
    ctx.server
        .add_table_with_schema("default", "plain_t", schema, "file:///unused");

    let identifier = Identifier::new("default", "plain_t");
    let routed = ctx.catalog.load_table(&identifier).await.unwrap();
    match routed {
        LoadedTable::Paimon(table) => {
            assert_eq!(table.identifier().full_name(), "default.plain_t");
        }
        other => panic!("expected a constructed Paimon table, got {other:?}"),
    }
}

#[tokio::test]
async fn test_get_table_fails_closed_on_iceberg_table() {
    let ctx = setup_catalog(vec!["default"]).await;
    let schema = Schema::builder()
        .column("id", DataType::BigInt(BigIntType::new()))
        .option("type", "iceberg-table")
        .build()
        .unwrap();
    ctx.server
        .add_table_with_schema("default", "raw_ice_t", schema, "file:///unused");

    let err = ctx
        .catalog
        .get_table(&Identifier::new("default", "raw_ice_t"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, paimon::Error::Unsupported { ref message }
            if message.contains("cannot be read as a Paimon table")),
        "{err:?}"
    );
}

#[tokio::test]
async fn test_load_table_parses_declared_type_case_insensitively() {
    use paimon::catalog::LoadedTable;
    use paimon::spec::TableType;

    let ctx = setup_catalog(vec!["default"]).await;
    let schema = Schema::builder()
        .column("id", DataType::BigInt(BigIntType::new()))
        .option("type", "ICEBERG-TABLE")
        .build()
        .unwrap();
    ctx.server
        .add_table_with_schema("default", "upper_ice_t", schema, "file:///unused");

    let routed = ctx
        .catalog
        .load_table(&Identifier::new("default", "upper_ice_t"))
        .await
        .unwrap();
    assert!(
        matches!(routed, LoadedTable::External(ref e) if e.declared() == TableType::IcebergTable),
        "{routed:?}"
    );
}

#[tokio::test]
async fn test_load_table_rejects_unknown_declared_type() {
    let ctx = setup_catalog(vec!["default"]).await;
    let valid = Schema::builder()
        .column("id", DataType::BigInt(BigIntType::new()))
        .build()
        .unwrap();
    let mut payload = serde_json::to_value(&valid).unwrap();
    payload["options"] = serde_json::json!({ "type": "delta-table" });
    let schema: Schema = serde_json::from_value(payload).unwrap();
    ctx.server
        .add_table_with_schema("default", "delta_t", schema, "file:///unused");

    let err = ctx
        .catalog
        .load_table(&Identifier::new("default", "delta_t"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, paimon::Error::Unsupported { ref message }
            if message.contains("unknown table type")),
        "{err:?}"
    );
}

// Skipped on Windows for the same opendal `fs` StripPrefixError as the
// blob-view regression above: it writes through FileSystemCatalog.
#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_unrestricted_user_can_read() {
    let tmp = tempfile::tempdir().unwrap();
    let warehouse = format!("file://{}", tmp.path().display());
    let mut fs_options = Options::new();
    fs_options.set(CatalogOptions::WAREHOUSE, &warehouse);
    let fs_catalog = FileSystemCatalog::new(fs_options).expect("create filesystem catalog");
    fs_catalog
        .create_database("default", true, HashMap::new())
        .await
        .unwrap();
    let identifier = Identifier::new("default", "guarded");
    let columns = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .build()
        .unwrap();
    fs_catalog
        .create_table(&identifier, columns, false)
        .await
        .unwrap();
    let plain = fs_catalog.get_table(&identifier).await.unwrap();
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int32,
            false,
        )])),
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    write_batch(&plain, batch, "query-auth-fixture").await;

    let ctx = setup_catalog(vec!["default"]).await;
    let guarded_schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .option("query-auth.enabled", "true")
        .build()
        .unwrap();
    ctx.server
        .add_table_with_schema("default", "guarded", guarded_schema, plain.location());

    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    let read_builder = table.new_read_builder();
    let plan = read_builder.new_scan().plan().await.unwrap();
    assert!(
        !plan.splits().is_empty(),
        "the fixture must produce a split, or the read below proves nothing"
    );

    let batches = read_builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .expect("an unrestricted user must be allowed to read")
        .try_collect::<Vec<_>>()
        .await
        .expect("and the rows must decode");
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        3,
        "every written row must come back"
    );
}

#[cfg(not(windows))]
fn blob_payloads() -> (tempfile::TempDir, Vec<u8>, Vec<u8>) {
    let source = tempfile::tempdir().unwrap();
    std::fs::write(source.path().join("good.blob"), b"good").unwrap();
    let descriptor = |file| {
        paimon::spec::BlobDescriptor::new(
            format!("file://{}/{file}", source.path().display()),
            0,
            4,
        )
        .serialize()
    };
    let (good, missing) = (descriptor("good.blob"), descriptor("missing.blob"));
    (source, good, missing)
}

#[cfg(not(windows))]
async fn blob_mask_rows(primary_key: bool, payloads: Vec<Option<&[u8]>>) -> Guarded {
    let labels = StringArray::from_iter_values((1..=payloads.len()).map(|row| format!("row{row}")));
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from_iter_values(1..=payloads.len() as i32))
                as arrow_array::ArrayRef,
        ),
        (
            "payload",
            Arc::new(LargeBinaryArray::from(payloads)) as arrow_array::ArrayRef,
        ),
        ("label", Arc::new(labels) as arrow_array::ArrayRef),
    ])
    .unwrap();
    written(
        "auth_blob_order",
        |options| {
            let mut builder = Schema::builder()
                .column("id", DataType::Int(IntType::with_nullable(false)))
                .column("payload", DataType::Blob(BlobType::new()))
                .column("label", DataType::VarChar(VarCharType::new(255).unwrap()))
                .option("blob-descriptor-field", "payload");
            if primary_key {
                builder = builder.primary_key(["id"]).option("bucket", "1");
            } else {
                builder = builder
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true");
            }
            for (key, value) in options {
                builder = builder.option(*key, *value);
            }
            builder.build().unwrap()
        },
        vec![batch],
    )
    .await
}

/// Authorization must select rows before output or predicate BLOB payloads open.
#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_filters_before_resolving_blob_payloads() {
    let (_source, good, missing) = blob_payloads();
    for primary_key in [true, false] {
        let g = blob_mask_rows(primary_key, vec![None, Some(&missing), Some(&good)]).await;
        g.set_rules(&[int_leaf(0, "id", "NOT_EQUAL", 2)], &[]);

        let mut id_only = g.table.new_read_builder();
        id_only.with_projection(&["id"]).unwrap();
        assert_eq!(ids(&read_all(&id_only).await.unwrap()), vec![1, 3]);

        let full = read_all(&g.table.new_read_builder()).await.unwrap();
        assert_eq!(ids(&full), vec![1, 3]);
        for batch in &full {
            let id = column::<Int32Array>(batch, "id");
            let payload = column::<LargeBinaryArray>(batch, "payload");
            for row in 0..batch.num_rows() {
                if id.value(row) == 1 {
                    assert!(payload.is_null(row));
                } else {
                    assert_eq!(payload.value(row), b"good");
                }
            }
        }

        let mut limited = g.table.new_read_builder();
        limited.with_limit(1);
        assert_eq!(
            read_all(&limited)
                .await
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );

        // Even when the payload is not returned, its predicate must run after auth.
        // Plan the complete column scope, then read the narrower result.
        let plan = g.table.new_read_builder().new_scan().plan().await.unwrap();
        let mut filtered = g.table.new_read_builder();
        filtered.with_projection(&["id"]).unwrap().with_filter(
            PredicateBuilder::new(g.table.schema().fields())
                .equal("payload", Datum::Bytes(b"good".to_vec()))
                .unwrap(),
        );
        let result: Vec<RecordBatch> = filtered
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(ids(&result), vec![3]);

        // BLOB masks still return logical payloads.
        g.set_rules(
            &[int_leaf(0, "id", "NOT_EQUAL", 2)],
            &[("payload", field_ref_mask(1, "payload", "BLOB"))],
        );
        let batches = read_all(&g.table.new_read_builder()).await.unwrap();
        assert_eq!(ids(&batches), vec![1, 3]);
        assert_eq!(
            batches
                .iter()
                .flat_map(|batch| column::<LargeBinaryArray>(batch, "payload").iter())
                .flatten()
                .collect::<Vec<_>>(),
            vec![b"good".as_slice()],
        );
        assert_eq!(ids(&read_all(&filtered).await.unwrap()), vec![3]);

        // A NULL mask must not open the missing payload.
        g.set_rules(
            &[int_leaf(0, "id", "GREATER_THAN", 1)],
            &[("payload", serde_json::json!({"name": "NULL"}))],
        );
        let batches = read_all(&g.table.new_read_builder()).await.unwrap();
        assert_eq!(ids(&batches), vec![2, 3]);
        for batch in &batches {
            assert_eq!(
                column::<LargeBinaryArray>(batch, "payload").null_count(),
                batch.num_rows(),
            );
        }
        assert!(read_all(&filtered)
            .await
            .unwrap()
            .iter()
            .all(|b| b.num_rows() == 0));
        let mut nulls = g.table.new_read_builder();
        nulls.with_projection(&["id"]).unwrap().with_filter(
            PredicateBuilder::new(g.table.schema().fields())
                .is_null("payload")
                .unwrap(),
        );
        assert_eq!(ids(&read_all(&nulls).await.unwrap()), vec![2, 3]);
        nulls.with_limit(1);
        assert_eq!(ids(&read_all(&nulls).await.unwrap()), vec![2]);
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_blob_masks_preserve_filter_and_limit_selection() {
    let (_source, good, missing) = blob_payloads();
    for primary_key in [true, false] {
        let g = blob_mask_rows(primary_key, vec![None, Some(&missing), Some(&good)]).await;
        for masked in [false, true] {
            let masks = if masked {
                vec![
                    ("payload", field_ref_mask(1, "payload", "BLOB")),
                    ("label", upper(2, "label")),
                ]
            } else {
                vec![]
            };
            g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 0)], &masks);
            for batch_size in [1, 3] {
                let table = g.table.copy_with_options(HashMap::from([(
                    "read.batch-size".to_string(),
                    batch_size.to_string(),
                )]));
                let predicates = PredicateBuilder::new(table.schema().fields());
                for (case, predicate, limit, expected) in [
                    (
                        "ordinary filter",
                        Some(predicates.equal("id", Datum::Int(3)).unwrap()),
                        None,
                        vec![3],
                    ),
                    (
                        "scalar mask filter",
                        Some(
                            predicates
                                .equal(
                                    "label",
                                    Datum::String(if masked { "ROW3" } else { "row3" }.to_string()),
                                )
                                .unwrap(),
                        ),
                        None,
                        vec![3],
                    ),
                    ("limit", None, Some(1), vec![1]),
                    (
                        "remaining predicate",
                        Some(paimon::spec::Predicate::and(vec![
                            predicates.not_equal("id", Datum::Int(2)).unwrap(),
                            predicates
                                .equal("payload", Datum::Bytes(b"good".to_vec()))
                                .unwrap(),
                        ])),
                        Some(1),
                        vec![3],
                    ),
                    (
                        "or predicate",
                        Some(paimon::spec::Predicate::or(vec![
                            predicates.equal("id", Datum::Int(3)).unwrap(),
                            predicates.is_null("payload").unwrap(),
                        ])),
                        Some(1),
                        vec![1],
                    ),
                    ("zero limit", None, Some(0), vec![]),
                ] {
                    let mut read = table.new_read_builder();
                    if let Some(predicate) = predicate {
                        read.with_filter(predicate);
                    }
                    if let Some(limit) = limit {
                        read.with_limit(limit);
                    }
                    let label =
                        format!("pk={primary_key}, mask={masked}, batch={batch_size}, {case}");
                    let batches = read_all(&read)
                        .await
                        .unwrap_or_else(|error| panic!("{label}: {error}"));
                    assert_eq!(ids(&batches), expected, "{label}");
                    for batch in &batches {
                        let id = column::<Int32Array>(batch, "id");
                        let payload = column::<LargeBinaryArray>(batch, "payload");
                        for row in 0..batch.num_rows() {
                            if id.value(row) == 1 {
                                assert!(payload.is_null(row), "{label}");
                            } else {
                                assert_eq!(payload.value(row), b"good", "{label}");
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_blob_masks_keep_predicates_and_projection_lazy() {
    let (_source, good, missing) = blob_payloads();
    let field = serde_json::json!({"index": 1, "name": "payload", "type": "BLOB"});
    for primary_key in [true, false] {
        let g = blob_mask_rows(primary_key, vec![Some(&missing), None, Some(&good)]).await;
        for (name, mask) in [
            ("unmasked", None),
            (
                "field-ref",
                Some(serde_json::json!({"name": "FIELD_REF", "fieldRef": field})),
            ),
            (
                "field-ref-rebound",
                Some(serde_json::json!({"name": "FIELD_REF", "fieldRef": {
                    "index": 99, "name": "payload", "type": "BLOB NOT NULL",
                }})),
            ),
        ] {
            let masks: Vec<_> = mask.into_iter().map(|mask| ("payload", mask)).collect();
            g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 0)], &masks);
            for batch_size in [1, 3] {
                let table = g.table.copy_with_options(HashMap::from([(
                    "read.batch-size".to_string(),
                    batch_size.to_string(),
                )]));
                let predicates = PredicateBuilder::new(table.schema().fields());
                let first = predicates.equal("id", Datum::Int(1)).unwrap();
                let payload = predicates
                    .equal("payload", Datum::Bytes(b"good".to_vec()))
                    .unwrap();
                for (case, predicate, expected) in [
                    (
                        "or",
                        paimon::spec::Predicate::or(vec![first.clone(), payload.clone()]),
                        vec![1, 3],
                    ),
                    (
                        "is-not-null",
                        predicates.is_not_null("payload").unwrap(),
                        vec![1, 3],
                    ),
                    ("is-null", predicates.is_null("payload").unwrap(), vec![2]),
                    (
                        "nested-or",
                        paimon::spec::Predicate::or(vec![
                            paimon::spec::Predicate::and(vec![
                                first.clone(),
                                predicates.is_not_null("payload").unwrap(),
                            ]),
                            payload.clone(),
                        ]),
                        vec![1, 3],
                    ),
                ] {
                    for limit in [None, Some(1)] {
                        let mut read = table.new_read_builder();
                        read.with_projection(&["id"])
                            .unwrap()
                            .with_filter(predicate.clone());
                        if let Some(limit) = limit {
                            read.with_limit(limit);
                        }
                        let label = format!(
                            "pk={primary_key}, {name}, batch={batch_size}, {case}, limit={limit:?}"
                        );
                        let batches = read_all(&read)
                            .await
                            .unwrap_or_else(|error| panic!("{label}: {error}"));
                        assert_eq!(
                            ids(&batches),
                            expected[..limit.unwrap_or(expected.len())],
                            "{label}"
                        );
                    }
                }
                for (projection, predicate) in [(vec!["payload"], first), (vec!["id"], payload)] {
                    let mut read = table.new_read_builder();
                    read.with_projection(&projection)
                        .unwrap()
                        .with_filter(predicate);
                    let error = read_all(&read).await.unwrap_err().to_string();
                    assert!(error.contains("missing.blob"), "{error}");
                }
                let mut read = table.new_read_builder();
                read.with_projection(&["payload"])
                    .unwrap()
                    .with_filter(predicates.equal("id", Datum::Int(3)).unwrap());
                let batches = read_all(&read).await.unwrap();
                assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
                let batch = batches.iter().find(|batch| batch.num_rows() > 0).unwrap();
                assert_eq!(
                    column::<LargeBinaryArray>(batch, "payload").value(0),
                    b"good"
                );
            }
        }
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_blob_mask_alias_keeps_the_source_reference_format() {
    let (_source, good, missing) = blob_payloads();
    for primary_key in [true, false] {
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
            ),
            (
                "payload",
                Arc::new(LargeBinaryArray::from(vec![
                    Some(missing.as_slice()),
                    None,
                    Some(good.as_slice()),
                ])) as arrow_array::ArrayRef,
            ),
            (
                "alias",
                Arc::new(LargeBinaryArray::from(vec![None::<&[u8]>; 3])) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        let g = written(
            "auth_blob_alias",
            |options| {
                let mut schema = Schema::builder()
                    .column("id", DataType::Int(IntType::with_nullable(false)))
                    .column("payload", DataType::Blob(BlobType::new()))
                    .column("alias", DataType::Blob(BlobType::new()))
                    .option("blob-descriptor-field", "payload")
                    .option("blob-view-field", "alias");
                if primary_key {
                    schema = schema.primary_key(["id"]).option("bucket", "1");
                } else {
                    schema = schema
                        .option("data-evolution.enabled", "true")
                        .option("row-tracking.enabled", "true");
                }
                for (key, value) in options {
                    schema = schema.option(*key, *value);
                }
                schema.build().unwrap()
            },
            vec![batch],
        )
        .await;
        let field = serde_json::json!({"index": 1, "name": "payload", "type": "BLOB"});
        for mask in [
            serde_json::json!({"name": "FIELD_REF", "fieldRef": field}),
            serde_json::json!({"name": "FIELD_REF", "fieldRef": {
                "index": 99, "name": "payload", "type": "BLOB NOT NULL",
            }}),
        ] {
            g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 0)], &[("alias", mask)]);
            let predicates = PredicateBuilder::new(g.table.schema().fields());
            for (predicate, expected) in [
                (
                    paimon::spec::Predicate::or(vec![
                        predicates.equal("id", Datum::Int(1)).unwrap(),
                        predicates
                            .equal("alias", Datum::Bytes(b"good".to_vec()))
                            .unwrap(),
                    ]),
                    vec![1, 3],
                ),
                (predicates.is_not_null("alias").unwrap(), vec![1, 3]),
                (predicates.is_null("alias").unwrap(), vec![2]),
            ] {
                let mut read = g.table.new_read_builder();
                read.with_projection(&["id"])
                    .unwrap()
                    .with_filter(predicate);
                assert_eq!(ids(&read_all(&read).await.unwrap()), expected);
            }
            let mut read = g.table.new_read_builder();
            read.with_projection(&["alias"])
                .unwrap()
                .with_filter(predicates.equal("id", Datum::Int(3)).unwrap());
            let batches = read_all(&read).await.unwrap();
            let batch = batches.iter().find(|batch| batch.num_rows() > 0).unwrap();
            assert_eq!(column::<LargeBinaryArray>(batch, "alias").value(0), b"good");
            read.with_filter(predicates.equal("id", Datum::Int(1)).unwrap());
            let error = read_all(&read).await.unwrap_err().to_string();
            assert!(error.contains("missing.blob"), "{error}");
        }
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_blob_view_mask_alias_resolves_the_source_view() {
    let tmp = tempfile::tempdir().unwrap();
    let warehouse = format!("file://{}", tmp.path().display());
    let mut fs_options = Options::new();
    fs_options.set(CatalogOptions::WAREHOUSE, &warehouse);
    let fs_catalog = FileSystemCatalog::new(fs_options).unwrap();
    fs_catalog
        .create_database("default", true, HashMap::new())
        .await
        .unwrap();

    let source_id = Identifier::new("default", "alias_view_source");
    let source_schema = blob_schema(&[]);
    fs_catalog
        .create_table(&source_id, source_schema.clone(), false)
        .await
        .unwrap();
    let source = fs_catalog.get_table(&source_id).await.unwrap();
    write_batch(
        &source,
        blob_batch(
            vec![1, 2],
            vec!["Alice", "Bob"],
            vec![b"alice".to_vec(), b"bob".to_vec()],
        ),
        "source-writer",
    )
    .await;
    let picture_field_id = source
        .schema()
        .fields()
        .iter()
        .find(|field| field.name() == "picture")
        .unwrap()
        .id();
    let view_ref = |row_id| {
        BlobViewStruct::new(source_id.clone(), picture_field_id, row_id)
            .serialize()
            .unwrap()
    };

    // Only `picture` is a view; the mask makes `alias` one by copying it.
    let view_id = Identifier::new("default", "alias_view_target");
    let view_schema = |options: &[(&str, &str)]| {
        let mut builder = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("picture", DataType::Blob(BlobType::new()))
            .column("alias", DataType::Blob(BlobType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .option("blob-view-field", "picture");
        for (key, value) in options {
            builder = builder.option(*key, *value);
        }
        builder.build().unwrap()
    };
    fs_catalog
        .create_table(&view_id, view_schema(&[]), false)
        .await
        .unwrap();
    let view = fs_catalog.get_table(&view_id).await.unwrap();
    let (first, second) = (view_ref(0), view_ref(1));
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
        ),
        (
            "picture",
            Arc::new(LargeBinaryArray::from(vec![
                Some(first.as_slice()),
                None,
                Some(second.as_slice()),
            ])) as arrow_array::ArrayRef,
        ),
        (
            "alias",
            Arc::new(LargeBinaryArray::from(vec![None::<&[u8]>; 3])) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    write_batch(&view, batch, "view-writer").await;

    let mut defaults = HashMap::new();
    defaults.insert("prefix".to_string(), "mock-test".to_string());
    let server = start_mock_server(
        "test_warehouse".to_string(),
        warehouse.clone(),
        ConfigResponse::new(defaults),
        vec!["default".to_string()],
    )
    .await;
    server.add_table_with_schema(
        "default",
        "alias_view_source",
        source_schema,
        source.location(),
    );
    server.add_table_with_schema(
        "default",
        "alias_view_target",
        view_schema(&[("query-auth.enabled", "true")]),
        view.location(),
    );
    let read_via = paimon::api::RESTUtil::encode_string(&serde_json::to_string(&view_id).unwrap());
    server.require_table_read_via("default", "alias_view_source", read_via);
    server.set_auth_response(
        "default",
        "alias_view_target",
        rules(&[], &[("alias", field_ref_mask(1, "picture", "BLOB"))]),
    );
    let mut rest_options = Options::new();
    rest_options.set("uri", server.url().unwrap());
    rest_options.set("warehouse", "test_warehouse");
    rest_options.set("token.provider", "bear");
    rest_options.set("token", "test_token");
    let rest_catalog = RESTCatalog::new(rest_options, true).await.unwrap();
    let table = rest_catalog.get_table(&view_id).await.unwrap();

    let payloads = |batches: &[RecordBatch], name: &str| {
        let mut rows: Vec<(i32, Option<Vec<u8>>)> = batches
            .iter()
            .flat_map(|b| {
                let ids = column::<Int32Array>(b, "id").values().to_vec();
                let values = column::<LargeBinaryArray>(b, name).iter();
                ids.into_iter().zip(values.map(|v| v.map(|v| v.to_vec())))
            })
            .collect();
        rows.sort();
        rows
    };
    let expected = vec![
        (1, Some(b"alice".to_vec())),
        (2, None),
        (3, Some(b"bob".to_vec())),
    ];
    // The alias resolves to the source view's payload, alone or beside it.
    for projection in [vec!["id", "alias"], vec!["id", "picture", "alias"]] {
        let mut read = table.new_read_builder();
        read.with_projection(&projection).unwrap();
        let batches = read_all(&read).await.unwrap();
        assert_eq!(payloads(&batches, "alias"), expected);
        if projection.contains(&"picture") {
            assert_eq!(payloads(&batches, "picture"), expected);
        }
    }

    // Predicates on the alias match the resolved payload, not the reference.
    let predicates = PredicateBuilder::new(table.schema().fields());
    for (predicate, expected) in [
        (
            predicates
                .equal("alias", Datum::Bytes(b"bob".to_vec()))
                .unwrap(),
            vec![3],
        ),
        (predicates.is_null("alias").unwrap(), vec![2]),
        (predicates.is_not_null("alias").unwrap(), vec![1, 3]),
    ] {
        let mut read = table.new_read_builder();
        read.with_projection(&["id"])
            .unwrap()
            .with_filter(predicate);
        assert_eq!(ids(&read_all(&read).await.unwrap()), expected);
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_blob_view_predicate_limit_after_pk_merge() {
    let source = written(
        "view_limit_source",
        blob_schema,
        vec![blob_batch(
            vec![1, 2],
            vec!["Skipped", "Kept"],
            vec![b"skip".to_vec(), b"keep".to_vec()],
        )],
    )
    .await;
    let picture_id = source.table.schema().fields()[2].id();
    let reference = |row_id| {
        BlobViewStruct::new(source.identifier.clone(), picture_id, row_id)
            .serialize()
            .unwrap()
    };
    let (skipped, kept, missing) = (reference(0), reference(1), reference(99));
    let batch = |pictures: Vec<Option<&[u8]>>| {
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as arrow_array::ArrayRef,
            ),
            (
                "picture",
                Arc::new(LargeBinaryArray::from(pictures)) as arrow_array::ArrayRef,
            ),
            (
                "alias",
                Arc::new(LargeBinaryArray::from(vec![None::<&[u8]>; 4])) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap()
    };
    for engine in ["deduplicate", "partial-update"] {
        let g = written(
            "view_limit_target",
            |options| {
                let mut schema = Schema::builder()
                    .column("id", DataType::Int(IntType::with_nullable(false)))
                    .column("picture", DataType::Blob(BlobType::new()))
                    .column("alias", DataType::Blob(BlobType::new()))
                    .primary_key(["id"])
                    .option("bucket", "1")
                    .option("merge-engine", engine)
                    .option("blob-view-field", "picture");
                for (key, value) in options {
                    schema = schema.option(*key, *value);
                }
                schema.build().unwrap()
            },
            // Overlapping commits force a merge.
            vec![
                batch(vec![Some(&missing); 4]),
                batch(vec![
                    Some(&missing),
                    Some(&skipped),
                    Some(&kept),
                    Some(&missing),
                ]),
            ],
        )
        .await;
        g.ctx.server.add_table_with_schema(
            "default",
            "view_limit_source",
            blob_schema(&[]),
            source.table.location(),
        );
        for target in ["picture", "alias"] {
            let masks = if target == "alias" {
                vec![("alias", field_ref_mask(1, "picture", "BLOB"))]
            } else {
                vec![]
            };
            g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 1)], &masks);
            let plan = g.table.new_read_builder().new_scan().plan().await.unwrap();
            assert!(plan.splits().iter().any(|split| !split.raw_convertible()));
            for batch_size in [1, 1024] {
                for descriptors in [false, true] {
                    let table = g.table.copy_with_options(HashMap::from([
                        ("read.batch-size".to_string(), batch_size.to_string()),
                        ("blob-as-descriptor".to_string(), descriptors.to_string()),
                    ]));
                    let predicates = PredicateBuilder::new(table.schema().fields());
                    let label = format!(
                        "{engine}, {target}, batch={batch_size}, descriptors={descriptors}"
                    );
                    for projection in [vec!["id"], vec!["id", target]] {
                        for limit in [Some(0), Some(1), Some(2), Some(3), None] {
                            let mut read = table.new_read_builder();
                            read.with_projection(&projection)
                                .unwrap()
                                .with_filter(predicates.is_not_null(target).unwrap());
                            if let Some(limit) = limit {
                                read.with_limit(limit);
                            }
                            let result = read_all(&read).await;
                            if let Some(limit @ 0..=2) = limit {
                                let batches = result
                                    .unwrap_or_else(|e| panic!("{label}, limit={limit}: {e}"));
                                assert_eq!(ids(&batches), [2, 3][..limit], "{label}");
                            } else {
                                let error = result.unwrap_err().to_string();
                                assert!(error.contains("row_id=99"), "{label}: {error}");
                            }
                        }
                    }
                    if !descriptors {
                        // A rejected candidate consumes no quota.
                        let mut read = table.new_read_builder();
                        read.with_projection(&["id"])
                            .unwrap()
                            .with_filter(
                                predicates
                                    .equal(target, Datum::Bytes(b"keep".to_vec()))
                                    .unwrap(),
                            )
                            .with_limit(1);
                        let batches = read_all(&read)
                            .await
                            .unwrap_or_else(|e| panic!("{label}: {e}"));
                        assert_eq!(ids(&batches), vec![3], "{label}");
                    }
                }
            }
        }
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_blob_view_predicate_limit_groups_lookups() {
    let names = vec!["a", "b", "c", "d"];
    let source = written(
        "lookup_source",
        blob_schema,
        vec![blob_batch(
            vec![1, 2, 3, 4],
            names.clone(),
            names.iter().map(|name| name.as_bytes().to_vec()).collect(),
        )],
    )
    .await;
    let picture_id = source.table.schema().fields()[2].id();
    let references: Vec<Vec<u8>> = (0..4)
        .map(|row_id| {
            BlobViewStruct::new(source.identifier.clone(), picture_id, row_id)
                .serialize()
                .unwrap()
        })
        .collect();
    let g = written(
        "lookup_target",
        |options| {
            let mut options = options.to_vec();
            options.push(("blob-view-field", "picture"));
            blob_schema(&options)
        },
        vec![blob_batch(vec![1, 2, 3, 4], names, references)],
    )
    .await;
    let server = &g.ctx.server;
    server.add_table_with_schema(
        "default",
        "lookup_source",
        blob_schema(&[]),
        source.table.location(),
    );
    g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 0)], &[]);
    let predicates = PredicateBuilder::new(g.table.schema().fields());
    // Distinct references load in one request, with and without a payload filter.
    for descriptors in [false, true] {
        let table = g.table.copy_with_options(HashMap::from([(
            "blob-as-descriptor".to_string(),
            descriptors.to_string(),
        )]));
        for (limit, expected) in [
            (Some(2), vec![1, 2]),
            (Some(4), vec![1, 2, 3, 4]),
            (None, vec![1, 2, 3, 4]),
        ] {
            let label = format!("descriptors={descriptors}, limit={limit:?}");
            let mut read = table.new_read_builder();
            read.with_projection(&["id"])
                .unwrap()
                .with_filter(predicates.is_not_null("picture").unwrap());
            if let Some(limit) = limit {
                read.with_limit(limit);
            }
            let before = server.table_get_call_count("default", "lookup_source");
            let batches = read_all(&read).await.unwrap();
            assert_eq!(ids(&batches), expected, "{label}");
            assert_eq!(
                server.table_get_call_count("default", "lookup_source") - before,
                1,
                "{label}"
            );
        }
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_blob_view_limit_skips_rejected_split() {
    let payload = b"admitted-payload".to_vec();
    let source = written(
        "rejected_split_source",
        blob_schema,
        vec![blob_batch(vec![1], vec!["Source"], vec![payload.clone()])],
    )
    .await;
    let picture_id = source.table.schema().fields()[2].id();
    let reference = |row_id| {
        BlobViewStruct::new(source.identifier.clone(), picture_id, row_id)
            .serialize()
            .unwrap()
    };
    let target = written(
        "rejected_split_target",
        |options| {
            blob_schema(
                &[
                    options,
                    &[
                        ("blob-view-field", "picture"),
                        ("source.split.target-size", "1b"),
                    ],
                ]
                .concat(),
            )
        },
        vec![
            blob_batch(vec![0], vec!["Rejected"], vec![reference(99)]),
            blob_batch(vec![1], vec!["Admitted"], vec![reference(0)]),
        ],
    )
    .await;
    let server = &target.ctx.server;
    server.add_table_with_schema(
        "default",
        "rejected_split_source",
        blob_schema(&[]),
        source.table.location(),
    );
    target.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 0)], &[]);
    let mut builder = target.table.new_read_builder();
    builder.with_limit(1);
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.splits().len(), 2);

    // Probe only ids so locating the rejected split cannot resolve its bad view.
    let mut projected = target.table.new_read_builder();
    projected.with_projection(&["id"]).unwrap();
    let probe = projected.new_read().unwrap();
    let mut rejected = None;
    let mut admitted = None;
    for split in plan.splits() {
        let batches = probe
            .to_arrow(std::slice::from_ref(split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let returned = ids(&batches);
        if returned.is_empty() {
            rejected = Some(split.clone());
        } else {
            assert_eq!(returned, vec![1]);
            admitted = Some(split.clone());
        }
    }
    let splits = vec![rejected.unwrap(), admitted.unwrap()];

    for (include_row_kind, ordered) in [(false, false), (true, true)] {
        let label = format!("row_kind={include_row_kind}, ordered={ordered}");
        let read = builder.new_read().unwrap().with_ordered(ordered);
        let stream = if include_row_kind {
            read.to_arrow_with_row_kind(&splits)
        } else {
            read.to_arrow(&splits)
        }
        .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let payload_batches: Vec<_> = batches
            .iter()
            .map(|batch| {
                if include_row_kind {
                    let kinds = column::<StringArray>(batch, "rowkind");
                    assert_eq!(kinds.null_count(), 0, "{label}");
                    assert!(kinds.iter().all(|kind| kind == Some("+I")), "{label}");
                    batch.project(&[1, 2, 3]).unwrap()
                } else {
                    batch.clone()
                }
            })
            .collect();
        assert_eq!(
            collect_blob_rows(&payload_batches),
            vec![(1, "Admitted".to_string(), Some(payload.clone()))],
            "{label}"
        );
    }
}

fn schema_of(columns: &[&str], options: &[(&str, &str)]) -> Schema {
    let mut builder = Schema::builder();
    for name in columns {
        builder = builder.column(*name, DataType::Int(IntType::new()));
    }
    for (key, value) in options {
        builder = builder.option(*key, *value);
    }
    builder.build().unwrap()
}

const GUARDED: &[(&str, &str)] = &[("query-auth.enabled", "true")];

struct Guarded {
    ctx: TestContext,
    table: Table,
    identifier: Identifier,
    _tmp: tempfile::TempDir,
}

impl Guarded {
    fn set_rules(&self, filters: &[serde_json::Value], masks: &[(&str, serde_json::Value)]) {
        self.ctx.server.set_auth_response(
            self.identifier.database(),
            self.identifier.object(),
            rules(filters, masks),
        );
    }
}

async fn guarded(name: &str, columns: &[&str]) -> Guarded {
    let ctx = setup_catalog(vec!["default"]).await;
    let tmp = tempfile::tempdir().unwrap();
    let path = format!("file://{}", tmp.path().display());
    ctx.server
        .add_table_with_schema("default", name, schema_of(columns, GUARDED), &path);
    let identifier = Identifier::new("default", name);
    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    Guarded {
        ctx,
        table,
        identifier,
        _tmp: tmp,
    }
}

async fn plan_err(table: &Table, why: &str) -> paimon::Error {
    table
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .expect_err(why)
}

#[track_caller]
fn assert_refused(err: paimon::Error) {
    assert!(
        matches!(err, paimon::Error::Unsupported { ref message }
            if message.contains("query-auth.enabled")),
        "{err:?}"
    );
}

#[track_caller]
fn assert_drifted(err: paimon::Error, what: &str) {
    assert!(
        matches!(err, paimon::Error::DataInvalid { ref message, .. }
            if message.contains(what)),
        "{err:?}"
    );
}

/// A row filter of `filters` (ANDed) and `masks` by column, as the server sends them.
fn rules(
    filters: &[serde_json::Value],
    masks: &[(&str, serde_json::Value)],
) -> paimon::api::AuthTableQueryResponse {
    paimon::api::AuthTableQueryResponse {
        filter: (!filters.is_empty()).then(|| filters.iter().map(|f| f.to_string()).collect()),
        column_masking: (!masks.is_empty()).then(|| {
            masks
                .iter()
                .map(|(column, mask)| (column.to_string(), mask.to_string()))
                .collect()
        }),
    }
}

/// Java `LeafPredicate` JSON over an INT column.
fn int_leaf(index: usize, column: &str, function: &str, literal: i32) -> serde_json::Value {
    serde_json::json!({
        "kind": "LEAF",
        "transform": {
            "name": "FIELD_REF",
            "fieldRef": {"index": index, "name": column, "type": "INT"},
        },
        "function": function,
        "literals": [literal],
    })
}

fn field_ref_mask(index: usize, column: &str, data_type: &str) -> serde_json::Value {
    serde_json::json!({"name": "FIELD_REF", "fieldRef": {
        "index": index, "name": column, "type": data_type,
    }})
}

fn string_ref(index: usize, column: &str) -> serde_json::Value {
    serde_json::json!({"index": index, "name": column, "type": "VARCHAR(255)"})
}

fn upper(index: usize, column: &str) -> serde_json::Value {
    serde_json::json!({"name": "UPPER", "inputs": [string_ref(index, column)]})
}

#[tokio::test]
async fn test_query_auth_rules_this_client_cannot_parse_fail_closed_at_planning() {
    let g = guarded("unparseable", &["id"]).await;
    let unsupported_cast = serde_json::json!({
        "name": "CAST",
        "fieldRef": {"index": 0, "name": "id", "type": "DOUBLE"},
        "type": "BOOLEAN",
    });
    for response in [
        // Not a predicate, or nothing at all.
        rules(&[serde_json::json!({"field": "id"})], &[]),
        paimon::api::AuthTableQueryResponse {
            filter: Some(vec![String::new()]),
            column_masking: None,
        },
        // Functions and transforms this client does not know.
        rules(&[int_leaf(0, "id", "REGEXP", 1)], &[]),
        rules(&[], &[("id", serde_json::json!({"name": "invalid"}))]),
        // Columns the table does not have.
        rules(&[int_leaf(0, "missing", "EQUAL", 1)], &[]),
        rules(&[], &[("missing", serde_json::json!({"name": "NULL"}))]),
        // An unsupported original executor is invalid even for an empty table.
        rules(&[], &[("id", unsupported_cast)]),
        // Java emits FIELD_REF for BLOB identity; an explicit CAST has no executor.
        rules(
            &[],
            &[(
                "id",
                serde_json::json!({
                    "name": "CAST",
                    "fieldRef": {"index": 0, "name": "id", "type": "BLOB"},
                    "type": "BLOB",
                }),
            )],
        ),
    ] {
        g.ctx
            .server
            .set_auth_response("default", "unparseable", response.clone());
        assert_refused(plan_err(&g.table, &format!("{response:?}")).await);
    }
}

#[tokio::test]
async fn test_query_auth_empty_table_defers_mask_output_class_checks() {
    let g = guarded("empty_mask_output", &["id"]).await;
    // Java checks the output object's class only for a non-NULL active row.
    // INT -> BIGINT is a valid executor even when the target column is INT.
    g.set_rules(
        &[],
        &[(
            "id",
            serde_json::json!({
                "name": "CAST",
                "fieldRef": {"index": 0, "name": "id", "type": "INT"},
                "type": "BIGINT",
            }),
        )],
    );
    let builder = g.table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    assert!(plan.splits().is_empty());
    assert!(read_all(&builder).await.unwrap().is_empty());
}

#[tokio::test]
async fn test_query_auth_validates_a_long_lived_handle_against_current_rules() {
    let g = guarded("drifting", &["id"]).await;
    g.ctx.server.set_table_schema_id(
        "default",
        "drifting",
        schema_of(&["id", "extra"], GUARDED),
        7,
    );

    g.table.new_read_builder().new_scan().plan().await.unwrap();
    assert_eq!(g.ctx.server.auth_selects("default", "drifting"), [None]);
}

#[tokio::test]
async fn test_query_auth_refuses_other_columns_under_the_same_schema_id() {
    // Same id, other fields: the id alone does not say what the server rules on.
    let g = guarded("edited", &["id"]).await;
    g.ctx
        .server
        .set_table_schema_id("default", "edited", schema_of(&["id", "extra"], GUARDED), 0);

    assert_drifted(
        plan_err(
            &g.table,
            "a handle whose columns differ from the server's must be refused",
        )
        .await,
        "serves other columns",
    );
}

#[tokio::test]
async fn test_query_auth_refuses_a_schema_replaced_copy() {
    // A caller can restore a dropped column under the current schema id; the
    // copy is no longer the handle the catalog loaded.
    let g = guarded("replaced", &["id"]).await;
    let forged = g
        .table
        .copy_with_resolved_schema(
            paimon::spec::TableSchema::new(0, &schema_of(&["id", "secret"], GUARDED)),
            "main",
        )
        .unwrap();

    assert_refused(plan_err(&forged, "a schema-replaced copy must not plan").await);
}

#[tokio::test]
async fn test_query_auth_refuses_a_recreated_table() {
    let g = guarded("recreated", &["id"]).await;
    g.ctx
        .server
        .set_table_uuid("default", "recreated", "uuid-of-the-replacement");

    assert_drifted(
        plan_err(
            &g.table,
            "a re-created table must not reuse this handle's grant",
        )
        .await,
        "now resolves to uuid",
    );
}

#[tokio::test]
async fn test_query_auth_refuses_a_table_recreated_while_planning() {
    let g = guarded("planned", &["id"]).await;
    g.ctx
        .server
        .set_table_uuid_after_calls("default", "planned", "uuid-of-the-replacement", 2);

    assert_drifted(
        plan_err(&g.table, "the files just planned belong to the replacement").await,
        "now resolves to uuid",
    );
}

#[tokio::test]
async fn test_query_auth_refuses_a_table_recreated_mid_exchange() {
    let g = guarded("swapped", &["id"]).await;
    g.ctx
        .server
        .set_table_uuid_after_auth("default", "swapped", "uuid-after-the-exchange");

    assert_drifted(
        plan_err(&g.table, "a table replaced mid-exchange must be refused").await,
        "now resolves to uuid",
    );
}

#[tokio::test]
async fn test_query_auth_refuses_a_server_that_reports_no_identity() {
    let g = guarded("anonymous", &["id"]).await;
    g.ctx.server.clear_table_identity("default", "anonymous");

    assert_drifted(
        plan_err(
            &g.table,
            "a check that cannot establish the table has not checked anything",
        )
        .await,
        "nothing the server reports",
    );
}

#[tokio::test]
async fn test_query_auth_user_granted_all_business_columns_can_read() {
    let g = guarded("granted", &["id", "name"]).await;
    g.ctx.server.set_column_auth(
        "default",
        "granted",
        vec!["id".to_string(), "name".to_string()],
    );

    g.table
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .expect("a user granted every column must be authorized");
}

#[tokio::test]
async fn test_query_auth_is_not_weakened_by_a_table_recreated_under_the_same_name() {
    let g = guarded("guarded", &["id"]).await;
    g.ctx
        .server
        .set_table_schema_id("default", "guarded", schema_of(&["id"], &[]), 0);

    let err = g
        .table
        .new_read_builder()
        .new_scan()
        .with_scan_all_files()
        .plan()
        .await
        .expect_err("the answer is now about a different table over the same files");
    assert_refused(err);
}

#[tokio::test]
async fn test_query_auth_allows_a_nested_projection_but_not_an_extra_nested_field() {
    let ctx = setup_catalog(vec!["default"]).await;
    let tmp = tempfile::tempdir().unwrap();
    let path = format!("file://{}", tmp.path().display());
    let nested = |names: &[&str]| {
        let children = names
            .iter()
            .enumerate()
            .map(|(i, name)| {
                paimon::spec::DataField::new(
                    i as i32 + 1,
                    name.to_string(),
                    DataType::Int(IntType::new()),
                )
            })
            .collect();
        DataType::Row(paimon::spec::RowType::new(children))
    };
    let served = Schema::builder()
        .column("info", nested(&["a", "b"]))
        .option("query-auth.enabled", "true")
        .build()
        .unwrap();
    ctx.server
        .add_table_with_schema("default", "nested", served, &path);

    let table = ctx
        .catalog
        .get_table(&Identifier::new("default", "nested"))
        .await
        .unwrap();
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let read_with = |info: DataType| {
        let field =
            paimon::spec::DataField::new(table.schema().fields()[0].id(), "info".to_string(), info);
        let mut builder = table.new_read_builder();
        builder.with_read_type(vec![field]);
        builder.new_read().unwrap().to_arrow(plan.splits())
    };

    // Reading a subset of the authorized children is a projection.
    assert!(read_with(nested(&["a"])).is_ok());
    // Reading one the server never ruled on is not.
    let Err(err) = read_with(nested(&["a", "b", "hidden"])) else {
        panic!("a nested child the server never ruled on must be refused")
    };
    assert_refused(err);
}

#[tokio::test]
async fn test_a_decorated_name_loads_and_only_query_auth_refuses_it() {
    let ctx = setup_catalog(vec!["default"]).await;
    let tmp = tempfile::tempdir().unwrap();
    let path = format!("file://{}", tmp.path().display());
    // A literal name the validator permits and the server stores as is: the
    // catalog hands it back, as on main.
    ctx.server
        .add_table_with_schema("default", "plain$files", schema_of(&["id"], &[]), &path);
    for name in ["guarded$branch_dev", "guarded$files"] {
        ctx.server
            .add_table_with_schema("default", name, schema_of(&["id"], GUARDED), &path);
    }
    ctx.catalog
        .get_table(&Identifier::new("default", "plain$files"))
        .await
        .expect("an ordinary table's name is the server's business");
    // The view such a name addresses is not what the server rules on.
    for name in ["guarded$files"] {
        let table = ctx
            .catalog
            .get_table(&Identifier::new("default", name))
            .await
            .unwrap();
        assert_refused(plan_err(&table, name).await);
    }
}

#[tokio::test]
async fn test_query_auth_refuses_an_assembled_handle() {
    let g = guarded("guarded", &["id"]).await;
    let elsewhere = tempfile::tempdir().unwrap();
    for (schema, location) in [
        (g.table.schema().clone(), g.table.location().to_string()),
        (
            paimon::spec::TableSchema::new(
                g.table.schema().id(),
                &schema_of(&["id", "dropped"], GUARDED),
            ),
            g.table.location().to_string(),
        ),
        (
            g.table.schema().clone(),
            format!("file://{}", elsewhere.path().display()),
        ),
    ] {
        let assembled = paimon::table::Table::new(
            g.table.file_io().clone(),
            g.identifier.clone(),
            location,
            schema,
            g.table.rest_env().cloned(),
        );
        assert_refused(plan_err(&assembled, "an assembled handle carries no session").await);
    }
}

fn people(options: &[(&str, &str)]) -> Schema {
    let mut builder = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::new(255).unwrap()));
    for (key, value) in options {
        builder = builder.option(*key, *value);
    }
    builder.build().unwrap()
}

fn people_batch(rows: &[(i32, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, true),
            ArrowField::new("name", ArrowDataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
        ],
    )
    .unwrap()
}

const NAMES: [&str; 10] = [
    "alice", "bob", "carol", "dave", "erin", "frank", "grace", "heidi", "ivan", "judy",
];

/// Ids `ids`, each with its name from [`NAMES`].
fn people_rows(ids: std::ops::RangeInclusive<i32>) -> RecordBatch {
    let rows: Vec<(i32, &str)> = ids.map(|id| (id, NAMES[id as usize - 1])).collect();
    people_batch(&rows)
}

/// Writes one commit per batch through a filesystem catalog, then serves the
/// files as a `query-auth.enabled` table.
async fn written(
    name: &str,
    schema: impl Fn(&[(&str, &str)]) -> Schema,
    commits: Vec<RecordBatch>,
) -> Guarded {
    let tmp = tempfile::tempdir().unwrap();
    let mut fs_options = Options::new();
    fs_options.set(
        CatalogOptions::WAREHOUSE,
        tmp.path().to_string_lossy().replace('\\', "/"),
    );
    let fs_catalog = FileSystemCatalog::new(fs_options).unwrap();
    fs_catalog
        .create_database("default", true, HashMap::new())
        .await
        .unwrap();
    let identifier = Identifier::new("default", name);
    fs_catalog
        .create_table(&identifier, schema(&[("write-only", "true")]), false)
        .await
        .unwrap();
    let plain = fs_catalog.get_table(&identifier).await.unwrap();
    for batch in commits {
        write_batch(&plain, batch, "query-auth-fixture").await;
    }

    let ctx = setup_catalog(vec!["default"]).await;
    ctx.server
        .add_table_with_schema("default", name, schema(GUARDED), plain.location());
    let table = ctx.catalog.get_table(&identifier).await.unwrap();
    Guarded {
        ctx,
        table,
        identifier,
        _tmp: tmp,
    }
}

async fn read_all(builder: &paimon::table::ReadBuilder<'_>) -> paimon::Result<Vec<RecordBatch>> {
    let plan = builder.new_scan().plan().await?;
    builder
        .new_read()?
        .to_arrow(plan.splits())?
        .try_collect()
        .await
}

fn column<'b, T: 'static>(batch: &'b RecordBatch, name: &str) -> &'b T {
    batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("no column '{name}'"))
        .as_any()
        .downcast_ref::<T>()
        .unwrap()
}

fn ids(batches: &[RecordBatch]) -> Vec<i32> {
    let mut ids: Vec<i32> = batches
        .iter()
        .flat_map(|b| column::<Int32Array>(b, "id").values().to_vec())
        .collect();
    ids.sort_unstable();
    ids
}

/// `(id, name)` sorted by id; a null name is `None`.
fn id_names(batches: &[RecordBatch]) -> Vec<(i32, Option<String>)> {
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            let ids = column::<Int32Array>(b, "id");
            let names = column::<StringArray>(b, "name");
            (0..b.num_rows())
                .map(|r| {
                    (
                        ids.value(r),
                        names.is_valid(r).then(|| names.value(r).to_string()),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort();
    rows
}

#[track_caller]
fn assert_forbidden(err: paimon::Error) {
    assert!(
        matches!(
            err,
            paimon::Error::RestApi {
                source: paimon::api::RestError::Forbidden { .. }
            }
        ),
        "{err:?}"
    );
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_row_filter_returns_only_the_rows_it_admits() {
    // One split per commit, so a pushed-down limit could stop after the first.
    let g = written(
        "filtered",
        |options| people(&[options, &[("source.split.target-size", "1b")]].concat()),
        vec![people_rows(1..=5), people_rows(6..=10)],
    )
    .await;
    g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 6)], &[]);

    let rows = id_names(&read_all(&g.table.new_read_builder()).await.unwrap());
    let expected: Vec<_> = (7..=10)
        .map(|id| (id, Some(NAMES[id as usize - 1].to_string())))
        .collect();
    assert_eq!(rows, expected);

    // What COUNT(*) reads: no columns, only the admitted rows.
    let mut counted = g.table.new_read_builder();
    counted.with_projection(&[]).unwrap();
    let batches = read_all(&counted).await.unwrap();
    assert!(batches.iter().all(|b| b.num_columns() == 0));
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);

    let mut limited = g.table.new_read_builder();
    limited.with_limit(2);
    let plan = limited.new_scan().plan().await.unwrap();
    assert!(plan.splits().iter().all(|s| s.has_query_auth_rules()));
    assert_eq!(
        plan.splits().len(),
        2,
        "the row filter must disable limit pushdown"
    );
    let batches: Vec<RecordBatch> = limited
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let limited_ids = ids(&batches);
    assert_eq!(limited_ids.len(), 2, "{limited_ids:?}");
    assert!(limited_ids.iter().all(|id| *id > 6), "{limited_ids:?}");
}

/// Its filters pick their own columns and run before any rule; an expression
/// failing on a dropped row would put the value in its error.
#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_refuses_an_engine_decoder_filter() {
    #[derive(Debug)]
    struct EngineFilter;

    impl paimon::arrow::RowFilterFactory for EngineFilter {
        fn create(
            &self,
            _context: paimon::arrow::RowFilterContext<'_>,
        ) -> paimon::Result<Vec<Box<dyn paimon::arrow::RowFilter>>> {
            Ok(Vec::new())
        }
    }

    let g = written("decoded", people, vec![people_rows(1..=10)]).await;
    let mut id_only = g.table.new_read_builder();
    id_only.with_projection(&["id"]).unwrap();
    // Under a row filter, and under a column permission alone.
    g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 6)], &[]);
    let under_rules = id_only.new_scan().plan().await.unwrap();
    g.set_rules(&[], &[]);
    g.ctx
        .server
        .set_column_auth("default", "decoded", vec!["id".to_string()]);
    let under_permission = id_only.new_scan().plan().await.unwrap();

    for plan in [under_permission, under_rules] {
        let Err(err) = id_only
            .new_read()
            .unwrap()
            .with_row_filter_factory(Arc::new(EngineFilter))
            .to_arrow(plan.splits())
        else {
            panic!("the decoder filter would run outside the server's grant");
        };
        assert!(
            matches!(err, paimon::Error::Unsupported { ref message }
                if message.contains("decoder filter would run outside the server's grant")),
            "{err:?}"
        );
    }
}

#[tokio::test]
async fn test_query_auth_refuses_a_mask_that_reads_another_masked_column() {
    let g = guarded("chained", &["id", "a", "b"]).await;
    let field_ref = |index, column: &str| field_ref_mask(index, column, "INT");
    let hidden = serde_json::json!({"name": "NULL"});

    g.set_rules(&[], &[("a", hidden.clone()), ("b", field_ref(0, "id"))]);
    g.table
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .expect("a mask may read an unmasked column");

    g.set_rules(&[], &[("a", hidden), ("b", field_ref(1, "a"))]);
    assert_refused(plan_err(&g.table, "'b' would publish the raw value of 'a'").await);
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_calendar_masks_read_hidden_operands_before_filter_and_limit() {
    use arrow_array::{Date32Array, TimestampMillisecondArray};
    use paimon::spec::{DateType, TimestampType};
    for (primary_key, evolution) in [(false, false), (true, false), (false, true)] {
        let schema = |options: &[(&str, &str)]| {
            let mut builder = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("n", DataType::Int(IntType::new()))
                .column("d", DataType::Date(DateType::new()))
                .column("ts", DataType::Timestamp(TimestampType::new(3).unwrap()));
            if primary_key {
                builder = builder.primary_key(["id"]).option("bucket", "1");
            }
            if evolution {
                builder = builder
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true");
            }
            for (key, value) in options {
                builder = builder.option(*key, *value);
            }
            builder.build().unwrap()
        };
        let source = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn Array>,
            ),
            ("n", Arc::new(Int32Array::from(vec![0, 0, 0]))),
            (
                "d",
                Arc::new(Date32Array::from(vec![Some(20087), Some(-1), None])),
            ),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![
                    Some(1735516800000),
                    Some(-1),
                    None,
                ])),
            ),
        ])
        .unwrap();
        let g = written("calendar_mask", schema, vec![source]).await;
        for (name, type_) in [("d", "DATE"), ("ts", "TIMESTAMP(3)")] {
            g.set_rules(&[], &[("n", serde_json::json!({
                "name": "YEAR_OF_WEEK", "fieldRef": {"name": name, "index": 99, "type": type_},
            }))]);
            let mut builder = g.table.new_read_builder();
            builder.with_projection(&["n"]).unwrap();
            let batches = read_all(&builder).await.unwrap();
            let values: Vec<_> = batches
                .iter()
                .flat_map(|batch| column::<Int32Array>(batch, "n").iter())
                .collect();
            assert_eq!(values, vec![Some(2025), Some(1970), None]);
            assert!(batches.iter().all(|batch| batch.num_columns() == 1));
            // The raw zero in n must not prune away a matching masked value.
            builder.with_filter(
                PredicateBuilder::new(g.table.schema().fields())
                    .equal("n", Datum::Int(1970))
                    .unwrap(),
            );
            builder.with_projection(&["id"]).unwrap();
            builder.with_limit(1);
            assert_eq!(ids(&read_all(&builder).await.unwrap()), vec![2]);
        }
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_transformed_filter_precedes_mask_user_filter_and_limit() {
    use arrow_array::Date32Array;
    use paimon::spec::DateType;
    for (primary_key, evolution) in [(false, false), (true, false), (false, true)] {
        let schema = |options: &[(&str, &str)]| {
            let mut builder = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::VarChar(VarCharType::string_type()))
                .column("source", DataType::VarChar(VarCharType::string_type()))
                .column("p", DataType::BigInt(BigIntType::new()))
                .column("d", DataType::Date(DateType::new()));
            if primary_key {
                builder = builder.primary_key(["id"]).option("bucket", "1");
            }
            if evolution {
                builder = builder
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true");
            }
            for (key, value) in options {
                builder = builder.option(*key, *value);
            }
            builder.build().unwrap()
        };
        let source = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as Arc<dyn Array>,
            ),
            ("value", Arc::new(StringArray::from(vec!["raw"; 4]))),
            (
                "source",
                Arc::new(StringArray::from(vec![
                    Some("old"),
                    Some("abc"),
                    Some("xyz"),
                    None,
                ])),
            ),
            (
                "p",
                Arc::new(Int64Array::from(vec![i64::MAX, 1, i64::MAX, i64::MAX])),
            ),
            (
                "d",
                Arc::new(Date32Array::from(vec![
                    Some(19782),
                    Some(20087),
                    Some(-1),
                    None,
                ])),
            ),
        ])
        .unwrap();
        let g = written("transformed_filter", schema, vec![source]).await;
        let filter = serde_json::json!({"kind":"COMPOUND","function":"AND","children":[
            {"kind":"LEAF","transform":{"name":"YEAR_OF_WEEK","fieldRef":{"name":"d","type":"DATE","index":99}},"function":"EQUAL","literals":[2025]},
            {"kind":"LEAF","transform":{"name":"SUBSTRING","inputs":[{"name":"source","type":"STRING"},{"name":"p","type":"BIGINT"},1]},"function":"EQUAL","literals":["a"]}
        ]});
        g.set_rules(
            &[filter],
            &[(
                "value",
                serde_json::json!({"name":"CONCAT","inputs":["visible"]}),
            )],
        );
        let mut builder = g.table.new_read_builder();
        builder.with_projection(&["id"]).unwrap();
        builder.with_filter(
            PredicateBuilder::new(g.table.schema().fields())
                .equal("value", Datum::String("visible".into()))
                .unwrap(),
        );
        builder.with_limit(1);
        assert_eq!(ids(&read_all(&builder).await.unwrap()), vec![2]);
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_widens_an_integer_mask() {
    let schema = |options: &[(&str, &str)]| {
        let mut builder = Schema::builder()
            .column("input", DataType::Int(IntType::new()))
            .column("wide", DataType::BigInt(BigIntType::new()));
        for (key, value) in options {
            builder = builder.option(*key, *value);
        }
        builder.build().unwrap()
    };
    let batch = RecordBatch::try_from_iter(vec![
        (
            "input",
            Arc::new(Int32Array::from(vec![Some(i32::MIN), None, Some(i32::MAX)]))
                as Arc<dyn Array>,
        ),
        (
            "wide",
            Arc::new(Int64Array::from(vec![999; 3])) as Arc<dyn Array>,
        ),
    ])
    .unwrap();
    let g = written("widened", schema, vec![batch]).await;
    g.set_rules(
        &[],
        &[(
            "wide",
            serde_json::json!({
                "name": "CAST", "fieldRef": {"index": 0, "name": "input", "type": "INT"},
                "type": "BIGINT",
            }),
        )],
    );
    let mut builder = g.table.new_read_builder();
    builder.with_projection(&["wide"]).unwrap();
    let batches = read_all(&builder).await.unwrap();
    assert!(batches.iter().all(|batch| batch.num_columns() == 1));
    let values: Vec<_> = batches
        .iter()
        .flat_map(|batch| column::<Int64Array>(batch, "wide").iter())
        .collect();
    assert_eq!(
        values,
        vec![Some(i64::from(i32::MIN)), None, Some(i64::from(i32::MAX))]
    );
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_filters_and_masks_the_same_column() {
    for (primary_key, evolution, blob) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, false, true),
        (false, true, true),
    ] {
        let schema = |options: &[(&str, &str)]| {
            let mut builder = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("name", DataType::VarChar(VarCharType::new(255).unwrap()));
            if primary_key {
                builder = builder.primary_key(["id"]).option("bucket", "1");
            }
            if evolution {
                builder = builder
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true");
            }
            if blob {
                builder = builder.column("payload", DataType::Blob(BlobType::new()));
            }
            for (key, value) in options {
                builder = builder.option(*key, *value);
            }
            builder.build().unwrap()
        };
        let mut columns = vec![
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as Arc<dyn Array>,
            ),
            (
                "name",
                Arc::new(StringArray::from(vec![
                    Some("alice"),
                    Some("ALICE"),
                    Some("alice"),
                    None,
                ])) as Arc<dyn Array>,
            ),
        ];
        if blob {
            columns.push((
                "payload",
                Arc::new(LargeBinaryArray::from(vec![None::<&[u8]>; 4])),
            ));
        }
        let g = written(
            "same_column",
            schema,
            vec![RecordBatch::try_from_iter(columns).unwrap()],
        )
        .await;
        g.set_rules(
            &[serde_json::json!({
                "kind": "LEAF", "function": "EQUAL", "literals": ["alice"],
                "transform": {"name": "FIELD_REF", "fieldRef": string_ref(1, "name")},
            })],
            &[("name", upper(1, "name"))],
        );
        assert_eq!(
            id_names(&read_all(&g.table.new_read_builder()).await.unwrap()),
            vec![
                (1, Some("ALICE".to_string())),
                (3, Some("ALICE".to_string()))
            ],
        );
        let predicates = PredicateBuilder::new(g.table.schema().fields());
        for (value, expected) in [("ALICE", vec![3]), ("alice", vec![])] {
            let mut builder = g.table.new_read_builder();
            builder.with_filter(Predicate::And(vec![
                predicates.greater_than("id", Datum::Int(1)).unwrap(),
                predicates
                    .equal("name", Datum::String(value.to_string()))
                    .unwrap(),
            ]));
            builder.with_limit(1);
            if !blob {
                builder.with_projection(&["id"]).unwrap();
            }
            assert_eq!(ids(&read_all(&builder).await.unwrap()), expected);
        }
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_keeps_a_mask_source_in_another_partial_file() {
    let schema = |options: &[(&str, &str)]| {
        let mut builder = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("visible", DataType::VarChar(VarCharType::new(255).unwrap()))
            .column("source", DataType::VarChar(VarCharType::new(255).unwrap()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true");
        for (key, value) in options {
            builder = builder.option(*key, *value);
        }
        builder.build().unwrap()
    };
    let g = written("partial_mask", schema, vec![]).await;
    let mut options = Options::new();
    options.set(
        CatalogOptions::WAREHOUSE,
        format!("file://{}", g._tmp.path().display()),
    );
    let catalog = FileSystemCatalog::new(options).unwrap();
    let plain = catalog.get_table(&g.identifier).await.unwrap();
    let writer = plain.new_write_builder();
    let mut write = writer.new_write().unwrap();
    write
        .with_write_type(vec!["id".into(), "visible".into()])
        .unwrap();
    write
        .write_arrow_batch(
            &RecordBatch::try_from_iter(vec![
                (
                    "id",
                    Arc::new(Int32Array::from(vec![1, 2])) as Arc<dyn Array>,
                ),
                (
                    "visible",
                    Arc::new(StringArray::from(vec!["raw1", "raw2"])) as Arc<dyn Array>,
                ),
            ])
            .unwrap(),
        )
        .await
        .unwrap();
    writer
        .new_commit()
        .commit(write.prepare_commit().await.unwrap())
        .await
        .unwrap();
    let update = RecordBatch::try_from_iter(vec![
        (
            "_ROW_ID",
            Arc::new(Int64Array::from(vec![0, 1])) as Arc<dyn Array>,
        ),
        (
            "source",
            Arc::new(StringArray::from(vec!["alice", "bob"])) as Arc<dyn Array>,
        ),
    ])
    .unwrap();
    let messages = writer
        .new_update()
        .unwrap()
        .update_by_arrow_with_row_id(vec![update])
        .await
        .unwrap();
    writer.new_commit().commit(messages).await.unwrap();

    let plan = plain.new_read_builder().new_scan().plan().await.unwrap();
    let files: Vec<_> = plan
        .splits()
        .iter()
        .flat_map(|split| split.data_files())
        .collect();
    assert_eq!(files.len(), 2);
    assert!(files
        .iter()
        .any(|file| file.write_cols == Some(vec!["source".to_string()])));
    let mut projected = plain.new_read_builder();
    projected.with_projection(&["visible"]).unwrap();
    let plan = projected.new_scan().plan().await.unwrap();
    assert_eq!(
        plan.splits()
            .iter()
            .map(|split| split.data_files().len())
            .sum::<usize>(),
        1
    );
    let write_plan = projected.new_scan().plan_all().await.unwrap();
    assert_eq!(
        write_plan
            .splits()
            .iter()
            .map(|split| split.data_files().len())
            .sum::<usize>(),
        2
    );

    // A projected DE plan need not carry unrelated column slices. Restore
    // against the projection's required files, while validating every supplied
    // file against the full snapshot inventory.
    let mut projected = g.table.new_read_builder();
    projected.with_projection(&["visible"]).unwrap();
    let projected_plan = projected.new_scan().plan().await.unwrap();
    let transported = read_path_completion::transport(&projected_plan);
    let reader = projected.new_read().unwrap();
    let restored = reader.authorize_splits(&transported).await.unwrap();
    let rows = reader
        .to_arrow(&restored)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 2);

    g.set_rules(
        &[],
        &[("visible", field_ref_mask(2, "source", "VARCHAR(255)"))],
    );
    let mut protected = g.table.new_read_builder();
    protected.with_projection(&["visible"]).unwrap();
    let mut transported =
        read_path_completion::transport(&protected.new_scan().plan().await.unwrap());
    assert_eq!(transported.len(), 1);
    let mut value = serde_json::to_value(&transported[0]).unwrap();
    let files = value["data_files"].as_array_mut().unwrap();
    files.retain(|file| file["_WRITE_COLS"] != serde_json::json!(["source"]));
    transported[0] = serde_json::from_value(value).unwrap();
    assert!(protected
        .new_read()
        .unwrap()
        .authorize_splits(&transported)
        .await
        .is_err());

    for filtered in [false, true] {
        let mut builder = g.table.new_read_builder();
        builder.with_projection(&["visible"]).unwrap();
        if filtered {
            builder.with_filter(
                PredicateBuilder::new(g.table.schema().fields())
                    .equal("visible", Datum::String("bob".to_string()))
                    .unwrap(),
            );
            builder.with_limit(1);
        }
        let batches = read_all(&builder).await.unwrap();
        assert!(batches.iter().all(|batch| batch.num_columns() == 1));
        let values: Vec<_> = batches
            .iter()
            .flat_map(|batch| column::<StringArray>(batch, "visible").iter())
            .collect();
        assert_eq!(
            values,
            if filtered {
                vec![Some("bob")]
            } else {
                vec![Some("alice"), Some("bob")]
            }
        );
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_masks_a_column_and_leaves_the_others_raw() {
    let g = written(
        "masked",
        people,
        vec![people_batch(&[(1, "alice"), (2, "carol")])],
    )
    .await;
    let name = || string_ref(1, "name");
    for (mask, expected) in [
        (serde_json::json!({"name": "NULL"}), [None, None]),
        (upper(1, "name"), [Some("ALICE"), Some("CAROL")]),
        // Arrow strings do not enforce VARCHAR width.
        (
            serde_json::json!({"name": "CAST", "fieldRef": name(), "type": "VARCHAR(3)"}),
            [Some("ali"), Some("car")],
        ),
        (
            serde_json::json!({"name": "CONCAT", "inputs": ["user-", name()]}),
            [Some("user-alice"), Some("user-carol")],
        ),
    ] {
        g.set_rules(&[], &[("name", mask.clone())]);
        assert_eq!(
            id_names(&read_all(&g.table.new_read_builder()).await.unwrap()),
            vec![
                (1, expected[0].map(String::from)),
                (2, expected[1].map(String::from))
            ],
            "{mask}"
        );
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_filters_a_masked_column_on_its_masked_value() {
    let g = written(
        "upper",
        people,
        vec![people_batch(&[(1, "alice"), (2, "bob")])],
    )
    .await;
    g.set_rules(&[], &[("name", upper(1, "name"))]);
    let name_is = |value: &str| {
        PredicateBuilder::new(g.table.schema().fields())
            .equal("name", Datum::String(value.to_string()))
            .unwrap()
    };

    // Raw bounds exclude 'ALICE'; masked predicates must not prune on them.
    let mut masked = g.table.new_read_builder();
    masked.with_filter(name_is("ALICE"));
    assert_eq!(
        id_names(&read_all(&masked).await.unwrap()),
        vec![(1, Some("ALICE".to_string()))]
    );
    masked.with_projection(&["id"]).unwrap();
    assert_eq!(ids(&read_all(&masked).await.unwrap()), vec![1]);

    let mut raw = g.table.new_read_builder();
    raw.with_filter(name_is("alice"));
    assert!(read_all(&raw)
        .await
        .unwrap()
        .iter()
        .all(|b| b.num_rows() == 0));
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_does_not_prune_buckets_on_a_masked_bucket_key() {
    // Bucket index 0 names `name`, while schema index 0 names `id`.
    let schema = |options: &[(&str, &str)]| {
        let mut all = vec![("bucket", "4"), ("bucket-key", "name")];
        all.extend_from_slice(options);
        people(&all)
    };
    let g = written("bucketed", schema, vec![people_rows(1..=10)]).await;
    g.set_rules(&[], &[("name", upper(1, "name"))]);
    for (id, name) in (1..=10).zip(NAMES) {
        let mut builder = g.table.new_read_builder();
        builder.with_filter(
            PredicateBuilder::new(g.table.schema().fields())
                .equal("name", Datum::String(name.to_uppercase()))
                .unwrap(),
        );
        assert_eq!(
            id_names(&read_all(&builder).await.unwrap()),
            vec![(id, Some(name.to_uppercase()))],
            "the raw value's bucket is not the masked value's"
        );
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_chunk_shuffle_with_partition_filters() {
    for evolution in [false, true] {
        let schema = |options: &[(&str, &str)]| {
            let mut builder = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("name", DataType::VarChar(VarCharType::new(255).unwrap()))
                .partition_keys(["name"]);
            if evolution {
                builder = builder
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true");
            }
            for (key, value) in options {
                builder = builder.option(*key, *value);
            }
            builder.build().unwrap()
        };
        let g = written(
            "partition_shuffle",
            schema,
            vec![people_batch(&[
                (1, "eng"),
                (2, "eng"),
                (3, "ops"),
                (4, "eng"),
                (5, "ops"),
                (6, "eng"),
            ])],
        )
        .await;
        let predicates = PredicateBuilder::new(g.table.schema().fields());
        let partition = predicates
            .equal("name", Datum::String("eng".into()))
            .unwrap();
        for (filters, masks, expected) in [
            (vec![], vec![], vec![1, 2, 4, 6]),
            (
                vec![],
                vec![("id", field_ref_mask(0, "id", "INT"))],
                vec![1, 2, 4, 6],
            ),
            (
                vec![int_leaf(0, "id", "GREATER_THAN", 1)],
                vec![],
                vec![2, 4, 6],
            ),
        ] {
            g.set_rules(&filters, &masks);
            let mut read = g.table.new_read_builder();
            read.with_projection(&["id"])
                .unwrap()
                .with_filter(partition.clone());
            let scan = read
                .new_scan()
                .with_chunk_shuffle(7, 2)
                .expect("partition-only filters must allow chunk shuffle");
            let plan = scan.plan().await.unwrap();
            assert_eq!(plan.splits().len(), 2);
            assert!(plan
                .splits()
                .iter()
                .all(|split| split.partition().get_string(0).unwrap() == "eng"));
            let batches: Vec<RecordBatch> = read
                .new_read()
                .unwrap()
                .to_arrow(plan.splits())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert_eq!(ids(&batches), expected, "evolution={evolution}");
        }

        let data = predicates.greater_than("id", Datum::Int(2)).unwrap();
        for filter in [
            data.clone(),
            Predicate::and(vec![partition.clone(), data.clone()]),
            Predicate::or(vec![partition.clone(), data]),
        ] {
            let mut read = g.table.new_read_builder();
            read.with_filter(filter);
            let error = read.new_scan().with_chunk_shuffle(7, 2).unwrap_err();
            assert!(
                matches!(error, paimon::Error::Unsupported { ref message }
                if message.contains("only supports partition predicates")),
                "{error:?}"
            );
        }

        g.set_rules(&[], &[("name", upper(1, "name"))]);
        let mut read = g.table.new_read_builder();
        read.with_filter(
            predicates
                .equal("name", Datum::String("ENG".into()))
                .unwrap(),
        );
        let scan = read.new_scan().with_chunk_shuffle(7, 2).unwrap();
        let result = scan.plan().await;
        let error = result.unwrap_err();
        assert!(
            matches!(error, paimon::Error::Unsupported { ref message }
            if message.contains("unmasked partition predicates")),
            "{error:?}"
        );
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_filters_masked_partition_values() {
    for data_evolution in [false, true] {
        let schema = |options: &[(&str, &str)]| {
            let mut builder = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("dept", DataType::VarChar(VarCharType::new(255).unwrap()))
                .column("src", DataType::VarChar(VarCharType::new(255).unwrap()))
                .column("region", DataType::VarChar(VarCharType::new(255).unwrap()))
                .partition_keys(["dept", "region"]);
            if data_evolution {
                builder = builder
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true");
            }
            for (key, value) in options {
                builder = builder.option(*key, *value);
            }
            builder.build().unwrap()
        };
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as arrow_array::ArrayRef,
            ),
            (
                "dept",
                Arc::new(StringArray::from(vec![
                    Some("eng"),
                    Some("ops"),
                    Some("eng"),
                    None,
                ])) as arrow_array::ArrayRef,
            ),
            (
                "src",
                Arc::new(StringArray::from(vec![
                    Some("OPS"),
                    Some("ENG"),
                    Some("HR"),
                    None,
                ])) as arrow_array::ArrayRef,
            ),
            (
                "region",
                Arc::new(StringArray::from(vec!["east", "east", "west", "east"]))
                    as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        let g = written("by_dept", schema, vec![batch]).await;
        let predicates = PredicateBuilder::new(g.table.schema().fields());
        let equals = |column: &str, value: &str| {
            predicates
                .equal(column, Datum::String(value.into()))
                .unwrap()
        };
        for (mask, expected, nulls) in [
            (upper(1, "dept"), vec![1, 3], vec![4]),
            (field_ref_mask(2, "src", "VARCHAR(255)"), vec![2], vec![4]),
            (
                serde_json::json!({"name": "NULL"}),
                vec![],
                vec![1, 2, 3, 4],
            ),
        ] {
            g.set_rules(&[], &[("dept", mask)]);
            for projection in [vec!["id", "dept"], vec!["id"]] {
                let mut read = g.table.new_read_builder();
                read.with_projection(&projection)
                    .unwrap()
                    .with_filter(equals("dept", "ENG"));
                let batches = read_all(&read).await.unwrap();
                assert_eq!(ids(&batches), expected);
                if projection.len() == 2 {
                    for batch in &batches {
                        assert!(column::<StringArray>(batch, "dept")
                            .iter()
                            .all(|value| value == Some("ENG")));
                    }
                }
            }
            let mut disjunction = expected.clone();
            disjunction.push(3);
            disjunction.sort_unstable();
            disjunction.dedup();
            for (predicate, expected) in [
                (equals("dept", "eng"), vec![]),
                (predicates.is_null("dept").unwrap(), nulls),
                (
                    paimon::spec::Predicate::or(vec![
                        equals("dept", "ENG"),
                        equals("region", "west"),
                    ]),
                    disjunction,
                ),
            ] {
                let mut read = g.table.new_read_builder();
                read.with_projection(&["id"])
                    .unwrap()
                    .with_filter(predicate);
                assert_eq!(ids(&read_all(&read).await.unwrap()), expected);
            }

            let mut limited = g.table.new_read_builder();
            limited
                .with_projection(&["id"])
                .unwrap()
                .with_filter(paimon::spec::Predicate::and(vec![
                    equals("dept", "ENG"),
                    equals("region", "east"),
                ]))
                .with_limit(1);
            let plan = limited.new_scan().plan().await.unwrap();
            let scan_stats = plan.stats().clone();
            assert_eq!(scan_stats.limit, None);
            assert!(plan
                .splits()
                .iter()
                .all(|split| split.partition().get_string(1).unwrap() == "east"));
            let rows: Vec<RecordBatch> = limited
                .new_read()
                .unwrap()
                .to_arrow(plan.splits())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let expected: Vec<_> = expected.into_iter().filter(|id| *id != 3).take(1).collect();
            assert_eq!(ids(&rows), expected);
            limited.with_limit(0);
            assert!(ids(&read_all(&limited).await.unwrap()).is_empty());
        }

        // Unrestricted users still get raw partition pruning and its limit.
        g.set_rules(&[], &[]);
        let mut plain = g.table.new_read_builder();
        plain
            .with_projection(&["id"])
            .unwrap()
            .with_filter(equals("dept", "eng"));
        assert_eq!(ids(&read_all(&plain).await.unwrap()), vec![1, 3]);
        plain.with_limit(1);
        let plan = plain.new_scan().plan().await.unwrap();
        let scan_stats = plan.stats().clone();
        assert_eq!(scan_stats.limit, Some(1));
        assert!(!plan.splits().is_empty());
        let rows = ids(&read_all(&plain).await.unwrap());
        assert_eq!(rows.len(), 1);
        assert!([1, 3].contains(&rows[0]));

        g.ctx
            .server
            .set_column_auth("default", "by_dept", vec!["id".to_string()]);
        assert_forbidden(read_all(&plain).await.unwrap_err());
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_asks_about_the_projection_and_the_columns_filters_read() {
    let g = written("scoped", people, vec![people_rows(1..=3)]).await;
    g.ctx
        .server
        .set_column_auth("default", "scoped", vec!["id".to_string()]);

    let mut id_only = g.table.new_read_builder();
    id_only.with_projection(&["id"]).unwrap();
    assert_eq!(ids(&read_all(&id_only).await.unwrap()), vec![1, 2, 3]);

    let mut with_name = g.table.new_read_builder();
    with_name.with_projection(&["id", "name"]).unwrap();
    assert_forbidden(read_all(&with_name).await.unwrap_err());

    let mut filtered = g.table.new_read_builder();
    filtered.with_projection(&["id"]).unwrap().with_filter(
        PredicateBuilder::new(g.table.schema().fields())
            .equal("name", Datum::String("bob".to_string()))
            .unwrap(),
    );
    assert_forbidden(read_all(&filtered).await.unwrap_err());

    assert_forbidden(read_all(&g.table.new_read_builder()).await.unwrap_err());

    // The order of a select is not part of what it asks.
    let asked: Vec<Option<std::collections::BTreeSet<String>>> = g
        .ctx
        .server
        .auth_selects("default", "scoped")
        .into_iter()
        .map(|select| select.map(|columns| columns.into_iter().collect()))
        .collect();
    let select = |columns: &[&str]| Some(columns.iter().map(|c| c.to_string()).collect());
    assert_eq!(
        asked,
        vec![
            select(&["id"]),
            select(&["id", "name"]),
            select(&["id", "name"]),
            None
        ]
    );
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_refuses_a_read_wider_than_its_plan() {
    let g = written("narrow", people, vec![people_rows(1..=10)]).await;
    let mut planned = g.table.new_read_builder();
    planned.with_projection(&["id"]).unwrap();
    let mut filtered = g.table.new_read_builder();
    filtered.with_projection(&["id"]).unwrap().with_filter(
        PredicateBuilder::new(g.table.schema().fields())
            .equal("name", Datum::String("bob".to_string()))
            .unwrap(),
    );
    let wider = [g.table.new_read_builder(), filtered];

    // Scoped once under a row filter, once by a column permission alone.
    g.set_rules(&[int_leaf(0, "id", "GREATER_THAN", 6)], &[]);
    let under_rules = planned.new_scan().plan().await.unwrap();
    g.set_rules(&[], &[]);
    g.ctx
        .server
        .set_column_auth("default", "narrow", vec!["id".to_string()]);
    let under_permission = planned.new_scan().plan().await.unwrap();

    for (plan, admitted) in [(under_rules, 4), (under_permission, 10)] {
        let read: Vec<RecordBatch> = planned
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(ids(&read).len(), admitted);
        for builder in &wider {
            let Err(err) = builder.new_read().unwrap().to_arrow(plan.splits()) else {
                panic!("'name' was never authorized");
            };
            assert!(
                matches!(err, paimon::Error::Unsupported { ref message }
                    if message.contains("query-auth.enabled")
                        && message.contains("outside the columns")),
                "{err:?}"
            );
        }
    }
}

/// A leaf `"id"` built on `score`'s index, or on `id` with another type.
fn disagreeing_leaves() -> [Predicate; 2] {
    let leaf = |index: usize, data_type: DataType, literal: Datum| Predicate::Leaf {
        column: "id".to_string(),
        index,
        data_type,
        op: PredicateOperator::Eq,
        literals: vec![literal],
    };
    [
        leaf(2, DataType::Int(IntType::new()), Datum::Int(20)),
        leaf(0, DataType::BigInt(BigIntType::new()), Datum::Long(2)),
    ]
}

fn assert_disagreeing_leaf(err: paimon::Error) {
    assert!(
        matches!(err, paimon::Error::Unsupported { ref message }
            if message.contains("query-auth.enabled")
                && message.contains("another field by index or type")),
        "{err:?}"
    );
}

/// Readers resolve a leaf by its index, so its name must not stand in for it.
#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_refuses_a_filter_whose_name_and_index_disagree() {
    let g = scores().await;
    g.ctx
        .server
        .set_column_auth("default", "scores", vec!["id".to_string()]);
    let mut planned = g.table.new_read_builder();
    planned.with_projection(&["id"]).unwrap();
    let plan = planned.new_scan().plan().await.unwrap();

    for leaf in disagreeing_leaves() {
        let mut filtered = g.table.new_read_builder();
        filtered.with_projection(&["id"]).unwrap().with_filter(leaf);
        // Planned clean, read with the leaf.
        let Err(err) = filtered.new_read().unwrap().to_arrow(plan.splits()) else {
            panic!("the leaf reads a column no grant covered");
        };
        assert_disagreeing_leaf(err);
        assert_disagreeing_leaf(read_all(&filtered).await.unwrap_err());
    }
}

/// A partition-only conjunct prunes by index and never reaches the read.
#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_refuses_a_partition_filter_whose_name_and_index_disagree() {
    let day = || DataType::VarChar(VarCharType::new(10).unwrap());
    let schema = |options: &[(&str, &str)]| {
        let mut builder = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("dt", day())
            .partition_keys(["dt"]);
        for (key, value) in options {
            builder = builder.option(*key, *value);
        }
        builder.build().unwrap()
    };
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, true),
            ArrowField::new("dt", ArrowDataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    )
    .unwrap();
    let g = written("by_day", schema, vec![batch]).await;
    g.ctx
        .server
        .set_column_auth("default", "by_day", vec!["id".to_string()]);

    // A range stays a predicate; an equality would pin every partition key.
    let mut filtered = g.table.new_read_builder();
    filtered
        .with_projection(&["id"])
        .unwrap()
        .with_filter(Predicate::Leaf {
            column: "id".to_string(),
            index: 1,
            data_type: day(),
            op: PredicateOperator::Gt,
            literals: vec![Datum::String("a".to_string())],
        });
    assert_disagreeing_leaf(read_all(&filtered).await.unwrap_err());
}

/// A primary-key table whose second commit updates keys 1 and 2.
async fn scores() -> Guarded {
    let schema = |options: &[(&str, &str)]| {
        let mut builder = Schema::builder()
            .column("id", DataType::Int(IntType::with_nullable(false)))
            .column("name", DataType::VarChar(VarCharType::new(255).unwrap()))
            .column("score", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1");
        for (key, value) in options {
            builder = builder.option(*key, *value);
        }
        builder.build().unwrap()
    };
    let batch = |rows: &[(i32, &str, i32)]| {
        RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("name", ArrowDataType::Utf8, true),
                ArrowField::new("score", ArrowDataType::Int32, true),
            ])),
            vec![
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    };
    written(
        "scores",
        schema,
        vec![
            batch(&[(1, "alice", 10), (2, "bob", 50), (3, "carol", 90)]),
            batch(&[(1, "alicia", 80), (2, "bobby", 20)]),
        ],
    )
    .await
}

fn score_rows(batches: &[RecordBatch]) -> Vec<(i32, String, i32)> {
    let mut rows: Vec<(i32, String, i32)> = batches
        .iter()
        .flat_map(|b| {
            let ids = column::<Int32Array>(b, "id");
            let names = column::<StringArray>(b, "name");
            let scores = column::<Int32Array>(b, "score");
            (0..b.num_rows())
                .map(|r| (ids.value(r), names.value(r).to_string(), scores.value(r)))
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort();
    rows
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_filters_the_merged_primary_key_row() {
    let g = scores().await;
    g.set_rules(&[int_leaf(2, "score", "GREATER_THAN", 30)], &[]);
    // Filtering each commit before the merge would bring back bob's first row.
    assert_eq!(
        score_rows(&read_all(&g.table.new_read_builder()).await.unwrap()),
        vec![(1, "alicia".to_string(), 80), (3, "carol".to_string(), 90)]
    );
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_masks_the_merged_primary_key_row() {
    let g = scores().await;
    g.set_rules(
        &[int_leaf(2, "score", "GREATER_THAN", 30)],
        &[("name", upper(1, "name"))],
    );
    assert_eq!(
        score_rows(&read_all(&g.table.new_read_builder()).await.unwrap()),
        vec![(1, "ALICIA".to_string(), 80), (3, "CAROL".to_string(), 90)]
    );
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_refuses_a_restricted_primary_key_audit_log_read() {
    let g = scores().await;
    g.set_rules(
        &[int_leaf(2, "score", "GREATER_THAN", 30)],
        &[("name", upper(1, "name"))],
    );
    // An audit scan is refused at planning, but ordinary splits still carry
    // the grant to a directly built audit read.
    let builder = g.table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let audit = paimon::table::AuditLogRead::new(builder.new_read().unwrap()).unwrap();
    // It builds its primary-key readers itself, so it must not return raw rows.
    let Err(err) = audit.to_arrow(plan.splits()) else {
        panic!("a restricted primary-key audit read must be refused")
    };
    assert_refused(err);
}

#[tokio::test]
async fn test_rest_catalog_manages_permissions_end_to_end() {
    let ctx = setup_catalog(vec!["default"]).await;
    let resource = PermissionResource::table("default", "orders");
    let assignment =
        PermissionAssignment::new(resource.clone(), "select", "analyst", None, None).unwrap();

    ctx.catalog.grant_permission(&assignment).await.unwrap();
    let page = ctx
        .catalog
        .list_permissions_paged(&ListPermissionsRequest::new(resource.clone()))
        .await
        .unwrap();
    assert_eq!(page.elements, vec![assignment]);

    ctx.catalog
        .revoke_permission(&resource, "SELECT", "analyst")
        .await
        .unwrap();
    let page = ctx
        .catalog
        .list_permissions_paged(&ListPermissionsRequest::new(resource))
        .await
        .unwrap();
    assert!(page.elements.is_empty());
}

#[tokio::test]
async fn test_rest_catalog_manages_policies_end_to_end() {
    let ctx = setup_catalog(vec!["default"]).await;
    let identifier = Identifier::new("default", "orders");
    ctx.catalog
        .create_table(&identifier, test_schema(), false)
        .await
        .unwrap();
    let resource = PermissionResource::table("default", "orders");
    let predicate = r#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"id","type":"BIGINT"}},"function":"EQUAL","literals":[1]}"#;
    let policy = DataPolicy::new_row_filter(
        resource.clone(),
        RowFilter::new(predicate).unwrap(),
        "analyst",
    )
    .unwrap();

    ctx.catalog.create_policy(&policy).await.unwrap();
    let page = ctx
        .catalog
        .list_policies_paged(&ListPoliciesRequest::new(resource.clone()))
        .await
        .unwrap();
    assert_eq!(page.elements, vec![policy]);

    ctx.catalog
        .drop_policy(&resource, PolicyType::RowFilter, "analyst", None, false)
        .await
        .unwrap();
    let page = ctx
        .catalog
        .list_policies_paged(&ListPoliciesRequest::new(resource))
        .await
        .unwrap();
    assert!(page.elements.is_empty());
}

#[tokio::test]
async fn test_branch_write_copy_loads_catalog_schema_with_distinct_identity() {
    let ctx = setup_catalog(vec!["default"]).await;
    let path = "memory:/branch-write";
    ctx.server
        .add_table_with_schema("default", "t", test_schema(), path);
    let branch_schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .option("target-file-row-num", "2")
        .build()
        .unwrap();
    ctx.server
        .add_table_with_schema("default", "t$branch_dev", branch_schema.clone(), path);
    ctx.server
        .set_table_schema_id("default", "t$branch_dev", branch_schema, 7);
    ctx.server
        .set_table_uuid("default", "t$branch_dev", "branch-t");
    let main = ctx
        .catalog
        .get_table(&Identifier::new("default", "t"))
        .await
        .unwrap();
    let branch = main.copy_with_branch("dev").await.unwrap();
    assert_eq!(branch.branch(), "dev");
    assert_eq!(branch.schema().id(), 7);
    assert_eq!(branch.schema().fields()[1].name(), "value");
    assert_eq!(branch.location(), main.location());
    assert!(branch.schema_manager().latest().await.unwrap().is_none());
    let mut writer = branch.new_write_builder().new_write().unwrap();
    let data = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from(vec![1])) as arrow_array::ArrayRef,
        ),
        (
            "value",
            Arc::new(Int32Array::from(vec![10])) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    writer.write_arrow_batch(&data).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].new_files[0].schema_id, 7);
    // Branch resolution must retain the REST environment so switching back
    // loads the catalog's main schema instead of looking for a schema file.
    let main_again = branch.copy_with_branch("main").await.unwrap();
    assert_eq!(main_again.branch(), "main");
    assert_eq!(main_again.schema().id(), 0);
    assert_eq!(main_again.schema().fields()[1].name(), "name");
    assert!(main.copy_with_branch("missing").await.is_err());
}

#[tokio::test]
async fn test_branch_write_copy_rejects_replaced_source_identity_or_location() {
    let ctx = setup_catalog(vec!["default"]).await;
    let path = "memory:/branch-identity";
    ctx.server
        .add_table_with_schema("default", "t", test_schema(), path);
    ctx.server
        .add_table_with_schema("default", "t$branch_dev", test_schema(), path);
    ctx.server
        .set_table_uuid("default", "t$branch_dev", "branch-t");
    let main = ctx
        .catalog
        .get_table(&Identifier::new("default", "t"))
        .await
        .unwrap();
    let branch = main.copy_with_branch("dev").await.unwrap();
    ctx.server
        .set_table_uuid("default", "t$branch_dev", "recreated-branch");
    let error = branch.copy_with_branch("main").await.unwrap_err();
    assert!(
        error.to_string().contains("now resolves to uuid"),
        "{error}"
    );
    ctx.server.add_table_with_schema(
        "default",
        "t$branch_dev",
        test_schema(),
        "memory:/replacement",
    );
    ctx.server
        .set_table_uuid("default", "t$branch_dev", "branch-t");
    let error = branch.copy_with_branch("main").await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("no longer belongs to the loaded table"),
        "{error}"
    );
}

/// Explicit selectors are scan-only and must not turn into masked row filters.
#[cfg(not(windows))]
#[tokio::test]
async fn test_query_auth_explicit_partition_selector() {
    for data_evolution in [false, true] {
        let schema = |options: &[(&str, &str)]| {
            let mut builder = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("dept", DataType::VarChar(VarCharType::new(255).unwrap()))
                .column("region", DataType::VarChar(VarCharType::new(255).unwrap()))
                .partition_keys(["region", "dept"]);
            if data_evolution {
                builder = builder
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true");
            }
            for (key, value) in options {
                builder = builder.option(*key, *value);
            }
            builder.build().unwrap()
        };
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as arrow_array::ArrayRef,
            ),
            (
                "dept",
                Arc::new(StringArray::from(vec!["eng", "ops", "eng", "ops"]))
                    as arrow_array::ArrayRef,
            ),
            (
                "region",
                Arc::new(StringArray::from(vec!["east", "east", "west", "west"]))
                    as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        let g = written("explicit_parts", schema, vec![batch]).await;
        let predicates = PredicateBuilder::new(g.table.schema().fields());
        let equal = |field: &str, value: &str| {
            predicates
                .equal(field, Datum::String(value.into()))
                .unwrap()
        };
        g.set_rules(&[], &[("dept", upper(1, "dept"))]);
        let mut read = g.table.new_read_builder();
        read.with_projection(&["id"])
            .unwrap()
            .with_filter(equal("dept", "ENG"))
            .with_partition_filter(Some(equal("region", "east")))
            .unwrap()
            .with_limit(1);
        let plan = read.new_scan().plan().await.unwrap();
        assert_eq!(plan.splits().len(), 2);
        assert_eq!(ids(&read_all(&read).await.unwrap()), [1]);
        let selected = g.ctx.server.auth_selects("default", "explicit_parts");
        assert!(selected.iter().all(|select| {
            let mut fields = select.clone().unwrap();
            fields.sort();
            fields == ["dept", "id", "region"]
        }));

        // A mask on another partition key must not reject an unmasked selector.
        let mut selector_only = g.table.new_read_builder();
        selector_only
            .with_projection(&["id"])
            .unwrap()
            .with_partition_filter(Some(equal("region", "west")))
            .unwrap();
        assert_eq!(ids(&read_all(&selector_only).await.unwrap()), [3, 4]);

        // A selector on a masked key is unsafe even with an empty result/LIMIT 0.
        for limit in [0, 1] {
            let mut masked = g.table.new_read_builder();
            masked
                .with_projection(&["id"])
                .unwrap()
                .with_limit(limit)
                .with_partition_filter(Some(equal("dept", "missing")))
                .unwrap();
            let error = masked.new_scan().plan().await.unwrap_err();
            assert!(
                error.to_string().contains("partition key 'dept' is masked"),
                "{error}"
            );
        }
        // Validate names before equality predicates become opaque partition sets.
        let forged = Predicate::Leaf {
            column: "id".into(),
            index: 1,
            data_type: g.table.schema().fields()[1].data_type().clone(),
            op: PredicateOperator::Eq,
            literals: vec![Datum::String("eng".into())],
        };
        assert_disagreeing_leaf(
            g.table
                .new_read_builder()
                .with_partition_filter(Some(forged))
                .unwrap_err(),
        );

        // An explicit scan-only operand must be included in column authorization.
        g.set_rules(&[], &[]);
        g.ctx
            .server
            .set_column_auth("default", "explicit_parts", vec!["id".into()]);
        assert_forbidden(selector_only.new_scan().plan().await.unwrap_err());
    }
}

#[cfg(not(windows))]
#[path = "rest_catalog/authorized_snapshot_scans.rs"]
mod authorized_snapshot_scans;

#[cfg(not(windows))]
#[path = "rest_catalog/merge_sources.rs"]
mod merge_sources;

#[path = "rest_catalog/read_path_completion.rs"]
mod read_path_completion;

#[cfg(not(windows))]
#[path = "rest_catalog/auto_compact_review.rs"]
mod auto_compact_review;

#[path = "rest_catalog/row_id_schema.rs"]
mod row_id_schema;
