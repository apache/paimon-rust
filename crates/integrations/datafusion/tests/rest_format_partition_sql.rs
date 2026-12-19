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

mod common;

#[path = "../../../paimon/tests/mock_server.rs"]
mod mock_server;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
use paimon::api::ConfigResponse;
use paimon::catalog::{Catalog, Identifier, RESTCatalog};
use paimon::spec::{
    BigIntType, BooleanType, DataType, DateType, DecimalType, DoubleType, FloatType, IntType,
    Schema, VarCharType,
};
use paimon::{CatalogOptions, Options};
use paimon_datafusion::SQLContext;
use parquet::arrow::ArrowWriter;
use tempfile::TempDir;

use mock_server::{start_mock_server, RESTServer};

const DATABASE: &str = "default";
const TABLE: &str = "events";
const TABLE_NAME: &str = "paimon.default.events";
const WAREHOUSE: &str = "test_warehouse";

async fn setup_rest_table(temp_dir: &TempDir, schema: Schema) -> (RESTServer, SQLContext) {
    let server = start_mock_server(
        WAREHOUSE.to_string(),
        temp_dir.path().to_string_lossy().into_owned(),
        ConfigResponse::new(HashMap::from([(
            CatalogOptions::PREFIX.to_string(),
            "mock-test".to_string(),
        )])),
        vec![DATABASE.to_string()],
    )
    .await;
    server.add_table_with_schema(
        DATABASE,
        TABLE,
        schema,
        &format!("file://{}", temp_dir.path().display()),
    );
    server.set_table_external(DATABASE, TABLE, false);

    let catalog = rest_catalog(&server).await;
    let mut context = SQLContext::new();
    context.register_catalog("paimon", catalog).await.unwrap();
    (server, context)
}

async fn rest_catalog(server: &RESTServer) -> Arc<RESTCatalog> {
    let mut options = Options::new();
    options.set(CatalogOptions::URI, server.url().unwrap());
    options.set(CatalogOptions::WAREHOUSE, WAREHOUSE);
    options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
    options.set(CatalogOptions::TOKEN, "test-token");
    Arc::new(RESTCatalog::new(options, true).await.unwrap())
}

fn format_table_schema(partition_columns: &[(&str, DataType)]) -> Schema {
    let partition_keys = partition_columns
        .iter()
        .map(|(name, _)| (*name).to_string())
        .collect::<Vec<_>>();
    partition_columns
        .iter()
        .fold(Schema::builder(), |builder, (name, data_type)| {
            builder.column(*name, data_type.clone())
        })
        .column("id", DataType::BigInt(BigIntType::new()))
        .partition_keys(partition_keys)
        .option("type", "format-table")
        .option("file.format", "parquet")
        .option("metastore.partitioned-table", "true")
        .build()
        .unwrap()
}

fn varchar() -> DataType {
    DataType::VarChar(VarCharType::new(255).unwrap())
}

/// A `(dt, hh)` table with the given partitions added through ADD PARTITION.
async fn dt_hh_table(partitions: &[(&str, &str)]) -> (TempDir, RESTServer, SQLContext) {
    let temp_dir = tempfile::tempdir().unwrap();
    let schema = format_table_schema(&[("dt", varchar()), ("hh", varchar())]);
    let (server, context) = setup_rest_table(&temp_dir, schema).await;
    for (dt, hh) in partitions {
        common::exec(
            &context,
            &format!(
                "ALTER TABLE {TABLE_NAME} ADD IF NOT EXISTS PARTITION (dt = '{dt}', hh = '{hh}')"
            ),
        )
        .await;
    }
    (temp_dir, server, context)
}

async fn show_partitions(context: &SQLContext, partition_clause: &str) -> Vec<String> {
    let batches = context
        .sql(&format!("SHOW PARTITIONS {TABLE_NAME}{partition_clause}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| common::string_value(batch.column(0), row).to_string())
        })
        .collect()
}

fn spec(values: &[(&str, &str)]) -> HashMap<String, String> {
    values
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

const UNKNOWN: i64 = paimon::spec::Partition::UNKNOWN;

/// The partitions the catalog holds, by partition name with keys in name order.
fn partition_statistics(server: &RESTServer) -> HashMap<String, paimon::spec::Partition> {
    server
        .table_partitions(DATABASE, TABLE)
        .into_iter()
        .map(|partition| {
            let mut entries = partition.spec.iter().collect::<Vec<_>>();
            entries.sort();
            let name = entries
                .into_iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect::<Vec<_>>()
                .join("/");
            (name, partition)
        })
        .collect()
}

fn counts(partition: &paimon::spec::Partition) -> (i64, i64) {
    (partition.record_count, partition.file_count)
}

fn write_ids(directory: &Path, ids: &[i64]) {
    write_ids_file(&directory.join("part-0.parquet"), ids);
}

fn write_ids_file(path: &Path, ids: &[i64]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        ArrowDataType::Int64,
        true,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(ids.to_vec()))],
    )
    .unwrap();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

async fn ids(context: &SQLContext, sql: &str) -> Vec<i64> {
    let mut ids = Vec::new();
    for batch in context.sql(sql).await.unwrap().collect().await.unwrap() {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(values.iter().flatten());
    }
    ids.sort_unstable();
    ids
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_partition_commands_update_rest_metadata_and_directories() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (_server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;

    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'a') PARTITION (dt = 'b')"),
    )
    .await;
    assert_eq!(show_partitions(&context, "").await, ["dt=a", "dt=b"]);
    assert_eq!(
        show_partitions(&context, " PARTITION (dt = 'b')").await,
        ["dt=b"]
    );
    assert!(temp_dir.path().join("dt=a").is_dir());

    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} DROP PARTITION (dt = 'a')"),
    )
    .await;
    assert_eq!(show_partitions(&context, "").await, ["dt=b"]);
    assert!(!temp_dir.path().join("dt=a").exists());
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_partition_maintenance_rejects_shadowed_temporary_targets() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'a')"),
    )
    .await;
    write_ids_file(&temp_dir.path().join("dt=a/part-0.parquet"), &[1, 2]);
    std::fs::create_dir_all(temp_dir.path().join("dt=discovered")).unwrap();
    let before = partition_statistics(&server);
    common::exec(
        &context,
        &format!("CREATE TEMPORARY VIEW {TABLE_NAME} AS SELECT 99 AS id"),
    )
    .await;

    for (sql, operation) in [
        (
            format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'b')"),
            "ALTER TABLE",
        ),
        (
            format!("MSCK REPAIR TABLE {TABLE_NAME} ADD PARTITIONS"),
            "MSCK REPAIR TABLE",
        ),
        (
            format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS"),
            "ANALYZE TABLE",
        ),
    ] {
        common::assert_sql_error(
            &context,
            &sql,
            &format!("{operation} on temporary tables or views is not supported"),
        )
        .await;
    }
    assert_eq!(partition_statistics(&server), before);
    assert!(!temp_dir.path().join("dt=b").exists());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_partition_literals() {
    let temp_dir = tempfile::tempdir().unwrap();
    let schema = format_table_schema(&[
        ("dt", DataType::Date(DateType::new())),
        ("month", DataType::Int(IntType::new())),
        ("active", DataType::Boolean(BooleanType::new())),
        ("label", varchar()),
    ]);
    let (_server, context) = setup_rest_table(&temp_dir, schema).await;

    // Literals are read with the column type the way Java reads partition strings. Each case adds
    // a partition, checks its name and directory, and drops it again with the same literals.
    for (literals, name, directory) in [
        // A typed DATE, a zero-padded INT, a boolean in capitals and a number for a string
        // column. DATE directories hold Unix epoch days.
        (
            "dt = DATE '2026-07-22', month = '01', active = 'TRUE', label = 20260722",
            "dt=2026-07-22/month=1/active=true/label=20260722",
            "dt=20656/month=1/active=true/label=20260722",
        ),
        // Java's boolean spellings, and an unquoted zero-padded number.
        (
            "dt = '2026-07-23', month = 01, active = 'yes', label = 'a'",
            "dt=2026-07-23/month=1/active=true/label=a",
            "dt=20657/month=1/active=true/label=a",
        ),
        (
            "dt = '2026-07-24', month = -1, active = '0', label = 'b'",
            "dt=2026-07-24/month=-1/active=false/label=b",
            "dt=20658/month=-1/active=false/label=b",
        ),
        // NULL is the default partition.
        (
            "dt = NULL, month = NULL, active = NULL, label = NULL",
            "dt=null/month=null/active=null/label=null",
            "dt=__DEFAULT_PARTITION__/month=__DEFAULT_PARTITION__/\
             active=__DEFAULT_PARTITION__/label=__DEFAULT_PARTITION__",
        ),
    ] {
        common::exec(
            &context,
            &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION ({literals})"),
        )
        .await;
        assert_eq!(show_partitions(&context, "").await, [name], "{literals}");
        assert!(temp_dir.path().join(directory).is_dir(), "{literals}");
        common::exec(
            &context,
            &format!("ALTER TABLE {TABLE_NAME} DROP PARTITION ({literals})"),
        )
        .await;
        assert!(show_partitions(&context, "").await.is_empty(), "{literals}");
    }

    for (literals, column) in [
        (
            "dt = '2026-07-22', month = '1.5', active = 'true', label = 'a'",
            "'month'",
        ),
        (
            "dt = '2026-07-22', month = 1, active = 'maybe', label = 'a'",
            "'active'",
        ),
        (
            "dt = 'yesterday', month = 1, active = 'true', label = 'a'",
            "'dt'",
        ),
    ] {
        common::assert_sql_error(
            &context,
            &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION ({literals})"),
            column,
        )
        .await;
    }
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_floating_point_partition_commands() {
    for ty in [
        DataType::Float(FloatType::new()),
        DataType::Double(DoubleType::new()),
    ] {
        let temp_dir = tempfile::tempdir().unwrap();
        let schema = format_table_schema(&[("pt", ty)]);
        let (_server, context) = setup_rest_table(&temp_dir, schema).await;

        common::exec(
            &context,
            &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (pt = 0.0001)"),
        )
        .await;
        assert!(temp_dir.path().join("pt=1.0E-4").is_dir());
        common::exec(
            &context,
            &format!("INSERT INTO {TABLE_NAME} VALUES (0.1, 1), (0.0001, 2)"),
        )
        .await;
        assert_eq!(show_partitions(&context, "").await, ["pt=0.1", "pt=1.0E-4"]);
        assert_eq!(
            show_partitions(&context, " PARTITION (pt = 0.0001)").await,
            ["pt=1.0E-4"]
        );
        let select = format!("SELECT id FROM {TABLE_NAME}");
        assert_eq!(ids(&context, &select).await, [1, 2]);

        common::exec(
            &context,
            &format!(
                "INSERT OVERWRITE {TABLE_NAME} PARTITION (pt = 0.0001) \
                 SELECT CAST(3 AS BIGINT) AS id"
            ),
        )
        .await;
        assert_eq!(ids(&context, &select).await, [1, 3]);
    }
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_decimal_partition_commands() {
    let temp_dir = tempfile::tempdir().unwrap();
    let schema =
        format_table_schema(&[("pt", DataType::Decimal(DecimalType::new(25, 4).unwrap()))]);
    let (_server, context) = setup_rest_table(&temp_dir, schema).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (pt = -2.50)"),
    )
    .await;
    assert!(temp_dir.path().join("pt=-2.5000").is_dir());
    let target = "-12345678901234567890.1234";
    common::exec(
        &context,
        &format!(
            "INSERT INTO {TABLE_NAME} VALUES (CAST('{target}' AS DECIMAL(25,4)), 1), (-2.50, 2)"
        ),
    )
    .await;
    assert_eq!(
        show_partitions(&context, " PARTITION (pt = -2.50)").await,
        ["pt=-2.5000"]
    );
    common::exec(
        &context,
        &format!(
            "INSERT OVERWRITE {TABLE_NAME} PARTITION (pt = {target}) \
             SELECT CAST(3 AS BIGINT) AS id"
        ),
    )
    .await;
    let select = format!("SELECT id FROM {TABLE_NAME}");
    assert_eq!(ids(&context, &select).await, [2, 3]);
    assert_eq!(
        show_partitions(&context, "").await,
        [format!("pt={target}"), "pt=-2.5000".to_string()]
    );
}

/// A value that folds to the default partition for a string column is written to the default
/// partition, so ADD and DROP refuse it rather than address the NULL partition, as Java does.
/// This covers Rust-blank strings and the control characters U+001C-U+001F, which Java's
/// `Character.isWhitespace` folds but Rust `str::trim` keeps: the mutating guard must classify
/// with the same Java-whitespace predicate the formatter folds by, or `DROP PARTITION
/// (label = '<U+001C>')` would silently delete the default partition's registration and files.
#[cfg(not(windows))]
#[tokio::test]
async fn test_partition_ddl_refuses_blank_string_values() {
    let temp_dir = tempfile::tempdir().unwrap();
    let schema = format_table_schema(&[("label", varchar())]);
    let (_server, context) = setup_rest_table(&temp_dir, schema).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (label = NULL)"),
    )
    .await;
    let default_directory = temp_dir.path().join("label=__DEFAULT_PARTITION__");
    assert!(default_directory.is_dir());

    for statement in [
        "DROP PARTITION (label = '')",
        "DROP IF EXISTS PARTITION (label = '   ')",
        "ADD PARTITION (label = '')",
        "ADD IF NOT EXISTS PARTITION (label = ' ')",
        // Control characters that are Java whitespace but not Rust `str::trim`
        // whitespace: a `trim().is_empty()` guard would let these address the
        // default partition and (for DROP) destroy it.
        "DROP PARTITION (label = '\u{001C}')",
        "DROP IF EXISTS PARTITION (label = '\u{001F}')",
        "ADD PARTITION (label = '\u{001E}')",
    ] {
        common::assert_sql_error(
            &context,
            &format!("ALTER TABLE {TABLE_NAME} {statement}"),
            "empty or whitespace-only string for partition column 'label'",
        )
        .await;
    }

    assert_eq!(show_partitions(&context, "").await, ["label=null"]);
    assert!(default_directory.is_dir());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_drop_partition_specifications() {
    const REGISTERED: &[(&str, &str)] =
        &[("20260722", "10"), ("20260722", "11"), ("20260723", "10")];
    const ALL: &[&str] = &[
        "dt=20260722/hh=10",
        "dt=20260722/hh=11",
        "dt=20260723/hh=10",
    ];

    for (operation, error, remaining) in [
        // A partial specification expands to every registered partition it matches.
        ("DROP PARTITION (dt = '20260722')", None, &["dt=20260723/hh=10"][..]),
        // The fixed keys need not be a leading prefix.
        ("DROP PARTITION (hh = '10')", None, &["dt=20260722/hh=11"][..]),
        // One statement may carry several specifications.
        (
            "DROP PARTITION (dt = '20260722', hh = '11'), DROP PARTITION (dt = '20260723')",
            None,
            &["dt=20260722/hh=10"][..],
        ),
        // A complete specification names one partition, so a missing one is an error,
        (
            "DROP PARTITION (dt = '20260724', hh = '10')",
            Some("does not exist"),
            ALL,
        ),
        // unless IF EXISTS is given.
        ("DROP IF EXISTS PARTITION (dt = '20260724', hh = '10')", None, ALL),
        // A partial specification describes a set that may come out empty.
        (
            "DROP PARTITION (dt = '20260724'), DROP PARTITION (dt = '20260723')",
            None,
            &["dt=20260722/hh=10", "dt=20260722/hh=11"][..],
        ),
        // One failing specification leaves the whole statement unapplied.
        (
            "DROP PARTITION (dt = '20260722', hh = '10'), DROP PARTITION (dt = '20260724', hh = '10')",
            Some("does not exist"),
            ALL,
        ),
        // Dropping partitions cannot be combined with a schema change.
        (
            "DROP PARTITION (dt = '20260722'), ADD COLUMN c INT",
            Some("must be used alone"),
            ALL,
        ),
    ] {
        let (temp_dir, _server, context) = dt_hh_table(REGISTERED).await;
        let sql = format!("ALTER TABLE {TABLE_NAME} {operation}");
        match error {
            None => common::exec(&context, &sql).await,
            Some(expected) => common::assert_sql_error(&context, &sql, expected).await,
        }
        assert_eq!(show_partitions(&context, "").await, remaining, "{operation}");
        // A dropped partition loses its directory and a kept one keeps it.
        for (dt, hh) in REGISTERED {
            let name = format!("dt={dt}/hh={hh}");
            assert_eq!(
                temp_dir.path().join(&name).exists(),
                remaining.contains(&name.as_str()),
                "{operation}: {name}"
            );
        }
    }
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_drop_partition_matches_values_as_the_catalog_holds_them() {
    let temp_dir = tempfile::tempdir().unwrap();
    let schema = format_table_schema(&[
        ("year", varchar()),
        ("month", DataType::Int(IntType::new())),
    ]);
    let (server, context) = setup_rest_table(&temp_dir, schema).await;
    // Repair keeps directory spellings, so both registrations are legitimate and distinct.
    for directory in ["year=2025/month=01", "year=2026/month=1"] {
        std::fs::create_dir_all(temp_dir.path().join(directory)).unwrap();
    }
    server.set_table_partitions(
        DATABASE,
        TABLE,
        vec![
            spec(&[("year", "2025"), ("month", "01")]),
            spec(&[("year", "2026"), ("month", "1")]),
        ],
    );

    // SHOW PARTITIONS reads both with the column type.
    assert_eq!(
        show_partitions(&context, " PARTITION (month = 1)").await,
        ["year=2025/month=1", "year=2026/month=1"]
    );

    // A request is spelled the way ADD PARTITION registers it, so `month = 1` is not `month=01`.
    common::assert_sql_error(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} DROP PARTITION (year = '2025', month = 1)"),
        "does not exist",
    )
    .await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} DROP IF EXISTS PARTITION (year = '2025', month = 1)"),
    )
    .await;

    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} DROP PARTITION (month = 1)"),
    )
    .await;
    assert_eq!(
        server.table_partition_specs(DATABASE, TABLE),
        vec![spec(&[("year", "2025"), ("month", "01")])]
    );
    assert!(temp_dir.path().join("year=2025/month=01").is_dir());
    assert!(!temp_dir.path().join("year=2026/month=1").exists());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_drop_partition_looks_up_complete_specifications_by_name() {
    let (_temp_dir, server, context) =
        dt_hh_table(&[("20260722", "10"), ("20260722", "11"), ("20260723", "10")]).await;
    let listings = server
        .table_partition_list_name_patterns(DATABASE, TABLE)
        .len();

    common::exec(
        &context,
        &format!(
            "ALTER TABLE {TABLE_NAME} \
             DROP PARTITION (dt = '20260722', hh = '10'), DROP PARTITION (dt = '20260723', hh = '10')"
        ),
    )
    .await;
    assert_eq!(
        server
            .table_partition_list_name_patterns(DATABASE, TABLE)
            .len(),
        listings,
        "complete specifications should not read the registry"
    );
    assert_eq!(
        server.table_partition_list_by_names_calls(DATABASE, TABLE),
        vec![vec![
            spec(&[("dt", "20260722"), ("hh", "10")]),
            spec(&[("dt", "20260723"), ("hh", "10")]),
        ]]
    );

    // A partial specification needs the registry, and reads it once.
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} DROP PARTITION (dt = '20260722')"),
    )
    .await;
    assert_eq!(
        server
            .table_partition_list_name_patterns(DATABASE, TABLE)
            .len(),
        listings + 1
    );
    assert_eq!(
        server
            .table_partition_list_by_names_calls(DATABASE, TABLE)
            .len(),
        1
    );
    assert!(server.table_partition_specs(DATABASE, TABLE).is_empty());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_drop_partition_leaves_a_custom_location_in_place() {
    let temp_dir = tempfile::tempdir().unwrap();
    let external_dir = tempfile::tempdir().unwrap();
    let (server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'a') PARTITION (dt = 'b')"),
    )
    .await;
    // Another engine registered dt=b somewhere else; the table directory still has its own dt=b.
    std::fs::write(external_dir.path().join("part-0.parquet"), b"data").unwrap();
    server.set_table_partition_options(
        DATABASE,
        TABLE,
        &spec(&[("dt", "b")]),
        HashMap::from([(
            "path".to_string(),
            format!("file://{}", external_dir.path().display()),
        )]),
    );

    // Dropping it unregisters it and deletes nothing, least of all its own data.
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} DROP PARTITION (dt = 'b')"),
    )
    .await;
    assert_eq!(
        server.table_partition_specs(DATABASE, TABLE),
        vec![spec(&[("dt", "a")])]
    );
    assert!(external_dir.path().join("part-0.parquet").exists());
    assert!(temp_dir.path().join("dt=b").is_dir());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_drop_partition_deletes_the_directory_it_unregisters() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    // The two partitions differ only by a trailing space, which the deleted path must keep.
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'a') PARTITION (dt = 'a ')"),
    )
    .await;
    assert!(temp_dir.path().join("dt=a ").is_dir());

    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} DROP PARTITION (dt = 'a ')"),
    )
    .await;
    assert_eq!(
        server.table_partition_specs(DATABASE, TABLE),
        vec![spec(&[("dt", "a")])]
    );
    assert!(temp_dir.path().join("dt=a").is_dir());
    assert!(!temp_dir.path().join("dt=a ").exists());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_msck_repair_reconciles_registrations_with_directories() {
    let temp_dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(temp_dir.path().join("dt=2026-07-21")).unwrap();
    let (_server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = '2026-07-22')"),
    )
    .await;

    // ADD registers a directory the catalog does not know yet.
    common::exec(
        &context,
        &format!("MSCK REPAIR TABLE {TABLE_NAME} ADD PARTITIONS"),
    )
    .await;
    assert_eq!(
        show_partitions(&context, "").await,
        ["dt=2026-07-21", "dt=2026-07-22"]
    );

    // SYNC also unregisters a partition whose directory is gone, without deleting anything.
    std::fs::remove_dir_all(temp_dir.path().join("dt=2026-07-22")).unwrap();
    common::exec(
        &context,
        &format!("MSCK REPAIR TABLE {TABLE_NAME} SYNC PARTITIONS"),
    )
    .await;
    assert_eq!(show_partitions(&context, "").await, ["dt=2026-07-21"]);
    assert!(temp_dir.path().join("dt=2026-07-21").is_dir());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_msck_repair_refuses_to_drop_without_a_table_directory() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'a')"),
    )
    .await;

    // A moved root must not read as every partition directory gone.
    let moved_dir = tempfile::tempdir().unwrap();
    std::fs::rename(temp_dir.path(), moved_dir.path().join("events")).unwrap();
    for action in ["DROP", "SYNC"] {
        common::assert_sql_error(
            &context,
            &format!("MSCK REPAIR TABLE {TABLE_NAME} {action} PARTITIONS"),
            "does not exist",
        )
        .await;
    }

    std::fs::write(temp_dir.path(), b"").unwrap();
    for action in ["DROP", "SYNC"] {
        common::assert_sql_error(
            &context,
            &format!("MSCK REPAIR TABLE {TABLE_NAME} {action} PARTITIONS"),
            "is not a directory",
        )
        .await;
    }
    assert_eq!(
        server.table_partition_specs(DATABASE, TABLE),
        vec![spec(&[("dt", "a")])]
    );
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_msck_repair_keeps_a_partition_at_a_custom_location() {
    let temp_dir = tempfile::tempdir().unwrap();
    let external_dir = tempfile::tempdir().unwrap();
    let (server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'a') PARTITION (dt = 'b')"),
    )
    .await;
    server.set_table_partition_options(
        DATABASE,
        TABLE,
        &spec(&[("dt", "b")]),
        HashMap::from([(
            "path".to_string(),
            format!("file://{}", external_dir.path().display()),
        )]),
    );

    // Its directory is not under the table, so repair does not read it as missing.
    std::fs::remove_dir_all(temp_dir.path().join("dt=b")).unwrap();
    common::exec(
        &context,
        &format!("MSCK REPAIR TABLE {TABLE_NAME} SYNC PARTITIONS"),
    )
    .await;
    assert_eq!(
        server.table_partition_specs(DATABASE, TABLE),
        vec![spec(&[("dt", "a")]), spec(&[("dt", "b")])]
    );
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_analyze_measures_registered_partitions_and_replaces_their_statistics() {
    let (temp_dir, server, context) = dt_hh_table(&[("a", "00"), ("a", "01"), ("b", "00")]).await;
    write_ids_file(&temp_dir.path().join("dt=a/hh=00/part-0.parquet"), &[1, 2]);
    write_ids_file(&temp_dir.path().join("dt=a/hh=00/part-1.parquet"), &[3]);
    write_ids_file(&temp_dir.path().join("dt=a/hh=01/part-0.parquet"), &[4]);

    // NOSCAN measures what a listing gives and leaves the row counts as they were.
    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS NOSCAN"),
    )
    .await;
    let measured = partition_statistics(&server);
    assert_eq!(counts(&measured["dt=a/hh=00"]), (UNKNOWN, 2));
    assert_eq!(counts(&measured["dt=a/hh=01"]), (UNKNOWN, 1));
    assert_eq!(counts(&measured["dt=b/hh=00"]), (UNKNOWN, 0));
    assert!(measured["dt=a/hh=00"].file_size_in_bytes > 0);
    assert!(measured["dt=a/hh=00"].last_file_creation_time > 0);
    assert_eq!(measured["dt=b/hh=00"].file_size_in_bytes, 0);
    assert_eq!(measured["dt=b/hh=00"].last_file_creation_time, UNKNOWN);

    // A full ANALYZE reads every footer, and an empty partition holds exactly no rows.
    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS"),
    )
    .await;
    let measured = partition_statistics(&server);
    assert_eq!(counts(&measured["dt=a/hh=00"]), (3, 2));
    assert_eq!(counts(&measured["dt=a/hh=01"]), (1, 1));
    assert_eq!(counts(&measured["dt=b/hh=00"]), (0, 0));

    // A later NOSCAN keeps the known row counts, and measuring again replaces rather than adds.
    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS NOSCAN"),
    )
    .await;
    let remeasured = partition_statistics(&server);
    assert_eq!(counts(&remeasured["dt=a/hh=00"]), (3, 2));
    assert_eq!(counts(&remeasured["dt=a/hh=01"]), (1, 1));
    assert_eq!(
        remeasured["dt=a/hh=00"].file_size_in_bytes,
        measured["dt=a/hh=00"].file_size_in_bytes
    );

    let calls = server.create_partitions_calls();
    let (_, _, request) = calls.last().unwrap();
    assert!(request.ignore_if_exists);
    assert_eq!(request.replace_statistics, Some(true));
    assert_eq!(server.table_partition_specs(DATABASE, TABLE).len(), 3);
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_analyze_partition_clause_selects_a_leading_run_of_partition_values() {
    let (temp_dir, server, context) = dt_hh_table(&[("a", "00"), ("a", "01"), ("b", "00")]).await;
    for directory in ["dt=a/hh=00", "dt=a/hh=01", "dt=b/hh=00"] {
        write_ids(&temp_dir.path().join(directory), &[1]);
    }
    let file_counts = |server: &RESTServer| {
        let measured = partition_statistics(server);
        ["dt=a/hh=00", "dt=a/hh=01", "dt=b/hh=00"].map(|name| measured[name].file_count)
    };

    common::exec(
        &context,
        &format!(
            "ANALYZE TABLE {TABLE_NAME} PARTITION (dt = 'a', hh = '00') COMPUTE STATISTICS NOSCAN"
        ),
    )
    .await;
    assert_eq!(file_counts(&server), [1, UNKNOWN, UNKNOWN]);

    // A column named without a value means every value of it.
    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} PARTITION (dt = 'a', hh) COMPUTE STATISTICS NOSCAN"),
    )
    .await;
    assert_eq!(file_counts(&server), [1, 1, UNKNOWN]);
    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} PARTITION (dt, hh) COMPUTE STATISTICS NOSCAN"),
    )
    .await;
    assert_eq!(file_counts(&server), [1, 1, 1]);

    for (clause, message) in [
        ("PARTITION (hh = '00')", "leading run"),
        ("PARTITION (id = 1)", "not a partition column"),
        ("PARTITION (dt = 'zzz')", "does not exist"),
    ] {
        common::assert_sql_error(
            &context,
            &format!("ANALYZE TABLE {TABLE_NAME} {clause} COMPUTE STATISTICS NOSCAN"),
            message,
        )
        .await;
    }
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_analyze_reads_a_partition_value_as_its_column_type() {
    let temp_dir = tempfile::tempdir().unwrap();
    let schema = format_table_schema(&[("p", DataType::Int(IntType::new()))]);
    let (server, context) = setup_rest_table(&temp_dir, schema).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (p = 1)"),
    )
    .await;
    write_ids(&temp_dir.path().join("p=1"), &[1]);

    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} PARTITION (p = '01') COMPUTE STATISTICS NOSCAN"),
    )
    .await;

    assert_eq!(partition_statistics(&server)["p=1"].file_count, 1);
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_analyze_and_scan_count_only_the_files_a_reader_returns() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'a')"),
    )
    .await;
    let partition = temp_dir.path().join("dt=a");
    write_ids_file(&partition.join("part-0.parquet"), &[1]);
    // What committers and tools leave beside the data: staging trees, markers, hidden files.
    write_ids_file(&partition.join("_temporary/0/part-9.parquet"), &[9]);
    write_ids_file(&partition.join("__magic_job-1/tasks/part-8.parquet"), &[8]);
    write_ids_file(&partition.join(".part-7.parquet"), &[7]);
    std::fs::write(partition.join("_SUCCESS"), b"").unwrap();
    std::fs::write(partition.join("notes.txt"), b"not data").unwrap();

    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS"),
    )
    .await;

    assert_eq!(counts(&partition_statistics(&server)["dt=a"]), (1, 1));
    assert_eq!(
        ids(
            &context,
            &format!("SELECT id FROM {TABLE_NAME} WHERE dt = 'a'")
        )
        .await,
        vec![1]
    );
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_analyze_counts_empty_orc_files_as_zero_rows() {
    let temp_dir = tempfile::tempdir().unwrap();
    let schema = Schema::builder()
        .column("dt", varchar())
        .column("id", DataType::BigInt(BigIntType::new()))
        .partition_keys(["dt"])
        .option("type", "format-table")
        .option("file.format", "orc")
        .option("metastore.partitioned-table", "true")
        .build()
        .unwrap();
    let (server, context) = setup_rest_table(&temp_dir, schema).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'a')"),
    )
    .await;
    common::exec(
        &context,
        &format!("INSERT INTO {TABLE_NAME} (dt, id) VALUES ('a', 1), ('a', 2)"),
    )
    .await;
    std::fs::write(temp_dir.path().join("dt=a/empty.orc"), b"").unwrap();

    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS"),
    )
    .await;
    assert_eq!(counts(&partition_statistics(&server)["dt=a"]), (2, 2));
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_analyze_leaves_a_row_count_unknown_rather_than_short() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'a')"),
    )
    .await;
    write_ids_file(&temp_dir.path().join("dt=a/part-0.parquet"), &[1, 2]);
    std::fs::write(
        temp_dir.path().join("dt=a/part-1.parquet"),
        b"not a parquet footer",
    )
    .unwrap();

    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS"),
    )
    .await;

    // A sum missing one file, reported as exact, would be worse than no number.
    assert_eq!(counts(&partition_statistics(&server)["dt=a"]), (UNKNOWN, 2));
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_analyze_refuses_what_it_cannot_measure() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    for dt in ["a", "b"] {
        common::exec(
            &context,
            &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = '{dt}')"),
        )
        .await;
        write_ids(&temp_dir.path().join(format!("dt={dt}")), &[1]);
    }

    common::assert_sql_error(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS FOR COLUMNS id"),
        "FOR COLUMNS",
    )
    .await;

    // A blank string names the default partition, which the statement would measure instead.
    common::assert_sql_error(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} PARTITION (dt = '') COMPUTE STATISTICS"),
        "empty or whitespace-only string for partition column 'dt'",
    )
    .await;

    server.set_table_partition_options(
        DATABASE,
        TABLE,
        &spec(&[("dt", "b")]),
        HashMap::from([("path".to_string(), "file:///elsewhere/b".to_string())]),
    );
    common::assert_sql_error(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS NOSCAN"),
        "custom location",
    )
    .await;
    assert!(partition_statistics(&server)
        .values()
        .all(|partition| partition.file_count == UNKNOWN));

    // A non-positive parallelism is read as one rather than failing the statement.
    common::exec(
        &context,
        "SET \"paimon.format-table.statistics.parallelism\" = '0'",
    )
    .await;
    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} PARTITION (dt = 'a') COMPUTE STATISTICS"),
    )
    .await;
    assert_eq!(counts(&partition_statistics(&server)["dt=a"]), (1, 1));

    // Without catalog-managed partitions there is no catalog to write the numbers to.
    let plain = Schema::builder()
        .column("dt", varchar())
        .column("id", DataType::BigInt(BigIntType::new()))
        .partition_keys(["dt"])
        .option("type", "format-table")
        .option("file.format", "parquet")
        .build()
        .unwrap();
    server.add_table_with_schema(
        DATABASE,
        "plain",
        plain,
        &format!("file://{}/plain", temp_dir.path().display()),
    );
    server.set_table_external(DATABASE, "plain", false);
    common::assert_sql_error(
        &context,
        "ANALYZE TABLE paimon.default.plain COMPUTE STATISTICS",
        "catalog-managed",
    )
    .await;
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_truncate_table_empties_registered_partitions_and_keeps_them_registered() {
    let (temp_dir, server, context) = dt_hh_table(&[("a", "00"), ("a", "01"), ("b", "00")]).await;
    let root = temp_dir.path();
    write_ids(&root.join("dt=a/hh=00"), &[1, 2]);
    write_ids(&root.join("dt=a/hh=01"), &[3]);
    // A Java reader reads a file whatever its name ends with, so truncating deletes it too.
    std::fs::write(root.join("dt=b/hh=00/part-00000"), b"data").unwrap();
    // Neither another writer's staging output nor a directory awaiting MSCK REPAIR is table data.
    write_ids_file(&root.join("dt=a/hh=00/_temporary/0/part-1.parquet"), &[8]);
    write_ids(&root.join("dt=c/hh=00"), &[9]);
    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS NOSCAN"),
    )
    .await;
    assert_eq!(counts(&partition_statistics(&server)["dt=a/hh=00"]).1, 1);
    let select = format!("SELECT id FROM {TABLE_NAME}");
    assert_eq!(ids(&context, &select).await, [1, 2, 3]);

    common::exec(&context, &format!("TRUNCATE TABLE {TABLE_NAME}")).await;

    assert!(ids(&context, &select).await.is_empty());
    assert!(!root.join("dt=a/hh=00/part-0.parquet").exists());
    assert!(!root.join("dt=b/hh=00/part-00000").exists());
    assert!(root.join("dt=a/hh=00/_temporary/0/part-1.parquet").exists());
    assert!(root.join("dt=c/hh=00/part-0.parquet").exists());
    assert_eq!(server.table_partition_specs(DATABASE, TABLE).len(), 3);
    let emptied = partition_statistics(&server);
    for name in ["dt=a/hh=00", "dt=a/hh=01", "dt=b/hh=00"] {
        assert!(root.join(name).is_dir(), "{name}");
        assert_eq!(counts(&emptied[name]), (0, 0), "{name}");
        assert_eq!(emptied[name].file_size_in_bytes, 0, "{name}");
        assert!(emptied[name].last_file_creation_time > 0, "{name}");
    }
    let calls = server.create_partitions_calls();
    let (_, _, request) = calls.last().unwrap();
    assert_eq!(request.replace_statistics, Some(true));
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_truncate_partition_clause_empties_a_leading_run_of_partition_values() {
    let (temp_dir, server, context) = dt_hh_table(&[("a", "00"), ("a", "01"), ("b", "00")]).await;
    let root = temp_dir.path();
    for directory in ["dt=a/hh=00", "dt=a/hh=01", "dt=b/hh=00"] {
        write_ids(&root.join(directory), &[1]);
    }
    common::exec(
        &context,
        &format!("ANALYZE TABLE {TABLE_NAME} COMPUTE STATISTICS NOSCAN"),
    )
    .await;
    let has_data = || {
        ["dt=a/hh=00", "dt=a/hh=01", "dt=b/hh=00"]
            .map(|directory| root.join(directory).join("part-0.parquet").exists())
    };

    common::exec(
        &context,
        &format!("TRUNCATE TABLE {TABLE_NAME} PARTITION (dt = 'a', hh = '01')"),
    )
    .await;
    assert_eq!(has_data(), [true, false, true]);
    let measured = partition_statistics(&server);
    assert_eq!(counts(&measured["dt=a/hh=00"]), (UNKNOWN, 1));
    assert_eq!(counts(&measured["dt=a/hh=01"]), (0, 0));

    common::exec(
        &context,
        &format!("TRUNCATE TABLE {TABLE_NAME} PARTITION (dt = 'a')"),
    )
    .await;
    assert_eq!(has_data(), [false, false, true]);
    assert_eq!(
        counts(&partition_statistics(&server)["dt=b/hh=00"]),
        (UNKNOWN, 1)
    );

    for (clause, message) in [
        ("PARTITION (hh = '00')", "leading run"),
        ("PARTITION (id = 1)", "not a partition column"),
        ("PARTITION (dt = 'zzz')", "does not exist"),
        ("PARTITION (dt = 'b', hh = '99')", "does not exist"),
        ("PARTITION (dt, hh)", "at least one column = value"),
    ] {
        common::assert_sql_error(
            &context,
            &format!("TRUNCATE TABLE {TABLE_NAME} {clause}"),
            message,
        )
        .await;
    }
    assert_eq!(has_data(), [false, false, true]);
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_truncate_refuses_a_custom_location_before_deleting_anything() {
    let temp_dir = tempfile::tempdir().unwrap();
    let external_dir = tempfile::tempdir().unwrap();
    let (server, context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    common::exec(
        &context,
        &format!("ALTER TABLE {TABLE_NAME} ADD PARTITION (dt = 'a') PARTITION (dt = 'b')"),
    )
    .await;
    let root = temp_dir.path();
    write_ids(&root.join("dt=a"), &[1]);
    write_ids(&root.join("dt=b"), &[2]);
    write_ids(external_dir.path(), &[3]);
    server.set_table_partition_options(
        DATABASE,
        TABLE,
        &spec(&[("dt", "b")]),
        HashMap::from([(
            "path".to_string(),
            format!("file://{}", external_dir.path().display()),
        )]),
    );
    let reports = server.create_partitions_calls().len();

    common::assert_sql_error(
        &context,
        &format!("TRUNCATE TABLE {TABLE_NAME}"),
        "custom location",
    )
    .await;
    assert!(root.join("dt=a/part-0.parquet").exists());
    assert!(root.join("dt=b/part-0.parquet").exists());
    assert!(external_dir.path().join("part-0.parquet").exists());
    assert_eq!(server.create_partitions_calls().len(), reports);

    // A partition clause that leaves it out does not meet it.
    common::exec(
        &context,
        &format!("TRUNCATE TABLE {TABLE_NAME} PARTITION (dt = 'a')"),
    )
    .await;
    assert!(!root.join("dt=a/part-0.parquet").exists());
    assert!(root.join("dt=b/part-0.parquet").exists());
    assert!(external_dir.path().join("part-0.parquet").exists());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_truncate_a_format_table_that_discovers_partitions_from_directories() {
    let temp_dir = tempfile::tempdir().unwrap();
    let schema = Schema::builder()
        .column("dt", varchar())
        .column("id", DataType::BigInt(BigIntType::new()))
        .partition_keys(["dt"])
        .option("type", "format-table")
        .option("file.format", "parquet")
        .build()
        .unwrap();
    let (server, context) = setup_rest_table(&temp_dir, schema).await;
    let root = temp_dir.path();
    write_ids(&root.join("dt=a"), &[1]);
    write_ids(&root.join("dt=b"), &[2]);
    // Not a partition directory, so not part of the table.
    write_ids(&root.join("tmp/unknown"), &[3]);

    common::exec(
        &context,
        &format!("TRUNCATE TABLE {TABLE_NAME} PARTITION (dt = 'a')"),
    )
    .await;
    assert!(!root.join("dt=a/part-0.parquet").exists());
    assert!(root.join("dt=b/part-0.parquet").exists());
    common::assert_sql_error(
        &context,
        &format!("TRUNCATE TABLE {TABLE_NAME} PARTITION (dt = 'zzz')"),
        "does not exist",
    )
    .await;

    common::exec(&context, &format!("TRUNCATE TABLE {TABLE_NAME}")).await;
    assert!(!root.join("dt=b/part-0.parquet").exists());
    assert!(root.join("dt=a").is_dir() && root.join("dt=b").is_dir());
    assert!(root.join("tmp/unknown/part-0.parquet").exists());
    assert!(server.create_partitions_calls().is_empty());
}

#[cfg(not(windows))]
#[tokio::test]
async fn test_truncate_an_unpartitioned_format_table() {
    let temp_dir = tempfile::tempdir().unwrap();
    let schema = Schema::builder()
        .column("id", DataType::BigInt(BigIntType::new()))
        .option("type", "format-table")
        .option("file.format", "parquet")
        .build()
        .unwrap();
    let (_server, context) = setup_rest_table(&temp_dir, schema).await;
    let root = temp_dir.path();
    write_ids(root, &[1]);
    write_ids_file(&root.join("_temporary/0/part-1.parquet"), &[2]);

    common::assert_sql_error(
        &context,
        &format!("TRUNCATE TABLE {TABLE_NAME} PARTITION (id = 1)"),
        "not partitioned",
    )
    .await;
    assert!(root.join("part-0.parquet").exists());

    common::exec(&context, &format!("TRUNCATE TABLE {TABLE_NAME}")).await;
    assert!(!root.join("part-0.parquet").exists());
    assert!(root.join("_temporary/0/part-1.parquet").exists());
}

#[tokio::test]
async fn test_a_snapshot_commit_refuses_to_truncate_a_format_table() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (server, _context) =
        setup_rest_table(&temp_dir, format_table_schema(&[("dt", varchar())])).await;
    let catalog = rest_catalog(&server).await;
    let table = catalog
        .get_table(&Identifier::new(DATABASE, TABLE))
        .await
        .unwrap();

    // Without snapshots such a commit finds nothing to delete, and used to report success.
    let commit = paimon::table::WriteBuilder::new(&table).new_commit();
    let error = commit.truncate_table().await.unwrap_err();
    assert!(error.to_string().contains("snapshot commit"), "{error}");
    assert!(commit
        .truncate_partitions(vec![HashMap::from([("dt".to_string(), None)])])
        .await
        .is_err());
}

/// `SQLContext::sql` futures have to stay `Send` for callers that box or spawn them; this stops
/// compiling when a stream over borrowed items anywhere below a statement takes that away.
#[allow(dead_code)]
fn sql_future_is_send<'a>(
    context: &'a SQLContext,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        let _ = context.sql(sql).await;
    })
}
