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

//! Filters on the partition columns of a `type=format-table` table.
//!
//! A format table keeps partition values in its directory names only; the data
//! files do not hold those columns. A filter the scan cannot turn into a
//! partition predicate still has to see the value from the directory name.

mod common;

use std::path::Path;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
use paimon::catalog::{Catalog, FileSystemCatalog, Identifier};
use paimon::spec::{BigIntType, BooleanType, DataType, Schema, VarCharType};
use paimon::{CatalogOptions, Options};
use paimon_datafusion::SQLContext;
use parquet::arrow::ArrowWriter;
use tempfile::TempDir;

const DATABASE: &str = "test_db";
const TABLE: &str = "events";

/// A format table partitioned by `(dt, active)` with one data file per partition.
///
/// The warehouse is given as `file:/...`, the form in which listed file paths come back,
/// so that a scan listing from the table root can relate each file to its partition
/// directory.
async fn setup_table() -> (TempDir, SQLContext) {
    let tmp = TempDir::new().expect("Failed to create temp dir");
    let mut options = Options::new();
    options.set(
        CatalogOptions::WAREHOUSE,
        format!("file:{}", tmp.path().display()),
    );
    let catalog = Arc::new(FileSystemCatalog::new(options).expect("Failed to create catalog"));
    catalog
        .create_database(DATABASE, false, Default::default())
        .await
        .expect("CREATE DATABASE failed");
    let schema = Schema::builder()
        .column("dt", DataType::VarChar(VarCharType::new(32).unwrap()))
        .column("active", DataType::Boolean(BooleanType::new()))
        .column("id", DataType::BigInt(BigIntType::new()))
        .partition_keys(vec!["dt".to_string(), "active".to_string()])
        .option("type", "format-table")
        .option("file.format", "parquet")
        .build()
        .unwrap();
    catalog
        .create_table(&Identifier::new(DATABASE, TABLE), schema, false)
        .await
        .expect("CREATE TABLE failed");
    let table_dir = tmp.path().join(format!("{DATABASE}.db")).join(TABLE);
    for (dt, active, id) in [("a", true, 1), ("b", false, 2)] {
        write_ids(&table_dir.join(format!("dt={dt}/active={active}")), &[id]);
    }
    let mut context = SQLContext::new();
    context.register_catalog("paimon", catalog).await.unwrap();
    (tmp, context)
}

fn write_ids(directory: &Path, ids: &[i64]) {
    std::fs::create_dir_all(directory).unwrap();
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
    let file = std::fs::File::create(directory.join("part-0.parquet")).unwrap();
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

/// A filter on a partition column that is not a partition predicate, such as a
/// bare boolean column (DataFusion simplifies `active = true` to `active`) or a
/// function over the column, must be evaluated with the value from the
/// directory name rather than dropping every row as a missing column.
#[tokio::test]
async fn test_filter_on_a_partition_column_reads_the_directory_value() {
    let (_tmp, context) = setup_table().await;

    let mut mismatches = Vec::new();
    for (predicate, expected) in [
        ("dt IN ('a', 'b')", vec![1, 2]),
        ("active", vec![1]),
        ("active = true", vec![1]),
        ("NOT active", vec![2]),
        ("upper(dt) = 'B'", vec![2]),
        ("concat(dt, '-') = 'a-'", vec![1]),
    ] {
        let actual = ids(
            &context,
            &format!("SELECT id FROM paimon.{DATABASE}.{TABLE} WHERE {predicate}"),
        )
        .await;
        if actual != expected {
            mismatches.push(format!(
                "{predicate}: expected {expected:?}, got {actual:?}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

#[tokio::test]
async fn test_scan_floating_point_partitions() {
    let mut mismatches = Vec::new();
    let table = format!("paimon.{DATABASE}.{TABLE}");
    for (ty, only_value) in [
        ("FLOAT", false),
        ("DOUBLE", false),
        ("FLOAT", true),
        ("DOUBLE", true),
    ] {
        let (_tmp, context) = common::setup_sql_context().await;
        common::exec(
            &context,
            &format!(
                "CREATE TABLE {table} (id BIGINT, pt {ty}) PARTITIONED BY (pt) \
                 WITH ('type' = 'format-table', 'file.format' = 'parquet', \
                       'format-table.partition-path-only-value' = '{only_value}')"
            ),
        )
        .await;
        common::exec(
            &context,
            &format!(
                "INSERT INTO {table} VALUES \
                 (31, 0.1), (32, 0.2), (33, 0.5), (34, 1.0), (35, 0.0001)"
            ),
        )
        .await;

        let value = format!("CAST(0.1 AS {ty})");
        for (filter, expected) in [
            (String::new(), vec![31, 32, 33, 34, 35]),
            (format!(" WHERE pt = {value}"), vec![31]),
            (format!(" WHERE pt = CAST(0.0001 AS {ty})"), vec![35]),
            (format!(" WHERE pt >= {value}"), vec![31, 32, 33, 34]),
            (" WHERE id = 31".to_string(), vec![31]),
        ] {
            let sql = format!("SELECT * FROM {table}{filter}");
            let actual = ids(&context, &sql).await;
            if actual != expected {
                mismatches.push(format!(
                    "{ty} only_value={only_value} {sql}: expected {expected:?}, got {actual:?}"
                ));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

#[tokio::test]
async fn test_scan_decimal_partitions() {
    let mut mismatches = Vec::new();
    let table = format!("paimon.{DATABASE}.{TABLE}");
    let large = "12345678901234567890.1234";
    for (ty, positive, negative, only_value) in [
        ("DECIMAL(10,2)", "12.34", "-2.50", false),
        ("DECIMAL(10,2)", "12.34", "-2.50", true),
        ("DECIMAL(25,4)", large, "-2.5000", false),
        ("DECIMAL(25,4)", large, "-2.5000", true),
    ] {
        let (_tmp, context) = common::setup_sql_context().await;
        common::exec(
            &context,
            &format!(
                "CREATE TABLE {table} (id BIGINT, pt {ty}) PARTITIONED BY (pt) \
                 WITH ('type' = 'format-table', 'file.format' = 'parquet', \
                       'format-table.partition-path-only-value' = '{only_value}')"
            ),
        )
        .await;
        let positive = format!("CAST('{positive}' AS {ty})");
        let negative = format!("CAST('{negative}' AS {ty})");
        common::exec(
            &context,
            &format!("INSERT INTO {table} VALUES (1, {positive}), (2, {negative}), (3, NULL)"),
        )
        .await;

        for (filter, expected) in [
            (String::new(), vec![1, 2, 3]),
            (" WHERE id = 1".to_string(), vec![1]),
            (format!(" WHERE pt = {positive}"), vec![1]),
            (format!(" WHERE pt = {negative}"), vec![2]),
            (format!(" WHERE pt >= {positive}"), vec![1]),
            (format!(" WHERE pt <= {negative}"), vec![2]),
            (" WHERE pt IS NULL".to_string(), vec![3]),
            (" WHERE pt IS NOT NULL".to_string(), vec![1, 2]),
        ] {
            let sql = format!("SELECT id FROM {table}{filter}");
            let actual = ids(&context, &sql).await;
            if actual != expected {
                mismatches.push(format!(
                    "{ty} only_value={only_value} {sql}: expected {expected:?}, got {actual:?}"
                ));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

#[tokio::test]
async fn test_overwrite_decimal_partition_preserves_precision() {
    let (_tmp, context) = common::setup_sql_context().await;
    let table = format!("paimon.{DATABASE}.{TABLE}");
    common::exec(
        &context,
        &format!(
            "CREATE TABLE {table} (id BIGINT, pt DECIMAL(25,4)) PARTITIONED BY (pt) \
             WITH ('type' = 'format-table', 'file.format' = 'parquet')"
        ),
    )
    .await;
    // Converting the first literal through Float64 would overwrite the second partition.
    let target = "12345678901234567890.1234";
    let other = "12345678901234566902.5792";
    common::exec(
        &context,
        &format!(
            "INSERT INTO {table} VALUES (1, CAST('{target}' AS DECIMAL(25,4))), \
             (2, CAST('{other}' AS DECIMAL(25,4)))"
        ),
    )
    .await;
    common::exec(
        &context,
        &format!("INSERT OVERWRITE {table} PARTITION (pt = {target}) SELECT CAST(4 AS BIGINT)"),
    )
    .await;
    let select = format!("SELECT id FROM {table}");
    assert_eq!(ids(&context, &select).await, [2, 4]);
    assert_eq!(
        ids(
            &context,
            &format!("{select} WHERE pt = CAST('{target}' AS DECIMAL(25,4))")
        )
        .await,
        [4]
    );

    common::assert_sql_error(
        &context,
        &format!(
            "INSERT OVERWRITE {table} PARTITION (pt = 1000000000000000000000) \
             SELECT CAST(5 AS BIGINT)"
        ),
        "Invalid partition value",
    )
    .await;
    assert_eq!(ids(&context, &select).await, [2, 4]);
}

#[tokio::test]
async fn test_overwrite_decimal_partition_respects_literal_type() {
    let (_tmp, context) = common::setup_sql_context().await;
    let table = format!("paimon.{DATABASE}.{TABLE}");
    common::exec(
        &context,
        &format!(
            "CREATE TABLE {table} (id BIGINT, pt DECIMAL(10,2)) PARTITIONED BY (pt) \
             WITH ('type' = 'format-table', 'file.format' = 'parquet')"
        ),
    )
    .await;

    let select = format!("SELECT id FROM {table}");
    let overwrite = |literal: &str, id: i64| {
        format!("INSERT OVERWRITE {table} PARTITION (pt = {literal}) SELECT CAST({id} AS BIGINT)")
    };
    for (literal, id, expected) in [
        ("DECIMAL '1.23'", 4, "1.23"),
        ("DECIMAL(10,2) '1.23'", 5, "1.23"),
        ("DECIMAL(4,1) '1.23'", 6, "1.20"),
    ] {
        common::exec(&context, &overwrite(literal, id)).await;
        let sql = format!("{select} WHERE pt = CAST('{expected}' AS DECIMAL(10,2))");
        assert_eq!(ids(&context, &sql).await, [id], "{literal}");
    }

    common::assert_sql_error(
        &context,
        &overwrite("DECIMAL(3,2) '12.34'", 7),
        "Invalid partition value",
    )
    .await;
    assert_eq!(ids(&context, &select).await, [5, 6]);
}

/// U+180E (MONGOLIAN VOWEL SEPARATOR) is `Character.isWhitespace` only on legacy
/// JDK 8 (Unicode 6.2); on the supported modern JVMs (Java 11/17, Unicode >= 6.3)
/// it is a format character. A modern JVM therefore keeps it as a literal
/// partition value and writes a `dt=<U+180E>` directory. The reader must format
/// the query literal the same way; folding it to the default-partition name (the
/// legacy JDK 8 behavior) prunes to the wrong directory and misses the row.
#[tokio::test]
async fn test_u180e_partition_value_is_read_as_a_modern_jvm_literal() {
    let tmp = TempDir::new().expect("Failed to create temp dir");
    let mut options = Options::new();
    options.set(
        CatalogOptions::WAREHOUSE,
        format!("file:{}", tmp.path().display()),
    );
    let catalog = Arc::new(FileSystemCatalog::new(options).expect("Failed to create catalog"));
    catalog
        .create_database(DATABASE, false, Default::default())
        .await
        .expect("CREATE DATABASE failed");
    let schema = Schema::builder()
        .column("dt", DataType::VarChar(VarCharType::new(32).unwrap()))
        .column("id", DataType::BigInt(BigIntType::new()))
        .partition_keys(vec!["dt".to_string()])
        .option("type", "format-table")
        .option("file.format", "parquet")
        .build()
        .unwrap();
    catalog
        .create_table(&Identifier::new(DATABASE, TABLE), schema, false)
        .await
        .expect("CREATE TABLE failed");
    let table_dir = tmp.path().join(format!("{DATABASE}.db")).join(TABLE);
    // U+180E is not escaped by the Hive path-escaping rules, so a modern JVM
    // writes the raw code point into the directory name.
    write_ids(&table_dir.join("dt=\u{180E}"), &[7]);

    let mut context = SQLContext::new();
    context.register_catalog("paimon", catalog).await.unwrap();

    let got = ids(
        &context,
        &format!("SELECT id FROM paimon.{DATABASE}.{TABLE} WHERE dt = '\u{180E}'"),
    )
    .await;
    assert_eq!(
        got,
        vec![7],
        "an equality filter on a U+180E partition value must find the literal modern-JVM directory"
    );
}
