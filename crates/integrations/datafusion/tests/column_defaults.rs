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

//! Column DEFAULT values in `CREATE TABLE`, `INSERT` and `SHOW CREATE TABLE`.

mod common;

use common::{assert_sql_error, create_sql_context, create_test_env, exec, string_value};
use datafusion::arrow::record_batch::RecordBatch;
use paimon::catalog::Identifier;
use paimon::{Catalog, FileSystemCatalog};
use paimon_datafusion::SQLContext;

async fn stored_defaults(catalog: &FileSystemCatalog, table: &str) -> Vec<Option<String>> {
    catalog
        .get_table(&Identifier::new("default", table))
        .await
        .unwrap()
        .schema()
        .fields()
        .iter()
        .map(|field| field.default_value().map(str::to_string))
        .collect()
}

async fn query(sql_context: &SQLContext, sql: &str) -> Vec<RecordBatch> {
    sql_context.sql(sql).await.unwrap().collect().await.unwrap()
}

async fn collect_definition(sql_context: &SQLContext, table: &str) -> String {
    let rows = query(sql_context, &format!("SHOW CREATE TABLE {table}")).await;
    string_value(rows[0].column(3), 0).to_string()
}

#[tokio::test]
async fn test_create_table_stores_column_defaults() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    // Paimon Java stores a scalar default as its SQL text, quotes included.
    exec(
        &sql_context,
        "CREATE TABLE paimon.default.t (
            id INT, s STRING DEFAULT 'zz', quoted STRING DEFAULT 'it''s', v INT DEFAULT -3,
            price DECIMAL(5, 2) DEFAULT 1.25, ok BOOLEAN DEFAULT true,
            d DATE DEFAULT DATE '2024-01-02', ts TIMESTAMP(3) DEFAULT '2024-01-02 03:04:05',
            nothing INT DEFAULT NULL
        )",
    )
    .await;
    assert_eq!(
        stored_defaults(&catalog, "t").await,
        [
            None,
            Some("'zz'"),
            Some("'it's'"),
            Some("-3"),
            Some("1.25"),
            Some("true"),
            Some("'2024-01-02'"),
            Some("'2024-01-02 03:04:05'"),
            None,
        ]
        .map(|value| value.map(str::to_string))
    );

    exec(&sql_context, "INSERT INTO paimon.default.t (id) VALUES (1)").await;
    datafusion::assert_batches_eq!(
        [
            "+----+----+--------+----+-------+------+------------+---------------------+---------+",
            "| id | s  | quoted | v  | price | ok   | d          | ts                  | nothing |",
            "+----+----+--------+----+-------+------+------------+---------------------+---------+",
            "| 1  | zz | it's   | -3 | 1.25  | true | 2024-01-02 | 2024-01-02T03:04:05 |         |",
            "+----+----+--------+----+-------+------+------------+---------------------+---------+",
        ],
        &query(&sql_context, "SELECT * FROM paimon.default.t").await
    );
}

#[tokio::test]
async fn test_insert_applies_created_column_defaults() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    for (name, key, options) in [
        ("append_only", "", ""),
        ("dedup", ", PRIMARY KEY (id)", "WITH ('bucket' = '1')"),
        (
            "partial",
            ", PRIMARY KEY (id)",
            "WITH ('bucket' = '1', 'merge-engine' = 'partial-update')",
        ),
        (
            "first_row",
            ", PRIMARY KEY (id)",
            "WITH ('bucket' = '1', 'merge-engine' = 'first-row')",
        ),
    ] {
        exec(
            &sql_context,
            &format!(
                "CREATE TABLE paimon.default.{name} (
                    id INT, s STRING DEFAULT 'zz', v INT NOT NULL DEFAULT 7{key}
                ) {options}"
            ),
        )
        .await;
        for insert in [
            "(id) VALUES (1)",
            "(id, s) SELECT 2, 'a'",
            "(v, id) SELECT 5, 3",
            "VALUES (4, NULL, 8)",
        ] {
            exec(
                &sql_context,
                &format!("INSERT INTO paimon.default.{name} {insert}"),
            )
            .await;
        }
        datafusion::assert_batches_eq!(
            [
                "+----+----+---+",
                "| id | s  | v |",
                "+----+----+---+",
                "| 1  | zz | 7 |",
                "| 2  | a  | 7 |",
                "| 3  | zz | 5 |",
                "| 4  | zz | 8 |",
                "+----+----+---+",
            ],
            &query(
                &sql_context,
                &format!("SELECT * FROM paimon.default.{name} ORDER BY id")
            )
            .await
        );
    }

    // As in Paimon Java, an explicit NULL is still rejected for a NOT NULL column.
    assert_sql_error(
        &sql_context,
        "INSERT INTO paimon.default.append_only VALUES (5, 'b', NULL)",
        "null",
    )
    .await;
}

#[tokio::test]
async fn test_insert_applies_key_and_partition_defaults() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    exec(
        &sql_context,
        "CREATE TABLE paimon.default.t (
            id INT DEFAULT 1, pt STRING DEFAULT 'p', v INT, PRIMARY KEY (id, pt)
        ) PARTITIONED BY (pt) WITH ('bucket' = '1')",
    )
    .await;
    exec(&sql_context, "INSERT INTO paimon.default.t (v) VALUES (9)").await;
    datafusion::assert_batches_eq!(
        [
            "+----+----+---+",
            "| id | pt | v |",
            "+----+----+---+",
            "| 1  | p  | 9 |",
            "+----+----+---+",
        ],
        &query(
            &sql_context,
            "SELECT * FROM paimon.default.t WHERE pt = 'p'"
        )
        .await
    );
}

#[tokio::test]
async fn test_create_table_rejects_unsupported_column_defaults() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    for (column, message) in [
        ("TIMESTAMP DEFAULT current_timestamp()", "literal default"),
        ("INT DEFAULT CAST('1' AS INT)", "literal default"),
        ("INT DEFAULT 1 + 1", "literal default"),
        ("INT DEFAULT ~1", "literal default"),
        ("BYTES DEFAULT X'01'", "Unsupported default"),
        ("INT DEFAULT 'abc'", "Unsupported default value"),
        ("TINYINT DEFAULT 300", "Unsupported default value"),
    ] {
        assert_sql_error(
            &sql_context,
            &format!("CREATE TABLE paimon.default.bad (id INT, v {column})"),
            message,
        )
        .await;
    }
    assert!(catalog
        .get_table(&Identifier::new("default", "bad"))
        .await
        .is_err());
}

#[tokio::test]
async fn test_show_create_table_round_trips_column_defaults() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    exec(
        &sql_context,
        "CREATE TABLE paimon.default.t (id INT, s STRING DEFAULT 'it''s', v INT NOT NULL DEFAULT 7)",
    )
    .await;
    let definition = collect_definition(&sql_context, "paimon.default.t").await;
    assert!(definition.contains("DEFAULT 'it''s'"), "{definition}");
    assert!(definition.contains("NOT NULL DEFAULT '7'"), "{definition}");

    exec(&sql_context, "DROP TABLE paimon.default.t").await;
    exec(&sql_context, "USE paimon.default").await;
    exec(&sql_context, &definition).await;
    exec(&sql_context, "INSERT INTO t (id) VALUES (1)").await;
    datafusion::assert_batches_eq!(
        [
            "+----+------+---+",
            "| id | s    | v |",
            "+----+------+---+",
            "| 1  | it's | 7 |",
            "+----+------+---+",
        ],
        &query(&sql_context, "SELECT * FROM t").await
    );
}
