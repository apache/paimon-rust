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

//! UPDATE integration tests for append-only tables (CoW path).
//!
//! Test cases adapted from Java Paimon's `UpdateTableTestBase.scala`.

mod common;

use paimon_datafusion::SQLContext;

use common::{
    assert_sql_error, collect_id_value, collect_three_ints, create_sql_context, create_test_env,
    dml_count, exec, query_int_str_int, setup_sql_context,
};

// ======================= Helpers =======================

async fn setup() -> (tempfile::TempDir, SQLContext) {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    sql_context
        .sql("CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, age INT)")
        .await
        .unwrap();
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30), (4, 'd', 40)",
    )
    .await;
    (tmp, sql_context)
}

async fn setup_partitioned() -> (tempfile::TempDir, SQLContext) {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    sql_context
        .sql("CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, pt INT) PARTITIONED BY (pt)")
        .await
        .unwrap();
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t VALUES (1, 'a', 1), (2, 'b', 1), (3, 'c', 2), (4, 'd', 2)",
    )
    .await;
    (tmp, sql_context)
}

async fn query(sql_context: &SQLContext) -> Vec<(i32, String, i32)> {
    query_int_str_int(
        sql_context,
        "SELECT id, name, age FROM paimon.test_db.t ORDER BY id",
    )
    .await
}

async fn query_pt(sql_context: &SQLContext) -> Vec<(i32, String, i32)> {
    query_int_str_int(
        sql_context,
        "SELECT id, name, pt FROM paimon.test_db.t ORDER BY id",
    )
    .await
}

// ======================= Basic UPDATE =======================

#[tokio::test]
async fn test_update_rejects_unsupported_clauses_before_writing() {
    for options in [
        "",
        "WITH ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')",
    ] {
        let (_tmp, catalog) = create_test_env();
        let sql_context = create_sql_context(catalog).await;
        exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
        exec(
            &sql_context,
            &format!("CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, age INT) {options}"),
        )
        .await;
        exec(
            &sql_context,
            "INSERT INTO paimon.test_db.t (id, name, age) VALUES (1, 'a', 10), (2, 'b', 20)",
        )
        .await;
        exec(
            &sql_context,
            "CREATE TABLE paimon.test_db.src (source_id INT)",
        )
        .await;
        let before = query(&sql_context).await;

        for (sql, error) in [
            (
                "UPDATE paimon.test_db.t SET age = 99 WHERE id = 1 RETURNING id",
                "RETURNING is not supported in UPDATE",
            ),
            (
                "UPDATE paimon.test_db.t SET age = 99 OUTPUT inserted.id WHERE id = 1",
                "OUTPUT is not supported in UPDATE",
            ),
            (
                "UPDATE OR IGNORE paimon.test_db.t SET age = 99 WHERE id = 1",
                "OR IGNORE is not supported in UPDATE",
            ),
            (
                "UPDATE OR REPLACE paimon.test_db.t SET age = 99 WHERE id = 1",
                "OR REPLACE is not supported in UPDATE",
            ),
            (
                "UPDATE paimon.test_db.t SET age = 99 FROM (SELECT 1 WHERE FALSE) AS empty_source",
                "UPDATE ... FROM is not supported",
            ),
            (
                "UPDATE paimon.test_db.t SET age = 99 FROM (SELECT 1 AS source_id) AS source WHERE id = 1",
                "UPDATE ... FROM is not supported",
            ),
            (
                "UPDATE paimon.test_db.t JOIN paimon.test_db.src ON t.id = src.source_id SET age = 99",
                "UPDATE ... JOIN is not supported",
            ),
            (
                "UPDATE paimon.test_db.t TABLESAMPLE BERNOULLI (0) SET age = 99",
                "UPDATE with TABLESAMPLE or PARTITION is not supported",
            ),
            (
                "UPDATE paimon.test_db.t() SET age = 99",
                "UPDATE on table functions is not supported",
            ),
        ] {
            assert_sql_error(&sql_context, sql, error).await;
            assert_eq!(query(&sql_context).await, before, "{sql}");
        }
    }
}

#[tokio::test]
async fn test_update_rejects_nested_and_invalid_assignment_targets_before_writing() {
    for options in [
        "",
        "WITH ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')",
        "WITH ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
               'data-evolution.nested-field.enabled' = 'true')",
    ] {
        let (_tmp, ctx) = setup_sql_context().await;
        exec(
            &ctx,
            &format!(
                "CREATE TABLE paimon.test_db.t (
                    id INT, value INT, payload STRUCT<value INT>, t STRUCT<value INT>
                ) {options}"
            ),
        )
        .await;
        exec(
            &ctx,
            "INSERT INTO paimon.test_db.t (id, value, payload, t) VALUES
             (1, 10, named_struct('value', CAST(20 AS INT)), named_struct('value', CAST(30 AS INT)))",
        )
        .await;

        // Even with a bare UPDATE target, explicit catalogs and schemas must match.
        // t.value could refer to the target table or the ROW column named t.
        ctx.set_current_database("test_db").await.unwrap();
        let select = "SELECT value, get_field(payload, 'value') AS nested_value,
                             get_field(t, 'value') AS t_value FROM paimon.test_db.t";
        for target in [
            "payload.value",
            "t.payload.value",
            "wrong.value",
            "other_db.t.value",
            "other_catalog.test_db.t.value",
            "t.value",
        ] {
            let sql = format!("UPDATE t SET {target} = 99 WHERE id = 1");
            assert_sql_error(&ctx, &sql, target).await;
            let rows = ctx.sql(select).await.unwrap().collect().await.unwrap();
            assert_eq!(collect_three_ints(&rows), vec![(10, 20, 30)], "{sql}");
        }

        exec(
            &ctx,
            "UPDATE t SET paimon.test_db.t.value = 11 WHERE id = 1",
        )
        .await;
        let rows = ctx.sql(select).await.unwrap().collect().await.unwrap();
        assert_eq!(collect_three_ints(&rows), vec![(11, 20, 30)]);
    }
}

#[tokio::test]
async fn test_update_assignment_qualifier_matches_resolved_catalog() {
    for options in [
        "",
        "WITH ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')",
    ] {
        let (_lower_dir, lower) = create_test_env();
        let (_mixed_dir, mixed) = create_test_env();
        let mut ctx = SQLContext::new();
        ctx.register_catalog("prod", lower).await.unwrap();
        ctx.register_catalog("Prod", mixed).await.unwrap();
        for (catalog, value) in [("Prod", 10), ("prod", 20)] {
            let db = format!(r#""{catalog}".test_db"#);
            exec(&ctx, &format!("CREATE SCHEMA {db}")).await;
            exec(
                &ctx,
                &format!("CREATE TABLE {db}.t (id INT, value INT) {options}"),
            )
            .await;
            exec(
                &ctx,
                &format!("INSERT INTO {db}.t (id, value) VALUES (1, {value})"),
            )
            .await;
        }

        let target = r#"SELECT id, value FROM "Prod".test_db.t"#;
        let other = r#"SELECT id, value FROM "prod".test_db.t"#;
        assert_sql_error(
            &ctx,
            r#"UPDATE Prod.test_db.t SET "prod".test_db.t.value = 99"#,
            "must reference a top-level column of 'Prod.test_db.t'",
        )
        .await;
        assert_eq!(collect_id_value(&ctx, target).await, vec![(1, 10)]);
        assert_eq!(collect_id_value(&ctx, other).await, vec![(1, 20)]);

        exec(
            &ctx,
            r#"UPDATE Prod.test_db.t SET "Prod".test_db.t.value = value + 1 WHERE id = 1"#,
        )
        .await;
        assert_eq!(collect_id_value(&ctx, target).await, vec![(1, 11)]);
        assert_eq!(collect_id_value(&ctx, other).await, vec![(1, 20)]);
    }
}

#[tokio::test]
async fn test_data_evolution_update_preserves_quoted_target() {
    let (_tmp, catalog) = create_test_env();
    let mut ctx = SQLContext::new();
    ctx.register_catalog("table", catalog).await.unwrap();
    let target = r#""table"."Sales"."Events""#;
    exec(&ctx, r#"CREATE SCHEMA "table"."Sales""#).await;
    exec(
        &ctx,
        &format!(
            "CREATE TABLE {target} (id INT, value INT) \
             WITH ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')"
        ),
    )
    .await;
    exec(
        &ctx,
        &format!("INSERT INTO {target} (id, value) VALUES (1, 10)"),
    )
    .await;
    exec(
        &ctx,
        &format!(
            r#"UPDATE {target} SET "Events".value = "Events".value + 1 WHERE "Events".id = 1"#
        ),
    )
    .await;
    let query = format!("SELECT id, value FROM {target}");
    assert_eq!(collect_id_value(&ctx, &query).await, [(1, 11)]);
}

#[tokio::test]
async fn test_update_distinguishes_table_qualifiers_and_quoted_dotted_columns() {
    for options in [
        "",
        "WITH ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')",
    ] {
        let (_tmp, ctx) = setup_sql_context().await;
        exec(
            &ctx,
            &format!(
                r#"CREATE TABLE paimon.test_db.t (
                    id INT, value INT, payload STRUCT<value INT>, "payload.value" INT
                ) {options}"#
            ),
        )
        .await;
        exec(
            &ctx,
            r#"INSERT INTO paimon.test_db.t (id, value, payload, "payload.value")
               VALUES (1, 10, named_struct('value', CAST(20 AS INT)), 30)"#,
        )
        .await;
        assert_sql_error(
            &ctx,
            "UPDATE paimon.test_db.t SET value = 11, t.value = 12",
            "Duplicate column 'value' in UPDATE",
        )
        .await;
        assert_sql_error(
            &ctx,
            "UPDATE paimon.test_db.t SET payload.value = 99",
            "top-level column",
        )
        .await;
        exec(
            &ctx,
            r#"UPDATE paimon.test_db.t SET t.value = 11, "payload.value" = 31 WHERE id = 1"#,
        )
        .await;
        let rows = ctx
            .sql(
                r#"SELECT value, get_field(payload, 'value') AS nested_value, "payload.value"
                   FROM paimon.test_db.t"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(collect_three_ints(&rows), vec![(11, 20, 31)]);
    }
}

#[tokio::test]
async fn test_update_with_where() {
    let (_tmp, sql_context) = setup().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'a_new' WHERE id = 1",
    )
    .await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "a_new".into(), 10),
            (2, "b".into(), 20),
            (3, "c".into(), 30),
            (4, "d".into(), 40),
        ]
    );
}

#[tokio::test]
async fn test_update_with_expression() {
    let (_tmp, sql_context) = setup().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET age = age + 1 WHERE id = 1",
    )
    .await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "a".into(), 11),
            (2, "b".into(), 20),
            (3, "c".into(), 30),
            (4, "d".into(), 40),
        ]
    );
}

#[tokio::test]
async fn test_update_no_match_empty_commit() {
    let (_tmp, sql_context) = setup().await;

    let cnt = dml_count(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'x' WHERE id = 99",
    )
    .await;
    assert_eq!(cnt, 0);

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "a".into(), 10),
            (2, "b".into(), 20),
            (3, "c".into(), 30),
            (4, "d".into(), 40),
        ]
    );
}

#[tokio::test]
async fn test_update_without_where() {
    let (_tmp, sql_context) = setup().await;

    exec(&sql_context, "UPDATE paimon.test_db.t SET age = 0").await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "a".into(), 0),
            (2, "b".into(), 0),
            (3, "c".into(), 0),
            (4, "d".into(), 0),
        ]
    );
}

// ======================= Partitioned table UPDATE =======================

#[tokio::test]
async fn test_update_partitioned_by_non_partition_column() {
    let (_tmp, sql_context) = setup_partitioned().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'x' WHERE id = 1",
    )
    .await;

    assert_eq!(
        query_pt(&sql_context).await,
        vec![
            (1, "x".into(), 1),
            (2, "b".into(), 1),
            (3, "c".into(), 2),
            (4, "d".into(), 2),
        ]
    );
}

#[tokio::test]
async fn test_update_partitioned_by_partition_column() {
    let (_tmp, sql_context) = setup_partitioned().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'x' WHERE pt = 1",
    )
    .await;

    assert_eq!(
        query_pt(&sql_context).await,
        vec![
            (1, "x".into(), 1),
            (2, "x".into(), 1),
            (3, "c".into(), 2),
            (4, "d".into(), 2),
        ]
    );
}

#[tokio::test]
async fn test_update_partitioned_by_both_columns() {
    let (_tmp, sql_context) = setup_partitioned().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'x' WHERE pt = 2 AND id = 3",
    )
    .await;

    assert_eq!(
        query_pt(&sql_context).await,
        vec![
            (1, "a".into(), 1),
            (2, "b".into(), 1),
            (3, "x".into(), 2),
            (4, "d".into(), 2),
        ]
    );
}

// ======================= IN / NOT IN =======================

#[tokio::test]
async fn test_update_in_condition() {
    let (_tmp, sql_context) = setup().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'x' WHERE id IN (1, 3)",
    )
    .await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "x".into(), 10),
            (2, "b".into(), 20),
            (3, "x".into(), 30),
            (4, "d".into(), 40),
        ]
    );
}

#[tokio::test]
async fn test_update_not_in_condition() {
    let (_tmp, sql_context) = setup().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'x' WHERE id NOT IN (1, 3)",
    )
    .await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "a".into(), 10),
            (2, "x".into(), 20),
            (3, "c".into(), 30),
            (4, "x".into(), 40),
        ]
    );
}

// ======================= Cross-column references =======================

#[tokio::test]
async fn test_update_cross_column_reference() {
    let (_tmp, sql_context) = setup().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET age = id * 100 WHERE id <= 2",
    )
    .await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "a".into(), 100),
            (2, "b".into(), 200),
            (3, "c".into(), 30),
            (4, "d".into(), 40),
        ]
    );
}

#[tokio::test]
async fn test_update_multiple_columns_with_expressions() {
    let (_tmp, sql_context) = setup().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'updated', age = age + id WHERE id >= 3",
    )
    .await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "a".into(), 10),
            (2, "b".into(), 20),
            (3, "updated".into(), 33),
            (4, "updated".into(), 44),
        ]
    );
}

// ======================= Successive updates =======================

#[tokio::test]
async fn test_successive_updates() {
    let (_tmp, sql_context) = setup().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET age = 0 WHERE id = 1",
    )
    .await;
    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET age = 99 WHERE id = 1",
    )
    .await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "a".into(), 99),
            (2, "b".into(), 20),
            (3, "c".into(), 30),
            (4, "d".into(), 40),
        ]
    );
}

// ======================= OR condition =======================

#[tokio::test]
async fn test_update_or_condition() {
    let (_tmp, sql_context) = setup().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'x' WHERE id = 1 OR id = 4",
    )
    .await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "x".into(), 10),
            (2, "b".into(), 20),
            (3, "c".into(), 30),
            (4, "x".into(), 40),
        ]
    );
}

// ======================= Range condition =======================

#[tokio::test]
async fn test_update_range_condition() {
    let (_tmp, sql_context) = setup().await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET age = 0 WHERE id >= 2 AND id <= 3",
    )
    .await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "a".into(), 10),
            (2, "b".into(), 0),
            (3, "c".into(), 0),
            (4, "d".into(), 40),
        ]
    );
}

// ======================= Subquery condition =======================

#[tokio::test]
async fn test_update_in_subquery() {
    let (_tmp, sql_context) = setup().await;

    exec(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src AS SELECT * FROM (VALUES (1), (3)) AS t(id)",
    )
    .await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'sub' WHERE id IN (SELECT id FROM paimon.test_db.src)",
    )
    .await;

    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "sub".into(), 10),
            (2, "b".into(), 20),
            (3, "sub".into(), 30),
            (4, "d".into(), 40),
        ]
    );
}

// ======================= NULL handling =======================

#[tokio::test]
async fn test_copy_on_write_update_rejects_null_in_not_null_column() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, age INT NOT NULL)",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO paimon.test_db.t VALUES (1, 'a', 10), (2, 'b', 20)",
    )
    .await;
    let before = query(&ctx).await;

    let non_nullable = "Column 'age' is declared as non-nullable";
    for (sql, message) in [
        (
            "UPDATE paimon.test_db.t SET age = NULL WHERE id = 1",
            non_nullable,
        ),
        (
            "UPDATE paimon.test_db.t SET age = CASE WHEN id = 1 THEN 99 ELSE NULL END",
            non_nullable,
        ),
        (
            "UPDATE paimon.test_db.t SET age = TRY_CAST('invalid' AS INT) WHERE id = 1",
            non_nullable,
        ),
        (
            "UPDATE paimon.test_db.t SET age = 'invalid' WHERE id = 1",
            "Cannot cast string 'invalid' to value of Int32 type",
        ),
    ] {
        assert_sql_error(&ctx, sql, message).await;
        assert_eq!(query(&ctx).await, before, "{sql}");
    }

    assert_eq!(
        dml_count(&ctx, "UPDATE paimon.test_db.t SET age = NULL WHERE id = 3").await,
        0
    );
    assert_eq!(
        dml_count(
            &ctx,
            "UPDATE paimon.test_db.t SET age = CAST(99 AS BIGINT) WHERE id = 1",
        )
        .await,
        1
    );
    assert_eq!(
        query(&ctx).await,
        [(1, "a".into(), 99), (2, "b".into(), 20)]
    );
}

#[tokio::test]
async fn test_update_with_null_values() {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    sql_context
        .sql("CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, age INT)")
        .await
        .unwrap();
    sql_context
        .sql("INSERT INTO paimon.test_db.t VALUES (1, 'a', 10), (2, NULL, 20), (3, 'c', NULL)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET age = 0 WHERE name = 'a'",
    )
    .await;

    let rows = query(&sql_context).await;
    assert_eq!(rows[0], (1, "a".into(), 0));
    assert_eq!(rows[1].0, 2);
    assert_eq!(rows[1].2, 20);
    assert_eq!(rows[2].0, 3);
    drop(tmp);
}

// ======================= Fixed-bucket table =======================

/// Rows of a fixed-bucket table are placed by hashing `bucket-key`, and a filter on
/// that column reads only the matching bucket. An updated bucket key must move the
/// row, or such queries no longer find it.
#[tokio::test]
async fn test_update_bucket_key_moves_row_to_new_bucket() {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, age INT) \
             WITH ('bucket' = '4', 'bucket-key' = 'name')",
        )
        .await
        .unwrap();
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t VALUES \
         (1, 'alice', 10), (2, 'bob', 20), (3, 'carol', 30), (4, 'dave', 40)",
    )
    .await;

    exec(
        &sql_context,
        "UPDATE paimon.test_db.t SET name = 'erin' WHERE id = 1",
    )
    .await;

    assert_eq!(
        query_int_str_int(
            &sql_context,
            "SELECT id, name, age FROM paimon.test_db.t WHERE name = 'erin'",
        )
        .await,
        vec![(1, "erin".into(), 10)]
    );
    assert_eq!(
        query(&sql_context).await,
        vec![
            (1, "erin".into(), 10),
            (2, "bob".into(), 20),
            (3, "carol".into(), 30),
            (4, "dave".into(), 40),
        ]
    );
    drop(tmp);
}

// ======================= Empty table =======================

#[tokio::test]
async fn test_update_empty_table() {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    sql_context
        .sql("CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, age INT)")
        .await
        .unwrap();

    let cnt = dml_count(&sql_context, "UPDATE paimon.test_db.t SET name = 'x'").await;
    assert_eq!(cnt, 0);
    drop(tmp);
}

// ======================= ORDER BY and LIMIT =======================

#[tokio::test]
async fn test_update_with_order_by_and_limit() {
    for options in [
        "",
        "WITH (
            'row-tracking.enabled' = 'true',
            'data-evolution.enabled' = 'true',
            'deletion-vectors.enabled' = 'true'
        )",
    ] {
        let (_tmp, catalog) = create_test_env();
        let sql_context = create_sql_context(catalog).await;
        sql_context
            .sql("CREATE SCHEMA paimon.test_db")
            .await
            .unwrap();
        sql_context
            .sql(&format!(
                "CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, pt INT) \
                 PARTITIONED BY (pt) {options}"
            ))
            .await
            .unwrap();

        // Separate commits and partitions exercise global row selection.
        exec(
            &sql_context,
            "INSERT INTO paimon.test_db.t (id, name, pt) VALUES (1, 'a', 1), (4, 'd', 2)",
        )
        .await;
        exec(
            &sql_context,
            "INSERT INTO paimon.test_db.t (id, name, pt) VALUES (2, 'b', 1), (3, 'c', 2)",
        )
        .await;

        let before = query_pt(&sql_context).await;
        let cnt = dml_count(
            &sql_context,
            "UPDATE paimon.test_db.t SET name = 'x' WHERE id > 1 LIMIT 0",
        )
        .await;
        assert_eq!(cnt, 0);
        assert_eq!(query_pt(&sql_context).await, before);

        // ORDER BY uses the original values of the updated column.
        let cnt = dml_count(
            &sql_context,
            "UPDATE paimon.test_db.t SET id = paimon.test_db.t.id + 10 \
             WHERE t.id <> 4 ORDER BY t.pt DESC, t.id ASC LIMIT 2",
        )
        .await;
        assert_eq!(cnt, 2);
        assert_eq!(
            query_pt(&sql_context).await,
            vec![
                (2, "b".into(), 1),
                (4, "d".into(), 2),
                (11, "a".into(), 1),
                (13, "c".into(), 2),
            ]
        );

        let cnt = dml_count(
            &sql_context,
            "UPDATE paimon.test_db.t SET name = 'limited' LIMIT 1",
        )
        .await;
        assert_eq!(cnt, 1);
        let rows = query_pt(&sql_context).await;
        assert_eq!(
            rows.iter().filter(|(_, name, _)| name == "limited").count(),
            1
        );
    }
}

#[tokio::test]
async fn test_update_selects_rows_before_set() {
    for options in [
        "",
        "WITH (
            'row-tracking.enabled' = 'true',
            'data-evolution.enabled' = 'true',
            'deletion-vectors.enabled' = 'true'
        )",
    ] {
        for (assignment, ordering, expected) in [
            (
                "id + 100",
                "__upd_id",
                vec![(1, "a".into(), 20), (102, "b".into(), 10)],
            ),
            (
                "12 / (2 - id)",
                "id",
                vec![(2, "b".into(), 10), (12, "a".into(), 20)],
            ),
        ] {
            let (_tmp, catalog) = create_test_env();
            let sql_context = create_sql_context(catalog).await;
            sql_context
                .sql("CREATE SCHEMA paimon.test_db")
                .await
                .unwrap();
            sql_context
                .sql(&format!(
                    "CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, __upd_id INT) {options}"
                ))
                .await
                .unwrap();
            exec(
                &sql_context,
                "INSERT INTO paimon.test_db.t (id, name, __upd_id) VALUES (1, 'a', 20), (2, 'b', 10)",
            )
            .await;

            let cnt = dml_count(
                &sql_context,
                &format!(
                    "UPDATE paimon.test_db.t SET id = {assignment} ORDER BY {ordering} LIMIT 1"
                ),
            )
            .await;
            assert_eq!(cnt, 1);
            assert_eq!(
                query_int_str_int(
                    &sql_context,
                    "SELECT id, name, __upd_id FROM paimon.test_db.t ORDER BY id"
                )
                .await,
                expected
            );
        }
    }
}

// ======================= Unsupported cases =======================

#[tokio::test]
async fn test_rejects_primary_key_data_evolution_table_at_create() {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    let error = sql_context
        .sql(
            "CREATE TABLE paimon.test_db.pk_de_t (\
                id INT NOT NULL, name VARCHAR, PRIMARY KEY (id)\
            ) WITH (\
                'bucket' = '1',\
                'row-tracking.enabled' = 'true',\
                'data-evolution.enabled' = 'true'\
            )",
        )
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("Cannot define primary-key for row tracking table"));
    drop(tmp);
}

#[tokio::test]
async fn test_update_rejects_table_alias() {
    let (_tmp, sql_context) = setup().await;

    assert_sql_error(
        &sql_context,
        "UPDATE paimon.test_db.t AS target SET name = 'x' WHERE id = 1",
        "Table alias 'target' in UPDATE is not yet supported",
    )
    .await;
}

/// A value that can't be converted to the column type must not become NULL.
#[tokio::test]
async fn test_update_rejects_values_that_do_not_fit_the_column() {
    let (_tmp, sql_context) = setup().await;
    let before = query(&sql_context).await;

    for (value, message) in [
        ("5000000000", "Can't cast value 5000000000 to type Int32"),
        (
            "CASE WHEN id = 1 THEN age ELSE 5000000000 END",
            "Can't cast value 5000000000 to type Int32",
        ),
        ("name", "Cannot cast string 'a' to value of Int32 type"),
    ] {
        assert_sql_error(
            &sql_context,
            &format!("UPDATE paimon.test_db.t SET age = {value} WHERE id <= 2"),
            message,
        )
        .await;
        assert_eq!(query(&sql_context).await, before, "{value}");
    }
}

#[tokio::test]
async fn test_insert_overwrite_partition_rejects_values_that_do_not_fit_the_column() {
    let (_tmp, sql_context) = setup_partitioned().await;
    let before = query_pt(&sql_context).await;

    assert_sql_error(
        &sql_context,
        "INSERT OVERWRITE paimon.test_db.t PARTITION (pt = 1) SELECT 5000000000, 'x'",
        "Can't cast value 5000000000 to type Int32",
    )
    .await;
    assert_eq!(query_pt(&sql_context).await, before);
}
