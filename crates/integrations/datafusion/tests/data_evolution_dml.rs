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

use common::{collect_id_value, dml_count, exec, setup_sql_context};
use paimon_datafusion::SQLContext;

const ALL_ROWS: &str = "SELECT id, value FROM paimon.test_db.t";

#[tokio::test]
async fn merge_matches_existing_rows_outside_the_scan_window() {
    for properties in [
        "",
        "WITH ('row-tracking.enabled'='true', 'data-evolution.enabled'='true')",
    ] {
        let (_tmp, ctx) = setup_sql_context().await;
        exec(
            &ctx,
            &format!("CREATE TABLE paimon.test_db.t (id INT, value INT) {properties}"),
        )
        .await;
        exec(
            &ctx,
            "INSERT INTO paimon.test_db.t (id, value) VALUES (1, 10)",
        )
        .await;
        exec(
            &ctx,
            "INSERT INTO paimon.test_db.t (id, value) VALUES (2, 20)",
        )
        .await;

        // The source contains a key from the first commit. A windowed target
        // would treat it as missing and insert a second copy.
        exec(&ctx, "SET 'paimon.incremental-between' = '1,2'").await;
        exec(
            &ctx,
            "MERGE INTO paimon.test_db.t t USING (VALUES (1, 11)) s(id, v)
            ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = s.v
            WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.v)",
        )
        .await;
        exec(&ctx, "RESET 'paimon.incremental-between'").await;
        assert_eq!(collect_id_value(&ctx, ALL_ROWS).await, [(1, 11), (2, 20)]);
    }
}

async fn setup(index: &str) -> (tempfile::TempDir, SQLContext, &'static str) {
    let (tmp, ctx) = setup_sql_context().await;
    let (key_type, hit, miss, predicate) = match index {
        "btree" => ("INT", "7", "8", "k = 7"),
        "rtree" => (
            "GEOMETRY",
            "ST_Point(1, 2)",
            "ST_Point(3, 4)",
            "bbox_intersects(k, 0, 0, 1, 2)",
        ),
        _ => unreachable!(),
    };
    exec(
        &ctx,
        &format!(
            "CREATE TABLE paimon.test_db.t (id INT, k {key_type}, value INT) WITH (
                'row-tracking.enabled'='true',
                'data-evolution.enabled'='true',
                'deletion-vectors.enabled'='true',
                'global-index.enabled'='true',
                'scalar-index.search-mode'='fast'
            )"
        ),
    )
    .await;

    // Both batches contain a match, but only the first batch is indexed.
    let insert = "INSERT INTO paimon.test_db.t (id, k, value) VALUES";
    exec(&ctx, &format!("{insert} (1, {miss}, 10), (2, {hit}, 20)")).await;
    exec(
        &ctx,
        &format!(
            "CALL sys.create_global_index(
                table => 'test_db.t', index_column => 'k', index_type => '{index}'
            )"
        ),
    )
    .await;
    exec(&ctx, &format!("{insert} (3, {hit}, 30), (4, {miss}, 40)")).await;
    let select = format!("{ALL_ROWS} WHERE {predicate}");
    assert_eq!(collect_id_value(&ctx, &select).await, [(2, 20)]);
    (tmp, ctx, predicate)
}

async fn check_update(index: &str) {
    let (_tmp, ctx, predicate) = setup(index).await;
    let sql = format!("UPDATE paimon.test_db.t SET value = 99 WHERE {predicate}");
    assert_eq!(dml_count(&ctx, &sql).await, 2);
    assert_eq!(
        collect_id_value(&ctx, ALL_ROWS).await,
        [(1, 10), (2, 99), (3, 99), (4, 40)]
    );
    let select = format!("{ALL_ROWS} WHERE {predicate}");
    assert_eq!(collect_id_value(&ctx, &select).await, [(2, 99)]);
}

async fn check_delete(index: &str) {
    let (_tmp, ctx, predicate) = setup(index).await;
    let sql = format!("DELETE FROM paimon.test_db.t WHERE {predicate}");
    assert_eq!(dml_count(&ctx, &sql).await, 2);
    assert_eq!(collect_id_value(&ctx, ALL_ROWS).await, [(1, 10), (4, 40)]);
}

#[tokio::test]
async fn update_includes_rows_outside_btree_coverage() {
    check_update("btree").await;
}

#[tokio::test]
async fn delete_includes_rows_outside_btree_coverage() {
    check_delete("btree").await;
}

async fn setup_btree_with_unindexed_key() -> (tempfile::TempDir, SQLContext) {
    let (tmp, ctx, _) = setup("btree").await;
    exec(
        &ctx,
        "INSERT INTO paimon.test_db.t (id, k, value) VALUES (5, 9, 50)",
    )
    .await;
    let select = format!("{ALL_ROWS} WHERE k = 9");
    assert!(collect_id_value(&ctx, &select).await.is_empty());
    (tmp, ctx)
}

#[tokio::test]
async fn update_matches_unindexed_row_when_btree_has_no_hits() {
    let (_tmp, ctx) = setup_btree_with_unindexed_key().await;
    let sql = "UPDATE paimon.test_db.t SET value = 99 WHERE k = 9";
    assert_eq!(dml_count(&ctx, sql).await, 1);
    assert_eq!(
        collect_id_value(&ctx, ALL_ROWS).await,
        [(1, 10), (2, 20), (3, 30), (4, 40), (5, 99)]
    );
}

#[tokio::test]
async fn delete_matches_unindexed_row_when_btree_has_no_hits() {
    let (_tmp, ctx) = setup_btree_with_unindexed_key().await;
    let sql = "DELETE FROM paimon.test_db.t WHERE k = 9";
    assert_eq!(dml_count(&ctx, sql).await, 1);
    assert_eq!(
        collect_id_value(&ctx, ALL_ROWS).await,
        [(1, 10), (2, 20), (3, 30), (4, 40)]
    );
}

#[tokio::test]
async fn update_includes_rows_outside_rtree_coverage() {
    check_update("rtree").await;
}

#[tokio::test]
async fn delete_includes_rows_outside_rtree_coverage() {
    check_delete("rtree").await;
}

#[tokio::test]
async fn spatial_predicates_include_rows_outside_rtree_coverage_in_dml() {
    for name in ["st_intersects", "st_contains"] {
        let hit_predicate = format!("{name}(k, ST_Point(1, 2))");
        let unindexed_only = format!("{name}(k, ST_Point(9, 9))");

        let (_tmp, ctx, _) = setup("rtree").await;
        // Row 5 is an unindexed match; row 6 matches only by bounding box.
        exec(
            &ctx,
            "INSERT INTO paimon.test_db.t (id, k, value) VALUES
                (5, ST_Point(9, 9), 50),
                (6, ST_GeomFromText('LINESTRING(0 0, 4 4)'), 60)",
        )
        .await;
        assert_eq!(
            collect_id_value(&ctx, &format!("{ALL_ROWS} WHERE {hit_predicate}")).await,
            [(2, 20)]
        );
        assert!(
            collect_id_value(&ctx, &format!("{ALL_ROWS} WHERE {unindexed_only}"))
                .await
                .is_empty()
        );

        let update_hit = format!("UPDATE paimon.test_db.t SET value = 99 WHERE {hit_predicate}");
        assert_eq!(dml_count(&ctx, &update_hit).await, 2);
        let update_unindexed =
            format!("UPDATE paimon.test_db.t SET value = 55 WHERE {unindexed_only}");
        assert_eq!(dml_count(&ctx, &update_unindexed).await, 1);
        assert_eq!(
            collect_id_value(&ctx, ALL_ROWS).await,
            [(1, 10), (2, 99), (3, 99), (4, 40), (5, 55), (6, 60)]
        );
        assert_eq!(
            collect_id_value(&ctx, &format!("{ALL_ROWS} WHERE {hit_predicate}")).await,
            [(2, 99)]
        );

        let delete_unindexed = format!("DELETE FROM paimon.test_db.t WHERE {unindexed_only}");
        assert_eq!(dml_count(&ctx, &delete_unindexed).await, 1);
        let delete_hit = format!("DELETE FROM paimon.test_db.t WHERE {hit_predicate}");
        assert_eq!(dml_count(&ctx, &delete_hit).await, 2);
        assert_eq!(
            collect_id_value(&ctx, ALL_ROWS).await,
            [(1, 10), (4, 40), (6, 60)]
        );
    }
}

#[tokio::test]
async fn update_uses_full_coverage_only_for_the_target_scan() {
    let (_tmp, ctx, _) = setup("btree").await;
    // LIMIT must pick the unindexed row, while the subquery still sees only id 2.
    let sql = "UPDATE paimon.test_db.t
               SET value = (SELECT MAX(id) FROM paimon.test_db.t WHERE k = 7)
               WHERE k = 7 ORDER BY id DESC LIMIT 1";
    assert_eq!(dml_count(&ctx, sql).await, 1);
    assert_eq!(
        collect_id_value(&ctx, ALL_ROWS).await,
        [(1, 10), (2, 20), (3, 2), (4, 40)]
    );
}

const DATA_EVOLUTION: &str =
    "WITH ('row-tracking.enabled'='true', 'data-evolution.enabled'='true')";

/// A data-evolution table `t (id, value)` and a source `src` with rows (1, 10) and (2, 20).
async fn setup_positional_insert() -> (tempfile::TempDir, SQLContext) {
    let (tmp, ctx) = setup_sql_context().await;
    for sql in [
        &format!("CREATE TABLE paimon.test_db.t (id INT, value INT) {DATA_EVOLUTION}"),
        "CREATE TABLE paimon.test_db.src (id INT, value INT)",
        "INSERT INTO paimon.test_db.src VALUES (1, 10), (2, 20)",
    ] {
        exec(&ctx, sql).await;
    }
    (tmp, ctx)
}

async fn plan_error(ctx: &SQLContext, sql: &str) -> String {
    match ctx.sql(sql).await {
        Ok(_) => panic!("{sql} should fail"),
        Err(error) => error.to_string(),
    }
}

#[tokio::test]
async fn insert_without_columns_ignores_the_virtual_row_id() {
    let (_tmp, ctx) = setup_positional_insert().await;
    for (sql, expected) in [
        (
            "INSERT INTO paimon.test_db.t VALUES (1, 11), (2, 22)",
            vec![(1, 11), (2, 22)],
        ),
        (
            "INSERT INTO paimon.test_db.t SELECT * FROM paimon.test_db.src",
            vec![(1, 10), (2, 20)],
        ),
        (
            "INSERT INTO paimon.test_db.t SELECT value, id FROM paimon.test_db.src",
            vec![(10, 1), (20, 2)],
        ),
        (
            "INSERT INTO paimon.test_db.t WITH s AS (SELECT 3 AS a, 30 AS b) SELECT * FROM s",
            vec![(3, 30)],
        ),
        (
            "INSERT INTO paimon.test_db.t SELECT * FROM paimon.test_db.src VERSION AS OF 1",
            vec![(1, 10), (2, 20)],
        ),
        (
            "EXPLAIN ANALYZE INSERT INTO paimon.test_db.t VALUES (4, 40)",
            vec![(4, 40)],
        ),
        // Explicit column lists, in another order and partial.
        (
            "INSERT INTO paimon.test_db.t (value, id) VALUES (50, 5)",
            vec![(5, 50)],
        ),
    ] {
        exec(&ctx, sql).await;
        assert_eq!(collect_id_value(&ctx, ALL_ROWS).await, expected, "{sql}");
        exec(&ctx, "TRUNCATE TABLE paimon.test_db.t").await;
    }

    exec(
        &ctx,
        "PREPARE add_row AS INSERT INTO paimon.test_db.t VALUES ($1, $2)",
    )
    .await;
    exec(&ctx, "EXECUTE add_row(6, 60)").await;
    assert_eq!(collect_id_value(&ctx, ALL_ROWS).await, [(6, 60)]);

    exec(&ctx, "INSERT INTO paimon.test_db.t (id) VALUES (7)").await;
    let nulls = "SELECT id FROM paimon.test_db.t WHERE id = 7 AND value IS NULL";
    assert_eq!(common::row_count(&ctx, nulls).await, 1);
}

#[tokio::test]
async fn insert_without_columns_checks_the_value_count() {
    let (_tmp, ctx) = setup_positional_insert().await;
    exec(&ctx, "INSERT INTO paimon.test_db.t VALUES (7, 70)").await;
    for insert in ["INSERT INTO", "INSERT OVERWRITE"] {
        for (source, message) in [
            ("VALUES (1)", "got 1 values in row 0 but expected 2"),
            ("VALUES (1, 2, 3)", "got 3 values in row 0 but expected 2"),
            ("SELECT 1", "Column count doesn't match insert query!"),
            ("SELECT 1, 2, 3", "Column count doesn't match insert query!"),
            // Only the name of the last column is that of the virtual row ID.
            (
                "SELECT 1, 2, 33 AS \"_ROW_ID\"",
                "Column count doesn't match insert query!",
            ),
            (
                "SELECT * FROM (SELECT id, value, id AS \"_ROW_ID\" FROM paimon.test_db.src) s",
                "Column count doesn't match insert query!",
            ),
            (
                "SELECT id, value, value AS \"_ROW_ID\" FROM paimon.test_db.t",
                "Column count doesn't match insert query!",
            ),
            (
                "SELECT * FROM paimon.test_db.t UNION ALL SELECT 1, 2, 3",
                "Column count doesn't match insert query!",
            ),
            // DISTINCT ON has its own select list, above a scan with a real `_ROW_ID`.
            (
                "SELECT DISTINCT ON (id) id, value, 33 AS \"_ROW_ID\" FROM paimon.test_db.t",
                "Column count doesn't match insert query!",
            ),
            (
                "SELECT DISTINCT ON (id) id, value, value * 100 AS \"_ROW_ID\"
                 FROM paimon.test_db.t ORDER BY id",
                "Column count doesn't match insert query!",
            ),
            (
                "SELECT DISTINCT ON (id) id, value, value AS \"_ROW_ID\" FROM paimon.test_db.t",
                "Column count doesn't match insert query!",
            ),
        ] {
            let sql = format!("{insert} paimon.test_db.t {source}");
            let error = plan_error(&ctx, &sql).await;
            assert!(error.contains(message), "{sql}: {error}");
        }
    }
    // The failed OVERWRITEs must not have replaced anything either.
    assert_eq!(collect_id_value(&ctx, ALL_ROWS).await, [(7, 70)]);
}

#[tokio::test]
async fn insert_without_columns_reads_from_a_data_evolution_table() {
    let (_tmp, ctx) = setup_positional_insert().await;
    exec(
        &ctx,
        &format!("CREATE TABLE paimon.test_db.de_src (id INT, value INT) {DATA_EVOLUTION}"),
    )
    .await;
    exec(
        &ctx,
        &format!("CREATE TABLE paimon.test_db.narrow (id INT) {DATA_EVOLUTION}"),
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO paimon.test_db.de_src (id, value) VALUES (1, 10), (2, 20)",
    )
    .await;

    // The wildcard also returns the source's `_ROW_ID`, which must not be written.
    for source in [
        "SELECT * FROM paimon.test_db.de_src",
        "SELECT * FROM (SELECT * FROM paimon.test_db.de_src WHERE id > 0) s",
        "SELECT * FROM paimon.test_db.de_src VERSION AS OF 1",
        "WITH s AS (SELECT * FROM paimon.test_db.de_src) SELECT * FROM s ORDER BY id LIMIT 5",
        "SELECT DISTINCT * FROM paimon.test_db.de_src",
        "SELECT DISTINCT ON (id) id, value, \"_ROW_ID\" FROM paimon.test_db.de_src",
        "SELECT DISTINCT ON (id) * FROM paimon.test_db.de_src ORDER BY id",
        "SELECT id, value, \"_ROW_ID\" FROM paimon.test_db.de_src GROUP BY id, value, \"_ROW_ID\"",
        "SELECT * FROM paimon.test_db.de_src WHERE id = 1
         UNION ALL SELECT * FROM paimon.test_db.de_src WHERE id = 2",
        "SELECT d.* FROM paimon.test_db.src s JOIN paimon.test_db.de_src d ON s.id = d.id",
        "SELECT id, value FROM paimon.test_db.de_src",
    ] {
        exec(&ctx, &format!("INSERT OVERWRITE paimon.test_db.t {source}")).await;
        assert_eq!(
            collect_id_value(&ctx, ALL_ROWS).await,
            [(1, 10), (2, 20)],
            "{source}"
        );
    }

    // `id, _ROW_ID` has as many columns as the target, but is not `id, value`.
    let error = plan_error(
        &ctx,
        "INSERT INTO paimon.test_db.t SELECT * FROM paimon.test_db.narrow",
    )
    .await;
    assert!(error.contains(ROW_ID_ERROR), "{error}");
}

const ROW_ID_ERROR: &str = "of the INSERT source contains the virtual _ROW_ID";

#[tokio::test]
async fn insert_without_columns_never_writes_the_virtual_row_id() {
    let (_tmp, ctx) = setup_sql_context().await;
    for (table, columns) in [
        ("t", "item INT, id INT, value BIGINT"),
        ("narrow", "id INT"),
        ("wide", "id INT, value BIGINT"),
    ] {
        let sql = format!("CREATE TABLE paimon.test_db.{table} ({columns}) {DATA_EVOLUTION}");
        exec(&ctx, &sql).await;
    }
    for sql in [
        "INSERT INTO paimon.test_db.narrow (id) VALUES (9), (10)",
        "INSERT INTO paimon.test_db.wide (id, value) VALUES (1, 10), (2, 20)",
        "INSERT INTO paimon.test_db.t (item, id, value) VALUES (7, 7, 70)",
    ] {
        exec(&ctx, sql).await;
    }
    let count = |filter: &str| format!("SELECT item FROM paimon.test_db.t WHERE {filter}");
    let original = count("item = 7 AND id = 7 AND value = 70");

    let too_many = "Column count doesn't match insert query!";
    for insert in ["INSERT INTO", "INSERT OVERWRITE"] {
        for (source, message) in [
            // As many columns as the target, one of them the virtual `_ROW_ID`.
            (
                "SELECT unnest([1, 2]) AS item, n.* FROM paimon.test_db.narrow n",
                ROW_ID_ERROR,
            ),
            (
                "SELECT 1 AS item, n.* FROM paimon.test_db.narrow n",
                ROW_ID_ERROR,
            ),
            (
                "SELECT n.*, 200 AS value FROM paimon.test_db.narrow n",
                ROW_ID_ERROR,
            ),
            (
                "SELECT 1 AS item, n.* FROM paimon.test_db.narrow n UNION ALL SELECT 2, 20, 200",
                ROW_ID_ERROR,
            ),
            // The name of the last column is that of the first branch.
            (
                "SELECT 2, 20, 200 UNION ALL SELECT 1, n.* FROM paimon.test_db.narrow n",
                ROW_ID_ERROR,
            ),
            (
                "SELECT 2, 20, CAST(200 AS INT) UNION SELECT 1, n.* FROM paimon.test_db.narrow n",
                ROW_ID_ERROR,
            ),
            (
                "SELECT * FROM (SELECT 1, n.* FROM paimon.test_db.narrow n) s(item, id, value)",
                ROW_ID_ERROR,
            ),
            // One more column than the target, but not a plain `_ROW_ID` at the end.
            (
                "SELECT 1 AS item, w.* FROM paimon.test_db.wide w UNION ALL SELECT 2, 20, 200, 3",
                too_many,
            ),
            (
                "SELECT a.*, b.* FROM paimon.test_db.narrow a CROSS JOIN paimon.test_db.narrow b",
                too_many,
            ),
            ("SELECT 1, 2, 3, unnest([33]) AS \"_ROW_ID\"", too_many),
        ] {
            let sql = format!("{insert} paimon.test_db.t {source}");
            let error = plan_error(&ctx, &sql).await;
            assert!(error.contains(message), "{sql}: {error}");
        }
    }
    assert_eq!(common::row_count(&ctx, &original).await, 1);
    assert_eq!(common::row_count(&ctx, &count("true")).await, 1);

    // With the source's stored columns matching the target, `_ROW_ID` is left out.
    for (source, rows) in [
        (
            "SELECT unnest([1, 2]) AS item, w.* FROM paimon.test_db.wide w",
            4,
        ),
        (
            "SELECT 1 AS item, w.* FROM paimon.test_db.wide w
             UNION ALL SELECT 2, w.* FROM paimon.test_db.wide w",
            4,
        ),
        // Computed from `_ROW_ID`, and listed columns, are both on purpose.
        (
            "SELECT 1, id, \"_ROW_ID\" * 0 + id * 10 FROM paimon.test_db.wide",
            2,
        ),
    ] {
        exec(&ctx, &format!("INSERT OVERWRITE paimon.test_db.t {source}")).await;
        let copied = count("item IN (1, 2) AND value = id * 10");
        assert_eq!(common::row_count(&ctx, &copied).await, rows, "{source}");
        assert_eq!(
            common::row_count(&ctx, &count("true")).await,
            rows,
            "{source}"
        );
    }
    exec(
        &ctx,
        "INSERT OVERWRITE paimon.test_db.t (item, id, value)
         SELECT 1, id, \"_ROW_ID\" FROM paimon.test_db.wide",
    )
    .await;
    assert_eq!(common::row_count(&ctx, &count("value IN (0, 1)")).await, 2);
}

#[tokio::test]
async fn insert_overwrite_without_columns_on_partitioned_table() {
    let (_tmp, ctx) = setup_sql_context().await;
    exec(
        &ctx,
        &format!(
            "CREATE TABLE paimon.test_db.t (id INT, value INT, pt INT)
             PARTITIONED BY (pt) {DATA_EVOLUTION}"
        ),
    )
    .await;
    let partition = |pt: i32| format!("{ALL_ROWS} WHERE pt = {pt}");

    exec(
        &ctx,
        "INSERT INTO paimon.test_db.t VALUES (1, 10, 1), (2, 20, 2)",
    )
    .await;
    // Dynamic partition overwrite replaces only the partitions in the source.
    exec(
        &ctx,
        "INSERT OVERWRITE paimon.test_db.t VALUES (3, 30, 1), (4, 40, 1)",
    )
    .await;
    assert_eq!(
        collect_id_value(&ctx, &partition(1)).await,
        [(3, 30), (4, 40)]
    );
    assert_eq!(collect_id_value(&ctx, &partition(2)).await, [(2, 20)]);

    // Static partition columns are not part of the source.
    exec(
        &ctx,
        "INSERT OVERWRITE paimon.test_db.t PARTITION (pt = 2) VALUES (5, 50)",
    )
    .await;
    exec(
        &ctx,
        "INSERT OVERWRITE paimon.test_db.t PARTITION (pt = 1) SELECT 6, 60",
    )
    .await;
    assert_eq!(collect_id_value(&ctx, &partition(1)).await, [(6, 60)]);
    assert_eq!(collect_id_value(&ctx, &partition(2)).await, [(5, 50)]);
    let error = plan_error(
        &ctx,
        "INSERT OVERWRITE paimon.test_db.t PARTITION (pt = 2) VALUES (5, 50, 2)",
    )
    .await;
    assert!(
        error.contains("expected 2 non-partition columns"),
        "{error}"
    );
}
