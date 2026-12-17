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
