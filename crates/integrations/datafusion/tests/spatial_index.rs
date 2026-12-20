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

use common::{assert_sql_error, collect_id_value, exec, files_under, row_count, setup_sql_context};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int32Type;
use datafusion::common::{ScalarValue, TableReference};
use datafusion::logical_expr::{col, lit, TableProviderFilterPushDown};
use paimon_datafusion::SQLContext;

async fn assert_ids(ctx: &SQLContext, table: &str, filter: &str, expected: &[i32]) {
    let sql = format!("SELECT id FROM {table} WHERE {filter} ORDER BY id");
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    let ids: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(ids, expected, "{sql}");
}

#[tokio::test]
async fn bbox_intersects_uses_the_geometry_index_in_sql() {
    let (_tmp, ctx) = setup_sql_context().await;
    let table = "paimon.test_db.spatial";
    exec(
        &ctx,
        &format!(
            "CREATE TABLE {table} (id INT, shape GEOMETRY('EPSG:3857')) WITH (
                'row-tracking.enabled'='true',
                'data-evolution.enabled'='true',
                'global-index.enabled'='true',
                'scalar-index.search-mode'='fast',
                'rtree-index.records-per-file'='1'
            )"
        ),
    )
    .await;
    let wkb = "decode('0101000000000000000000F03F0000000000000040', 'hex')";
    exec(
        &ctx,
        &format!("INSERT INTO {table} (id, shape) VALUES (0, {wkb}), (1, NULL)"),
    )
    .await;
    exec(
        &ctx,
        "CALL sys.create_global_index(
            table => 'test_db.spatial', index_column => 'shape', index_type => 'rtree'
        )",
    )
    .await;
    exec(
        &ctx,
        &format!("INSERT INTO {table} (id, shape) VALUES (2, {wkb})"),
    )
    .await;
    let query = format!("SELECT id FROM {table} WHERE bbox_intersects(shape, 0, 0, 1, 2)");
    assert_eq!(row_count(&ctx, &query).await, 1);
    assert_eq!(
        row_count(
            &ctx,
            &format!("SELECT id FROM {table} WHERE bbox_intersects(shape, 3, 0, 5, 2)")
        )
        .await,
        0
    );
    exec(
        &ctx,
        "CALL sys.drop_global_index(
            table => 'test_db.spatial', index_column => 'shape', index_type => 'rtree'
        )",
    )
    .await;
    assert_eq!(row_count(&ctx, &query).await, 2);
    assert_eq!(
        row_count(
            &ctx,
            &format!("SELECT id FROM {table} WHERE bbox_intersects(shape, 0, 0, 1, 2) IS NULL")
        )
        .await,
        1
    );
    assert_eq!(
        row_count(
            &ctx,
            &format!("SELECT id FROM {table} WHERE NOT bbox_intersects(shape, 3, 3, 4, 4)")
        )
        .await,
        2
    );
    exec(
        &ctx,
        "CREATE TABLE paimon.test_db.globe (shape GEOGRAPHY)
         WITH ('row-tracking.enabled'='true', 'data-evolution.enabled'='true')",
    )
    .await;
    for sql in [
        "SELECT bbox_intersects(shape, 0, 0, 1, 2) FROM paimon.test_db.globe",
        "CALL sys.create_global_index(table => 'test_db.globe', index_column => 'shape', index_type => 'rtree')",
    ] {
        assert_sql_error(&ctx, sql, "GEOMETRY").await;
    }
}

#[tokio::test]
async fn spatial_predicates_prune_with_rtree_and_keep_exact_filters() {
    let (_tmp, ctx) = setup_sql_context().await;
    let table = "paimon.test_db.exact_spatial";
    exec(
        &ctx,
        &format!(
            "CREATE TABLE {table} (id INT, tag INT, shape GEOMETRY('EPSG:3857')) WITH (
                'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                'global-index.enabled'='true', 'scalar-index.search-mode'='fast'
            )"
        ),
    )
    .await;
    exec(
        &ctx,
        &format!(
            "INSERT INTO {table} (id, tag, shape) VALUES
                (0, 0, st_geomfromtext('LINESTRING(0 0, 4 4)')),
                (1, 1, st_geomfromtext('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 3,3 3,3 1,1 1))')),
                (2, 2, st_point(1, 2)),
                (3, 3, st_point(40, 40)),
                (4, 4, st_point(2, 2))"
        ),
    )
    .await;
    for (column, index_type) in [("shape", "rtree"), ("id", "btree")] {
        exec(
            &ctx,
            &format!(
                "CALL sys.create_global_index(
                    table => 'test_db.exact_spatial', index_column => '{column}', index_type => '{index_type}'
                )"
            ),
        )
        .await;
    }
    // This matching point is outside the indexed row ranges.
    exec(
        &ctx,
        &format!("INSERT INTO {table} (id, tag, shape) VALUES (5, 5, st_point(1, 2))"),
    )
    .await;

    let point = "CAST(st_geomfromtext('POINT(1 2)') AS GEOMETRY('EPSG:3857'))";
    let point_z = "CAST(st_geomfromtext('POINT Z (1 2 3)') AS GEOMETRY('EPSG:3857'))";
    for (filter, ids) in [
        (format!("st_intersects(shape, {point})"), &[1, 2][..]),
        (format!("st_intersects({point}, shape)"), &[1, 2][..]),
        (format!("st_contains(shape, {point})"), &[2][..]),
        (format!("st_contains({point}, shape)"), &[2][..]),
        (
            format!("st_intersects(shape, {point}) IS TRUE"),
            &[1, 2][..],
        ),
        (
            format!("st_intersects(shape, {point}) OR id = 3"),
            &[1, 2, 3][..],
        ),
        (
            format!("st_intersects(shape, {point}) OR tag = 3"),
            &[1, 2, 3, 5][..],
        ),
        (format!("st_intersects(shape, {point_z})"), &[1, 2, 5][..]),
        (format!("st_contains(shape, {point_z})"), &[2, 5][..]),
        (format!("NOT st_intersects(shape, {point})"), &[0, 3, 4][..]),
        (
            format!("NOT st_contains(shape, {point})"),
            &[0, 1, 3, 4][..],
        ),
    ] {
        assert_ids(&ctx, table, &filter, ids).await;
    }
    let hole = "CAST(st_point(2, 2) AS GEOMETRY('EPSG:3857'))";
    assert_ids(
        &ctx,
        table,
        &format!("st_intersects(shape, {hole})"),
        &[0, 4],
    )
    .await;

    let sql = format!("SELECT id FROM {table} WHERE st_contains(shape, {point}) LIMIT 1");
    let frame = ctx.sql(&sql).await.unwrap();
    let plan = frame.clone().create_physical_plan().await.unwrap();
    let plan_text = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    let scan = plan_text
        .lines()
        .find(|line| line.contains("PaimonTableScan:"))
        .unwrap();
    assert!(
        !scan.contains(", limit=") && !scan.contains(", predicate="),
        "{plan_text}"
    );
    assert_eq!(
        frame
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        1
    );

    for name in ["st_intersects", "st_contains"] {
        for (invalid, error) in [
            ("unhex('0101000020110F000000000000000059400000000000005940')", "does not accept WKB with an embedded SRID"),
            ("CAST(st_geomfromtext('POLYGON((100 100,104 100,100 104))') AS GEOMETRY('EPSG:3857'))", "rings must be closed"),
        ] {
            assert_sql_error(&ctx, &format!("SELECT id FROM {table} WHERE {name}(shape, {invalid})"), error).await;
        }
    }
    let empty = "CAST(st_geomfromtext('POINT EMPTY') AS GEOMETRY('EPSG:3857'))";
    assert_ids(&ctx, table, &format!("st_intersects(shape, {empty})"), &[]).await;

    exec(
        &ctx,
        "CALL sys.drop_global_index(table => 'test_db.exact_spatial', index_column => 'shape', index_type => 'rtree')",
    )
    .await;
    assert_ids(
        &ctx,
        table,
        &format!("st_intersects(shape, {point})"),
        &[1, 2, 5],
    )
    .await;
}

#[tokio::test]
async fn spatial_predicates_accept_unindexed_3d_wkb_in_full_mode() {
    let (_tmp, ctx) = setup_sql_context().await;
    let table = "paimon.test_db.spatial_3d";
    exec(
        &ctx,
        &format!(
            "CREATE TABLE {table} (id INT, shape GEOMETRY) WITH (
                'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                'global-index.enabled'='true', 'scalar-index.search-mode'='full'
            )"
        ),
    )
    .await;
    exec(
        &ctx,
        &format!("INSERT INTO {table} (id, shape) VALUES (0, st_point(1, 2)), (1, st_point(9, 9))"),
    )
    .await;
    exec(
        &ctx,
        "CALL sys.create_global_index(table => 'test_db.spatial_3d', index_column => 'shape', index_type => 'rtree')",
    )
    .await;
    exec(
        &ctx,
        &format!("INSERT INTO {table} (id, shape) VALUES (2, st_geomfromtext('POINT Z (1 2 3)'))"),
    )
    .await;
    for indexed in [true, false] {
        if !indexed {
            exec(
                &ctx,
                "CALL sys.drop_global_index(table => 'test_db.spatial_3d', index_column => 'shape', index_type => 'rtree')",
            )
            .await;
        }
        for name in ["st_intersects", "st_contains"] {
            assert_ids(
                &ctx,
                table,
                &format!("{name}(shape, st_point(1, 2))"),
                &[0, 2],
            )
            .await;
        }
    }
}

async fn assert_spatial_variant_results(ctx: &SQLContext, table: &str, expected: &[(i32, i32)]) {
    let mut expected_with_id = expected.to_vec();
    expected_with_id.push((39, 390));
    for name in ["st_intersects", "st_contains"] {
        let spatial = format!("{name}(shape, st_point(1, 2))");
        for (filter, expected) in [
            (spatial.clone(), expected),
            (format!("{spatial} IS TRUE"), expected),
            (format!("{spatial} = TRUE"), expected),
            (format!("TRUE = {spatial}"), expected),
            (format!("{spatial} OR id = 39"), expected_with_id.as_slice()),
        ] {
            let ids: Vec<_> = expected.iter().map(|&(id, _)| id).collect();
            assert_ids(ctx, table, &filter, &ids).await;
            let sql = format!(
                "SELECT id, variant_get(payload, '$.x', 'int') AS value FROM {table} WHERE {filter}"
            );
            let plan = ctx
                .sql(&sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let plan_text = datafusion::physical_plan::displayable(plan.as_ref())
                .indent(true)
                .to_string();
            assert!(
                plan_text.contains("PushedVariants=[payload=[$.x]]"),
                "{sql}\n{plan_text}"
            );
            assert_eq!(collect_id_value(ctx, &sql).await, expected, "{sql}");
        }
    }
}

#[tokio::test]
async fn variant_projection_preserves_spatial_index_filtering() {
    let (_tmp, ctx) = setup_sql_context().await;
    let shredding = r#"{"type":"ROW","fields":[{"name":"payload","type":{"type":"ROW","fields":[{"name":"x","type":"INT"}]}}]}"#;
    for (mode, appended_shape) in [
        ("fast", "st_point(1, 2)"),
        ("full", "st_geomfromtext('POINT Z (1 2 3)')"),
    ] {
        let name = format!("test_db.spatial_variant_{mode}");
        let table = format!("paimon.{name}");
        exec(
            &ctx,
            &format!(
                "CREATE TABLE {table} (id INT, shape GEOMETRY, payload VARIANT) WITH (
                    'file.format'='parquet',
                    'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                    'global-index.enabled'='true', 'scalar-index.search-mode'='{mode}',
                    'variant.shreddingSchema'='{shredding}'
                )"
            ),
        )
        .await;
        exec(
            &ctx,
            &format!(
                r#"INSERT INTO {table} (id, shape, payload)
                   SELECT 1, st_point(1, 2), parse_json('{{"x":10}}')
                   UNION ALL
                   SELECT 2, st_geomfromtext('LINESTRING(0 0, 4 4)'), parse_json('{{"x":20}}')
                   UNION ALL
                   SELECT 39, st_point(9, 9), parse_json('{{"x":390}}')"#
            ),
        )
        .await;
        for (column, index_type) in [("shape", "rtree"), ("id", "btree")] {
            exec(
                &ctx,
                &format!("CALL sys.create_global_index(table => '{name}', index_column => '{column}', index_type => '{index_type}')"),
            )
            .await;
        }
        exec(
            &ctx,
            &format!(
                r#"INSERT INTO {table} (id, shape, payload)
                   SELECT 3, {appended_shape}, parse_json('{{"x":30}}')"#
            ),
        )
        .await;
        if mode == "fast" {
            assert_spatial_variant_results(&ctx, &table, &[(1, 10)]).await;
            exec(
                &ctx,
                &format!("CALL sys.drop_global_index(table => '{name}', index_column => 'shape', index_type => 'rtree')"),
            )
            .await;
        }
        assert_spatial_variant_results(&ctx, &table, &[(1, 10), (3, 30)]).await;
    }
}

#[tokio::test]
async fn spatial_envelope_pushdown_requires_data_evolution_without_query_auth() {
    let (_tmp, ctx) = setup_sql_context().await;
    let state = ctx.ctx().state();
    let predicate = &state.scalar_functions()["st_intersects"];
    let filter = predicate.call(vec![
        col("shape"),
        lit(ScalarValue::Binary(Some(vec![
            1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 240, 63, 0, 0, 0, 0, 0, 0, 0, 64,
        ]))),
    ]);
    let evolution = "'row-tracking.enabled'='true', 'data-evolution.enabled'='true'";
    for (name, options, expected) in [
        (
            "plain",
            "'bucket'='-1'".into(),
            TableProviderFilterPushDown::Unsupported,
        ),
        (
            "authorized",
            format!("{evolution}, 'query-auth.enabled'='true'"),
            TableProviderFilterPushDown::Unsupported,
        ),
        (
            "evolved",
            evolution.into(),
            TableProviderFilterPushDown::Inexact,
        ),
    ] {
        exec(
            &ctx,
            &format!("CREATE TABLE paimon.test_db.{name} (shape GEOMETRY) WITH ({options})"),
        )
        .await;
        let provider = ctx
            .ctx()
            .table_provider(TableReference::full("paimon", "test_db", name))
            .await
            .unwrap();
        assert_eq!(
            provider.supports_filters_pushdown(&[&filter]).unwrap(),
            vec![expected],
            "{name}"
        );
    }
}

#[tokio::test]
async fn spatial_intersects_handles_collections_with_rtree() {
    let (_tmp, ctx) = setup_sql_context().await;
    let table = "paimon.test_db.spatial_collections";
    let adjacent = "st_geomfromtext('GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),POLYGON((4 0,8 0,8 4,4 4,4 0)))')";
    let overlapping = "st_geomfromtext('GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),POLYGON((2 2,6 2,6 6,2 6,2 2)))')";
    exec(
        &ctx,
        &format!(
            "CREATE TABLE {table} (id INT, shape GEOMETRY) WITH (
                'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                'global-index.enabled'='true', 'scalar-index.search-mode'='fast'
            )"
        ),
    )
    .await;
    exec(
        &ctx,
        &format!(
            "INSERT INTO {table} (id, shape) VALUES
                (0, {adjacent}),
                (1, {overlapping}),
                (2, st_point(4, 2)),
                (3, st_point(3, 3)),
                (4, st_point(20, 20)),
                (6, st_point(1, 5))"
        ),
    )
    .await;
    exec(
        &ctx,
        "CALL sys.create_global_index(table => 'test_db.spatial_collections', index_column => 'shape', index_type => 'rtree')",
    )
    .await;
    // No indexed envelope hits these constants. Pruning would hide the errors.
    let distant = "st_geomfromtext('GEOMETRYCOLLECTION(POLYGON((100 100,104 100,100 104,100 100)),POLYGON((110 110,114 110,110 114,110 110)))')";
    let mixed = "st_geomfromtext('GEOMETRYCOLLECTION(POLYGON((100 100,104 100,100 104,100 100)),LINESTRING(99 102,105 102))')";
    for (query, expected) in [(distant, "multiple polygons"), (mixed, "mixed-dimension")] {
        assert_sql_error(
            &ctx,
            &format!("SELECT id FROM {table} WHERE st_contains(shape, {query})"),
            expected,
        )
        .await;
        assert_ids(&ctx, table, &format!("st_intersects(shape, {query})"), &[]).await;
    }
    assert_sql_error(
        &ctx,
        &format!("SELECT id FROM {table} WHERE st_contains(shape, st_point(4, 2))"),
        "multiple polygons",
    )
    .await;

    // Unindexed match used to verify that collection constants actually trigger R-tree pruning.
    exec(
        &ctx,
        &format!("INSERT INTO {table} (id, shape) VALUES (5, st_point(4, 2))"),
    )
    .await;

    for indexed in [true, false] {
        if !indexed {
            exec(
                &ctx,
                "CALL sys.drop_global_index(table => 'test_db.spatial_collections', index_column => 'shape', index_type => 'rtree')",
            )
            .await;
        }
        let point_4_2 = if indexed {
            &[0, 1, 2][..]
        } else {
            &[0, 1, 2, 5][..]
        };
        let collection_hits = if indexed {
            &[0, 1, 2, 3][..]
        } else {
            &[0, 1, 2, 3, 5][..]
        };
        for (filter, expected) in [
            ("st_intersects(shape, st_point(4, 2))", point_4_2),
            ("st_intersects(st_point(4, 2), shape)", point_4_2),
            ("st_intersects(shape, st_point(3, 3))", &[0, 1, 3][..]),
            (
                &format!("st_intersects(shape, {adjacent})"),
                collection_hits,
            ),
            (
                &format!("st_intersects({overlapping}, shape)"),
                collection_hits,
            ),
        ] {
            assert_ids(&ctx, table, filter, expected).await;
        }
    }
}

#[tokio::test]
async fn spatial_contains_skips_disjoint_unsupported_collection_rows_with_rtree() {
    let (_tmp, ctx) = setup_sql_context().await;
    for (name, collection, expected_error) in [
        (
            "contains_mixed",
            "st_geomfromtext('GEOMETRYCOLLECTION(POINT(0 0),LINESTRING(0 0,1 1))')",
            "mixed-dimension",
        ),
        (
            "contains_multi_polygon",
            "st_geomfromtext('GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),POLYGON((2 2,6 2,6 6,2 6,2 2)))')",
            "multiple polygons",
        ),
    ] {
        let table = format!("paimon.test_db.{name}");
        exec(
            &ctx,
            &format!(
                "CREATE TABLE {table} (id INT, shape GEOMETRY) WITH (
                    'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                    'global-index.enabled'='true', 'scalar-index.search-mode'='full'
                )"
            ),
        )
        .await;
        exec(
            &ctx,
            &format!(
                "INSERT INTO {table} (id, shape) VALUES
                    (1, {collection}),
                    (2, st_point(20, 20))"
            ),
        )
        .await;
        let disjoint_query =
            format!("SELECT id FROM {table} WHERE st_contains(shape, st_point(20, 20))");
        assert_sql_error(&ctx, &disjoint_query, expected_error).await;

        exec(
            &ctx,
            &format!(
                "CALL sys.create_global_index(table => 'test_db.{name}', index_column => 'shape', index_type => 'rtree')"
            ),
        )
        .await;
        assert_ids(&ctx, &table, "st_contains(shape, st_point(20, 20))", &[2]).await;
        assert_sql_error(
            &ctx,
            &format!("SELECT id FROM {table} WHERE st_contains(shape, st_point(0, 0))"),
            expected_error,
        )
        .await;

        exec(
            &ctx,
            &format!(
                "CALL sys.drop_global_index(table => 'test_db.{name}', index_column => 'shape', index_type => 'rtree')"
            ),
        )
        .await;
        assert_sql_error(&ctx, &disjoint_query, expected_error).await;
    }
}

#[tokio::test]
async fn failed_build_removes_already_written_spatial_files() {
    let (warehouse, ctx) = setup_sql_context().await;
    exec(
        &ctx,
        "CREATE TABLE paimon.test_db.invalid_wkb (shape GEOMETRY) WITH (
            'row-tracking.enabled'='true',
            'data-evolution.enabled'='true',
            'rtree-index.records-per-file'='1'
        )",
    )
    .await;
    let wkb = "decode('0101000000000000000000F03F0000000000000040', 'hex')";
    exec(
        &ctx,
        &format!(
            "INSERT INTO paimon.test_db.invalid_wkb (shape) VALUES ({wkb}), ({wkb}), (decode('01', 'hex'))"
        ),
    )
    .await;
    assert_sql_error(
        &ctx,
        "CALL sys.create_global_index(
            table => 'test_db.invalid_wkb', index_column => 'shape', index_type => 'rtree'
        )",
        "Index build failed",
    )
    .await;
    assert_eq!(
        row_count(
            &ctx,
            "SELECT * FROM paimon.test_db.invalid_wkb$table_indexes"
        )
        .await,
        0
    );
    assert!(!files_under(warehouse.path())
        .iter()
        .any(|file| file.extension().is_some_and(|ext| ext == "index")));
}
