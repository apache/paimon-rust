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

use std::sync::Arc;

use datafusion::arrow::array::{Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use paimon_datafusion::SQLContext;

async fn rows(ctx: &SQLContext, sql: &str) -> Vec<Vec<String>> {
    ctx.sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        ScalarValue::try_from_array(column, row)
                            .unwrap()
                            .to_string()
                    })
                    .collect()
            })
        })
        .collect()
}

#[tokio::test]
async fn group_concat_preserves_distinct_order_separator_and_nulls() {
    let ctx = SQLContext::new();
    assert_eq!(
        rows(&ctx, "SELECT group_concat(DISTINCT v ORDER BY v DESC SEPARATOR '|') AS joined FROM (VALUES ('b'),('a'),('b'),(NULL),('')) t(v)").await,
        vec![vec!["b|a|"]]
    );
    assert_eq!(
        rows(&ctx, "SELECT group_concat(v ORDER BY k SEPARATOR '') AS joined FROM (VALUES ('a',2),('b',1),(NULL,3)) t(v,k)").await,
        vec![vec!["ba"]]
    );
    assert_eq!(
        rows(
            &ctx,
            "SELECT group_concat(v ORDER BY v) FROM (VALUES (2),(1),(NULL)) t(v)"
        )
        .await,
        vec![vec!["1,2"]]
    );
    assert_eq!(
        rows(&ctx, "SELECT group_concat(v SEPARATOR '|') IS NULL FROM (VALUES (CAST(NULL AS STRING))) t(v)").await,
        vec![vec!["true"]]
    );
    assert_eq!(
        rows(
            &ctx,
            "SELECT group_concat(v SEPARATOR '|') IS NULL FROM (VALUES ('x')) t(v) WHERE false"
        )
        .await,
        vec![vec!["true"]]
    );
    assert_eq!(
        rows(&ctx, "SELECT group_concat(DISTINCT v ORDER BY v SEPARATOR '|') FROM (VALUES (10),(2),(10),(NULL)) t(v)").await,
        vec![vec!["2|10"]]
    );
    assert_eq!(
        rows(
            &ctx,
            "SELECT group_concat(v SEPARATOR '|') = '' FROM (VALUES (''),(NULL)) t(v)"
        )
        .await,
        vec![vec!["true"]]
    );
}

#[tokio::test]
async fn group_concat_concatenates_row_arguments_and_preserves_filter() {
    let ctx = SQLContext::new();
    assert_eq!(
        rows(&ctx, "SELECT group_concat(a,b ORDER BY k SEPARATOR ';') FILTER (WHERE k < 4) AS joined FROM (VALUES ('a',1,2),('b',2,1),(NULL,3,3),('c',NULL,0),('d',4,4)) t(a,b,k)").await,
        vec![vec!["b2;a1"]]
    );
    common::assert_sql_error(&ctx, "SELECT group_concat('x' SEPARATOR NULL)", "SEPARATOR").await;
    common::assert_sql_error(
        &ctx,
        "SELECT group_concat(DISTINCT a,b SEPARATOR '|') FROM (VALUES ('a','bc'),('ab','c')) t(a,b)",
        "DISTINCT supports one expression",
    ).await;
}

#[tokio::test]
async fn show_create_temporary_view_returns_recreatable_definition() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    ctx.sql("CREATE TEMPORARY VIEW paimon.test_db.\"view.dot\" AS SELECT 7 AS \"answer value\"")
        .await
        .unwrap();
    let shown = rows(&ctx, "SHOW CREATE VIEW paimon.test_db.\"view.dot\"").await;
    assert_eq!(shown.len(), 1);
    assert_eq!(&shown[0][..3], &["paimon", "test_db", "view.dot"]);
    let definition = &shown[0][3];
    assert!(
        definition.starts_with("CREATE TEMPORARY VIEW "),
        "{definition}"
    );
    assert!(definition.contains("\"answer value\""), "{definition}");
    assert!(
        definition.contains("SELECT 7 AS \"answer value\""),
        "{definition}"
    );
    ctx.sql("DROP TEMPORARY VIEW paimon.test_db.\"view.dot\"")
        .await
        .unwrap();
    ctx.sql(definition).await.unwrap();
    assert_eq!(
        rows(
            &ctx,
            "SELECT \"answer value\" FROM paimon.test_db.\"view.dot\""
        )
        .await,
        vec![vec!["7"]]
    );
}

#[tokio::test]
async fn show_create_view_rejects_temporary_tables() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    ctx.sql("CREATE TEMPORARY TABLE paimon.test_db.v (id INT)")
        .await
        .unwrap();
    common::assert_sql_error(&ctx, "SHOW CREATE VIEW paimon.test_db.v", "not a view").await;
}

#[tokio::test]
async fn show_create_view_supports_native_datafusion_views() {
    let ctx = SQLContext::new();
    ctx.sql("CREATE VIEW native_view AS SELECT 7 AS id")
        .await
        .unwrap();
    let shown = rows(&ctx, "SHOW CREATE VIEW native_view").await;
    assert_eq!(&shown[0][..3], &["datafusion", "public", "native_view"]);
    assert!(shown[0][3].contains("AS SELECT 7 AS id"), "{}", shown[0][3]);
    ctx.sql("DROP VIEW native_view").await.unwrap();
    ctx.sql(&shown[0][3]).await.unwrap();
    assert_eq!(
        rows(&ctx, "SELECT id FROM native_view").await,
        vec![vec!["7"]]
    );
}

#[tokio::test]
async fn show_create_view_round_trip_preserves_vector_values_and_type() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for (modifier, view) in [
        ("", "datafusion.public.vector_view"),
        ("TEMPORARY ", "paimon.test_db.vector_view"),
    ] {
        ctx.sql(&format!(
            "CREATE {modifier}VIEW {view} AS SELECT CAST([1, 2] AS VECTOR<FLOAT, 2>) AS embedding"
        ))
        .await
        .unwrap();
        let select = format!("SELECT embedding FROM {view}");
        let original = ctx.sql(&select).await.unwrap().collect().await.unwrap();
        assert!(matches!(
            original[0].schema().field(0).data_type(),
            DataType::FixedSizeList(element, 2) if element.data_type() == &DataType::Float32
        ));

        let shown = rows(&ctx, &format!("SHOW CREATE VIEW {view}")).await;
        ctx.sql(&format!("DROP {modifier}VIEW {view}"))
            .await
            .unwrap();
        ctx.sql(&shown[0][3]).await.unwrap();
        let recreated = ctx.sql(&select).await.unwrap().collect().await.unwrap();
        assert_eq!(recreated, original);
    }
}

#[tokio::test]
async fn show_create_view_preserves_creation_namespace() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    ctx.sql("SET datafusion.catalog.default_catalog = 'datafusion'")
        .await
        .unwrap();
    ctx.ctx().sql("CREATE SCHEMA other").await.unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    for (name, id) in [
        ("datafusion.public.source", 1),
        ("datafusion.other.source", 2),
    ] {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![id]))],
        )
        .unwrap();
        ctx.ctx().register_batch(name, batch).unwrap();
    }

    let seed = "WITH RECURSIVE seed AS (SELECT id FROM datafusion.public.source \
                UNION ALL SELECT id FROM datafusion.other.source)";
    // The destination and temporary catalog do not determine dependency bindings.
    for (modifier, view) in [
        ("", "datafusion.public.bound_view"),
        ("", "datafusion.other.bound_view"),
        ("TEMPORARY ", "paimon.test_db.bound_view"),
    ] {
        for (query, expected) in [
            ("SELECT id FROM source".to_string(), vec![vec!["1"]]),
            (
                format!("{seed}, source AS (SELECT id FROM source) SELECT id FROM source"),
                vec![vec!["1"]],
            ),
            (
                format!("{seed}, a AS (SELECT id FROM source), source AS (SELECT 99 AS id) SELECT id FROM a"),
                vec![vec!["1"]],
            ),
            (
                format!("{seed}, source AS (SELECT id FROM source UNION ALL SELECT id + 1 FROM source WHERE id < 3) SELECT id FROM source ORDER BY id"),
                vec![vec!["1"], vec!["2"], vec!["3"]],
            ),
            (
                format!("{seed}, r AS (WITH unused AS (SELECT id FROM source) SELECT 1 AS id UNION ALL SELECT id + 1 FROM r WHERE id < 3) SELECT id FROM r ORDER BY id"),
                vec![vec!["1"], vec!["2"], vec!["3"]],
            ),
        ] {
            ctx.sql("SET datafusion.catalog.default_schema = 'public'")
                .await
                .unwrap();
            ctx.sql(&format!("CREATE {modifier}VIEW {view} AS {query}"))
                .await
                .unwrap();
            ctx.sql("SET datafusion.catalog.default_schema = 'other'")
                .await
                .unwrap();
            let select = format!("SELECT id FROM {view} ORDER BY id");
            assert_eq!(rows(&ctx, &select).await, expected);

            let shown = rows(&ctx, &format!("SHOW CREATE VIEW {view}")).await;
            let definition = &shown[0][3];
            assert!(
                definition.contains("FROM \"datafusion\".\"public\".\"source\""),
                "{definition}"
            );
            ctx.sql(&format!("DROP {modifier}VIEW {view}")).await.unwrap();
            ctx.sql(definition).await.unwrap();
            assert_eq!(rows(&ctx, &select).await, expected);
            ctx.sql(&format!("DROP {modifier}VIEW {view}")).await.unwrap();
        }
    }
}

#[tokio::test]
async fn show_create_direct_native_view_requires_bound_dependencies() {
    let ctx = SQLContext::new();
    ctx.ctx().sql("CREATE SCHEMA other").await.unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    for (name, id) in [
        ("datafusion.public.source", 1),
        ("datafusion.other.source", 2),
    ] {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![id]))],
        )
        .unwrap();
        ctx.ctx().register_batch(name, batch).unwrap();
    }

    for destination in ["public", "other"] {
        for (query, can_export) in [
            ("SELECT id FROM source", false),
            ("SELECT id FROM public.source", false),
            (
                "WITH source AS (SELECT id FROM source) SELECT id FROM source",
                false,
            ),
            (
                "WITH RECURSIVE seed AS (SELECT id FROM datafusion.public.source \
                 UNION ALL SELECT id FROM datafusion.other.source), \
                 source AS (SELECT id FROM source) SELECT id FROM source",
                false,
            ),
            (
                "WITH RECURSIVE seed AS (SELECT id FROM datafusion.public.source \
                 UNION ALL SELECT id FROM datafusion.other.source), \
                 a AS (SELECT id FROM source), source AS (SELECT 99 AS id) SELECT id FROM a",
                false,
            ),
            (
                "WITH RECURSIVE seed AS (SELECT id FROM datafusion.public.source \
                 UNION ALL SELECT id FROM datafusion.other.source), \
                 source AS (SELECT id FROM source UNION ALL SELECT id + 1 FROM source WHERE id < 2) \
                 SELECT id FROM source WHERE id = 1",
                false,
            ),
            ("SELECT id FROM datafusion.public.source", true),
            (
                "WITH RECURSIVE r AS (WITH unused AS (SELECT id FROM source) SELECT 1 AS id UNION ALL SELECT id + 1 FROM r WHERE id < 2) SELECT id FROM r WHERE id = 1",
                false,
            ),
            (
                "WITH RECURSIVE r AS (WITH unused AS (SELECT id FROM datafusion.public.source) SELECT 1 AS id UNION ALL SELECT id + 1 FROM r WHERE id < 2) SELECT id FROM r WHERE id = 1",
                true,
            ),
            (
                "WITH source AS (SELECT 1 AS id) SELECT id FROM source",
                true,
            ),
            (
                "WITH RECURSIVE source AS (SELECT id FROM datafusion.public.source UNION ALL SELECT id + 1 FROM source WHERE id < 2) SELECT id FROM source WHERE id = 1",
                true,
            ),
            (
                "WITH RECURSIVE seed AS (SELECT 1 AS id), source AS (SELECT id FROM seed) SELECT id FROM source",
                true,
            ),
            ("SELECT 1 AS id FROM generate_series(1, 1)", true),
        ] {
            ctx.sql("SET datafusion.catalog.default_schema = 'public'")
                .await
                .unwrap();
            let view = format!("datafusion.{destination}.direct_native");
            ctx.ctx()
                .sql(&format!("CREATE VIEW {view} AS {query}"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            ctx.sql("SET datafusion.catalog.default_schema = 'other'")
                .await
                .unwrap();
            let select = format!("SELECT id FROM {view}");
            assert_eq!(rows(&ctx, &select).await, vec![vec!["1"]]);
            let show = format!("SHOW CREATE VIEW {view}");
            if can_export {
                let shown = rows(&ctx, &show).await;
                ctx.sql(&format!("DROP VIEW {view}")).await.unwrap();
                ctx.sql(&shown[0][3]).await.unwrap();
            } else {
                common::assert_sql_error(&ctx, &show, "unqualified dependency").await;
            }
            assert_eq!(rows(&ctx, &select).await, vec![vec!["1"]]);
            ctx.sql(&format!("DROP VIEW {view}")).await.unwrap();
        }
    }
}

#[tokio::test]
async fn group_concat_order_position_refers_to_aggregate_arguments() {
    let ctx = SQLContext::new();
    assert_eq!(
        rows(
            &ctx,
            "SELECT group_concat(v ORDER BY 1 SEPARATOR '|') FROM (VALUES (1,'b'),(2,'a')) t(k,v)"
        )
        .await,
        vec![vec!["a|b"]]
    );
    assert_eq!(
        rows(&ctx, "SELECT group_concat(7 ORDER BY 1 SEPARATOR '|')").await,
        vec![vec!["7"]]
    );
    assert_eq!(rows(&ctx, "SELECT group_concat(a,b ORDER BY 2 SEPARATOR ';') FROM (VALUES ('a',2),('b',1)) t(a,b)").await,
        vec![vec!["b1;a2"]]);
    for position in [0, 2] {
        common::assert_sql_error(
            &ctx,
            &format!("SELECT group_concat('x' ORDER BY {position} SEPARATOR '|')"),
            "position must be between",
        )
        .await;
    }
}

#[tokio::test]
async fn group_concat_evaluates_volatile_row_arguments_once() {
    use datafusion::logical_expr::{create_udf, ColumnarValue, Volatility};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let ctx = SQLContext::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    ctx.ctx().register_udf(create_udf(
        "probe_value",
        vec![DataType::Int64],
        DataType::Utf8,
        Volatility::Volatile,
        Arc::new(move |_| {
            Ok(ColumnarValue::Scalar(ScalarValue::Utf8(
                (observed.fetch_add(1, Ordering::SeqCst) == 0).then(|| "x".to_string()),
            )))
        }),
    ));
    for expression in [
        "group_concat(probe_value(1), 'z' SEPARATOR '|')",
        "group_concat(probe_value(1), 'z' ORDER BY 2 SEPARATOR '|')",
        "group_concat(probe_value(1) SEPARATOR '|')",
        "group_concat(probe_value(1) SEPARATOR '|') OVER ()",
    ] {
        calls.store(0, Ordering::SeqCst);
        let expected = if expression.contains("'z'") {
            "xz"
        } else {
            "x"
        };
        assert_eq!(
            rows(&ctx, &format!("SELECT {expression} AS joined")).await,
            vec![vec![expected]],
            "{expression}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{expression}");
    }
    calls.store(0, Ordering::SeqCst);
    for expression in [
        "group_concat(probe_value(1), 'z' ORDER BY 1 SEPARATOR '|')",
        "group_concat(probe_value(1) ORDER BY 1 SEPARATOR '|')",
    ] {
        common::assert_sql_error(&ctx, &format!("SELECT {expression}"), "volatile").await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(rows(&ctx,
        "SELECT group_concat(v, 'z' ORDER BY 1 SEPARATOR '|') FROM (SELECT probe_value(1) AS v) t").await,
        vec![vec!["xz"]]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn group_concat_formats_single_and_multiple_arguments_consistently() {
    let ctx = SQLContext::new();
    for value in [
        "CAST(5 AS DOUBLE)",
        "CAST('-0.0' AS DOUBLE)",
        "CAST(1.25 AS DOUBLE)",
    ] {
        let result = rows(&ctx, &format!("SELECT group_concat(v SEPARATOR '|'), group_concat(v, '' SEPARATOR '|') FROM (VALUES ({value})) t(v)")).await;
        assert_eq!(result[0][0], result[0][1], "{value}: {result:?}");
    }
}

/// The analyzer coerces CASE and UNION branches after the planner has cast the
/// source of an INSERT to the column types.
#[tokio::test]
async fn insert_casts_branches_coerced_after_planning() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (id INT, d DECIMAL(10,2), s STRUCT<x INT, y STRING>)",
    )
    .await;
    let select = "SELECT v AS id, \
         CASE WHEN v = 1 THEN CAST(1.5 AS DECIMAL(10,2)) ELSE 2.345 END AS d, \
         CASE WHEN v = 1 THEN named_struct('x', v, 'y', 'a') \
              ELSE named_struct('x', v, 'y', CAST(v AS STRING)) END AS s \
         FROM (SELECT CAST(1 AS INT) AS v UNION ALL SELECT 2) AS source";
    for insert in ["INSERT INTO", "INSERT OVERWRITE"] {
        common::exec(&ctx, &format!("{insert} paimon.test_db.t {select}")).await;
        assert_eq!(
            rows(
                &ctx,
                "SELECT id, CAST(d AS STRING), s['x'], s['y'] FROM paimon.test_db.t ORDER BY id"
            )
            .await,
            vec![vec!["1", "1.50", "1", "a"], vec!["2", "2.35", "2", "2"]],
            "{insert}"
        );
    }

    // A value that doesn't fit the column is an error, as without CASE.
    common::assert_sql_error(
        &ctx,
        "INSERT INTO paimon.test_db.t (id) \
         SELECT CASE WHEN id = 1 THEN id ELSE 2147483648 END FROM paimon.test_db.t",
        "Can't cast value 2147483648 to type Int32",
    )
    .await;
    assert_eq!(
        rows(&ctx, "SELECT count(*) FROM paimon.test_db.t").await,
        vec![vec!["2"]]
    );
}
