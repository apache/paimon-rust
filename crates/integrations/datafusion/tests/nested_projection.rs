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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::DataFrame;
use paimon::{catalog::Identifier, Catalog, Table};
use paimon_datafusion::{PaimonTableProvider, SQLContext};

fn without_nested_projection(df: DataFrame) -> DataFrame {
    let (state, plan) = df.into_parts();
    let rules = state
        .optimizers()
        .iter()
        .filter(|rule| rule.name() != "push_down_nested_projection")
        .cloned()
        .collect();
    let state = SessionStateBuilder::new_from_existing(state)
        .with_optimizer_rules(rules)
        .build();
    DataFrame::new(state, plan)
}

async fn execute(df: DataFrame) -> (String, RecordBatch) {
    let schema = Arc::new(df.schema().as_arrow().clone());
    let task = Arc::new(df.task_ctx());
    let plan = df.create_physical_plan().await.unwrap();
    let explain = displayable(plan.as_ref()).indent(true).to_string();
    assert_eq!(plan.schema(), schema, "{explain}");
    let batches = collect(plan, task).await.unwrap();
    for batch in &batches {
        assert_eq!(batch.schema(), schema, "{explain}");
    }
    (explain, concat_batches(&schema, &batches).unwrap())
}

async fn query(ctx: &SQLContext, sql: &str) -> (String, RecordBatch) {
    let df = ctx.sql(sql).await.unwrap();
    let (_, expected) = execute(without_nested_projection(df.clone())).await;
    let (plan, actual) = execute(df).await;
    assert_eq!(actual, expected, "{sql}\n{plan}");
    (plan, actual)
}

#[derive(Debug, Default)]
struct DataBytes(AtomicUsize);

#[async_trait::async_trait]
impl paimon::io::FileBlockCache for DataBytes {
    async fn get(&self, _: &str, _: std::ops::Range<u64>) -> Option<bytes::Bytes> {
        None
    }

    async fn put(&self, _: &str, _: u64, data: bytes::Bytes) {
        self.0.fetch_add(data.len(), Ordering::Relaxed);
    }

    async fn invalidate_path(&self, _: &str) {}
    async fn invalidate_prefix(&self, _: &str) {}
}

#[tokio::test]
async fn selecting_one_child_skips_wide_parquet_siblings() {
    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    for sql in [
        "CREATE TABLE paimon.default.events (
             id BIGINT, user_info STRUCT<age BIGINT, payload STRING>
         ) WITH ('file.format'='parquet', 'file.compression'='none',
                 'parquet.enable.dictionary'='false')",
        "INSERT INTO paimon.default.events
         SELECT id, named_struct('age', id % 100, 'payload', repeat(CAST(id AS STRING), 128))
         FROM generate_series(1, 10000) g(id)",
    ] {
        common::exec(&ctx, sql).await;
    }
    let table = catalog
        .get_table(&Identifier::new("default", "events"))
        .await
        .unwrap();
    // Always miss, counting only the data blocks fetched from the file.
    let bytes = Arc::new(DataBytes::default());
    let observed = Table::new(
        table
            .file_io()
            .clone()
            .with_file_block_cache(bytes.clone(), 64 * 1024, "data")
            .unwrap(),
        table.identifier().clone(),
        table.location().to_owned(),
        table.schema().clone(),
        None,
    );
    let ctx = SQLContext::new();
    ctx.ctx()
        .register_table(
            "events",
            Arc::new(PaimonTableProvider::try_new(observed).unwrap()),
        )
        .unwrap();
    let df = ctx
        .sql("SELECT id, user_info.age FROM events ORDER BY id")
        .await
        .unwrap();
    let baseline = without_nested_projection(df.clone());
    // Warm the footer cache before measuring either plan.
    execute(baseline.clone()).await;
    bytes.0.store(0, Ordering::Relaxed);
    let (baseline_plan, expected) = execute(baseline).await;
    assert!(!baseline_plan.contains("PushedNestedProjection"));
    let full = bytes.0.swap(0, Ordering::Relaxed);
    let (plan, actual) = execute(df).await;
    let selected = bytes.0.load(Ordering::Relaxed);
    assert_eq!(actual.num_rows(), 10000);
    assert!(actual == expected);
    assert!(
        selected > 0 && selected < full / 2,
        "selected={selected}, full={full}\n{plan}"
    );
    assert!(
        plan.contains("PushedNestedProjection=[user_info.age]"),
        "{plan}"
    );
}

#[tokio::test]
async fn nested_expressions_preserve_order_aliases_and_nulls() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        "CREATE TABLE paimon.test_db.events (
             id INT, user_info STRUCT<age BIGINT, addr STRUCT<zip BIGINT, city STRING>, extra INT>,
             device STRUCT<kind BIGINT, unused STRING>
         )",
        "INSERT INTO paimon.test_db.events
         SELECT 1, named_struct('age', 20, 'addr', named_struct('zip', 42, 'city', 'A'), 'extra', 3),
                   named_struct('kind', 7, 'unused', 'a')
         UNION ALL SELECT 2, NULL, NULL
         UNION ALL SELECT 3, named_struct('age', 30, 'addr', NULL, 'extra', 4), NULL
         UNION ALL SELECT 4, named_struct('age', NULL, 'addr', named_struct('zip', NULL, 'city', 'B'), 'extra', 5), NULL",
    ] {
        common::exec(&ctx, sql).await;
    }
    let (plan, rows) = query(
        &ctx,
        "SELECT e.user_info.addr.zip AS z, e.user_info.age + 1 AS next_age,
                coalesce(e.device.kind, 0) AS kind, e.user_info.age AS again
         FROM paimon.test_db.events AS e ORDER BY id",
    )
    .await;
    assert!(
        plan.contains("PushedNestedProjection=[user_info.age, user_info.addr.zip, device.kind]"),
        "{plan}"
    );
    assert_eq!(
        rows.column(0).as_ref(),
        &Int64Array::from(vec![Some(42), None, None, None])
    );
    assert_eq!(
        rows.column(1).as_ref(),
        &Int64Array::from(vec![Some(21), None, Some(31), None])
    );
    assert_eq!(rows.column(2).as_ref(), &Int64Array::from(vec![7, 0, 0, 0]));
}

#[tokio::test]
async fn whole_rows_and_subtrees_win_regardless_of_reference_order() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        "CREATE TABLE paimon.test_db.t (
             r STRUCT<a STRUCT<x BIGINT, y BIGINT>, b BIGINT>, s STRUCT<x BIGINT, y BIGINT>
         )",
        "INSERT INTO paimon.test_db.t
         SELECT named_struct('a', named_struct('x', 1, 'y', 2), 'b', 3), named_struct('x', 4, 'y', 5)",
    ] {
        common::exec(&ctx, sql).await;
    }
    for (expr, expected) in [
        ("r.a.x, r.a", "r.a, s.x"),
        ("r.a, r.a.x", "r.a, s.x"),
        ("r, r.a.x", "s.x"),
        ("r.a.x, r", "s.x"),
        ("r.a.x, r IS NULL", "s.x"),
        ("r.a.x, r.a.y, r.b", "s.x"),
    ] {
        let sql = format!("SELECT {expr}, s.x FROM paimon.test_db.t");
        let (plan, _) = query(&ctx, &sql).await;
        assert!(
            plan.contains(&format!("PushedNestedProjection=[{expected}]")),
            "{sql}\n{plan}"
        );
    }
}

#[tokio::test]
async fn row_and_shared_map_can_both_be_pruned_on_one_scan() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        "CREATE TABLE paimon.test_db.events (
             user_info STRUCT<age BIGINT, name STRING>, features MAP(STRING, BIGINT)
         ) WITH ('fields.features.map.storage-layout'='shared-shredding')",
        "INSERT INTO paimon.test_db.events
         SELECT named_struct('age', 21, 'name', 'A'), map(['score', 'other'], [7, 8])",
    ] {
        common::exec(&ctx, sql).await;
    }
    let sql = "SELECT user_info.age, features['score'] FROM paimon.test_db.events";
    let (plan, rows) = query(&ctx, sql).await;
    assert!(
        plan.contains(r#"PushedMapKeys=[features=["score"]]"#),
        "{plan}"
    );
    assert!(
        plan.contains("PushedNestedProjection=[user_info.age]"),
        "{plan}"
    );
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![21]));
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![7]));
    let logical = ctx.sql(sql).await.unwrap().into_optimized_plan().unwrap();
    assert_eq!(ctx.ctx().state().optimize(&logical).unwrap(), logical);
    let (_, explain) = execute(ctx.sql(&format!("EXPLAIN {sql}")).await.unwrap()).await;
    assert!((0..explain.num_rows()).any(|i| {
        let text = common::string_value(explain.column(1), i);
        text.contains("PushedNestedProjection=[user_info.age]")
            && text.contains(r#"PushedMapKeys=[features=["score"]]"#)
    }));
    let (plan, _) = query(
        &ctx,
        "SELECT user_info, features FROM paimon.test_db.events",
    )
    .await;
    assert!(
        !plan.contains("PushedNestedProjection") && !plan.contains("PushedMapKeys"),
        "{plan}"
    );
}

#[tokio::test]
async fn filters_keep_only_the_rows_they_depend_on_complete() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        "CREATE TABLE paimon.test_db.t (id INT, r STRUCT<x BIGINT, y BIGINT, z BIGINT>, s STRUCT<x BIGINT, y BIGINT>)",
        "INSERT INTO paimon.test_db.t
         SELECT 1, named_struct('x', 10, 'y', 20, 'z', 30), named_struct('x', 40, 'y', 50)
         UNION ALL SELECT 2, NULL, NULL",
    ] {
        common::exec(&ctx, sql).await;
    }
    for enabled in [true, false] {
        common::exec(
            &ctx,
            &format!("SET datafusion.optimizer.enable_leaf_expression_pushdown = {enabled}"),
        )
        .await;
        for sql in [
            "SELECT t.r.x, t.s.x AS sx FROM paimon.test_db.t AS t WHERE t.r.y = 20",
            "SELECT r.x, s.x AS sx FROM paimon.test_db.t WHERE r IS NOT NULL",
            "SELECT a, b FROM (SELECT r.x AS a, s.x AS b FROM paimon.test_db.t LIMIT 2) v WHERE a = 10",
        ] {
            let (plan, rows) = query(&ctx, sql).await;
            assert!(plan.contains("PushedNestedProjection=[s.x]"), "{sql}\n{plan}");
            assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![10]));
            assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![40]));
        }
        let (plan, rows) = query(&ctx, "SELECT r.x + 1 FROM paimon.test_db.t WHERE id = 1").await;
        assert!(plan.contains("PushedNestedProjection=[r.x]"), "{plan}");
        assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![11]));
    }
}

#[tokio::test]
async fn filters_follow_row_fields_across_operators() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        "CREATE TABLE paimon.test_db.t (id BIGINT, r STRUCT<x BIGINT, y BIGINT>, s STRUCT<x BIGINT, y BIGINT>)",
        "INSERT INTO paimon.test_db.t
         SELECT 1, named_struct('x', 1, 'y', 2), named_struct('x', 3, 'y', 4)",
    ] {
        common::exec(&ctx, sql).await;
    }
    let input = "(SELECT id, r.x AS a, s.x AS b FROM paimon.test_db.t LIMIT 2)";
    for enabled in [true, false] {
        common::exec(
            &ctx,
            &format!("SET datafusion.optimizer.enable_leaf_expression_pushdown = {enabled}"),
        )
        .await;
        for sql in [
            format!(
                "SELECT * FROM (SELECT a, b, row_number() OVER (ORDER BY id) AS rn
                     FROM {input} v) w WHERE a = 1"
            ),
            format!(
                "SELECT * FROM (SELECT a, b, row_number() OVER (ORDER BY a) AS rn
                     FROM {input} v) w WHERE rn = 1"
            ),
            format!("SELECT max(a), max(b) FROM {input} v HAVING max(a) = 1"),
            format!(
                "SELECT id, max(b), max(a) FROM {input} v GROUP BY GROUPING SETS ((id), ())
                 HAVING max(a) = 1 AND id IS NOT NULL"
            ),
            format!(
                "SELECT * FROM (SELECT unnest(named_struct('x', a, 'y', id)), b
                 FROM {input} v) u(x, y, b) WHERE x = 1"
            ),
            format!(
                "SELECT * FROM (SELECT unnest(named_struct('x', b, 'y', id)), a
                 FROM {input} v LIMIT 1) u(x, y, a) WHERE a = 1"
            ),
            format!("SELECT v.b FROM {input} v JOIN paimon.test_db.t t ON v.a = t.id"),
            format!("SELECT v.b FROM {input} v CROSS JOIN paimon.test_db.t t WHERE v.a >= t.id"),
            format!("SELECT v.b FROM {input} v WHERE v.id IN (SELECT a FROM {input} w)"),
            // A filter above a join must target the correct side, even with identical aliases.
            format!(
                "SELECT * FROM (SELECT l.b, r.a FROM {input} l LEFT JOIN {input} r
                     ON l.id = r.id LIMIT 1) q WHERE a = 1"
            ),
        ] {
            let (plan, rows) = query(&ctx, &sql).await;
            assert_eq!(rows.num_rows(), 1, "{sql}\n{plan}");
            assert_eq!(
                plan.matches("PushedNestedProjection").count(),
                1,
                "{sql}\n{plan}"
            );
            assert!(
                plan.contains("PushedNestedProjection=[s.x]"),
                "leaf pushdown={enabled}, {sql}\n{plan}"
            );
        }
    }
}

#[tokio::test]
async fn quoted_path_components_are_exact() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        r#"CREATE TABLE paimon.test_db.t (
               r STRUCT<"A" BIGINT, "a.b" BIGINT, a STRUCT<b BIGINT, c BIGINT>, other BIGINT>
           )"#,
        "INSERT INTO paimon.test_db.t
         SELECT named_struct('A', 1, 'a.b', 2, 'a', named_struct('b', 3, 'c', 4), 'other', 5)",
    ] {
        common::exec(&ctx, sql).await;
    }
    let (plan, rows) = query(
        &ctx,
        r#"SELECT r.a.b, r['a.b'], r."A" FROM paimon.test_db.t LIMIT 1"#,
    )
    .await;
    assert!(
        plan.contains(r#"PushedNestedProjection=[r."A", r."a.b", r.a.b]"#),
        "{plan}"
    );
    assert!(plan.contains("limit=1"), "{plan}");
    for (column, value) in rows.columns().iter().zip([3, 2, 1]) {
        assert_eq!(column.as_ref(), &Int64Array::from(vec![value]));
    }
}

#[tokio::test]
async fn evolved_children_follow_field_ids_and_snapshot_schemas() {
    use paimon::spec::{BigIntType, DataType, SchemaChange};

    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    for sql in [
        "CREATE TABLE paimon.default.t (id INT, r STRUCT<x INT, y INT>)",
        "INSERT INTO paimon.default.t SELECT 1, named_struct('x', 1, 'y', 2)",
    ] {
        common::exec(&ctx, sql).await;
    }
    let id = Identifier::new("default", "t");
    let table = catalog.get_table(&id).await.unwrap();
    let snapshot = table.resolve_read_snapshot().await.unwrap();
    let pinned = PaimonTableProvider::try_new(table)
        .unwrap()
        .with_snapshot(snapshot.as_ref());
    let pinned_ctx = SQLContext::new();
    pinned_ctx
        .ctx()
        .register_table("pinned", Arc::new(pinned))
        .unwrap();
    catalog
        .alter_table(
            &id,
            vec![
                SchemaChange::RenameColumn {
                    field_names: vec!["r".into(), "y".into()],
                    new_name: "z".into(),
                },
                SchemaChange::UpdateColumnType {
                    field_names: vec!["r".into(), "z".into()],
                    new_data_type: DataType::BigInt(BigIntType::new()),
                    keep_nullability: true,
                },
            ],
            false,
        )
        .await
        .unwrap();
    common::exec(
        &ctx,
        "INSERT INTO paimon.default.t SELECT 2, named_struct('x', 3, 'z', 5000000000)",
    )
    .await;
    let (plan, rows) = query(&ctx, "SELECT r.z FROM paimon.default.t ORDER BY id").await;
    assert!(plan.contains("PushedNestedProjection=[r.z]"), "{plan}");
    assert_eq!(
        rows.column(0).as_ref(),
        &Int64Array::from(vec![2, 5_000_000_000])
    );
    for (reader, sql) in [
        (&ctx, "SELECT r.y FROM paimon.default.t VERSION AS OF 1"),
        (&pinned_ctx, "SELECT r.y FROM pinned"),
    ] {
        let (plan, rows) = query(reader, sql).await;
        assert!(plan.contains("PushedNestedProjection=[r.y]"), "{plan}");
        assert_eq!(
            rows.column(0).as_ref(),
            &arrow_array::Int32Array::from(vec![2])
        );
    }
}

#[tokio::test]
async fn nested_reads_preserve_row_ids_and_primary_key_merges() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        "CREATE TABLE paimon.test_db.de (id INT, r STRUCT<x BIGINT, y BIGINT>)
         WITH ('data-evolution.enabled'='true', 'row-tracking.enabled'='true')",
        "INSERT INTO paimon.test_db.de (id, r)
         SELECT 1, named_struct('x', 10, 'y', 20)",
    ] {
        common::exec(&ctx, sql).await;
    }
    let (plan, rows) = query(&ctx, r#"SELECT "_ROW_ID", r.y FROM paimon.test_db.de"#).await;
    assert!(plan.contains("PushedNestedProjection=[r.y]"), "{plan}");
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![0]));
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![20]));

    for engine in ["deduplicate", "partial-update"] {
        let (_tmp, ctx) = common::setup_sql_context().await;
        let ddl = format!(
            "CREATE TABLE paimon.test_db.t (id INT NOT NULL, r STRUCT<x BIGINT, y BIGINT>, PRIMARY KEY (id))
             WITH ('bucket'='1', 'merge-engine'='{engine}')"
        );
        for sql in [
            &ddl,
            "INSERT INTO paimon.test_db.t
             SELECT 1, named_struct('x', 1, 'y', 2) UNION ALL SELECT 2, named_struct('x', 3, 'y', 4)",
            "INSERT INTO paimon.test_db.t
             SELECT 1, named_struct('x', 5, 'y', CAST(NULL AS BIGINT)) UNION ALL SELECT 2, NULL",
        ] {
            common::exec(&ctx, sql).await;
        }
        let (plan, rows) = query(&ctx, "SELECT r.y FROM paimon.test_db.t ORDER BY id").await;
        assert!(plan.contains("PushedNestedProjection=[r.y]"), "{plan}");
        assert_eq!(
            rows.column(0).as_ref(),
            &Int64Array::from(vec![None, (engine == "partial-update").then_some(4)])
        );
    }
}

#[tokio::test]
async fn authorization_and_aggregators_keep_complete_inputs() {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::LogicalPlan;

    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.default.t (r STRUCT<x INT, y INT>, s STRUCT<x INT, y INT>)",
    )
    .await;
    let table = catalog
        .get_table(&Identifier::new("default", "t"))
        .await
        .unwrap();
    for (option, value, s_width) in [
        ("fields.r.aggregate-function", "last_non_null_value", 1),
        (
            "fields.default-aggregate-function",
            "last_non_null_value",
            2,
        ),
        ("query-auth.enabled", "true", 2),
        ("merge-engine", "aggregation", 2),
    ] {
        let table = table.copy_with_options([(option.to_owned(), value.to_owned())].into());
        let ctx = SQLContext::new();
        ctx.ctx()
            .register_table(
                "guarded",
                Arc::new(PaimonTableProvider::try_new(table).unwrap()),
            )
            .unwrap();
        // Inspect the input before the physical planner requests authorization.
        let plan = ctx
            .sql("SELECT r.x, s.y FROM guarded")
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        let LogicalPlan::Projection(p) = &plan else {
            panic!("{plan:?}")
        };
        for (index, width) in [2, s_width].into_iter().enumerate() {
            let DataType::Struct(fields) = p.input.schema().field(index).data_type() else {
                panic!("{plan:?}")
            };
            assert_eq!(fields.len(), width, "{option}");
        }
    }
}

#[tokio::test]
async fn a_path_crossing_a_map_does_not_project_its_values() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        "CREATE TABLE paimon.test_db.t (
             r STRUCT<x BIGINT, attrs MAP(STRING, BIGINT), unused BIGINT>, s STRUCT<a BIGINT, b BIGINT>, k STRING
         )",
        "INSERT INTO paimon.test_db.t
         SELECT named_struct('x', 1, 'attrs', map(['score', 'other'], [2, 3]), 'unused', 4),
                named_struct('a', 5, 'b', 6), 'score'",
    ] {
        common::exec(&ctx, sql).await;
    }
    let (plan, rows) = query(
        &ctx,
        "SELECT r.x, r.attrs['score'], s.b FROM paimon.test_db.t",
    )
    .await;
    assert!(plan.contains("PushedNestedProjection=[s.b]"), "{plan}");
    assert!(!plan.contains("PushedMapKeys"), "{plan}");
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![2]));
    // DataFusion accepts a dynamic MAP key at planning time but requires
    // a scalar key at execution. The entire dependent ROW must be kept.
    let df = ctx
        .sql("SELECT r.x, r.attrs[k], s.b FROM paimon.test_db.t")
        .await
        .unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan = displayable(plan.as_ref()).indent(true).to_string();
    assert!(plan.contains("PushedNestedProjection=[s.b]"), "{plan}");
}

#[tokio::test]
async fn a_user_defined_get_field_receives_the_whole_row() {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::{create_udf, ColumnarValue, Volatility};

    let (_tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (r STRUCT<x BIGINT, y BIGINT>)",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.t SELECT named_struct('x', 1, 'y', 2)",
    )
    .await;
    let df = ctx.sql("SELECT r FROM paimon.test_db.t").await.unwrap();
    let row_type = df.schema().field(0).data_type().clone();
    ctx.ctx().register_udf(create_udf(
        "get_field",
        vec![row_type.clone(), DataType::Utf8],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(move |args| {
            assert_eq!(args[0].data_type(), row_type);
            Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(42))))
        }),
    ));
    let (plan, rows) = query(&ctx, "SELECT get_field(r, 'x') FROM paimon.test_db.t").await;
    assert!(!plan.contains("PushedNestedProjection"), "{plan}");
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![42]));
}

#[tokio::test]
async fn variant_storage_and_catalog_string_types_are_unchanged() {
    use datafusion::arrow::datatypes::DataType;
    use paimon_datafusion::{BlobReaderRegistry, PaimonCatalogProvider};

    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    for sql in [
        "CREATE TABLE paimon.default.t (
             label STRING, doc VARIANT, r STRUCT<x BIGINT, y BIGINT> NOT NULL
         )",
        r#"INSERT INTO paimon.default.t
           SELECT 'one', parse_json('{"x":1}'), named_struct('x', 2, 'y', 3)"#,
    ] {
        common::exec(&ctx, sql).await;
    }
    let provider = PaimonCatalogProvider::new(
        Some("classic".into()),
        catalog,
        Default::default(),
        BlobReaderRegistry::default(),
        None,
    )
    .with_schema_force_view_types(false);
    ctx.ctx().register_catalog("classic", Arc::new(provider));
    // VARIANT is exposed to DataFusion as a Struct with two binary children.
    let (plan, rows) = query(&ctx, "SELECT label, doc.value, r.y FROM classic.default.t").await;
    assert!(plan.contains("PushedNestedProjection=[r.y]"), "{plan}");
    assert_eq!(rows.column(0).data_type(), &DataType::Utf8);
    assert_eq!(rows.column(1).data_type(), &DataType::Binary);
    assert_eq!(rows.column(2).as_ref(), &Int64Array::from(vec![3]));
}

async fn add_nullable_y(catalog: &paimon::FileSystemCatalog) {
    use paimon::spec::{BigIntType, DataType, SchemaChange};

    catalog
        .alter_table(
            &Identifier::new("default", "t"),
            vec![SchemaChange::AddColumn {
                field_names: vec!["r".into(), "y".into()],
                data_type: DataType::BigInt(BigIntType::new()),
                comment: None,
                column_move: None,
            }],
            false,
        )
        .await
        .unwrap();
}

async fn check_required_child_after_schema_evolution(b: arrow_array::ArrayRef) {
    use arrow_array::{Array, BooleanArray, Int32Array, StructArray};
    use arrow_schema::Field;
    use paimon::spec::{DataType, IntType, Schema};

    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    // SQL DDL makes every nested field nullable. Write r OPTIONAL and b REQUIRED.
    // Only the middle parent is NULL. The last child is present even when
    // it is zero, an empty collection, or a ROW whose only field is NULL.
    let r = StructArray::new(
        vec![Field::new("b", b.data_type().clone(), false)].into(),
        vec![b.clone()],
        Some(vec![true, false, true].into()),
    );
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "r",
            paimon::arrow::arrow_to_paimon_type(r.data_type(), true).unwrap(),
        )
        .option("file.format", "parquet")
        .build()
        .unwrap();
    let id = Identifier::new("default", "t");
    catalog
        .create_database("default", true, Default::default())
        .await
        .unwrap();
    catalog.create_table(&id, schema, false).await.unwrap();
    let table = catalog.get_table(&id).await.unwrap();
    let schema = paimon::arrow::build_target_arrow_schema(table.schema().fields()).unwrap();
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(vec![1, 2, 3])), Arc::new(r)],
    )
    .unwrap();
    let builder = table.new_write_builder();
    let mut write = builder.new_write().unwrap();
    write.write_arrow_batch(&batch).await.unwrap();
    builder
        .new_commit()
        .commit(write.prepare_commit().await.unwrap())
        .await
        .unwrap();

    // With no schema change a filter may evaluate get_field in the decoder.
    for enabled in [false, true] {
        common::exec(
            &ctx,
            &format!("SET datafusion.optimizer.enable_leaf_expression_pushdown = {enabled}"),
        )
        .await;
        let (plan, rows) = query(&ctx, "SELECT id FROM paimon.default.t WHERE r.b IS NULL").await;
        assert_eq!(
            rows.column(0).as_ref(),
            &Int32Array::from(vec![2]),
            "{plan}"
        );
    }
    add_nullable_y(&catalog).await;

    // Projecting b now matches the old file, bypassing the normal ROW evolution path.
    let (plan, rows) = query(
        &ctx,
        "SELECT r.b, r.b IS NULL FROM paimon.default.t ORDER BY id",
    )
    .await;
    assert!(plan.contains("PushedNestedProjection=[r.b]"), "{plan}");
    for i in [0, 2] {
        assert_eq!(rows.column(0).slice(i, 1).as_ref(), b.slice(i, 1).as_ref());
    }
    assert!(rows.column(0).is_null(1));
    assert_eq!(
        rows.column(1).as_ref(),
        &BooleanArray::from(vec![false, true, false])
    );

    let (plan, rows) = query(
        &ctx,
        "SELECT id, rn FROM (
             SELECT id, b, row_number() OVER (ORDER BY id) AS rn
             FROM (SELECT id, r.b AS b FROM paimon.default.t LIMIT 3) v
         ) w WHERE b IS NULL",
    )
    .await;
    assert!(!plan.contains("PushedNestedProjection"), "{plan}");
    assert_eq!(rows.column(0).as_ref(), &Int32Array::from(vec![2]));
}

#[tokio::test]
async fn required_child_row_inherits_parent_nulls_after_schema_evolution() {
    let x = Int64Array::from(vec![Some(7), None, None]);
    let b = arrow_array::StructArray::try_from(vec![("x", Arc::new(x) as arrow_array::ArrayRef)])
        .unwrap();
    check_required_child_after_schema_evolution(Arc::new(b)).await;
}

#[tokio::test]
async fn required_primitive_inherits_parent_nulls_after_schema_evolution() {
    let b = Int64Array::from(vec![7, 0, 0]);
    check_required_child_after_schema_evolution(Arc::new(b)).await;
}

#[tokio::test]
async fn required_array_inherits_parent_nulls_after_schema_evolution() {
    use arrow_schema::{DataType, Field};
    use datafusion::arrow::buffer::OffsetBuffer;

    let b = arrow_array::ListArray::new(
        Arc::new(Field::new("element", DataType::Int64, true)),
        OffsetBuffer::from_lengths([1, 0, 0]),
        Arc::new(Int64Array::from(vec![7])),
        None,
    );
    check_required_child_after_schema_evolution(Arc::new(b)).await;
}

#[tokio::test]
async fn required_map_inherits_parent_nulls_after_schema_evolution() {
    use arrow_array::builder::{Int64Builder, MapBuilder};
    use arrow_schema::{DataType, Field};

    let mut b = MapBuilder::new(None, Int64Builder::new(), Int64Builder::new())
        .with_keys_field(Field::new("key", DataType::Int64, false))
        .with_values_field(Field::new("value", DataType::Int64, true));
    b.keys().append_value(1);
    b.values().append_value(7);
    for _ in 0..3 {
        b.append(true).unwrap();
    }
    check_required_child_after_schema_evolution(Arc::new(b.finish())).await;
}

#[tokio::test]
async fn added_child_of_required_row_is_null_in_old_files() {
    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    for sql in [
        "CREATE TABLE paimon.default.t (id INT, r STRUCT<x BIGINT> NOT NULL)",
        "INSERT INTO paimon.default.t SELECT 1, named_struct('x', 100)",
    ] {
        common::exec(&ctx, sql).await;
    }
    add_nullable_y(&catalog).await;
    let (plan, rows) = query(&ctx, "SELECT id, r.y FROM paimon.default.t").await;
    assert!(plan.contains("PushedNestedProjection=[r.y]"), "{plan}");
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![None]));
}

#[tokio::test]
async fn added_child_of_required_row_survives_deduplication() {
    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    for sql in [
        "CREATE TABLE paimon.default.t (id INT NOT NULL, r STRUCT<x BIGINT> NOT NULL, PRIMARY KEY(id))
         WITH ('bucket'='1')",
        "INSERT INTO paimon.default.t SELECT 1, named_struct('x', 100)",
        "INSERT INTO paimon.default.t SELECT 1, named_struct('x', 101)",
    ] {
        common::exec(&ctx, sql).await;
    }
    add_nullable_y(&catalog).await;
    let (plan, rows) = query(&ctx, "SELECT id, r.y FROM paimon.default.t").await;
    assert!(plan.contains("PushedNestedProjection=[r.y]"), "{plan}");
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![None]));
}

#[tokio::test]
async fn partial_update_distinguishes_missing_child_from_null_row() {
    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    for sql in [
        "CREATE TABLE paimon.default.t (id INT NOT NULL, seq BIGINT, r STRUCT<x BIGINT>, PRIMARY KEY(id))
         WITH ('bucket'='1', 'merge-engine'='partial-update', 'sequence.field'='seq')",
        "INSERT INTO paimon.default.t SELECT 1, 2, named_struct('x', CAST(NULL AS BIGINT))
         UNION ALL SELECT 2 AS id, 2 AS seq, NULL",
    ] {
        common::exec(&ctx, sql).await;
    }
    add_nullable_y(&catalog).await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.default.t SELECT 1 AS id, 1 AS seq, named_struct('x', 101, 'y', 200)
         UNION ALL SELECT 2, 1, named_struct('x', 102, 'y', 300)",
    )
    .await;
    let (plan, rows) = query(&ctx, "SELECT id, r.y FROM paimon.default.t ORDER BY id").await;
    assert!(plan.contains("PushedNestedProjection=[r.y]"), "{plan}");
    assert_eq!(
        rows.column(1).as_ref(),
        &Int64Array::from(vec![None, Some(300)])
    );
}

async fn check_row_sequence(options: &str) {
    let (_tmp, ctx) = common::setup_sql_context().await;
    let ddl = format!(
        "CREATE TABLE paimon.test_db.t (
             id INT NOT NULL, r STRUCT<x BIGINT, y BIGINT>, payload INT,
             ts INT, s STRUCT<a BIGINT, b BIGINT>, PRIMARY KEY(id)
         ) WITH ('bucket'='1', {options})"
    );
    for sql in [
        &ddl,
        "INSERT INTO paimon.test_db.t SELECT 1, named_struct('x', 2, 'y', 10), 101, 3, named_struct('a', 1, 'b', 2)",
        "INSERT INTO paimon.test_db.t SELECT 1, named_struct('x', 1, 'y', 20), 102, 3, named_struct('a', 3, 'b', 4)",
    ] {
        common::exec(&ctx, sql).await;
    }
    let (plan, rows) = query(&ctx, "SELECT id, r.y, payload, s.b FROM paimon.test_db.t").await;
    assert!(plan.contains("PushedNestedProjection=[s.b]"), "{plan}");
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![10]));
    assert_eq!(
        rows.column(2).as_ref(),
        &arrow_array::Int32Array::from(vec![101])
    );
}

#[tokio::test]
async fn deduplication_uses_the_complete_sequence_row() {
    check_row_sequence("'sequence.field'='r'").await;
    check_row_sequence("'sequence.field'='ts, r'").await;
}

#[tokio::test]
async fn partial_update_uses_the_complete_group_sequence_row() {
    check_row_sequence("'merge-engine'='partial-update', 'fields.r.sequence-group'='payload'")
        .await;
    check_row_sequence("'merge-engine'='partial-update', 'fields.ts, r.sequence-group'='payload'")
        .await;
}

#[tokio::test]
async fn child_comments_in_current_and_historical_schemas_are_not_variant_extractions() {
    use paimon::spec::SchemaChange;

    let marker = "__VARIANT_METADATA$.a;false;UTC";
    let comment = |new_comment| SchemaChange::UpdateColumnComment {
        field_names: vec!["r".into(), "y".into()],
        new_comment,
    };
    // The row format decodes the full struct before reconciling its children.
    for (historical, format) in [(false, "parquet"), (true, "parquet"), (true, "row")] {
        let (_tmp, catalog) = common::create_test_env();
        let ctx = common::create_sql_context(catalog.clone()).await;
        let id = Identifier::new("default", "t");
        common::exec(
            &ctx,
            &format!(
                "CREATE TABLE paimon.default.t (id INT, r STRUCT<x BIGINT, y BIGINT>)
                      WITH ('file.format'='{format}')"
            ),
        )
        .await;
        if historical {
            catalog
                .alter_table(&id, vec![comment(Some(marker.into()))], false)
                .await
                .unwrap();
        }
        common::exec(
            &ctx,
            "INSERT INTO paimon.default.t SELECT 1, named_struct('x', 100, 'y', 200)",
        )
        .await;
        catalog
            .alter_table(
                &id,
                vec![
                    comment((!historical).then(|| marker.into())),
                    SchemaChange::RenameColumn {
                        field_names: vec!["r".into(), "y".into()],
                        new_name: "z".into(),
                    },
                ],
                false,
            )
            .await
            .unwrap();
        let (plan, rows) = query(&ctx, "SELECT id, r.z FROM paimon.default.t").await;
        // Only the current schema can be checked at optimization time.
        assert_eq!(
            plan.contains("PushedNestedProjection=[r.z]"),
            historical,
            "{plan}"
        );
        assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![200]));
    }
}
