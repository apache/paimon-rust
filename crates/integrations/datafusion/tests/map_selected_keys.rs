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
use datafusion::prelude::SessionContext;
use paimon::{catalog::Identifier, Catalog, Table};
use paimon_datafusion::{PaimonTableProvider, SQLContext};

async fn query(ctx: &SQLContext, sql: &str) -> (String, RecordBatch) {
    let df = ctx.sql(sql).await.unwrap();
    let schema = Arc::new(df.schema().as_arrow().clone());
    let task = Arc::new(df.task_ctx());
    let plan = df.create_physical_plan().await.unwrap();
    let explain = displayable(plan.as_ref()).indent(true).to_string();
    assert_eq!(schema, plan.schema(), "{sql}");
    let batches = collect(plan, task).await.unwrap();
    for batch in &batches {
        assert_eq!(batch.schema(), schema, "{sql}");
    }
    let rows = concat_batches(&schema, &batches).unwrap();
    (explain, rows)
}

// Keep the provider, session settings and other optimizer rules identical.
fn without_map_key_pushdown(ctx: &SQLContext) -> SessionContext {
    let state = ctx.ctx().state();
    let rules = state
        .optimizers()
        .iter()
        .filter(|rule| rule.name() != "push_down_map_selected_keys")
        .cloned()
        .collect();
    SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(state)
            .with_optimizer_rules(rules)
            .build(),
    )
}

async fn full_map_query(baseline: &SessionContext, sql: &str) -> RecordBatch {
    let df = baseline.sql(sql).await.unwrap();
    let schema = Arc::new(df.schema().as_arrow().clone());
    let batches = df.collect().await.unwrap();
    concat_batches(&schema, &batches).unwrap()
}

#[tokio::test]
async fn selected_keys_preserve_results_and_schema() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (id BIGINT, features MAP(STRING, BIGINT))
        WITH ('fields.features.map.storage-layout'='shared-shredding',
              'fields.features.map.shared-shredding.max-columns'='1')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.t
        SELECT 1, map(['k1', 'K1', 'a.b'], [11, 12, 13])
        UNION ALL SELECT 2, map(['k1', 'K1'], [21, NULL])
        UNION ALL SELECT 3, NULL
        UNION ALL SELECT 4, map([], [])",
    )
    .await;
    let (plan, rows) = query(
        &ctx,
        "SELECT id, s.features['a.b'] AS a, s.features['k1'] AS b, s.features['K1'] AS c,
        s.features['k1'] AS again, s.features['missing'] FROM paimon.test_db.t AS s ORDER BY id",
    )
    .await;
    assert!(
        plan.contains(r#"PushedMapKeys=[features=["K1", "a.b", "k1", "missing"]]"#),
        "{plan}"
    );
    for (index, first, second) in [
        (1, Some(13), None),
        (2, Some(11), Some(21)),
        (3, Some(12), None),
        (4, Some(11), Some(21)),
        (5, None, None),
    ] {
        assert_eq!(
            rows.column(index).as_ref(),
            &Int64Array::from(vec![first, second, None, None])
        );
    }

    // No physical value column matches. The mapping alone must retain all rows.
    let (plan, rows) = query(&ctx, "SELECT features['missing'] FROM paimon.test_db.t").await;
    assert!(
        plan.contains(r#"PushedMapKeys=[features=["missing"]]"#),
        "{plan}"
    );
    assert_eq!(rows.num_rows(), 4);
    assert_eq!(rows.column(0).null_count(), 4);
}

#[tokio::test]
async fn scalar_projections_match_full_map_reads() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (id INT, m MAP(STRING, BIGINT), n MAP(STRING, BIGINT))
         WITH ('fields.m.map.storage-layout'='shared-shredding',
               'fields.m.map.shared-shredding.max-columns'='1',
               'fields.n.map.storage-layout'='shared-shredding')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.t
         SELECT 1, map(['a','b'], [10,20]), map(['x'], [3])
         UNION ALL SELECT 2, map(['a','b'], [NULL,21]), map(['x'], [4])
         UNION ALL SELECT 3, map(['a'], [12]), NULL
         UNION ALL SELECT 4, NULL, map(['x'], [5])
         UNION ALL SELECT 5, map([], []), map([], [])",
    )
    .await;

    for enabled in [true, false] {
        common::exec(
            &ctx,
            &format!("SET datafusion.optimizer.enable_leaf_expression_pushdown = {enabled}"),
        )
        .await;
        let baseline = without_map_key_pushdown(&ctx);
        for (projection, keys) in [
            ("s.m['a'] + 1", r#"m=["a"]"#),
            ("m['b'] + m['a'] AS total", r#"m=["a", "b"]"#),
            ("CAST(m['a'] AS DOUBLE)", r#"m=["a"]"#),
            ("COALESCE(m['a'], 0) AS filled", r#"m=["a"]"#),
            (
                "CASE WHEN m['a'] IS NULL THEN 0 ELSE m['b'] END",
                r#"m=["a", "b"]"#,
            ),
            (
                "m['a'] + m['b'] AS total, COALESCE(m['a'], 0) AS a_or_zero",
                r#"m=["a", "b"]"#,
            ),
            (
                "abs(n['x'] - m['b']) AS delta, m['b'] + m['b'] AS twice, m['missing'] + 1",
                r#"m=["b", "missing"], n=["x"]"#,
            ),
        ] {
            let sql = format!("SELECT id, {projection} FROM paimon.test_db.t AS s ORDER BY id");
            let (plan, rows) = query(&ctx, &sql).await;
            assert!(
                plan.contains(&format!("PushedMapKeys=[{keys}]")),
                "leaf pushdown={enabled}, {sql}\n{plan}"
            );
            let expected = full_map_query(&baseline, &sql).await;
            assert_eq!(rows, expected, "leaf pushdown={enabled}, {sql}");
        }
    }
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
async fn selected_key_reads_fewer_parquet_blocks_than_the_same_query_without_the_rule() {
    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.default.t (id BIGINT, attrs MAP(STRING, BIGINT))
        WITH ('file.format'='parquet', 'file.compression'='none',
              'fields.attrs.map.storage-layout'='shared-shredding',
              'fields.attrs.map.shared-shredding.max-columns'='8')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.default.t
        SELECT id, map(['k0','k1','k2','k3','k4','k5','k6','k7'],
                       [id*101,id*103,id*107,id*109,id*113,id*127,id*131,id*137])
        FROM generate_series(1, 50000) g(id)",
    )
    .await;
    let table = catalog
        .get_table(&Identifier::new("default", "t"))
        .await
        .unwrap();
    // Always miss, counting the aligned blocks fetched from the underlying data file.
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
    let provider = Arc::new(PaimonTableProvider::try_new(observed).unwrap());
    let optimized = SQLContext::new();
    optimized
        .ctx()
        .register_table("observed", provider)
        .unwrap();
    let baseline = without_map_key_pushdown(&optimized);
    // Warm the footer cache before measuring any of the queries.
    let projection = "SELECT id, attrs['k1'] + 1 AS v FROM observed";
    full_map_query(&baseline, projection).await;
    for (sql, keys, count) in [
        (format!("{projection} ORDER BY id"), r#"["k1"]"#, 50000),
        (
            format!("{projection} WHERE attrs['k6'] > 3275000 ORDER BY id"),
            r#"["k1", "k6"]"#,
            25000,
        ),
        (
            "SELECT id FROM observed WHERE attrs['k6'] > 3275000 ORDER BY id".to_owned(),
            r#"["k6"]"#,
            25000,
        ),
    ] {
        bytes.0.store(0, Ordering::Relaxed);
        let expected = full_map_query(&baseline, &sql).await;
        let full = bytes.0.swap(0, Ordering::Relaxed);
        let (plan, actual) = query(&optimized, &sql).await;
        let selected = bytes.0.load(Ordering::Relaxed);
        assert_eq!(actual.num_rows(), count);
        assert!(actual == expected, "{sql}");
        assert!(
            plan.contains(&format!("PushedMapKeys=[attrs={keys}]")),
            "{sql}\n{plan}"
        );
        assert!(
            selected > 0 && selected < full,
            "selected={selected}, full={full}\n{plan}"
        );
    }
}

#[tokio::test]
async fn maps_are_selected_and_disqualified_independently() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (
            id INT, k STRING, m MAP(STRING, BIGINT), other MAP(STRING, STRING),
            plain MAP(STRING, INT), codes MAP(INT, INT)
        ) WITH ('fields.m.map.storage-layout'='shared-shredding',
                'fields.other.map.storage-layout'='shared-shredding')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.t
        SELECT 1, 'k1', map(['k1', 'k6'], [11, 16]), map(['k1'], ['ok']),
               map(['k1'], [3]), map([1], [4])",
    )
    .await;

    let (plan, rows) = query(
        &ctx,
        "SELECT p.other['k1'] AS a, p.m['k6'] + 1 AS b, p.m['k1'] AS c,
            p.plain['k1'], p.codes[CAST(1 AS INT)] FROM paimon.test_db.t p WHERE id > 0",
    )
    .await;

    assert!(
        plan.contains(r#"PushedMapKeys=[m=["k1", "k6"], other=["k1"]]"#),
        "{plan}"
    );
    assert_eq!(common::string_value(rows.column(0), 0), "ok");
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![17]));
    assert_eq!(rows.column(2).as_ref(), &Int64Array::from(vec![11]));

    for expr in [
        "m",
        "m[k]",
        "m['k6'] + m[k]",
        "m[NULL]",
        "m['']",
        "m['a;b']",
        "m['__PAIMON_MAP_SELECTED_KEYS:a']",
        "map_extract(m, 'k1')",
        "element_at(m, 'k1')",
        "map_keys(m)",
        "CASE WHEN m IS NULL THEN 0 ELSE m['k6'] END",
        "m['k6'] + size(map_keys(m))",
        "m['k6'] + m['a;b']",
        "m['k6'] + size(m) + length(other['k1'])",
    ] {
        let sql =
            format!("SELECT m['k1'] AS a, other['k1'] AS b, {expr} AS c FROM paimon.test_db.t");
        let df = ctx.sql(&sql).await.unwrap();
        let task = Arc::new(df.task_ctx());
        let plan = df.create_physical_plan().await.unwrap();
        let explain = displayable(plan.as_ref()).indent(true).to_string();
        assert!(
            explain.contains(r#"PushedMapKeys=[other=["k1"]]"#),
            "{sql}\n{explain}"
        );
        // DataFusion requires a scalar, typed key at execution.
        if !matches!(expr, "m[k]" | "m['k6'] + m[k]" | "m[NULL]") {
            let batches = collect(plan, task).await.unwrap();
            assert_eq!(batches[0].column(0).as_ref(), &Int64Array::from(vec![11]));
            assert_eq!(common::string_value(batches[0].column(1), 0), "ok");
        }
    }
    for predicate in [
        "m IS NOT NULL",
        "size(map_keys(m)) = 2 AND m['k6'] = 16",
        "size(map_extract(m, 'k1')) = 1",
        "size(element_at(m, 'k1')) = 1",
        "m['a;b'] IS NULL",
        "m[''] IS NULL",
        "m['__PAIMON_MAP_SELECTED_KEYS:a'] IS NULL",
    ] {
        let sql = format!("SELECT m['k1'], other['k1'] FROM paimon.test_db.t WHERE {predicate}");
        let (plan, rows) = query(&ctx, &sql).await;

        assert!(
            plan.contains(r#"PushedMapKeys=[other=["k1"]]"#),
            "{sql}\n{plan}"
        );
        assert_eq!(rows.num_rows(), 1);
    }
    for sql in [
        "SELECT m, other FROM paimon.test_db.t",
        "SELECT m FROM paimon.test_db.t WHERE m['k6'] = 16",
    ] {
        let (plan, _) = query(&ctx, sql).await;
        assert!(!plan.contains("PushedMapKeys"), "{plan}");
    }
    // These keys can be planned, but DataFusion requires a typed scalar at execution.
    for key in ["k", "NULL"] {
        let sql =
            format!("SELECT m['k1'], other['k1'] FROM paimon.test_db.t WHERE m[{key}] IS NULL");
        let plan = ctx
            .sql(&sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let explain = displayable(plan.as_ref()).indent(true).to_string();
        assert!(
            explain.contains(r#"PushedMapKeys=[other=["k1"]]"#),
            "{sql}\n{explain}"
        );
    }
}

#[tokio::test]
async fn selected_keys_read_old_plain_maps_and_honor_time_travel() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        "CREATE TABLE paimon.test_db.t (id INT, m MAP(STRING, BIGINT))",
        "INSERT INTO paimon.test_db.t SELECT 1, map(['a'], [10])",
        "ALTER TABLE paimon.test_db.t SET ('fields.m.map.storage-layout'='shared-shredding')",
        "INSERT INTO paimon.test_db.t SELECT 2, map(['a'], [20])",
        "INSERT INTO paimon.test_db.t SELECT 3, map(['a'], [30])",
    ] {
        common::exec(&ctx, sql).await;
    }
    for (version, expected) in [("VERSION AS OF 2", vec![10, 20]), ("", vec![10, 20, 30])] {
        let sql = format!("SELECT m['a'] AS v FROM paimon.test_db.t {version} ORDER BY id");
        let (plan, rows) = query(&ctx, &sql).await;
        assert!(plan.contains(r#"PushedMapKeys=[m=["a"]]"#), "{plan}");
        assert_eq!(rows.column(0).as_ref(), &Int64Array::from(expected));
    }
}

#[tokio::test]
async fn selected_keys_preserve_data_evolution_row_ids() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (id INT, m MAP(STRING, BIGINT))
        WITH ('fields.m.map.storage-layout'='shared-shredding',
              'data-evolution.enabled'='true', 'row-tracking.enabled'='true')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.t (id, m)
        SELECT id, map(['a'], [id * 10]) FROM generate_series(1, 2) g(id) ORDER BY id",
    )
    .await;
    let (plan, rows) = query(
        &ctx,
        r#"SELECT "_ROW_ID", m['a'] FROM paimon.test_db.t ORDER BY id"#,
    )
    .await;
    assert!(plan.contains(r#"PushedMapKeys=[m=["a"]]"#), "{plan}");
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![0, 1]));
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![10, 20]));
}

#[tokio::test]
async fn selected_keys_follow_primary_key_merges() {
    for engine in ["deduplicate", "partial-update"] {
        let (_tmp, ctx) = common::setup_sql_context().await;
        let ddl = format!(
            "CREATE TABLE paimon.test_db.t (
                id INT NOT NULL, m MAP(STRING, BIGINT), PRIMARY KEY (id)
            ) WITH ('bucket'='1', 'merge-engine'='{engine}',
                    'fields.m.map.storage-layout'='shared-shredding')"
        );
        common::exec(&ctx, &ddl).await;
        common::exec(
            &ctx,
            "INSERT INTO paimon.test_db.t
             SELECT 1, map(['a'], [10]) UNION ALL SELECT 2, map(['a'], [20])",
        )
        .await;
        common::exec(
            &ctx,
            "INSERT INTO paimon.test_db.t SELECT 1, map(['b'], [30]) UNION ALL SELECT 2, NULL",
        )
        .await;
        let (plan, rows) = query(
            &ctx,
            "SELECT m['a'], m['b'] FROM paimon.test_db.t ORDER BY id",
        )
        .await;
        assert!(plan.contains(r#"PushedMapKeys=[m=["a", "b"]]"#), "{plan}");
        assert_eq!(
            rows.column(0).as_ref(),
            &Int64Array::from(vec![None, (engine == "partial-update").then_some(20)])
        );
        assert_eq!(
            rows.column(1).as_ref(),
            &Int64Array::from(vec![Some(30), None])
        );
    }
}

#[tokio::test]
async fn authorization_and_aggregators_keep_original_map_inputs() {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::LogicalPlan;

    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.default.t (m MAP(STRING, BIGINT), n MAP(STRING, BIGINT))
        WITH ('fields.m.map.storage-layout'='shared-shredding',
              'fields.n.map.storage-layout'='shared-shredding')",
    )
    .await;
    let table = catalog
        .get_table(&Identifier::new("default", "t"))
        .await
        .unwrap();
    for (option, value, select_n) in [
        ("fields.m.aggregate-function", "merge_map", true),
        ("fields.m.aggregate-function", "my_merge_map", true),
        ("fields.default-aggregate-function", "my_merge_map", false),
        (
            "fields.default-aggregate-function",
            "last_non_null_value",
            false,
        ),
        ("query-auth.enabled", "true", false),
    ] {
        let table = table.copy_with_options([(option.to_string(), value.to_string())].into());
        let ctx = SQLContext::new();
        ctx.ctx()
            .register_table(
                "guarded",
                Arc::new(PaimonTableProvider::try_new(table).unwrap()),
            )
            .unwrap();
        // Inspect the logical scan, before authorization is fetched or EXPLAIN redacts it.
        let plan = ctx
            .sql("SELECT m['a'], n['b'] FROM guarded")
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        let LogicalPlan::Projection(p) = &plan else {
            panic!("{plan:?}")
        };
        let input = p.input.schema();
        assert!(
            matches!(input.field(0).data_type(), DataType::Map(..)),
            "{option}"
        );
        assert_eq!(
            matches!(input.field(1).data_type(), DataType::Struct(_)),
            select_n,
            "{option}"
        );
    }
}

#[tokio::test]
async fn pushdown_is_scan_local_and_preserves_a_pinned_snapshot() {
    let (_tmp, catalog) = common::create_test_env();
    let writer = common::create_sql_context(catalog.clone()).await;
    common::exec(
        &writer,
        "CREATE TABLE paimon.default.t (m MAP(STRING, BIGINT))
        WITH ('fields.m.map.storage-layout'='shared-shredding')",
    )
    .await;
    common::exec(
        &writer,
        "INSERT INTO paimon.default.t SELECT map(['a','b'], [10, 20])",
    )
    .await;
    let table = catalog
        .get_table(&Identifier::new("default", "t"))
        .await
        .unwrap();
    let snapshot = table.resolve_read_snapshot().await.unwrap();
    common::exec(
        &writer,
        "INSERT INTO paimon.default.t SELECT map(['a','b'], [30, 40])",
    )
    .await;
    let ctx = SQLContext::new();
    let provider = PaimonTableProvider::try_new(table)
        .unwrap()
        .with_snapshot(snapshot.as_ref());
    ctx.ctx()
        .register_table("pinned", Arc::new(provider))
        .unwrap();
    let sql = "SELECT m['a'] + 1 AS a FROM pinned WHERE m['a'] IS NOT NULL";
    let logical = ctx.sql(sql).await.unwrap().into_optimized_plan().unwrap();
    assert_eq!(ctx.ctx().state().optimize(&logical).unwrap(), logical);
    let (_, explain) = query(&ctx, &format!("EXPLAIN {sql}")).await;
    assert!(
        (0..explain.num_rows())
            .any(|i| common::string_value(explain.column(1), i)
                .contains(r#"PushedMapKeys=[m=["a"]]"#))
    );
    let (plan, rows) = query(
        &ctx,
        "SELECT m['a'] + 1 AS v FROM pinned WHERE m['a'] > 0
        UNION ALL SELECT m['b'] + 2 AS v FROM pinned WHERE m['b'] > 0 ORDER BY v",
    )
    .await;
    assert!(plan.contains(r#"PushedMapKeys=[m=["a"]]"#), "{plan}");
    assert!(plan.contains(r#"PushedMapKeys=[m=["b"]]"#), "{plan}");
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![11, 22]));
    let (plan, rows) = query(&ctx, "SELECT m FROM pinned").await;
    assert!(!plan.contains("PushedMapKeys"));
    assert_eq!(rows.num_rows(), 1);
}

#[tokio::test]
async fn selected_keys_keep_nested_values_and_the_catalog_string_type() {
    use datafusion::arrow::array::ListArray;
    use datafusion::arrow::datatypes::DataType;
    use paimon_datafusion::{BlobReaderRegistry, PaimonCatalogProvider};

    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.default.t (name STRING, m MAP(STRING, ARRAY<BIGINT>) NOT NULL)
        WITH ('fields.m.map.storage-layout'='shared-shredding')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.default.t SELECT 'x', map(['a'], [ARRAY[1, 2]])",
    )
    .await;
    let provider = PaimonCatalogProvider::new(
        Some("classic".into()),
        catalog,
        Default::default(),
        BlobReaderRegistry::default(),
        None,
    )
    .with_schema_force_view_types(false);
    ctx.ctx().register_catalog("classic", Arc::new(provider));
    let (plan, rows) = query(
        &ctx,
        "SELECT name, m['a'], m['missing'] FROM classic.default.t LIMIT 1",
    )
    .await;
    assert!(
        plan.contains(r#"PushedMapKeys=[m=["a", "missing"]]"#),
        "{plan}"
    );
    assert!(rows.schema().field(2).is_nullable());
    assert!(rows.column(2).is_null(0));
    assert!(plan.contains("limit=1"), "{plan}");
    assert_eq!(rows.column(0).data_type(), &DataType::Utf8);
    let list = rows.column(1).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value(0).as_ref(), &Int64Array::from(vec![1, 2]));
}

async fn setup_two_maps() -> (tempfile::TempDir, SQLContext) {
    let (tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (id BIGINT, m MAP(STRING, BIGINT), n MAP(STRING, BIGINT))
         WITH ('fields.m.map.storage-layout'='shared-shredding',
               'fields.n.map.storage-layout'='shared-shredding')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.t
         SELECT 1, map(['a'], [10]), map(['x'], [30])
         UNION ALL SELECT 2, map(['b'], [20]), map(['x'], [40])",
    )
    .await;
    (tmp, ctx)
}

#[tokio::test]
async fn scalar_pushdown_excludes_aggregate_sort_and_window_inputs() {
    let (_tmp, ctx) = setup_two_maps().await;
    for enabled in [true, false] {
        common::exec(
            &ctx,
            &format!("SET datafusion.optimizer.enable_leaf_expression_pushdown = {enabled}"),
        )
        .await;
        let baseline = without_map_key_pushdown(&ctx);
        // DataFusion can materialize a shared expression in a projection
        // even when only an aggregate, sort or window consumes it.
        for sql in [
            "SELECT SUM(COALESCE(m['a'] + 1, 0)) FROM paimon.test_db.t",
            "SELECT SUM(id) FILTER (WHERE m['a'] + 1 > 0),
                    MIN(id) FILTER (WHERE m['a'] + 1 > 0) FROM paimon.test_db.t",
            "SELECT id FROM paimon.test_db.t ORDER BY COALESCE(m['a'] + 1, 0)",
            "SELECT SUM(COALESCE(m['a'] + 1, 0)) OVER () AS s FROM paimon.test_db.t",
            "SELECT ROW_NUMBER() OVER (ORDER BY COALESCE(m['a'] + 1, 0), id) AS r
             FROM paimon.test_db.t ORDER BY r",
            "SELECT ROW_NUMBER() OVER (PARTITION BY COALESCE(m['a'] + 1, 0) ORDER BY id) AS r
             FROM paimon.test_db.t ORDER BY id",
        ] {
            let (plan, rows) = query(&ctx, sql).await;
            assert!(
                !plan.contains("PushedMapKeys"),
                "leaf pushdown={enabled}, {sql}\n{plan}"
            );
            assert_eq!(rows, full_map_query(&baseline, sql).await, "{sql}");
        }

        // A hidden sort key must not disable an unrelated projected MAP.
        let (plan, rows) = query(
            &ctx,
            "SELECT n['x'] + 1 FROM paimon.test_db.t ORDER BY COALESCE(m['a'] + 1, 0)",
        )
        .await;
        assert!(plan.contains(r#"PushedMapKeys=[n=["x"]]"#), "{plan}");
        assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![41, 31]));

        // Sorting by a projected value must still allow the scalar lookup.
        let (plan, rows) = query(
            &ctx,
            "SELECT m['a'] + 1 AS v FROM paimon.test_db.t ORDER BY v NULLS LAST",
        )
        .await;
        assert!(plan.contains(r#"PushedMapKeys=[m=["a"]]"#), "{plan}");
        assert_eq!(
            rows.column(0).as_ref(),
            &Int64Array::from(vec![Some(11), None])
        );

        // Leaf expression pushdown already exposes bare lookups to this rule.
        let (plan, _) = query(&ctx, "SELECT SUM(m['a']) FROM paimon.test_db.t").await;
        assert_eq!(
            plan.contains(r#"PushedMapKeys=[m=["a"]]"#),
            enabled,
            "{plan}"
        );
    }
}

#[tokio::test]
async fn filters_follow_projected_columns() {
    let (_tmp, ctx) = setup_two_maps().await;
    for enabled in [true, false] {
        common::exec(
            &ctx,
            &format!("SET datafusion.optimizer.enable_leaf_expression_pushdown = {enabled}"),
        )
        .await;
        let baseline = without_map_key_pushdown(&ctx);
        // Only the MAP that supplies the filtered value must be read in full.
        for (sql, expected) in [
            // The filter can reference an expanded value or a pass-through column.
            (
                "SELECT * FROM (
                     SELECT UNNEST([m['a'] + 1, m['b'] + 1]) AS a, n['x'] + 1 AS b
                     FROM paimon.test_db.t
                 ) s WHERE a = 11",
                r#"n=["x"]"#,
            ),
            // Expanding a struct shifts the position of b. Both a and i
            // come from one input, so projecting i must not mask a filter on a.
            (
                "SELECT * FROM (
                     SELECT UNNEST(named_struct('v', m['a'] + 1, 'i', id)), n['x'] + 1
                     FROM paimon.test_db.t
                 ) s(a, i, b) WHERE a > 0",
                r#"n=["x"]"#,
            ),
            (
                "SELECT * FROM (
                     SELECT UNNEST(named_struct('v', m['a'] + 1, 'i', id)), n['x'] + 1 AS b
                     FROM paimon.test_db.t ORDER BY b LIMIT 1
                 ) s WHERE b > 0",
                r#"m=["a"]"#,
            ),
            (
                "SELECT * FROM (
                     SELECT a, b, ROW_NUMBER() OVER (ORDER BY id) AS r FROM (
                         SELECT id, m['a'] + 1 AS a, n['x'] + 1 AS b
                         FROM paimon.test_db.t ORDER BY id LIMIT 2
                     ) s
                 ) q WHERE a > 0",
                r#"n=["x"]"#,
            ),
            (
                "SELECT * FROM (
                     SELECT a, b, ROW_NUMBER() OVER (ORDER BY a) AS r FROM (
                         SELECT id, m['a'] + 1 AS a, n['x'] + 1 AS b
                         FROM paimon.test_db.t ORDER BY id LIMIT 2
                     ) s
                 ) q WHERE r = 1",
                r#"n=["x"]"#,
            ),
            (
                "SELECT * FROM (
                     SELECT s.a, s.b FROM (
                         SELECT id, m['a'] + 1 AS a, n['x'] + 1 AS b
                         FROM paimon.test_db.t ORDER BY id LIMIT 2
                     ) s JOIN paimon.test_db.t t ON s.id = t.id
                     ORDER BY s.id LIMIT 1
                 ) q WHERE a > 0",
                r#"n=["x"]"#,
            ),
            (
                "SELECT * FROM (
                     SELECT l.v AS a, r.v AS b FROM (
                         SELECT id, m['b'] + 1 AS v FROM paimon.test_db.t ORDER BY id LIMIT 2
                     ) l LEFT JOIN (
                         SELECT id, m['a'] + 1 AS v FROM paimon.test_db.t ORDER BY id LIMIT 2
                     ) r ON l.id = r.id ORDER BY l.id LIMIT 1
                 ) q WHERE b > 0",
                r#"m=["b"]"#,
            ),
        ] {
            let (plan, rows) = query(&ctx, sql).await;
            assert_eq!(plan.matches("PushedMapKeys").count(), 1, "{sql}\n{plan}");
            assert!(
                plan.contains(&format!("PushedMapKeys=[{expected}]")),
                "leaf pushdown={enabled}, {sql}\n{plan}"
            );
            assert_eq!(rows.num_rows(), 1);
            assert_eq!(rows, full_map_query(&baseline, sql).await, "{sql}");
        }
    }
}

#[tokio::test]
async fn join_predicates_disqualify_only_the_maps_they_use() {
    let (_tmp, ctx) = setup_two_maps().await;
    for enabled in [true, false] {
        common::exec(
            &ctx,
            &format!("SET datafusion.optimizer.enable_leaf_expression_pushdown = {enabled}"),
        )
        .await;
        let baseline = without_map_key_pushdown(&ctx);
        let projected = "(SELECT m['a'] + 1 AS a, n['x'] + 1 AS b FROM paimon.test_db.t)";
        let m = r#"PushedMapKeys=[m=["a"]]"#;
        let n = r#"PushedMapKeys=[n=["x"]]"#;
        for (sql, expected) in [
            // A local filter must not override the join's use of the same input.
            (
                format!(
                    "SELECT q.a, q.b FROM {projected} q JOIN paimon.test_db.t t
                     ON q.a = t.id + 10 WHERE q.a > 0"
                ),
                vec![n],
            ),
            // The join needs the input of MAX. The local filter on n is independent.
            (
                "SELECT q.a FROM (
                     SELECT MAX(m['a']) AS a FROM paimon.test_db.t
                     WHERE m['b'] IS NULL AND n['x'] > 0
                 ) q JOIN paimon.test_db.t r ON q.a = r.id + 9"
                    .to_owned(),
                vec![n],
            ),
            // The optimizer folds this WHERE into a non-equi join filter.
            (
                format!(
                    "SELECT q.a, q.b FROM {projected} q CROSS JOIN paimon.test_db.t t
                     WHERE q.a > t.id + 9"
                ),
                vec![n],
            ),
            // IN becomes a semi join. Its right-hand key is absent from the output.
            (
                format!("SELECT * FROM {projected} q WHERE q.a IN (SELECT r.a FROM {projected} r)"),
                vec![n],
            ),
            // Each join key must leave the same-named output on the other side eligible.
            (
                format!(
                    "SELECT l.a AS la, l.b AS lb, r.a AS ra, r.b AS rb
                     FROM {projected} l JOIN (
                         SELECT m['b'] + 1 AS a, n['x'] + 1 AS b FROM paimon.test_db.t
                     ) r ON l.b = r.a + 10"
                ),
                vec![m, n],
            ),
        ] {
            let (plan, rows) = query(&ctx, &sql).await;
            assert_eq!(
                plan.matches("PushedMapKeys").count(),
                expected.len(),
                "leaf pushdown={enabled}, {sql}\n{plan}"
            );
            for keys in expected {
                assert!(
                    plan.contains(keys),
                    "leaf pushdown={enabled}, {sql}\n{plan}"
                );
            }
            assert_eq!(rows.num_rows(), 1);
            assert_eq!(rows, full_map_query(&baseline, &sql).await, "{sql}");
        }
    }
}

#[tokio::test]
async fn aggregate_outputs_preserve_join_and_filter_dependencies() {
    let (_tmp, ctx) = setup_two_maps().await;
    for enabled in [true, false] {
        common::exec(
            &ctx,
            &format!("SET datafusion.optimizer.enable_leaf_expression_pushdown = {enabled}"),
        )
        .await;
        let baseline = without_map_key_pushdown(&ctx);
        for (sql, count) in [
            // Only the first grouping key feeds the join. Keep COUNT(*) in
            // the output so the aggregate also has a nonempty aggr_expr.
            (
                "SELECT q.a, q.x, q.c FROM (
                     SELECT m['a'] AS a, n['x'] AS x, COUNT(*) AS c
                     FROM paimon.test_db.t WHERE m['b'] IS NULL GROUP BY m['a'], n['x']
                 ) q JOIN paimon.test_db.t r ON q.a = r.id + 9",
                1,
            ),
            // The indirect filter needs the aggregate argument, not the group key.
            (
                "SELECT a, x FROM (
                     SELECT MAX(m['a']) AS a, n['x'] AS x
                     FROM paimon.test_db.t WHERE m['b'] IS NULL GROUP BY n['x'] LIMIT 1
                 ) q WHERE a = 10",
                1,
            ),
            // GROUPING SETS inserts a grouping id before the aggregate outputs.
            (
                "SELECT a, x FROM (
                     SELECT MAX(m['a']) AS a, n['x'] AS x
                     FROM paimon.test_db.t WHERE m['b'] IS NULL
                     GROUP BY GROUPING SETS ((n['x']), ())
                 ) q WHERE a = 10 ORDER BY x",
                2,
            ),
        ] {
            let (plan, rows) = query(&ctx, sql).await;
            // Only leaf expression pushdown exposes the unrelated group key.
            assert_eq!(
                plan.matches("PushedMapKeys").count(),
                usize::from(enabled),
                "leaf pushdown={enabled}, {sql}\n{plan}"
            );
            if enabled {
                assert!(plan.contains(r#"PushedMapKeys=[n=["x"]]"#), "{sql}\n{plan}");
            }
            assert_eq!(rows.num_rows(), count, "{sql}");
            assert_eq!(rows, full_map_query(&baseline, sql).await, "{sql}");
        }
    }
}

#[tokio::test]
async fn residual_filters_share_selected_keys_with_projections() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (id BIGINT, m MAP(STRING, BIGINT), n MAP(STRING, BIGINT))
         WITH ('fields.m.map.storage-layout'='shared-shredding',
               'fields.m.map.shared-shredding.max-columns'='1',
               'fields.n.map.storage-layout'='shared-shredding')",
    )
    .await;
    // At most one of the three keys fits outside overflow.
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.t
         SELECT 1 AS id, map(['click','like','score'], [10,11,70]), map(['x'], [1])
         UNION ALL SELECT 2, map(['click','like','score'], [20,21,90]), map(['x'], [2])
         UNION ALL SELECT 3, map(['click','score'], [30,NULL]), NULL
         UNION ALL SELECT 4, map(['click'], [40]), map(['x'], [4])
         UNION ALL SELECT 5, NULL, map(['x'], [5])
         UNION ALL SELECT 6, map([], []), map([], [])
         ORDER BY id",
    )
    .await;
    for enabled in [true, false] {
        common::exec(
            &ctx,
            &format!("SET datafusion.optimizer.enable_leaf_expression_pushdown = {enabled}"),
        )
        .await;
        let baseline = without_map_key_pushdown(&ctx);
        for (sql, keys, count) in [
            (
                "SELECT s.m['click'] + s.m['like'] AS total, s.id FROM paimon.test_db.t s
                 WHERE s.m['score'] > 80",
                r#"m=["click", "like", "score"]"#,
                1,
            ),
            // An alias can introduce a projection that drops the filter-only MAP.
            (
                "SELECT s.m['click'], s.id FROM paimon.test_db.t s
                 WHERE s.m['score'] > 80 AND s.n['x'] = 2 ORDER BY s.id",
                r#"m=["click", "score"], n=["x"]"#,
                1,
            ),
            (
                "SELECT s.m['click'] FROM paimon.test_db.t s
                 WHERE s.m['score'] + 1 BETWEEN 80 AND 100 ORDER BY s.id",
                r#"m=["click", "score"]"#,
                1,
            ),
            (
                "SELECT m['score'], m['score'] AS again FROM paimon.test_db.t
                 WHERE m['score'] IS NULL ORDER BY id",
                r#"m=["score"]"#,
                4,
            ),
            (
                "SELECT id FROM paimon.test_db.t WHERE m['score'] > 80 LIMIT 1",
                r#"m=["score"]"#,
                1,
            ),
            (
                "SELECT id FROM paimon.test_db.t
                 WHERE m['score'] > 80 AND m['click'] IS NOT NULL",
                r#"m=["click", "score"]"#,
                1,
            ),
            (
                "SELECT COUNT(*) FROM paimon.test_db.t WHERE m['score'] IS NOT NULL",
                r#"m=["score"]"#,
                1,
            ),
            // Common subexpression elimination can project the addition below the filter.
            (
                "SELECT COUNT(*) FROM paimon.test_db.t
                 WHERE m['score'] + 1 = 91 OR m['score'] + 1 = 101",
                r#"m=["score"]"#,
                1,
            ),
            (
                "SELECT id FROM paimon.test_db.t WHERE m['missing'] IS NULL ORDER BY id",
                r#"m=["missing"]"#,
                6,
            ),
            (
                "SELECT id FROM paimon.test_db.t WHERE CAST(m['score'] AS DOUBLE) > 100.0",
                r#"m=["score"]"#,
                0,
            ),
            (
                "SELECT abs(m['click']) AS c, n['x'] AS x FROM paimon.test_db.t
                 WHERE (m['score'] + 1 > 80 AND n['x'] < 3) OR COALESCE(n['x'], 0) = 5
                 ORDER BY id",
                r#"m=["click", "score"], n=["x"]"#,
                2,
            ),
        ] {
            let (plan, rows) = query(&ctx, sql).await;
            assert!(
                plan.contains(&format!("PushedMapKeys=[{keys}]")),
                "leaf pushdown={enabled}, {sql}\n{plan}"
            );
            assert!(
                !plan.contains("predicate=") && !plan.contains(", limit="),
                "{plan}"
            );
            assert!(
                plan.contains("FilterExec:") || plan.contains("runtime_filters=["),
                "{plan}"
            );
            assert_eq!(rows.num_rows(), count, "{sql}");
            assert_eq!(rows, full_map_query(&baseline, sql).await, "{sql}");
        }
    }
}

#[tokio::test]
async fn runtime_filters_see_logical_keys_instead_of_shredded_column_names() {
    let (_tmp, ctx) = setup_two_maps().await;
    // __col_0 holds unrelated values in the file. Neither MAP has this key.
    let sql = "SELECT id FROM paimon.test_db.t
               WHERE id > 0 AND m['__col_0'] IS NULL ORDER BY id";
    let (plan, rows) = query(&ctx, sql).await;
    assert!(plan.contains(r#"PushedMapKeys=[m=["__col_0"]]"#), "{plan}");
    assert!(plan.contains("predicate=id > 0"), "{plan}");
    assert!(
        plan.contains("runtime_filters=[") && plan.contains("get_field("),
        "{plan}"
    );
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![1, 2]));
}

#[tokio::test]
async fn filters_on_indirect_outputs_keep_their_map_inputs() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (m MAP(STRING, BIGINT), n MAP(STRING, BIGINT))
         WITH ('fields.m.map.storage-layout'='shared-shredding',
               'fields.n.map.storage-layout'='shared-shredding')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.t SELECT map(['a','b'],[10,20]), map(['x'],[30])",
    )
    .await;
    for enabled in [true, false] {
        common::exec(
            &ctx,
            &format!("SET datafusion.optimizer.enable_leaf_expression_pushdown = {enabled}"),
        )
        .await;
        for sql in [
            "SELECT v, w FROM (
                 SELECT m['a'] AS v, n['x'] AS w FROM paimon.test_db.t LIMIT 1
             ) x WHERE v = 10",
            "SELECT v, w FROM (
                 SELECT m['b'] - m['a'] AS v, COALESCE(n['x'], 0) AS w FROM paimon.test_db.t LIMIT 1
             ) x WHERE v = 10",
            "SELECT v, w FROM (
                 SELECT DISTINCT abs(n['x']) AS w, m['b'] - m['a'] AS v
                 FROM paimon.test_db.t ORDER BY w LIMIT 2
             ) x WHERE v = 10",
            "SELECT v, w FROM (
                 SELECT DISTINCT m['a'] AS v, n['x'] AS w
                 FROM paimon.test_db.t ORDER BY w LIMIT 2
             ) x WHERE v = 10",
        ] {
            let (plan, rows) = query(&ctx, sql).await;
            assert!(
                plan.contains(r#"PushedMapKeys=[n=["x"]]"#),
                "leaf pushdown={enabled}, {sql}\n{plan}"
            );
            assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![10]));
            assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![30]));
        }
    }
}

#[tokio::test]
async fn a_user_defined_get_field_keeps_its_map_argument() {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::{create_udf, ColumnarValue, Volatility};

    let (_tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (m MAP(STRING, BIGINT))
         WITH ('fields.m.map.storage-layout'='shared-shredding')",
    )
    .await;
    common::exec(&ctx, "INSERT INTO paimon.test_db.t SELECT map(['a'], [10])").await;
    let df = ctx.sql("SELECT m FROM paimon.test_db.t").await.unwrap();
    let map_type = df.schema().field(0).data_type().clone();
    ctx.ctx().register_udf(create_udf(
        "get_field",
        vec![map_type, DataType::Utf8],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|args| {
            assert!(matches!(args[0].data_type(), DataType::Map(..)));
            Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(42))))
        }),
    ));
    let (plan, rows) = query(
        &ctx,
        "SELECT m['a'] + get_field(m, 'b') FROM paimon.test_db.t",
    )
    .await;
    assert!(!plan.contains("PushedMapKeys"), "{plan}");
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![52]));
    let (plan, rows) = query(
        &ctx,
        "SELECT m['a'] FROM paimon.test_db.t WHERE get_field(m, 'b') = 42",
    )
    .await;
    assert!(!plan.contains("PushedMapKeys"), "{plan}");
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![10]));
}

#[tokio::test]
async fn selected_keys_follow_renames_and_map_value_type_evolution() {
    use paimon::spec::{BigIntType, DataType, SchemaChange};

    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    for sql in [
        "CREATE TABLE paimon.default.t (id INT, m MAP(STRING, INT))
         WITH ('fields.m.map.storage-layout'='shared-shredding',
               'fields.m.map.shared-shredding.max-columns'='1',
               'fields.m.map.shared-shredding.column-placement-policy'='sequential')",
        "INSERT INTO paimon.default.t SELECT 1, map(['a', 'b'], [10, 11])",
        "ALTER TABLE paimon.default.t RENAME COLUMN m TO metrics",
    ] {
        common::exec(&ctx, sql).await;
    }
    let id = Identifier::new("default", "t");
    let table = catalog.get_table(&id).await.unwrap();
    let options = table.schema().options();
    for (suffix, expected) in [
        ("storage-layout", "shared-shredding"),
        ("shared-shredding.max-columns", "1"),
        ("shared-shredding.column-placement-policy", "sequential"),
    ] {
        assert!(!options.contains_key(&format!("fields.m.map.{suffix}")));
        assert_eq!(options[&format!("fields.metrics.map.{suffix}")], expected);
    }

    // The old file still has the physical name "m" and INT values.
    catalog
        .alter_table(
            &id,
            vec![SchemaChange::UpdateColumnType {
                field_names: vec!["metrics".into(), "value".into()],
                new_data_type: DataType::BigInt(BigIntType::new()),
                keep_nullability: true,
            }],
            false,
        )
        .await
        .unwrap();
    common::exec(
        &ctx,
        "INSERT INTO paimon.default.t SELECT 2, map(['a'], [5000000000])",
    )
    .await;
    let (plan, rows) = query(
        &ctx,
        "SELECT metrics['a'], metrics['b'] FROM paimon.default.t ORDER BY id",
    )
    .await;
    assert!(
        plan.contains(r#"PushedMapKeys=[metrics=["a", "b"]]"#),
        "{plan}"
    );
    assert_eq!(
        rows.column(0).as_ref(),
        &Int64Array::from(vec![10, 5_000_000_000])
    );
    assert_eq!(
        rows.column(1).as_ref(),
        &Int64Array::from(vec![Some(11), None])
    );
}

#[tokio::test]
async fn merge_map_sees_the_complete_map_across_files() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        "CREATE TABLE paimon.test_db.t (id INT NOT NULL, m MAP(STRING, BIGINT), PRIMARY KEY (id))
         WITH ('bucket'='1', 'merge-engine'='aggregation',
               'fields.m.aggregate-function'='merge_map',
               'fields.m.map.storage-layout'='shared-shredding')",
        "INSERT INTO paimon.test_db.t SELECT 1, map(['a', 'b'], [10, 11])",
        "INSERT INTO paimon.test_db.t SELECT 1, map(['b'], [20])",
    ] {
        common::exec(&ctx, sql).await;
    }
    let (plan, rows) = query(&ctx, "SELECT m['a'], m['b'] FROM paimon.test_db.t").await;
    assert!(!plan.contains("PushedMapKeys"), "{plan}");
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![10]));
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![20]));
}

#[tokio::test]
async fn column_comments_do_not_request_map_keys() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for sql in [
        "CREATE TABLE paimon.test_db.t (
             payload STRUCT<v BIGINT> COMMENT '__PAIMON_MAP_SELECTED_KEYS:key1',
             details STRUCT<v BIGINT> COMMENT '__PAIMON_MAP_SELECTED_KEYS:x;y',
             m MAP(STRING, BIGINT) COMMENT '__PAIMON_MAP_SELECTED_KEYS:a'
         ) WITH ('fields.m.map.storage-layout'='shared-shredding')",
        "INSERT INTO paimon.test_db.t
         SELECT named_struct('v', 7), named_struct('v', 8), map(['a', 'b'], [10, 20])",
    ] {
        common::exec(&ctx, sql).await;
    }
    // Neither a valid-looking marker nor one with the wrong arity selects a ROW.
    let (plan, rows) = query(
        &ctx,
        "SELECT payload.v, details.v AS other, m['b'] + payload.v FROM paimon.test_db.t",
    )
    .await;
    assert!(plan.contains(r#"PushedMapKeys=[m=["b"]]"#), "{plan}");
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![7]));
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![8]));
    assert_eq!(rows.column(2).as_ref(), &Int64Array::from(vec![27]));

    // Reading the full MAP must not prune 'b' based on its persisted comment.
    let (plan, rows) = query(&ctx, "SELECT m, m['b'] FROM paimon.test_db.t").await;
    assert!(!plan.contains("PushedMapKeys"), "{plan}");
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![20]));
}
