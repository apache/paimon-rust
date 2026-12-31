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

use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion::arrow::array::{
    Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use datafusion::arrow::compute::concat_batches;
use datafusion::common::ScalarValue;
use datafusion::common::ScalarValue::{Int32, Int64, Utf8, Utf8View};
use datafusion::physical_plan::{collect, displayable};
use paimon_datafusion::{BlobReaderRegistry, PaimonCatalogProvider, SQLContext};

const SHREDDING_SCHEMA: &str = r#"{"type":"ROW","fields":[{"name":"payload","type":{"type":"ROW","fields":[{"name":"age","type":"INT"},{"name":"city","type":"STRING"}]}}]}"#;
const AGE: &str = "variant_get(payload, '$.age', 'int') AS age";
const CITY: &str = "variant_get(payload, '$.city', 'string') AS city";

async fn setup_shredded_variant_table() -> (tempfile::TempDir, SQLContext) {
    let (tmp, sql_context) = common::setup_sql_context().await;
    common::exec(
        &sql_context,
        r#"
        CREATE TABLE paimon.test_db.t (
            id INT,
            payload VARIANT
        ) WITH (
            'file.format' = 'parquet',
            'variant.shreddingSchema' =
                '{"type":"ROW","fields":[{"name":"payload","type":{"type":"ROW","fields":[{"name":"age","type":"INT"},{"name":"city","type":"STRING"}]}}]}'
        )
        "#,
    )
    .await;
    (tmp, sql_context)
}

async fn setup_shredded_variant_table_with_rows() -> (tempfile::TempDir, SQLContext) {
    let (tmp, sql_context) = setup_shredded_variant_table().await;
    common::exec(
        &sql_context,
        r#"
        INSERT INTO paimon.test_db.t
        SELECT 1, parse_json('{"age":27,"age_text":"27","city":"Beijing","a;b":11,"unused":"large"}')
        UNION ALL
        SELECT 2, parse_json('{"age":32,"age_text":"32","city":"Hangzhou","a;b":22,"unused":"large"}')
        "#,
    )
    .await;
    (tmp, sql_context)
}

async fn setup_data_evolution_shredded_variant_table_with_rows() -> (tempfile::TempDir, SQLContext)
{
    let (tmp, sql_context) = common::setup_sql_context().await;
    create_named_variant_table(&sql_context, "paimon.test_db.de_t", true).await;
    (tmp, sql_context)
}

async fn create_named_variant_table(ctx: &SQLContext, table: &str, data_evolution: bool) {
    let evolution_options = if data_evolution {
        ", 'data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true'"
    } else {
        ""
    };
    common::exec(
        ctx,
        &format!(
            "CREATE TABLE {table} (id INT, name STRING, payload VARIANT) WITH (
                'file.format' = 'parquet',
                'variant.shreddingSchema' = '{SHREDDING_SCHEMA}'{evolution_options}
            )"
        ),
    )
    .await;
    common::exec(
        ctx,
        &format!(
            r#"
            INSERT INTO {table} (id, name, payload)
            SELECT 1, 'alice', parse_json('{{"age":27,"city":"Beijing"}}')
            UNION ALL
            SELECT 2, 'bob', parse_json('{{"age":32,"city":"Hangzhou"}}')
            "#
        ),
    )
    .await;
}

async fn collect_pushed_batches(
    ctx: &SQLContext,
    sql: &str,
    path: &str,
    expected_scans: usize,
) -> Vec<RecordBatch> {
    let df = ctx.sql(sql).await.unwrap();
    let expected_fields = df.schema().as_arrow().fields().clone();
    let task_ctx = Arc::new(df.task_ctx());
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert_eq!(
        plan_text
            .matches(&format!("PushedVariants=[payload=[{path}]]"))
            .count(),
        expected_scans,
        "{sql}\n{plan_text}"
    );
    let batches = collect(plan, task_ctx).await.unwrap();
    assert!(!batches.is_empty(), "{sql}");
    for batch in &batches {
        let schema = batch.schema();
        assert_eq!(schema.fields().len(), expected_fields.len(), "{sql}");
        for (field, expected) in schema.fields().iter().zip(&expected_fields) {
            assert_eq!(field.name(), expected.name(), "{sql}");
            assert!(
                !field.metadata().contains_key("PARQUET:field_id"),
                "{sql}\n{field:?}"
            );
        }
    }
    batches
}

async fn assert_pushed_rows<const N: usize>(
    ctx: &SQLContext,
    sql: &str,
    path: &str,
    expected_scans: usize,
    expected: &[[ScalarValue; N]],
) {
    let batches = collect_pushed_batches(ctx, sql, path, expected_scans).await;
    let rows = batches
        .iter()
        .flat_map(|batch| {
            assert_eq!(batch.num_columns(), N, "{sql}");
            for (field, value) in batch.schema().fields().iter().zip(&expected[0]) {
                assert_eq!(field.data_type(), &value.data_type(), "{sql}\n{field:?}");
            }
            (0..batch.num_rows()).map(|row| {
                std::array::from_fn(|col| {
                    ScalarValue::try_from_array(batch.column(col), row).unwrap()
                })
            })
        })
        .collect::<Vec<[ScalarValue; N]>>();
    assert_eq!(rows, expected, "{sql}");
}

async fn assert_named_variant_queries(
    ctx: &SQLContext,
    table: &str,
    name_value: fn(Option<String>) -> ScalarValue,
) {
    let alice = name_value(Some("alice".into()));
    let bob = name_value(Some("bob".into()));
    let ages = format!("SELECT name, {AGE} FROM {table}");
    assert_pushed_rows(
        ctx,
        &format!("{ages} WHERE name = 'alice'"),
        "$.age",
        1,
        &[[alice.clone(), Int32(Some(27))]],
    )
    .await;
    assert_pushed_rows(
        ctx,
        &format!("SELECT name, {CITY} FROM {table} ORDER BY name"),
        "$.city",
        1,
        &[
            [alice.clone(), Utf8(Some("Beijing".into()))],
            [bob.clone(), Utf8(Some("Hangzhou".into()))],
        ],
    )
    .await;
    assert_pushed_rows(
        ctx,
        &format!("{ages} UNION {ages} ORDER BY name"),
        "$.age",
        2,
        &[
            [alice.clone(), Int32(Some(27))],
            [bob.clone(), Int32(Some(32))],
        ],
    )
    .await;
    assert_pushed_rows(
        ctx,
        &format!("{ages} UNION SELECT name, 1 FROM {table} ORDER BY name, age"),
        "$.age",
        1,
        &[
            [alice.clone(), Int64(Some(1))],
            [alice, Int64(Some(27))],
            [bob.clone(), Int64(Some(1))],
            [bob, Int64(Some(32))],
        ],
    )
    .await;
}

#[tokio::test]
async fn variant_get_union_distinct_preserves_int_schema() {
    let (_tmp, ctx) = setup_shredded_variant_table_with_rows().await;
    let ages = format!("SELECT id, {AGE} FROM paimon.test_db.t");
    assert_pushed_rows(
        &ctx,
        &format!("{ages} UNION {ages} ORDER BY id"),
        "$.age",
        2,
        &[
            [Int32(Some(1)), Int32(Some(27))],
            [Int32(Some(2)), Int32(Some(32))],
        ],
    )
    .await;
    assert_pushed_rows(
        &ctx,
        &format!("{ages} UNION SELECT id, 1 FROM paimon.test_db.t ORDER BY id, age"),
        "$.age",
        1,
        &[
            [Int32(Some(1)), Int64(Some(1))],
            [Int32(Some(1)), Int64(Some(27))],
            [Int32(Some(2)), Int64(Some(1))],
            [Int32(Some(2)), Int64(Some(32))],
        ],
    )
    .await;
}

#[tokio::test]
async fn variant_get_preserves_string_schema_on_parquet() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    let table = "paimon.test_db.t";
    create_named_variant_table(&ctx, table, false).await;
    assert_named_variant_queries(&ctx, table, Utf8View).await;
}

#[tokio::test]
async fn variant_get_preserves_data_evolution_schema() {
    let (_tmp, ctx) = setup_data_evolution_shredded_variant_table_with_rows().await;
    let table = "paimon.test_db.de_t";
    assert_named_variant_queries(&ctx, table, Utf8View).await;
    let ages = format!(r#"SELECT id, name, "_ROW_ID", {AGE} FROM {table}"#);
    assert_pushed_rows(
        &ctx,
        &format!("{ages} UNION {ages} ORDER BY id"),
        "$.age",
        2,
        &[
            [
                Int32(Some(1)),
                Utf8View(Some("alice".into())),
                Int64(Some(0)),
                Int32(Some(27)),
            ],
            [
                Int32(Some(2)),
                Utf8View(Some("bob".into())),
                Int64(Some(1)),
                Int32(Some(32)),
            ],
        ],
    )
    .await;
}

#[tokio::test]
async fn variant_get_respects_disabled_string_view_types() {
    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    common::exec(&ctx, "CREATE SCHEMA paimon.test_db").await;
    create_named_variant_table(&ctx, "paimon.test_db.t", false).await;
    let provider = PaimonCatalogProvider::new(
        Some("classic".into()),
        catalog,
        Default::default(),
        BlobReaderRegistry::default(),
        None,
    )
    .with_schema_force_view_types(false);
    ctx.ctx().register_catalog("classic", Arc::new(provider));
    assert_named_variant_queries(&ctx, "classic.test_db.t", Utf8).await;
}

#[tokio::test]
async fn variant_get_union_distinct_preserves_nested_and_extension_fields() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    let table = "paimon.test_db.t";
    common::exec(
        &ctx,
        &format!(
            "CREATE TABLE {table} (
                address STRUCT<city STRING, zip INT>, tags ARRAY<STRING>,
                scores MAP(STRING, INT), shape GEOMETRY('EPSG:4326'), payload VARIANT
            ) WITH ('file.format' = 'parquet', 'variant.shreddingSchema' = '{SHREDDING_SCHEMA}')"
        ),
    )
    .await;
    common::exec(
        &ctx,
        &format!(
            r#"INSERT INTO {table} SELECT named_struct('city', 'Beijing', 'zip', 7),
                ARRAY['alice'], map(['score'], [42]),
                decode('0101000000000000000000F03F0000000000000040', 'hex'),
                parse_json('{{"age":27,"city":"Beijing"}}')"#
        ),
    )
    .await;

    let passthrough = "address, tags, scores, shape";
    let ages = format!("SELECT {passthrough}, {AGE} FROM {table}");
    let batches = collect_pushed_batches(&ctx, &format!("{ages} UNION {ages}"), "$.age", 2).await;
    let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
    let expected = ctx
        .sql(&format!("SELECT {passthrough} FROM {table}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let expected = concat_batches(&expected[0].schema(), &expected).unwrap();
    assert_eq!(actual.project(&[0, 1, 2, 3]).unwrap(), expected);
    assert_eq!(
        ScalarValue::try_from_array(actual.column_by_name("age").unwrap(), 0).unwrap(),
        Int32(Some(27))
    );
    let schema = actual.schema();
    let shape = schema.field_with_name("shape").unwrap();
    assert_eq!(shape.metadata()[EXTENSION_TYPE_NAME_KEY], "geoarrow.wkb");
    assert_eq!(
        shape.metadata()[EXTENSION_TYPE_METADATA_KEY],
        r#"{"crs":"EPSG:4326"}"#
    );
}

#[tokio::test]
async fn variant_get_projection_pushes_extractions_into_scan() {
    let (tmp, sql_context) = setup_shredded_variant_table_with_rows().await;
    common::set_stored_generation_expression(
        &tmp.path().join("test_db.db/t/schema/schema-0"),
        "payload",
        "future_variant(id)",
    );
    let sql = r#"
        SELECT
            id,
            variant_get(payload, '$.age', 'int') AS age,
            variant_get(payload, '$.city', 'string') AS city
        FROM paimon.test_db.t
        ORDER BY id
    "#;
    let df = sql_context.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        plan_text.contains("PushedVariants=[payload=[$.age,$.city]]"),
        "plan should push variant extractions, got:\n{plan_text}"
    );
    let mut nodes = vec![&plan];
    let scan = loop {
        let node = nodes.pop().expect("Paimon scan in the physical plan");
        if node.name() == "PaimonTableScan" {
            break node;
        }
        nodes.extend(node.children());
    };
    assert_eq!(
        scan.schema()
            .field_with_name("payload")
            .unwrap()
            .metadata()
            .get("paimon:generationExpression")
            .map(String::as_str),
        Some("future_variant(id)")
    );

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let ids = batches[0]
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let ages = batches[0]
        .column_by_name("age")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let cities = batches[0]
        .column_by_name("city")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();

    assert_eq!(ids.values(), &[1, 2]);
    assert_eq!(ages.values(), &[27, 32]);
    assert_eq!(cities.value(0), "Beijing");
    assert_eq!(cities.value(1), "Hangzhou");
}

#[tokio::test]
async fn variant_get_filter_pushes_extraction_into_scan() {
    let (_tmp, sql_context) = setup_shredded_variant_table_with_rows().await;
    let sql = r#"
        SELECT id
        FROM paimon.test_db.t
        WHERE variant_get(payload, '$.age', 'int') >= 30
        ORDER BY id
    "#;

    let df = sql_context.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        plan_text.contains("PushedVariants=[payload=[$.age]]"),
        "plan should push filter variant extraction, got:\n{plan_text}"
    );

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let ids = batches[0]
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(ids.values(), &[2]);
}

#[tokio::test]
async fn variant_get_long_to_double_pushdown_matches_udf_cast() {
    let (_tmp, sql_context) = setup_shredded_variant_table_with_rows().await;
    let sql = r#"
        SELECT variant_get(payload, '$.age', 'double') AS value
        FROM paimon.test_db.t
        ORDER BY id
    "#;

    let df = sql_context.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        plan_text.contains("PushedVariants=[payload=[$.age]]"),
        "plan should push long-to-double variant extraction, got:\n{plan_text}"
    );

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(values.values(), &[27.0, 32.0]);
}

#[tokio::test]
async fn try_variant_get_string_to_int_pushdown_matches_udf_cast() {
    let (_tmp, sql_context) = setup_shredded_variant_table_with_rows().await;
    let sql = r#"
        SELECT try_variant_get(payload, '$.age_text', 'int') AS value
        FROM paimon.test_db.t
        ORDER BY id
    "#;

    let df = sql_context.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        plan_text.contains("PushedVariants=[payload=[$.age_text]]"),
        "plan should push string-to-int try_variant_get extraction, got:\n{plan_text}"
    );

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(values.values(), &[27, 32]);
}

#[tokio::test]
async fn variant_get_date_type_remains_unsupported() {
    let (_tmp, sql_context) = setup_shredded_variant_table_with_rows().await;
    let sql = r#"
        SELECT variant_get(payload, '$.age', 'date') AS value
        FROM paimon.test_db.t
    "#;

    let err = match sql_context.sql(sql).await {
        Ok(df) => df.collect().await.unwrap_err(),
        Err(err) => err,
    };
    assert!(
        err.to_string()
            .contains("Unsupported variant_get type: date"),
        "expected public variant_get type parser to reject date, got: {err:?}"
    );
}

#[tokio::test]
async fn schema_of_variant_reads_full_payload_with_variant_get() {
    let (_tmp, ctx) = setup_shredded_variant_table().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.plain (id INT, payload VARIANT) WITH ('file.format' = 'parquet')",
    )
    .await;
    let collect_full_payload = async |sql: &str| {
        let df = ctx.sql(sql).await.unwrap();
        let task_ctx = Arc::new(df.task_ctx());
        let plan = df.create_physical_plan().await.unwrap();
        let plan_text = displayable(plan.as_ref()).indent(true).to_string();
        assert!(!plan_text.contains("PushedVariants="), "{sql}\n{plan_text}");
        let batches = collect(plan, task_ctx).await.unwrap();
        concat_batches(&batches[0].schema(), &batches).unwrap()
    };
    for table in ["paimon.test_db.plain", "paimon.test_db.t"] {
        common::exec(
            &ctx,
            &format!(
                r#"INSERT INTO {table}
                   SELECT 1, parse_json('{{"age":27,"city":"Beijing","rest":[true,null]}}')
                   UNION ALL SELECT 2, parse_json('null')
                   UNION ALL SELECT 3, parse_json(CAST(NULL AS STRING))"#
            ),
        )
        .await;
        let sql = format!(
            "SELECT schema_of_variant(payload) AS inferred, {AGE} FROM {table} ORDER BY id"
        );
        let batch = collect_full_payload(&sql).await;
        let schemas = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let ages = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(
            schemas.iter().collect::<Vec<_>>(),
            [
                Some("OBJECT<age: BIGINT, city: STRING, rest: ARRAY<BOOLEAN>>"),
                Some("VOID"),
                None,
            ],
            "{table}"
        );
        assert_eq!(ages.iter().collect::<Vec<_>>(), [Some(27), None, None]);

        let sql = format!(
            "SELECT id, {AGE} FROM {table} WHERE schema_of_variant(payload) LIKE 'OBJECT%'"
        );
        let filtered = collect_full_payload(&sql).await;
        assert_eq!(filtered.num_rows(), 1, "{table}");
        assert_eq!(
            ScalarValue::try_from_array(filtered.column(0), 0).unwrap(),
            Int32(Some(1))
        );
        assert_eq!(
            ScalarValue::try_from_array(filtered.column(1), 0).unwrap(),
            Int32(Some(27))
        );
    }
}

#[tokio::test]
async fn full_variant_projection_prevents_extraction_pushdown() {
    let (_tmp, sql_context) = setup_shredded_variant_table_with_rows().await;
    let sql = r#"
        SELECT
            payload,
            variant_get(payload, '$.age', 'int') AS age
        FROM paimon.test_db.t
        ORDER BY age
    "#;

    let df = sql_context.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        !plan_text.contains("PushedVariants="),
        "plan should keep full Variant reads when the query also projects payload, got:\n{plan_text}"
    );

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let ages = batches[0]
        .column_by_name("age")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(ages.values(), &[27, 32]);
}

#[tokio::test]
async fn residual_only_extraction_after_add_column_reads_values() {
    let (_tmp, sql_context) = common::setup_sql_context().await;
    common::exec(
        &sql_context,
        r#"
        CREATE TABLE paimon.test_db.residual_t (
            id INT,
            payload VARIANT
        ) WITH (
            'file.format' = 'parquet',
            'data-evolution.enabled' = 'true',
            'row-tracking.enabled' = 'true',
            'variant.shreddingSchema' =
                '{"type":"ROW","fields":[{"name":"payload","type":{"type":"ROW","fields":[{"name":"age","type":"INT"}]}}]}'
        )
        "#,
    )
    .await;
    common::exec(
        &sql_context,
        r#"
        INSERT INTO paimon.test_db.residual_t (id, payload)
        SELECT 1, parse_json('{"age":27,"rest":"A"}')
        UNION ALL
        SELECT 2, parse_json('{"age":32,"rest":"B"}')
        "#,
    )
    .await;
    common::exec(
        &sql_context,
        "ALTER TABLE paimon.test_db.residual_t ADD COLUMN extra INT",
    )
    .await;

    let batches = sql_context
        .sql(
            r#"
            SELECT id, try_variant_get(payload, '$.rest', 'string') AS rest
            FROM paimon.test_db.residual_t
            ORDER BY id
            "#,
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rest = batches
        .iter()
        .flat_map(|batch| {
            let column = batch.column_by_name("rest").unwrap();
            let column = datafusion::arrow::compute::cast(
                column,
                &datafusion::arrow::datatypes::DataType::Utf8,
            )
            .unwrap();
            let strings = column.as_any().downcast_ref::<StringArray>().unwrap();
            (0..strings.len())
                .map(|row| strings.value(row).to_string())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(rest, vec!["A".to_string(), "B".to_string()]);
}

#[tokio::test]
async fn data_evolution_row_id_survives_variant_extraction_pushdown() {
    let (_tmp, sql_context) = setup_data_evolution_shredded_variant_table_with_rows().await;
    let sql = r#"
        SELECT "_ROW_ID", variant_get(payload, '$.age', 'int') AS age
        FROM paimon.test_db.de_t
        ORDER BY "_ROW_ID"
    "#;

    let df = sql_context.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        plan_text.contains("PushedVariants=[payload=[$.age]]"),
        "plan should push variant extraction while preserving _ROW_ID, got:\n{plan_text}"
    );

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let row_ids = batches[0]
        .column_by_name("_ROW_ID")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let ages = batches[0]
        .column_by_name("age")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();

    assert_eq!(row_ids.len(), 2);
    assert_eq!(ages.values(), &[27, 32]);
}

#[tokio::test]
async fn try_variant_get_invalid_path_pushdown_returns_null() {
    let (_tmp, sql_context) = setup_shredded_variant_table_with_rows().await;
    let sql = r#"
        SELECT try_variant_get(payload, 'invalid_path', 'int') AS value
        FROM paimon.test_db.t
        ORDER BY id
    "#;

    let df = sql_context.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        plan_text.contains("PushedVariants=[payload=[invalid_path]]"),
        "plan should push invalid-path try_variant_get extraction, got:\n{plan_text}"
    );

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(values.len(), 2);
    assert!(values.is_null(0));
    assert!(values.is_null(1));
}

#[tokio::test]
async fn variant_get_path_with_semicolon_falls_back() {
    let (_tmp, sql_context) = setup_shredded_variant_table_with_rows().await;
    let sql = r#"
        SELECT variant_get(payload, '$.a;b', 'int') AS value
        FROM paimon.test_db.t
        ORDER BY id
    "#;

    let df = sql_context.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        !plan_text.contains("PushedVariants="),
        "plan should not push an unencodable semicolon path, got:\n{plan_text}"
    );

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(values.values(), &[11, 22]);
}

#[tokio::test]
async fn variant_get_mixed_paths_with_semicolon_keep_full_column() {
    let (_tmp, sql_context) = setup_shredded_variant_table_with_rows().await;
    let sql = r#"
        SELECT variant_get(payload, '$.age', 'int') AS age,
               variant_get(payload, '$.a;b', 'int') AS value
        FROM paimon.test_db.t
        ORDER BY id
    "#;

    let df = sql_context.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        !plan_text.contains("PushedVariants="),
        "plan should keep the full Variant column for mixed paths, got:\n{plan_text}"
    );

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let ages = batches[0]
        .column_by_name("age")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(ages.values(), &[27, 32]);
    assert_eq!(values.values(), &[11, 22]);
}
