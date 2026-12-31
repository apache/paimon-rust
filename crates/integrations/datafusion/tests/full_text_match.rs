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

use common::{
    assert_sql_error, collect_id_name_from_batches_in_order, collect_id_name_in_batch_order,
    create_sql_context, dml_count, exec, setup_sql_context,
};
use datafusion::arrow::array::cast::AsArray;
use datafusion::arrow::datatypes::{Float32Type, Int32Type, Int64Type};
use paimon::{CatalogOptions, FileSystemCatalog, Options};
use paimon_datafusion::SQLContext;

const BUILD_INDEX: &str = "CALL sys.create_global_index(
    table => 'test_db.docs', index_column => 'content', index_type => 'full-text'
)";

async fn assert_ids(ctx: &SQLContext, sql: &str, expected: &[i32]) {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut ids = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(ids, expected, "{sql}");
}

#[tokio::test]
async fn sql_term_matching_with_partial_index_coverage() {
    let (_tmp, ctx) = setup_sql_context().await;
    ctx.set_current_database("test_db").await.unwrap();
    exec(
        &ctx,
        "CREATE TABLE docs (id INT, content STRING, category STRING) WITH (
        'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
        'global-index.enabled'='true', 'deletion-vectors.enabled'='true',
        'global-index.row-count-per-shard'='2'
    )",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO docs (id, content, category) VALUES
        (1, 'timeout', 'a'), (2, 'retry', 'b'), (3, 'TIMEOUT retries', 'a'),
        (4, 'timeoutx', 'b'), (5, NULL, 'b')",
    )
    .await;
    let any = "SELECT id FROM docs WHERE MATCH_ANY(content, 'timeout retry')";
    let all = "SELECT id FROM docs WHERE MATCH_ALL(content, 'retry timeout retry')";
    assert_ids(&ctx, any, &[1, 2, 3]).await;
    assert_ids(&ctx, all, &[3]).await;
    exec(&ctx, BUILD_INDEX).await;
    exec(
        &ctx,
        "INSERT INTO docs (id, content, category) VALUES (6, 'retry timeout', 'c'), (7, 'other', 'c')",
    )
    .await;
    assert_ids(&ctx, any, &[1, 2, 3, 6]).await;
    assert_ids(&ctx, all, &[3, 6]).await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs WHERE category = 'b' AND MATCH_ANY(content, 'retry')",
        &[2],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs WHERE MATCH_ALL(content, 'timeout retry') OR id = 5",
        &[3, 5, 6],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs WHERE NOT MATCH_ANY(content, 'timeout retry')",
        &[4, 7],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs WHERE MATCH_ANY(content, 'the')",
        &[],
    )
    .await;

    exec(&ctx, "SET 'paimon.scalar-index.search-mode' = 'fast'").await;
    assert_ids(&ctx, any, &[1, 2, 3]).await;
    assert_ids(&ctx, all, &[3]).await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs WHERE MATCH_ALL(content, 'timeout retry')
        OR MATCH_ANY(content, 'timeoutx')",
        &[3, 4],
    )
    .await;

    exec(&ctx, "RESET 'paimon.scalar-index.search-mode'").await;
    exec(&ctx, "DELETE FROM docs WHERE id = 3").await;
    assert_ids(&ctx, all, &[6]).await;
}

#[tokio::test]
async fn sql_match_binds_analyzers_through_aliases_and_ignores_incompatible_shards() {
    let (_tmp, ctx) = setup_sql_context().await;
    ctx.set_current_database("test_db").await.unwrap();
    exec(
        &ctx,
        "CREATE TABLE docs (id INT, content STRING) WITH (
        'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
        'global-index.enabled'='true', 'full-text.tokenizer'='raw'
    )",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO docs (id, content) VALUES (1, '服务超时'), (2, '正常')",
    )
    .await;
    exec(&ctx, BUILD_INDEX).await;
    let sql = "SELECT id FROM docs WHERE MATCH_ANY(content, '超时 重试')";
    assert_ids(&ctx, sql, &[]).await;
    exec(
        &ctx,
        r#"ALTER TABLE docs SET TBLPROPERTIES (
        'fields.content.index-options'='{"tokenizer":"jieba"}'
    )"#,
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO docs (id, content) VALUES (3, '服务重试'), (4, '正常')",
    )
    .await;
    exec(&ctx, BUILD_INDEX).await;
    assert_ids(&ctx, sql, &[1, 3]).await;

    exec(&ctx, "SET 'paimon.scalar-index.search-mode' = 'fast'").await;
    assert_ids(&ctx, sql, &[3]).await;
    exec(&ctx, "RESET 'paimon.scalar-index.search-mode'").await;
    exec(
        &ctx,
        "CREATE TEMPORARY VIEW docs_view AS SELECT id, content AS body FROM docs",
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs_view WHERE MATCH_ANY(body, '超时 重试')",
        &[1, 3],
    )
    .await;
    assert_ids(
        &ctx,
        "WITH v AS (SELECT id, content AS body FROM docs)
        SELECT a.id FROM v a JOIN v b ON a.id = b.id WHERE MATCH_ALL(b.body, '超时')",
        &[1],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs d WHERE EXISTS (
        SELECT 1 FROM (VALUES ('超时')) q(term) WHERE MATCH_ANY(d.content, q.term)
    )",
        &[1],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT d.id FROM docs d CROSS JOIN LATERAL (
         SELECT q.id FROM docs q WHERE q.id = d.id AND MATCH_ANY(d.content, '超时')
         ) v",
        &[1],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT d.id FROM docs d CROSS JOIN LATERAL (
         SELECT q.content FROM docs q WHERE q.id = d.id
         ) v WHERE MATCH_ANY(v.content, '超时')",
        &[1],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs WHERE MATCH_ANY(upper(content), '超时')",
        &[],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs WHERE MATCH_ANY(TRY_CAST(content AS STRING), '超时 重试')",
        &[1, 3],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM (SELECT min(id) AS id, content FROM docs
         GROUP BY GROUPING SETS ((content), ())) v WHERE MATCH_ANY(content, '超时 重试')",
        &[1, 3],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM (SELECT id, content, unnest(ARRAY[1,2]) AS n FROM docs) v
         WHERE MATCH_ANY(content, '超时 重试')",
        &[1, 1, 3, 3],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM (
        SELECT id, content AS body FROM docs UNION ALL SELECT 5, '服务超时'
    ) AS combined WHERE MATCH_ANY(body, '超时')",
        &[],
    )
    .await;
}

#[tokio::test]
async fn sql_match_pads_char_values_before_raw_tokenization() {
    let (_tmp, ctx) = setup_sql_context().await;
    ctx.set_current_database("test_db").await.unwrap();
    exec(
        &ctx,
        "CREATE TABLE docs (id INT, content CHAR(3), probe CHAR(3), body STRING) WITH (
         'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
         'global-index.enabled'='true', 'full-text.tokenizer'='raw'
        )",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO docs (id, content, probe, body) VALUES
        (1, '湖', '湖', '湖  '), (2, '湖  ', '湖', '湖'), (3, '海', '湖', '湖  ')",
    )
    .await;
    let padded = "SELECT id FROM docs WHERE MATCH_ANY(content, '湖  ')";
    assert_ids(&ctx, padded, &[1, 2]).await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs WHERE MATCH_ANY(content, '湖')",
        &[],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM (SELECT id, content AS text, probe AS q FROM docs) v
         WHERE MATCH_ALL(text, q)",
        &[1, 2],
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs WHERE MATCH_ALL(body, probe)",
        &[1, 3],
    )
    .await;

    exec(&ctx, BUILD_INDEX).await;
    exec(&ctx, "SET 'paimon.scalar-index.search-mode' = 'fast'").await;
    assert_ids(&ctx, padded, &[1, 2]).await;
}

async fn setup_de_docs() -> (tempfile::TempDir, SQLContext) {
    let (tmp, ctx) = setup_sql_context().await;
    ctx.set_current_database("test_db").await.unwrap();
    exec(
        &ctx,
        r#"CREATE TABLE docs (id INT, content STRING, label STRING, _score INT) WITH (
         'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
         'global-index.enabled'='true', 'fields.label.index-options'='{"tokenizer":"raw"}'
        )"#,
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO docs (id, content, label, _score) VALUES
        (1, 'paimon paimon paimon', 'is active', 10),
        (2, 'paimon handles critical errors', 'active', 20),
        (3, 'paimon paimon', 'active', 30)",
    )
    .await;
    exec(&ctx, BUILD_INDEX).await;
    (tmp, ctx)
}

#[tokio::test]
async fn sql_hybrid_search_preserves_match_analyzer() {
    let (_tmp, ctx) = setup_de_docs().await;
    // Keep all three hits so ranking cannot hide a mismatch on label.
    let search = r#"hybrid_search(
        'test_db.docs', array(),
        array(named_struct('column', 'content', 'query', '{"match":{"query":"paimon"}}',
                           'limit', 3, 'weight', 1.0)),
        3, 'rrf')"#;
    let sql = format!(
        "SELECT id, MATCH_ANY(label, 'active') AS any_hit,
                    MATCH_ALL(label, 'active') AS all_hit,
                    MATCH_ANY(lower(label), 'active') AS derived_hit
         FROM {search} ORDER BY id"
    );
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    datafusion::assert_batches_eq!(
        [
            "+----+---------+---------+-------------+",
            "| id | any_hit | all_hit | derived_hit |",
            "+----+---------+---------+-------------+",
            "| 1  | false   | false   | true        |",
            "| 2  | true    | true    | true        |",
            "| 3  | true    | true    | true        |",
            "+----+---------+---------+-------------+",
        ],
        &batches
    );
    assert_ids(
        &ctx,
        &format!("SELECT id FROM {search} WHERE MATCH_ANY(label, 'active')"),
        &[2, 3],
    )
    .await;
    assert_ids(
        &ctx,
        &format!(
            "SELECT id FROM (SELECT id, label AS tag FROM {search}) hits
             WHERE MATCH_ALL(tag, 'active')"
        ),
        &[2, 3],
    )
    .await;
}

#[tokio::test]
async fn sql_full_text_search_applies_scalar_filters_before_ranking() {
    let (_tmp, ctx) = setup_de_docs().await;
    exec(
        &ctx,
        "CALL sys.create_global_index(
            table => 'test_db.docs', index_column => 'label', index_type => 'bitmap'
        )",
    )
    .await;
    let top_hit = "SELECT id FROM full_text_search('test_db.docs', 'content', 'paimon', 1)";
    assert_ids(&ctx, top_hit, &[1]).await;
    assert_ids(&ctx, &format!("{top_hit} WHERE label = 'active'"), &[3]).await;

    // An incomplete OR stays above Top-K. With AND, only the label
    // comparison runs before ranking and DataFusion checks the remainder.
    for (filter, expected) in [
        ("label = 'active' OR id % 2 = 1", vec![1]),
        ("label = 'active' AND id % 2 = 1", vec![3]),
        ("label = 'active' AND id % 2 = 0", vec![]),
    ] {
        assert_ids(&ctx, &format!("{top_hit} WHERE {filter}"), &expected).await;
    }

    // Without an id index, fast mode excludes even the unfiltered winner.
    assert_ids(&ctx, &format!("{top_hit} WHERE id = 1"), &[]).await;
    exec(
        &ctx,
        "SET 'paimon.scalar-index.prefilter.search-mode' = 'full'",
    )
    .await;
    assert_ids(&ctx, &format!("{top_hit} WHERE id = 2"), &[2]).await;
}

#[tokio::test]
async fn full_text_search_only_pushes_complete_filters_on_unrestricted_de_tables() {
    use datafusion::catalog::TableFunctionArgs;
    use datafusion::logical_expr::TableProviderFilterPushDown::{Inexact, Unsupported};
    use datafusion::prelude::{col, lit};

    let (_tmp, ctx) = setup_sql_context().await;
    let search = ctx.ctx().table_function("full_text_search").unwrap();
    let filter = col("id").eq(lit(2));
    let partial = filter.clone().or((col("id") % lit(2)).eq(lit(1)));
    // SQL NOT needs a residual for NULL semantics, even when it translates.
    let negated = !filter.clone();
    for (name, de, auth, expected) in [
        ("docs", true, false, Inexact),
        ("protected", true, true, Unsupported),
        ("plain", false, false, Unsupported),
    ] {
        let table = format!("test_db.{name}");
        exec(
            &ctx,
            &format!(
                "CREATE TABLE paimon.{table} (id INT, content STRING) WITH (
                    'row-tracking.enabled'='true', 'data-evolution.enabled'='{de}',
                    'query-auth.enabled'='{auth}'
                )"
            ),
        )
        .await;
        let args = [lit(table), lit("content"), lit("paimon"), lit(1)];
        let provider = search
            .create_table_provider_with_args(TableFunctionArgs::new(&args, &ctx.ctx().state()))
            .unwrap();
        assert_eq!(
            provider
                .supports_filters_pushdown(&[&filter, &partial, &negated])
                .unwrap(),
            [expected, Unsupported, Unsupported],
            "{name}"
        );
    }
}

#[tokio::test]
async fn sql_full_text_search_applies_match_before_ranking() {
    let (_tmp, ctx) = setup_de_docs().await;
    exec(
        &ctx,
        "CALL sys.create_global_index(
        table => 'test_db.docs', index_column => 'label', index_type => 'full-text'
    )",
    )
    .await;
    let top_hit = "SELECT id FROM full_text_search('test_db.docs', 'content', 'paimon', 1)";
    assert_ids(&ctx, top_hit, &[1]).await;
    // Global row-ID scans retain the user-defined column.
    assert_ids(
        &ctx,
        "SELECT _score FROM full_text_search('test_db.docs', 'content', 'paimon', 1)",
        &[10],
    )
    .await;
    assert_ids(
        &ctx,
        &format!("{top_hit} WHERE MATCH_ANY(content, 'critical')"),
        &[2],
    )
    .await;
    assert_ids(
        &ctx,
        &format!("{top_hit} WHERE MATCH_ALL(label, 'active')"),
        &[3],
    )
    .await;
    assert_ids(
        &ctx,
        &format!("{top_hit} WHERE MATCH_ALL(label, 'active') AND id = 2"),
        &[2],
    )
    .await;
}

async fn setup_pk_docs() -> (tempfile::TempDir, SQLContext) {
    let tmp = tempfile::TempDir::new().unwrap();
    let mut options = Options::new();
    options.set(
        CatalogOptions::WAREHOUSE,
        format!("file://{}", tmp.path().join("warehouse").display()),
    );
    options.set("local-cache.enabled", "true");
    options.set(
        "local-cache.dir",
        tmp.path().join("cache").to_str().unwrap(),
    );
    let ctx = create_sql_context(Arc::new(FileSystemCatalog::new(options).unwrap())).await;
    exec(&ctx, "CREATE SCHEMA paimon.test_db").await;
    ctx.set_current_database("test_db").await.unwrap();
    exec(
        &ctx,
        "CREATE TABLE docs (id INT NOT NULL, name STRING, content STRING, PRIMARY KEY (id))
         WITH ('bucket'='1', 'write-only'='true', 'deletion-vectors.enabled'='true',
               'pk-full-text.index.columns'='content')",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO docs VALUES
         (1, 'first', 'paimon supports full text search'),
         (2, 'second', 'other'),
         (3, 'third', 'paimon paimon paimon'),
         (4, 'fourth', 'paimon paimon')",
    )
    .await;
    exec(&ctx, "CALL sys.compact(table => 'test_db.docs')").await;
    (tmp, ctx)
}

#[tokio::test]
async fn sql_pk_full_text_search_projects_in_rank_order() {
    let (_tmp, ctx) = setup_pk_docs().await;
    let sql = r#"SELECT name, id FROM full_text_search(
        'test_db.docs', 'content', '{"match":{"query":"paimon"}}', 2)"#;
    assert_eq!(
        collect_id_name_in_batch_order(&ctx, sql).await,
        [(3, "third".into()), (4, "fourth".into())]
    );
}

#[tokio::test]
async fn sql_pk_full_text_search_applies_filters_and_limits_after_top_k() {
    let (_tmp, ctx) = setup_pk_docs().await;
    let sql = "SELECT id FROM full_text_search('test_db.docs', 'content', 'paimon', 2)";
    assert_ids(&ctx, &format!("{sql} LIMIT 1"), &[3]).await;
    assert_ids(&ctx, &format!("{sql} LIMIT 1 OFFSET 1"), &[4]).await;
    assert_ids(&ctx, &format!("{sql} WHERE id = 1"), &[]).await;
    assert_ids(&ctx, &format!("{sql} WHERE id <> 3 LIMIT 1"), &[4]).await;
    let count = ctx
        .sql("SELECT count(*) FROM full_text_search('test_db.docs', 'content', 'paimon', 2)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(count[0].column(0).as_primitive::<Int64Type>().value(0), 2);
}

#[tokio::test]
async fn sql_pk_full_text_search_distinguishes_empty_queries_from_no_hits() {
    let (_tmp, ctx) = setup_pk_docs().await;
    assert_sql_error(
        &ctx,
        "SELECT id FROM full_text_search('test_db.docs', 'content', '', 10)",
        "Query text cannot be empty",
    )
    .await;
    assert_ids(
        &ctx,
        r#"SELECT id, _score FROM full_text_search(
            'test_db.docs', 'content', '{"match":{"query":"paimon other","operator":"and"}}', 10)"#,
        &[],
    )
    .await;
}

#[tokio::test]
async fn sql_pk_full_text_search_scores_follow_ranked_rows() {
    let (_tmp, ctx) = setup_pk_docs().await;
    let search = "full_text_search('test_db.docs', 'content', 'paimon', 3)";
    let rows = ctx
        .sql(&format!("SELECT _score, id FROM {search}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
    let scores = rows.column(0).as_primitive::<Float32Type>().values();
    assert_eq!(
        rows.column(1).as_primitive::<Int32Type>().values(),
        &[3, 4, 1]
    );
    assert!(scores[0] > scores[1] && scores[1] > scores[2] && scores[2] > 0.0);
    assert_ids(
        &ctx,
        &format!("SELECT id FROM {search} ORDER BY _score ASC LIMIT 1"),
        &[1],
    )
    .await;
    let best = ctx
        .sql(&format!(
            "SELECT _score FROM {search} ORDER BY _score DESC LIMIT 1"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        best[0].column(0).as_primitive::<Float32Type>().value(0),
        scores[0]
    );
}

#[tokio::test]
async fn sql_pk_full_text_search_keeps_the_planned_snapshot_across_compaction() {
    let (_tmp, ctx) = setup_pk_docs().await;
    let search = "SELECT id, name FROM full_text_search('test_db.docs', 'content', 'paimon', 2)";
    let plan = ctx
        .sql(search)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    exec(&ctx, "DELETE FROM docs WHERE id = 3").await;
    exec(
        &ctx,
        "INSERT INTO docs VALUES (4, 'updated', 'replacement')",
    )
    .await;
    exec(&ctx, "CALL sys.compact(table => 'test_db.docs')").await;
    let prior = datafusion::physical_plan::collect(plan, ctx.ctx().task_ctx())
        .await
        .unwrap();
    assert_eq!(
        collect_id_name_from_batches_in_order(&prior),
        [(3, "third".into()), (4, "fourth".into())]
    );
    assert_eq!(
        collect_id_name_in_batch_order(&ctx, search).await,
        [(1, "first".into())]
    );
    assert_eq!(
        collect_id_name_in_batch_order(
            &ctx,
            "SELECT id, name FROM full_text_search('test_db.docs', 'content', 'replacement', 1)",
        )
        .await,
        [(4, "updated".into())]
    );
}

#[tokio::test]
async fn sql_pk_full_text_search_rejects_score_column_collisions() {
    let (_tmp, ctx) = setup_pk_docs().await;
    for name in ["_score", "__paimon_search_score"] {
        exec(&ctx, &format!("ALTER TABLE docs ADD COLUMN {name} REAL")).await;
        assert_sql_error(
            &ctx,
            "SELECT * FROM full_text_search('test_db.docs', 'content', 'paimon', 1)",
            &format!("reserved column {name}"),
        )
        .await;
        exec(&ctx, &format!("ALTER TABLE docs DROP COLUMN {name}")).await;
    }
}

#[tokio::test]
async fn sql_match_uses_target_analyzer_in_row_mutations() {
    let (_tmp, ctx) = setup_sql_context().await;
    ctx.set_current_database("test_db").await.unwrap();
    exec(
        &ctx,
        "CREATE TABLE docs (id INT, content STRING, category STRING)
         WITH ('full-text.tokenizer'='raw')",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO docs VALUES (1, 'hello world', 'no'), (2, 'world', 'no')",
    )
    .await;
    assert_eq!(
        dml_count(
            &ctx,
            "UPDATE docs SET category = 'update'
        WHERE MATCH_ANY(content, 'world')"
        )
        .await,
        1
    );
    assert_ids(&ctx, "SELECT id FROM docs WHERE category = 'update'", &[2]).await;
    exec(
        &ctx,
        "MERGE INTO docs AS t USING (VALUES (1), (2)) AS s(id) ON t.id = s.id
         WHEN MATCHED AND MATCH_ANY(t.content, 'world') THEN UPDATE SET category = 'merge'",
    )
    .await;
    assert_ids(&ctx, "SELECT id FROM docs WHERE category = 'merge'", &[2]).await;
    assert_eq!(
        dml_count(&ctx, "DELETE FROM docs WHERE MATCH_ANY(content, 'world')").await,
        1
    );
    assert_ids(&ctx, "SELECT id FROM docs", &[1]).await;
}

#[tokio::test]
async fn sql_merge_match_binds_target_and_source_analyzers() {
    let (_tmp, ctx) = setup_sql_context().await;
    ctx.set_current_database("test_db").await.unwrap();
    exec(
        &ctx,
        "CREATE TABLE docs (id INT, content STRING, category STRING) WITH (
         'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
         'deletion-vectors.enabled'='true', 'full-text.tokenizer'='raw'
        )",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO docs (id, content, category) VALUES
         (1, 'hello world', 'no'), (2, 'world', 'no'), (3, 'world', 'no')",
    )
    .await;
    exec(
        &ctx,
        "CREATE TABLE probes (id INT, content STRING) WITH ('full-text.tokenizer'='raw')",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO probes VALUES (1, 'hello'), (2, 'world hello'), (3, 'hello')",
    )
    .await;
    exec(
        &ctx,
        "MERGE INTO docs AS t USING probes AS s ON t.id = s.id
         WHEN MATCHED AND MATCH_ANY(t.content, 'world') AND MATCH_ALL(s.content, 'hello')
         THEN UPDATE SET category = 'merge'",
    )
    .await;
    assert_ids(&ctx, "SELECT id FROM docs WHERE category = 'merge'", &[3]).await;
}

#[tokio::test]
async fn sql_match_values_preserve_nulls_and_accept_dynamic_queries() {
    let ctx = SQLContext::new();
    let batches = ctx
        .sql(
            "SELECT MATCH_ANY(body, query) AS any_match,
        MATCH_ALL(body, query) AS all_match
        FROM (VALUES (1, 'Paimon', 'paimon lake'), (2, 'lake', 'lake lake'),
                     (3, NULL, 'lake'), (4, 'lake', NULL), (5, 'lake', ''),
                     (6, 'other', 'lake lake'), (7, 'lake paimon', 'paimon lake'))
        AS t(id, body, query) ORDER BY id",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let results = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_boolean()
                .iter()
                .zip(batch.column(1).as_boolean().iter())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        results,
        [
            (Some(true), Some(false)),
            (Some(true), Some(true)),
            (None, None),
            (None, None),
            (Some(false), Some(false)),
            (Some(false), Some(false)),
            (Some(true), Some(true)),
        ]
    );
}

#[tokio::test]
async fn sql_match_does_not_initialize_analyzer_for_null_inputs() {
    let (_tmp, ctx) = setup_sql_context().await;
    ctx.set_current_database("test_db").await.unwrap();
    exec(
        &ctx,
        "CREATE TABLE docs (id INT, content STRING, query STRING)
         WITH ('full-text.tokenizer'='unknown')",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO docs VALUES (1, NULL, 'hello'), (2, NULL, NULL)",
    )
    .await;
    assert_ids(
        &ctx,
        "SELECT id FROM docs WHERE MATCH_ANY(content, 'hello') IS NULL
         AND MATCH_ALL(content, query) IS NULL",
        &[1, 2],
    )
    .await;
}
