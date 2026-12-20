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

use common::{exec, setup_sql_context};
use datafusion::arrow::array::cast::AsArray;
use datafusion::arrow::datatypes::Int32Type;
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
        "CREATE TABLE docs (id INT, content CHAR(8)) WITH (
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
        "SELECT id FROM docs WHERE MATCH_ANY(upper(content), '超时')",
        &[],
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
async fn sql_match_values_preserve_nulls_and_accept_dynamic_queries() {
    let ctx = SQLContext::new();
    let batches = ctx
        .sql(
            "SELECT MATCH_ANY(body, query) AS any_match,
        MATCH_ALL(body, query) AS all_match
        FROM (VALUES (1, 'Paimon', 'paimon lake'), (2, 'lake', 'lake lake'),
                     (3, NULL, 'lake'), (4, 'lake', NULL), (5, 'lake', ''))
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
            (Some(false), Some(false))
        ]
    );
}
