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

use common::{
    assert_sql_error, collect_id_name, create_sql_context, create_test_env, exec, row_count,
    setup_sql_context, string_value,
};
use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use paimon::catalog::Identifier;
use paimon::table::BranchManager;
use paimon::Catalog;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

async fn setup_table_with_snapshots() -> (tempfile::TempDir, paimon_datafusion::SQLContext) {
    let (tmp, sql_context) = setup_sql_context().await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t1 (id INT, name VARCHAR(100), PRIMARY KEY (id))",
    )
    .await;
    // Insert data to create snapshot 1
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (1, 'alice')",
    )
    .await;
    // Insert data to create snapshot 2
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (2, 'bob')",
    )
    .await;
    // Insert data to create snapshot 3
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (3, 'charlie')",
    )
    .await;
    (tmp, sql_context)
}

const SNAPSHOT_TIMES: [u64; 3] = [1_700_000_000_000, 1_700_000_001_000, 1_700_000_002_000];

async fn setup_table_with_snapshot_times() -> (tempfile::TempDir, paimon_datafusion::SQLContext) {
    let (tmp, sql_context) = setup_table_with_snapshots().await;
    set_snapshot_times(tmp.path());
    (tmp, sql_context)
}

fn set_snapshot_times(warehouse: &Path) {
    // Procedure arguments are epoch milliseconds. `$snapshots.commit_time` is
    // a local TIMESTAMP, whose Arrow values include the system timezone offset.
    // Explicit metadata times also keep boundary tests independent of the clock.
    for (index, time_millis) in SNAPSHOT_TIMES.into_iter().enumerate() {
        let path = warehouse.join(format!("test_db.db/t1/snapshot/snapshot-{}", index + 1));
        let mut snapshot: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        snapshot["timeMillis"] = serde_json::json!(time_millis);
        std::fs::write(path, serde_json::to_vec(&snapshot).unwrap()).unwrap();
    }
}

async fn setup_table_with_watermarks(
    watermarks: [Option<i64>; 3],
) -> (tempfile::TempDir, paimon_datafusion::SQLContext) {
    let (tmp, sql_context) = setup_table_with_snapshots().await;
    for (index, watermark) in watermarks.into_iter().enumerate() {
        let path = tmp
            .path()
            .join(format!("test_db.db/t1/snapshot/snapshot-{}", index + 1));
        let mut snapshot: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        snapshot["watermark"] = serde_json::json!(watermark);
        std::fs::write(path, serde_json::to_vec(&snapshot).unwrap()).unwrap();
    }
    (tmp, sql_context)
}

fn read_tag(tmp: &Path, name: &str) -> serde_json::Value {
    let path = tmp.join(format!("test_db.db/t1/tag/tag-{name}"));
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[tokio::test]
async fn test_compat_rollback_reports_and_applies_snapshot_and_tag() {
    let (_tmp, ctx) = setup_table_with_snapshots().await;
    exec(
        &ctx,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'first', snapshot_id => 1)",
    )
    .await;
    assert_sql_error(
        &ctx,
        "CALL sys.rollback(table => 'test_db.t1', version => '1', snapshot => 2)",
        "requires exactly one",
    )
    .await;
    assert_eq!(row_count(&ctx, "SELECT * FROM test_db.t1").await, 3);

    for (sql, previous, current) in [
        ("CALL sys.rollback('test_db.t1', '2')", 3, 2),
        (
            "CALL paimon.sys.rollback(table => 'test_db.t1', tag => 'first')",
            2,
            1,
        ),
    ] {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 1);
        for (name, expected) in [
            ("previous_snapshot_id", previous),
            ("current_snapshot_id", current),
        ] {
            assert_eq!(
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                expected,
            );
        }
        assert_eq!(
            row_count(&ctx, "SELECT * FROM test_db.t1").await,
            current as usize
        );
    }
}

#[tokio::test]
async fn test_compat_drop_partition_validates_all_specs_before_committing() {
    let (_tmp, ctx) = setup_sql_context().await;
    exec(
        &ctx,
        "CREATE TABLE test_db.call_parts (id INT, dt STRING, region INT) PARTITIONED BY (dt, region)",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO test_db.call_parts VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 1)",
    )
    .await;
    assert_sql_error(
        &ctx,
        "CALL sys.drop_partition('test_db.call_parts', 'dt=a,region=1', 'dt=b')",
        "Incomplete partition spec",
    )
    .await;
    assert_eq!(row_count(&ctx, "SELECT * FROM test_db.call_parts").await, 3);
    exec(&ctx, "SET 'paimon.scan.version' = '1'").await;
    assert_sql_error(
        &ctx,
        "CALL sys.drop_partition('test_db.call_parts', 'dt=a,region=1')",
        "while time-travel option 'scan.version' is set",
    )
    .await;
    exec(&ctx, "RESET 'paimon.scan.version'").await;
    exec(
        &ctx,
        "CALL sys.drop_partition('test_db.call_parts', 'dt=a,region=1', 'dt=b,region=1')",
    )
    .await;
    assert_eq!(row_count(&ctx, "SELECT * FROM test_db.call_parts").await, 1);
    assert_eq!(
        row_count(&ctx, "SELECT * FROM test_db.call_parts WHERE id = 2").await,
        1
    );
}

#[tokio::test]
async fn test_compat_drop_partition_preserves_positional_spec_boundaries() {
    let (_tmp, ctx) = setup_sql_context().await;
    exec(
        &ctx,
        "CREATE TABLE test_db.call_parts (id INT, pt STRING) PARTITIONED BY (pt)",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO test_db.call_parts VALUES (1, 'a;pt=b'), (2, 'a'), (3, 'b'), (4, 'c')",
    )
    .await;
    exec(
        &ctx,
        "CALL sys.drop_partition('test_db.call_parts', 'pt=a;pt=b', 'pt=c')",
    )
    .await;
    assert_eq!(row_count(&ctx, "SELECT * FROM test_db.call_parts").await, 2);
    assert_eq!(
        row_count(&ctx, "SELECT * FROM test_db.call_parts WHERE id IN (2, 3)").await,
        2
    );
    exec(
        &ctx,
        "CALL sys.drop_partition(table => 'test_db.call_parts', partitions => 'pt=a;pt=b')",
    )
    .await;
    assert_eq!(row_count(&ctx, "SELECT * FROM test_db.call_parts").await, 0);
}

#[tokio::test]
async fn test_compat_drop_partition_preserves_whitespace_in_string_values() {
    let (_tmp, ctx) = setup_sql_context().await;
    exec(
        &ctx,
        "CREATE TABLE test_db.call_parts (id INT, pt STRING) PARTITIONED BY (pt)",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO test_db.call_parts VALUES (1, 'a'), (2, ' a'), (3, '  a')",
    )
    .await;
    exec(
        &ctx,
        "CALL sys.drop_partition('test_db.call_parts', 'pt= a')",
    )
    .await;
    assert_eq!(row_count(&ctx, "SELECT * FROM test_db.call_parts").await, 2);
    assert_eq!(
        row_count(&ctx, "SELECT * FROM test_db.call_parts WHERE id IN (1, 3)").await,
        2
    );
    exec(
        &ctx,
        "CALL sys.drop_partition(table => 'test_db.call_parts', partitions => 'pt=  a')",
    )
    .await;
    assert_eq!(row_count(&ctx, "SELECT * FROM test_db.call_parts").await, 1);
    assert_eq!(
        row_count(&ctx, "SELECT * FROM test_db.call_parts WHERE id = 1").await,
        1
    );
}

#[tokio::test]
async fn test_compat_drop_partition_rejects_an_incorrect_procedure_namespace() {
    let (_tmp, ctx) = setup_sql_context().await;
    exec(
        &ctx,
        "CREATE TABLE test_db.call_parts (id INT, pt STRING) PARTITIONED BY (pt)",
    )
    .await;
    exec(&ctx, "INSERT INTO test_db.call_parts VALUES (1, 'a')").await;
    for procedure in [
        "archive.drop_partition",
        "paimon.archive.drop_partition",
        r#"paimon."SYS".drop_partition"#,
    ] {
        assert_sql_error(
            &ctx,
            &format!("CALL {procedure}('test_db.call_parts', 'pt=a')"),
            "requires the sys procedure namespace",
        )
        .await;
        assert_eq!(row_count(&ctx, "SELECT * FROM test_db.call_parts").await, 1);
    }
    exec(
        &ctx,
        "CALL paimon.SYS.drop_partition('test_db.call_parts', 'pt=a')",
    )
    .await;
    assert_eq!(row_count(&ctx, "SELECT * FROM test_db.call_parts").await, 0);
}

#[tokio::test]
async fn test_compat_procedure_name_uses_sql_identifier_case_rules() {
    let (_tmp, ctx) = setup_sql_context().await;
    assert_sql_error(
        &ctx,
        "CALL PAIMON.sys.VeCtOr_SeArCh()",
        "Missing required argument: 'table'",
    )
    .await;
    assert_sql_error(
        &ctx,
        r#"CALL sys."VECTOR_SEARCH"()"#,
        "Unknown procedure: VECTOR_SEARCH",
    )
    .await;
    exec(
        &ctx,
        "SET datafusion.sql_parser.enable_ident_normalization = false",
    )
    .await;
    assert_sql_error(
        &ctx,
        "CALL sys.VECTOR_SEARCH()",
        "Unknown procedure: VECTOR_SEARCH",
    )
    .await;
    assert_sql_error(
        &ctx,
        "CALL paimon.sys.vector_search()",
        "Missing required argument: 'table'",
    )
    .await;
}

#[tokio::test]
async fn test_create_tag() {
    let (_tmp, sql_context) = setup_table_with_snapshots().await;

    // Create tag from latest snapshot
    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'v1')",
    )
    .await;

    // Verify tag exists via $tags system table
    let count = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`t1$tags` WHERE tag_name = 'v1'",
    )
    .await;
    assert_eq!(count, 1);
}

#[tokio::test]
async fn test_create_tag_with_snapshot_id() {
    let (_tmp, sql_context) = setup_table_with_snapshots().await;

    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'v1', snapshot_id => '1')",
    )
    .await;

    let count = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`t1$tags` WHERE tag_name = 'v1'",
    )
    .await;
    assert_eq!(count, 1);
}

#[tokio::test]
async fn test_create_tag_retention() {
    let (tmp, sql_context) = setup_table_with_snapshots().await;
    let table_dir = tmp.path().join("test_db.db/t1");

    for (name, args, snapshot_id, expected_retention) in [
        (
            "retained_explicit",
            ", snapshot_id => 1, time_retained => '1d'",
            1,
            Some("PT24H"),
        ),
        (
            "retained_latest",
            ", time_retained => '1d'",
            3,
            Some("PT24H"),
        ),
        ("plain_explicit", ", snapshot_id => 1", 1, None),
        ("plain_latest", "", 3, None),
    ] {
        let batches = sql_context
            .sql(&format!(
                "CALL sys.create_tag(table => 'paimon.test_db.t1', tag => '{name}'{args})"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let result = batches[0]
            .column_by_name("result")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(result.value(0), "OK");

        let bytes = std::fs::read(table_dir.join("tag").join(format!("tag-{name}"))).unwrap();
        let tag: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(tag["id"], snapshot_id);
        if expected_retention.is_some() {
            assert_eq!(
                tag["tagTimeRetained"].as_number().unwrap().to_string(),
                "86400.000000000"
            );
            assert_eq!(tag["tagCreateTime"].as_array().unwrap().len(), 7);
        } else {
            assert!(tag.get("tagTimeRetained").is_none());
            assert!(tag.get("tagCreateTime").is_none());
            let snapshot = std::fs::read(
                table_dir
                    .join("snapshot")
                    .join(format!("snapshot-{snapshot_id}")),
            )
            .unwrap();
            assert_eq!(bytes, snapshot);
        }

        let batches = sql_context
            .sql(&format!(
                "SELECT snapshot_id, create_time, time_retained \
                 FROM paimon.test_db.`t1$tags` WHERE tag_name = '{name}'"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let ids = batches[0]
            .column_by_name("snapshot_id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), snapshot_id);
        let created = batches[0].column_by_name("create_time").unwrap();
        assert_eq!(created.is_null(0), expected_retention.is_none());
        let retained = batches[0]
            .column_by_name("time_retained")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let actual = (!retained.is_null(0)).then(|| retained.value(0));
        assert_eq!(actual, expected_retention);
    }
}

#[tokio::test]
async fn test_create_tag_with_invalid_retention_does_not_write() {
    let (tmp, sql_context) = setup_table_with_snapshots().await;
    let tag_path = tmp.path().join("test_db.db/t1/tag/tag-invalid");

    for retention in [
        "",
        "invalid",
        "-1d",
        "106751991167301d",
        "9223372036854775807h",
        "9223372036854775808ns",
    ] {
        assert_sql_error(
            &sql_context,
            &format!(
                "CALL sys.create_tag(table => 'test_db.t1', tag => 'invalid', \
                 snapshot_id => 1, time_retained => '{retention}')"
            ),
            "Invalid tag retention",
        )
        .await;
        assert!(!tag_path.exists(), "{retention:?}");
    }
    assert_eq!(
        row_count(&sql_context, "SELECT * FROM paimon.test_db.`t1$tags`").await,
        0
    );
}

#[tokio::test]
async fn test_create_tag_with_retention_preserves_existing_tag() {
    let (tmp, sql_context) = setup_table_with_snapshots().await;
    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'retained', \
         snapshot_id => 1, time_retained => '1d')",
    )
    .await;
    let tag_path = tmp.path().join("test_db.db/t1/tag/tag-retained");
    let original = std::fs::read(&tag_path).unwrap();

    for retention in ["2d", "invalid"] {
        assert_sql_error(
            &sql_context,
            &format!(
                "CALL sys.create_tag(table => 'test_db.t1', tag => 'retained', \
                 snapshot_id => 3, time_retained => '{retention}')"
            ),
            "Tag 'retained' already exists",
        )
        .await;
        assert_eq!(std::fs::read(&tag_path).unwrap(), original);
    }
}

#[tokio::test]
async fn test_create_tag_rejects_unknown_retention_argument() {
    let (tmp, sql_context) = setup_table_with_snapshots().await;
    assert_sql_error(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'invalid', \
         snapshot_id => 1, time_retain => '1d')",
        "Argument time_retain is unknown",
    )
    .await;
    assert!(!tmp.path().join("test_db.db/t1/tag/tag-invalid").exists());
    assert_eq!(
        row_count(&sql_context, "SELECT * FROM paimon.test_db.`t1$tags`").await,
        0
    );
}

#[tokio::test]
async fn test_rename_branch() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t1 (id INT, name VARCHAR(100), PRIMARY KEY (id))",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (1, 'alice')",
    )
    .await;

    // Seed a branch through the core manager (create_branch is a separate PR).
    let table = catalog
        .get_table(&Identifier::new("test_db", "t1"))
        .await
        .unwrap();
    let bm = BranchManager::new(table.file_io().clone(), table.location().to_string());
    bm.create_branch("b1").await.unwrap();

    exec(
        &sql_context,
        "CALL sys.rename_branch(table => 'test_db.t1', from_branch => 'b1', to_branch => 'b2')",
    )
    .await;

    assert!(!bm.branch_exists("b1").await.unwrap(), "old branch gone");
    assert!(bm.branch_exists("b2").await.unwrap(), "new branch present");
    let old = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`t1$branches` WHERE branch_name = 'b1'",
    )
    .await;
    assert_eq!(old, 0);
    let new = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`t1$branches` WHERE branch_name = 'b2'",
    )
    .await;
    assert_eq!(new, 1);

    // Renaming a branch that does not exist is an error.
    assert_sql_error(
        &sql_context,
        "CALL sys.rename_branch(table => 'test_db.t1', from_branch => 'b1', to_branch => 'b3')",
        "doesn't exist",
    )
    .await;
}

#[tokio::test]
async fn test_rename_branch_rejects_path_separator() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t1 (id INT, name VARCHAR(100), PRIMARY KEY (id))",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (1, 'alice')",
    )
    .await;

    let table = catalog
        .get_table(&Identifier::new("test_db", "t1"))
        .await
        .unwrap();
    let bm = BranchManager::new(table.file_io().clone(), table.location().to_string());
    bm.create_branch("b1").await.unwrap();

    // Renaming to `foo/bar` would move the branch under `branch-foo/` and hide it
    // from `$branches`; it must be rejected and leave `b1` untouched.
    assert_sql_error(
        &sql_context,
        "CALL sys.rename_branch(table => 'test_db.t1', from_branch => 'b1', to_branch => 'foo/bar')",
        "path separator",
    )
    .await;

    assert!(bm.branch_exists("b1").await.unwrap(), "b1 must remain");
    assert!(
        !bm.branch_exists("foo/bar").await.unwrap(),
        "foo/bar must not exist"
    );
    // Invalid names never resolve as branches. Check the physical destination too.
    assert!(!table
        .file_io()
        .exists_dir(&bm.branch_path("foo/bar"))
        .await
        .unwrap());
    let visible = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`t1$branches` WHERE branch_name = 'b1'",
    )
    .await;
    assert_eq!(visible, 1);
}

#[tokio::test]
async fn test_rename_branch_rejects_unopenable_source_and_target() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t1 (id INT, name VARCHAR(100), PRIMARY KEY (id))",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (1, 'alice')",
    )
    .await;

    let table = catalog
        .get_table(&Identifier::new("test_db", "t1"))
        .await
        .unwrap();
    let bm = BranchManager::new(table.file_io().clone(), table.location().to_string());
    bm.create_branch("b1").await.unwrap();

    // A path-separated SOURCE would rename `branch-b1/schema` (an inner directory),
    // not the branch, orphaning b1's metadata. It must be rejected before any move.
    assert_sql_error(
        &sql_context,
        "CALL sys.rename_branch(table => 'test_db.t1', from_branch => 'b1/schema', to_branch => 'stolen')",
        "path separator",
    )
    .await;
    assert!(bm.branch_exists("b1").await.unwrap(), "b1 must remain");
    assert!(
        !bm.branch_exists("stolen").await.unwrap(),
        "stolen must not exist"
    );

    // A `..` TARGET is a single directory segment but no reader can open it, so the
    // rename must be rejected rather than moving b1 to an unopenable name.
    assert_sql_error(
        &sql_context,
        "CALL sys.rename_branch(table => 'test_db.t1', from_branch => 'b1', to_branch => '..')",
        "'.' or '..'",
    )
    .await;
    assert!(
        bm.branch_exists("b1").await.unwrap(),
        "b1 must survive a rejected rename"
    );
    // b1 is still openable through the table reader.
    table.copy_with_branch("b1").await.unwrap();
}

#[tokio::test]
async fn test_fast_forward_validates_arguments_and_rejects_filesystem_tables() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(&sql_context, "CREATE TABLE paimon.test_db.t1 (id INT)").await;
    let table = catalog
        .get_table(&Identifier::new("test_db", "t1"))
        .await
        .unwrap();
    let bm = BranchManager::new(table.file_io().clone(), table.location().to_string());
    bm.create_branch("b1").await.unwrap();

    for (arguments, error) in [
        (
            "table => 'test_db.t1'",
            "Missing required argument: 'branch'",
        ),
        ("branch => 'b1'", "Missing required argument: 'table'"),
        (
            "table => 'test_db.t1', branch => 'b1', tag => 'release'",
            "Argument tag is unknown.",
        ),
        (
            "table => 'test_db.t1', branch => 'b1', branch => 'b2'",
            "Procedure argument branch is duplicated.",
        ),
    ] {
        assert_sql_error(
            &sql_context,
            &format!("CALL sys.fast_forward({arguments})"),
            error,
        )
        .await;
    }
    assert_sql_error(
        &sql_context,
        "CALL sys.fast_forward(table => 'test_db.t1', branch => 'b1')",
        "fast_forward is only supported for tables managed by a REST catalog",
    )
    .await;
    assert!(bm.branch_exists("b1").await.unwrap());
}

#[tokio::test]
async fn test_delete_branch() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t1 (id INT, name VARCHAR(100), PRIMARY KEY (id))",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (1, 'alice')",
    )
    .await;

    // Seed a branch through the core manager (create_branch is a separate PR).
    let table = catalog
        .get_table(&Identifier::new("test_db", "t1"))
        .await
        .unwrap();
    let bm = BranchManager::new(table.file_io().clone(), table.location().to_string());
    bm.create_branch("b1").await.unwrap();
    assert!(bm.branch_exists("b1").await.unwrap(), "seed branch exists");

    exec(
        &sql_context,
        "CALL sys.delete_branch(table => 'test_db.t1', branch => 'b1')",
    )
    .await;

    assert!(
        !bm.branch_exists("b1").await.unwrap(),
        "delete_branch should remove the branch"
    );
    let count = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`t1$branches` WHERE branch_name = 'b1'",
    )
    .await;
    assert_eq!(count, 0);

    // Deleting a branch that no longer exists is a no-op, not an error.
    exec(
        &sql_context,
        "CALL sys.delete_branch(table => 'test_db.t1', branch => 'b1')",
    )
    .await;
}

#[tokio::test]
async fn test_delete_branch_preserves_leading_space_identity() {
    // A branch name keeps its leading/trailing spaces: the shared validator
    // permits `" b1"` (only all-whitespace is rejected) and the reader treats it
    // as distinct from `"b1"`. Java `Table.deleteBranches` passes each comma
    // token through unchanged, so `delete_branch(branch => ' b1')` must drop
    // `" b1"` and leave `"b1"` intact — trimming the token would delete the
    // wrong branch.
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t1 (id INT, name VARCHAR(100), PRIMARY KEY (id))",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (1, 'alice')",
    )
    .await;

    let table = catalog
        .get_table(&Identifier::new("test_db", "t1"))
        .await
        .unwrap();
    let bm = BranchManager::new(table.file_io().clone(), table.location().to_string());
    bm.create_branch("b1").await.unwrap();
    bm.create_branch(" b1").await.unwrap();

    exec(
        &sql_context,
        "CALL sys.delete_branch(table => 'test_db.t1', branch => ' b1')",
    )
    .await;

    assert!(
        !bm.branch_exists(" b1").await.unwrap(),
        "the leading-space branch is the one requested and must be deleted"
    );
    assert!(
        bm.branch_exists("b1").await.unwrap(),
        "the un-spaced branch must survive — trimming the token would delete it"
    );
}

#[tokio::test]
async fn test_delete_branch_preserves_trailing_space_identity() {
    // `"prod "` passes every guard as a branch distinct from the protected
    // `prod`, so deleting it must not resolve to `prod`'s directory.
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t1 (id INT, name VARCHAR(100), PRIMARY KEY (id)) WITH ('scan.primary-branch' = 'prod')",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (1, 'alice')",
    )
    .await;
    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'v1')",
    )
    .await;

    let table = catalog
        .get_table(&Identifier::new("test_db", "t1"))
        .await
        .unwrap();
    let bm = BranchManager::new(table.file_io().clone(), table.location().to_string());
    bm.create_branch_from_tag("prod", "v1").await.unwrap();
    bm.create_branch_from_tag("prod ", "v1").await.unwrap();

    exec(
        &sql_context,
        "CALL sys.delete_branch(table => 'test_db.t1', branch => 'prod ')",
    )
    .await;

    assert!(!bm.branch_exists("prod ").await.unwrap());
    assert_eq!(
        collect_id_name(
            &sql_context,
            "SELECT id, name FROM paimon.test_db.`t1$branch_prod`"
        )
        .await,
        vec![(1, "alice".to_string())],
        "the protected branch must stay readable"
    );
}

#[tokio::test]
async fn test_delete_branch_preserves_scan_configured_branch() {
    // A branch named by `scan.primary-branch` / `scan.fallback-branch` is on a
    // reader's path, so `delete_branch` must refuse it (mirrors Java
    // `AbstractFileStoreTable.deleteBranch`) while still allowing unrelated
    // branches to be dropped.
    for (table_name, option_key) in [
        ("tp", "scan.primary-branch"),
        ("tf", "scan.fallback-branch"),
    ] {
        let (_tmp, catalog) = create_test_env();
        let sql_context = create_sql_context(catalog.clone()).await;
        exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
        exec(
            &sql_context,
            &format!(
                "CREATE TABLE paimon.test_db.{table_name} (id INT, name VARCHAR(100), PRIMARY KEY (id)) WITH ('{option_key}' = 'prod')"
            ),
        )
        .await;
        exec(
            &sql_context,
            &format!("INSERT INTO paimon.test_db.{table_name} VALUES (1, 'alice')"),
        )
        .await;

        let table = catalog
            .get_table(&Identifier::new("test_db", table_name))
            .await
            .unwrap();
        let bm = BranchManager::new(table.file_io().clone(), table.location().to_string());
        bm.create_branch("prod").await.unwrap();
        bm.create_branch("tmp").await.unwrap();

        // The configured branch cannot be deleted, and the error names the option.
        assert_sql_error(
            &sql_context,
            &format!("CALL sys.delete_branch(table => 'test_db.{table_name}', branch => 'prod')"),
            option_key,
        )
        .await;
        assert!(
            bm.branch_exists("prod").await.unwrap(),
            "{option_key}: protected branch must remain"
        );

        // An unrelated branch is still deletable, so the guard is not over-broad.
        exec(
            &sql_context,
            &format!("CALL sys.delete_branch(table => 'test_db.{table_name}', branch => 'tmp')"),
        )
        .await;
        assert!(
            !bm.branch_exists("tmp").await.unwrap(),
            "{option_key}: unrelated branch should be deletable"
        );
    }
}

#[tokio::test]
async fn test_delete_branch_batch_stops_at_protected_branch() {
    // A comma-separated request must still catch a protected branch even when
    // it is not listed first. Matches Java `Table.deleteBranches`, which loops
    // `deleteBranch` per name; the protected branch is never dropped.
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t1 (id INT, name VARCHAR(100), PRIMARY KEY (id)) WITH ('scan.primary-branch' = 'prod')",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (1, 'alice')",
    )
    .await;

    let table = catalog
        .get_table(&Identifier::new("test_db", "t1"))
        .await
        .unwrap();
    let bm = BranchManager::new(table.file_io().clone(), table.location().to_string());
    bm.create_branch("prod").await.unwrap();
    bm.create_branch("keep").await.unwrap();

    // 'prod' is protected and appears second; the call must fail and leave it.
    assert_sql_error(
        &sql_context,
        "CALL sys.delete_branch(table => 'test_db.t1', branch => 'keep,prod')",
        "scan.primary-branch",
    )
    .await;
    assert!(
        bm.branch_exists("prod").await.unwrap(),
        "protected branch must survive the batch"
    );
}

#[tokio::test]
async fn test_delete_branch_rejects_path_separated_name() {
    // A separator-bearing name slips past the configured-branch guard (it is not
    // literally `prod`), so without name validation `branch_exists` finds the real
    // `branch-prod/schema` directory and `drop_branch` deletes it, destroying the
    // protected branch's schema. The name must be rejected before any deletion.
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t1 (id INT, name VARCHAR(100), PRIMARY KEY (id)) WITH ('scan.primary-branch' = 'prod')",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (1, 'alice')",
    )
    .await;

    let table = catalog
        .get_table(&Identifier::new("test_db", "t1"))
        .await
        .unwrap();
    let bm = BranchManager::new(table.file_io().clone(), table.location().to_string());
    bm.create_branch("prod").await.unwrap();

    assert_sql_error(
        &sql_context,
        "CALL sys.delete_branch(table => 'test_db.t1', branch => 'prod/schema')",
        "path separator",
    )
    .await;

    // The protected branch and its schema survive and stay openable.
    assert!(bm.branch_exists("prod").await.unwrap(), "prod must remain");
    table.copy_with_branch("prod").await.unwrap();
}

async fn setup_btree_global_index_table(
    table_name: &str,
) -> (tempfile::TempDir, paimon_datafusion::SQLContext) {
    let (tmp, sql_context) = setup_sql_context().await;
    exec(
        &sql_context,
        &format!(
            "CREATE TABLE paimon.test_db.{table_name} (id INT, name VARCHAR(100)) WITH (\
                'row-tracking.enabled' = 'true',\
                'data-evolution.enabled' = 'true',\
                'global-index.enabled' = 'true',\
                'sorted-index.records-per-range' = '10'\
            )"
        ),
    )
    .await;
    (tmp, sql_context)
}

async fn setup_multivalue_global_index_table(
    table_name: &str,
) -> (tempfile::TempDir, paimon_datafusion::SQLContext) {
    let (tmp, sql_context) = setup_sql_context().await;
    exec(
        &sql_context,
        &format!(
            "CREATE TABLE paimon.test_db.{table_name} (id INT, tags ARRAY<INT>) WITH (\
                'row-tracking.enabled' = 'true',\
                'data-evolution.enabled' = 'true',\
                'global-index.enabled' = 'true',\
                'sorted-index.records-per-range' = '10'\
            )"
        ),
    )
    .await;
    (tmp, sql_context)
}

/// An `ARRAY<FLOAT>` table configured so the pure-Rust `ivf-flat` builder can
/// train and commit an index without a native library.
async fn setup_vindex_global_index_table(
    table_name: &str,
) -> (tempfile::TempDir, paimon_datafusion::SQLContext) {
    let (tmp, sql_context) = setup_sql_context().await;
    exec(
        &sql_context,
        &format!(
            "CREATE TABLE paimon.test_db.{table_name} (id INT, embedding ARRAY<FLOAT>) WITH (\
                'row-tracking.enabled' = 'true',\
                'data-evolution.enabled' = 'true',\
                'global-index.enabled' = 'true',\
                'global-index.row-count-per-shard' = '100',\
                'ivf-flat.dimension' = '2',\
                'ivf-flat.nlist' = '1',\
                'ivf-flat.distance.metric' = 'l2'\
            )"
        ),
    )
    .await;
    exec(
        &sql_context,
        &format!(
            "INSERT INTO paimon.test_db.{table_name} (id, embedding) VALUES \
             (1, [1.0, 0.0]), (2, [0.0, 1.0]), (3, [1.0, 1.0])"
        ),
    )
    .await;
    (tmp, sql_context)
}

#[tokio::test]
async fn test_create_global_index_requires_index_column() {
    let (_tmp, sql_context) = setup_btree_global_index_table("btree_missing_col").await;

    assert_sql_error(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.btree_missing_col')",
        "Missing required argument: 'index_column'",
    )
    .await;
}

#[tokio::test]
async fn test_create_global_index_rejects_unsupported_index_types() {
    let (_tmp, sql_context) = setup_btree_global_index_table("global_index_bad_type").await;

    for index_type in [
        "hash",
        "ivf-hnsw-flat",
        "ivf-hnsw-sq",
        "lumina",
        "lumina-vector-ann",
    ] {
        assert_sql_error(
            &sql_context,
            &format!(
                "CALL sys.create_global_index(\
                    table => 'test_db.global_index_bad_type', \
                    index_column => 'id', \
                    index_type => '{index_type}'\
                )"
            ),
            "Unsupported global index type",
        )
        .await;
    }
}

#[tokio::test]
async fn test_removed_vector_procedure_is_unknown() {
    let (_tmp, sql_context) = setup_btree_global_index_table("removed_vector_proc").await;
    assert_sql_error(
        &sql_context,
        "CALL sys.create_lumina_index(table => 'test_db.removed_vector_proc', index_column => 'id')",
        "Unknown procedure: create_lumina_index",
    )
    .await;
}

#[tokio::test]
async fn test_create_global_index_rejects_invalid_sorted_options() {
    let (_tmp, sql_context) = setup_btree_global_index_table("btree_options").await;

    assert_sql_error(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.btree_options', index_column => 'id', options => 'btree-index.block-size=0')",
        "btree-index.block-size' must be greater than 0",
    )
    .await;
}

#[tokio::test]
async fn test_create_multivalue_global_index_accepts_java_options() {
    let (_tmp, sql_context) = setup_multivalue_global_index_table("multivalue_options").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.multivalue_options (id, tags) VALUES \
         (1, [1, 2]), (2, [2, 3]), (3, [4])",
    )
    .await;

    exec(
        &sql_context,
        "CALL sys.create_global_index(\
            table => 'test_db.multivalue_options', \
            index_column => 'tags', \
            index_type => 'multivalue', \
            options => 'sorted-index.records-per-range=1,multivalue-index.dictionary-block-size=1kb,multivalue-index.compression=lz4,multivalue-index.compression-level=1'\
        )",
    )
    .await;

    assert_eq!(
        row_count(
            &sql_context,
            "SELECT * FROM paimon.test_db.`multivalue_options$table_indexes` \
             WHERE index_type = 'multivalue' AND index_field_name = 'tags'",
        )
        .await,
        3,
        "per-call sorted-index.records-per-range must override the table value"
    );
    assert_eq!(
        row_count(
            &sql_context,
            "SELECT * FROM paimon.test_db.multivalue_options WHERE array_has(tags, 2)",
        )
        .await,
        2
    );
}

/// `index_type` was matched case-insensitively for btree/bitmap but exactly for
/// the vindex types, so `'IVF-FLAT'` was rejected as unsupported while `'BTREE'`
/// worked. Build with an uppercase vindex type and assert the index lands with
/// the canonical lowercase `index_type` in the manifest, which is what the read
/// path matches on.
#[tokio::test]
async fn test_create_global_index_accepts_uppercase_vindex_type() {
    let (_tmp, sql_context) = setup_vindex_global_index_table("vindex_upper").await;

    exec(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.vindex_upper', index_column => 'embedding', index_type => 'IVF-FLAT')",
    )
    .await;

    let index_count = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`vindex_upper$table_indexes` \
         WHERE index_type = 'ivf-flat' AND index_field_name = 'embedding'",
    )
    .await;
    assert_eq!(index_count, 1);
}

/// Neither procedure trimmed the argument, so `' btree '` was reported as an
/// unsupported type. Both sides now absorb surrounding whitespace, matching
/// Java's `toLowerCase().trim()`.
#[tokio::test]
async fn test_global_index_procedures_ignore_surrounding_whitespace() {
    let (_tmp, sql_context) = setup_btree_global_index_table("btree_trim").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.btree_trim (id, name) VALUES (1, 'alice'), (2, 'bob')",
    )
    .await;

    exec(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.btree_trim', index_column => 'id', index_type => ' btree ')",
    )
    .await;
    let after_create = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`btree_trim$table_indexes` \
         WHERE index_type = 'btree' AND index_field_name = 'id'",
    )
    .await;
    assert_eq!(after_create, 1);

    exec(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.btree_trim', index_column => 'id', index_type => ' BTREE ')",
    )
    .await;
    let after_drop = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`btree_trim$table_indexes` \
         WHERE index_type = 'btree' AND index_field_name = 'id'",
    )
    .await;
    assert_eq!(after_drop, 0);
}

/// An unsupported type must be echoed back exactly as written, not lowercased,
/// so a typo stays recognizable in the error message.
#[tokio::test]
async fn test_global_index_procedures_echo_raw_unsupported_type() {
    let (_tmp, sql_context) = setup_btree_global_index_table("btree_echo").await;

    assert_sql_error(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.btree_echo', index_column => 'id', index_type => 'Ivf-Hnsw-Flat')",
        "Unsupported global index type: 'Ivf-Hnsw-Flat'",
    )
    .await;
    assert_sql_error(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.btree_echo', index_column => 'id', index_type => 'Ivf-Hnsw-Flat')",
        "unsupported global index type 'Ivf-Hnsw-Flat'",
    )
    .await;
}

#[tokio::test]
async fn test_create_global_index_builds_btree_and_filter_reads() {
    for version in [1, 2] {
        assert_btree_sql_version(version).await;
    }
}

async fn assert_btree_sql_version(version: u32) {
    let (_tmp, sql_context) = setup_btree_global_index_table("btree_build").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.btree_build (id, name) VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')",
    )
    .await;

    exec(
        &sql_context,
        &format!("CALL sys.create_global_index(\
            table => 'test_db.btree_build', \
            index_column => 'id', \
            index_type => 'btree', \
            options => 'btree-index.file-version={version},btree-index.block-size=1kb,btree-index.compression=lz4,btree-index.compression-level=1'\
        )"),
    )
    .await;

    let index_count = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`btree_build$table_indexes` \
         WHERE index_type = 'btree' AND row_range_start = 0 AND row_range_end = 2 \
         AND index_field_name = 'id'",
    )
    .await;
    assert_eq!(index_count, 1);

    let rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.btree_build WHERE id = 2",
    )
    .await;
    assert_eq!(rows, vec![(2, "bob".to_string())]);
    for (condition, expected) in [
        ("id >= 0 AND id = 2", vec![(2, "bob".to_string())]),
        (
            "id >= 0 AND id > 1 AND id < 3 AND id <= 4",
            vec![(2, "bob".to_string())],
        ),
        ("id > 2 AND id < 2", vec![]),
        (
            "(id > 2 AND id < 2) OR id = 3",
            vec![(3, "carol".to_string())],
        ),
    ] {
        let rows = collect_id_name(
            &sql_context,
            &format!("SELECT id, name FROM paimon.test_db.btree_build WHERE {condition}"),
        )
        .await;
        assert_eq!(rows, expected, "V{version}: {condition}");
    }
}

#[tokio::test]
async fn test_create_global_index_btree_string_fallback_scan_reads() {
    let (_tmp, sql_context) = setup_btree_global_index_table("btree_string_fallback").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.btree_string_fallback (id, name) VALUES \
         (1, 'alice'), (2, 'alpine'), (3, 'bob'), (4, 'carol'), (5, 'malice')",
    )
    .await;

    exec(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.btree_string_fallback', index_column => 'name', index_type => 'btree')",
    )
    .await;

    let rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.btree_string_fallback WHERE name LIKE 'a%c_'",
    )
    .await;
    assert_eq!(rows, vec![(1, "alice".to_string())]);
}

#[tokio::test]
async fn test_create_global_index_builds_bitmap_with_java_format() {
    let (_tmp, sql_context) = setup_btree_global_index_table("bitmap_build").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.bitmap_build (id, name) VALUES (1, 'alice'), (2, 'bob'), (3, 'alice')",
    )
    .await;

    exec(
        &sql_context,
        "CALL sys.create_global_index(\
            table => 'test_db.bitmap_build', \
            index_column => 'name', \
            index_type => 'bitmap', \
            options => 'bitmap-index.dictionary-block-size=1kb,bitmap-index.compression=lzo,bitmap-index.compression-level=1'\
        )",
    )
    .await;

    let index_count = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`bitmap_build$table_indexes` \
         WHERE index_type = 'bitmap' AND row_range_start = 0 AND row_range_end = 2 \
         AND index_field_name = 'name'",
    )
    .await;
    assert_eq!(index_count, 1);

    let rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.bitmap_build WHERE name = 'alice'",
    )
    .await;
    assert_eq!(
        rows,
        vec![(1, "alice".to_string()), (3, "alice".to_string())]
    );

    let contains_rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.bitmap_build WHERE name LIKE '%lic%'",
    )
    .await;
    assert_eq!(
        contains_rows,
        vec![(1, "alice".to_string()), (3, "alice".to_string())]
    );
}

#[tokio::test]
async fn test_create_and_drop_fm_global_index() {
    let (tmp, sql_context) = setup_sql_context().await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.fm_build (id INT, name VARCHAR(100)) WITH (\
            'row-tracking.enabled' = 'true',\
            'data-evolution.enabled' = 'true',\
            'global-index.enabled' = 'true',\
            'sorted-index.records-per-range' = '10',\
            'fm-index.sa-sample-rate' = '1',\
            'fm-index.locate-cost-ratio' = '1'\
        )",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.fm_build (id, name) VALUES \
         (1, 'banana'), (2, 'bandana'), (3, 'carol'), (4, NULL)",
    )
    .await;

    exec(
        &sql_context,
        "CALL sys.create_global_index(\
            table => 'test_db.fm_build', \
            index_column => 'name', \
            index_type => 'FM', \
            options => 'fm-index.partition-row-count=2,fm-index.compression=none'\
        )",
    )
    .await;
    assert_eq!(
        row_count(
            &sql_context,
            "SELECT * FROM paimon.test_db.`fm_build$table_indexes` \
             WHERE index_type = 'fm' AND index_field_name = 'name'",
        )
        .await,
        1
    );
    assert_eq!(
        collect_id_name(
            &sql_context,
            "SELECT id, name FROM paimon.test_db.fm_build WHERE name LIKE '%ana%'",
        )
        .await,
        vec![(1, "banana".to_string()), (2, "bandana".to_string())]
    );

    exec(
        &sql_context,
        "CALL sys.create_global_index(\
            table => 'test_db.fm_build', \
            index_column => 'name', \
            index_type => 'btree'\
        )",
    )
    .await;
    assert_eq!(
        collect_id_name(
            &sql_context,
            "SELECT id, name FROM paimon.test_db.fm_build WHERE name = 'banana'",
        )
        .await,
        vec![(1, "banana".to_string())],
        "a coexisting FM index must not disable BTree equality lookup"
    );

    exec(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.fm_build', index_column => 'name', index_type => 'fm')",
    )
    .await;
    assert_eq!(
        row_count(
            &sql_context,
            "SELECT * FROM paimon.test_db.`fm_build$table_indexes` WHERE index_type = 'fm'",
        )
        .await,
        0
    );
    drop(tmp);
}

#[tokio::test]
async fn test_create_and_drop_full_text_global_index() {
    let (tmp, sql_context) = setup_sql_context().await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.ft_build (id INT, name VARCHAR(100)) WITH (\
            'row-tracking.enabled' = 'true',\
            'data-evolution.enabled' = 'true',\
            'global-index.enabled' = 'true',\
            'global-index.row-count-per-shard' = '2'\
        )",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.ft_build (id, name) VALUES \
         (1, 'apache paimon lake'), (2, 'rust engine'), (3, NULL), \
         (4, 'paimon rust reader'), (5, 'streaming lake')",
    )
    .await;
    let search =
        "SELECT id, name FROM full_text_search('paimon.test_db.ft_build', 'name', 'paimon', 10)";
    let call_search = "CALL sys.full_text_search(table => 'test_db.ft_build', column => 'name', \
                       query => 'paimon', top_k => 10, projection => 'id, name')";
    let expected_hits = vec![
        (1, "apache paimon lake".to_string()),
        (4, "paimon rust reader".to_string()),
    ];

    // Without an index, the default `fast` search mode finds nothing.
    assert!(collect_id_name(&sql_context, search).await.is_empty());

    exec(
        &sql_context,
        "CALL sys.create_global_index(\
            table => 'test_db.ft_build', \
            index_column => 'name', \
            index_type => 'Full-Text'\
        )",
    )
    .await;
    // Five rows at two rows per shard: [0, 1], [2, 3], [4, 4].
    assert_eq!(
        row_count(
            &sql_context,
            "SELECT * FROM paimon.test_db.`ft_build$table_indexes` \
             WHERE index_type = 'full-text' AND index_field_name = 'name'",
        )
        .await,
        3
    );
    assert_eq!(collect_id_name(&sql_context, search).await, expected_hits);
    assert_eq!(
        collect_id_name(&sql_context, call_search).await,
        expected_hits
    );

    // Rebuilding with no new rows is a no-op.
    exec(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.ft_build', index_column => 'name', index_type => 'full-text')",
    )
    .await;
    assert_eq!(
        row_count(
            &sql_context,
            "SELECT * FROM paimon.test_db.`ft_build$table_indexes` WHERE index_type = 'full-text'",
        )
        .await,
        3
    );

    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.ft_build', tag => 'indexed')",
    )
    .await;
    exec(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.ft_build', index_column => 'name', index_type => 'full-text')",
    )
    .await;
    assert_eq!(
        row_count(
            &sql_context,
            "SELECT * FROM paimon.test_db.`ft_build$table_indexes` WHERE index_type = 'full-text'",
        )
        .await,
        0
    );
    assert!(collect_id_name(&sql_context, search).await.is_empty());
    assert!(collect_id_name(&sql_context, call_search).await.is_empty());
    exec(&sql_context, "SET 'paimon.scan.version' = 'indexed'").await;
    assert_eq!(
        collect_id_name(&sql_context, call_search).await,
        expected_hits
    );
    drop(tmp);
}

#[tokio::test]
async fn test_create_full_text_global_index_rejects_non_string_column() {
    let (_tmp, sql_context) = setup_btree_global_index_table("ft_bad_column").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.ft_bad_column (id, name) VALUES (1, 'alice')",
    )
    .await;

    assert_sql_error(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.ft_bad_column', index_column => 'id', index_type => 'full-text')",
        "Full-text index requires a character string column",
    )
    .await;
}

fn table_files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(table_files(&path));
        } else {
            let content = std::fs::read(&path).unwrap();
            files.insert(path, content);
        }
    }
    files
}

#[tokio::test]
async fn test_drop_global_index_dry_run_then_drop() {
    for (table_name, dry_run, drop_arg) in [
        ("dry_run_false", "true", ", dry_run => false"),
        ("dry_run_default", "' TrUe '", ""),
    ] {
        let (tmp, sql_context) = setup_btree_global_index_table(table_name).await;
        exec(
            &sql_context,
            &format!(
                "INSERT INTO paimon.test_db.{table_name} (id, name) VALUES (1, 'alice'), (2, 'bob')"
            ),
        )
        .await;
        exec(
            &sql_context,
            &format!(
                "CALL sys.create_global_index(table => 'test_db.{table_name}', index_column => 'id')"
            ),
        )
        .await;
        let index_sql = format!("SELECT * FROM paimon.test_db.`{table_name}$table_indexes`");
        let matched = row_count(&sql_context, &index_sql).await;
        assert!(matched > 0);
        let before = table_files(tmp.path());

        let result = sql_context
            .sql(&format!(
                "CALL sys.drop_global_index(table => 'test_db.{table_name}', index_column => 'id', dry_run => {dry_run})"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            string_value(result[0].column_by_name("result").unwrap().as_ref(), 0),
            format!("Would drop {matched} global index file(s)")
        );
        assert_eq!(row_count(&sql_context, &index_sql).await, matched);
        assert_eq!(table_files(tmp.path()), before);

        let result = sql_context
            .sql(&format!(
                "CALL sys.drop_global_index(table => 'test_db.{table_name}', index_column => 'id'{drop_arg})"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            string_value(result[0].column_by_name("result").unwrap().as_ref(), 0),
            "OK"
        );
        assert_eq!(row_count(&sql_context, &index_sql).await, 0);
        assert_ne!(table_files(tmp.path()), before);
    }
}

#[tokio::test]
async fn test_drop_global_index_dry_run_without_match() {
    let (tmp, sql_context) = setup_btree_global_index_table("dry_run_empty").await;
    for insert_data in [false, true] {
        if insert_data {
            exec(
                &sql_context,
                "INSERT INTO paimon.test_db.dry_run_empty (id, name) VALUES (1, 'alice')",
            )
            .await;
        }
        let before = table_files(tmp.path());
        let result = sql_context
            .sql("CALL sys.drop_global_index(table => 'test_db.dry_run_empty', index_column => 'id', dry_run => true)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            string_value(result[0].column(0).as_ref(), 0),
            "Would drop 0 global index file(s)"
        );
        assert_eq!(table_files(tmp.path()), before);
    }
}

#[tokio::test]
async fn test_drop_global_index_dry_run_rejects_invalid_args() {
    let (tmp, sql_context) = setup_btree_global_index_table("dry_run_invalid").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.dry_run_invalid (id, name) VALUES (1, 'alice')",
    )
    .await;
    exec(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.dry_run_invalid', index_column => 'id')",
    )
    .await;
    let before = table_files(tmp.path());
    for (args, expected_error) in [
        ("dry_run => 'maybe'", "Invalid dry_run"),
        ("dry_run => 1", "Invalid dry_run"),
        ("dry_run => ''", "Invalid dry_run"),
        ("dry_run => NULL", "Unsupported argument value"),
        (
            "dry_run => true, partitions => 'pt=p1'",
            "unpartitioned table",
        ),
        (
            "dry_run => true, partitions => NULL",
            "Unsupported argument value",
        ),
    ] {
        assert_sql_error(
            &sql_context,
            &format!(
                "CALL sys.drop_global_index(table => 'test_db.dry_run_invalid', index_column => 'id', {args})"
            ),
            expected_error,
        )
        .await;
        assert_eq!(table_files(tmp.path()), before);
    }
}

async fn setup_partitioned_global_index_table(
    table_name: &str,
    populated: bool,
) -> (
    tempfile::TempDir,
    paimon_datafusion::SQLContext,
    paimon::Table,
) {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        &format!(
            "CREATE TABLE paimon.test_db.{table_name} (id INT, dt DATE, name VARCHAR(100), hr INT) \
             PARTITIONED BY (hr, dt) WITH (\
                'row-tracking.enabled' = 'true',\
                'data-evolution.enabled' = 'true',\
                'global-index.enabled' = 'true',\
                'sorted-index.records-per-range' = '10'\
             )"
        ),
    )
    .await;
    if populated {
        exec(
            &sql_context,
            &format!(
                "INSERT INTO paimon.test_db.{table_name} (id, dt, name, hr) VALUES \
                 (1, DATE '2026-10-10', 'a', 1), (2, DATE '2026-10-10', 'b', 2), \
                 (3, DATE '2026-10-11', 'c', 1), (4, DATE '2026-10-11', 'd', 2), \
                 (5, DATE '2026-10-12', 'e', 1), (6, NULL, 'f', 1)"
            ),
        )
        .await;
        for (column, index_type) in [
            ("id", "btree"),
            ("name", "btree"),
            ("id,name", "btree"),
            ("id", "bitmap"),
        ] {
            exec(
                &sql_context,
                &format!(
                    "CALL sys.create_global_index(table => 'test_db.{table_name}', \
                 index_column => '{column}', index_type => '{index_type}')"
                ),
            )
            .await;
        }
    }
    let table = catalog
        .get_table(&Identifier::new("test_db", table_name))
        .await
        .unwrap();
    (tmp, sql_context, table)
}

async fn global_index_entries(
    table: &paimon::Table,
) -> BTreeMap<String, paimon::spec::IndexManifestEntry> {
    let sm = table.snapshot_manager();
    let snapshot = sm.get_latest_snapshot().await.unwrap().unwrap();
    let Some(manifest_name) = snapshot.index_manifest() else {
        return BTreeMap::new();
    };
    paimon::spec::IndexManifest::read(table.file_io(), &sm.manifest_path(manifest_name))
        .await
        .unwrap()
        .into_iter()
        .map(|entry| (entry.index_file.file_name.clone(), entry))
        .collect()
}

#[tokio::test]
async fn test_create_global_index_partitions_select_and_extend_coverage() {
    for (column, index_type) in [("id", "btree"), ("name", "full-text")] {
        let (tmp, sql_context, table) =
            setup_partitioned_global_index_table("create_partitions", false).await;
        exec(
            &sql_context,
            "INSERT INTO paimon.test_db.create_partitions (id, dt, name, hr) VALUES \
             (1, DATE '2026-10-10', 'alpha', 1), (2, DATE '2026-10-10', 'beta', 2), \
             (3, DATE '2026-10-11', 'gamma', 1), (4, DATE '2026-10-11', 'delta', 2), \
             (5, DATE '2026-10-12', 'epsilon', 1), (6, NULL, 'zeta', 1)",
        )
        .await;
        let call = format!(
            "CALL paimon.sys.create_global_index(\
             `table` => 'test_db.create_partitions', `index_column` => '{column}', \
             `index_type` => '{index_type}'"
        );
        let selected_call =
            format!("{call}, partitions => ' dt = 2026-10-10, hr = 01 ; hr=2,dt=2026-10-11 ')");
        exec(&sql_context, &selected_call).await;
        let selected = global_index_entries(&table).await;
        let mut partitions = selected
            .values()
            .map(|entry| {
                assert_eq!(entry.index_file.index_type, index_type);
                assert_eq!(entry.index_file.row_count, 1);
                let row = paimon::spec::BinaryRow::from_serialized_bytes(&entry.partition).unwrap();
                (row.get_int(0).unwrap(), row.get_int(1).unwrap())
            })
            .collect::<Vec<_>>();
        partitions.sort_unstable();
        let day = |text: &str| {
            (chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
                - chrono::DateTime::UNIX_EPOCH.date_naive())
            .num_days() as i32
        };
        assert_eq!(
            partitions,
            vec![(1, day("2026-10-10")), (2, day("2026-10-11"))]
        );

        // Rebuilding covered partitions or selecting no data must not commit.
        let before = table_files(tmp.path());
        exec(&sql_context, &selected_call).await;
        exec(
            &sql_context,
            &format!("{call}, partitions => 'dt=2026-10-09')"),
        )
        .await;
        assert_eq!(table_files(tmp.path()), before, "{index_type}");

        exec(
            &sql_context,
            &format!("{call}, partitions => 'dt=__DEFAULT_PARTITION__')"),
        )
        .await;
        let with_null = global_index_entries(&table).await;
        assert_eq!(with_null.len(), 3);
        assert!(with_null.values().any(|entry| {
            let row = paimon::spec::BinaryRow::from_serialized_bytes(&entry.partition).unwrap();
            row.get_int(0).unwrap() == 1 && row.is_null_at(1)
        }));

        // Omitting the filter fills remaining partitions and preserves existing files.
        exec(&sql_context, &format!("{call})")).await;
        let all = global_index_entries(&table).await;
        assert_eq!(all.len(), 6);
        for (file, entry) in with_null {
            assert_eq!(all.get(&file), Some(&entry));
        }
    }
}

#[tokio::test]
async fn test_create_global_index_partitions_reject_invalid_filters_without_writes() {
    let (tmp, sql_context, _) =
        setup_partitioned_global_index_table("create_invalid_partitions", false).await;
    let before = table_files(tmp.path());
    for (argument, message) in [
        ("'dt'", "Expected key=value"),
        ("'id=1'", "not a partition column"),
        ("'dt=2026-02-30'", "Invalid partitions value"),
        ("'hr=1,hr=2'", "Duplicate partition column"),
        ("'dt='", "Empty partitions value"),
        ("NULL", "NULL"),
    ] {
        assert_sql_error(
            &sql_context,
            &format!(
                "CALL sys.create_global_index(table => 'test_db.create_invalid_partitions', \
                 index_column => 'id', partitions => {argument})"
            ),
            message,
        )
        .await;
        assert_eq!(table_files(tmp.path()), before, "{argument}");
    }
    let (tmp, sql_context) = setup_btree_global_index_table("create_unpartitioned").await;
    let before = table_files(tmp.path());
    assert_sql_error(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.create_unpartitioned', \
         index_column => 'id', partitions => 'dt=2026-10-10')",
        "unpartitioned table",
    )
    .await;
    assert_eq!(table_files(tmp.path()), before);
}

#[tokio::test]
async fn test_drop_global_index_partitions_preserve_other_partitions_and_definitions() {
    let day = |text: &str| {
        (chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
            - chrono::DateTime::UNIX_EPOCH.date_naive())
        .num_days() as i32
    };
    let d10 = Some(day("2026-10-10"));
    let d11 = Some(day("2026-10-11"));
    for (case, columns, partitions, selected) in [
        (
            "dates",
            "id",
            "dt=2026-10-10;dt=2026-10-11",
            vec![(1, d10), (2, d10), (1, d11), (2, d11)],
        ),
        (
            "pairs",
            "id",
            " dt = 2026-10-10, hr = 01 ; hr=2,dt=2026-10-11 ",
            vec![(1, d10), (2, d11)],
        ),
        (
            "composite",
            "id,name",
            "dt=2026-10-10,hr=1;dt=2026-10-11,hr=2",
            vec![(1, d10), (2, d11)],
        ),
        ("null", "id", "dt=__DEFAULT_PARTITION__", vec![(1, None)]),
    ] {
        let name = format!("drop_partitions_{case}");
        let (tmp, sql_context, table) = setup_partitioned_global_index_table(&name, true).await;
        let before = table_files(tmp.path());
        let entries = global_index_entries(&table).await;
        let id = table
            .schema()
            .fields()
            .iter()
            .find(|field| field.name() == "id")
            .unwrap()
            .id();
        let name_id = table
            .schema()
            .fields()
            .iter()
            .find(|field| field.name() == "name")
            .unwrap()
            .id();
        let extra_ids = if columns == "id" {
            vec![]
        } else {
            vec![name_id]
        };
        let mut expected = entries.clone();
        expected.retain(|_, entry| {
            let row = paimon::spec::BinaryRow::from_serialized_bytes(&entry.partition).unwrap();
            let partition = (
                row.get_int(0).unwrap(),
                if row.is_null_at(1) {
                    None
                } else {
                    Some(row.get_int(1).unwrap())
                },
            );
            let target = entry.index_file.index_type == "btree"
                && entry
                    .index_file
                    .global_index_meta
                    .as_ref()
                    .is_some_and(|meta| {
                        meta.index_field_id == id
                            && meta.extra_field_ids.as_deref().unwrap_or_default() == extra_ids
                    })
                && selected.contains(&partition);
            !target
        });
        let matched = entries.len() - expected.len();
        assert_eq!(matched, selected.len(), "{case}");
        let snapshot_id = table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap()
            .id();
        let call = format!(
            "CALL sys.drop_global_index(table => 'test_db.{name}', index_column => '{columns}', \
             partitions => '{partitions}'"
        );
        let result = sql_context
            .sql(&format!("{call}, dry_run => true)"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            string_value(result[0].column(0).as_ref(), 0),
            format!("Would drop {matched} global index file(s)")
        );
        assert_eq!(table_files(tmp.path()), before, "{case}");
        exec(&sql_context, &format!("{call})")).await;
        assert_eq!(global_index_entries(&table).await, expected, "{case}");
        assert_eq!(
            table
                .snapshot_manager()
                .get_latest_snapshot()
                .await
                .unwrap()
                .unwrap()
                .id(),
            snapshot_id + 1
        );
    }
}

#[tokio::test]
async fn test_drop_global_index_partitions_no_match_does_not_commit() {
    for populated in [false, true] {
        let (tmp, sql_context, _) =
            setup_partitioned_global_index_table("drop_partitions_empty", populated).await;
        let before = table_files(tmp.path());
        for dry_run in [true, false] {
            let result = sql_context.sql(&format!(
                "CALL sys.drop_global_index(table => 'test_db.drop_partitions_empty', index_column => 'id', \
                 partitions => 'dt=2026-10-09', dry_run => {dry_run})"
            )).await.unwrap().collect().await.unwrap();
            assert_eq!(
                string_value(result[0].column(0).as_ref(), 0),
                if dry_run {
                    "Would drop 0 global index file(s)"
                } else {
                    "OK"
                }
            );
            assert_eq!(table_files(tmp.path()), before);
        }
    }
}

#[tokio::test]
async fn test_drop_global_index_partitions_string_keys_and_custom_null_name() {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.drop_string_partitions (id INT, dt VARCHAR(20)) \
         PARTITIONED BY (dt) WITH ('row-tracking.enabled'='true', 'data-evolution.enabled'='true', \
         'global-index.enabled'='true', 'partition.default-name'='NULL_PART')",
    )
    .await;
    exec(&sql_context,
        "INSERT INTO paimon.test_db.drop_string_partitions (id, dt) VALUES \
         (1, '2026-10-10'), (2, '2026-10-11'), (3, '2026-10-12'), (4, 'a=b'), (5, NULL), (6, 'NULL')"
    ).await;
    exec(&sql_context,
        "CALL sys.create_global_index(table => 'test_db.drop_string_partitions', index_column => 'id')"
    ).await;
    let table = catalog
        .get_table(&Identifier::new("test_db", "drop_string_partitions"))
        .await
        .unwrap();
    let mut expected = global_index_entries(&table).await;
    assert_eq!(expected.len(), 6);
    for (partitions, selected, matched) in [
        (
            "dt=2026-10-10;dt=2026-10-11",
            vec![Some("2026-10-10"), Some("2026-10-11")],
            2,
        ),
        ("dt=a=b", vec![Some("a=b")], 1),
        ("dt=NULL_PART", vec![None], 1),
    ] {
        let before = table_files(tmp.path());
        let call = format!(
            "CALL sys.drop_global_index(table => 'test_db.drop_string_partitions', \
             index_column => 'id', partitions => '{partitions}'"
        );
        let result = sql_context
            .sql(&format!("{call}, dry_run => true)"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            string_value(result[0].column(0).as_ref(), 0),
            format!("Would drop {matched} global index file(s)")
        );
        assert_eq!(table_files(tmp.path()), before);
        exec(&sql_context, &format!("{call})")).await;
        expected.retain(|_, entry| {
            let row = paimon::spec::BinaryRow::from_serialized_bytes(&entry.partition).unwrap();
            let dt = if row.is_null_at(0) {
                None
            } else {
                Some(row.get_string(0).unwrap())
            };
            !selected.contains(&dt)
        });
        assert_eq!(global_index_entries(&table).await, expected);
    }
}

#[tokio::test]
async fn test_drop_global_index_floating_partition_identity() {
    for sql_type in ["FLOAT", "DOUBLE"] {
        assert_floating_partition_drops(sql_type, &["-0.0", "NaN", "0.0", "1.5"]).await;
    }
}

#[tokio::test]
async fn test_drop_global_index_float_generated_partition_names() {
    assert_floating_partition_drops("FLOAT", &["147318.12", "-2096723.2", "1.4E-45"]).await;
}

async fn assert_floating_partition_drops(sql_type: &str, values: &[&str]) {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        &format!(
            "CREATE TABLE paimon.test_db.drop_float_partitions (id INT, f {sql_type}) \
         PARTITIONED BY (f) WITH ('row-tracking.enabled'='true', 'data-evolution.enabled'='true', \
         'global-index.enabled'='true')"
        ),
    )
    .await;
    let rows = values
        .iter()
        .enumerate()
        .map(|(i, value)| format!("({}, CAST('{value}' AS {sql_type}))", i + 1))
        .collect::<Vec<_>>()
        .join(", ");
    exec(
        &sql_context,
        &format!("INSERT INTO paimon.test_db.drop_float_partitions (id, f) VALUES {rows}"),
    )
    .await;
    exec(&sql_context,
        "CALL sys.create_global_index(table => 'test_db.drop_float_partitions', index_column => 'id')"
    ).await;
    let table = catalog
        .get_table(&Identifier::new("test_db", "drop_float_partitions"))
        .await
        .unwrap();
    let directory_names = std::fs::read_dir(table.location().strip_prefix("file://").unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("f="))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        directory_names,
        values.iter().map(|value| format!("f={value}")).collect()
    );
    let mut expected = global_index_entries(&table).await;
    assert_eq!(expected.len(), values.len());
    if sql_type == "FLOAT" {
        let before = table_files(tmp.path());
        for partitions in ["f=1e100", "f=1e-100", "f=1.234567891", "f=-0.0;f=bad"] {
            for dry_run in [true, false] {
                assert_sql_error(
                    &sql_context,
                    &format!(
                        "CALL sys.drop_global_index(table => 'test_db.drop_float_partitions', \
                     index_column => 'id', partitions => '{partitions}', dry_run => {dry_run})"
                    ),
                    "Invalid partitions value",
                )
                .await;
                assert_eq!(table_files(tmp.path()), before);
            }
        }
    }
    for value in values {
        // Use the directory name produced by the writer as the procedure parameter.
        let partition_name = directory_names.get(&format!("f={value}")).unwrap();
        let selected = if sql_type == "FLOAT" {
            f64::from(value.parse::<f32>().unwrap())
        } else {
            value.parse::<f64>().unwrap()
        };
        let before = table_files(tmp.path());
        let snapshot_id = table
            .snapshot_manager()
            .get_latest_snapshot_id()
            .await
            .unwrap()
            .unwrap();
        let call = format!(
            "CALL sys.drop_global_index(table => 'test_db.drop_float_partitions', \
             index_column => 'id', partitions => '{partition_name}'"
        );
        let result = sql_context
            .sql(&format!("{call}, dry_run => true)"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            string_value(result[0].column(0).as_ref(), 0),
            "Would drop 1 global index file(s)",
            "{sql_type}: {partition_name}"
        );
        assert_eq!(table_files(tmp.path()), before);
        exec(&sql_context, &format!("{call})")).await;
        let previous_len = expected.len();
        expected.retain(|_, entry| {
            let row = paimon::spec::BinaryRow::from_serialized_bytes(&entry.partition).unwrap();
            let actual = if sql_type == "FLOAT" {
                f64::from(row.get_float(0).unwrap())
            } else {
                row.get_double(0).unwrap()
            };
            !(actual.to_bits() == selected.to_bits() || (actual.is_nan() && selected.is_nan()))
        });
        assert_eq!(expected.len(), previous_len - 1);
        assert_eq!(
            global_index_entries(&table).await,
            expected,
            "{sql_type}: {partition_name}"
        );
        assert_eq!(
            table
                .snapshot_manager()
                .get_latest_snapshot_id()
                .await
                .unwrap(),
            Some(snapshot_id + 1)
        );
    }
}

#[tokio::test]
async fn test_drop_global_index_native_timestamp_partition_identity() {
    use paimon::spec::{DataType, Datum, IntType, LocalZonedTimestampType, Schema, TimestampType};

    for precision in [1, 2, 4, 5, 7, 8] {
        for zoned in [false, true] {
            let (tmp, catalog) = create_test_env();
            let sql_context = create_sql_context(catalog.clone()).await;
            exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
            let data_type = if zoned {
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(precision).unwrap())
            } else {
                DataType::Timestamp(TimestampType::new(precision).unwrap())
            };
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("other", DataType::Int(IntType::new()))
                .column("ts", data_type.clone())
                .partition_keys(["ts"])
                .options([
                    ("row-tracking.enabled".into(), "true".into()),
                    ("data-evolution.enabled".into(), "true".into()),
                    ("global-index.enabled".into(), "true".into()),
                    ("partition.legacy-name".into(), "false".into()),
                ])
                .build()
                .unwrap();
            let identifier = Identifier::new("test_db", "drop_native_timestamp");
            catalog
                .create_table(&identifier, schema, false)
                .await
                .unwrap();
            let (first, selected, millis, nanos) = match precision {
                1 | 2 => ("100", "199", 199, 0),
                4 | 5 => ("123400", "123499", 123, 499_000),
                _ => ("123456700", "123456799", 123, 456_799),
            };
            exec(
                &sql_context,
                &format!(
                    "INSERT INTO paimon.test_db.drop_native_timestamp (id, other, ts) VALUES \
                 (1, 10, TIMESTAMP '1970-01-01 00:00:00.{first}Z'), \
                 (2, 20, TIMESTAMP '1970-01-01 00:00:00.{selected}Z')"
                ),
            )
            .await;
            for (column, index_type) in [("id", "btree"), ("other", "btree"), ("id", "bitmap")] {
                exec(
                    &sql_context,
                    &format!(
                        "CALL sys.create_global_index(table => 'test_db.drop_native_timestamp', \
                     index_column => '{column}', index_type => '{index_type}')"
                    ),
                )
                .await;
            }
            let table = catalog.get_table(&identifier).await.unwrap();
            assert_eq!(table.schema().partition_fields()[0].data_type(), &data_type);
            assert_eq!(
                row_count(
                    &sql_context,
                    &format!(
                        "SELECT * FROM paimon.test_db.`drop_native_timestamp$partitions` \
                 WHERE partition LIKE 'ts=%.{selected}'"
                    )
                )
                .await,
                1
            );
            let selected_datum = if zoned {
                Datum::LocalZonedTimestamp { millis, nanos }
            } else {
                Datum::Timestamp { millis, nanos }
            };
            let mut expected = global_index_entries(&table).await;
            assert_eq!(expected.len(), 6);
            expected.retain(|_, entry| {
                let row = paimon::spec::BinaryRow::from_serialized_bytes(&entry.partition).unwrap();
                !(entry.index_file.index_type == "btree"
                    && entry
                        .index_file
                        .global_index_meta
                        .as_ref()
                        .unwrap()
                        .index_field_id
                        == 0
                    && row.get_datum(0, &data_type).unwrap().as_ref() == Some(&selected_datum))
            });
            assert_eq!(expected.len(), 5);
            let before = table_files(tmp.path());
            let snapshot_id = table
                .snapshot_manager()
                .get_latest_snapshot_id()
                .await
                .unwrap()
                .unwrap();
            let suffix = if zoned { "Z" } else { "" };
            let absent = format!("{}8", &selected[..selected.len() - 1]);
            let no_match = format!(
                "CALL sys.drop_global_index(table => 'test_db.drop_native_timestamp', \
                 index_column => 'id', partitions => 'ts=1970-01-01T00:00:00.{absent}{suffix}'"
            );
            let batches = sql_context
                .sql(&format!("{no_match}, dry_run => true)"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(
                string_value(batches[0].column(0).as_ref(), 0),
                "Would drop 0 global index file(s)"
            );
            exec(&sql_context, &format!("{no_match})")).await;
            assert_eq!(table_files(tmp.path()), before);
            for dry_run in [true, false] {
                assert_sql_error(&sql_context, &format!(
                    "CALL sys.drop_global_index(table => 'test_db.drop_native_timestamp', \
                     index_column => 'id', partitions => 'ts=1970-01-01T00:00:00.{selected}{suffix};\
                     ts=1970-01-01T00:00:00.1234567891{suffix}', dry_run => {dry_run})"
                ), "Invalid partitions value").await;
                assert_eq!(table_files(tmp.path()), before);
            }
            let call = format!(
                "CALL sys.drop_global_index(table => 'test_db.drop_native_timestamp', \
                 index_column => 'id', partitions => 'ts=1970-01-01T00:00:00.{selected}{suffix}'"
            );
            let batches = sql_context
                .sql(&format!("{call}, dry_run => true)"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(
                string_value(batches[0].column(0).as_ref(), 0),
                "Would drop 1 global index file(s)"
            );
            assert_eq!(table_files(tmp.path()), before);
            exec(&sql_context, &format!("{call})")).await;
            assert_eq!(
                global_index_entries(&table).await,
                expected,
                "{data_type:?}"
            );
            assert_eq!(
                table
                    .snapshot_manager()
                    .get_latest_snapshot_id()
                    .await
                    .unwrap(),
                Some(snapshot_id + 1)
            );
            assert_eq!(
                row_count(
                    &sql_context,
                    "SELECT * FROM paimon.test_db.drop_native_timestamp"
                )
                .await,
                2
            );
        }
    }
}

#[tokio::test]
async fn test_drop_global_index_ltz_partitions_use_display_timezone() {
    const CHILD: &str = "PAIMON_DROP_LTZ_PARTITIONS_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Local timezone is process-global; isolate it from parallel SQL tests.
        for timezone in ["Asia/Shanghai", "America/New_York", "Africa/Monrovia"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "test_drop_global_index_ltz_partitions_use_display_timezone",
                ])
                .env("TZ", timezone)
                .env(CHILD, timezone)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{timezone}:\n{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    }
    let timezone = std::env::var(CHILD).unwrap();
    if timezone == "Asia/Shanghai" {
        let instants = ["1970-01-01 00:00:00+00:00", "1970-01-01 08:00:00+00:00"];
        for (legacy, input, selected) in [
            (false, "1970-01-01 08:00:00.000", 0),
            (false, "1970-01-01T08:00:00.000+08:00", 0),
            (false, "1970-01-01T08:00:00.000Z", 28_800_000),
            (false, "0", 0),
            (true, "1970-01-01T00:00", 0),
        ] {
            assert_timestamp_partition_drop(
                "TIMESTAMP(3) WITH TIME ZONE",
                legacy,
                instants,
                input,
                (selected, 0),
            )
            .await;
        }
        assert_timestamp_partition_drop(
            "TIMESTAMP(3)",
            false,
            instants,
            "1970-01-01 00:00:00.000",
            (0, 0),
        )
        .await;
        assert_timestamp_partition_drop("TIMESTAMP(3)", true, instants, "1970-01-01T00:00", (0, 0))
            .await;
        for (sql_type, input, expected_nanos) in [
            (
                "TIMESTAMP(6) WITH TIME ZONE",
                "1970-01-01 08:00:00.123456",
                456_000,
            ),
            (
                "TIMESTAMP(9) WITH TIME ZONE",
                "1970-01-01 08:00:00.123456789",
                456_789,
            ),
        ] {
            assert_timestamp_partition_drop(
                sql_type,
                false,
                [
                    "1970-01-01 00:00:00.123456789+00:00",
                    "1970-01-01 08:00:00.123456789+00:00",
                ],
                input,
                (123, expected_nanos),
            )
            .await;
        }
    } else if timezone == "America/New_York" {
        // Summer offset is -04:00, not the timezone's winter offset of -05:00.
        assert_timestamp_partition_drop(
            "TIMESTAMP(3) WITH TIME ZONE",
            false,
            ["2024-07-01 16:00:00+00:00", "2024-07-01 17:00:00+00:00"],
            "2024-07-01 12:00:00.000",
            (1_719_849_600_000, 0),
        )
        .await;
        assert_timestamp_partition_drop(
            "TIMESTAMP(3) WITH TIME ZONE",
            false,
            ["2024-11-03 05:30:00+00:00", "2024-11-03 06:30:00+00:00"],
            "2024-11-03T01:30:00-04:00",
            (1_730_611_800_000, 0),
        )
        .await;
    } else {
        // Monrovia's historical offset of -00:44:30 must not shift the instant by 30 seconds.
        for input in ["1970-12-31 23:15:30.000", "1971-01-01T00:00:00Z"] {
            assert_timestamp_partition_drop(
                "TIMESTAMP(3) WITH TIME ZONE",
                false,
                ["1971-01-01 00:00:00+00:00", "1971-01-01 00:00:30+00:00"],
                input,
                (31_536_000_000, 0),
            )
            .await;
        }
    }
}

async fn assert_timestamp_partition_drop(
    sql_type: &str,
    legacy: bool,
    instants: [&str; 2],
    input: &str,
    selected: (i64, i32),
) {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        &format!(
            "CREATE TABLE paimon.test_db.drop_ltz_partitions (id INT, name STRING, ts {sql_type}) \
         PARTITIONED BY (ts) WITH ('row-tracking.enabled'='true', 'data-evolution.enabled'='true', \
         'global-index.enabled'='true', 'partition.legacy-name'='{legacy}')"
        ),
    )
    .await;
    exec(
        &sql_context,
        &format!(
            "INSERT INTO paimon.test_db.drop_ltz_partitions (id, name, ts) VALUES \
         (1, 'a', TIMESTAMP '{}'), (2, 'b', TIMESTAMP '{}')",
            instants[0], instants[1]
        ),
    )
    .await;
    for (column, index_type) in [("id", "btree"), ("name", "btree"), ("id", "bitmap")] {
        exec(
            &sql_context,
            &format!(
                "CALL sys.create_global_index(table => 'test_db.drop_ltz_partitions', \
             index_column => '{column}', index_type => '{index_type}')"
            ),
        )
        .await;
    }
    let table = catalog
        .get_table(&Identifier::new("test_db", "drop_ltz_partitions"))
        .await
        .unwrap();
    let partition_type = table.schema().partition_fields()[0].data_type().clone();
    let selected_datum = match partition_type {
        paimon::spec::DataType::Timestamp(_) => paimon::spec::Datum::Timestamp {
            millis: selected.0,
            nanos: selected.1,
        },
        paimon::spec::DataType::LocalZonedTimestamp(_) => {
            paimon::spec::Datum::LocalZonedTimestamp {
                millis: selected.0,
                nanos: selected.1,
            }
        }
        other => panic!("Unexpected partition type: {other:?}"),
    };
    let mut expected = global_index_entries(&table).await;
    assert_eq!(expected.len(), 6);
    if input.contains(' ') || legacy {
        assert_eq!(row_count(&sql_context, &format!(
            "SELECT * FROM paimon.test_db.`drop_ltz_partitions$partitions` WHERE partition = 'ts={input}'"
        )).await, 1);
    }
    expected.retain(|_, entry| {
        let row = paimon::spec::BinaryRow::from_serialized_bytes(&entry.partition).unwrap();
        !(entry.index_file.index_type == "btree"
            && entry
                .index_file
                .global_index_meta
                .as_ref()
                .unwrap()
                .index_field_id
                == 0
            && row.get_datum(0, &partition_type).unwrap().as_ref() == Some(&selected_datum))
    });
    assert_eq!(expected.len(), 5);
    let before = table_files(tmp.path());
    let snapshot_id = table
        .snapshot_manager()
        .get_latest_snapshot_id()
        .await
        .unwrap()
        .unwrap();
    if std::env::var("TZ").unwrap() == "America/New_York" {
        for invalid in [
            "2024-03-10 02:30:00",
            "2024-11-03 01:30:00",
            "not-a-timestamp",
        ] {
            for dry_run in [true, false] {
                assert_sql_error(&sql_context, &format!(
                    "CALL sys.drop_global_index(table => 'test_db.drop_ltz_partitions', index_column => 'id', \
                     partitions => 'ts={input};ts={invalid}', dry_run => {dry_run})"
                ), "Invalid partitions value").await;
                assert_eq!(table_files(tmp.path()), before);
            }
        }
    }
    let call = format!(
        "CALL sys.drop_global_index(table => 'test_db.drop_ltz_partitions', index_column => 'id', partitions => 'ts={input}'"
    );
    let result = sql_context
        .sql(&format!("{call}, dry_run => true)"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        string_value(result[0].column(0).as_ref(), 0),
        "Would drop 1 global index file(s)"
    );
    assert_eq!(table_files(tmp.path()), before);
    exec(&sql_context, &format!("{call})")).await;
    assert_eq!(
        global_index_entries(&table).await,
        expected,
        "{sql_type}, legacy={legacy}, {input}"
    );
    assert_eq!(
        table
            .snapshot_manager()
            .get_latest_snapshot_id()
            .await
            .unwrap(),
        Some(snapshot_id + 1)
    );
    assert_eq!(
        row_count(
            &sql_context,
            "SELECT * FROM paimon.test_db.drop_ltz_partitions"
        )
        .await,
        2
    );
}

#[tokio::test]
async fn test_drop_global_index_partitions_timestamp_and_decimal_are_exact() {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(&sql_context,
        "CREATE TABLE paimon.test_db.drop_typed_partitions (id INT, ts TIMESTAMP(3), price DECIMAL(10,2)) \
         PARTITIONED BY (ts, price) WITH ('row-tracking.enabled'='true', 'data-evolution.enabled'='true', \
         'global-index.enabled'='true')"
    ).await;
    exec(&sql_context,
        "INSERT INTO paimon.test_db.drop_typed_partitions (id, ts, price) VALUES \
         (1, TIMESTAMP '2026-10-10 12:00:00.199', 1.24), (2, TIMESTAMP '2026-10-10 12:00:00.199', 1.23), \
         (3, TIMESTAMP '2026-10-10 12:00:00.2', 1.24)"
    ).await;
    exec(&sql_context,
        "CALL sys.create_global_index(table => 'test_db.drop_typed_partitions', index_column => 'id')"
    ).await;
    let table = catalog
        .get_table(&Identifier::new("test_db", "drop_typed_partitions"))
        .await
        .unwrap();
    let before = table_files(tmp.path());
    let mut expected = global_index_entries(&table).await;
    assert_eq!(expected.len(), 3);
    let millis =
        chrono::NaiveDateTime::parse_from_str("2026-10-10 12:00:00.199", "%Y-%m-%d %H:%M:%S%.f")
            .unwrap()
            .and_utc()
            .timestamp_millis();
    expected.retain(|_, entry| {
        let row = paimon::spec::BinaryRow::from_serialized_bytes(&entry.partition).unwrap();
        !(row.get_long(0).unwrap() == millis && row.get_long(1).unwrap() == 124)
    });
    assert_eq!(expected.len(), 2);
    let no_match = "CALL sys.drop_global_index(table => 'test_db.drop_typed_partitions', index_column => 'id', \
                partitions => 'ts=2026-10-10 12:00:00.1999,price=1.235'";
    let result = sql_context
        .sql(&format!("{no_match}, dry_run => true)"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        string_value(result[0].column(0).as_ref(), 0),
        "Would drop 0 global index file(s)"
    );
    exec(&sql_context, &format!("{no_match})")).await;
    assert_eq!(table_files(tmp.path()), before);
    let call = "CALL sys.drop_global_index(table => 'test_db.drop_typed_partitions', index_column => 'id', \
                partitions => 'ts=2026-10-10 12:00:00.199,price=1.235'";
    let result = sql_context
        .sql(&format!("{call}, dry_run => true)"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        string_value(result[0].column(0).as_ref(), 0),
        "Would drop 1 global index file(s)"
    );
    assert_eq!(table_files(tmp.path()), before);
    exec(&sql_context, &format!("{call})")).await;
    assert_eq!(global_index_entries(&table).await, expected);
}

#[tokio::test]
async fn test_drop_global_index_partitions_invalid_parameters_never_commit() {
    for populated in [false, true] {
        let (tmp, sql_context, _) =
            setup_partitioned_global_index_table("drop_partitions_invalid", populated).await;
        let before = table_files(tmp.path());
        for partitions in [
            "",
            " ",
            ";",
            "dt",
            "dt=",
            "=2026-10-10",
            "missing=x",
            "id=1",
            "dt=not-a-date",
            "dt=2026-02-30",
            "hr=not-an-int",
            "hr=1.5",
            "hr=2147483648",
            "dt=2026-10-10;",
            ";dt=2026-10-10",
            "dt=2026-10-10;;dt=2026-10-11",
            "dt=2026-10-10,",
            ",dt=2026-10-10",
            "dt=2026-10-10,,hr=1",
            "dt=2026-10-10,dt=2026-10-11",
            "dt=2026-10-10;missing=x",
            "dt=2026-10-10;hr=bad",
        ] {
            for dry_run in [true, false] {
                assert_sql_error(&sql_context, &format!(
                    "CALL sys.drop_global_index(table => 'test_db.drop_partitions_invalid', index_column => 'id', \
                     partitions => '{partitions}', dry_run => {dry_run})"
                ), "partition").await;
                assert_eq!(
                    table_files(tmp.path()),
                    before,
                    "{partitions:?}, dry_run={dry_run}"
                );
            }
        }
    }
}

#[tokio::test]
async fn test_drop_global_index_removes_btree_and_reads_fallback() {
    let (_tmp, sql_context) = setup_btree_global_index_table("btree_drop").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.btree_drop (id, name) VALUES (1, 'alice'), (2, 'bob')",
    )
    .await;
    exec(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.btree_drop', index_column => 'id')",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.btree_drop (id, name) VALUES (3, 'carol')",
    )
    .await;

    exec(
        &sql_context,
        "SET 'paimon.global-index.search-mode' = 'fast'",
    )
    .await;
    let fast_rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.btree_drop WHERE id >= 2",
    )
    .await;
    assert_eq!(fast_rows, vec![(2, "bob".to_string())]);

    exec(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.btree_drop', index_column => 'id', index_type => 'btree')",
    )
    .await;

    let index_count = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`btree_drop$table_indexes` \
         WHERE index_type = 'btree' AND index_field_name = 'id'",
    )
    .await;
    assert_eq!(index_count, 0);

    let rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.btree_drop WHERE id >= 2",
    )
    .await;
    assert_eq!(rows, vec![(2, "bob".to_string()), (3, "carol".to_string())]);
}

#[tokio::test]
async fn test_drop_global_index_removes_bitmap() {
    let (_tmp, sql_context) = setup_btree_global_index_table("bitmap_drop").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.bitmap_drop (id, name) VALUES (1, 'alice'), (2, 'bob')",
    )
    .await;
    exec(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.bitmap_drop', index_column => 'name', index_type => 'bitmap')",
    )
    .await;

    exec(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.bitmap_drop', index_column => 'name', index_type => 'bitmap')",
    )
    .await;

    let index_count = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`bitmap_drop$table_indexes` \
         WHERE index_type = 'bitmap' AND index_field_name = 'name'",
    )
    .await;
    assert_eq!(index_count, 0);
}

#[tokio::test]
async fn test_drop_global_index_requires_index_column() {
    let (_tmp, sql_context) = setup_btree_global_index_table("btree_drop_missing_col").await;

    assert_sql_error(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.btree_drop_missing_col')",
        "Missing required argument: 'index_column'",
    )
    .await;
}

#[tokio::test]
async fn test_drop_global_index_rejects_unsupported_index_type() {
    let (_tmp, sql_context) = setup_btree_global_index_table("global_index_drop_bad_type").await;

    assert_sql_error(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.global_index_drop_bad_type', index_column => 'id', index_type => 'hash')",
        "unsupported global index type",
    )
    .await;
}

#[tokio::test]
async fn test_drop_global_index_accepts_diskann_type() {
    let (_tmp, sql_context) = setup_btree_global_index_table("diskann_drop_accepted").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.diskann_drop_accepted (id, name) VALUES (1, 'alice')",
    )
    .await;

    // No diskann index exists; the call must be accepted and succeed (no-match Ok),
    // NOT rejected as an unsupported type.
    exec(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.diskann_drop_accepted', index_column => 'id', index_type => 'diskann')",
    )
    .await;
}

#[tokio::test]
async fn test_drop_global_index_accepts_vindex_type() {
    let (_tmp, sql_context) = setup_btree_global_index_table("vindex_drop_accepted").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.vindex_drop_accepted (id, name) VALUES (1, 'alice')",
    )
    .await;

    exec(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.vindex_drop_accepted', index_column => 'id', index_type => 'ivf-pq')",
    )
    .await;
}

#[tokio::test]
async fn test_drop_global_index_without_match_succeeds() {
    let (_tmp, sql_context) = setup_btree_global_index_table("btree_drop_no_match").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.btree_drop_no_match (id, name) VALUES (1, 'alice')",
    )
    .await;

    exec(
        &sql_context,
        "CALL sys.drop_global_index(table => 'test_db.btree_drop_no_match', index_column => 'id')",
    )
    .await;

    let rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.btree_drop_no_match WHERE id = 1",
    )
    .await;
    assert_eq!(rows, vec![(1, "alice".to_string())]);
}

#[tokio::test]
async fn test_create_global_index_fast_full_detail_after_append() {
    let (_tmp, sql_context) = setup_btree_global_index_table("btree_coverage").await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.btree_coverage (id, name) VALUES (1, 'alice'), (2, 'bob')",
    )
    .await;
    exec(
        &sql_context,
        "CALL sys.create_global_index(table => 'test_db.btree_coverage', index_column => 'id')",
    )
    .await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.btree_coverage (id, name) VALUES (3, 'carol')",
    )
    .await;

    let default_rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.btree_coverage WHERE id >= 2",
    )
    .await;
    assert_eq!(
        default_rows,
        vec![(2, "bob".to_string()), (3, "carol".to_string())]
    );

    exec(
        &sql_context,
        "SET 'paimon.global-index.search-mode' = 'fast'",
    )
    .await;
    let fast_rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.btree_coverage WHERE id >= 2",
    )
    .await;
    assert_eq!(fast_rows, vec![(2, "bob".to_string())]);

    exec(
        &sql_context,
        "SET 'paimon.global-index.search-mode' = 'full'",
    )
    .await;
    let full_rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.btree_coverage WHERE id >= 2",
    )
    .await;
    assert_eq!(
        full_rows,
        vec![(2, "bob".to_string()), (3, "carol".to_string())]
    );

    exec(
        &sql_context,
        "SET 'paimon.global-index.search-mode' = 'detail'",
    )
    .await;
    let detail_rows = collect_id_name(
        &sql_context,
        "SELECT id, name FROM paimon.test_db.btree_coverage WHERE id >= 2",
    )
    .await;
    assert_eq!(
        detail_rows,
        vec![(2, "bob".to_string()), (3, "carol".to_string())]
    );
}

#[tokio::test]
async fn test_create_tag_already_exists() {
    let (_tmp, sql_context) = setup_table_with_snapshots().await;

    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'v1')",
    )
    .await;

    let result = sql_context
        .sql("CALL sys.create_tag(table => 'test_db.t1', tag => 'v1')")
        .await;
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("already exists"));
}

#[tokio::test]
async fn test_delete_tag() {
    let (_tmp, sql_context) = setup_table_with_snapshots().await;

    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'v1')",
    )
    .await;
    exec(
        &sql_context,
        "CALL sys.delete_tag(table => 'test_db.t1', tag => 'v1')",
    )
    .await;

    let count = row_count(
        &sql_context,
        "SELECT * FROM paimon.test_db.`t1$tags` WHERE tag_name = 'v1'",
    )
    .await;
    assert_eq!(count, 0);
}

#[tokio::test]
async fn test_delete_multiple_tags() {
    let (_tmp, sql_context) = setup_table_with_snapshots().await;

    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'v1')",
    )
    .await;
    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'v2', snapshot_id => '1')",
    )
    .await;

    exec(
        &sql_context,
        "CALL sys.delete_tag(table => 'test_db.t1', tag => ' v1, missing,,v2 ')",
    )
    .await;

    let count = row_count(&sql_context, "SELECT * FROM paimon.test_db.`t1$tags`").await;
    assert_eq!(count, 0);
}

#[tokio::test]
async fn test_rollback_to_snapshot() {
    let (_tmp, sql_context) = setup_table_with_snapshots().await;

    // We have 3 snapshots. Rollback to snapshot 1.
    exec(
        &sql_context,
        "CALL sys.rollback_to(table => 'test_db.t1', snapshot_id => '1')",
    )
    .await;

    // After rollback, only snapshot 1 data should be visible
    let count = row_count(&sql_context, "SELECT * FROM paimon.test_db.t1").await;
    assert_eq!(count, 1);
}

#[tokio::test]
async fn test_rollback_to_tag() {
    let (_tmp, sql_context) = setup_table_with_snapshots().await;

    // Create tag on snapshot 1
    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'v1', snapshot_id => '1')",
    )
    .await;

    // Rollback to tag
    exec(
        &sql_context,
        "CALL sys.rollback_to(table => 'test_db.t1', tag => 'v1')",
    )
    .await;

    let count = row_count(&sql_context, "SELECT * FROM paimon.test_db.t1").await;
    assert_eq!(count, 1);
}

#[tokio::test]
async fn test_rollback_removes_retained_changelogs_before_snapshot_id_reuse() {
    for sql in [
        "CALL sys.rollback_to(table => 'test_db.t1', tag => 'first')",
        "CALL sys.rollback(table => 'test_db.t1', tag => 'first')",
    ] {
        assert_rollback_with_retained_changelogs(sql, &[2]).await;
    }
}

#[tokio::test]
async fn test_rollback_to_timestamp_restores_tagged_snapshot_with_retained_changelogs() {
    let sql = format!(
        "CALL sys.rollback_to_timestamp(table => 'test_db.t1', timestamp => {})",
        SNAPSHOT_TIMES[0]
    );
    assert_rollback_with_retained_changelogs(&sql, &[1, 2]).await;
}

async fn assert_rollback_with_retained_changelogs(sql: &str, expired: &[i64]) {
    use futures::TryStreamExt;
    use paimon::table::{Plan, Table};

    async fn rows(table: &Table, plan: Plan) -> Vec<(i32, String)> {
        let batches: Vec<_> = table
            .new_read_builder()
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        common::collect_id_name_from_batches_in_order(&batches)
    }

    let (tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    exec(&ctx, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t1 (id INT, name STRING, PRIMARY KEY (id))
         WITH ('bucket' = '1', 'changelog-producer' = 'input')",
    )
    .await;
    for id in 1..=3 {
        exec(
            &ctx,
            &format!("INSERT INTO paimon.test_db.t1 VALUES ({id}, 'old')"),
        )
        .await;
    }
    set_snapshot_times(tmp.path());
    for (tag, id) in [("first", 1), ("last", 3)] {
        exec(
            &ctx,
            &format!(
                "CALL sys.create_tag(table => 'test_db.t1', tag => '{tag}', snapshot_id => {id})"
            ),
        )
        .await;
    }
    let identifier = Identifier::new("test_db", "t1");
    let table = catalog.get_table(&identifier).await.unwrap();
    let snapshots = table.snapshot_manager();
    let changelogs = table.changelog_manager();
    for &id in expired {
        let snapshot = snapshots.get_snapshot(id).await.unwrap();
        changelogs.commit(id, &snapshot).await.unwrap();
        snapshots.delete_snapshot(id).await.unwrap();
    }

    exec(&ctx, sql).await;
    let table = catalog.get_table(&identifier).await.unwrap();
    let snapshots = table.snapshot_manager();
    assert_eq!(snapshots.list_all_ids().await.unwrap(), vec![1], "{sql}");
    let latest = snapshots.get_latest_snapshot().await.unwrap().unwrap();
    assert_eq!(latest.id(), 1);
    assert_eq!(latest.time_millis(), SNAPSHOT_TIMES[0]);
    let changelogs = table.changelog_manager();
    assert!(!changelogs.exists(2).await.unwrap(), "{sql}");
    assert_eq!(changelogs.exists(1).await.unwrap(), expired.contains(&1));
    let tags = table.tag_manager();
    assert!(tags.tag_exists("first").await.unwrap());
    assert!(!tags.tag_exists("last").await.unwrap());
    assert_eq!(
        collect_id_name(&ctx, "SELECT id, name FROM paimon.test_db.t1").await,
        vec![(1, "old".into())]
    );

    let mut scan = table.new_stream_scan().unwrap();
    let full = scan.plan().await.unwrap().unwrap();
    assert_eq!(full.snapshot_id(), Some(1));
    assert!(!full.splits()[0].is_streaming());
    assert_eq!(rows(&table, full).await, vec![(1, "old".into())]);
    assert!(scan.plan().await.unwrap().is_none());
    assert_eq!(scan.checkpoint(), Some(2));

    exec(&ctx, "INSERT INTO paimon.test_db.t1 VALUES (4, 'new')").await;
    let next = scan.plan().await.unwrap().unwrap();
    assert_eq!(next.snapshot_id(), Some(2));
    assert_eq!(rows(&table, next).await, vec![(4, "new".into())]);
    assert_eq!(scan.checkpoint(), Some(3));
}

#[tokio::test]
async fn test_rollback_to_timestamp() {
    for (timestamp, expected_snapshot) in [
        (SNAPSHOT_TIMES[0], 1),
        (SNAPSHOT_TIMES[1] - 1, 1),
        (SNAPSHOT_TIMES[1], 2),
    ] {
        let (tmp, sql_context) = setup_table_with_snapshot_times().await;
        let root = tmp.path().join("test_db.db/t1");
        let changelog = root.join("changelog/changelog-3");
        std::fs::create_dir_all(root.join("changelog")).unwrap();
        std::fs::copy(root.join("snapshot/snapshot-3"), &changelog).unwrap();
        exec(
            &sql_context,
            &format!(
                "CALL sys.rollback_to_timestamp(table => 'test_db.t1', timestamp => '{timestamp}')"
            ),
        )
        .await;
        assert!(!changelog.exists());

        let rows = collect_id_name(&sql_context, "SELECT id, name FROM paimon.test_db.t1").await;
        let expected = [(1, "alice".to_string()), (2, "bob".to_string())];
        assert_eq!(rows, expected[..expected_snapshot], "timestamp {timestamp}");
        let snapshots = sql_context
            .sql("SELECT snapshot_id FROM paimon.test_db.`t1$snapshots` ORDER BY snapshot_id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids = snapshots
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, (1..=expected_snapshot as i64).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn test_rollback_to_timestamp_restores_expired_tagged_snapshot() {
    for timestamp in [SNAPSHOT_TIMES[0], SNAPSHOT_TIMES[1] - 1] {
        let (tmp, sql_context) = setup_table_with_snapshot_times().await;
        exec(
            &sql_context,
            "CALL sys.create_tag(table => 'test_db.t1', tag => 'v1', snapshot_id => 1)",
        )
        .await;
        exec(
            &sql_context,
            "CALL sys.create_tag(table => 'test_db.t1', tag => 'v3', snapshot_id => 3)",
        )
        .await;

        let snapshot_dir = tmp.path().join("test_db.db/t1/snapshot");
        std::fs::remove_file(snapshot_dir.join("snapshot-1")).unwrap();
        std::fs::write(snapshot_dir.join("EARLIEST"), "2").unwrap();
        assert!(!snapshot_dir.join("snapshot-1").exists());

        exec(
            &sql_context,
            &format!(
                "CALL sys.rollback_to_timestamp(table => 'test_db.t1', timestamp => '{timestamp}')"
            ),
        )
        .await;

        let restored_path = snapshot_dir.join("snapshot-1");
        assert!(restored_path.exists(), "timestamp {timestamp}");
        let restored: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&restored_path).unwrap()).unwrap();
        assert_eq!(restored, read_tag(tmp.path(), "v1"));
        assert!(!snapshot_dir.join("snapshot-2").exists());
        assert!(!snapshot_dir.join("snapshot-3").exists());
        assert_eq!(
            std::fs::read_to_string(snapshot_dir.join("EARLIEST"))
                .unwrap()
                .trim(),
            "1"
        );
        assert_eq!(
            std::fs::read_to_string(snapshot_dir.join("LATEST"))
                .unwrap()
                .trim(),
            "1"
        );

        let rows = collect_id_name(&sql_context, "SELECT id, name FROM paimon.test_db.t1").await;
        assert_eq!(
            rows,
            vec![(1, "alice".to_string())],
            "timestamp {timestamp}"
        );

        let snapshots = sql_context
            .sql("SELECT snapshot_id FROM paimon.test_db.`t1$snapshots` ORDER BY snapshot_id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids = snapshots
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![1], "timestamp {timestamp}");

        assert_eq!(
            row_count(
                &sql_context,
                "SELECT * FROM paimon.test_db.`t1$tags` WHERE tag_name = 'v1'",
            )
            .await,
            1
        );
        assert_eq!(
            row_count(
                &sql_context,
                "SELECT * FROM paimon.test_db.`t1$tags` WHERE tag_name = 'v3'",
            )
            .await,
            0
        );
    }
}

#[tokio::test]
async fn test_create_tag_from_timestamp() {
    let (tmp, sql_context) = setup_table_with_snapshot_times().await;
    for (tag, timestamp, expected_snapshot) in [
        ("before_first", SNAPSHOT_TIMES[0] - 1, 1),
        ("between", SNAPSHOT_TIMES[1] - 1, 2),
        ("exact", SNAPSHOT_TIMES[1], 2),
    ] {
        exec(
            &sql_context,
            &format!(
                "CALL sys.create_tag_from_timestamp(table => 'test_db.t1', tag => '{tag}', timestamp => '{timestamp}')"
            ),
        )
        .await;
        assert_eq!(read_tag(tmp.path(), tag)["id"], expected_snapshot);
        let batches = sql_context
            .sql(&format!(
                "SELECT snapshot_id FROM paimon.test_db.`t1$tags` WHERE tag_name = '{tag}'"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            expected_snapshot
        );
    }
}

#[tokio::test]
async fn test_create_tag_from_watermark_selects_first_live_snapshot() {
    for (watermark, expected_id) in [(500, 1), (1000, 1), (1500, 2), (2000, 2)] {
        let (tmp, sql_context) =
            setup_table_with_watermarks([Some(1000), Some(2000), Some(2000)]).await;
        let tag_name = format!("wm_{watermark}");
        exec(
            &sql_context,
            &format!(
                "CALL sys.create_tag_from_watermark(table => 'paimon.test_db.t1', \
                 tag => '{tag_name}', watermark => {watermark})"
            ),
        )
        .await;
        let tag = read_tag(tmp.path(), &tag_name);
        assert_eq!(tag["id"], expected_id);
        assert!(tag.get("tagTimeRetained").is_none());
        assert!(tag.get("tagCreateTime").is_none());
        assert_eq!(
            row_count(
                &sql_context,
                &format!("SELECT * FROM paimon.test_db.t1 VERSION AS OF '{tag_name}'"),
            )
            .await,
            expected_id as usize
        );
    }
}

#[tokio::test]
async fn test_create_tag_from_watermark_uses_retained_snapshots() {
    let (tmp, sql_context) =
        setup_table_with_watermarks([Some(1000), Some(2000), Some(3000)]).await;
    let snapshot_dir = tmp.path().join("test_db.db/t1/snapshot");
    // Tag names deliberately put the later snapshot first in Rust's tag listing.
    for (name, id) in [("z_earlier", 1), ("a_later", 2)] {
        exec(
            &sql_context,
            &format!(
                "CALL sys.create_tag(table => 'test_db.t1', tag => '{name}', snapshot_id => {id})"
            ),
        )
        .await;
        std::fs::remove_file(snapshot_dir.join(format!("snapshot-{id}"))).unwrap();
    }

    for (watermark, expected_id) in [(999, 1), (1000, 1), (1500, 2), (2000, 2), (2500, 3)] {
        let tag_name = format!("wm_{watermark}");
        exec(
            &sql_context,
            &format!(
                "CALL sys.create_tag_from_watermark(table => 'test_db.t1', \
                 tag => '{tag_name}', watermark => {watermark}, time_retained => '7d')"
            ),
        )
        .await;
        let tag = read_tag(tmp.path(), &tag_name);
        assert_eq!(tag["id"], expected_id);
        assert_eq!(
            tag["tagTimeRetained"].as_number().unwrap().to_string(),
            "604800.000000000"
        );
        assert_eq!(tag["tagCreateTime"].as_array().unwrap().len(), 7);
        assert_eq!(
            row_count(
                &sql_context,
                &format!("SELECT * FROM paimon.test_db.t1 VERSION AS OF '{tag_name}'"),
            )
            .await,
            expected_id as usize
        );
    }

    // All snapshot files can be gone while tag metadata still supplies a candidate.
    std::fs::remove_file(snapshot_dir.join("snapshot-3")).unwrap();
    exec(
        &sql_context,
        "CALL sys.create_tag_from_watermark(table => 'test_db.t1', tag => 'tags_only', watermark => 1500)",
    )
    .await;
    assert_eq!(read_tag(tmp.path(), "tags_only")["id"], 2);
}

#[tokio::test]
async fn test_create_tag_from_watermark_equal_watermarks_prefer_earlier_snapshot() {
    for (retained_id, expire_first) in [(1, true), (2, false)] {
        let (tmp, sql_context) =
            setup_table_with_watermarks([Some(1000), Some(1000), Some(2000)]).await;
        exec(
            &sql_context,
            &format!(
                "CALL sys.create_tag(table => 'test_db.t1', tag => 'keep', snapshot_id => {retained_id})"
            ),
        )
        .await;
        if expire_first {
            std::fs::remove_file(tmp.path().join("test_db.db/t1/snapshot/snapshot-1")).unwrap();
        }
        exec(
            &sql_context,
            "CALL sys.create_tag_from_watermark(table => 'test_db.t1', tag => 'equal', watermark => 1000)",
        )
        .await;
        assert_eq!(read_tag(tmp.path(), "equal")["id"], 1);
    }
}

#[tokio::test]
async fn test_create_tag_from_watermark_skips_missing_live_and_tag_watermarks() {
    let (tmp, sql_context) = setup_table_with_watermarks([None, Some(i64::MIN), Some(2000)]).await;
    for id in [1, 2] {
        exec(
            &sql_context,
            &format!(
                "CALL sys.create_tag(table => 'test_db.t1', tag => 'missing_{id}', snapshot_id => {id})"
            ),
        )
        .await;
    }
    exec(
        &sql_context,
        "CALL sys.create_tag_from_watermark(table => 'test_db.t1', tag => 'live', watermark => 0)",
    )
    .await;
    assert_eq!(read_tag(tmp.path(), "live")["id"], 3);
    for id in [1, 2] {
        std::fs::remove_file(
            tmp.path()
                .join(format!("test_db.db/t1/snapshot/snapshot-{id}")),
        )
        .unwrap();
    }
    for (index, watermark) in [i64::MIN, 0, 2000].into_iter().enumerate() {
        let name = format!("valid_{index}");
        exec(
            &sql_context,
            &format!(
                "CALL sys.create_tag_from_watermark(table => 'test_db.t1', tag => '{name}', watermark => {watermark})"
            ),
        )
        .await;
        assert_eq!(read_tag(tmp.path(), &name)["id"], 3);
    }
}

#[tokio::test]
async fn test_create_tag_from_watermark_without_candidate_does_not_write() {
    for (watermarks, target) in [
        ([None, None, None], 0),
        ([None, Some(i64::MIN), None], i64::MIN),
        ([Some(1000), Some(2000), Some(3000)], 3001),
    ] {
        let (tmp, sql_context) = setup_table_with_watermarks(watermarks).await;
        exec(
            &sql_context,
            "CALL sys.create_tag(table => 'test_db.t1', tag => 'keep', snapshot_id => 2)",
        )
        .await;
        let keep_path = tmp.path().join("test_db.db/t1/tag/tag-keep");
        let original = std::fs::read(&keep_path).unwrap();
        assert_sql_error(
            &sql_context,
            &format!(
                "CALL sys.create_tag_from_watermark(table => 'test_db.t1', tag => 'missing', watermark => {target})"
            ),
            &format!("No snapshot found with watermark >= {target}"),
        )
        .await;
        assert!(!tmp.path().join("test_db.db/t1/tag/tag-missing").exists());
        assert_eq!(std::fs::read(keep_path).unwrap(), original);
        assert_eq!(
            row_count(&sql_context, "SELECT * FROM paimon.test_db.`t1$tags`").await,
            1
        );
    }

    let (tmp, sql_context) = setup_sql_context().await;
    exec(&sql_context, "CREATE TABLE paimon.test_db.t1 (id INT)").await;
    assert_sql_error(
        &sql_context,
        "CALL sys.create_tag_from_watermark(table => 'test_db.t1', tag => 'empty', watermark => 0)",
        "No snapshot found with watermark >= 0",
    )
    .await;
    assert!(!tmp.path().join("test_db.db/t1/tag").exists());
}

#[tokio::test]
async fn test_create_tag_from_watermark_rejects_invalid_arguments_without_writes() {
    let (tmp, sql_context) =
        setup_table_with_watermarks([Some(1000), Some(2000), Some(3000)]).await;
    exec(
        &sql_context,
        "CALL sys.create_tag_from_watermark(table => 'test_db.t1', tag => 'keep', watermark => 1000)",
    )
    .await;
    let keep_path = tmp.path().join("test_db.db/t1/tag/tag-keep");
    let original = std::fs::read(&keep_path).unwrap();

    for (args, expected_error) in [
        ("tag => 'invalid', watermark => 1000", "Missing required argument: 'table'"),
        ("table => 'test_db.t1', watermark => 1000", "Missing required argument: 'tag'"),
        ("table => 'test_db.t1', tag => 'invalid'", "Missing required argument: 'watermark'"),
        ("table => 'test_db.t1', tag => 'invalid', watermark => 'abc'", "Invalid watermark"),
        ("table => 'test_db.t1', tag => 'invalid', watermark => 1.5", "Invalid watermark"),
        ("table => 'test_db.t1', tag => 'invalid', watermark => 9223372036854775808", "Invalid watermark"),
        ("table => 'test_db.t1', tag => 'invalid', watermark => -9223372036854775809", "Invalid watermark"),
        ("table => 'test_db.t1', tag => 'invalid', watermak => 1000", "Argument watermak is unknown"),
        ("table => 'test_db.t1', tag => 'invalid', watermark => 1000, time_retain => '1d'", "Argument time_retain is unknown"),
        ("table => 'test_db.t1', tag => 'invalid', watermark => 1000, watermark => 2000", "Procedure argument watermark is duplicated"),
        ("table => 'test_db.t1', tag => '', watermark => 1000", "Invalid tag name"),
        ("table => 'test_db.t1', tag => '../invalid', watermark => 1000", "Invalid tag name"),
        ("table => 'test_db.t1', tag => 'invalid', watermark => 1000, time_retained => ''", "Invalid tag retention"),
        ("table => 'test_db.t1', tag => 'invalid', watermark => 1000, time_retained => 'invalid'", "Invalid tag retention"),
        ("table => 'test_db.t1', tag => 'invalid', watermark => 1000, time_retained => '-1d'", "Invalid tag retention"),
    ] {
        assert_sql_error(
            &sql_context,
            &format!("CALL sys.create_tag_from_watermark({args})"),
            expected_error,
        )
        .await;
        assert_eq!(std::fs::read(&keep_path).unwrap(), original);
    }
    assert!(!tmp.path().join("test_db.db/t1/tag/tag-invalid").exists());
    assert_eq!(
        row_count(&sql_context, "SELECT * FROM paimon.test_db.`t1$tags`").await,
        1
    );
}

#[tokio::test]
async fn test_create_tag_from_watermark_preserves_existing_tag() {
    let (tmp, sql_context) =
        setup_table_with_watermarks([Some(1000), Some(2000), Some(3000)]).await;
    exec(
        &sql_context,
        "CALL sys.create_tag_from_watermark(table => 'test_db.t1', tag => 'keep', watermark => 1000, time_retained => '1d')",
    )
    .await;
    let keep_path = tmp.path().join("test_db.db/t1/tag/tag-keep");
    let original = std::fs::read(&keep_path).unwrap();
    for (watermark, retention) in [(2000, "2d"), (2000, "invalid"), (4000, "1d")] {
        assert_sql_error(
            &sql_context,
            &format!(
                "CALL sys.create_tag_from_watermark(table => 'test_db.t1', tag => 'keep', \
                 watermark => {watermark}, time_retained => '{retention}')"
            ),
            "Tag 'keep' already exists",
        )
        .await;
        assert_eq!(std::fs::read(&keep_path).unwrap(), original);
    }
}

#[tokio::test]
async fn test_rollback_cleans_newer_tags() {
    let (_tmp, sql_context) = setup_table_with_snapshots().await;

    // Create tags on snapshot 2 and 3
    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'v2', snapshot_id => '2')",
    )
    .await;
    exec(
        &sql_context,
        "CALL sys.create_tag(table => 'test_db.t1', tag => 'v3', snapshot_id => '3')",
    )
    .await;

    // Rollback to snapshot 1 — tags v2 and v3 should be cleaned
    exec(
        &sql_context,
        "CALL sys.rollback_to(table => 'test_db.t1', snapshot_id => '1')",
    )
    .await;

    let count = row_count(&sql_context, "SELECT * FROM paimon.test_db.`t1$tags`").await;
    assert_eq!(count, 0);
}

async fn compact_counts(
    sql_context: &paimon_datafusion::SQLContext,
    sql: &str,
) -> (i64, i64, i64, i64) {
    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
    let value = |name: &str| {
        batches[0]
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    };
    (
        value("tasks"),
        value("files_removed"),
        value("files_added"),
        value("rows_written"),
    )
}

async fn latest_commit_kind(sql_context: &paimon_datafusion::SQLContext, table: &str) -> String {
    let batches = sql_context
        .sql(&format!(
            "SELECT commit_kind FROM paimon.test_db.`{table}$snapshots` ORDER BY snapshot_id DESC LIMIT 1"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    string_value(batches[0].column(0).as_ref(), 0).to_string()
}

#[tokio::test]
async fn test_compact_append_table() {
    let (_tmp, sql_context) = setup_sql_context().await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t (id INT, name VARCHAR(100)) WITH (\
            'write-only' = 'true',\
            'compaction.min.file-num' = '2'\
         )",
    )
    .await;
    for (id, name) in [(1, "a"), (2, "b"), (3, "c")] {
        exec(
            &sql_context,
            &format!("INSERT INTO paimon.test_db.t VALUES ({id}, '{name}')"),
        )
        .await;
    }
    let files = "SELECT * FROM paimon.test_db.`t$files`";
    assert_eq!(row_count(&sql_context, files).await, 3);

    let (tasks, removed, added, rows) =
        compact_counts(&sql_context, "CALL sys.compact(table => 'test_db.t')").await;
    assert_eq!((tasks, removed, added, rows), (1, 3, 1, 3));
    assert_eq!(row_count(&sql_context, files).await, 1);
    assert_eq!(latest_commit_kind(&sql_context, "t").await, "COMPACT");
    assert_eq!(
        collect_id_name(&sql_context, "SELECT id, name FROM paimon.test_db.t").await,
        vec![(1, "a".into()), (2, "b".into()), (3, "c".into())]
    );

    let snapshots = "SELECT * FROM paimon.test_db.`t$snapshots`";
    let before = row_count(&sql_context, snapshots).await;
    let (tasks, removed, added, rows) =
        compact_counts(&sql_context, "CALL sys.compact(table => 'test_db.t')").await;
    assert_eq!((tasks, removed, added, rows), (0, 0, 0, 0));
    assert_eq!(row_count(&sql_context, snapshots).await, before);
}

#[tokio::test]
async fn test_compact_primary_key_table_merges_updates() {
    let (_tmp, sql_context) = setup_table_with_snapshots().await;
    exec(
        &sql_context,
        "INSERT INTO paimon.test_db.t1 VALUES (1, 'alice2')",
    )
    .await;
    let files = "SELECT * FROM paimon.test_db.`t1$files`";
    assert_eq!(row_count(&sql_context, files).await, 4);

    let (tasks, removed, added, rows) =
        compact_counts(&sql_context, "CALL sys.compact(table => 'test_db.t1')").await;
    assert_eq!((tasks, removed, added, rows), (1, 4, 1, 3));
    assert_eq!(row_count(&sql_context, files).await, 1);
    assert_eq!(latest_commit_kind(&sql_context, "t1").await, "COMPACT");
    assert_eq!(
        collect_id_name(&sql_context, "SELECT id, name FROM paimon.test_db.t1").await,
        vec![
            (1, "alice2".into()),
            (2, "bob".into()),
            (3, "charlie".into())
        ]
    );
}

#[tokio::test]
async fn test_compact_partitions_preserve_other_partitions() {
    let (_tmp, sql_context) = setup_sql_context().await;
    for (table, primary_key, options, kept_in_a) in [
        (
            "append_t",
            "",
            "'write-only' = 'true', 'compaction.min.file-num' = '2'",
            0,
        ),
        ("pk_t", ", PRIMARY KEY (id, dt)", "'bucket' = '1'", 1),
    ] {
        exec(
            &sql_context,
            &format!(
                "CREATE TABLE paimon.test_db.{table} (id INT, name VARCHAR(100), dt VARCHAR(10)\
                 {primary_key}) PARTITIONED BY (dt) WITH ({options})"
            ),
        )
        .await;
        for dt in ["a", "b"] {
            for id in [1, 2] {
                exec(
                    &sql_context,
                    &format!("INSERT INTO paimon.test_db.{table} VALUES ({id}, 'n{id}', '{dt}')"),
                )
                .await;
            }
        }
        let files_in = |dt: &str| {
            format!("SELECT * FROM paimon.test_db.`{table}$files` WHERE partition = '{{{dt}}}'")
        };
        assert_eq!(row_count(&sql_context, &files_in("a")).await, 2);
        assert_eq!(row_count(&sql_context, &files_in("b")).await, 2);

        let (tasks, removed, added, _) = compact_counts(
            &sql_context,
            &format!("CALL sys.compact(table => 'test_db.{table}', partitions => 'dt=a')"),
        )
        .await;
        assert_eq!((tasks, removed, added), (1, 2, 1), "{table}");
        assert_eq!(row_count(&sql_context, &files_in("a")).await, 1);
        assert_eq!(row_count(&sql_context, &files_in("b")).await, 2);

        exec(
            &sql_context,
            &format!("INSERT INTO paimon.test_db.{table} VALUES (3, 'n3', 'a')"),
        )
        .await;
        let snapshots = format!("SELECT * FROM paimon.test_db.`{table}$snapshots`");
        let before = row_count(&sql_context, &snapshots).await;
        let (tasks, removed, added, _) = compact_counts(
            &sql_context,
            &format!("CALL sys.compact(table => 'test_db.{table}', partitions => 'dt=a;dt=b')"),
        )
        .await;
        assert_eq!((tasks, removed, added), (2, 4 - kept_in_a, 2), "{table}");
        assert_eq!(row_count(&sql_context, &snapshots).await, before + 1);
        assert_eq!(
            row_count(&sql_context, &files_in("a")).await,
            1 + kept_in_a as usize
        );
        assert_eq!(row_count(&sql_context, &files_in("b")).await, 1);
    }
}

#[tokio::test]
async fn test_compact_task_failure_deletes_unsubmitted_files() {
    let (tmp, sql_context) = setup_sql_context().await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t (id INT, dt VARCHAR(10)) PARTITIONED BY (dt) WITH (\
            'write-only' = 'true',\
            'compaction.min.file-num' = '2'\
         )",
    )
    .await;
    for dt in ["a", "b"] {
        for id in [1, 2] {
            exec(
                &sql_context,
                &format!("INSERT INTO paimon.test_db.t VALUES ({id}, '{dt}')"),
            )
            .await;
        }
    }
    let bucket = |dt: &str| tmp.path().join(format!("test_db.db/t/dt={dt}/bucket-0"));
    let corrupted = std::fs::read_dir(bucket("b"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    std::fs::write(corrupted, b"corrupted").unwrap();
    let snapshots = "SELECT * FROM paimon.test_db.`t$snapshots`";
    let before = row_count(&sql_context, snapshots).await;

    let result = match sql_context
        .sql("CALL sys.compact(table => 'test_db.t')")
        .await
    {
        Ok(df) => df.collect().await.map(|_| ()),
        Err(error) => Err(error),
    };
    assert!(result.is_err());
    assert_eq!(row_count(&sql_context, snapshots).await, before);
    assert_eq!(std::fs::read_dir(bucket("a")).unwrap().count(), 2);
}

#[tokio::test]
async fn test_compact_honors_session_memory_limit() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t (id INT) WITH (\
            'write-only' = 'true',\
            'compaction.min.file-num' = '2'\
         )",
    )
    .await;
    for id in [1, 2] {
        exec(
            &sql_context,
            &format!("INSERT INTO paimon.test_db.t VALUES ({id})"),
        )
        .await;
    }
    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(1)))
        .build_arc()
        .unwrap();
    let mut limited = paimon_datafusion::SQLContext::builder()
        .with_runtime_env(runtime_env)
        .build();
    limited.register_catalog("paimon", catalog).await.unwrap();
    let snapshots = "SELECT * FROM paimon.test_db.`t$snapshots`";
    let before = row_count(&sql_context, snapshots).await;

    assert_sql_error(
        &limited,
        "CALL sys.compact(table => 'test_db.t')",
        "Resources exhausted",
    )
    .await;
    assert_eq!(row_count(&sql_context, snapshots).await, before);
}

#[tokio::test]
async fn test_compact_data_evolution_table_keeps_deletions() {
    let (_tmp, sql_context) = setup_sql_context().await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t (id INT NOT NULL, name VARCHAR(100)) WITH (\
            'row-tracking.enabled' = 'true',\
            'data-evolution.enabled' = 'true',\
            'deletion-vectors.enabled' = 'true',\
            'write-only' = 'true',\
            'compaction.min.file-num' = '2'\
         )",
    )
    .await;
    for (id, name) in [(1, "a"), (2, "b"), (3, "c")] {
        exec(
            &sql_context,
            &format!("INSERT INTO paimon.test_db.t (id, name) VALUES ({id}, '{name}')"),
        )
        .await;
    }
    exec(&sql_context, "DELETE FROM paimon.test_db.t WHERE id = 2").await;

    let (tasks, removed, added, rows) =
        compact_counts(&sql_context, "CALL sys.compact(table => 'test_db.t')").await;
    assert_eq!((tasks, removed, added, rows), (1, 3, 1, 3));
    assert_eq!(latest_commit_kind(&sql_context, "t").await, "COMPACT");
    assert_eq!(
        collect_id_name(&sql_context, "SELECT id, name FROM paimon.test_db.t").await,
        vec![(1, "a".into()), (3, "c".into())]
    );
}

#[tokio::test]
async fn test_compact_lookup_table_requires_local_cache() {
    let (_tmp, sql_context) = setup_sql_context().await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.t (id INT, name VARCHAR(100), PRIMARY KEY (id)) WITH (\
            'bucket' = '1',\
            'changelog-producer' = 'lookup',\
            'write-only' = 'true'\
         )",
    )
    .await;
    for (id, name) in [(1, "a"), (2, "b")] {
        exec(
            &sql_context,
            &format!("INSERT INTO paimon.test_db.t VALUES ({id}, '{name}')"),
        )
        .await;
    }
    let snapshots = "SELECT * FROM paimon.test_db.`t$snapshots`";
    let before = row_count(&sql_context, snapshots).await;

    assert_sql_error(
        &sql_context,
        "CALL sys.compact(table => 'test_db.t')",
        "requires local-cache.enabled=true",
    )
    .await;
    assert_eq!(row_count(&sql_context, snapshots).await, before);
}

#[tokio::test]
async fn test_compact_rejects_invalid_arguments() {
    let (_tmp, sql_context) = setup_table_with_snapshots().await;
    let snapshots = "SELECT * FROM paimon.test_db.`t1$snapshots`";
    let before = row_count(&sql_context, snapshots).await;
    assert_sql_error(
        &sql_context,
        "CALL sys.compact(table => 'test_db.t1', partitions => 'id=1')",
        "Cannot filter partitions on an unpartitioned table",
    )
    .await;
    assert_sql_error(
        &sql_context,
        "CALL sys.compact(table => 'test_db.t1', order_by => 'id')",
        "Argument order_by is unknown. Expected one of [table, partitions].",
    )
    .await;
    assert_sql_error(
        &sql_context,
        "CALL sys.compact()",
        "Missing required argument: 'table'",
    )
    .await;
    assert_eq!(row_count(&sql_context, snapshots).await, before);
}
