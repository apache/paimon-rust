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

//! SQL context integration tests for paimon-datafusion.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use common::{create_sql_context, create_test_env, exec};
use datafusion::arrow::array::{Array, Int64Array};
use datafusion::catalog::CatalogProvider;
use datafusion::datasource::MemTable;
use datafusion::execution::context::SQLOptions;
use paimon::catalog::{list_partitions_from_file_system, Identifier};
use paimon::spec::{
    ArrayType, BinaryType, BlobType, CharType, DataType, FloatType, IntType,
    LocalZonedTimestampType, MapType, MultisetType, SchemaChange, TimeType, VarBinaryType,
    VarCharType, VectorType,
};
use paimon::table::{BranchManager, SnapshotManager, TagManager};
use paimon::{Catalog, FileSystemCatalog};
use paimon_datafusion::{PaimonCatalogProvider, SQLContext};
use tempfile::TempDir;

struct MetadataListingCatalog {
    get_table_calls: AtomicUsize,
    deny_database_listing: AtomicBool,
    deny_database_access: AtomicBool,
    deny_table_listing: AtomicBool,
    deny_view_listing: AtomicBool,
}

impl MetadataListingCatalog {
    fn new() -> Self {
        Self {
            get_table_calls: AtomicUsize::new(0),
            deny_database_listing: AtomicBool::new(false),
            deny_database_access: AtomicBool::new(false),
            deny_table_listing: AtomicBool::new(false),
            deny_view_listing: AtomicBool::new(false),
        }
    }

    fn get_table_calls(&self) -> usize {
        self.get_table_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Catalog for MetadataListingCatalog {
    async fn list_databases(&self) -> paimon::Result<Vec<String>> {
        if self.deny_database_listing.load(Ordering::SeqCst) {
            return Err(paimon::Error::UnexpectedError {
                message: "Forbidden: list databases".into(),
                source: None,
            });
        }
        Ok(vec!["default".to_string()])
    }

    async fn create_database(
        &self,
        _name: &str,
        _ignore_if_exists: bool,
        _properties: std::collections::HashMap<String, String>,
    ) -> paimon::Result<()> {
        Ok(())
    }

    async fn get_database(&self, name: &str) -> paimon::Result<paimon::catalog::Database> {
        if self.deny_database_access.load(Ordering::SeqCst) {
            return Err(paimon::Error::UnexpectedError {
                message: "Forbidden: get database".into(),
                source: None,
            });
        }
        Ok(paimon::catalog::Database::new(
            name.to_string(),
            std::collections::HashMap::new(),
            None,
        ))
    }

    async fn drop_database(
        &self,
        _name: &str,
        _ignore_if_not_exists: bool,
        _cascade: bool,
    ) -> paimon::Result<()> {
        Ok(())
    }

    async fn get_table(&self, _identifier: &Identifier) -> paimon::Result<paimon::table::Table> {
        self.get_table_calls.fetch_add(1, Ordering::SeqCst);
        Err(paimon::Error::Unsupported {
            message: "table loading is unavailable".to_string(),
        })
    }

    async fn list_tables(&self, _database_name: &str) -> paimon::Result<Vec<String>> {
        if self.deny_table_listing.load(Ordering::SeqCst) {
            return Err(paimon::Error::UnexpectedError {
                message: "Forbidden: list tables".into(),
                source: None,
            });
        }
        Ok(vec!["metadata_only".to_string()])
    }

    async fn list_views(&self, _database_name: &str) -> paimon::Result<Vec<String>> {
        if self.deny_view_listing.load(Ordering::SeqCst) {
            return Err(paimon::Error::UnexpectedError {
                message: "Forbidden: list views".into(),
                source: None,
            });
        }
        Ok(vec!["metadata_view".to_string()])
    }

    async fn create_table(
        &self,
        _identifier: &Identifier,
        _creation: paimon::spec::Schema,
        _ignore_if_exists: bool,
    ) -> paimon::Result<()> {
        Ok(())
    }

    async fn drop_table(
        &self,
        _identifier: &Identifier,
        _ignore_if_not_exists: bool,
    ) -> paimon::Result<()> {
        Ok(())
    }

    async fn rename_table(
        &self,
        _from: &Identifier,
        _to: &Identifier,
        _ignore_if_not_exists: bool,
    ) -> paimon::Result<()> {
        Ok(())
    }

    async fn alter_table(
        &self,
        _identifier: &Identifier,
        _changes: Vec<SchemaChange>,
        _ignore_if_not_exists: bool,
    ) -> paimon::Result<()> {
        Ok(())
    }
}

struct PartitionCatalog {
    inner: Arc<FileSystemCatalog>,
    fail_list_partitions: AtomicBool,
    unknown_statistics: AtomicBool,
    partition_identifiers: Mutex<Vec<Identifier>>,
}

impl PartitionCatalog {
    fn new(inner: Arc<FileSystemCatalog>) -> Self {
        Self {
            inner,
            fail_list_partitions: AtomicBool::new(false),
            unknown_statistics: AtomicBool::new(false),
            partition_identifiers: Mutex::new(Vec::new()),
        }
    }

    fn set_fail_list_partitions(&self, fail: bool) {
        self.fail_list_partitions.store(fail, Ordering::SeqCst);
    }

    /// Report every statistic as never measured, the way a catalog does for a partition that was
    /// registered but never had statistics reported to it.
    fn set_unknown_statistics(&self, unknown: bool) {
        self.unknown_statistics.store(unknown, Ordering::SeqCst);
    }

    fn take_partition_identifiers(&self) -> Vec<Identifier> {
        std::mem::take(&mut *self.partition_identifiers.lock().unwrap())
    }
}

#[async_trait]
impl Catalog for PartitionCatalog {
    async fn list_databases(&self) -> paimon::Result<Vec<String>> {
        self.inner.list_databases().await
    }

    async fn create_database(
        &self,
        name: &str,
        ignore_if_exists: bool,
        properties: std::collections::HashMap<String, String>,
    ) -> paimon::Result<()> {
        self.inner
            .create_database(name, ignore_if_exists, properties)
            .await
    }

    async fn get_database(&self, name: &str) -> paimon::Result<paimon::catalog::Database> {
        self.inner.get_database(name).await
    }

    async fn drop_database(
        &self,
        name: &str,
        ignore_if_not_exists: bool,
        cascade: bool,
    ) -> paimon::Result<()> {
        self.inner
            .drop_database(name, ignore_if_not_exists, cascade)
            .await
    }

    async fn get_table(&self, identifier: &Identifier) -> paimon::Result<paimon::table::Table> {
        self.inner.get_table(identifier).await
    }

    async fn list_tables(&self, database_name: &str) -> paimon::Result<Vec<String>> {
        self.inner.list_tables(database_name).await
    }

    async fn create_table(
        &self,
        identifier: &Identifier,
        creation: paimon::spec::Schema,
        ignore_if_exists: bool,
    ) -> paimon::Result<()> {
        self.inner
            .create_table(identifier, creation, ignore_if_exists)
            .await
    }

    async fn drop_table(
        &self,
        identifier: &Identifier,
        ignore_if_not_exists: bool,
    ) -> paimon::Result<()> {
        self.inner
            .drop_table(identifier, ignore_if_not_exists)
            .await
    }

    async fn rename_table(
        &self,
        from: &Identifier,
        to: &Identifier,
        ignore_if_not_exists: bool,
    ) -> paimon::Result<()> {
        self.inner
            .rename_table(from, to, ignore_if_not_exists)
            .await
    }

    async fn alter_table(
        &self,
        identifier: &Identifier,
        changes: Vec<SchemaChange>,
        ignore_if_not_exists: bool,
    ) -> paimon::Result<()> {
        self.inner
            .alter_table(identifier, changes, ignore_if_not_exists)
            .await
    }

    async fn list_partitions(
        &self,
        identifier: &Identifier,
    ) -> paimon::Result<Vec<paimon::spec::Partition>> {
        self.partition_identifiers
            .lock()
            .unwrap()
            .push(identifier.clone());

        let Some(branch) = identifier.branch_name()? else {
            let mut partitions = self.inner.list_partitions(identifier).await?;
            if self.unknown_statistics.load(Ordering::SeqCst) {
                for partition in &mut partitions {
                    partition.record_count = paimon::spec::Partition::UNKNOWN;
                    partition.file_size_in_bytes = paimon::spec::Partition::UNKNOWN;
                    partition.file_count = paimon::spec::Partition::UNKNOWN;
                    partition.last_file_creation_time = paimon::spec::Partition::UNKNOWN;
                    partition.total_buckets = paimon::spec::Partition::UNKNOWN_TOTAL_BUCKETS;
                }
            }
            return Ok(partitions);
        };
        if self.fail_list_partitions.load(Ordering::SeqCst) {
            return Err(paimon::Error::Unsupported {
                message: "injected list_partitions failure".to_string(),
            });
        }

        let base = Identifier::new(identifier.database(), identifier.table_name()?);
        let table = self.inner.get_table(&base).await?;
        let table = table.copy_with_branch(&branch).await?;
        let mut partitions = list_partitions_from_file_system(&table).await?;
        for partition in &mut partitions {
            partition.created_by = Some("catalog".to_string());
        }
        Ok(partitions)
    }
}

async fn collect_ids(sql_context: &SQLContext, sql: &str) -> Vec<i32> {
    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    let mut ids = Vec::new();
    for batch in batches {
        let id_array = batch
            .column_by_name("id")
            .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
            .expect("id column");
        for row in 0..batch.num_rows() {
            ids.push(id_array.value(row));
        }
    }
    ids.sort_unstable();
    ids
}

async fn collect_i64_column(sql_context: &SQLContext, sql: &str, column: &str) -> Vec<i64> {
    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    let mut values = Vec::new();
    for batch in batches {
        let array = batch
            .column_by_name(column)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .expect(column);
        for row in 0..batch.num_rows() {
            values.push(array.value(row));
        }
    }
    values.sort_unstable();
    values
}

async fn collect_string_column(sql_context: &SQLContext, sql: &str, column: &str) -> Vec<String> {
    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    let mut values = Vec::new();
    for batch in batches {
        let array = batch
            .column_by_name(column)
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .expect(column);
        for row in 0..batch.num_rows() {
            if !array.is_null(row) {
                values.push(array.value(row).to_string());
            }
        }
    }
    values.sort_unstable();
    values
}

async fn assert_sql_error_contains(sql_context: &SQLContext, sql: &str, expected: &str) {
    let err = match sql_context.sql(sql).await {
        Ok(df) => df.collect().await.expect_err(sql).to_string(),
        Err(err) => err.to_string(),
    };
    assert!(
        err.contains(expected),
        "expected error containing '{expected}', got: {err}"
    );
}

#[tokio::test]
async fn test_show_tables_is_enabled() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    sql_context
        .sql("SHOW TABLES")
        .await
        .expect("SHOW TABLES should be planned when information_schema is enabled")
        .collect()
        .await
        .expect("SHOW TABLES should execute");
}

#[tokio::test]
async fn test_show_tables_does_not_load_table_providers() {
    let catalog = Arc::new(MetadataListingCatalog::new());
    let mut sql_context = SQLContext::new();
    sql_context
        .register_catalog("paimon", catalog.clone())
        .await
        .unwrap();

    let table_names = collect_string_column(&sql_context, "SHOW TABLES", "table_name").await;

    assert!(table_names.contains(&"metadata_only".to_string()));
    assert_eq!(catalog.get_table_calls(), 0);

    assert!(sql_context
        .sql("SELECT * FROM metadata_only")
        .await
        .is_err());
    assert!(catalog.get_table_calls() > 0);
}

#[tokio::test]
async fn test_show_tables_preserves_catalog_view_type() {
    let catalog = Arc::new(MetadataListingCatalog::new());
    let mut sql_context = SQLContext::new();
    sql_context
        .register_catalog("paimon", catalog.clone())
        .await
        .unwrap();

    let table_types = collect_string_column(
        &sql_context,
        "SELECT table_type FROM information_schema.tables \
         WHERE table_schema = 'default' AND table_name = 'metadata_view'",
        "table_type",
    )
    .await;

    assert_eq!(table_types, vec!["VIEW"]);
    assert_eq!(catalog.get_table_calls(), 0);
}

#[tokio::test]
async fn test_time_travel_keeps_table_name() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    for sql in [
        "CREATE SCHEMA paimon.mydb",
        "CREATE TABLE paimon.mydb.t (id INT)",
        "INSERT INTO paimon.mydb.t VALUES (1)",
        "INSERT INTO paimon.mydb.t VALUES (2), (3)",
    ] {
        exec(&sql_context, sql).await;
    }

    let v1 = "paimon.mydb.t VERSION AS OF 1";
    let v2 = "paimon.mydb.t FOR VERSION AS OF 2";
    let latest = "paimon.mydb.t TIMESTAMP AS OF '2100-01-01 00:00:00'";
    for (sql, expected) in [
        (format!("SELECT t.id FROM {v1}"), 1),
        (format!("SELECT T.id FROM {v2} WHERE t.id > 1"), 2),
        (format!("SELECT t.* FROM {latest} ORDER BY t.id"), 3),
        (format!("SELECT a.id FROM {v1} a"), 1),
        // Each query has its own names
        (
            format!("SELECT t.id FROM {v2} WHERE t.id NOT IN (SELECT t.id FROM {v1})"),
            2,
        ),
        (
            format!("SELECT t.id FROM {v1} JOIN {v2} AS new ON t.id = new.id"),
            1,
        ),
        // Two snapshots of a table don't need aliases
        (format!("SELECT * FROM {v1} CROSS JOIN {v2}"), 3),
        (
            format!("SELECT * FROM {v1} CROSS JOIN (paimon.mydb.t CROSS JOIN {v2})"),
            9,
        ),
        // Another relation can use the name as its alias
        (
            format!("SELECT t.id FROM {v1} CROSS JOIN UNNEST([8, 9]) AS t(id)"),
            2,
        ),
        // Only the alias of a nested join is visible outside of it
        (
            format!("SELECT t.id FROM {v1} CROSS JOIN (paimon.mydb.t AS t CROSS JOIN (SELECT 1 AS y) AS y) AS other"),
            3,
        ),
        (
            format!("SELECT other.id FROM (SELECT 1 AS x) AS t CROSS JOIN ({v2} JOIN {v1} AS old ON t.id >= old.id) AS other(id, old_id)"),
            3,
        ),
    ] {
        let rows = sql_context
            .sql(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .count()
            .await
            .unwrap();
        assert_eq!(rows, expected, "{sql}");
    }
}

#[tokio::test]
async fn test_select_branch_table_reads_branch_snapshot() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE TABLE paimon.default.branch_orders (id INT, name STRING)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    sql_context
        .sql("INSERT INTO paimon.default.branch_orders VALUES (1, 'branch')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let identifier = Identifier::new("default", "branch_orders");
    let table = catalog.get_table(&identifier).await.unwrap();
    let snapshot_manager =
        SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let snapshot = snapshot_manager
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let tag_manager = TagManager::new(table.file_io().clone(), table.location().to_string());
    tag_manager.create("branch_base", &snapshot).await.unwrap();
    let branch_manager = BranchManager::new(table.file_io().clone(), table.location().to_string());
    branch_manager
        .create_branch_from_tag("b1", "branch_base")
        .await
        .unwrap();

    sql_context
        .sql("INSERT INTO paimon.default.branch_orders VALUES (2, 'main')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(
        collect_ids(&sql_context, "SELECT id FROM paimon.default.branch_orders").await,
        vec![1, 2]
    );
    assert_eq!(
        collect_ids(
            &sql_context,
            "SELECT id FROM paimon.default.branch_orders$branch_b1"
        )
        .await,
        vec![1]
    );
    assert_eq!(
        collect_i64_column(
            &sql_context,
            "SELECT snapshot_id FROM paimon.default.branch_orders$snapshots",
            "snapshot_id"
        )
        .await,
        vec![1, 2]
    );
    assert_eq!(
        collect_i64_column(
            &sql_context,
            "SELECT snapshot_id FROM paimon.default.branch_orders$branch_b1$snapshots",
            "snapshot_id"
        )
        .await,
        vec![1]
    );
    assert_eq!(
        collect_i64_column(
            &sql_context,
            "SELECT record_count FROM paimon.default.branch_orders$files VERSION AS OF 'branch_base'",
            "record_count"
        )
        .await,
        vec![1]
    );
    assert_eq!(
        collect_i64_column(
            &sql_context,
            "SELECT record_count FROM paimon.default.branch_orders$branch_b1$files VERSION AS OF 'branch_base'",
            "record_count"
        )
        .await,
        vec![1]
    );
    assert!(!collect_string_column(
        &sql_context,
        "SELECT file_name FROM paimon.default.branch_orders$branch_b1$manifests",
        "file_name",
    )
    .await
    .is_empty());

    let branch_table = table.copy_with_branch("b1").await.unwrap();
    let write_builder = branch_table.new_write_builder();
    // Core branch writes are supported. The SQL layer below still validates
    // branch-qualified DML targets separately.
    assert!(write_builder.new_write().is_ok());
    assert!(write_builder.try_new_commit().is_ok());
    assert!(write_builder
        .new_data_evolution_writer(vec!["name".to_string()])
        .err()
        .unwrap()
        .to_string()
        .contains("'data-evolution.enabled' = 'true'"));
    assert!(write_builder
        .new_delete()
        .err()
        .unwrap()
        .to_string()
        .contains("'data-evolution.enabled' = 'true'"));

    assert_sql_error_contains(
        &sql_context,
        "INSERT INTO paimon.default.branch_orders$branch_b1 VALUES (3, 'blocked')",
        "Writing to Paimon branch 'b1' is not supported",
    )
    .await;
    assert_sql_error_contains(
        &sql_context,
        "INSERT INTO paimon.default.branch_orders$branch_main VALUES (3, 'blocked')",
        "Writing to Paimon branch 'main' is not supported",
    )
    .await;
    assert_sql_error_contains(
        &sql_context,
        "UPDATE paimon.default.branch_orders$branch_b1 SET name = 'blocked' WHERE id = 1",
        "UPDATE on Paimon branch 'b1' is not supported",
    )
    .await;
    assert_sql_error_contains(
        &sql_context,
        "UPDATE paimon.default.branch_orders$branch_main SET name = 'blocked' WHERE id = 1",
        "UPDATE on Paimon branch 'main' is not supported",
    )
    .await;
    assert_sql_error_contains(
        &sql_context,
        "DELETE FROM paimon.default.branch_orders$branch_b1 WHERE id = 1",
        "DELETE on Paimon branch 'b1' is not supported",
    )
    .await;
    assert_sql_error_contains(
        &sql_context,
        "DELETE FROM paimon.default.branch_orders$branch_main WHERE id = 1",
        "DELETE on Paimon branch 'main' is not supported",
    )
    .await;
    assert_sql_error_contains(
        &sql_context,
        "MERGE INTO paimon.default.branch_orders$branch_main AS target \
         USING (SELECT 1 AS id, 'blocked' AS name) AS source \
         ON target.id = source.id \
         WHEN MATCHED THEN UPDATE SET name = source.name",
        "MERGE INTO on Paimon branch 'main' is not supported",
    )
    .await;
    assert_sql_error_contains(
        &sql_context,
        "TRUNCATE TABLE paimon.default.branch_orders$branch_main",
        "TRUNCATE TABLE on Paimon branch 'main' is not supported",
    )
    .await;
    assert_sql_error_contains(
        &sql_context,
        "ALTER TABLE paimon.default.branch_orders$branch_main ADD COLUMN blocked INT",
        "ALTER TABLE on Paimon branch 'main' is not supported",
    )
    .await;
    assert_sql_error_contains(
        &sql_context,
        "INSERT OVERWRITE paimon.default.branch_orders$branch_main \
         PARTITION (id = 1) SELECT 'blocked'",
        "INSERT OVERWRITE on Paimon branch 'main' is not supported",
    )
    .await;
}

#[tokio::test]
async fn test_session_branch_cannot_redirect_writes_to_main() {
    let (_tmp, catalog) = create_test_env();
    // Keep large SQL futures off the test thread's stack in debug builds.
    let ctx = Box::pin(create_sql_context(catalog)).await;
    for sql in [
        "CREATE TABLE t (id INT, pt INT) PARTITIONED BY (pt)",
        "INSERT INTO t VALUES (10, 1), (20, 2)",
        "CALL sys.create_branch(table => 'default.t', branch => 'empty')",
    ] {
        Box::pin(common::exec(&ctx, sql)).await;
    }

    let assert_writes_rejected = async |branch: &str| {
        common::exec(&ctx, &format!("SET 'paimon.branch' = '{branch}'")).await;
        if branch == "empty" {
            assert_eq!(common::row_count(&ctx, "SELECT * FROM t").await, 0);
        }
        for sql in [
            "UPDATE t SET id = 11 WHERE pt = 1",
            "DELETE FROM t WHERE pt = 2",
            "INSERT OVERWRITE t PARTITION (pt = 1) VALUES (42)",
            "ALTER TABLE t DROP PARTITION (pt = 1)",
            "TRUNCATE TABLE t PARTITION (pt = 1)",
            "TRUNCATE TABLE t",
        ] {
            assert_sql_error_contains(&ctx, sql, &format!("branch '{branch}'")).await;
        }
        common::exec(&ctx, "RESET 'paimon.branch'").await;
        assert_eq!(
            common::collect_id_value(&ctx, "SELECT id, pt AS value FROM t").await,
            [(10, 1), (20, 2)]
        );
        assert_eq!(
            collect_i64_column(&ctx, "SELECT snapshot_id FROM t$snapshots", "snapshot_id").await,
            [1]
        );
    };
    for branch in ["empty", "missing"] {
        Box::pin(assert_writes_rejected(branch)).await;
    }

    // A session selecting main still reads the ordinary, writable main table.
    for (setting, sql) in [
        (
            "SET 'paimon.branch' = 'main'",
            "UPDATE t SET id = 11 WHERE pt = 1",
        ),
        ("RESET 'paimon.branch'", "DELETE FROM t WHERE pt = 2"),
    ] {
        Box::pin(common::exec(&ctx, setting)).await;
        assert_eq!(Box::pin(common::dml_count(&ctx, sql)).await, 1);
    }
}

/// A statistic the catalog never had reported to it has to read as NULL.
///
/// The alternative is what this used to do: declare the columns non-nullable and let
/// `Partition::UNKNOWN` through, so `$partitions` claimed the partition holds -1 rows and -1 files.
/// Reporting it as `0` instead would be worse still — that is a real measurement meaning empty.
#[tokio::test]
async fn test_partitions_system_table_shows_unreported_statistics_as_null() {
    let (_tmp, file_catalog) = create_test_env();
    let catalog = Arc::new(PartitionCatalog::new(file_catalog.clone()));
    let mut sql_context = SQLContext::new();
    sql_context
        .register_catalog("paimon", catalog.clone())
        .await
        .unwrap();

    sql_context
        .sql(
            "CREATE TABLE paimon.default.unknown_stats_orders \
             (id INT, name STRING) PARTITIONED BY (id) \
             WITH ('bucket' = '4', 'bucket-key' = 'name')",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    sql_context
        .sql("INSERT INTO paimon.default.unknown_stats_orders VALUES (1, 'a')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let sql = "SELECT record_count, file_size_in_bytes, file_count, total_buckets \
               FROM paimon.default.unknown_stats_orders$partitions";

    // Measured statistics still arrive as values, so a NULL below means unknown and not that the
    // column stopped being populated at all.
    let measured = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    let measured = &measured[0];
    assert_eq!(measured.num_rows(), 1);
    for column in 0..4 {
        assert!(
            !measured.column(column).is_null(0),
            "column {column} should carry a measurement before the switch"
        );
    }
    assert_eq!(
        measured
            .column(3)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .unwrap()
            .value(0),
        4
    );

    catalog.set_unknown_statistics(true);

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    for column in 0..4 {
        assert!(
            batch.column(column).is_null(0),
            "column {column} was never measured and must read as NULL"
        );
    }

    // The partition itself is still registered; only its statistics are unknown.
    assert_eq!(
        collect_string_column(
            &sql_context,
            "SELECT \"partition\" FROM paimon.default.unknown_stats_orders$partitions",
            "partition",
        )
        .await,
        vec!["id=1".to_string()]
    );
}

#[tokio::test]
async fn creation_time_scan_keeps_catalog_partition_metadata() {
    let (_tmp, file_catalog) = create_test_env();
    let catalog = Arc::new(PartitionCatalog::new(file_catalog));
    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog.clone())
        .await
        .unwrap();
    for key in [
        "scan.file-creation-time-millis",
        "scan.creation-time-millis",
    ] {
        let name = if key.starts_with("scan.file") {
            "file_time"
        } else {
            "creation_time"
        };
        let sql = format!("CREATE TABLE paimon.default.{name} (id INT, name STRING) PARTITIONED BY (id) WITH ('{key}' = '0')");
        ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        let sql = format!("INSERT INTO paimon.default.{name} VALUES (1, 'a')");
        ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        catalog.take_partition_identifiers();
        catalog.set_unknown_statistics(true);
        let sql = format!("SELECT record_count FROM paimon.default.{name}$partitions");
        let rows = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        assert_eq!(
            catalog.take_partition_identifiers(),
            vec![Identifier::new("default", name)]
        );
        assert!(rows[0].column(0).is_null(0));
    }
}

#[tokio::test]
async fn test_branch_partitions_system_table_reads_branch_snapshot() {
    let (_tmp, file_catalog) = create_test_env();
    let catalog = Arc::new(PartitionCatalog::new(file_catalog.clone()));
    let mut sql_context = SQLContext::new();
    sql_context
        .register_catalog("paimon", catalog.clone())
        .await
        .unwrap();

    sql_context
        .sql(
            "CREATE TABLE paimon.default.branch_partition_orders \
             (id INT, name STRING) PARTITIONED BY (id)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    sql_context
        .sql("INSERT INTO paimon.default.branch_partition_orders VALUES (1, 'branch')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let identifier = Identifier::new("default", "branch_partition_orders");
    let table = file_catalog.get_table(&identifier).await.unwrap();
    let snapshot_manager =
        SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let snapshot = snapshot_manager
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let tag_manager = TagManager::new(table.file_io().clone(), table.location().to_string());
    tag_manager
        .create("partition_branch_base", &snapshot)
        .await
        .unwrap();
    let branch_manager = BranchManager::new(table.file_io().clone(), table.location().to_string());
    branch_manager
        .create_branch_from_tag("b1", "partition_branch_base")
        .await
        .unwrap();

    sql_context
        .sql("INSERT INTO paimon.default.branch_partition_orders VALUES (2, 'main')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(
        collect_string_column(
            &sql_context,
            "SELECT \"partition\" FROM paimon.default.branch_partition_orders$partitions",
            "partition",
        )
        .await,
        vec!["id=1".to_string(), "id=2".to_string()]
    );
    catalog.take_partition_identifiers();

    assert_eq!(
        collect_string_column(
            &sql_context,
            "SELECT created_by FROM paimon.default.branch_partition_orders$branch_b1$partitions",
            "created_by",
        )
        .await,
        vec!["catalog".to_string()]
    );
    assert_eq!(
        catalog.take_partition_identifiers(),
        vec![Identifier::new(
            "default",
            "branch_partition_orders$branch_b1"
        )]
    );

    assert_eq!(
        collect_string_column(
            &sql_context,
            "SELECT \"partition\" FROM paimon.default.branch_partition_orders$branch_main$partitions",
            "partition",
        )
        .await,
        vec!["id=1".to_string(), "id=2".to_string()]
    );
    assert_eq!(
        catalog.take_partition_identifiers(),
        vec![Identifier::new("default", "branch_partition_orders")]
    );

    catalog.set_fail_list_partitions(true);
    assert_eq!(
        collect_string_column(
            &sql_context,
            "SELECT \"partition\" FROM paimon.default.branch_partition_orders$branch_b1$partitions",
            "partition",
        )
        .await,
        vec!["id=1".to_string()]
    );
    assert_eq!(
        catalog.take_partition_identifiers(),
        vec![Identifier::new(
            "default",
            "branch_partition_orders$branch_b1"
        )]
    );

    assert_eq!(
        collect_string_column(
            &sql_context,
            "SELECT \"partition\" FROM paimon.default.branch_partition_orders$partitions \
             VERSION AS OF 'partition_branch_base'",
            "partition",
        )
        .await,
        vec!["id=1".to_string()]
    );
    assert_eq!(
        collect_string_column(
            &sql_context,
            "SELECT \"partition\" FROM paimon.default.branch_partition_orders$branch_b1$partitions \
             VERSION AS OF 'partition_branch_base'",
            "partition",
        )
        .await,
        vec!["id=1".to_string()]
    );
    assert!(catalog.take_partition_identifiers().is_empty());
}

// ======================= DATABASE / SCHEMA =======================

#[tokio::test]
async fn test_show_metadata_scopes_and_patterns() {
    let (_tmp, catalog) = create_test_env();
    let (_other_tmp, other_catalog) = create_test_env();
    let mut ctx = create_sql_context(catalog).await;
    ctx.register_catalog("other", other_catalog).await.unwrap();
    for sql in [
        "CREATE DATABASE analytics",
        "CREATE DATABASE other.analytics",
        "CREATE TABLE analytics.events_a (id INT)",
        "CREATE TABLE analytics.events_b (id INT)",
        "CREATE TABLE analytics.metrics (id INT)",
        "CREATE TABLE other.analytics.events_other (id INT)",
        "CREATE DATABASE \"Mixed.Db\"",
        "CREATE TABLE \"Mixed.Db\".\"O'Reilly\" (id INT)",
    ] {
        ctx.sql(sql).await.unwrap();
    }
    for (sql, column, expected) in [
        ("SHOW CATALOGS LIKE 'paim%'", "catalog_name", vec!["paimon"]),
        (
            "SHOW DATABASES LIKE 'ana%'",
            "database_name",
            vec!["analytics"],
        ),
        (
            "SHOW SCHEMAS IN paimon LIKE 'ana%'",
            "database_name",
            vec!["analytics"],
        ),
        (
            "SHOW TABLES IN analytics LIKE 'events_%'",
            "table_name",
            vec!["events_a", "events_b"],
        ),
        (
            "SHOW TABLES FROM other.analytics",
            "table_name",
            vec!["events_other"],
        ),
        (
            "SHOW TABLES IN analytics ILIKE 'EVENTS_%'",
            "table_name",
            vec!["events_a", "events_b"],
        ),
        (
            "SHOW TABLES IN \"Mixed.Db\" LIKE 'O''Reilly'",
            "table_name",
            vec!["O'Reilly"],
        ),
        (
            "SHOW TABLES IN analytics LIKE 'absent%'",
            "table_name",
            vec![],
        ),
    ] {
        assert_eq!(
            collect_string_column(&ctx, sql, column).await,
            expected,
            "{sql}"
        );
    }
    ctx.sql("USE analytics").await.unwrap();
    assert_eq!(
        collect_string_column(&ctx, "SHOW TABLES LIKE 'events_%'", "table_name").await,
        vec!["events_a", "events_b"]
    );
}

#[tokio::test]
async fn test_show_tables_keeps_metadata_only_listing() {
    let catalog = Arc::new(MetadataListingCatalog::new());
    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog.clone())
        .await
        .unwrap();
    assert_eq!(
        collect_string_column(
            &ctx,
            "SHOW TABLES IN default LIKE 'metadata_%'",
            "table_name"
        )
        .await,
        vec!["metadata_only", "metadata_view"]
    );
    assert_eq!(catalog.get_table_calls(), 0);
}

#[tokio::test]
async fn test_scoped_show_propagates_listing_denials_without_enumerating_databases() {
    let catalog = Arc::new(MetadataListingCatalog::new());
    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog.clone())
        .await
        .unwrap();
    for denied in [&catalog.deny_table_listing, &catalog.deny_view_listing] {
        denied.store(true, Ordering::SeqCst);
        let result = ctx.sql("SHOW TABLES IN default").await;
        let error = match result {
            Err(error) => error,
            Ok(frame) => frame.collect().await.unwrap_err(),
        };
        assert!(error.to_string().contains("Forbidden: list"), "{error}");
        denied.store(false, Ordering::SeqCst);
    }
    catalog.deny_database_listing.store(true, Ordering::SeqCst);
    assert_eq!(
        collect_string_column(&ctx, "SHOW TABLES IN default", "table_name").await,
        vec!["metadata_only", "metadata_view"]
    );
    assert_eq!(catalog.get_table_calls(), 0);
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
    ctx.register_temp_table(
        "default.visible_temp",
        Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap()),
    )
    .unwrap();
    catalog.deny_database_access.store(true, Ordering::SeqCst);
    let result = ctx.sql("SHOW TABLES IN default").await;
    let error = match result {
        Err(error) => error,
        Ok(frame) => frame.collect().await.unwrap_err(),
    };
    assert!(
        error.to_string().contains("Forbidden: get database"),
        "{error}"
    );
}

#[tokio::test]
async fn test_scoped_show_accepts_temp_only_database_and_shadowing() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
    ctx.register_temp_table(
        "scratch.temp_table",
        Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap()),
    )
    .unwrap();
    ctx.sql("CREATE TEMPORARY VIEW scratch.temp_view AS SELECT 1 AS id")
        .await
        .unwrap();
    ctx.sql("SELECT * FROM scratch.temp_view")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        collect_string_column(&ctx, "SHOW TABLES IN scratch", "table_name").await,
        vec!["temp_table", "temp_view"]
    );
    ctx.sql("CREATE TABLE shadow (id INT)").await.unwrap();
    ctx.sql("CREATE TEMPORARY VIEW shadow AS SELECT 1 AS id")
        .await
        .unwrap();
    assert_eq!(
        collect_string_column(&ctx, "SHOW TABLES IN default LIKE 'shadow'", "table_type").await,
        vec!["VIEW"]
    );
}

#[tokio::test]
async fn test_update_and_delete_reject_shadowed_temporary_targets() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    ctx.sql("CREATE TABLE default.shadowed (id INT)")
        .await
        .unwrap();
    ctx.sql("INSERT INTO default.shadowed VALUES (1), (2)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    for kind in ["TABLE", "VIEW"] {
        ctx.sql(&format!(
            "CREATE TEMPORARY {kind} default.shadowed AS SELECT CAST(999 AS INT) AS id"
        ))
        .await
        .unwrap();
        assert_eq!(
            collect_ids(&ctx, "SELECT id FROM shadowed").await,
            vec![999]
        );

        assert_sql_error_contains(
            &ctx,
            "UPDATE shadowed SET id = 10 WHERE id = 1",
            "UPDATE on temporary tables or views is not supported",
        )
        .await;
        assert_sql_error_contains(
            &ctx,
            "DELETE FROM paimon.default.shadowed WHERE id = 2",
            "DELETE on temporary tables or views is not supported",
        )
        .await;

        ctx.sql(&format!("DROP TEMPORARY {kind} default.shadowed"))
            .await
            .unwrap();
        assert_eq!(
            collect_ids(&ctx, "SELECT id FROM shadowed ORDER BY id").await,
            vec![1, 2]
        );
    }
}

#[tokio::test]
async fn test_truncate_rejects_shadowed_temporary_targets() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    ctx.sql("CREATE TABLE default.\"TruncateTarget\" (id INT, pt INT) PARTITIONED BY (pt)")
        .await
        .unwrap();
    ctx.sql("INSERT INTO default.\"TruncateTarget\" VALUES (1, 1), (2, 2)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    for kind in ["TABLE", "VIEW"] {
        ctx.sql(&format!(
            "CREATE TEMPORARY {kind} default.\"TruncateTarget\" AS SELECT CAST(999 AS INT) AS id"
        ))
        .await
        .unwrap();
        assert_eq!(
            collect_ids(&ctx, "SELECT id FROM \"TruncateTarget\"").await,
            vec![999]
        );
        for sql in [
            "TRUNCATE TABLE \"TruncateTarget\"",
            "TRUNCATE TABLE IF EXISTS default.\"TruncateTarget\"",
            "TRUNCATE TABLE paimon.default.\"TruncateTarget\" PARTITION (pt = 1)",
        ] {
            assert_sql_error_contains(
                &ctx,
                sql,
                "TRUNCATE TABLE on temporary tables or views is not supported",
            )
            .await;
        }
        ctx.sql(&format!("DROP TEMPORARY {kind} default.\"TruncateTarget\""))
            .await
            .unwrap();
        assert_eq!(
            collect_ids(&ctx, "SELECT id FROM \"TruncateTarget\"").await,
            vec![1, 2]
        );
    }

    ctx.sql("TRUNCATE TABLE \"TruncateTarget\" PARTITION (pt = 1)")
        .await
        .unwrap();
    assert_eq!(
        collect_ids(&ctx, "SELECT id FROM \"TruncateTarget\"").await,
        vec![2]
    );
    ctx.sql("TRUNCATE TABLE \"TruncateTarget\"").await.unwrap();
    assert!(collect_ids(&ctx, "SELECT id FROM \"TruncateTarget\"")
        .await
        .is_empty());
}

#[tokio::test]
async fn test_alter_and_partition_overwrite_reject_shadowed_temporary_targets() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    ctx.sql(r#"CREATE TABLE default."PartitionTarget" (id INT, pt INT) PARTITIONED BY (pt)"#)
        .await
        .unwrap();
    ctx.sql(r#"INSERT INTO default."PartitionTarget" VALUES (1, 1), (2, 2)"#)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    for kind in ["TABLE", "VIEW"] {
        ctx.sql(&format!(
            r#"CREATE TEMPORARY {kind} default."PartitionTarget" AS SELECT CAST(999 AS INT) AS id"#
        ))
        .await
        .unwrap();
        assert_eq!(
            collect_ids(&ctx, r#"SELECT id FROM "PartitionTarget""#).await,
            vec![999]
        );
        for (sql, operation) in [
            (
                r#"INSERT OVERWRITE paimon.default."PartitionTarget" PARTITION (pt = 1) SELECT 8"#,
                "INSERT OVERWRITE",
            ),
            (
                r#"ALTER TABLE "PartitionTarget" DROP COLUMN id"#,
                "ALTER TABLE",
            ),
            (
                r#"ALTER TABLE "PartitionTarget" DROP PARTITION (pt = 1)"#,
                "ALTER TABLE",
            ),
            (
                r#"ALTER TABLE IF EXISTS default."PartitionTarget" DROP PARTITION (pt = 1)"#,
                "ALTER TABLE",
            ),
            (
                r#"ALTER TABLE paimon.default."PartitionTarget" DROP IF EXISTS PARTITION (pt = 1)"#,
                "ALTER TABLE",
            ),
        ] {
            assert_sql_error_contains(
                &ctx,
                sql,
                &format!("{operation} on temporary tables or views is not supported"),
            )
            .await;
        }
        ctx.sql(&format!(
            r#"DROP TEMPORARY {kind} default."PartitionTarget""#
        ))
        .await
        .unwrap();
        assert_eq!(
            collect_ids(&ctx, r#"SELECT id FROM "PartitionTarget" ORDER BY id"#).await,
            vec![1, 2]
        );
    }

    ctx.sql(r#"INSERT OVERWRITE "PartitionTarget" PARTITION (pt = 1) SELECT 8"#)
        .await
        .unwrap();
    assert_eq!(
        collect_ids(&ctx, r#"SELECT id FROM "PartitionTarget" ORDER BY id"#).await,
        vec![2, 8]
    );
    ctx.sql(r#"ALTER TABLE "PartitionTarget" DROP PARTITION (pt = 1)"#)
        .await
        .unwrap();
    assert_eq!(
        collect_ids(&ctx, r#"SELECT id FROM "PartitionTarget""#).await,
        vec![2]
    );
}

#[tokio::test]
async fn test_partition_overwrite_rejects_unsupported_clauses_before_writing() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    ctx.sql("CREATE TABLE t (id INT, pt INT) PARTITIONED BY (pt)")
        .await
        .unwrap();
    ctx.sql("INSERT INTO t VALUES (1, 1), (2, 2)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    for (sql, error) in [
        (
            "INSERT OVERWRITE t PARTITION (pt = 1) SELECT 7 RETURNING id",
            "RETURNING is not supported in INSERT OVERWRITE PARTITION",
        ),
        (
            "INSERT OVERWRITE t PARTITION (pt = 1) OUTPUT inserted.id SELECT 7",
            "OUTPUT is not supported in INSERT OVERWRITE PARTITION",
        ),
        (
            "INSERT OVERWRITE t PARTITION (pt = 1) VALUES (7) ON CONFLICT DO NOTHING",
            "ON CONFLICT is not supported in INSERT OVERWRITE PARTITION",
        ),
        (
            "INSERT IGNORE OVERWRITE t PARTITION (pt = 1) VALUES (7)",
            "IGNORE is not supported in INSERT OVERWRITE PARTITION",
        ),
        (
            "INSERT OVERWRITE t PARTITION (pt = 1) VALUES (7) ON DUPLICATE KEY UPDATE id = 8",
            "ON DUPLICATE KEY UPDATE is not supported in INSERT OVERWRITE PARTITION",
        ),
        (
            "INSERT OR IGNORE OVERWRITE t PARTITION (pt = 1) VALUES (7)",
            "OR conflict clause is not supported in INSERT OVERWRITE PARTITION",
        ),
        (
            "REPLACE OVERWRITE t PARTITION (pt = 1) VALUES (7)",
            "REPLACE is not supported in INSERT OVERWRITE PARTITION",
        ),
    ] {
        assert_sql_error_contains(&ctx, sql, error).await;
        assert_eq!(
            collect_ids(&ctx, "SELECT id FROM t WHERE pt = 1").await,
            [1],
            "{sql}"
        );
        assert_eq!(
            collect_ids(&ctx, "SELECT id FROM t WHERE pt = 2").await,
            [2],
            "{sql}"
        );
    }
}

#[tokio::test]
async fn test_scoped_show_accepts_information_schema() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    assert_eq!(
        collect_string_column(
            &ctx,
            "SHOW TABLES IN information_schema LIKE 'tables'",
            "table_name"
        )
        .await,
        vec!["tables"]
    );
    ctx.sql("SET datafusion.catalog.default_schema = 'information_schema'")
        .await
        .unwrap();
    assert_eq!(
        collect_string_column(&ctx, "SHOW TABLES LIKE 'columns'", "table_name").await,
        vec!["columns"]
    );
}

#[tokio::test]
async fn test_show_metadata_rejects_invalid_scope_and_unsupported_modifiers() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    for sql in [
        "SHOW TABLES IN missing_catalog.default",
        "SHOW TABLES IN missing_database",
        "SHOW TABLES IN a.b.c",
        "SHOW FULL TABLES IN default",
        "SHOW TABLES IN default LIMIT 1",
        "SHOW TABLES IN default WHERE table_name = 'x'",
    ] {
        assert!(ctx.sql(sql).await.is_err(), "accepted {sql}");
    }
}

#[tokio::test]
async fn test_database_statements() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context.sql("CREATE DATABASE analytics").await.unwrap();
    sql_context
        .sql("CREATE DATABASE IF NOT EXISTS analytics")
        .await
        .unwrap();

    let databases = collect_string_column(&sql_context, "SHOW DATABASES", "database_name").await;
    assert_eq!(databases, vec!["analytics", "default"]);

    sql_context
        .sql("CREATE TABLE analytics.events (id INT)")
        .await
        .unwrap();
    sql_context
        .sql("DROP DATABASE analytics CASCADE")
        .await
        .unwrap();
    sql_context
        .sql("DROP DATABASE IF EXISTS analytics")
        .await
        .unwrap();

    assert!(!catalog
        .list_databases()
        .await
        .unwrap()
        .contains(&"analytics".to_string()));
}

#[tokio::test]
async fn test_database_statements_reject_unsupported_options() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    assert_sql_error_contains(
        &sql_context,
        "SHOW DATABASES LIMIT 1",
        "SHOW DATABASES options are not supported",
    )
    .await;
    assert_sql_error_contains(
        &sql_context,
        "CREATE DATABASE analytics LOCATION 'file:///tmp/analytics'",
        "CREATE DATABASE options are not supported",
    )
    .await;

    catalog
        .create_database("keep_me", false, Default::default())
        .await
        .unwrap();
    assert_sql_error_contains(
        &sql_context,
        "DROP DATABASE keep_me PURGE",
        "DROP DATABASE options are not supported",
    )
    .await;

    assert!(catalog
        .list_databases()
        .await
        .unwrap()
        .contains(&"keep_me".to_string()));
}

#[tokio::test]
async fn test_use_catalog_qualified_database() {
    let (_tmp1, catalog1) = create_test_env();
    let (_tmp2, catalog2) = create_test_env();
    let mut sql_context = SQLContext::new();
    sql_context
        .register_catalog("cat1", catalog1.clone())
        .await
        .unwrap();
    sql_context
        .register_catalog("cat2", catalog2.clone())
        .await
        .unwrap();

    sql_context
        .sql("CREATE DATABASE cat2.analytics")
        .await
        .unwrap();
    sql_context.sql("USE cat2.analytics").await.unwrap();
    sql_context
        .sql("CREATE TABLE events (id INT)")
        .await
        .unwrap();

    assert!(catalog1.list_tables("analytics").await.is_err());
    assert_eq!(
        catalog2.list_tables("analytics").await.unwrap(),
        vec!["events"]
    );
    assert_sql_error_contains(
        &sql_context,
        "USE missing_database",
        "Database missing_database does not exist",
    )
    .await;
}

#[tokio::test]
async fn test_create_schema() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA should succeed");

    let databases = catalog.list_databases().await.unwrap();
    assert!(
        databases.contains(&"test_db".to_string()),
        "Database test_db should exist after CREATE SCHEMA"
    );
}

#[tokio::test]
async fn test_drop_schema() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("drop_me", false, Default::default())
        .await
        .unwrap();

    sql_context
        .sql("DROP SCHEMA paimon.drop_me CASCADE")
        .await
        .expect("DROP SCHEMA should succeed");

    let databases = catalog.list_databases().await.unwrap();
    assert!(
        !databases.contains(&"drop_me".to_string()),
        "Database drop_me should not exist after DROP SCHEMA"
    );
}

#[tokio::test]
async fn test_schema_names_via_catalog_provider() {
    let (_tmp, catalog) = create_test_env();
    let provider = PaimonCatalogProvider::new(
        None,
        catalog.clone(),
        Default::default(),
        Default::default(),
        None,
    );

    catalog
        .create_database("db_a", false, Default::default())
        .await
        .unwrap();
    catalog
        .create_database("db_b", false, Default::default())
        .await
        .unwrap();

    let names = provider.schema_names();
    assert!(names.contains(&"db_a".to_string()));
    assert!(names.contains(&"db_b".to_string()));
}

// ======================= CREATE TABLE =======================

#[tokio::test]
async fn test_create_table() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    sql_context
        .sql(
            "CREATE TABLE paimon.mydb.users (
                id INT NOT NULL,
                name STRING,
                age INT,
                PRIMARY KEY (id)
            )",
        )
        .await
        .expect("CREATE TABLE should succeed");

    let tables = catalog.list_tables("mydb").await.unwrap();
    assert!(
        tables.contains(&"users".to_string()),
        "Table users should exist after CREATE TABLE"
    );

    // Verify schema
    let table = catalog
        .get_table(&Identifier::new("mydb", "users"))
        .await
        .unwrap();
    let schema = table.schema();
    assert_eq!(schema.fields().len(), 3);
    assert_eq!(schema.primary_keys(), &["id"]);
}

#[tokio::test]
async fn test_create_table_with_blob_type() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    sql_context
        .sql(
            "CREATE TABLE paimon.mydb.assets (
                id INT NOT NULL,
                payload BLOB
            ) WITH (
                'data-evolution.enabled' = 'true',
                'row-tracking.enabled' = 'true'
            )",
        )
        .await
        .expect("CREATE TABLE with BLOB should succeed");

    let table = catalog
        .get_table(&Identifier::new("mydb", "assets"))
        .await
        .unwrap();
    let schema = table.schema();
    assert_eq!(schema.fields().len(), 2);
    assert!(schema.primary_keys().is_empty());
    assert_eq!(
        *schema.fields()[1].data_type(),
        DataType::Blob(BlobType::new())
    );
}

#[tokio::test]
async fn test_create_table_with_partition() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    sql_context
        .sql(
            "CREATE TABLE paimon.mydb.events (
                id INT NOT NULL,
                name STRING,
                dt STRING,
                PRIMARY KEY (id, dt)
            ) PARTITIONED BY (dt)
            WITH ('bucket' = '2')",
        )
        .await
        .expect("CREATE TABLE with partition should succeed");

    let table = catalog
        .get_table(&Identifier::new("mydb", "events"))
        .await
        .unwrap();
    let schema = table.schema();
    assert_eq!(schema.partition_keys(), &["dt"]);
    assert_eq!(schema.primary_keys(), &["id", "dt"]);
    assert_eq!(
        schema.options().get("bucket"),
        Some(&"2".to_string()),
        "Table option 'bucket' should be preserved"
    );
}

#[tokio::test]
async fn test_create_table_partitioned_by_rejects_typed_columns() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    let err = sql_context
        .sql(
            "CREATE TABLE paimon.mydb.events (
                id INT NOT NULL,
                dt STRING
            ) PARTITIONED BY (dt STRING)",
        )
        .await
        .expect_err("PARTITIONED BY with typed columns should fail");

    let msg = err.to_string();
    assert!(
        msg.contains("should not specify a type"),
        "unexpected error: {msg}"
    );
}

#[tokio::test]
async fn test_create_table_if_not_exists() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    let sql = "CREATE TABLE IF NOT EXISTS paimon.mydb.t1 (
        id INT NOT NULL
    )";

    // First create should succeed
    sql_context
        .sql(sql)
        .await
        .expect("First CREATE should succeed");

    // Second create with IF NOT EXISTS should also succeed
    sql_context
        .sql(sql)
        .await
        .expect("Second CREATE with IF NOT EXISTS should succeed");
}

#[tokio::test]
async fn test_create_external_table_rejected() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    let result = sql_context
        .sql(
            "CREATE EXTERNAL TABLE paimon.mydb.bad (
                id INT NOT NULL
            ) STORED AS PARQUET
            LOCATION '/some/path'",
        )
        .await;

    assert!(result.is_err(), "CREATE EXTERNAL TABLE should be rejected");
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("CREATE EXTERNAL TABLE is not supported"),
        "Error should mention CREATE EXTERNAL TABLE is not supported, got: {err_msg}"
    );
}

// ======================= CREATE TABLE with complex types =======================

#[tokio::test]
async fn test_create_table_with_array_and_map() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    sql_context
        .sql(
            "CREATE TABLE paimon.mydb.complex_types (
                id INT NOT NULL,
                tags ARRAY<STRING>,
                props MAP(STRING, INT),
                PRIMARY KEY (id)
            )",
        )
        .await
        .expect("CREATE TABLE with ARRAY and MAP should succeed");

    let table = catalog
        .get_table(&Identifier::new("mydb", "complex_types"))
        .await
        .unwrap();
    let schema = table.schema();
    assert_eq!(schema.fields().len(), 3);
    assert_eq!(schema.primary_keys(), &["id"]);

    // Verify ARRAY<STRING> column
    let tags_field = &schema.fields()[1];
    assert_eq!(tags_field.name(), "tags");
    assert_eq!(
        *tags_field.data_type(),
        DataType::Array(ArrayType::new(
            DataType::VarChar(VarCharType::string_type())
        ))
    );

    // Verify MAP(STRING, INT) column
    let props_field = &schema.fields()[2];
    assert_eq!(props_field.name(), "props");
    assert_eq!(
        *props_field.data_type(),
        DataType::Map(MapType::new(
            DataType::VarChar(VarCharType::string_type())
                .copy_with_nullable(false)
                .unwrap(),
            DataType::Int(IntType::new()),
        ))
    );
}

#[tokio::test]
async fn test_create_table_with_row_type() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    sql_context
        .sql(
            "CREATE TABLE paimon.mydb.row_table (
                id INT NOT NULL,
                address STRUCT<city STRING, zip INT>,
                PRIMARY KEY (id)
            )",
        )
        .await
        .expect("CREATE TABLE with STRUCT should succeed");

    let table = catalog
        .get_table(&Identifier::new("mydb", "row_table"))
        .await
        .unwrap();
    let schema = table.schema();
    assert_eq!(schema.fields().len(), 2);

    // Verify STRUCT<city STRING, zip INT> column
    let address_field = &schema.fields()[1];
    assert_eq!(address_field.name(), "address");
    if let DataType::Row(row) = address_field.data_type() {
        assert_eq!(row.fields().len(), 2);
        assert_eq!(row.fields()[0].name(), "city");
        assert!(matches!(row.fields()[0].data_type(), DataType::VarChar(_)));
        assert_eq!(row.fields()[1].name(), "zip");
        assert!(matches!(row.fields()[1].data_type(), DataType::Int(_)));
    } else {
        panic!("expected Row type for address column");
    }
}

// ======================= DROP TABLE =======================

#[tokio::test]
async fn test_drop_table() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    // Create a table first
    let schema = paimon::spec::Schema::builder()
        .column(
            "id",
            paimon::spec::DataType::Int(paimon::spec::IntType::new()),
        )
        .build()
        .unwrap();
    catalog
        .create_table(&Identifier::new("mydb", "to_drop"), schema, false)
        .await
        .unwrap();

    assert!(catalog
        .list_tables("mydb")
        .await
        .unwrap()
        .contains(&"to_drop".to_string()));

    sql_context
        .sql("DROP TABLE paimon.mydb.to_drop")
        .await
        .expect("DROP TABLE should succeed");

    assert!(
        !catalog
            .list_tables("mydb")
            .await
            .unwrap()
            .contains(&"to_drop".to_string()),
        "Table should not exist after DROP TABLE"
    );
}

#[tokio::test]
async fn test_drop_table_resolves_each_catalog() {
    let (_tmp1, catalog1) = create_test_env();
    let (_tmp2, catalog2) = create_test_env();
    let mut ctx = SQLContext::new();
    ctx.register_catalog("cat1", catalog1.clone())
        .await
        .unwrap();
    ctx.register_catalog("cat2", catalog2.clone())
        .await
        .unwrap();

    for sql in [
        "CREATE TABLE cat1.default.a (id INT)",
        "CREATE TABLE cat1.default.b (id INT)",
        "CREATE TABLE cat2.default.b (id INT)",
    ] {
        ctx.sql(sql).await.unwrap();
    }

    ctx.sql("DROP TABLE cat1.default.a, cat2.default.b")
        .await
        .unwrap();
    assert_eq!(catalog1.list_tables("default").await.unwrap(), vec!["b"]);
    assert!(catalog2.list_tables("default").await.unwrap().is_empty());

    assert_sql_error_contains(
        &ctx,
        "DROP TABLE cat1.default.b, missing.default.b",
        "Unknown catalog 'missing'",
    )
    .await;
    assert_eq!(catalog1.list_tables("default").await.unwrap(), vec!["b"]);
}

// ======================= ALTER TABLE =======================

#[tokio::test]
async fn test_create_and_alter_reject_blank_column_names() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    ctx.sql("CREATE DATABASE paimon.blank_names").await.unwrap();

    let expected = "Field names must contain at least one non-whitespace character";
    for (table, column) in [("empty_name", ""), ("space_name", " ")] {
        let sql = format!(
            "CREATE TABLE paimon.blank_names.{table} (id INT, \"{column}\" INT, PRIMARY KEY (id)) \
             WITH ('bucket'='1', 'merge-engine'='partial-update')"
        );
        assert_sql_error_contains(&ctx, &sql, expected).await;
        assert!(catalog.list_tables("blank_names").await.unwrap().is_empty());
    }

    ctx.sql("CREATE TABLE paimon.blank_names.t (id INT, amount INT)")
        .await
        .unwrap();
    let identifier = Identifier::new("blank_names", "t");
    let original = catalog.get_table(&identifier).await.unwrap();

    for sql in [
        "ALTER TABLE paimon.blank_names.t ADD COLUMN \"\" INT",
        "ALTER TABLE paimon.blank_names.t RENAME COLUMN amount TO \" \"",
    ] {
        assert_sql_error_contains(&ctx, sql, expected).await;
        let reopened = catalog.get_table(&identifier).await.unwrap();
        assert_eq!(reopened.schema(), original.schema());
    }
}

#[tokio::test]
async fn test_alter_table_add_column() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    let schema = paimon::spec::Schema::builder()
        .column(
            "id",
            paimon::spec::DataType::Int(paimon::spec::IntType::new()),
        )
        .column(
            "name",
            paimon::spec::DataType::VarChar(paimon::spec::VarCharType::string_type()),
        )
        .build()
        .unwrap();
    catalog
        .create_table(&Identifier::new("mydb", "alter_test"), schema, false)
        .await
        .unwrap();

    sql_context
        .sql("ALTER TABLE paimon.mydb.alter_test ADD COLUMN age INT")
        .await
        .expect("ALTER TABLE ADD COLUMN should succeed");

    // The new column is appended to the table schema.
    let table = catalog
        .get_table(&Identifier::new("mydb", "alter_test"))
        .await
        .unwrap();
    let names: Vec<&str> = table.schema().fields().iter().map(|f| f.name()).collect();
    assert_eq!(names, vec!["id", "name", "age"]);
}

async fn column_names(catalog: &Arc<FileSystemCatalog>, table: &str) -> Vec<String> {
    let table = catalog
        .get_table(&Identifier::new("mydb", table))
        .await
        .unwrap();
    table
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().to_string())
        .collect()
}

#[tokio::test]
async fn test_alter_table_add_column_position() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    for sql in [
        "CREATE SCHEMA paimon.mydb",
        "CREATE TABLE paimon.mydb.t (id INT, \"Name\" STRING)",
        "INSERT INTO paimon.mydb.t VALUES (1, 'a')",
        "ALTER TABLE paimon.mydb.t ADD COLUMN age INT AFTER ID",
        "ALTER TABLE paimon.mydb.t ADD COLUMN dt STRING FIRST, ADD COLUMN city STRING AFTER \"Name\"",
        "ALTER TABLE paimon.mydb.t ADD COLUMN zip INT",
    ] {
        exec(&sql_context, sql).await;
    }
    assert_eq!(
        column_names(&catalog, "t").await,
        ["dt", "id", "age", "Name", "city", "zip"]
    );

    // Existing rows keep their values in the moved columns.
    let batches = sql_context
        .sql("SELECT * FROM paimon.mydb.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    datafusion::assert_batches_eq!(
        [
            "+----+----+-----+------+------+-----+",
            "| dt | id | age | Name | city | zip |",
            "+----+----+-----+------+------+-----+",
            "|    | 1  |     | a    |      |     |",
            "+----+----+-----+------+------+-----+",
        ],
        &batches
    );

    let error = sql_context
        .sql("ALTER TABLE paimon.mydb.t ADD COLUMN x INT AFTER missing")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("missing"), "{error}");
}

#[tokio::test]
async fn test_alter_table_column_existence_guards() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    for sql in [
        "CREATE SCHEMA paimon.mydb",
        "CREATE TABLE paimon.mydb.t (id INT, name STRING)",
        "ALTER TABLE paimon.mydb.t ADD COLUMN IF NOT EXISTS NAME INT",
        "ALTER TABLE paimon.mydb.t DROP COLUMN IF EXISTS missing",
        "ALTER TABLE IF EXISTS paimon.mydb.missing DROP COLUMN IF EXISTS name",
    ] {
        exec(&sql_context, sql).await;
    }
    assert_eq!(column_names(&catalog, "t").await, ["id", "name"]);
    let table = catalog
        .get_table(&Identifier::new("mydb", "t"))
        .await
        .unwrap();
    assert_eq!(table.schema().id(), 0);

    // The guards see the earlier operations of the same statement.
    for sql in [
        "ALTER TABLE paimon.mydb.t ADD COLUMN IF NOT EXISTS age INT, ADD COLUMN IF NOT EXISTS age INT",
        "ALTER TABLE paimon.mydb.t DROP COLUMN IF EXISTS name, ADD COLUMN IF NOT EXISTS name INT",
        "ALTER TABLE paimon.mydb.t RENAME COLUMN age TO years, DROP COLUMN IF EXISTS age",
    ] {
        exec(&sql_context, sql).await;
    }
    assert_eq!(column_names(&catalog, "t").await, ["id", "years", "name"]);

    for sql in [
        "ALTER TABLE paimon.mydb.t ADD COLUMN name INT",
        "ALTER TABLE paimon.mydb.t DROP COLUMN missing",
        "ALTER TABLE paimon.mydb.missing ADD COLUMN IF NOT EXISTS x INT",
    ] {
        assert!(sql_context.sql(sql).await.is_err(), "{sql}");
    }
}

#[tokio::test]
async fn test_alter_table_update_column_type_and_nullability() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    let identifier = Identifier::new("mydb", "alter_column_test");

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();
    let schema = paimon::spec::Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .option("alter-column-null-to-not-null.disabled", "false")
        .build()
        .unwrap();
    catalog
        .create_table(&identifier, schema, false)
        .await
        .unwrap();

    sql_context
        .sql("ALTER TABLE mydb.alter_column_test ALTER COLUMN value SET NOT NULL")
        .await
        .expect("ALTER COLUMN SET NOT NULL should succeed");
    let table = catalog.get_table(&identifier).await.unwrap();
    assert!(!table.schema().fields()[1].data_type().is_nullable());

    sql_context
        .sql("ALTER TABLE mydb.alter_column_test ALTER COLUMN value TYPE BIGINT")
        .await
        .expect("ALTER COLUMN TYPE should succeed");
    let table = catalog.get_table(&identifier).await.unwrap();
    assert!(matches!(
        table.schema().fields()[1].data_type(),
        DataType::BigInt(_)
    ));
    assert!(!table.schema().fields()[1].data_type().is_nullable());

    sql_context
        .sql("ALTER TABLE mydb.alter_column_test ALTER COLUMN value DROP NOT NULL")
        .await
        .expect("ALTER COLUMN DROP NOT NULL should succeed");
    let table = catalog.get_table(&identifier).await.unwrap();
    assert!(table.schema().fields()[1].data_type().is_nullable());
}

#[tokio::test]
async fn test_alter_bucket_key_rename() {
    assert_bucket_key_rename("RENAME COLUMN b TO c").await;
}

#[tokio::test]
async fn test_alter_bucket_key_rename_with_name_reuse() {
    assert_bucket_key_rename("RENAME COLUMN b TO c, RENAME COLUMN other TO b").await;
}

async fn assert_bucket_key_rename(renames: &str) {
    fn bucket_key_ids(schema: &paimon::spec::TableSchema) -> Vec<i32> {
        let fields = schema.fields();
        schema
            .bucket_keys()
            .iter()
            .map(|key| fields.iter().find(|f| f.name() == key).unwrap().id())
            .collect()
    }

    for keys in ["a,b", "a, b"] {
        let (_tmp, catalog) = create_test_env();
        let ctx = create_sql_context(catalog.clone()).await;
        common::exec(&ctx, "CREATE SCHEMA paimon.db").await;
        common::exec(
            &ctx,
            &format!(
                "CREATE TABLE paimon.db.t (
                    a INT, b INT, other INT, v INT, PRIMARY KEY (a, b, other)
                ) WITH ('bucket' = '4', 'bucket-key' = '{keys}')"
            ),
        )
        .await;
        common::exec(&ctx, "INSERT INTO paimon.db.t VALUES (1, 2, 8, 100)").await;
        let id = Identifier::new("db", "t");
        let original = catalog.get_table(&id).await.unwrap();
        assert_eq!(bucket_key_ids(original.schema()), [0, 1]);
        common::exec(&ctx, &format!("ALTER TABLE paimon.db.t {renames}")).await;

        // With four buckets, (1, 2) and (1, 8) route the same primary key to different buckets.
        let reopened = create_sql_context(catalog.clone()).await;
        let table = catalog.get_table(&id).await.unwrap();
        common::exec(&reopened, "INSERT INTO paimon.db.t VALUES (1, 2, 8, 999)").await;
        let values = collect_ids(&reopened, "SELECT v AS id FROM paimon.db.t").await;
        assert_eq!(
            (bucket_key_ids(table.schema()), values),
            (bucket_key_ids(original.schema()), vec![999]),
            "bucket-key = '{keys}', {renames}"
        );
    }
}

#[tokio::test]
async fn test_alter_column_preserves_quoted_identifier() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.mydb")
        .await
        .expect("CREATE SCHEMA should succeed");
    sql_context
        .sql(
            "CREATE TABLE paimon.mydb.quoted_column (
                id INT,
                \"MixedCase\" INT
            )",
        )
        .await
        .expect("CREATE TABLE should preserve the quoted column name");

    sql_context
        .sql(
            "ALTER TABLE paimon.mydb.quoted_column
             ALTER COLUMN \"MixedCase\" TYPE BIGINT",
        )
        .await
        .expect("ALTER COLUMN should resolve the quoted column name");

    let table = catalog
        .get_table(&Identifier::new("mydb", "quoted_column"))
        .await
        .unwrap();
    let field = table
        .schema()
        .fields()
        .iter()
        .find(|field| field.name() == "MixedCase")
        .expect("quoted column should retain its exact name");
    assert!(matches!(field.data_type(), DataType::BigInt(_)));
}

#[tokio::test]
async fn test_alter_sequence_field_rename() {
    assert_sequence_field_rename("RENAME COLUMN ts TO stamp").await;
}

#[tokio::test]
async fn test_alter_sequence_field_rename_with_name_reuse() {
    assert_sequence_field_rename("RENAME COLUMN ts TO stamp, RENAME COLUMN other_ts TO ts").await;
}

async fn assert_sequence_field_rename(renames: &str) {
    for sequence_fields in ["t0,ts", "t0, ts"] {
        let (_tmp, catalog) = create_test_env();
        let ctx = create_sql_context(catalog.clone()).await;
        create_sequence_field_test_table(&ctx, "ts INT, other_ts INT", sequence_fields).await;
        common::exec(&ctx, &format!("ALTER TABLE paimon.db.events {renames}")).await;

        let reopened = create_sql_context(catalog.clone()).await;
        let batches = reopened
            .sql("SELECT stamp, amount FROM paimon.db.events")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            [
                "+-------+--------+",
                "| stamp | amount |",
                "+-------+--------+",
                "| 10    | 100    |",
                "+-------+--------+"
            ],
            &batches
        );

        let table = catalog
            .get_table(&Identifier::new("db", "events"))
            .await
            .unwrap();
        assert_eq!(table.schema().id(), 1);
        assert_eq!(table.schema().options()["sequence.field"], "t0,stamp");
    }
}

async fn create_sequence_field_test_table(ctx: &SQLContext, columns: &str, sequence_fields: &str) {
    common::exec(ctx, "CREATE SCHEMA paimon.db").await;
    common::exec(
        ctx,
        &format!(
            "CREATE TABLE paimon.db.events (
                id INT, t0 INT, {columns}, amount INT, PRIMARY KEY (id)
            ) WITH ('bucket'='1', 'merge-engine'='partial-update',
                    'sequence.field'='{sequence_fields}')"
        ),
    )
    .await;
    common::exec(
        ctx,
        "INSERT INTO paimon.db.events VALUES (1, 5, 10, 1, 100)",
    )
    .await;
    common::exec(
        ctx,
        "INSERT INTO paimon.db.events VALUES (1, 5, 9, 99, 900)",
    )
    .await;
}

#[tokio::test]
async fn test_alter_sequence_field_rename_through_empty_alias() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    create_sequence_field_test_table(&ctx, "ts INT, other_ts INT", "t0,").await;

    // Both rows have t0 = 5. Adding ts as a tie-breaker would select amount = 100.
    common::exec(
        &ctx,
        r#"ALTER TABLE paimon.db.events RENAME COLUMN ts TO "", RENAME COLUMN "" TO stamp"#,
    )
    .await;
    let table = catalog
        .get_table(&Identifier::new("db", "events"))
        .await
        .unwrap();
    assert_eq!(table.schema().core_options().sequence_fields(), ["t0"]);

    let reopened = create_sql_context(catalog).await;
    let batches = reopened
        .sql("SELECT stamp, amount FROM paimon.db.events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    datafusion::assert_batches_eq!(
        [
            "+-------+--------+",
            "| stamp | amount |",
            "+-------+--------+",
            "| 9     | 900    |",
            "+-------+--------+"
        ],
        &batches
    );
}

#[tokio::test]
async fn test_alter_sequence_field_rename_preserves_nbsp_bindings() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    let nbsp_ts = "\u{a0}ts";
    let nbsp_stamp = "\u{a0}stamp";
    let sequence_fields = format!("t0,{nbsp_ts}");
    create_sequence_field_test_table(
        &ctx,
        &format!("\"{nbsp_ts}\" INT, ts INT"),
        &sequence_fields,
    )
    .await;

    let identifier = Identifier::new("db", "events");
    // Java String.trim keeps NBSP, so renaming the plain column cannot change the binding.
    common::exec(
        &ctx,
        "ALTER TABLE paimon.db.events RENAME COLUMN ts TO stamp",
    )
    .await;
    let table = catalog.get_table(&identifier).await.unwrap();
    assert_eq!(table.schema().id(), 1);
    assert_eq!(table.schema().options()["sequence.field"], sequence_fields);

    common::exec(
        &ctx,
        &format!("ALTER TABLE paimon.db.events RENAME COLUMN \"{nbsp_ts}\" TO \"{nbsp_stamp}\""),
    )
    .await;
    let table = catalog.get_table(&identifier).await.unwrap();
    assert_eq!(table.schema().id(), 2);
    assert_eq!(
        table.schema().options()["sequence.field"],
        format!("t0,{nbsp_stamp}")
    );

    let reopened = create_sql_context(catalog).await;
    let batches = reopened
        .sql(&format!(
            "SELECT \"{nbsp_stamp}\" AS seq, stamp, amount FROM paimon.db.events"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    datafusion::assert_batches_eq!(
        [
            "+-----+-------+--------+",
            "| seq | stamp | amount |",
            "+-----+-------+--------+",
            "| 10  | 1     | 100    |",
            "+-----+-------+--------+"
        ],
        &batches
    );
}

#[tokio::test]
async fn test_alter_sequence_field_rename_rejects_java_control_character() {
    for other_column in ["other_ts", "stamp"] {
        let (_tmp, catalog) = create_test_env();
        let ctx = create_sql_context(catalog.clone()).await;
        create_sequence_field_test_table(&ctx, &format!("ts INT, {other_column} INT"), "t0, ts")
            .await;

        // Java trims U+001C, so it would see a missing column or the other field.
        assert_sql_error_contains(
            &ctx,
            "ALTER TABLE paimon.db.events RENAME COLUMN ts TO \"\u{1c}stamp\"",
            "Cannot represent column '\u{1c}stamp' in 'sequence.field'",
        )
        .await;
        let table = catalog
            .get_table(&Identifier::new("db", "events"))
            .await
            .unwrap();
        assert_eq!(table.schema().id(), 0);
        assert_eq!(table.schema().options()["sequence.field"], "t0, ts");

        let reopened = create_sql_context(catalog).await;
        let batches = reopened
            .sql("SELECT ts, amount FROM paimon.db.events")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            [
                "+----+--------+",
                "| ts | amount |",
                "+----+--------+",
                "| 10 | 100    |",
                "+----+--------+"
            ],
            &batches
        );
    }
}

#[tokio::test]
async fn test_alter_sequence_field_rename_preserves_nested_key() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    common::exec(&ctx, "CREATE SCHEMA paimon.db").await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.db.events (
            id INT, t0 INT, ts INT, items ARRAY<STRUCT<ts INT, stamp INT>>, PRIMARY KEY (id)
        ) WITH ('bucket'='1', 'merge-engine'='aggregation', 'sequence.field'='t0, ts',
                'fields.items.aggregate-function'='nested_update', 'fields.items.nested-key'='ts')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.db.events VALUES (1, 0, 10, ARRAY[NAMED_STRUCT('ts', 7, 'stamp', 100)])",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.db.events VALUES (1, 0, 11, ARRAY[NAMED_STRUCT('ts', 7, 'stamp', 200)])",
    )
    .await;

    let query = "SELECT items FROM paimon.db.events";
    let before = ctx.sql(query).await.unwrap().collect().await.unwrap();
    common::exec(
        &ctx,
        "ALTER TABLE paimon.db.events RENAME COLUMN ts TO stamp",
    )
    .await;

    let table = catalog
        .get_table(&Identifier::new("db", "events"))
        .await
        .unwrap();
    assert_eq!(table.schema().options()["fields.items.nested-key"], "ts");
    let reopened = create_sql_context(catalog).await;
    let after = reopened.sql(query).await.unwrap().collect().await.unwrap();
    assert_eq!(after, before);
}

#[tokio::test]
async fn test_alter_table_rename() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    let schema = paimon::spec::Schema::builder()
        .column(
            "id",
            paimon::spec::DataType::Int(paimon::spec::IntType::new()),
        )
        .build()
        .unwrap();
    catalog
        .create_table(&Identifier::new("mydb", "old_name"), schema, false)
        .await
        .unwrap();

    sql_context
        .sql("ALTER TABLE mydb.old_name RENAME TO new_name")
        .await
        .expect("ALTER TABLE RENAME should succeed");

    let tables = catalog.list_tables("mydb").await.unwrap();
    assert!(
        !tables.contains(&"old_name".to_string()),
        "old_name should not exist after rename"
    );
    assert!(
        tables.contains(&"new_name".to_string()),
        "new_name should exist after rename"
    );
}

#[tokio::test]
async fn test_alter_table_rename_qualified_target() {
    let (_tmp, catalog) = create_test_env();
    let mut sql_context = create_sql_context(catalog.clone()).await;
    let (_other_tmp, other) = create_test_env();
    sql_context.register_catalog("other", other).await.unwrap();
    for sql in [
        "CREATE SCHEMA paimon.mydb",
        "CREATE SCHEMA paimon.archive",
        "CREATE TABLE paimon.mydb.t (id INT)",
        "INSERT INTO paimon.mydb.t VALUES (7)",
        "ALTER TABLE paimon.mydb.t RENAME TO mydb.t2",
        "ALTER TABLE paimon.mydb.t2 RENAME TO paimon.mydb.t3",
        "ALTER TABLE paimon.mydb.t3 RENAME TO archive.t4",
    ] {
        exec(&sql_context, sql).await;
    }
    assert!(catalog.list_tables("mydb").await.unwrap().is_empty());
    assert_eq!(catalog.list_tables("archive").await.unwrap(), ["t4"]);
    let rows = sql_context
        .sql("SELECT * FROM paimon.archive.t4")
        .await
        .unwrap()
        .count()
        .await
        .unwrap();
    assert_eq!(rows, 1);

    for target in ["missing.t5", "other.archive.t5", "a.b.c.d"] {
        for if_exists in ["", "IF EXISTS "] {
            let sql = format!("ALTER TABLE {if_exists}paimon.archive.t4 RENAME TO {target}");
            assert!(sql_context.sql(&sql).await.is_err(), "{sql}");
        }
    }
    // IF EXISTS skips a missing source, also if the new database does not exist
    for source in ["archive.no_table", "no_db.no_table"] {
        for target in ["missing.t5", "mydb.t5"] {
            let sql = format!("ALTER TABLE IF EXISTS paimon.{source} RENAME TO {target}");
            exec(&sql_context, &sql).await;
        }
    }
    assert_eq!(catalog.list_tables("archive").await.unwrap(), ["t4"]);
}

#[tokio::test]
async fn test_option_values_with_quotes() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    let table_options = || async {
        let table = catalog
            .get_table(&Identifier::new("mydb", "t"))
            .await
            .unwrap();
        table.schema().options().clone()
    };
    exec(&sql_context, "CREATE SCHEMA paimon.mydb").await;
    exec(
        &sql_context,
        "CREATE TABLE paimon.mydb.t (id INT) WITH ('a' = 'it''s', 'b' = '''', 'c' = 1, 'd' = '')",
    )
    .await;
    let options = table_options().await;
    for (key, value) in [("a", "it's"), ("b", "'"), ("c", "1"), ("d", "")] {
        assert_eq!(options.get(key).map(String::as_str), Some(value), "{key}");
    }

    exec(
        &sql_context,
        "ALTER TABLE paimon.mydb.t SET TBLPROPERTIES ('a' = '''x''', 'c' = 2)",
    )
    .await;
    let options = table_options().await;
    for (key, value) in [("a", "'x'"), ("c", "2")] {
        assert_eq!(options.get(key).map(String::as_str), Some(value), "{key}");
    }
}

#[tokio::test]
async fn test_create_table_like_and_clone_are_rejected() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    exec(&sql_context, "CREATE SCHEMA paimon.mydb").await;
    exec(&sql_context, "CREATE TABLE paimon.mydb.t (id INT)").await;

    for clause in ["LIKE", "CLONE"] {
        let sql = format!("CREATE TABLE paimon.mydb.copy {clause} paimon.mydb.t");
        let error = sql_context.sql(&sql).await.unwrap_err().to_string();
        assert!(
            error.contains(&format!("CREATE TABLE {clause} is not supported")),
            "{error}"
        );
    }
    assert_eq!(catalog.list_tables("mydb").await.unwrap(), ["t"]);
}

#[tokio::test]
async fn test_ddl_context_delegates_select() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();

    let schema = paimon::spec::Schema::builder()
        .column(
            "id",
            paimon::spec::DataType::Int(paimon::spec::IntType::new()),
        )
        .build()
        .unwrap();
    catalog
        .create_table(&Identifier::new("mydb", "t1"), schema, false)
        .await
        .unwrap();

    // SELECT should be delegated to DataFusion
    let df = sql_context
        .sql("SELECT * FROM paimon.mydb.t1")
        .await
        .expect("SELECT should be delegated to DataFusion");

    let batches = df.collect().await.expect("SELECT should execute");
    // Empty table, but should succeed
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 0, "Empty table should return 0 rows");
}

#[tokio::test]
async fn test_sql_with_options_propagates_to_datafusion() {
    let ctx = SQLContext::new();
    let options = SQLOptions::new().with_allow_statements(false);

    for sql in [
        "SET datafusion.execution.batch_size = 1024",
        "RESET datafusion.execution.batch_size",
    ] {
        let error = ctx.sql_with_options(sql, options).await.unwrap_err();
        assert!(error.to_string().contains("Statement not supported"));
    }
}

#[tokio::test]
async fn test_sql_with_options_propagates_to_copy() {
    let temp_dir = TempDir::new().unwrap();
    let destination = temp_dir.path().join("copy.parquet");
    let ctx = SQLContext::new();
    let options = SQLOptions::new().with_allow_dml(false);
    let sql = format!("COPY (VALUES (1)) TO '{}'", destination.display());

    let error = ctx.sql_with_options(&sql, options).await.unwrap_err();

    assert!(
        error.to_string().contains("DML not supported: COPY"),
        "unexpected error: {error}"
    );
    assert!(!destination.exists());
}

#[tokio::test]
async fn test_sql_with_options_propagates_to_explain() {
    let temp_dir = TempDir::new().unwrap();
    let ctx = SQLContext::new();
    let options = SQLOptions::new().with_allow_dml(false);

    for (explain, file_name) in [
        ("EXPLAIN", "explain-copy.parquet"),
        ("EXPLAIN ANALYZE", "explain-analyze-copy.parquet"),
    ] {
        let destination = temp_dir.path().join(file_name);
        let sql = format!("{explain} COPY (VALUES (1)) TO '{}'", destination.display());
        let error = ctx.sql_with_options(&sql, options).await.unwrap_err();

        assert!(
            error.to_string().contains("DML not supported: COPY"),
            "unexpected error: {error}"
        );
        assert!(!destination.exists());
    }
}

// ======================= MULTI-CATALOG =======================

#[tokio::test]
async fn test_multi_catalog_register_and_query() {
    let (_tmp1, catalog1) = create_test_env();
    let (_tmp2, catalog2) = create_test_env();

    let mut ctx = SQLContext::new();
    ctx.register_catalog("cat1", catalog1).await.unwrap();
    ctx.register_catalog("cat2", catalog2).await.unwrap();

    ctx.sql("CREATE SCHEMA cat1.db1").await.unwrap();
    ctx.sql("CREATE SCHEMA cat2.db2").await.unwrap();

    ctx.sql("CREATE TABLE cat1.db1.t (id INT NOT NULL, name STRING, PRIMARY KEY (id))")
        .await
        .unwrap();
    ctx.sql("CREATE TABLE cat2.db2.t (id INT NOT NULL, value STRING, PRIMARY KEY (id))")
        .await
        .unwrap();

    ctx.sql("INSERT INTO cat1.db1.t VALUES (1, 'alice')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ctx.sql("INSERT INTO cat2.db2.t VALUES (2, 'hello')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let batches = ctx
        .sql("SELECT id, name FROM cat1.db1.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);

    let batches = ctx
        .sql("SELECT id, value FROM cat2.db2.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
}

#[tokio::test]
async fn test_set_current_catalog() {
    let (_tmp1, catalog1) = create_test_env();
    let (_tmp2, catalog2) = create_test_env();

    let mut ctx = SQLContext::new();
    ctx.register_catalog("cat1", catalog1).await.unwrap();
    ctx.register_catalog("cat2", catalog2).await.unwrap();

    ctx.sql("CREATE SCHEMA cat1.mydb").await.unwrap();
    ctx.sql("CREATE TABLE cat1.mydb.t (id INT NOT NULL, PRIMARY KEY (id))")
        .await
        .unwrap();

    ctx.set_current_catalog("cat1").await.unwrap();
    ctx.set_current_database("mydb").await.unwrap();

    // Unqualified query should resolve against cat1.mydb
    let df = ctx.sql("SELECT * FROM t").await;
    assert!(
        df.is_ok(),
        "Unqualified table should resolve via current catalog/database"
    );

    // Switching to unknown catalog should fail
    let err = ctx.set_current_catalog("nonexistent").await;
    assert!(err.is_err());
}

#[tokio::test]
async fn test_set_default_catalog_via_datafusion_config() {
    let (_tmp1, catalog1) = create_test_env();
    let (_tmp2, catalog2) = create_test_env();

    let mut ctx = SQLContext::new();
    ctx.register_catalog("cat1", catalog1).await.unwrap();
    ctx.register_catalog("cat2", catalog2).await.unwrap();

    // Create a table in cat2
    ctx.sql("CREATE SCHEMA cat2.mydb").await.unwrap();
    ctx.sql("CREATE TABLE cat2.mydb.t (id INT NOT NULL, name VARCHAR, PRIMARY KEY (id))")
        .await
        .unwrap();
    ctx.sql("INSERT INTO cat2.mydb.t VALUES (1, 'hello')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Switch default catalog via raw DataFusion SET instead of set_current_catalog()
    ctx.sql("SET datafusion.catalog.default_catalog = 'cat2'")
        .await
        .unwrap();
    ctx.set_current_database("mydb").await.unwrap();

    // Unqualified query should now resolve against cat2.mydb
    let batches = ctx
        .sql("SELECT id, name FROM t")
        .await
        .expect("Unqualified table should resolve via DataFusion default_catalog config")
        .collect()
        .await
        .unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 1);

    // DDL on unqualified name should also go to cat2.
    // CREATE TABLE in mydb should succeed because cat2.mydb exists.
    ctx.sql("CREATE TABLE mydb.t2 (id INT NOT NULL, PRIMARY KEY (id))")
        .await
        .expect("CREATE TABLE should resolve against cat2 after SET default_catalog");

    // Verify the table was created in cat2 by querying with fully qualified name
    let df = ctx.sql("SELECT * FROM cat2.mydb.t2").await;
    assert!(
        df.is_ok(),
        "Table t2 should exist in cat2.mydb after unqualified CREATE TABLE"
    );
}

#[tokio::test]
async fn test_first_registered_catalog_is_default() {
    let (_tmp, catalog) = create_test_env();
    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog).await.unwrap();

    ctx.sql("CREATE SCHEMA paimon.mydb").await.unwrap();
    ctx.sql("CREATE TABLE paimon.mydb.t (id INT NOT NULL, PRIMARY KEY (id))")
        .await
        .unwrap();

    ctx.set_current_database("mydb").await.unwrap();

    // Should resolve to paimon.mydb.t without calling set_current_catalog
    let df = ctx.sql("SELECT * FROM t").await;
    assert!(
        df.is_ok(),
        "First registered catalog should be the default for unqualified queries"
    );
}

#[tokio::test]
async fn test_one_part_table_name_uses_current_database() {
    let (_tmp, catalog) = create_test_env();
    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog.clone())
        .await
        .unwrap();

    catalog
        .create_database("mydb", false, Default::default())
        .await
        .unwrap();
    ctx.set_current_database("mydb").await.unwrap();

    // 1-part name: "users" should resolve to paimon.mydb.users
    ctx.sql(
        "CREATE TABLE users (
            id INT NOT NULL,
            name STRING,
            PRIMARY KEY (id)
        )",
    )
    .await
    .expect("CREATE TABLE with 1-part name should succeed");

    let tables = catalog.list_tables("mydb").await.unwrap();
    assert!(
        tables.contains(&"users".to_string()),
        "Table should be created in the current database"
    );

    // SELECT with 1-part name should also work
    let df = ctx.sql("SELECT * FROM users").await;
    assert!(
        df.is_ok(),
        "SELECT with 1-part name should resolve correctly"
    );
}

// ======================= TEMP TABLE =======================

use datafusion::arrow::array::Int32Array;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field as ArrowField};

#[tokio::test]
async fn test_register_temp_table_fully_qualified() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    let schema = Arc::new(Schema::new(vec![ArrowField::new(
        "id",
        ArrowDataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
    )
    .unwrap();

    // Fully qualified: catalog.database.table
    let mem_table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_temp_table("paimon.my_db.my_temp", Arc::new(mem_table))
        .unwrap();

    // Query the temp table via SQL
    let batches = ctx
        .sql("SELECT * FROM paimon.my_db.my_temp")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3);
}

#[tokio::test]
async fn test_register_temp_table_database_qualified() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    let schema = Arc::new(Schema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec![
                Some("alice"),
                Some("bob"),
                Some("charlie"),
                Some("dave"),
            ])),
        ],
    )
    .unwrap();

    // Database-qualified: database.table (uses current catalog)
    let mem_table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_temp_table("my_db.users", Arc::new(mem_table))
        .unwrap();

    let batches = ctx
        .sql("SELECT id, name FROM paimon.my_db.users WHERE id > 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2);
}

#[tokio::test]
async fn test_not_filter_pushdown_keeps_sql_null_semantics() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    catalog
        .create_database("my_db", false, Default::default())
        .await
        .unwrap();
    ctx.sql("CREATE TABLE paimon.my_db.t (id INT, name STRING)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ctx.sql("INSERT INTO paimon.my_db.t VALUES (1, 'one'), (2, 'two'), (NULL, 'nil')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let batches = ctx
        .sql("SELECT id FROM paimon.my_db.t WHERE NOT (id = 1) ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let values = batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column_by_name("id")
                .and_then(|column| {
                    column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::Int32Array>()
                })
                .expect("id column");
            (0..ids.len()).map(|row| ids.value(row)).collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();

    assert_eq!(values, vec![2]);
}

#[tokio::test]
async fn test_register_temp_table_bare() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    // Create a database and set it as current database
    ctx.sql("CREATE DATABASE paimon.my_db").await.unwrap();
    ctx.set_current_database("my_db").await.unwrap();

    let schema = Arc::new(Schema::new(vec![ArrowField::new(
        "id",
        ArrowDataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
    )
    .unwrap();

    // Bare: just table name (uses current catalog + current database)
    let mem_table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_temp_table("my_temp", Arc::new(mem_table))
        .unwrap();

    // Query via paimon.my_db.my_temp
    let batches = ctx
        .sql("SELECT * FROM paimon.my_db.my_temp")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3);
}

#[tokio::test]
async fn test_register_temp_table_unknown_catalog() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    let schema = Arc::new(Schema::new(vec![ArrowField::new(
        "id",
        ArrowDataType::Int32,
        false,
    )]));

    let mem_table = MemTable::try_new(schema, vec![vec![]]).unwrap();
    let result = ctx.register_temp_table("nonexistent.my_db.t", Arc::new(mem_table));
    assert!(result.is_err());
    let err_msg = result.unwrap_err().to_string();
    assert!(err_msg.contains("Unknown catalog"));
}

#[tokio::test]
async fn test_deregister_temp_table() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    let schema = Arc::new(Schema::new(vec![ArrowField::new(
        "id",
        ArrowDataType::Int32,
        false,
    )]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();

    let mem_table = MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap();
    ctx.register_temp_table("paimon.my_db.my_temp", Arc::new(mem_table))
        .unwrap();

    // Deregister with flexible name
    ctx.deregister_temp_table("paimon.my_db.my_temp").unwrap();

    // Query should fail
    let result = ctx.sql("SELECT * FROM paimon.my_db.my_temp").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_multiple_temp_tables_in_same_database() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    let schema1 = Arc::new(Schema::new(vec![ArrowField::new(
        "id",
        ArrowDataType::Int32,
        false,
    )]));
    let batch1 = RecordBatch::try_new(
        schema1.clone(),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .unwrap();

    let schema2 = Arc::new(Schema::new(vec![ArrowField::new(
        "value",
        ArrowDataType::Int32,
        false,
    )]));
    let batch2 = RecordBatch::try_new(
        schema2.clone(),
        vec![Arc::new(Int32Array::from(vec![10, 20, 30]))],
    )
    .unwrap();

    let mem_table = MemTable::try_new(schema1, vec![vec![batch1]]).unwrap();
    ctx.register_temp_table("my_db.t1", Arc::new(mem_table))
        .unwrap();
    let mem_table = MemTable::try_new(schema2, vec![vec![batch2]]).unwrap();
    ctx.register_temp_table("my_db.t2", Arc::new(mem_table))
        .unwrap();

    // Both should be queryable
    let rows1 = ctx
        .sql("SELECT * FROM paimon.my_db.t1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .iter()
        .map(|b| b.num_rows())
        .sum::<usize>();
    assert_eq!(rows1, 2);

    let rows2 = ctx
        .sql("SELECT * FROM paimon.my_db.t2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .iter()
        .map(|b| b.num_rows())
        .sum::<usize>();
    assert_eq!(rows2, 3);
}

use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::record_batch::RecordBatch;

#[tokio::test]
async fn test_create_temporary_table_as_select() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    // Create a temporary table via SQL
    ctx.sql("CREATE TEMPORARY TABLE paimon.my_db.source AS SELECT * FROM (VALUES (1, 'alice'), (2, 'bob')) AS t(id, name)")
        .await
        .unwrap();

    // Query the temporary table
    let batches = ctx
        .sql("SELECT * FROM paimon.my_db.source ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
}

#[tokio::test]
async fn test_drop_temporary_table() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    // Create a temporary table
    ctx.sql("CREATE TEMPORARY TABLE paimon.my_db.source AS SELECT * FROM (VALUES (1, 'alice'), (2, 'bob')) AS t(id, name)")
        .await
        .unwrap();

    // Verify it exists
    let batches = ctx
        .sql("SELECT * FROM paimon.my_db.source ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);

    // Drop it
    ctx.sql("DROP TEMPORARY TABLE paimon.my_db.source")
        .await
        .unwrap();

    // Verify it no longer exists
    let result = ctx.sql("SELECT * FROM paimon.my_db.source").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_drop_temporary_table_if_exists() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    // DROP TEMPORARY TABLE on non-existent table with IF EXISTS should succeed
    ctx.sql("DROP TEMPORARY TABLE IF EXISTS paimon.my_db.nonexistent")
        .await
        .unwrap();

    // Without IF EXISTS, it should fail
    let result = ctx
        .sql("DROP TEMPORARY TABLE paimon.my_db.nonexistent")
        .await;
    assert!(result.is_err());
}

// ======================= TEMP VIEW =======================

#[tokio::test]
async fn test_create_temporary_view_fully_qualified() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    let schema = Arc::new(Schema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("alice"), Some("bob")])),
        ],
    )
    .unwrap();
    let mem_table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_temp_table("paimon.my_db.users", Arc::new(mem_table))
        .unwrap();

    ctx.sql("CREATE TEMPORARY VIEW paimon.my_db.my_view AS SELECT * FROM paimon.my_db.users WHERE id > 0")
        .await
        .unwrap();

    let batches = ctx
        .sql("SELECT * FROM paimon.my_db.my_view")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2);
}

#[tokio::test]
async fn test_create_temporary_view_preserves_quoted_names() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;

    for qualifier in ["", "default.", "paimon.default."] {
        for name in [
            "\"MixedView\"",
            "\"view.dot\"",
            "\"view name\"",
            "\"view\"\"quote\"",
        ] {
            let view = format!("{qualifier}{name}");
            ctx.sql(&format!(
                "CREATE TEMPORARY VIEW {view} AS SELECT CAST(1 AS INT) AS id"
            ))
            .await
            .unwrap();
            assert_eq!(
                collect_ids(&ctx, &format!("SELECT id FROM {view}")).await,
                vec![1]
            );

            ctx.sql(&format!(
                "CREATE TEMPORARY VIEW IF NOT EXISTS {view} AS SELECT CAST(2 AS INT) AS id"
            ))
            .await
            .unwrap();
            assert_eq!(
                collect_ids(&ctx, &format!("SELECT id FROM {view}")).await,
                vec![1]
            );

            ctx.sql(&format!("DROP TEMPORARY VIEW {view}"))
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn test_create_temporary_view_database_qualified() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    let schema = Arc::new(Schema::new(vec![ArrowField::new(
        "value",
        ArrowDataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int32Array::from(vec![10, 20, 30]))],
    )
    .unwrap();
    let mem_table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_temp_table("paimon.my_db.data", Arc::new(mem_table))
        .unwrap();

    ctx.sql("CREATE TEMPORARY VIEW my_db.summary AS SELECT value FROM paimon.my_db.data WHERE value > 5")
        .await
        .unwrap();

    let batches = ctx
        .sql("SELECT value FROM paimon.my_db.summary WHERE value > 15")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2);
}

#[tokio::test]
async fn test_create_temporary_view_bare() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    ctx.sql("CREATE DATABASE paimon.my_db").await.unwrap();
    ctx.set_current_database("my_db").await.unwrap();

    let schema = Arc::new(Schema::new(vec![ArrowField::new(
        "id",
        ArrowDataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int32Array::from(vec![100, 200]))],
    )
    .unwrap();
    let mem_table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_temp_table("my_db.source", Arc::new(mem_table))
        .unwrap();

    ctx.sql("CREATE TEMPORARY VIEW my_view AS SELECT id FROM paimon.my_db.source")
        .await
        .unwrap();

    let batches = ctx
        .sql("SELECT * FROM paimon.my_db.my_view")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2);
}

#[tokio::test]
async fn test_drop_temporary_view() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    let schema = Arc::new(Schema::new(vec![ArrowField::new(
        "id",
        ArrowDataType::Int32,
        false,
    )]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();
    let mem_table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_temp_table("paimon.my_db.source", Arc::new(mem_table))
        .unwrap();

    ctx.sql("CREATE TEMPORARY VIEW paimon.my_db.my_view AS SELECT * FROM paimon.my_db.source")
        .await
        .unwrap();

    // Drop via SQL
    ctx.sql("DROP TEMPORARY VIEW paimon.my_db.my_view")
        .await
        .unwrap();

    let result = ctx.sql("SELECT * FROM paimon.my_db.my_view").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_multiple_temporary_views_in_same_database() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;

    let schema1 = Arc::new(Schema::new(vec![ArrowField::new(
        "id",
        ArrowDataType::Int32,
        false,
    )]));
    let batch1 = RecordBatch::try_new(
        schema1.clone(),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .unwrap();
    let mem_table = MemTable::try_new(schema1, vec![vec![batch1]]).unwrap();
    ctx.register_temp_table("paimon.my_db.t1", Arc::new(mem_table))
        .unwrap();

    let schema2 = Arc::new(Schema::new(vec![ArrowField::new(
        "name",
        ArrowDataType::Utf8,
        true,
    )]));
    let batch2 = RecordBatch::try_new(
        schema2.clone(),
        vec![Arc::new(StringArray::from(vec![
            Some("x"),
            Some("y"),
            Some("z"),
        ]))],
    )
    .unwrap();
    let mem_table = MemTable::try_new(schema2, vec![vec![batch2]]).unwrap();
    ctx.register_temp_table("paimon.my_db.t2", Arc::new(mem_table))
        .unwrap();

    ctx.sql("CREATE TEMPORARY VIEW my_db.v1 AS SELECT id FROM paimon.my_db.t1")
        .await
        .unwrap();
    ctx.sql("CREATE TEMPORARY VIEW my_db.v2 AS SELECT name FROM paimon.my_db.t2")
        .await
        .unwrap();

    let rows1 = ctx
        .sql("SELECT * FROM paimon.my_db.v1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .iter()
        .map(|b| b.num_rows())
        .sum::<usize>();
    assert_eq!(rows1, 2);

    let rows2 = ctx
        .sql("SELECT * FROM paimon.my_db.v2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .iter()
        .map(|b| b.num_rows())
        .sum::<usize>();
    assert_eq!(rows2, 3);
}

// ======================= SHOW CREATE TABLE =======================

/// Collect the `definition` column from `SHOW CREATE TABLE` output as a String.
async fn collect_definition(sql_context: &SQLContext, table_ref: &str) -> String {
    let rows = sql_context
        .sql(&format!("SHOW CREATE TABLE {}", table_ref))
        .await
        .expect("SHOW CREATE TABLE should plan")
        .collect()
        .await
        .expect("SHOW CREATE TABLE should execute");
    assert_eq!(
        rows.len(),
        1,
        "SHOW CREATE TABLE should return exactly one row"
    );
    let row = &rows[0];
    assert_eq!(
        row.num_rows(),
        1,
        "SHOW CREATE TABLE should return exactly one row"
    );
    let val = row.column(3); // definition is the 4th column
    let def = val
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("definition column should be a StringArray")
        .value(0);
    def.to_string()
}

#[tokio::test]
async fn test_show_create_table_simple() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA should succeed");
    sql_context
        .sql("CREATE TABLE paimon.test_db.t (id INT, name VARCHAR(100))")
        .await
        .expect("CREATE TABLE should succeed");

    let definition = collect_definition(&sql_context, "paimon.test_db.t").await;
    assert!(
        definition.contains("CREATE TABLE \"test_db\".\"t\""),
        "definition should start with CREATE TABLE \"test_db\".\"t\", got: {definition}"
    );
    assert!(
        definition.contains("\"id\" INT"),
        "definition should contain `\"id\" INT`, got: {definition}"
    );
    assert!(
        definition.contains("\"name\" VARCHAR("),
        "definition should contain `\"name\" VARCHAR(...)`, got: {definition}"
    );
}

#[tokio::test]
async fn test_show_create_table_with_primary_key() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA should succeed");
    sql_context
        .sql("CREATE TABLE paimon.test_db.t (id INT NOT NULL, name VARCHAR, PRIMARY KEY (id))")
        .await
        .expect("CREATE TABLE should succeed");

    let definition = collect_definition(&sql_context, "paimon.test_db.t").await;
    assert!(
        definition.contains("PRIMARY KEY (\"id\")"),
        "definition should contain PRIMARY KEY (\"id\"), got: {definition}"
    );
}

#[tokio::test]
async fn test_show_create_table_with_partition_and_options() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA should succeed");
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, pt INT) \
             PARTITIONED BY (pt) WITH ('bucket' = '4', 'file.format' = 'parquet')",
        )
        .await
        .expect("CREATE TABLE should succeed");

    let definition = collect_definition(&sql_context, "paimon.test_db.t").await;
    assert!(
        definition.contains("PARTITIONED BY (\"pt\")"),
        "definition should contain PARTITIONED BY (\"pt\"), got: {definition}"
    );
    assert!(
        definition.contains("'bucket' = '4'"),
        "definition should contain bucket option, got: {definition}"
    );
    assert!(
        definition.contains("'file.format' = 'parquet'"),
        "definition should contain file.format option, got: {definition}"
    );
}

#[tokio::test]
async fn test_show_create_table_excludes_session_dynamic_options() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA should succeed");
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.t (id INT, name VARCHAR, pt INT) \
             PARTITIONED BY (pt) WITH ('file.format' = 'parquet')",
        )
        .await
        .expect("CREATE TABLE should succeed");
    sql_context
        .sql("INSERT INTO paimon.test_db.t VALUES (1, 'one', 1)")
        .await
        .expect("INSERT should plan")
        .collect()
        .await
        .expect("INSERT should execute");
    sql_context
        .sql("CALL sys.create_tag(table => 'test_db.t', tag => 'before_age')")
        .await
        .expect("CREATE TAG should succeed");
    sql_context
        .sql("ALTER TABLE paimon.test_db.t ADD COLUMN age INT")
        .await
        .expect("ALTER TABLE should succeed");
    sql_context
        .sql("SET 'paimon.scan.version' = 'before_age'")
        .await
        .expect("SET scan.version should succeed");
    sql_context
        .sql("SET 'paimon.blob-as-descriptor' = 'true'")
        .await
        .expect("SET blob-as-descriptor should succeed");

    let definition = collect_definition(&sql_context, "paimon.test_db.t").await;
    assert!(
        definition.contains("'file.format' = 'parquet'"),
        "definition should keep persisted table options, got: {definition}"
    );
    assert!(
        definition.contains("\"age\" INT"),
        "definition should use current persisted schema, got: {definition}"
    );
    for dynamic_option in ["scan.version", "blob-as-descriptor"] {
        assert!(
            !definition.contains(dynamic_option),
            "definition should not contain session dynamic option {dynamic_option}, got: {definition}"
        );
    }
}

#[tokio::test]
async fn test_dynamic_scan_ignores_current_show_create_unsupported_type() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA should succeed");
    sql_context
        .sql("CREATE TABLE paimon.test_db.t (id INT)")
        .await
        .expect("CREATE TABLE should succeed");
    sql_context
        .sql("INSERT INTO paimon.test_db.t VALUES (1)")
        .await
        .expect("INSERT should plan")
        .collect()
        .await
        .expect("INSERT should execute");
    sql_context
        .sql("CALL sys.create_tag(table => 'test_db.t', tag => 'before_time')")
        .await
        .expect("CREATE TAG should succeed");

    let identifier = Identifier::new("test_db", "t");
    catalog
        .alter_table(
            &identifier,
            vec![SchemaChange::add_column(
                "unsupported_col".to_string(),
                DataType::Time(TimeType::new(3).unwrap()),
            )],
            false,
        )
        .await
        .expect("ALTER TABLE should add unsupported SHOW CREATE type");

    sql_context
        .sql("SET 'paimon.scan.version' = 'before_time'")
        .await
        .expect("SET scan.version should succeed");

    let rows = sql_context
        .sql("SELECT * FROM paimon.test_db.t")
        .await
        .expect("dynamic scan should plan with historical schema")
        .collect()
        .await
        .expect("dynamic scan should execute");
    assert_eq!(rows[0].schema().fields().len(), 1);
    assert_eq!(rows[0].schema().field(0).name(), "id");
    let row_count: usize = rows.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(row_count, 1);
}

#[tokio::test]
async fn test_show_create_table_various_types() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA should succeed");
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.t (\
             a BOOLEAN, \
             b TINYINT, \
             c SMALLINT, \
             d BIGINT, \
             e DECIMAL(10, 2), \
             f DOUBLE, \
             g FLOAT, \
             h DATE, \
             i TIMESTAMP(3), \
             j BLOB) \
             WITH (\
                 'data-evolution.enabled' = 'true', \
                 'row-tracking.enabled' = 'true'\
             )",
        )
        .await
        .expect("CREATE TABLE should succeed");

    let definition = collect_definition(&sql_context, "paimon.test_db.t").await;
    for needle in [
        "\"a\" BOOLEAN",
        "\"b\" TINYINT",
        "\"c\" SMALLINT",
        "\"d\" BIGINT",
        "\"e\" DECIMAL(10, 2)",
        "\"f\" DOUBLE",
        "\"g\" FLOAT",
        "\"h\" DATE",
        "\"i\" TIMESTAMP(3)",
        "\"j\" BLOB",
    ] {
        assert!(
            definition.contains(needle),
            "definition should contain `{needle}`, got: {definition}"
        );
    }
}

/// Assert that two `TableSchema`s are equivalent for round-trip purposes:
/// same fields (id, name, type), same primary keys, same partition keys.
///
/// We do not compare `options` because the CREATE TABLE path may inject
/// catalog defaults (e.g. `bucket`) that the user did not specify; the
/// schema fields and key columns are what the DDL must preserve.
fn assert_schema_equivalent(left: &paimon::spec::TableSchema, right: &paimon::spec::TableSchema) {
    assert_eq!(
        left.fields().len(),
        right.fields().len(),
        "field count mismatch\nleft  (original): {:?}\nright (recreated): {:?}",
        left.fields(),
        right.fields()
    );
    for (lf, rf) in left.fields().iter().zip(right.fields().iter()) {
        assert_eq!(
            lf.id(),
            rf.id(),
            "field id mismatch for `{}`: {} vs {}",
            lf.name(),
            lf.id(),
            rf.id()
        );
        assert_eq!(
            lf.name(),
            rf.name(),
            "field name mismatch: `{}` vs `{}`",
            lf.name(),
            rf.name()
        );
        assert_eq!(
            lf.data_type(),
            rf.data_type(),
            "field type mismatch for `{}`: {:?} vs {:?}",
            lf.name(),
            lf.data_type(),
            rf.data_type()
        );
    }
    assert_eq!(
        left.primary_keys(),
        right.primary_keys(),
        "primary keys mismatch: {:?} vs {:?}",
        left.primary_keys(),
        right.primary_keys()
    );
    assert_eq!(
        left.partition_keys(),
        right.partition_keys(),
        "partition keys mismatch: {:?} vs {:?}",
        left.partition_keys(),
        right.partition_keys()
    );
}

/// Round-trip test: the DDL returned by `SHOW CREATE TABLE` must be executable
/// by paimon-rust's own `CREATE TABLE` parser and reproduce an equivalent
/// schema (fields, primary keys, partition keys).
///
/// This guards against regressions where the rendered DDL drifts away from
/// what the parser accepts (e.g. `ROW<name: type>` vs `STRUCT<name type>`,
/// `MAP<k: v>` vs `MAP(k, v)`, or dropped `NOT NULL`).
#[tokio::test]
async fn test_show_create_table_round_trip() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA should succeed");
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.t1 (\
             id INT NOT NULL, \
             name VARCHAR NOT NULL, \
             tags ARRAY<STRING>, \
             props MAP(INT, VARCHAR), \
             addr STRUCT<city VARCHAR, zip VARCHAR>, \
             meta STRUCT<kv MAP(STRING, STRING), tags ARRAY<INT>>, \
             PRIMARY KEY (id)) \
             PARTITIONED BY (name) \
             WITH ('bucket' = '2', 'file.format' = 'parquet')",
        )
        .await
        .expect("CREATE TABLE should succeed");

    let identifier = Identifier::new("test_db", "t1");
    let original = catalog.get_table(&identifier).await.expect("table exists");
    let original_schema = original.schema().clone();

    let definition = collect_definition(&sql_context, "paimon.test_db.t1").await;
    // The DDL is rendered as `CREATE TABLE test_db.t1 (...)` without the
    // catalog prefix; paimon is the default catalog so this resolves back
    // to the same catalog/database.
    assert!(
        definition.starts_with("CREATE TABLE \"test_db\".\"t1\""),
        "definition should start with `CREATE TABLE \"test_db\".\"t1\"`, got: {definition}"
    );

    catalog
        .drop_table(&identifier, false)
        .await
        .expect("drop should succeed");

    sql_context
        .sql(&definition)
        .await
        .expect("DDL should re-execute")
        .collect()
        .await
        .expect("DDL should execute");

    let recreated = catalog
        .get_table(&identifier)
        .await
        .expect("recreated table exists");
    assert_schema_equivalent(&original_schema, recreated.schema());
}

#[tokio::test]
async fn test_show_create_table_round_trip_with_quoted_identifiers_and_options() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA should succeed");

    let identifier = Identifier::new("test_db", "select");
    let schema = paimon::spec::Schema::builder()
        .column("group", DataType::Int(IntType::with_nullable(false)))
        .column("order", DataType::Int(IntType::with_nullable(false)))
        .column("a\"b,c", DataType::Int(IntType::new()))
        .column(
            "nested",
            DataType::Row(paimon::spec::RowType::new(vec![
                paimon::spec::DataField::new(
                    0,
                    "from".to_string(),
                    DataType::VarChar(VarCharType::new(VarCharType::MAX_LENGTH).unwrap()),
                ),
            ])),
        )
        .column(
            "ts_ltz",
            DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
        )
        .column("fixed_char", DataType::Char(CharType::new(7).unwrap()))
        .column(
            "bounded_varchar",
            DataType::VarChar(VarCharType::new(42).unwrap()),
        )
        .column(
            "fixed_binary",
            DataType::Binary(BinaryType::new(8).unwrap()),
        )
        .column(
            "bounded_varbinary",
            DataType::VarBinary(VarBinaryType::try_new(true, 32).unwrap()),
        )
        .primary_key(vec!["group", "order"])
        .partition_keys(vec!["a\"b,c"])
        .option("comment", "Bob's table")
        .build()
        .expect("schema should build");
    catalog
        .create_table(&identifier, schema, false)
        .await
        .expect("table should be created");
    let original = catalog.get_table(&identifier).await.expect("table exists");
    let original_schema = original.schema().clone();

    let definition = collect_definition(&sql_context, "paimon.test_db.\"select\"").await;
    assert!(
        definition.starts_with("CREATE TABLE \"test_db\".\"select\""),
        "definition should quote table identifiers, got: {definition}"
    );
    assert!(
        definition.contains("\"order\" INT NOT NULL"),
        "definition should quote column identifiers, got: {definition}"
    );
    assert!(
        definition.contains("PRIMARY KEY (\"group\", \"order\")"),
        "definition should quote primary key identifiers, got: {definition}"
    );
    assert!(
        definition.contains("\"a\"\"b,c\" INT"),
        "definition should escape quoted column identifiers, got: {definition}"
    );
    assert!(
        definition.contains("PARTITIONED BY (\"a\"\"b,c\")"),
        "definition should escape quoted partition identifiers, got: {definition}"
    );
    assert!(
        definition.contains("STRUCT<\"from\" VARCHAR"),
        "definition should quote nested struct field identifiers, got: {definition}"
    );
    assert!(
        definition.contains("'comment' = 'Bob''s table'"),
        "definition should escape string literals, got: {definition}"
    );
    assert!(
        definition.contains("\"ts_ltz\" TIMESTAMP(3) WITH TIME ZONE"),
        "definition should render TIMESTAMP WITH TIME ZONE for LTZ, got: {definition}"
    );
    assert!(
        definition.contains("\"fixed_char\" CHAR(7)"),
        "definition should preserve CHAR length, got: {definition}"
    );
    assert!(
        definition.contains("\"bounded_varchar\" VARCHAR(42)"),
        "definition should preserve VARCHAR length, got: {definition}"
    );
    assert!(
        definition.contains("\"fixed_binary\" BINARY(8)"),
        "definition should preserve BINARY length, got: {definition}"
    );
    assert!(
        definition.contains("\"bounded_varbinary\" VARBINARY(32)"),
        "definition should preserve VARBINARY length, got: {definition}"
    );

    catalog
        .drop_table(&identifier, false)
        .await
        .expect("drop should succeed");

    sql_context
        .sql(&definition)
        .await
        .expect("DDL should re-execute")
        .collect()
        .await
        .expect("DDL should execute");

    let recreated = catalog
        .get_table(&identifier)
        .await
        .expect("recreated table exists");
    assert_schema_equivalent(&original_schema, recreated.schema());
}

/// The `table_name` and `definition` (`None` for NULL) of a one-row `SHOW CREATE TABLE` result.
async fn show_create_row(sql_context: &SQLContext, table_ref: &str) -> (String, Option<String>) {
    let batches = sql_context
        .sql(&format!("SHOW CREATE TABLE {table_ref}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows: Vec<_> = batches.iter().filter(|b| b.num_rows() > 0).collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].num_rows(), 1);
    let column = |name| {
        rows[0]
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .unwrap()
    };
    let definition = column("definition");
    (
        column("table_name").value(0).to_string(),
        definition
            .is_valid(0)
            .then(|| definition.value(0).to_string()),
    )
}

#[tokio::test]
async fn test_show_create_table_prefers_temporary_objects() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    for table in ["t", "u"] {
        sql_context
            .sql(&format!("CREATE TABLE paimon.test_db.{table} (id INT)"))
            .await
            .unwrap();
    }
    let definition = collect_definition(&sql_context, "paimon.test_db.t").await;
    assert!(
        definition.contains("CREATE TABLE \"test_db\".\"t\""),
        "{definition}"
    );

    sql_context
        .sql("CREATE TEMPORARY VIEW paimon.test_db.t AS SELECT 1 AS id")
        .await
        .unwrap();
    sql_context
        .sql("CREATE TEMPORARY TABLE paimon.test_db.u (id INT)")
        .await
        .unwrap();
    assert_eq!(
        show_create_row(&sql_context, "paimon.test_db.t").await,
        ("t".to_string(), Some("SELECT 1 AS id".to_string()))
    );
    assert_eq!(
        show_create_row(&sql_context, "paimon.test_db.u").await,
        ("u".to_string(), None)
    );
}

#[tokio::test]
async fn test_show_create_table_names_temporary_objects_like_queries() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
    sql_context
        .register_temp_table(
            "paimon.test_db.\"Foo\"",
            Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap()),
        )
        .unwrap();
    sql_context
        .sql("CREATE TEMPORARY VIEW paimon.test_db.foo AS SELECT 1 AS id")
        .await
        .unwrap();

    assert_eq!(
        show_create_row(&sql_context, "paimon.test_db.Foo").await,
        ("foo".to_string(), Some("SELECT 1 AS id".to_string()))
    );
    assert_eq!(
        show_create_row(&sql_context, "paimon.test_db.\"Foo\"").await,
        ("Foo".to_string(), None)
    );
}

#[tokio::test]
async fn test_show_create_temporary_object_ignores_unrelated_tables() {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    sql_context
        .sql("CREATE TABLE paimon.test_db.broken (id INT)")
        .await
        .unwrap();
    std::fs::write(
        tmp.path().join("test_db.db/broken/schema/schema-0"),
        "not a schema",
    )
    .unwrap();
    sql_context
        .sql("SELECT * FROM information_schema.views")
        .await
        .unwrap()
        .collect()
        .await
        .expect_err("a catalog scan should load the broken table");

    sql_context
        .sql("CREATE TEMPORARY VIEW paimon.test_db.v AS SELECT 1 AS id")
        .await
        .unwrap();
    assert_eq!(
        show_create_row(&sql_context, "paimon.test_db.v").await,
        ("v".to_string(), Some("SELECT 1 AS id".to_string()))
    );
}

#[tokio::test]
async fn test_show_create_table_resolves_information_schema_like_queries() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    sql_context
        .sql("CREATE TEMPORARY VIEW paimon.information_schema.tables AS SELECT 1 AS id")
        .await
        .unwrap();

    let df = sql_context
        .sql("SELECT * FROM paimon.information_schema.tables")
        .await
        .unwrap();
    assert!(df.schema().has_column_with_unqualified_name("table_name"));
    let batches = sql_context
        .sql("SHOW CREATE TABLE paimon.information_schema.tables")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string();
    assert!(!shown.contains("SELECT 1 AS id"), "{shown}");
}

#[tokio::test]
async fn test_vector_sql_types_round_trip() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    ctx.sql(
        "CREATE TABLE vectors (embedding VECTOR<FLOAT NOT NULL, 3> NOT NULL, \
         flags VECTOR<BOOLEAN, 1>, bytes VECTOR<TINYINT, 2>, shorts VECTOR<SMALLINT, 2>, \
         ints VECTOR<INTEGER, 2>, longs VECTOR<BIGINT, 2>, doubles VECTOR<DOUBLE, 2>, \
         nested ARRAY<STRUCT<v VECTOR<INT, 2>>>, upper_bound VECTOR<FLOAT, 2147483647>)",
    )
    .await
    .unwrap();
    ctx.sql("ALTER TABLE vectors ADD COLUMN extra vEcToR /* type */ <REAL, 4>")
        .await
        .unwrap();

    let identifier = Identifier::new("default", "vectors");
    let table = catalog.get_table(&identifier).await.unwrap();
    assert_eq!(
        table.schema().fields()[0].data_type(),
        &DataType::Vector(
            VectorType::try_new(false, 3, DataType::Float(FloatType::with_nullable(false)))
                .unwrap()
        )
    );
    assert_eq!(
        table.schema().fields().last().unwrap().data_type(),
        &DataType::Vector(VectorType::new(4, DataType::Float(FloatType::new())).unwrap())
    );
    let definition = collect_definition(&ctx, "vectors").await;
    assert!(
        definition.contains("VECTOR<FLOAT NOT NULL, 3> NOT NULL"),
        "{definition}"
    );
    catalog.drop_table(&identifier, false).await.unwrap();
    ctx.sql(&definition).await.unwrap();
    let recreated = catalog.get_table(&identifier).await.unwrap();
    assert_schema_equivalent(table.schema(), recreated.schema());
}

#[tokio::test]
async fn test_vector_sql_round_trip_preserves_nested_not_null() {
    use paimon::spec::{DataField, RowType, Schema};

    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    let vector = DataType::Vector(
        VectorType::try_new(false, 2, DataType::Float(FloatType::with_nullable(false))).unwrap(),
    );
    let schema = Schema::builder()
        .column(
            "array",
            DataType::Array(ArrayType::with_nullable(false, vector.clone())),
        )
        .column(
            "row",
            DataType::Row(RowType::with_nullable(
                false,
                vec![DataField::new(0, "v".to_string(), vector.clone())],
            )),
        )
        .column(
            "deep",
            DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
                DataField::new(0, "v".to_string(), vector.clone()),
            ])))),
        )
        .column(
            "map",
            DataType::Map(MapType::new(
                DataType::Int(IntType::with_nullable(false)),
                vector,
            )),
        )
        .build()
        .unwrap();
    let identifier = Identifier::new("default", "nested_vectors");
    catalog
        .create_table(&identifier, schema, false)
        .await
        .unwrap();
    let table = catalog.get_table(&identifier).await.unwrap();
    let definition = collect_definition(&ctx, "nested_vectors").await;
    catalog.drop_table(&identifier, false).await.unwrap();
    ctx.sql(&definition).await.unwrap();
    let recreated = catalog.get_table(&identifier).await.unwrap();
    assert_schema_equivalent(table.schema(), recreated.schema());
}

#[tokio::test]
async fn test_vector_sql_cast_preserves_nested_nullability() {
    use datafusion::arrow::array::BooleanArray;
    use datafusion::arrow::datatypes::DataType as ArrowType;

    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    let batches = ctx
        .sql(
            "SELECT CAST([[1, 2]] AS ARRAY<VECTOR<FLOAT, 2> NOT NULL>) AS v, \
         CAST(NULL AS MAP(STRING, VECTOR<FLOAT, 2> NOT NULL)) AS m, \
         [1, 2]::VECTOR<FLOAT, 2> IS NOT NULL AS present, \
         CAST([[1, 2], [3, 4], [5, 6]] AS VECTOR<FLOAT, 2>[3]) AS sized",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ArrowType::List(vector_field) = batches[0].column(0).data_type() else {
        panic!("expected List");
    };
    assert!(!vector_field.is_nullable());
    assert!(matches!(
        vector_field.data_type(),
        ArrowType::FixedSizeList(_, 2)
    ));
    let ArrowType::Map(entries, _) = batches[0].column(1).data_type() else {
        panic!("expected Map");
    };
    let ArrowType::Struct(fields) = entries.data_type() else {
        panic!("expected Map entries");
    };
    assert!(!fields[1].is_nullable());
    assert!(matches!(
        fields[1].data_type(),
        ArrowType::FixedSizeList(_, 2)
    ));
    assert!(batches[0].column(1).is_null(0));
    assert!(batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap()
        .value(0));
    assert!(matches!(
        batches[0].column(3).data_type(),
        ArrowType::FixedSizeList(_, 3)
    ));

    for sql_type in [
        "MAP(STRING, VECTOR<FLOAT, 2>[3])",
        "MAP(STRING, STRUCT<v VECTOR<FLOAT, 2>, extra FLOAT[3]>)",
    ] {
        let Err(err) = ctx.sql(&format!("SELECT CAST(NULL AS {sql_type})")).await else {
            panic!("fixed-size arrays in vector maps must be rejected: {sql_type}");
        };
        assert!(
            err.to_string()
                .contains("Fixed-size SQL arrays inside vector MAP types"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn geospatial_sql_write_read_and_show_create() {
    use datafusion::arrow::array::BinaryArray;
    use paimon::arrow::arrow_field_to_paimon_type;

    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    ctx.sql("CREATE TABLE shapes (id INT, geom GEOMETRY('EPSG:4326'), geog GEOGRAPHY('OGC:CRS84', karney))")
        .await.unwrap();
    let ddl = collect_definition(&ctx, "shapes").await;
    assert!(ddl.contains("GEOMETRY('EPSG:4326')"), "{ddl}");
    assert!(ddl.contains("GEOGRAPHY('OGC:CRS84', karney)"), "{ddl}");

    // Little-endian WKB POINT (1 2), also used by Java GeospatialTypeTableTest.
    let point = "0101000000000000000000F03F0000000000000040";
    ctx.sql(&format!("INSERT INTO shapes VALUES (1, decode('{point}', 'hex'), NULL), (2, NULL, decode('{point}', 'hex'))"))
        .await.unwrap().collect().await.unwrap();
    let batches = ctx
        .sql("SELECT geom, geog FROM shapes ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batch = datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(batch.num_rows(), 2);
    let expected = [
        1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 240, 63, 0, 0, 0, 0, 0, 0, 0, 64,
    ];
    for (i, ty) in ["GEOMETRY(EPSG:4326)", "GEOGRAPHY(OGC:CRS84, karney)"]
        .iter()
        .enumerate()
    {
        let schema = batch.schema();
        let field = schema.field(i);
        assert_eq!(field.extension_type_name(), Some("geoarrow.wkb"));
        assert_eq!(arrow_field_to_paimon_type(field).unwrap().to_string(), *ty);
        let values = batch
            .column(i)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(values.value(i), expected);
        assert!(values.is_null(1 - i));
    }
}

#[tokio::test]
async fn geospatial_empty_temp_ctas_keeps_declared_type_and_name() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    ctx.sql("CREATE TEMPORARY TABLE no_rows (bytes BYTEA)")
        .await
        .unwrap();
    assert!(ctx
        .sql("SELECT bytes FROM no_rows")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .is_empty());
    ctx.sql("CREATE TEMPORARY TABLE tmp (g GEOGRAPHY) AS SELECT bytes FROM no_rows")
        .await
        .unwrap();
    let df = ctx.sql("SELECT g FROM tmp").await.unwrap();
    let field = df.schema().field(0);
    assert_eq!(
        paimon::arrow::arrow_field_to_paimon_type(field)
            .unwrap()
            .to_string(),
        "GEOGRAPHY(OGC:CRS84, spherical)"
    );
}

#[tokio::test]
async fn geospatial_merge_compares_and_copies_wkb_across_crs() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    let point = "decode('0101000000000000000000F03F0000000000000040', 'hex')";
    for (name, options) in [
        ("cow", ""),
        (
            "de",
            "WITH ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true')",
        ),
    ] {
        let ddl = format!(
            "CREATE TABLE {name} (id INT, a GEOMETRY('EPSG:4326'), \
             b GEOMETRY('EPSG:3857'), copied GEOMETRY('EPSG:4326')) {options}"
        );
        ctx.sql(&ddl).await.unwrap();
        ctx.sql(&format!(
            "INSERT INTO {name} (id,a,b) VALUES (1,{point},{point})"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
        let merge = format!(
            "MERGE INTO {name} t USING {name} s ON t.a=s.b WHEN MATCHED \
             THEN UPDATE SET copied=s.b"
        );
        ctx.sql(&merge).await.unwrap().collect().await.unwrap();
        let query = format!("SELECT id FROM {name} WHERE copied={point}");
        let rows = ctx.sql(&query).await.unwrap().collect().await.unwrap();
        assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
    }
}

#[tokio::test]
async fn geospatial_nested_wkb_read_write() {
    use datafusion::arrow::array::{BinaryArray, ListArray};
    use paimon::arrow::arrow_field_to_paimon_type;

    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    for format in ["row", "parquet"] {
        let name = format!("shapes_{format}");
        ctx.sql(&format!(
            "CREATE TABLE {name} (items ARRAY<GEOGRAPHY>) WITH ('file.format' = '{format}')"
        ))
        .await
        .unwrap();
        let point = "0101000000000000000000F03F0000000000000040";
        ctx.sql(&format!(
            "INSERT INTO {name} VALUES ([decode('{point}', 'hex'), CAST(NULL AS BYTEA)]), (NULL)"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
        let batches = ctx
            .sql(&format!("SELECT items FROM {name} ORDER BY items IS NULL"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let batch =
            datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(
            arrow_field_to_paimon_type(batch.schema().field(0))
                .unwrap()
                .to_string(),
            "ARRAY<GEOGRAPHY(OGC:CRS84, spherical)>"
        );
        let list = batch
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list.value_offsets(), &[0, 2, 2]);
        assert!(list.is_null(1));
        let values = list
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(
            values.value(0),
            &[1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 240, 63, 0, 0, 0, 0, 0, 0, 0, 64]
        );
        assert!(values.is_null(1));
    }
}

#[tokio::test]
async fn test_vector_sql_cast_and_write() {
    use datafusion::arrow::array::{BooleanArray, FixedSizeListArray, Float32Array, ListArray};

    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog).await;
    ctx.sql("CREATE TABLE vectors (embedding VECTOR<FLOAT, 2>)")
        .await
        .unwrap();
    ctx.sql("INSERT INTO vectors VALUES (CAST([1, 2] AS VECTOR<FLOAT, 2>)), (NULL)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batches = ctx
        .sql("SELECT embedding FROM vectors")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batch = datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    let vectors = batch
        .column(0)
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .unwrap();
    assert_eq!(vectors.len(), 2);
    assert_eq!(vectors.null_count(), 1);
    let row = (0..vectors.len()).find(|i| !vectors.is_null(*i)).unwrap();
    let value = vectors.value(row);
    assert_eq!(
        value
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .values(),
        &[1.0, 2.0]
    );

    // A column named vector and comparison operators must keep their SQL meaning,
    // including when a VECTOR type occurs in the same query.
    let batches = ctx
        .sql(
            "SELECT vector < f, 3 > x + 1, CAST([1, 2] AS VECTOR<INT, 2>) AS v \
         FROM (VALUES (1, 2, 0)) AS t(vector, f, x)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches[0].num_columns(), 3);
    assert_eq!(batches[0].num_rows(), 1);
    for column in &batches[0].columns()[..2] {
        assert!(column
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(0));
    }

    let batches = ctx
        .sql(
            "SELECT [1, 2]::VECTOR<FLOAT NOT NULL, 2> AS required, \
             CAST([[1, 2]] AS ARRAY<VECTOR<FLOAT, 2>>) AS nested",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let expected = paimon::arrow::paimon_type_to_arrow(&DataType::Vector(
        VectorType::new(2, DataType::Float(FloatType::with_nullable(false))).unwrap(),
    ))
    .unwrap();
    assert_eq!(batches[0].column(0).data_type(), &expected);
    let nested = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap()
        .value(0);
    let vector = nested
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .unwrap()
        .value(0);
    assert_eq!(
        vector
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .values(),
        &[1.0, 2.0]
    );

    let err = ctx
        .sql("SELECT CAST([1, 2, 3] AS VECTOR<FLOAT, 2>)")
        .await
        .unwrap()
        .collect()
        .await
        .expect_err("casting a three-element array to a two-element vector must fail");
    assert!(
        err.to_string().contains("Cannot cast to FixedSizeList(2)"),
        "{err}"
    );
}

#[tokio::test]
async fn test_vector_sql_rejects_invalid_types() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    for (sql_type, reason) in [
        ("VECTOR<FLOAT, 0>", "Vector length must be between"),
        ("VECTOR<FLOAT, -1>", "Invalid VECTOR type"),
        ("VECTOR<FLOAT, 2147483648>", "Vector length must be between"),
        ("VECTOR<FLOAT, 4294967296>", "Vector length must be between"),
        ("VECTOR<FLOAT, 1.5>", "Invalid VECTOR type"),
        ("VECTOR<STRING, 2>", "Invalid element type for vector"),
        ("VECTOR<GEOMETRY, 2>", "Invalid element type for vector"),
        ("VECTOR<GEOGRAPHY, 2>", "Invalid element type for vector"),
        (
            "VECTOR<DECIMAL(10, 2), 2>",
            "Invalid element type for vector",
        ),
        ("VECTOR<ARRAY<FLOAT>, 2>", "Invalid element type for vector"),
        ("VECTOR<FLOAT>", "Invalid VECTOR type"),
        ("VECTOR<FLOAT, 2, 3>", "Invalid VECTOR type"),
    ] {
        let sql = format!("CREATE TABLE invalid_vector (v {sql_type})");
        let err = ctx.sql(&sql).await.expect_err(&sql);
        assert!(err.to_string().contains(reason), "{sql}: {err}");
        assert!(catalog.list_tables("default").await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn generated_column_ddl_preserves_the_catalog_schema() {
    let (tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    ctx.sql("CREATE SCHEMA paimon.test_db").await.unwrap();
    ctx.sql("CREATE TABLE test_db.events (event_time DATE, event_year INT)")
        .await
        .unwrap();
    common::set_stored_generation_expression(
        &tmp.path().join("test_db.db/events/schema/schema-0"),
        "event_year",
        "YEAR(event_time)",
    );

    for sql in [
        "CREATE TABLE test_db.events_copy (source INT, label STRING GENERATED ALWAYS AS (source))",
        "CREATE TEMPORARY TABLE temp_events (source INT, label STRING GENERATED ALWAYS AS (source))",
        "ALTER TABLE test_db.events ADD COLUMN year2 INT GENERATED ALWAYS AS (YEAR(event_time))",
        "SHOW CREATE TABLE test_db.events",
    ] {
        let error = ctx.sql(sql).await.unwrap_err();
        assert!(
            error.to_string().contains("generated column"),
            "{sql}: {error}"
        );
    }
    assert_eq!(catalog.list_tables("test_db").await.unwrap(), ["events"]);
    let table = catalog
        .get_table(&Identifier::new("test_db", "events"))
        .await
        .unwrap();
    assert_eq!(table.schema().id(), 0);
    assert_eq!(
        table.schema().fields()[1].generation_expression(),
        Some("YEAR(event_time)")
    );
    ctx.sql("SELECT event_year FROM test_db.events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

#[tokio::test]
async fn test_show_create_table_rejects_non_round_trippable_types() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA should succeed");

    for (table_name, data_type, type_name) in [
        ("time_t", DataType::Time(TimeType::new(3).unwrap()), "TIME"),
        (
            "multiset_t",
            DataType::Multiset(MultisetType::new(DataType::Int(IntType::new()))),
            "MULTISET",
        ),
    ] {
        let identifier = Identifier::new("test_db", table_name);
        let schema = paimon::spec::Schema::builder()
            .column("unsupported_col", data_type)
            .build()
            .expect("schema should build");
        catalog
            .create_table(&identifier, schema, false)
            .await
            .expect("table should be created");

        sql_context
            .sql("SET 'paimon.blob-as-descriptor' = 'true'")
            .await
            .expect("SET blob-as-descriptor should succeed");

        let err = sql_context
            .sql(&format!("SHOW CREATE TABLE paimon.test_db.{table_name}"))
            .await
            .expect_err("SHOW CREATE TABLE should reject unsupported type");
        assert!(
            err.to_string().contains(type_name),
            "error should mention {type_name}, got: {err}"
        );
    }
}

#[tokio::test]
async fn test_vector_search_plans_vector_column() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    let identifier = Identifier::new("default", "vector_t");
    let schema = paimon::spec::Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "embedding",
            DataType::Vector(VectorType::new(2, DataType::Float(FloatType::new())).unwrap()),
        )
        .build()
        .unwrap();

    catalog
        .create_table(&identifier, schema, false)
        .await
        .unwrap();

    sql_context
        .sql(
            "SELECT * FROM vector_search(\
             'paimon.default.vector_t', 'embedding', '[1.0, 2.0]', 1)",
        )
        .await
        .expect("vector_search should plan a VECTOR column");
}
