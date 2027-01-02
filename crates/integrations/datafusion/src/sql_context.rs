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

//! SQL support for Paimon tables.
//!
//! DataFusion does not natively support all SQL statements needed by Paimon.
//! This module provides [`SQLContext`] which intercepts database and table
//! statements needed by Paimon, translates them to catalog operations, and
//! delegates everything else to the underlying [`SessionContext`].
//!
//! Supported DDL:
//! - `SHOW DATABASES`
//! - `CREATE DATABASE [IF NOT EXISTS] [catalog.]db`
//! - `DROP DATABASE [IF EXISTS] [catalog.]db [CASCADE]`
//! - `USE [catalog.]db`
//! - `CREATE TABLE db.t (col TYPE, ..., PRIMARY KEY (col, ...)) [PARTITIONED BY (col, ...)] [WITH ('key' = 'val')]`
//! - `ALTER TABLE db.t ADD COLUMN col TYPE`
//! - `ALTER TABLE db.t DROP COLUMN col`
//! - `ALTER TABLE db.t RENAME COLUMN old TO new`
//! - `ALTER TABLE db.t ALTER COLUMN col TYPE new_type`
//! - `ALTER TABLE db.t ALTER COLUMN col SET|DROP NOT NULL`
//! - `ALTER TABLE db.t RENAME TO new_name`
//! - `ALTER TABLE db.t ADD [IF NOT EXISTS] PARTITION (...) [PARTITION (...)]`
//! - `ALTER TABLE db.t DROP [IF EXISTS] PARTITION (...)`
//! - `SHOW PARTITIONS db.t [PARTITION (...)]`
//! - `MSCK REPAIR TABLE db.t [{ADD|DROP|SYNC} PARTITIONS]`
//! - `CREATE VIEW [IF NOT EXISTS] view [(col, ...)] AS query`
//! - `CREATE MATERIALIZED VIEW [IF NOT EXISTS] view AS query`
//! - `DROP VIEW [IF EXISTS] view`
//! - `CREATE FUNCTION name(args) RETURNS type [LANGUAGE SQL] RETURN expression`
//! - `DROP FUNCTION [IF EXISTS] name`
//! - `TRUNCATE TABLE db.t`
//! - `TRUNCATE TABLE db.t PARTITION (col = val, ...)`

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::array::{
    new_null_array, ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, StringArray,
};
use datafusion::arrow::compute::{cast, cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::{
    CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
    MemorySchemaProvider, SchemaProvider,
};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{plan_datafusion_err, Column, DFSchema, ScalarValue, TableReference};
use datafusion::datasource::{empty::EmptyTable, source_as_provider, MemTable, TableProvider};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::context::SQLOptions;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::session_state::SessionState;
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::{
    ColumnarValue, Distinct, Expr as LogicalExpr, LogicalPlan, LogicalPlanBuilder, TableSource,
    Volatility,
};
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::sql::parser::Statement as DataFusionStatement;
use datafusion::sql::planner::{object_name_to_table_reference, IdentNormalizer};
use datafusion::sql::sqlparser::ast::{
    AlterColumnOperation, AlterTableOperation, BinaryLength, CharacterLength, ColumnDef,
    ColumnOption, CommentDef, CommentObject, CreateFunction, CreateFunctionBody, CreateTable,
    CreateTableOptions, CreateView, DataType as SqlDataType, Delete, ExcludeSelectItem,
    Expr as SqlExpr, ExprWithAlias, FromTable, FunctionBehavior, FunctionReturnType, Ident, Insert,
    Merge, MySQLColumnPosition, ObjectName, ObjectNamePart, ObjectType, OnInsert, Query,
    RenameTableNameKind, Reset, ResetStatement, Select, SelectItem, Set, SetExpr, ShowCreateObject,
    SqlOption, Statement, TableAlias, TableFactor, TableObject, TableWithJoins, Truncate, Update,
    Use, Value as SqlValue, Visit, Visitor, VisitorMut, WildcardAdditionalOptions,
};
use datafusion::sql::sqlparser::dialect::{GenericDialect, HiveDialect};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use datafusion_spark::SessionStateBuilderSpark;
use futures::StreamExt;
use paimon::catalog::{
    parse_object_name, Catalog, Identifier, ParsedObjectName, DEFAULT_MAIN_BRANCH,
};
use paimon::spec::{
    ArrayType as PaimonArrayType, BigIntType, BinaryType, BlobType, BooleanType, CharType,
    ColumnMove, CoreOptions, DataField as PaimonDataField, DataType as PaimonDataType, DateType,
    Datum, DecimalType, DoubleType, FloatType, IntType, LocalZonedTimestampType,
    MapType as PaimonMapType, MergeEngine, RowType as PaimonRowType, SchemaChange, SmallIntType,
    TableType, TimestampType, TinyIntType, VarBinaryType, VarCharType, VariantType,
    ROW_ID_FIELD_NAME,
};
use paimon::table::Table;

use crate::catalog::{PaimonCatalogProvider, PaimonSchemaProvider};
use crate::error::to_datafusion_error;
use crate::full_text_search::FullTextSearchTableProvider;
use crate::hybrid_search::HybridSearchTableProvider;
use crate::table::PaimonTableProvider;
use crate::vector_search::VectorSearchTableProvider;
use crate::{BlobReaderRegistry, DynamicOptions};

/// A SQL context that supports registering multiple Paimon catalogs and executing SQL.
///
/// # Example
/// ```ignore
/// let mut ctx = SQLContext::new();
/// ctx.register_catalog("paimon", catalog).await?;
/// ctx.set_current_catalog("paimon").await?;
/// let df = ctx.sql("ALTER TABLE paimon.db.t ADD COLUMN age INT").await?;
/// ```
pub struct SQLContext {
    ctx: SessionContext,
    catalogs: HashMap<String, Arc<dyn Catalog>>,
    /// Session-scoped dynamic options set via `SET 'paimon.key' = 'value'`.
    dynamic_options: DynamicOptions,
    blob_reader_registry: BlobReaderRegistry,
}

/// Builder for [`SQLContext`].
///
/// The builder preserves Paimon's session configuration while allowing callers
/// to customize DataFusion runtime resources such as memory pools, temporary
/// directories, and object store registries. Parquet scans reserve projected
/// row-group working estimates from the execution's memory pool. These readers
/// cannot spill; supported downstream DataFusion operators may spill their state.
/// Output batches are accounted by consumers that retain them, not by the reader.
/// The pool does not cover every allocation or bound process RSS.
///
/// # Example
///
/// ```ignore
/// use std::sync::Arc;
///
/// use datafusion::execution::memory_pool::FairSpillPool;
/// use datafusion::execution::runtime_env::RuntimeEnvBuilder;
/// use paimon_datafusion::SQLContext;
///
/// let runtime_env = RuntimeEnvBuilder::new()
///     .with_memory_pool(Arc::new(FairSpillPool::new(512 * 1024 * 1024)))
///     .with_temp_file_path("/tmp/paimon-spill")
///     .with_max_temp_directory_size(4 * 1024 * 1024 * 1024)
///     .build_arc()?;
/// let ctx = SQLContext::builder()
///     .with_runtime_env(runtime_env)
///     .build();
/// ```
#[derive(Default)]
pub struct SQLContextBuilder {
    runtime_env: Option<Arc<RuntimeEnv>>,
}

impl SQLContextBuilder {
    /// Creates a builder with DataFusion's default runtime environment.
    pub fn new() -> Self {
        Self::default()
    }

    /// Uses the provided DataFusion runtime environment.
    pub fn with_runtime_env(mut self, runtime_env: Arc<RuntimeEnv>) -> Self {
        self.runtime_env = Some(runtime_env);
        self
    }

    /// Builds a [`SQLContext`].
    pub fn build(self) -> SQLContext {
        let blob_reader_registry = BlobReaderRegistry::default();
        let mut state_builder = SessionStateBuilder::new()
            .with_config(crate::lateral_vector_search::session_config())
            .with_default_features()
            .with_spark_features()
            .with_analyzer_rule(Arc::new(crate::approx_percentile::ValidateParameters))
            .with_analyzer_rule(Arc::new(crate::geospatial::GeoListValues))
            .with_type_planner(Arc::new(crate::geospatial::GeoTypePlanner))
            .with_relation_planners(vec![
                Arc::new(crate::read_files::ReadFilesPlanner),
                Arc::new(crate::lateral_views::ExplodeRelationPlanner),
                Arc::new(crate::relation_planner::PaimonRelationPlanner::new()),
            ])
            .with_optimizer_rules(crate::lateral_vector_search::optimizer_rules())
            .with_query_planner(Arc::new(
                crate::lateral_vector_search::PaimonQueryPlanner::new(),
            ));
        if let Some(runtime_env) = self.runtime_env {
            state_builder = state_builder.with_runtime_env(runtime_env);
        }
        // Apply Paimon adapters to syntax that bypasses the function registry.
        state_builder
            .expr_planners()
            .get_or_insert_with(Vec::new)
            .insert(0, Arc::new(crate::spark_functions::FunctionPlanner));
        let state = state_builder.build();
        let mut ctx = SessionContext::new_with_state(state);
        crate::spark_functions::apply_compatibility_fixes(&ctx);
        ctx.register_udf(datafusion::logical_expr::ScalarUDF::from(
            crate::geospatial::BBoxIntersects::default(),
        ));
        crate::geospatial::functions::register(&ctx);
        crate::compat_functions::register_compat_functions(&ctx);
        crate::datetime_compat::register(&ctx);
        crate::binary_cast::register(&ctx);
        crate::aes_functions::register(&ctx);
        crate::lateral_views::register(&ctx);
        crate::scalar_compat::register(&ctx);
        crate::scalar_extra::register(&ctx);
        crate::selection_aggregate::register(&ctx);
        crate::json_output::register(&mut ctx);
        crate::blob_descriptor_functions::register_blob_descriptor_functions(&ctx);
        crate::variant_functions::register_variant_functions(&ctx);
        crate::json_functions::register_json_functions(&ctx);
        crate::register_full_text_match(&ctx);
        crate::read_files::register(&ctx, blob_reader_registry.clone());
        SQLContext {
            ctx,
            catalogs: HashMap::new(),
            dynamic_options: Default::default(),
            blob_reader_registry,
        }
    }
}

impl Default for SQLContext {
    fn default() -> Self {
        Self::new()
    }
}

impl SQLContext {
    /// Creates a new empty SQL context.
    pub fn new() -> Self {
        Self::builder().build()
    }

    /// Creates a builder for customizing the underlying DataFusion session.
    pub fn builder() -> SQLContextBuilder {
        SQLContextBuilder::new()
    }

    pub fn blob_reader_registry(&self) -> BlobReaderRegistry {
        self.blob_reader_registry.clone()
    }

    /// Registers a Paimon catalog under the given name.
    ///
    /// The first registered catalog automatically becomes the current catalog
    /// for both Paimon-handled SQL and DataFusion-delegated SQL (SELECT, etc.).
    /// A "default" database is created if it does not already exist (matching
    /// the behavior of Spark/Flink Paimon catalogs).
    pub async fn register_catalog(
        &mut self,
        catalog_name: impl Into<String>,
        catalog: Arc<dyn Catalog>,
    ) -> DFResult<()> {
        self.register_catalog_with_default_db(catalog_name, catalog, Some("default"))
            .await
    }

    /// Like [`Self::register_catalog`] but lets the caller control default-database init.
    ///
    /// `default_db = Some(name)` ensures `name` exists and sets it as current on the
    /// first catalog. `default_db = None` skips both — required for principals that
    /// lack DESCRIBE / CREATEDATABASE on `default`. Mirrors Java `FlinkCatalog`'s
    /// `defaultDatabase` / `DISABLE_CREATE_TABLE_IN_DEFAULT_DB`.
    ///
    /// `default_db = Some("")` is rejected — pass `None` to opt out instead.
    ///
    /// **Note on built-in TVFs (`vector_search`, `full_text_search`):** when
    /// `default_db = None`, bare table names inside these functions still resolve
    /// against the literal namespace `"default"` (the fallback in
    /// [`register_table_functions`]). Callers using `None` must qualify table names
    /// (`'db.table'` or `'catalog.db.table'`) in those calls.
    pub async fn register_catalog_with_default_db(
        &mut self,
        catalog_name: impl Into<String>,
        catalog: Arc<dyn Catalog>,
        default_db: Option<&str>,
    ) -> DFResult<()> {
        if matches!(default_db, Some("")) {
            return Err(DataFusionError::Plan(
                "default_db must not be empty; pass None to skip default-database init".to_string(),
            ));
        }
        let catalog_name = catalog_name.into();
        let is_first = self.catalogs.is_empty();
        if let Some(default_db) = default_db {
            match catalog.get_database(default_db).await {
                Ok(_) => {}
                Err(paimon::Error::DatabaseNotExist { .. }) => {
                    catalog
                        .create_database(default_db, true, Default::default())
                        .await
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                }
                Err(e) => return Err(DataFusionError::External(Box::new(e))),
            }
        }
        if let Some(filesystem) = catalog
            .as_any()
            .and_then(|catalog| catalog.downcast_ref::<paimon::catalog::FileSystemCatalog>())
        {
            self.blob_reader_registry
                .register_catalog_location(filesystem.warehouse(), filesystem.file_io().clone());
        }
        let weak_state = self.ctx.state_weak_ref();
        let session_state: crate::catalog::SessionStateProvider =
            Arc::new(move || weak_state.upgrade().map(|state| state.read().clone()));
        self.ctx.register_catalog(
            &catalog_name,
            Arc::new(crate::catalog::PaimonCatalogProvider::new(
                Some(catalog_name.clone()),
                catalog.clone(),
                self.dynamic_options.clone(),
                self.blob_reader_registry.clone(),
                Some(session_state),
            )),
        );
        register_table_functions(
            &self.ctx,
            &catalog,
            default_db.unwrap_or("default"),
            self.dynamic_options.clone(),
        );
        self.catalogs.insert(catalog_name.clone(), catalog);
        if is_first {
            self.set_current_catalog(catalog_name).await?;
            if let Some(default_db) = default_db {
                self.set_current_database(default_db).await?;
            }
        }
        Ok(())
    }

    /// Sets the current catalog for unqualified table references.
    pub async fn set_current_catalog(&mut self, catalog_name: impl Into<String>) -> DFResult<()> {
        self.set_current_catalog_inner(catalog_name).await
    }

    async fn set_current_catalog_inner(&self, catalog_name: impl Into<String>) -> DFResult<()> {
        let catalog_name = catalog_name.into();
        if !self.catalogs.contains_key(&catalog_name) {
            return Err(DataFusionError::Plan(format!(
                "Unknown catalog '{catalog_name}'"
            )));
        }
        if catalog_name.contains('\'') {
            return Err(DataFusionError::Plan(
                "Catalog name must not contain single quotes".to_string(),
            ));
        }
        self.ctx
            .sql(&format!(
                "SET datafusion.catalog.default_catalog = '{catalog_name}'"
            ))
            .await?;
        Ok(())
    }

    /// Sets the current database for unqualified table references.
    pub async fn set_current_database(&self, database_name: &str) -> DFResult<()> {
        if database_name.contains('\'') {
            return Err(DataFusionError::Plan(
                "Database name must not contain single quotes".to_string(),
            ));
        }
        self.ctx
            .sql(&format!(
                "SET datafusion.catalog.default_schema = '{database_name}'"
            ))
            .await?;
        Ok(())
    }

    /// Returns a reference to the inner [`SessionContext`].
    pub fn ctx(&self) -> &SessionContext {
        &self.ctx
    }

    /// Registers a temporary in-memory table or view.
    ///
    /// The `name` parameter accepts flexible table references, similar to DataFusion:
    /// - `"my_table"` — uses the current catalog and current database
    /// - `"database.my_table"` — uses the current catalog with the specified database
    /// - `"catalog.database.my_table"` — fully qualified
    ///
    /// The table exists only for the lifetime of this SQLContext instance.
    pub fn register_temp_table(
        &self,
        name: impl Into<TableReference>,
        table: Arc<dyn TableProvider>,
    ) -> DFResult<()> {
        let (catalog, database, table_name) = self.resolve_temp_table_name(name.into())?;
        let catalog_provider = self
            .ctx
            .catalog(&catalog)
            .ok_or_else(|| DataFusionError::Plan(format!("Unknown catalog '{catalog}'")))?;

        let paimon_provider = catalog_provider
            .downcast_ref::<crate::catalog::PaimonCatalogProvider>()
            .ok_or_else(|| {
                DataFusionError::Plan(format!("Catalog '{catalog}' is not a Paimon catalog"))
            })?;

        paimon_provider.register_temp_table(&database, &table_name, table)
    }

    /// Whether `name` is a Paimon catalog, rather than one DataFusion holds.
    pub fn is_paimon_catalog(&self, name: &str) -> bool {
        self.catalogs.contains_key(name)
    }

    /// Register an engine for a table type served by another engine (e.g.
    /// [`paimon::spec::TableType::IcebergTable`]) on a registered Paimon
    /// catalog.
    /// See [`crate::catalog::PaimonCatalogProvider::register_table_engine`].
    pub fn register_catalog_table_engine(
        &self,
        catalog_name: &str,
        table_type: paimon::spec::TableType,
        resolver: Arc<dyn crate::catalog::TableEngineResolver>,
    ) -> DFResult<()> {
        crate::catalog::register_catalog_table_engine(&self.ctx, catalog_name, table_type, resolver)
    }

    /// Deregisters a temporary table or view.
    ///
    /// Accepts the same flexible name format as `register_temp_table`.
    pub fn deregister_temp_table(
        &self,
        name: impl Into<TableReference>,
    ) -> DFResult<Option<Arc<dyn TableProvider>>> {
        let (catalog, database, table_name) = self.resolve_temp_table_name(name.into())?;
        let catalog_provider = self
            .ctx
            .catalog(&catalog)
            .ok_or_else(|| DataFusionError::Plan(format!("Unknown catalog '{catalog}'")))?;

        let paimon_provider = catalog_provider
            .downcast_ref::<crate::catalog::PaimonCatalogProvider>()
            .ok_or_else(|| {
                DataFusionError::Plan(format!("Catalog '{catalog}' is not a Paimon catalog"))
            })?;

        paimon_provider.deregister_temp_table(&database, &table_name)
    }

    /// Returns whether a temporary table or view with the given name already exists.
    ///
    /// Accepts the same flexible name format as `register_temp_table`.
    pub fn temp_table_exist(&self, name: impl Into<TableReference>) -> DFResult<bool> {
        let (catalog, database, table_name) = self.resolve_temp_table_name(name.into())?;
        let catalog_provider = self
            .ctx
            .catalog(&catalog)
            .ok_or_else(|| DataFusionError::Plan(format!("Unknown catalog '{catalog}'")))?;

        let paimon_provider = catalog_provider
            .downcast_ref::<crate::catalog::PaimonCatalogProvider>()
            .ok_or_else(|| {
                DataFusionError::Plan(format!("Catalog '{catalog}' is not a Paimon catalog"))
            })?;

        Ok(paimon_provider.temp_table_exist(&database, &table_name))
    }

    /// Resolve a TableReference into (catalog, database, table_name).
    fn resolve_temp_table_name(&self, name: TableReference) -> DFResult<(String, String, String)> {
        match name {
            TableReference::Bare { table } => {
                let catalog = self.current_catalog_name();
                let database = self
                    .ctx
                    .state()
                    .config_options()
                    .catalog
                    .default_schema
                    .clone();
                Ok((catalog, database, table.to_string()))
            }
            TableReference::Partial { schema, table } => {
                let catalog = self.current_catalog_name();
                Ok((catalog, schema.to_string(), table.to_string()))
            }
            TableReference::Full {
                catalog,
                schema,
                table,
            } => Ok((catalog.to_string(), schema.to_string(), table.to_string())),
        }
    }

    pub(crate) fn dynamic_options(&self) -> &DynamicOptions {
        &self.dynamic_options
    }

    /// Execute a SQL statement. Paimon database and table extensions are handled
    /// directly; everything else is delegated to DataFusion.
    pub async fn sql(&self, sql: &str) -> DFResult<DataFrame> {
        self.sql_with_options(sql, SQLOptions::new()).await
    }

    /// Execute a SQL statement with options for statements delegated to DataFusion.
    pub async fn sql_with_options(&self, sql: &str, options: SQLOptions) -> DFResult<DataFrame> {
        let is_create_table = looks_like_create_table(sql);
        let enable_ident_normalization = self.ctx.enable_ident_normalization();
        let (rewritten_sql, partition_keys) = if is_create_table {
            extract_partition_by(sql, enable_ident_normalization)?
        } else {
            (sql.to_string(), vec![])
        };
        if contains_time_travel_keyword(&rewritten_sql) {
            // Time-travel queries are not DDL; skip our own parsing and handle directly.
            return Box::pin(self.handle_time_travel_query(&rewritten_sql, options)).await;
        }
        if let Some(show_partitions) =
            crate::format_partition_ddl::parse_show_partitions(&rewritten_sql)?
        {
            return crate::format_partition_ddl::execute_show_partitions(
                self,
                &show_partitions,
                enable_ident_normalization,
            )
            .await;
        }

        let alter_comment = parse_alter_column_comment(&rewritten_sql)?;
        let from_alter_comment = alter_comment.is_some();
        let (mut statements, vector_changed) = if let Some(statement) = alter_comment {
            (vec![statement], false)
        } else {
            parse_sql_statements(&rewritten_sql)?
        };

        if statements.len() != 1 {
            return Err(DataFusionError::Plan(
                "Expected exactly one SQL statement".to_string(),
            ));
        }

        let rewritten;
        let stored_definition = matches!(&statements[0], Statement::CreateView(view) if view.materialized || view.temporary || self.is_paimon_catalog_ref(&TableReference::from(view.name.to_string().as_str())))
            || matches!(&statements[0], Statement::CreateFunction(_));
        let expands_functions = matches!(
            statements[0],
            Statement::Query(_) | Statement::Explain { .. }
        );
        let changed = !stored_definition && {
            let binary_changed = crate::binary_cast::rewrite(&mut statements[0])?;
            let regex_changed = crate::regex_operators::rewrite(&mut statements[0]);
            let lateral_changed = crate::lateral_views::rewrite(&mut statements[0])?;
            let state = self.ctx.state();
            let compat_changed = if expands_functions {
                let namespace = &state.config_options().catalog;
                let catalog = self
                    .catalogs
                    .get(&namespace.default_catalog)
                    .map(Arc::as_ref);
                let projection_explode =
                    crate::expression_compat::has_projection_explode(&statements[0])
                        && crate::sql_function::can_use_fallback(
                            &state,
                            catalog,
                            &namespace.default_schema,
                            "explode",
                        )
                        .await?;
                crate::expression_compat::rewrite_with_array_fallbacks(
                    &mut statements[0],
                    &state,
                    crate::expression_compat::ArrayFallbacks {
                        projection_explode,
                        cosine_similarity: false,
                        // A catalog scalar named unnest resolves during expansion.
                        defer_generator_validation: true,
                    },
                    // A catalog function may expand to a constant time zone.
                    false,
                )?
            } else {
                crate::expression_compat::rewrite(&mut statements[0], &state)?
            };
            // Queries and temporary view bodies resolve after SQL function expansion below.
            let max_pt_changed = if expands_functions
                || matches!(&statements[0], Statement::CreateView(view) if view.temporary)
            {
                false
            } else {
                Box::pin(crate::partition_functions::rewrite(
                    &mut statements[0],
                    &state,
                    &self.current_catalog_name(),
                    &state.config_options().catalog.default_schema,
                ))
                .await?
            };
            // EXPLAIN is handled later, once its SQL functions are expanded.
            let columns_changed =
                matches!(
                    &statements[0],
                    Statement::Insert(_) | Statement::Prepare { .. }
                ) && Box::pin(self.fill_insert_columns(&mut statements[0], options)).await?;
            binary_changed
                || regex_changed
                || lateral_changed
                || compat_changed
                || max_pt_changed
                || columns_changed
        };
        // Native index builds can run deep read pipelines. Dispatch CALL before
        // entering the large DDL and query executor's stack frame.
        if let Statement::Call(func) = &statements[0] {
            return Box::pin(crate::procedures::execute_call(
                self,
                &self.catalogs,
                &self.current_catalog_name(),
                func,
            ))
            .await;
        }
        let sql = if changed || vector_changed {
            rewritten = statements[0].to_string();
            rewritten.as_str()
        } else {
            sql
        };
        Box::pin(self.execute_statement(
            &statements[0],
            sql,
            &rewritten_sql,
            options,
            partition_keys,
            from_alter_comment,
        ))
        .await
    }

    async fn execute_statement(
        &self,
        statement: &Statement,
        sql: &str,
        parsed_sql: &str,
        options: SQLOptions,
        partition_keys: Vec<String>,
        from_alter_comment: bool,
    ) -> DFResult<DataFrame> {
        let enable_ident_normalization = self.ctx.enable_ident_normalization();
        match statement {
            Statement::ExplainTable {
                hive_format: Some(_),
                table_name,
                ..
            } => crate::extended_describe::describe(self, table_name).await,
            Statement::Comment {
                object_type,
                object_name,
                comment,
                if_exists,
            } if matches!(object_type, CommentObject::Table | CommentObject::Column) => {
                if *if_exists && !from_alter_comment {
                    return Err(DataFusionError::NotImplemented(
                        "COMMENT IF EXISTS is not supported; ALTER TABLE IF EXISTS is supported"
                            .into(),
                    ));
                }
                let mut table_name = object_name.clone();
                let column = if *object_type == CommentObject::Column {
                    if table_name.0.len() < 2 {
                        return Err(DataFusionError::Plan(
                            "COMMENT ON COLUMN requires table.column".into(),
                        ));
                    }
                    let part = table_name.0.pop().unwrap();
                    let ident = part
                        .as_ident()
                        .ok_or_else(|| DataFusionError::Plan("Invalid column name".into()))?;
                    Some(normalize_schema_identifier(
                        ident,
                        enable_ident_normalization,
                    ))
                } else {
                    None
                };
                Self::ensure_main_branch_write_target(&table_name, "COMMENT ON")?;
                for part in &mut table_name.0 {
                    if let datafusion::sql::sqlparser::ast::ObjectNamePart::Identifier(ident) = part
                    {
                        ident.value =
                            normalize_schema_identifier(ident, enable_ident_normalization);
                    }
                }
                if self.temp_table_for(&table_name).await?.is_some() {
                    return Err(DataFusionError::NotImplemented(
                        "Comments on temporary tables or views are not supported".into(),
                    ));
                }
                let (catalog, _, identifier) = self.resolve_catalog_and_table(&table_name)?;
                let change = match column {
                    Some(column) => SchemaChange::update_column_comment(
                        column,
                        comment.clone().unwrap_or_default(),
                    ),
                    None => SchemaChange::UpdateComment {
                        comment: comment.clone(),
                    },
                };
                catalog
                    .alter_table(&identifier, vec![change], *if_exists)
                    .await
                    .map_err(to_datafusion_error)?;
                ok_result(&self.ctx)
            }
            statement @ (Statement::ShowDatabases { .. }
            | Statement::ShowSchemas { .. }
            | Statement::ShowCatalogs { .. }
            | Statement::ShowTables { .. }) => {
                crate::show_metadata::execute(&self.ctx, &self.catalogs, statement).await
            }
            Statement::CreateDatabase {
                db_name,
                if_not_exists,
                location,
                managed_location,
                clone,
                default_charset,
                default_collation,
                ..
            } => {
                if location.is_some()
                    || managed_location.is_some()
                    || clone.is_some()
                    || default_charset.is_some()
                    || default_collation.is_some()
                {
                    return Err(DataFusionError::Plan(
                        "CREATE DATABASE options are not supported".to_string(),
                    ));
                }
                self.handle_create_database(db_name, *if_not_exists).await
            }
            Statement::Use(Use::Object(name)) => self.handle_use_database(name).await,
            Statement::CreateTable(create_table) => {
                if create_table.temporary {
                    self.handle_create_temp_table(create_table, options).await
                } else {
                    let (catalog, _catalog_name, _) =
                        self.resolve_catalog_and_table(&create_table.name)?;
                    self.handle_create_table(
                        &catalog,
                        create_table,
                        partition_keys,
                        enable_ident_normalization,
                    )
                    .await
                }
            }
            Statement::ShowCreate {
                obj_type: ShowCreateObject::Table,
                obj_name,
            } => self.handle_show_create_table(sql, obj_name, options).await,
            Statement::ShowCreate {
                obj_type: ShowCreateObject::View,
                obj_name,
            } => self.handle_show_create_view(obj_name).await,
            Statement::AlterTable(alter_table) => {
                if alter_table.location.is_some()
                    && alter_table.operations.iter().any(|operation| {
                        matches!(operation, AlterTableOperation::AddPartitions { .. })
                    })
                {
                    return Err(DataFusionError::Plan(
                        "LOCATION is not supported for Format Table partitions".to_string(),
                    ));
                }
                let (catalog, _catalog_name, _) =
                    self.resolve_catalog_and_table(&alter_table.name)?;
                self.handle_alter_table(
                    &catalog,
                    &alter_table.name,
                    &alter_table.operations,
                    alter_table.if_exists,
                    enable_ident_normalization,
                )
                .await
            }
            Statement::Merge(merge) => self.handle_merge_into(merge, options).await,
            Statement::Update(update) => {
                self.handle_update(update, enable_ident_normalization).await
            }
            Statement::Delete(delete) => self.handle_delete(delete).await,
            Statement::Insert(insert)
                if insert.overwrite
                    && insert.partitioned.as_ref().is_some_and(|p| !p.is_empty()) =>
            {
                Box::pin(self.handle_insert_overwrite_partition(
                    insert,
                    enable_ident_normalization,
                    options,
                ))
                .await
            }
            statement @ (Statement::Insert(_) | Statement::Prepare { .. })
                if statement_insert(statement).is_some_and(sparse_insert_needs_planning) =>
            {
                Box::pin(self.insert_with_columns(
                    sql,
                    statement,
                    enable_ident_normalization,
                    options,
                ))
                .await
            }
            Statement::Set(Set::SingleAssignment {
                variable, values, ..
            }) => {
                let key = variable.to_string();
                let key = key.trim_matches('\'').trim_matches('"');
                if let Some(paimon_key) = key.strip_prefix("paimon.") {
                    let value = option_value(values.first().ok_or_else(|| {
                        DataFusionError::Plan("SET requires a value".to_string())
                    })?);
                    self.dynamic_options
                        .write()
                        .unwrap()
                        .insert(paimon_key.to_string(), value);
                    return ok_result(&self.ctx);
                }
                self.ctx.sql_with_options(sql, options).await
            }
            Statement::Reset(ResetStatement {
                reset: Reset::ConfigurationParameter(name),
            }) => {
                let key = name.to_string();
                let key = key.trim_matches('\'').trim_matches('"');
                if let Some(paimon_key) = key.strip_prefix("paimon.") {
                    self.dynamic_options.write().unwrap().remove(paimon_key);
                    return ok_result(&self.ctx);
                }
                self.ctx.sql_with_options(sql, options).await
            }
            Statement::Truncate(truncate) => {
                self.handle_truncate_table(truncate, enable_ident_normalization)
                    .await
            }
            Statement::Msck(msck) => crate::format_partition_repair::execute_msck(self, msck).await,
            Statement::Analyze(analyze) => {
                crate::format_partition_analyze::execute_analyze(
                    self,
                    analyze,
                    enable_ident_normalization,
                )
                .await
            }
            Statement::CreateView(view) if view.materialized => {
                Box::pin(self.handle_create_materialized_view(view)).await
            }
            Statement::CreateView(create_view) => {
                if create_view.temporary {
                    // Temporary views are always handled by us (Paimon catalog temp storage)
                    self.handle_create_view(create_view, options).await
                } else {
                    // Non-temporary views: only intercept if the target catalog is Paimon
                    let view_name = create_view.name.to_string();
                    let table_ref: TableReference = view_name.as_str().into();
                    if self.is_paimon_catalog_ref(&table_ref) {
                        self.handle_create_view(create_view, options).await
                    } else {
                        // DataFusion stores the submitted SQL in its ViewTable. Bind
                        // dependencies now so SHOW CREATE VIEW remains portable after
                        // the session defaults change, even for a different target schema.
                        let state = self.ctx.state();
                        let namespace = &state.config_options().catalog;
                        let query = crate::sql_function::bind_view_query(
                            &state,
                            &create_view.query.to_string(),
                            &namespace.default_catalog,
                            &namespace.default_schema,
                        )?;
                        let mut bound_view = create_view.clone();
                        bound_view.query = Parser::new(&GenericDialect {})
                            .try_with_sql(&query)
                            .and_then(|mut parser| parser.parse_query())
                            .map_err(|error| {
                                DataFusionError::Plan(format!("Invalid view SQL: {error}"))
                            })?;
                        crate::read_files::sql(
                            &self.ctx,
                            &Statement::CreateView(bound_view).to_string(),
                            options,
                        )
                        .await
                    }
                }
            }
            Statement::CreateFunction(create_function) => {
                if self.is_paimon_function_name(&create_function.name) {
                    self.handle_create_function(create_function).await
                } else {
                    self.ctx.sql_with_options(sql, options).await
                }
            }
            Statement::DropFunction(drop_function)
                if drop_function
                    .func_desc
                    .iter()
                    .any(|function| self.is_paimon_function_name(&function.name)) =>
            {
                // sqlparser consumes TEMPORARY without retaining it in the function AST.
                let temporary = {
                    let mut parser = Parser::new(&GenericDialect {})
                        .try_with_sql(parsed_sql)
                        .map_err(|error| {
                            DataFusionError::Plan(format!("SQL parse error: {error}"))
                        })?;
                    while parser.consume_token(&Token::SemiColon) {}
                    parser.parse_keywords(&[Keyword::DROP, Keyword::TEMPORARY, Keyword::FUNCTION])
                };
                if temporary {
                    return Err(DataFusionError::NotImplemented(
                        "DROP TEMPORARY FUNCTION is not supported for Paimon catalogs".to_string(),
                    ));
                }
                let [function] = drop_function.func_desc.as_slice() else {
                    return Err(DataFusionError::Plan(
                        "Persistent DROP FUNCTION does not support multiple functions".to_string(),
                    ));
                };
                if let Some(behavior) = &drop_function.drop_behavior {
                    return Err(DataFusionError::Plan(format!(
                        "DROP FUNCTION {behavior} is not supported"
                    )));
                }
                if function.args.is_some() {
                    return Err(DataFusionError::Plan(
                        "DROP FUNCTION argument signatures are not supported".to_string(),
                    ));
                }
                let (catalog, _, identifier) = self.resolve_catalog_and_function(&function.name)?;
                catalog
                    .drop_function(&identifier, drop_function.if_exists)
                    .await
                    .map_err(to_datafusion_error)?;
                ok_result(&self.ctx)
            }
            Statement::Drop {
                object_type: ObjectType::Database,
                if_exists,
                names,
                cascade,
                restrict,
                purge,
                temporary,
                table,
            } => {
                let [name] = names.as_slice() else {
                    return Err(DataFusionError::Plan(
                        "DROP DATABASE requires exactly one database".to_string(),
                    ));
                };
                if *restrict || *purge || *temporary || table.is_some() {
                    return Err(DataFusionError::Plan(
                        "DROP DATABASE options are not supported".to_string(),
                    ));
                }
                self.handle_drop_database(name, *if_exists, *cascade).await
            }
            Statement::Drop {
                object_type,
                if_exists,
                names,
                cascade,
                restrict,
                purge,
                temporary,
                table,
            } if matches!(*object_type, ObjectType::Table | ObjectType::View) => {
                if *temporary {
                    self.handle_drop_temp_table(names, *if_exists)
                } else if *object_type == ObjectType::Table {
                    // Only intercept DROP TABLE for Paimon catalogs; fall through for others
                    let table_ref: TableReference = names[0].to_string().as_str().into();
                    if self.is_paimon_catalog_ref(&table_ref) {
                        self.handle_drop_table(names, *if_exists).await
                    } else {
                        self.ctx.sql_with_options(sql, options).await
                    }
                } else {
                    let targets_paimon_catalog = names.iter().any(|name| {
                        let table_ref: TableReference = name.to_string().as_str().into();
                        self.is_paimon_catalog_ref(&table_ref)
                    });
                    if !targets_paimon_catalog {
                        return self.ctx.sql_with_options(sql, options).await;
                    }
                    let [name] = names.as_slice() else {
                        return Err(DataFusionError::Plan(
                            "Persistent DROP VIEW does not support multiple views".to_string(),
                        ));
                    };
                    if *cascade {
                        return Err(DataFusionError::Plan(
                            "DROP VIEW CASCADE is not supported".to_string(),
                        ));
                    }
                    if *restrict {
                        return Err(DataFusionError::Plan(
                            "DROP VIEW RESTRICT is not supported".to_string(),
                        ));
                    }
                    if *purge {
                        return Err(DataFusionError::Plan(
                            "DROP VIEW PURGE is not supported".to_string(),
                        ));
                    }
                    if table.is_some() {
                        return Err(DataFusionError::Plan(
                            "DROP VIEW ON clauses are not supported".to_string(),
                        ));
                    }
                    let (catalog, _catalog_name, identifier) =
                        self.resolve_catalog_and_table(name)?;
                    self.handle_drop_view(&catalog, &identifier, *if_exists)
                        .await
                }
            }
            Statement::Query(_) | Statement::Explain { .. } => {
                let mut statement = statement.clone();
                if let Statement::Explain {
                    statement: inner, ..
                } = &mut statement
                {
                    if let Statement::Merge(merge) = inner.as_mut() {
                        *merge = self.normalize_merge_into(merge).await?;
                    }
                }
                let current_catalog = self.current_catalog_name();
                let current_database = self
                    .ctx
                    .state()
                    .config_options()
                    .catalog
                    .default_schema
                    .clone();
                let mut expanded = crate::sql_function::expand_statement(
                    &self.ctx.state(),
                    statement,
                    &self.catalogs,
                    &current_catalog,
                    &current_database,
                )
                .await?;
                Box::pin(self.fill_insert_columns(&mut expanded, options)).await?;
                let sql = expanded.to_string();
                if statement_insert(&expanded).is_some_and(sparse_insert_needs_planning) {
                    return Box::pin(self.insert_with_columns(
                        &sql,
                        &expanded,
                        enable_ident_normalization,
                        options,
                    ))
                    .await;
                }
                if let Statement::Query(query) = &expanded {
                    if let Some(plan) =
                        Box::pin(plan_single_table_wildcard(&self.ctx, query, &sql)).await?
                    {
                        options.verify_plan(&plan)?;
                        return self.ctx.execute_logical_plan(plan).await;
                    }
                }
                crate::read_files::sql(&self.ctx, &sql, options).await
            }
            _ => crate::read_files::sql(&self.ctx, sql, options).await,
        }
    }

    /// List the persisted columns of a positional INSERT into a data-evolution
    /// table, so DataFusion does not count the virtual `_ROW_ID`. Returns
    /// whether the statement changed.
    async fn fill_insert_columns(
        &self,
        statement: &mut Statement,
        options: SQLOptions,
    ) -> DFResult<bool> {
        let Some(insert) = statement_insert_mut(statement) else {
            return Ok(false);
        };
        // INSERT OVERWRITE ... PARTITION has its own handler, which already
        // works on the persisted columns.
        if !insert.columns.is_empty()
            || !insert.after_columns.is_empty()
            || insert.partitioned.is_some()
        {
            return Ok(false);
        }
        let (TableObject::TableName(name), Some(source)) = (&insert.table, &insert.source) else {
            return Ok(false);
        };
        let name =
            object_name_to_table_reference(name.clone(), self.ctx.enable_ident_normalization())?;
        // The planner reports a target that cannot be resolved.
        let Ok(provider) = self.ctx.table_provider(name).await else {
            return Ok(false);
        };
        let Some(provider) = provider.downcast_ref::<PaimonTableProvider>() else {
            return Ok(false);
        };
        let schema = provider.table().schema();
        if !schema.core_options().data_evolution_enabled() {
            return Ok(false);
        }
        // `SELECT *` from another data-evolution table also returns `_ROW_ID`.
        if !matches!(source.body.as_ref(), SetExpr::Values(_)) {
            // The planner reports a source that cannot be planned.
            let source = crate::read_files::sql(&self.ctx, &source.to_string(), options).await;
            if let Ok(source) = source {
                let plan = source.logical_plan();
                let origins: Vec<_> = (0..plan.schema().fields().len())
                    .map(|index| column_origin(plan, index))
                    .collect();
                let width = schema.fields().len();
                let row_id = origins
                    .iter()
                    .position(|origin| *origin != ColumnOrigin::Other);
                // As the one extra column at the end it lines up with the
                // target's own `_ROW_ID` and is not written, so keep the
                // positional mapping.
                if origins.len() == width + 1
                    && row_id == Some(width)
                    && origins[width] == ColumnOrigin::RowId
                {
                    return Ok(false);
                }
                // Anywhere else it would be written as if it were user data.
                if let Some(index) = row_id.filter(|_| origins.len() == width) {
                    return Err(DataFusionError::Plan(format!(
                        "Column {} of the INSERT source contains the virtual {ROW_ID_FIELD_NAME} \
                         of a data-evolution table. Leave it out of the source, or list the \
                         target columns to write it",
                        index + 1
                    )));
                }
            }
        }
        insert.columns = schema
            .fields()
            .iter()
            .map(|field| ObjectName::from(vec![Ident::with_quote('"', field.name())]))
            .collect();
        Ok(true)
    }

    async fn insert_with_columns(
        &self,
        sql: &str,
        statement: &Statement,
        enable_ident_normalization: bool,
        options: SQLOptions,
    ) -> DFResult<DataFrame> {
        let insert = statement_insert(statement).expect("caller resolved an INSERT statement");
        let rewrite = insert.partitioned.is_some() || insert_has_default(insert);
        let mut rewritten = None;
        if rewrite {
            let mut sparse = false;
            if let TableObject::TableName(name) = &insert.table {
                let name =
                    object_name_to_table_reference(name.clone(), enable_ident_normalization)?;
                let provider = self.ctx.table_provider(name).await?;
                if let Some(provider) = provider.downcast_ref::<PaimonTableProvider>() {
                    let schema = provider.table().schema();
                    sparse = is_sparse_insert_table(schema);
                    if sparse {
                        rewritten = Some(rewrite_sparse_insert(
                            insert,
                            schema,
                            enable_ident_normalization,
                            &self.ctx.state(),
                        )?);
                    }
                }
            }
            if !sparse {
                return crate::read_files::sql(&self.ctx, sql, options).await;
            }
        }
        let columns = &rewritten.as_ref().unwrap_or(insert).columns;
        let rewritten_sql = rewritten.as_ref().map(|insert| {
            let mut statement = statement.clone();
            match &mut statement {
                Statement::Insert(target) => *target = insert.clone(),
                Statement::Prepare { statement, .. } | Statement::Explain { statement, .. } => {
                    **statement = Statement::Insert(insert.clone());
                }
                _ => unreachable!("caller resolved an INSERT statement"),
            }
            statement.to_string()
        });
        let sql = rewritten_sql.as_deref().unwrap_or(sql);
        crate::read_files::sql_with_plan(&self.ctx, sql, options, |plan| {
            project_sparse_insert(plan, columns, enable_ident_normalization)
        })
        .await
    }

    /// Rewrite time-travel references to temporary snapshot providers.
    /// The tracker removes registrations after planning.
    async fn handle_time_travel_query(
        &self,
        sql: &str,
        sql_options: SQLOptions,
    ) -> DFResult<DataFrame> {
        let mut tracker = crate::merge_into::TempTableTracker::new(self);

        let version_clauses = extract_all_version_as_of(sql);
        let timestamp_clauses = extract_all_timestamp_as_of(sql);

        if version_clauses.is_empty() && timestamp_clauses.is_empty() {
            return Err(DataFusionError::Plan(
                "Failed to parse time-travel clause in SQL".to_string(),
            ));
        }

        let mut replacements: Vec<((usize, usize), String)> = Vec::new();
        let mut names = HashMap::new();

        for info in &version_clauses {
            let table_ref: datafusion::common::TableReference = info.table_name.as_str().into();
            let (catalog, catalog_name, identifier) =
                self.resolve_table_name_from_ref(&table_ref)?;
            let provider = self
                .time_travel_provider(
                    &catalog,
                    &catalog_name,
                    &identifier,
                    TimeTravelClause::Version(info.version.clone()),
                )
                .await?;

            let uuid_name = format!("__paimon_tt_{}", uuid::Uuid::new_v4().as_simple());
            self.register_temp_table(uuid_name.as_str(), provider)?;
            tracker.register(&uuid_name);
            names.insert(uuid_name.clone(), info.name.clone());
            replacements.push((info.clause_range, uuid_name));
        }

        for info in &timestamp_clauses {
            let table_ref: datafusion::common::TableReference = info.table_name.as_str().into();
            let (catalog, catalog_name, identifier) =
                self.resolve_table_name_from_ref(&table_ref)?;
            let millis = Self::parse_timestamp_to_millis(&info.timestamp)?;
            let provider = self
                .time_travel_provider(
                    &catalog,
                    &catalog_name,
                    &identifier,
                    TimeTravelClause::TimestampMillis(millis),
                )
                .await?;

            let uuid_name = format!("__paimon_tt_{}", uuid::Uuid::new_v4().as_simple());
            self.register_temp_table(uuid_name.as_str(), provider)?;
            tracker.register(&uuid_name);
            names.insert(uuid_name.clone(), info.name.clone());
            replacements.push((info.clause_range, uuid_name));
        }

        // Replace from right to left to preserve byte offsets.
        replacements.sort_by_key(|r| std::cmp::Reverse(r.0 .0));

        let mut rewritten_sql = sql.to_string();
        for ((start, end), uuid_name) in &replacements {
            rewritten_sql = format!(
                "{}{}{}",
                &rewritten_sql[..*start],
                uuid_name,
                &rewritten_sql[*end..]
            );
        }

        let current_catalog = self.current_catalog_name();
        let current_database = self
            .ctx
            .state()
            .config_options()
            .catalog
            .default_schema
            .clone();
        if let Ok((mut statements, _)) = parse_sql_statements(&rewritten_sql) {
            if let [statement] = statements.as_mut_slice() {
                let mut aliases = TimeTravelAliases {
                    names,
                    changed: false,
                };
                let _ = datafusion::sql::sqlparser::ast::VisitMut::visit(statement, &mut aliases);
                if aliases.changed {
                    rewritten_sql = statement.to_string();
                }
            }
            if statements.len() == 1
                && statement_insert(&statements[0]).is_some_and(sparse_insert_needs_planning)
            {
                let statement = crate::sql_function::expand_statement(
                    &self.ctx.state(),
                    statements.remove(0),
                    &self.catalogs,
                    &current_catalog,
                    &current_database,
                )
                .await?;
                return Box::pin(self.insert_with_columns(
                    &statement.to_string(),
                    &statement,
                    self.ctx.enable_ident_normalization(),
                    sql_options,
                ))
                .await;
            }
        }
        let mut expanded = crate::sql_function::expand_sql(
            &self.ctx.state(),
            &rewritten_sql,
            &self.catalogs,
            &current_catalog,
            &current_database,
        )
        .await?;
        if let Ok((mut statements, _)) = parse_sql_statements(&expanded) {
            if statements.len() == 1
                && Box::pin(self.fill_insert_columns(&mut statements[0], sql_options)).await?
            {
                expanded = statements[0].to_string();
            }
        }
        crate::read_files::sql(&self.ctx, &expanded, sql_options).await
    }

    async fn time_travel_provider(
        &self,
        catalog: &Arc<dyn Catalog>,
        catalog_name: &str,
        identifier: &Identifier,
        clause: TimeTravelClause,
    ) -> DFResult<Arc<dyn TableProvider>> {
        use crate::catalog::EngineTimeTravel;
        use paimon::spec::{SCAN_TIMESTAMP_MILLIS_OPTION, SCAN_VERSION_OPTION};

        let parsed = identifier
            .parsed_object_name()
            .map_err(to_datafusion_error)?;
        let base = Identifier::new(
            identifier.database().to_string(),
            parsed.table().to_string(),
        );
        let loaded = catalog
            .load_table(&base)
            .await
            .map_err(to_datafusion_error)?;
        if let paimon::catalog::LoadedTable::External(external) = &loaded {
            if parsed.branch().is_some() {
                return Err(plan_datafusion_err!(
                    "branches are not supported for '{}' tables ('{}')",
                    external.declared(),
                    identifier.full_name()
                ));
            }
            if parsed.system_table().is_some() {
                return Err(crate::catalog::unsupported_engine_time_travel(
                    external.declared(),
                    &identifier.full_name(),
                ));
            }
            let travel = match clause {
                TimeTravelClause::Version(version) => {
                    EngineTimeTravel::Snapshot(crate::catalog::parse_engine_snapshot_id(&version)?)
                }
                TimeTravelClause::TimestampMillis(millis) => {
                    EngineTimeTravel::TimestampMillis(millis)
                }
            };
            let provider = self
                .ctx
                .catalog(catalog_name)
                .ok_or_else(|| plan_datafusion_err!("Unknown catalog '{catalog_name}'"))?;
            let provider = provider
                .downcast_ref::<crate::catalog::PaimonCatalogProvider>()
                .ok_or_else(|| {
                    plan_datafusion_err!("Catalog '{catalog_name}' is not a Paimon catalog")
                })?;
            return provider
                .table_at_time_travel(
                    crate::EngineTableRequest::new(
                        base.database().to_string(),
                        base.object().to_string(),
                        external.declared(),
                    ),
                    travel,
                )
                .await;
        }

        let (table, base, system_name) =
            crate::table_loader::loaded_table_for_read(loaded, identifier).await?;
        let (option, value) = match clause {
            TimeTravelClause::Version(version) => (SCAN_VERSION_OPTION, version),
            TimeTravelClause::TimestampMillis(millis) => {
                (SCAN_TIMESTAMP_MILLIS_OPTION, millis.to_string())
            }
        };
        let mut options = self.dynamic_options.read().unwrap().clone();
        options.insert(option.to_string(), value);
        let table = table
            .copy_with_time_travel(options)
            .await
            .map_err(|error| {
                to_datafusion_error(error).context(format!(
                    "Resolving time travel for {catalog_name}.{}",
                    identifier.full_name()
                ))
            })?;
        if let Some(system_name) = system_name {
            crate::system_tables::provider_for_table(
                Arc::clone(catalog),
                base,
                table,
                &system_name,
            )?
            .ok_or_else(|| plan_datafusion_err!("Unknown Paimon system table: {system_name}"))
        } else {
            let mut provider = PaimonTableProvider::try_new_with_blob_reader_registry(
                table,
                self.blob_reader_registry.clone(),
            )?;
            let catalog_provider = self.ctx.catalog(catalog_name);
            if let Some(catalog) = catalog_provider
                .as_ref()
                .and_then(|c| c.downcast_ref::<PaimonCatalogProvider>())
            {
                provider =
                    provider.with_schema_force_view_types(catalog.schema_force_view_types())?;
            }
            Ok(Arc::new(provider))
        }
    }

    /// Parse a timestamp string to milliseconds since epoch (using local timezone).
    fn parse_timestamp_to_millis(ts: &str) -> DFResult<i64> {
        use chrono::{Local, NaiveDateTime, TimeZone};

        let naive = NaiveDateTime::parse_from_str(ts, "%Y-%m-%d %H:%M:%S").map_err(|e| {
            DataFusionError::Plan(format!(
                "Cannot parse time travel timestamp '{ts}': {e}. Expected format: YYYY-MM-DD HH:MM:SS"
            ))
        })?;
        let local = Local.from_local_datetime(&naive).single().ok_or_else(|| {
            DataFusionError::Plan(format!("Ambiguous or invalid local time: '{ts}'"))
        })?;
        Ok(local.timestamp_millis())
    }

    /// Resolve a TableReference to (catalog, catalog_name, Identifier).
    fn resolve_table_name_from_ref(
        &self,
        table_ref: &datafusion::common::TableReference,
    ) -> DFResult<(Arc<dyn Catalog>, String, Identifier)> {
        match table_ref {
            datafusion::common::TableReference::Full {
                catalog,
                schema,
                table,
            } => {
                let catalog_arc = self
                    .catalogs
                    .get(catalog.as_ref())
                    .ok_or_else(|| DataFusionError::Plan(format!("Unknown catalog '{catalog}'")))?;
                Ok((
                    catalog_arc.clone(),
                    catalog.to_string(),
                    Identifier::new(schema.as_ref(), table.as_ref()),
                ))
            }
            datafusion::common::TableReference::Partial { schema, table } => {
                let catalog = self.current_catalog()?;
                let catalog_name = self.current_catalog_name();
                Ok((
                    catalog,
                    catalog_name,
                    Identifier::new(schema.as_ref(), table.as_ref()),
                ))
            }
            datafusion::common::TableReference::Bare { table } => {
                let catalog = self.current_catalog()?;
                let catalog_name = self.current_catalog_name();
                let default_schema = self
                    .ctx
                    .state()
                    .config_options()
                    .catalog
                    .default_schema
                    .clone();
                Ok((
                    catalog,
                    catalog_name,
                    Identifier::new(default_schema, table.as_ref()),
                ))
            }
        }
    }

    async fn handle_create_table(
        &self,
        catalog: &Arc<dyn Catalog>,
        ct: &CreateTable,
        partition_keys: Vec<String>,
        enable_ident_normalization: bool,
    ) -> DFResult<DataFrame> {
        if ct.external {
            return Err(DataFusionError::Plan(
                "CREATE EXTERNAL TABLE is not supported. Use CREATE TABLE instead.".to_string(),
            ));
        }
        if ct.location.is_some() {
            return Err(DataFusionError::Plan(
                "LOCATION is not supported for Paimon tables. Table path is determined by the catalog warehouse.".to_string(),
            ));
        }
        if ct.query.is_some() {
            return Err(DataFusionError::Plan(
                "CREATE TABLE AS SELECT is not yet supported for Paimon tables.".to_string(),
            ));
        }
        if ct.like.is_some() {
            return Err(DataFusionError::Plan(
                "CREATE TABLE LIKE is not supported for Paimon tables.".to_string(),
            ));
        }
        if ct.clone.is_some() {
            return Err(DataFusionError::Plan(
                "CREATE TABLE CLONE is not supported for Paimon tables.".to_string(),
            ));
        }

        let identifier = self.resolve_table_name(&ct.name)?;

        let mut builder = paimon::spec::Schema::builder();
        let mut comments = Vec::new();
        if let Some(comment) = &ct.comment {
            comments.push(comment);
        }
        let options = match &ct.table_options {
            CreateTableOptions::With(options)
            | CreateTableOptions::Options(options)
            | CreateTableOptions::TableProperties(options)
            | CreateTableOptions::Plain(options) => options.as_slice(),
            CreateTableOptions::None => &[],
        };
        for option in options {
            if let SqlOption::Comment(comment) = option {
                comments.push(comment);
            }
        }
        if comments.len() > 1 {
            return Err(DataFusionError::Plan("Duplicate table COMMENT".into()));
        }
        if let Some(CommentDef::WithEq(comment) | CommentDef::WithoutEq(comment)) =
            comments.first().copied()
        {
            builder = builder.comment(Some(comment.clone()));
        }
        let table_options: HashMap<_, _> =
            extract_options(&ct.table_options)?.into_iter().collect();
        let column_names: Vec<String> = ct
            .columns
            .iter()
            .map(|column| normalize_schema_identifier(&column.name, enable_ident_normalization))
            .collect();

        // Columns
        for (col, column_name) in ct.columns.iter().zip(&column_names) {
            let paimon_type = column_def_to_paimon_type(col)?;
            let comment = column_def_comment(col);
            let default = column_def_default(col)?;
            builder = builder.field(
                PaimonDataField::new(0, column_name.clone(), paimon_type)
                    .with_description(comment)
                    .with_default_value(default),
            );
        }

        builder = builder.primary_key(extract_primary_keys(ct, enable_ident_normalization)?);

        // Partition keys (extracted and validated before parsing)
        if !partition_keys.is_empty() {
            for pk in &partition_keys {
                if !column_names.contains(pk) {
                    return Err(DataFusionError::Plan(format!(
                        "PARTITIONED BY column '{pk}' is not defined in the table"
                    )));
                }
            }
            builder = builder.partition_keys(partition_keys);
        }

        // Table options from WITH ('key' = 'value', ...)
        for (k, v) in table_options {
            builder = builder.option(k, v);
        }

        let schema = builder.build().map_err(to_datafusion_error)?;

        catalog
            .create_table(&identifier, schema, ct.if_not_exists)
            .await
            .map_err(to_datafusion_error)?;

        ok_result(&self.ctx)
    }

    async fn handle_create_temp_table(
        &self,
        ct: &CreateTable,
        sql_options: SQLOptions,
    ) -> DFResult<DataFrame> {
        let table_ref: TableReference = ct.name.to_string().as_str().into();

        if ct.if_not_exists && self.temp_table_exist(table_ref.clone())? {
            return ok_result(&self.ctx);
        }

        // Build the schema from column definitions if provided
        let declared_schema = if !ct.columns.is_empty() {
            let fields: Vec<Field> = ct
                .columns
                .iter()
                .map(|col| {
                    let paimon_type = column_def_to_paimon_type(col)?;
                    paimon::arrow::paimon_type_to_arrow_field(&col.name.value, &paimon_type)
                        .map_err(to_datafusion_error)
                })
                .collect::<DFResult<Vec<_>>>()?;
            Some(Arc::new(Schema::new(fields)))
        } else {
            None
        };

        if let Some(query) = &ct.query {
            // CREATE TEMPORARY TABLE ... AS SELECT ...
            let query_sql = query.to_string();
            let df = crate::read_files::sql(&self.ctx, &query_sql, sql_options).await?;
            let schema = df.schema().inner().clone();
            // Derive the result schema before execution so a query that returns
            // no batches still exposes its declared names and logical types.
            let output_schema = if let Some(declared) = &declared_schema {
                let target_fields = declared.fields();
                let select_col_count = schema.fields().len();
                let declared_col_count = target_fields.len();
                if select_col_count < declared_col_count {
                    return Err(DataFusionError::Plan(format!(
                        "CREATE TEMPORARY TABLE AS SELECT: declared {declared_col_count} column(s) \
                         but SELECT query returns only {select_col_count} column(s)"
                    )));
                }
                Arc::new(Schema::new(
                    target_fields
                        .iter()
                        .map(|field| Arc::new(field.as_ref().clone().with_nullable(true)))
                        .chain(schema.fields().iter().skip(declared_col_count).cloned())
                        .collect::<Vec<_>>(),
                ))
            } else {
                schema
            };
            let mut batches = df.collect().await?;
            if declared_schema.is_some() {
                for batch in &mut batches {
                    let columns = batch
                        .columns()
                        .iter()
                        .zip(output_schema.fields())
                        .map(|(col, field)| {
                            if col.data_type() == field.data_type() {
                                Ok(col.clone())
                            } else {
                                cast(col, field.data_type())
                            }
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    *batch = RecordBatch::try_new(output_schema.clone(), columns)?;
                }
            }
            let schema = batches
                .first()
                .map(|batch| batch.schema())
                .unwrap_or(output_schema);
            let mem_table = MemTable::try_new(schema, vec![batches])?;
            self.register_temp_table(table_ref, Arc::new(mem_table))?;
        } else if let Some(schema) = declared_schema {
            // CREATE TEMPORARY TABLE (col1 TYPE, col2 TYPE, ...) — no data, just the schema
            let mem_table = MemTable::try_new(schema, vec![vec![]])?;
            self.register_temp_table(table_ref, Arc::new(mem_table))?;
        } else {
            return Err(DataFusionError::Plan(
                "CREATE TEMPORARY TABLE requires column definitions or AS SELECT".to_string(),
            ));
        }

        ok_result(&self.ctx)
    }

    fn handle_drop_temp_table(&self, names: &[ObjectName], if_exists: bool) -> DFResult<DataFrame> {
        for name in names {
            let table_ref: TableReference = name.to_string().as_str().into();
            if if_exists && !self.temp_table_exist(table_ref.clone())? {
                continue;
            }
            self.deregister_temp_table(table_ref)?;
        }
        ok_result(&self.ctx)
    }

    async fn handle_drop_table(
        &self,
        names: &[ObjectName],
        if_exists: bool,
    ) -> DFResult<DataFrame> {
        let targets = names
            .iter()
            .map(|name| self.resolve_catalog_and_table(name))
            .collect::<DFResult<Vec<_>>>()?;
        for (catalog, _, identifier) in targets {
            catalog
                .drop_table(&identifier, if_exists)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }
        ok_result(&self.ctx)
    }

    async fn handle_drop_view(
        &self,
        catalog: &Arc<dyn Catalog>,
        identifier: &Identifier,
        if_exists: bool,
    ) -> DFResult<DataFrame> {
        catalog
            .drop_view(identifier, if_exists)
            .await
            .map_err(to_datafusion_error)?;
        ok_result(&self.ctx)
    }

    async fn handle_show_create_table(
        &self,
        sql: &str,
        name: &ObjectName,
        sql_options: SQLOptions,
    ) -> DFResult<DataFrame> {
        // Temporary objects shadow catalog tables; as in DataFusion, one without a
        // definition shows NULL.
        if let Some((catalog_name, database, table, temp)) = self.temp_table_for(name).await? {
            return self.show_create_result(
                catalog_name,
                database,
                table,
                temp.get_table_definition(),
                true,
            );
        }
        let (catalog, catalog_name, identifier) = self.resolve_catalog_and_table(name)?;
        let definition = match catalog.load_table(&identifier).await {
            Ok(paimon::catalog::LoadedTable::External(external)) => {
                let catalog_provider = self
                    .ctx
                    .catalog(&catalog_name)
                    .ok_or_else(|| plan_datafusion_err!("Unknown catalog '{catalog_name}'"))?;
                engine_table_definition(catalog_provider, &identifier, external.declared()).await?
            }
            Ok(paimon::catalog::LoadedTable::Paimon(table)) => {
                crate::table_loader::ensure_paimon_served(&table, &identifier)?;
                crate::table::build_table_definition(&table)?
            }
            Ok(paimon::catalog::LoadedTable::Object(_)) => {
                return Err(plan_datafusion_err!(
                    "table '{}' is declared 'object-table' and cannot be read as a Paimon table",
                    identifier.full_name()
                ));
            }
            Ok(_) => {
                return Err(plan_datafusion_err!(
                    "table '{}' cannot be read as a Paimon table",
                    identifier.full_name()
                ));
            }
            Err(paimon::Error::TableNotExist { .. }) => {
                return self.ctx.sql_with_options(sql, sql_options).await;
            }
            Err(e) => return Err(to_datafusion_error(e)),
        };
        self.show_create_result(
            catalog_name,
            identifier.database().to_string(),
            identifier.object().to_string(),
            Some(&definition),
            false,
        )
    }

    async fn handle_show_create_view(&self, name: &ObjectName) -> DFResult<DataFrame> {
        if let Some((catalog, database, view, provider)) = self.temp_table_for(name).await? {
            return self.show_create_provider_view(catalog, database, view, provider, true);
        }
        let table_ref =
            object_name_to_table_reference(name.clone(), self.ctx.enable_ident_normalization())?;
        if !self.is_paimon_catalog_ref(&table_ref) {
            let provider = self.ctx.table_provider(table_ref.clone()).await?;
            let config = self.ctx.copied_config();
            let config = &config.options().catalog;
            let resolved = table_ref.resolve(&config.default_catalog, &config.default_schema);
            return self.show_create_provider_view(
                resolved.catalog.to_string(),
                resolved.schema.to_string(),
                resolved.table.to_string(),
                provider,
                false,
            );
        }
        let config = self.ctx.copied_config();
        let defaults = &config.options().catalog;
        let resolved = table_ref.resolve(&defaults.default_catalog, &defaults.default_schema);
        let catalog_name = resolved.catalog.to_string();
        let catalog = self
            .catalogs
            .get(&catalog_name)
            .ok_or_else(|| plan_datafusion_err!("Unknown catalog '{catalog_name}'"))?;
        let identifier = Identifier::new(resolved.schema.to_string(), resolved.table.to_string());
        // Read the stored definition directly: SHOW CREATE must not execute or
        // plan the view's query, including when a dependency no longer exists.
        let view = catalog
            .get_view(&identifier)
            .await
            .map_err(to_datafusion_error)?;
        let columns = view
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().to_string())
            .collect::<Vec<_>>();
        let definition = view_definition(
            &catalog_name,
            identifier.database(),
            identifier.object(),
            &columns,
            &typed_view_query(&view)?,
            false,
        );
        self.show_create_result(
            catalog_name,
            identifier.database().into(),
            identifier.object().into(),
            Some(&definition),
            false,
        )
    }

    fn show_create_provider_view(
        &self,
        catalog: String,
        database: String,
        view: String,
        provider: Arc<dyn TableProvider>,
        temporary: bool,
    ) -> DFResult<DataFrame> {
        if provider.table_type() != datafusion::datasource::TableType::View {
            return Err(plan_datafusion_err!(
                "'{}.{}.{}' is not a view",
                catalog,
                database,
                view
            ));
        }
        let columns = provider
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        let definition = provider
            .get_table_definition()
            .map(|stored| -> DFResult<String> {
                // DataFusion stores CREATE VIEW, whereas Paimon temporary views
                // store only their query. Neither the provider nor a bare table
                // scan reliably records the namespace used at creation.
                let (statements, _) = parse_sql_statements(stored)?;
                let (query, query_sql) = match statements.as_slice() {
                    [Statement::CreateView(create)] => {
                        (create.query.as_ref(), create.query.to_string())
                    }
                    [Statement::Query(query)] => (query.as_ref(), stored.to_string()),
                    _ => {
                        return Err(plan_datafusion_err!(
                            "Stored view definition must contain one query or CREATE VIEW statement"
                        ));
                    }
                };
                crate::sql_function::validate_bound_view_query(
                    query,
                    self.ctx.enable_ident_normalization(),
                )?;
                Ok(view_definition(
                    &catalog, &database, &view, &columns, &query_sql, temporary,
                ))
            })
            .transpose()?;
        self.show_create_result(catalog, database, view, definition.as_deref(), true)
    }

    /// The temporary table or view `name` resolves to in queries.
    pub(crate) async fn temp_table_for(
        &self,
        name: &ObjectName,
    ) -> DFResult<Option<(String, String, String, Arc<dyn TableProvider>)>> {
        let enable_ident_normalization = self.ctx.enable_ident_normalization();
        let parts: Vec<String> = name
            .0
            .iter()
            .filter_map(|part| part.as_ident())
            .map(|ident| normalize_schema_identifier(ident, enable_ident_normalization))
            .collect();
        let table_ref = match parts.as_slice() {
            [table] => TableReference::bare(table.as_str()),
            [database, table] => TableReference::partial(database.as_str(), table.as_str()),
            [catalog, database, table] => {
                TableReference::full(catalog.as_str(), database.as_str(), table.as_str())
            }
            _ => return Ok(None),
        };
        let (catalog_name, database, table) = self.resolve_temp_table_name(table_ref)?;
        // Queries resolve information_schema before consulting the catalog.
        if database == datafusion::catalog::information_schema::INFORMATION_SCHEMA
            && self.ctx.copied_config().information_schema()
        {
            return Ok(None);
        }
        let Some(catalog_provider) = self.ctx.catalog(&catalog_name) else {
            return Ok(None);
        };
        let Some(provider) =
            catalog_provider.downcast_ref::<crate::catalog::PaimonCatalogProvider>()
        else {
            return Ok(None);
        };
        Ok(provider
            .temp_table(&database, &table)
            .await?
            .map(|temp| (catalog_name, database, table, temp)))
    }

    /// Reject writes that would bypass a temporary object and mutate the
    /// persistent table it shadows.
    pub(crate) async fn reject_temporary_write_target(
        &self,
        name: &ObjectName,
        operation: &str,
    ) -> DFResult<()> {
        if self.temp_table_for(name).await?.is_some() {
            return Err(DataFusionError::NotImplemented(format!(
                "{operation} on temporary tables or views is not supported"
            )));
        }
        Ok(())
    }

    fn show_create_result(
        &self,
        catalog_name: String,
        database: String,
        table: String,
        definition: Option<&str>,
        nullable: bool,
    ) -> DFResult<DataFrame> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("table_catalog", ArrowDataType::Utf8, false),
            Field::new("table_schema", ArrowDataType::Utf8, false),
            Field::new("table_name", ArrowDataType::Utf8, false),
            Field::new("definition", ArrowDataType::Utf8, nullable),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![catalog_name])),
                Arc::new(StringArray::from(vec![database])),
                Arc::new(StringArray::from(vec![table])),
                Arc::new(StringArray::from(vec![definition])),
            ],
        )?;
        self.ctx.read_batch(batch)
    }

    async fn handle_create_database(
        &self,
        name: &ObjectName,
        if_not_exists: bool,
    ) -> DFResult<DataFrame> {
        let (catalog, _, database) = self.resolve_catalog_and_database(name)?;
        catalog
            .create_database(&database, if_not_exists, Default::default())
            .await
            .map_err(to_datafusion_error)?;
        ok_result(&self.ctx)
    }

    async fn handle_drop_database(
        &self,
        name: &ObjectName,
        if_exists: bool,
        cascade: bool,
    ) -> DFResult<DataFrame> {
        let (catalog, _, database) = self.resolve_catalog_and_database(name)?;
        catalog
            .drop_database(&database, if_exists, cascade)
            .await
            .map_err(to_datafusion_error)?;
        ok_result(&self.ctx)
    }

    async fn handle_use_database(&self, name: &ObjectName) -> DFResult<DataFrame> {
        let (catalog, catalog_name, database) = self.resolve_catalog_and_database(name)?;
        if database.contains('\'') {
            return Err(DataFusionError::Plan(
                "Database name must not contain single quotes".to_string(),
            ));
        }
        catalog
            .get_database(&database)
            .await
            .map_err(to_datafusion_error)?;
        self.set_current_catalog_inner(catalog_name).await?;
        self.set_current_database(&database).await?;
        ok_result(&self.ctx)
    }

    async fn handle_alter_table(
        &self,
        catalog: &Arc<dyn Catalog>,
        name: &ObjectName,
        operations: &[AlterTableOperation],
        if_exists: bool,
        enable_ident_normalization: bool,
    ) -> DFResult<DataFrame> {
        let has_partition_operation = operations.iter().any(|operation| {
            matches!(
                operation,
                AlterTableOperation::AddPartitions { .. }
                    | AlterTableOperation::DropPartitions { .. }
            )
        });
        if has_partition_operation {
            Self::ensure_partition_command_target(name, "ALTER TABLE")?;
        } else {
            Self::ensure_main_branch_write_target(name, "ALTER TABLE")?;
        }
        self.reject_temporary_write_target(name, "ALTER TABLE")
            .await?;
        let identifier = self.resolve_table_name(name)?;

        if operations.len() > 1
            && operations
                .iter()
                .any(|operation| matches!(operation, AlterTableOperation::RenameTable { .. }))
        {
            return Err(DataFusionError::Plan(
                "ALTER TABLE RENAME TO must be used alone".to_string(),
            ));
        }
        // A statement may drop several partitions, but only partitions: mixing the drop
        // with schema changes would commit two unrelated changes under one statement.
        let drop_partition_requests = operations
            .iter()
            .filter_map(|operation| match operation {
                AlterTableOperation::DropPartitions {
                    partitions,
                    if_exists: partition_if_exists,
                } => Some((partitions.as_slice(), *partition_if_exists)),
                _ => None,
            })
            .collect::<Vec<_>>();
        if !drop_partition_requests.is_empty() {
            if drop_partition_requests.len() != operations.len() {
                return Err(DataFusionError::Plan(
                    "ALTER TABLE DROP PARTITION must be used alone".to_string(),
                ));
            }
            return self
                .handle_drop_partitions(
                    catalog,
                    &identifier,
                    &drop_partition_requests,
                    if_exists,
                    enable_ident_normalization,
                )
                .await;
        }
        if operations
            .iter()
            .any(|operation| matches!(operation, AlterTableOperation::AddPartitions { .. }))
            && operations.len() != 1
        {
            return Err(DataFusionError::Plan(
                "ALTER TABLE ADD PARTITION cannot be combined with other operations".to_string(),
            ));
        }

        // `ADD COLUMN IF NOT EXISTS` and `DROP COLUMN IF EXISTS` depend on the columns
        // left by the preceding operations of the statement.
        let has_column_guard = operations.iter().any(|operation| {
            matches!(
                operation,
                AlterTableOperation::AddColumn {
                    if_not_exists: true,
                    ..
                } | AlterTableOperation::DropColumn {
                    if_exists: true,
                    ..
                }
            )
        });
        let mut columns = HashSet::new();
        if has_column_guard {
            match catalog.get_table(&identifier).await {
                Ok(table) => columns.extend(
                    table
                        .schema()
                        .fields()
                        .iter()
                        .map(|field| field.name().to_string()),
                ),
                Err(error) if if_exists && is_table_not_exist(&error) => {
                    return ok_result(&self.ctx);
                }
                Err(error) => return Err(to_datafusion_error(error)),
            }
        }

        let mut changes = Vec::new();
        let mut rename_to: Option<Identifier> = None;

        for op in operations {
            match op {
                AlterTableOperation::AddColumn {
                    if_not_exists,
                    column_def,
                    column_position,
                    ..
                } => {
                    let name =
                        normalize_schema_identifier(&column_def.name, enable_ident_normalization);
                    if !columns.insert(name) && *if_not_exists {
                        continue;
                    }
                    changes.push(column_def_to_add_column(
                        column_def,
                        column_position.as_ref(),
                        enable_ident_normalization,
                    )?);
                }
                AlterTableOperation::DropColumn {
                    column_names,
                    if_exists: column_if_exists,
                    ..
                } => {
                    for col in column_names {
                        let name = normalize_schema_identifier(col, enable_ident_normalization);
                        if !columns.remove(&name) && *column_if_exists {
                            continue;
                        }
                        changes.push(SchemaChange::drop_column(name));
                    }
                }
                AlterTableOperation::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    let old_name =
                        normalize_schema_identifier(old_column_name, enable_ident_normalization);
                    let new_name =
                        normalize_schema_identifier(new_column_name, enable_ident_normalization);
                    columns.remove(&old_name);
                    columns.insert(new_name.clone());
                    changes.push(SchemaChange::rename_column(old_name, new_name));
                }
                AlterTableOperation::AlterColumn { column_name, op } => {
                    changes.push(alter_column_to_schema_change(
                        column_name,
                        op,
                        enable_ident_normalization,
                    )?);
                }
                AlterTableOperation::ModifyColumn {
                    col_name,
                    data_type,
                    options,
                    column_position,
                } => {
                    if column_position.is_some() {
                        return Err(DataFusionError::Plan(
                            "MODIFY COLUMN FIRST/AFTER is not supported".into(),
                        ));
                    }
                    let name = normalize_schema_identifier(col_name, enable_ident_normalization);
                    let target = sql_data_type_to_paimon_type(data_type, true)?;
                    if matches!(
                        target,
                        PaimonDataType::Row(_)
                            | PaimonDataType::Array(_)
                            | PaimonDataType::Map(_)
                            | PaimonDataType::Multiset(_)
                    ) {
                        return Err(DataFusionError::NotImplemented("MODIFY COLUMN supports scalar types; nested field evolution requires preserving nested field IDs".into()));
                    }
                    changes.push(SchemaChange::UpdateColumnType {
                        field_names: vec![name.clone()],
                        new_data_type: target,
                        keep_nullability: true,
                    });
                    let mut nullability = false;
                    let mut comment = false;
                    for option in options {
                        match option {
                            ColumnOption::Null | ColumnOption::NotNull if !nullability => {
                                nullability = true;
                                changes.push(SchemaChange::update_column_nullability(
                                    name.clone(),
                                    matches!(option, ColumnOption::Null),
                                ));
                            }
                            ColumnOption::Comment(value) if !comment => {
                                comment = true;
                                changes.push(SchemaChange::update_column_comment(
                                    name.clone(),
                                    value.clone(),
                                ));
                            }
                            _ => {
                                return Err(DataFusionError::Plan(format!(
                                    "Unsupported or repeated MODIFY COLUMN option: {option}"
                                )))
                            }
                        }
                    }
                }
                AlterTableOperation::RenameTable { table_name } => {
                    let (RenameTableNameKind::To(new_name) | RenameTableNameKind::As(new_name)) =
                        table_name;
                    rename_to = self
                        .resolve_rename_target(catalog, name, &identifier, new_name, if_exists)
                        .await?;
                }
                AlterTableOperation::SetTblProperties { table_properties }
                | AlterTableOperation::SetOptionsParens {
                    options: table_properties,
                } => {
                    for opt in table_properties {
                        if let SqlOption::KeyValue { key, value } = opt {
                            changes.push(SchemaChange::set_option(
                                key.value.clone(),
                                option_value(value),
                            ));
                        }
                    }
                }
                AlterTableOperation::AddPartitions {
                    if_not_exists,
                    new_partitions,
                } => {
                    return crate::format_partition_ddl::execute_add_partitions(
                        self,
                        catalog,
                        &identifier,
                        new_partitions,
                        *if_not_exists,
                        if_exists,
                        enable_ident_normalization,
                    )
                    .await;
                }
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "Unsupported ALTER TABLE operation: {other}"
                    )));
                }
            }
        }

        if let Some(new_identifier) = rename_to {
            catalog
                .rename_table(&identifier, &new_identifier, if_exists)
                .await
                .map_err(to_datafusion_error)?;
        }

        if !changes.is_empty() {
            catalog
                .alter_table(&identifier, changes, if_exists)
                .await
                .map_err(to_datafusion_error)?;
        }

        ok_result(&self.ctx)
    }

    /// Resolve the new name of `ALTER TABLE ... RENAME TO`. A name without a database
    /// keeps the table in its database. Returns `None` if `IF EXISTS` skips the rename.
    async fn resolve_rename_target(
        &self,
        catalog: &Arc<dyn Catalog>,
        source_name: &ObjectName,
        source: &Identifier,
        new_name: &ObjectName,
        if_exists: bool,
    ) -> DFResult<Option<Identifier>> {
        if new_name.0.len() == 1 {
            return Ok(Some(Identifier::new(
                source.database().to_string(),
                object_name_to_string(new_name),
            )));
        }
        let (_, source_catalog, _) = self.resolve_catalog_and_table(source_name)?;
        let target = if new_name.0.len() == 2 {
            // `db.table` stays in the catalog of the source table.
            let mut qualified = new_name.clone();
            qualified.0.insert(
                0,
                ObjectNamePart::Identifier(Ident::with_quote('"', source_catalog.clone())),
            );
            self.resolve_table_name(&qualified)?
        } else {
            let (_, target_catalog, target) = self.resolve_catalog_and_table(new_name)?;
            if target_catalog != source_catalog {
                return Err(DataFusionError::Plan(format!(
                    "ALTER TABLE RENAME TO cannot move a table from catalog \
                     '{source_catalog}' to catalog '{target_catalog}'"
                )));
            }
            target
        };
        if target.database() != source.database() {
            if let Err(error) = catalog.get_database(target.database()).await {
                // A missing source is skipped, even if the new database does not exist either.
                let source_is_missing = if_exists
                    && matches!(
                        catalog.get_table(source).await,
                        Err(paimon::Error::TableNotExist { .. }
                            | paimon::Error::DatabaseNotExist { .. })
                    );
                return if source_is_missing {
                    Ok(None)
                } else {
                    Err(to_datafusion_error(error))
                };
            }
        }
        Ok(Some(target))
    }

    /// Reject writes that require the latest snapshot while the session is
    /// pinned. Ordinary INSERT uses the selected schema and skips this check.
    pub(crate) fn ensure_no_time_travel_for_write(&self, operation: &str) -> DFResult<()> {
        Self::check_time_travel_options(&self.dynamic_options.read().unwrap(), operation)
    }

    /// Direct catalog lookups bypass the provider that applies session options
    /// to reads. Check both selectors together before loading a write target.
    fn ensure_main_branch_session(&self, operation: &str) -> DFResult<()> {
        let options = self.dynamic_options.read().unwrap();
        Self::check_time_travel_options(&options, operation)?;
        if let Some(branch) = options.get("branch").filter(|b| *b != DEFAULT_MAIN_BRANCH) {
            return Err(DataFusionError::Plan(format!(
                "Cannot execute {operation} while Paimon branch '{branch}' is selected. \
                 RESET 'paimon.branch' first"
            )));
        }
        Ok(())
    }

    fn check_time_travel_options(
        options: &HashMap<String, String>,
        operation: &str,
    ) -> DFResult<()> {
        use paimon::spec::{
            SCAN_SNAPSHOT_ID_OPTION, SCAN_TAG_NAME_OPTION, SCAN_TIMESTAMP_MILLIS_OPTION,
            SCAN_TIMESTAMP_OPTION, SCAN_VERSION_OPTION, SCAN_WATERMARK_OPTION,
        };

        for key in [
            SCAN_VERSION_OPTION,
            SCAN_TIMESTAMP_MILLIS_OPTION,
            SCAN_TIMESTAMP_OPTION,
            SCAN_SNAPSHOT_ID_OPTION,
            SCAN_TAG_NAME_OPTION,
            SCAN_WATERMARK_OPTION,
        ] {
            if options.contains_key(key) {
                return Err(DataFusionError::Plan(format!(
                    "Cannot execute {operation} while time-travel option '{key}' is set; \
                     RESET 'paimon.{key}' first"
                )));
            }
        }
        Ok(())
    }

    async fn handle_merge_into(&self, merge: &Merge, options: SQLOptions) -> DFResult<DataFrame> {
        let merge = self.normalize_merge_into(merge).await?;
        crate::read_files::sql(&self.ctx, &merge.to_string(), options).await
    }

    async fn normalize_merge_into(&self, merge: &Merge) -> DFResult<Merge> {
        self.ensure_no_time_travel_for_write("MERGE INTO")?;
        let table_name = match &merge.table {
            TableFactor::Table { name, .. } => name.clone(),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "Unsupported target table in MERGE INTO: {other}"
                )))
            }
        };
        Self::ensure_main_branch_write_target(&table_name, "MERGE INTO")?;
        // Use the configured native dialect for local expression scopes; the
        // front parser treats lambda arrows as ordinary binary operators.
        let state = self.ctx.state();
        let parsed = state.sql_to_statement(
            &merge.to_string(),
            &state.config_options().sql_parser.dialect,
        )?;
        let datafusion::sql::parser::Statement::Statement(statement) = parsed else {
            return Err(DataFusionError::Plan(
                "Expected a native MERGE statement".into(),
            ));
        };
        let Statement::Merge(mut merge) = *statement else {
            return Err(DataFusionError::Plan(
                "Expected a native MERGE statement".into(),
            ));
        };
        crate::merge_into::qualify_not_matched_exprs(
            &mut merge,
            self.ctx.enable_ident_normalization(),
        );
        // `_ROW_ID` is a query-visible virtual column, but positional INSERTs
        // still map to the persisted user columns. Make that list explicit
        // before handing the statement to DataFusion's native planner.
        if merge.clauses.iter().any(|clause| matches!(
            &clause.action,
            datafusion::sql::sqlparser::ast::MergeAction::Insert(insert) if insert.columns.is_empty()
        )) {
            let (catalog, _, identifier) = self.resolve_catalog_and_table(&table_name)?;
            let table = catalog.get_table(&identifier).await.map_err(to_datafusion_error)?;
            if table.schema().core_options().data_evolution_enabled() {
                for clause in &mut merge.clauses {
                    if let datafusion::sql::sqlparser::ast::MergeAction::Insert(insert) = &mut clause.action {
                        if insert.columns.is_empty() {
                            insert.columns = table.schema().fields().iter().map(|field| {
                                ObjectName::from(vec![Ident::with_quote('"', field.name())])
                            }).collect();
                        }
                    }
                }
            }
        }
        Ok(merge)
    }

    /// A catalog may supply a branch or a historical view even when the
    /// session and SQL target name have no selectors.
    fn ensure_main_branch_head(table: &Table, operation: &str) -> DFResult<()> {
        if table.is_branch_reference() {
            return Err(DataFusionError::NotImplemented(format!(
                "{operation} on Paimon branch '{}' is not supported",
                table.branch()
            )));
        }
        if table.is_time_traveled()
            || table.has_resolved_travel_snapshot()
            || table.schema().core_options().has_time_travel_selector()
        {
            return Err(DataFusionError::Plan(format!(
                "Cannot execute {operation} on a historical view of '{}'",
                table.identifier().full_name()
            )));
        }
        Ok(())
    }

    async fn resolve_dml_target(
        &self,
        name: &ObjectName,
        operation: &str,
    ) -> DFResult<(Table, TableReference)> {
        self.ensure_main_branch_session(operation)?;
        Self::ensure_main_branch_write_target(name, operation)?;
        self.reject_temporary_write_target(name, operation).await?;
        let (catalog, catalog_name, identifier) = self.resolve_catalog_and_table(name)?;
        let table = catalog
            .get_table(&identifier)
            .await
            .map_err(to_datafusion_error)?;
        Self::ensure_main_branch_head(&table, operation)?;
        // REST catalogs can return a different canonical case. Preserve the
        // lookup spelling for UPDATE qualifiers and the Data Evolution scan.
        let target = TableReference::full(catalog_name, identifier.database(), identifier.object());
        Ok((table, target))
    }

    async fn handle_update(
        &self,
        update: &Update,
        enable_ident_normalization: bool,
    ) -> DFResult<DataFrame> {
        let table_name = match &update.table.relation {
            TableFactor::Table { name, .. } => name,
            other => {
                return Err(DataFusionError::Plan(format!(
                    "Unsupported target table in UPDATE: {other}"
                )))
            }
        };
        let (table, target) = self.resolve_dml_target(table_name, "UPDATE").await?;
        crate::update::execute_update(self, update, table, &target, enable_ident_normalization)
            .await
    }

    async fn handle_delete(&self, delete: &Delete) -> DFResult<DataFrame> {
        let tables = match &delete.from {
            FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
        };
        let table_factor = tables
            .first()
            .map(|t| &t.relation)
            .ok_or_else(|| DataFusionError::Plan("DELETE requires a target table".to_string()))?;
        let table_name = match table_factor {
            TableFactor::Table { name, .. } => name,
            other => {
                return Err(DataFusionError::Plan(format!(
                    "Unsupported target table in DELETE: {other}"
                )))
            }
        };
        let (table, _) = self.resolve_dml_target(table_name, "DELETE").await?;
        let table_ref = table_name.to_string();
        crate::delete::execute_delete(self, delete, table, &table_ref).await
    }

    async fn handle_insert_overwrite_partition(
        &self,
        insert: &Insert,
        enable_ident_normalization: bool,
        sql_options: SQLOptions,
    ) -> DFResult<DataFrame> {
        if insert.returning.is_some() {
            return Err(DataFusionError::NotImplemented(
                "RETURNING is not supported in INSERT OVERWRITE PARTITION".into(),
            ));
        }
        if insert.output.is_some() {
            return Err(DataFusionError::NotImplemented(
                "OUTPUT is not supported in INSERT OVERWRITE PARTITION".into(),
            ));
        }
        let conflict_clause = match &insert.on {
            Some(OnInsert::OnConflict(_)) => Some("ON CONFLICT"),
            Some(OnInsert::DuplicateKeyUpdate(_)) => Some("ON DUPLICATE KEY UPDATE"),
            Some(_) => Some("The conflict clause"),
            None if insert.ignore => Some("IGNORE"),
            None if insert.or.is_some() => Some("An OR conflict clause"),
            None if insert.replace_into => Some("REPLACE"),
            None => None,
        };
        if let Some(clause) = conflict_clause {
            return Err(DataFusionError::NotImplemented(format!(
                "{clause} is not supported in INSERT OVERWRITE PARTITION"
            )));
        }
        let table_name = match &insert.table {
            TableObject::TableName(name) => name,
            other => {
                return Err(DataFusionError::Plan(format!(
                    "Unsupported target table in INSERT OVERWRITE: {other}"
                )))
            }
        };
        let (table, _) = self
            .resolve_dml_target(table_name, "INSERT OVERWRITE")
            .await?;

        let partition_exprs = insert.partitioned.as_ref().ok_or_else(|| {
            DataFusionError::Plan("INSERT OVERWRITE PARTITION requires a PARTITION clause".into())
        })?;
        let static_partitions = parse_static_partitions(
            partition_exprs,
            table.schema(),
            enable_ident_normalization,
            &self.ctx.state(),
        )?;

        let source = insert.source.as_ref().ok_or_else(|| {
            DataFusionError::Plan("INSERT OVERWRITE requires a source query".into())
        })?;
        let df = crate::read_files::sql(&self.ctx, &source.to_string(), sql_options).await?;

        let all_fields = table.schema().fields();
        let non_static_fields: Vec<&PaimonDataField> = all_fields
            .iter()
            .filter(|f| !static_partitions.contains_key(f.name()))
            .collect();
        let expected_source_cols = non_static_fields.len();

        // Resolve target column mapping from the explicit column list.
        // `columns` = before PARTITION, `after_columns` = after PARTITION (Hive-style).
        let target_columns: Option<Vec<String>> = if !insert.columns.is_empty() {
            Some(
                insert
                    .columns
                    .iter()
                    .map(|name| object_name_to_single_identifier(name, enable_ident_normalization))
                    .collect::<DFResult<_>>()?,
            )
        } else if !insert.after_columns.is_empty() {
            Some(
                insert
                    .after_columns
                    .iter()
                    .map(|ident| normalize_schema_identifier(ident, enable_ident_normalization))
                    .collect(),
            )
        } else {
            None
        };
        let column_reorder: Option<Vec<usize>> = if let Some(cols) = target_columns.as_ref() {
            if cols.len() != expected_source_cols {
                return Err(DataFusionError::Plan(format!(
                    "Column list has {} columns, but expected {} non-partition columns",
                    cols.len(),
                    expected_source_cols
                )));
            }
            let col_names: Vec<&str> = cols.iter().map(String::as_str).collect();
            let mut reorder = Vec::with_capacity(expected_source_cols);
            for field in &non_static_fields {
                let pos = col_names
                    .iter()
                    .position(|c| c == &field.name())
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Column '{}' not found in target column list",
                            field.name()
                        ))
                    })?;
                reorder.push(pos);
            }
            Some(reorder)
        } else {
            None
        };

        // Validate column count from the DataFrame schema before consuming any batches.
        let source_col_count = df.schema().fields().len();
        if source_col_count != expected_source_cols {
            return Err(DataFusionError::Plan(format!(
                "Source query has {} columns, but expected {} non-partition columns",
                source_col_count, expected_source_cols
            )));
        }

        let mut stream = df.execute_stream().await?;

        let wb = table.new_write_builder().with_overwrite();
        let mut tw = wb.new_write().map_err(to_datafusion_error)?;
        let mut row_count = 0u64;

        while let Some(batch_result) = stream.next().await {
            let batch = batch_result?;
            if batch.num_rows() == 0 {
                continue;
            }
            let batch = if let Some(ref reorder) = column_reorder {
                let reordered_cols: Vec<ArrayRef> =
                    reorder.iter().map(|&i| batch.column(i).clone()).collect();
                let reordered_fields: Vec<Field> = reorder
                    .iter()
                    .map(|&i| batch.schema().field(i).clone())
                    .collect();
                let reordered_schema = Arc::new(Schema::new(reordered_fields));
                RecordBatch::try_new(reordered_schema, reordered_cols)
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
            } else {
                batch
            };
            let augmented = append_partition_columns(
                &batch,
                &static_partitions,
                expected_source_cols,
                all_fields,
            )?;
            row_count += augmented.num_rows() as u64;
            tw.write_arrow_batch(&augmented)
                .await
                .map_err(to_datafusion_error)?;
        }

        let messages = tw.prepare_commit().await.map_err(to_datafusion_error)?;
        let commit = wb.try_new_commit().map_err(to_datafusion_error)?;

        let overwrite_partitions = if static_partitions.is_empty() {
            None
        } else {
            Some(static_partitions)
        };
        commit
            .overwrite(messages, overwrite_partitions)
            .await
            .map_err(to_datafusion_error)?;

        crate::merge_into::ok_result(&self.ctx, row_count)
    }

    async fn handle_truncate_table(
        &self,
        truncate: &Truncate,
        enable_ident_normalization: bool,
    ) -> DFResult<DataFrame> {
        self.ensure_main_branch_session("TRUNCATE TABLE")?;
        if truncate.table_names.len() > 1 {
            return Err(DataFusionError::Plan(
                "TRUNCATE TABLE does not support multiple tables".to_string(),
            ));
        }
        let target = truncate.table_names.first().ok_or_else(|| {
            DataFusionError::Plan("TRUNCATE TABLE requires a table name".to_string())
        })?;
        Self::ensure_main_branch_write_target(&target.name, "TRUNCATE TABLE")?;
        self.reject_temporary_write_target(&target.name, "TRUNCATE TABLE")
            .await?;
        let (catalog, _catalog_name, identifier) = self.resolve_catalog_and_table(&target.name)?;
        let table = match catalog.get_table(&identifier).await {
            Ok(t) => t,
            Err(e) if truncate.if_exists && is_table_not_exist(&e) => {
                return ok_result(&self.ctx);
            }
            Err(e) => return Err(to_datafusion_error(e)),
        };
        Self::ensure_main_branch_head(&table, "TRUNCATE TABLE")?;
        if CoreOptions::new(table.schema().options()).is_format_table() {
            return crate::format_table_truncate::execute_truncate(
                self,
                catalog.as_ref(),
                &identifier,
                &table,
                truncate.partitions.as_deref(),
                enable_ident_normalization,
            )
            .await;
        }

        let wb = table.new_write_builder();
        let commit = wb.try_new_commit().map_err(to_datafusion_error)?;

        if let Some(partitions) = &truncate.partitions {
            if partitions.is_empty() {
                return Err(DataFusionError::Plan(
                    "PARTITION clause requires at least one column = value".to_string(),
                ));
            }
            let partition_values = parse_partition_values(
                partitions,
                table.schema().fields(),
                table.schema().partition_keys(),
                enable_ident_normalization,
                &self.ctx.state(),
            )?;
            commit
                .truncate_partitions(partition_values)
                .await
                .map_err(to_datafusion_error)?;
            return ok_result(&self.ctx);
        }

        commit.truncate_table().await.map_err(to_datafusion_error)?;
        ok_result(&self.ctx)
    }

    async fn handle_create_materialized_view(&self, view: &CreateView) -> DFResult<DataFrame> {
        validate_persistent_create_view(view)?;
        if view.temporary || !view.columns.is_empty() {
            return Err(DataFusionError::Plan(
                "CREATE MATERIALIZED VIEW supports only [IF NOT EXISTS] name AS query".into(),
            ));
        }

        let normalize = self.ctx.enable_ident_normalization();
        let target = object_name_to_table_reference(view.name.clone(), normalize)?;
        let (catalog, catalog_name, identifier) = self.resolve_table_name_from_ref(&target)?;
        let name = identifier
            .parsed_object_name()
            .map_err(to_datafusion_error)?;
        if name.branch().is_some() || name.system_table().is_some() {
            return Err(DataFusionError::Plan(
                "A materialized view name cannot include a branch or system table suffix".into(),
            ));
        }
        let target_exists = match catalog.load_table(&identifier).await {
            Ok(_) => true,
            Err(paimon::Error::TableNotExist { .. }) => match catalog.get_view(&identifier).await {
                Ok(_) => true,
                Err(paimon::Error::ViewNotExist { .. } | paimon::Error::Unsupported { .. }) => {
                    false
                }
                Err(error) => return Err(to_datafusion_error(error)),
            },
            Err(error) => return Err(to_datafusion_error(error)),
        };
        if target_exists {
            if view.if_not_exists {
                return ok_result(&self.ctx);
            }
            return Err(to_datafusion_error(paimon::Error::TableAlreadyExist {
                full_name: identifier.full_name(),
            }));
        }

        let definition = view.query.to_string();
        let tokens = Tokenizer::new(&GenericDialect {}, &definition)
            .tokenize()
            .map_err(|error| {
                DataFusionError::Plan(format!("Invalid materialized view definition: {error}"))
            })?;
        // Validate the stored SQL because Spark parses it again with its own quoting rules.
        if tokens
            .iter()
            .any(|token| matches!(token, Token::Word(word) if word.quote_style == Some('"')))
        {
            return Err(DataFusionError::Plan(
                "Use backticks for quoted identifiers in materialized view definitions. \
                 Spark can interpret double quotes as string literals."
                    .into(),
            ));
        }

        let mut state = self.ctx.state();
        let namespace = &mut state.config_mut().options_mut().catalog;
        namespace.default_catalog = catalog_name.clone();
        namespace.default_schema = identifier.database().to_string();
        state.register_catalog_list(
            self.materialized_view_planning_catalogs(
                &view.query,
                &catalog_name,
                identifier.database(),
            )
            .await?,
        );
        let mut query = Statement::Query(view.query.clone());
        crate::binary_cast::rewrite(&mut query)?;
        crate::regex_operators::rewrite(&mut query);
        crate::lateral_views::rewrite(&mut query)?;
        crate::expression_compat::rewrite(&mut query, &state)?;
        let plan = state
            .statement_to_plan(DataFusionStatement::Statement(Box::new(query)))
            .await?;

        let mut schema = paimon::spec::Schema::builder()
            .option("type", TableType::MaterializedTable.as_str())
            .option("bucket", "-1")
            .option("row-tracking.enabled", "true")
            .option("data-evolution.enabled", "true")
            .option("deletion-vectors.enabled", "true")
            .option("file.format", "parquet")
            .option("materialized-table.definition-query", definition);
        for field in plan.schema().as_arrow().fields() {
            if field.name().eq_ignore_ascii_case("source_row_id") {
                return Err(DataFusionError::Plan(
                    "source_row_id is reserved for materialized view refreshes".into(),
                ));
            }
            let data_type =
                paimon::arrow::arrow_field_to_paimon_type(field).map_err(to_datafusion_error)?;
            schema = schema.column(field.name().clone(), data_type);
        }
        catalog
            .create_table(
                &identifier,
                schema.build().map_err(to_datafusion_error)?,
                view.if_not_exists,
            )
            .await
            .map_err(to_datafusion_error)?;
        ok_result(&self.ctx)
    }

    async fn materialized_view_planning_catalogs(
        &self,
        query: &Query,
        catalog: &str,
        database: &str,
    ) -> DFResult<Arc<MemoryCatalogProviderList>> {
        let normalize = self.ctx.enable_ident_normalization();
        let mut references = HashSet::new();
        crate::sql_function::visit_view_table_dependencies(query, normalize, &mut |name| {
            let table = object_name_to_table_reference(name.clone(), normalize)?;
            references.insert(table.resolve(catalog, database));
            Ok(())
        })?;
        if references.is_empty() {
            return Err(DataFusionError::Plan(
                "A materialized view requires a Paimon append source table".into(),
            ));
        }

        // Spark resolves persistent tables and expands wildcards over their physical
        // columns. Plan against just those schemas, without DataFusion's exposed row ID
        // or temporary tables shadowing persistent names.
        let catalogs = Arc::new(MemoryCatalogProviderList::new());
        for reference in references {
            let source_catalog =
                self.catalogs
                    .get(reference.catalog.as_ref())
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Materialized view source {reference} must be a Paimon table"
                        ))
                    })?;
            let identifier = Identifier::new(reference.schema.as_ref(), reference.table.as_ref());
            let table = source_catalog
                .get_table(&identifier)
                .await
                .map_err(to_datafusion_error)?;
            let table_schema = table.schema();
            let options = table_schema.core_options();
            // A catalog can return a dynamic view. Refresh rebinds the SQL at the branch head.
            if options.table_type().map_err(to_datafusion_error)? != TableType::Table
                || !table_schema.primary_keys().is_empty()
                || table.is_time_traveled()
                || options.has_time_travel_selector()
                || options.query_auth_enabled()
            {
                return Err(DataFusionError::Plan(format!(
                    "Materialized view source {reference} must be a Paimon append table at its branch head without query authorization"
                )));
            }
            let arrow_schema = paimon::arrow::build_target_arrow_schema(table_schema.fields())
                .map_err(to_datafusion_error)?;
            let planning_catalog = catalogs.catalog(&reference.catalog).unwrap_or_else(|| {
                let catalog = Arc::new(MemoryCatalogProvider::new());
                catalogs.register_catalog(reference.catalog.to_string(), catalog.clone());
                catalog
            });
            let schema = if let Some(schema) = planning_catalog.schema(&reference.schema) {
                schema
            } else {
                let schema = Arc::new(MemorySchemaProvider::new());
                planning_catalog.register_schema(&reference.schema, schema.clone())?;
                schema
            };
            schema.register_table(
                reference.table.to_string(),
                Arc::new(EmptyTable::new(arrow_schema)),
            )?;
        }
        Ok(catalogs)
    }

    async fn handle_create_view(
        &self,
        create_view: &CreateView,
        sql_options: SQLOptions,
    ) -> DFResult<DataFrame> {
        let query_sql = create_view.query.to_string();

        if create_view.temporary {
            let table_ref = object_name_to_table_reference(
                create_view.name.clone(),
                self.ctx.enable_ident_normalization(),
            )?;
            let state = self.ctx.state();
            let query_sql = crate::sql_function::bind_temp_view_query(
                &state,
                &query_sql,
                &self.catalogs,
                &state.config_options().catalog.default_catalog,
                &state.config_options().catalog.default_schema,
            )
            .await?;
            let (df, reads_metadata) = crate::partition_functions::track_metadata_reads(async {
                let expanded_query = crate::sql_function::expand_sql(
                    &state,
                    &query_sql,
                    &self.catalogs,
                    &state.config_options().catalog.default_catalog,
                    &state.config_options().catalog.default_schema,
                )
                .await?;
                crate::read_files::sql(&self.ctx, &expanded_query, sql_options).await
            })
            .await?;
            let logical_plan = df.logical_plan().clone();
            if create_view.if_not_exists && self.temp_table_exist(table_ref.clone())? {
                return ok_result(&self.ctx);
            }
            let view_table: Arc<dyn TableProvider> = if reads_metadata {
                Arc::new(crate::partition_functions::MetadataView::new(
                    &logical_plan,
                    query_sql,
                    &state,
                    self.catalogs.clone(),
                ))
            } else {
                Arc::new(datafusion::datasource::ViewTable::new(
                    logical_plan,
                    Some(query_sql),
                ))
            };
            self.register_temp_table(table_ref, view_table)?;
            ok_result(&self.ctx)
        } else {
            validate_persistent_create_view(create_view)?;
            let (catalog, catalog_name, identifier) =
                self.resolve_catalog_and_table(&create_view.name)?;
            let mut state = self.ctx.state();
            state.config_mut().options_mut().catalog.default_catalog = catalog_name.clone();
            state.config_mut().options_mut().catalog.default_schema =
                identifier.database().to_string();
            let expanded_query = crate::sql_function::expand_sql(
                &self.ctx.state(),
                &query_sql,
                &self.catalogs,
                &catalog_name,
                identifier.database(),
            )
            .await?;
            let logical_plan = state.create_logical_plan(&expanded_query).await?;
            let mut arrow_fields = logical_plan
                .schema()
                .as_arrow()
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect::<Vec<_>>();
            if !create_view.columns.is_empty() && create_view.columns.len() != arrow_fields.len() {
                return Err(DataFusionError::Plan(format!(
                    "view column list has {} columns but query produces {} columns",
                    create_view.columns.len(),
                    arrow_fields.len()
                )));
            }
            let column_names = create_view
                .columns
                .iter()
                .map(|column| IdentNormalizer::default().normalize(column.name.clone()))
                .collect::<Vec<_>>();
            let mut unique_names = HashSet::with_capacity(column_names.len());
            for name in &column_names {
                if !unique_names.insert(name.clone()) {
                    return Err(DataFusionError::Plan(format!(
                        "duplicate view column name '{name}'"
                    )));
                }
            }
            for (field, name) in arrow_fields.iter_mut().zip(column_names) {
                *field = field.clone().with_name(name);
            }
            let fields = paimon::arrow::arrow_fields_to_paimon(&arrow_fields)
                .map_err(to_datafusion_error)?
                .into_iter()
                .map(|field| field.with_generation_expression(None))
                .collect();
            let schema = paimon::catalog::ViewSchema::new(
                fields,
                query_sql.clone(),
                HashMap::from([("datafusion".to_string(), query_sql)]),
                None,
                HashMap::new(),
            );
            catalog
                .create_view(&identifier, schema, create_view.if_not_exists)
                .await
                .map_err(to_datafusion_error)?;
            ok_result(&self.ctx)
        }
    }

    async fn handle_create_function(
        &self,
        create_function: &CreateFunction,
    ) -> DFResult<DataFrame> {
        validate_persistent_create_function(create_function)?;
        if create_function
            .language
            .as_ref()
            .is_some_and(|language| !language.value.eq_ignore_ascii_case("sql"))
        {
            return Err(DataFusionError::Plan(
                "CREATE FUNCTION only supports LANGUAGE SQL".to_string(),
            ));
        }
        if matches!(
            create_function.behavior,
            Some(FunctionBehavior::Stable | FunctionBehavior::Volatile)
        ) {
            return Err(DataFusionError::Plan(
                "CREATE FUNCTION only supports deterministic SQL functions".to_string(),
            ));
        }
        let FunctionReturnType::DataType(return_type) = create_function
            .return_type
            .as_ref()
            .ok_or_else(|| DataFusionError::Plan("CREATE FUNCTION requires RETURNS".to_string()))?
        else {
            return Err(DataFusionError::Plan(
                "CREATE FUNCTION SETOF return types are not supported".to_string(),
            ));
        };
        let CreateFunctionBody::Return(body) = create_function
            .function_body
            .as_ref()
            .ok_or_else(|| DataFusionError::Plan("CREATE FUNCTION requires RETURN".to_string()))?
        else {
            return Err(DataFusionError::Plan(
                "CREATE FUNCTION only supports a RETURN expression".to_string(),
            ));
        };

        let mut parameter_names = HashSet::new();
        let input_params = create_function
            .args
            .as_deref()
            .unwrap_or_default()
            .iter()
            .enumerate()
            .map(|(id, argument)| {
                if argument.mode.is_some() || argument.default_expr.is_some() {
                    return Err(DataFusionError::Plan(
                        "CREATE FUNCTION argument modes and defaults are not supported".to_string(),
                    ));
                }
                let name = argument
                    .name
                    .clone()
                    .map(normalize_create_function_argument_name)
                    .ok_or_else(|| {
                        DataFusionError::Plan(
                            "CREATE FUNCTION arguments must have names".to_string(),
                        )
                    })?;
                if !parameter_names.insert(name.clone()) {
                    return Err(DataFusionError::Plan(format!(
                        "duplicate function argument name '{name}'"
                    )));
                }
                Ok(PaimonDataField::new(
                    id as i32,
                    name,
                    sql_data_type_to_paimon_type(&argument.data_type, true)?,
                ))
            })
            .collect::<DFResult<Vec<_>>>()?;
        let return_params = vec![PaimonDataField::new(
            0,
            "result".to_string(),
            sql_data_type_to_paimon_type(return_type, true)?,
        )];
        let (catalog, catalog_name, identifier) =
            self.resolve_catalog_and_function(&create_function.name)?;
        let function = paimon::catalog::Function::new(
            identifier,
            Some(input_params),
            Some(return_params),
            true,
            HashMap::from([(
                "datafusion".to_string(),
                paimon::catalog::FunctionDefinition::Sql {
                    definition: body.to_string(),
                },
            )]),
            None,
            HashMap::new(),
        );
        self.validate_create_function(&function, &catalog_name)
            .await?;
        catalog
            .create_function(&function, create_function.if_not_exists)
            .await
            .map_err(to_datafusion_error)?;
        ok_result(&self.ctx)
    }

    async fn validate_create_function(
        &self,
        function: &paimon::catalog::Function,
        catalog_name: &str,
    ) -> DFResult<()> {
        let arguments = function
            .input_params()
            .unwrap_or_default()
            .iter()
            .map(|field| {
                let sql_type =
                    crate::table::data_type_to_sql(field.data_type()).map_err(|error| {
                        DataFusionError::Plan(format!(
                            "Invalid CREATE FUNCTION argument type '{:?}': {error}",
                            field.data_type()
                        ))
                    })?;
                Ok(format!("CAST(NULL AS {sql_type})"))
            })
            .collect::<DFResult<Vec<_>>>()?
            .join(", ");
        let quote = |identifier: &str| format!("\"{}\"", identifier.replace('"', "\"\""));
        let validation_sql = format!(
            "SELECT {}.{}.{}({arguments})",
            quote(catalog_name),
            quote(function.identifier().database()),
            quote(function.name())
        );
        let expanded = crate::sql_function::expand_sql_with_candidate(
            &self.ctx.state(),
            &validation_sql,
            &self.catalogs,
            catalog_name,
            function.identifier().database(),
            function,
        )
        .await?;
        let mut state = self.ctx.state();
        state.config_mut().options_mut().catalog.default_catalog = catalog_name.to_string();
        state.config_mut().options_mut().catalog.default_schema =
            function.identifier().database().to_string();
        let logical_plan = state.create_logical_plan(&expanded).await?;
        validate_immutable_scalar_plan(&logical_plan)?;
        state.create_physical_plan(&logical_plan).await?;
        Ok(())
    }

    async fn handle_drop_partitions(
        &self,
        catalog: &Arc<dyn Catalog>,
        identifier: &Identifier,
        requests: &[(&[SqlExpr], bool)],
        ignore_if_table_not_exists: bool,
        enable_ident_normalization: bool,
    ) -> DFResult<DataFrame> {
        self.ensure_main_branch_session("ALTER TABLE DROP PARTITION")?;
        if requests
            .iter()
            .any(|(expressions, _)| expressions.is_empty())
        {
            return Err(DataFusionError::Plan(
                "DROP PARTITION requires a partition specification".to_string(),
            ));
        }
        let table = match catalog.get_table(identifier).await {
            Ok(table) => table,
            Err(error) if ignore_if_table_not_exists && is_table_not_exist(&error) => {
                return ok_result(&self.ctx);
            }
            Err(error) => return Err(to_datafusion_error(error)),
        };
        Self::ensure_main_branch_head(&table, "ALTER TABLE DROP PARTITION")?;

        if table.has_catalog_managed_partitions() {
            return crate::format_partition_ddl::drop_catalog_managed_partitions(
                self,
                catalog,
                identifier,
                &table,
                requests,
                enable_ident_normalization,
            )
            .await;
        }
        if CoreOptions::new(table.schema().options()).is_format_table() {
            crate::format_partition_ddl::ensure_catalog_managed_format_table(
                &table,
                "ALTER TABLE DROP PARTITION",
            )?;
        }

        let mut partition_values = Vec::with_capacity(requests.len());
        for (expressions, _) in requests {
            partition_values.extend(parse_partition_values(
                expressions,
                table.schema().fields(),
                table.schema().partition_keys(),
                enable_ident_normalization,
                &self.ctx.state(),
            )?);
        }
        let commit = table
            .new_write_builder()
            .try_new_commit()
            .map_err(to_datafusion_error)?;
        commit
            .truncate_partitions(partition_values)
            .await
            .map_err(to_datafusion_error)?;

        ok_result(&self.ctx)
    }

    /// Returns the name of the current default catalog from DataFusion config.
    pub(crate) fn current_catalog_name(&self) -> String {
        self.ctx
            .state()
            .config_options()
            .catalog
            .default_catalog
            .clone()
    }

    fn current_catalog(&self) -> DFResult<Arc<dyn Catalog>> {
        let name = self.current_catalog_name();
        self.catalogs.get(&name).cloned().ok_or_else(|| {
            DataFusionError::Plan(
                "No catalog registered. Call register_catalog() first.".to_string(),
            )
        })
    }

    fn resolve_catalog_and_database(
        &self,
        name: &ObjectName,
    ) -> DFResult<(Arc<dyn Catalog>, String, String)> {
        let parts = name
            .0
            .iter()
            .map(|part| {
                part.as_ident()
                    .map(|identifier| identifier.value.clone())
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!("Invalid database reference: {name}"))
                    })
            })
            .collect::<DFResult<Vec<_>>>()?;
        match parts.as_slice() {
            [database] => Ok((
                self.current_catalog()?,
                self.current_catalog_name(),
                database.clone(),
            )),
            [catalog_name, database] => {
                let catalog = self.catalogs.get(catalog_name).cloned().ok_or_else(|| {
                    DataFusionError::Plan(format!("Unknown catalog '{catalog_name}'"))
                })?;
                Ok((catalog, catalog_name.clone(), database.clone()))
            }
            _ => Err(DataFusionError::Plan(format!(
                "Invalid database reference: {name}"
            ))),
        }
    }

    /// Check whether a TableReference targets a registered Paimon catalog.
    fn is_paimon_catalog_ref(&self, table_ref: &TableReference) -> bool {
        let catalog_name = match table_ref {
            TableReference::Full { catalog, .. } => catalog.to_string(),
            TableReference::Partial { .. } | TableReference::Bare { .. } => {
                self.current_catalog_name()
            }
        };
        self.catalogs.contains_key(&catalog_name)
    }

    fn is_paimon_function_name(&self, name: &ObjectName) -> bool {
        let Some(parts) = name
            .0
            .iter()
            .map(|part| {
                part.as_ident()
                    .map(|identifier| IdentNormalizer::default().normalize(identifier.clone()))
            })
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        let catalog_name = match parts.as_slice() {
            [catalog, _, _] => catalog.clone(),
            [_] | [_, _] => self.current_catalog_name(),
            _ => return false,
        };
        self.catalogs.contains_key(&catalog_name)
    }

    fn resolve_catalog_and_function(
        &self,
        name: &ObjectName,
    ) -> DFResult<(Arc<dyn Catalog>, String, Identifier)> {
        let parts = name
            .0
            .iter()
            .map(|part| {
                part.as_ident()
                    .cloned()
                    .map(|identifier| IdentNormalizer::default().normalize(identifier))
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!("Invalid function reference: {name}"))
                    })
            })
            .collect::<DFResult<Vec<_>>>()?;
        match parts.as_slice() {
            [catalog_name, database, function] => {
                let catalog = self.catalogs.get(catalog_name).ok_or_else(|| {
                    DataFusionError::Plan(format!("Unknown catalog '{catalog_name}'"))
                })?;
                Ok((
                    Arc::clone(catalog),
                    catalog_name.clone(),
                    Identifier::new(database, function),
                ))
            }
            [database, function] => Ok((
                self.current_catalog()?,
                self.current_catalog_name(),
                Identifier::new(database, function),
            )),
            [function] => Ok((
                self.current_catalog()?,
                self.current_catalog_name(),
                Identifier::new(
                    self.ctx
                        .state()
                        .config_options()
                        .catalog
                        .default_schema
                        .clone(),
                    function,
                ),
            )),
            _ => Err(DataFusionError::Plan(format!(
                "Invalid function reference: {name}"
            ))),
        }
    }

    /// Resolve an ObjectName like `catalog.db.table` or `db.table` to a catalog and Identifier.
    pub(crate) fn resolve_catalog_and_table(
        &self,
        name: &ObjectName,
    ) -> DFResult<(Arc<dyn Catalog>, String, Identifier)> {
        let parts: Vec<String> = name
            .0
            .iter()
            .filter_map(|p| p.as_ident().map(|id| id.value.clone()))
            .collect();
        match parts.len() {
            3 => {
                let catalog = self.catalogs.get(&parts[0]).ok_or_else(|| {
                    DataFusionError::Plan(format!("Unknown catalog '{}'", parts[0]))
                })?;
                Ok((
                    catalog.clone(),
                    parts[0].clone(),
                    Identifier::new(parts[1].clone(), parts[2].clone()),
                ))
            }
            2 => {
                let catalog = self.current_catalog()?;
                Ok((
                    catalog,
                    self.current_catalog_name(),
                    Identifier::new(parts[0].clone(), parts[1].clone()),
                ))
            }
            1 => {
                let catalog = self.current_catalog()?;
                let default_schema = self
                    .ctx
                    .state()
                    .config_options()
                    .catalog
                    .default_schema
                    .clone();
                Ok((
                    catalog,
                    self.current_catalog_name(),
                    Identifier::new(default_schema, parts[0].clone()),
                ))
            }
            _ => Err(DataFusionError::Plan(format!(
                "Invalid table reference: {name}"
            ))),
        }
    }

    fn ensure_main_branch_write_target(name: &ObjectName, operation: &str) -> DFResult<()> {
        let parsed = Self::parse_target_object_name(name)?;
        if let Some(branch) = parsed.branch() {
            return Err(DataFusionError::NotImplemented(format!(
                "{operation} on Paimon branch '{branch}' is not supported"
            )));
        }
        Ok(())
    }

    pub(crate) fn ensure_partition_command_target(
        name: &ObjectName,
        operation: &str,
    ) -> DFResult<()> {
        let parsed = Self::parse_target_object_name(name)?;
        if let Some(branch) = parsed.branch() {
            return Err(DataFusionError::NotImplemented(format!(
                "{operation} on Paimon branch '{branch}' is not supported"
            )));
        }
        if let Some(system_table) = parsed.system_table() {
            return Err(DataFusionError::NotImplemented(format!(
                "{operation} on Paimon system table '{system_table}' is not supported"
            )));
        }
        Ok(())
    }

    fn parse_target_object_name(name: &ObjectName) -> DFResult<ParsedObjectName> {
        let object = name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .map(|ident| ident.value.as_str())
            .ok_or_else(|| DataFusionError::Plan(format!("Invalid table reference: {name}")))?;
        parse_object_name(object).map_err(to_datafusion_error)
    }

    /// Resolve an ObjectName to just the Identifier (for backward compat in handle_alter_table).
    fn resolve_table_name(&self, name: &ObjectName) -> DFResult<Identifier> {
        let (_catalog, _catalog_name, identifier) = self.resolve_catalog_and_table(name)?;
        Ok(identifier)
    }
}

/// Plan a direct single-table SELECT against the same provider used to decide
/// whether to hide the row ID.
async fn plan_single_table_wildcard(
    ctx: &SessionContext,
    query: &Query,
    sql: &str,
) -> DFResult<Option<LogicalPlan>> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(None);
    };
    if !matches!(select.from.as_slice(), [from] if from.joins.is_empty()
        && matches!(from.relation, TableFactor::Table { args: None, .. }))
        || !select.projection.iter().any(|item| {
            matches!(item, SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options)
                if *options == WildcardAdditionalOptions::default())
        })
    {
        return Ok(None);
    }

    // Resolve names from the configured dialect's AST. Inject EXCLUDE after
    // parsing so the caller's dialect need not support its syntax.
    let mut state = ctx.state();
    let config = state.config_options();
    let Ok(DataFusionStatement::Statement(mut statement)) =
        state.sql_to_statement(sql, &config.sql_parser.dialect)
    else {
        return Ok(None);
    };
    let Statement::Query(query) = statement.as_mut() else {
        return Ok(None);
    };

    // The planning catalog below contains a single binding.
    #[derive(Default)]
    struct MultipleSources(bool);
    impl Visitor for MultipleSources {
        type Break = ();

        fn pre_visit_table_factor(&mut self, _: &TableFactor) -> ControlFlow<()> {
            if std::mem::replace(&mut self.0, true) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    }
    if query.with.is_some()
        || !query.pipe_operators.is_empty()
        || query.visit(&mut MultipleSources::default()).is_break()
    {
        return Ok(None);
    }
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Ok(None);
    };
    let [from] = select.from.as_slice() else {
        return Ok(None);
    };
    let TableFactor::Table {
        name,
        alias,
        args: None,
        version: None,
        sample: None,
        ..
    } = &from.relation
    else {
        return Ok(None);
    };
    if select.into.is_some()
        || alias
            .as_ref()
            .is_some_and(|alias| !alias.columns.is_empty())
    {
        return Ok(None);
    }

    let reference =
        object_name_to_table_reference(name.clone(), config.sql_parser.enable_ident_normalization)?;
    let reference = reference.resolve(
        &config.catalog.default_catalog,
        &config.catalog.default_schema,
    );
    if !state
        .catalog_list()
        .catalog(&reference.catalog)
        .is_some_and(|catalog| catalog.is::<PaimonCatalogProvider>())
    {
        return Ok(None);
    }
    let table = match state.schema_for_ref(reference.clone()) {
        Ok(schema) if schema.is::<PaimonSchemaProvider>() => schema.table(&reference.table).await?,
        Ok(_) => return Ok(None),
        Err(_) => None,
    };
    if table.as_ref().is_some_and(|table| {
        table
            .downcast_ref::<PaimonTableProvider>()
            .is_some_and(|provider| {
                provider
                    .table()
                    .schema()
                    .core_options()
                    .row_tracking_enabled()
                    && provider
                        .schema()
                        .column_with_name(ROW_ID_FIELD_NAME)
                        .is_some()
            })
    }) {
        for item in &mut select.projection {
            match item {
                SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options)
                    if *options == WildcardAdditionalOptions::default() =>
                {
                    options.opt_exclude = Some(ExcludeSelectItem::Single(
                        vec![Ident::with_quote('"', ROW_ID_FIELD_NAME)].into(),
                    ));
                }
                _ => {}
            }
        }
    }

    // Keep the resolved provider local to this plan, under its original name.
    let schema = Arc::new(MemorySchemaProvider::new());
    if let Some(table) = table {
        schema.register_table(reference.table.to_string(), table)?;
    }
    let catalog = Arc::new(MemoryCatalogProvider::new());
    catalog.register_schema(&reference.schema, schema)?;
    let catalogs = Arc::new(MemoryCatalogProviderList::new());
    catalogs.register_catalog(reference.catalog.to_string(), catalog);
    state.register_catalog_list(catalogs);
    state
        .statement_to_plan(DataFusionStatement::Statement(statement))
        .await
        .map(Some)
}

fn typed_view_query(view: &paimon::catalog::View) -> DFResult<String> {
    let fields = view.schema().fields();
    if fields.is_empty() {
        return Ok(view.query_for("datafusion").to_string());
    }
    let quote = |name: &str| Ident::with_quote('"', name).to_string();
    let source = quote("view_source");
    let columns = fields
        .iter()
        .map(|field| quote(field.name()))
        .collect::<Vec<_>>();
    let projections = fields
        .iter()
        .zip(&columns)
        .map(|(field, column)| {
            if field.data_type().contains_geospatial() {
                let sql_type = crate::table::data_type_to_sql(field.data_type())?;
                return Ok(format!("CAST({source}.{column} AS {sql_type}) AS {column}"));
            }
            let arrow_type = paimon::arrow::paimon_type_to_arrow(field.data_type())
                .map_err(to_datafusion_error)?
                .to_string()
                .replace('\'', "''");
            Ok(format!(
                "arrow_cast({source}.{column}, '{arrow_type}') AS {column}"
            ))
        })
        .collect::<DFResult<Vec<_>>>()?;
    // Match the casts applied by the catalog's enforce_view_schema without
    // resolving or planning the stored query. The derived-table column list
    // binds by position even when the query's original names are different.
    let render = |query: &str| {
        format!(
            "SELECT {} FROM (\n{query}\n) AS {source} ({})",
            projections.join(", "),
            columns.join(", ")
        )
    };
    let query = match parse_sql_statements(view.query_for("datafusion")) {
        Ok((mut statements, _))
            if statements.len() == 1 && matches!(statements[0], Statement::Query(_)) =>
        {
            let Statement::Query(query) = statements.remove(0) else {
                unreachable!()
            };
            let normalized = query.to_string();
            // Exporting an already exported definition must be idempotent.
            // Match the complete current wrapper, rather than stripping casts:
            // earlier casts with a different declared type remain meaningful.
            if let SetExpr::Select(select) = query.body.as_ref() {
                if let [from] = select.from.as_slice() {
                    if let TableFactor::Derived { subquery, .. } = &from.relation {
                        if let Ok((expected, _)) =
                            parse_sql_statements(&render(&subquery.to_string()))
                        {
                            if expected.len() == 1 && expected[0].to_string() == normalized {
                                return Ok(normalized);
                            }
                        }
                    }
                }
            }
            normalized
        }
        _ => view
            .query_for("datafusion")
            .trim()
            .trim_end_matches(';')
            .trim_end()
            .to_string(),
    };
    Ok(render(&query))
}

fn view_definition(
    catalog: &str,
    database: &str,
    view: &str,
    columns: &[String],
    query: &str,
    temporary: bool,
) -> String {
    let quote = |name: &str| Ident::with_quote('"', name).to_string();
    let name = [catalog, database, view].map(quote).join(".");
    let columns = if columns.is_empty() {
        String::new()
    } else {
        format!(
            " ({})",
            columns
                .iter()
                .map(|name| quote(name))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let modifier = if temporary { "TEMPORARY " } else { "" };
    format!("CREATE {modifier}VIEW {name}{columns} AS {query}")
}

/// DDL from the engine provider of an external table.
async fn engine_table_definition(
    catalog_provider: Arc<dyn datafusion::catalog::CatalogProvider>,
    identifier: &Identifier,
    declared: paimon::spec::TableType,
) -> DFResult<String> {
    let table_name = identifier.full_name();
    let schema = catalog_provider
        .schema(identifier.database())
        .ok_or_else(|| plan_datafusion_err!("database '{}' not found", identifier.database()))?;
    let provider = schema
        .table(identifier.object())
        .await?
        .ok_or_else(|| plan_datafusion_err!("table '{table_name}' not found"))?;
    if let Some(unavailable) =
        provider.downcast_ref::<crate::catalog::UnavailableEngineTableProvider>()
    {
        return Err(unavailable.unavailable_error());
    }
    match provider.get_table_definition() {
        Some(definition) if !definition.trim().is_empty() => Ok(definition.to_string()),
        _ => Err(plan_datafusion_err!(
            "SHOW CREATE TABLE is not supported for '{declared}' table '{table_name}': \
             the table engine provides no definition"
        )),
    }
}

fn validate_immutable_scalar_plan(plan: &LogicalPlan) -> DFResult<()> {
    let mut violation = None;
    plan.apply(|node| {
        node.apply_expressions(|expression| {
            expression.apply(|expression| {
                match expression {
                    LogicalExpr::ScalarFunction(function)
                        if function.func.signature().volatility != Volatility::Immutable =>
                    {
                        violation = Some(format!(
                            "CREATE FUNCTION body uses non-immutable function '{}'",
                            function.func.name()
                        ));
                    }
                    LogicalExpr::HigherOrderFunction(function)
                        if function.func.signature().volatility != Volatility::Immutable =>
                    {
                        violation = Some(format!(
                            "CREATE FUNCTION body uses non-immutable function '{}'",
                            function.func.name()
                        ));
                    }
                    LogicalExpr::AggregateFunction(_) | LogicalExpr::WindowFunction(_) => {
                        violation = Some(
                            "CREATE FUNCTION body must be a scalar expression; aggregate and window functions are not supported"
                                .to_string(),
                        );
                    }
                    LogicalExpr::Exists(_)
                    | LogicalExpr::InSubquery(_)
                    | LogicalExpr::SetComparison(_)
                    | LogicalExpr::ScalarSubquery(_) => {
                        violation = Some(
                            "CREATE FUNCTION body must be a scalar expression; subqueries are not supported"
                                .to_string(),
                        );
                    }
                    LogicalExpr::Unnest(_) => {
                        violation = Some(
                            "CREATE FUNCTION body must be a scalar expression; UNNEST is not supported"
                                .to_string(),
                        );
                    }
                    _ => {}
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    if let Some(message) = violation {
        return Err(DataFusionError::Plan(message));
    }
    Ok(())
}

fn normalize_create_function_argument_name(
    identifier: datafusion::sql::sqlparser::ast::Ident,
) -> String {
    if identifier.quote_style.is_none() {
        if let Some(value) = identifier
            .value
            .strip_prefix('"')
            .and_then(|value| value.strip_suffix('"'))
        {
            return value.replace("\"\"", "\"");
        }
    }
    IdentNormalizer::default().normalize(identifier)
}

fn validate_persistent_create_function(create_function: &CreateFunction) -> DFResult<()> {
    let unsupported = if create_function.or_alter {
        Some("CREATE OR ALTER FUNCTION is not supported")
    } else if create_function.or_replace {
        Some("CREATE OR REPLACE FUNCTION is not supported")
    } else if create_function.temporary {
        Some("CREATE TEMPORARY FUNCTION is not supported")
    } else if create_function.args.is_none() {
        Some("CREATE FUNCTION requires a parenthesized argument list")
    } else if create_function.called_on_null.is_some() {
        Some("CREATE FUNCTION NULL INPUT clauses are not supported")
    } else if create_function.parallel.is_some() {
        Some("CREATE FUNCTION PARALLEL clauses are not supported")
    } else if create_function.security.is_some() {
        Some("CREATE FUNCTION SECURITY clauses are not supported")
    } else if !create_function.set_params.is_empty() {
        Some("CREATE FUNCTION SET clauses are not supported")
    } else if create_function.using.is_some() {
        Some("CREATE FUNCTION USING clauses are not supported")
    } else if create_function.determinism_specifier.is_some() {
        Some("CREATE FUNCTION determinism specifiers are not supported")
    } else if create_function.options.is_some() {
        Some("CREATE FUNCTION OPTIONS clauses are not supported")
    } else if create_function.remote_connection.is_some() {
        Some("CREATE FUNCTION REMOTE clauses are not supported")
    } else {
        None
    };
    if let Some(message) = unsupported {
        return Err(DataFusionError::Plan(message.to_string()));
    }
    Ok(())
}

fn parse_sql_statements(sql: &str) -> DFResult<(Vec<Statement>, bool)> {
    if let Some(statement) = crate::extended_describe::parse_describe(sql)? {
        return Ok((vec![statement], false));
    }
    let regex_sql = crate::regex_operators::parseable_sql(sql)?;
    let parseable = crate::lateral_views::parseable_sql(regex_sql.as_ref())?;
    let sql = parseable.as_ref();
    let dialect = GenericDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|error| DataFusionError::Plan(format!("SQL parse error: {error}")))?;
    let significant = tokens
        .iter()
        .enumerate()
        .filter_map(|(index, token)| match &token.token {
            Token::Whitespace(_) => None,
            Token::Word(word) => Some((index, word.keyword)),
            _ => Some((index, Keyword::NoKeyword)),
        })
        .take(5)
        .collect::<Vec<_>>();
    let create_function_if_not_exists = matches!(
        significant.as_slice(),
        [
            (_, Keyword::CREATE),
            (_, Keyword::FUNCTION),
            (_, Keyword::IF),
            (_, Keyword::NOT),
            (_, Keyword::EXISTS)
        ]
    );
    let create_function_or_alter = matches!(
        significant.as_slice(),
        [
            (_, Keyword::CREATE),
            (_, Keyword::OR),
            (_, Keyword::ALTER),
            (_, Keyword::FUNCTION),
            ..
        ]
    );
    if create_function_if_not_exists {
        let removed = significant[2..=4]
            .iter()
            .map(|(index, _)| *index)
            .collect::<HashSet<_>>();
        tokens = tokens
            .into_iter()
            .enumerate()
            .filter(|(index, _)| !removed.contains(index))
            .map(|(_, token)| token)
            .collect();
    }
    let (mut statements, vector_changed) = match crate::vector_type::parse_statements(tokens) {
        Ok(parsed) => parsed,
        Err(error) => {
            // Hive accepts target columns after PARTITION. Keep the generic
            // tokens for quoted names, generated names and SQL parameters.
            let fallback = Tokenizer::new(&dialect, sql)
                .tokenize_with_location()
                .ok()
                .and_then(|tokens| {
                    Parser::new(&HiveDialect {})
                        .with_tokens_with_locations(tokens)
                        .parse_statements()
                        .ok()
                });
            match fallback {
                Some(statements)
                    if matches!(&statements[..], [statement] if
                    statement_insert(statement).is_some_and(|insert| insert.partitioned.is_some())) =>
                {
                    (statements, true)
                }
                _ => return Err(DataFusionError::Plan(format!("SQL parse error: {error}"))),
            }
        }
    };
    crate::geospatial::quote_cast_types(&mut statements);
    if create_function_if_not_exists {
        let Some(Statement::CreateFunction(create_function)) = statements.first_mut() else {
            return Err(DataFusionError::Plan(
                "SQL parse error: invalid CREATE FUNCTION IF NOT EXISTS statement".to_string(),
            ));
        };
        create_function.if_not_exists = true;
    }
    if create_function_or_alter {
        let Some(Statement::CreateFunction(create_function)) = statements.first_mut() else {
            return Err(DataFusionError::Plan(
                "SQL parse error: invalid CREATE OR ALTER FUNCTION statement".to_string(),
            ));
        };
        create_function.or_alter = true;
    }
    Ok((statements, vector_changed))
}

/// Parse the Paimon/Flink column-comment spelling into the standard COMMENT AST.
/// Token parsing preserves quoted names and literals and rejects trailing statements.
fn parse_alter_column_comment(sql: &str) -> DFResult<Option<Statement>> {
    let parse = || -> Result<Option<Statement>, datafusion::sql::sqlparser::parser::ParserError> {
        let mut parser = Parser::new(&GenericDialect {}).try_with_sql(sql)?;
        if !parser.parse_keywords(&[Keyword::ALTER, Keyword::TABLE]) {
            return Ok(None);
        }
        let if_exists = parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
        let mut object_name = parser.parse_object_name(true)?;
        if !parser.parse_keyword(Keyword::ALTER) {
            return Ok(None);
        }
        let _ = parser.parse_keyword(Keyword::COLUMN);
        let column = parser.parse_identifier()?;
        if !parser.parse_keyword(Keyword::COMMENT) {
            return Ok(None);
        }
        let comment = parser.parse_literal_string()?;
        object_name
            .0
            .push(datafusion::sql::sqlparser::ast::ObjectNamePart::Identifier(
                column,
            ));
        let _ = parser.consume_token(&Token::SemiColon);
        parser.expect_token(&Token::EOF)?;
        Ok(Some(Statement::Comment {
            object_type: CommentObject::Column,
            object_name,
            comment: Some(comment),
            if_exists,
        }))
    };
    parse().map_err(|e| DataFusionError::Plan(format!("SQL parse error: {e}")))
}

fn validate_persistent_create_view(create_view: &CreateView) -> DFResult<()> {
    let unsupported = if create_view.or_alter {
        Some("CREATE OR ALTER VIEW is not supported")
    } else if create_view.or_replace {
        Some("CREATE OR REPLACE VIEW is not supported")
    } else if create_view.secure {
        Some("CREATE SECURE VIEW is not supported")
    } else if create_view.copy_grants {
        Some("CREATE VIEW COPY GRANTS is not supported")
    } else if create_view.name_before_not_exists {
        Some("CREATE VIEW with the name before IF NOT EXISTS is not supported")
    } else {
        match &create_view.options {
            CreateTableOptions::None => None,
            CreateTableOptions::With(_) => Some("CREATE VIEW WITH options are not supported"),
            CreateTableOptions::Options(_) => Some("CREATE VIEW OPTIONS are not supported"),
            _ => Some("CREATE VIEW options are not supported"),
        }
    };
    if let Some(message) = unsupported {
        return Err(DataFusionError::Plan(message.to_string()));
    }
    if create_view.comment.is_some() {
        return Err(DataFusionError::Plan(
            "CREATE VIEW COMMENT is not supported".to_string(),
        ));
    }
    if !create_view.cluster_by.is_empty() {
        return Err(DataFusionError::Plan(
            "CREATE VIEW CLUSTER BY is not supported".to_string(),
        ));
    }
    if create_view.to.is_some() {
        return Err(DataFusionError::Plan(
            "CREATE VIEW TO is not supported".to_string(),
        ));
    }
    if create_view.with_no_schema_binding {
        return Err(DataFusionError::Plan(
            "CREATE VIEW WITH NO SCHEMA BINDING is not supported".to_string(),
        ));
    }
    if create_view.params.is_some() {
        return Err(DataFusionError::Plan(
            "CREATE VIEW view parameters are not supported".to_string(),
        ));
    }
    if create_view
        .columns
        .iter()
        .any(|column| column.data_type.is_some())
    {
        return Err(DataFusionError::Plan(
            "CREATE VIEW column data types are not supported".to_string(),
        ));
    }
    if create_view
        .columns
        .iter()
        .any(|column| column.options.is_some())
    {
        return Err(DataFusionError::Plan(
            "CREATE VIEW column options are not supported".to_string(),
        ));
    }
    Ok(())
}

/// Quick check whether the SQL looks like a CREATE TABLE statement.
/// Skips leading whitespace, `--` line comments, and `/* */` block comments.
fn looks_like_create_table(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    // Skip leading whitespace and comments
    loop {
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i + 1 < len && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    break;
                }
                i += 1;
            }
            continue;
        }
        break;
    }
    // Match "CREATE" then whitespace then optional "TEMPORARY"/"TEMP" then "TABLE" (all ASCII, byte-safe)
    if i + 6 > len || !bytes[i..i + 6].eq_ignore_ascii_case(b"CREATE") {
        return false;
    }
    i += 6;
    if i >= len || !bytes[i].is_ascii_whitespace() {
        return false;
    }
    while i < len && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    // Skip optional TEMPORARY or TEMP keyword
    if i + 9 <= len && bytes[i..i + 9].eq_ignore_ascii_case(b"TEMPORARY") {
        i += 9;
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
    } else if i + 4 <= len && bytes[i..i + 4].eq_ignore_ascii_case(b"TEMP") {
        i += 4;
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
    }
    // After optional TEMPORARY/TEMP, reject CREATE TEMPORARY VIEW / CREATE TEMP VIEW
    if i + 4 <= len && bytes[i..i + 4].eq_ignore_ascii_case(b"VIEW") {
        return false;
    }
    i + 5 <= len && bytes[i..i + 5].eq_ignore_ascii_case(b"TABLE")
}

/// Find `PARTITIONED BY` keyword position, skipping string literals and comments.
fn find_partitioned_by(sql: &str) -> Option<(usize, usize)> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    while i < len {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < len {
                    if bytes[i] == b'\'' {
                        i += 1;
                        if i < len && bytes[i] == b'\'' {
                            i += 1;
                        } else {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
                i += 2;
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
                i += 2;
                while i + 1 < len {
                    if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        i += 2;
                        break;
                    }
                    i += 1;
                }
            }
            b if b.is_ascii_alphabetic() && i + 11 <= len => {
                if bytes[i..i + 11].eq_ignore_ascii_case(b"PARTITIONED") {
                    let rest = &bytes[i + 11..];
                    let ws = rest.iter().take_while(|b| b.is_ascii_whitespace()).count();
                    if ws > 0
                        && i + 11 + ws + 2 <= len
                        && rest[ws..ws + 2].eq_ignore_ascii_case(b"BY")
                    {
                        let by_end = i + 11 + ws + 2;
                        return Some((i, by_end));
                    }
                }
                i += 1;
            }
            _ => {
                i += 1;
            }
        }
    }
    None
}

/// Parse a single partition column token, handling quoted identifiers.
fn parse_partition_column(token: &str, enable_ident_normalization: bool) -> DFResult<String> {
    let trimmed = token.trim();
    if trimmed.is_empty() {
        return Err(DataFusionError::Plan(
            "Empty column name in PARTITIONED BY".to_string(),
        ));
    }

    let first = trimmed.as_bytes()[0];
    if first == b'"' || first == b'`' {
        let mut value = String::new();
        let mut end = None;
        let mut chars = trimmed[1..].char_indices().peekable();
        while let Some((idx, ch)) = chars.next() {
            if ch == first as char {
                if chars.peek().is_some_and(|(_, next)| *next == first as char) {
                    value.push(ch);
                    chars.next();
                } else {
                    end = Some(1 + idx + ch.len_utf8());
                    break;
                }
            } else {
                value.push(ch);
            }
        }
        if let Some(end) = end {
            if trimmed[end..].trim().is_empty() {
                return Ok(normalize_schema_identifier(
                    &Ident::with_quote(first as char, value),
                    enable_ident_normalization,
                ));
            }
        }
        return Err(DataFusionError::Plan(format!(
            "Invalid quoted identifier in PARTITIONED BY: {trimmed}"
        )));
    }

    let parts: Vec<&str> = trimmed.split_whitespace().collect();
    match parts.len() {
        1 => Ok(normalize_schema_identifier(
            &Ident::new(parts[0]),
            enable_ident_normalization,
        )),
        _ => Err(DataFusionError::Plan(format!(
            "PARTITIONED BY column '{}' should not specify a type. \
             Use column references only, e.g. PARTITIONED BY ({})",
            parts[0], parts[0]
        ))),
    }
}

fn split_partition_columns(inner: &str) -> DFResult<Vec<&str>> {
    let mut columns = Vec::new();
    let mut start = 0;
    let mut quote = None;
    let mut chars = inner.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        match quote {
            Some(q) if ch == q => {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            Some(_) => {}
            None if ch == '"' || ch == '`' => quote = Some(ch),
            None if ch == ',' => {
                columns.push(&inner[start..idx]);
                start = idx + ch.len_utf8();
            }
            None => {}
        }
    }
    if quote.is_some() {
        return Err(DataFusionError::Plan(
            "Unterminated quoted identifier in PARTITIONED BY".to_string(),
        ));
    }
    columns.push(&inner[start..]);
    Ok(columns)
}

/// Extract `PARTITIONED BY (col1, col2, ...)` from SQL before parsing.
///
/// Paimon only allows column references (no types) in PARTITIONED BY.
/// Since sqlparser's GenericDialect requires types in column definitions,
/// we extract and validate the clause ourselves, then strip it from the SQL
/// so sqlparser can parse the rest.
fn extract_partition_by(
    sql: &str,
    enable_ident_normalization: bool,
) -> DFResult<(String, Vec<String>)> {
    let Some((kw_start, by_end)) = find_partitioned_by(sql) else {
        return Ok((sql.to_string(), vec![]));
    };

    let after_by = sql[by_end..].trim_start();
    let paren_start = by_end + (sql[by_end..].len() - after_by.len());

    if !after_by.starts_with('(') {
        return Err(DataFusionError::Plan(
            "Expected '(' after PARTITIONED BY".to_string(),
        ));
    }

    let inner_start = paren_start + 1;
    let mut depth = 1;
    let mut paren_end = None;
    let mut quote = None;
    let mut chars = sql[inner_start..].char_indices().peekable();
    while let Some((i, ch)) = chars.next() {
        match quote {
            Some(q) if ch == q => {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            Some(_) => {}
            None if ch == '"' || ch == '`' => quote = Some(ch),
            None if ch == '(' => depth += 1,
            None if ch == ')' => {
                depth -= 1;
                if depth == 0 {
                    paren_end = Some(inner_start + i);
                    break;
                }
            }
            None => {}
        }
    }
    let paren_end = paren_end.ok_or_else(|| {
        DataFusionError::Plan("Unmatched '(' in PARTITIONED BY clause".to_string())
    })?;

    let inner = sql[inner_start..paren_end].trim();
    if inner.is_empty() {
        return Err(DataFusionError::Plan(
            "PARTITIONED BY must specify at least one column".to_string(),
        ));
    }

    let mut partition_keys = Vec::new();
    for token in split_partition_columns(inner)? {
        partition_keys.push(parse_partition_column(token, enable_ident_normalization)?);
    }

    let clause_end = paren_end + 1;
    let mut rewritten = String::with_capacity(sql.len());
    rewritten.push_str(&sql[..kw_start]);
    rewritten.push_str(&sql[clause_end..]);
    Ok((rewritten, partition_keys))
}

pub(crate) fn normalize_schema_identifier(
    identifier: &Ident,
    enable_ident_normalization: bool,
) -> String {
    IdentNormalizer::new(enable_ident_normalization).normalize(identifier.clone())
}

/// Convert a sqlparser [`ColumnDef`] to a Paimon [`SchemaChange::AddColumn`].
fn column_def_to_add_column(
    col: &ColumnDef,
    position: Option<&MySQLColumnPosition>,
    enable_ident_normalization: bool,
) -> DFResult<SchemaChange> {
    let paimon_type = column_def_to_paimon_type(col)?;
    let comment = column_def_comment(col);
    let name = normalize_schema_identifier(&col.name, enable_ident_normalization);
    let column_move = position.map(|position| match position {
        MySQLColumnPosition::First => ColumnMove::move_first(name.clone()),
        MySQLColumnPosition::After(reference) => ColumnMove::move_after(
            name.clone(),
            normalize_schema_identifier(reference, enable_ident_normalization),
        ),
    });

    Ok(SchemaChange::AddColumn {
        field_names: vec![name],
        data_type: paimon_type,
        comment,
        column_move,
    })
}

fn alter_column_to_schema_change(
    column_name: &Ident,
    operation: &AlterColumnOperation,
    enable_ident_normalization: bool,
) -> DFResult<SchemaChange> {
    let column_name = normalize_schema_identifier(column_name, enable_ident_normalization);

    match operation {
        AlterColumnOperation::SetNotNull => {
            Ok(SchemaChange::update_column_nullability(column_name, false))
        }
        AlterColumnOperation::DropNotNull => {
            Ok(SchemaChange::update_column_nullability(column_name, true))
        }
        AlterColumnOperation::SetDataType {
            data_type, using, ..
        } => {
            if using.is_some() {
                return Err(DataFusionError::Plan(
                    "ALTER COLUMN TYPE USING is not supported".to_string(),
                ));
            }
            let new_data_type = sql_data_type_to_paimon_type(data_type, true)?;
            Ok(SchemaChange::UpdateColumnType {
                field_names: vec![column_name],
                new_data_type,
                // A type-only SQL change must not change the column's nullability.
                keep_nullability: true,
            })
        }
        other => Err(DataFusionError::Plan(format!(
            "Unsupported ALTER COLUMN operation: {other}"
        ))),
    }
}

fn column_def_to_paimon_type(col: &ColumnDef) -> DFResult<PaimonDataType> {
    if col.options.iter().any(|option| {
        matches!(
            option.option,
            ColumnOption::Generated {
                generation_expr: Some(_),
                ..
            }
        )
    }) {
        return Err(DataFusionError::NotImplemented(format!(
            "Defining generated column '{}' in SQL is unsupported",
            col.name
        )));
    }
    sql_data_type_to_paimon_type(&col.data_type, column_def_nullable(col))
}

fn column_def_comment(col: &ColumnDef) -> Option<String> {
    col.options.iter().find_map(|opt| match &opt.option {
        ColumnOption::Comment(comment) => Some(comment.clone()),
        _ => None,
    })
}

fn column_def_default(column: &ColumnDef) -> DFResult<Option<String>> {
    let Some(default) = column.options.iter().find_map(|opt| match &opt.option {
        ColumnOption::Default(expr) => Some(expr),
        _ => None,
    }) else {
        return Ok(None);
    };
    match default {
        SqlExpr::Value(value) => match &value.value {
            SqlValue::Null => Ok(None),
            SqlValue::SingleQuotedString(text) => Ok(Some(format!("'{text}'"))),
            SqlValue::Number(..) | SqlValue::Boolean(_) => Ok(Some(default.to_string())),
            _ => Err(plan_datafusion_err!(
                "Unsupported default for column '{}': {default}",
                column.name
            )),
        },
        SqlExpr::TypedString(value) => Ok(Some(value.value.to_string())),
        SqlExpr::UnaryOp {
            op:
                datafusion::sql::sqlparser::ast::UnaryOperator::Plus
                | datafusion::sql::sqlparser::ast::UnaryOperator::Minus,
            expr,
        } if matches!(expr.as_ref(), SqlExpr::Value(value) if matches!(value.value, SqlValue::Number(..))) => {
            Ok(Some(default.to_string()))
        }
        _ => Err(plan_datafusion_err!(
            "Expected a literal default for column '{}': {default}",
            column.name
        )),
    }
}

fn is_insert_default(expr: &SqlExpr) -> bool {
    matches!(expr, SqlExpr::Identifier(ident) if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("default"))
}

fn insert_has_default(insert: &Insert) -> bool {
    matches!(insert.source.as_deref().map(|query| query.body.as_ref()),
        Some(SetExpr::Values(values)) if values.rows.iter().any(|row| row.content.iter().any(is_insert_default))
    )
}

fn sparse_insert_needs_planning(insert: &Insert) -> bool {
    if insert.overwrite && insert.partitioned.is_some() {
        // The dedicated partition-overwrite handler supplies the partition
        // scope to commit, including when the source produces no rows.
        return false;
    }
    !insert.columns.is_empty() || insert.partitioned.is_some() || insert_has_default(insert)
}

fn statement_insert(statement: &Statement) -> Option<&Insert> {
    let inner = match statement {
        Statement::Prepare { statement, .. } | Statement::Explain { statement, .. } => {
            statement.as_ref()
        }
        statement => statement,
    };
    match inner {
        Statement::Insert(insert) => Some(insert),
        _ => None,
    }
}

fn statement_insert_mut(statement: &mut Statement) -> Option<&mut Insert> {
    let inner = match statement {
        Statement::Prepare { statement, .. } | Statement::Explain { statement, .. } => {
            statement.as_mut()
        }
        statement => statement,
    };
    match inner {
        Statement::Insert(insert) => Some(insert),
        _ => None,
    }
}

/// What an output column of a query contains.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ColumnOrigin {
    /// The unchanged virtual `_ROW_ID` of a data-evolution table.
    RowId,
    /// Stored columns and computed values, whatever their name is.
    Other,
    /// The virtual `_ROW_ID` in some rows only, or it cannot be ruled out.
    Mixed,
}

/// Follows output column `index` of `plan` down to the table scans it comes from.
fn column_origin(plan: &LogicalPlan, index: usize) -> ColumnOrigin {
    let from_input = |input: &LogicalPlan, column: &Column| {
        input
            .schema()
            .maybe_index_of_column(column)
            .map(|index| column_origin(input, index))
    };
    // A select list can compute a column and still call it `_ROW_ID`.
    let from_expr = |mut expr: &LogicalExpr, input: &LogicalPlan| {
        while let LogicalExpr::Alias(alias) = expr {
            expr = &alias.expr;
        }
        match expr {
            LogicalExpr::Column(column) => from_input(input, column).unwrap_or(ColumnOrigin::Other),
            _ => ColumnOrigin::Other,
        }
    };
    match plan {
        LogicalPlan::TableScan(scan) => {
            scan_column_origin(&scan.source, scan.projected_schema.field(index).name())
        }
        LogicalPlan::Projection(projection) => {
            from_expr(&projection.expr[index], &projection.input)
        }
        LogicalPlan::Distinct(Distinct::On(distinct)) => {
            from_expr(&distinct.select_expr[index], &distinct.input)
        }
        LogicalPlan::Unnest(unnest) => {
            let input_index = unnest.dependency_indices[index];
            let unnested = unnest.struct_type_columns.contains(&input_index)
                || unnest
                    .list_type_columns
                    .iter()
                    .any(|(list_index, _)| *list_index == input_index);
            if unnested {
                ColumnOrigin::Other
            } else {
                column_origin(&unnest.input, input_index)
            }
        }
        // These keep the columns of their inputs, and merge them by position.
        LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::Distinct(Distinct::All(_))
        | LogicalPlan::Subquery(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Union(_)
        | LogicalPlan::RecursiveQuery(_) => plan
            .inputs()
            .into_iter()
            .map(|input| column_origin(input, index))
            .reduce(|left, right| {
                if left == right {
                    left
                } else {
                    ColumnOrigin::Mixed
                }
            })
            .unwrap_or(ColumnOrigin::Other),
        // These pass a column on under its qualified name, or compute it.
        LogicalPlan::Join(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_) => {
            let column = Column::from(plan.schema().qualified_field(index));
            plan.inputs()
                .into_iter()
                .find_map(|input| from_input(input, &column))
                .unwrap_or(ColumnOrigin::Other)
        }
        // Any other node may move columns in a way that is not known here.
        _ => {
            let reads_row_id = plan.inputs().into_iter().any(|input| {
                (0..input.schema().fields().len())
                    .any(|index| column_origin(input, index) != ColumnOrigin::Other)
            });
            if reads_row_id {
                ColumnOrigin::Mixed
            } else {
                ColumnOrigin::Other
            }
        }
    }
}

fn scan_column_origin(source: &Arc<dyn TableSource>, name: &str) -> ColumnOrigin {
    if name != ROW_ID_FIELD_NAME {
        return ColumnOrigin::Other;
    }
    let Ok(provider) = source_as_provider(source) else {
        return ColumnOrigin::Mixed;
    };
    let table = if let Some(provider) = provider.downcast_ref::<PaimonTableProvider>() {
        provider.table()
    } else if let Some(provider) = provider.downcast_ref::<VectorSearchTableProvider>() {
        provider.table()
    } else if let Some(provider) = provider.downcast_ref::<FullTextSearchTableProvider>() {
        provider.table()
    } else if let Some(provider) = provider.downcast_ref::<HybridSearchTableProvider>() {
        provider.table()
    } else {
        // Such a provider can read from a data-evolution table.
        return ColumnOrigin::Mixed;
    };
    if table.schema().core_options().data_evolution_enabled() {
        ColumnOrigin::RowId
    } else {
        ColumnOrigin::Other
    }
}

fn is_sparse_insert_table(schema: &paimon::spec::TableSchema) -> bool {
    !schema.primary_keys().is_empty()
        && schema
            .core_options()
            .merge_engine()
            .is_ok_and(|engine| engine == MergeEngine::SparseUpdate)
}

fn project_sparse_insert(
    plan: &mut LogicalPlan,
    columns: &[ObjectName],
    normalize: bool,
) -> DFResult<()> {
    use datafusion::logical_expr::Statement as LogicalStatement;
    if columns.is_empty() {
        return Ok(());
    }
    let dml = match plan {
        LogicalPlan::Dml(dml) => dml,
        LogicalPlan::Analyze(analyze) => {
            return project_sparse_insert(Arc::make_mut(&mut analyze.input), columns, normalize)
        }
        LogicalPlan::Explain(explain) => {
            return project_sparse_insert(Arc::make_mut(&mut explain.plan), columns, normalize)
        }
        LogicalPlan::Statement(LogicalStatement::Prepare(prepare)) => {
            return project_sparse_insert(Arc::make_mut(&mut prepare.input), columns, normalize);
        }
        _ => return Ok(()),
    };
    if !source_as_provider(&dml.target)
        .ok()
        .is_some_and(|provider| {
            provider
                .downcast_ref::<PaimonTableProvider>()
                .is_some_and(|provider| is_sparse_insert_table(provider.table().schema()))
        })
    {
        return Ok(());
    }
    // DataFusion's INSERT planner resolves and casts each supplied expression.
    // Remove its default/NULL projections for omitted fields before the sink
    // validates and expands the sparse write.
    let columns = columns
        .iter()
        .map(|name| {
            object_name_to_single_identifier(name, normalize)
                .map(|name| LogicalExpr::Column(Column::from_name(name)))
        })
        .collect::<DFResult<Vec<_>>>()?;
    dml.input = Arc::new(
        LogicalPlanBuilder::from(Arc::clone(&dml.input))
            .project(columns)?
            .build()?,
    );
    Ok(())
}

fn rewrite_sparse_insert(
    insert: &Insert,
    schema: &paimon::spec::TableSchema,
    normalize: bool,
    state: &SessionState,
) -> DFResult<Insert> {
    let mut insert = insert.clone();
    let partitioned = insert.partitioned.take().unwrap_or_default();
    let partitions = parse_static_partitions(&partitioned, schema, normalize, state)?;
    let supplied = if !insert.columns.is_empty() {
        insert
            .columns
            .iter()
            .map(|name| object_name_to_single_identifier(name, normalize))
            .collect::<DFResult<Vec<_>>>()?
    } else if !insert.after_columns.is_empty() {
        insert
            .after_columns
            .iter()
            .map(|name| normalize_schema_identifier(name, normalize))
            .collect()
    } else {
        schema
            .fields()
            .iter()
            .filter(|field| !partitions.contains_key(field.name()))
            .map(|field| field.name().to_string())
            .collect()
    };
    let source = insert
        .source
        .as_mut()
        .ok_or_else(|| plan_datafusion_err!("INSERT requires a source query"))?;
    if let SetExpr::Values(values) = source.body.as_mut() {
        let mut defaults = HashMap::new();
        for row in &mut values.rows {
            for (index, expr) in row.content.iter_mut().enumerate() {
                if !is_insert_default(expr) {
                    continue;
                }
                let name = supplied
                    .get(index)
                    .ok_or_else(|| plan_datafusion_err!("DEFAULT has no target column"))?;
                let default = match defaults.entry(index) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let field = schema
                            .fields()
                            .iter()
                            .find(|field| field.name() == name)
                            .ok_or_else(|| {
                                plan_datafusion_err!("Unknown target column '{name}'")
                            })?;
                        let value = paimon::table::column_default_value(field)
                            .map_err(to_datafusion_error)?
                            .map(|value| ScalarValue::try_from_array(&value, 0))
                            .transpose()?
                            .unwrap_or(ScalarValue::Null);
                        entry.insert(datafusion::sql::unparser::expr_to_sql(
                            &LogicalExpr::Literal(value, None),
                        )?)
                    }
                };
                *expr = default.clone();
            }
        }
    }
    let mut columns = supplied
        .into_iter()
        .map(|name| {
            ObjectName(vec![ObjectNamePart::Identifier(Ident::with_quote(
                '"', name,
            ))])
        })
        .collect::<Vec<_>>();
    if !partitions.is_empty() {
        let mut static_values = Vec::with_capacity(partitions.len());
        let source_aliases = (0..columns.len())
            .map(|index| format!("_paimon_input_{index}"))
            .collect::<Vec<_>>();
        for expr in partitioned {
            let SqlExpr::BinaryOp { left, right, .. } = expr else {
                continue;
            };
            let SqlExpr::Identifier(name) = *left else {
                unreachable!("validated partition column")
            };
            let name = Ident::with_quote('"', normalize_schema_identifier(&name, normalize));
            static_values.push(*right);
            columns.push(ObjectName(vec![ObjectNamePart::Identifier(name)]));
        }
        if let SetExpr::Values(values) = source.body.as_mut() {
            for row in &mut values.rows {
                row.content.extend(static_values.iter().cloned());
            }
        } else {
            let projection = static_values
                .iter()
                .enumerate()
                .map(|(index, expr)| format!("{expr} AS _paimon_partition_{index}"))
                .collect::<Vec<_>>();
            let query = format!(
                "SELECT _paimon_insert_source.*, {} FROM ({source}) AS _paimon_insert_source({})",
                projection.join(", "),
                source_aliases.join(", "),
            );
            *source = Parser::new(&GenericDialect {})
                .try_with_sql(&query)?
                .parse_query()?;
        }
    }
    insert.columns = columns;
    insert.after_columns.clear();
    Ok(insert)
}

fn extract_primary_keys(
    ct: &CreateTable,
    enable_ident_normalization: bool,
) -> DFResult<Vec<String>> {
    let mut primary_keys = None;
    for column in &ct.columns {
        for option in &column.options {
            if matches!(option.option, ColumnOption::PrimaryKey(_)) {
                if primary_keys.is_some() {
                    return Err(DataFusionError::Plan(
                        "Multiple primary keys are not allowed".into(),
                    ));
                }
                primary_keys = Some(vec![normalize_schema_identifier(
                    &column.name,
                    enable_ident_normalization,
                )]);
            }
        }
    }
    for constraint in &ct.constraints {
        if let datafusion::sql::sqlparser::ast::TableConstraint::PrimaryKey(pk) = constraint {
            if primary_keys.is_some() {
                return Err(DataFusionError::Plan(
                    "Multiple primary keys are not allowed".into(),
                ));
            }
            primary_keys = Some(
                pk.columns
                    .iter()
                    .map(|c| primary_key_column_name(&c.column.expr, enable_ident_normalization))
                    .collect(),
            );
        }
    }
    Ok(primary_keys.unwrap_or_default())
}

fn primary_key_column_name(expr: &SqlExpr, enable_ident_normalization: bool) -> String {
    match expr {
        SqlExpr::Identifier(ident) => {
            normalize_schema_identifier(ident, enable_ident_normalization)
        }
        _ => expr.to_string(),
    }
}

fn character_length_or_default(
    length: &Option<CharacterLength>,
    default_length: u32,
) -> DFResult<u32> {
    match length {
        Some(CharacterLength::IntegerLength { length, .. }) => (*length).try_into().map_err(|_| {
            DataFusionError::Plan(format!("Character length {length} exceeds supported range"))
        }),
        Some(CharacterLength::Max) => Ok(VarCharType::MAX_LENGTH),
        None => Ok(default_length),
    }
}

fn u64_length_or_default(length: Option<u64>, default_length: usize) -> DFResult<usize> {
    match length {
        Some(length) => length.try_into().map_err(|_| {
            DataFusionError::Plan(format!("Binary length {length} exceeds supported range"))
        }),
        None => Ok(default_length),
    }
}

fn binary_length_or_default(length: &Option<BinaryLength>, default_length: u32) -> DFResult<u32> {
    match length {
        Some(BinaryLength::IntegerLength { length }) => (*length).try_into().map_err(|_| {
            DataFusionError::Plan(format!("Binary length {length} exceeds supported range"))
        }),
        Some(BinaryLength::Max) => Ok(VarBinaryType::MAX_LENGTH),
        None => Ok(default_length),
    }
}

fn column_def_nullable(col: &ColumnDef) -> bool {
    !col.options.iter().any(|opt| {
        matches!(
            opt.option,
            datafusion::sql::sqlparser::ast::ColumnOption::NotNull
        )
    })
}

/// Convert a sqlparser SQL data type to a Paimon data type.
///
/// DDL schema translation must use this function instead of going through Arrow,
/// because Arrow cannot preserve logical distinctions such as `BLOB` vs `VARBINARY`.
pub(crate) fn sql_data_type_to_paimon_type(
    sql_type: &datafusion::sql::sqlparser::ast::DataType,
    nullable: bool,
) -> DFResult<PaimonDataType> {
    use datafusion::sql::sqlparser::ast::{
        ArrayElemTypeDef, DataType as SqlType, ExactNumberInfo, TimezoneInfo,
    };

    if let Some(vector) = crate::vector_type::sql_type_to_vector(sql_type, nullable)? {
        return Ok(PaimonDataType::Vector(vector));
    }

    match sql_type {
        SqlType::Boolean => Ok(PaimonDataType::Boolean(BooleanType::with_nullable(
            nullable,
        ))),
        SqlType::TinyInt(_) => Ok(PaimonDataType::TinyInt(TinyIntType::with_nullable(
            nullable,
        ))),
        SqlType::SmallInt(_) => Ok(PaimonDataType::SmallInt(SmallIntType::with_nullable(
            nullable,
        ))),
        SqlType::Int(_) | SqlType::Integer(_) => {
            Ok(PaimonDataType::Int(IntType::with_nullable(nullable)))
        }
        SqlType::BigInt(_) => Ok(PaimonDataType::BigInt(BigIntType::with_nullable(nullable))),
        SqlType::Float(_) | SqlType::Real => {
            Ok(PaimonDataType::Float(FloatType::with_nullable(nullable)))
        }
        SqlType::Double(_) | SqlType::DoublePrecision => {
            Ok(PaimonDataType::Double(DoubleType::with_nullable(nullable)))
        }
        SqlType::Char(length) | SqlType::Character(length) => Ok(PaimonDataType::Char(
            CharType::with_nullable(nullable, character_length_or_default(length, 1)? as usize)
                .map_err(to_datafusion_error)?,
        )),
        SqlType::Varchar(length)
        | SqlType::Nvarchar(length)
        | SqlType::CharVarying(length)
        | SqlType::CharacterVarying(length) => Ok(PaimonDataType::VarChar(
            VarCharType::with_nullable(
                nullable,
                character_length_or_default(length, VarCharType::MAX_LENGTH)?,
            )
            .map_err(to_datafusion_error)?,
        )),
        SqlType::Text | SqlType::String(_) => Ok(PaimonDataType::VarChar(
            VarCharType::with_nullable(nullable, VarCharType::MAX_LENGTH)
                .map_err(to_datafusion_error)?,
        )),
        SqlType::Binary(length) => Ok(PaimonDataType::Binary(
            BinaryType::with_nullable(nullable, u64_length_or_default(*length, 1)? as usize)
                .map_err(to_datafusion_error)?,
        )),
        SqlType::Varbinary(length) => Ok(PaimonDataType::VarBinary(
            VarBinaryType::try_new(
                nullable,
                binary_length_or_default(length, VarBinaryType::MAX_LENGTH)?,
            )
            .map_err(to_datafusion_error)?,
        )),
        SqlType::Bytea => Ok(PaimonDataType::VarBinary(
            VarBinaryType::try_new(nullable, VarBinaryType::MAX_LENGTH)
                .map_err(to_datafusion_error)?,
        )),
        other if other.to_string().eq_ignore_ascii_case("BYTES") => Ok(PaimonDataType::VarBinary(
            VarBinaryType::try_new(nullable, VarBinaryType::MAX_LENGTH)
                .map_err(to_datafusion_error)?,
        )),
        SqlType::Blob(_) => Ok(PaimonDataType::Blob(BlobType::with_nullable(nullable))),
        SqlType::Custom(name, args) if name.to_string().eq_ignore_ascii_case("GEOMETRY") => {
            use paimon::spec::GeometryType;
            let crs = match args.as_slice() {
                [] => GeometryType::DEFAULT_CRS,
                [crs] => crs,
                _ => {
                    return Err(DataFusionError::Plan(
                        "GEOMETRY accepts one optional CRS".into(),
                    ))
                }
            };
            Ok(PaimonDataType::Geometry(
                GeometryType::with_nullable(nullable, crs).map_err(to_datafusion_error)?,
            ))
        }
        SqlType::Custom(name, args) if name.to_string().eq_ignore_ascii_case("GEOGRAPHY") => {
            use paimon::spec::GeographyType;
            let (crs, algorithm) = match args.as_slice() {
                [] => (GeographyType::DEFAULT_CRS, GeographyType::DEFAULT_ALGORITHM),
                [crs] => (crs.as_str(), GeographyType::DEFAULT_ALGORITHM),
                [crs, algorithm] => (
                    crs.as_str(),
                    algorithm.parse().map_err(to_datafusion_error)?,
                ),
                _ => {
                    return Err(DataFusionError::Plan(
                        "GEOGRAPHY accepts a CRS and an optional edge algorithm".into(),
                    ))
                }
            };
            Ok(PaimonDataType::Geography(
                GeographyType::with_nullable(nullable, crs, algorithm)
                    .map_err(to_datafusion_error)?,
            ))
        }
        SqlType::Custom(name, modifiers)
            if name.to_string().eq_ignore_ascii_case("VARIANT") && modifiers.is_empty() =>
        {
            Ok(PaimonDataType::Variant(VariantType::with_nullable(
                nullable,
            )))
        }
        SqlType::Date => Ok(PaimonDataType::Date(DateType::with_nullable(nullable))),
        SqlType::Timestamp(precision, tz_info) => {
            let precision = match precision {
                Some(0) => 0,
                Some(1..=3) | None => 3,
                Some(4..=6) => 6,
                _ => 9,
            };
            match tz_info {
                TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => {
                    Ok(PaimonDataType::Timestamp(
                        TimestampType::with_nullable(nullable, precision)
                            .map_err(to_datafusion_error)?,
                    ))
                }
                _ => Ok(PaimonDataType::LocalZonedTimestamp(
                    LocalZonedTimestampType::with_nullable(nullable, precision)
                        .map_err(to_datafusion_error)?,
                )),
            }
        }
        SqlType::Decimal(info) => {
            let (precision, scale) = match info {
                ExactNumberInfo::PrecisionAndScale(precision, scale) => {
                    (*precision as u32, *scale as u32)
                }
                ExactNumberInfo::Precision(precision) => (*precision as u32, 0),
                ExactNumberInfo::None => (10, 0),
            };
            Ok(PaimonDataType::Decimal(
                DecimalType::with_nullable(nullable, precision, scale)
                    .map_err(to_datafusion_error)?,
            ))
        }
        SqlType::Array(elem_def) => {
            let element_type = match elem_def {
                ArrayElemTypeDef::AngleBracket(t)
                | ArrayElemTypeDef::SquareBracket(t, _)
                | ArrayElemTypeDef::Parenthesis(t) => sql_data_type_to_paimon_type(t, true)?,
                ArrayElemTypeDef::None => {
                    return Err(DataFusionError::Plan(
                        "ARRAY type requires an element type".to_string(),
                    ));
                }
            };
            Ok(PaimonDataType::Array(PaimonArrayType::with_nullable(
                nullable,
                element_type,
            )))
        }
        SqlType::Map(key_type, value_type) => {
            let key = sql_data_type_to_paimon_type(key_type, false)?;
            let value = sql_data_type_to_paimon_type(value_type, true)?;
            Ok(PaimonDataType::Map(PaimonMapType::with_nullable(
                nullable, key, value,
            )))
        }
        SqlType::Struct(fields, _) => {
            let paimon_fields = fields
                .iter()
                .enumerate()
                .map(|(idx, field)| {
                    let name = field
                        .field_name
                        .as_ref()
                        .map(|n| n.value.clone())
                        .unwrap_or_default();
                    let data_type = sql_data_type_to_paimon_type(&field.field_type, true)?;
                    Ok(PaimonDataField::new(idx as i32, name, data_type))
                })
                .collect::<DFResult<Vec<_>>>()?;
            Ok(PaimonDataType::Row(PaimonRowType::with_nullable(
                nullable,
                paimon_fields,
            )))
        }
        _ => Err(DataFusionError::Plan(format!(
            "Unsupported SQL data type: {sql_type}"
        ))),
    }
}

fn object_name_to_string(name: &ObjectName) -> String {
    name.0
        .iter()
        .filter_map(|p| p.as_ident().map(|id| id.value.clone()))
        .collect::<Vec<_>>()
        .join(".")
}

fn object_name_to_single_identifier(
    name: &ObjectName,
    enable_ident_normalization: bool,
) -> DFResult<String> {
    match name.0.as_slice() {
        [part] => part
            .as_ident()
            .map(|ident| normalize_schema_identifier(ident, enable_ident_normalization))
            .ok_or_else(|| DataFusionError::Plan(format!("Invalid column name: {name}"))),
        _ => Err(DataFusionError::Plan(format!(
            "Expected a simple column name, got: {name}"
        ))),
    }
}

/// The value of a table or session option: the content of a string literal, else its SQL text.
fn option_value(value: &SqlExpr) -> String {
    match value {
        SqlExpr::Value(value) => match &value.value {
            SqlValue::SingleQuotedString(text) => text.clone(),
            other => other.to_string(),
        },
        other => other.to_string(),
    }
}

/// Extract key-value pairs from [`CreateTableOptions`].
fn extract_options(opts: &CreateTableOptions) -> DFResult<Vec<(String, String)>> {
    let sql_options = match opts {
        CreateTableOptions::With(options)
        | CreateTableOptions::Options(options)
        | CreateTableOptions::TableProperties(options)
        | CreateTableOptions::Plain(options) => options,
        CreateTableOptions::None => return Ok(Vec::new()),
    };
    sql_options
        .iter()
        .filter(|option| !matches!(option, SqlOption::Comment(_)))
        .map(|opt| match opt {
            SqlOption::KeyValue { key, value } => Ok((key.value.clone(), option_value(value))),
            other => Err(DataFusionError::Plan(format!(
                "Unsupported table option: {other}"
            ))),
        })
        .collect()
}

pub(crate) fn is_table_not_exist(e: &paimon::Error) -> bool {
    matches!(e, paimon::Error::TableNotExist { .. })
}

pub(crate) fn partition_assignment(
    expr: &SqlExpr,
    enable_ident_normalization: bool,
) -> DFResult<(String, &SqlExpr)> {
    let SqlExpr::BinaryOp {
        left,
        op: datafusion::sql::sqlparser::ast::BinaryOperator::Eq,
        right,
    } = expr
    else {
        return Err(DataFusionError::Plan(format!(
            "Expected 'column = value' in partition spec, got: {expr}"
        )));
    };
    let SqlExpr::Identifier(identifier) = left.as_ref() else {
        return Err(DataFusionError::Plan(format!(
            "Expected column name in partition spec, got: {left}"
        )));
    };
    Ok((
        normalize_schema_identifier(identifier, enable_ident_normalization),
        right.as_ref(),
    ))
}

/// Parse partition expressions (`col = val, ...`) into partition value maps
/// suitable for `TableCommit::truncate_partitions`.
///
/// All expressions are treated as belonging to a single partition specification.
/// For multiple partitions, callers should invoke this once per partition clause.
fn parse_partition_values(
    exprs: &[SqlExpr],
    all_fields: &[PaimonDataField],
    partition_keys: &[String],
    enable_ident_normalization: bool,
    state: &SessionState,
) -> DFResult<Vec<HashMap<String, Option<Datum>>>> {
    let field_map: HashMap<&str, &PaimonDataField> =
        all_fields.iter().map(|f| (f.name(), f)).collect();

    let mut partition = HashMap::new();
    let mut seen_columns = HashSet::new();
    for expr in exprs {
        let (col_name, val_expr) = partition_assignment(expr, enable_ident_normalization)?;

        if !seen_columns.insert(col_name.clone()) {
            return Err(DataFusionError::Plan(format!(
                "Duplicate partition column '{col_name}'"
            )));
        }
        if !partition_keys.contains(&col_name) {
            return Err(DataFusionError::Plan(format!(
                "Column '{col_name}' is not a partition column"
            )));
        }

        let field = field_map.get(col_name.as_str()).ok_or_else(|| {
            DataFusionError::Plan(format!("Column '{col_name}' not found in table schema"))
        })?;
        let datum = sql_expr_to_datum(val_expr, field.data_type(), state)?;
        partition.insert(col_name, Some(datum));
    }

    let missing: Vec<&str> = partition_keys
        .iter()
        .filter(|k| !partition.contains_key(k.as_str()))
        .map(|k| k.as_str())
        .collect();
    if !missing.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "Incomplete partition spec: missing keys [{}]. All partition columns must be specified.",
            missing.join(", ")
        )));
    }

    Ok(vec![partition])
}

/// Parse static partition assignments from `PARTITION (col = val, ...)` expressions.
/// Dynamic partition columns (bare identifiers without `= val`) are skipped —
/// they will be read from the source query.
fn parse_static_partitions(
    exprs: &[SqlExpr],
    schema: &paimon::spec::TableSchema,
    enable_ident_normalization: bool,
    state: &SessionState,
) -> DFResult<HashMap<String, Option<Datum>>> {
    let mut result = HashMap::new();
    let mut seen_columns = HashSet::new();
    let field_map: HashMap<&str, &PaimonDataField> =
        schema.fields().iter().map(|f| (f.name(), f)).collect();
    let is_format_table = CoreOptions::new(schema.options()).is_format_table();

    for expr in exprs {
        let (col_name, val_expr) = match expr {
            SqlExpr::BinaryOp {
                left,
                op: datafusion::sql::sqlparser::ast::BinaryOperator::Eq,
                right,
            } => {
                let col = match left.as_ref() {
                    SqlExpr::Identifier(ident) => {
                        normalize_schema_identifier(ident, enable_ident_normalization)
                    }
                    other => {
                        return Err(DataFusionError::Plan(format!(
                            "Expected column name in PARTITION clause, got: {other}"
                        )))
                    }
                };
                (col, Some(right.as_ref()))
            }
            SqlExpr::Identifier(ident) => {
                let col = normalize_schema_identifier(ident, enable_ident_normalization);
                (col, None)
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "Unsupported expression in PARTITION clause: {other}"
                )))
            }
        };

        if !seen_columns.insert(col_name.clone()) {
            return Err(DataFusionError::Plan(format!(
                "Duplicate partition column '{col_name}'"
            )));
        }
        if !schema.partition_keys().contains(&col_name) {
            return Err(DataFusionError::Plan(format!(
                "Column '{col_name}' is not a partition column"
            )));
        }

        // Dynamic partition columns are read from the source query.
        let Some(val_expr) = val_expr else {
            continue;
        };
        let field = field_map.get(col_name.as_str()).ok_or_else(|| {
            DataFusionError::Plan(format!("Column '{col_name}' not found in table schema"))
        })?;
        let data_type = field.data_type();
        let datum = if is_format_table
            && matches!(data_type, PaimonDataType::Decimal(_))
            && is_untyped_numeric_literal(val_expr)
        {
            // Use the same literal text as ADD PARTITION. Going through Float64 can
            // round a decimal to a different partition before the overwrite.
            crate::format_partition_ddl::partition_literal_to_string(val_expr)?
                .and_then(|text| {
                    paimon::table::parse_format_partition_value(text.trim(), data_type)
                })
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "Invalid partition value {val_expr} for type {data_type:?}"
                    ))
                })?
        } else {
            sql_expr_to_datum(val_expr, data_type, state)?
        };
        result.insert(col_name, Some(datum));
    }

    Ok(result)
}

fn is_untyped_numeric_literal(expr: &SqlExpr) -> bool {
    use datafusion::sql::sqlparser::ast::UnaryOperator;

    let value = match expr {
        SqlExpr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => expr.as_ref(),
        other => other,
    };
    matches!(value, SqlExpr::Value(v) if matches!(v.value, SqlValue::Number(..)))
}

/// Convert a SQL literal expression to a Paimon Datum.
fn sql_expr_to_datum(
    expr: &SqlExpr,
    data_type: &PaimonDataType,
    state: &SessionState,
) -> DFResult<Datum> {
    let literal = match expr {
        SqlExpr::Value(_) | SqlExpr::TypedString(_) => true,
        SqlExpr::UnaryOp {
            op: datafusion::sql::sqlparser::ast::UnaryOperator::Minus,
            expr: inner,
        } => matches!(inner.as_ref(), SqlExpr::Value(_)),
        _ => false,
    };
    let typed_date = matches!(
        (expr, data_type),
        (SqlExpr::TypedString(typed), PaimonDataType::Date(_)) if typed.data_type == SqlDataType::Date
    );
    if literal
        && (typed_date
            || matches!(
                data_type,
                PaimonDataType::Decimal(_)
                    | PaimonDataType::Timestamp(_)
                    | PaimonDataType::LocalZonedTimestamp(_)
            ))
    {
        return eval_partition_value(expr, data_type, state);
    }
    let (value, negate) = match expr {
        SqlExpr::Value(v) => (&v.value, false),
        SqlExpr::UnaryOp {
            op: datafusion::sql::sqlparser::ast::UnaryOperator::Minus,
            expr: inner,
        } => {
            if let SqlExpr::Value(v) = inner.as_ref() {
                (&v.value, true)
            } else {
                return Err(DataFusionError::Plan(format!(
                    "Unsupported partition value expression: {expr}"
                )));
            }
        }
        other => {
            return Err(DataFusionError::Plan(format!(
                "Unsupported partition value expression: {other}"
            )))
        }
    };

    match (value, data_type) {
        (SqlValue::Number(n, _), _) => parse_number_datum(n, data_type, negate),
        (SqlValue::SingleQuotedString(s), PaimonDataType::VarChar(_)) if !negate => {
            Ok(Datum::String(s.clone()))
        }
        (SqlValue::SingleQuotedString(s), PaimonDataType::Char(typ)) if !negate => {
            if s.chars().count() > typ.length() {
                return Err(DataFusionError::Plan(format!(
                    "Invalid partition value '{s}' for type {data_type:?}"
                )));
            }
            Ok(Datum::String(s.clone()))
        }
        (SqlValue::SingleQuotedString(s), PaimonDataType::Date(_)) if !negate => {
            let date = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                .map_err(|e| DataFusionError::Plan(format!("Invalid DATE '{s}': {e}")))?;
            let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            Ok(Datum::Date((date - epoch).num_days() as i32))
        }
        (SqlValue::Boolean(b), PaimonDataType::Boolean(_)) if !negate => Ok(Datum::Bool(*b)),
        _ if negate => Err(DataFusionError::Plan(format!(
            "Cannot negate value for type {data_type:?}"
        ))),
        _ => Err(DataFusionError::Plan(format!(
            "Cannot convert {value} to {data_type:?}"
        ))),
    }
}

/// Evaluates a partition value the way INSERT evaluates a value for the column: planned with
/// the session's SQL semantics, such as its time zone, and cast to the column's Arrow type.
/// The written column and the partition predicate then hold the same value.
fn eval_partition_value(
    expr: &SqlExpr,
    data_type: &PaimonDataType,
    state: &SessionState,
) -> DFResult<Datum> {
    let invalid = || {
        DataFusionError::Plan(format!(
            "Invalid partition value {expr} for type {data_type:?}"
        ))
    };
    let arrow_type = paimon::arrow::paimon_type_to_arrow(data_type).map_err(to_datafusion_error)?;
    let schema = DFSchema::empty();
    let value = state.create_logical_expr_from_sql_expr(
        ExprWithAlias {
            expr: expr.clone(),
            alias: None,
        },
        &schema,
    )?;
    let value = datafusion::logical_expr::cast(value, arrow_type);
    let batch = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    let scalar = match state
        .create_physical_expr(value, &schema)?
        .evaluate(&batch)
        .map_err(|e| DataFusionError::Plan(format!("{}: {e}", invalid())))?
    {
        ColumnarValue::Scalar(scalar) => scalar,
        ColumnarValue::Array(array) => ScalarValue::try_from_array(&array, 0)?,
    };
    crate::filter_pushdown::scalar_to_datum(&scalar, data_type).ok_or_else(invalid)
}

fn parse_number_datum(n: &str, data_type: &PaimonDataType, negate: bool) -> DFResult<Datum> {
    let s: String = if negate {
        format!("-{n}")
    } else {
        n.to_string()
    };
    match data_type {
        PaimonDataType::TinyInt(_) => {
            Ok(Datum::TinyInt(s.parse::<i8>().map_err(|e| {
                DataFusionError::Plan(format!("Invalid TINYINT: {e}"))
            })?))
        }
        PaimonDataType::SmallInt(_) => {
            Ok(Datum::SmallInt(s.parse::<i16>().map_err(|e| {
                DataFusionError::Plan(format!("Invalid SMALLINT: {e}"))
            })?))
        }
        PaimonDataType::Int(_) => {
            Ok(Datum::Int(s.parse::<i32>().map_err(|e| {
                DataFusionError::Plan(format!("Invalid INT: {e}"))
            })?))
        }
        PaimonDataType::BigInt(_) => {
            Ok(Datum::Long(s.parse::<i64>().map_err(|e| {
                DataFusionError::Plan(format!("Invalid BIGINT: {e}"))
            })?))
        }
        PaimonDataType::Float(_) => {
            Ok(Datum::Float(s.parse::<f32>().map_err(|e| {
                DataFusionError::Plan(format!("Invalid FLOAT: {e}"))
            })?))
        }
        PaimonDataType::Double(_) => {
            Ok(Datum::Double(s.parse::<f64>().map_err(|e| {
                DataFusionError::Plan(format!("Invalid DOUBLE: {e}"))
            })?))
        }
        _ => Err(DataFusionError::Plan(format!(
            "Cannot convert {n} to {data_type:?}"
        ))),
    }
}

/// Append static partition columns to a RecordBatch.
fn append_partition_columns(
    batch: &RecordBatch,
    partitions: &HashMap<String, Option<Datum>>,
    expected_source_cols: usize,
    all_fields: &[PaimonDataField],
) -> DFResult<RecordBatch> {
    let num_rows = batch.num_rows();

    let mut fields = Vec::with_capacity(all_fields.len());
    let mut columns = Vec::with_capacity(all_fields.len());

    let mut source_col_idx = 0;
    for field in all_fields {
        let name = field.name().to_string();
        let target = paimon::arrow::paimon_type_to_arrow_field(&name, field.data_type())
            .map_err(to_datafusion_error)?
            .with_nullable(true);
        if let Some(datum_opt) = partitions.get(&name) {
            let array = datum_to_constant_array(datum_opt, field.data_type(), num_rows)?;
            columns.push(array);
        } else {
            if source_col_idx >= batch.num_columns() {
                return Err(DataFusionError::Plan(format!(
                    "Source query has fewer columns than expected non-partition columns. \
                     Expected column '{name}' at position {source_col_idx}"
                )));
            }
            let col = batch.column(source_col_idx).clone();
            let target_type = target.data_type();
            let col = if col.data_type() != target_type {
                // A value that does not fit the column is an error, not NULL.
                let options = CastOptions {
                    safe: false,
                    ..Default::default()
                };
                cast_with_options(&col, target_type, &options).map_err(|e| {
                    DataFusionError::Plan(format!(
                        "Cannot cast column '{name}' from {:?} to {:?}: {e}",
                        col.data_type(),
                        target_type
                    ))
                })?
            } else {
                col
            };
            columns.push(col);
            source_col_idx += 1;
        }
        fields.push(target);
    }

    if source_col_idx != batch.num_columns() || source_col_idx != expected_source_cols {
        return Err(DataFusionError::Plan(format!(
            "Source query has {} columns, but expected {} non-partition columns",
            batch.num_columns(),
            expected_source_cols
        )));
    }

    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, columns)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

/// Create a constant Arrow array from a Datum value.
/// Only variants produced by `sql_expr_to_datum` are supported here.
fn datum_to_constant_array(
    datum: &Option<Datum>,
    data_type: &PaimonDataType,
    num_rows: usize,
) -> DFResult<ArrayRef> {
    match datum {
        None => {
            let arrow_type =
                paimon::arrow::paimon_type_to_arrow(data_type).map_err(to_datafusion_error)?;
            Ok(new_null_array(&arrow_type, num_rows))
        }
        Some(d) => match d {
            Datum::Bool(v) => Ok(Arc::new(BooleanArray::from(vec![*v; num_rows]))),
            Datum::TinyInt(v) => Ok(Arc::new(Int8Array::from(vec![*v; num_rows]))),
            Datum::SmallInt(v) => Ok(Arc::new(Int16Array::from(vec![*v; num_rows]))),
            Datum::Int(v) => Ok(Arc::new(Int32Array::from(vec![*v; num_rows]))),
            Datum::Long(v) => Ok(Arc::new(Int64Array::from(vec![*v; num_rows]))),
            Datum::Float(v) => Ok(Arc::new(Float32Array::from(vec![*v; num_rows]))),
            Datum::Double(v) => Ok(Arc::new(Float64Array::from(vec![*v; num_rows]))),
            Datum::String(v) => Ok(Arc::new(StringArray::from(vec![v.as_str(); num_rows]))),
            Datum::Date(v) => Ok(Arc::new(Date32Array::from(vec![*v; num_rows]))),
            Datum::Timestamp { .. }
            | Datum::LocalZonedTimestamp { .. }
            | Datum::Decimal { .. }
            | Datum::Decimal256 { .. } => {
                let arrow_type =
                    paimon::arrow::paimon_type_to_arrow(data_type).map_err(to_datafusion_error)?;
                crate::physical_plan::scan::datum_to_scalar(d.clone(), &arrow_type)
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Unsupported datum type for partition column: {d}"
                        ))
                    })?
                    .to_array_of_size(num_rows)
            }
            Datum::Time(_) | Datum::Bytes(_) | Datum::Variant { .. } => Err(DataFusionError::Plan(
                format!("Unsupported datum type for partition column: {d}"),
            )),
        },
    }
}

/// Aliases the temporary time-travel tables to the original table names, so that columns
/// can still be qualified: `SELECT t.id FROM t VERSION AS OF 1`.
struct TimeTravelAliases {
    /// Temporary table name to the last part of the original name
    names: HashMap<String, Ident>,
    changed: bool,
}

impl TimeTravelAliases {
    /// The name that qualifies the columns of a relation in FROM.
    fn relation_name(&self, relation: &TableFactor) -> Option<String> {
        let name = match (relation_alias(relation), relation) {
            (Some(alias), _) => &alias.name,
            (None, TableFactor::Table { name, .. }) => {
                let name = name.0.last()?.as_ident()?;
                self.names.get(&name.value).unwrap_or(name)
            }
            _ => return None,
        };
        Some(match name.quote_style {
            Some(_) => name.value.clone(),
            None => name.value.to_lowercase(),
        })
    }

    /// Adds the aliases to the relations of one scope: a FROM clause, or a nested join that
    /// has an alias itself.
    fn alias_scope(&mut self, tables: &mut [TableWithJoins]) {
        let mut counts: HashMap<String, usize> = HashMap::new();
        for_each_relation(tables, &mut |relation| {
            if let Some(name) = self.relation_name(relation) {
                *counts.entry(name).or_default() += 1;
            }
        });
        for_each_relation(tables, &mut |relation| {
            if let TableFactor::NestedJoin {
                table_with_joins, ..
            } = relation
            {
                self.alias_scope(std::slice::from_mut(table_with_joins));
                return;
            }
            // Two snapshots of one table can be joined without aliases, so leave them apart.
            if self
                .relation_name(relation)
                .is_none_or(|name| counts[&name] > 1)
            {
                return;
            }
            if let TableFactor::Table {
                name,
                alias: alias @ None,
                ..
            } = relation
            {
                let temp_name = name.0.last().and_then(|part| part.as_ident());
                if let Some(original) = temp_name.and_then(|name| self.names.get(&name.value)) {
                    *alias = Some(TableAlias {
                        explicit: true,
                        name: original.clone(),
                        columns: vec![],
                        at: None,
                    });
                    self.changed = true;
                }
            }
        });
    }
}

fn relation_alias(relation: &TableFactor) -> Option<&TableAlias> {
    match relation {
        TableFactor::Table { alias, .. }
        | TableFactor::Derived { alias, .. }
        | TableFactor::TableFunction { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::UNNEST { alias, .. }
        | TableFactor::JsonTable { alias, .. }
        | TableFactor::OpenJsonTable { alias, .. }
        | TableFactor::NestedJoin { alias, .. }
        | TableFactor::Pivot { alias, .. }
        | TableFactor::Unpivot { alias, .. }
        | TableFactor::MatchRecognize { alias, .. }
        | TableFactor::XmlTable { alias, .. }
        | TableFactor::SemanticView { alias, .. } => alias.as_ref(),
    }
}

/// Calls `f` for the relations of a scope. A nested join with an alias is one relation, because
/// only this alias is visible outside of it.
fn for_each_relation(tables: &mut [TableWithJoins], f: &mut impl FnMut(&mut TableFactor)) {
    for table in tables {
        let joined = table.joins.iter_mut().map(|join| &mut join.relation);
        for relation in std::iter::once(&mut table.relation).chain(joined) {
            if let TableFactor::NestedJoin {
                table_with_joins,
                alias: None,
            } = relation
            {
                for_each_relation(std::slice::from_mut(table_with_joins), f);
            } else {
                f(relation);
            }
        }
    }
}

impl VisitorMut for TimeTravelAliases {
    type Break = ();

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        self.alias_scope(&mut select.from);
        ControlFlow::Continue(())
    }
}

struct VersionAsOfInfo {
    table_name: String,
    /// Last part of `table_name`
    name: Ident,
    version: String,
    /// Byte range (start, end) covering "table_name VERSION AS OF n"
    clause_range: (usize, usize),
}

struct TimestampAsOfInfo {
    table_name: String,
    /// Last part of `table_name`
    name: Ident,
    timestamp: String,
    /// Byte range (start, end) covering "table_name TIMESTAMP AS OF 'ts'"
    clause_range: (usize, usize),
}

/// A parsed `VERSION AS OF` or `TIMESTAMP AS OF` selector.
enum TimeTravelClause {
    Version(String),
    TimestampMillis(i64),
}

/// Check for a time-travel keyword outside quoted strings, identifiers, and comments.
fn contains_time_travel_keyword(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    while i < len {
        match bytes[i] {
            quote @ (b'\'' | b'"' | b'`') => {
                // Skip a quoted string or identifier, including doubled quotes.
                i += 1;
                while i < len {
                    if bytes[i] == quote {
                        i += 1;
                        if i < len && bytes[i] == quote {
                            i += 1; // escaped quote
                        } else {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
                // Skip line comment
                i += 2;
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
                // Skip block comment
                i += 2;
                while i + 1 < len {
                    if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        i += 2;
                        break;
                    }
                    i += 1;
                }
            }
            _ => {
                // Check for keywords
                if i + 14 <= len && bytes[i..i + 14].eq_ignore_ascii_case(b"version as of ") {
                    return true;
                }
                if i + 16 <= len && bytes[i..i + 16].eq_ignore_ascii_case(b"timestamp as of ") {
                    return true;
                }
                i += 1;
            }
        }
    }
    false
}

/// Extract **all** `VERSION AS OF <n>` or `VERSION AS OF '<tag>'` clauses from a
/// SQL string, skipping quoted strings, identifiers, and comments.
fn extract_all_version_as_of(sql: &str) -> Vec<VersionAsOfInfo> {
    extract_all_as_of(sql, Keyword::VERSION, |value| match value {
        Token::SingleQuotedString(tag) => Some(tag.clone()),
        Token::Number(n, false) if n.bytes().all(|c| c.is_ascii_digit()) => Some(n.clone()),
        _ => None,
    })
    .into_iter()
    .map(|clause| VersionAsOfInfo {
        table_name: clause.table_name,
        name: clause.name,
        version: clause.value,
        clause_range: clause.range,
    })
    .collect()
}

/// Extract **all** `TIMESTAMP AS OF '<timestamp>'` clauses from a SQL string,
/// skipping quoted strings, identifiers, and comments.
fn extract_all_timestamp_as_of(sql: &str) -> Vec<TimestampAsOfInfo> {
    extract_all_as_of(sql, Keyword::TIMESTAMP, |value| match value {
        Token::SingleQuotedString(timestamp) => Some(timestamp.clone()),
        _ => None,
    })
    .into_iter()
    .map(|clause| TimestampAsOfInfo {
        table_name: clause.table_name,
        name: clause.name,
        timestamp: clause.value,
        clause_range: clause.range,
    })
    .collect()
}

struct AsOfClause {
    table_name: String,
    name: Ident,
    value: String,
    /// Byte range (start, end) from the table name to the value
    range: (usize, usize),
}

/// Extract all `<table> [FOR] <kind> AS OF <value>` clauses whose value is
/// accepted by `parse_value`.
fn extract_all_as_of(
    sql: &str,
    kind: Keyword,
    parse_value: impl Fn(&Token) -> Option<String>,
) -> Vec<AsOfClause> {
    use datafusion::sql::sqlparser::tokenizer::Location;

    let Ok(mut tokens) = Tokenizer::new(&GenericDialect, sql).tokenize_with_location() else {
        return Vec::new();
    };
    // Comments are whitespace, including between components of a qualified name.
    tokens.retain(|t| !matches!(t.token, Token::Whitespace(_)));
    let keyword = |i: usize, k| matches!(&tokens[i].token, Token::Word(w) if w.keyword == k);

    // Token locations count characters. Walk the original SQL once, in clause
    // order, so the replacement ranges are byte offsets and keep exact quoting.
    let mut location = Location::new(1, 1);
    let mut chars = sql.chars();
    let mut offset = |target: Location| {
        while location < target {
            match chars.next() {
                Some('\n') => location = Location::new(location.line + 1, 1),
                Some(_) => location.column += 1,
                None => break,
            }
        }
        sql.len() - chars.as_str().len()
    };

    let mut results = Vec::new();
    for i in 1..tokens.len().saturating_sub(3) {
        if !keyword(i, kind) || !keyword(i + 1, Keyword::AS) || !keyword(i + 2, Keyword::OF) {
            continue;
        }
        let value_token = &tokens[i + 3];
        let Some(value) = parse_value(&value_token.token) else {
            continue;
        };

        // FOR can itself be a table name, e.g. FROM for or JOIN db.for.
        let mut last = i - 1;
        if keyword(last, Keyword::FOR) && last > 0 {
            let prev = last - 1;
            let qualified = prev > 0 && tokens[prev - 1].token == Token::Period;
            if matches!(tokens[prev].token, Token::Word(_))
                && (qualified || !(keyword(prev, Keyword::FROM) || keyword(prev, Keyword::JOIN)))
            {
                last = prev;
            }
        }
        let Token::Word(word) = &tokens[last].token else {
            continue;
        };
        let name = word.clone().into_ident(tokens[last].span);
        let mut first = last;
        while first >= 2
            && tokens[first - 1].token == Token::Period
            && matches!(tokens[first - 2].token, Token::Word(_))
        {
            first -= 2;
        }
        let start = offset(tokens[first].span.start);
        let end = offset(tokens[last].span.end);
        results.push(AsOfClause {
            table_name: sql[start..end].to_string(),
            name,
            value,
            range: (start, offset(value_token.span.end)),
        });
    }
    results
}

/// Return an empty DataFrame with a single "result" column containing "OK".
pub(crate) fn ok_result(ctx: &SessionContext) -> DFResult<DataFrame> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "result",
        ArrowDataType::Utf8,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec!["OK"]))],
    )?;
    let df = ctx.read_batch(batch)?;
    Ok(df)
}

/// Registers the built-in table-valued functions against `catalog` so they can
/// be used in SQL without any extra setup call. Called for every catalog
/// registered on the context; add new built-in table functions here.
fn register_table_functions(
    ctx: &SessionContext,
    catalog: &Arc<dyn Catalog>,
    default_database: &str,
    dynamic_options: DynamicOptions,
) {
    crate::blob_view::register_blob_view(ctx, Arc::clone(catalog), default_database);
    crate::vector_search::register_vector_search_with_dynamic_options(
        ctx,
        Arc::clone(catalog),
        default_database,
        dynamic_options.clone(),
    );
    crate::full_text_search::register_full_text_search_with_dynamic_options(
        ctx,
        Arc::clone(catalog),
        default_database,
        dynamic_options.clone(),
    );
    crate::hybrid_search::register_hybrid_search_with_dynamic_options(
        ctx,
        Arc::clone(catalog),
        default_database,
        dynamic_options,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use datafusion::arrow::array::StringViewArray;
    use datafusion::common::ScalarValue;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use paimon::catalog::Database;
    use paimon::spec::{
        DataField as PaimonDataField, DataType as PaimonDataType, IntType, Schema as PaimonSchema,
    };

    #[test]
    fn test_sql_context_sql_future_is_send() {
        fn assert_send(_: impl Send) {}
        let ctx = SQLContext::new();
        assert_send(ctx.sql("DROP FUNCTION db.fn"));
        assert_send(ctx.sql_with_options("DROP FUNCTION db.fn", SQLOptions::new()));
    }

    #[test]
    fn test_sql_context_builder_uses_custom_runtime_env() {
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(1024)))
            .build_arc()
            .unwrap();

        let ctx = SQLContext::builder()
            .with_runtime_env(Arc::clone(&runtime_env))
            .build();

        assert!(Arc::ptr_eq(&runtime_env, &ctx.ctx().runtime_env()));
        assert_eq!("fair", ctx.ctx().runtime_env().memory_pool.name());
    }

    // ==================== Mock Catalog ====================

    #[allow(clippy::enum_variant_names)]
    #[derive(Debug)]
    enum CatalogCall {
        CreateTable {
            identifier: Identifier,
            schema: PaimonSchema,
            ignore_if_exists: bool,
        },
        AlterTable {
            identifier: Identifier,
            changes: Vec<SchemaChange>,
            ignore_if_not_exists: bool,
        },
        RenameTable {
            from: Identifier,
            to: Identifier,
            ignore_if_not_exists: bool,
        },
    }

    struct MockCatalog {
        calls: Mutex<Vec<CatalogCall>>,
        existing_table: Mutex<Option<Table>>,
        functions: Mutex<HashMap<Identifier, paimon::catalog::Function>>,
        denied_functions: Mutex<std::collections::HashSet<String>>,
        function_lookups: Mutex<Vec<Identifier>>,
        view_lookups: Mutex<Vec<Identifier>>,
        max_view_lookups: usize,
        views: Mutex<HashMap<Identifier, paimon::catalog::View>>,
        drop_view_supported: bool,
    }

    impl MockCatalog {
        fn new() -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                existing_table: Mutex::new(None),
                functions: Mutex::new(HashMap::new()),
                denied_functions: Mutex::new(Default::default()),
                function_lookups: Mutex::new(Vec::new()),
                view_lookups: Mutex::new(Vec::new()),
                max_view_lookups: usize::MAX,
                views: Mutex::new(HashMap::new()),
                drop_view_supported: true,
            }
        }

        fn without_drop_view_support() -> Self {
            Self {
                drop_view_supported: false,
                ..Self::new()
            }
        }

        fn take_calls(&self) -> Vec<CatalogCall> {
            std::mem::take(&mut *self.calls.lock().unwrap())
        }

        fn add_function(&self, function: paimon::catalog::Function) {
            self.functions
                .lock()
                .unwrap()
                .insert(function.identifier().clone(), function);
        }

        fn add_view(&self, view: paimon::catalog::View) {
            self.views
                .lock()
                .unwrap()
                .insert(view.identifier().clone(), view);
        }
    }

    #[async_trait]
    impl Catalog for MockCatalog {
        async fn list_databases(&self) -> paimon::Result<Vec<String>> {
            Ok(self
                .views
                .lock()
                .unwrap()
                .keys()
                .map(|id| id.database().to_string())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect())
        }
        async fn create_database(
            &self,
            _name: &str,
            _ignore_if_exists: bool,
            _properties: HashMap<String, String>,
        ) -> paimon::Result<()> {
            Ok(())
        }
        async fn get_database(&self, _name: &str) -> paimon::Result<Database> {
            Ok(Database::new(_name.to_string(), HashMap::new(), None))
        }
        async fn drop_database(
            &self,
            _name: &str,
            _ignore_if_not_exists: bool,
            _cascade: bool,
        ) -> paimon::Result<()> {
            Ok(())
        }
        async fn get_table(&self, _identifier: &Identifier) -> paimon::Result<Table> {
            if let Some(table) = self.existing_table.lock().unwrap().clone() {
                return Ok(table);
            }
            Err(paimon::Error::TableNotExist {
                full_name: _identifier.to_string(),
            })
        }
        async fn list_tables(&self, _database_name: &str) -> paimon::Result<Vec<String>> {
            Ok(vec![])
        }
        async fn create_table(
            &self,
            identifier: &Identifier,
            creation: PaimonSchema,
            ignore_if_exists: bool,
        ) -> paimon::Result<()> {
            self.calls.lock().unwrap().push(CatalogCall::CreateTable {
                identifier: identifier.clone(),
                schema: creation,
                ignore_if_exists,
            });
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
            from: &Identifier,
            to: &Identifier,
            ignore_if_not_exists: bool,
        ) -> paimon::Result<()> {
            self.calls.lock().unwrap().push(CatalogCall::RenameTable {
                from: from.clone(),
                to: to.clone(),
                ignore_if_not_exists,
            });
            Ok(())
        }
        async fn alter_table(
            &self,
            identifier: &Identifier,
            changes: Vec<SchemaChange>,
            ignore_if_not_exists: bool,
        ) -> paimon::Result<()> {
            self.calls.lock().unwrap().push(CatalogCall::AlterTable {
                identifier: identifier.clone(),
                changes,
                ignore_if_not_exists,
            });
            Ok(())
        }

        async fn list_functions(&self, database_name: &str) -> paimon::Result<Vec<String>> {
            Ok(self
                .functions
                .lock()
                .unwrap()
                .keys()
                .filter(|identifier| identifier.database() == database_name)
                .map(|identifier| identifier.object().to_string())
                .collect())
        }

        async fn create_function(
            &self,
            function: &paimon::catalog::Function,
            ignore_if_exists: bool,
        ) -> paimon::Result<()> {
            let mut functions = self.functions.lock().unwrap();
            if functions.contains_key(function.identifier()) {
                if ignore_if_exists {
                    return Ok(());
                }
                return Err(paimon::Error::FunctionAlreadyExist {
                    full_name: function.full_name(),
                });
            }
            functions.insert(function.identifier().clone(), function.clone());
            Ok(())
        }

        async fn drop_function(
            &self,
            identifier: &Identifier,
            ignore_if_not_exists: bool,
        ) -> paimon::Result<()> {
            if self.functions.lock().unwrap().remove(identifier).is_some() || ignore_if_not_exists {
                Ok(())
            } else {
                Err(paimon::Error::FunctionNotExist {
                    full_name: identifier.full_name(),
                })
            }
        }

        async fn get_function(
            &self,
            identifier: &Identifier,
        ) -> paimon::Result<paimon::catalog::Function> {
            self.function_lookups
                .lock()
                .unwrap()
                .push(identifier.clone());
            if self
                .denied_functions
                .lock()
                .unwrap()
                .contains(identifier.object())
            {
                return Err(paimon::Error::UnexpectedError {
                    message: format!(
                        "Forbidden: cannot access function {}",
                        identifier.full_name()
                    ),
                    source: None,
                });
            }
            self.functions
                .lock()
                .unwrap()
                .get(identifier)
                .cloned()
                .ok_or_else(|| paimon::Error::FunctionNotExist {
                    full_name: identifier.full_name(),
                })
        }

        async fn list_views(&self, database_name: &str) -> paimon::Result<Vec<String>> {
            Ok(self
                .views
                .lock()
                .unwrap()
                .keys()
                .filter(|identifier| identifier.database() == database_name)
                .map(|identifier| identifier.object().to_string())
                .collect())
        }

        async fn get_view(&self, identifier: &Identifier) -> paimon::Result<paimon::catalog::View> {
            let mut lookups = self.view_lookups.lock().unwrap();
            lookups.push(identifier.clone());
            if lookups.len() > self.max_view_lookups {
                return Err(paimon::Error::UnexpectedError {
                    message: "view lookup recursion guard".into(),
                    source: None,
                });
            }
            drop(lookups);
            self.views
                .lock()
                .unwrap()
                .get(identifier)
                .cloned()
                .ok_or_else(|| paimon::Error::ViewNotExist {
                    full_name: identifier.full_name(),
                })
        }

        async fn create_view(
            &self,
            identifier: &Identifier,
            schema: paimon::catalog::ViewSchema,
            ignore_if_exists: bool,
        ) -> paimon::Result<()> {
            let mut views = self.views.lock().unwrap();
            if views.contains_key(identifier) {
                if ignore_if_exists {
                    return Ok(());
                }
                return Err(paimon::Error::ViewAlreadyExist {
                    full_name: identifier.full_name(),
                });
            }
            views.insert(
                identifier.clone(),
                paimon::catalog::View::new(identifier.clone(), schema),
            );
            Ok(())
        }

        async fn drop_view(
            &self,
            identifier: &Identifier,
            ignore_if_not_exists: bool,
        ) -> paimon::Result<()> {
            if !self.drop_view_supported {
                return Err(paimon::Error::Unsupported {
                    message: "Catalog does not support views".to_string(),
                });
            }
            if self.views.lock().unwrap().remove(identifier).is_some() || ignore_if_not_exists {
                Ok(())
            } else {
                Err(paimon::Error::ViewNotExist {
                    full_name: identifier.full_name(),
                })
            }
        }
    }

    async fn make_sql_context(catalog: Arc<MockCatalog>) -> SQLContext {
        let mut ctx = SQLContext::new();
        ctx.register_catalog("paimon", catalog).await.unwrap();
        ctx
    }

    fn add_unary_sql_function(
        catalog: &MockCatalog,
        name: &str,
        definition: &str,
        deterministic: bool,
    ) {
        add_unary_sql_function_in_database(catalog, "default", name, definition, deterministic);
    }

    fn add_unary_sql_function_in_database(
        catalog: &MockCatalog,
        database: &str,
        name: &str,
        definition: &str,
        deterministic: bool,
    ) {
        let input_params: Vec<PaimonDataField> = serde_json::from_value(serde_json::json!([
            {"id": 0, "name": "x", "type": "BIGINT"}
        ]))
        .unwrap();
        let return_params: Vec<PaimonDataField> = serde_json::from_value(serde_json::json!([
            {"id": 0, "name": "result", "type": "BIGINT"}
        ]))
        .unwrap();
        catalog.add_function(paimon::catalog::Function::new(
            Identifier::new(database, name),
            Some(input_params),
            Some(return_params),
            deterministic,
            HashMap::from([(
                "datafusion".to_string(),
                paimon::catalog::FunctionDefinition::Sql {
                    definition: definition.to_string(),
                },
            )]),
            None,
            HashMap::new(),
        ));
    }

    fn add_plus_one_function(catalog: &MockCatalog) {
        add_unary_sql_function(catalog, "plus_one", "x + 1", true);
    }

    fn add_constant_view(catalog: &MockCatalog) {
        let schema = serde_json::from_value(serde_json::json!({
            "fields": [
                {"id": 0, "name": "answer", "type": "BIGINT"}
            ],
            "query": "SELECT CAST(0 AS BIGINT) AS answer",
            "dialects": {
                "datafusion": "SELECT CAST(42 AS INT) AS source_answer"
            },
            "comment": null,
            "options": {}
        }))
        .unwrap();
        catalog.add_view(paimon::catalog::View::new(
            Identifier::new("default", "answer_view"),
            schema,
        ));
    }

    fn add_bigint_view(catalog: &MockCatalog, database: &str, name: &str, query: &str) {
        let schema = serde_json::from_value(serde_json::json!({
            "fields": [
                {"id": 0, "name": "answer", "type": "BIGINT"}
            ],
            "query": query,
            "dialects": {},
            "comment": null,
            "options": {}
        }))
        .unwrap();
        catalog.add_view(paimon::catalog::View::new(
            Identifier::new(database, name),
            schema,
        ));
    }

    #[tokio::test]
    async fn vector_sql_types_in_persistent_functions_and_views() {
        use datafusion::arrow::array::{FixedSizeListArray, Float32Array};

        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog.clone()).await;
        ctx.sql(
            "CREATE FUNCTION vector_identity(x VECTOR<FLOAT, 2>) \
             RETURNS VECTOR<FLOAT, 2> RETURN CAST(x AS VECTOR<FLOAT, 2>)",
        )
        .await
        .unwrap();
        let function = catalog
            .get_function(&Identifier::new("default", "vector_identity"))
            .await
            .unwrap();
        let expected = PaimonDataType::Vector(
            paimon::spec::VectorType::new(2, PaimonDataType::Float(FloatType::new())).unwrap(),
        );
        assert_eq!(function.input_params().unwrap()[0].data_type(), &expected);
        assert_eq!(function.return_params().unwrap()[0].data_type(), &expected);
        ctx.sql(
            "CREATE VIEW vector_view AS SELECT \
             vector_identity(CAST([1, 2] AS VECTOR<FLOAT, 2>)) AS embedding",
        )
        .await
        .unwrap();
        let batches = ctx
            .sql("SELECT embedding FROM vector_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let vectors = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        let value = vectors.value(0);
        assert_eq!(
            value
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .values(),
            &[1.0, 2.0]
        );

        for (name, sql_type) in [
            ("vector_map_identity", "MAP(STRING, VECTOR<FLOAT, 2>)"),
            ("vector_array_identity", "ARRAY<VECTOR<FLOAT, 2>>"),
            ("vector_struct_identity", "STRUCT<v VECTOR<FLOAT, 2>>"),
        ] {
            ctx.sql(&format!(
                "CREATE FUNCTION {name}(x {sql_type}) RETURNS {sql_type} RETURN x"
            ))
            .await
            .unwrap();
            let batches = ctx
                .sql(&format!("SELECT {name}(CAST(NULL AS {sql_type})) AS v"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let function = catalog
                .get_function(&Identifier::new("default", name))
                .await
                .unwrap();
            let actual =
                paimon::arrow::arrow_to_paimon_type(batches[0].column(0).data_type(), true)
                    .unwrap();
            assert_eq!(&actual, function.return_params().unwrap()[0].data_type());
            assert!(batches[0].column(0).is_null(0));
        }
    }

    #[tokio::test]
    async fn from_unixtime_resolves_the_zone_after_catalog_function_expansion() {
        use datafusion::common::ScalarValue;

        let ctx = make_sql_context(Arc::new(MockCatalog::new())).await;
        ctx.sql(
            "CREATE FUNCTION zone_for_unixtime() RETURNS STRING \
             LANGUAGE SQL IMMUTABLE RETURN 'UTC'",
        )
        .await
        .unwrap();
        ctx.sql(
            "CREATE TEMP VIEW zone_view AS
             SELECT explode([1,2]) AS n, from_unixtime(1, zone_for_unixtime()) AS ts",
        )
        .await
        .unwrap();
        for (sql, expected_rows) in [
            ("SELECT from_unixtime(1, zone_for_unixtime()) AS ts", 1),
            ("SELECT ts FROM zone_view ORDER BY n", 2),
        ] {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            assert_eq!(
                batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                expected_rows
            );
            for batch in batches {
                for row in 0..batch.num_rows() {
                    assert_eq!(
                        ScalarValue::try_from_array(batch.column(0), row).unwrap(),
                        ScalarValue::TimestampSecond(Some(1), Some("UTC".into()))
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn spark_functions_resolve_locally_in_persistent_functions_and_views() {
        use datafusion::common::ScalarValue;
        let catalog = Arc::new(MockCatalog::new());
        catalog.denied_functions.lock().unwrap().extend([
            "pmod".to_string(),
            "try_sum".to_string(),
            "collect_set".to_string(),
        ]);
        let ctx = make_sql_context(catalog.clone()).await;
        ctx.sql("CREATE FUNCTION spark_adjust(x BIGINT) RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN x + pmod(x,3)").await.unwrap();
        let function = catalog
            .get_function(&Identifier::new("default", "spark_adjust"))
            .await
            .unwrap();
        assert!(function
            .definition("datafusion")
            .unwrap()
            .sql()
            .unwrap()
            .contains("pmod"));
        ctx.sql("CREATE VIEW spark_total AS SELECT try_sum(spark_adjust(v)) AS answer FROM (VALUES (1),(2),(2)) t(v)").await.unwrap();
        let view = catalog
            .get_view(&Identifier::new("default", "spark_total"))
            .await
            .unwrap();
        assert!(view.query_for("datafusion").contains("try_sum"));
        assert!(view.query_for("datafusion").contains("spark_adjust"));
        let batches = ctx
            .sql("SELECT answer FROM spark_total")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            ScalarValue::Int64(Some(10))
        );
        let batches = ctx
            .sql("SELECT array_length(collect_set(v)) FROM (VALUES (1),(1),(2)) t(v)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            ScalarValue::UInt64(Some(2))
        );
    }

    #[tokio::test]
    async fn aggregate_compatibility_preserves_persistent_function_and_view_sql() {
        let catalog = Arc::new(MockCatalog::new());
        catalog.denied_functions.lock().unwrap().extend([
            "max_by".to_string(),
            "count_if".to_string(),
            "collect_list".to_string(),
        ]);
        let ctx = make_sql_context(catalog.clone()).await;
        ctx.sql("CREATE FUNCTION choose_value(x BIGINT) RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN x + date_diff(DATE '2026-11-02',DATE '2026-11-01')").await.unwrap();
        let function = catalog
            .get_function(&Identifier::new("default", "choose_value"))
            .await
            .unwrap();
        let definition = function.definition("datafusion").unwrap().sql().unwrap();
        assert!(definition.contains("date_diff"), "{definition}");
        assert!(!definition.contains("first_value"), "{definition}");
        ctx.sql("CREATE VIEW chosen AS SELECT max_by(choose_value(v),100) AS answer FROM (VALUES (7),(7)) t(v)").await.unwrap();
        let view = catalog
            .get_view(&Identifier::new("default", "chosen"))
            .await
            .unwrap();
        assert!(view.query_for("datafusion").contains("choose_value"));
        assert!(view.query_for("datafusion").contains("max_by"));
        assert!(!view.query_for("datafusion").contains("first_value"));
        let batches = ctx
            .sql("SELECT answer FROM chosen")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            datafusion::common::ScalarValue::try_from_array(batches[0].column(0), 0)
                .unwrap()
                .to_string(),
            "8"
        );
        let error = ctx
            .sql("CREATE FUNCTION invalid_aggregate(x BIGINT) RETURNS BIGINT RETURN max_by(x,100)")
            .await
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("body must be a scalar expression"));
    }

    #[tokio::test]
    async fn binary_cast_preserves_persistent_view_sql() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog.clone()).await;
        ctx.sql("CREATE VIEW bounded_view AS SELECT CAST('ab' AS BINARY(4)) AS bytes")
            .await
            .unwrap();
        let view = catalog
            .get_view(&Identifier::new("default", "bounded_view"))
            .await
            .unwrap();
        assert!(view.query_for("spark").contains("BINARY(4)"));
        assert!(!view.query_for("spark").contains("__paimon"));
        let rows = ctx
            .sql("SELECT to_base64(bytes) = 'YWIAAA==' FROM bounded_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            ScalarValue::try_from_array(rows[0].column(0), 0).unwrap(),
            ScalarValue::Boolean(Some(true))
        );
    }

    async fn shown_view_definition(ctx: &SQLContext, name: &str) -> String {
        let batches = ctx
            .sql(&format!("SHOW CREATE VIEW {name}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(
            batches[0]
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec!["table_catalog", "table_schema", "table_name", "definition"]
        );
        batches[0]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
            .to_string()
    }

    #[tokio::test]
    async fn geospatial_view_and_export_preserve_declared_type() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;
        ctx.sql(r#"CREATE VIEW geo_v AS SELECT with_metadata(decode('0101000000000000000000F03F0000000000000040', 'hex'), 'ARROW:extension:name', 'geoarrow.wkb', 'ARROW:extension:metadata', '{"crs":"EPSG:3857","edges":"karney"}') AS g, CAST(NULL AS ARRAY<GEOMETRY('map''s CRS, v2')>) AS gs"#)
            .await.unwrap();
        for _ in 0..2 {
            let df = ctx.sql("SELECT g, gs FROM geo_v").await.unwrap();
            assert_eq!(
                paimon::arrow::arrow_field_to_paimon_type(df.schema().field(0))
                    .unwrap()
                    .to_string(),
                "GEOGRAPHY(EPSG:3857, karney)"
            );
            assert_eq!(
                paimon::arrow::arrow_field_to_paimon_type(df.schema().field(1))
                    .unwrap()
                    .to_string(),
                "ARRAY<GEOMETRY('map''s CRS, v2')>"
            );
            assert_eq!(df.collect().await.unwrap()[0].num_rows(), 1);
            let ddl = shown_view_definition(&ctx, "geo_v").await;
            ctx.sql("DROP VIEW geo_v").await.unwrap();
            ctx.sql(&ddl).await.unwrap();
        }
    }

    #[tokio::test]
    async fn show_create_view_round_trips_column_names_and_quoted_identifiers() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;
        let name = "paimon.default.\"view.dot\"\"name\"";
        ctx.sql(&format!(
            "CREATE VIEW {name} (\"answer value\") AS SELECT 7 AS original"
        ))
        .await
        .unwrap();
        let definition = shown_view_definition(&ctx, name).await;
        assert!(
            definition.starts_with(
                "CREATE VIEW \"paimon\".\"default\".\"view.dot\"\"name\" (\"answer value\") AS "
            ),
            "{definition}"
        );
        assert!(
            definition.contains("arrow_cast(\"view_source\".\"answer value\", 'Int64')"),
            "{definition}"
        );
        assert!(definition.contains("SELECT 7 AS original"), "{definition}");
        ctx.sql(&format!("DROP VIEW {name}")).await.unwrap();
        ctx.sql(&definition).await.unwrap();
        let batches = ctx
            .sql(&format!("SELECT \"answer value\" FROM {name}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            datafusion::common::ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            datafusion::common::ScalarValue::Int64(Some(7))
        );
    }

    #[tokio::test]
    async fn show_create_view_normalizes_unquoted_names_and_preserves_quoted_case() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;
        ctx.sql("CREATE VIEW v AS SELECT 1 AS id").await.unwrap();
        for name in ["V", "DEFAULT.V", "PAIMON.DEFAULT.V"] {
            let definition = shown_view_definition(&ctx, name).await;
            assert!(
                definition.starts_with("CREATE VIEW \"paimon\".\"default\".\"v\" (\"id\") AS "),
                "{definition}"
            );
            assert!(definition.contains("SELECT 1 AS id"), "{definition}");
        }
        ctx.sql("CREATE VIEW \"V\" AS SELECT 2 AS id")
            .await
            .unwrap();
        let quoted = shown_view_definition(&ctx, "paimon.default.\"V\"").await;
        assert!(
            quoted.starts_with("CREATE VIEW \"paimon\".\"default\".\"V\" (\"id\") AS "),
            "{quoted}"
        );
        assert!(quoted.contains("SELECT 2 AS id"), "{quoted}");
        let unquoted = shown_view_definition(&ctx, "V").await;
        assert!(
            unquoted.starts_with("CREATE VIEW \"paimon\".\"default\".\"v\" (\"id\") AS "),
            "{unquoted}"
        );
        assert!(unquoted.contains("SELECT 1 AS id"), "{unquoted}");
    }

    #[tokio::test]
    async fn show_create_view_round_trip_preserves_authoritative_declared_type() {
        let catalog = Arc::new(MockCatalog::new());
        let fields = serde_json::from_value(serde_json::json!([
            {"id":0,"name":"answer","type":"INT"}
        ]))
        .unwrap();
        catalog.add_view(paimon::catalog::View::new(
            Identifier::new("default", "typed_view"),
            paimon::catalog::ViewSchema::new(
                fields,
                "SELECT CAST(42 AS BIGINT) AS original; -- stored query comment".into(),
                HashMap::new(),
                None,
                HashMap::new(),
            ),
        ));
        let ctx = make_sql_context(catalog).await;
        let before = ctx.sql("SELECT answer FROM typed_view").await.unwrap();
        let before_type = before.schema().field(0).data_type().clone();
        assert_eq!(before_type, ArrowDataType::Int32);
        let mut definition = shown_view_definition(&ctx, "typed_view").await;
        let canonical = parse_sql_statements(&definition).unwrap().0[0].to_string();
        for cycle in 0..4 {
            ctx.sql("DROP VIEW typed_view").await.unwrap();
            ctx.sql(&definition).await.unwrap();
            let recreated = ctx.sql("SELECT answer FROM typed_view").await.unwrap();
            assert_eq!(recreated.schema().field(0).data_type(), &before_type);
            let batches = recreated.collect().await.unwrap();
            assert_eq!(
                datafusion::common::ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
                datafusion::common::ScalarValue::Int32(Some(42))
            );
            definition = shown_view_definition(&ctx, "typed_view").await;
            assert_eq!(
                parse_sql_statements(&definition).unwrap().0[0].to_string(),
                canonical,
                "cycle {cycle}"
            );
        }
    }

    #[tokio::test]
    async fn show_create_view_preserves_earlier_casts_with_different_metadata_types() {
        let catalog = Arc::new(MockCatalog::new());
        let fields = serde_json::from_value(serde_json::json!([
            {"id":0,"name":"answer","type":"BIGINT"}
        ]))
        .unwrap();
        catalog.add_view(paimon::catalog::View::new(
            Identifier::new("default", "narrowed_view"),
            paimon::catalog::ViewSchema::new(fields,
                "SELECT arrow_cast(\"view_source\".\"answer\", 'Int32') AS \"answer\" FROM (SELECT 2147483648 AS answer) AS \"view_source\" (\"answer\")".into(),
                HashMap::new(), None, HashMap::new()),
        ));
        let ctx = make_sql_context(catalog).await;
        let definition = shown_view_definition(&ctx, "narrowed_view").await;
        assert!(definition.contains("'Int32'"), "{definition}");
        assert!(definition.contains("'Int64'"), "{definition}");
        ctx.sql("DROP VIEW narrowed_view").await.unwrap();
        ctx.sql(&definition).await.unwrap();
        let recreated = ctx.sql("SELECT answer FROM narrowed_view").await;
        let error = match recreated {
            Ok(frame) => frame.collect().await.unwrap_err(),
            Err(error) => error,
        };
        assert!(error.to_string().contains("2147483648"), "{error}");
    }

    #[tokio::test]
    async fn show_create_temporary_view_round_trip_preserves_creation_namespace() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;
        ctx.sql("CREATE TEMPORARY TABLE paimon.a.source AS SELECT 1 AS id")
            .await
            .unwrap();
        ctx.sql("CREATE TEMPORARY TABLE paimon.b.source AS SELECT 2 AS id")
            .await
            .unwrap();
        ctx.sql("USE paimon.a").await.unwrap();
        ctx.sql("CREATE TEMPORARY VIEW paimon.a.bound_view AS SELECT id FROM source")
            .await
            .unwrap();
        ctx.sql("USE paimon.b").await.unwrap();
        let original = ctx
            .sql("SELECT id FROM paimon.a.bound_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            datafusion::common::ScalarValue::try_from_array(original[0].column(0), 0).unwrap(),
            datafusion::common::ScalarValue::Int64(Some(1))
        );
        let definition = shown_view_definition(&ctx, "paimon.a.bound_view").await;
        ctx.sql("DROP TEMPORARY VIEW paimon.a.bound_view")
            .await
            .unwrap();
        ctx.sql(&definition).await.unwrap();
        let recreated = ctx
            .sql("SELECT id FROM paimon.a.bound_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            datafusion::common::ScalarValue::try_from_array(recreated[0].column(0), 0).unwrap(),
            datafusion::common::ScalarValue::Int64(Some(1))
        );
    }

    #[tokio::test]
    async fn regenerated_temporary_view_keeps_its_native_unnest_binding() {
        let ctx = make_sql_context(Arc::new(MockCatalog::new())).await;
        ctx.sql(
            "CREATE TEMPORARY VIEW paimon.default.bound_generators AS \
             SELECT explode([1,2]) AS item, src FROM \
             (SELECT unnest_outer(CAST([] AS BIGINT[])) AS src) AS source",
        )
        .await
        .unwrap();
        let definition = shown_view_definition(&ctx, "paimon.default.bound_generators").await;
        ctx.sql("DROP TEMPORARY VIEW paimon.default.bound_generators")
            .await
            .unwrap();
        ctx.sql(
            "CREATE FUNCTION paimon.other.unnest_outer(xs ARRAY<BIGINT>) RETURNS BIGINT RETURN 99",
        )
        .await
        .unwrap();
        ctx.sql("USE paimon.other").await.unwrap();
        ctx.sql(&definition).await.unwrap();
        let batches = ctx
            .sql("SELECT count(*), count(src) FROM paimon.default.bound_generators")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let counts = batches[0]
            .columns()
            .iter()
            .map(|column| ScalarValue::try_from_array(column, 0).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            counts,
            [ScalarValue::Int64(Some(2)), ScalarValue::Int64(Some(0))]
        );
    }

    #[tokio::test]
    async fn temporary_view_ddl_preserves_cte_shadowing_and_catalog_function_namespace() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function_in_database(&catalog, "a", "adjust", "x + 10", true);
        add_unary_sql_function_in_database(&catalog, "b", "adjust", "x + 100", true);
        let ctx = make_sql_context(catalog).await;
        ctx.sql("CREATE TEMPORARY TABLE paimon.a.source AS SELECT 1 AS id")
            .await
            .unwrap();
        ctx.sql("CREATE TEMPORARY TABLE paimon.b.source AS SELECT 2 AS id")
            .await
            .unwrap();
        ctx.sql("USE paimon.a").await.unwrap();
        ctx.sql("CREATE TEMPORARY VIEW paimon.a.bound_cte AS WITH source AS (SELECT adjust(id) AS id FROM source) SELECT id FROM source").await.unwrap();
        ctx.sql("USE paimon.b").await.unwrap();
        let definition = shown_view_definition(&ctx, "paimon.a.bound_cte").await;
        assert!(
            definition.contains("\"paimon\".\"a\".\"source\""),
            "{definition}"
        );
        assert!(
            definition.contains("\"paimon\".\"a\".\"adjust\""),
            "{definition}"
        );
        assert!(
            definition.ends_with("SELECT id FROM source"),
            "{definition}"
        );
        ctx.sql("DROP TEMPORARY VIEW paimon.a.bound_cte")
            .await
            .unwrap();
        ctx.sql(&definition).await.unwrap();
        let batches = ctx
            .sql("SELECT id FROM paimon.a.bound_cte")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            datafusion::common::ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            datafusion::common::ScalarValue::Int64(Some(11))
        );
    }

    #[tokio::test]
    async fn show_create_view_prefers_dialect_without_planning_dependencies() {
        let catalog = Arc::new(MockCatalog::new());
        let fields = serde_json::from_value(serde_json::json!([
            {"id":0,"name":"answer","type":"BIGINT"}
        ]))
        .unwrap();
        catalog.add_view(paimon::catalog::View::new(
            Identifier::new("default", "stale_view"),
            paimon::catalog::ViewSchema::new(
                fields,
                "SELECT 0".into(),
                HashMap::from([(
                    "datafusion".into(),
                    "SELECT answer FROM missing_dependency".into(),
                )]),
                None,
                HashMap::new(),
            ),
        ));
        let ctx = make_sql_context(catalog).await;
        for name in [
            "stale_view",
            "default.stale_view",
            "paimon.default.stale_view",
        ] {
            let definition = shown_view_definition(&ctx, name).await;
            assert!(
                definition.starts_with(
                    "CREATE VIEW \"paimon\".\"default\".\"stale_view\" (\"answer\") AS "
                ),
                "{definition}"
            );
            assert!(
                definition.contains("SELECT answer FROM missing_dependency"),
                "{definition}"
            );
        }
        let error = ctx
            .sql("SHOW CREATE VIEW missing_view")
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("missing_view"), "{error}");
    }

    #[tokio::test]
    async fn show_create_view_uses_temporary_shadow_before_persistent_definition() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;
        ctx.sql("CREATE VIEW v AS SELECT 1 AS id").await.unwrap();
        ctx.sql("CREATE TEMPORARY VIEW v AS SELECT 2 AS id")
            .await
            .unwrap();
        assert_eq!(
            shown_view_definition(&ctx, "v").await,
            "CREATE TEMPORARY VIEW \"paimon\".\"default\".\"v\" (\"id\") AS SELECT 2 AS id"
        );
        ctx.sql("DROP TEMPORARY VIEW v").await.unwrap();
        let definition = shown_view_definition(&ctx, "v").await;
        assert!(
            definition.starts_with("CREATE VIEW \"paimon\".\"default\".\"v\" (\"id\") AS "),
            "{definition}"
        );
        assert!(definition.contains("SELECT 1 AS id"), "{definition}");
    }

    #[tokio::test]
    async fn views_preserve_and_execute_group_concat_sql() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        let query = "SELECT group_concat(v ORDER BY v SEPARATOR '|') AS joined FROM (VALUES ('b'),('a')) t(v)";
        for (modifier, name) in [
            ("", "persistent_compat"),
            ("TEMPORARY ", "temporary_compat"),
        ] {
            ctx.sql(&format!("CREATE {modifier}VIEW {name} AS {query}"))
                .await
                .unwrap();
            let definition = shown_view_definition(&ctx, name).await;
            assert!(
                definition.contains("GROUP_CONCAT") || definition.contains("group_concat"),
                "{definition}"
            );
            assert!(definition.contains("SEPARATOR '|'"), "{definition}");
            assert!(!definition.contains("__paimon"), "{definition}");
            let batches = ctx
                .sql(&format!("SELECT joined FROM {name}"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(
                datafusion::common::ScalarValue::try_from_array(batches[0].column(0), 0)
                    .unwrap()
                    .to_string(),
                "a|b"
            );
        }
        let view = catalog
            .get_view(&Identifier::new("default", "persistent_compat"))
            .await
            .unwrap();
        assert!(view.query_for("datafusion").contains("SEPARATOR '|'"));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_can_be_created_and_read() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;

        ctx.sql(
            "CREATE VIEW answer_view AS \
             SELECT CAST(42 AS BIGINT) AS answer",
        )
        .await
        .unwrap();

        let batches = ctx
            .sql("SELECT * FROM answer_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_can_be_dropped() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        ctx.sql(
            "CREATE VIEW answer_view AS \
             SELECT CAST(42 AS BIGINT) AS answer",
        )
        .await
        .unwrap();

        ctx.sql("DROP VIEW answer_view").await.unwrap();

        assert!(matches!(
            catalog
                .get_view(&Identifier::new("default", "answer_view"))
                .await,
            Err(paimon::Error::ViewNotExist { .. })
        ));
        assert!(ctx.sql("SELECT * FROM answer_view").await.is_err());
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_drop_honors_if_exists() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;

        let error = ctx.sql("DROP VIEW missing_view").await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("View default.missing_view does not exist"),
            "unexpected error: {error}"
        );
        ctx.sql("DROP VIEW IF EXISTS missing_view").await.unwrap();
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_drop_resolves_supported_name_forms() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(&catalog, "default", "bare_view", "SELECT 1 AS answer");
        add_bigint_view(&catalog, "other", "two_part", "SELECT 1 AS answer");
        add_bigint_view(&catalog, "other", "three_part", "SELECT 1 AS answer");
        add_bigint_view(&catalog, "default", "Quoted View", "SELECT 1 AS answer");
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        ctx.sql("DROP VIEW bare_view").await.unwrap();
        ctx.sql("DROP VIEW IF EXISTS other.two_part").await.unwrap();
        ctx.sql("DROP VIEW IF EXISTS paimon.other.three_part")
            .await
            .unwrap();
        ctx.sql("DROP VIEW \"Quoted View\"").await.unwrap();

        for identifier in [
            Identifier::new("default", "bare_view"),
            Identifier::new("other", "two_part"),
            Identifier::new("other", "three_part"),
            Identifier::new("default", "Quoted View"),
        ] {
            assert!(matches!(
                catalog.get_view(&identifier).await,
                Err(paimon::Error::ViewNotExist { .. })
            ));
        }
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_drop_rejects_unsupported_modifiers() {
        let cases = [
            ("DROP VIEW paimon.default.invalid_view CASCADE", "CASCADE"),
            ("DROP VIEW paimon.default.invalid_view RESTRICT", "RESTRICT"),
            ("DROP VIEW paimon.default.invalid_view PURGE", "PURGE"),
            (
                "DROP VIEW paimon.default.invalid_view ON default.target",
                "ON clauses",
            ),
        ];

        for (sql, modifier) in cases {
            let catalog = Arc::new(MockCatalog::new());
            let ctx = make_sql_context(catalog).await;
            let error = ctx.sql(sql).await.unwrap_err();
            assert!(
                error.to_string().contains(modifier),
                "expected {modifier} error, got: {error}"
            );
        }
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_drop_rejects_multiple_targets_before_deleting() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(&catalog, "default", "first", "SELECT 1 AS answer");
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        let error = ctx
            .sql("DROP VIEW paimon.default.first, datafusion.public.second")
            .await
            .unwrap_err();

        assert!(error
            .to_string()
            .contains("Persistent DROP VIEW does not support multiple views"));
        assert!(catalog
            .get_view(&Identifier::new("default", "first"))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_drop_propagates_unsupported_catalog() {
        let catalog = Arc::new(MockCatalog::without_drop_view_support());
        add_bigint_view(&catalog, "default", "answer_view", "SELECT 1 AS answer");
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        let error = ctx.sql("DROP VIEW answer_view").await.unwrap_err();

        assert!(error.to_string().contains("Catalog does not support views"));
        assert!(catalog
            .get_view(&Identifier::new("default", "answer_view"))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_drop_delegates_non_paimon_catalog() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;
        ctx.sql("CREATE VIEW datafusion.public.delegated_view AS SELECT 1 AS answer")
            .await
            .unwrap();

        ctx.sql("DROP VIEW datafusion.public.delegated_view")
            .await
            .unwrap();

        assert!(ctx
            .sql("SELECT * FROM datafusion.public.delegated_view")
            .await
            .is_err());
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_can_be_created_and_called() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        ctx.sql(
            "CREATE FUNCTION plus_one(x BIGINT) RETURNS BIGINT \
             LANGUAGE SQL IMMUTABLE RETURN x + 1",
        )
        .await
        .unwrap();

        let stored = catalog
            .get_function(&Identifier::new("default", "plus_one"))
            .await
            .unwrap();
        assert_eq!(stored.input_params().unwrap()[0].id(), 0);
        assert_eq!(stored.input_params().unwrap()[0].name(), "x");
        assert!(stored.input_params().unwrap()[0].data_type().is_nullable());
        assert_eq!(stored.return_params().unwrap()[0].id(), 0);
        assert_eq!(stored.return_params().unwrap()[0].name(), "result");
        assert!(stored.return_params().unwrap()[0].data_type().is_nullable());

        let batches = ctx
            .sql("SELECT plus_one(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn call_create_and_drop_catalog_function_metadata() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        let identifier = Identifier::new("default", "registered");
        let created = ctx
            .sql(
                r#"CALL sys.create_function(
                    'default.registered', '[{"name":"x","type":"BIGINT"},{"name":"y","type":"STRING"}]',
                    '[{"id":7,"name":"result","type":"BIGINT"}]',
                    NULL, 'Catalog function', 'owner=sql'
                )"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let result = created[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(result.value(0));
        let stored = catalog.get_function(&identifier).await.unwrap();
        assert_eq!(
            stored
                .input_params()
                .unwrap()
                .iter()
                .map(PaimonDataField::id)
                .collect::<Vec<_>>(),
            vec![0, 1]
        );
        assert_eq!(stored.return_params().unwrap()[0].id(), 7);
        assert!(stored.definitions().is_empty());
        assert!(stored.is_deterministic());
        assert_eq!(stored.comment(), Some("Catalog function"));
        assert_eq!(
            stored.options().get("owner").map(String::as_str),
            Some("sql")
        );
        assert!(ctx
            .sql("CALL sys.drop_function(function => 'another.default.registered')")
            .await
            .is_err());
        assert!(catalog.get_function(&identifier).await.is_ok());
        ctx.sql("CALL sys.drop_function(function => 'default.registered')")
            .await
            .unwrap();
        assert!(matches!(
            catalog.get_function(&identifier).await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
    }

    #[tokio::test]
    async fn call_create_function_assigns_ids_across_nested_fields() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        ctx.sql(
            r#"CALL sys.create_function(
                'default.composite',
                '[{"name":"payload","type":{"type":"ARRAY","element":{"type":"ROW","fields":[
                    {"name":"k","type":"STRING"},
                    {"name":"v","type":{"type":"MAP","key":"STRING","value":{"type":"ROW","fields":[
                        {"name":"count","type":"BIGINT"}
                    ]}}}
                ]}}},{"name":"limit","type":"INT"}]',
                '[]'
            )"#,
        )
        .await
        .unwrap();
        let stored = catalog
            .get_function(&Identifier::new("default", "composite"))
            .await
            .unwrap();
        let params = serde_json::to_value(stored.input_params().unwrap()).unwrap();
        assert_eq!(params[0]["id"], 0);
        let row = &params[0]["type"]["element"]["fields"];
        assert_eq!(row[0]["id"], 1);
        assert_eq!(row[1]["id"], 2);
        assert_eq!(row[1]["type"]["value"]["fields"][0]["id"], 3);
        assert_eq!(params[1]["id"], 4);

        let mixed = ctx
            .sql(r#"CALL sys.create_function(
                'default.mixed',
                '[{"name":"payload","type":{"type":"ROW","fields":[{"id":5,"name":"x","type":"INT"}]}}]',
                '[]'
            )"#)
            .await
            .unwrap_err();
        assert!(mixed.to_string().contains("explicit field IDs"));
        assert!(matches!(
            catalog
                .get_function(&Identifier::new("default", "mixed"))
                .await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
    }

    #[tokio::test]
    async fn call_catalog_functions_resolve_quoted_identifiers() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        ctx.sql(r#"CALL sys.create_function('paimon.default."Risk.Score"', '[]', '[]')"#)
            .await
            .unwrap();
        let identifier = Identifier::new("default", "Risk.Score");
        assert!(catalog.get_function(&identifier).await.is_ok());
        ctx.sql("CALL paimon.sys.drop_function('default.`Risk.Score`')")
            .await
            .unwrap();
        assert!(matches!(
            catalog.get_function(&identifier).await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
    }

    #[tokio::test]
    async fn call_drop_function_keeps_case_inside_identifier_strings() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        let mixed_case = Identifier::new("default", "Risk");
        let lowercase = Identifier::new("default", "risk");
        ctx.sql(r#"CREATE FUNCTION "Risk"() RETURNS BIGINT RETURN 1"#)
            .await
            .unwrap();
        ctx.sql("CREATE FUNCTION risk() RETURNS BIGINT RETURN 2")
            .await
            .unwrap();
        ctx.sql("CALL sys.drop_function('default.Risk')")
            .await
            .unwrap();
        assert!(matches!(
            catalog.get_function(&mixed_case).await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
        assert!(catalog.get_function(&lowercase).await.is_ok());
    }

    #[tokio::test]
    async fn call_drop_function_does_not_strip_comment_shaped_name_suffix() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        let literal_name = Identifier::new("default", "billing--v1");
        let shorter_name = Identifier::new("default", "billing");
        ctx.sql(r#"CREATE FUNCTION "billing--v1"() RETURNS BIGINT RETURN 1"#)
            .await
            .unwrap();
        ctx.sql("CREATE FUNCTION billing() RETURNS BIGINT RETURN 2")
            .await
            .unwrap();

        let error = ctx
            .sql(r#"CALL sys.drop_function('default."billing"--v1')"#)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Comments are not allowed"));
        ctx.sql("CALL sys.drop_function('default.billing--v1')")
            .await
            .unwrap();
        assert!(matches!(
            catalog.get_function(&literal_name).await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
        assert!(catalog.get_function(&shorter_name).await.is_ok());
    }

    #[tokio::test]
    async fn call_qualified_catalog_preserves_exact_registered_name() {
        let exact = Arc::new(MockCatalog::new());
        let lowercase = Arc::new(MockCatalog::new());
        let mut ctx = SQLContext::new();
        ctx.register_catalog("Prod", exact.clone()).await.unwrap();
        ctx.register_catalog("prod", lowercase.clone())
            .await
            .unwrap();
        for qualifier in [r#""Prod""#, "prod"] {
            ctx.sql(&format!(
                "CALL {qualifier}.sys.create_function('default.target', '[]', '[]')"
            ))
            .await
            .unwrap();
        }

        ctx.sql("CALL Prod.sys.drop_function('default.target')")
            .await
            .unwrap();
        let identifier = Identifier::new("default", "target");
        assert!(matches!(
            exact.get_function(&identifier).await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
        assert!(lowercase.get_function(&identifier).await.is_ok());

        let quoted = ctx
            .sql(r#"CALL "PROD".sys.drop_function('default.target')"#)
            .await
            .unwrap_err();
        assert!(quoted.to_string().contains("Unknown catalog 'PROD'"));
        ctx.sql("CALL PROD.sys.drop_function('default.target')")
            .await
            .unwrap();
        assert!(matches!(
            lowercase.get_function(&identifier).await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_drop_resolves_supported_name_forms() {
        let catalog = Arc::new(MockCatalog::new());
        let other_catalog = Arc::new(MockCatalog::new());
        let mut ctx = make_sql_context(Arc::clone(&catalog)).await;
        ctx.register_catalog("other", other_catalog.clone())
            .await
            .unwrap();
        ctx.set_current_database("session_db").await.unwrap();
        for (sql, target, database, name) in [
            ("DROP FUNCTION BARE", &catalog, "session_db", "bare"),
            (
                "DROP FUNCTION IF EXISTS DB.QUALIFIED",
                &catalog,
                "db",
                "qualified",
            ),
            ("DROP FUNCTION OTHER.DB.FULL", &other_catalog, "db", "full"),
            (
                "DROP FUNCTION \"other\".\"Db\".\"Fn\"",
                &other_catalog,
                "Db",
                "Fn",
            ),
            ("DROP FUNCTION \"Db\".\"Fn\"", &catalog, "Db", "Fn"),
            (
                "DROP FUNCTION \"TEMPORARY\"",
                &catalog,
                "session_db",
                "TEMPORARY",
            ),
            (
                "; /* empty */ ; DROP FUNCTION db.\"quoted.fn\";",
                &catalog,
                "db",
                "quoted.fn",
            ),
        ] {
            add_unary_sql_function_in_database(target, database, name, "x + 1", true);
            ctx.sql(sql).await.unwrap();
            assert!(target.function_lookups.lock().unwrap().is_empty());
            assert!(matches!(
                target.get_function(&Identifier::new(database, name)).await,
                Err(paimon::Error::FunctionNotExist { .. })
            ));
            target.function_lookups.lock().unwrap().clear();
        }
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_drop_honors_if_exists() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;

        let error = ctx.sql("DROP FUNCTION db.missing").await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Function db.missing does not exist"),
            "{error}"
        );
        ctx.sql("DROP FUNCTION IF EXISTS db.missing").await.unwrap();
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_drop_rejects_unsupported_forms_before_deleting() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "kept", "x + 1", true);
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        for (sql, expected) in [
            ("DROP FUNCTION kept CASCADE", "CASCADE"),
            ("DROP FUNCTION kept RESTRICT", "RESTRICT"),
            ("DROP FUNCTION kept()", "signatures"),
            ("DROP FUNCTION kept(BIGINT)", "signatures"),
            ("DROP FUNCTION kept; SELECT 1", "exactly one SQL statement"),
            (
                "DROP FUNCTION datafusion.public.other, paimon.default.kept",
                "multiple functions",
            ),
        ] {
            let error = ctx.sql(sql).await.unwrap_err();
            assert!(error.to_string().contains(expected), "{sql}: {error}");
            assert!(catalog
                .functions
                .lock()
                .unwrap()
                .contains_key(&Identifier::new("default", "kept")));
        }
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_drop_preserves_local_function_with_same_name() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "abs", "x + 1", true);
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        ctx.sql("DROP FUNCTION abs").await.unwrap();
        assert!(catalog.functions.lock().unwrap().is_empty());
        ctx.sql("DROP FUNCTION IF EXISTS abs").await.unwrap();
        assert!(ctx.ctx.state().scalar_functions().contains_key("abs"));
        ctx.sql("SELECT abs(-1)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_drop_rejects_temporary_before_deleting() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "abs", "x + 1", true);
        add_unary_sql_function_in_database(&catalog, "db", "kept", "x + 1", true);
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        for sql in [
            "DROP TEMPORARY FUNCTION abs",
            "-- leading comment\nDROP /* modifier */ TEMPORARY FUNCTION IF EXISTS db.kept",
            "; /* empty statements */ ; dRoP TeMpOrArY FuNcTiOn IF EXISTS db.kept;",
        ] {
            let error = ctx
                .sql(sql)
                .await
                .expect_err("temporary function drop must be rejected");
            assert!(
                error.to_string().contains("DROP TEMPORARY FUNCTION"),
                "{error}"
            );
            assert_eq!(catalog.functions.lock().unwrap().len(), 2);
            assert!(ctx.ctx.state().scalar_functions().contains_key("abs"));
        }
    }

    #[tokio::test]
    async fn function_drop_delegates_without_paimon_catalog() {
        for sql in ["DROP FUNCTION abs", "DROP TEMPORARY FUNCTION abs"] {
            let ctx = SQLContext::new();
            assert!(ctx.ctx.state().scalar_functions().contains_key("abs"));
            ctx.sql(sql).await.unwrap();
            assert!(!ctx.ctx.state().scalar_functions().contains_key("abs"));
        }
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_drop_preserves_unsupported_catalog_error() {
        let mut ctx = SQLContext::new();
        ctx.register_catalog_with_default_db("paimon", Arc::new(ProbeTrackingCatalog::new()), None)
            .await
            .unwrap();
        let error = ctx
            .sql("DROP FUNCTION IF EXISTS db.missing")
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Catalog does not support functions"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_uses_databricks_default_sql_syntax() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        ctx.sql("CREATE FUNCTION plus_one(x BIGINT) RETURNS BIGINT RETURN x + 1")
            .await
            .unwrap();

        let stored = catalog
            .get_function(&Identifier::new("default", "plus_one"))
            .await
            .unwrap();
        assert!(stored.is_deterministic());

        let batches = ctx
            .sql("SELECT plus_one(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_resolves_before_projection_explode() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;
        ctx.sql("CREATE FUNCTION explode(x BIGINT) RETURNS BIGINT RETURN x + 1")
            .await
            .unwrap();
        ctx.sql("CREATE TEMP VIEW exploded AS SELECT explode(41) AS answer")
            .await
            .unwrap();

        for sql in [
            "SELECT explode(41) AS answer",
            "SELECT paimon.default.explode(41) AS answer",
            "SELECT answer FROM exploded",
        ] {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let answers = batches[0]
                .column_by_name("answer")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(answers.values().as_ref(), &[42], "{sql}");
        }
    }

    #[tokio::test]
    async fn cosine_similarity_checks_the_catalog_before_using_its_builtin() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;
        ctx.sql(
            "CREATE FUNCTION paimon.owner.score(x BIGINT) RETURNS DOUBLE \
             RETURN cosine_similarity([x,0], [1,0])",
        )
        .await
        .unwrap();
        ctx.sql(
            "CREATE TEMP VIEW builtin_score AS SELECT cosine_similarity([1,0], [1,0]) AS score",
        )
        .await
        .unwrap();
        ctx.sql("CREATE FUNCTION cosine_similarity(x BIGINT) RETURNS BIGINT RETURN x + 1")
            .await
            .unwrap();
        ctx.sql("CREATE TEMP VIEW custom_score AS SELECT cosine_similarity(41) AS score")
            .await
            .unwrap();

        let batches = ctx
            .sql(
                "SELECT cosine_similarity(41) AS direct, paimon.owner.score(1) AS owner_score, \
                 b.score AS builtin, c.score AS stored \
                 FROM builtin_score b CROSS JOIN custom_score c",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let values = batches[0]
            .columns()
            .iter()
            .map(|column| ScalarValue::try_from_array(column, 0).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            [
                ScalarValue::Int64(Some(42)),
                ScalarValue::Float64(Some(1.0)),
                ScalarValue::Float64(Some(1.0)),
                ScalarValue::Int64(Some(42)),
            ],
        );
    }

    #[tokio::test]
    async fn catalog_function_expansion_preserves_compatibility_projection_names() {
        let ctx = make_sql_context(Arc::new(MockCatalog::new())).await;
        ctx.sql("CREATE FUNCTION custom_echo(x STRING) RETURNS STRING RETURN x")
            .await
            .unwrap();
        let batches = ctx
            .sql(
                r#"SELECT "custom_echo('abc') LIKE 'a%' ESCAPE '!'" FROM
                   (SELECT custom_echo('abc') LIKE 'a%' ESCAPE '!') AS t"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            ScalarValue::Boolean(Some(true)),
        );
    }

    #[tokio::test]
    async fn projection_explode_can_share_a_select_with_a_catalog_scalar_named_unnest() {
        let ctx = make_sql_context(Arc::new(MockCatalog::new())).await;
        ctx.sql("CREATE FUNCTION unnest(x BIGINT) RETURNS BIGINT RETURN x + 1")
            .await
            .unwrap();
        let query = "SELECT explode([1,2]) AS item, unnest(41) AS answer";
        ctx.sql(&format!("CREATE TEMP VIEW catalog_unnest AS {query}"))
            .await
            .unwrap();
        for sql in [
            format!("{query} ORDER BY item"),
            "SELECT item, answer FROM catalog_unnest ORDER BY item".to_string(),
        ] {
            let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            let rows: Vec<_> = batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows()).map(|row| {
                        (
                            ScalarValue::try_from_array(batch.column(0), row).unwrap(),
                            ScalarValue::try_from_array(batch.column(1), row).unwrap(),
                        )
                    })
                })
                .collect();
            assert_eq!(
                rows,
                [
                    (ScalarValue::Int64(Some(1)), ScalarValue::Int64(Some(42))),
                    (ScalarValue::Int64(Some(2)), ScalarValue::Int64(Some(42))),
                ],
                "{sql}",
            );
        }
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_supports_array_argument() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        ctx.sql(
            "CREATE FUNCTION array_answer(x ARRAY<BIGINT>) \
             RETURNS BIGINT RETURN 42",
        )
        .await
        .unwrap();

        assert!(catalog
            .get_function(&Identifier::new("default", "array_answer"))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_supports_array_return_type() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;

        ctx.sql(
            "CREATE FUNCTION singleton(x BIGINT) \
             RETURNS ARRAY<BIGINT> RETURN make_array(x)",
        )
        .await
        .unwrap();

        let batches = ctx
            .sql("SELECT singleton(42) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches[0].num_rows(), 1);
        assert!(matches!(
            batches[0]
                .schema()
                .field_with_name("answer")
                .unwrap()
                .data_type(),
            ArrowDataType::List(_)
        ));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_normalizes_unquoted_bare_name() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        ctx.sql(
            "CREATE FUNCTION PlusOne(X BIGINT) RETURNS BIGINT \
             LANGUAGE SQL IMMUTABLE RETURN X + 1",
        )
        .await
        .unwrap();

        let stored = catalog
            .get_function(&Identifier::new("default", "plusone"))
            .await
            .unwrap();
        assert_eq!(stored.input_params().unwrap()[0].name(), "x");
        let batches = ctx
            .sql("SELECT plusone(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_preserves_quoted_names() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        ctx.sql(
            "CREATE FUNCTION \"PlusOne\"(\"Input\" BIGINT) RETURNS BIGINT \
             LANGUAGE SQL IMMUTABLE RETURN \"Input\" + 1",
        )
        .await
        .unwrap();

        let stored = catalog
            .get_function(&Identifier::new("default", "PlusOne"))
            .await
            .unwrap();
        assert_eq!(stored.input_params().unwrap()[0].name(), "Input");
        let batches = ctx
            .sql("SELECT \"PlusOne\"(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_if_not_exists_preserves_existing_function() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        ctx.sql(
            "CREATE FUNCTION answer() RETURNS BIGINT \
             LANGUAGE SQL IMMUTABLE RETURN 1",
        )
        .await
        .unwrap();

        ctx.sql(
            "CrEaTe /* keep comments */ FuNcTiOn IF /* gap */ NOT EXISTS answer() \
             RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN 2",
        )
        .await
        .unwrap();

        let stored = catalog
            .get_function(&Identifier::new("default", "answer"))
            .await
            .unwrap();
        assert_eq!(
            stored
                .definition("datafusion")
                .and_then(paimon::catalog::FunctionDefinition::sql),
            Some("1")
        );
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_rejects_metadata_reads_before_folding() {
        let (_tmp, source) = setup_fs_sql_context().await;
        source
            .sql("CREATE TABLE paimon.test_db.t (id INT, p INT) PARTITIONED BY (p)")
            .await
            .unwrap();
        source
            .sql("INSERT INTO paimon.test_db.t VALUES (1, 1)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let provider = source
            .ctx()
            .table_provider("paimon.test_db.t")
            .await
            .unwrap();
        let catalog = Arc::new(MockCatalog::new());
        *catalog.existing_table.lock().unwrap() = Some(
            provider
                .downcast_ref::<PaimonTableProvider>()
                .unwrap()
                .table()
                .clone(),
        );
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        for body in ["max_pt('t')", "sys.max_pt('t')", "paimon.sys.max_pt('t')"] {
            let error = ctx
                .sql(&format!(
                    "CREATE FUNCTION latest() RETURNS STRING LANGUAGE SQL IMMUTABLE RETURN {body}"
                ))
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("cannot contain max_pt"),
                "{error}"
            );
        }
        assert!(!catalog
            .functions
            .lock()
            .unwrap()
            .contains_key(&Identifier::new("default", "latest")));
        add_unary_sql_function(&catalog, "stored_latest", "max_pt('t')", true);
        let error = ctx.sql("SELECT stored_latest(1)").await.unwrap_err();
        assert!(
            error.to_string().contains("cannot contain max_pt"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn max_pt_does_not_expand_stored_views_when_resolving_data_tables() {
        let catalog = Arc::new(MockCatalog {
            max_view_lookups: 2,
            ..MockCatalog::new()
        });
        add_bigint_view(
            &catalog,
            "default",
            "self_metadata",
            "SELECT CAST(max_pt('self_metadata') AS BIGINT) AS answer",
        );
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        let error = ctx.sql("SELECT max_pt('self_metadata')").await.unwrap_err();
        assert!(error.to_string().contains("does not exist"), "{error}");
        assert!(catalog.view_lookups.lock().unwrap().is_empty());
        let error = ctx.sql("SELECT * FROM self_metadata").await.unwrap_err();
        assert!(error.to_string().contains("does not exist"), "{error}");
        assert_eq!(catalog.view_lookups.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_if_not_exists_validates_proposed_body() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        ctx.sql(
            "CREATE FUNCTION answer() RETURNS BIGINT \
             LANGUAGE SQL IMMUTABLE RETURN 1",
        )
        .await
        .unwrap();

        let error = ctx
            .sql(
                "CREATE FUNCTION IF NOT EXISTS answer() RETURNS BIGINT \
                 LANGUAGE SQL IMMUTABLE RETURN undeclared + 1",
            )
            .await
            .unwrap_err();

        assert!(error.to_string().contains("undeclared identifier"));
        let stored = catalog
            .get_function(&Identifier::new("default", "answer"))
            .await
            .unwrap();
        assert_eq!(
            stored
                .definition("datafusion")
                .and_then(paimon::catalog::FunctionDefinition::sql),
            Some("1")
        );
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_uses_owning_database_for_dependencies() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function_in_database(&catalog, "default", "plus_one", "x + 1", true);
        add_unary_sql_function_in_database(&catalog, "other", "plus_one", "x + 100", true);
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        ctx.set_current_database("other").await.unwrap();

        ctx.sql(
            "CREATE FUNCTION paimon.default.wrapper(x BIGINT) RETURNS BIGINT \
             LANGUAGE SQL IMMUTABLE RETURN plus_one(x)",
        )
        .await
        .unwrap();

        let batches = ctx
            .sql("SELECT paimon.default.wrapper(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_rejects_nondeterministic_dependency() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "unstable", "x + 1", false);
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        let error = ctx
            .sql(
                "CREATE FUNCTION wrapper(x BIGINT) RETURNS BIGINT \
                 LANGUAGE SQL IMMUTABLE RETURN unstable(x)",
            )
            .await
            .unwrap_err();

        assert!(error.to_string().contains("non-deterministic"));
        assert!(matches!(
            catalog
                .get_function(&Identifier::new("default", "wrapper"))
                .await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_rejects_direct_recursion_before_create() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        let error = ctx
            .sql(
                "CREATE FUNCTION abs(x BIGINT) RETURNS BIGINT \
                 LANGUAGE SQL IMMUTABLE RETURN abs(x)",
            )
            .await
            .unwrap_err();

        assert!(
            error.to_string().contains("recursive REST SQL function"),
            "unexpected error: {error}"
        );
        assert!(matches!(
            catalog
                .get_function(&Identifier::new("default", "abs"))
                .await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_rejects_indirect_recursion_before_create() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "existing", "candidate(x)", true);
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        let error = ctx
            .sql(
                "CREATE FUNCTION candidate(x BIGINT) RETURNS BIGINT \
                 LANGUAGE SQL IMMUTABLE RETURN existing(x)",
            )
            .await
            .unwrap_err();

        assert!(
            error.to_string().contains("recursive REST SQL function"),
            "unexpected error: {error}"
        );
        assert!(matches!(
            catalog
                .get_function(&Identifier::new("default", "candidate"))
                .await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_rejects_volatile_datafusion_function() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        let error = ctx
            .sql(
                "CREATE FUNCTION random_value() RETURNS DOUBLE \
                 LANGUAGE SQL IMMUTABLE RETURN random()",
            )
            .await
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("non-immutable function 'random'"),
            "unexpected error: {error}"
        );
        assert!(matches!(
            catalog
                .get_function(&Identifier::new("default", "random_value"))
                .await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_rejects_unsupported_clauses() {
        let cases = [
            (
                "CREATE OR REPLACE FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN 1",
                "OR REPLACE",
            ),
            (
                "CREATE OR ALTER FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN 1",
                "OR ALTER",
            ),
            (
                "CREATE TEMPORARY FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN 1",
                "TEMPORARY",
            ),
            (
                "CREATE FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE CALLED ON NULL INPUT RETURN 1",
                "NULL INPUT",
            ),
            (
                "CREATE FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE PARALLEL SAFE RETURN 1",
                "PARALLEL",
            ),
            (
                "CREATE FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE SECURITY INVOKER RETURN 1",
                "SECURITY",
            ),
            (
                "CREATE FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE SET search_path TO public RETURN 1",
                "SET",
            ),
        ];

        for (sql, clause) in cases {
            let catalog = Arc::new(MockCatalog::new());
            let ctx = make_sql_context(catalog).await;
            let error = match ctx.sql(sql).await {
                Ok(_) => panic!("expected error for {clause}: {sql}"),
                Err(error) => error,
            };
            assert!(
                error.to_string().contains(clause),
                "expected error for {clause}, got: {error}"
            );
        }
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_rejects_non_scalar_bodies() {
        let cases = [
            (
                "CREATE FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN count(1)",
                "aggregate and window",
            ),
            (
                "CREATE FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN row_number() OVER ()",
                "aggregate and window",
            ),
            (
                "CREATE FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN (SELECT 1)",
                "subqueries",
            ),
        ];

        for (sql, expected) in cases {
            let catalog = Arc::new(MockCatalog::new());
            let ctx = make_sql_context(catalog).await;
            let error = match ctx.sql(sql).await {
                Ok(_) => panic!("expected error containing {expected}: {sql}"),
                Err(error) => error,
            };
            assert!(
                error.to_string().contains(expected),
                "expected {expected}, got: {error}"
            );
        }
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_rejects_invalid_signature_and_body_forms() {
        let cases = [
            (
                "CREATE FUNCTION invalid() RETURNS BIGINT LANGUAGE PYTHON RETURN 1",
                "LANGUAGE SQL",
            ),
            (
                "CREATE FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL STABLE RETURN 1",
                "deterministic SQL",
            ),
            (
                "CREATE FUNCTION invalid() RETURNS BIGINT LANGUAGE SQL IMMUTABLE AS '1'",
                "RETURN expression",
            ),
            (
                "CREATE FUNCTION invalid() RETURNS SETOF BIGINT LANGUAGE SQL IMMUTABLE RETURN 1",
                "SETOF",
            ),
            (
                "CREATE FUNCTION invalid(BIGINT) RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN 1",
                "must have names",
            ),
            (
                "CREATE FUNCTION invalid(IN x BIGINT) RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN x",
                "modes and defaults",
            ),
            (
                "CREATE FUNCTION invalid(x BIGINT = 1) RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN x",
                "modes and defaults",
            ),
            (
                "CREATE FUNCTION invalid(X BIGINT, x BIGINT) RETURNS BIGINT LANGUAGE SQL IMMUTABLE RETURN x",
                "duplicate function argument",
            ),
        ];

        for (sql, expected) in cases {
            let catalog = Arc::new(MockCatalog::new());
            let ctx = make_sql_context(catalog).await;
            let error = match ctx.sql(sql).await {
                Ok(_) => panic!("expected error containing {expected}: {sql}"),
                Err(error) => error,
            };
            assert!(
                error.to_string().contains(expected),
                "expected {expected}, got: {error}"
            );
        }
    }

    #[tokio::test]
    async fn persistent_rest_catalog_function_rejects_incompatible_return_type() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        let error = ctx
            .sql(
                "CREATE FUNCTION invalid() RETURNS BIGINT \
                 LANGUAGE SQL IMMUTABLE RETURN named_struct('value', 1)",
            )
            .await
            .unwrap_err();

        assert!(
            error.to_string().to_ascii_lowercase().contains("cast"),
            "unexpected error: {error}"
        );
        assert!(matches!(
            catalog
                .get_function(&Identifier::new("default", "invalid"))
                .await,
            Err(paimon::Error::FunctionNotExist { .. })
        ));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_infers_type_and_nullability() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        ctx.sql(
            "CREATE VIEW paimon.default.inferred_view AS \
             SELECT CAST(1 AS BIGINT) AS required, CAST(NULL AS BIGINT) AS optional",
        )
        .await
        .unwrap();

        let view = catalog
            .get_view(&Identifier::new("default", "inferred_view"))
            .await
            .unwrap();
        let fields = view.schema().fields();
        assert!(matches!(fields[0].data_type(), PaimonDataType::BigInt(_)));
        assert!(!fields[0].data_type().is_nullable());
        assert!(matches!(fields[1].data_type(), PaimonDataType::BigInt(_)));
        assert!(fields[1].data_type().is_nullable());
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_infers_dictionary_column_type() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        // DataFusion emits dictionary-encoded columns for low-cardinality
        // strings; the view schema should infer the value type (VarChar)
        // rather than failing as an unsupported Arrow type.
        ctx.sql(
            "CREATE VIEW paimon.default.dict_view AS \
             SELECT arrow_cast('hello', 'Dictionary(Int32, Utf8)') AS label",
        )
        .await
        .unwrap();

        let view = catalog
            .get_view(&Identifier::new("default", "dict_view"))
            .await
            .unwrap();
        let fields = view.schema().fields();
        assert!(matches!(fields[0].data_type(), PaimonDataType::VarChar(_)));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_expands_function_in_owning_database() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function_in_database(&catalog, "default", "plus_one", "x + 1", true);
        add_unary_sql_function_in_database(&catalog, "other", "plus_one", "x + 100", true);
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        ctx.set_current_database("other").await.unwrap();

        ctx.sql(
            "CREATE VIEW paimon.default.function_view AS \
             SELECT plus_one(41) AS answer",
        )
        .await
        .unwrap();

        let view = catalog
            .get_view(&Identifier::new("default", "function_view"))
            .await
            .unwrap();
        assert!(view.query_for("datafusion").contains("plus_one(41)"));
        let batches = ctx
            .sql("SELECT * FROM paimon.default.function_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_binds_to_owning_database() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(
            &catalog,
            "default",
            "base_view",
            "SELECT CAST(42 AS BIGINT) AS answer",
        );
        let other_schema = serde_json::from_value(serde_json::json!({
            "fields": [
                {"id": 0, "name": "answer", "type": "BIGINT"},
                {"id": 1, "name": "extra", "type": "BIGINT"}
            ],
            "query": "SELECT CAST(7 AS BIGINT) AS answer, CAST(8 AS BIGINT) AS extra",
            "dialects": {},
            "comment": null,
            "options": {}
        }))
        .unwrap();
        catalog.add_view(paimon::catalog::View::new(
            Identifier::new("other", "base_view"),
            other_schema,
        ));
        let ctx = make_sql_context(Arc::clone(&catalog)).await;
        ctx.set_current_database("other").await.unwrap();

        ctx.sql("CREATE VIEW paimon.default.created_view AS SELECT * FROM base_view")
            .await
            .unwrap();

        let view = catalog
            .get_view(&Identifier::new("default", "created_view"))
            .await
            .unwrap();
        assert_eq!(view.schema().fields().len(), 1);
        assert_eq!(view.schema().fields()[0].name(), "answer");
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_columns_override_names() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        ctx.sql(
            "CREATE VIEW paimon.default.named_view (renamed) \
             AS SELECT with_metadata(42, 'paimon:generationExpression', 'YEAR(event_time)') AS event_year",
        )
        .await
        .unwrap();

        let view = catalog
            .get_view(&Identifier::new("default", "named_view"))
            .await
            .unwrap();
        let field = &view.schema().fields()[0];
        assert_eq!(field.name(), "renamed");
        assert_eq!(field.generation_expression(), None);
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_rejects_column_count_mismatch() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;

        let error = ctx
            .sql(
                "CREATE VIEW paimon.default.invalid_view (first, second) \
                 AS SELECT CAST(42 AS BIGINT) AS answer",
            )
            .await
            .unwrap_err();

        assert!(error
            .to_string()
            .contains("view column list has 2 columns but query produces 1 columns"));
    }

    #[tokio::test]
    async fn information_schema_columns_uses_declared_view_fields() {
        let catalog = Arc::new(MockCatalog::new());
        add_constant_view(&catalog);
        add_bigint_view(&catalog, "other", "stale", "SELECT 1 AS a, 2 AS b");
        add_bigint_view(&catalog, "other", "missing_source", "SELECT * FROM missing");
        let ctx = make_sql_context(catalog).await;
        let batches = ctx
            .sql(
                "SELECT table_name, column_name FROM paimon.information_schema.columns \
                 WHERE table_schema IN ('default', 'other') ORDER BY table_name",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            &[
                "+----------------+-------------+",
                "| table_name     | column_name |",
                "+----------------+-------------+",
                "| answer_view    | answer      |",
                "| missing_source | answer      |",
                "| stale          | answer      |",
                "+----------------+-------------+",
            ],
            &batches
        );

        // The ordinary view in the same plan must still execute its definition.
        let batches = ctx
            .sql(
                "SELECT v.answer FROM information_schema.columns c \
                 CROSS JOIN paimon.default.answer_view v \
                 WHERE c.table_schema = 'default' AND c.table_name = 'answer_view'",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            &[
                "+--------+",
                "| answer |",
                "+--------+",
                "| 42     |",
                "+--------+"
            ],
            &batches
        );

        let err = ctx
            .sql("SELECT * FROM paimon.other.stale")
            .await
            .expect_err("direct reads must still validate the view");
        assert!(err
            .to_string()
            .contains("declares 1 fields but its query returns 2"));
    }

    #[tokio::test]
    async fn prepared_information_schema_columns_keeps_its_binding_after_use() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(&catalog, "other", "stale", "SELECT 1 AS a, 2 AS b");
        let ctx = make_sql_context(catalog).await;
        ctx.set_current_database("information_schema")
            .await
            .unwrap();
        // Some SQLContext paths, including primary-key DML, plan via SessionContext.
        ctx.ctx()
            .sql("PREPARE meta AS SELECT column_name FROM columns WHERE table_name = 'stale'")
            .await
            .unwrap();
        ctx.set_current_database("default").await.unwrap();
        let batches = ctx
            .sql("EXECUTE meta")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            &[
                "+-------------+",
                "| column_name |",
                "+-------------+",
                "| answer      |",
                "+-------------+"
            ],
            &batches
        );
    }

    #[tokio::test]
    async fn prepared_stream_named_columns_is_not_information_schema_columns() {
        let ctx = make_sql_context(Arc::new(MockCatalog::new())).await;
        // Both built-ins are StreamingTables. Register a different stream under
        // the same bare name to verify that EXECUTE keeps the original source.
        let tables = ctx
            .ctx()
            .table_provider("information_schema.tables")
            .await
            .unwrap();
        ctx.register_temp_table("columns", tables).unwrap();
        ctx.sql(
            "PREPARE listing AS SELECT table_name FROM columns \
             WHERE table_catalog = 'paimon' AND table_schema = 'information_schema' \
             AND table_name = 'tables'",
        )
        .await
        .unwrap();
        ctx.set_current_database("information_schema")
            .await
            .unwrap();
        let batches = ctx
            .sql("EXECUTE listing")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            &[
                "+------------+",
                "| table_name |",
                "+------------+",
                "| tables     |",
                "+------------+"
            ],
            &batches
        );
    }

    #[tokio::test]
    async fn reading_persistent_rest_catalog_view_reports_schema_mismatches() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(
            &catalog,
            "default",
            "arity_mismatch",
            "SELECT 1 AS answer, 2 AS extra",
        );
        add_bigint_view(
            &catalog,
            "default",
            "type_mismatch",
            "SELECT make_array(1, 2) AS answer",
        );
        let ctx = make_sql_context(catalog).await;

        for (name, message) in [
            (
                "arity_mismatch",
                "declares 1 fields but its query returns 2",
            ),
            (
                "type_mismatch",
                "declares column 'answer' as Int64 but its query returns List",
            ),
        ] {
            let error = ctx
                .sql(&format!("SELECT * FROM paimon.default.{name}"))
                .await
                .expect_err("stored view should fail during planning");
            assert!(
                matches!(&error, DataFusionError::External(source) if source.is::<crate::ViewSchemaMismatch>()),
                "{error}"
            );
            assert!(error.to_string().contains(message), "{error}");
        }
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_rejects_duplicate_column_names() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;

        let error = ctx
            .sql(
                "CREATE VIEW paimon.default.invalid_view (duplicate, duplicate) \
                 AS SELECT CAST(42 AS BIGINT), CAST(7 AS BIGINT)",
            )
            .await
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("duplicate view column name 'duplicate'"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_rejects_duplicate_inferred_names() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;

        let error = ctx
            .sql(
                "CREATE VIEW paimon.default.invalid_view AS \
                 SELECT CAST(42 AS BIGINT) AS duplicate, \
                        CAST(7 AS BIGINT) AS duplicate",
            )
            .await
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("Projections require unique expression names"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_if_not_exists_preserves_existing_view() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(Arc::clone(&catalog)).await;

        ctx.sql(
            "CREATE VIEW paimon.default.existing_view \
             AS SELECT CAST(1 AS BIGINT) AS answer",
        )
        .await
        .unwrap();
        ctx.sql(
            "CREATE VIEW IF NOT EXISTS paimon.default.existing_view \
             AS SELECT CAST(2 AS BIGINT) AS answer",
        )
        .await
        .unwrap();

        let view = catalog
            .get_view(&Identifier::new("default", "existing_view"))
            .await
            .unwrap();
        assert!(view.query_for("datafusion").contains("CAST(1 AS BIGINT)"));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_rejects_or_replace() {
        let catalog = Arc::new(MockCatalog::new());
        let ctx = make_sql_context(catalog).await;

        let error = ctx
            .sql(
                "CREATE OR REPLACE VIEW paimon.default.invalid_view \
                 AS SELECT CAST(1 AS BIGINT) AS answer",
            )
            .await
            .unwrap_err();

        assert!(error
            .to_string()
            .contains("CREATE OR REPLACE VIEW is not supported"));
    }

    #[tokio::test]
    async fn persistent_rest_catalog_view_rejects_unsupported_clauses() {
        let cases = [
            (
                "CREATE OR ALTER VIEW paimon.default.invalid_view AS SELECT 1",
                "OR ALTER",
            ),
            (
                "CREATE SECURE VIEW paimon.default.invalid_view AS SELECT 1",
                "SECURE",
            ),
            (
                "CREATE VIEW paimon.default.invalid_view COPY GRANTS AS SELECT 1",
                "COPY GRANTS",
            ),
            (
                "CREATE VIEW paimon.default.invalid_view IF NOT EXISTS AS SELECT 1",
                "name before IF NOT EXISTS",
            ),
            (
                "CREATE VIEW paimon.default.invalid_view WITH ('key' = 'value') AS SELECT 1",
                "WITH options",
            ),
            (
                "CREATE VIEW paimon.default.invalid_view OPTIONS(key = 'value') AS SELECT 1",
                "OPTIONS",
            ),
            (
                "CREATE VIEW paimon.default.invalid_view COMMENT = 'comment' AS SELECT 1",
                "COMMENT",
            ),
            (
                "CREATE VIEW paimon.default.invalid_view CLUSTER BY (answer) AS SELECT 1 AS answer",
                "CLUSTER BY",
            ),
            (
                "CREATE VIEW paimon.default.invalid_view TO default.sink AS SELECT 1",
                "TO",
            ),
            (
                "CREATE VIEW paimon.default.invalid_view AS SELECT 1 WITH NO SCHEMA BINDING",
                "WITH NO SCHEMA BINDING",
            ),
            (
                "CREATE ALGORITHM = MERGE VIEW paimon.default.invalid_view AS SELECT 1",
                "view parameters",
            ),
            (
                "CREATE VIEW paimon.default.invalid_view (answer COMMENT 'comment') AS SELECT 1",
                "column options",
            ),
        ];

        for (sql, clause) in cases {
            let catalog = Arc::new(MockCatalog::new());
            let ctx = make_sql_context(catalog).await;
            let error = ctx.sql(sql).await.unwrap_err();
            assert!(
                error.to_string().contains(clause),
                "expected error for {clause}, got: {error}"
            );
        }
    }

    #[tokio::test]
    async fn rest_catalog_view_metadata_does_not_require_a_valid_query() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(
            &catalog,
            "default",
            "broken",
            "SELECT * FROM missing_source",
        );
        let ctx = make_sql_context(catalog).await;

        let view = ctx.ctx().table_provider("broken").await.unwrap();
        assert_eq!(view.table_type(), datafusion::datasource::TableType::View);
        assert_eq!(view.schema().field(0).name(), "answer");
        assert_eq!(view.schema().field(0).data_type(), &ArrowDataType::Int64);
        assert_eq!(
            view.get_table_definition(),
            Some("SELECT * FROM missing_source")
        );

        let error = ctx
            .ctx()
            .sql("SELECT answer FROM broken")
            .await
            .expect_err("a missing dependency must fail during SQL planning");
        assert!(error.to_string().contains("missing_source"), "{error}");
    }

    #[tokio::test]
    async fn rest_catalog_view_can_be_read_as_a_dataframe() {
        let catalog = Arc::new(MockCatalog::new());
        add_constant_view(&catalog);
        let ctx = make_sql_context(catalog).await;

        // Reading a provider directly bypasses the SQL relation planner.
        let view = ctx.ctx().table_provider("answer_view").await.unwrap();
        let frame = ctx.ctx().read_table(view).unwrap();
        let batches = frame.collect().await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            ScalarValue::Int64(Some(42))
        );
    }

    #[tokio::test]
    async fn rest_catalog_view_is_inlined_without_shadowing_ctes() {
        let catalog = Arc::new(MockCatalog::new());
        add_constant_view(&catalog);
        let ctx = make_sql_context(catalog).await;

        let frame = ctx.sql(
            "WITH answer_view AS (SELECT answer + 1 AS answer FROM paimon.default.answer_view) \
             SELECT v.answer FROM answer_view v",
        ).await.unwrap();
        // A constant view leaves no scans in the unoptimized logical plan.
        assert!(!frame
            .logical_plan()
            .exists(|node| Ok(matches!(node, LogicalPlan::TableScan(_))))
            .unwrap());
        let batches = frame.collect().await.unwrap();
        datafusion::assert_batches_eq!(
            &[
                "+--------+",
                "| answer |",
                "+--------+",
                "| 43     |",
                "+--------+"
            ],
            &batches
        );
    }

    #[tokio::test]
    async fn rest_catalog_view_is_planned_lazily() {
        let catalog = Arc::new(MockCatalog::new());
        add_constant_view(&catalog);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT * FROM answer_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn rest_catalog_view_can_call_bare_sql_function() {
        let catalog = Arc::new(MockCatalog::new());
        add_plus_one_function(&catalog);
        let schema = serde_json::from_value(serde_json::json!({
            "fields": [
                {"id": 0, "name": "answer", "type": "BIGINT"}
            ],
            "query": "SELECT plus_one(41) AS answer",
            "dialects": {},
            "comment": null,
            "options": {}
        }))
        .unwrap();
        catalog.add_view(paimon::catalog::View::new(
            Identifier::new("default", "function_view"),
            schema,
        ));
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT * FROM function_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn rest_catalog_view_is_discoverable_from_schema_provider() {
        let catalog = Arc::new(MockCatalog::new());
        add_constant_view(&catalog);
        let ctx = make_sql_context(catalog).await;

        let schema = ctx
            .ctx
            .catalog("paimon")
            .unwrap()
            .schema("default")
            .unwrap();

        assert!(schema.table_names().contains(&"answer_view".to_string()));
        assert!(schema.table_exist("answer_view"));
    }

    #[tokio::test]
    async fn nested_rest_catalog_view_binds_bare_names_to_owning_database() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(
            &catalog,
            "default",
            "base_view",
            "SELECT CAST(42 AS BIGINT) AS answer",
        );
        add_bigint_view(
            &catalog,
            "other",
            "base_view",
            "SELECT CAST(7 AS BIGINT) AS answer",
        );
        add_bigint_view(&catalog, "default", "outer_view", "SELECT * FROM base_view");
        let ctx = make_sql_context(catalog).await;
        ctx.set_current_database("other").await.unwrap();

        let batches = ctx
            .sql("SELECT * FROM paimon.default.outer_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn recursive_rest_catalog_views_are_rejected() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(
            &catalog,
            "default",
            "first_view",
            "SELECT * FROM second_view",
        );
        add_bigint_view(
            &catalog,
            "default",
            "second_view",
            "SELECT * FROM first_view",
        );
        let ctx = make_sql_context(catalog).await;

        let error = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            ctx.sql("SELECT * FROM first_view"),
        )
        .await
        .expect("recursive view planning should terminate")
        .unwrap_err()
        .to_string();

        assert!(
            error.contains("recursive REST catalog view"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn rest_catalog_view_cycles_are_not_hidden_by_recursive_cte_names() {
        for query in [
            "WITH RECURSIVE recursive_view AS (SELECT answer FROM recursive_view) SELECT answer FROM recursive_view",
            "WITH RECURSIVE a AS (SELECT answer FROM recursive_view), recursive_view AS (SELECT 99 AS answer) SELECT answer FROM a",
            "WITH RECURSIVE recursive_view AS (SELECT answer FROM recursive_view UNION ALL SELECT answer + 1 FROM recursive_view WHERE answer < 3) SELECT answer FROM recursive_view",
            "WITH RECURSIVE r AS (WITH unused AS (SELECT answer FROM recursive_view) SELECT CAST(1 AS BIGINT) AS answer UNION ALL SELECT answer + 1 FROM r WHERE answer < 3) SELECT answer FROM r",
        ] {
            let catalog = Arc::new(MockCatalog::new());
            add_bigint_view(&catalog, "default", "recursive_view", query);
            let ctx = make_sql_context(catalog).await;
            let error = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                ctx.sql("SELECT * FROM recursive_view"),
            )
            .await
            .expect("recursive view planning should terminate")
            .unwrap_err()
            .to_string();
            assert!(error.contains("recursive REST catalog view"), "{query}: {error}");
        }
    }

    #[tokio::test]
    async fn rest_catalog_view_allows_recursive_cte_work_table() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(
            &catalog,
            "default",
            "recursive_view",
            "WITH RECURSIVE recursive_view AS (SELECT CAST(1 AS BIGINT) AS answer \
             UNION ALL SELECT answer + 1 FROM recursive_view WHERE answer < 3) \
             SELECT answer FROM recursive_view",
        );
        let ctx = make_sql_context(catalog).await;
        let batches = ctx
            .sql("SELECT answer FROM recursive_view ORDER BY answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(values, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn rest_catalog_view_allows_cte_with_same_name() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(
            &catalog,
            "default",
            "cte_view",
            "WITH wrapper AS (\
                 WITH cte_view AS (SELECT CAST(42 AS BIGINT) AS answer) \
                 SELECT * FROM cte_view\
             ) SELECT * FROM wrapper",
        );
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT * FROM cte_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn rest_catalog_view_normalizes_cte_identifiers() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(
            &catalog,
            "default",
            "cte_view",
            "WITH cte_view AS (SELECT CAST(42 AS BIGINT) AS answer) \
             SELECT * FROM \"cte_view\"",
        );
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT * FROM cte_view")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn rest_catalog_view_rejects_non_query_sql() {
        let catalog = Arc::new(MockCatalog::new());
        add_bigint_view(
            &catalog,
            "default",
            "unsafe_view",
            "DELETE FROM missing_table",
        );
        let ctx = make_sql_context(catalog).await;

        let error = ctx
            .sql("SELECT * FROM unsafe_view")
            .await
            .unwrap_err()
            .to_string();

        assert!(
            error.contains("read-only query"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn registered_functions_bypass_rest_function_lookup() {
        use datafusion::logical_expr::{create_udf, Volatility};
        let catalog = Arc::new(MockCatalog::new());
        catalog
            .denied_functions
            .lock()
            .unwrap()
            .extend(["count", "abs", "row_number", "registered_identity"].map(str::to_string));
        let ctx = make_sql_context(catalog.clone()).await;
        ctx.ctx().register_udf(create_udf(
            "registered_identity",
            vec![ArrowDataType::Int64],
            ArrowDataType::Int64,
            Volatility::Immutable,
            Arc::new(|args| Ok(args[0].clone())),
        ));
        let batches = ctx
            .sql(
                "SELECT count(*) AS n, abs(-2) AS a, row_number() OVER () AS r, \
             registered_identity(CAST(42 AS BIGINT)) AS v",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        for (name, expected) in [("n", 1), ("a", 2), ("r", 1), ("v", 42)] {
            let value =
                ScalarValue::try_from_array(batches[0].column_by_name(name).unwrap(), 0).unwrap();
            assert_eq!(value.to_string(), expected.to_string());
        }
        assert!(catalog.function_lookups.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn registered_higher_order_functions_bypass_rest_lookup() {
        let catalog = Arc::new(MockCatalog::new());
        catalog
            .denied_functions
            .lock()
            .unwrap()
            .extend(["array_transform", "list_transform"].map(str::to_string));
        let ctx = make_sql_context(catalog.clone()).await;
        ctx.sql("SET datafusion.sql_parser.dialect = 'duckdb'")
            .await
            .unwrap();
        ctx.ctx()
            .sql("SELECT array_transform([1, 2], x -> x + 1) = [2, 3]")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        for function in ["array_transform", "list_transform"] {
            let batches = ctx
                .sql(&format!("SELECT {function}([1, 2], x -> x + 1) = [2, 3]"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(
                ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
                ScalarValue::Boolean(Some(true))
            );
        }
        assert!(catalog.function_lookups.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn nested_rest_function_leaves_registered_functions_local() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "local_math", "abs(x) + 1", true);
        catalog
            .denied_functions
            .lock()
            .unwrap()
            .insert("abs".into());
        let ctx = make_sql_context(catalog.clone()).await;
        add_bigint_view(
            &catalog,
            "default",
            "local_math_view",
            "SELECT local_math(-41) AS answer",
        );
        for sql in [
            "SELECT local_math(-41) AS answer",
            "SELECT * FROM local_math_view",
        ] {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            assert_eq!(
                ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
                ScalarValue::Int64(Some(42))
            );
        }
        assert!(catalog
            .function_lookups
            .lock()
            .unwrap()
            .iter()
            .all(|id| id.object() != "abs"));
    }

    #[tokio::test]
    async fn qualified_collision_does_not_rebind_nested_local_function() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "abs", "x + 100", true);
        add_unary_sql_function(&catalog, "local_math", "abs(x) + 1", true);
        let ctx = make_sql_context(catalog).await;
        let batches = ctx
            .sql("SELECT paimon.default.abs(1), local_math(-41)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            ScalarValue::Int64(Some(101))
        );
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(1), 0).unwrap(),
            ScalarValue::Int64(Some(42))
        );
    }

    #[tokio::test]
    async fn explicit_rest_function_and_unknown_function_preserve_permission_errors() {
        let catalog = Arc::new(MockCatalog::new());
        catalog
            .denied_functions
            .lock()
            .unwrap()
            .extend(["abs".to_string(), "private_function".to_string()]);
        let ctx = make_sql_context(catalog).await;
        for sql in ["SELECT paimon.default.abs(1)", "SELECT private_function(1)"] {
            let error = ctx.sql(sql).await.unwrap_err().to_string();
            assert!(
                error.contains("Forbidden: cannot access function"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn bare_rest_sql_function_is_expanded() {
        let catalog = Arc::new(MockCatalog::new());
        add_plus_one_function(&catalog);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT plus_one(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn rest_sql_function_normalizes_call_identifiers() {
        let catalog = Arc::new(MockCatalog::new());
        add_plus_one_function(&catalog);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT PAIMON.DEFAULT.PLUS_ONE(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn rest_sql_function_accepts_outer_column_argument() {
        let catalog = Arc::new(MockCatalog::new());
        add_plus_one_function(&catalog);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT plus_one(x) AS answer FROM (VALUES (41)) AS t(x)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn fully_qualified_rest_sql_function_is_expanded() {
        let catalog = Arc::new(MockCatalog::new());
        add_plus_one_function(&catalog);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT paimon.default.plus_one(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn regex_operators_preserve_stored_sql_and_existing_null_definitions() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(
            &catalog,
            "null_pattern",
            "CAST(x AS VARCHAR) RLIKE NULL",
            true,
        );
        add_bigint_view(
            &catalog,
            "default",
            "null_view",
            "SELECT CAST('abc' RLIKE NULL AS BIGINT) AS answer",
        );
        let ctx = make_sql_context(catalog.clone()).await;
        ctx.sql("CREATE VIEW regex_view AS SELECT 'abc' RLIKE '^a' AS flag")
            .await
            .unwrap();
        let view = catalog
            .get_view(&Identifier::new("default", "regex_view"))
            .await
            .unwrap();
        assert!(view.query_for("spark").contains("RLIKE"));
        assert!(!view.query_for("spark").contains(" ~ "));
        for sql in [
            "SELECT flag FROM regex_view",
            "SELECT null_pattern(1) IS NULL",
            "SELECT answer IS NULL FROM null_view",
        ] {
            let rows = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            assert_eq!(
                ScalarValue::try_from_array(rows[0].column(0), 0).unwrap(),
                ScalarValue::Boolean(Some(true)),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn rest_sql_function_result_is_cast_to_declared_type() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "narrow_body", "CAST(x AS INT)", true);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT narrow_body(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 41);
    }

    #[tokio::test]
    async fn rest_sql_function_normalizes_definition_parameters() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "uppercase_parameter", "X + 1", true);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT uppercase_parameter(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn rest_sql_function_preserves_quoted_metadata_parameter() {
        let catalog = Arc::new(MockCatalog::new());
        let input_params: Vec<PaimonDataField> = serde_json::from_value(serde_json::json!([
            {"id": 0, "name": "X", "type": "BIGINT"}
        ]))
        .unwrap();
        let return_params: Vec<PaimonDataField> = serde_json::from_value(serde_json::json!([
            {"id": 0, "name": "result", "type": "BIGINT"}
        ]))
        .unwrap();
        catalog.add_function(paimon::catalog::Function::new(
            Identifier::new("default", "quoted_parameter"),
            Some(input_params),
            Some(return_params),
            true,
            HashMap::from([(
                "datafusion".to_string(),
                paimon::catalog::FunctionDefinition::Sql {
                    definition: "\"X\" + 1".to_string(),
                },
            )]),
            None,
            HashMap::new(),
        ));
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT quoted_parameter(41) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn rest_sql_function_is_expanded_in_explain() {
        let catalog = Arc::new(MockCatalog::new());
        add_plus_one_function(&catalog);
        let ctx = make_sql_context(catalog).await;

        ctx.sql("EXPLAIN SELECT plus_one(1)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn rest_sql_function_is_expanded_in_time_travel_query() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut options = paimon::Options::new();
        options.set(
            paimon::CatalogOptions::WAREHOUSE,
            temp_dir.path().to_string_lossy(),
        );
        let storage_catalog = Arc::new(paimon::FileSystemCatalog::new(options).unwrap());
        let mut setup = SQLContext::new();
        setup
            .register_catalog("paimon", storage_catalog.clone())
            .await
            .unwrap();
        setup
            .sql("CREATE TABLE paimon.default.time_travel_source (id INT)")
            .await
            .unwrap();
        setup
            .sql("INSERT INTO paimon.default.time_travel_source VALUES (41)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let catalog = Arc::new(MockCatalog::new());
        *catalog.existing_table.lock().unwrap() = Some(
            storage_catalog
                .get_table(&Identifier::new("default", "time_travel_source"))
                .await
                .unwrap(),
        );
        add_plus_one_function(&catalog);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql(
                "SELECT plus_one(id) AS answer \
                 FROM time_travel_source VERSION AS OF 1",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn rest_sql_function_rejects_undeclared_identifiers() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "captures_column", "x + y", true);
        let ctx = make_sql_context(catalog).await;

        let error = ctx
            .sql("SELECT captures_column(41)")
            .await
            .unwrap_err()
            .to_string();

        assert!(
            error.contains("undeclared identifier 'y'"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn non_deterministic_rest_sql_function_is_rejected() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "unsafe_plus_one", "x + 1", false);
        let ctx = make_sql_context(catalog).await;

        let error = ctx
            .sql("SELECT unsafe_plus_one(41)")
            .await
            .unwrap_err()
            .to_string();

        assert!(
            error.contains("non-deterministic"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn rest_sql_function_without_single_return_is_rejected() {
        let catalog = Arc::new(MockCatalog::new());
        let input_params: Vec<PaimonDataField> = serde_json::from_value(serde_json::json!([
            {"id": 0, "name": "x", "type": "BIGINT"}
        ]))
        .unwrap();
        catalog.add_function(paimon::catalog::Function::new(
            Identifier::new("default", "missing_return"),
            Some(input_params),
            None,
            true,
            HashMap::from([(
                "datafusion".to_string(),
                paimon::catalog::FunctionDefinition::Sql {
                    definition: "x + 1".to_string(),
                },
            )]),
            None,
            HashMap::new(),
        ));
        let ctx = make_sql_context(catalog).await;

        let error = ctx
            .sql("SELECT missing_return(41)")
            .await
            .unwrap_err()
            .to_string();

        assert!(
            error.contains("exactly one return parameter"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn nested_rest_sql_functions_are_expanded() {
        let catalog = Arc::new(MockCatalog::new());
        add_plus_one_function(&catalog);
        add_unary_sql_function(&catalog, "plus_two", "plus_one(x) + 1", true);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT plus_two(40) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn nested_rest_sql_function_binds_to_owning_database() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "plus_one", "x + 100", true);
        add_unary_sql_function_in_database(&catalog, "other", "plus_one", "x + 1", true);
        add_unary_sql_function_in_database(&catalog, "other", "plus_two", "plus_one(x) + 1", true);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT paimon.other.plus_two(40) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn nested_rest_sql_function_normalizes_owning_database_reference() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "plus_one", "x + 100", true);
        add_unary_sql_function_in_database(&catalog, "other", "plus_one", "x + 1", true);
        add_unary_sql_function_in_database(&catalog, "other", "plus_two", "PLUS_ONE(x) + 1", true);
        let ctx = make_sql_context(catalog).await;

        let batches = ctx
            .sql("SELECT paimon.other.plus_two(40) AS answer")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let answers = batches[0]
            .column_by_name("answer")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
    }

    #[tokio::test]
    async fn recursive_rest_sql_functions_are_rejected() {
        let catalog = Arc::new(MockCatalog::new());
        add_unary_sql_function(&catalog, "cycle_first", "cycle_second(x)", true);
        add_unary_sql_function(&catalog, "cycle_second", "cycle_first(x)", true);
        let ctx = make_sql_context(catalog).await;

        let error = ctx
            .sql("SELECT cycle_first(1)")
            .await
            .unwrap_err()
            .to_string();

        assert!(error.contains("recursive"), "unexpected error: {error}");
    }

    #[tokio::test]
    async fn branching_rest_sql_function_expansion_is_bounded() {
        let catalog = Arc::new(MockCatalog::new());
        for index in 0..3 {
            let next = index + 1;
            add_unary_sql_function(
                &catalog,
                &format!("f{index}"),
                &format!("f{next}(x) + f{next}(x)"),
                true,
            );
        }
        add_unary_sql_function(&catalog, "f3", "x", true);
        let ctx = make_sql_context(catalog).await;
        let statement = Parser::parse_sql(&GenericDialect {}, "SELECT f0(1)")
            .unwrap()
            .remove(0);

        let error = crate::sql_function::expand_statement_with_budget(
            &ctx.ctx.state(),
            statement,
            &ctx.catalogs,
            &ctx.current_catalog_name(),
            "default",
            4,
        )
        .await
        .unwrap_err()
        .to_string();

        assert!(
            error.contains("expansion budget"),
            "unexpected error: {error}"
        );
    }

    // ==================== register_catalog_with_default_db tests ====================

    /// Counts get/create_database calls so tests can assert whether the default-db
    /// init path fired. `get_database` returns `Unsupported` rather than
    /// `DatabaseNotExist` so that *not* skipping the probe surfaces as a hard error
    /// (mimics a "Forbidden: DESCRIBE on DATABASE default" failure).
    struct ProbeTrackingCatalog {
        get_calls: std::sync::atomic::AtomicUsize,
        create_calls: std::sync::atomic::AtomicUsize,
        get_view_calls: std::sync::atomic::AtomicUsize,
        table_identifiers: std::sync::Mutex<Vec<String>>,
    }

    impl ProbeTrackingCatalog {
        fn new() -> Self {
            Self {
                get_calls: std::sync::atomic::AtomicUsize::new(0),
                create_calls: std::sync::atomic::AtomicUsize::new(0),
                get_view_calls: std::sync::atomic::AtomicUsize::new(0),
                table_identifiers: std::sync::Mutex::new(Vec::new()),
            }
        }
        fn get_count(&self) -> usize {
            self.get_calls.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn create_count(&self) -> usize {
            self.create_calls.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn get_view_count(&self) -> usize {
            self.get_view_calls
                .load(std::sync::atomic::Ordering::SeqCst)
        }
        fn table_identifiers(&self) -> Vec<String> {
            self.table_identifiers.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl Catalog for ProbeTrackingCatalog {
        async fn list_databases(&self) -> paimon::Result<Vec<String>> {
            Ok(vec![])
        }
        async fn create_database(
            &self,
            _name: &str,
            _ignore_if_exists: bool,
            _properties: HashMap<String, String>,
        ) -> paimon::Result<()> {
            self.create_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn get_database(&self, name: &str) -> paimon::Result<Database> {
            self.get_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if name == "analytics" {
                return Ok(Database::new(name.to_string(), HashMap::new(), None));
            }
            Err(paimon::Error::Unsupported {
                message: "simulated Forbidden".to_string(),
            })
        }
        async fn drop_database(
            &self,
            _name: &str,
            _ignore_if_not_exists: bool,
            _cascade: bool,
        ) -> paimon::Result<()> {
            Ok(())
        }
        async fn get_table(&self, identifier: &Identifier) -> paimon::Result<Table> {
            self.table_identifiers
                .lock()
                .unwrap()
                .push(identifier.to_string());
            Err(paimon::Error::TableNotExist {
                full_name: identifier.to_string(),
            })
        }
        async fn list_tables(&self, _database_name: &str) -> paimon::Result<Vec<String>> {
            Ok(vec![])
        }
        async fn create_table(
            &self,
            _identifier: &Identifier,
            _creation: PaimonSchema,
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

        async fn get_view(
            &self,
            _identifier: &Identifier,
        ) -> paimon::Result<paimon::catalog::View> {
            self.get_view_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(paimon::Error::RestApi {
                source: paimon::api::RestError::Forbidden {
                    message: "view access is forbidden".to_string(),
                },
            })
        }
    }

    #[tokio::test]
    async fn register_catalog_with_none_skips_default_db_probe() {
        let catalog = Arc::new(ProbeTrackingCatalog::new());
        let mut ctx = SQLContext::new();
        ctx.register_catalog_with_default_db("paimon", catalog.clone(), None)
            .await
            .expect("None must skip probe so Forbidden-shaped error never fires");
        assert_eq!(catalog.get_count(), 0, "get_database must not be called");
        assert_eq!(
            catalog.create_count(),
            0,
            "create_database must not be called"
        );
        // Current catalog still set; current database left unchanged.
        assert_eq!(
            ctx.ctx().state().config().options().catalog.default_catalog,
            "paimon"
        );
    }

    #[tokio::test]
    async fn register_catalog_with_some_default_propagates_probe_error() {
        let catalog = Arc::new(ProbeTrackingCatalog::new());
        let mut ctx = SQLContext::new();
        let err = ctx
            .register_catalog_with_default_db("paimon", catalog.clone(), Some("default"))
            .await
            .expect_err("non-DatabaseNotExist error from get_database must propagate");
        assert!(
            err.to_string().contains("simulated Forbidden"),
            "unexpected error: {err}"
        );
        assert_eq!(catalog.get_count(), 1);
        assert_eq!(catalog.create_count(), 0);
    }

    #[tokio::test]
    async fn register_catalog_with_some_empty_string_is_rejected() {
        // Footgun guard: raw Rust callers could pass `Some("")` and silently probe
        // `get_database("")`. Reject at the API boundary; tell them to use `None` instead.
        let catalog = Arc::new(ProbeTrackingCatalog::new());
        let mut ctx = SQLContext::new();
        let err = ctx
            .register_catalog_with_default_db("paimon", catalog.clone(), Some(""))
            .await
            .expect_err("empty default_db must be rejected at the API");
        assert!(
            err.to_string().contains("must not be empty"),
            "unexpected error: {err}"
        );
        assert_eq!(
            catalog.get_count(),
            0,
            "guard must short-circuit before any catalog call"
        );
    }

    #[tokio::test]
    async fn register_catalog_with_none_table_function_resolves_bare_name_to_literal_default() {
        // Documents the fallback in register_table_functions: `default_db.unwrap_or("default")`.
        // When the caller opts out of default-db init, bare table names inside built-in TVFs
        // (vector_search / full_text_search) still resolve against the literal namespace
        // `"default"` — so a caller using `None` MUST use fully-qualified names with these
        // functions or they'll hit a `default.<name>` lookup that may not exist / be readable.
        let catalog = Arc::new(ProbeTrackingCatalog::new());
        let mut ctx = SQLContext::new();
        ctx.register_catalog_with_default_db("paimon", catalog, None)
            .await
            .unwrap();

        let err = ctx
            .sql("SELECT * FROM vector_search('bare', 'col', '[1.0]', 1)")
            .await
            .expect_err("bare name must error out — no `default.bare` table in mock catalog");
        let msg = err.to_string();
        assert!(
            msg.contains("default") && msg.contains("bare"),
            "error must surface the fallback 'default' namespace + bare name, got: {msg}"
        );
    }

    #[tokio::test]
    async fn registered_table_function_skips_view_lookup_during_relation_preload() {
        let catalog = Arc::new(ProbeTrackingCatalog::new());
        let mut ctx = SQLContext::new();
        ctx.register_catalog_with_default_db("paimon", catalog.clone(), None)
            .await
            .unwrap();
        ctx.set_current_database("analytics").await.unwrap();

        let _ = ctx
            .sql(
                "SELECT *
                 FROM vector_search(
                   'paimon.analytics.documents',
                   'embedding',
                   '[0.1, 0.2]',
                   3
                 )",
            )
            .await
            .expect_err("the target table is intentionally absent");

        assert_eq!(
            catalog.table_identifiers(),
            vec![
                "analytics.vector_search",
                "analytics.documents"
            ],
            "DataFusion may preload the UDTF name, then the function must resolve its table argument"
        );
        assert_eq!(
            catalog.get_view_count(),
            0,
            "registered table functions must not be resolved as REST catalog views"
        );
    }

    #[tokio::test]
    async fn register_catalog_default_wrapper_uses_default_db() {
        // The bare register_catalog() must delegate with Some("default"), so the
        // probe fires and Forbidden propagates — same as Some("default") above.
        let catalog = Arc::new(ProbeTrackingCatalog::new());
        let mut ctx = SQLContext::new();
        assert!(ctx
            .register_catalog("paimon", catalog.clone())
            .await
            .is_err());
        assert_eq!(catalog.get_count(), 1);
    }

    #[tokio::test]
    async fn single_table_wildcard_resolves_database_once() {
        let catalog = Arc::new(ProbeTrackingCatalog::new());
        let mut ctx = SQLContext::new();
        ctx.register_catalog_with_default_db("paimon", catalog.clone(), None)
            .await
            .unwrap();
        ctx.sql("CREATE TEMPORARY TABLE paimon.analytics.source AS SELECT 1 AS id")
            .await
            .unwrap();

        let before = catalog.get_count();
        ctx.sql("SELECT * FROM paimon.analytics.source")
            .await
            .unwrap();
        assert_eq!(catalog.get_count(), before + 1);
    }

    fn assert_sql_type_to_paimon(
        sql_type: datafusion::sql::sqlparser::ast::DataType,
        expected: PaimonDataType,
    ) {
        assert_eq!(
            sql_data_type_to_paimon_type(&sql_type, true).unwrap(),
            expected
        );
    }

    // ==================== sql_data_type_to_paimon_type tests ====================

    #[test]
    fn test_sql_type_boolean() {
        use datafusion::sql::sqlparser::ast::DataType as SqlType;
        assert_sql_type_to_paimon(
            SqlType::Boolean,
            PaimonDataType::Boolean(BooleanType::new()),
        );
    }

    #[test]
    fn test_sql_type_integers() {
        use datafusion::sql::sqlparser::ast::DataType as SqlType;
        assert_sql_type_to_paimon(
            SqlType::TinyInt(None),
            PaimonDataType::TinyInt(TinyIntType::new()),
        );
        assert_sql_type_to_paimon(
            SqlType::SmallInt(None),
            PaimonDataType::SmallInt(SmallIntType::new()),
        );
        assert_sql_type_to_paimon(SqlType::Int(None), PaimonDataType::Int(IntType::new()));
        assert_sql_type_to_paimon(SqlType::Integer(None), PaimonDataType::Int(IntType::new()));
        assert_sql_type_to_paimon(
            SqlType::BigInt(None),
            PaimonDataType::BigInt(BigIntType::new()),
        );
    }

    #[test]
    fn test_sql_type_floats() {
        use datafusion::sql::sqlparser::ast::{DataType as SqlType, ExactNumberInfo};
        assert_sql_type_to_paimon(
            SqlType::Float(ExactNumberInfo::None),
            PaimonDataType::Float(FloatType::new()),
        );
        assert_sql_type_to_paimon(SqlType::Real, PaimonDataType::Float(FloatType::new()));
        assert_sql_type_to_paimon(
            SqlType::DoublePrecision,
            PaimonDataType::Double(DoubleType::new()),
        );
    }

    #[test]
    fn test_sql_type_string_variants() {
        use datafusion::sql::sqlparser::ast::{CharacterLength, DataType as SqlType};
        for sql_type in [SqlType::Varchar(None), SqlType::Text, SqlType::String(None)] {
            assert_sql_type_to_paimon(
                sql_type.clone(),
                PaimonDataType::VarChar(
                    VarCharType::with_nullable(true, VarCharType::MAX_LENGTH).unwrap(),
                ),
            );
        }
        assert_sql_type_to_paimon(
            SqlType::Char(Some(CharacterLength::IntegerLength {
                length: 7,
                unit: None,
            })),
            PaimonDataType::Char(CharType::with_nullable(true, 7).unwrap()),
        );
        assert_sql_type_to_paimon(
            SqlType::Varchar(Some(CharacterLength::IntegerLength {
                length: 42,
                unit: None,
            })),
            PaimonDataType::VarChar(VarCharType::with_nullable(true, 42).unwrap()),
        );
    }

    #[test]
    fn test_sql_type_binary() {
        use datafusion::sql::sqlparser::ast::{BinaryLength, DataType as SqlType};
        assert_sql_type_to_paimon(
            SqlType::Bytea,
            PaimonDataType::VarBinary(
                VarBinaryType::try_new(true, VarBinaryType::MAX_LENGTH).unwrap(),
            ),
        );
        assert_sql_type_to_paimon(
            SqlType::Binary(Some(8)),
            PaimonDataType::Binary(BinaryType::with_nullable(true, 8).unwrap()),
        );
        assert_sql_type_to_paimon(
            SqlType::Varbinary(Some(BinaryLength::IntegerLength { length: 32 })),
            PaimonDataType::VarBinary(VarBinaryType::try_new(true, 32).unwrap()),
        );
    }

    #[test]
    fn test_sql_type_variant() {
        use datafusion::sql::sqlparser::ast::{DataType as SqlType, Ident, ObjectName};
        assert_sql_type_to_paimon(
            SqlType::Custom(ObjectName::from(Ident::new("VARIANT")), vec![]),
            PaimonDataType::Variant(VariantType::new()),
        );
    }

    #[test]
    fn test_sql_type_date() {
        use datafusion::sql::sqlparser::ast::DataType as SqlType;
        assert_sql_type_to_paimon(SqlType::Date, PaimonDataType::Date(DateType::new()));
    }

    #[test]
    fn test_sql_type_timestamp_default() {
        use datafusion::sql::sqlparser::ast::{DataType as SqlType, TimezoneInfo};
        assert_sql_type_to_paimon(
            SqlType::Timestamp(None, TimezoneInfo::None),
            PaimonDataType::Timestamp(TimestampType::with_nullable(true, 3).unwrap()),
        );
    }

    #[test]
    fn test_sql_type_timestamp_with_precision() {
        use datafusion::sql::sqlparser::ast::{DataType as SqlType, TimezoneInfo};
        assert_sql_type_to_paimon(
            SqlType::Timestamp(Some(0), TimezoneInfo::None),
            PaimonDataType::Timestamp(TimestampType::with_nullable(true, 0).unwrap()),
        );
        assert_sql_type_to_paimon(
            SqlType::Timestamp(Some(3), TimezoneInfo::None),
            PaimonDataType::Timestamp(TimestampType::with_nullable(true, 3).unwrap()),
        );
        assert_sql_type_to_paimon(
            SqlType::Timestamp(Some(6), TimezoneInfo::None),
            PaimonDataType::Timestamp(TimestampType::with_nullable(true, 6).unwrap()),
        );
        assert_sql_type_to_paimon(
            SqlType::Timestamp(Some(9), TimezoneInfo::None),
            PaimonDataType::Timestamp(TimestampType::with_nullable(true, 9).unwrap()),
        );
    }

    #[test]
    fn test_sql_type_timestamp_with_tz() {
        use datafusion::sql::sqlparser::ast::{DataType as SqlType, TimezoneInfo};
        assert_sql_type_to_paimon(
            SqlType::Timestamp(None, TimezoneInfo::WithTimeZone),
            PaimonDataType::LocalZonedTimestamp(
                LocalZonedTimestampType::with_nullable(true, 3).unwrap(),
            ),
        );
    }

    #[test]
    fn test_sql_type_decimal() {
        use datafusion::sql::sqlparser::ast::{DataType as SqlType, ExactNumberInfo};
        assert_sql_type_to_paimon(
            SqlType::Decimal(ExactNumberInfo::PrecisionAndScale(18, 2)),
            PaimonDataType::Decimal(DecimalType::with_nullable(true, 18, 2).unwrap()),
        );
        assert_sql_type_to_paimon(
            SqlType::Decimal(ExactNumberInfo::Precision(10)),
            PaimonDataType::Decimal(DecimalType::with_nullable(true, 10, 0).unwrap()),
        );
        assert_sql_type_to_paimon(
            SqlType::Decimal(ExactNumberInfo::None),
            PaimonDataType::Decimal(DecimalType::with_nullable(true, 10, 0).unwrap()),
        );
    }

    #[test]
    fn test_sql_type_unsupported() {
        use datafusion::sql::sqlparser::ast::DataType as SqlType;
        assert!(sql_data_type_to_paimon_type(&SqlType::Regclass, true).is_err());
    }

    #[test]
    fn test_sql_type_array() {
        use datafusion::sql::sqlparser::ast::{ArrayElemTypeDef, DataType as SqlType};
        assert_sql_type_to_paimon(
            SqlType::Array(ArrayElemTypeDef::AngleBracket(Box::new(SqlType::Int(None)))),
            PaimonDataType::Array(PaimonArrayType::with_nullable(
                true,
                PaimonDataType::Int(IntType::new()),
            )),
        );
    }

    #[test]
    fn test_sql_type_array_no_element() {
        use datafusion::sql::sqlparser::ast::{ArrayElemTypeDef, DataType as SqlType};
        assert!(
            sql_data_type_to_paimon_type(&SqlType::Array(ArrayElemTypeDef::None), true).is_err()
        );
    }

    #[test]
    fn test_sql_type_map() {
        use datafusion::sql::sqlparser::ast::DataType as SqlType;
        assert_sql_type_to_paimon(
            SqlType::Map(
                Box::new(SqlType::Varchar(None)),
                Box::new(SqlType::Int(None)),
            ),
            PaimonDataType::Map(PaimonMapType::with_nullable(
                true,
                PaimonDataType::VarChar(
                    VarCharType::with_nullable(false, VarCharType::MAX_LENGTH).unwrap(),
                ),
                PaimonDataType::Int(IntType::new()),
            )),
        );
    }

    #[test]
    fn test_sql_type_struct() {
        use datafusion::sql::sqlparser::ast::{
            DataType as SqlType, Ident, StructBracketKind, StructField,
        };
        assert_sql_type_to_paimon(
            SqlType::Struct(
                vec![
                    StructField {
                        field_name: Some(Ident::new("name")),
                        field_type: SqlType::Varchar(None),
                        options: None,
                    },
                    StructField {
                        field_name: Some(Ident::new("age")),
                        field_type: SqlType::Int(None),
                        options: None,
                    },
                ],
                StructBracketKind::AngleBrackets,
            ),
            PaimonDataType::Row(PaimonRowType::with_nullable(
                true,
                vec![
                    PaimonDataField::new(
                        0,
                        "name".to_string(),
                        PaimonDataType::VarChar(
                            VarCharType::with_nullable(true, VarCharType::MAX_LENGTH).unwrap(),
                        ),
                    ),
                    PaimonDataField::new(1, "age".to_string(), PaimonDataType::Int(IntType::new())),
                ],
            )),
        );
    }

    // ==================== resolve_table_name tests ====================

    #[tokio::test]
    async fn test_resolve_three_part_name() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        let dialect = GenericDialect {};
        let stmts = Parser::parse_sql(&dialect, "SELECT * FROM paimon.mydb.mytable").unwrap();
        if let Statement::Query(q) = &stmts[0] {
            if let datafusion::sql::sqlparser::ast::SetExpr::Select(sel) = q.body.as_ref() {
                if let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } =
                    &sel.from[0].relation
                {
                    let id = sql_context.resolve_table_name(name).unwrap();
                    assert_eq!(id.database(), "mydb");
                    assert_eq!(id.object(), "mytable");
                }
            }
        }
    }

    #[tokio::test]
    async fn test_resolve_two_part_name() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        let dialect = GenericDialect {};
        let stmts = Parser::parse_sql(&dialect, "SELECT * FROM mydb.mytable").unwrap();
        if let Statement::Query(q) = &stmts[0] {
            if let datafusion::sql::sqlparser::ast::SetExpr::Select(sel) = q.body.as_ref() {
                if let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } =
                    &sel.from[0].relation
                {
                    let id = sql_context.resolve_table_name(name).unwrap();
                    assert_eq!(id.database(), "mydb");
                    assert_eq!(id.object(), "mytable");
                }
            }
        }
    }

    #[tokio::test]
    async fn test_resolve_wrong_catalog_name() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        let dialect = GenericDialect {};
        let stmts = Parser::parse_sql(&dialect, "SELECT * FROM other.mydb.mytable").unwrap();
        if let Statement::Query(q) = &stmts[0] {
            if let datafusion::sql::sqlparser::ast::SetExpr::Select(sel) = q.body.as_ref() {
                if let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } =
                    &sel.from[0].relation
                {
                    let err = sql_context.resolve_table_name(name).unwrap_err();
                    assert!(err.to_string().contains("Unknown catalog"));
                }
            }
        }
    }

    #[tokio::test]
    async fn test_resolve_single_part_name_uses_default_schema() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        let dialect = GenericDialect {};
        let stmts = Parser::parse_sql(&dialect, "SELECT * FROM mytable").unwrap();
        if let Statement::Query(q) = &stmts[0] {
            if let datafusion::sql::sqlparser::ast::SetExpr::Select(sel) = q.body.as_ref() {
                if let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } =
                    &sel.from[0].relation
                {
                    let id = sql_context.resolve_table_name(name).unwrap();
                    assert_eq!(id.database(), "default");
                    assert_eq!(id.object(), "mytable");
                }
            }
        }
    }

    // ==================== extract_options tests ====================

    #[test]
    fn test_extract_options_none() {
        let opts = extract_options(&CreateTableOptions::None).unwrap();
        assert!(opts.is_empty());
    }

    #[test]
    fn test_extract_options_with_kv() {
        // Parse a CREATE TABLE with WITH options to get a real CreateTableOptions
        let dialect = GenericDialect {};
        let stmts =
            Parser::parse_sql(&dialect, "CREATE TABLE t (id INT) WITH ('bucket' = '4')").unwrap();
        if let Statement::CreateTable(ct) = &stmts[0] {
            let opts = extract_options(&ct.table_options).unwrap();
            assert_eq!(opts.len(), 1);
            assert_eq!(opts[0].0, "bucket");
            assert_eq!(opts[0].1, "4");
        } else {
            panic!("expected CreateTable");
        }
    }

    // ==================== SQLContext::sql integration tests ====================

    #[tokio::test]
    async fn test_create_table_basic() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("CREATE TABLE mydb.t1 (id INT NOT NULL, name VARCHAR, PRIMARY KEY (id))")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::CreateTable {
            identifier,
            schema,
            ignore_if_exists,
        } = &calls[0]
        {
            assert_eq!(identifier.database(), "mydb");
            assert_eq!(identifier.object(), "t1");
            assert!(!ignore_if_exists);
            assert_eq!(schema.primary_keys(), &["id"]);
        } else {
            panic!("expected CreateTable call");
        }
    }

    #[tokio::test]
    async fn test_create_table_column_primary_key() {
        for (column, expected) in [("ID", "id"), ("\"ID\"", "ID")] {
            let catalog = Arc::new(MockCatalog::new());
            let sql_context = make_sql_context(catalog.clone()).await;

            for definition in [
                format!("{column} INT PRIMARY KEY, name VARCHAR"),
                format!("{column} INT, name VARCHAR, PRIMARY KEY ({column})"),
            ] {
                sql_context
                    .sql(&format!("CREATE TABLE mydb.t1 ({definition})"))
                    .await
                    .unwrap();
            }

            let calls = catalog.take_calls();
            let [CatalogCall::CreateTable { schema: inline, .. }, CatalogCall::CreateTable { schema: table, .. }] =
                calls.as_slice()
            else {
                panic!("expected two CreateTable calls, got {calls:?}");
            };
            assert_eq!(inline.primary_keys(), [expected]);
            assert_eq!(inline.primary_keys(), table.primary_keys());
            assert_eq!(inline.fields(), table.fields());
        }
    }

    #[tokio::test]
    async fn test_create_table_composite_primary_key() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;
        sql_context
            .sql("CREATE TABLE mydb.t1 (a INT, b INT, PRIMARY KEY (a, b))")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        let [CatalogCall::CreateTable { schema, .. }] = calls.as_slice() else {
            panic!("expected one CreateTable call, got {calls:?}");
        };
        assert_eq!(schema.primary_keys(), ["a", "b"]);
    }

    #[tokio::test]
    async fn test_create_table_rejects_multiple_primary_keys() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        for definition in [
            "a INT PRIMARY KEY, b INT PRIMARY KEY",
            "a INT PRIMARY KEY, b INT, PRIMARY KEY (b)",
            "a INT, b INT, PRIMARY KEY (a), PRIMARY KEY (b)",
        ] {
            let err = sql_context
                .sql(&format!("CREATE TABLE mydb.t1 ({definition})"))
                .await
                .unwrap_err();
            assert!(err.to_string().contains("Multiple primary keys"), "{err}");
            assert!(catalog.take_calls().is_empty());
        }
    }

    #[tokio::test]
    async fn test_create_table_normalizes_schema_identifiers() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql(
                "CREATE TABLE mydb.t1 (
                    ID INT NOT NULL,
                    PART STRING,
                    PRIMARY KEY (ID)
                ) PARTITIONED BY (PART)",
            )
            .await
            .unwrap();

        let calls = catalog.take_calls();
        let [CatalogCall::CreateTable { schema, .. }] = calls.as_slice() else {
            panic!("expected one CreateTable call, got {calls:?}");
        };
        let field_names: Vec<&str> = schema.fields().iter().map(|field| field.name()).collect();
        assert_eq!(field_names, ["id", "part"]);
        assert_eq!(schema.primary_keys(), ["id"]);
        assert_eq!(schema.partition_keys(), ["part"]);
    }

    #[tokio::test]
    async fn test_create_table_preserves_quoted_schema_identifiers() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("CREATE TABLE mydb.t1 (\"ID\" INT NOT NULL, PRIMARY KEY (\"ID\"))")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        let [CatalogCall::CreateTable { schema, .. }] = calls.as_slice() else {
            panic!("expected one CreateTable call, got {calls:?}");
        };
        assert_eq!(schema.fields()[0].name(), "ID");
        assert_eq!(schema.primary_keys(), ["ID"]);
    }

    #[tokio::test]
    async fn test_create_table_if_not_exists() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("CREATE TABLE IF NOT EXISTS mydb.t1 (id INT)")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::CreateTable {
            ignore_if_exists, ..
        } = &calls[0]
        {
            assert!(ignore_if_exists);
        } else {
            panic!("expected CreateTable call");
        }
    }

    #[tokio::test]
    async fn test_create_table_with_options() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("CREATE TABLE mydb.t1 (id INT) WITH ('bucket' = '4', 'file.format' = 'parquet')")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::CreateTable { schema, .. } = &calls[0] {
            let opts = schema.options();
            assert_eq!(opts.get("bucket").unwrap(), "4");
            assert_eq!(opts.get("file.format").unwrap(), "parquet");
        } else {
            panic!("expected CreateTable call");
        }
    }

    #[tokio::test]
    async fn test_create_table_three_part_name() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("CREATE TABLE paimon.mydb.t1 (id INT)")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        if let CatalogCall::CreateTable { identifier, .. } = &calls[0] {
            assert_eq!(identifier.database(), "mydb");
            assert_eq!(identifier.object(), "t1");
        } else {
            panic!("expected CreateTable call");
        }
    }

    #[tokio::test]
    async fn test_create_table_blob_type_preserved() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("CREATE TABLE mydb.t1 (id INT, payload BLOB NOT NULL) WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true')")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::CreateTable { schema, .. } = &calls[0] {
            assert_eq!(schema.fields().len(), 2);
            assert!(matches!(
                schema.fields()[1].data_type(),
                PaimonDataType::Blob(_)
            ));
            assert!(!schema.fields()[1].data_type().is_nullable());
        } else {
            panic!("expected CreateTable call");
        }
    }

    #[tokio::test]
    async fn test_create_table_blob_comment_directives() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql(
                "CREATE TABLE mydb.t1 (\
                 id INT, \
                 photo BYTES COMMENT '__BLOB_FIELD; raw photo', \
                 thumb BINARY COMMENT '__BLOB_DESCRIPTOR_FIELD', \
                 preview VARBINARY COMMENT '__BLOB_VIEW_FIELD; preview ref'\
                 ) WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true')",
            )
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::CreateTable { schema, .. } = &calls[0] {
            assert!(matches!(
                schema.fields()[1].data_type(),
                PaimonDataType::Blob(_)
            ));
            assert!(matches!(
                schema.fields()[2].data_type(),
                PaimonDataType::Blob(_)
            ));
            assert!(matches!(
                schema.fields()[3].data_type(),
                PaimonDataType::Blob(_)
            ));
            assert_eq!(schema.fields()[1].description(), Some("raw photo"));
            assert_eq!(schema.fields()[2].description(), None);
            assert_eq!(schema.fields()[3].description(), Some("preview ref"));
            assert_eq!(
                schema.options().get("blob-field").map(String::as_str),
                Some("photo")
            );
            assert_eq!(
                schema
                    .options()
                    .get("blob-descriptor-field")
                    .map(String::as_str),
                Some("thumb")
            );
            assert_eq!(
                schema.options().get("blob-view-field").map(String::as_str),
                Some("preview")
            );
        } else {
            panic!("expected CreateTable call");
        }
    }

    #[tokio::test]
    async fn test_alter_table_add_column() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE mydb.t1 ADD COLUMN AGE INT")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::AlterTable {
            identifier,
            changes,
            ..
        } = &calls[0]
        {
            assert_eq!(identifier.database(), "mydb");
            assert_eq!(identifier.object(), "t1");
            assert_eq!(changes.len(), 1);
            assert!(
                matches!(&changes[0], SchemaChange::AddColumn { field_names, .. } if field_names.first().map(String::as_str) == Some("age"))
            );
        } else {
            panic!("expected AlterTable call");
        }
    }

    #[tokio::test]
    async fn test_alter_table_set_options() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql(
                "ALTER TABLE mydb.t1 SET (\
                 'snapshot.num-retained.min' = '5', \
                 'snapshot.num-retained.max' = '10'\
                 )",
            )
            .await
            .unwrap();

        let calls = catalog.take_calls();
        let [CatalogCall::AlterTable { changes, .. }] = calls.as_slice() else {
            panic!("expected one AlterTable call, got {calls:?}");
        };
        assert_eq!(
            changes,
            &[
                SchemaChange::set_option("snapshot.num-retained.min".to_string(), "5".to_string()),
                SchemaChange::set_option("snapshot.num-retained.max".to_string(), "10".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn test_alter_table_add_blob_column() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE mydb.t1 ADD COLUMN payload BLOB")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::AlterTable { changes, .. } = &calls[0] {
            assert_eq!(changes.len(), 1);
            assert!(matches!(
                &changes[0],
                SchemaChange::AddColumn {
                    field_names,
                    data_type,
                    ..
                } if field_names.first().map(String::as_str) == Some("payload") && matches!(data_type, PaimonDataType::Blob(_))
            ));
        } else {
            panic!("expected AlterTable call");
        }
    }

    #[tokio::test]
    async fn test_alter_table_add_blob_comment_directive_passes_core_input() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE mydb.t1 ADD COLUMN preview BYTES COMMENT '__BLOB_DESCRIPTOR_FIELD; preview descriptor'")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::AlterTable { changes, .. } = &calls[0] {
            assert_eq!(changes.len(), 1);
            assert!(matches!(
                &changes[0],
                SchemaChange::AddColumn {
                    field_names,
                    data_type,
                    comment,
                    ..
                } if field_names.first().map(String::as_str) == Some("preview")
                    && matches!(data_type, PaimonDataType::VarBinary(_))
                    && comment.as_deref() == Some("__BLOB_DESCRIPTOR_FIELD; preview descriptor")
            ));
        } else {
            panic!("expected AlterTable call");
        }
    }

    #[tokio::test]
    async fn test_alter_table_drop_column() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE mydb.t1 DROP COLUMN AGE")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::AlterTable { changes, .. } = &calls[0] {
            assert_eq!(changes.len(), 1);
            assert!(
                matches!(&changes[0], SchemaChange::DropColumn { field_names } if field_names.first().map(String::as_str) == Some("age"))
            );
        } else {
            panic!("expected AlterTable call");
        }
    }

    #[tokio::test]
    async fn test_alter_table_rename_column() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE mydb.t1 RENAME COLUMN OLD_NAME TO NEW_NAME")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::AlterTable { changes, .. } = &calls[0] {
            assert_eq!(changes.len(), 1);
            assert!(matches!(
                &changes[0],
                SchemaChange::RenameColumn { field_names, new_name }
                    if field_names.first().map(String::as_str) == Some("old_name") && new_name == "new_name"
            ));
        } else {
            panic!("expected AlterTable call");
        }
    }

    #[tokio::test]
    async fn test_alter_table_update_column_type_preserves_nullability() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        for sql in [
            "ALTER TABLE mydb.t1 ALTER COLUMN VALUE TYPE BIGINT",
            "ALTER TABLE mydb.t1 ALTER COLUMN VALUE SET DATA TYPE BIGINT",
        ] {
            sql_context.sql(sql).await.unwrap();

            let calls = catalog.take_calls();
            assert_eq!(calls.len(), 1);
            if let CatalogCall::AlterTable { changes, .. } = &calls[0] {
                assert_eq!(changes.len(), 1);
                assert!(matches!(
                    &changes[0],
                    SchemaChange::UpdateColumnType {
                        field_names,
                        new_data_type: PaimonDataType::BigInt(_),
                        keep_nullability: true,
                    } if field_names.first().map(String::as_str) == Some("value")
                ));
            } else {
                panic!("expected AlterTable call");
            }
        }
    }

    #[tokio::test]
    async fn test_alter_table_update_column_nullability() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        for (sql, expected_nullability) in [
            ("ALTER TABLE mydb.t1 ALTER COLUMN VALUE SET NOT NULL", false),
            ("ALTER TABLE mydb.t1 ALTER COLUMN VALUE DROP NOT NULL", true),
        ] {
            sql_context.sql(sql).await.unwrap();

            let calls = catalog.take_calls();
            assert_eq!(calls.len(), 1);
            if let CatalogCall::AlterTable { changes, .. } = &calls[0] {
                assert_eq!(changes.len(), 1);
                assert!(matches!(
                    &changes[0],
                    SchemaChange::UpdateColumnNullability {
                        field_names,
                        new_nullability,
                    } if field_names.first().map(String::as_str) == Some("value")
                        && *new_nullability == expected_nullability
                ));
            } else {
                panic!("expected AlterTable call");
            }
        }
    }

    #[test]
    fn test_alter_table_update_column_type_rejects_using() {
        let statements = Parser::parse_sql(
            &PostgreSqlDialect {},
            "ALTER TABLE mydb.t1 ALTER COLUMN value \
             TYPE BIGINT USING CAST(value AS BIGINT)",
        )
        .unwrap();
        let Statement::AlterTable(alter_table) = &statements[0] else {
            panic!("expected ALTER TABLE statement");
        };
        let AlterTableOperation::AlterColumn { column_name, op } = &alter_table.operations[0]
        else {
            panic!("expected ALTER COLUMN operation");
        };

        let err = alter_column_to_schema_change(column_name, op, true).unwrap_err();

        assert!(err.to_string().contains("USING is not supported"));
    }

    #[tokio::test]
    async fn test_alter_table_preserves_quoted_schema_identifier() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE mydb.t1 ALTER COLUMN \"MixedCase\" TYPE BIGINT")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        let [CatalogCall::AlterTable { changes, .. }] = calls.as_slice() else {
            panic!("expected one AlterTable call, got {calls:?}");
        };
        assert!(matches!(
            &changes[0],
            SchemaChange::UpdateColumnType { field_names, .. }
                if field_names == &["MixedCase"]
        ));
    }

    #[tokio::test]
    async fn test_schema_identifier_normalization_can_be_disabled() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("SET datafusion.sql_parser.enable_ident_normalization = false")
            .await
            .unwrap();
        sql_context
            .sql("CREATE TABLE mydb.t1 (VALUE INT)")
            .await
            .unwrap();
        sql_context
            .sql("ALTER TABLE mydb.t1 ALTER COLUMN VALUE TYPE BIGINT")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        let [CatalogCall::CreateTable { schema, .. }, CatalogCall::AlterTable { changes, .. }] =
            calls.as_slice()
        else {
            panic!("expected CreateTable and AlterTable calls, got {calls:?}");
        };
        assert_eq!(schema.fields()[0].name(), "VALUE");
        assert!(matches!(
            &changes[0],
            SchemaChange::UpdateColumnType { field_names, .. }
                if field_names == &["VALUE"]
        ));
    }

    #[tokio::test]
    async fn test_alter_table_update_column_default_is_unsupported() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        let err = sql_context
            .sql("ALTER TABLE mydb.t1 ALTER COLUMN value SET DEFAULT 1")
            .await
            .unwrap_err();

        assert!(err
            .to_string()
            .contains("Unsupported ALTER COLUMN operation"));
        assert!(catalog.take_calls().is_empty());
    }

    #[tokio::test]
    async fn test_alter_table_rejects_mixed_special_operations_before_catalog_calls() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        for sql in [
            "ALTER TABLE mydb.t1 RENAME TO t2, ADD COLUMN age INT",
            "ALTER TABLE mydb.t1 DROP PARTITION (pt = 'a'), ADD COLUMN age INT",
        ] {
            let err = sql_context.sql(sql).await.unwrap_err();
            assert!(err.to_string().contains("must be used alone"));
            assert!(catalog.take_calls().is_empty());
        }
    }

    #[tokio::test]
    async fn test_alter_table_rename_table() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE mydb.t1 RENAME TO t2")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::RenameTable { from, to, .. } = &calls[0] {
            assert_eq!(from.database(), "mydb");
            assert_eq!(from.object(), "t1");
            assert_eq!(to.database(), "mydb");
            assert_eq!(to.object(), "t2");
        } else {
            panic!("expected RenameTable call");
        }
    }

    #[tokio::test]
    async fn test_alter_table_if_exists_add_column() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE IF EXISTS mydb.t1 ADD COLUMN age INT")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::AlterTable {
            ignore_if_not_exists,
            ..
        } = &calls[0]
        {
            assert!(ignore_if_not_exists);
        } else {
            panic!("expected AlterTable call");
        }
    }

    #[tokio::test]
    async fn test_alter_table_without_if_exists() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE mydb.t1 ADD COLUMN age INT")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        if let CatalogCall::AlterTable {
            ignore_if_not_exists,
            ..
        } = &calls[0]
        {
            assert!(!ignore_if_not_exists);
        } else {
            panic!("expected AlterTable call");
        }
    }

    #[tokio::test]
    async fn test_alter_table_if_exists_rename() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE IF EXISTS mydb.t1 RENAME TO t2")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::RenameTable {
            from,
            to,
            ignore_if_not_exists,
        } = &calls[0]
        {
            assert!(ignore_if_not_exists);
            assert_eq!(from.object(), "t1");
            assert_eq!(to.object(), "t2");
        } else {
            panic!("expected RenameTable call");
        }
    }

    #[tokio::test]
    async fn test_alter_table_rename_three_part_name() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;

        sql_context
            .sql("ALTER TABLE paimon.mydb.t1 RENAME TO t2")
            .await
            .unwrap();

        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::RenameTable { from, to, .. } = &calls[0] {
            assert_eq!(from.database(), "mydb");
            assert_eq!(from.object(), "t1");
            assert_eq!(to.database(), "mydb");
            assert_eq!(to.object(), "t2");
        } else {
            panic!("expected RenameTable call");
        }
    }

    #[tokio::test]
    async fn test_sql_parse_error() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        let result = sql_context.sql("NOT VALID SQL !!!").await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("SQL parse error"));
    }

    #[tokio::test]
    async fn test_multiple_statements_error() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        let result = sql_context.sql("SELECT 1; SELECT 2").await;
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("exactly one SQL statement"));
    }

    #[tokio::test]
    async fn test_create_external_table_rejected() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        let result = sql_context
            .sql("CREATE EXTERNAL TABLE mydb.t1 (id INT) STORED AS PARQUET")
            .await;
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("CREATE EXTERNAL TABLE is not supported"));
    }

    #[tokio::test]
    async fn test_non_ddl_delegates_to_datafusion() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;
        // SELECT should be delegated to DataFusion, not intercepted
        let df = sql_context.sql("SELECT 1 AS x").await.unwrap();
        let batches = df.collect().await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        // No catalog calls
        assert!(catalog.take_calls().is_empty());
    }

    // ==================== extract_partition_by tests ====================

    #[test]
    fn test_extract_partition_by_no_clause() {
        let (rewritten, keys) = extract_partition_by("CREATE TABLE t (id INT)", true).unwrap();
        assert_eq!(rewritten, "CREATE TABLE t (id INT)");
        assert!(keys.is_empty());
    }

    #[test]
    fn test_extract_partition_by_single_column() {
        let (rewritten, keys) = extract_partition_by(
            "CREATE TABLE t (id INT, dt STRING) PARTITIONED BY (dt) WITH ('k'='v')",
            true,
        )
        .unwrap();
        assert_eq!(keys, vec!["dt"]);
        assert!(!rewritten.contains("PARTITIONED"));
        assert!(rewritten.contains("WITH"));
    }

    #[test]
    fn test_extract_partition_by_multiple_columns() {
        let (_, keys) = extract_partition_by(
            "CREATE TABLE t (a INT, b INT, c INT) PARTITIONED BY (a, b)",
            true,
        )
        .unwrap();
        assert_eq!(keys, vec!["a", "b"]);
    }

    #[test]
    fn test_extract_partition_by_normalizes_identifiers() {
        let (_, keys) =
            extract_partition_by("CREATE TABLE t (PART INT) PARTITIONED BY (PART)", true).unwrap();
        assert_eq!(keys, ["part"]);

        let (_, keys) = extract_partition_by(
            "CREATE TABLE t (\"PART\" INT) PARTITIONED BY (\"PART\")",
            true,
        )
        .unwrap();
        assert_eq!(keys, ["PART"]);

        let (_, keys) =
            extract_partition_by("CREATE TABLE t (`PART` INT) PARTITIONED BY (`PART`)", true)
                .unwrap();
        assert_eq!(keys, ["PART"]);

        let (_, keys) =
            extract_partition_by("CREATE TABLE t (PART INT) PARTITIONED BY (PART)", false).unwrap();
        assert_eq!(keys, ["PART"]);
    }

    #[test]
    fn test_extract_partition_by_mixed_case() {
        let (_, keys) =
            extract_partition_by("CREATE TABLE t (dt INT) Partitioned by (dt)", true).unwrap();
        assert_eq!(keys, vec!["dt"]);
    }

    #[test]
    fn test_extract_partition_by_rejects_typed_column() {
        let err = extract_partition_by(
            "CREATE TABLE t (dt STRING) PARTITIONED BY (dt STRING)",
            true,
        )
        .unwrap_err();
        assert!(err.to_string().contains("should not specify a type"));
    }

    #[test]
    fn test_extract_partition_by_empty_parens() {
        let err =
            extract_partition_by("CREATE TABLE t (id INT) PARTITIONED BY ()", true).unwrap_err();
        assert!(err.to_string().contains("at least one column"));
    }

    #[test]
    fn test_extract_partition_by_unmatched_paren() {
        let err =
            extract_partition_by("CREATE TABLE t (id INT) PARTITIONED BY (dt", true).unwrap_err();
        assert!(err.to_string().contains("Unmatched"));
    }

    #[test]
    fn test_extract_partition_by_skips_string_literal() {
        let sql =
            "CREATE TABLE t (id INT) WITH ('note' = 'PARTITIONED BY (x)') PARTITIONED BY (id)";
        let (rewritten, keys) = extract_partition_by(sql, true).unwrap();
        assert_eq!(keys, vec!["id"]);
        assert!(rewritten.contains("WITH"));
        assert!(rewritten.contains("'PARTITIONED BY (x)'"));
    }

    #[test]
    fn test_extract_partition_by_skips_line_comment() {
        let sql = "CREATE TABLE t (id INT) -- PARTITIONED BY (x)\nPARTITIONED BY (id)";
        let (_, keys) = extract_partition_by(sql, true).unwrap();
        assert_eq!(keys, vec!["id"]);
    }

    #[test]
    fn test_extract_partition_by_double_quoted_identifier() {
        let (_, keys) = extract_partition_by(
            "CREATE TABLE t (\"order\" INT) PARTITIONED BY (\"order\")",
            true,
        )
        .unwrap();
        assert_eq!(keys, vec!["order"]);
    }

    #[test]
    fn test_extract_partition_by_double_quoted_identifier_with_escaped_quote_and_comma() {
        let (_, keys) = extract_partition_by(
            "CREATE TABLE t (\"a\"\"b,c\" INT, `d``e,f` INT) \
             PARTITIONED BY (\"a\"\"b,c\", `d``e,f`)",
            true,
        )
        .unwrap();
        assert_eq!(keys, vec!["a\"b,c", "d`e,f"]);
    }

    #[test]
    fn test_extract_partition_by_backtick_quoted_identifier() {
        let (_, keys) = extract_partition_by(
            "CREATE TABLE t (`order` INT) PARTITIONED BY (`order`)",
            true,
        )
        .unwrap();
        assert_eq!(keys, vec!["order"]);
    }

    #[test]
    fn test_extract_partition_by_no_paren_after_by() {
        let err =
            extract_partition_by("CREATE TABLE t (id INT) PARTITIONED BY dt", true).unwrap_err();
        assert!(err.to_string().contains("Expected '('"));
    }

    #[test]
    fn test_extract_partition_by_only_partitioned_no_by() {
        let (rewritten, keys) =
            extract_partition_by("CREATE TABLE partitioned (id INT)", true).unwrap();
        assert_eq!(rewritten, "CREATE TABLE partitioned (id INT)");
        assert!(keys.is_empty());
    }

    #[test]
    fn test_extract_partition_by_skips_block_comment() {
        let sql = "CREATE TABLE t (id INT) /* PARTITIONED BY (x) */ PARTITIONED BY (id)";
        let (rewritten, keys) = extract_partition_by(sql, true).unwrap();
        assert_eq!(keys, vec!["id"]);
        assert!(rewritten.contains("/* PARTITIONED BY (x) */"));
    }

    #[test]
    fn test_looks_like_create_table() {
        assert!(looks_like_create_table("CREATE TABLE t (id INT)"));
        assert!(looks_like_create_table("  create  table t (id INT)"));
        assert!(looks_like_create_table(
            "CREATE TABLE IF NOT EXISTS t (id INT)",
        ));
        assert!(looks_like_create_table(
            "/* note */ CREATE TABLE t (id INT)",
        ));
        assert!(looks_like_create_table(
            "-- comment\nCREATE TABLE t (id INT)",
        ));
        assert!(looks_like_create_table(
            "/* a */ /* b */ CREATE TABLE t (id INT)",
        ));
        assert!(!looks_like_create_table("ALTER TABLE t ADD COLUMN x INT"));
        assert!(!looks_like_create_table("SELECT 1"));
        assert!(!looks_like_create_table(
            "SELECT aaaaaaaaaaaaaaaaaaaa中文 FROM t",
        ));
    }

    // ==================== partition key validation tests ====================

    #[tokio::test]
    async fn test_create_table_partition_key_not_in_columns() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        let err = sql_context
            .sql("CREATE TABLE mydb.t (id INT, dt STRING) PARTITIONED BY (nonexistent)")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("is not defined in the table"));
    }

    #[tokio::test]
    async fn test_create_table_partition_key_matches_column() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog.clone()).await;
        sql_context
            .sql("CREATE TABLE mydb.t (id INT, dt STRING) PARTITIONED BY (dt)")
            .await
            .unwrap();
        let calls = catalog.take_calls();
        assert_eq!(calls.len(), 1);
        if let CatalogCall::CreateTable { schema, .. } = &calls[0] {
            assert_eq!(schema.partition_keys(), &["dt"]);
        } else {
            panic!("expected CreateTable call");
        }
    }

    // ==================== SET / RESET dynamic options tests ====================

    #[tokio::test]
    async fn test_set_paimon_option() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        sql_context
            .sql("SET 'paimon.scan.version' = '1'")
            .await
            .unwrap();
        let opts = sql_context.dynamic_options().read().unwrap();
        assert_eq!(opts.get("scan.version").unwrap(), "1");
    }

    #[tokio::test]
    async fn test_set_paimon_option_overwrites() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        sql_context
            .sql("SET 'paimon.scan.version' = '1'")
            .await
            .unwrap();
        sql_context
            .sql("SET 'paimon.scan.version' = '2'")
            .await
            .unwrap();
        let opts = sql_context.dynamic_options().read().unwrap();
        assert_eq!(opts.get("scan.version").unwrap(), "2");
    }

    #[tokio::test]
    async fn test_reset_paimon_option() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        sql_context
            .sql("SET 'paimon.scan.version' = '1'")
            .await
            .unwrap();
        sql_context
            .sql("RESET 'paimon.scan.version'")
            .await
            .unwrap();
        let opts = sql_context.dynamic_options().read().unwrap();
        assert!(opts.get("scan.version").is_none());
    }

    #[tokio::test]
    async fn test_set_non_paimon_option_delegates() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        // DataFusion handles non-paimon SET; should not error and should not
        // appear in dynamic_options.
        let _ = sql_context
            .sql("SET datafusion.optimizer.max_passes = 3")
            .await;
        let opts = sql_context.dynamic_options().read().unwrap();
        assert!(opts.is_empty());
    }

    #[tokio::test]
    async fn test_set_multiple_paimon_options() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        sql_context
            .sql("SET 'paimon.scan.version' = '1'")
            .await
            .unwrap();
        sql_context
            .sql("SET 'paimon.scan.timestamp-millis' = '1000'")
            .await
            .unwrap();
        let opts = sql_context.dynamic_options().read().unwrap();
        assert_eq!(opts.len(), 2);
        assert_eq!(opts.get("scan.version").unwrap(), "1");
        assert_eq!(opts.get("scan.timestamp-millis").unwrap(), "1000");
    }

    #[tokio::test]
    async fn test_reset_nonexistent_paimon_option_is_noop() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;
        sql_context
            .sql("RESET 'paimon.scan.version'")
            .await
            .unwrap();
        let opts = sql_context.dynamic_options().read().unwrap();
        assert!(opts.is_empty());
    }

    async fn setup_fs_sql_context() -> (tempfile::TempDir, SQLContext) {
        use paimon::{CatalogOptions, FileSystemCatalog, Options};

        let temp_dir = tempfile::TempDir::new().unwrap();
        let warehouse = format!("file://{}", temp_dir.path().display());
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, warehouse);
        let catalog = Arc::new(FileSystemCatalog::new(options).unwrap());

        let mut sql_context = SQLContext::new();
        sql_context
            .register_catalog("paimon", catalog.clone())
            .await
            .unwrap();
        sql_context
            .sql("CREATE SCHEMA paimon.test_db")
            .await
            .unwrap();

        (temp_dir, sql_context)
    }

    #[tokio::test]
    async fn sparse_update_insert_preserves_omitted_columns() {
        let (warehouse, ctx) = setup_fs_sql_context().await;
        for sql in [
            "CREATE TABLE paimon.test_db.profiles (
                id INT, city STRING, score INT DEFAULT 7, PRIMARY KEY (id)
            ) WITH ('bucket' = '1', 'merge-engine' = 'sparse-update', 'write-only' = 'true')",
            "INSERT INTO paimon.test_db.profiles VALUES (1, 'London', 25)",
            "INSERT INTO paimon.test_db.profiles (city, id) VALUES (NULL, 1), ('Paris', 2)",
            "INSERT INTO paimon.test_db.profiles (id, score) SELECT 3, CAST(NULL AS INT)",
            "PREPARE set_city AS INSERT INTO paimon.test_db.profiles (id, city) VALUES (1, 'Berlin')",
            "EXECUTE set_city",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let input = warehouse.path().join("profiles.csv");
        std::fs::write(&input, "id,city\n2,Nice\n").unwrap();
        let sql = format!(
            "EXPLAIN ANALYZE INSERT INTO paimon.test_db.profiles (id, city)
                SELECT * FROM read_files('{}', format => 'csv', header => true)",
            input.display(),
        );
        ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        let batches = ctx
            .sql("SELECT id, city, score FROM paimon.test_db.profiles ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            [
                "+----+--------+-------+",
                "| id | city   | score |",
                "+----+--------+-------+",
                "| 1  | Berlin | 25    |",
                "| 2  | Nice   | 7     |",
                "| 3  |        |       |",
                "+----+--------+-------+",
            ],
            &batches
        );
    }

    #[tokio::test]
    async fn sparse_update_insert_supports_static_partitions_defaults_and_time_travel() {
        let (_warehouse, ctx) = setup_fs_sql_context().await;
        for sql in [
            "CREATE TABLE paimon.test_db.profiles (
                id INT, score INT DEFAULT 7, city STRING DEFAULT 'new', pt STRING,
                PRIMARY KEY (id, pt)
            ) PARTITIONED BY (pt) WITH ('bucket' = '2', 'merge-engine' = 'sparse-update', 'write-only' = 'true')",
            "INSERT INTO paimon.test_db.profiles VALUES (1, 25, 'London', 'p')",
            "INSERT INTO paimon.test_db.profiles PARTITION (pt = 'p') (city, id)
                VALUES ('Oslo', 1), ('Paris', 2)",
            "INSERT INTO paimon.test_db.profiles PARTITION (pt = 'p') (id, score)
                VALUES (1, DEFAULT), (3, NULL)",
            "INSERT INTO paimon.test_db.profiles PARTITION (pt = 'p') (id, city)
                SELECT 2 AS id, 'Lyon' AS pt",
            "INSERT INTO paimon.test_db.profiles PARTITION (pt = 'p') (id, city)
                SELECT id, city FROM paimon.test_db.profiles VERSION AS OF 1",
        ] {
            ctx.sql(sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"))
                .collect().await.unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let batches = ctx
            .sql("SELECT id, score, city, pt FROM paimon.test_db.profiles ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            [
                "+----+-------+--------+----+",
                "| id | score | city   | pt |",
                "+----+-------+--------+----+",
                "| 1  | 7     | London | p  |",
                "| 2  | 7     | Lyon   | p  |",
                "| 3  |       | new    | p  |",
                "+----+-------+--------+----+",
            ],
            &batches
        );
        let ddl = ctx
            .sql("SHOW CREATE TABLE paimon.test_db.profiles")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(ddl[0].columns().iter().any(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .is_some_and(|strings| {
                    strings
                        .iter()
                        .flatten()
                        .any(|ddl| ddl.contains("DEFAULT '7'"))
                })
        }));
    }

    #[tokio::test]
    async fn materialized_view_persists_empty_spark_backing_table() {
        let (_warehouse, ctx) = setup_fs_sql_context().await;
        ctx.sql(
            "CREATE TABLE paimon.test_db.events (id INT NOT NULL, label STRING) WITH (
                'bucket' = '-1',
                'row-tracking.enabled' = 'true',
                'data-evolution.enabled' = 'true'
            )",
        )
        .await
        .unwrap();
        ctx.sql("INSERT INTO paimon.test_db.events (id, label) VALUES (1, 'a')")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        ctx.sql("CREATE TEMPORARY VIEW paimon.test_db.events AS SELECT 0 AS shadowed")
            .await
            .unwrap();

        let query = "WITH visible AS (SELECT e.* FROM events AS e) SELECT * FROM visible";
        ctx.sql(&format!(
            "CREATE MATERIALIZED VIEW paimon.test_db.event_mv AS {query}"
        ))
        .await
        .unwrap();
        ctx.sql(
            "CREATE MATERIALIZED VIEW IF NOT EXISTS paimon.test_db.event_mv AS SELECT id FROM missing",
        )
        .await
        .unwrap();
        let error = ctx
            .sql(&format!(
                "CREATE MATERIALIZED VIEW paimon.test_db.event_mv AS {query}"
            ))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("already exists"), "{error}");

        let table = ctx.catalogs["paimon"]
            .get_table(&Identifier::new("test_db", "event_mv"))
            .await
            .unwrap();
        let schema = table.schema();
        let field_names: Vec<_> = schema.fields().iter().map(|field| field.name()).collect();
        assert_eq!(field_names, ["id", "label"]);
        assert_eq!(
            schema.fields()[0].data_type(),
            &PaimonDataType::Int(IntType::with_nullable(false))
        );
        assert!(schema.fields()[1].data_type().is_nullable());
        assert!(schema.partition_keys().is_empty());
        assert!(schema.primary_keys().is_empty());
        let options = schema.core_options();
        assert_eq!(options.table_type().unwrap(), TableType::MaterializedTable);
        assert_eq!(options.bucket(), -1);
        assert!(options.row_tracking_enabled());
        assert!(options.data_evolution_enabled());
        assert!(options.deletion_vectors_enabled());
        assert_eq!(options.file_format(), "parquet");
        assert_eq!(
            schema.options()["materialized-table.definition-query"],
            query
        );
        assert!(table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn materialized_view_accepts_ordinary_append_sources() {
        let (_warehouse, ctx) = setup_fs_sql_context().await;
        for ddl in [
            "CREATE TABLE paimon.test_db.events (id INT NOT NULL, label STRING)",
            "CREATE TABLE paimon.test_db.metrics (id INT NOT NULL, day INT) PARTITIONED BY (day)
             WITH ('bucket' = '2', 'bucket-key' = 'id')",
            "CREATE TABLE paimon.test_db.details (id INT NOT NULL, value INT) WITH (
                'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true'
            )",
        ] {
            ctx.sql(ddl).await.unwrap();
        }

        for (name, query, expected_fields) in [
            (
                "event_mv",
                "SELECT * FROM events WHERE id > 0",
                ["id", "label"],
            ),
            (
                "metric_mv",
                "SELECT day, COUNT(*) AS n FROM metrics GROUP BY day",
                ["day", "n"],
            ),
            (
                "detail_mv",
                "SELECT e.id, d.value FROM events AS e JOIN details AS d ON e.id = d.id",
                ["id", "value"],
            ),
        ] {
            ctx.sql(&format!(
                "CREATE MATERIALIZED VIEW paimon.test_db.{name} AS {query}"
            ))
            .await
            .unwrap();
            let table = ctx.catalogs["paimon"]
                .get_table(&Identifier::new("test_db", name))
                .await
                .unwrap();
            let schema = table.schema();
            let field_names: Vec<_> = schema.fields().iter().map(|field| field.name()).collect();
            assert_eq!(field_names, expected_fields);
            assert_eq!(
                schema.options()["materialized-table.definition-query"],
                query
            );
            let options = schema.core_options();
            assert_eq!(options.table_type().unwrap(), TableType::MaterializedTable);
            assert!(options.data_evolution_enabled());
            assert!(table
                .snapshot_manager()
                .get_latest_snapshot()
                .await
                .unwrap()
                .is_none());
        }
    }

    #[tokio::test]
    async fn materialized_view_requires_spark_identifier_quotes() {
        let (_warehouse, ctx) = setup_fs_sql_context().await;
        ctx.sql(
            "CREATE TABLE paimon.test_db.events (tag STRING) WITH (
                'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true'
            )",
        )
        .await
        .unwrap();

        let Err(error) = ctx
            .sql(
                r#"CREATE MATERIALIZED VIEW paimon.test_db.event_mv AS
                   SELECT "tag" AS tag FROM events"#,
            )
            .await
        else {
            panic!("creation accepted a double-quoted identifier");
        };
        assert!(error.to_string().contains("Use backticks"), "{error}");
        let catalog = &ctx.catalogs["paimon"];
        let identifier = Identifier::new("test_db", "event_mv");
        assert!(matches!(
            catalog.get_table(&identifier).await,
            Err(paimon::Error::TableNotExist { .. })
        ));

        let query = r#"SELECT `tag` AS tag, '"tag"' AS label FROM events"#;
        ctx.sql(&format!(
            "CREATE MATERIALIZED VIEW paimon.test_db.event_mv AS {query}"
        ))
        .await
        .unwrap();
        let table = catalog.get_table(&identifier).await.unwrap();
        assert_eq!(
            table.schema().options()["materialized-table.definition-query"],
            query
        );
    }

    #[tokio::test]
    async fn time_travel_options_are_dynamic_only() {
        let (_warehouse, ctx) = setup_fs_sql_context().await;
        ctx.sql("CREATE TABLE paimon.test_db.events (id INT)")
            .await
            .unwrap();
        for ddl in [
            "CREATE TABLE paimon.test_db.historical (id INT) WITH ('scan.snapshot-id' = '1')",
            "ALTER TABLE paimon.test_db.events SET ('scan.tag-name' = 'release')",
        ] {
            let error = ctx.sql(ddl).await.unwrap_err();
            assert!(error.to_string().contains("dynamic option"), "{error}");
        }
    }

    #[tokio::test]
    async fn materialized_view_rejects_dynamic_catalog_views() {
        let (_warehouse, mut ctx) = setup_fs_sql_context().await;
        for sql in [
            "CREATE TABLE paimon.test_db.events (old_name INT)",
            "INSERT INTO paimon.test_db.events VALUES (1)",
            "ALTER TABLE paimon.test_db.events RENAME COLUMN old_name TO new_name",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let table = ctx.catalogs["paimon"]
            .get_table(&Identifier::new("test_db", "events"))
            .await
            .unwrap();
        let source = Arc::new(MockCatalog::new());
        ctx.register_catalog_with_default_db("source", source.clone(), None)
            .await
            .unwrap();
        let selector = HashMap::from([("scan.snapshot-id".into(), "1".into())]);
        for view in [
            table.copy_with_options(selector.clone()),
            table.copy_with_time_travel_strict(selector).await.unwrap(),
        ] {
            *source.existing_table.lock().unwrap() = Some(view);
            let error = ctx
                .sql(
                    "CREATE MATERIALIZED VIEW paimon.test_db.mv AS SELECT * FROM source.test_db.events",
                )
                .await
                .unwrap_err();
            assert!(error.to_string().contains("at its branch head"), "{error}");
        }
    }

    #[tokio::test]
    async fn materialized_view_rejects_invalid_sources_and_reserved_output_names() {
        let (_warehouse, ctx) = setup_fs_sql_context().await;
        for ddl in [
            "CREATE TABLE paimon.test_db.keyed (id INT NOT NULL, PRIMARY KEY (id))
             WITH ('bucket' = '1')",
            "CREATE TABLE paimon.test_db.protected (id INT) WITH ('query-auth.enabled' = 'true')",
            "CREATE TABLE paimon.test_db.events (id INT) WITH (
                'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true'
            )",
        ] {
            ctx.sql(ddl).await.unwrap();
        }
        for (query, message) in [
            ("SELECT id FROM keyed", "must be a Paimon append table"),
            ("SELECT id FROM protected", "must be a Paimon append table"),
            ("SELECT 1 AS id", "requires a Paimon append source"),
            (
                "SELECT id AS SOURCE_ROW_ID FROM events",
                "source_row_id is reserved",
            ),
        ] {
            let error = ctx
                .sql(&format!(
                    "CREATE MATERIALIZED VIEW paimon.test_db.invalid_mv AS {query}"
                ))
                .await
                .unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
        assert!(matches!(
            ctx.catalogs["paimon"]
                .get_table(&Identifier::new("test_db", "invalid_mv"))
                .await,
            Err(paimon::Error::TableNotExist { .. })
        ));
    }

    // ==================== TRUNCATE TABLE / DROP PARTITIONS tests ====================

    async fn collect_partition_rows(
        sql_context: &SQLContext,
        table: &str,
        partition_column: &str,
        value_column: &str,
    ) -> Vec<(String, i32)> {
        let batches = sql_context
            .sql(&format!(
                "SELECT {partition_column}, {value_column} FROM {table} \
                 ORDER BY {partition_column}"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut rows = Vec::new();
        for batch in batches {
            let partitions = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push((partitions.value(row).to_string(), values.value(row)));
            }
        }
        rows
    }

    async fn setup_duplicate_partition_table() -> (tempfile::TempDir, SQLContext) {
        let (tmp, sql_context) = setup_fs_sql_context().await;
        sql_context
            .sql(
                "CREATE TABLE paimon.test_db.duplicate_partition_keys (
                    dt VARCHAR,
                    value INT
                ) PARTITIONED BY (dt)",
            )
            .await
            .unwrap();
        sql_context
            .sql(
                "INSERT INTO paimon.test_db.duplicate_partition_keys
                 VALUES ('a', 1), ('b', 2)",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        (tmp, sql_context)
    }

    #[tokio::test]
    async fn test_dynamic_read_batch_size_overrides_table_option() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        sql_context
            .sql(
                "CREATE TABLE paimon.test_db.batch_size_t (id INT) \
                 WITH ('read.batch-size' = '3')",
            )
            .await
            .unwrap();
        sql_context
            .sql("INSERT INTO paimon.test_db.batch_size_t VALUES (1), (2), (3), (4), (5)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        sql_context
            .sql("SET 'paimon.read.batch-size' = '2'")
            .await
            .unwrap();
        let batches = sql_context
            .sql("SELECT id FROM paimon.test_db.batch_size_t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches
                .iter()
                .map(|batch| batch.num_rows())
                .collect::<Vec<_>>(),
            vec![2, 2, 1]
        );

        sql_context
            .sql("RESET 'paimon.read.batch-size'")
            .await
            .unwrap();
        let batches = sql_context
            .sql("SELECT id FROM paimon.test_db.batch_size_t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches
                .iter()
                .map(|batch| batch.num_rows())
                .collect::<Vec<_>>(),
            vec![3, 2]
        );
    }

    #[tokio::test]
    async fn test_truncate_table() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        sql_context
            .sql("CREATE TABLE paimon.test_db.t1 (id INT, value INT)")
            .await
            .unwrap();
        sql_context
            .sql("INSERT INTO paimon.test_db.t1 VALUES (1, 10), (2, 20)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        sql_context
            .sql("TRUNCATE TABLE paimon.test_db.t1")
            .await
            .unwrap();

        let batches = sql_context
            .sql("SELECT * FROM paimon.test_db.t1")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 0);
    }

    #[tokio::test]
    async fn test_truncate_table_partition() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        sql_context
            .sql("CREATE TABLE paimon.test_db.t2 (PT VARCHAR, ID INT) PARTITIONED BY (PT)")
            .await
            .unwrap();
        sql_context
            .sql("INSERT INTO paimon.test_db.t2 VALUES ('a', 1), ('a', 2), ('b', 3), ('b', 4)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        sql_context
            .sql("TRUNCATE TABLE paimon.test_db.t2 PARTITION (PT = 'a')")
            .await
            .unwrap();

        let batches = sql_context
            .sql("SELECT pt, id FROM paimon.test_db.t2 ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut rows = Vec::new();
        for batch in &batches {
            let pts = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((pts.value(i).to_string(), ids.value(i)));
            }
        }
        assert_eq!(rows, vec![("b".to_string(), 3), ("b".to_string(), 4)]);
    }

    #[tokio::test]
    async fn test_alter_table_drop_partitions() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        sql_context
            .sql("CREATE TABLE paimon.test_db.t3 (PT VARCHAR, ID INT) PARTITIONED BY (PT)")
            .await
            .unwrap();
        sql_context
            .sql("INSERT INTO paimon.test_db.t3 VALUES ('a', 1), ('a', 2), ('b', 3), ('b', 4)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        sql_context
            .sql("ALTER TABLE paimon.test_db.t3 DROP PARTITION (PT = 'b')")
            .await
            .unwrap();

        let batches = sql_context
            .sql("SELECT pt, id FROM paimon.test_db.t3 ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut rows = Vec::new();
        for batch in &batches {
            let pts = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((pts.value(i).to_string(), ids.value(i)));
            }
        }
        assert_eq!(rows, vec![("a".to_string(), 1), ("a".to_string(), 2)]);
    }

    #[tokio::test]
    async fn test_drop_partition_rejected_under_time_travel() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        sql_context
            .sql("CREATE TABLE paimon.test_db.tt (PT VARCHAR, ID INT) PARTITIONED BY (PT)")
            .await
            .unwrap();
        sql_context
            .sql("INSERT INTO paimon.test_db.tt VALUES ('a', 1), ('b', 2)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Pin the session to a historical snapshot, then attempt a destructive
        // partition drop: it must be rejected rather than committing against a
        // stale read view.
        sql_context
            .sql("SET 'paimon.scan.snapshot-id' = '1'")
            .await
            .unwrap();
        let err = sql_context
            .sql("ALTER TABLE paimon.test_db.tt DROP PARTITION (PT = 'b')")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("ALTER TABLE DROP PARTITION")
                && err.to_string().contains("time-travel option"),
            "expected time-travel guard error, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_partition_removal_rejects_normalized_duplicate_keys() {
        for sql in [
            "TRUNCATE TABLE paimon.test_db.duplicate_partition_keys
             PARTITION (DT = 'a', dt = 'b')",
            "ALTER TABLE paimon.test_db.duplicate_partition_keys
             DROP PARTITION (DT = 'a', dt = 'b')",
        ] {
            let (_tmp, sql_context) = setup_duplicate_partition_table().await;

            let err = sql_context.sql(sql).await.unwrap_err();
            assert!(
                err.to_string().contains("Duplicate partition column 'dt'"),
                "Expected duplicate partition column error, got: {err}"
            );
            assert_eq!(
                collect_partition_rows(
                    &sql_context,
                    "paimon.test_db.duplicate_partition_keys",
                    "dt",
                    "value",
                )
                .await,
                [("a".to_string(), 1), ("b".to_string(), 2)]
            );
        }
    }

    #[tokio::test]
    async fn test_insert_overwrite_rejects_duplicate_partition_keys() {
        for sql in [
            "INSERT OVERWRITE paimon.test_db.duplicate_partition_keys
             PARTITION (DT = 'a', dt = 'b') VALUES (9)",
            "INSERT OVERWRITE paimon.test_db.duplicate_partition_keys
             PARTITION (DT = 'a', dt) VALUES (9)",
        ] {
            let (_tmp, sql_context) = setup_duplicate_partition_table().await;

            let err = sql_context.sql(sql).await.unwrap_err();
            assert!(
                err.to_string().contains("Duplicate partition column 'dt'"),
                "Expected duplicate partition column error, got: {err}"
            );
            assert_eq!(
                collect_partition_rows(
                    &sql_context,
                    "paimon.test_db.duplicate_partition_keys",
                    "dt",
                    "value",
                )
                .await,
                [("a".to_string(), 1), ("b".to_string(), 2)]
            );
        }
    }

    #[tokio::test]
    async fn test_partition_writes_preserve_quoted_identifiers() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;
        let table = "paimon.test_db.quoted_partition_writes";

        sql_context
            .sql(&format!(
                "CREATE TABLE {table} (
                    \"PART\" VARCHAR,
                    \"VALUE\" INT
                ) PARTITIONED BY (\"PART\")"
            ))
            .await
            .unwrap();
        sql_context
            .sql(&format!("INSERT INTO {table} VALUES ('x', 1), ('y', 10)"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        sql_context
            .sql(&format!(
                "INSERT OVERWRITE {table} (\"VALUE\") \
                 PARTITION (\"PART\" = 'x') VALUES (2)"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        sql_context
            .sql(&format!(
                "UPDATE {table} SET \"VALUE\" = 3 WHERE \"PART\" = 'x'"
            ))
            .await
            .unwrap();
        sql_context
            .sql(&format!(
                "TRUNCATE TABLE {table} PARTITION (\"PART\" = 'y')"
            ))
            .await
            .unwrap();

        assert_eq!(
            collect_partition_rows(&sql_context, table, "\"PART\"", "\"VALUE\"").await,
            [("x".to_string(), 3)]
        );
    }

    #[tokio::test]
    async fn test_partition_writes_respect_disabled_normalization() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;
        let table = "paimon.test_db.preserved_partition_writes";

        sql_context
            .sql("SET datafusion.sql_parser.enable_ident_normalization = false")
            .await
            .unwrap();
        sql_context
            .sql(&format!(
                "CREATE TABLE {table} (
                    PART VARCHAR,
                    VALUE INT
                ) PARTITIONED BY (PART)"
            ))
            .await
            .unwrap();
        sql_context
            .sql(&format!("INSERT INTO {table} VALUES ('x', 1)"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        sql_context
            .sql(&format!(
                "INSERT OVERWRITE {table} (VALUE) \
                 PARTITION (PART = 'x') VALUES (2)"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        sql_context
            .sql(&format!("UPDATE {table} SET VALUE = 3 WHERE PART = 'x'"))
            .await
            .unwrap();

        assert_eq!(
            collect_partition_rows(&sql_context, table, "PART", "VALUE").await,
            [("x".to_string(), 3)]
        );
    }

    #[tokio::test]
    async fn test_truncate_table_incomplete_partition_spec() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        sql_context
            .sql("CREATE TABLE paimon.test_db.t_multi (pt1 VARCHAR, pt2 VARCHAR, id INT) PARTITIONED BY (pt1, pt2)")
            .await
            .unwrap();
        sql_context
            .sql("INSERT INTO paimon.test_db.t_multi VALUES ('a', 'x', 1)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let err = sql_context
            .sql("TRUNCATE TABLE paimon.test_db.t_multi PARTITION (pt1 = 'a')")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Incomplete partition spec"),
            "Expected incomplete partition spec error, got: {err}"
        );
    }

    async fn ordered_ids(sql_context: &SQLContext, table: &str) -> Vec<i32> {
        let batches = sql_context
            .sql(&format!("SELECT id FROM {table} ORDER BY id"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                ids.values().to_vec()
            })
            .collect()
    }

    /// Writes rows 1 (`value`) and 2 (`other`) to a table partitioned by `k`, then checks that
    /// `INSERT OVERWRITE`, `TRUNCATE` and `DROP PARTITION` with `spec` all target row 1.
    async fn check_partition_spec(
        sql_context: &SQLContext,
        table: &str,
        data_type: &str,
        value: &str,
        other: &str,
        spec: &str,
    ) {
        sql_context
            .sql(&format!(
                "CREATE TABLE {table} (id INT, k {data_type}) PARTITIONED BY (k)"
            ))
            .await
            .unwrap();
        sql_context
            .sql(&format!(
                "INSERT INTO {table} VALUES (1, {value}), (2, {other})"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        sql_context
            .sql(&format!(
                "INSERT OVERWRITE {table} PARTITION (k = {spec}) VALUES (9)"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(ordered_ids(sql_context, table).await, [2, 9], "{spec}");

        sql_context
            .sql(&format!("TRUNCATE TABLE {table} PARTITION (k = {spec})"))
            .await
            .unwrap();
        assert_eq!(ordered_ids(sql_context, table).await, [2], "{spec}");

        sql_context
            .sql(&format!("INSERT INTO {table} VALUES (3, {value})"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        sql_context
            .sql(&format!("ALTER TABLE {table} DROP PARTITION (k = {spec})"))
            .await
            .unwrap();
        assert_eq!(ordered_ids(sql_context, table).await, [2], "{spec}");
    }

    #[tokio::test]
    async fn test_partition_specs_on_char_decimal_timestamp_and_typed_literals() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;
        let cases = [
            ("CHAR(3)", "'ab'", "'ab'"),
            ("DECIMAL(10, 2)", "12.50", "12.50"),
            ("DECIMAL(10, 2)", "-12.50", "-12.50"),
            ("DECIMAL(10, 2)", "12.50", "'12.50'"),
            ("DATE", "DATE '2024-03-01'", "DATE '2024-03-01'"),
            (
                "TIMESTAMP(3)",
                "TIMESTAMP '2024-03-01 10:11:12.5'",
                "'2024-03-01 10:11:12.5'",
            ),
            (
                "TIMESTAMP(3)",
                "TIMESTAMP '2024-03-01 10:11:12.5'",
                "TIMESTAMP '2024-03-01 10:11:12.5'",
            ),
            (
                "TIMESTAMP WITH TIME ZONE",
                "TIMESTAMP '2024-03-01 10:11:12.5'",
                "'2024-03-01 10:11:12.5'",
            ),
        ];
        for (index, (data_type, value, spec)) in cases.iter().enumerate() {
            let table = format!("paimon.test_db.spec_{index}");
            check_partition_spec(&sql_context, &table, data_type, value, "NULL", spec).await;
        }
    }

    /// A partition value means what the same literal means in INSERT, so the statement never
    /// targets the neighbouring partition that a different reading would pick.
    #[tokio::test]
    async fn test_partition_specs_evaluate_values_like_insert() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;
        sql_context
            .sql("SET datafusion.execution.time_zone = '+08:00'")
            .await
            .unwrap();
        let cases = [
            // Read in the session time zone: 02:00 UTC, while 10:00 UTC is row 2.
            (
                "TIMESTAMP WITH TIME ZONE",
                "TIMESTAMP WITH TIME ZONE '2024-03-01 10:00:00'",
                "TIMESTAMP WITH TIME ZONE '2024-03-01 18:00:00'",
                "TIMESTAMP WITH TIME ZONE '2024-03-01 10:00:00'",
            ),
            // Stored as .123: digits past the column precision are dropped, not rounded.
            (
                "TIMESTAMP(3)",
                "TIMESTAMP '2024-03-01 10:11:12.123856'",
                "TIMESTAMP '2024-03-01 10:11:12.124'",
                "TIMESTAMP '2024-03-01 10:11:12.123856'",
            ),
            (
                "TIMESTAMP(3)",
                "TIMESTAMP '2024-03-01 10:11:12.123'",
                "TIMESTAMP '2024-03-01 10:11:12.124'",
                "TIMESTAMP '2024-03-01 10:11:12.123'",
            ),
            // Stored as 12.51: the third decimal digit is rounded half up.
            ("DECIMAL(10, 2)", "'12.505'", "'12.50'", "'12.505'"),
        ];
        for (index, (data_type, value, other, spec)) in cases.iter().enumerate() {
            let table = format!("paimon.test_db.insert_semantics_{index}");
            check_partition_spec(&sql_context, &table, data_type, value, other, spec).await;
        }
    }

    #[tokio::test]
    async fn test_partition_spec_rejects_a_value_the_key_cannot_hold() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;
        sql_context
            .sql("CREATE TABLE paimon.test_db.t (id INT, k CHAR(3)) PARTITIONED BY (k)")
            .await
            .unwrap();
        let err = sql_context
            .sql("ALTER TABLE paimon.test_db.t DROP PARTITION (k = 'abcd')")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Invalid partition value 'abcd'"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_truncate_table_if_exists_nonexistent() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        sql_context
            .sql("TRUNCATE TABLE IF EXISTS paimon.test_db.nonexistent")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_truncate_table_nonexistent_without_if_exists() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        let err = sql_context
            .sql("TRUNCATE TABLE paimon.test_db.nonexistent")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("does not exist"),
            "Expected table-not-exist error, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_alter_table_if_exists_drop_partition_nonexistent() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        sql_context
            .sql("ALTER TABLE IF EXISTS paimon.test_db.nonexistent DROP PARTITION (pt = 'a')")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_drop_if_exists_partition_does_not_ignore_missing_table() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        let err = sql_context
            .sql("ALTER TABLE paimon.test_db.nonexistent DROP IF EXISTS PARTITION (pt = 'a')")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("does not exist"),
            "Expected table-not-exist error, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_drop_partition_incomplete_spec() {
        let (_tmp, sql_context) = setup_fs_sql_context().await;

        sql_context
            .sql("CREATE TABLE paimon.test_db.t_dp (pt1 VARCHAR, pt2 VARCHAR, id INT) PARTITIONED BY (pt1, pt2)")
            .await
            .unwrap();
        sql_context
            .sql("INSERT INTO paimon.test_db.t_dp VALUES ('a', 'x', 1)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let err = sql_context
            .sql("ALTER TABLE paimon.test_db.t_dp DROP PARTITION (pt1 = 'a')")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Incomplete partition spec"),
            "Expected incomplete partition spec error, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_create_temp_table_if_not_exists() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;

        // First creation succeeds
        sql_context
            .sql("CREATE TEMPORARY TABLE mydb.t1 (id INT)")
            .await
            .unwrap();

        // Second creation without IF NOT EXISTS should fail
        let err = sql_context
            .sql("CREATE TEMPORARY TABLE mydb.t1 (id INT)")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("already exists"),
            "Expected already-exists error, got: {err}"
        );

        // With IF NOT EXISTS, it should succeed silently
        sql_context
            .sql("CREATE TEMPORARY TABLE IF NOT EXISTS mydb.t1 (id INT)")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_create_temp_table_if_not_exists_as_select() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;

        // Create temp table with AS SELECT
        sql_context
            .sql("CREATE TEMPORARY TABLE mydb.t2 AS SELECT 1 AS id")
            .await
            .unwrap();

        // IF NOT EXISTS should skip when the table already exists
        sql_context
            .sql("CREATE TEMPORARY TABLE IF NOT EXISTS mydb.t2 AS SELECT 2 AS id")
            .await
            .unwrap();

        // Verify the original data is still there (not overwritten)
        let df = sql_context.sql("SELECT * FROM mydb.t2").await.unwrap();
        let batches = df.collect().await.unwrap();
        let val = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(val.value(0), 1);
    }

    #[tokio::test]
    async fn test_create_temp_view_if_not_exists() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;

        // First creation succeeds
        sql_context
            .sql("CREATE TEMPORARY VIEW mydb.v1 AS SELECT 1 AS id")
            .await
            .unwrap();

        // Second creation without IF NOT EXISTS should fail
        let err = sql_context
            .sql("CREATE TEMPORARY VIEW mydb.v1 AS SELECT 2 AS id")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("already exists"),
            "Expected already-exists error, got: {err}"
        );

        // With IF NOT EXISTS, it should succeed silently
        sql_context
            .sql("CREATE TEMPORARY VIEW IF NOT EXISTS mydb.v1 AS SELECT 3 AS id")
            .await
            .unwrap();

        // Verify the original view is still intact
        let df = sql_context.sql("SELECT * FROM mydb.v1").await.unwrap();
        let batches = df.collect().await.unwrap();
        let val = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(val.value(0), 1);
    }

    #[tokio::test]
    async fn test_drop_temp_table_if_exists() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;

        // Dropping a nonexistent temp table without IF EXISTS should error
        let err = sql_context
            .sql("DROP TEMPORARY TABLE mydb.nonexistent")
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("doesn't exist")
                || msg.contains("does not exist")
                || msg.contains("Unknown temp database"),
            "Expected table-not-exist error, got: {msg}"
        );

        // Dropping with IF EXISTS should succeed silently
        sql_context
            .sql("DROP TEMPORARY TABLE IF EXISTS mydb.nonexistent")
            .await
            .unwrap();

        // Create, then drop with IF EXISTS should actually drop it
        sql_context
            .sql("CREATE TEMPORARY TABLE mydb.t1 (id INT)")
            .await
            .unwrap();

        sql_context
            .sql("DROP TEMPORARY TABLE IF EXISTS mydb.t1")
            .await
            .unwrap();

        // Verify the table is gone
        assert!(
            !sql_context.temp_table_exist("mydb.t1").unwrap(),
            "Expected temp table to be gone after DROP"
        );
    }

    #[tokio::test]
    async fn test_drop_temp_view_if_exists() {
        let catalog = Arc::new(MockCatalog::new());
        let sql_context = make_sql_context(catalog).await;

        // Dropping a nonexistent temp view without IF EXISTS should error
        let err = sql_context
            .sql("DROP TEMPORARY VIEW mydb.nonexistent")
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("doesn't exist")
                || msg.contains("does not exist")
                || msg.contains("Unknown temp database"),
            "Expected view-not-exist error, got: {msg}"
        );

        // Dropping with IF EXISTS should succeed silently
        sql_context
            .sql("DROP TEMPORARY VIEW IF EXISTS mydb.nonexistent")
            .await
            .unwrap();

        // Create a temp view, then drop with IF EXISTS
        sql_context
            .sql("CREATE TEMPORARY VIEW mydb.v1 AS SELECT 1 AS id")
            .await
            .unwrap();

        sql_context
            .sql("DROP TEMPORARY VIEW IF EXISTS mydb.v1")
            .await
            .unwrap();

        // Verify the view is gone
        assert!(
            !sql_context.temp_table_exist("mydb.v1").unwrap(),
            "Expected temp view to be gone after DROP"
        );
    }

    #[test]
    fn test_extract_version_as_of() {
        let sql = "SELECT id, name FROM paimon.default.time_travel_table VERSION AS OF 1";
        let infos = extract_all_version_as_of(sql);
        assert_eq!(infos.len(), 1);
        let info = &infos[0];
        assert_eq!(info.version, "1");
        assert_eq!(info.table_name, "paimon.default.time_travel_table");
        let rewritten = format!(
            "{}__uuid{}",
            &sql[..info.clause_range.0],
            &sql[info.clause_range.1..]
        );
        assert_eq!(rewritten, "SELECT id, name FROM __uuid");
    }

    #[test]
    fn test_extract_version_as_of_multi_digit() {
        let sql = "SELECT * FROM mydb.t VERSION AS OF 42";
        let infos = extract_all_version_as_of(sql);
        assert_eq!(infos.len(), 1);
        let info = &infos[0];
        assert_eq!(info.version, "42");
        assert_eq!(info.table_name, "mydb.t");
        let rewritten = format!(
            "{}__uuid{}",
            &sql[..info.clause_range.0],
            &sql[info.clause_range.1..]
        );
        assert_eq!(rewritten, "SELECT * FROM __uuid");
    }

    #[test]
    fn test_extract_version_as_of_case_insensitive() {
        let sql = "SELECT * FROM t version as of 5";
        let infos = extract_all_version_as_of(sql);
        assert_eq!(infos.len(), 1);
        let info = &infos[0];
        assert_eq!(info.version, "5");
        assert_eq!(info.table_name, "t");
        let rewritten = format!(
            "{}__uuid{}",
            &sql[..info.clause_range.0],
            &sql[info.clause_range.1..]
        );
        assert_eq!(rewritten, "SELECT * FROM __uuid");
    }

    #[test]
    fn test_extract_version_as_of_not_present() {
        let sql = "SELECT * FROM t";
        assert!(extract_all_version_as_of(sql).is_empty());
    }

    #[test]
    fn test_extract_version_as_of_tag() {
        let sql = "SELECT id, name FROM paimon.default.t VERSION AS OF 'snapshot1'";
        let infos = extract_all_version_as_of(sql);
        assert_eq!(infos.len(), 1);
        let info = &infos[0];
        assert_eq!(info.version, "snapshot1");
        assert_eq!(info.table_name, "paimon.default.t");
        let rewritten = format!(
            "{}__uuid{}",
            &sql[..info.clause_range.0],
            &sql[info.clause_range.1..]
        );
        assert_eq!(rewritten, "SELECT id, name FROM __uuid");
    }

    #[test]
    fn test_extract_version_as_of_tag_case_insensitive() {
        let sql = "SELECT * FROM t version as of 'my_tag'";
        let infos = extract_all_version_as_of(sql);
        assert_eq!(infos.len(), 1);
        let info = &infos[0];
        assert_eq!(info.version, "my_tag");
        assert_eq!(info.table_name, "t");
        let rewritten = format!(
            "{}__uuid{}",
            &sql[..info.clause_range.0],
            &sql[info.clause_range.1..]
        );
        assert_eq!(rewritten, "SELECT * FROM __uuid");
    }

    #[test]
    fn test_extract_version_as_of_numeric_still_works() {
        let sql = "SELECT * FROM t VERSION AS OF 123";
        let infos = extract_all_version_as_of(sql);
        assert_eq!(infos.len(), 1);
        assert_eq!(infos[0].version, "123");
        assert_eq!(infos[0].table_name, "t");
    }

    #[test]
    fn test_extract_version_as_of_multiple() {
        // JOIN two time-travel tables
        let sql = "SELECT * FROM t1 VERSION AS OF 1 JOIN t2 VERSION AS OF 2 ON t1.id = t2.id";
        let infos = extract_all_version_as_of(sql);
        assert_eq!(infos.len(), 2);
        assert_eq!(infos[0].version, "1");
        assert_eq!(infos[0].table_name, "t1");
        assert_eq!(infos[1].version, "2");
        assert_eq!(infos[1].table_name, "t2");
    }

    #[test]
    fn test_for_version_as_of_rewrite_range() {
        let sql = r#"SELECT 'FOR VERSION AS OF 3' FROM db."t$branch_rt$files" fOr
                      VERSION AS OF 'tag' AS a JOIN "for" VERSION AS OF 2 AS b ON true"#;
        let infos = extract_all_version_as_of(sql);
        assert_eq!(infos.len(), 2);
        assert_eq!(infos[0].table_name, r#"db."t$branch_rt$files""#);
        assert_eq!(infos[0].version, "tag");
        assert_eq!(infos[1].table_name, r#""for""#);
        let mut rewritten = sql.to_string();
        for info in infos.iter().rev() {
            rewritten.replace_range(info.clause_range.0..info.clause_range.1, "tmp");
        }
        assert_eq!(
            rewritten,
            "SELECT 'FOR VERSION AS OF 3' FROM tmp AS a JOIN tmp AS b ON true"
        );
        for sql in [
            "SELECT * FROM for VERSION AS OF 1",
            "SELECT * FROM /* hint */ for VERSION AS OF 1",
            "SELECT * FROM t JOIN -- hint\nfor VERSION AS OF 1 ON true",
        ] {
            let infos = extract_all_version_as_of(sql);
            assert_eq!(infos[0].table_name, "for", "{sql}");
        }
        let infos = extract_all_version_as_of("SELECT * FROM db.join FOR VERSION AS OF 1");
        assert_eq!(infos[0].table_name, "db.join");
    }

    #[test]
    fn test_extract_version_as_of_skips_string_literal() {
        let sql = "SELECT * FROM t WHERE note = 'version as of 1'";
        let infos = extract_all_version_as_of(sql);
        assert!(infos.is_empty());
    }

    #[test]
    fn test_extract_version_as_of_skips_comment() {
        let sql = "SELECT * FROM t -- version as of 1\n WHERE id > 0";
        let infos = extract_all_version_as_of(sql);
        assert!(infos.is_empty());
    }

    #[test]
    fn test_time_travel_keeps_quoted_table_reference() {
        let table = r#"paimon."my db"."with ""quote"", (space""#;
        let version_sql = format!("SELECT 'İ' FROM {table} VERSION AS OF 1");
        let versions = extract_all_version_as_of(&version_sql);
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].table_name, table);
        assert_eq!(
            &version_sql[versions[0].clause_range.0..versions[0].clause_range.1],
            format!("{table} VERSION AS OF 1")
        );

        let timestamp_sql = format!("SELECT 'İ' FROM {table} TIMESTAMP AS OF '2024-01-01'");
        let timestamps = extract_all_timestamp_as_of(&timestamp_sql);
        assert_eq!(timestamps.len(), 1);
        assert_eq!(timestamps[0].table_name, table);
        assert_eq!(
            &timestamp_sql[timestamps[0].clause_range.0..timestamps[0].clause_range.1],
            format!("{table} TIMESTAMP AS OF '2024-01-01'")
        );
    }

    #[test]
    fn test_contains_time_travel_keyword() {
        assert!(contains_time_travel_keyword(
            "SELECT * FROM t VERSION AS OF 1"
        ));
        assert!(contains_time_travel_keyword(
            "SELECT * FROM t TIMESTAMP AS OF '2024-01-01 00:00:00'"
        ));
        // Inside string literal — should NOT match
        assert!(!contains_time_travel_keyword(
            "SELECT * FROM t WHERE note = 'version as of 1'"
        ));
        // Inside comment — should NOT match
        assert!(!contains_time_travel_keyword(
            "SELECT * FROM t -- version as of 1"
        ));
        assert!(!contains_time_travel_keyword(
            "SELECT * FROM t /* timestamp as of now */ WHERE id > 0"
        ));
        assert!(!contains_time_travel_keyword(
            r#"SELECT * FROM "version as of 1""#
        ));
        assert!(!contains_time_travel_keyword(
            "SELECT * FROM `timestamp as of now`"
        ));
        // No keyword at all
        assert!(!contains_time_travel_keyword("SELECT * FROM t"));
    }

    #[test]
    fn test_extract_timestamp_as_of() {
        let sql = "SELECT * FROM paimon.default.t TIMESTAMP AS OF '2024-01-15 10:30:00'";
        let infos = extract_all_timestamp_as_of(sql);
        assert_eq!(infos.len(), 1);
        let info = &infos[0];
        assert_eq!(info.timestamp, "2024-01-15 10:30:00");
        assert_eq!(info.table_name, "paimon.default.t");
        let rewritten = format!(
            "{}__uuid{}",
            &sql[..info.clause_range.0],
            &sql[info.clause_range.1..]
        );
        assert_eq!(rewritten, "SELECT * FROM __uuid");
    }

    #[test]
    fn test_extract_timestamp_as_of_case_insensitive() {
        let sql = "SELECT * FROM t timestamp as of '2024-06-01 00:00:00'";
        let infos = extract_all_timestamp_as_of(sql);
        assert_eq!(infos.len(), 1);
        let info = &infos[0];
        assert_eq!(info.timestamp, "2024-06-01 00:00:00");
        assert_eq!(info.table_name, "t");
        let rewritten = format!(
            "{}__uuid{}",
            &sql[..info.clause_range.0],
            &sql[info.clause_range.1..]
        );
        assert_eq!(rewritten, "SELECT * FROM __uuid");
    }

    #[test]
    fn test_for_timestamp_as_of_rewrite_range() {
        let sql = r#"SELECT 'İ' FROM db."t$branch_rt$files" fOr /* old */
                      TIMESTAMP  AS OF '2024-01-01 00:00:00' AS a
                      JOIN "for" TIMESTAMP AS OF '2024-01-02 00:00:00' AS b ON true"#;
        let infos = extract_all_timestamp_as_of(sql);
        assert_eq!(infos.len(), 2);
        assert_eq!(infos[0].table_name, r#"db."t$branch_rt$files""#);
        assert_eq!(infos[0].timestamp, "2024-01-01 00:00:00");
        assert_eq!(infos[1].table_name, r#""for""#);
        assert_eq!(infos[1].timestamp, "2024-01-02 00:00:00");
        let mut rewritten = sql.to_string();
        for info in infos.iter().rev() {
            rewritten.replace_range(info.clause_range.0..info.clause_range.1, "tmp");
        }
        assert_eq!(
            rewritten.split_whitespace().collect::<Vec<_>>().join(" "),
            "SELECT 'İ' FROM tmp AS a JOIN tmp AS b ON true"
        );
    }

    #[test]
    fn test_extract_timestamp_as_of_not_present() {
        let sql = "SELECT * FROM t";
        assert!(extract_all_timestamp_as_of(sql).is_empty());
    }
}
