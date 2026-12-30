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

//! UPDATE execution for Paimon tables.
//!
//! Supports three execution paths:
//! - **Deduplicate primary-key tables**: complete-row upserts via the normal writer.
//! - **Data evolution tables**: partial-column writes via [`paimon::table::DataEvolutionWriter`].
//! - **Append-only tables** (no PK, no deletion vectors): copy-on-write file rewriting
//!   via [`paimon::table::CopyOnWriteMergeWriter`].

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Column, TableReference};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{AssignmentTarget, ObjectName, TableFactor, Update};

use futures::TryStreamExt;
use paimon::spec::{CoreOptions, DataField, DataType, RowKind};
use paimon::table::{CopyOnWriteMergeWriter, Table};

use crate::error::to_datafusion_error;
use crate::merge_into::{
    build_dml_selection_clause, dml_table_alias, extract_tracking_columns, is_delete_conflict,
    is_row_id_conflict, ok_result, plan_data_evolution_rows, project_update_columns,
    quote_identifier, register_cow_target_table, retry_on_conflict, validate_update_columns,
    TempTableTracker,
};
use crate::primary_key_dml;
use crate::sql_context::{normalize_schema_identifier, SQLContext};

/// Execute an UPDATE statement on a Paimon table.
pub(crate) async fn execute_update(
    ctx: &SQLContext,
    update: &Update,
    table: Table,
    target: &TableReference,
    enable_ident_normalization: bool,
) -> DFResult<DataFrame> {
    if let TableFactor::Table { alias: Some(a), .. } = &update.table.relation {
        return Err(DataFusionError::Plan(format!(
            "Table alias '{}' in UPDATE is not yet supported",
            a.name.value
        )));
    }
    if update.from.is_some() {
        return Err(DataFusionError::NotImplemented(
            "UPDATE ... FROM is not supported".into(),
        ));
    }
    if !update.table.joins.is_empty() {
        return Err(DataFusionError::NotImplemented(
            "UPDATE ... JOIN is not supported".into(),
        ));
    }
    if matches!(
        &update.table.relation,
        TableFactor::Table { args: Some(_), .. }
    ) {
        return Err(DataFusionError::NotImplemented(
            "UPDATE on table functions is not supported".into(),
        ));
    }
    if matches!(&update.table.relation, TableFactor::Table { sample, partitions, .. }
        if sample.is_some() || !partitions.is_empty())
    {
        return Err(DataFusionError::NotImplemented(
            "UPDATE with TABLESAMPLE or PARTITION is not supported".into(),
        ));
    }
    if update.returning.is_some() {
        return Err(DataFusionError::NotImplemented(
            "RETURNING is not supported in UPDATE".into(),
        ));
    }
    if update.output.is_some() {
        return Err(DataFusionError::NotImplemented(
            "OUTPUT is not supported in UPDATE".into(),
        ));
    }
    if let Some(clause) = update.or {
        return Err(DataFusionError::NotImplemented(format!(
            "{clause} is not supported in UPDATE"
        )));
    }

    let schema = table.schema();
    let core_options = CoreOptions::new(schema.options());

    if core_options.data_evolution_enabled() {
        execute_data_evolution_update(ctx, update, table, target, enable_ident_normalization).await
    } else if schema.trimmed_primary_keys().is_empty() {
        execute_cow_update(ctx, update, &table, target, enable_ident_normalization).await
    } else {
        execute_primary_key_update(ctx, update, &table, target, enable_ident_normalization).await
    }
}

async fn execute_primary_key_update(
    ctx: &SQLContext,
    update: &Update,
    table: &Table,
    target: &TableReference,
    enable_ident_normalization: bool,
) -> DFResult<DataFrame> {
    primary_key_dml::validate_table(table, "UPDATE")?;
    if !update.optimizer_hints.is_empty()
        || !update.order_by.is_empty()
        || update.limit.is_some()
        || !matches!(&update.table.relation,
            TableFactor::Table {
                version: None, with_ordinality: false,
                json_path: None, with_hints, index_hints, ..
            } if with_hints.is_empty() && index_hints.is_empty())
    {
        return Err(DataFusionError::NotImplemented(
            "Primary-key UPDATE supports a single target, SET assignments and an optional WHERE clause".into(),
        ));
    }
    if update.assignments.iter().any(|assignment| {
        !matches!(&assignment.target, AssignmentTarget::ColumnName(name) if name.0.len() == 1)
    }) {
        return Err(DataFusionError::NotImplemented(
            "Primary-key UPDATE requires unqualified, top-level SET columns".into(),
        ));
    }
    let schema = table.schema();
    let (columns, expressions) =
        extract_set_assignments(update, table, target, enable_ident_normalization)?;
    for column in &columns {
        if schema.primary_keys().contains(column) || schema.partition_keys().contains(column) {
            return Err(DataFusionError::Plan(format!(
                "Primary-key UPDATE cannot modify primary-key or partition column '{column}'"
            )));
        }
    }
    // All assignments share the original row, including references to other SET columns.
    let projection = schema
        .fields()
        .iter()
        .map(|field| {
            let name = quote_identifier(field.name());
            match columns.iter().position(|column| column == field.name()) {
                Some(index) => format!("({}) AS {name}", expressions[index]),
                None => name,
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let input = primary_key_dml::plan_input(
        ctx,
        table,
        &update.table.to_string(),
        &projection,
        update.selection.as_ref(),
        "UPDATE",
    )
    .await?;
    let target_schema =
        paimon::arrow::build_target_arrow_schema(schema.fields()).map_err(to_datafusion_error)?;
    let projection = target_schema
        .fields()
        .iter()
        .map(|field| {
            Expr::Column(Column::from_name(field.name()))
                .cast_to(field.data_type(), input.schema())
                .map(|expr| expr.alias(field.name()))
        })
        .collect::<DFResult<Vec<_>>>()?;
    let input = input.select(projection)?;
    primary_key_dml::write_rows(ctx, table, input, RowKind::UpdateAfter, "UPDATE").await
}

// ---------------------------------------------------------------------------
// Data evolution path
// ---------------------------------------------------------------------------

/// Execute UPDATE on a data evolution table with retry on row ID conflict.
async fn execute_data_evolution_update(
    ctx: &SQLContext,
    update: &Update,
    table: Table,
    target: &TableReference,
    enable_ident_normalization: bool,
) -> DFResult<DataFrame> {
    retry_on_conflict("UPDATE", is_row_id_conflict, || {
        execute_update_once(ctx, update, &table, target, enable_ident_normalization)
    })
    .await
}

/// Expose the SQL target name to WHERE and ORDER BY without changing the scan.
/// A plain SQL alias is unqualified, so it would also match other catalogs and schemas.
#[derive(Debug)]
struct UpdateTargetAlias {
    marker: String,
    name: TableReference,
}

impl RelationPlanner for UpdateTargetAlias {
    fn plan_relation(
        &self,
        mut relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> DFResult<RelationPlanning> {
        if let TableFactor::Table { alias, .. } = &mut relation {
            if alias.as_ref().is_some_and(|a| a.name.value == self.marker) {
                *alias = None;
                let plan = LogicalPlanBuilder::from(context.plan(relation)?)
                    .alias(self.name.clone())?
                    .build()?;
                return Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
                    plan, None,
                ))));
            }
        }
        Ok(RelationPlanning::Original(Box::new(relation)))
    }
}

/// Single attempt of UPDATE execution.
async fn execute_update_once(
    ctx: &SQLContext,
    update: &Update,
    table: &Table,
    target: &TableReference,
    enable_ident_normalization: bool,
) -> DFResult<DataFrame> {
    // 1. Extract SET assignments
    let (columns, exprs) =
        extract_set_assignments(update, table, target, enable_ident_normalization)?;

    // 2. Plan the target rows with filtering, ordering, and limit.
    // Quote every component to preserve case and catalog names such as "table".
    let mut table_ref = target
        .to_vec()
        .iter()
        .map(|part| quote_identifier(part))
        .collect::<Vec<_>>()
        .join(".");

    let select_parts: Vec<String> =
        std::iter::once("\"_ROW_ID\"".to_string())
            .chain(columns.iter().zip(exprs.iter()).map(|(col, expr)| {
                format!("{expr} AS {}", quote_identifier(&format!("__upd_{col}")))
            }))
            .collect();

    let selection_clause = build_dml_selection_clause(
        update.selection.as_ref(),
        &update.order_by,
        update.limit.as_ref(),
    );

    let TableFactor::Table { name, .. } = &update.table.relation else {
        unreachable!("handle_update requires a table name")
    };
    let sql_name = object_name_to_table_reference(name.clone(), enable_ident_normalization)?;
    let alias = quote_identifier(sql_name.table());
    let session = if sql_name.resolved_eq(target) {
        ctx.ctx().clone()
    } else {
        // Mark only the generated FROM item, leaving expression subqueries alone.
        let marker = format!("__paimon_update_{}", uuid::Uuid::new_v4().simple());
        table_ref.push_str(&format!(" AS {marker}"));
        let mut state = ctx.ctx().state();
        let defaults = &state.config_options().catalog;
        let name = sql_name.resolve(&defaults.default_catalog, &defaults.default_schema);
        state.register_relation_planner(Arc::new(UpdateTargetAlias {
            marker,
            name: name.into(),
        }))?;
        SessionContext::new_with_state(state)
    };
    let select_clause = select_parts.join(", ");
    let query_sql = format!(
        "SELECT {select_clause} FROM (SELECT * FROM {table_ref}{selection_clause}) AS {alias}"
    );
    let mut input = plan_data_evolution_rows(&session, table, &query_sql).await?;
    let mut columns = columns;
    let views = table.schema().core_options().blob_view_fields();
    // Drop identity assignments after SQL name resolution. The partial writer
    // leaves the reference untouched even when it currently resolves to NULL.
    if let LogicalPlan::Projection(projection) = input.logical_plan() {
        let mut expressions = projection.expr.iter().skip(1); // first column is _ROW_ID
        let original_len = columns.len();
        columns.retain(|name| {
            let expr = expressions.next();
            !views.contains(name)
                || !expr.is_some_and(
                    |expr| matches!(expr.clone().unalias(), Expr::Column(c) if c.name == *name),
                )
        });
        if columns.len() != original_len {
            let names = columns
                .iter()
                .map(|name| format!("__upd_{name}"))
                .collect::<Vec<_>>();
            let selected = std::iter::once("_ROW_ID")
                .chain(names.iter().map(String::as_str))
                .collect::<Vec<_>>();
            input = input.select_columns(&selected)?;
        }
    }

    // 3. Validate storage constraints before executing the query.
    let wb = table.new_write_builder();
    let mut table_update = wb
        .new_data_evolution_writer(columns.clone())
        .map_err(to_datafusion_error)?;
    let batches = input.collect().await?;

    // 4. Project update columns (rename __upd_X → X)
    let total_count: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
    if total_count == 0 || columns.is_empty() {
        return ok_result(ctx.ctx(), total_count);
    }

    let update_batches = project_update_columns(&batches, &columns)?;
    for batch in update_batches {
        table_update
            .add_matched_batch(batch)
            .map_err(to_datafusion_error)?;
    }

    // 5. Commit
    let messages = table_update
        .prepare_commit()
        .await
        .map_err(to_datafusion_error)?;
    if !messages.is_empty() {
        wb.try_new_commit()
            .map_err(to_datafusion_error)?
            .commit(messages)
            .await
            .map_err(to_datafusion_error)?;
    }

    ok_result(ctx.ctx(), total_count)
}

// ---------------------------------------------------------------------------
// Copy-on-Write path (append-only tables, no PK)
// ---------------------------------------------------------------------------

/// Execute UPDATE on an append-only table with retry on delete conflict.
async fn execute_cow_update(
    ctx: &SQLContext,
    update: &Update,
    table: &Table,
    target: &TableReference,
    enable_ident_normalization: bool,
) -> DFResult<DataFrame> {
    retry_on_conflict("CoW UPDATE", is_delete_conflict, || {
        execute_cow_update_once(ctx, update, table, target, enable_ident_normalization)
    })
    .await
}

/// Single attempt of CoW UPDATE execution.
async fn execute_cow_update_once(
    ctx: &SQLContext,
    update: &Update,
    table: &Table,
    target: &TableReference,
    enable_ident_normalization: bool,
) -> DFResult<DataFrame> {
    let (columns, exprs) =
        extract_set_assignments(update, table, target, enable_ident_normalization)?;

    let mut writer = CopyOnWriteMergeWriter::new(table, columns.clone(), None)
        .await
        .map_err(to_datafusion_error)?;

    let mut temp_tracker = TempTableTracker::new(ctx);
    let cow_table_name = register_cow_target_table(ctx, table, &writer, &mut temp_tracker)?;

    // The read schema permits runtime NULLs. Validate assignments against the
    // declared write schema before staging rewritten files.
    let target_schema = paimon::arrow::build_target_arrow_schema(table.schema().fields())
        .map_err(to_datafusion_error)?;
    let update_indices = columns
        .iter()
        .map(|column| target_schema.index_of(column))
        .collect::<Result<Vec<_>, _>>()?;
    let update_schema = Arc::new(target_schema.project(&update_indices)?);

    let total_count = execute_cow_update_inner(
        ctx.ctx(),
        update_schema,
        &exprs,
        &cow_table_name,
        update,
        &mut writer,
    )
    .await?;

    let messages = writer.prepare_commit().await.map_err(to_datafusion_error)?;
    if !messages.is_empty() {
        let commit = table
            .new_write_builder()
            .try_new_commit()
            .map_err(to_datafusion_error)?;
        commit.commit(messages).await.map_err(to_datafusion_error)?;
    }

    ok_result(ctx.ctx(), total_count)
}

async fn execute_cow_update_inner(
    ctx: &SessionContext,
    update_schema: SchemaRef,
    exprs: &[String],
    cow_table_name: &str,
    update: &Update,
    writer: &mut CopyOnWriteMergeWriter,
) -> DFResult<u64> {
    let select_parts: Vec<String> = std::iter::once("\"__paimon_file_idx\"".to_string())
        .chain(std::iter::once("\"__paimon_row_offset\"".to_string()))
        .chain(
            update_schema
                .fields()
                .iter()
                .zip(exprs)
                .map(|(field, expr)| {
                    let name = quote_identifier(&format!("__upd_{}", field.name()));
                    format!("{expr} AS {name}")
                }),
        )
        .collect();

    let table_ref = update.table.to_string();
    let selection_clause = build_dml_selection_clause(
        update.selection.as_ref(),
        &update.order_by,
        update.limit.as_ref(),
    );
    let alias = dml_table_alias(ctx, &table_ref);
    let select_clause = select_parts.join(", ");
    let query_sql = format!(
        "SELECT {select_clause} FROM \
         (SELECT * FROM {cow_table_name} AS {alias}{selection_clause}) AS {alias}"
    );
    let mut batches = ctx.sql(&query_sql).await?.execute_stream().await?;

    // A value that does not fit the column is an error, not NULL.
    let cast_options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let mut update_value_batches: Vec<RecordBatch> = Vec::new();
    let mut total_count: u64 = 0;

    while let Some(batch) = batches.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }

        let (file_idx_col, row_offset_col) = extract_tracking_columns(&batch)?;

        let mut upd_columns = Vec::with_capacity(update_schema.fields().len());
        for field in update_schema.fields() {
            let prefixed = format!("__upd_{}", field.name());
            let idx = batch.schema().index_of(&prefixed).map_err(|e| {
                DataFusionError::Internal(format!("Column {prefixed} not found: {e}"))
            })?;
            upd_columns.push(cast_with_options(
                batch.column(idx).as_ref(),
                field.data_type(),
                &cast_options,
            )?);
        }
        let upd_batch = RecordBatch::try_new(Arc::clone(&update_schema), upd_columns)?;

        let current_batch_idx = update_value_batches.len();
        update_value_batches.push(upd_batch);

        for row in 0..batch.num_rows() {
            let file_idx = file_idx_col.value(row) as usize;
            let row_offset = row_offset_col.value(row) as usize;
            writer.add_matched_update(file_idx, row_offset, current_batch_idx, row);
            total_count += 1;
        }
    }

    if !update_value_batches.is_empty() {
        writer.set_update_batches(update_value_batches);
    }

    Ok(total_count)
}

/// Resolve SET targets before planning expressions or opening a writer.
fn extract_set_assignments(
    update: &Update,
    table: &Table,
    target: &TableReference,
    enable_ident_normalization: bool,
) -> DFResult<(Vec<String>, Vec<String>)> {
    let fields = table.schema().fields();
    let mut columns = Vec::new();
    let mut exprs = Vec::new();
    for assignment in &update.assignments {
        let col_name = match &assignment.target {
            AssignmentTarget::ColumnName(name) => {
                resolve_set_column(name, target, fields, enable_ident_normalization)?
            }
            AssignmentTarget::Tuple(_) => {
                return Err(DataFusionError::Plan(
                    "Tuple assignment in UPDATE SET is not supported".to_string(),
                ));
            }
        };
        columns.push(col_name);
        exprs.push(assignment.value.to_string());
    }
    validate_update_columns(&columns, fields)?;
    Ok((columns, exprs))
}

fn resolve_set_column(
    name: &ObjectName,
    target: &TableReference,
    fields: &[DataField],
    normalize: bool,
) -> DFResult<String> {
    // A quoted name such as "payload.value" is a single top-level column.
    let invalid = || DataFusionError::Plan(format!("Invalid column name in SET: {name}"));
    let (column, prefix) = name.0.split_last().ok_or_else(invalid)?;
    let column = normalize_schema_identifier(column.as_ident().ok_or_else(invalid)?, normalize);
    if prefix.is_empty() {
        return Ok(column);
    }

    let qualifier = object_name_to_table_reference(ObjectName(prefix.to_vec()), normalize)?;
    if !qualifier.resolved_eq(target) {
        return Err(DataFusionError::Plan(format!(
            "UPDATE assignment target '{name}' must reference a top-level column of '{target}'"
        )));
    }
    // A table and a ROW field can share a name. Never silently choose the
    // top-level column when the same path also identifies a nested field.
    let nested = [
        qualifier.catalog(),
        qualifier.schema(),
        Some(qualifier.table()),
    ]
    .into_iter()
    .flatten()
    .try_fold(fields, |fields, part| {
        let field = fields.iter().find(|field| field.name() == part)?;
        match field.data_type() {
            DataType::Row(row) => Some(row.fields()),
            _ => None,
        }
    });
    if nested.is_some_and(|fields| fields.iter().any(|field| field.name() == column)) {
        return Err(DataFusionError::Plan(format!(
            "Ambiguous UPDATE assignment target '{name}': use an unqualified top-level column"
        )));
    }
    Ok(column)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use datafusion::arrow::array::{Int32Array, StringViewArray, UInt64Array};
    use datafusion::sql::sqlparser::dialect::GenericDialect;
    use datafusion::sql::sqlparser::parser::Parser;
    use paimon::catalog::{Catalog, Identifier};
    use paimon::{CatalogOptions, FileSystemCatalog, Options};
    use tempfile::TempDir;

    async fn setup_sql_context() -> (TempDir, SQLContext, Arc<FileSystemCatalog>) {
        let temp_dir = TempDir::new().unwrap();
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

        (temp_dir, sql_context, catalog)
    }

    async fn setup_data_evolution_table(
        name: &str,
    ) -> (TempDir, SQLContext, Table, TableReference) {
        let (tmp, sql_context, catalog) = setup_sql_context().await;

        sql_context
            .sql(&format!(
                "CREATE TABLE paimon.test_db.{name} (id INT, name VARCHAR, value INT) WITH ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')"
            ))
            .await
            .unwrap();

        sql_context
            .sql(&format!(
                "INSERT INTO paimon.test_db.{name} (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20), (3, 'charlie', 30)"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let table = catalog
            .get_table(&Identifier::new("test_db", name))
            .await
            .unwrap();

        let target = TableReference::full("paimon", "test_db", name);
        (tmp, sql_context, table, target)
    }

    fn parse_update(sql: &str) -> Update {
        let dialect = GenericDialect {};
        let stmts = Parser::parse_sql(&dialect, sql).unwrap();
        match stmts.into_iter().next().unwrap() {
            datafusion::sql::sqlparser::ast::Statement::Update(u) => u,
            _ => panic!("Expected UPDATE statement"),
        }
    }

    #[test]
    fn test_resolve_set_column_normalizes_identifiers() {
        let target = TableReference::full("paimon", "db", "t");
        for (sql, enabled, expected) in [
            ("UPDATE t SET VALUE = 1", true, "value"),
            ("UPDATE t SET \"VALUE\" = 1", true, "VALUE"),
            ("UPDATE t SET VALUE = 1", false, "VALUE"),
            ("UPDATE t SET DB.T.VALUE = 1", true, "value"),
            (r#"UPDATE t SET "t"."Value.Name" = 1"#, true, "Value.Name"),
        ] {
            let update = parse_update(sql);
            let AssignmentTarget::ColumnName(name) = &update.assignments[0].target else {
                panic!("expected column assignment");
            };
            assert_eq!(
                resolve_set_column(name, &target, &[], enabled).unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn test_update_rejects_unknown_and_duplicate_target_columns() {
        let (_tmp, sql_context, _catalog) = setup_sql_context().await;

        for (table_name, options) in [
            ("t_update_columns_cow", ""),
            (
                "t_update_columns_data_evolution",
                "WITH (
                    'data-evolution.enabled' = 'true',
                    'row-tracking.enabled' = 'true'
                )",
            ),
        ] {
            sql_context
                .sql(&format!(
                    "CREATE TABLE paimon.test_db.{table_name} (
                        id INT,
                        value INT
                    ) {options}"
                ))
                .await
                .unwrap();
            sql_context
                .sql(&format!(
                    "INSERT INTO paimon.test_db.{table_name} (id, value) VALUES (1, 10)"
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();

            for (assignments, expected_error) in [
                ("\"VALUE\" = 3", "Unknown column 'VALUE' in UPDATE"),
                ("value = 3, VALUE = 4", "Duplicate column 'value' in UPDATE"),
            ] {
                let err = sql_context
                    .sql(&format!(
                        "UPDATE paimon.test_db.{table_name} SET {assignments}"
                    ))
                    .await
                    .unwrap_err();
                assert!(
                    err.to_string().contains(expected_error),
                    "Error '{err}' does not contain '{expected_error}'"
                );
            }
        }
    }

    fn collect_rows(batches: &[datafusion::arrow::array::RecordBatch]) -> Vec<(i32, String, i32)> {
        let mut rows = Vec::new();
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let names = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let values = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((ids.value(i), names.value(i).to_string(), values.value(i)));
            }
        }
        rows
    }

    #[tokio::test]
    async fn test_update_with_where() {
        let (_tmp, sql_context, table, target) = setup_data_evolution_table("t_with_where").await;

        let update =
            parse_update("UPDATE paimon.test_db.t_with_where SET name = 'ALICE' WHERE id = 1");
        execute_update(&sql_context, &update, table, &target, true)
            .await
            .unwrap();

        let batches = sql_context
            .sql("SELECT id, name, value FROM paimon.test_db.t_with_where ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let rows = collect_rows(&batches);
        assert_eq!(
            rows,
            vec![
                (1, "ALICE".to_string(), 10),
                (2, "bob".to_string(), 20),
                (3, "charlie".to_string(), 30),
            ]
        );
    }

    #[tokio::test]
    async fn test_update_without_where() {
        let (_tmp, sql_context, table, target) =
            setup_data_evolution_table("t_without_where").await;

        let update = parse_update("UPDATE paimon.test_db.t_without_where SET VALUE = 99");
        execute_update(&sql_context, &update, table, &target, true)
            .await
            .unwrap();

        let batches = sql_context
            .sql("SELECT id, name, value FROM paimon.test_db.t_without_where ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let rows = collect_rows(&batches);
        assert_eq!(
            rows,
            vec![
                (1, "alice".to_string(), 99),
                (2, "bob".to_string(), 99),
                (3, "charlie".to_string(), 99),
            ]
        );
    }

    #[tokio::test]
    async fn test_update_multiple_columns() {
        let (_tmp, sql_context, table, target) = setup_data_evolution_table("t_multi_col").await;

        let update = parse_update(
            "UPDATE paimon.test_db.t_multi_col SET name = 'updated', value = 0 WHERE id = 2",
        );
        execute_update(&sql_context, &update, table, &target, true)
            .await
            .unwrap();

        let batches = sql_context
            .sql("SELECT id, name, value FROM paimon.test_db.t_multi_col ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let rows = collect_rows(&batches);
        assert_eq!(
            rows,
            vec![
                (1, "alice".to_string(), 10),
                (2, "updated".to_string(), 0),
                (3, "charlie".to_string(), 30),
            ]
        );
    }

    #[tokio::test]
    async fn test_update_no_matching_rows() {
        let (_tmp, sql_context, table, target) = setup_data_evolution_table("t_no_match").await;

        let update =
            parse_update("UPDATE paimon.test_db.t_no_match SET name = 'nobody' WHERE id = 99");
        let result = execute_update(&sql_context, &update, table, &target, true)
            .await
            .unwrap();
        let batches = result.collect().await.unwrap();
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn test_update_row_id_stability() {
        let (_tmp, sql_context, table, target) = setup_data_evolution_table("t_row_id").await;

        // Get row IDs before update
        let before = sql_context
            .sql("SELECT id, \"_ROW_ID\" FROM paimon.test_db.t_row_id ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let update = parse_update("UPDATE paimon.test_db.t_row_id SET name = 'ALICE' WHERE id = 1");
        execute_update(&sql_context, &update, table, &target, true)
            .await
            .unwrap();

        // Get row IDs after update
        let after = sql_context
            .sql("SELECT id, \"_ROW_ID\" FROM paimon.test_db.t_row_id ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Row IDs should remain the same
        assert_eq!(before, after);
    }

    // -----------------------------------------------------------------------
    // CoW UPDATE tests (append-only tables)
    // -----------------------------------------------------------------------

    async fn setup_append_only_table(name: &str) -> (TempDir, SQLContext) {
        let (tmp, sql_context, _catalog) = setup_sql_context().await;

        sql_context
            .sql(&format!(
                "CREATE TABLE paimon.test_db.{name} (id INT, name VARCHAR, value INT)"
            ))
            .await
            .unwrap();

        sql_context
            .sql(&format!(
                "INSERT INTO paimon.test_db.{name} (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20), (3, 'charlie', 30)"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        (tmp, sql_context)
    }

    async fn query_rows(sql_context: &SQLContext, table: &str) -> Vec<(i32, String, i32)> {
        let batches = sql_context
            .sql(&format!("SELECT id, name, value FROM {table} ORDER BY id"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        collect_rows(&batches)
    }

    #[tokio::test]
    async fn test_cow_update_with_where() {
        let (_tmp, sql_context) = setup_append_only_table("t_cow_where").await;

        sql_context
            .sql("UPDATE paimon.test_db.t_cow_where SET name = 'ALICE' WHERE id = 1")
            .await
            .unwrap();

        let rows = query_rows(&sql_context, "paimon.test_db.t_cow_where").await;
        assert_eq!(
            rows,
            vec![
                (1, "ALICE".to_string(), 10),
                (2, "bob".to_string(), 20),
                (3, "charlie".to_string(), 30),
            ]
        );
    }

    #[tokio::test]
    async fn test_cow_update_without_where() {
        let (_tmp, sql_context) = setup_append_only_table("t_cow_no_where").await;

        let result = sql_context
            .sql("UPDATE paimon.test_db.t_cow_no_where SET VALUE = 99")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 3);

        let rows = query_rows(&sql_context, "paimon.test_db.t_cow_no_where").await;
        assert_eq!(
            rows,
            vec![
                (1, "alice".to_string(), 99),
                (2, "bob".to_string(), 99),
                (3, "charlie".to_string(), 99),
            ]
        );
    }

    #[tokio::test]
    async fn test_cow_update_multiple_columns() {
        let (_tmp, sql_context) = setup_append_only_table("t_cow_multi").await;

        sql_context
            .sql("UPDATE paimon.test_db.t_cow_multi SET name = 'updated', value = 0 WHERE id = 2")
            .await
            .unwrap();

        let rows = query_rows(&sql_context, "paimon.test_db.t_cow_multi").await;
        assert_eq!(
            rows,
            vec![
                (1, "alice".to_string(), 10),
                (2, "updated".to_string(), 0),
                (3, "charlie".to_string(), 30),
            ]
        );
    }

    #[tokio::test]
    async fn test_cow_update_no_matching_rows() {
        let (_tmp, sql_context) = setup_append_only_table("t_cow_nomatch").await;

        let result = sql_context
            .sql("UPDATE paimon.test_db.t_cow_nomatch SET name = 'nobody' WHERE id = 99")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn test_cow_update_expression() {
        let (_tmp, sql_context) = setup_append_only_table("t_cow_expr").await;

        sql_context
            .sql("UPDATE paimon.test_db.t_cow_expr SET value = value + 100 WHERE id >= 2")
            .await
            .unwrap();

        let rows = query_rows(&sql_context, "paimon.test_db.t_cow_expr").await;
        assert_eq!(
            rows,
            vec![
                (1, "alice".to_string(), 10),
                (2, "bob".to_string(), 120),
                (3, "charlie".to_string(), 130),
            ]
        );
    }
}
