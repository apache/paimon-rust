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

//! Shared snapshot planning and writes for deduplicate primary-key mutations.

#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Int8Array, RecordBatch};
use datafusion::arrow::datatypes::{
    DataType, Field, Float32Type, Float64Type, Schema, UInt32Type, UInt64Type,
};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, JoinType};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::{
    binary_expr, create_udf, ColumnarValue, Expr, LogicalPlan, Operator, Volatility,
};
use datafusion::prelude::DataFrame;
use futures::StreamExt;

use paimon::spec::{MergeEngine, RowKind, VALUE_KIND_FIELD_NAME};
use paimon::table::Table;

use crate::error::to_datafusion_error;
use crate::merge_into::ok_result;
use crate::physical_plan::sink::to_paimon_batch;
use crate::sql_context::SQLContext;
use crate::table::PaimonTableProvider;

pub(crate) fn validate_table(table: &Table, operation: &str) -> DFResult<()> {
    let options = table.schema().core_options();
    if options.merge_engine().map_err(to_datafusion_error)? != MergeEngine::Deduplicate {
        return Err(DataFusionError::Plan(format!(
            "{operation} on primary-key tables requires merge-engine=deduplicate"
        )));
    }
    // Masked values cannot safely identify the keys or preserve unassigned fields.
    if options.query_auth_enabled() {
        return Err(DataFusionError::NotImplemented(format!(
            "{operation} on query-authorized primary-key tables is not supported"
        )));
    }
    if options.rowkind_field().is_some() {
        return Err(DataFusionError::NotImplemented(format!(
            "{operation} on primary-key tables with rowkind.field is not supported"
        )));
    }
    Ok(())
}

pub(crate) async fn write_rows(
    ctx: &SQLContext,
    table: &Table,
    input: DataFrame,
    kind: RowKind,
    operation: &str,
) -> DFResult<DataFrame> {
    let resources =
        crate::memory::writer_resources(&ctx.ctx().task_ctx()).map_err(to_datafusion_error)?;
    let write_builder = table.new_write_builder().with_resources(resources);
    let commit = write_builder
        .try_new_commit()
        .map_err(to_datafusion_error)?;
    let mut writer = write_builder.new_write().map_err(to_datafusion_error)?;

    let staged = async {
        let mut stream = input.execute_stream().await?;
        let mut matched_rows = 0;
        while let Some(batch) = stream.next().await {
            let batch = to_paimon_batch(batch?, false)?;
            matched_rows += batch.num_rows() as u64;
            let schema = batch.schema();
            let mut fields = schema.fields().to_vec();
            let mut columns = batch.columns().to_vec();
            fields.push(Arc::new(Field::new(
                VALUE_KIND_FIELD_NAME,
                DataType::Int8,
                false,
            )));
            columns.push(Arc::new(Int8Array::from(vec![
                kind.to_value();
                batch.num_rows()
            ])));
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
                columns,
            )?;
            writer
                .write_arrow_batch(&batch)
                .await
                .map_err(to_datafusion_error)?;
        }
        let messages = writer.prepare_commit().await.map_err(to_datafusion_error)?;
        Ok::<_, DataFusionError>((matched_rows, messages))
    }
    .await;
    // Close unprepared output even on scan failure; prepared files are caller-owned.
    writer.close().await;
    let (matched_rows, messages) = staged?;
    if !messages.is_empty() {
        // Publication may have succeeded even on error. Keep prepared files for recovery.
        commit.commit(messages).await.map_err(|error| {
            let context = format!(
                "Primary-key {operation} commit failed for table '{}' (commit_user={}, matched_rows={matched_rows}); prepared files retained",
                table.identifier(),
                write_builder.commit_user(),
            );
            log::warn!("{context}: {error}");
            to_datafusion_error(error).context(context)
        })?;
    }
    ok_result(ctx.ctx(), matched_rows)
}

pub(crate) async fn plan_input(
    ctx: &SQLContext,
    table: &Table,
    table_ref: &str,
    projection: &str,
    selection: Option<&datafusion::sql::sqlparser::ast::Expr>,
    operation: &str,
) -> DFResult<DataFrame> {
    let snapshot = table
        .resolve_read_snapshot()
        .await
        .map_err(to_datafusion_error)?;
    let where_clause = selection
        .map(|predicate| format!(" WHERE {predicate}"))
        .unwrap_or_default();
    let matched = ctx
        .ctx()
        .sql(&format!(
            "SELECT {projection} FROM {table_ref}{where_clause}"
        ))
        .await?;
    let is_live_target = |provider: &PaimonTableProvider| {
        let source = provider.table();
        source.identifier() == table.identifier()
            && source.location() == table.location()
            && source.branch() == table.branch()
            && !source.is_time_traveled()
            && !source.schema().core_options().has_time_travel_selector()
            && !source
                .schema()
                .options()
                .contains_key("incremental-between-timestamp")
    };
    // Validate the direct FROM source: a view can synthesize keys or hide scans.
    let source = match matched.logical_plan() {
        LogicalPlan::Projection(projection) => projection.input.as_ref(),
        plan => plan,
    };
    let source = match source {
        LogicalPlan::Filter(filter) => filter.input.as_ref(),
        plan => plan,
    };
    let target_changed = || {
        DataFusionError::Plan(format!(
            "{operation} target changed during planning or uses historical/incremental read options"
        ))
    };
    let LogicalPlan::TableScan(scan) = source else {
        return Err(target_changed());
    };
    let provider = source_as_provider(&scan.source)?;
    let Some(provider) = provider.downcast_ref::<PaimonTableProvider>() else {
        return Err(target_changed());
    };
    if !is_live_target(provider) {
        return Err(target_changed());
    }
    validate_read_options(provider.table(), table, operation)?;
    let (preserved, needs_values) = mutation_views(provider.table(), matched.logical_plan())?;
    let raw_only = !preserved.is_empty() && !needs_values;
    let references = (!preserved.is_empty() && needs_values).then(|| {
        provider
            .clone()
            .with_primary_key_mutation_snapshot(snapshot.as_ref(), true)
    });
    // Pin live self-references; preserve explicit historical and incremental reads.
    let plan = matched
        .into_unoptimized_plan()
        .transform_up_with_subqueries(|plan| {
            let LogicalPlan::TableScan(mut scan) = plan else {
                return Ok(Transformed::no(plan));
            };
            let Ok(provider) = source_as_provider(&scan.source) else {
                return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
            };
            if let Some(provider) = provider.downcast_ref::<PaimonTableProvider>() {
                if is_live_target(provider) {
                    validate_read_options(provider.table(), table, operation)?;
                    scan.source = provider_as_source(Arc::new(
                        provider
                            .clone()
                            .with_primary_key_mutation_snapshot(snapshot.as_ref(), raw_only),
                    ));
                    return Ok(Transformed::yes(LogicalPlan::TableScan(scan)));
                }
            }
            Ok(Transformed::no(LogicalPlan::TableScan(scan)))
        })?
        .data;
    let matched = DataFrame::new(ctx.ctx().state(), plan);
    let Some(references) = references else {
        return Ok(matched);
    };

    // SQL expressions must see logical values, while the writer must retain
    // the original reference even when that value is null. Fetch only the
    // keys and untouched references from the same deduplicated snapshot.
    let schema = table.schema();
    let keys = schema.primary_keys();
    let raw_columns = schema
        .fields()
        .iter()
        .map(|field| field.name())
        .filter(|name| preserved.contains(*name) || keys.iter().any(|key| key == name))
        .collect::<Vec<_>>();
    let raw = ctx
        .ctx()
        .read_table(Arc::new(references))?
        .select_columns(&raw_columns)?
        .alias("refs")?;
    let logical_columns = schema
        .fields()
        .iter()
        .map(|f| f.name())
        .filter(|name| !preserved.contains(*name))
        .collect::<Vec<_>>();
    let matched = matched.select_columns(&logical_columns)?.alias("matched")?;
    let column = |side: &str, name: &str| Expr::Column(Column::new(Some(side), name));
    // Paimon deduplicates null keys together when primary-key.nullable is set.
    let mut on = Vec::with_capacity(keys.len());
    for key in keys {
        let data_type = raw.schema().field_with_unqualified_name(key)?.data_type();
        let key_expr = |side| mutation_key(column(side, key), data_type);
        on.push(binary_expr(
            key_expr("matched"),
            Operator::IsNotDistinctFrom,
            key_expr("refs"),
        ));
    }
    matched
        .join_on(raw, JoinType::Inner, on)?
        .select(schema.fields().iter().map(|field| {
            let side = if preserved.contains(field.name()) {
                "refs"
            } else {
                "matched"
            };
            column(side, field.name()).alias(field.name())
        }))
}

/// SQL equality collapses signed zeros. Paimon's row encoding orders them
/// separately, so join floating keys by their physical bits, preserving nulls.
fn mutation_key(column: Expr, data_type: &DataType) -> Expr {
    let result = match data_type {
        DataType::Float32 => DataType::UInt32,
        DataType::Float64 => DataType::UInt64,
        _ => return column,
    };
    create_udf(
        "paimon_float_key_bits",
        vec![data_type.clone()],
        result,
        Volatility::Immutable,
        Arc::new(|args| {
            let values = args[0].to_array(1)?;
            let bits: ArrayRef = match values.data_type() {
                DataType::Float32 => Arc::new(
                    values
                        .as_primitive::<Float32Type>()
                        .unary::<_, UInt32Type>(f32::to_bits),
                ),
                DataType::Float64 => Arc::new(
                    values
                        .as_primitive::<Float64Type>()
                        .unary::<_, UInt64Type>(f64::to_bits),
                ),
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "Unexpected floating key type {other}"
                    )))
                }
            };
            Ok(ColumnarValue::Array(bits))
        }),
    )
    .call(vec![column])
}

/// Identify passthrough view columns in the generated whole-row projection.
/// A single raw scan suffices unless a predicate or assignment needs a value.
fn mutation_views(table: &Table, plan: &LogicalPlan) -> DFResult<(HashSet<String>, bool)> {
    let options = table.schema().core_options();
    let views = options.blob_view_fields();
    if views.is_empty() || !options.blob_view_resolve_enabled() {
        return Ok((HashSet::new(), false));
    }
    let needs_value = |expr: &Expr| {
        expr.exists(|expr| {
            Ok(match expr {
                Expr::Column(column) => views.contains(&column.name),
                // Keep self-references and correlated subqueries on logical reads.
                Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_) => true,
                _ => false,
            })
        })
    };
    let mut preserved = views.clone();
    let mut needs_values = false;
    let source = if let LogicalPlan::Projection(projection) = plan {
        for (expr, field) in projection.expr.iter().zip(projection.schema.fields()) {
            if matches!(expr.clone().unalias(), Expr::Column(column) if column.name == *field.name())
            {
                continue;
            }
            preserved.remove(field.name());
            needs_values |= needs_value(expr)?;
        }
        projection.input.as_ref()
    } else {
        plan
    };
    if let LogicalPlan::Filter(filter) = source {
        needs_values |= needs_value(&filter.predicate)?;
    }
    Ok((preserved, needs_values))
}

fn validate_read_options(source: &Table, target: &Table, operation: &str) -> DFResult<()> {
    let source_schema = source.schema();
    let target_schema = target.schema();
    let source = source_schema.core_options();
    let target = target_schema.core_options();
    if source.merge_engine().map_err(to_datafusion_error)?
        != target.merge_engine().map_err(to_datafusion_error)?
        || source.sequence_fields() != target.sequence_fields()
        || source.sequence_field_sort_order_is_ascending()
            != target.sequence_field_sort_order_is_ascending()
        || source.bucket() != target.bucket()
        || source.bucket_function_type().map_err(to_datafusion_error)?
            != target.bucket_function_type().map_err(to_datafusion_error)?
        || source
            .bucket_key()
            .unwrap_or_else(|| source_schema.trimmed_primary_keys())
            != target
                .bucket_key()
                .unwrap_or_else(|| target_schema.trimmed_primary_keys())
        || source.deletion_vectors_enabled() != target.deletion_vectors_enabled()
        || source.data_evolution_enabled() != target.data_evolution_enabled()
        || source.ignore_delete() != target.ignore_delete()
        || source.rowkind_field() != target.rowkind_field()
        || source.query_auth_enabled() != target.query_auth_enabled()
    {
        return Err(DataFusionError::Plan(format!(
            "Primary-key {operation} requires read options to match the target's merge engine, \
             sequence ordering, buckets, deletion vectors, data evolution, row kinds and query authorization"
        )));
    }
    Ok(())
}
