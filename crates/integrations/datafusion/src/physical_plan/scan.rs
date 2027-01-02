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

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, StructArray};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{cast, filter_record_batch};
use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, SchemaRef as ArrowSchemaRef, TimeUnit,
};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::utils::quote_identifier;
use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::parquet::can_expr_be_pushed_down_with_schemas;
use datafusion::error::Result as DFResult;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr,
    Literal, NotExpr,
};
use datafusion::physical_expr::utils::{
    collect_columns, conjunction, reassign_expr_columns, split_conjunction,
};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::{PhysicalExpr, PhysicalExprSimplifier, ScalarFunctionExpr};
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapterFactory,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, ExecutionPlan, Partitioning, PlanProperties,
    ReplaceChildrenOptions, StatisticsArgs,
};
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use paimon::arrow::ReadBudget;
use paimon::spec::{
    CoreOptions, DataField, DataType, Datum, MergeEngine, Predicate, PredicateBuilder,
    PredicateOperator,
};
use paimon::table::{ArrowRecordBatchStream, ScanStats, Table, TableRead};
use paimon::DataSplit;

use crate::error::to_datafusion_error;
use crate::filter_pushdown::{is_float_zero, scalar_to_datum};

// get_field returns a child array directly. Parquet may omit its validity
// when the child is required, even if an ancestor ROW is NULL.
fn mask_row_children(
    rows: &StructArray,
    inherited: Option<&NullBuffer>,
) -> DFResult<Option<ArrayRef>> {
    let nulls = NullBuffer::union(rows.nulls(), inherited);
    let mut hidden = None;
    let mut columns = None;
    for (i, column) in rows.columns().iter().enumerate() {
        let missing = nulls
            .as_ref()
            .filter(|parent| !column.nulls().is_some_and(|child| child.contains(parent)));
        let masked = if let Some(child) = column.as_struct_opt() {
            mask_row_children(child, missing)?
        } else if let Some(parent) = missing {
            // Reuse the mask across siblings. For ARRAY and MAP only the
            // container validity changes, preserving offsets and elements.
            let mask = hidden.get_or_insert_with(|| BooleanArray::new(!parent.inner(), None));
            Some(arrow_select::nullif::nullif(column.as_ref(), mask)?)
        } else {
            None
        };
        if let Some(masked) = masked {
            columns.get_or_insert_with(|| rows.columns().to_vec())[i] = masked;
        }
    }
    if inherited.is_none() && columns.is_none() {
        return Ok(None);
    }
    Ok(Some(Arc::new(StructArray::try_new_with_length(
        rows.fields().clone(),
        columns.unwrap_or_else(|| rows.columns().to_vec()),
        nulls,
        rows.len(),
    )?)))
}

fn to_datafusion_batch(batch: RecordBatch, schema: &ArrowSchemaRef) -> DFResult<RecordBatch> {
    if batch.num_columns() != schema.fields().len() {
        return Err(datafusion::error::DataFusionError::Execution(format!(
            "Paimon reader returned {} columns for DataFusion schema with {} fields",
            batch.num_columns(),
            schema.fields().len()
        )));
    }

    let (_, mut columns, row_count) = batch.into_parts();
    for (column, field) in columns.iter_mut().zip(schema.fields()) {
        if column.data_type() != field.data_type() {
            *column = cast(column.as_ref(), field.data_type())?;
        }
        if let Some(rows) = column.as_struct_opt() {
            if let Some(masked) = mask_row_children(rows, None)? {
                *column = masked;
            }
        }
    }
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));

    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options).map_err(Into::into)
}

#[derive(Debug)]
struct DataFusionRowFilterFactory {
    predicate: Arc<dyn PhysicalExpr>,
    logical_schema: ArrowSchemaRef,
}

impl DataFusionRowFilterFactory {
    fn new(predicate: Arc<dyn PhysicalExpr>, logical_schema: ArrowSchemaRef) -> Self {
        Self {
            predicate,
            logical_schema,
        }
    }
}

#[derive(Debug)]
struct DataFusionRowFilter {
    predicate: Arc<dyn PhysicalExpr>,
    projection: ArrowSchemaRef,
}

impl paimon::arrow::RowFilter for DataFusionRowFilter {
    fn projection(&self) -> &ArrowSchemaRef {
        &self.projection
    }

    fn evaluate(
        &mut self,
        batch: RecordBatch,
    ) -> Result<BooleanArray, datafusion::arrow::error::ArrowError> {
        // The decoder can discard a row before the scan's runtime filter
        // sees it. Its get_field calls need the same parent validity.
        let batch = if batch.columns().iter().any(|c| c.as_struct_opt().is_some()) {
            to_datafusion_batch(batch, &self.projection)
        } else {
            Ok(batch)
        };
        let value = batch
            .and_then(|batch| {
                self.predicate
                    .evaluate(&batch)?
                    .into_array(batch.num_rows())
            })
            .map_err(|error| {
                datafusion::arrow::error::ArrowError::ComputeError(format!(
                    "failed to evaluate DataFusion row filter: {error}"
                ))
            })?;
        value
            .as_any()
            .downcast_ref::<BooleanArray>()
            .cloned()
            .ok_or_else(|| {
                datafusion::arrow::error::ArrowError::ComputeError(format!(
                    "DataFusion row filter returned {}, expected Boolean",
                    value.data_type()
                ))
            })
    }
}

impl paimon::arrow::RowFilterFactory for DataFusionRowFilterFactory {
    fn supports_row_group_pruning(&self) -> bool {
        datafusion::physical_expr::DynamicFilterTracking::classify(&self.predicate)
            .contains_dynamic_filter()
    }

    fn pruning_predicates(&self, file_fields: &[DataField]) -> paimon::Result<Vec<Predicate>> {
        let snapshot = datafusion::physical_expr_common::physical_expr::snapshot_physical_expr(
            Arc::clone(&self.predicate),
        )
        .map_err(datafusion_row_filter_error)?;
        let builder = PredicateBuilder::new(file_fields);
        Ok(split_conjunction(&snapshot)
            .into_iter()
            .filter(|expr| {
                // Parquet min/max exclude NaN, whereas DataFusion compares floats
                // using Arrow's total order. A finite bound cannot rule out NaN.
                !collect_columns(expr).iter().any(|column| {
                    file_fields.iter().any(|field| {
                        field.name() == column.name()
                            && matches!(
                                field.data_type(),
                                paimon::spec::DataType::Float(_)
                                    | paimon::spec::DataType::Double(_)
                            )
                    })
                })
            })
            .filter_map(|expr| {
                translate_physical_predicate(expr.as_ref(), file_fields, &builder, true)
            })
            .collect())
    }

    fn create(
        &self,
        context: paimon::arrow::RowFilterContext<'_>,
    ) -> paimon::Result<Vec<Box<dyn paimon::arrow::RowFilter>>> {
        let adapter = DefaultPhysicalExprAdapterFactory
            .create(
                Arc::clone(&self.logical_schema),
                Arc::clone(context.file_schema),
            )
            .map_err(datafusion_row_filter_error)?;
        let predicate = adapter
            .rewrite(Arc::clone(&self.predicate))
            .and_then(|predicate| {
                PhysicalExprSimplifier::new(context.file_schema).simplify(predicate)
            })
            .map_err(datafusion_row_filter_error)?;

        split_conjunction(&predicate)
            .into_iter()
            .map(|predicate| {
                let mut indices = collect_columns(predicate)
                    .into_iter()
                    .map(|column| column.index())
                    .collect::<Vec<_>>();
                indices.sort_unstable();
                indices.dedup();
                let projection = Arc::new(
                    context
                        .file_schema
                        .project(&indices)
                        .map_err(datafusion_row_filter_arrow_error)?,
                );
                let predicate = reassign_expr_columns(Arc::clone(predicate), &projection)
                    .map_err(datafusion_row_filter_error)?;
                Ok(Box::new(DataFusionRowFilter {
                    predicate,
                    projection,
                }) as Box<dyn paimon::arrow::RowFilter>)
            })
            .collect()
    }
}

fn datafusion_row_filter_error(error: datafusion::error::DataFusionError) -> paimon::Error {
    paimon::Error::UnexpectedError {
        message: format!("failed to adapt DataFusion row filter: {error}"),
        source: Some(Box::new(error)),
    }
}

fn datafusion_row_filter_arrow_error(error: datafusion::arrow::error::ArrowError) -> paimon::Error {
    paimon::Error::UnexpectedError {
        message: format!("failed to project DataFusion row filter columns: {error}"),
        source: Some(Box::new(error)),
    }
}

fn paimon_predicate_covers_filter(
    pushed_predicate: Option<&Predicate>,
    filter: &Arc<dyn PhysicalExpr>,
    fields: &[DataField],
    case_sensitive: bool,
) -> bool {
    let Some(pushed_predicate) = pushed_predicate else {
        return false;
    };
    let predicate_builder = PredicateBuilder::new_with_case_sensitive(fields, case_sensitive);
    let Some(candidate) =
        translate_physical_predicate(filter.as_ref(), fields, &predicate_builder, case_sensitive)
    else {
        return false;
    };

    predicate_contains_conjunct(pushed_predicate, &candidate)
}

#[derive(Debug)]
struct RuntimeDecoderFilterPlan {
    paimon_predicates: Vec<Predicate>,
    datafusion_filters: Vec<Arc<dyn PhysicalExpr>>,
}

// A ROW comment alone cannot identify a selected-key MAP.
fn is_selected_map(field: &DataField, table: &Table) -> bool {
    paimon::spec::is_map_selected_keys_field(field)
        && table.schema().fields().iter().any(|source| {
            source.id() == field.id()
                && matches!(source.data_type(), paimon::spec::DataType::Map(_))
        })
}

/// Partition values and selected MAP keys are assembled after decoding.
/// In particular, a key named "__col_0" is unrelated to the physical slot
/// of that name. Only evaluate these conjuncts on the restored batch.
fn requires_post_read_filter(
    conjunct: &Arc<dyn PhysicalExpr>,
    table: &Table,
    read_type: &[DataField],
    case_sensitive: bool,
) -> bool {
    let partition_keys = table.schema().partition_keys();
    collect_columns(conjunct).iter().any(|column| {
        read_type
            .get(column.index())
            .is_some_and(|field| is_selected_map(field, table))
            || partition_keys.iter().any(|key| {
                if case_sensitive {
                    key == column.name()
                } else {
                    key.eq_ignore_ascii_case(column.name())
                }
            })
    })
}

fn partition_runtime_decoder_filters(
    decoder_filters: &[Arc<dyn PhysicalExpr>],
    fields: &[DataField],
    case_sensitive: bool,
) -> RuntimeDecoderFilterPlan {
    let predicate_builder = PredicateBuilder::new_with_case_sensitive(fields, case_sensitive);
    let mut plan = RuntimeDecoderFilterPlan {
        paimon_predicates: Vec::new(),
        datafusion_filters: Vec::new(),
    };

    for filter in decoder_filters {
        let Some(dynamic) = filter.downcast_ref::<DynamicFilterPhysicalExpr>() else {
            plan.datafusion_filters.push(Arc::clone(filter));
            continue;
        };
        // Join filters are complete before their probe-side scan is polled, while
        // TopK filters evolve as the scan runs. Poll completion once so the scan
        // never waits on a filter whose producer may depend on this same scan.
        if dynamic.wait_complete().now_or_never().is_none() {
            plan.datafusion_filters.push(Arc::clone(filter));
            continue;
        }
        let Ok(snapshot) = dynamic.current() else {
            plan.datafusion_filters.push(Arc::clone(filter));
            continue;
        };
        // Only split top-level ANDs. Pulling a supported child out of OR, CASE,
        // or another compound expression would strengthen the filter unsafely.
        for conjunct in split_conjunction(&snapshot) {
            if let Some(predicate) = translate_physical_predicate(
                conjunct.as_ref(),
                fields,
                &predicate_builder,
                case_sensitive,
            ) {
                plan.paimon_predicates.push(predicate);
            } else {
                plan.datafusion_filters.push(Arc::clone(conjunct));
            }
        }
    }

    plan
}

fn translate_physical_predicate(
    expr: &dyn PhysicalExpr,
    fields: &[DataField],
    predicate_builder: &PredicateBuilder,
    case_sensitive: bool,
) -> Option<Predicate> {
    if let Some(predicate) =
        translate_physical_comparison(expr, fields, predicate_builder, case_sensitive)
    {
        return Some(predicate);
    }

    if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
        if matches!(binary.op(), Operator::And | Operator::Or) {
            let left = translate_physical_predicate(
                binary.left().as_ref(),
                fields,
                predicate_builder,
                case_sensitive,
            )?;
            let right = translate_physical_predicate(
                binary.right().as_ref(),
                fields,
                predicate_builder,
                case_sensitive,
            )?;
            return Some(if *binary.op() == Operator::And {
                Predicate::and(vec![left, right])
            } else {
                Predicate::or(vec![left, right])
            });
        }
    }

    if let Some(is_null) = expr.downcast_ref::<IsNullExpr>() {
        let field = physical_field(is_null.arg().as_ref(), fields, case_sensitive)?;
        return predicate_builder.is_null(field.name()).ok();
    }

    if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>() {
        let field = physical_field(is_not_null.arg().as_ref(), fields, case_sensitive)?;
        return predicate_builder.is_not_null(field.name()).ok();
    }

    if let Some(not) = expr.downcast_ref::<NotExpr>() {
        let inner = translate_physical_predicate(
            not.arg().as_ref(),
            fields,
            predicate_builder,
            case_sensitive,
        )?;
        return Some(Predicate::negate(inner));
    }

    if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
        let field = physical_field(in_list.expr().as_ref(), fields, case_sensitive)?;
        let literals = in_list
            .list()
            .iter()
            .map(|literal| {
                let literal = literal.downcast_ref::<Literal>()?;
                if literal.value().is_null() {
                    return None;
                }
                scalar_to_datum(literal.value(), field.data_type())
            })
            .collect::<Option<Vec<_>>>()?;
        if literals.iter().any(is_float_zero) {
            return None;
        }
        return if in_list.negated() {
            predicate_builder.is_not_in(field.name(), literals).ok()
        } else {
            predicate_builder.is_in(field.name(), literals).ok()
        };
    }

    if let Some(like) = expr.downcast_ref::<LikeExpr>() {
        if like.case_insensitive() {
            return None;
        }
        let field = physical_field(like.expr().as_ref(), fields, case_sensitive)?;
        let pattern = like.pattern().downcast_ref::<Literal>()?;
        if pattern.value().is_null() {
            return None;
        }
        let pattern = scalar_to_datum(pattern.value(), field.data_type())?;
        let predicate = predicate_builder.like(field.name(), pattern, None).ok()?;
        return Some(if like.negated() {
            Predicate::negate(predicate)
        } else {
            predicate
        });
    }

    if let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>() {
        if function.args().len() != 2 {
            return None;
        }
        let field = physical_field(function.args()[0].as_ref(), fields, case_sensitive)?;
        let pattern = function.args()[1].downcast_ref::<Literal>()?;
        if pattern.value().is_null() {
            return None;
        }
        let pattern = scalar_to_datum(pattern.value(), field.data_type())?;
        return match function.name() {
            "starts_with" => predicate_builder.starts_with(field.name(), pattern).ok(),
            "ends_with" => predicate_builder.ends_with(field.name(), pattern).ok(),
            "contains" => predicate_builder.contains(field.name(), pattern).ok(),
            _ => None,
        };
    }

    None
}

fn predicate_contains_conjunct(predicate: &Predicate, candidate: &Predicate) -> bool {
    match predicate {
        Predicate::And(children) => children
            .iter()
            .any(|child| predicate_contains_conjunct(child, candidate)),
        predicate => predicate_covers_candidate(predicate, candidate),
    }
}

fn predicate_covers_candidate(predicate: &Predicate, candidate: &Predicate) -> bool {
    if predicate == candidate {
        return true;
    }

    match (predicate, candidate) {
        (
            Predicate::Leaf {
                column,
                index,
                data_type,
                op: PredicateOperator::Between,
                literals,
            },
            Predicate::Leaf {
                column: candidate_column,
                index: candidate_index,
                data_type: candidate_data_type,
                op,
                literals: candidate_literals,
            },
        ) if column == candidate_column
            && index == candidate_index
            && data_type == candidate_data_type
            && literals.len() == 2
            && candidate_literals.len() == 1 =>
        {
            (*op == PredicateOperator::GtEq && candidate_literals[0] == literals[0])
                || (*op == PredicateOperator::LtEq && candidate_literals[0] == literals[1])
        }
        (
            Predicate::Leaf {
                column,
                index,
                data_type,
                op: PredicateOperator::NotBetween,
                literals,
            },
            // `Predicate::negate` turns NOT(x >= lo AND x <= hi) into
            // x < lo OR x > hi.
            Predicate::Or(children),
        ) if literals.len() == 2 => {
            let matches_bound = |candidate: &Predicate,
                                 expected_op: PredicateOperator,
                                 expected_literal: &Datum| {
                matches!(
                    candidate,
                    Predicate::Leaf {
                        column: candidate_column,
                        index: candidate_index,
                        data_type: candidate_data_type,
                        op,
                        literals: candidate_literals,
                    } if candidate_column == column
                        && candidate_index == index
                        && candidate_data_type == data_type
                        && *op == expected_op
                        && candidate_literals.len() == 1
                        && candidate_literals[0] == *expected_literal
                )
            };
            children.len() == 2
                && children
                    .iter()
                    .any(|child| matches_bound(child, PredicateOperator::Lt, &literals[0]))
                && children
                    .iter()
                    .any(|child| matches_bound(child, PredicateOperator::Gt, &literals[1]))
        }
        _ => false,
    }
}

fn translate_physical_comparison(
    expr: &dyn PhysicalExpr,
    fields: &[DataField],
    predicate_builder: &PredicateBuilder,
    case_sensitive: bool,
) -> Option<Predicate> {
    let binary = expr.downcast_ref::<BinaryExpr>()?;
    let direct = physical_column_literal(
        binary.left().as_ref(),
        binary.right().as_ref(),
        fields,
        case_sensitive,
    )
    .map(|(field, datum)| (*binary.op(), field, datum));
    let (op, field, datum) = direct.or_else(|| {
        physical_column_literal(
            binary.right().as_ref(),
            binary.left().as_ref(),
            fields,
            case_sensitive,
        )
        .and_then(|(field, datum)| {
            reverse_physical_comparison(*binary.op()).map(|op| (op, field, datum))
        })
    })?;

    // DataFusion equates signed zeros, while the native reader orders them separately.
    // Keep zero boundaries in DataFusion so native pruning cannot discard matches.
    if is_float_zero(&datum) {
        return None;
    }

    if matches!(
        field.data_type(),
        paimon::spec::DataType::Binary(_) | paimon::spec::DataType::VarBinary(_)
    ) && matches!(
        op,
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    ) {
        return None;
    }

    match op {
        Operator::Eq => predicate_builder.equal(field.name(), datum).ok(),
        Operator::NotEq => predicate_builder.not_equal(field.name(), datum).ok(),
        Operator::Lt => predicate_builder.less_than(field.name(), datum).ok(),
        Operator::LtEq => predicate_builder.less_or_equal(field.name(), datum).ok(),
        Operator::Gt => predicate_builder.greater_than(field.name(), datum).ok(),
        Operator::GtEq => predicate_builder.greater_or_equal(field.name(), datum).ok(),
        _ => None,
    }
}

fn physical_column_literal<'a>(
    column: &dyn PhysicalExpr,
    literal: &dyn PhysicalExpr,
    fields: &'a [DataField],
    case_sensitive: bool,
) -> Option<(&'a DataField, Datum)> {
    let literal = literal.downcast_ref::<Literal>()?;
    if literal.value().is_null() {
        return None;
    }
    let field = physical_field(column, fields, case_sensitive)?;
    let datum = scalar_to_datum(literal.value(), field.data_type())?;
    Some((field, datum))
}

fn physical_field<'a>(
    expr: &dyn PhysicalExpr,
    fields: &'a [DataField],
    case_sensitive: bool,
) -> Option<&'a DataField> {
    let column = expr.downcast_ref::<Column>()?;
    resolve_physical_field(column.name(), fields, case_sensitive)
}

fn resolve_physical_field<'a>(
    name: &str,
    fields: &'a [DataField],
    case_sensitive: bool,
) -> Option<&'a DataField> {
    if case_sensitive {
        fields.iter().find(|field| field.name() == name)
    } else {
        let mut matches = fields
            .iter()
            .filter(|field| field.name().eq_ignore_ascii_case(name));
        let field = matches.next()?;
        matches.next().is_none().then_some(field)
    }
}

fn reverse_physical_comparison(op: Operator) -> Option<Operator> {
    match op {
        Operator::Eq => Some(Operator::Eq),
        Operator::NotEq => Some(Operator::NotEq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        _ => None,
    }
}

#[derive(Debug)]
struct ColumnStatsAccumulator {
    min_value: Option<Datum>,
    max_value: Option<Datum>,
    null_count: usize,
    min_valid: bool,
    max_valid: bool,
    null_valid: bool,
}

impl Default for ColumnStatsAccumulator {
    fn default() -> Self {
        Self {
            min_value: None,
            max_value: None,
            null_count: 0,
            min_valid: true,
            max_valid: true,
            null_valid: true,
        }
    }
}

impl ColumnStatsAccumulator {
    fn add_file(&mut self, file: &paimon::spec::DataFileMeta, field: &DataField, table: &Table) {
        if file.row_count == 0 {
            return;
        }
        let Some(stats) =
            file.value_stats_for_field(table.schema().id(), table.schema().fields(), field)
        else {
            self.min_valid = false;
            self.max_valid = false;
            self.null_valid = false;
            return;
        };

        let all_null = stats.null_count == Some(file.row_count);
        match stats.min_value {
            Some(value) => match &self.min_value {
                Some(current) => match value.partial_cmp(current) {
                    Some(std::cmp::Ordering::Less) => self.min_value = Some(value),
                    Some(_) => {}
                    None => self.min_valid = false,
                },
                None => self.min_value = Some(value),
            },
            None if !all_null => self.min_valid = false,
            None => {}
        }
        match stats.max_value {
            Some(value) => match &self.max_value {
                Some(current) => match value.partial_cmp(current) {
                    Some(std::cmp::Ordering::Greater) => self.max_value = Some(value),
                    Some(_) => {}
                    None => self.max_valid = false,
                },
                None => self.max_value = Some(value),
            },
            None if !all_null => self.max_valid = false,
            None => {}
        }
        match stats
            .null_count
            .and_then(|count| usize::try_from(count).ok())
            .and_then(|count| self.null_count.checked_add(count))
        {
            Some(count) => self.null_count = count,
            None => self.null_valid = false,
        }
    }

    fn finish(self, data_type: &ArrowDataType, exact_null_count: bool) -> ColumnStatistics {
        let min_value = if self.min_valid {
            self.min_value
                .and_then(|value| datum_to_scalar(value, data_type))
                .map(Precision::Inexact)
                .unwrap_or(Precision::Absent)
        } else {
            Precision::Absent
        };
        let max_value = if self.max_valid {
            self.max_value
                .and_then(|value| datum_to_scalar(value, data_type))
                .map(Precision::Inexact)
                .unwrap_or(Precision::Absent)
        } else {
            Precision::Absent
        };
        let null_count = if exact_null_count && self.null_valid {
            Precision::Exact(self.null_count)
        } else {
            Precision::Absent
        };

        ColumnStatistics {
            null_count,
            min_value,
            max_value,
            distinct_count: Precision::Absent,
            sum_value: Precision::Absent,
            byte_size: Precision::Absent,
        }
    }
}

pub(crate) fn datum_to_scalar(value: Datum, data_type: &ArrowDataType) -> Option<ScalarValue> {
    match (value, data_type) {
        (Datum::Bool(value), ArrowDataType::Boolean) => Some(ScalarValue::Boolean(Some(value))),
        (Datum::TinyInt(value), ArrowDataType::Int8) => Some(ScalarValue::Int8(Some(value))),
        (Datum::SmallInt(value), ArrowDataType::Int16) => Some(ScalarValue::Int16(Some(value))),
        (Datum::Int(value), ArrowDataType::Int32) => Some(ScalarValue::Int32(Some(value))),
        (Datum::Long(value), ArrowDataType::Int64) => Some(ScalarValue::Int64(Some(value))),
        (Datum::Float(value), ArrowDataType::Float32) => Some(ScalarValue::Float32(Some(value))),
        (Datum::Double(value), ArrowDataType::Float64) => Some(ScalarValue::Float64(Some(value))),
        (Datum::String(value), ArrowDataType::Utf8) => Some(ScalarValue::Utf8(Some(value))),
        (Datum::String(value), ArrowDataType::Utf8View) => Some(ScalarValue::Utf8View(Some(value))),
        (Datum::String(value), ArrowDataType::LargeUtf8) => {
            Some(ScalarValue::LargeUtf8(Some(value)))
        }
        (Datum::Date(value), ArrowDataType::Date32) => Some(ScalarValue::Date32(Some(value))),
        (Datum::Time(value), ArrowDataType::Time32(TimeUnit::Millisecond)) => {
            Some(ScalarValue::Time32Millisecond(Some(value)))
        }
        (Datum::Timestamp { millis, nanos }, ArrowDataType::Timestamp(unit, timezone))
        | (
            Datum::LocalZonedTimestamp { millis, nanos },
            ArrowDataType::Timestamp(unit, timezone),
        ) => {
            let value = match unit {
                TimeUnit::Second => millis.checked_div(1_000)?,
                TimeUnit::Millisecond => millis,
                TimeUnit::Microsecond => millis
                    .checked_mul(1_000)?
                    .checked_add(i64::from(nanos / 1_000))?,
                TimeUnit::Nanosecond => millis
                    .checked_mul(1_000_000)?
                    .checked_add(i64::from(nanos))?,
            };
            match unit {
                TimeUnit::Second => {
                    Some(ScalarValue::TimestampSecond(Some(value), timezone.clone()))
                }
                TimeUnit::Millisecond => Some(ScalarValue::TimestampMillisecond(
                    Some(value),
                    timezone.clone(),
                )),
                TimeUnit::Microsecond => Some(ScalarValue::TimestampMicrosecond(
                    Some(value),
                    timezone.clone(),
                )),
                TimeUnit::Nanosecond => Some(ScalarValue::TimestampNanosecond(
                    Some(value),
                    timezone.clone(),
                )),
            }
        }
        (
            Datum::Decimal {
                unscaled,
                precision,
                scale,
            },
            ArrowDataType::Decimal128(_, _),
        ) => Some(ScalarValue::Decimal128(
            Some(unscaled),
            u8::try_from(precision).ok()?,
            i8::try_from(scale).ok()?,
        )),
        (
            Datum::Decimal256 {
                unscaled,
                precision,
                scale,
            },
            ArrowDataType::Decimal256(_, _),
        ) => Some(ScalarValue::Decimal256(
            Some(unscaled),
            u8::try_from(precision).ok()?,
            i8::try_from(scale).ok()?,
        )),
        // Paimon compares bytes using Java's signed-byte ordering, while Arrow compares
        // binary values using unsigned lexicographic ordering. Publishing the manifest
        // bounds would therefore be unsound for values crossing 0x7f/0x80.
        (
            Datum::Bytes(_),
            ArrowDataType::Binary | ArrowDataType::BinaryView | ArrowDataType::LargeBinary,
        ) => None,
        _ => None,
    }
}

/// Execution plan that scans a Paimon table with optional column projection.
///
/// Planning is performed eagerly in [`super::super::table::PaimonTableProvider::scan`],
/// and the resulting splits are distributed across DataFusion execution partitions
/// so that DataFusion can schedule them in parallel.
#[derive(Debug, Clone)]
pub struct PaimonTableScan {
    table: Table,
    /// Full Paimon read type for nested or connector-defined projections.
    read_type: Vec<DataField>,
    /// Filter translated from DataFusion expressions and reused during execute()
    /// so reader-side pruning reaches the actual read path.
    pushed_predicate: Option<Predicate>,
    /// Pre-planned partition assignments: `planned_partitions[i]` contains the
    /// Paimon splits that DataFusion partition `i` will read.
    /// Wrapped in `Arc` to avoid deep-cloning `DataSplit` metadata in `execute()`.
    planned_partitions: Vec<Arc<[DataSplit]>>,
    plan_properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    /// Optional limit hint pushed to paimon-core planning.
    limit: Option<usize>,
    /// Whether the pushed predicate is exact (no residual filtering needed).
    /// When true and all splits have known merged_row_count, statistics can be exact.
    filter_exact: bool,
    /// Metadata-pruning statistics captured during eager scan planning.
    scan_stats: Option<ScanStats>,
    /// Human-readable Variant extraction summary for explain output.
    pushed_variants: Option<String>,
    /// Column-name case sensitivity carried from planning to execution so the
    /// read path resolves names the same way the scan was planned.
    case_sensitive: bool,
    /// Physical filters retained from DataFusion's runtime filter-pushdown pass.
    /// They are evaluated exactly by this scan.
    runtime_filters: Vec<Arc<dyn PhysicalExpr>>,
    /// Physical filters that still need the format-neutral decoder hook.
    /// Static filters already covered by `pushed_predicate` use Paimon's native
    /// Parquet row filter instead, avoiding duplicate decoder evaluation.
    decoder_filters: Vec<Arc<dyn PhysicalExpr>>,
    /// Query-wide budget shared by every DataFusion scan partition.
    parquet_read_budget: Arc<ReadBudget>,
}

impl PaimonTableScan {
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        schema: ArrowSchemaRef,
        table: Table,
        read_type: Vec<DataField>,
        pushed_predicate: Option<Predicate>,
        planned_partitions: Vec<Arc<[DataSplit]>>,
        limit: Option<usize>,
        filter_exact: bool,
        scan_stats: Option<ScanStats>,
        pushed_variants: Option<String>,
        case_sensitive: bool,
    ) -> Self {
        Self::new_with_parquet_read_budget(
            schema,
            table,
            read_type,
            pushed_predicate,
            planned_partitions,
            limit,
            filter_exact,
            scan_stats,
            pushed_variants,
            case_sensitive,
            Arc::new(ReadBudget::default()),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        schema: ArrowSchemaRef,
        table: Table,
        read_type: Vec<DataField>,
        pushed_predicate: Option<Predicate>,
        planned_partitions: Vec<Arc<[DataSplit]>>,
        limit: Option<usize>,
        filter_exact: bool,
        scan_stats: Option<ScanStats>,
        pushed_variants: Option<String>,
        case_sensitive: bool,
    ) -> DFResult<Self> {
        let options = table.schema().core_options();
        let parquet_read_budget = Arc::new(
            ReadBudget::new(
                options
                    .parquet_row_group_parallelism()
                    .map_err(to_datafusion_error)?,
                options
                    .parquet_row_group_max_inflight_bytes()
                    .map_err(to_datafusion_error)?,
            )
            .map_err(to_datafusion_error)?,
        );
        Ok(Self::new_with_parquet_read_budget(
            schema,
            table,
            read_type,
            pushed_predicate,
            planned_partitions,
            limit,
            filter_exact,
            scan_stats,
            pushed_variants,
            case_sensitive,
            parquet_read_budget,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn new_with_parquet_read_budget(
        schema: ArrowSchemaRef,
        table: Table,
        read_type: Vec<DataField>,
        pushed_predicate: Option<Predicate>,
        planned_partitions: Vec<Arc<[DataSplit]>>,
        limit: Option<usize>,
        filter_exact: bool,
        scan_stats: Option<ScanStats>,
        pushed_variants: Option<String>,
        case_sensitive: bool,
        parquet_read_budget: Arc<ReadBudget>,
    ) -> Self {
        let partition_count = planned_partitions.len();
        let (planned_partitions, partitioning) =
            super::range_partitioning::range_partitioned_splits(
                &table,
                &schema,
                &read_type,
                &planned_partitions,
            )
            .unwrap_or_else(|| {
                (
                    planned_partitions,
                    Partitioning::UnknownPartitioning(partition_count),
                )
            });
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            partitioning,
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let scan = Self {
            table,
            read_type,
            pushed_predicate,
            planned_partitions,
            plan_properties,
            metrics: ExecutionPlanMetricsSet::new(),
            limit,
            filter_exact,
            scan_stats,
            pushed_variants,
            case_sensitive,
            runtime_filters: Vec::new(),
            decoder_filters: Vec::new(),
            parquet_read_budget,
        };
        // These counts describe the plan before query authorization and
        // reader-side pruning. Register them once, even if partitions are
        // executed more than once or never start.
        if !scan.table.schema().core_options().query_auth_enabled() && !scan.has_query_auth_rules()
        {
            for (partition, splits) in scan.planned_partitions.iter().enumerate() {
                let (files, bytes) = splits.iter().flat_map(|split| split.data_files()).fold(
                    (0_usize, 0_usize),
                    |(files, bytes), file| {
                        (
                            files + 1,
                            bytes.saturating_add(usize::try_from(file.file_size).unwrap_or(0)),
                        )
                    },
                );
                for (name, value) in [
                    ("planned_splits", splits.len()),
                    ("planned_files", files),
                    ("planned_file_bytes", bytes),
                ] {
                    MetricBuilder::new(&scan.metrics)
                        .counter(name, partition)
                        .add(value);
                }
            }
        }
        scan
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    #[cfg(test)]
    pub(crate) fn planned_partitions(&self) -> &[Arc<[DataSplit]>] {
        &self.planned_partitions
    }

    #[cfg(test)]
    pub(crate) fn pushed_predicate(&self) -> Option<&Predicate> {
        self.pushed_predicate.as_ref()
    }

    #[cfg(test)]
    pub(crate) fn filter_exact(&self) -> bool {
        self.filter_exact
    }

    #[cfg(test)]
    fn runtime_filter_count(&self) -> usize {
        self.runtime_filters.len()
    }

    #[cfg(test)]
    fn decoder_filter_count(&self) -> usize {
        self.decoder_filters.len()
    }

    pub fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// Planned under the server's rules: counts and bounds precede them.
    fn has_query_auth_rules(&self) -> bool {
        self.planned_partitions
            .iter()
            .flat_map(|splits| splits.iter())
            .any(DataSplit::has_query_auth_rules)
    }

    fn manifest_column_statistics(&self, partitions: &[Arc<[DataSplit]>]) -> Vec<ColumnStatistics> {
        if self.read_type.len() != self.schema().fields().len() {
            return Statistics::unknown_column(&self.schema());
        }

        let Ok(merge_engine) = self.table.schema().core_options().merge_engine() else {
            return Statistics::unknown_column(&self.schema());
        };
        if merge_engine == MergeEngine::Aggregation {
            // Aggregate functions such as SUM can produce logical values outside every
            // physical file's min/max bounds.
            return Statistics::unknown_column(&self.schema());
        }

        let exact_null_counts = self.runtime_filters.is_empty()
            && (self.table.schema().primary_keys().is_empty()
                || merge_engine == MergeEngine::Deduplicate)
            && self.pushed_predicate.is_none()
            && self.limit.is_none()
            && partitions
                .iter()
                .flat_map(|splits| splits.iter())
                .all(|split| {
                    split.raw_convertible()
                        && split.row_ranges().is_none()
                        && split
                            .data_deletion_files()
                            .is_none_or(|files| files.iter().all(Option::is_none))
                });
        let mut accumulators = (0..self.read_type.len())
            .map(|_| ColumnStatsAccumulator::default())
            .collect::<Vec<_>>();

        for file in partitions
            .iter()
            .flat_map(|splits| splits.iter())
            .flat_map(|split| split.data_files())
        {
            for (accumulator, field) in accumulators.iter_mut().zip(&self.read_type) {
                accumulator.add_file(file, field, &self.table);
            }
        }

        // Manifest statistics describe serialized references. The referenced
        // value can be NULL even when the reference itself is present.
        let options = self.table.schema().core_options();
        let views = options.blob_view_fields();
        accumulators
            .into_iter()
            .zip(&self.read_type)
            .zip(self.schema().fields())
            .map(|((accumulator, source), field)| {
                if options.blob_view_resolve_enabled() && views.contains(source.name()) {
                    ColumnStatistics::new_unknown()
                } else {
                    accumulator.finish(field.data_type(), exact_null_counts)
                }
            })
            .collect()
    }

    pub(crate) fn execute_with(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
        read_splits: impl FnOnce(TableRead<'_>, &[DataSplit]) -> paimon::Result<ArrowRecordBatchStream>
            + Send
            + 'static,
    ) -> DFResult<SendableRecordBatchStream> {
        let splits = Arc::clone(self.planned_partitions.get(partition).ok_or_else(|| {
            datafusion::error::DataFusionError::Internal(format!(
                "PaimonTableScan: partition index {partition} out of range (total {})",
                self.planned_partitions.len()
            ))
        })?);

        let table = self.table.clone();
        let schema = self.schema();
        let read_type = self.read_type.clone();
        let pushed_predicate = self.pushed_predicate.clone();
        let case_sensitive = self.case_sensitive;
        let runtime_filters = self.runtime_filters.clone();
        let decoder_filters = self.decoder_filters.clone();
        // The planner used this hint to select splits. Also bound lookups in
        // the final batch, provided no later filter can discard the rows.
        let limit = self.limit.filter(|_| {
            runtime_filters.is_empty()
                && decoder_filters.is_empty()
                && (self.filter_exact
                    || pushed_predicate
                        .as_ref()
                        .is_some_and(|p| crate::table::is_exact_read_filter(&table, p)))
        });
        let parquet_read_budget = Arc::clone(&self.parquet_read_budget);

        let fut = async move {
            let resources = crate::memory::reader_resources(&context, partition)
                .map_err(to_datafusion_error)?;
            let mut read_builder = table.new_read_builder();
            read_builder.with_resources(resources);
            if let Some(limit) = limit {
                read_builder.with_limit(limit);
            }
            let runtime_filter_plan = partition_runtime_decoder_filters(
                &decoder_filters,
                table.schema().fields(),
                case_sensitive,
            );
            let mut paimon_predicates = pushed_predicate.into_iter().collect::<Vec<_>>();
            paimon_predicates.extend(runtime_filter_plan.paimon_predicates);

            read_builder.with_case_sensitive(case_sensitive);
            read_builder.with_read_type(read_type);
            if !paimon_predicates.is_empty() {
                read_builder.with_filter(Predicate::and(paimon_predicates));
            }
            read_builder.with_parquet_read_budget(parquet_read_budget);

            let mut read = read_builder.new_read().map_err(to_datafusion_error)?;
            if !runtime_filter_plan.datafusion_filters.is_empty() {
                let predicate = conjunction(runtime_filter_plan.datafusion_filters);
                read = read.with_row_filter_factory(Arc::new(DataFusionRowFilterFactory::new(
                    predicate,
                    Arc::clone(&schema),
                )));
            }
            let stream = read_splits(read, &splits).map_err(to_datafusion_error)?;
            let batch_schema = Arc::clone(&schema);
            let stream = stream.map(move |result| {
                let mut batch = result
                    .map_err(to_datafusion_error)
                    .and_then(|batch| to_datafusion_batch(batch, &batch_schema))?;
                // The decoder hook is an optimization and may be unavailable
                // for a file/path. Retain every original live expression as
                // the exact fallback; evaluating it on decoder survivors is
                // idempotent.
                for filter in &runtime_filters {
                    let predicate = filter.evaluate(&batch)?.into_array(batch.num_rows())?;
                    let predicate = predicate
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or_else(|| {
                            datafusion::error::DataFusionError::Execution(format!(
                                "Paimon runtime filter must return Boolean, got {}",
                                predicate.data_type()
                            ))
                        })?;
                    batch = filter_record_batch(&batch, predicate)?;
                }
                Ok(batch)
            });
            // Like FilterExec, drop batches the filters emptied. Consumers such as
            // the min/max dynamic filter can lose their bound on 0-row input.
            let stream = stream.try_filter(|batch| futures::future::ready(batch.num_rows() > 0));

            Ok::<_, datafusion::error::DataFusionError>(RecordBatchStreamAdapter::new(
                schema,
                Box::pin(stream),
            ))
        };

        let mut stream = Box::pin(futures::stream::once(fut).try_flatten());
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let measured = futures::stream::poll_fn(move |cx| {
            let _timer = metrics.elapsed_compute().timer();
            metrics.record_poll(stream.as_mut().poll_next(cx))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            measured,
        )))
    }
}

impl ExecutionPlan for PaimonTableScan {
    fn name(&self) -> &str {
        "PaimonTableScan"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan + 'static>> {
        vec![]
    }

    fn try_swapping_with_projection(
        &self,
        projection: &datafusion::physical_plan::projection::ProjectionExec,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        use datafusion::physical_plan::projection::ProjectionExec;
        let Some(indices) = projection
            .expr()
            .iter()
            .map(|expr| {
                expr.expr
                    .downcast_ref::<Column>()
                    .map(|column| column.index())
            })
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let mut required = indices.clone();
        for filter in self.runtime_filters.iter().chain(&self.decoder_filters) {
            required.extend(collect_columns(filter).iter().map(|column| column.index()));
        }
        required.sort_unstable();
        required.dedup();
        if required.len() == self.read_type.len() {
            return Ok(None);
        }

        // Keep predicate dependencies in the reader schema. A projection above
        // the scan removes them only after filtering, and applies any aliases.
        let schema = self.schema();
        let reader_projection = ProjectionExec::try_new(
            required.iter().map(|index| {
                (
                    Arc::new(Column::new(schema.field(*index).name(), *index))
                        as Arc<dyn PhysicalExpr>,
                    schema.field(*index).name().clone(),
                )
            }),
            Arc::new(self.clone()),
        )?;
        let mut scan = self.clone();
        scan.read_type = required
            .iter()
            .map(|index| self.read_type[*index].clone())
            .collect();
        scan.plan_properties = reader_projection.properties().clone();
        scan.runtime_filters = self
            .runtime_filters
            .iter()
            .map(|filter| reassign_expr_columns(filter.clone(), scan.schema().as_ref()))
            .collect::<DFResult<Vec<_>>>()?;
        scan.decoder_filters = self
            .decoder_filters
            .iter()
            .map(|filter| reassign_expr_columns(filter.clone(), scan.schema().as_ref()))
            .collect::<DFResult<Vec<_>>>()?;
        let output = projection
            .expr()
            .iter()
            .zip(indices)
            .map(|(expr, index)| {
                let index = required
                    .binary_search(&index)
                    .expect("projection field retained");
                (
                    Arc::new(Column::new(scan.schema().field(index).name(), index))
                        as Arc<dyn PhysicalExpr>,
                    expr.alias.clone(),
                )
            })
            .collect::<Vec<_>>();
        Ok(Some(Arc::new(ProjectionExec::try_new(
            output,
            Arc::new(scan),
        )?)))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(
            self.runtime_filters.iter().chain(&self.decoder_filters),
            f,
        )
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn replace_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let filters = child_pushdown_result
            .parent_filters
            .into_iter()
            .map(|result| result.filter)
            .collect::<Vec<_>>();
        // A query-auth read refuses a decoder filter; the filter above sees only what it admits.
        if filters.is_empty()
            || CoreOptions::new(self.table.schema().options()).query_auth_enabled()
        {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                vec![PushedDown::No; filters.len()],
            ));
        }

        let schema = self.schema();
        let mut accepted = Vec::new();
        let parent_filter_handled = filters
            .into_iter()
            .map(|filter| {
                if can_expr_be_pushed_down_with_schemas(&filter, schema.as_ref()) {
                    accepted.push(filter);
                    // This scan evaluates accepted expressions exactly, so the
                    // parent FilterExec can be removed.
                    PushedDown::Yes
                } else {
                    PushedDown::No
                }
            })
            .collect::<Vec<_>>();
        if accepted.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                parent_filter_handled,
            ));
        }

        let mut scan = self.clone();
        for filter in accepted {
            scan.decoder_filters.extend(
                split_conjunction(&filter)
                    .into_iter()
                    .filter(|conjunct| {
                        !paimon_predicate_covers_filter(
                            self.pushed_predicate.as_ref(),
                            conjunct,
                            self.table.schema().fields(),
                            self.case_sensitive,
                        ) && !requires_post_read_filter(
                            conjunct,
                            &self.table,
                            &self.read_type,
                            self.case_sensitive,
                        )
                    })
                    .cloned(),
            );
            scan.runtime_filters.push(filter);
        }
        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(parent_filter_handled)
                .with_updated_node(Arc::new(scan)),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        self.execute_with(partition, context, |read, splits| read.to_arrow(splits))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        // Statistics include hidden rows and unmasked values.
        if self.has_query_auth_rules() {
            return Ok(Arc::new(Statistics::new_unknown(&self.schema())));
        }
        let partitions: &[Arc<[DataSplit]>] = match args.partition() {
            Some(idx) => std::slice::from_ref(&self.planned_partitions[idx]),
            None => &self.planned_partitions,
        };

        let mut total_rows: usize = 0;
        let mut all_row_counts_known = true;
        for splits in partitions {
            for split in splits.iter() {
                if let Some(row_count) = split.merged_row_count() {
                    total_rows += row_count as usize;
                } else {
                    all_row_counts_known = false;
                    total_rows += split.row_count() as usize;
                }
            }
        }

        // Return exact statistics when:
        // 1. All splits have known merged_row_count (no deletion files with unknown cardinality)
        // 2. No limit is applied (limit would make row count inexact)
        // 3. Filter is exact (no residual filtering needed above the scan)
        let num_rows_precision = if all_row_counts_known
            && self.limit.is_none()
            && self.filter_exact
            && self.runtime_filters.is_empty()
        {
            Precision::Exact(total_rows)
        } else {
            Precision::Inexact(total_rows)
        };

        Ok(Arc::new(Statistics {
            num_rows: num_rows_precision,
            total_byte_size: Precision::Absent,
            column_statistics: self.manifest_column_statistics(partitions),
        }))
    }
}

/// Show only narrowed ROWs. A complete subtree is represented by its own
/// path, and quoting individual components distinguishes "a.b" from a.b.
fn nested_projection_paths(
    source: &[DataField],
    read: &[DataField],
    prefix: &str,
    paths: &mut Vec<String>,
) {
    for field in read {
        if let DataType::Row(selected) = field.data_type() {
            let Some(DataType::Row(full)) = source
                .iter()
                .find(|f| f.id() == field.id())
                .map(DataField::data_type)
            else {
                continue;
            };
            if full != selected {
                let prefix = format!("{prefix}{}.", quote_identifier(field.name()));
                nested_projection_paths(full.fields(), selected.fields(), &prefix, paths);
                continue;
            }
        }
        if !prefix.is_empty() {
            paths.push(format!("{prefix}{}", quote_identifier(field.name())));
        }
    }
}

impl DisplayAs for PaimonTableScan {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        let schema = self.table.schema();
        let options = schema.core_options();
        let merge_engine = if schema.primary_keys().is_empty() || options.is_format_table() {
            None
        } else {
            options.merge_engine().ok()
        };
        self.fmt_scan(f, merge_engine)
    }
}

impl PaimonTableScan {
    pub(super) fn fmt_scan(
        &self,
        f: &mut std::fmt::Formatter,
        merge_engine: Option<MergeEngine>,
    ) -> std::fmt::Result {
        write!(f, "PaimonTableScan: table={}", self.table.identifier())?;
        let restricted = self.has_query_auth_rules();
        if restricted {
            // Split and file counts describe the data before the server's rules.
            write!(f, ", query-auth=restricted")?;
        }
        // A plan pruned to nothing has no split left to carry the grant.
        let hidden = restricted || self.table.schema().core_options().query_auth_enabled();

        if !hidden {
            let mut total_splits = 0_usize;
            let mut total_files = 0_usize;
            let mut raw_convertible_splits = 0_usize;
            for split in self.planned_partitions.iter().flat_map(|p| p.iter()) {
                total_splits += 1;
                total_files += split.data_files().len();
                raw_convertible_splits += usize::from(split.raw_convertible());
            }
            write!(
                f,
                ", partitions={}, splits={total_splits}, files={total_files}",
                self.planned_partitions.len()
            )?;
            if let Some(engine) = merge_engine {
                let name = match engine {
                    MergeEngine::Deduplicate => "deduplicate",
                    MergeEngine::PartialUpdate => "partial-update",
                    MergeEngine::SparseUpdate => "sparse-update",
                    MergeEngine::FirstRow => "first-row",
                    MergeEngine::Aggregation => "aggregation",
                };
                write!(
                    f,
                    ", merge_engine={name}, raw_convertible_splits={raw_convertible_splits}"
                )?;
            }
            if let Partitioning::Range(range) = self.plan_properties.output_partitioning() {
                write!(f, ", partitioning={range}")?;
            }
        }

        let columns = self
            .read_type
            .iter()
            .map(|field| field.name())
            .collect::<Vec<_>>();
        write!(f, ", projection=[{}]", columns.join(", "))?;
        if let Some(ref predicate) = self.pushed_predicate {
            write!(f, ", predicate={predicate}")?;
        }
        if let Some(limit) = self.limit {
            write!(f, ", limit={limit}")?;
        }
        if let Some(scan_stats) = self.scan_stats.as_ref().filter(|_| !hidden) {
            write!(f, ", stats={scan_stats}")?;
        }
        if !hidden {
            let selected = self
                .read_type
                .iter()
                .filter(|field| is_selected_map(field, &self.table))
                .filter_map(|field| {
                    let keys = paimon::spec::map_selected_keys(field).ok()??;
                    Some(format!("{}={keys:?}", field.name()))
                })
                .collect::<Vec<_>>();
            if !selected.is_empty() {
                write!(f, ", PushedMapKeys=[{}]", selected.join(", "))?;
            }
            let mut paths = Vec::new();
            nested_projection_paths(
                self.table.schema().fields(),
                &self.read_type,
                "",
                &mut paths,
            );
            if !paths.is_empty() {
                write!(f, ", PushedNestedProjection=[{}]", paths.join(", "))?;
            }
        }
        if let Some(ref pushed_variants) = self.pushed_variants {
            write!(f, ", PushedVariants=[{pushed_variants}]")?;
        }
        if !self.runtime_filters.is_empty() {
            let filters = self
                .runtime_filters
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            write!(f, ", runtime_filters=[{}]", filters.join(" AND "))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    mod test_utils {
        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/test_utils.rs"));
    }

    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
    use datafusion::common::DFSchema;
    use datafusion::config::ConfigOptions;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{
        lit, BinaryExpr, Column, DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr, IsNullExpr,
        LikeExpr, NotExpr,
    };
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::{create_physical_expr, execution_props::ExecutionProps};
    use datafusion::physical_plan::filter_pushdown::{
        ChildFilterPushdownResult, ChildPushdownResult,
    };
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::SessionContext;
    use futures::TryStreamExt;
    use paimon::catalog::Identifier;
    use paimon::io::FileIOBuilder;
    use paimon::spec::{
        BinaryRow, DataFileMeta, DataType, Datum, IntType, PredicateBuilder,
        Schema as PaimonSchema, TableSchema, VarCharType,
    };
    use paimon::table::{DeletionFile, RowRange, Table};
    use std::fs;
    use tempfile::tempdir;
    use test_utils::{local_file_path, test_data_file, write_int_parquet_file};

    fn test_schema() -> ArrowSchemaRef {
        Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            ArrowDataType::Int32,
            false,
        )]))
    }

    #[test]
    fn required_row_inherits_nulls_from_all_ancestors() {
        let wrap = |child: StructArray, nullable, nulls| {
            let field = Field::new("child", child.data_type().clone(), nullable);
            StructArray::new(vec![field].into(), vec![Arc::new(child)], Some(nulls))
        };
        let leaf = StructArray::new_empty_fields(3, None);
        let middle = wrap(leaf, false, vec![true, true, false].into());
        let root = wrap(middle, true, vec![true, false, true].into());
        let batch = RecordBatch::try_from_iter([("r", Arc::new(root) as ArrayRef)]).unwrap();
        let schema = batch.schema();
        let batch = to_datafusion_batch(batch, &schema).unwrap();
        assert_eq!(batch.schema(), schema);
        let middle = batch.column(0).as_struct().column(0).as_struct();
        let expected = NullBuffer::from(vec![true, false, false]);
        assert_eq!(middle.nulls(), Some(&expected));
        assert_eq!(middle.column(0).nulls(), Some(&expected));
    }

    #[test]
    fn row_mask_preserves_sliced_child_nulls() {
        let values = Int32Array::from(vec![Some(1), Some(2), Some(3), None]);
        let rows = StructArray::new(
            vec![Field::new("x", ArrowDataType::Int32, true)].into(),
            vec![Arc::new(values)],
            Some(vec![true, true, false, true].into()),
        );
        let batch =
            RecordBatch::try_from_iter([("r", Arc::new(rows.slice(1, 3)) as ArrayRef)]).unwrap();
        let schema = batch.schema();
        let batch = to_datafusion_batch(batch, &schema).unwrap();
        assert_eq!(
            batch.column(0).as_struct().column(0).as_ref(),
            &Int32Array::from(vec![Some(2), None, None])
        );
    }

    #[test]
    fn runtime_pruning_refreshes_incomplete_topk_thresholds() {
        use paimon::arrow::RowFilterFactory;
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&column)],
            lit(true),
        ));
        let filter: Arc<dyn PhysicalExpr> = dynamic.clone();
        let factory = DataFusionRowFilterFactory::new(filter, test_schema());
        let fields = test_read_type();
        assert!(factory.pruning_predicates(&fields).unwrap().is_empty());
        for threshold in [100, 5] {
            dynamic
                .update(Arc::new(BinaryExpr::new(
                    Arc::clone(&column),
                    Operator::Lt,
                    lit(threshold),
                )))
                .unwrap();
            assert_eq!(
                factory.pruning_predicates(&fields).unwrap(),
                vec![PredicateBuilder::new(&fields)
                    .less_than("id", Datum::Int(threshold))
                    .unwrap()]
            );
        }
        dynamic.update(lit(true)).unwrap();
        assert!(factory.pruning_predicates(&fields).unwrap().is_empty());
    }

    fn test_read_type() -> Vec<DataField> {
        vec![DataField::new(
            0,
            "id".to_string(),
            DataType::Int(IntType::new()),
        )]
    }

    #[tokio::test]
    async fn runtime_row_group_pruning_preserves_nan_after_threshold_updates() {
        use datafusion::arrow::array::{ArrayRef, Float32Array, Float64Array};
        use paimon::spec::{DoubleType, FloatType};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        for single_precision in [false, true] {
            for descending in [false, true] {
                let dir = tempdir().unwrap();
                let bucket = dir.path().join("bucket-0");
                fs::create_dir_all(&bucket).unwrap();
                let file = bucket.join("data.parquet");
                let sign = if descending { 1.0 } else { -1.0 };
                // Floating-point arithmetic may canonicalize NaN's sign. Build
                // explicit bit patterns so ascending tests really use negative NaN.
                let nan = f64::from_bits(if descending {
                    0x7ff8_0000_0000_0000
                } else {
                    0xfff8_0000_0000_0000
                });
                let values = vec![sign * 100.0, sign * 100.0, sign, nan];
                let (data_type, array): (_, ArrayRef) = if single_precision {
                    (
                        DataType::Float(FloatType::new()),
                        Arc::new(Float32Array::from(
                            values
                                .iter()
                                .map(|v| {
                                    if v.is_nan() {
                                        f32::from_bits(if descending {
                                            0x7fc0_0000
                                        } else {
                                            0xffc0_0000
                                        })
                                    } else {
                                        *v as f32
                                    }
                                })
                                .collect::<Vec<_>>(),
                        )),
                    )
                } else {
                    (
                        DataType::Double(DoubleType::new()),
                        Arc::new(Float64Array::from(values)),
                    )
                };
                let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
                    "value",
                    array.data_type().clone(),
                    true,
                )]));
                let batch = RecordBatch::try_new(Arc::clone(&arrow_schema), vec![array]).unwrap();
                let mut writer = ArrowWriter::try_new(
                    fs::File::create(&file).unwrap(),
                    Arc::clone(&arrow_schema),
                    Some(
                        WriterProperties::builder()
                            .set_max_row_group_row_count(Some(2))
                            .build(),
                    ),
                )
                .unwrap();
                writer.write(&batch).unwrap();
                writer.close().unwrap();
                let schema = PaimonSchema::builder()
                    .column("value", data_type)
                    .option("read.batch-size", "2")
                    .build()
                    .unwrap();
                let table = Table::new(
                    FileIOBuilder::new("file").build().unwrap(),
                    Identifier::new("default", "nan_topk"),
                    local_file_path(dir.path()),
                    TableSchema::new(0, &schema),
                    None,
                );
                let split = paimon::DataSplitBuilder::new()
                    .with_snapshot(1)
                    .with_partition(BinaryRow::new(0))
                    .with_bucket(0)
                    .with_bucket_path(local_file_path(&bucket))
                    .with_total_buckets(1)
                    .with_data_files(vec![test_data_file(
                        "data.parquet",
                        4,
                        fs::metadata(file).unwrap().len() as i64,
                    )])
                    .build()
                    .unwrap();
                let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("value", 0));
                let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
                    vec![Arc::clone(&column)],
                    lit(true),
                ));
                let filter: Arc<dyn PhysicalExpr> = dynamic.clone();
                let read = table
                    .new_read_builder()
                    .new_read()
                    .unwrap()
                    .with_row_filter_factory(Arc::new(DataFusionRowFilterFactory::new(
                        filter,
                        arrow_schema,
                    )));
                let mut stream = read.to_arrow(&[split]).unwrap();
                assert_eq!(stream.try_next().await.unwrap().unwrap().num_rows(), 2);
                let threshold = if single_precision {
                    ScalarValue::Float32(Some((sign * 100.0) as f32))
                } else {
                    ScalarValue::Float64(Some(sign * 100.0))
                };
                dynamic
                    .update(Arc::new(BinaryExpr::new(
                        column,
                        if descending {
                            Operator::Gt
                        } else {
                            Operator::Lt
                        },
                        lit(threshold),
                    )))
                    .unwrap();
                let expected = dynamic.evaluate(&batch).unwrap().into_array(4).unwrap();
                assert_eq!(
                    expected.as_any().downcast_ref::<BooleanArray>().unwrap(),
                    &BooleanArray::from(vec![false, false, false, true])
                );
                let rest = stream.try_collect::<Vec<_>>().await.unwrap();
                assert_eq!(rest.iter().map(RecordBatch::num_rows).sum::<usize>(), 1,
                    "a finite Parquet bound must not discard NaN: single_precision={single_precision}, descending={descending}");
                let value = rest.iter().find(|b| b.num_rows() > 0).unwrap().column(0);
                assert!(if single_precision {
                    value
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .unwrap()
                        .value(0)
                        .is_nan()
                } else {
                    value
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .value(0)
                        .is_nan()
                });
            }
        }
    }

    #[test]
    fn test_binary_manifest_bounds_are_not_exposed() {
        for data_type in [
            ArrowDataType::Binary,
            ArrowDataType::BinaryView,
            ArrowDataType::LargeBinary,
        ] {
            assert_eq!(
                datum_to_scalar(Datum::Bytes(vec![0x7f, 0x80]), &data_type),
                None
            );
        }
    }

    #[test]
    fn test_partition_count_empty_plan() {
        let schema = test_schema();
        let scan = PaimonTableScan::new(
            schema,
            dummy_table(),
            test_read_type(),
            None,
            vec![Arc::from(Vec::new())],
            None,
            false,
            None,
            None,
            true,
        );
        assert_eq!(scan.properties().output_partitioning().partition_count(), 1);
    }

    #[test]
    fn test_partition_count_multiple_partitions() {
        let schema = test_schema();
        let planned_partitions = vec![
            Arc::from(Vec::new()),
            Arc::from(Vec::new()),
            Arc::from(Vec::new()),
        ];
        let scan = PaimonTableScan::new(
            schema,
            dummy_table(),
            test_read_type(),
            None,
            planned_partitions,
            None,
            false,
            None,
            None,
            true,
        );
        assert_eq!(scan.properties().output_partitioning().partition_count(), 3);
    }

    /// Constructs a minimal Table for testing (no real files needed since we
    /// only test PlanProperties, not actual reads).
    fn dummy_table() -> Table {
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let schema = PaimonSchema::builder()
            .column("id", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);
        Table::new(
            file_io,
            Identifier::new("test_db", "test_table"),
            "/tmp/test-table".to_string(),
            table_schema,
            None,
        )
    }

    fn data_file_with_int_stats(
        file_name: &str,
        row_count: i64,
        min: i32,
        max: i32,
        null_count: i64,
    ) -> DataFileMeta {
        let data_type = DataType::Int(IntType::new());
        let min = Datum::Int(min);
        let max = Datum::Int(max);
        let mut file =
            serde_json::to_value(test_data_file::<DataFileMeta>(file_name, row_count, 100))
                .unwrap();
        file["_VALUE_STATS"] = serde_json::json!({
            "_MIN_VALUES": BinaryRow::from_datums(&[(Some(&min), &data_type)]).to_serialized_bytes(),
            "_MAX_VALUES": BinaryRow::from_datums(&[(Some(&max), &data_type)]).to_serialized_bytes(),
            "_NULL_COUNTS": [null_count],
        });
        serde_json::from_value(file).unwrap()
    }

    fn split_with_int_stats(
        row_ranges: Option<Vec<RowRange>>,
        deletion_file: Option<DeletionFile>,
    ) -> DataSplit {
        let mut builder = paimon::DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("file:/tmp/test-table/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![data_file_with_int_stats("data.parquet", 4, 1, 4, 1)]);
        if let Some(row_ranges) = row_ranges {
            builder = builder.with_row_ranges(row_ranges);
        }
        if let Some(deletion_file) = deletion_file {
            builder = builder.with_data_deletion_files(vec![Some(deletion_file)]);
        }
        builder.build().unwrap()
    }

    #[test]
    fn test_partition_statistics_include_manifest_column_bounds() {
        let split = |file| {
            paimon::DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path("file:/tmp/test-table/bucket-0".to_string())
                .with_total_buckets(1)
                .with_data_files(vec![file])
                .build()
                .unwrap()
        };
        let scan = PaimonTableScan::new(
            test_schema(),
            dummy_table(),
            test_read_type(),
            None,
            vec![
                Arc::from(vec![split(data_file_with_int_stats(
                    "a.parquet",
                    4,
                    2,
                    8,
                    1,
                ))]),
                Arc::from(vec![split(data_file_with_int_stats(
                    "b.parquet",
                    6,
                    1,
                    10,
                    2,
                ))]),
            ],
            None,
            true,
            None,
            None,
            true,
        );

        let context = datafusion::physical_plan::StatisticsContext::new();
        let statistics = context.compute(&scan, &StatisticsArgs::new()).unwrap();
        let id = &statistics.column_statistics[0];

        assert_eq!(
            id.min_value,
            Precision::Inexact(ScalarValue::Int32(Some(1)))
        );
        assert_eq!(
            id.max_value,
            Precision::Inexact(ScalarValue::Int32(Some(10)))
        );
        assert_eq!(id.null_count, Precision::Exact(3));
        for (partition, min, max, nulls) in [(0, 2, 8, 1), (1, 1, 10, 2)] {
            let statistics = context
                .compute(
                    &scan,
                    &StatisticsArgs::new().with_partition(Some(partition)),
                )
                .unwrap();
            let id = &statistics.column_statistics[0];
            assert_eq!(
                id.min_value,
                Precision::Inexact(ScalarValue::Int32(Some(min)))
            );
            assert_eq!(
                id.max_value,
                Precision::Inexact(ScalarValue::Int32(Some(max)))
            );
            assert_eq!(id.null_count, Precision::Exact(nulls));
        }
    }

    #[test]
    fn test_partition_statistics_omit_compressed_file_size() {
        let split = paimon::DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("file:/tmp/test-table/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![data_file_with_int_stats("data.parquet", 4, 1, 4, 0)])
            .build()
            .unwrap();
        let scan = PaimonTableScan::new(
            test_schema(),
            dummy_table(),
            test_read_type(),
            None,
            vec![Arc::from(vec![split])],
            None,
            true,
            None,
            None,
            true,
        );

        let statistics = scan
            .statistics_from_inputs(&[], &StatisticsArgs::new())
            .unwrap();

        assert_eq!(statistics.num_rows, Precision::Exact(4));
        assert_eq!(statistics.total_byte_size, Precision::Absent);
    }

    #[test]
    fn test_partition_statistics_downgrade_unsafe_null_counts() {
        let table = dummy_table();
        let predicate = PredicateBuilder::new(table.schema().fields())
            .greater_than("id", Datum::Int(1))
            .unwrap();
        let cases = vec![
            (split_with_int_stats(None, None), Some(predicate), None),
            (split_with_int_stats(None, None), None, Some(2)),
            (
                split_with_int_stats(Some(vec![RowRange::new(1, 2)]), None),
                None,
                None,
            ),
            (
                split_with_int_stats(
                    None,
                    Some(DeletionFile::new("dv.bin".to_string(), 0, 16, Some(1))),
                ),
                None,
                None,
            ),
        ];

        for (split, predicate, limit) in cases {
            let scan = PaimonTableScan::new(
                test_schema(),
                table.clone(),
                test_read_type(),
                predicate,
                vec![Arc::from(vec![split])],
                limit,
                true,
                None,
                None,
                true,
            );
            assert_eq!(
                scan.statistics_from_inputs(&[], &StatisticsArgs::new())
                    .unwrap()
                    .column_statistics[0]
                    .null_count,
                Precision::Absent
            );
        }
    }

    #[test]
    fn test_partition_statistics_hide_aggregation_value_bounds() {
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &PaimonSchema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "aggregation")
                .option("fields.value.aggregate-function", "sum")
                .build()
                .unwrap(),
        );
        let value_field = table_schema.fields()[1].clone();
        let table = Table::new(
            file_io,
            Identifier::new("test_db", "aggregation_table"),
            "/tmp/aggregation-table".to_string(),
            table_schema,
            None,
        );
        let mut file = data_file_with_int_stats("data.parquet", 2, 1, 2, 0);
        file.value_stats_cols = Some(vec!["value".to_string()]);
        let split = paimon::DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("file:/tmp/aggregation-table/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(vec![file])
            .build()
            .unwrap();
        let scan = PaimonTableScan::new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "value",
                ArrowDataType::Int32,
                true,
            )])),
            table,
            vec![value_field],
            None,
            vec![Arc::from(vec![split])],
            None,
            true,
            None,
            None,
            true,
        );

        let value_stats = &scan
            .statistics_from_inputs(&[], &StatisticsArgs::new())
            .unwrap()
            .column_statistics[0];
        assert_eq!(value_stats.min_value, Precision::Absent);
        assert_eq!(value_stats.max_value, Precision::Absent);
        assert_eq!(value_stats.null_count, Precision::Absent);
    }

    #[test]
    fn test_scan_retains_dynamic_filter_for_runtime_evaluation() {
        let scan = PaimonTableScan::new(
            test_schema(),
            dummy_table(),
            test_read_type(),
            None,
            vec![Arc::from(Vec::<DataSplit>::new())],
            None,
            true,
            None,
            None,
            true,
        );
        let dynamic_filter: Arc<dyn PhysicalExpr> =
            Arc::new(DynamicFilterPhysicalExpr::new(Vec::new(), lit(true)));
        let result = scan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter: dynamic_filter,
                        child_results: Vec::new(),
                    }],
                    self_filters: Vec::new(),
                },
                &ConfigOptions::default(),
            )
            .unwrap();

        let updated = result
            .updated_node
            .expect("the scan must retain physical filters so dynamic join filters remain active");
        let mut found_dynamic_filter = false;
        updated
            .apply_expressions(&mut |expr| {
                found_dynamic_filter |= expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some();
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert!(found_dynamic_filter);
        let statistics = updated
            .statistics_from_inputs(&[], &StatisticsArgs::new())
            .unwrap();
        assert_eq!(statistics.num_rows, Precision::Inexact(0));
        assert_eq!(
            statistics.column_statistics[0].null_count,
            Precision::Absent,
            "runtime-filtered scans must not expose unfiltered exact null counts"
        );
    }

    #[test]
    fn test_scan_pushes_dynamic_filter_into_scan() {
        let scan = PaimonTableScan::new(
            test_schema(),
            dummy_table(),
            test_read_type(),
            None,
            vec![Arc::from(Vec::<DataSplit>::new())],
            None,
            true,
            None,
            None,
            true,
        );
        let dynamic_filter: Arc<dyn PhysicalExpr> =
            Arc::new(DynamicFilterPhysicalExpr::new(Vec::new(), lit(true)));
        let result = scan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter: dynamic_filter,
                        child_results: Vec::new(),
                    }],
                    self_filters: Vec::new(),
                },
                &ConfigOptions::default(),
            )
            .unwrap();

        assert!(matches!(result.filters.as_slice(), [PushedDown::Yes]));
        assert!(result.updated_node.is_some());
    }

    #[test]
    fn test_scan_reports_supported_filter_as_handled() {
        let scan = PaimonTableScan::new(
            test_schema(),
            dummy_table(),
            test_read_type(),
            None,
            vec![Arc::from(Vec::<DataSplit>::new())],
            None,
            true,
            None,
            None,
            true,
        );
        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Gt,
            lit(1_i32),
        ));
        let result = scan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter,
                        child_results: Vec::new(),
                    }],
                    self_filters: Vec::new(),
                },
                &ConfigOptions::default(),
            )
            .unwrap();

        assert!(matches!(result.filters.as_slice(), [PushedDown::Yes]));
        assert!(result.updated_node.is_some());
    }

    #[test]
    fn test_scan_avoids_duplicate_decoder_filter_for_paimon_predicate() {
        let fields = test_read_type();
        let pushed = PredicateBuilder::new(&fields)
            .greater_than("id", Datum::Int(1))
            .unwrap();
        let scan = PaimonTableScan::new(
            test_schema(),
            dummy_table(),
            fields,
            Some(pushed),
            vec![Arc::from(Vec::<DataSplit>::new())],
            None,
            false,
            None,
            None,
            true,
        );
        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Gt,
            lit(1_i32),
        ));
        let result = scan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter,
                        child_results: Vec::new(),
                    }],
                    self_filters: Vec::new(),
                },
                &ConfigOptions::default(),
            )
            .unwrap();

        let updated = result.updated_node.unwrap();
        let updated = updated.downcast_ref::<PaimonTableScan>().unwrap();
        assert_eq!(updated.runtime_filter_count(), 1);
        assert_eq!(updated.decoder_filter_count(), 0);
    }

    #[test]
    fn test_scan_keeps_dynamic_part_of_mixed_filter_in_decoder() {
        let fields = test_read_type();
        let pushed = PredicateBuilder::new(&fields)
            .greater_than("id", Datum::Int(1))
            .unwrap();
        let scan = PaimonTableScan::new(
            test_schema(),
            dummy_table(),
            fields,
            Some(pushed),
            vec![Arc::from(Vec::<DataSplit>::new())],
            None,
            false,
            None,
            None,
            true,
        );
        let static_filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Gt,
            lit(1_i32),
        ));
        let dynamic_filter: Arc<dyn PhysicalExpr> = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("id", 0))],
            lit(true),
        ));
        let mixed: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            static_filter,
            Operator::And,
            dynamic_filter,
        ));
        let result = scan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter: mixed,
                        child_results: Vec::new(),
                    }],
                    self_filters: Vec::new(),
                },
                &ConfigOptions::default(),
            )
            .unwrap();

        let updated = result.updated_node.unwrap();
        let updated = updated.downcast_ref::<PaimonTableScan>().unwrap();
        assert_eq!(updated.runtime_filter_count(), 1);
        assert_eq!(updated.decoder_filter_count(), 1);
    }

    #[test]
    fn test_scan_matches_paimon_predicate_against_full_table_schema() {
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &PaimonSchema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "projected"),
            "memory:/projected".to_string(),
            table_schema,
            None,
        );
        let pushed = PredicateBuilder::new(table.schema().fields())
            .greater_than("value", Datum::Int(1))
            .unwrap();
        let scan = PaimonTableScan::new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "value",
                ArrowDataType::Int32,
                false,
            )])),
            table,
            vec![DataField::new(
                1,
                "value".to_string(),
                DataType::Int(IntType::new()),
            )],
            Some(pushed),
            vec![Arc::from(Vec::<DataSplit>::new())],
            None,
            false,
            None,
            None,
            true,
        );
        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("value", 0)),
            Operator::Gt,
            lit(1_i32),
        ));
        let result = scan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter,
                        child_results: Vec::new(),
                    }],
                    self_filters: Vec::new(),
                },
                &ConfigOptions::default(),
            )
            .unwrap();

        let updated = result.updated_node.unwrap();
        let updated = updated.downcast_ref::<PaimonTableScan>().unwrap();
        assert_eq!(updated.decoder_filter_count(), 0);
    }

    #[test]
    fn test_datafusion_factory_builds_format_neutral_row_filter() {
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let tempdir = tempdir().unwrap();
        let parquet_path = tempdir.path().join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3])], None);
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&parquet_path).unwrap())
                .unwrap();
        let file_schema = Arc::clone(builder.schema());
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Gt,
            lit(1_i32),
        ));
        let factory = DataFusionRowFilterFactory::new(predicate, test_schema());

        let mut row_filters = paimon::arrow::RowFilterFactory::create(
            &factory,
            paimon::arrow::RowFilterContext {
                file_schema: &file_schema,
            },
        )
        .unwrap();

        assert_eq!(row_filters.len(), 1);
        assert_eq!(row_filters[0].projection().field(0).name(), "id");

        let batch = RecordBatch::try_new(
            test_schema(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let mask = row_filters[0].evaluate(batch).unwrap();
        assert_eq!(mask, BooleanArray::from(vec![false, true, true]));
    }

    #[test]
    fn test_paimon_predicate_covers_equivalent_static_physical_filter() {
        let fields = test_read_type();
        let pushed = PredicateBuilder::new(&fields)
            .greater_than("id", Datum::Int(1))
            .unwrap();
        let physical: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Gt,
            lit(1_i32),
        ));

        assert!(paimon_predicate_covers_filter(
            Some(&pushed),
            &physical,
            &fields,
            true,
        ));
    }

    #[test]
    fn test_paimon_predicate_covers_null_and_in_physical_filters() {
        let fields = test_read_type();
        let builder = PredicateBuilder::new(&fields);
        let pushed = Predicate::and(vec![
            builder.is_null("id").unwrap(),
            builder
                .is_in("id", vec![Datum::Int(1), Datum::Int(2)])
                .unwrap(),
        ]);
        let is_null: Arc<dyn PhysicalExpr> =
            Arc::new(IsNullExpr::new(Arc::new(Column::new("id", 0))));
        let in_list: Arc<dyn PhysicalExpr> = Arc::new(
            InListExpr::try_new(
                Arc::new(Column::new("id", 0)),
                vec![lit(1_i32), lit(2_i32)],
                false,
                test_schema().as_ref(),
            )
            .unwrap(),
        );

        assert!(paimon_predicate_covers_filter(
            Some(&pushed),
            &is_null,
            &fields,
            true,
        ));
        assert!(paimon_predicate_covers_filter(
            Some(&pushed),
            &in_list,
            &fields,
            true,
        ));
    }

    #[test]
    fn test_paimon_between_covers_rewritten_physical_conjuncts() {
        let fields = test_read_type();
        let pushed = PredicateBuilder::new(&fields)
            .between("id", Datum::Int(1), Datum::Int(3))
            .unwrap();
        let physical: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::GtEq,
                lit(1_i32),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::LtEq,
                lit(3_i32),
            )),
        ));

        assert!(split_conjunction(&physical).into_iter().all(|conjunct| {
            paimon_predicate_covers_filter(Some(&pushed), conjunct, &fields, true)
        }));
    }

    #[test]
    fn test_paimon_predicate_covers_or_null_and_like_physical_filters() {
        let fields = vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "name".to_string(),
                DataType::VarChar(VarCharType::string_type()),
            ),
        ];
        let builder = PredicateBuilder::new(&fields);
        let pushed = Predicate::and(vec![
            Predicate::or(vec![
                builder.less_than("id", Datum::Int(1)).unwrap(),
                builder.greater_than("id", Datum::Int(3)).unwrap(),
            ]),
            builder.is_not_null("name").unwrap(),
            builder
                .like("name", Datum::String("ab%".to_string()), None)
                .unwrap(),
        ]);
        let or_filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::Lt,
                lit(1_i32),
            )),
            Operator::Or,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::Gt,
                lit(3_i32),
            )),
        ));
        let is_not_null: Arc<dyn PhysicalExpr> =
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("name", 1))));
        let like: Arc<dyn PhysicalExpr> = Arc::new(LikeExpr::new(
            false,
            false,
            Arc::new(Column::new("name", 1)),
            lit("ab%"),
        ));

        for filter in [or_filter, is_not_null, like] {
            assert!(paimon_predicate_covers_filter(
                Some(&pushed),
                &filter,
                &fields,
                true,
            ));
        }
    }

    #[test]
    fn test_paimon_predicate_covers_string_function_physical_filter() {
        let fields = vec![DataField::new(
            0,
            "name".to_string(),
            DataType::VarChar(VarCharType::string_type()),
        )];
        let pushed = PredicateBuilder::new(&fields)
            .starts_with("name", Datum::String("ab".to_string()))
            .unwrap();
        let arrow_schema = ArrowSchema::new(vec![Field::new("name", ArrowDataType::Utf8, true)]);
        let df_schema = DFSchema::try_from(arrow_schema).unwrap();
        let logical = datafusion::functions::string::expr_fn::starts_with(
            datafusion::logical_expr::col("name"),
            datafusion::logical_expr::lit("ab"),
        );
        let physical = create_physical_expr(
            &logical,
            &df_schema,
            &ExecutionProps::new(),
            &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default(
            ),
        )
        .unwrap();

        assert!(paimon_predicate_covers_filter(
            Some(&pushed),
            &physical,
            &fields,
            true,
        ));
    }

    #[test]
    fn test_paimon_predicate_covers_not_physical_filter() {
        let fields = test_read_type();
        let pushed = Predicate::negate(
            PredicateBuilder::new(&fields)
                .equal("id", Datum::Int(1))
                .unwrap(),
        );
        let physical: Arc<dyn PhysicalExpr> = Arc::new(NotExpr::new(Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Eq,
            lit(1_i32),
        ))));

        assert!(paimon_predicate_covers_filter(
            Some(&pushed),
            &physical,
            &fields,
            true,
        ));
    }

    #[test]
    fn test_paimon_not_between_covers_rewritten_physical_filter() {
        let fields = test_read_type();
        let pushed = PredicateBuilder::new(&fields)
            .not_between("id", Datum::Int(1), Datum::Int(3))
            .unwrap();
        let physical: Arc<dyn PhysicalExpr> = Arc::new(NotExpr::new(Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::GtEq,
                lit(1_i32),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::LtEq,
                lit(3_i32),
            )),
        ))));

        assert!(paimon_predicate_covers_filter(
            Some(&pushed),
            &physical,
            &fields,
            true,
        ));
    }

    #[test]
    fn test_datafusion_decoder_filter_observes_live_dynamic_update() {
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let tempdir = tempdir().unwrap();
        let parquet_path = tempdir.path().join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3])], None);
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&parquet_path).unwrap())
                .unwrap();
        let file_schema = Arc::clone(builder.schema());
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&column)],
            lit(true),
        ));
        let predicate: Arc<dyn PhysicalExpr> = dynamic.clone();
        let factory = DataFusionRowFilterFactory::new(predicate, test_schema());
        let mut row_filters = paimon::arrow::RowFilterFactory::create(
            &factory,
            paimon::arrow::RowFilterContext {
                file_schema: &file_schema,
            },
        )
        .unwrap();

        dynamic
            .update(Arc::new(BinaryExpr::new(
                column,
                Operator::GtEq,
                lit(2_i32),
            )))
            .unwrap();
        let batch = RecordBatch::try_new(
            test_schema(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let mask = row_filters[0].evaluate(batch).unwrap();

        assert_eq!(
            mask.iter().collect::<Vec<_>>(),
            vec![Some(false), Some(true), Some(true)]
        );
    }

    #[test]
    fn test_completed_dynamic_filter_moves_supported_snapshot_to_paimon() {
        let fields = test_read_type();
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
        let comparison: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::clone(&column),
            Operator::GtEq,
            lit(2_i32),
        ));
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(vec![column], lit(true)));
        dynamic.update(Arc::clone(&comparison)).unwrap();
        dynamic.mark_complete();
        let decoder_filter: Arc<dyn PhysicalExpr> = dynamic;

        let plan = partition_runtime_decoder_filters(&[decoder_filter], &fields, true);

        assert_eq!(plan.paimon_predicates.len(), 1);
        assert!(plan.datafusion_filters.is_empty());
        assert!(paimon_predicate_covers_filter(
            plan.paimon_predicates.first(),
            &comparison,
            &fields,
            true,
        ));
    }

    #[test]
    fn test_completed_dynamic_float_zero_filter_keeps_both_signed_zeros() {
        use datafusion::arrow::array::{ArrayRef, Float32Array, Float64Array};
        use paimon::spec::{DoubleType, FloatType};

        type FilterCase = (Arc<dyn PhysicalExpr>, Vec<Option<bool>>);

        for zero in [
            ScalarValue::Float32(Some(0.0)),
            ScalarValue::Float32(Some(-0.0)),
            ScalarValue::Float64(Some(0.0)),
            ScalarValue::Float64(Some(-0.0)),
        ] {
            let (data_type, values): (_, ArrayRef) = match zero {
                ScalarValue::Float32(_) => (
                    paimon::spec::DataType::Float(FloatType::new()),
                    Arc::new(Float32Array::from(vec![
                        Some(-1.0),
                        Some(-0.0),
                        Some(0.0),
                        Some(1.0),
                        None,
                    ])),
                ),
                _ => (
                    paimon::spec::DataType::Double(DoubleType::new()),
                    Arc::new(Float64Array::from(vec![
                        Some(-1.0),
                        Some(-0.0),
                        Some(0.0),
                        Some(1.0),
                        None,
                    ])),
                ),
            };
            let fields = vec![DataField::new(0, "value".to_string(), data_type)];
            let schema = Arc::new(ArrowSchema::new(vec![Field::new(
                "value",
                values.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values]).unwrap();
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("value", 0));
            let is_negative_zero = match &zero {
                ScalarValue::Float32(Some(value)) => value.is_sign_negative(),
                ScalarValue::Float64(Some(value)) => value.is_sign_negative(),
                _ => unreachable!(),
            };
            let literal = lit(zero);
            let mut cases: Vec<FilterCase> = Vec::new();
            for (op, expected) in [
                (Operator::Eq, [false, true, true, false]),
                (Operator::NotEq, [true, false, false, true]),
                (Operator::Lt, [true, false, false, false]),
                (Operator::LtEq, [true, true, true, false]),
                (Operator::Gt, [false, false, false, true]),
                (Operator::GtEq, [false, true, true, true]),
            ] {
                let expected = expected.into_iter().map(Some).chain([None]).collect();
                cases.push((
                    Arc::new(BinaryExpr::new(
                        Arc::clone(&column),
                        op,
                        Arc::clone(&literal),
                    )),
                    expected,
                ));
            }
            cases.push((
                Arc::new(BinaryExpr::new(
                    Arc::clone(&literal),
                    Operator::LtEq,
                    Arc::clone(&column),
                )),
                vec![Some(false), Some(true), Some(true), Some(true), None],
            ));
            // Physical IN retains total-order equality even though BinaryExpr
            // comparisons normalize signed zeros. Preserve each expression's semantics.
            for negated in [false, true] {
                cases.push((
                    Arc::new(
                        InListExpr::try_new(
                            Arc::clone(&column),
                            vec![Arc::clone(&literal)],
                            negated,
                            schema.as_ref(),
                        )
                        .unwrap(),
                    ),
                    [false, is_negative_zero, !is_negative_zero, false]
                        .into_iter()
                        .map(|matched| Some(matched != negated))
                        .chain([None])
                        .collect(),
                ));
            }
            cases.push((
                Arc::new(NotExpr::new(Arc::clone(&cases[0].0))),
                vec![Some(true), Some(false), Some(false), Some(true), None],
            ));

            for (snapshot, expected) in cases {
                let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
                    vec![Arc::clone(&column)],
                    lit(true),
                ));
                dynamic.update(Arc::clone(&snapshot)).unwrap();
                dynamic.mark_complete();
                let dynamic: Arc<dyn PhysicalExpr> = dynamic;
                let plan = partition_runtime_decoder_filters(&[dynamic], &fields, true);
                assert!(
                    plan.paimon_predicates.is_empty(),
                    "native total-order comparisons cannot implement {snapshot}"
                );
                assert_eq!(plan.datafusion_filters.len(), 1);
                let factory = DataFusionRowFilterFactory::new(
                    conjunction(plan.datafusion_filters),
                    Arc::clone(&schema),
                );
                let mut filters = paimon::arrow::RowFilterFactory::create(
                    &factory,
                    paimon::arrow::RowFilterContext {
                        file_schema: &schema,
                    },
                )
                .unwrap();
                let actual = filters[0].evaluate(batch.clone()).unwrap();
                assert_eq!(actual.iter().collect::<Vec<_>>(), expected, "{snapshot}");
            }
        }
    }

    #[test]
    fn test_incomplete_dynamic_filter_stays_live_in_datafusion() {
        let fields = test_read_type();
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&column)],
            lit(true),
        ));
        dynamic
            .update(Arc::new(BinaryExpr::new(
                column,
                Operator::GtEq,
                lit(2_i32),
            )))
            .unwrap();
        let decoder_filter: Arc<dyn PhysicalExpr> = dynamic;

        let plan =
            partition_runtime_decoder_filters(std::slice::from_ref(&decoder_filter), &fields, true);

        assert!(plan.paimon_predicates.is_empty());
        assert_eq!(plan.datafusion_filters.len(), 1);
        assert!(Arc::ptr_eq(
            plan.datafusion_filters.first().unwrap(),
            &decoder_filter
        ));
    }

    #[test]
    fn test_completed_dynamic_filter_splits_native_and_datafusion_conjuncts() {
        let fields = test_read_type();
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
        let supported: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::clone(&column),
            Operator::GtEq,
            lit(2_i32),
        ));
        let unsupported: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::clone(&column),
                Operator::Plus,
                lit(1_i32),
            )),
            Operator::Gt,
            lit(2_i32),
        ));
        let snapshot: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::clone(&supported),
            Operator::And,
            Arc::clone(&unsupported),
        ));
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(vec![column], lit(true)));
        dynamic.update(snapshot).unwrap();
        dynamic.mark_complete();
        let decoder_filter: Arc<dyn PhysicalExpr> = dynamic;

        let plan = partition_runtime_decoder_filters(&[decoder_filter], &fields, true);

        assert_eq!(plan.paimon_predicates.len(), 1);
        assert_eq!(plan.datafusion_filters.len(), 1);
        assert!(paimon_predicate_covers_filter(
            plan.paimon_predicates.first(),
            &supported,
            &fields,
            true,
        ));
        assert_eq!(
            plan.datafusion_filters[0].to_string(),
            unsupported.to_string()
        );
    }

    #[test]
    fn test_scan_rejects_filter_outside_output_schema() {
        let scan = PaimonTableScan::new(
            test_schema(),
            dummy_table(),
            test_read_type(),
            None,
            vec![Arc::from(Vec::<DataSplit>::new())],
            None,
            true,
            None,
            None,
            true,
        );
        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("missing", 1)),
            Operator::Gt,
            lit(1_i32),
        ));
        let result = scan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter,
                        child_results: Vec::new(),
                    }],
                    self_filters: Vec::new(),
                },
                &ConfigOptions::default(),
            )
            .unwrap();

        assert!(matches!(result.filters.as_slice(), [PushedDown::No]));
        assert!(result.updated_node.is_none());
    }

    fn memory_scan_fixture() -> (tempfile::TempDir, PaimonTableScan, usize) {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let dir = tempdir().unwrap();
        let bucket = dir.path().join("bucket-0");
        fs::create_dir_all(&bucket).unwrap();
        let file = bucket.join("data.parquet");
        write_int_parquet_file(&file, vec![("id", (0..8).collect())], None);
        let metadata = SerializedFileReader::new(fs::File::open(&file).unwrap()).unwrap();
        let estimate = metadata
            .metadata()
            .row_group(0)
            .column(0)
            .uncompressed_size() as usize;
        let schema = PaimonSchema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("read.batch-size", "2")
            .build()
            .unwrap();
        let table = Table::new(
            FileIOBuilder::new("file").build().unwrap(),
            Identifier::new("default", "memory_test"),
            local_file_path(dir.path()),
            TableSchema::new(0, &schema),
            None,
        );
        let split = paimon::DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket))
            .with_total_buckets(1)
            .with_data_files(vec![test_data_file(
                "data.parquet",
                8,
                fs::metadata(file).unwrap().len() as i64,
            )])
            .build()
            .unwrap();
        let scan = PaimonTableScan::new(
            test_schema(),
            table,
            test_read_type(),
            None,
            vec![Arc::from(vec![split.clone()]), Arc::from(vec![split])],
            None,
            false,
            None,
            None,
            true,
        );
        (dir, scan, estimate)
    }

    fn memory_session(
        pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> SessionContext {
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        SessionContext::new_with_config_rt(
            datafusion::prelude::SessionConfig::new(),
            RuntimeEnvBuilder::new()
                .with_memory_pool(pool)
                .build_arc()
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn scan_memory_honors_each_execution_pool_and_audit_reads() {
        use datafusion::error::DataFusionError;
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        for audit in [false, true] {
            let (_dir, scan, estimate) = memory_scan_fixture();
            let plan: Arc<dyn ExecutionPlan> = if audit {
                Arc::new(super::super::audit_log::PaimonAuditLogScan::new(
                    scan, false,
                ))
            } else {
                Arc::new(scan)
            };
            let rejected = Arc::new(GreedyMemoryPool::new(0));
            let ctx = memory_session(rejected.clone());
            let mut stream = plan.execute(0, ctx.task_ctx()).unwrap();
            assert!(matches!(
                stream.try_next().await,
                Err(DataFusionError::ResourcesExhausted(_))
            ));
            assert!(stream.try_next().await.unwrap().is_none());
            assert_eq!(rejected.reserved(), 0);

            // Reusing a plan must bind to the current execution, never an earlier pool.
            let admitted = Arc::new(GreedyMemoryPool::new(estimate));
            let ctx = memory_session(admitted.clone());
            let output = plan
                .execute(0, ctx.task_ctx())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(collect_ids(&output), (0..8).collect::<Vec<_>>());
            assert_eq!(
                admitted.reserved(),
                0,
                "returned batches belong to their consumer"
            );
            assert_eq!(rejected.reserved(), 0);
        }
    }

    #[tokio::test]
    async fn scan_memory_shares_capacity_with_partitions_and_downstream_consumers() {
        use datafusion::error::DataFusionError;
        use datafusion::execution::memory_pool::{FairSpillPool, MemoryConsumer, MemoryPool};
        let (_dir, scan, estimate) = memory_scan_fixture();
        let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(2 * estimate));
        let ctx = memory_session(pool.clone());
        // A spillable peer must not reduce the reader's share: its decoder
        // cannot spill and must be registered as a non-spillable consumer.
        let _spillable_peer = MemoryConsumer::new("spillable peer")
            .with_can_spill(true)
            .register(&pool);
        let downstream = MemoryConsumer::new("downstream state").register(&pool);
        downstream.try_grow(estimate).unwrap();
        let mut first = scan.execute(0, ctx.task_ctx()).unwrap();
        let retained = first.try_next().await.unwrap().unwrap();
        assert_eq!(pool.reserved(), 2 * estimate);
        let mut second = scan.execute(1, ctx.task_ctx()).unwrap();
        assert!(matches!(
            second.try_next().await,
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        assert!(second.try_next().await.unwrap().is_none());
        assert_eq!(
            pool.reserved(),
            2 * estimate,
            "failed admission must roll back"
        );

        // Cancelling the decoder releases its estimate even if output survives.
        drop(first);
        assert_eq!(pool.reserved(), estimate);
        assert_eq!(collect_ids(&[retained]), vec![0, 1]);
        drop(downstream);
        assert_eq!(pool.reserved(), 0);
        let output = scan
            .execute(1, ctx.task_ctx())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_ids(&output), (0..8).collect::<Vec<_>>());
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn test_scan_applies_retained_runtime_filter_by_default() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();
        write_int_parquet_file(
            &bucket_dir.join("data.parquet"),
            vec![("id", vec![1, 2, 3, 4, 5])],
            None,
        );
        let file_size = fs::metadata(bucket_dir.join("data.parquet")).unwrap().len() as i64;
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &PaimonSchema::builder()
                .column("id", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            table_path,
            table_schema,
            None,
        );
        let split = paimon::DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![test_data_file("data.parquet", 5, file_size)])
            .build()
            .unwrap();
        let scan = PaimonTableScan::new(
            test_schema(),
            table,
            test_read_type(),
            None,
            vec![Arc::from(vec![split])],
            None,
            false,
            None,
            None,
            true,
        );
        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Gt,
            lit(2_i32),
        ));
        let result = scan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter,
                        child_results: Vec::new(),
                    }],
                    self_filters: Vec::new(),
                },
                &ConfigOptions::default(),
            )
            .unwrap();
        assert!(matches!(result.filters.as_slice(), [PushedDown::Yes]));

        let filtered_scan = result.updated_node.unwrap();
        let batches = filtered_scan
            .execute(0, SessionContext::new().task_ctx())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_ids(&batches), vec![3, 4, 5]);
    }

    #[tokio::test]
    async fn test_scan_skips_batches_emptied_by_runtime_filter() {
        for (min_id, expected) in [(2, vec![vec![3], vec![4, 5]]), (5, vec![])] {
            let scan = PaimonTableScan::new(
                test_schema(),
                dummy_table(),
                test_read_type(),
                None,
                vec![Arc::from(Vec::new())],
                None,
                false,
                None,
                None,
                true,
            );
            let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::Gt,
                lit(min_id),
            ));
            let filtered = scan
                .handle_child_pushdown_result(
                    FilterPushdownPhase::Post,
                    ChildPushdownResult {
                        parent_filters: vec![ChildFilterPushdownResult {
                            filter,
                            child_results: Vec::new(),
                        }],
                        self_filters: Vec::new(),
                    },
                    &ConfigOptions::default(),
                )
                .unwrap()
                .updated_node
                .unwrap();
            // Return the rows unfiltered, like readers without a decoder filter.
            let batches = filtered
                .downcast_ref::<PaimonTableScan>()
                .unwrap()
                .execute_with(0, SessionContext::new().task_ctx(), |_, _| {
                    let batches = [vec![1, 2], vec![2, 3], vec![4, 5]].map(|ids| {
                        Ok(RecordBatch::try_new(
                            test_schema(),
                            vec![Arc::new(Int32Array::from(ids))],
                        )
                        .unwrap())
                    });
                    Ok(Box::pin(futures::stream::iter(batches)))
                })
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let ids = batches
                .iter()
                .map(|batch| collect_ids(std::slice::from_ref(batch)))
                .collect::<Vec<_>>();
            assert_eq!(ids, expected, "id > {min_id}");

            let metrics = filtered.metrics().unwrap();
            let rows = expected.iter().map(Vec::len).sum::<usize>();
            assert_eq!(metrics.output_rows(), Some(rows), "id > {min_id}");
        }
    }

    fn collect_ids(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect()
    }

    #[tokio::test]
    async fn test_execute_applies_pushed_filter_by_default() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        write_int_parquet_file(
            &bucket_dir.join("data.parquet"),
            vec![("id", vec![1, 2, 3, 4]), ("value", vec![5, 20, 30, 40])],
            Some(2),
        );
        let file_size = fs::metadata(bucket_dir.join("data.parquet")).unwrap().len() as i64;

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &paimon::spec::Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            table_path,
            table_schema,
            None,
        );

        let split = paimon::DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![test_data_file("data.parquet", 4, file_size)])
            .build()
            .unwrap();

        let pushed_predicate = PredicateBuilder::new(table.schema().fields())
            .greater_or_equal("value", Datum::Int(10))
            .unwrap();

        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            ArrowDataType::Int32,
            false,
        )]));
        let scan = PaimonTableScan::new(
            schema,
            table,
            vec![DataField::new(
                0,
                "id".to_string(),
                DataType::Int(IntType::new()),
            )],
            Some(pushed_predicate),
            vec![Arc::from(vec![split])],
            None,
            false,
            None,
            None,
            true,
        );

        let ctx = SessionContext::new();
        let stream = scan
            .execute(0, ctx.task_ctx())
            .expect("execute should succeed");
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();

        let actual_ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("id column should be Int32Array");
                (0..ids.len()).map(|idx| ids.value(idx)).collect::<Vec<_>>()
            })
            .collect();

        assert_eq!(actual_ids, vec![2, 3, 4]);
    }

    #[tokio::test]
    async fn test_execute_uses_read_batch_size_option() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        write_int_parquet_file(
            &bucket_dir.join("data.parquet"),
            vec![("id", vec![1, 2, 3, 4, 5])],
            None,
        );
        let file_size = fs::metadata(bucket_dir.join("data.parquet")).unwrap().len() as i64;

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &PaimonSchema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("read.batch-size", "2")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            table_path,
            table_schema,
            None,
        );
        let split = paimon::DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![test_data_file("data.parquet", 5, file_size)])
            .build()
            .unwrap();
        let scan = PaimonTableScan::new(
            test_schema(),
            table,
            test_read_type(),
            None,
            vec![Arc::from(vec![split])],
            None,
            false,
            None,
            None,
            true,
        );

        let ctx = SessionContext::new();
        let batches = scan
            .execute(0, ctx.task_ctx())
            .expect("execute should succeed")
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
    }
}
