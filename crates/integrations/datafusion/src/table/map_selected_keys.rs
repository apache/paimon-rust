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

//! Project literal MAP lookups as a temporary ROW on a single Paimon scan.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType as ArrowDataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, JoinType, Result};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan, Projection, TableScanBuilder};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use paimon::spec::{map_selected_keys_field, DataField, DataType, MAP_SELECTED_KEYS_METADATA_KEY};
use paimon::Table;

use super::{datafusion_arrow_schema, datafusion_read_fields, PaimonTableProvider};
use crate::error::to_datafusion_error;

#[derive(Debug)]
pub(crate) struct PushDownMapSelectedKeys;

impl OptimizerRule for PushDownMapSelectedKeys {
    fn name(&self) -> &str {
        "push_down_map_selected_keys"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // Most queries have no literal lookups. Avoid rebuilding their plans
        // or resolving filter dependencies on every optimizer pass.
        let found = plan.apply_with_subqueries(|node| {
            let (input, exprs) = match node {
                LogicalPlan::Projection(p) => (&p.input, p.expr.as_slice()),
                LogicalPlan::Filter(f) => (&f.input, std::slice::from_ref(&f.predicate)),
                _ => return Ok(TreeNodeRecursion::Continue),
            };
            Ok(if has_literal_lookup(input.schema(), exprs)? {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        if found == TreeNodeRecursion::Stop {
            rewrite_plan(plan, &[])
        } else {
            Ok(Transformed::no(plan))
        }
    }
}

fn has_literal_lookup(input: &DFSchema, exprs: &[Expr]) -> Result<bool> {
    // Skip expression traversal for inputs without MAPs, including ordinary
    // Struct lookups and scans already rewritten to read selected keys.
    if !input
        .fields()
        .iter()
        .any(|field| matches!(field.data_type(), ArrowDataType::Map(..)))
    {
        return Ok(false);
    }
    for expr in exprs {
        if expr.exists(|e| Ok(literal_lookup(e).is_some()))? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// DataFusion can materialize common expressions below a sort, aggregate or
/// filter. Indirect filter and join dependencies take precedence when
/// multiple outputs share an input column.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ColumnUse {
    DirectLookupOnly,
    Scalar,
    FullInput,
}

// DataFusion can extract a lookup or a common scalar expression into a
// projection directly on the scan. Both forms can be analyzed locally.
// Keep indirect dependencies (e.g. filtering after LIMIT) conservative.
fn filter_use(input: &LogicalPlan) -> ColumnUse {
    let source = match input {
        LogicalPlan::Projection(p) => p.input.as_ref(),
        _ => input,
    };
    if matches!(source, LogicalPlan::TableScan(_)) {
        ColumnUse::Scalar
    } else {
        ColumnUse::FullInput
    }
}

// Each slice follows the output schema of one plan node. An empty slice means
// all outputs are projected. Subqueries start with their own output schema.
fn rewrite_plan(plan: LogicalPlan, uses: &[ColumnUse]) -> Result<Transformed<LogicalPlan>> {
    // Start at the outer projection so a projection dropping filter-only
    // columns cannot commit a partial set of keys to the scan first.
    plan.map_subqueries(|subquery| rewrite_plan(subquery, &[]))?
        .transform_data(|plan| {
            if let LogicalPlan::Projection(p) = &plan {
                if let Some(rewritten) = rewrite_projection(p, uses)? {
                    return Ok(Transformed::yes(rewritten));
                }
            }
            Ok(Transformed::no(plan))
        })?
        .transform_data(|plan| rewrite_inputs(plan, uses))
}

fn output_use(uses: &[ColumnUse], index: usize) -> ColumnUse {
    uses.get(index).copied().unwrap_or(ColumnUse::Scalar)
}

fn input_uses(exprs: &[Expr], schema: &DFSchema, uses: &[ColumnUse]) -> Result<Vec<ColumnUse>> {
    // Resolve the usual fully qualified references in one pass over the
    // schema. Searching it once per projected column is quadratic on wide tables.
    let indices: HashMap<_, _> = schema
        .iter()
        .enumerate()
        .map(|(i, (qualifier, field))| ((qualifier, field.name()), i))
        .collect();
    let mut inputs = vec![ColumnUse::DirectLookupOnly; schema.fields().len()];
    for (index, expr) in exprs.iter().enumerate() {
        let usage = output_use(uses, index);
        expr.apply(|e| {
            if let Expr::Column(column) = e {
                let i = indices
                    .get(&(column.relation.as_ref(), &column.name))
                    .copied()
                    .or_else(|| schema.maybe_index_of_column(column));
                if let Some(i) = i {
                    inputs[i] = inputs[i].max(usage);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    Ok(inputs)
}

// Preserve the uses of pass-through columns and account for predicates
// evaluated by this node, including columns absent from its output.
fn filtered_inputs<'a>(
    schema: &DFSchema,
    uses: impl Into<Vec<ColumnUse>>,
    filters: impl IntoIterator<Item = &'a Expr>,
    usage: ColumnUse,
) -> Vec<ColumnUse> {
    let mut inputs = uses.into();
    inputs.resize(schema.fields().len(), ColumnUse::Scalar);
    for expr in filters {
        for column in expr.column_refs() {
            if let Some(i) = schema.maybe_index_of_column(column) {
                inputs[i] = inputs[i].max(usage);
            }
        }
    }
    inputs
}

fn rewrite_inputs(plan: LogicalPlan, uses: &[ColumnUse]) -> Result<Transformed<LogicalPlan>> {
    let inputs: &[ColumnUse] = match &plan {
        LogicalPlan::Filter(filter) => &filtered_inputs(
            filter.input.schema(),
            uses,
            [&filter.predicate],
            filter_use(&filter.input),
        ),
        LogicalPlan::Window(w) => {
            // Filtered window results also depend on the arguments, partition
            // keys and sort keys of the corresponding window expression.
            let offset = w.input.schema().fields().len();
            let filtered = w.window_expr.iter().enumerate().filter_map(|(i, expr)| {
                (output_use(uses, offset + i) == ColumnUse::FullInput).then_some(expr)
            });
            &filtered_inputs(w.input.schema(), uses, filtered, ColumnUse::FullInput)
        }
        LogicalPlan::Unnest(unnest) if !uses.is_empty() => {
            // Several expanded fields can depend on the same input column.
            let mut inputs =
                vec![ColumnUse::DirectLookupOnly; unnest.input.schema().fields().len()];
            for (&i, &usage) in unnest.dependency_indices.iter().zip(uses) {
                inputs[i] = inputs[i].max(usage);
            }
            return plan.map_children(|child| rewrite_plan(child, &inputs));
        }
        LogicalPlan::Projection(p) if !matches!(p.input.as_ref(), LogicalPlan::TableScan(_)) => {
            &input_uses(&p.expr, p.input.schema(), uses)?
        }
        // DISTINCT groups by the projected columns, possibly in a different order.
        LogicalPlan::Aggregate(a)
            if a.aggr_expr.is_empty()
                && a.group_expr.iter().all(|e| matches!(e, Expr::Column(_))) =>
        {
            &input_uses(&a.group_expr, a.input.schema(), uses)?
        }
        LogicalPlan::Aggregate(a) => {
            let schema = a.input.schema();
            let inputs = vec![ColumnUse::DirectLookupOnly; schema.fields().len()];
            if !uses.contains(&ColumnUse::FullInput) {
                return plan.map_children(|child| rewrite_plan(child, &inputs));
            }
            // Trace only outputs used by joins or indirect filters. DataFusion
            // accounts for the hidden grouping id when aligning these expressions.
            let filtered = plan
                .columnized_output_exprs()?
                .into_iter()
                .zip(uses)
                .filter_map(|((expr, _), &usage)| (usage == ColumnUse::FullInput).then_some(expr));
            &filtered_inputs(schema, inputs, filtered, ColumnUse::FullInput)
        }
        LogicalPlan::Join(join) => {
            // Only regular joins output both inputs. Semi, anti and mark
            // joins expose a single side, optionally followed by a mark.
            let (left, right): (&[_], &[_]) = match join.join_type {
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => (uses, &[]),
                JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => (&[], uses),
                _ if uses.is_empty() => (uses, uses),
                _ => uses.split_at(join.left.schema().fields().len()),
            };
            // DataFusion can fold WHERE into a join filter or turn IN into
            // a semi join. Resolve each key against its own input schema.
            let left = filtered_inputs(
                join.left.schema(),
                left,
                join.on.iter().map(|(l, _)| l).chain(join.filter.iter()),
                ColumnUse::FullInput,
            );
            let right = filtered_inputs(
                join.right.schema(),
                right,
                join.on.iter().map(|(_, r)| r).chain(join.filter.iter()),
                ColumnUse::FullInput,
            );
            let mut sides = [left.as_slice(), right.as_slice()].into_iter();
            return plan
                .map_children(|child| rewrite_plan(child, sides.next().unwrap_or_default()));
        }
        // Hidden sort keys are absent from the projection above the sort.
        LogicalPlan::Sort(_)
        | LogicalPlan::Distinct(Distinct::All(_))
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::Union(_) => uses,
        _ => &[],
    };
    plan.map_children(|child| rewrite_plan(child, inputs))
}

// Intermediate projections can forward source columns and compute private
// filter inputs. Don't follow computed values with other consumers. Compare
// names on this single scan because a table alias can change the qualifier.
fn filter_only_columns<'a>(predicate: &'a Expr, projection: &Projection) -> HashSet<&'a str> {
    let mut names: HashSet<_> = predicate
        .column_refs()
        .into_iter()
        .map(|c| c.name.as_str())
        .collect();
    let mut projected = HashSet::new();
    for expr in &projection.expr {
        expr.add_column_refs(&mut projected);
    }
    for column in projected {
        names.remove(column.name.as_str());
    }
    names
}

fn rewrite_projection(projection: &Projection, uses: &[ColumnUse]) -> Result<Option<LogicalPlan>> {
    // Without leaf expression pushdown the filter can be *below* the
    // projection, which may even be empty for COUNT(*).
    let mut input = projection.input.as_ref();
    let mut path = Vec::new();
    let mut filters = Vec::new();
    let scan = loop {
        if let LogicalPlan::TableScan(scan) = input {
            break scan;
        }
        let next = match input {
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Limit(limit) => &limit.input,
            LogicalPlan::Filter(filter) => {
                filters.push((&filter.predicate, filter_use(&filter.input)));
                &filter.input
            }
            // DataFusion may drop filter inputs before applying a table alias.
            // Bare columns keep their source names and are accounted for above.
            LogicalPlan::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) => {
                &p.input
            }
            // Common subexpressions can share a projection with pass-through MAPs.
            LogicalPlan::Projection(p) if matches!(p.input.as_ref(), LogicalPlan::TableScan(_)) => {
                let [(predicate, ColumnUse::Scalar)] = filters.as_slice() else {
                    return Ok(None);
                };
                let filter_only = filter_only_columns(predicate, projection);
                for (i, expr) in p.expr.iter().enumerate() {
                    if matches!(expr, Expr::Column(_)) {
                        continue;
                    }
                    if !filter_only.contains(p.schema.field(i).name().as_str()) {
                        return Ok(None);
                    }
                    filters.push((expr, ColumnUse::Scalar));
                }
                &p.input
            }
            _ => return Ok(None),
        };
        path.push(input);
        input = next;
    };
    let outputs = projection
        .expr
        .iter()
        .enumerate()
        .map(|(i, e)| (e, output_use(uses, i)));

    // A single scan has unique source names. Any other use of the column
    // requires its MAP type, regardless of the order of the SELECT items.
    let mut candidates = HashMap::<_, BTreeSet<_>>::new();
    let mut required = HashSet::new();
    for (expr, usage) in outputs.chain(filters) {
        if usage == ColumnUse::FullInput {
            expr.add_column_refs(&mut required);
            continue;
        }
        expr.apply(|e| {
            if let Some((name, key)) = literal_lookup(e) {
                candidates.entry(name).or_default().insert(key);
                // Skip the lookup's MAP argument, but visit sibling expressions.
                return Ok(TreeNodeRecursion::Jump);
            }
            if usage == ColumnUse::DirectLookupOnly && !matches!(e, Expr::Alias(_)) {
                e.add_column_refs(&mut required);
                return Ok(TreeNodeRecursion::Jump);
            }
            if let Expr::Column(column) = e {
                required.insert(column);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    if candidates.is_empty() {
        return Ok(None);
    }

    let Ok(source) = source_as_provider(&scan.source) else {
        return Ok(None);
    };
    let Some(provider) = source.downcast_ref::<PaimonTableProvider>() else {
        return Ok(None);
    };
    if provider.selected_read_fields.is_some() {
        return Ok(None);
    }
    for filter in &scan.filters {
        filter.add_column_refs(&mut required);
    }
    for column in required {
        candidates.remove(column.name.as_str());
    }
    let Some(fields) = selected_read_fields(&provider.table, candidates)? else {
        return Ok(None);
    };
    let derived = PaimonTableProvider {
        schema: datafusion_arrow_schema(&fields, provider.schema_force_view_types)?,
        selected_read_fields: Some(fields),
        ..provider.clone()
    };
    let scan = TableScanBuilder::new(
        scan.table_name.clone(),
        provider_as_source(Arc::new(derived)),
    )
    .with_projection(scan.projection.clone())
    .with_filters(scan.filters.clone())
    .with_fetch(scan.fetch)
    .with_statistics_requests(scan.statistics_requests.clone())
    .build()?;

    // The built-in get_field also looks up a Struct child by its exact name.
    // Reuse the original expressions, including their aliases and ordering.
    let mut input = LogicalPlan::TableScan(scan);
    for node in path.into_iter().rev() {
        input = node.with_new_exprs(node.expressions(), vec![input])?;
    }
    let rewritten = Projection::try_new(projection.expr.clone(), Arc::new(input))?;
    Ok((rewritten.schema == projection.schema).then_some(LogicalPlan::Projection(rewritten)))
}

fn selected_read_fields(
    table: &Table,
    mut candidates: HashMap<&str, BTreeSet<&str>>,
) -> Result<Option<Vec<DataField>>> {
    let schema = table.schema();
    let options = schema.options();
    if candidates.is_empty()
        || schema.core_options().query_auth_enabled()
        || options.contains_key("fields.default-aggregate-function")
    {
        return Ok(None);
    }

    let mut fields = None;
    for (index, field) in schema.fields().iter().enumerate() {
        let name = field.name();
        let Some(keys) = candidates.remove(name) else {
            continue;
        };
        let DataType::Map(map) = field.data_type() else {
            continue;
        };
        if matches!(map.key_type(), DataType::VarChar(_))
            && !map.key_type().is_nullable()
            && options
                .get(&format!("fields.{name}.map.storage-layout"))
                .is_some_and(|layout| layout.eq_ignore_ascii_case("shared-shredding"))
            && !options.contains_key(&format!("fields.{name}.aggregate-function"))
        {
            let keys = keys.into_iter().map(str::to_owned).collect::<Vec<_>>();
            let fields = fields.get_or_insert_with(|| datafusion_read_fields(table));
            fields[index] = map_selected_keys_field(field, &keys).map_err(to_datafusion_error)?;
        }
    }
    Ok(fields)
}

fn literal_lookup(expr: &Expr) -> Option<(&str, &str)> {
    let Expr::ScalarFunction(call) = expr else {
        return None;
    };
    let [Expr::Column(column), Expr::Literal(value, _)] = call.args.as_slice() else {
        return None;
    };
    let key = value.try_as_str()??;
    (call.func.inner().is::<GetFieldFunc>()
        && !key.is_empty()
        && !key.contains(';')
        && !key.starts_with(MAP_SELECTED_KEYS_METADATA_KEY))
    .then_some((&column.name, key))
}
