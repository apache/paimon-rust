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

//! Push static ROW field accesses into the read type of a single Paimon scan.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType as ArrowType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, JoinType, Result};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan, Projection, TableScanBuilder};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use paimon::spec::{
    is_variant_metadata_description, project_read_type, DataField, DataType, MergeEngine,
};

use super::{datafusion_arrow_schema, PaimonTableProvider};

#[derive(Debug)]
pub(crate) struct PushDownNestedProjection;

impl OptimizerRule for PushDownNestedProjection {
    fn name(&self) -> &str {
        "push_down_nested_projection"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // Avoid rebuilding plans or tracing filter dependencies for scalar scans.
        let found = plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                if scan
                    .projected_schema
                    .fields()
                    .iter()
                    .any(|field| matches!(field.data_type(), ArrowType::Struct(_)))
                {
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if found == TreeNodeRecursion::Stop {
            rewrite_plan(plan, &HashSet::new())
        } else {
            Ok(Transformed::no(plan))
        }
    }
}

// Leaf expression pushdown can put a predicate's get_field in a projection
// below the filter. Trace only the filtered output positions to each input.
// Subqueries have their own output schema and start a separate traversal.
fn rewrite_plan(plan: LogicalPlan, filtered: &HashSet<usize>) -> Result<Transformed<LogicalPlan>> {
    plan.map_subqueries(|subquery| rewrite_plan(subquery, &HashSet::new()))?
        .transform_data(|plan| rewrite_node(plan, filtered))
}

fn input_columns<'a>(
    input: &LogicalPlan,
    exprs: impl IntoIterator<Item = &'a Expr>,
) -> HashSet<usize> {
    exprs
        .into_iter()
        .flat_map(Expr::column_refs)
        .filter_map(|c| input.schema().maybe_index_of_column(c))
        .collect()
}

fn rewrite_node(plan: LogicalPlan, filtered: &HashSet<usize>) -> Result<Transformed<LogicalPlan>> {
    let inputs = match &plan {
        LogicalPlan::Projection(p) => {
            input_columns(&p.input, filtered.iter().filter_map(|&i| p.expr.get(i)))
        }
        LogicalPlan::Filter(f) => {
            let mut inputs = input_columns(&f.input, [&f.predicate]);
            inputs.extend(filtered);
            inputs
        }
        LogicalPlan::Window(w) => {
            // Pass-through columns precede the computed window expressions.
            let offset = w.input.schema().fields().len();
            let exprs = w
                .window_expr
                .iter()
                .enumerate()
                .filter_map(|(i, expr)| filtered.contains(&(offset + i)).then_some(expr));
            let mut inputs = input_columns(&w.input, exprs);
            inputs.extend(filtered.iter().copied().filter(|&i| i < offset));
            inputs
        }
        LogicalPlan::Aggregate(a) if !filtered.is_empty() => {
            // DataFusion accounts for grouping sets and the hidden grouping ID.
            let outputs = plan.columnized_output_exprs()?;
            input_columns(
                &a.input,
                filtered.iter().filter_map(|&i| outputs.get(i).map(|e| e.0)),
            )
        }
        LogicalPlan::Unnest(u) => filtered
            .iter()
            .filter_map(|&i| u.dependency_indices.get(i).copied())
            .collect(),
        LogicalPlan::Join(j) => {
            // Join predicates also depend on keys absent from the output (e.g. IN).
            let mut left =
                input_columns(&j.left, j.on.iter().map(|(l, _)| l).chain(j.filter.iter()));
            let mut right =
                input_columns(&j.right, j.on.iter().map(|(_, r)| r).chain(j.filter.iter()));
            // Semi, anti and mark joins expose only one side. A synthetic mark
            // after that side has no input position of its own.
            let left_width = j.left.schema().fields().len();
            let right_width = j.right.schema().fields().len();
            let (left_width, right_width) = match j.join_type {
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => (left_width, 0),
                JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => (0, right_width),
                _ => (left_width, right_width),
            };
            for &i in filtered {
                if i < left_width {
                    left.insert(i);
                } else if i < left_width + right_width {
                    right.insert(i - left_width);
                }
            }
            let mut sides = [left, right].into_iter();
            return plan
                .map_children(|child| rewrite_plan(child, &sides.next().unwrap_or_default()));
        }
        LogicalPlan::Distinct(Distinct::All(_))
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::Union(_) => return plan.map_children(|child| rewrite_plan(child, filtered)),
        _ => HashSet::new(),
    };
    plan.map_children(|child| rewrite_plan(child, &inputs))?
        .transform_data(|plan| {
            if let LogicalPlan::Projection(p) = &plan {
                if let Some(rewritten) = rewrite_projection(p, &inputs)? {
                    return Ok(Transformed::yes(rewritten));
                }
            }
            Ok(Transformed::no(plan))
        })
}

fn rewrite_projection(
    projection: &Projection,
    filtered: &HashSet<usize>,
) -> Result<Option<LogicalPlan>> {
    // Only cross nodes that preserve the columns of a single source.
    let mut input = projection.input.as_ref();
    let mut path = Vec::new();
    let mut required = HashSet::new();
    let scan = loop {
        if let LogicalPlan::TableScan(scan) = input {
            break scan;
        }
        path.push(input);
        input = match input {
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Limit(limit) => &limit.input,
            LogicalPlan::Filter(filter) => {
                filter.predicate.add_column_refs(&mut required);
                &filter.input
            }
            _ => return Ok(None),
        };
    };
    let Ok(source) = source_as_provider(&scan.source) else {
        return Ok(None);
    };
    let Some(provider) = source.downcast_ref::<PaimonTableProvider>() else {
        return Ok(None);
    };
    for filter in &scan.filters {
        filter.add_column_refs(&mut required);
    }
    let Some(fields) = projected_read_fields(provider, projection, filtered, required)? else {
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

    let mut input = LogicalPlan::TableScan(scan);
    for node in path.into_iter().rev() {
        input = node.with_new_exprs(node.expressions(), vec![input])?;
    }
    let rewritten = Projection::try_new(projection.expr.clone(), Arc::new(input))?;
    Ok((rewritten.schema == projection.schema).then_some(LogicalPlan::Projection(rewritten)))
}

fn projected_read_fields<'a>(
    provider: &PaimonTableProvider,
    projection: &'a Projection,
    filtered: &HashSet<usize>,
    mut required: HashSet<&'a Column>,
) -> Result<Option<Vec<DataField>>> {
    let schema = provider.table.schema();
    let options = schema.options();
    if schema.core_options().query_auth_enabled()
        || options.contains_key("fields.default-aggregate-function")
        || matches!(
            schema.core_options().merge_engine(),
            Ok(MergeEngine::Aggregation)
        )
    {
        return Ok(None);
    }

    let mut candidates = HashMap::<_, Vec<_>>::new();
    for expr in &projection.expr {
        expr.apply(|node| {
            match node {
                Expr::ScalarFunction(call) if call.func.inner().is::<GetFieldFunc>() => {
                    if let Some((column, names)) = field_path(node) {
                        candidates
                            .entry(column.name.as_str())
                            .or_default()
                            .push(names);
                    } else {
                        node.add_column_refs(&mut required);
                    }
                    // The base column of a lookup isn't a whole-column reference.
                    return Ok(TreeNodeRecursion::Jump);
                }
                Expr::Column(column) => {
                    required.insert(column);
                }
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    for column in required {
        candidates.remove(column.name.as_str());
    }
    for &index in filtered {
        candidates.remove(projection.input.schema().field(index).name().as_str());
    }
    // The KV reader adds absent ordering columns, but it cannot recover
    // children of a sequence ROW already present in the read type.
    for name in schema.core_options().sequence_fields() {
        candidates.remove(name);
    }
    for group in options
        .keys()
        .filter_map(|key| key.strip_prefix("fields.")?.strip_suffix(".sequence-group"))
    {
        for name in group.split(',').map(str::trim) {
            candidates.remove(name);
        }
    }
    if candidates.is_empty() {
        return Ok(None);
    }

    // A previous rule may have replaced a MAP with a synthetic ROW. Only
    // narrow original ROWs, retaining every other scan-local field as-is.
    let current = provider
        .selected_read_fields
        .as_deref()
        .unwrap_or(schema.fields());
    let mut fields = None;
    for (index, source) in schema.fields().iter().enumerate() {
        let name = source.name();
        let Some(paths) = candidates.get(name) else {
            continue;
        };
        let field = &current[index];
        if !matches!(source.data_type(), DataType::Row(_))
            || source.id() != field.id()
            || options.contains_key(&format!("fields.{name}.aggregate-function"))
            || schema.primary_keys().iter().any(|key| key == name)
        {
            continue;
        }
        if let Some(projected) = project_row(field, paths).filter(|row| row != field) {
            fields.get_or_insert_with(|| provider.read_fields())[index] = projected;
        }
    }
    Ok(fields)
}

/// DataFusion can flatten nested lookups into one variadic get_field call.
/// Keep name components separate, including dots and case-sensitive names.
fn field_path(mut expr: &Expr) -> Option<(&Column, Vec<&str>)> {
    let mut names = Vec::new();
    while let Expr::ScalarFunction(call) = expr {
        if !call.func.inner().is::<GetFieldFunc>() {
            return None;
        }
        let (base, keys) = call.args.split_first()?;
        for key in keys.iter().rev() {
            let Expr::Literal(value, _) = key else {
                return None;
            };
            names.push(value.try_as_str()??);
        }
        expr = base;
    }
    let Expr::Column(column) = expr else {
        return None;
    };
    names.reverse();
    Some((column, names))
}

fn project_row(field: &DataField, paths: &[Vec<&str>]) -> Option<DataField> {
    // Core preserves request order and lets a complete subtree dominate its
    // descendants. Resolve only ROW edges and order paths by schema position.
    let mut ordered = BTreeMap::new();
    for path in paths {
        let mut current = field;
        let mut positions = Vec::new();
        let mut names = vec![field.name().to_owned()];
        for &name in path {
            let DataType::Row(row) = current.data_type() else {
                return None;
            };
            let index = row.fields().iter().position(|f| f.name() == name)?;
            current = &row.fields()[index];
            // A ROW of children with this comment prefix is interpreted as
            // synthetic VARIANT extraction instructions instead of field IDs.
            if is_variant_metadata_description(current.description()) {
                return None;
            }
            positions.push(index);
            names.push(name.to_owned());
        }
        ordered.insert(positions, names);
    }
    let paths = ordered.into_values().collect::<Vec<_>>();
    project_read_type(std::slice::from_ref(field), &paths)
        .ok()?
        .pop()
}
