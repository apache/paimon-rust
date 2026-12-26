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

use datafusion::common::tree_node::{Transformed, TreeNodeRecursion, TreeNodeRewriter};
use datafusion::common::Result;
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::logical_expr::{Expr, LogicalPlan, Projection, TableScanBuilder};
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
            Ok(match node {
                LogicalPlan::Projection(p)
                    if p.expr.iter().any(|e| literal_lookup(e).is_some()) =>
                {
                    TreeNodeRecursion::Stop
                }
                _ => TreeNodeRecursion::Continue,
            })
        })?;
        if found == TreeNodeRecursion::Stop {
            plan.rewrite_with_subqueries(&mut MapKeyRewriter::default())
        } else {
            Ok(Transformed::no(plan))
        }
    }
}

/// DataFusion may extract get_field from a predicate into a projection below
/// the filter. Track filtered output ordinals down each branch, including
/// through aliases and limits, then rewrite projections on the way back up.
#[derive(Default)]
struct MapKeyRewriter {
    filtered: Vec<HashSet<usize>>,
}

impl TreeNodeRewriter for MapKeyRewriter {
    type Node = LogicalPlan;

    fn f_down(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let filtered = self.filtered.last();
        let inputs = match &plan {
            LogicalPlan::Filter(filter) => {
                let mut inputs = filtered.cloned().unwrap_or_default();
                inputs.extend(
                    filter
                        .predicate
                        .column_refs()
                        .into_iter()
                        .filter_map(|c| filter.input.schema().maybe_index_of_column(c)),
                );
                inputs
            }
            LogicalPlan::Projection(p) => filtered
                .into_iter()
                .flatten()
                .filter_map(|&i| p.expr.get(i))
                .flat_map(Expr::column_refs)
                .filter_map(|c| p.input.schema().maybe_index_of_column(c))
                .collect(),
            LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Union(_) => filtered.cloned().unwrap_or_default(),
            _ => HashSet::new(),
        };
        self.filtered.push(inputs);
        Ok(Transformed::no(plan))
    }

    fn f_up(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let filtered = self.filtered.pop().unwrap_or_default();
        if let LogicalPlan::Projection(p) = &plan {
            if let Some(rewritten) = rewrite_projection(p, filtered)? {
                return Ok(Transformed::yes(rewritten));
            }
        }
        Ok(Transformed::no(plan))
    }
}

fn rewrite_projection(
    projection: &Projection,
    filtered: HashSet<usize>,
) -> Result<Option<LogicalPlan>> {
    // A single scan has unique source names. Any other use of the column
    // requires its MAP type, regardless of the order of the SELECT items.
    let mut candidates = HashMap::<_, BTreeSet<_>>::new();
    let mut required = HashSet::new();
    for expr in &projection.expr {
        if let Some((name, key)) = literal_lookup(expr) {
            candidates.entry(name).or_default().insert(key);
        } else {
            expr.add_column_refs(&mut required);
        }
    }
    for index in filtered {
        candidates.remove(projection.input.schema().field(index).name().as_str());
    }
    if candidates.is_empty() {
        return Ok(None);
    }

    // Without leaf expression pushdown the filter can also be *below*
    // the projection. Only cross nodes that preserve all source columns.
    let mut input = projection.input.as_ref();
    let mut path = Vec::new();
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

fn literal_lookup(mut expr: &Expr) -> Option<(&str, &str)> {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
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
