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

use datafusion::arrow::array::cast::AsArray;
use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{exec_err, Column, DataFusionError, Result, ScalarValue};
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::{
    ColumnarValue, Distinct, Expr, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, Volatility,
};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use paimon::ftindex::{tokenizer_config, FullTextMatcher};

use crate::{to_datafusion_error, PaimonTableProvider};

/// Register MATCH_ANY and MATCH_ALL and bind Paimon column analyzer settings.
pub fn register_full_text_match(ctx: &SessionContext) {
    for all in [false, true] {
        ctx.register_udf(ScalarUDF::from(TextMatch {
            all,
            options: None,
            signature: Signature::string(2, Volatility::Immutable),
        }));
    }
    ctx.add_analyzer_rule(Arc::new(BindTextMatch));
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct TextMatch {
    pub(crate) all: bool,
    pub(crate) options: Option<String>,
    signature: Signature,
}

impl ScalarUDFImpl for TextMatch {
    fn name(&self) -> &str {
        if self.all {
            "match_all"
        } else {
            "match_any"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [text, query] = args.args.as_slice() else {
            return exec_err!("{} requires a text value and a query", self.name());
        };
        let null = ColumnarValue::Scalar(ScalarValue::Boolean(None));
        if [text, query]
            .iter()
            .any(|arg| matches!(arg, ColumnarValue::Scalar(value) if value.is_null()))
        {
            return Ok(null);
        }
        let config = tokenizer_config(self.options.as_deref().unwrap_or("{}"))
            .map_err(to_datafusion_error)?;
        let compile = |query| {
            FullTextMatcher::new(&config, query)
                .map_err(|error| DataFusionError::External(Box::new(error)))
        };
        if let ColumnarValue::Scalar(query) = query {
            let Some(Some(query)) = query.try_as_str() else {
                return exec_err!("{} requires string arguments", self.name());
            };
            let mut matcher = compile(query)?;
            if let ColumnarValue::Scalar(text) = text {
                let Some(Some(text)) = text.try_as_str() else {
                    return exec_err!("{} requires string arguments", self.name());
                };
                return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(
                    matcher.matches(text, self.all),
                ))));
            }
            let text = text
                .cast_to(&DataType::Utf8View, None)?
                .into_array(args.number_rows)?;
            let result: BooleanArray = text
                .as_string_view()
                .iter()
                .map(|value| value.map(|text| matcher.matches(text, self.all)))
                .collect();
            return Ok(ColumnarValue::Array(Arc::new(result)));
        }

        let text = text
            .cast_to(&DataType::Utf8View, None)?
            .into_array(args.number_rows)?;
        let query = query
            .cast_to(&DataType::Utf8View, None)?
            .into_array(args.number_rows)?;
        let result = text
            .as_string_view()
            .iter()
            .zip(query.as_string_view().iter())
            .map(|(text, query)| {
                text.zip(query)
                    .map(|(text, query)| Ok(compile(query)?.matches(text, self.all)))
                    .transpose()
            })
            .collect::<Result<BooleanArray>>()?;
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

#[derive(Debug)]
struct BindTextMatch;

impl AnalyzerRule for BindTextMatch {
    fn name(&self) -> &str {
        "bind_paimon_text_match"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let matching = plan.apply_with_subqueries(|node| {
            node.apply_expressions(|expr| {
                expr.apply(|expr| {
                    Ok(match expr {
                        Expr::ScalarFunction(call) if call.func.inner().is::<TextMatch>() => {
                            TreeNodeRecursion::Stop
                        }
                        _ => TreeNodeRecursion::Continue,
                    })
                })
            })
        })?;
        if matching == TreeNodeRecursion::Stop {
            Ok(bind_matches(plan, &[])?.data)
        } else {
            Ok(plan)
        }
    }
}

// Bind before optimizer rules can move expressions through projections or unions.
fn bind_matches(
    plan: LogicalPlan,
    outer_scopes: &[Vec<&LogicalPlan>],
) -> Result<Transformed<LogicalPlan>> {
    plan.map_children(|child| bind_matches(child, outer_scopes))?
        .transform_data(|plan| {
            let current = plan.clone();
            let inputs = match &current {
                LogicalPlan::TableScan(_) => vec![&current],
                _ => current.inputs(),
            };
            let mut scopes = outer_scopes.to_vec();
            scopes.push(inputs.clone());
            plan.map_subqueries(|query| bind_matches(query, &scopes))?
                .transform_data(|plan| {
                    plan.map_expressions(|expr| {
                        expr.transform_up(|expr| {
                            let Expr::ScalarFunction(mut call) = expr else {
                                return Ok(Transformed::no(expr));
                            };
                            let Some(function) = call
                                .func
                                .inner()
                                .downcast_ref::<TextMatch>()
                                .filter(|function| function.options.is_none())
                            else {
                                return Ok(Transformed::no(Expr::ScalarFunction(call)));
                            };
                            let [text, _] = call.args.as_slice() else {
                                return Ok(Transformed::no(Expr::ScalarFunction(call)));
                            };
                            let mut bound = function.clone();
                            bound.options = Some(
                                input_options(text, &inputs, outer_scopes)?
                                    .unwrap_or_else(|| "{}".to_string()),
                            );
                            call.func = Arc::new(ScalarUDF::from(bound));
                            Ok(Transformed::yes(Expr::ScalarFunction(call)))
                        })
                    })
                })
        })
}

/// Ignore value-preserving casts between Arrow string representations.
pub(crate) fn strip_string_casts(expr: &Expr) -> &Expr {
    match expr {
        Expr::Cast(cast)
            if matches!(
                cast.field.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) =>
        {
            strip_string_casts(&cast.expr)
        }
        _ => expr,
    }
}

fn input_options(
    expr: &Expr,
    inputs: &[&LogicalPlan],
    outer_scopes: &[Vec<&LogicalPlan>],
) -> Result<Option<String>> {
    let source = match strip_string_casts(expr) {
        Expr::Alias(alias) => return input_options(&alias.expr, inputs, outer_scopes),
        Expr::Column(column) => locate_column(inputs, column),
        Expr::OuterReferenceColumn(_, column) => outer_scopes
            .iter()
            .rev()
            .find_map(|scope| locate_column(scope, column)),
        _ => None,
    };
    match source {
        Some((input, index)) => output_options(input, index),
        None => Ok(None),
    }
}

fn locate_column<'a>(
    inputs: &[&'a LogicalPlan],
    column: &Column,
) -> Option<(&'a LogicalPlan, usize)> {
    let mut matches = inputs.iter().filter_map(|input| {
        input
            .schema()
            .maybe_index_of_column(column)
            .map(|index| (*input, index))
    });
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}

fn output_options(plan: &LogicalPlan, index: usize) -> Result<Option<String>> {
    let (qualifier, field) = plan.schema().qualified_field(index);
    if !matches!(
        field.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        return Ok(None);
    }
    match plan {
        LogicalPlan::TableScan(scan) => {
            if let Ok(provider) = source_as_provider(&scan.source) {
                if let Some(provider) = provider.downcast_ref::<PaimonTableProvider>() {
                    return provider
                        .table()
                        .schema()
                        .core_options()
                        .full_text_match_options(field.name())
                        .map(Some)
                        .map_err(to_datafusion_error);
                }
            }
            // A view can be represented by a scan until logical optimization.
            match scan.source.get_logical_plan() {
                Some(view) => {
                    output_options(&view, scan.projection.as_ref().map_or(index, |p| p[index]))
                }
                None => Ok(None),
            }
        }
        LogicalPlan::SubqueryAlias(alias) => output_options(&alias.input, index),
        LogicalPlan::Projection(projection) => {
            input_options(&projection.expr[index], &[&projection.input], &[])
        }
        LogicalPlan::Aggregate(aggregate) => match aggregate.group_expr.get(index) {
            Some(expr) => input_options(expr, &[&aggregate.input], &[]),
            None => Ok(None),
        },
        LogicalPlan::Distinct(Distinct::On(distinct)) => {
            input_options(&distinct.select_expr[index], &[&distinct.input], &[])
        }
        LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::Join(_)
        | LogicalPlan::Window(_)
        | LogicalPlan::Distinct(Distinct::All(_)) => {
            let column = Column::new(qualifier.cloned(), field.name());
            match locate_column(&plan.inputs(), &column) {
                Some((input, index)) => output_options(input, index),
                None => Ok(None),
            }
        }
        // Union outputs and computed expressions use the default analyzer.
        _ => Ok(None),
    }
}
