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

use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::Arc;

use datafusion::arrow::array::cast::AsArray;
use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{exec_err, Column, DataFusionError, Result, ScalarValue};
use datafusion::datasource::{source_as_provider, TableProvider};
use datafusion::logical_expr::utils::grouping_set_to_exprlist;
use datafusion::logical_expr::{
    ColumnarValue, Distinct, Expr, LogicalPlan, LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility, WriteOp,
};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use paimon::ftindex::{tokenizer_config, FullTextMatcher};
use paimon::spec::DataType as PaimonDataType;
use paimon::table::Table;

use crate::cow_target::CowTargetTable;
use crate::full_text_search::FullTextSearchTableProvider;
use crate::hybrid_search::HybridSearchTableProvider;
use crate::vector_search::{LateralVectorSearchTableProvider, VectorSearchTableProvider};
use crate::{to_datafusion_error, PaimonTableProvider};

const MATCHER_CACHE_SIZE: usize = 4;

/// Register MATCH_ANY and MATCH_ALL and bind Paimon column analyzer settings.
pub fn register_full_text_match(ctx: &SessionContext) {
    for all in [false, true] {
        ctx.register_udf(ScalarUDF::from(TextMatch {
            all,
            binding: None,
            signature: Signature::string(2, Volatility::Immutable),
        }));
    }
    ctx.add_analyzer_rule(Arc::new(BindTextMatch));
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct TextMatch {
    pub(crate) all: bool,
    binding: Option<TextMatchBinding>,
    signature: Signature,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TextMatchBinding {
    options: String,
    text_width: Option<usize>,
    query_width: Option<usize>,
}

impl TextMatch {
    pub(crate) fn pushdown_options(&self) -> Option<&str> {
        match &self.binding {
            // The index sees the stored value. Spark also leaves read-side CHAR
            // padding in the SQL expression instead of pushing a raw column leaf.
            Some(binding) if binding.text_width.is_some() || binding.query_width.is_some() => None,
            Some(binding) => Some(&binding.options),
            None => Some("{}"),
        }
    }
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
        let (options, text_width, query_width) =
            self.binding.as_ref().map_or(("{}", None, None), |binding| {
                (
                    binding.options.as_str(),
                    binding.text_width,
                    binding.query_width,
                )
            });
        let mut config = None;
        let mut compile = |query: &str| {
            if config.is_none() {
                config = Some(tokenizer_config(options).map_err(to_datafusion_error)?);
            }
            FullTextMatcher::new(config.as_ref().expect("tokenizer initialized"), query)
                .map_err(|error| DataFusionError::External(Box::new(error)))
        };
        if let ColumnarValue::Scalar(query) = query {
            let Some(Some(query)) = query.try_as_str() else {
                return exec_err!("{} requires string arguments", self.name());
            };
            let query = pad_char(query, query_width);
            if let ColumnarValue::Scalar(text) = text {
                let Some(Some(text)) = text.try_as_str() else {
                    return exec_err!("{} requires string arguments", self.name());
                };
                return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(
                    compile(&query)?.matches(&pad_char(text, text_width), self.all),
                ))));
            }
            let text = text
                .cast_to(&DataType::Utf8View, None)?
                .into_array(args.number_rows)?;
            if text.null_count() == text.len() {
                return Ok(null);
            }
            let mut matcher = compile(&query)?;
            let result: BooleanArray = text
                .as_string_view()
                .iter()
                .map(|value| {
                    value.map(|text| matcher.matches(&pad_char(text, text_width), self.all))
                })
                .collect();
            return Ok(ColumnarValue::Array(Arc::new(result)));
        }

        let text = text
            .cast_to(&DataType::Utf8View, None)?
            .into_array(args.number_rows)?;
        let query = query
            .cast_to(&DataType::Utf8View, None)?
            .into_array(args.number_rows)?;
        // Reuse analyzed terms for recurring queries, with the same small bound as
        // the Java matcher cache. Keep their strings and tokenizer state batch-local.
        let mut matchers =
            VecDeque::<(Cow<'_, str>, FullTextMatcher)>::with_capacity(MATCHER_CACHE_SIZE);
        let result = text
            .as_string_view()
            .iter()
            .zip(query.as_string_view().iter())
            .map(|(text, query)| {
                let (Some(text), Some(query)) = (text, query) else {
                    return Ok(None);
                };
                let query = pad_char(query, query_width);
                let index = match matchers.iter().position(|(cached, _)| cached == &query) {
                    Some(index) => index,
                    None => {
                        let matcher = compile(&query)?;
                        if matchers.len() == MATCHER_CACHE_SIZE {
                            matchers.pop_front();
                        }
                        matchers.push_back((query, matcher));
                        matchers.len() - 1
                    }
                };
                Ok(Some(
                    matchers[index]
                        .1
                        .matches(&pad_char(text, text_width), self.all),
                ))
            })
            .collect::<Result<BooleanArray>>()?;
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

fn pad_char(value: &str, width: Option<usize>) -> Cow<'_, str> {
    let spaces = width.map_or(0, |width| width.saturating_sub(value.chars().count()));
    if spaces == 0 {
        return Cow::Borrowed(value);
    }
    let mut padded = String::with_capacity(value.len() + spaces);
    padded.push_str(value);
    padded.extend(std::iter::repeat_n(' ', spaces));
    Cow::Owned(padded)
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
    let rewritten = match plan {
        LogicalPlan::Join(mut join) if is_lateral_subquery(&join.right) => {
            let left = bind_matches(Arc::unwrap_or_clone(join.left), outer_scopes)?;
            let mut scopes = outer_scopes.to_vec();
            scopes.push(vec![&left.data]);
            let right = bind_matches(Arc::unwrap_or_clone(join.right), &scopes)?;
            join.left = Arc::new(left.data);
            join.right = Arc::new(right.data);
            Transformed::new_transformed(
                LogicalPlan::Join(join),
                left.transformed || right.transformed,
            )
        }
        plan => plan.map_children(|child| bind_matches(child, outer_scopes))?,
    };
    rewritten.transform_data(|plan| {
        let current = plan.clone();
        // MERGE's clause expressions can reference the target, which is
        // stored separately from the source in LogicalPlan::inputs().
        let merge_target = match &current {
            LogicalPlan::Dml(dml) if matches!(dml.op, WriteOp::MergeInto(_)) => Some(
                LogicalPlanBuilder::scan(dml.table_name.clone(), Arc::clone(&dml.target), None)?
                    .build()?,
            ),
            _ => None,
        };
        let mut inputs = match &current {
            LogicalPlan::TableScan(_) => vec![&current],
            _ => current.inputs(),
        };
        inputs.extend(merge_target.iter());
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
                            .filter(|function| function.binding.is_none())
                        else {
                            return Ok(Transformed::no(Expr::ScalarFunction(call)));
                        };
                        let [text, query] = call.args.as_slice() else {
                            return Ok(Transformed::no(Expr::ScalarFunction(call)));
                        };
                        let text = input_column(text, &inputs, outer_scopes)?;
                        let query = input_column(query, &inputs, outer_scopes)?;
                        let mut bound = function.clone();
                        bound.binding = Some(TextMatchBinding {
                            options: text
                                .as_ref()
                                .map(ColumnSource::options)
                                .transpose()?
                                .unwrap_or_else(|| "{}".to_string()),
                            text_width: text.as_ref().and_then(ColumnSource::char_width),
                            query_width: query.as_ref().and_then(ColumnSource::char_width),
                        });
                        call.func = Arc::new(ScalarUDF::from(bound));
                        Ok(Transformed::yes(Expr::ScalarFunction(call)))
                    })
                })
            })
    })
}

fn is_lateral_subquery(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => is_lateral_subquery(&alias.input),
        LogicalPlan::Subquery(subquery) => !subquery.outer_ref_columns.is_empty(),
        _ => false,
    }
}

/// Ignore value-preserving casts between Arrow string representations.
pub(crate) fn strip_string_casts(expr: &Expr) -> &Expr {
    let (input, target) = match expr {
        Expr::Cast(cast) => (&cast.expr, cast.field.data_type()),
        Expr::TryCast(cast) => (&cast.expr, cast.field.data_type()),
        _ => return expr,
    };
    if matches!(
        target,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        strip_string_casts(input)
    } else {
        expr
    }
}

struct ColumnSource {
    provider: Arc<dyn TableProvider>,
    name: String,
}

impl ColumnSource {
    fn table(&self) -> &Table {
        source_table(self.provider.as_ref()).expect("source is a Paimon table")
    }

    fn options(&self) -> Result<String> {
        self.table()
            .schema()
            .core_options()
            .full_text_match_options(&self.name)
            .map_err(to_datafusion_error)
    }

    fn char_width(&self) -> Option<usize> {
        let field = self
            .table()
            .schema()
            .fields()
            .iter()
            .find(|field| field.name() == self.name)?;
        match field.data_type() {
            PaimonDataType::Char(ty) => Some(ty.length()),
            _ => None,
        }
    }
}

fn source_table(provider: &dyn TableProvider) -> Option<&Table> {
    provider
        .downcast_ref::<PaimonTableProvider>()
        .map(PaimonTableProvider::table)
        .or_else(|| {
            provider
                .downcast_ref::<CowTargetTable>()
                .map(CowTargetTable::table)
        })
        .or_else(|| {
            provider
                .downcast_ref::<FullTextSearchTableProvider>()
                .map(FullTextSearchTableProvider::table)
        })
        .or_else(|| {
            provider
                .downcast_ref::<HybridSearchTableProvider>()
                .map(HybridSearchTableProvider::table)
        })
        .or_else(|| {
            provider
                .downcast_ref::<VectorSearchTableProvider>()
                .map(VectorSearchTableProvider::table)
        })
        .or_else(|| {
            provider
                .downcast_ref::<LateralVectorSearchTableProvider>()
                .map(|provider| provider.inner().table())
        })
}

fn input_column(
    expr: &Expr,
    inputs: &[&LogicalPlan],
    outer_scopes: &[Vec<&LogicalPlan>],
) -> Result<Option<ColumnSource>> {
    let source = match strip_string_casts(expr) {
        Expr::Alias(alias) => return input_column(&alias.expr, inputs, outer_scopes),
        Expr::Column(column) => locate_column(inputs, column),
        Expr::OuterReferenceColumn(_, column) => outer_scopes
            .iter()
            .rev()
            .find_map(|scope| locate_column(scope, column)),
        _ => None,
    };
    match source {
        Some((input, index)) => output_column(input, index),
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

fn output_column(plan: &LogicalPlan, index: usize) -> Result<Option<ColumnSource>> {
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
                if source_table(provider.as_ref()).is_some() {
                    return Ok(Some(ColumnSource {
                        provider,
                        name: field.name().to_string(),
                    }));
                }
            }
            // A view can be represented by a scan until logical optimization.
            match scan.source.get_logical_plan() {
                Some(view) => {
                    output_column(&view, scan.projection.as_ref().map_or(index, |p| p[index]))
                }
                None => Ok(None),
            }
        }
        LogicalPlan::SubqueryAlias(alias) => output_column(&alias.input, index),
        LogicalPlan::Subquery(subquery) => output_column(&subquery.subquery, index),
        LogicalPlan::Projection(projection) => {
            input_column(&projection.expr[index], &[&projection.input], &[])
        }
        LogicalPlan::Aggregate(aggregate) => {
            match grouping_set_to_exprlist(&aggregate.group_expr)?.get(index) {
                Some(expr) => input_column(expr, &[&aggregate.input], &[]),
                None => Ok(None),
            }
        }
        LogicalPlan::Distinct(Distinct::On(distinct)) => {
            input_column(&distinct.select_expr[index], &[&distinct.input], &[])
        }
        LogicalPlan::Unnest(unnest) => {
            output_column(&unnest.input, unnest.dependency_indices[index])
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
                Some((input, index)) => output_column(input, index),
                None => Ok(None),
            }
        }
        // Union outputs and computed expressions use the default analyzer.
        _ => Ok(None),
    }
}
