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

use datafusion::arrow::array::timezone::Tz;
use datafusion::common::{tree_node::TreeNode, DFSchema, DataFusionError, Result};
use datafusion::execution::SessionState;
use datafusion::functions::datetime::from_unixtime::FromUnixtimeFunc;
use datafusion::logical_expr::{simplify::SimplifyContext, Expr as LogicalExpr, Volatility};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::sql::planner::IdentNormalizer;
use datafusion::sql::sqlparser::ast::{
    visit_expressions, visit_expressions_mut, Array, DuplicateTreatment, Expr, Function,
    FunctionArg, FunctionArgExpr, FunctionArgumentClause, FunctionArguments, Ident, NullTreatment,
    ObjectName, Query, Select, SelectItem, SetExpr, Statement, Value, Visit, VisitMut, Visitor,
    VisitorMut,
};
use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
use std::ops::ControlFlow;
use std::sync::Arc;

use crate::compat_functions::{COSINE_SIMILARITY, COSINE_SIMILARITY_UDF};

pub(crate) fn is_aggregate(name: &str) -> bool {
    matches!(
        name,
        "count_if"
            | "any"
            | "any_value"
            | "first"
            | "approx_count_distinct"
            | "max_by"
            | "min_by"
            | "arg_max"
            | "listagg"
            | "group_concat"
    )
}
fn error(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(message.into())
}
fn expression(sql: &str) -> Result<Expr> {
    Parser::new(&GenericDialect {})
        .try_with_sql(sql)
        .and_then(|mut p| p.parse_expr())
        .map_err(|e| error(e.to_string()))
}
fn arguments(call: &Function) -> Result<Vec<Expr>> {
    if !matches!(call.parameters, FunctionArguments::None) || call.uses_odbc_syntax {
        return Err(error(
            "Compatibility aggregates require ordinary positional arguments",
        ));
    }
    let FunctionArguments::List(args) = &call.args else {
        return Err(error("Expected positional arguments"));
    };
    args.args
        .iter()
        .map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Ok(e.clone()),
            _ => Err(error("Expected positional expression arguments")),
        })
        .collect()
}

fn resolve_from_unixtime(call: &Function, state: &SessionState) -> Option<Expr> {
    let mut lowered = call.clone();
    let FunctionArguments::List(args) = &mut lowered.args else {
        return None;
    };
    let [_, FunctionArg::Unnamed(FunctionArgExpr::Expr(format))] = args.args.as_mut_slice() else {
        return None;
    };
    let mut value = &*format;
    while let Expr::Nested(inner) = value {
        value = inner;
    }
    if let Expr::Value(value) = value {
        if value
            .clone()
            .into_string()
            .is_some_and(|text| text.parse::<Tz>().is_ok())
        {
            return None;
        }
    } else if let Some(zone) = constant_time_zone(value, state) {
        // The native function needs the zone literal when inferring its timestamp type.
        *format = Expr::Value(Value::SingleQuotedString(zone).into());
        return Some(Expr::Function(lowered));
    }
    lowered.name = ObjectName::from(vec![Ident::new(
        crate::datetime_compat::FORMAT_UNIXTIME_FUNCTION,
    )]);
    Some(Expr::Function(lowered))
}

fn constant_time_zone(expr: &Expr, state: &SessionState) -> Option<String> {
    let schema = Arc::new(DFSchema::empty());
    let expr = state.create_logical_expr(&expr.to_string(), &schema).ok()?;
    let non_constant = expr
        .exists(|expr| {
            Ok(match expr {
                LogicalExpr::ScalarFunction(call) => {
                    call.func.signature().volatility != Volatility::Immutable
                }
                LogicalExpr::HigherOrderFunction(call) => {
                    call.func.signature().volatility != Volatility::Immutable
                }
                _ => false,
            })
        })
        .ok()?;
    if non_constant {
        return None;
    }
    let simplifier = ExprSimplifier::new(
        SimplifyContext::builder()
            .with_schema(Arc::clone(&schema))
            .with_config_options(state.config_options().clone())
            .build(),
    );
    let expr = simplifier.coerce(expr, &schema).ok()?;
    let LogicalExpr::Literal(value, _) = simplifier.simplify(expr).ok()? else {
        return None;
    };
    let zone = value.try_as_str().flatten()?;
    zone.parse::<Tz>().ok()?;
    Some(zone.to_string())
}

fn lower_timestampdiff_unit(call: &Function) -> Option<Expr> {
    let mut lowered = call.clone();
    let FunctionArguments::List(args) = &mut lowered.args else {
        return None;
    };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(unit)), _, _] = args.args.as_mut_slice() else {
        return None;
    };
    let Expr::Identifier(identifier) = unit else {
        return None;
    };
    if identifier.quote_style.is_some()
        || !crate::scalar_extra::is_timestampdiff_unit(&identifier.value)
    {
        return None;
    }
    *unit = Expr::Value(Value::SingleQuotedString(identifier.value.clone()).into());
    Some(Expr::Function(lowered))
}

fn set_args(call: &mut Function, args: Vec<Expr>) {
    if let FunctionArguments::List(list) = &mut call.args {
        list.args = args
            .into_iter()
            .map(|e| FunctionArg::Unnamed(FunctionArgExpr::Expr(e)))
            .collect();
    }
}

fn has_function_name(call: &Function, expected: &str) -> bool {
    let [name] = call.name.0.as_slice() else {
        return false;
    };
    name.as_ident().is_some_and(|name| {
        if name.quote_style.is_some() {
            name.value == expected
        } else {
            name.value.eq_ignore_ascii_case(expected)
        }
    })
}

fn projected_expr(item: &SelectItem) -> Option<(&Expr, Option<&Ident>)> {
    let (mut expr, alias) = match item {
        SelectItem::UnnamedExpr(expr) => (expr, None),
        SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
        _ => return None,
    };
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    Some((expr, alias))
}

fn projection_explode(item: &SelectItem) -> Option<(&Function, Option<&Ident>)> {
    let (expr, alias) = projected_expr(item)?;
    let Expr::Function(call) = expr else {
        return None;
    };
    has_function_name(call, "explode").then_some((call, alias))
}

fn generator_marker(mut call: Function) -> Expr {
    call.name = ObjectName::from(vec![Ident::new(
        crate::lateral_views::EXPLODE_ARRAY_FUNCTION,
    )]);
    Expr::Array(Array {
        elem: vec![Expr::Function(call)],
        named: false,
    })
}

fn has_generator_arguments(call: &Function, count: usize) -> bool {
    has_function_name(call, crate::lateral_views::EXPLODE_ARRAY_FUNCTION)
        && matches!(&call.args, FunctionArguments::List(args) if args.args.len() == count)
}

pub(crate) fn bind_native_unnests(statement: &mut Statement, native: &[&str]) -> Result<()> {
    if native.is_empty() {
        return Ok(());
    }
    let result = visit_expressions_mut(statement, |expr| {
        let Expr::Function(call) = expr else {
            return ControlFlow::Continue(());
        };
        let Some(&name) = native.iter().find(|name| has_function_name(call, name)) else {
            return ControlFlow::Continue(());
        };
        let FunctionArguments::List(args) = &call.args else {
            return ControlFlow::Break(error(format!("{name} requires exactly one argument")));
        };
        let [arg] = args.args.as_slice() else {
            return ControlFlow::Break(error(format!("{name} requires exactly one argument")));
        };
        let argument = match arg {
            FunctionArg::Unnamed(arg)
            | FunctionArg::Named { arg, .. }
            | FunctionArg::ExprNamed { arg, .. } => arg,
        };
        let FunctionArgExpr::Expr(argument) = argument else {
            return ControlFlow::Break(error(format!("{name} requires an expression")));
        };
        let mut bound = call.clone();
        set_args(
            &mut bound,
            vec![
                argument.clone(),
                Expr::Value(Value::Boolean(name == "unnest_outer").into()),
            ],
        );
        *expr = generator_marker(bound);
        ControlFlow::Continue(())
    });
    match result {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(()),
    }
}

pub(crate) fn has_projection_explode(statement: &Statement) -> bool {
    struct FindExplode;
    impl Visitor for FindExplode {
        type Break = ();
        fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
            if select
                .projection
                .iter()
                .any(|item| projection_explode(item).is_some())
            {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    }
    statement.visit(&mut FindExplode).is_break()
}

fn lower_explode_projection(select: &mut Select) -> Result<bool> {
    let mut generator = None;
    for (index, item) in select.projection.iter().enumerate() {
        let Some((call, alias)) = projection_explode(item) else {
            continue;
        };
        if generator.replace((index, call, alias)).is_some() {
            return Err(error(
                "SELECT supports one explode generator; use LATERAL VIEW to chain generators",
            ));
        }
    }
    let Some((index, call, alias)) = generator else {
        return Ok(false);
    };
    let FunctionArguments::List(args) = &call.args else {
        return Err(error("explode expects one array"));
    };
    if !matches!(
        args.args.as_slice(),
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(_))]
    ) || args.duplicate_treatment.is_some()
        || !args.clauses.is_empty()
        || call.filter.is_some()
        || call.over.is_some()
        || !call.within_group.is_empty()
        || call.null_treatment.is_some()
        || !matches!(call.parameters, FunctionArguments::None)
        || call.uses_odbc_syntax
    {
        return Err(error(
            "explode expects one positional array without function modifiers",
        ));
    }
    // The expression planner recognizes the marker in a singleton array literal.
    // The public UNNEST name can resolve to a user-defined function.
    select.projection[index] = SelectItem::ExprWithAlias {
        expr: generator_marker(call.clone()),
        alias: alias.cloned().unwrap_or_else(|| Ident::new("col")),
    };
    Ok(true)
}

fn validate_explode_projection(
    select: &Select,
    state: &SessionState,
    order_by_has_window: bool,
) -> Result<()> {
    let has_explode_marker = select.projection.iter().any(|item| {
        let Some((Expr::Array(array), _)) = projected_expr(item) else {
            return false;
        };
        matches!(
            array.elem.as_slice(),
            [Expr::Function(call)] if has_generator_arguments(call, 1)
        )
    });
    if !has_explode_marker {
        return Ok(());
    }
    let operations = SelectOperations::inspect(select, state);
    if operations.window || order_by_has_window {
        return Err(error(
            "explode in SELECT cannot share a query block with a window function; use LATERAL VIEW or expand in a subquery",
        ));
    }
    if operations.unnest {
        return Err(error(
            "explode in SELECT cannot share a query block with UNNEST; use LATERAL VIEW or expand in separate subqueries",
        ));
    }
    Ok(())
}

struct SelectOperations<'a> {
    state: &'a SessionState,
    nested_queries: usize,
    window: bool,
    unnest: bool,
}

impl<'a> SelectOperations<'a> {
    fn inspect(node: &impl Visit, state: &'a SessionState) -> Self {
        let mut operations = Self {
            state,
            nested_queries: 0,
            window: false,
            unnest: false,
        };
        let _ = node.visit(&mut operations);
        operations
    }
}

impl Visitor for SelectOperations<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.nested_queries += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.nested_queries -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if self.nested_queries == 0 {
            if let Expr::Function(call) = expr {
                self.window |= call.over.is_some();
                self.unnest |= has_generator_arguments(call, 2);
                if let [name] = call.name.0.as_slice() {
                    self.unnest |= name.as_ident().is_some_and(|name| {
                        let name = IdentNormalizer::default().normalize(name.clone());
                        matches!(name.as_str(), "unnest" | "unnest_outer")
                            && !self.state.scalar_functions().contains_key(&name)
                            && !self.state.higher_order_functions().contains_key(&name)
                    });
                }
            }
        }
        ControlFlow::Continue(())
    }
}

pub(crate) fn registered_function(state: &SessionState, name: &str) -> bool {
    state.scalar_functions().contains_key(name)
        || state.aggregate_functions().contains_key(name)
        || state.window_functions().contains_key(name)
        || state.higher_order_functions().contains_key(name)
}

#[derive(Clone, Copy)]
pub(crate) struct ArrayFallbacks {
    pub projection_explode: bool,
    pub cosine_similarity: bool,
    pub defer_generator_validation: bool,
}

fn lower_aggregate(call: &Function, name: &str, state: &SessionState) -> Result<Expr> {
    if name == "group_concat" {
        return lower_group_concat(call, state);
    }
    let args = arguments(call)?;
    let mut lowered = call.clone();
    if !call.within_group.is_empty() && name != "listagg" {
        return Err(error(format!("{name} does not accept WITHIN GROUP")));
    }
    let list = match &call.args {
        FunctionArguments::List(list) => list,
        _ => unreachable!(),
    };
    if list.clauses.iter().any(|clause| {
        !matches!(
            clause,
            FunctionArgumentClause::OrderBy(_) | FunctionArgumentClause::IgnoreOrRespectNulls(_)
        )
    }) {
        return Err(error(format!("Unsupported {name} argument modifier")));
    }
    let arity = match name {
        "first" | "any_value" | "approx_count_distinct" | "listagg" => 1..=2,
        "max_by" | "min_by" | "arg_max" => 2..=2,
        _ => 1..=1,
    };
    if !arity.contains(&args.len()) {
        return Err(error(format!(
            "{name} expects {} to {} arguments",
            arity.start(),
            arity.end()
        )));
    }
    match name {
        "count_if" => {
            lowered.name = ObjectName::from(vec![Ident::new("count")]);
            set_args(
                &mut lowered,
                vec![expression(&format!(
                    "CASE WHEN ({}) THEN 1 ELSE NULL END",
                    args[0]
                ))?],
            );
        }
        "any" => {
            lowered.name = ObjectName::from(vec![Ident::new("bool_or")]);
        }
        "first" | "any_value" => {
            lowered.name = ObjectName::from(vec![Ident::new("first_value")]);
            if let Some(flag) = args.get(1) {
                let Expr::Value(value) = flag else {
                    return Err(error(format!(
                        "{name} ignoreNulls must be a boolean literal"
                    )));
                };
                let Value::Boolean(ignore) = value.value else {
                    return Err(error(format!(
                        "{name} ignoreNulls must be a boolean literal"
                    )));
                };
                if lowered.null_treatment.is_some()
                    || list
                        .clauses
                        .iter()
                        .any(|c| matches!(c, FunctionArgumentClause::IgnoreOrRespectNulls(_)))
                {
                    return Err(error("Specify NULL handling only once"));
                }
                lowered.null_treatment = Some(if ignore {
                    NullTreatment::IgnoreNulls
                } else {
                    NullTreatment::RespectNulls
                });
            }
            set_args(&mut lowered, vec![args[0].clone()]);
        }
        "approx_count_distinct" => {
            if let Some(rsd) = args.get(1) {
                let Expr::Value(value) = rsd else {
                    return Err(error("relativeSD must be a numeric literal"));
                };
                let Value::Number(value, _) = &value.value else {
                    return Err(error("relativeSD must be a numeric literal"));
                };
                let rsd = value
                    .parse::<f64>()
                    .map_err(|_| error("Invalid relativeSD"))?;
                // Native HLL uses 2^14 registers, with relative standard error 1.04/sqrt(m).
                if !rsd.is_finite() || !(0.008125..=0.39).contains(&rsd) {
                    return Err(error(
                        "relativeSD must be between 0.008125 and 0.39 for the native HLL precision",
                    ));
                }
            }
            lowered.name = ObjectName::from(vec![Ident::new("approx_distinct")]);
            set_args(&mut lowered, vec![args[0].clone()]);
            return expression(&format!("CAST({} AS BIGINT)", Expr::Function(lowered)));
        }
        "max_by" | "min_by" | "arg_max" => {
            if call.over.is_some()
                || call.null_treatment.is_some()
                || !list.clauses.is_empty()
                || list.duplicate_treatment == Some(DuplicateTreatment::Distinct)
            {
                return Err(error(format!(
                    "{name} does not support OVER, DISTINCT or additional ordering/NULL modifiers"
                )));
            }
            lowered.name = ObjectName::from(vec![Ident::new(format!("__paimon_{name}"))]);
        }
        "listagg" => {
            lowered.name = ObjectName::from(vec![Ident::new("string_agg")]);
            if args.len() == 1 {
                set_args(&mut lowered, vec![args[0].clone(), expression("''")?]);
            }
            if !lowered.within_group.is_empty() {
                if list
                    .clauses
                    .iter()
                    .any(|c| matches!(c, FunctionArgumentClause::OrderBy(_)))
                {
                    return Err(error("Specify LISTAGG ordering only once"));
                }
                let mut order = std::mem::take(&mut lowered.within_group);
                // Ordered-set literals are values, not SELECT-list positions.
                for key in &mut order {
                    key.expr = Expr::Nested(Box::new(key.expr.clone()));
                }
                if let FunctionArguments::List(list) = &mut lowered.args {
                    list.clauses.push(FunctionArgumentClause::OrderBy(order));
                }
            }
        }
        _ => unreachable!(),
    }
    Ok(Expr::Function(lowered))
}

fn contains_volatile_function(expr: &Expr, state: &SessionState) -> bool {
    matches!(
        visit_expressions(expr, |expr| {
            if let Expr::Function(call) = expr {
                let name = if call.name.0.len() == 1 {
                    let Some(ident) = call.name.0[0].as_ident() else {
                        return ControlFlow::Continue(());
                    };
                    if ident.quote_style.is_some() {
                        ident.value.clone()
                    } else {
                        ident.value.to_ascii_lowercase()
                    }
                } else {
                    call.name.to_string()
                };
                let volatile = state.scalar_functions().get(&name).is_some_and(|function| {
                    function.signature().volatility == Volatility::Volatile
                }) || state.higher_order_functions().get(&name).is_some_and(
                    |function| function.signature().volatility == Volatility::Volatile,
                ) || state.aggregate_functions().get(&name).is_some_and(
                    |function| function.signature().volatility == Volatility::Volatile,
                ) || state.window_functions().get(&name).is_some_and(|function| {
                    function.signature().volatility == Volatility::Volatile
                });
                if volatile {
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        }),
        ControlFlow::Break(())
    )
}

fn lower_group_concat(call: &Function, state: &SessionState) -> Result<Expr> {
    let args = arguments(call)?;
    if args.is_empty() || !call.within_group.is_empty() || call.null_treatment.is_some() {
        return Err(error(
            "GROUP_CONCAT requires expressions and does not accept WITHIN GROUP or NULL modifiers",
        ));
    }
    let mut aggregate = call.clone();
    aggregate.name = ObjectName::from(vec![Ident::new("array_agg")]);
    aggregate.null_treatment = Some(NullTreatment::IgnoreNulls);
    let FunctionArguments::List(list) = &mut aggregate.args else {
        unreachable!()
    };
    if args.len() > 1 && list.duplicate_treatment == Some(DuplicateTreatment::Distinct) {
        return Err(error("GROUP_CONCAT DISTINCT supports one expression"));
    }
    let mut separator = None;
    let mut clauses = Vec::new();
    for clause in &list.clauses {
        match clause {
            FunctionArgumentClause::Separator(value) => {
                if separator.is_some() || !matches!(value.value, Value::SingleQuotedString(_)) {
                    return Err(error("GROUP_CONCAT SEPARATOR must be one string literal"));
                }
                separator = Some(Expr::Value(value.clone()));
            }
            FunctionArgumentClause::OrderBy(ordering) => {
                let mut ordering = ordering.clone();
                for key in &mut ordering {
                    if let Expr::Value(value) = &key.expr {
                        if let Value::Number(number, _) = &value.value {
                            if number.chars().all(|ch| ch.is_ascii_digit()) {
                                let index = number
                                    .parse::<usize>()
                                    .ok()
                                    .and_then(|index| index.checked_sub(1))
                                    .filter(|index| *index < args.len())
                                    .ok_or_else(|| {
                                        error(format!(
                                        "GROUP_CONCAT ORDER BY position must be between 1 and {}",
                                        args.len()
                                    ))
                                    })?;
                                if contains_volatile_function(&args[index], state) {
                                    return Err(error("GROUP_CONCAT ORDER BY position cannot reference a volatile expression; compute the expression in a subquery first"));
                                }
                                key.expr = Expr::Nested(Box::new(args[index].clone()));
                            } else {
                                // DataFusion treats a bare numeric aggregate sort key
                                // as an input-column index. Non-integer literals here
                                // are ordinary constants, not argument positions.
                                key.expr = Expr::Nested(Box::new(key.expr.clone()));
                            }
                        }
                    }
                }
                clauses.push(FunctionArgumentClause::OrderBy(ordering));
            }
            _ => return Err(error("Unsupported GROUP_CONCAT argument modifier")),
        }
    }
    list.clauses = clauses;
    let value = if args.len() == 1 {
        args[0].clone()
    } else {
        // Evaluate every input once. A CASE-based NULL guard would evaluate
        // volatile arguments again when concatenating the non-NULL row.
        let strings = args
            .iter()
            .map(|arg| format!("CAST(({arg}) AS STRING)"))
            .collect::<Vec<_>>()
            .join(", ");
        expression(&format!("__paimon_group_concat_row({strings})"))?
    };
    set_args(&mut aggregate, vec![value]);
    let separator = separator.unwrap_or(expression("','")?);
    // Aggregate before converting to text so DISTINCT and numeric ORDER BY
    // retain their original types. Empty/all-NULL groups return NULL, but a
    // group containing an empty string still returns an empty string. Convert
    // elements with Arrow's STRING cast after aggregation so all argument
    // counts share the same formatting, including integral floating values.
    expression(&format!(
        "CASE WHEN cardinality({aggregate}) > 0 THEN array_to_string(arrow_cast({aggregate}, 'List(Utf8)'), {separator}) ELSE CAST(NULL AS STRING) END"
    ))
}

struct Rewriter<'a> {
    state: &'a SessionState,
    resolve_from_unixtime: bool,
    changed: bool,
    projections: Vec<Vec<(usize, Expr)>>,
    order_by_has_window: Vec<bool>,
    array_fallbacks: ArrayFallbacks,
}
impl VisitorMut for Rewriter<'_> {
    type Break = DataFusionError;
    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.order_by_has_window.push(
            !self.array_fallbacks.defer_generator_validation
                && matches!(query.body.as_ref(), SetExpr::Select(_))
                && query
                    .order_by
                    .as_ref()
                    .is_some_and(|order_by| SelectOperations::inspect(order_by, self.state).window),
        );
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.order_by_has_window.pop();
        ControlFlow::Continue(())
    }
    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        self.projections.push(
            select
                .projection
                .iter()
                .enumerate()
                .filter_map(|(i, item)| match item {
                    SelectItem::UnnamedExpr(expr) => Some((i, expr.clone())),
                    _ => None,
                })
                .collect(),
        );
        ControlFlow::Continue(())
    }
    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        if self.array_fallbacks.projection_explode && !registered_function(self.state, "explode") {
            match lower_explode_projection(select) {
                Ok(changed) => self.changed |= changed,
                Err(error) => return ControlFlow::Break(error),
            }
        }
        if !self.array_fallbacks.defer_generator_validation {
            let order_by_has_window = self.order_by_has_window.last().copied().unwrap_or(false);
            if let Err(error) = validate_explode_projection(select, self.state, order_by_has_window)
            {
                return ControlFlow::Break(error);
            }
        }
        for (index, original) in self.projections.pop().unwrap() {
            if let SelectItem::UnnamedExpr(current) = &select.projection[index] {
                if current != &original {
                    select.projection[index] = SelectItem::ExprWithAlias {
                        expr: current.clone(),
                        alias: Ident::with_quote('"', original.to_string()),
                    };
                }
            }
        }
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, node: &mut Expr) -> ControlFlow<Self::Break> {
        let replacement = (|| -> Result<Option<Expr>> {
            if let Expr::Function(call) = node {
                if call.name.0.len() == 1 {
                    if let Some(id) = call.name.0[0].as_ident() {
                        let name = if id.quote_style.is_some() {
                            id.value.clone()
                        } else {
                            id.value.to_ascii_lowercase()
                        };
                        if is_aggregate(&name) && !registered_function(self.state, &name) {
                            return lower_aggregate(call, &name, self.state).map(Some);
                        }
                        let scalar = self.state.scalar_functions().get(&name);
                        if self.resolve_from_unixtime
                            && name == "from_unixtime"
                            && scalar
                                .is_some_and(|function| function.inner().is::<FromUnixtimeFunc>())
                        {
                            return Ok(resolve_from_unixtime(call, self.state));
                        }
                        if name == "timestampdiff"
                            && id.quote_style.is_none()
                            && scalar.is_some_and(|function| {
                                crate::scalar_extra::is_timestampdiff(function)
                            })
                        {
                            return Ok(lower_timestampdiff_unit(call));
                        }
                        if self.array_fallbacks.cosine_similarity
                            && name == COSINE_SIMILARITY
                            && self
                                .state
                                .scalar_functions()
                                .contains_key(COSINE_SIMILARITY_UDF)
                            && !registered_function(self.state, &name)
                        {
                            call.name = ObjectName::from(vec![Ident::new(COSINE_SIMILARITY_UDF)]);
                            self.changed = true;
                        }
                    }
                }
            }
            let (negated, any, input, pattern, escape, insensitive) = match node {
                Expr::Like {
                    negated,
                    any,
                    expr,
                    pattern,
                    escape_char: Some(escape),
                } => (*negated, *any, expr, pattern, escape, false),
                Expr::ILike {
                    negated,
                    any,
                    expr,
                    pattern,
                    escape_char: Some(escape),
                } => (*negated, *any, expr, pattern, escape, true),
                _ => return Ok(None),
            };
            let Value::SingleQuotedString(escape) = &escape.value else {
                return Err(error(
                    "LIKE ESCAPE must be a single-character string literal",
                ));
            };
            if escape.chars().count() != 1 {
                return Err(error("LIKE ESCAPE must contain exactly one character"));
            }
            if escape == "\\" {
                return Ok(None);
            }
            if any {
                return Err(error("LIKE ANY with a custom escape is not supported"));
            }
            let mut replacement =
                expression(&format!("__paimon_like(NULL,NULL,NULL,{insensitive})"))?;
            if let Expr::Function(call) = &mut replacement {
                set_args(
                    call,
                    vec![
                        (**input).clone(),
                        (**pattern).clone(),
                        expression(&format!("'{}'", escape.replace('\'', "''")))?,
                        expression(if insensitive { "TRUE" } else { "FALSE" })?,
                    ],
                );
            }
            if negated {
                replacement = expression(&format!("NOT ({replacement})"))?;
            }
            Ok(Some(replacement))
        })();
        match replacement {
            Ok(Some(replacement)) => {
                *node = replacement;
                self.changed = true;
                ControlFlow::Continue(())
            }
            Ok(None) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }
}
pub(crate) fn rewrite(statement: &mut Statement, state: &SessionState) -> Result<bool> {
    rewrite_with_array_fallbacks(
        statement,
        state,
        ArrayFallbacks {
            projection_explode: true,
            cosine_similarity: true,
            defer_generator_validation: false,
        },
        true,
    )
}

pub(crate) fn rewrite_with_array_fallbacks(
    statement: &mut Statement,
    state: &SessionState,
    array_fallbacks: ArrayFallbacks,
    resolve_from_unixtime: bool,
) -> Result<bool> {
    let mut rewriter = Rewriter {
        state,
        resolve_from_unixtime,
        changed: false,
        projections: Vec::new(),
        order_by_has_window: Vec::new(),
        array_fallbacks,
    };
    match VisitMut::visit(statement, &mut rewriter) {
        ControlFlow::Break(error) => Err(error),
        _ => Ok(rewriter.changed),
    }
}
