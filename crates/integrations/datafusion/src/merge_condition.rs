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

//! DataFusion conditions for the engine-independent core MERGE operation.

use datafusion::arrow::array::{BooleanArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::{
    ast::{
        AccessExpr, Expr as SqlExpr, Ident, Query, Select, SelectItem, SetExpr,
        Statement as SqlStatement, TableFactor, TableWithJoins, VisitMut, VisitorMut,
    },
    dialect::GenericDialect,
    parser::Parser,
    tokenizer::Token,
};
use paimon::table::MergeCondition;
use std::collections::{BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

fn invalid(error: impl std::fmt::Display) -> paimon::Error {
    paimon::Error::DataInvalid {
        message: format!("Invalid MERGE condition: {error}"),
        source: None,
    }
}

const ROW_INDEX: &str = "__merge_condition_row";

// Full SQL planning handles scalar/IN subqueries. Preserve row identity because
// their join rewrites may reorder the input. Core consumes a mask in input order.
async fn evaluate_query(statement: Statement, batch: RecordBatch) -> paimon::Result<BooleanArray> {
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new(ROW_INDEX, DataType::UInt64, false)));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(UInt64Array::from_iter_values(
        0..batch.num_rows() as u64,
    )));
    let input = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)?;
    let context = SessionContext::new();
    context
        .register_batch("_merge_batch", input)
        .map_err(invalid)?;
    let plan = context
        .state()
        .statement_to_plan(statement)
        .await
        .map_err(invalid)?;
    let output = context
        .execute_logical_plan(plan)
        .await
        .map_err(invalid)?
        .select_columns(&[ROW_INDEX])
        .map_err(invalid)?
        .collect()
        .await
        .map_err(invalid)?;
    let mut mask = vec![false; batch.num_rows()];
    for output in output {
        let indices = output
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| invalid("Missing condition row index"))?;
        for row in 0..output.num_rows() {
            let index = indices.value(row) as usize;
            if index >= mask.len() || mask[index] {
                return Err(invalid("Condition changed input row cardinality"));
            }
            mask[index] = true;
        }
    }
    Ok(BooleanArray::from(mask))
}

// Joined batches have flat field names. Only rewrite references to the
// two MERGE inputs, never local relations introduced by a nested SELECT.
#[derive(Default)]
struct MergeInputs {
    batch_alias: String,
    columns: BTreeSet<String>,
    scopes: Vec<Scope>,
}

// Only relation names and dotted column names can shadow a MERGE reference.
// For example, a column named s does not shadow the input relation s.
#[derive(Default)]
struct Scope {
    names: BTreeSet<String>,
    ctes: HashMap<String, Vec<String>>,
}

fn local_columns(
    query: &Query,
    alias: Option<&datafusion::sql::sqlparser::ast::TableAlias>,
) -> Vec<String> {
    if let Some(alias) = alias.filter(|a| !a.columns.is_empty()) {
        return alias
            .columns
            .iter()
            .map(|c| normalized(&c.name))
            .filter(|c| c.contains('.'))
            .collect();
    }
    // Set operations inherit their column names from the left input.
    let mut body = query.body.as_ref();
    loop {
        body = match body {
            SetExpr::SetOperation { left, .. } => left.as_ref(),
            SetExpr::Query(inner) => inner.body.as_ref(),
            _ => break,
        };
    }
    let Some(select) = body.as_select() else {
        return Vec::new();
    };
    let mut columns = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::ExprWithAlias { alias, .. } if alias.value.contains('.') => {
                columns.push(normalized(alias));
            }
            SelectItem::Wildcard(_) => {
                let mut scope = Scope::default();
                for from in &select.from {
                    collect_names(from, &mut scope);
                }
                columns.extend(scope.names.into_iter().filter(|name| name.contains('.')));
            }
            _ => {}
        }
    }
    columns
}

fn collect_names(from: &TableWithJoins, scope: &mut Scope) {
    for factor in std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)) {
        let alias = match factor {
            TableFactor::NestedJoin {
                table_with_joins,
                alias: None,
            } => {
                collect_names(table_with_joins, scope);
                continue;
            }
            TableFactor::Table { name, alias, .. } => {
                if let Some(id) = name.0.last().and_then(|part| part.as_ident()) {
                    let name = normalized(id);
                    if alias.is_none() {
                        scope.names.insert(name.clone());
                    }
                    if let Some(columns) = scope.ctes.get(&name) {
                        scope.names.extend(columns.iter().cloned());
                    }
                }
                alias
            }
            TableFactor::Derived { alias, .. }
            | TableFactor::TableFunction { alias, .. }
            | TableFactor::Function { alias, .. }
            | TableFactor::UNNEST { alias, .. }
            | TableFactor::NestedJoin { alias, .. }
            | TableFactor::Pivot { alias, .. }
            | TableFactor::Unpivot { alias, .. }
            | TableFactor::MatchRecognize { alias, .. } => alias,
            _ => continue,
        };
        if let Some(alias) = alias {
            scope.names.insert(normalized(&alias.name));
            scope.names.extend(
                alias
                    .columns
                    .iter()
                    .map(|c| normalized(&c.name))
                    .filter(|c| c.contains('.')),
            );
        }
        if let TableFactor::Derived { subquery, .. } = factor {
            scope.names.extend(local_columns(subquery, alias.as_ref()));
        }
    }
}

fn normalized(id: &Ident) -> String {
    if id.quote_style.is_some() {
        id.value.clone()
    } else {
        id.value.to_ascii_lowercase()
    }
}

impl VisitorMut for MergeInputs {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        let mut scope = Scope::default();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                scope.ctes.insert(
                    normalized(&cte.alias.name),
                    local_columns(&cte.query, Some(&cte.alias)),
                );
            }
        }
        self.scopes.push(scope);
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        // Each SELECT starts a new set of relations. ORDER BY is a sibling
        // of SELECT in the AST, so keep the names until we leave the query.
        if let Some(scope) = self.scopes.last_mut() {
            scope.names.clear();
            for from in &select.from {
                collect_names(from, scope);
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<()> {
        // With a subscript, sqlparser represents s.arr[1] as a root s and
        // two access nodes. Visit s.arr as a unit and leave the index intact.
        if let SqlExpr::CompoundFieldAccess { root, access_chain } = expr {
            if let (SqlExpr::Identifier(id), Some(AccessExpr::Dot(SqlExpr::Identifier(field)))) =
                (root.as_ref(), access_chain.first())
            {
                if self.is_input(id) {
                    **root = SqlExpr::CompoundIdentifier(vec![id.clone(), field.clone()]);
                    access_chain.remove(0);
                }
            }
            return ControlFlow::Continue(());
        }
        let (field, consumed) = match expr {
            SqlExpr::CompoundIdentifier(parts) if parts.len() >= 2 && self.is_input(&parts[0]) => {
                (format!("{}.{}", normalized(&parts[0]), parts[1].value), 2)
            }
            SqlExpr::CompoundIdentifier(parts)
                if !parts.is_empty() && self.is_flat_input(&parts[0]) =>
            {
                (parts[0].value.clone(), 1)
            }
            SqlExpr::Identifier(id) if self.is_flat_input(id) => (id.value.clone(), 1),
            _ => return ControlFlow::Continue(()),
        };
        self.columns.insert(field.clone());
        let id = Ident::with_quote('"', field);
        if let SqlExpr::CompoundIdentifier(parts) = expr {
            // Qualified outer references must remain qualified. Otherwise
            // a local column named "s.id" can capture a correlated s.id.
            if consumed == 2 && !self.scopes.is_empty() {
                parts.splice(..consumed, [Ident::new(&self.batch_alias), id]);
                return ControlFlow::Continue(());
            }
            if parts.len() > consumed {
                parts.splice(..consumed, [id]);
                return ControlFlow::Continue(());
            }
        }
        *expr = SqlExpr::Identifier(id);
        ControlFlow::Continue(())
    }
}

impl MergeInputs {
    fn is_input(&self, id: &Ident) -> bool {
        let relation = normalized(id);
        matches!(relation.as_str(), "s" | "t")
            && !self.scopes.iter().any(|s| s.names.contains(&relation))
    }

    fn is_flat_input(&self, id: &Ident) -> bool {
        id.quote_style.is_some()
            && (id.value.starts_with("s.") || id.value.starts_with("t."))
            && !self.scopes.iter().any(|s| s.names.contains(&id.value))
    }
}

fn parse_condition(sql: &str, inputs: &mut MergeInputs) -> paimon::Result<SqlExpr> {
    inputs.batch_alias = "_merge_batch".into();
    let lower = sql.to_ascii_lowercase();
    while lower.contains(&inputs.batch_alias) {
        inputs.batch_alias.push('_');
    }
    let mut parser = Parser::new(&GenericDialect)
        .try_with_sql(sql)
        .map_err(invalid)?;
    let mut expression = parser.parse_expr().map_err(invalid)?;
    parser.expect_token(&Token::EOF).map_err(invalid)?;
    let _ = expression.visit(inputs);
    Ok(expression)
}

/// The input columns and optional scan filter for a set of ordered MERGE actions.
/// Workers compile the original conditions against their joined Arrow schema.
#[derive(Default)]
pub struct MergePlan {
    pub target_columns: BTreeSet<String>,
    pub source_columns: BTreeSet<String>,
    pub scan_predicate: Option<paimon::spec::Predicate>,
}

impl MergePlan {
    /// Plan one set of conditions without evaluating any assignments. Only a
    /// row-ID self merge can apply an action condition to the input scan.
    pub fn new<'a>(
        conditions: impl IntoIterator<Item = Option<&'a str>>,
        self_merge_schema: Option<&Schema>,
    ) -> paimon::Result<Self> {
        let mut inputs = MergeInputs::default();
        let conditions: Vec<_> = conditions.into_iter().collect();
        // An unconditional action can match every file.
        let mut pushdown = self_merge_schema
            .filter(|_| !conditions.is_empty() && conditions.iter().all(Option::is_some))
            .and_then(SelfMergeFilter::new);
        for sql in conditions.into_iter().flatten() {
            let expr = parse_condition(sql, &mut inputs)?;
            if let Some(filter) = &mut pushdown {
                if filter.add(expr).is_none() {
                    pushdown = None;
                }
            }
        }
        let mut plan = Self::default();
        for column in inputs.columns {
            if let Some(field) = column.strip_prefix("t.") {
                plan.target_columns.insert(field.to_owned());
            } else if let Some(field) = column.strip_prefix("s.") {
                plan.source_columns.insert(field.to_owned());
            }
        }
        plan.scan_predicate = pushdown.map(|filter| paimon::spec::Predicate::or(filter.actions));
        Ok(plan)
    }
}

struct SelfMergeFilter {
    state: datafusion::execution::context::SessionState,
    schema: datafusion::common::DFSchema,
    fields: Vec<paimon::spec::DataField>,
    actions: Vec<paimon::spec::Predicate>,
}

impl SelfMergeFilter {
    fn new(schema: &Schema) -> Option<Self> {
        let fields = schema
            .fields
            .iter()
            .map(|f| f.as_ref().clone())
            .collect::<Vec<_>>();
        Some(Self {
            state: SessionContext::new().state(),
            schema: schema.clone().try_into().ok()?,
            fields: paimon::arrow::arrow_fields_to_paimon(&fields).ok()?,
            actions: Vec::new(),
        })
    }

    fn add(&mut self, mut expr: SqlExpr) -> Option<()> {
        use datafusion::sql::sqlparser::ast::ExprWithAlias;
        // Both aliases identify the same row. Only convert simple references,
        // and leave all subqueries to the joined-batch evaluator.
        struct SelfColumns;
        impl VisitorMut for SelfColumns {
            type Break = ();
            fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
                ControlFlow::Break(())
            }
            fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<()> {
                if let SqlExpr::Identifier(id) = expr {
                    let Some(name) = id
                        .value
                        .strip_prefix("s.")
                        .or_else(|| id.value.strip_prefix("t."))
                    else {
                        return ControlFlow::Break(());
                    };
                    *id = Ident::with_quote('"', name);
                }
                ControlFlow::Continue(())
            }
        }
        if expr.visit(&mut SelfColumns).is_break() {
            return None;
        }
        let expr = self
            .state
            .create_logical_expr_from_sql_expr(ExprWithAlias { expr, alias: None }, &self.schema)
            .ok()?;
        self.actions.push(self.translate(&expr)?);
        Some(())
    }

    fn translate(&self, expr: &Expr) -> Option<paimon::spec::Predicate> {
        use datafusion::logical_expr::Operator;
        use paimon::spec::Predicate;
        // Keep wide OR chains flat. Decline the entire filter if any action
        // requires a residual, including out-of-range integer comparisons.
        if let Expr::BinaryExpr(binary) = expr {
            if matches!(binary.op, Operator::And | Operator::Or) {
                let mut pending = vec![expr];
                let mut children = Vec::new();
                while let Some(child) = pending.pop() {
                    if let Expr::BinaryExpr(node) = child {
                        if node.op == binary.op {
                            pending.push(node.right.as_ref());
                            pending.push(node.left.as_ref());
                            continue;
                        }
                    }
                    children.push(self.translate(child)?);
                }
                return Some(if binary.op == Operator::And {
                    Predicate::and(children)
                } else {
                    Predicate::or(children)
                });
            }
        }
        let result =
            crate::filter_pushdown::analyze_filters(std::slice::from_ref(expr), &self.fields, true);
        if result.requires_residual {
            None
        } else {
            result.pushed_predicate
        }
    }
}

/// Compile a SQL condition over `t.<column>` and `s.<column>` Arrow fields.
/// Target and source dependencies include correlated subquery references.
/// Core controls matching and action order; this adapter only evaluates SQL.
pub async fn compile_merge_condition(
    sql: String,
    schema: SchemaRef,
) -> paimon::Result<MergeCondition> {
    // Plan the parsed expression directly, without serializing SQL on the local path.
    let mut inputs = MergeInputs::default();
    let condition = parse_condition(&sql, &mut inputs)?;
    let mut query = Parser::new(&GenericDialect)
        .try_with_sql(&format!(
            "SELECT * FROM _merge_batch AS {}",
            inputs.batch_alias
        ))
        .map_err(invalid)?
        .parse_query()
        .map_err(invalid)?;
    let SetExpr::Select(select) = query.body.as_mut() else {
        unreachable!()
    };
    select.selection = Some(condition);
    let statement = Statement::Statement(Box::new(SqlStatement::Query(query)));
    let context = SessionContext::new();
    context
        .register_batch("_merge_batch", RecordBatch::new_empty(schema))
        .map_err(invalid)?;
    let plan = context
        .state()
        .statement_to_plan(statement.clone())
        .await
        .map_err(invalid)?;
    let LogicalPlan::Projection(projection) = plan else {
        return Err(invalid("Expected a condition expression"));
    };
    let LogicalPlan::Filter(filter) = projection.input.as_ref() else {
        return Err(invalid("Expected a condition expression"));
    };
    let mut target_columns = BTreeSet::new();
    let mut source_columns = BTreeSet::new();
    // Start at the filter so SELECT * does not turn every field into a
    // dependency. Subquery outer references are not in Expr::column_refs().
    LogicalPlan::Filter(filter.clone())
        .apply_with_subqueries(|plan| {
            for expression in plan.expressions() {
                expression.apply(|expression| {
                    if let Expr::Column(column) | Expr::OuterReferenceColumn(_, column) = expression
                    {
                        if !column
                            .relation
                            .as_ref()
                            .is_some_and(|q| q.table() == inputs.batch_alias)
                        {
                            return Ok(TreeNodeRecursion::Continue);
                        }
                        if let Some(name) = column.name.strip_prefix("t.") {
                            target_columns.insert(name.to_string());
                        }
                        if let Some(name) = column.name.strip_prefix("s.") {
                            source_columns.insert(name.to_string());
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(invalid)?;
    // Ordinary expressions compile once. Subqueries need the complete planner;
    // validate that plan before matching, then execute against each action batch.
    let compiled = match context
        .state()
        .create_physical_expr(filter.predicate.clone(), filter.input.schema())
    {
        Ok(expression) => Some(expression),
        Err(_) => {
            let plan = context
                .state()
                .optimize(&LogicalPlan::Projection(projection))
                .map_err(invalid)?;
            context
                .state()
                .create_physical_plan(&plan)
                .await
                .map_err(invalid)?;
            None
        }
    };
    let statement = Arc::new(statement);
    let cached = Arc::new(Mutex::new(None::<(SchemaRef, Arc<dyn PhysicalExpr>)>));
    Ok(MergeCondition {
        target_columns: target_columns.into_iter().collect(),
        source_columns: source_columns.into_iter().collect(),
        evaluate: Arc::new(move |batch| {
            let compiled = compiled.clone();
            let cached = cached.clone();
            let statement = statement.clone();
            Box::pin(async move {
                let Some(compiled) = compiled else {
                    return evaluate_query((*statement).clone(), batch).await;
                };
                let mut cached = cached.lock().unwrap();
                if cached
                    .as_ref()
                    .is_none_or(|(schema, _)| schema != &batch.schema())
                {
                    let expression = datafusion::physical_expr::utils::reassign_expr_columns(
                        compiled,
                        batch.schema().as_ref(),
                    )
                    .map_err(invalid)?;
                    *cached = Some((batch.schema(), expression));
                }
                let value = cached
                    .as_ref()
                    .unwrap()
                    .1
                    .evaluate(&batch)
                    .map_err(invalid)?
                    .into_array(batch.num_rows())
                    .map_err(invalid)?;
                value
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .cloned()
                    .ok_or_else(|| invalid("Condition must be BOOLEAN"))
            })
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int32Array};

    fn batch(names: &[&str], values: &[Vec<Option<i32>>]) -> RecordBatch {
        RecordBatch::try_from_iter(names.iter().zip(values).map(|(name, values)| {
            (
                *name,
                Arc::new(Int32Array::from(values.clone())) as ArrayRef,
            )
        }))
        .unwrap()
    }

    #[test]
    fn plan_only_column_references() {
        let sql = r#"s.id = "t.key" AND s."Text" = 's.id' /* t.absent */"#;
        let plan = MergePlan::new([Some(sql)], None).unwrap();
        assert_eq!(
            plan.source_columns,
            BTreeSet::from(["Text".into(), "id".into()])
        );
        assert_eq!(plan.target_columns, BTreeSet::from(["key".into()]));
        let escaped = "/* 城市 */\ns.\"a\"\"\"\"b\" = 'a\x27\x27\x27\x27b'";
        let plan = MergePlan::new([Some(escaped)], None).unwrap();
        assert_eq!(plan.source_columns, BTreeSet::from(["a\"\"b".into()]));
        assert!(MergePlan::new([Some("s.id > 0; SELECT 1")], None).is_err());
    }

    #[tokio::test]
    async fn nested_join_order_by_and_quoted_local_columns_are_not_merge_keys() {
        let input = batch(&["t.key"], &[vec![Some(1), Some(2)]]);
        for sql in [
            "EXISTS (SELECT 1 FROM ((VALUES (1)) AS s(id) CROSS JOIN (VALUES (9)) AS x(k)) WHERE s.id = 2)",
            "2 = (SELECT s.id FROM (VALUES (2), (1)) AS s(id) ORDER BY s.id LIMIT 1)",
            r#"EXISTS (SELECT 1 FROM (VALUES (1)) AS x("s.id") WHERE "s.id" = 2)"#,
            r#"EXISTS (SELECT 1 FROM (SELECT 1 AS "s.id") AS x WHERE "s.id" = 2)"#,
            r#"EXISTS (WITH x("s.id") AS (VALUES (1)) SELECT 1 FROM x WHERE "s.id" = 2)"#,
        ] {
            let plan = MergePlan::new([Some(sql)], None).unwrap();
            assert!(plan.source_columns.is_empty() && plan.target_columns.is_empty(), "{sql}");
            let condition = compile_merge_condition(sql.into(), input.schema()).await.unwrap();
            assert!(condition.source_columns.is_empty(), "{sql}");
            assert!(condition.target_columns.is_empty(), "{sql}");
            let result = (condition.evaluate)(input.clone()).await.unwrap();
            assert_eq!(result.true_count(), 0, "{sql}");
        }
    }

    #[tokio::test]
    async fn correlated_reference_is_distinct_from_a_local_dotted_name() {
        let input = batch(&["s.id"], &[vec![Some(1), Some(2)]]);
        let sql = r#"EXISTS (SELECT 1 FROM (VALUES (99)) AS x("s.id") WHERE s.id = 99)"#;
        let condition = compile_merge_condition(sql.into(), input.schema())
            .await
            .unwrap();
        assert_eq!(condition.source_columns, ["id"]);
        assert_eq!((condition.evaluate)(input).await.unwrap().true_count(), 0);

        let sql = r#"EXISTS (SELECT 1 FROM (SELECT * FROM (VALUES (99)) AS x("s.absent")) AS y WHERE "s.absent" = 99)"#;
        let plan = MergePlan::new([Some(sql)], None).unwrap();
        assert!(plan.source_columns.is_empty());
    }

    #[tokio::test]
    async fn inner_alias_shadows_only_its_own_input() {
        let input = batch(
            &["s.id", "t.id"],
            &[vec![Some(2), Some(1)], vec![Some(1), Some(2)]],
        );
        let sql = "EXISTS (SELECT 1 FROM (VALUES (1)) AS s(id) WHERE s.id = t.id)";
        let condition = compile_merge_condition(sql.into(), input.schema())
            .await
            .unwrap();
        assert!(condition.source_columns.is_empty());
        assert_eq!(condition.target_columns, ["id"]);
        let result = (condition.evaluate)(input.project(&[1]).unwrap())
            .await
            .unwrap();
        assert_eq!(result.iter().collect::<Vec<_>>(), [Some(true), Some(false)]);
        let plan = MergePlan::new([Some(sql)], None).unwrap();
        assert_eq!(plan.target_columns, BTreeSet::from(["id".into()]));
        let sql = "EXISTS (SELECT 1 FROM (VALUES (1)) AS x(s) WHERE s.id = 2)";
        assert_eq!(
            MergePlan::new([Some(sql)], None).unwrap().source_columns,
            BTreeSet::from(["id".into()])
        );
    }

    // Runs on a current-thread runtime: condition evaluation must await its
    // plan rather than synchronously blocking on another Tokio runtime.
    #[tokio::test]
    async fn projected_and_reordered_conditions_preserve_nulls() {
        let input = batch(
            &["t.id", "t.value", "s.value"],
            &[
                vec![Some(1), Some(2)],
                vec![Some(10), Some(20)],
                vec![Some(11), None],
            ],
        );
        let condition = compile_merge_condition(
            "s.value > \"t.value\" /* t.missing */".into(),
            input.schema(),
        )
        .await
        .unwrap();
        let projected = input.project(&[2, 1]).unwrap();
        let result = (condition.evaluate)(projected).await.unwrap();
        assert_eq!(result.iter().collect::<Vec<_>>(), vec![Some(true), None]);
        assert_eq!(condition.source_columns, vec!["value"]);
    }

    #[tokio::test]
    async fn scalar_and_in_subqueries_preserve_input_order() {
        let input = batch(&["s.value"], &[vec![Some(3), None, Some(1), Some(2)]]);
        for sql in [
            "\"s.value\" > (SELECT 1)",
            "\"s.value\" IN (SELECT v FROM (VALUES (2), (3)) AS m(v))",
            "\"s.value\" > (SELECT MAX(v) FROM (VALUES (0), (1)) AS m(v))",
        ] {
            let condition = compile_merge_condition(sql.into(), input.schema())
                .await
                .unwrap();
            let result = (condition.evaluate)(input.clone()).await.unwrap();
            assert_eq!(
                result.iter().collect::<Vec<_>>(),
                vec![Some(true), Some(false), Some(false), Some(true)],
                "{sql}"
            );
        }
    }
    #[tokio::test]
    async fn self_conditions_collect_correlated_subquery_dependencies() {
        let input = batch(
            &["s.id", "t.value", "s.unused"],
            &[
                vec![Some(1), Some(2)],
                vec![Some(10), Some(20)],
                vec![Some(3), Some(4)],
            ],
        );
        let condition = compile_merge_condition(
            "EXISTS (SELECT 1 WHERE s.id = 1 AND t.value > 5)".into(),
            input.schema(),
        )
        .await
        .unwrap();
        assert_eq!(condition.source_columns, vec!["id"]);
        assert_eq!(condition.target_columns, vec!["value"]);
        let result = (condition.evaluate)(input.project(&[1, 0]).unwrap())
            .await
            .unwrap();
        assert_eq!(
            result.iter().collect::<Vec<_>>(),
            vec![Some(true), Some(false)]
        );
    }
}
