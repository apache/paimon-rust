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
        Expr as SqlExpr, Ident, Query, Select, SelectItem, SetExpr, Statement as SqlStatement,
        TableFactor, TableWithJoins, VisitMut, VisitorMut,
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
struct MergeInputs<'a> {
    keys: Option<&'a HashMap<String, String>>,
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
    query
        .body
        .as_select()
        .into_iter()
        .flat_map(|s| &s.projection)
        .filter_map(|item| match item {
            SelectItem::ExprWithAlias { alias, .. } if alias.value.contains('.') => {
                Some(normalized(alias))
            }
            _ => None,
        })
        .collect()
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

impl VisitorMut for MergeInputs<'_> {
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
        let name = match expr {
            SqlExpr::CompoundIdentifier(parts) if parts.len() == 2 => {
                let relation = normalized(&parts[0]);
                if self
                    .scopes
                    .iter()
                    .any(|scope| scope.names.contains(&relation))
                {
                    return ControlFlow::Continue(());
                }
                format!("{relation}.{}", parts[1].value)
            }
            SqlExpr::Identifier(id)
                if id.quote_style.is_some()
                    && !self
                        .scopes
                        .iter()
                        .any(|scope| scope.names.contains(&id.value)) =>
            {
                id.value.clone()
            }
            _ => return ControlFlow::Continue(()),
        };
        if name.starts_with("t.") || name.starts_with("s.") {
            let mut field = name;
            if let Some(keys) = self.keys {
                // Ray prunes by original input and retains only the target copy of join keys.
                self.columns.insert(field.clone());
                if let Some(target) = field.strip_prefix("s.").and_then(|s| keys.get(s)) {
                    field = format!("t.{target}");
                }
            }
            *expr = SqlExpr::Identifier(Ident::with_quote('"', field));
        }
        ControlFlow::Continue(())
    }
}

fn parse_condition(sql: &str, inputs: &mut MergeInputs<'_>) -> paimon::Result<SqlExpr> {
    let mut parser = Parser::new(&GenericDialect)
        .try_with_sql(sql)
        .map_err(invalid)?;
    let mut expression = parser.parse_expr().map_err(invalid)?;
    parser.expect_token(&Token::EOF).map_err(invalid)?;
    let _ = expression.visit(inputs);
    Ok(expression)
}

/// Bind Ray join keys and report dependencies before remapping.
pub fn bind_merge_condition(
    sql: &str,
    keys: &HashMap<String, String>,
) -> paimon::Result<(String, Vec<String>)> {
    let mut inputs = MergeInputs {
        keys: Some(keys),
        ..Default::default()
    };
    let expression = parse_condition(sql, &mut inputs)?;
    Ok((expression.to_string(), inputs.columns.into_iter().collect()))
}

/// Compile a SQL condition over `t.<column>` and `s.<column>` Arrow fields.
/// Target and source dependencies include correlated subquery references.
/// Core controls matching and action order; this adapter only evaluates SQL.
pub async fn compile_merge_condition(
    sql: String,
    schema: SchemaRef,
) -> paimon::Result<MergeCondition> {
    // Plan the parsed expression directly, without serializing SQL on the local path.
    let mut query = Parser::new(&GenericDialect)
        .try_with_sql("SELECT * FROM _merge_batch")
        .map_err(invalid)?
        .parse_query()
        .map_err(invalid)?;
    let SetExpr::Select(select) = query.body.as_mut() else {
        unreachable!()
    };
    select.selection = Some(parse_condition(&sql, &mut MergeInputs::default())?);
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
                            .is_some_and(|q| q.table() == "_merge_batch")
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
    fn bind_only_column_references() {
        let keys = std::collections::HashMap::from([("id".to_string(), "key".to_string())]);
        let (sql, columns) = super::bind_merge_condition(
            r#"s.id = "t.key" AND s."Text" = 's.id' /* t.absent */"#,
            &keys,
        )
        .unwrap();
        assert_eq!(columns, ["s.Text", "s.id", "t.key"]);
        assert_eq!(sql, r#""t.key" = "t.key" AND "s.Text" = 's.id'"#);
        assert!(super::bind_merge_condition("s.id > 0; SELECT 1", &keys).is_err());
    }

    #[tokio::test]
    async fn nested_join_order_by_and_quoted_local_columns_are_not_merge_keys() {
        let keys = HashMap::from([("id".into(), "key".into())]);
        let input = batch(&["t.key"], &[vec![Some(1), Some(2)]]);
        for sql in [
            "EXISTS (SELECT 1 FROM ((VALUES (1)) AS s(id) CROSS JOIN (VALUES (9)) AS x(k)) WHERE s.id = 2)",
            "2 = (SELECT s.id FROM (VALUES (2), (1)) AS s(id) ORDER BY s.id LIMIT 1)",
            r#"EXISTS (SELECT 1 FROM (VALUES (1)) AS x("s.id") WHERE "s.id" = 2)"#,
            r#"EXISTS (SELECT 1 FROM (SELECT 1 AS "s.id") AS x WHERE "s.id" = 2)"#,
            r#"EXISTS (WITH x("s.id") AS (VALUES (1)) SELECT 1 FROM x WHERE "s.id" = 2)"#,
        ] {
            let (bound, columns) = bind_merge_condition(sql, &keys).unwrap();
            assert!(columns.is_empty(), "{bound}");
            let condition = compile_merge_condition(bound, input.schema()).await.unwrap();
            assert!(condition.source_columns.is_empty(), "{sql}");
            assert!(condition.target_columns.is_empty(), "{sql}");
            let result = (condition.evaluate)(input.clone()).await.unwrap();
            assert_eq!(result.true_count(), 0, "{sql}");
        }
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
        let keys = HashMap::from([("id".into(), "key".into())]);
        let (_, columns) = bind_merge_condition(sql, &keys).unwrap();
        assert_eq!(columns, ["t.id"]);
        let (_, columns) = bind_merge_condition(
            "EXISTS (SELECT 1 FROM (VALUES (1)) AS x(s) WHERE s.id = 2)",
            &keys,
        )
        .unwrap();
        assert_eq!(columns, ["s.id"]);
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
