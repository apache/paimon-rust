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
    tokenizer::{Location, Span, Token},
};
use paimon::table::MergeCondition;
use std::collections::{BTreeMap, BTreeSet, HashMap};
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
    replacements: BTreeMap<Span, String>,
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
        let (mut field, span, consumed) = match expr {
            SqlExpr::CompoundIdentifier(parts) if parts.len() >= 2 && self.is_input(&parts[0]) => (
                format!("{}.{}", normalized(&parts[0]), parts[1].value),
                Span::new(parts[0].span.start, parts[1].span.end),
                2,
            ),
            SqlExpr::CompoundIdentifier(parts)
                if !parts.is_empty() && self.is_flat_input(&parts[0]) =>
            {
                (parts[0].value.clone(), parts[0].span, 1)
            }
            SqlExpr::Identifier(id) if self.is_flat_input(id) => (id.value.clone(), id.span, 1),
            _ => return ControlFlow::Continue(()),
        };
        if let Some(keys) = self.keys {
            self.columns.insert(field.clone());
            if let Some(target) = field.strip_prefix("s.").and_then(|s| keys.get(s)) {
                field = format!("t.{target}");
            }
            self.replacements.insert(span, field);
        } else {
            let id = Ident::with_quote('"', field);
            // Only the root is an Arrow column. DataFusion resolves the rest
            // against the struct type of that column.
            if let SqlExpr::CompoundIdentifier(parts) = expr {
                if parts.len() > consumed {
                    parts.splice(..consumed, [id]);
                    return ControlFlow::Continue(());
                }
            }
            *expr = SqlExpr::Identifier(id);
        }
        ControlFlow::Continue(())
    }
}

impl MergeInputs<'_> {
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

fn parse_condition(sql: &str, inputs: &mut MergeInputs<'_>) -> paimon::Result<SqlExpr> {
    let mut parser = Parser::new(&GenericDialect)
        .try_with_sql(sql)
        .map_err(invalid)?;
    let mut expression = parser.parse_expr().map_err(invalid)?;
    parser.expect_token(&Token::EOF).map_err(invalid)?;
    let _ = expression.visit(inputs);
    Ok(expression)
}

/// Column dependencies of one ordered MERGE clause. Functions are opaque to the
/// planner, so it never evaluates user code or materializes assignment values.
#[derive(Default)]
pub struct MergeClause {
    pub condition: Option<String>,
    pub delete: bool,
    pub outputs: Vec<String>,
    pub target_columns: Vec<String>,
    pub source_columns: Vec<String>,
    pub has_function: bool,
}

/// Projections for independent matched joins and the insert anti-join.
/// Column order follows the input schemas, except for first-assignment order
/// in the update output. Conditions use the field names after joining.
pub struct MergePlan {
    pub update_columns: Vec<String>,
    pub update_target: Vec<String>,
    pub update_source: Vec<String>,
    pub delete_target: Vec<String>,
    pub delete_source: Vec<String>,
    pub insert_source: Vec<String>,
    pub source_projection: Vec<String>,
    pub matched_conditions: Vec<Option<String>>,
    pub insert_conditions: Vec<Option<String>>,
    pub has_delete: bool,
}

#[derive(Clone, Default)]
struct Inputs {
    target: BTreeSet<String>,
    source: BTreeSet<String>,
}

impl Inputs {
    fn conditions(
        &mut self,
        clauses: &[MergeClause],
        keys: &HashMap<String, String>,
        target: &[String],
        source: &[String],
        matched: bool,
    ) -> paimon::Result<Vec<Option<String>>> {
        let mut conditions = Vec::with_capacity(clauses.len());
        for clause in clauses {
            let Some(sql) = &clause.condition else {
                conditions.push(None);
                continue;
            };
            let (sql, columns) = plan_condition(sql, keys)?;
            for column in columns {
                let (alias, name) = column.split_at(2);
                if alias == "t." && !matched {
                    return Err(invalid(format!("WhenNotMatched cannot reference {column}")));
                }
                let (fields, needed) = if alias == "t." {
                    (target, &mut self.target)
                } else {
                    (source, &mut self.source)
                };
                if !fields.iter().any(|field| field == name) && !needed.contains(name) {
                    return Err(invalid(format!("unknown column {column}")));
                }
                needed.insert(name.to_owned());
            }
            conditions.push(Some(sql));
        }
        Ok(conditions)
    }

    fn assignments(&mut self, clause: &MergeClause, target: &[String], source: &[String]) {
        self.target.extend(clause.target_columns.iter().cloned());
        self.source.extend(clause.source_columns.iter().cloned());
        if clause.has_function {
            self.target.extend(target.iter().cloned());
            self.source.extend(source.iter().cloned());
        }
    }

    fn target_projection(&self, columns: &[String], self_merge: bool) -> Vec<String> {
        std::iter::once("_ROW_ID".to_string())
            .chain(
                columns
                    .iter()
                    .filter(|name| {
                        name.as_str() != "_ROW_ID"
                            && (self.target.contains(*name)
                                || (self_merge && self.source.contains(*name)))
                    })
                    .cloned(),
            )
            .collect()
    }
}

impl MergePlan {
    /// Plan once before reading either input. A missing source denotes a
    /// self-merge on row ID, with one scan serving both SQL aliases.
    pub fn new(
        target: &[String],
        source: Option<&[String]>,
        on: &[(String, String)],
        matched: &[MergeClause],
        inserts: &[MergeClause],
        read_columns: &[String],
    ) -> paimon::Result<Self> {
        let self_merge = source.is_none();
        let source = source.unwrap_or(target);
        let keys = on.iter().map(|(t, s)| (s.clone(), t.clone())).collect();
        let mut update = Inputs {
            target: on.iter().map(|(t, _)| t.clone()).collect(),
            source: on.iter().map(|(_, s)| s.clone()).collect(),
        };
        let mut insert = Inputs {
            source: update.source.clone(),
            ..Default::default()
        };
        let matched_conditions = update.conditions(matched, &keys, target, source, true)?;
        let insert_conditions =
            insert.conditions(inserts, &HashMap::new(), target, source, false)?;
        // DELETE must check preceding UPDATE conditions, but never reads SET values.
        let delete = update.clone();
        let mut update_columns = Vec::new();
        let mut assigned = HashMap::new();
        let mut updates = 0;
        for clause in matched.iter().filter(|c| !c.delete) {
            updates += 1;
            for name in &clause.outputs {
                let count = assigned.entry(name).or_insert(0);
                if *count == 0 {
                    update_columns.push(name.clone());
                }
                *count += 1;
            }
            if self_merge && !read_columns.is_empty() {
                update.assignments(clause, read_columns, &[]);
            } else {
                update.assignments(clause, target, source);
            }
        }
        // Keep the original value when only some UPDATEs assign a column.
        for (name, count) in assigned {
            if count < updates {
                update.target.insert(name.clone());
            }
        }
        for clause in inserts {
            insert.assignments(clause, &[], source);
        }
        let project = |inputs: &Inputs| {
            source
                .iter()
                .filter(|name| inputs.source.contains(*name))
                .cloned()
                .collect()
        };
        let source_projection = source
            .iter()
            .filter(|name| update.source.contains(*name) || insert.source.contains(*name))
            .cloned()
            .collect();
        Ok(Self {
            update_columns,
            update_target: update.target_projection(target, self_merge),
            update_source: project(&update),
            delete_target: delete.target_projection(target, self_merge),
            delete_source: project(&delete),
            insert_source: project(&insert),
            source_projection,
            matched_conditions,
            insert_conditions,
            has_delete: matched.iter().any(|c| c.delete),
        })
    }
}

// Bind coalesced join keys after recording the original dependencies.
fn plan_condition(
    sql: &str,
    keys: &HashMap<String, String>,
) -> paimon::Result<(String, Vec<String>)> {
    let mut inputs = MergeInputs {
        keys: Some(keys),
        ..Default::default()
    };
    parse_condition(sql, &mut inputs)?;
    // Preserve original literals and comments. Token spans use character
    // positions, so translate them to byte offsets in a single forward pass.
    let mut chars = sql.chars();
    let mut cursor = Location::new(1, 1);
    let mut offset = |position: Location| -> paimon::Result<usize> {
        while cursor < position {
            match chars.next() {
                Some('\n') => cursor = Location::new(cursor.line + 1, 1),
                Some(_) => cursor.column += 1,
                None => return Err(invalid("Invalid identifier span")),
            }
        }
        Ok(sql.len() - chars.as_str().len())
    };
    let mut bound = String::with_capacity(sql.len());
    let mut previous = 0;
    for (span, field) in inputs.replacements {
        bound.push_str(&sql[previous..offset(span.start)?]);
        bound.push('"');
        bound.push_str(&field.replace('"', "\"\""));
        bound.push('"');
        previous = offset(span.end)?;
    }
    bound.push_str(&sql[previous..]);
    Ok((bound, inputs.columns.into_iter().collect()))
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
        let (sql, columns) = super::plan_condition(
            r#"s.id = "t.key" AND s."Text" = 's.id' /* t.absent */"#,
            &keys,
        )
        .unwrap();
        assert_eq!(columns, ["s.Text", "s.id", "t.key"]);
        assert_eq!(
            sql,
            r#""t.key" = "t.key" AND "s.Text" = 's.id' /* t.absent */"#
        );
        let escaped = "/* 城市 */\ns.\"a\"\"\"\"b\" = 'a\x27\x27\x27\x27b'";
        let (sql, columns) = plan_condition(escaped, &keys).unwrap();
        assert_eq!(columns, ["s.a\"\"b"]);
        assert_eq!(sql, escaped.replace("s.\"", "\"s."));
        assert!(super::plan_condition("s.id > 0; SELECT 1", &keys).is_err());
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
            let (bound, columns) = plan_condition(sql, &keys).unwrap();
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
        let (_, columns) = plan_condition(sql, &keys).unwrap();
        assert_eq!(columns, ["t.id"]);
        let (_, columns) = plan_condition(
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
