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

//! Data-evolution MERGE orchestration, independent of an expression engine.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::data_evolution_reader::{BlobViewCatalog, BlobViewResolver};
use super::table_merge_input::MergeInput;
use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch, UInt64Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::take::take;
use futures::{future::BoxFuture, TryStreamExt};

use super::data_evolution_writer::RowIdFileIndex;
use super::{CommitMessage, DataEvolutionWriter, Table, TableUpdateByRowId, UpdateAssignment};

const ROW_ID: &str = "_ROW_ID";
type ConditionFunction =
    dyn Fn(RecordBatch) -> BoxFuture<'static, crate::Result<BooleanArray>> + Send + Sync;

/// An engine-compiled condition. NULL evaluates to false when choosing a clause.
/// Dependencies control target projection, including source fields for self MERGE.
/// Evaluation is asynchronous so expression engines can execute subquery plans.
#[derive(Clone)]
pub struct MergeCondition {
    pub target_columns: Vec<String>,
    pub source_columns: Vec<String>,
    pub evaluate: Arc<ConditionFunction>,
}

/// SET/INSERT values. Column references are evaluated by core, without callbacks.
#[derive(Clone)]
pub enum MergeAssignment {
    SourceColumn(String),
    TargetColumn(String),
    /// Evaluate once across all selected rows of this clause.
    /// Matched rows follow target scan order; inserts follow source input order.
    Value(UpdateAssignment),
}

/// Ordered matched clauses, corresponding to WHEN MATCHED UPDATE/DELETE.
#[derive(Clone)]
pub struct WhenMatched {
    pub condition: Option<MergeCondition>,
    pub delete: bool,
    pub assignments: Vec<(String, MergeAssignment)>,
}

/// Ordered WHEN NOT MATCHED INSERT clauses.
#[derive(Clone)]
pub struct WhenNotMatched {
    pub condition: Option<MergeCondition>,
    pub assignments: Vec<(String, MergeAssignment)>,
}

/// Which MERGE outputs to materialize from already joined input.
/// Other actions still consume their rows, without evaluating their assignments.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MergeActionOutput {
    All,
    Updates,
    Deletes,
    Inserts,
}

/// Materialized MERGE actions, grouped by clause and then input batch order.
#[derive(Debug, Default)]
pub struct MergeActions {
    pub updates: Vec<RecordBatch>,
    pub deletes: Vec<i64>,
    pub inserts: Vec<RecordBatch>,
    pub update_columns: Vec<String>,
}

/// Apply ordered clauses to prejoined matched and unmatched Arrow batches.
/// Matched input has `_ROW_ID` and qualified `t.`/`s.` columns; unmatched input
/// has qualified `s.` columns. Assignment callbacks see the complete selection
/// of one clause, even when that selection spans several input batches.
/// Updates contain `_ROW_ID` and the union of assigned columns in clause order,
/// preserving target values for assignments omitted by a selected clause.
/// Inserts contain every schema field, with typed NULLs for omitted assignments.
pub async fn evaluate_merge_actions(
    schema: SchemaRef,
    matched_batches: Vec<RecordBatch>,
    unmatched_batches: Vec<RecordBatch>,
    matched: &[WhenMatched],
    not_matched: &[WhenNotMatched],
    output: MergeActionOutput,
) -> crate::Result<MergeActions> {
    evaluate_actions(
        schema,
        matched_batches,
        unmatched_batches,
        matched,
        not_matched,
        output,
        None,
    )
    .await
}

/// Keep references in the joined rows for direct assignments and for the
/// columns omitted by a clause. Only expression inputs need logical values.
struct MergeViewSide {
    resolver: BlobViewResolver,
    fields: HashSet<String>,
}

impl MergeViewSide {
    fn new(table: &Table) -> Option<Self> {
        let options = table.schema().core_options();
        let fields = options.blob_view_fields();
        if fields.is_empty() || !options.blob_view_resolve_enabled() {
            return None;
        }
        Some(Self {
            resolver: BlobViewResolver::new(
                BlobViewCatalog::for_table(table)?,
                options.blob_as_descriptor(),
                crate::arrow::format::blob::DEFAULT_BLOB_READ_PARALLELISM,
            ),
            fields,
        })
    }

    async fn values(
        &self,
        batch: RecordBatch,
        prefix: &str,
        columns: Option<&[String]>,
    ) -> crate::Result<RecordBatch> {
        let fields: HashSet<_> = self
            .fields
            .iter()
            .filter(|name| columns.is_none_or(|columns| columns.contains(name)))
            .map(|name| format!("{prefix}{name}"))
            .collect();
        if fields.is_empty() {
            return Ok(batch);
        }
        self.resolver.resolve_batch(batch, &fields, false).await
    }
}

struct MergeViews {
    target: MergeViewSide,
    source: Option<MergeViewSide>,
}

impl MergeViews {
    fn new(table: &Table, source: &MergeSource) -> Option<Self> {
        let target = MergeViewSide::new(table)?;
        let source = match source {
            MergeSource::Table { table, .. } => MergeViewSide::new(table),
            MergeSource::SelfTable => MergeViewSide::new(table),
            MergeSource::Batches(_) => None,
        };
        Some(Self { target, source })
    }

    async fn values(
        &self,
        batch: &RecordBatch,
        condition: Option<&MergeCondition>,
    ) -> crate::Result<RecordBatch> {
        let batch = self
            .target
            .values(
                batch.clone(),
                "t.",
                condition.map(|c| c.target_columns.as_slice()),
            )
            .await?;
        match &self.source {
            Some(source) => {
                source
                    .values(batch, "s.", condition.map(|c| c.source_columns.as_slice()))
                    .await
            }
            None => Ok(batch),
        }
    }
}

async fn evaluate_actions(
    schema: SchemaRef,
    matched_batches: Vec<RecordBatch>,
    unmatched_batches: Vec<RecordBatch>,
    matched: &[WhenMatched],
    not_matched: &[WhenNotMatched],
    output: MergeActionOutput,
    views: Option<&MergeViews>,
) -> crate::Result<MergeActions> {
    let materialize_updates = matches!(output, MergeActionOutput::All | MergeActionOutput::Updates);
    let materialize_deletes = matches!(output, MergeActionOutput::All | MergeActionOutput::Deletes);
    let materialize_inserts = matches!(output, MergeActionOutput::All | MergeActionOutput::Inserts);
    let mut actions = MergeActions::default();
    for clause in matched {
        if clause.delete && !clause.assignments.is_empty() {
            return Err(invalid("MERGE DELETE cannot have assignments"));
        }
        if materialize_updates {
            validate_assignments(&schema, &clause.assignments, false)?;
            for (name, _) in &clause.assignments {
                if !actions.update_columns.contains(name) {
                    actions.update_columns.push(name.clone());
                }
            }
        }
    }
    if materialize_inserts {
        for clause in not_matched {
            validate_assignments(&schema, &clause.assignments, true)?;
            if clause
                .condition
                .as_ref()
                .is_some_and(|condition| !condition.target_columns.is_empty())
            {
                return Err(invalid("WHEN NOT MATCHED cannot reference target columns"));
            }
        }
    }
    for conditions in [
        matched
            .iter()
            .map(|clause| &clause.condition)
            .collect::<Vec<_>>(),
        not_matched.iter().map(|clause| &clause.condition).collect(),
    ] {
        if conditions
            .iter()
            .take(conditions.len().saturating_sub(1))
            .any(|condition| condition.is_none())
        {
            return Err(invalid("Only the last MERGE clause may omit its condition"));
        }
    }
    if materialize_updates || materialize_deletes {
        let mut pending = matched_batches
            .into_iter()
            .filter(|batch| batch.num_rows() > 0)
            .collect::<Vec<_>>();
        for batch in &pending {
            let ids = batch
                .column_by_name(ROW_ID)
                .and_then(|array| array.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(|| {
                    invalid("Matched MERGE input must contain an Int64 _ROW_ID column")
                })?;
            if ids.null_count() != 0 {
                return Err(invalid("Matched MERGE _ROW_ID must not contain NULL"));
            }
        }
        for clause in matched {
            let mut remaining = Vec::new();
            let mut clause_rows = Vec::new();
            for batch in pending {
                let (selected, rest) = select_clause(batch, &clause.condition, views).await?;
                if rest.num_rows() > 0 {
                    remaining.push(rest);
                }
                if selected.num_rows() == 0 {
                    continue;
                }
                if clause.delete {
                    if materialize_deletes {
                        let ids = selected
                            .column_by_name(ROW_ID)
                            .unwrap()
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap();
                        actions.deletes.extend(ids.values().iter().copied());
                    }
                } else if materialize_updates && !actions.update_columns.is_empty() {
                    clause_rows.push(selected);
                }
            }
            // Assignment cursors and callbacks cover the complete clause selection,
            // independent of physical input and result chunk boundaries.
            if !clause_rows.is_empty() {
                actions.updates.extend(
                    assigned(
                        &clause_rows,
                        &clause.assignments,
                        &actions.update_columns,
                        schema.clone(),
                        false,
                        views,
                    )
                    .await?,
                );
            }
            pending = remaining;
        }
    }
    if materialize_inserts {
        let mut pending = unmatched_batches
            .into_iter()
            .filter(|batch| batch.num_rows() > 0)
            .map(with_insert_row_ids)
            .collect::<crate::Result<Vec<_>>>()?;
        let columns = schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        for clause in not_matched {
            let mut remaining = Vec::new();
            let mut clause_rows = Vec::new();
            for batch in pending {
                let (selected, rest) = select_clause(batch, &clause.condition, views).await?;
                if rest.num_rows() > 0 {
                    remaining.push(rest);
                }
                if selected.num_rows() > 0 {
                    clause_rows.push(selected);
                }
            }
            if !clause_rows.is_empty() {
                for batch in assigned(
                    &clause_rows,
                    &clause.assignments,
                    &columns,
                    schema.clone(),
                    true,
                    views,
                )
                .await?
                {
                    actions.inserts.push(
                        batch
                            .project(&(1..batch.num_columns()).collect::<Vec<_>>())
                            .map_err(|error| invalid(error.to_string()))?,
                    );
                }
            }
            pending = remaining;
        }
    }
    Ok(actions)
}

fn validate_assignments(
    schema: &SchemaRef,
    assignments: &[(String, MergeAssignment)],
    insert: bool,
) -> crate::Result<()> {
    let mut names = HashSet::new();
    for (name, value) in assignments {
        if name == ROW_ID || !names.insert(name) {
            return Err(invalid(format!(
                "Invalid or duplicate MERGE assignment {name}"
            )));
        }
        schema
            .field_with_name(name)
            .map_err(|error| invalid(error.to_string()))?;
        if insert && matches!(value, MergeAssignment::TargetColumn(_)) {
            return Err(invalid("WHEN NOT MATCHED cannot reference target columns"));
        }
    }
    Ok(())
}

fn with_insert_row_ids(batch: RecordBatch) -> crate::Result<RecordBatch> {
    if batch.column_by_name(ROW_ID).is_some() {
        return Ok(batch);
    }
    let mut fields = vec![Arc::new(Field::new(ROW_ID, DataType::Int64, false))];
    fields.extend(batch.schema().fields().iter().cloned());
    let mut columns =
        vec![Arc::new(Int64Array::from(vec![0; batch.num_rows()])) as arrow_array::ArrayRef];
    columns.extend(batch.columns().iter().cloned());
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|error| invalid(error.to_string()))
}

/// Materialized input, a Paimon source table, or the target joined on its row ID.
pub enum MergeSource {
    Batches(Vec<RecordBatch>),
    /// Read a Paimon table at an independently selected snapshot or timestamp window.
    Table {
        table: Arc<Table>,
        snapshot: Option<super::ReadSnapshot>,
        full_scan: bool,
    },
    SelfTable,
}

impl MergeSource {
    pub fn table(table: Arc<Table>) -> Self {
        Self::Table {
            table,
            snapshot: None,
            full_scan: false,
        }
    }
}

/// A row-ID join can reuse the target scan only for two unrestricted reads
/// of the same branch. A selected source must retain its own scan, even if
/// it currently resolves to the head.
#[cfg(feature = "internal-api")]
pub fn can_self_merge(target: &Table, source: &MergeSource, on: &[(String, String)]) -> bool {
    fn reads_head(table: &Table) -> bool {
        let options = table.schema().core_options();
        !table.is_time_traveled()
            && !options.has_time_travel_selector()
            && options.incremental_or_creation_time_option().is_none()
            && matches!(options.scan_bucket(), Ok(None))
            && table
                .schema()
                .options()
                .get("scan.mode")
                .is_none_or(|mode| {
                    matches!(
                        mode.to_ascii_lowercase().as_str(),
                        "default" | "latest-full" | "full"
                    )
                })
    }

    let MergeSource::Table {
        table,
        snapshot: None,
        ..
    } = source
    else {
        return false;
    };
    matches!(on, [(left, right)] if left == ROW_ID && right == ROW_ID)
        && target.branch() == table.branch()
        && super::internal::same_table_location(target.location(), table.location())
        && reads_head(target)
        && reads_head(table)
}

fn invalid(message: impl Into<String>) -> crate::Error {
    crate::Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

fn gather(batch: &RecordBatch, rows: &[usize]) -> crate::Result<RecordBatch> {
    let indices = UInt64Array::from(rows.iter().map(|&row| row as u64).collect::<Vec<_>>());
    let columns = batch
        .columns()
        .iter()
        .map(|array| {
            take(array.as_ref(), &indices, None).map_err(|error| invalid(error.to_string()))
        })
        .collect::<crate::Result<_>>()?;
    RecordBatch::try_new(batch.schema(), columns).map_err(|error| invalid(error.to_string()))
}

fn aliases(target: Option<&RecordBatch>, source: &RecordBatch) -> crate::Result<RecordBatch> {
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    if let Some(target) = target {
        fields.push(Arc::new(Field::new(ROW_ID, DataType::Int64, false)));
        columns.push(target.column_by_name(ROW_ID).unwrap().clone());
        for (field, column) in target.schema().fields().iter().zip(target.columns()) {
            fields.push(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_name(format!("t.{}", field.name())),
            ));
            columns.push(column.clone());
        }
    } else {
        fields.push(Arc::new(Field::new(ROW_ID, DataType::Int64, false)));
        columns.push(Arc::new(Int64Array::from(vec![0; source.num_rows()])));
    }
    for (field, column) in source.schema().fields().iter().zip(source.columns()) {
        fields.push(Arc::new(
            field
                .as_ref()
                .clone()
                .with_name(format!("s.{}", field.name())),
        ));
        columns.push(column.clone());
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|error| invalid(error.to_string()))
}

async fn select_clause(
    batch: RecordBatch,
    condition: &Option<MergeCondition>,
    views: Option<&MergeViews>,
) -> crate::Result<(RecordBatch, RecordBatch)> {
    let mask = match condition {
        Some(condition) => {
            let input = match views {
                Some(views) => views.values(&batch, Some(condition)).await?,
                None => batch.clone(),
            };
            Some((condition.evaluate)(input).await?)
        }
        None => None,
    };
    if mask
        .as_ref()
        .is_some_and(|mask| mask.len() != batch.num_rows())
    {
        return Err(invalid("MERGE condition length must match input row count"));
    }
    let mut selected = Vec::new();
    let mut remaining = Vec::new();
    for row in 0..batch.num_rows() {
        if mask
            .as_ref()
            .is_none_or(|mask| !mask.is_null(row) && mask.value(row))
        {
            selected.push(row);
        } else {
            remaining.push(row);
        }
    }
    Ok((gather(&batch, &selected)?, gather(&batch, &remaining)?))
}

fn column_assignment(
    batches: &[RecordBatch],
    prefix: &str,
    name: &str,
) -> crate::Result<UpdateAssignment> {
    Ok(UpdateAssignment::Array(
        batches
            .iter()
            .map(|batch| {
                batch
                    .column_by_name(&format!("{prefix}.{name}"))
                    .cloned()
                    .ok_or_else(|| invalid(format!("Missing MERGE {prefix} column {name}")))
            })
            .collect::<crate::Result<_>>()?,
    ))
}

async fn assigned(
    batches: &[RecordBatch],
    assignments: &[(String, MergeAssignment)],
    columns: &[String],
    schema: SchemaRef,
    insert: bool,
    views: Option<&MergeViews>,
) -> crate::Result<Vec<RecordBatch>> {
    let mut logical = Vec::new();
    if let Some(views) = views {
        let needs_values = assignments
            .iter()
            .any(|(name, assignment)| match assignment {
                MergeAssignment::Value(UpdateAssignment::Function(_)) => true,
                MergeAssignment::TargetColumn(column) => {
                    views.target.fields.contains(column) && !views.target.fields.contains(name)
                }
                MergeAssignment::SourceColumn(column) => {
                    views
                        .source
                        .as_ref()
                        .is_some_and(|s| s.fields.contains(column))
                        && !views.target.fields.contains(name)
                }
                _ => false,
            });
        if needs_values {
            for batch in batches {
                logical.push(views.values(batch, None).await?);
            }
        }
    }
    let inputs = if logical.is_empty() {
        batches
    } else {
        &logical
    };
    let mut values = Vec::new();
    for name in columns {
        let direct = if views.is_some_and(|v| v.target.fields.contains(name)) {
            batches
        } else {
            inputs
        };
        let value = assignments
            .iter()
            .find(|(column, _)| column == name)
            .map(|(_, value)| value);
        let assignment = match value {
            Some(MergeAssignment::Value(value)) => value.clone(),
            Some(MergeAssignment::SourceColumn(column)) => column_assignment(direct, "s", column)?,
            Some(MergeAssignment::TargetColumn(column)) => column_assignment(direct, "t", column)?,
            None if insert => UpdateAssignment::Scalar(arrow_array::new_null_array(
                schema.field_with_name(name).unwrap().data_type(),
                1,
            )),
            None => column_assignment(batches, "t", name)?,
        };
        values.push((name.clone(), assignment));
    }
    super::update_assignment::assigned_batches(inputs, values, schema)
}

pub(super) async fn merge_into(
    table: &super::SnapshotRead,
    commit_user: &str,
    source: MergeSource,
    on: Vec<(String, String)>,
    matched: Vec<WhenMatched>,
    not_matched: Vec<WhenNotMatched>,
    blob_uri_reader_factory: Option<Arc<dyn crate::io::UriReaderFactory>>,
) -> crate::Result<Vec<CommitMessage>> {
    if on.is_empty() || matched.is_empty() && not_matched.is_empty() {
        return Err(invalid("MERGE requires ON keys and at least one action"));
    }
    let schema = crate::arrow::build_target_arrow_schema(table.schema().fields())?;
    let mut update_columns = Vec::new();
    let mut projection: HashSet<String> = on.iter().map(|(target, _)| target.clone()).collect();
    projection.insert(ROW_ID.into());
    for clause in &matched {
        if clause.delete && !clause.assignments.is_empty() {
            return Err(invalid("MERGE DELETE cannot have assignments"));
        }
        for (name, value) in &clause.assignments {
            schema
                .field_with_name(name)
                .map_err(|error| invalid(error.to_string()))?;
            if table.schema().partition_keys().contains(name) {
                return Err(invalid("MERGE does not support updating partition columns"));
            }
            if !update_columns.contains(name) {
                update_columns.push(name.clone());
            }
            if let MergeAssignment::TargetColumn(name) = value {
                projection.insert(name.clone());
            }
            if matches!(value, MergeAssignment::Value(UpdateAssignment::Function(_))) {
                projection.extend(schema.fields().iter().map(|field| field.name().clone()));
            }
        }
        if let Some(condition) = &clause.condition {
            projection.extend(condition.target_columns.clone());
        }
    }
    projection.extend(update_columns.clone());
    for clause in &not_matched {
        if clause
            .condition
            .as_ref()
            .is_some_and(|condition| !condition.target_columns.is_empty())
            || clause
                .assignments
                .iter()
                .any(|(_, value)| matches!(value, MergeAssignment::TargetColumn(_)))
        {
            return Err(invalid("WHEN NOT MATCHED cannot reference target columns"));
        }
    }
    for conditions in [
        matched
            .iter()
            .map(|clause| &clause.condition)
            .collect::<Vec<_>>(),
        not_matched.iter().map(|clause| &clause.condition).collect(),
    ] {
        if conditions
            .iter()
            .take(conditions.len().saturating_sub(1))
            .any(|condition| condition.is_none())
        {
            return Err(invalid("Only the last MERGE clause may omit its condition"));
        }
    }
    let _ = DataEvolutionWriter::new(table, update_columns.clone())?;
    let scan_table = table.with_options(HashMap::from([
        ("scalar-index.search-mode".into(), "FULL".into()),
        ("blob-view.resolve.enabled".into(), "false".into()),
    ]));
    let self_merge = matches!(source, MergeSource::SelfTable);
    let views = MergeViews::new(table, &source);
    if self_merge {
        if on != [(ROW_ID.into(), ROW_ID.into())] || !not_matched.is_empty() {
            return Err(invalid(
                "Self MERGE requires ON _ROW_ID and no insert clauses",
            ));
        }
        for clause in &matched {
            if let Some(condition) = &clause.condition {
                projection.extend(condition.source_columns.clone());
            }
            for (_, assignment) in &clause.assignments {
                if let MergeAssignment::SourceColumn(name) = assignment {
                    projection.insert(name.clone());
                }
            }
        }
    }
    let projection = projection.into_iter().collect::<Vec<_>>();
    let mut builder = scan_table.new_read_builder();
    // The target may be empty, but its whole-table authorization must still
    // precede source callbacks and insert-only MERGE actions.
    let (plan, _) = builder.new_scan().plan_full_snapshot().await?;
    builder.with_projection(&projection.iter().map(String::as_str).collect::<Vec<_>>())?;
    let plan = super::RowIdPlan::from_plan(plan)?;
    let index = RowIdFileIndex::from_groups((*scan_table.table).clone(), plan.groups(), None)?;
    let source = match source {
        MergeSource::Batches(batches) => Some(MergeInput::new(batches)?),
        MergeSource::Table {
            table: source,
            snapshot,
            full_scan,
        } => {
            let mut columns = on
                .iter()
                .map(|(_, source)| source.clone())
                .collect::<HashSet<_>>();
            for (assignments, condition) in matched
                .iter()
                .map(|clause| (&clause.assignments, &clause.condition))
                .chain(
                    not_matched
                        .iter()
                        .map(|clause| (&clause.assignments, &clause.condition)),
                )
            {
                for (_, assignment) in assignments {
                    if let MergeAssignment::SourceColumn(name) = assignment {
                        columns.insert(name.clone());
                    }
                    if matches!(
                        assignment,
                        MergeAssignment::Value(UpdateAssignment::Function(_))
                    ) {
                        columns.extend(
                            source
                                .schema()
                                .fields()
                                .iter()
                                .map(|field| field.name().to_string()),
                        );
                    }
                }
                if let Some(condition) = condition {
                    columns.extend(condition.source_columns.clone());
                }
            }
            // Preserve direct source references for updates and inserts.
            let source = if views.as_ref().is_some_and(|v| v.source.is_some()) {
                Arc::new(source.copy_with_options(HashMap::from([(
                    "blob-view.resolve.enabled".into(),
                    "false".into(),
                )])))
            } else {
                source
            };
            Some(MergeInput::read(&source, snapshot, full_scan, &columns).await?)
        }
        MergeSource::SelfTable => None,
    };
    let source_schema = source
        .as_ref()
        .map_or_else(|| schema.clone(), |source| source.schema.clone());
    for (assignments, condition, insert) in matched
        .iter()
        .map(|clause| (&clause.assignments, &clause.condition, false))
        .chain(
            not_matched
                .iter()
                .map(|clause| (&clause.assignments, &clause.condition, true)),
        )
    {
        let mut seen = HashSet::new();
        for (name, value) in assignments {
            if !seen.insert(name) {
                return Err(invalid(format!("Duplicate MERGE assignment {name}")));
            }
            schema
                .field_with_name(name)
                .map_err(|error| invalid(error.to_string()))?;
            match value {
                MergeAssignment::SourceColumn(name) => {
                    if !(self_merge && name == ROW_ID) {
                        source_schema
                            .field_with_name(name)
                            .map_err(|error| invalid(error.to_string()))?;
                    }
                }
                MergeAssignment::TargetColumn(name) => {
                    if insert {
                        return Err(invalid("INSERT cannot reference target columns"));
                    }
                    if name != ROW_ID {
                        schema
                            .field_with_name(name)
                            .map_err(|error| invalid(error.to_string()))?;
                    }
                }
                MergeAssignment::Value(_) => {}
            }
        }
        if let Some(condition) = condition {
            for name in &condition.target_columns {
                if name != ROW_ID {
                    schema
                        .field_with_name(name)
                        .map_err(|error| invalid(error.to_string()))?;
                }
            }
        }
    }
    if matched.iter().any(|clause| clause.delete)
        && !crate::spec::CoreOptions::new(table.schema().options()).deletion_vectors_enabled()
    {
        return Err(invalid(
            "MERGE DELETE requires deletion-vectors.enabled=true",
        ));
    }
    let mut converter = None;
    let mut source_keys = HashMap::<Vec<u8>, Vec<usize>>::new();
    let (target_keys, source_names): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
    let mut seen_source = vec![false; source.as_ref().map_or(0, |source| source.row_count)];
    if let Some(source) = &source {
        let fields = on
            .iter()
            .map(|(target, source_name)| {
                let source_type = source
                    .schema
                    .field_with_name(source_name)
                    .map_err(|error| invalid(error.to_string()))?
                    .data_type();
                let target_type = if target == ROW_ID {
                    &DataType::Int64
                } else {
                    schema
                        .field_with_name(target)
                        .map_err(|error| invalid(error.to_string()))?
                        .data_type()
                };
                let mut logical_source_type = source_type;
                while let DataType::Dictionary(_, value) = logical_source_type {
                    logical_source_type = value;
                }
                if logical_source_type != target_type
                    || !super::upsert_key_matcher::supported_key_type(target_type)
                {
                    return Err(invalid(
                        "MERGE ON key types must match and support row encoding",
                    ));
                }
                Ok(SortField::new(target_type.clone()))
            })
            .collect::<crate::Result<_>>()?;
        let key_converter =
            RowConverter::new(fields).map_err(|error| invalid(error.to_string()))?;
        for (chunk, batch) in source.batches.iter().enumerate() {
            let logical;
            let batch = if let Some(side) = views.as_ref().and_then(|v| v.source.as_ref()) {
                logical = side.values(batch.clone(), "", Some(&source_names)).await?;
                &logical
            } else {
                batch
            };
            let keys = on
                .iter()
                .map(|(target, name)| {
                    let expected = if target == ROW_ID {
                        &DataType::Int64
                    } else {
                        schema.field_with_name(target).unwrap().data_type()
                    };
                    super::key_normalization::normalize_match_key(
                        batch.column_by_name(name).unwrap(),
                        expected,
                    )
                })
                .collect::<crate::Result<Vec<_>>>()?;
            let rows = key_converter
                .convert_columns(&keys)
                .map_err(|error| invalid(error.to_string()))?;
            for row in 0..batch.num_rows() {
                if keys.iter().all(|column| !column.is_null(row)) {
                    source_keys
                        .entry(rows.row(row).as_ref().to_vec())
                        .or_default()
                        .push(source.row_offset(chunk) + row);
                }
            }
        }
        converter = Some(key_converter);
    }
    // Spark validates cardinality before evaluating action predicates. A sole
    // unconditional DELETE may match multiple source rows without ambiguity.
    let check_cardinality = matched.len() > 1
        || matched
            .first()
            .is_some_and(|clause| !clause.delete || clause.condition.is_some());
    let mut joined = Vec::new();
    let mut stream = builder
        .new_read()?
        .for_update()
        .to_arrow(plan.plan().splits())?;
    while let Some(target) = stream.try_next().await? {
        if let Some(source) = &source {
            // ON compares logical values, including SQL NULL semantics.
            // Keep the original batch for gathering references after the join.
            let logical;
            let key_batch = if let Some(views) = &views {
                logical = views
                    .target
                    .values(target.clone(), "", Some(&target_keys))
                    .await?;
                &logical
            } else {
                &target
            };
            let keys = on
                .iter()
                .map(|(name, _)| key_batch.column_by_name(name).unwrap().clone())
                .collect::<Vec<_>>();
            let rows = converter
                .as_ref()
                .unwrap()
                .convert_columns(&keys)
                .map_err(|error| invalid(error.to_string()))?;
            let mut target_rows = Vec::new();
            let mut source_rows = Vec::new();
            for row in 0..target.num_rows() {
                if keys.iter().any(|column| column.is_null(row)) {
                    continue;
                }
                if let Some(sources) = source_keys.get(rows.row(row).as_ref()) {
                    if check_cardinality && sources.len() > 1 {
                        return Err(invalid(
                            "MERGE matched multiple source rows to the same target _ROW_ID",
                        ));
                    }
                    for &source in sources {
                        seen_source[source] = true;
                    }
                    target_rows.push(row);
                    source_rows.push(sources[0]);
                }
            }
            if !target_rows.is_empty() {
                joined.push(aliases(
                    Some(&gather(&target, &target_rows)?),
                    &source.gather(&source_rows)?,
                )?);
            }
        } else if target.num_rows() > 0 {
            joined.push(aliases(Some(&target), &target)?);
        }
    }
    let mut unmatched = Vec::new();
    if let Some(source) = source {
        for (chunk, batch) in source.batches.iter().enumerate() {
            let offset = source.row_offset(chunk);
            let rows = (0..batch.num_rows())
                .filter(|row| !seen_source[offset + row])
                .collect::<Vec<_>>();
            if !rows.is_empty() {
                unmatched.push(aliases(None, &gather(batch, &rows)?)?);
            }
        }
    }
    let MergeActions {
        updates,
        deletes,
        inserts,
        update_columns,
    } = evaluate_actions(
        schema,
        joined,
        unmatched,
        &matched,
        &not_matched,
        MergeActionOutput::All,
        views.as_ref(),
    )
    .await?;
    // Materialize/validate every action before staging. Once prepared, messages
    // may already be referenced by publication; a later error must retain their files.
    let mut messages = Vec::new();
    if !updates.is_empty() {
        let mut updater = TableUpdateByRowId::with_index(table, index)?;
        updater.with_blob_uri_reader_factory(blob_uri_reader_factory.clone());
        messages.extend(updater.update_columns(updates, update_columns).await?);
    }
    if !deletes.is_empty() {
        let mut writer = super::DataEvolutionDeleteWriter::new(&scan_table)?;
        writer.add_row_ids(deletes)?;
        messages.extend(writer.prepare_commit_with_plan(&plan).await?);
    }
    if !inserts.is_empty() {
        let mut writer = table
            .new_write_builder()
            .with_commit_user(commit_user.to_string())?
            .new_write()?;
        writer.with_blob_uri_reader_factory(blob_uri_reader_factory.clone())?;
        let result = async {
            for batch in inserts {
                writer.write_arrow_batch(&batch).await?;
            }
            writer.prepare_commit().await
        }
        .await;
        writer.close().await;
        messages.extend(result?);
    }
    Ok(messages)
}

#[cfg(test)]
#[path = "table_merge_actions_tests.rs"]
mod tests;
