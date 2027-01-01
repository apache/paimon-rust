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

mod params;

pub(crate) use params::VectorSearchParams;

use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Float32Array, Int64Array, RecordBatch, RecordBatchOptions,
    UInt32Array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, Field, Float32Type, Schema, SchemaRef as ArrowSchemaRef,
};
use datafusion::catalog::Session;
use datafusion::catalog::TableFunctionImpl;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{internal_err, project_schema, ScalarValue, Statistics};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning,
    PlanProperties, ReplaceChildrenOptions, StatisticsArgs,
};
use datafusion::prelude::SessionContext;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use paimon::catalog::Catalog;
use paimon::spec::{
    BigIntType, CoreOptions, DataField, DataType, Predicate, ROW_ID_FIELD_ID, ROW_ID_FIELD_NAME,
};
use paimon::table::{GlobalIndexResult, Table};

use crate::error::to_datafusion_error;
use crate::filter_pushdown::ranked_full_text_predicate;
use crate::runtime::{await_with_runtime, block_on_with_runtime};
use crate::table::{datafusion_read_fields, PaimonTableProvider};
use crate::table_function_args::{
    extract_string_literal, list_scalar_values, parse_table_identifier,
};
use crate::table_loader::load_search_table;
use crate::DynamicOptions;

const FUNCTION_NAME: &str = "vector_search";
pub(crate) const SEARCH_SCORE_COLUMN: &str = "__paimon_search_score";

/// Register the `vector_search` table function for Top-K and range queries.
pub fn register_vector_search(
    ctx: &SessionContext,
    catalog: Arc<dyn Catalog>,
    default_database: &str,
) {
    register_vector_search_with_dynamic_options(ctx, catalog, default_database, Default::default());
}

pub(crate) fn register_vector_search_with_dynamic_options(
    ctx: &SessionContext,
    catalog: Arc<dyn Catalog>,
    default_database: &str,
    dynamic_options: DynamicOptions,
) {
    ctx.register_udtf(
        FUNCTION_NAME,
        Arc::new(VectorSearchFunction::new_with_dynamic_options(
            catalog,
            default_database,
            dynamic_options,
        )),
    );
}

pub struct VectorSearchFunction {
    catalog: Arc<dyn Catalog>,
    default_database: String,
    dynamic_options: DynamicOptions,
}

impl Debug for VectorSearchFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VectorSearchFunction")
            .field("default_database", &self.default_database)
            .finish()
    }
}

impl VectorSearchFunction {
    pub fn new(catalog: Arc<dyn Catalog>, default_database: &str) -> Self {
        Self::new_with_dynamic_options(catalog, default_database, Default::default())
    }

    pub(crate) fn new_with_dynamic_options(
        catalog: Arc<dyn Catalog>,
        default_database: &str,
        dynamic_options: DynamicOptions,
    ) -> Self {
        Self {
            catalog,
            default_database: default_database.to_string(),
            dynamic_options,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(untagged)]
pub(crate) enum VectorQuery {
    Single(Vec<f32>),
    Matrix(Vec<Vec<f32>>),
}

impl VectorQuery {
    pub(crate) fn parse(json: &str) -> Result<Self, serde_json::Error> {
        // Parse directly into floats. Untagged enum buffering turns decimal
        // numbers into a private map with serde_json's arbitrary_precision.
        serde_json::from_str::<Vec<f32>>(json)
            .map(Self::Single)
            .or_else(|_| serde_json::from_str::<Vec<Vec<f32>>>(json).map(Self::Matrix))
    }

    fn from_literal(expr: &Expr) -> DFResult<Self> {
        let query = if let Expr::Literal(scalar, _) = expr {
            if let Some(json) = scalar.try_as_str().flatten() {
                Self::parse(json).map_err(|error| {
                    DataFusionError::Plan(format!(
                        "vector_search: query vector must be a JSON vector or matrix of floats: {error}"
                    ))
                })?
            } else {
                Self::from_array(scalar)?
            }
        } else {
            return Err(DataFusionError::Plan(
                "vector_search: query vector must be an array literal, a JSON string or a lateral column"
                    .to_string(),
            ));
        };

        let vectors = match &query {
            Self::Single(vector) => std::slice::from_ref(vector),
            Self::Matrix(vectors) => vectors.as_slice(),
        };
        let dimension = vectors.first().map_or(0, Vec::len);
        if dimension == 0 {
            return Err(DataFusionError::Plan(
                "vector_search: query vector cannot be empty".to_string(),
            ));
        }
        if vectors.iter().any(|vector| vector.len() != dimension) {
            return Err(DataFusionError::Plan(
                "vector_search: query vector matrix must be rectangular".to_string(),
            ));
        }
        if vectors.iter().flatten().any(|value| !value.is_finite()) {
            return Err(DataFusionError::Plan(
                "vector_search: query vector must contain finite floats".to_string(),
            ));
        }
        Ok(query)
    }

    fn from_array(scalar: &ScalarValue) -> DFResult<Self> {
        let values = vector_array_values(scalar)?;
        if values.data_type().is_list() {
            let vectors = (0..values.len())
                .map(|index| {
                    let scalar = ScalarValue::try_from_array(values.as_ref(), index)?;
                    numeric_vector(&vector_array_values(&scalar)?)
                })
                .collect::<DFResult<Vec<_>>>()?;
            Ok(Self::Matrix(vectors))
        } else {
            Ok(Self::Single(numeric_vector(&values)?))
        }
    }
}

fn vector_array_values(scalar: &ScalarValue) -> DFResult<ArrayRef> {
    if scalar.is_null() {
        return Err(DataFusionError::Plan(
            "vector_search: query vector cannot contain NULL values".to_string(),
        ));
    }
    list_scalar_values(scalar).ok_or_else(|| {
        DataFusionError::Plan(
            "vector_search: query vector must be a numeric array or JSON string".to_string(),
        )
    })
}

fn numeric_vector(values: &ArrayRef) -> DFResult<Vec<f32>> {
    if values.is_empty() {
        return Ok(Vec::new());
    }
    if values.null_count() != 0 {
        return Err(DataFusionError::Plan(
            "vector_search: query vector cannot contain NULL values".to_string(),
        ));
    }
    if !values.data_type().is_numeric() {
        return Err(DataFusionError::Plan(
            "vector_search: query vector elements must be numeric".to_string(),
        ));
    }
    let floats = cast(values, &ArrowDataType::Float32)?;
    if floats.null_count() != 0 {
        return Err(DataFusionError::Plan(
            "vector_search: query vector must contain finite floats".to_string(),
        ));
    }
    Ok(floats.as_primitive::<Float32Type>().values().to_vec())
}

impl TableFunctionImpl for VectorSearchFunction {
    fn call(&self, args: &[Expr]) -> DFResult<Arc<dyn TableProvider>> {
        if !(4..=5).contains(&args.len()) {
            return Err(DataFusionError::Plan(
                "vector_search requires 4 or 5 arguments: (table_name, column_name, query_vector, k[, options])".into(),
            ));
        }
        let table_name = extract_string_literal(FUNCTION_NAME, &args[0], "table_name")?;
        let column_name = extract_string_literal(FUNCTION_NAME, &args[1], "column_name")?;
        let params = VectorSearchParams::parse(&args[3], args.get(4))?;
        let query_vector = if matches!(args[2], Expr::Column(_)) {
            None
        } else {
            Some(VectorQuery::from_literal(&args[2])?)
        };
        if params.range.is_some() && matches!(query_vector, Some(VectorQuery::Matrix(_))) {
            return Err(DataFusionError::Plan(
                "Distance ranges require a single query vector".into(),
            ));
        }
        let identifier =
            parse_table_identifier(FUNCTION_NAME, &table_name, &self.default_database)?;

        let catalog = Arc::clone(&self.catalog);
        let dynamic_options = self.dynamic_options.read().unwrap().clone();
        let table = block_on_with_runtime(
            async move {
                load_search_table(&catalog, &identifier, FUNCTION_NAME, dynamic_options).await
            },
            "vector_search: catalog access thread panicked",
        )?;

        let inner = PaimonTableProvider::try_new(table)?;
        let mut schema = inner.schema();
        // PK position reads also append the generated score for ordinary Top-K.
        if (params.range.is_some() || !inner.table().schema().primary_keys().is_empty())
            && schema.column_with_name(SEARCH_SCORE_COLUMN).is_some()
        {
            return Err(DataFusionError::Plan(format!(
                "vector_search: table already contains reserved column {SEARCH_SCORE_COLUMN}"
            )));
        }
        if params.range.is_some() {
            let mut fields = schema.fields().to_vec();
            fields.push(Arc::new(Field::new(
                SEARCH_SCORE_COLUMN,
                ArrowDataType::Float32,
                false,
            )));
            schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        }
        let Some(query_vector) = query_vector else {
            return Ok(Arc::new(LateralVectorSearchTableProvider {
                inner,
                column_name,
                query_vector_expr: args[2].clone(),
                params,
                schema,
            }));
        };

        Ok(Arc::new(VectorSearchTableProvider {
            inner,
            column_name,
            query_vector,
            params,
            schema,
        }))
    }
}

#[derive(Debug)]
pub(crate) struct LateralVectorSearchTableProvider {
    inner: PaimonTableProvider,
    column_name: String,
    query_vector_expr: Expr,
    params: VectorSearchParams,
    schema: ArrowSchemaRef,
}

impl LateralVectorSearchTableProvider {
    pub(crate) fn inner(&self) -> &PaimonTableProvider {
        &self.inner
    }

    pub(crate) fn column_name(&self) -> &str {
        &self.column_name
    }

    pub(crate) fn query_vector_expr(&self) -> &Expr {
        &self.query_vector_expr
    }

    pub(crate) fn params(&self) -> &VectorSearchParams {
        &self.params
    }
}

#[async_trait]
impl TableProvider for LateralVectorSearchTableProvider {
    fn schema(&self) -> ArrowSchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Plan(
            "lateral vector_search must be planned through a lateral join".to_string(),
        ))
    }
}

#[derive(Debug)]
pub(crate) struct VectorSearchTableProvider {
    inner: PaimonTableProvider,
    column_name: String,
    query_vector: VectorQuery,
    params: VectorSearchParams,
    schema: ArrowSchemaRef,
}

impl VectorSearchTableProvider {
    pub(crate) fn table(&self) -> &Table {
        self.inner.table()
    }

    fn prefilter(&self, expr: &Expr) -> Option<Predicate> {
        vector_search_prefilter(self.table(), expr).map(|(predicate, _)| predicate)
    }
}

pub(crate) fn vector_search_prefilter(table: &Table, expr: &Expr) -> Option<(Predicate, bool)> {
    let schema = table.schema();
    let (predicate, has_match) = ranked_full_text_predicate(expr, schema.fields())?;
    let options = schema.core_options();
    if has_match && (!options.data_evolution_enabled() || options.query_auth_enabled()) {
        return None;
    }
    Some((predicate, has_match))
}

#[async_trait]
impl TableProvider for VectorSearchTableProvider {
    fn schema(&self) -> ArrowSchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let projected_schema = project_schema(&self.schema(), projection)?;
        let predicates = filters
            .iter()
            .map(|filter| self.prefilter(filter))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                DataFusionError::Plan(
                    "vector_search cannot apply a partially translated scalar pre-filter"
                        .to_string(),
                )
            })?;

        // An outer `LIMIT 0` needs no rows.
        if limit == Some(0) {
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }

        // PK range searches use K only to retain the best matching positions.
        // Cap them before reading data files. Ordinary ANN search also uses K
        // to select candidates, so it must keep the function's original limit.
        let mut params = self.params.clone();
        if params.range.is_some() && !self.inner.table().schema().primary_keys().is_empty() {
            if let Some(fetch) = limit {
                params.limit = Some(params.limit.map_or(fetch, |k| k.min(fetch)));
            }
        }

        // The score is attached after ranking and is never read from storage.
        let projection = projection.cloned().map(|mut columns| {
            if params.range.is_some() {
                columns.retain(|&i| i < self.inner.schema().fields().len());
            }
            columns
        });
        let mut exec = VectorSearchExec::new(
            self.inner.table().clone(),
            self.column_name.clone(),
            self.query_vector.clone(),
            params,
            limit,
            projection,
            projected_schema,
        );
        if !predicates.is_empty() {
            exec = exec.with_filter(Predicate::and(predicates));
        }
        Ok(Arc::new(exec))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| {
                if self.prefilter(filter).is_some() {
                    // Keep DataFusion's residual filter as a correctness backstop
                    // while using the same predicate before vector Top-K.
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }
}

/// Search when the stream is polled so planning and `EXPLAIN` stay cheap.
/// Top-K restores relevance order. A range without K can emit rows in file order.
#[derive(Debug, Clone)]
struct VectorSearchExec {
    table: Table,
    column_name: String,
    query_vector: VectorQuery,
    params: VectorSearchParams,
    /// The outer DataFusion `LIMIT`, applied by truncating the ranked result.
    output_limit: Option<usize>,
    projection: Option<Vec<usize>>,
    output_schema: ArrowSchemaRef,
    filter: Option<Predicate>,
    plan_properties: Arc<PlanProperties>,
}

impl VectorSearchExec {
    fn new(
        table: Table,
        column_name: String,
        query_vector: VectorQuery,
        params: VectorSearchParams,
        output_limit: Option<usize>,
        projection: Option<Vec<usize>>,
        output_schema: ArrowSchemaRef,
    ) -> Self {
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(output_schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            table,
            column_name,
            query_vector,
            params,
            output_limit,
            projection,
            output_schema,
            filter: None,
            plan_properties,
        }
    }

    fn with_filter(mut self, filter: Predicate) -> Self {
        self.filter = Some(filter);
        self
    }

    async fn search(
        &self,
        batch_size: usize,
    ) -> DFResult<BoxStream<'static, DFResult<RecordBatch>>> {
        let search_table = &self.table;
        let result = await_with_runtime(async {
            let mut builder = search_table.new_vector_search_builder();
            builder
                .with_vector_column(&self.column_name)
                .with_options(self.params.options.clone().into_iter().collect());
            if let Some(limit) = self.params.limit {
                builder.with_limit(limit);
            }
            if let Some(range) = self.params.range {
                builder.with_distance_range(range);
            }
            match &self.query_vector {
                VectorQuery::Single(vector) => builder.with_query_vector(vector.clone()),
                VectorQuery::Matrix(vectors) => builder.with_multi_vector(vectors.clone()),
            };
            if let Some(filter) = &self.filter {
                builder.with_filter(filter.clone());
            }
            builder.execute().await.map_err(to_datafusion_error)
        })
        .await?;

        if result.is_empty() {
            return Ok(stream::empty().boxed());
        }
        // A pushed LIMIT can truncate ranked row IDs before planning the read.
        if self.params.limit.is_none() && self.output_limit.is_none() {
            return read_range_hits(search_table, result, self.output_schema.clone(), batch_size)
                .await;
        }
        let batch = self.read_top_k(search_table, result).await?;
        Ok(stream::iter([Ok(batch)]).boxed())
    }

    async fn read_top_k(
        &self,
        search_table: &Table,
        result: GlobalIndexResult,
    ) -> DFResult<RecordBatch> {
        if result.positions().is_ok() {
            let batch =
                await_with_runtime(read_position_hits(&result, &self.output_schema)).await?;
            return Ok(match self.output_limit {
                Some(limit) if limit < batch.num_rows() => batch.slice(0, limit),
                _ => batch,
            });
        }
        let head = result.read_snapshot().cloned();
        let mut search_result = result.into_row_ids().map_err(to_datafusion_error)?;

        // Apply the outer LIMIT by truncating the ranked result *before* reading, so a
        // large top-k with a small outer LIMIT only reads/materializes the rows it can
        // return (the search itself is unaffected).
        if let Some(n) = self.output_limit {
            if search_result.row_ids.len() > n {
                search_result.row_ids.truncate(n);
                search_result.scores.truncate(n);
            }
        }

        // Read the projected columns (+ internal `_ROW_ID`); the row-range scan yields
        // file order, realigned to relevance rank below.
        let read_fields = projected_read_fields(search_table, self.projection.as_ref())?;
        let row_ranges = search_result.to_row_ranges().map_err(to_datafusion_error)?;
        let batches = await_with_runtime(async {
            let mut read_builder = search_table.new_read_builder();
            if let Some(head) = head {
                read_builder.with_snapshot(head).with_full_scan();
            }
            read_builder
                .with_read_type(read_fields)
                .with_row_ranges(row_ranges);
            let scan = read_builder.new_scan();
            let plan = scan.plan().await.map_err(to_datafusion_error)?;
            let table_read = read_builder.new_read().map_err(to_datafusion_error)?;
            let mut stream = table_read
                .to_arrow(plan.splits())
                .map_err(to_datafusion_error)?;
            let mut batches: Vec<RecordBatch> = Vec::new();
            while let Some(batch) = stream.try_next().await.map_err(to_datafusion_error)? {
                batches.push(batch);
            }
            Ok::<_, DataFusionError>(batches)
        })
        .await?;

        // Realign file-order rows to best-first rank and drop `_ROW_ID`.
        gather_rows_by_rank(
            &batches,
            &search_result.row_ids,
            self.params.range.map(|_| search_result.scores.as_slice()),
            &self.output_schema,
        )
    }
}

impl DisplayAs for VectorSearchExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "VectorSearchExec: column={}, search_limit={}, output_limit={:?}, filter={:?}",
            self.column_name, self.params, self.output_limit, self.filter
        )
    }
}

impl ExecutionPlan for VectorSearchExec {
    fn name(&self) -> &str {
        "VectorSearchExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("VectorSearchExec is a leaf and takes no children");
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!(
                "VectorSearchExec has a single partition, got partition {partition}"
            );
        }
        let exec = self.clone();
        let batch_size = context.session_config().batch_size().max(1);
        let stream = stream::once(async move { exec.search(batch_size).await }).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.output_schema.clone(),
            Box::pin(stream),
        )))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics {
            num_rows: Precision::Absent,
            total_byte_size: Precision::Absent,
            column_statistics: Statistics::unknown_column(&self.output_schema),
        }))
    }
}

/// Projected user columns (+ internal `_ROW_ID`, needed to realign rows to rank).
/// Errors if the table has no row tracking, since results then can't be ordered.
fn projected_read_fields(
    table: &paimon::table::Table,
    projection: Option<&Vec<usize>>,
) -> DFResult<Vec<DataField>> {
    let base_fields = datafusion_read_fields(table);
    let mut read_fields: Vec<DataField> = match projection {
        Some(indices) => indices.iter().map(|&i| base_fields[i].clone()).collect(),
        None => base_fields,
    };
    if !read_fields
        .iter()
        .any(|field| field.name() == ROW_ID_FIELD_NAME)
    {
        if !CoreOptions::new(table.schema().options()).row_tracking_enabled() {
            return Err(DataFusionError::Plan(
                "vector_search: cannot order results by relevance because _ROW_ID is not available"
                    .to_string(),
            ));
        }
        read_fields.push(DataField::new(
            ROW_ID_FIELD_ID,
            ROW_ID_FIELD_NAME.to_string(),
            DataType::BigInt(BigIntType::with_nullable(true)),
        ));
    }
    Ok(read_fields)
}

/// Without a ranking requirement, let the core attach scores to each split.
/// It still retains the matching IDs or positions, but projected rows can flow
/// to DataFusion without buffering and reordering the entire result.
pub(crate) async fn read_range_hits(
    table: &Table,
    result: GlobalIndexResult,
    schema: ArrowSchemaRef,
    batch_size: usize,
) -> DFResult<BoxStream<'static, DFResult<RecordBatch>>> {
    let fields: Vec<_> = datafusion_read_fields(table)
        .into_iter()
        .filter(|field| schema.column_with_name(field.name()).is_some())
        .collect();
    // COUNT(*) and score-only PK queries need no data files.
    if fields.is_empty() && result.positions().is_ok() {
        let len = result.positions().map_err(to_datafusion_error)?.len();
        return Ok(stream::iter((0..len).step_by(batch_size))
            .map(move |start| {
                let positions = result.positions().map_err(to_datafusion_error)?;
                position_scores(
                    &positions[start..len.min(start.saturating_add(batch_size))],
                    &schema,
                )
            })
            .boxed());
    }
    let mut builder = table.new_read_builder();
    if let Some(head) = result.read_snapshot() {
        builder.with_snapshot(head.clone()).with_full_scan();
    }
    let scan = builder
        .with_read_type(fields.clone())
        .new_scan()
        .with_global_index_result(result)
        .map_err(to_datafusion_error)?;
    let plan = await_with_runtime(scan.plan())
        .await
        .map_err(to_datafusion_error)?;
    let table = table.clone();
    let batches = stream::iter(plan.into_splits())
        .map(move |split| {
            table
                .new_read_builder()
                .with_read_type(fields.clone())
                .new_read()?
                .to_arrow_with_index_score(&split, SEARCH_SCORE_COLUMN)
        })
        .try_flatten();
    Ok(stream::try_unfold(batches, move |mut batches| {
        let schema = schema.clone();
        async move {
            let Some(batch) = await_with_runtime(batches.try_next())
                .await
                .map_err(to_datafusion_error)?
            else {
                return Ok(None);
            };
            Ok(Some((project_search_batch(batch, &schema)?, batches)))
        }
    })
    .boxed())
}

pub(crate) fn project_search_batch(
    batch: RecordBatch,
    schema: &ArrowSchemaRef,
) -> DFResult<RecordBatch> {
    project_search_batch_with_score(batch, schema, SEARCH_SCORE_COLUMN)
}

fn project_search_batch_with_score(
    batch: RecordBatch,
    schema: &ArrowSchemaRef,
    score_column: &str,
) -> DFResult<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            let name = if field.name() == score_column {
                SEARCH_SCORE_COLUMN
            } else {
                field.name()
            };
            let column = batch.column(batch.schema().index_of(name)?);
            cast(column, field.data_type())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &options,
    )?)
}

fn position_scores(
    positions: &[paimon::table::PrimaryKeySearchPosition],
    schema: &ArrowSchemaRef,
) -> DFResult<RecordBatch> {
    let columns: Vec<ArrayRef> = if schema.fields().is_empty() {
        vec![]
    } else {
        vec![Arc::new(Float32Array::from_iter_values(
            positions.iter().map(|p| p.score),
        ))]
    };
    let options = RecordBatchOptions::new().with_row_count(Some(positions.len()));
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &options,
    )?)
}

/// Read a single ranked partition, applying any outer fetch only after fusion or ranking.
pub(crate) fn position_hits_exec(
    result: GlobalIndexResult,
    schema: ArrowSchemaRef,
    score_column: &'static str,
    limit: Option<usize>,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let hits = PositionHits {
        result: Arc::new(result),
        schema: schema.clone(),
        score_column,
    };
    Ok(Arc::new(StreamingTableExec::try_new(
        schema,
        vec![Arc::new(hits)],
        None,
        [],
        false,
        limit,
    )?))
}

/// Keep the ranked positions and their snapshot together until execution.
#[derive(Debug)]
struct PositionHits {
    result: Arc<GlobalIndexResult>,
    schema: ArrowSchemaRef,
    score_column: &'static str,
}

impl PartitionStream for PositionHits {
    fn schema(&self) -> &ArrowSchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let result = self.result.clone();
        let schema = self.schema.clone();
        let score_column = self.score_column;
        Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream::once(async move {
                await_with_runtime(read_position_hits_with_score(
                    &result,
                    &schema,
                    score_column,
                ))
                .await
            }),
        ))
    }
}

/// PK results carry file-local positions. The core reader resolves these on
/// the search snapshot, restores rank order and appends the score column.
pub(crate) async fn read_position_hits(
    result: &GlobalIndexResult,
    schema: &ArrowSchemaRef,
) -> DFResult<RecordBatch> {
    read_position_hits_with_score(result, schema, SEARCH_SCORE_COLUMN).await
}

/// Map the core score to the table function's output name without reading it from storage.
async fn read_position_hits_with_score(
    result: &GlobalIndexResult,
    schema: &ArrowSchemaRef,
    score_column: &str,
) -> DFResult<RecordBatch> {
    let projection = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .filter(|&name| name != score_column)
        .collect::<Vec<_>>();
    if projection.is_empty() {
        return position_scores(result.positions().map_err(to_datafusion_error)?, schema);
    }
    let mut stream = result
        .new_read_builder()
        .with_projection(&projection)
        .read()
        .await
        .map_err(to_datafusion_error)?;
    let mut batches = Vec::new();
    while let Some(batch) = stream.try_next().await.map_err(to_datafusion_error)? {
        batches.push(project_search_batch_with_score(
            batch,
            schema,
            score_column,
        )?);
    }
    Ok(arrow_select::concat::concat_batches(schema, &batches)?)
}

/// Gather the file-order `batches` into `ranked_row_ids` order (rank == slice index),
/// producing `output_schema` (which excludes `_ROW_ID`). A permutation driven by the
/// index's existing ranking, not a re-sort.
fn gather_rows_by_rank(
    batches: &[RecordBatch],
    ranked_row_ids: &[u64],
    scores: Option<&[f32]>,
    output_schema: &ArrowSchemaRef,
) -> DFResult<RecordBatch> {
    let input_schema = batches.first().map(|batch| batch.schema()).ok_or_else(|| {
        DataFusionError::Internal("vector_search: no rows materialized".to_string())
    })?;
    let combined = arrow_select::concat::concat_batches(&input_schema, batches)
        .map_err(DataFusionError::from)?;

    let row_id_index = combined.schema().index_of(ROW_ID_FIELD_NAME).map_err(|_| {
        DataFusionError::Internal(format!(
            "vector_search: materialized rows are missing the {ROW_ID_FIELD_NAME} column"
        ))
    })?;
    let row_ids = combined
        .column(row_id_index)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("vector_search: {ROW_ID_FIELD_NAME} must be Int64"))
        })?;

    // Map global row id -> physical position in the materialized batch.
    let mut position_of: HashMap<i64, u32> = HashMap::with_capacity(combined.num_rows());
    for row in 0..combined.num_rows() {
        if !row_ids.is_null(row) {
            position_of.insert(row_ids.value(row), row as u32);
        }
    }

    // Emit in rank order; extra scanned rows are ignored, but a missing scored id
    // fails loud rather than silently shrinking the top-k.
    let mut take_indices: Vec<u32> = Vec::with_capacity(ranked_row_ids.len());
    for &row_id in ranked_row_ids {
        let position = position_of.get(&(row_id as i64)).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "vector_search: scored row id {row_id} was not materialized; \
                 cannot return the requested top-k"
            ))
        })?;
        take_indices.push(*position);
    }
    let take_indices = UInt32Array::from(take_indices);
    let row_count = take_indices.len();

    let columns = output_schema
        .fields()
        .iter()
        .map(|field| -> DFResult<ArrayRef> {
            if let Some(scores) = scores.filter(|_| field.name() == SEARCH_SCORE_COLUMN) {
                return Ok(Arc::new(Float32Array::from_iter_values(
                    scores.iter().copied(),
                )));
            }
            let index = combined.schema().index_of(field.name()).map_err(|_| {
                DataFusionError::Internal(format!(
                    "vector_search: materialized rows are missing expected column '{}'",
                    field.name()
                ))
            })?;
            let taken =
                arrow_select::take::take(combined.column(index).as_ref(), &take_indices, None)
                    .map_err(DataFusionError::from)?;
            // The Paimon read keeps its own arrow types (e.g. `Utf8`), but the provider
            // schema may differ (e.g. DataFusion's `Utf8View`); cast to match, as the
            // normal scan path does via `to_datafusion_batch`.
            if taken.data_type() == field.data_type() {
                Ok(taken)
            } else {
                cast(taken.as_ref(), field.data_type()).map_err(DataFusionError::from)
            }
        })
        .collect::<DFResult<Vec<_>>>()?;

    // Preserve the row count for a zero-column projection (e.g. `COUNT(*)`).
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));
    RecordBatch::try_new_with_options(Arc::clone(output_schema), columns, &options)
        .map_err(DataFusionError::from)
}

#[cfg(test)]
mod tests {
    use datafusion::catalog::TableFunctionArgs;
    use datafusion::logical_expr::lit;
    use paimon::spec::SCAN_VERSION_OPTION;
    use paimon::{CatalogOptions, FileSystemCatalog, Options};

    use super::*;
    use crate::SQLContext;

    #[test]
    fn vector_query_accepts_decimal_vectors_and_matrices() {
        assert!(matches!(
            VectorQuery::parse("[1.0, -2.5]").unwrap(),
            VectorQuery::Single(vector) if vector == [1.0, -2.5]
        ));
        assert!(matches!(
            VectorQuery::parse("[[1.0, -2.5], [0.0, 3e-1]]").unwrap(),
            VectorQuery::Matrix(vectors) if vectors == [vec![1.0, -2.5], vec![0.0, 0.3]]
        ));
        assert!(VectorQuery::parse("[1.0, [2.5]]").is_err());
    }

    #[test]
    fn unfiltered_snapshot_io_uses_runtime_bridge_when_polled_without_tokio() {
        let temp_dir = tempfile::tempdir().unwrap();
        let table = crate::runtime::runtime().block_on(async {
            let mut options = Options::new();
            options.set(CatalogOptions::WAREHOUSE, format!("file://{}", temp_dir.path().display()));
            let catalog = Arc::new(FileSystemCatalog::new(options).unwrap());
            let mut context = SQLContext::new();
            context.register_catalog("paimon", catalog.clone()).await.unwrap();
            context.sql("CREATE TABLE paimon.default.no_runtime_vectors (id INT, embedding ARRAY<FLOAT>) \
                WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true')")
                .await.unwrap();
            context.sql("INSERT INTO paimon.default.no_runtime_vectors (id) VALUES (1)")
                .await.unwrap().collect().await.unwrap();
            catalog.get_table(&paimon::catalog::Identifier::new("default", "no_runtime_vectors"))
                .await.unwrap()
        });
        assert!(tokio::runtime::Handle::try_current().is_err());
        let exec = VectorSearchExec::new(
            table,
            "embedding".into(),
            VectorQuery::Single(vec![1.0]),
            VectorSearchParams {
                limit: Some(1),
                ..Default::default()
            },
            None,
            None,
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
        );
        let mut batches = futures::executor::block_on(exec.search(1)).unwrap();
        assert!(futures::executor::block_on(batches.try_next())
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn test_vector_search_applies_supported_session_dynamic_options() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut catalog_options = Options::new();
        catalog_options.set(
            CatalogOptions::WAREHOUSE,
            format!("file://{}", temp_dir.path().display()),
        );
        let catalog = Arc::new(FileSystemCatalog::new(catalog_options).unwrap());

        let mut sql_context = SQLContext::new();
        sql_context
            .register_catalog("paimon", catalog)
            .await
            .unwrap();
        sql_context
            .sql(
                "CREATE TABLE paimon.default.vector_blob (\
                    id INT, \
                    embedding ARRAY<FLOAT>, \
                    picture BLOB\
                ) WITH (\
                    'data-evolution.enabled' = 'true', \
                    'row-tracking.enabled' = 'true'\
                )",
            )
            .await
            .unwrap();
        sql_context
            .sql("INSERT INTO paimon.default.vector_blob (id) VALUES (1)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        sql_context
            .sql("SET 'paimon.blob-as-descriptor' = 'true'")
            .await
            .unwrap();
        sql_context
            .sql("SET 'paimon.scan.version' = '1'")
            .await
            .unwrap();

        let state = sql_context.ctx().state();
        let table_function = state
            .table_functions()
            .get(FUNCTION_NAME)
            .expect("vector_search should be registered");
        let args = [
            lit("paimon.default.vector_blob"),
            lit("embedding"),
            lit("[1.0]"),
            lit(1_i64),
        ];
        let provider = table_function
            .create_table_provider_with_args(TableFunctionArgs::new(&args, &state))
            .unwrap();
        let provider = provider
            .downcast_ref::<VectorSearchTableProvider>()
            .expect("vector_search should return its table provider");

        assert!(
            CoreOptions::new(provider.inner.table().schema().options()).blob_as_descriptor(),
            "vector_search should apply session dynamic options to the loaded table"
        );
        assert!(
            provider
                .inner
                .table()
                .schema()
                .options()
                .contains_key(SCAN_VERSION_OPTION),
            "vector_search should keep session time-travel options"
        );
        assert_eq!(
            provider
                .inner
                .table()
                .travel_snapshot()
                .map(|snapshot| snapshot.id()),
            Some(1),
            "vector_search should resolve the session time-travel snapshot"
        );
    }
}
