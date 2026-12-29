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

//! `full_text_search` table-valued function for DataFusion.
//!
//! Usage:
//! ```sql
//! SELECT * FROM full_text_search('table_name', 'column_name', 'query text', 10)
//! ```
//!
//! Reference: [PaimonTableValuedFunctions.scala](https://github.com/apache/paimon/blob/master/paimon-spark/paimon-spark-common/src/main/scala/org/apache/paimon/spark/PaimonTableValuedFunctions.scala)

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef as ArrowSchemaRef};
use datafusion::catalog::Session;
use datafusion::catalog::TableFunctionImpl;
use datafusion::common::project_schema;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use futures::stream;
use paimon::catalog::Catalog;
use paimon::spec::Predicate;
use paimon::table::{GlobalIndexResult, Table};

use crate::error::{to_datafusion_error, to_datafusion_table_error};
use crate::filter_pushdown::ranked_full_text_predicate;
use crate::runtime::{await_with_runtime, block_on_with_runtime};
use crate::table::{PaimonScanBuilder, PaimonTableProvider};
use crate::table_function_args::{
    extract_int_literal, extract_string_literal, parse_table_identifier,
};
use crate::table_loader::load_search_table;
use crate::vector_search::{read_position_hits_with_score, SEARCH_SCORE_COLUMN};
use crate::DynamicOptions;

const FUNCTION_NAME: &str = "full_text_search";
const SCORE_COLUMN: &str = "_score";

/// Register the `full_text_search` table-valued function on a [`SessionContext`].
pub fn register_full_text_search(
    ctx: &SessionContext,
    catalog: Arc<dyn Catalog>,
    default_database: &str,
) {
    register_full_text_search_with_dynamic_options(
        ctx,
        catalog,
        default_database,
        Default::default(),
    );
}

pub(crate) fn register_full_text_search_with_dynamic_options(
    ctx: &SessionContext,
    catalog: Arc<dyn Catalog>,
    default_database: &str,
    dynamic_options: DynamicOptions,
) {
    ctx.register_udtf(
        "full_text_search",
        Arc::new(FullTextSearchFunction::new_with_dynamic_options(
            catalog,
            default_database,
            dynamic_options,
        )),
    );
}

/// Table function that performs full-text search on a Paimon table.
///
/// Arguments: `(table_name STRING, column_name STRING, query_text STRING, limit INT)`
pub struct FullTextSearchFunction {
    catalog: Arc<dyn Catalog>,
    default_database: String,
    dynamic_options: DynamicOptions,
}

impl Debug for FullTextSearchFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FullTextSearchFunction")
            .field("default_database", &self.default_database)
            .finish()
    }
}

impl FullTextSearchFunction {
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

impl TableFunctionImpl for FullTextSearchFunction {
    fn call(&self, args: &[Expr]) -> DFResult<Arc<dyn TableProvider>> {
        if args.len() != 4 {
            return Err(datafusion::error::DataFusionError::Plan(
                "full_text_search requires 4 arguments: (table_name, column_name, query_text, limit)".to_string(),
            ));
        }

        let table_name = extract_string_literal(FUNCTION_NAME, &args[0], "table_name")?;
        let column_name = extract_string_literal(FUNCTION_NAME, &args[1], "column_name")?;
        let query_text = extract_string_literal(FUNCTION_NAME, &args[2], "query_text")?;
        let limit = extract_int_literal(FUNCTION_NAME, &args[3], "limit")?;

        if limit <= 0 {
            return Err(datafusion::error::DataFusionError::Plan(
                "full_text_search: limit must be positive".to_string(),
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
            "full_text_search: catalog access thread panicked",
        )?;

        let inner = PaimonTableProvider::try_new(table)?;
        let mut schema = inner.schema();
        let table_schema = inner.table().schema();
        let options = table_schema.core_options();
        // Only the PK index on the requested column returns scored positions.
        if !table_schema.primary_keys().is_empty()
            && !options.data_evolution_enabled()
            && options
                .global_index_columns("full-text")
                .contains(&column_name)
        {
            for name in [SCORE_COLUMN, SEARCH_SCORE_COLUMN] {
                if schema.column_with_name(name).is_some() {
                    return Err(DataFusionError::Plan(format!(
                        "{FUNCTION_NAME}: table already contains reserved column {name}"
                    )));
                }
            }
            let mut fields = schema.fields().to_vec();
            fields.push(Arc::new(Field::new(SCORE_COLUMN, DataType::Float32, false)));
            schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        }

        Ok(Arc::new(FullTextSearchTableProvider {
            inner,
            schema,
            column_name,
            query_text,
            limit: limit as usize,
        }))
    }
}

/// A wrapper around [`PaimonTableProvider`] that injects full-text search
/// row filtering into the scan path.
#[derive(Debug)]
pub(crate) struct FullTextSearchTableProvider {
    inner: PaimonTableProvider,
    schema: ArrowSchemaRef,
    column_name: String,
    query_text: String,
    limit: usize,
}

impl FullTextSearchTableProvider {
    pub(crate) fn table(&self) -> &Table {
        self.inner.table()
    }

    fn prefilters<'a>(
        &self,
        filters: impl ExactSizeIterator<Item = &'a Expr>,
    ) -> Vec<Option<Predicate>> {
        let schema = self.table().schema();
        let options = schema.core_options();
        if !options.data_evolution_enabled() || options.query_auth_enabled() {
            return vec![None; filters.len()];
        }
        let translated: Vec<_> = filters
            .map(|filter| ranked_full_text_predicate(filter, schema.fields()))
            .collect();
        // Include eligible sibling conjuncts so they cannot consume a ranked slot.
        // Scalar-only TVF filters still run after ranking.
        if translated.iter().flatten().any(|(_, has_match)| *has_match) {
            translated
                .into_iter()
                .map(|filter| filter.map(|(predicate, _)| predicate))
                .collect()
        } else {
            vec![None; translated.len()]
        }
    }
}

#[async_trait]
impl TableProvider for FullTextSearchTableProvider {
    fn schema(&self) -> ArrowSchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let table = self.table();
        let predicates: Vec<_> = self
            .prefilters(filters.iter())
            .into_iter()
            .flatten()
            .collect();
        let result = await_with_runtime(async {
            let mut builder = table.new_full_text_search_builder();
            builder
                .with_text_column(&self.column_name)
                .with_query_text(&self.query_text)
                .with_limit(self.limit);
            if !predicates.is_empty() {
                builder.with_filter(Predicate::and(predicates));
            }
            builder.execute().await
        })
        .await
        .map_err(|error| to_datafusion_table_error(error, table.identifier()))?;

        if result.is_empty() {
            let schema = project_schema(&self.schema, projection)?;
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        if result.positions().is_ok() {
            let schema = project_schema(&self.schema, projection)?;
            let hits = FullTextPositionHits {
                result: Arc::new(result),
                schema: schema.clone(),
            };
            return Ok(Arc::new(StreamingTableExec::try_new(
                schema,
                vec![Arc::new(hits)],
                None,
                [],
                false,
                limit,
            )?));
        }

        // Read matching row IDs from the same snapshot that supplied the hits.
        let row_ranges = result
            .row_ids()
            .and_then(|hits| hits.to_row_ranges())
            .map_err(to_datafusion_error)?;
        let table = result.table().ok_or_else(|| {
            DataFusionError::Internal("Full-text search result has no source table".into())
        })?;
        let mut read_builder = table.new_read_builder();
        if let Some(head) = result.read_snapshot() {
            read_builder.with_snapshot(head.clone()).with_full_scan();
        }
        if let Some(limit) = limit {
            read_builder.with_limit(limit);
        }
        let scan = read_builder.new_scan().with_row_ranges(row_ranges);
        let plan = await_with_runtime(scan.plan())
            .await
            .map_err(to_datafusion_error)?;

        let target = state.config_options().execution.target_partitions;
        PaimonScanBuilder {
            table,
            schema: &self.schema,
            plan,
            projection,
            pushed_predicate: None,
            limit,
            target_partitions: target,
            filter_exact: false, // FTS scan does not support exact filter pushdown
            case_sensitive: true,
        }
        .build()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(self
            .prefilters(filters.iter().copied())
            .into_iter()
            .map(|filter| {
                if filter.is_some() {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }
}

/// Keep the ranked positions and their snapshot together until execution.
#[derive(Debug)]
struct FullTextPositionHits {
    result: Arc<GlobalIndexResult>,
    schema: ArrowSchemaRef,
}

impl PartitionStream for FullTextPositionHits {
    fn schema(&self) -> &ArrowSchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let result = self.result.clone();
        let schema = self.schema.clone();
        Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream::once(async move {
                await_with_runtime(read_position_hits_with_score(
                    &result,
                    &schema,
                    SCORE_COLUMN,
                ))
                .await
            }),
        ))
    }
}
