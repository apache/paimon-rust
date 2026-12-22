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

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::default_table_source::{provider_as_source, source_as_provider};
use datafusion::catalog::information_schema::{InformationSchemaProvider, INFORMATION_SCHEMA};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::{
    CatalogProviderList, MemoryCatalogProviderList, SchemaProvider, Session,
};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{internal_datafusion_err, Result};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;

use super::PaimonCatalogProvider;

/// DataFusion enumerates columns by calling SchemaProvider::table for every
/// relation, including unrelated views. Scope metadata resolution to the
/// columns scan so other relations in the same query still plan normally.
///
/// DataFusion optimizes PREPARE before storing the plan, but runs analyzer
/// rules only at EXECUTE. Bind once here while the original schema is known.
#[derive(Debug)]
pub(crate) struct ViewColumnMetadata;

impl OptimizerRule for ViewColumnMetadata {
    fn name(&self) -> &str {
        "paimon_view_column_metadata"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        mut plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::TableScan(scan) = &mut plan else {
            return Ok(Transformed::no(plan));
        };
        let name = &scan.table_name;
        if !name.table().eq_ignore_ascii_case("columns")
            || name.schema().is_some_and(|s| s != INFORMATION_SCHEMA)
        {
            return Ok(Transformed::no(plan));
        }
        let Ok(source) = source_as_provider(&scan.source) else {
            return Ok(Transformed::no(plan));
        };
        if !source.is::<StreamingTable>() {
            return Ok(Transformed::no(plan));
        }
        let catalog = &config.options().catalog;
        let binding = if catalog.information_schema
            && name.schema().unwrap_or(&catalog.default_schema) == INFORMATION_SCHEMA
        {
            Columns::Metadata(source.schema())
        } else {
            // Keep a user stream named "columns" bound to its source even if
            // EXECUTE optimizes the plan again under information_schema.
            Columns::Original(source)
        };
        scan.source = provider_as_source(Arc::new(binding));
        Ok(Transformed::yes(plan))
    }
}

#[derive(Debug)]
enum Columns {
    Metadata(SchemaRef),
    Original(Arc<dyn TableProvider>),
}

#[async_trait]
impl TableProvider for Columns {
    fn schema(&self) -> SchemaRef {
        match self {
            Self::Metadata(schema) => Arc::clone(schema),
            Self::Original(source) => source.schema(),
        }
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if let Self::Original(source) = self {
            return source.scan(state, projection, filters, limit).await;
        }
        // Keep DataFusion's native column formatting and non-Paimon catalogs.
        // The private catalog list is only visible to this metadata stream.
        let catalogs = state.catalog_list();
        let metadata = Arc::new(MemoryCatalogProviderList::new());
        for name in catalogs.catalog_names() {
            let Some(mut catalog) = catalogs.catalog(&name) else {
                continue;
            };
            if let Some(paimon) = catalog.downcast_ref::<PaimonCatalogProvider>() {
                let mut copy = paimon.clone();
                copy.view_metadata_only = true;
                catalog = Arc::new(copy);
            }
            metadata.register_catalog(name, catalog);
        }
        InformationSchemaProvider::new(metadata)
            .table("columns")
            .await?
            .ok_or_else(|| internal_datafusion_err!("Missing information_schema.columns"))?
            .scan(state, projection, filters, limit)
            .await
    }
}
