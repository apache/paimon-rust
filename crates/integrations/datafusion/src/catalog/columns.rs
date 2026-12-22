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
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{internal_datafusion_err, Result};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::physical_plan::ExecutionPlan;

use super::PaimonCatalogProvider;

/// DataFusion enumerates columns by calling SchemaProvider::table for every
/// relation, including unrelated views. Scope metadata resolution to the
/// columns scan so other relations in the same query still plan normally.
#[derive(Debug)]
pub(crate) struct ViewColumnMetadata;

impl AnalyzerRule for ViewColumnMetadata {
    fn name(&self) -> &str {
        "paimon_view_column_metadata"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        if !config.catalog.information_schema {
            return Ok(plan);
        }
        plan.transform_up_with_subqueries(|mut plan| {
            if let LogicalPlan::TableScan(scan) = &mut plan {
                let name = &scan.table_name;
                if name.schema().unwrap_or(&config.catalog.default_schema) == INFORMATION_SCHEMA
                    && name.table().eq_ignore_ascii_case("columns")
                    && source_as_provider(&scan.source).is_ok_and(|p| p.is::<StreamingTable>())
                {
                    scan.source = provider_as_source(Arc::new(Columns(scan.source.schema())));
                    return Ok(Transformed::yes(plan));
                }
            }
            Ok(Transformed::no(plan))
        })
        .map(|result| result.data)
    }
}

#[derive(Debug)]
struct Columns(SchemaRef);

#[async_trait]
impl TableProvider for Columns {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.0)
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
