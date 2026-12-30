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

//! Apache Paimon DataFusion Integration.
//!
//! Register a Paimon table as a DataFusion table provider to query it with SQL or DataFrame API.
//!
//! # Example
//!
//! ```ignore
//! use std::sync::Arc;
//! use datafusion::prelude::SessionContext;
//! use paimon_datafusion::PaimonTableProvider;
//!
//! // Obtain a Paimon Table (e.g. from your catalog), then:
//! let provider = PaimonTableProvider::try_new(table)?;
//! let ctx = SessionContext::new();
//! ctx.register_table("my_table", Arc::new(provider))?;
//! let df = ctx.sql("SELECT * FROM my_table").await?;
//! ```
//!
//! This version supports partition predicate pushdown by extracting
//! translatable partition-only conjuncts from DataFusion filters.

mod aes_functions;
mod approx_percentile;
mod binary_cast;
mod blob_descriptor_functions;
mod blob_reader;
mod blob_view;
mod catalog;
mod compat_functions;
mod cow_target;
mod datetime_compat;
mod delete;
mod error;
mod expression_compat;
mod extended_describe;
mod filter_pushdown;
mod format_partition_analyze;
mod format_partition_ddl;
mod format_partition_repair;
mod format_table_truncate;
mod full_text_match;
mod full_text_search;
mod geospatial;
#[cfg(test)]
#[path = "../testdata/warehouse/mod.rs"]
mod golden_warehouse;
mod hybrid_search;
mod json_functions;
mod json_output;
mod lateral_vector_search;
mod lateral_views;
mod memory;
mod merge_condition;
mod merge_into;
mod partition_count_pushdown;
mod partition_functions;
mod physical_plan;
mod primary_key_dml;
mod procedures;
mod read_files;
mod regex_operators;
mod relation_planner;
pub mod runtime;
mod scalar_compat;
mod scalar_extra;
mod selection_aggregate;
mod show_metadata;
mod spark_functions;
mod sql_context;
mod sql_function;
mod system_tables;
mod table;
mod table_function_args;
mod table_loader;
mod update;
mod variant_functions;
mod variant_pushdown;
mod vector_search;
mod vector_type;

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Session-scoped dynamic options set via `SET 'paimon.key' = 'value'`.
///
/// Shared internally across [`SQLContext`] and [`PaimonCatalogProvider`]
/// so that SET/RESET mutations are visible to subsequent table scans.
pub(crate) type DynamicOptions = Arc<RwLock<HashMap<String, String>>>;

pub use blob_reader::BlobReaderRegistry;
pub use blob_view::register_blob_view;
pub use catalog::{
    register_catalog_table_engine, EngineTableRequest, PaimonCatalogProvider, PaimonSchemaProvider,
    TableEngineResolver,
};
pub use error::{to_datafusion_error, ViewSchemaMismatch};
pub use full_text_match::register_full_text_match;
pub use full_text_search::{register_full_text_search, FullTextSearchFunction};
pub use hybrid_search::{register_hybrid_search, HybridSearchFunction};
pub use merge_condition::compile_merge_condition;

/// Implementation details shared with the Python bindings.
#[doc(hidden)]
pub mod internal {
    pub use crate::merge_condition::bind_merge_condition;
}

pub use physical_plan::PaimonTableScan;
pub use procedures::execute_procedure;
pub use relation_planner::PaimonRelationPlanner;
pub use sql_context::{SQLContext, SQLContextBuilder};
pub use table::PaimonTableProvider;
pub use variant_functions::register_variant_functions;
pub use vector_search::{register_vector_search, VectorSearchFunction};
