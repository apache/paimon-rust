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

//! Read builder for Java-compatible `type=format-table` metadata.

use super::bucket_filter::extract_predicate_for_keys;
use super::partition_filter::PartitionFilter;
use super::read_builder::{resolve_projected_fields, validate_projection_possible};
use super::table_read::configured_parquet_read_budget;
use super::{Table, TableRead, TableScan};
use crate::arrow::format::blob::DEFAULT_BLOB_READ_PARALLELISM;
use crate::arrow::ReadBudget;
use crate::spec::{DataField, Predicate};
use crate::table::source::RowRange;
use crate::Result;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub(crate) struct FormatReadBuilder<'a> {
    table: &'a Table,
    read_type: Option<Vec<DataField>>,
    /// Deferred projection column names, resolved lazily at read build time so
    /// projection and case sensitivity are order-independent. Mutually exclusive
    /// with `read_type`.
    projection_names: Option<Vec<String>>,
    filter: Option<Predicate>,
    limit: Option<usize>,
    row_ranges: Option<Vec<RowRange>>,
    case_sensitive: bool,
    parquet_read_budget: Option<Arc<ReadBudget>>,
    blob_parallelism: usize,
}

impl<'a> FormatReadBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self {
            table,
            read_type: None,
            projection_names: None,
            filter: None,
            limit: None,
            row_ranges: None,
            case_sensitive: true,
            parquet_read_budget: None,
            blob_parallelism: DEFAULT_BLOB_READ_PARALLELISM,
        }
    }

    pub(crate) fn table(&self) -> &'a Table {
        self.table
    }

    pub(crate) fn with_projection(&mut self, columns: &[&str]) -> Result<&mut Self> {
        let projection_names: Vec<String> = columns.iter().map(|c| (*c).to_string()).collect();
        validate_projection_possible(
            self.table.identifier().full_name(),
            self.table.schema().fields(),
            &projection_names,
        )?;
        self.projection_names = Some(projection_names);
        self.read_type = None;
        Ok(self)
    }

    /// Set whether column-name matching is case-sensitive. Defaults to `true`.
    pub(crate) fn with_case_sensitive(&mut self, case_sensitive: bool) -> &mut Self {
        self.case_sensitive = case_sensitive;
        self
    }

    pub(crate) fn with_read_type(&mut self, read_type: Vec<DataField>) -> &mut Self {
        self.read_type = Some(read_type);
        self.projection_names = None;
        self
    }

    pub(crate) fn with_filter(&mut self, filter: Predicate) -> &mut Self {
        self.filter = Some(filter.rebind_array_membership(self.table.schema().fields()));
        self
    }

    pub(crate) fn is_exact_filter_pushdown(&self, _filter: &Predicate) -> bool {
        false
    }

    pub(crate) fn with_row_ranges(&mut self, ranges: Vec<RowRange>) -> &mut Self {
        self.row_ranges = Some(ranges);
        self
    }

    pub(crate) fn with_limit(&mut self, limit: usize) -> &mut Self {
        self.limit = Some(limit);
        self
    }

    pub(crate) fn with_parquet_read_budget(&mut self, budget: Arc<ReadBudget>) -> &mut Self {
        self.parquet_read_budget = Some(budget);
        self
    }

    pub(crate) fn with_blob_parallelism(&mut self, blob_parallelism: usize) -> &mut Self {
        self.blob_parallelism = blob_parallelism;
        self
    }

    pub(crate) fn new_scan(&self) -> TableScan<'a> {
        let schema = self.table.schema();
        let partition_filter = self
            .filter
            .as_ref()
            .filter(|_| !schema.core_options().query_auth_enabled())
            .and_then(|filter| {
                extract_predicate_for_keys(filter, schema.fields(), schema.partition_keys())
            })
            .map(|pred| PartitionFilter::from_predicate(pred, &schema.partition_fields()));
        TableScan::new(
            self.table,
            partition_filter,
            Vec::new(),
            None,
            self.limit,
            self.row_ranges.clone(),
        )
    }

    pub(crate) fn new_read(&self) -> Result<TableRead<'a>> {
        // Fail closed here as well as in `FormatTableScan::plan`, so a caller that
        // goes straight to `new_read` cannot silently read unfiltered rows.
        if self.row_ranges.is_some() {
            return Err(crate::Error::Unsupported {
                message: "Row ranges are not supported for format tables".to_string(),
            });
        }
        let core_options = self.table.schema().core_options();
        core_options.ensure_read_authorized()?;
        let read_type = match self.resolve_read_type()? {
            None => self.table.schema().fields().to_vec(),
            Some(fields) => fields,
        };
        let parquet_read_budget = match &self.parquet_read_budget {
            Some(budget) => Arc::clone(budget),
            None => configured_parquet_read_budget(self.table)?,
        };
        // A reader may receive splits from an independent, unfiltered scan.
        let predicates = self
            .filter
            .clone()
            .map(Predicate::split_and)
            .unwrap_or_default();
        TableRead::new_format(self.table, read_type, predicates, self.limit)
            .with_parquet_read_budget(parquet_read_budget)
            .with_blob_parallelism(self.blob_parallelism)
    }

    /// Resolve the effective read type, deferring projection name resolution to
    /// the case sensitivity effective at build time (order-independent with
    /// `with_case_sensitive`).
    fn resolve_read_type(&self) -> Result<Option<Vec<DataField>>> {
        if let Some(read_type) = &self.read_type {
            return Ok(Some(read_type.clone()));
        }
        if let Some(names) = &self.projection_names {
            return Ok(Some(resolve_projected_fields(
                self.table.identifier().full_name(),
                self.table.schema().fields(),
                names,
                self.case_sensitive,
            )?));
        }
        Ok(None)
    }
}
