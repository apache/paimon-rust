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

//! Vector index execution contract and the shared scan -> plan -> read pipeline.

use crate::spec::{CoreOptions, Predicate};
use crate::table::de_vector_read::DeVectorRead;
use crate::table::pk_vector_read::{PkVectorRead, PkVectorSearchBatch};
use crate::table::pk_vector_scan::{plan_from_search_splits, PkVectorScanPlan};
use crate::table::pk_vector_search_params::PkVectorSearchParams;
use crate::table::vector_scan::{PlanContext, VectorScanPlan};
use crate::table::vector_search_common::{take_only_result, targets_primary_key_column};
use crate::table::{SearchTaskExecutor, Table};
use crate::vector_search::GlobalIndexResult;
use std::collections::HashMap;
use std::future::Future;

/// Execute a source plan without resolving another snapshot or discovering
/// additional search sources.
///
/// Both implementations return snapshot-scoped search results. The associated
/// plan type prevents passing a DE plan to a PK reader or vice versa.
pub(super) trait Read: Sync {
    type Plan;

    fn read(
        &self,
        plan: Self::Plan,
    ) -> impl Future<Output = crate::Result<Vec<GlobalIndexResult>>> + Send;
}

/// Searches a common plan with one query, without replanning or materializing rows.
pub struct VectorRead {
    pub(super) batch: BatchVectorRead,
}

impl VectorRead {
    pub async fn read(&self, plan: VectorScanPlan) -> crate::Result<GlobalIndexResult> {
        take_only_result(self.batch.read(plan).await?, "vector search")
    }
    pub(crate) async fn read_with_executor(
        &self,
        plan: VectorScanPlan,
        executor: &dyn SearchTaskExecutor,
    ) -> crate::Result<GlobalIndexResult> {
        take_only_result(
            self.batch.read_with_executor(plan, executor).await?,
            "vector search",
        )
    }

    pub(super) async fn search_primary_key(
        &self,
        plan: VectorScanPlan,
    ) -> crate::Result<PkVectorSearchBatch> {
        let table = self.batch.table_for_plan(&plan)?;
        let VectorReadKind::PrimaryKey(reader) = &self.batch.reader else {
            return Err(crate::Error::Unsupported {
                message: "Primary-key vector search requires a primary-key vector reader".into(),
            });
        };
        reader
            .search(self.batch.primary_key_plan(&table, &plan)?)
            .await
    }
}

/// Searches a common plan with multiple queries, preserving input order and arity.
/// Owns its configuration so it can outlive the builder that created it.
pub struct BatchVectorRead {
    context: PlanContext,
    table: Table,
    reader: VectorReadKind,
}

enum VectorReadKind {
    DataEvolution(DeVectorRead),
    PrimaryKey(Box<PkVectorRead>),
}

impl BatchVectorRead {
    pub(super) fn new(
        table: &Table,
        queries: &[&[f32]],
        target: crate::vector_search::VectorSearchTarget,
        options: &HashMap<String, String>,
        filter: Option<&Predicate>,
        expected_distance_metric: Option<&str>,
        context: PlanContext,
    ) -> crate::Result<Self> {
        let column = context.column.as_str();
        let core = CoreOptions::new(table.schema().options());
        if target.range.is_some() {
            super::vector_search_common::validate_range_scan_options(
                table,
                options,
                context.prepared_snapshot.is_some(),
            )?;
        }
        let reader = if targets_primary_key_column(table, column) {
            let pk_col = core.single_vector_index_column()?;
            PkVectorSearchParams::validate_inputs(table, filter, &pk_col, queries, target.limit)?;
            VectorReadKind::PrimaryKey(Box::new(
                PkVectorRead::new(table, options, filter, &pk_col, queries, target)
                    .with_expected_distance_metric(expected_distance_metric),
            ))
        } else {
            if target.range.is_some() {
                validate_range_queries(table, column, queries)?;
            } else {
                validate_list_queries(table, column, queries, false)?;
            }
            VectorReadKind::DataEvolution(
                DeVectorRead::new(column, queries, target, options)?
                    .with_row_range(context.row_range.clone())
                    .with_expected_distance_metric(expected_distance_metric),
            )
        };
        Ok(Self {
            context,
            table: table.clone(),
            reader,
        })
    }

    pub(super) fn new_max_sim(
        table: &Table,
        column: &str,
        queries: &[&[f32]],
        limit: usize,
        options: &HashMap<String, String>,
        expected_distance_metric: Option<&str>,
        context: PlanContext,
    ) -> crate::Result<Self> {
        validate_list_queries(table, column, queries, true)?;
        let reader = DeVectorRead::new(column, queries, limit, options)?
            .with_row_range(context.row_range.clone())
            .with_max_sim()
            .with_expected_distance_metric(expected_distance_metric);
        Ok(Self {
            context,
            table: table.clone(),
            reader: VectorReadKind::DataEvolution(reader),
        })
    }

    pub async fn read(&self, plan: VectorScanPlan) -> crate::Result<Vec<GlobalIndexResult>> {
        self.read_impl(plan, None).await
    }
    pub(crate) async fn read_with_executor(
        &self,
        plan: VectorScanPlan,
        executor: &dyn SearchTaskExecutor,
    ) -> crate::Result<Vec<GlobalIndexResult>> {
        self.read_impl(plan, Some(executor)).await
    }
    fn table_for_plan(&self, plan: &VectorScanPlan) -> crate::Result<super::SnapshotRead> {
        CoreOptions::new(self.table.schema().options()).ensure_read_authorized()?;
        if let Some(snapshot) = &self.context.prepared_snapshot {
            if snapshot.as_ref() != plan.snapshot() {
                return Err(crate::Error::DataInvalid {
                    message:
                        "Prepared vector filter and source plan must use the same captured snapshot"
                            .into(),
                    source: None,
                });
            }
        }
        Ok(super::SnapshotRead::new(self.table.clone()).with_snapshot(plan.snapshot()))
    }

    fn primary_key_plan(
        &self,
        table: &Table,
        plan: &VectorScanPlan,
    ) -> crate::Result<PkVectorScanPlan> {
        plan_from_search_splits(
            table,
            &self.context.column,
            self.context.filter.as_ref(),
            plan.snapshot().cloned(),
            plan.splits(),
        )
    }

    async fn read_impl(
        &self,
        plan: VectorScanPlan,
        executor: Option<&dyn SearchTaskExecutor>,
    ) -> crate::Result<Vec<GlobalIndexResult>> {
        let table = self.table_for_plan(&plan)?;
        match &self.reader {
            VectorReadKind::DataEvolution(reader) => {
                plan.validate_de_search(reader.is_range_search())?;
                for source in plan.splits() {
                    if let crate::table::SearchScanSplit::Index { index_files, .. } = source {
                        let field_id = crate::table::find_field_id_by_name(
                            table.schema().fields(),
                            &self.context.column,
                        );
                        if index_files.iter().any(|file| {
                            !crate::spec::CoreOptions::is_vector_index_type(&file.index_type)
                                || file
                                    .global_index_meta
                                    .as_ref()
                                    .map(|meta| meta.index_field_id)
                                    != field_id
                        }) {
                            return Err(crate::Error::DataInvalid {
                                message:
                                    "Vector source index does not match the reader's vector column"
                                        .into(),
                                source: None,
                            });
                        }
                    }
                }
                let mut index_entries =
                    super::search_scan_split::global_entries_from_splits(plan.splits(), false)?;
                // A transported plan can acquire its scalar filter at read time.
                if let Some(filter) = &self.context.filter {
                    index_entries = super::global_index_schema::GlobalIndexSchema::new(&table)
                        .filter_entries(index_entries, std::slice::from_ref(filter))
                        .await;
                }
                let work = super::de_vector_scan::DeVectorScanPlan {
                    next_row_id: plan.snapshot().and_then(|snapshot| snapshot.next_row_id()),
                    skip_search: plan.snapshot().is_none() || plan.splits().is_empty(),
                    table,
                    index_entries,
                    filter: self.context.filter.clone(),
                    include_row_ids: self.context.include_row_ids.clone(),
                    timing: None,
                    source_splits: Some(plan.splits().to_vec()),
                    scalar_prefilter_ranges: plan.scalar_prefilter_ranges().to_vec(),
                };
                reader.read_with_executor(work, executor).await
            }
            VectorReadKind::PrimaryKey(reader) => {
                let buckets = self.primary_key_plan(&table, &plan)?;
                match executor {
                    Some(executor) => {
                        reader
                            .read_scheduled(buckets, plan.splits(), executor)
                            .await
                    }
                    None => reader.read(buckets).await,
                }
            }
        }
    }
}

fn validate_range_queries(table: &Table, column: &str, queries: &[&[f32]]) -> crate::Result<()> {
    use crate::spec::DataType;
    let schema = table.schema();
    if !schema.core_options().data_evolution_enabled() || !schema.primary_keys().is_empty() {
        return Err(crate::Error::Unsupported {
            message: "Vector distance ranges require a Data Evolution or PK-vector table".into(),
        });
    }
    let field = schema.fields().iter().find(|f| f.name() == column);
    let width = match field.map(|field| field.data_type()) {
        Some(DataType::Vector(v)) if matches!(v.element_type(), DataType::Float(_)) => {
            v.length() as usize
        }
        Some(DataType::Array(a)) if matches!(a.element_type(), DataType::Float(_)) => {
            queries.first().map_or(0, |q| q.len())
        }
        _ => {
            return Err(crate::Error::Unsupported {
                message: format!(
                    "Vector distance ranges require a single-vector column, got '{column}'"
                ),
            })
        }
    };
    for query in queries {
        crate::vindex::pkvector::exact::validate_query(query, width)?;
    }
    Ok(())
}

fn validate_list_queries(
    table: &Table,
    column: &str,
    queries: &[&[f32]],
    matrix: bool,
) -> crate::Result<()> {
    use crate::vindex::multi_vector::validate_queries;
    if let Some(inner) = embedding_list_type(table, column, matrix)? {
        let width = match inner {
            crate::spec::DataType::Vector(v) => Some(v.length() as usize),
            _ => None,
        };
        validate_queries(queries, width)?;
    }
    Ok(())
}

pub(super) fn embedding_list_type<'a>(
    table: &'a Table,
    column: &str,
    matrix: bool,
) -> crate::Result<Option<&'a crate::spec::DataType>> {
    use crate::vindex::multi_vector::{embedding_type, invalid};
    let list = table
        .schema()
        .fields()
        .iter()
        .find(|field| field.name() == column)
        .and_then(|field| embedding_type(field.data_type()));
    if list.is_some() {
        let schema = table.schema();
        if !schema.core_options().data_evolution_enabled() || !schema.primary_keys().is_empty() {
            return Err(invalid(
                "MultiVector search requires a Data Evolution append table",
            ));
        }
    } else if matrix {
        return Err(invalid("A query matrix requires a MultiVector column (embedding-list column) on a Data Evolution table."));
    }
    Ok(list)
}
