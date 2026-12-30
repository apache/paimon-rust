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

pub(super) mod centroid;
mod centroid_append;
mod centroid_fields;
mod centroid_scalar;
mod extraction;
mod pipeline;
mod planning;
pub(super) mod timing;
mod validation;
mod writer;

use planning::plan_vindex_shards;
use validation::{checked_i32, find_index_field, validate_vector_field};

use super::global_index_build_common::IndexBuildRead;
use crate::spec::{CoreOptions, GlobalIndexColumnUpdateAction, Predicate};
use crate::table::global_index_build_common::vector::VectorIndexShard;
use crate::table::global_index_build_plan::GlobalIndexBuildPlan;
use crate::table::{CommitMessage, RowRange, Table};
use crate::vector_index::VectorGlobalIndexer;
use crate::vindex::pkvector::metric::VectorSearchMetric;
use crate::vindex::VindexVectorIndexOptions;
use crate::{Error, Result};
use std::collections::{HashMap, HashSet};

enum BuildIndexer {
    Native(VindexVectorIndexOptions, i32),
    Custom(Box<dyn VectorGlobalIndexer>),
}

pub(super) struct VindexIndexBuildBuilder<'a> {
    table: &'a Table,
    index_column: Option<String>,
    index_type: String,
    options: HashMap<String, String>,
    pub(super) read: IndexBuildRead,
    pub(super) partition_filter: Option<Predicate>,
    pub(super) view: Option<super::global_index_build_common::GlobalIndexBuildView>,
}

impl<'a> VindexIndexBuildBuilder<'a> {
    pub(crate) fn new(table: &'a Table, index_type: &str) -> Self {
        Self {
            table,
            index_column: None,
            index_type: index_type.to_string(),
            options: HashMap::new(),
            read: IndexBuildRead::default(),
            partition_filter: None,
            view: None,
        }
    }

    pub fn with_index_column(&mut self, column: &str) -> &mut Self {
        self.index_column = Some(column.to_string());
        self
    }

    pub fn with_options(&mut self, options: HashMap<String, String>) -> &mut Self {
        self.options = options;
        self
    }

    fn index_field(&self) -> Result<&crate::spec::DataField> {
        let index_column = self
            .index_column
            .as_deref()
            .ok_or_else(|| Error::DataInvalid {
                message: "vindex index column is required".to_string(),
                source: None,
            })?;

        find_index_field(self.table, index_column)
    }

    fn resolve_options(
        &self,
        field: &crate::spec::DataField,
        append_centroid: bool,
    ) -> Result<(
        HashMap<String, String>,
        BuildIndexer,
        Option<centroid::CentroidBuildOptions>,
    )> {
        let column = field.name();
        let multi_vector = crate::vindex::multi_vector::embedding_type(field.data_type()).is_some();
        let procedure = super::global_index_options::build_procedure_options(
            self.table.schema().options(),
            &self.options,
        );
        let mut effective = super::global_index_options::build_table_options(
            self.table.schema().options(),
            &procedure,
            column,
        );
        let defaults = super::global_index_options::declared_options(
            &effective,
            column,
            "vector",
            &self.index_type,
            !multi_vector,
        )?;
        let mut user =
            super::global_index_options::build_options(&procedure, column, &self.index_type)?;
        if append_centroid {
            user.insert(format!("fields.{column}.sharding"), "centroid".into());
        }
        let mut centroid = centroid::CentroidBuildOptions::resolve(
            &effective,
            &defaults,
            &user,
            &self.index_type,
            column,
        )?;
        if !crate::vindex::is_vindex_index_type(&self.index_type) {
            let factory = crate::vector_index::factory(&self.index_type).ok_or_else(|| {
                Error::DataInvalid {
                    message: format!("Unsupported vector index type: {}", self.index_type),
                    source: None,
                }
            })?;
            super::global_index_build_common::vector::validate_vector_field(
                field,
                &self.index_type,
            )?;
            effective.extend(defaults);
            effective.extend(user);
            if !self.table.schema().core_options().data_evolution_enabled()
                || effective.contains_key("extra_fields")
                || centroid.is_some()
            {
                return Err(Error::Unsupported {
                    message: "Custom vector indexes require range-sharded Data Evolution tables"
                        .into(),
                });
            }
            let indexer = factory.create(std::slice::from_ref(field), &effective)?;
            return Ok((effective, BuildIndexer::Custom(indexer), None));
        }
        validate_vector_field(field)?;
        if multi_vector {
            if !self.table.schema().core_options().data_evolution_enabled() {
                return Err(crate::vindex::multi_vector::invalid(
                    "MultiVector indexes require a Data Evolution table",
                ));
            }
            if centroid.is_some() {
                return Err(crate::vindex::multi_vector::invalid(
                    "MultiVector indexes require range sharding",
                ));
            }
        }
        let mut native_defaults = defaults.clone();
        let mut native_user = crate::vindex::build_parameters(&user, &self.index_type, column);
        for options in [&mut native_defaults, &mut native_user] {
            options.retain(|key, _| {
                let key = key
                    .strip_prefix(&format!("{}.", self.index_type))
                    .or_else(|| key.strip_prefix(&format!("fields.{column}.")))
                    .unwrap_or(key);
                let outer_only = matches!(key, "sharding" | "centroid.nlist")
                    || (centroid.is_some()
                        && self.index_type == "diskann"
                        && key == "ivf.train.max-points-per-centroid");
                !outer_only
            });
        }
        let native = VindexVectorIndexOptions::new_with_defaults(
            &effective,
            &native_defaults,
            &native_user,
            &self.index_type,
            field,
        )?;
        effective.extend(defaults);
        effective.extend(user);
        // A table's centroid defaults do not apply to a range build. Like
        // CreateGlobalIndexProcedure, reject explicit extra_fields on range.
        if !append_centroid {
            if let Some(centroid) = centroid.as_mut() {
                let fields = centroid_scalar::parse_fields(self.table, column, &effective)?;
                centroid.scalars = centroid_scalar::ScalarBuild::from_fields(fields, &effective)?;
            } else if procedure.contains_key(centroid_scalar::EXTRA_FIELDS) {
                return Err(crate::table::centroid_index::invalid(
                    "Vector scalar extra fields require centroid sharding",
                ));
            }
        }
        let dimension = checked_i32(
            native.dimension() as u64,
            "vindex dimension is too large for Rust builder",
        )?;
        Ok((effective, BuildIndexer::Native(native, dimension), centroid))
    }

    pub(super) async fn plan(&self) -> Result<GlobalIndexBuildPlan> {
        Ok(self.plan_with_parallelism().await?.0)
    }

    async fn plan_with_parallelism(&self) -> Result<(GlobalIndexBuildPlan, usize)> {
        self.table.ensure_not_branch_reference_for_write()?;
        super::global_index_build_common::validate_build_table(self.table)?;
        let index_field = self.index_field()?;
        let index_column = index_field.name();
        let (merged_options, indexer, centroid) = self.resolve_options(index_field, false)?;
        if let Some(centroid) = &centroid {
            centroid.validate_table(self.table)?;
        }
        let core_options = CoreOptions::new(&merged_options);
        let rows_per_shard = core_options.global_index_row_count_per_shard()?;
        let parallelism = core_options.global_index_build_parallelism()?;
        let view = super::global_index_build_common::GlobalIndexBuildView::resolve(
            self.table,
            self.view.as_ref(),
        )
        .await?;
        let Some(snapshot) = view.snapshot() else {
            let plan = GlobalIndexBuildPlan::new(
                self.table,
                None,
                index_column.into(),
                self.index_type.clone(),
                self.options.clone(),
                vec![],
            );
            return Ok((plan, parallelism));
        };

        let manifest_entries = view
            .manifest_entries(self.table, self.partition_filter.as_ref())
            .await?;
        let replacements = if centroid.is_some() {
            self.selected_index_entries(&view, index_field.id())?
        } else if self.table.schema().core_options().data_evolution_enabled()
            && core_options.global_index_column_update_action()?
                == GlobalIndexColumnUpdateAction::Ignore
            && view.index_entries().iter().any(|entry| {
                entry.index_file.index_type == self.index_type
                    && super::centroid_index::Descriptor::is_router(&entry.index_file)
            })
        {
            let selected = self.selected_index_entries(&view, index_field.id())?;
            super::global_index_freshness::stale_centroid_groups(
                self.table,
                &manifest_entries,
                &selected,
                index_field,
            )
            .await?
        } else {
            vec![]
        };
        let replaced: HashSet<_> = replacements
            .iter()
            .map(|entry| &entry.index_file.file_name)
            .collect();
        let retained = || {
            view.index_entries()
                .iter()
                .filter(|entry| !replaced.contains(&entry.index_file.file_name))
        };
        let indexed = if centroid.is_some() {
            vec![]
        } else {
            crate::table::global_index_build_common::indexed_row_ranges(
                retained(),
                &self.index_type,
                index_field.id(),
                None,
            )
        };
        let shards = plan_vindex_shards(
            self.table.location(),
            self.table.schema().partition_keys(),
            self.table.schema().fields(),
            &self.table.schema().core_options(),
            snapshot.id(),
            manifest_entries,
            // Java splits build input for workers, then trains one router per
            // contiguous range. Rust streams the range directly.
            if centroid.is_some() {
                i64::MAX
            } else {
                rows_per_shard
            },
            &indexed,
        )?;

        if centroid.is_none() && !shards.is_empty() {
            crate::table::global_index_build_common::validate_existing_index_overlap(
                retained(),
                &self.index_type,
                index_field.id(),
                None,
                &shards
                    .iter()
                    .map(|shard| RowRange::new(shard.row_range_start, shard.row_range_end))
                    .collect::<Vec<_>>(),
            )?;
        }
        if !shards.is_empty() && self.table.schema().core_options().data_evolution_enabled() {
            for entry in retained() {
                let file = &entry.index_file;
                if entry.kind != crate::spec::FileKind::Add
                    || file
                        .global_index_meta
                        .as_ref()
                        .is_none_or(|m| m.index_field_id != index_field.id())
                    || !CoreOptions::is_vector_index_type(&file.index_type)
                {
                    continue;
                }
                if matches!(indexer, BuildIndexer::Native(..))
                    && super::global_index_types::builtin_vector_index_type(&file.index_type)
                        .is_some()
                {
                    continue;
                }
                if !file.index_type.eq_ignore_ascii_case(&self.index_type) {
                    return Err(Error::ConfigInvalid {
                        message: format!(
                            "Vector column '{index_column}' already has a {} index",
                            file.index_type
                        ),
                    });
                }
                if let BuildIndexer::Custom(provider) = &indexer {
                    let Some(meta) = crate::vector_index::RangeMeta::read(file) else {
                        continue;
                    };
                    if meta.scoring_metric()? != VectorSearchMetric::from_vindex(provider.metric())
                    {
                        return Err(Error::ConfigInvalid {
                            message: format!("Cannot change the metric of an existing {} index on {index_column}", self.index_type),
                        });
                    }
                }
            }
        }

        let plan = GlobalIndexBuildPlan::new(
            self.table,
            Some(snapshot.clone()),
            index_column.into(),
            self.index_type.clone(),
            self.options.clone(),
            shards,
        )
        .with_replacements(replacements);
        Ok((plan, parallelism))
    }

    pub(super) async fn build_planned_shard(
        &self,
        shard: &VectorIndexShard,
    ) -> Result<Option<(CommitMessage, Option<timing::VectorIndexBuildTiming>)>> {
        let index_field = self.index_field()?;
        let index_column = index_field.name();
        let (_, indexer, centroid) = self.resolve_options(index_field, false)?;
        let (options, dimension) = match indexer {
            BuildIndexer::Native(options, dimension) => (options, dimension),
            BuildIndexer::Custom(indexer) => {
                let files = self
                    .build_custom_index(shard, index_field, indexer.as_ref())
                    .await?;
                if files.is_empty() {
                    return Ok(None);
                }
                let mut message = CommitMessage::new(shard.partition_bytes.clone(), 0, vec![]);
                message.new_index_files = files;
                return Ok(Some((message, None)));
            }
        };
        if let Some(layout) = centroid {
            layout.validate_table(self.table)?;
            let extra_fields = layout
                .scalars
                .as_ref()
                .map(|scalars| scalars.fields().map(|field| field.id()).collect::<Vec<_>>());
            let build = centroid::CentroidBuild {
                options,
                layout,
                meta: self.centroid_build_meta(shard, index_field.id(), extra_fields)?,
                router: None,
                previous_router_source: None,
            };
            let message = self
                .build_centroid_index(shard, index_column, build)
                .await?;
            return Ok(Some((message, None)));
        }
        let built = self
            .build_index_file(shard, index_column, dimension, index_field.id(), &options)
            .await?;
        Ok(built.map(|built| {
            let mut message = CommitMessage::new(shard.partition_bytes.clone(), 0, vec![]);
            message.new_index_files = vec![built.meta];
            (message, built.timing)
        }))
    }

    pub(super) async fn prepare(
        &self,
    ) -> Result<(
        Option<i64>,
        Vec<CommitMessage>,
        Vec<timing::VectorIndexBuildTiming>,
    )> {
        let (plan, parallelism) = self.plan_with_parallelism().await?;
        let prepared = super::global_index_build_common::preparation::prepare_shards(
            self.table,
            plan.shards(),
            parallelism,
            // Keep the native index build future off the SQL caller's stack.
            |shard| Box::pin(async move { shard.build(self.table, Some(&self.read)).await }),
        )
        .await?;
        let mut messages = Vec::with_capacity(prepared.len());
        let mut timings = Vec::with_capacity(prepared.len());
        for (message, timing) in prepared {
            messages.push(message);
            if let Some(timing) = timing {
                timings.push(timing);
            }
        }
        messages.extend(plan.replacement_messages());
        Ok((plan.snapshot_id(), messages, timings))
    }
}

#[cfg(test)]
mod tests;
