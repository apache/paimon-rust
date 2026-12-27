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

//! Full-text global index build for data-evolution tables.
//!
//! Mirrors Java's generic global-index build (`GenericIndexTopoBuilder`) driving
//! `NativeFullTextGlobalIndexWriter`: the table's row-id space is cut into
//! `global-index.row-count-per-shard` shards, each shard's text column is fed to
//! the shared `paimon-ftindex-core` writer with shard-relative row ids, and every
//! non-empty shard becomes one unpublished `full-text` index file. Java writes the same archive through the same native core, so the
//! files are readable by both `FullTextSearchBuilder` and Java.

use crate::spec::{
    CoreOptions, DataField, DataType, GlobalIndexMeta, Predicate, ROW_ID_FIELD_NAME,
};
use crate::table::global_index_build_common::vector::{
    find_index_field, plan_vector_index_shards, VectorIndexShard,
};
use crate::table::global_index_build_common::{
    indexed_row_ranges, validate_build_table, validate_existing_index_overlap,
    GlobalIndexBuildView, IndexBuildRead,
};
use crate::table::global_index_build_plan::GlobalIndexBuildPlan;
use crate::table::global_index_options::{
    build_options, build_procedure_options, build_table_options, field_index_options,
};
use crate::table::global_index_types::FULL_TEXT_GLOBAL_INDEX_TYPE;
#[cfg(test)]
use crate::table::index_build::full_text::ShardCursor;
use crate::table::index_build::{
    full_text::{self, full_text_config, native_full_text_options, serialize_index_meta},
    IndexFileWriter,
};
use crate::table::index_file_path::{new_global_index_file_name, IndexFileLocation};
use crate::table::{CommitMessage, DataSplitBuilder, RowRange, Table};
use crate::{Error, Result};
use std::borrow::Cow;
use std::collections::HashMap;

struct ResolvedFullTextConfig<'a> {
    index_column: &'a str,
    index_field_id: i32,
    rows_per_shard: i64,
    parallelism: usize,
    native_options: HashMap<String, String>,
    index_meta: Vec<u8>,
    output_table: Cow<'a, Table>,
}

pub(super) struct FullTextIndexBuildBuilder<'a> {
    table: &'a Table,
    index_column: Option<String>,
    options: HashMap<String, String>,
    pub(super) read: IndexBuildRead,
    pub(super) partition_filter: Option<Predicate>,
    pub(super) view: Option<GlobalIndexBuildView>,
}

impl<'a> FullTextIndexBuildBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self {
            table,
            index_column: None,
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

    /// Build options layered over the table options, like the `options`
    /// argument of Java `CreateGlobalIndexProcedure`.
    pub fn with_options(&mut self, options: HashMap<String, String>) -> &mut Self {
        self.options = options;
        self
    }

    fn index_column(&self) -> Result<&str> {
        self.index_column
            .as_deref()
            .ok_or_else(|| Error::DataInvalid {
                message: "Full-text index column is required".to_string(),
                source: None,
            })
    }

    fn validate_target(&self) -> Result<(&str, &'a DataField)> {
        if self.options.contains_key("extra_fields") {
            return Err(Error::ConfigInvalid {
                message: "'extra_fields' is supported by centroid vector indexes".into(),
            });
        }
        let index_column = self.index_column()?;
        validate_build_table(self.table)?;
        let index_field = find_index_field(self.table, index_column)?;
        validate_text_field(index_field)?;
        Ok((index_column, index_field))
    }

    fn resolve_options(&self, index_column: &str) -> Result<HashMap<String, String>> {
        let procedure = build_procedure_options(self.table.schema().options(), &self.options);
        let mut effective =
            build_table_options(self.table.schema().options(), &procedure, index_column);
        let defaults = field_index_options(
            &effective,
            index_column,
            FULL_TEXT_GLOBAL_INDEX_TYPE,
            FULL_TEXT_GLOBAL_INDEX_TYPE,
        )?;
        let user = build_options(&procedure, index_column, FULL_TEXT_GLOBAL_INDEX_TYPE)?;
        effective.extend(defaults);
        effective.extend(user);
        Ok(effective)
    }

    fn resolve_config(&self) -> Result<ResolvedFullTextConfig<'_>> {
        self.table.ensure_not_branch_reference_for_write()?;
        let (index_column, index_field) = self.validate_target()?;
        let mut merged_options = self.resolve_options(index_column)?;
        let core_options = CoreOptions::new(&merged_options);
        let rows_per_shard = core_options.global_index_row_count_per_shard()?;
        let parallelism = core_options.global_index_build_parallelism()?;
        let native_options = native_full_text_options(&merged_options);
        full_text_config(&native_options)?;
        let index_meta = serialize_index_meta(&native_options)?;
        let path_key = "global-index.external-path";
        let external_path = merged_options.remove(path_key);
        let output_table = match external_path {
            Some(path) if self.table.schema().options().get(path_key) != Some(&path) => Cow::Owned(
                self.table
                    .copy_with_options(HashMap::from([(path_key.into(), path)])),
            ),
            _ => Cow::Borrowed(self.table),
        };
        Ok(ResolvedFullTextConfig {
            index_column,
            index_field_id: index_field.id(),
            rows_per_shard,
            parallelism,
            native_options,
            index_meta,
            output_table,
        })
    }

    pub(super) async fn plan(&self) -> Result<GlobalIndexBuildPlan> {
        let config = self.resolve_config()?;
        self.plan_with_config(&config).await
    }

    async fn plan_with_config(
        &self,
        config: &ResolvedFullTextConfig<'_>,
    ) -> Result<GlobalIndexBuildPlan> {
        let view = GlobalIndexBuildView::resolve(self.table, self.view.as_ref()).await?;
        let Some(snapshot) = view.snapshot() else {
            return Ok(GlobalIndexBuildPlan::new(
                self.table,
                None,
                config.index_column.into(),
                FULL_TEXT_GLOBAL_INDEX_TYPE.into(),
                self.options.clone(),
                vec![],
            ));
        };

        let manifest_entries = view
            .manifest_entries(self.table, self.partition_filter.as_ref())
            .await?;
        let indexed = indexed_row_ranges(
            view.index_entries(),
            FULL_TEXT_GLOBAL_INDEX_TYPE,
            config.index_field_id,
            None,
        );
        let shards = plan_vector_index_shards(
            self.table.location(),
            self.table.schema().partition_keys(),
            self.table.schema().fields(),
            &self.table.schema().core_options(),
            snapshot.id(),
            manifest_entries,
            config.rows_per_shard,
            &indexed,
            FULL_TEXT_GLOBAL_INDEX_TYPE,
        )?;
        if !shards.is_empty() {
            validate_existing_index_overlap(
                view.index_entries(),
                FULL_TEXT_GLOBAL_INDEX_TYPE,
                config.index_field_id,
                None,
                &shards
                    .iter()
                    .map(|shard| RowRange::new(shard.row_range_start, shard.row_range_end))
                    .collect::<Vec<_>>(),
            )?;
        }

        Ok(GlobalIndexBuildPlan::new(
            self.table,
            Some(snapshot.clone()),
            config.index_column.into(),
            FULL_TEXT_GLOBAL_INDEX_TYPE.into(),
            self.options.clone(),
            shards,
        ))
    }

    pub(super) async fn build_planned_shard(
        &self,
        shard: &VectorIndexShard,
    ) -> Result<Option<CommitMessage>> {
        let config = self.resolve_config()?;
        self.build_shard_message(shard, &config).await
    }

    pub(super) async fn prepare(&self) -> Result<(Option<i64>, Vec<CommitMessage>)> {
        let config = self.resolve_config()?;
        let mut plan = self.plan_with_config(&config).await?;
        let shards = plan.take_shards();
        let snapshot_id = plan.snapshot_id();
        let config = &config;
        let prepared = super::global_index_build_common::preparation::prepare_shards(
            self.table,
            shards,
            config.parallelism,
            |shard| {
                Box::pin(async move {
                    Ok(self
                        .build_shard_message(&shard, config)
                        .await?
                        .map(|message| (message, ())))
                })
            },
        )
        .await?;
        let messages = prepared.into_iter().map(|(message, _)| message).collect();
        Ok((snapshot_id, messages))
    }

    async fn build_shard_message(
        &self,
        shard: &VectorIndexShard,
        config: &ResolvedFullTextConfig<'_>,
    ) -> Result<Option<CommitMessage>> {
        // Match GlobalIndexBuilderUtils. The index covers physical row IDs,
        // so omit deletion files here and apply them at the query snapshot.
        let split = DataSplitBuilder::new()
            .with_snapshot(shard.snapshot_id)
            .with_partition(shard.partition.clone())
            .with_bucket(shard.source_bucket)
            .with_bucket_path(shard.bucket_path.clone())
            .with_total_buckets(shard.total_buckets)
            .with_data_files(shard.files.clone())
            .with_row_ranges(vec![RowRange::new(
                shard.row_range_start,
                shard.row_range_end,
            )])
            .build()?;
        let stream = self.read.read(
            self.table,
            &[config.index_column, ROW_ID_FIELD_NAME],
            vec![split],
        )?;

        let meta = GlobalIndexMeta {
            row_range_start: shard.row_range_start,
            row_range_end: shard.row_range_end,
            index_field_id: config.index_field_id,
            extra_field_ids: None,
            source_meta: Some(
                crate::spec::DataEvolutionIndexSourceMeta::new_with_schema_id(
                    shard.snapshot_id,
                    self.table.schema().id(),
                )?
                .serialize(),
            ),
            index_meta: None,
        };
        let file = IndexFileWriter::new(
            &config.output_table,
            FULL_TEXT_GLOBAL_INDEX_TYPE,
            new_global_index_file_name(FULL_TEXT_GLOBAL_INDEX_TYPE),
            IndexFileLocation::Global {
                table_path: self.table.location().trim_end_matches('/'),
            },
            "",
            meta,
        )
        .await?
        .write(&config.output_table, |output| {
            full_text::write_payload(
                stream,
                output,
                config.index_column,
                RowRange::new(shard.row_range_start, shard.row_range_end),
                &config.native_options,
                config.index_meta.clone(),
            )
        })
        .await?;
        Ok(file.map(|file| {
            let mut message = CommitMessage::new(shard.partition_bytes.clone(), 0, vec![]);
            message.new_index_files = vec![file];
            message
        }))
    }
}

/// Java `NativeFullTextGlobalIndexWriter` accepts only character strings.
pub(super) fn validate_text_field(field: &DataField) -> Result<()> {
    if !matches!(field.data_type(), DataType::Char(_) | DataType::VarChar(_)) {
        return Err(Error::Unsupported {
            message: format!(
                "Full-text index requires a character string column, got {:?} for column '{}'",
                field.data_type(),
                field.name()
            ),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
