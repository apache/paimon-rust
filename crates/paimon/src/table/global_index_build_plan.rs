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

//! Snapshot-bound index tasks, independent of their scheduling framework.

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::full_text_index_build_builder::FullTextIndexBuildBuilder;
use super::global_index_build_common::vector::{plan_vector_index_shards, VectorIndexShard};
use super::global_index_build_common::IndexBuildRead;
use super::global_index_types::{
    normalize_global_index_type, normalize_queryable_global_index_type, FULL_TEXT_GLOBAL_INDEX_TYPE,
};
use super::sorted_global_index_build_builder::{
    plan_sorted_index_shards, SortedGlobalIndexBuildBuilder, SortedGlobalIndexShard,
};
use super::vindex_index_build_builder::timing::VectorIndexBuildTiming;
use super::vindex_index_build_builder::VindexIndexBuildBuilder;
use super::{CommitMessage, RowRange, Table};
use crate::spec::{BinaryRow, IndexManifestEntry, Snapshot, TableSchema};
use crate::{Error, Result};

#[derive(Debug, Serialize, Deserialize)]
struct BuildContext {
    location: String,
    identifier: String,
    branch: String,
    schema: TableSchema,
    snapshot: Option<Snapshot>,
    column: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    extra_columns: Vec<String>,
    index_type: String,
    options: HashMap<String, String>,
}

/// An immutable global-index build over one captured table snapshot.
/// Contains metadata only: clients, FileIO and runtime handles stay in Table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalIndexBuildPlan {
    context: Arc<BuildContext>,
    shards: Vec<VectorIndexShard>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    replacements: Vec<IndexManifestEntry>,
}

#[cfg(feature = "internal-api")]
pub fn index_build_source(plan: &GlobalIndexBuildPlan) -> (&str, &TableSchema) {
    (&plan.context.location, &plan.context.schema)
}

impl GlobalIndexBuildPlan {
    pub(crate) fn new(
        table: &Table,
        snapshot: Option<Snapshot>,
        column: String,
        index_type: String,
        options: HashMap<String, String>,
        shards: Vec<VectorIndexShard>,
    ) -> Self {
        Self::new_with_columns(table, snapshot, column, vec![], index_type, options, shards)
    }

    pub(super) fn new_with_columns(
        table: &Table,
        snapshot: Option<Snapshot>,
        column: String,
        extra_columns: Vec<String>,
        index_type: String,
        options: HashMap<String, String>,
        shards: Vec<VectorIndexShard>,
    ) -> Self {
        Self {
            context: Arc::new(BuildContext {
                location: table.location().to_string(),
                identifier: table.identifier().full_name(),
                branch: table.branch().to_string(),
                schema: table.schema().clone(),
                snapshot,
                column,
                extra_columns,
                index_type,
                options,
            }),
            shards,
            replacements: Vec::new(),
        }
    }

    pub(super) fn with_replacements(mut self, replacements: Vec<IndexManifestEntry>) -> Self {
        self.replacements = replacements;
        self
    }

    /// Publish these removals once, together with all completed shards.
    /// A rebuild can retire obsolete files even when there are no shards to build.
    pub fn replacement_messages(&self) -> Vec<CommitMessage> {
        let empty_partition = self
            .context
            .schema
            .partition_keys()
            .is_empty()
            .then(|| BinaryRow::new(0).to_serialized_bytes());
        let mut by_partition_bucket = std::collections::BTreeMap::<_, Vec<_>>::new();
        for entry in &self.replacements {
            let partition = empty_partition.as_ref().unwrap_or(&entry.partition);
            by_partition_bucket
                .entry((partition, entry.bucket))
                .or_default()
                .push(entry.index_file.clone());
        }
        by_partition_bucket
            .into_iter()
            .map(|((partition, bucket), files)| {
                let mut message = CommitMessage::new(partition.clone(), bucket, vec![]);
                message.deleted_index_files = files;
                message
            })
            .collect()
    }

    pub fn snapshot_id(&self) -> Option<i64> {
        self.context.snapshot.as_ref().map(Snapshot::id)
    }

    /// Each task carries the same captured schema, options and snapshot.
    pub fn shards(&self) -> Vec<GlobalIndexBuildShard> {
        self.shards
            .iter()
            .cloned()
            .map(|shard| GlobalIndexBuildShard {
                context: Arc::clone(&self.context),
                shard,
            })
            .collect()
    }

    pub(super) fn take_shards(&mut self) -> Vec<VectorIndexShard> {
        std::mem::take(&mut self.shards)
    }
}

#[cfg(test)]
impl GlobalIndexBuildPlan {
    pub(super) fn shares_context_with(&self, shard: &GlobalIndexBuildShard) -> bool {
        Arc::ptr_eq(&self.context, &shard.context)
    }

    pub(super) fn shares_schema_fields_with(&self, shard: &GlobalIndexBuildShard) -> bool {
        self.context.schema.fields().as_ptr() == shard.context.schema.fields().as_ptr()
    }

    pub(super) fn raw_shards(&self) -> &[VectorIndexShard] {
        &self.shards
    }
}

/// A complete physical row range and its files, executable on another worker.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalIndexBuildShard {
    context: Arc<BuildContext>,
    shard: VectorIndexShard,
}

impl GlobalIndexBuildShard {
    pub fn snapshot_id(&self) -> i64 {
        self.shard.snapshot_id
    }

    pub fn row_range(&self) -> RowRange {
        RowRange::new(self.shard.row_range_start, self.shard.row_range_end)
    }

    pub(in crate::table) async fn build(
        &self,
        table: &Table,
        local_read: Option<&IndexBuildRead>,
    ) -> Result<Option<(CommitMessage, Option<VectorIndexBuildTiming>)>> {
        // Captured options must never turn off the worker's access policy.
        let authorized = table.schema().core_options().query_auth_enabled();
        if authorized != self.context.schema.core_options().query_auth_enabled() {
            return Err(super::query_auth::unsupported(
                "query-auth settings changed since index planning",
            ));
        }
        table.ensure_not_branch_reference_for_write()?;
        if table.location() != self.context.location
            || table.identifier().full_name() != self.context.identifier
            || table.branch() != self.context.branch
        {
            return Err(Error::DataInvalid {
                message: "Global index build shard belongs to a different table or branch".into(),
                source: None,
            });
        }
        let snapshot = self
            .context
            .snapshot
            .as_ref()
            .ok_or_else(|| Error::DataInvalid {
                message: "Global index build shard requires a captured snapshot".into(),
                source: None,
            })?;
        if snapshot.id() != self.shard.snapshot_id
            || self.shard.row_range_start < 0
            || self.shard.row_range_end < self.shard.row_range_start
        {
            return Err(Error::DataInvalid {
                message: "Invalid global index build shard snapshot or row range".into(),
                source: None,
            });
        }
        let table =
            table.copy_with_resolved_schema(self.context.schema.clone(), &self.context.branch)?;
        // A transported task contains metadata, never the planner's grant.
        let read = match local_read {
            Some(read) => read.clone(),
            None => IndexBuildRead::authorize(&table).await?,
        };
        let index_type =
            normalize_global_index_type(self.context.index_type.trim()).ok_or_else(|| {
                Error::Unsupported {
                    message: format!(
                        "Unsupported global index build shard type: {}",
                        self.context.index_type
                    ),
                }
            })?;
        if local_read.is_none() && authorized {
            super::ReadSnapshot::new(Some(snapshot))
                .verify(&table)
                .await?;
            self.validate_source(&table, snapshot, index_type).await?;
        }
        if normalize_queryable_global_index_type(index_type).is_some() {
            let mut columns = vec![self.context.column.as_str()];
            columns.extend(self.context.extra_columns.iter().map(String::as_str));
            let mut builder = SortedGlobalIndexBuildBuilder::new(&table);
            builder
                .with_index_columns(&columns)
                .with_index_type(index_type)
                .with_options(self.context.options.clone());
            let shard = SortedGlobalIndexShard::from(&self.shard);
            let message = builder.build_planned_shard(&read, &shard).await?;
            return Ok(Some((message, None)));
        }
        if !self.context.extra_columns.is_empty() {
            return Err(Error::Unsupported {
                message: "Only BTree global indexes support multiple index columns".into(),
            });
        }
        if index_type == FULL_TEXT_GLOBAL_INDEX_TYPE {
            let mut builder = FullTextIndexBuildBuilder::new(&table);
            builder.read = read;
            builder
                .with_index_column(&self.context.column)
                .with_options(self.context.options.clone());
            return Ok(builder
                .build_planned_shard(&self.shard)
                .await?
                .map(|message| (message, None)));
        }
        let mut builder = VindexIndexBuildBuilder::new(&table, index_type);
        builder.read = read;
        builder
            .with_index_column(&self.context.column)
            .with_options(self.context.options.clone());
        builder.build_planned_shard(&self.shard).await
    }

    // Check the captured range against its verified snapshot before opening
    // any data file. Do not select a new snapshot or consult current indexes.
    async fn validate_source(
        &self,
        table: &Table,
        snapshot: &Snapshot,
        index_type: &str,
    ) -> Result<()> {
        let shard = &self.shard;
        let mut files = table
            .new_read_builder()
            .new_scan()
            .with_scan_all_files()
            .plan_manifest_entries(snapshot)
            .await?;
        files.retain(|entry| {
            entry.partition() == shard.partition_bytes
                && entry.bucket() == shard.source_bucket
                && entry.total_buckets() == shard.total_buckets
                && entry.file().row_id_range().is_some_and(|(start, end)| {
                    start <= shard.row_range_end && end >= shard.row_range_start
                })
        });
        let mut outside = Vec::new();
        if shard.row_range_start > 0 {
            outside.push(RowRange::new(0, shard.row_range_start - 1));
        }
        if shard.row_range_end < i64::MAX {
            outside.push(RowRange::new(shard.row_range_end + 1, i64::MAX));
        }
        let schema = table.schema();
        let expected = if normalize_queryable_global_index_type(index_type).is_some() {
            plan_sorted_index_shards(
                table.location(),
                schema.partition_keys(),
                schema.fields(),
                &schema.core_options(),
                snapshot.id(),
                files,
                i64::MAX,
                &outside,
            )?
            .into_iter()
            .map(Into::into)
            .collect()
        } else {
            let index_name = if index_type == FULL_TEXT_GLOBAL_INDEX_TYPE {
                FULL_TEXT_GLOBAL_INDEX_TYPE
            } else {
                "vindex"
            };
            plan_vector_index_shards(
                table.location(),
                schema.partition_keys(),
                schema.fields(),
                &schema.core_options(),
                snapshot.id(),
                files,
                i64::MAX,
                &outside,
                index_name,
            )?
        };
        if expected.as_slice() != std::slice::from_ref(shard) {
            return Err(super::query_auth::unsupported(
                "index shard does not match its snapshot",
            ));
        }
        Ok(())
    }
}
