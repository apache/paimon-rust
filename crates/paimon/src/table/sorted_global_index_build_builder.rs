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

mod extraction;
mod planning;
mod validation;
mod writer;

#[cfg(test)]
use extraction::*;
pub(super) use planning::{plan_sorted_index_shards, SortedGlobalIndexShard};
use validation::*;

use super::global_index_build_common::{
    indexed_row_ranges, matching_index_meta, resolve_index_fields, validate_build_table,
    validate_existing_index_overlap, GlobalIndexBuildView, IndexBuildRead, IndexColumns,
};
use super::global_index_build_plan::GlobalIndexBuildPlan;
use super::global_index_schema::GlobalIndexSchema;
use super::global_index_types::{
    normalize_queryable_global_index_type, BTREE_GLOBAL_INDEX_TYPE, MULTIVALUE_GLOBAL_INDEX_TYPE,
    RTREE_GLOBAL_INDEX_TYPE,
};
#[cfg(test)]
use super::global_index_types::{BITMAP_GLOBAL_INDEX_TYPE, FM_GLOBAL_INDEX_TYPE};
#[cfg(test)]
use crate::btree::{make_key_comparator, serialize_datum};
use crate::spec::{
    field_idx_to_partition_idx, BinaryRow, CoreOptions, DataField, GlobalIndexColumnUpdateAction,
    IndexManifestEntry, Predicate, Snapshot,
};
#[cfg(test)]
use crate::spec::{DataType, Datum};
#[cfg(test)]
use crate::table::bitmap_global_index_format::serialize_bitmap_datum;
#[cfg(test)]
use crate::table::index_build::scalar::make_index_key_codec;
use crate::table::index_build::{array_row::array_row_keys, scalar::ScalarIndexOptions};
use crate::table::partition_filter::PartitionFilter;
use crate::table::{CommitMessage, RowRange, Table, TableCommit};
use crate::{Error, Result};
use std::collections::{HashMap, HashSet};

enum ShardWriteOptions {
    Scalar(ScalarIndexOptions),
    RTree(crate::rtree::RTreeIndexOptions),
}

struct ResolvedScalarConfig<'a> {
    index_type: &'static str,
    index_fields: Vec<&'a DataField>,
    is_array_row: bool,
    records_per_range: i64,
    write_options: ShardWriteOptions,
    resolved_options: HashMap<String, String>,
}

#[derive(Default)]
struct PlannedScalarBuild {
    snapshot: Option<Snapshot>,
    shards: Vec<SortedGlobalIndexShard>,
    replacements: Vec<IndexManifestEntry>,
}

pub(super) struct SortedGlobalIndexBuildBuilder<'a> {
    table: &'a Table,
    index_column: Option<IndexColumns>,
    index_type: String,
    options: HashMap<String, String>,
    partition_filter: Option<Predicate>,
    pub(super) view: Option<GlobalIndexBuildView>,
}

impl<'a> SortedGlobalIndexBuildBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self {
            table,
            index_column: None,
            index_type: BTREE_GLOBAL_INDEX_TYPE.to_string(),
            options: HashMap::new(),
            partition_filter: None,
            view: None,
        }
    }

    /// Select BTree columns in physical tuple-key order.
    pub fn with_index_columns(&mut self, columns: &[&str]) -> &mut Self {
        self.index_column = Some(IndexColumns::Columns(
            columns.iter().map(|column| (*column).to_string()).collect(),
        ));
        self
    }

    pub fn with_index_type(&mut self, index_type: &str) -> &mut Self {
        self.index_type = index_type.to_string();
        self
    }

    pub fn with_options(&mut self, options: HashMap<String, String>) -> &mut Self {
        self.options = options;
        self
    }

    /// Restrict the build to partitions using table-field indices.
    /// Multiple calls combine the partition predicates with AND.
    pub fn with_partition_filter(&mut self, filter: Predicate) -> Result<&mut Self> {
        super::partition_filter::validate_partition_filter(self.table, &filter)?;
        self.partition_filter = Some(match self.partition_filter.take() {
            Some(previous) => Predicate::and(vec![previous, filter]),
            None => filter,
        });
        Ok(self)
    }

    fn new_commit(&self) -> TableCommit {
        TableCommit::new(
            self.table.clone(),
            format!(
                "global-index-{}-create-{}",
                self.index_type,
                uuid::Uuid::new_v4()
            ),
        )
    }

    fn resolve_config(&self) -> Result<ResolvedScalarConfig<'_>> {
        self.table.ensure_not_branch_reference_for_write()?;

        let index_type = normalize_queryable_global_index_type(&self.index_type).ok_or_else(|| {
            Error::Unsupported {
                message: format!(
                    "Scalar global index build only supports index_type => 'btree', 'bitmap', 'multivalue', 'fm', or 'rtree', got '{}'",
                    self.index_type
                ),
            }
        })?;
        if self.options.contains_key("extra_fields") {
            return Err(Error::ConfigInvalid {
                message: "'extra_fields' is supported by centroid vector indexes".into(),
            });
        }
        let index_column = self
            .index_column
            .as_ref()
            .ok_or_else(|| Error::DataInvalid {
                message: "Sorted global index column is required".to_string(),
                source: None,
            })?;

        let mut resolved_options = self.table.schema().options().clone();
        resolved_options.extend(self.options.clone());
        let core_options = CoreOptions::new(&resolved_options);
        validate_build_table(self.table)?;
        let index_fields = resolve_index_fields(self.table, index_column, index_type)?;
        let index_field = index_fields[0];
        let array_keys = if index_type == MULTIVALUE_GLOBAL_INDEX_TYPE {
            array_row_keys(index_field, &resolved_options)?
        } else {
            None
        };
        let is_array_row = array_keys.is_some();
        if !is_array_row {
            for field in &index_fields {
                index_key_type(index_type, field)?;
            }
        }
        let (records_per_range, write_options) = if index_type == RTREE_GLOBAL_INDEX_TYPE {
            (
                core_options.rtree_index_records_per_file()?,
                ShardWriteOptions::RTree(crate::rtree::RTreeIndexOptions::from_options(
                    &resolved_options,
                )?),
            )
        } else {
            (
                core_options.sorted_index_records_per_range()?,
                ShardWriteOptions::Scalar(
                    ScalarIndexOptions::from_options(index_type, &resolved_options)?
                        .with_array_row_keys(array_keys),
                ),
            )
        };

        Ok(ResolvedScalarConfig {
            index_type,
            index_fields,
            is_array_row,
            records_per_range,
            write_options,
            resolved_options,
        })
    }

    async fn plan_with_config(
        &self,
        config: &ResolvedScalarConfig<'_>,
    ) -> Result<PlannedScalarBuild> {
        let view = GlobalIndexBuildView::resolve(self.table, self.view.as_ref()).await?;
        let Some(snapshot) = view.snapshot() else {
            return Ok(PlannedScalarBuild::default());
        };
        let index_type = config.index_type;
        let index_field = config.index_fields[0];
        let extra_field_ids = config
            .index_fields
            .iter()
            .skip(1)
            .map(|field| field.id())
            .collect::<Vec<_>>();
        let extra_field_ids = (!extra_field_ids.is_empty()).then_some(extra_field_ids);

        let manifest_entries = view
            .manifest_entries(self.table, self.partition_filter.as_ref())
            .await?;
        let matches_definition = |entry| {
            matching_index_meta(
                entry,
                index_type,
                index_field.id(),
                extra_field_ids.as_deref(),
            )
            .is_some()
        };
        let stale = if (config.is_array_row || index_type == RTREE_GLOBAL_INDEX_TYPE)
            && self.table.schema().core_options().data_evolution_enabled()
            && CoreOptions::new(&config.resolved_options).global_index_column_update_action()?
                == GlobalIndexColumnUpdateAction::Ignore
        {
            let selected: Vec<_> = view
                .index_entries()
                .iter()
                .filter(|entry| matches_definition(entry))
                .collect();
            super::global_index_freshness::stale_single_column_index_files(
                self.table,
                &manifest_entries,
                &selected,
                index_field,
            )
            .await?
        } else {
            HashSet::new()
        };
        let mut index_schema = GlobalIndexSchema::new(self.table);
        // An explicit build should restore exact lookup coverage. Automatic
        // maintenance keeps legacy shards until an explicit rebuild.
        if self.view.is_none() {
            index_schema.require_bitmap_schema(index_field.id());
        }
        let mut retained_indexes = Vec::new();
        let mut replacements = Vec::new();
        let replacement_filter = self
            .partition_filter
            .as_ref()
            .filter(|_| config.is_array_row)
            .map(|filter| {
                let schema = self.table.schema();
                let mapping = field_idx_to_partition_idx(schema.fields(), schema.partition_keys());
                filter
                    .remap_field_index(&mapping)
                    .map(|predicate| {
                        PartitionFilter::from_predicate(predicate, &schema.partition_fields())
                    })
                    .ok_or_else(|| Error::ConfigInvalid {
                        message: "Partition filter must reference only partition keys".into(),
                    })
            })
            .transpose()?;
        for entry in view.index_entries() {
            if matches_definition(entry)
                && (stale.contains(entry.index_file.file_name.as_str())
                    || !index_schema.compatible(&entry.index_file).await)
            {
                if let Some(filter) = &replacement_filter {
                    if !filter.matches_entry_for_removal(
                        &entry.partition,
                        self.table.schema().partition_keys().len(),
                    )? {
                        retained_indexes.push(entry);
                        continue;
                    }
                }
                replacements.push(entry);
            } else {
                retained_indexes.push(entry);
            }
        }
        let indexed = indexed_row_ranges(
            retained_indexes.iter().copied(),
            index_type,
            index_field.id(),
            extra_field_ids.as_deref(),
        );

        let shards = plan_sorted_index_shards(
            self.table.location(),
            self.table.schema().partition_keys(),
            self.table.schema().fields(),
            &self.table.schema().core_options(),
            snapshot.id(),
            manifest_entries,
            config.records_per_range,
            &indexed,
        )?;
        if shards.is_empty() && !config.is_array_row {
            return Ok(PlannedScalarBuild {
                snapshot: Some(snapshot.clone()),
                ..Default::default()
            });
        }

        validate_existing_index_overlap(
            retained_indexes,
            index_type,
            index_field.id(),
            extra_field_ids.as_deref(),
            &shards
                .iter()
                .map(|shard| RowRange::new(shard.row_range_start, shard.row_range_end))
                .collect::<Vec<_>>(),
        )?;

        // Only ARRAY<ROW> can retire files without rebuilding their bucket.
        if !config.is_array_row && !replacements.is_empty() {
            let buckets: HashSet<_> = shards
                .iter()
                .map(|shard| {
                    (
                        self.partition_key(&shard.partition_bytes),
                        shard.source_bucket,
                    )
                })
                .collect();
            replacements.retain(|entry| {
                buckets.contains(&(self.partition_key(&entry.partition), entry.bucket))
            });
        }
        Ok(PlannedScalarBuild {
            snapshot: Some(snapshot.clone()),
            shards,
            replacements: replacements.into_iter().cloned().collect(),
        })
    }

    fn partition_key<'p>(&self, partition: &'p [u8]) -> &'p [u8] {
        if self.table.schema().partition_keys().is_empty() {
            &[]
        } else {
            partition
        }
    }

    pub(super) async fn plan(&self) -> Result<GlobalIndexBuildPlan> {
        let config = self.resolve_config()?;
        let planned = self.plan_with_config(&config).await?;
        let extra_columns = config.index_fields[1..]
            .iter()
            .map(|field| field.name().to_string())
            .collect();
        Ok(GlobalIndexBuildPlan::new_with_columns(
            self.table,
            planned.snapshot,
            config.index_fields[0].name().into(),
            extra_columns,
            config.index_type.into(),
            self.options.clone(),
            planned.shards.into_iter().map(Into::into).collect(),
        )
        .with_replacements(planned.replacements))
    }

    pub(super) async fn build_planned_shard(
        &self,
        read: &IndexBuildRead,
        shard: &SortedGlobalIndexShard,
    ) -> Result<CommitMessage> {
        let config = self.resolve_config()?;
        if shard.row_range_start / config.records_per_range
            != shard.row_range_end / config.records_per_range
        {
            return Err(Error::DataInvalid {
                message: format!(
                    "Global index build shard row range [{}, {}] crosses shard boundary ({})",
                    shard.row_range_start, shard.row_range_end, config.records_per_range
                ),
                source: None,
            });
        }
        self.build_shard_message(read, shard, &config).await
    }

    async fn build_shard_message(
        &self,
        read: &IndexBuildRead,
        shard: &SortedGlobalIndexShard,
        config: &ResolvedScalarConfig<'_>,
    ) -> Result<CommitMessage> {
        let partition = if self.table.schema().partition_keys().is_empty() {
            BinaryRow::new(0).to_serialized_bytes()
        } else {
            shard.partition_bytes.clone()
        };
        let mut message = CommitMessage::new(partition, shard.source_bucket, vec![]);
        message.new_index_files = self
            .build_index_files(read, shard, &config.index_fields, &config.write_options)
            .await?;
        Ok(message)
    }

    pub(super) async fn prepare(
        &self,
        read: &IndexBuildRead,
    ) -> Result<(Option<i64>, Vec<CommitMessage>)> {
        let config = self.resolve_config()?;
        let planned = self.plan_with_config(&config).await?;
        let mut replaced_by_bucket = HashMap::new();
        for entry in planned.replacements {
            let partition = self.partition_key(&entry.partition).to_vec();
            replaced_by_bucket
                .entry((partition, entry.bucket))
                .or_insert_with(Vec::new)
                .push(entry.index_file);
        }
        let mut messages = Vec::with_capacity(planned.shards.len());
        for shard in planned.shards {
            let mut message = match self.build_shard_message(read, &shard, &config).await {
                Ok(message) => message,
                Err(error) => {
                    // Earlier outputs are private to this preparation; nothing
                    // has been returned to a caller or submitted for commit.
                    let _ = self.new_commit().abort(&messages).await;
                    return Err(error);
                }
            };
            // Retire the old coverage once, together with the new shards in this bucket.
            if !replaced_by_bucket.is_empty() {
                let partition = self.partition_key(&shard.partition_bytes).to_vec();
                message.deleted_index_files = replaced_by_bucket
                    .remove(&(partition, shard.source_bucket))
                    .unwrap_or_default();
            }
            messages.push(message);
        }
        if config.is_array_row {
            // An incompatible file can outlive its source range. Publish its
            // removal even when there is no replacement shard to build.
            for ((partition, bucket), deleted_files) in replaced_by_bucket {
                let partition = if self.table.schema().partition_keys().is_empty() {
                    BinaryRow::new(0).to_serialized_bytes()
                } else {
                    partition
                };
                let mut message = CommitMessage::new(partition, bucket, vec![]);
                message.deleted_index_files = deleted_files;
                messages.push(message);
            }
        }

        Ok((planned.snapshot.as_ref().map(Snapshot::id), messages))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod array_row_tests;

#[cfg(test)]
mod preparation_tests;
