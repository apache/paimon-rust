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

use super::centroid::{CentroidBuild, CentroidBuildOptions};
use super::centroid_scalar::ScalarBuild;
use super::planning::plan_vindex_shards;
use super::VindexIndexBuildBuilder;
use crate::spec::{CoreOptions, DataField, IndexFileMeta, Snapshot};
use crate::table::centroid_index::{self, Descriptor, Generation, Role, Router};
use crate::table::global_index_build_common::{
    preparation::prepare_shards, validate_build_table, vector::VectorIndexShard,
    GlobalIndexBuildView,
};
use crate::table::{merge_row_ranges, CommitMessage, RowRange};
use crate::vindex::VindexVectorIndexOptions;
use crate::Result;
use std::collections::{BTreeMap, HashMap};

impl VindexIndexBuildBuilder<'_> {
    pub(in crate::table) async fn prepare_centroid_append(
        &self,
        field: &DataField,
        snapshot: Option<Snapshot>,
    ) -> Result<(Vec<CommitMessage>, usize)> {
        validate_build_table(self.table)?;
        let schema = self.table.schema();
        let (options, indexer, layout) = self.resolve_options(field, true)?;
        let super::BuildIndexer::Native(native, _) = indexer else {
            unreachable!("centroid append requires a built-in index");
        };
        let layout = layout.expect("append requests centroid sharding");
        layout.validate_table(self.table)?;
        let core_options = CoreOptions::new(&options);
        // Java validates the split size and combines adjacent splits into one batch.
        core_options.global_index_row_count_per_shard()?;
        let parallelism = core_options.global_index_build_parallelism()?;
        let view = GlobalIndexBuildView::capture(self.table, snapshot).await?;
        let existing = self.selected_index_entries(&view, field.id())?;
        let mut by_partition = HashMap::<_, BTreeMap<_, _>>::new();
        let partitioned = !schema.partition_keys().is_empty();
        for group in centroid_index::group(&existing)? {
            let meta = group.router.index_file.global_index_meta.as_ref().unwrap();
            let groups = by_partition
                .entry(partition_key(partitioned, &group.router.partition))
                .or_default();
            if groups.insert(meta.row_range_end, group).is_some() {
                return Err(centroid_index::invalid("Conflicting centroid index ranges"));
            }
        }
        if by_partition.is_empty() {
            return Err(centroid_index::invalid(format!(
                "No centroid {} index on column '{}' in the selected partitions",
                self.index_type,
                field.name()
            )));
        }
        let snapshot = view.snapshot().expect("existing indexes have a snapshot");
        // Row IDs are table-wide. Existing range indexes also cover their rows.
        let covered = merge_row_ranges(
            existing
                .iter()
                .filter_map(|entry| entry.index_file.global_index_meta.as_ref())
                .map(|meta| RowRange::new(meta.row_range_start, meta.row_range_end))
                .collect(),
        );
        let entries = view
            .manifest_entries(self.table, self.partition_filter.as_ref())
            .await?
            .into_iter()
            .filter(|entry| {
                entry.file().first_row_id.is_some()
                    && by_partition.contains_key(partition_key(partitioned, entry.partition()))
                    && entry.file().row_id_range().is_none_or(|(start, end)| {
                        let candidate = covered.partition_point(|range| range.to() < start);
                        covered
                            .get(candidate)
                            .is_none_or(|range| range.from() > start || range.to() < end)
                    })
            })
            .collect();
        let shards = plan_vindex_shards(
            self.table.location(),
            schema.partition_keys(),
            schema.fields(),
            &schema.core_options(),
            snapshot.id(),
            entries,
            i64::MAX,
            &covered,
        )?;
        let prepared = prepare_shards(self.table, shards, parallelism, |shard| {
            let groups = &by_partition[partition_key(partitioned, &shard.partition_bytes)];
            let (_, template) = groups
                .range(..shard.row_range_start)
                .next_back()
                .or_else(|| groups.first_key_value())
                .unwrap();
            Box::pin(self.build_appended_batch(
                shard,
                field,
                template,
                &options,
                layout.clone(),
                native.clone(),
            ))
        })
        .await?;

        let mut count = 0;
        let messages = prepared
            .into_iter()
            .map(|(mut message, retained)| {
                count += message.new_index_files.len();
                message.new_index_files.extend(retained);
                message
            })
            .collect();
        Ok((messages, count))
    }

    async fn build_appended_batch(
        &self,
        shard: VectorIndexShard,
        field: &DataField,
        template: &Generation<'_>,
        options: &HashMap<String, String>,
        mut layout: CentroidBuildOptions,
        mut native: VindexVectorIndexOptions,
    ) -> Result<Option<(CommitMessage, Vec<IndexFileMeta>)>> {
        let router_file = &template.router.index_file;
        let router_meta = router_file.global_index_meta.as_ref().unwrap();
        let adjacent = router_meta.row_range_end.checked_add(1) == Some(shard.row_range_start);
        let fields = router_meta
            .extra_field_ids
            .iter()
            .flatten()
            .map(|id| {
                self.table
                    .schema()
                    .fields()
                    .iter()
                    .find(|field| field.id() == *id)
                    .cloned()
                    .map(|field| (field, template.scalar_fields[id]))
                    .ok_or_else(|| {
                        centroid_index::invalid(format!("Missing centroid scalar field {id}"))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        layout.scalars = ScalarBuild::from_fields(fields, options)?;
        layout.validate_table(self.table)?;

        let router = if template.descriptor.role == Role::Router(0) {
            None
        } else {
            Some(
                Router::load(
                    self.table.file_io(),
                    self.table.location().trim_end_matches('/'),
                    router_file,
                    &template.descriptor,
                )
                .await?,
            )
        };
        native.bind_router(
            template.descriptor.router_metric()?,
            router.as_ref().map(|router| router.model.dimension()),
        );
        let mut meta =
            self.centroid_build_meta(&shard, field.id(), router_meta.extra_field_ids.clone())?;
        let mut retained = Vec::new();
        let mut replaced = Vec::new();
        if adjacent {
            meta.row_range_start = router_meta.row_range_start;
            for entry in &template.files {
                retained.push(template.extend_file(&entry.index_file, shard.row_range_end)?);
                replaced.push(entry.index_file.clone());
            }
        }
        let build = CentroidBuild {
            options: native,
            layout,
            meta,
            router,
            previous_router_source: adjacent.then(|| router_meta.source_meta.clone().unwrap()),
        };
        let mut message = self
            .build_centroid_index(&shard, field.name(), build)
            .await?;
        message.check_from_snapshot = Some(shard.snapshot_id);
        if adjacent {
            message.partition.clone_from(&template.router.partition);
            message.bucket = template.router.bucket;
            message.deleted_index_files = replaced;
            if message.new_index_files.iter().any(Descriptor::is_router) {
                retained.retain(|file| !Descriptor::is_router(file));
            }
        }
        // The preparation helper can abort newly written files. Attach reused
        // files to the ADDs only after every batch finishes successfully.
        Ok(Some((message, retained)))
    }
}

fn partition_key(partitioned: bool, bytes: &[u8]) -> &[u8] {
    if partitioned {
        bytes
    } else {
        &[]
    }
}
