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

//! Change centroid scalar fields without rewriting the router or ANN shards.

use super::centroid::task_error;
use super::centroid_scalar::{parse_fields, ScalarBuild, ScalarSpill};
use super::extraction::{data_split_for_shard_ranges, validate_vector_batch};
use super::planning::plan_vindex_shards;
use super::{validate_vector_field, VindexIndexBuildBuilder};
use crate::spec::{
    CoreOptions, DataEvolutionIndexSourceMeta, DataField, GlobalIndexColumnUpdateAction,
    GlobalIndexMeta, ROW_ID_FIELD_NAME,
};
use crate::table::centroid_index::{
    self, invalid, Batch, BatchRange, Descriptor, Generation, Role, Router, ScalarKind,
};
use crate::table::centroid_scalar::{rows_for_centroid, ScalarPredicate};
use crate::table::global_index_build_common::{
    preparation::{abort_private_outputs, prepare_shards},
    validate_build_table,
    vector::VectorIndexShard,
    GlobalIndexBuildView,
};
use crate::table::source::partition_key;
use crate::table::CommitMessage;
use crate::Result;
use arrow_array::Int64Array;
use futures::TryStreamExt;
use roaring::RoaringTreemap;
use std::collections::HashSet;
use std::sync::Arc;

#[derive(Clone)]
enum Positions<'a> {
    Bitmap(&'a DataField),
    Route(&'a str, Arc<Router>),
}

struct FieldBatch<'a> {
    group: &'a Generation<'a>,
    range: BatchRange,
    batch: &'a Batch<'a>,
    meta: GlobalIndexMeta,
    build: ScalarBuild,
    positions: Positions<'a>,
}

impl VindexIndexBuildBuilder<'_> {
    pub(in crate::table) async fn prepare_centroid_fields(
        &self,
        vector: &DataField,
        add: bool,
    ) -> Result<(Vec<CommitMessage>, usize)> {
        validate_build_table(self.table)?;
        validate_vector_field(vector)?;
        let schema = self.table.schema();
        if !schema.core_options().data_evolution_enabled() {
            return Err(invalid(
                "Centroid scalar fields require a Data Evolution table",
            ));
        }
        let requested = parse_fields(self.table, vector.name(), &self.options)?;
        if requested.is_empty() {
            return Err(invalid("Specify at least one extra field"));
        }
        let mut options = schema.options().clone();
        options.extend(self.options.clone());
        let snapshot = self.table.snapshot_manager().get_latest_snapshot().await?;
        let view = GlobalIndexBuildView::capture(self.table, snapshot).await?;
        let entries = self.selected_index_entries(&view, vector.id())?;
        let groups = centroid_index::group(
            entries
                .iter()
                .filter(|entry| Descriptor::has_scalar_fields(&entry.index_file)),
        )?;
        if groups.is_empty() {
            return Err(invalid(format!(
                "No centroid {} index with scalar fields on column '{}' in the selected partitions",
                self.index_type,
                vector.name()
            )));
        }
        let snapshot_id = view.snapshot().unwrap().id();
        let source =
            DataEvolutionIndexSourceMeta::new_with_schema_id(snapshot_id, schema.id())?.serialize();
        let mut replacements = Vec::new();
        let mut jobs = Vec::new();
        let mut count = 0;
        for group in &groups {
            let router = &group.router.index_file;
            let mut meta = router.global_index_meta.clone().unwrap();
            let mut ids = meta.extra_field_ids.clone().unwrap();
            let mut new_fields = Vec::new();
            for (field, kind) in &requested {
                match group.scalar_fields.get(&field.id()) {
                    Some(old) if old != kind => return Err(invalid(format!(
                        "Centroid field '{}' has index type '{}'. Rebuild the centroid index to change its type.",
                        field.name(), old.name()
                    ))),
                    Some(_) if !add => ids.retain(|id| *id != field.id()),
                    None if add => {
                        ids.push(field.id());
                        new_fields.push((field.clone(), *kind));
                    }
                    _ => {}
                }
            }
            if ids.is_empty() {
                return Err(invalid(
                    "At least one scalar field must remain in each centroid range",
                ));
            }
            if add {
                self.check_field_types(group, &requested, !new_fields.is_empty())
                    .await?;
            }
            if ids.len() == group.scalar_fields.len() {
                continue;
            }
            for id in ids.iter() {
                if !schema.fields().iter().any(|field| field.id() == *id) {
                    return Err(invalid(format!(
                        "Retained scalar field ID {id} is missing. Rebuild the centroid index."
                    )));
                }
            }
            meta.extra_field_ids = Some(ids.clone());
            if let Some(build) = ScalarBuild::from_fields(new_fields, &options)? {
                if group.batches.is_empty() {
                    return Err(centroid_index::no_vectors(&meta));
                }
                if schema.core_options().global_index_column_update_action()?
                    == GlobalIndexColumnUpdateAction::Ignore
                {
                    return Err(invalid(
                        "Centroid scalar fields require THROW_ERROR or DROP_PARTITION_INDEX",
                    ));
                }
                meta.source_meta = Some(source.clone());
                // A text posting omits null and tokenless documents. Only a Bitmap
                // can supply every vector position without reading the vectors.
                let positions =
                    match schema.fields().iter().find(|field| {
                        group.scalar_fields.get(&field.id()) == Some(&ScalarKind::Bitmap)
                    }) {
                        Some(field) => Positions::Bitmap(field),
                        None => Positions::Route(
                            vector.name(),
                            Arc::new(
                                Router::load(
                                    self.table.file_io(),
                                    self.table.location().trim_end_matches('/'),
                                    router,
                                    &group.descriptor,
                                )
                                .await?,
                            ),
                        ),
                    };
                for (&range, batch) in &group.batches {
                    jobs.push(FieldBatch {
                        group,
                        range,
                        batch,
                        meta: meta.clone(),
                        build: build.clone(),
                        positions: positions.clone(),
                    });
                }
            }
            let mut message =
                CommitMessage::new(group.router.partition.clone(), group.router.bucket, vec![]);
            message.check_from_snapshot = Some(snapshot_id);
            for entry in &group.files {
                message.deleted_index_files.push(entry.index_file.clone());
                let mut file = group.extend_file(&entry.index_file, meta.row_range_end)?;
                if let Role::Scalar(id, _) = Descriptor::parse(&file)?.unwrap().role {
                    if !ids.contains(&id) {
                        count += 1;
                        continue;
                    }
                }
                let current = file.global_index_meta.as_mut().unwrap();
                current.extra_field_ids = Some(ids.clone());
                // Both changes check concurrent writes from this scan. Dropping
                // a field must preserve the build schema of each retained file.
                current.source_meta = Some(if add {
                    source.clone()
                } else {
                    let schema_id = centroid_index::source_meta(current)?.source_schema_id();
                    DataEvolutionIndexSourceMeta::new_with_schema_id(snapshot_id, schema_id)?
                        .serialize()
                });
                message.new_index_files.push(file);
            }
            replacements.push(message);
        }
        if !jobs.is_empty() {
            let entries = view
                .manifest_entries(self.table, self.partition_filter.as_ref())
                .await?;
            let mut shards = plan_vindex_shards(
                self.table.location(),
                schema.partition_keys(),
                schema.fields(),
                &schema.core_options(),
                snapshot_id,
                entries,
                i64::MAX,
                &[],
            )?;
            shards.sort_unstable_by_key(|shard| shard.row_range_start);
            let parallelism = CoreOptions::new(&options).global_index_build_parallelism()?;
            // Reused files stay outside prepare_shards so failure cleanup only
            // removes private scalar outputs.
            let prepared = prepare_shards(self.table, jobs, parallelism, |job| {
                Box::pin(self.build_field_batch(job, &shards))
            })
            .await?;
            for (message, ()) in prepared {
                count += message.new_index_files.len();
                replacements.push(message);
            }
        }
        Ok((replacements, count))
    }

    async fn check_field_types(
        &self,
        group: &Generation<'_>,
        requested: &[(DataField, ScalarKind)],
        all: bool,
    ) -> Result<()> {
        let schema = self.table.schema();
        let schemas: HashSet<_> = group
            .batches
            .values()
            .filter_map(|batch| batch.scalar_schema_id)
            .collect();
        for id in schemas {
            if id == schema.id() {
                continue;
            }
            let built = self.table.schema_manager().schema(id).await?;
            for field in schema.fields() {
                if group.scalar_fields.contains_key(&field.id())
                    && (all || requested.iter().any(|(f, _)| f.id() == field.id()))
                    && !built.fields().iter().any(|old| {
                        old.id() == field.id()
                            && old.data_type().equals_ignore_nullable(field.data_type())
                    })
                {
                    return Err(invalid(format!(
                        "Scalar field '{}' has changed type. Rebuild the centroid index.",
                        field.name()
                    )));
                }
            }
        }
        Ok(())
    }

    async fn build_field_batch(
        &self,
        job: FieldBatch<'_>,
        shards: &[VectorIndexShard],
    ) -> Result<Option<(CommitMessage, ())>> {
        let FieldBatch {
            group,
            range,
            batch,
            meta,
            build,
            positions,
        } = job;
        let rows = range.row_range(&meta)?;
        let index = shards.partition_point(|shard| shard.row_range_end < rows.from());
        let shard = shards
            .get(index)
            .filter(|shard| {
                shard.row_range_start <= rows.from()
                    && rows.to() <= shard.row_range_end
                    && partition_key(&shard.partition_bytes)
                        == partition_key(&group.router.partition)
            })
            .ok_or_else(|| invalid("Missing source rows for centroid scalar fields"))?;
        let mut projection: Vec<_> = build.fields().map(DataField::name).collect();
        projection.push(ROW_ID_FIELD_NAME);
        let (mut encoded, routing) = match positions {
            Positions::Bitmap(field) => (
                ScalarPredicate::all_positions(field)
                    .matching(self.table, batch, range.size as u64)
                    .await?,
                None,
            ),
            Positions::Route(column, router) => {
                projection.push(column);
                (RoaringTreemap::new(), Some((column, router)))
            }
        };
        let split = data_split_for_shard_ranges(shard, vec![rows.clone()])?;
        let read = self
            .table
            .new_read_builder()
            .with_projection(&projection)?
            .new_read()?;
        let mut stream = read.to_arrow(&[split])?;
        let mut spill = ScalarSpill::new()?;
        let mut next = rows.from();
        while let Some(data) = stream.try_next().await? {
            if let Some((column, router)) = &routing {
                let dim = router.model.dimension();
                let vectors = validate_vector_batch(&data, column, dim, &mut next)?;
                let router = Arc::clone(router);
                let start = rows.from();
                encoded = tokio::task::spawn_blocking(move || {
                    for (&id, vector) in
                        vectors.row_ids.iter().zip(vectors.values.chunks_exact(dim))
                    {
                        let centroid = router
                            .model
                            .assign_centroid(vector)
                            .map_err(centroid_index::router_error)?;
                        let position = (centroid as i64)
                            .checked_mul(range.size)
                            .and_then(|base| base.checked_add(id - start))
                            .ok_or_else(|| invalid("Centroid scalar position overflow"))?;
                        encoded.insert(position as u64);
                    }
                    Ok::<_, crate::Error>(encoded)
                })
                .await
                .map_err(task_error)??;
            } else {
                let ids = data
                    .column_by_name(ROW_ID_FIELD_NAME)
                    .and_then(|array| array.as_any().downcast_ref::<Int64Array>())
                    .ok_or_else(|| invalid("Expected Int64 _ROW_ID for centroid scalar fields"))?;
                for id in ids {
                    if id != Some(next) {
                        return Err(invalid("Unexpected _ROW_ID for centroid scalar fields"));
                    }
                    next += 1;
                }
            }
            spill
                .record(&build, &data, routing.as_ref().map(|(column, _)| *column))
                .await?;
        }
        if next - rows.from() != range.size || encoded.len() != batch.vector_count {
            return Err(invalid(
                "Centroid scalar positions do not cover the indexed vectors",
            ));
        }
        let mut spill = spill.finish().await?;
        let counts: Vec<_> = batch
            .shards
            .iter()
            .map(|(&id, file)| (id, file.index_file.row_count))
            .collect();
        let writers = tokio::task::spawn_blocking(move || {
            let mut writers = build.writers()?;
            for (id, count) in counts {
                let relative = rows_for_centroid(&encoded, range.size as u64, id);
                if relative.len() != count as u64 {
                    return Err(invalid("Centroid scalar position count differs from shard"));
                }
                let base = (id as i64)
                    .checked_mul(range.size)
                    .ok_or_else(|| invalid("Centroid scalar position overflow"))?;
                spill.add_rows(&mut writers, relative.iter().map(|id| Ok(id as i64)), base)?;
            }
            Ok::<_, crate::Error>(writers)
        })
        .await
        .map_err(task_error)??;
        let mut message =
            CommitMessage::new(group.router.partition.clone(), group.router.bucket, vec![]);
        message.check_from_snapshot = Some(shard.snapshot_id);
        if let Err(err) = self
            .write_scalar_files(
                &meta,
                range,
                batch.vector_count as i64,
                writers,
                &mut message.new_index_files,
            )
            .await
        {
            abort_private_outputs(self.table, &[message]).await;
            return Err(err);
        }
        Ok(Some((message, ())))
    }
}
