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

use super::centroid_scalar::{ScalarBuild, ScalarSpill, ScalarSpillReader, ScalarWriter};
use super::extraction::data_split_for_shard;
use super::validation::checked_training_vector_count;
use super::VindexIndexBuildBuilder;
use crate::spec::{
    DataEvolutionIndexSourceMeta, FileKind, GlobalIndexMeta, IndexFileMeta, IndexManifestEntry,
    ROW_ID_FIELD_NAME,
};
use crate::table::centroid_index::{self, BatchRange, Descriptor, Role, Router};
use crate::table::global_index_build_common::{vector::VectorIndexShard, GlobalIndexBuildView};
use crate::table::index_build::{
    vector::{serialize_writer, VectorSpill},
    IndexFileWriter, IndexPayload,
};
use crate::table::index_file_path::{new_global_index_file_name, IndexFileLocation};
use crate::table::partition_filter::PartitionFilter;
use crate::table::{CommitMessage, RowRange, Table};
use crate::vindex::VindexVectorIndexOptions;
use crate::{Error, Result};
use bytes::Bytes;
use futures::TryStreamExt;
use paimon_vindex_core::index::{CentroidRouter, VectorIndexConfig, VectorIndexWriter};
use std::collections::HashMap;

#[derive(Clone)]
pub(in crate::table) struct CentroidBuildOptions {
    nlist: String,
    max_points_per_centroid: Option<String>,
    pub(super) scalars: Option<ScalarBuild>,
}

pub(super) struct CentroidBuild {
    pub(super) options: VindexVectorIndexOptions,
    pub(super) layout: CentroidBuildOptions,
    pub(super) meta: GlobalIndexMeta,
    pub(super) router: Option<Router>,
    /// The original source snapshot also covers all-null spans in an extension.
    pub(super) previous_router_source: Option<Vec<u8>>,
}

impl CentroidBuildOptions {
    pub(in crate::table) fn resolve(
        table: &HashMap<String, String>,
        defaults: &HashMap<String, String>,
        user: &HashMap<String, String>,
        kind: &str,
        column: &str,
    ) -> Result<Option<Self>> {
        let option = |key: &str| {
            let field_key = format!("fields.{column}.{key}");
            let type_key = format!("{kind}.{key}");
            [(user, Some(key)), (defaults, Some(key)), (table, None)]
                .into_iter()
                .find_map(|(source, bare_key)| {
                    source
                        .get(&field_key)
                        .or_else(|| source.get(&type_key))
                        .or_else(|| bare_key.and_then(|key| source.get(key)))
                })
        };
        match option("sharding").map(|value| value.trim()) {
            None | Some("range") => Ok(None),
            Some("centroid") => {
                let nlist = option("centroid.nlist").map_or("auto", |value| value.trim());
                if nlist != "auto" && nlist.parse::<i32>().ok().is_none_or(|n| n <= 0) {
                    return Err(centroid_index::invalid(
                        "'centroid.nlist' must be a positive integer or 'auto'",
                    ));
                }
                let max_points_per_centroid = option("ivf.train.max-points-per-centroid").cloned();
                Ok(Some(Self {
                    nlist: nlist.into(),
                    max_points_per_centroid,
                    scalars: None,
                }))
            }
            Some(value) => Err(centroid_index::invalid(format!(
                "Invalid vector sharding mode '{value}', expected 'range' or 'centroid'"
            ))),
        }
    }

    pub(super) fn validate_table(&self, table: &Table) -> Result<()> {
        if !table.schema().core_options().data_evolution_enabled() {
            return Err(centroid_index::invalid(
                "Centroid sharding requires a Data Evolution table",
            ));
        }
        if self.scalars.is_some()
            && table
                .schema()
                .core_options()
                .global_index_column_update_action()?
                == crate::spec::GlobalIndexColumnUpdateAction::Ignore
        {
            return Err(centroid_index::invalid(
                "Centroid scalar fields require THROW_ERROR or DROP_PARTITION_INDEX",
            ));
        }
        Ok(())
    }

    fn router_config(
        &self,
        local: &VindexVectorIndexOptions,
        count: usize,
    ) -> Result<VectorIndexConfig> {
        let native = &local.native_options;
        let mut options = HashMap::from([
            ("index.type".into(), "ivf_flat".into()),
            ("dimension".into(), local.dimension().to_string()),
            ("metric".into(), native["metric"].clone()),
            ("ivf.coarse-assignment".into(), "exact".into()),
            ("nlist".into(), self.nlist.clone()),
            (
                "expected-vector-count".into(),
                native
                    .get("expected-vector-count")
                    .cloned()
                    .unwrap_or_else(|| count.to_string()),
            ),
        ]);
        if let Some(points) = &self.max_points_per_centroid {
            options.insert("ivf.train.max-points-per-centroid".into(), points.clone());
        }
        VectorIndexConfig::from_options(&options).map_err(|error| Error::ConfigInvalid {
            message: format!("Invalid centroid router options: {error}"),
        })
    }
}

impl VindexIndexBuildBuilder<'_> {
    pub(super) fn selected_index_entries(
        &self,
        view: &GlobalIndexBuildView,
        field_id: i32,
    ) -> Result<Vec<IndexManifestEntry>> {
        let partition_filter = self
            .partition_filter
            .as_ref()
            .map(|predicate| {
                let mapping = crate::spec::field_idx_to_partition_idx(
                    self.table.schema().fields(),
                    self.table.schema().partition_keys(),
                );
                let predicate = predicate.remap_field_index(&mapping).ok_or_else(|| {
                    centroid_index::invalid("Cannot map centroid build filter to partition fields")
                })?;
                Ok::<_, Error>(PartitionFilter::from_predicate(
                    predicate,
                    &self.table.schema().partition_fields(),
                ))
            })
            .transpose()?;
        let mut replacements = vec![];
        for entry in view.index_entries() {
            if entry.kind != FileKind::Add
                || entry.index_file.index_type != self.index_type
                || entry
                    .index_file
                    .global_index_meta
                    .as_ref()
                    .is_none_or(|meta| meta.index_field_id != field_id)
            {
                continue;
            }
            if let Some(filter) = &partition_filter {
                if !filter.matches_entry_for_removal(
                    &entry.partition,
                    self.table.schema().partition_keys().len(),
                )? {
                    continue;
                }
            }
            replacements.push(entry.clone());
        }
        Ok(replacements)
    }

    pub(super) async fn build_centroid_index(
        &self,
        shard: &VectorIndexShard,
        column: &str,
        build: CentroidBuild,
    ) -> Result<CommitMessage> {
        let mut read_builder = self.table.new_read_builder();
        let mut projection = vec![column, ROW_ID_FIELD_NAME];
        if let Some(scalars) = &build.layout.scalars {
            projection.extend(scalars.fields().map(|field| field.name()));
        }
        read_builder.with_projection(&projection)?;
        let read = read_builder.new_read()?;
        let mut batches = read.to_arrow(&[data_split_for_shard(shard)?])?;
        let mut spill = VectorSpill::new(
            RowRange::new(shard.row_range_start, shard.row_range_end),
            build.options.dimension(),
        )?;
        let mut scalar_spill = build
            .layout
            .scalars
            .as_ref()
            .map(|_| ScalarSpill::new())
            .transpose()?;
        while let Some(batch) = batches.try_next().await? {
            spill.push_batch(&batch, column, false).await?;
            if let (Some(scalars), Some(scalar_spill)) = (&build.layout.scalars, &mut scalar_spill)
            {
                scalar_spill.record(scalars, &batch, Some(column)).await?;
            }
        }
        let scalar_spill = match scalar_spill {
            Some(spill) => Some(spill.finish().await?),
            None => None,
        };

        let batch = BatchRange::new(
            shard.row_range_start - build.meta.row_range_start,
            shard.row_range_end - shard.row_range_start + 1,
        )?;
        let mut message = CommitMessage::new(shard.partition_bytes.clone(), 0, vec![]);
        let outcome = self
            .write_centroid_generation(
                build,
                batch,
                spill,
                scalar_spill,
                &mut message.new_index_files,
            )
            .await;
        if let Err(error) = outcome {
            super::super::global_index_build_common::preparation::abort_private_outputs(
                self.table,
                &[message],
            )
            .await;
            return Err(error);
        }
        Ok(message)
    }

    async fn write_centroid_generation(
        &self,
        build: CentroidBuild,
        batch: BatchRange,
        spill: VectorSpill,
        scalar_spill: Option<ScalarSpillReader>,
        files: &mut Vec<IndexFileMeta>,
    ) -> Result<()> {
        let CentroidBuild {
            options,
            layout,
            mut meta,
            router,
            previous_router_source,
        } = build;
        let metric = options.native_options["metric"].as_bytes();
        let extending = previous_router_source.is_some();
        let reuse_router = extending && router.is_some();
        let (nlist, model_file) = if let Some(mut spill) = spill.finish().await? {
            let vector_count = spill.vector_count();
            let config = if router.is_none() {
                Some(layout.router_config(&options, vector_count)?)
            } else {
                None
            };
            let routing_metric = router
                .as_ref()
                .map(|router| router.metric)
                .unwrap_or_else(|| config.as_ref().unwrap().resolved().metric);
            let stores_local_nlist =
                centroid_index::stores_local_nlist(&self.index_type, routing_metric);
            let ratio = options.train_sample_ratio;
            let (router, mut routed, mut scalar_rows) = tokio::task::spawn_blocking(move || {
                let router = match router {
                    Some(router) => router.model,
                    None => {
                        CentroidRouter::from_training(spill.train_router(config.unwrap(), ratio)?)
                            .map_err(centroid_index::router_error)?
                    }
                };
                let routed = spill.route(router.nlist(), |vector| {
                    router
                        .assign_centroid(vector)
                        .map_err(centroid_index::router_error)
                })?;
                let scalar_rows =
                    scalar_spill.zip(layout.scalars.map(ScalarBuild::writers).transpose()?);
                Ok::<_, Error>((router, routed, scalar_rows))
            })
            .await
            .map_err(task_error)??;
            for id in 0..router.nlist() {
                let (next_routed, next_scalar_rows, rows) =
                    tokio::task::spawn_blocking(move || {
                        let mut rows = routed.partition(id)?;
                        if let (Some(rows), Some((spill, writers))) =
                            (rows.as_mut(), scalar_rows.as_mut())
                        {
                            let base = (id as i64).checked_mul(batch.size).ok_or_else(|| {
                                centroid_index::invalid("Centroid scalar position overflow")
                            })?;
                            spill.add_rows(writers, rows.local_row_ids()?, base)?;
                        }
                        Ok::<_, Error>((routed, scalar_rows, rows))
                    })
                    .await
                    .map_err(task_error)??;
                routed = next_routed;
                scalar_rows = next_scalar_rows;
                let Some(rows) = rows else {
                    continue;
                };
                let count = rows.vector_count();
                let mut local = options.clone();
                local
                    .native_options
                    .insert("expected-vector-count".into(), count.to_string());
                if let Some(nlist) = local.native_options.get_mut("nlist") {
                    if let Ok(requested) = nlist.trim().parse::<usize>() {
                        let samples =
                            checked_training_vector_count(count, local.train_sample_ratio)?;
                        *nlist = requested.min(samples).to_string();
                    }
                }
                let writer = rows.train(&local, false).await?.writer;
                let local_nlist = if stores_local_nlist {
                    let nlist = match &writer {
                        VectorIndexWriter::IvfFlat(index) => index.nlist,
                        VectorIndexWriter::IvfPq(index) => index.nlist,
                        _ => unreachable!("local nlist is stored only for IVF-FLAT and IVF-PQ"),
                    };
                    Some(
                        i32::try_from(nlist)
                            .map_err(|_| {
                                centroid_index::invalid("Centroid shard nlist is too large")
                            })?
                            .to_be_bytes(),
                    )
                } else {
                    None
                };
                files.push(
                    self.write_centroid_file(
                        &meta,
                        Descriptor {
                            role: Role::Shard(id),
                            batch: Some(batch),
                            payload: local_nlist.as_ref().map(|bytes| bytes.as_slice()),
                        },
                        count as i64,
                        Some(writer),
                        Bytes::new(),
                    )
                    .await?,
                );
            }
            if let Some((_, writers)) = scalar_rows {
                self.write_scalar_files(&meta, batch, vector_count as i64, writers, files)
                    .await?;
            }
            if reuse_router {
                return Ok(());
            }
            (router.nlist(), Bytes::from(router.serialize()))
        } else {
            if extending {
                return Ok(());
            }
            if layout.scalars.is_some() {
                return Err(centroid_index::no_vectors(&meta));
            }
            match router {
                Some(router) => (router.model.nlist(), Bytes::from(router.model.serialize())),
                None => (0, Bytes::new()),
            }
        };
        if extending {
            meta.source_meta = previous_router_source;
        }
        files.push(
            self.write_centroid_file(
                &meta,
                Descriptor {
                    role: Role::Router(nlist),
                    batch: None,
                    payload: Some(metric),
                },
                0,
                None,
                model_file,
            )
            .await?,
        );
        Ok(())
    }

    pub(super) async fn write_scalar_files(
        &self,
        meta: &GlobalIndexMeta,
        batch: BatchRange,
        row_count: i64,
        writers: Vec<ScalarWriter>,
        files: &mut Vec<IndexFileMeta>,
    ) -> Result<()> {
        for writer in writers {
            let name = new_global_index_file_name(writer.kind().name());
            let file = self
                .centroid_file_writer(meta.clone(), name)
                .await?
                .write(self.table, |output| async move {
                    writer.write(output, row_count, batch).await.map(Some)
                })
                .await?
                .expect("centroid scalar index always writes a payload");
            files.push(file);
        }
        Ok(())
    }

    async fn write_centroid_file(
        &self,
        meta: &GlobalIndexMeta,
        descriptor: Descriptor<'_>,
        row_count: i64,
        writer: Option<VectorIndexWriter>,
        bytes: Bytes,
    ) -> Result<IndexFileMeta> {
        let prefix = format!("vector-{}", self.index_type);
        let file_name = if matches!(descriptor.role, Role::Router(_)) {
            format!(
                "{prefix}-global-index-training-model-{}.index",
                uuid::Uuid::new_v4()
            )
        } else {
            new_global_index_file_name(&prefix)
        };
        let index_meta = descriptor.encode()?;
        self.centroid_file_writer(meta.clone(), file_name)
            .await?
            .write(self.table, |output| async move {
                match writer {
                    Some(writer) => serialize_writer(writer, output).await?,
                    None => output.write(bytes).await?,
                }
                Ok(Some(IndexPayload {
                    row_count,
                    index_meta,
                }))
            })
            .await
            .map(|result| result.expect("centroid index always writes a payload"))
    }
    pub(super) fn centroid_build_meta(
        &self,
        shard: &VectorIndexShard,
        field_id: i32,
        extra_field_ids: Option<Vec<i32>>,
    ) -> Result<GlobalIndexMeta> {
        Ok(GlobalIndexMeta {
            row_range_start: shard.row_range_start,
            row_range_end: shard.row_range_end,
            index_field_id: field_id,
            extra_field_ids,
            source_meta: Some(
                DataEvolutionIndexSourceMeta::new_with_schema_id(
                    shard.snapshot_id,
                    self.table.schema().id(),
                )?
                .serialize(),
            ),
            index_meta: None,
        })
    }

    async fn centroid_file_writer(
        &self,
        meta: GlobalIndexMeta,
        file_name: String,
    ) -> Result<IndexFileWriter> {
        IndexFileWriter::new(
            self.table,
            &self.index_type,
            file_name,
            IndexFileLocation::Global {
                table_path: self.table.location().trim_end_matches('/'),
            },
            "",
            meta,
        )
        .await
    }
}

pub(super) fn task_error(error: tokio::task::JoinError) -> Error {
    Error::UnexpectedError {
        message: format!("Centroid index build task failed: {error}"),
        source: Some(Box::new(error)),
    }
}
