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

use super::BuildIndexer;
use crate::spec::{CoreOptions, DataField, FileKind, IndexManifestEntry};
use crate::table::global_index_build_common::vector::{
    find_index_field as find_vector_index_field,
    validate_vector_field as validate_common_vector_field,
};
use crate::table::Table;
use crate::vindex::pkvector::metric::VectorSearchMetric;
use crate::{Error, Result};

pub(super) fn find_index_field<'a>(table: &'a Table, column: &str) -> Result<&'a DataField> {
    find_vector_index_field(table, column)
}

pub(super) fn validate_vector_field(field: &DataField) -> Result<()> {
    if crate::vindex::multi_vector::embedding_type(field.data_type()).is_some() {
        Ok(())
    } else {
        validate_common_vector_field(field, "vindex")
    }
}

// A mixed-metric index would fail on the first search after commit.
pub(super) async fn validate_incremental_metric<'a>(
    table: &Table,
    indexer: &BuildIndexer,
    field: &DataField,
    entries: impl Iterator<Item = &'a IndexManifestEntry>,
) -> Result<()> {
    let metric = match indexer {
        BuildIndexer::Native(options, _) => {
            VectorSearchMetric::parse(&options.native_options["metric"])?
        }
        BuildIndexer::Custom(indexer) => VectorSearchMetric::from_vindex(indexer.metric()),
    };
    let check = |entry: &IndexManifestEntry, existing: VectorSearchMetric| {
        if existing != metric {
            return Err(Error::ConfigInvalid {
                message: format!(
                    "Cannot change the metric of an existing {} index on {}",
                    entry.index_file.index_type,
                    field.name()
                ),
            });
        }
        Ok(())
    };
    let mut shards = Vec::new();
    for entry in entries {
        let file = &entry.index_file;
        if entry.kind == FileKind::Add
            && file
                .global_index_meta
                .as_ref()
                .is_some_and(|m| m.index_field_id == field.id())
            && CoreOptions::is_vector_index_type(&file.index_type)
        {
            if let Some(meta) = crate::vector_index::RangeMeta::read(file) {
                check(entry, meta.scoring_metric()?)?;
            } else {
                shards.push(entry);
            }
        }
    }
    if shards.is_empty() {
        return Ok(());
    }
    let extra = crate::vector_index::group_files(&mut shards);
    let options = table.schema().core_options();
    let concurrency = options
        .global_index_thread_num()?
        .min(options.global_index_vindex_read_thread_num()?);
    for batch in shards.chunks(concurrency) {
        let metrics = crate::table::vector_search_common::read_shard_metrics(
            table.file_io(),
            table.location().trim_end_matches('/'),
            table.schema().fields(),
            batch,
            &extra,
            |kind| {
                Ok(std::borrow::Cow::Owned(
                    options
                        .vector_index_options(Some(kind), field.name(), true)?
                        .options,
                ))
            },
        )
        .await?;
        for (entry, existing) in batch.iter().zip(metrics) {
            if let Some(existing) = existing {
                check(entry, VectorSearchMetric::from_vindex(existing))?;
            }
        }
    }
    Ok(())
}

pub(super) use crate::table::index_build::vector_validation::*;
