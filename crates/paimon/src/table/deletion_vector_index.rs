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

//! Deletion-vector index I/O shared by table writers and compaction.

use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use indexmap::IndexMap;
use roaring::RoaringBitmap;
use uuid::Uuid;

use crate::deletion_vector::{DeletionVector, DeletionVectorFactory};
use crate::spec::avro::DvReadMode;
use crate::spec::{
    bucket_path, BinaryRow, CoreOptions, DeletionVectorMeta, FileKind, IndexFileMeta,
    IndexManifest, IndexManifestEntry, PartitionComputer, Snapshot, EMPTY_BINARY_ROW,
};
use crate::table::index_file_path::IndexFileLocation;
use crate::table::Table;
use crate::Result;

const DELETION_VECTORS_INDEX_TYPE: &str = "DELETION_VECTORS";
const DELETION_VECTORS_INDEX_VERSION_V1: u8 = 1;
const MANIFEST_DIR: &str = "manifest";

#[cfg(test)]
mod tests;

/// One bucket's deletion-vector location, owning the strings the shared resolver
/// borrows. Built once per bucket so the read that merges existing vectors and the
/// write that follows it cannot disagree about where the file goes.
struct DeletionVectorLayout {
    table_path: String,
    relative_bucket_path: String,
    bucket_path: String,
    index_file_in_data_file_dir: bool,
}

impl DeletionVectorLayout {
    fn location(&self) -> IndexFileLocation<'_> {
        IndexFileLocation::BucketLocal {
            table_path: &self.table_path,
            bucket_path: &self.bucket_path,
            index_file_in_data_file_dir: self.index_file_in_data_file_dir,
        }
    }
}

/// Where this bucket's deletion vectors live. A deletion vector is an index
/// file, so it sits beside the bucket's data files when the table keeps index
/// files there, and under the table `index/` directory otherwise. Reads and
/// writes both go through this, so a file written here is found again.
fn deletion_vector_layout(
    table: &Table,
    partition: &[u8],
    bucket: i32,
) -> Result<DeletionVectorLayout> {
    let schema = table.schema();
    let partition_keys = schema.partition_keys();
    let core_options = CoreOptions::new(schema.options());
    let computer = if partition_keys.is_empty() {
        None
    } else {
        Some(PartitionComputer::new(
            partition_keys,
            schema.fields(),
            core_options.partition_default_name(),
            core_options.legacy_partition_name(),
        )?)
    };
    let partition_row = if computer.is_some() {
        BinaryRow::from_serialized_bytes(partition)?
    } else {
        EMPTY_BINARY_ROW
    };
    let partition_path = match &computer {
        Some(computer) => computer.generate_partition_path(&partition_row)?,
        None => String::new(),
    };
    Ok(DeletionVectorLayout {
        relative_bucket_path: crate::spec::relative_bucket_path(
            &partition_path,
            bucket,
            core_options.data_file_path_directory(),
        ),
        table_path: table.location().trim_end_matches('/').to_string(),
        bucket_path: bucket_path(
            &table.data_file_location(),
            computer.as_ref(),
            &partition_row,
            bucket,
        )?,
        index_file_in_data_file_dir: core_options.index_file_in_data_file_dir(),
    })
}

/// Read selected containers in a bucket, retaining every range in each container.
/// `selected_files` filters containers by the data files they reference.
pub(super) async fn read_bucket(
    table: &Table,
    partition: &[u8],
    bucket: i32,
    snapshot: &Snapshot,
    selected_files: Option<&HashSet<String>>,
) -> Result<(IndexMap<String, DeletionVector>, Vec<IndexFileMeta>)> {
    let Some(index_manifest_name) = snapshot.index_manifest() else {
        return Ok((IndexMap::new(), Vec::new()));
    };
    let manifest_path = format!(
        "{}/{MANIFEST_DIR}/{}",
        table.location().trim_end_matches('/'),
        index_manifest_name
    );
    let index_entries = IndexManifest::read_filtered(
        table.file_io(),
        &manifest_path,
        true,
        DvReadMode::FilterByLocation,
        |candidate| {
            Ok(candidate.bucket == bucket
                && candidate.partition == partition
                && candidate.index_type == DELETION_VECTORS_INDEX_TYPE)
        },
    )
    .await?;
    let containers = index_entries
        .into_iter()
        .filter(|entry| {
            selected_files.is_none_or(|files| {
                entry
                    .index_file
                    .deletion_vectors_ranges
                    .as_ref()
                    .is_some_and(|ranges| ranges.keys().any(|name| files.contains(name)))
            })
        })
        .collect::<Vec<_>>();
    let bitmaps = read_vectors(table, partition, bucket, &containers).await?;
    let deleted_index_files = containers
        .into_iter()
        .map(|entry| entry.index_file)
        .collect();
    Ok((bitmaps, deleted_index_files))
}

/// Decode already selected containers without rereading their index manifest.
pub(super) async fn read_containers(
    table: &Table,
    partition: &[u8],
    bucket: i32,
    containers: &[IndexManifestEntry],
) -> Result<IndexMap<String, RoaringBitmap>> {
    read_vectors(table, partition, bucket, containers)
        .await?
        .into_iter()
        .map(|(name, vector)| Ok((name, vector.to_bitmap()?)))
        .collect()
}

pub(super) async fn read_vectors(
    table: &Table,
    partition: &[u8],
    bucket: i32,
    containers: &[IndexManifestEntry],
) -> Result<IndexMap<String, DeletionVector>> {
    let layout = deletion_vector_layout(table, partition, bucket)?;
    let mut bitmaps = IndexMap::new();
    for entry in containers {
        let Some(ranges) = entry.index_file.deletion_vectors_ranges.as_ref() else {
            continue;
        };
        let index_path = layout.location().resolve(
            &entry.index_file.file_name,
            entry.index_file.external_path.as_deref(),
        );
        for (data_file_name, meta) in ranges {
            let deletion_file = crate::DeletionFile::new(
                index_path.clone(),
                meta.offset as i64,
                meta.length as i64,
                meta.cardinality,
            );
            let bitmap = DeletionVectorFactory::read(table.file_io(), &deletion_file).await?;
            bitmaps.insert(data_file_name.clone(), bitmap);
        }
    }

    Ok(bitmaps)
}

/// An index may omit positions deleted in its captured snapshot. Those
/// positions must remain deleted when publishing that index: a concurrent
/// rollback can restore masks without changing any source data-file metadata.
/// New deletions and immutable-container repacking remain safe. Both manifests
/// are supplied by the commit attempt, so this never rereads index manifests.
pub(super) async fn validate_source_deletion_growth(
    table: &Table,
    captured: &[IndexManifestEntry],
    current: &[IndexManifestEntry],
    sources: HashSet<(Vec<u8>, i32, String)>,
) -> Result<()> {
    type Source = (Vec<u8>, i32, String);
    type Reference<'a> = (&'a IndexFileMeta, &'a DeletionVectorMeta);

    fn references<'a>(
        table: &Table,
        entries: &'a [IndexManifestEntry],
        sources: &HashSet<Source>,
    ) -> Result<HashMap<Source, Reference<'a>>> {
        let mut result = HashMap::new();
        for entry in entries.iter().filter(|entry| {
            entry.kind == FileKind::Add
                && entry.index_file.index_type == DELETION_VECTORS_INDEX_TYPE
        }) {
            let partition = if table.schema().partition_keys().is_empty() {
                vec![]
            } else {
                entry.partition.clone()
            };
            for (name, meta) in entry.index_file.deletion_vectors_ranges.iter().flatten() {
                let source = (partition.clone(), entry.bucket, name.clone());
                if sources.contains(&source)
                    && result.insert(source, (&entry.index_file, meta)).is_some()
                {
                    return Err(crate::Error::DataInvalid {
                        message: "Multiple deletion vectors reference one index source".into(),
                        source: None,
                    });
                }
            }
        }
        Ok(result)
    }

    async fn bitmap(
        table: &Table,
        source: &Source,
        reference: Reference<'_>,
    ) -> Result<DeletionVector> {
        let (file, meta) = reference;
        let path = file_path(table, &source.0, source.1, file)?;
        let deletion_file = crate::DeletionFile::new(
            path,
            i64::from(meta.offset),
            i64::from(meta.length),
            meta.cardinality,
        );
        DeletionVectorFactory::read(table.file_io(), &deletion_file).await
    }

    if sources.is_empty() {
        return Ok(());
    }
    let sources = sources
        .into_iter()
        .map(|(partition, bucket, name)| {
            let partition = if table.schema().partition_keys().is_empty() {
                vec![]
            } else {
                partition
            };
            (partition, bucket, name)
        })
        .collect();
    let before = references(table, captured, &sources)?;
    // No captured mask means the payload omitted no positions because of a
    // deletion vector. Current masks need not be read in that case.
    if before.is_empty() {
        return Ok(());
    }
    let after = references(table, current, &sources)?;
    for (source, previous) in before {
        let next = after.get(&source).copied();
        if next.is_some_and(|(file, meta)| {
            file.file_name == previous.0.file_name
                && file.external_path == previous.0.external_path
                && meta == previous.1
        }) {
            continue;
        }
        let excluded = bitmap(table, &source, previous).await?;
        if excluded.is_empty() {
            continue;
        }
        let deleted = match next {
            Some(reference) => bitmap(table, &source, reference).await?,
            None => DeletionVector::empty(),
        };
        if !excluded.is_subset(&deleted) {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Index source deletions were restored for '{}'; rebuild the index from a new snapshot",
                    source.2
                ),
                source: None,
            });
        }
    }
    Ok(())
}

pub(super) fn file_path(
    table: &Table,
    partition: &[u8],
    bucket: i32,
    file: &IndexFileMeta,
) -> Result<String> {
    Ok(deletion_vector_layout(table, partition, bucket)?
        .location()
        .resolve(&file.file_name, file.external_path.as_deref()))
}

/// Write one immutable container. The caller decides which masks to combine.
pub(super) async fn write_bucket(
    table: &Table,
    partition: &[u8],
    bucket: i32,
    bitmaps: IndexMap<String, RoaringBitmap>,
) -> Result<IndexFileMeta> {
    let vectors = bitmaps
        .into_iter()
        .map(|(name, bitmap)| (name, DeletionVector::from_bitmap(bitmap)))
        .collect();
    write_vectors(table, partition, bucket, vectors).await
}

pub(super) async fn write_vectors(
    table: &Table,
    partition: &[u8],
    bucket: i32,
    mut bitmaps: IndexMap<String, DeletionVector>,
) -> Result<IndexFileMeta> {
    bitmaps.sort_keys();

    let file_name = format!("index-{}-1", Uuid::new_v4());
    let layout = deletion_vector_layout(table, partition, bucket)?;
    let external_path = super::external_path::new_index_external_path(
        table.schema().options(),
        layout.index_file_in_data_file_dir,
        &layout.relative_bucket_path,
        &file_name,
    )?;
    let path = layout
        .location()
        .resolve(&file_name, external_path.as_deref());
    let directory = path.rsplit_once('/').expect("index file has a parent").0;
    table.file_io().mkdirs_for_write(directory).await?;

    let mut bytes = vec![DELETION_VECTORS_INDEX_VERSION_V1];
    let mut ranges = IndexMap::new();
    for (data_file_name, deletion_vector) in bitmaps {
        if deletion_vector.is_empty() {
            continue;
        }
        let offset = i32::try_from(bytes.len()).map_err(|_| crate::Error::DataInvalid {
            message: "Deletion-vector index file is too large".to_string(),
            source: None,
        })?;
        let serialized = deletion_vector.serialize_to_bytes()?;
        let length = deletion_vector.serialized_length(&serialized)?;
        ranges.insert(
            data_file_name,
            DeletionVectorMeta {
                offset,
                length,
                cardinality: Some(deletion_vector.cardinality() as i64),
            },
        );
        bytes.extend_from_slice(&serialized);
    }

    let file_size = i64::try_from(bytes.len()).map_err(|_| crate::Error::DataInvalid {
        message: "Deletion-vector index file is too large".to_string(),
        source: None,
    })?;
    let row_count = i32::try_from(ranges.len()).map_err(|_| crate::Error::DataInvalid {
        message: "Deletion-vector index file has too many entries".to_string(),
        source: None,
    })?;
    if let Err(error) = table
        .file_io()
        .new_output(&path)?
        .write(Bytes::from(bytes))
        .await
    {
        let _ = table.file_io().delete_file(&path).await;
        return Err(error);
    }

    Ok(IndexFileMeta {
        index_type: DELETION_VECTORS_INDEX_TYPE.to_string(),
        file_name,
        file_size,
        row_count: i64::from(row_count),
        deletion_vectors_ranges: Some(ranges),
        external_path,
        global_index_meta: None,
    })
}
