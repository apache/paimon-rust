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

//! Manifest and routing model formats shared with Paimon Java.

use super::global_index_types::global_index_identity_type;
use super::index_file_path::IndexFileLocation;
use super::RowRange;
use crate::io::{FileIO, FileRead};
use crate::spec::{
    DataEvolutionIndexSourceMeta, GlobalIndexMeta, IndexFileMeta, IndexManifestEntry,
};
use crate::{Error, Result};
use paimon_vindex_core::distance::MetricType;
use paimon_vindex_core::index::CentroidRouter;
use std::collections::{BTreeMap, HashSet};

const META_MAGIC: &[u8; 8] = b"PAIMCENT";
const LEGACY_META_HEADER: usize = 14;
const META_HEADER: usize = 30;
const META_VERSION: u8 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Role {
    Router(usize),
    Shard(usize),
    Scalar(i32, ScalarKind),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ScalarKind {
    Bitmap,
    FullText,
}

impl ScalarKind {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Bitmap => "bitmap",
            Self::FullText => "full-text",
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Descriptor<'a> {
    pub(super) role: Role,
    pub(super) batch: Option<BatchRange>,
    pub(super) payload: Option<&'a [u8]>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct BatchRange {
    pub(super) offset: i64,
    pub(super) size: i64,
}

impl BatchRange {
    pub(super) fn new(offset: i64, size: i64) -> Result<Self> {
        if offset < 0 || size <= 0 || offset.checked_add(size).is_none() {
            return Err(invalid("Invalid centroid batch range"));
        }
        Ok(Self { offset, size })
    }

    pub(super) fn row_range(self, meta: &GlobalIndexMeta) -> Result<RowRange> {
        if self.offset + self.size > manifest_range_size(meta)? {
            return Err(invalid("Centroid batch exceeds its manifest row range"));
        }
        let start = meta.row_range_start + self.offset;
        Ok(RowRange::new(start, start + (self.size - 1)))
    }
}

fn manifest_range_size(meta: &GlobalIndexMeta) -> Result<i64> {
    meta.row_range_end
        .checked_sub(meta.row_range_start)
        .and_then(|n| n.checked_add(1))
        .filter(|&n| meta.row_range_start >= 0 && n > 0)
        .ok_or_else(|| invalid("Invalid centroid row range"))
}

impl<'a> Descriptor<'a> {
    pub(super) fn is_wrapped(file: &IndexFileMeta) -> bool {
        Self::bytes(file).is_some()
    }

    fn bytes(file: &IndexFileMeta) -> Option<&[u8]> {
        file.global_index_meta
            .as_ref()
            .and_then(|meta| meta.index_meta.as_deref())
            .filter(|bytes| bytes.starts_with(META_MAGIC))
    }

    pub(super) fn is_router(file: &IndexFileMeta) -> bool {
        Self::bytes(file).is_some_and(|bytes| bytes.get(9) == Some(&b'R'))
    }

    pub(super) fn has_scalar_fields(file: &IndexFileMeta) -> bool {
        Self::is_wrapped(file)
            && file
                .global_index_meta
                .as_ref()
                .and_then(|meta| meta.extra_field_ids.as_ref())
                .is_some_and(|fields| !fields.is_empty())
    }

    pub(super) fn parse(file: &'a IndexFileMeta) -> Result<Option<Self>> {
        // Legacy routers and shards are shorter than the current header.
        // Bitmaps are decoded with their router's format when grouping.
        Self::bytes(file)
            .map(|bytes| Self::decode(file, bytes, bytes.len() < META_HEADER))
            .transpose()
    }

    fn decode(file: &IndexFileMeta, bytes: &'a [u8], legacy: bool) -> Result<Self> {
        let header = if legacy {
            LEGACY_META_HEADER
        } else {
            META_HEADER
        };
        let invalid = || {
            invalid(format!(
                "Invalid centroid descriptor for '{}'",
                file.file_name
            ))
        };
        if bytes.len() < header || bytes[8] != META_VERSION {
            return Err(invalid());
        }
        let count = read_u32(bytes, 10, true);
        if count > i32::MAX as u32 {
            return Err(invalid());
        }
        let role = match bytes[9] {
            b'R' => Role::Router(count as usize),
            b'S' => Role::Shard(count as usize),
            b'B' => Role::Scalar(count as i32, ScalarKind::Bitmap),
            b'T' if !legacy => Role::Scalar(count as i32, ScalarKind::FullText),
            _ => return Err(invalid()),
        };
        let batch = if legacy {
            match role {
                Role::Router(_) => None,
                _ => Some(BatchRange::new(
                    0,
                    manifest_range_size(file.global_index_meta.as_ref().unwrap())?,
                )?),
            }
        } else {
            let offset = i64::from_be_bytes(bytes[14..22].try_into().unwrap());
            let size = i64::from_be_bytes(bytes[22..30].try_into().unwrap());
            match role {
                Role::Router(_) if offset == 0 && size == 0 => None,
                Role::Router(_) => return Err(invalid()),
                _ => Some(BatchRange::new(offset, size)?),
            }
        };
        Ok(Self {
            role,
            batch,
            payload: (bytes.len() > header).then_some(&bytes[header..]),
        })
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let (role, count) = match self.role {
            Role::Router(count) => (b'R', count),
            Role::Shard(id) => (b'S', id),
            Role::Scalar(id, ScalarKind::Bitmap) => (b'B', id as usize),
            Role::Scalar(id, ScalarKind::FullText) => (b'T', id as usize),
        };
        let count =
            i32::try_from(count).map_err(|_| invalid("Centroid descriptor value is too large"))?;
        let (offset, size) = match (self.role, self.batch) {
            (Role::Router(_), None) => (0, 0),
            (Role::Shard(_) | Role::Scalar(..), Some(batch)) => (batch.offset, batch.size),
            _ => return Err(invalid("Invalid centroid descriptor batch")),
        };
        let payload = self.payload.unwrap_or_default();
        let mut bytes = Vec::with_capacity(META_HEADER + payload.len());
        bytes.extend_from_slice(META_MAGIC);
        bytes.extend([META_VERSION, role]);
        bytes.extend(count.to_be_bytes());
        bytes.extend(offset.to_be_bytes());
        bytes.extend(size.to_be_bytes());
        bytes.extend_from_slice(payload);
        Ok(bytes)
    }

    pub(super) fn router_metric(&self) -> Result<MetricType> {
        match self.payload {
            Some(b"l2") => Ok(MetricType::L2),
            Some(b"inner_product") => Ok(MetricType::InnerProduct),
            Some(b"cosine") => Ok(MetricType::Cosine),
            _ => Err(invalid("Invalid centroid routing metric")),
        }
    }

    pub(super) fn local_nlist(&self) -> Result<usize> {
        let bytes: [u8; 4] = self
            .payload
            .and_then(|payload| payload.try_into().ok())
            .ok_or_else(|| invalid("Invalid centroid shard local nlist"))?;
        let count = i32::from_be_bytes(bytes);
        if count <= 0 {
            return Err(invalid("Invalid centroid shard local nlist"));
        }
        Ok(count as usize)
    }
}

pub(super) fn stores_local_nlist(index_type: &str, metric: MetricType) -> bool {
    metric == MetricType::L2
        && matches!(
            global_index_identity_type(index_type),
            "ivf-flat" | "ivf-pq"
        )
}

pub(super) struct Generation<'a> {
    pub(super) router: &'a IndexManifestEntry,
    pub(super) descriptor: Descriptor<'a>,
    pub(super) batches: BTreeMap<BatchRange, Batch<'a>>,
    pub(super) scalar_fields: BTreeMap<i32, ScalarKind>,
    pub(super) vector_count: u64,
    pub(super) files: Vec<&'a IndexManifestEntry>,
    legacy: bool,
}

#[derive(Default)]
pub(super) struct Batch<'a> {
    pub(super) shards: BTreeMap<usize, &'a IndexManifestEntry>,
    pub(super) local_nlists: BTreeMap<usize, usize>,
    pub(super) scalars: BTreeMap<i32, &'a IndexManifestEntry>,
    pub(super) scalar_schema_id: Option<i64>,
    pub(super) vector_count: u64,
}

impl Generation<'_> {
    pub(super) fn extend_file(&self, file: &IndexFileMeta, end: i64) -> Result<IndexFileMeta> {
        let mut extended = file.clone();
        let meta = extended.global_index_meta.as_mut().unwrap();
        if self.legacy {
            // Keep the original file's row IDs when extending a legacy range.
            let bytes = Descriptor::bytes(file).unwrap();
            meta.index_meta = Some(Descriptor::decode(file, bytes, true)?.encode()?);
        }
        meta.row_range_end = end;
        Ok(extended)
    }
}

type GenerationKey<'a> = (&'a [u8], i32, &'a str, i32, i64, i64);

fn generation_key(entry: &IndexManifestEntry) -> GenerationKey<'_> {
    let file = &entry.index_file;
    let meta = file.global_index_meta.as_ref().unwrap();
    (
        super::source::partition_key(&entry.partition),
        entry.bucket,
        global_index_identity_type(&file.index_type),
        meta.index_field_id,
        meta.row_range_start,
        meta.row_range_end,
    )
}

pub(super) fn check_complete_retirement(
    retired: &[IndexManifestEntry],
    retained: &[IndexManifestEntry],
) -> Result<()> {
    let retired: HashSet<_> = retired.iter().map(generation_key).collect();
    for generation in group(retained)? {
        if retired.contains(&generation_key(generation.router)) {
            return Err(invalid(format!(
                "Cannot partially retire a complete centroid generation for '{}'",
                generation.router.index_file.file_name
            )));
        }
    }
    Ok(())
}

/// Disjoint ranges can be committed concurrently. An append must agree with
/// the current definition even if it does not overlap any retained range.
pub(super) fn check_scalar_fields(
    added: &[IndexManifestEntry],
    retained: &[IndexManifestEntry],
) -> Result<()> {
    fn key(entry: &IndexManifestEntry) -> (&[u8], i32, &str, i32) {
        let (partition, bucket, kind, field, ..) = generation_key(entry);
        (partition, bucket, kind, field)
    }
    let mut definitions = BTreeMap::new();
    for group in group(added)? {
        if definitions
            .get(&key(group.router))
            .is_some_and(|fields| fields != &group.scalar_fields)
        {
            return Err(invalid(
                "Conflicting centroid scalar fields in added ranges",
            ));
        }
        definitions.insert(key(group.router), group.scalar_fields);
    }
    if definitions.is_empty() {
        return Ok(());
    }
    for group in group(retained.iter().filter(|entry| {
        Descriptor::is_wrapped(&entry.index_file) && definitions.contains_key(&key(entry))
    }))? {
        if definitions[&key(group.router)] != group.scalar_fields {
            return Err(Error::CommitConflict {
                message: "Conflicting centroid scalar fields. Retry against the latest snapshot."
                    .into(),
            });
        }
    }
    Ok(())
}

pub(super) fn group<'a>(
    entries: impl IntoIterator<Item = &'a IndexManifestEntry>,
) -> Result<Vec<Generation<'a>>> {
    // Group by range and partition as well as index identity. A complete
    // generation can be moved to a new range by a constant row-ID offset.
    let mut grouped = BTreeMap::<_, Vec<_>>::new();
    for entry in entries {
        let Some(bytes) = Descriptor::bytes(&entry.index_file) else {
            continue;
        };
        grouped
            .entry(generation_key(entry))
            .or_default()
            .push((entry, bytes));
    }
    grouped
        .into_values()
        .map(|files| {
            let (router, bytes) = files
                .iter()
                .find(|(_, bytes)| bytes.get(9) == Some(&b'R'))
                .ok_or_else(|| invalid("Centroid generation has no routing model"))?;
            let router = *router;
            let legacy = bytes.len() < META_HEADER;
            let descriptor = Descriptor::decode(&router.index_file, bytes, legacy)?;
            let mut batches = BTreeMap::<BatchRange, Batch<'_>>::new();
            let mut router_count = 0;
            let Role::Router(nlist) = descriptor.role else {
                unreachable!()
            };
            let meta = router.index_file.global_index_meta.as_ref().unwrap();
            let range_len = manifest_range_size(meta)?;
            let invalid = || {
                invalid(format!(
                    "Incomplete or conflicting centroid generation for '{}'",
                    router.index_file.file_name
                ))
            };
            let metric = descriptor.router_metric()?;
            let router_source = source_meta(meta)?;
            let has_local_nlist = stores_local_nlist(&router.index_file.index_type, metric);
            let extra = meta.extra_field_ids.as_deref().unwrap_or_default();
            let mut scalar_fields = BTreeMap::new();
            if extra.contains(&meta.index_field_id)
                || extra
                    .iter()
                    .enumerate()
                    .any(|(i, field)| extra[..i].contains(field))
            {
                return Err(invalid());
            }
            for (entry, bytes) in &files {
                let file = &entry.index_file;
                let file_meta = file.global_index_meta.as_ref().unwrap();
                let desc = Descriptor::decode(file, bytes, legacy)?;
                let source = source_meta(file_meta)?;
                if file.file_size < 0
                    || file.row_count < 0
                    || source.scan_snapshot_id() < router_source.scan_snapshot_id()
                    || file_meta.extra_field_ids != meta.extra_field_ids
                    || (legacy && file_meta.source_meta != meta.source_meta)
                {
                    return Err(invalid());
                }
                match desc.role {
                    Role::Router(count) => {
                        router_count += 1;
                        if file.row_count != 0 || (file.file_size == 0) != (count == 0) {
                            return Err(invalid());
                        }
                    }
                    Role::Shard(id) => {
                        let batch = batches.entry(desc.batch.unwrap()).or_default();
                        if file.file_size == 0
                            || file.row_count == 0
                            || id >= nlist
                            || batch.shards.insert(id, *entry).is_some()
                        {
                            return Err(invalid());
                        }
                        if has_local_nlist {
                            batch.local_nlists.insert(id, desc.local_nlist()?);
                        } else if desc.payload.is_some() {
                            return Err(invalid());
                        }
                        batch.vector_count = batch
                            .vector_count
                            .checked_add(file.row_count as u64)
                            .ok_or_else(invalid)?;
                    }
                    Role::Scalar(field, kind) => {
                        let batch = batches.entry(desc.batch.unwrap()).or_default();
                        let schema_id = source.source_schema_id();
                        if !extra.contains(&field)
                            || file.file_size == 0
                            || schema_id < 0
                            || batch.scalar_schema_id.is_some_and(|id| id != schema_id)
                            || batch.scalars.insert(field, *entry).is_some()
                            || *scalar_fields.entry(field).or_insert(kind) != kind
                        {
                            return Err(invalid());
                        }
                        batch.scalar_schema_id = Some(schema_id);
                    }
                }
            }
            if router_count != 1 || (nlist == 0 && !batches.is_empty()) {
                return Err(invalid());
            }
            // Older writers allowed all-null ranges to declare implicit Bitmaps.
            // A vector-only range can also retain a trained router with no shards.
            for &field in extra {
                scalar_fields.entry(field).or_insert(ScalarKind::Bitmap);
            }
            let mut previous_end = 0;
            for (range, batch) in &batches {
                let end = range.offset + range.size;
                if range.offset < previous_end
                    || end > range_len
                    || batch.vector_count == 0
                    || batch.vector_count > range.size as u64
                    || batch.scalars.len() != extra.len()
                    || batch
                        .scalars
                        .values()
                        .any(|entry| entry.index_file.row_count as u64 != batch.vector_count)
                {
                    return Err(invalid());
                }
                previous_end = end;
            }
            Ok(Generation {
                router,
                descriptor,
                vector_count: batches.values().map(|batch| batch.vector_count).sum(),
                batches,
                scalar_fields,
                files: files.into_iter().map(|(entry, _)| entry).collect(),
                legacy,
            })
        })
        .collect()
}

pub(super) fn source_meta(meta: &GlobalIndexMeta) -> Result<DataEvolutionIndexSourceMeta> {
    DataEvolutionIndexSourceMeta::deserialize(meta.source_meta.as_deref().unwrap_or_default())
}

pub(super) struct Router {
    pub(super) metric: MetricType,
    pub(super) model: CentroidRouter,
}

impl Router {
    pub(super) async fn load(
        file_io: &FileIO,
        table_path: &str,
        file: &IndexFileMeta,
        descriptor: &Descriptor<'_>,
    ) -> Result<Self> {
        let Role::Router(nlist) = descriptor.role else {
            return Err(invalid("Expected a centroid routing model"));
        };
        let path = IndexFileLocation::Global { table_path }
            .resolve(&file.file_name, file.external_path.as_deref());
        let size = usize::try_from(file.file_size).unwrap_or_default();
        if !(CentroidRouter::HEADER_BYTES..=CentroidRouter::MAX_SERIALIZED_BYTES).contains(&size) {
            return Err(invalid("Invalid centroid routing file size"));
        }
        let input = file_io.new_input(&path)?.reader().await?;
        let bytes = input.read(0..size as u64).await?;
        let router = Self::decode(&bytes, nlist)?;
        if router.metric != descriptor.router_metric()? {
            return Err(invalid("Routing metric differs from manifest metadata"));
        }
        Ok(router)
    }

    fn decode(payload: &[u8], nlist: usize) -> Result<Self> {
        let invalid = || invalid("Invalid centroid routing payload");
        let model = CentroidRouter::deserialize(payload).map_err(router_error)?;
        if model.nlist() != nlist {
            return Err(invalid());
        }
        // Vector Index 0.6.0 validates the metric in the header but exposes no getter.
        let metric = MetricType::from_code(read_u32(payload, 16, false)).ok_or_else(invalid)?;
        Ok(Self { metric, model })
    }
}

/// Colocated scalar files belong to their primary vector index.
pub(super) fn index_identity_extra_fields(file: &IndexFileMeta) -> Option<&[i32]> {
    let meta = file.global_index_meta.as_ref()?;
    if Descriptor::has_scalar_fields(file) {
        None
    } else {
        meta.extra_field_ids.as_deref()
    }
}

pub(super) fn automatic_width(
    nlist: usize,
    vector_count: u64,
    top_k: usize,
    matching: Option<u64>,
    metric: MetricType,
) -> usize {
    if metric == MetricType::InnerProduct {
        return nlist;
    }
    let floor = match nlist {
        4 => 3,
        8 => 4,
        _ => 8,
    };
    let per_shard = vector_count.div_ceil(nlist as u64);
    let budget = (top_k as u128 * 4).div_ceil(per_shard as u128);
    let width = budget
        .max(floor)
        .max(nlist.div_ceil(16) as u128)
        .min(nlist as u128);
    match matching {
        Some(0) => 1,
        Some(matching) if matching < vector_count => (width * vector_count as u128)
            .div_ceil(matching as u128)
            .min(nlist as u128) as usize,
        _ => width as usize,
    }
}

fn read_u32(bytes: &[u8], offset: usize, big_endian: bool) -> u32 {
    let bytes = bytes[offset..offset + 4].try_into().unwrap();
    if big_endian {
        u32::from_be_bytes(bytes)
    } else {
        u32::from_le_bytes(bytes)
    }
}

pub(super) fn no_vectors(meta: &GlobalIndexMeta) -> Error {
    invalid(format!(
        "Centroid scalar fields require at least one non-null vector in row-ID range [{}, {}]",
        meta.row_range_start, meta.row_range_end
    ))
}

pub(super) fn invalid(message: impl Into<String>) -> Error {
    Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

pub(super) fn router_error(error: std::io::Error) -> Error {
    Error::DataInvalid {
        message: format!("Invalid centroid router: {error}"),
        source: Some(Box::new(error)),
    }
}
