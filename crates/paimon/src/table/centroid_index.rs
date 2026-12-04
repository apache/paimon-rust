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

use super::index_file_path::IndexFileLocation;
use crate::io::{FileIO, FileRead};
use crate::spec::{DataEvolutionIndexSourceMeta, IndexFileMeta, IndexManifestEntry};
use crate::{Error, Result};
use paimon_vindex_core::distance::MetricType;
use paimon_vindex_core::index::CentroidRouter;
use std::collections::{BTreeMap, HashSet};

const META_MAGIC: &[u8; 8] = b"PAIMCENT";
const META_HEADER: usize = 14;
const META_VERSION: u8 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Role {
    Router(usize),
    Shard(usize),
    Bitmap(usize),
}

#[derive(Clone, Copy)]
pub(super) struct Descriptor<'a> {
    pub(super) role: Role,
    pub(super) payload: Option<&'a [u8]>,
}

impl<'a> Descriptor<'a> {
    pub(super) fn is_empty_router(file: &'a IndexFileMeta) -> Result<bool> {
        Ok(Self::parse(file)?.is_some_and(|descriptor| descriptor.role == Role::Router(0)))
    }

    pub(super) fn is_wrapped(file: &IndexFileMeta) -> bool {
        file.global_index_meta
            .as_ref()
            .and_then(|meta| meta.index_meta.as_deref())
            .is_some_and(|bytes| bytes.starts_with(META_MAGIC))
    }

    pub(super) fn has_bitmaps(file: &IndexFileMeta) -> bool {
        Self::is_wrapped(file)
            && file
                .global_index_meta
                .as_ref()
                .and_then(|meta| meta.extra_field_ids.as_ref())
                .is_some_and(|fields| !fields.is_empty())
    }

    pub(super) fn parse(file: &'a IndexFileMeta) -> Result<Option<Self>> {
        let Some(bytes) = file
            .global_index_meta
            .as_ref()
            .and_then(|meta| meta.index_meta.as_deref())
            .filter(|bytes| bytes.starts_with(META_MAGIC))
        else {
            return Ok(None);
        };
        let invalid = || {
            invalid(format!(
                "Invalid centroid descriptor for '{}'",
                file.file_name
            ))
        };
        if bytes.len() < META_HEADER || bytes[8] != META_VERSION {
            return Err(invalid());
        }
        let count = read_u32(bytes, 10, true);
        if count > i32::MAX as u32 {
            return Err(invalid());
        }
        let role = match bytes[9] {
            b'R' => Role::Router(count as usize),
            b'S' => Role::Shard(count as usize),
            b'B' => Role::Bitmap(count as usize),
            _ => return Err(invalid()),
        };
        Ok(Some(Self {
            role,
            payload: (bytes.len() > META_HEADER).then_some(&bytes[META_HEADER..]),
        }))
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let (role, count) = match self.role {
            Role::Router(count) => (b'R', count),
            Role::Shard(id) => (b'S', id),
            Role::Bitmap(id) => (b'B', id),
        };
        let count =
            i32::try_from(count).map_err(|_| invalid("Centroid descriptor value is too large"))?;
        let payload = self.payload.unwrap_or_default();
        let mut bytes = Vec::with_capacity(META_HEADER + payload.len());
        bytes.extend_from_slice(META_MAGIC);
        bytes.extend([META_VERSION, role]);
        bytes.extend(count.to_be_bytes());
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

    fn shard_parts(&self) -> Result<(i64, Option<&'a [u8]>)> {
        let bytes = self.payload.unwrap_or_default();
        match bytes.len() {
            0 | 4 => Ok((0, self.payload)),
            8 | 12 => {
                let (payload, suffix) = bytes.split_at(bytes.len() - 8);
                let offset = i64::from_be_bytes(suffix.try_into().unwrap());
                if offset <= 0 {
                    return Err(invalid("Invalid centroid shard row ID offset"));
                }
                Ok((offset, (!payload.is_empty()).then_some(payload)))
            }
            _ => Err(invalid("Invalid centroid shard payload")),
        }
    }

    pub(super) fn local_nlist(&self) -> Result<usize> {
        let bytes: [u8; 4] = self
            .shard_parts()?
            .1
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
    metric == MetricType::L2 && matches!(index_type, "ivf-flat" | "ivf-pq")
}

pub(super) struct Shard<'a> {
    pub(super) entry: &'a IndexManifestEntry,
    pub(super) local_nlist: Option<usize>,
}

pub(super) struct Generation<'a> {
    /// Range of this batch. Appends reuse an earlier batch's router.
    pub(super) anchor: &'a IndexManifestEntry,
    pub(super) router: &'a IndexManifestEntry,
    pub(super) descriptor: Descriptor<'a>,
    pub(super) shards: BTreeMap<usize, Vec<Shard<'a>>>,
    pub(super) bitmaps: BTreeMap<i32, &'a IndexManifestEntry>,
    pub(super) bitmap_schema_id: Option<i64>,
    pub(super) range_size: u64,
    pub(super) vector_count: u64,
    pub(super) files: Vec<&'a IndexManifestEntry>,
}

type IndexKey<'a> = (&'a [u8], i32, &'a str, i32);
type GenerationKey<'a> = (IndexKey<'a>, i64, i64);

fn generation_key(entry: &IndexManifestEntry) -> GenerationKey<'_> {
    let file = &entry.index_file;
    let meta = file.global_index_meta.as_ref().unwrap();
    (
        (
            &entry.partition,
            entry.bucket,
            &file.index_type,
            meta.index_field_id,
        ),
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
        if retired.contains(&generation_key(generation.anchor)) {
            return Err(invalid(format!(
                "Cannot partially retire a complete centroid generation for '{}'",
                generation.router.index_file.file_name
            )));
        }
    }
    Ok(())
}

pub(super) fn group<'a>(
    entries: impl IntoIterator<Item = &'a IndexManifestEntry>,
) -> Result<Vec<Generation<'a>>> {
    group_batches(entries, false)
}

/// Each batch in a new Rust build comes from one source snapshot.
pub(super) fn group_additions<'a>(
    entries: impl IntoIterator<Item = &'a IndexManifestEntry>,
) -> Result<Vec<Generation<'a>>> {
    group_batches(entries, true)
}

fn group_batches<'a>(
    entries: impl IntoIterator<Item = &'a IndexManifestEntry>,
    require_same_source: bool,
) -> Result<Vec<Generation<'a>>> {
    let mut grouped = BTreeMap::<_, Vec<_>>::new();
    let mut routers = BTreeMap::new();
    for entry in entries {
        let Some(descriptor) = Descriptor::parse(&entry.index_file)? else {
            continue;
        };
        let key = generation_key(entry);
        if matches!(descriptor.role, Role::Router(_))
            && routers
                .insert((key.0, key.1), (entry, descriptor))
                .is_some()
        {
            return Err(invalid("Multiple centroid routing models"));
        }
        grouped.entry(key).or_default().push((entry, descriptor));
    }
    let mut last = None;
    grouped
        .into_iter()
        .map(|((definition, start, end), files)| {
            if last.is_some_and(|(previous, to)| previous == definition && start <= to) {
                return Err(invalid("Overlapping centroid batch ranges"));
            }
            last = Some((definition, end));
            let offset = files
                .iter()
                .find_map(|(_, d)| match d.role {
                    Role::Shard(_) => Some(d.shard_parts().map(|parts| parts.0)),
                    Role::Router(_) => Some(Ok(0)),
                    Role::Bitmap(_) => None,
                })
                .transpose()?
                .ok_or_else(|| invalid("Missing centroid shard or router"))?;
            let model = start
                .checked_sub(offset)
                .ok_or_else(|| invalid("Invalid centroid router origin"))?;
            let &(router, descriptor) = routers
                .get(&(definition, model))
                .ok_or_else(|| invalid("Centroid generation has no routing model"))?;
            validate_batch(router, descriptor, files, require_same_source)
        })
        .collect()
}

/// A distributed task carries the physical model together with just the batch it scans.
pub(super) fn task_batch<'a>(
    entries: &'a [IndexManifestEntry],
    anchor: &IndexManifestEntry,
) -> Result<Generation<'a>> {
    let mut model = None;
    let mut files = Vec::new();
    if !Descriptor::is_wrapped(&anchor.index_file) {
        return Err(invalid("Centroid work requires an indexed batch"));
    }
    let key = generation_key(anchor);
    for entry in entries {
        let descriptor = Descriptor::parse(&entry.index_file)?
            .ok_or_else(|| invalid("Missing centroid descriptor"))?;
        let entry_key = generation_key(entry);
        if matches!(descriptor.role, Role::Router(_)) {
            if entry_key.0 != key.0 || model.replace((entry, descriptor)).is_some() {
                return Err(invalid("Invalid centroid task routing model"));
            }
            if entry_key != key {
                continue;
            }
        } else if entry_key != key {
            return Err(invalid("Invalid centroid task range"));
        }
        files.push((entry, descriptor));
    }
    let (router, descriptor) =
        model.ok_or_else(|| invalid("Missing centroid task routing model"))?;
    let batch = validate_batch(router, descriptor, files, false)?;
    if batch.anchor != anchor {
        return Err(invalid("Centroid work does not match its batch"));
    }
    Ok(batch)
}

fn validate_batch<'a>(
    router: &'a IndexManifestEntry,
    descriptor: Descriptor<'a>,
    files: Vec<(&'a IndexManifestEntry, Descriptor<'a>)>,
    require_same_source: bool,
) -> Result<Generation<'a>> {
    let anchor = files
        .iter()
        .find(|(_, d)| matches!(d.role, Role::Router(_)))
        .or_else(|| files.iter().find(|(_, d)| matches!(d.role, Role::Shard(_))))
        .map(|(entry, _)| *entry)
        .ok_or_else(|| invalid("Missing centroid batch files"))?;
    let mut shards = BTreeMap::<_, Vec<_>>::new();
    let mut shard_paths = HashSet::new();
    let mut bitmaps = BTreeMap::new();
    let mut bitmap_schema_id = None;
    let mut vector_count = 0u64;
    let mut router_count = 0;
    let Role::Router(nlist) = descriptor.role else {
        unreachable!()
    };
    let meta = anchor.index_file.global_index_meta.as_ref().unwrap();
    let router_meta = router.index_file.global_index_meta.as_ref().unwrap();
    let offset = meta
        .row_range_start
        .checked_sub(router_meta.row_range_start)
        .filter(|n| *n >= 0)
        .ok_or_else(|| invalid("Invalid centroid router origin"))?;
    if meta.extra_field_ids != router_meta.extra_field_ids
        || (offset > 0 && (nlist == 0 || router_meta.row_range_end >= meta.row_range_start))
    {
        return Err(invalid("Invalid shared centroid routing model"));
    }
    let range_len = meta
        .row_range_end
        .checked_sub(meta.row_range_start)
        .and_then(|n| n.checked_add(1))
        .filter(|&n| meta.row_range_start >= 0 && n > 0)
        .ok_or_else(|| invalid("Invalid centroid row range"))? as u64;
    let invalid = || {
        invalid(format!(
            "Incomplete or conflicting centroid generation for '{}'",
            router.index_file.file_name
        ))
    };
    let metric = descriptor.router_metric()?;
    let has_local_nlist = stores_local_nlist(&router.index_file.index_type, metric);
    let extra = meta.extra_field_ids.as_deref().unwrap_or_default();
    if extra.contains(&meta.index_field_id)
        || extra
            .iter()
            .enumerate()
            .any(|(i, field)| extra[..i].contains(field))
    {
        return Err(invalid());
    }
    for (entry, desc) in &files {
        let file = &entry.index_file;
        let file_meta = file.global_index_meta.as_ref().unwrap();
        if file.file_size < 0
            || file.row_count < 0
            || ((offset == 0 || require_same_source) && file_meta.source_meta != meta.source_meta)
            || file_meta.extra_field_ids != meta.extra_field_ids
        {
            return Err(invalid());
        }
        let source = || {
            DataEvolutionIndexSourceMeta::deserialize(
                file_meta.source_meta.as_deref().ok_or_else(invalid)?,
            )
        };
        match desc.role {
            Role::Router(count) => {
                router_count += 1;
                if file.row_count != 0 || (file.file_size == 0) != (count == 0) {
                    return Err(invalid());
                }
            }
            Role::Shard(id) => {
                if file.file_size == 0
                    || file.row_count == 0
                    || id >= nlist
                    || desc.shard_parts()?.0 != offset
                    || !shard_paths.insert(file.external_path.as_deref().unwrap_or(&file.file_name))
                {
                    return Err(invalid());
                }
                if offset > 0 {
                    source()?;
                }
                let local_nlist = if has_local_nlist {
                    Some(desc.local_nlist()?)
                } else {
                    if desc.shard_parts()?.1.is_some() {
                        return Err(invalid());
                    }
                    None
                };
                shards
                    .entry(id)
                    .or_default()
                    .push(Shard { entry, local_nlist });
                vector_count = vector_count
                    .checked_add(file.row_count as u64)
                    .ok_or_else(invalid)?;
            }
            Role::Bitmap(id) => {
                let field = id as i32;
                let schema_id = source()?.source_schema_id();
                if schema_id < 0
                    || bitmap_schema_id
                        .replace(schema_id)
                        .is_some_and(|old| old != schema_id)
                    || !extra.contains(&field)
                    || file.file_size == 0
                    || bitmaps.insert(field, *entry).is_some()
                {
                    return Err(invalid());
                }
            }
        }
    }
    if router_count != usize::from(offset == 0)
        || vector_count > range_len
        || (nlist != 0 && vector_count == 0)
    {
        return Err(invalid());
    }
    let expected_bitmaps = if vector_count == 0 { 0 } else { extra.len() };
    if bitmaps.len() != expected_bitmaps
        || bitmaps
            .values()
            .any(|entry| entry.index_file.row_count as u64 != vector_count)
    {
        return Err(invalid());
    }
    Ok(Generation {
        anchor,
        router,
        descriptor,
        shards,
        bitmaps,
        bitmap_schema_id,
        range_size: range_len,
        vector_count,
        files: files.into_iter().map(|(entry, _)| entry).collect(),
    })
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

/// A colocated Bitmap is part of its primary vector index's identity.
pub(super) fn index_identity_extra_fields(file: &IndexFileMeta) -> Option<&[i32]> {
    let meta = file.global_index_meta.as_ref()?;
    if Descriptor::has_bitmaps(file) {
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
