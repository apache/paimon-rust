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

use crate::spec::{FileKind, IndexManifestEntry};
use crate::vindex::{
    is_vindex_index_type, DISKANN_IDENTIFIER, IVF_FLAT_IDENTIFIER, IVF_PQ_IDENTIFIER,
    IVF_RQ_IDENTIFIER, IVF_SQ_IDENTIFIER,
};
use std::collections::{HashMap, HashSet};

pub(crate) const BTREE_GLOBAL_INDEX_TYPE: &str = "btree";
pub(crate) const BITMAP_GLOBAL_INDEX_TYPE: &str = "bitmap";
pub(crate) const MULTIVALUE_GLOBAL_INDEX_TYPE: &str = "multivalue";
pub(crate) const RTREE_GLOBAL_INDEX_TYPE: &str = "rtree";
pub(crate) const FM_GLOBAL_INDEX_TYPE: &str = "fm";
/// Java `NativeFullTextGlobalIndexerFactory.IDENTIFIER`.
pub(crate) const FULL_TEXT_GLOBAL_INDEX_TYPE: &str = "full-text";

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
enum ExclusiveFamily {
    Sorted,
    Vector,
}

fn exclusive_family(kind: &str, composite: bool) -> Option<ExclusiveFamily> {
    if sorted_run_type(kind).is_some() {
        return (!composite).then_some(ExclusiveFamily::Sorted);
    }
    // Mirror Java CoreOptions.isVectorIndexType, including external vector implementations.
    if normalize_queryable_global_index_type(kind).is_some()
        || kind.eq_ignore_ascii_case(FULL_TEXT_GLOBAL_INDEX_TYPE)
    {
        return None;
    }
    Some(ExclusiveFamily::Vector)
}

// A vector index owns its primary field only. Extra centroid filter fields are independent.
fn choices(entries: &[IndexManifestEntry]) -> impl Iterator<Item = ((i32, ExclusiveFamily), &str)> {
    entries
        .iter()
        .filter(|entry| entry.kind == FileKind::Add)
        .filter_map(|entry| {
            let file = &entry.index_file;
            let meta = file.global_index_meta.as_ref()?;
            let composite = meta
                .extra_field_ids
                .as_ref()
                .is_some_and(|ids| !ids.is_empty());
            let family = exclusive_family(&file.index_type, composite)?;
            Some(((meta.index_field_id, family), file.index_type.as_str()))
        })
}

fn conflict(field: i32, requested: &str, other: &str) -> crate::Error {
    crate::Error::DataInvalid {
        message: format!(
            "Conflicting Data Evolution global indexes '{requested}' and '{other}' on field {field}. Drop the existing index before changing its type."
        ),
        source: None,
    }
}

pub(super) fn validate_index_build(
    entries: &[IndexManifestEntry],
    field: i32,
    kind: &str,
) -> crate::Result<()> {
    let Some(family) = exclusive_family(kind, false) else {
        return Ok(());
    };
    let mut other = None;
    for (key, current) in choices(entries) {
        if key == (field, family) {
            if current.eq_ignore_ascii_case(kind) {
                return Ok(());
            }
            other = Some(current);
        }
    }
    if let Some(other) = other {
        return Err(conflict(field, kind, other));
    }
    Ok(())
}

/// Existing conflicts can be maintained or removed. Never introduce a new conflicting type.
pub(super) fn validate_index_change(
    previous: &[IndexManifestEntry],
    merged: &[IndexManifestEntry],
) -> crate::Result<()> {
    let mut after = HashMap::new();
    for (key, kind) in choices(merged) {
        after
            .entry(key)
            .or_insert_with(HashSet::new)
            .insert(kind.to_ascii_lowercase());
    }
    after.retain(|_, types| types.len() > 1);
    if after.is_empty() {
        return Ok(());
    }
    let before: HashSet<_> = choices(previous)
        .filter(|(key, _)| after.contains_key(key))
        .map(|(key, kind)| (key, kind.to_ascii_lowercase()))
        .collect();
    for (key, current) in after {
        for kind in &current {
            if !before.contains(&(key, kind.clone())) {
                if let Some(other) = current.iter().find(|other| *other != kind) {
                    return Err(conflict(key.0, kind, other));
                }
            }
        }
    }
    Ok(())
}

/// The sorted indexes in which each source row has exactly one key (possibly null).
pub(super) fn sorted_run_type(index_type: &str) -> Option<&'static str> {
    if index_type.eq_ignore_ascii_case(BTREE_GLOBAL_INDEX_TYPE) {
        Some(BTREE_GLOBAL_INDEX_TYPE)
    } else if index_type.eq_ignore_ascii_case(BITMAP_GLOBAL_INDEX_TYPE) {
        Some(BITMAP_GLOBAL_INDEX_TYPE)
    } else {
        None
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SortedRunKey {
    kind: &'static str,
    field: i32,
    extra_fields: Vec<i32>,
    pub(super) partition: Vec<u8>,
    pub(super) bucket: i32,
    pub(super) range: (i64, i64),
}

pub(super) fn sorted_run_key(entry: &IndexManifestEntry) -> Option<SortedRunKey> {
    let file = &entry.index_file;
    let meta = file.global_index_meta.as_ref()?;
    Some(SortedRunKey {
        kind: sorted_run_type(&file.index_type)?,
        field: meta.index_field_id,
        extra_fields: meta.extra_field_ids.clone().unwrap_or_default(),
        partition: super::source::partition_key(&entry.partition).to_vec(),
        bucket: entry.bucket,
        range: (meta.row_range_start, meta.row_range_end),
    })
}

/// Only the sum of all pieces tells us whether a run depends on deletions.
pub(super) fn sparse_sorted_runs<'a>(
    entries: impl Iterator<Item = &'a IndexManifestEntry>,
) -> HashSet<SortedRunKey> {
    let mut counts = HashMap::new();
    for entry in entries.filter(|entry| entry.kind == FileKind::Add) {
        if let Some(key) = sorted_run_key(entry) {
            *counts.entry(key).or_insert(0i128) += i128::from(entry.index_file.row_count);
        }
    }
    counts
        .into_iter()
        .filter_map(|(key, count)| {
            (count < i128::from(key.range.1) - i128::from(key.range.0) + 1).then_some(key)
        })
        .collect()
}

/// Use the same identity as the scanner for rotated BTree and Bitmap files.
/// Other index layouts keep their own identifiers.
pub(super) fn global_index_identity_type(index_type: &str) -> &str {
    sorted_run_type(index_type).unwrap_or(index_type)
}

pub(crate) fn normalize_sorted_global_index_type(index_type: &str) -> Option<&'static str> {
    sorted_run_type(index_type).or_else(|| {
        index_type
            .eq_ignore_ascii_case(MULTIVALUE_GLOBAL_INDEX_TYPE)
            .then_some(MULTIVALUE_GLOBAL_INDEX_TYPE)
    })
}

pub(crate) fn normalize_queryable_global_index_type(index_type: &str) -> Option<&'static str> {
    normalize_sorted_global_index_type(index_type)
        .or_else(|| {
            index_type
                .eq_ignore_ascii_case(RTREE_GLOBAL_INDEX_TYPE)
                .then_some(RTREE_GLOBAL_INDEX_TYPE)
        })
        .or_else(|| {
            index_type
                .eq_ignore_ascii_case(FM_GLOBAL_INDEX_TYPE)
                .then_some(FM_GLOBAL_INDEX_TYPE)
        })
}

/// Human-readable list of the global index types the Rust drop path accepts.
/// Used verbatim in the unsupported-type error of both the builder and the
/// DataFusion procedure so the two messages stay in sync.
pub const SUPPORTED_GLOBAL_INDEX_TYPES_FOR_DROP: &str =
    "btree, bitmap, multivalue, fm, rtree, full-text, ivf-flat, ivf-pq, ivf-sq, ivf-rq, diskann";

/// Canonicalize any supported global index type to a stable `&'static str`, or
/// `None` if unsupported. Case-insensitive and shared by build and drop.
/// Order: scalar -> full-text -> vindex.
///
/// Each vindex type keeps its own identity so dropping one vindex
/// type never matches another on the same column. Callers should compare the
/// canonical form of BOTH the request and each stored entry's `index_type`.
pub fn normalize_global_index_type(index_type: &str) -> Option<&'static str> {
    if let Some(queryable) = normalize_queryable_global_index_type(index_type) {
        return Some(queryable);
    }
    if index_type.eq_ignore_ascii_case(FULL_TEXT_GLOBAL_INDEX_TYPE) {
        return Some(FULL_TEXT_GLOBAL_INDEX_TYPE);
    }
    // is_vindex_index_type matches case-sensitively, so
    // lowercase first (normalize_sorted_global_index_type is already case-insensitive).
    let lowered = index_type.to_ascii_lowercase();
    if is_vindex_index_type(&lowered) {
        return canonical_vindex_identifier(&lowered);
    }
    None
}

// Map a lowercased vindex identifier to its &'static constant (never return the
// borrowed `lowered` — wrong lifetime and not canonical).
fn canonical_vindex_identifier(lowered: &str) -> Option<&'static str> {
    match lowered {
        IVF_FLAT_IDENTIFIER => Some(IVF_FLAT_IDENTIFIER),
        IVF_PQ_IDENTIFIER => Some(IVF_PQ_IDENTIFIER),
        IVF_SQ_IDENTIFIER => Some(IVF_SQ_IDENTIFIER),
        IVF_RQ_IDENTIFIER => Some(IVF_RQ_IDENTIFIER),
        DISKANN_IDENTIFIER => Some(DISKANN_IDENTIFIER),
        _ => None,
    }
}

/// Seed legacy combinations through the unrestricted row-tracking append writer.
#[cfg(test)]
pub(super) fn legacy_index_writer(table: &super::Table) -> super::Table {
    table.copy_with_options(HashMap::from([(
        "data-evolution.enabled".into(),
        "false".into(),
    )]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sorted_types_canonicalize_case_insensitively() {
        assert_eq!(normalize_global_index_type("BTREE"), Some("btree"));
        assert_eq!(normalize_global_index_type("Bitmap"), Some("bitmap"));
        assert_eq!(
            normalize_global_index_type("MultiValue"),
            Some("multivalue")
        );
        assert_eq!(normalize_global_index_type("FM"), Some("fm"));
    }

    #[test]
    fn full_text_canonicalizes_case_insensitively() {
        assert_eq!(normalize_global_index_type("full-text"), Some("full-text"));
        assert_eq!(normalize_global_index_type("Full-Text"), Some("full-text"));
        // Full-text is dropped by its own identity, never as a queryable scalar index.
        assert_eq!(normalize_queryable_global_index_type("full-text"), None);
    }

    #[test]
    fn vindex_types_keep_distinct_identity() {
        assert_eq!(normalize_global_index_type("ivf-flat"), Some("ivf-flat"));
        assert_eq!(normalize_global_index_type("IVF-PQ"), Some("ivf-pq"));
        assert_eq!(normalize_global_index_type("IVF-SQ"), Some("ivf-sq"));
        assert_eq!(normalize_global_index_type("IVF-RQ"), Some("ivf-rq"));
        assert_eq!(normalize_global_index_type("DiskANN"), Some("diskann"));
    }

    #[test]
    fn unsupported_types_return_none() {
        assert_eq!(normalize_global_index_type("hash"), None);
        assert_eq!(normalize_global_index_type("lumina"), None);
        assert_eq!(normalize_global_index_type("lumina-vector-ann"), None);
        assert_eq!(normalize_global_index_type("ivf-hnsw-flat"), None);
        assert_eq!(normalize_global_index_type("ivf-hnsw-sq"), None);
        assert_eq!(normalize_global_index_type(""), None);
    }
}
