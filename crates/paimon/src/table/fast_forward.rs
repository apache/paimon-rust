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

//! Filesystem fast-forward, following Java FileSystemBranchManager.fastForward.
//! Only branch metadata changes. Manifests and data files stay shared.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use serde::de::DeserializeOwned;

use super::{BranchManager, SchemaManager, SnapshotManager, Table};
use crate::io::FileIO;
use crate::spec::{Snapshot, TableSchema};
use crate::{Error, Result};

const SNAPSHOT_BATCH_SIZE: usize = 1000;

fn invalid(message: impl Into<String>) -> Error {
    Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

async fn read_metadata<T: DeserializeOwned>(io: &FileIO, path: &str) -> Result<(T, Bytes)> {
    let bytes = io.new_input(path)?.read().await?;
    let value = serde_json::from_slice(&bytes).map_err(|e| Error::DataInvalid {
        message: format!("Invalid branch metadata at '{path}'"),
        source: Some(Box::new(e)),
    })?;
    Ok((value, bytes))
}

async fn same_content(io: &FileIO, path: &str, source: &Bytes) -> Result<bool> {
    let current = io.new_input(path)?.read().await?;
    if current == *source {
        return Ok(true);
    }
    // Writers can serialize the same JSON with different whitespace or key order.
    Ok(matches!(
        (serde_json::from_slice::<serde_json::Value>(&current),
         serde_json::from_slice::<serde_json::Value>(source)),
        (Ok(left), Ok(right)) if left == right
    ))
}

async fn publish(io: &FileIO, path: &str, bytes: Bytes, replace: bool) -> Result<()> {
    if replace && io.exists_file(path).await? {
        if io.new_input(path)?.read().await? == bytes {
            return Ok(());
        }
        // FileIO evicts the cached size and blocks for an overwritten path.
        io.delete_file(path).await?;
    }
    if !io.write_atomic_if_not_exists(path, bytes.clone()).await?
        && io.new_input(path)?.read().await? != bytes
    {
        return Err(invalid(format!(
            "Conflicting metadata at '{path}' during fast-forward"
        )));
    }
    Ok(())
}

impl Table {
    /// Fast-forward this filesystem table from another branch.
    pub async fn fast_forward_from_filesystem(&self, branch: &str) -> Result<()> {
        BranchManager::validate_existing_branch_name(branch)?;
        if branch == self.branch() {
            return Err(invalid(format!(
                "Cannot fast-forward from the current branch '{branch}'"
            )));
        }
        let io = self.file_io();
        let branches = self.filesystem_branch_manager()?;
        if !branches.branch_exists(branch).await? {
            return Err(Error::BranchNotExist {
                full_name: self.identifier().full_name(),
                branch_name: branch.to_owned(),
            });
        }

        let source =
            SnapshotManager::new(io.clone(), self.location().to_owned()).with_branch(branch);
        let earliest = source.earliest_snapshot_id().await?.ok_or_else(|| {
            invalid(format!(
                "Cannot fast-forward branch '{branch}' because it has no snapshot"
            ))
        })?;
        // List snapshots before schemas. A stale LATEST hint must neither omit
        // a committed snapshot nor publish one that is missing from the listing.
        let mut ids = source.list_all_ids().await?;
        ids.retain(|id| *id >= earliest);
        if ids.first() != Some(&earliest)
            || ids
                .windows(2)
                .any(|pair| pair[0].checked_add(1) != Some(pair[1]))
        {
            return Err(invalid(format!("Missing snapshot in branch '{branch}'")));
        }
        let latest = *ids.last().unwrap();
        let source_schemas =
            SchemaManager::new(io.clone(), self.location().to_owned()).with_branch(branch);
        let mut schemas = BTreeMap::new();
        for id in source_schemas.list_all_ids().await? {
            let (schema, bytes) =
                read_metadata::<TableSchema>(io, &source_schemas.schema_path(id)).await?;
            if schema.id() != id {
                return Err(invalid(format!(
                    "Mismatched schema id in branch '{branch}' at schema {id}"
                )));
            }
            schemas.insert(id, bytes);
        }

        let target = self.snapshot_manager();
        let target_ids = target.list_all_ids().await?;
        let target_schemas = self.schema_manager();
        let schema_ids = target_schemas.list_all_ids().await?;
        let append = self
            .is_branch_prefix(&ids, &target_ids, &schemas, &schema_ids, &source)
            .await?;
        let start = if append {
            ids.partition_point(|id| id <= target_ids.last().unwrap())
        } else {
            0
        };

        // Validate the first batch before changing the target. Keep the original
        // bytes, including fields unknown to this reader, bounded to one batch.
        let mut batches = ids[start..].chunks(SNAPSHOT_BATCH_SIZE);
        let mut pending = read_snapshot_batch(
            &source,
            &source_schemas,
            &schemas,
            batches.next().unwrap_or_default(),
        )
        .await?;
        let tags = self.tag_manager();
        if !append {
            // Remove obsolete tags and changelogs first. After a partial copy
            // a retry may see a prefix and only append the remainder.
            let obsolete_tags = tags.list_all().await?;
            io.delete_file(&target.latest_hint_path()).await?;
            for (name, snapshot) in obsolete_tags {
                if snapshot.id() >= earliest {
                    tags.delete(&name).await?;
                }
            }
            self.changelog_manager()
                .delete_after(earliest.saturating_sub(1))
                .await?;
            for id in target_ids.into_iter().filter(|id| *id >= earliest) {
                target.delete_snapshot(id).await?;
            }
            target.write_earliest_hint(earliest).await?;
        }

        for (&id, bytes) in &schemas {
            if !append || schema_ids.binary_search(&id).is_err() {
                publish(io, &target_schemas.schema_path(id), bytes.clone(), !append).await?;
            }
        }
        if !append {
            let earliest_schema = pending[0].1;
            for id in schema_ids {
                if id >= earliest_schema && !schemas.contains_key(&id) {
                    io.delete_file(&target_schemas.schema_path(id)).await?;
                }
            }
        }
        loop {
            for (id, _, bytes) in pending {
                publish(io, &target.snapshot_path(id), bytes, false).await?;
            }
            let Some(batch) = batches.next() else {
                break;
            };
            pending = read_snapshot_batch(&source, &source_schemas, &schemas, batch).await?;
        }

        let source_tags = tags.with_branch(branch);
        for name in source_tags.list_all_names().await? {
            if let Some((snapshot, bytes)) = source_tags.get_with_bytes(&name).await? {
                if snapshot.id() <= latest
                    && schema_matches(io, &source_schemas, &schemas, snapshot.schema_id()).await?
                {
                    publish(io, &tags.tag_path(&name), bytes, true).await?;
                }
            }
        }
        target.write_latest_hint(latest).await
    }

    /// Appending preserves existing tags and the creation time of schema files.
    /// Matching ids alone are insufficient after a branch has diverged.
    async fn is_branch_prefix(
        &self,
        ids: &[i64],
        target_ids: &[i64],
        schemas: &BTreeMap<i64, Bytes>,
        schema_ids: &[i64],
        source: &SnapshotManager,
    ) -> Result<bool> {
        let overlap = &target_ids[target_ids.partition_point(|id| *id < ids[0])..];
        if overlap.is_empty()
            || !ids[ids.partition_point(|id| *id < target_ids[0])..].starts_with(overlap)
            || schema_ids.is_empty()
            || !schemas.keys().take(schema_ids.len()).eq(schema_ids)
        {
            return Ok(false);
        }
        let target = self.snapshot_manager();
        for &id in overlap {
            let bytes = self
                .file_io()
                .new_input(&source.snapshot_path(id))?
                .read()
                .await?;
            if !same_content(self.file_io(), &target.snapshot_path(id), &bytes).await? {
                return Ok(false);
            }
        }
        for &id in schema_ids {
            if !same_content(
                self.file_io(),
                &self.schema_manager().schema_path(id),
                &schemas[&id],
            )
            .await?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

// A source rollback can reuse an id with a different schema while a batch
// is being read. Check each referenced schema after reading its snapshots.
async fn read_snapshot_batch(
    source: &SnapshotManager,
    source_schemas: &SchemaManager,
    schemas: &BTreeMap<i64, Bytes>,
    ids: &[i64],
) -> Result<Vec<(i64, i64, Bytes)>> {
    let io = source.file_io();
    let mut snapshots = Vec::with_capacity(ids.len());
    let mut referenced = BTreeSet::new();
    for &id in ids {
        let (snapshot, bytes) = read_metadata::<Snapshot>(io, &source.snapshot_path(id)).await?;
        if snapshot.id() != id {
            return Err(invalid(format!("Mismatched snapshot id at snapshot {id}")));
        }
        referenced.insert(snapshot.schema_id());
        snapshots.push((id, snapshot.schema_id(), bytes));
    }
    for id in referenced {
        if !schema_matches(io, source_schemas, schemas, id).await? {
            return Err(invalid(format!(
                "Missing or changed source schema {id} during fast-forward"
            )));
        }
    }
    Ok(snapshots)
}

async fn schema_matches(
    io: &FileIO,
    source: &SchemaManager,
    schemas: &BTreeMap<i64, Bytes>,
    id: i64,
) -> Result<bool> {
    let Some(bytes) = schemas.get(&id) else {
        return Ok(false);
    };
    let path = source.schema_path(id);
    Ok(io.exists_file(&path).await? && same_content(io, &path, bytes).await?)
}
