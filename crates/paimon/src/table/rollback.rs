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

//! Branch-local rollback, following AbstractFileStoreTable and RollbackHelper.

use super::{Instant, SnapshotManager, Table, TagManager};
use crate::{Error, Result};

impl Table {
    /// Roll back the current branch. As with Java, writers and snapshot
    /// expiration must be stopped while replacing filesystem metadata.
    pub async fn rollback_to(&self, target: &Instant) -> Result<()> {
        super::write_builder::ensure_table_write_authorized(self)?;
        if let Some(rest) = self.rest_env() {
            let identifier = rest.identifier().with_branch(self.branch())?;
            return rest.rollback_to_identifier(&identifier, target, None).await;
        }

        let io = self.file_io();
        let snapshots = self.snapshot_manager();
        let tags = self.tag_manager();
        // Resolve metadata before changing LATEST. A tag can retain an expired
        // snapshot, including when the caller supplied its numeric ID.
        let all_tags = tags.list_all().await?;
        let tag = all_tags.iter().find(|(name, snapshot)| match target {
            Instant::Snapshot { snapshot_id } => snapshot.id() == *snapshot_id,
            Instant::Tag { tag_name } => name == tag_name,
        });
        let id = match target {
            Instant::Snapshot { snapshot_id } => *snapshot_id,
            Instant::Tag { tag_name } => {
                tag.map(|(_, snapshot)| snapshot.id())
                    .ok_or_else(|| Error::TagNotExist {
                        tag_name: tag_name.clone(),
                    })?
            }
        };
        let restore = if snapshots.try_get_snapshot(id).await?.is_none() {
            let (name, _) = tag.ok_or(Error::SnapshotNotExist { snapshot_id: id })?;
            let bytes = io.new_input(&tags.tag_path(name))?.read().await?;
            Some(TagManager::trim_to_snapshot(name, &bytes)?)
        } else {
            None
        };
        // Use actual files, including gaps left by expiration or an interrupted
        // rollback that already moved LATEST. Never delete data or manifests.
        let ids = snapshots.list_all_ids().await?;
        snapshots.write_latest_hint(id).await?;
        for newer in ids.into_iter().rev().take_while(|&n| n > id) {
            snapshots.delete_snapshot(newer).await?;
        }
        clean_changelogs(&snapshots, id).await?;
        for (name, snapshot) in all_tags {
            if snapshot.id() > id {
                tags.delete(&name).await?;
            }
        }
        if let Some(bytes) = restore {
            // Rollback runs with writers stopped. Like Java, restoring a missing
            // file does not require the backend to support atomic publication.
            io.new_output(&snapshots.snapshot_path(id))?
                .write(bytes)
                .await?;
            snapshots.write_earliest_hint(id).await?;
        }
        Ok(())
    }

    /// Resolve the timestamp against retained snapshots on this branch.
    pub async fn rollback_to_timestamp(&self, timestamp_millis: i64) -> Result<()> {
        super::write_builder::ensure_table_write_authorized(self)?;
        let snapshots = self.snapshot_manager();
        let snapshot = match (
            snapshots.earliest_snapshot_id().await?,
            snapshots.get_latest_snapshot_id().await?,
        ) {
            // Java probes snapshot IDs up to the catalog head. A missing file
            // on the search path must fail before sending the rollback request.
            (Some(first), Some(last)) if self.rest_env().is_some() => {
                snapshots
                    .earlier_or_equal_by(first, last, timestamp_millis, |id| id)
                    .await?
            }
            (Some(first), Some(last)) => {
                let ids = snapshots.retained_ids(first, last).await?;
                snapshots
                    .earlier_or_equal_in(&ids, timestamp_millis)
                    .await?
            }
            _ => None,
        }
        .ok_or_else(|| Error::DataInvalid {
            message: format!(
                "No snapshot found with timestamp earlier than or equal to {timestamp_millis}ms."
            ),
            source: None,
        })?;
        self.rollback_to(&Instant::snapshot(snapshot.id())).await
    }
}

async fn clean_changelogs(snapshots: &SnapshotManager, retained: i64) -> Result<()> {
    let io = snapshots.file_io();
    let dir = format!("{}/changelog", snapshots.branch_path());
    let entries = match io.list_status(&dir).await {
        Ok(entries) => entries,
        Err(Error::IoUnexpected { ref source, .. })
            if source.kind() == opendal::ErrorKind::NotFound =>
        {
            return Ok(())
        }
        Err(error) => return Err(error),
    };
    let mut latest = -1;
    let mut newer = Vec::new();
    for entry in entries.into_iter().filter(|entry| !entry.is_dir) {
        let Some(id) = entry
            .path
            .rsplit('/')
            .next()
            .and_then(|name| name.strip_prefix("changelog-"))
            .and_then(|suffix| suffix.parse::<i64>().ok())
        else {
            continue;
        };
        if id > retained {
            newer.push(id);
        } else {
            latest = latest.max(id);
        }
    }
    if !newer.is_empty() {
        io.new_output(&format!("{dir}/LATEST"))?
            .write(latest.to_string().into())
            .await?;
        newer.sort_unstable();
        for id in newer.into_iter().rev() {
            io.delete_file(&format!("{dir}/changelog-{id}")).await?;
        }
    }
    Ok(())
}
