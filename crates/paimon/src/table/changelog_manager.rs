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

use super::SnapshotManager;
use crate::spec::Snapshot;
use crate::{Error, Result};
use futures::{stream, StreamExt, TryStreamExt};

/// Long-lived changelogs keep the snapshot wire format after snapshot expiration.
#[derive(Debug, Clone)]
pub struct ChangelogManager {
    snapshots: SnapshotManager,
    directory: String,
}

impl ChangelogManager {
    pub(super) fn new(snapshots: SnapshotManager) -> Self {
        let directory = format!("{}/changelog", snapshots.branch_path());
        Self {
            snapshots,
            directory,
        }
    }

    pub fn directory(&self) -> &str {
        &self.directory
    }

    pub fn path(&self, id: i64) -> String {
        format!("{}/changelog-{id}", self.directory)
    }

    pub async fn exists(&self, id: i64) -> Result<bool> {
        self.snapshots.file_io().exists_file(&self.path(id)).await
    }

    pub async fn list_ids(&self) -> Result<Vec<i64>> {
        let entries = match self.snapshots.file_io().list_status(&self.directory).await {
            Ok(entries) => entries,
            Err(Error::IoUnexpected { ref source, .. })
                if source.kind() == opendal::ErrorKind::NotFound =>
            {
                return Ok(Vec::new())
            }
            Err(error) => return Err(error),
        };
        let mut ids: Vec<i64> = entries
            .iter()
            .filter(|entry| !entry.is_dir)
            .filter_map(|entry| {
                let suffix = entry.path.rsplit('/').next()?.strip_prefix("changelog-")?;
                suffix.parse().ok()
            })
            .collect();
        ids.sort_unstable();
        Ok(ids)
    }

    pub async fn get(&self, id: i64) -> Result<Option<Snapshot>> {
        let io = self.snapshots.file_io();
        if io.local_cache().is_some() && !self.exists(id).await? {
            return Ok(None);
        }
        let bytes = match io.new_input(&self.path(id))?.read().await {
            Ok(bytes) => bytes,
            Err(Error::IoUnexpected { ref source, .. })
                if source.kind() == opendal::ErrorKind::NotFound =>
            {
                return Ok(None)
            }
            Err(error) => return Err(error),
        };
        if bytes.iter().all(u8::is_ascii_whitespace) {
            return Ok(None);
        }
        let snapshot: Snapshot =
            serde_json::from_slice(&bytes).map_err(|err| Error::DataInvalid {
                message: format!("Invalid changelog {id}: {err}"),
                source: Some(Box::new(err)),
            })?;
        if snapshot.id() != id {
            return Err(Error::DataInvalid {
                message: format!(
                    "changelog file id mismatch: in file name is {id}, but file contains snapshot id {}",
                    snapshot.id()
                ),
                source: None,
            });
        }
        Ok(Some(snapshot))
    }

    /// Retain listing order and skip files that expired while opening the list.
    pub async fn list_all(&self) -> Result<Vec<Snapshot>> {
        stream::iter(self.list_ids().await?)
            .map(|id| self.get(id))
            .buffered(16)
            .try_filter_map(|entry| async { Ok(entry) })
            .try_collect()
            .await
    }

    pub async fn commit(&self, id: i64, snapshot: &Snapshot) -> Result<()> {
        let bytes = serde_json::to_vec(snapshot).map_err(|err| Error::DataInvalid {
            message: format!("Cannot serialize changelog {id}: {err}"),
            source: Some(Box::new(err)),
        })?;
        self.snapshots
            .file_io()
            .new_output(&self.path(id))?
            .write(bytes.into())
            .await
    }

    /// Delete changelogs newer than `retained` on this branch, updating LATEST first.
    pub async fn delete_after(&self, retained: i64) -> Result<()> {
        let ids = self.list_ids().await?;
        let keep = ids.partition_point(|&id| id <= retained);
        if keep < ids.len() {
            self.set_latest_hint(Some(ids[..keep].last().copied().unwrap_or(-1)))
                .await?;
            for &id in ids[keep..].iter().rev() {
                self.snapshots.file_io().delete_file(&self.path(id)).await?;
            }
        }
        Ok(())
    }

    pub async fn latest_id(&self) -> Result<Option<i64>> {
        // Java HintFileUtils accepts a positive LATEST when the next file is absent.
        let path = format!("{}/LATEST", self.directory);
        if let Some(id) = self.snapshots.read_hint(&path).await {
            if id > 0 && !self.exists(id.wrapping_add(1)).await? {
                return Ok(Some(id));
            }
        }
        Ok(self.list_ids().await?.last().copied())
    }

    pub async fn earliest_id(&self) -> Result<Option<i64>> {
        let path = format!("{}/EARLIEST", self.directory);
        if let Some(id) = self.snapshots.read_hint(&path).await {
            if self.exists(id).await? {
                return Ok(Some(id));
            }
        }
        Ok(self.list_ids().await?.first().copied())
    }

    async fn set_hint(&self, name: &str, id: Option<i64>) -> Result<()> {
        let path = format!("{}/{name}", self.directory);
        let io = self.snapshots.file_io();
        match id {
            Some(id) => io.new_output(&path)?.write(id.to_string().into()).await,
            None => io.delete_file(&path).await,
        }
    }

    pub async fn set_latest_hint(&self, id: Option<i64>) -> Result<()> {
        self.set_hint("LATEST", id).await
    }

    pub async fn set_earliest_hint(&self, id: Option<i64>) -> Result<()> {
        self.set_hint("EARLIEST", id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIOBuilder;
    use crate::spec::CommitKind;

    fn snapshot(id: i64) -> Snapshot {
        Snapshot::builder()
            .version(3)
            .id(id)
            .schema_id(0)
            .base_manifest_list("base".into())
            .delta_manifest_list("delta".into())
            .commit_user("test".into())
            .commit_identifier(0)
            .commit_kind(CommitKind::APPEND)
            .time_millis(0)
            .build()
    }

    #[tokio::test]
    async fn delete_after_preserves_retained_ids_and_updates_latest_hint() {
        let io = FileIOBuilder::new("memory").build().unwrap();
        let manager = ChangelogManager::new(SnapshotManager::new(io, "memory:/table".into()));
        let latest = format!("{}/LATEST", manager.directory);
        manager.delete_after(2).await.unwrap();
        assert_eq!(manager.snapshots.read_hint(&latest).await, None);

        for id in 1..=4 {
            manager.commit(id, &snapshot(id)).await.unwrap();
        }
        manager.set_latest_hint(Some(4)).await.unwrap();
        manager.delete_after(2).await.unwrap();
        assert_eq!(manager.list_ids().await.unwrap(), vec![1, 2]);
        assert_eq!(manager.snapshots.read_hint(&latest).await, Some(2));
        manager.delete_after(0).await.unwrap();
        assert!(manager.list_ids().await.unwrap().is_empty());
        assert_eq!(manager.snapshots.read_hint(&latest).await, Some(-1));
    }

    #[tokio::test]
    async fn get_rejects_mismatched_snapshot_id() {
        let io = FileIOBuilder::new("memory").build().unwrap();
        let manager = ChangelogManager::new(SnapshotManager::new(io, "memory:/table".into()));
        manager.commit(1, &snapshot(2)).await.unwrap();
        assert!(matches!(
            manager.get(1).await,
            Err(Error::DataInvalid { message, source: None })
                if message == "changelog file id mismatch: in file name is 1, but file contains snapshot id 2"
        ));
    }
}
