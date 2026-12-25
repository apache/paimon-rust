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

    fn path(&self, id: i64) -> String {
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
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|err| Error::DataInvalid {
                message: format!("Invalid changelog {id}: {err}"),
                source: Some(Box::new(err)),
            })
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

    pub(super) async fn delete_after(&self, retained: i64) -> Result<()> {
        let ids = self.list_ids().await?;
        let keep = ids.partition_point(|&id| id <= retained);
        if keep < ids.len() {
            // Rollback publishes the new hint before deleting newer changelogs.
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
