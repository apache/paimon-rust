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

//! SnapshotCommit abstraction for atomic snapshot commits.
//!
//! Reference: [Java SnapshotCommit](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/catalog/SnapshotCommit.java)

use crate::api::rest_api::RESTApi;
use crate::catalog::{validate_branch_name, Identifier};
use crate::spec::{PartitionStatistics, Snapshot};
use crate::table::{SnapshotManager, Table};
use crate::Result;
use async_trait::async_trait;
use std::sync::Arc;

/// Interface to commit a snapshot atomically.
///
/// Two implementations:
/// - `RenamingSnapshotCommit` — atomic no-replace file publication
/// - `RESTSnapshotCommit` — via Catalog API (e.g. REST)
#[async_trait]
pub trait SnapshotCommit: Send + Sync {
    /// Commit the given snapshot. Returns true if successful, false if
    /// another writer won the race. `branch` selects the snapshot namespace;
    /// data files and manifests remain shared under the table location.
    async fn commit(
        &self,
        base_snapshot_uuid: Option<&str>,
        snapshot: &Snapshot,
        branch: &str,
        statistics: &[PartitionStatistics],
    ) -> Result<bool>;
}

impl Table {
    /// Publish a prepared snapshot once, using this table's catalog and branch.
    /// The caller prepares a new snapshot if another writer wins.
    pub async fn commit_snapshot(
        &self,
        base_snapshot_uuid: Option<&str>,
        snapshot: &Snapshot,
        statistics: &[PartitionStatistics],
    ) -> Result<bool> {
        super::write_builder::ensure_table_write_authorized(self)?;
        if self.is_format_table() {
            return Err(crate::Error::Unsupported {
                message: "Format Table does not support snapshot commits".into(),
            });
        }
        if self.is_time_traveled() || self.schema().core_options().has_time_travel_selector() {
            return Err(crate::Error::DataInvalid {
                message: "Cannot commit through a historical table".into(),
                source: None,
            });
        }

        let snapshots = self.snapshot_manager();
        if let Some(env) = self.rest_env() {
            // A resolved schema can select another branch without reloading its UUID.
            if env.identifier().parsed_object_name()?.branch_or_default() != self.branch() {
                return Err(crate::Error::DataInvalid {
                    message: "Snapshot commit requires the REST identity of the target branch"
                        .into(),
                    source: None,
                });
            }
        } else {
            // As in FileStoreCommitImpl, publish only the next ID. Expiration
            // can leave an older file name available for atomic creation.
            let head = snapshots.get_latest_snapshot_id().await?.unwrap_or(0);
            if head.checked_add(1) != Some(snapshot.id()) {
                return Ok(false);
            }
            let schema_id = snapshot.schema_id();
            let path = self.schema_manager().schema_path(schema_id);
            if !self.file_io().exists_file(&path).await? {
                // Distinguish an absent branch from a missing schema version.
                self.latest_filesystem_schema_id().await?;
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Branch '{}' does not contain schema {schema_id}.",
                        self.branch()
                    ),
                    source: None,
                });
            }
        }

        self.new_snapshot_commit(&snapshots)
            .commit(base_snapshot_uuid, snapshot, self.branch(), statistics)
            .await
    }

    pub(super) async fn latest_filesystem_schema_id(&self) -> Result<i64> {
        let latest = self.schema_manager().latest().await?;
        if let Some(schema) = latest {
            return Ok(schema.id());
        }
        // A resolved schema may open a main table without on-disk metadata.
        // Selecting a branch must never implicitly create it during publication.
        if self.is_main_branch() {
            Ok(self.schema().id())
        } else {
            Err(crate::Error::DataInvalid {
                message: format!("Branch '{}' does not exist.", self.branch()),
                source: None,
            })
        }
    }
}

/// A SnapshotCommit using atomic file publication without replacing an existing snapshot.
///
/// Reference: [Java RenamingSnapshotCommit](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/catalog/RenamingSnapshotCommit.java)
pub struct RenamingSnapshotCommit {
    snapshot_manager: SnapshotManager,
}

impl RenamingSnapshotCommit {
    pub fn new(snapshot_manager: SnapshotManager) -> Self {
        Self { snapshot_manager }
    }
}

#[async_trait]
impl SnapshotCommit for RenamingSnapshotCommit {
    async fn commit(
        &self,
        _base_snapshot_uuid: Option<&str>,
        snapshot: &Snapshot,
        branch: &str,
        _statistics: &[PartitionStatistics],
    ) -> Result<bool> {
        // Like Java RenamingSnapshotCommit, the argument selects the metadata
        // namespace even when this publisher was constructed for another branch.
        validate_branch_name(branch)?;
        self.snapshot_manager
            .with_branch(branch)
            .commit_snapshot(snapshot)
            .await
    }
}

/// A SnapshotCommit using REST API to commit (e.g. REST Catalog).
///
/// Reference: [Java CatalogSnapshotCommit](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/catalog/CatalogSnapshotCommit.java)
pub struct RESTSnapshotCommit {
    api: Arc<RESTApi>,
    identifier: Identifier,
    uuid: String,
}

impl RESTSnapshotCommit {
    pub fn new(api: Arc<RESTApi>, identifier: Identifier, uuid: String) -> Self {
        Self {
            api,
            identifier,
            uuid,
        }
    }
}

#[async_trait]
impl SnapshotCommit for RESTSnapshotCommit {
    async fn commit(
        &self,
        base_snapshot_uuid: Option<&str>,
        snapshot: &Snapshot,
        branch: &str,
        statistics: &[PartitionStatistics],
    ) -> Result<bool> {
        let identifier = self.identifier.with_branch(branch)?;
        self.api
            .commit_snapshot(
                &identifier,
                self.uuid.as_str(),
                base_snapshot_uuid,
                snapshot,
                statistics,
            )
            .await
    }
}
