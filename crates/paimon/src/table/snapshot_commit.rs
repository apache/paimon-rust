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
use crate::table::SnapshotManager;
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
    /// Commit the given snapshot. Returns true on success or false on conflict.
    /// A retried write can conflict with its own publication. `branch` selects
    /// the snapshot namespace; data files and manifests remain shared under
    /// the table location.
    async fn commit(
        &self,
        base_snapshot_uuid: Option<&str>,
        snapshot: &Snapshot,
        branch: &str,
        statistics: &[PartitionStatistics],
    ) -> Result<bool>;

    /// Whether every `Ok(false)` guarantees this call never published the snapshot.
    /// Publishers that can replay a successful request must treat its conflict as uncertain.
    fn conflict_is_definite(&self) -> bool {
        false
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
    fn conflict_is_definite(&self) -> bool {
        self.snapshot_manager
            .file_io()
            .atomic_write_conflict_is_definite()
    }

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
                &self.uuid,
                base_snapshot_uuid,
                snapshot,
                statistics,
            )
            .await
    }
}
