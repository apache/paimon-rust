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

use super::partition_filter::PartitionFilter;
use super::SnapshotManager;
use crate::spec::{
    merge_active_entries, Manifest, ManifestEntry, ManifestFileMeta, ManifestList, Snapshot,
};

impl SnapshotManager {
    /// Like Java's ManifestList.readDataManifests, keep the lists in base-then-delta order.
    pub(crate) async fn read_data_manifests(
        &self,
        snapshot: &Snapshot,
    ) -> crate::Result<Vec<ManifestFileMeta>> {
        let base = self.manifest_path(snapshot.base_manifest_list());
        let delta = self.manifest_path(snapshot.delta_manifest_list());
        let (mut manifests, changes) = futures::try_join!(
            ManifestList::read_with_size(self.file_io(), &base, snapshot.base_manifest_list_size()),
            ManifestList::read_with_size(
                self.file_io(),
                &delta,
                snapshot.delta_manifest_list_size()
            ),
        )?;
        manifests.extend(changes);
        Ok(manifests)
    }
}

/// Read active metadata without read-side bucket, level, column, or index pruning.
/// Partition mutations must also see pending files and dedicated column files.
pub(super) async fn read_snapshot_entries(
    manager: &SnapshotManager,
    snapshot: &Snapshot,
    partition_filter: Option<&PartitionFilter>,
) -> crate::Result<Vec<ManifestEntry>> {
    let manifests = manager.read_data_manifests(snapshot).await?;
    read_manifest_entries(manager, &manifests, partition_filter).await
}

/// The active entries of these data manifests.
pub(super) async fn read_manifest_entries(
    manager: &SnapshotManager,
    manifests: &[ManifestFileMeta],
    partition_filter: Option<&PartitionFilter>,
) -> crate::Result<Vec<ManifestEntry>> {
    let file_io = manager.file_io();
    let mut entries = Vec::new();
    for manifest in manifests {
        for entry in Manifest::read_with_size(
            file_io,
            &manager.manifest_path(manifest.file_name()),
            Some(manifest.file_size()),
        )
        .await?
        {
            if let Some(filter) = partition_filter {
                if !filter.matches_entry(entry.partition())? {
                    continue;
                }
            }
            entries.push(entry);
        }
    }
    Ok(merge_active_entries(entries))
}
