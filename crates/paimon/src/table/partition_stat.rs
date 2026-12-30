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

//! Per-partition statistics computed by scanning the selected snapshot's manifest entries.
//!
//! Mirrors what Java Paimon exposes via the `$partitions` system table for runtime introspection.

use std::collections::HashMap;

use crate::spec::{CoreOptions, PartitionComputer, PartitionEntry};
use crate::table::Table;

/// Per-partition aggregated statistics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionStat {
    /// Partition key/value mapping (e.g. `{"dt": "2024-01-01", "hr": "10"}`).
    pub partition: HashMap<String, String>,
    /// Total record count across all live data files.
    pub record_count: i64,
    /// Live data file count.
    pub file_count: u64,
    /// Total bytes for live data files.
    pub total_size_bytes: u64,
}

impl Table {
    /// Compute per-partition statistics from the selected snapshot.
    ///
    /// Mirrors [`crate::catalog::list_partitions_from_file_system`]: streams slim
    /// manifest entries in two phases (netting DELETE entries before
    /// aggregating surviving ADD entries) without decoding column-level stats,
    /// returning partitions ordered deterministically by serialized partition
    /// bytes.
    ///
    /// Like Java `AbstractFileStoreScan.readPartitionEntries`, [`crate::TableScan`],
    /// and [`Table::partition_row_counts`], this assumes Paimon's manifest
    /// invariant that each file [`crate::spec::Identifier`] is added at most once
    /// and deleted at most once across a snapshot's base and delta manifests.
    /// Duplicate `ADD` entries for the same identifier are unsupported and are
    /// not deduplicated, keeping memory bounded by partitions and delete entries
    /// rather than all live files.
    ///
    /// **Warning:** This method reads all manifest lists and entries from the selected snapshot.
    /// For tables with a large number of manifests, this operation can be expensive.
    ///
    /// Returns an empty Vec when the table has no snapshots yet.
    pub async fn partition_stats(&self) -> crate::Result<Vec<PartitionStat>> {
        let schema = self.schema();
        let core = CoreOptions::new(schema.options());
        let computer = PartitionComputer::new(
            schema.partition_keys(),
            schema.fields(),
            core.partition_default_name(),
            core.legacy_partition_name(),
        )?;

        partition_stats_from_entries(
            self.new_read_builder()
                .new_scan()
                .with_all_levels()
                .list_partition_entries()
                .await?,
            &computer,
        )
    }

    /// List all partition values present in the selected snapshot.
    ///
    /// **Warning:** This method computes partition statistics which reads all manifest lists
    /// and entries. For large tables, this operation can be expensive.
    ///
    /// Returns an empty Vec when the table has no snapshots yet.
    pub async fn list_partitions(&self) -> crate::Result<Vec<HashMap<String, String>>> {
        Ok(self
            .partition_stats()
            .await?
            .into_iter()
            .map(|s| s.partition)
            .collect())
    }
}

fn partition_stats_from_entries(
    entries: Vec<PartitionEntry>,
    computer: &PartitionComputer,
) -> crate::Result<Vec<PartitionStat>> {
    entries
        .into_iter()
        .map(|entry| {
            Ok(PartitionStat {
                partition: computer
                    .generate_part_values(&entry.partition)?
                    .into_iter()
                    .collect(),
                record_count: entry.record_count,
                file_count: entry.file_count as u64,
                total_size_bytes: entry.file_size_in_bytes as u64,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Identifier;
    use crate::io::FileIOBuilder;
    use crate::spec::stats::BinaryTableStats;
    use crate::spec::{
        CommitKind, DataFileMeta, DataType, FileKind, IntType, Manifest, ManifestEntry,
        ManifestFileMeta, ManifestList, Schema, Snapshot, TableSchema, EMPTY_SERIALIZED_ROW,
    };

    #[tokio::test]
    async fn test_query_auth_table_refuses_partition_stats_and_listing() {
        let table = crate::table::query_auth_table();
        for (err, what) in [
            (
                table.partition_stats().await.unwrap_err(),
                "partition stats",
            ),
            (
                table.list_partitions().await.unwrap_err(),
                "partition listing",
            ),
        ] {
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("query-auth.enabled")),
                "{what} on a query-auth.enabled table must fail closed, got {err:?}"
            );
        }
    }

    /// Build a minimal synthetic ManifestEntry for unit testing.
    fn make_entry(
        kind: FileKind,
        partition: Vec<u8>,
        file_name: &str,
        level: i32,
        row_count: i64,
    ) -> ManifestEntry {
        let stats = BinaryTableStats::empty();
        let file = DataFileMeta {
            file_name: file_name.to_string(),
            file_size: row_count * 100,
            row_count,
            min_key: vec![],
            max_key: vec![],
            key_stats: stats.clone(),
            value_stats: stats,
            min_sequence_number: 0,
            max_sequence_number: 0,
            schema_id: 0,
            level,
            extra_files: vec![],
            creation_time: None,
            delete_row_count: None,
            embedded_index: None,
            file_source: None,
            value_stats_cols: None,
            external_path: None,
            first_row_id: None,
            write_cols: None,
            column_max_sequence_numbers: None,
        };
        ManifestEntry::new(kind, partition, 0, 1, file, 2)
    }

    async fn table_with_manifests(
        name: &str,
        base_entries: &[ManifestEntry],
        delta_entries: &[ManifestEntry],
    ) -> Table {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let location = format!("memory:/partition_stat/{name}");
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", name),
            location.clone(),
            TableSchema::new(0, &schema),
            None,
        );
        let sm = table.snapshot_manager();
        file_io
            .mkdirs(&format!("{}/", sm.manifest_dir()))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{location}/snapshot/"))
            .await
            .unwrap();

        let write_list = |manifest_name: &str, list_name: &str, entries: &[ManifestEntry]| {
            let file_io = file_io.clone();
            let manifest_path = sm.manifest_path(manifest_name);
            let list_path = sm.manifest_path(list_name);
            let manifest_name = manifest_name.to_string();
            let entries = entries.to_vec();
            async move {
                let mut metas = Vec::new();
                if !entries.is_empty() {
                    Manifest::write(&file_io, &manifest_path, &entries)
                        .await
                        .unwrap();
                    let deleted = entries
                        .iter()
                        .filter(|e| *e.kind() == FileKind::Delete)
                        .count() as i64;
                    metas.push(ManifestFileMeta::new(
                        manifest_name,
                        file_io.get_status(&manifest_path).await.unwrap().size as i64,
                        entries.len() as i64 - deleted,
                        deleted,
                        BinaryTableStats::empty(),
                        0,
                    ));
                }
                ManifestList::write_with_size(
                    &file_io,
                    &list_path,
                    &metas,
                    crate::spec::DEFAULT_AVRO_COMPRESSION,
                )
                .await
                .unwrap()
            }
        };

        let base_size = write_list("manifest-base-0", "manifest-list-base-1", base_entries).await;
        let delta_size =
            write_list("manifest-delta-0", "manifest-list-delta-1", delta_entries).await;

        let snapshot = Snapshot::builder()
            .version(3)
            .id(1)
            .schema_id(0)
            .base_manifest_list("manifest-list-base-1".to_string())
            .base_manifest_list_size(Some(base_size))
            .delta_manifest_list("manifest-list-delta-1".to_string())
            .delta_manifest_list_size(Some(delta_size))
            .commit_user("test".to_string())
            .commit_identifier(1)
            .commit_kind(CommitKind::APPEND)
            .time_millis(0)
            .build();
        file_io
            .new_output(&sm.snapshot_path(1))
            .unwrap()
            .write(serde_json::to_vec(&snapshot).unwrap().into())
            .await
            .unwrap();
        file_io
            .new_output(&format!("{location}/snapshot/LATEST"))
            .unwrap()
            .write("1".as_bytes().to_vec().into())
            .await
            .unwrap();

        table
    }

    /// An in-place compaction upgrade (DELETE at level 0 + ADD at level 5)
    /// must keep only the upgraded entry and not double-count.
    #[tokio::test]
    async fn test_compaction_level_upgrade_is_not_double_counted() {
        let empty = EMPTY_SERIALIZED_ROW.clone();
        let table = table_with_manifests(
            "level_upgrade",
            &[make_entry(
                FileKind::Add,
                empty.clone(),
                "file-001.parquet",
                0,
                10,
            )],
            &[
                make_entry(FileKind::Delete, empty.clone(), "file-001.parquet", 0, 10),
                make_entry(FileKind::Add, empty, "file-001.parquet", 5, 10),
            ],
        )
        .await;

        let stats = table.partition_stats().await.unwrap();
        assert_eq!(stats.len(), 1, "expected 1 partition entry");
        assert_eq!(stats[0].record_count, 10);
        assert_eq!(stats[0].file_count, 1);
        assert_eq!(stats[0].total_size_bytes, 1000);
    }

    /// A DELETE entry in delta that cancels the only ADD in base must remove
    /// the partition from the result completely.
    #[tokio::test]
    async fn test_add_then_delete_removes_partition() {
        let empty = EMPTY_SERIALIZED_ROW.clone();
        let table = table_with_manifests(
            "delete_removes_partition",
            &[make_entry(
                FileKind::Add,
                empty.clone(),
                "file-002.parquet",
                0,
                5,
            )],
            &[make_entry(
                FileKind::Delete,
                empty,
                "file-002.parquet",
                0,
                5,
            )],
        )
        .await;

        let stats = table.partition_stats().await.unwrap();
        assert!(
            stats.is_empty(),
            "partition should be gone after its only file is deleted"
        );
    }

    #[test]
    fn test_partition_stats_runs_without_tokio_runtime() {
        assert!(tokio::runtime::Handle::try_current().is_err());
        let empty = EMPTY_SERIALIZED_ROW.clone();
        futures::executor::block_on(async {
            let table = table_with_manifests(
                "no_tokio",
                &[
                    make_entry(FileKind::Add, empty.clone(), "keep.parquet", 0, 10),
                    make_entry(FileKind::Add, empty.clone(), "drop.parquet", 0, 5),
                ],
                &[make_entry(FileKind::Delete, empty, "drop.parquet", 0, 5)],
            )
            .await;

            let stats = table.partition_stats().await.unwrap();
            assert_eq!(stats.len(), 1);
            assert_eq!(stats[0].record_count, 10);
            assert_eq!(stats[0].file_count, 1);
            assert_eq!(stats[0].total_size_bytes, 1000);
        });
    }
}
