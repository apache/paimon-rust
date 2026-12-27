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

//! Mirrors Java [CatalogUtils.listPartitionsFromFileSystem](https://github.com/apache/paimon/blob/release-1.4/paimon-core/src/main/java/org/apache/paimon/catalog/CatalogUtils.java).
//!
//! Used as the catalog-side fallback when a backend doesn't track partitions
//! (e.g. `FileSystemCatalog`, or `RESTCatalog` against a non-metastore server).

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};

use crate::io::FileIO;
use crate::spec::avro::SlimManifestEntry;
use crate::spec::{
    creation_time_epoch_millis_in_zone, BinaryRow, CoreOptions, ManifestFileMeta, Partition,
    PartitionComputer, POSTPONE_BUCKET,
};
use crate::table::manifest_aggregate::{
    aggregate_manifests, SlimPartitionAggregator, RETAINED_ADD_BUDGET,
};
use crate::table::Table;
use crate::Result;

/// Discover Format Table directories or aggregate manifest entries into [`Partition`] rows,
/// matching the shape catalogs would otherwise return from a metastore.
///
/// Streams slim manifest entries in two phases without decoding column-level
/// statistics. Like Java `AbstractFileStoreScan.readPartitionEntries`,
/// [`crate::TableScan`], and [`Table::partition_row_counts`], this assumes
/// Paimon's manifest invariant that each file [`crate::spec::Identifier`] is
/// added at most once and deleted at most once across a snapshot's base and
/// delta manifests; duplicate `ADD` entries for the same identifier are
/// unsupported and are not deduplicated.
pub async fn list_partitions_from_file_system(table: &Table) -> Result<Vec<Partition>> {
    list_with_spec(table, None).await
}

pub(crate) async fn list_with_spec<S: FromIterator<(String, String)>>(
    table: &Table,
    selection: Option<crate::table::ReadSnapshot>,
) -> Result<Vec<Partition<S>>> {
    let schema = table.schema();
    let core = CoreOptions::new(schema.options());
    let computer = PartitionComputer::new(
        schema.partition_keys(),
        schema.fields(),
        core.partition_default_name(),
        core.legacy_partition_name(),
    )?;
    let entries = if table.is_format_table() && !table.has_catalog_managed_partitions() {
        core.ensure_read_authorized()?;
        table
            .discover_format_partition_rows()
            .await?
            .into_iter()
            .map(|partition| FileSystemPartitionEntry {
                partition,
                record_count: Partition::UNKNOWN,
                file_size_in_bytes: Partition::UNKNOWN,
                file_count: Partition::UNKNOWN,
                last_file_creation_time: Some(Partition::UNKNOWN),
                total_buckets: Partition::UNKNOWN_TOTAL_BUCKETS,
            })
            .collect()
    } else {
        let mut read = crate::table::SnapshotRead::new(table.clone());
        read.selection = selection;
        list_partition_entries(&read).await?
    };
    entries
        .into_iter()
        .map(|entry| {
            let spec = computer
                .generate_part_values(&entry.partition)?
                .into_iter()
                .collect();
            Ok(Partition {
                spec,
                record_count: entry.record_count,
                file_size_in_bytes: entry.file_size_in_bytes,
                file_count: entry.file_count,
                last_file_creation_time: entry.last_file_creation_time.unwrap_or(0),
                total_buckets: entry.total_buckets,
                done: false,
                created_at: None,
                created_by: None,
                updated_at: None,
                updated_by: None,
                options: None,
            })
        })
        .collect()
}

/// Typed file statistics shared by filesystem catalog listings and metadata reads.
#[derive(Debug)]
pub(crate) struct FileSystemPartitionEntry {
    pub partition: BinaryRow,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub file_count: i64,
    // Epoch instant, matching Java DataFileMeta.creationTimeEpochMillis.
    pub last_file_creation_time: Option<i64>,
    pub total_buckets: i32,
}

impl Default for FileSystemPartitionEntry {
    fn default() -> Self {
        Self {
            partition: BinaryRow::from_datums(&[]),
            record_count: 0,
            file_size_in_bytes: 0,
            file_count: 0,
            last_file_creation_time: None,
            total_buckets: 0,
        }
    }
}

#[derive(Debug, Default)]
struct PartitionEntryAccum {
    record_count: i64,
    file_size_in_bytes: i64,
    file_count: i64,
    last_file_creation_time: Option<i64>,
    total_buckets: i32,
}

impl PartitionEntryAccum {
    fn add(
        &mut self,
        row_count: i64,
        file_size: i64,
        total_buckets: i32,
        creation_time: Option<DateTime<Utc>>,
        zone: &jiff::tz::TimeZone,
    ) -> Result<()> {
        self.record_count = self.record_count.wrapping_add(row_count);
        self.file_size_in_bytes = self.file_size_in_bytes.wrapping_add(file_size);
        self.file_count += 1;
        self.total_buckets = total_buckets;
        if let Some(time) = creation_time_epoch_millis_in_zone(creation_time, zone)? {
            self.last_file_creation_time = Some(
                self.last_file_creation_time
                    .map_or(time, |old| old.max(time)),
            );
        }
        Ok(())
    }

    fn merge(&mut self, other: Self) {
        if self.file_count == 0 {
            *self = other;
            return;
        }
        if other.file_count == 0 {
            return;
        }
        self.record_count = self.record_count.wrapping_add(other.record_count);
        self.file_size_in_bytes = self
            .file_size_in_bytes
            .wrapping_add(other.file_size_in_bytes);
        self.file_count += other.file_count;
        self.total_buckets = other.total_buckets;
        if let Some(time) = other.last_file_creation_time {
            self.last_file_creation_time = Some(
                self.last_file_creation_time
                    .map_or(time, |old| old.max(time)),
            );
        }
    }
}

struct RetainedPartitionFile {
    row_count: i64,
    file_size: i64,
    total_buckets: i32,
    creation_time: Option<DateTime<Utc>>,
}

struct PartitionListingAggregator {
    zone: jiff::tz::TimeZone,
}

impl SlimPartitionAggregator for PartitionListingAggregator {
    type Accum = PartitionEntryAccum;
    type RetainedPayload = RetainedPartitionFile;

    fn retain(&self, entry: &SlimManifestEntry<'_>) -> Self::RetainedPayload {
        RetainedPartitionFile {
            row_count: entry.row_count,
            file_size: entry.file_size,
            total_buckets: entry.total_buckets,
            creation_time: entry.creation_time,
        }
    }

    fn accumulate_entry(
        &self,
        accum: &mut Self::Accum,
        entry: &SlimManifestEntry<'_>,
    ) -> Result<()> {
        accum.add(
            entry.row_count,
            entry.file_size,
            entry.total_buckets,
            entry.creation_time,
            &self.zone,
        )
    }

    fn accumulate_retained(
        &self,
        accum: &mut Self::Accum,
        _partition: &[u8],
        _bucket: i32,
        _file_name: &str,
        payload: Self::RetainedPayload,
    ) -> Result<()> {
        accum.add(
            payload.row_count,
            payload.file_size,
            payload.total_buckets,
            payload.creation_time,
            &self.zone,
        )
    }

    fn merge(&self, target: &mut Self::Accum, other: Self::Accum) {
        target.merge(other);
    }
}

pub(crate) async fn list_partition_entries(
    table: &crate::table::SnapshotRead,
) -> Result<Vec<FileSystemPartitionEntry>> {
    let options = table.schema().core_options();
    options.ensure_read_authorized()?;
    if options.incremental_or_creation_time_option().is_some() || options.scan_bucket()?.is_some() {
        // CatalogUtils keeps level 0 visible but skips postponed buckets.
        let plan = table
            .new_read_builder()
            .new_scan()
            .with_file_filters(false, options.bucket() == POSTPONE_BUCKET)?
            .plan_files()
            .await?;
        let mut totals = BTreeMap::<_, PartitionEntryAccum>::new();
        let zone = jiff::tz::TimeZone::system();
        for entry in plan.files() {
            let file = entry.file();
            totals.entry(entry.partition().to_vec()).or_default().add(
                file.row_count,
                file.file_size,
                entry.total_buckets(),
                file.creation_time,
                &zone,
            )?;
        }
        return partition_entries(totals);
    }
    let Some(snapshot) = table.resolve_read_snapshot().await? else {
        return Ok(Vec::new());
    };
    let file_io = table.file_io();
    let manager = table.snapshot_manager();
    let manifests = manager.read_data_manifests(&snapshot).await?;
    aggregate_partition_manifests(
        file_io,
        &manager.manifest_dir(),
        manifests,
        jiff::tz::TimeZone::system(),
        RETAINED_ADD_BUDGET,
    )
    .await
}

async fn aggregate_partition_manifests(
    file_io: &FileIO,
    manifest_dir: &str,
    manifests: Vec<ManifestFileMeta>,
    zone: jiff::tz::TimeZone,
    retained_add_budget: i64,
) -> Result<Vec<FileSystemPartitionEntry>> {
    let totals = aggregate_manifests(
        file_io,
        manifest_dir,
        manifests,
        None,
        Arc::new(PartitionListingAggregator { zone }),
        retained_add_budget,
    )
    .await?;
    partition_entries(totals)
}

fn partition_entries(
    totals: BTreeMap<Vec<u8>, PartitionEntryAccum>,
) -> Result<Vec<FileSystemPartitionEntry>> {
    totals
        .into_iter()
        .map(|(bytes, accum)| {
            let partition = if bytes.is_empty() {
                BinaryRow::from_datums(&[])
            } else {
                BinaryRow::from_serialized_bytes(&bytes)?
            };
            Ok(FileSystemPartitionEntry {
                partition,
                record_count: accum.record_count,
                file_size_in_bytes: accum.file_size_in_bytes,
                file_count: accum.file_count,
                last_file_creation_time: accum.last_file_creation_time,
                total_buckets: accum.total_buckets,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIOBuilder;
    use crate::spec::stats::BinaryTableStats;
    use crate::spec::{DataFileMeta, DataType, Datum, FileKind, IntType, Manifest, ManifestEntry};

    const MANIFEST_DIR: &str = "memory:/partition_listing/manifest";

    fn int_partition(value: i32) -> Vec<u8> {
        let datum = Datum::Int(value);
        let typ = DataType::Int(IntType::new());
        BinaryRow::from_datums(&[(Some(&datum), &typ)]).to_serialized_bytes()
    }

    fn make_file(
        name: &str,
        file_size: i64,
        row_count: i64,
        level: i32,
        creation_time: Option<&str>,
    ) -> DataFileMeta {
        // Populate wide column-level stats to ensure slim decoding skips them cleanly.
        let stats = BinaryTableStats::new(vec![1; 64], vec![2; 64], vec![Some(0), None, Some(3)]);
        DataFileMeta {
            file_name: name.into(),
            file_size,
            row_count,
            min_key: vec![0xaa; 32],
            max_key: vec![0xbb; 32],
            key_stats: stats.clone(),
            value_stats: stats,
            min_sequence_number: 1,
            max_sequence_number: 10,
            schema_id: 0,
            level,
            extra_files: vec![],
            creation_time: creation_time.map(|t| t.parse().unwrap()),
            delete_row_count: Some(0),
            embedded_index: None,
            file_source: Some(0),
            value_stats_cols: Some(vec!["a".into(), "b".into(), "c".into()]),
            external_path: None,
            first_row_id: Some(0),
            write_cols: Some(vec!["a".into(), "b".into(), "c".into()]),
            column_max_sequence_numbers: Some(vec![1, 2, 3]),
        }
    }

    async fn write_manifest(
        file_io: &FileIO,
        name: &str,
        entries: &[ManifestEntry],
    ) -> ManifestFileMeta {
        let path = format!("{MANIFEST_DIR}/{name}");
        Manifest::write(file_io, &path, entries).await.unwrap();
        let deleted = entries
            .iter()
            .filter(|e| *e.kind() == FileKind::Delete)
            .count() as i64;
        ManifestFileMeta::new(
            name.to_string(),
            file_io.get_status(&path).await.unwrap().size as i64,
            entries.len() as i64 - deleted,
            deleted,
            BinaryTableStats::empty(),
            0,
        )
    }

    #[tokio::test]
    async fn creation_times_are_compared_as_instants_across_dst_gaps() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        file_io.mkdirs(&format!("{MANIFEST_DIR}/")).await.unwrap();
        let entries: Vec<_> = ["2024-03-10T02:55:00Z", "2024-03-10T03:10:00Z"]
            .into_iter()
            .map(|time| {
                ManifestEntry::new(
                    FileKind::Add,
                    BinaryRow::from_datums(&[]).to_serialized_bytes(),
                    0,
                    8,
                    make_file(time, 10, 1, 0, Some(time)),
                    2,
                )
            })
            .collect();
        let meta = write_manifest(&file_io, "dst-0", &entries).await;
        let rows = aggregate_partition_manifests(
            &file_io,
            MANIFEST_DIR,
            vec![meta],
            jiff::tz::TimeZone::get("America/New_York").unwrap(),
            RETAINED_ADD_BUDGET,
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].record_count, 2);
        assert_eq!(rows[0].file_size_in_bytes, 20);
        assert_eq!(rows[0].file_count, 2);
        assert_eq!(rows[0].total_buckets, 8);
        // 02:55 is shifted through the gap to 03:55 EDT (07:55 UTC), later than 03:10 EDT.
        assert_eq!(rows[0].last_file_creation_time, Some(1_710_057_300_000));
    }

    #[tokio::test]
    async fn two_phase_netting_matches_full_identifier_and_budgets() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        file_io.mkdirs(&format!("{MANIFEST_DIR}/")).await.unwrap();

        let p1 = int_partition(1);
        let p2 = int_partition(2);
        let p3 = int_partition(3);

        let mut ext_add = make_file("ext.parquet", 30, 3, 0, Some("2024-01-01T00:00:05Z"));
        ext_add.external_path = Some("file:///a".into());
        let mut ext_del = ext_add.clone();
        ext_del.external_path = Some("file:///b".into());

        let mut extra_add = make_file("extra.parquet", 40, 4, 0, Some("2024-01-01T00:00:06Z"));
        extra_add.extra_files = vec!["a.idx".into()];
        let mut extra_del = extra_add.clone();
        extra_del.extra_files = vec!["b.idx".into()];

        let mut emb_add = make_file("emb.parquet", 50, 5, 0, Some("2024-01-01T00:00:07Z"));
        emb_add.embedded_index = Some(vec![1]);
        let mut emb_del = emb_add.clone();
        emb_del.embedded_index = Some(vec![2]);

        let mut emb_match = make_file("emb-del.parquet", 999, 99, 0, Some("2025-01-01T00:00:00Z"));
        emb_match.embedded_index = Some(vec![3]);
        let emb_match_del = emb_match.clone();

        let metas = vec![
            // Base ADD-only manifest
            write_manifest(
                &file_io,
                "m-base",
                &[
                    ManifestEntry::new(
                        FileKind::Add,
                        p1.clone(),
                        0,
                        4,
                        make_file("a.parquet", 100, 10, 0, Some("2024-01-01T00:00:01Z")),
                        2,
                    ),
                    ManifestEntry::new(
                        FileKind::Add,
                        p1.clone(),
                        1,
                        4,
                        make_file("upgrade.parquet", 200, 20, 0, Some("2024-01-01T00:00:02Z")),
                        2,
                    ),
                    ManifestEntry::new(
                        FileKind::Add,
                        p2.clone(),
                        0,
                        8,
                        make_file("gone.parquet", 500, 50, 0, Some("2024-01-01T00:00:03Z")),
                        2,
                    ),
                    ManifestEntry::new(
                        FileKind::Add,
                        p3.clone(),
                        0,
                        2,
                        make_file("no-ts.parquet", 75, 7, 0, None),
                        2,
                    ),
                ],
            )
            .await,
            // Mixed ADD + DELETE manifest (in-place level upgrade + non-matching identity deletes)
            write_manifest(
                &file_io,
                "m-delta-1",
                &[
                    ManifestEntry::new(
                        FileKind::Delete,
                        p1.clone(),
                        0,
                        4,
                        make_file("a.parquet", 100, 10, 0, Some("2024-01-01T00:00:01Z")),
                        2,
                    ),
                    ManifestEntry::new(
                        FileKind::Delete,
                        p1.clone(),
                        1,
                        4,
                        make_file("upgrade.parquet", 200, 20, 0, Some("2024-01-01T00:00:02Z")),
                        2,
                    ),
                    ManifestEntry::new(
                        FileKind::Add,
                        p1.clone(),
                        1,
                        4,
                        make_file("upgrade.parquet", 200, 20, 5, Some("2024-01-01T00:00:10Z")),
                        2,
                    ),
                    ManifestEntry::new(FileKind::Delete, p1.clone(), 0, 4, ext_del, 2),
                    ManifestEntry::new(FileKind::Delete, p1.clone(), 0, 4, extra_del, 2),
                    ManifestEntry::new(FileKind::Delete, p1.clone(), 0, 4, emb_del, 2),
                    ManifestEntry::new(FileKind::Delete, p1.clone(), 0, 4, emb_match_del, 2),
                    ManifestEntry::new(FileKind::Add, p1.clone(), 0, 4, ext_add, 2),
                    ManifestEntry::new(FileKind::Add, p1.clone(), 0, 4, extra_add, 2),
                    ManifestEntry::new(FileKind::Add, p1.clone(), 0, 4, emb_add, 2),
                    ManifestEntry::new(FileKind::Add, p1.clone(), 0, 4, emb_match, 2),
                ],
            )
            .await,
            // Pure-DELETE manifest removing p2 completely
            write_manifest(
                &file_io,
                "m-delta-2",
                &[ManifestEntry::new(
                    FileKind::Delete,
                    p2.clone(),
                    0,
                    8,
                    make_file("gone.parquet", 500, 50, 0, Some("2024-01-01T00:00:03Z")),
                    2,
                )],
            )
            .await,
            // Empty manifest metadata (0 adds, 0 deletes) must be skipped without I/O.
            ManifestFileMeta::new(
                "missing-empty-manifest".into(),
                0,
                0,
                0,
                BinaryTableStats::empty(),
                0,
            ),
        ];

        for budget in [RETAINED_ADD_BUDGET, 0, 1] {
            let rows = aggregate_partition_manifests(
                &file_io,
                MANIFEST_DIR,
                metas.clone(),
                jiff::tz::TimeZone::UTC,
                budget,
            )
            .await
            .unwrap();

            assert_eq!(rows.len(), 2, "budget {budget}");

            assert_eq!(rows[0].partition.to_serialized_bytes(), p1);
            assert_eq!(rows[0].record_count, 20 + 3 + 4 + 5, "budget {budget}");
            assert_eq!(
                rows[0].file_size_in_bytes,
                200 + 30 + 40 + 50,
                "budget {budget}"
            );
            assert_eq!(rows[0].file_count, 4, "budget {budget}");
            assert_eq!(rows[0].total_buckets, 4, "budget {budget}");
            // emb-del.parquet had a 2025 timestamp but was deleted, so 2024-01-01T00:00:10Z wins.
            assert_eq!(
                rows[0].last_file_creation_time,
                Some(1_704_067_210_000),
                "budget {budget}"
            );

            assert_eq!(rows[1].partition.to_serialized_bytes(), p3);
            assert_eq!(rows[1].record_count, 7, "budget {budget}");
            assert_eq!(rows[1].file_size_in_bytes, 75, "budget {budget}");
            assert_eq!(rows[1].file_count, 1, "budget {budget}");
            assert_eq!(rows[1].total_buckets, 2, "budget {budget}");
            assert_eq!(rows[1].last_file_creation_time, None, "budget {budget}");
        }
    }

    #[tokio::test]
    async fn many_manifests_merge_concurrently_and_handle_understated_counts() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        file_io.mkdirs(&format!("{MANIFEST_DIR}/")).await.unwrap();

        let p1 = int_partition(1);
        let p2 = int_partition(2);

        // Exceed MANIFEST_READ_CONCURRENCY (32) to exercise bounded concurrent I/O and decoding.
        let mut metas = Vec::new();
        for i in 0..40_i64 {
            let partition = if i % 2 == 0 { p1.clone() } else { p2.clone() };
            let entry = ManifestEntry::new(
                FileKind::Add,
                partition,
                (i % 4) as i32,
                4,
                make_file(&format!("f-{i}.parquet"), 100 + i, 10 + i, 0, None),
                2,
            );
            metas.push(write_manifest(&file_io, &format!("many-{i}"), &[entry]).await);
        }

        // Delete f-0 and add two replacement files, while understating num_added_files = 0
        // so phase 1 must fall back to re-reading this manifest in phase 2.
        let understated_entries = [
            ManifestEntry::new(
                FileKind::Delete,
                p1.clone(),
                0,
                4,
                make_file("f-0.parquet", 100, 10, 0, None),
                2,
            ),
            ManifestEntry::new(
                FileKind::Add,
                p1.clone(),
                0,
                4,
                make_file("f-new-1.parquet", 50, 5, 0, None),
                2,
            ),
            ManifestEntry::new(
                FileKind::Add,
                p1.clone(),
                1,
                4,
                make_file("f-new-2.parquet", 60, 6, 0, None),
                2,
            ),
        ];
        let path = format!("{MANIFEST_DIR}/many-understated");
        Manifest::write(&file_io, &path, &understated_entries)
            .await
            .unwrap();
        metas.push(ManifestFileMeta::new(
            "many-understated".into(),
            file_io.get_status(&path).await.unwrap().size as i64,
            0, // understated!
            1,
            BinaryTableStats::empty(),
            0,
        ));

        let rows = aggregate_partition_manifests(
            &file_io,
            MANIFEST_DIR,
            metas,
            jiff::tz::TimeZone::UTC,
            RETAINED_ADD_BUDGET,
        )
        .await
        .unwrap();

        assert_eq!(rows.len(), 2);

        // p1 had even i in 0..40 (20 files), minus f-0 (rows=10, size=100), plus f-new-1 & f-new-2
        let expected_p1_rows: i64 =
            (0..40).filter(|i| i % 2 == 0).map(|i| 10 + i).sum::<i64>() - 10 + 5 + 6;
        let expected_p1_size: i64 =
            (0..40).filter(|i| i % 2 == 0).map(|i| 100 + i).sum::<i64>() - 100 + 50 + 60;
        assert_eq!(rows[0].partition.to_serialized_bytes(), p1);
        assert_eq!(rows[0].file_count, 21);
        assert_eq!(rows[0].record_count, expected_p1_rows);
        assert_eq!(rows[0].file_size_in_bytes, expected_p1_size);
        assert_eq!(rows[0].total_buckets, 4);

        let expected_p2_rows: i64 = (0..40).filter(|i| i % 2 == 1).map(|i| 10 + i).sum();
        let expected_p2_size: i64 = (0..40).filter(|i| i % 2 == 1).map(|i| 100 + i).sum();
        assert_eq!(rows[1].partition.to_serialized_bytes(), p2);
        assert_eq!(rows[1].file_count, 20);
        assert_eq!(rows[1].record_count, expected_p2_rows);
        assert_eq!(rows[1].file_size_in_bytes, expected_p2_size);
        assert_eq!(rows[1].total_buckets, 4);
    }

    #[tokio::test]
    async fn test_query_auth_table_refuses_partition_listing() {
        let table = crate::table::query_auth_table();
        let err = list_partitions_from_file_system(&table).await.unwrap_err();
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("query-auth.enabled")),
            "listing partitions on a query-auth.enabled table must fail closed, got {err:?}"
        );
    }
}
