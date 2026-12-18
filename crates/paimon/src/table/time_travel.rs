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

//! Snapshot resolution for time travel, mirroring Java `TimeTravelUtil`.

use crate::spec::{CoreOptions, Snapshot, TimeTravelSelector};
use crate::table::{SnapshotManager, Table, TagManager};
use crate::Error;
use std::collections::HashMap;

const WATERMARK_PREFIX: &str = "watermark-";

/// Resolve the snapshot selected by the time-travel options, if any.
///
/// Returns `Ok(None)` when no time-travel selector is configured. Returns an
/// error for invalid or conflicting selectors, and when the selector does not
/// match any snapshot — callers that need Java `tryTravelToSnapshot`'s silent
/// fallback (keep the current schema on failure) handle the `Err` themselves.
pub(crate) async fn travel_to_snapshot(
    snapshot_manager: &SnapshotManager,
    tag_manager: &TagManager,
    options: &HashMap<String, String>,
) -> crate::Result<Option<Snapshot>> {
    let mut version_tag = None;
    // Java adapts scan.version before checking mutually exclusive selectors.
    // It overwrites the same selector kind, but preserves conflicts with others.
    let mut adapted;
    let options = if let Some(version) = options.get("scan.version") {
        adapted = options.clone();
        adapted.remove("scan.version");
        version_tag = tag_manager.get_for_scan(version).await?;
        let (key, value) = if version_tag.is_some() {
            ("scan.tag-name", version.clone())
        } else if let Some(watermark) = version.strip_prefix(WATERMARK_PREFIX) {
            let value = watermark.parse::<i64>().map_err(|e| Error::DataInvalid {
                message: format!("scan.version '{version}' has an invalid watermark value."),
                source: Some(Box::new(e)),
            })?;
            ("scan.watermark", value.to_string())
        } else if is_snapshot_id_version(version) {
            ("scan.snapshot-id", version.clone())
        } else {
            return Err(Error::DataInvalid {
                message: format!(
                    "scan.version '{version}' is not a valid tag name or snapshot id."
                ),
                source: None,
            });
        };
        adapted.insert(key.to_string(), value);
        &adapted
    } else {
        options
    };
    let core_options = CoreOptions::new(options);

    match core_options.try_time_travel_selector()? {
        Some(TimeTravelSelector::TimestampMillis(ts)) => {
            match snapshot_manager.earlier_or_equal_time_millis(ts).await? {
                Some(s) => Ok(Some(s)),
                None => Err(Error::snapshot_selection_not_found(format!(
                    "No snapshot found with timestamp <= {ts}"
                ))),
            }
        }
        Some(TimeTravelSelector::Watermark(w)) => {
            resolve_watermark(snapshot_manager, w).await.map(Some)
        }
        Some(TimeTravelSelector::Version { .. }) => unreachable!("scan.version was adapted above"),
        Some(TimeTravelSelector::SnapshotId {
            value: v,
            option_name,
        }) => {
            // An explicit snapshot id: parse strictly, never resolve a tag.
            match v.parse::<i64>() {
                Ok(id) => snapshot_manager.get_snapshot(id).await.map(Some),
                Err(_) => Err(Error::DataInvalid {
                    message: format!("{option_name} '{v}' is not a valid snapshot id."),
                    source: None,
                }),
            }
        }
        Some(TimeTravelSelector::TagName {
            value: v,
            option_name: _,
        }) => {
            // Tag selectors never fall back to snapshot ids. Reuse the tag
            // fetched while adapting scan.version when it selected this tag.
            match version_tag {
                Some(snapshot) => Ok(Some(snapshot)),
                None => resolve_tag(tag_manager, v).await.map(Some),
            }
        }
        None => Ok(None),
    }
}

/// Apply the creation-time selectors to the same captured head used by the scan.
pub(super) async fn apply_creation_time(
    table: &Table,
    options: CoreOptions<'_>,
    latest: Option<Snapshot>,
) -> crate::Result<(Option<Snapshot>, Option<i64>)> {
    let Some(time) = options.scan_creation_time_millis()? else {
        return Ok((latest, options.scan_file_creation_time_millis()?));
    };
    let Some(head) = latest else {
        return Ok((None, None));
    };
    if (head.time_millis() as i64) < time {
        return Ok((Some(head), Some(time)));
    }
    let manager = table.snapshot_manager();
    let Some(earliest) = manager.earliest_snapshot_through(head.id()).await? else {
        return Ok((Some(head), Some(time)));
    };
    if (earliest.time_millis() as i64) > time {
        return Ok((Some(head), Some(time)));
    }
    if earliest.time_millis() as i64 == time {
        return Ok((Some(earliest), None));
    }
    let ids = manager.retained_ids(earliest.id(), head.id()).await?;
    if let Some(id) = manager
        .first_id_at_or_after_in(&ids, time)
        .await?
        .filter(|id| *id <= head.id())
    {
        return Ok((Some(manager.get_snapshot(id).await?), None));
    }
    Ok((Some(head), Some(time)))
}

fn is_snapshot_id_version(version: &str) -> bool {
    !version.is_empty() && version.bytes().all(|b| b.is_ascii_digit())
}

async fn resolve_watermark(
    snapshot_manager: &SnapshotManager,
    watermark: i64,
) -> crate::Result<Snapshot> {
    match snapshot_manager.later_or_equal_watermark(watermark).await? {
        Some(snapshot) => Ok(snapshot),
        // Mirrors Java StaticFromWatermarkStartingScanner's error.
        None => Err(Error::snapshot_selection_not_found(format!(
            "There is currently no snapshot later than or equal to watermark[{watermark}]"
        ))),
    }
}

/// Resolve the snapshot a read should use, including the latest-snapshot fallback.
///
/// Reuses a snapshot cached by [`Table::copy_with_time_travel`] so every read path
/// observes the same snapshot/schema pair. A historical schema whose selector was
/// subsequently changed is rejected instead of mixing that stale schema with a
/// different snapshot.
pub(crate) async fn resolve_snapshot(table: &Table) -> crate::Result<Option<Snapshot>> {
    if let Some(view) = &table.travel_snapshot {
        return Ok(view.snapshot().cloned());
    }
    table.ensure_read_snapshot_current()?;

    match travel_to_snapshot(
        &table.snapshot_manager(),
        &table.tag_manager(),
        table.schema().options(),
    )
    .await?
    {
        Some(snapshot) => Ok(Some(snapshot)),
        None => table.snapshot_manager().get_latest_snapshot().await,
    }
}

/// Fetch a tag's snapshot, failing when the tag does not exist.
async fn resolve_tag(tag_manager: &TagManager, name: &str) -> crate::Result<Snapshot> {
    match tag_manager.get_for_scan(name).await? {
        Some(s) => Ok(s),
        None => Err(Error::DataInvalid {
            message: format!("Tag '{name}' doesn't exist."),
            source: None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use crate::catalog::Identifier;
    use crate::io::{FileIO, FileIOBuilder};
    use crate::spec::{CommitKind, DataType, IntType, Schema, SchemaChange, Snapshot, TableSchema};
    use crate::table::{SnapshotManager, Table, TagManager};
    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use std::collections::HashMap;
    use std::sync::Arc;

    fn schema_v0() -> TableSchema {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    fn schema_v1() -> TableSchema {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .column("age", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        TableSchema::new(1, &schema)
    }

    fn make_table(file_io: &FileIO, table_path: &str, schema: TableSchema) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "evolved"),
            table_path.to_string(),
            schema,
            None,
        )
    }

    async fn write_schema_file(file_io: &FileIO, table_path: &str, schema: &TableSchema) {
        file_io
            .mkdirs(&format!("{table_path}/schema/"))
            .await
            .unwrap();
        let path = format!("{table_path}/schema/schema-{}", schema.id());
        let content = serde_json::to_string(schema).unwrap();
        file_io
            .new_output(&path)
            .unwrap()
            .write(content.into())
            .await
            .unwrap();
    }

    fn batch_v0(ids: Vec<i32>, values: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(values)),
            ],
        )
        .unwrap()
    }

    fn batch_v1(ids: Vec<i32>, values: Vec<i32>, ages: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, false),
            ArrowField::new("age", ArrowDataType::Int32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(values)),
                Arc::new(Int32Array::from(ages)),
            ],
        )
        .unwrap()
    }

    async fn write_and_commit(table: &Table, batch: &RecordBatch) {
        let builder = table
            .new_write_builder()
            .with_commit_user("test-user")
            .unwrap();
        let mut write = builder.new_write().unwrap();
        write.write_arrow_batch(batch).await.unwrap();
        let messages = write.prepare_commit().await.unwrap();
        builder
            .try_new_commit()
            .unwrap()
            .commit(messages)
            .await
            .unwrap();
    }

    async fn read_ids(table: &Table) -> Vec<i32> {
        use futures::TryStreamExt;

        let builder = table.new_read_builder();
        let plan = builder.new_scan().plan().await.unwrap();
        let batches: Vec<RecordBatch> = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut ids = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    /// Table with two schema versions and one snapshot per version:
    /// snapshot 1 (schema 0: id, value) and snapshot 2 (schema 1: + age).
    async fn setup_evolved_table() -> (FileIO, String) {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/evolved_table";
        for dir in ["snapshot", "manifest"] {
            file_io
                .mkdirs(&format!("{table_path}/{dir}/"))
                .await
                .unwrap();
        }
        write_schema_file(&file_io, table_path, &schema_v0()).await;
        let table_v0 = make_table(&file_io, table_path, schema_v0());
        write_and_commit(&table_v0, &batch_v0(vec![1, 2, 3], vec![10, 20, 30])).await;

        write_schema_file(&file_io, table_path, &schema_v1()).await;
        let table_v1 = make_table(&file_io, table_path, schema_v1());
        write_and_commit(&table_v1, &batch_v1(vec![4, 5], vec![40, 50], vec![14, 15])).await;

        (file_io, table_path.to_string())
    }

    #[tokio::test]
    async fn externally_resolved_schema_replaces_cached_time_travel() {
        let (io, path) = setup_evolved_table().await;
        let latest = latest_table(&io, &path);
        let historical = latest
            .copy_with_time_travel(options(&[("scan.snapshot-id", "1")]))
            .await
            .unwrap();
        assert_eq!(historical.travel_snapshot().unwrap().id(), 1);
        assert_eq!(historical.schema().id(), 0);
        // The external caller deliberately keeps the old fields while removing
        // the snapshot selector, as Java copyWithoutTimeTravel can do.
        let resolved = historical
            .copy_with_resolved_schema(schema_v0(), "main")
            .unwrap();
        assert_eq!(
            super::resolve_snapshot(&resolved)
                .await
                .unwrap()
                .unwrap()
                .id(),
            2
        );
        assert_eq!(resolved.schema().id(), 0);
        assert_eq!(historical.travel_snapshot().unwrap().id(), 1);
        let selected = resolved
            .copy_with_resolved_schema(
                schema_v0().copy_with_options(options(&[("scan.snapshot-id", "1")])),
                "main",
            )
            .unwrap();
        assert_eq!(
            super::resolve_snapshot(&selected)
                .await
                .unwrap()
                .unwrap()
                .id(),
            1
        );
        assert!(resolved
            .copy_with_resolved_schema(schema_v0(), "../invalid")
            .is_err());
    }

    fn latest_table(file_io: &FileIO, table_path: &str) -> Table {
        make_table(file_io, table_path, schema_v1())
    }

    /// Table whose snapshots carry watermarks, committed directly through
    /// `SnapshotManager` (the Rust commit path never writes watermarks):
    /// snapshot 1 (watermark 100), snapshot 2 (no watermark), snapshot 3
    /// (watermark 300), all on schema 0.
    async fn setup_watermark_table() -> (FileIO, String) {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/watermark_table";
        for dir in ["snapshot", "manifest"] {
            file_io
                .mkdirs(&format!("{table_path}/{dir}/"))
                .await
                .unwrap();
        }
        write_schema_file(&file_io, table_path, &schema_v0()).await;
        let sm = SnapshotManager::new(file_io.clone(), table_path.to_string());
        for (id, watermark) in [(1, Some(100)), (2, None), (3, Some(300))] {
            let snapshot = Snapshot::builder()
                .version(3)
                .id(id)
                .schema_id(0)
                .base_manifest_list(format!("base-list-{id}"))
                .delta_manifest_list(format!("delta-list-{id}"))
                .commit_user("test-user".to_string())
                .commit_identifier(0)
                .commit_kind(CommitKind::APPEND)
                .time_millis(1000 * id as u64)
                .watermark(watermark)
                .build();
            sm.commit_snapshot(&snapshot).await.unwrap();
        }
        (file_io, table_path.to_string())
    }

    fn options(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn test_scan_timestamp_reads_historical_schema_and_rows() {
        use chrono::{Local, TimeZone};
        use futures::TryStreamExt;

        let (io, path) = setup_evolved_table().await;
        let table = latest_table(&io, &path);
        let sm = table.snapshot_manager();
        let base = Local
            .with_ymd_and_hms(2024, 1, 2, 12, 0, 0)
            .unwrap()
            .timestamp_millis();
        // Fix commit times so the exact/between/before boundaries never depend
        // on how quickly the fixture commits complete.
        for (id, millis) in [(1, base + 123), (2, base + 1000)] {
            let mut snapshot = serde_json::to_value(sm.get_snapshot(id).await.unwrap()).unwrap();
            snapshot["timeMillis"] = serde_json::json!(millis);
            io.new_output(&sm.snapshot_path(id))
                .unwrap()
                .write(serde_json::to_vec(&snapshot).unwrap().into())
                .await
                .unwrap();
        }

        for timestamp in ["2024-01-02 12:00:00.123", "2024-01-02T12:00:00.999999999"] {
            let opts = options(&[
                ("scan.timestamp", timestamp),
                ("scan.mode", "from-timestamp"),
            ]);
            let traveled = table
                .copy_with_time_travel_strict(opts.clone())
                .await
                .unwrap();
            assert_eq!(traveled.schema().id(), 0);
            assert_eq!(traveled.travel_snapshot().unwrap().id(), 1);
            let builder = traveled.new_read_builder();
            let plan = builder.new_scan().plan().await.unwrap();
            let batches: Vec<RecordBatch> = builder
                .new_read()
                .unwrap()
                .to_arrow(plan.splits())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let ids: Vec<i32> = batches
                .iter()
                .flat_map(|batch| {
                    assert_eq!(batch.num_columns(), 2);
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            assert_eq!(ids, vec![1, 2, 3]);

            let changed =
                traveled.copy_with_options(options(&[("scan.timestamp", "2024-01-02 12:00:01")]));
            assert!(changed.travel_snapshot().is_none());
            let resolved = changed
                .copy_with_time_travel_strict(HashMap::new())
                .await
                .unwrap();
            assert_eq!(resolved.travel_snapshot().unwrap().id(), 2);
            assert_eq!(resolved.schema().id(), 1);

            let pinned = traveled.copy_with_pinned_snapshot(traveled.travel_snapshot());
            assert!(!pinned.schema().options().contains_key("scan.timestamp"));
        }
        for timestamp in ["2024-01-02 12:00:01", "2024-01-02 12:00:02"] {
            let selected = super::resolve_snapshot(
                &table.copy_with_options(options(&[("scan.timestamp", timestamp)])),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(selected.id(), 2);
        }
        for timestamp in ["2024-01-02 12:00:00.122", "bad timestamp"] {
            let selected = table.copy_with_options(options(&[("scan.timestamp", timestamp)]));
            assert!(selected.new_read_builder().new_scan().plan().await.is_err());
        }
    }

    #[tokio::test]
    async fn test_copy_with_time_travel_switches_to_snapshot_schema() {
        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path);

        let traveled = table
            .copy_with_time_travel(options(&[("scan.version", "1")]))
            .await
            .unwrap();

        assert_eq!(traveled.schema().id(), 0);
        let names: Vec<&str> = traveled
            .schema()
            .fields()
            .iter()
            .map(|f| f.name())
            .collect();
        assert_eq!(names, vec!["id", "value"]);
        assert!(traveled.is_time_traveled());
        // Options stay the merged ones, not the historical schema's options.
        assert_eq!(
            traveled.schema().options().get("scan.version"),
            Some(&"1".to_string())
        );
        // The resolved snapshot is cached for scans, and invalidated when the
        // selector changes.
        assert_eq!(traveled.travel_snapshot().map(|s| s.id()), Some(1));
        let recopied = traveled.copy_with_options(options(&[("scan.version", "2")]));
        assert!(recopied.travel_snapshot().is_none());
    }

    fn grouped_schema() -> TableSchema {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("ts", DataType::Int(IntType::new()))
            .column("seq", DataType::Int(IntType::new()))
            .column("amount", DataType::Int(IntType::new()))
            .column("tax", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("merge-engine", "partial-update")
            .option("fields.ts.sequence-group", "amount")
            .option("fields.seq.sequence-group", "tax")
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    #[test]
    fn test_historical_options_restore_reassigned_sequence_groups() {
        let original = grouped_schema()
            .copy_with_options(options(&[("fields.amount.aggregate-function", "sum")]));
        let current = original
            .apply_changes(vec![
                SchemaChange::rename_column("ts".into(), "event_time".into()),
                SchemaChange::set_option("fields.event_time.sequence-group".into(), "tax".into()),
                SchemaChange::set_option("fields.seq.sequence-group".into(), "amount".into()),
                SchemaChange::remove_option("fields.amount.aggregate-function".into()),
                SchemaChange::set_option("fields.tax.aggregate-function".into(), "sum".into()),
            ])
            .unwrap();
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut table = make_table(&io, "memory:/reassigned", current);
        table.apply_snapshot_schema(&original);
        assert_eq!(table.schema().options(), original.options());
    }

    #[test]
    fn test_reselection_through_schema_without_the_renamed_group() {
        let original = grouped_schema()
            .copy_with_options(options(&[("fields.tax.aggregate-function", "sum")]));
        let intermediate = original
            .apply_changes(vec![
                SchemaChange::remove_option("fields.tax.aggregate-function".into()),
                SchemaChange::remove_option("fields.seq.sequence-group".into()),
            ])
            .unwrap();
        let current = intermediate
            .apply_changes(vec![SchemaChange::rename_column(
                "tax".into(),
                "vat".into(),
            )])
            .unwrap();
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut table = make_table(&io, "memory:/intermediate", current.clone());
        // Neither the intermediate schema nor the loaded one groups tax. Only
        // comparing the original snapshot to the loaded table reveals the rename.
        for schema in [&intermediate, &original, &intermediate, &original, &current] {
            table.apply_snapshot_schema(schema);
            assert_eq!(table.schema().options(), schema.options());
        }
    }

    #[test]
    fn test_historical_options_preserve_overrides_and_unrelated_groups() {
        let delete = "partial-update.remove-record-on-sequence-group";
        let original = grouped_schema().copy_with_options(options(&[
            (delete, "ts"),
            ("fields.ts.sequence-group.sort-order", "descending"),
            ("fields.amount.aggregate-function", "sum"),
            ("fields.tax.aggregate-function", "min"),
        ]));
        let current = original
            .apply_changes(vec![
                SchemaChange::rename_column("ts".into(), "event_time".into()),
                SchemaChange::rename_column("amount".into(), "total".into()),
                SchemaChange::set_option(delete.into(), "event_time".into()),
                SchemaChange::set_option("fields.tax.aggregate-function".into(), "max".into()),
            ])
            .unwrap();
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut table = make_table(&io, "memory:/renamed", current)
            .copy_with_options(options(&[("fields.amount.aggregate-function", "max")]))
            .copy_with_options(options(&[("scan.version", "1")]));
        let expected = original.copy_with_options(options(&[
            ("fields.amount.aggregate-function", "max"),
            ("fields.tax.aggregate-function", "max"),
            ("scan.version", "1"),
        ]));
        table.apply_snapshot_schema(&original);
        assert_eq!(table.schema().options(), expected.options());
    }

    #[test]
    fn test_group_rename_preserves_sum_moved_from_default_to_field() {
        let original = grouped_schema()
            .copy_with_options(options(&[("fields.default-aggregate-function", "sum")]));
        let io = FileIOBuilder::new("memory").build().unwrap();
        for (old, new) in [("ts", "event_time"), ("amount", "total")] {
            let current = original
                .apply_changes(vec![
                    SchemaChange::remove_option("fields.default-aggregate-function".into()),
                    SchemaChange::set_option(
                        "fields.amount.aggregate-function".into(),
                        "sum".into(),
                    ),
                    SchemaChange::rename_column(old.into(), new.into()),
                ])
                .unwrap();
            let mut table = make_table(&io, "memory:/default", current);
            table.apply_snapshot_schema(&original);
            let restored = table.schema().options();
            assert_eq!(restored["fields.amount.aggregate-function"], "sum");
            assert!(!restored.contains_key("fields.default-aggregate-function"));
            assert!(!restored.contains_key("fields.tax.aggregate-function"));
        }
    }

    #[tokio::test]
    async fn test_pinned_snapshot_preserves_read_schema_without_rereading() {
        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path)
            .copy_with_options(options(&[("scan.version", "2"), ("custom", "value")]));
        let manager = table.snapshot_manager();
        let snapshot = manager.get_snapshot(1).await.unwrap();
        // Pinning and later resolution must reuse the supplied snapshot, not
        // read it again or switch the table's schema to schema 0.
        file_io
            .delete_file(&manager.snapshot_path(1))
            .await
            .unwrap();
        let pinned = table.copy_with_pinned_snapshot(Some(&snapshot));
        assert_eq!(pinned.schema().id(), table.schema().id());
        assert_eq!(pinned.schema().fields(), table.schema().fields());
        assert_eq!(pinned.schema().options().get("custom").unwrap(), "value");
        assert!(!pinned.schema().options().contains_key("scan.version"));
        assert_eq!(
            pinned.schema().options().get("scan.snapshot-id").unwrap(),
            "1"
        );
        assert_eq!(
            super::resolve_snapshot(&pinned).await.unwrap().unwrap(),
            snapshot
        );
        assert!(table.travel_snapshot().is_none());
    }

    #[tokio::test]
    async fn test_pinning_replaces_prior_supported_scan_modes() {
        use futures::TryStreamExt;
        let (io, path) = setup_evolved_table().await;
        let table = latest_table(&io, &path);
        let snapshot = table.resolve_read_snapshot().await.unwrap().unwrap();
        for extra in [
            options(&[("scan.mode", "from-snapshot"), ("scan.snapshot-id", "1")]),
            options(&[
                ("scan.mode", "from-timestamp"),
                ("scan.timestamp-millis", "0"),
            ]),
            options(&[
                ("scan.mode", "incremental"),
                ("incremental-between-timestamp", "0,9999999999999"),
            ]),
        ] {
            let configured = table.copy_with_options(extra);
            for source in [None, Some(&snapshot)] {
                let view = configured.copy_with_pinned_snapshot(source);
                let plan = view.new_read_builder().new_scan().plan().await.unwrap();
                let builder = view.new_read_builder();
                let batches: Vec<RecordBatch> = builder
                    .new_read()
                    .unwrap()
                    .to_arrow(plan.splits())
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
                assert_eq!(rows, if source.is_some() { 5 } else { 0 });
                assert!(!view
                    .schema()
                    .options()
                    .contains_key("incremental-between-timestamp"));
            }
        }
    }

    #[tokio::test]
    async fn test_pinned_empty_view_survives_commits_and_option_copies() {
        let io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/pinned_empty";
        write_schema_file(&io, path, &schema_v0()).await;
        let table = make_table(&io, path, schema_v0());
        let pinned = table.copy_with_pinned_snapshot(None);
        write_and_commit(&table, &batch_v0(vec![1, 2], vec![10, 20])).await;

        assert_eq!(
            table.resolve_read_snapshot().await.unwrap().unwrap().id(),
            1
        );
        for view in [
            pinned.clone(),
            pinned.copy_with_options(options(&[("read.batch-size", "1")])),
        ] {
            assert!(view.resolve_read_snapshot().await.unwrap().is_none());
            assert!(view
                .new_read_builder()
                .new_scan()
                .plan()
                .await
                .unwrap()
                .splits()
                .is_empty());
            assert!(view.is_time_traveled());
            assert!(!view.has_resolved_travel_snapshot());
            assert!(crate::catalog::list_partitions_from_file_system(&view)
                .await
                .unwrap()
                .is_empty());
            assert!(view.partition_row_counts().await.unwrap().is_empty());
        }
        for extra in [
            options(&[("scan.mode", "default")]),
            options(&[("incremental-between-timestamp", "0,9999999999999")]),
        ] {
            let changed = pinned.copy_with_options(extra);
            assert!(changed.resolve_read_snapshot().await.is_err());
            assert!(changed.new_read_builder().new_scan().plan().await.is_err());
        }
        // Changing the selector must not silently reuse the empty view or the
        // schema captured by that view. Explicitly re-resolve the pair.
        let changed = pinned.copy_with_options(options(&[("scan.snapshot-id", "1")]));
        assert!(changed.resolve_read_snapshot().await.is_err());
        let selected = changed.copy_with_time_travel(HashMap::new()).await.unwrap();
        assert_eq!(
            selected
                .resolve_read_snapshot()
                .await
                .unwrap()
                .unwrap()
                .id(),
            1
        );
        let reset = pinned
            .copy_with_resolved_schema(schema_v0(), "main")
            .unwrap();
        assert_eq!(
            reset.resolve_read_snapshot().await.unwrap().unwrap().id(),
            1
        );
        assert!(!reset.is_time_traveled());
    }

    #[tokio::test]
    async fn test_copy_with_time_travel_same_schema_can_append_and_commit() {
        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path);

        // Snapshot 2 carries the current schema, so the schema is not
        // switched. Its read snapshot does not limit append publication.
        let traveled = table
            .copy_with_time_travel(options(&[("scan.version", "2")]))
            .await
            .unwrap();

        assert_eq!(traveled.schema().id(), 1);
        assert!(!traveled.is_time_traveled());
        write_and_commit(&traveled, &batch_v1(vec![6], vec![60], vec![16])).await;
        assert_eq!(read_ids(&table).await, vec![1, 2, 3, 4, 5, 6]);
        assert_eq!(read_ids(&traveled).await, vec![1, 2, 3, 4, 5]);
        assert_eq!(
            table
                .snapshot_manager()
                .get_latest_snapshot()
                .await
                .unwrap()
                .unwrap()
                .schema_id(),
            1
        );
    }

    #[tokio::test]
    async fn test_copy_with_time_travel_without_selector_is_noop() {
        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path);

        let copied = table.copy_with_time_travel(HashMap::new()).await.unwrap();

        assert_eq!(copied.schema(), table.schema());
        assert!(!copied.is_time_traveled());
    }

    #[tokio::test]
    async fn test_copy_with_time_travel_invalid_selector_falls_back_silently() {
        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path);

        // Not a tag and not a snapshot id: kept latest, error deferred to scan.
        let copied = table
            .copy_with_time_travel(options(&[("scan.version", "no-such-version")]))
            .await
            .unwrap();
        assert_eq!(copied.schema().id(), 1);
        assert!(!copied.is_time_traveled());

        // Conflicting selectors behave the same.
        let copied = table
            .copy_with_time_travel(options(&[
                ("scan.version", "1"),
                ("scan.timestamp-millis", "123"),
            ]))
            .await
            .unwrap();
        assert_eq!(copied.schema().id(), 1);
        assert!(!copied.is_time_traveled());
    }

    #[tokio::test]
    async fn test_copy_with_time_travel_by_timestamp_and_tag() {
        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path);

        let snapshot_manager = SnapshotManager::new(file_io.clone(), table_path.clone());
        let snapshot1 = snapshot_manager.get_snapshot(1).await.unwrap();

        let traveled = table
            .copy_with_time_travel(options(&[(
                "scan.timestamp-millis",
                &snapshot1.time_millis().to_string(),
            )]))
            .await
            .unwrap();
        assert_eq!(traveled.schema().id(), 0);

        let tag_manager = TagManager::new(file_io.clone(), table_path.clone());
        tag_manager.create("v1-tag", &snapshot1).await.unwrap();
        let traveled = table
            .copy_with_time_travel(options(&[("scan.version", "v1-tag")]))
            .await
            .unwrap();
        assert_eq!(traveled.schema().id(), 0);
        assert!(traveled.is_time_traveled());
    }

    #[tokio::test]
    async fn test_time_traveled_table_appends_with_its_schema_and_publishes_latest() {
        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path);

        let traveled = table
            .copy_with_time_travel(options(&[("scan.version", "1")]))
            .await
            .unwrap();

        write_and_commit(&traveled, &batch_v0(vec![6], vec![60])).await;
        let latest_snapshot = table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest_snapshot.id(), 3);
        assert_eq!(latest_snapshot.schema_id(), 1);
        assert_eq!(read_ids(&table).await, vec![1, 2, 3, 4, 5, 6]);
        assert_eq!(read_ids(&traveled).await, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_changing_selector_after_travel_fails_scan() {
        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path);

        let traveled = table
            .copy_with_time_travel(options(&[("scan.version", "1")]))
            .await
            .unwrap();

        // Merging unrelated options keeps the resolved snapshot/schema pair.
        let recopied = traveled.copy_with_options(options(&[("k", "v")]));
        assert_eq!(recopied.travel_snapshot().map(|s| s.id()), Some(1));

        // Changing the selector without re-resolving leaves a historical
        // schema with no matching snapshot; scanning such a copy must fail
        // instead of evolving another snapshot's files to the stale schema.
        let stale = traveled.copy_with_options(options(&[("scan.version", "2")]));
        assert!(stale.travel_snapshot().is_none());
        let err = stale
            .new_read_builder()
            .new_scan()
            .plan()
            .await
            .expect_err("scan after selector change must fail");
        assert!(
            matches!(err, crate::Error::DataInvalid { ref message, .. }
                if message.contains("copy_with_time_travel")),
            "expected stale time-travel state error, got {err:?}"
        );

        // Re-resolving through copy_with_time_travel is the supported path.
        let retraveled = traveled
            .copy_with_time_travel(options(&[("scan.version", "2")]))
            .await
            .unwrap();
        assert_eq!(retraveled.schema().id(), 1);
        assert_eq!(retraveled.travel_snapshot().map(|s| s.id()), Some(2));
    }

    #[tokio::test]
    async fn test_invalid_snapshot_id_error_names_original_option() {
        let (file_io, table_path) = setup_evolved_table().await;
        let opts = options(&[("scan.snapshot-id", "abc")]);
        let sm = SnapshotManager::new(file_io.clone(), table_path.clone());
        let tm = TagManager::new(file_io.clone(), table_path.clone());
        let err = super::travel_to_snapshot(&sm, &tm, &opts)
            .await
            .expect_err("non-numeric snapshot-id must fail");
        match err {
            crate::Error::DataInvalid { message, .. } => {
                assert!(message.contains("scan.snapshot-id"), "got: {message}");
                assert!(!message.contains("scan.version"), "got: {message}");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_time_travel_read_uses_snapshot_schema() {
        use futures::TryStreamExt;

        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path);

        let traveled = table
            .copy_with_time_travel(options(&[("scan.version", "1")]))
            .await
            .unwrap();
        let builder = traveled.new_read_builder();
        let plan = builder.new_scan().plan().await.unwrap();
        let batches: Vec<RecordBatch> = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let names: Vec<String> = batches[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().to_string())
            .collect();
        assert_eq!(names, vec!["id", "value"]);
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 3);

        // Latest table sees both snapshots' data and the evolved schema.
        let builder = table.new_read_builder();
        let plan = builder.new_scan().plan().await.unwrap();
        let batches: Vec<RecordBatch> = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches[0].schema().fields().len(), 3);
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 5);
    }

    #[tokio::test]
    async fn test_copy_with_time_travel_resolves_watermark() {
        let (file_io, table_path) = setup_watermark_table().await;
        let table = make_table(&file_io, &table_path, schema_v0());

        // Exact match on snapshot 1; snapshot 2 carries no watermark and is skipped.
        let traveled = table
            .copy_with_time_travel(options(&[("scan.watermark", "100")]))
            .await
            .unwrap();
        assert_eq!(traveled.travel_snapshot().map(|s| s.id()), Some(1));

        // Between watermarks: the earliest snapshot with watermark >= the value.
        let traveled = table
            .copy_with_time_travel(options(&[("scan.watermark", "150")]))
            .await
            .unwrap();
        assert_eq!(traveled.travel_snapshot().map(|s| s.id()), Some(3));
        assert!(traveled.has_resolved_travel_snapshot());
    }

    #[tokio::test]
    async fn test_scan_version_resolves_java_watermark_prefix_after_tag() {
        let (file_io, table_path) = setup_watermark_table().await;
        let table = make_table(&file_io, &table_path, schema_v0());

        let traveled = table
            .copy_with_time_travel(options(&[("scan.version", "watermark-150")]))
            .await
            .unwrap();
        assert_eq!(traveled.travel_snapshot().map(|s| s.id()), Some(3));

        // Java resolves an existing tag before interpreting the watermark prefix.
        let sm = SnapshotManager::new(file_io.clone(), table_path.clone());
        let snapshot1 = sm.get_snapshot(1).await.unwrap();
        let tm = TagManager::new(file_io.clone(), table_path.clone());
        tm.create("watermark-150", &snapshot1).await.unwrap();
        let tagged = table
            .copy_with_time_travel(options(&[("scan.version", "watermark-150")]))
            .await
            .unwrap();
        assert_eq!(tagged.travel_snapshot().map(|s| s.id()), Some(1));

        let err =
            super::travel_to_snapshot(&sm, &tm, &options(&[("scan.version", "watermark-invalid")]))
                .await
                .expect_err("invalid watermark version must fail");
        assert!(
            matches!(err, crate::Error::DataInvalid { ref message, .. }
                if message.contains("invalid watermark value")),
            "expected watermark parse error, got {err:?}"
        );
    }

    #[tokio::test]
    async fn scan_version_overwrites_same_selector_before_validation() {
        let (io, path) = setup_watermark_table().await;
        let table = make_table(&io, &path, schema_v0());
        let sm = table.snapshot_manager();
        let tm = table.tag_manager();
        tm.create("before", &sm.get_snapshot(1).await.unwrap())
            .await
            .unwrap();
        for (version, key, expected) in [
            ("1", "scan.snapshot-id", 1),
            ("before", "scan.tag-name", 1),
            ("watermark-150", "scan.watermark", 3),
        ] {
            let opts = options(&[("scan.version", version), (key, "invalid-overridden-value")]);
            let snapshot = super::travel_to_snapshot(&sm, &tm, &opts)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(snapshot.id(), expected);
            assert_eq!(opts[key], "invalid-overridden-value");
            let traveled = table.copy_with_time_travel(opts).await.unwrap();
            assert_eq!(traveled.travel_snapshot().map(|s| s.id()), Some(expected));
        }
        for opts in [
            options(&[("scan.version", "1"), ("scan.tag-name", "before")]),
            options(&[("scan.version", "before"), ("scan.snapshot-id", "1")]),
        ] {
            assert!(super::travel_to_snapshot(&sm, &tm, &opts).await.is_err());
        }
    }

    #[tokio::test]
    async fn test_watermark_without_matching_snapshot_fails_at_scan() {
        let (file_io, table_path) = setup_watermark_table().await;
        let table = make_table(&file_io, &table_path, schema_v0());

        // Like Java tryTravelToSnapshot, resolution failure falls back silently...
        let unresolved = table
            .copy_with_time_travel(options(&[("scan.watermark", "301")]))
            .await
            .unwrap();
        assert!(!unresolved.has_resolved_travel_snapshot());

        // ...and the error surfaces at scan planning, naming the watermark.
        let err = unresolved
            .new_read_builder()
            .new_scan()
            .plan()
            .await
            .expect_err("scan with unresolvable watermark must fail");
        assert!(
            matches!(err, crate::Error::DataInvalid { ref message, .. }
                if message.contains("watermark[301]")),
            "expected watermark error, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_watermark_selector_change_invalidates_resolved_snapshot() {
        let (file_io, table_path) = setup_watermark_table().await;
        let table = make_table(&file_io, &table_path, schema_v0());

        let traveled = table
            .copy_with_time_travel(options(&[("scan.watermark", "100")]))
            .await
            .unwrap();
        assert_eq!(traveled.travel_snapshot().map(|s| s.id()), Some(1));

        // Merging unrelated options keeps the resolved snapshot.
        let recopied = traveled.copy_with_options(options(&[("k", "v")]));
        assert_eq!(recopied.travel_snapshot().map(|s| s.id()), Some(1));

        // Changing the watermark invalidates the cached resolution.
        let changed = traveled.copy_with_options(options(&[("scan.watermark", "150")]));
        assert!(changed.travel_snapshot().is_none());
    }

    #[tokio::test]
    async fn test_has_resolved_travel_snapshot_reflects_resolution() {
        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path);

        let resolved = table
            .copy_with_time_travel(options(&[("scan.snapshot-id", "1")]))
            .await
            .unwrap();
        assert!(resolved.has_resolved_travel_snapshot());

        // Nonexistent snapshot id: core silently falls back, helper reports false.
        let unresolved = table
            .copy_with_time_travel(options(&[("scan.snapshot-id", "999")]))
            .await
            .unwrap();
        assert!(!unresolved.has_resolved_travel_snapshot());

        // No selector at all: false.
        let none = table.copy_with_time_travel(HashMap::new()).await.unwrap();
        assert!(!none.has_resolved_travel_snapshot());
    }

    #[tokio::test]
    async fn test_changing_snapshot_id_or_tag_selector_after_travel_invalidates_cache() {
        let (file_io, table_path) = setup_evolved_table().await;
        let table = latest_table(&file_io, &table_path);

        let traveled = table
            .copy_with_time_travel(options(&[("scan.version", "1")]))
            .await
            .unwrap();
        assert_eq!(traveled.travel_snapshot().map(|s| s.id()), Some(1));

        // scan.snapshot-id and scan.tag-name are first-class time-travel
        // selectors, so re-selecting through either on an already-travelled
        // copy must invalidate the cached snapshot — otherwise the stale
        // snapshot would be reused and the new selector silently ignored.
        for selector in ["scan.snapshot-id", "scan.tag-name"] {
            let stale = traveled.copy_with_options(options(&[(selector, "2")]));
            assert!(
                stale.travel_snapshot().is_none(),
                "{selector} must invalidate the cached travel snapshot"
            );
        }
    }

    #[tokio::test]
    async fn test_snapshot_id_selector_rejects_tag_name() {
        let (file_io, table_path) = setup_evolved_table().await;
        // A tag named "v1-tag" exists, but it is not a valid snapshot id.
        let sm = SnapshotManager::new(file_io.clone(), table_path.clone());
        let snapshot1 = sm.get_snapshot(1).await.unwrap();
        let tm = TagManager::new(file_io.clone(), table_path.clone());
        tm.create("v1-tag", &snapshot1).await.unwrap();

        // scan.snapshot-id must only accept a numeric snapshot id; it must not
        // fall back to resolving a tag of the same name.
        let err = super::travel_to_snapshot(&sm, &tm, &options(&[("scan.snapshot-id", "v1-tag")]))
            .await
            .expect_err("scan.snapshot-id must not resolve a tag name");
        assert!(
            matches!(err, crate::Error::DataInvalid { ref message, .. }
                if message.contains("scan.snapshot-id")),
            "expected snapshot-id parse error, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_tag_name_selector_rejects_snapshot_id() {
        let (file_io, table_path) = setup_evolved_table().await;
        // No tag named "1" exists, but snapshot 1 does.
        let sm = SnapshotManager::new(file_io.clone(), table_path.clone());
        let tm = TagManager::new(file_io.clone(), table_path.clone());
        let err = super::travel_to_snapshot(&sm, &tm, &options(&[("scan.tag-name", "1")]))
            .await
            .expect_err("scan.tag-name must not resolve a snapshot id");
        assert!(
            matches!(err, crate::Error::DataInvalid { ref message, .. }
                if message.contains("Tag '1'")),
            "expected missing-tag error, got {err:?}"
        );
    }
}
