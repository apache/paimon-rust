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

mod common;

use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use futures::TryStreamExt;
use paimon::spec::{
    BigIntType, DataField, DataType, IntType, Schema, TableSchema, VarCharType, ROW_KIND_FIELD_ID,
    ROW_KIND_FIELD_NAME, SEQUENCE_NUMBER_FIELD_ID, SEQUENCE_NUMBER_FIELD_NAME,
};
use paimon::table::{AuditLogTable, IncrementalPlan, IncrementalScanMode, IncrementalSplit};

use common::incremental_helpers::{
    make_batch, make_batch_with_kinds, memory_table, persist_table_schema, pk_schema, setup_dirs,
    write_batch,
};

fn collect_audit_rows(batches: &[RecordBatch]) -> Vec<(String, i32, i32)> {
    let mut rows = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        let kind_idx = schema.index_of("rowkind").unwrap();
        let id_idx = schema.index_of("id").unwrap();
        let value_idx = schema.index_of("value").unwrap();
        let kinds = batch
            .column(kind_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let ids = batch
            .column(id_idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let values = batch
            .column(value_idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                kinds.value(row).to_string(),
                ids.value(row),
                values.value(row),
            ));
        }
    }
    rows.sort_unstable();
    rows
}

fn collect_audit_rows_with_sequence(batches: &[RecordBatch]) -> Vec<(String, i64, i32, i32)> {
    let mut rows = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        let kind_idx = schema.index_of("rowkind").unwrap();
        let seq_idx = schema.index_of(SEQUENCE_NUMBER_FIELD_NAME).unwrap();
        let id_idx = schema.index_of("id").unwrap();
        let value_idx = schema.index_of("value").unwrap();
        let kinds = batch
            .column(kind_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let seqs = batch
            .column(seq_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ids = batch
            .column(id_idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let values = batch
            .column(value_idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                kinds.value(row).to_string(),
                seqs.value(row),
                ids.value(row),
                values.value(row),
            ));
        }
    }
    rows.sort_unstable();
    rows
}

#[tokio::test]
async fn audit_log_changelog_scan_exposes_rowkind_as_first_column() {
    let table_path = "memory:/audit_log/changelog_rowkind";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "input"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    let builder = table.new_write_builder();
    let mut write = builder.new_write().unwrap();
    write
        .write_arrow_batch(&make_batch_with_kinds(
            vec![1, 1, 2, 2],
            vec![10, 20, 25, 30],
            vec![0, 1, 2, 3],
        ))
        .await
        .unwrap();
    let messages = write.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();

    let audit = AuditLogTable::new(table.clone());
    let plan = audit
        .new_incremental_scan(IncrementalScanMode::Changelog, 0, 1)
        .plan()
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = audit.to_arrow(&plan).unwrap().try_collect().await.unwrap();

    assert_eq!(batches[0].schema().field(0).name(), "rowkind");
    assert_eq!(
        collect_audit_rows(&batches),
        vec![
            ("+I".to_string(), 1, 10),
            ("+U".to_string(), 2, 25),
            ("-D".to_string(), 2, 30),
            ("-U".to_string(), 1, 20),
        ]
    );
}

#[tokio::test]
async fn audit_log_delta_scan_emits_plus_i_for_all_rows() {
    let table_path = "memory:/audit_log/delta_plus_i";
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .option("bucket", "1")
        .option("bucket-key", "id")
        .build()
        .unwrap();
    let (file_io, table) = memory_table(table_path, TableSchema::new(0, &schema));
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1, 2], vec![10, 20])).await;

    let audit = AuditLogTable::new(table.clone());
    let plan = audit
        .new_incremental_scan(IncrementalScanMode::Delta, 0, 1)
        .plan()
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = audit.to_arrow(&plan).unwrap().try_collect().await.unwrap();

    let rowkind_field = batches[0].schema().field(0).clone();
    assert_eq!(rowkind_field.name(), ROW_KIND_FIELD_NAME);
    assert_eq!(rowkind_field.data_type(), &arrow_schema::DataType::Utf8);
    assert!(rowkind_field.is_nullable());
    assert_eq!(
        rowkind_field.metadata().get("PARQUET:field_id"),
        Some(&ROW_KIND_FIELD_ID.to_string())
    );

    assert_eq!(
        collect_audit_rows(&batches),
        vec![("+I".to_string(), 1, 10), ("+I".to_string(), 2, 20),]
    );
}

#[tokio::test]
async fn audit_log_delta_scan_preserves_pk_row_kinds() {
    let table_path = "memory:/audit_log/delta_rowkind";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "input"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    let builder = table.new_write_builder();
    let mut write = builder.new_write().unwrap();
    write
        .write_arrow_batch(&make_batch_with_kinds(
            // Use distinct keys so the PK writer does not merge multiple
            // changes for one key before the audit read sees the data file.
            vec![1, 2, 3, 4],
            vec![10, 20, 25, 30],
            vec![0, 1, 2, 3],
        ))
        .await
        .unwrap();
    let messages = write.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();

    let audit = AuditLogTable::new(table.clone());
    let plan = audit
        .new_incremental_scan(IncrementalScanMode::Delta, 0, 1)
        .plan()
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = audit.to_arrow(&plan).unwrap().try_collect().await.unwrap();

    assert_eq!(
        collect_audit_rows(&batches),
        vec![
            ("+I".to_string(), 1, 10),
            ("+U".to_string(), 3, 25),
            ("-D".to_string(), 4, 30),
            ("-U".to_string(), 2, 20),
        ]
    );

    let splits = plan.data_splits();
    assert!(splits.iter().all(|split| split.is_streaming()));
    let read = table.new_read_builder().new_read().unwrap();
    let direct: Vec<RecordBatch> = read
        .to_arrow_with_row_kind(&splits)
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(collect_audit_rows(&direct), collect_audit_rows(&batches));
}

#[test]
fn audit_log_rowkind_field_matches_java_special_field() {
    let (_, table) = memory_table("memory:/audit_log/rowkind_field", pk_schema(&[]));
    let field = AuditLogTable::new(table).fields().unwrap().remove(0);

    assert_eq!(field.id(), ROW_KIND_FIELD_ID);
    assert_eq!(field.name(), ROW_KIND_FIELD_NAME);
    assert!(matches!(
        field.data_type(),
        DataType::VarChar(varchar) if varchar.length() == VarCharType::MAX_LENGTH
    ));
}

#[tokio::test]
async fn audit_log_exposes_sequence_number_when_enabled() {
    let table_path = "memory:/audit_log/sequence_number";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "input"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
            ("table-read.sequence-number.enabled", "true"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    let builder = table.new_write_builder();
    let mut write = builder.new_write().unwrap();
    write
        .write_arrow_batch(&make_batch_with_kinds(vec![1, 1], vec![10, 20], vec![0, 1]))
        .await
        .unwrap();
    let messages = write.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();

    let audit = AuditLogTable::new(table.clone());
    let field_names: Vec<String> = audit
        .fields()
        .unwrap()
        .into_iter()
        .map(|f| f.name().to_string())
        .collect();
    assert_eq!(
        field_names,
        vec![
            "rowkind".to_string(),
            SEQUENCE_NUMBER_FIELD_NAME.to_string(),
            "id".to_string(),
            "value".to_string(),
        ]
    );

    let plan = audit
        .new_incremental_scan(IncrementalScanMode::Changelog, 0, 1)
        .plan()
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = audit.to_arrow(&plan).unwrap().try_collect().await.unwrap();
    let batch_schema: Vec<String> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(
        batch_schema,
        vec![
            "rowkind".to_string(),
            SEQUENCE_NUMBER_FIELD_NAME.to_string(),
            "id".to_string(),
            "value".to_string(),
        ]
    );

    let rows = collect_audit_rows_with_sequence(&batches);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|(_, seq, _, _)| *seq >= 0));

    let direct: Vec<RecordBatch> = table
        .new_read_builder()
        .new_read()
        .unwrap()
        .to_arrow_with_row_kind(&plan.data_splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        direct[0]
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>(),
        vec!["rowkind".to_string(), "id".to_string(), "value".to_string()],
        "the Python-compatible row-kind read must not leak the audit-only sequence column",
    );
}

#[tokio::test]
async fn ordinary_read_projection_keeps_sequence_number() {
    let table_path = "memory:/audit_log/ordinary_sequence_projection";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
            ("table-read.sequence-number.enabled", "true"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;
    write_batch(&table, &make_batch(vec![1], vec![10])).await;

    let mut builder = table.new_read_builder();
    builder.with_read_type(vec![
        DataField::new(
            SEQUENCE_NUMBER_FIELD_ID,
            SEQUENCE_NUMBER_FIELD_NAME.to_string(),
            DataType::BigInt(BigIntType::new()),
        ),
        table.schema().fields()[0].clone(),
    ]);
    let plan = builder.new_scan().plan().await.unwrap();
    let batches: Vec<RecordBatch> = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();

    assert_eq!(
        batches[0]
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec![SEQUENCE_NUMBER_FIELD_NAME, "id"]
    );
    assert_eq!(
        batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        1
    );
}

#[tokio::test]
async fn audit_log_current_scan_keeps_delete_and_sequence_number() {
    let table_path = "memory:/audit_log/current_state";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "input"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
            ("table-read.sequence-number.enabled", "true"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1, 2], vec![10, 20])).await;
    let builder = table.new_write_builder();
    let mut write = builder.new_write().unwrap();
    write
        .write_arrow_batch(&make_batch_with_kinds(vec![1, 2], vec![10, 25], vec![3, 2]))
        .await
        .unwrap();
    let messages = write.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();

    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let batches: Vec<RecordBatch> = AuditLogTable::new(table)
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();

    assert_eq!(
        collect_audit_rows_with_sequence(&batches),
        vec![("+U".to_string(), 3, 2, 25), ("-D".to_string(), 2, 1, 10),]
    );
}

#[tokio::test]
async fn audit_log_accepts_append_but_rejects_configured_pk_diff() -> paimon::Result<()> {
    use paimon::Error::Unsupported;

    let append = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .build()?;
    for schema in [TableSchema::new(0, &append), pk_schema(&[])] {
        let path = "memory:/audit_log/tag_diff";
        let (io, table) = memory_table(path, schema);
        setup_dirs(&io, path).await;
        persist_table_schema(&io, path, table.schema()).await;
        write_batch(&table, &make_batch(vec![1, 2], vec![10, 20])).await;
        write_batch(&table, &make_batch(vec![1], vec![11])).await;
        let commit = table.new_write_builder().new_commit();
        commit.truncate_table().await?;
        for (id, name) in [(1, "2026-02-01"), (2, "2026-02-02"), (3, "2026-02-03")] {
            let snapshot = table.snapshot_manager().get_snapshot(id).await?;
            table.tag_manager().create(name, &snapshot).await?;
        }

        let diff = table
            .copy_with_options([("incremental-between-scan-mode".into(), "diff".into())].into());
        for (source, key, range, deleted) in [
            (
                &table,
                "incremental-between",
                "2026-02-01,2026-02-02",
                false,
            ),
            (&table, "incremental-between", "2026-02-02,2026-02-03", true),
            (&table, "incremental-to-auto-tag", "2026-02-03", true),
            (&diff, "incremental-between", "1,2", false),
            (&diff, "incremental-between", "2,3", true),
            (
                &diff,
                "incremental-between-timestamp",
                "0,9223372036854775807",
                true,
            ),
        ] {
            let view = source.copy_with_options([(key.into(), range.into())].into());
            let system = view.new_system_read("audit_log")?.read().await;
            let inserted = [("+I".to_owned(), 1, 11)];
            if table.schema().primary_keys().is_empty() {
                let expected = if deleted { &[] } else { &inserted[..] };
                assert_eq!(collect_audit_rows(&[system?]), expected);
                continue;
            }
            assert!(
                matches!(system, Err(Unsupported { message }) if message.contains("Primary-key DIFF"))
            );
            let audit = AuditLogTable::new(view.clone());
            let scan = audit.new_scan();
            assert!(matches!(scan.plan().await, Err(Unsupported { .. })));
            let reader = view.new_read_builder();
            let plan = reader.new_scan().plan().await?;
            assert_eq!(plan.splits().is_empty(), deleted);
            if !deleted {
                let direct = audit.new_read()?.to_arrow(plan.splits());
                assert!(matches!(direct, Err(Unsupported { .. })));
                let rows = reader.new_read()?.to_arrow_with_row_kind(plan.splits())?;
                let batches: Vec<_> = rows.try_collect().await?;
                assert_eq!(collect_audit_rows(&batches), inserted);
            }
        }
    }
    Ok(())
}

async fn audit_diff_rows(
    table: &paimon::table::Table,
    start: i64,
    end: i64,
) -> Vec<(String, i32, i32)> {
    let audit = AuditLogTable::new(table.clone());
    let plan = audit
        .new_incremental_scan(IncrementalScanMode::Diff, start, end)
        .plan()
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = audit.to_arrow(&plan).unwrap().try_collect().await.unwrap();
    collect_audit_rows(&batches)
}

fn assert_rows_contain(rows: &[(String, i32, i32)], expected: &[(&str, i32, i32)]) {
    for (kind, id, value) in expected {
        assert!(
            rows.iter()
                .any(|(k, i, v)| k == *kind && i == id && v == value),
            "missing rowkind={kind} id={id} value={value} in {rows:?}"
        );
    }
}

fn assert_rows_exclude(rows: &[(String, i32, i32)], excluded: &[(&str, i32, i32)]) {
    for (kind, id, value) in excluded {
        assert!(
            !rows
                .iter()
                .any(|(k, i, v)| k == *kind && i == id && v == value),
            "unexpected rowkind={kind} id={id} value={value} in {rows:?}"
        );
    }
}

#[tokio::test]
async fn audit_log_current_scan_uses_merged_rowkind() {
    for merge_engine in ["partial-update", "aggregation"] {
        let table_path = format!("memory:/audit_log/current_{merge_engine}");
        let (file_io, table) = memory_table(
            &table_path,
            pk_schema(&[
                ("merge-engine", merge_engine),
                ("bucket", "1"),
                ("table-read.sequence-number.enabled", "true"),
            ]),
        );
        setup_dirs(&file_io, &table_path).await;
        persist_table_schema(&file_io, &table_path, table.schema()).await;

        write_batch(&table, &make_batch(vec![1], vec![10])).await;
        let builder = table.new_write_builder();
        let mut write = builder.new_write().unwrap();
        write
            .write_arrow_batch(&make_batch_with_kinds(vec![1], vec![20], vec![2]))
            .await
            .unwrap();
        let messages = write.prepare_commit().await.unwrap();
        builder.new_commit().commit(messages).await.unwrap();

        let plan = table.new_read_builder().new_scan().plan().await.unwrap();
        let batches: Vec<RecordBatch> = AuditLogTable::new(table)
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            collect_audit_rows_with_sequence(&batches),
            vec![("+I".to_string(), 1, 1, 20)],
            "merge-engine={merge_engine}"
        );
    }
}

#[tokio::test]
async fn audit_log_current_scan_respects_ignore_delete() {
    let table_path = "memory:/audit_log/current_ignore_delete";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("merge-engine", "deduplicate"),
            ("ignore-delete", "true"),
            ("bucket", "1"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    let builder = table.new_write_builder();
    let mut write = builder.new_write().unwrap();
    write
        .write_arrow_batch(&make_batch_with_kinds(vec![1], vec![10], vec![3]))
        .await
        .unwrap();
    let messages = write.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();

    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let batches: Vec<RecordBatch> = AuditLogTable::new(table)
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();

    assert_eq!(
        collect_audit_rows(&batches),
        vec![("+I".to_string(), 1, 10)]
    );
}

#[tokio::test]
async fn audit_log_current_scan_supports_first_row() {
    let table_path = "memory:/audit_log/current_first_row";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("merge-engine", "first-row"),
            ("bucket", "1"),
            ("source.split.target-size", "1b"),
            ("source.split.open-file-cost", "1b"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    write_batch(&table, &make_batch(vec![3], vec![30])).await;
    write_batch(&table, &make_batch(vec![1], vec![20])).await;

    let mut limited_reader = table.new_read_builder();
    limited_reader.with_limit(1);
    let limited_plan = limited_reader.new_audit_scan().plan().await.unwrap();
    assert_eq!(
        limited_plan.splits().len(),
        2,
        "audit LIMIT must not discard files needed to resolve row versions"
    );
    assert_eq!(
        limited_plan
            .splits()
            .iter()
            .map(|split| split.data_files().len())
            .sum::<usize>(),
        3,
        "audit LIMIT must retain every physical row version"
    );

    let audit = AuditLogTable::new(table);
    let plan = audit.new_scan().plan().await.unwrap();
    assert_eq!(plan.splits().len(), 2);
    let mut rows = Vec::new();
    for split in plan.splits() {
        let batches: Vec<RecordBatch> = audit
            .new_read()
            .unwrap()
            .to_arrow(std::slice::from_ref(split))
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        rows.extend(collect_audit_rows(&batches));
    }
    rows.sort_unstable();

    assert_eq!(
        rows,
        vec![("+I".to_string(), 1, 10), ("+I".to_string(), 3, 30)]
    );
}

#[tokio::test]
async fn audit_log_diff_scan_emits_row_level_delete_insert_and_updates() {
    let table_path = "memory:/audit_log/diff_range";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "none"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1, 2], vec![10, 20])).await;
    write_batch(&table, &make_batch(vec![2, 3], vec![25, 30])).await;

    let rows = audit_diff_rows(&table, 1, 2).await;
    assert_eq!(
        rows,
        vec![
            ("+I".to_string(), 3, 30),
            ("+U".to_string(), 2, 25),
            ("-U".to_string(), 2, 20),
        ]
    );
}

#[tokio::test]
async fn audit_log_diff_same_snapshot_range_returns_no_rows() {
    let table_path = "memory:/audit_log/diff_same_snapshot";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "none"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1], vec![10])).await;

    let rows = audit_diff_rows(&table, 1, 1).await;
    assert!(
        rows.is_empty(),
        "same start/end snapshot should yield empty diff"
    );
}

#[tokio::test]
async fn audit_log_diff_insert_only_emits_plus_i() {
    let table_path = "memory:/audit_log/diff_insert_only";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "none"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    write_batch(&table, &make_batch(vec![1, 2], vec![10, 20])).await;

    let rows = audit_diff_rows(&table, 1, 2).await;
    assert_eq!(rows, vec![("+I".to_string(), 2, 20)]);
}

#[tokio::test]
async fn audit_log_diff_update_only_emits_minus_u_and_plus_u_from_before_after() {
    let table_path = "memory:/audit_log/diff_update_only";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "none"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    write_batch(&table, &make_batch(vec![1], vec![20])).await;

    let rows = audit_diff_rows(&table, 1, 2).await;
    assert_eq!(
        rows,
        vec![("+U".to_string(), 1, 20), ("-U".to_string(), 1, 10),]
    );
}

#[tokio::test]
async fn audit_log_diff_delete_via_input_delete_row() {
    // Diff compares materialized PK state; input -D removes a key without compact.
    let table_path = "memory:/audit_log/diff_delete_input";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "input"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(
        &table,
        &make_batch_with_kinds(vec![1, 2], vec![10, 20], vec![0, 0]),
    )
    .await;
    write_batch(&table, &make_batch_with_kinds(vec![1], vec![10], vec![3])).await;

    let rows = audit_diff_rows(&table, 1, 2).await;
    assert_rows_contain(&rows, &[("-D", 1, 10)]);
    assert_rows_exclude(&rows, &[("+I", 1, 10), ("-U", 1, 10), ("+U", 1, 10)]);
}

#[tokio::test]
async fn audit_log_diff_mixed_delete_insert_update_without_compact() {
    let table_path = "memory:/audit_log/diff_mixed";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "input"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(
        &table,
        &make_batch_with_kinds(vec![1, 2, 3], vec![10, 20, 30], vec![0, 0, 0]),
    )
    .await;
    write_batch(
        &table,
        &make_batch_with_kinds(vec![1, 2, 4], vec![10, 25, 40], vec![3, 2, 0]),
    )
    .await;

    let rows = audit_diff_rows(&table, 1, 2).await;
    assert_rows_contain(
        &rows,
        &[("-D", 1, 10), ("-U", 2, 20), ("+U", 2, 25), ("+I", 4, 40)],
    );
    assert_rows_exclude(&rows, &[("+I", 3, 30), ("-D", 3, 30)]);
}

#[tokio::test]
async fn audit_log_diff_processes_multiple_bucket_pairs() {
    let table_path = "memory:/audit_log/diff_multi_bucket";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "none"),
            ("merge-engine", "deduplicate"),
            ("bucket", "4"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1, 8], vec![10, 80])).await;
    write_batch(&table, &make_batch(vec![1, 8], vec![11, 81])).await;

    let plan = table
        .new_read_builder()
        .new_incremental_scan(IncrementalScanMode::Diff, 1, 2)
        .plan()
        .await
        .unwrap();
    let diff_pairs = plan
        .splits()
        .iter()
        .filter(|split| matches!(split, paimon::table::IncrementalSplit::DiffPair { .. }))
        .count();
    assert!(
        diff_pairs >= 2,
        "expected multiple (partition,bucket) diff pairs, got {diff_pairs}"
    );

    let rows = audit_diff_rows(&table, 1, 2).await;
    assert_rows_contain(
        &rows,
        &[("-U", 1, 10), ("+U", 1, 11), ("-U", 8, 80), ("+U", 8, 81)],
    );
}

#[tokio::test]
async fn audit_log_diff_merges_multiple_splits_per_bucket_by_primary_key() {
    let table_path = "memory:/audit_log/diff_multi_split_bucket";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "none"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
            ("target-file-size", "1b"),
            ("source.split.target-size", "1b"),
            ("source.split.open-file-cost", "1b"),
            ("num-sorted-run.compaction-trigger", "100"),
        ]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    write_batch(&table, &make_batch(vec![3], vec![30])).await;
    write_batch(&table, &make_batch(vec![1], vec![11])).await;

    let audit = AuditLogTable::new(table.clone());
    let plan = audit
        .new_incremental_scan(IncrementalScanMode::Diff, 2, 3)
        .plan()
        .await
        .unwrap();
    let scrambled = plan
        .splits()
        .iter()
        .cloned()
        .map(|split| match split {
            IncrementalSplit::DiffPair { mut before, after } => {
                assert!(before.len() >= 2, "test requires multiple before splits");
                assert!(after.len() >= 2, "test requires multiple after splits");
                before.reverse();
                IncrementalSplit::DiffPair { before, after }
            }
            other => other,
        })
        .collect();
    let scrambled = IncrementalPlan::try_new(IncrementalScanMode::Diff, scrambled).unwrap();

    let batches: Vec<RecordBatch> = audit
        .to_arrow(&scrambled)
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        collect_audit_rows(&batches),
        vec![("+U".to_string(), 1, 11), ("-U".to_string(), 1, 10),]
    );
}

#[tokio::test]
async fn audit_log_diff_with_sequence_number_enabled_exposes_ordered_columns() {
    use std::collections::HashMap;

    let table_path = "memory:/audit_log/diff_sequence";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[
            ("changelog-producer", "none"),
            ("merge-engine", "deduplicate"),
            ("bucket", "1"),
        ])
        .copy_with_options(HashMap::from([(
            "table-read.sequence-number.enabled".to_string(),
            "true".to_string(),
        )])),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;

    write_batch(&table, &make_batch(vec![1], vec![10])).await;
    write_batch(&table, &make_batch(vec![1], vec![20])).await;

    let audit = AuditLogTable::new(table.clone());
    let field_names: Vec<String> = audit
        .fields()
        .unwrap()
        .into_iter()
        .map(|f| f.name().to_string())
        .collect();
    assert_eq!(
        field_names,
        vec![
            "rowkind".to_string(),
            SEQUENCE_NUMBER_FIELD_NAME.to_string(),
            "id".to_string(),
            "value".to_string(),
        ]
    );

    let plan = audit
        .new_incremental_scan(IncrementalScanMode::Diff, 1, 2)
        .plan()
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = audit.to_arrow(&plan).unwrap().try_collect().await.unwrap();
    let rows = collect_audit_rows_with_sequence(&batches);
    assert_eq!(rows.len(), 2);
    assert_rows_contain(
        &rows
            .iter()
            .map(|(k, _s, i, v)| (k.clone(), *i, *v))
            .collect::<Vec<_>>(),
        &[("-U", 1, 10), ("+U", 1, 20)],
    );
    assert!(rows.iter().all(|(_, seq, _, _)| *seq >= 0));
}

#[tokio::test]
async fn audit_log_rejects_invalid_incremental_plan_at_consumption() {
    let table_path = "memory:/audit_log/invalid_incremental_plan";
    let (file_io, table) = memory_table(
        table_path,
        pk_schema(&[("merge-engine", "deduplicate"), ("bucket", "1")]),
    );
    setup_dirs(&file_io, table_path).await;
    persist_table_schema(&file_io, table_path, table.schema()).await;
    let audit = AuditLogTable::new(table.clone());

    let invalid_kind = IncrementalPlan::new(
        IncrementalScanMode::Delta,
        vec![IncrementalSplit::DiffPair {
            before: Vec::new(),
            after: Vec::new(),
        }],
    );
    let err = match audit.to_arrow(&invalid_kind) {
        Ok(_) => panic!("invalid plans must fail instead of producing an empty audit stream"),
        Err(err) => err,
    };
    assert!(
        matches!(err, paimon::Error::DataInvalid { ref message, .. } if message.contains("DiffPair")),
        "invalid plans must fail instead of producing an empty audit stream: {err:?}"
    );

    let auto = IncrementalPlan::new(IncrementalScanMode::Auto, Vec::new());
    let err = match audit.to_arrow(&auto) {
        Ok(_) => panic!("Auto plans must fail at consumption"),
        Err(err) => err,
    };
    assert!(
        matches!(err, paimon::Error::DataInvalid { ref message, .. } if message.contains("Auto")),
        "Auto plans must fail at consumption: {err:?}"
    );

    let err = IncrementalPlan::try_new(IncrementalScanMode::Auto, Vec::new()).unwrap_err();
    assert!(
        matches!(err, paimon::Error::DataInvalid { ref message, .. } if message.contains("Auto")),
        "try_new must reject unresolved Auto plans: {err:?}"
    );

    let read = table.new_read_builder().new_read().unwrap();
    let err = match read.to_incremental_arrow(&auto) {
        Ok(_) => panic!("the direct incremental reader must validate plans too"),
        Err(err) => err,
    };
    assert!(
        matches!(err, paimon::Error::DataInvalid { ref message, .. } if message.contains("Auto")),
        "the direct incremental reader must validate plans too: {err:?}"
    );
}

#[tokio::test]
async fn streaming_binlog_pairs_in_physical_order_and_stops_at_split_boundaries() {
    let path = "memory:/audit_log/streaming_binlog";
    let (io, table) = memory_table(path, pk_schema(&[("changelog-producer", "input")]));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    // Java consumes the row after -U even if its kind or key differs. The
    // final -U in the first split must not consume the next split's +U.
    write_batch(
        &table,
        &make_batch_with_kinds(vec![1, 2, 3], vec![10, 20, 30], vec![1, 3, 1]),
    )
    .await;
    write_batch(
        &table,
        &make_batch_with_kinds(vec![3, 4], vec![31, 40], vec![2, 0]),
    )
    .await;
    let plan = table
        .new_read_builder()
        .new_incremental_scan(IncrementalScanMode::Changelog, 0, 2)
        .plan()
        .await
        .unwrap();
    assert_eq!(plan.splits().len(), 2);
    for size in ["1", "2", "16"] {
        let table = table.copy_with_options([("read.batch-size".into(), size.into())].into());
        let mut builder = table.new_read_builder();
        builder.with_projection(&["value"]).unwrap();
        let read = builder.new_read().unwrap();
        let mut stream = read.to_streaming_binlog_arrow(&plan).unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            assert_eq!(batch.num_columns(), 2);
            let kinds = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::ListArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let items = values.value(row);
                let ints = items.as_any().downcast_ref::<Int32Array>().unwrap();
                rows.push((kinds.value(row).to_owned(), ints.values().to_vec()));
            }
        }
        assert_eq!(
            rows,
            [
                ("-D".into(), vec![10, 20]),
                ("-U".into(), vec![30]),
                ("+U".into(), vec![31]),
                ("+I".into(), vec![40]),
            ]
        );
    }
}

#[tokio::test]
async fn streaming_binlog_rejects_partial_physical_inputs() {
    let path = "memory:/audit_log/partial_binlog";
    let (io, table) = memory_table(path, pk_schema(&[("changelog-producer", "input")]));
    setup_dirs(&io, path).await;
    persist_table_schema(&io, path, table.schema()).await;
    write_batch(
        &table,
        &make_batch_with_kinds(vec![1, 1], vec![10, 20], vec![1, 2]),
    )
    .await;
    let builder = table.new_read_builder();
    let mode = IncrementalScanMode::Changelog;
    let plan = builder
        .new_incremental_scan(mode, 0, 1)
        .plan()
        .await
        .unwrap();
    let split = plan.data_splits().remove(0);
    let partial = || {
        paimon::DataSplit::builder()
            .with_snapshot(split.snapshot_id())
            .with_partition(split.partition().clone())
            .with_bucket(split.bucket())
            .with_bucket_path(split.bucket_path().into())
            .with_data_files(split.data_files().to_vec())
            .with_streaming(true)
    };
    for input in [
        partial().with_row_ranges(vec![paimon::RowRange::new(0, 0)]),
        partial().with_data_deletion_files(vec![Some(paimon::DeletionFile::new(
            "dv".into(),
            0,
            10,
            Some(1),
        ))]),
    ] {
        let plan =
            IncrementalPlan::try_new(mode, vec![IncrementalSplit::Data(input.build().unwrap())])
                .unwrap();
        let read = builder.new_read().unwrap();
        assert!(matches!(
            read.to_streaming_binlog_arrow(&plan),
            Err(paimon::Error::DataInvalid { .. })
        ));
    }
}
