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

use super::*;
use arrow_array::{ArrayRef, Int8Array};
use paimon::spec::{DataField, MergeEngine, SchemaChange};
use std::sync::Arc;

fn sparse_schema(id: i64, b_name: &str, b_default: &str, options: &[(&str, &str)]) -> TableSchema {
    let mut schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("a", DataType::Int(IntType::new()))
        .field(
            DataField::new(0, b_name.into(), DataType::Int(IntType::new()))
                .with_default_value(Some(b_default.into())),
        )
        .field(
            DataField::new(0, "c".into(), DataType::Int(IntType::with_nullable(false)))
                .with_default_value(Some("8".into())),
        )
        .primary_key(["id"])
        .option("merge-engine", "sparse-update")
        .option("bucket", "1")
        .option("write-only", "true")
        .option("num-sorted-run.compaction-trigger", "10");
    for (name, value) in options {
        schema = schema.option(*name, *value);
    }
    TableSchema::new(id, &schema.build().unwrap())
}

fn batch(fields: &[(&str, &[Option<i32>])]) -> RecordBatch {
    RecordBatch::try_from_iter(fields.iter().map(|(name, values)| {
        (
            *name,
            Arc::new(Int32Array::from(values.to_vec())) as ArrayRef,
        )
    }))
    .unwrap()
}

fn values(batch: &RecordBatch, row: usize) -> Vec<Option<i32>> {
    batch
        .columns()
        .iter()
        .map(|column| {
            let ints = column.as_any().downcast_ref::<Int32Array>().unwrap();
            ints.is_valid(row).then(|| ints.value(row))
        })
        .collect()
}

fn as_rows(batches: &[RecordBatch]) -> Vec<Vec<Option<i32>>> {
    let mut rows = batches
        .iter()
        .flat_map(|batch| (0..batch.num_rows()).map(|row| values(batch, row)))
        .collect::<Vec<_>>();
    rows.sort_unstable();
    rows
}

fn row<const N: usize>(values: [i32; N]) -> Vec<Option<i32>> {
    values.into_iter().map(Some).collect()
}

async fn compact(table: &Table) -> i64 {
    let builder = table.new_compact_builder();
    let plan = builder.new_planner().unwrap().plan().await.unwrap();
    assert!(!plan.tasks().is_empty());
    let results = execute(table, &plan).await;
    builder
        .new_commit()
        .unwrap()
        .commit_compact(results)
        .await
        .unwrap();
    table
        .snapshot_manager()
        .get_latest_snapshot_id()
        .await
        .unwrap()
        .unwrap()
}

async fn seed(table: &Table) {
    write_batch(
        table,
        &batch(&[
            ("id", &[Some(1)]),
            ("a", &[Some(10)]),
            ("b", &[Some(99)]),
            ("c", &[Some(88)]),
        ]),
    )
    .await;
}

async fn write_a(table: &Table, ids: &[Option<i32>], values: &[Option<i32>]) {
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer
        .with_write_type(vec!["a".into(), "id".into()])
        .unwrap()
        .write_arrow_batch(&batch(&[("a", values), ("id", ids)]))
        .await
        .unwrap();
    builder
        .new_commit()
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
}

fn large_seed() -> RecordBatch {
    let ids = (1..=4096).map(Some).collect::<Vec<_>>();
    let a = vec![Some(10); ids.len()];
    let b = vec![Some(99); ids.len()];
    let c = vec![Some(88); ids.len()];
    batch(&[("id", &ids), ("a", &a), ("b", &b), ("c", &c)])
}

async fn change_rows(table: &Table, start: i64, end: i64) -> Vec<(String, Vec<Option<i32>>)> {
    let reader = table.new_read_builder();
    let plan = reader
        .new_incremental_scan(IncrementalScanMode::Changelog, start, end)
        .plan_combined()
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = reader
        .new_read()
        .unwrap()
        .to_arrow_with_row_kind(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut actual = vec![];
    for batch in batches {
        let kinds = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = batch.project(&[1, 2, 3, 4]).unwrap();
        actual.extend(
            (0..batch.num_rows())
                .map(|index| (kinds.value(index).to_string(), self::values(&values, index))),
        );
    }
    actual
}

#[tokio::test]
async fn sparse_updates_keep_omitted_fields_and_explicit_nulls_across_compaction_and_schema_ids() {
    for format in ["parquet", "orc", "row"] {
        let options = [("file.format", format), ("file.compression", "none")];
        let table = table_with_schema(sparse_schema(0, "b", "7", &options)).await;
        seed(&table).await;
        let builder = table.new_write_builder();
        let mut writer = builder.new_write().unwrap();
        writer
            .with_write_type(vec!["a".into(), "id".into()])
            .unwrap();
        assert!(writer.with_write_type(vec!["a".into()]).is_err());
        writer
            .write_arrow_batch(&batch(&[
                ("a", &[Some(11), Some(21), Some(41)]),
                ("id", &[Some(1), Some(2), Some(4)]),
            ]))
            .await
            .unwrap();
        writer
            .with_write_type(vec!["id".into(), "b".into()])
            .unwrap()
            .write_arrow_batch(&batch(&[("id", &[Some(2), Some(3)]), ("b", &[None, None])]))
            .await
            .unwrap();
        builder
            .new_commit()
            .commit(writer.prepare_commit().await.unwrap())
            .await
            .unwrap();

        let expected = vec![
            row([1, 11, 99, 88]),
            vec![Some(2), Some(21), None, Some(8)],
            vec![Some(3), None, None, Some(8)],
            row([4, 41, 7, 8]),
        ];
        assert_eq!(as_rows(&read(&table, None).await), expected, "{format}");
        compact(&table).await;
        assert_eq!(as_rows(&read(&table, None).await), expected, "{format}");
        assert_eq!(
            as_rows(&read(&table, Some(&["b", "id"])).await),
            vec![
                vec![None, Some(2)],
                vec![None, Some(3)],
                row([7, 4]),
                row([99, 1])
            ],
        );

        // A Java schema change can rename a field and replace its default. Both
        // old values and the metadata referencing its stable ID must survive.
        let evolved = sparse_schema(1, "score", "70", &options);
        persist_table_schema(table.file_io(), table.location(), &evolved).await;
        let table = Table::new(
            table.file_io().clone(),
            table.identifier().clone(),
            table.location().into(),
            evolved,
            None,
        );
        write_a(
            &table,
            &[Some(2), Some(4), Some(5)],
            &[Some(22), Some(42), Some(51)],
        )
        .await;
        assert_eq!(
            as_rows(&read(&table, Some(&["id", "a", "score", "c"])).await),
            vec![
                row([1, 11, 99, 88]),
                vec![Some(2), Some(22), None, Some(8)],
                vec![Some(3), None, None, Some(8)],
                row([4, 42, 7, 8]),
                row([5, 51, 70, 8]),
            ],
            "{format}",
        );
    }
}

#[tokio::test]
async fn sparse_update_predicates_see_merged_values_with_deletion_vectors() {
    let table = table_with_schema(sparse_schema(
        0,
        "b",
        "7",
        &[
            ("deletion-vectors.enabled", "true"),
            ("deletion-vectors.merge-on-read", "true"),
        ],
    ))
    .await;
    seed(&table).await;
    compact(&table).await;
    write_a(&table, &[Some(1)], &[Some(11)]).await;
    let mut builder = table.new_read_builder();
    let predicates = PredicateBuilder::new(table.schema().fields());
    builder.with_filter(paimon::spec::Predicate::and(vec![
        predicates.equal("a", Datum::Int(11)).unwrap(),
        predicates.equal("b", Datum::Int(99)).unwrap(),
    ]));
    builder.with_projection(&["id"]).unwrap();

    let plan = builder
        .new_scan()
        .with_shard(0, 32)
        .unwrap()
        .plan()
        .await
        .unwrap();
    assert_eq!(
        plan.splits()
            .iter()
            .map(|split| split.data_files().len())
            .sum::<usize>(),
        2
    );
    let actual: Vec<RecordBatch> = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(as_rows(&actual), vec![row([1])]);
    let plan = builder
        .new_scan()
        .with_shard(1, 32)
        .unwrap()
        .plan()
        .await
        .unwrap();
    assert!(plan.splits().is_empty());
    compact(&table).await;
    assert_eq!(
        as_rows(&read(&table, None).await),
        vec![row([1, 11, 99, 88])]
    );
}

#[tokio::test]
async fn sparse_update_changelogs_expose_merged_images() {
    for producer in ["lookup", "full-compaction"] {
        let table = table_with_schema(sparse_schema(
            0,
            "b",
            "7",
            &[
                ("changelog-producer", producer),
                ("force-lookup", "true"),
                ("num-levels", "3"),
            ],
        ))
        .await;
        seed(&table).await;
        let first = compact(&table).await;
        write_a(&table, &[Some(1)], &[Some(11)]).await;
        let end = compact(&table).await;
        assert_eq!(
            change_rows(&table, first, end).await,
            vec![
                ("-U".into(), row([1, 10, 99, 88])),
                ("+U".into(), row([1, 11, 99, 88])),
            ],
            "{producer}"
        );
        assert_eq!(
            as_rows(&read(&table, None).await),
            vec![row([1, 11, 99, 88])]
        );
    }
}

#[tokio::test]
async fn sparse_update_full_changelog_reconciles_lower_positive_levels() {
    let table = table_with_schema(sparse_schema(
        0,
        "b",
        "7",
        &[
            ("changelog-producer", "full-compaction"),
            ("force-lookup", "true"),
            ("num-levels", "3"),
            ("file.compression", "none"),
        ],
    ))
    .await;
    let auto = table.copy_with_options(std::collections::HashMap::from([(
        "write-only".into(),
        "false".into(),
    )]));
    write_batch(&auto, &large_seed()).await;
    let first = auto
        .snapshot_manager()
        .get_latest_snapshot_id()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(change_rows(&auto, 0, first).await.len(), 4096);

    write_a(&auto, &[Some(1)], &[Some(11)]).await;
    let plan = auto.new_read_builder().new_scan().plan().await.unwrap();
    let levels = plan
        .splits()
        .iter()
        .flat_map(|split| split.data_files())
        .map(|file| file.level)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(levels, [1, 2].into_iter().collect());
    assert_eq!(as_rows(&read(&auto, None).await)[0], row([1, 11, 99, 88]));

    let end = compact(&table).await;
    assert_eq!(
        change_rows(&table, first, end).await,
        vec![
            ("-U".into(), row([1, 10, 99, 88])),
            ("+U".into(), row([1, 11, 99, 88])),
        ]
    );
}

#[tokio::test]
async fn sparse_update_orders_equal_lookup_history_after_the_new_candidate() {
    let table = table_with_schema(sparse_schema(
        0,
        "b",
        "7",
        &[
            ("changelog-producer", "lookup"),
            ("num-levels", "3"),
            ("file.compression", "none"),
        ],
    ))
    .await;
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer
        .with_write_type(vec!["a".into(), "id".into()])
        .unwrap()
        .write_arrow_batch(&batch(&[("a", &[Some(11)]), ("id", &[Some(1)])]))
        .await
        .unwrap();
    let new = writer.prepare_commit().await.unwrap();
    let new_seq = new[0].new_files[0].min_sequence_number;
    write_batch(&table, &large_seed()).await;
    let first = compact(&table).await;
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    assert_eq!(
        plan.splits()[0].data_files()[0].min_sequence_number,
        new_seq
    );
    builder.new_commit().commit(new).await.unwrap();

    let plan = table
        .new_compact_builder()
        .new_planner()
        .unwrap()
        .plan()
        .await
        .unwrap();
    assert!(plan.tasks()[0].files().iter().all(|file| file.level == 0));
    let end = compact(&table).await;
    assert_eq!(
        change_rows(&table, first, end).await,
        vec![
            ("-U".into(), row([1, 10, 99, 88])),
            ("+U".into(), row([1, 10, 99, 88])),
        ]
    );
    assert_eq!(as_rows(&read(&table, None).await)[0], row([1, 10, 99, 88]));
}

fn lone_retract() -> RecordBatch {
    let base = batch(&[
        ("id", &[Some(1)]),
        ("a", &[Some(10)]),
        ("b", &[Some(99)]),
        ("c", &[Some(88)]),
    ]);
    RecordBatch::try_from_iter(
        base.schema_ref()
            .fields()
            .iter()
            .zip(base.columns())
            .map(|(field, values)| (field.name().as_str(), values.clone()))
            .chain([(
                "_VALUE_KIND",
                Arc::new(Int8Array::from(vec![3])) as ArrayRef,
            )]),
    )
    .unwrap()
}

#[tokio::test]
async fn sparse_update_top_level_compaction_drops_lone_retracts() {
    let table = table_with_schema(sparse_schema(0, "b", "7", &[])).await;
    write_batch(&table, &lone_retract()).await;
    let audit = paimon::table::AuditLogTable::new(table.clone());
    let audit_plan = audit.new_scan().plan().await.unwrap();
    let audit_batches: Vec<RecordBatch> = audit
        .new_read()
        .unwrap()
        .to_arrow(audit_plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(audit_batches[0].num_rows(), 1);
    assert_eq!(
        audit_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "-D"
    );
    compact(&table).await;
    write_a(&table, &[Some(1)], &[Some(11)]).await;
    assert_eq!(as_rows(&read(&table, None).await), vec![row([1, 11, 7, 8])]);
}

#[tokio::test]
async fn sparse_update_compaction_rejects_missing_data_output() {
    let table = table_with_schema(sparse_schema(0, "b", "7", &[])).await;
    seed(&table).await;
    let builder = table.new_compact_builder();
    let plan = builder.new_planner().unwrap().plan().await.unwrap();
    let results = execute(&table, &plan).await;
    let mut incomplete = serde_json::to_value(&results[0]).unwrap();
    incomplete["files"] = serde_json::json!([]);
    let commit = builder.new_commit().unwrap();
    let error = commit
        .commit_compact(vec![serde_json::from_value(incomplete).unwrap()])
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("must retain merged keys"),
        "{error}"
    );
    assert_eq!(
        as_rows(&read(&table, None).await),
        vec![row([1, 10, 99, 88])]
    );
    commit.abort_compact(&results).await.unwrap();
}

#[tokio::test]
async fn sparse_update_partial_compaction_cannot_discard_retracts() {
    let table = table_with_schema(sparse_schema(
        0,
        "b",
        "7",
        &[("num-levels", "3"), ("file.compression", "none")],
    ))
    .await;
    write_batch(&table, &large_seed()).await;
    compact(&table).await;
    write_batch(&table, &lone_retract()).await;
    let builder = table.new_compact_builder();
    let plan = builder.new_planner().unwrap().plan().await.unwrap();
    assert!(plan.tasks()[0].files().iter().all(|file| file.level == 0));
    let results = execute(&table, &plan).await;
    let mut incomplete = serde_json::to_value(&results[0]).unwrap();
    incomplete["files"] = serde_json::json!([]);
    let commit = builder.new_commit().unwrap();
    let error = commit
        .commit_compact(vec![serde_json::from_value(incomplete).unwrap()])
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("must retain rows when a higher level remains"),
        "{error}"
    );
    commit.abort_compact(&results).await.unwrap();
}

#[test]
fn sparse_update_layout_cannot_change_through_schema_options() {
    for (before, after, engine) in [
        ("deduplicate", "SPARSE-UPDATE", MergeEngine::Deduplicate),
        ("sparse-update", "deduplicate", MergeEngine::SparseUpdate),
    ] {
        let schema = sparse_schema(0, "b", "7", &[("merge-engine", before)]);
        let change = SchemaChange::set_option("merge-engine".into(), after.into());
        assert!(schema.apply_changes(vec![change]).is_err());
        assert_eq!(
            schema
                .copy_with_options(std::collections::HashMap::from([(
                    "merge-engine".into(),
                    after.into()
                ),]))
                .core_options()
                .merge_engine()
                .unwrap(),
            engine
        );
    }
}
