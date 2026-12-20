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
use crate::arrow::{RowFilter, RowFilterContext};
use crate::catalog::Identifier;
use crate::io::FileIOBuilder;
use crate::spec::stats::BinaryTableStats;
use crate::spec::{
    BigIntType, BinaryRowBuilder, Datum, IntType, PredicateBuilder, Schema, TableSchema,
};
use crate::table::{AuditLogRead, CommitMessage, Table, TableCommit};
use arrow_array::{BooleanArray, Int32Array};
use arrow_schema::{ArrowError, SchemaRef};
use futures::TryStreamExt;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

#[test]
fn absent_partition_columns_follow_field_identity_and_reconcile_types() {
    let source = DataField::new(7, "old_pt".into(), DataType::Int(IntType::new()));
    let target = DataField::new(7, "new_pt".into(), DataType::BigInt(BigIntType::new()));
    let mut partition = BinaryRowBuilder::new(1);
    partition.write_int(0, 42);
    let partition = partition.build();
    let column = missing_file_column(
        &target,
        &arrow_schema::DataType::Int64,
        &partition,
        &[source],
        2,
    )
    .unwrap();
    assert_eq!(
        column.as_any().downcast_ref::<Int64Array>().unwrap(),
        &Int64Array::from(vec![42, 42])
    );
    // A newly added field with the old name has a different identity.
    let added = DataField::new(8, "old_pt".into(), DataType::Int(IntType::new()));
    assert_eq!(
        missing_file_column(
            &added,
            &arrow_schema::DataType::Int32,
            &partition,
            &[target],
            2,
        )
        .unwrap()
        .null_count(),
        2
    );
}

#[test]
fn absent_null_partition_columns_remain_null() {
    let field = DataField::new(7, "pt".into(), DataType::Int(IntType::new()));
    let mut partition = BinaryRowBuilder::new(1);
    partition.set_null_at(0);
    assert_eq!(
        missing_file_column(
            &field,
            &arrow_schema::DataType::Int32,
            &partition.build(),
            std::slice::from_ref(&field),
            3,
        )
        .unwrap()
        .null_count(),
        3
    );
}

#[tokio::test]
async fn primary_key_partition_values_match_across_raw_merge_and_audit_reads() {
    let int = DataType::Int(IntType::new());
    let schema = Schema::builder()
        .column("id", int.clone())
        .column("region", int.clone())
        .column("pt", int)
        .primary_key(["id", "region"])
        .partition_keys(["region", "pt"])
        .option("bucket", "-1")
        .option("write-only", "true")
        .build()
        .unwrap();
    let table = Table::new(
        FileIOBuilder::new("memory").build().unwrap(),
        Identifier::new("db", "pk_partitions"),
        "memory:/pk_partitions".into(),
        TableSchema::new(0, &schema),
        None,
    );
    let fields = table.schema().fields();
    let schema = build_target_arrow_schema(fields).unwrap();
    let physical_batch = RecordBatch::try_new(
        schema.clone(),
        [1, 5, 7]
            .map(|value| Arc::new(Int32Array::from(vec![value])) as Arc<dyn Array>)
            .to_vec(),
    )
    .unwrap();
    let write_builder = table.new_write_builder();
    let mut writer = write_builder.new_write().unwrap();
    writer.write_arrow_batch(&physical_batch).await.unwrap();
    write_builder
        .new_commit()
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let source = &plan.splits()[0];
    assert_eq!(source.data_files()[0].delete_row_count, Some(0));

    let mut partition = BinaryRowBuilder::new(2);
    partition.write_int(0, 10);
    partition.write_int(1, 20);
    let partition = partition.build();
    let mut imported = source.data_files()[0].clone();
    imported.external_path = Some(source.data_file_path(&imported));
    imported.file_name = "reassigned.parquet".into();
    write_builder
        .new_commit()
        .commit(vec![CommitMessage::new(
            partition.to_serialized_bytes(),
            source.bucket(),
            vec![imported],
        )])
        .await
        .unwrap();
    let predicate = PredicateBuilder::new(fields)
        .equal("pt", Datum::Int(20))
        .unwrap();
    let mut builder = table.new_read_builder();
    builder.with_filter(predicate);
    let imported = builder.new_scan().plan().await.unwrap();
    assert_eq!(imported.splits().len(), 1);
    assert_eq!(imported.splits()[0].partition(), &partition);
    let read = builder.new_read().unwrap();
    let audit = AuditLogRead::new(read.clone()).unwrap();
    builder.with_filter(
        PredicateBuilder::new(fields)
            .equal("pt", Datum::Int(7))
            .unwrap(),
    );
    let excluded_row = AuditLogRead::new(builder.new_read().unwrap()).unwrap();
    builder.with_filter(
        PredicateBuilder::new(fields)
            .equal("region", Datum::Int(5))
            .unwrap(),
    );
    let excluded_split = AuditLogRead::new(builder.new_read().unwrap()).unwrap();

    for (source, raw) in [
        (source, true),
        (source, false),
        (&imported.splits()[0], true),
        (&imported.splits()[0], false),
    ] {
        let split = DataSplit::builder()
            .with_snapshot(source.snapshot_id())
            .with_partition(partition.clone())
            .with_bucket(source.bucket())
            .with_bucket_path(source.bucket_path().to_owned())
            .with_total_buckets(source.total_buckets())
            .with_data_files(source.data_files().to_vec())
            .with_raw_convertible(raw)
            .build()
            .unwrap();
        let splits = std::slice::from_ref(&split);
        for stream in [
            read.to_arrow(splits).unwrap(),
            audit.to_arrow(splits).unwrap(),
        ] {
            let batches = stream.try_collect::<Vec<_>>().await.unwrap();
            let batch = arrow_select::concat::concat_batches(&schema, &batches).unwrap();
            for (column, value) in batch.columns().iter().zip([1, 10, 20]) {
                assert_eq!(
                    column.as_ref(),
                    &Int32Array::from(vec![value]),
                    "raw = {raw}"
                );
            }
        }
        assert!(excluded_split
            .to_arrow(splits)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .is_empty());
        let excluded_batches = excluded_row
            .to_arrow(splits)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(excluded_batches.iter().all(|batch| batch.num_rows() == 0));
    }
}

#[derive(Debug)]
struct IdFilterFactory(Option<Vec<String>>);

impl RowFilterFactory for IdFilterFactory {
    fn referenced_columns(&self) -> Option<Vec<String>> {
        self.0.clone()
    }

    fn create(&self, context: RowFilterContext<'_>) -> crate::Result<Vec<Box<dyn RowFilter>>> {
        // A required physical pt lets the factory reduce id > 2 OR pt IS NULL
        // to id > 2. The resulting projection hides its original dependency.
        assert!(!context
            .file_schema
            .field_with_name("pt")
            .unwrap()
            .is_nullable());
        let id_index = context.file_schema.index_of("id").unwrap();
        let projection = Arc::new(context.file_schema.project(&[id_index]).unwrap());
        Ok(vec![Box::new(IdFilter(projection))])
    }
}

struct IdFilter(SchemaRef);

impl RowFilter for IdFilter {
    fn projection(&self) -> &SchemaRef {
        &self.0
    }

    fn evaluate(&mut self, batch: RecordBatch) -> Result<BooleanArray, ArrowError> {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        Ok(ids.iter().map(|id| id.is_some_and(|id| id > 2)).collect())
    }
}

#[tokio::test]
async fn partitioned_decoder_requires_original_column_dependencies() {
    let (table, file) = partitioned_parquet("decoder_dependencies").await;
    let mut partition = BinaryRowBuilder::new(1);
    partition.set_null_at(0);
    let split = DataSplit::builder()
        .with_snapshot(1)
        .with_partition(partition.build())
        .with_bucket(0)
        .with_bucket_path(table.location().to_owned())
        .with_total_buckets(1)
        .with_data_files(vec![file])
        .with_raw_convertible(true)
        .build()
        .unwrap();
    for (columns, expected) in [
        (None, vec![1, 2, 3, 4]),
        (Some(vec!["id".into(), "pt".into()]), vec![1, 2, 3, 4]),
        (Some(vec!["id".into()]), vec![3, 4]),
    ] {
        let batches = table
            .new_read_builder()
            .new_read()
            .unwrap()
            .with_row_filter_factory(Arc::new(IdFilterFactory(columns)))
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let schema = build_target_arrow_schema(table.schema().fields()).unwrap();
        let batch = arrow_select::concat::concat_batches(&schema, &batches).unwrap();
        assert_eq!(batch.column(0).as_ref(), &Int32Array::from(expected));
        assert_eq!(batch.column(1).null_count(), batch.num_rows());
    }
}

async fn partitioned_parquet(name: &str) -> (Table, DataFileMeta) {
    let int = DataType::Int(IntType::new());
    let schema = Schema::builder()
        .column("id", int.clone())
        .column("pt", int)
        .partition_keys(["pt"])
        .option("file.format", "parquet")
        .option("bucket", "-1")
        .option("write-only", "true")
        .build()
        .unwrap();
    let table = Table::new(
        FileIOBuilder::new("memory").build().unwrap(),
        Identifier::new("db", name),
        format!("memory:/{name}"),
        TableSchema::new(0, &schema),
        None,
    );
    let fields = table.schema().fields();
    let schema = build_target_arrow_schema(fields).unwrap();
    let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![
        schema.field(0).clone(),
        schema.field(1).clone().with_nullable(false),
    ]));
    let batch = RecordBatch::try_new(
        arrow_schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            Arc::new(Int32Array::from(vec![7; 4])),
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut parquet = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut parquet, arrow_schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let file_path = format!("{}/imported.parquet", table.location());
    let file_size = parquet.len() as i64;
    table
        .file_io()
        .new_output(&file_path)
        .unwrap()
        .write(parquet.into())
        .await
        .unwrap();
    let file = DataFileMeta {
        file_name: "imported.parquet".into(),
        file_size,
        row_count: 4,
        min_key: Vec::new(),
        max_key: Vec::new(),
        key_stats: BinaryTableStats::empty(),
        value_stats: partition_file_stats(1, 4),
        min_sequence_number: 0,
        max_sequence_number: 0,
        schema_id: 0,
        level: 0,
        extra_files: Vec::new(),
        creation_time: None,
        delete_row_count: None,
        embedded_index: None,
        file_source: None,
        value_stats_cols: None,
        external_path: Some(file_path),
        first_row_id: None,
        write_cols: None,
        column_max_sequence_numbers: None,
    };
    (table, file)
}

fn partition_file_stats(min: i32, max: i32) -> BinaryTableStats {
    let row = |id| {
        let mut row = BinaryRowBuilder::new(2);
        row.write_int(0, id);
        row.write_int(1, 7);
        row.build_serialized()
    };
    BinaryTableStats::new(row(min), row(max), vec![Some(0), Some(0)])
}

#[tokio::test]
async fn native_partition_filter_preserves_data_pruning() {
    let (table, file) = partitioned_parquet("partition_pruning").await;
    let pruned = DataFileMeta {
        file_name: "pruned.parquet".into(),
        value_stats: partition_file_stats(-2, 0),
        external_path: None,
        ..file.clone()
    };
    let mut partition = BinaryRowBuilder::new(1);
    partition.write_int(0, 42);
    for dir in ["snapshot", "manifest"] {
        table
            .file_io()
            .mkdirs(&format!("{}/{dir}/", table.location()))
            .await
            .unwrap();
    }
    TableCommit::new(table.clone(), "imported-partition".into())
        .commit(vec![CommitMessage::new(
            partition.build_serialized(),
            0,
            vec![file, pruned],
        )])
        .await
        .unwrap();

    let fields = table.schema().fields();
    let pb = PredicateBuilder::new(fields);
    let mut builder = table.new_read_builder();
    builder.with_filter(Predicate::and(vec![
        pb.greater_than("id", Datum::Int(2)).unwrap(),
        Predicate::or(vec![
            pb.equal("pt", Datum::Int(42)).unwrap(),
            pb.greater_than("id", Datum::Int(99)).unwrap(),
        ]),
    ]));
    let budget = Arc::new(ReadBudget::new(1, 1 << 20).unwrap());
    budget.enable_diagnostics();
    builder.with_parquet_read_budget(Arc::clone(&budget));
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(plan.splits().len(), 1);
    assert_eq!(plan.splits()[0].data_files().len(), 1);
    let read = builder.new_read().unwrap();
    let batches = read
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let schema = build_target_arrow_schema(fields).unwrap();
    let result = arrow_select::concat::concat_batches(&schema, &batches).unwrap();
    assert_eq!(result.column(0).as_ref(), &Int32Array::from(vec![3, 4]));
    assert_eq!(result.column(1).as_ref(), &Int32Array::from(vec![42; 2]));
    assert_eq!(budget.diagnostics().row_group_count, 1);
}

#[tokio::test]
async fn scored_position_reads_restore_imported_partition_values() {
    let (table, file) = partitioned_parquet("scored_partition").await;
    let mut partition = BinaryRowBuilder::new(1);
    partition.write_int(0, 42);
    let split = DataSplit::builder()
        .with_partition(partition.build())
        .with_bucket(0)
        .with_bucket_path(table.location().to_owned())
        .with_data_files(vec![file])
        .with_raw_convertible(true)
        .build()
        .unwrap()
        .with_selected_row_ranges(vec![RowRange::new(0, 0)])
        .with_scores(vec![0.75])
        .unwrap();
    let read = table.new_read_builder().new_read().unwrap();
    let batches = read
        .to_arrow_with_index_score(&split, "score")
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches[0].column(1).as_ref(), &Int32Array::from(vec![42]));
    assert_eq!(
        batches[0].column(2).as_ref(),
        &arrow_array::Float32Array::from(vec![0.75])
    );
}
