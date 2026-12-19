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
use crate::catalog::Identifier;
use crate::io::FileIOBuilder;
use crate::spec::stats::BinaryTableStats;
use crate::spec::{
    BigIntType, BinaryRowBuilder, Datum, IntType, PredicateBuilder, Schema, TableSchema,
};
use crate::table::{CommitMessage, Table, TableCommit};
use arrow_array::Int32Array;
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

#[test]
fn absent_split_partition_bypasses_decoder_factory() {
    #[derive(Debug)]
    struct UnexpectedFactory;

    impl RowFilterFactory for UnexpectedFactory {
        fn create(&self, _: RowFilterContext<'_>) -> crate::Result<Vec<Box<dyn RowFilter>>> {
            panic!("the factory must not bind a missing partition as NULL");
        }
    }

    let field = DataField::new(1, "pt".into(), DataType::Int(IntType::new()));
    let factory = DataColumnRowFilterFactory {
        inner: Arc::new(UnexpectedFactory),
        partition_fields: vec![field],
    };
    let file_schema = Arc::new(arrow_schema::Schema::empty());
    assert!(factory
        .create(RowFilterContext {
            file_schema: &file_schema
        })
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn native_partition_filter_preserves_data_pruning() {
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
        Identifier::new("db", "partition_pruning"),
        "memory:/partition_pruning".into(),
        TableSchema::new(0, &schema),
        None,
    );
    let fields = table.schema().fields();
    let arrow_schema = build_target_arrow_schema(fields).unwrap();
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

    let file_path = "memory:/imported.parquet";
    let file_size = parquet.len() as i64;
    table
        .file_io()
        .new_output(file_path)
        .unwrap()
        .write(parquet.into())
        .await
        .unwrap();
    let file_stats = |min, max| {
        let row = |id| {
            let mut row = BinaryRowBuilder::new(2);
            row.write_int(0, id);
            row.write_int(1, 7);
            row.build_serialized()
        };
        BinaryTableStats::new(row(min), row(max), vec![Some(0), Some(0)])
    };
    let file = DataFileMeta {
        file_name: "imported.parquet".into(),
        file_size,
        row_count: 4,
        min_key: Vec::new(),
        max_key: Vec::new(),
        key_stats: BinaryTableStats::empty(),
        value_stats: file_stats(1, 4),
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
        external_path: Some(file_path.into()),
        first_row_id: None,
        write_cols: None,
        column_max_sequence_numbers: None,
    };
    let pruned = DataFileMeta {
        file_name: "pruned.parquet".into(),
        value_stats: file_stats(-2, 0),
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
    let result = arrow_select::concat::concat_batches(&batch.schema(), &batches).unwrap();
    assert_eq!(result.column(0).as_ref(), &Int32Array::from(vec![3, 4]));
    assert_eq!(result.column(1).as_ref(), &Int32Array::from(vec![42; 2]));
    assert_eq!(budget.diagnostics().row_group_count, 1);
}
