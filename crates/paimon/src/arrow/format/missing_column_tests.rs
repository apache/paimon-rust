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

//! Shared checks for columns missing from physical files.

use super::{create_format_reader, create_format_writer, FilePredicates};
use crate::arrow::build_target_arrow_schema;
use crate::catalog::Identifier;
use crate::io::{FileIOBuilder, InputFile};
use crate::spec::{
    DataField, DataType, Datum, IntType, Predicate, PredicateBuilder, RowType, Schema, TableSchema,
};
use crate::table::{DataSplit, RowRange, Table, TableRead};
use arrow_array::{Int32Array, RecordBatch, StructArray};
use arrow_select::concat::concat_batches;
use futures::TryStreamExt;
use std::sync::Arc;

pub(super) struct TestFile {
    table: Table,
    input: InputFile,
}

impl TestFile {
    pub(super) async fn new(format: &str, write_profile: bool) -> Self {
        Self::with_rows(format, write_profile, 5).await
    }

    async fn with_rows(format: &str, write_profile: bool, rows: usize) -> Self {
        let int = DataType::Int(IntType::new());
        let profile = DataType::Row(RowType::new(vec![DataField::new(
            4,
            "x".into(),
            int.clone(),
        )]));
        let schema = Schema::builder()
            .column("id", int.clone())
            .column("age", int.clone())
            .column("score", int)
            .column("profile", profile)
            .option("type", "format-table")
            .option("file.format", format)
            .build()
            .unwrap();
        let table = Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "missing"),
            "memory:/missing".into(),
            TableSchema::new(0, &schema),
            None,
        );
        let fields = table.schema().fields();
        let mut physical = fields[..2].to_vec();
        if write_profile {
            physical.push(fields[3].clone());
        }
        let schema = build_target_arrow_schema(&physical).unwrap();
        let mut columns: Vec<arrow_array::ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50])),
        ];
        if write_profile {
            let arrow_schema::DataType::Struct(children) = schema.field(2).data_type() else {
                unreachable!()
            };
            let x = Int32Array::from(vec![Some(1), None, Some(3), None, Some(5)]);
            columns.push(Arc::new(StructArray::new(
                children.clone(),
                vec![Arc::new(x)],
                None,
            )));
        }
        let batch = RecordBatch::try_new(schema, columns).unwrap();
        let path = format!("{}/data.{format}", table.location());
        write_batch(&table, &path, &batch.slice(0, rows)).await;
        let input = table.file_io().new_input(&path).unwrap();
        Self { table, input }
    }

    pub(super) fn fields(&self) -> &[DataField] {
        self.table.schema().fields()
    }

    pub(super) async fn read(
        &self,
        read_fields: &[DataField],
        predicates: Option<&FilePredicates>,
        selection: Option<Vec<RowRange>>,
    ) -> crate::Result<RecordBatch> {
        let reader = create_format_reader(self.input.location(), false, read_fields)?;
        let batches: Vec<_> = reader
            .read_batch_stream(
                Box::new(self.input.reader().await?),
                self.input.metadata().await?.size,
                read_fields,
                predicates,
                Some(2),
                selection,
            )
            .await?
            .try_collect()
            .await?;
        let Some(first) = batches.first() else {
            return Ok(RecordBatch::new_empty(Arc::new(
                arrow_schema::Schema::empty(),
            )));
        };
        Ok(concat_batches(&first.schema(), &batches).unwrap())
    }

    async fn read_table(&self, projection: &[&str], predicate: Option<Predicate>) -> RecordBatch {
        let mut builder = self.table.new_read_builder();
        builder.with_projection(projection).unwrap();
        if let Some(predicate) = predicate {
            builder.with_filter(predicate);
        }
        let plan = builder.new_scan().plan().await.unwrap();
        assert_eq!(plan.splits().len(), 1);
        collect_table_batches(builder.new_read().unwrap(), plan.splits()).await
    }

    pub(super) fn filter(&self, predicate: Predicate) -> FilePredicates {
        FilePredicates {
            predicates: vec![predicate],
            file_fields: self.fields().to_vec(),
            row_filter_factory: None,
        }
    }
}

async fn write_batch(table: &Table, path: &str, batch: &RecordBatch) -> u64 {
    let output = table.file_io().new_output(path).unwrap();
    let mut writer = create_format_writer(&output, batch.schema(), "zstd", 1, None, None, None)
        .await
        .unwrap();
    writer.write(batch).await.unwrap();
    writer.close().await.unwrap().file_size
}

async fn collect_table_batches(read: TableRead<'_>, splits: &[DataSplit]) -> RecordBatch {
    let batches: Vec<_> = read.to_arrow(splits).unwrap().try_collect().await.unwrap();
    let Some(first) = batches.first() else {
        return RecordBatch::new_empty(build_target_arrow_schema(read.read_type()).unwrap());
    };
    concat_batches(&first.schema(), &batches).unwrap()
}

pub(super) fn selection() -> Vec<RowRange> {
    vec![RowRange::new(1, 1), RowRange::new(3, 3)]
}

fn cases(fields: &[DataField]) -> Vec<(Predicate, Vec<i32>)> {
    let p = PredicateBuilder::new(fields);
    let positive = p.greater_than("score", Datum::Int(0)).unwrap();
    let adult = p.greater_than("age", Datum::Int(20)).unwrap();
    let present = p.is_not_null("score").unwrap();
    vec![
        (p.is_null("score").unwrap(), vec![1, 2, 3, 4, 5]),
        (present.clone(), vec![]),
        (positive.clone(), vec![]),
        (p.equal("score", Datum::Int(1)).unwrap(), vec![]),
        (
            p.is_in("score", vec![Datum::Int(1), Datum::Int(2)])
                .unwrap(),
            vec![],
        ),
        (Predicate::and(vec![present, adult.clone()]), vec![]),
        (Predicate::or(vec![positive.clone(), adult]), vec![3, 4, 5]),
        (Predicate::Not(Box::new(positive)), vec![]),
    ]
}

pub(super) async fn check_predicates(format: &str) {
    let file = TestFile::new(format, false).await;
    let fields = file.fields();
    for (predicate, expected) in cases(fields) {
        let fp = file.filter(predicate);
        for ranges in [None, Some(selection())] {
            let mut ids = expected.clone();
            if ranges.is_some() {
                ids.retain(|id| [2, 4].contains(id));
            }
            let batch = file.read(&fields[..1], Some(&fp), ranges).await.unwrap();
            assert_eq!(
                batch.column_by_name("id").unwrap().as_ref(),
                &Int32Array::from(ids),
                "{:?}",
                fp.predicates
            );
        }
    }
}

pub(super) async fn check_all_missing(format: &str) {
    let file = TestFile::new(format, false).await;
    let fields = file.fields();
    let p = PredicateBuilder::new(fields);
    for (predicate, keep) in [
        (p.is_null("score").unwrap(), true),
        (p.is_not_null("score").unwrap(), false),
        (p.greater_than("score", Datum::Int(0)).unwrap(), false),
    ] {
        let fp = file.filter(predicate);
        for read in [&fields[..0], &fields[2..3]] {
            for (ranges, count) in [(None, 5), (Some(selection()), 2)] {
                let batch = file.read(read, Some(&fp), ranges).await.unwrap();
                assert_eq!(batch.num_columns(), 0);
                assert_eq!(batch.num_rows(), if keep { count } else { 0 });
            }
        }
    }
}

pub(super) async fn check_missing_struct(format: &str) {
    let file = TestFile::new(format, false).await;
    let fields = file.fields();
    let p = PredicateBuilder::new(fields);
    let x = p.nested_field("profile", &["x"]).unwrap();
    for (ranges, count) in [(None, 5), (Some(selection()), 2)] {
        let batch = file.read(&fields[3..], None, ranges.clone()).await.unwrap();
        assert_eq!((batch.num_columns(), batch.num_rows()), (0, count));
        for (predicate, expected) in [
            (p.is_null(&x).unwrap(), count),
            (p.is_not_null(&x).unwrap(), 0),
        ] {
            let fp = file.filter(predicate);
            let batch = file
                .read(&fields[..1], Some(&fp), ranges.clone())
                .await
                .unwrap();
            assert_eq!(batch.num_rows(), expected);
        }
    }
}

pub(super) async fn check_empty_file(format: &str) {
    let file = TestFile::with_rows(format, false, 0).await;
    let fields = file.fields();
    let p = PredicateBuilder::new(fields);
    for predicate in [
        None,
        Some(p.is_null("score").unwrap()),
        Some(p.is_not_null("score").unwrap()),
        Some(p.greater_than("score", Datum::Int(0)).unwrap()),
    ] {
        let fp = predicate.clone().map(|p| file.filter(p));
        let batch = file.read(&fields[2..3], fp.as_ref(), None).await.unwrap();
        assert_eq!((batch.num_columns(), batch.num_rows()), (0, 0));
        if predicate.is_some() {
            // Also exercise a physical scan that can finish without emitting a batch.
            let batch = file.read(&fields[..1], fp.as_ref(), None).await.unwrap();
            assert_eq!(batch.num_rows(), 0);
        }
        let batch = file.read_table(&["score"], predicate).await;
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(
            batch.schema(),
            build_target_arrow_schema(&fields[2..3]).unwrap()
        );
    }
}

async fn check_partition_filter(
    table: &Table,
    split: &DataSplit,
    predicate: Predicate,
    ids: &[i32],
    partition_values: &Int32Array,
) {
    for projection in [&["pt", "id"][..], &["id"][..]] {
        let mut builder = table.new_read_builder();
        builder.with_projection(projection).unwrap();
        builder.with_filter(predicate.clone());
        let batch =
            collect_table_batches(builder.new_read().unwrap(), std::slice::from_ref(split)).await;
        assert_eq!(batch.num_columns(), projection.len());
        let id = projection.len() - 1;
        assert_eq!(batch.schema().field(id).name(), "id");
        assert_eq!(
            batch.column(id).as_ref(),
            &Int32Array::from(ids.to_vec()),
            "{predicate:?}, {projection:?}"
        );
        if projection.len() == 2 {
            assert_eq!(batch.schema().field(0).name(), "pt");
            assert_eq!(batch.column(0).as_ref(), partition_values, "{predicate:?}");
        }
    }
}

pub(super) async fn check_missing_partition_column(format: &str) {
    use crate::spec::BinaryRowBuilder;

    // Reuse the physical file and its metadata, but read it as a normal partitioned table.
    let file = TestFile::new(format, false).await;
    let plan = file
        .table
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .unwrap();
    let mut meta = plan.splits()[0].data_files()[0].clone();
    assert!(meta.write_cols.is_none());
    meta.row_count = 5;
    let int = DataType::Int(IntType::new());
    let schema = Schema::builder()
        .column("id", int.clone())
        .column("age", int.clone())
        .column("score", int.clone())
        .column("pt", int)
        .partition_keys(["pt"])
        .option("file.format", format)
        .build()
        .unwrap();
    let table = Table::new(
        file.table.file_io().clone(),
        file.table.identifier().clone(),
        file.table.location().into(),
        TableSchema::new(0, &schema),
        None,
    );
    let make_split = |meta| {
        let mut partition = BinaryRowBuilder::new(1);
        partition.write_int(0, 42);
        DataSplit::builder()
            .with_snapshot(1)
            .with_partition(partition.build())
            .with_bucket(0)
            .with_bucket_path(table.location().into())
            .with_total_buckets(1)
            .with_data_files(vec![meta])
            .with_raw_convertible(true)
            .build()
            .unwrap()
    };
    let split = make_split(meta.clone());
    let p = PredicateBuilder::new(table.schema().fields());
    let high = p.greater_than("id", Datum::Int(3)).unwrap();
    let null_partition = Predicate::or(vec![high.clone(), p.is_null("pt").unwrap()]);
    for predicate in [
        high.clone(),
        Predicate::or(vec![
            high.clone(),
            p.less_than("id", Datum::Int(0)).unwrap(),
        ]),
        // A missing disjunct forces a residual even if Parquet can push down the first two cases.
        Predicate::or(vec![
            high.clone(),
            p.greater_than("score", Datum::Int(0)).unwrap(),
        ]),
        null_partition.clone(),
    ] {
        check_partition_filter(
            &table,
            &split,
            predicate,
            &[4, 5],
            &Int32Array::from(vec![42; 2]),
        )
        .await;
    }
    check_partition_filter(
        &table,
        &split,
        Predicate::or(vec![high, p.equal("pt", Datum::Int(42)).unwrap()]),
        &[1, 2, 3, 4, 5],
        &Int32Array::from(vec![42; 5]),
    )
    .await;

    // A native split supplies the partition even when the file contains it.
    let fields = table.schema().fields();
    let batch = RecordBatch::try_new(
        build_target_arrow_schema(&[fields[0].clone(), fields[3].clone()]).unwrap(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(Int32Array::from(vec![None, Some(7), None, Some(8), None])),
        ],
    )
    .unwrap();
    meta.file_name = format!("with-pt.{format}");
    let path = meta.data_file_path(table.location());
    meta.file_size = write_batch(&table, &path, &batch).await as i64;
    check_partition_filter(
        &table,
        &make_split(meta.clone()),
        null_partition,
        &[4, 5],
        &Int32Array::from(vec![42; 2]),
    )
    .await;
    check_partition_filter(
        &table,
        &make_split(meta),
        p.equal("pt", Datum::Int(42)).unwrap(),
        &[1, 2, 3, 4, 5],
        &Int32Array::from(vec![42; 5]),
    )
    .await;
}

pub(super) async fn check_format_table(format: &str) {
    let file = TestFile::new(format, false).await;
    for (predicate, expected) in cases(file.fields()) {
        let batch = file.read_table(&["id"], Some(predicate.clone())).await;
        assert_eq!(
            batch.column(0).as_ref(),
            &Int32Array::from(expected),
            "{predicate:?}"
        );
    }
    for projection in [&["score", "id"][..], &["score"][..]] {
        let batch = file.read_table(projection, None).await;
        assert_eq!(batch.num_columns(), projection.len());
        assert_eq!(batch.schema().field(0).name(), "score");
        assert_eq!(batch.column(0).as_ref(), &Int32Array::new_null(5));
        if projection.len() == 2 {
            assert_eq!(
                batch.column(1).as_ref(),
                &Int32Array::from(vec![1, 2, 3, 4, 5])
            );
        }
    }
}
