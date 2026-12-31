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

use arrow_array::{ArrayRef, Decimal128Array, Int32Array, RecordBatch};
use common::incremental_helpers::{memory_table, persist_table_schema, setup_dirs, write_batch};
use futures::TryStreamExt;
use paimon::spec::{
    DataType, Datum, DecimalType, IntType, Predicate, PredicateBuilder, Schema, TableSchema,
};
use paimon::table::Table;
use std::sync::Arc;

/// Rows 0..=4 have the keys -1.50, 0.00, 1.50, 1.51 and 4.00.
async fn decimal_key_table(precision: u32, bucket: &str) -> Table {
    let schema = Schema::builder()
        .column(
            "k",
            DataType::Decimal(DecimalType::with_nullable(false, precision, 2).unwrap()),
        )
        .column("id", DataType::Int(IntType::new()))
        .primary_key(["k"])
        .option("bucket", bucket)
        .build()
        .unwrap();
    let path = format!("memory:/decimal-bucket-{precision}-{bucket}");
    let (io, table) = memory_table(&path, TableSchema::new(0, &schema));
    setup_dirs(&io, &path).await;
    persist_table_schema(&io, &path, table.schema()).await;
    let keys = Decimal128Array::from_iter_values([-150, 0, 150, 151, 400])
        .with_precision_and_scale(precision as u8, 2)
        .unwrap();
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(keys) as ArrayRef),
        (
            "id",
            Arc::new(Int32Array::from_iter_values(0..5)) as ArrayRef,
        ),
    ])
    .unwrap();
    write_batch(&table, &batch).await;
    table
}

async fn ids(table: &Table, predicate: Predicate) -> Vec<i32> {
    let mut builder = table.new_read_builder();
    builder.with_projection(&["id"]).unwrap();
    builder.with_filter(predicate);
    let plan = builder.new_scan().plan().await.unwrap();
    let batches: Vec<RecordBatch> = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut ids = Vec::new();
    for batch in batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        ids.extend(column.values());
    }
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn decimal_filters_do_not_depend_on_the_literal_scale() {
    let decimal = |unscaled, precision, scale| Datum::Decimal {
        unscaled,
        precision,
        scale,
    };
    for precision in [10, 20] {
        for bucket in ["1", "8"] {
            let table = decimal_key_table(precision, bucket).await;
            let pb = PredicateBuilder::new(table.schema().fields());
            for (literal, expected) in [
                (decimal(150, precision, 2), vec![2]),
                (decimal(15, 10, 1), vec![2]),
                (decimal(1500, 25, 3), vec![2]),
                (decimal(-15, 2, 1), vec![0]),
                (decimal(0, 1, 0), vec![1]),
                (decimal(4, 1, 0), vec![4]),
                // Not a value of the column, and not rounded to one.
                (decimal(1505, 10, 3), vec![]),
                (decimal(-1505, 10, 3), vec![]),
                (decimal(1, 38, 38), vec![]),
                (decimal(10_i128.pow(37), 38, 0), vec![]),
            ] {
                assert_eq!(
                    ids(&table, pb.equal("k", literal.clone()).unwrap()).await,
                    expected,
                    "{literal:?}, precision {precision}, {bucket} buckets"
                );
            }
            let case = format!("precision {precision}, {bucket} buckets");
            let values = vec![decimal(15, 10, 1), decimal(4, 1, 0), decimal(1505, 10, 3)];
            assert_eq!(
                ids(&table, pb.is_in("k", values[..2].to_vec()).unwrap()).await,
                vec![2, 4],
                "{case}"
            );
            assert_eq!(
                ids(&table, pb.is_in("k", values.clone()).unwrap()).await,
                vec![2, 4],
                "{case}"
            );
            assert_eq!(
                ids(&table, pb.is_not_in("k", values).unwrap()).await,
                vec![0, 1, 3],
                "{case}"
            );
            assert_eq!(
                ids(&table, pb.greater_than("k", decimal(1505, 10, 3)).unwrap()).await,
                vec![3, 4],
                "{case}"
            );
            assert_eq!(
                ids(&table, pb.less_or_equal("k", decimal(15, 10, 1)).unwrap()).await,
                vec![0, 1, 2],
                "{case}"
            );
        }
    }
}
