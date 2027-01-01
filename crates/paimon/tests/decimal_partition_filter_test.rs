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

//! Filters on a decimal partition column of a `type=format-table` table, with
//! literals that do not have the column's precision and scale.

mod common;

use arrow_array::{ArrayRef, Decimal128Array, Decimal256Array, Int32Array, RecordBatch};
use arrow_buffer::i256;
use common::incremental_helpers::{memory_table, write_batch};
use futures::TryStreamExt;
use paimon::spec::{
    DataType, Datum, DecimalType, IntType, Predicate, PredicateBuilder, Schema, TableSchema,
};
use paimon::table::Table;
use std::sync::Arc;

/// Rows 0..=6 are in the partitions -1.50, -0.15, 0.00, 0.15, 1.50, 1.51 and 4.00 of `p`.
async fn decimal_partition_table(precision: u32, only_value_in_path: &str) -> Table {
    let schema = Schema::builder()
        .column(
            "p",
            DataType::Decimal(DecimalType::new(precision, 2).unwrap()),
        )
        .column("r", DataType::Int(IntType::new()))
        .column("id", DataType::Int(IntType::new()))
        .partition_keys(["p", "r"])
        .option("type", "format-table")
        .option("file.format", "parquet")
        .option("format-table.partition-path-only-value", only_value_in_path)
        .build()
        .unwrap();
    let path = format!("memory:/decimal-partition-{precision}-{only_value_in_path}");
    let (_io, table) = memory_table(&path, TableSchema::new(0, &schema));
    let values = [-150, -15, 0, 15, 150, 151, 400];
    let p: ArrayRef = if precision > 38 {
        Arc::new(
            Decimal256Array::from_iter_values(values.map(i256::from))
                .with_precision_and_scale(precision as u8, 2)
                .unwrap(),
        )
    } else {
        Arc::new(
            Decimal128Array::from_iter_values(values.map(i128::from))
                .with_precision_and_scale(precision as u8, 2)
                .unwrap(),
        )
    };
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("p", p, true),
        (
            "r",
            Arc::new(Int32Array::from(vec![7; 7])) as ArrayRef,
            true,
        ),
        (
            "id",
            Arc::new(Int32Array::from_iter_values(0..7)) as ArrayRef,
            true,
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
async fn decimal_partition_filters_do_not_depend_on_the_literal_scale() {
    let decimal = |unscaled, precision, scale| Datum::Decimal {
        unscaled,
        precision,
        scale,
    };
    for precision in [10, 20, 40] {
        for only_value in ["false", "true"] {
            let table = decimal_partition_table(precision, only_value).await;
            let pb = PredicateBuilder::new(table.schema().fields());
            let case = format!("precision {precision}, only value in path: {only_value}");
            for (literal, expected) in [
                (decimal(150, 10, 2), vec![4]),
                (decimal(15, 10, 1), vec![4]),
                (decimal(1500, 25, 3), vec![4]),
                (decimal(-15, 2, 1), vec![0]),
                (decimal(-1500, 10, 3), vec![0]),
                (decimal(0, 1, 0), vec![2]),
                (decimal(4, 1, 0), vec![6]),
                // Not a value of the column, and not rounded to one.
                (decimal(1505, 10, 3), vec![]),
                (decimal(-1505, 10, 3), vec![]),
                (decimal(1, 38, 38), vec![]),
                (decimal(10_i128.pow(37), 38, 0), vec![]),
            ] {
                let equal = pb.equal("p", literal.clone()).unwrap();
                assert_eq!(
                    ids(&table, equal.clone()).await,
                    expected,
                    "{literal:?}, {case}"
                );
                // With every partition column set, the filter can become a set of partitions.
                let both = Predicate::and(vec![equal, pb.equal("r", Datum::Int(7)).unwrap()]);
                assert_eq!(
                    ids(&table, both).await,
                    expected,
                    "{literal:?} and r, {case}"
                );
            }
            let values = vec![decimal(15, 10, 1), decimal(4, 1, 0), decimal(1505, 10, 3)];
            let more = decimal(1505, 10, 3);
            for (predicate, expected) in [
                (pb.is_in("p", values[..2].to_vec()), vec![4, 6]),
                (pb.is_in("p", values.clone()), vec![4, 6]),
                (pb.is_not_in("p", values), vec![0, 1, 2, 3, 5]),
                (
                    pb.not_equal("p", decimal(15, 10, 1)),
                    vec![0, 1, 2, 3, 5, 6],
                ),
                (pb.greater_than("p", more.clone()), vec![5, 6]),
                (pb.less_than("p", more), vec![0, 1, 2, 3, 4]),
                (
                    pb.greater_or_equal("p", decimal(-15, 10, 1)),
                    (0..7).collect(),
                ),
                (pb.less_or_equal("p", decimal(-1505, 10, 3)), vec![]),
                (
                    pb.less_or_equal("p", decimal(15, 10, 1)),
                    vec![0, 1, 2, 3, 4],
                ),
            ] {
                let predicate = predicate.unwrap();
                assert_eq!(
                    ids(&table, predicate.clone()).await,
                    expected,
                    "{predicate}, {case}"
                );
            }
        }
    }
}
