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

//! Measure narrow and wide projections of the same in-memory primary-key diff.
//! cargo run --release -p paimon --example incremental_diff_benchmark

use std::error::Error;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use futures::TryStreamExt;
use paimon::arrow::build_target_arrow_schema;
use paimon::catalog::Identifier;
use paimon::spec::{DataType, IntType, Schema};
use paimon::table::{IncrementalScanMode, Table};
use paimon::{CatalogFactory, Options};

const ROWS: usize = 8192;
const COLUMNS: usize = 20;
const ITERATIONS: usize = 5;

async fn create_table() -> Result<Table, Box<dyn Error>> {
    let mut options = Options::new();
    options.set("warehouse", "memory:/warehouse");
    let catalog = CatalogFactory::create(options).await?;
    catalog
        .create_database("bench", false, Default::default())
        .await?;
    let identifier = Identifier::new("bench", "updates");
    let int = DataType::Int(IntType::new());
    let mut schema = Schema::builder().column("id", int.clone());
    for i in 1..COLUMNS {
        schema = schema.column(format!("v{i}"), int.clone());
    }
    let schema = schema
        .primary_key(["id"])
        .option("bucket", "1")
        .option("write-only", "true")
        .build()?;
    catalog.create_table(&identifier, schema, false).await?;
    let table = catalog.get_table(&identifier).await?;
    let arrow_schema = build_target_arrow_schema(table.schema().fields())?;
    for offset in [10, 20] {
        let mut columns: Vec<ArrayRef> =
            vec![Arc::new(Int32Array::from_iter_values(0..ROWS as i32))];
        for i in 1..COLUMNS as i32 {
            columns.push(Arc::new(Int32Array::from_iter_values(
                (0..ROWS as i32).map(|id| id + offset + i),
            )));
        }
        let batch = RecordBatch::try_new(arrow_schema.clone(), columns)?;
        let builder = table.new_write_builder();
        let mut writer = builder.new_write()?;
        writer.write_arrow_batch(&batch).await?;
        builder
            .try_new_commit()?
            .commit(writer.prepare_commit().await?)
            .await?;
    }
    Ok(table)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let table = create_table().await?;
    let plan = table
        .new_read_builder()
        .new_incremental_scan(IncrementalScanMode::Diff, 1, 2)
        .plan()
        .await?;
    for audit in [false, true] {
        let mode = if audit { "audit" } else { "diff" };
        for columns in [1, COLUMNS] {
            let mut builder = table.new_read_builder();
            builder.with_read_type(table.schema().fields()[..columns].to_vec());
            let read = builder.new_read()?;
            let mut samples = Vec::with_capacity(ITERATIONS);
            for iteration in 0..=ITERATIONS {
                let start = Instant::now();
                let mut stream = if audit {
                    read.to_audit_log_arrow(&plan)?
                } else {
                    read.to_incremental_arrow(&plan)?
                };
                let mut rows = 0;
                while let Some(batch) = stream.try_next().await? {
                    assert_eq!(batch.num_columns(), columns + usize::from(audit));
                    rows += batch.num_rows();
                }
                assert_eq!(rows, if audit { ROWS * 2 } else { ROWS });
                if iteration > 0 {
                    samples.push(start.elapsed());
                }
            }
            samples.sort_unstable();
            let median_ms = samples[ITERATIONS / 2].as_secs_f64() * 1000.0;
            println!("{mode} updates={ROWS} columns={columns} median_ms={median_ms:.3}");
        }
    }
    Ok(())
}
