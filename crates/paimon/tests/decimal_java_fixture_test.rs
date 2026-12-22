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

//! Java-written tables and their generator live in `testdata/decimal256`.

#![cfg(feature = "storage-fs")]

use std::fs;

use arrow_array::{
    cast::AsArray,
    types::{Decimal128Type, Decimal256Type, Int32Type},
    RecordBatch,
};
use arrow_buffer::i256;
use arrow_select::concat::concat_batches;
use futures::TryStreamExt;
use paimon::{
    catalog::{Catalog, FileSystemCatalog, Identifier},
    common::Options,
    spec::{Datum, PredicateBuilder},
    table::{Plan, ReadBuilder, Table},
    Result,
};

#[tokio::test]
async fn java_parquet_decimals() -> Result<()> {
    check_java_table("decimal_parquet").await
}

#[tokio::test]
async fn java_avro_decimals() -> Result<()> {
    check_java_table("decimal_avro").await
}

#[tokio::test]
async fn java_row_decimals() -> Result<()> {
    check_java_table("decimal_row").await
}

async fn open_java_table(name: &str) -> Result<(tempfile::TempDir, Table)> {
    let warehouse = tempfile::tempdir().unwrap();
    let fixture = include_bytes!("../testdata/decimal256/decimal256-java.tar.gz");
    let decoder = flate2::read::GzDecoder::new(fixture.as_slice());
    tar::Archive::new(decoder).unpack(warehouse.path()).unwrap();
    // The single Java ROW file is stored as a Zstd stream and its raw index/footer.
    if name == "decimal_row" {
        let bucket = warehouse.path().join("default.db/decimal_row/bucket-0");
        let mut parts = fs::read_dir(bucket).unwrap();
        let part = parts.next().unwrap().unwrap().path();
        let mut row = fs::read(part.with_extension("zst")).unwrap();
        row.extend(fs::read(part.with_extension("index")).unwrap());
        fs::write(part.with_extension("row"), row).unwrap();
    }
    let mut options = Options::new();
    options.set("warehouse", warehouse.path().to_string_lossy());
    let catalog = FileSystemCatalog::new(options)?;
    let table = catalog.get_table(&Identifier::new("default", name)).await?;
    Ok((warehouse, table))
}

async fn scan(builder: &ReadBuilder<'_>) -> Result<(Plan, RecordBatch)> {
    let plan = builder.new_scan().plan().await?;
    let batches: Vec<RecordBatch> = builder
        .new_read()?
        .to_arrow(plan.splits())?
        .try_collect()
        .await?;
    let schema = batches.first().expect("expected matching rows").schema();
    Ok((plan, concat_batches(&schema, &batches).unwrap()))
}

fn amount(unscaled: i256) -> Datum {
    Datum::Decimal256 {
        unscaled,
        precision: 76,
        scale: 38,
    }
}

async fn check_java_table(name: &str) -> Result<()> {
    let (_warehouse, table) = open_java_table(name).await?;
    let mut builder = table.new_read_builder();
    let (plan, batch) = scan(&builder).await?;

    let max38 = "9".repeat(38).parse::<i128>().unwrap();
    let max39 = "9".repeat(39).parse::<i256>().unwrap();
    let max76 = "9".repeat(76).parse::<i256>().unwrap();
    let adjacent = max76 - i256::ONE;
    let units = [
        Some(max39),
        Some(-max39),
        None,
        Some(i256::ZERO),
        Some(i256::from(-129)),
    ];
    let amounts = [
        Some(max76),
        Some(-max76),
        None,
        Some(i256::ZERO),
        Some(adjacent),
    ];
    let fractions = [
        Some(i256::ONE),
        Some(-i256::ONE),
        None,
        Some(i256::ZERO),
        Some(max76),
    ];

    // Each table contains a single append file in insertion order.
    assert_eq!(
        batch.column(0).as_primitive::<Int32Type>().values(),
        &[1, 2, 3, 4, 5]
    );
    let price = batch.column(1).as_primitive::<Decimal128Type>();
    assert_eq!((price.precision(), price.scale()), (38, 2));
    assert_eq!(
        price.iter().collect::<Vec<_>>(),
        [Some(max38), Some(-max38), None, Some(0), Some(1)]
    );
    for (index, precision, scale, expected) in [
        (2, 39, 0, units),
        (3, 76, 38, amounts),
        (4, 76, 76, fractions),
    ] {
        let column = batch.column(index).as_primitive::<Decimal256Type>();
        assert_eq!((column.precision(), column.scale()), (precision, scale));
        assert_eq!(column.iter().collect::<Vec<_>>(), expected);
    }
    let items = batch.column(5).as_list::<i32>();
    for (item, unit) in items.iter().zip(units) {
        assert_eq!(item.is_some(), unit.is_some());
        if let Some(item) = item {
            let values = item.as_primitive::<Decimal256Type>();
            assert_eq!((values.precision(), values.scale()), (39, 0));
            assert_eq!(values.iter().collect::<Vec<_>>(), [unit, None]);
        }
    }

    // The Java manifest encodes the bounds as BinaryRows, independently of the data file.
    let schema = table.schema();
    let fields = schema.fields();
    let stats = plan.splits()[0].data_files()[0]
        .value_stats_for_field(schema.id(), fields, &fields[3])
        .expect("Java amount statistics");
    assert_eq!(stats.min_value, Some(amount(-max76)));
    assert_eq!(stats.max_value, Some(amount(max76)));
    assert_eq!(stats.null_count, Some(1));

    // Rows 1 and 5 differ by one unit at scale 38.
    builder.with_filter(PredicateBuilder::new(fields).equal("amount", amount(adjacent))?);
    builder.with_projection(&["id"])?;
    let (_, filtered) = scan(&builder).await?;
    assert_eq!(
        filtered.column(0).as_primitive::<Int32Type>().values(),
        &[5]
    );
    Ok(())
}

#[tokio::test]
async fn java_decimal_primary_key_updates() -> Result<()> {
    let (_warehouse, table) = open_java_table("decimal_pk").await?;
    let first = i256::from(10).wrapping_pow(75);
    let second = first + i256::ONE;
    let (_, batch) = scan(&table.new_read_builder()).await?;
    let keys = batch.column(0).as_primitive::<Decimal256Type>();
    let values = batch.column(1).as_primitive::<Int32Type>();
    let mut rows: Vec<_> = keys.iter().zip(values.iter()).collect();
    rows.sort_unstable();
    assert_eq!(rows, [(Some(first), Some(3)), (Some(second), Some(2))]);

    // Verify Rust can route point lookups to the buckets chosen by Java.
    let pb = PredicateBuilder::new(table.schema().fields());
    for (key, bucket, value) in [(first, 1, 3), (second, 7, 2)] {
        let mut builder = table.new_read_builder();
        builder.with_filter(pb.equal("amount", amount(key))?);
        let (plan, result) = scan(&builder).await?;
        assert_eq!(plan.splits().len(), 1);
        assert_eq!(plan.splits()[0].bucket(), bucket);
        assert_eq!(
            result.column(0).as_primitive::<Decimal256Type>().values(),
            &[key]
        );
        assert_eq!(
            result.column(1).as_primitive::<Int32Type>().values(),
            &[value]
        );
    }
    Ok(())
}
