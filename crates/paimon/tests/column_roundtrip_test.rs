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

//! End-to-end checks for column defaults and Arrow round trips across snapshots.

use std::sync::Arc;

use arrow_array::{
    cast::AsArray,
    new_null_array,
    types::{Decimal128Type, Int32Type},
    Array, ArrayRef, Decimal128Array, Int32Array, Int64Array, ListArray, RecordBatch,
    TimestampSecondArray,
};
use futures::TryStreamExt;
use paimon::{
    arrow::paimon_type_to_arrow,
    catalog::{Catalog, FileSystemCatalog, Identifier},
    common::Options,
    spec::{
        ArrayType, DataField, DataType, DecimalType, IntType, LocalZonedTimestampType, MapType,
        RowType, Schema, SchemaBuilder, SchemaChange, TimestampType,
    },
    table::{
        BucketRouter, DynamicBucketAssignerRouter, ReadBuilder, Table, TableCommit,
        UpdateAssignment,
    },
    Result,
};

fn int() -> DataType {
    DataType::Int(IntType::new())
}

fn map() -> DataType {
    DataType::Map(MapType::new(int(), int()))
}

fn columns(ty: DataType) -> SchemaBuilder {
    Schema::builder().column("id", int()).column("v", ty)
}

fn timestamp(ltz: bool) -> DataType {
    if ltz {
        DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(0).unwrap())
    } else {
        DataType::Timestamp(TimestampType::new(0).unwrap())
    }
}

fn seconds(n: i64, ltz: bool) -> ArrayRef {
    Arc::new(TimestampSecondArray::from(vec![n]).with_timezone_opt(ltz.then_some("UTC")))
}

// Reopen through a catalog so that table handles cannot share runtime-only
// state across ALTER and reads of historical .row files.
struct Fixture {
    _dir: tempfile::TempDir,
    catalog: FileSystemCatalog,
    id: Identifier,
}

impl Fixture {
    async fn new(schema: SchemaBuilder) -> Result<Self> {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new();
        options.set("warehouse", dir.path().to_string_lossy());
        let catalog = FileSystemCatalog::new(options)?;
        let id = Identifier::new("db", "t");
        catalog
            .create_database("db", false, Default::default())
            .await?;
        catalog.create_table(&id, schema.build()?, false).await?;
        Ok(Self {
            _dir: dir,
            catalog,
            id,
        })
    }

    async fn table(&self) -> Result<Table> {
        self.catalog.get_table(&self.id).await
    }

    async fn alter(&self, change: SchemaChange) -> Result<Table> {
        self.catalog
            .alter_table(&self.id, vec![change], false)
            .await?;
        self.table().await
    }

    async fn set_default(&self, value: Option<&str>) -> Result<Table> {
        self.alter(SchemaChange::update_column_default_value(
            "v".into(),
            value.map(str::to_owned),
        ))
        .await
    }
}

fn batch(id: i32, values: ArrayRef) -> RecordBatch {
    let ids = Int32Array::from_iter_values((0..values.len()).map(|i| id + i as i32));
    RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef), ("v", values)]).unwrap()
}

async fn read(table: &Table) -> Result<Vec<RecordBatch>> {
    collect(&table.new_read_builder()).await
}

async fn collect(builder: &ReadBuilder<'_>) -> Result<Vec<RecordBatch>> {
    let plan = builder.new_scan().plan().await?;
    builder
        .new_read()?
        .to_arrow(plan.splits())?
        .try_collect()
        .await
}

async fn write(table: &Table, input: &RecordBatch) -> Result<()> {
    let builder = table.new_write_builder();
    let mut writer = builder.new_write()?;
    writer.write_arrow_batch(input).await?;
    builder
        .new_commit()
        .commit(writer.prepare_commit().await?)
        .await?;
    writer.close().await;
    Ok(())
}

async fn timestamps(table: &Table) -> Result<Vec<i64>> {
    let mut result = Vec::new();
    for batch in read(table).await? {
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampSecondArray>()
            .unwrap();
        assert_eq!(values.null_count(), 0);
        result.extend_from_slice(values.values());
    }
    result.sort_unstable();
    Ok(result)
}

#[tokio::test]
async fn decimal256_roundtrip_and_filter_across_formats() -> Result<()> {
    use arrow_array::{types::Decimal256Type, Decimal256Array};
    use arrow_buffer::i256;
    use paimon::spec::{Datum, PredicateBuilder};

    let max = "9".repeat(76).parse::<i256>().unwrap();
    let values = [
        Some(max),
        Some(-max),
        None,
        Some(i256::from(-129)),
        Some(i256::ZERO),
    ];
    for format in ["parquet", "avro", "row"] {
        let ty = DataType::Decimal(DecimalType::new(76, 38)?);
        let fixture = Fixture::new(columns(ty).option("file.format", format)).await?;
        let table = fixture.table().await?;
        let input = Decimal256Array::from(values.to_vec())
            .with_precision_and_scale(76, 38)
            .unwrap();
        write(&table, &batch(1, Arc::new(input))).await?;
        let table = fixture.table().await?;
        let mut actual = Vec::new();
        for batch in read(&table).await? {
            let column = batch.column(1).as_primitive::<Decimal256Type>();
            assert_eq!((column.precision(), column.scale()), (76, 38));
            actual.extend(column.iter());
        }
        assert_eq!(actual, values, "{format}");
        let pb = PredicateBuilder::new(table.schema().fields());
        let mut builder = table.new_read_builder();
        builder.with_filter(pb.equal(
            "v",
            Datum::Decimal256 {
                unscaled: -max,
                precision: 76,
                scale: 38,
            },
        )?);
        let filtered = collect(&builder).await?;
        assert_eq!(
            filtered.iter().map(RecordBatch::num_rows).sum::<usize>(),
            1,
            "{format}"
        );
        assert_eq!(
            filtered[0].column(0).as_primitive::<Int32Type>().value(0),
            2
        );
    }
    Ok(())
}

#[tokio::test]
async fn decimal256_partition_and_bucket_keys_preserve_identity() -> Result<()> {
    use arrow_array::{types::Decimal256Type, Decimal256Array};
    use arrow_buffer::i256;
    use paimon::spec::{Datum, PredicateBuilder};
    let big = i256::from(10).wrapping_pow(40);
    let ty = DataType::Decimal(DecimalType::new(76, 40)?);
    for schema in [
        columns(ty.clone()).primary_key(["v"]).option("bucket", "4"),
        columns(ty.clone()).partition_keys(["v"]),
        columns(ty)
            .partition_keys(["v"])
            .option("type", "format-table"),
    ] {
        let fixture = Fixture::new(schema).await?;
        let table = fixture.table().await?;
        let input = Decimal256Array::from(vec![big, big + i256::ONE, -big])
            .with_precision_and_scale(76, 40)
            .unwrap();
        write(&table, &batch(1, Arc::new(input))).await?;
        let mut builder = table.new_read_builder();
        let predicate = PredicateBuilder::new(table.schema().fields()).equal(
            "v",
            Datum::Decimal256 {
                unscaled: big,
                precision: 76,
                scale: 40,
            },
        )?;
        builder.with_filter(predicate);
        let output = collect(&builder).await?;
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(
            output[0]
                .column(1)
                .as_primitive::<Decimal256Type>()
                .value(0),
            big
        );
    }
    Ok(())
}

fn decimal_batch(precision: u8, values: &[i32]) -> RecordBatch {
    let values: ArrayRef = if precision <= arrow_schema::DECIMAL128_MAX_PRECISION {
        Arc::new(
            Decimal128Array::from_iter_values(values.iter().copied().map(i128::from))
                .with_precision_and_scale(precision, 2)
                .unwrap(),
        )
    } else {
        Arc::new(
            arrow_array::Decimal256Array::from_iter_values(
                values.iter().copied().map(arrow_buffer::i256::from),
            )
            .with_precision_and_scale(precision, 2)
            .unwrap(),
        )
    };
    batch(1, values)
}

#[tokio::test]
async fn decimal_upsert_keys_reject_implicit_text_rounding() -> Result<()> {
    use arrow_array::StringArray;

    for precision in [38, 39] {
        let ty = DataType::Decimal(DecimalType::new(precision.into(), 2)?);
        let fixture = Fixture::new(evolution(ty)).await?;
        let table = fixture.table().await?;
        write(&table, &decimal_batch(precision, &[123])).await?;
        let text = batch(2, Arc::new(StringArray::from(vec!["1.234"])));
        let mut update = table.new_write_builder().new_update()?;
        update.with_update_type(vec!["id".into()])?;
        assert!(update
            .upsert_by_arrow_with_key(vec![text.clone()], vec!["v".into()])
            .await
            .is_err());
        assert!(write(&table, &text).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn decimal256_evolves_from_decimal128() -> Result<()> {
    use arrow_array::{types::Decimal256Type, Decimal256Array};
    use arrow_buffer::i256;
    let fixture = Fixture::new(columns(DataType::Decimal(DecimalType::new(38, 2)?))).await?;
    let old = fixture.table().await?;
    write(&old, &decimal_batch(38, &[123])).await?;
    let table = fixture
        .alter(SchemaChange::update_column_type(
            "v".into(),
            DataType::Decimal(DecimalType::new(76, 40)?),
        ))
        .await?;
    let input = Decimal256Array::from(vec![-i256::ONE])
        .with_precision_and_scale(76, 40)
        .unwrap();
    write(&table, &batch(2, Arc::new(input))).await?;
    let mut values = Vec::new();
    for batch in read(&table).await? {
        values.extend(
            batch
                .column(1)
                .as_primitive::<Decimal256Type>()
                .values()
                .iter()
                .copied(),
        );
    }
    values.sort();
    assert_eq!(
        values,
        [
            -i256::ONE,
            i256::from(123) * i256::from(10).wrapping_pow(38)
        ]
    );
    Ok(())
}

#[tokio::test]
async fn decimal_overflow_respects_declared_nullability() -> Result<()> {
    for (nullable, primary_key) in [(true, false), (false, false), (false, true)] {
        let source = DataType::Decimal(DecimalType::with_nullable(nullable, 6, 3)?);
        let target = DataType::Decimal(DecimalType::with_nullable(nullable, 3, 2)?);
        let schema = if primary_key {
            columns(source).primary_key(["id"]).option("bucket", "1")
        } else {
            columns(source).option("bucket", "-1")
        };
        let fixture = Fixture::new(schema).await?;
        let values = Decimal128Array::from(vec![9995, 1000])
            .with_precision_and_scale(6, 3)
            .unwrap();
        let table = fixture.table().await?;
        write(&table, &batch(1, Arc::new(values))).await?;
        assert_eq!(
            read(&table).await?[0].schema().field(1).is_nullable(),
            nullable
        );
        let table = fixture
            .alter(SchemaChange::update_column_type("v".into(), target))
            .await?;
        let result = read(&table).await;
        if nullable {
            let rows = result?;
            let values = rows[0].column(1).as_primitive::<Decimal128Type>();
            assert_eq!(values.iter().collect::<Vec<_>>(), [None, Some(100)]);
        } else {
            let err = result.unwrap_err();
            assert!(
                err.to_string()
                    .contains("Column 'v' is declared as non-nullable"),
                "{err}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn missing_historical_column_respects_declared_nullability() -> Result<()> {
    let fixture = Fixture::new(
        columns(int())
            .option("bucket", "-1")
            .option("alter-column-null-to-not-null.disabled", "false"),
    )
    .await?;
    write(
        &fixture.table().await?,
        &batch(1, Arc::new(Int32Array::from(vec![2]))),
    )
    .await?;
    let table = fixture
        .alter(SchemaChange::add_column("added".into(), int()))
        .await?;
    assert!(read(&table).await?[0].column(2).is_null(0));
    let table = fixture
        .alter(SchemaChange::update_column_nullability(
            "added".into(),
            false,
        ))
        .await?;
    let err = read(&table).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("Column 'added' is declared as non-nullable"),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn required_elements_reject_nulls_but_allow_a_null_array() -> Result<()> {
    let ty = DataType::Array(ArrayType::new(int().copy_with_nullable(false)?));
    for format in ["row", "parquet"] {
        let fixture = Fixture::new(
            columns(ty.clone())
                .option("file.format", format)
                .option("bucket", "-1"),
        )
        .await?;
        let table = fixture.table().await?;
        let invalid = ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![None])]);
        let err = write(&table, &batch(1, Arc::new(invalid)))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .to_ascii_lowercase()
                .contains("non-nullable"),
            "{format}: {err}"
        );

        let valid = ListArray::from_iter_primitive::<Int32Type, _, _>([None, Some(vec![Some(2)])]);
        write(&table, &batch(1, Arc::new(valid))).await?;
        let rows = read(&table).await?;
        let values = rows[0].column(1).as_list::<i32>();
        assert_eq!(values.data_type(), &paimon_type_to_arrow(&ty)?);
        assert!(values.is_null(0));
        assert_eq!(values.values().as_primitive::<Int32Type>().value(0), 2);
    }
    Ok(())
}

#[tokio::test]
async fn cross_partition_migration_preserves_seconds() -> Result<()> {
    for ltz in [false, true] {
        let fixture = Fixture::new(
            columns(timestamp(ltz))
                .option("bucket", "-1")
                .partition_keys(["v"])
                .primary_key(["id"]),
        )
        .await?;
        let table = fixture.table().await?;
        write(&table, &batch(1, seconds(7, ltz))).await?;
        assert_eq!(timestamps(&table).await?, [7]);
        write(&table, &batch(1, seconds(-1, ltz))).await?;
        assert_eq!(timestamps(&table).await?, [-1]);
    }
    Ok(())
}

#[tokio::test]
async fn postpone_routes_timestamp_bucket_keys_and_planned_partitions() -> Result<()> {
    for ltz in [false, true] {
        for schema in [
            columns(timestamp(ltz))
                .primary_key(["v"])
                .option("postpone.default-bucket-num", "2"),
            columns(timestamp(ltz))
                .partition_keys(["v"])
                .primary_key(["id", "v"]),
        ] {
            let fixture = Fixture::new(schema.option("bucket", "-2")).await?;
            let table = fixture.table().await?;
            let builder = table.new_postpone_fixed_bucket_write_builder()?;
            let mut writer = builder.new_write()?;
            writer.write_arrow_batch(&batch(1, seconds(7, ltz))).await?;
            builder
                .new_commit()
                .commit(writer.prepare_commit().await?)
                .await?;
            writer.close().await;
            assert_eq!(timestamps(&table).await?, [7]);
            let router = BucketRouter::new(table.schema())?;
            assert_eq!(
                router
                    .routing_schema()?
                    .field_with_name("v")
                    .unwrap()
                    .data_type(),
                seconds(7, ltz).data_type()
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn dynamic_router_accepts_the_scanned_partition_and_key() -> Result<()> {
    for schema in [
        columns(timestamp(false))
            .partition_keys(["v"])
            .primary_key(["id", "v"]),
        columns(timestamp(false)).primary_key(["v"]),
    ] {
        let fixture = Fixture::new(schema.option("bucket", "-1")).await?;
        let table = fixture.table().await?;
        let router = DynamicBucketAssignerRouter::new(table.schema(), 2, 2)?;
        let input = batch(1, seconds(7, false));
        write(&table, &input).await?;
        assert_eq!(
            router.route(&input)?.assigners,
            router.route(&read(&table).await?[0])?.assigners
        );
    }
    Ok(())
}

#[tokio::test]
async fn fixed_router_accepts_declared_and_scanned_timestamp_columns() -> Result<()> {
    for ltz in [false, true] {
        for schema in [
            columns(timestamp(ltz)).primary_key(["v"]),
            columns(timestamp(ltz)).option("bucket-key", "v"),
            columns(timestamp(ltz))
                .option("bucket-key", "id")
                .partition_keys(["v"]),
        ] {
            let fixture = Fixture::new(schema.option("bucket", "4")).await?;
            let table = fixture.table().await?;
            let input = batch(1, seconds(7, ltz));
            let router = BucketRouter::new(table.schema())?;
            let expected = router.route_with_partitions(&input)?;
            if table.schema().partition_keys().is_empty() {
                // Java BatchTableWrite.getBucket(7000 ms), four buckets.
                assert_eq!(router.route(&input)?.value(0), 0);
            }
            write(&table, &input).await?;
            let output = read(&table).await?;
            assert_eq!(router.route_with_partitions(&output[0])?, expected);
            assert_eq!(router.route(&output[0])?, router.route(&input)?);
        }
    }
    Ok(())
}

fn evolution(ty: DataType) -> SchemaBuilder {
    columns(ty)
        .option("bucket", "-1")
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
}

#[tokio::test]
async fn update_by_row_id_uses_seconds_for_timestamp_and_numeric_inputs() -> Result<()> {
    for ltz in [false, true] {
        let fixture = Fixture::new(evolution(timestamp(ltz))).await?;
        let table = fixture.table().await?;
        write(
            &table,
            &batch(
                1,
                Arc::new(
                    TimestampSecondArray::from(vec![7, 8, 9, 10])
                        .with_timezone_opt(ltz.then_some("UTC")),
                ),
            ),
        )
        .await?;
        let rows = collect(
            table
                .new_read_builder()
                .with_projection(&["v", "_ROW_ID"])?,
        )
        .await?;
        let mut update = table.new_write_builder().new_update()?;
        update.with_update_type(vec!["v".to_owned()])?;
        let updates = [
            seconds(9, ltz),
            Arc::new(Int64Array::from(vec![11])) as ArrayRef,
            Arc::new(Int32Array::from(vec![12])),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, value)| {
            RecordBatch::try_from_iter([("v", value), ("_ROW_ID", rows[0].column(1).slice(i, 1))])
                .unwrap()
        })
        .collect();
        let messages = update.update_by_arrow_with_row_id(updates).await?;
        TableCommit::new(table.clone(), "update".into())
            .commit(messages)
            .await?;
        assert_eq!(timestamps(&table).await?, [9, 10, 11, 12]);
    }
    Ok(())
}

#[tokio::test]
async fn upsert_and_predicate_update_accept_their_own_timestamps() -> Result<()> {
    let fixture = Fixture::new(evolution(timestamp(false))).await?;
    let table = fixture.table().await?;
    write(&table, &batch(1, seconds(7, false))).await?;
    let commit = TableCommit::new(table.clone(), "update".into());
    for (key, field, value) in [
        ("v", "id", seconds(7, false)),
        ("id", "v", seconds(8, false)),
    ] {
        let mut update = table.new_write_builder().new_update()?;
        update.with_update_type(vec![field.into()])?;
        let id = if key == "v" { 2 } else { 3 };
        let messages = update
            .upsert_by_arrow_with_key(vec![batch(id, value)], vec![key.into()])
            .await?;
        commit.commit(messages).await?;
    }
    let mut update = table.new_write_builder().new_update()?;
    update.with_update_type(vec!["v".into()])?;
    let identity = UpdateAssignment::Function(Arc::new(|rows| {
        Ok(rows
            .iter()
            .map(|b| b.column_by_name("v").unwrap().clone())
            .collect())
    }));
    let messages = update
        .update_by_predicate(None, vec![("v".into(), identity)], vec!["v".into()])
        .await?;
    commit.commit(messages).await?;
    assert_eq!(timestamps(&table).await?, [7, 8]);
    let mut ids = read(&table)
        .await?
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(ids, [2, 3]);
    Ok(())
}

async fn update_first_row(table: &Table, value: ArrayRef) -> Result<()> {
    let rows = collect(table.new_read_builder().with_projection(&["_ROW_ID"])?).await?;
    let input =
        RecordBatch::try_from_iter([("v", value), ("_ROW_ID", rows[0].column(0).slice(0, 1))])
            .unwrap();
    let mut update = table.new_write_builder().new_update()?;
    update.with_update_type(vec!["v".into()])?;
    let messages = update.update_by_arrow_with_row_id(vec![input]).await?;
    TableCommit::new(table.clone(), "update".into())
        .commit(messages)
        .await?;
    Ok(())
}

#[tokio::test]
async fn row_map_update_preserves_null_values() -> Result<()> {
    let fixture = Fixture::new(evolution(map()).option("file.format", "row")).await?;
    let table = fixture.table().await?;
    write_null(&table, 1).await?;
    let value = paimon::table::column_default_value(
        &table.schema().fields()[1]
            .clone()
            .with_default_value(Some("{2 -> null}".into())),
    )?
    .unwrap();
    update_first_row(&table, value.clone()).await?;
    assert_eq!(read(&table).await?[0].column(1), &value);
    Ok(())
}

#[tokio::test]
async fn row_partial_update_preserves_nulls_in_untouched_rows() -> Result<()> {
    let ty = DataType::Array(ArrayType::new(int()));
    let fixture = Fixture::new(evolution(ty).option("file.format", "row")).await?;
    let table = fixture.table().await?;
    let values = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(1)]),
        Some(vec![None, Some(3)]),
    ]);
    write(&table, &batch(1, Arc::new(values))).await?;
    let value = ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(2)])]);
    update_first_row(&table, Arc::new(value)).await?;
    let rows = read(&table).await?;
    let actual = rows[0]
        .column(1)
        .as_list::<i32>()
        .values()
        .as_primitive::<Int32Type>();
    assert_eq!(actual.iter().collect::<Vec<_>>(), [Some(2), None, Some(3)]);
    Ok(())
}

#[tokio::test]
async fn row_format_table_accepts_declared_and_scanned_array_children() -> Result<()> {
    let ty = DataType::Array(ArrayType::new(timestamp(true).copy_with_nullable(false)?));
    let fixture = Fixture::new(
        columns(ty.clone())
            .option("type", "format-table")
            .option("file.format", "row"),
    )
    .await?;
    let table = fixture.table().await?;
    let arrow_schema::DataType::List(element) = paimon_type_to_arrow(&ty)? else {
        unreachable!()
    };
    assert!(!element.is_nullable());
    let values = seconds(-2, true);
    let array = ListArray::new(
        element,
        arrow_buffer::OffsetBuffer::new(vec![0, 1].into()),
        values.clone(),
        None,
    );
    write(&table, &batch(1, Arc::new(array))).await?;
    let rows = read(&table).await?;
    assert_eq!(rows[0].column(1).as_list::<i32>().values(), &values);
    write(&table, &rows[0]).await
}

#[tokio::test]
async fn text_format_tables_accept_their_own_timestamp_output() -> Result<()> {
    for format in ["csv", "json"] {
        for ltz in [false, true] {
            let fixture = Fixture::new(
                columns(timestamp(ltz))
                    .option("type", "format-table")
                    .option("file.format", format),
            )
            .await?;
            let table = fixture.table().await?;
            write(&table, &batch(1, seconds(7, ltz))).await?;
            let rows = read(&table).await?;
            write(&table, &rows[0]).await?;
            assert_eq!(timestamps(&table).await?, [7, 7], "{format}");
        }
    }
    Ok(())
}

async fn row_seed(ty: DataType, literal: &str) -> Result<Fixture> {
    let fixture = Fixture::new(
        columns(ty)
            .option("file.format", "row")
            .option("bucket", "-1")
            .option("write-only", "true"),
    )
    .await?;
    let table = fixture.set_default(Some(literal)).await?;
    write_null(&table, 1).await?;
    Ok(fixture)
}

async fn write_null(table: &Table, id: i32) -> Result<()> {
    let ty = paimon_type_to_arrow(table.schema().fields()[1].data_type())?;
    write(table, &batch(id, new_null_array(&ty, 1))).await
}

#[tokio::test]
async fn unused_map_default_keeps_ordinary_arrow_map() -> Result<()> {
    let fixture = Fixture::new(
        columns(map())
            .option("file.format", "row")
            .option("bucket", "-1"),
    )
    .await?;
    fixture.set_default(Some("{null -> 7}")).await?;
    let table = fixture.set_default(Some("{1 -> 9}")).await?;
    write_null(&table, 1).await?;
    let rows = read(&table).await?;
    assert_eq!(rows[0].column(1).as_map().keys().null_count(), 0);
    let target = table.copy_with_options([("file.format".into(), "parquet".into())].into());
    write(&target, &rows[0]).await
}

#[tokio::test]
async fn row_null_map_keys_are_valid_metadata_only() -> Result<()> {
    for (ty, literal) in [
        (map(), "{null -> 7}"),
        (DataType::Array(ArrayType::new(map())), "[{null -> 7}]"),
        (
            DataType::Row(RowType::new(vec![DataField::new(2, "m".into(), map())])),
            "{{null -> 7}}",
        ),
        (
            DataType::Map(MapType::new(int(), map())),
            "{1 -> {null -> 7}}",
        ),
    ] {
        let fixture = Fixture::new(
            columns(ty)
                .option("file.format", "row")
                .option("bucket", "-1"),
        )
        .await?;
        let table = fixture.set_default(Some(literal)).await?;
        assert_eq!(table.schema().fields()[1].default_value(), Some(literal));
        let err = write_null(&table, 1).await.unwrap_err();
        assert!(err.to_string().contains("null MAP key"), "{err}");
        let cleared = fixture.set_default(None).await?;
        write_null(&cleared, 2).await?;
        assert!(read(&cleared).await?[0].column(1).is_null(0));
    }
    Ok(())
}

#[tokio::test]
async fn row_preserves_nested_nulls_after_default_removal() -> Result<()> {
    for (ty, old, other) in [
        (
            DataType::Array(ArrayType::new(int())),
            "[1,null]",
            "[2,null]",
        ),
        (
            DataType::Row(RowType::new(vec![
                DataField::new(2, "n".into(), int()),
                DataField::new(3, "i".into(), int()),
            ])),
            "{}",
            "{null,1}",
        ),
        (map(), "{7 -> null}", "{9 -> null}"),
    ] {
        let fixture = row_seed(ty.clone(), old).await?;
        let table = fixture.set_default(None).await?;
        let rows = read(&table).await?;
        write(&table, &rows[0]).await?;
        let other_fixture = row_seed(ty, other).await?;
        let explicit = read(&other_fixture.table().await?).await?;
        write(&table, &explicit[0]).await?;
        let all = read(&table).await?;
        assert!(all.iter().any(|b| b.column(1) == explicit[0].column(1)));
    }
    Ok(())
}
