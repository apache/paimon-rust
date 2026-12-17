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

//! End-to-end checks for Arrow input, storage and scan layouts across snapshots.

use std::sync::Arc;

use arrow_array::{
    cast::AsArray, new_null_array, types::Int32Type, Array, ArrayRef, Int32Array, Int64Array,
    ListArray, RecordBatch, TimestampMillisecondArray, TimestampSecondArray,
};
use futures::TryStreamExt;
use paimon::{
    arrow::{build_target_arrow_schema, paimon_type_to_arrow},
    catalog::{Catalog, FileSystemCatalog, Identifier},
    common::Options,
    spec::{
        ArrayType, DataField, DataType, IntType, LocalZonedTimestampType, MapType, RowType, Schema,
        SchemaBuilder, SchemaChange, TableSchema, TimestampType,
    },
    table::{
        BucketRouter, DynamicBucketAssignerRouter, PostponeBucketPlan, PostponeBucketPlanner,
        ReadBuilder, Table, TableCommit, UpdateAssignment,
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

fn millis(values: Vec<i64>, ltz: bool) -> ArrayRef {
    Arc::new(TimestampMillisecondArray::from(values).with_timezone_opt(ltz.then_some("UTC")))
}

// Reopen through a catalog so that table handles cannot share runtime-only
// state across ALTER, compaction and reads of historical .row files.
struct Fixture {
    _dir: tempfile::TempDir,
    catalog: FileSystemCatalog,
    id: Identifier,
}

impl Fixture {
    async fn new(schema: SchemaBuilder) -> Result<Self> {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new();
        options.set("warehouse", format!("file://{}", dir.path().display()));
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

    async fn set_default(&self, value: Option<&str>) -> Result<Table> {
        self.catalog
            .alter_table(
                &self.id,
                vec![SchemaChange::update_column_default_value(
                    "v".into(),
                    value.map(str::to_owned),
                )],
                false,
            )
            .await?;
        self.table().await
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
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(values.null_count(), 0);
        result.extend_from_slice(values.values());
    }
    result.sort_unstable();
    Ok(result)
}

#[tokio::test]
async fn cross_partition_migration_restores_the_storage_unit() -> Result<()> {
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
        assert_eq!(timestamps(&table).await?, [7000]);
        write(&table, &batch(1, millis(vec![-123], ltz))).await?;
        assert_eq!(timestamps(&table).await?, [-123]);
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
            assert_eq!(timestamps(&table).await?, [7000]);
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

#[test]
fn postpone_plan_keeps_partition_milliseconds_and_accepts_legacy_seconds() -> Result<()> {
    for ltz in [false, true] {
        let schema = TableSchema::new(
            0,
            &columns(timestamp(ltz))
                .partition_keys(["v"])
                .primary_key(["id", "v"])
                .option("bucket", "-2")
                .build()?,
        );
        let mut planner = PostponeBucketPlanner::new(&schema, Default::default())?;
        // Grouping the partitions by whole second would merge the first two.
        let input = batch(1, millis(vec![7000, 7123, -123], ltz));
        let stats = planner.input_statistics(&input)?;
        let plan = planner.plan(&stats)?.to_arrow(&schema)?;
        assert_eq!(plan.num_rows(), 3);
        let route = |plan| {
            BucketRouter::new(&schema)?
                .with_bucket_plan(plan)?
                .route(&input)
        };
        route(PostponeBucketPlan::from_arrow(&schema, &plan)?)?;

        let stats = RecordBatch::try_from_iter([
            ("v", seconds(9, ltz)),
            ("row_count", Arc::new(Int64Array::from(vec![1]))),
            ("data_size", Arc::new(Int64Array::from(vec![8]))),
        ])
        .unwrap();
        planner.plan(&stats)?;
        let plan = RecordBatch::try_from_iter([
            ("v", seconds(7, ltz)),
            ("total_buckets", Arc::new(Int32Array::from(vec![1]))),
        ])
        .unwrap();
        PostponeBucketPlan::from_arrow(&schema, &plan)?;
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
async fn update_by_row_id_keeps_milliseconds_of_unmodified_rows() -> Result<()> {
    for ltz in [false, true] {
        let fixture = Fixture::new(evolution(timestamp(ltz))).await?;
        let table = fixture.table().await?;
        write(
            &table,
            &batch(1, millis(vec![7000, 8000, 9000, 10000, 10123], ltz)),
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
            millis(vec![12345], ltz),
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
        assert_eq!(
            timestamps(&table).await?,
            [9000, 10123, 11000, 12000, 12345]
        );
    }
    Ok(())
}

#[tokio::test]
async fn upsert_and_predicate_update_accept_their_own_timestamps() -> Result<()> {
    let fixture = Fixture::new(evolution(timestamp(false))).await?;
    let table = fixture.table().await?;
    write(&table, &batch(1, seconds(7, false))).await?;
    let commit = TableCommit::new(table.clone(), "update".into());
    // Matching uses the same unit on both sides. A miss appends a scanned column.
    for (key, field, value) in [
        ("v", "id", seconds(7, false)),
        ("id", "v", millis(vec![7123], false)),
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
    assert_eq!(timestamps(&table).await?, [7000, 7123]);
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
async fn row_update_can_introduce_the_first_null_map_key() -> Result<()> {
    let fixture = Fixture::new(evolution(map()).option("file.format", "row")).await?;
    let table = fixture.table().await?;
    let ordinary = row_seed(map(), "{2 -> 2}").await?;
    write(&table, &read(&ordinary.table().await?).await?[0]).await?;
    let source = row_seed(map(), "{null -> 7}").await?;
    let value = read(&source.table().await?).await?[0].column(1).clone();
    update_first_row(&table, value).await?;
    assert_eq!(map_entry(read(&table).await?[0].column(1)), Some((None, 7)));
    Ok(())
}

#[tokio::test]
async fn row_partial_update_preserves_nulls_in_untouched_rows() -> Result<()> {
    let ty = DataType::Array(ArrayType::new(int().copy_with_nullable(false)?));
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
            assert_eq!(timestamps(&table).await?, [7000, 7000], "{format}");
        }
    }
    Ok(())
}

async fn row_seed(ty: DataType, literal: &str) -> Result<Fixture> {
    let fixture = Fixture::new(
        columns(ty)
            .option("file.format", "row")
            .option("bucket", "-1")
            .option("write-only", "true")
            .option("compaction.min.file-num", "2"),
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

fn map_entry(value: &ArrayRef) -> Option<(Option<i32>, i32)> {
    if value.is_null(0) {
        return None;
    }
    let entries = value.as_list::<i32>().value(0);
    let pairs = entries.as_struct();
    assert_eq!(pairs.len(), 1);
    let key = pairs.column(0).as_primitive::<Int32Type>();
    let value = pairs.column(1).as_primitive::<Int32Type>();
    assert!(value.is_valid(0));
    Some((key.is_valid(0).then(|| key.value(0)), value.value(0)))
}

#[tokio::test]
async fn old_map_defaults_survive_alter_and_compaction() -> Result<()> {
    for (next, expected) in [
        (None, None),
        (Some("{1 -> 9}"), Some((Some(1), 9))),
        (Some("{null -> 8}"), Some((None, 8))),
    ] {
        let fixture = row_seed(map(), "{null -> 7}").await?;
        let table = fixture.set_default(next).await?;
        let old = read(&table).await?;
        assert_eq!(map_entry(old[0].column(1)), Some((None, 7)));
        write_null(&table, 2).await?;

        let builder = table.new_compact_builder();
        let plan = builder.new_planner()?.plan().await?;
        assert_eq!(plan.tasks().len(), 1);
        let result = builder.new_executor()?.execute(&plan.tasks()[0]).await?;
        builder.new_commit()?.commit_compact(vec![result]).await?;

        // A later schema reads the compacted file under an intermediate ID.
        let reopened = fixture.set_default(Some("{2 -> 10}")).await?;
        let snapshot = table
            .snapshot_manager()
            .get_latest_snapshot()
            .await?
            .unwrap();
        let pinned = reopened.copy_with_resolved_snapshot(&snapshot).await?;
        assert_eq!(pinned.schema().id(), table.schema().id());
        let schema = serde_json::from_value(serde_json::to_value(table.schema()).unwrap()).unwrap();
        let resolved = Table::from_resolved_schema(
            table.file_io().clone(),
            table.identifier().clone(),
            table.location().to_owned(),
            schema,
            "main",
        )?;
        for view in [&pinned, &reopened, &resolved] {
            let mut values = Vec::new();
            for b in read(view).await? {
                let ids = b.column(0).as_primitive::<Int32Type>();
                for i in 0..b.num_rows() {
                    values.push((ids.value(i), map_entry(&b.column(1).slice(i, 1))));
                }
            }
            values.sort_unstable();
            assert_eq!(values, [(1, Some((None, 7))), (2, expected)]);
        }
        for b in read(&reopened).await? {
            write(&reopened, &b).await?;
        }
        assert_eq!(
            read(&reopened)
                .await?
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            4
        );
    }
    Ok(())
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
async fn row_keys_do_not_depend_on_schema_defaults_or_current_format() -> Result<()> {
    // Explicit values can contain a NULL key even without a current or former default.
    let source = row_seed(map(), "{null -> 7}").await?;
    let batch = read(&source.table().await?).await?;
    let external = Fixture::new(
        columns(map())
            .option("type", "format-table")
            .option("file.format", "row"),
    )
    .await?;
    let external = external.table().await?;
    write(&external, &batch[0]).await?;
    assert_eq!(
        map_entry(read(&external).await?[0].column(1)),
        Some((None, 7))
    );

    let fixture = Fixture::new(
        columns(map())
            .option("file.format", "row")
            .option("bucket", "-1")
            .option("write-only", "true"),
    )
    .await?;
    write(&fixture.table().await?, &batch[0]).await?;
    fixture
        .catalog
        .alter_table(
            &fixture.id,
            vec![
                SchemaChange::set_option("file.format".into(), "parquet".into()),
                SchemaChange::update_column_default_value("v".into(), Some("{1 -> 9}".into())),
            ],
            false,
        )
        .await?;
    let table = fixture.table().await?;
    write_null(&table, 2).await?;
    let rows = read(&table).await?;
    let mut values = Vec::new();
    for row in rows {
        for i in 0..row.num_rows() {
            values.push(map_entry(&row.column(1).slice(i, 1)));
        }
    }
    values.sort_unstable();
    assert_eq!(values, [Some((None, 7)), Some((Some(1), 9))]);
    Ok(())
}

#[tokio::test]
async fn row_projection_rebinds_layout_after_field_serialization() -> Result<()> {
    let fixture = row_seed(map(), "{null -> 7}").await?;
    let table = fixture.table().await?;
    let fields: Vec<DataField> =
        serde_json::from_value(serde_json::to_value(table.schema().fields()).unwrap()).unwrap();
    assert_eq!(fields, table.schema().fields());
    assert_eq!(
        build_target_arrow_schema(&fields)?,
        build_target_arrow_schema(table.schema().fields())?
    );
    let rows = collect(table.new_read_builder().with_read_type(fields)).await?;
    assert_eq!(map_entry(rows[0].column(1)), Some((None, 7)));
    let overridden = table.copy_with_options([("file.format".into(), "parquet".into())].into());
    assert_eq!(
        map_entry(read(&overridden).await?[0].column(1)),
        Some((None, 7))
    );
    Ok(())
}

#[tokio::test]
async fn nested_null_key_defaults_only_change_the_affected_map() -> Result<()> {
    for (ty, literal) in [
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
        let fixture = row_seed(ty, literal).await?;
        let table = fixture.table().await?;
        let rows = read(&table).await?;
        let v = rows[0].column(1);
        let inner = match literal {
            "[{null -> 7}]" => v.as_list::<i32>().values(),
            "{{null -> 7}}" => v.as_struct().column(0),
            _ => v.as_map().values(),
        };
        assert_eq!(map_entry(inner), Some((None, 7)));
        write(&table, &rows[0]).await?;
        assert_eq!(
            read(&table)
                .await?
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
    }
    Ok(())
}

#[tokio::test]
async fn row_preserves_nested_nulls_after_default_removal() -> Result<()> {
    let required = int().copy_with_nullable(false)?;
    for (ty, old, other) in [
        (
            DataType::Array(ArrayType::new(required.clone())),
            "[1,null]",
            "[2,null]",
        ),
        (
            DataType::Row(RowType::new(vec![
                DataField::new(2, "n".into(), required),
                DataField::new(3, "i".into(), int()),
            ])),
            "{}",
            "{null,1}",
        ),
        (map(), "{null -> 7}", "{null -> 9}"),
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

#[tokio::test]
async fn a_reused_name_does_not_inherit_the_old_fields_map_layout() -> Result<()> {
    let fixture = row_seed(map(), "{null -> 7}").await?;
    let old = fixture.table().await?;
    fixture
        .catalog
        .alter_table(
            &fixture.id,
            vec![
                SchemaChange::drop_column("v".into()),
                SchemaChange::add_column("v".into(), map()),
            ],
            false,
        )
        .await?;
    let table = fixture.table().await?;
    assert_ne!(
        old.schema().fields()[1].id(),
        table.schema().fields()[1].id()
    );
    let rows = read(&table).await?;
    assert!(rows[0].column(1).as_map().is_null(0));
    let old_rows = read(&old).await?;
    let mut writer = table.new_write_builder().new_write()?;
    assert!(writer.write_arrow_batch(&old_rows[0]).await.is_err());
    writer.close().await;
    Ok(())
}
