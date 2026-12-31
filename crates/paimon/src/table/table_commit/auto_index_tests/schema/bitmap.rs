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
use crate::spec::DecimalType;
use arrow_array::Decimal128Array;

fn change_type(new_data_type: DataType) -> SchemaChange {
    SchemaChange::UpdateColumnType {
        field_names: vec!["value".into()],
        new_data_type,
        keep_nullability: true,
    }
}

fn decimal(precision: u32) -> DataType {
    DataType::Decimal(DecimalType::new(precision, 0).unwrap())
}

fn decimal_values() -> ArrayRef {
    // The little-endian encoding of 128 decodes as a negative BigInteger after widening.
    Arc::new(
        Decimal128Array::from(vec![-1, 0, 128, 257])
            .with_precision_and_scale(18, 0)
            .unwrap(),
    )
}

fn decimal_literal(unscaled: i128, precision: u32) -> Datum {
    Datum::Decimal {
        unscaled,
        precision,
        scale: 0,
    }
}

fn equal(table: &Table, value: Datum) -> Predicate {
    PredicateBuilder::new(table.schema().fields())
        .equal("value", value)
        .unwrap()
}

async fn write_keys(table: &Table, values: ArrayRef, extra: Option<(&str, ArrayRef)>) {
    let ids = Int32Array::from_iter_values(0..values.len() as i32);
    let mut columns = vec![("id", Arc::new(ids) as ArrayRef), ("value", values)];
    columns.extend(extra);
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    TableCommit::new(table.clone(), "bitmap-source".into())
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
}

async fn build(table: &Table, kind: &str, columns: &[&str]) -> usize {
    table
        .new_global_index_build_builder()
        .with_index_columns(columns)
        .with_index_type(kind)
        .execute()
        .await
        .unwrap()
}

async fn assert_legacy_bitmap_exact_lookups(
    written: DataType,
    values: ArrayRef,
    current: DataType,
    first: Datum,
    second: Datum,
) {
    let original = evolve(&scalar_table("bitmap").await, vec![change_type(written)]).await;
    write_keys(&original, values, None).await;
    assert_eq!(legacy_payloads(&original).await.len(), 1);
    let changed = evolve(&original, vec![change_type(current)]).await;
    let builder = PredicateBuilder::new(changed.schema().fields());
    let keys = vec![first.clone(), second];
    for (filter, expected) in [
        (builder.equal("value", first.clone()).unwrap(), vec![1]),
        (builder.is_in("value", keys.clone()).unwrap(), vec![1, 3]),
        (builder.not_equal("value", first).unwrap(), vec![0, 2, 3]),
        (builder.is_not_in("value", keys).unwrap(), vec![0, 2]),
    ] {
        let scan = filtered_ids(&changed, filter.clone(), false).await;
        assert_eq!(scan, expected, "{filter}");
        assert_eq!(
            filtered_ids(&changed, filter.clone(), true).await,
            scan,
            "{filter}"
        );
    }
}

#[tokio::test]
async fn legacy_bitmap_exact_lookups_after_decimal_widening() {
    assert_legacy_bitmap_exact_lookups(
        decimal(18),
        decimal_values(),
        decimal(19),
        decimal_literal(0, 19),
        decimal_literal(257, 19),
    )
    .await;
}

#[tokio::test]
async fn legacy_bitmap_exact_lookups_after_string_to_tinyint() {
    // Probing "6" and "9" as 54 and 57 skips the incompatible two-byte key "55".
    assert_legacy_bitmap_exact_lookups(
        DataType::VarChar(VarCharType::string_type()),
        Arc::new(StringArray::from(vec!["0", "55", "6", "9"])),
        DataType::TinyInt(crate::spec::TinyIntType::new()),
        Datum::TinyInt(55),
        Datum::TinyInt(9),
    )
    .await;
}

fn int_range_values() -> ArrayRef {
    // As strings, the little-endian keys for 99 and 256 compare in reverse order.
    Arc::new(Int32Array::from(vec![1, 2, 99, 256, 500]))
}

#[tokio::test]
async fn legacy_bitmap_ranges_after_int_to_string() {
    let original = evolve(
        &scalar_table("bitmap").await,
        vec![SchemaChange::set_option(
            "bitmap-index.dictionary-block-size".into(),
            "1 b".into(),
        )],
    )
    .await;
    write_keys(&original, int_range_values(), None).await;
    assert_eq!(legacy_payloads(&original).await.len(), 1);
    let changed = evolve(
        &original,
        vec![change_type(DataType::VarChar(VarCharType::string_type()))],
    )
    .await;
    let builder = PredicateBuilder::new(changed.schema().fields());
    let key = |s: &str| Datum::String(s.into());
    let inside = vec![0, 1, 3];
    let outside = vec![2, 4];
    let paired = Predicate::and(vec![
        builder.greater_or_equal("value", key("1")).unwrap(),
        builder.less_than("value", key("4")).unwrap(),
    ]);
    for (filter, expected) in [
        (builder.less_than("value", key("4")).unwrap(), &inside),
        (builder.less_or_equal("value", key("4")).unwrap(), &inside),
        (builder.greater_than("value", key("4")).unwrap(), &outside),
        (
            builder.greater_or_equal("value", key("4")).unwrap(),
            &outside,
        ),
        (
            builder.between("value", key("1"), key("4")).unwrap(),
            &inside,
        ),
        (
            builder.not_between("value", key("1"), key("4")).unwrap(),
            &outside,
        ),
        (paired, &inside),
    ] {
        let scan = filtered_ids(&changed, filter.clone(), false).await;
        assert_eq!(&scan, expected, "{filter}");
        assert_eq!(
            filtered_ids(&changed, filter.clone(), true).await,
            scan,
            "{filter}"
        );
    }
}

#[tokio::test]
async fn legacy_bitmap_range_after_decimal_widening() {
    let original = evolve(
        &scalar_table("bitmap").await,
        vec![
            change_type(decimal(18)),
            SchemaChange::set_option("bitmap-index.dictionary-block-size".into(), "1 b".into()),
        ],
    )
    .await;
    write_keys(&original, decimal_values(), None).await;
    assert_eq!(legacy_payloads(&original).await.len(), 1);
    let changed = evolve(&original, vec![change_type(decimal(19))]).await;
    let filter = PredicateBuilder::new(changed.schema().fields())
        .between("value", decimal_literal(-1, 19), decimal_literal(0, 19))
        .unwrap();
    assert_eq!(
        filtered_ids(&changed, filter.clone(), false).await,
        vec![0, 1]
    );
    assert_eq!(filtered_ids(&changed, filter, true).await, vec![0, 1]);
}

async fn mixed_bitmap_shards() -> (Table, IndexManifestEntry) {
    let table = scalar_table("bitmap").await;
    TableCommit::new(table.clone(), "legacy".into())
        .commit(messages(&table, vec![1]).await)
        .await
        .unwrap();
    let legacy = legacy_payloads(&table).await;
    TableCommit::new(table.clone(), "verified".into())
        .commit(messages(&table, vec![2]).await)
        .await
        .unwrap();
    let entries = indexes(&table).await;
    assert_eq!(entries.len(), 2);
    assert!(entries.contains(&legacy[0]));
    let verified = entries
        .into_iter()
        .find(|entry| !legacy.contains(entry))
        .unwrap();
    (table, verified)
}

#[tokio::test]
async fn legacy_bitmap_exact_lookups_keep_verified_shards() {
    let (table, _) = mixed_bitmap_shards().await;
    let filter = PredicateBuilder::new(table.schema().fields())
        .is_in("value", vec![Datum::Int(10), Datum::Int(20)])
        .unwrap();
    // FAST searches indexed rows only. FULL and DETAIL also read uncovered rows.
    for (mode, expected) in [
        ("fast", vec![2]),
        ("full", vec![1, 2]),
        ("detail", vec![1, 2]),
    ] {
        let table = table.copy_with_options(HashMap::from([(
            "scalar-index.search-mode".into(),
            mode.into(),
        )]));
        let mut ids = filtered_ids(&table, filter.clone(), true).await;
        ids.sort_unstable();
        assert_eq!(ids, expected, "{mode}");
    }
}

#[tokio::test]
async fn explicit_build_restores_legacy_bitmap_coverage() {
    let (table, verified) = mixed_bitmap_shards().await;
    assert!(matches!(
        table.new_read_builder().new_indexed_lookup("value").await,
        Err(crate::Error::DataInvalid { message, .. }) if message.contains("coverage is incomplete")
    ));
    assert_eq!(build(&table, "bitmap", &["value"]).await, 1);
    let lookup = table
        .new_read_builder()
        .new_indexed_lookup("value")
        .await
        .unwrap();
    let plan = lookup.plan(vec![Datum::Int(10)]).await.unwrap();
    assert_eq!(plan.splits().len(), 1);
    assert_eq!(
        plan.splits()[0].row_ranges(),
        Some(&[crate::table::RowRange::new(0, 0)][..])
    );
    // The memory store cannot supply a schema modification time for a portable UUID.
    #[cfg(feature = "internal-api")]
    assert!(lookup.serialize().unwrap_err().to_string().contains("UUID"));
    let current = indexes(&table).await;
    assert_eq!(current.len(), 2);
    assert!(current.contains(&verified));
    assert!(current
        .iter()
        .all(|entry| index_source(&entry.index_file).source_schema_id() == table.schema().id()));
    let fast = table.copy_with_options(HashMap::from([(
        "scalar-index.search-mode".into(),
        "fast".into(),
    )]));
    assert_eq!(matching_ids(&fast, Datum::Int(10), true).await, vec![1]);
    assert_scalar_complete(&table, "bitmap").await;
}

#[tokio::test]
async fn bitmap_predicate_from_wider_schema_uses_data() {
    let original = evolve(
        &scalar_table("bitmap").await,
        vec![change_type(decimal(18))],
    )
    .await;
    write_keys(&original, decimal_values(), None).await;
    let wider = evolve(&original, vec![change_type(decimal(19))]).await;
    let filter = equal(&wider, decimal_literal(0, 19));
    let raw = filtered_ids(&original, filter.clone(), false).await;
    assert_eq!(raw, vec![1]);
    assert_eq!(filtered_ids(&original, filter, true).await, raw);
}

async fn assert_text_ids(table: &Table, filter: Predicate, mode: &str, expected: &[u64]) {
    let table = table.copy_with_options(HashMap::from([(
        "scalar-index.prefilter.search-mode".into(),
        mode.into(),
    )]));
    let mut search = table.new_full_text_search_builder();
    search
        .with_text_column("text")
        .with_query_text("sentinel")
        .with_limit(10);
    let plan = search.new_scan().unwrap().scan().await.unwrap();
    search.with_filter(filter);
    let direct = search.execute().await.unwrap();
    let split = search.new_read().unwrap().read(plan).await.unwrap();
    for (path, result) in [("direct", direct), ("split", split)] {
        let mut ids = result.row_ids().unwrap().row_ids.clone();
        ids.sort_unstable();
        assert_eq!(ids, expected, "{mode}, {path}");
    }
}

#[tokio::test]
async fn append_search_rechecks_bitmap_after_decimal_widening() {
    assert_append_search(
        decimal(18),
        decimal_values(),
        decimal(19),
        decimal_literal(0, 18),
        decimal_literal(0, 19),
    )
    .await;
}

#[tokio::test]
async fn append_search_rechecks_bitmap_after_string_to_tinyint() {
    assert_append_search(
        DataType::VarChar(VarCharType::string_type()),
        Arc::new(StringArray::from(vec!["0", "55", "6", "9"])),
        DataType::TinyInt(crate::spec::TinyIntType::new()),
        Datum::String("55".into()),
        Datum::TinyInt(55),
    )
    .await;
}

async fn append_search_table(written: DataType, values: ArrayRef, block_size: &str) -> Table {
    let original = evolve(
        &analyzer_table().await,
        vec![
            change_type(written),
            SchemaChange::set_option("data-evolution.enabled".into(), "false".into()),
            SchemaChange::set_option("write-only".into(), "true".into()),
            SchemaChange::set_option("global-index.enabled".into(), "true".into()),
            SchemaChange::set_option("file.format".into(), "parquet".into()),
            SchemaChange::set_option("sorted-index.records-per-range".into(), "64".into()),
            SchemaChange::set_option(
                "bitmap-index.dictionary-block-size".into(),
                block_size.into(),
            ),
        ],
    )
    .await;
    let text = StringArray::from(vec!["sentinel"; values.len()]);
    write_keys(&original, values, Some(("text", Arc::new(text)))).await;
    assert_eq!(build(&original, "full-text", &["text"]).await, 1);
    assert_eq!(build(&original, "bitmap", &["value"]).await, 1);
    original
}

async fn assert_append_search(
    written: DataType,
    values: ArrayRef,
    current: DataType,
    before: Datum,
    after: Datum,
) {
    let original = append_search_table(written, values, "16 kb").await;
    let changed = evolve(&original, vec![change_type(current)]).await;
    let after = equal(&changed, after);
    for (table, predicate) in [
        (&original, equal(&original, before)),
        (&changed, after.clone()),
    ] {
        assert_eq!(filtered_ids(table, predicate.clone(), false).await, vec![1]);
        for mode in ["full", "detail"] {
            assert_text_ids(table, predicate.clone(), mode, &[1]).await;
        }
    }
    assert_text_ids(&changed, after.clone(), "fast", &[]).await;
    assert_eq!(build(&changed, "bitmap", &["value"]).await, 1);
    assert_text_ids(&changed, after, "fast", &[1]).await;
}

#[tokio::test]
async fn append_search_rechecks_bitmap_range_after_int_to_string() {
    let original =
        append_search_table(DataType::Int(IntType::new()), int_range_values(), "1 b").await;
    let changed = evolve(
        &original,
        vec![change_type(DataType::VarChar(VarCharType::string_type()))],
    )
    .await;
    let filter = PredicateBuilder::new(changed.schema().fields())
        .less_than("value", Datum::String("4".into()))
        .unwrap();
    assert_eq!(
        filtered_ids(&changed, filter.clone(), false).await,
        vec![0, 1, 3]
    );
    for mode in ["full", "detail"] {
        assert_text_ids(&changed, filter.clone(), mode, &[0, 1, 3]).await;
    }
    assert_text_ids(&changed, filter.clone(), "fast", &[]).await;
    assert_eq!(build(&changed, "bitmap", &["value"]).await, 1);
    assert_text_ids(&changed, filter, "fast", &[0, 1, 3]).await;
}

#[tokio::test]
async fn full_text_bitmap_ranges_keep_verified_shards() {
    let table = evolve(
        &analyzer_table().await,
        vec![
            change_type(decimal(18)),
            SchemaChange::set_option("global-index.bitmap.index-columns".into(), "value".into()),
            SchemaChange::set_option("sorted-index.records-per-range".into(), "1".into()),
        ],
    )
    .await;
    for value in [10, 20] {
        let keys = Decimal128Array::from(vec![value])
            .with_precision_and_scale(18, 0)
            .unwrap();
        let text = StringArray::from(vec!["sentinel"]);
        write_keys(&table, Arc::new(keys), Some(("text", Arc::new(text)))).await;
        if value == 10 {
            legacy_payloads(&table).await;
        }
    }
    let builder = PredicateBuilder::new(table.schema().fields());
    let verified = builder
        .greater_than("value", decimal_literal(15, 18))
        .unwrap();
    let legacy = builder.less_than("value", decimal_literal(15, 18)).unwrap();
    for mode in ["fast", "full", "detail"] {
        assert_text_ids(&table, verified.clone(), mode, &[1]).await;
        let expected: &[u64] = if mode == "fast" { &[] } else { &[0] };
        assert_text_ids(&table, legacy.clone(), mode, expected).await;
    }
}

#[tokio::test]
async fn composite_index_does_not_hide_missing_bitmap_coverage() {
    let table = evolve(
        &analyzer_table().await,
        vec![
            SchemaChange::set_option("global-index.bitmap.index-columns".into(), "value".into()),
            SchemaChange::set_option("sorted-index.records-per-range".into(), "1".into()),
        ],
    )
    .await;
    TableCommit::new(table.clone(), "legacy".into())
        .commit(text_messages(&table, 1, "sentinel").await)
        .await
        .unwrap();
    legacy_payloads(&table).await;
    TableCommit::new(table.clone(), "verified".into())
        .commit(text_messages(&table, 2, "sentinel").await)
        .await
        .unwrap();
    assert!(build(&table, "btree", &["value", "id"]).await > 0);
    let filter = PredicateBuilder::new(table.schema().fields())
        .is_in("value", vec![Datum::Int(10), Datum::Int(20)])
        .unwrap();
    for (mode, expected) in [
        ("fast", vec![1]),
        ("full", vec![0, 1]),
        ("detail", vec![0, 1]),
    ] {
        assert_text_ids(&table, filter.clone(), mode, &expected).await;
    }
}

#[tokio::test]
async fn vector_read_checks_bitmap_for_filter_added_after_planning() {
    use arrow_array::builder::{Float32Builder, ListBuilder};
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField};

    let table = evolve(
        &scalar_table("bitmap").await,
        vec![
            change_type(decimal(18)),
            SchemaChange::add_column(
                "embedding".into(),
                DataType::Array(crate::spec::ArrayType::new(DataType::Float(
                    FloatType::new(),
                ))),
            ),
            SchemaChange::set_option("ivf-flat.dimension".into(), "2".into()),
            SchemaChange::set_option("ivf-flat.nlist".into(), "1".into()),
            SchemaChange::set_option("scalar-index.prefilter.search-mode".into(), "full".into()),
        ],
    )
    .await;
    let element = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut vectors = ListBuilder::new(Float32Builder::new()).with_field(element);
    for v in [[0., 1.], [1., 0.], [1., 1.], [0.1, 1.]] {
        vectors.values().append_slice(&v);
        vectors.append(true);
    }
    let extra = ("embedding", Arc::new(vectors.finish()) as ArrayRef);
    write_keys(&table, decimal_values(), Some(extra.clone())).await;
    assert_eq!(legacy_payloads(&table).await.len(), 1);
    assert_eq!(build(&table, "ivf-flat", &["embedding"]).await, 1);
    write_keys(&table, decimal_values(), Some(extra)).await;
    assert!(build(&table, "ivf-flat", &["embedding"]).await > 0);
    let mut sources = indexes(&table)
        .await
        .into_iter()
        .filter(|e| e.index_file.index_type == "bitmap")
        .map(|e| index_source(&e.index_file).source_schema_id())
        .collect::<Vec<_>>();
    sources.sort_unstable();
    assert_eq!(sources, vec![-1, table.schema().id()]);
    for (mode, expected) in [
        ("fast", vec![5]),
        ("full", vec![1, 5]),
        ("detail", vec![1, 5]),
    ] {
        let search_table = table.copy_with_options(HashMap::from([(
            "scalar-index.prefilter.search-mode".into(),
            mode.into(),
        )]));
        assert_vector_matches(&search_table, 18, expected).await;
    }
    let changed = evolve(&table, vec![change_type(decimal(19))]).await;
    assert_vector_matches(&changed, 19, vec![1, 5]).await;
}

async fn assert_vector_matches(table: &Table, precision: u32, expected: Vec<u64>) {
    let mut search = table.new_vector_search_builder();
    search.with_vector_column("embedding");
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    search
        .with_filter(equal(table, decimal_literal(0, precision)))
        .with_query_vector(vec![1., 0.])
        .with_limit(8);
    let direct = search.execute().await.unwrap();
    let split = search.new_read().unwrap().read(plan).await.unwrap();
    for (path, result) in [("direct", direct), ("split", split)] {
        let mut ids = result.row_ids().unwrap().row_ids.clone();
        ids.sort_unstable();
        assert_eq!(ids, expected, "{path}");
    }
}
