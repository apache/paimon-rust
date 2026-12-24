// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use arrow_array::{types::Float32Type, ArrayRef, Int32Array, ListArray, RecordBatch};
use paimon::catalog::{Catalog, FileSystemCatalog, Identifier};
use paimon::spec::{
    ArrayType, BigIntType, DataEvolutionIndexSourceMeta, DataType, Datum, FloatType, IndexFileMeta,
    IndexManifest, IntType, Predicate, PredicateBuilder, Schema, SchemaChange, VarCharType,
};
use paimon::table::{SearchScanSplit, Table};
use paimon::Options;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

#[path = "../testdata/centroid/mod.rs"]
mod java_fixture;

fn catalog(warehouse: &Path) -> FileSystemCatalog {
    let mut options = Options::new();
    options.set("warehouse", warehouse.to_str().unwrap());
    FileSystemCatalog::new(options).unwrap()
}

async fn index_files(table: &Table, column: &str) -> Vec<IndexFileMeta> {
    let field = table
        .schema()
        .fields()
        .iter()
        .find(|f| f.name() == column)
        .unwrap();
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    IndexManifest::read(
        table.file_io(),
        &manager.manifest_path(snapshot.index_manifest().unwrap()),
    )
    .await
    .unwrap()
    .into_iter()
    .filter_map(|entry| {
        let file = entry.index_file;
        (file.global_index_meta.as_ref()?.index_field_id == field.id()).then_some(file)
    })
    .collect()
}

fn descriptor(file: &IndexFileMeta) -> &[u8] {
    let bytes = file
        .global_index_meta
        .as_ref()
        .unwrap()
        .index_meta
        .as_deref()
        .unwrap();
    assert_eq!(&bytes[..8], b"PAIMCENT");
    assert_eq!(bytes[8], 1);
    bytes
}

async fn search(
    table: &Table,
    column: &str,
    filter: Option<Predicate>,
    candidates_factor: usize,
) -> Vec<u64> {
    let mut query = table.new_vector_search_builder();
    query
        .with_vector_column(column)
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(1)
        .with_options(HashMap::from([
            ("centroid.nprobe".into(), "2".into()),
            ("ivf.nprobe".into(), "64".into()),
            (
                "vector-index.post-filter.candidates-factor".into(),
                candidates_factor.to_string(),
            ),
        ]));
    if let Some(filter) = filter {
        query.with_filter(filter);
    }
    let plan = query.new_scan().unwrap().plan().await.unwrap();
    assert!(plan
        .splits()
        .iter()
        .all(|split| !matches!(split, SearchScanSplit::Raw { .. })));
    query
        .new_read()
        .unwrap()
        .read(plan)
        .await
        .unwrap()
        .row_ids()
        .unwrap()
        .row_ids
        .clone()
}

#[tokio::test]
async fn reads_java_centroid_manifest_and_field_bitmaps_across_schema_evolution() {
    let fixture = java_fixture::unpack();
    let catalog = catalog(&fixture.path().join("warehouse"));
    let identifier = Identifier::new("test", "centroid_bitmap");
    let table = catalog.get_table(&identifier).await.unwrap();
    let files = index_files(&table, "v").await;
    assert_eq!(files.len(), 5);
    let empty_router = files
        .iter()
        .find(|file| descriptor(file)[9] == b'R' && file.file_size == 0)
        .unwrap();
    assert_eq!(&descriptor(empty_router)[10..], b"\0\0\0\0l2");
    assert!(table
        .file_io()
        .exists(&format!(
            "{}/index/{}",
            table.location().trim_end_matches('/'),
            empty_router.file_name
        ))
        .await
        .unwrap());
    let router = files
        .iter()
        .find(|file| descriptor(file)[9] == b'R' && file.file_size > 0)
        .unwrap();
    assert_eq!(&descriptor(router)[10..14], &2i32.to_be_bytes());
    let mut shards = files.iter().filter(|file| descriptor(file)[9] == b'S');
    let shard = shards.next().unwrap();
    assert!(shards.next().is_none());
    assert_eq!(shard.row_count, 4);
    assert_eq!(&descriptor(shard)[14..], &1i32.to_be_bytes());
    let bitmaps = files
        .iter()
        .filter(|file| descriptor(file)[9] == b'B')
        .map(|file| {
            (
                i32::from_be_bytes(descriptor(file)[10..14].try_into().unwrap()),
                file,
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(bitmaps.keys().copied().collect::<Vec<_>>(), [0, 2]);
    assert!(bitmaps
        .values()
        .all(|file| file.row_count == 4 && descriptor(file).len() > 14));
    let bitmap = bitmaps.get(&2).unwrap();
    let bitmap_meta = bitmap.global_index_meta.as_ref().unwrap();
    assert_eq!(
        bitmap_meta.extra_field_ids.as_deref(),
        Some([0, 2].as_slice())
    );
    let source =
        DataEvolutionIndexSourceMeta::deserialize(bitmap_meta.source_meta.as_deref().unwrap())
            .unwrap();
    assert_eq!(source.source_schema_id(), 1);
    assert_eq!(source.source_schema_id(), table.schema().id());

    // With one candidate, post-filtering the unfiltered hit cannot pass either predicate.
    assert_eq!(search(&table, "v", None, 1).await, [0]);
    let predicates = PredicateBuilder::new(table.schema().fields());
    assert_eq!(
        search(
            &table,
            "v",
            Some(predicates.equal("status", Datum::Int(9)).unwrap()),
            1,
        )
        .await,
        [1]
    );
    assert_eq!(
        search(&table, "v", Some(predicates.is_null("status").unwrap()), 1).await,
        [2]
    );
    let filter = Predicate::or(vec![
        predicates.equal("id", Datum::Int(1)).unwrap(),
        predicates.is_null("status").unwrap(),
    ]);
    assert_eq!(search(&table, "v", Some(filter), 1).await, [1]);

    catalog
        .alter_table(
            &identifier,
            vec![SchemaChange::update_column_type(
                "status".into(),
                DataType::BigInt(BigIntType::new()),
            )],
            false,
        )
        .await
        .unwrap();
    let evolved = catalog.get_table(&identifier).await.unwrap();
    assert!(evolved.schema().id() > source.source_schema_id());
    table
        .file_io()
        .delete_file(&format!(
            "{}/index/{}",
            table.location().trim_end_matches('/'),
            bitmap.file_name
        ))
        .await
        .unwrap();
    let filter = PredicateBuilder::new(evolved.schema().fields())
        .equal("status", Datum::Long(9))
        .unwrap();
    assert_eq!(search(&evolved, "v", Some(filter), 8).await, [1]);
    assert_eq!(
        evolved
            .new_global_index_drop_builder()
            .with_index_column("v")
            .with_index_type("ivf-flat")
            .execute()
            .await
            .unwrap(),
        5
    );
}

#[tokio::test]
async fn reads_java_centroid_metrics_and_ivf_pq_geometry() {
    let fixture = java_fixture::unpack();
    let table = catalog(&fixture.path().join("warehouse"))
        .get_table(&Identifier::new("test", "centroid_metrics"))
        .await
        .unwrap();
    for (column, metric, metric_code, expected) in [
        ("pq", b"l2".as_slice(), 0u32, 0),
        ("cos", b"cosine".as_slice(), 2, 0),
        ("ip", b"inner_product".as_slice(), 1, 1),
    ] {
        let files = index_files(&table, column).await;
        let router = files
            .iter()
            .find(|file| descriptor(file)[9] == b'R')
            .unwrap();
        assert_eq!(&descriptor(router)[14..], metric);
        let native = table
            .file_io()
            .new_input(&format!(
                "{}/index/{}",
                table.location().trim_end_matches('/'),
                router.file_name
            ))
            .unwrap()
            .read()
            .await
            .unwrap();
        assert_eq!(&native[..8], b"PVROUT01");
        assert_eq!(&native[16..20], &metric_code.to_le_bytes());
        let mut populated = 0;
        for shard in files
            .iter()
            .filter(|file| descriptor(file)[9] == b'S' && file.row_count > 0)
        {
            populated += 1;
            if column == "pq" {
                assert_eq!(&descriptor(shard)[14..], &64i32.to_be_bytes());
            } else {
                assert_eq!(descriptor(shard).len(), 14);
            }
        }
        assert!(populated > 0);
        assert_eq!(search(&table, column, None, 8).await, [expected]);
    }
}

#[tokio::test]
async fn reads_and_extends_java_appended_centroid_shards_and_batch_bitmaps() {
    let warehouse = tempfile::tempdir().unwrap();
    let fixture = include_bytes!("../testdata/centroid/centroid-shard-batches-java.tar.gz");
    let decoder = flate2::read::GzDecoder::new(fixture.as_slice());
    tar::Archive::new(decoder).unpack(warehouse.path()).unwrap();
    let table = catalog(warehouse.path())
        .get_table(&Identifier::new("test", "centroid_shard_batches"))
        .await
        .unwrap();
    let files = index_files(&table, "v").await;
    let mut ranges = Vec::new();
    let mut appended_roles = Vec::new();
    for file in &files {
        let meta = file.global_index_meta.as_ref().unwrap();
        let header = descriptor(file);
        let offset = i64::from_be_bytes(header[14..22].try_into().unwrap());
        let size = i64::from_be_bytes(header[22..30].try_into().unwrap());
        if header[9] == b'R' {
            assert_eq!((offset, size), (0, 0));
            ranges.push((meta.row_range_start, meta.row_range_end));
        } else if offset == 3 {
            assert_eq!((meta.row_range_start, meta.row_range_end, size), (1, 5, 1));
            appended_roles.push(header[9]);
        }
    }
    ranges.sort_unstable();
    assert_eq!(ranges, [(1, 5), (7, 7)]);
    appended_roles.sort_unstable();
    assert_eq!(appended_roles, [b'B', b'B', b'S']);

    let predicates = PredicateBuilder::new(table.schema().fields());
    let tag = |value: &str| {
        predicates
            .equal("tag", Datum::String(value.into()))
            .unwrap()
    };
    let before_delete = table.snapshot_manager().get_snapshot(9).await.unwrap();
    let historical = table
        .copy_with_time_travel_strict(
            [("scan.snapshot-id".into(), before_delete.id().to_string())].into(),
        )
        .await
        .unwrap();
    assert_eq!(search(&historical, "v", Some(tag("new")), 1).await, [4]);
    assert!(search(&table, "v", Some(tag("new")), 1).await.is_empty());
    assert_eq!(search(&table, "v", Some(tag("old")), 1).await, [2]);
    let gap = Predicate::and(vec![
        tag("separate"),
        predicates.equal("tier", Datum::Int(9)).unwrap(),
    ]);
    assert_eq!(search(&table, "v", Some(gap), 1).await, [7]);

    let new_row = RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(vec![8])) as ArrayRef),
        ("v", vectors([Some([1.0, 0.0])])),
        (
            "tag",
            Arc::new(arrow_array::StringArray::from(vec!["rust"])) as ArrayRef,
        ),
        ("p", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
        ("tier", Arc::new(Int32Array::from(vec![9])) as ArrayRef),
    ])
    .unwrap();
    append(&table, "rust-extends-java-centroid", new_row).await;
    let mut build = table.new_global_index_build_builder();
    build.with_index_column("v").with_index_type("ivf-flat");
    assert_eq!(build.append_shards().await.unwrap(), 3);
    let active = index_files(&table, "v").await;
    for previous in files {
        assert!(active
            .iter()
            .any(|file| file.file_name == previous.file_name));
    }
    let rust = Predicate::and(vec![
        tag("rust"),
        predicates.equal("tier", Datum::Int(9)).unwrap(),
    ]);
    assert_eq!(search(&table, "v", Some(rust), 1).await, [8]);

    // Reuse the Java-written tier Bitmaps to populate Full Text across
    // disjoint ranges, including the batch whose vector was deleted.
    let fields = |json: &str| HashMap::from([("extra_fields".into(), json.into())]);
    build.with_options(fields(r#"{"tag":"bitmap"}"#));
    assert_eq!(build.drop_fields().await.unwrap(), 4);
    build.with_options(fields(r#"{"tag":"full-text"}"#));
    assert_eq!(build.add_fields().await.unwrap(), 4);
    for (term, expected) in [
        ("new", vec![]),
        ("old", vec![2]),
        ("separate", vec![7]),
        ("rust", vec![8]),
    ] {
        let filter = predicates.match_any("tag", term).unwrap();
        assert_eq!(search(&table, "v", Some(filter), 1).await, expected);
    }
}

fn vectors(rows: impl IntoIterator<Item = Option<[f32; 2]>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(
        rows.into_iter()
            .map(|row| row.map(|v| v.into_iter().map(Some))),
    ))
}

async fn append(table: &Table, commit_user: &str, batch: RecordBatch) {
    let builder = table
        .new_write_builder()
        .with_commit_user(commit_user)
        .unwrap();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    builder
        .new_commit()
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
}

async fn build(
    table: &Table,
    column: &str,
    kind: &str,
    metric: &str,
    nlist: &str,
    extra: &[(&str, &str)],
) {
    let mut options = HashMap::from([
        (format!("{kind}.sharding"), "centroid".into()),
        (format!("{kind}.dimension"), "2".into()),
        (format!("{kind}.metric"), metric.into()),
        (
            format!("{kind}.centroid.nlist"),
            if column == "pq" { "1" } else { "2" }.into(),
        ),
        (format!("{kind}.nlist"), nlist.into()),
        (format!("{kind}.train.sample-ratio"), "1".into()),
    ]);
    options.extend(
        extra
            .iter()
            .map(|(key, value)| ((*key).into(), (*value).into())),
    );
    let mut build = table.new_global_index_build_builder();
    build.with_index_column(column).with_index_type(kind);
    if column == "v" {
        // The all-null partition can only carry a vector router.
        let p = PredicateBuilder::new(table.schema().fields());
        let mut empty = table.new_global_index_build_builder();
        let mut vector_only = options.clone();
        vector_only.remove("extra_fields");
        empty
            .with_index_column(column)
            .with_index_type(kind)
            .with_options(vector_only)
            .with_partition_filter(p.equal("p", Datum::Int(1)).unwrap())
            .unwrap();
        assert_eq!(empty.execute().await.unwrap(), 1);
        build
            .with_partition_filter(p.equal("p", Datum::Int(0)).unwrap())
            .unwrap();
    }
    assert!(build.with_options(options).execute().await.unwrap() > 0);
}

#[tokio::test]
#[ignore = "writes the companion Java test warehouse"]
async fn write_rust_centroid_warehouse() {
    let directory = std::env::var("PAIMON_RUST_CENTROID_FIXTURE").unwrap();
    let catalog = catalog(Path::new(&directory));
    catalog
        .create_database("test", true, HashMap::new())
        .await
        .unwrap();
    let options = || {
        Schema::builder()
            .option("bucket", "-1")
            .option("row-tracking.enabled", "true")
            .option("data-evolution.enabled", "true")
            .option("file.format", "parquet")
            .option("write-only", "true")
            .option("vector-index.search-mode", "detail")
            .option("global-index.column-update-action", "THROW_ERROR")
    };
    let integer = || DataType::Int(IntType::new());
    let vector = || DataType::Array(ArrayType::new(DataType::Float(FloatType::new())));

    let bitmap = Identifier::new("test", "centroid_bitmap");
    catalog
        .create_table(
            &bitmap,
            options()
                .column("id", integer())
                .column("v", vector())
                .column("status", integer())
                .column("p", integer())
                .partition_keys(["p"])
                .build()
                .unwrap(),
            false,
        )
        .await
        .unwrap();
    catalog
        .alter_table(
            &bitmap,
            vec![SchemaChange::add_column(
                "note".into(),
                DataType::VarChar(VarCharType::string_type()),
            )],
            false,
        )
        .await
        .unwrap();
    let bitmap = catalog.get_table(&bitmap).await.unwrap();
    append(
        &bitmap,
        "populated",
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![0, 1, 2, 3])) as ArrayRef,
            ),
            ("v", vectors([Some([1.0, 0.0]); 4])),
            (
                "status",
                Arc::new(Int32Array::from(vec![Some(0), Some(9), None, Some(0)])) as ArrayRef,
            ),
            ("p", Arc::new(Int32Array::from(vec![0; 4])) as ArrayRef),
            (
                "note",
                Arc::new(arrow_array::StringArray::from(vec![None::<&str>; 4])) as ArrayRef,
            ),
        ])
        .unwrap(),
    )
    .await;
    append(
        &bitmap,
        "all-null",
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![4])) as ArrayRef),
            ("v", vectors([None])),
            ("status", Arc::new(Int32Array::from(vec![9])) as ArrayRef),
            ("p", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
            (
                "note",
                Arc::new(arrow_array::StringArray::from(vec![None::<&str>])) as ArrayRef,
            ),
        ])
        .unwrap(),
    )
    .await;
    build(
        &bitmap,
        "v",
        "ivf-flat",
        "l2",
        "1",
        &[("extra_fields", r#"{"status":"bitmap"}"#)],
    )
    .await;

    let metrics = Identifier::new("test", "centroid_metrics");
    catalog
        .create_table(
            &metrics,
            options()
                .column("id", integer())
                .column("pq", vector())
                .column("cos", vector())
                .column("ip", vector())
                .build()
                .unwrap(),
            false,
        )
        .await
        .unwrap();
    let metrics = catalog.get_table(&metrics).await.unwrap();
    let values = vectors((0..512).map(|i| {
        Some(match i {
            0 => [1.0, 0.0],
            1 => [10.0, 0.1],
            _ => [0.0, 100.0 + i as f32],
        })
    }));
    append(
        &metrics,
        "vectors",
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from_iter_values(0..512)) as ArrayRef,
            ),
            ("pq", Arc::clone(&values)),
            ("cos", Arc::clone(&values)),
            ("ip", values),
        ])
        .unwrap(),
    )
    .await;
    build(
        &metrics,
        "pq",
        "ivf-pq",
        "l2",
        "64",
        &[("ivf-pq.pq.m", "1")],
    )
    .await;
    build(&metrics, "cos", "ivf-flat", "cosine", "1", &[]).await;
    build(&metrics, "ip", "ivf-flat", "inner_product", "1", &[]).await;
}
