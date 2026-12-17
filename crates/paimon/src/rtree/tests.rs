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

use super::format::{checksum, page_bytes, FOOTER_SIZE};
use super::*;
use crate::btree::test_util::{BytesFileRead, VecFileWrite};
use crate::io::FileWrite;
use bytes::Bytes;
use rand::{Rng, SeedableRng};
use roaring::RoaringTreemap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
struct Output(Arc<Mutex<Vec<VecFileWrite>>>);

#[async_trait::async_trait]
impl RTreeOutput for Output {
    async fn create(&mut self) -> std::io::Result<(String, Box<dyn FileWrite>)> {
        let output = VecFileWrite::new();
        let mut files = self.0.lock().unwrap();
        let name = format!("rtree-{}", files.len());
        files.push(output.clone());
        Ok((name, Box::new(output)))
    }
}

fn point(x: f64, y: f64) -> Vec<u8> {
    let mut bytes = vec![1];
    bytes.extend_from_slice(&1_u32.to_le_bytes());
    bytes.extend_from_slice(&x.to_le_bytes());
    bytes.extend_from_slice(&y.to_le_bytes());
    bytes
}

fn line(bounds: BoundingBox) -> Vec<u8> {
    let mut bytes = vec![1];
    bytes.extend_from_slice(&2_u32.to_le_bytes());
    bytes.extend_from_slice(&2_u32.to_le_bytes());
    for value in bounds.coordinates {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    bytes
}

fn options_with_page_size(page_size: usize) -> RTreeIndexOptions {
    RTreeIndexOptions {
        block_size: page_bytes(page_size),
        ..Default::default()
    }
}

fn reader(
    output: &Output,
    meta: &[RTreeFileMeta],
    total_rows: u64,
    cache: Arc<RTreePageCache>,
) -> RTreeIndexReader {
    let bodies = output.0.lock().unwrap();
    let sources = meta
        .iter()
        .enumerate()
        .map(|(index, meta)| RTreeFileSource {
            meta: meta.clone(),
            reader: Arc::new(BytesFileRead(Bytes::from(bodies[index].to_vec()))),
        })
        .collect();
    RTreeIndexReader::new(sources, total_rows, cache, 1024 * 1024).unwrap()
}

#[tokio::test]
async fn randomized_partitions_match_independent_scan() {
    let mut random = rand::rngs::StdRng::seed_from_u64(20261117);
    let mut values = Vec::new();
    for _ in 0..513 {
        let x = random.gen_range(-100.0..100.0);
        let y = random.gen_range(-100.0..100.0);
        values.push(
            BoundingBox::new(
                x,
                y,
                x + random.gen_range(0.0..30.0),
                y + random.gen_range(0.0..30.0),
            )
            .unwrap(),
        );
    }
    for capacity in [2, 3, 16, 256] {
        let output = Output::default();
        let mut meta = Vec::new();
        for (shard, rows) in values.chunks(37).enumerate() {
            let mut writer =
                RTreeIndexWriter::new(output.clone(), options_with_page_size(capacity)).unwrap();
            for (index, bounds) in rows.iter().enumerate() {
                let id = (shard * 37 + index) as u64 * 17 + (1 << 33);
                writer.write(Some(&line(*bounds)), id).await.unwrap();
            }
            meta.push(writer.finish().await.unwrap().unwrap());
        }
        assert_eq!(meta.len(), 14);
        let reader = reader(
            &output,
            &meta,
            (1 << 33) + 513 * 17,
            Arc::new(RTreePageCache::new(4096)),
        );
        for _ in 0..64 {
            let x = random.gen_range(-150.0..150.0);
            let y = random.gen_range(-150.0..150.0);
            let query = BoundingBox::new(x, y, x + 30.0, y + 40.0).unwrap();
            let expected: RoaringTreemap = values
                .iter()
                .enumerate()
                .filter_map(|(index, value)| {
                    let [min_x, min_y, max_x, max_y] = value.coordinates;
                    (min_x <= query.max_x()
                        && max_x >= query.min_x()
                        && min_y <= query.max_y()
                        && max_y >= query.min_y())
                    .then_some(index as u64 * 17 + (1 << 33))
                })
                .collect();
            assert_eq!(reader.query(query).await.unwrap(), expected);
        }
    }
}

#[tokio::test]
async fn null_empty_touching_and_sparse_rows() {
    let output = Output::default();
    let mut writer = RTreeIndexWriter::new(output.clone(), options_with_page_size(2)).unwrap();
    writer.write(None, 4).await.unwrap();
    writer
        .write(Some(&point(f64::NAN, f64::NAN)), 12)
        .await
        .unwrap();
    writer.write(Some(&point(1.0, 1.0)), 1 << 40).await.unwrap();
    let files = [writer.finish().await.unwrap().unwrap()];
    assert_eq!(files[0].row_count, 3);
    let reader = reader(
        &output,
        &files,
        (1 << 40) + 1,
        Arc::new(RTreePageCache::new(0)),
    );
    assert_eq!(
        reader
            .query_nulls(true)
            .await
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![4]
    );
    assert_eq!(
        reader
            .query_nulls(false)
            .await
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![12, 1 << 40]
    );
    assert_eq!(
        reader
            .query(BoundingBox::new(0.0, 0.0, 1.0, 1.0).unwrap())
            .await
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![1 << 40]
    );
    assert!(writer.write(None, 20).await.is_err());
    assert!(writer.finish().await.is_err());
}

fn fixture(text: &str) -> Vec<u8> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(text.trim())
        .unwrap()
}

fn fixture_meta(body: &[u8], rows: u64) -> RTreeFileMeta {
    RTreeFileMeta {
        name: "fixture".into(),
        footer: body[body.len() - FOOTER_SIZE..].try_into().unwrap(),
        file_size: body.len() as u64,
        row_count: rows,
    }
}

fn open_fixture(body: Vec<u8>, rows: u64, total: u64) -> std::io::Result<RTreeIndexReader> {
    let source = RTreeFileSource {
        meta: fixture_meta(&body, rows),
        reader: Arc::new(BytesFileRead(body.into())),
    };
    RTreeIndexReader::new(vec![source], total, Arc::new(RTreePageCache::new(0)), 4096)
}

#[tokio::test]
async fn interleaved_children_follow_explicit_page_ids() {
    let body = fixture(include_str!("../../testdata/rtree/interleaved-v1.b64"));
    let index = open_fixture(body.clone(), 8, 8).unwrap();
    let query = BoundingBox::new(0.0, 0.0, 3.0, 0.0).unwrap();
    assert_eq!(index.query(query).await.unwrap(), (0..4).collect());
    for (at, child) in [(40, 0_u64), (40, 6), (80, 2)] {
        // A child at the wrong level, a cycle, or a second reference to the same child.
        let mut bad = body.clone();
        let root = &mut bad[6 * 92..7 * 92];
        root[at..at + 8].copy_from_slice(&child.to_be_bytes());
        super::format::checksum(root);
        assert!(open_fixture(bad, 8, 8).unwrap().query(query).await.is_err());
    }
}

#[tokio::test]
async fn maximum_signed_row_domain() {
    let max = i64::MAX as u64;
    let output = Output::default();
    let mut writer = RTreeIndexWriter::new(output.clone(), RTreeIndexOptions::default()).unwrap();
    assert!(writer.write(None, max).await.is_err());
    writer.write(None, max - 1).await.unwrap();
    let meta = writer.finish().await.unwrap().unwrap();
    let body = output.0.lock().unwrap()[0].to_vec();
    assert_eq!(Metadata::parse(&meta, max).unwrap().non_null_block_size, 0);
    assert!(open_fixture(body.clone(), 1, max - 1).is_err());
    assert!(open_fixture(body.clone(), 1, max + 1).is_err());
    let index = open_fixture(body, 1, max).unwrap();
    assert_eq!(
        index
            .query_nulls(true)
            .await
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![max - 1]
    );
    assert!(index.query_nulls(false).await.unwrap().is_empty());
}

#[tokio::test]
async fn corrupt_metadata_footer_pages_and_rows_are_rejected() {
    for kind in 0..5 {
        let output = Output::default();
        let mut writer = RTreeIndexWriter::new(output.clone(), options_with_page_size(2)).unwrap();
        writer.write(Some(&point(1.0, 2.0)), 0).await.unwrap();
        writer.write(None, 1).await.unwrap();
        let mut meta = writer.finish().await.unwrap().unwrap();
        let mut body = output.0.lock().unwrap()[0].to_vec();
        let footer_start = body.len() - FOOTER_SIZE;
        if kind == 0 {
            meta.footer[12] ^= 1;
        } else if kind == 1 {
            body[footer_start + 20] ^= 1;
        } else if kind == 2 {
            body[88] ^= 1;
        } else if kind == 3 {
            body[footer_start - 1] ^= 1;
        } else {
            body.truncate(body.len() - 1);
        }
        struct Truncated(Bytes);
        #[async_trait::async_trait]
        impl crate::io::FileRead for Truncated {
            async fn read(&self, range: std::ops::Range<u64>) -> crate::Result<Bytes> {
                let start = (range.start as usize).min(self.0.len());
                let end = (range.end as usize).min(self.0.len());
                Ok(self.0.slice(start..end))
            }
        }
        let sources = vec![RTreeFileSource {
            meta,
            reader: Arc::new(Truncated(Bytes::from(body))),
        }];
        let reader = RTreeIndexReader::new(sources, 2, Arc::new(RTreePageCache::new(0)), 4096);
        if kind == 0 {
            assert!(reader.is_err());
        } else if kind != 3 {
            assert!(reader
                .unwrap()
                .query(BoundingBox::new(0.0, 0.0, 3.0, 3.0).unwrap())
                .await
                .is_err());
        } else {
            let reader = reader.unwrap();
            assert_eq!(reader.query_nulls(true).await.unwrap().len(), 1);
            assert!(reader.query_nulls(false).await.is_err());
        }
    }
}

#[test]
fn wkb_endian_collections_and_invalid_input() {
    assert!(BoundingBox::from_wkb(&point(f64::NAN, f64::NAN))
        .unwrap()
        .is_empty());
    let mut big = vec![0];
    big.extend_from_slice(&1_u32.to_be_bytes());
    big.extend_from_slice(&(-2_f64).to_be_bytes());
    big.extend_from_slice(&3_f64.to_be_bytes());
    let mut collection = vec![1];
    collection.extend_from_slice(&7_u32.to_le_bytes());
    collection.extend_from_slice(&2_u32.to_le_bytes());
    collection.extend_from_slice(&big);
    collection.extend_from_slice(&point(4.0, -1.0));
    assert_eq!(
        BoundingBox::from_wkb(&collection).unwrap().coordinates,
        [-2.0, -1.0, 4.0, 3.0]
    );
    for value in [
        point(f64::NAN, 1.0),
        point(f64::INFINITY, 1.0),
        vec![2, 0, 0, 0, 1],
    ] {
        assert!(BoundingBox::from_wkb(&value).is_err());
    }
    let mut trailing = point(1.0, 2.0);
    trailing.push(0);
    assert!(BoundingBox::from_wkb(&trailing).is_err());
    assert!(BoundingBox::from_wkb(&collection[..collection.len() - 1]).is_err());
}

#[test]
fn block_size_matches_java_and_rejects_invalid_sizes() {
    assert_eq!(RTreeIndexOptions::default().page_size().unwrap(), 1638);
    for block_size in [91, i32::MAX as usize + 1] {
        assert!(RTreeIndexWriter::new(
            Output::default(),
            RTreeIndexOptions {
                block_size,
                ..Default::default()
            }
        )
        .is_err());
    }
}

#[tokio::test]
async fn java_multilevel_hilbert_fixture_is_byte_identical() {
    let golden = fixture(include_str!("../../testdata/rtree/mixed-v1.b64"));
    let output = Output::default();
    // Force disk runs while sorting the same envelopes as Java's normalized extractor.
    let mut writer = RTreeIndexWriter::new(
        output.clone(),
        RTreeIndexOptions {
            write_buffer_size: 256,
            ..options_with_page_size(3)
        },
    )
    .unwrap();
    for i in 0..64_u64 {
        let value = if i.is_multiple_of(7) {
            None
        } else if i.is_multiple_of(11) {
            Some(point(f64::NAN, f64::NAN))
        } else {
            Some(point((i % 9) as f64 - 4.0, (i * i % 13) as f64 - 6.0))
        };
        writer
            .write(value.as_deref(), (1 << 33) + i * 13)
            .await
            .unwrap();
    }
    let file = writer.finish().await.unwrap().unwrap();
    assert_eq!(output.0.lock().unwrap()[0].to_vec(), golden);
    assert_eq!(file.file_size, golden.len() as u64);
    let index = open_fixture(golden, 64, (1 << 33) + 64 * 13).unwrap();
    let ids = |p: fn(u64) -> bool| -> RoaringTreemap {
        (0..64)
            .filter(|&i| p(i))
            .map(|i| (1 << 33) + i * 13)
            .collect()
    };
    assert_eq!(
        index
            .query(BoundingBox::new(-4.0, -6.0, 4.0, 6.0).unwrap())
            .await
            .unwrap(),
        ids(|i| !i.is_multiple_of(7) && !i.is_multiple_of(11))
    );
    assert_eq!(
        index.query_nulls(true).await.unwrap(),
        ids(|i| i.is_multiple_of(7))
    );
    assert_eq!(
        index.query_nulls(false).await.unwrap(),
        ids(|i| !i.is_multiple_of(7))
    );
}

#[tokio::test]
async fn row_blocks_read_exact_ranges_and_reject_unknown_versions() {
    let golden = fixture(include_str!("../../testdata/rtree/mixed-v1.b64"));
    // 26 pages of 132 bytes, 10 nulls and 54 non-nulls.
    let rows = 26 * 132;
    struct Ranges {
        data: Bytes,
        calls: Mutex<Vec<std::ops::Range<u64>>>,
    }
    #[async_trait::async_trait]
    impl crate::io::FileRead for Ranges {
        async fn read(&self, r: std::ops::Range<u64>) -> crate::Result<Bytes> {
            self.calls.lock().unwrap().push(r.clone());
            Ok(self.data.slice(r.start as usize..r.end as usize))
        }
    }
    let total = (1 << 33) + 64 * 13;
    let data = Arc::new(Ranges {
        data: golden.clone().into(),
        calls: Mutex::default(),
    });
    let meta = fixture_meta(&golden, 64);
    let footer_start = meta.file_size - FOOTER_SIZE as u64;
    let non_null_start = rows + Metadata::parse(&meta, total).unwrap().null_block_size as u64;
    let source = RTreeFileSource {
        meta,
        reader: data.clone(),
    };
    let index =
        RTreeIndexReader::new(vec![source], total, Arc::new(RTreePageCache::new(0)), 4096).unwrap();
    let nulls = index.query_nulls(true).await.unwrap();
    index.query_nulls(false).await.unwrap();
    assert_eq!(index.query_nulls(true).await.unwrap(), nulls);
    assert_eq!(
        *data.calls.lock().unwrap(),
        vec![
            footer_start..golden.len() as u64,
            rows..non_null_start,
            non_null_start..footer_start,
        ]
    );

    for version in [0_u32, 2] {
        let mut bad = golden.clone();
        let footer = &mut bad[footer_start as usize..];
        footer[4..8].copy_from_slice(&version.to_be_bytes());
        checksum(footer);
        assert!(open_fixture(bad, 64, total).is_err());
    }
}

#[tokio::test]
async fn cancelled_or_failed_block_reads_are_retried() {
    use std::ops::Range;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct RetryRead {
        bytes: Bytes,
        retry_offset: u64,
        attempts: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl crate::io::FileRead for RetryRead {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            if range.start == self.retry_offset {
                match self.attempts.fetch_add(1, Ordering::Relaxed) {
                    0 => return std::future::pending().await,
                    1 => return Ok(Bytes::new()),
                    _ => {}
                }
            }
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }
    }

    let body = fixture(include_str!("../../testdata/rtree/mixed-v1.b64"));
    let total = (1 << 33) + 64 * 13;
    let meta = fixture_meta(&body, 64);
    let rows_offset = Metadata::parse(&meta, total).unwrap().rows_offset();
    for retry_offset in [meta.file_size - FOOTER_SIZE as u64, rows_offset] {
        let input = Arc::new(RetryRead {
            bytes: body.clone().into(),
            retry_offset,
            attempts: AtomicUsize::new(0),
        });
        let reader = RTreeIndexReader::new(
            vec![RTreeFileSource {
                meta: meta.clone(),
                reader: input.clone(),
            }],
            total,
            Arc::new(RTreePageCache::new(0)),
            4096,
        )
        .unwrap();
        let mut cancelled = Box::pin(reader.query_nulls(true));
        assert!(futures::poll!(&mut cancelled).is_pending());
        drop(cancelled);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            assert_eq!(
                reader.query_nulls(true).await.unwrap_err().to_string(),
                "Truncated R-tree read"
            );
            for _ in 0..2 {
                assert_eq!(reader.query_nulls(true).await.unwrap().len(), 10);
            }
        })
        .await
        .unwrap();
        assert_eq!(input.attempts.load(Ordering::Relaxed), 3);
    }
}

#[tokio::test]
async fn unordered_source_ids_must_be_unique_within_each_file() {
    for last in [3, 5] {
        let output = Output::default();
        let mut writer =
            RTreeIndexWriter::new(output.clone(), RTreeIndexOptions::default()).unwrap();
        writer.write(None, 5).await.unwrap();
        writer.write(Some(&point(0.0, 0.0)), last).await.unwrap();
        if last == 5 {
            assert!(writer
                .finish()
                .await
                .unwrap_err()
                .to_string()
                .contains("Duplicate"));
            assert!(output.0.lock().unwrap().is_empty());
        } else {
            let files = [writer.finish().await.unwrap().unwrap()];
            let index = reader(&output, &files, 6, Arc::new(RTreePageCache::new(0)));
            assert_eq!(
                index
                    .query_nulls(false)
                    .await
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                vec![3]
            );
        }
    }
}

#[tokio::test]
async fn empty_geometry_is_only_in_the_non_null_bitmap() {
    let output = Output::default();
    let mut empty = RTreeIndexWriter::new(output.clone(), RTreeIndexOptions::default()).unwrap();
    assert!(empty.finish().await.unwrap().is_none());
    assert!(output.0.lock().unwrap().is_empty());
    let mut writer = RTreeIndexWriter::new(output.clone(), RTreeIndexOptions::default()).unwrap();
    writer
        .write(Some(&point(f64::NAN, f64::NAN)), 0)
        .await
        .unwrap();
    let file = writer.finish().await.unwrap().unwrap();
    let meta = Metadata::parse(&file, 1).unwrap();
    assert_eq!((meta.pages, meta.null_block_size), (0, 0));
    let body = output.0.lock().unwrap()[0].to_vec();
    let index = open_fixture(body, 1, 1).unwrap();
    assert!(index
        .query(BoundingBox::new(0.0, 0.0, 1.0, 1.0).unwrap())
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        index
            .query_nulls(false)
            .await
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![0]
    );
}

#[tokio::test]
async fn null_bitmap_cardinality_can_exceed_a_signed_int() {
    let count = 1_u64 << 31;
    let mut bitmap = RoaringTreemap::new();
    bitmap.insert_range(0..count);
    bitmap.optimize();
    let mut body = Vec::new();
    bitmap.serialize_into(&mut body).unwrap();
    body.extend_from_slice(&[0; 4]);
    checksum(&mut body);
    let footer = Metadata {
        page_size: 2,
        items: 0,
        pages: 0,
        nulls: count,
        non_nulls: 0,
        first: 0,
        last: count - 1,
        bounds: BoundingBox::empty(),
        null_block_size: body.len(),
        non_null_block_size: 0,
    }
    .encode();
    body.extend_from_slice(&footer);
    let reader = open_fixture(body, count, count).unwrap();
    let rows = reader.query_nulls(true).await.unwrap();
    assert_eq!(rows.len(), count);
    assert_eq!(rows.max(), Some(count - 1));
    assert!(reader.query_nulls(false).await.unwrap().is_empty());
}

struct CountedRead {
    bytes: Bytes,
    reads: Arc<std::sync::atomic::AtomicUsize>,
}

#[tokio::test]
async fn shared_cache_does_not_retain_the_backing_file_of_range_slices() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct BackingFile {
        bytes: Vec<u8>,
        dropped: Arc<AtomicUsize>,
    }

    impl AsRef<[u8]> for BackingFile {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    impl Drop for BackingFile {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    let bytes = fixture(include_str!("../../testdata/rtree/mixed-v1.b64"));
    let meta = fixture_meta(&bytes, 64);
    let dropped = Arc::new(AtomicUsize::new(0));
    let file_size = bytes.len();
    let cache = Arc::new(RTreePageCache::new(file_size));
    let source = RTreeFileSource {
        meta,
        reader: Arc::new(CountedRead {
            bytes: Bytes::from_owner(BackingFile {
                bytes,
                dropped: dropped.clone(),
            }),
            reads: Arc::new(AtomicUsize::new(0)),
        }),
    };
    let reader =
        RTreeIndexReader::new(vec![source], (1 << 33) + 64 * 13, cache.clone(), 4096).unwrap();
    assert_eq!(reader.query_nulls(true).await.unwrap().len(), 10);
    assert_eq!(reader.query_nulls(false).await.unwrap().len(), 54);
    let bounds = BoundingBox::new(-4.0, -6.0, 4.0, 6.0).unwrap();
    assert_eq!(reader.query(bounds).await.unwrap().len(), 49);
    drop(reader);
    assert_eq!(dropped.load(Ordering::Relaxed), 1);
    assert_eq!(cache.cached_page_bytes(), file_size);
}

#[async_trait::async_trait]
impl crate::io::FileRead for CountedRead {
    fn cache_key(&self) -> Option<&str> {
        Some("counted.index")
    }

    async fn read(&self, range: std::ops::Range<u64>) -> crate::Result<Bytes> {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(self.bytes.slice(range.start as usize..range.end as usize))
    }
}

#[tokio::test]
async fn shared_cache_survives_reader_drop_and_obeys_byte_budget() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let output = Output::default();
    let mut writer = RTreeIndexWriter::new(output.clone(), options_with_page_size(256)).unwrap();
    for i in 0..1024 {
        writer.write(Some(&point(i as f64, 0.0)), i).await.unwrap();
    }
    let files = [writer.finish().await.unwrap().unwrap()];
    let body = Bytes::from(output.0.lock().unwrap()[0].to_vec());
    let cache = Arc::new(RTreePageCache::new(65536));
    let reads = Arc::new(AtomicUsize::new(0));
    for _ in 0..2 {
        let sources = vec![RTreeFileSource {
            meta: files[0].clone(),
            reader: Arc::new(CountedRead {
                bytes: body.clone(),
                reads: reads.clone(),
            }),
        }];
        let index = RTreeIndexReader::new(sources, 1024, cache.clone(), 4096).unwrap();
        assert_eq!(
            index
                .query(BoundingBox::new(0.0, 0.0, 1023.0, 0.0).unwrap())
                .await
                .unwrap()
                .len(),
            1024
        );
        assert!(cache.cached_page_bytes() <= 65536);
        assert_eq!(reads.load(Ordering::Relaxed), 6); // footer, root, four leaf pages
    }
    let small_cache = Arc::new(RTreePageCache::new(100));
    let index = reader(&output, &files, 1024, small_cache.clone());
    index
        .query(BoundingBox::new(0.0, 0.0, 1023.0, 0.0).unwrap())
        .await
        .unwrap();
    assert_eq!(small_cache.cached_page_bytes(), 0); // oversized pages are never retained
}

#[tokio::test]
async fn branch_pages_and_footer_survive_leaf_cache_pressure() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let output = Output::default();
    let mut writer = RTreeIndexWriter::new(output.clone(), options_with_page_size(4)).unwrap();
    for id in 0..16 {
        writer
            .write(Some(&point(id as f64, 0.0)), id)
            .await
            .unwrap();
    }
    let file = writer.finish().await.unwrap().unwrap();
    let cache = Arc::new(crate::io::index_cache::GlobalIndexCacheContext::new(
        4096, 0,
    ));
    let reads = Arc::new(AtomicUsize::new(0));
    let source = RTreeFileSource {
        meta: file,
        reader: Arc::new(CountedRead {
            bytes: output.0.lock().unwrap()[0].to_vec().into(),
            reads: reads.clone(),
        }),
    };
    let index = RTreeIndexReader::with_context(source, 16, &cache.context(), None).unwrap();
    assert_eq!(
        index
            .query(BoundingBox::new(0.0, 0.0, 15.0, 0.0).unwrap())
            .await
            .unwrap(),
        (0..16).collect()
    );
    let before = reads.load(Ordering::Relaxed);
    assert_eq!(
        index
            .query(BoundingBox::new(0.0, 0.0, 0.0, 0.0).unwrap())
            .await
            .unwrap(),
        [0].into_iter().collect()
    );
    assert_eq!(reads.load(Ordering::Relaxed) - before, 1);
    assert!(cache.metadata.retained_bytes() > 0);
    assert_eq!(cache.content.entries.retained_bytes(), 0);
}

#[tokio::test]
async fn empty_null_lookup_and_nonintersecting_bounds_do_not_read() {
    struct NoRead;
    #[async_trait::async_trait]
    impl crate::io::FileRead for NoRead {
        async fn read(&self, _: std::ops::Range<u64>) -> crate::Result<Bytes> {
            panic!("Unexpected index IO");
        }
    }
    let output = Output::default();
    let mut writer = RTreeIndexWriter::new(output, RTreeIndexOptions::default()).unwrap();
    writer.write(Some(&point(1.0, 1.0)), 0).await.unwrap();
    let file = writer.finish().await.unwrap().unwrap();
    let index = RTreeIndexReader::new(
        vec![RTreeFileSource {
            meta: file,
            reader: Arc::new(NoRead),
        }],
        1,
        Arc::new(RTreePageCache::new(0)),
        4096,
    )
    .unwrap();
    assert!(index.query_nulls(true).await.unwrap().is_empty());
    assert!(index
        .query(BoundingBox::new(2.0, 2.0, 3.0, 3.0).unwrap())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn disjoint_reads_have_bounded_parallelism_and_release_on_failure() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct ParallelRead {
        bytes: Bytes,
        barrier: tokio::sync::Barrier,
        started: AtomicUsize,
        active: Arc<AtomicUsize>,
        maximum: AtomicUsize,
        fail: bool,
    }
    struct Active(Arc<AtomicUsize>);
    impl Drop for Active {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    #[async_trait::async_trait]
    impl crate::io::FileRead for ParallelRead {
        async fn read(&self, range: std::ops::Range<u64>) -> crate::Result<Bytes> {
            let running = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            let _active = Active(self.active.clone());
            self.maximum.fetch_max(running, Ordering::SeqCst);
            if range.start < 1024 * 172 {
                let started = self.started.fetch_add(1, Ordering::SeqCst);
                if started < 4 {
                    self.barrier.wait().await;
                }
                if self.fail && started == 0 {
                    return Err(crate::Error::DataInvalid {
                        message: "injected read failure".into(),
                        source: None,
                    });
                }
            }
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }
    }
    for fail in [false, true] {
        let output = Output::default();
        let mut writer = RTreeIndexWriter::new(output.clone(), options_with_page_size(4)).unwrap();
        for y in 0..64_u64 {
            for x in 0..64_u64 {
                writer
                    .write(Some(&point(x as f64, y as f64)), y * 64 + x)
                    .await
                    .unwrap();
            }
        }
        let file = writer.finish().await.unwrap().unwrap();
        let input = Arc::new(ParallelRead {
            bytes: Bytes::from(output.0.lock().unwrap()[0].to_vec()),
            barrier: tokio::sync::Barrier::new(4),
            started: AtomicUsize::new(0),
            active: Arc::new(AtomicUsize::new(0)),
            maximum: AtomicUsize::new(0),
            fail,
        });
        let index = RTreeIndexReader::new(
            vec![RTreeFileSource {
                meta: file,
                reader: input.clone(),
            }],
            4096,
            Arc::new(RTreePageCache::new(0)),
            1024 * 1024,
        )
        .unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            index.query(BoundingBox::new(0.0, 32.0, 63.0, 32.0).unwrap()),
        )
        .await
        .unwrap();
        if fail {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("injected read failure"));
        } else {
            assert_eq!(
                result.unwrap().iter().collect::<Vec<_>>(),
                (2048..2112).collect::<Vec<_>>()
            );
        }
        assert_eq!(input.active.load(Ordering::SeqCst), 0);
        assert_eq!(input.maximum.load(Ordering::SeqCst), 4);
    }
}

#[tokio::test]
async fn output_failure_prevents_unsafe_retry() {
    struct FailingOutput;
    #[async_trait::async_trait]
    impl RTreeOutput for FailingOutput {
        async fn create(&mut self) -> std::io::Result<(String, Box<dyn FileWrite>)> {
            Err(std::io::Error::other("injected output failure"))
        }
    }
    let mut writer = RTreeIndexWriter::new(FailingOutput, options_with_page_size(2)).unwrap();
    assert!(writer.write(None, u64::MAX).await.is_err());
    writer.write(None, 0).await.unwrap();
    assert_eq!(
        writer.finish().await.unwrap_err().to_string(),
        "injected output failure"
    );
    assert!(writer.write(None, 1).await.is_err());
    assert!(writer.finish().await.is_err());
}

#[tokio::test]
async fn semantic_corruption_is_rejected_even_with_valid_checksums() {
    for kind in 0..4 {
        let output = Output::default();
        let mut writer = RTreeIndexWriter::new(output.clone(), options_with_page_size(2)).unwrap();
        for row in 0..3 {
            writer
                .write(Some(&point(row as f64, 0.0)), row)
                .await
                .unwrap();
        }
        writer.write(None, 3).await.unwrap();
        let file = writer.finish().await.unwrap().unwrap();
        let mut body = output.0.lock().unwrap()[0].to_vec();
        let page_size = page_bytes(2);
        if kind < 2 {
            let root = &mut body[2 * page_size..3 * page_size];
            if kind == 0 {
                root[40..48].copy_from_slice(&2_u64.to_be_bytes());
            } else {
                root[4..8].copy_from_slice(&2_u32.to_be_bytes());
            }
            super::format::checksum(root);
        } else if kind == 2 {
            let leaf = &mut body[..page_size];
            leaf[40..48].copy_from_slice(&100_u64.to_be_bytes());
            super::format::checksum(leaf);
        } else {
            let meta = Metadata::parse(&file, 4).unwrap();
            let start = meta.rows_offset() as usize + meta.null_block_size;
            let rows = &mut body[start..start + meta.non_null_block_size];
            // Change the high 32 bits of the bitmap's only bucket to put its IDs out of range.
            rows[8..12].copy_from_slice(&1_u32.to_le_bytes());
            checksum(rows);
        }
        let index = RTreeIndexReader::new(
            vec![RTreeFileSource {
                meta: file,
                reader: Arc::new(BytesFileRead(Bytes::from(body))),
            }],
            4,
            Arc::new(RTreePageCache::new(0)),
            4096,
        )
        .unwrap();
        if kind < 3 {
            assert!(index
                .query(BoundingBox::new(-1.0, -1.0, 3.0, 1.0).unwrap())
                .await
                .is_err());
        } else {
            assert!(index
                .query_nulls(false)
                .await
                .unwrap_err()
                .to_string()
                .contains("Invalid R-tree row ID"));
        }
    }
}

#[tokio::test]
async fn bounded_file_queries_refill_merge_and_drain_after_error() {
    use std::ops::Range;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;
    use tokio::sync::Semaphore;

    struct GatedFile {
        bytes: Bytes,
        gate: Arc<Semaphore>,
        opened: Arc<AtomicUsize>,
        corrupt: bool,
    }
    #[async_trait::async_trait]
    impl crate::io::FileRead for GatedFile {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            if range.start == (self.bytes.len() - FOOTER_SIZE) as u64 {
                self.opened.fetch_add(1, Ordering::SeqCst);
                self.gate.acquire().await.unwrap().forget();
                if self.corrupt {
                    return Ok(Bytes::new());
                }
            }
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }
    }

    let output = Output::default();
    let mut files = Vec::new();
    for first in (0..8).step_by(2) {
        let mut writer = RTreeIndexWriter::new(output.clone(), options_with_page_size(2)).unwrap();
        writer.write(None, first).await.unwrap();
        writer
            .write(Some(&point((first + 1) as f64, 0.0)), first + 1)
            .await
            .unwrap();
        files.push(writer.finish().await.unwrap().unwrap());
    }
    let bounds = BoundingBox::new(0., 0., 5., 0.).unwrap();
    for (kind, corrupt) in [
        (None, false),
        (Some(true), false),
        (Some(false), false),
        (None, true),
    ] {
        let gates: Vec<_> = files.iter().map(|_| Arc::new(Semaphore::new(0))).collect();
        let opened = Arc::new(AtomicUsize::new(0));
        let sources = files
            .iter()
            .enumerate()
            .map(|(i, meta)| RTreeFileSource {
                meta: meta.clone(),
                reader: Arc::new(GatedFile {
                    bytes: Bytes::from(output.0.lock().unwrap()[i].to_vec()),
                    gate: gates[i].clone(),
                    opened: opened.clone(),
                    corrupt: corrupt && i == 0,
                }),
            })
            .collect();
        let index = RTreeIndexReader::new(sources, 8, Arc::new(RTreePageCache::new(0)), 4096)
            .unwrap()
            .with_file_concurrency(2)
            .unwrap();
        let mut query = Box::pin(async {
            match kind {
                Some(nulls) => index.query_nulls(nulls).await,
                None => index.query(bounds).await,
            }
        });
        assert!(matches!(futures::poll!(&mut query), Poll::Pending));
        assert_eq!(opened.load(Ordering::SeqCst), 2);
        // Another query on the same index shares the active-file limit. Cancelling
        // a waiter must leave the initial query free to refill its slots.
        let mut concurrent = Box::pin(index.query_nulls(true));
        assert!(matches!(futures::poll!(&mut concurrent), Poll::Pending));
        assert_eq!(opened.load(Ordering::SeqCst), 2);
        drop(concurrent);
        if corrupt {
            gates[0].add_permits(1);
            // The other admitted file is still open. The remaining files must not start.
            assert!(matches!(futures::poll!(&mut query), Poll::Pending));
            gates[1].add_permits(1);
            assert_eq!(
                query.await.unwrap_err().to_string(),
                "Truncated R-tree read"
            );
            assert_eq!(opened.load(Ordering::SeqCst), 2);
        } else {
            // The second file finishes first. Fill its slot without waiting for the first.
            gates[1].add_permits(1);
            assert!(matches!(futures::poll!(&mut query), Poll::Pending));
            assert_eq!(opened.load(Ordering::SeqCst), 3);
            for gate in &gates {
                gate.add_permits(1);
            }
            let expected = match kind {
                None => vec![1, 3, 5],
                Some(true) => vec![0, 2, 4, 6],
                Some(false) => vec![1, 3, 5, 7],
            };
            assert_eq!(query.await.unwrap().iter().collect::<Vec<_>>(), expected);
            assert_eq!(
                opened.load(Ordering::SeqCst),
                if kind.is_none() { 3 } else { 4 }
            );
        }
    }
    assert!(reader(&output, &files, 8, Arc::new(RTreePageCache::new(0)))
        .with_file_concurrency(0)
        .is_err());
}

#[test]
fn signed_zero_bounds_match_java_in_either_input_order() {
    for (a, b) in [(0.0, -0.0), (-0.0, 0.0)] {
        let first = BoundingBox::from_wkb(&point(a, b)).unwrap();
        let second = BoundingBox::from_wkb(&point(b, a)).unwrap();
        let result = first.union(second);
        assert_eq!(
            result.coordinates.map(f64::to_bits),
            [(-0.0_f64).to_bits(), (-0.0_f64).to_bits(), 0, 0]
        );
    }
}

#[tokio::test]
async fn reject_impossible_row_domains_before_pruning() {
    let output = Output::default();
    let mut writer = RTreeIndexWriter::new(output.clone(), RTreeIndexOptions::default()).unwrap();
    writer.write(None, 2).await.unwrap();
    writer.write(None, 8).await.unwrap();
    writer.finish().await.unwrap();
    let mut bytes = output.0.lock().unwrap()[0].to_vec();
    assert!(open_fixture(bytes.clone(), 2, 9).is_ok());
    let footer_start = bytes.len() - FOOTER_SIZE;
    let footer = &mut bytes[footer_start..];
    footer[52..60].copy_from_slice(&2u64.to_be_bytes());
    checksum(footer);
    assert!(open_fixture(bytes, 2, 9).is_err());

    let output = Output::default();
    let mut writer = RTreeIndexWriter::new(output.clone(), RTreeIndexOptions::default()).unwrap();
    writer.write(None, 2).await.unwrap();
    writer.finish().await.unwrap();
    let mut bytes = output.0.lock().unwrap()[0].to_vec();
    let footer_start = bytes.len() - FOOTER_SIZE;
    let footer = &mut bytes[footer_start..];
    footer[52..60].copy_from_slice(&3u64.to_be_bytes());
    checksum(footer);
    assert!(open_fixture(bytes, 1, 9).is_err());
}

struct CatalogFile {
    bytes: Bytes,
    ranges: Mutex<Vec<std::ops::Range<u64>>>,
    pause: Option<u64>,
    resume: tokio::sync::Notify,
    corrupt: bool,
}

impl CatalogFile {
    async fn points(capacity: usize, count: u64) -> (RTreeFileMeta, Self) {
        let output = Output::default();
        let mut writer =
            RTreeIndexWriter::new(output.clone(), options_with_page_size(capacity)).unwrap();
        for id in 0..count {
            writer.write(Some(&point(id as f64, 0.)), id).await.unwrap();
        }
        writer.write(None, count).await.unwrap();
        let meta = writer.finish().await.unwrap().unwrap();
        let bytes = output.0.lock().unwrap()[0].to_vec().into();
        (
            meta,
            Self {
                bytes,
                ranges: Mutex::default(),
                pause: None,
                resume: tokio::sync::Notify::new(),
                corrupt: false,
            },
        )
    }

    fn open(
        self: &Arc<Self>,
        file: &RTreeFileMeta,
        cache: &Arc<crate::io::index_cache::GlobalIndexCacheContext>,
        block: Option<u64>,
    ) -> RTreeIndexReader {
        RTreeIndexReader::with_context(
            RTreeFileSource {
                meta: file.clone(),
                reader: self.clone(),
            },
            file.row_count,
            &cache.context(),
            block,
        )
        .unwrap()
    }
}

#[async_trait::async_trait]
impl crate::io::FileRead for CatalogFile {
    fn cache_key(&self) -> Option<&str> {
        Some("immutable.index")
    }

    async fn read(&self, range: std::ops::Range<u64>) -> crate::Result<Bytes> {
        let pause = {
            let mut ranges = self.ranges.lock().unwrap();
            let first = !ranges.iter().any(|prev| prev.start == range.start);
            ranges.push(range.clone());
            first && self.pause == Some(range.start)
        };
        let data = self.bytes.slice(range.start as usize..range.end as usize);
        if pause {
            self.resume.notified().await;
            if self.corrupt {
                let mut bad = data.to_vec();
                bad[0] ^= 1;
                return Ok(bad.into());
            }
        }
        Ok(data)
    }
}

#[tokio::test]
async fn catalog_blocks_survive_scans_with_independent_metadata_and_content_budgets() {
    use crate::io::index_cache::GlobalIndexCacheContext;
    let (meta, data) = CatalogFile::points(2, 3).await;
    let data = Arc::new(data);
    for (metadata, content, expected) in [
        (4096, 4096, 0),
        (4096, 0, 3),
        (0, 4096, 2),
        (0, 0, 5),
        (64, 64, 5),
    ] {
        let cache = Arc::new(GlobalIndexCacheContext::new(metadata, content));
        for reads in [5, expected] {
            data.ranges.lock().unwrap().clear();
            let index = data.open(&meta, &cache, None);
            assert_eq!(
                index
                    .query(BoundingBox::new(0., 0., 0., 0.).unwrap())
                    .await
                    .unwrap(),
                [0].into_iter().collect()
            );
            assert_eq!(
                index.query_nulls(true).await.unwrap(),
                [3].into_iter().collect()
            );
            assert_eq!(index.query_nulls(false).await.unwrap(), (0..3).collect());
            // Footer and root, one matching leaf and two serialized bitmaps.
            assert_eq!(data.ranges.lock().unwrap().len(), reads);
            assert!(cache.metadata.retained_bytes() <= metadata);
            assert!(cache.content.entries.retained_bytes() <= content);
        }
    }
}

#[tokio::test]
async fn shared_footer_is_checked_against_each_manifest() {
    let (meta, data) = CatalogFile::points(2, 3).await;
    let data = Arc::new(data);
    let cache = Arc::new(crate::io::index_cache::GlobalIndexCacheContext::default());
    let mut bad = meta.clone();
    bad.footer[60..68].copy_from_slice(&(-2.0_f64).to_be_bytes());
    checksum(&mut bad.footer);
    for file in [&bad, &meta, &bad] {
        let query = data.open(file, &cache, None).query_nulls(true).await;
        if file.footer == meta.footer {
            assert_eq!(query.unwrap(), [3].into_iter().collect());
        } else {
            assert!(query.unwrap_err().to_string().contains("footer disagrees"));
        }
    }
    assert_eq!(data.ranges.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn overlapping_scans_share_every_leaf_even_when_pages_cannot_be_retained() {
    use crate::io::index_cache::GlobalIndexCacheContext;
    let page = page_bytes(4) as u64;
    for (budget, first) in [(0, 0), (64, 0), (0, 1), (4096, 1)] {
        let (meta, mut input) = CatalogFile::points(4, 16).await;
        input.pause = Some(first * page);
        let data = Arc::new(input);
        let cache = Arc::new(GlobalIndexCacheContext::new(4096, budget));
        let a = data.open(&meta, &cache, None);
        let b = data.open(&meta, &cache, None);
        let mut owner =
            Box::pin(a.query(BoundingBox::new((first * 4) as f64, 0., 15., 0.).unwrap()));
        assert!(futures::poll!(&mut owner).is_pending());
        let mut waiter = Box::pin(b.query(BoundingBox::new(0., 0., 15., 0.).unwrap()));
        assert!(futures::poll!(&mut waiter).is_pending());
        data.resume.notify_one();
        assert_eq!(owner.await.unwrap(), (first * 4..16).collect());
        assert_eq!(waiter.await.unwrap(), (0..16).collect());
        let ranges = data.ranges.lock().unwrap();
        assert_eq!(ranges[2], first * page..4 * page);
        if first == 1 {
            assert_eq!(ranges[3], 0..page);
        }
        assert_eq!(ranges.len(), 3 + first as usize);
    }
}

#[tokio::test]
async fn leaf_waiters_retry_cancelled_io_and_share_checksum_failures() {
    for corrupt in [false, true] {
        let (meta, mut input) = CatalogFile::points(4, 16).await;
        input.pause = Some(0);
        input.corrupt = corrupt;
        let data = Arc::new(input);
        let cache = Arc::new(crate::io::index_cache::GlobalIndexCacheContext::default());
        let a = data.open(&meta, &cache, None);
        let b = data.open(&meta, &cache, None);
        let point = BoundingBox::new(0., 0., 0., 0.).unwrap();
        let mut owner = Box::pin(a.query(BoundingBox::new(0., 0., 15., 0.).unwrap()));
        assert!(futures::poll!(&mut owner).is_pending());
        let mut waiter = Box::pin(b.query(point));
        assert!(futures::poll!(&mut waiter).is_pending());
        if corrupt {
            data.resume.notify_one();
            assert_eq!(
                owner.await.unwrap_err().to_string(),
                "R-tree checksum mismatch"
            );
            assert_eq!(
                waiter.await.unwrap_err().to_string(),
                "R-tree checksum mismatch"
            );
            assert_eq!(data.ranges.lock().unwrap().len(), 3);
        } else {
            drop(owner);
            assert_eq!(waiter.await.unwrap(), [0].into_iter().collect());
        }
        assert_eq!(b.query(point).await.unwrap(), [0].into_iter().collect());
        assert_eq!(data.ranges.lock().unwrap().len(), 4);
    }
}

#[tokio::test]
async fn batches_respect_page_limit_aligned_windows_and_actual_cache_blocks() {
    for (capacity, leaves, block) in [
        (65, 65, None),
        (65, 60, Some(8160)),
        (65, 60, Some(2048)),
        (256, 110, None),
        (256, 60, Some(16384)),
        (256, 60, Some(1 << 20)),
        (102, 256, Some(1 << 20)),
    ] {
        let rows = capacity as u64 * leaves;
        let (meta, input) = CatalogFile::points(capacity, rows).await;
        let data = Arc::new(input);
        let cache = Arc::new(crate::io::index_cache::GlobalIndexCacheContext::new(0, 0));
        let index = data.open(&meta, &cache, block);
        assert_eq!(
            index
                .query(BoundingBox::new(0., 0., rows as f64, 0.).unwrap())
                .await
                .unwrap(),
            (0..rows).collect()
        );
        let size = page_bytes(capacity) as u64;
        let ranges = data.ranges.lock().unwrap();
        let mut next = 0;
        for range in ranges.iter().filter(|r| r.start < leaves * size) {
            assert_eq!(range.start, next);
            next = range.end;
            if let Some(block) = block {
                // Overlapping slices of a local block share one physical read.
                // A page larger than the cache block uses one ordinary range read.
                let bytes = if block >= size {
                    block - range.start % block
                } else {
                    size
                };
                assert_eq!(range.end, (range.start + bytes).min(leaves * size));
            } else {
                let remaining = (512 << 10) - range.start % (512 << 10);
                let count = (remaining / size)
                    .clamp(1, 64)
                    .min(leaves - range.start / size);
                assert_eq!(range.end - range.start, count * size);
            }
        }
        assert_eq!(next, leaves * size);
    }
}

#[cfg(all(not(windows), feature = "storage-fs"))]
#[tokio::test]
async fn rtree_only_observes_the_block_size_of_a_cached_input() {
    use crate::io::{FileIOBuilder, FileRead};
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("rtree-global-index-id.index");
    let file = format!("file:{}", path.display());
    let (meta, data) = CatalogFile::points(4, 16).await;
    std::fs::write(&path, &data.bytes).unwrap();
    for (whitelist, expected) in [("meta", None), ("global-index", Some(512))] {
        let cache = tempfile::tempdir().unwrap();
        let io = FileIOBuilder::new("file")
            .with_prop("local-cache.enabled", "true")
            .with_prop("local-cache.whitelist", whitelist)
            .with_prop("local-cache.block-size", "512")
            .with_prop("local-cache.dir", cache.path().to_str().unwrap())
            .build()
            .unwrap();
        let input = io.new_input(&file).unwrap();
        let (reader, block) = input
            .reader_with_size_and_block_size(meta.file_size)
            .await
            .unwrap();
        assert_eq!(block, expected);
        if block.is_some() {
            assert_eq!(reader.read(0..meta.file_size).await.unwrap(), data.bytes);
            std::fs::remove_file(&path).unwrap();
        }
        let index = RTreeIndexReader::with_context(
            RTreeFileSource {
                meta: meta.clone(),
                reader: Arc::new(reader),
            },
            17,
            &io.global_index_cache.context(),
            block,
        )
        .unwrap();
        assert_eq!(
            index
                .query(BoundingBox::new(0., 0., 15., 0.).unwrap())
                .await
                .unwrap(),
            (0..16).collect()
        );
    }
}

#[tokio::test]
async fn a_cancelled_owner_does_not_discard_another_owners_result() {
    let (meta, mut first) = CatalogFile::points(4, 16).await;
    let (_, mut second) = CatalogFile::points(4, 16).await;
    let (_, third) = CatalogFile::points(4, 16).await;
    let page = page_bytes(4) as u64;
    first.pause = Some(0);
    second.pause = Some(page);
    let first = Arc::new(first);
    let second = Arc::new(second);
    let third = Arc::new(third);
    let cache = Arc::new(crate::io::index_cache::GlobalIndexCacheContext::new(
        4096, 0,
    ));
    let a = first.open(&meta, &cache, None);
    let b = second.open(&meta, &cache, None);
    let c = third.open(&meta, &cache, None);
    let mut owner = Box::pin(a.query(BoundingBox::new(0., 0., 3., 0.).unwrap()));
    let mut sibling = Box::pin(b.query(BoundingBox::new(4., 0., 7., 0.).unwrap()));
    let mut waiter = Box::pin(c.query(BoundingBox::new(0., 0., 7., 0.).unwrap()));
    assert!(futures::poll!(&mut owner).is_pending());
    assert!(futures::poll!(&mut sibling).is_pending());
    assert!(futures::poll!(&mut waiter).is_pending());
    second.resume.notify_one();
    assert_eq!(sibling.await.unwrap(), (4..8).collect());
    drop(owner);
    assert_eq!(waiter.await.unwrap(), (0..8).collect());
    assert_eq!(*third.ranges.lock().unwrap(), vec![0..page]);
}

#[tokio::test]
async fn retry_cancelled_batch_one_page_at_a_time() {
    let (meta, mut data) = CatalogFile::points(4, 16).await;
    data.pause = Some(0);
    let data = Arc::new(data);
    let cache = Arc::new(crate::io::index_cache::GlobalIndexCacheContext::new(
        4096, 0,
    ));
    let a = data.open(&meta, &cache, None);
    let b = data.open(&meta, &cache, None);
    let bounds = BoundingBox::new(0., 0., 15., 0.).unwrap();
    let mut owner = Box::pin(a.query(bounds));
    let mut waiter = Box::pin(b.query(bounds));
    assert!(futures::poll!(&mut owner).is_pending());
    assert!(futures::poll!(&mut waiter).is_pending());
    drop(owner);
    assert_eq!(waiter.await.unwrap(), (0..16).collect());
    let ranges = data.ranges.lock().unwrap();
    assert_eq!(ranges.len(), 7);
    assert!(ranges[3..]
        .iter()
        .all(|r| r.end - r.start == page_bytes(4) as u64));
}

#[tokio::test]
async fn invalid_bitmap_is_not_retained_even_with_a_valid_checksum() {
    let (meta, mut bad) = CatalogFile::points(4, 16).await;
    let (_, good) = CatalogFile::points(4, 16).await;
    let parsed = Metadata::parse(&meta, 17).unwrap();
    let mut raw = bad.bytes.to_vec();
    let start = parsed.rows_offset() as usize;
    let bitmap = &mut raw[start..start + parsed.null_block_size];
    bitmap[8..12].copy_from_slice(&1_u32.to_le_bytes());
    checksum(bitmap);
    bad.bytes = raw.into();
    let cache = Arc::new(crate::io::index_cache::GlobalIndexCacheContext::default());
    let bad = Arc::new(bad).open(&meta, &cache, None);
    assert_eq!(
        bad.query_nulls(true).await.unwrap_err().to_string(),
        "Invalid R-tree row ID"
    );
    assert_eq!(cache.content.entries.retained_bytes(), 0);
    let good = Arc::new(good).open(&meta, &cache, None);
    assert_eq!(
        good.query_nulls(true).await.unwrap(),
        [16].into_iter().collect()
    );
}

#[tokio::test]
async fn scan_leaf_validates_nonmatching_rows_and_inclusive_bounds() {
    let (meta, data) = CatalogFile::points(4, 4).await;
    let query = BoundingBox::new(0., 0., 0., 0.).unwrap();
    let cache = Arc::new(crate::io::index_cache::GlobalIndexCacheContext::new(0, 0));
    let original = Arc::new(data);
    let reader = original.open(&meta, &cache, None);
    assert_eq!(
        reader.query(query).await.unwrap(),
        [0].into_iter().collect()
    );
    for (field, value) in [
        (0, f64::NAN),
        (1, f64::NEG_INFINITY),
        (2, f64::INFINITY),
        (3, -1.),
        (0, 2.),
    ] {
        let mut bytes = original.bytes.to_vec();
        // The second point is outside the query, but its page is selected.
        let at = 8 + super::format::ENTRY_SIZE + field * 8;
        bytes[at..at + 8].copy_from_slice(&value.to_be_bytes());
        checksum(&mut bytes[..page_bytes(4)]);
        let index = open_fixture(bytes, 5, 5).unwrap();
        assert_eq!(
            index.query(query).await.unwrap_err().to_string(),
            "Invalid R-tree bounding box"
        );
    }
}

#[tokio::test]
async fn point_read_completes_while_another_disk_block_is_pending() {
    let (meta, mut data) = CatalogFile::points(4, 16).await;
    let boundary = 2 * page_bytes(4) as u64 + 3;
    data.pause = Some(boundary);
    let data = Arc::new(data);
    let cache = Arc::new(crate::io::index_cache::GlobalIndexCacheContext::default());
    let scan = data.open(&meta, &cache, Some(boundary));
    let point = data.open(&meta, &cache, Some(boundary));
    let mut full = Box::pin(scan.query(BoundingBox::new(0., 0., 15., 0.).unwrap()));
    assert!(futures::poll!(&mut full).is_pending());
    let lookup = point.query(BoundingBox::new(0., 0., 0., 0.).unwrap());
    let result = futures::FutureExt::now_or_never(lookup).expect("point blocked on a later block");
    assert_eq!(result.unwrap(), [0].into_iter().collect());
    assert_eq!(data.ranges.lock().unwrap().len(), 4); // footer, root and two disk blocks
    data.resume.notify_one();
    assert_eq!(full.await.unwrap(), (0..16).collect());
}

#[tokio::test]
async fn local_reads_stop_at_a_page_owned_by_another_scan() {
    let (meta, mut data) = CatalogFile::points(4, 16).await;
    let page = page_bytes(4) as u64;
    data.pause = Some(page);
    let data = Arc::new(data);
    let cache = Arc::new(crate::io::index_cache::GlobalIndexCacheContext::new(
        4096, 0,
    ));
    let block = Some(2 * page + 3);
    let point = data.open(&meta, &cache, block);
    let scan = data.open(&meta, &cache, block);
    let mut lookup = Box::pin(point.query(BoundingBox::new(4., 0., 4., 0.).unwrap()));
    assert!(futures::poll!(&mut lookup).is_pending());
    let mut full = Box::pin(scan.query(BoundingBox::new(0., 0., 15., 0.).unwrap()));
    assert!(futures::poll!(&mut full).is_pending());
    data.resume.notify_one();
    assert_eq!(lookup.await.unwrap(), [4].into_iter().collect());
    assert_eq!(full.await.unwrap(), (0..16).collect());
    let ranges = data.ranges.lock().unwrap();
    assert_eq!(
        ranges
            .iter()
            .filter(|range| range.start < 2 * page && range.end > page)
            .count(),
        1
    );
}
