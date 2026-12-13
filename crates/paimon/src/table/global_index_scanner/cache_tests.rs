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

use crate::btree::test_util::VecFileWrite;
use crate::btree::{
    make_key_comparator, BTreeIndexMeta, BTreeIndexReader, BTreeIndexWriter, BlockCompressionType,
};
use crate::common::options::CatalogOptions;
use crate::io::{FileIO, FileIOBuilder, FileRead};
use crate::spec::{DataType, Datum, IntType, PredicateOperator};
use crate::table::bitmap_global_index_format::make_bitmap_key_comparator;
use crate::table::bitmap_global_index_reader::BitmapGlobalIndexReader;
use crate::table::bitmap_global_index_writer::BitmapGlobalIndexWriter;
use bytes::Bytes;
use futures::future::join_all;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Clone, Copy)]
enum Kind {
    BTree,
    Bitmap,
}

#[derive(Clone)]
struct CountingFile {
    kind: Kind,
    data: Bytes,
    key: Option<&'static str>,
    reads: Arc<AtomicUsize>,
    corrupt_read: Option<usize>,
    scope: Option<&'static str>,
    denied: bool,
}

#[async_trait::async_trait]
impl FileRead for CountingFile {
    async fn read(&self, range: std::ops::Range<u64>) -> crate::Result<Bytes> {
        let attempt = self.reads.fetch_add(1, Ordering::Relaxed) + 1;
        if self.denied {
            return Err(crate::Error::from(opendal::Error::new(
                opendal::ErrorKind::PermissionDenied,
                "denied",
            )));
        }
        tokio::task::yield_now().await;
        let data = self.data.slice(range.start as usize..range.end as usize);
        if self.corrupt_read == Some(attempt) {
            let mut bytes = data.to_vec();
            // Break the block CRC or inflate the Roaring partition count.
            bytes[0] ^= 2;
            return Ok(bytes.into());
        }
        Ok(data)
    }

    fn shared_cache_scope(&self) -> Option<&str> {
        self.scope
    }

    fn cache_key(&self) -> Option<&str> {
        self.key
    }
}

impl CountingFile {
    async fn new(kind: Kind) -> Self {
        let data_type = DataType::Int(IntType::new());
        let output = VecFileWrite::new();
        let key = 42i32.to_le_bytes();
        match kind {
            Kind::BTree => {
                let mut writer = BTreeIndexWriter::with_comparator(
                    Box::new(output.clone()),
                    256,
                    BlockCompressionType::None,
                    make_key_comparator(&data_type),
                );
                writer.write(Some(&key), 7).await.unwrap();
                writer.finish().await.unwrap();
            }
            Kind::Bitmap => {
                let mut writer = BitmapGlobalIndexWriter::new(
                    Box::new(output.clone()),
                    256,
                    BlockCompressionType::None,
                    make_bitmap_key_comparator(&data_type),
                );
                writer.write(Some(&key), 7).unwrap();
                writer.finish().await.unwrap();
            }
        }
        Self {
            kind,
            data: output.to_vec().into(),
            key: Some("immutable.index"),
            reads: Arc::default(),
            corrupt_read: None,
            scope: Some("first"),
            denied: false,
        }
    }

    // Each lookup opens a fresh reader with its own scan context.
    async fn lookup(&self, io: &FileIO) -> std::io::Result<()> {
        let data_type = DataType::Int(IntType::new());
        let size = self.data.len() as u64;
        let rows = match self.kind {
            Kind::BTree => {
                let key = 42i32.to_le_bytes();
                let meta = BTreeIndexMeta::new(Some(key.to_vec()), Some(key.to_vec()), false);
                let context = io.global_index_cache.context();
                let cache = context.for_file(self, size);
                let reader = BTreeIndexReader::open_with_cache(
                    Box::new(self.clone()),
                    size,
                    &meta,
                    make_key_comparator(&data_type),
                    cache,
                )
                .await?;
                reader.query_equal(&key).await?
            }
            Kind::Bitmap => {
                let context = io.global_index_cache.context();
                let reader = BitmapGlobalIndexReader::open_with_context(
                    Box::new(self.clone()),
                    size,
                    &context,
                )
                .await?;
                reader
                    .query(PredicateOperator::Eq, &[Datum::Int(42)], &data_type)
                    .await?
            }
        };
        assert_eq!(rows.iter().collect::<Vec<_>>(), vec![7]);
        Ok(())
    }

    fn take_reads(&self) -> usize {
        self.reads.swap(0, Ordering::Relaxed)
    }
}

#[tokio::test]
async fn only_immutable_decoded_blocks_are_shared_within_a_catalog() {
    let io = FileIOBuilder::new("memory").build().unwrap();
    let sibling = FileIOBuilder::new("memory")
        .with_cache_context(io.cache_context())
        .build()
        .unwrap();
    let disabled = FileIOBuilder::new("memory")
        .with_prop(CatalogOptions::GLOBAL_INDEX_METADATA_CACHE_MAX_SIZE, "0")
        .with_prop(CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_MAX_SIZE, "0")
        .build()
        .unwrap();
    let independent = FileIOBuilder::new("memory").build().unwrap();
    for (kind, postings) in [(Kind::BTree, 0), (Kind::Bitmap, 1)] {
        let mut file = CountingFile::new(kind).await;
        // Concurrent opens share the footer, directory, blocks and Bitmap postings.
        for lookup in join_all((0..8).map(|_| file.lookup(&io))).await {
            lookup.unwrap();
        }
        assert_eq!(file.take_reads(), 3 + postings);
        assert_eq!(Arc::strong_count(&file.reads), 1);
        file.lookup(&sibling).await.unwrap();
        assert_eq!(file.take_reads(), 0);
        file.lookup(&independent).await.unwrap();
        assert_eq!(file.take_reads(), 3 + postings);
        for _ in 0..2 {
            file.lookup(&disabled).await.unwrap();
            assert_eq!(file.take_reads(), 3 + postings);
        }
        file.lookup(&io).await.unwrap();
        assert_eq!(file.take_reads(), 0);

        for key in [None, Some("")] {
            file.key = key;
            for _ in 0..2 {
                file.lookup(&io).await.unwrap();
                assert_eq!(file.take_reads(), 3 + postings);
            }
        }
    }
}

#[tokio::test]
async fn shared_indexes_reuse_blocks_only_within_the_same_scope() {
    if !crate::io::run_isolated_metadata_cache_test(
        "table::global_index_scanner::cache_tests::shared_indexes_reuse_blocks_only_within_the_same_scope",
    ) {
        return;
    }
    let build = || {
        FileIOBuilder::new("memory")
            .with_prop(CatalogOptions::GLOBAL_INDEX_METADATA_CACHE_SHARED, "true")
            .with_prop(CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_SHARED, "true")
            .with_prop(CatalogOptions::FILE_FORMAT_METADATA_CACHE_MAX_SIZE, "0")
            .build()
            .unwrap()
    };
    let first = build();
    let second = build();
    for (kind, postings) in [(Kind::BTree, 0), (Kind::Bitmap, 1)] {
        let mut file = CountingFile::new(kind).await;
        file.lookup(&first).await.unwrap();
        assert_eq!(file.take_reads(), 3 + postings);
        file.lookup(&second).await.unwrap();
        assert_eq!(file.take_reads(), 0);
        // A new scope must read its own directory and blocks, including
        // after a failed read. An unknown scope never joins the shared pool.
        file.scope = Some("second");
        file.denied = true;
        assert!(file.lookup(&second).await.is_err());
        assert!(file.take_reads() > 0);
        file.denied = false;
        file.lookup(&second).await.unwrap();
        assert_eq!(file.take_reads(), 3 + postings);
        file.lookup(&first).await.unwrap();
        assert_eq!(file.take_reads(), 0);
        for scope in [None, Some("")] {
            file.scope = scope;
            for _ in 0..2 {
                file.lookup(&second).await.unwrap();
                assert_eq!(file.take_reads(), 3 + postings);
            }
        }
    }
}

#[tokio::test]
async fn metadata_and_content_reuse_are_independent() {
    if !crate::io::run_isolated_metadata_cache_test(
        "table::global_index_scanner::cache_tests::metadata_and_content_reuse_are_independent",
    ) {
        return;
    }
    for (metadata, content) in [(true, false), (false, true)] {
        let build = || {
            FileIOBuilder::new("memory")
                .with_prop(CatalogOptions::GLOBAL_INDEX_METADATA_CACHE_SHARED, metadata)
                .with_prop(CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_SHARED, content)
                .build()
                .unwrap()
        };
        let first = build();
        let second = build();
        let private = FileIOBuilder::new("memory")
            .with_prop(
                CatalogOptions::GLOBAL_INDEX_METADATA_CACHE_MAX_SIZE,
                if metadata { "1 MiB" } else { "0" },
            )
            .with_prop(
                CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_MAX_SIZE,
                if content { "1 MiB" } else { "0" },
            )
            .build()
            .unwrap();
        for (kind, postings) in [(Kind::BTree, 0), (Kind::Bitmap, 1)] {
            let file = CountingFile::new(kind).await;
            // The directory takes two reads. Content includes the decoded block and postings.
            let missing = if metadata { 1 + postings } else { 2 };
            file.lookup(&first).await.unwrap();
            assert_eq!(file.take_reads(), 3 + postings);
            file.lookup(&second).await.unwrap();
            assert_eq!(file.take_reads(), missing);
            file.lookup(&second).await.unwrap();
            assert_eq!(file.take_reads(), 0);

            file.lookup(&private).await.unwrap();
            assert_eq!(file.take_reads(), 3 + postings);
            file.lookup(&private).await.unwrap();
            assert_eq!(file.take_reads(), missing);
        }
    }
}

#[tokio::test]
async fn bitmap_dictionary_and_postings_share_one_content_lru() {
    let file = CountingFile::new(Kind::Bitmap).await;
    let io = FileIOBuilder::new("memory").build().unwrap();
    file.lookup(&io).await.unwrap();
    assert_eq!(file.take_reads(), 4);
    let combined = io.global_index_cache.content.entries.retained_bytes();

    // Each entry fits alone. Loading the posting evicts the dictionary,
    // then the next dictionary lookup evicts the posting.
    let bounded = FileIOBuilder::new("memory")
        .with_prop(
            CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_MAX_SIZE,
            (combined - 1).to_string(),
        )
        .build()
        .unwrap();
    file.lookup(&bounded).await.unwrap();
    assert_eq!(file.take_reads(), 4);
    let retained = bounded.global_index_cache.content.entries.retained_bytes();
    assert!(retained > 0 && retained < combined);
    file.lookup(&bounded).await.unwrap();
    assert_eq!(file.take_reads(), 2);
}

#[tokio::test]
async fn failed_bitmap_payloads_can_be_retried() {
    let io = FileIOBuilder::new("memory").build().unwrap();
    let mut file = CountingFile::new(Kind::Bitmap).await;
    file.corrupt_read = Some(4);
    assert_eq!(
        file.lookup(&io).await.unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    assert_eq!(file.take_reads(), 4);
    file.corrupt_read = None;
    file.lookup(&io).await.unwrap();
    assert_eq!(file.take_reads(), 1);
    file.lookup(&io).await.unwrap();
    assert_eq!(file.take_reads(), 0);
}

#[tokio::test]
async fn failed_directory_and_block_loads_can_be_retried() {
    for (kind, postings) in [(Kind::BTree, 0), (Kind::Bitmap, 1)] {
        for attempt in [2, 3] {
            let io = FileIOBuilder::new("memory").build().unwrap();
            let mut file = CountingFile::new(kind).await;
            file.corrupt_read = Some(attempt);
            let err = file.lookup(&io).await.unwrap_err();
            assert!(err.to_string().contains("CRC"), "{err}");
            assert_eq!(file.take_reads(), attempt);
            file.corrupt_read = None;
            file.lookup(&io).await.unwrap();
            assert_eq!(
                file.take_reads(),
                if attempt == 2 { 3 } else { 1 } + postings
            );
        }
    }
}

#[tokio::test]
async fn identity_includes_size_and_budgets_belong_to_the_catalog() {
    let io = FileIOBuilder::new("memory")
        .with_prop(CatalogOptions::GLOBAL_INDEX_METADATA_CACHE_MAX_SIZE, "8 kb")
        .with_prop(CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_MAX_SIZE, "16 kb")
        .build()
        .unwrap();
    let sibling = FileIOBuilder::new("memory")
        .with_prop(CatalogOptions::GLOBAL_INDEX_METADATA_CACHE_MAX_SIZE, "0")
        .with_prop(CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_MAX_SIZE, "0")
        .with_cache_context(io.cache_context())
        .build()
        .unwrap();
    let file = CountingFile::new(Kind::BTree).await;
    let scan = io.global_index_cache.context();
    let cache = scan.for_file(&file, 10);
    let resized = scan.for_file(&file, 11);
    assert_ne!(cache.metadata_key, resized.metadata_key);
    assert_ne!(cache.content_key, resized.content_key);
    assert_eq!(cache.metadata.max_bytes(), 8192);
    assert_eq!(cache.content.entries.max_bytes(), 16384);
    let other = sibling.global_index_cache.context().for_file(&file, 10);
    assert!(Arc::ptr_eq(&cache.metadata, &other.metadata));
    assert!(Arc::ptr_eq(&cache.content, &other.content));
    assert_eq!(cache.metadata_key, other.metadata_key);
    assert_eq!(cache.content_key, other.content_key);
}

#[tokio::test]
async fn replacing_a_file_of_the_same_size_invalidates_its_decoded_identity() {
    let io = FileIOBuilder::new("memory")
        .with_prop(CatalogOptions::FILE_FORMAT_METADATA_CACHE_MAX_SIZE, "0")
        .build()
        .unwrap();
    let path = "memory:/table/index/test.index";
    let key = || async {
        let reader = io.new_input(path).unwrap().reader().await.unwrap();
        let context = io.global_index_cache.context();
        let cache = context.for_file(&reader, 3);
        (cache.metadata_key, cache.content_key)
    };
    let output = io.new_output(path).unwrap();
    output.write(Bytes::from_static(b"abc")).await.unwrap();
    let before = key().await;
    assert_eq!(before, key().await);
    output.write(Bytes::from_static(b"def")).await.unwrap();
    let after = key().await;
    assert_ne!(before.0, after.0);
    assert_ne!(before.1, after.1);
    assert_eq!(after, key().await);
    io.delete_file(path).await.unwrap();
    output.write(Bytes::from_static(b"abc")).await.unwrap();
    assert_ne!(after, key().await);
}
