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

//! Validate the local row IDs of rotated and sparse Java sorted indexes.

use super::*;
use crate::btree::{BTreeIndexMeta, BTreeIndexReader};
use crate::io::FileRead;
use crate::spec::DataEvolutionIndexSourceMeta;
use crate::table::bitmap_global_index_reader::BitmapGlobalIndexReader;
use crate::table::global_index_scanner::sorted_file_meta;
use crate::table::global_index_types::{sparse_sorted_runs, SortedRunKey, BTREE_GLOBAL_INDEX_TYPE};
use crate::table::index_file_path::IndexFileLocation;
use crate::Error;
use bytes::Bytes;
use roaring::RoaringTreemap;

mod deletions;

#[derive(Debug)]
pub(in crate::table::table_commit) struct SortedRun<'a> {
    meta: &'a GlobalIndexMeta,
    source_id: Option<i64>,
    key: SortedRunKey,
    width: u64,
    missing: u64,
    files: Vec<(&'a IndexFileMeta, BTreeIndexMeta)>,
}

impl<'a> SortedRun<'a> {
    // Java rotates files even within one repeated key. The source metadata
    // identifies a snapshot, not an attempt, so counts alone cannot detect
    // duplicate fragments from a retry.
    pub(super) fn prepare(run: &[(&'a IndexManifestEntry, &'a GlobalIndexMeta)]) -> Result<Self> {
        let (first, meta) = run[0];
        let invalid = || coverage_error(meta);
        let width = meta
            .row_range_end
            .checked_sub(meta.row_range_start)
            .and_then(|n| n.checked_add(1))
            .filter(|n| *n > 0 && meta.row_range_start >= 0)
            .ok_or_else(invalid)?;
        let source_id = match meta.source_meta.as_deref() {
            Some(source) => {
                Some(DataEvolutionIndexSourceMeta::deserialize(source)?.scan_snapshot_id())
            }
            None if run.len() == 1 && legacy_sorted_file(&first.index_file) => None,
            None => {
                if let Some(&(other, other_meta)) = run.get(1) {
                    return Err(global_index_overlap_error(first, meta, other, other_meta));
                }
                return Err(Error::DataInvalid {
                    message: format!(
                        "Missing source metadata for sorted index file '{}'",
                        first.index_file.file_name
                    ),
                    source: None,
                });
            }
        };
        let file_bounds = |file: &IndexFileMeta, piece: &GlobalIndexMeta| {
            let bounds = sorted_file_meta(
                &file.file_name,
                piece.index_meta.as_deref().unwrap_or_default(),
            )?;
            if bounds.first_key.is_some() != bounds.last_key.is_some()
                || (bounds.only_nulls() && !bounds.has_nulls)
            {
                return Err(Error::DataInvalid {
                    message: format!(
                        "Invalid bounds for nonempty sorted index file '{}'",
                        file.file_name
                    ),
                    source: None,
                });
            }
            Ok(bounds)
        };
        let mut names = HashSet::new();
        let mut files = Vec::with_capacity(run.len());
        let mut missing = width;
        for &(entry, piece) in run {
            let file = &entry.index_file;
            if !same_index_partition(&first.partition, &entry.partition)
                || first.bucket != entry.bucket
                || meta.source_meta != piece.source_meta
                || !names.insert(file.file_name.as_str())
            {
                return Err(global_index_overlap_error(first, meta, entry, piece));
            }
            if file.row_count <= 0 || file.row_count > missing {
                return Err(invalid());
            }
            missing -= file.row_count;
            files.push((file, file_bounds(file, piece)?));
        }
        Ok(Self {
            meta,
            key: sorted_run_key(first).unwrap(),
            source_id,
            width: width as u64,
            missing: missing as u64,
            files,
        })
    }
}

impl TableCommit {
    pub(super) async fn check_sorted_index_coverage(
        &self,
        runs: Vec<SortedRun<'_>>,
        latest: &Option<Snapshot>,
        data: &[ManifestEntry],
        updates: &[IndexManifestEntry],
        previous: &[IndexManifestEntry],
        merged: &mut Vec<IndexManifestEntry>,
    ) -> Result<()> {
        let mut sparse = HashMap::<i64, Vec<&SortedRunKey>>::new();
        for run in &runs {
            if run.missing > 0 {
                let source = run.source_id.ok_or_else(|| coverage_error(run.meta))?;
                sparse.entry(source).or_default().push(&run.key);
            }
        }

        let changed = updates
            .iter()
            .filter(|e| {
                e.kind == FileKind::Delete && e.index_file.index_type == DELETION_VECTORS_INDEX_TYPE
            })
            .map(|e| (partition_key(&e.partition), e.bucket))
            .collect::<HashSet<_>>();
        let mut retained = HashSet::new();
        if !changed.is_empty() {
            retained = sparse_sorted_runs(merged.iter().filter(|entry| {
                changed.contains(&(partition_key(&entry.partition), entry.bucket))
            }));
            // A replacement run is validated against its own build snapshot below.
            for run in &runs {
                retained.remove(&run.key);
            }
        }

        let target = self
            .sorted_deletions(
                latest,
                data,
                merged,
                retained.iter().chain(sparse.values().flatten().copied()),
            )
            .await?;
        if !retained.is_empty() {
            // Growth and repacking preserve coverage. If a deleted row
            // becomes visible, retire every piece before publishing the DV.
            let before = self
                .sorted_deletions(latest, &[], previous, retained.iter())
                .await?;
            let restored = before - &target;
            retained.retain(|key| {
                restored.range_cardinality(key.range.0 as u64..=key.range.1 as u64) > 0
            });
            if !retained.is_empty() {
                merged.retain(|entry| {
                    !sorted_run_key(entry).is_some_and(|key| retained.contains(&key))
                });
            }
        }

        let mut sources = HashMap::new();
        for (id, keys) in sparse {
            if latest.as_ref().is_some_and(|snapshot| snapshot.id() == id) {
                if data.is_empty()
                    && !updates
                        .iter()
                        .any(|e| e.index_file.index_type == DELETION_VECTORS_INDEX_TYPE)
                {
                    continue;
                }
                sources.insert(
                    id,
                    self.sorted_deletions(latest, &[], previous, keys.into_iter())
                        .await?,
                );
            } else {
                let source = Some(self.snapshot_manager.get_snapshot(id).await?);
                let manifest = Self::read_prev_index_entries(
                    self.snapshot_manager.file_io(),
                    &self.snapshot_manager.manifest_dir(),
                    &source,
                )
                .await?;
                sources.insert(
                    id,
                    self.sorted_deletions(&source, &[], &manifest, keys.into_iter())
                        .await?,
                );
            }
        }

        for run in runs {
            let mut covered = RoaringTreemap::new();
            if run.missing > 0 {
                // Spark may skip rows masked at build time. A new deletion
                // cannot explain an old hole, and all such holes must stay masked.
                let source = sources.get(&run.source_id.unwrap()).unwrap_or(&target);
                let (start, end) = run.key.range;
                let mut ids = source.iter();
                ids.advance_to(start as u64);
                for id in ids.take_while(|id| *id <= end as u64) {
                    if !target.contains(id) {
                        return Err(Error::DataInvalid {
                            message: format!("Sorted index source conflict: deleted row {id} was restored. Rebuild the index."),
                            source: None,
                        });
                    }
                    covered.insert(id - start as u64);
                }
                if covered.len() != run.missing {
                    return Err(coverage_error(run.meta));
                }
            }
            let complete_file = run.source_id.is_some() && run.files.len() == 1 && run.missing == 0;
            for (file, bounds) in run.files {
                let Some(rows) =
                    sorted_file_rows(&self.table, file, &bounds, complete_file).await?
                else {
                    continue;
                };
                if rows.len() != file.row_count as u64
                    || rows.max().is_some_and(|id| id >= run.width)
                    || !covered.is_disjoint(&rows)
                {
                    return Err(coverage_error(run.meta));
                }
                covered |= rows;
            }
            debug_assert!(complete_file || covered.len() == run.width);
        }
        Ok(())
    }
}

// Keep this below the index cache so a fully cached validation does no I/O.
// A cold validation needs the footer, directory and both row-ID bitmaps.
fn bitmap_validation_reader(reader: Box<dyn FileRead>, size: u64) -> Box<dyn FileRead> {
    if size > 32 * 1024 {
        return reader;
    }
    Box::new(SmallBitmapReader {
        reader,
        size,
        bytes: tokio::sync::OnceCell::new(),
    })
}

struct SmallBitmapReader {
    reader: Box<dyn FileRead>,
    size: u64,
    bytes: tokio::sync::OnceCell<Bytes>,
}

#[async_trait::async_trait]
impl FileRead for SmallBitmapReader {
    fn cache_key(&self) -> Option<&str> {
        self.reader.cache_key()
    }

    async fn read(&self, range: std::ops::Range<u64>) -> crate::Result<Bytes> {
        if range.start > range.end || range.end > self.size {
            return Err(Error::DataInvalid {
                message: format!("Bitmap range {range:?} outside file of {} bytes", self.size),
                source: None,
            });
        }
        let bytes = self
            .bytes
            .get_or_try_init(|| async {
                let bytes = self.reader.read(0..self.size).await?;
                if bytes.len() as u64 != self.size {
                    return Err(Error::DataInvalid {
                        message: format!(
                            "Expected {} bitmap bytes, got {}",
                            self.size,
                            bytes.len()
                        ),
                        source: None,
                    });
                }
                Ok(bytes)
            })
            .await?;
        Ok(bytes.slice(range.start as usize..range.end as usize))
    }
}

async fn sorted_file_rows(
    table: &Table,
    file: &IndexFileMeta,
    bounds: &BTreeIndexMeta,
    complete_file: bool,
) -> Result<Option<RoaringTreemap>> {
    let path = IndexFileLocation::Global {
        table_path: table.location().trim_end_matches('/'),
    }
    .resolve(&file.file_name, file.external_path.as_deref());
    let io = table.file_io();
    let input = io.new_input(&path)?;
    let size = if file.file_size > 0 {
        file.file_size as u64
    } else {
        input.metadata().await?.size
    };
    let reader = Box::new(input.reader_with_size(size).await?);
    let invalid = |error| Error::DataInvalid {
        message: format!(
            "Failed to read sorted index row IDs from '{}'",
            file.file_name
        ),
        source: Some(Box::new(error)),
    };
    let mismatch = || Error::DataInvalid {
        message: format!(
            "NULL metadata does not match sorted index file '{}'",
            file.file_name
        ),
        source: None,
    };
    let (mut rows, nulls) = if sorted_run_type(&file.index_type) == Some(BTREE_GLOBAL_INDEX_TYPE) {
        // Only physical postings matter here. No key comparisons are needed.
        let reader = BTreeIndexReader::open(reader, size, bounds, |a, b| Ok(a.cmp(b)))
            .await
            .map_err(invalid)?;
        let nulls = reader.null_bitmap().await.map_err(invalid)?;
        if bounds.has_nulls == nulls.is_empty()
            || (!bounds.has_ambiguous_null_bounds()
                && bounds.only_nulls() == reader.has_non_null_keys())
        {
            return Err(mismatch());
        }
        // Keep the common dense single-file path free of data-block reads.
        if complete_file {
            return Ok(None);
        }
        (
            reader.all_non_null_rows().await.map_err(invalid)?,
            nulls.clone(),
        )
    } else {
        let context = io.global_index_cache.context();
        let reader = bitmap_validation_reader(reader, size);
        let reader = BitmapGlobalIndexReader::open_with_context(reader, size, &context)
            .await
            .map_err(invalid)?;
        (
            reader.is_not_null().await.map_err(invalid)?,
            reader.is_null().await.map_err(invalid)?,
        )
    };
    if bounds.has_nulls == nulls.is_empty()
        || (!bounds.has_ambiguous_null_bounds() && bounds.only_nulls() != rows.is_empty())
        || !rows.is_disjoint(&nulls)
    {
        return Err(mismatch());
    }
    rows |= nulls;
    Ok(Some(rows))
}

fn coverage_error(meta: &GlobalIndexMeta) -> Error {
    Error::DataInvalid {
        message: format!(
            "Sorted index files for field {} must cover row range [{}, {}] exactly once, excluding only rows deleted at the source snapshot.",
            meta.index_field_id, meta.row_range_start, meta.row_range_end
        ),
        source: None,
    }
}

#[cfg(test)]
mod tests {
    use super::bitmap_validation_reader;
    use crate::io::index_cache::GlobalIndexCacheContext;
    use crate::io::FileRead;
    use crate::table::bitmap_global_index_reader::BitmapGlobalIndexReader;
    use bytes::Bytes;
    use std::ops::Range;
    use std::sync::{Arc, Mutex};

    #[derive(Clone)]
    struct Tracked {
        bytes: Bytes,
        reads: Arc<Mutex<Vec<Range<u64>>>>,
    }

    #[async_trait::async_trait]
    impl FileRead for Tracked {
        fn cache_key(&self) -> Option<&str> {
            Some("test/bitmap")
        }

        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.reads.lock().unwrap().push(range.clone());
            tokio::task::yield_now().await;
            if self.bytes.is_empty() {
                return Err(crate::Error::IoUnsupported {
                    message: "storage failure".into(),
                });
            }
            Ok(self
                .bytes
                .slice(range.start as usize..(range.end as usize).min(self.bytes.len())))
        }
    }

    #[tokio::test]
    async fn small_bitmap_validation_fetches_once_on_miss_and_shares_the_file_key() {
        let bytes = Bytes::from(BitmapGlobalIndexReader::test_bitmap_bytes().await);
        let size = bytes.len() as u64;
        let unkeyed = crate::btree::test_util::BytesFileRead(bytes.clone());
        assert!(bitmap_validation_reader(Box::new(unkeyed), size)
            .cache_key()
            .is_none());
        let input = Tracked {
            bytes,
            reads: Arc::default(),
        };
        for content_budget in [64 * 1024, 0] {
            input.reads.lock().unwrap().clear();
            let context =
                Arc::new(GlobalIndexCacheContext::new(64 * 1024, content_budget)).context();
            for _ in 0..2 {
                let file = bitmap_validation_reader(Box::new(input.clone()), size);
                assert_eq!(file.cache_key(), input.cache_key());
                let reader = BitmapGlobalIndexReader::open_with_context(file, size, &context)
                    .await
                    .unwrap();
                let rows = reader.is_not_null().await.unwrap();
                let nulls = reader.is_null().await.unwrap();
                assert_eq!(rows.iter().collect::<Vec<_>>(), [7]);
                assert!(nulls.is_empty());
            }
            // With only the directory cached, both row sets share one fetch.
            let opens = if content_budget == 0 { 2 } else { 1 };
            assert_eq!(*input.reads.lock().unwrap(), vec![0..size; opens]);
        }
    }

    #[tokio::test]
    async fn bitmap_validation_keeps_large_files_ranged_and_rejects_invalid_input() {
        let limit = 32 * 1024;
        let mut input = Tracked {
            bytes: Bytes::from(vec![1; limit + 1]),
            reads: Arc::default(),
        };
        for size in [limit, limit + 1] {
            let reader = bitmap_validation_reader(Box::new(input.clone()), size as u64);
            assert_eq!(reader.read(1..3).await.unwrap().len(), 2);
            let expected = if size == limit { 0..limit as u64 } else { 1..3 };
            assert_eq!(input.reads.lock().unwrap().pop(), Some(expected));
        }
        input.bytes = Bytes::from_static(b"ab");
        let reader = bitmap_validation_reader(Box::new(input.clone()), 3);
        assert!(reader.read(0..1).await.is_err());
        let reader = bitmap_validation_reader(Box::new(input.clone()), 2);
        assert!(reader.read(0..3).await.is_err());
        input.bytes = Bytes::new();
        let reader = bitmap_validation_reader(Box::new(input), 2);
        assert!(matches!(
            reader.read(0..1).await,
            Err(crate::Error::IoUnsupported { .. })
        ));
    }
}
