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

//! Type-specific index readers and shard I/O execution.

use super::entry::{
    sorted_entry_meta, GlobalIndexEntry, GlobalIndexEntryMeta, GlobalIndexFileKind,
};
use super::query_plan::{add_file_size, EntryQueryPlan, EntryQueryResult, FallbackScanPlan};
use super::{BoxedCmp, GlobalIndexScanner};
use crate::btree::key_serde::is_key_comparison_failure;
use crate::btree::query::{BetweenInfo, IndexQuery};
use crate::btree::{make_key_comparator, serialize_datum, BTreeIndexMeta, BTreeIndexReader};
use crate::fm_index::FMGlobalIndexReader;
use crate::spec::{DataType, Datum, PredicateOperator};
use crate::table::bitmap_global_index_format::serialize_bitmap_datum;
use crate::table::bitmap_global_index_reader::BitmapGlobalIndexReader;
use crate::{Error, Result};
use roaring::RoaringTreemap;
use std::sync::Arc;

pub(super) enum OpenedGlobalIndexReader {
    BTree(BTreeIndexReader<BoxedCmp>),
    Bitmap(BitmapGlobalIndexReader),
    FM(FMGlobalIndexReader),
    RTree(crate::rtree::RTreeIndexReader),
}

impl OpenedGlobalIndexReader {
    async fn query(
        &self,
        op: PredicateOperator,
        literals: &[Datum],
        data_type: &DataType,
    ) -> std::io::Result<Option<RoaringTreemap>> {
        match self {
            Self::BTree(reader) => reader.query(op, literals, data_type).await.map(Some),
            Self::Bitmap(reader) => reader.query(op, literals, data_type).await.map(Some),
            Self::RTree(reader) => match op {
                PredicateOperator::BBoxIntersects => reader
                    .query(crate::rtree::BoundingBox::from_literals(literals)?)
                    .await
                    .map(Some),
                PredicateOperator::IsNull => reader.query_nulls(true).await.map(Some),
                PredicateOperator::IsNotNull => reader.query_nulls(false).await.map(Some),
                _ => Ok(None),
            },
            Self::FM(reader) => match op {
                PredicateOperator::Contains => {
                    let literal = literals.first().ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "FM contains requires one literal",
                        )
                    })?;
                    reader
                        .contains(&serialize_bitmap_datum(literal, data_type))
                        .await
                }
                PredicateOperator::IsNull => reader.is_null().await.map(Some),
                PredicateOperator::IsNotNull => reader.is_not_null().await.map(Some),
                _ => Ok(None),
            },
        }
    }

    async fn range_query(
        &self,
        from: &[u8],
        to: &[u8],
        data_type: &DataType,
        from_inclusive: bool,
        to_inclusive: bool,
    ) -> std::io::Result<RoaringTreemap> {
        match self {
            Self::BTree(reader) => {
                reader
                    .range_query(from, to, from_inclusive, to_inclusive)
                    .await
            }
            Self::Bitmap(reader) => {
                reader
                    .range_query(from, to, data_type, from_inclusive, to_inclusive)
                    .await
            }
            Self::FM(_) | Self::RTree(_) => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "FM index does not support ordered range queries",
            )),
        }
    }
}

impl GlobalIndexScanner {
    pub(super) async fn query_entry(
        &self,
        entry: &GlobalIndexEntry,
        data_type: &DataType,
        between: Option<&BetweenInfo<'_>>,
        plan: &EntryQueryPlan,
        effective_predicates: &[(PredicateOperator, &[Datum], &DataType)],
    ) -> Result<EntryQueryResult> {
        if entry.index_type == GlobalIndexFileKind::FullText {
            let queries = plan
                .matching_predicates
                .iter()
                .map(|&index| {
                    let (op, literals, _) = effective_predicates[index];
                    let (query, _) = crate::ftindex::term_match_literals(literals)?;
                    let operator = if op == PredicateOperator::MatchAll {
                        "And"
                    } else {
                        "Or"
                    };
                    Ok(
                        serde_json::json!({"match": {"query": query, "operator": operator}})
                            .to_string(),
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            let input = self
                .file_io
                .new_input(&entry.resolved_path(&self.table_path))?;
            let file_size = u64::try_from(entry.file_size).map_err(|error| Error::DataInvalid {
                message: format!("Invalid size for full-text index '{}'", entry.file_name),
                source: Some(Box::new(error)),
            })?;
            let reader = input.reader_with_size(file_size).await?;
            let bitmap = crate::table::full_text_index_adapter::filter_full_text_index(
                Box::new(reader),
                entry.file_name.clone(),
                queries,
            )
            .await?;
            let max_offset = entry.row_range_end.checked_sub(entry.row_range_start);
            if bitmap.max().is_some_and(|id| {
                i64::try_from(id)
                    .ok()
                    .zip(max_offset)
                    .is_none_or(|(id, max)| id > max)
            }) {
                return Err(Error::DataInvalid {
                    message: format!(
                        "Full-text index '{}' returned a row outside its shard",
                        entry.file_name
                    ),
                    source: None,
                });
            }
            return Ok(EntryQueryResult {
                bitmap: Some(bitmap),
                declined: false,
            });
        }
        let mut reader = if (plan.between_matches && plan.between_evaluated)
            || !plan.matching_predicates.is_empty()
        {
            Some(self.open_reader_for_entry(entry, data_type).await?)
        } else {
            None
        };
        let mut file_result = None;

        if plan.between_matches && plan.between_evaluated {
            #[cfg(test)]
            if let Some(probe) = &self.query_io_probe {
                probe
                    .range_queries
                    .fetch_add(1, super::TestOrdering::SeqCst);
            }
            let between = between.expect("evaluated between query is present");
            let serialize_key = match entry.index_type {
                GlobalIndexFileKind::BTree => serialize_datum,
                GlobalIndexFileKind::Bitmap | GlobalIndexFileKind::Multivalue => {
                    serialize_bitmap_datum
                }
                GlobalIndexFileKind::FM
                | GlobalIndexFileKind::RTree
                | GlobalIndexFileKind::FullText => {
                    unreachable!("unsupported ordered range query")
                }
            };
            let from_key = serialize_key(between.from, between.data_type);
            let to_key = serialize_key(between.to, between.data_type);
            let bitmap = match reader
                .as_ref()
                .expect("reader is opened when between matches")
                .range_query(
                    &from_key,
                    &to_key,
                    between.data_type,
                    between.from_inclusive,
                    between.to_inclusive,
                )
                .await
            {
                Ok(bitmap) => bitmap,
                // Degradation: this predicate is not evaluated by the global index at
                // all. The stored keys are not keys of the column's current type, so
                // this file cannot answer; declining makes `evaluate_leaf` return
                // `Ok(None)` and the predicate falls through to the read pipeline.
                // Returning no rows would silently drop rows, and failing the query
                // would turn a readable table into an error.
                Err(error) if is_key_comparison_failure(&error) => {
                    return Ok(EntryQueryResult {
                        bitmap: None,
                        declined: true,
                    })
                }
                Err(error) => return Err(Self::query_error(entry, error)),
            };
            file_result = Some(bitmap);
        }

        // Datum literals are non-null. Only an equality that will actually be
        // queried makes IS NOT NULL redundant; a declined query still declines
        // the entire entry below, regardless of predicate order.
        let has_btree_equality = entry.index_type == GlobalIndexFileKind::BTree
            && plan.matching_predicates.iter().any(|&idx| {
                let (op, literals, _) = &effective_predicates[idx];
                *op == PredicateOperator::Eq && literals.len() == 1
            });
        for &idx in &plan.matching_predicates {
            let (op, literals, data_type) = &effective_predicates[idx];
            if has_btree_equality && *op == PredicateOperator::IsNotNull {
                continue;
            }
            #[cfg(test)]
            if let Some(probe) = &self.query_io_probe {
                probe
                    .predicate_queries
                    .fetch_add(1, super::TestOrdering::SeqCst);
            }
            let queried = reader
                .as_ref()
                .expect("reader is opened when predicates match")
                .query(*op, literals, data_type)
                .await;
            let Some(bitmap) = (match queried {
                Ok(bitmap) => bitmap,
                // Degradation: this predicate is not evaluated by the global index at
                // all, for the same reason as the between query above.
                Err(error) if is_key_comparison_failure(&error) => None,
                Err(error) => return Err(Self::query_error(entry, error)),
            }) else {
                return Ok(EntryQueryResult {
                    bitmap: None,
                    declined: true,
                });
            };
            file_result = Some(match file_result {
                None => bitmap,
                Some(mut existing) => {
                    existing &= bitmap;
                    existing
                }
            });
        }

        // Each concurrent task owns its reader. Only return it to the shared
        // cache after all predicates for this shard have completed.
        if let Some(OpenedGlobalIndexReader::BTree(reader)) = reader.take() {
            self.return_reader(entry.resolved_path(&self.table_path), reader);
        }
        Ok(EntryQueryResult {
            bitmap: file_result,
            declined: false,
        })
    }

    pub(super) fn query_error(entry: &GlobalIndexEntry, error: std::io::Error) -> Error {
        Error::DataInvalid {
            message: format!(
                "Global index query failed for {} file '{}'",
                entry.index_type.name(),
                entry.file_name
            ),
            source: Some(Box::new(error)),
        }
    }

    /// Get a cached reader or open a new one for the given resolved path. The
    /// cache is keyed by the resolved path (not the bare file name) so two entries
    /// that share a file name but resolve to different locations — e.g. distinct
    /// external paths — never reuse each other's reader.
    pub(super) async fn get_or_open_reader(
        &self,
        entry: &GlobalIndexEntry,
        meta: &BTreeIndexMeta,
        data_type: &DataType,
    ) -> Result<OpenedGlobalIndexReader> {
        let resolved_path = entry.resolved_path(&self.table_path);
        // Try to take from cache
        {
            let mut cache = self.reader_cache.lock().unwrap();
            if let Some(reader) = cache.remove(&resolved_path) {
                return Ok(OpenedGlobalIndexReader::BTree(reader));
            }
        }

        #[cfg(test)]
        if let Some(probe) = &self.query_io_probe {
            probe.btree_opens.fetch_add(1, super::TestOrdering::SeqCst);
        }

        // Open new reader
        let input = self.file_io.new_input(&resolved_path)?;
        let file_size = if entry.file_size > 0 {
            entry.file_size as u64
        } else {
            input.metadata().await?.size
        };
        let file_reader = input.reader_with_size(file_size).await?;

        let cmp = make_key_comparator(data_type);
        let cache = self.index_context.for_file(&file_reader, file_size);
        BTreeIndexReader::open_with_cache(Box::new(file_reader), file_size, meta, cmp, cache)
            .await
            .map(OpenedGlobalIndexReader::BTree)
            .map_err(|e| crate::Error::DataInvalid {
                message: format!("Failed to open BTree index file: {resolved_path}"),
                source: Some(Box::new(e)),
            })
    }

    async fn open_reader_for_entry(
        &self,
        entry: &GlobalIndexEntry,
        data_type: &DataType,
    ) -> Result<OpenedGlobalIndexReader> {
        match entry.index_type {
            GlobalIndexFileKind::BTree => {
                self.get_or_open_reader(entry, sorted_entry_meta(entry), data_type)
                    .await
            }
            GlobalIndexFileKind::Bitmap => self
                .open_bitmap_reader(entry)
                .await
                .map(OpenedGlobalIndexReader::Bitmap)
                .map_err(|e| crate::Error::DataInvalid {
                    message: format!(
                        "Failed to open bitmap global index file: {}",
                        entry.file_name
                    ),
                    source: Some(Box::new(e)),
                }),
            GlobalIndexFileKind::Multivalue => self
                .open_bitmap_reader(entry)
                .await
                .map(OpenedGlobalIndexReader::Bitmap)
                .map_err(|e| crate::Error::DataInvalid {
                    message: format!(
                        "Failed to open multivalue global index file: {}",
                        entry.file_name
                    ),
                    source: Some(Box::new(e)),
                }),
            GlobalIndexFileKind::RTree => {
                let GlobalIndexEntryMeta::RTree(meta, _) = &entry.meta else {
                    unreachable!("R-tree metadata")
                };
                let input = self
                    .file_io
                    .new_input(&entry.resolved_path(&self.table_path))?;
                let (reader, block_size) = input
                    .reader_with_size_and_block_size(meta.file_size)
                    .await?;
                let reader = crate::rtree::RTreeIndexReader::with_context(
                    crate::rtree::RTreeFileSource {
                        meta: meta.clone(),
                        reader: Arc::new(reader),
                    },
                    (entry.row_range_end - entry.row_range_start + 1) as u64,
                    &self.index_context,
                    block_size,
                )
                .map_err(|e| Self::query_error(entry, e))?;
                Ok(OpenedGlobalIndexReader::RTree(reader))
            }
            GlobalIndexFileKind::FM => self
                .open_fm_reader(entry)
                .await
                .map(OpenedGlobalIndexReader::FM)
                .map_err(|e| crate::Error::DataInvalid {
                    message: format!("Failed to open FM global index file: {}", entry.file_name),
                    source: Some(Box::new(e)),
                }),
            GlobalIndexFileKind::FullText => {
                unreachable!("full-text indexes use the native term filter")
            }
        }
    }

    async fn open_fm_reader(
        &self,
        entry: &GlobalIndexEntry,
    ) -> std::io::Result<FMGlobalIndexReader> {
        let GlobalIndexEntryMeta::FM {
            bytes: manifest_meta,
            ..
        } = &entry.meta
        else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "FM entry has non-FM manifest metadata",
            ));
        };
        let path = entry.resolved_path(&self.table_path);
        let input = self
            .file_io
            .new_input(&path)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let file_size = if entry.file_size > 0 {
            entry.file_size as u64
        } else {
            input
                .metadata()
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?
                .size
        };
        let file_reader = input
            .reader_with_size(file_size)
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        FMGlobalIndexReader::open_with_context(
            Box::new(file_reader),
            file_size,
            manifest_meta,
            self.field_options(entry)
                .map_or(self.fm_read_options, |s| s.fm_options),
            Arc::clone(&self.index_context),
        )
        .await
    }

    async fn open_bitmap_reader(
        &self,
        entry: &GlobalIndexEntry,
    ) -> std::io::Result<BitmapGlobalIndexReader> {
        let path = entry.resolved_path(&self.table_path);
        let input = self
            .file_io
            .new_input(&path)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let file_size = if entry.file_size > 0 {
            entry.file_size as u64
        } else {
            input
                .metadata()
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?
                .size
        };
        let file_reader = input
            .reader_with_size(file_size)
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let context = &self.index_context;
        BitmapGlobalIndexReader::open_with_context(Box::new(file_reader), file_size, context).await
    }

    pub(super) fn fallback_scan_plan(
        &self,
        entries: &[&GlobalIndexEntry],
        selected: &[bool],
    ) -> FallbackScanPlan {
        let mut plan = FallbackScanPlan::default();
        let mut btree_total = 0i64;
        let mut bitmap_total = 0i64;
        let mut btree_valid = true;
        let mut bitmap_valid = true;

        for (entry, selected) in entries.iter().zip(selected) {
            if !selected {
                continue;
            }
            match entry.index_type {
                GlobalIndexFileKind::BTree => {
                    plan.selected_btree += 1;
                    btree_valid &= add_file_size(&mut btree_total, entry.file_size);
                }
                GlobalIndexFileKind::Bitmap => {
                    plan.selected_bitmap += 1;
                    bitmap_valid &= add_file_size(&mut bitmap_total, entry.file_size);
                }
                GlobalIndexFileKind::Multivalue => {
                    plan.selected_bitmap += 1;
                    bitmap_valid &= add_file_size(&mut bitmap_total, entry.file_size);
                }
                GlobalIndexFileKind::FM
                | GlobalIndexFileKind::RTree
                | GlobalIndexFileKind::FullText => {}
            }
        }

        let btree_limit = entries
            .iter()
            .find(|e| matches!(e.index_type, GlobalIndexFileKind::BTree))
            .map_or(self.btree_fallback_scan_max_size, |entry| {
                self.btree_fallback_limit(entry)
            });
        let bitmap_limit = entries
            .iter()
            .find(|e| {
                matches!(
                    e.index_type,
                    GlobalIndexFileKind::Bitmap | GlobalIndexFileKind::Multivalue
                )
            })
            .and_then(|entry| self.field_options(entry))
            .map_or(self.bitmap_fallback_scan_max_size, |s| s.bitmap_fallback);
        plan.allow_btree =
            plan.selected_btree > 0 && btree_valid && btree_limit > 0 && btree_total <= btree_limit;
        plan.allow_bitmap = plan.selected_bitmap > 0
            && bitmap_valid
            && bitmap_limit > 0
            && bitmap_total <= bitmap_limit;
        plan
    }

    /// Return a reader to the cache for future reuse.
    pub(super) fn return_reader(&self, resolved_path: String, reader: BTreeIndexReader<BoxedCmp>) {
        let mut cache = self.reader_cache.lock().unwrap();
        cache.insert(resolved_path, reader);
    }
}
