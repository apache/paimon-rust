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

//! Java-compatible `.row` file format.
//!
//! Layout reference:
//! `org.apache.paimon.format.row.RowFormatWriter` in paimon-java.

use super::{FilePredicates, FormatFileReader, FormatFileWriter, FormatWriteResult};
#[cfg(test)]
use crate::arrow::build_target_arrow_schema;
use crate::arrow::{
    build_read_arrow_schema, convert_arrow_fields, is_variant_arrow_fields, paimon_arrow_field,
    paimon_type_to_arrow, variant_arrow_type, ArrowLayout,
};
use crate::io::metadata_cache::{FileMetadataCache, FormatKey};
use crate::io::{FileFormatMetadataCacheContext, FileRead, FileWrite, OutputFile};
use crate::spec::{CoreOptions, DataField, DataType, IntType, VarBinaryType, VariantType};
use crate::table::{ArrowRecordBatchStream, RowRange};
use crate::Error;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, Int8Builder, LargeBinaryBuilder,
    StringBuilder, Time32MillisecondBuilder, TimestampMicrosecondBuilder,
    TimestampMillisecondBuilder, TimestampNanosecondBuilder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeListArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    ListArray, MapArray, RecordBatch, RecordBatchOptions, StringArray, StructArray,
    Time32MillisecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType as ArrowDataType, Field, Fields, SchemaRef, TimeUnit};
use async_stream::try_stream;
use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream::FuturesOrdered, StreamExt};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

pub(crate) struct RowFormatReader {
    metadata_cache_enabled: bool,
    projections: Vec<(usize, DataField, Vec<String>, Vec<bool>)>,
}

impl Default for RowFormatReader {
    fn default() -> Self {
        Self {
            metadata_cache_enabled: true,
            projections: Vec::new(),
        }
    }
}

impl RowFormatReader {
    pub(crate) fn with_options(options: &HashMap<String, String>) -> Self {
        Self {
            // Format-table files may be replaced in place, even with the same size.
            metadata_cache_enabled: !CoreOptions::new(options).is_format_table(),
            projections: Vec::new(),
        }
    }

    /// A Java .row file stores MAP key validity only in its data blocks.
    /// Cache one flag per physical MAP alongside the immutable file index.
    /// Format tables may replace files in place and bypass both caches.
    pub(crate) async fn resolve_map_keys(
        &self,
        reader: Box<dyn FileRead>,
        size: u64,
        fields: &mut [DataField],
    ) -> crate::Result<()> {
        struct MapKeys(Vec<bool>);
        let cache = self.metadata_cache(reader.as_ref());
        let key = cache
            .as_ref()
            .and_then(|c| c.format_file_key(reader.as_ref()));
        let load = || async {
            let mut observed = fields.to_vec();
            for field in &mut observed {
                field.visit_map_keys(&mut |nullable| *nullable = false);
            }
            let mut batches = self
                .read_batch_stream(reader, size, fields, None, None, None)
                .await?;
            while let Some(batch) = batches.next().await {
                let batch = batch?;
                for ((field, source), values) in
                    observed.iter_mut().zip(fields.iter()).zip(batch.columns())
                {
                    if field.needs_map_layout() {
                        field.observe_map_keys(source, &values.to_data());
                    }
                }
                if !observed.iter().any(DataField::needs_map_layout) {
                    break;
                }
            }
            let mut flags = Vec::new();
            for field in &mut observed {
                field.visit_map_keys(&mut |nullable| flags.push(*nullable));
            }
            Ok::<_, Error>(Arc::new(MapKeys(flags)))
        };
        let layout = match (cache, key) {
            (Some(cache), Some(file)) => {
                let bytes = file.capacity();
                cache
                    .get_or_try_insert_with(
                        Some(FormatKey::Row { file, size }),
                        bytes,
                        load,
                        |flags| std::mem::size_of::<MapKeys>() + flags.0.capacity(),
                    )
                    .await?
            }
            _ => load().await?,
        };
        let mut flags = layout.0.iter();
        for field in fields {
            field.visit_map_keys(&mut |nullable| *nullable = flags.next().copied().unwrap_or(true));
        }
        Ok(())
    }

    fn metadata_cache(&self, reader: &dyn FileRead) -> Option<Arc<FileMetadataCache<FormatKey>>> {
        if !self.metadata_cache_enabled {
            return None;
        }
        reader
            .file_format_metadata_cache()
            .and_then(|cache| cache.downcast_ref::<FileFormatMetadataCacheContext>())
            .and_then(FileFormatMetadataCacheContext::metadata_cache)
    }

    pub(crate) fn for_sidecar(
        options: &HashMap<String, String>,
        physical: &[DataField],
        projected: &[DataField],
    ) -> super::ConfiguredFormatReader {
        let mut reader = Self::with_options(options);
        for (idx, source) in physical.iter().enumerate() {
            if !matches!(source.data_type(), DataType::Variant(_)) {
                continue;
            }
            // One physical slot cannot carry two different extracted structs (or
            // an extracted struct and the raw Variant). Check the logical request
            // before read_data_fields collapses it to one entry per physical ID.
            let mut uses = projected.iter().filter(|f| f.id() == source.id());
            let Some(target) = uses.next() else {
                continue;
            };
            if uses.next().is_some()
                || !crate::spec::is_variant_extraction_row_type(target.data_type())
            {
                continue;
            }
            let DataType::Row(row) = target.data_type() else {
                continue;
            };
            let spec: Option<Vec<_>> = row
                .fields()
                .iter()
                .map(|f| {
                    // Even a non-strict cast can produce NULL (e.g. a missing
                    // key). Building a required child here would enforce its
                    // constraint before residual predicates discard rows.
                    if !matches!(f.data_type(), DataType::Float(_)) || !f.data_type().is_nullable()
                    {
                        return None;
                    }
                    let m = crate::spec::parse_variant_metadata(f.description()?).ok()?;
                    Some((
                        crate::variant::top_level_path_key(m.path()).ok()??,
                        m.fail_on_error(),
                    ))
                })
                .collect();
            if let Some(spec) = spec {
                let (keys, flags) = spec.into_iter().unzip();
                reader.projections.push((
                    idx,
                    DataField::new(
                        source.id(),
                        source.name().to_string(),
                        // The synthetic extraction type describes the request, not
                        // the source's validity bitmap. Preserve SQL NULL parents.
                        DataType::Row(crate::spec::RowType::with_nullable(
                            target.data_type().is_nullable() || source.data_type().is_nullable(),
                            row.fields().to_vec(),
                        )),
                    ),
                    keys,
                    flags,
                ));
            }
        }
        super::configure_format_reader(
            Box::new(reader),
            super::FormatReadFields {
                data_schema: physical,
                projected,
            },
        )
    }
}

pub(crate) struct RowFormatWriter {
    writer: Box<dyn FileWrite>,
    row_type: Vec<DataField>,
    block_size_threshold: usize,
    zstd_level: i32,
    block_writer: RowBlockWriter,
    block_compressed_sizes: Vec<i64>,
    block_uncompressed_sizes: Vec<i64>,
    block_row_starts: Vec<i64>,
    bytes_written: u64,
    total_row_count: i64,
}

const DEFAULT_BLOCK_SIZE: usize = 65_536;
const DEFAULT_BATCH_SIZE: usize = 1024;
const ROW_BLOCK_READ_CONCURRENCY: usize = 8;
const ROW_READ_MAX_COMPRESSED_BYTES: i64 = 1024 * 1024;
const FOOTER_SIZE: u64 = 32;
const ROW_METADATA_MIN_TAIL_SIZE: u64 = 4 * 1024;
const ROW_METADATA_MAX_TAIL_SIZE: u64 = 64 * 1024;
const ROW_MAGIC: i32 = 0x524F5753;
const ROW_VERSION: u8 = 1;

struct RowFileMetadata {
    index: RowBlockIndex,
    total_rows: usize,
}

async fn load_cached_row_file_metadata(
    cache: &FileMetadataCache<FormatKey>,
    reader: &dyn FileRead,
    file_size: u64,
) -> crate::Result<Arc<RowFileMetadata>> {
    let file = cache.format_file_key(reader);
    let key_heap_bytes = file.as_ref().map_or(0, String::capacity);
    let key = file.map(|file| FormatKey::Row {
        file,
        // ROW sidecars are immutable; size separates supported replacements.
        size: file_size,
    });
    cache
        .get_or_try_insert_with(
            key,
            key_heap_bytes,
            || load_row_file_metadata(reader, file_size),
            |metadata| {
                std::mem::size_of::<RowFileMetadata>().saturating_add(metadata.index.heap_bytes())
            },
        )
        .await
}

impl RowFormatWriter {
    pub(crate) async fn new(
        output: &OutputFile,
        schema: SchemaRef,
        row_type: Vec<DataField>,
        zstd_level: i32,
    ) -> crate::Result<Self> {
        validate_supported_types(&row_type)?;
        validate_arrow_schema_for_row(&schema, &row_type)?;

        Ok(Self {
            writer: output.writer().await?,
            row_type,
            block_size_threshold: DEFAULT_BLOCK_SIZE,
            zstd_level,
            block_writer: RowBlockWriter::new(),
            block_compressed_sizes: Vec::new(),
            block_uncompressed_sizes: Vec::new(),
            block_row_starts: Vec::new(),
            bytes_written: 0,
            total_row_count: 0,
        })
    }

    async fn flush_block(&mut self) -> crate::Result<()> {
        if self.block_writer.row_count() == 0 {
            return Ok(());
        }

        self.block_row_starts
            .push(self.total_row_count - self.block_writer.row_count() as i64);
        let uncompressed = self.block_writer.finish();
        self.block_uncompressed_sizes
            .push(
                i64::try_from(uncompressed.len()).map_err(|e| Error::DataInvalid {
                    message: "Row block is too large".to_string(),
                    source: Some(Box::new(e)),
                })?,
            );

        let compressed = zstd::bulk::compress(&uncompressed, self.zstd_level).map_err(|e| {
            Error::DataInvalid {
                message: format!("Failed to compress row block: {e}"),
                source: Some(Box::new(e)),
            }
        })?;
        self.block_compressed_sizes
            .push(
                i64::try_from(compressed.len()).map_err(|e| Error::DataInvalid {
                    message: "Compressed row block is too large".to_string(),
                    source: Some(Box::new(e)),
                })?,
            );
        self.bytes_written += compressed.len() as u64;
        self.writer.write(Bytes::from(compressed)).await?;
        self.block_writer.reset();
        Ok(())
    }
}

#[async_trait]
impl FormatFileWriter for RowFormatWriter {
    async fn write(&mut self, batch: &RecordBatch) -> crate::Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        validate_arrow_schema_for_row(&batch.schema(), &self.row_type)?;
        if batch.num_columns() != self.row_type.len() {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row writer expected {} columns, got {}",
                    self.row_type.len(),
                    batch.num_columns()
                ),
                source: None,
            });
        }

        for row_idx in 0..batch.num_rows() {
            self.block_writer
                .write_row(batch, row_idx, &self.row_type)?;
            self.total_row_count += 1;
            if self.block_writer.estimated_size() >= self.block_size_threshold {
                self.flush_block().await?;
            }
        }
        Ok(())
    }

    fn num_bytes(&self) -> usize {
        self.bytes_written as usize + self.block_writer.estimated_size()
    }

    fn in_progress_size(&self) -> usize {
        self.block_writer.estimated_size()
    }

    fn pending_rows(&self) -> Option<usize> {
        Some(self.block_writer.row_count())
    }

    async fn flush(&mut self) -> crate::Result<()> {
        self.flush_block().await
    }

    async fn close(mut self: Box<Self>) -> crate::Result<FormatWriteResult> {
        self.flush_block().await?;

        let index_offset = self.bytes_written;
        let block_count = self.block_compressed_sizes.len();
        let index_bytes = RowBlockIndex::new(
            self.block_compressed_sizes,
            self.block_uncompressed_sizes,
            self.block_row_starts,
        )?
        .to_bytes()?;
        let index_length = index_bytes.len();
        self.writer.write(Bytes::from(index_bytes)).await?;
        self.bytes_written += index_length as u64;

        let footer = RowFileFooter {
            total_row_count: self.total_row_count,
            block_count: i32::try_from(block_count).map_err(|e| Error::DataInvalid {
                message: "Too many row blocks".to_string(),
                source: Some(Box::new(e)),
            })?,
            index_offset: i64::try_from(index_offset).map_err(|e| Error::DataInvalid {
                message: "Row index offset exceeds i64".to_string(),
                source: Some(Box::new(e)),
            })?,
            index_length: i32::try_from(index_length).map_err(|e| Error::DataInvalid {
                message: "Row index is too large".to_string(),
                source: Some(Box::new(e)),
            })?,
        };
        let footer_bytes = footer.to_bytes();
        self.writer.write(Bytes::from(footer_bytes)).await?;
        self.bytes_written += FOOTER_SIZE;
        self.writer.close().await?;
        Ok(FormatWriteResult::new(self.bytes_written))
    }
}

pub(super) fn row_type_from_arrow_schema(schema: &SchemaRef) -> crate::Result<Vec<DataField>> {
    convert_arrow_fields(schema.fields())
}

#[async_trait]
impl FormatFileReader for RowFormatReader {
    fn select_read_fields(
        &self,
        data_schema_fields: &[DataField],
        _projected_fields: &[DataField],
    ) -> Vec<DataField> {
        data_schema_fields.to_vec()
    }

    async fn read_batch_stream(
        &self,
        reader: Box<dyn FileRead>,
        file_size: u64,
        read_fields: &[DataField],
        predicates: Option<&FilePredicates>,
        batch_size: Option<usize>,
        row_selection: Option<Vec<RowRange>>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        validate_supported_types(read_fields)?;
        if file_size < FOOTER_SIZE {
            return Err(Error::DataInvalid {
                message: format!(".row file is too small: {file_size} bytes"),
                source: None,
            });
        }

        let metadata = match self.metadata_cache(reader.as_ref()) {
            Some(cache) => {
                load_cached_row_file_metadata(&cache, reader.as_ref(), file_size).await?
            }
            None => load_row_file_metadata(reader.as_ref(), file_size).await?,
        };
        let total_rows = metadata.total_rows;
        validate_row_selection(total_rows, row_selection.as_deref())?;
        // Public callers may supply unordered or overlapping ranges. Normalize
        // once so every block can seek directly to its overlapping window.
        let row_selection = row_selection.map(crate::table::merge_row_ranges);

        let mut output_fields = read_fields.to_vec();
        let mut predicate_fields = std::collections::HashSet::new();
        if let Some(fp) = predicates {
            for p in &fp.predicates {
                p.collect_leaf_field_indices(&mut predicate_fields);
            }
        }
        let mut projections = HashMap::new();
        for (idx, field, keys, strict) in &self.projections {
            if predicate_fields.contains(idx) || (predicates.is_some() && strict.contains(&true)) {
                continue;
            }
            output_fields[*idx] = field.clone();
            projections.insert(
                *idx,
                FloatProjectionState::new(keys.clone(), strict.clone()),
            );
        }
        let schema = build_read_arrow_schema(&output_fields)?;
        let row_type = read_fields.to_vec();
        let batch_size = batch_size.unwrap_or(DEFAULT_BATCH_SIZE);

        let blocks_to_read = blocks_to_read(&metadata.index, total_rows, row_selection.as_deref());
        let predicates = predicates.map(|fp| FilePredicates {
            predicates: fp.predicates.clone(),
            row_filter_factory: None,
            file_fields: fp.file_fields.clone(),
        });
        Ok(try_stream! {
            let index = &metadata.index;
            let mut block_ranges =
                block_read_ranges(index, &blocks_to_read, row_selection.is_some()).peekable();
            let mut reads = FuturesOrdered::new();
            let mut buffered_blocks = 0;
            loop {
                // A merged request occupies one slot per block. Refill after
                // yielding its blocks so a consumer can stop within the read-ahead window.
                while let Some(blocks) = block_ranges.next_if(|blocks| {
                    buffered_blocks + blocks.len() <= ROW_BLOCK_READ_CONCURRENCY
                }) {
                    buffered_blocks += blocks.len();
                    reads.push_back(read_row_blocks(reader.as_ref(), index, blocks));
                }
                let Some(read) = reads.next().await else { break; };
                let (blocks, compressed) = read?;
                buffered_blocks -= blocks.len();
                // The range read already checked its length against the index.
                let mut remaining = compressed.as_ref();
                for block_idx in blocks {
                    let (block, rest) = remaining.split_at(index.block_compressed_size(block_idx) as usize);
                    remaining = rest;
                    let data = decompress_row_block(block, index, block_idx)?;
                    let block_start = index.block_row_start(block_idx);
                    let block_end = if block_idx + 1 < index.block_count() {
                        index.block_row_start(block_idx + 1)
                    } else {
                        total_rows
                    };
                    let selected = selected_local_indices(block_start, block_end, row_selection.as_deref());

                    for chunk in selected.chunks(batch_size) {
                        let batch = decode_row_block_projected(&data, &row_type, &output_fields, schema.clone(), chunk, &mut projections)?;
                        let batch = match predicates.as_ref() {
                            Some(fp) => crate::arrow::residual::filter_record_batch_by_predicates(
                                batch, fp, &row_type,
                            )?,
                            None => batch,
                        };
                        yield batch;
                    }
                }
            }
        }
        .boxed())
    }
}

async fn load_row_file_metadata(
    reader: &dyn FileRead,
    file_size: u64,
) -> crate::Result<Arc<RowFileMetadata>> {
    let footer_start = file_size - FOOTER_SIZE;
    // Allow about 16 bytes of delta-encoded metadata per 64 KiB of file data.
    let tail_size = file_size
        .div_ceil(4 * 1024)
        .clamp(ROW_METADATA_MIN_TAIL_SIZE, ROW_METADATA_MAX_TAIL_SIZE);
    let tail_start = file_size.saturating_sub(tail_size);
    let tail = read_row_range(reader, tail_start..file_size).await?;
    let footer = RowFileFooter::from_bytes(&tail[(footer_start - tail_start) as usize..])?;
    if footer.index_offset < 0 || footer.index_length < 0 {
        return Err(Error::DataInvalid {
            message: format!(
                "Invalid .row footer index offset/length: {}/{}",
                footer.index_offset, footer.index_length
            ),
            source: None,
        });
    }
    let index_start = footer.index_offset as u64;
    let index_end = index_start
        .checked_add(footer.index_length as u64)
        .ok_or_else(|| Error::DataInvalid {
            message: ".row index range overflows u64".to_string(),
            source: None,
        })?;
    if index_end > footer_start {
        return Err(Error::DataInvalid {
            message: format!(
                ".row index range [{index_start}, {index_end}) exceeds footer start {footer_start}"
            ),
            source: None,
        });
    }
    let index_bytes = if index_start >= tail_start {
        tail.slice((index_start - tail_start) as usize..(index_end - tail_start) as usize)
    } else {
        read_row_range(reader, index_start..index_end).await?
    };
    let index = RowBlockIndex::from_bytes(index_bytes.as_ref())?;
    let footer_block_count =
        usize::try_from(footer.block_count).map_err(|e| Error::DataInvalid {
            message: format!("Invalid .row footer block count {}", footer.block_count),
            source: Some(Box::new(e)),
        })?;
    if index.block_count() != footer_block_count {
        return Err(Error::DataInvalid {
            message: format!(
                ".row footer block count {} does not match index block count {}",
                footer.block_count,
                index.block_count()
            ),
            source: None,
        });
    }
    let total_rows = usize::try_from(footer.total_row_count).map_err(|e| Error::DataInvalid {
        message: format!("Invalid .row total row count {}", footer.total_row_count),
        source: Some(Box::new(e)),
    })?;
    index.validate_for_file(total_rows, index_start)?;
    Ok(Arc::new(RowFileMetadata { index, total_rows }))
}

fn block_read_ranges<'a>(
    index: &'a RowBlockIndex,
    blocks: &'a [usize],
    coalesce_adjacent: bool,
) -> impl Iterator<Item = Range<usize>> + 'a {
    blocks
        .chunk_by(move |&previous, &next| coalesce_adjacent && next == previous + 1)
        .flat_map(move |run| {
            // Short runs fit within one read-ahead window. Read long runs one
            // block at a time so an early stop doesn't wait on a large request.
            let coalesce = run.len() <= ROW_BLOCK_READ_CONCURRENCY;
            let mut blocks = run.iter().copied().peekable();
            std::iter::from_fn(move || {
                let start = blocks.next()?;
                let offset = index.block_offset(start);
                let mut end = start + 1;
                // A large block can still be read on its own.
                while coalesce
                    && blocks
                        .next_if(|&next| {
                            index.block_end_offset(next) - offset <= ROW_READ_MAX_COMPRESSED_BYTES
                        })
                        .is_some()
                {
                    end += 1;
                }
                Some(start..end)
            })
        })
}

async fn read_row_blocks(
    reader: &dyn FileRead,
    index: &RowBlockIndex,
    blocks: Range<usize>,
) -> crate::Result<(Range<usize>, Bytes)> {
    let start = index.block_offset(blocks.start) as u64;
    let end = index.block_end_offset(blocks.end - 1) as u64;
    Ok((blocks, read_row_range(reader, start..end).await?))
}

async fn read_row_range(reader: &dyn FileRead, range: Range<u64>) -> crate::Result<Bytes> {
    let expected = range.end - range.start;
    let bytes = reader.read(range.clone()).await?;
    if bytes.len() as u64 != expected {
        return Err(Error::DataInvalid {
            message: format!(
                ".row range {range:?} expected {expected} bytes, got {}",
                bytes.len()
            ),
            source: None,
        });
    }
    Ok(bytes)
}

fn decompress_row_block(
    compressed: &[u8],
    index: &RowBlockIndex,
    block_idx: usize,
) -> crate::Result<Vec<u8>> {
    let uncompressed_size = index.block_uncompressed_size(block_idx)?;
    zstd::bulk::decompress(compressed, uncompressed_size).map_err(|e| Error::DataInvalid {
        message: format!("Failed to decompress .row block {block_idx}: {e}"),
        source: Some(Box::new(e)),
    })
}

fn validate_arrow_schema_for_row(schema: &SchemaRef, fields: &[DataField]) -> crate::Result<()> {
    if schema.fields().len() != fields.len() {
        return Err(Error::DataInvalid {
            message: format!(
                ".row writer expected {} schema fields, got {}",
                fields.len(),
                schema.fields().len()
            ),
            source: None,
        });
    }

    for (arrow_field, field) in schema.fields().iter().zip(fields) {
        validate_arrow_type_for_row_field(
            field.name(),
            arrow_field.data_type(),
            field.data_type(),
        )?;
    }
    Ok(())
}

fn validate_arrow_type_for_row_field(
    field_name: &str,
    arrow_type: &ArrowDataType,
    paimon_type: &DataType,
) -> crate::Result<()> {
    let matches = match (arrow_type, paimon_type) {
        (ArrowDataType::Boolean, DataType::Boolean(_))
        | (ArrowDataType::Int8, DataType::TinyInt(_))
        | (ArrowDataType::Int16, DataType::SmallInt(_))
        | (ArrowDataType::Int32, DataType::Int(_))
        | (ArrowDataType::Int64, DataType::BigInt(_))
        | (ArrowDataType::Float32, DataType::Float(_))
        | (ArrowDataType::Float64, DataType::Double(_))
        | (ArrowDataType::Utf8, DataType::Char(_) | DataType::VarChar(_))
        | (
            ArrowDataType::Binary,
            DataType::Binary(_)
            | DataType::VarBinary(_)
            | DataType::Geometry(_)
            | DataType::Geography(_),
        )
        | (ArrowDataType::LargeBinary, DataType::Blob(_))
        | (ArrowDataType::Date32, DataType::Date(_))
        | (ArrowDataType::Time32(TimeUnit::Millisecond), DataType::Time(_)) => true,
        (ArrowDataType::Struct(fields), DataType::Variant(_)) => is_variant_arrow_fields(fields),
        (ArrowDataType::Timestamp(unit, tz), DataType::Timestamp(t)) => {
            timestamp_unit_matches(*unit, t.precision()) && tz.is_none()
        }
        (ArrowDataType::Timestamp(unit, tz), DataType::LocalZonedTimestamp(t)) => {
            timestamp_unit_matches(*unit, t.precision()) && tz.is_some()
        }
        (ArrowDataType::Decimal128(precision, scale), DataType::Decimal(d)) => {
            u32::from(*precision) == d.precision() && u32::try_from(*scale).ok() == Some(d.scale())
        }
        (ArrowDataType::List(child), DataType::Array(a)) => {
            validate_arrow_type_for_row_field(field_name, child.data_type(), a.element_type())?;
            true
        }
        (ArrowDataType::FixedSizeList(child, size), DataType::Vector(v)) => {
            validate_arrow_type_for_row_field(field_name, child.data_type(), v.element_type())?;
            *size == v.length() as i32
        }
        (ArrowDataType::Map(entries, _) | ArrowDataType::List(entries), DataType::Map(m)) => {
            validate_arrow_map_entries(
                field_name,
                entries.data_type(),
                m.key_type(),
                m.value_type(),
            )?;
            true
        }
        (ArrowDataType::Map(entries, _), DataType::Multiset(m)) => {
            validate_arrow_map_entries(
                field_name,
                entries.data_type(),
                m.element_type(),
                &DataType::Int(IntType::new()),
            )?;
            true
        }
        (ArrowDataType::Struct(arrow_fields), DataType::Row(r)) => {
            if arrow_fields.len() != r.fields().len() {
                return Err(Error::Unsupported {
                    message: format!(
                        ".row writer field '{field_name}' expects {} struct fields, got {}",
                        r.fields().len(),
                        arrow_fields.len()
                    ),
                });
            }
            for (arrow_field, child_field) in arrow_fields.iter().zip(r.fields()) {
                validate_arrow_type_for_row_field(
                    child_field.name(),
                    arrow_field.data_type(),
                    child_field.data_type(),
                )?;
            }
            true
        }
        _ => false,
    };

    if matches {
        Ok(())
    } else {
        Err(Error::Unsupported {
            message: format!(
                ".row writer does not support Arrow type {arrow_type:?} for field '{field_name}' inferred as {paimon_type:?}"
            ),
        })
    }
}

fn validate_arrow_map_entries(
    field_name: &str,
    entries_type: &ArrowDataType,
    key_type: &DataType,
    value_type: &DataType,
) -> crate::Result<()> {
    let ArrowDataType::Struct(entries) = entries_type else {
        return Err(Error::Unsupported {
            message: format!(
                ".row writer map field '{field_name}' expects struct entries, got {entries_type:?}"
            ),
        });
    };
    if entries.len() != 2 {
        return Err(Error::Unsupported {
            message: format!(
                ".row writer map field '{field_name}' expects key/value entries, got {} fields",
                entries.len()
            ),
        });
    }
    validate_arrow_type_for_row_field(field_name, entries[0].data_type(), key_type)?;
    validate_arrow_type_for_row_field(field_name, entries[1].data_type(), value_type)
}

fn timestamp_unit_matches(unit: TimeUnit, precision: u32) -> bool {
    match precision {
        0 => matches!(unit, TimeUnit::Second | TimeUnit::Millisecond),
        1..=3 => unit == TimeUnit::Millisecond,
        4..=6 => unit == TimeUnit::Microsecond,
        _ => unit == TimeUnit::Nanosecond,
    }
}

fn validate_supported_types(fields: &[DataField]) -> crate::Result<()> {
    for field in fields {
        validate_supported_type(field.data_type())?;
    }
    Ok(())
}

fn validate_supported_type(data_type: &DataType) -> crate::Result<()> {
    match data_type {
        DataType::Boolean(_)
        | DataType::TinyInt(_)
        | DataType::SmallInt(_)
        | DataType::Int(_)
        | DataType::BigInt(_)
        | DataType::Float(_)
        | DataType::Double(_)
        | DataType::Char(_)
        | DataType::VarChar(_)
        | DataType::Binary(_)
        | DataType::VarBinary(_)
        | DataType::Geometry(_)
        | DataType::Geography(_)
        | DataType::Variant(_)
        | DataType::Blob(_)
        | DataType::Date(_)
        | DataType::Time(_)
        | DataType::Timestamp(_)
        | DataType::LocalZonedTimestamp(_)
        | DataType::Decimal(_) => Ok(()),
        DataType::Array(a) => validate_supported_type(a.element_type()),
        DataType::Map(m) => {
            validate_supported_type(m.key_type())?;
            validate_supported_type(m.value_type())
        }
        DataType::Multiset(m) => validate_supported_type(m.element_type()),
        DataType::Row(r) => {
            for child in r.fields() {
                validate_supported_type(child.data_type())?;
            }
            Ok(())
        }
        DataType::Vector(v) => validate_supported_type(v.element_type()),
    }
}

struct RowBlockWriter {
    data: Vec<u8>,
    offsets: Vec<i32>,
}

impl RowBlockWriter {
    fn new() -> Self {
        Self {
            data: Vec::with_capacity(DEFAULT_BLOCK_SIZE),
            offsets: Vec::new(),
        }
    }

    fn row_count(&self) -> usize {
        self.offsets.len()
    }

    fn estimated_size(&self) -> usize {
        self.data.len() + self.offsets.len() * 4 + 4
    }

    fn write_row(
        &mut self,
        batch: &RecordBatch,
        row_idx: usize,
        fields: &[DataField],
    ) -> crate::Result<()> {
        self.offsets.push(
            i32::try_from(self.data.len()).map_err(|e| Error::DataInvalid {
                message: "Row block offset exceeds i32".to_string(),
                source: Some(Box::new(e)),
            })?,
        );
        let header_size = fields.len().div_ceil(8);
        let header_start = self.data.len();
        self.data.resize(header_start + header_size, 0);

        for (col_idx, field) in fields.iter().enumerate() {
            let array = batch.column(col_idx);
            if array.is_null(row_idx) {
                self.data[header_start + col_idx / 8] |= 1 << (col_idx % 8);
            } else {
                write_field_value(&mut self.data, array, row_idx, field.data_type())?;
            }
        }
        Ok(())
    }

    fn finish(&mut self) -> Vec<u8> {
        let mut out = std::mem::take(&mut self.data);
        for offset in &self.offsets {
            out.extend_from_slice(&offset.to_le_bytes());
        }
        out.extend_from_slice(&(self.offsets.len() as i32).to_le_bytes());
        self.offsets.clear();
        out
    }

    fn reset(&mut self) {
        self.data.clear();
        self.offsets.clear();
    }
}

fn write_field_value(
    out: &mut Vec<u8>,
    array: &ArrayRef,
    row_idx: usize,
    data_type: &DataType,
) -> crate::Result<()> {
    match data_type {
        DataType::Boolean(_) => write_bool(
            out,
            downcast::<BooleanArray>(array, data_type)?.value(row_idx),
        ),
        DataType::TinyInt(_) => {
            out.push(downcast::<Int8Array>(array, data_type)?.value(row_idx) as u8)
        }
        DataType::SmallInt(_) => out.extend_from_slice(
            &downcast::<Int16Array>(array, data_type)?
                .value(row_idx)
                .to_le_bytes(),
        ),
        DataType::Int(_) => out.extend_from_slice(
            &downcast::<Int32Array>(array, data_type)?
                .value(row_idx)
                .to_le_bytes(),
        ),
        DataType::BigInt(_) => out.extend_from_slice(
            &downcast::<Int64Array>(array, data_type)?
                .value(row_idx)
                .to_le_bytes(),
        ),
        DataType::Float(_) => out.extend_from_slice(
            &downcast::<Float32Array>(array, data_type)?
                .value(row_idx)
                .to_bits()
                .to_le_bytes(),
        ),
        DataType::Double(_) => out.extend_from_slice(
            &downcast::<Float64Array>(array, data_type)?
                .value(row_idx)
                .to_bits()
                .to_le_bytes(),
        ),
        DataType::Char(_) | DataType::VarChar(_) => write_bytes(
            out,
            downcast::<StringArray>(array, data_type)?
                .value(row_idx)
                .as_bytes(),
        ),
        DataType::Binary(_)
        | DataType::VarBinary(_)
        | DataType::Geometry(_)
        | DataType::Geography(_) => write_bytes(
            out,
            downcast::<BinaryArray>(array, data_type)?.value(row_idx),
        ),
        DataType::Blob(_) => write_bytes(
            out,
            downcast::<LargeBinaryArray>(array, data_type)?.value(row_idx),
        ),
        DataType::Variant(_) => {
            let row = downcast::<StructArray>(array, data_type)?;
            write_variant_struct(out, row, row_idx)?;
        }
        DataType::Date(_) => out.extend_from_slice(
            &downcast::<Date32Array>(array, data_type)?
                .value(row_idx)
                .to_le_bytes(),
        ),
        DataType::Time(_) => out.extend_from_slice(
            &downcast::<Time32MillisecondArray>(array, data_type)?
                .value(row_idx)
                .to_le_bytes(),
        ),
        DataType::Timestamp(t) => write_timestamp(out, array, row_idx, t.precision())?,
        DataType::LocalZonedTimestamp(t) => write_timestamp(out, array, row_idx, t.precision())?,
        DataType::Decimal(d) => {
            let value = downcast::<Decimal128Array>(array, data_type)?.value(row_idx);
            if d.precision() <= 18 {
                let compact = i64::try_from(value).map_err(|e| Error::DataInvalid {
                    message: format!("Decimal value {value} does not fit compact i64 encoding"),
                    source: Some(Box::new(e)),
                })?;
                out.extend_from_slice(&compact.to_le_bytes());
            } else {
                write_bytes(out, &i128_to_java_bigint_bytes(value));
            }
        }
        DataType::Array(a) => {
            let list = downcast::<ListArray>(array, data_type)?;
            let offsets = list.value_offsets();
            let start = offsets[row_idx] as usize;
            let end = offsets[row_idx + 1] as usize;
            write_array_slice(out, list.values(), start, end, a.element_type())?;
        }
        DataType::Map(m) => {
            if let Some(list) = array.as_any().downcast_ref::<ListArray>() {
                // A Java MAP default may contain a NULL key, which cannot be
                // represented by Arrow MapArray. Both layouts encode two arrays.
                let entries = downcast::<StructArray>(list.values(), data_type)?;
                let start = list.value_offsets()[row_idx] as usize;
                let end = list.value_offsets()[row_idx + 1] as usize;
                write_array_slice(out, entries.column(0), start, end, m.key_type())?;
                write_array_slice(out, entries.column(1), start, end, m.value_type())?;
            } else {
                let map = downcast::<MapArray>(array, data_type)?;
                write_map_value(out, map, row_idx, m.key_type(), m.value_type())?;
            }
        }
        DataType::Multiset(m) => {
            let map = downcast::<MapArray>(array, data_type)?;
            let count_type = DataType::Int(IntType::new());
            write_map_value(out, map, row_idx, m.element_type(), &count_type)?;
        }
        DataType::Row(r) => {
            let row = downcast::<StructArray>(array, data_type)?;
            write_struct_row(out, row, row_idx, r.fields())?;
        }
        DataType::Vector(v) => {
            let vector = downcast::<FixedSizeListArray>(array, data_type)?;
            let values = vector.value(row_idx);
            if values.null_count() != 0 {
                return Err(Error::DataInvalid {
                    message: ".row VECTOR elements must not be null".into(),
                    source: None,
                });
            }
            // Unlike ARRAY, Java writes no element null bitmap for VECTOR.
            write_var_u32(out, v.length());
            for index in 0..values.len() {
                write_field_value(out, &values, index, v.element_type())?;
            }
        }
    }
    Ok(())
}

fn write_variant_struct(out: &mut Vec<u8>, row: &StructArray, row_idx: usize) -> crate::Result<()> {
    if row.num_columns() != 2 {
        return Err(Error::DataInvalid {
            message: format!(".row variant expected 2 columns, got {}", row.num_columns()),
            source: None,
        });
    }
    let value = row.column(0);
    let metadata = row.column(1);
    if value.is_null(row_idx) || metadata.is_null(row_idx) {
        return Err(Error::DataInvalid {
            message: ".row variant value/metadata children must be non-null".to_string(),
            source: None,
        });
    }
    let value = value
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| Error::DataInvalid {
            message: format!(
                ".row variant value must be BinaryArray, got {:?}",
                value.data_type()
            ),
            source: None,
        })?;
    let metadata = metadata
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| Error::DataInvalid {
            message: format!(
                ".row variant metadata must be BinaryArray, got {:?}",
                metadata.data_type()
            ),
            source: None,
        })?;

    let value = value.value(row_idx);
    let metadata = metadata.value(row_idx);
    VariantType::validate_payload(value, metadata)?;
    write_bytes(out, value);
    write_bytes(out, metadata);
    Ok(())
}

fn write_array_slice(
    out: &mut Vec<u8>,
    values: &ArrayRef,
    start: usize,
    end: usize,
    element_type: &DataType,
) -> crate::Result<()> {
    if end < start {
        return Err(Error::DataInvalid {
            message: format!(".row array has invalid offsets [{start}, {end})"),
            source: None,
        });
    }
    let len = end - start;
    write_var_u32_checked(out, len)?;
    let null_bitmap_bytes = len.div_ceil(8);
    let null_start = out.len();
    out.resize(null_start + null_bitmap_bytes, 0);
    for local_idx in 0..len {
        let value_idx = start + local_idx;
        if values.is_null(value_idx) {
            out[null_start + local_idx / 8] |= 1 << (local_idx % 8);
        } else {
            write_field_value(out, values, value_idx, element_type)?;
        }
    }
    Ok(())
}

fn write_map_value(
    out: &mut Vec<u8>,
    map: &MapArray,
    row_idx: usize,
    key_type: &DataType,
    value_type: &DataType,
) -> crate::Result<()> {
    let offsets = map.value_offsets();
    let start = offsets[row_idx] as usize;
    let end = offsets[row_idx + 1] as usize;
    write_array_slice(out, map.keys(), start, end, key_type)?;
    write_array_slice(out, map.values(), start, end, value_type)
}

fn write_struct_row(
    out: &mut Vec<u8>,
    row: &StructArray,
    row_idx: usize,
    fields: &[DataField],
) -> crate::Result<()> {
    if row.num_columns() != fields.len() {
        return Err(Error::DataInvalid {
            message: format!(
                ".row struct expected {} columns, got {}",
                fields.len(),
                row.num_columns()
            ),
            source: None,
        });
    }
    let header_size = fields.len().div_ceil(8);
    let header_start = out.len();
    out.resize(header_start + header_size, 0);
    for (field_idx, field) in fields.iter().enumerate() {
        let array = row.column(field_idx);
        if array.is_null(row_idx) {
            out[header_start + field_idx / 8] |= 1 << (field_idx % 8);
        } else {
            write_field_value(out, array, row_idx, field.data_type())?;
        }
    }
    Ok(())
}

fn downcast<'a, T: Array + 'static>(
    array: &'a ArrayRef,
    expected: &DataType,
) -> crate::Result<&'a T> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| Error::DataInvalid {
            message: format!(
                ".row array type mismatch for {:?}: got {:?}",
                expected,
                array.data_type()
            ),
            source: None,
        })
}

fn write_bool(out: &mut Vec<u8>, value: bool) {
    out.push(if value { 1 } else { 0 });
}

fn write_bytes(out: &mut Vec<u8>, value: &[u8]) {
    write_var_u32(out, value.len() as u32);
    out.extend_from_slice(value);
}

fn write_var_u32_checked(out: &mut Vec<u8>, value: usize) -> crate::Result<()> {
    let value = u32::try_from(value).map_err(|e| Error::DataInvalid {
        message: ".row variable-length value exceeds u32".to_string(),
        source: Some(Box::new(e)),
    })?;
    write_var_u32(out, value);
    Ok(())
}

fn write_var_u32(out: &mut Vec<u8>, mut value: u32) {
    while (value & !0x7f) != 0 {
        out.push(((value & 0x7f) as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn write_timestamp(
    out: &mut Vec<u8>,
    array: &ArrayRef,
    row_idx: usize,
    precision: u32,
) -> crate::Result<()> {
    let (millis, nanos_of_milli) = match array.data_type() {
        ArrowDataType::Timestamp(TimeUnit::Second, _) => (
            downcast::<TimestampSecondArray>(array, &DataType::Timestamp(Default::default()))?
                .value(row_idx)
                .checked_mul(1_000)
                .ok_or_else(|| Error::DataInvalid {
                    message: ".row timestamp second conversion overflow".to_string(),
                    source: None,
                })?,
            0,
        ),
        ArrowDataType::Timestamp(TimeUnit::Millisecond, _) => (
            downcast::<TimestampMillisecondArray>(array, &DataType::Timestamp(Default::default()))?
                .value(row_idx),
            0,
        ),
        ArrowDataType::Timestamp(TimeUnit::Microsecond, _) => {
            let micros = downcast::<TimestampMicrosecondArray>(
                array,
                &DataType::Timestamp(Default::default()),
            )?
            .value(row_idx);
            (
                micros.div_euclid(1_000),
                (micros.rem_euclid(1_000) * 1_000) as i32,
            )
        }
        ArrowDataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let nanos = downcast::<TimestampNanosecondArray>(
                array,
                &DataType::Timestamp(Default::default()),
            )?
            .value(row_idx);
            (
                nanos.div_euclid(1_000_000),
                nanos.rem_euclid(1_000_000) as i32,
            )
        }
        other => {
            return Err(Error::DataInvalid {
                message: format!(".row timestamp expects Arrow Timestamp, got {other:?}"),
                source: None,
            })
        }
    };

    out.extend_from_slice(&millis.to_le_bytes());
    if precision > 3 {
        write_var_u32(out, nanos_of_milli as u32);
    }
    Ok(())
}

#[cfg(test)]
fn decode_row_block(
    data: &[u8],
    fields: &[DataField],
    schema: SchemaRef,
    positions: &[usize],
) -> crate::Result<RecordBatch> {
    decode_row_block_projected(data, fields, fields, schema, positions, &mut HashMap::new())
}

struct FloatProjectionState {
    root_ids: crate::variant::RootIdOrder,
    keys: Vec<String>,
    strict: Vec<bool>,
    last: Option<(Vec<u8>, crate::variant::VariantFloat32Projection)>,
    offsets: Vec<usize>,
    values: Vec<Option<f32>>,
}
impl FloatProjectionState {
    fn new(keys: Vec<String>, strict: Vec<bool>) -> Self {
        Self {
            values: vec![None; keys.len()],
            root_ids: Default::default(),
            keys,
            strict,
            last: None,
            offsets: Vec::new(),
        }
    }
    fn append(
        &mut self,
        input: &mut BlockInput<'_>,
        builder: &mut ColumnBuilder,
    ) -> crate::Result<()> {
        let value = input.read_slice()?;
        let metadata = input.read_slice()?;
        self.root_ids.validate(value, metadata)?;
        if self.last.as_ref().is_none_or(|(m, _)| m != metadata) {
            self.last = Some((
                metadata.to_vec(),
                crate::variant::VariantFloat32Projection::new(metadata, &self.keys)?,
            ));
        }
        self.last.as_mut().unwrap().1.extract_float32_cast(
            value,
            metadata,
            &self.strict,
            &mut self.offsets,
            &mut self.values,
        )?;
        let ColumnBuilder::Row {
            columns,
            validities,
            len,
            ..
        } = builder
        else {
            unreachable!()
        };
        for (c, v) in columns.iter_mut().zip(&self.values) {
            let ColumnBuilder::F32(b) = c else {
                unreachable!()
            };
            b.append_option(*v);
        }
        validities.push(true);
        *len += 1;
        Ok(())
    }
}

fn decode_row_block_projected(
    data: &[u8],
    fields: &[DataField],
    output_fields: &[DataField],
    schema: SchemaRef,
    positions: &[usize],
    projections: &mut HashMap<usize, FloatProjectionState>,
) -> crate::Result<RecordBatch> {
    if fields.is_empty() {
        return RecordBatch::try_new_with_options(
            schema,
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(positions.len())),
        )
        .map_err(|e| Error::UnexpectedError {
            message: format!("Failed to build empty .row RecordBatch: {e}"),
            source: Some(Box::new(e)),
        });
    }

    let row_count = read_block_row_count(data)?;
    let offset_array_start =
        data.len()
            .checked_sub(4 + row_count * 4)
            .ok_or_else(|| Error::DataInvalid {
                message: ".row block is too small for row offsets".to_string(),
                source: None,
            })?;
    let mut builders = output_fields
        .iter()
        .map(|f| ColumnBuilder::new(f.data_type(), positions.len()))
        .collect::<crate::Result<Vec<_>>>()?;
    let header_size = fields.len().div_ceil(8);

    for &local_idx in positions {
        if local_idx >= row_count {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row selected local index {local_idx} exceeds block row count {row_count}"
                ),
                source: None,
            });
        }
        let offset = read_i32_le(data, offset_array_start + local_idx * 4)? as usize;
        let header_end = offset + header_size;
        if header_end > offset_array_start {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row row header range [{offset}, {header_end}) exceeds data section end {offset_array_start}"
                ),
                source: None,
            });
        }
        let mut input = BlockInput {
            data,
            position: header_end,
            data_end: offset_array_start,
        };
        for (field_idx, field) in fields.iter().enumerate() {
            if (data[offset + field_idx / 8] & (1 << (field_idx % 8))) != 0 {
                builders[field_idx].append_null();
            } else if let Some(proj) = projections.get_mut(&field_idx) {
                proj.append(&mut input, &mut builders[field_idx])?;
            } else {
                builders[field_idx].read_append(&mut input, field.data_type())?;
            }
        }
    }

    let columns = builders
        .into_iter()
        .map(ColumnBuilder::finish)
        .collect::<crate::Result<Vec<_>>>()?;
    RecordBatch::try_new(schema, columns).map_err(|e| Error::UnexpectedError {
        message: format!("Failed to build .row RecordBatch: {e}"),
        source: Some(Box::new(e)),
    })
}

fn read_block_row_count(data: &[u8]) -> crate::Result<usize> {
    if data.len() < 4 {
        return Err(Error::DataInvalid {
            message: ".row block is too small for row count".to_string(),
            source: None,
        });
    }
    let raw = read_i32_le(data, data.len() - 4)?;
    if raw < 0 {
        return Err(Error::DataInvalid {
            message: format!(".row block has negative row count {raw}"),
            source: None,
        });
    }
    let row_count = raw as usize;
    if data.len() < 4 + row_count * 4 {
        return Err(Error::DataInvalid {
            message: format!(
                ".row block row count {row_count} exceeds block length {}",
                data.len()
            ),
            source: None,
        });
    }
    Ok(row_count)
}

struct BlockInput<'a> {
    data: &'a [u8],
    position: usize,
    data_end: usize,
}

impl<'a> BlockInput<'a> {
    fn read_exact<const N: usize>(&mut self) -> crate::Result<[u8; N]> {
        let end = self.position + N;
        if end > self.data_end {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row read {N} bytes at offset {} exceeds data section end {}",
                    self.position, self.data_end
                ),
                source: None,
            });
        }
        let bytes = self.data[self.position..end].try_into().unwrap();
        self.position = end;
        Ok(bytes)
    }

    fn read_byte(&mut self) -> crate::Result<u8> {
        if self.position >= self.data_end {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row read byte at offset {} exceeds data section end {}",
                    self.position, self.data_end
                ),
                source: None,
            });
        }
        let value = self.data[self.position];
        self.position += 1;
        Ok(value)
    }

    fn read_bool(&mut self) -> crate::Result<bool> {
        self.read_byte().map(|b| b != 0)
    }

    fn read_i16(&mut self) -> crate::Result<i16> {
        self.read_exact::<2>().map(i16::from_le_bytes)
    }

    fn read_i32(&mut self) -> crate::Result<i32> {
        self.read_exact::<4>().map(i32::from_le_bytes)
    }

    fn read_i64(&mut self) -> crate::Result<i64> {
        self.read_exact::<8>().map(i64::from_le_bytes)
    }

    fn read_f32(&mut self) -> crate::Result<f32> {
        self.read_i32().map(|v| f32::from_bits(v as u32))
    }

    fn read_f64(&mut self) -> crate::Result<f64> {
        self.read_i64().map(|v| f64::from_bits(v as u64))
    }

    fn read_var_u32(&mut self) -> crate::Result<u32> {
        let mut result = 0u32;
        let mut shift = 0u32;
        loop {
            let b = self.read_byte()?;
            result |= u32::from(b & 0x7f) << shift;
            if (b & 0x80) == 0 {
                return Ok(result);
            }
            shift += 7;
            if shift >= 32 {
                return Err(Error::DataInvalid {
                    message: ".row varint overflow".to_string(),
                    source: None,
                });
            }
        }
    }

    fn read_bytes(&mut self) -> crate::Result<Vec<u8>> {
        self.read_slice().map(<[u8]>::to_vec)
    }
    fn read_slice(&mut self) -> crate::Result<&'a [u8]> {
        let len = self.read_var_u32()? as usize;
        let end = self.position + len;
        if end > self.data_end {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row byte field range [{}, {end}) exceeds data section end {}",
                    self.position, self.data_end
                ),
                source: None,
            });
        }
        let value = &self.data[self.position..end];
        self.position = end;
        Ok(value)
    }

    fn skip(&mut self, len: usize) -> crate::Result<usize> {
        let start = self.position;
        let end = self.position + len;
        if end > self.data_end {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row skip range [{start}, {end}) exceeds data section end {}",
                    self.data_end
                ),
                source: None,
            });
        }
        self.position = end;
        Ok(start)
    }
}

enum ColumnBuilder {
    Bool(BooleanBuilder),
    I8(Int8Builder),
    I16(Int16Builder),
    I32(Int32Builder),
    I64(Int64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    String(StringBuilder),
    Binary(BinaryBuilder),
    LargeBinary(LargeBinaryBuilder),
    Date(Date32Builder),
    Time(Time32MillisecondBuilder),
    TimestampMs(TimestampMillisecondBuilder),
    TimestampUs(TimestampMicrosecondBuilder),
    TimestampNs(TimestampNanosecondBuilder),
    Decimal(Decimal128Builder),
    Array {
        field: Arc<Field>,
        offsets: Vec<i32>,
        validities: Vec<bool>,
        values: Box<ColumnBuilder>,
    },
    Vector {
        field: Arc<Field>,
        size: i32,
        validities: Vec<bool>,
        values: Box<ColumnBuilder>,
    },
    Map {
        entries_field: Arc<Field>,
        offsets: Vec<i32>,
        validities: Vec<bool>,
        keys: Box<ColumnBuilder>,
        values: Box<ColumnBuilder>,
        sorted: bool,
    },
    Row {
        fields: Fields,
        columns: Vec<ColumnBuilder>,
        validities: Vec<bool>,
        len: usize,
    },
}

impl ColumnBuilder {
    fn new(data_type: &DataType, capacity: usize) -> crate::Result<Self> {
        Ok(match data_type {
            DataType::Boolean(_) => Self::Bool(BooleanBuilder::with_capacity(capacity)),
            DataType::TinyInt(_) => Self::I8(Int8Builder::with_capacity(capacity)),
            DataType::SmallInt(_) => Self::I16(Int16Builder::with_capacity(capacity)),
            DataType::Int(_) => Self::I32(Int32Builder::with_capacity(capacity)),
            DataType::BigInt(_) => Self::I64(Int64Builder::with_capacity(capacity)),
            DataType::Float(_) => Self::F32(Float32Builder::with_capacity(capacity)),
            DataType::Double(_) => Self::F64(Float64Builder::with_capacity(capacity)),
            DataType::Char(_) | DataType::VarChar(_) => Self::String(StringBuilder::new()),
            DataType::Binary(_)
            | DataType::VarBinary(_)
            | DataType::Geometry(_)
            | DataType::Geography(_) => Self::Binary(BinaryBuilder::new()),
            DataType::Blob(_) => Self::LargeBinary(LargeBinaryBuilder::new()),
            DataType::Variant(_) => Self::Row {
                fields: variant_arrow_fields(),
                columns: vec![
                    ColumnBuilder::new(&variant_binary_type(), capacity)?,
                    ColumnBuilder::new(&variant_binary_type(), capacity)?,
                ],
                validities: Vec::with_capacity(capacity),
                len: 0,
            },
            DataType::Date(_) => Self::Date(Date32Builder::with_capacity(capacity)),
            DataType::Time(_) => Self::Time(Time32MillisecondBuilder::with_capacity(capacity)),
            DataType::Timestamp(t) => timestamp_builder(t.precision(), false, capacity),
            DataType::LocalZonedTimestamp(t) => timestamp_builder(t.precision(), true, capacity),
            DataType::Decimal(d) => Self::Decimal(
                Decimal128Builder::with_capacity(capacity)
                    .with_precision_and_scale(
                        u8::try_from(d.precision()).map_err(|e| Error::DataInvalid {
                            message: "Decimal precision exceeds Arrow range".to_string(),
                            source: Some(Box::new(e)),
                        })?,
                        i8::try_from(d.scale()).map_err(|e| Error::DataInvalid {
                            message: "Decimal scale exceeds Arrow range".to_string(),
                            source: Some(Box::new(e)),
                        })?,
                    )
                    .map_err(|e| Error::DataInvalid {
                        message: format!("Failed to create Decimal128Builder: {e}"),
                        source: Some(Box::new(e)),
                    })?,
            ),
            DataType::Array(a) => Self::Array {
                field: Arc::new(paimon_arrow_field(
                    "element",
                    a.element_type(),
                    ArrowLayout::Read,
                )?),
                offsets: vec![0],
                validities: Vec::with_capacity(capacity),
                values: Box::new(ColumnBuilder::new(a.element_type(), capacity)?),
            },
            DataType::Map(m) => Self::Map {
                entries_field: map_entries_field(
                    m.key_type(),
                    m.value_type(),
                    m.row_nullable_key,
                    true,
                )?,
                offsets: vec![0],
                validities: Vec::with_capacity(capacity),
                keys: Box::new(ColumnBuilder::new(m.key_type(), capacity)?),
                values: Box::new(ColumnBuilder::new(m.value_type(), capacity)?),
                sorted: false,
            },
            DataType::Multiset(m) => {
                let count_type = DataType::Int(IntType::new());
                Self::Map {
                    entries_field: map_entries_field(m.element_type(), &count_type, false, false)?,
                    offsets: vec![0],
                    validities: Vec::with_capacity(capacity),
                    keys: Box::new(ColumnBuilder::new(m.element_type(), capacity)?),
                    values: Box::new(ColumnBuilder::new(&count_type, capacity)?),
                    sorted: false,
                }
            }
            DataType::Row(r) => Self::Row {
                fields: arrow_fields_for_row(r.fields())?,
                columns: r
                    .fields()
                    .iter()
                    .map(|f| ColumnBuilder::new(f.data_type(), capacity))
                    .collect::<crate::Result<Vec<_>>>()?,
                validities: Vec::with_capacity(capacity),
                len: 0,
            },
            DataType::Vector(v) => Self::Vector {
                field: Arc::new(Field::new(
                    "element",
                    paimon_type_to_arrow(v.element_type())?,
                    v.element_type().is_nullable(),
                )),
                size: v.length() as i32,
                validities: Vec::with_capacity(capacity),
                values: Box::new(ColumnBuilder::new(v.element_type(), capacity)?),
            },
        })
    }

    fn append_null(&mut self) {
        match self {
            Self::Bool(b) => b.append_null(),
            Self::I8(b) => b.append_null(),
            Self::I16(b) => b.append_null(),
            Self::I32(b) => b.append_null(),
            Self::I64(b) => b.append_null(),
            Self::F32(b) => b.append_null(),
            Self::F64(b) => b.append_null(),
            Self::String(b) => b.append_null(),
            Self::Binary(b) => b.append_null(),
            Self::LargeBinary(b) => b.append_null(),
            Self::Date(b) => b.append_null(),
            Self::Time(b) => b.append_null(),
            Self::TimestampMs(b) => b.append_null(),
            Self::TimestampUs(b) => b.append_null(),
            Self::TimestampNs(b) => b.append_null(),
            Self::Decimal(b) => b.append_null(),
            Self::Vector {
                size,
                validities,
                values,
                ..
            } => {
                for _ in 0..*size {
                    values.append_null();
                }
                validities.push(false);
            }
            Self::Array {
                offsets,
                validities,
                ..
            }
            | Self::Map {
                offsets,
                validities,
                ..
            } => {
                offsets.push(*offsets.last().unwrap());
                validities.push(false);
            }
            Self::Row {
                columns,
                validities,
                len,
                ..
            } => {
                *len += 1;
                validities.push(false);
                for column in columns {
                    column.append_null();
                }
            }
        }
    }

    fn read_append(
        &mut self,
        input: &mut BlockInput<'_>,
        data_type: &DataType,
    ) -> crate::Result<()> {
        match (self, data_type) {
            (Self::Bool(b), DataType::Boolean(_)) => b.append_value(input.read_bool()?),
            (Self::I8(b), DataType::TinyInt(_)) => b.append_value(input.read_byte()? as i8),
            (Self::I16(b), DataType::SmallInt(_)) => b.append_value(input.read_i16()?),
            (Self::I32(b), DataType::Int(_)) => b.append_value(input.read_i32()?),
            (Self::I64(b), DataType::BigInt(_)) => b.append_value(input.read_i64()?),
            (Self::F32(b), DataType::Float(_)) => b.append_value(input.read_f32()?),
            (Self::F64(b), DataType::Double(_)) => b.append_value(input.read_f64()?),
            (Self::String(b), DataType::Char(_) | DataType::VarChar(_)) => {
                let bytes = input.read_bytes()?;
                let value = String::from_utf8(bytes).map_err(|e| Error::DataInvalid {
                    message: format!(".row string field is not valid UTF-8: {e}"),
                    source: Some(Box::new(e)),
                })?;
                b.append_value(value);
            }
            (
                Self::Binary(b),
                DataType::Binary(_)
                | DataType::VarBinary(_)
                | DataType::Geometry(_)
                | DataType::Geography(_),
            ) => {
                b.append_value(input.read_bytes()?);
            }
            (Self::LargeBinary(b), DataType::Blob(_)) => b.append_value(input.read_bytes()?),
            (Self::Date(b), DataType::Date(_)) => b.append_value(input.read_i32()?),
            (Self::Time(b), DataType::Time(_)) => b.append_value(input.read_i32()?),
            (Self::TimestampMs(b), DataType::Timestamp(_) | DataType::LocalZonedTimestamp(_)) => {
                b.append_value(read_timestamp_value(input, TimeUnit::Millisecond)?);
            }
            (Self::TimestampUs(b), DataType::Timestamp(_) | DataType::LocalZonedTimestamp(_)) => {
                b.append_value(read_timestamp_value(input, TimeUnit::Microsecond)?);
            }
            (Self::TimestampNs(b), DataType::Timestamp(_) | DataType::LocalZonedTimestamp(_)) => {
                b.append_value(read_timestamp_value(input, TimeUnit::Nanosecond)?);
            }
            (Self::Decimal(b), DataType::Decimal(d)) => {
                let value = if d.precision() <= 18 {
                    i128::from(input.read_i64()?)
                } else {
                    java_bigint_bytes_to_i128(&input.read_bytes()?)?
                };
                b.append_value(value);
            }
            (
                Self::Array {
                    offsets,
                    validities,
                    values,
                    ..
                },
                DataType::Array(a),
            ) => {
                let size = read_elements_into(input, a.element_type(), values)?;
                push_nested_offset(offsets, size)?;
                validities.push(true);
            }
            (
                Self::Vector {
                    size,
                    validities,
                    values,
                    ..
                },
                DataType::Vector(v),
            ) => {
                let stored_size = input.read_var_u32()?;
                if stored_size != *size as u32 {
                    return Err(Error::DataInvalid {
                        message: format!(
                            ".row VECTOR length {stored_size} differs from declared length {size}"
                        ),
                        source: None,
                    });
                }
                for _ in 0..stored_size {
                    values.read_append(input, v.element_type())?;
                }
                validities.push(true);
            }
            (
                Self::Map {
                    offsets,
                    validities,
                    keys,
                    values,
                    ..
                },
                DataType::Map(m),
            ) => {
                let key_count = read_elements_into(input, m.key_type(), keys)?;
                let value_count = read_elements_into(input, m.value_type(), values)?;
                if key_count != value_count {
                    return Err(Error::DataInvalid {
                        message: format!(
                            ".row map key/value element counts differ: {key_count}/{value_count}"
                        ),
                        source: None,
                    });
                }
                push_nested_offset(offsets, key_count)?;
                validities.push(true);
            }
            (
                Self::Map {
                    offsets,
                    validities,
                    keys,
                    values,
                    ..
                },
                DataType::Multiset(m),
            ) => {
                let count_type = DataType::Int(IntType::new());
                let key_count = read_elements_into(input, m.element_type(), keys)?;
                let value_count = read_elements_into(input, &count_type, values)?;
                if key_count != value_count {
                    return Err(Error::DataInvalid {
                        message: format!(
                            ".row multiset key/count element counts differ: {key_count}/{value_count}"
                        ),
                        source: None,
                    });
                }
                push_nested_offset(offsets, key_count)?;
                validities.push(true);
            }
            (
                Self::Row {
                    columns,
                    validities,
                    len,
                    ..
                },
                DataType::Variant(_),
            ) => {
                read_variant_into(input, columns)?;
                *len += 1;
                validities.push(true);
            }
            (
                Self::Row {
                    columns,
                    validities,
                    len,
                    ..
                },
                DataType::Row(r),
            ) => {
                read_struct_into(input, r.fields(), columns)?;
                *len += 1;
                validities.push(true);
            }
            (_, other) => {
                return Err(Error::DataInvalid {
                    message: format!("Mismatched .row column builder for {other:?}"),
                    source: None,
                })
            }
        }
        Ok(())
    }

    fn finish(self) -> crate::Result<ArrayRef> {
        Ok(match self {
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::I8(mut b) => Arc::new(b.finish()),
            Self::I16(mut b) => Arc::new(b.finish()),
            Self::I32(mut b) => Arc::new(b.finish()),
            Self::I64(mut b) => Arc::new(b.finish()),
            Self::F32(mut b) => Arc::new(b.finish()),
            Self::F64(mut b) => Arc::new(b.finish()),
            Self::String(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
            Self::LargeBinary(mut b) => Arc::new(b.finish()),
            Self::Date(mut b) => Arc::new(b.finish()),
            Self::Time(mut b) => Arc::new(b.finish()),
            Self::TimestampMs(mut b) => Arc::new(b.finish()),
            Self::TimestampUs(mut b) => Arc::new(b.finish()),
            Self::TimestampNs(mut b) => Arc::new(b.finish()),
            Self::Decimal(mut b) => Arc::new(b.finish()),
            Self::Array {
                field,
                offsets,
                validities,
                values,
            } => Arc::new(
                ListArray::try_new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    values.finish()?,
                    Some(null_buffer(validities)),
                )
                .map_err(|e| Error::UnexpectedError {
                    message: format!("Failed to build .row ListArray: {e}"),
                    source: Some(Box::new(e)),
                })?,
            ),
            Self::Vector {
                field,
                size,
                validities,
                values,
            } => Arc::new(
                FixedSizeListArray::try_new(
                    field,
                    size,
                    values.finish()?,
                    Some(null_buffer(validities)),
                )
                .map_err(|error| Error::DataInvalid {
                    message: format!("Failed to build .row VECTOR: {error}"),
                    source: Some(Box::new(error)),
                })?,
            ),
            Self::Map {
                entries_field,
                offsets,
                validities,
                keys,
                values,
                sorted,
            } => {
                let entry_fields = match entries_field.data_type() {
                    ArrowDataType::Struct(fields) => fields.clone(),
                    other => {
                        return Err(Error::DataInvalid {
                            message: format!(
                                ".row map entries field must be struct, got {other:?}"
                            ),
                            source: None,
                        })
                    }
                };
                let nullable_keys = entry_fields[0].is_nullable();
                let entries = StructArray::try_new(
                    entry_fields,
                    vec![keys.finish()?, values.finish()?],
                    None,
                )
                .map_err(|e| Error::UnexpectedError {
                    message: format!("Failed to build .row Map entries: {e}"),
                    source: Some(Box::new(e)),
                })?;
                if nullable_keys {
                    return ListArray::try_new(
                        entries_field,
                        OffsetBuffer::new(ScalarBuffer::from(offsets)),
                        Arc::new(entries),
                        Some(null_buffer(validities)),
                    )
                    .map(|array| Arc::new(array) as ArrayRef)
                    .map_err(|e| Error::UnexpectedError {
                        message: format!("Failed to build .row MAP entries: {e}"),
                        source: Some(Box::new(e)),
                    });
                }
                Arc::new(
                    MapArray::try_new(
                        entries_field,
                        OffsetBuffer::new(ScalarBuffer::from(offsets)),
                        entries,
                        Some(null_buffer(validities)),
                        sorted,
                    )
                    .map_err(|e| Error::UnexpectedError {
                        message: format!("Failed to build .row MapArray: {e}"),
                        source: Some(Box::new(e)),
                    })?,
                )
            }
            Self::Row {
                fields,
                columns,
                validities,
                len,
            } => {
                let nulls = Some(null_buffer(validities));
                if fields.is_empty() {
                    Arc::new(StructArray::new_empty_fields(len, nulls))
                } else {
                    Arc::new(
                        StructArray::try_new(
                            fields,
                            columns
                                .into_iter()
                                .map(ColumnBuilder::finish)
                                .collect::<crate::Result<Vec<_>>>()?,
                            nulls,
                        )
                        .map_err(|e| Error::UnexpectedError {
                            message: format!("Failed to build .row StructArray: {e}"),
                            source: Some(Box::new(e)),
                        })?,
                    )
                }
            }
        })
    }
}

fn null_buffer(validities: Vec<bool>) -> NullBuffer {
    NullBuffer::new(BooleanBuffer::from(validities))
}

fn push_nested_offset(offsets: &mut Vec<i32>, size: usize) -> crate::Result<()> {
    let current = *offsets.last().unwrap();
    let next = current
        .checked_add(i32::try_from(size).map_err(|e| Error::DataInvalid {
            message: ".row nested value has too many elements".to_string(),
            source: Some(Box::new(e)),
        })?)
        .ok_or_else(|| Error::DataInvalid {
            message: ".row nested offsets overflow i32".to_string(),
            source: None,
        })?;
    offsets.push(next);
    Ok(())
}

fn read_elements_into(
    input: &mut BlockInput<'_>,
    element_type: &DataType,
    builder: &mut ColumnBuilder,
) -> crate::Result<usize> {
    let size = input.read_var_u32()? as usize;
    let null_bitmap_bytes = size.div_ceil(8);
    let null_start = input.skip(null_bitmap_bytes)?;
    for idx in 0..size {
        if (input.data[null_start + idx / 8] & (1 << (idx % 8))) != 0 {
            builder.append_null();
        } else {
            builder.read_append(input, element_type)?;
        }
    }
    Ok(size)
}

fn read_struct_into(
    input: &mut BlockInput<'_>,
    fields: &[DataField],
    builders: &mut [ColumnBuilder],
) -> crate::Result<()> {
    if fields.len() != builders.len() {
        return Err(Error::DataInvalid {
            message: format!(
                ".row struct reader expected {} builders, got {}",
                fields.len(),
                builders.len()
            ),
            source: None,
        });
    }
    let header_size = fields.len().div_ceil(8);
    let header_start = input.skip(header_size)?;
    for (idx, field) in fields.iter().enumerate() {
        if (input.data[header_start + idx / 8] & (1 << (idx % 8))) != 0 {
            builders[idx].append_null();
        } else {
            builders[idx].read_append(input, field.data_type())?;
        }
    }
    Ok(())
}

fn read_variant_into(
    input: &mut BlockInput<'_>,
    builders: &mut [ColumnBuilder],
) -> crate::Result<()> {
    if builders.len() != 2 {
        return Err(Error::DataInvalid {
            message: format!(
                ".row variant reader expected 2 builders, got {}",
                builders.len()
            ),
            source: None,
        });
    }
    let value = input.read_bytes()?;
    let metadata = input.read_bytes()?;
    VariantType::validate_payload(&value, &metadata)?;
    append_binary_value(&mut builders[0], value, "Variant.value")?;
    append_binary_value(&mut builders[1], metadata, "Variant.metadata")?;
    Ok(())
}

fn append_binary_value(
    builder: &mut ColumnBuilder,
    value: Vec<u8>,
    label: &str,
) -> crate::Result<()> {
    match builder {
        ColumnBuilder::Binary(b) => {
            b.append_value(value);
            Ok(())
        }
        _ => Err(Error::DataInvalid {
            message: format!(".row {label} builder must be Binary"),
            source: None,
        }),
    }
}

fn arrow_fields_for_row(fields: &[DataField]) -> crate::Result<Fields> {
    let fields = fields
        .iter()
        .map(|field| {
            paimon_arrow_field(field.name(), field.data_type(), ArrowLayout::Read).map(Arc::new)
        })
        .collect::<crate::Result<Vec<_>>>()?;
    Ok(fields.into())
}

fn variant_arrow_fields() -> Fields {
    match variant_arrow_type() {
        ArrowDataType::Struct(fields) => fields,
        _ => unreachable!("variant_arrow_type always returns a Struct"),
    }
}

fn variant_binary_type() -> DataType {
    DataType::VarBinary(
        VarBinaryType::try_new(false, VarBinaryType::MAX_LENGTH)
            .expect("variant binary child length is valid"),
    )
}

fn map_entries_field(
    key_type: &DataType,
    value_type: &DataType,
    key_nullable: bool,
    value_nullable: bool,
) -> crate::Result<Arc<Field>> {
    let fields: Fields = vec![
        Arc::new(
            paimon_arrow_field("key", key_type, ArrowLayout::Read)?.with_nullable(key_nullable),
        ),
        Arc::new(
            paimon_arrow_field("value", value_type, ArrowLayout::Read)?
                .with_nullable(value_nullable),
        ),
    ]
    .into();
    Ok(Arc::new(Field::new(
        if key_nullable { "item" } else { "entries" },
        ArrowDataType::Struct(fields),
        false,
    )))
}

fn timestamp_builder(precision: u32, timezone: bool, capacity: usize) -> ColumnBuilder {
    match precision {
        0..=3 => {
            let builder = TimestampMillisecondBuilder::with_capacity(capacity);
            if timezone {
                ColumnBuilder::TimestampMs(builder.with_timezone("UTC"))
            } else {
                ColumnBuilder::TimestampMs(builder)
            }
        }
        4..=6 => {
            let builder = TimestampMicrosecondBuilder::with_capacity(capacity);
            if timezone {
                ColumnBuilder::TimestampUs(builder.with_timezone("UTC"))
            } else {
                ColumnBuilder::TimestampUs(builder)
            }
        }
        _ => {
            let builder = TimestampNanosecondBuilder::with_capacity(capacity);
            if timezone {
                ColumnBuilder::TimestampNs(builder.with_timezone("UTC"))
            } else {
                ColumnBuilder::TimestampNs(builder)
            }
        }
    }
}

fn read_timestamp_value(input: &mut BlockInput<'_>, unit: TimeUnit) -> crate::Result<i64> {
    let millis = input.read_i64()?;
    Ok(match unit {
        TimeUnit::Millisecond => millis,
        TimeUnit::Microsecond => {
            let nanos = i64::from(input.read_var_u32()?);
            let value = millis as i128 * 1_000i128 + (nanos / 1_000) as i128;
            i64::try_from(value).map_err(|_| Error::DataInvalid {
                message: format!(
                    ".row timestamp microsecond conversion overflow: millis={millis}, nanos={nanos}"
                ),
                source: None,
            })?
        }
        TimeUnit::Nanosecond => {
            let nanos = i64::from(input.read_var_u32()?);
            let value = millis as i128 * 1_000_000i128 + nanos as i128;
            i64::try_from(value).map_err(|_| Error::DataInvalid {
                message: format!(
                    ".row timestamp nanosecond conversion overflow: millis={millis}, nanos={nanos}"
                ),
                source: None,
            })?
        }
        TimeUnit::Second => millis.div_euclid(1_000),
    })
}

#[derive(Debug, Clone, Copy)]
struct RowFileFooter {
    total_row_count: i64,
    block_count: i32,
    index_offset: i64,
    index_length: i32,
}

impl RowFileFooter {
    fn to_bytes(self) -> Vec<u8> {
        let mut buf = vec![0u8; FOOTER_SIZE as usize];
        buf[0..8].copy_from_slice(&self.total_row_count.to_le_bytes());
        buf[8..12].copy_from_slice(&self.block_count.to_le_bytes());
        buf[12..20].copy_from_slice(&self.index_offset.to_le_bytes());
        buf[20..24].copy_from_slice(&self.index_length.to_le_bytes());
        buf[24] = ROW_VERSION;
        buf[28..32].copy_from_slice(&ROW_MAGIC.to_le_bytes());
        buf
    }

    fn from_bytes(buf: &[u8]) -> crate::Result<Self> {
        if buf.len() != FOOTER_SIZE as usize {
            return Err(Error::DataInvalid {
                message: format!(".row footer must be {FOOTER_SIZE} bytes, got {}", buf.len()),
                source: None,
            });
        }
        let magic = read_i32_le(buf, 28)?;
        if magic != ROW_MAGIC {
            return Err(Error::DataInvalid {
                message: format!(
                    "Invalid .row magic: expected 0x{ROW_MAGIC:08X}, got 0x{magic:08X}"
                ),
                source: None,
            });
        }
        let version = buf[24];
        if version != ROW_VERSION {
            return Err(Error::DataInvalid {
                message: format!("Unsupported .row version: {version}"),
                source: None,
            });
        }
        Ok(Self {
            total_row_count: read_i64_le(buf, 0)?,
            block_count: read_i32_le(buf, 8)?,
            index_offset: read_i64_le(buf, 12)?,
            index_length: read_i32_le(buf, 20)?,
        })
    }
}

struct RowBlockIndex {
    block_offsets: Vec<i64>,
    block_compressed_sizes: Vec<i64>,
    block_uncompressed_sizes: Vec<i64>,
    block_row_starts: Vec<i64>,
}

impl RowBlockIndex {
    fn heap_bytes(&self) -> usize {
        self.block_offsets
            .capacity()
            .saturating_add(self.block_compressed_sizes.capacity())
            .saturating_add(self.block_uncompressed_sizes.capacity())
            .saturating_add(self.block_row_starts.capacity())
            .saturating_mul(std::mem::size_of::<i64>())
    }

    fn new(
        block_compressed_sizes: Vec<i64>,
        block_uncompressed_sizes: Vec<i64>,
        block_row_starts: Vec<i64>,
    ) -> crate::Result<Self> {
        validate_block_index_arrays(
            &block_compressed_sizes,
            &block_uncompressed_sizes,
            &block_row_starts,
        )?;
        let block_offsets = compute_offsets(&block_compressed_sizes)?;
        Ok(Self {
            block_offsets,
            block_compressed_sizes,
            block_uncompressed_sizes,
            block_row_starts,
        })
    }

    fn to_bytes(&self) -> crate::Result<Vec<u8>> {
        let mut out = Vec::new();
        write_index_array(&mut out, &self.block_compressed_sizes)?;
        write_index_array(&mut out, &self.block_uncompressed_sizes)?;
        write_index_array(&mut out, &self.block_row_starts)?;
        Ok(out)
    }

    fn from_bytes(bytes: &[u8]) -> crate::Result<Self> {
        let mut pos = 0usize;
        let block_compressed_sizes = read_index_array(bytes, &mut pos)?;
        let block_uncompressed_sizes = read_index_array(bytes, &mut pos)?;
        let block_row_starts = read_index_array(bytes, &mut pos)?;
        if pos != bytes.len() {
            return Err(Error::DataInvalid {
                message: format!(".row block index has {} trailing bytes", bytes.len() - pos),
                source: None,
            });
        }
        if block_compressed_sizes.len() != block_uncompressed_sizes.len()
            || block_compressed_sizes.len() != block_row_starts.len()
        {
            return Err(Error::DataInvalid {
                message: ".row block index arrays have different lengths".to_string(),
                source: None,
            });
        }
        Self::new(
            block_compressed_sizes,
            block_uncompressed_sizes,
            block_row_starts,
        )
    }

    fn block_count(&self) -> usize {
        self.block_compressed_sizes.len()
    }

    fn block_offset(&self, idx: usize) -> i64 {
        self.block_offsets[idx]
    }

    fn block_compressed_size(&self, idx: usize) -> i64 {
        self.block_compressed_sizes[idx]
    }

    fn block_end_offset(&self, idx: usize) -> i64 {
        // The index computes offsets with checked additions from nonnegative sizes.
        self.block_offset(idx) + self.block_compressed_size(idx)
    }

    fn block_uncompressed_size(&self, idx: usize) -> crate::Result<usize> {
        usize::try_from(self.block_uncompressed_sizes[idx]).map_err(|e| Error::DataInvalid {
            message: format!(
                ".row block {idx} uncompressed size {} cannot fit usize",
                self.block_uncompressed_sizes[idx]
            ),
            source: Some(Box::new(e)),
        })
    }

    fn block_row_start(&self, idx: usize) -> usize {
        self.block_row_starts[idx] as usize
    }

    fn validate_for_file(&self, total_rows: usize, index_start: u64) -> crate::Result<()> {
        if self.block_count() == 0 {
            if total_rows == 0 {
                return Ok(());
            }
            return Err(Error::DataInvalid {
                message: format!(".row index has no blocks for {total_rows} rows"),
                source: None,
            });
        }
        if self.block_row_starts[0] != 0 {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row first block row start must be 0, got {}",
                    self.block_row_starts[0]
                ),
                source: None,
            });
        }
        for idx in 0..self.block_count() {
            let row_start =
                usize::try_from(self.block_row_starts[idx]).map_err(|e| Error::DataInvalid {
                    message: format!(
                        ".row block {idx} row start {} cannot fit usize",
                        self.block_row_starts[idx]
                    ),
                    source: Some(Box::new(e)),
                })?;
            if row_start >= total_rows {
                return Err(Error::DataInvalid {
                    message: format!(
                        ".row block {idx} row start {row_start} exceeds total rows {total_rows}"
                    ),
                    source: None,
                });
            }
            let offset =
                u64::try_from(self.block_offsets[idx]).map_err(|e| Error::DataInvalid {
                    message: format!(
                        ".row block {idx} offset {} cannot fit u64",
                        self.block_offsets[idx]
                    ),
                    source: Some(Box::new(e)),
                })?;
            let compressed_size = u64::try_from(self.block_compressed_sizes[idx]).map_err(|e| {
                Error::DataInvalid {
                    message: format!(
                        ".row block {idx} compressed size {} cannot fit u64",
                        self.block_compressed_sizes[idx]
                    ),
                    source: Some(Box::new(e)),
                }
            })?;
            let end = offset
                .checked_add(compressed_size)
                .ok_or_else(|| Error::DataInvalid {
                    message: format!(".row block {idx} byte range overflows u64"),
                    source: None,
                })?;
            if end > index_start {
                return Err(Error::DataInvalid {
                    message: format!(
                        ".row block {idx} byte range [{offset}, {end}) exceeds index start {index_start}"
                    ),
                    source: None,
                });
            }
        }
        Ok(())
    }
}

fn validate_block_index_arrays(
    compressed_sizes: &[i64],
    uncompressed_sizes: &[i64],
    row_starts: &[i64],
) -> crate::Result<()> {
    if compressed_sizes.len() != uncompressed_sizes.len()
        || compressed_sizes.len() != row_starts.len()
    {
        return Err(Error::DataInvalid {
            message: ".row block index arrays have different lengths".to_string(),
            source: None,
        });
    }
    let mut previous_row_start = None;
    for idx in 0..compressed_sizes.len() {
        if compressed_sizes[idx] < 0 {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row block {idx} has negative compressed size {}",
                    compressed_sizes[idx]
                ),
                source: None,
            });
        }
        if uncompressed_sizes[idx] < 0 {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row block {idx} has negative uncompressed size {}",
                    uncompressed_sizes[idx]
                ),
                source: None,
            });
        }
        let row_start = row_starts[idx];
        if row_start < 0 {
            return Err(Error::DataInvalid {
                message: format!(".row block {idx} has negative row start {row_start}"),
                source: None,
            });
        }
        if previous_row_start.is_some_and(|previous| row_start <= previous) {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row block row starts must be strictly increasing, got {row_start} after {}",
                    previous_row_start.unwrap()
                ),
                source: None,
            });
        }
        previous_row_start = Some(row_start);
    }
    Ok(())
}

fn compute_offsets(sizes: &[i64]) -> crate::Result<Vec<i64>> {
    let mut offsets = Vec::with_capacity(sizes.len());
    let mut offset = 0i64;
    for size in sizes {
        offsets.push(offset);
        offset = offset
            .checked_add(*size)
            .ok_or_else(|| Error::DataInvalid {
                message: ".row block offsets overflow i64".to_string(),
                source: None,
            })?;
    }
    Ok(offsets)
}

fn write_index_array(out: &mut Vec<u8>, values: &[i64]) -> crate::Result<()> {
    let encoded = encode_delta_varints(values);
    let len = u32::try_from(encoded.len()).map_err(|e| Error::DataInvalid {
        message: ".row encoded index array is too large".to_string(),
        source: Some(Box::new(e)),
    })?;
    write_var_u32(out, len);
    out.extend_from_slice(&encoded);
    Ok(())
}

fn read_index_array(bytes: &[u8], pos: &mut usize) -> crate::Result<Vec<i64>> {
    let (len, consumed) = decode_var_u32(&bytes[*pos..])?;
    *pos += consumed;
    let len = len as usize;
    let end = *pos + len;
    if end > bytes.len() {
        return Err(Error::DataInvalid {
            message: format!(".row index array length {len} exceeds remaining bytes"),
            source: None,
        });
    }
    let values = decode_delta_varints(&bytes[*pos..end])?;
    *pos = end;
    Ok(values)
}

fn encode_delta_varints(values: &[i64]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut prev = 0i64;
    for (idx, value) in values.iter().copied().enumerate() {
        let delta = if idx == 0 { value } else { value - prev };
        prev = value;
        encode_zigzag_varint(delta, &mut out);
    }
    out
}

fn decode_delta_varints(bytes: &[u8]) -> crate::Result<Vec<i64>> {
    let mut values = Vec::new();
    let mut pos = 0usize;
    let mut prev = 0i64;
    while pos < bytes.len() {
        let (delta, consumed) = decode_zigzag_varint(&bytes[pos..])?;
        pos += consumed;
        let value = if values.is_empty() {
            delta
        } else {
            prev.checked_add(delta).ok_or_else(|| Error::DataInvalid {
                message: ".row delta-varint overflow".to_string(),
                source: None,
            })?
        };
        prev = value;
        values.push(value);
    }
    Ok(values)
}

fn encode_zigzag_varint(value: i64, out: &mut Vec<u8>) {
    let mut remaining = ((value << 1) ^ (value >> 63)) as u64;
    while (remaining & !0x7f) != 0 {
        out.push(((remaining & 0x7f) as u8) | 0x80);
        remaining >>= 7;
    }
    out.push(remaining as u8);
}

fn decode_zigzag_varint(bytes: &[u8]) -> crate::Result<(i64, usize)> {
    let mut value = 0u64;
    let mut shift = 0u32;
    for (idx, byte) in bytes.iter().copied().enumerate() {
        value |= u64::from(byte & 0x7f) << shift;
        if (byte & 0x80) == 0 {
            let decoded = ((value >> 1) as i64) ^ (-((value & 1) as i64));
            return Ok((decoded, idx + 1));
        }
        shift += 7;
        if shift > 63 {
            return Err(Error::DataInvalid {
                message: ".row zigzag varint overflow".to_string(),
                source: None,
            });
        }
    }
    Err(Error::DataInvalid {
        message: "Unexpected end of .row zigzag varint".to_string(),
        source: None,
    })
}

fn decode_var_u32(bytes: &[u8]) -> crate::Result<(u32, usize)> {
    let mut result = 0u32;
    let mut shift = 0u32;
    for (idx, byte) in bytes.iter().copied().enumerate() {
        result |= u32::from(byte & 0x7f) << shift;
        if (byte & 0x80) == 0 {
            return Ok((result, idx + 1));
        }
        shift += 7;
        if shift >= 32 {
            return Err(Error::DataInvalid {
                message: ".row varint overflow".to_string(),
                source: None,
            });
        }
    }
    Err(Error::DataInvalid {
        message: "Unexpected end of .row varint".to_string(),
        source: None,
    })
}

fn read_i32_le(buf: &[u8], offset: usize) -> crate::Result<i32> {
    let end = offset + 4;
    buf.get(offset..end)
        .and_then(|s| s.try_into().ok())
        .map(i32::from_le_bytes)
        .ok_or_else(|| Error::DataInvalid {
            message: format!(
                ".row read i32 at {offset} exceeds buffer length {}",
                buf.len()
            ),
            source: None,
        })
}

fn read_i64_le(buf: &[u8], offset: usize) -> crate::Result<i64> {
    let end = offset + 8;
    buf.get(offset..end)
        .and_then(|s| s.try_into().ok())
        .map(i64::from_le_bytes)
        .ok_or_else(|| Error::DataInvalid {
            message: format!(
                ".row read i64 at {offset} exceeds buffer length {}",
                buf.len()
            ),
            source: None,
        })
}

fn validate_row_selection(total_rows: usize, selection: Option<&[RowRange]>) -> crate::Result<()> {
    let Some(selection) = selection else {
        return Ok(());
    };
    for range in selection {
        if range.from() < 0 {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row selection must be non-negative, got [{}..={}]",
                    range.from(),
                    range.to()
                ),
                source: None,
            });
        }
        if total_rows != 0 && range.to() as usize >= total_rows {
            return Err(Error::DataInvalid {
                message: format!(
                    ".row selection [{}..={}] exceeds available rows {total_rows}",
                    range.from(),
                    range.to()
                ),
                source: None,
            });
        }
    }
    Ok(())
}

fn blocks_to_read(
    index: &RowBlockIndex,
    total_rows: usize,
    selection: Option<&[RowRange]>,
) -> Vec<usize> {
    let mut result = Vec::new();
    for block_idx in 0..index.block_count() {
        let start = index.block_row_start(block_idx);
        let end = if block_idx + 1 < index.block_count() {
            index.block_row_start(block_idx + 1)
        } else {
            total_rows
        };
        let intersects =
            selection.is_none_or(|ranges| !overlapping_ranges(ranges, start, end).is_empty());
        if intersects {
            result.push(block_idx);
        }
    }
    result
}

fn selected_local_indices(
    block_start: usize,
    block_end: usize,
    selection: Option<&[RowRange]>,
) -> Vec<usize> {
    match selection {
        None => (0..block_end - block_start).collect(),
        Some(ranges) => {
            let mut result = Vec::new();
            for range in overlapping_ranges(ranges, block_start, block_end) {
                let start = (range.from() as usize).max(block_start);
                let end = ((range.to() as usize) + 1).min(block_end);
                if start < end {
                    result.extend((start - block_start)..(end - block_start));
                }
            }
            result
        }
    }
}

/// Input is sorted, disjoint and nonnegative; `end` is exclusive.
/// Never rescan a large prefix for each successive data block.
fn overlapping_ranges(ranges: &[RowRange], start: usize, end: usize) -> &[RowRange] {
    let first = ranges.partition_point(|range| (range.to() as usize) < start);
    let suffix = &ranges[first..];
    let count = suffix.partition_point(|range| (range.from() as usize) < end);
    &suffix[..count]
}

fn i128_to_java_bigint_bytes(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let pad = if value < 0 { 0xff } else { 0x00 };
    let mut idx = 0;
    while idx + 1 < bytes.len() && bytes[idx] == pad && ((bytes[idx + 1] & 0x80) == (pad & 0x80)) {
        idx += 1;
    }
    bytes[idx..].to_vec()
}

fn java_bigint_bytes_to_i128(bytes: &[u8]) -> crate::Result<i128> {
    if bytes.is_empty() {
        return Ok(0);
    }
    if bytes.len() > 16 {
        let pad = if bytes[0] & 0x80 != 0 { 0xff } else { 0x00 };
        if bytes[..bytes.len() - 16].iter().any(|b| *b != pad) {
            return Err(Error::DataInvalid {
                message: "Decimal BigInteger bytes exceed i128 range".to_string(),
                source: None,
            });
        }
    }
    let mut out = if bytes[0] & 0x80 != 0 {
        [0xffu8; 16]
    } else {
        [0u8; 16]
    };
    let copy_len = bytes.len().min(16);
    out[16 - copy_len..].copy_from_slice(&bytes[bytes.len() - copy_len..]);
    Ok(i128::from_be_bytes(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::btree::test_util::BytesFileRead;
    use crate::io::FileIOBuilder;
    use crate::spec::{
        ArrayType, BigIntType, BlobType, BooleanType, DataType, DateType, Datum, DecimalType,
        DoubleType, FloatType, IntType, LocalZonedTimestampType, MapType, MultisetType, Predicate,
        PredicateOperator, RowType, TimeType, TimestampType, VarBinaryType, VarCharType,
        VariantType,
    };
    use crate::variant::GenericVariant;
    use futures::TryStreamExt;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    fn expect_data_invalid<T>(result: crate::Result<T>) -> String {
        match result {
            Ok(_) => panic!("expected DataInvalid"),
            Err(Error::DataInvalid { message, .. }) => message,
            Err(err) => panic!("expected DataInvalid, got {err:?}"),
        }
    }

    fn encoded_index_arrays(
        compressed_sizes: &[i64],
        uncompressed_sizes: &[i64],
        row_starts: &[i64],
    ) -> Vec<u8> {
        let mut bytes = Vec::new();
        write_index_array(&mut bytes, compressed_sizes).unwrap();
        write_index_array(&mut bytes, uncompressed_sizes).unwrap();
        write_index_array(&mut bytes, row_starts).unwrap();
        bytes
    }

    #[test]
    fn row_block_index_rejects_invalid_values() {
        let message = expect_data_invalid(RowBlockIndex::from_bytes(&encoded_index_arrays(
            &[-1],
            &[1],
            &[0],
        )));
        assert!(message.contains("negative compressed size"));

        let message = expect_data_invalid(RowBlockIndex::from_bytes(&encoded_index_arrays(
            &[1, 1],
            &[1, 1],
            &[0, 0],
        )));
        assert!(message.contains("strictly increasing"));

        let message = expect_data_invalid(RowBlockIndex::new(
            vec![i64::MAX, 1],
            vec![1, 1],
            vec![0, 1],
        ));
        assert!(message.contains("offsets overflow"));
    }

    #[test]
    fn row_block_index_validates_file_bounds() {
        let index = RowBlockIndex::new(vec![10], vec![20], vec![0]).unwrap();
        let message = expect_data_invalid(index.validate_for_file(1, 5));
        assert!(message.contains("exceeds index start"));

        let index = RowBlockIndex::new(vec![1], vec![1], vec![2]).unwrap();
        let message = expect_data_invalid(index.validate_for_file(3, 10));
        assert!(message.contains("first block row start must be 0"));
    }

    #[tokio::test]
    async fn row_reader_applies_exact_residual_filter() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/row-residual/data-1.row";
        let output = file_io.new_output(path).unwrap();
        let fields = vec![DataField::new(
            0,
            "age".to_string(),
            DataType::Int(IntType::new()),
        )];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let mut writer = RowFormatWriter::new(&output, schema.clone(), fields.clone(), 1)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50]))],
        )
        .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();

        let predicates = FilePredicates {
            predicates: vec![Predicate::Leaf {
                column: "age".to_string(),
                index: 0,
                data_type: DataType::Int(IntType::new()),
                op: PredicateOperator::Gt,
                literals: vec![Datum::Int(25)],
            }],
            row_filter_factory: None,
            file_fields: fields.clone(),
        };

        let input = file_io.new_input(path).unwrap();
        let bytes = input.read().await.unwrap();
        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(BytesFileRead(bytes.clone())),
                bytes.len() as u64,
                &fields,
                Some(&predicates),
                Some(8),
                None,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);
        let values: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                let col = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(values, vec![30, 40, 50]);
    }

    #[tokio::test]
    async fn row_reader_filters_on_full_physical_batch_predicate_on_non_first_column() {
        // Regression for Gap A (Row): the reader is handed the FULL physical
        // schema `(id, name, age)` (exactly as DataFileReader passes for `.row`,
        // see data_file_reader.rs:186-190) and a predicate on `age`. It must apply
        // the residual filter on the full batch, keeping only the rows where
        // age > 25, so the `name` column ends up as [c, d, e]. Without the filter
        // the reader returns all 5 rows.
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/row-residual/data-full-schema.row";
        let output = file_io.new_output(path).unwrap();
        let fields = vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "name".to_string(),
                DataType::VarChar(VarCharType::string_type()),
            ),
            DataField::new(2, "age".to_string(), DataType::Int(IntType::new())),
        ];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let mut writer = RowFormatWriter::new(&output, schema.clone(), fields.clone(), 1)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
                Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50])),
            ],
        )
        .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();

        let predicates = FilePredicates {
            predicates: vec![Predicate::Leaf {
                column: "age".to_string(),
                index: 2,
                data_type: DataType::Int(IntType::new()),
                op: PredicateOperator::Gt,
                literals: vec![Datum::Int(25)],
            }],
            row_filter_factory: None,
            file_fields: fields.clone(),
        };

        let input = file_io.new_input(path).unwrap();
        let bytes = input.read().await.unwrap();
        // read_fields is the FULL physical schema, as DataFileReader passes for `.row`.
        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(BytesFileRead(bytes.clone())),
                bytes.len() as u64,
                &fields,
                Some(&predicates),
                Some(8),
                None,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);
        let names: Vec<String> = batches
            .iter()
            .flat_map(|b| {
                let col = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
                (0..col.len())
                    .map(|i| col.value(i).to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(names, vec!["c", "d", "e"]);
    }

    #[tokio::test]
    async fn row_writer_reader_roundtrip_primitives_and_selection() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/row-roundtrip/data-1.row";
        let output = file_io.new_output(path).unwrap();
        let fields = vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                7,
                "name".to_string(),
                DataType::VarChar(VarCharType::string_type()),
            )
            .with_generation_expression(Some("CAST(id AS STRING)".into())),
            DataField::new(2, "flag".to_string(), DataType::Boolean(BooleanType::new())),
            DataField::new(
                3,
                "amount".to_string(),
                DataType::Decimal(DecimalType::new(20, 2).unwrap()),
            ),
            DataField::new(
                4,
                "ts".to_string(),
                DataType::Timestamp(TimestampType::new(6).unwrap()),
            ),
            DataField::new(
                5,
                "payload".to_string(),
                DataType::VarBinary(
                    VarBinaryType::try_new(true, VarBinaryType::MAX_LENGTH).unwrap(),
                ),
            ),
        ];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let inferred = row_type_from_arrow_schema(&schema).unwrap();
        assert_eq!(inferred, fields);
        let mut writer = RowFormatWriter::new(&output, schema.clone(), inferred, 1)
            .await
            .unwrap();
        let decimal = Decimal128Array::from(vec![Some(12345_i128), None, Some(-42_i128)])
            .with_precision_and_scale(20, 2)
            .unwrap();
        let ts = TimestampMicrosecondArray::from(vec![Some(1_234_567), Some(2_000_001), None]);
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("ccc")])),
                Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
                Arc::new(decimal),
                Arc::new(ts),
                Arc::new(BinaryArray::from(vec![
                    Some(b"x".as_slice()),
                    None,
                    Some(b"zzz".as_slice()),
                ])),
            ],
        )
        .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let bytes = input.read().await.unwrap();
        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(BytesFileRead(bytes.clone())),
                bytes.len() as u64,
                &fields,
                None,
                Some(8),
                Some(vec![
                    RowRange::new(2, 2),
                    RowRange::new(1, 2),
                    RowRange::new(1, 1),
                ]),
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ids.value(0), 2);
        assert_eq!(ids.value(1), 3);
        let names = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(names.is_null(0));
        assert_eq!(names.value(1), "ccc");
    }

    #[tokio::test]
    async fn row_writer_accepts_seconds_and_reader_preserves_timestamp_zero_millis() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/row-timestamp-zero/data.row";
        let output = file_io.new_output(path).unwrap();
        let fields = vec![
            DataField::new(
                0,
                "ts".to_string(),
                DataType::Timestamp(TimestampType::new(0).unwrap()),
            ),
            DataField::new(
                1,
                "ts_ltz".to_string(),
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(0).unwrap()),
            ),
        ];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let mut writer = RowFormatWriter::new(&output, schema.clone(), fields.clone(), 1)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampSecondArray::from(vec![Some(-1), Some(2), None])),
                Arc::new(
                    TimestampSecondArray::from(vec![Some(-1), Some(2), None]).with_timezone("UTC"),
                ),
            ],
        )
        .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let bytes = input.read().await.unwrap();
        let actual = RowFormatReader::default()
            .read_batch_stream(
                Box::new(BytesFileRead(bytes.clone())),
                bytes.len() as u64,
                &fields,
                None,
                Some(8),
                None,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(actual.len(), 1);
        assert_eq!(
            actual[0].schema(),
            build_read_arrow_schema(&fields).unwrap()
        );
        for column in 0..2 {
            let values = actual[0]
                .column(column)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            assert_eq!(values.value(0), -1000);
            assert_eq!(values.value(1), 2000);
            assert!(values.is_null(2));
        }
    }

    #[tokio::test]
    async fn row_writer_reader_preserves_binary_and_large_binary_types() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/row-binary-types/data.row";
        let fields = vec![
            DataField::new(
                0,
                "bytes".to_string(),
                DataType::VarBinary(
                    VarBinaryType::try_new(true, VarBinaryType::MAX_LENGTH).unwrap(),
                ),
            ),
            DataField::new(1, "blob".to_string(), DataType::Blob(BlobType::new())),
        ];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let output = file_io.new_output(path).unwrap();
        let mut writer = RowFormatWriter::new(&output, schema.clone(), fields.clone(), 1)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(BinaryArray::from(vec![Some(b"bytes".as_slice()), None])),
                Arc::new(LargeBinaryArray::from(vec![Some(b"blob".as_slice()), None])),
            ],
        )
        .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();

        let bytes = file_io.new_input(path).unwrap().read().await.unwrap();
        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(BytesFileRead(bytes.clone())),
                bytes.len() as u64,
                &fields,
                None,
                Some(8),
                None,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let batch = &batches[0];
        let binary = batch
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let blob = batch
            .column(1)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        assert_eq!(binary.value(0), b"bytes");
        assert!(binary.is_null(1));
        assert_eq!(blob.value(0), b"blob");
        assert!(blob.is_null(1));
    }

    #[tokio::test]
    async fn row_writer_reader_roundtrip_variant() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/row-variant/data.row";
        let output = file_io.new_output(path).unwrap();
        let fields = vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "payload".to_string(),
                DataType::Variant(VariantType::new()),
            ),
        ];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let variant_fields = match variant_arrow_type() {
            ArrowDataType::Struct(fields) => fields,
            other => panic!("expected variant Struct, got {other:?}"),
        };
        let first_variant = GenericVariant::parse_json("2").unwrap();
        let second_variant = GenericVariant::parse_json(r#"{"a":3}"#).unwrap();
        let variant_array = StructArray::try_new(
            variant_fields,
            vec![
                Arc::new(BinaryArray::from(vec![
                    Some(first_variant.value()),
                    Some(second_variant.value()),
                ])) as ArrayRef,
                Arc::new(BinaryArray::from(vec![
                    Some(first_variant.metadata()),
                    Some(second_variant.metadata()),
                ])) as ArrayRef,
            ],
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(variant_array),
            ],
        )
        .unwrap();
        let mut writer = RowFormatWriter::new(&output, schema, fields.clone(), 1)
            .await
            .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();

        let bytes = file_io.new_input(path).unwrap().read().await.unwrap();
        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(BytesFileRead(bytes.clone())),
                bytes.len() as u64,
                &fields,
                None,
                Some(8),
                None,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(batches.len(), 1);
        let payload = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let value = payload
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let metadata = payload
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(value.value(0), first_variant.value());
        assert_eq!(metadata.value(0), first_variant.metadata());
        assert_eq!(value.value(1), second_variant.value());
        assert_eq!(metadata.value(1), second_variant.metadata());
    }

    #[test]
    fn row_variant_field_encoding_matches_java() {
        let fields = match variant_arrow_type() {
            ArrowDataType::Struct(fields) => fields,
            other => panic!("expected variant Struct, got {other:?}"),
        };
        let variant = GenericVariant::parse_json("2").unwrap();
        let variant_array = StructArray::try_new(
            fields,
            vec![
                Arc::new(BinaryArray::from(vec![Some(variant.value())])) as ArrayRef,
                Arc::new(BinaryArray::from(vec![Some(variant.metadata())])) as ArrayRef,
            ],
            None,
        )
        .unwrap();
        let array = Arc::new(variant_array) as ArrayRef;
        let mut encoded = Vec::new();
        write_field_value(
            &mut encoded,
            &array,
            0,
            &DataType::Variant(VariantType::new()),
        )
        .unwrap();

        let mut expected = Vec::new();
        write_bytes(&mut expected, variant.value());
        write_bytes(&mut expected, variant.metadata());
        assert_eq!(encoded, expected);
    }

    async fn row_file_with_two_rows_per_block(block_count: usize) -> (Vec<DataField>, Bytes) {
        let fields = vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "payload".to_string(),
                DataType::VarChar(VarCharType::string_type()),
            ),
        ];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let payload = "x".repeat(DEFAULT_BLOCK_SIZE / 2 + 1);
        let row_count = block_count * 2;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from((0..row_count as i32).collect::<Vec<_>>())),
                Arc::new(StringArray::from(vec![payload.as_str(); row_count])),
            ],
        )
        .unwrap();

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/row-block-selection/data.row";
        let output = file_io.new_output(path).unwrap();
        let mut writer = RowFormatWriter::new(&output, schema, fields.clone(), 1)
            .await
            .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();

        (
            fields,
            file_io.new_input(path).unwrap().read().await.unwrap(),
        )
    }

    #[tokio::test]
    async fn row_reader_coalesces_only_selected_adjacent_blocks() {
        let (fields, bytes) = row_file_with_two_rows_per_block(5).await;
        let metadata = load_row_file_metadata(&BytesFileRead(bytes.clone()), bytes.len() as u64)
            .await
            .unwrap();
        let index = &metadata.index;
        assert_eq!(index.block_count(), 5);
        let data_end = index.block_end_offset(4) as u64;
        let reader = TrackingFileRead::new(bytes.clone());
        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(reader.clone()),
                bytes.len() as u64,
                &fields,
                None,
                Some(8),
                Some(vec![RowRange::new(8, 8), RowRange::new(3, 5)]),
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let ids = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![3, 4, 5, 8]);
        let mut ranges: Vec<_> = reader
            .ranges
            .lock()
            .unwrap()
            .iter()
            .filter(|range| range.end <= data_end)
            .cloned()
            .collect();
        ranges.sort_unstable_by_key(|range| range.start);
        assert_eq!(
            ranges,
            [
                index.block_offset(1) as u64..index.block_offset(3) as u64,
                index.block_offset(4) as u64..data_end,
            ]
        );
    }

    #[tokio::test]
    async fn row_reader_bounds_block_prefetch_when_consumer_stops_early() {
        let block_count = 3 * (ROW_BLOCK_READ_CONCURRENCY + 1);
        let (fields, bytes) = row_file_with_two_rows_per_block(block_count).await;
        let file_size = bytes.len() as u64;
        let metadata = load_row_file_metadata(&BytesFileRead(bytes.clone()), file_size)
            .await
            .unwrap();
        let index = &metadata.index;
        assert_eq!(index.block_count(), block_count);
        let data_end = index.block_end_offset(block_count - 1) as u64;
        let last_row = (block_count * 2 - 1) as i64;
        let single_block_reads = |first| {
            (first..first + ROW_BLOCK_READ_CONCURRENCY)
                .map(|block| block..block + 1)
                .collect::<Vec<_>>()
        };
        let sparse_selection = (0..block_count).step_by(3).map(|block| {
            let start = (block * 2) as i64;
            RowRange::new(start, start + 3)
        });
        let sparse_reads = (0..ROW_BLOCK_READ_CONCURRENCY / 2).map(|group| {
            let start = group * 3;
            start..start + 2
        });
        for (case, selection, first_row, reads) in [
            ("no selection", None, 0, single_block_reads(0)),
            (
                "one deleted row",
                Some(vec![RowRange::new(1, last_row)]),
                1,
                single_block_reads(0),
            ),
            (
                "wide selection",
                Some(vec![RowRange::new(3, last_row - 2)]),
                3,
                single_block_reads(1),
            ),
            (
                "sparse pairs",
                Some(sparse_selection.collect()),
                0,
                sparse_reads.collect(),
            ),
        ] {
            let reader = TrackingFileRead::new(bytes.clone());
            let mut stream = RowFormatReader::default()
                .read_batch_stream(
                    Box::new(reader.clone()),
                    file_size,
                    &fields,
                    None,
                    Some(1),
                    selection,
                )
                .await
                .unwrap();
            let batch = stream.try_next().await.unwrap().unwrap();
            assert_eq!(batch.num_rows(), 1, "{case}");
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(ids.value(0), first_row, "{case}");
            drop(stream);

            let mut requested: Vec<_> = reader
                .ranges
                .lock()
                .unwrap()
                .iter()
                .filter(|range| range.end <= data_end)
                .cloned()
                .collect();
            requested.sort_unstable_by_key(|range| range.start);
            let expected: Vec<_> = reads
                .into_iter()
                .map(|blocks| {
                    index.block_offset(blocks.start) as u64
                        ..index.block_end_offset(blocks.end - 1) as u64
                })
                .collect();
            assert!(
                !requested.is_empty() && expected.starts_with(&requested),
                "{case} requested {requested:?}, expected a prefix of {expected:?}"
            );
        }
    }

    #[test]
    fn row_block_reads_respect_compressed_size_limit() {
        let sizes = vec![512 * 1024, 512 * 1024, 1, 1024 * 1024 + 1, 1];
        let count = sizes.len();
        let index = RowBlockIndex::new(sizes, vec![1; count], (0..count as i64).collect()).unwrap();
        let blocks = (0..count).collect::<Vec<_>>();
        let ranges = block_read_ranges(&index, &blocks, true).collect::<Vec<_>>();
        assert_eq!(ranges, [0..2, 2..3, 3..4, 4..5]);
    }

    #[test]
    #[ignore = "manual release benchmark; exact selection oracle, no timing assertions"]
    fn benchmark_scalar_row_selection() {
        use std::hint::black_box;
        use std::time::Instant;
        let rows = 1_200_000;
        let block_rows = 1024;
        let starts: Vec<_> = (0..rows).step_by(block_rows).map(|id| id as i64).collect();
        let index =
            RowBlockIndex::new(vec![1; starts.len()], vec![1; starts.len()], starts).unwrap();
        for (name, run, stride) in [
            ("90pct", 9, 10),
            ("10pct", 1, 10),
            ("contiguous", rows, rows),
        ] {
            let ranges: Vec<_> = (0..rows)
                .step_by(stride)
                .map(|id| RowRange::new(id as i64, (id + run - 1) as i64))
                .collect();
            let run_selection = || {
                let blocks = blocks_to_read(&index, rows, Some(&ranges));
                let mut selected = Vec::new();
                for block in blocks {
                    let start = index.block_row_start(block);
                    let end = (start + block_rows).min(rows);
                    selected.extend(
                        selected_local_indices(start, end, Some(&ranges))
                            .into_iter()
                            .map(|id| start + id),
                    );
                }
                selected
            };
            let expected: Vec<_> = ranges
                .iter()
                .flat_map(|r| r.from() as usize..=r.to() as usize)
                .collect();
            for _ in 0..3 {
                assert_eq!(run_selection(), expected);
            }
            let mut samples = Vec::new();
            for _ in 0..7 {
                let start = Instant::now();
                let selected = run_selection();
                let elapsed = start.elapsed().as_secs_f64() * 1000.0;
                assert_eq!(selected, expected);
                black_box(selected);
                samples.push(elapsed);
            }
            samples.sort_by(f64::total_cmp);
            println!(
                "ROW_SELECTION_BENCH case={name} ranges={} blocks={} median_ms={:.3}",
                ranges.len(),
                index.block_count(),
                samples[3]
            );
        }
    }

    #[test]
    fn row_selection_windows_match_independent_row_oracle() {
        let index = RowBlockIndex::new(vec![1; 4], vec![1; 4], vec![0, 10, 20, 30]).unwrap();
        for selection in [
            None,
            Some(vec![]),
            Some(vec![RowRange::new(9, 11), RowRange::new(29, 39)]),
            Some(vec![RowRange::new(0, 0), RowRange::new(39, 39)]),
            Some(vec![RowRange::new(0, 39)]),
        ] {
            let expected: Vec<_> = (0..40)
                .filter(|row| {
                    selection.as_ref().is_none_or(|ranges| {
                        ranges
                            .iter()
                            .any(|range| range.from() <= *row as i64 && *row as i64 <= range.to())
                    })
                })
                .collect();
            let blocks = blocks_to_read(&index, 40, selection.as_deref());
            let mut actual = Vec::new();
            for block in blocks {
                actual.extend(
                    selected_local_indices(block * 10, (block + 1) * 10, selection.as_deref())
                        .into_iter()
                        .map(|row| block * 10 + row),
                );
            }
            assert_eq!(actual, expected);
        }
        let ranges: Vec<_> = (0..1_200_000)
            .step_by(10)
            .map(|row| RowRange::new(row, row))
            .collect();
        assert_eq!(
            overlapping_ranges(&ranges, 1_199_989, 1_200_000),
            &[RowRange::new(1_199_990, 1_199_990)]
        );
        assert!(overlapping_ranges(&ranges, 1_199_991, 1_200_000).is_empty());
    }

    #[tokio::test]
    async fn row_reader_prefetches_blocks_with_bounded_parallelism() {
        let fields = vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "payload".to_string(),
                DataType::VarChar(VarCharType::string_type()),
            ),
        ];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let payload = "x".repeat(DEFAULT_BLOCK_SIZE + 1);
        let row_count = (ROW_BLOCK_READ_CONCURRENCY + 4) * 2;
        let ids = (0..row_count as i32).collect::<Vec<_>>();
        let selected: Vec<_> = (0..row_count as i64)
            .step_by(2)
            .map(|row| RowRange::new(row, row))
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(ids.clone())),
                Arc::new(StringArray::from(vec![payload.as_str(); row_count])),
            ],
        )
        .unwrap();

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/row-block-prefetch/data.row";
        let output = file_io.new_output(path).unwrap();
        let mut writer = RowFormatWriter::new(&output, schema, fields.clone(), 1)
            .await
            .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();

        let bytes = file_io.new_input(path).unwrap().read().await.unwrap();
        let reader = TrackingFileRead::new(bytes.clone());
        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(reader.clone()),
                bytes.len() as u64,
                &fields,
                None,
                Some(row_count),
                Some(selected),
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let actual = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, ids.into_iter().step_by(2).collect::<Vec<_>>());
        assert!(reader.max_in_flight() > 1);
        assert!(reader.max_in_flight() <= ROW_BLOCK_READ_CONCURRENCY);
    }

    #[tokio::test]
    async fn row_writer_rejects_unsupported_arrow_physical_type() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "name",
            ArrowDataType::LargeUtf8,
            true,
        )]));
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let output = file_io
            .new_output("memory:/row-unsupported/data.row")
            .unwrap();

        let row_type = vec![DataField::new(
            0,
            "name".to_string(),
            DataType::VarChar(VarCharType::string_type()),
        )];
        let err = match RowFormatWriter::new(&output, schema, row_type, 1).await {
            Ok(_) => panic!("LargeUtf8 should be rejected at writer creation"),
            Err(err) => err,
        };
        assert!(matches!(err, Error::Unsupported { .. }));
    }

    #[tokio::test]
    async fn row_writer_rejects_arrow_schema_that_differs_from_table_schema() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "amount",
            ArrowDataType::Decimal128(18, 2),
            true,
        )]));
        let row_type = vec![DataField::new(
            0,
            "amount".to_string(),
            DataType::Decimal(DecimalType::new(20, 2).unwrap()),
        )];
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let output = file_io
            .new_output("memory:/row-schema-mismatch/data.row")
            .unwrap();

        let err = match RowFormatWriter::new(&output, schema, row_type, 1).await {
            Ok(_) => panic!("Mismatched decimal precision should be rejected"),
            Err(err) => err,
        };
        assert!(matches!(err, Error::Unsupported { .. }));
    }

    #[tokio::test]
    async fn row_writer_reader_roundtrip_nested_types() {
        let string_type = DataType::VarChar(VarCharType::string_type());
        let fields = vec![
            DataField::new(
                0,
                "nums".to_string(),
                DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
            ),
            DataField::new(
                1,
                "labels".to_string(),
                DataType::Map(MapType::new(
                    string_type.clone(),
                    DataType::Int(IntType::new()),
                )),
            ),
            DataField::new(
                2,
                "bag".to_string(),
                DataType::Multiset(MultisetType::new(string_type.clone())),
            ),
            DataField::new(
                3,
                "nested".to_string(),
                DataType::Row(RowType::new(vec![
                    DataField::new(10, "score".to_string(), DataType::Int(IntType::new())),
                    DataField::new(11, "name".to_string(), string_type),
                ])),
            ),
        ];
        let schema = build_target_arrow_schema(&fields).unwrap();

        let nums = ListArray::try_new(
            Arc::new(Field::new("element", ArrowDataType::Int32, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 3, 3, 5])),
            Arc::new(Int32Array::from(vec![
                Some(1),
                None,
                Some(3),
                Some(4),
                Some(5),
            ])),
            Some(null_buffer(vec![true, false, true])),
        )
        .unwrap();

        let labels = test_map_array(
            vec![0, 2, 2, 3],
            vec![true, false, true],
            false,
            true,
            vec![Some("a"), Some("b"), Some("c")],
            vec![Some(10), None, Some(30)],
        );
        let bag = test_map_array(
            vec![0, 2, 2, 3],
            vec![true, false, true],
            false,
            false,
            vec![Some("x"), Some("y"), Some("z")],
            vec![Some(2), Some(1), Some(4)],
        );

        let nested = StructArray::try_new(
            vec![
                Arc::new(Field::new("score", ArrowDataType::Int32, true)),
                Arc::new(Field::new("name", ArrowDataType::Utf8, true)),
            ]
            .into(),
            vec![
                Arc::new(Int32Array::from(vec![Some(7), None, Some(9)])),
                Arc::new(StringArray::from(vec![Some("seven"), None, Some("nine")])),
            ],
            Some(null_buffer(vec![true, false, true])),
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(nums),
                Arc::new(labels),
                Arc::new(bag),
                Arc::new(nested),
            ],
        )
        .unwrap();

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/row-nested/data.row";
        let output = file_io.new_output(path).unwrap();
        let mut writer = RowFormatWriter::new(&output, schema, fields.clone(), 1)
            .await
            .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();

        let bytes = file_io.new_input(path).unwrap().read().await.unwrap();
        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(BytesFileRead(bytes.clone())),
                bytes.len() as u64,
                &fields,
                None,
                Some(8),
                None,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 3);

        let nums = batch
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(nums.value_offsets(), &[0, 3, 3, 5]);
        assert!(nums.is_null(1));
        let nums_values = nums.values().as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(nums_values.value(0), 1);
        assert!(nums_values.is_null(1));
        assert_eq!(nums_values.value(4), 5);

        let labels = batch.column(1).as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(labels.value_offsets(), &[0, 2, 2, 3]);
        assert!(labels.is_null(1));
        let label_keys = labels
            .keys()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let label_values = labels
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(label_keys.value(0), "a");
        assert_eq!(label_keys.value(2), "c");
        assert!(label_values.is_null(1));
        assert_eq!(label_values.value(2), 30);

        let bag = batch.column(2).as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(bag.value_offsets(), &[0, 2, 2, 3]);
        assert!(bag.is_null(1));
        let bag_keys = bag.keys().as_any().downcast_ref::<StringArray>().unwrap();
        let bag_counts = bag.values().as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(bag_keys.value(0), "x");
        assert_eq!(bag_keys.value(2), "z");
        assert_eq!(bag_counts.value(0), 2);
        assert_eq!(bag_counts.value(2), 4);

        let nested = batch
            .column(3)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(nested.is_null(1));
        let scores = nested
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = nested
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(scores.value(0), 7);
        assert!(scores.is_null(1));
        assert_eq!(scores.value(2), 9);
        assert_eq!(names.value(0), "seven");
        assert!(names.is_null(1));
        assert_eq!(names.value(2), "nine");
    }

    #[test]
    fn direct_row_numeric_projection_validates_unselected_fields() {
        use crate::spec::{FloatType, RowType};
        use crate::variant::GenericVariant;
        let keys = ["b", "missing", "a"];
        let fields = keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                DataField::new(i as i32, k.to_string(), DataType::Float(FloatType::new()))
            })
            .collect();
        let ty = DataType::Row(RowType::new(fields));
        let mut projection =
            FloatProjectionState::new(keys.map(String::from).to_vec(), vec![false; 3]);
        let var = GenericVariant::parse_json(r#"{"a":2,"b":3,"ignored":"unselected"}"#).unwrap();
        let decode = |v: &[u8], p: &mut FloatProjectionState| -> crate::Result<ArrayRef> {
            let mut buf = Vec::new();
            write_bytes(&mut buf, v);
            write_bytes(&mut buf, var.metadata());
            let mut input = BlockInput {
                data: &buf,
                position: 0,
                data_end: buf.len(),
            };
            let mut b = ColumnBuilder::new(&ty, 2)?;
            b.append_null();
            p.append(&mut input, &mut b)?;
            b.finish()
        };
        let result = decode(var.value(), &mut projection).unwrap();
        let row = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert!(row.is_null(0));
        for (i, expected) in [Some(3.), None, Some(2.)].iter().enumerate() {
            let a = row
                .column(i)
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap();
            assert_eq!(a.iter().nth(1).unwrap(), *expected);
        }
        let mut corrupted = var.value().to_vec();
        let key = corrupted
            .windows(10)
            .position(|s| s == b"unselected")
            .unwrap();
        // Invalid primitive tag in the unrequested child, not its object offset.
        corrupted[key - 1] = 0xfc;
        assert!(decode(&corrupted, &mut projection).is_err());
    }

    #[test]
    fn nested_null_key_defaults_match_java_row_blocks() {
        use crate::spec::{Schema, TableSchema};
        // Uncompressed blocks from Java BatchTableWrite for (42, NULL).
        // Only the inner MAP has a NULL key and needs list-of-pairs storage.
        let int = DataType::Int(IntType::new());
        let map = DataType::Map(MapType::new(int.clone(), int.clone()));
        for (ty, literal, hex) in [
            (
                DataType::Array(ArrayType::new(map.clone())),
                "[{null -> 7}]",
                "002a000000010001010100070000000000000001000000",
            ),
            (
                DataType::Row(RowType::new(vec![DataField::new(
                    2,
                    "m".into(),
                    map.clone(),
                )])),
                "{{null -> 7}}",
                "002a0000000001010100070000000000000001000000",
            ),
            (
                DataType::Map(MapType::new(int.clone(), map)),
                "{1 -> {null -> 7}}",
                "002a000000010001000000010001010100070000000000000001000000",
            ),
        ] {
            let schema = Schema::builder()
                .column("id", int.clone())
                .field(DataField::new(1, "v".into(), ty).with_default_value(Some(literal.into())))
                .option("file.format", "row")
                .build()
                .unwrap();
            let table = TableSchema::new(0, &schema);
            let fields = table.fields();
            let block = decode_hex(hex);
            let decoded = decode_row_block(
                &block,
                fields,
                build_read_arrow_schema(fields).unwrap(),
                &[0],
            )
            .unwrap();
            let mut writer = RowBlockWriter::new();
            writer.write_row(&decoded, 0, fields).unwrap();
            assert_eq!(writer.finish(), block);
        }
    }

    #[test]
    fn blob_data_block_matches_java_materialized_descriptor() {
        use crate::spec::BlobType;
        // Java RowBlockWriter wrote Blob.fromFile(source, offset=6, length=7)
        // where source contained "prefixpayloadsuffix".
        let java_block = decode_hex("00077061796c6f61640000000001000000");
        let fields = vec![DataField::new(
            0,
            "payload".into(),
            DataType::Blob(BlobType::new()),
        )];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(LargeBinaryArray::from_iter([Some(
                b"payload".as_slice(),
            )]))],
        )
        .unwrap();
        let mut writer = RowBlockWriter::new();
        writer.write_row(&batch, 0, &fields).unwrap();
        assert_eq!(writer.finish(), java_block);
        let decoded = decode_row_block(&java_block, &fields, schema, &[0]).unwrap();
        assert_eq!(
            decoded
                .column(0)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(0),
            b"payload"
        );
    }

    #[test]
    fn vector_blocks_match_java_and_decode_parent_nulls() {
        use crate::spec::{FloatType, VectorType};
        // Generated by Java RowBlockWriter with VECTOR<2,FLOAT NOT NULL>:
        // GenericRow.of([1.25f, -2.5f]), GenericRow.of(null).
        let java_block = decode_hex("00020000a03f000020c001000000000a00000002000000");
        let fields = vec![DataField::new(
            0,
            "v".into(),
            DataType::Vector(
                VectorType::new(2, DataType::Float(FloatType::with_nullable(false))).unwrap(),
            ),
        )];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let mut vectors =
            arrow_array::builder::FixedSizeListBuilder::new(Float32Builder::new(), 2).with_field(
                Arc::new(Field::new("element", ArrowDataType::Float32, false)),
            );
        vectors.values().append_slice(&[1.25, -2.5]);
        vectors.append(true);
        vectors.values().append_slice(&[0.0, 0.0]);
        vectors.append(false);
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(vectors.finish())]).unwrap();
        let mut writer = RowBlockWriter::new();
        writer.write_row(&batch, 0, &fields).unwrap();
        writer.write_row(&batch, 1, &fields).unwrap();
        assert_eq!(writer.finish(), java_block);
        let decoded = decode_row_block(&java_block, &fields, schema, &[0, 1]).unwrap();
        let actual = decoded
            .column(0)
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert!(actual.is_null(1));
        let first = actual.value(0);
        assert_eq!(
            first
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[1.25, -2.5]
        );
        // A malformed vector length cannot shift the following fields.
        let mut malformed = java_block.clone();
        malformed[1] = 3;
        assert!(decode_row_block(&malformed, &fields, decoded.schema(), &[0]).is_err());
    }

    #[test]
    fn vector_writes_reject_null_elements_and_wrong_dimensions() {
        use crate::spec::{FloatType, VectorType};
        let data_type =
            DataType::Vector(VectorType::new(2, DataType::Float(FloatType::new())).unwrap());
        let mut vectors = arrow_array::builder::FixedSizeListBuilder::new(Float32Builder::new(), 2);
        vectors.values().append_value(1.0);
        vectors.values().append_null();
        vectors.append(true);
        let array = Arc::new(vectors.finish()) as ArrayRef;
        let error = write_field_value(&mut Vec::new(), &array, 0, &data_type).unwrap_err();
        assert!(error.to_string().contains("elements must not be null"));
        assert!(validate_arrow_type_for_row_field(
            "v",
            &ArrowDataType::FixedSizeList(
                Arc::new(Field::new("element", ArrowDataType::Float32, true)),
                3,
            ),
            &data_type
        )
        .is_err());
    }

    struct CountingFileRead {
        bytes: Bytes,
        key: Option<String>,
        context: Arc<FileFormatMetadataCacheContext>,
        reads: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl FileRead for CountingFileRead {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }

        fn cache_key(&self) -> Option<&str> {
            self.key.as_deref()
        }

        fn file_format_metadata_cache(&self) -> Option<&(dyn std::any::Any + Send + Sync)> {
            Some(self.context.as_ref())
        }
    }

    async fn read_counted_fixture(
        context: Arc<FileFormatMetadataCacheContext>,
        key: Option<&str>,
        reads: Arc<AtomicUsize>,
    ) {
        let bytes = java_fixture_bytes();
        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(CountingFileRead {
                    bytes: bytes.clone(),
                    key: key.map(str::to_string),
                    context,
                    reads,
                }),
                bytes.len() as u64,
                &java_fixture_fields(),
                None,
                Some(8),
                None,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    }

    #[tokio::test]
    async fn row_reader_caches_footer_and_index_by_file_io_context() {
        let enabled = FileFormatMetadataCacheContext::from_props(&HashMap::new()).unwrap();
        let reads = Arc::new(AtomicUsize::new(0));
        let key = Some("storage-A/data.row");
        read_counted_fixture(enabled.clone(), key, reads.clone()).await;
        assert_eq!(reads.load(Ordering::SeqCst), 2); // footer and index, then block
        read_counted_fixture(enabled.clone(), key, reads.clone()).await;
        assert_eq!(reads.load(Ordering::SeqCst), 3); // block only

        let other = FileFormatMetadataCacheContext::from_props(&HashMap::new()).unwrap();
        let other_reads = Arc::new(AtomicUsize::new(0));
        read_counted_fixture(other, key, other_reads.clone()).await;
        assert_eq!(other_reads.load(Ordering::SeqCst), 2);

        let other_key_reads = Arc::new(AtomicUsize::new(0));
        read_counted_fixture(
            enabled.clone(),
            Some("storage-B/data.row"),
            other_key_reads.clone(),
        )
        .await;
        assert_eq!(other_key_reads.load(Ordering::SeqCst), 2);

        let unkeyed_reads = Arc::new(AtomicUsize::new(0));
        read_counted_fixture(enabled.clone(), None, unkeyed_reads.clone()).await;
        read_counted_fixture(enabled, None, unkeyed_reads.clone()).await;
        assert_eq!(unkeyed_reads.load(Ordering::SeqCst), 4);

        let disabled = FileFormatMetadataCacheContext::from_props(&HashMap::from([(
            crate::common::options::CatalogOptions::FILE_FORMAT_METADATA_CACHE_MAX_SIZE.to_string(),
            "0".to_string(),
        )]))
        .unwrap();
        let disabled_reads = Arc::new(AtomicUsize::new(0));
        read_counted_fixture(disabled.clone(), key, disabled_reads.clone()).await;
        read_counted_fixture(disabled, key, disabled_reads.clone()).await;
        assert_eq!(disabled_reads.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn row_reader_sizes_metadata_prefetch_for_file() {
        for (blocks, compressed_size, tail_size, needs_index_read) in [
            (25, 64 * 1024, 4 * 1024, false),
            (1024, 64 * 1024, 16 * 1024 + 2, false),
            (4096, 64 * 1024, 64 * 1024, false),
            (24_000, 16 * 1024, 64 * 1024, true),
        ] {
            let row_starts = (0..blocks as i64).map(|block| block * 80).collect();
            let index = RowBlockIndex::new(
                vec![compressed_size; blocks],
                vec![DEFAULT_BLOCK_SIZE as i64; blocks],
                row_starts,
            )
            .unwrap()
            .to_bytes()
            .unwrap();
            let index_start = compressed_size as u64 * blocks as u64;
            let metadata_size = index.len() as u64 + FOOTER_SIZE;
            let file_size = index_start + metadata_size;
            let row_count = blocks * 80;
            // Keep the tail in memory while using realistic file offsets.
            let mut tail =
                vec![0; ROW_METADATA_MAX_TAIL_SIZE.saturating_sub(metadata_size) as usize];
            tail.extend_from_slice(&index);
            tail.extend_from_slice(
                &RowFileFooter {
                    total_row_count: row_count as i64,
                    block_count: blocks as i32,
                    index_offset: index_start as i64,
                    index_length: index.len() as i32,
                }
                .to_bytes(),
            );
            let reader = TrackingFileRead {
                start_offset: file_size - tail.len() as u64,
                ..TrackingFileRead::new(Bytes::from(tail))
            };
            let metadata = load_row_file_metadata(&reader, file_size).await.unwrap();
            assert_eq!(metadata.index.block_count(), blocks);
            assert_eq!(metadata.total_rows, row_count);
            let mut expected = Vec::with_capacity(2);
            expected.push(file_size - tail_size..file_size);
            if needs_index_read {
                expected.push(index_start..file_size - FOOTER_SIZE);
            }
            assert_eq!(*reader.ranges.lock().unwrap(), expected);
        }
    }

    fn one_string_row_file(value: &str) -> Bytes {
        let fields = vec![DataField::new(
            0,
            "value".to_string(),
            DataType::VarChar(VarCharType::new(256).unwrap()),
        )];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![value]))]).unwrap();
        let mut block_writer = RowBlockWriter::new();
        block_writer.write_row(&batch, 0, &fields).unwrap();
        let block = block_writer.finish();
        let compressed = zstd::bulk::compress(&block, 1).unwrap();
        let index = RowBlockIndex::new(
            vec![compressed.len() as i64],
            vec![block.len() as i64],
            vec![0],
        )
        .unwrap()
        .to_bytes()
        .unwrap();
        let footer = RowFileFooter {
            total_row_count: 1,
            block_count: 1,
            index_offset: compressed.len() as i64,
            index_length: index.len() as i32,
        };
        let mut file = compressed;
        file.extend_from_slice(&index);
        file.extend_from_slice(&footer.to_bytes());
        Bytes::from(file)
    }

    #[tokio::test]
    async fn format_table_row_metadata_bypasses_cache_after_same_size_replacement() {
        let old_value = "a".repeat(100);
        let new_value = "a".repeat(101);
        let old_file = one_string_row_file(&old_value);
        let new_file = one_string_row_file(&new_value);
        assert_eq!(old_file.len(), new_file.len());

        let fields = vec![DataField::new(
            0,
            "value".to_string(),
            DataType::VarChar(VarCharType::new(256).unwrap()),
        )];
        let context = FileFormatMetadataCacheContext::from_props(&HashMap::new()).unwrap();
        let reads = Arc::new(AtomicUsize::new(0));
        for (file, expected) in [(old_file, old_value), (new_file, new_value)] {
            let configured = super::super::create_format_reader_with_budget(
                "data.row",
                false,
                super::super::FormatReadFields {
                    data_schema: &fields,
                    projected: &fields,
                },
                &HashMap::from([("type".to_string(), "format-table".to_string())]),
                None,
                super::super::blob::DEFAULT_BLOB_READ_PARALLELISM,
                super::super::MosaicPrefetchOptions::default(),
            )
            .unwrap();
            let batches = configured
                .reader
                .read_batch_stream(
                    Box::new(CountingFileRead {
                        bytes: file.clone(),
                        key: Some("same-path/data.row".to_string()),
                        context: context.clone(),
                        reads: reads.clone(),
                    }),
                    file.len() as u64,
                    &fields,
                    None,
                    Some(8),
                    None,
                )
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(batches.len(), 1);
            let values = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(values.value(0), expected);
        }
        assert_eq!(reads.load(Ordering::SeqCst), 4); // footer and index, then block each time
    }

    #[tokio::test]
    async fn row_reader_reads_java_generated_fixture() {
        let fields = java_fixture_fields();
        let bytes = java_fixture_bytes();
        let file_size = bytes.len() as u64;
        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(BytesFileRead(bytes.clone())),
                file_size,
                &fields,
                None,
                Some(8),
                None,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);

        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ids.values(), &[1, 2]);

        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "java");
        assert!(names.is_null(1));

        let amounts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(amounts.value(0), 12_345_678_901_234_567_890_i128);
        assert_eq!(amounts.value(1), -12_345_678_901_234_567_890_i128);

        let ts = batch
            .column(3)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), 1_700_000_000_123_456_i64);
        assert_eq!(ts.value(1), 0);

        let scores = batch
            .column(4)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(scores.value_offsets(), &[0, 3, 3]);
        let score_values = scores
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(score_values.value(0), 1);
        assert!(score_values.is_null(1));
        assert_eq!(score_values.value(2), 3);

        let attrs = batch.column(5).as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(attrs.value_offsets(), &[0, 2, 2]);
        assert!(attrs.is_null(1));
        let attr_keys = attrs.keys().as_any().downcast_ref::<StringArray>().unwrap();
        let attr_values = attrs
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(attr_keys.value(0), "a");
        assert_eq!(attr_keys.value(1), "b");
        assert_eq!(attr_values.value(0), 10);
        assert!(attr_values.is_null(1));

        let nested = batch
            .column(6)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let flags = nested
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let notes = nested
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(flags.value(0));
        assert!(!flags.value(1));
        assert_eq!(notes.value(0), "inner");
        assert!(notes.is_null(1));
    }

    #[tokio::test]
    async fn row_writer_matches_java_generated_fixture_payload() {
        let fields = java_fixture_fields();
        let schema = build_target_arrow_schema(&fields).unwrap();
        let batch = java_fixture_batch(schema.clone());
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let output = file_io
            .new_output("memory:/row-java-fixture-byte-match/data.row")
            .unwrap();
        let mut writer = RowFormatWriter::new(&output, schema, fields.clone(), 1)
            .await
            .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();

        let actual = file_io
            .new_input("memory:/row-java-fixture-byte-match/data.row")
            .unwrap()
            .read()
            .await
            .unwrap();
        assert_eq!(
            decompressed_blocks(actual.as_ref()),
            decompressed_blocks(java_fixture_bytes().as_ref())
        );
    }

    const JAVA_ROW_FIXTURE_HEX: &str =
        "28b52ffd0048ed020072c51423a0458d01833de0d809ef0901c6ad0f0d10d48ac5b2099bbd87\
         ea72333e5ef7cd6e2953fffecbbb6210181333e1c1fd9b488e9450a1ff6fb7d1a8efdf7edd\
         7610b2570b3078aac0430a1706e72e5231227e3d0200206053803302cc0102c8010100020000\
         0000000000010000006600000000000000080000000100000053574f52";

    fn java_fixture_bytes() -> Bytes {
        Bytes::from(decode_hex(JAVA_ROW_FIXTURE_HEX))
    }

    fn java_fixture_fields() -> Vec<DataField> {
        let string_type = DataType::VarChar(VarCharType::with_nullable(true, 20).unwrap());
        vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "name".to_string(), string_type.clone()),
            DataField::new(
                2,
                "amount".to_string(),
                DataType::Decimal(DecimalType::new(20, 2).unwrap()),
            ),
            DataField::new(
                3,
                "ts".to_string(),
                DataType::Timestamp(TimestampType::new(6).unwrap()),
            ),
            DataField::new(
                4,
                "scores".to_string(),
                DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
            ),
            DataField::new(
                5,
                "attrs".to_string(),
                DataType::Map(MapType::new(
                    DataType::VarChar(VarCharType::with_nullable(false, 20).unwrap()),
                    DataType::Int(IntType::new()),
                )),
            ),
            DataField::new(
                6,
                "nested".to_string(),
                DataType::Row(RowType::new(vec![
                    DataField::new(0, "flag".to_string(), DataType::Boolean(BooleanType::new())),
                    DataField::new(1, "note".to_string(), string_type),
                ])),
            ),
        ]
    }

    fn java_fixture_batch(schema: SchemaRef) -> RecordBatch {
        let amounts = Decimal128Array::from(vec![
            Some(12_345_678_901_234_567_890_i128),
            Some(-12_345_678_901_234_567_890_i128),
        ])
        .with_precision_and_scale(20, 2)
        .unwrap();
        let scores = ListArray::try_new(
            Arc::new(Field::new("element", ArrowDataType::Int32, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 3, 3])),
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
            None,
        )
        .unwrap();
        let attrs = test_map_array(
            vec![0, 2, 2],
            vec![true, false],
            false,
            true,
            vec![Some("a"), Some("b")],
            vec![Some(10), None],
        );
        let nested = StructArray::try_new(
            vec![
                Arc::new(Field::new("flag", ArrowDataType::Boolean, true)),
                Arc::new(Field::new("note", ArrowDataType::Utf8, true)),
            ]
            .into(),
            vec![
                Arc::new(BooleanArray::from(vec![true, false])),
                Arc::new(StringArray::from(vec![Some("inner"), None])),
            ],
            None,
        )
        .unwrap();

        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("java"), None])),
                Arc::new(amounts),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(1_700_000_000_123_456_i64),
                    Some(0),
                ])),
                Arc::new(scores),
                Arc::new(attrs),
                Arc::new(nested),
            ],
        )
        .unwrap()
    }

    fn decompressed_blocks(file: &[u8]) -> Vec<Vec<u8>> {
        let footer_start = file.len() - FOOTER_SIZE as usize;
        let footer = RowFileFooter::from_bytes(&file[footer_start..]).unwrap();
        let index_start = footer.index_offset as usize;
        let index_end = index_start + footer.index_length as usize;
        let index = RowBlockIndex::from_bytes(&file[index_start..index_end]).unwrap();

        (0..index.block_count())
            .map(|idx| {
                let start = index.block_offsets[idx] as usize;
                let end = start + index.block_compressed_sizes[idx] as usize;
                zstd::bulk::decompress(
                    &file[start..end],
                    index.block_uncompressed_sizes[idx] as usize,
                )
                .unwrap()
            })
            .collect()
    }

    #[derive(Clone)]
    struct TrackingFileRead {
        bytes: Bytes,
        start_offset: u64,
        ranges: Arc<Mutex<Vec<Range<u64>>>>,
        in_flight: Arc<AtomicUsize>,
        max_in_flight: Arc<AtomicUsize>,
    }

    impl TrackingFileRead {
        fn new(bytes: Bytes) -> Self {
            Self {
                bytes,
                start_offset: 0,
                ranges: Arc::new(Mutex::new(Vec::new())),
                in_flight: Arc::new(AtomicUsize::new(0)),
                max_in_flight: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn max_in_flight(&self) -> usize {
            self.max_in_flight.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl FileRead for TrackingFileRead {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.ranges.lock().unwrap().push(range.clone());
            let in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(in_flight, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(10)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            let start = (range.start - self.start_offset) as usize;
            let end = (range.end - self.start_offset) as usize;
            Ok(self.bytes.slice(start..end))
        }
    }

    fn test_map_array(
        offsets: Vec<i32>,
        validities: Vec<bool>,
        key_nullable: bool,
        value_nullable: bool,
        keys: Vec<Option<&str>>,
        values: Vec<Option<i32>>,
    ) -> MapArray {
        let entries = StructArray::try_new(
            vec![
                Arc::new(Field::new("key", ArrowDataType::Utf8, key_nullable)),
                Arc::new(Field::new("value", ArrowDataType::Int32, value_nullable)),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Int32Array::from(values)),
            ],
            None,
        )
        .unwrap();
        MapArray::try_new(
            Arc::new(Field::new(
                "entries",
                ArrowDataType::Struct(entries.fields().clone()),
                false,
            )),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            entries,
            Some(null_buffer(validities)),
            false,
        )
        .unwrap()
    }

    fn decode_hex(s: &str) -> Vec<u8> {
        let compact = s.split_whitespace().collect::<String>();
        assert_eq!(compact.len() % 2, 0);
        (0..compact.len())
            .step_by(2)
            .map(|idx| u8::from_str_radix(&compact[idx..idx + 2], 16).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn row_reader_supports_empty_projection() {
        let fields = vec![DataField::new(
            0,
            "id".to_string(),
            DataType::BigInt(BigIntType::new()),
        )];
        let schema = build_target_arrow_schema(&fields).unwrap();
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let output = file_io.new_output("memory:/row-empty/data.row").unwrap();
        let mut writer = RowFormatWriter::new(&output, schema.clone(), fields.clone(), 1)
            .await
            .unwrap();
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))])
                .unwrap();
        writer.write(&batch).await.unwrap();
        Box::new(writer).close().await.unwrap();
        let bytes = file_io
            .new_input("memory:/row-empty/data.row")
            .unwrap()
            .read()
            .await
            .unwrap();

        let batches = RowFormatReader::default()
            .read_batch_stream(
                Box::new(BytesFileRead(bytes.clone())),
                bytes.len() as u64,
                &[],
                None,
                Some(2),
                None,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), 2);
        assert!(batches[0].columns().is_empty());
        assert_eq!(batches[0].num_rows(), 2);
        assert!(batches[1].columns().is_empty());
        assert_eq!(batches[1].num_rows(), 1);
    }

    #[test]
    fn java_bigint_bytes_are_minimal_twos_complement() {
        assert_eq!(i128_to_java_bigint_bytes(0), vec![0]);
        assert_eq!(i128_to_java_bigint_bytes(127), vec![0x7f]);
        assert_eq!(i128_to_java_bigint_bytes(128), vec![0x00, 0x80]);
        assert_eq!(i128_to_java_bigint_bytes(-1), vec![0xff]);
        assert_eq!(i128_to_java_bigint_bytes(-129), vec![0xff, 0x7f]);
        for value in [0, 127, 128, -1, -129, i64::MAX as i128 + 1] {
            let bytes = i128_to_java_bigint_bytes(value);
            assert_eq!(java_bigint_bytes_to_i128(&bytes).unwrap(), value);
        }
    }

    #[test]
    fn validates_supported_types() {
        validate_supported_types(&[
            DataField::new(0, "d".to_string(), DataType::Date(DateType::new())),
            DataField::new(
                1,
                "t".to_string(),
                DataType::Time(TimeType::new(3).unwrap()),
            ),
            DataField::new(2, "f".to_string(), DataType::Float(FloatType::new())),
            DataField::new(3, "g".to_string(), DataType::Double(DoubleType::new())),
        ])
        .unwrap();
    }

    #[test]
    fn read_timestamp_rejects_overflow() {
        // Millis = i64::MAX triggers overflow in final microsecond/nanosecond conversion
        let mut buf = Vec::new();
        buf.extend_from_slice(&i64::MAX.to_le_bytes()); // millis (8 bytes LE)
        buf.push(0); // nanos_of_milli = 0 (varint 1 byte)

        let new_input = || BlockInput {
            data: &buf,
            position: 0,
            data_end: buf.len(),
        };

        let result = read_timestamp_value(&mut new_input(), TimeUnit::Microsecond);
        assert!(matches!(result, Err(Error::DataInvalid { .. })));

        let result = read_timestamp_value(&mut new_input(), TimeUnit::Nanosecond);
        assert!(matches!(result, Err(Error::DataInvalid { .. })));
    }

    #[test]
    fn read_timestamp_i64_min_negative_boundary_converts() {
        // A writer can encode i64::MIN microseconds using Euclidean division:
        //   millis = floor(i64::MIN / 1000)  = -9_223_372_036_854_776
        //   nanos  = rem_euclid(1000) * 1000  = 192_000
        // The intermediate product millis*1000 = -9_223_372_036_854_776_000
        // which temporarily falls below i64::MIN, but the final value
        // (-9_223_372_036_854_776_000 + 192) = i64::MIN fits in i64.
        // Before the i128 fix, checked_mul would reject this valid roundtrip.

        // Microsecond path: millis = floor(i64::MIN / 1000), nanos = 192_000
        let millis = i64::MIN.div_euclid(1_000); // floor = -9_223_372_036_854_776
        let nanos = (i64::MIN.rem_euclid(1_000) * 1_000) as u32; // 192_000

        let mut buf = Vec::new();
        buf.extend_from_slice(&millis.to_le_bytes());
        write_var_u32(&mut buf, nanos);

        let mut input = BlockInput {
            data: &buf,
            position: 0,
            data_end: buf.len(),
        };
        let result = read_timestamp_value(&mut input, TimeUnit::Microsecond).unwrap();
        assert_eq!(result, i64::MIN);

        // Nanosecond path: millis = floor(i64::MIN / 1_000_000), nanos = 224_192
        let millis = i64::MIN.div_euclid(1_000_000); // floor = -9_223_372_036_855
        let nanos = i64::MIN.rem_euclid(1_000_000) as u32; // 224_192

        let mut buf = Vec::new();
        buf.extend_from_slice(&millis.to_le_bytes());
        write_var_u32(&mut buf, nanos);

        let mut input = BlockInput {
            data: &buf,
            position: 0,
            data_end: buf.len(),
        };
        let result = read_timestamp_value(&mut input, TimeUnit::Nanosecond).unwrap();
        assert_eq!(result, i64::MIN);
    }

    #[test]
    fn read_timestamp_accepts_boundary_values() {
        // Maximum millis that still fits into microsecond precision
        let max_safe_micros = i64::MAX / 1_000;

        let mut buf = Vec::new();
        buf.extend_from_slice(&max_safe_micros.to_le_bytes());
        buf.push(0);

        let mut input = BlockInput {
            data: &buf,
            position: 0,
            data_end: buf.len(),
        };
        let result = read_timestamp_value(&mut input, TimeUnit::Microsecond);
        assert!(result.is_ok());

        // Maximum millis that still fits into nanosecond precision
        let max_safe_nanos = i64::MAX / 1_000_000;

        let mut buf = Vec::new();
        buf.extend_from_slice(&max_safe_nanos.to_le_bytes());
        buf.push(0);

        let mut input = BlockInput {
            data: &buf,
            position: 0,
            data_end: buf.len(),
        };
        let result = read_timestamp_value(&mut input, TimeUnit::Nanosecond);
        assert!(result.is_ok());
    }
}
