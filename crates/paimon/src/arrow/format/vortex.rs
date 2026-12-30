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

use super::{FilePredicates, FormatFileReader, FormatFileWriter, FormatWriteResult};
use crate::arrow::residual::{
    filter_record_batch_with_missing_columns, missing_scan_fields, widen_scan_fields,
};
use crate::io::{FileRead, OutputFile};
use crate::spec::{DataField, Predicate};
use crate::table::{ArrowRecordBatchStream, RowRange};
use crate::Error;
use arrow_array::RecordBatch;
use arrow_schema::{DataType as ArrowDataType, SchemaRef};
use async_trait::async_trait;
use futures::future::BoxFuture;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use vortex::array::buffer::BufferHandle;
use vortex::array::dtype::DType;
use vortex::array::{ArrayRef, VortexSessionExecute};
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::compressor::BtrBlocksCompressorBuilder;
use vortex::editions::EditionSessionExt;
use vortex::error::{VortexError, VortexResult};
use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::io::runtime::current::CurrentThreadRuntime;
use vortex::io::runtime::tokio::TokioRuntime;
use vortex::io::runtime::BlockingRuntime;
use vortex::io::session::RuntimeSessionExt;
use vortex::io::VortexReadAt;
use vortex::layout::layouts::compressed::CompressingStrategy;
use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex::layout::scan::split_by::SplitBy;
use vortex::layout::LayoutStrategy;
use vortex::scan::selection::Selection;
use vortex::session::VortexSession;
use vortex::VortexSessionDefault;

mod nested;

async fn acquire_vortex_io_permit() -> crate::Result<tokio::sync::SemaphorePermit<'static>> {
    static SEMAPHORE: OnceLock<tokio::sync::Semaphore> = OnceLock::new();
    SEMAPHORE
        .get_or_init(|| tokio::sync::Semaphore::new(1))
        .acquire()
        .await
        .map_err(|e| Error::DataInvalid {
            message: format!("Failed to acquire Vortex I/O permit: {e}"),
            source: None,
        })
}

// ---------------------------------------------------------------------------
// VortexFormatReader
// ---------------------------------------------------------------------------

pub(crate) struct VortexFormatReader;

struct VortexInput {
    reader: Arc<dyn FileRead>,
    size: u64,
}

impl VortexReadAt for VortexInput {
    fn concurrency(&self) -> usize {
        4
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        Box::pin(std::future::ready(Ok(self.size)))
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let reader = self.reader.clone();
        let size = self.size;
        Box::pin(async move {
            let end = offset
                .checked_add(length as u64)
                .filter(|end| *end <= size)
                .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::UnexpectedEof))?;
            let bytes = reader
                .read(offset..end)
                .await
                .map_err(VortexError::external)?;
            if bytes.len() != length {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
            Ok(BufferHandle::new_host(
                ByteBuffer::from(bytes).aligned(alignment),
            ))
        })
    }
}

#[async_trait]
impl FormatFileReader for VortexFormatReader {
    async fn read_batch_stream(
        &self,
        reader: Box<dyn FileRead>,
        file_size: u64,
        read_fields: &[DataField],
        predicates: Option<&FilePredicates>,
        batch_size: Option<usize>,
        row_selection: Option<Vec<RowRange>>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let input = VortexInput {
            reader: reader.into(),
            size: file_size,
        };
        let read_fields = read_fields.to_vec();
        let predicates = predicates.map(|fp| FilePredicates {
            predicates: fp.predicates.clone(),
            row_filter_factory: None,
            file_fields: fp.file_fields.clone(),
        });
        let scan_fields = widen_scan_fields(&read_fields, predicates.as_ref());
        let plan = VortexReadPlan {
            read_fields,
            scan_fields,
            predicates,
            row_selection,
        };
        read_vortex_batches(input, plan, batch_size.unwrap_or(8192).max(1)).await
    }
}

struct VortexReadPlan {
    read_fields: Vec<DataField>,
    scan_fields: Vec<DataField>,
    predicates: Option<FilePredicates>,
    row_selection: Option<Vec<RowRange>>,
}

fn bounded_batches(batch: RecordBatch, size: usize) -> impl Iterator<Item = RecordBatch> {
    // Preserve the projected schema even when the predicate removes every row.
    let rows = batch.num_rows();
    (0..rows.max(1))
        .step_by(size)
        .map(move |start| batch.slice(start, size.min(rows - start)))
}

fn batch_slices(batch: RecordBatch, size: usize) -> ArrowRecordBatchStream {
    Box::pin(futures::stream::iter(bounded_batches(batch, size).map(Ok)))
}

async fn read_vortex_batches(
    input: VortexInput,
    plan: VortexReadPlan,
    batch_size: usize,
) -> crate::Result<ArrowRecordBatchStream> {
    let VortexReadPlan {
        read_fields,
        scan_fields,
        predicates,
        row_selection,
    } = plan;

    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let vortex_file = session
        .open_options()
        .with_file_size(input.size)
        .open(Arc::new(input))
        .await
        .map_err(|e| Error::DataInvalid {
            message: format!("Failed to open Vortex file: {e}"),
            source: None,
        })?;

    if scan_fields.is_empty() {
        // `_ROW_ID` never widens the scan, so this fast path has nothing to
        // evaluate it against and would treat the predicate as matching.
        if let Some(fp) = predicates.as_ref() {
            crate::table::row_id_predicate::reject_row_id_filter(&fp.predicates, "this read")?;
        }
        let row_count = if constant_predicates_match(predicates.as_ref()) {
            selected_row_count(row_selection.as_deref(), vortex_file.row_count())
        } else {
            0
        };
        return Ok(batch_slices(empty_batch(row_count)?, batch_size));
    }

    let DType::Struct(physical_fields, _) = vortex_file.dtype() else {
        return Err(Error::DataInvalid {
            message: "Vortex file root dtype must be a struct".to_string(),
            source: None,
        });
    };
    // Vortex binds projections against the physical schema. Only the residual
    // needs nulls for missing fields; DataFileReader reconciles the output.
    let is_present = |name: &str| physical_fields.find(name).is_some();
    let present_scan_fields: Vec<_> = scan_fields
        .iter()
        .filter(|field| is_present(field.name()))
        .cloned()
        .collect();
    let present_read_fields: Vec<_> = read_fields
        .into_iter()
        .filter(|field| is_present(field.name()))
        .collect();
    let present_scan_schema = crate::arrow::build_target_arrow_schema(&present_scan_fields)?;
    let present_target_schema = crate::arrow::build_target_arrow_schema(&present_read_fields)?;
    let missing = if predicates.is_some() {
        missing_scan_fields(&scan_fields, is_present)?
    } else {
        Vec::new()
    };
    let filter_and_project = move |batch| {
        filter_and_project_batch(
            batch,
            &present_target_schema,
            &present_read_fields,
            &scan_fields,
            &missing,
            predicates.as_ref(),
        )
    };

    if present_scan_fields.is_empty() {
        let rows = selected_row_count(row_selection.as_deref(), vortex_file.row_count());
        return Ok(batch_slices(
            filter_and_project(empty_batch(rows)?)?,
            batch_size,
        ));
    }

    if present_scan_schema
        .fields()
        .iter()
        .any(|field| matches!(field.data_type(), ArrowDataType::Struct(_)))
    {
        // Preserve each ROW's independent validity when walking recursive
        // layouts, including files written by older Vortex versions. Apply
        // selection and outer projection after reconstructing complete ROWs.
        let names = present_scan_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        let nested_session = session.clone();
        let row_count = vortex_file.row_count();
        let mut array = tokio::task::spawn_blocking(move || {
            let runtime = CurrentThreadRuntime::new();
            nested::read_array(&runtime, &nested_session, &vortex_file, &names)
        })
        .await
        .map_err(|e| Error::DataInvalid {
            message: format!("Vortex nested read task failed: {e}"),
            source: None,
        })??;
        if let Some(ranges) = row_selection.as_ref() {
            let Selection::IncludeRoaring(rows) = row_ranges_to_selection(ranges, row_count) else {
                unreachable!()
            };
            let indices = arrow_array::UInt64Array::from_iter_values(rows.iter());
            let indices = session
                .arrow()
                .from_arrow_array(Arc::new(indices), false)
                .map_err(|error| Error::DataInvalid {
                    message: format!("Failed to build Vortex row selection: {error}"),
                    source: None,
                })?;
            // Take before Arrow export so sparse reads do not expand every
            // unselected ROW into Arrow buffers.
            array = array.take(indices).map_err(|error| Error::DataInvalid {
                message: format!("Failed to select Vortex rows: {error}"),
                source: None,
            })?;
        }
        let batch = vortex_array_to_record_batch(&session, array, &present_scan_schema)?;
        return Ok(batch_slices(filter_and_project(batch)?, batch_size));
    }

    let projected_names: Vec<&str> = present_scan_fields.iter().map(DataField::name).collect();

    let mut scan_builder = vortex_file.scan().map_err(|e| Error::DataInvalid {
        message: format!("Failed to create Vortex scan: {e}"),
        source: None,
    })?;

    // Apply column projection.
    {
        use vortex::array::expr::{root, select};
        scan_builder = scan_builder.with_projection(
            select(projected_names, root())
                .bind(vortex_file.dtype())
                .map_err(|e| Error::DataInvalid {
                    message: format!("Failed to bind Vortex projection: {e}"),
                    source: None,
                })?,
        );
    }

    // Vortex 0.68 filtered scans can block indefinitely on some runtimes.
    // Decode predicate columns and apply the same filter with Arrow kernels below.

    // Push row selection down to Vortex.
    // For a single contiguous range, use with_row_range directly (avoids roaring bitmap overhead).
    // For multiple ranges, build a Selection::IncludeRoaring bitmap.
    if let Some(ref ranges) = row_selection {
        let total_rows = vortex_file.row_count();
        if let Some(range) = as_single_row_range(ranges, total_rows) {
            scan_builder = scan_builder.with_row_range(range);
        } else {
            let selection = row_ranges_to_selection(ranges, total_rows);
            scan_builder = scan_builder.with_selection(selection);
        }
    }

    let vortex_tasks = scan_builder
        .with_concurrency(1)
        // Building a scan allocates one future per physical split. Keep
        // tiny output batches from creating a future per row.
        .with_split_by(SplitBy::RowCount(batch_size.max(8192)))
        .build()
        .map_err(|e| Error::DataInvalid {
            message: format!("Failed to build Vortex scan tasks: {e}"),
            source: None,
        })?;

    Ok(Box::pin(async_stream::try_stream! {
        for task in vortex_tasks {
            if let Some(array) = task.await.map_err(|e| Error::DataInvalid {
                message: format!("Vortex read error: {e}"),
                source: None,
            })? {
                let batch = vortex_array_to_record_batch(&session, array, &present_scan_schema)?;
                // A sparse selection can override the requested split size.
                for part in bounded_batches(filter_and_project(batch)?, batch_size) {
                    yield part;
                }
            }
        }
    }))
}

fn constant_predicates_match(predicates: Option<&FilePredicates>) -> bool {
    predicates.is_none_or(|fp| {
        fp.predicates
            .iter()
            .all(|predicate| constant_predicate_value(predicate).unwrap_or(true))
    })
}

fn constant_predicate_value(predicate: &Predicate) -> Option<bool> {
    match predicate {
        Predicate::AlwaysTrue => Some(true),
        Predicate::AlwaysFalse => Some(false),
        Predicate::And(children) => {
            let mut saw_unknown = false;
            for child in children {
                match constant_predicate_value(child) {
                    Some(true) => {}
                    Some(false) => return Some(false),
                    None => saw_unknown = true,
                }
            }
            (!saw_unknown).then_some(true)
        }
        Predicate::Or(children) => {
            let mut saw_unknown = false;
            for child in children {
                match constant_predicate_value(child) {
                    Some(true) => return Some(true),
                    Some(false) => {}
                    None => saw_unknown = true,
                }
            }
            (!saw_unknown).then_some(false)
        }
        Predicate::Not(inner) => constant_predicate_value(inner).map(|value| !value),
        Predicate::Leaf { .. } | Predicate::NestedLeaf { .. } => None,
    }
}

/// If the ranges represent a single contiguous range, return it as a `Range<u64>`
/// for use with `ScanBuilder::with_row_range` (more efficient than a roaring bitmap).
fn as_single_row_range(ranges: &[RowRange], total_rows: u64) -> Option<std::ops::Range<u64>> {
    if ranges.is_empty() || total_rows == 0 {
        return None;
    }
    let file_end = total_rows as i64 - 1;
    if ranges.len() == 1 {
        let r = &ranges[0];
        if r.to() < 0 || r.from() > file_end {
            return None;
        }
        let from = r.from().max(0) as u64;
        let to = (r.to().min(file_end) as u64) + 1;
        return Some(from..to);
    }
    None
}

fn selected_row_count(ranges: Option<&[RowRange]>, total_rows: u64) -> usize {
    let Some(ranges) = ranges else {
        return total_rows as usize;
    };
    if let Some(range) = as_single_row_range(ranges, total_rows) {
        return (range.end - range.start) as usize;
    }
    let Selection::IncludeRoaring(rows) = row_ranges_to_selection(ranges, total_rows) else {
        unreachable!()
    };
    rows.len() as usize
}

fn empty_batch(row_count: usize) -> crate::Result<RecordBatch> {
    RecordBatch::try_new_with_options(
        Arc::new(arrow_schema::Schema::empty()),
        vec![],
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(row_count)),
    )
    .map_err(|e| Error::DataInvalid {
        message: format!("Failed to build empty RecordBatch: {e}"),
        source: None,
    })
}

fn filter_and_project_batch(
    batch: RecordBatch,
    target_schema: &SchemaRef,
    read_fields: &[DataField],
    scan_fields: &[DataField],
    missing: &[arrow_schema::Field],
    predicates: Option<&FilePredicates>,
) -> crate::Result<RecordBatch> {
    let filtered = match predicates {
        Some(fp) => filter_record_batch_with_missing_columns(batch, fp, scan_fields, missing)?,
        None => batch,
    };

    if read_fields.is_empty() {
        return RecordBatch::try_new_with_options(
            target_schema.clone(),
            vec![],
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(filtered.num_rows())),
        )
        .map_err(|e| Error::DataInvalid {
            message: format!("Failed to build projected empty RecordBatch: {e}"),
            source: None,
        });
    }

    // Missing fields in scan_fields have no position in the physical batch.
    let schema = filtered.schema();
    let columns = read_fields
        .iter()
        .map(|field| {
            let index = schema
                .index_of(field.name())
                .map_err(|error| Error::DataInvalid {
                    message: format!(
                        "Projected Vortex field {} was not included in the scan",
                        field.name()
                    ),
                    source: Some(Box::new(error)),
                })?;
            Ok(filtered.column(index).clone())
        })
        .collect::<crate::Result<Vec<_>>>()?;

    RecordBatch::try_new(target_schema.clone(), columns).map_err(|e| Error::DataInvalid {
        message: format!("Failed to project Vortex RecordBatch: {e}"),
        source: None,
    })
}

/// Convert paimon `RowRange`s (inclusive [from, to]) to a Vortex `Selection`.
fn row_ranges_to_selection(ranges: &[RowRange], total_rows: u64) -> Selection {
    let mut bitmap = roaring::RoaringTreemap::new();
    let file_end = if total_rows == 0 {
        return Selection::IncludeRoaring(bitmap);
    } else {
        total_rows as i64 - 1
    };

    for range in ranges {
        if range.to() < 0 || range.from() > file_end {
            continue;
        }
        let from = range.from().max(0) as u64;
        let to = (range.to().min(file_end) as u64) + 1; // exclusive end
        bitmap.insert_range(from..to);
    }

    Selection::IncludeRoaring(bitmap)
}

/// Convert a Vortex ArrayRef to an Arrow RecordBatch.
fn vortex_array_to_record_batch(
    session: &VortexSession,
    vortex_array: ArrayRef,
    schema: &SchemaRef,
) -> crate::Result<RecordBatch> {
    let target_field = arrow_schema::Field::new(
        "",
        ArrowDataType::Struct(schema.fields().clone()),
        vortex_array.dtype().is_nullable(),
    );
    let mut ctx = session.create_execution_ctx();
    let arrow_array = session
        .arrow()
        .execute_arrow(vortex_array, Some(&target_field), &mut ctx)
        .map_err(|e| Error::DataInvalid {
            message: format!("Failed to convert Vortex array to Arrow: {e}"),
            source: None,
        })?;

    let struct_array = arrow_array
        .as_any()
        .downcast_ref::<arrow_array::StructArray>()
        .ok_or_else(|| Error::DataInvalid {
            message: "Vortex array did not convert to Arrow StructArray".to_string(),
            source: None,
        })?;

    if struct_array.columns().len() != schema.fields().len() {
        return Err(Error::DataInvalid {
            message: format!(
                "Vortex column count {} does not match target schema column count {}",
                struct_array.columns().len(),
                schema.fields().len()
            ),
            source: None,
        });
    }

    RecordBatch::try_new(schema.clone(), struct_array.columns().to_vec()).map_err(|e| {
        Error::DataInvalid {
            message: format!("Failed to build RecordBatch from Vortex data: {e}"),
            source: None,
        }
    })
}

// ---------------------------------------------------------------------------
// VortexFormatWriter
// ---------------------------------------------------------------------------

const DEFAULT_WRITE_EDITION: &str = "core2025.10.0";

// Paimon 2.0's Vortex reader decodes a constant FixedSizeList as a variable
// list and fails, even for a one-row file. Keep a single physical vector
// and use constant integer codes for repeats, without expanding the column.
fn compatible_vector_chunk(
    chunk: &ArrayRef,
    ctx: &mut vortex::array::ExecutionCtx,
) -> vortex::error::VortexResult<ArrayRef> {
    use vortex::array::arrays::{ConstantArray, DictArray};
    use vortex::array::{Canonical, IntoArray};
    if !matches!(chunk.dtype(), DType::FixedSizeList(..))
        || chunk.as_constant().is_none()
        || chunk.is_empty()
    {
        return Ok(chunk.clone());
    }
    let value = chunk.slice(0..1)?.execute::<Canonical>(ctx)?.into_array();
    if chunk.len() == 1 {
        return Ok(value);
    }
    let codes = ConstantArray::new(0u8, chunk.len()).into_array();
    Ok(DictArray::try_new(codes, value)?.into_array())
}

/// Vortex implementation of [`FormatFileWriter`].
///
/// `write()` converts each RecordBatch to a Vortex ArrayRef. `close()` then
/// writes all accumulated arrays through Vortex into an in-memory buffer before
/// flushing that buffer to Paimon's output file.
pub(crate) struct VortexFormatWriter {
    /// Keep the writer's edition and Arrow conversion registry together.
    session: VortexSession,
    strategy: Arc<dyn LayoutStrategy>,
    /// Vortex dtype derived from the target Arrow schema.
    dtype: DType,
    /// Converted arrays pending final Vortex write.
    arrays: Vec<ArrayRef>,
    /// Paimon output file receiving the finalized Vortex buffer.
    output: OutputFile,
    /// Bytes already flushed to storage.
    bytes_written: Arc<AtomicU64>,
    /// Estimated bytes staged in `arrays` before Vortex finalizes the file.
    staged_bytes: usize,
}

impl VortexFormatWriter {
    pub(crate) async fn new(
        output: &OutputFile,
        schema: SchemaRef,
        options: Option<&HashMap<String, String>>,
    ) -> crate::Result<Self> {
        validate_vortex_schema(&schema)?;
        let session = VortexSession::default();
        // Java keeps new files readable by Paimon 2.0 and 2.1 unless the table opts in.
        let name = options
            .and_then(|opts| opts.get("vortex.write.edition"))
            .map(String::as_str)
            .unwrap_or(DEFAULT_WRITE_EDITION);
        let edition =
            session
                .editions()
                .find_by_name(name)
                .ok_or_else(|| Error::ConfigInvalid {
                    message: format!("Unknown Vortex edition: {name}"),
                })?;
        session
            .enable_edition(edition.id)
            .map_err(|e| Error::ConfigInvalid {
                message: format!("Cannot enable Vortex edition {name}: {e}"),
            })?;
        let compact = match options.and_then(|opts| opts.get("vortex.compact-encodings")) {
            None => false,
            Some(v) if v.eq_ignore_ascii_case("true") => true,
            Some(v) if v.eq_ignore_ascii_case("false") => false,
            Some(v) => {
                return Err(Error::ConfigInvalid {
                    message: format!("vortex.compact-encodings must be true or false, got {v}"),
                })
            }
        };
        let mut strategy = WriteStrategyBuilder::from_session(&session);
        if compact {
            strategy = strategy.with_btrblocks_builder(
                BtrBlocksCompressorBuilder::from_session(&session).with_compact(),
            );
        }
        if name == DEFAULT_WRITE_EDITION
            && schema
                .fields()
                .iter()
                .any(|f| matches!(f.data_type(), ArrowDataType::FixedSizeList(..)))
        {
            strategy = strategy.with_flat_strategy(Arc::new(
                CompressingStrategy::new(FlatLayoutStrategy::default(), compatible_vector_chunk)
                    .with_stats(&[]),
            ));
        }
        let dtype = session
            .arrow()
            .from_arrow_schema(schema.as_ref())
            .map_err(|e| Error::Unsupported {
                message: format!("Failed to convert Vortex schema: {e}"),
            })?;
        let bytes_written = Arc::new(AtomicU64::new(0));

        Ok(Self {
            session,
            strategy: strategy.build(),
            dtype,
            arrays: Vec::new(),
            output: output.clone(),
            bytes_written,
            staged_bytes: 0,
        })
    }
}

/// Screen the schema before Arrow conversion. MAP and MULTISET remain
/// unsupported at any depth, so the
/// walk also checks the metadata marking the Arrow list used for MULTISET.
fn validate_vortex_schema(schema: &SchemaRef) -> crate::Result<()> {
    for field in schema.fields() {
        if contains_unconvertible_type(field.data_type()) {
            return Err(Error::Unsupported {
                message: format!(
                    ".vortex writer does not support column '{}' with type {:?}",
                    field.name(),
                    field.data_type()
                ),
            });
        }
    }
    Ok(())
}

fn contains_unconvertible_type(data_type: &ArrowDataType) -> bool {
    match data_type {
        ArrowDataType::Map(..) => true,
        ArrowDataType::List(field)
        | ArrowDataType::LargeList(field)
        | ArrowDataType::ListView(field)
        | ArrowDataType::LargeListView(field)
        | ArrowDataType::FixedSizeList(field, _)
        | ArrowDataType::RunEndEncoded(_, field) => contains_unconvertible_type(field.data_type()),
        ArrowDataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_unconvertible_type(field.data_type())),
        ArrowDataType::Dictionary(_, value_type) => contains_unconvertible_type(value_type),
        _ => false,
    }
}

#[async_trait]
impl FormatFileWriter for VortexFormatWriter {
    async fn write(&mut self, batch: &RecordBatch) -> crate::Result<()> {
        let staged_bytes = batch.get_array_memory_size();
        let vortex_arr = self
            .session
            .arrow()
            .from_arrow_record_batch(batch.clone(), batch.schema_ref())
            .map_err(|e| Error::DataInvalid {
                message: format!("Failed to convert RecordBatch to Vortex: {e}"),
                source: None,
            })?;

        self.arrays.push(vortex_arr);
        self.staged_bytes = self.staged_bytes.saturating_add(staged_bytes);
        Ok(())
    }

    fn num_bytes(&self) -> usize {
        let bytes_written = self.bytes_written.load(Ordering::Relaxed) as usize;
        bytes_written.max(self.staged_bytes)
    }

    fn in_progress_size(&self) -> usize {
        self.staged_bytes
    }

    async fn flush(&mut self) -> crate::Result<()> {
        // Vortex writes are finalized in close().
        Ok(())
    }

    async fn close(self: Box<Self>) -> crate::Result<FormatWriteResult> {
        let this = *self;
        let VortexFormatWriter {
            session,
            strategy,
            dtype,
            arrays,
            output,
            bytes_written,
            staged_bytes: _,
        } = this;

        let (size, buffer) = {
            let _permit = acquire_vortex_io_permit().await?;
            tokio::task::spawn_blocking(move || {
                write_vortex_buffer_blocking(session, strategy, dtype, arrays)
            })
            .await
            .map_err(|e| Error::DataInvalid {
                message: format!("Vortex write task failed: {e}"),
                source: None,
            })??
        };
        output.write(bytes::Bytes::from(buffer)).await?;
        bytes_written.store(size, Ordering::Relaxed);

        Ok(FormatWriteResult::new(size))
    }
}

fn write_vortex_buffer_blocking(
    session: VortexSession,
    strategy: Arc<dyn LayoutStrategy>,
    dtype: DType,
    arrays: Vec<ArrayRef>,
) -> crate::Result<(u64, Vec<u8>)> {
    run_vortex_on_thread("paimon-vortex-write", move || {
        let runtime = CurrentThreadRuntime::new();
        let session = session.with_handle(runtime.handle());
        let mut buffer = Vec::new();
        let summary = runtime
            .block_on(async {
                let options = session.write_options().with_strategy(strategy);
                let mut writer = options.writer(&mut buffer, dtype);
                for array in arrays {
                    writer.push(array).await?;
                }
                writer.finish().await
            })
            .map_err(|e| Error::DataInvalid {
                message: format!("Failed to write Vortex file: {e}"),
                source: None,
            })?;

        Ok((summary.size(), buffer))
    })
}

fn run_vortex_on_thread<T>(
    name: &'static str,
    f: impl FnOnce() -> crate::Result<T> + Send + 'static,
) -> crate::Result<T>
where
    T: Send + 'static,
{
    let join = std::thread::Builder::new()
        .name(name.to_string())
        .spawn(f)
        .map_err(|e| Error::DataInvalid {
            message: format!("Failed to spawn Vortex worker thread: {e}"),
            source: None,
        })?;

    join.join().map_err(|_| Error::DataInvalid {
        message: "Vortex worker thread panicked".to_string(),
        source: None,
    })?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::format::{missing_column_tests, FormatFileWriter};
    use crate::io::FileIOBuilder;
    use crate::spec::{DataField, DataType, Datum, VarCharType};
    use arrow_array::{Int32Array, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use bytes::Bytes;
    use futures::StreamExt;
    use std::ops::Range;

    #[tokio::test]
    async fn test_vortex_missing_partition_column() {
        missing_column_tests::check_missing_partition_column("vortex").await;
    }

    #[tokio::test]
    async fn test_vortex_missing_column_empty_file() {
        missing_column_tests::check_empty_file("vortex").await;
    }

    #[tokio::test]
    async fn test_vortex_missing_column_predicates() {
        missing_column_tests::check_predicates("vortex").await;
    }

    #[tokio::test]
    async fn test_vortex_missing_columns_only() {
        missing_column_tests::check_all_missing("vortex").await;
    }

    #[tokio::test]
    async fn test_vortex_missing_struct_root() {
        missing_column_tests::check_missing_struct("vortex").await;
    }

    #[tokio::test]
    async fn test_vortex_missing_column_format_table() {
        missing_column_tests::check_format_table("vortex").await;
    }

    #[tokio::test]
    async fn test_vortex_missing_column_preserves_projection_order() {
        let file = missing_column_tests::TestFile::new("vortex", false).await;
        let fields = file.fields();
        let read = [fields[2].clone(), fields[1].clone(), fields[0].clone()];
        let fp = file.filter(PredicateBuilder::new(fields).is_null("score").unwrap());
        for filter in [None, Some(&fp)] {
            for (ranges, ids) in [
                (None, vec![1, 2, 3, 4, 5]),
                (Some(missing_column_tests::selection()), vec![2, 4]),
            ] {
                let batch = file.read(&read, filter, ranges).await.unwrap();
                assert_eq!(batch.num_columns(), 2);
                assert_eq!(batch.schema().field(0).name(), "age");
                assert_eq!(batch.schema().field(1).name(), "id");
                let ages = Int32Array::from_iter_values(ids.iter().map(|id| id * 10));
                assert_eq!(batch.column(0).as_ref(), &ages);
                assert_eq!(batch.column(1).as_ref(), &Int32Array::from(ids));
            }
        }
    }

    #[tokio::test]
    async fn test_vortex_missing_scalar_with_present_struct() {
        use arrow_array::StructArray;

        let file = missing_column_tests::TestFile::new("vortex", true).await;
        let fields = file.fields();
        let p = PredicateBuilder::new(fields);
        let null = file.filter(p.is_null("score").unwrap());
        let not_null = file.filter(p.is_not_null("score").unwrap());
        for (ranges, values) in [
            (None, vec![Some(1), None, Some(3), None, Some(5)]),
            (Some(missing_column_tests::selection()), vec![None, None]),
        ] {
            for (read, filter) in [(&fields[2..], None), (&fields[3..], Some(&null))] {
                let batch = file.read(read, filter, ranges.clone()).await.unwrap();
                assert_eq!(batch.num_columns(), 1);
                let profile = batch
                    .column_by_name("profile")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap();
                assert_eq!(
                    profile.column(0).as_ref(),
                    &Int32Array::from(values.clone())
                );
            }
            let batch = file
                .read(&fields[3..], Some(&not_null), ranges)
                .await
                .unwrap();
            assert_eq!(batch.num_rows(), 0);
        }
    }

    #[tokio::test]
    async fn test_vortex_missing_projection_counts_selected_rows() {
        let file = missing_column_tests::TestFile::new("vortex", false).await;
        let fields = file.fields();
        let fp = file.filter(PredicateBuilder::new(fields).is_null("score").unwrap());
        for read in [&fields[..0], &fields[2..3]] {
            for (ranges, count) in [
                (None, 5),
                (Some(vec![RowRange::new(3, 10)]), 2),
                (Some(vec![RowRange::new(0, 2), RowRange::new(2, 6)]), 5),
                (Some(vec![]), 0),
            ] {
                for filter in [None, Some(&fp)] {
                    let batch = file.read(read, filter, ranges.clone()).await.unwrap();
                    assert_eq!((batch.num_columns(), batch.num_rows()), (0, count));
                }
            }
        }
    }

    #[tokio::test]
    async fn test_vortex_missing_projection_rejects_row_id_filter() {
        let file = missing_column_tests::TestFile::new("vortex", false).await;
        let fp = file.filter(crate::spec::row_id_leaf(
            crate::spec::PredicateOperator::Eq,
            vec![Datum::Long(1)],
        ));
        let read = [file.fields()[2].clone(), crate::spec::row_id_data_field()];
        let error = file.read(&read, Some(&fp), None).await.unwrap_err();
        assert!(matches!(error, Error::Unsupported { message } if message.contains("_ROW_ID")));
    }

    #[test]
    fn legacy_vector_chunks_do_not_store_a_fixed_size_list_scalar() {
        use vortex::array::arrays::{ConstantArray, Dict, FixedSizeListArray, PrimitiveArray};
        use vortex::array::validity::Validity;
        use vortex::array::IntoArray;

        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let values = PrimitiveArray::from_option_iter([Some(1.0_f32), None]);
        let vector = FixedSizeListArray::new(values.into_array(), 2, Validity::AllValid, 1)
            .into_array()
            .execute_scalar(0, &mut ctx)
            .unwrap();
        for len in [1, 10_000] {
            let constant = ConstantArray::new(vector.clone(), len).into_array();
            let chunk = compatible_vector_chunk(&constant, &mut ctx).unwrap();
            assert!(chunk.as_constant().is_none());
            assert_eq!(chunk.is::<Dict>(), len > 1);
            assert_eq!(chunk.len(), len);
            assert_eq!(chunk.dtype(), constant.dtype());
            assert_eq!(chunk.execute_scalar(len - 1, &mut ctx).unwrap(), vector);
        }
    }

    #[tokio::test]
    async fn reads_java_dedicated_vector_file() {
        use crate::spec::{FloatType, VectorType};
        use arrow_array::{FixedSizeListArray, Float32Array};
        use futures::TryStreamExt;

        // apache/paimon JavaPyVortexE2ETest.testJavaWriteVectorDedicatedFile
        // (Vortex JNI 0.97.0, default write edition).
        let bytes = Bytes::from_static(include_bytes!(
            "../../../testdata/vortex_compat/java_0_97.vector.vortex"
        ));
        let vector = VectorType::try_new(true, 3, DataType::Float(FloatType::new())).unwrap();
        let fields = [DataField::new(
            1,
            "embedding".into(),
            DataType::Vector(vector),
        )];
        let mut stream = VortexFormatReader
            .read_batch_stream(
                Box::new(RangeRead {
                    bytes: bytes.clone(),
                    bytes_read: Arc::default(),
                }),
                bytes.len() as u64,
                &fields,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let batch = stream.try_next().await.unwrap().unwrap();
        assert!(stream.try_next().await.unwrap().is_none());
        let vectors = batch
            .column(0)
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(vectors.value_length(), 3);
        let values = vectors
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(
            values.values(),
            &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, -1.0, 0.5, 2.5]
        );
    }

    #[tokio::test]
    async fn vector_writer_uses_java_compatible_layout_unless_overridden() {
        use crate::arrow::format::create_format_writer;
        use arrow_array::{types::Float32Type, FixedSizeListArray};

        // A small constant batch can skip the layout that older Java readers
        // cannot decode. Exercise the stats layout with non-constant vectors.
        let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            (0..10_000).map(|i| Some([Some(i as f32), Some((i + 1) as f32)])),
            2,
        );
        let batch =
            RecordBatch::try_from_iter([("embedding", Arc::new(vectors) as arrow_array::ArrayRef)])
                .unwrap();
        for (edition, expected) in [
            (None, "vortex.stats"),
            (Some("core2026.08.3"), "vortex.zoned"),
            (Some("core2025.10.0"), "vortex.stats"),
        ] {
            let io = FileIOBuilder::new("memory").build().unwrap();
            let path = "memory:/data.vector.vortex";
            let output = io.new_output(path).unwrap();
            let options =
                edition.map(|name| HashMap::from([("vortex.write.edition".into(), name.into())]));
            let mut writer = create_format_writer(
                &output,
                batch.schema(),
                "zstd",
                1,
                None,
                None,
                options.as_ref(),
            )
            .await
            .unwrap();
            writer.write(&batch).await.unwrap();
            writer.close().await.unwrap();
            let bytes = io.new_input(path).unwrap().read().await.unwrap();
            let file = VortexSession::default()
                .open_options()
                .open_buffer(ByteBuffer::from(bytes))
                .unwrap();
            let mut stack = vec![file.footer().layout().to_layout()];
            let mut layouts = Vec::new();
            while let Some(layout) = stack.pop() {
                layouts.push(layout.encoding_id().to_string());
                stack.extend(layout.children().unwrap());
            }
            assert!(
                layouts.iter().any(|id| id == expected),
                "{edition:?}: {layouts:?}"
            );
        }
    }

    #[tokio::test]
    async fn reads_vortex_0_75_file_with_nested_nulls_projection_and_selection() {
        use crate::spec::{IntType, RowType};
        use arrow_array::{Array, StructArray};
        use futures::TryStreamExt;

        let bytes = Bytes::from_static(include_bytes!(
            "../../../testdata/vortex_compat/vortex_0_75.vortex"
        ));
        let fields = vec![
            DataField::new(0, "id".into(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "name".into(),
                DataType::VarChar(VarCharType::string_type()),
            ),
            DataField::new(
                2,
                "profile".into(),
                DataType::Row(RowType::new(vec![DataField::new(
                    3,
                    "detail".into(),
                    DataType::Row(RowType::new(vec![DataField::new(
                        4,
                        "keep".into(),
                        DataType::Int(IntType::new()),
                    )])),
                )])),
            ),
        ];
        for sparse in [false, true] {
            let projection = if sparse {
                vec![fields[2].clone(), fields[0].clone()]
            } else {
                fields.clone()
            };
            let selection = sparse.then(|| vec![RowRange::new(1, 2), RowRange::new(511, 511)]);
            let batches = VortexFormatReader
                .read_batch_stream(
                    Box::new(RangeRead {
                        bytes: bytes.clone(),
                        bytes_read: Arc::default(),
                    }),
                    bytes.len() as u64,
                    &projection,
                    None,
                    None,
                    selection,
                )
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let schema = crate::arrow::build_target_arrow_schema(&projection).unwrap();
            let batch = arrow_select::concat::concat_batches(&schema, &batches).unwrap();
            let expected_ids = if sparse {
                vec![1, 2, 511]
            } else {
                (0..512).collect()
            };
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(ids.values().as_ref(), expected_ids);
            let profile = batch
                .column_by_name("profile")
                .unwrap()
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let detail = profile
                .column(0)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let keep = detail
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for (row, id) in expected_ids.iter().enumerate() {
                assert_eq!(profile.is_valid(row), id % 4 != 2);
                if profile.is_valid(row) {
                    assert_eq!(detail.is_valid(row), id % 4 != 1);
                    if detail.is_valid(row) {
                        assert_eq!(keep.value(row), if id % 4 == 0 { 7 } else { 9 });
                    }
                }
                if !sparse {
                    let name = batch
                        .column_by_name("name")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    assert_eq!(name.is_null(row), id % 4 == 1);
                    if name.is_valid(row) {
                        assert_eq!(
                            name.value(row),
                            ["one", "", "three", "four"][*id as usize % 4]
                        );
                    }
                }
            }
        }
    }

    fn test_arrow_schema() -> Arc<ArrowSchema> {
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, false),
        ]))
    }

    #[tokio::test]
    async fn nullable_single_child_row_preserves_parent_validity() {
        use crate::spec::{IntType, RowType};
        use arrow_array::{Array, StructArray};
        use arrow_buffer::NullBuffer;
        use futures::TryStreamExt;
        let fields = vec![DataField::new(
            0,
            "profile".into(),
            DataType::Row(RowType::new(vec![DataField::new(
                1,
                "detail".into(),
                DataType::Row(RowType::new(vec![DataField::new(
                    2,
                    "keep".into(),
                    DataType::Int(IntType::new()),
                )])),
            )])),
        )];
        let schema = crate::arrow::build_target_arrow_schema(&fields).unwrap();
        let ArrowDataType::Struct(profile_fields) = schema.field(0).data_type() else {
            unreachable!()
        };
        let ArrowDataType::Struct(detail_fields) = profile_fields[0].data_type() else {
            unreachable!()
        };
        let detail = StructArray::new(
            detail_fields.clone(),
            vec![Arc::new(Int32Array::from(vec![Some(7), None, None]))],
            Some(NullBuffer::from(vec![true, false, false])),
        );
        let profile = StructArray::new(
            profile_fields.clone(),
            vec![Arc::new(detail)],
            Some(NullBuffer::from(vec![true, true, false])),
        );
        let original = RecordBatch::try_new(schema.clone(), vec![Arc::new(profile)]).unwrap();
        let session = VortexSession::default();
        let memory = vortex_array_to_record_batch(
            &session,
            session
                .arrow()
                .from_arrow_record_batch(original.clone(), original.schema_ref())
                .unwrap(),
            &schema,
        )
        .unwrap();
        assert!(memory.column(0).is_valid(1), "in-memory conversion");
        for repeats in [1, 3000] {
            let input =
                arrow_select::concat::concat_batches(&schema, (0..repeats).map(|_| &original))
                    .unwrap();
            let io = FileIOBuilder::new("memory").build().unwrap();
            let path = format!("memory:/nullable_single_child_{repeats}.vortex");
            let output = io.new_output(&path).unwrap();
            let mut writer = VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap();
            writer.write(&input).await.unwrap();
            let size = Box::new(writer).close().await.unwrap().file_size;
            let reader = VortexFormatReader;
            let batches = reader
                .read_batch_stream(
                    Box::new(io.new_input(&path).unwrap().reader().await.unwrap()),
                    size,
                    &fields,
                    None,
                    None,
                    None,
                )
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let actual = arrow_select::concat::concat_batches(&schema, &batches).unwrap();
            assert_eq!(actual, input, "{repeats} repeats");
            if repeats == 3000 {
                let ranges = vec![
                    RowRange::new(-2, 1),
                    RowRange::new(1, 1),
                    RowRange::new(8191, 8192),
                    RowRange::new(8999, 10000),
                ];
                let batches = reader
                    .read_batch_stream(
                        Box::new(io.new_input(&path).unwrap().reader().await.unwrap()),
                        size,
                        &fields,
                        None,
                        None,
                        Some(ranges),
                    )
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                let expected = arrow_select::take::take_record_batch(
                    &input,
                    &arrow_array::UInt64Array::from(vec![0, 1, 8191, 8192, 8999]),
                )
                .unwrap();
                assert_eq!(
                    arrow_select::concat::concat_batches(&schema, &batches).unwrap(),
                    expected
                );
            }
        }
    }

    fn test_batch(schema: &Arc<ArrowSchema>, ids: Vec<i32>, values: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(values)),
            ],
        )
        .unwrap()
    }

    struct RangeRead {
        bytes: Bytes,
        bytes_read: Arc<AtomicU64>,
    }

    #[async_trait]
    impl FileRead for RangeRead {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.bytes_read
                .fetch_add(range.end - range.start, Ordering::Relaxed);
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }
    }

    #[test]
    fn test_vortex_writer_outlives_calling_tokio_runtime() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_vortex_writer_runtime.vortex";
        let output = file_io.new_output(path).unwrap();
        let schema = test_arrow_schema();

        let caller_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let writer = caller_runtime.block_on(async {
            let mut writer = VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap();
            let batch = test_batch(&schema, vec![1, 2, 3], vec![10, 20, 30]);
            writer.write(&batch).await.unwrap();
            writer
        });
        drop(caller_runtime);

        let verifier_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = verifier_runtime
            .block_on(async { Box::new(writer).close().await })
            .unwrap();
        assert!(result.file_size > 0);
    }

    #[test]
    fn test_vortex_reader_stream_outlives_calling_tokio_runtime() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_vortex_reader_runtime.vortex";
        let output = file_io.new_output(path).unwrap();
        let schema = test_arrow_schema();

        let caller_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let stream = caller_runtime.block_on(async {
            let mut writer = VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap();
            let batch = test_batch(&schema, vec![1, 2, 3], vec![10, 20, 30]);
            writer.write(&batch).await.unwrap();
            Box::new(writer).close().await.unwrap();

            let input = file_io.new_input(path).unwrap();
            let file_reader = input.reader().await.unwrap();
            let metadata = input.metadata().await.unwrap();
            let reader = VortexFormatReader;
            reader
                .read_batch_stream(
                    Box::new(file_reader),
                    metadata.size,
                    &test_file_fields(),
                    None,
                    None,
                    None,
                )
                .await
                .unwrap()
        });
        drop(caller_runtime);

        let verifier_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let rows = verifier_runtime.block_on(async {
            let mut stream = stream;
            let mut rows = 0;
            while let Some(result) = stream.next().await {
                rows += result.unwrap().num_rows();
            }
            rows
        });
        assert_eq!(rows, 3);
    }

    #[tokio::test]
    async fn test_vortex_writer_write_and_read() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_vortex_write_read.vortex";
        let output = file_io.new_output(path).unwrap();
        let schema = test_arrow_schema();

        let mut writer: Box<dyn FormatFileWriter> = Box::new(
            VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap(),
        );

        let batch = test_batch(&schema, vec![1, 2, 3], vec![10, 20, 30]);
        writer.write(&batch).await.unwrap();
        let result = writer.close().await.unwrap();
        assert!(result.file_size > 0);

        // Read back using VortexFormatReader.
        let input = file_io.new_input(path).unwrap();
        let file_reader = input.reader().await.unwrap();
        let metadata = input.metadata().await.unwrap();

        let read_fields = vec![
            crate::spec::DataField::new(
                0,
                "id".to_string(),
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            ),
            crate::spec::DataField::new(
                1,
                "value".to_string(),
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            ),
        ];

        let reader = VortexFormatReader;
        let mut stream = reader
            .read_batch_stream(
                Box::new(file_reader),
                metadata.size,
                &read_fields,
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let mut total_rows = 0;
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            total_rows += batch.num_rows();
        }
        assert_eq!(total_rows, 3);
    }

    #[tokio::test]
    async fn test_vortex_reader_returns_utf8_for_string_schema() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_vortex_utf8_schema.vortex";
        let output = file_io.new_output(path).unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("name", ArrowDataType::Utf8, true),
        ]));

        let mut writer: Box<dyn FormatFileWriter> = Box::new(
            VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap(),
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("Alice"), Some("Bob")])),
            ],
        )
        .unwrap();
        writer.write(&batch).await.unwrap();
        let _ = writer.close().await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let file_reader = input.reader().await.unwrap();
        let metadata = input.metadata().await.unwrap();
        let read_fields = vec![
            DataField::new(
                0,
                "id".to_string(),
                DataType::Int(crate::spec::IntType::new()),
            ),
            DataField::new(
                1,
                "name".to_string(),
                DataType::VarChar(VarCharType::string_type()),
            ),
        ];

        let reader = VortexFormatReader;
        let mut stream = reader
            .read_batch_stream(
                Box::new(file_reader),
                metadata.size,
                &read_fields,
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let mut names = Vec::new();
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            assert_eq!(batch.schema().field(1).data_type(), &ArrowDataType::Utf8);
            assert_eq!(batch.column(1).data_type(), &ArrowDataType::Utf8);
            let name_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                names.push(name_col.value(i).to_string());
            }
        }
        assert_eq!(names, vec!["Alice".to_string(), "Bob".to_string()]);
    }

    #[tokio::test]
    async fn test_vortex_writer_multiple_batches() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_vortex_multi.vortex";
        let output = file_io.new_output(path).unwrap();
        let schema = test_arrow_schema();

        let mut writer: Box<dyn FormatFileWriter> = Box::new(
            VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap(),
        );

        writer
            .write(&test_batch(&schema, vec![1, 2], vec![10, 20]))
            .await
            .unwrap();
        writer
            .write(&test_batch(&schema, vec![3, 4, 5], vec![30, 40, 50]))
            .await
            .unwrap();
        let _ = writer.close().await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let file_reader = input.reader().await.unwrap();
        let metadata = input.metadata().await.unwrap();

        let read_fields = vec![
            crate::spec::DataField::new(
                0,
                "id".to_string(),
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            ),
            crate::spec::DataField::new(
                1,
                "value".to_string(),
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            ),
        ];

        let reader = VortexFormatReader;
        let mut stream = reader
            .read_batch_stream(
                Box::new(file_reader),
                metadata.size,
                &read_fields,
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let mut total_rows = 0;
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            total_rows += batch.num_rows();
        }
        assert_eq!(total_rows, 5);
    }

    #[tokio::test]
    async fn test_vortex_read_with_row_selection() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_vortex_row_sel.vortex";
        let output = file_io.new_output(path).unwrap();
        let schema = test_arrow_schema();

        // Write 5 rows: id=[1,2,3,4,5], value=[10,20,30,40,50]
        let mut writer: Box<dyn FormatFileWriter> = Box::new(
            VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap(),
        );
        writer
            .write(&test_batch(
                &schema,
                vec![1, 2, 3, 4, 5],
                vec![10, 20, 30, 40, 50],
            ))
            .await
            .unwrap();
        let _ = writer.close().await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let file_reader = input.reader().await.unwrap();
        let metadata = input.metadata().await.unwrap();

        let read_fields = vec![
            crate::spec::DataField::new(
                0,
                "id".to_string(),
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            ),
            crate::spec::DataField::new(
                1,
                "value".to_string(),
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            ),
        ];

        // Select rows [1,3] (inclusive), i.e. rows at index 1,2,3 → id=[2,3,4]
        let row_selection = vec![RowRange::new(1, 3)];

        let reader = VortexFormatReader;
        let mut stream = reader
            .read_batch_stream(
                Box::new(file_reader),
                metadata.size,
                &read_fields,
                None,
                None,
                Some(row_selection),
            )
            .await
            .unwrap();

        let mut all_ids = Vec::new();
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            let id_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            all_ids.extend(id_col.values().iter().copied());
        }
        assert_eq!(all_ids, vec![2, 3, 4]);
    }

    #[tokio::test]
    async fn test_vortex_read_with_empty_projection() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_vortex_empty_proj.vortex";
        let output = file_io.new_output(path).unwrap();
        let schema = test_arrow_schema();

        let mut writer: Box<dyn FormatFileWriter> = Box::new(
            VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap(),
        );
        writer
            .write(&test_batch(
                &schema,
                vec![1, 2, 3, 4, 5],
                vec![10, 20, 30, 40, 50],
            ))
            .await
            .unwrap();
        let _ = writer.close().await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let file_reader = input.reader().await.unwrap();
        let metadata = input.metadata().await.unwrap();

        let reader = VortexFormatReader;
        let mut stream = reader
            .read_batch_stream(
                Box::new(file_reader),
                metadata.size,
                &[], // empty projection
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let mut total_rows = 0;
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            assert_eq!(batch.num_columns(), 0);
            total_rows += batch.num_rows();
        }
        assert_eq!(total_rows, 5);
    }

    #[tokio::test]
    async fn test_vortex_projection_reads_ranges_in_bounded_batches() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_vortex_ranges.vortex";
        let output = file_io.new_output(path).unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("name", ArrowDataType::Utf8, false),
        ]));
        let ids: Vec<i32> = (0..10_000).collect();
        let names: Vec<String> = ids
            .iter()
            .map(|id| format!("row-{id:05}-abcdefghijklmnopqrstuvwxyz0123456789"))
            .collect();

        let mut writer: Box<dyn FormatFileWriter> = Box::new(
            VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap(),
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids.clone())),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap();
        writer.write(&batch).await.unwrap();
        let _ = writer.close().await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let file_bytes = input.read().await.unwrap();
        let metadata = input.metadata().await.unwrap();
        assert!(metadata.size > 65_535);
        let reader = VortexFormatReader;

        let bytes_read = Arc::new(AtomicU64::new(0));
        let projection = [DataField::new(
            0,
            "id".to_string(),
            DataType::Int(IntType::new()),
        )];
        let mut stream = reader
            .read_batch_stream(
                Box::new(RangeRead {
                    bytes: file_bytes.clone(),
                    bytes_read: bytes_read.clone(),
                }),
                metadata.size,
                &projection,
                None,
                Some(256),
                None,
            )
            .await
            .unwrap();

        let mut all_ids = Vec::new();
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            assert!(batch.num_rows() <= 256);
            let id_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            all_ids.extend(id_col.values().iter().copied());
        }
        assert!(bytes_read.load(Ordering::Relaxed) < metadata.size);
        assert_eq!(all_ids, ids);

        let mut sparse = reader
            .read_batch_stream(
                Box::new(RangeRead {
                    bytes: file_bytes,
                    bytes_read,
                }),
                metadata.size,
                &projection,
                None,
                Some(2),
                Some(vec![RowRange::new(0, 1), RowRange::new(3, 3)]),
            )
            .await
            .unwrap();
        let mut selected = Vec::new();
        while let Some(result) = sparse.next().await {
            let batch = result.unwrap();
            assert!(batch.num_rows() <= 2);
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            selected.extend(ids.values().iter().copied());
        }
        assert_eq!(selected, vec![0, 1, 3]);
    }

    use crate::spec::{DataType as PaimonDataType, IntType, PredicateBuilder};

    fn test_file_fields() -> Vec<DataField> {
        vec![
            DataField::new(0, "id".to_string(), PaimonDataType::Int(IntType::new())),
            DataField::new(1, "value".to_string(), PaimonDataType::Int(IntType::new())),
        ]
    }

    // -----------------------------------------------------------------------
    // Integration tests: Arrow-side predicate filtering through VortexFormatReader
    // -----------------------------------------------------------------------

    /// Helper: write test data and read back with given predicates, return collected id values.
    async fn write_and_read_with_predicates(
        path: &str,
        predicates: Option<FilePredicates>,
    ) -> Vec<i32> {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let output = file_io.new_output(path).unwrap();
        let schema = test_arrow_schema();

        // Write 5 rows: id=[1,2,3,4,5], value=[10,20,30,40,50]
        let mut writer: Box<dyn FormatFileWriter> = Box::new(
            VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap(),
        );
        writer
            .write(&test_batch(
                &schema,
                vec![1, 2, 3, 4, 5],
                vec![10, 20, 30, 40, 50],
            ))
            .await
            .unwrap();
        let _ = writer.close().await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let file_reader = input.reader().await.unwrap();
        let metadata = input.metadata().await.unwrap();

        let read_fields = test_file_fields();

        let reader = VortexFormatReader;
        let mut stream = reader
            .read_batch_stream(
                Box::new(file_reader),
                metadata.size,
                &read_fields,
                predicates.as_ref(),
                None,
                None,
            )
            .await
            .unwrap();

        let mut all_ids = Vec::new();
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            let id_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            all_ids.extend(id_col.values().iter().copied());
        }
        all_ids
    }

    #[tokio::test]
    async fn test_vortex_read_with_eq_predicate() {
        let fields = test_file_fields();
        let builder = PredicateBuilder::new(&fields);
        let pred = builder.equal("id", Datum::Int(3)).unwrap();
        let fp = FilePredicates {
            predicates: vec![pred],
            row_filter_factory: None,
            file_fields: fields,
        };
        let ids =
            write_and_read_with_predicates("memory:/test_vortex_pred_eq.vortex", Some(fp)).await;
        assert_eq!(ids, vec![3]);
    }

    #[tokio::test]
    async fn test_vortex_read_with_gt_predicate() {
        let fields = test_file_fields();
        let builder = PredicateBuilder::new(&fields);
        let pred = builder.greater_than("id", Datum::Int(3)).unwrap();
        let fp = FilePredicates {
            predicates: vec![pred],
            row_filter_factory: None,
            file_fields: fields,
        };
        let ids =
            write_and_read_with_predicates("memory:/test_vortex_pred_gt.vortex", Some(fp)).await;
        assert_eq!(ids, vec![4, 5]);
    }

    #[tokio::test]
    async fn test_vortex_read_with_in_predicate() {
        let fields = test_file_fields();
        let builder = PredicateBuilder::new(&fields);
        let pred = builder
            .is_in("id", vec![Datum::Int(1), Datum::Int(4)])
            .unwrap();
        let fp = FilePredicates {
            predicates: vec![pred],
            row_filter_factory: None,
            file_fields: fields,
        };
        let ids =
            write_and_read_with_predicates("memory:/test_vortex_pred_in.vortex", Some(fp)).await;
        assert_eq!(ids, vec![1, 4]);
    }

    #[tokio::test]
    async fn test_vortex_read_with_combined_predicates() {
        let fields = test_file_fields();
        let builder = PredicateBuilder::new(&fields);
        // id >= 2 AND value < 50
        let pred1 = builder.greater_or_equal("id", Datum::Int(2)).unwrap();
        let pred2 = builder.less_than("value", Datum::Int(50)).unwrap();
        let fp = FilePredicates {
            predicates: vec![pred1, pred2],
            row_filter_factory: None,
            file_fields: fields,
        };
        let ids =
            write_and_read_with_predicates("memory:/test_vortex_pred_combined.vortex", Some(fp))
                .await;
        // id=[2,3,4] (id>=2 and value<50, excludes id=5/value=50)
        assert_eq!(ids, vec![2, 3, 4]);
    }

    #[tokio::test]
    async fn test_vortex_read_with_no_match_predicate() {
        let fields = test_file_fields();
        let builder = PredicateBuilder::new(&fields);
        let pred = builder.equal("id", Datum::Int(99)).unwrap();
        let fp = FilePredicates {
            predicates: vec![pred],
            row_filter_factory: None,
            file_fields: fields,
        };
        let ids =
            write_and_read_with_predicates("memory:/test_vortex_pred_nomatch.vortex", Some(fp))
                .await;
        assert!(ids.is_empty());
    }

    #[tokio::test]
    async fn test_vortex_read_filter_column_not_projected() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_vortex_pred_unprojected.vortex";
        let output = file_io.new_output(path).unwrap();
        let schema = test_arrow_schema();

        let mut writer: Box<dyn FormatFileWriter> = Box::new(
            VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap(),
        );
        writer
            .write(&test_batch(
                &schema,
                vec![1, 2, 3, 4, 5],
                vec![10, 20, 30, 40, 50],
            ))
            .await
            .unwrap();
        let _ = writer.close().await.unwrap();

        let fields = test_file_fields();
        let builder = PredicateBuilder::new(&fields);
        let pred = builder.greater_than("value", Datum::Int(30)).unwrap();
        let fp = FilePredicates {
            predicates: vec![pred],
            row_filter_factory: None,
            file_fields: fields.clone(),
        };
        let read_fields = vec![fields[0].clone()];

        let input = file_io.new_input(path).unwrap();
        let file_reader = input.reader().await.unwrap();
        let metadata = input.metadata().await.unwrap();
        let reader = VortexFormatReader;
        let mut stream = reader
            .read_batch_stream(
                Box::new(file_reader),
                metadata.size,
                &read_fields,
                Some(&fp),
                None,
                None,
            )
            .await
            .unwrap();

        let mut all_ids = Vec::new();
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            assert_eq!(batch.num_columns(), 1);
            let id_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            all_ids.extend(id_col.values().iter().copied());
        }
        assert_eq!(all_ids, vec![4, 5]);
    }

    #[tokio::test]
    async fn test_vortex_empty_projection_with_predicate_returns_filtered_count() {
        let fields = test_file_fields();
        let builder = PredicateBuilder::new(&fields);
        let pred = builder.greater_than("id", Datum::Int(3)).unwrap();
        let fp = FilePredicates {
            predicates: vec![pred],
            row_filter_factory: None,
            file_fields: fields,
        };

        let count = write_and_read_empty_projection_with_predicates(
            "memory:/test_vortex_empty_proj_pred.vortex",
            Some(fp),
        )
        .await;
        assert_eq!(count, 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_vortex_predicate_reads_do_not_block_each_other() {
        let fields = test_file_fields();
        let builder = PredicateBuilder::new(&fields);
        let eq = FilePredicates {
            predicates: vec![builder.equal("id", Datum::Int(3)).unwrap()],
            row_filter_factory: None,
            file_fields: fields.clone(),
        };
        let gt = FilePredicates {
            predicates: vec![builder.greater_than("id", Datum::Int(3)).unwrap()],
            row_filter_factory: None,
            file_fields: fields.clone(),
        };
        let combined = FilePredicates {
            predicates: vec![
                builder.greater_or_equal("id", Datum::Int(2)).unwrap(),
                builder.less_than("value", Datum::Int(50)).unwrap(),
            ],
            row_filter_factory: None,
            file_fields: fields,
        };

        let (empty, eq, gt, combined) = tokio::join!(
            write_and_read_empty_projection("memory:/test_vortex_concurrent_empty.vortex"),
            write_and_read_with_predicates("memory:/test_vortex_concurrent_eq.vortex", Some(eq)),
            write_and_read_with_predicates("memory:/test_vortex_concurrent_gt.vortex", Some(gt)),
            write_and_read_with_predicates(
                "memory:/test_vortex_concurrent_combined.vortex",
                Some(combined)
            ),
        );

        assert_eq!(empty, 5);
        assert_eq!(eq, vec![3]);
        assert_eq!(gt, vec![4, 5]);
        assert_eq!(combined, vec![2, 3, 4]);
    }

    async fn write_and_read_empty_projection(path: &str) -> usize {
        write_and_read_empty_projection_with_predicates(path, None).await
    }

    async fn write_and_read_empty_projection_with_predicates(
        path: &str,
        predicates: Option<FilePredicates>,
    ) -> usize {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let output = file_io.new_output(path).unwrap();
        let schema = test_arrow_schema();

        let mut writer: Box<dyn FormatFileWriter> = Box::new(
            VortexFormatWriter::new(&output, schema.clone(), None)
                .await
                .unwrap(),
        );
        writer
            .write(&test_batch(
                &schema,
                vec![1, 2, 3, 4, 5],
                vec![10, 20, 30, 40, 50],
            ))
            .await
            .unwrap();
        let _ = writer.close().await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let file_reader = input.reader().await.unwrap();
        let metadata = input.metadata().await.unwrap();

        let reader = VortexFormatReader;
        let mut stream = reader
            .read_batch_stream(
                Box::new(file_reader),
                metadata.size,
                &[],
                predicates.as_ref(),
                None,
                None,
            )
            .await
            .unwrap();

        let mut total_rows = 0;
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            assert_eq!(batch.num_columns(), 0);
            total_rows += batch.num_rows();
        }
        total_rows
    }

    #[tokio::test]
    async fn test_vortex_writer_rejects_a_map_column() {
        use crate::arrow::build_target_arrow_schema;
        use crate::spec::{DataField, DataType, IntType, MapType, VarCharType};

        let fields = vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "tags".to_string(),
                DataType::Map(MapType::new(
                    DataType::VarChar(VarCharType::string_type()),
                    DataType::Int(IntType::new()),
                )),
            ),
        ];
        let schema = build_target_arrow_schema(&fields).unwrap();

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let output = file_io.new_output("memory:/reject_map.vortex").unwrap();

        let err = match VortexFormatWriter::new(&output, schema, None).await {
            Ok(_) => panic!("the vortex writer cannot convert a Map column"),
            Err(err) => err,
        };
        let Error::Unsupported { message } = err else {
            panic!("expected Unsupported, got {err:?}");
        };
        assert!(message.contains("'tags'"), "message: {message}");
        assert!(message.contains("Map"), "message: {message}");
    }

    #[tokio::test]
    async fn test_vortex_writer_rejects_a_multiset_nested_in_a_row() {
        use crate::arrow::build_target_arrow_schema;
        use crate::spec::{DataField, DataType, IntType, MultisetType, RowType, VarCharType};

        let fields = vec![DataField::new(
            0,
            "nested".to_string(),
            DataType::Row(RowType::new(vec![
                DataField::new(1, "n".to_string(), DataType::Int(IntType::new())),
                DataField::new(
                    2,
                    "m".to_string(),
                    DataType::Multiset(MultisetType::new(DataType::VarChar(
                        VarCharType::string_type(),
                    ))),
                ),
            ])),
        )];
        let schema = build_target_arrow_schema(&fields).unwrap();

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let output = file_io
            .new_output("memory:/reject_nested_multiset.vortex")
            .unwrap();

        let err = match VortexFormatWriter::new(&output, schema, None).await {
            Ok(_) => panic!("a nested Multiset is just as unconvertible as a top-level Map"),
            Err(err) => err,
        };
        let Error::Unsupported { message } = err else {
            panic!("expected Unsupported, got {err:?}");
        };
        assert!(message.contains("'nested'"), "message: {message}");
        assert!(message.contains("Map"), "message: {message}");
    }

    /// Positive control: a nested ROW of primitives must still be accepted, so the walk
    /// cannot be satisfied by a blanket `Struct(..) => true`.
    #[tokio::test]
    async fn test_vortex_writer_accepts_a_nested_row_of_primitives() {
        use crate::arrow::build_target_arrow_schema;
        use crate::spec::{DataField, DataType, IntType, RowType, VarCharType};

        let fields = vec![DataField::new(
            0,
            "nested".to_string(),
            DataType::Row(RowType::new(vec![
                DataField::new(1, "n".to_string(), DataType::Int(IntType::new())),
                DataField::new(
                    2,
                    "s".to_string(),
                    DataType::VarChar(VarCharType::string_type()),
                ),
            ])),
        )];
        let schema = build_target_arrow_schema(&fields).unwrap();

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let output = file_io
            .new_output("memory:/accept_nested_row.vortex")
            .unwrap();

        VortexFormatWriter::new(&output, schema, None)
            .await
            .expect("a nested ROW of primitives is convertible");
    }
}
