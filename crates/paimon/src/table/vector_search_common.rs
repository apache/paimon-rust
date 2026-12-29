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

//! Shared vector-search option validation, index I/O helpers, and result ordering.

use crate::io::{FileIO, InputFile};
use crate::spec::{CoreOptions, DataField, IndexManifestEntry, Predicate, ROW_ID_FIELD_NAME};
use crate::table::global_index_types::builtin_vector_index_type;
use crate::table::index_file_path::IndexFileLocation;
use crate::table::pk_vector_position_read::{PKEY_VECTOR_POSITION_COLUMN, SEARCH_SCORE_COLUMN};
use crate::table::read_builder::resolve_projected_fields;
use crate::table::Table;
use crate::vindex::pkvector::metric::VectorSearchMetric;
use crate::vindex::range_reader::RangeIoStats;
use crate::vindex::{is_vindex_index_type, VectorIndexMeta, VindexVectorIndexOptions};
use arrow_array::{Int64Array, RecordBatch};
use arrow_select::interleave::interleave_record_batch;
use bytes::{Buf, Bytes};
use paimon_vindex_core::diskann_io::{DISKANN_HEADER_SIZE, DISKANN_MAGIC, DISKANN_VERSION};
use paimon_vindex_core::distance::MetricType;
use paimon_vindex_core::index::{IndexType, VectorIndexReader as VIndexReader};
use paimon_vindex_core::io::{MAGIC as IVF_PQ_MAGIC, VERSION as IVF_PQ_VERSION};
use paimon_vindex_core::ivfflat_io::{IVFFLAT_MAGIC, IVFFLAT_VERSION};
use paimon_vindex_core::ivfrq_io::{IVF_RQ_MAGIC, IVF_RQ_VERSION};
use paimon_vindex_core::ivfsq_io::{IVF_SQ_BITS, IVF_SQ_HEADER_SIZE, IVF_SQ_MAGIC, IVF_SQ_VERSION};
use std::collections::HashMap;
use std::io::{self, Cursor};

pub(super) use super::partition_filter::validate_partition_filter;

/// Persisted properties available from the native vector file header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IndexVectorSemantics {
    pub index_type: IndexType,
    pub metric: MetricType,
    pub dimension: usize,
    pub nlist: usize,
    pub rq_bits: Option<usize>,
    pub pq_m: Option<usize>,
    pub total_vectors: i64,
}

impl IndexVectorSemantics {
    pub(super) fn matches_options(self, options: &VindexVectorIndexOptions) -> bool {
        self.index_type.as_str() == options.native_options["index.type"]
            && self.metric.as_str() == options.native_options["metric"]
            && self.dimension == options.dimension()
    }
}

pub(super) async fn find_metric_conflict<'a>(
    table: &Table,
    mut entries: Vec<&'a IndexManifestEntry>,
    mut expected: Option<VectorSearchMetric>,
) -> crate::Result<Option<&'a IndexManifestEntry>> {
    use super::centroid_index::{self, Descriptor};
    use std::collections::HashSet;

    // A trained router can outlive all its vector shards.
    if entries
        .iter()
        .any(|e| Descriptor::is_wrapped(&e.index_file))
    {
        let routers = centroid_index::group(entries.iter().copied())?
            .into_iter()
            .filter(|generation| generation.vector_count > 0)
            .map(|generation| generation.router.index_file.file_name.as_str())
            .collect::<HashSet<_>>();
        entries.retain(|entry| {
            !Descriptor::is_wrapped(&entry.index_file)
                || routers.contains(entry.index_file.file_name.as_str())
        });
    }
    if entries.is_empty() || (expected.is_none() && entries.len() == 1) {
        return Ok(None);
    }
    let options = table.schema().core_options();
    let concurrency = options
        .global_index_thread_num()?
        .min(options.global_index_vindex_read_thread_num()?);
    for batch in entries.chunks(concurrency) {
        let metrics =
            futures::future::try_join_all(batch.iter().map(|entry| {
                read_persisted_vector_metric(table.file_io(), table.location(), entry)
            }))
            .await?;
        for (entry, metric) in batch.iter().zip(metrics) {
            let Some(metric) = metric else { continue };
            if *expected.get_or_insert(metric) != metric {
                return Ok(Some(entry));
            }
        }
    }
    Ok(None)
}

pub(super) async fn read_persisted_vector_metric(
    file_io: &FileIO,
    table_path: &str,
    entry: &IndexManifestEntry,
) -> crate::Result<Option<VectorSearchMetric>> {
    // Centroid descriptors are binary, only range shards carry JSON.
    if !super::centroid_index::Descriptor::is_wrapped(&entry.index_file) {
        if let Some(metric) = VectorIndexMeta::read_metric(&entry.index_file)? {
            return Ok(Some(metric));
        }
    }
    Ok(
        read_index_vector_metric(file_io, table_path.trim_end_matches('/'), entry)
            .await?
            .map(VectorSearchMetric::from_vindex),
    )
}

/// Read the scoring metric from the centroid descriptor or the native file header.
pub(super) async fn read_index_vector_metric(
    file_io: &FileIO,
    table_path: &str,
    entry: &IndexManifestEntry,
) -> crate::Result<Option<MetricType>> {
    if entry.index_file.global_index_meta.is_none()
        || builtin_vector_index_type(&entry.index_file.index_type).is_none()
    {
        return Ok(None);
    }
    use super::centroid_index::{Descriptor, Role};
    if Descriptor::is_wrapped(&entry.index_file) {
        if !Descriptor::is_router(&entry.index_file) {
            return Ok(None);
        }
        let descriptor = Descriptor::parse(&entry.index_file)?.unwrap();
        if descriptor.role == Role::Router(0) {
            return Ok(None);
        }
        return descriptor.router_metric().map(Some);
    }
    let path = global_vector_index_path(table_path, entry);
    let size = entry.index_file.file_size.max(0) as u64;
    Ok(Some(
        load_vector_index_header(file_io, &path, size, HeaderCache::Prefix)
            .await?
            .metric,
    ))
}

/// Read the native definition of an existing range index before reusing its coverage.
/// Missing or damaged payloads are eligible for rebuilding from their source rows.
pub(super) async fn read_index_vector_semantics(
    file_io: &FileIO,
    table_path: &str,
    entry: &IndexManifestEntry,
) -> crate::Result<Option<IndexVectorSemantics>> {
    if entry.index_file.global_index_meta.is_none()
        || builtin_vector_index_type(&entry.index_file.index_type).is_none()
    {
        return Ok(None);
    }
    let path = global_vector_index_path(table_path, entry);
    let size = entry.index_file.file_size.max(0) as u64;
    read_retained_vector_index_header(file_io, &path, size).await
}

fn global_vector_index_path(table_path: &str, entry: &IndexManifestEntry) -> String {
    IndexFileLocation::Global { table_path }.resolve(
        &entry.index_file.file_name,
        entry.index_file.external_path.as_deref(),
    )
}

/// Read the index type, metric and dimension from a native vector index header.
pub(super) async fn read_vector_index_header(
    file_io: &FileIO,
    path: &str,
    file_size: u64,
) -> crate::Result<IndexVectorSemantics> {
    load_vector_index_header(file_io, path, file_size, HeaderCache::Existing).await
}

async fn load_vector_index_header(
    file_io: &FileIO,
    path: &str,
    file_size: u64,
    cache: HeaderCache,
) -> crate::Result<IndexVectorSemantics> {
    let input = file_io.new_input(path)?;
    let header = read_vector_index_header_bytes(&input, file_size, cache)
        .await
        .map_err(|error| vector_header_read_error(path, error))?;
    parse_vector_index_header(header.bytes, header.expected_size)
        .map_err(|error| vector_header_format_error(path, error))
}

/// A missing or malformed retained payload can be rebuilt from its live sources.
pub(super) async fn read_retained_vector_index_header(
    file_io: &FileIO,
    path: &str,
    file_size: u64,
) -> crate::Result<Option<IndexVectorSemantics>> {
    let input = file_io.new_input(path)?;
    let result = read_vector_index_header_bytes(&input, file_size, HeaderCache::Existing).await;
    let header = match result {
        Ok(header) => header,
        Err(error) => {
            let check_size = match &error {
                // OpenDAL reports a local EISDIR as a temporary Unexpected error.
                crate::Error::IoUnexpected { source, .. }
                    if std::error::Error::source(source)
                        .and_then(|cause| cause.downcast_ref::<io::Error>())
                        .is_some_and(|cause| cause.kind() == io::ErrorKind::IsADirectory) =>
                {
                    true
                }
                crate::Error::IoUnexpected { source, .. } if !source.is_temporary() => {
                    if source.is_permanent() && source.kind() == opendal::ErrorKind::NotFound {
                        return Ok(None);
                    }
                    // Retry layers mark terminal errors as persistent, including 404s.
                    matches!(
                        source.kind(),
                        opendal::ErrorKind::NotFound
                            | opendal::ErrorKind::RangeNotSatisfied
                            | opendal::ErrorKind::Unexpected
                    )
                }
                // The range can return fewer bytes than the recorded header length.
                crate::Error::DataInvalid { .. } => true,
                _ => false,
            };
            if check_size
                && stat_retained_vector_index_size(&input)
                    .await
                    .is_ok_and(|size| size.is_none_or(|size| size < file_size))
            {
                return Ok(None);
            }
            return Err(vector_header_read_error(path, error));
        }
    };
    // With an unknown total in Content-Range, OpenDAL may report the length
    // of the response fragment. Confirm a potentially short object with stat.
    let object_size = match header
        .reported_size
        .filter(|&size| size >= header.expected_size)
    {
        Some(size) => Some(size),
        None => stat_retained_vector_index_size(&input)
            .await
            .map_err(|error| vector_header_read_error(path, error))?,
    };
    if object_size.is_none_or(|size| size < header.expected_size) {
        return Ok(None);
    }
    match parse_vector_index_header(header.bytes, header.expected_size) {
        Ok(header) => Ok(Some(header)),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(vector_header_format_error(path, error)),
    }
}

pub(super) async fn stat_retained_vector_index_size(
    input: &InputFile,
) -> crate::Result<Option<u64>> {
    match input.metadata().await {
        Ok(status) => Ok((!status.is_dir).then_some(status.size)),
        Err(crate::Error::IoUnexpected { source, .. })
            if !source.is_temporary() && source.kind() == opendal::ErrorKind::NotFound =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn vector_header_read_error(path: &str, error: crate::Error) -> crate::Error {
    crate::Error::DataInvalid {
        message: format!("Failed to read vindex index file '{path}' for vector metric: {error}"),
        source: Some(Box::new(error)),
    }
}

fn vector_header_format_error(path: &str, error: io::Error) -> crate::Error {
    crate::Error::DataInvalid {
        message: format!("Failed to read native vector index metadata for '{path}': {error}"),
        source: Some(Box::new(error)),
    }
}

struct VectorIndexHeaderBytes {
    bytes: Bytes,
    expected_size: u64,
    reported_size: Option<u64>,
}

enum HeaderCache {
    Existing,
    Prefix,
}

async fn read_vector_index_header_bytes(
    input: &InputFile,
    file_size: u64,
    cache: HeaderCache,
) -> crate::Result<VectorIndexHeaderBytes> {
    let stat_size = if file_size == 0 {
        Some(input.metadata().await?.size)
    } else {
        None
    };
    let file_size = stat_size.unwrap_or(file_size);
    let header_size = file_size.min(DISKANN_HEADER_SIZE as u64);
    let (bytes, reported_size) = match cache {
        HeaderCache::Existing => {
            input
                .read_range_with_reported_size(0..header_size, file_size)
                .await?
        }
        HeaderCache::Prefix => (
            input.read_prefix_with_cache(file_size, header_size).await?,
            None,
        ),
    };
    if bytes.len() < header_size as usize {
        return Err(crate::Error::DataInvalid {
            message: format!(
                "Short vector index header read, expected {header_size} bytes, received {}",
                bytes.len()
            ),
            source: None,
        });
    }
    Ok(VectorIndexHeaderBytes {
        bytes,
        expected_size: file_size,
        reported_size: reported_size.or(stat_size),
    })
}

fn parse_vector_index_header(bytes: Bytes, file_size: u64) -> io::Result<IndexVectorSemantics> {
    let mut prefix = bytes.get(..8).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "Truncated vector index header",
        )
    })?;
    let magic = prefix.get_u32_le();
    let version = prefix.get_u32_le();
    let supported_version = match magic {
        IVFFLAT_MAGIC => IVFFLAT_VERSION,
        IVF_PQ_MAGIC => IVF_PQ_VERSION,
        IVF_RQ_MAGIC => IVF_RQ_VERSION,
        IVF_SQ_MAGIC => IVF_SQ_VERSION,
        DISKANN_MAGIC => DISKANN_VERSION,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unknown vector index magic: {magic:#010x}"),
            ));
        }
    };
    if version != supported_version {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("Unsupported vector index version {version} for magic {magic:#010x}"),
        ));
    }
    // Opening an IVF-SQ reader also loads its quantizer sections. The fixed
    // header carries the index properties needed for scoring and maintenance.
    if magic == IVF_SQ_MAGIC {
        let header = bytes.get(..IVF_SQ_HEADER_SIZE).ok_or_else(|| {
            io::Error::new(io::ErrorKind::UnexpectedEof, "Truncated IVF-SQ header")
        })?;
        let mut fields = &header[8..36];
        let dimension = fields.get_i32_le();
        let nlist = fields.get_i32_le();
        let code = fields.get_u32_le();
        let total_vectors = fields.get_i64_le();
        let bits = fields.get_u32_le();
        let flags = fields.get_u32_le();
        // IVF-SQ v1 requires delta IDs and blocked codes.
        if dimension <= 0
            || nlist <= 0
            || total_vectors < 0
            || bits != IVF_SQ_BITS
            || flags != 0b11
            || header[44..].iter().any(|&byte| byte != 0)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid IVF-SQ header",
            ));
        }
        let metric = MetricType::from_code(code).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unknown metric type: {code}"),
            )
        })?;
        let lists = nlist as u128;
        let dimensions = dimension as u128;
        let bounds_bytes = (lists + 1) * dimensions * 8;
        let centroid_bytes = lists * dimensions * 4;
        let offset_table_bytes = lists * 16;
        let minimum_size =
            IVF_SQ_HEADER_SIZE as u128 + bounds_bytes + centroid_bytes + offset_table_bytes;
        if u128::from(file_size) < minimum_size {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Truncated IVF-SQ metadata",
            ));
        }
        return Ok(IndexVectorSemantics {
            index_type: IndexType::IvfSq,
            metric,
            dimension: dimension as usize,
            nlist: nlist as usize,
            rq_bits: None,
            pq_m: None,
            total_vectors,
        });
    }
    let metadata = VIndexReader::open(Cursor::new(bytes))?.metadata();
    Ok(IndexVectorSemantics {
        index_type: metadata.index_type,
        metric: metadata.metric,
        dimension: metadata.dimension,
        nlist: metadata.nlist,
        rq_bits: metadata.rq_bits,
        pq_m: metadata.pq_m,
        total_vectors: metadata.total_vectors,
    })
}

pub(super) fn add_filter(current: &mut Option<Predicate>, filter: Predicate) {
    *current = Some(match current.take() {
        Some(previous) => Predicate::and(vec![previous, filter]),
        None => filter,
    });
}

/// Resolve query and table sources separately, preserving query-over-table
/// precedence while keeping the implementation and its parameters together.
pub(super) struct VectorSearchOptions {
    pub table_metric: String,
    pub resolved: crate::spec::VectorIndexOptions,
    pub query_options: HashMap<String, String>,
}

pub(super) fn resolve_vector_search_options(
    table_options: &HashMap<String, String>,
    query_options: &HashMap<String, String>,
    column: &str,
    explicit: Option<&str>,
    default_metric: bool,
) -> crate::Result<VectorSearchOptions> {
    let mut query =
        CoreOptions::new(query_options).vector_index_options(explicit, column, false)?;
    let mut table = CoreOptions::new(table_options).vector_index_options(
        query.index_type.as_deref().or(explicit),
        column,
        default_metric,
    )?;
    if query.index_type.is_none() && table.index_type.is_some() {
        query = CoreOptions::new(query_options).vector_index_options(
            table.index_type.as_deref(),
            column,
            false,
        )?;
    }
    let table_metric = table.metric.clone();
    if let Some(kind) = table.index_type.as_deref() {
        if !is_vindex_index_type(kind) {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Unsupported vector index type for {column}: {kind}"),
            });
        }
        if let Some(metric) = query.options.get(&format!("{kind}.metric")) {
            table.metric = metric.clone();
        }
        table.options = merge_vector_read_options(&table.options, &query.options, column, kind);
    } else {
        table.options.extend(query.options.clone());
    }
    Ok(VectorSearchOptions {
        table_metric,
        resolved: table,
        query_options: query.options,
    })
}

pub(super) fn current_tokio_runtime_handle() -> crate::Result<tokio::runtime::Handle> {
    tokio::runtime::Handle::try_current().map_err(|error| crate::Error::UnexpectedError {
        message: "Vector index range reader requires a Tokio runtime".to_string(),
        source: Some(Box::new(error)),
    })
}

fn vindex_index_parallelism(entry_count: usize, max_concurrency: usize) -> usize {
    entry_count.min(max_concurrency).max(1)
}

pub(super) fn log_vindex_range_io_stats(file: &str, query_count: usize, stats: &RangeIoStats) {
    let stats = stats.snapshot();
    log::debug!(
        target: "paimon::vector_search",
        "event=paimon_vector_range_io file={} nq={} logical_ranges={} requested_bytes={} file_read_calls={} returned_bytes={} read_ahead_hits={} io_wait_sum_ms={:.3} range_permit_wait_sum_ms={:.3} peak_in_flight_reads={} read_many_merged_ranges={} read_many_chunks={} read_many_chunk_size_sum={} read_many_chunk_size_min={} read_many_chunk_size_max={}",
        file,
        query_count,
        stats.logical_ranges,
        stats.requested_bytes,
        stats.file_read_calls,
        stats.returned_bytes,
        stats.read_ahead_hits,
        stats.io_wait_nanos as f64 / 1_000_000.0,
        stats.range_permit_wait_nanos as f64 / 1_000_000.0,
        stats.peak_in_flight_reads,
        stats.read_many_merged_ranges,
        stats.read_many_chunks,
        stats.read_many_chunk_size_sum,
        stats.read_many_chunk_size_min,
        stats.read_many_chunk_size_max,
    );
}

pub(super) fn vindex_concurrency_limits(
    core_options: &CoreOptions<'_>,
    entry_count: usize,
    max_concurrency: usize,
) -> crate::Result<(usize, usize)> {
    Ok((
        vindex_index_parallelism(entry_count, max_concurrency),
        core_options.global_index_vindex_read_thread_num()?,
    ))
}

/// Unwrap a single-query result from a batch entry point that must return exactly
/// one element per input query.
///
/// The batch terminals below are handed one query, so their result vector holds
/// exactly one entry. A `debug_assert_eq!(len, 1)` followed by `remove(0)` checked
/// that only in debug builds, where a release build would instead panic on an index
/// out of bounds for an empty vector -- or SILENTLY return the first of several,
/// pairing the caller's single query with another query's result. A length that is
/// wrong means the batch ran the wrong number of searches, which is a programming
/// error in this crate rather than bad input, so it is reported as one.
pub(super) fn take_only_result<T>(results: Vec<T>, operation: &str) -> crate::Result<T> {
    let mut results = results.into_iter();
    let result = results
        .next()
        .ok_or_else(|| crate::Error::UnexpectedError {
            message: format!("{operation} returned no result for one query"),
            source: None,
        })?;
    if results.next().is_some() {
        return Err(crate::Error::UnexpectedError {
            message: format!("{operation} returned more than one result for one query"),
            source: None,
        });
    }
    Ok(result)
}

/// Resolve the projected fields for the materialization read-type. Default
/// (no projection set) is all user table fields; otherwise the requested
/// names resolved via `resolve_projected_fields`. Rejects reserved metadata
/// names and `_ROW_ID` so a user cannot request a hidden column.
pub(super) fn resolve_materialize_read_type(
    table: &Table,
    projection: Option<&[String]>,
) -> crate::Result<Vec<DataField>> {
    let fields = match projection {
        None => table.schema().fields().to_vec(),
        Some(names) => {
            for name in names {
                if is_reserved_read_column(name) {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "vector search read projection must not request reserved column '{name}'"
                        ),
                        source: None,
                    });
                }
            }
            resolve_projected_fields(
                table.identifier().full_name(),
                table.schema().fields(),
                names,
                true,
            )?
        }
    };
    // The default projection returns every user column, so a user column
    // whose name collides with an injected metadata column must be rejected
    // on the resolved field list too — not only when explicitly requested.
    ensure_no_reserved_read_columns(&fields)?;
    Ok(fields)
}

/// Names a read injects as metadata columns — `__paimon_search_score`,
/// `_PKEY_VECTOR_POSITION`, and `_ROW_ID` — that a materialized read type must
/// not reuse for a user column.
fn is_reserved_read_column(name: &str) -> bool {
    name == PKEY_VECTOR_POSITION_COLUMN || name == SEARCH_SCORE_COLUMN || name == ROW_ID_FIELD_NAME
}

/// Reject a materialized read type whose resolved fields contain a reserved
/// metadata column name. Applied to the RESOLVED field list so the default
/// (all user columns) projection is covered, not only an explicit one.
pub(crate) fn ensure_no_reserved_read_columns(fields: &[DataField]) -> crate::Result<()> {
    for field in fields {
        if is_reserved_read_column(field.name()) {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "search read must not include reserved column '{}'",
                    field.name()
                ),
                source: None,
            });
        }
    }
    Ok(())
}

/// One materialized row tagged with its best-first `rank` and its `(batch_index,
/// row_index)` location in the retained materialization batches.
pub(crate) struct RankedRow {
    rank: usize,
    batch_index: usize,
    row_index: usize,
}

/// For each row in a materialized batch, look up its best-first rank via the
/// `(partition bytes, bucket, file, position)` key and record its location. The
/// `_PKEY_VECTOR_POSITION` column supplies the physical position; every row must
/// map to a candidate rank (the batch came from that candidate's file), so a miss
/// fails loud rather than silently dropping a row.
#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_ranked_rows(
    batch: &RecordBatch,
    batch_index: usize,
    partition_bytes: &[u8],
    bucket: i32,
    file_name: &str,
    rank_of: &HashMap<(Vec<u8>, i32, String, i64), usize>,
    out: &mut Vec<RankedRow>,
) -> crate::Result<()> {
    let position_idx = batch
        .schema()
        .index_of(PKEY_VECTOR_POSITION_COLUMN)
        .map_err(|_| crate::Error::DataInvalid {
            message: format!("materialized batch missing {PKEY_VECTOR_POSITION_COLUMN} column"),
            source: None,
        })?;
    let positions = batch
        .column(position_idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| crate::Error::DataInvalid {
            message: format!("{PKEY_VECTOR_POSITION_COLUMN} column is not Int64"),
            source: None,
        })?;
    for row_index in 0..batch.num_rows() {
        let position = positions.value(row_index);
        let key = (
            partition_bytes.to_vec(),
            bucket,
            file_name.to_string(),
            position,
        );
        let rank = *rank_of.get(&key).ok_or_else(|| crate::Error::DataInvalid {
            message: format!(
                "materialized row (file {file_name}, position {position}) has no matching search candidate"
            ),
            source: None,
        })?;
        out.push(RankedRow {
            rank,
            batch_index,
            row_index,
        });
    }
    Ok(())
}

/// Reorder the materialized rows into best-first order and drop the internal
/// `_PKEY_VECTOR_POSITION` column, yielding a single output batch (empty input
/// yields no batches). The projected user columns and `__paimon_search_score` are
/// retained.
pub(crate) fn reorder_and_strip_position(
    batches: &[RecordBatch],
    mut ranked: Vec<RankedRow>,
) -> crate::Result<Vec<RecordBatch>> {
    if ranked.is_empty() {
        return Ok(Vec::new());
    }
    ranked.sort_by_key(|r| r.rank);
    let indices: Vec<(usize, usize)> = ranked
        .iter()
        .map(|r| (r.batch_index, r.row_index))
        .collect();
    let refs: Vec<&RecordBatch> = batches.iter().collect();
    let reordered =
        interleave_record_batch(&refs, &indices).map_err(|e| crate::Error::DataInvalid {
            message: format!("failed to reorder vector search read rows: {e}"),
            source: None,
        })?;

    // Drop the internal position column; keep every other column (projected user
    // columns + __paimon_search_score) in order.
    let position_idx = reordered
        .schema()
        .index_of(PKEY_VECTOR_POSITION_COLUMN)
        .map_err(|_| crate::Error::DataInvalid {
            message: format!("reordered batch missing {PKEY_VECTOR_POSITION_COLUMN} column"),
            source: None,
        })?;
    let keep: Vec<usize> = (0..reordered.num_columns())
        .filter(|i| *i != position_idx)
        .collect();
    let projected = reordered
        .project(&keep)
        .map_err(|e| crate::Error::DataInvalid {
            message: format!("failed to drop position column: {e}"),
            source: None,
        })?;
    Ok(vec![projected])
}

/// Java VectorRangeRead validates the effective options before pinning a
/// snapshot. An explicitly pinned reader already has its complete input.
pub(super) fn validate_range_scan_options(
    table: &Table,
    query: &HashMap<String, String>,
    prepared: bool,
) -> crate::Result<()> {
    // A snapshot cached by table time travel still accepts query options.
    // Only a prepared search already owns its complete selection.
    if prepared {
        return Ok(());
    }
    let mut effective = table.schema().options().clone();
    effective.extend(query.clone());
    let core = CoreOptions::new(&effective);
    let unsupported = |key: &str| crate::Error::DataInvalid {
        message: format!("Vector range search does not support '{key}'"),
        source: None,
    };
    if let Some(key) = core.incremental_or_creation_time_option() {
        return Err(unsupported(key));
    }
    for key in ["scan.bounded.watermark", crate::spec::SCAN_BUCKET_OPTION] {
        if effective.contains_key(key) {
            return Err(unsupported(key));
        }
    }
    for (key, allowed) in [
        ("incremental-between-tag-to-snapshot", &["false"][..]),
        ("batch-scan-mode", &["none"][..]),
        ("stream-scan-mode", &["none", "file-monitor"][..]),
    ] {
        if effective
            .get(key)
            .is_some_and(|value| !allowed.iter().any(|mode| value.eq_ignore_ascii_case(mode)))
        {
            return Err(unsupported(key));
        }
    }
    core.validate_scan_options()
}

/// Unlike Top-K, range reads include unindexed rows by default.
pub(super) fn range_search_options(
    table: &HashMap<String, String>,
    query: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut options = query.clone();
    if !["vector-index.search-mode", "global-index.search-mode"]
        .iter()
        .any(|&key| table.contains_key(key) || query.contains_key(key))
    {
        options.insert("vector-index.search-mode".into(), "detail".into());
    }
    options
}

pub(super) fn indexed_search_limit(limit: usize, refine_factor: usize) -> crate::Result<usize> {
    if refine_factor == 0 {
        return Ok(limit);
    }
    let search_limit =
        limit
            .checked_mul(refine_factor)
            .ok_or_else(|| crate::Error::ConfigInvalid {
                message: format!(
                    "Vector search limit overflow: limit={limit}, refine factor={refine_factor}"
                ),
            })?;
    if search_limit > i32::MAX as usize {
        return Err(crate::Error::ConfigInvalid {
            message: format!(
                "Vector search limit overflow: limit={limit}, refine factor={refine_factor}"
            ),
        });
    }
    Ok(search_limit)
}

pub(super) fn normalize_metric(metric: &str) -> String {
    metric.to_ascii_lowercase().replace('-', "_")
}

fn indexed_type_prefixes(field_name: &str, index_type: &str) -> Vec<String> {
    let mut prefixes = Vec::new();
    add_refine_prefixes(&mut prefixes, &format!("fields.{field_name}."), index_type);
    add_refine_prefixes(&mut prefixes, "", index_type);
    prefixes
}

fn add_refine_prefixes(prefixes: &mut Vec<String>, base: &str, index_type: &str) {
    if !index_type.is_empty() {
        prefixes.push(format!("{base}{index_type}."));
        let normalized = normalize_metric(index_type);
        if normalized != index_type {
            prefixes.push(format!("{base}{normalized}."));
        }
        if normalized.starts_with("ivf") {
            prefixes.push(format!("{base}ivf."));
        }
    }
    prefixes.push(base.to_string());
}

#[cfg(test)]
pub(super) fn configured_refine_factor(
    search_options: &HashMap<String, String>,
    table_options: &HashMap<String, String>,
    field_name: &str,
    index_type: &str,
) -> crate::Result<usize> {
    let query = CoreOptions::new(search_options)
        .vector_index_options(Some(index_type), field_name, false)?
        .options;
    if let Some(value) = configured_refine_factor_from_options(&query, field_name, index_type) {
        return parse_refine_factor(&value);
    }
    let resolved = CoreOptions::new(table_options)
        .vector_index_options(Some(index_type), field_name, false)?
        .options;
    resolved_refine_factor(&query, &resolved, field_name, index_type)
}

pub(super) fn resolved_refine_factor(
    query: &HashMap<String, String>,
    table: &HashMap<String, String>,
    field_name: &str,
    index_type: &str,
) -> crate::Result<usize> {
    if let Some(value) = configured_refine_factor_from_options(query, field_name, index_type)
        .or_else(|| configured_refine_factor_from_options(table, field_name, index_type))
    {
        return parse_refine_factor(&value);
    }
    Ok(0)
}

pub(super) fn merge_vector_read_options(
    table: &HashMap<String, String>,
    query: &HashMap<String, String>,
    column: &str,
    kind: &str,
) -> HashMap<String, String> {
    let normalize = |source: &HashMap<String, String>| {
        let mut options = source.clone();
        for (native, suffixes) in [
            ("ivf.nprobe", &["nprobe", "ivf.nprobe"][..]),
            ("centroid.nprobe", &["centroid.nprobe"][..]),
            ("diskann.l_search", &["l_search", "diskann.l_search"][..]),
        ] {
            let value = indexed_type_prefixes(column, kind)
                .iter()
                .find_map(|prefix| {
                    suffixes
                        .iter()
                        .find_map(|suffix| options.get(&format!("{prefix}{suffix}")).cloned())
                });
            if let Some(value) = value {
                options.insert(native.into(), value);
            }
        }
        options
    };
    let mut options = normalize(table);
    options.extend(normalize(query));
    options
}

fn configured_refine_factor_from_options(
    options: &HashMap<String, String>,
    field_name: &str,
    index_type: &str,
) -> Option<String> {
    for prefix in indexed_type_prefixes(field_name, index_type) {
        for suffix in [
            "refine_factor",
            "refine-factor",
            "rerank_factor",
            "rerank-factor",
        ] {
            if let Some(value) = options.get(&(prefix.clone() + suffix)) {
                return Some(value.trim().to_string());
            }
        }
    }
    None
}

fn parse_refine_factor(value: &str) -> crate::Result<usize> {
    let factor = value
        .parse::<usize>()
        .map_err(|_| crate::Error::ConfigInvalid {
            message: format!("Invalid vector refine factor: {value}. Must be an integer."),
        })?;
    if factor == 0 {
        return Err(crate::Error::ConfigInvalid {
            message: format!("Vector refine factor must be positive, got: {value}"),
        });
    }
    Ok(factor)
}

/// A malformed PK configuration must not reject an unrelated DE query.
pub(super) fn targets_primary_key_column(table: &Table, column: &str) -> bool {
    let core = table.schema().core_options();
    !table.schema().primary_keys().is_empty()
        && !core.data_evolution_enabled()
        && core.vector_index_enabled()
        && core.vector_index_columns().iter().any(|c| c == column)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIOBuilder;

    #[test]
    fn shared_search_result_keeps_legacy_defaults_separate_from_query_metrics() {
        let table = HashMap::from([
            (
                "global-index.vector.index-columns".into(),
                "embedding".into(),
            ),
            (
                "fields.embedding.global-index.vector.index-type".into(),
                "ivf-flat".into(),
            ),
            ("ivf-flat.metric".into(), "l2".into()),
        ]);
        let plain =
            resolve_vector_search_options(&table, &HashMap::new(), "embedding", None, false)
                .unwrap();
        assert_eq!(plain.resolved.metric, "inner_product");
        assert!(!plain.query_options.contains_key("ivf-flat.metric"));
        // A query source can also carry a compatibility declaration. Only its
        // explicit metric, not its compatibility build default, constrains reads.
        let query =
            resolve_vector_search_options(&table, &table, "embedding", None, false).unwrap();
        assert_eq!(query.table_metric, "inner_product");
        assert_eq!(query.resolved.metric, "l2");
        assert_eq!(query.query_options["ivf-flat.metric"], "l2");
    }
    use crate::spec::{GlobalIndexMeta, IndexFileMeta};

    #[test]
    fn shared_read_options_keep_query_precedence_and_refinement() {
        let table = HashMap::from([
            (
                "fields.embedding.index-options".into(),
                r#"{"nprobe":8,"refine-factor":3}"#.into(),
            ),
            ("fields.embedding.nprobe".into(), "4".into()),
            ("ivf.nprobe".into(), "2".into()),
        ]);
        let read_options = |query: &HashMap<String, String>| {
            resolve_vector_search_options(&table, query, "embedding", Some("ivf-flat"), false)
                .unwrap()
                .resolved
                .options
        };
        assert_eq!(read_options(&HashMap::new())["ivf.nprobe"], "8");
        let query = HashMap::from([
            ("ivf.nprobe".into(), "1".into()),
            ("refine-factor".into(), "2".into()),
        ]);
        assert_eq!(read_options(&query)["ivf.nprobe"], "1");
        assert_eq!(
            configured_refine_factor(&HashMap::new(), &table, "embedding", "ivf-flat").unwrap(),
            3
        );
        assert_eq!(
            configured_refine_factor(&query, &table, "embedding", "ivf-flat").unwrap(),
            2
        );
        let query_json = HashMap::from([(
            "fields.embedding.index-options".into(),
            r#"{"nprobe":1,"refine-factor":2}"#.into(),
        )]);
        assert_eq!(read_options(&query_json)["ivf.nprobe"], "1");
        for defaults in [&table, &HashMap::new()] {
            assert_eq!(
                configured_refine_factor(&query_json, defaults, "embedding", "ivf-flat").unwrap(),
                2
            );
        }
    }

    fn entry(index_meta: Option<Vec<u8>>) -> IndexManifestEntry {
        IndexManifestEntry {
            version: 1,
            kind: crate::spec::FileKind::Add,
            partition: Vec::new(),
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: "ivf-flat".into(),
                file_name: "vectors.index".into(),
                file_size: 0,
                row_count: 3,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: Some(GlobalIndexMeta {
                    row_range_start: 0,
                    row_range_end: 2,
                    index_field_id: 1,
                    extra_field_ids: None,
                    index_meta,
                    source_meta: None,
                }),
            },
        }
    }

    #[tokio::test]
    async fn centroid_router_metric_uses_binary_descriptor() {
        use crate::table::centroid_index::{Descriptor, Role};

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        for (count, expected) in [(0, None), (1, Some(VectorSearchMetric::Cosine))] {
            let descriptor = Descriptor {
                role: Role::Router(count),
                batch: None,
                payload: Some(b"cosine"),
            };
            let mut entry = entry(Some(descriptor.encode().unwrap()));
            entry.index_file.file_size = 0;
            entry.index_file.row_count = count as i64;
            assert_eq!(
                read_persisted_vector_metric(&file_io, "memory:/metric-centroid", &entry)
                    .await
                    .unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn range_vector_metric_and_dimension_come_from_native_header() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/range-vector-metadata";
        let payload = crate::table::vector_search_test_utils::build_vindex_segment_bytes("l2");
        file_io
            .new_output(&format!("{table_path}/index/vectors.index"))
            .unwrap()
            .write(payload.into())
            .await
            .unwrap();
        // A valid file header must not hide malformed range metadata.
        for malformed in [r#"{"metric":"l2""#, "[]", r#" ["l2"]"#] {
            let entry = entry(Some(malformed.as_bytes().to_vec()));
            let error = read_persisted_vector_metric(&file_io, table_path, &entry)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("Invalid vector index metadata"));
        }
        for (index_meta, expected) in [
            (None, VectorSearchMetric::L2),
            (Some(b"{}".to_vec()), VectorSearchMetric::L2),
            (
                Some(br#"{"localNlist":"2"}"#.to_vec()),
                VectorSearchMetric::L2,
            ),
            (
                Some(br#"  {"metric":"IP"}"#.to_vec()),
                VectorSearchMetric::InnerProduct,
            ),
            (
                Some(br#"{"metric":"cosine","dimension":"3"}"#.to_vec()),
                VectorSearchMetric::Cosine,
            ),
        ] {
            let entry = entry(index_meta);
            assert_eq!(
                read_persisted_vector_metric(&file_io, table_path, &entry)
                    .await
                    .unwrap(),
                Some(expected)
            );
            assert_eq!(
                read_index_vector_metric(&file_io, table_path, &entry)
                    .await
                    .unwrap(),
                Some(MetricType::L2)
            );
            assert_eq!(
                read_index_vector_semantics(&file_io, table_path, &entry)
                    .await
                    .unwrap(),
                Some(IndexVectorSemantics {
                    index_type: IndexType::IvfFlat,
                    metric: MetricType::L2,
                    dimension: 2,
                    nlist: 1,
                    rq_bits: None,
                    pq_m: None,
                    total_vectors: 3,
                })
            );
        }
    }

    #[tokio::test]
    async fn retained_vector_header_propagates_access_errors_and_unsupported_versions() {
        #[derive(Debug)]
        struct FailingProvider(opendal::ErrorKind, bool);

        #[async_trait::async_trait]
        impl crate::io::FileIOProvider for FailingProvider {
            async fn create(&self, _path: &str) -> crate::Result<(opendal::Operator, String)> {
                let mut error = opendal::Error::new(self.0, "Injected storage error");
                if self.1 {
                    error = error.set_temporary();
                }
                Err(error.into())
            }
        }

        let path = "memory:/retained-vector-header/index";
        for (kind, temporary) in [
            (opendal::ErrorKind::PermissionDenied, false),
            (opendal::ErrorKind::NotFound, true),
            (opendal::ErrorKind::Unexpected, true),
        ] {
            let file_io = FileIOBuilder::new("memory")
                .with_provider(std::sync::Arc::new(FailingProvider(kind, temporary)))
                .build()
                .unwrap();
            let error = read_retained_vector_index_header(&file_io, path, 256)
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("Injected storage error"),
                "{error}"
            );
        }

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let mut payload = crate::table::vector_search_test_utils::build_vindex_segment_bytes("l2");
        payload[4..8].copy_from_slice(&(IVFFLAT_VERSION + 1).to_le_bytes());
        let size = payload.len() as u64;
        file_io
            .new_output(path)
            .unwrap()
            .write(payload.into())
            .await
            .unwrap();
        let error = read_retained_vector_index_header(&file_io, path, size)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Unsupported vector index version"),
            "{error}"
        );
    }

    #[cfg(all(feature = "storage-oss", feature = "storage-fs"))]
    #[tokio::test]
    async fn vector_header_reads_use_exact_ranges_and_cache_query_prefixes() {
        use axum::body::Body;
        use axum::http::{header, HeaderMap, Method, Response, StatusCode, Uri};
        use axum::Router;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let mut payload = crate::table::vector_search_test_utils::build_vindex_segment_bytes("l2");
        // The fixture needs an object larger than the requested header range.
        payload.resize(512, 0);
        let size = payload.len() as u64;
        let prefix = Bytes::from(payload).slice(..256);
        let stats = Arc::new(AtomicUsize::new(0));
        let reads = Arc::new(AtomicUsize::new(0));
        let server_stats = stats.clone();
        let server_reads = reads.clone();
        let app = Router::new().fallback(move |method: Method, uri: Uri, headers: HeaderMap| {
            let stats = server_stats.clone();
            let reads = server_reads.clone();
            let prefix = prefix.clone();
            async move {
                if method == Method::HEAD {
                    stats.fetch_add(1, Ordering::Relaxed);
                    return Response::builder()
                        .header(header::CONTENT_LENGTH, size)
                        .body(Body::empty())
                        .unwrap();
                }
                assert_eq!(method, Method::GET);
                assert_eq!(headers[header::RANGE], "bytes=0-255");
                reads.fetch_add(1, Ordering::Relaxed);
                let content_range = if uri.path().ends_with("/full.index") {
                    format!("bytes 0-255/{size}")
                } else {
                    "bytes 0-255/*".into()
                };
                Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, content_range)
                    .header(header::CONTENT_LENGTH, prefix.len())
                    .body(Body::from(prefix))
                    .unwrap()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut config = opendal_service_oss::OssConfig::default();
        config.endpoint = Some(format!("http://{address}"));
        config.bucket = "bucket".into();
        config.addressing_style = Some("path".into());
        config.skip_signature = true;
        let transport = opendal::HttpTransporter::new(
            opendal_http_transport_reqwest::ReqwestTransport::default(),
        );
        let operator = opendal::Operator::from_config(config)
            .unwrap()
            .with_context(opendal::OperationContext::new().with_http_transport(transport));
        let io = FileIOBuilder::new("file")
            .with_fs_operator(operator)
            .with_prop("local-cache.enabled", "true")
            .with_prop("local-cache.whitelist", "file-index")
            .build()
            .unwrap();
        for (path, expected_stats) in [("/full.index", 0), ("/partial.index", 1)] {
            let header = read_retained_vector_index_header(&io, path, size)
                .await
                .unwrap();
            assert_eq!(header.unwrap().index_type, IndexType::IvfFlat, "{path}");
            assert_eq!(stats.load(Ordering::Relaxed), expected_stats, "{path}");
        }
        assert_eq!(reads.load(Ordering::Relaxed), 2);

        let mut query_entry = entry(Some(b"{}".to_vec()));
        query_entry.index_file.file_name = "full.index".into();
        query_entry.index_file.file_size = size as i64;
        for _ in 0..2 {
            assert_eq!(
                read_index_vector_metric(&io, "/table", &query_entry)
                    .await
                    .unwrap(),
                Some(MetricType::L2)
            );
            assert_eq!(reads.load(Ordering::Relaxed), 3);
        }
        assert_eq!(stats.load(Ordering::Relaxed), 1);
        server.abort();
    }

    #[cfg(all(
        feature = "storage-memory",
        any(feature = "storage-oss", feature = "storage-s3")
    ))]
    #[tokio::test]
    async fn retained_vector_header_confirms_missing_after_storage_retries() {
        #[derive(Debug)]
        struct RetriedMemory(opendal::Operator);

        #[async_trait::async_trait]
        impl crate::io::FileIOProvider for RetriedMemory {
            async fn create(&self, path: &str) -> crate::Result<(opendal::Operator, String)> {
                Ok((
                    self.0.clone(),
                    path.strip_prefix("memory:/").unwrap().into(),
                ))
            }
        }

        let operator = opendal::Operator::new(opendal::services::Memory::default())
            .unwrap()
            .layer(opendal_layer_retry::RetryLayer::default());
        let missing = operator.stat("missing.index").await.unwrap_err();
        assert!(missing.is_persistent());
        assert_eq!(missing.kind(), opendal::ErrorKind::NotFound);
        let file_io = FileIOBuilder::new("memory")
            .with_provider(std::sync::Arc::new(RetriedMemory(operator)))
            .build()
            .unwrap();
        let path = "memory:/missing.index";
        assert!(read_retained_vector_index_header(&file_io, path, 256)
            .await
            .unwrap()
            .is_none());
        assert!(read_vector_index_header(&file_io, path, 256).await.is_err());
    }

    #[test]
    fn ivf_sq_header_rejects_incomplete_or_unsupported_metadata() {
        let mut header = vec![0; IVF_SQ_HEADER_SIZE];
        for (offset, value) in [
            (0, IVF_SQ_MAGIC),
            (4, IVF_SQ_VERSION),
            (8, 128),
            (12, 1),
            (28, IVF_SQ_BITS),
            (32, 0b11),
        ] {
            header[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
        }
        let minimum_size = 2640;
        assert_eq!(
            parse_vector_index_header(Bytes::from(header.clone()), minimum_size)
                .unwrap()
                .nlist,
            1
        );
        assert_eq!(
            parse_vector_index_header(Bytes::from(header.clone()), minimum_size - 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof,
        );
        header[32] = 0;
        assert_eq!(
            parse_vector_index_header(Bytes::from(header), minimum_size)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData,
        );
    }
}
