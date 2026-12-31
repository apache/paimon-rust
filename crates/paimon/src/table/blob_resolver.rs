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

use crate::arrow::format::blob::DEFAULT_BLOB_READ_PARALLELISM;
use crate::io::uri_reader::{sanitize_blob_uri, UriInput};
use crate::io::{FileIO, FileRead};
use crate::spec::BlobDescriptor;
use crate::{Error, Result};
use arrow_array::builder::LargeBinaryBuilder;
use arrow_array::{Array, LargeBinaryArray};
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use std::collections::HashMap;
use std::io::SeekFrom;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) mod batch;

const BLOB_RANGE_MERGE_GAP: u64 = 64 * 1024;
const BLOB_RANGE_MERGE_MAX_SPAN: u64 = 8 * 1024 * 1024;
const BLOB_RANGE_MERGE_MAX_AMPLIFICATION: u64 = 2;
pub(crate) const BLOB_DESCRIPTOR_READ_CONCURRENCY: usize = DEFAULT_BLOB_READ_PARALLELISM;
const BLOB_DESCRIPTOR_READ_BYTE_UNIT: u64 = 1024 * 1024;
const BLOB_DESCRIPTOR_READ_MAX_IN_FLIGHT_BYTES: u64 = 64 * 1024 * 1024;

/// Reads serialized [`BlobDescriptor`] values without requiring a table.
#[derive(Clone, Debug)]
pub struct BlobReader {
    storage_options: HashMap<String, String>,
    file_io: Option<FileIO>,
    limiter: BlobReadLimiter,
}

/// A signed object GET and its descriptor-relative range metadata.
/// Treat the URL as a secret. Range is not an object authorization boundary.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct PresignedBlobRequest {
    pub url: String,
    pub method: String,
    pub headers: HashMap<String, String>,
    /// Start of the blob in the underlying object.
    pub offset: u64,
    /// Total length of the blob.
    pub length: u64,
}

impl Default for BlobReader {
    fn default() -> Self {
        Self::new(HashMap::new())
    }
}

impl BlobReader {
    pub fn new(storage_options: HashMap<String, String>) -> Self {
        Self {
            storage_options,
            file_io: None,
            limiter: BlobReadLimiter::new(),
        }
    }

    /// Create a reader that reuses an existing FileIO.
    pub fn from_file_io(file_io: FileIO) -> Self {
        Self {
            storage_options: HashMap::new(),
            file_io: Some(file_io),
            limiter: BlobReadLimiter::new(),
        }
    }

    /// Set the maximum number of concurrent requests without changing the byte budget.
    pub fn with_parallelism(mut self, parallelism: usize) -> Result<Self> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&parallelism) {
            return Err(Error::DataInvalid {
                message: format!("Invalid BLOB read parallelism: {parallelism}"),
                source: None,
            });
        }
        self.limiter.requests = Arc::new(Semaphore::new(parallelism));
        self.limiter.parallelism = parallelism;
        Ok(self)
    }

    fn file_io_for(&self, uri: &str) -> Result<FileIO> {
        match &self.file_io {
            Some(io) => Ok(io.clone()),
            None => FileIO::from_path(uri)?
                .with_props(self.storage_options.iter())
                .build(),
        }
    }

    /// Open one descriptor for incremental reads.
    pub fn open_blob(&self, bytes: &[u8]) -> Result<BlobStream> {
        let descriptor = BlobDescriptor::deserialize_payload(bytes)
            .map_err(|error| blob_error_with_context(error, &[0], None))?;
        self.open_descriptor(&descriptor)
    }

    /// Open a descriptor already decoded by a caller selecting its FileIO.
    pub fn open_descriptor(&self, descriptor: &BlobDescriptor) -> Result<BlobStream> {
        let range = descriptor
            .range_spec()
            .map_err(|error| blob_error_with_context(error, &[0], Some(descriptor.uri())))?;
        let file_io = self
            .file_io_for(descriptor.uri())
            .map_err(|error| blob_error_with_context(error, &[0], Some(descriptor.uri())))?;

        Ok(BlobStream {
            file_io,
            uri: descriptor.uri().to_string(),
            offset: range.offset(),
            length: range.length(),
            file_size: None,
            position: 0,
            reader: None,
            limiter: self.limiter.clone(),
        })
    }

    /// Sign a nonempty, end-exclusive range relative to a blob, without reading its payload.
    /// The expiry must be between 1 second and 7 days, inclusive.
    /// Consumers must send the returned headers unchanged. This is not a standalone video URL.
    pub async fn presign_blob(
        &self,
        bytes: &[u8],
        range: std::ops::Range<u64>,
        expires: std::time::Duration,
    ) -> Result<PresignedBlobRequest> {
        crate::io::validate_presign_read(&range, expires)?;
        let stream = self.open_blob(bytes)?;
        stream.presign(range, expires).await.map_err(|err| {
            // Keep the I/O error code for bindings, without OpenDAL's request context.
            if let Error::IoUnexpected { source, .. } = err {
                return Error::IoUnexpected {
                    message: format!(
                        "BlobDescriptor input indices [0], URI '{}'",
                        sanitize_blob_uri(&stream.uri)
                    ),
                    source: Box::new(opendal::Error::new(source.kind(), "storage I/O failed")),
                };
            }
            blob_error_with_context(err, &[0], Some(&stream.uri))
        })
    }

    /// Read a descriptor batch in input order.
    pub async fn read_blobs(&self, descriptors: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
        let stream = batch::read_ranges(self.clone(), descriptors, batch::ReadMode::Collect)?;
        batch::collect(stream, descriptors.len()).await
    }
}

/// Incremental reader for one serialized [`BlobDescriptor`].
pub struct BlobStream {
    file_io: FileIO,
    uri: String,
    offset: u64,
    length: Option<u64>,
    // Only whole-file streams know the physical size. A descriptor may end
    // in the middle of a shared block and must never truncate that block.
    file_size: Option<u64>,
    position: u64,
    reader: Option<Arc<dyn FileRead>>,
    limiter: BlobReadLimiter,
}

impl std::fmt::Debug for BlobStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlobStream")
            .field("position", &self.position)
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}

impl BlobStream {
    /// Open an entire file using the status obtained at open time, with no
    /// descriptor encoding or additional metadata request on first read.
    pub fn from_file(file_io: FileIO, status: crate::io::FileStatus) -> Self {
        Self {
            file_io,
            uri: status.path,
            offset: 0,
            length: Some(status.size),
            file_size: Some(status.size),
            position: 0,
            reader: None,
            limiter: BlobReadLimiter::new(),
        }
    }

    /// Current position relative to the descriptor start.
    pub fn position(&self) -> u64 {
        self.position
    }

    async fn presign(
        &self,
        range: std::ops::Range<u64>,
        expires: std::time::Duration,
    ) -> Result<PresignedBlobRequest> {
        let check_length = |length: u64| {
            if range.end > length {
                return Err(Error::DataInvalid {
                    message: "Requested range is outside the blob".into(),
                    source: None,
                });
            }
            Ok(length)
        };
        let length = self.length.map(check_length).transpose()?;
        let start = self
            .offset
            .checked_add(range.start)
            .ok_or_else(|| Error::DataInvalid {
                message: "Blob range overflow".into(),
                source: None,
            })?;
        let end = self
            .offset
            .checked_add(range.end)
            .ok_or_else(|| Error::DataInvalid {
                message: "Blob range overflow".into(),
                source: None,
            })?;
        let target = self.file_io.presign_target(&self.uri).await?;
        let length = match length {
            Some(length) => length,
            None => {
                let _permit = self.limiter.acquire_request(&self.uri, "metadata").await?;
                check_length(target.size().await?.saturating_sub(self.offset))?
            }
        };
        let request = target.sign(start..end, expires).await?;
        Ok(PresignedBlobRequest {
            url: request.uri().to_string(),
            method: request.method().to_string(),
            headers: presigned_headers(request.header())?,
            offset: self.offset,
            length,
        })
    }

    /// Read at most `max_bytes`, returning an empty buffer at end of stream.
    pub async fn read(&mut self, max_bytes: usize) -> Result<Vec<u8>> {
        self.read_inner(max_bytes)
            .await
            .map_err(|error| blob_error_with_context(error, &[0], Some(&self.uri)))
    }

    /// Seek within the descriptor range.
    pub async fn seek(&mut self, from: SeekFrom) -> Result<u64> {
        self.seek_inner(from)
            .await
            .map_err(|error| blob_error_with_context(error, &[0], Some(&self.uri)))
    }

    async fn seek_inner(&mut self, from: SeekFrom) -> Result<u64> {
        let position = match from {
            SeekFrom::Start(position) => i128::from(position),
            SeekFrom::Current(offset) => i128::from(self.position) + i128::from(offset),
            SeekFrom::End(offset) => i128::from(self.length().await?) + i128::from(offset),
        };
        let position = u64::try_from(position).map_err(|_| crate::Error::DataInvalid {
            message: "invalid BlobDescriptor stream seek".to_string(),
            source: None,
        })?;
        if position != self.position {
            self.reader = None;
            self.position = position;
        }
        Ok(position)
    }

    async fn length(&mut self) -> Result<u64> {
        if let Some(length) = self.length {
            return Ok(length);
        }
        let input = UriInput::new(&self.file_io, &self.uri)?;
        let _permit = self.limiter.acquire_request(&self.uri, "metadata").await?;
        let length = input.size().await?.saturating_sub(self.offset);
        self.length = Some(length);
        Ok(length)
    }

    async fn read_inner(&mut self, max_bytes: usize) -> Result<Vec<u8>> {
        if max_bytes == 0 {
            return Ok(Vec::new());
        }

        let remaining = self.length().await?.saturating_sub(self.position);
        if remaining == 0 {
            return Ok(Vec::new());
        }

        let length = remaining.min(u64::try_from(max_bytes).unwrap_or(u64::MAX));
        let start =
            self.offset
                .checked_add(self.position)
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: "BlobDescriptor stream position overflows u64".to_string(),
                    source: None,
                })?;
        let end = start
            .checked_add(length)
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "BlobDescriptor stream range overflows u64".to_string(),
                source: None,
            })?;
        let _permits = self.limiter.acquire_read(length, &self.uri).await?;
        // HTTP offsets address decoded bytes. Keep the response across consecutive
        // reads so a decoder does not download the same prefix for every chunk.
        let reader: Arc<dyn FileRead> = match (self.reader.take(), self.file_size) {
            (Some(reader), _) => reader,
            (None, Some(size)) => Arc::new(
                self.file_io
                    .new_input(&self.uri)?
                    .reader_with_size(size)
                    .await?,
            ),
            (None, None) => {
                UriInput::new(&self.file_io, &self.uri)?
                    .reader_for_range(start..start + remaining)
                    .await?
            }
        };
        let bytes = reader.read(start..end).await?;
        if bytes.len() as u64 != length {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "short read for range {start}..{end}, expected={length} bytes, actual={} bytes",
                    bytes.len()
                ),
                source: None,
            });
        }
        if length < remaining {
            self.reader = Some(reader);
        }
        self.position += length;
        Ok(bytes.to_vec())
    }
}

fn presigned_headers(headers: &http::HeaderMap) -> Result<HashMap<String, String>> {
    let mut result = HashMap::with_capacity(headers.len());
    for (name, value) in headers {
        // Dropping a required header would invalidate the signed request.
        if value.is_sensitive()
            || name
                .as_str()
                .starts_with("x-amz-server-side-encryption-customer-")
        {
            return Err(Error::IoUnsupported {
                message: "Cannot share a presigned Blob request requiring sensitive headers".into(),
            });
        }
        let value = value.to_str().map_err(|_| Error::DataInvalid {
            message: "Non-text presigned request header".into(),
            source: None,
        })?;
        if result.insert(name.to_string(), value.to_owned()).is_some() {
            return Err(Error::DataInvalid {
                message: "Duplicate presigned request header".into(),
                source: None,
            });
        }
    }
    Ok(result)
}

fn blob_error_with_context(
    error: crate::Error,
    indices: &[usize],
    uri: Option<&str>,
) -> crate::Error {
    let location = match uri {
        Some(uri) => format!(
            "input indices {indices:?}, URI '{}'",
            sanitize_blob_uri(uri)
        ),
        None => format!("input indices {indices:?}, URI unavailable"),
    };
    let sanitize = |message: String| match uri {
        Some(uri) => message.replace(uri, &sanitize_blob_uri(uri)),
        None => message,
    };
    match error {
        crate::Error::Unsupported { message } => crate::Error::Unsupported {
            message: format!("BlobDescriptor {location}: {}", sanitize(message)),
        },
        crate::Error::IoUnsupported { message } => crate::Error::IoUnsupported {
            message: format!("BlobDescriptor {location}: {}", sanitize(message)),
        },
        crate::Error::ConfigInvalid { .. } => crate::Error::ConfigInvalid {
            message: format!("BlobDescriptor {location}: invalid storage URI or options"),
        },
        crate::Error::DataInvalid { message, .. } => crate::Error::DataInvalid {
            message: format!("BlobDescriptor {location}: {}", sanitize(message)),
            source: None,
        },
        crate::Error::IoUnexpected { source, .. }
            if source.kind() == opendal::ErrorKind::NotFound =>
        {
            crate::Error::UnexpectedError {
                message: format!("BlobDescriptor {location}: object not found"),
                source: None,
            }
        }
        crate::Error::IoUnexpected { .. } => crate::Error::UnexpectedError {
            message: format!("BlobDescriptor {location}: storage I/O failed"),
            source: None,
        },
        crate::Error::UnexpectedError { message, .. } => crate::Error::UnexpectedError {
            message: format!("BlobDescriptor {location}: {}", sanitize(message)),
            source: None,
        },
        _ => crate::Error::UnexpectedError {
            message: format!("BlobDescriptor {location}: operation failed"),
            source: None,
        },
    }
}

/// Shared admission control for BLOB indexes, descriptor metadata and range reads.
///
/// The byte semaphore budgets active range I/O only. A single range larger than
/// the budget consumes every byte permit and runs alone, but can still allocate
/// more than the configured budget because the complete value is required.
#[derive(Clone, Debug)]
pub(crate) struct BlobReadLimiter {
    requests: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    byte_unit: u64,
    max_byte_permits: u32,
    parallelism: usize,
}

impl BlobReadLimiter {
    pub(crate) fn new() -> Self {
        Self::with_limits(
            BLOB_DESCRIPTOR_READ_CONCURRENCY,
            BLOB_DESCRIPTOR_READ_MAX_IN_FLIGHT_BYTES,
            BLOB_DESCRIPTOR_READ_BYTE_UNIT,
        )
    }

    pub(crate) fn with_parallelism(parallelism: usize) -> Self {
        Self::with_limits(
            parallelism,
            BLOB_DESCRIPTOR_READ_MAX_IN_FLIGHT_BYTES,
            BLOB_DESCRIPTOR_READ_BYTE_UNIT,
        )
    }

    /// Bound requests across workers while preserving each worker's fanout.
    pub(super) fn for_workers(request_limit: usize, per_worker: usize) -> Self {
        Self {
            parallelism: per_worker,
            ..Self::with_parallelism(request_limit)
        }
    }

    pub(crate) fn parallelism(&self) -> usize {
        self.parallelism
    }

    fn with_limits(request_limit: usize, byte_budget: u64, byte_unit: u64) -> Self {
        assert!(request_limit > 0);
        assert!(byte_budget > 0);
        assert!(byte_unit > 0);
        let max_byte_permits = byte_budget.div_ceil(byte_unit);
        assert!(max_byte_permits <= u32::MAX as u64);
        Self {
            requests: Arc::new(Semaphore::new(request_limit)),
            bytes: Arc::new(Semaphore::new(max_byte_permits as usize)),
            byte_unit,
            max_byte_permits: max_byte_permits as u32,
            parallelism: request_limit,
        }
    }

    async fn acquire_read(
        &self,
        length: u64,
        uri: &str,
    ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
        let request_permit = self.acquire_request(uri, "range read").await?;
        let byte_permits = length
            .div_ceil(self.byte_unit)
            .max(1)
            .min(self.max_byte_permits as u64) as u32;
        let byte_permit = self
            .bytes
            .clone()
            .acquire_many_owned(byte_permits)
            .await
            .map_err(|e| crate::Error::UnexpectedError {
                message: format!(
                    "Failed to acquire BlobDescriptor byte permits for URI '{}': {e}",
                    sanitize_blob_uri(uri)
                ),
                source: Some(Box::new(e)),
            })?;
        Ok((request_permit, byte_permit))
    }

    pub(super) async fn acquire_request(
        &self,
        uri: &str,
        operation: &str,
    ) -> Result<OwnedSemaphorePermit> {
        self.requests
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| crate::Error::UnexpectedError {
                message: format!(
                    "Failed to acquire BlobDescriptor {operation} permit for URI '{}': {e}",
                    sanitize_blob_uri(uri)
                ),
                source: Some(Box::new(e)),
            })
    }
}

/// Resolve a schema-declared descriptor column, including version 1 descriptors
/// which have no magic number and cannot be detected in arbitrary payload bytes.
pub(crate) async fn resolve_descriptor_column(
    col: &LargeBinaryArray,
    file_io: &FileIO,
    limiter: BlobReadLimiter,
) -> Result<LargeBinaryArray> {
    resolve_blob_column(col, file_io, limiter, None).await
}

/// A deferred Data Evolution scalar still belongs to a framed .blob file.
/// Preserve the normal format checks while batching only selected ranges.
pub(super) async fn resolve_blob_column(
    col: &LargeBinaryArray,
    file_io: &FileIO,
    limiter: BlobReadLimiter,
    managed_crc: Option<bool>,
) -> Result<LargeBinaryArray> {
    use crate::arrow::format::blob::{decode_blob_entry, managed_entry_range};
    if col.null_count() == col.len() {
        return Ok(col.clone());
    }

    let mut cells = vec![None; col.len()];
    let mut requests_by_uri: HashMap<String, Vec<BlobReadRequestSpec>> = HashMap::new();
    for (row, value) in col.iter().enumerate() {
        let Some(value) = value else { continue };
        let desc = BlobDescriptor::deserialize(value)?;
        let (offset, length) = if managed_crc.is_some() {
            let range = managed_entry_range(&desc)?;
            (range.start, Some(range.end - range.start))
        } else {
            let range = desc.range_spec()?;
            (range.offset(), range.length())
        };
        requests_by_uri
            .entry(desc.uri().to_string())
            .or_default()
            .push(BlobReadRequestSpec {
                row,
                offset,
                length,
            });
    }

    let mut read_groups = Vec::with_capacity(requests_by_uri.len());
    for (uri, requests) in requests_by_uri {
        let (group, empty_rows) =
            BlobReadGroup::plan(file_io, &uri, requests, &limiter, u64::MAX).await?;
        for row in empty_rows {
            cells[row] = Some(Bytes::new());
        }
        read_groups.extend(group);
    }

    let mut value_capacity = 0usize;
    for resolved in read_blob_groups(read_groups, limiter).await? {
        let data = if let Some(verify_crc) = managed_crc {
            let range = resolved.offset..resolved.offset + resolved.data.len() as u64;
            decode_blob_entry(resolved.data, range, verify_crc)?
        } else {
            resolved.data
        };
        value_capacity = value_capacity.saturating_add(data.len());
        cells[resolved.row] = Some(data);
    }

    let mut builder = LargeBinaryBuilder::with_capacity(col.len(), value_capacity);
    for cell in cells {
        builder.append_option(cell);
    }
    Ok(builder.finish())
}

#[derive(Debug)]
struct BlobReadRequestSpec {
    row: usize,
    offset: u64,
    length: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BlobReadRequest {
    row: usize,
    offset: u64,
    length: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct MergedBlobRead {
    start: u64,
    end: u64,
    requests: Vec<BlobReadRequest>,
    selected_bytes: u64,
}

struct ResolvedBlobRead {
    row: usize,
    offset: u64,
    data: Bytes,
}

struct BlobReadGroup {
    uri: String,
    reader: Arc<dyn FileRead>,
    reads: Vec<MergedBlobRead>,
}

impl BlobReadGroup {
    async fn plan(
        file_io: &FileIO,
        uri: &str,
        requests: Vec<BlobReadRequestSpec>,
        limiter: &BlobReadLimiter,
        output_limit: u64,
    ) -> Result<(Option<Self>, Vec<usize>)> {
        let input = UriInput::new(file_io, uri)?;
        let file_size = if requests.iter().any(|request| request.length.is_none()) {
            let _metadata_permit = limiter.acquire_request(uri, "metadata").await?;
            input
                .size()
                .await
                .map_err(|e| crate::Error::UnexpectedError {
                    message: format!(
                        "Failed to read metadata for BlobDescriptor URI '{}': {e}",
                        sanitize_blob_uri(uri)
                    ),
                    source: Some(Box::new(e)),
                })?
        } else {
            0
        };
        let mut bounded_requests = Vec::with_capacity(requests.len());
        let mut empty_rows = Vec::new();
        for request in requests {
            let length = request
                .length
                .unwrap_or_else(|| file_size.saturating_sub(request.offset));
            request
                .offset
                .checked_add(length)
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: format!(
                        "BlobDescriptor range overflows u64: offset={}, length={length}",
                        request.offset
                    ),
                    source: None,
                })?;
            if length == 0 {
                empty_rows.push(request.row);
                continue;
            }
            bounded_requests.push(BlobReadRequest {
                row: request.row,
                offset: request.offset,
                length,
            });
        }

        if bounded_requests.is_empty() {
            return Ok((None, empty_rows));
        }

        let group = Self {
            uri: uri.to_string(),
            reader: input.reader().await?,
            reads: merge_with_output_limit(bounded_requests, output_limit),
        };
        Ok((Some(group), empty_rows))
    }

    async fn read(self, limiter: BlobReadLimiter) -> Result<Vec<ResolvedBlobRead>> {
        read_merged_blob_ranges(&self.uri, self.reader, self.reads, limiter).await
    }
}

async fn read_blob_groups(
    groups: Vec<BlobReadGroup>,
    limiter: BlobReadLimiter,
) -> Result<Vec<ResolvedBlobRead>> {
    let blob_parallelism = limiter.parallelism();
    let grouped_results: Vec<Vec<ResolvedBlobRead>> = stream::iter(groups)
        .map(|group| group.read(limiter.clone()))
        .buffer_unordered(blob_parallelism)
        .try_collect()
        .await?;
    Ok(grouped_results.into_iter().flatten().collect())
}

async fn read_span(
    uri: &str,
    reader: &Arc<dyn FileRead>,
    merged: &MergedBlobRead,
    limiter: &BlobReadLimiter,
) -> Result<Bytes> {
    let expected_len = merged.end - merged.start;
    let _permits = limiter.acquire_read(expected_len, uri).await?;
    let data =
        reader
            .read(merged.start..merged.end)
            .await
            .map_err(|e| crate::Error::UnexpectedError {
                message: format!(
                    "Failed to read BlobDescriptor URI '{uri}' range {}..{}: {e}",
                    merged.start, merged.end
                ),
                source: Some(Box::new(e)),
            })?;
    let actual_len = data.len() as u64;
    if actual_len != expected_len {
        return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Failed to read BlobDescriptor URI '{uri}': short read for range {}..{}, expected={expected_len} bytes, actual={actual_len} bytes",
                            merged.start, merged.end
                        ),
                        source: None,
                    });
    }
    Ok(data)
}

/// A physical read and the requested slices, indexed by their original position.
#[cfg(feature = "internal-api")]
pub struct BlobReadSpan {
    pub data: Bytes,
    pub slices: Vec<(usize, std::ops::Range<usize>)>,
    pub selected_bytes: u64,
}

/// Reuse the descriptor planner and request budget without serializing raw ranges.
#[cfg(feature = "internal-api")]
pub async fn read_range_views(
    reader: BlobReader,
    ranges: Vec<BlobDescriptor>,
) -> Result<Vec<BlobReadSpan>> {
    let mut requests = HashMap::<String, Vec<_>>::new();
    for (row, desc) in ranges.into_iter().enumerate() {
        let range = desc.range_spec()?;
        requests
            .entry(desc.uri().to_owned())
            .or_default()
            .push(BlobReadRequestSpec {
                row,
                offset: range.offset(),
                length: range.length(),
            });
    }
    let limiter = &reader.limiter;
    let mut spans = Vec::new();
    for (uri, requests) in requests {
        let io = reader.file_io_for(&uri)?;
        let (group, _) = BlobReadGroup::plan(&io, &uri, requests, limiter, u64::MAX).await?;
        if let Some(group) = group {
            let uri = sanitize_blob_uri(&group.uri);
            for merged in group.reads {
                let source = group.reader.clone();
                let uri = uri.clone();
                spans.push(async move {
                    let data = read_span(&uri, &source, &merged, limiter).await?;
                    // read_span checked the whole span fits in memory and every member
                    // was bounded by the planner before merging.
                    let slices = merged
                        .requests
                        .into_iter()
                        .map(|req| {
                            let start = (req.offset - merged.start) as usize;
                            (req.row, start..start + req.length as usize)
                        })
                        .collect();
                    Ok(BlobReadSpan {
                        data,
                        slices,
                        selected_bytes: merged.selected_bytes,
                    })
                });
            }
        }
    }
    stream::iter(spans)
        .buffer_unordered(limiter.parallelism())
        .try_collect()
        .await
}

async fn read_merged_blob_ranges(
    uri: &str,
    reader: Arc<dyn FileRead>,
    reads: Vec<MergedBlobRead>,
    limiter: BlobReadLimiter,
) -> Result<Vec<ResolvedBlobRead>> {
    let blob_parallelism = limiter.parallelism();
    stream::iter(reads)
        .map(|merged| {
            let uri = sanitize_blob_uri(uri);
            let reader = reader.clone();
            let limiter = limiter.clone();
            async move {
                let copy_values = merged.end - merged.start > merged.selected_bytes;
                let data = read_span(&uri, &reader, &merged, &limiter).await?;
                merged
                    .requests
                    .into_iter()
                    .map(|request| {
                        let start = usize::try_from(request.offset - merged.start).map_err(|e| {
                            crate::Error::DataInvalid {
                                message: format!(
                                    "BlobDescriptor slice offset exceeds usize: offset={}, merged_start={}",
                                    request.offset, merged.start
                                ),
                                source: Some(Box::new(e)),
                            }
                        })?;
                        let length = usize::try_from(request.length).map_err(|e| {
                            crate::Error::DataInvalid {
                                message: format!(
                                    "BlobDescriptor slice length exceeds usize: {}",
                                    request.length
                                ),
                                source: Some(Box::new(e)),
                            }
                        })?;
                        let end = start
                            .checked_add(length)
                            .filter(|end| *end <= data.len())
                            .ok_or_else(|| crate::Error::DataInvalid {
                                message: format!(
                                    "BlobDescriptor slice exceeds read data: start={start}, length={length}, actual={}",
                                    data.len()
                                ),
                                source: None,
                            })?;
                        let value = if copy_values {
                            Bytes::copy_from_slice(&data[start..end])
                        } else {
                            data.slice(start..end)
                        };
                        Ok(ResolvedBlobRead {
                            row: request.row,
                            offset: request.offset,
                            data: value,
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            }
        })
        .buffer_unordered(blob_parallelism)
        .try_collect()
        .await
        .map(|results: Vec<Vec<ResolvedBlobRead>>| results.into_iter().flatten().collect())
}

#[cfg(test)]
fn merge_blob_read_requests(requests: Vec<BlobReadRequest>) -> Vec<MergedBlobRead> {
    merge_with_output_limit(requests, u64::MAX)
}

fn merge_with_output_limit(mut requests: Vec<BlobReadRequest>, limit: u64) -> Vec<MergedBlobRead> {
    if requests.is_empty() {
        return Vec::new();
    }

    requests.sort_by_key(|request| (request.offset, request.length, request.row));
    let mut merged = Vec::new();
    // Duplicates share physical bytes but each produces its own payload.
    let mut output_bytes = requests[0].length;
    let mut current = MergedBlobRead {
        start: requests[0].offset,
        end: requests[0].offset + requests[0].length,
        selected_bytes: requests[0].length,
        requests: vec![requests[0].clone()],
    };

    for request in requests.into_iter().skip(1) {
        let request_end = request.offset + request.length;
        let added_selected_bytes = request_end.saturating_sub(request.offset.max(current.end));
        let selected_bytes = current.selected_bytes.saturating_add(added_selected_bytes);
        let close_enough = current
            .end
            .checked_add(BLOB_RANGE_MERGE_GAP)
            .is_some_and(|merge_limit| request.offset <= merge_limit);
        let merged_end = current.end.max(request_end);
        let merged_span = merged_end - current.start;
        let amplification_bounded =
            merged_span <= selected_bytes.saturating_mul(BLOB_RANGE_MERGE_MAX_AMPLIFICATION);
        if close_enough
            && merged_span <= BLOB_RANGE_MERGE_MAX_SPAN
            && amplification_bounded
            && request.length <= limit.saturating_sub(output_bytes)
        {
            output_bytes += request.length;
            current.end = merged_end;
            current.selected_bytes = selected_bytes;
            current.requests.push(request);
        } else {
            merged.push(current);
            output_bytes = request.length;
            current = MergedBlobRead {
                start: request.offset,
                end: request_end,
                selected_bytes: request.length,
                requests: vec![request],
            };
        }
    }
    merged.push(current);
    merged
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presign_rejects_sensitive_headers_without_exposing_values() {
        for (name, sensitive) in [
            ("X-Amz-Server-Side-Encryption-Customer-Key", false),
            ("x-private", true),
        ] {
            let mut headers = http::HeaderMap::new();
            let mut value = http::HeaderValue::from_static("synthetic-secret");
            value.set_sensitive(sensitive);
            headers.insert(name, value);
            let Err(Error::IoUnsupported { message }) = presigned_headers(&headers) else {
                panic!("sensitive headers must prevent presigning");
            };
            assert!(!message.contains("synthetic-secret"));
        }
    }

    #[test]
    fn presign_rejects_duplicate_headers() {
        let mut headers = http::HeaderMap::new();
        headers.append("x-test", http::HeaderValue::from_static("one"));
        headers.append("x-test", http::HeaderValue::from_static("two"));
        assert!(matches!(
            presigned_headers(&headers),
            Err(Error::DataInvalid { .. })
        ));
    }

    #[cfg(feature = "storage-oss")]
    #[derive(Debug)]
    struct PresignProvider(opendal::Operator, &'static str);

    #[cfg(feature = "storage-oss")]
    #[async_trait::async_trait]
    impl crate::io::FileIOProvider for PresignProvider {
        async fn create(&self, _: &str) -> Result<(opendal::Operator, String)> {
            Ok((self.0.clone(), self.1.into()))
        }
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn presign_rejects_anonymous_oss_provider() {
        let op = opendal::Operator::new(
            opendal_service_oss::Oss::default()
                .bucket("bucket")
                .endpoint("http://127.0.0.1:1")
                .skip_signature(),
        )
        .unwrap();
        let io = crate::io::FileIOBuilder::new("memory")
            .build()
            .unwrap()
            .with_provider(Arc::new(PresignProvider(op, "payload")));
        let reader = BlobReader::from_file_io(io);
        let descriptor = BlobDescriptor::new("oss://bucket/payload".into(), 0, 1).serialize();
        for seconds in [60, 120] {
            assert!(matches!(
                reader
                    .presign_blob(&descriptor, 0..1, std::time::Duration::from_secs(seconds))
                    .await,
                Err(Error::IoUnsupported { .. })
            ));
        }
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn presign_rejects_dot_segments_in_provider_paths() {
        // OpenDAL 0.60 removes "." from roots during construction. FileIO
        // can still reject ".." in a root and either segment in a relative key.
        for (root, key) in [
            ("a/../b", "payload"),
            ("a/b", "./payload"),
            ("a/b", "c/../payload"),
        ] {
            let op = opendal::Operator::new(
                opendal_service_oss::Oss::default()
                    .bucket("bucket")
                    .endpoint("http://127.0.0.1:1")
                    .access_key_id("test-key")
                    .access_key_secret("test-secret")
                    .root(root),
            )
            .unwrap();
            let io = crate::io::FileIOBuilder::new("memory")
                .build()
                .unwrap()
                .with_provider(Arc::new(PresignProvider(op, key)));
            let reader = BlobReader::from_file_io(io);
            for length in [1, -1] {
                let descriptor =
                    BlobDescriptor::new("oss://bucket/payload".into(), 0, length).serialize();
                assert!(matches!(
                    reader
                        .presign_blob(&descriptor, 0..1, std::time::Duration::from_secs(60))
                        .await,
                    Err(Error::ConfigInvalid { .. })
                ));
            }
        }
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn presign_unknown_length_uses_metadata_permit_and_checks_offset() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app =
            axum::Router::new().route("/bucket/payload", axum::routing::head(|| async { "abc" }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let op = opendal::Operator::new(
            opendal_service_oss::Oss::default()
                .bucket("bucket")
                .endpoint(&format!("http://{address}"))
                .addressing_style("path")
                .access_key_id("test-key")
                .access_key_secret("test-secret"),
        )
        .unwrap();
        let transport = opendal::HttpTransporter::new(
            opendal_http_transport_reqwest::ReqwestTransport::default(),
        );
        let op = op.with_context(opendal::OperationContext::new().with_http_transport(transport));
        let io = crate::io::FileIOBuilder::new("memory")
            .build()
            .unwrap()
            .with_provider(Arc::new(PresignProvider(op, "payload")));
        let uri = "oss://bucket/payload";
        let mut reader = BlobReader::from_file_io(io);
        reader.limiter = BlobReadLimiter::with_limits(1, 4, 1);
        let permit = reader
            .limiter
            .acquire_request(uri, "metadata")
            .await
            .unwrap();
        let expires = std::time::Duration::from_secs(60);
        let descriptor = BlobDescriptor::new(uri.into(), 1, -1).serialize();
        let mut request = Box::pin(reader.presign_blob(&descriptor, 0..2, expires));
        assert!(futures::poll!(&mut request).is_pending());
        drop(permit);
        let signed = request.await.unwrap();
        assert_eq!((signed.offset, signed.length), (1, 2));
        assert_eq!(signed.headers["range"], "bytes=1-2");
        let past_end = BlobDescriptor::new(uri.into(), 4, -1).serialize();
        assert!(matches!(
            reader.presign_blob(&past_end, 0..1, expires).await,
            Err(Error::DataInvalid { .. })
        ));
        server.abort();
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn presign_rejects_ambiguous_key_before_metadata_request() {
        let mut reader = BlobReader::new(HashMap::from([
            (
                "fs.oss.endpoint".into(),
                "https://oss-cn-shanghai.aliyuncs.com".into(),
            ),
            ("fs.oss.accessKeyId".into(), "test-key".into()),
            ("fs.oss.accessKeySecret".into(), "test-secret".into()),
        ]));
        // Occupy the only metadata permit. A stat attempt would leave the future pending.
        reader.limiter = BlobReadLimiter::with_limits(1, 4, 1);
        for key in ["a//b.blob", "a/./b.blob", "a/../b.blob", "./b.blob", "a/.."] {
            let uri = format!("oss://test-bucket/{key}");
            let descriptor = BlobDescriptor::new(uri.clone(), 0, -1).serialize();
            let _permit = reader
                .limiter
                .acquire_request(&uri, "metadata")
                .await
                .unwrap();
            let mut request = Box::pin(reader.presign_blob(
                &descriptor,
                0..1,
                std::time::Duration::from_secs(60),
            ));
            assert!(
                matches!(
                    futures::poll!(&mut request),
                    std::task::Poll::Ready(Err(Error::ConfigInvalid { .. }))
                ),
                "must reject {key} before requesting metadata"
            );
        }
    }

    #[cfg(any(feature = "storage-jindo", feature = "storage-oss-cpp"))]
    #[tokio::test]
    async fn presign_rejects_unsupported_backends_before_stat() {
        let uri = "oss://test-bucket/payload";
        for implementation in [
            #[cfg(feature = "storage-jindo")]
            "jindo",
            #[cfg(feature = "storage-oss-cpp")]
            "cpp",
        ] {
            let mut reader = BlobReader::new(HashMap::from([
                ("fs.oss.impl".into(), implementation.into()),
                (
                    "fs.oss.endpoint".into(),
                    "https://oss-cn-shanghai.aliyuncs.com".into(),
                ),
                ("fs.oss.accessKeyId".into(), "test-key".into()),
                ("fs.oss.accessKeySecret".into(), "test-secret".into()),
                ("fs.oss.region".into(), "cn-shanghai".into()),
                (
                    "fs.oss.cpp.library.path".into(),
                    "/does-not-exist.so".into(),
                ),
            ]));
            reader.limiter = BlobReadLimiter::with_limits(1, 4, 1);
            let _permit = reader
                .limiter
                .acquire_request(uri, "metadata")
                .await
                .unwrap();
            for length in [1, -1] {
                let descriptor = BlobDescriptor::new(uri.into(), 0, length).serialize();
                let mut request = Box::pin(reader.presign_blob(
                    &descriptor,
                    0..1,
                    std::time::Duration::from_secs(60),
                ));
                let std::task::Poll::Ready(Err(error)) = futures::poll!(&mut request) else {
                    panic!("{implementation} must reject signing before stat, length={length}");
                };
                assert!(matches!(error, Error::IoUnsupported { .. }));
            }
        }
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn presign_preserves_invalid_config_without_exposing_endpoint() {
        let reader = BlobReader::new(HashMap::from([
            (
                "fs.oss.endpoint".into(),
                "https://invalid host/private-value".into(),
            ),
            ("fs.oss.accessKeyId".into(), "test-key".into()),
            ("fs.oss.accessKeySecret".into(), "test-secret".into()),
        ]));
        let descriptor =
            BlobDescriptor::new("oss://bucket/path?token=private-query".into(), 0, 1).serialize();
        let Err(err) = reader
            .presign_blob(&descriptor, 0..1, std::time::Duration::from_secs(60))
            .await
        else {
            panic!("invalid endpoint accepted");
        };
        assert!(matches!(err, Error::ConfigInvalid { .. }));
        let debug = format!("{err:?}");
        assert!(debug.contains("oss://bucket/path"));
        assert!(!debug.contains("private-"));
        assert!(!debug.contains("test-secret"));
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn presign_blob_maps_range_to_oss_object() {
        let props = HashMap::from([
            (
                "fs.oss.endpoint".into(),
                "https://oss-cn-shanghai.aliyuncs.com".into(),
            ),
            ("fs.oss.region".into(), "cn-shanghai".into()),
            ("fs.oss.accessKeyId".into(), "test-key".into()),
            ("fs.oss.accessKeySecret".into(), "test-secret".into()),
            ("fs.oss.securityToken".into(), "test-token".into()),
        ]);
        let reader = BlobReader::new(props);
        for key in ["a//b.blob", "key "] {
            let descriptor =
                BlobDescriptor::new(format!("oss://test-bucket/{key}"), 0, 1).serialize();
            assert!(
                matches!(
                    reader
                        .presign_blob(&descriptor, 0..1, std::time::Duration::from_secs(60))
                        .await,
                    Err(Error::ConfigInvalid { .. })
                ),
                "must reject keys changed by normalization"
            );
        }
        let descriptor =
            BlobDescriptor::new("oss://test-bucket/.data/shared..blob".into(), 4, 100).serialize();
        let request = reader
            .presign_blob(&descriptor, 10..30, std::time::Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(
            request.headers.get("range").map(String::as_str),
            Some("bytes=14-33")
        );
        assert_eq!((request.offset, request.length), (4, 100));
        assert_eq!(request.method, "GET");
        let url = url::Url::parse(&request.url).unwrap();
        assert_eq!(url.path(), "/.data/shared..blob");
        assert_eq!(
            url.host_str(),
            Some("test-bucket.oss-cn-shanghai.aliyuncs.com")
        );
        assert!(url
            .query_pairs()
            .any(|(key, value)| key == "security-token" && value == "test-token"));
        assert!(reader
            .presign_blob(&descriptor, 0..101, std::time::Duration::from_secs(60))
            .await
            .is_err());
        assert!(reader
            .presign_blob(&descriptor, 0..1, std::time::Duration::ZERO)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn descriptor_column_resolves_legacy_values_and_preserves_empty_and_null() {
        let io = crate::io::FileIOBuilder::new("memory").build().unwrap();
        let uri = "memory:/payload";
        io.new_output(uri)
            .unwrap()
            .write(Bytes::from_static(b"hello"))
            .await
            .unwrap();
        let v1 = java_v1_descriptor(uri, 1, 3);
        let empty = java_v2_descriptor(uri, 0, 0);
        let column =
            LargeBinaryArray::from(vec![Some(v1.as_slice()), None, Some(empty.as_slice())]);
        assert!(!BlobDescriptor::is_blob_descriptor(&v1));
        let resolved = resolve_descriptor_column(&column, &io, BlobReadLimiter::new())
            .await
            .unwrap();
        assert_eq!(resolved.value(0), b"ell");
        assert!(resolved.is_null(1));
        assert!(!resolved.is_null(2));
        assert!(resolved.value(2).is_empty());
    }

    #[derive(Clone)]
    struct TrackingFileRead {
        bytes: Bytes,
        in_flight: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        max_in_flight: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        ranges: std::sync::Arc<std::sync::Mutex<Vec<std::ops::Range<u64>>>>,
    }

    impl TrackingFileRead {
        fn new(bytes: Bytes) -> Self {
            Self {
                bytes,
                in_flight: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                max_in_flight: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                ranges: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            }
        }

        fn with_counters(
            bytes: Bytes,
            in_flight: std::sync::Arc<std::sync::atomic::AtomicUsize>,
            max_in_flight: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        ) -> Self {
            Self {
                bytes,
                in_flight,
                max_in_flight,
                ranges: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            }
        }

        fn max_in_flight(&self) -> usize {
            self.max_in_flight.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn ranges(&self) -> Vec<std::ops::Range<u64>> {
            self.ranges.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl FileRead for TrackingFileRead {
        async fn read(&self, range: std::ops::Range<u64>) -> crate::Result<Bytes> {
            self.ranges.lock().unwrap().push(range.clone());
            let in_flight = self
                .in_flight
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            self.max_in_flight
                .fetch_max(in_flight, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            self.in_flight
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }
    }

    struct ShortFileRead;

    #[async_trait::async_trait]
    impl FileRead for ShortFileRead {
        async fn read(&self, _range: std::ops::Range<u64>) -> crate::Result<Bytes> {
            Ok(Bytes::from_static(b"x"))
        }
    }

    #[tokio::test]
    async fn test_blob_range_reads_use_bounded_parallelism() {
        let reader = TrackingFileRead::new(Bytes::from_static(b"abcdefghijkl"));
        let reads = (0..12)
            .map(|row| MergedBlobRead {
                start: row,
                end: row + 1,
                selected_bytes: 1,
                requests: vec![BlobReadRequest {
                    row: row as usize,
                    offset: row,
                    length: 1,
                }],
            })
            .collect();

        let results = read_merged_blob_ranges(
            "memory:/blob.bin",
            std::sync::Arc::new(reader.clone()),
            reads,
            BlobReadLimiter::new(),
        )
        .await
        .unwrap();

        assert_eq!(results.len(), 12);
        assert!(reader.max_in_flight() > 1);
        assert!(reader.max_in_flight() <= BLOB_DESCRIPTOR_READ_CONCURRENCY);
    }

    #[test]
    fn test_blob_reader_parallelism_limits_requests() {
        let reader = BlobReader::default().with_parallelism(3).unwrap();
        assert_eq!(reader.limiter.parallelism(), 3);
        assert_eq!(reader.limiter.requests.available_permits(), 3);
        assert!(BlobReader::default().with_parallelism(0).is_err());
        assert!(BlobReader::default().with_parallelism(usize::MAX).is_err());
    }

    #[tokio::test]
    async fn test_blob_range_reads_honor_configured_parallelism() {
        let reader = TrackingFileRead::new(Bytes::from_static(b"abcdefghijkl"));
        let reads = (0..12)
            .map(|row| MergedBlobRead {
                start: row,
                end: row + 1,
                selected_bytes: 1,
                requests: vec![BlobReadRequest {
                    row: row as usize,
                    offset: row,
                    length: 1,
                }],
            })
            .collect();

        let results = read_merged_blob_ranges(
            "memory:/blob.bin",
            std::sync::Arc::new(reader.clone()),
            reads,
            BlobReadLimiter::with_parallelism(2),
        )
        .await
        .unwrap();

        assert_eq!(results.len(), 12);
        assert_eq!(reader.max_in_flight(), 2);
    }

    #[tokio::test]
    async fn test_blob_range_reads_apply_byte_budget_and_preserve_rows() {
        let reader = TrackingFileRead::new(Bytes::from_static(b"abcdefgh"));
        let reads = vec![
            MergedBlobRead {
                start: 4,
                end: 8,
                selected_bytes: 4,
                requests: vec![BlobReadRequest {
                    row: 0,
                    offset: 4,
                    length: 4,
                }],
            },
            MergedBlobRead {
                start: 0,
                end: 4,
                selected_bytes: 4,
                requests: vec![BlobReadRequest {
                    row: 1,
                    offset: 0,
                    length: 4,
                }],
            },
        ];

        let results = read_merged_blob_ranges(
            "memory:/blob.bin",
            std::sync::Arc::new(reader.clone()),
            reads,
            BlobReadLimiter::with_limits(8, 4, 1),
        )
        .await
        .unwrap();

        let mut by_row = results
            .into_iter()
            .map(|result| (result.row, result.data))
            .collect::<Vec<_>>();
        by_row.sort_by_key(|(row, _)| *row);
        assert_eq!(by_row[0], (0, Bytes::from_static(b"efgh")));
        assert_eq!(by_row[1], (1, Bytes::from_static(b"abcd")));
        assert_eq!(reader.max_in_flight(), 1);
    }

    #[tokio::test]
    async fn test_blob_range_reads_overlap_across_uris() {
        let in_flight = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_in_flight = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let groups = b"ab"
            .iter()
            .copied()
            .enumerate()
            .map(|(row, value)| BlobReadGroup {
                uri: format!("memory:/blob-{row}.bin"),
                reader: std::sync::Arc::new(TrackingFileRead::with_counters(
                    Bytes::from(vec![value]),
                    in_flight.clone(),
                    max_in_flight.clone(),
                )),
                reads: vec![MergedBlobRead {
                    start: 0,
                    end: 1,
                    selected_bytes: 1,
                    requests: vec![BlobReadRequest {
                        row,
                        offset: 0,
                        length: 1,
                    }],
                }],
            })
            .collect();

        let results = read_blob_groups(groups, BlobReadLimiter::new())
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(max_in_flight.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_blob_read_limiter_is_shared_by_metadata_and_ranges() {
        let limiter = BlobReadLimiter::with_limits(1, 4, 1);
        let metadata_permit = limiter
            .acquire_request("memory:/blob.bin", "metadata")
            .await
            .unwrap();

        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(10),
            limiter.acquire_read(1, "memory:/blob.bin")
        )
        .await
        .is_err());

        drop(metadata_permit);
        let _permits = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            limiter.acquire_read(1, "memory:/blob.bin"),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[tokio::test]
    async fn test_merged_descriptors_issue_one_underlying_read() {
        let io = crate::io::FileIOBuilder::new("memory").build().unwrap();
        let uri = "memory:/blob.bin";
        let bytes = Bytes::from_static(b"abcdefgh");
        io.new_output(uri)
            .unwrap()
            .write(bytes.clone())
            .await
            .unwrap();
        let reader = TrackingFileRead::new(bytes);
        let limiter = BlobReadLimiter::new();
        let requests = vec![
            BlobReadRequestSpec {
                row: 0,
                offset: 0,
                length: Some(4),
            },
            BlobReadRequestSpec {
                row: 1,
                offset: 4,
                length: Some(4),
            },
            BlobReadRequestSpec {
                row: 2,
                offset: 2,
                length: None,
            },
            BlobReadRequestSpec {
                row: 3,
                offset: 7,
                length: Some(0),
            },
        ];
        let (group, empty_rows) = BlobReadGroup::plan(&io, uri, requests, &limiter, u64::MAX)
            .await
            .unwrap();
        let mut group = group.unwrap();
        group.reader = Arc::new(reader.clone());
        let results = group.read(limiter).await.unwrap();

        assert_eq!(empty_rows, vec![3]);
        assert_eq!(results.len(), 3);
        assert_eq!(reader.ranges(), vec![0..8]);
    }

    #[tokio::test]
    async fn test_gapped_merged_ranges_copy_selected_values() {
        let reader = TrackingFileRead::new(Bytes::from_static(b"abcd--efgh"));
        let reads = merge_blob_read_requests(vec![
            BlobReadRequest {
                row: 0,
                offset: 0,
                length: 4,
            },
            BlobReadRequest {
                row: 1,
                offset: 6,
                length: 4,
            },
        ]);

        let mut results = read_merged_blob_ranges(
            "memory:/blob.bin",
            Arc::new(reader.clone()),
            reads,
            BlobReadLimiter::new(),
        )
        .await
        .unwrap();
        results.sort_unstable_by_key(|result| result.row);

        assert_eq!(reader.ranges(), vec![0..10]);
        assert_eq!(results[0].data, Bytes::from_static(b"abcd"));
        assert_eq!(results[1].data, Bytes::from_static(b"efgh"));
        assert!(results.iter().all(|result| result.data.is_unique()));
    }

    #[tokio::test]
    async fn test_blob_range_read_rejects_short_data() {
        let error = read_merged_blob_ranges(
            "memory:/blob.bin",
            Arc::new(ShortFileRead),
            vec![MergedBlobRead {
                start: 4,
                end: 8,
                selected_bytes: 4,
                requests: vec![BlobReadRequest {
                    row: 0,
                    offset: 4,
                    length: 4,
                }],
            }],
            BlobReadLimiter::new(),
        )
        .await
        .err()
        .expect("short read must fail");

        assert!(error.to_string().contains("short read"));
    }

    #[test]
    fn test_merge_blob_read_requests_merges_nearby_ranges() {
        let merged = merge_blob_read_requests(vec![
            BlobReadRequest {
                row: 2,
                offset: 20,
                length: 5,
            },
            BlobReadRequest {
                row: 0,
                offset: 0,
                length: 10,
            },
            BlobReadRequest {
                row: 1,
                offset: 10,
                length: 8,
            },
            BlobReadRequest {
                row: 3,
                offset: BLOB_RANGE_MERGE_MAX_SPAN + 1,
                length: 4,
            },
        ]);

        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].start, 0);
        assert_eq!(merged[0].end, 25);
        assert_eq!(
            merged[0]
                .requests
                .iter()
                .map(|request| request.row)
                .collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_eq!(merged[1].start, BLOB_RANGE_MERGE_MAX_SPAN + 1);
        assert_eq!(merged[1].end, BLOB_RANGE_MERGE_MAX_SPAN + 5);
    }

    #[test]
    fn test_merge_blob_read_requests_rejects_sparse_ranges() {
        let value_length = 4 * 1024;
        let stride = value_length + BLOB_RANGE_MERGE_GAP;
        let requests = (0..128)
            .map(|row| BlobReadRequest {
                row,
                offset: row as u64 * stride,
                length: value_length,
            })
            .collect();

        let merged = merge_blob_read_requests(requests);

        assert_eq!(merged.len(), 128);
        assert_eq!(
            merged.iter().map(|read| read.end - read.start).sum::<u64>(),
            128 * value_length
        );
    }

    fn java_v2_descriptor(uri: &str, offset: i64, length: i64) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.push(2);
        bytes.extend_from_slice(&0x424C4F4244455343_u64.to_le_bytes());
        bytes.extend_from_slice(&(uri.len() as i32).to_le_bytes());
        bytes.extend_from_slice(uri.as_bytes());
        bytes.extend_from_slice(&offset.to_le_bytes());
        bytes.extend_from_slice(&length.to_le_bytes());
        bytes
    }

    fn java_v1_descriptor(uri: &str, offset: i64, length: i64) -> Vec<u8> {
        let mut bytes = vec![1];
        bytes.extend_from_slice(&(uri.len() as i32).to_le_bytes());
        bytes.extend_from_slice(uri.as_bytes());
        bytes.extend_from_slice(&offset.to_le_bytes());
        bytes.extend_from_slice(&length.to_le_bytes());
        bytes
    }

    fn file_uri(path: &std::path::Path) -> String {
        url::Url::from_file_path(path).unwrap().to_string()
    }

    #[tokio::test]
    async fn test_standalone_blob_reader_reads_ranges_in_input_order() {
        let first = tempfile::NamedTempFile::new().unwrap();
        let second = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(first.path(), b"abcdefghij").unwrap();
        std::fs::write(second.path(), b"UVWXYZ").unwrap();
        let first_uri = file_uri(first.path());
        let second_uri = file_uri(second.path());
        let dir = tempfile::tempdir().unwrap();
        let missing_uri = file_uri(&dir.path().join("missing.bin"));
        let descriptors = vec![
            java_v2_descriptor(&second_uri, 1, 3),
            java_v2_descriptor(&first_uri, 3, -1),
            java_v2_descriptor(&first_uri, 5, 0),
            java_v2_descriptor(&first_uri, 2, 4),
            java_v2_descriptor(&missing_uri, 0, 0),
            java_v2_descriptor(&first_uri, 2, 4),
            java_v1_descriptor(&second_uri, 10, -1),
        ];

        let values = BlobReader::default()
            .read_blobs(&descriptors)
            .await
            .unwrap();

        assert_eq!(
            values,
            vec![
                b"VWX".to_vec(),
                b"defghij".to_vec(),
                Vec::new(),
                b"cdef".to_vec(),
                Vec::new(),
                b"cdef".to_vec(),
                Vec::new(),
            ]
        );
    }

    #[tokio::test]
    async fn test_standalone_blob_reader_reads_java_v1_descriptor() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"abcdefghij").unwrap();
        let descriptor = java_v1_descriptor(&file_uri(file.path()), 2, 4);

        let values = BlobReader::default()
            .read_blobs(&[descriptor])
            .await
            .unwrap();

        assert_eq!(values, vec![b"cdef".to_vec()]);
    }

    #[tokio::test]
    async fn test_standalone_blob_reader_validates_input() {
        let reader = BlobReader::default();

        let error = reader.read_blobs(&[Vec::new()]).await.unwrap_err();
        assert!(error.to_string().contains("input indices [0]"));

        let error = reader
            .read_blobs(&[BlobDescriptor::new("file:///tmp/a".to_string(), -1, 1).serialize()])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("offset must be non-negative"));

        let secret_uri = "ftp://access-key:secret@example.com/a?token=sensitive";
        let error = reader
            .read_blobs(&[BlobDescriptor::new(secret_uri.to_string(), 0, 1).serialize()])
            .await
            .unwrap_err();
        let message = error.to_string();
        assert!(message.contains("ftp://example.com/a"));
        assert!(!message.contains("access-key"));
        assert!(!message.contains("sensitive"));
    }

    #[tokio::test]
    async fn test_standalone_blob_reader_reports_group_input_indices() {
        let io = crate::io::FileIOBuilder::new("memory").build().unwrap();
        let missing_uri = "memory:/missing.bin";
        let descriptors = vec![
            java_v2_descriptor(missing_uri, 0, 0),
            java_v2_descriptor("memory:/other.bin", 0, 0),
            java_v2_descriptor(missing_uri, 0, -1),
        ];

        let error = BlobReader::from_file_io(io)
            .read_blobs(&descriptors)
            .await
            .unwrap_err();

        let message = error.to_string();
        assert!(message.contains("input indices [0, 2]"));
        assert!(message.contains(missing_uri));
        assert!(message.contains("Failed to read metadata"));
    }

    #[tokio::test]
    async fn test_standalone_blob_reader_empty_batch() {
        assert!(BlobReader::default()
            .read_blobs(&[])
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn test_blob_stream_reads_and_seeks() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"abcdefghij").unwrap();
        let uri = file_uri(file.path());
        let reader = BlobReader::default();

        let mut fixed = reader.open_blob(&java_v2_descriptor(&uri, 2, 5)).unwrap();
        assert_eq!(fixed.read(2).await.unwrap(), b"cd");
        assert_eq!(fixed.seek(SeekFrom::Start(1)).await.unwrap(), 1);
        assert_eq!(fixed.read(2).await.unwrap(), b"de");
        assert_eq!(fixed.seek(SeekFrom::Current(-1)).await.unwrap(), 2);
        assert_eq!(fixed.read(2).await.unwrap(), b"ef");
        assert_eq!(fixed.seek(SeekFrom::End(-2)).await.unwrap(), 3);
        assert_eq!(fixed.read(8).await.unwrap(), b"fg");
        assert!(fixed.read(1).await.unwrap().is_empty());
        assert!(fixed.seek(SeekFrom::Current(-6)).await.is_err());

        let mut to_end = reader.open_blob(&java_v1_descriptor(&uri, 4, -1)).unwrap();
        assert_eq!(to_end.seek(SeekFrom::End(-3)).await.unwrap(), 3);
        assert_eq!(to_end.read(3).await.unwrap(), b"hij");
        assert_eq!(to_end.seek(SeekFrom::Start(0)).await.unwrap(), 0);
        assert_eq!(to_end.read(8).await.unwrap(), b"efghij");

        let mut empty = reader.open_blob(&java_v2_descriptor(&uri, 3, 0)).unwrap();
        assert!(empty.read(1).await.unwrap().is_empty());

        let mut short = reader.open_blob(&java_v2_descriptor(&uri, 8, 4)).unwrap();
        assert!(short.read(4).await.is_err());
    }

    #[tokio::test]
    async fn test_blob_stream_is_lazy_and_validates_input() {
        let reader = BlobReader::default();
        let directory = tempfile::tempdir().unwrap();
        let missing = file_uri(&directory.path().join("missing"));
        let mut stream = reader
            .open_blob(&java_v2_descriptor(&missing, 0, -1))
            .unwrap();

        assert!(stream.read(0).await.unwrap().is_empty());
        let error = stream.read(1).await.unwrap_err().to_string();
        assert!(error.contains("input indices [0]"));
        assert!(error.contains("object not found") || error.contains("storage I/O failed"));

        assert!(reader.open_blob(&[]).is_err());
        assert!(reader
            .open_blob(&BlobDescriptor::new("file:///tmp/a".to_string(), -1, 1).serialize())
            .is_err());
    }
}
