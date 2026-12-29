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

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{self, BoxStream, FuturesUnordered, StreamExt};
use futures::{FutureExt, TryStreamExt};
use tokio::sync::OnceCell;
use tokio_util::task::AbortOnDropHandle;

use super::{
    blob_error_with_context, merge_with_output_limit, read_merged_blob_ranges, BlobDescriptor,
    BlobReadGroup, BlobReadRequest, BlobReadRequestSpec, BlobReader, FileRead, MergedBlobRead,
    UriInput,
};
use crate::{Error, Result};

type Output = (Vec<usize>, Vec<Bytes>);
type ReadStream<T> = BoxStream<'static, Result<(Vec<usize>, Vec<T>)>>;
pub type BlobBatchStream = ReadStream<Vec<u8>>;

#[derive(Clone, Copy)]
pub(super) enum ReadMode {
    Collect,
    #[cfg_attr(not(any(test, feature = "internal-api")), allow(dead_code))]
    Stream {
        max_buffered_bytes: u64,
    },
}

impl ReadMode {
    fn limit(self) -> u64 {
        match self {
            Self::Collect => u64::MAX,
            Self::Stream { max_buffered_bytes } => max_buffered_bytes,
        }
    }
}

struct Source {
    uri: String,
    reader: OnceCell<Arc<dyn FileRead>>,
}

enum Read {
    Range(MergedBlobRead),
    // Resolve lengths lazily using the same metadata path as column reads.
    ToEnd(Vec<BlobReadRequestSpec>),
    Empty(usize),
}

struct Work {
    source: Arc<Source>,
    read: Read,
    charge: u64,
}

struct Completed {
    charge: u64,
    output: Output,
    remaining: Vec<Work>,
}

fn range_charge(range: &MergedBlobRead, limit: u64) -> u64 {
    // Each descriptor produces a separate payload, even for overlapping ranges.
    range
        .requests
        .iter()
        .map(|r| r.length)
        .sum::<u64>()
        .min(limit)
}

impl Work {
    async fn execute(self, reader: Arc<BlobReader>, mode: ReadMode) -> Result<Completed> {
        let uri = &self.source.uri;
        let mut indices: Vec<_> = match &self.read {
            Read::Range(range) => range.requests.iter().map(|r| r.row).collect(),
            Read::ToEnd(requests) => requests.iter().map(|r| r.row).collect(),
            Read::Empty(row) => {
                return Ok(Completed {
                    charge: self.charge,
                    output: (vec![*row], vec![Bytes::new()]),
                    remaining: Vec::new(),
                })
            }
        };
        let result = async {
            let limiter = reader.limiter.clone();
            let mut remaining = Vec::new();
            let reads = match self.read {
                Read::Range(range) => {
                    let file = self
                        .source
                        .reader
                        .get_or_try_init(|| async {
                            UriInput::new(&reader.file_io_for(uri)?, uri)?
                                .reader()
                                .await
                        })
                        .await?;
                    read_merged_blob_ranges(uri, file.clone(), vec![range], limiter).await?
                }
                Read::ToEnd(requests) => {
                    let limit = mode.limit();
                    let (group, mut empty) = BlobReadGroup::plan(
                        &reader.file_io_for(uri)?,
                        uri,
                        requests,
                        &limiter,
                        limit,
                    )
                    .await?;
                    let mut reads = Vec::new();
                    if let Some(mut group) = group {
                        if matches!(mode, ReadMode::Stream { .. }) {
                            // Read one range now. Re-admit the rest under the same budget.
                            let _ = self.source.reader.set(group.reader.clone());
                            remaining.extend(group.reads.drain(1..).map(|range| Work {
                                source: self.source.clone(),
                                charge: range_charge(&range, limit),
                                read: Read::Range(range),
                            }));
                            remaining.extend(empty.drain(..).map(|row| Work {
                                source: self.source.clone(),
                                read: Read::Empty(row),
                                charge: 1,
                            }));
                            if !remaining.is_empty() {
                                indices.clear();
                                indices.extend(group.reads[0].requests.iter().map(|r| r.row));
                            }
                        }
                        reads = group.read(limiter).await?;
                    }
                    reads.extend(empty.into_iter().map(|row| super::ResolvedBlobRead {
                        row,
                        offset: 0,
                        data: Default::default(),
                    }));
                    reads
                }
                Read::Empty(_) => unreachable!(),
            };
            Ok(Completed {
                charge: self.charge,
                output: reads.into_iter().map(|r| (r.row, r.data)).unzip(),
                remaining,
            })
        }
        .await;
        result.map_err(|err| blob_error_with_context(err, &indices, Some(uri)))
    }
}

struct State {
    reader: Arc<BlobReader>,
    pending: VecDeque<Work>,
    running: FuturesUnordered<BoxFuture<'static, Result<Completed>>>,
    available: u64,
    mode: ReadMode,
}

impl State {
    fn take_output(&mut self, completed: Completed) -> Output {
        self.available += completed.charge;
        for work in completed.remaining.into_iter().rev() {
            self.pending.push_front(work);
        }
        completed.output
    }

    // Keep completed tasks charged until their results are taken.
    fn fill(&mut self) {
        while self.running.len() < self.reader.limiter.parallelism() {
            let Some(work) = self.pending.front() else {
                break;
            };
            if work.charge > self.available {
                break;
            }
            let work = self.pending.pop_front().unwrap();
            self.available -= work.charge;
            let read = work.execute(self.reader.clone(), self.mode);
            if matches!(self.mode, ReadMode::Stream { .. }) {
                let task = AbortOnDropHandle::new(tokio::spawn(read));
                self.running.push(
                    async move {
                        task.await.map_err(|err| Error::UnexpectedError {
                            message: "BLOB range task failed".into(),
                            source: Some(Box::new(err)),
                        })?
                    }
                    .boxed(),
                );
            } else {
                self.running.push(read.boxed());
            }
        }
    }
}

/// Return completed payloads and their original descriptor indices.
#[cfg(feature = "internal-api")]
pub fn stream_blobs(
    file_io: crate::io::FileIO,
    descriptors: impl IntoIterator<Item = impl AsRef<[u8]>>,
    max_buffered_bytes: Option<u64>,
    parallelism: Option<usize>,
) -> Result<BlobBatchStream> {
    const MAX_REQUESTS: usize = 64;
    const IO_BYTES: u64 = 512 * 1024 * 1024;
    const DEFAULT_OUTPUT_BYTES: u64 = 512 * 1024 * 1024;
    let mut reader = BlobReader::from_file_io(file_io);
    reader.limiter = super::BlobReadLimiter::with_limits(
        MAX_REQUESTS,
        IO_BYTES,
        super::BLOB_DESCRIPTOR_READ_BYTE_UNIT,
    );
    if let Some(parallelism) = parallelism {
        reader = reader.with_parallelism(parallelism)?;
    }
    read_ranges(
        reader,
        descriptors,
        ReadMode::Stream {
            max_buffered_bytes: max_buffered_bytes.unwrap_or(DEFAULT_OUTPUT_BYTES),
        },
    )
}

/// Restore input order. Missing requests stay null, while empty reads produce a value.
pub(super) async fn collect<T: Clone + Default>(
    mut stream: ReadStream<T>,
    count: usize,
) -> Result<Vec<T>> {
    let mut values = vec![T::default(); count];
    while let Some((indices, bodies)) = stream.try_next().await? {
        for (index, body) in indices.into_iter().zip(bodies) {
            values[index] = body;
        }
    }
    Ok(values)
}

/// Read already decoded file ranges with the same planner as serialized BLOBs.
#[cfg(feature = "internal-api")]
pub async fn read_blob_descriptors(
    reader: BlobReader,
    descriptors: Vec<Option<BlobDescriptor>>,
) -> Result<Vec<Option<Bytes>>> {
    let count = descriptors.len();
    let stream = plan(reader, descriptors.into_iter().map(Ok), ReadMode::Collect)?;
    collect(stream, count).await
}

pub(super) fn read_ranges(
    reader: BlobReader,
    descriptors: impl IntoIterator<Item = impl AsRef<[u8]>>,
    mode: ReadMode,
) -> Result<BlobBatchStream> {
    let decoded = descriptors
        .into_iter()
        .map(|bytes| BlobDescriptor::deserialize_payload(bytes.as_ref()).map(Some));
    plan(reader, decoded, mode)
}

fn plan<T: From<Bytes> + Send + 'static>(
    reader: BlobReader,
    descriptors: impl Iterator<Item = Result<Option<BlobDescriptor>>>,
    mode: ReadMode,
) -> Result<ReadStream<T>> {
    let limit = mode.limit();
    if limit == 0 {
        return Err(Error::DataInvalid {
            message: "max_buffered_bytes must be positive".into(),
            source: None,
        });
    }
    let mut groups = BTreeMap::<String, Vec<BlobReadRequestSpec>>::new();
    for (row, desc) in descriptors.enumerate() {
        let Some(desc) = desc.map_err(|err| blob_error_with_context(err, &[row], None))? else {
            continue;
        };
        let range = desc
            .range_spec()
            .map_err(|err| blob_error_with_context(err, &[row], Some(desc.uri())))?;
        groups
            .entry(desc.uri().to_owned())
            .or_default()
            .push(BlobReadRequestSpec {
                row,
                offset: range.offset(),
                length: range.length(),
            });
    }

    let mut pending = VecDeque::new();
    for (uri, requests) in groups {
        let source = Arc::new(Source {
            uri,
            reader: OnceCell::new(),
        });
        let mut push = |read, charge| {
            pending.push_back(Work {
                source: source.clone(),
                read,
                charge,
            })
        };
        // Collection can combine known and open-ended ranges without an output cap.
        if matches!(mode, ReadMode::Collect) && requests.iter().any(|r| r.length.is_none()) {
            push(Read::ToEnd(requests), 0);
            continue;
        }
        let mut known = Vec::new();
        let mut unknown = Vec::new();
        for request in requests {
            match request.length {
                None => unknown.push(request),
                Some(0) => push(Read::Empty(request.row), 1),
                Some(length) => known.push(BlobReadRequest {
                    row: request.row,
                    offset: request.offset,
                    length,
                }),
            }
        }
        // Resolve the size once per URI and charge each merged range separately.
        if !unknown.is_empty() {
            push(Read::ToEnd(unknown), limit);
        }
        for range in merge_with_output_limit(known, limit) {
            let charge = range_charge(&range, limit);
            push(Read::Range(range), charge);
        }
    }
    let state = State {
        reader: Arc::new(reader),
        pending,
        running: FuturesUnordered::new(),
        available: limit,
        mode,
    };
    Ok(stream::try_unfold(state, |mut state| async move {
        state.fill();
        let Some(first) = state.running.try_next().await? else {
            return Ok(None);
        };
        let (mut indices, mut bodies) = state.take_output(first);
        while let Some(Some(result)) = state.running.next().now_or_never() {
            let (mut rows, mut payloads) = state.take_output(result?);
            indices.append(&mut rows);
            bodies.append(&mut payloads);
        }
        state.fill();
        // Keep the shared slices for consumers that can copy straight into their final buffers.
        let bodies = bodies.into_iter().map(T::from).collect();
        Ok(Some(((indices, bodies), state)))
    })
    .boxed())
}

#[cfg(test)]
mod tests {
    use super::super::BlobReadLimiter;
    use super::*;
    use crate::io::FileIOBuilder;
    use futures::{poll, TryStreamExt};
    use tokio::time::{timeout, Duration};

    async fn reader() -> BlobReader {
        let io = FileIOBuilder::new("memory").build().unwrap();
        io.new_output("memory:/blob")
            .unwrap()
            .write(Bytes::from_static(b"abcd"))
            .await
            .unwrap();
        BlobReader::from_file_io(io)
    }

    fn descriptor(offset: i64, length: i64) -> Vec<u8> {
        BlobDescriptor::new("memory:/blob".to_string(), offset, length).serialize()
    }

    fn streaming(max_buffered_bytes: u64) -> ReadMode {
        ReadMode::Stream { max_buffered_bytes }
    }

    #[tokio::test]
    async fn duplicate_http_ranges_share_size_and_payload() {
        use axum::{body::Body, routing::get, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let gets = Arc::new(AtomicUsize::new(0));
        let counter = gets.clone();
        let app = Router::new().route(
            "/",
            get(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                async {
                    // Chunked response without Content-Length.
                    Body::from_stream(stream::iter([Ok::<_, std::io::Error>("abcd")]))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let reader = reader().await;
        for (length, expected_gets) in [(3, 1), (-1, 2)] {
            let inputs = vec![BlobDescriptor::new(uri.clone(), 1, length).serialize(); 8];
            let expected = vec![b"bcd".to_vec(); 8];
            assert_eq!(reader.read_blobs(&inputs).await.unwrap(), expected);
            assert_eq!(gets.swap(0, Ordering::SeqCst), expected_gets);
            let mut batches = read_ranges(reader.clone(), inputs, streaming(64)).unwrap();
            let mut actual = vec![Vec::new(); 8];
            while let Some((indices, bodies)) = batches.try_next().await.unwrap() {
                for (row, body) in indices.into_iter().zip(bodies) {
                    actual[row] = body;
                }
            }
            assert_eq!(actual, expected);
            assert_eq!(gets.swap(0, Ordering::SeqCst), expected_gets);
        }
        server.abort();
    }

    #[tokio::test]
    async fn resolved_ranges_charge_only_their_output() {
        let work = Work {
            source: Arc::new(Source {
                uri: "memory:/blob".into(),
                reader: OnceCell::new(),
            }),
            read: Read::ToEnd(
                (0..5)
                    .map(|row| BlobReadRequestSpec {
                        row,
                        offset: 1,
                        length: None,
                    })
                    .collect(),
            ),
            charge: 10,
        };
        let first = work
            .execute(Arc::new(reader().await), streaming(10))
            .await
            .unwrap();
        assert_eq!(first.charge, 10);
        assert_eq!(first.output.0, [0, 1, 2]);
        assert_eq!(first.remaining.len(), 1);
        assert_eq!(first.remaining[0].charge, 6);
    }

    #[tokio::test]
    async fn first_open_ended_read_error_excludes_pending_and_empty_rows() {
        use axum::{http::StatusCode, routing::get, Router};
        use std::sync::atomic::{AtomicBool, Ordering};

        let first = Arc::new(AtomicBool::new(true));
        let app = Router::new().route(
            "/",
            get(move || {
                let metadata = first.swap(false, Ordering::SeqCst);
                async move {
                    if metadata {
                        Ok("abcd")
                    } else {
                        Err(StatusCode::FORBIDDEN)
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let inputs =
            [2, 4, 0].map(|offset| BlobDescriptor::new(uri.clone(), offset, -1).serialize());
        let mut batches = read_ranges(reader().await, inputs, streaming(4)).unwrap();
        let err = batches.try_next().await.unwrap_err().to_string();
        server.abort();
        assert!(err.contains("input indices [2]"), "{err}");
    }

    #[tokio::test]
    async fn unknown_ranges_respect_output_budget() {
        let inputs = [
            descriptor(1, -1),
            descriptor(2, -1),
            descriptor(1, -1),
            descriptor(4, -1),
            descriptor(5, -1),
        ];
        let mut batches = read_ranges(reader().await, inputs, streaming(5)).unwrap();
        let mut results = Vec::new();
        while let Some((indices, bodies)) = batches.try_next().await.unwrap() {
            assert!(bodies.iter().map(Vec::len).sum::<usize>() <= 5);
            results.extend(indices.into_iter().zip(bodies));
        }
        results.sort_by_key(|(row, _)| *row);
        assert_eq!(
            results,
            vec![
                (0, b"bcd".to_vec()),
                (1, b"cd".to_vec()),
                (2, b"bcd".to_vec()),
                (3, vec![]),
                (4, vec![])
            ]
        );
    }

    #[tokio::test]
    async fn unknown_length_runs_alone_when_streaming() {
        let reader = reader().await;
        let inputs = [descriptor(1, -1), descriptor(0, 1)];
        let expected = reader.read_blobs(&inputs).await.unwrap();
        assert_eq!(expected, [b"bcd".to_vec(), b"a".to_vec()]);

        let mut batches = read_ranges(reader, inputs, streaming(64))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        batches.sort_by_key(|(indices, _)| indices[0]);
        assert_eq!(
            batches,
            vec![
                (vec![0], vec![b"bcd".to_vec()]),
                (vec![1], vec![b"a".to_vec()])
            ]
        );
    }

    #[tokio::test]
    async fn merged_ranges_charge_each_duplicate() {
        let reader = reader().await;
        let inputs = vec![descriptor(0, 2); 600];
        let mut stream = read_ranges(reader.clone(), &inputs, streaming(1200)).unwrap();
        let (indices, bodies) = stream.try_next().await.unwrap().unwrap();
        assert_eq!(indices, (0..600).collect::<Vec<_>>());
        assert_eq!(bodies, vec![b"ab".to_vec(); 600]);
        assert!(stream.try_next().await.unwrap().is_none());

        let mut stream = read_ranges(reader, &inputs, streaming(400)).unwrap();
        for _ in 0..3 {
            let (_, bodies) = stream.try_next().await.unwrap().unwrap();
            assert_eq!(bodies, vec![b"ab".to_vec(); 200]);
        }
        assert!(stream.try_next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn ready_empty_payload_precedes_blocked_range() {
        let reader = reader().await;
        let bytes = reader.limiter.bytes.clone();
        let held = bytes
            .acquire_many(reader.limiter.max_byte_permits)
            .await
            .unwrap();
        let mut stream =
            read_ranges(reader, [descriptor(1, 2), descriptor(0, 0)], streaming(3)).unwrap();
        let first = timeout(Duration::from_secs(5), stream.try_next())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first, Some((vec![1], vec![vec![]])));
        drop(held);
        assert_eq!(
            stream.try_next().await.unwrap(),
            Some((vec![0], vec![b"bc".to_vec()]))
        );
        assert!(stream.try_next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn cancellation_releases_shared_permits() {
        let mut reader = reader().await;
        reader.limiter = BlobReadLimiter::with_limits(2, 1, 1);
        let requests = reader.limiter.requests.clone();
        let bytes = reader.limiter.bytes.clone();
        let _held = bytes.acquire().await.unwrap();
        // The sparse offsets prevent coalescing these reads.
        let inputs = (0..4).map(|i| descriptor(i * 100_000, 1));
        let mut stream = read_ranges(reader, inputs, streaming(4)).unwrap();
        assert!(poll!(stream.next()).is_pending());
        timeout(Duration::from_secs(5), async {
            while requests.available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(stream);
        let _released = timeout(Duration::from_secs(5), requests.acquire_many(2))
            .await
            .unwrap()
            .unwrap();
    }
}
