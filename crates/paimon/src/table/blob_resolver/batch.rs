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

type Output = (Vec<usize>, Vec<Vec<u8>>);
pub type BlobBatchStream = BoxStream<'static, Result<Output>>;

pub(super) enum ReadMode {
    Collect,
    #[cfg_attr(not(any(test, feature = "internal-api")), allow(dead_code))]
    Stream {
        max_buffered_bytes: u64,
    },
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

impl Work {
    async fn execute(self, reader: Arc<BlobReader>) -> Result<(u64, Output)> {
        let uri = &self.source.uri;
        let indices: Vec<_> = match &self.read {
            Read::Range(range) => range.requests.iter().map(|r| r.row).collect(),
            Read::ToEnd(requests) => requests.iter().map(|r| r.row).collect(),
            Read::Empty(row) => return Ok((self.charge, (vec![*row], vec![Vec::new()]))),
        };
        let result = async {
            let limiter = reader.limiter.clone();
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
                    let (group, empty) =
                        BlobReadGroup::plan(&reader.file_io_for(uri)?, uri, requests, &limiter)
                            .await?;
                    let mut reads = match group {
                        Some(group) => group.read(limiter).await?,
                        None => Vec::new(),
                    };
                    reads.extend(empty.into_iter().map(|row| super::ResolvedBlobRead {
                        row,
                        offset: 0,
                        data: Default::default(),
                    }));
                    reads
                }
                Read::Empty(_) => unreachable!(),
            };
            Ok((
                self.charge,
                reads.into_iter().map(|r| (r.row, r.data.to_vec())).unzip(),
            ))
        }
        .await;
        result.map_err(|err| blob_error_with_context(err, &indices, Some(uri)))
    }
}

struct State {
    reader: Arc<BlobReader>,
    pending: VecDeque<Work>,
    running: FuturesUnordered<BoxFuture<'static, Result<(u64, Output)>>>,
    available: u64,
    mode: ReadMode,
}

impl State {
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
            let read = work.execute(self.reader.clone());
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
    read_ranges(
        reader,
        descriptors,
        ReadMode::Stream {
            max_buffered_bytes: max_buffered_bytes.unwrap_or(DEFAULT_OUTPUT_BYTES),
        },
    )
}

pub(super) fn read_ranges(
    reader: BlobReader,
    descriptors: impl IntoIterator<Item = impl AsRef<[u8]>>,
    mode: ReadMode,
) -> Result<BlobBatchStream> {
    let limit = match mode {
        ReadMode::Collect => u64::MAX,
        ReadMode::Stream { max_buffered_bytes } => max_buffered_bytes,
    };
    if limit == 0 {
        return Err(Error::DataInvalid {
            message: "max_buffered_bytes must be positive".into(),
            source: None,
        });
    }
    let mut groups = BTreeMap::<String, Vec<BlobReadRequestSpec>>::new();
    for (row, bytes) in descriptors.into_iter().enumerate() {
        let desc = BlobDescriptor::deserialize(bytes.as_ref())
            .map_err(|err| blob_error_with_context(err, &[row], None))?;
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
        // The collecting reader can resolve all unknown lengths in one metadata request.
        if matches!(mode, ReadMode::Collect) && requests.iter().any(|r| r.length.is_none()) {
            push(Read::ToEnd(requests), 0);
            continue;
        }
        let mut known = Vec::new();
        for request in requests {
            match request.length {
                None => push(Read::ToEnd(vec![request]), limit),
                Some(0) => push(Read::Empty(request.row), 1),
                Some(length) => known.push(BlobReadRequest {
                    row: request.row,
                    offset: request.offset,
                    length,
                }),
            }
        }
        for range in merge_with_output_limit(known, limit) {
            let charge = range
                .requests
                .iter()
                .map(|r| r.length)
                .sum::<u64>()
                .min(limit);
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
        let (charge, (mut indices, mut bodies)) = first;
        state.available += charge;
        while let Some(Some(result)) = state.running.next().now_or_never() {
            let (charge, (mut rows, mut payloads)) = result?;
            state.available += charge;
            indices.append(&mut rows);
            bodies.append(&mut payloads);
        }
        state.fill();
        Ok(Some(((indices, bodies), state)))
    })
    .boxed())
}

#[cfg(test)]
mod tests {
    use super::super::BlobReadLimiter;
    use super::*;
    use crate::io::FileIOBuilder;
    use bytes::Bytes;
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
