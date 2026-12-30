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

use crate::deletion_vector::core::DeletionVector;
use crate::io::{FileIO, FileRead};
use crate::spec::DataFileMeta;
use crate::Result;
use indexmap::IndexMap;
use std::collections::HashMap;
use std::sync::Arc;

/// Largest gap between two vectors of one index file that are still read
/// together. Reading it costs less than another request to object storage.
const MAX_READ_GAP: u64 = 1024 * 1024;

/// Factory for creating DeletionVector instances from files and metadata.
///
/// Corresponds to Java's [DeletionVector.Factory](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/deletionvectors/DeletionVector.java)
/// (create(fileName) -> Optional<DeletionVector>). Can be built from split-level deletion files
/// ([create_from_deletion_files]) or from index manifest entries ([create]).
pub struct DeletionVectorFactory {
    /// Map from data file name to its deletion vector
    deletion_vectors: HashMap<String, Arc<DeletionVector>>,
}

impl DeletionVectorFactory {
    /// Create a DeletionVectorFactory from data file names and their optional deletion files.
    /// Same as Java's `DeletionVector.factory(fileIO, files, deletionFiles)`: for each file that
    /// has a DeletionFile, reads path/offset/length and loads the DV.
    pub async fn new(
        file_io: &FileIO,
        data_files: &[DataFileMeta],
        data_deletion_files: Option<&[Option<crate::DeletionFile>]>,
    ) -> Result<Self> {
        let Some(data_deletion_files) = data_deletion_files else {
            return Ok(DeletionVectorFactory {
                deletion_vectors: HashMap::new(),
            });
        };

        let files = data_files
            .iter()
            .zip(data_deletion_files.iter())
            .filter_map(|(data_file, df)| Some((data_file.file_name.as_str(), df.as_ref()?)));
        let deletion_vectors = Self::read_all(file_io, files).await?;
        Ok(DeletionVectorFactory { deletion_vectors })
    }

    /// Read the deletion vector of each `(data file name, deletion file)`.
    async fn read_all<'a>(
        file_io: &FileIO,
        files: impl IntoIterator<Item = (&'a str, &'a crate::DeletionFile)>,
    ) -> Result<HashMap<String, Arc<DeletionVector>>> {
        let mut deletion_vectors = HashMap::new();
        // The vectors of a split usually sit next to each other in one index
        // file, so read each index file once instead of once per data file.
        let mut by_path: IndexMap<&str, Vec<(&str, &crate::DeletionFile)>> = IndexMap::new();
        for (name, df) in files {
            by_path.entry(df.path()).or_default().push((name, df));
        }
        for (path, mut entries) in by_path {
            if let [(name, df)] = entries.as_slice() {
                let dv = Self::read(file_io, df).await?;
                deletion_vectors.insert(name.to_string(), Arc::new(dv));
                continue;
            }
            entries.sort_by_key(|(_, df)| df.offset());
            let reader = file_io.new_input(path)?.reader().await?;
            let mut first = 0;
            while first < entries.len() {
                // One read covers vectors whose gaps are at most MAX_READ_GAP.
                let start = entries[first].1.offset() as u64;
                let mut end = start.saturating_add(entries[first].1.length() as u64);
                let mut last = first + 1;
                while let Some((_, df)) = entries.get(last) {
                    let offset = df.offset() as u64;
                    if offset > end.saturating_add(MAX_READ_GAP) {
                        break;
                    }
                    end = end.max(offset.saturating_add(df.length() as u64));
                    last += 1;
                }
                // As in `read`: 4 bytes past the last vector covers a v1 entry,
                // and a v2 entry ending the file needs the exact range.
                let bytes = match reader.read(start..end.saturating_add(4)).await {
                    Ok(bytes) => bytes,
                    Err(_) => reader.read(start..end).await?,
                };
                for (name, df) in &entries[first..last] {
                    let from = (df.offset() as u64 - start) as usize;
                    let len = df.length() as u64;
                    let to = from
                        .saturating_add(len.saturating_add(4) as usize)
                        .min(bytes.len());
                    let dv = DeletionVector::read_from_bytes(&bytes[from.min(to)..to], Some(len))?;
                    deletion_vectors.insert(name.to_string(), Arc::new(dv));
                }
                first = last;
            }
        }
        Ok(deletion_vectors)
    }

    /// Get the deletion vector for a specific data file.
    pub fn get_deletion_vector(&self, data_file_name: &str) -> Option<&Arc<DeletionVector>> {
        self.deletion_vectors.get(data_file_name)
    }

    /// Read a single DeletionVector from storage using DeletionFile (path/offset/length).
    /// Same as Java's DeletionVector.read(FileIO, DeletionFile).
    pub(crate) async fn read(file_io: &FileIO, df: &crate::DeletionFile) -> Result<DeletionVector> {
        let input = file_io.new_input(df.path())?;
        let reader = input.reader().await?;
        let offset = df.offset() as u64;
        let len = df.length() as u64;
        // A v1 entry occupies `len + 8` bytes on disk while a v2 entry occupies
        // exactly `len` -- v2 counts the length prefix and the CRC in
        // `DeletionFile.length()`, v1 counts neither (Java `DeletionVector.read`).
        // Neither format needs its CRC, so `len + 4` is the most either can
        // require. Reading that much overruns a v2 entry that ends the index
        // file, and a range past EOF is rejected outright rather than truncated,
        // so retry with the v2 size. v1 always satisfies the first range, so it
        // still costs a single read.
        let wanted = offset..offset.saturating_add(len).saturating_add(4);
        let bytes = match reader.read(wanted).await {
            Ok(bytes) => bytes,
            // The two ranges differ by 4 bytes, so an unrelated I/O failure
            // fails this one too and its error is what surfaces.
            Err(_) => reader.read(offset..offset.saturating_add(len)).await?,
        };
        DeletionVector::read_from_bytes(&bytes, Some(len))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIO;
    use bytes::Bytes;
    use roaring::RoaringBitmap;

    fn local_file_path(path: &std::path::Path) -> String {
        let normalized = path.to_string_lossy().replace('\\', "/");
        if normalized.starts_with('/') {
            format!("file:{normalized}")
        } else {
            format!("file:/{normalized}")
        }
    }

    /// One `Bitmap64DeletionVector` run as Java writes it:
    /// `i32 BE bitmapLength | i32 LE magic | portable 64-bit roaring | i32 BE crc`.
    fn java_bitmap64_entry(values: &[u32]) -> Vec<u8> {
        let mut bitmap = RoaringBitmap::new();
        for value in values {
            bitmap.insert(*value);
        }
        let mut payload = 1u64.to_le_bytes().to_vec();
        payload.extend_from_slice(&0u32.to_le_bytes());
        bitmap.serialize_into(&mut payload).unwrap();

        let mut bytes = ((4 + payload.len()) as i32).to_be_bytes().to_vec();
        bytes.extend_from_slice(&1681511377u32.to_le_bytes());
        bytes.extend_from_slice(&payload);
        let mut crc = crc32fast::Hasher::new();
        crc.update(&bytes[4..]);
        bytes.extend_from_slice(&(crc.finalize() as i32).to_be_bytes());
        bytes
    }

    fn deletion_vector(positions: &[u64]) -> DeletionVector {
        let mut dv = DeletionVector::empty();
        for &position in positions {
            dv.insert(position).unwrap();
        }
        dv
    }

    /// Appends `dv` to an index file and returns its `(offset, length)`.
    fn append(file: &mut Vec<u8>, dv: &DeletionVector) -> (i64, i64) {
        let bytes = dv.serialize_to_bytes().unwrap();
        let range = (
            file.len() as i64,
            dv.serialized_length(&bytes).unwrap() as i64,
        );
        file.extend_from_slice(&bytes);
        range
    }

    /// Vectors read together from one index file are the vectors read one
    /// by one, for v1 and v2 entries, gaps larger than a read and a v2 entry
    /// that ends the file.
    #[test]
    fn reads_of_an_index_file_match_reading_each_vector() {
        let dir = tempfile::tempdir().unwrap();
        let file_io = FileIO::from_path(dir.path().to_string_lossy())
            .unwrap()
            .build()
            .unwrap();
        let shared = local_file_path(&dir.path().join("index-shared"));
        let single = local_file_path(&dir.path().join("index-single"));

        let vectors = [
            deletion_vector(&[0, 3, 7]),
            deletion_vector(&[1]),
            deletion_vector(&(0..5000).step_by(3).collect::<Vec<_>>()),
            deletion_vector(&[2, 9]),
            deletion_vector(&[4, (i32::MAX as u64) + 10]),
        ];
        let mut file = vec![1u8];
        let mut ranges = Vec::new();
        for (index, dv) in vectors[..4].iter().enumerate() {
            if index == 3 {
                file.resize(file.len() + 2 * MAX_READ_GAP as usize, 0);
            }
            ranges.push(append(&mut file, dv));
        }
        ranges.push(append(&mut file, &vectors[4]));
        let mut single_file = vec![1u8];
        let single_range = append(&mut single_file, &vectors[0]);

        let mut deletion_files: Vec<(String, crate::DeletionFile)> = ranges
            .iter()
            .enumerate()
            .map(|(index, &(offset, length))| {
                let df = crate::DeletionFile::new(shared.clone(), offset, length, None);
                (format!("data-{index}"), df)
            })
            .collect();
        deletion_files.reverse();
        deletion_files.push((
            "data-single".to_string(),
            crate::DeletionFile::new(single.clone(), single_range.0, single_range.1, None),
        ));

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            for (path, bytes) in [(&shared, file), (&single, single_file)] {
                file_io
                    .new_output(path)
                    .unwrap()
                    .write(Bytes::from(bytes))
                    .await
                    .unwrap();
            }
            let read = DeletionVectorFactory::read_all(
                &file_io,
                deletion_files.iter().map(|(name, df)| (name.as_str(), df)),
            )
            .await
            .unwrap();
            assert_eq!(read.len(), deletion_files.len());
            for (name, df) in &deletion_files {
                let expected = DeletionVectorFactory::read(&file_io, df).await.unwrap();
                let actual = &read[name];
                assert_eq!(
                    actual.iter().collect::<Vec<_>>(),
                    expected.iter().collect::<Vec<_>>()
                );
                assert_eq!(
                    actual.serialize_to_bytes().unwrap(),
                    expected.serialize_to_bytes().unwrap()
                );
            }
        });
    }

    /// Serves `bytes` over HTTP and counts the range requests.
    #[cfg(feature = "storage-oss")]
    async fn serve_index_file(
        bytes: Bytes,
        requests: Arc<std::sync::atomic::AtomicUsize>,
    ) -> String {
        use axum::body::Body;
        use axum::extract::State;
        use axum::http::header::{CONTENT_LENGTH, CONTENT_RANGE, RANGE};
        use axum::http::{HeaderMap, Response, StatusCode};

        type ServerState = (Bytes, Arc<std::sync::atomic::AtomicUsize>);
        async fn get(
            State((bytes, requests)): State<ServerState>,
            headers: HeaderMap,
        ) -> Response<Body> {
            let range = headers
                .get(RANGE)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.strip_prefix("bytes="))
                .and_then(|value| value.split_once('-'))
                .and_then(|(start, end)| {
                    Some((start.parse::<usize>().ok()?, end.parse::<usize>().ok()?))
                });
            let Some((start, end)) = range else {
                return Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_LENGTH, bytes.len())
                    .body(Body::from(bytes))
                    .unwrap();
            };
            requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if end >= bytes.len() {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .body(Body::empty())
                    .unwrap();
            }
            let body = bytes.slice(start..=end);
            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(CONTENT_LENGTH, body.len())
                .header(
                    CONTENT_RANGE,
                    format!("bytes {start}-{end}/{}", bytes.len()),
                )
                .body(Body::from(body))
                .unwrap()
        }

        let app = axum::Router::new()
            .fallback(axum::routing::get(get))
            .with_state((bytes, requests));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{address}")
    }

    /// The vectors of one index file take one range request, not one each.
    #[cfg(feature = "storage-oss")]
    #[test]
    fn vectors_of_one_index_file_take_one_request() {
        use opendal::{Configurator, HttpTransporter, OperationContext, Operator};
        use opendal_http_transport_reqwest::ReqwestTransport;
        use opendal_service_oss::OssConfig;

        let mut file = vec![1u8];
        let ranges: Vec<_> = (0..32u64)
            .map(|index| append(&mut file, &deletion_vector(&[index, index * 7 + 100])))
            .collect();
        let deletion_files: Vec<_> = ranges
            .iter()
            .enumerate()
            .map(|(index, &(offset, length))| {
                (
                    format!("data-{index}"),
                    crate::DeletionFile::new("/index".to_string(), offset, length, None),
                )
            })
            .collect();

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let endpoint = serve_index_file(Bytes::from(file), requests.clone()).await;
            let mut config = OssConfig::default();
            config.endpoint = Some(endpoint.clone());
            config.addressing_style = Some("path".to_string());
            config.skip_signature = true;
            let operator = Operator::new(config.into_builder().bucket("bucket"))
                .unwrap()
                .with_context(
                    OperationContext::new()
                        .with_http_transport(HttpTransporter::new(ReqwestTransport::default())),
                );
            let file_io = crate::io::FileIOBuilder::new("fs")
                .with_prop("fs.oss.endpoint", endpoint)
                .with_fs_operator(operator)
                .build()
                .unwrap();

            let read = DeletionVectorFactory::read_all(
                &file_io,
                deletion_files.iter().map(|(name, df)| (name.as_str(), df)),
            )
            .await
            .unwrap();
            assert_eq!(read.len(), 32);
            assert_eq!(read["data-5"].iter().collect::<Vec<_>>(), [5, 135]);
            assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
        });
    }

    /// A v2 vector that ends the index file must still be readable. Its
    /// `DeletionFile.length()` covers the whole run, so reading `length + 8`
    /// runs past EOF and the storage layer rejects the range outright.
    #[test]
    fn test_read_bitmap64_at_end_of_index_file() {
        let entry = java_bitmap64_entry(&[3u32, 11u32]);
        let dir = tempfile::tempdir().unwrap();
        let file_io = FileIO::from_path(dir.path().to_string_lossy())
            .unwrap()
            .build()
            .unwrap();
        let path = local_file_path(&dir.path().join("index-bitmap64-last"));

        // Index files start with a one-byte version, then the vectors back to back.
        let mut file = vec![1u8];
        file.extend_from_slice(&entry);

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            file_io
                .new_output(&path)
                .unwrap()
                .write(Bytes::from(file))
                .await
                .unwrap();
            let df = crate::DeletionFile::new(path.clone(), 1, entry.len() as i64, Some(2));
            let dv = DeletionVectorFactory::read(&file_io, &df)
                .await
                .expect("v2 vector at end of file must be readable");
            assert!(dv.is_deleted(3) && dv.is_deleted(11));
            assert!(!dv.is_deleted(4));
            assert_eq!(dv.cardinality(), 2);
        });
    }
}
