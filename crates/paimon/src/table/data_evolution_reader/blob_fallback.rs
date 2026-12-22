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

use super::{
    dedicated_file_row_range, row_range_overlaps_any, selected_absolute_row_ranges_for_file,
    BlobBunch, BlobReadLimiter, DeletionVectorContext,
};
#[cfg(test)]
use crate::arrow::build_target_arrow_schema;
use crate::arrow::format::blob::{
    build_blob_array_batch, build_blob_batch, build_blob_map_batch, BlobFieldKind, BlobReadValue,
    IndexedBlobReader,
};
use crate::arrow::format::video::IndexedVideoReader;
use crate::io::FileIO;
use crate::spec::{DataField, DataType, SEQUENCE_NUMBER_FIELD_ID};
use crate::table::{ArrowRecordBatchStream, RowRange};
use crate::{DataSplit, Error};
use arrow_array::{Int64Array, RecordBatch};
use async_stream::try_stream;
use futures::StreamExt;
use std::collections::VecDeque;
use std::sync::Arc;

const BATCH_SIZE: usize = 1024;

struct LazyBlobFile {
    range: RowRange,
    file_name: String,
    path: String,
    file_size: i64,
    row_count: i64,
    sequence: i64,
    reader: Option<IndexedDedicatedReader>,
}

enum IndexedDedicatedReader {
    Blob(IndexedBlobReader),
    Video(IndexedVideoReader),
}

impl IndexedDedicatedReader {
    fn num_rows(&self) -> usize {
        match self {
            Self::Blob(reader) => reader.num_rows(),
            Self::Video(reader) => reader.num_rows(),
        }
    }
}

impl LazyBlobFile {
    async fn read_positions(
        &mut self,
        positions: &[usize],
        file_io: &FileIO,
        blob_as_descriptor: bool,
        limiter: &BlobReadLimiter,
        verify_crc: bool,
        field_kind: &BlobFieldKind,
    ) -> crate::Result<Vec<BlobReadValue>> {
        if self.reader.is_none() {
            let file_size = u64::try_from(self.file_size).map_err(|e| Error::DataInvalid {
                message: format!(
                    "Blob file '{}' has negative file size {}",
                    self.file_name, self.file_size
                ),
                source: Some(Box::new(e)),
            })?;
            // Metadata-only reads can also open an index. Release the slot
            // before reading values or yielding a batch to the merge.
            let _permit = limiter.acquire_request(&self.path, "index").await?;
            let input = file_io.new_input(&self.path)?;
            let reader = input.reader_with_size(file_size).await?;
            let reader = if self.file_name.to_ascii_lowercase().ends_with(".video") {
                if !matches!(field_kind, BlobFieldKind::Scalar) {
                    return Err(Error::DataInvalid {
                        message: "Video files require scalar BLOB fields".into(),
                        source: None,
                    });
                }
                IndexedDedicatedReader::Video(
                    IndexedVideoReader::open(&reader, file_size, self.path.clone()).await?,
                )
            } else {
                IndexedDedicatedReader::Blob(
                    IndexedBlobReader::open_with_parallelism(
                        Box::new(reader),
                        file_size,
                        self.path.clone(),
                        blob_as_descriptor,
                        limiter.parallelism(),
                    )
                    .await?
                    .with_crc_verification(verify_crc),
                )
            };
            let indexed_rows =
                i64::try_from(reader.num_rows()).map_err(|e| Error::DataInvalid {
                    message: format!(
                        "Blob file '{}' index row count {} exceeds i64",
                        self.file_name,
                        reader.num_rows()
                    ),
                    source: Some(Box::new(e)),
                })?;
            if indexed_rows != self.row_count {
                return Err(Error::DataInvalid {
                    message: format!(
                        "Blob file '{}' index contains {indexed_rows} rows but metadata declares {}",
                        self.file_name, self.row_count
                    ),
                    source: None,
                });
            }
            self.reader = Some(reader);
        }

        let reader = self
            .reader
            .as_ref()
            .expect("blob reader is initialized above");
        match reader {
            IndexedDedicatedReader::Video(reader) => reader.read_positions(positions),
            IndexedDedicatedReader::Blob(reader) => match field_kind {
                BlobFieldKind::Scalar => reader.read_positions(positions).await,
                BlobFieldKind::Array => reader.read_array_positions(positions).await,
                BlobFieldKind::Map(key_type) => {
                    reader.read_map_positions(positions, key_type).await
                }
            },
        }
    }

    fn release_reader(&mut self) {
        self.reader = None;
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn read(
    split: &DataSplit,
    bunch: BlobBunch,
    mut read_fields: Vec<DataField>,
    row_ranges: Option<Vec<RowRange>>,
    batch_size: Option<usize>,
    file_io: FileIO,
    blob_as_descriptor: bool,
    limiter: BlobReadLimiter,
    verify_crc: bool,
    anchor_deletion_vector: Option<DeletionVectorContext>,
) -> crate::Result<ArrowRecordBatchStream> {
    let output_schema = crate::arrow::build_target_arrow_schema(&read_fields)?;
    let sequence_index = read_fields
        .iter()
        .position(|f| f.id() == SEQUENCE_NUMBER_FIELD_ID);
    if let Some(index) = sequence_index {
        read_fields.remove(index);
    }
    let sequence_only = sequence_index.is_some() && read_fields.is_empty();
    if !sequence_only
        && (read_fields.len() != 1 || !read_fields[0].data_type().is_blob_file_field())
    {
        return Err(Error::DataInvalid {
            message:
                "Blob bunch should provide exactly one BLOB, ARRAY<BLOB>, or MAP<X, BLOB> field"
                    .to_string(),
            source: None,
        });
    }

    let target_schema = crate::arrow::build_target_arrow_schema(&read_fields)?;
    // For metadata-only reads the BLOB index distinguishes placeholders
    // from NULLs and values, even for arrays and maps. Skip payload I/O.
    let blob_as_descriptor = blob_as_descriptor || sequence_only;
    let field_kind = match read_fields.first().map(DataField::data_type) {
        None | Some(DataType::Blob(_)) => BlobFieldKind::Scalar,
        Some(DataType::Array(_)) => BlobFieldKind::Array,
        Some(DataType::Map(map)) => BlobFieldKind::Map(map.key_type().clone()),
        _ => unreachable!("validated as a blob file field"),
    };
    let batch_size = batch_size.unwrap_or(BATCH_SIZE).max(1);
    let split = split.clone();

    Ok(try_stream! {
        let expected_range = bunch.expected_range()?;
        let selected_ranges = selected_absolute_row_ranges_for_file(
            bunch.expected_first_row_id,
            bunch.expected_row_count,
            row_ranges.as_deref(),
            anchor_deletion_vector
                .as_ref()
                .map(|context| context.deletion_vector.as_ref()),
        )?
        .unwrap_or_else(|| vec![expected_range]);

        let mut sequence_groups = Vec::new();
        for files in bunch.into_sequence_groups() {
            let mut group = VecDeque::with_capacity(files.len());
            for file in files {
                let range = dedicated_file_row_range(&file)?;
                if !row_range_overlaps_any(&range, &selected_ranges) {
                    continue;
                }
                let path = split.data_file_path(&file);
                group.push_back(LazyBlobFile {
                    range,
                    file_name: file.file_name,
                    path,
                    file_size: file.file_size,
                    row_count: file.row_count,
                    sequence: file.max_sequence_number,
                    reader: None,
                });
            }
            if !group.is_empty() {
                sequence_groups.push(group);
            }
        }

        coalesce_disjoint_groups(&mut sequence_groups);

        let mut row_cursor = RowIdBatchCursor::new(selected_ranges, batch_size);
        while let Some(row_ids) = row_cursor.next_batch() {
            // Java's BlobFallbackRecordReader uses -1 when no version resolves the row.
            let mut sequences = sequence_index.map(|_| vec![-1; row_ids.len()]);
            let batch = resolve_batch(
                &mut sequence_groups,
                &row_ids,
                target_schema.clone(),
                &file_io,
                blob_as_descriptor,
                &limiter,
                verify_crc,
                &field_kind,
                sequences.as_deref_mut(),
            ).await?;
            yield match (sequence_index, sequences) {
                (Some(index), Some(values)) => super::insert_column_at(
                    batch, Arc::new(Int64Array::from(values)), index, &output_schema,
                )?,
                _ => batch,
            };
        }
    }
    .boxed())
}

// Disjoint files cannot compete for a row, even if they have different sequences.
// Keep the fallback reader so gaps and placeholders still resolve to NULL.
fn coalesce_disjoint_groups(groups: &mut Vec<VecDeque<LazyBlobFile>>) {
    if groups.len() <= 1 {
        return;
    }
    let mut ranges = groups
        .iter()
        .flatten()
        .map(|file| &file.range)
        .collect::<Vec<_>>();
    ranges.sort_unstable_by_key(|range| range.from());
    if ranges.windows(2).any(|pair| pair[0].to() >= pair[1].from()) {
        return;
    }
    let mut files = groups.drain(..).flatten().collect::<Vec<_>>();
    files.sort_unstable_by_key(|file| file.range.from());
    groups.push(files.into());
}

#[allow(clippy::too_many_arguments)]
async fn resolve_batch(
    sequence_groups: &mut [VecDeque<LazyBlobFile>],
    row_ids: &[i64],
    target_schema: Arc<arrow_schema::Schema>,
    file_io: &FileIO,
    blob_as_descriptor: bool,
    limiter: &BlobReadLimiter,
    verify_crc: bool,
    field_kind: &BlobFieldKind,
    mut sequences: Option<&mut [i64]>,
) -> crate::Result<RecordBatch> {
    let mut resolved = (0..row_ids.len())
        .map(|_| BlobReadValue::Placeholder)
        .collect::<Vec<_>>();
    let mut unresolved_count = resolved.len();
    let batch_from = row_ids[0];
    let batch_to = *row_ids.last().expect("row id batch is non-empty");

    for group in sequence_groups.iter_mut() {
        while group
            .front()
            .is_some_and(|file| file.range.to() < batch_from)
        {
            group.pop_front();
        }
    }

    // Groups are newest first. A missing row or placeholder leaves the row unresolved;
    // an explicit NULL or value stops fallback.
    for group in sequence_groups.iter_mut() {
        for file in group.iter_mut() {
            if unresolved_count == 0 || file.range.from() > batch_to {
                break;
            }

            let mut output_positions = Vec::new();
            let mut file_positions = Vec::new();
            for (output_position, row_id) in row_ids.iter().copied().enumerate() {
                if !matches!(&resolved[output_position], BlobReadValue::Placeholder) {
                    continue;
                }
                if row_id < file.range.from() || row_id > file.range.to() {
                    continue;
                }
                output_positions.push(output_position);
                file_positions.push(usize::try_from(row_id - file.range.from()).map_err(|e| {
                    Error::DataInvalid {
                        message: format!(
                            "Blob row id {row_id} cannot be represented as a file position"
                        ),
                        source: Some(Box::new(e)),
                    }
                })?);
            }

            if !file_positions.is_empty() {
                let values = file
                    .read_positions(
                        &file_positions,
                        file_io,
                        blob_as_descriptor,
                        limiter,
                        verify_crc,
                        field_kind,
                    )
                    .await?;
                for (output_position, value) in output_positions.into_iter().zip(values) {
                    if !matches!(&value, BlobReadValue::Placeholder) {
                        if let Some(sequences) = sequences.as_deref_mut() {
                            sequences[output_position] = file.sequence;
                        }
                        resolved[output_position] = value;
                        unresolved_count -= 1;
                    }
                }
            }

            if file.range.to() <= batch_to {
                file.release_reader();
            }
        }

        if unresolved_count == 0 {
            break;
        }
    }

    for group in sequence_groups.iter_mut() {
        while group
            .front()
            .is_some_and(|file| file.range.to() <= batch_to)
        {
            group.pop_front();
        }
    }

    if target_schema.fields().is_empty() {
        return Ok(RecordBatch::new_empty(target_schema));
    }
    match field_kind {
        BlobFieldKind::Scalar => build_blob_batch(&target_schema, resolved),
        BlobFieldKind::Array => build_blob_array_batch(&target_schema, resolved),
        BlobFieldKind::Map(key_type) => build_blob_map_batch(&target_schema, resolved, key_type),
    }
}

struct RowIdBatchCursor {
    ranges: Vec<RowRange>,
    range_index: usize,
    next_row_id: Option<i64>,
    batch_size: usize,
}

impl RowIdBatchCursor {
    fn new(ranges: Vec<RowRange>, batch_size: usize) -> Self {
        let next_row_id = ranges.first().map(RowRange::from);
        Self {
            ranges,
            range_index: 0,
            next_row_id,
            batch_size,
        }
    }

    fn next_batch(&mut self) -> Option<Vec<i64>> {
        let mut row_ids = Vec::with_capacity(self.batch_size);
        while row_ids.len() < self.batch_size {
            let Some(row_id) = self.next_row_id else {
                break;
            };
            row_ids.push(row_id);

            let range = &self.ranges[self.range_index];
            if row_id == range.to() {
                self.range_index += 1;
                self.next_row_id = self.ranges.get(self.range_index).map(RowRange::from);
            } else {
                self.next_row_id = Some(row_id + 1);
            }
        }
        (!row_ids.is_empty()).then_some(row_ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileRead;
    use crate::spec::{BlobType, DataType};
    use arrow_array::{Array, LargeBinaryArray};
    use bytes::Bytes;
    use std::ops::Range;
    use std::sync::Mutex;

    #[test]
    fn test_row_id_batch_cursor_honors_batch_size() {
        let mut cursor = RowIdBatchCursor::new(vec![RowRange::new(0, 4)], 2);

        assert_eq!(cursor.next_batch(), Some(vec![0, 1]));
        assert_eq!(cursor.next_batch(), Some(vec![2, 3]));
        assert_eq!(cursor.next_batch(), Some(vec![4]));
        assert_eq!(cursor.next_batch(), None);
    }

    #[allow(dead_code)]
    mod blob_test_utils {
        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/blob_test_utils.rs"));
    }

    use blob_test_utils::{build_blob_file_bytes_with_values, BlobFixtureValue};

    #[derive(Clone)]
    struct TrackingFileRead {
        bytes: Bytes,
        ranges: Arc<Mutex<Vec<Range<u64>>>>,
    }

    #[async_trait::async_trait]
    impl FileRead for TrackingFileRead {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.ranges.lock().unwrap().push(range.clone());
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }
    }

    async fn tracking_blob_file(
        file_name: &str,
        first_row_id: i64,
        values: &[BlobFixtureValue<'_>],
    ) -> (LazyBlobFile, Arc<Mutex<Vec<Range<u64>>>>) {
        let bytes = Bytes::from(build_blob_file_bytes_with_values(values));
        let file_size = bytes.len() as u64;
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let reader = IndexedBlobReader::open(
            Box::new(TrackingFileRead {
                bytes,
                ranges: ranges.clone(),
            }),
            file_size,
            file_name.to_string(),
            false,
        )
        .await
        .unwrap();
        ranges.lock().unwrap().clear();

        let last_row_id = first_row_id + i64::try_from(values.len()).unwrap() - 1;
        (
            LazyBlobFile {
                range: RowRange::new(first_row_id, last_row_id),
                file_name: file_name.to_string(),
                path: file_name.to_string(),
                file_size: i64::try_from(file_size).unwrap(),
                row_count: i64::try_from(values.len()).unwrap(),
                sequence: 1,
                reader: Some(IndexedDedicatedReader::Blob(reader)),
            },
            ranges,
        )
    }

    #[tokio::test]
    async fn test_disjoint_sequences_coalesce_and_read_in_row_order() {
        use BlobFixtureValue::Value;
        let mut groups = Vec::new();
        for i in (0..128).rev() {
            let (file, _) =
                tracking_blob_file(&format!("{i}.blob"), i * 2, &[Value(b"a"), Value(b"b")]).await;
            groups.push(VecDeque::from([file]));
        }
        coalesce_disjoint_groups(&mut groups);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].len(), 128);
        let schema = build_target_arrow_schema(&[DataField::new(
            0,
            "payload".to_string(),
            DataType::Blob(BlobType::new()),
        )])
        .unwrap();
        let file_io = crate::io::FileIOBuilder::new("file").build().unwrap();
        for i in 0..128 {
            let batch = resolve_batch(
                &mut groups,
                &[i * 2, i * 2 + 1],
                schema.clone(),
                &file_io,
                false,
                &BlobReadLimiter::with_parallelism(1),
                true,
                &BlobFieldKind::Scalar,
                None,
            )
            .await
            .unwrap();
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap();
            assert_eq!(values.value(0), b"a");
            assert_eq!(values.value(1), b"b");
        }
        assert!(groups[0].is_empty());
    }

    #[tokio::test]
    async fn test_disjoint_sequences_preserve_gaps_nulls_and_placeholders() {
        use BlobFixtureValue::{Null, Placeholder, Value};
        let (left, _) = tracking_blob_file("left.blob", 1, &[Value(b"left"), Placeholder]).await;
        let (right, _) = tracking_blob_file("right.blob", 5, &[Value(b"right"), Null]).await;
        let mut groups = vec![VecDeque::from([right]), VecDeque::from([left])];
        coalesce_disjoint_groups(&mut groups);
        assert_eq!(groups.len(), 1);
        let schema = build_target_arrow_schema(&[DataField::new(
            0,
            "payload".to_string(),
            DataType::Blob(BlobType::new()),
        )])
        .unwrap();
        let file_io = crate::io::FileIOBuilder::new("file").build().unwrap();
        let batch = resolve_batch(
            &mut groups,
            &[0, 1, 2, 4, 5, 6, 7],
            schema,
            &file_io,
            false,
            &BlobReadLimiter::with_parallelism(1),
            true,
            &BlobFieldKind::Scalar,
            None,
        )
        .await
        .unwrap();
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        assert_eq!(values.value(1), b"left");
        assert_eq!(values.value(4), b"right");
        for index in [0, 2, 3, 5, 6] {
            assert!(values.is_null(index));
        }
    }

    #[tokio::test]
    async fn test_lazy_blob_file_crc_configuration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.blob");
        let mut bytes = blob_test_utils::build_blob_file_bytes(&[Some(b"hello".as_slice())]);
        bytes[4] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();
        let file_io = crate::io::FileIOBuilder::new("file").build().unwrap();
        for verify_crc in [true, false] {
            let mut file = LazyBlobFile {
                range: RowRange::new(0, 0),
                file_name: "data.blob".to_string(),
                path: path.to_str().unwrap().to_string(),
                file_size: bytes.len() as i64,
                row_count: 1,
                sequence: 1,
                reader: None,
            };
            let result = file
                .read_positions(
                    &[0],
                    &file_io,
                    false,
                    &BlobReadLimiter::with_parallelism(1),
                    verify_crc,
                    &BlobFieldKind::Scalar,
                )
                .await;
            if verify_crc {
                assert!(
                    matches!(result, Err(Error::DataInvalid { message, .. }) if message.contains("CRC32 mismatch"))
                );
            } else {
                let values = result.unwrap();
                assert!(
                    matches!(&values[0], BlobReadValue::Value(value) if value.as_ref() == &bytes[4..9])
                );
            }
        }
    }

    #[tokio::test]
    async fn test_resolve_batch_skips_payloads_for_resolved_rows() {
        use BlobFixtureValue::{Null, Placeholder, Value};

        let (mut latest, latest_ranges) =
            tracking_blob_file("latest.blob", 0, &[Value(b"new-0"), Null, Placeholder]).await;
        let (mut older, older_ranges) = tracking_blob_file(
            "older.blob",
            0,
            &[
                Value(b"old-0"),
                Value(b"old-1"),
                Value(b"old-2"),
                Value(b"old-3"),
            ],
        )
        .await;
        let (oldest, oldest_ranges) = tracking_blob_file(
            "oldest.blob",
            0,
            &[
                Value(b"ancient-0"),
                Value(b"ancient-1"),
                Value(b"ancient-2"),
                Value(b"ancient-3"),
            ],
        )
        .await;
        let schema = build_target_arrow_schema(&[DataField::new(
            0,
            "payload".to_string(),
            DataType::Blob(BlobType::new()),
        )])
        .unwrap();

        latest.sequence = 3;
        older.sequence = 2;
        let mut sequences = [-1; 4];
        let mut groups = vec![
            VecDeque::from([latest]),
            VecDeque::from([older]),
            VecDeque::from([oldest]),
        ];
        coalesce_disjoint_groups(&mut groups);
        assert_eq!(groups.len(), 3);
        let file_io = crate::io::FileIOBuilder::new("file").build().unwrap();
        let batch = resolve_batch(
            &mut groups,
            &[0, 1, 2, 3],
            schema,
            &file_io,
            false,
            &BlobReadLimiter::new(),
            true,
            &BlobFieldKind::Scalar,
            Some(&mut sequences),
        )
        .await
        .unwrap();
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();

        assert_eq!(sequences, [3, 3, 2, 2]);
        assert_eq!(values.value(0), b"new-0");
        assert!(values.is_null(1));
        assert_eq!(values.value(2), b"old-2");
        assert_eq!(values.value(3), b"old-3");
        let blob_entry_overhead = 4 + 8 + 4;
        let latest_entry_end = (blob_entry_overhead + b"new-0".len()) as u64;
        assert_eq!(*latest_ranges.lock().unwrap(), vec![0..latest_entry_end]);

        let older_entry_length = (blob_entry_overhead + b"old-0".len()) as u64;
        assert_eq!(
            *older_ranges.lock().unwrap(),
            vec![2 * older_entry_length..4 * older_entry_length]
        );
        assert!(oldest_ranges.lock().unwrap().is_empty());
    }
}
