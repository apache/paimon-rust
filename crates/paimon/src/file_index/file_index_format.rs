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

use std::collections::{HashMap, HashSet};

use bytes::{BufMut, Bytes, BytesMut};
use indexmap::IndexMap;

use crate::{
    file_index::{
        file_index_reader::{EmptyFileIndexReader, FileIndexReader},
        file_indexer_factory::FileIndexerFactory,
    },
    io::{FileIO, FileRead, InputFile, OutputFile},
    spec::{DataField, DataType},
    Error,
};

const PREFIX_LENGTH: u64 = 12;
const V1_PREFIX_LENGTH: u64 = PREFIX_LENGTH + 4;
const V2_TRAILER_LENGTH: u64 = 12;
const V2_TAIL_MAGIC: &[u8; 8] = b"PAFIDX02";
const MIN_HEADER_LENGTH: usize = 24;

/// Marks the beginning of a file index file.
pub const MAGIC: u64 = 1493475289347502;

/// Marks an empty index payload.
pub const EMPTY_INDEX_FLAG: i32 = -1;

#[derive(Debug)]
struct IndexInfo<T = i32> {
    start_pos: T,
    length: T,
}

const V1: i32 = 1;
const V2: i32 = 2;

fn format_invalid(message: impl Into<String>) -> Error {
    Error::FileIndexFormatInvalid {
        message: message.into(),
    }
}

fn modified_utf8_len(value: &str) -> crate::Result<usize> {
    let mut len = 0usize;
    for unit in value.encode_utf16() {
        let encoded_len = if (0x0001..=0x007f).contains(&unit) {
            1
        } else if unit > 0x07ff {
            3
        } else {
            2
        };
        len = len
            .checked_add(encoded_len)
            .ok_or_else(|| format_invalid("modified UTF-8 length overflow"))?;
        if len > u16::MAX as usize {
            return Err(format_invalid(format!(
                "modified UTF-8 string is {len} bytes, exceeding the 65535-byte limit"
            )));
        }
    }
    Ok(len)
}

fn write_java_utf(buffer: &mut BytesMut, value: &str) -> crate::Result<()> {
    let encoded_len = modified_utf8_len(value)?;
    buffer.put_u16(encoded_len as u16);
    for unit in value.encode_utf16() {
        if (0x0001..=0x007f).contains(&unit) {
            buffer.put_u8(unit as u8);
        } else if unit > 0x07ff {
            buffer.put_u8(0xe0 | (unit >> 12) as u8);
            buffer.put_u8(0x80 | ((unit >> 6) & 0x3f) as u8);
            buffer.put_u8(0x80 | (unit & 0x3f) as u8);
        } else {
            buffer.put_u8(0xc0 | (unit >> 6) as u8);
            buffer.put_u8(0x80 | (unit & 0x3f) as u8);
        }
    }
    Ok(())
}

fn take_bytes<'a>(buffer: &mut &'a [u8], len: usize, field: &str) -> crate::Result<&'a [u8]> {
    if buffer.len() < len {
        return Err(format_invalid(format!(
            "truncated {field}: need {len} bytes, but only {} remain",
            buffer.len()
        )));
    }
    let (value, remaining) = buffer.split_at(len);
    *buffer = remaining;
    Ok(value)
}

fn read_u16(buffer: &mut &[u8], field: &str) -> crate::Result<u16> {
    Ok(u16::from_be_bytes(
        take_bytes(buffer, 2, field)?.try_into().unwrap(),
    ))
}

fn read_i32(buffer: &mut &[u8], field: &str) -> crate::Result<i32> {
    Ok(i32::from_be_bytes(
        take_bytes(buffer, 4, field)?.try_into().unwrap(),
    ))
}

fn read_u64(buffer: &mut &[u8], field: &str) -> crate::Result<u64> {
    Ok(u64::from_be_bytes(
        take_bytes(buffer, 8, field)?.try_into().unwrap(),
    ))
}

fn read_count(buffer: &mut &[u8], field: &str) -> crate::Result<usize> {
    let count = read_i32(buffer, field)?;
    usize::try_from(count).map_err(|_| format_invalid(format!("negative {field}: {count}")))
}

fn read_java_utf(buffer: &mut &[u8], field: &str) -> crate::Result<String> {
    let len = read_u16(buffer, &format!("{field} length"))? as usize;
    let bytes = take_bytes(buffer, len, field)?;
    let mut units = Vec::with_capacity(bytes.len());
    let mut offset = 0;

    while offset < bytes.len() {
        let first = bytes[offset];
        let (unit, width) = if first & 0x80 == 0 {
            (first as u16, 1)
        } else if first & 0xe0 == 0xc0 {
            if offset + 1 >= bytes.len() || bytes[offset + 1] & 0xc0 != 0x80 {
                return Err(format_invalid(format!("invalid modified UTF-8 in {field}")));
            }
            (
                (((first & 0x1f) as u16) << 6) | (bytes[offset + 1] & 0x3f) as u16,
                2,
            )
        } else if first & 0xf0 == 0xe0 {
            if offset + 2 >= bytes.len()
                || bytes[offset + 1] & 0xc0 != 0x80
                || bytes[offset + 2] & 0xc0 != 0x80
            {
                return Err(format_invalid(format!("invalid modified UTF-8 in {field}")));
            }
            (
                (((first & 0x0f) as u16) << 12)
                    | (((bytes[offset + 1] & 0x3f) as u16) << 6)
                    | (bytes[offset + 2] & 0x3f) as u16,
                3,
            )
        } else {
            return Err(format_invalid(format!("invalid modified UTF-8 in {field}")));
        };
        units.push(unit);
        offset += width;
    }

    String::from_utf16(&units)
        .map_err(|_| format_invalid(format!("invalid UTF-16 sequence in {field}")))
}

fn usize_to_i32(value: usize, field: &str) -> crate::Result<i32> {
    i32::try_from(value).map_err(|_| format_invalid(format!("{field} exceeds i32::MAX: {value}")))
}

/// File index file format. All columns and offsets are stored in the header.
///
/// ```text
///   _____________________________________    _____________________
/// ｜     magic    ｜version｜head length ｜
/// ｜-------------------------------------｜
/// ｜            column number            ｜
/// ｜-------------------------------------｜
/// ｜   column 1        ｜ index number   ｜
/// ｜-------------------------------------｜
/// ｜  index name 1 ｜start pos ｜length  ｜
/// ｜-------------------------------------｜
/// ｜  index name 2 ｜start pos ｜length  ｜
/// ｜-------------------------------------｜
/// ｜  index name 3 ｜start pos ｜length  ｜
/// ｜-------------------------------------｜            HEADER
/// ｜   column 2        ｜ index number   ｜
/// ｜-------------------------------------｜
/// ｜  index name 1 ｜start pos ｜length  ｜
/// ｜-------------------------------------｜
/// ｜  index name 2 ｜start pos ｜length  ｜
/// ｜-------------------------------------｜
/// ｜  index name 3 ｜start pos ｜length  ｜
/// ｜-------------------------------------｜
/// ｜                 ...                 ｜
/// ｜-------------------------------------｜
/// ｜                 ...                 ｜
/// ｜-------------------------------------｜
/// ｜  redundant length ｜redundant bytes ｜
/// ｜-------------------------------------｜    ---------------------
/// ｜                BODY                 ｜
/// ｜                BODY                 ｜
/// ｜                BODY                 ｜             BODY
/// ｜                BODY                 ｜
/// ｜_____________________________________｜    _____________________
///
/// - `magic`: 8 bytes long
/// - `version`: 4-byte integer
/// - `head length`: 4-byte integer
/// - `column number`: 4-byte integer
/// - `column x`: Java modified UTF-8 string (2-byte length + bytes)
/// - `index number`: 4-byte integer (number of index items below)
/// - `index name x`: Java modified UTF-8 string
/// - `start pos`: 4-byte integer
/// - `length`: 4-byte integer
/// - `redundant length`: 4-byte integer (for compatibility with future versions; content is zero in this version)
/// - `redundant bytes`: variable-length bytes (for compatibility with future versions; empty in this version)
/// - `BODY`: sequence of index data (concatenated index data for each column)
/// ```
///
/// `None` represents an empty index and is encoded with [`EMPTY_INDEX_FLAG`]. `Some(Bytes::new())`
/// represents a present index with a zero-length payload.
///
/// Implementation reference: <https://github.com/apache/paimon/blob/release-2.0/paimon-common/src/main/java/org/apache/paimon/fileindex/FileIndexFormat.java>
pub async fn write_column_indexes(
    path: &str,
    indexes: HashMap<String, HashMap<String, Option<Bytes>>>,
) -> crate::Result<OutputFile> {
    let file_io = FileIO::from_path(path)?.build()?;
    let output = file_io.new_output(path)?;
    output.write(serialize_column_indexes(indexes)?).await?;
    Ok(output)
}

/// Serialize the complete container, including its header, for either storage form.
pub(crate) fn serialize_column_indexes(
    indexes: HashMap<String, HashMap<String, Option<Bytes>>>,
) -> crate::Result<Bytes> {
    let mut body_info: HashMap<String, HashMap<String, IndexInfo>> = HashMap::new();
    let mut total_data_size = 0usize;

    for bytes_map in indexes.values() {
        for data in bytes_map.values().flatten() {
            if !data.is_empty() {
                total_data_size = total_data_size
                    .checked_add(data.len())
                    .ok_or_else(|| format_invalid("file index body length overflow"))?;
            }
        }
    }
    usize_to_i32(total_data_size, "file index body length")?;

    let mut body = BytesMut::with_capacity(total_data_size);

    for (column_name, bytes_map) in indexes {
        let inner_map = body_info.entry(column_name).or_default();
        for (index_name, data) in bytes_map {
            if let Some(data) = data {
                let start_pos = usize_to_i32(body.len(), "file index body offset")?;
                let length = usize_to_i32(data.len(), "file index entry length")?;
                body.extend_from_slice(&data);
                inner_map.insert(index_name, IndexInfo { start_pos, length });
            } else {
                inner_map.insert(
                    index_name,
                    IndexInfo {
                        start_pos: EMPTY_INDEX_FLAG,
                        length: 0,
                    },
                );
            }
        }
    }

    let head_length = calculate_head_length(&body_info)?;
    let head_length_i32 = usize_to_i32(head_length, "file index header length")?;
    let mut head_buffer = BytesMut::with_capacity(head_length);

    head_buffer.put_u64(MAGIC);
    head_buffer.put_i32(V1);
    head_buffer.put_i32(head_length_i32);
    head_buffer.put_i32(usize_to_i32(body_info.len(), "column count")?);

    for (column_name, index_info) in body_info {
        write_java_utf(&mut head_buffer, &column_name)?;
        head_buffer.put_i32(usize_to_i32(index_info.len(), "index count")?);
        for (index_name, IndexInfo { start_pos, length }) in index_info {
            write_java_utf(&mut head_buffer, &index_name)?;
            let adjusted_start = if start_pos == EMPTY_INDEX_FLAG {
                EMPTY_INDEX_FLAG
            } else {
                start_pos.checked_add(head_length_i32).ok_or_else(|| {
                    format_invalid(format!(
                        "file index offset exceeds i32::MAX: {start_pos} + {head_length_i32}"
                    ))
                })?
            };
            head_buffer.put_i32(adjusted_start);
            head_buffer.put_i32(length);
        }
    }

    head_buffer.put_i32(0);
    debug_assert_eq!(head_buffer.len(), head_length);

    head_buffer.extend_from_slice(&body);
    Ok(head_buffer.freeze())
}

fn calculate_head_length(
    body_info: &HashMap<String, HashMap<String, IndexInfo>>,
) -> crate::Result<usize> {
    let mut total_length = MIN_HEADER_LENGTH;

    for (column_name, index_info) in body_info {
        total_length = total_length
            .checked_add(2 + modified_utf8_len(column_name)?)
            .and_then(|length| length.checked_add(4))
            .ok_or_else(|| format_invalid("file index header length overflow"))?;

        for index_name in index_info.keys() {
            total_length = total_length
                .checked_add(2 + modified_utf8_len(index_name)?)
                .and_then(|length| length.checked_add(8))
                .ok_or_else(|| format_invalid("file index header length overflow"))?;
        }
    }

    usize_to_i32(total_length, "file index header length")?;
    Ok(total_length)
}

fn resolve_index_data_type(
    fields_by_name: &HashMap<&str, &DataType>,
    column_name: &str,
) -> crate::Result<DataType> {
    let nested_start = column_name.find('[').filter(|_| column_name.ends_with(']'));
    let field_name = nested_start
        .map(|index| &column_name[..index])
        .unwrap_or(column_name);
    let data_type = fields_by_name.get(field_name).copied().ok_or_else(|| {
        format_invalid(format!(
            "Column '{field_name}' for file index '{column_name}' was not found in schema"
        ))
    })?;

    match (nested_start, data_type) {
        (Some(_), DataType::Map(map_type)) => Ok(map_type.value_type().clone()),
        (Some(_), data_type) => Err(format_invalid(format!(
            "Nested file index '{column_name}' requires Map column '{field_name}', but found {data_type:?}"
        ))),
        (None, data_type) => Ok(data_type.clone()),
    }
}

type IndexDirectory = IndexMap<String, IndexMap<String, IndexInfo<i64>>>;

pub struct FileIndex {
    reader: Box<dyn FileRead>,
    header: IndexDirectory,
    pub(crate) file_size: u64,
}

impl FileIndex {
    /// Inspect the directory in file order without fetching any index payload.
    pub(crate) fn index_metas(&self) -> impl Iterator<Item = (&str, &str, i64, bool)> {
        self.header.iter().flat_map(|(column, entries)| {
            entries.iter().map(move |(kind, info)| {
                (
                    column.as_str(),
                    kind.as_str(),
                    info.length,
                    info.start_pos == i64::from(EMPTY_INDEX_FLAG),
                )
            })
        })
    }

    /// Constructs readers for the required columns described by this outer-format file.
    pub(crate) async fn create_index_readers(
        &self,
        fields: &[DataField],
        required_columns: &HashSet<String>,
    ) -> crate::Result<HashMap<String, Vec<Box<dyn FileIndexReader>>>> {
        let fields_by_name = fields
            .iter()
            .map(|field| (field.name(), field.data_type()))
            .collect::<HashMap<&str, &DataType>>();
        let mut readers = HashMap::with_capacity(required_columns.len());

        for column_name in required_columns {
            let Some(index_info) = self.header.get(column_name) else {
                continue;
            };
            let mut column_readers = Vec::with_capacity(index_info.len());
            for (identifier, info) in index_info {
                if !FileIndexerFactory::is_supported(identifier) {
                    continue;
                }
                if info.start_pos == i64::from(EMPTY_INDEX_FLAG) {
                    column_readers.push(Box::new(EmptyFileIndexReader) as Box<dyn FileIndexReader>);
                    continue;
                }

                let data_type = resolve_index_data_type(&fields_by_name, column_name)?;
                let serialized = self
                    .get_bytes_with_start_and_length(info)
                    .await?
                    .ok_or_else(|| {
                        format_invalid(format!(
                            "Non-empty file index '{identifier}' for column '{column_name}' had no payload"
                        ))
                    })?;
                column_readers.push(FileIndexerFactory::create_reader(
                    identifier, data_type, serialized,
                )?);
            }
            readers.insert(column_name.clone(), column_readers);
        }

        Ok(readers)
    }

    pub async fn get_column_index(
        &self,
        column_name: &str,
    ) -> crate::Result<HashMap<String, Option<Bytes>>> {
        if let Some(index_info) = self.header.get(column_name) {
            let mut result = HashMap::new();
            for (index_name, info) in index_info {
                let bytes = self.get_bytes_with_start_and_length(info).await?;
                result.insert(index_name.clone(), bytes);
            }
            Ok(result)
        } else {
            Err(Error::FileIndexFormatInvalid {
                message: format!("Column '{column_name}' not found in header"),
            })
        }
    }

    pub async fn get_index(
        &self,
    ) -> crate::Result<HashMap<String, HashMap<String, Option<Bytes>>>> {
        let mut result = HashMap::new();
        for (column_name, index_info) in self.header.iter() {
            let mut column_index = HashMap::new();
            for (index_name, info) in index_info {
                let bytes = self.get_bytes_with_start_and_length(info).await?;
                column_index.insert(index_name.clone(), bytes);
            }
            result.insert(column_name.clone(), column_index);
        }
        Ok(result)
    }

    async fn get_bytes_with_start_and_length(
        &self,
        index_info: &IndexInfo<i64>,
    ) -> crate::Result<Option<Bytes>> {
        if index_info.start_pos == i64::from(EMPTY_INDEX_FLAG) {
            return Ok(None);
        }
        let start = index_info.start_pos as u64;
        let end = start
            .checked_add(index_info.length as u64)
            .ok_or_else(|| format_invalid("file index range overflow"))?;
        self.reader.read(start..end).await.map(Some)
    }

    /// Read bytes from the index file at the specified position and length
    pub async fn read_bytes(&self, start: i64, length: i64) -> crate::Result<Bytes> {
        let start = u64::try_from(start)
            .map_err(|_| format_invalid(format!("negative read offset: {start}")))?;
        let length = u64::try_from(length)
            .map_err(|_| format_invalid(format!("negative read length: {length}")))?;
        let end = start
            .checked_add(length)
            .ok_or_else(|| format_invalid("file index read range overflow"))?;
        self.reader.read(start..end).await
    }
}

pub struct FileIndexFormatReader {
    reader: Box<dyn FileRead>,
    file_size: u64,
}

pub(crate) enum FileIndexReadMode {
    ForEvaluation,
    MetadataOnly,
}

impl FileIndexFormatReader {
    pub async fn get_file_index(input_file: InputFile) -> crate::Result<FileIndex> {
        Self::read_file(input_file, FileIndexReadMode::ForEvaluation).await
    }

    pub(super) async fn read_file(
        input_file: InputFile,
        mode: FileIndexReadMode,
    ) -> crate::Result<FileIndex> {
        let reader = input_file.reader().await?;
        let file_size = input_file.metadata().await?.size;
        Self::get_file_index_from_reader(Box::new(reader), file_size, mode).await
    }

    pub(crate) async fn get_file_index_from_bytes(bytes: Bytes) -> crate::Result<FileIndex> {
        let file_size = u64::try_from(bytes.len())
            .map_err(|_| format_invalid("embedded file index is too large"))?;
        Self::get_file_index_from_reader(
            Box::new(BytesFileRead(bytes)),
            file_size,
            FileIndexReadMode::MetadataOnly,
        )
        .await
    }

    async fn get_file_index_from_reader(
        reader: Box<dyn FileRead>,
        file_size: u64,
        mode: FileIndexReadMode,
    ) -> crate::Result<FileIndex> {
        let file_reader = Self { reader, file_size };
        let header = file_reader.read_header(mode).await?;
        Ok(FileIndex {
            header,
            reader: file_reader.reader,
            file_size,
        })
    }

    async fn read_header(&self, mode: FileIndexReadMode) -> crate::Result<IndexDirectory> {
        if self.file_size < PREFIX_LENGTH {
            return Err(format_invalid("truncated file index prefix"));
        }
        // Fetch the V1 header length with the version for evaluation. Those four
        // bytes may be V2 payload, so metadata-only reads stop at the version.
        let prefix_end = match mode {
            FileIndexReadMode::ForEvaluation => self.file_size.min(V1_PREFIX_LENGTH),
            FileIndexReadMode::MetadataOnly => PREFIX_LENGTH,
        };
        let prefix = self.read_exact_range(0, prefix_end, "prefix").await?;
        let mut prefix = prefix.as_ref();
        let magic = read_u64(&mut prefix, "magic")?;
        if magic != MAGIC {
            return Err(format_invalid(format!(
                "expected magic {MAGIC}, but found {magic}"
            )));
        }

        // V1 stores the directory before the payload. V2 streams the payload
        // first, with 64-bit ranges in a footer located by a fixed trailer.
        let version = read_i32(&mut prefix, "version")?;
        let (directory, payload) = match version {
            V1 => {
                if self.file_size < MIN_HEADER_LENGTH as u64 {
                    return Err(format_invalid("truncated V1 file index header"));
                }
                let size;
                if prefix_end < V1_PREFIX_LENGTH {
                    size = self
                        .read_exact_range(PREFIX_LENGTH, V1_PREFIX_LENGTH, "header length")
                        .await?;
                    prefix = size.as_ref();
                }
                let end = read_count(&mut prefix, "header length")? as u64;
                if !(MIN_HEADER_LENGTH as u64..=self.file_size).contains(&end) {
                    return Err(format_invalid(format!("invalid V1 header length {end}")));
                }
                (V1_PREFIX_LENGTH..end, end..self.file_size)
            }
            V2 => {
                let end = self
                    .file_size
                    .checked_sub(V2_TRAILER_LENGTH)
                    .filter(|end| *end >= PREFIX_LENGTH + 4)
                    .ok_or_else(|| format_invalid("truncated V2 file index trailer"))?;
                let tail = self
                    .read_exact_range(end, self.file_size, "trailer")
                    .await?;
                let mut tail = tail.as_ref();
                let size = read_count(&mut tail, "footer length")? as u64;
                if tail != V2_TAIL_MAGIC {
                    return Err(format_invalid("invalid V2 file index tail magic"));
                }
                if size < 4 || size > end - PREFIX_LENGTH {
                    return Err(format_invalid(format!("invalid V2 footer length {size}")));
                }
                let start = end - size;
                (start..end, PREFIX_LENGTH..start)
            }
            _ => {
                return Err(format_invalid(format!(
                    "unsupported file index version {version}"
                )))
            }
        };
        let encoded = self
            .read_exact_range(directory.start, directory.end, "directory")
            .await?;
        let mut buffer = encoded.as_ref();
        let read_position = |buffer: &mut &[u8], field: &str| -> crate::Result<i64> {
            if version == V2 {
                Ok(i64::from_be_bytes(
                    take_bytes(buffer, 8, field)?.try_into().unwrap(),
                ))
            } else {
                read_i32(buffer, field).map(i64::from)
            }
        };
        let mut header = IndexDirectory::new();
        for _ in 0..read_count(&mut buffer, "column count")? {
            let column = read_java_utf(&mut buffer, "column name")?;
            let entries = header.entry(column.clone()).or_default();
            for _ in 0..read_count(&mut buffer, "index count")? {
                let name = read_java_utf(&mut buffer, "index name")?;
                let start_pos = read_position(&mut buffer, "index start position")?;
                let length = read_position(&mut buffer, "index length")?;
                Self::validate_index_range(start_pos, length, payload.start, payload.end)?;
                if entries
                    .insert(name.clone(), IndexInfo { start_pos, length })
                    .is_some()
                {
                    return Err(format_invalid(format!(
                        "duplicate index '{name}' for column '{column}'"
                    )));
                }
            }
        }

        if version == V1 {
            let redundant_length = read_count(&mut buffer, "redundant length")?;
            take_bytes(&mut buffer, redundant_length, "redundant bytes")?;
        }
        if !buffer.is_empty() {
            return Err(format_invalid("trailing bytes in the file index directory"));
        }
        Ok(header)
    }

    async fn read_exact_range(&self, start: u64, end: u64, field: &str) -> crate::Result<Bytes> {
        let length = end
            .checked_sub(start)
            .ok_or_else(|| format_invalid(format!("invalid {field} range: {start}..{end}")))?;
        let expected = usize::try_from(length)
            .map_err(|_| format_invalid(format!("{field} range is too large")))?;
        let bytes = self.reader.read(start..end).await?;
        if bytes.len() != expected {
            return Err(format_invalid(format!(
                "truncated {field}: need {expected} bytes, but read {}",
                bytes.len()
            )));
        }
        Ok(bytes)
    }

    fn validate_index_range(
        start_pos: i64,
        length: i64,
        payload_start: u64,
        payload_end: u64,
    ) -> crate::Result<()> {
        if start_pos == i64::from(EMPTY_INDEX_FLAG) {
            if length == 0 {
                return Ok(());
            }
            return Err(format_invalid(format!(
                "empty index has non-zero length {length}"
            )));
        }
        if start_pos < 0 {
            return Err(format_invalid(format!(
                "negative index start position: {start_pos}"
            )));
        }
        if length < 0 {
            return Err(format_invalid(format!("negative index length: {length}")));
        }

        let start = start_pos as u64;
        if start < payload_start {
            return Err(format_invalid(format!(
                "index start position {start} overlaps header ending at {payload_start}"
            )));
        }
        let end = start
            .checked_add(length as u64)
            .ok_or_else(|| format_invalid("file index range overflow"))?;
        if end > payload_end {
            return Err(format_invalid(format!(
                "index range {start}..{end} exceeds payload end {payload_end}"
            )));
        }
        Ok(())
    }
}

struct BytesFileRead(Bytes);

#[async_trait::async_trait]
impl FileRead for BytesFileRead {
    async fn read(&self, range: std::ops::Range<u64>) -> crate::Result<Bytes> {
        let start = usize::try_from(range.start)
            .map_err(|_| format_invalid("embedded file index range start is too large"))?;
        let end = usize::try_from(range.end)
            .map_err(|_| format_invalid("embedded file index range end is too large"))?;
        if start > end || end > self.0.len() {
            return Err(format_invalid(format!(
                "embedded file index range {}..{} exceeds byte length {}",
                range.start,
                range.end,
                self.0.len()
            )));
        }
        Ok(self.0.slice(start..end))
    }
}

#[cfg(test)]
mod file_index_format_tests {

    use super::*;
    use bytes::{Bytes, BytesMut};
    use std::collections::{HashMap, HashSet};
    use std::ops::Range;
    use std::sync::{Arc, Mutex};

    use crate::common::Options;
    use crate::file_index::file_index_predicate::FileIndexPredicate;
    use crate::file_index::file_index_result::FileIndexResult;
    use crate::file_index::file_indexer_factory::{
        FileIndexerFactory, BITMAP_INDEX, BLOOM_FILTER_INDEX,
    };
    use crate::spec::{
        BigIntType, Datum, IntType, MapType, Predicate, PredicateBuilder, PredicateOperator,
        VarCharType,
    };

    const JAVA_V1_SIMPLE: &str = concat!(
        "00054e4ed01a35ae000000010000002a0000000100016100000001000162",
        "0000002a0000000300000000010203"
    );
    const JAVA_V1_SEMANTIC: &str = concat!(
        "00054e4ed01a35ae000000010000005200000001000963c080eda0bdedba80",
        "000000030005656d707479ffffffff0000000000047a65726f000000520000",
        "000000046461746100000052000000010000000041"
    );
    const JAVA_V1_UNICODE: &str = concat!(
        "00054e4ed01a35ae000000010000003500000001000963c080eda0bdedba80",
        "0000000100046461746100000035000000010000000041"
    );

    async fn write_fixture(path: &str, bytes: Vec<u8>) -> crate::Result<InputFile> {
        let file_io = FileIO::from_path(path)?.build()?;
        let output = file_io.new_output(path)?;
        output.write(Bytes::from(bytes)).await?;
        Ok(output.to_input_file())
    }

    struct TrackingFileRead {
        data: Bytes,
        ranges: Arc<Mutex<Vec<Range<u64>>>>,
    }

    #[async_trait::async_trait]
    impl FileRead for TrackingFileRead {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.ranges.lock().unwrap().push(range.clone());
            Ok(self.data.slice(range.start as usize..range.end as usize))
        }
    }

    #[tokio::test]
    async fn v1_query_reads_the_header_in_two_ranges() -> crate::Result<()> {
        let data = Bytes::from(hex::decode(JAVA_V1_SIMPLE).unwrap());
        let size = data.len() as u64;
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let reader = TrackingFileRead {
            data,
            ranges: Arc::clone(&ranges),
        };
        FileIndexFormatReader::get_file_index_from_reader(
            Box::new(reader),
            size,
            FileIndexReadMode::ForEvaluation,
        )
        .await?;
        assert_eq!(*ranges.lock().unwrap(), vec![0..16, 16..42]);
        Ok(())
    }

    // Java FileIndexFormatV2 wrote the same index payloads used by
    // PyPaimon's FileIndexesTable interoperability tests.
    const JAVA_V2: &str = concat!(
        "00054e4ed01a35ae00000002010203040500000002",
        "000269640000000200066269746d6170000000000000000c0000000000000003",
        "000c626c6f6f6d2d66696c746572000000000000000f0000000000000002",
        "0009e58897eda0bdedb9820000000200066269746d6170ffffffffffffffff0000000000000000",
        "0006637573746f6d00000000000000110000000000000000000000815041464944583032"
    );

    #[tokio::test]
    async fn java_directories_need_no_payload_reads() -> crate::Result<()> {
        for (fixture, payload) in [(JAVA_V1_SIMPLE, 42..45), (JAVA_V2, 12..17)] {
            let data = Bytes::from(hex::decode(fixture).unwrap());
            let size = data.len() as u64;
            let ranges = Arc::new(Mutex::new(Vec::new()));
            let reader = TrackingFileRead {
                data,
                ranges: ranges.clone(),
            };
            let index = FileIndexFormatReader::get_file_index_from_reader(
                Box::new(reader),
                size,
                FileIndexReadMode::MetadataOnly,
            )
            .await?;
            assert!(ranges
                .lock()
                .unwrap()
                .iter()
                .all(|range| range.end <= payload.start || range.start >= payload.end));
            if fixture == JAVA_V2 {
                assert_eq!(
                    index.index_metas().collect::<Vec<_>>(),
                    vec![
                        ("id", "bitmap", 3, false),
                        ("id", "bloom-filter", 2, false),
                        ("列🙂", "bitmap", 0, true),
                        ("列🙂", "custom", 0, false),
                    ]
                );
                let entries = index.get_column_index("id").await?;
                assert_eq!(entries["bitmap"].as_deref(), Some(&[1, 2, 3][..]));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn reject_invalid_v2_footer_and_payload_ranges() {
        let valid = hex::decode(JAVA_V2).unwrap();
        for offset in [valid.len() - 1, valid.len() - 12, 37, 45] {
            let mut invalid = valid.clone();
            invalid[offset] ^= 0x80;
            assert!(matches!(
                FileIndexFormatReader::get_file_index_from_bytes(invalid.into()).await,
                Err(Error::FileIndexFormatInvalid { .. })
            ));
        }
    }

    #[test]
    fn test_resolve_index_data_type_matches_java_nested_name_rules() {
        let value_type = DataType::BigInt(BigIntType::new());
        let map_type = DataType::Map(MapType::new(
            DataType::VarChar(VarCharType::new(20).unwrap()),
            value_type.clone(),
        ));
        let exact_unclosed_type = DataType::Int(IntType::new());
        let plain_type = DataType::Int(IntType::new());
        let fields_by_name = HashMap::from([
            ("metrics", &map_type),
            ("metrics[k", &exact_unclosed_type),
            ("plain", &plain_type),
        ]);

        assert_eq!(
            resolve_index_data_type(&fields_by_name, "metrics[k]").unwrap(),
            value_type
        );
        assert_eq!(
            resolve_index_data_type(&fields_by_name, "metrics[k").unwrap(),
            exact_unclosed_type
        );
        assert!(matches!(
            resolve_index_data_type(&fields_by_name, "metrics[k][nested]"),
            Ok(DataType::BigInt(_))
        ));
        assert!(matches!(
            resolve_index_data_type(&fields_by_name, "metrics[k][nested"),
            Err(Error::FileIndexFormatInvalid { .. })
        ));
        assert!(matches!(
            resolve_index_data_type(&fields_by_name, "plain[k]"),
            Err(Error::FileIndexFormatInvalid { .. })
        ));
    }

    #[tokio::test]
    async fn test_composition_reads_only_required_column_payloads() -> crate::Result<()> {
        let data_type = DataType::Int(IntType::new());
        let mut writer =
            FileIndexerFactory::create_writer(BITMAP_INDEX, data_type.clone(), &Options::new())?;
        writer.write(Some(&Datum::Int(1)))?;
        let required_payload = writer.serialized_bytes()?;
        let unrelated_payload = Bytes::from(vec![0; 1024]);
        let required_end = required_payload.len() as u64;
        let unrelated_end = required_end + unrelated_payload.len() as u64;
        let mut data = BytesMut::with_capacity(unrelated_end as usize);
        data.extend_from_slice(&required_payload);
        data.extend_from_slice(&unrelated_payload);
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let file_index = FileIndex {
            file_size: 0,
            reader: Box::new(TrackingFileRead {
                data: data.freeze(),
                ranges: Arc::clone(&ranges),
            }),
            header: IndexMap::from([
                (
                    "required".to_string(),
                    IndexMap::from([(
                        BITMAP_INDEX.to_string(),
                        IndexInfo {
                            start_pos: 0,
                            length: required_end as i64,
                        },
                    )]),
                ),
                (
                    "unrelated".to_string(),
                    IndexMap::from([(
                        "unknown".to_string(),
                        IndexInfo {
                            start_pos: required_end as i64,
                            length: unrelated_payload.len() as i64,
                        },
                    )]),
                ),
            ]),
        };
        let fields = [DataField::new(0, "required".to_string(), data_type)];
        let required_columns = HashSet::from(["required".to_string()]);

        let readers = file_index
            .create_index_readers(&fields, &required_columns)
            .await?;

        assert_eq!(readers.len(), 1);
        assert_eq!(readers["required"].len(), 1);
        assert_eq!(*ranges.lock().unwrap(), vec![0..required_end]);
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_matches_java_v1_bytes() -> crate::Result<()> {
        let indexes = HashMap::from([(
            "a".to_string(),
            HashMap::from([("b".to_string(), Some(Bytes::from_static(&[1, 2, 3])))]),
        )]);

        let output = write_column_indexes("memory:/tmp/java_v1_writer", indexes).await?;
        let actual = output.to_input_file().read().await?;

        assert_eq!(actual.as_ref(), hex::decode(JAVA_V1_SIMPLE).unwrap());
        Ok(())
    }

    #[tokio::test]
    async fn test_embedded_bytes_reader_matches_sidecar_reader() -> crate::Result<()> {
        let fields = [DataField::new(
            0,
            "a".to_string(),
            DataType::Int(IntType::new()),
        )];
        let mut writer = FileIndexerFactory::create_writer(
            BITMAP_INDEX,
            fields[0].data_type().clone(),
            &Options::new(),
        )?;
        for value in [Datum::Int(1), Datum::Int(2), Datum::Int(1)] {
            writer.write(Some(&value))?;
        }
        let indexes = HashMap::from([(
            "a".to_string(),
            HashMap::from([(BITMAP_INDEX.to_string(), Some(writer.serialized_bytes()?))]),
        )]);
        let output = write_column_indexes("memory:/tmp/embedded_file_index", indexes).await?;
        let bytes = output.clone().to_input_file().read().await?;
        let sidecar = FileIndexFormatReader::get_file_index(output.to_input_file()).await?;
        let embedded = FileIndexFormatReader::get_file_index_from_bytes(bytes).await?;
        let required_columns = HashSet::from(["a".to_string()]);
        let predicate = PredicateBuilder::new(&fields).equal("a", Datum::Int(1))?;

        let sidecar_result = FileIndexPredicate::new(
            sidecar
                .create_index_readers(&fields, &required_columns)
                .await?,
        )
        .evaluate(&predicate);
        let embedded_result = FileIndexPredicate::new(
            embedded
                .create_index_readers(&fields, &required_columns)
                .await?,
        )
        .evaluate(&predicate);

        assert_eq!(embedded_result, sidecar_result);
        assert_eq!(
            embedded_result,
            FileIndexResult::Selection([0_u32, 2].into_iter().collect())
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_matches_java_modified_utf8_bytes() -> crate::Result<()> {
        let indexes = HashMap::from([(
            "c\0🚀".to_string(),
            HashMap::from([("data".to_string(), Some(Bytes::from_static(&[65])))]),
        )]);

        let output = write_column_indexes("memory:/tmp/java_v1_unicode_writer", indexes).await?;
        let actual = output.to_input_file().read().await?;

        assert_eq!(actual.as_ref(), hex::decode(JAVA_V1_UNICODE).unwrap());
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_reads_java_v1_bytes() -> crate::Result<()> {
        let input = write_fixture(
            "memory:/tmp/java_v1_reader",
            hex::decode(JAVA_V1_SIMPLE).unwrap(),
        )
        .await?;

        let reader = FileIndexFormatReader::get_file_index(input).await?;
        let indexes = reader.get_column_index("a").await?;

        assert_eq!(
            indexes.get("b"),
            Some(&Some(Bytes::from_static(&[1, 2, 3])))
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_decodes_java_modified_utf8_and_empty_ranges() -> crate::Result<()> {
        let input = write_fixture(
            "memory:/tmp/java_v1_semantic",
            hex::decode(JAVA_V1_SEMANTIC).unwrap(),
        )
        .await?;

        let reader = FileIndexFormatReader::get_file_index(input).await?;
        let indexes = reader.get_column_index("c\0🚀").await?;

        assert_eq!(indexes.get("empty"), Some(&None));
        assert_eq!(indexes.get("zero"), Some(&Some(Bytes::new())));
        assert_eq!(indexes.get("data"), Some(&Some(Bytes::from_static(&[65]))));
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_rejects_every_truncated_prefix_without_panicking() -> crate::Result<()> {
        let bytes = hex::decode(JAVA_V1_SEMANTIC).unwrap();
        for len in 0..bytes.len() {
            let input = write_fixture(
                &format!("memory:/tmp/truncated_file_index_{len}"),
                bytes[..len].to_vec(),
            )
            .await?;

            let error = match FileIndexFormatReader::get_file_index(input).await {
                Ok(_) => panic!("truncated prefix of {len} bytes must fail"),
                Err(error) => error,
            };
            assert!(matches!(error, Error::FileIndexFormatInvalid { .. }));
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_rejects_malformed_java_v1_headers() -> crate::Result<()> {
        let valid = hex::decode(JAVA_V1_SIMPLE).unwrap();
        let mut cases = Vec::new();

        let mut bytes = valid.clone();
        bytes[12..16].copy_from_slice(&23i32.to_be_bytes());
        cases.push(("short_header_length", bytes));

        let mut bytes = valid.clone();
        bytes[12..16].copy_from_slice(&46i32.to_be_bytes());
        cases.push(("header_exceeds_file", bytes));

        let mut bytes = valid.clone();
        bytes[16..20].copy_from_slice(&(-1i32).to_be_bytes());
        cases.push(("negative_column_count", bytes));

        let mut bytes = valid.clone();
        bytes[23..27].copy_from_slice(&(-1i32).to_be_bytes());
        cases.push(("negative_index_count", bytes));

        let mut bytes = valid.clone();
        bytes[22] = 0x80;
        cases.push(("invalid_modified_utf8", bytes));

        let mut bytes = valid.clone();
        bytes[30..34].copy_from_slice(&(-2i32).to_be_bytes());
        cases.push(("negative_index_start", bytes));

        let mut bytes = valid.clone();
        bytes[34..38].copy_from_slice(&(-1i32).to_be_bytes());
        cases.push(("negative_index_length", bytes));

        let mut bytes = valid.clone();
        bytes[30..34].copy_from_slice(&EMPTY_INDEX_FLAG.to_be_bytes());
        bytes[34..38].copy_from_slice(&1i32.to_be_bytes());
        cases.push(("non_empty_sentinel", bytes));

        let mut bytes = valid.clone();
        bytes[30..34].copy_from_slice(&41i32.to_be_bytes());
        cases.push(("range_overlaps_header", bytes));

        let mut bytes = valid.clone();
        bytes[34..38].copy_from_slice(&4i32.to_be_bytes());
        cases.push(("range_exceeds_file", bytes));

        let mut bytes = valid;
        bytes[38..42].copy_from_slice(&1i32.to_be_bytes());
        cases.push(("missing_redundant_byte", bytes));

        for (name, bytes) in cases {
            let input = write_fixture(&format!("memory:/tmp/{name}"), bytes).await?;
            let error = match FileIndexFormatReader::get_file_index(input).await {
                Ok(_) => panic!("malformed case {name} must fail"),
                Err(error) => error,
            };
            assert!(matches!(error, Error::FileIndexFormatInvalid { .. }));
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_large_header_round_trip() -> crate::Result<()> {
        let mut column_indexes = HashMap::new();
        for index in 0..18 {
            let name = format!("{index:02}{}", "x".repeat(59_998));
            column_indexes.insert(name, Some(Bytes::from(vec![index as u8])));
        }
        let expected = column_indexes.clone();
        let indexes = HashMap::from([("column".to_string(), column_indexes)]);

        let output = write_column_indexes("memory:/tmp/large_header", indexes).await?;
        let raw = output.clone().to_input_file().read().await?;
        assert!(i32::from_be_bytes(raw[12..16].try_into().unwrap()) > 1024 * 1024);

        let reader = FileIndexFormatReader::get_file_index(output.to_input_file()).await?;
        assert_eq!(reader.get_column_index("column").await?, expected);
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_rejects_overlong_modified_utf8_name() {
        let indexes =
            HashMap::from([("x".repeat(65_536), HashMap::<String, Option<Bytes>>::new())]);

        let error = match write_column_indexes("memory:/tmp/overlong_name", indexes).await {
            Ok(_) => panic!("overlong name must fail"),
            Err(error) => error,
        };

        assert!(matches!(error, Error::FileIndexFormatInvalid { .. }));
    }

    #[tokio::test]
    async fn test_single_column_single_index() -> crate::Result<()> {
        let path = "memory:/tmp/test_single_column_single_index";

        let mut indexes = HashMap::new();
        let mut index_map = HashMap::new();
        index_map.insert("index1".to_string(), Some(Bytes::from("sample_data")));
        indexes.insert("column111".to_string(), index_map);

        let output = write_column_indexes(path, indexes.clone()).await?;

        let input = output.to_input_file();

        let reader = FileIndexFormatReader::get_file_index(input).await?;
        let column_data = reader.get_column_index("column111").await?;
        assert_eq!(
            column_data.get("index1").unwrap(),
            &Some(Bytes::from("sample_data"))
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_multiple_columns_multiple_indexes() -> crate::Result<()> {
        let path = "memory:/tmp/test_multiple_columns_multiple_indexes";

        let mut indexes = HashMap::new();
        for col_num in 1..5 {
            let column_name = format!("column{col_num}");
            let mut index_map = HashMap::new();
            for idx_num in 1..5 {
                index_map.insert(
                    format!("index{idx_num}"),
                    Some(random_bytes(100 + col_num * idx_num)),
                );
            }
            indexes.insert(column_name, index_map);
        }

        let output = write_column_indexes(path, indexes.clone()).await?;

        let input = output.to_input_file();

        let reader = FileIndexFormatReader::get_file_index(input).await?;
        for (column, index_map) in indexes {
            let column_data = reader.get_column_index(&column).await?;
            for (index_name, expected_data) in index_map {
                assert_eq!(column_data.get(&index_name).unwrap(), &expected_data);
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_empty_file_index() -> crate::Result<()> {
        let path = "memory:/tmp/test_empty_file_index";

        let mut indexes = HashMap::new();
        let mut a_index = HashMap::new();
        a_index.insert("b".to_string(), None);
        a_index.insert("c".to_string(), Some(Bytes::new()));
        indexes.insert("a".to_string(), a_index);

        let output = write_column_indexes(path, indexes.clone()).await?;

        let input = output.to_input_file();

        let reader = FileIndexFormatReader::get_file_index(input).await?;

        let column_indexes = reader.get_column_index("a").await?;
        assert_eq!(column_indexes.len(), 2);
        assert_eq!(column_indexes.get("b"), Some(&None));
        assert_eq!(column_indexes.get("c"), Some(&Some(Bytes::new())));

        Ok(())
    }

    #[tokio::test]
    async fn test_outer_format_builds_grouped_readers_and_evaluates_predicates() -> crate::Result<()>
    {
        let fields = vec![
            DataField::new(0, "a".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "b".to_string(), DataType::BigInt(BigIntType::new())),
            DataField::new(2, "empty".to_string(), DataType::Int(IntType::new())),
        ];

        let mut bloom_options = Options::new();
        bloom_options.set("items", "10");
        bloom_options.set("fpp", "0.1");

        let mut bitmap = FileIndexerFactory::create_writer(
            BITMAP_INDEX,
            fields[0].data_type().clone(),
            &Options::new(),
        )?;
        let mut bloom = FileIndexerFactory::create_writer(
            BLOOM_FILTER_INDEX,
            fields[0].data_type().clone(),
            &bloom_options,
        )?;
        for value in [
            Some(Datum::Int(1)),
            Some(Datum::Int(2)),
            None,
            Some(Datum::Int(1)),
        ] {
            bitmap.write(value.as_ref())?;
            bloom.write(value.as_ref())?;
        }

        let mut b_bloom = FileIndexerFactory::create_writer(
            BLOOM_FILTER_INDEX,
            fields[1].data_type().clone(),
            &bloom_options,
        )?;
        b_bloom.write(Some(&Datum::Long(42)))?;

        let indexes = HashMap::from([
            (
                "a".to_string(),
                HashMap::from([
                    (BITMAP_INDEX.to_string(), Some(bitmap.serialized_bytes()?)),
                    (
                        BLOOM_FILTER_INDEX.to_string(),
                        Some(bloom.serialized_bytes()?),
                    ),
                ]),
            ),
            (
                "b".to_string(),
                HashMap::from([(
                    BLOOM_FILTER_INDEX.to_string(),
                    Some(b_bloom.serialized_bytes()?),
                )]),
            ),
            (
                "empty".to_string(),
                HashMap::from([("unregistered-empty-index".to_string(), None)]),
            ),
        ]);

        let output = write_column_indexes("memory:/tmp/composed_file_indexes", indexes).await?;
        let file_index = FileIndexFormatReader::get_file_index(output.to_input_file()).await?;
        let required_columns =
            HashSet::from(["a".to_string(), "b".to_string(), "empty".to_string()]);
        let readers = file_index
            .create_index_readers(&fields, &required_columns)
            .await?;
        assert_eq!(readers.len(), 3);
        assert_eq!(readers["a"].len(), 2);
        assert_eq!(readers["b"].len(), 1);
        assert!(readers["empty"].is_empty());

        let predicate = FileIndexPredicate::new(readers);
        let builder = PredicateBuilder::new(&fields);
        assert_eq!(
            predicate.evaluate(&builder.equal("a", Datum::Int(1))?),
            FileIndexResult::Selection([0_u32, 3].into_iter().collect())
        );
        assert_eq!(
            predicate.evaluate(&builder.equal("b", Datum::Long(43))?),
            FileIndexResult::Skip
        );
        assert_eq!(
            predicate.evaluate(&builder.equal("empty", Datum::Int(1))?),
            FileIndexResult::Remain
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_outer_format_uses_map_value_type_for_nested_index() -> crate::Result<()> {
        let value_type = DataType::BigInt(BigIntType::new());
        let fields = [DataField::new(
            0,
            "metrics".to_string(),
            DataType::Map(MapType::new(
                DataType::VarChar(VarCharType::new(20).unwrap()),
                value_type.clone(),
            )),
        )];
        let mut bloom_options = Options::new();
        bloom_options.set("items", "10");
        bloom_options.set("fpp", "0.1");
        let mut bitmap =
            FileIndexerFactory::create_writer(BITMAP_INDEX, value_type.clone(), &Options::new())?;
        let mut bloom = FileIndexerFactory::create_writer(
            BLOOM_FILTER_INDEX,
            value_type.clone(),
            &bloom_options,
        )?;
        for value in [Datum::Long(7), Datum::Long(8)] {
            bitmap.write(Some(&value))?;
            bloom.write(Some(&value))?;
        }
        let indexes = HashMap::from([(
            "metrics[k]".to_string(),
            HashMap::from([
                (BITMAP_INDEX.to_string(), Some(bitmap.serialized_bytes()?)),
                (
                    BLOOM_FILTER_INDEX.to_string(),
                    Some(bloom.serialized_bytes()?),
                ),
            ]),
        )]);

        let output = write_column_indexes("memory:/tmp/nested_map_file_indexes", indexes).await?;
        let file_index = FileIndexFormatReader::get_file_index(output.to_input_file()).await?;
        let required_columns = HashSet::from(["metrics[k]".to_string()]);
        let readers = file_index
            .create_index_readers(&fields, &required_columns)
            .await?;
        assert_eq!(readers["metrics[k]"].len(), 2);

        let predicate = FileIndexPredicate::new(readers);
        assert_eq!(
            predicate.evaluate(&Predicate::Leaf {
                column: "metrics[k]".to_string(),
                index: 0,
                data_type: value_type,
                op: PredicateOperator::Eq,
                literals: vec![Datum::Long(7)],
            }),
            FileIndexResult::Selection([0_u32].into_iter().collect())
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_composition_skips_unknown_payload_and_keeps_supported_reader() -> crate::Result<()>
    {
        let data_type = DataType::Int(IntType::new());
        let mut writer =
            FileIndexerFactory::create_writer(BITMAP_INDEX, data_type.clone(), &Options::new())?;
        writer.write(Some(&Datum::Int(1)))?;
        let supported_payload = writer.serialized_bytes()?;
        let unknown_payload = Bytes::from_static(b"must not be read");
        let supported_end = supported_payload.len() as u64;
        let mut data = BytesMut::with_capacity(supported_payload.len() + unknown_payload.len());
        data.extend_from_slice(&supported_payload);
        data.extend_from_slice(&unknown_payload);
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let file_index = FileIndex {
            file_size: 0,
            reader: Box::new(TrackingFileRead {
                data: data.freeze(),
                ranges: Arc::clone(&ranges),
            }),
            header: IndexMap::from([(
                "a".to_string(),
                IndexMap::from([
                    (
                        BITMAP_INDEX.to_string(),
                        IndexInfo {
                            start_pos: 0,
                            length: supported_end as i64,
                        },
                    ),
                    (
                        "unknown".to_string(),
                        IndexInfo {
                            start_pos: supported_end as i64,
                            length: unknown_payload.len() as i64,
                        },
                    ),
                ]),
            )]),
        };
        let fields = [DataField::new(0, "a".to_string(), data_type)];

        let readers = file_index
            .create_index_readers(&fields, &HashSet::from(["a".to_string()]))
            .await?;

        assert_eq!(readers["a"].len(), 1);
        assert_eq!(*ranges.lock().unwrap(), vec![0..supported_end]);
        Ok(())
    }

    #[tokio::test]
    async fn test_large_data_set() -> crate::Result<()> {
        let path = "memory:/tmp/test_large_data_set";

        let mut indexes = HashMap::new();
        let mut large_data = HashMap::new();
        large_data.insert("large_index".to_string(), Some(random_bytes(100_000_000))); // 100MB data
        indexes.insert("large_column".to_string(), large_data);

        write_column_indexes(path, indexes.clone()).await?;

        let output = write_column_indexes(path, indexes.clone()).await?;

        let input = output.to_input_file();

        let reader = FileIndexFormatReader::get_file_index(input).await?;
        let column_data = reader.get_column_index("large_column").await?;
        assert_eq!(
            column_data.get("large_index"),
            indexes.get("large_column").unwrap().get("large_index")
        );

        Ok(())
    }

    fn random_bytes(len: usize) -> Bytes {
        use rand::RngCore;
        let mut rng = rand::thread_rng();
        let mut bytes = vec![0u8; len];
        rng.fill_bytes(&mut bytes);
        Bytes::from(bytes)
    }
}
