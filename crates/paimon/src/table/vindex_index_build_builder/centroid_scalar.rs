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

use crate::io::OutputFile;
use crate::spec::{extract_datum_from_arrow, CoreOptions, DataField};
use crate::table::bitmap_global_index_format::{
    make_bitmap_key_comparator, serialize_bitmap_datum,
};
use crate::table::bitmap_global_index_writer::write_sorted_bitmap_file;
use crate::table::centroid_index::{self, BatchRange, Descriptor, Role, ScalarKind};
use crate::table::index_build::{
    fields::validate_btree_field,
    full_text::{self, full_text_error},
    sort::IndexSorter,
    vector::temporary_vector_file,
    IndexPayload,
};
use crate::table::sorted_global_index_options::SortedIndexWriteOptions;
use crate::table::Table;
use crate::Result;
use arrow_array::RecordBatch;
use paimon_ftindex_core::{FullTextIndexConfig, FullTextIndexWriter};
use std::collections::{HashMap, HashSet};
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};

pub(super) const EXTRA_FIELDS: &str = "extra_fields";

#[derive(Clone)]
pub(super) struct ScalarBuild {
    fields: Vec<(DataField, ScalarOptions)>,
}

#[derive(Clone)]
enum ScalarOptions {
    Bitmap(SortedIndexWriteOptions, usize),
    FullText(FullTextIndexConfig, Vec<u8>),
}

pub(super) fn parse_fields(
    table: &Table,
    vector: &str,
    options: &HashMap<String, String>,
) -> Result<Vec<(DataField, ScalarKind)>> {
    let Some(json) = options.get(EXTRA_FIELDS) else {
        return Ok(vec![]);
    };
    // Java preserves the order of the JSON object in _EXTRA_FIELD_IDS.
    #[serde_with::serde_as]
    #[derive(serde::Deserialize)]
    struct ExtraFields(#[serde_as(as = "serde_with::Map<_, _>")] Vec<(String, String)>);
    let ExtraFields(columns) = serde_json::from_str(json).map_err(|error| {
        centroid_index::invalid(format!(
            "'extra_fields' must map columns to 'bitmap' or 'full-text': {error}"
        ))
    })?;
    let mut seen = HashSet::new();
    columns
        .into_iter()
        .map(|(column, kind)| {
            let kind = match kind.as_str() {
                "bitmap" => ScalarKind::Bitmap,
                "full-text" => ScalarKind::FullText,
                _ => {
                    return Err(centroid_index::invalid(format!(
                        "Unsupported centroid scalar index type '{kind}' for '{column}'"
                    )))
                }
            };
            if column == vector {
                return Err(centroid_index::invalid(
                    "A centroid scalar field cannot be the vector column",
                ));
            }
            let field = super::find_index_field(table, &column)?;
            if !seen.insert(field.id()) {
                return Err(centroid_index::invalid(format!(
                    "Found duplicate centroid scalar field '{column}'"
                )));
            }
            Ok((field.clone(), kind))
        })
        .collect()
}

impl ScalarBuild {
    pub(super) fn from_fields(
        fields: Vec<(DataField, ScalarKind)>,
        options: &HashMap<String, String>,
    ) -> Result<Option<Self>> {
        if fields.is_empty() {
            return Ok(None);
        }
        let core = CoreOptions::new(options);
        let bitmaps = fields
            .iter()
            .filter(|(_, kind)| *kind == ScalarKind::Bitmap)
            .count();
        let fields = fields
            .into_iter()
            .map(|(field, kind)| {
                let config = match kind {
                    ScalarKind::Bitmap => {
                        validate_btree_field(&field)?;
                        ScalarOptions::Bitmap(
                            SortedIndexWriteOptions::from_options("bitmap", options)?,
                            core.write_buffer_size()? / bitmaps,
                        )
                    }
                    ScalarKind::FullText => {
                        crate::table::full_text_index_build_builder::validate_text_field(&field)?;
                        let resolved = core.global_index_options("full-text", field.name())?;
                        let native = full_text::native_full_text_options(&resolved);
                        ScalarOptions::FullText(
                            full_text::full_text_config(&native)?,
                            full_text::serialize_index_meta(&native)?,
                        )
                    }
                };
                Ok((field, config))
            })
            .collect::<Result<_>>()?;
        Ok(Some(Self { fields }))
    }

    pub(super) fn fields(&self) -> impl Iterator<Item = &DataField> {
        self.fields.iter().map(|(field, _)| field)
    }

    /// Called on a blocking worker. Native writers create a temporary directory.
    pub(super) fn writers(self) -> Result<Vec<ScalarWriter>> {
        self.fields
            .into_iter()
            .map(|(field, config)| {
                let data = match config {
                    ScalarOptions::Bitmap(options, budget) => ScalarData::Bitmap(
                        IndexSorter::new(budget, make_bitmap_key_comparator(field.data_type())),
                        options,
                    ),
                    ScalarOptions::FullText(config, meta) => ScalarData::FullText(
                        Box::new(FullTextIndexWriter::new(config).map_err(full_text_error)?),
                        meta,
                    ),
                };
                Ok(ScalarWriter {
                    field_id: field.id(),
                    data,
                })
            })
            .collect()
    }
}

pub(super) struct ScalarWriter {
    field_id: i32,
    data: ScalarData,
}

enum ScalarData {
    Bitmap(IndexSorter, SortedIndexWriteOptions),
    FullText(Box<FullTextIndexWriter>, Vec<u8>),
}

impl ScalarWriter {
    pub(super) fn kind(&self) -> ScalarKind {
        match self.data {
            ScalarData::Bitmap(..) => ScalarKind::Bitmap,
            ScalarData::FullText(..) => ScalarKind::FullText,
        }
    }

    fn push(&mut self, key: Option<Vec<u8>>, position: i64) -> Result<()> {
        match &mut self.data {
            ScalarData::Bitmap(sorter, _) => sorter.push((key, position)),
            ScalarData::FullText(writer, _) => {
                // CHAR and VARCHAR keys are the original UTF-8 bytes. A null
                // string counts toward manifest coverage but has no document.
                if let Some(bytes) = key {
                    let text =
                        String::from_utf8(bytes).map_err(crate::table::index_build::error)?;
                    writer
                        .add_document(position, text)
                        .map_err(full_text_error)?;
                }
                Ok(())
            }
        }
    }

    pub(super) async fn write(
        self,
        output: OutputFile,
        row_count: i64,
        batch: BatchRange,
    ) -> Result<IndexPayload> {
        let role = Role::Scalar(self.field_id, self.kind());
        let payload = match self.data {
            ScalarData::Bitmap(sorter, options) => {
                let rows = tokio::task::spawn_blocking(move || sorter.finish())
                    .await
                    .map_err(super::centroid::task_error)??;
                let mut writer = output.writer().await?;
                let result =
                    write_sorted_bitmap_file(writer.as_mut(), rows, &options, None).await?;
                if result.row_count != row_count as u64 {
                    return Err(centroid_index::invalid(
                        "Centroid Bitmap row count mismatch",
                    ));
                }
                writer.close().await?;
                result.meta.serialize()
            }
            ScalarData::FullText(writer, meta) => {
                full_text::finish(*writer, output).await?;
                meta
            }
        };
        Ok(IndexPayload {
            row_count,
            index_meta: Descriptor {
                role,
                batch: Some(batch),
                payload: Some(&payload),
            }
            .encode()?,
        })
    }
}

/// The offset file maps relative row IDs to packed scalar keys. Rows without
/// vectors have zero offsets, and whole batches without vectors leave holes.
pub(super) struct ScalarSpill {
    offsets: BufWriter<tokio::fs::File>,
    keys: BufWriter<tokio::fs::File>,
    rows: u64,
    next_offset_row: u64,
    key_bytes: u64,
}

const NULL_KEY: u32 = u32::MAX;

impl ScalarSpill {
    pub(super) fn new() -> Result<Self> {
        Ok(Self {
            offsets: BufWriter::new(temporary_vector_file("centroid scalar offsets")?),
            keys: BufWriter::new(temporary_vector_file("centroid scalar keys")?),
            rows: 0,
            next_offset_row: 0,
            key_bytes: 0,
        })
    }

    pub(super) async fn record(
        &mut self,
        build: &ScalarBuild,
        batch: &RecordBatch,
        vector: Option<&str>,
    ) -> Result<()> {
        let vectors = vector
            .map(|column| {
                batch.column_by_name(column).ok_or_else(|| {
                    centroid_index::invalid("Vector column missing from centroid scalar batch")
                })
            })
            .transpose()?;
        let start = self.rows;
        self.rows += batch.num_rows() as u64;
        if vectors.is_some_and(|v| v.null_count() == batch.num_rows()) {
            return Ok(());
        }
        let schema = batch.schema();
        let indices = build
            .fields()
            .map(|field| {
                schema
                    .index_of(field.name())
                    .map_err(|error| centroid_index::invalid(error.to_string()))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut offsets = vec![0; batch.num_rows() * size_of::<u64>()];
        for row in 0..batch.num_rows() {
            if vectors.is_some_and(|v| v.is_null(row)) {
                continue;
            }
            // Offset zero identifies a hole, so store offsets starting at one.
            let slot = row * size_of::<u64>();
            offsets[slot..slot + size_of::<u64>()]
                .copy_from_slice(&(self.key_bytes + 1).to_le_bytes());
            for (field, &index) in build.fields().zip(&indices) {
                let key = extract_datum_from_arrow(batch, row, index, field.data_type())?
                    .map(|datum| serialize_bitmap_datum(&datum, field.data_type()));
                let len = match &key {
                    Some(key) => u32::try_from(key.len())
                        .ok()
                        .filter(|&len| len != NULL_KEY)
                        .ok_or_else(|| {
                            centroid_index::invalid("Centroid scalar key is too large")
                        })?,
                    None => NULL_KEY,
                };
                self.keys.write_u32_le(len).await.map_err(spill_error)?;
                self.key_bytes += size_of::<u32>() as u64;
                if let Some(key) = key {
                    self.keys.write_all(&key).await.map_err(spill_error)?;
                    self.key_bytes += u64::from(len);
                }
            }
        }
        if start != self.next_offset_row {
            self.offsets
                .seek(SeekFrom::Start(offset_slot(start)?))
                .await
                .map_err(spill_error)?;
        }
        self.offsets
            .write_all(&offsets)
            .await
            .map_err(spill_error)?;
        self.next_offset_row = self.rows;
        Ok(())
    }

    pub(super) async fn finish(mut self) -> Result<ScalarSpillReader> {
        self.offsets.flush().await.map_err(spill_error)?;
        self.keys.flush().await.map_err(spill_error)?;
        Ok(ScalarSpillReader {
            offsets: BufReader::new(self.offsets.into_inner().into_std().await),
            keys: BufReader::new(self.keys.into_inner().into_std().await),
        })
    }
}

pub(super) struct ScalarSpillReader {
    offsets: BufReader<std::fs::File>,
    keys: BufReader<std::fs::File>,
}

impl ScalarSpillReader {
    /// Both the routed IDs and the spilled offsets follow source row order.
    /// Relative seeks retain buffered reads for nearby rows.
    pub(super) fn add_rows(
        &mut self,
        writers: &mut [ScalarWriter],
        row_ids: impl Iterator<Item = Result<i64>>,
        row_id_base: i64,
    ) -> Result<()> {
        self.offsets.rewind().map_err(spill_error)?;
        self.keys.rewind().map_err(spill_error)?;
        let mut offsets_pos = 0;
        let mut keys_pos = 0;
        for row_id in row_ids {
            let row_id = row_id?;
            let position = row_id_base
                .checked_add(row_id)
                .ok_or_else(|| centroid_index::invalid("Centroid scalar position overflow"))?;
            let offset =
                offset_slot(u64::try_from(row_id).map_err(crate::table::index_build::error)?)?;
            seek_relative(&mut self.offsets, offsets_pos, offset)?;
            let mut bytes = [0; size_of::<u64>()];
            self.offsets.read_exact(&mut bytes).map_err(spill_error)?;
            offsets_pos = offset + bytes.len() as u64;
            let key_offset = u64::from_le_bytes(bytes)
                .checked_sub(1)
                .ok_or_else(|| centroid_index::invalid("Missing scalar key for a centroid row"))?;
            seek_relative(&mut self.keys, keys_pos, key_offset)?;
            keys_pos = key_offset;
            for writer in &mut *writers {
                let mut bytes = [0; size_of::<u32>()];
                self.keys.read_exact(&mut bytes).map_err(spill_error)?;
                keys_pos += bytes.len() as u64;
                let len = u32::from_le_bytes(bytes);
                let key = if len == NULL_KEY {
                    None
                } else {
                    let mut key = vec![0; len as usize];
                    self.keys.read_exact(&mut key).map_err(spill_error)?;
                    keys_pos += u64::from(len);
                    Some(key)
                };
                writer.push(key, position)?;
            }
        }
        Ok(())
    }
}

fn offset_slot(row_id: u64) -> Result<u64> {
    row_id
        .checked_mul(size_of::<u64>() as u64)
        .ok_or_else(|| centroid_index::invalid("Centroid scalar spill offset overflow"))
}

fn seek_relative<R: Read + Seek>(reader: &mut BufReader<R>, from: u64, to: u64) -> Result<()> {
    let from = i64::try_from(from).map_err(crate::table::index_build::error)?;
    let to = i64::try_from(to).map_err(crate::table::index_build::error)?;
    reader.seek_relative(to - from).map_err(spill_error)
}

fn spill_error(error: io::Error) -> crate::Error {
    crate::Error::UnexpectedError {
        message: format!("Centroid scalar temporary file: {error}"),
        source: Some(Box::new(error)),
    }
}
