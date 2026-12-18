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

//! ORC container streams for Arrow arrays. orc-rust 0.9 writes primitive
//! columns only. Reuse its encoders and assemble their streams under the ORC
//! type tree, with parent nulls removed before encoding each child.

use super::{
    orc_error, Array, ArrayRef, ArrowDataType, CompressionType, ListArray, MapArray, RecordBatch,
    SchemaRef, StructArray,
};
use crate::Result;
use arrow_array::{BooleanArray, FixedSizeListArray, LargeListArray};
use orc_rust::proto::{self, column_encoding, r#type, stream};
use prost::Message;
use std::io::Write;
use std::sync::Arc;

const BLOCK_SIZE: usize = 256 * 1024;

pub(super) struct NestedWriter {
    schema: SchemaRef,
    codec: Option<CompressionType>,
    batches: Vec<RecordBatch>,
    stripes: Vec<proto::StripeInformation>,
    types: Vec<proto::Type>,
    offset: u64,
}

impl NestedWriter {
    pub(super) fn new(schema: SchemaRef, codec: Option<CompressionType>) -> Self {
        Self {
            schema,
            codec,
            batches: Vec::new(),
            stripes: Vec::new(),
            types: Vec::new(),
            offset: 0,
        }
    }

    pub(super) fn write(&mut self, batch: &RecordBatch) {
        if batch.num_rows() > 0 {
            self.batches.push(batch.clone());
        }
    }

    pub(super) fn flush(&mut self) -> Result<Vec<u8>> {
        if self.batches.is_empty() {
            return Ok(Vec::new());
        }
        let batch = arrow_select::concat::concat_batches(&self.schema, &self.batches)
            .map_err(|e| orc_error(e, "Cannot concatenate ORC batches"))?;
        self.batches.clear();
        self.encode(batch)
    }

    fn encode(&mut self, batch: RecordBatch) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        if self.offset == 0 {
            bytes.extend_from_slice(b"ORC");
            self.offset = 3;
        }
        let rows = batch.num_rows() as u64;
        let mut stripe = Stripe::new(self.codec);
        stripe.column(Arc::new(StructArray::from(batch)))?;
        self.types = stripe.types;
        if rows > 0 {
            let footer = compress(self.codec, &stripe.footer.encode_to_vec())?;
            self.stripes.push(proto::StripeInformation {
                offset: Some(self.offset),
                index_length: Some(0),
                data_length: Some(stripe.data.len() as u64),
                footer_length: Some(footer.len() as u64),
                number_of_rows: Some(rows),
                ..Default::default()
            });
            self.offset += (stripe.data.len() + footer.len()) as u64;
            bytes.append(&mut stripe.data);
            bytes.extend(footer);
        }
        Ok(bytes)
    }

    pub(super) fn close(mut self) -> Result<Vec<u8>> {
        let mut bytes = self.flush()?;
        if self.offset == 0 {
            bytes = self.encode(RecordBatch::new_empty(self.schema.clone()))?;
        }
        let footer = proto::Footer {
            header_length: Some(3),
            content_length: Some(self.offset),
            number_of_rows: Some(
                self.stripes
                    .iter()
                    .map(|stripe| stripe.number_of_rows())
                    .sum(),
            ),
            stripes: self.stripes,
            types: self.types,
            ..Default::default()
        };
        let footer = compress(self.codec, &footer.encode_to_vec())?;
        let kind = match self.codec {
            None => proto::CompressionKind::None,
            Some(CompressionType::Lzo) => proto::CompressionKind::Lzo,
            Some(CompressionType::Zstd) => proto::CompressionKind::Zstd,
            Some(CompressionType::Lz4) => proto::CompressionKind::Lz4,
            Some(CompressionType::Snappy) => proto::CompressionKind::Snappy,
            Some(CompressionType::Zlib) => proto::CompressionKind::Zlib,
        };
        let postscript = proto::PostScript {
            footer_length: Some(footer.len() as u64),
            compression: Some(kind as i32),
            compression_block_size: self.codec.map(|_| BLOCK_SIZE as u64),
            version: vec![0, 12],
            metadata_length: Some(0),
            magic: Some("ORC".into()),
            ..Default::default()
        }
        .encode_to_vec();
        bytes.extend(footer);
        bytes.extend_from_slice(&postscript);
        bytes.push(postscript.len() as u8);
        Ok(bytes)
    }
}

struct Stripe {
    codec: Option<CompressionType>,
    types: Vec<proto::Type>,
    footer: proto::StripeFooter,
    data: Vec<u8>,
}

impl Stripe {
    fn new(codec: Option<CompressionType>) -> Self {
        Self {
            codec,
            types: vec![],
            footer: proto::StripeFooter::default(),
            data: vec![],
        }
    }

    fn stream(&mut self, column: u32, kind: stream::Kind, raw: &[u8]) -> Result<()> {
        let encoded = compress(self.codec, raw)?;
        self.footer.streams.push(proto::Stream {
            column: Some(column),
            kind: Some(kind as i32),
            length: Some(encoded.len() as u64),
        });
        self.data.extend(encoded);
        Ok(())
    }

    fn column(&mut self, array: ArrayRef) -> Result<u32> {
        use r#type::Kind;
        let id = self.types.len() as u32;
        let kind = match array.data_type() {
            ArrowDataType::List(_)
            | ArrowDataType::LargeList(_)
            | ArrowDataType::FixedSizeList(_, _) => Kind::List,
            ArrowDataType::Map(_, _) => Kind::Map,
            ArrowDataType::Struct(_) => Kind::Struct,
            _ => return self.primitive(id, array),
        };
        self.types.push(proto::Type {
            kind: Some(kind as i32),
            ..Default::default()
        });
        self.footer.columns.push(proto::ColumnEncoding {
            kind: Some(column_encoding::Kind::Direct as i32),
            ..Default::default()
        });

        // ORC PRESENT is MSB first with byte RLE. A null container has
        // neither a LENGTH value nor any entries in the child streams.
        let array = if let Some(nulls) = array.nulls().filter(|n| n.null_count() > 0) {
            let mut present = vec![0u8; array.len().div_ceil(8)];
            for i in 0..array.len() {
                if array.is_valid(i) {
                    present[i / 8] |= 0x80 >> (i % 8);
                }
            }
            let mut rle = Vec::new();
            for literal in present.chunks(128) {
                rle.push(0u8.wrapping_sub(literal.len() as u8));
                rle.extend_from_slice(literal);
            }
            self.stream(id, stream::Kind::Present, &rle)?;
            arrow_select::filter::filter(&array, &BooleanArray::new(nulls.inner().clone(), None))
                .map_err(|e| orc_error(e, "Cannot compact ORC child values"))?
        } else {
            array
        };

        let mut names = vec![];
        let children = match array.data_type() {
            ArrowDataType::Struct(fields) => {
                names = fields.iter().map(|field| field.name().clone()).collect();
                array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap()
                    .columns()
                    .to_vec()
            }
            ArrowDataType::Map(_, _) => {
                let map = array.as_any().downcast_ref::<MapArray>().unwrap();
                let (start, size) =
                    self.lengths(id, map.value_offsets().iter().map(|&n| n as usize))?;
                vec![
                    map.keys().slice(start, size),
                    map.values().slice(start, size),
                ]
            }
            ArrowDataType::List(_) => {
                let list = array.as_any().downcast_ref::<ListArray>().unwrap();
                let (start, size) =
                    self.lengths(id, list.value_offsets().iter().map(|&n| n as usize))?;
                vec![list.values().slice(start, size)]
            }
            ArrowDataType::LargeList(_) => {
                let list = array.as_any().downcast_ref::<LargeListArray>().unwrap();
                let (start, size) =
                    self.lengths(id, list.value_offsets().iter().map(|&n| n as usize))?;
                vec![list.values().slice(start, size)]
            }
            ArrowDataType::FixedSizeList(_, size) => {
                let list = array.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
                self.lengths(id, (0..list.len() + 1).map(|i| i * (*size as usize)))?;
                vec![list.values().clone()]
            }
            _ => unreachable!(),
        };
        let children = children
            .into_iter()
            .map(|child| self.column(child))
            .collect::<Result<_>>()?;
        self.types[id as usize].field_names = names;
        self.types[id as usize].subtypes = children;
        Ok(id)
    }

    // ORC integer RLEv1 literal runs of unsigned base-128 lengths.
    fn lengths(
        &mut self,
        id: u32,
        mut offsets: impl ExactSizeIterator<Item = usize>,
    ) -> Result<(usize, usize)> {
        let first = offsets.next().unwrap_or(0);
        let mut previous = first;
        let mut lengths = Vec::new();
        while offsets.len() > 0 {
            let count = offsets.len().min(128);
            lengths.push(0u8.wrapping_sub(count as u8));
            for end in offsets.by_ref().take(count) {
                prost::encoding::encode_varint((end - previous) as u64, &mut lengths);
                previous = end;
            }
        }
        self.stream(id, stream::Kind::Length, &lengths)?;
        Ok((first, previous - first))
    }

    // The public ArrowWriter API exposes whole files. Force a single
    // uncompressed stripe, then transplant only the child column's streams.
    // Offsets and stream kinds come from its protobufs, never from input files.
    fn primitive(&mut self, id: u32, array: ArrayRef) -> Result<u32> {
        let batch = RecordBatch::try_from_iter([("value", array)])
            .map_err(|e| orc_error(e, "Cannot prepare ORC leaf"))?;
        let mut bytes = Vec::new();
        let mut writer = orc_rust::ArrowWriterBuilder::new(&mut bytes, batch.schema())
            .with_stripe_byte_size(usize::MAX)
            .try_build()
            .map_err(|e| orc_error(e, "Cannot create ORC leaf encoder"))?;
        writer
            .write(&batch)
            .map_err(|e| orc_error(e, "Cannot encode ORC leaf"))?;
        // Even an empty collection needs a column encoding and a type.
        writer
            .flush_stripe()
            .map_err(|e| orc_error(e, "Cannot flush ORC leaf"))?;
        writer
            .close()
            .map_err(|e| orc_error(e, "Cannot close ORC leaf"))?;

        let end = bytes.len() - 1;
        let ps = end - bytes[end] as usize;
        let postscript = proto::PostScript::decode(&bytes[ps..end])
            .map_err(|e| orc_error(e, "Invalid ORC leaf postscript"))?;
        let footer = proto::Footer::decode(&bytes[ps - postscript.footer_length() as usize..ps])
            .map_err(|e| orc_error(e, "Invalid ORC leaf footer"))?;
        let info = &footer.stripes[0];
        let mut pos = (info.offset() + info.index_length()) as usize;
        let start = pos + info.data_length() as usize;
        let stripe =
            proto::StripeFooter::decode(&bytes[start..start + info.footer_length() as usize])
                .map_err(|e| orc_error(e, "Invalid ORC leaf stripe"))?;
        self.types.push(footer.types[1].clone());
        self.footer.columns.push(stripe.columns[1].clone());
        self.footer.writer_timezone = stripe.writer_timezone;
        for stream in stripe.streams {
            let end = pos + stream.length() as usize;
            self.stream(id, stream.kind(), &bytes[pos..end])?;
            pos = end;
        }
        Ok(id)
    }
}

// ORC frames all streams, including stripe and file footers, in independent
// blocks. The low bit marks an uncompressed block when compression expands it.
fn compress(codec: Option<CompressionType>, bytes: &[u8]) -> Result<Vec<u8>> {
    let Some(codec) = codec else {
        return Ok(bytes.to_vec());
    };
    let mut output = Vec::new();
    for chunk in bytes.chunks(BLOCK_SIZE) {
        let compressed = match codec {
            CompressionType::Snappy => snap::raw::Encoder::new()
                .compress_vec(chunk)
                .map_err(|e| orc_error(e, "ORC Snappy compression failed"))?,
            CompressionType::Zstd => zstd::bulk::compress(chunk, 0)
                .map_err(|e| orc_error(e, "ORC Zstd compression failed"))?,
            CompressionType::Lz4 => lz4_flex::block::compress(chunk),
            CompressionType::Lzo => lzokay_native::compress(chunk)
                .map_err(|e| orc_error(e, "ORC LZO compression failed"))?,
            CompressionType::Zlib => {
                let mut deflater =
                    flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
                deflater
                    .write_all(chunk)
                    .map_err(|e| orc_error(e, "ORC deflate failed"))?;
                deflater
                    .finish()
                    .map_err(|e| orc_error(e, "ORC deflate failed"))?
            }
        };
        let original = compressed.len() >= chunk.len();
        let data = if original {
            chunk
        } else {
            compressed.as_slice()
        };
        let header = (data.len() as u32) << 1 | u32::from(original);
        output.extend_from_slice(&header.to_le_bytes()[..3]);
        output.extend_from_slice(data);
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
    use bytes::Bytes;
    use orc_rust::ArrowReaderBuilder;

    #[test]
    fn nested_stripes_preserve_empty_collections_nulls_and_slices() {
        let mut list = ListBuilder::new(Int32Builder::new());
        let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        for i in 0..300 {
            if i % 3 != 1 {
                list.values().append_value(i);
                list.values().append_null();
                map.keys().append_value("key");
                map.values().append_value(i);
            }
            list.append(i % 3 != 2);
            map.append(i % 3 != 2).unwrap();
        }
        let batch = RecordBatch::try_from_iter([
            ("items", Arc::new(list.finish()) as ArrayRef),
            ("attributes", Arc::new(map.finish()) as ArrayRef),
        ])
        .unwrap();
        for codec in [
            None,
            Some(CompressionType::Zstd),
            Some(CompressionType::Lz4),
            Some(CompressionType::Zlib),
            Some(CompressionType::Snappy),
            Some(CompressionType::Lzo),
        ] {
            let mut writer = NestedWriter::new(batch.schema(), codec);
            writer.write(&batch.slice(1, 2));
            let mut bytes = writer.flush().unwrap();
            writer.write(&batch.slice(3, 151));
            writer.write(&batch.slice(154, 146));
            bytes.extend(writer.close().unwrap());
            let reader = ArrowReaderBuilder::try_new(Bytes::from(bytes)).unwrap();
            let batches = reader
                .build()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap();
            let rows =
                arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
            assert_eq!(rows.num_rows(), 299);
            let lists = rows.column(0).as_any().downcast_ref::<ListArray>().unwrap();
            let maps = rows.column(1).as_any().downcast_ref::<MapArray>().unwrap();
            for i in 0..299 {
                let value = (i + 1) as i32;
                assert_eq!(lists.is_null(i), value % 3 == 2);
                assert_eq!(maps.is_null(i), value % 3 == 2);
                if value % 3 == 0 {
                    assert_eq!(
                        lists.value(i).as_ref(),
                        &arrow_array::Int32Array::from(vec![Some(value), None])
                    );
                    assert_eq!(
                        maps.value(i).column(1).as_ref(),
                        &arrow_array::Int32Array::from(vec![value])
                    );
                } else if value % 3 == 1 {
                    assert_eq!(lists.value_length(i), 0);
                    assert_eq!(maps.value_length(i), 0);
                }
            }
        }
    }
}
