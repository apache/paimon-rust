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

use super::cursor::AvroCursor;
use super::decode::{neg_count_to_usize, AvroRecordDecode};
use super::decode_helpers::{
    extract_record_schema, read_int_field, read_long_field, EMPTY_PARTITION,
};
use super::schema::{skip_nullable_field, FieldSchema, WriterSchema};
use crate::spec::index_manifest::IndexManifestEntry;
use crate::spec::manifest_common::FileKind;
use crate::spec::{DeletionVectorMeta, GlobalIndexMeta, IndexFileMeta};
use indexmap::IndexMap;
use std::collections::HashMap;

impl AvroRecordDecode for IndexManifestEntry {
    fn decode(cursor: &mut AvroCursor, writer_schema: &WriterSchema) -> crate::Result<Self> {
        // The generic OCF decoder already consumed the top-level union.
        decode_index_manifest_entry_filtered::<
            fn(&IndexManifestEntryCandidate<'_>) -> crate::Result<bool>,
        >(cursor, writer_schema, false, false, DvReadMode::Read, None)?
        .ok_or_else(|| crate::Error::UnexpectedError {
            message: "unfiltered index manifest decode unexpectedly returned None".into(),
            source: None,
        })
    }
}

#[derive(Debug)]
pub(crate) struct IndexManifestEntryCandidate<'a> {
    pub kind: FileKind,
    pub partition: &'a [u8],
    pub bucket: i32,
    pub index_type: &'a str,
    pub file_name: &'a str,
    pub file_size: i64,
    pub row_count: i64,
    pub row_range_start: Option<i64>,
    pub row_range_end: Option<i64>,
    pub index_field_id: Option<i32>,
    pub extra_field_ids: Option<&'a [i32]>,
    pub source_meta: Option<&'a [u8]>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DvReadMode {
    Skip,
    Read,
    /// For DELETION_VECTORS only, the filter can decide from the kind, partition,
    /// bucket and index type without waiting for the global index field ID.
    FilterByLocation,
}

impl DvReadMode {
    pub(super) fn for_schema(self, schema: &WriterSchema) -> Self {
        if self == Self::FilterByLocation {
            // A writer can reorder fields. Defer filtering if any input is still
            // unread at the first range array. Missing fields use their defaults.
            let mut saw_ranges = false;
            for field in &schema.fields {
                match field.name.as_str() {
                    "_DELETIONS_VECTORS_RANGES" | "_DELETION_VECTORS_RANGES" => saw_ranges = true,
                    "_KIND" | "_PARTITION" | "_BUCKET" | "_INDEX_TYPE" if saw_ranges => {
                        return Self::Read;
                    }
                    _ => {}
                }
            }
        }
        self
    }
}

/// Decode an `IndexManifestEntry` with optional zero-copy early filtering and
/// optional skipping of `_DELETIONS_VECTORS_RANGES`.
///
/// Decode ranges in place when the filter can decide before the array.
/// Otherwise bookmark them until the complete candidate is available.
pub(crate) fn decode_index_manifest_entry_filtered<'a, F>(
    cursor: &mut AvroCursor<'a>,
    writer_schema: &WriterSchema,
    is_union_wrapped: bool,
    only_add: bool,
    dv_mode: DvReadMode,
    mut keep: Option<&mut F>,
) -> crate::Result<Option<IndexManifestEntry>>
where
    F: FnMut(&IndexManifestEntryCandidate<'_>) -> crate::Result<bool>,
{
    if is_union_wrapped && cursor.read_union_index()? == 0 {
        return Err(crate::Error::UnexpectedError {
            message: "avro decode: unexpected null in top-level union".into(),
            source: None,
        });
    }

    let mut version: i32 = 1;
    let mut kind = FileKind::Add;
    let mut discard = false;
    let mut partition: &'a [u8] = EMPTY_PARTITION;
    let mut bucket: i32 = 0;
    let mut index_type: &'a str = "";
    let mut file_name: &'a str = "";
    let mut file_size: i64 = 0;
    let mut row_count: i64 = 0;
    let mut deletion_vectors_ranges: Option<IndexMap<String, DeletionVectorMeta>> = None;
    let mut dv_bookmark: Option<(usize, bool, &FieldSchema)> = None;
    let mut external_path: Option<&'a str> = None;
    let mut global_index_meta: Option<DecodedGlobalIndex<'a>> = None;

    for field in &writer_schema.fields {
        if discard {
            skip_nullable_field(cursor, &field.schema, field.nullable)?;
            continue;
        }
        match field.name.as_str() {
            "_VERSION" => version = read_int_field(cursor, field.nullable)?,
            "_KIND" => {
                let v = read_int_field(cursor, field.nullable)?;
                kind = match v {
                    0 => FileKind::Add,
                    1 => FileKind::Delete,
                    _ => {
                        return Err(crate::Error::UnexpectedError {
                            message: format!("unknown FileKind: {v}"),
                            source: None,
                        })
                    }
                };
                if only_add && kind != FileKind::Add {
                    discard = true;
                }
            }
            "_PARTITION" => {
                if !field.nullable || cursor.read_union_index()? != 0 {
                    let bytes = cursor.read_bytes()?;
                    if bytes.len() >= 4 {
                        partition = bytes;
                    }
                }
            }
            "_BUCKET" => bucket = read_int_field(cursor, field.nullable)?,
            "_INDEX_TYPE" => {
                if !field.nullable || cursor.read_union_index()? != 0 {
                    index_type = cursor.read_string()?;
                }
            }
            "_FILE_NAME" => {
                if !field.nullable || cursor.read_union_index()? != 0 {
                    file_name = cursor.read_string()?;
                }
            }
            "_FILE_SIZE" => file_size = read_long_field(cursor, field.nullable)?,
            "_ROW_COUNT" => row_count = read_long_field(cursor, field.nullable)?,
            "_DELETIONS_VECTORS_RANGES" | "_DELETION_VECTORS_RANGES" => {
                if dv_mode == DvReadMode::FilterByLocation && index_type == "DELETION_VECTORS" {
                    // Consume the callback for this entry only. A retained array
                    // can now be decoded without first walking it to skip it.
                    if let Some(filter) = keep.take() {
                        discard = !filter(&IndexManifestEntryCandidate {
                            kind,
                            partition,
                            bucket,
                            index_type,
                            file_name,
                            file_size,
                            row_count,
                            row_range_start: None,
                            row_range_end: None,
                            index_field_id: None,
                            extra_field_ids: None,
                            source_meta: None,
                        })?;
                    }
                }
                if discard || dv_mode == DvReadMode::Skip {
                    skip_nullable_field(cursor, &field.schema, field.nullable)?;
                } else if keep.is_none() {
                    deletion_vectors_ranges =
                        decode_nullable_dv_ranges(cursor, field.nullable, &field.schema)?;
                } else {
                    dv_bookmark = Some((cursor.position(), field.nullable, &field.schema));
                    skip_nullable_field(cursor, &field.schema, field.nullable)?;
                }
            }
            "_EXTERNAL_PATH" => {
                if !field.nullable || cursor.read_union_index()? != 0 {
                    external_path = Some(cursor.read_string()?);
                }
            }
            "_GLOBAL_INDEX" => {
                global_index_meta =
                    decode_nullable_global_index_borrowed(cursor, field.nullable, &field.schema)?;
            }
            _ => skip_nullable_field(cursor, &field.schema, field.nullable)?,
        }
    }

    if discard {
        return Ok(None);
    }

    if let Some(keep) = keep {
        let candidate = IndexManifestEntryCandidate {
            kind,
            partition,
            bucket,
            index_type,
            file_name,
            file_size,
            row_count,
            row_range_start: global_index_meta.as_ref().map(|m| m.row_range_start),
            row_range_end: global_index_meta.as_ref().map(|m| m.row_range_end),
            index_field_id: global_index_meta.as_ref().map(|m| m.index_field_id),
            extra_field_ids: global_index_meta
                .as_ref()
                .and_then(|m| m.extra_field_ids.as_deref()),
            source_meta: global_index_meta.as_ref().and_then(|m| m.source_meta),
        };
        if !keep(&candidate)? {
            return Ok(None);
        }
    }

    if let Some((pos, nullable, schema)) = dv_bookmark {
        let mut dv_cursor = cursor.fork_at(pos);
        deletion_vectors_ranges = decode_nullable_dv_ranges(&mut dv_cursor, nullable, schema)?;
    }

    Ok(Some(IndexManifestEntry {
        version,
        kind,
        partition: partition.to_vec(),
        bucket,
        index_file: IndexFileMeta {
            index_type: index_type.to_owned(),
            file_name: file_name.to_owned(),
            file_size,
            row_count,
            deletion_vectors_ranges,
            external_path: external_path.map(str::to_owned),
            global_index_meta: global_index_meta.map(DecodedGlobalIndex::into_owned),
        },
    }))
}

#[derive(Debug)]
pub(crate) struct SlimIndexManifestEntry<'a> {
    pub kind: FileKind,
    pub partition: &'a [u8],
    pub bucket: i32,
    pub index_type: &'a str,
    /// File-name mappings, with `None` for an unknown cardinality. Later mappings
    /// replace earlier ones, just as in the full index-manifest decoder.
    pub deletion_vector_cardinalities: HashMap<&'a str, Option<i64>>,
}

pub(crate) fn decode_slim_index_manifest_entry<'a>(
    cursor: &mut AvroCursor<'a>,
    writer_schema: &WriterSchema,
    is_union_wrapped: bool,
) -> crate::Result<SlimIndexManifestEntry<'a>> {
    if is_union_wrapped && cursor.read_union_index()? == 0 {
        return Err(crate::Error::UnexpectedError {
            message: "avro decode: unexpected null in top-level union".into(),
            source: None,
        });
    }

    let mut entry = SlimIndexManifestEntry {
        kind: FileKind::Add,
        partition: EMPTY_PARTITION,
        bucket: 0,
        index_type: "",
        deletion_vector_cardinalities: HashMap::new(),
    };
    for field in &writer_schema.fields {
        match field.name.as_str() {
            "_KIND" => {
                entry.kind = match read_int_field(cursor, field.nullable)? {
                    0 => FileKind::Add,
                    1 => FileKind::Delete,
                    v => {
                        return Err(crate::Error::UnexpectedError {
                            message: format!("unknown FileKind: {v}"),
                            source: None,
                        })
                    }
                }
            }
            "_PARTITION" => {
                if !field.nullable || cursor.read_union_index()? != 0 {
                    let partition = cursor.read_bytes()?;
                    if partition.len() >= 4 {
                        entry.partition = partition;
                    }
                }
            }
            "_BUCKET" => entry.bucket = read_int_field(cursor, field.nullable)?,
            "_INDEX_TYPE" => {
                if !field.nullable || cursor.read_union_index()? != 0 {
                    entry.index_type = cursor.read_string()?;
                }
            }
            "_DELETIONS_VECTORS_RANGES" | "_DELETION_VECTORS_RANGES" => {
                entry.deletion_vector_cardinalities =
                    decode_nullable_dv_cardinalities(cursor, field.nullable, &field.schema)?;
            }
            _ => skip_nullable_field(cursor, &field.schema, field.nullable)?,
        }
    }
    Ok(entry)
}

fn decode_nullable_dv_cardinalities<'a>(
    cursor: &mut AvroCursor<'a>,
    nullable: bool,
    schema: &FieldSchema,
) -> crate::Result<HashMap<&'a str, Option<i64>>> {
    let mut cardinalities = HashMap::new();
    visit_nullable_dv_ranges(cursor, nullable, schema, |name, meta| {
        cardinalities.insert(name, meta.cardinality.filter(|value| *value >= 0));
    })?;
    Ok(cardinalities)
}

fn decode_nullable_dv_ranges(
    cursor: &mut AvroCursor,
    nullable: bool,
    schema: &FieldSchema,
) -> crate::Result<Option<IndexMap<String, DeletionVectorMeta>>> {
    let mut map = IndexMap::new();
    let present = visit_nullable_dv_ranges(cursor, nullable, schema, |name, meta| {
        map.insert(name.to_owned(), meta);
    })?;
    Ok(present.then_some(map))
}

/// Visit DV records with borrowed names; `false` means the outer array was null.
fn visit_nullable_dv_ranges<'a>(
    cursor: &mut AvroCursor<'a>,
    nullable: bool,
    schema: &FieldSchema,
    mut visit: impl FnMut(&'a str, DeletionVectorMeta),
) -> crate::Result<bool> {
    if nullable && cursor.read_union_index()? == 0 {
        return Ok(false);
    }
    let FieldSchema::Array(item_schema) = schema else {
        return Err(crate::Error::UnexpectedError {
            message: "deletion vector ranges must be an Avro array".into(),
            source: None,
        });
    };
    loop {
        let count = cursor.read_long()?;
        if count == 0 {
            break;
        }
        let count = if count < 0 {
            cursor.skip_long()?;
            neg_count_to_usize(count)?
        } else {
            count as usize
        };
        for _ in 0..count {
            // Java writes nullable items; PyPaimon writes plain records.
            // Reading a union tag for a plain record consumes the file-name
            // length and can silently attach the deletion vector to a wrong key.
            let item_schema = match item_schema.as_ref() {
                FieldSchema::Union(branches) => {
                    let index = cursor.read_union_index()?;
                    branches
                        .get(index as usize)
                        .ok_or_else(|| crate::Error::UnexpectedError {
                            message: format!("invalid deletion vector item union index: {index}"),
                            source: None,
                        })?
                }
                schema => schema,
            };
            if matches!(item_schema, FieldSchema::Null) {
                continue;
            }
            let FieldSchema::Record(record) = item_schema else {
                return Err(crate::Error::UnexpectedError {
                    message: "deletion vector array item must be an Avro record".into(),
                    source: None,
                });
            };
            let mut file_name = "";
            let mut offset = 0;
            let mut length = 0;
            let mut cardinality = None;
            for field in &record.fields {
                match field.name.as_str() {
                    "f0" => {
                        if !field.nullable || cursor.read_union_index()? != 0 {
                            file_name = cursor.read_string()?;
                        }
                    }
                    "f1" => offset = read_int_field(cursor, field.nullable)?,
                    "f2" => length = read_int_field(cursor, field.nullable)?,
                    "_CARDINALITY" => {
                        if !field.nullable || cursor.read_union_index()? != 0 {
                            cardinality = Some(cursor.read_long()?);
                        }
                    }
                    _ => skip_nullable_field(cursor, &field.schema, field.nullable)?,
                }
            }
            visit(
                file_name,
                DeletionVectorMeta {
                    offset,
                    length,
                    cardinality,
                },
            );
        }
    }
    Ok(true)
}

struct DecodedGlobalIndex<'a> {
    row_range_start: i64,
    row_range_end: i64,
    index_field_id: i32,
    extra_field_ids: Option<Vec<i32>>,
    index_meta: Option<&'a [u8]>,
    source_meta: Option<&'a [u8]>,
}

impl DecodedGlobalIndex<'_> {
    fn into_owned(self) -> GlobalIndexMeta {
        GlobalIndexMeta {
            row_range_start: self.row_range_start,
            row_range_end: self.row_range_end,
            index_field_id: self.index_field_id,
            extra_field_ids: self.extra_field_ids,
            index_meta: self.index_meta.map(<[u8]>::to_vec),
            source_meta: self.source_meta.map(<[u8]>::to_vec),
        }
    }
}

fn decode_nullable_global_index_borrowed<'a>(
    cursor: &mut AvroCursor<'a>,
    nullable: bool,
    schema: &super::schema::FieldSchema,
) -> crate::Result<Option<DecodedGlobalIndex<'a>>> {
    if nullable {
        let idx = cursor.read_union_index()?;
        if idx == 0 {
            return Ok(None);
        }
    }
    // Walk the writer's own field list, as the deletion-vector record above does.
    // Nothing in a manifest says how many fields this record has: Java tried a
    // runtime `getFieldCount() <= 5` check when `_SOURCE_META` was added (#8549),
    // replaced it with an entry-serializer version (#8952), then reverted to
    // `GlobalIndexMeta.SCHEMA.getFieldCount()` (#9004) and deleted the versioned
    // serializer entirely (#9039). Shape compatibility is therefore delegated to the
    // file format's schema resolution, which is exactly what positional decoding
    // cannot do — the writer's schema is the only description of the record.
    let record = extract_record_schema(schema).ok_or_else(|| crate::Error::UnexpectedError {
        message: "global index metadata must be an Avro record".into(),
        source: None,
    })?;
    let mut row_range_start = 0;
    let mut row_range_end = 0;
    let mut index_field_id = 0;
    let mut extra_field_ids = None;
    let mut index_meta = None;
    let mut source_meta = None;
    for field in &record.fields {
        match field.name.as_str() {
            "_ROW_RANGE_START" => row_range_start = read_long_field(cursor, field.nullable)?,
            "_ROW_RANGE_END" => row_range_end = read_long_field(cursor, field.nullable)?,
            "_INDEX_FIELD_ID" => index_field_id = read_int_field(cursor, field.nullable)?,
            "_EXTRA_FIELD_IDS" => {
                extra_field_ids = decode_nullable_int_array(cursor, field.nullable)?
            }
            "_INDEX_META" => index_meta = read_optional_bytes_borrowed(cursor, field.nullable)?,
            "_SOURCE_META" => source_meta = read_optional_bytes_borrowed(cursor, field.nullable)?,
            _ => skip_nullable_field(cursor, &field.schema, field.nullable)?,
        }
    }

    Ok(Some(DecodedGlobalIndex {
        row_range_start,
        row_range_end,
        index_field_id,
        extra_field_ids,
        index_meta,
        source_meta,
    }))
}

fn read_optional_bytes_borrowed<'a>(
    cursor: &mut AvroCursor<'a>,
    nullable: bool,
) -> crate::Result<Option<&'a [u8]>> {
    if nullable && cursor.read_union_index()? == 0 {
        return Ok(None);
    }
    Ok(Some(cursor.read_bytes()?))
}

fn decode_nullable_int_array(
    cursor: &mut AvroCursor,
    nullable: bool,
) -> crate::Result<Option<Vec<i32>>> {
    if nullable && cursor.read_union_index()? == 0 {
        return Ok(None);
    }
    let mut ids = Vec::new();
    loop {
        let count = cursor.read_long()?;
        if count == 0 {
            break;
        }
        let count = if count < 0 {
            cursor.skip_long()?;
            neg_count_to_usize(count)?
        } else {
            count as usize
        };
        for _ in 0..count {
            ids.push(cursor.read_int()?);
        }
    }
    Ok(Some(ids))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_dv_ranges_are_decoded_on_the_main_cursor() {
        let schema = WriterSchema::parse(
            r#"{"type":"record","name":"entry","fields":[
                {"name":"_INDEX_TYPE","type":"string"},
                {"name":"_DELETION_VECTORS_RANGES","type":{"type":"array","items":{
                    "type":"record","name":"range","fields":[{"name":"f0","type":"string"}]
                }}}
            ]}"#,
        )
        .unwrap();
        // One range with invalid UTF-8. An in-place decode stops at the file name.
        // Skipping and rewinding would already have consumed the array terminator.
        let mut cursor = AvroCursor::new(b"\x20DELETION_VECTORS\x02\x02\xff\x00");
        let err = decode_index_manifest_entry_filtered(
            &mut cursor,
            &schema,
            false,
            true,
            DvReadMode::FilterByLocation.for_schema(&schema),
            Some(&mut |_: &IndexManifestEntryCandidate<'_>| Ok(true)),
        )
        .unwrap_err();
        assert!(err.to_string().contains("invalid UTF-8"));
        assert_eq!(cursor.remaining(), 1);
    }
}
