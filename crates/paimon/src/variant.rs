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

//! Java-compatible helpers for Paimon Variant values.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use crate::spec::{
    ArrayType, BigIntType, BooleanType, DataField, DataType, DateType, DecimalType, DoubleType,
    FloatType, LocalZonedTimestampType, RowType, TimestampType, VarBinaryType, VarCharType,
    VariantType,
};
use crate::{Error, Result};
use base64::{engine::general_purpose, Engine as _};

mod numeric;
pub(crate) use numeric::VariantFloat32Projection;
mod inference;
pub(crate) use inference::VariantShreddingInferenceSession;

const BASIC_TYPE_BITS: u8 = 2;
const BASIC_TYPE_MASK: u8 = 0x3;
const TYPE_INFO_MASK: u8 = 0x3f;
const MAX_SHORT_STR_SIZE: usize = 0x3f;
const MAX_CACHED_VARIANT_METADATA_BYTES: usize = 512 * 1024;
const MAX_CACHED_VARIANT_METADATA_TOTAL_BYTES: usize = 1024 * 1024;
const MAX_CACHED_VARIANT_METADATA_ENTRIES: usize = 16;
const MAX_REBUILD_METADATA_ENTRIES: usize = 8;
const MAX_REBUILD_METADATA_BYTES: usize = 8 * 1024 * 1024;
// Compact rebuild validation is only cached for source dictionaries above this size.
const MIN_SPARSE_REBUILD_METADATA_BYTES: usize = 4 * 1024;
// Compact output needs only validation, not a decoded key map. Keep these raw
// dictionaries separately so rotating sparse rows do not thrash the TLS cache.
const MAX_COMPACT_METADATA_BYTES: usize = 2 * 1024 * 1024;
// Let the byte budget, rather than an arbitrary small entry count, bound wide
// dictionaries. This cap only matters for callers caching smaller metadata.
const MAX_COMPACT_METADATA_ENTRIES: usize =
    MAX_COMPACT_METADATA_BYTES / MIN_SPARSE_REBUILD_METADATA_BYTES;
const RECENT_BORROWED_METADATA_ENTRIES: usize = 4;
const RECENT_BORROWED_METADATA_SAMPLE_BYTES: usize = 32;
// A shared dictionary is useful for wide objects, but copying it into every
// sparse result costs more than remapping the keys actually present.
const SPARSE_REBUILD_KEY_RATIO: usize = 8;
const MAX_SPARSE_REBUILD_SCAN_NODES: usize = 4096;

thread_local! {
    /// Exact-byte cache: metadata dictionaries are often repeated across rows and
    /// independent projected expressions, but must never be trusted by hash alone.
    static VALIDATED_METADATA: RefCell<VecDeque<Vec<u8>>> = const { RefCell::new(VecDeque::new()) };
}

const PRIMITIVE: u8 = 0;
const SHORT_STR: u8 = 1;
const OBJECT: u8 = 2;
const ARRAY: u8 = 3;

const NULL: u8 = 0;
const TRUE: u8 = 1;
const FALSE: u8 = 2;
const INT1: u8 = 3;
const INT2: u8 = 4;
const INT4: u8 = 5;
const INT8: u8 = 6;
const DOUBLE: u8 = 7;
const DECIMAL4: u8 = 8;
const DECIMAL8: u8 = 9;
const DECIMAL16: u8 = 10;
const DATE: u8 = 11;
const TIMESTAMP: u8 = 12;
const TIMESTAMP_NTZ: u8 = 13;
const FLOAT: u8 = 14;
const BINARY: u8 = 15;
const LONG_STR: u8 = 16;
const UUID: u8 = 20;

const VERSION: u8 = 1;
const VERSION_MASK: u8 = 0x0f;

const U8_MAX: usize = 0xff;
const U16_MAX: usize = 0xffff;
const U24_MAX: usize = 0xff_ffff;
const U32_SIZE: usize = 4;
const SIZE_LIMIT: usize = 128 * 1024 * 1024;
const MAX_NESTING_DEPTH: usize = 1000;

const MAX_DECIMAL4_PRECISION: u8 = 9;
const MAX_DECIMAL8_PRECISION: u8 = 18;
const MAX_DECIMAL16_PRECISION: u8 = 38;
const BINARY_SEARCH_THRESHOLD: usize = 32;

/// An owned Paimon Variant value encoded as Java-compatible `value` and `metadata` buffers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenericVariant {
    value: Vec<u8>,
    metadata: Vec<u8>,
}

impl GenericVariant {
    /// Parse a JSON string into the same binary Variant representation produced by Java Paimon.
    pub fn parse_json(json: &str) -> Result<Self> {
        JsonVariantParser::new(json).parse()
    }

    /// Build an owned Variant from existing buffers after validating the metadata header.
    pub fn from_parts(value: Vec<u8>, metadata: Vec<u8>) -> Result<Self> {
        VariantRef::new(&value, &metadata, 0)?;
        Ok(Self { value, metadata })
    }

    pub fn value(&self) -> &[u8] {
        &self.value
    }

    pub fn metadata(&self) -> &[u8] {
        &self.metadata
    }

    pub fn as_ref(&self) -> Result<VariantRef<'_>> {
        VariantRef::new(&self.value, &self.metadata, 0)
    }

    pub fn is_variant_null(&self) -> Result<bool> {
        self.as_ref()?.is_null()
    }

    pub fn get_path(&self, path: &str) -> Result<Option<VariantRef<'_>>> {
        self.as_ref()?.get_path(path)
    }

    pub fn to_json(&self) -> Result<String> {
        self.as_ref()?.to_json()
    }
}

/// A borrowed view into a Variant buffer. Sub-values share the original metadata dictionary.
#[derive(Clone, Copy, Debug)]
pub struct VariantRef<'a> {
    value: &'a [u8],
    metadata: &'a [u8],
    pos: usize,
}

/// Validation state is tied to these exact metadata bytes, not just to a row or a
/// dictionary key that may have a different meaning in another batch.
pub(crate) struct VariantMetadataValidation<'a> {
    bytes: &'a [u8],
    validated: bool,
    // Keep an immutable borrow: an address alone could be reused after a row is dropped.
    extracted_residual: Option<VariantRef<'a>>,
    #[cfg(test)]
    extraction_validations: usize,
    key_offsets: Option<&'a [u32]>,
}

impl<'a> VariantMetadataValidation<'a> {
    pub(crate) fn new(bytes: &'a [u8], validated: bool) -> Self {
        Self {
            bytes,
            validated,
            extracted_residual: None,
            #[cfg(test)]
            extraction_validations: 0,
            key_offsets: None,
        }
    }

    fn from_rebuild_metadata(metadata: &'a RebuildMetadata) -> Self {
        Self {
            bytes: &metadata.bytes,
            validated: true,
            key_offsets: Some(&metadata.key_offsets),
            extracted_residual: None,
            #[cfg(test)]
            extraction_validations: 0,
        }
    }

    pub(crate) fn is_validated(&self) -> bool {
        self.validated
    }
}

impl<'a> VariantRef<'a> {
    pub fn new(value: &'a [u8], metadata: &'a [u8], pos: usize) -> Result<Self> {
        validate_payload(value, metadata)?;
        Self::new_at(value, metadata, pos)
    }

    /// Validate the shared metadata once per shredded row, while still validating every
    /// residual value before exposing a borrowed view of it.
    fn new_with_cached_metadata(
        value: &'a [u8],
        pos: usize,
        metadata: &mut VariantMetadataValidation<'a>,
    ) -> Result<Self> {
        Self::new_with_cached_metadata_at_depth(value, pos, metadata, 0)
    }

    fn new_with_cached_metadata_at_depth(
        value: &'a [u8],
        pos: usize,
        metadata: &mut VariantMetadataValidation<'a>,
        depth: usize,
    ) -> Result<Self> {
        if metadata.bytes.is_empty() || (metadata.bytes[0] & VERSION_MASK) != VERSION {
            return data_invalid("Malformed Variant metadata version");
        }
        if value.len() > SIZE_LIMIT || metadata.bytes.len() > SIZE_LIMIT {
            return data_invalid("Variant value or metadata exceeds constructor size limit");
        }
        if !metadata.validated {
            validate_metadata(metadata.bytes)?;
            metadata.validated = true;
        }
        let keys = metadata
            .key_offsets
            .map_or(MetadataKeys::Encoded(metadata.bytes), |offsets| {
                MetadataKeys::Indexed(metadata.bytes, offsets)
            });
        let root_size = validate_value_with_keys(value, keys, 0, depth)?;
        if root_size != value.len() {
            return data_invalid("Malformed Variant root size");
        }
        Self::new_at(value, metadata.bytes, pos)
    }

    /// Multiple requested paths often share the same wide residual. Reuse its
    /// validated root within this row, without hashing or copying the payload.
    /// A different slice (including a different length) must still be validated.
    fn for_extraction(
        value: &'a [u8],
        metadata: &mut VariantMetadataValidation<'a>,
    ) -> Result<Self> {
        if let Some(cached) = metadata.extracted_residual {
            if std::ptr::eq(cached.value, value) {
                return Ok(cached);
            }
        }
        #[cfg(test)]
        {
            metadata.extraction_validations += 1;
        }
        let root = Self::new_with_cached_metadata(value, 0, metadata)?;
        metadata.extracted_residual = Some(root);
        Ok(root)
    }

    fn new_at(value: &'a [u8], metadata: &'a [u8], pos: usize) -> Result<Self> {
        check_index(value, pos)?;
        Ok(Self {
            value,
            metadata,
            pos,
        })
    }

    pub fn kind(&self) -> Result<VariantKind> {
        value_kind(self.value, self.pos)
    }

    pub fn is_null(&self) -> Result<bool> {
        Ok(self.kind()? == VariantKind::Null)
    }

    pub fn value_slice(&self) -> Result<&'a [u8]> {
        let size = value_size(self.value, self.pos)?;
        check_index(self.value, self.pos + size - 1)?;
        Ok(&self.value[self.pos..self.pos + size])
    }

    pub fn metadata(&self) -> &'a [u8] {
        self.metadata
    }

    pub fn to_owned_variant(&self) -> Result<GenericVariant> {
        Ok(GenericVariant {
            value: self.value_slice()?.to_vec(),
            metadata: self.metadata.to_vec(),
        })
    }

    pub fn get_path(&self, path: &str) -> Result<Option<VariantRef<'a>>> {
        self.get_path_segments(&parse_path(path)?)
    }

    pub(crate) fn get_path_segments(
        &self,
        segments: &[PathSegment],
    ) -> Result<Option<VariantRef<'a>>> {
        let mut current = *self;
        for segment in segments {
            match (segment, current.kind()?) {
                (PathSegment::Key(key), VariantKind::Object) => {
                    let Some(next) = current.get_field_by_key(key)? else {
                        return Ok(None);
                    };
                    current = next;
                }
                (PathSegment::Index(index), VariantKind::Array) => {
                    let Some(next) = current.get_element_at_index(*index)? else {
                        return Ok(None);
                    };
                    current = next;
                }
                _ => return Ok(None),
            }
        }
        Ok(Some(current))
    }

    pub fn get_boolean(&self) -> Result<bool> {
        get_boolean(self.value, self.pos)
    }

    pub fn get_long(&self) -> Result<i64> {
        get_long(self.value, self.pos)
    }

    pub fn get_double(&self) -> Result<f64> {
        get_double(self.value, self.pos)
    }

    pub fn get_float(&self) -> Result<f32> {
        get_float(self.value, self.pos)
    }

    pub fn get_string(&self) -> Result<String> {
        get_string(self.value, self.pos)
    }

    pub fn get_decimal(&self) -> Result<VariantDecimal> {
        get_decimal(self.value, self.pos)
    }

    pub fn get_binary(&self) -> Result<&'a [u8]> {
        get_binary(self.value, self.pos)
    }

    pub fn to_json(&self) -> Result<String> {
        let mut out = String::new();
        write_json(self.value, self.metadata, self.pos, &mut out)?;
        Ok(out)
    }

    /// Returns the field names of an object in its encoded order.
    pub fn object_keys(&self) -> Result<Option<Vec<&'a str>>> {
        if self.kind()? != VariantKind::Object {
            return Ok(None);
        }
        let layout = object_layout(self.value, self.pos)?;
        let keys = (0..layout.size)
            .map(|index| {
                let id = read_unsigned(
                    self.value,
                    layout.id_start + layout.id_size * index,
                    layout.id_size,
                )?;
                get_metadata_key_ref(self.metadata, id)
            })
            .collect::<Result<_>>()?;
        Ok(Some(keys))
    }

    pub(crate) fn get_field_by_key(&self, key: &str) -> Result<Option<VariantRef<'a>>> {
        let layout = object_layout(self.value, self.pos)?;
        if layout.size < BINARY_SEARCH_THRESHOLD {
            for i in 0..layout.size {
                let id = read_unsigned(
                    self.value,
                    layout.id_start + layout.id_size * i,
                    layout.id_size,
                )?;
                if key == get_metadata_key_ref(self.metadata, id)? {
                    let offset = read_unsigned(
                        self.value,
                        layout.offset_start + layout.offset_size * i,
                        layout.offset_size,
                    )?;
                    return VariantRef::new_at(
                        self.value,
                        self.metadata,
                        layout.data_start + offset,
                    )
                    .map(Some);
                }
            }
        } else {
            let mut low = 0usize;
            let mut high = layout.size;
            while low < high {
                let mid = low + (high - low) / 2;
                let id = read_unsigned(
                    self.value,
                    layout.id_start + layout.id_size * mid,
                    layout.id_size,
                )?;
                match java_string_cmp(get_metadata_key_ref(self.metadata, id)?, key) {
                    std::cmp::Ordering::Less => low = mid + 1,
                    std::cmp::Ordering::Greater => high = mid,
                    std::cmp::Ordering::Equal => {
                        let offset = read_unsigned(
                            self.value,
                            layout.offset_start + layout.offset_size * mid,
                            layout.offset_size,
                        )?;
                        return VariantRef::new_at(
                            self.value,
                            self.metadata,
                            layout.data_start + offset,
                        )
                        .map(Some);
                    }
                }
            }
        }
        Ok(None)
    }

    fn get_element_at_index(&self, index: usize) -> Result<Option<VariantRef<'a>>> {
        let layout = array_layout(self.value, self.pos)?;
        if index >= layout.size {
            return Ok(None);
        }
        let offset = read_unsigned(
            self.value,
            layout.offset_start + layout.offset_size * index,
            layout.offset_size,
        )?;
        VariantRef::new_at(self.value, self.metadata, layout.data_start + offset).map(Some)
    }
}

pub(crate) const VARIANT_METADATA_FIELD_NAME: &str = "metadata";
pub(crate) const VARIANT_VALUE_FIELD_NAME: &str = "value";
pub(crate) const VARIANT_TYPED_VALUE_FIELD_NAME: &str = "typed_value";

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ShreddedValue {
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Decimal128(i128),
    String(String),
    Binary(Vec<u8>),
    Date32(i32),
    Timestamp(i64),
    Row(ShreddedRow),
    List(Vec<ShreddedRow>),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ShreddedRow {
    fields: Vec<Option<ShreddedValue>>,
}

impl ShreddedRow {
    pub(crate) fn new(num_fields: usize) -> Self {
        Self {
            fields: vec![None; num_fields],
        }
    }

    pub(crate) fn field(&self, idx: usize) -> Option<&ShreddedValue> {
        self.fields.get(idx)?.as_ref()
    }

    pub(crate) fn set(&mut self, idx: usize, value: ShreddedValue) -> Result<()> {
        let Some(slot) = self.fields.get_mut(idx) else {
            return data_invalid("Invalid Variant shredding row index");
        };
        *slot = Some(value);
        Ok(())
    }

    pub(crate) fn fields(&self) -> &[Option<ShreddedValue>] {
        &self.fields
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum VariantScalarSchema {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal { precision: u8, scale: i8 },
    String,
    Binary,
    Date32,
    Timestamp,
    TimestampNtz,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VariantObjectField {
    pub(crate) field_name: String,
    pub(crate) schema: VariantSchema,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VariantSchema {
    pub(crate) typed_idx: Option<usize>,
    pub(crate) variant_idx: Option<usize>,
    pub(crate) top_level_metadata_idx: Option<usize>,
    pub(crate) num_fields: usize,
    pub(crate) scalar_schema: Option<VariantScalarSchema>,
    pub(crate) object_schema: Option<Vec<VariantObjectField>>,
    pub(crate) object_schema_map: HashMap<String, usize>,
    object_schema_order: Vec<usize>,
    pub(crate) array_schema: Option<Box<VariantSchema>>,
}

impl VariantSchema {
    pub(crate) fn is_unshredded(&self) -> bool {
        self.top_level_metadata_idx.is_some()
            && self.variant_idx.is_some()
            && self.typed_idx.is_none()
    }

    fn object_field_index(&self, name: &str) -> Option<usize> {
        self.object_schema_map.get(name).copied()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VariantKind {
    Object,
    Array,
    Null,
    Boolean,
    Long,
    String,
    Double,
    Decimal,
    Date,
    Timestamp,
    TimestampNtz,
    Float,
    Binary,
    Uuid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VariantDecimal {
    pub unscaled: i128,
    pub precision: u8,
    pub scale: i8,
}

impl VariantDecimal {
    pub fn to_plain_string(self) -> String {
        decimal_to_plain_string(self.unscaled, self.scale, true)
    }
}

pub fn validate_payload(value: &[u8], metadata: &[u8]) -> Result<()> {
    if metadata.is_empty() || (metadata[0] & VERSION_MASK) != VERSION {
        return data_invalid("Malformed Variant metadata version");
    }
    if value.len() > SIZE_LIMIT || metadata.len() > SIZE_LIMIT {
        return data_invalid("Variant value or metadata exceeds constructor size limit");
    }
    validate_metadata(metadata)?;
    let root_size = validate_value(value, metadata, 0, 0)?;
    if root_size != value.len() {
        return data_invalid("Malformed Variant root size");
    }
    Ok(())
}

fn validate_metadata(metadata: &[u8]) -> Result<()> {
    if metadata.len() <= MAX_CACHED_VARIANT_METADATA_BYTES
        && VALIDATED_METADATA.with(|cached| cached.borrow().iter().any(|entry| entry == metadata))
    {
        return Ok(());
    }
    let offset_size = metadata_offset_size(metadata)?;
    let dict_size = read_unsigned(metadata, 1, offset_size)?;
    let offset_start = 1 + offset_size;
    let string_start = offset_start + (dict_size + 1) * offset_size;
    check_range(metadata, offset_start, (dict_size + 1) * offset_size)?;
    let string_size = read_unsigned(
        metadata,
        offset_start + dict_size * offset_size,
        offset_size,
    )?;
    if string_start.checked_add(string_size) != Some(metadata.len()) {
        return data_invalid("Malformed Variant metadata size");
    }

    let mut previous_offset = 0usize;
    let mut seen = HashSet::with_capacity(dict_size);
    for id in 0..dict_size {
        let offset = read_unsigned(metadata, offset_start + id * offset_size, offset_size)?;
        let next_offset =
            read_unsigned(metadata, offset_start + (id + 1) * offset_size, offset_size)?;
        if offset != previous_offset || offset > next_offset || next_offset > string_size {
            return data_invalid("Malformed Variant metadata offsets");
        }
        previous_offset = next_offset;
        let bytes = &metadata[string_start + offset..string_start + next_offset];
        let key = std::str::from_utf8(bytes).map_err(|e| Error::DataInvalid {
            message: "Malformed Variant metadata UTF-8".to_string(),
            source: Some(Box::new(e)),
        })?;
        if !seen.insert(key) {
            return data_invalid("Malformed Variant metadata duplicate key");
        }
    }
    if metadata.len() <= MAX_CACHED_VARIANT_METADATA_BYTES {
        VALIDATED_METADATA.with(|cached| {
            let mut cached = cached.borrow_mut();
            let mut total_bytes = cached.iter().map(Vec::len).sum::<usize>();
            while cached.len() >= MAX_CACHED_VARIANT_METADATA_ENTRIES
                || total_bytes + metadata.len() > MAX_CACHED_VARIANT_METADATA_TOTAL_BYTES
            {
                if let Some(evicted) = cached.pop_front() {
                    total_bytes -= evicted.len();
                }
            }
            cached.push_back(metadata.to_vec());
        });
    }
    Ok(())
}

// Indexed keys belong to the exact, validated dictionary retained by the
// bounded rebuild cache. Value structure and key IDs still require validation.
#[derive(Clone, Copy)]
enum MetadataKeys<'a> {
    Encoded(&'a [u8]),
    Indexed(&'a [u8], &'a [u32]),
}

impl<'a> MetadataKeys<'a> {
    fn get(self, id: usize) -> Result<&'a str> {
        match self {
            Self::Encoded(bytes) => get_metadata_key_ref(bytes, id),
            Self::Indexed(bytes, offsets) => {
                let next = id.checked_add(1).ok_or_else(|| Error::DataInvalid {
                    message: "Malformed Variant metadata dictionary id".to_string(),
                    source: None,
                })?;
                let (Some(&start), Some(&end)) = (offsets.get(id), offsets.get(next)) else {
                    return data_invalid("Malformed Variant metadata dictionary id");
                };
                let key =
                    bytes
                        .get(start as usize..end as usize)
                        .ok_or_else(|| Error::DataInvalid {
                            message: "Malformed Variant metadata offsets".to_string(),
                            source: None,
                        })?;
                std::str::from_utf8(key).map_err(|e| Error::DataInvalid {
                    message: "Malformed Variant metadata UTF-8".to_string(),
                    source: Some(Box::new(e)),
                })
            }
        }
    }
}

fn validate_value(value: &[u8], metadata: &[u8], pos: usize, depth: usize) -> Result<usize> {
    validate_value_with_keys(value, MetadataKeys::Encoded(metadata), pos, depth)
}

fn validate_value_with_keys(
    value: &[u8],
    metadata: MetadataKeys<'_>,
    pos: usize,
    depth: usize,
) -> Result<usize> {
    if depth > MAX_NESTING_DEPTH {
        return data_invalid("Malformed Variant nesting depth");
    }

    match value_kind(value, pos)? {
        VariantKind::Object => validate_object(value, metadata, pos, depth),
        VariantKind::Array => validate_array(value, metadata, pos, depth),
        VariantKind::Null => validate_sized_value(value, pos, value_size(value, pos)?),
        VariantKind::Boolean => {
            get_boolean(value, pos)?;
            validate_sized_value(value, pos, value_size(value, pos)?)
        }
        VariantKind::Long
        | VariantKind::Date
        | VariantKind::Timestamp
        | VariantKind::TimestampNtz => {
            get_long(value, pos)?;
            validate_sized_value(value, pos, value_size(value, pos)?)
        }
        VariantKind::String => {
            get_string(value, pos)?;
            validate_sized_value(value, pos, value_size(value, pos)?)
        }
        VariantKind::Double => {
            get_double(value, pos)?;
            validate_sized_value(value, pos, value_size(value, pos)?)
        }
        VariantKind::Decimal => {
            get_decimal(value, pos)?;
            validate_sized_value(value, pos, value_size(value, pos)?)
        }
        VariantKind::Float => {
            get_float(value, pos)?;
            validate_sized_value(value, pos, value_size(value, pos)?)
        }
        VariantKind::Binary => {
            get_binary(value, pos)?;
            validate_sized_value(value, pos, value_size(value, pos)?)
        }
        VariantKind::Uuid => {
            get_uuid(value, pos)?;
            validate_sized_value(value, pos, value_size(value, pos)?)
        }
    }
}

fn validate_sized_value(value: &[u8], pos: usize, size: usize) -> Result<usize> {
    check_range(value, pos, size)?;
    Ok(size)
}

fn validate_object(
    value: &[u8],
    metadata: MetadataKeys<'_>,
    pos: usize,
    depth: usize,
) -> Result<usize> {
    let layout = object_layout(value, pos)?;
    validate_object_layout::<false>(value, metadata, pos, depth, layout)
}

/// Proof for one root object's ID sequence under one exact dictionary. No offsets,
/// child types, child lengths or values are trusted between calls.
#[derive(Default)]
pub(crate) struct RootIdOrder {
    dictionary: Vec<u8>,
    header_and_ids: Vec<u8>,
}

impl RootIdOrder {
    pub(crate) fn validate(&mut self, value: &[u8], metadata: &[u8]) -> Result<()> {
        if value.first().is_none_or(|b| b & BASIC_TYPE_MASK != OBJECT)
            || value.len() > SIZE_LIMIT
            || metadata.len() > MAX_CACHED_VARIANT_METADATA_BYTES
        {
            return validate_payload(value, metadata);
        }
        let layout = object_layout(value, 0)?;
        let ids = &value[..layout.offset_start];
        if ids == self.header_and_ids && metadata == self.dictionary {
            let root_size = validate_object_layout::<true>(
                value,
                MetadataKeys::Encoded(metadata),
                0,
                0,
                layout,
            )?;
            if root_size != value.len() {
                return data_invalid("Malformed Variant root size");
            }
            return Ok(());
        }
        validate_payload(value, metadata)?;
        if ids.len() <= MAX_CACHED_VARIANT_METADATA_BYTES {
            self.header_and_ids.clear();
            self.header_and_ids.extend_from_slice(ids);
            self.dictionary.clear();
            self.dictionary.extend_from_slice(metadata);
        }
        Ok(())
    }
}

fn validate_object_layout<const KNOWN_ID_ORDER: bool>(
    value: &[u8],
    metadata: MetadataKeys<'_>,
    pos: usize,
    depth: usize,
    layout: ObjectLayout,
) -> Result<usize> {
    let data_size = read_unsigned(
        value,
        layout.offset_start + layout.size * layout.offset_size,
        layout.offset_size,
    )?;
    let data_end = layout
        .data_start
        .checked_add(data_size)
        .ok_or_else(|| Error::DataInvalid {
            message: "Malformed Variant object offsets".to_string(),
            source: None,
        })?;
    if data_end > value.len() {
        return data_invalid("Malformed Variant object offsets");
    }

    let mut ranges = Vec::with_capacity(layout.size);
    let mut previous_key: Option<&str> = None;
    for i in 0..layout.size {
        if !KNOWN_ID_ORDER {
            let id = read_unsigned(value, layout.id_start + layout.id_size * i, layout.id_size)?;
            let key = metadata.get(id)?;
            if previous_key
                .is_some_and(|previous| java_string_cmp(previous, key) != std::cmp::Ordering::Less)
            {
                return data_invalid("Malformed Variant object key order");
            }
            previous_key = Some(key);
        }

        let offset = read_unsigned(
            value,
            layout.offset_start + layout.offset_size * i,
            layout.offset_size,
        )?;
        ranges.push(validate_child_range(
            value,
            metadata,
            layout.data_start,
            data_size,
            offset,
            depth + 1,
        )?);
    }

    let final_offset = read_unsigned(
        value,
        layout.offset_start + layout.offset_size * layout.size,
        layout.offset_size,
    )?;
    if final_offset != data_size {
        return data_invalid("Malformed Variant object offsets");
    }
    validate_ranges_cover_data(&mut ranges, data_size)?;
    Ok(layout.data_start - pos + data_size)
}

fn validate_array(
    value: &[u8],
    metadata: MetadataKeys<'_>,
    pos: usize,
    depth: usize,
) -> Result<usize> {
    let layout = array_layout(value, pos)?;
    let data_size = read_unsigned(
        value,
        layout.offset_start + layout.size * layout.offset_size,
        layout.offset_size,
    )?;
    let data_end = layout
        .data_start
        .checked_add(data_size)
        .ok_or_else(|| Error::DataInvalid {
            message: "Malformed Variant array offsets".to_string(),
            source: None,
        })?;
    if data_end > value.len() {
        return data_invalid("Malformed Variant array offsets");
    }

    let mut previous_offset = 0usize;
    for i in 0..layout.size {
        let offset = read_unsigned(
            value,
            layout.offset_start + layout.offset_size * i,
            layout.offset_size,
        )?;
        let next_offset = read_unsigned(
            value,
            layout.offset_start + layout.offset_size * (i + 1),
            layout.offset_size,
        )?;
        validate_child_value(
            value,
            metadata,
            layout.data_start,
            data_size,
            offset,
            next_offset,
            depth + 1,
        )?;
        previous_offset = validate_offset_order(previous_offset, offset, next_offset, data_size)?;
    }

    let final_offset = read_unsigned(
        value,
        layout.offset_start + layout.offset_size * layout.size,
        layout.offset_size,
    )?;
    if final_offset != data_size || final_offset < previous_offset {
        return data_invalid("Malformed Variant array offsets");
    }
    Ok(layout.data_start - pos + data_size)
}

fn validate_child_value(
    value: &[u8],
    metadata: MetadataKeys<'_>,
    data_start: usize,
    data_size: usize,
    offset: usize,
    next_offset: usize,
    depth: usize,
) -> Result<()> {
    if offset > next_offset || next_offset > data_size {
        return data_invalid("Malformed Variant offsets");
    }
    let child_pos = data_start
        .checked_add(offset)
        .ok_or_else(|| Error::DataInvalid {
            message: "Malformed Variant offsets".to_string(),
            source: None,
        })?;
    let child_size = validate_value_with_keys(value, metadata, child_pos, depth)?;
    if child_size != next_offset - offset {
        return data_invalid("Malformed Variant child size");
    }
    Ok(())
}

fn validate_child_range(
    value: &[u8],
    metadata: MetadataKeys<'_>,
    data_start: usize,
    data_size: usize,
    offset: usize,
    depth: usize,
) -> Result<(usize, usize)> {
    if offset > data_size {
        return data_invalid("Malformed Variant offsets");
    }
    let child_pos = data_start
        .checked_add(offset)
        .ok_or_else(|| Error::DataInvalid {
            message: "Malformed Variant offsets".to_string(),
            source: None,
        })?;
    let child_size = validate_value_with_keys(value, metadata, child_pos, depth)?;
    let end = offset
        .checked_add(child_size)
        .ok_or_else(|| Error::DataInvalid {
            message: "Malformed Variant offsets".to_string(),
            source: None,
        })?;
    if end > data_size {
        return data_invalid("Malformed Variant offsets");
    }
    Ok((offset, end))
}

fn validate_ranges_cover_data(ranges: &mut [(usize, usize)], data_size: usize) -> Result<()> {
    ranges.sort_unstable_by_key(|(start, _)| *start);
    let mut expected_start = 0usize;
    for (start, end) in ranges {
        if *start != expected_start || *end < *start {
            return data_invalid("Malformed Variant offsets");
        }
        expected_start = *end;
    }
    if expected_start != data_size {
        return data_invalid("Malformed Variant offsets");
    }
    Ok(())
}

fn validate_offset_order(
    previous_offset: usize,
    offset: usize,
    next_offset: usize,
    data_size: usize,
) -> Result<usize> {
    if offset != previous_offset || offset > next_offset || next_offset > data_size {
        return data_invalid("Malformed Variant offsets");
    }
    Ok(next_offset)
}

fn data_invalid<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::DataInvalid {
        message: message.into(),
        source: None,
    })
}

fn primitive_header(type_info: u8) -> u8 {
    (type_info << BASIC_TYPE_BITS) | PRIMITIVE
}

fn short_str_header(size: usize) -> u8 {
    ((size as u8) << BASIC_TYPE_BITS) | SHORT_STR
}

fn object_header(large_size: bool, id_size: usize, offset_size: usize) -> u8 {
    (((large_size as u8) << (BASIC_TYPE_BITS + 4))
        | (((id_size - 1) as u8) << (BASIC_TYPE_BITS + 2))
        | (((offset_size - 1) as u8) << BASIC_TYPE_BITS))
        | OBJECT
}

fn array_header(large_size: bool, offset_size: usize) -> u8 {
    (((large_size as u8) << (BASIC_TYPE_BITS + 2)) | (((offset_size - 1) as u8) << BASIC_TYPE_BITS))
        | ARRAY
}

fn integer_size(value: usize) -> Result<usize> {
    if value > SIZE_LIMIT {
        return data_invalid("Variant value exceeds size limit");
    }
    Ok(if value <= U8_MAX {
        1
    } else if value <= U16_MAX {
        2
    } else if value <= U24_MAX {
        3
    } else {
        4
    })
}

fn check_index(bytes: &[u8], pos: usize) -> Result<()> {
    if pos >= bytes.len() {
        return data_invalid("Malformed Variant");
    }
    Ok(())
}

fn check_range(bytes: &[u8], pos: usize, len: usize) -> Result<()> {
    if len == 0 {
        return Ok(());
    }
    let end = pos
        .checked_add(len)
        .and_then(|v| v.checked_sub(1))
        .ok_or_else(|| Error::DataInvalid {
            message: "Malformed Variant".to_string(),
            source: None,
        })?;
    check_index(bytes, end)
}

fn write_le_at(bytes: &mut [u8], pos: usize, value: usize, num_bytes: usize) {
    for i in 0..num_bytes {
        bytes[pos + i] = ((value >> (8 * i)) & 0xff) as u8;
    }
}

fn push_signed_le(bytes: &mut Vec<u8>, value: i128, num_bytes: usize) {
    for i in 0..num_bytes {
        bytes.push(((value >> (8 * i)) & 0xff) as u8);
    }
}

fn read_unsigned(bytes: &[u8], pos: usize, num_bytes: usize) -> Result<usize> {
    check_range(bytes, pos, num_bytes)?;
    let mut result = 0usize;
    for i in 0..num_bytes {
        result |= (bytes[pos + i] as usize) << (8 * i);
    }
    Ok(result)
}

fn read_signed(bytes: &[u8], pos: usize, num_bytes: usize) -> Result<i64> {
    check_range(bytes, pos, num_bytes)?;
    let mut result = 0i64;
    for i in 0..num_bytes {
        result |= (bytes[pos + i] as i64) << (8 * i);
    }
    let shift = 64 - num_bytes * 8;
    Ok((result << shift) >> shift)
}

fn value_kind(value: &[u8], pos: usize) -> Result<VariantKind> {
    check_index(value, pos)?;
    let basic_type = value[pos] & BASIC_TYPE_MASK;
    let type_info = (value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK;
    Ok(match basic_type {
        SHORT_STR => VariantKind::String,
        OBJECT => VariantKind::Object,
        ARRAY => VariantKind::Array,
        _ => match type_info {
            NULL => VariantKind::Null,
            TRUE | FALSE => VariantKind::Boolean,
            INT1 | INT2 | INT4 | INT8 => VariantKind::Long,
            DOUBLE => VariantKind::Double,
            DECIMAL4 | DECIMAL8 | DECIMAL16 => VariantKind::Decimal,
            DATE => VariantKind::Date,
            TIMESTAMP => VariantKind::Timestamp,
            TIMESTAMP_NTZ => VariantKind::TimestampNtz,
            FLOAT => VariantKind::Float,
            BINARY => VariantKind::Binary,
            LONG_STR => VariantKind::String,
            UUID => VariantKind::Uuid,
            _ => return data_invalid(format!("Unknown primitive type in Variant: {type_info}")),
        },
    })
}

fn value_size(value: &[u8], pos: usize) -> Result<usize> {
    check_index(value, pos)?;
    let basic_type = value[pos] & BASIC_TYPE_MASK;
    let type_info = (value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK;
    match basic_type {
        SHORT_STR => Ok(1 + type_info as usize),
        OBJECT => {
            let layout = object_layout(value, pos)?;
            let data_size = read_unsigned(
                value,
                layout.offset_start + layout.size * layout.offset_size,
                layout.offset_size,
            )?;
            Ok(layout.data_start - pos + data_size)
        }
        ARRAY => {
            let layout = array_layout(value, pos)?;
            let data_size = read_unsigned(
                value,
                layout.offset_start + layout.size * layout.offset_size,
                layout.offset_size,
            )?;
            Ok(layout.data_start - pos + data_size)
        }
        _ => match type_info {
            NULL | TRUE | FALSE => Ok(1),
            INT1 => Ok(2),
            INT2 => Ok(3),
            INT4 | DATE | FLOAT => Ok(5),
            INT8 | DOUBLE | TIMESTAMP | TIMESTAMP_NTZ => Ok(9),
            DECIMAL4 => Ok(6),
            DECIMAL8 => Ok(10),
            DECIMAL16 => Ok(18),
            BINARY | LONG_STR => {
                let len = read_unsigned(value, pos + 1, U32_SIZE)?;
                Ok(1 + U32_SIZE + len)
            }
            UUID => Ok(17),
            _ => data_invalid(format!("Unknown primitive type in Variant: {type_info}")),
        },
    }
}

#[derive(Clone, Copy)]
struct ObjectLayout {
    size: usize,
    id_size: usize,
    offset_size: usize,
    id_start: usize,
    offset_start: usize,
    data_start: usize,
}

fn object_layout(value: &[u8], pos: usize) -> Result<ObjectLayout> {
    check_index(value, pos)?;
    if (value[pos] & BASIC_TYPE_MASK) != OBJECT {
        return data_invalid("Expected Variant object");
    }
    let type_info = (value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK;
    let large_size = ((type_info >> 4) & 0x1) != 0;
    let size_bytes = if large_size { U32_SIZE } else { 1 };
    let size = read_unsigned(value, pos + 1, size_bytes)?;
    let id_size = ((type_info >> 2) & 0x3) as usize + 1;
    let offset_size = (type_info & 0x3) as usize + 1;
    let id_start = pos + 1 + size_bytes;
    let offset_start = id_start + size * id_size;
    let data_start = offset_start + (size + 1) * offset_size;
    check_range(value, id_start, size * id_size)?;
    check_range(value, offset_start, (size + 1) * offset_size)?;
    Ok(ObjectLayout {
        size,
        id_size,
        offset_size,
        id_start,
        offset_start,
        data_start,
    })
}

#[derive(Clone, Copy)]
struct ArrayLayout {
    size: usize,
    offset_size: usize,
    offset_start: usize,
    data_start: usize,
}

fn array_layout(value: &[u8], pos: usize) -> Result<ArrayLayout> {
    check_index(value, pos)?;
    if (value[pos] & BASIC_TYPE_MASK) != ARRAY {
        return data_invalid("Expected Variant array");
    }
    let type_info = (value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK;
    let large_size = ((type_info >> 2) & 0x1) != 0;
    let size_bytes = if large_size { U32_SIZE } else { 1 };
    let size = read_unsigned(value, pos + 1, size_bytes)?;
    let offset_size = (type_info & 0x3) as usize + 1;
    let offset_start = pos + 1 + size_bytes;
    let data_start = offset_start + (size + 1) * offset_size;
    check_range(value, offset_start, (size + 1) * offset_size)?;
    Ok(ArrayLayout {
        size,
        offset_size,
        offset_start,
        data_start,
    })
}

fn metadata_offset_size(metadata: &[u8]) -> Result<usize> {
    check_index(metadata, 0)?;
    if (metadata[0] & VERSION_MASK) != VERSION {
        return data_invalid("Malformed Variant metadata version");
    }
    Ok(((metadata[0] >> 6) & 0x3) as usize + 1)
}

fn get_metadata_key(metadata: &[u8], id: usize) -> Result<String> {
    Ok(get_metadata_key_ref(metadata, id)?.to_string())
}

fn get_metadata_key_ref(metadata: &[u8], id: usize) -> Result<&str> {
    let offset_size = metadata_offset_size(metadata)?;
    let dict_size = read_unsigned(metadata, 1, offset_size)?;
    if id >= dict_size {
        return data_invalid("Malformed Variant metadata dictionary id");
    }
    let string_start = 1 + (dict_size + 2) * offset_size;
    let offset = read_unsigned(metadata, 1 + (id + 1) * offset_size, offset_size)?;
    let next_offset = read_unsigned(metadata, 1 + (id + 2) * offset_size, offset_size)?;
    if offset > next_offset {
        return data_invalid("Malformed Variant metadata offsets");
    }
    check_range(metadata, string_start + offset, next_offset - offset)?;
    let bytes = &metadata[string_start + offset..string_start + next_offset];
    std::str::from_utf8(bytes).map_err(|e| Error::DataInvalid {
        message: "Malformed Variant metadata UTF-8".to_string(),
        source: Some(Box::new(e)),
    })
}

fn get_boolean(value: &[u8], pos: usize) -> Result<bool> {
    check_index(value, pos)?;
    let basic_type = value[pos] & BASIC_TYPE_MASK;
    let type_info = (value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK;
    if basic_type != PRIMITIVE || (type_info != TRUE && type_info != FALSE) {
        return data_invalid("Expected Variant boolean");
    }
    Ok(type_info == TRUE)
}

fn get_long(value: &[u8], pos: usize) -> Result<i64> {
    check_index(value, pos)?;
    if (value[pos] & BASIC_TYPE_MASK) != PRIMITIVE {
        return data_invalid("Expected Variant long/date/timestamp");
    }
    match (value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK {
        INT1 => read_signed(value, pos + 1, 1),
        INT2 => read_signed(value, pos + 1, 2),
        INT4 | DATE => read_signed(value, pos + 1, 4),
        INT8 | TIMESTAMP | TIMESTAMP_NTZ => read_signed(value, pos + 1, 8),
        _ => data_invalid("Expected Variant long/date/timestamp"),
    }
}

fn get_double(value: &[u8], pos: usize) -> Result<f64> {
    check_index(value, pos)?;
    if (value[pos] & BASIC_TYPE_MASK) != PRIMITIVE
        || ((value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK) != DOUBLE
    {
        return data_invalid("Expected Variant double");
    }
    Ok(f64::from_bits(read_signed(value, pos + 1, 8)? as u64))
}

fn get_float(value: &[u8], pos: usize) -> Result<f32> {
    check_index(value, pos)?;
    if (value[pos] & BASIC_TYPE_MASK) != PRIMITIVE
        || ((value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK) != FLOAT
    {
        return data_invalid("Expected Variant float");
    }
    Ok(f32::from_bits(read_signed(value, pos + 1, 4)? as u32))
}

fn get_string(value: &[u8], pos: usize) -> Result<String> {
    check_index(value, pos)?;
    let basic_type = value[pos] & BASIC_TYPE_MASK;
    let type_info = (value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK;
    let (start, len) = if basic_type == SHORT_STR {
        (pos + 1, type_info as usize)
    } else if basic_type == PRIMITIVE && type_info == LONG_STR {
        (pos + 1 + U32_SIZE, read_unsigned(value, pos + 1, U32_SIZE)?)
    } else {
        return data_invalid("Expected Variant string");
    };
    check_range(value, start, len)?;
    std::str::from_utf8(&value[start..start + len])
        .map(|v| v.to_string())
        .map_err(|e| Error::DataInvalid {
            message: "Malformed Variant string UTF-8".to_string(),
            source: Some(Box::new(e)),
        })
}

fn get_binary(value: &[u8], pos: usize) -> Result<&[u8]> {
    check_index(value, pos)?;
    if (value[pos] & BASIC_TYPE_MASK) != PRIMITIVE
        || ((value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK) != BINARY
    {
        return data_invalid("Expected Variant binary");
    }
    let len = read_unsigned(value, pos + 1, U32_SIZE)?;
    let start = pos + 1 + U32_SIZE;
    check_range(value, start, len)?;
    Ok(&value[start..start + len])
}

fn get_uuid(value: &[u8], pos: usize) -> Result<uuid::Uuid> {
    check_index(value, pos)?;
    if (value[pos] & BASIC_TYPE_MASK) != PRIMITIVE
        || ((value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK) != UUID
    {
        return data_invalid("Expected Variant UUID");
    }
    check_range(value, pos + 1, 16)?;
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&value[pos + 1..pos + 17]);
    Ok(uuid::Uuid::from_bytes(bytes))
}

fn get_decimal(value: &[u8], pos: usize) -> Result<VariantDecimal> {
    check_index(value, pos)?;
    if (value[pos] & BASIC_TYPE_MASK) != PRIMITIVE {
        return data_invalid("Expected Variant decimal");
    }
    let type_info = (value[pos] >> BASIC_TYPE_BITS) & TYPE_INFO_MASK;
    let scale = value
        .get(pos + 1)
        .copied()
        .ok_or_else(|| Error::DataInvalid {
            message: "Malformed Variant decimal".to_string(),
            source: None,
        })? as i8;
    let (unscaled, max_precision) = match type_info {
        DECIMAL4 => (
            read_signed(value, pos + 2, 4)? as i128,
            MAX_DECIMAL4_PRECISION,
        ),
        DECIMAL8 => (
            read_signed(value, pos + 2, 8)? as i128,
            MAX_DECIMAL8_PRECISION,
        ),
        DECIMAL16 => {
            check_range(value, pos + 2, 16)?;
            let mut bytes = [0u8; 16];
            bytes.copy_from_slice(&value[pos + 2..pos + 18]);
            (i128::from_le_bytes(bytes), MAX_DECIMAL16_PRECISION)
        }
        _ => return data_invalid("Expected Variant decimal"),
    };
    let precision = decimal_precision(unscaled);
    if precision > max_precision || scale < 0 || scale as u8 > max_precision {
        return data_invalid("Malformed Variant decimal precision or scale");
    }
    Ok(VariantDecimal {
        unscaled,
        precision,
        scale,
    })
}

/// A non-finite float/double serializes as a quoted `"Infinity"` /
/// `"-Infinity"` / `"NaN"` token, matching Java `GenericVariant.toJson`
/// (`appendQuoted(sb, Double.toString(d))`). Rust's `to_string` would emit a
/// bare `inf`/`NaN`, which is not valid JSON and breaks any downstream parser.
fn non_finite_json_token(d: f64) -> &'static str {
    if d.is_nan() {
        "\"NaN\""
    } else if d > 0.0 {
        "\"Infinity\""
    } else {
        "\"-Infinity\""
    }
}

fn write_json(value: &[u8], metadata: &[u8], pos: usize, out: &mut String) -> Result<()> {
    match value_kind(value, pos)? {
        VariantKind::Object => {
            let layout = object_layout(value, pos)?;
            out.push('{');
            for i in 0..layout.size {
                if i != 0 {
                    out.push(',');
                }
                let id =
                    read_unsigned(value, layout.id_start + layout.id_size * i, layout.id_size)?;
                let key = get_metadata_key(metadata, id)?;
                out.push_str(
                    &serde_json::to_string(&key).map_err(|e| Error::DataInvalid {
                        message: "Failed to escape Variant object key".to_string(),
                        source: Some(Box::new(e)),
                    })?,
                );
                out.push(':');
                let offset = read_unsigned(
                    value,
                    layout.offset_start + layout.offset_size * i,
                    layout.offset_size,
                )?;
                write_json(value, metadata, layout.data_start + offset, out)?;
            }
            out.push('}');
        }
        VariantKind::Array => {
            let layout = array_layout(value, pos)?;
            out.push('[');
            for i in 0..layout.size {
                if i != 0 {
                    out.push(',');
                }
                let offset = read_unsigned(
                    value,
                    layout.offset_start + layout.offset_size * i,
                    layout.offset_size,
                )?;
                write_json(value, metadata, layout.data_start + offset, out)?;
            }
            out.push(']');
        }
        VariantKind::Null => out.push_str("null"),
        VariantKind::Boolean => out.push_str(if get_boolean(value, pos)? {
            "true"
        } else {
            "false"
        }),
        VariantKind::Long => out.push_str(&get_long(value, pos)?.to_string()),
        VariantKind::String => out.push_str(
            &serde_json::to_string(&get_string(value, pos)?).map_err(|e| Error::DataInvalid {
                message: "Failed to escape Variant string".to_string(),
                source: Some(Box::new(e)),
            })?,
        ),
        VariantKind::Double => {
            let d = get_double(value, pos)?;
            if d.is_finite() {
                out.push_str(&d.to_string());
            } else {
                out.push_str(non_finite_json_token(d));
            }
        }
        VariantKind::Decimal => out.push_str(&get_decimal(value, pos)?.to_plain_string()),
        VariantKind::Float => {
            let f = get_float(value, pos)?;
            if f.is_finite() {
                out.push_str(&f.to_string());
            } else {
                out.push_str(non_finite_json_token(f as f64));
            }
        }
        VariantKind::Binary => {
            let encoded = general_purpose::STANDARD.encode(get_binary(value, pos)?);
            out.push_str(
                &serde_json::to_string(&encoded).map_err(|e| Error::DataInvalid {
                    message: "Failed to encode Variant binary".to_string(),
                    source: Some(Box::new(e)),
                })?,
            );
        }
        VariantKind::Uuid => out.push_str(
            &serde_json::to_string(&get_uuid(value, pos)?.to_string()).map_err(|e| {
                Error::DataInvalid {
                    message: "Failed to stringify Variant UUID".to_string(),
                    source: Some(Box::new(e)),
                }
            })?,
        ),
        VariantKind::Date | VariantKind::Timestamp | VariantKind::TimestampNtz => {
            out.push_str(
                &serde_json::to_string(&get_long(value, pos)?.to_string()).map_err(|e| {
                    Error::DataInvalid {
                        message: "Failed to stringify Variant value".to_string(),
                        source: Some(Box::new(e)),
                    }
                })?,
            );
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PathSegment {
    Key(String),
    Index(usize),
}

pub(crate) fn parse_path(path: &str) -> Result<Vec<PathSegment>> {
    let bytes = path.as_bytes();
    if !bytes.starts_with(b"$") {
        return data_invalid(format!("Invalid Variant path: {path}"));
    }
    let mut pos = 1usize;
    let mut segments = Vec::new();
    while pos < bytes.len() {
        match bytes[pos] {
            b'.' => {
                pos += 1;
                let start = pos;
                while pos < bytes.len() && bytes[pos] != b'.' && bytes[pos] != b'[' {
                    pos += 1;
                }
                if start == pos {
                    return data_invalid(format!("Invalid Variant path: {path}"));
                }
                segments.push(PathSegment::Key(path[start..pos].to_string()));
            }
            b'[' => {
                pos += 1;
                if pos >= bytes.len() {
                    return data_invalid(format!("Invalid Variant path: {path}"));
                }
                if bytes[pos] == b'\'' || bytes[pos] == b'"' {
                    let quote = bytes[pos];
                    pos += 1;
                    let start = pos;
                    while pos < bytes.len() && bytes[pos] != quote {
                        pos += 1;
                    }
                    if pos >= bytes.len() || pos + 1 >= bytes.len() || bytes[pos + 1] != b']' {
                        return data_invalid(format!("Invalid Variant path: {path}"));
                    }
                    segments.push(PathSegment::Key(path[start..pos].to_string()));
                    pos += 2;
                } else {
                    let start = pos;
                    while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                        pos += 1;
                    }
                    if start == pos || pos >= bytes.len() || bytes[pos] != b']' {
                        return data_invalid(format!("Invalid Variant path: {path}"));
                    }
                    let index =
                        path[start..pos]
                            .parse::<usize>()
                            .map_err(|e| Error::DataInvalid {
                                message: format!("Invalid Variant path index: {path}"),
                                source: Some(Box::new(e)),
                            })?;
                    segments.push(PathSegment::Index(index));
                    pos += 1;
                }
            }
            _ => return data_invalid(format!("Invalid Variant path: {path}")),
        }
    }
    Ok(segments)
}

/// Return the literal key selected by a one-segment object path.
///
/// Variant extraction read types carry SQL-style paths. The vectorized
/// numeric projection can batch literal top-level keys, while nested paths
/// continue through the general `variant_get` implementation.
pub(crate) fn top_level_path_key(path: &str) -> Result<Option<String>> {
    let segments = parse_path(path)?;
    Ok(match segments.as_slice() {
        [PathSegment::Key(key)] => Some(key.clone()),
        _ => None,
    })
}

#[derive(Clone)]
struct FieldEntry<K = String> {
    key: K,
    id: usize,
    offset: usize,
}

struct RebuildMetadata {
    bytes: Vec<u8>,
    key_ids: HashMap<String, usize>,
    key_offsets: Vec<u32>,
    estimated_bytes: usize,
}

impl RebuildMetadata {
    fn parse(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > SIZE_LIMIT {
            return data_invalid("Variant value or metadata exceeds constructor size limit");
        }
        validate_metadata(bytes)?;
        let offset_size = metadata_offset_size(bytes)?;
        let dict_size = read_unsigned(bytes, 1, offset_size)?;
        let offset_start = 1 + offset_size;
        let string_start = offset_start + (dict_size + 1) * offset_size;
        let mut key_ids = HashMap::with_capacity(dict_size);
        let mut key_offsets = Vec::with_capacity(dict_size + 1);
        for id in 0..dict_size {
            let offset = read_unsigned(bytes, offset_start + id * offset_size, offset_size)?;
            key_offsets.push((string_start + offset) as u32);
            key_ids.insert(get_metadata_key_ref(bytes, id)?.to_string(), id);
        }
        key_offsets.push(bytes.len() as u32);
        let estimated_bytes = key_ids.keys().fold(
            bytes
                .len()
                .saturating_add(
                    key_ids
                        .capacity()
                        .saturating_mul(std::mem::size_of::<(String, usize)>() + 1),
                )
                .saturating_add(
                    key_offsets
                        .capacity()
                        .saturating_mul(std::mem::size_of::<u32>()),
                ),
            |bytes, key| bytes.saturating_add(key.capacity()),
        );
        Ok(Self {
            bytes: bytes.to_vec(),
            key_ids,
            key_offsets,
            estimated_bytes,
        })
    }
}

/// Bound parsed dictionaries and compact validation results to one assembly call.
/// Arrow batches can also borrow validated metadata without copying its bytes.
#[derive(Default)]
pub(crate) struct RebuildMetadataCache<'a> {
    entries: VecDeque<Arc<RebuildMetadata>>,
    bytes: usize,
    validated: VecDeque<Box<[u8]>>,
    validated_bytes: usize,
    validated_borrowed: HashSet<&'a [u8]>,
    validated_borrowed_recent: VecDeque<&'a [u8]>,
    validated_borrowed_addresses: HashSet<(usize, usize)>,
    validated_dictionary_keys: HashSet<i32>,
}

fn recent_metadata_matches(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let sample = left.len().min(RECENT_BORROWED_METADATA_SAMPLE_BYTES);
    let middle = (left.len() - sample) / 2;
    left[left.len() - sample..] == right[right.len() - sample..]
        && left[middle..middle + sample] == right[middle..middle + sample]
        && left == right
}

impl<'a> RebuildMetadataCache<'a> {
    fn validate_compact_metadata_borrowed(
        &mut self,
        bytes: &'a [u8],
        dictionary_key: Option<i32>,
    ) -> Result<()> {
        if let Some(key) = dictionary_key {
            if !self.validated_dictionary_keys.contains(&key) {
                validate_metadata(bytes)?;
                self.validated_dictionary_keys.insert(key);
            }
            return Ok(());
        }
        // The source Arrow array is immutable throughout this cache's lifetime.
        // Check its slice address first so repeated dictionary values are O(1).
        let address = (bytes.as_ptr() as usize, bytes.len());
        if self.validated_borrowed_addresses.contains(&address) {
            return Ok(());
        }
        if let Some(index) = self
            .validated_borrowed_recent
            .iter()
            .position(|entry| recent_metadata_matches(entry, bytes))
        {
            let entry = self
                .validated_borrowed_recent
                .remove(index)
                .expect("entry exists");
            self.validated_borrowed_recent.push_back(entry);
        } else {
            if !self.validated_borrowed.contains(bytes) {
                validate_metadata(bytes)?;
                self.validated_borrowed.insert(bytes);
            }
            if self.validated_borrowed_recent.len() == RECENT_BORROWED_METADATA_ENTRIES {
                self.validated_borrowed_recent.pop_front();
            }
            self.validated_borrowed_recent.push_back(bytes);
        }
        self.validated_borrowed_addresses.insert(address);
        Ok(())
    }

    fn validate_compact_metadata(&mut self, bytes: &[u8]) -> Result<()> {
        if let Some(index) = self
            .validated
            .iter()
            .position(|entry| entry.as_ref() == bytes)
        {
            let entry = self.validated.remove(index).expect("entry exists");
            self.validated.push_back(entry);
            return Ok(());
        }
        validate_metadata(bytes)?;
        if bytes.len() <= MAX_COMPACT_METADATA_BYTES {
            while self.validated.len() >= MAX_COMPACT_METADATA_ENTRIES
                || self.validated_bytes + bytes.len() > MAX_COMPACT_METADATA_BYTES
            {
                let evicted = self.validated.pop_front().expect("cache is nonempty");
                self.validated_bytes -= evicted.len();
            }
            self.validated_bytes += bytes.len();
            self.validated.push_back(bytes.into());
        }
        Ok(())
    }

    fn get_or_parse(&mut self, bytes: &[u8]) -> Result<Arc<RebuildMetadata>> {
        if let Some(index) = self.entries.iter().position(|entry| entry.bytes == bytes) {
            let entry = self.entries.remove(index).expect("entry exists");
            self.entries.push_back(entry.clone());
            return Ok(entry);
        }

        let entry = Arc::new(RebuildMetadata::parse(bytes)?);
        if entry.estimated_bytes <= MAX_REBUILD_METADATA_BYTES {
            while self.entries.len() >= MAX_REBUILD_METADATA_ENTRIES
                || self.bytes.saturating_add(entry.estimated_bytes) > MAX_REBUILD_METADATA_BYTES
            {
                let evicted = self.entries.pop_front().expect("cache is nonempty");
                self.bytes -= evicted.estimated_bytes;
            }
            self.bytes += entry.estimated_bytes;
            self.entries.push_back(entry.clone());
        }
        Ok(entry)
    }
}

struct VariantBuilder {
    value: Vec<u8>,
    dictionary: HashMap<String, usize>,
    dictionary_keys: Vec<Vec<u8>>,
    source_metadata: Option<Arc<RebuildMetadata>>,
}

impl VariantBuilder {
    fn new() -> Self {
        Self {
            value: Vec::with_capacity(128),
            dictionary: HashMap::new(),
            dictionary_keys: Vec::new(),
            source_metadata: None,
        }
    }

    fn with_source_metadata(metadata: Arc<RebuildMetadata>) -> Self {
        let mut builder = Self::new();
        builder.source_metadata = Some(metadata);
        builder
    }

    fn source_key_id(&mut self, key: &str) -> usize {
        if let Some(id) = self
            .source_metadata
            .as_ref()
            .and_then(|metadata| metadata.key_ids.get(key).copied())
        {
            return id;
        }
        if let Some(id) = self.dictionary.get(key) {
            return *id;
        }
        // A merged shredded row can carry a typed field absent from its
        // metadata. Append its ID after the original dictionary so residual
        // values keep their existing IDs.
        let id = self.source_metadata.as_ref().map_or(0, |m| m.key_ids.len())
            + self.dictionary_keys.len();
        self.dictionary.insert(key.to_string(), id);
        self.dictionary_keys.push(key.as_bytes().to_vec());
        id
    }

    fn result(self) -> Result<GenericVariant> {
        self.result_inner(true)
    }

    // Only the shredded rebuild uses this: every residual is validated at its
    // final nesting depth, and typed values plus object/array headers are
    // emitted by this builder. Keep the general builder's full validation.
    fn result_from_validated_inputs(self) -> Result<GenericVariant> {
        self.result_inner(false)
    }

    fn result_inner(mut self, validate_output: bool) -> Result<GenericVariant> {
        if !validate_output && (self.value.is_empty() || self.value.len() > SIZE_LIMIT) {
            return data_invalid("Variant value exceeds constructor size limit");
        }
        if let Some(metadata) = &self.source_metadata {
            if self.dictionary_keys.is_empty() {
                if !validate_output && metadata.bytes.len() > SIZE_LIMIT {
                    return data_invalid(
                        "Variant value or metadata exceeds constructor size limit",
                    );
                }
                if validate_output {
                    if self.value.len() > SIZE_LIMIT {
                        return data_invalid(
                            "Variant value or metadata exceeds constructor size limit",
                        );
                    }
                    let root_size = validate_value_with_keys(
                        &self.value,
                        MetadataKeys::Indexed(&metadata.bytes, &metadata.key_offsets),
                        0,
                        0,
                    )?;
                    if root_size != self.value.len() {
                        return data_invalid("Malformed Variant root size");
                    }
                }
                return Ok(GenericVariant {
                    value: self.value,
                    metadata: metadata.bytes.clone(),
                });
            }
            let mut keys = (0..metadata.key_ids.len())
                .map(|id| get_metadata_key(&metadata.bytes, id).map(String::into_bytes))
                .collect::<Result<Vec<_>>>()?;
            keys.append(&mut self.dictionary_keys);
            self.dictionary_keys = keys;
        }
        let num_keys = self.dictionary_keys.len();
        let dictionary_string_size = self.dictionary_keys.iter().map(Vec::len).sum::<usize>();
        let max_size = dictionary_string_size.max(num_keys);
        let offset_size = integer_size(max_size)?;
        let offset_start = 1 + offset_size;
        let string_start = offset_start + (num_keys + 1) * offset_size;
        let metadata_size = string_start + dictionary_string_size;
        if metadata_size > SIZE_LIMIT {
            return data_invalid("Variant metadata exceeds size limit");
        }

        let mut metadata = vec![0u8; metadata_size];
        metadata[0] = VERSION | (((offset_size - 1) as u8) << 6);
        write_le_at(&mut metadata, 1, num_keys, offset_size);
        let mut current_offset = 0usize;
        for (i, key) in self.dictionary_keys.iter().enumerate() {
            write_le_at(
                &mut metadata,
                offset_start + i * offset_size,
                current_offset,
                offset_size,
            );
            metadata[string_start + current_offset..string_start + current_offset + key.len()]
                .copy_from_slice(key);
            current_offset += key.len();
        }
        write_le_at(
            &mut metadata,
            offset_start + num_keys * offset_size,
            current_offset,
            offset_size,
        );
        if validate_output {
            GenericVariant::from_parts(self.value, metadata)
        } else {
            if metadata.len() > SIZE_LIMIT {
                return data_invalid("Variant value or metadata exceeds constructor size limit");
            }
            Ok(GenericVariant {
                value: self.value,
                metadata,
            })
        }
    }

    fn add_key(&mut self, key: &str) -> usize {
        if let Some(id) = self.dictionary.get(key) {
            *id
        } else {
            let id = self.dictionary_keys.len();
            self.dictionary.insert(key.to_string(), id);
            self.dictionary_keys.push(key.as_bytes().to_vec());
            id
        }
    }

    fn append_null(&mut self) {
        self.value.push(primitive_header(NULL));
    }

    fn append_bool(&mut self, value: bool) {
        self.value
            .push(primitive_header(if value { TRUE } else { FALSE }));
    }

    fn append_string(&mut self, value: &str) {
        let bytes = value.as_bytes();
        if bytes.len() > MAX_SHORT_STR_SIZE {
            self.value.push(primitive_header(LONG_STR));
            let pos = self.value.len();
            self.value.resize(pos + U32_SIZE, 0);
            write_le_at(&mut self.value, pos, bytes.len(), U32_SIZE);
        } else {
            self.value.push(short_str_header(bytes.len()));
        }
        self.value.extend_from_slice(bytes);
    }

    fn append_long(&mut self, value: i64) {
        if value == value as i8 as i64 {
            self.value.push(primitive_header(INT1));
            push_signed_le(&mut self.value, value as i128, 1);
        } else if value == value as i16 as i64 {
            self.value.push(primitive_header(INT2));
            push_signed_le(&mut self.value, value as i128, 2);
        } else if value == value as i32 as i64 {
            self.value.push(primitive_header(INT4));
            push_signed_le(&mut self.value, value as i128, 4);
        } else {
            self.value.push(primitive_header(INT8));
            push_signed_le(&mut self.value, value as i128, 8);
        }
    }

    fn append_double(&mut self, value: f64) {
        self.value.push(primitive_header(DOUBLE));
        self.value.extend_from_slice(&value.to_bits().to_le_bytes());
    }

    fn append_float(&mut self, value: f32) {
        self.value.push(primitive_header(FLOAT));
        self.value.extend_from_slice(&value.to_bits().to_le_bytes());
    }

    fn append_binary(&mut self, value: &[u8]) {
        self.value.push(primitive_header(BINARY));
        let pos = self.value.len();
        self.value.resize(pos + U32_SIZE, 0);
        write_le_at(&mut self.value, pos, value.len(), U32_SIZE);
        self.value.extend_from_slice(value);
    }

    fn append_date(&mut self, value: i32) {
        self.value.push(primitive_header(DATE));
        push_signed_le(&mut self.value, value as i128, 4);
    }

    fn append_timestamp(&mut self, value: i64) {
        self.value.push(primitive_header(TIMESTAMP));
        push_signed_le(&mut self.value, value as i128, 8);
    }

    fn append_timestamp_ntz(&mut self, value: i64) {
        self.value.push(primitive_header(TIMESTAMP_NTZ));
        push_signed_le(&mut self.value, value as i128, 8);
    }

    fn append_uuid(&mut self, value: uuid::Uuid) {
        self.value.push(primitive_header(UUID));
        self.value.extend_from_slice(value.as_bytes());
    }

    fn append_decimal(&mut self, decimal: VariantDecimal) {
        if decimal.scale as u8 <= MAX_DECIMAL4_PRECISION
            && decimal.precision <= MAX_DECIMAL4_PRECISION
        {
            self.value.push(primitive_header(DECIMAL4));
            self.value.push(decimal.scale as u8);
            push_signed_le(&mut self.value, decimal.unscaled, 4);
        } else if decimal.scale as u8 <= MAX_DECIMAL8_PRECISION
            && decimal.precision <= MAX_DECIMAL8_PRECISION
        {
            self.value.push(primitive_header(DECIMAL8));
            self.value.push(decimal.scale as u8);
            push_signed_le(&mut self.value, decimal.unscaled, 8);
        } else {
            self.value.push(primitive_header(DECIMAL16));
            self.value.push(decimal.scale as u8);
            self.value
                .extend_from_slice(&decimal.unscaled.to_le_bytes());
        }
    }

    fn write_pos(&self) -> usize {
        self.value.len()
    }

    // The path-extraction builder has no source dictionary. Re-encode keys
    // there; only full-value rebuilding may copy source IDs and value bytes.
    fn append_variant_ref(&mut self, variant: VariantRef<'_>) -> Result<()> {
        match variant.kind()? {
            VariantKind::Object => {
                let start = self.write_pos();
                let mut fields = Vec::new();
                for field in variant.object_fields()? {
                    let id = self.add_key(&field.key);
                    fields.push(FieldEntry {
                        key: field.key,
                        id,
                        offset: self.write_pos() - start,
                    });
                    self.append_variant_ref(field.value)?;
                }
                self.finish_object(start, fields)
            }
            VariantKind::Array => {
                let start = self.write_pos();
                let mut offsets = Vec::new();
                for element in variant.array_elements()? {
                    offsets.push(self.write_pos() - start);
                    self.append_variant_ref(element)?;
                }
                self.finish_array(start, offsets)
            }
            VariantKind::Null => {
                self.append_null();
                Ok(())
            }
            VariantKind::Boolean => {
                self.append_bool(variant.get_boolean()?);
                Ok(())
            }
            VariantKind::Long => {
                self.append_long(variant.get_long()?);
                Ok(())
            }
            VariantKind::String => {
                self.append_string(&variant.get_string()?);
                Ok(())
            }
            VariantKind::Double => {
                self.append_double(variant.get_double()?);
                Ok(())
            }
            VariantKind::Decimal => {
                self.append_decimal(variant.get_decimal()?);
                Ok(())
            }
            VariantKind::Date => {
                self.append_date(variant.get_long()? as i32);
                Ok(())
            }
            VariantKind::Timestamp => {
                self.append_timestamp(variant.get_long()?);
                Ok(())
            }
            VariantKind::TimestampNtz => {
                self.append_timestamp_ntz(variant.get_long()?);
                Ok(())
            }
            VariantKind::Float => {
                self.append_float(variant.get_float()?);
                Ok(())
            }
            VariantKind::Binary => {
                self.append_binary(variant.get_binary()?);
                Ok(())
            }
            VariantKind::Uuid => {
                self.append_uuid(get_uuid(variant.value, variant.pos)?);
                Ok(())
            }
        }
    }

    fn finish_object<K: AsRef<str>>(
        &mut self,
        start: usize,
        mut fields: Vec<FieldEntry<K>>,
    ) -> Result<()> {
        fields.sort_by(|a, b| java_string_cmp(a.key.as_ref(), b.key.as_ref()));
        self.finish_sorted_object(start, fields)
    }

    fn finish_sorted_object<K: AsRef<str>>(
        &mut self,
        start: usize,
        fields: Vec<FieldEntry<K>>,
    ) -> Result<()> {
        for pair in fields.windows(2) {
            match java_string_cmp(pair[0].key.as_ref(), pair[1].key.as_ref()) {
                std::cmp::Ordering::Less => {}
                std::cmp::Ordering::Equal => return data_invalid("VARIANT_DUPLICATE_KEY"),
                std::cmp::Ordering::Greater => {
                    return data_invalid("Malformed Variant object key order")
                }
            }
        }

        let data_size = self.value.len() - start;
        let size = fields.len();
        let large_size = size > U8_MAX;
        let size_bytes = if large_size { U32_SIZE } else { 1 };
        let max_id = fields.iter().map(|f| f.id).max().unwrap_or(0);
        let id_size = integer_size(max_id)?;
        let offset_size = integer_size(data_size)?;
        let header_size = 1 + size_bytes + size * id_size + (size + 1) * offset_size;
        // The exact width is known only after writing the body. Shift it in
        // place rather than allocating an intermediate zero-filled header.
        let old_len = self.value.len();
        self.value.resize(old_len + header_size, 0);
        self.value.copy_within(start..old_len, start + header_size);
        self.value[start] = object_header(large_size, id_size, offset_size);
        write_le_at(&mut self.value, start + 1, size, size_bytes);
        let id_start = start + 1 + size_bytes;
        let offset_start = id_start + size * id_size;
        for (i, field) in fields.iter().enumerate() {
            write_le_at(&mut self.value, id_start + i * id_size, field.id, id_size);
            write_le_at(
                &mut self.value,
                offset_start + i * offset_size,
                field.offset,
                offset_size,
            );
        }
        write_le_at(
            &mut self.value,
            offset_start + size * offset_size,
            data_size,
            offset_size,
        );
        Ok(())
    }

    fn finish_array(&mut self, start: usize, offsets: Vec<usize>) -> Result<()> {
        let data_size = self.value.len() - start;
        let size = offsets.len();
        let large_size = size > U8_MAX;
        let size_bytes = if large_size { U32_SIZE } else { 1 };
        let offset_size = integer_size(data_size)?;
        let header_size = 1 + size_bytes + (size + 1) * offset_size;
        self.value.splice(start..start, vec![0; header_size]);
        self.value[start] = array_header(large_size, offset_size);
        write_le_at(&mut self.value, start + 1, size, size_bytes);
        let offset_start = start + 1 + size_bytes;
        for (i, offset) in offsets.iter().enumerate() {
            write_le_at(
                &mut self.value,
                offset_start + i * offset_size,
                *offset,
                offset_size,
            );
        }
        write_le_at(
            &mut self.value,
            offset_start + size * offset_size,
            data_size,
            offset_size,
        );
        Ok(())
    }
}

struct JsonVariantParser<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
    builder: VariantBuilder,
}

impl<'a> JsonVariantParser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            input,
            bytes: input.as_bytes(),
            pos: 0,
            builder: VariantBuilder::new(),
        }
    }

    fn parse(mut self) -> Result<GenericVariant> {
        self.skip_ws();
        self.parse_value()?;
        self.skip_ws();
        if self.pos != self.bytes.len() {
            return self.parse_error("Trailing characters after JSON value");
        }
        self.builder.result()
    }

    fn parse_value(&mut self) -> Result<()> {
        self.skip_ws();
        let Some(ch) = self.peek() else {
            return self.parse_error("Unexpected end of JSON input");
        };
        match ch {
            b'{' => self.parse_object(),
            b'[' => self.parse_array(),
            b'"' => {
                let value = self.parse_string()?;
                self.builder.append_string(&value);
                Ok(())
            }
            b't' => {
                self.expect_literal("true")?;
                self.builder.append_bool(true);
                Ok(())
            }
            b'f' => {
                self.expect_literal("false")?;
                self.builder.append_bool(false);
                Ok(())
            }
            b'n' => {
                self.expect_literal("null")?;
                self.builder.append_null();
                Ok(())
            }
            b'-' | b'0'..=b'9' => self.parse_number(),
            _ => self.parse_error("Unexpected JSON token"),
        }
    }

    fn parse_object(&mut self) -> Result<()> {
        self.consume(b'{')?;
        let start = self.builder.value.len();
        let mut fields = Vec::new();
        let mut seen = HashSet::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return self.builder.finish_object(start, fields);
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            if !seen.insert(key.clone()) {
                return self.parse_error("VARIANT_DUPLICATE_KEY");
            }
            self.skip_ws();
            self.consume(b':')?;
            let id = self.builder.add_key(&key);
            let offset = self.builder.value.len() - start;
            fields.push(FieldEntry { key, id, offset });
            self.parse_value()?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return self.parse_error("Expected ',' or '}' in JSON object"),
            }
        }
        self.builder.finish_object(start, fields)
    }

    fn parse_array(&mut self) -> Result<()> {
        self.consume(b'[')?;
        let start = self.builder.value.len();
        let mut offsets = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return self.builder.finish_array(start, offsets);
        }
        loop {
            offsets.push(self.builder.value.len() - start);
            self.parse_value()?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    break;
                }
                _ => return self.parse_error("Expected ',' or ']' in JSON array"),
            }
        }
        self.builder.finish_array(start, offsets)
    }

    fn parse_string(&mut self) -> Result<String> {
        self.skip_ws();
        let start = self.pos;
        self.consume(b'"')?;
        let mut escaped = false;
        while let Some(ch) = self.peek() {
            self.pos += 1;
            if escaped {
                escaped = false;
                continue;
            }
            match ch {
                b'\\' => escaped = true,
                b'"' => {
                    return serde_json::from_str(&self.input[start..self.pos]).map_err(|e| {
                        Error::DataInvalid {
                            message: "Invalid JSON string".to_string(),
                            source: Some(Box::new(e)),
                        }
                    });
                }
                _ if ch < 0x20 => return self.parse_error("Invalid control character in string"),
                _ => {}
            }
        }
        self.parse_error("Unterminated JSON string")
    }

    fn parse_number(&mut self) -> Result<()> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return self.parse_error("Invalid JSON number"),
        }
        let mut has_fraction = false;
        if self.peek() == Some(b'.') {
            has_fraction = true;
            self.pos += 1;
            let fraction_start = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == fraction_start {
                return self.parse_error("Invalid JSON number fraction");
            }
        }
        let mut has_exponent = false;
        if matches!(self.peek(), Some(b'e' | b'E')) {
            has_exponent = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let exponent_start = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == exponent_start {
                return self.parse_error("Invalid JSON number exponent");
            }
        }
        let token = &self.input[start..self.pos];
        if !has_fraction && !has_exponent {
            if let Ok(value) = token.parse::<i64>() {
                self.builder.append_long(value);
                return Ok(());
            }
        }
        if !has_exponent {
            if let Some(decimal) = parse_decimal_token(token)? {
                self.builder.append_decimal(decimal);
                return Ok(());
            }
        }
        let value = token.parse::<f64>().map_err(|e| Error::DataInvalid {
            message: format!("Invalid JSON number: {token}"),
            source: Some(Box::new(e)),
        })?;
        self.builder.append_double(value);
        Ok(())
    }

    fn expect_literal(&mut self, literal: &str) -> Result<()> {
        if self.input[self.pos..].starts_with(literal) {
            self.pos += literal.len();
            Ok(())
        } else {
            self.parse_error(format!("Expected JSON literal {literal}"))
        }
    }

    fn consume(&mut self, expected: u8) -> Result<()> {
        self.skip_ws();
        if self.peek() == Some(expected) {
            self.pos += 1;
            Ok(())
        } else {
            self.parse_error(format!("Expected '{}'", expected as char))
        }
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\n' | b'\r' | b'\t')) {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_error<T>(&self, message: impl Into<String>) -> Result<T> {
        data_invalid(format!("{} at byte {}", message.into(), self.pos))
    }
}

fn parse_decimal_token(token: &str) -> Result<Option<VariantDecimal>> {
    if !token
        .bytes()
        .all(|ch| ch == b'-' || ch == b'.' || ch.is_ascii_digit())
    {
        return Ok(None);
    }
    let negative = token.starts_with('-');
    let unsigned = token.strip_prefix('-').unwrap_or(token);
    let scale = unsigned
        .split_once('.')
        .map(|(_, fraction)| fraction.len())
        .unwrap_or(0);
    if scale > MAX_DECIMAL16_PRECISION as usize {
        return Ok(None);
    }
    let mut digits = String::with_capacity(unsigned.len());
    for ch in unsigned.bytes() {
        if ch != b'.' {
            digits.push(ch as char);
        }
    }
    let significant = digits.trim_start_matches('0');
    let precision = if significant.is_empty() {
        1
    } else {
        significant.len()
    };
    if precision > MAX_DECIMAL16_PRECISION as usize {
        return Ok(None);
    }
    let mut unscaled = digits.parse::<i128>().map_err(|e| Error::DataInvalid {
        message: format!("Invalid decimal Variant number: {token}"),
        source: Some(Box::new(e)),
    })?;
    if negative {
        unscaled = -unscaled;
    }
    Ok(Some(VariantDecimal {
        unscaled,
        precision: precision as u8,
        scale: scale as i8,
    }))
}

fn decimal_precision(unscaled: i128) -> u8 {
    let mut value = unscaled.unsigned_abs();
    if value == 0 {
        return 1;
    }
    let mut precision = 0u8;
    while value > 0 {
        precision += 1;
        value /= 10;
    }
    precision
}

fn decimal_to_plain_string(unscaled: i128, scale: i8, strip_trailing_zeros: bool) -> String {
    if scale <= 0 {
        return unscaled.to_string();
    }
    let negative = unscaled < 0;
    let digits = unscaled.unsigned_abs().to_string();
    let scale = scale as usize;
    let mut result = if digits.len() > scale {
        let split = digits.len() - scale;
        format!("{}.{}", &digits[..split], &digits[split..])
    } else {
        format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
    };
    if strip_trailing_zeros && result.contains('.') {
        while result.ends_with('0') {
            result.pop();
        }
        if result.ends_with('.') {
            result.pop();
        }
    }
    if negative && result != "0" {
        result.insert(0, '-');
    }
    result
}

/// Order two variant object keys the way Java does.
///
/// Java sorts them with `BinaryString.compareTo` (via
/// `GenericVariantBuilder.FieldEntry.compareTo`), which compares the UTF-8 bytes
/// as unsigned. That is *not* `String.compareTo`'s UTF-16 code-unit order: the
/// two disagree whenever a non-BMP key, whose surrogates are `0xD800..=0xDBFF`,
/// meets a key in `U+E000..=U+FFFF`, because UTF-16 sorts the surrogate first
/// while UTF-8 sorts the 4-byte sequence last. Rust `str` is already UTF-8, so
/// comparing the bytes is the same comparison Java makes.
fn java_string_cmp(left: &str, right: &str) -> std::cmp::Ordering {
    left.as_bytes().cmp(right.as_bytes())
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct VariantShreddingInferConfig {
    pub(crate) max_schema_depth: usize,
    pub(crate) min_field_cardinality_ratio: f64,
}

pub(crate) fn infer_variant_shredding_schema(
    variants: &[GenericVariant],
    config: &VariantShreddingInferConfig,
    max_fields_remaining: &mut usize,
) -> Result<DataType> {
    let mut simple_schema = None;
    for variant in variants {
        let schema_of_row = schema_of_variant(variant.as_ref()?, config.max_schema_depth)?;
        simple_schema = merge_inferred_schema(simple_schema, schema_of_row)?;
    }

    let min_cardinality = ((variants.len() as f64) * config.min_field_cardinality_ratio).ceil();
    finalize_inferred_schema(simple_schema, min_cardinality, max_fields_remaining)
}

fn schema_of_variant(variant: VariantRef<'_>, max_depth: usize) -> Result<Option<DataType>> {
    Ok(match variant.kind()? {
        VariantKind::Object => {
            if max_depth == 0 {
                return Ok(Some(inferred_variant_type()));
            }

            let object_fields = variant.object_fields()?;
            let mut fields = Vec::with_capacity(object_fields.len());
            for (idx, field) in object_fields.iter().enumerate() {
                let field_type = schema_of_variant(field.value, max_depth - 1)?
                    .unwrap_or_else(inferred_variant_type);
                fields.push(
                    DataField::new(idx as i32, field.key.clone(), field_type)
                        .with_description(Some("1".to_string())),
                );
            }

            for idx in 1..fields.len() {
                if java_string_cmp(fields[idx - 1].name(), fields[idx].name())
                    != std::cmp::Ordering::Less
                {
                    return data_invalid("Variant object fields must be sorted alphabetically");
                }
            }

            Some(DataType::Row(RowType::new(fields)))
        }
        VariantKind::Array => {
            if max_depth == 0 {
                return Ok(Some(inferred_variant_type()));
            }

            let mut element_type = None;
            for element in variant.array_elements()? {
                element_type = merge_inferred_schema(
                    element_type,
                    schema_of_variant(element, max_depth - 1)?,
                )?;
            }
            Some(DataType::Array(ArrayType::new(
                element_type.unwrap_or_else(inferred_variant_type),
            )))
        }
        VariantKind::Null => None,
        VariantKind::Boolean => Some(DataType::Boolean(BooleanType::new())),
        VariantKind::Long => {
            let value = variant.get_long()?;
            let precision = decimal_precision(value as i128) as u32;
            if precision <= 18 {
                Some(DataType::Decimal(DecimalType::new(precision, 0)?))
            } else {
                Some(DataType::BigInt(BigIntType::new()))
            }
        }
        VariantKind::String => Some(DataType::VarChar(VarCharType::string_type())),
        VariantKind::Double => Some(DataType::Double(DoubleType::new())),
        VariantKind::Decimal => {
            let decimal = variant.get_decimal()?;
            if decimal.scale < 0 {
                Some(inferred_variant_type())
            } else {
                let scale = decimal.scale as u32;
                let mut precision = decimal.precision as u32;
                if precision < scale {
                    precision = scale;
                }
                if precision == 0 {
                    precision = 1;
                }
                Some(DataType::Decimal(DecimalType::new(precision, scale)?))
            }
        }
        VariantKind::Date => Some(DataType::Date(DateType::new())),
        VariantKind::Timestamp => Some(DataType::LocalZonedTimestamp(
            LocalZonedTimestampType::new(LocalZonedTimestampType::DEFAULT_PRECISION)?,
        )),
        VariantKind::TimestampNtz => Some(DataType::Timestamp(TimestampType::new(
            TimestampType::DEFAULT_PRECISION,
        )?)),
        VariantKind::Float => Some(DataType::Float(FloatType::new())),
        VariantKind::Binary => Some(DataType::VarBinary(VarBinaryType::try_new(
            true,
            VarBinaryType::MAX_LENGTH,
        )?)),
        VariantKind::Uuid => Some(inferred_variant_type()),
    })
}

fn merge_inferred_schema(
    left: Option<DataType>,
    right: Option<DataType>,
) -> Result<Option<DataType>> {
    match (left, right) {
        (None, right) => Ok(right),
        (left, None) => Ok(left),
        (Some(left), Some(right)) => merge_inferred_types(left, right).map(Some),
    }
}

fn merge_inferred_types(left: DataType, right: DataType) -> Result<DataType> {
    Ok(match (&left, &right) {
        (DataType::Decimal(left), DataType::Decimal(right)) => {
            merge_inferred_decimals(left, right)?
        }
        (DataType::Decimal(decimal), DataType::BigInt(_))
        | (DataType::BigInt(_), DataType::Decimal(decimal)) => {
            merge_inferred_decimal_with_long(decimal)?
        }
        (DataType::Row(left), DataType::Row(right)) => {
            DataType::Row(merge_inferred_row_types(left, right)?)
        }
        (DataType::Array(left), DataType::Array(right)) => {
            let element_type = merge_inferred_schema(
                Some(left.element_type().clone()),
                Some(right.element_type().clone()),
            )?
            .unwrap_or_else(inferred_variant_type);
            DataType::Array(ArrayType::new(element_type))
        }
        _ if left == right => left,
        _ => inferred_variant_type(),
    })
}

fn merge_inferred_decimals(left: &DecimalType, right: &DecimalType) -> Result<DataType> {
    let scale = left.scale().max(right.scale());
    let range = (left.precision() - left.scale()).max(right.precision() - right.scale());
    if range + scale > DecimalType::MAX_PRECISION {
        Ok(inferred_variant_type())
    } else {
        Ok(DataType::Decimal(DecimalType::new(range + scale, scale)?))
    }
}

fn merge_inferred_decimal_with_long(decimal: &DecimalType) -> Result<DataType> {
    if decimal.scale() == 0 && decimal.precision() <= 18 {
        Ok(DataType::BigInt(BigIntType::new()))
    } else {
        merge_inferred_decimals(decimal, &DecimalType::new(19, 0)?)
    }
}

fn merge_inferred_row_types(left: &RowType, right: &RowType) -> Result<RowType> {
    let fields1 = left.fields();
    let fields2 = right.fields();
    let mut new_fields = Vec::new();
    let mut f1_idx = 0;
    let mut f2_idx = 0;
    let mut next_field_id = 0;
    const MAX_ROW_FIELD_SIZE: usize = 1000;

    while f1_idx < fields1.len() && f2_idx < fields2.len() && new_fields.len() < MAX_ROW_FIELD_SIZE
    {
        let field1 = &fields1[f1_idx];
        let field2 = &fields2[f2_idx];
        match java_string_cmp(field1.name(), field2.name()) {
            std::cmp::Ordering::Equal => {
                let data_type =
                    merge_inferred_types(field1.data_type().clone(), field2.data_type().clone())?;
                let count = inferred_field_count(field1)? + inferred_field_count(field2)?;
                new_fields.push(inferred_count_field(
                    next_field_id,
                    field1.name(),
                    data_type,
                    count,
                ));
                next_field_id += 1;
                f1_idx += 1;
                f2_idx += 1;
            }
            std::cmp::Ordering::Less => {
                let count = inferred_field_count(field1)?;
                new_fields.push(inferred_count_field(
                    next_field_id,
                    field1.name(),
                    field1.data_type().clone(),
                    count,
                ));
                next_field_id += 1;
                f1_idx += 1;
            }
            std::cmp::Ordering::Greater => {
                let count = inferred_field_count(field2)?;
                new_fields.push(inferred_count_field(
                    next_field_id,
                    field2.name(),
                    field2.data_type().clone(),
                    count,
                ));
                next_field_id += 1;
                f2_idx += 1;
            }
        }
    }

    while f1_idx < fields1.len() && new_fields.len() < MAX_ROW_FIELD_SIZE {
        let field = &fields1[f1_idx];
        let count = inferred_field_count(field)?;
        new_fields.push(inferred_count_field(
            next_field_id,
            field.name(),
            field.data_type().clone(),
            count,
        ));
        next_field_id += 1;
        f1_idx += 1;
    }

    while f2_idx < fields2.len() && new_fields.len() < MAX_ROW_FIELD_SIZE {
        let field = &fields2[f2_idx];
        let count = inferred_field_count(field)?;
        new_fields.push(inferred_count_field(
            next_field_id,
            field.name(),
            field.data_type().clone(),
            count,
        ));
        next_field_id += 1;
        f2_idx += 1;
    }

    Ok(RowType::new(new_fields))
}

fn inferred_field_count(field: &DataField) -> Result<f64> {
    let Some(description) = field.description() else {
        return data_invalid("Variant inferred field is missing count");
    };
    description.parse::<f64>().map_err(|e| Error::DataInvalid {
        message: format!("Invalid Variant inferred field count: {description}"),
        source: Some(Box::new(e)),
    })
}

fn inferred_count_field(id: i32, name: &str, data_type: DataType, count: f64) -> DataField {
    DataField::new(id, name.to_string(), data_type).with_description(Some(count.to_string()))
}

fn finalize_inferred_schema(
    data_type: Option<DataType>,
    min_cardinality: f64,
    max_fields_remaining: &mut usize,
) -> Result<DataType> {
    if *max_fields_remaining == 0 {
        return Ok(inferred_variant_type());
    }
    *max_fields_remaining -= 1;
    if *max_fields_remaining == 0 {
        return Ok(inferred_variant_type());
    }

    let Some(data_type) = data_type else {
        return Ok(inferred_variant_type());
    };
    if matches!(data_type, DataType::Variant(_)) {
        return Ok(inferred_variant_type());
    }

    Ok(match data_type {
        DataType::Row(row_type) => {
            let mut fields = Vec::new();
            for field in row_type.fields() {
                if inferred_field_count(field)? >= min_cardinality && *max_fields_remaining > 0 {
                    let field_type = finalize_inferred_schema(
                        Some(field.data_type().clone()),
                        min_cardinality,
                        max_fields_remaining,
                    )?;
                    fields.push(DataField::new(
                        fields.len() as i32,
                        field.name().to_string(),
                        field_type,
                    ));
                }
            }

            if fields.is_empty() {
                inferred_variant_type()
            } else {
                DataType::Row(RowType::new(fields))
            }
        }
        DataType::Array(array_type) => {
            let element_type = finalize_inferred_schema(
                Some(array_type.element_type().clone()),
                min_cardinality,
                max_fields_remaining,
            )?;
            DataType::Array(ArrayType::new(element_type))
        }
        DataType::TinyInt(_) | DataType::SmallInt(_) | DataType::Int(_) | DataType::BigInt(_) => {
            *max_fields_remaining = (*max_fields_remaining).saturating_sub(1);
            DataType::BigInt(BigIntType::new())
        }
        DataType::Decimal(decimal) => {
            *max_fields_remaining = (*max_fields_remaining).saturating_sub(1);
            if decimal.precision() <= 18 && decimal.scale() == 0 {
                DataType::BigInt(BigIntType::new())
            } else if decimal.precision() <= 18 {
                DataType::Decimal(DecimalType::new(18, decimal.scale())?)
            } else {
                DataType::Decimal(DecimalType::new(
                    DecimalType::MAX_PRECISION,
                    decimal.scale(),
                )?)
            }
        }
        other => {
            *max_fields_remaining = (*max_fields_remaining).saturating_sub(1);
            other
        }
    })
}

fn inferred_variant_type() -> DataType {
    DataType::Variant(VariantType::new())
}

pub(crate) fn variant_shredding_type(data_type: &DataType) -> Result<DataType> {
    Ok(DataType::Row(variant_shredding_row_type(
        data_type, true, false,
    )?))
}

fn variant_shredding_row_type(
    data_type: &DataType,
    is_top_level: bool,
    is_object_field: bool,
) -> Result<RowType> {
    let mut fields = Vec::new();
    // Java creates a fresh RowType builder for each wrapper. Only the root
    // contains metadata, shifting its value/typed_value IDs from 0/1 to 1/2.
    let value_id = i32::from(is_top_level);
    if is_top_level {
        fields.push(DataField::new(
            0,
            VARIANT_METADATA_FIELD_NAME.to_string(),
            variant_binary_type(false)?,
        ));
    }

    match data_type {
        DataType::Array(array_type) => {
            let element = DataType::Row(variant_shredding_row_type(
                array_type.element_type(),
                false,
                false,
            )?);
            fields.push(DataField::new(
                value_id,
                VARIANT_VALUE_FIELD_NAME.to_string(),
                variant_binary_type(true)?,
            ));
            fields.push(DataField::new(
                value_id + 1,
                VARIANT_TYPED_VALUE_FIELD_NAME.to_string(),
                DataType::Array(ArrayType::with_nullable(data_type.is_nullable(), element)),
            ));
        }
        DataType::Row(row_type) => {
            let object_fields = row_type
                .fields()
                .iter()
                .map(|field| {
                    let child =
                        DataType::Row(variant_shredding_row_type(field.data_type(), false, true)?)
                            .copy_with_nullable(false)?;
                    Ok(field.clone().with_data_type(child))
                })
                .collect::<Result<Vec<_>>>()?;
            fields.push(DataField::new(
                value_id,
                VARIANT_VALUE_FIELD_NAME.to_string(),
                variant_binary_type(true)?,
            ));
            fields.push(DataField::new(
                value_id + 1,
                VARIANT_TYPED_VALUE_FIELD_NAME.to_string(),
                DataType::Row(RowType::new(object_fields)),
            ));
        }
        DataType::Variant(_) => {
            fields.push(DataField::new(
                value_id,
                VARIANT_VALUE_FIELD_NAME.to_string(),
                variant_binary_type(is_object_field)?,
            ));
        }
        dt if scalar_schema_for_type(dt)?.is_some() => {
            fields.push(DataField::new(
                value_id,
                VARIANT_VALUE_FIELD_NAME.to_string(),
                variant_binary_type(true)?,
            ));
            fields.push(DataField::new(
                value_id + 1,
                VARIANT_TYPED_VALUE_FIELD_NAME.to_string(),
                shredding_typed_value_type(data_type)?,
            ));
        }
        other => return invalid_variant_shredding_schema(format!("{other:?}")),
    }

    Ok(RowType::new(fields))
}

/// The physical `typed_value` type for a shredded Variant scalar.
///
/// The Variant binary stores timestamps as microseconds (encoding type codes 12
/// and 13 are `TIMESTAMP(MICROS)` / `TIMESTAMP_NTZ(MICROS)`), and the shredding
/// spec requires the shredded `typed_value` to use microseconds too. A
/// configured shredding schema may nonetheless declare another precision (e.g.
/// `TIMESTAMP(3)`); if that flowed through verbatim, the writer would place the
/// microsecond value into a millisecond/second/nanosecond column and annotate it
/// as such, so any precision-aware reader (Spark, DuckDB, Arrow, Java
/// `Timestamp.fromMicros`) would read it off by a factor of 1000. Pin the
/// shredded timestamp precision to microseconds; other scalars pass through.
fn shredding_typed_value_type(data_type: &DataType) -> Result<DataType> {
    const MICROS_PRECISION: u32 = 6;
    Ok(match data_type {
        DataType::Timestamp(_) => DataType::Timestamp(TimestampType::with_nullable(
            data_type.is_nullable(),
            MICROS_PRECISION,
        )?),
        DataType::LocalZonedTimestamp(_) => DataType::LocalZonedTimestamp(
            LocalZonedTimestampType::with_nullable(data_type.is_nullable(), MICROS_PRECISION)?,
        ),
        other => other.clone(),
    })
}

fn variant_binary_type(nullable: bool) -> Result<DataType> {
    Ok(DataType::VarBinary(VarBinaryType::try_new(
        nullable,
        VarBinaryType::MAX_LENGTH,
    )?))
}

pub(crate) fn build_variant_schema(row_type: &RowType) -> Result<VariantSchema> {
    build_variant_schema_with_level(row_type, true)
}

fn build_variant_schema_with_level(row_type: &RowType, top_level: bool) -> Result<VariantSchema> {
    let fields = row_type.fields();
    if fields.is_empty() {
        return invalid_variant_shredding_schema(format!("{row_type:?}"));
    }

    let mut seen = HashSet::new();
    let mut typed_idx = None;
    let mut variant_idx = None;
    let mut top_level_metadata_idx = None;
    let mut scalar_schema = None;
    let mut object_schema = None;
    let mut array_schema = None;

    for (idx, field) in fields.iter().enumerate() {
        if !seen.insert(field.name().to_string()) {
            return invalid_variant_shredding_schema(format!("{row_type:?}"));
        }

        match field.name() {
            VARIANT_TYPED_VALUE_FIELD_NAME => {
                if typed_idx.is_some() {
                    return invalid_variant_shredding_schema(format!("{row_type:?}"));
                }
                typed_idx = Some(idx);
                match field.data_type() {
                    DataType::Row(inner) => {
                        if inner.fields().is_empty() {
                            return invalid_variant_shredding_schema(format!("{row_type:?}"));
                        }
                        let mut object_names = HashSet::new();
                        let mut object_fields = Vec::with_capacity(inner.fields().len());
                        for child in inner.fields() {
                            if !object_names.insert(child.name().to_string()) {
                                return invalid_variant_shredding_schema(format!("{row_type:?}"));
                            }
                            let DataType::Row(child_row) = child.data_type() else {
                                return invalid_variant_shredding_schema(format!("{row_type:?}"));
                            };
                            object_fields.push(VariantObjectField {
                                field_name: child.name().to_string(),
                                schema: build_variant_schema_with_level(child_row, false)?,
                            });
                        }
                        object_schema = Some(object_fields);
                    }
                    DataType::Array(array_type) => {
                        let DataType::Row(element_row) = array_type.element_type() else {
                            return invalid_variant_shredding_schema(format!("{row_type:?}"));
                        };
                        array_schema = Some(Box::new(build_variant_schema_with_level(
                            element_row,
                            false,
                        )?));
                    }
                    dt => {
                        scalar_schema = scalar_schema_for_type(dt)?;
                        if scalar_schema.is_none() {
                            return invalid_variant_shredding_schema(format!("{row_type:?}"));
                        }
                    }
                }
            }
            VARIANT_VALUE_FIELD_NAME => {
                if variant_idx.is_some() || !is_varbinary_type(field.data_type()) {
                    return invalid_variant_shredding_schema(format!("{row_type:?}"));
                }
                variant_idx = Some(idx);
            }
            VARIANT_METADATA_FIELD_NAME => {
                if top_level_metadata_idx.is_some() || !is_varbinary_type(field.data_type()) {
                    return invalid_variant_shredding_schema(format!("{row_type:?}"));
                }
                top_level_metadata_idx = Some(idx);
            }
            _ => return invalid_variant_shredding_schema(format!("{row_type:?}")),
        }
    }

    if top_level != top_level_metadata_idx.is_some() {
        return invalid_variant_shredding_schema(format!("{row_type:?}"));
    }

    let object_schema_map = object_schema
        .as_ref()
        .map(|fields| {
            fields
                .iter()
                .enumerate()
                .map(|(idx, field)| (field.field_name.clone(), idx))
                .collect()
        })
        .unwrap_or_default();
    let object_schema_order = object_schema
        .as_ref()
        .map(|fields| {
            let mut order = (0..fields.len()).collect::<Vec<_>>();
            order.sort_by(|left, right| {
                java_string_cmp(&fields[*left].field_name, &fields[*right].field_name)
            });
            order
        })
        .unwrap_or_default();

    Ok(VariantSchema {
        typed_idx,
        variant_idx,
        top_level_metadata_idx,
        num_fields: fields.len(),
        scalar_schema,
        object_schema,
        object_schema_map,
        object_schema_order,
        array_schema,
    })
}

fn is_varbinary_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::VarBinary(_) | DataType::Binary(_))
}

fn scalar_schema_for_type(data_type: &DataType) -> Result<Option<VariantScalarSchema>> {
    Ok(match data_type {
        DataType::Boolean(_) => Some(VariantScalarSchema::Boolean),
        DataType::TinyInt(_) => Some(VariantScalarSchema::Int8),
        DataType::SmallInt(_) => Some(VariantScalarSchema::Int16),
        DataType::Int(_) => Some(VariantScalarSchema::Int32),
        DataType::BigInt(_) => Some(VariantScalarSchema::Int64),
        DataType::Float(_) => Some(VariantScalarSchema::Float32),
        DataType::Double(_) => Some(VariantScalarSchema::Float64),
        DataType::Decimal(decimal) => Some(VariantScalarSchema::Decimal {
            precision: u8::try_from(decimal.precision()).map_err(|_| Error::DataTypeInvalid {
                message: "Variant shredding decimal precision exceeds u8".to_string(),
            })?,
            scale: i8::try_from(decimal.scale() as i32).map_err(|_| Error::DataTypeInvalid {
                message: "Variant shredding decimal scale exceeds i8".to_string(),
            })?,
        }),
        DataType::VarChar(_) | DataType::Char(_) => Some(VariantScalarSchema::String),
        DataType::VarBinary(_) | DataType::Binary(_) | DataType::Blob(_) => {
            Some(VariantScalarSchema::Binary)
        }
        DataType::Date(_) => Some(VariantScalarSchema::Date32),
        DataType::Timestamp(_) => Some(VariantScalarSchema::TimestampNtz),
        DataType::LocalZonedTimestamp(_) => Some(VariantScalarSchema::Timestamp),
        _ => None,
    })
}

fn invalid_variant_shredding_schema<T>(data_type: impl Into<String>) -> Result<T> {
    Err(Error::DataInvalid {
        message: format!("Invalid variant shredding schema: {}", data_type.into()),
        source: None,
    })
}

pub(crate) fn cast_shredded(
    variant: &GenericVariant,
    schema: &VariantSchema,
) -> Result<ShreddedRow> {
    let root = variant.as_ref()?;
    let mut row = cast_shredded_ref(root, schema)?;
    if let Some(idx) = schema.top_level_metadata_idx {
        row.set(idx, ShreddedValue::Binary(variant.metadata().to_vec()))?;
    }
    Ok(row)
}

fn cast_shredded_ref(variant: VariantRef<'_>, schema: &VariantSchema) -> Result<ShreddedRow> {
    let mut row = ShreddedRow::new(schema.num_fields);
    match variant.kind()? {
        VariantKind::Array if schema.array_schema.is_some() => {
            let element_schema = schema.array_schema.as_ref().unwrap();
            let values = variant
                .array_elements()?
                .into_iter()
                .map(|element| cast_shredded_ref(element, element_schema))
                .collect::<Result<Vec<_>>>()?;
            if let Some(idx) = schema.typed_idx {
                row.set(idx, ShreddedValue::List(values))?;
            }
        }
        VariantKind::Object if schema.object_schema.is_some() => {
            let object_schema = schema.object_schema.as_ref().unwrap();
            let mut shredded_values: Vec<Option<ShreddedRow>> = vec![None; object_schema.len()];
            let mut leftovers = Vec::new();

            for field in variant.object_fields()? {
                if let Some(field_idx) = schema.object_field_index(&field.key) {
                    let child_schema = &object_schema[field_idx].schema;
                    shredded_values[field_idx] =
                        Some(cast_shredded_ref(field.value, child_schema)?);
                } else {
                    leftovers.push(field);
                }
            }

            let object_row = ShreddedRow {
                fields: object_schema
                    .iter()
                    .enumerate()
                    .map(|(idx, field)| {
                        Some(ShreddedValue::Row(
                            shredded_values[idx]
                                .clone()
                                .unwrap_or_else(|| ShreddedRow::new(field.schema.num_fields)),
                        ))
                    })
                    .collect(),
            };
            if let Some(idx) = schema.typed_idx {
                row.set(idx, ShreddedValue::Row(object_row))?;
            }
            if !leftovers.is_empty() {
                let value = build_object_value_from_fields(leftovers)?;
                if let Some(idx) = schema.variant_idx {
                    row.set(idx, ShreddedValue::Binary(value))?;
                }
            }
        }
        _ if schema.scalar_schema.is_some() => {
            let scalar = schema.scalar_schema.as_ref().unwrap();
            if let Some(value) = try_typed_shred(variant, scalar)? {
                if let Some(idx) = schema.typed_idx {
                    row.set(idx, value)?;
                }
            } else if let Some(idx) = schema.variant_idx {
                row.set(idx, ShreddedValue::Binary(variant.value_slice()?.to_vec()))?;
            }
        }
        _ => {
            if let Some(idx) = schema.variant_idx {
                row.set(idx, ShreddedValue::Binary(variant.value_slice()?.to_vec()))?;
            }
        }
    }
    Ok(row)
}

pub(crate) fn rebuild_shredded(
    row: &ShreddedRow,
    schema: &VariantSchema,
) -> Result<GenericVariant> {
    rebuild_shredded_with_cache(row, schema, &mut RebuildMetadataCache::default())
}

pub(crate) fn rebuild_shredded_with_cache(
    row: &ShreddedRow,
    schema: &VariantSchema,
    cache: &mut RebuildMetadataCache<'_>,
) -> Result<GenericVariant> {
    rebuild_shredded_with_metadata(row, schema, cache, None)
}

/// Borrow metadata from the immutable Arrow batch for the whole assembly call.
pub(crate) fn rebuild_shredded_with_borrowed_metadata<'a>(
    row: &ShreddedRow,
    schema: &VariantSchema,
    cache: &mut RebuildMetadataCache<'a>,
    metadata: &'a [u8],
    dictionary_key: Option<i32>,
) -> Result<GenericVariant> {
    rebuild_shredded_with_metadata(row, schema, cache, Some((metadata, dictionary_key)))
}

fn rebuild_shredded_with_metadata<'a>(
    row: &ShreddedRow,
    schema: &VariantSchema,
    cache: &mut RebuildMetadataCache<'a>,
    borrowed_metadata: Option<(&'a [u8], Option<i32>)>,
) -> Result<GenericVariant> {
    let Some(metadata_idx) = schema.top_level_metadata_idx else {
        return data_invalid("Malformed shredded Variant: missing top-level metadata field");
    };
    let metadata = match borrowed_metadata {
        Some((bytes, _)) => bytes,
        None => match row.field(metadata_idx) {
            Some(ShreddedValue::Binary(bytes)) => bytes.as_slice(),
            _ => return data_invalid("Malformed shredded Variant: missing metadata"),
        },
    };
    if schema.is_unshredded() {
        let value = binary_field(row, schema.variant_idx)?;
        return GenericVariant::from_parts(value.to_vec(), metadata.to_vec());
    }

    // Count distinct keys, not payload bytes or array element occurrences.
    // Bound work on unvalidated values before the normal rebuild validates them.
    let compact = if metadata.len() > MIN_SPARSE_REBUILD_METADATA_BYTES {
        metadata_offset_size(metadata)
            .and_then(|size| read_unsigned(metadata, 1, size))
            .ok()
            .is_some_and(|keys| {
                let limit = keys / SPARSE_REBUILD_KEY_RATIO;
                if limit == 0 {
                    return false;
                }
                let mut scan = RebuiltKeyScan {
                    metadata,
                    distinct: HashSet::new(),
                    remaining_nodes: MAX_SPARSE_REBUILD_SCAN_NODES,
                    limit,
                };
                matches!(scan.visit_row(row, schema, 0), Some(false))
            })
    } else {
        false
    };
    let mut builder = if compact {
        if metadata.len() > SIZE_LIMIT {
            return data_invalid("Variant value or metadata exceeds constructor size limit");
        }
        // Compact output discards the source dictionary. Validate it only if
        // a residual value actually refers to its keys; fully typed rows use
        // only the schema keys emitted by the builder.
        if shredded_row_has_residual(row, schema, 0) {
            if let Some((bytes, dictionary_key)) = borrowed_metadata {
                cache.validate_compact_metadata_borrowed(bytes, dictionary_key)?;
            } else {
                cache.validate_compact_metadata(metadata)?;
            }
        }
        VariantBuilder::new()
    } else {
        VariantBuilder::with_source_metadata(cache.get_or_parse(metadata)?)
    };
    let source_metadata = builder.source_metadata.clone();
    let mut validation = source_metadata.as_deref().map_or_else(
        || VariantMetadataValidation::new(metadata, true),
        VariantMetadataValidation::from_rebuild_metadata,
    );
    rebuild_shredded_into(row, &mut validation, schema, &mut builder, 0)?;
    builder.result_from_validated_inputs()
}

/// A bounded, best-effort preflight. `Some(true)` proves that enough distinct
/// keys exist to reuse the dictionary; `Some(false)` selects compact output.
/// Malformed structure returns `None` and lets the validating path report it.
struct RebuiltKeyScan<'a> {
    metadata: &'a [u8],
    distinct: HashSet<&'a str>,
    remaining_nodes: usize,
    limit: usize,
}

impl<'a> RebuiltKeyScan<'a> {
    fn add_key(&mut self, key: &'a str) -> bool {
        self.distinct.insert(key);
        self.distinct.len() >= self.limit
    }

    fn visit_row(
        &mut self,
        row: &ShreddedRow,
        schema: &'a VariantSchema,
        depth: usize,
    ) -> Option<bool> {
        if depth > MAX_NESTING_DEPTH {
            return None;
        }
        if self.remaining_nodes == 0 {
            return Some(false);
        }
        self.remaining_nodes -= 1;
        if let Some(typed) = schema.typed_idx.and_then(|idx| row.field(idx)) {
            match typed {
                ShreddedValue::Row(object) if schema.object_schema.is_some() => {
                    for (idx, field) in schema.object_schema.as_ref()?.iter().enumerate() {
                        let ShreddedValue::Row(child) = object.field(idx)? else {
                            return None;
                        };
                        if shredded_row_has_value(child, &field.schema) {
                            if self.add_key(&field.field_name)
                                || self.visit_row(child, &field.schema, depth + 1)?
                            {
                                return Some(true);
                            }
                            if self.remaining_nodes == 0 {
                                return Some(false);
                            }
                        }
                    }
                }
                ShreddedValue::List(elements) if schema.array_schema.is_some() => {
                    for element in elements {
                        if self.visit_row(element, schema.array_schema.as_ref()?, depth + 1)? {
                            return Some(true);
                        }
                        if self.remaining_nodes == 0 {
                            return Some(false);
                        }
                    }
                }
                _ if schema.object_schema.is_some() || schema.array_schema.is_some() => {
                    return None;
                }
                _ => {}
            }
        }
        if let Some(value) = schema.variant_idx.and_then(|idx| row.field(idx)) {
            let ShreddedValue::Binary(value) = value else {
                return None;
            };
            if self.visit_binary(value, 0, depth, &mut HashSet::new())? {
                return Some(true);
            }
        }
        Some(false)
    }

    fn visit_binary(
        &mut self,
        value: &[u8],
        pos: usize,
        depth: usize,
        visited: &mut HashSet<usize>,
    ) -> Option<bool> {
        if depth > MAX_NESTING_DEPTH || !visited.insert(pos) {
            return None;
        }
        if self.remaining_nodes == 0 {
            return Some(false);
        }
        self.remaining_nodes -= 1;
        match value_kind(value, pos).ok()? {
            VariantKind::Object => {
                let layout = object_layout(value, pos).ok()?;
                // A valid object has unique keys. Dense objects need no
                // per-key preflight; the rebuild still validates malformed ones.
                if layout.size >= self.limit {
                    return Some(true);
                }
                for idx in 0..layout.size {
                    let id = read_unsigned(
                        value,
                        layout.id_start + idx * layout.id_size,
                        layout.id_size,
                    )
                    .ok()?;
                    if self.add_key(get_metadata_key_ref(self.metadata, id).ok()?) {
                        return Some(true);
                    }
                    let offset = read_unsigned(
                        value,
                        layout.offset_start + idx * layout.offset_size,
                        layout.offset_size,
                    )
                    .ok()?;
                    let child = layout.data_start.checked_add(offset)?;
                    if self.visit_binary(value, child, depth + 1, visited)? {
                        return Some(true);
                    }
                    if self.remaining_nodes == 0 {
                        return Some(false);
                    }
                }
            }
            VariantKind::Array => {
                let layout = array_layout(value, pos).ok()?;
                for idx in 0..layout.size {
                    let offset = read_unsigned(
                        value,
                        layout.offset_start + idx * layout.offset_size,
                        layout.offset_size,
                    )
                    .ok()?;
                    let child = layout.data_start.checked_add(offset)?;
                    if self.visit_binary(value, child, depth + 1, visited)? {
                        return Some(true);
                    }
                    if self.remaining_nodes == 0 {
                        return Some(false);
                    }
                }
            }
            _ => {}
        }
        Some(false)
    }
}

/// Resolve a path directly against a clipped shredded schema. Unrequested
/// physical siblings and a pruned parent `value` are not needed to rebuild
/// the selected subtree. Whole-value rebuilding remains strict.
#[cfg(test)]
pub(crate) fn extract_shredded_path(
    row: &ShreddedRow,
    schema: &VariantSchema,
    path: &str,
) -> Result<Option<GenericVariant>> {
    let metadata = binary_field(row, schema.top_level_metadata_idx)?;
    if !shredded_row_has_value(row, schema) && schema.variant_idx.is_some() {
        return data_invalid("Malformed shredded Variant: missing value");
    }
    extract_shredded_segments(row, schema, metadata, &parse_path(path)?)
}

/// Cast a selected shredded path without copying the shared metadata for each
/// residual field. The validation state is bound to one row's metadata bytes.
pub(crate) fn extract_shredded_path_cast<'a>(
    row: &'a ShreddedRow,
    schema: &VariantSchema,
    metadata: &mut VariantMetadataValidation<'a>,
    path: &str,
    data_type: &DataType,
    fail_on_error: bool,
) -> Result<Option<ShreddedValue>> {
    if !shredded_row_has_value(row, schema) && schema.variant_idx.is_some() {
        return data_invalid("Malformed shredded Variant: missing value");
    }
    extract_shredded_segments_cast(
        row,
        schema,
        metadata,
        &parse_path(path)?,
        data_type,
        fail_on_error,
    )
}

fn extract_shredded_segments_cast<'a>(
    row: &'a ShreddedRow,
    schema: &VariantSchema,
    metadata: &mut VariantMetadataValidation<'a>,
    segments: &[PathSegment],
    data_type: &DataType,
    fail_on_error: bool,
) -> Result<Option<ShreddedValue>> {
    let Some((segment, remaining)) = segments.split_first() else {
        // A selected scalar leaf can be read without rebuilding the whole
        // Variant (and copying its shared metadata) for every field.
        if schema.scalar_schema.is_some() {
            let typed = schema.typed_idx.and_then(|index| row.field(index));
            let residual = optional_binary_field(row, schema.variant_idx)?;
            match (typed, residual) {
                (None, Some(value)) => {
                    let variant = VariantRef::for_extraction(value, metadata)?;
                    return cast_variant_to_shredded_value(variant, data_type, fail_on_error);
                }
                (None, None) => return Ok(None),
                _ => {}
            }
        }
        let extracted = extract_shredded_segments(row, schema, metadata.bytes, segments)?;
        return extracted
            .map(|variant| {
                cast_variant_to_shredded_value(variant.as_ref()?, data_type, fail_on_error)
            })
            .transpose()
            .map(Option::flatten);
    };
    if let Some(typed) = schema.typed_idx.and_then(|index| row.field(index)) {
        match (segment, typed) {
            (PathSegment::Key(key), ShreddedValue::Row(object))
                if schema.object_schema.is_some() =>
            {
                if let Some(index) = schema.object_field_index(key) {
                    let Some(ShreddedValue::Row(child)) = object.field(index) else {
                        return data_invalid("Malformed shredded Variant object field");
                    };
                    return extract_shredded_segments_cast(
                        child,
                        &schema.object_schema.as_ref().unwrap()[index].schema,
                        metadata,
                        remaining,
                        data_type,
                        fail_on_error,
                    );
                }
            }
            (PathSegment::Index(index), ShreddedValue::List(elements))
                if schema.array_schema.is_some() =>
            {
                return match elements.get(*index) {
                    Some(element) => extract_shredded_segments_cast(
                        element,
                        schema.array_schema.as_ref().unwrap(),
                        metadata,
                        remaining,
                        data_type,
                        fail_on_error,
                    ),
                    None => Ok(None),
                };
            }
            _ => {}
        }
    }
    match optional_binary_field(row, schema.variant_idx)? {
        Some(value) => {
            let variant = VariantRef::for_extraction(value, metadata)?;
            variant
                .get_path_segments(segments)?
                .map(|selected| cast_variant_to_shredded_value(selected, data_type, fail_on_error))
                .transpose()
                .map(Option::flatten)
        }
        None => Ok(None),
    }
}

fn extract_shredded_segments(
    row: &ShreddedRow,
    schema: &VariantSchema,
    metadata: &[u8],
    segments: &[PathSegment],
) -> Result<Option<GenericVariant>> {
    let Some((segment, remaining)) = segments.split_first() else {
        if !shredded_row_has_value(row, schema) {
            return Ok(None);
        }
        let mut builder = VariantBuilder::new();
        let mut validation = VariantMetadataValidation::new(metadata, false);
        rebuild_shredded_into(row, &mut validation, schema, &mut builder, 0)?;
        return builder.result().map(Some);
    };
    if let Some(typed) = schema.typed_idx.and_then(|index| row.field(index)) {
        match (segment, typed) {
            (PathSegment::Key(key), ShreddedValue::Row(object))
                if schema.object_schema.is_some() =>
            {
                if let Some(index) = schema.object_field_index(key) {
                    let Some(ShreddedValue::Row(child)) = object.field(index) else {
                        return data_invalid("Malformed shredded Variant object field");
                    };
                    return extract_shredded_segments(
                        child,
                        &schema.object_schema.as_ref().unwrap()[index].schema,
                        metadata,
                        remaining,
                    );
                }
            }
            (PathSegment::Index(index), ShreddedValue::List(elements))
                if schema.array_schema.is_some() =>
            {
                return match elements.get(*index) {
                    Some(element) => extract_shredded_segments(
                        element,
                        schema.array_schema.as_ref().unwrap(),
                        metadata,
                        remaining,
                    ),
                    None => Ok(None),
                };
            }
            _ => {}
        }
    }
    match optional_binary_field(row, schema.variant_idx)? {
        Some(value) => {
            let variant = GenericVariant::from_parts(value.to_vec(), metadata.to_vec())?;
            variant
                .as_ref()?
                .get_path_segments(segments)?
                .map(|selected| selected.to_owned_variant())
                .transpose()
        }
        None => Ok(None),
    }
}

pub(crate) fn cast_variant_to_shredded_value(
    variant: VariantRef<'_>,
    data_type: &DataType,
    fail_on_error: bool,
) -> Result<Option<ShreddedValue>> {
    if variant.is_null()? {
        return Ok(None);
    }
    let Some(scalar) = scalar_schema_for_type(data_type)? else {
        return Err(Error::Unsupported {
            message: format!("Unsupported Variant extraction target type: {data_type:?}"),
        });
    };
    let value = cast_variant_to_extraction_value(variant, &scalar).filter(|value| {
        let precision = match data_type {
            DataType::Timestamp(ts) => ts.precision(),
            DataType::LocalZonedTimestamp(ts) => ts.precision(),
            _ => return true,
        };
        match value {
            ShreddedValue::Timestamp(micros) if precision > 6 => {
                micros.checked_mul(1_000).is_some()
            }
            _ => true,
        }
    });
    match value {
        Some(value) => Ok(Some(value)),
        None if fail_on_error => Err(Error::DataInvalid {
            message: format!("Cannot cast Variant value to {data_type:?}"),
            source: None,
        }),
        None => Ok(None),
    }
}

fn cast_variant_to_extraction_value(
    variant: VariantRef<'_>,
    scalar: &VariantScalarSchema,
) -> Option<ShreddedValue> {
    match scalar {
        VariantScalarSchema::Boolean => cast_variant_to_bool(variant).map(ShreddedValue::Boolean),
        VariantScalarSchema::Int8 => cast_variant_to_i64(variant)
            .and_then(|value| i8::try_from(value).ok())
            .map(ShreddedValue::Int8),
        VariantScalarSchema::Int16 => cast_variant_to_i64(variant)
            .and_then(|value| i16::try_from(value).ok())
            .map(ShreddedValue::Int16),
        VariantScalarSchema::Int32 => cast_variant_to_i64(variant)
            .and_then(|value| i32::try_from(value).ok())
            .map(ShreddedValue::Int32),
        VariantScalarSchema::Int64 => cast_variant_to_i64(variant).map(ShreddedValue::Int64),
        VariantScalarSchema::Float32 => cast_variant_to_f32(variant).map(ShreddedValue::Float32),
        VariantScalarSchema::Float64 => cast_variant_to_f64(variant).map(ShreddedValue::Float64),
        VariantScalarSchema::Decimal { precision, scale } => {
            cast_variant_to_decimal(variant, *precision, *scale).map(ShreddedValue::Decimal128)
        }
        VariantScalarSchema::String => cast_variant_to_string(variant).map(ShreddedValue::String),
        VariantScalarSchema::Binary
        | VariantScalarSchema::Date32
        | VariantScalarSchema::Timestamp
        | VariantScalarSchema::TimestampNtz => try_typed_shred(variant, scalar).ok().flatten(),
    }
}

fn cast_variant_to_bool(variant: VariantRef<'_>) -> Option<bool> {
    match variant.kind().ok()? {
        VariantKind::Boolean => variant.get_boolean().ok(),
        VariantKind::String => match variant.get_string().ok()?.to_ascii_lowercase().as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn cast_variant_to_i64(variant: VariantRef<'_>) -> Option<i64> {
    match variant.kind().ok()? {
        VariantKind::Boolean => Some(i64::from(variant.get_boolean().ok()?)),
        VariantKind::Long
        | VariantKind::Date
        | VariantKind::Timestamp
        | VariantKind::TimestampNtz => variant.get_long().ok(),
        VariantKind::String => variant.get_string().ok()?.parse::<i64>().ok(),
        VariantKind::Decimal => {
            let decimal = variant.get_decimal().ok()?;
            decimal_to_i64_truncating(decimal.unscaled, decimal.scale)
        }
        VariantKind::Double => f64_to_i64_truncating(variant.get_double().ok()?),
        VariantKind::Float => f64_to_i64_truncating(variant.get_float().ok()? as f64),
        _ => None,
    }
}

/// Cast a variant decimal to i64 the way Spark/Java `VariantGet` does: drop the fractional
/// digits toward zero (`RoundingMode.DOWN`), returning `None` when it overflows i64. Rust
/// integer division truncates toward zero, so this matches Java `DOWN` for negatives too.
fn decimal_to_i64_truncating(unscaled: i128, scale: i8) -> Option<i64> {
    let integral = if scale <= 0 {
        let factor = 10_i128.checked_pow((-(scale as i32)) as u32)?;
        unscaled.checked_mul(factor)?
    } else {
        let factor = 10_i128.checked_pow(scale as u32)?;
        unscaled / factor
    };
    i64::try_from(integral).ok()
}

/// Cast a variant float/double to i64 by truncating toward zero, returning `None` for NaN,
/// infinity, and out-of-range values -- mirroring Java `VariantGet`'s `RoundingMode.DOWN`
/// plus its integral-fit check.
fn f64_to_i64_truncating(value: f64) -> Option<i64> {
    let truncated = value.trunc();
    // The representable i64 range as f64 is [-2^63, 2^63); 2^63 is i64::MAX + 1.
    if truncated.is_finite()
        && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&truncated)
    {
        Some(truncated as i64)
    } else {
        None
    }
}

fn cast_variant_to_f64(variant: VariantRef<'_>) -> Option<f64> {
    match variant.kind().ok()? {
        VariantKind::Boolean => Some(u8::from(variant.get_boolean().ok()?) as f64),
        VariantKind::Long
        | VariantKind::Date
        | VariantKind::Timestamp
        | VariantKind::TimestampNtz => Some(variant.get_long().ok()? as f64),
        VariantKind::Double => variant.get_double().ok(),
        VariantKind::Float => Some(variant.get_float().ok()? as f64),
        VariantKind::Decimal => {
            let decimal = variant.get_decimal().ok()?;
            Some(decimal.unscaled as f64 / 10f64.powi(decimal.scale as i32))
        }
        VariantKind::String => variant.get_string().ok()?.parse::<f64>().ok(),
        _ => None,
    }
}

pub(crate) fn cast_variant_to_f32(variant: VariantRef<'_>) -> Option<f32> {
    match variant.kind().ok()? {
        VariantKind::Boolean => Some(if variant.get_boolean().ok()? {
            1.0
        } else {
            0.0
        }),
        VariantKind::Long => Some(variant.get_long().ok()? as f32),
        VariantKind::Float => variant.get_float().ok(),
        VariantKind::Double => Some(variant.get_double().ok()? as f32),
        VariantKind::Decimal => {
            let decimal = variant.get_decimal().ok()?;
            Some((decimal.unscaled as f64 / 10f64.powi(decimal.scale as i32)) as f32)
        }
        // Java Float.parseFloat removes only leading/trailing characters <= U+0020.
        VariantKind::String => variant
            .get_string()
            .ok()?
            .trim_matches(|c| c <= '\u{20}')
            .parse::<f32>()
            .ok(),
        _ => None,
    }
}

fn cast_variant_to_string(variant: VariantRef<'_>) -> Option<String> {
    match variant.kind().ok()? {
        VariantKind::Object | VariantKind::Array => variant.to_json().ok(),
        VariantKind::Boolean => Some(variant.get_boolean().ok()?.to_string()),
        VariantKind::Long
        | VariantKind::Date
        | VariantKind::Timestamp
        | VariantKind::TimestampNtz => Some(variant.get_long().ok()?.to_string()),
        VariantKind::String => variant.get_string().ok(),
        VariantKind::Double => Some(variant.get_double().ok()?.to_string()),
        VariantKind::Decimal => Some(variant.get_decimal().ok()?.to_plain_string()),
        VariantKind::Float => Some(variant.get_float().ok()?.to_string()),
        _ => variant.to_json().ok(),
    }
}

fn cast_variant_to_decimal(variant: VariantRef<'_>, precision: u8, scale: i8) -> Option<i128> {
    let unscaled = match variant.kind().ok()? {
        VariantKind::Boolean => {
            rescale_decimal_exact(i128::from(variant.get_boolean().ok()?), 0, scale)?
        }
        VariantKind::Long
        | VariantKind::Date
        | VariantKind::Timestamp
        | VariantKind::TimestampNtz => {
            rescale_decimal_exact(variant.get_long().ok()? as i128, 0, scale)?
        }
        VariantKind::Decimal => {
            let decimal = variant.get_decimal().ok()?;
            rescale_decimal_exact(decimal.unscaled, decimal.scale, scale)?
        }
        VariantKind::String => {
            let parsed = parse_decimal_string(&variant.get_string().ok()?)?;
            rescale_decimal_exact(parsed.unscaled, parsed.scale, scale)?
        }
        _ => return None,
    };
    (decimal_precision(unscaled) <= precision).then_some(unscaled)
}

fn parse_decimal_string(input: &str) -> Option<VariantDecimal> {
    let input = input.trim();
    if input.is_empty() || input.contains(['e', 'E']) {
        return None;
    }
    let negative = input.starts_with('-');
    let unsigned = input.strip_prefix('-').unwrap_or(input);
    if unsigned.is_empty()
        || unsigned.matches('.').count() > 1
        || !unsigned.bytes().all(|ch| ch == b'.' || ch.is_ascii_digit())
    {
        return None;
    }
    let scale = unsigned
        .split_once('.')
        .map(|(_, fraction)| fraction.len())
        .unwrap_or(0);
    let digits: String = unsigned
        .bytes()
        .filter(|ch| *ch != b'.')
        .map(char::from)
        .collect();
    let significant = digits.trim_start_matches('0');
    let precision = if significant.is_empty() {
        1
    } else {
        significant.len()
    };
    if precision > 38 || scale > 38 {
        return None;
    }
    let mut unscaled = digits.parse::<i128>().ok()?;
    if negative {
        unscaled = -unscaled;
    }
    Some(VariantDecimal {
        unscaled,
        precision: precision as u8,
        scale: scale as i8,
    })
}

fn rebuild_shredded_into<'a>(
    row: &'a ShreddedRow,
    validation: &mut VariantMetadataValidation<'a>,
    schema: &VariantSchema,
    builder: &mut VariantBuilder,
    depth: usize,
) -> Result<()> {
    if depth > MAX_NESTING_DEPTH {
        return data_invalid("Malformed Variant nesting depth");
    }
    if let Some(typed_idx) = schema.typed_idx {
        if let Some(typed_value) = row.field(typed_idx) {
            if let Some(scalar) = &schema.scalar_schema {
                append_scalar_shredded_value(builder, typed_value, scalar)?;
            } else if let Some(element_schema) = &schema.array_schema {
                let ShreddedValue::List(elements) = typed_value else {
                    return data_invalid("Malformed shredded Variant array typed_value");
                };
                let start = builder.write_pos();
                let mut offsets = Vec::with_capacity(elements.len());
                for element in elements {
                    offsets.push(builder.write_pos() - start);
                    rebuild_shredded_into(element, validation, element_schema, builder, depth + 1)?;
                }
                builder.finish_array(start, offsets)?;
            } else if let Some(object_schema) = &schema.object_schema {
                let ShreddedValue::Row(object_row) = typed_value else {
                    return data_invalid("Malformed shredded Variant object typed_value");
                };
                let start = builder.write_pos();
                let mut typed_fields = vec![None; object_schema.len()];
                for (idx, field) in object_schema.iter().enumerate() {
                    let Some(ShreddedValue::Row(field_row)) = object_row.field(idx) else {
                        return data_invalid("Malformed shredded Variant object field");
                    };
                    if shredded_row_has_value(field_row, &field.schema) {
                        let id = if builder.source_metadata.is_some() {
                            builder.source_key_id(&field.field_name)
                        } else {
                            builder.add_key(&field.field_name)
                        };
                        typed_fields[idx] = Some(FieldEntry {
                            key: field.field_name.as_str(),
                            id,
                            offset: builder.write_pos() - start,
                        });
                        rebuild_shredded_into(
                            field_row,
                            validation,
                            &field.schema,
                            builder,
                            depth + 1,
                        )?;
                    }
                }
                let mut residual_fields = Vec::new();
                if let Some(value) = optional_binary_field(row, schema.variant_idx)? {
                    let variant_ref =
                        VariantRef::new_with_cached_metadata_at_depth(value, 0, validation, depth)?;
                    if variant_ref.kind()? != VariantKind::Object {
                        return data_invalid("Malformed shredded Variant object value");
                    }
                    for field in variant_ref.object_fields_borrowed()? {
                        if schema.object_field_index(field.key).is_some() {
                            return data_invalid(
                                "Malformed shredded Variant duplicate object field",
                            );
                        }
                        let id = if builder.source_metadata.is_some() {
                            field.id
                        } else {
                            builder.add_key(field.key)
                        };
                        residual_fields.push(FieldEntry {
                            key: field.key,
                            id,
                            offset: builder.write_pos() - start,
                        });
                        if builder.source_metadata.is_some() {
                            builder.value.extend_from_slice(field.value.value_slice()?);
                        } else {
                            builder.append_variant_ref(field.value)?;
                        }
                    }
                }
                // The validated residual object is already key-sorted. Keep
                // the body in its original order, and merge only header entries.
                let capacity = typed_fields.len() + residual_fields.len();
                let mut typed = schema
                    .object_schema_order
                    .iter()
                    .filter_map(|&idx| typed_fields[idx].take())
                    .peekable();
                let mut residual = residual_fields.into_iter().peekable();
                let mut fields = Vec::with_capacity(capacity);
                loop {
                    match (typed.peek(), residual.peek()) {
                        (Some(left), Some(right)) => {
                            if java_string_cmp(left.key, right.key).is_lt() {
                                fields.push(typed.next().unwrap());
                            } else {
                                fields.push(residual.next().unwrap());
                            }
                        }
                        (Some(_), None) => {
                            fields.extend(typed);
                            break;
                        }
                        (None, Some(_)) => {
                            fields.extend(residual);
                            break;
                        }
                        (None, None) => break,
                    }
                }
                builder.finish_sorted_object(start, fields)?;
            }
            return Ok(());
        }
    }

    if let Some(value) = optional_binary_field(row, schema.variant_idx)? {
        let variant = VariantRef::new_with_cached_metadata_at_depth(value, 0, validation, depth)?;
        if builder.source_metadata.is_some() {
            builder.value.extend_from_slice(variant.value_slice()?);
        } else {
            builder.append_variant_ref(variant)?;
        }
        Ok(())
    } else {
        data_invalid("Malformed shredded Variant: missing value")
    }
}

fn shredded_row_has_value(row: &ShreddedRow, schema: &VariantSchema) -> bool {
    schema.typed_idx.is_some_and(|idx| row.field(idx).is_some())
        || schema
            .variant_idx
            .is_some_and(|idx| row.field(idx).is_some())
}

fn shredded_row_has_residual(row: &ShreddedRow, schema: &VariantSchema, depth: usize) -> bool {
    if depth > MAX_NESTING_DEPTH {
        return true;
    }
    if schema
        .variant_idx
        .is_some_and(|idx| row.field(idx).is_some())
    {
        return true;
    }
    let Some(typed) = schema.typed_idx.and_then(|idx| row.field(idx)) else {
        return false;
    };
    match (typed, &schema.object_schema, &schema.array_schema) {
        (ShreddedValue::Row(object), Some(fields), _) => {
            fields
                .iter()
                .enumerate()
                .any(|(idx, field)| match object.field(idx) {
                    Some(ShreddedValue::Row(child)) => {
                        shredded_row_has_residual(child, &field.schema, depth + 1)
                    }
                    Some(_) => true,
                    None => false,
                })
        }
        (ShreddedValue::List(elements), _, Some(element)) => elements
            .iter()
            .any(|child| shredded_row_has_residual(child, element, depth + 1)),
        (_, None, None) => false,
        _ => true,
    }
}

fn optional_binary_field(row: &ShreddedRow, idx: Option<usize>) -> Result<Option<&[u8]>> {
    let Some(idx) = idx else {
        return Ok(None);
    };
    match row.field(idx) {
        Some(ShreddedValue::Binary(bytes)) => Ok(Some(bytes.as_slice())),
        Some(_) => data_invalid("Malformed shredded Variant binary field"),
        None => Ok(None),
    }
}

fn binary_field(row: &ShreddedRow, idx: Option<usize>) -> Result<&[u8]> {
    optional_binary_field(row, idx)?.ok_or_else(|| Error::DataInvalid {
        message: "Malformed shredded Variant: missing binary field".to_string(),
        source: None,
    })
}

fn append_scalar_shredded_value(
    builder: &mut VariantBuilder,
    value: &ShreddedValue,
    scalar: &VariantScalarSchema,
) -> Result<()> {
    match (scalar, value) {
        (VariantScalarSchema::Boolean, ShreddedValue::Boolean(v)) => builder.append_bool(*v),
        (VariantScalarSchema::Int8, ShreddedValue::Int8(v)) => builder.append_long(*v as i64),
        (VariantScalarSchema::Int16, ShreddedValue::Int16(v)) => builder.append_long(*v as i64),
        (VariantScalarSchema::Int32, ShreddedValue::Int32(v)) => builder.append_long(*v as i64),
        (VariantScalarSchema::Int64, ShreddedValue::Int64(v)) => builder.append_long(*v),
        (VariantScalarSchema::Float32, ShreddedValue::Float32(v)) => builder.append_float(*v),
        (VariantScalarSchema::Float64, ShreddedValue::Float64(v)) => builder.append_double(*v),
        (
            VariantScalarSchema::Decimal { precision, scale },
            ShreddedValue::Decimal128(unscaled),
        ) => {
            if decimal_precision(*unscaled) > *precision {
                return data_invalid("Malformed shredded Variant decimal typed_value precision");
            }
            builder.append_decimal(VariantDecimal {
                unscaled: *unscaled,
                precision: *precision,
                scale: *scale,
            });
        }
        (VariantScalarSchema::String, ShreddedValue::String(v)) => builder.append_string(v),
        (VariantScalarSchema::Binary, ShreddedValue::Binary(v)) => builder.append_binary(v),
        (VariantScalarSchema::Date32, ShreddedValue::Date32(v)) => builder.append_date(*v),
        (VariantScalarSchema::Timestamp, ShreddedValue::Timestamp(v)) => {
            builder.append_timestamp(*v)
        }
        (VariantScalarSchema::TimestampNtz, ShreddedValue::Timestamp(v)) => {
            builder.append_timestamp_ntz(*v)
        }
        _ => return data_invalid("Malformed shredded Variant scalar typed_value"),
    }
    Ok(())
}

fn try_typed_shred(
    variant: VariantRef<'_>,
    scalar: &VariantScalarSchema,
) -> Result<Option<ShreddedValue>> {
    Ok(match (variant.kind()?, scalar) {
        (VariantKind::Boolean, VariantScalarSchema::Boolean) => {
            Some(ShreddedValue::Boolean(variant.get_boolean()?))
        }
        (VariantKind::Long, VariantScalarSchema::Int8) => {
            let value = variant.get_long()?;
            i8::try_from(value).ok().map(ShreddedValue::Int8)
        }
        (VariantKind::Long, VariantScalarSchema::Int16) => {
            let value = variant.get_long()?;
            i16::try_from(value).ok().map(ShreddedValue::Int16)
        }
        (VariantKind::Long, VariantScalarSchema::Int32) => {
            let value = variant.get_long()?;
            i32::try_from(value).ok().map(ShreddedValue::Int32)
        }
        (VariantKind::Long, VariantScalarSchema::Int64) => {
            Some(ShreddedValue::Int64(variant.get_long()?))
        }
        (VariantKind::Long, VariantScalarSchema::Decimal { precision, scale }) => {
            rescale_decimal_exact(variant.get_long()? as i128, 0, *scale).and_then(|unscaled| {
                (decimal_precision(unscaled) <= *precision)
                    .then_some(ShreddedValue::Decimal128(unscaled))
            })
        }
        (VariantKind::Decimal, VariantScalarSchema::Decimal { precision, scale }) => {
            let decimal = variant.get_decimal()?;
            rescale_decimal_exact(decimal.unscaled, decimal.scale, *scale).and_then(|unscaled| {
                (decimal_precision(unscaled) <= *precision)
                    .then_some(ShreddedValue::Decimal128(unscaled))
            })
        }
        (VariantKind::Decimal, VariantScalarSchema::Int8) => {
            decimal_to_integral(variant, i8::MIN as i128, i8::MAX as i128)?
                .map(|v| ShreddedValue::Int8(v as i8))
        }
        (VariantKind::Decimal, VariantScalarSchema::Int16) => {
            decimal_to_integral(variant, i16::MIN as i128, i16::MAX as i128)?
                .map(|v| ShreddedValue::Int16(v as i16))
        }
        (VariantKind::Decimal, VariantScalarSchema::Int32) => {
            decimal_to_integral(variant, i32::MIN as i128, i32::MAX as i128)?
                .map(|v| ShreddedValue::Int32(v as i32))
        }
        (VariantKind::Decimal, VariantScalarSchema::Int64) => {
            decimal_to_integral(variant, i64::MIN as i128, i64::MAX as i128)?
                .map(|v| ShreddedValue::Int64(v as i64))
        }
        (VariantKind::Float, VariantScalarSchema::Float32) => {
            Some(ShreddedValue::Float32(variant.get_float()?))
        }
        (VariantKind::Double, VariantScalarSchema::Float64) => {
            Some(ShreddedValue::Float64(variant.get_double()?))
        }
        (VariantKind::String, VariantScalarSchema::String) => {
            Some(ShreddedValue::String(variant.get_string()?))
        }
        (VariantKind::Binary, VariantScalarSchema::Binary) => {
            Some(ShreddedValue::Binary(variant.get_binary()?.to_vec()))
        }
        (VariantKind::Date, VariantScalarSchema::Date32) => {
            let value = variant.get_long()?;
            i32::try_from(value).ok().map(ShreddedValue::Date32)
        }
        (VariantKind::Timestamp, VariantScalarSchema::Timestamp) => {
            Some(ShreddedValue::Timestamp(variant.get_long()?))
        }
        (VariantKind::TimestampNtz, VariantScalarSchema::TimestampNtz) => {
            Some(ShreddedValue::Timestamp(variant.get_long()?))
        }
        _ => None,
    })
}

fn rescale_decimal(unscaled: i128, from_scale: i8, to_scale: i8) -> Result<i128> {
    if to_scale >= from_scale {
        let factor = 10_i128
            .checked_pow((to_scale - from_scale) as u32)
            .ok_or_else(|| Error::DataInvalid {
                message: "Variant decimal scale overflow".to_string(),
                source: None,
            })?;
        unscaled
            .checked_mul(factor)
            .ok_or_else(|| Error::DataInvalid {
                message: "Variant decimal rescale overflow".to_string(),
                source: None,
            })
    } else {
        let factor = 10_i128
            .checked_pow((from_scale - to_scale) as u32)
            .ok_or_else(|| Error::DataInvalid {
                message: "Variant decimal scale overflow".to_string(),
                source: None,
            })?;
        Ok(unscaled / factor)
    }
}

fn rescale_decimal_exact(unscaled: i128, from_scale: i8, to_scale: i8) -> Option<i128> {
    if to_scale >= from_scale {
        rescale_decimal(unscaled, from_scale, to_scale).ok()
    } else {
        let factor = 10_i128.checked_pow((from_scale - to_scale) as u32)?;
        (unscaled % factor == 0).then_some(unscaled / factor)
    }
}

fn decimal_to_integral(variant: VariantRef<'_>, min: i128, max: i128) -> Result<Option<i128>> {
    let decimal = variant.get_decimal()?;
    let Some(value) = rescale_decimal_exact(decimal.unscaled, decimal.scale, 0) else {
        return Ok(None);
    };
    Ok((value >= min && value <= max).then_some(value))
}

#[derive(Clone)]
pub(crate) struct ObjectFieldRef<'a> {
    pub(crate) key: String,
    id: usize,
    pub(crate) value: VariantRef<'a>,
}

struct BorrowedObjectFieldRef<'a> {
    key: &'a str,
    id: usize,
    value: VariantRef<'a>,
}

impl<'a> VariantRef<'a> {
    fn object_fields_borrowed(&self) -> Result<Vec<BorrowedObjectFieldRef<'a>>> {
        let layout = object_layout(self.value, self.pos)?;
        let mut fields = Vec::with_capacity(layout.size);
        for i in 0..layout.size {
            let id = read_unsigned(
                self.value,
                layout.id_start + layout.id_size * i,
                layout.id_size,
            )?;
            let key = get_metadata_key_ref(self.metadata, id)?;
            let offset = read_unsigned(
                self.value,
                layout.offset_start + layout.offset_size * i,
                layout.offset_size,
            )?;
            fields.push(BorrowedObjectFieldRef {
                key,
                id,
                value: VariantRef::new_at(self.value, self.metadata, layout.data_start + offset)?,
            });
        }
        Ok(fields)
    }

    pub(crate) fn object_fields(&self) -> Result<Vec<ObjectFieldRef<'a>>> {
        Ok(self
            .object_fields_borrowed()?
            .into_iter()
            .map(|field| ObjectFieldRef {
                key: field.key.to_owned(),
                id: field.id,
                value: field.value,
            })
            .collect())
    }

    pub(crate) fn array_elements(&self) -> Result<Vec<VariantRef<'a>>> {
        let layout = array_layout(self.value, self.pos)?;
        let mut elements = Vec::with_capacity(layout.size);
        for i in 0..layout.size {
            let offset = read_unsigned(
                self.value,
                layout.offset_start + layout.offset_size * i,
                layout.offset_size,
            )?;
            elements.push(VariantRef::new_at(
                self.value,
                self.metadata,
                layout.data_start + offset,
            )?);
        }
        Ok(elements)
    }
}

fn build_object_value_from_fields(fields: Vec<ObjectFieldRef<'_>>) -> Result<Vec<u8>> {
    let mut entries = Vec::with_capacity(fields.len());
    let mut data = Vec::new();
    for field in fields {
        let offset = data.len();
        data.extend_from_slice(field.value.value_slice()?);
        entries.push(FieldEntry {
            key: field.key,
            id: field.id,
            offset,
        });
    }
    build_object_value(entries, data)
}

fn build_object_value(mut fields: Vec<FieldEntry>, data: Vec<u8>) -> Result<Vec<u8>> {
    fields.sort_by(|a, b| java_string_cmp(&a.key, &b.key));
    for pair in fields.windows(2) {
        if pair[0].key == pair[1].key {
            return data_invalid("VARIANT_DUPLICATE_KEY");
        }
    }

    let data_size = data.len();
    let size = fields.len();
    let large_size = size > U8_MAX;
    let size_bytes = if large_size { U32_SIZE } else { 1 };
    let max_id = fields.iter().map(|f| f.id).max().unwrap_or(0);
    let id_size = integer_size(max_id)?;
    let offset_size = integer_size(data_size)?;
    let header_size = 1 + size_bytes + size * id_size + (size + 1) * offset_size;
    let mut value = vec![0u8; header_size];
    value[0] = object_header(large_size, id_size, offset_size);
    write_le_at(&mut value, 1, size, size_bytes);
    let id_start = 1 + size_bytes;
    let offset_start = id_start + size * id_size;
    for (i, field) in fields.iter().enumerate() {
        write_le_at(&mut value, id_start + i * id_size, field.id, id_size);
        write_le_at(
            &mut value,
            offset_start + i * offset_size,
            field.offset,
            offset_size,
        );
    }
    write_le_at(
        &mut value,
        offset_start + size * offset_size,
        data_size,
        offset_size,
    );
    value.extend_from_slice(&data);
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_id_order_reuse_never_trusts_offsets_children_or_changed_keys() {
        let original = GenericVariant::parse_json(r#"{"a":1,"b":{"c":"unselected"}}"#).unwrap();
        let value = original.value();
        let md = original.metadata();
        let layout = object_layout(value, 0).unwrap();
        assert_eq!(layout.id_size, 1);
        assert_eq!(layout.offset_size, 1);
        let mut cache = RootIdOrder::default();
        cache.validate(value, md).unwrap();
        assert_eq!(cache.header_and_ids, &value[..layout.offset_start]);
        let mut wrong_id = value.to_vec();
        wrong_id.swap(layout.id_start, layout.id_start + 1);
        let mut overlap = value.to_vec();
        overlap[layout.offset_start + 1] = overlap[layout.offset_start];
        let mut bad_child = value.to_vec();
        let text = bad_child
            .windows(10)
            .position(|s| s == b"unselected")
            .unwrap();
        bad_child[text - 1] = 0xfc;
        let mut tail = value.to_vec();
        tail.push(0);
        let mut wrong_dictionary = md.to_vec();
        let a = wrong_dictionary.iter().rposition(|b| *b == b'a').unwrap();
        wrong_dictionary[a] = b'z';
        for (v, m) in [
            (&wrong_id[..], md),
            (&overlap, md),
            (&bad_child, md),
            (&tail, md),
            (value, &wrong_dictionary),
        ] {
            assert!(validate_payload(v, m).is_err());
            assert!(cache.validate(v, m).is_err());
            cache.validate(value, md).unwrap();
        }
    }
    use crate::spec::{BigIntType, BooleanType, TimeType, VarCharType};

    fn empty_metadata() -> Vec<u8> {
        vec![VERSION, 0, 0]
    }

    #[test]
    fn metadata_cache_requires_exact_valid_bytes() {
        let make_large = |suffix: char| {
            let fields = (0..5342)
                .map(|i| format!("\"field_{i:04}_{suffix}_{i:032}_abcdefghijklmnop\":0"))
                .collect::<Vec<_>>()
                .join(",");
            GenericVariant::parse_json(&format!("{{{fields}}}"))
                .unwrap()
                .metadata()
                .to_vec()
        };
        let first = make_large('a');
        let second = make_large('b');
        let third = GenericVariant::parse_json("42").unwrap();
        assert_ne!(first, second);
        assert!(first.len() > 256 * 1024);
        VALIDATED_METADATA.with(|cached| cached.borrow_mut().clear());
        validate_metadata(&first).unwrap();
        validate_metadata(&second).unwrap();
        validate_metadata(third.metadata()).unwrap();
        let cached_pointers = VALIDATED_METADATA.with(|cached| {
            cached
                .borrow()
                .iter()
                .map(|metadata| metadata.as_ptr())
                .collect::<Vec<_>>()
        });
        for _ in 0..100 {
            validate_metadata(&first).unwrap();
            validate_metadata(third.metadata()).unwrap();
            validate_metadata(&second).unwrap();
        }
        VALIDATED_METADATA.with(|cached| {
            assert_eq!(
                cached
                    .borrow()
                    .iter()
                    .map(|metadata| metadata.as_ptr())
                    .collect::<Vec<_>>(),
                cached_pointers,
                "repeated dictionaries must remain cached instead of being rebuilt"
            );
        });

        let mut malformed = first.clone();
        *malformed.last_mut().unwrap() = 0xff;
        assert_eq!(malformed.len(), first.len());
        assert!(validate_metadata(&malformed).is_err());
        validate_metadata(&first).unwrap();
    }

    #[test]
    fn metadata_cache_respects_entry_and_byte_limits() {
        VALIDATED_METADATA.with(|cached| cached.borrow_mut().clear());
        for i in 0..=MAX_CACHED_VARIANT_METADATA_ENTRIES {
            let variant = GenericVariant::parse_json(&format!(r#"{{"field_{i}":0}}"#)).unwrap();
            validate_metadata(variant.metadata()).unwrap();
        }
        VALIDATED_METADATA.with(|cached| {
            let cached = cached.borrow();
            assert_eq!(cached.len(), MAX_CACHED_VARIANT_METADATA_ENTRIES);
            assert!(
                cached.iter().map(Vec::len).sum::<usize>()
                    <= MAX_CACHED_VARIANT_METADATA_TOTAL_BYTES
            );
        });

        let wide = |suffix: usize, count: usize| {
            let fields = (0..count)
                .map(|i| format!(r#""field_{i:04}_{suffix}_{i:032}_abcdefghijklmnop":0"#))
                .collect::<Vec<_>>()
                .join(",");
            GenericVariant::parse_json(&format!("{{{fields}}}"))
                .unwrap()
                .metadata()
                .to_vec()
        };
        let large = wide(0, 5_342);
        let oversize = wide(1, 9_000);
        assert!(large.len() > MAX_CACHED_VARIANT_METADATA_TOTAL_BYTES / 4);
        assert!(large.len() <= MAX_CACHED_VARIANT_METADATA_BYTES);
        assert!(oversize.len() > MAX_CACHED_VARIANT_METADATA_BYTES);
        VALIDATED_METADATA.with(|cached| cached.borrow_mut().clear());
        for suffix in 0..4 {
            let metadata = wide(suffix, 5_342);
            validate_metadata(&metadata).unwrap();
            VALIDATED_METADATA.with(|cached| {
                let cached = cached.borrow();
                assert!(cached.len() <= MAX_CACHED_VARIANT_METADATA_ENTRIES);
                assert!(
                    cached.iter().map(Vec::len).sum::<usize>()
                        <= MAX_CACHED_VARIANT_METADATA_TOTAL_BYTES
                );
            });
        }
        VALIDATED_METADATA.with(|cached| {
            assert!(!cached.borrow().iter().any(|entry| entry == &large));
        });
        VALIDATED_METADATA.with(|cached| cached.borrow_mut().clear());
        let rotating = (0..9).map(|suffix| wide(suffix, 1_000)).collect::<Vec<_>>();
        assert!(
            rotating.iter().map(Vec::len).sum::<usize>() < MAX_CACHED_VARIANT_METADATA_TOTAL_BYTES
        );
        for metadata in &rotating {
            validate_metadata(metadata).unwrap();
        }
        VALIDATED_METADATA.with(|cached| {
            assert_eq!(cached.borrow().len(), rotating.len());
        });
        let before = VALIDATED_METADATA.with(|cached| cached.borrow().len());
        validate_metadata(&oversize).unwrap();
        VALIDATED_METADATA.with(|cached| {
            let cached = cached.borrow();
            assert_eq!(cached.len(), before);
            assert!(!cached.iter().any(|entry| entry == &oversize));
        });
    }

    fn simple_object_shredding_schema() -> VariantSchema {
        let configured = DataType::Row(RowType::new(vec![
            DataField::new(7, "age".to_string(), DataType::BigInt(BigIntType::new())),
            DataField::new(
                8,
                "city".to_string(),
                DataType::VarChar(VarCharType::string_type()),
            ),
            DataField::new(
                9,
                "active".to_string(),
                DataType::Boolean(BooleanType::new()),
            ),
        ]));
        let DataType::Row(physical) = variant_shredding_type(&configured).unwrap() else {
            panic!("expected row shredding type");
        };
        build_variant_schema(&physical).unwrap()
    }

    #[test]
    fn clipped_shredded_paths_do_not_rebuild_unrequested_parent_values() {
        let full = simple_object_shredding_schema();
        let mut clipped = full.clone();
        clipped.variant_idx = None;
        for (json, expected) in [
            (r#"{"age":7,"city":"x","extra":true}"#, Some("7")),
            ("42", None),
            ("null", None),
            ("[]", None),
            ("{}", None),
        ] {
            let variant = GenericVariant::parse_json(json).unwrap();
            let shredded = cast_shredded(&variant, &full).unwrap();
            let actual = extract_shredded_path(&shredded, &clipped, "$.age").unwrap();
            assert_eq!(
                actual.map(|value| value.to_json().unwrap()).as_deref(),
                expected,
                "{json}"
            );
        }
        let malformed = ShreddedRow::new(full.num_fields);
        assert!(extract_shredded_path(&malformed, &full, "$.age").is_err());
        let scalar = GenericVariant::parse_json("42").unwrap();
        let row = cast_shredded(&scalar, &full).unwrap();
        assert!(
            rebuild_shredded(&row, &clipped).is_err(),
            "whole values still require the pruned fallback"
        );
    }

    #[test]
    fn cached_shredded_residual_cast_matches_existing_extraction() {
        let configured = DataType::Row(RowType::new(vec![
            DataField::new(7, "a".to_string(), DataType::Double(DoubleType::new())),
            DataField::new(8, "b".to_string(), DataType::Double(DoubleType::new())),
        ]));
        let DataType::Row(physical) = variant_shredding_type(&configured).unwrap() else {
            panic!("expected row shredding type");
        };
        let schema = build_variant_schema(&physical).unwrap();
        let target = DataType::Float(FloatType::new());
        for json in [
            r#"{"a":0,"b":1}"#,
            r#"{"a":2.5,"b":0}"#,
            r#"{"a":"bad","b":1}"#,
            r#"{"a":null,"b":1}"#,
            r#"{"b":1}"#,
            r#"{"c":0}"#,
            r#"{"d":0}"#,
            "42",
            "null",
        ] {
            let variant = GenericVariant::parse_json(json).unwrap();
            let shredded = cast_shredded(&variant, &schema).unwrap();
            for fail_on_error in [false, true] {
                let mut metadata_validation =
                    VariantMetadataValidation::new(variant.metadata(), false);
                for path in ["$.a", "$.b"] {
                    let expected =
                        extract_shredded_path(&shredded, &schema, path).and_then(|selected| {
                            selected
                                .map(|value| {
                                    cast_variant_to_shredded_value(
                                        value.as_ref()?,
                                        &target,
                                        fail_on_error,
                                    )
                                })
                                .transpose()
                                .map(Option::flatten)
                        });
                    let actual = extract_shredded_path_cast(
                        &shredded,
                        &schema,
                        &mut metadata_validation,
                        path,
                        &target,
                        fail_on_error,
                    );
                    assert_eq!(
                        actual.is_err(),
                        expected.is_err(),
                        "{json} {path} {fail_on_error}"
                    );
                    if let (Ok(actual), Ok(expected)) = (actual, expected) {
                        assert_eq!(actual, expected, "{json} {path} {fail_on_error}");
                    }
                }
            }
        }
    }

    #[test]
    fn cached_shredded_nested_object_and_array_paths_match_existing_extraction() {
        let configured = DataType::Row(RowType::new(vec![
            DataField::new(
                7,
                "object".to_string(),
                DataType::Row(RowType::new(vec![DataField::new(
                    8,
                    "a".to_string(),
                    DataType::Double(DoubleType::new()),
                )])),
            ),
            DataField::new(
                9,
                "items".to_string(),
                DataType::Array(ArrayType::new(DataType::Double(DoubleType::new()))),
            ),
        ]));
        let DataType::Row(physical) = variant_shredding_type(&configured).unwrap() else {
            panic!("expected row shredding type");
        };
        let schema = build_variant_schema(&physical).unwrap();
        let target = DataType::Float(FloatType::new());
        for json in [
            r#"{"object":{"a":0,"extra":1},"items":[0,2.5]}"#,
            r#"{"object":{"a":2.5},"items":[3.5,0]}"#,
            r#"{"object":null,"items":[]}"#,
        ] {
            let variant = GenericVariant::parse_json(json).unwrap();
            let shredded = cast_shredded(&variant, &schema).unwrap();
            let mut metadata = VariantMetadataValidation::new(variant.metadata(), false);
            for path in ["$.object.a", "$.object.extra", "$.items[0]", "$.items[1]"] {
                let expected = extract_shredded_path(&shredded, &schema, path)
                    .unwrap()
                    .and_then(|selected| {
                        cast_variant_to_shredded_value(selected.as_ref().unwrap(), &target, false)
                            .unwrap()
                    });
                let actual = extract_shredded_path_cast(
                    &shredded,
                    &schema,
                    &mut metadata,
                    path,
                    &target,
                    false,
                )
                .unwrap();
                assert_eq!(actual, expected, "{json} {path}");
            }
        }
    }

    #[test]
    fn cold_paths_share_residual_validation_within_one_row() {
        let schema = simple_object_shredding_schema();
        let target = DataType::Float(FloatType::new());
        for row_value in [1, 2] {
            let fields = (0..64)
                .map(|i| format!("\"cold_{i}\":{}", i + row_value))
                .collect::<Vec<_>>()
                .join(",");
            let variant = GenericVariant::parse_json(&format!("{{\"age\":7,{fields}}}")).unwrap();
            let shredded = cast_shredded(&variant, &schema).unwrap();
            // Even a previously validated metadata dictionary must not supply
            // a residual-validation result for a different row.
            let mut validation = VariantMetadataValidation::new(variant.metadata(), true);
            for i in 0..64 {
                let value = extract_shredded_path_cast(
                    &shredded,
                    &schema,
                    &mut validation,
                    &format!("$.cold_{i}"),
                    &target,
                    true,
                )
                .unwrap();
                assert_eq!(value, Some(ShreddedValue::Float32((i + row_value) as f32)));
            }
            assert_eq!(validation.extraction_validations, 1);
        }
    }

    #[test]
    fn extraction_cache_revalidates_distinct_and_truncated_residuals() {
        let variant = GenericVariant::parse_json(r#"{"a":1,"b":2}"#).unwrap();
        let value = variant.value();
        let copy = value.to_vec();
        let mut invalid = value.to_vec();
        invalid[0] = 0xff;
        let mut validation = VariantMetadataValidation::new(variant.metadata(), false);
        for _ in 0..2 {
            assert!(VariantRef::for_extraction(value, &mut validation).is_ok());
        }
        assert_eq!(validation.extraction_validations, 1);
        assert!(VariantRef::for_extraction(&copy, &mut validation).is_ok());
        assert_eq!(validation.extraction_validations, 2);
        // Same address as the cached slice, but a different length.
        assert!(VariantRef::for_extraction(&copy[..copy.len() - 1], &mut validation).is_err());
        // Failure must not populate the cache or poison the last valid entry.
        for _ in 0..2 {
            assert!(VariantRef::for_extraction(&invalid, &mut validation).is_err());
        }
        assert_eq!(validation.extraction_validations, 5);
        assert!(VariantRef::for_extraction(&copy, &mut validation).is_ok());
        assert_eq!(validation.extraction_validations, 5);
    }

    #[test]
    fn cached_shredded_residual_preserves_malformed_and_conflicting_values() {
        let DataType::Row(physical) =
            variant_shredding_type(&DataType::Double(DoubleType::new())).unwrap()
        else {
            panic!("expected row shredding type");
        };
        let schema = build_variant_schema(&physical).unwrap();
        let variant = GenericVariant::parse_json("0").unwrap();
        let residual = cast_shredded(&variant, &schema).unwrap();
        let target = DataType::Float(FloatType::new());
        let compare = |row: &ShreddedRow, metadata_bytes: &[u8]| {
            let expected = extract_shredded_path(row, &schema, "$").and_then(|selected| {
                selected
                    .map(|value| cast_variant_to_shredded_value(value.as_ref()?, &target, false))
                    .transpose()
                    .map(Option::flatten)
            });
            let mut metadata = VariantMetadataValidation::new(metadata_bytes, false);
            let actual =
                extract_shredded_path_cast(row, &schema, &mut metadata, "$", &target, false);
            assert_eq!(actual.is_err(), expected.is_err());
            if let (Ok(actual), Ok(expected)) = (actual, expected) {
                assert_eq!(actual, expected);
            }
        };
        compare(&residual, variant.metadata());

        let mut bad_value = residual.clone();
        bad_value
            .set(
                schema.variant_idx.unwrap(),
                ShreddedValue::Binary(vec![0xff]),
            )
            .unwrap();
        compare(&bad_value, variant.metadata());

        let mut bad_metadata = residual.clone();
        let mut bytes = variant.metadata().to_vec();
        bytes.pop();
        bad_metadata
            .set(
                schema.top_level_metadata_idx.unwrap(),
                ShreddedValue::Binary(bytes.clone()),
            )
            .unwrap();
        compare(&bad_metadata, &bytes);

        let mut both = residual.clone();
        both.set(schema.typed_idx.unwrap(), ShreddedValue::Float64(1.5))
            .unwrap();
        compare(&both, variant.metadata());
    }

    /// Decode-only comparison, deliberately excluding Parquet I/O and DataLoader work.
    /// Run with `cargo test --release -p paimon --lib benchmark_wide_shredded_residual_cast -- --ignored --nocapture`.
    #[test]
    #[ignore = "local synthetic performance comparison"]
    fn benchmark_wide_shredded_residual_cast() {
        use std::hint::black_box;
        use std::time::{Duration, Instant};

        let configured = DataType::Row(RowType::new(
            (0..200)
                .map(|i| {
                    DataField::new(i + 1, format!("f{i}"), DataType::Double(DoubleType::new()))
                })
                .collect(),
        ));
        let DataType::Row(physical) = variant_shredding_type(&configured).unwrap() else {
            panic!("expected row shredding type");
        };
        let schema = build_variant_schema(&physical).unwrap();
        let fields = (0..5_342)
            .map(|i| {
                if !(27..200).contains(&i) {
                    format!(r#""f{i}":0"#)
                } else {
                    format!(r#""f{i}":{i}.5"#)
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        let variant = GenericVariant::parse_json(&format!("{{{fields}}}")).unwrap();
        let shredded = cast_shredded(&variant, &schema).unwrap();
        let Some(ShreddedValue::Row(object)) =
            schema.typed_idx.and_then(|index| shredded.field(index))
        else {
            panic!("expected shredded object");
        };
        for field in schema.object_schema.as_ref().unwrap().iter().take(27) {
            let index = schema.object_field_index(&field.field_name).unwrap();
            let Some(ShreddedValue::Row(child)) = object.field(index) else {
                panic!("expected shredded child");
            };
            assert!(child.field(field.schema.variant_idx.unwrap()).is_some());
        }
        let paths = (0..27).map(|i| format!("$.f{i}")).collect::<Vec<_>>();
        let target = DataType::Float(FloatType::new());
        for path in &paths {
            let old = extract_shredded_path(&shredded, &schema, path)
                .unwrap()
                .and_then(|value| {
                    cast_variant_to_shredded_value(value.as_ref().unwrap(), &target, false).unwrap()
                });
            let mut metadata = VariantMetadataValidation::new(variant.metadata(), false);
            let new =
                extract_shredded_path_cast(&shredded, &schema, &mut metadata, path, &target, false)
                    .unwrap();
            assert_eq!(new, old);
        }

        let mut old_times = Vec::new();
        let mut new_times = Vec::new();
        for round in 0..5 {
            let measure = |optimized: bool| {
                let start = Instant::now();
                for _ in 0..512 {
                    let mut metadata = VariantMetadataValidation::new(variant.metadata(), false);
                    for path in &paths {
                        let value = if optimized {
                            extract_shredded_path_cast(
                                &shredded,
                                &schema,
                                &mut metadata,
                                path,
                                &target,
                                false,
                            )
                            .unwrap()
                        } else {
                            extract_shredded_path(&shredded, &schema, path)
                                .unwrap()
                                .and_then(|value| {
                                    cast_variant_to_shredded_value(
                                        value.as_ref().unwrap(),
                                        &target,
                                        false,
                                    )
                                    .unwrap()
                                })
                        };
                        black_box(value);
                    }
                }
                start.elapsed()
            };
            if round % 2 == 0 {
                old_times.push(measure(false));
                new_times.push(measure(true));
            } else {
                new_times.push(measure(true));
                old_times.push(measure(false));
            }
        }
        old_times.sort();
        new_times.sort();
        let old: Duration = old_times[old_times.len() / 2];
        let new: Duration = new_times[new_times.len() / 2];
        println!("512 synthetic rows, 5342 metadata keys, 27 residual fields of 200 projected: legacy={old:?}, direct={new:?}");
    }

    #[test]
    fn variant_shredding_schema_matches_java_shape() {
        let configured = DataType::Row(RowType::new(vec![
            DataField::new(7, "age".to_string(), DataType::BigInt(BigIntType::new())),
            DataField::new(
                8,
                "city".to_string(),
                DataType::VarChar(VarCharType::string_type()),
            ),
        ]));
        let DataType::Row(physical) = variant_shredding_type(&configured).unwrap() else {
            panic!("expected row shredding type");
        };

        assert_eq!(physical.fields()[0].name(), VARIANT_METADATA_FIELD_NAME);
        assert_eq!(physical.fields()[1].name(), VARIANT_VALUE_FIELD_NAME);
        assert_eq!(physical.fields()[2].name(), VARIANT_TYPED_VALUE_FIELD_NAME);

        let DataType::Row(typed_object) = physical.fields()[2].data_type() else {
            panic!("expected typed_value object row");
        };
        assert_eq!(typed_object.fields()[0].name(), "age");
        assert!(!typed_object.fields()[0].data_type().is_nullable());
        let DataType::Row(age_shred) = typed_object.fields()[0].data_type() else {
            panic!("expected shredded scalar row");
        };
        assert_eq!(age_shred.fields()[0].name(), VARIANT_VALUE_FIELD_NAME);
        assert_eq!(age_shred.fields()[1].name(), VARIANT_TYPED_VALUE_FIELD_NAME);
    }

    #[test]
    fn variant_shredding_schema_rejects_unsupported_time_type() {
        let err = variant_shredding_type(&DataType::Time(TimeType::new(3).unwrap())).unwrap_err();
        assert!(format!("{err:?}").contains("Invalid variant shredding schema"));
    }

    #[test]
    fn shredded_timestamp_typed_value_is_pinned_to_micros() {
        // A configured shredding schema may declare TIMESTAMP(3), but the
        // Variant binary stores timestamps as microseconds, so the shredded
        // typed_value must be microseconds (precision 6). Otherwise the micros
        // value is written into a millisecond-annotated column and read back
        // x1000 wrong by any precision-aware engine.
        let cases = [
            DataType::Timestamp(TimestampType::new(3).unwrap()),
            DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(0).unwrap()),
            DataType::Timestamp(TimestampType::new(9).unwrap()),
        ];
        for configured in cases {
            let DataType::Row(physical) = variant_shredding_type(&configured).unwrap() else {
                panic!("expected row shredding type");
            };
            let typed_value = physical.fields()[2].data_type();
            let precision = match typed_value {
                DataType::Timestamp(t) => t.precision(),
                DataType::LocalZonedTimestamp(t) => t.precision(),
                other => panic!("expected timestamp typed_value, got {other:?}"),
            };
            assert_eq!(
                precision, 6,
                "shredded timestamp typed_value must be micros, got precision {precision}"
            );
        }

        // Non-timestamp scalars are left untouched.
        let DataType::Row(physical) =
            variant_shredding_type(&DataType::BigInt(BigIntType::new())).unwrap()
        else {
            panic!("expected row shredding type");
        };
        assert!(matches!(
            physical.fields()[2].data_type(),
            DataType::BigInt(_)
        ));
    }

    fn timestamp_variant(value: i64, ntz: bool) -> GenericVariant {
        let mut builder = VariantBuilder::new();
        if ntz {
            builder.append_timestamp_ntz(value);
        } else {
            builder.append_timestamp(value);
        }
        builder.result().unwrap()
    }

    #[test]
    fn cast_and_rebuild_shredded_timestamp_ntz_preserves_kind() {
        let configured =
            DataType::Timestamp(TimestampType::new(TimestampType::DEFAULT_PRECISION).unwrap());
        let DataType::Row(physical) = variant_shredding_type(&configured).unwrap() else {
            panic!("expected row shredding type");
        };
        let schema = build_variant_schema(&physical).unwrap();
        let variant = timestamp_variant(1_700_000_000_123_456, true);

        let row = cast_shredded(&variant, &schema).unwrap();
        assert!(matches!(
            row.field(2),
            Some(ShreddedValue::Timestamp(1_700_000_000_123_456))
        ));

        let rebuilt = rebuild_shredded(&row, &schema).unwrap();
        let rebuilt_ref = rebuilt.as_ref().unwrap();
        assert_eq!(rebuilt_ref.kind().unwrap(), VariantKind::TimestampNtz);
        assert_eq!(rebuilt_ref.get_long().unwrap(), 1_700_000_000_123_456);
    }

    #[test]
    fn cast_and_rebuild_shredded_object_keeps_leftover_fields() {
        let schema = simple_object_shredding_schema();
        let variant = GenericVariant::parse_json(
            r#"{"age":27,"city":"Beijing","extra":"left","nested":{"x":1}}"#,
        )
        .unwrap();

        let row = cast_shredded(&variant, &schema).unwrap();
        assert!(matches!(row.field(0), Some(ShreddedValue::Binary(_))));
        assert!(matches!(row.field(1), Some(ShreddedValue::Binary(_))));
        let Some(ShreddedValue::Row(object)) = row.field(2) else {
            panic!("expected typed object");
        };
        let Some(ShreddedValue::Row(age)) = object.field(0) else {
            panic!("expected age row");
        };
        assert!(matches!(age.field(1), Some(ShreddedValue::Int64(27))));
        let Some(ShreddedValue::Row(city)) = object.field(1) else {
            panic!("expected city row");
        };
        assert!(matches!(
            city.field(1),
            Some(ShreddedValue::String(value)) if value == "Beijing"
        ));

        let rebuilt = rebuild_shredded(&row, &schema).unwrap();
        assert_eq!(rebuilt.to_json().unwrap(), variant.to_json().unwrap());
    }

    #[test]
    fn extracting_mixed_typed_and_residual_object_preserves_metadata_ids() {
        let schema = simple_object_shredding_schema();
        let original = GenericVariant::parse_json(r#"{"age":27,"extra":{"nested":1}}"#).unwrap();
        let row = cast_shredded(&original, &schema).unwrap();
        let expected = original.to_json().unwrap();
        let string_type = DataType::VarChar(VarCharType::string_type());

        for fail_on_error in [false, true] {
            let mut metadata = VariantMetadataValidation::new(original.metadata(), false);
            assert_eq!(
                extract_shredded_path_cast(
                    &row,
                    &schema,
                    &mut metadata,
                    "$",
                    &string_type,
                    fail_on_error,
                )
                .unwrap(),
                Some(ShreddedValue::String(expected.clone()))
            );
        }
    }

    #[test]
    fn rebuild_shredded_reuses_original_metadata_ids() {
        let schema = simple_object_shredding_schema();
        assert_eq!(schema.object_schema_order, vec![2, 0, 1]);
        // The source dictionary order differs from the shredding schema order.
        let original = GenericVariant::parse_json(
            r#"{"city":"Beijing","nested":{"x":1},"age":27,"active":true}"#,
        )
        .unwrap();
        let row = cast_shredded(&original, &schema).unwrap();
        let mut cache = RebuildMetadataCache::default();

        for _ in 0..2 {
            let rebuilt = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap();
            assert_eq!(rebuilt.metadata(), original.metadata());
            assert_eq!(rebuilt.to_json().unwrap(), original.to_json().unwrap());
        }
        assert_eq!(cache.entries.len(), 1);
    }

    #[test]
    fn rebuild_shredded_rejects_oversized_metadata_without_residual() {
        let schema = simple_object_shredding_schema();
        let original = GenericVariant::parse_json(r#"{"age":27}"#).unwrap();
        let mut row = cast_shredded(&original, &schema).unwrap();
        assert!(row.field(schema.variant_idx.unwrap()).is_none());

        // A valid two-key dictionary: "age" plus one unused, very long key.
        // Its size is 128 MiB + 17 bytes, while the reconstructed value is small.
        let mut metadata = vec![b'x'; SIZE_LIMIT + 17];
        metadata[0] = VERSION | (3 << 6);
        write_le_at(&mut metadata, 1, 2, 4);
        write_le_at(&mut metadata, 5, 0, 4);
        write_le_at(&mut metadata, 9, 3, 4);
        write_le_at(&mut metadata, 13, SIZE_LIMIT, 4);
        metadata[17..20].copy_from_slice(b"age");
        validate_metadata(&metadata).unwrap();

        row.set(
            schema.top_level_metadata_idx.unwrap(),
            ShreddedValue::Binary(metadata),
        )
        .unwrap();
        let err = rebuild_shredded_with_cache(&row, &schema, &mut RebuildMetadataCache::default())
            .unwrap_err();
        assert!(
            matches!(err, Error::DataInvalid { message, .. } if message.contains("size limit"))
        );
    }

    #[test]
    fn compact_rebuild_skips_unused_metadata_for_fully_typed_row() {
        let schema = simple_object_shredding_schema();
        let original = GenericVariant::parse_json(r#"{"age":27}"#).unwrap();
        let mut row = cast_shredded(&original, &schema).unwrap();
        assert!(row.field(schema.variant_idx.unwrap()).is_none());

        let unused_keys = (0..512)
            .map(|key| format!(r#", "zz_{key:04}_abcdefghijklmnop":0"#))
            .collect::<String>();
        let wide = GenericVariant::parse_json(&format!(r#"{{"age":27{unused_keys}}}"#)).unwrap();
        let mut metadata = wide.metadata().to_vec();
        assert!(metadata.len() > MIN_SPARSE_REBUILD_METADATA_BYTES);

        row.set(
            schema.top_level_metadata_idx.unwrap(),
            ShreddedValue::Binary(metadata.clone()),
        )
        .unwrap();
        let mut cache = RebuildMetadataCache::default();
        let rebuilt = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap();
        assert_eq!(rebuilt.to_json().unwrap(), original.to_json().unwrap());
        assert!(
            cache.entries.is_empty(),
            "the valid row must use compact output"
        );

        *metadata.last_mut().unwrap() = 0xff;
        row.set(
            schema.top_level_metadata_idx.unwrap(),
            ShreddedValue::Binary(metadata),
        )
        .unwrap();
        let rebuilt = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap();
        assert_eq!(rebuilt.to_json().unwrap(), original.to_json().unwrap());
        assert!(cache.validated.is_empty());

        // Distinct borrowed values, as with plain Parquet pages, must not
        // populate either validation cache when the dictionary is discarded.
        let valid_metadata = wide.metadata().to_vec();
        let mut distinct = Vec::with_capacity(512);
        for suffix in 0..512 {
            let mut bytes = valid_metadata.clone();
            let end = bytes.len();
            bytes[end - 3..].copy_from_slice(format!("{suffix:03x}").as_bytes());
            distinct.push(bytes);
        }
        let mut borrowed_cache = RebuildMetadataCache::default();
        for metadata in &distinct {
            let rebuilt = rebuild_shredded_with_borrowed_metadata(
                &row,
                &schema,
                &mut borrowed_cache,
                metadata,
                None,
            )
            .unwrap();
            assert_eq!(rebuilt.to_json().unwrap(), original.to_json().unwrap());
        }
        assert!(borrowed_cache.validated_borrowed.is_empty());
        assert!(borrowed_cache.validated_dictionary_keys.is_empty());
    }

    #[test]
    fn compact_rebuild_validates_source_metadata_with_residual() {
        let schema = simple_object_shredding_schema();
        let original = GenericVariant::parse_json(r#"{"age":27,"extra":1}"#).unwrap();
        let mut row = cast_shredded(&original, &schema).unwrap();
        assert!(row.field(schema.variant_idx.unwrap()).is_some());
        let unused_keys = (0..512)
            .map(|key| format!(r#", "zz_{key:04}_abcdefghijklmnop":0"#))
            .collect::<String>();
        let wide =
            GenericVariant::parse_json(&format!(r#"{{"age":27,"extra":1{unused_keys}}}"#)).unwrap();
        let mut metadata = wide.metadata().to_vec();
        assert!(metadata.len() > MIN_SPARSE_REBUILD_METADATA_BYTES);
        row.set(
            schema.top_level_metadata_idx.unwrap(),
            ShreddedValue::Binary(metadata.clone()),
        )
        .unwrap();
        let mut cache = RebuildMetadataCache::default();
        let rebuilt = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap();
        assert_eq!(rebuilt.to_json().unwrap(), original.to_json().unwrap());
        assert!(cache.entries.is_empty(), "the row must use compact output");
        *metadata.last_mut().unwrap() = 0xff;
        row.set(
            schema.top_level_metadata_idx.unwrap(),
            ShreddedValue::Binary(metadata),
        )
        .unwrap();
        let err = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap_err();
        assert!(matches!(err, Error::DataInvalid { message, .. } if message.contains("UTF-8")));
    }

    #[test]
    fn compact_rebuild_validates_source_metadata_with_nested_residual() {
        let configured = DataType::Row(RowType::new(vec![DataField::new(
            7,
            "nested".to_string(),
            DataType::Row(RowType::new(vec![DataField::new(
                8,
                "age".to_string(),
                DataType::BigInt(BigIntType::new()),
            )])),
        )]));
        let DataType::Row(physical) = variant_shredding_type(&configured).unwrap() else {
            panic!("expected row shredding type");
        };
        let schema = build_variant_schema(&physical).unwrap();
        let original = GenericVariant::parse_json(r#"{"nested":{"age":27,"cold":1}}"#).unwrap();
        let mut row = cast_shredded(&original, &schema).unwrap();
        assert!(row.field(schema.variant_idx.unwrap()).is_none());
        assert!(shredded_row_has_residual(&row, &schema, 0));

        let unused_keys = (0..512)
            .map(|key| format!(r#", "zz_{key:04}_abcdefghijklmnop":0"#))
            .collect::<String>();
        let wide = GenericVariant::parse_json(&format!(
            r#"{{"nested":{{"age":27,"cold":1}}{unused_keys}}}"#
        ))
        .unwrap();
        let mut metadata = wide.metadata().to_vec();
        assert!(metadata.len() > MIN_SPARSE_REBUILD_METADATA_BYTES);
        row.set(
            schema.top_level_metadata_idx.unwrap(),
            ShreddedValue::Binary(metadata.clone()),
        )
        .unwrap();
        let mut cache = RebuildMetadataCache::default();
        let rebuilt = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap();
        assert_eq!(rebuilt.to_json().unwrap(), original.to_json().unwrap());
        assert!(cache.entries.is_empty(), "the row must use compact output");
        *metadata.last_mut().unwrap() = 0xff;
        row.set(
            schema.top_level_metadata_idx.unwrap(),
            ShreddedValue::Binary(metadata),
        )
        .unwrap();
        let err = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap_err();
        assert!(matches!(err, Error::DataInvalid { message, .. } if message.contains("UTF-8")));
    }

    #[test]
    fn rebuild_shredded_compacts_sparse_rows_with_wide_rotating_dictionaries() {
        let schema = simple_object_shredding_schema();
        let small = GenericVariant::parse_json(r#"{"age":27,"extra":{"nested":1}}"#).unwrap();
        let mut row = cast_shredded(&small, &schema).unwrap();
        let dictionaries = (0..9)
            .map(|suffix| {
                let extra = (0..512)
                    .map(|key| format!(r#", "zz_{suffix}_{key:04}":0"#))
                    .collect::<String>();
                let source = GenericVariant::parse_json(&format!(
                    r#"{{"age":27,"extra":{{"nested":1}}{extra}}}"#
                ))
                .unwrap();
                assert!(source.metadata().len() > MIN_SPARSE_REBUILD_METADATA_BYTES);
                source.metadata().to_vec()
            })
            .collect::<Vec<_>>();
        let mut cache = RebuildMetadataCache::default();
        let mut total_metadata_bytes = 0;

        for i in 0..512 {
            row.set(0, ShreddedValue::Binary(dictionaries[i % 9].clone()))
                .unwrap();
            let rebuilt = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap();
            assert_eq!(rebuilt.to_json().unwrap(), small.to_json().unwrap());
            total_metadata_bytes += rebuilt.metadata().len();
        }
        assert!(total_metadata_bytes < 512 * 128);
        assert!(cache.entries.is_empty());
    }

    #[test]
    fn compact_rebuild_reuses_validation_for_rotating_large_dictionaries() {
        let schema = simple_object_shredding_schema();
        let small = GenericVariant::parse_json(r#"{"age":27,"extra":1}"#).unwrap();
        let mut row = cast_shredded(&small, &schema).unwrap();
        assert!(row.field(schema.variant_idx.unwrap()).is_some());
        let dictionaries = (0..17)
            .map(|suffix| {
                let extra = (0..5362)
                    .map(|key| format!(r#", "unused_{suffix}_{key:04}_field":0"#))
                    .collect::<String>();
                GenericVariant::parse_json(&format!(r#"{{"age":27,"extra":1{extra}}}"#))
                    .unwrap()
                    .metadata()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        let total = dictionaries.iter().map(Vec::len).sum::<usize>();
        assert!(total > MAX_CACHED_VARIANT_METADATA_TOTAL_BYTES);
        assert!(total <= MAX_COMPACT_METADATA_BYTES);
        let mut cache = RebuildMetadataCache::default();
        for i in 0..512 {
            row.set(0, ShreddedValue::Binary(dictionaries[i % 17].clone()))
                .unwrap();
            VALIDATED_METADATA.with(|cached| cached.borrow_mut().clear());
            let rebuilt = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap();
            if i >= 17 {
                // A miss would validate and populate the thread-local cache.
                // This asserts reuse, independent of timing or machine speed.
                VALIDATED_METADATA.with(|cached| assert!(cached.borrow().is_empty()));
            }
            assert_eq!(rebuilt.to_json().unwrap(), small.to_json().unwrap());
            assert!(rebuilt.metadata().len() < 128);
        }
        assert!(cache.entries.is_empty());
        assert_eq!(cache.validated.len(), 17);
        assert_eq!(cache.validated_bytes, total);
    }

    #[test]
    fn compact_rebuild_reuses_borrowed_validation_beyond_byte_limit() {
        let schema = simple_object_shredding_schema();
        let small = GenericVariant::parse_json(r#"{"age":27,"extra":1}"#).unwrap();
        let mut row = cast_shredded(&small, &schema).unwrap();
        assert!(row.field(schema.variant_idx.unwrap()).is_some());
        row.fields[schema.top_level_metadata_idx.unwrap()] = None;
        let dictionaries = (0..18)
            .map(|suffix| {
                let extra = (0..5362)
                    .map(|key| format!(r#", "unused_{suffix}_{key:04}_field":0"#))
                    .collect::<String>();
                GenericVariant::parse_json(&format!(r#"{{"age":27,"extra":1{extra}}}"#))
                    .unwrap()
                    .metadata()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert!(dictionaries.iter().map(Vec::len).sum::<usize>() > MAX_COMPACT_METADATA_BYTES);
        let mut cache = RebuildMetadataCache::default();
        for i in 0..512 {
            VALIDATED_METADATA.with(|cached| cached.borrow_mut().clear());
            let rebuilt = rebuild_shredded_with_borrowed_metadata(
                &row,
                &schema,
                &mut cache,
                &dictionaries[i % dictionaries.len()],
                None,
            )
            .unwrap();
            if i >= dictionaries.len() {
                // A miss would validate and populate the thread-local cache.
                VALIDATED_METADATA.with(|cached| assert!(cached.borrow().is_empty()));
            }
            assert_eq!(rebuilt.to_json().unwrap(), small.to_json().unwrap());
        }
        assert_eq!(cache.validated_borrowed.len(), dictionaries.len());
        let duplicate = dictionaries[0].clone();
        VALIDATED_METADATA.with(|cached| cached.borrow_mut().clear());
        rebuild_shredded_with_borrowed_metadata(&row, &schema, &mut cache, &duplicate, None)
            .unwrap();
        // A different Arrow slice with the same bytes must reuse validation too.
        VALIDATED_METADATA.with(|cached| assert!(cached.borrow().is_empty()));
        assert_eq!(cache.validated_borrowed.len(), dictionaries.len());
        assert_eq!(
            cache.validated_borrowed_recent.len(),
            RECENT_BORROWED_METADATA_ENTRIES
        );
        cache.validated_borrowed.clear();
        let duplicate_again = duplicate.clone();
        rebuild_shredded_with_borrowed_metadata(&row, &schema, &mut cache, &duplicate_again, None)
            .unwrap();
        // An equal Arrow slice uses the recent exact-byte match before hashing.
        VALIDATED_METADATA.with(|cached| assert!(cached.borrow().is_empty()));
        assert!(cache.validated_borrowed.is_empty());
        let mut invalid = duplicate.clone();
        invalid[0] = 0xff;
        assert!(cache
            .validate_compact_metadata_borrowed(&invalid, None)
            .is_err());
        assert!(cache.validated.is_empty());

        let mut dictionary_cache = RebuildMetadataCache::default();
        for i in 0..512 {
            VALIDATED_METADATA.with(|cached| cached.borrow_mut().clear());
            let key = (i % dictionaries.len()) as i32;
            rebuild_shredded_with_borrowed_metadata(
                &row,
                &schema,
                &mut dictionary_cache,
                &dictionaries[key as usize],
                Some(key),
            )
            .unwrap();
            if i >= dictionaries.len() {
                VALIDATED_METADATA.with(|cached| assert!(cached.borrow().is_empty()));
            }
        }
        assert_eq!(
            dictionary_cache.validated_dictionary_keys.len(),
            dictionaries.len()
        );
        assert!(dictionary_cache.validated_borrowed.is_empty());
    }

    #[test]
    fn compact_metadata_cache_is_bounded_and_rejects_invalid_bytes() {
        let mut cache = RebuildMetadataCache::default();
        for i in 0..=MAX_COMPACT_METADATA_ENTRIES {
            let v = GenericVariant::parse_json(&format!(r#"{{"key_{i}":0}}"#)).unwrap();
            cache.validate_compact_metadata(v.metadata()).unwrap();
        }
        assert_eq!(cache.validated.len(), MAX_COMPACT_METADATA_ENTRIES);
        assert!(cache.validate_compact_metadata(&[0]).is_err());
        assert_eq!(cache.validated.len(), MAX_COMPACT_METADATA_ENTRIES);
        // Exercise byte eviction and oversized dictionaries independently of
        // the entry limit. Oversized valid dictionaries are not retained.
        for size in [
            MAX_COMPACT_METADATA_BYTES / 2,
            MAX_COMPACT_METADATA_BYTES / 2 + 1,
            MAX_COMPACT_METADATA_BYTES + 1,
        ] {
            let key = "x".repeat(size);
            let v = GenericVariant::parse_json(&format!(r#"{{"{key}":0}}"#)).unwrap();
            cache.validate_compact_metadata(v.metadata()).unwrap();
            assert!(cache.validated_bytes <= MAX_COMPACT_METADATA_BYTES);
            assert_eq!(
                cache.validated_bytes,
                cache.validated.iter().map(|b| b.len()).sum::<usize>()
            );
            if v.metadata().len() > MAX_COMPACT_METADATA_BYTES {
                assert!(!cache.validated.iter().any(|b| b.as_ref() == v.metadata()));
            }
        }
    }

    #[test]
    fn malformed_residual_array_does_not_amplify_preflight_work() {
        // Every array points four elements at the same child. A recursive
        // preflight without repeated-offset detection visits 4^12 nodes.
        let mut bad_array = vec![PRIMITIVE | (NULL << BASIC_TYPE_BITS)];
        for _ in 0..12 {
            let mut parent = vec![array_header(false, 1), 4, 0, 0, 0, 0, bad_array.len() as u8];
            parent.extend_from_slice(&bad_array);
            bad_array = parent;
        }
        assert_eq!(bad_array.len(), 85);
        let metadata = GenericVariant::parse_json("{}").unwrap();
        let mut scan = RebuiltKeyScan {
            metadata: metadata.metadata(),
            distinct: HashSet::new(),
            remaining_nodes: MAX_SPARSE_REBUILD_SCAN_NODES,
            limit: 100,
        };
        assert_eq!(
            scan.visit_binary(&bad_array, 0, 0, &mut HashSet::new()),
            None
        );
        assert!(scan.remaining_nodes > MAX_SPARSE_REBUILD_SCAN_NODES - 32);

        let schema = simple_object_shredding_schema();
        let extra = (0..512)
            .map(|key| format!(r#", "zz_{key:04}":0"#))
            .collect::<String>();
        let source =
            GenericVariant::parse_json(&format!(r#"{{"age":27,"extra":null{extra}}}"#)).unwrap();
        let mut row = cast_shredded(&source, &schema).unwrap();
        let extra_id = (0..514)
            .find(|id| get_metadata_key_ref(source.metadata(), *id).unwrap() == "extra")
            .unwrap();
        let mut bad_root = vec![
            object_header(false, 1, 1),
            1,
            extra_id as u8,
            0,
            bad_array.len() as u8,
        ];
        bad_root.extend_from_slice(&bad_array);
        row.set(schema.variant_idx.unwrap(), ShreddedValue::Binary(bad_root))
            .unwrap();
        assert!(
            rebuild_shredded_with_cache(&row, &schema, &mut RebuildMetadataCache::default())
                .is_err()
        );
    }

    #[test]
    fn rebuild_shredded_keeps_source_dictionary_for_dense_rows() {
        let schema = simple_object_shredding_schema();
        let extra = (0..512)
            .map(|key| format!(r#", "zz_{key:04}":{key}"#))
            .collect::<String>();
        let original = GenericVariant::parse_json(&format!(r#"{{"age":27{extra}}}"#)).unwrap();
        let row = cast_shredded(&original, &schema).unwrap();
        let mut cache = RebuildMetadataCache::default();

        let rebuilt = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap();
        assert_eq!(rebuilt.to_json().unwrap(), original.to_json().unwrap());
        assert_eq!(rebuilt.metadata(), original.metadata());
        assert_eq!(cache.entries.len(), 1);
    }

    #[test]
    fn rebuild_shredded_keeps_source_dictionary_for_dense_nested_rows() {
        let schema = simple_object_shredding_schema();
        let fields = (0..512)
            .map(|key| format!(r#""zz_{key:04}":{key}"#))
            .collect::<Vec<_>>()
            .join(",");
        let original =
            GenericVariant::parse_json(&format!(r#"{{"nested":{{{fields}}}}}"#)).unwrap();
        let row = cast_shredded(&original, &schema).unwrap();
        let mut cache = RebuildMetadataCache::default();

        let rebuilt = rebuild_shredded_with_cache(&row, &schema, &mut cache).unwrap();
        assert_eq!(rebuilt.to_json().unwrap(), original.to_json().unwrap());
        assert_eq!(rebuilt.metadata(), original.metadata());
        assert_eq!(cache.entries.len(), 1);
    }

    #[test]
    fn rebuild_shredded_extends_metadata_for_merged_typed_fields() {
        let schema = simple_object_shredding_schema();
        let original = GenericVariant::parse_json(r#"{"age":27}"#).unwrap();
        let mut row = cast_shredded(&original, &schema).unwrap();
        row.set(0, ShreddedValue::Binary(empty_metadata())).unwrap();

        let rebuilt = rebuild_shredded(&row, &schema).unwrap();
        assert_eq!(rebuilt.to_json().unwrap(), original.to_json().unwrap());
        assert_eq!(get_metadata_key(rebuilt.metadata(), 0).unwrap(), "age");
    }

    #[test]
    fn rebuild_shredded_rejects_corrupt_residual_value() {
        let schema = simple_object_shredding_schema();
        let original = GenericVariant::parse_json(r#"{"age":"old"}"#).unwrap();
        let mut row = cast_shredded(&original, &schema).unwrap();
        let Some(ShreddedValue::Row(object)) = row.fields[2].as_mut() else {
            panic!("expected typed object");
        };
        let Some(ShreddedValue::Row(age)) = object.fields[0].as_mut() else {
            panic!("expected age field");
        };
        age.set(0, ShreddedValue::Binary(vec![0xff])).unwrap();

        assert!(rebuild_shredded(&row, &schema).is_err());
    }

    #[test]
    fn rebuild_shredded_rejects_misordered_residual_keys() {
        let schema = simple_object_shredding_schema();
        let original = GenericVariant::parse_json(r#"{"age":27,"left":1,"right":2}"#).unwrap();
        let mut row = cast_shredded(&original, &schema).unwrap();
        let idx = schema.variant_idx.unwrap();
        let Some(ShreddedValue::Binary(value)) = row.field(idx) else {
            panic!("expected residual object");
        };
        let mut malformed = value.clone();
        let layout = object_layout(&malformed, 0).unwrap();
        assert_eq!(layout.size, 2);
        assert_eq!(layout.id_size, 1);
        malformed.swap(layout.id_start, layout.id_start + 1);
        row.set(idx, ShreddedValue::Binary(malformed)).unwrap();
        assert!(rebuild_shredded(&row, &schema).is_err());
    }

    #[test]
    fn residual_validation_checks_final_nesting_depth() {
        let nested = GenericVariant::parse_json("[null]").unwrap();
        let mut metadata = VariantMetadataValidation::new(nested.metadata(), false);
        assert!(VariantRef::new_with_cached_metadata_at_depth(
            nested.value(),
            0,
            &mut metadata,
            MAX_NESTING_DEPTH,
        )
        .is_err());
    }

    #[test]
    fn rebuild_metadata_cache_distinguishes_equal_length_dictionaries() {
        let mut cache = RebuildMetadataCache::default();
        let first = GenericVariant::parse_json(r#"{"a":1}"#).unwrap();
        let second = GenericVariant::parse_json(r#"{"b":1}"#).unwrap();
        assert_eq!(first.metadata().len(), second.metadata().len());

        let first_ids = cache.get_or_parse(first.metadata()).unwrap();
        let second_ids = cache.get_or_parse(second.metadata()).unwrap();
        assert!(!Arc::ptr_eq(&first_ids, &second_ids));
        assert_eq!(first_ids.key_ids.get("a"), Some(&0));
        assert_eq!(second_ids.key_ids.get("b"), Some(&0));
        assert!(Arc::ptr_eq(
            &first_ids,
            &cache.get_or_parse(first.metadata()).unwrap()
        ));
    }

    #[test]
    fn rebuild_metadata_cache_is_bounded_and_rejects_invalid_bytes() {
        let mut cache = RebuildMetadataCache::default();
        for index in 0..=MAX_REBUILD_METADATA_ENTRIES {
            let variant = GenericVariant::parse_json(&format!(r#"{{"key_{index}":1}}"#)).unwrap();
            cache.get_or_parse(variant.metadata()).unwrap();
        }
        assert_eq!(cache.entries.len(), MAX_REBUILD_METADATA_ENTRIES);
        assert!(cache.bytes <= MAX_REBUILD_METADATA_BYTES);
        assert!(cache.get_or_parse(&[0]).is_err());
        assert_eq!(cache.entries.len(), MAX_REBUILD_METADATA_ENTRIES);
    }

    #[test]
    fn cast_shredded_distinguishes_missing_and_untyped_values() {
        let schema = simple_object_shredding_schema();
        let variant = GenericVariant::parse_json(r#"{"age":"old","active":true}"#).unwrap();

        let row = cast_shredded(&variant, &schema).unwrap();
        let Some(ShreddedValue::Row(object)) = row.field(2) else {
            panic!("expected typed object");
        };
        let Some(ShreddedValue::Row(age)) = object.field(0) else {
            panic!("expected age row");
        };
        assert!(matches!(age.field(0), Some(ShreddedValue::Binary(_))));
        assert!(age.field(1).is_none());
        let Some(ShreddedValue::Row(city)) = object.field(1) else {
            panic!("expected city row");
        };
        assert!(city.field(0).is_none());
        assert!(city.field(1).is_none());
        let Some(ShreddedValue::Row(active)) = object.field(2) else {
            panic!("expected active row");
        };
        assert!(matches!(
            active.field(1),
            Some(ShreddedValue::Boolean(true))
        ));

        let rebuilt = rebuild_shredded(&row, &schema).unwrap();
        assert_eq!(rebuilt.to_json().unwrap(), variant.to_json().unwrap());
    }

    #[test]
    fn parse_json_matches_java_basic_object_layout() {
        let variant = GenericVariant::parse_json(r#"{"age":27,"city":"Beijing"}"#).unwrap();
        assert_eq!(
            variant.value(),
            &[
                0x02, 0x02, 0x00, 0x01, 0x00, 0x02, 0x0a, 0x0c, 0x1b, 0x1d, b'B', b'e', b'i', b'j',
                b'i', b'n', b'g'
            ]
        );
        assert_eq!(
            variant.metadata(),
            &[0x01, 0x02, 0x00, 0x03, 0x07, b'a', b'g', b'e', b'c', b'i', b't', b'y']
        );
    }

    #[test]
    fn variant_get_path_reads_objects_and_arrays() {
        let variant =
            GenericVariant::parse_json(r#"{"object":{"name":"Alice"},"array":[1,2,null]}"#)
                .unwrap();
        assert_eq!(
            variant
                .get_path("$.object.name")
                .unwrap()
                .unwrap()
                .get_string()
                .unwrap(),
            "Alice"
        );
        assert_eq!(
            variant
                .get_path("$.array[1]")
                .unwrap()
                .unwrap()
                .get_long()
                .unwrap(),
            2
        );
        assert!(variant
            .get_path("$.array[2]")
            .unwrap()
            .unwrap()
            .is_null()
            .unwrap());
        assert!(variant.get_path("$.array[9]").unwrap().is_none());
    }

    /// Java sorts variant object keys with `BinaryString.compareTo`, i.e. by
    /// unsigned UTF-8 bytes. UTF-16 code-unit order disagrees whenever a non-BMP
    /// key (a surrogate pair, code units `0xD800..=0xDBFF`) meets a key in
    /// `U+E000..=U+FFFF`: UTF-16 puts the surrogate first, UTF-8 puts the 4-byte
    /// sequence last.
    #[test]
    fn object_keys_are_ordered_by_utf8_bytes_like_java() {
        // U+FF21 is EF BC A1 in UTF-8 and FF21 in UTF-16.
        let fullwidth_a = "\u{FF21}";
        // U+1F600 is F0 9F 98 80 in UTF-8 and D83D DE00 in UTF-16.
        let emoji = "\u{1F600}";
        assert!(fullwidth_a.as_bytes() < emoji.as_bytes());
        assert!(
            emoji.encode_utf16().cmp(fullwidth_a.encode_utf16()) == std::cmp::Ordering::Less,
            "the two orders must actually disagree for this fixture to prove anything"
        );

        assert_eq!(
            java_string_cmp(fullwidth_a, emoji),
            std::cmp::Ordering::Less,
            "the comparator must follow UTF-8 bytes, not UTF-16 code units"
        );

        // The writer stores keys in that order, and `to_json` walks the object in
        // stored order, so the emitted key sequence pins the on-disk layout.
        let json = format!(r#"{{"{emoji}":2,"{fullwidth_a}":1}}"#);
        let variant = GenericVariant::parse_json(&json).unwrap();
        assert_eq!(
            variant.to_json().unwrap(),
            format!(r#"{{"{fullwidth_a}":1,"{emoji}":2}}"#)
        );

        // Both keys must still be reachable through the binary search, which uses
        // the same comparator.
        assert_eq!(
            variant
                .get_path(&format!("$.{fullwidth_a}"))
                .unwrap()
                .unwrap()
                .to_json()
                .unwrap(),
            "1"
        );
        assert_eq!(
            variant
                .get_path(&format!("$.{emoji}"))
                .unwrap()
                .unwrap()
                .to_json()
                .unwrap(),
            "2"
        );
    }

    #[test]
    fn to_json_quotes_non_finite_floats_like_java() {
        // A non-finite double/float must serialize as a quoted "Infinity" /
        // "-Infinity" / "NaN" token, matching Java `GenericVariant.toJson`
        // (`appendQuoted(sb, Double.toString(d))`). A bare `inf`/`NaN` from
        // Rust's `to_string` is invalid JSON that breaks any downstream parser.
        let pos_inf = GenericVariant::parse_json("1e400").unwrap();
        assert_eq!(pos_inf.to_json().unwrap(), r#""Infinity""#);
        let neg_inf = GenericVariant::parse_json("-1e400").unwrap();
        assert_eq!(neg_inf.to_json().unwrap(), r#""-Infinity""#);
        // Finite values are unchanged (still bare JSON numbers).
        let finite = GenericVariant::parse_json("1.5").unwrap();
        assert_eq!(finite.to_json().unwrap(), "1.5");
    }

    #[test]
    fn parse_json_rejects_duplicate_object_keys() {
        let err = GenericVariant::parse_json(r#"{"a":1,"a":2}"#).unwrap_err();
        assert!(err.to_string().contains("VARIANT_DUPLICATE_KEY"));
    }

    #[test]
    fn indexed_metadata_validation_matches_encoded_for_corrupt_values() {
        let original = GenericVariant::parse_json(
            r#"{"a":[{"nested":1},null,"text"],"cold":{"x":true},"热":3,"😀":4}"#,
        )
        .unwrap();
        let metadata = RebuildMetadata::parse(original.metadata()).unwrap();
        let check = |value: &[u8]| {
            let mut encoded = VariantMetadataValidation::new(original.metadata(), false);
            let mut indexed = VariantMetadataValidation::from_rebuild_metadata(&metadata);
            let raw = VariantRef::new_with_cached_metadata(value, 0, &mut encoded)
                .map(|v| v.value.len())
                .map_err(|e| e.to_string());
            let cached = VariantRef::new_with_cached_metadata(value, 0, &mut indexed)
                .map(|v| v.value.len())
                .map_err(|e| e.to_string());
            assert_eq!(raw, cached);
        };
        check(original.value());
        // Exercise truncated headers, invalid IDs, child offsets and value tags
        // through both validators, including nested objects inside arrays.
        for length in 0..original.value().len() {
            check(&original.value()[..length]);
        }
        for index in 0..original.value().len() {
            for replacement in [0, 0x7f, 0xff] {
                let mut value = original.value().to_vec();
                value[index] = replacement;
                check(&value);
            }
        }
        let mut trailing = original.value().to_vec();
        trailing.push(0);
        check(&trailing);
        assert!(validate_value_with_keys(
            original.value(),
            MetadataKeys::Indexed(&metadata.bytes, &metadata.key_offsets),
            0,
            MAX_NESTING_DEPTH + 1
        )
        .is_err());
    }

    #[test]
    fn indexed_metadata_keys_follow_dictionary_identity_and_validate_utf8() {
        let first = GenericVariant::parse_json(r#"{"a":1,"z":2}"#).unwrap();
        let second = GenericVariant::parse_json(r#"{"b":1,"y":2}"#).unwrap();
        assert_eq!(first.metadata().len(), second.metadata().len());
        let mut cache = RebuildMetadataCache::default();
        let a = cache.get_or_parse(first.metadata()).unwrap();
        let b = cache.get_or_parse(second.metadata()).unwrap();
        assert_eq!(
            MetadataKeys::Indexed(&a.bytes, &a.key_offsets)
                .get(0)
                .unwrap(),
            "a"
        );
        assert_eq!(
            MetadataKeys::Indexed(&b.bytes, &b.key_offsets)
                .get(0)
                .unwrap(),
            "b"
        );
        assert!(MetadataKeys::Indexed(&a.bytes, &a.key_offsets)
            .get(a.key_ids.len())
            .is_err());
        assert!(Arc::ptr_eq(
            &a,
            &cache.get_or_parse(first.metadata()).unwrap()
        ));
        let mut malformed = first.metadata().to_vec();
        *malformed.last_mut().unwrap() = 0xff;
        assert!(cache.get_or_parse(&malformed).is_err());
        assert!(cache.bytes <= MAX_REBUILD_METADATA_BYTES);
        assert!(
            a.estimated_bytes >= a.bytes.len() + a.key_offsets.len() * std::mem::size_of::<u32>()
        );
    }

    #[test]
    fn rebuild_metadata_cache_keeps_rotating_wide_dictionaries() {
        const DICTIONARY_COUNT: usize = 8;
        const KEY_COUNT: usize = 9_501;
        let mut cache = RebuildMetadataCache::default();
        let mut dictionaries = Vec::with_capacity(DICTIONARY_COUNT);
        let mut cached = Vec::with_capacity(DICTIONARY_COUNT);

        for dictionary in 0..DICTIONARY_COUNT {
            let keys = (0..KEY_COUNT)
                .map(|id| format!("wide_dict_{dictionary:02}_key_{id:05}"))
                .collect::<Vec<_>>();
            let string_size = keys.iter().map(String::len).sum::<usize>();
            let offset_size = 3;
            let offset_start = 1 + offset_size;
            let string_start = offset_start + (KEY_COUNT + 1) * offset_size;
            let mut metadata = vec![0; string_start + string_size];
            metadata[0] = VERSION | (((offset_size - 1) as u8) << 6);
            write_le_at(&mut metadata, 1, KEY_COUNT, offset_size);
            let mut offset = 0;
            for (id, key) in keys.iter().enumerate() {
                write_le_at(
                    &mut metadata,
                    offset_start + id * offset_size,
                    offset,
                    offset_size,
                );
                metadata[string_start + offset..string_start + offset + key.len()]
                    .copy_from_slice(key.as_bytes());
                offset += key.len();
            }
            write_le_at(
                &mut metadata,
                offset_start + KEY_COUNT * offset_size,
                offset,
                offset_size,
            );
            cached.push(cache.get_or_parse(&metadata).unwrap());
            dictionaries.push(metadata);
        }

        assert_eq!(cache.entries.len(), DICTIONARY_COUNT);
        assert!(cache.bytes <= MAX_REBUILD_METADATA_BYTES);
        for (dictionary, (metadata, original)) in dictionaries.iter().zip(&cached).enumerate() {
            let entry = cache.get_or_parse(metadata).unwrap();
            assert!(Arc::ptr_eq(&entry, original));
            assert_eq!(
                MetadataKeys::Indexed(&entry.bytes, &entry.key_offsets)
                    .get(1_500)
                    .unwrap(),
                format!("wide_dict_{dictionary:02}_key_01500")
            );
        }
    }

    #[test]
    fn validate_payload_rejects_malformed_root_value() {
        let metadata = empty_metadata();
        assert!(validate_payload(&[], &metadata).is_err());

        let truncated_short_string = [short_str_header(3), b'a'];
        assert!(validate_payload(&truncated_short_string, &metadata).is_err());
    }

    #[test]
    fn validate_payload_rejects_bad_object_metadata_ids() {
        let variant = GenericVariant::parse_json(r#"{"a":1}"#).unwrap();
        let mut value = variant.value().to_vec();
        let layout = object_layout(&value, 0).unwrap();
        write_le_at(&mut value, layout.id_start, 1, layout.id_size);

        assert!(validate_payload(&value, variant.metadata()).is_err());
    }

    #[test]
    fn validate_payload_rejects_bad_object_offsets() {
        let variant = GenericVariant::parse_json(r#"{"a":1}"#).unwrap();
        let mut value = variant.value().to_vec();
        let layout = object_layout(&value, 0).unwrap();
        let data_size = value.len() - layout.data_start;
        write_le_at(
            &mut value,
            layout.offset_start + layout.size * layout.offset_size,
            data_size + 1,
            layout.offset_size,
        );

        assert!(validate_payload(&value, variant.metadata()).is_err());
    }

    #[test]
    fn json_number_encoding_keeps_decimal_and_double_distinct() {
        let decimal = GenericVariant::parse_json(r#"{"d":123.4500}"#).unwrap();
        let d = decimal.get_path("$.d").unwrap().unwrap();
        assert_eq!(d.kind().unwrap(), VariantKind::Decimal);
        assert_eq!(d.to_json().unwrap(), "123.45");

        let double = GenericVariant::parse_json(r#"{"d":1.23e10}"#).unwrap();
        assert_eq!(
            double.get_path("$.d").unwrap().unwrap().kind().unwrap(),
            VariantKind::Double
        );
    }

    #[test]
    fn cast_variant_to_i64_truncates_decimals_and_floats() {
        // Pushdown-extraction counterpart of the variant_get UDF int cast: Spark/Java
        // truncate a JSON number toward zero (RoundingMode.DOWN) when casting to an
        // integer. This path previously returned None (NULL / "cannot cast") for any
        // decimal with a fractional part and every float.
        let pos = GenericVariant::parse_json(r#"{"a":19.99}"#).unwrap();
        assert_eq!(
            cast_variant_to_i64(pos.get_path("$.a").unwrap().unwrap()),
            Some(19),
            "19.99 truncates to 19"
        );
        let neg = GenericVariant::parse_json(r#"{"a":-3.9}"#).unwrap();
        assert_eq!(
            cast_variant_to_i64(neg.get_path("$.a").unwrap().unwrap()),
            Some(-3),
            "-3.9 truncates toward zero to -3, not -4"
        );
        let dbl = GenericVariant::parse_json(r#"{"a":2.5e0}"#).unwrap();
        assert_eq!(
            cast_variant_to_i64(dbl.get_path("$.a").unwrap().unwrap()),
            Some(2),
            "2.5 truncates to 2"
        );
    }

    #[test]
    fn float32_projection_casts_supported_sources_without_reinterpreting_temporal_values() {
        let variant = GenericVariant::parse_json(
            r#"{"boolean":true,"integer":27,"decimal":1.25,"string":"3.5","invalid":"bad"}"#,
        )
        .unwrap();
        for (path, expected) in [
            ("$.boolean", Some(1.0)),
            ("$.integer", Some(27.0)),
            ("$.decimal", Some(1.25)),
            ("$.string", Some(3.5)),
            ("$.invalid", None),
        ] {
            assert_eq!(
                cast_variant_to_f32(variant.get_path(path).unwrap().unwrap()),
                expected
            );
        }

        let mut date = VariantBuilder::new();
        date.append_date(20_000);
        assert_eq!(
            cast_variant_to_f32(date.result().unwrap().as_ref().unwrap()),
            None
        );

        let mut timestamp = VariantBuilder::new();
        timestamp.append_timestamp(1_700_000_000_123_456);
        assert_eq!(
            cast_variant_to_f32(timestamp.result().unwrap().as_ref().unwrap()),
            None
        );
    }

    #[test]
    fn float32_projection_uses_java_string_whitespace_rules() {
        let variant = GenericVariant::parse_json(
            r#"{"ascii":" \t1.5\n ","control":"\u00001.5\u001f","nbsp":"\u00a01.5\u00a0"}"#,
        )
        .unwrap();
        let float_type = DataType::Float(crate::spec::FloatType::new());

        for path in ["$.ascii", "$.control"] {
            let value = variant.get_path(path).unwrap().unwrap();
            assert_eq!(
                cast_variant_to_shredded_value(value, &float_type, true).unwrap(),
                Some(ShreddedValue::Float32(1.5))
            );
        }

        let nbsp = variant.get_path("$.nbsp").unwrap().unwrap();
        assert_eq!(
            cast_variant_to_shredded_value(nbsp, &float_type, false).unwrap(),
            None
        );
        assert!(matches!(
            cast_variant_to_shredded_value(nbsp, &float_type, true),
            Err(Error::DataInvalid { .. })
        ));
    }
}
