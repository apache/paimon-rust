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

//! Typed Arrow edits of Java Variant payloads. Reuse the source dictionary and
//! copy untouched subtrees verbatim, rebuilding only ancestors of edited paths.
use super::{
    data_invalid, parse_path, FieldEntry, PathSegment, RebuildMetadataCache, VariantBuilder,
    VariantDecimal, VariantKind, VariantRef,
};
use crate::{Error, Result};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    LargeStringArray, StringArray, StructArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use std::borrow::Cow;
use std::sync::Arc;

#[derive(Default)]
struct Edits {
    skip: bool,
    value: Option<usize>,
    children: Vec<(PathSegment, Edits)>,
}

impl Edits {
    fn insert(&mut self, path: &str, idx: usize) -> Result<()> {
        let segments = parse_path(path)?;
        if segments.len() > super::MAX_NESTING_DEPTH {
            return data_invalid("VARIANT update path exceeds maximum nesting depth");
        }
        let mut node = self;
        for segment in segments {
            if node.value.is_some() {
                return data_invalid("VARIANT paths must not overlap");
            }
            let i = match node.children.iter().position(|p| p.0 == segment) {
                Some(i) => i,
                None => {
                    node.children.push((segment, Self::default()));
                    node.children.len() - 1
                }
            };
            node = &mut node.children[i].1;
        }
        if node.value.replace(idx).is_some() || !node.children.is_empty() {
            return data_invalid("VARIANT paths must not overlap");
        }
        Ok(())
    }

    // Resolve replacement paths before allocating a builder. A missing path must
    // not reorder an object whose physical values are not in field-name order.
    fn select(
        &mut self,
        value: Option<VariantRef<'_>>,
        strict: bool,
        updates: &[(String, ArrayRef)],
    ) -> Result<bool> {
        if let Some(i) = self.value {
            if strict && value.is_none() {
                return data_invalid(format!("VARIANT path does not exist: {}", updates[i].0));
            }
            self.skip = value.is_none();
        } else {
            self.skip = true;
            for (segment, child) in &mut self.children {
                let next = match value {
                    Some(parent) => parent.get_path_segments(std::slice::from_ref(segment))?,
                    None => None,
                };
                self.skip &= !child.select(next, strict, updates)?;
            }
        }
        Ok(!self.skip)
    }

    fn write(
        &self,
        out: &mut VariantBuilder,
        value: VariantRef<'_>,
        args: &[(String, ArrayRef)],
        row: usize,
        insert: bool,
    ) -> Result<()> {
        if let Some(i) = self.value {
            return append(out, &args[i].1, row, Some(value));
        }
        let start = out.write_pos();
        match value.kind()? {
            VariantKind::Object => {
                let mut fields = Vec::new();
                for f in value.object_fields_borrowed()? {
                    fields.push(FieldEntry {
                        key: f.key,
                        id: f.id,
                        offset: out.write_pos() - start,
                    });
                    let child = self.children.iter().find(|(s, child)| {
                        !child.skip && matches!(s, PathSegment::Key(k) if k==f.key)
                    });
                    if let Some((_, child)) = child {
                        child.write(out, f.value, args, row, insert)?;
                    } else {
                        out.value.extend_from_slice(f.value.value_slice()?);
                    }
                }
                if insert {
                    for (segment, child) in &self.children {
                        let PathSegment::Key(key) = segment else {
                            return data_invalid("Missing VARIANT array parent");
                        };
                        if fields.iter().any(|f| f.key == key) {
                            continue;
                        }
                        let Some(i) = child.value else {
                            return data_invalid("VARIANT parent path does not exist");
                        };
                        fields.push(FieldEntry {
                            key: key.as_str(),
                            id: out.source_key_id(key),
                            offset: out.write_pos() - start,
                        });
                        append(out, &args[i].1, row, None)?;
                    }
                }
                out.finish_object(start, fields)
            }
            VariantKind::Array => {
                let elements = value.array_elements()?;
                if insert
                    && self
                        .children
                        .iter()
                        .any(|(s, _)| !matches!(s,PathSegment::Index(i) if *i<elements.len()))
                {
                    return data_invalid("VARIANT array insertion is not supported");
                }
                let mut offsets = Vec::with_capacity(elements.len());
                for (i, element) in elements.into_iter().enumerate() {
                    offsets.push(out.write_pos() - start);
                    if let Some((_, child)) = self
                        .children
                        .iter()
                        .find(|(s, child)| !child.skip && *s == PathSegment::Index(i))
                    {
                        child.write(out, element, args, row, insert)?;
                    } else {
                        out.value.extend_from_slice(element.value_slice()?);
                    }
                }
                out.finish_array(start, offsets)
            }
            _ if insert => data_invalid("VARIANT parent is not an object"),
            _ => {
                out.value.extend_from_slice(value.value_slice()?);
                Ok(())
            }
        }
    }
}

fn invalid_type(message: String) -> Error {
    Error::DataTypeInvalid { message }
}

fn kind(ty: &DataType) -> Result<VariantKind> {
    use VariantKind as K;
    Ok(match ty {
        DataType::Null => K::Null,
        DataType::Boolean => K::Boolean,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => K::Long,
        DataType::Float32 => K::Float,
        DataType::Float64 => K::Double,
        DataType::Utf8 | DataType::LargeUtf8 => K::String,
        DataType::Binary | DataType::LargeBinary => K::Binary,
        DataType::Date32 => K::Date,
        DataType::Timestamp(TimeUnit::Microsecond, None) => K::TimestampNtz,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => K::Timestamp,
        DataType::Decimal128(_, scale) if *scale >= 0 => K::Decimal,
        DataType::Decimal128(..) => {
            return data_invalid("VARIANT decimal scale must be non-negative")
        }
        _ => {
            return Err(invalid_type(format!(
                "Unsupported exact VARIANT replacement type: {ty}"
            )))
        }
    })
}

fn append(
    out: &mut VariantBuilder,
    array: &ArrayRef,
    row: usize,
    old: Option<VariantRef<'_>>,
) -> Result<()> {
    let ty = array.data_type();
    if let Some(old) = old {
        let target = kind(ty)?;
        if !old.is_null()?
            && target != VariantKind::Null
            && (old.kind()? != target
                || matches!(ty,DataType::Decimal128(_,scale) if old.get_decimal()?.scale!=*scale))
        {
            return Err(invalid_type(format!(
                "VARIANT path type does not match {ty}"
            )));
        }
    }
    let row = if array.len() == 1 { 0 } else { row };
    if array.is_null(row) {
        out.append_null();
        return Ok(());
    }
    macro_rules! get {
        ($t:ty) => {
            array
                .as_any()
                .downcast_ref::<$t>()
                .ok_or_else(|| invalid_type(format!("Invalid {ty} array")))?
                .value(row)
        };
    }
    match ty {
        DataType::Null => out.append_null(),
        DataType::Boolean => out.append_bool(get!(BooleanArray)),
        DataType::Int8 => out.append_long(get!(Int8Array).into()),
        DataType::Int16 => out.append_long(get!(Int16Array).into()),
        DataType::Int32 => out.append_long(get!(Int32Array).into()),
        DataType::Int64 => out.append_long(get!(Int64Array)),
        DataType::Float32 => out.append_float(get!(Float32Array)),
        DataType::Float64 => out.append_double(get!(Float64Array)),
        DataType::Utf8 => out.append_string(get!(StringArray)),
        DataType::LargeUtf8 => out.append_string(get!(LargeStringArray)),
        DataType::Binary => out.append_binary(get!(BinaryArray)),
        DataType::LargeBinary => out.append_binary(get!(LargeBinaryArray)),
        DataType::Date32 => out.append_date(get!(Date32Array)),
        DataType::Timestamp(_, None) => out.append_timestamp_ntz(get!(TimestampMicrosecondArray)),
        DataType::Timestamp(_, Some(_)) => out.append_timestamp(get!(TimestampMicrosecondArray)),
        DataType::Decimal128(p, s) => out.append_decimal(VariantDecimal {
            unscaled: get!(Decimal128Array),
            precision: *p,
            scale: *s,
        }),
        _ => {
            return Err(invalid_type(format!(
                "Unsupported VARIANT replacement type: {ty}"
            )))
        }
    }
    Ok(())
}

/// Update existing exact paths, or insert a missing final object key.
pub fn variant_set(column: &StructArray, updates: &[(String, ArrayRef)]) -> Result<StructArray> {
    update(column, updates, EditMode::Set)
}

/// Replace existing exact paths, optionally rejecting missing paths.
pub fn variant_replace(
    column: &StructArray,
    updates: &[(String, ArrayRef)],
    strict: bool,
) -> Result<StructArray> {
    update(column, updates, EditMode::Replace { strict })
}

enum EditMode {
    Set,
    Replace { strict: bool },
}

fn update(
    column: &StructArray,
    updates: &[(String, ArrayRef)],
    mode: EditMode,
) -> Result<StructArray> {
    let mut edits = Edits::default();
    for (i, (path, v)) in updates.iter().enumerate() {
        kind(v.data_type())?;
        if v.len() != 1 && v.len() != column.len() {
            return data_invalid("VARIANT replacement length must match the input column");
        }
        edits.insert(path, i)?;
    }
    if updates.is_empty() {
        return Ok(column.clone());
    }
    if column.num_columns() != 2
        || column.fields()[0].name() != "value"
        || column.fields()[1].name() != "metadata"
    {
        return data_invalid("Expected Variant struct fields value and metadata");
    }
    let mut cache = RebuildMetadataCache::default();
    let mut rows = Vec::with_capacity(column.len());
    let mut changed = [false, false];
    let mut lengths = [0usize; 2];
    for row in 0..column.len() {
        if column.is_null(row) {
            rows.push(None);
            continue;
        }
        let value = binary(column.column(0), row)?;
        let metadata = binary(column.column(1), row)?;
        let root = VariantRef::new(value, metadata, 0)?;
        let apply = match mode {
            EditMode::Replace { strict } => edits.select(Some(root), strict, updates)?,
            EditMode::Set => true,
        };
        let parts = if apply {
            let mut out = VariantBuilder::with_source_metadata(cache.get_or_parse(metadata)?);
            edits.write(&mut out, root, updates, row, matches!(mode, EditMode::Set))?;
            let result = out.result()?;
            changed[0] |= result.value() != value;
            changed[1] |= result.metadata() != metadata;
            [Cow::Owned(result.value), Cow::Owned(result.metadata)]
        } else {
            [Cow::Borrowed(value), Cow::Borrowed(metadata)]
        };
        for (i, part) in parts.iter().enumerate() {
            if column.column(i).data_type() == &DataType::Binary {
                lengths[i] = binary_offset(lengths[i], part.len())?;
            }
        }
        rows.push(Some(parts));
    }
    let mut children = column.columns().to_vec();
    for (i, array) in children.iter_mut().enumerate() {
        if !changed[i] {
            continue;
        }
        let values = rows
            .iter()
            .map(|v| v.as_ref().map(|parts| parts[i].as_ref()));
        *array = if array.data_type() == &DataType::LargeBinary {
            Arc::new(LargeBinaryArray::from_iter(values))
        } else {
            Arc::new(BinaryArray::from_iter(values))
        };
    }
    StructArray::try_new(column.fields().clone(), children, column.nulls().cloned()).map_err(|e| {
        Error::DataInvalid {
            message: e.to_string(),
            source: None,
        }
    })
}

fn binary_offset(previous: usize, len: usize) -> Result<usize> {
    match previous.checked_add(len) {
        Some(end) if end <= i32::MAX as usize => Ok(end),
        _ => data_invalid("VARIANT binary offsets exceed int32"),
    }
}

fn binary(array: &ArrayRef, row: usize) -> Result<&[u8]> {
    if array.is_null(row) {
        return data_invalid("Null VARIANT child");
    }
    if let Some(a) = array.as_any().downcast_ref::<BinaryArray>() {
        Ok(a.value(row))
    } else if let Some(a) = array.as_any().downcast_ref::<LargeBinaryArray>() {
        Ok(a.value(row))
    } else {
        data_invalid("Variant child must be Binary or LargeBinary")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_offset_checks_each_append() {
        let max = i32::MAX as usize;
        assert_eq!(binary_offset(max - 1, 1).unwrap(), max);
        assert!(binary_offset(max, 1).is_err());
        assert!(binary_offset(1, usize::MAX).is_err());
    }

    #[test]
    fn oversized_paths_do_not_build_recursive_edits() {
        let mut edits = Edits::default();
        let path = format!("${}", ".a".repeat(super::super::MAX_NESTING_DEPTH + 1));
        assert!(edits.insert(&path, 0).is_err());
        assert!(edits.children.is_empty());
    }
}
