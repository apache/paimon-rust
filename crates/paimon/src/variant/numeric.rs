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

use super::*;

pub(crate) struct VariantObjectProjection {
    fields: HashMap<usize, ProjectedField>,
    output_width: usize,
    last_layout: Option<ObjectLayoutProjection>,
    // Offsets of non-monotonic objects in ascending order and each offset's rank; reused while valid.
    order: Vec<usize>,
    rank: Vec<usize>,
}

struct ObjectLayoutProjection {
    field_count: usize,
    id_size: usize,
    ids: Vec<u8>,
    selected: Vec<(usize, usize)>,
}

struct ProjectedField {
    name: String,
    outputs: Vec<usize>,
}

#[derive(Clone, Copy)]
enum Float32ProjectionMode<'a> {
    Numeric,
    Cast { fail_on_error: &'a [bool] },
}

impl VariantObjectProjection {
    pub(crate) fn new(metadata: &[u8], fields: &[String]) -> Result<Self> {
        validate_metadata(metadata)?;
        let mut requested = HashMap::<&str, Vec<usize>>::new();
        for (index, field) in fields.iter().enumerate() {
            requested.entry(field).or_default().push(index);
        }

        let offset_size = metadata_offset_size(metadata)?;
        let dict_size = read_unsigned(metadata, 1, offset_size)?;
        let mut projected = HashMap::with_capacity(fields.len());
        for id in 0..dict_size {
            let name = get_metadata_key_ref(metadata, id)?;
            if let Some(outputs) = requested.get(name) {
                projected.insert(
                    id,
                    ProjectedField {
                        name: name.to_string(),
                        outputs: outputs.clone(),
                    },
                );
            }
        }
        Ok(Self {
            fields: projected,
            output_width: fields.len(),
            last_layout: None,
            order: Vec::new(),
            rank: Vec::new(),
        })
    }

    pub(crate) fn extract_float32(
        &mut self,
        value: &[u8],
        metadata: &[u8],
        offsets: &mut Vec<usize>,
        output: &mut [Option<f32>],
    ) -> Result<()> {
        if output.len() != self.output_width {
            return data_invalid("Invalid Variant numeric output width");
        }
        self.extract_float32_impl(
            value,
            metadata,
            offsets,
            output,
            Float32ProjectionMode::Numeric,
        )
    }

    pub(crate) fn extract_float32_cast(
        &mut self,
        value: &[u8],
        metadata: &[u8],
        fail_on_error: &[bool],
        offsets: &mut Vec<usize>,
        output: &mut [Option<f32>],
    ) -> Result<()> {
        if output.len() != self.output_width || fail_on_error.len() != self.output_width {
            return data_invalid("Invalid Variant float32 projection width");
        }
        self.extract_float32_impl(
            value,
            metadata,
            offsets,
            output,
            Float32ProjectionMode::Cast { fail_on_error },
        )
    }

    fn extract_float32_impl(
        &mut self,
        value: &[u8],
        metadata: &[u8],
        offsets: &mut Vec<usize>,
        output: &mut [Option<f32>],
        mode: Float32ProjectionMode<'_>,
    ) -> Result<()> {
        output.fill(None);
        if value.len() > SIZE_LIMIT || metadata.len() > SIZE_LIMIT {
            return data_invalid("Variant value or metadata exceeds constructor size limit");
        }
        if value_kind(value, 0)? != VariantKind::Object {
            validate_payload(value, metadata)?;
            return Ok(());
        }

        self.visit(value, metadata, offsets, |projected, child| {
            let numeric = match mode {
                Float32ProjectionMode::Numeric => numeric_to_float32(child, &projected.name)?,
                Float32ProjectionMode::Cast { fail_on_error } => {
                    if child.is_null()? {
                        return Ok(());
                    }
                    let numeric = cast_variant_to_f32(child);
                    if numeric.is_none()
                        && projected
                            .outputs
                            .iter()
                            .any(|output_index| fail_on_error[*output_index])
                    {
                        return data_invalid(format!(
                            "Cannot cast Variant value to {:?}",
                            DataType::Float(FloatType::new())
                        ));
                    }
                    numeric
                }
            };
            for output_index in &projected.outputs {
                output[*output_index] = numeric;
            }

            Ok(())
        })
    }

    fn visit<'a>(
        &mut self,
        value: &'a [u8],
        metadata: &'a [u8],
        offsets: &mut Vec<usize>,
        mut visit: impl FnMut(&ProjectedField, VariantRef<'a>) -> Result<()>,
    ) -> Result<()> {
        let layout = object_layout(value, 0)?;
        offsets.clear();
        offsets.reserve(layout.size + 1);
        // object_layout has validated the complete offset table.
        let bytes = &value[layout.offset_start..layout.data_start];
        match layout.offset_size {
            1 => offsets.extend(bytes.iter().map(|byte| *byte as usize)),
            2 => offsets.extend(
                bytes
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|b| u16::from_le_bytes([b[0], b[1]]) as usize),
            ),
            3 => offsets.extend(
                bytes
                    .as_chunks::<3>()
                    .0
                    .iter()
                    .map(|b| u32::from_le_bytes([b[0], b[1], b[2], 0]) as usize),
            ),
            4 => offsets.extend(
                bytes
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize),
            ),
            _ => unreachable!("object_layout only accepts offset widths 1 through 4"),
        }
        let data_size = offsets[layout.size];
        if layout.data_start.checked_add(data_size) != Some(value.len()) {
            return data_invalid("Malformed Variant root size");
        }

        let monotonic =
            offsets.first() == Some(&0) && offsets.windows(2).all(|pair| pair[0] < pair[1]);
        if !monotonic && !self.order_fits(offsets, data_size) {
            self.order.clear();
            self.order.extend(0..offsets.len());
            self.order.sort_unstable_by_key(|index| offsets[*index]);
            if !self.order_fits(offsets, data_size) {
                // A rejected order cannot be reused with the preceding row's ranks.
                self.order.clear();
                return data_invalid("Malformed Variant object offsets");
            }
            self.rank.clear();
            self.rank.resize(offsets.len(), 0);
            for (position, index) in self.order.iter().enumerate() {
                self.rank[*index] = position;
            }
        }

        self.prepare_layout(value, metadata, &layout)?;
        let selected = &self.last_layout.as_ref().unwrap().selected;
        for (index, id) in selected {
            let projected = self.fields.get(id).unwrap();
            let start = offsets[*index];
            let end = if monotonic {
                offsets[*index + 1]
            } else {
                let next = self.rank[*index] + 1;
                offsets[*self.order.get(next).ok_or_else(|| Error::DataInvalid {
                    message: "Malformed Variant object offsets".to_string(),
                    source: None,
                })?]
            };
            let child_pos =
                layout
                    .data_start
                    .checked_add(start)
                    .ok_or_else(|| Error::DataInvalid {
                        message: "Malformed Variant object offsets".to_string(),
                        source: None,
                    })?;
            let child_size = validate_value(value, metadata, child_pos, 1)?;
            if child_size != end - start {
                return data_invalid("Malformed Variant child size");
            }
            let child = VariantRef::new_at(value, metadata, child_pos)?;
            visit(projected, child)?;
        }
        Ok(())
    }

    /// True if the cached order lists `offsets` strictly ascending from 0 to `data_size`.
    fn order_fits(&self, offsets: &[usize], data_size: usize) -> bool {
        self.order.len() == offsets.len()
            && self.order.first().map(|index| offsets[*index]) == Some(0)
            && self.order.last().map(|index| offsets[*index]) == Some(data_size)
            && self
                .order
                .windows(2)
                .all(|pair| offsets[pair[0]] < offsets[pair[1]])
    }

    fn prepare_layout(
        &mut self,
        value: &[u8],
        metadata: &[u8],
        layout: &ObjectLayout,
    ) -> Result<()> {
        let ids = &value[layout.id_start..layout.offset_start];
        if self.last_layout.as_ref().is_some_and(|cached| {
            cached.field_count == layout.size
                && cached.id_size == layout.id_size
                && cached.ids == ids
        }) {
            return Ok(());
        }

        let mut previous_key = None;
        let mut selected = Vec::with_capacity(self.fields.len());
        for index in 0..layout.size {
            let id = read_unsigned(
                value,
                layout.id_start + layout.id_size * index,
                layout.id_size,
            )?;
            let key = get_metadata_key_ref(metadata, id)?;
            if previous_key
                .is_some_and(|previous| java_string_cmp(previous, key) != std::cmp::Ordering::Less)
            {
                return data_invalid("Malformed Variant object key order");
            }
            previous_key = Some(key);
            if self.fields.contains_key(&id) {
                selected.push((index, id));
            }
        }
        self.last_layout = Some(ObjectLayoutProjection {
            field_count: layout.size,
            id_size: layout.id_size,
            ids: ids.to_vec(),
            selected,
        });
        Ok(())
    }
}

/// Reuse one dictionary projection, object layout and scratch space per input chunk.
/// Returned fields borrow the chunk. Missing fields remain distinct from Variant nulls.
#[cfg(feature = "internal-api")]
pub struct VariantProjection<'a> {
    fields: &'a [String],
    last: Option<(&'a [u8], VariantObjectProjection)>,
    offsets: Vec<usize>,
    output: Vec<Option<VariantRef<'a>>>,
}

#[cfg(feature = "internal-api")]
impl<'a> VariantProjection<'a> {
    pub fn new(fields: &'a [String]) -> Self {
        Self {
            fields,
            last: None,
            offsets: Vec::new(),
            output: vec![None; fields.len()],
        }
    }

    /// Project literal top-level keys without decoding unselected siblings.
    pub fn project(
        &mut self,
        value: &'a [u8],
        metadata: &'a [u8],
    ) -> Result<Option<&[Option<VariantRef<'a>>]>> {
        if value.len() > SIZE_LIMIT || metadata.len() > SIZE_LIMIT {
            return data_invalid("Variant value or metadata exceeds constructor size limit");
        }
        if value_kind(value, 0)? != VariantKind::Object {
            validate_payload(value, metadata)?;
            return Ok(None);
        }
        if self
            .last
            .as_ref()
            .is_none_or(|(previous, _)| *previous != metadata)
        {
            self.last = Some((
                metadata,
                VariantObjectProjection::new(metadata, self.fields)?,
            ));
        }
        let (_, selection) = self.last.as_mut().unwrap();
        self.output.fill(None);
        selection.visit(value, metadata, &mut self.offsets, |projected, child| {
            for &index in &projected.outputs {
                self.output[index] = Some(child);
            }
            Ok(())
        })?;
        Ok(Some(&self.output))
    }
}

fn numeric_to_float32(value: VariantRef<'_>, field: &str) -> Result<Option<f32>> {
    Ok(match value.kind()? {
        VariantKind::Null => None,
        VariantKind::Long => Some(value.get_long()? as f32),
        VariantKind::Float => Some(value.get_float()?),
        VariantKind::Double => Some(value.get_double()? as f32),
        VariantKind::Decimal => {
            let decimal = value.get_decimal()?;
            Some((decimal.unscaled as f64 / 10f64.powi(decimal.scale as i32)) as f32)
        }
        kind => {
            return Err(Error::Unsupported {
                message: format!("Variant field '{field}' has non-numeric type {kind:?}"),
            });
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projects_all_offset_widths_and_rejects_corruption() {
        for json in [r#"{}"#, r#"{"a":1,"b":2}"#] {
            let variant = GenericVariant::parse_json(json).unwrap();
            let original = variant.value();
            let layout = object_layout(original, 0).unwrap();
            let expected_offsets: Vec<_> = (0..=layout.size)
                .map(|i| {
                    read_unsigned(
                        original,
                        layout.offset_start + i * layout.offset_size,
                        layout.offset_size,
                    )
                    .unwrap()
                })
                .collect();
            for width in 1..=4 {
                let mut value = original[..layout.offset_start].to_vec();
                value[0] =
                    (value[0] & !(3 << BASIC_TYPE_BITS)) | ((width as u8 - 1) << BASIC_TYPE_BITS);
                for offset in &expected_offsets {
                    value.extend_from_slice(&(*offset as u32).to_le_bytes()[..width]);
                }
                let data_start = value.len();
                value.extend_from_slice(&original[layout.data_start..]);
                validate_payload(&value, variant.metadata()).unwrap();
                let fields = vec!["a".to_string(), "b".to_string(), "missing".to_string()];
                let mut projection =
                    VariantObjectProjection::new(variant.metadata(), &fields).unwrap();
                let mut offsets = Vec::new();
                let mut output = vec![None; fields.len()];
                let expected = if layout.size == 0 {
                    vec![None; 3]
                } else {
                    vec![Some(1.0), Some(2.0), None]
                };
                for _ in 0..2 {
                    projection
                        .extract_float32(&value, variant.metadata(), &mut offsets, &mut output)
                        .unwrap();
                    assert_eq!(offsets, expected_offsets);
                    assert_eq!(output, expected);
                    projection
                        .extract_float32_cast(
                            &value,
                            variant.metadata(),
                            &[true; 3],
                            &mut offsets,
                            &mut output,
                        )
                        .unwrap();
                    assert_eq!(output, expected);
                }
                for end in layout.offset_start..data_start {
                    assert!(projection
                        .extract_float32(
                            &value[..end],
                            variant.metadata(),
                            &mut offsets,
                            &mut output
                        )
                        .is_err());
                }
                let mut trailing = value.clone();
                trailing.push(0);
                assert!(projection
                    .extract_float32(&trailing, variant.metadata(), &mut offsets, &mut output)
                    .is_err());
                let mut oversized = value.clone();
                let sentinel = 0x8765_4321_u32 >> ((4 - width) * 8);
                write_le_at(
                    &mut oversized,
                    layout.offset_start + layout.size * width,
                    sentinel as usize,
                    width,
                );
                assert!(projection
                    .extract_float32(&oversized, variant.metadata(), &mut offsets, &mut output)
                    .is_err());
                assert_eq!(offsets[layout.size], sentinel as usize);
                if layout.size > 0 {
                    assert!(projection
                        .extract_float32(
                            &value[..value.len() - 1],
                            variant.metadata(),
                            &mut offsets,
                            &mut output
                        )
                        .is_err());
                    write_le_at(&mut value, layout.offset_start, expected_offsets[1], width);
                    write_le_at(&mut value, layout.offset_start + width, 0, width);
                    for _ in 0..2 {
                        projection
                            .extract_float32(&value, variant.metadata(), &mut offsets, &mut output)
                            .unwrap();
                        assert_eq!(output, vec![Some(2.0), Some(1.0), None]);
                    }
                    write_le_at(&mut value, layout.offset_start, 0, width);
                    write_le_at(&mut value, layout.offset_start + width, 0, width);
                    assert!(projection
                        .extract_float32(&value, variant.metadata(), &mut offsets, &mut output)
                        .is_err());
                }
            }
        }
    }

    #[cfg(feature = "internal-api")]
    #[test]
    fn projection_checks_size_before_decoding_an_object() {
        let mut large = vec![0; SIZE_LIMIT + 1];
        large[0] = 2;
        let variant = GenericVariant::parse_json("{}").unwrap();
        for (value, metadata) in [
            (large.as_slice(), variant.metadata()),
            (variant.value(), large.as_slice()),
        ] {
            let mut projection = VariantProjection::new(&[]);
            assert!(
                matches!(projection.project(value, metadata), Err(Error::DataInvalid { message, .. })
                if message.contains("size limit"))
            );
        }
    }

    #[test]
    fn handles_non_monotonic_object_offsets() {
        let variant = GenericVariant::parse_json(r#"{"a":1,"b":2}"#).unwrap();
        let mut value = variant.value().to_vec();
        let layout = object_layout(&value, 0).unwrap();
        let first = read_unsigned(&value, layout.offset_start, layout.offset_size).unwrap();
        let second = read_unsigned(
            &value,
            layout.offset_start + layout.offset_size,
            layout.offset_size,
        )
        .unwrap();
        write_le_at(&mut value, layout.offset_start, second, layout.offset_size);
        write_le_at(
            &mut value,
            layout.offset_start + layout.offset_size,
            first,
            layout.offset_size,
        );
        validate_payload(&value, variant.metadata()).unwrap();

        let fields = vec!["a".to_string(), "b".to_string(), "a".to_string()];
        let mut projection = VariantObjectProjection::new(variant.metadata(), &fields).unwrap();
        let mut offsets = Vec::new();
        let mut output = vec![None; fields.len()];
        // The invalid and valid rows sort their offsets in exactly the same order.
        let mut malformed = value.clone();
        write_le_at(
            &mut malformed,
            layout.offset_start + layout.offset_size,
            1,
            layout.offset_size,
        );
        assert!(projection
            .extract_float32(&malformed, variant.metadata(), &mut offsets, &mut output)
            .is_err());
        projection
            .extract_float32(&value, variant.metadata(), &mut offsets, &mut output)
            .unwrap();
        assert_eq!(output, vec![Some(2.0), Some(1.0), Some(2.0)]);
    }

    #[test]
    fn cached_offset_order_still_rejects_malformed_rows() {
        let variant = GenericVariant::parse_json(r#"{"a":1,"b":2}"#).unwrap();
        let mut value = variant.value().to_vec();
        let layout = object_layout(&value, 0).unwrap();
        let first = read_unsigned(&value, layout.offset_start, layout.offset_size).unwrap();
        let second = read_unsigned(
            &value,
            layout.offset_start + layout.offset_size,
            layout.offset_size,
        )
        .unwrap();
        write_le_at(&mut value, layout.offset_start, second, layout.offset_size);
        write_le_at(
            &mut value,
            layout.offset_start + layout.offset_size,
            first,
            layout.offset_size,
        );
        let fields = vec!["a".to_string(), "b".to_string()];
        let mut projection = VariantObjectProjection::new(variant.metadata(), &fields).unwrap();
        let mut offsets = Vec::new();
        let mut output = vec![None; fields.len()];
        for _ in 0..2 {
            projection
                .extract_float32(&value, variant.metadata(), &mut offsets, &mut output)
                .unwrap();
            assert_eq!(output, vec![Some(2.0), Some(1.0)]);
        }
        let mut duplicate = value.clone();
        write_le_at(&mut duplicate, layout.offset_start, 0, layout.offset_size);
        write_le_at(
            &mut duplicate,
            layout.offset_start + layout.offset_size,
            0,
            layout.offset_size,
        );
        assert!(projection
            .extract_float32(&duplicate, variant.metadata(), &mut offsets, &mut output)
            .is_err());
    }
}
