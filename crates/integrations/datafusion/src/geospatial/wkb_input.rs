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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use datafusion::common::{DataFusionError, Result};
use geo_traits::{CoordTrait, GeometryTrait, GeometryType, LineStringTrait, PolygonTrait};
use wkb::reader::{read_wkb, Wkb};
use wkb::writer::{write_geometry, WriteOptions};
use wkb::Endianness;

pub(super) const MAX_COLLECTION_DEPTH: usize = 128;
const LAST_SIMPLE_TYPE: u32 = 3;
const GEOMETRY_COLLECTION: u32 = 7;

#[derive(Clone, Copy)]
pub(super) enum WkbUse {
    FormatText,
    SpatialPredicate(&'static str),
}

#[derive(Clone, Copy)]
struct Header {
    endianness: Endianness,
    kind: u32,
    dimension: u32,
    has_srid: bool,
}

impl Header {
    fn read(bytes: &[u8], usage: WkbUse) -> Result<Self> {
        const EWKB_Z: u32 = 0x8000_0000;
        const EWKB_M: u32 = 0x4000_0000;
        const EWKB_SRID: u32 = 0x2000_0000;
        const EWKB_FLAGS: u32 = EWKB_Z | EWKB_M | EWKB_SRID;

        let Some((&order, data)) = bytes.split_first() else {
            return Err(invalid_wkb("missing geometry header"));
        };
        let endianness = Endianness::try_from(order).map_err(invalid_wkb)?;
        let type_code = read_u32(data, endianness)?;
        let has_srid = type_code & EWKB_SRID != 0;
        if let (true, WkbUse::SpatialPredicate(name)) = (has_srid, usage) {
            return Err(DataFusionError::Execution(format!(
                "{name} does not accept WKB with an embedded SRID"
            )));
        }
        let (kind, dimension) = if type_code & EWKB_FLAGS == 0 {
            (type_code % 1000, type_code / 1000)
        } else {
            (
                type_code & !EWKB_FLAGS,
                u32::from(type_code & EWKB_Z != 0) + 2 * u32::from(type_code & EWKB_M != 0),
            )
        };
        if !(1..=GEOMETRY_COLLECTION).contains(&kind) || dimension > 3 {
            return Err(invalid_wkb("unsupported geometry type"));
        }
        Ok(Self {
            endianness,
            kind,
            dimension,
            has_srid,
        })
    }
}

/// Validate the full type codes and normalize members that the WKB reader
/// expects to share their multi-geometry's byte order. Simple geometry
/// payloads are decoded and encoded by the WKB crate.
pub(super) fn read<'a>(
    bytes: &'a [u8],
    usage: WkbUse,
    normalized: &'a mut Vec<u8>,
) -> Result<Wkb<'a>> {
    normalized.clear();
    let header = Header::read(bytes, usage)?;
    if header.kind <= LAST_SIMPLE_TYPE {
        let geometry = read_exact(bytes)?;
        validate_polygon(&geometry, usage)?;
        return Ok(geometry);
    }

    let mut input = CollectionInput {
        bytes,
        usage,
        offset: 0,
        copy_from: 0,
        normalized,
    };
    input.read_geometry(header, None, 0)?;
    if input.offset != bytes.len() {
        return Err(invalid_wkb("trailing input"));
    }
    let CollectionInput {
        normalized,
        copy_from,
        ..
    } = input;
    if copy_from == 0 {
        read_exact(bytes)
    } else {
        normalized.extend_from_slice(&bytes[copy_from..]);
        read_exact(normalized)
    }
}

struct CollectionInput<'a, 'b> {
    bytes: &'a [u8],
    usage: WkbUse,
    offset: usize,
    copy_from: usize,
    normalized: &'b mut Vec<u8>,
}

impl CollectionInput<'_, '_> {
    fn read_geometry(
        &mut self,
        header: Header,
        multi_parent: Option<Header>,
        depth: usize,
    ) -> Result<()> {
        // The homogeneous kinds 4–6 contain kinds 1–3, respectively.
        if multi_parent.is_some_and(|parent| {
            header.kind != parent.kind - LAST_SIMPLE_TYPE || header.dimension != parent.dimension
        }) {
            return Err(invalid_wkb(
                "multi-geometry member has the wrong type or dimension",
            ));
        }

        if header.kind <= LAST_SIMPLE_TYPE {
            let geometry = read_wkb(&self.bytes[self.offset..]).map_err(invalid_wkb)?;
            validate_polygon(&geometry, self.usage)?;
            let end = self.offset + geometry.buf().len();
            if let Some(parent) = multi_parent
                .filter(|parent| header.endianness != parent.endianness || header.has_srid)
            {
                self.normalized
                    .extend_from_slice(&self.bytes[self.copy_from..self.offset]);
                let options = WriteOptions {
                    endianness: parent.endianness,
                };
                write_geometry(self.normalized, &geometry, &options).map_err(invalid_wkb)?;
                self.copy_from = end;
            }
            self.offset = end;
            return Ok(());
        }

        if header.kind == GEOMETRY_COLLECTION && depth >= MAX_COLLECTION_DEPTH {
            return Err(invalid_wkb("collection nesting depth limit exceeded"));
        }
        let count_offset = self.offset + if header.has_srid { 9 } else { 5 };
        let count = self
            .bytes
            .get(count_offset..)
            .ok_or_else(|| invalid_wkb("truncated geometry header"))?;
        let count = read_u32(count, header.endianness)?;
        self.offset = count_offset + 4;
        let parent = (header.kind != GEOMETRY_COLLECTION).then_some(header);
        for _ in 0..count {
            let child = Header::read(&self.bytes[self.offset..], self.usage)?;
            self.read_geometry(child, parent, depth + 1)?;
        }
        Ok(())
    }
}

fn validate_polygon(geometry: &Wkb<'_>, usage: WkbUse) -> Result<()> {
    let GeometryType::Polygon(polygon) = geometry.as_type() else {
        return Ok(());
    };
    let exterior = polygon.exterior();
    if exterior.as_ref().is_none_or(|ring| ring.num_coords() == 0) && polygon.num_interiors() > 0 {
        return Err(invalid_wkb(
            "a polygon with an empty exterior ring cannot have interior rings",
        ));
    }
    if matches!(usage, WkbUse::FormatText) {
        return Ok(());
    }
    // geo-types closes rings on conversion to its planar Polygon.
    for ring in exterior.into_iter().chain(polygon.interiors()) {
        let mut coords = ring.coords();
        if coords
            .next()
            .zip(coords.next_back())
            .is_some_and(|(first, last)| first.x() != last.x() || first.y() != last.y())
        {
            return Err(invalid_wkb("polygon rings must be closed"));
        }
    }
    Ok(())
}

fn read_exact(bytes: &[u8]) -> Result<Wkb<'_>> {
    let geometry = read_wkb(bytes).map_err(invalid_wkb)?;
    if geometry.buf().len() != bytes.len() {
        return Err(invalid_wkb("trailing input"));
    }
    Ok(geometry)
}

fn read_u32(bytes: &[u8], endianness: Endianness) -> Result<u32> {
    let bytes = *bytes
        .first_chunk::<4>()
        .ok_or_else(|| invalid_wkb("truncated geometry header"))?;
    Ok(match endianness {
        Endianness::LittleEndian => u32::from_le_bytes(bytes),
        Endianness::BigEndian => u32::from_be_bytes(bytes),
    })
}

fn invalid_wkb(error: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(format!("Invalid WKB: {error}"))
}
