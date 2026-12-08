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

use std::fmt::Display;
use std::str::FromStr;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BinaryViewArray, BooleanArray, BooleanBuilder,
    StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::types::logical_binary;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    Coercion, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, TypeSignatureClass, Volatility,
};
use datafusion::prelude::SessionContext;
use geo::{Geometry, GeometryCollection, MultiPoint, Point, PreparedGeometry, Relate, Validation};
use geo_traits::to_geo::{ToGeoGeometry, ToGeoPoint};
use geo_traits::{
    CoordTrait, GeometryCollectionTrait, GeometryTrait, GeometryType, LineStringTrait,
    MultiLineStringTrait, MultiPointTrait, MultiPolygonTrait, PointTrait, PolygonTrait,
};
use paimon::spec::{DataType as PaimonType, GeometryType as PaimonGeometryType};
use wkb::writer::{write_geometry, WriteOptions};
use wkt::Wkt;

use super::wkb_input::{self, WkbUse, MAX_COLLECTION_DEPTH};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    FromText,
    Point,
    AsText,
    Contains,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct GeometryFunction {
    kind: Kind,
    signature: Signature,
}

pub(crate) fn register(ctx: &SessionContext) {
    let wkb_signature = |arity| {
        Signature::coercible(
            vec![Coercion::new_exact(TypeSignatureClass::Native(logical_binary())); arity],
            Volatility::Immutable,
        )
    };
    for (kind, signature, aliases) in [
        (
            Kind::FromText,
            Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
            &["st_geomfromwkt", "st_geometryfromtext"][..],
        ),
        (
            Kind::Point,
            Signature::exact(vec![DataType::Float64; 2], Volatility::Immutable),
            &["st_makepoint"][..],
        ),
        (Kind::AsText, wkb_signature(1), &[][..]),
        (Kind::Contains, wkb_signature(2), &[][..]),
    ] {
        ctx.register_udf(
            ScalarUDF::from(GeometryFunction { kind, signature })
                .with_aliases(aliases.iter().copied()),
        );
    }
}

impl ScalarUDFImpl for GeometryFunction {
    fn name(&self) -> &str {
        match self.kind {
            Kind::FromText => "st_geomfromtext",
            Kind::Point => "st_point",
            Kind::AsText => "st_astext",
            Kind::Contains => "st_contains",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.kind {
            Kind::FromText | Kind::Point => DataType::Binary,
            Kind::AsText => DataType::Utf8,
            Kind::Contains => DataType::Boolean,
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if matches!(self.kind, Kind::FromText | Kind::Point) {
            let ty = PaimonType::Geometry(PaimonGeometryType::default());
            let field = paimon::arrow::paimon_type_to_arrow_field(self.name(), &ty)
                .map_err(crate::to_datafusion_error)?;
            return Ok(Arc::new(field));
        }
        if self.kind == Kind::Contains {
            let geometries = args
                .arg_fields
                .iter()
                .map(|field| {
                    if field.extension_type_name() == Some("geoarrow.wkb") {
                        paimon::arrow::arrow_field_to_paimon_type(field)
                            .map(Some)
                            .map_err(|error| DataFusionError::Plan(error.to_string()))
                    } else {
                        Ok(None)
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            match geometries.as_slice() {
                [Some(PaimonType::Geography(_)), _] | [_, Some(PaimonType::Geography(_))] => {
                    return Err(DataFusionError::Plan(
                        "st_contains requires planar geometry".into(),
                    ));
                }
                [Some(left @ PaimonType::Geometry(_)), Some(right @ PaimonType::Geometry(_))]
                    if !left.equals_ignore_nullable(right) =>
                {
                    return Err(DataFusionError::Plan(
                        "st_contains requires matching coordinate systems".into(),
                    ));
                }
                _ => {}
            }
        }
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&[])?,
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let output: ArrayRef = match self.kind {
            Kind::FromText | Kind::Point => {
                let arrays = ColumnarValue::values_to_arrays(&args.args)?;
                let mut builder = BinaryBuilder::new();
                let mut normalized = Vec::new();
                for row in 0..arrays[0].len() {
                    if arrays.iter().any(|array| array.is_null(row)) {
                        builder.append_null();
                        continue;
                    }
                    let mut bytes = Vec::new();
                    if self.kind == Kind::FromText {
                        let text = arrays[0].as_string::<i32>().value(row);
                        let geometry = parse_wkt(text)?;
                        encode_wkb(&geometry, &mut bytes)?;
                        // Apply the same WKB validation to constructed geometries.
                        wkb_input::read(&bytes, WkbUse::FormatText, &mut normalized)?;
                    } else {
                        let x = arrays[0].as_primitive::<Float64Type>().value(row);
                        let y = arrays[1].as_primitive::<Float64Type>().value(row);
                        if !x.is_finite() || !y.is_finite() {
                            return Err(execution_error("st_point requires finite coordinates"));
                        }
                        encode_wkb(&Geometry::Point(Point::new(x, y)), &mut bytes)?;
                    }
                    builder.append_value(bytes);
                }
                Arc::new(builder.finish())
            }
            Kind::AsText => {
                let wkb = args.args[0].cast_to(&DataType::BinaryView, None)?;
                let arrays = ColumnarValue::values_to_arrays(&[wkb])?;
                let input = arrays[0].as_binary_view();
                let mut builder = StringBuilder::new();
                let mut normalized = Vec::new();
                for bytes in input {
                    if let Some(bytes) = bytes {
                        let geometry = wkb_input::read(bytes, WkbUse::FormatText, &mut normalized)?;
                        if !has_finite_coordinates(&geometry) {
                            return Err(execution_error("st_astext requires finite coordinates"));
                        }
                        let mut text = String::new();
                        wkt::to_wkt::write_geometry(&mut text, &geometry)
                            .map_err(execution_error)?;
                        builder.append_value(text);
                    } else {
                        builder.append_null();
                    }
                }
                Arc::new(builder.finish())
            }
            Kind::Contains => {
                // Keep the GeoArrow tags through SQL planning. Convert the
                // physical values only after checking the original fields.
                let left = args.args[0].cast_to(&DataType::BinaryView, None)?;
                let right = args.args[1].cast_to(&DataType::BinaryView, None)?;
                return contains(&left, &right);
            }
        };
        if args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
        {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                output.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

fn contains(left: &ColumnarValue, right: &ColumnarValue) -> Result<ColumnarValue> {
    use ColumnarValue::{Array, Scalar};
    use ScalarValue::BinaryView;

    let output = match (left, right) {
        (Scalar(BinaryView(left)), Scalar(BinaryView(right))) => {
            let value = contains_pair(left.as_deref(), right.as_deref())?;
            return Ok(Scalar(ScalarValue::Boolean(value)));
        }
        (Scalar(BinaryView(left)), Array(right)) => {
            contains_scalar(left.as_deref(), right.as_binary_view(), true)?
        }
        (Array(left), Scalar(BinaryView(right))) => {
            contains_scalar(right.as_deref(), left.as_binary_view(), false)?
        }
        (Array(left), Array(right)) => {
            let left = left.as_binary_view();
            let right = right.as_binary_view();
            let mut builder = BooleanBuilder::with_capacity(left.len());
            for (left, right) in left.iter().zip(right.iter()) {
                builder.append_option(contains_pair(left, right)?);
            }
            builder.finish()
        }
        _ => return Err(execution_error("st_contains requires binary WKB arguments")),
    };
    Ok(Array(Arc::new(output)))
}

fn contains_pair(left: Option<&[u8]>, right: Option<&[u8]>) -> Result<Option<bool>> {
    let Some((left, right)) = left.zip(right) else {
        return Ok(None);
    };
    let left = planar_geometry(left)?;
    let right = planar_geometry(right)?;
    Ok(Some(left.zip(right).is_some_and(|(left, right)| {
        left.relate(&right).is_contains()
    })))
}

fn contains_scalar(
    scalar: Option<&[u8]>,
    column: &BinaryViewArray,
    scalar_is_left: bool,
) -> Result<BooleanArray> {
    let Some(scalar) = scalar.filter(|_| column.null_count() < column.len()) else {
        return Ok(BooleanArray::new_null(column.len()));
    };
    let prepared = planar_geometry(scalar)?.map(PreparedGeometry::from);
    let mut builder = BooleanBuilder::with_capacity(column.len());
    for value in column {
        let Some(value) = value else {
            builder.append_null();
            continue;
        };
        let geometry = planar_geometry(value)?;
        builder.append_value(prepared.as_ref().zip(geometry.as_ref()).is_some_and(
            |(scalar, geometry)| {
                if scalar_is_left {
                    scalar.relate(geometry).is_contains()
                } else {
                    geometry.relate(scalar).is_contains()
                }
            },
        ));
    }
    Ok(builder.finish())
}

fn parse_wkt(text: &str) -> Result<Wkt<f64>> {
    // WKB permits 128 nested collections. A terminal multipolygon uses up to
    // three additional pairs of parentheses in WKT.
    const MAX_PARENTHESIS_DEPTH: usize = MAX_COLLECTION_DEPTH + 3;

    let text = text.trim();
    let (header, body) = text
        .split_once('(')
        .map_or((text, None), |(header, body)| (header, Some(body)));
    if text.contains('\0') || header.contains([',', ')']) {
        return Err(execution_error("Invalid WKT header"));
    }
    let mut words = header.split_ascii_whitespace();
    let empty = words.any(|word| word.eq_ignore_ascii_case("EMPTY"));
    if empty && (body.is_some() || words.next().is_some()) {
        return Err(execution_error("Invalid WKT: trailing input"));
    }
    if let Some(body) = body {
        let mut depth = 1;
        for byte in body.bytes() {
            if depth == 0 {
                return Err(execution_error("Invalid WKT: trailing input"));
            }
            match byte {
                b'(' => {
                    depth += 1;
                    if depth > MAX_PARENTHESIS_DEPTH {
                        return Err(execution_error("Invalid WKT: nesting depth limit exceeded"));
                    }
                }
                b')' => depth -= 1,
                _ => {}
            }
        }
        if depth != 0 {
            return Err(execution_error("Invalid WKT: unbalanced parentheses"));
        }
    }
    let geometry =
        Wkt::from_str(text).map_err(|error| execution_error(format!("Invalid WKT: {error}")))?;
    if !has_finite_coordinates(&geometry) {
        return Err(execution_error("Invalid WKT: coordinates must be finite"));
    }
    Ok(geometry)
}

fn encode_wkb(geometry: &impl GeometryTrait<T = f64>, bytes: &mut Vec<u8>) -> Result<()> {
    write_geometry(bytes, geometry, &WriteOptions::default()).map_err(execution_error)
}

fn has_finite_coordinates(geometry: &impl GeometryTrait<T = f64>) -> bool {
    fn coordinate_is_finite(coordinate: impl CoordTrait<T = f64>) -> bool {
        (0..coordinate.dim().size()).all(|index| coordinate.nth(index).is_some_and(f64::is_finite))
    }

    fn point_is_finite(point: &impl PointTrait<T = f64>) -> bool {
        point.coord().is_none_or(coordinate_is_finite)
    }

    fn line_is_finite(line: &impl LineStringTrait<T = f64>) -> bool {
        line.coords().all(coordinate_is_finite)
    }

    fn polygon_is_finite(polygon: &impl PolygonTrait<T = f64>) -> bool {
        polygon
            .exterior()
            .into_iter()
            .chain(polygon.interiors())
            .all(|ring| line_is_finite(&ring))
    }

    match geometry.as_type() {
        GeometryType::Point(point) => point_is_finite(point),
        GeometryType::LineString(line) => line_is_finite(line),
        GeometryType::Polygon(polygon) => polygon_is_finite(polygon),
        GeometryType::MultiPoint(points) => points.points().all(|point| point_is_finite(&point)),
        GeometryType::MultiLineString(lines) => {
            lines.line_strings().all(|line| line_is_finite(&line))
        }
        GeometryType::MultiPolygon(polygons) => polygons
            .polygons()
            .all(|polygon| polygon_is_finite(&polygon)),
        GeometryType::GeometryCollection(collection) => collection
            .geometries()
            .all(|geometry| has_finite_coordinates(&geometry)),
        _ => false,
    }
}

fn planar_geometry(bytes: &[u8]) -> Result<Option<Geometry<f64>>> {
    let mut normalized = Vec::new();
    let wkb = wkb_input::read(bytes, WkbUse::Containment, &mut normalized)?;
    let geometry = without_empty_points(&wkb);
    if geometry
        .as_ref()
        .is_some_and(|geometry| !geometry.is_valid())
    {
        return Err(execution_error(
            "st_contains requires valid planar geometries",
        ));
    }
    Ok(geometry)
}

fn without_empty_points(geometry: &impl GeometryTrait<T = f64>) -> Option<Geometry<f64>> {
    // geo-types has no empty Point and its generic conversion drops a whole
    // collection when one member is POINT EMPTY.
    match geometry.as_type() {
        GeometryType::MultiPoint(points) => Some(Geometry::MultiPoint(MultiPoint(
            points
                .points()
                .filter_map(|point| point.try_to_point())
                .collect(),
        ))),
        GeometryType::GeometryCollection(collection) => {
            Some(Geometry::GeometryCollection(GeometryCollection::new_from(
                collection
                    .geometries()
                    .filter_map(|geometry| without_empty_points(&geometry))
                    .collect(),
            )))
        }
        _ => geometry.try_to_geometry(),
    }
}

fn execution_error(error: impl Display) -> DataFusionError {
    DataFusionError::Execution(error.to_string())
}
