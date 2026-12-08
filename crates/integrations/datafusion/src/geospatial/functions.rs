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
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanBuilder, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use geo::{Geometry, GeometryCollection, MultiPoint, Point, Relate, Validation};
use geo_traits::to_geo::{ToGeoGeometry, ToGeoPoint};
use geo_traits::{GeometryCollectionTrait, GeometryTrait, GeometryType, MultiPointTrait};
use paimon::spec::{DataType as PaimonType, GeometryType as PaimonGeometryType};
use wkb::reader::{read_wkb, Wkb};
use wkb::writer::{write_geometry, WriteOptions};
use wkt::Wkt;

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
    for (kind, inputs, aliases) in [
        (
            Kind::FromText,
            vec![DataType::Utf8],
            &["st_geomfromwkt", "st_geometryfromtext"][..],
        ),
        (
            Kind::Point,
            vec![DataType::Float64; 2],
            &["st_makepoint"][..],
        ),
        (Kind::AsText, vec![DataType::Binary], &[][..]),
        (Kind::Contains, vec![DataType::Binary; 2], &[][..]),
    ] {
        ctx.register_udf(
            ScalarUDF::from(GeometryFunction {
                kind,
                signature: Signature::exact(inputs, Volatility::Immutable),
            })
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
                .map(|field| paimon::arrow::arrow_field_to_paimon_type(field))
                .collect::<Vec<_>>();
            match geometries.as_slice() {
                [Ok(PaimonType::Geography(_)), _] | [_, Ok(PaimonType::Geography(_))] => {
                    return Err(DataFusionError::Plan(
                        "st_contains requires planar geometry".into(),
                    ));
                }
                [Ok(PaimonType::Geometry(left)), Ok(PaimonType::Geometry(right))]
                    if left.crs() != right.crs() =>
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
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let rows = 0..arrays[0].len();
        let is_null = |row| arrays.iter().any(|array| array.is_null(row));
        let output: ArrayRef = match self.kind {
            Kind::FromText | Kind::Point => {
                let mut builder = BinaryBuilder::new();
                for row in rows {
                    if is_null(row) {
                        builder.append_null();
                        continue;
                    }
                    let mut bytes = Vec::new();
                    if self.kind == Kind::FromText {
                        let text = arrays[0].as_string::<i32>().value(row);
                        let geometry = parse_wkt(text)?;
                        encode_wkb(&geometry, &mut bytes)?;
                        // Apply the WKB reader's limits to constructed geometries.
                        parse_wkb(&bytes)?;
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
                let input = arrays[0].as_binary::<i32>();
                let mut builder = StringBuilder::new();
                for bytes in input {
                    if let Some(bytes) = bytes {
                        let geometry = parse_wkb(bytes)?;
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
                let left = arrays[0].as_binary::<i32>();
                let right = arrays[1].as_binary::<i32>();
                let mut builder = BooleanBuilder::new();
                for (left, right) in left.iter().zip(right.iter()) {
                    let Some((left, right)) = left.zip(right) else {
                        builder.append_null();
                        continue;
                    };
                    let left = planar_geometry(left)?;
                    let right = planar_geometry(right)?;
                    builder.append_value(
                        left.zip(right)
                            .is_some_and(|(left, right)| left.relate(&right).is_contains()),
                    );
                }
                Arc::new(builder.finish())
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

fn parse_wkt(text: &str) -> Result<Wkt<f64>> {
    // WKB permits 128 nested collections. A terminal multipolygon uses up to
    // three additional pairs of parentheses in WKT.
    const MAX_PARENTHESIS_DEPTH: usize = 128 + 3;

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
    Wkt::from_str(text).map_err(|error| execution_error(format!("Invalid WKT: {error}")))
}

fn encode_wkb(geometry: &impl GeometryTrait<T = f64>, bytes: &mut Vec<u8>) -> Result<()> {
    write_geometry(bytes, geometry, &WriteOptions::default()).map_err(execution_error)
}

fn parse_wkb(bytes: &[u8]) -> Result<Wkb<'_>> {
    let geometry = read_wkb(bytes).map_err(execution_error)?;
    if geometry.buf().len() != bytes.len() {
        return Err(execution_error("Invalid WKB: trailing input"));
    }
    Ok(geometry)
}

fn planar_geometry(bytes: &[u8]) -> Result<Option<Geometry<f64>>> {
    let geometry = without_empty_points(&parse_wkb(bytes)?);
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
