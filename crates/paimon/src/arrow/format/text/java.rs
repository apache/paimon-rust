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

//! Java CSV and JSON share the same local timestamp and special float literals.

use crate::arrow::evolution_temporal::timestamp_parts;
use crate::arrow::parse_java_timestamp;
use crate::common::date_time::{format_epoch_timestamp, local_offset, local_to_utc_seconds};
use crate::common::number::format_java_float;
use crate::spec::DataType as PaimonType;
use arrow_array::types::{
    Float32Type, Float64Type, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use arrow_array::{cast::AsArray, Array};
use arrow_json::writer::{make_encoder, Encoder, EncoderFactory, EncoderOptions, NullableEncoder};
use arrow_schema::{ArrowError, DataType, FieldRef, TimeUnit};
use jiff::tz::TimeZone;

// Arrow rounds 1..=3 to milliseconds, 4..=6 to microseconds, etc. Only
// standalone Arrow writers without table fields need the unit as a fallback.
fn precision(unit: &TimeUnit, logical: Option<&PaimonType>) -> u32 {
    match logical {
        Some(PaimonType::Timestamp(t)) => t.precision(),
        Some(PaimonType::LocalZonedTimestamp(t)) => t.precision(),
        _ => match unit {
            TimeUnit::Second => 0,
            TimeUnit::Millisecond => 3,
            TimeUnit::Microsecond => 6,
            TimeUnit::Nanosecond => 9,
        },
    }
}

/// StringToTimestampCastRule uses the system zone only for TIMESTAMP_LTZ.
/// Keep Java parsing separate from conversion to Arrow's narrower range.
pub(super) fn parse_timestamp(
    text: &str,
    unit: &TimeUnit,
    logical: Option<&PaimonType>,
    zone: Option<&TimeZone>,
) -> crate::Result<(i64, u32)> {
    parse_java_timestamp(text, precision(unit, logical), zone)
}

/// Epoch seconds, wall-clock seconds and the common fractional part.
fn text_parts(
    ticks: i64,
    unit: &TimeUnit,
    zone: Option<&TimeZone>,
) -> crate::Result<(i64, i64, u32)> {
    let (millis, nanos) = timestamp_parts(ticks, unit);
    let seconds = if *unit == TimeUnit::Second {
        ticks
    } else {
        millis.div_euclid(1000)
    };
    let local = match zone {
        Some(zone) => seconds.saturating_add(i64::from(local_offset(seconds, zone))),
        None => seconds,
    };
    // Java parses a positive year of era. The LTZ formatter additionally
    // prints exactly four year digits, wrapping 10000 to 0000.
    if local < -62_135_596_800 || (zone.is_some() && local >= 253_402_300_800) {
        return Err(crate::Error::DataInvalid {
            message: "TIMESTAMP outside the Java text year range".into(),
            source: None,
        });
    }
    let nanos = (millis.rem_euclid(1000) * 1_000_000 + nanos) as u32;
    Ok((seconds, local, nanos))
}

pub(super) fn format_ltz(
    ticks: i64,
    unit: &TimeUnit,
    logical: Option<&PaimonType>,
    zone: &TimeZone,
) -> crate::Result<String> {
    let (_, local, nanos) = text_parts(ticks, unit, Some(zone))?;
    Ok(format_epoch_timestamp(
        local,
        nanos,
        precision(unit, logical),
    ))
}

/// Java truncates text timestamps to the declared precision and resolves
/// overlapping local times to the earlier instant. Preserve staged values.
pub(super) fn validate_timestamp_rewrite(
    array: &dyn Array,
    logical: &PaimonType,
    zone: &TimeZone,
) -> crate::Result<()> {
    match (array.data_type(), logical) {
        (DataType::Timestamp(unit, timezone), _) => {
            let zone = timezone.as_ref().map(|_| zone);
            let precision = precision(unit, Some(logical));
            let quantum = 10_u32.pow(9 - precision);
            for row in 0..array.len() {
                if array.is_null(row) {
                    continue;
                }
                let (utc, local, nanos) = text_parts(ticks(array, unit, row), unit, zone)?;
                if !nanos.is_multiple_of(quantum) {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Cannot rewrite TIMESTAMP losslessly at precision {precision}"
                        ),
                        source: None,
                    });
                }
                let Some(zone) = zone else { continue };
                if local_to_utc_seconds(local, zone)? != utc {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Cannot rewrite ambiguous TIMESTAMP_LTZ losslessly in {zone:?}"
                        ),
                        source: None,
                    });
                }
            }
        }
        (DataType::Struct(_), PaimonType::Row(row)) => {
            for (child, field) in array.as_struct().flatten().1.iter().zip(row.fields()) {
                validate_timestamp_rewrite(child.as_ref(), field.data_type(), zone)?;
            }
        }
        (DataType::List(_), PaimonType::Array(a)) => {
            let list = crate::arrow::visible_generic_list(array.as_list::<i32>())?;
            validate_timestamp_rewrite(list.values().as_ref(), a.element_type(), zone)?;
        }
        (DataType::Map(_, _), PaimonType::Map(m)) => {
            let map = crate::arrow::visible_map(array.as_map())?;
            validate_timestamp_rewrite(map.values().as_ref(), m.value_type(), zone)?;
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn ticks(array: &dyn Array, unit: &TimeUnit, row: usize) -> i64 {
    match unit {
        TimeUnit::Second => array.as_primitive::<TimestampSecondType>().value(row),
        TimeUnit::Millisecond => array.as_primitive::<TimestampMillisecondType>().value(row),
        TimeUnit::Microsecond => array.as_primitive::<TimestampMicrosecondType>().value(row),
        TimeUnit::Nanosecond => array.as_primitive::<TimestampNanosecondType>().value(row),
    }
}

pub(super) fn special_float(array: &dyn Array, row: usize) -> Option<String> {
    let number = match array.data_type() {
        DataType::Float32 => f64::from(array.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => array.as_primitive::<Float64Type>().value(row),
        _ => return None,
    };
    (!number.is_finite()).then(|| format_java_float(number))
}

// Intercept non-finite floats before Arrow turns them into JSON nulls. Pass
// LTZ ticks to transform_json_value so it can apply the file's declared precision.
#[derive(Debug)]
pub(super) struct JavaEncoderFactory;

impl EncoderFactory for JavaEncoderFactory {
    fn make_default_encoder<'a>(
        &self,
        field: &'a FieldRef,
        array: &'a dyn Array,
        _options: &'a EncoderOptions,
    ) -> Result<Option<NullableEncoder<'a>>, ArrowError> {
        static DEFAULTS: std::sync::LazyLock<EncoderOptions> =
            std::sync::LazyLock::new(EncoderOptions::default);
        let encoder = match array.data_type() {
            DataType::Float32 | DataType::Float64 => {
                JavaEncoder::Float(array, make_encoder(field, array, &DEFAULTS)?)
            }
            DataType::Timestamp(unit, Some(_)) => JavaEncoder::Timestamp(array, unit),
            _ => return Ok(None),
        };
        Ok(Some(NullableEncoder::new(
            Box::new(encoder),
            array.nulls().cloned(),
        )))
    }
}

enum JavaEncoder<'a> {
    Float(&'a dyn Array, NullableEncoder<'a>),
    Timestamp(&'a dyn Array, &'a TimeUnit),
}

impl Encoder for JavaEncoder<'_> {
    fn encode(&mut self, row: usize, out: &mut Vec<u8>) {
        match self {
            Self::Float(array, fallback) => {
                if let Some(text) = special_float(*array, row) {
                    out.push(b'"');
                    out.extend_from_slice(text.as_bytes());
                    out.push(b'"');
                } else {
                    fallback.encode(row, out);
                }
            }
            Self::Timestamp(array, unit) => {
                out.extend_from_slice(ticks(*array, unit, row).to_string().as_bytes())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::LocalZonedTimestampType;

    #[test]
    fn local_timestamps_resolve_java_wall_time() {
        let zone = TimeZone::get("Asia/Shanghai").unwrap();
        let unit = TimeUnit::Microsecond;
        assert_eq!(
            parse_timestamp("1970-01-01 07:59:59.999999", &unit, None, Some(&zone)).unwrap(),
            (-1, 999_000)
        );
        assert_eq!(
            format_ltz(-1, &unit, None, &zone).unwrap(),
            "1970-01-01 07:59:59.999999"
        );
        let upper = 253_402_300_799_999_999;
        assert_eq!(
            format_ltz(upper, &unit, None, &TimeZone::UTC).unwrap(),
            "9999-12-31 23:59:59.999999"
        );
        assert!(format_ltz(upper, &unit, None, &zone).is_err());
    }

    #[test]
    fn rewrite_only_accepts_the_instant_java_will_read_back() {
        use arrow_array::{ListArray, TimestampMicrosecondArray};
        use std::sync::Arc;

        let zone = TimeZone::get("America/New_York").unwrap();
        // Both instants are written as 2024-11-03 01:30 in New York.
        let first = 1_730_611_800_000_000;
        let second = 1_730_615_400_000_000;
        let values = TimestampMicrosecondArray::from(vec![Some(first), None, Some(second)])
            .with_timezone("UTC");
        let ty = PaimonType::LocalZonedTimestamp(LocalZonedTimestampType::new(6).unwrap());
        validate_timestamp_rewrite(&values.slice(0, 2), &ty, &zone).unwrap();
        validate_timestamp_rewrite(&values, &ty, &TimeZone::UTC).unwrap();
        assert!(validate_timestamp_rewrite(&values, &ty, &zone).is_err());

        // JSON also converts timestamps in nested collections.
        let lists = ListArray::new(
            Arc::new(arrow_schema::Field::new(
                "item",
                values.data_type().clone(),
                true,
            )),
            arrow_buffer::OffsetBuffer::new(vec![0, 2, 3].into()),
            Arc::new(values),
            None,
        );
        let ty = PaimonType::Array(crate::spec::ArrayType::new(ty));
        validate_timestamp_rewrite(&lists.slice(0, 1), &ty, &zone).unwrap();
        assert!(validate_timestamp_rewrite(&lists, &ty, &zone).is_err());
    }

    #[test]
    fn local_timestamps_use_declared_precision_and_java_dst_resolution() {
        let zone = TimeZone::get("America/New_York").unwrap();
        let unit = TimeUnit::Microsecond;
        let ty = PaimonType::LocalZonedTimestamp(LocalZonedTimestampType::new(4).unwrap());
        // LocalDateTime.atZone selects the earlier instant in an overlap.
        let first =
            parse_timestamp("2024-11-03 01:30:00.123456", &unit, Some(&ty), Some(&zone)).unwrap();
        assert_eq!(first, (1_730_611_800_123, 400_000));
        assert_eq!(
            format_ltz(1_730_611_800_123_400, &unit, Some(&ty), &zone).unwrap(),
            "2024-11-03 01:30:00.1234"
        );
        assert_eq!(
            format_ltz(0, &unit, Some(&ty), &zone).unwrap(),
            "1969-12-31 19:00:00.0000"
        );
    }
}
