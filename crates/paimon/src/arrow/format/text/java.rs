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

use crate::arrow::cast_executor::timestamp_ticks;
use crate::arrow::evolution_temporal::timestamp_parts;
use crate::arrow::parse_java_timestamp;
use crate::common::date_time::{format_epoch_timestamp, local_offset};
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
        Some(PaimonType::LocalZonedTimestamp(t)) => t.precision(),
        _ => match unit {
            TimeUnit::Second => 0,
            TimeUnit::Millisecond => 3,
            TimeUnit::Microsecond => 6,
            TimeUnit::Nanosecond => 9,
        },
    }
}

/// StringToTimestampCastRule resolves wall times in the system zone. Preserve
/// explicit offsets on ISO timestamps from older Rust files.
pub(super) fn parse_ltz(
    text: &str,
    target: &DataType,
    logical: Option<&PaimonType>,
    zone: &TimeZone,
) -> crate::Result<i64> {
    let DataType::Timestamp(unit, Some(_)) = target else {
        unreachable!()
    };
    let precision = precision(unit, logical);
    let (millis, nanos) = if let Ok(date) = chrono::DateTime::parse_from_rfc3339(text) {
        let quantum = 10_u32.pow(9 - precision);
        let nanos = date.timestamp_subsec_nanos() / quantum * quantum;
        (
            date.timestamp() * 1000 + i64::from(nanos / 1_000_000),
            nanos % 1_000_000,
        )
    } else {
        parse_java_timestamp(text, precision, Some(zone))?
    };
    timestamp_ticks(millis, nanos, target)
}

pub(super) fn format_ltz(
    ticks: i64,
    unit: &TimeUnit,
    logical: Option<&PaimonType>,
    zone: &TimeZone,
) -> crate::Result<String> {
    let (millis, nanos) = timestamp_parts(ticks, unit);
    let seconds = if *unit == TimeUnit::Second {
        ticks
    } else {
        millis.div_euclid(1000)
    };
    let local = seconds.saturating_add(i64::from(local_offset(seconds, zone)));
    // DateTimeUtils prints exactly four year digits, and the Java reader
    // only accepts years starting at 0001. Never wrap 10000 to 0000.
    if !(-62_135_596_800..253_402_300_800).contains(&local) {
        return Err(crate::Error::DataInvalid {
            message: format!("TIMESTAMP_LTZ outside Java text year range 0001..9999 in {zone:?}"),
            source: None,
        });
    }
    let nanos = (millis.rem_euclid(1000) * 1_000_000 + nanos) as u32;
    Ok(format_epoch_timestamp(
        local,
        nanos,
        precision(unit, logical),
    ))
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
    fn local_timestamps_resolve_java_wall_time_and_preserve_old_offsets() {
        let zone = TimeZone::get("Asia/Shanghai").unwrap();
        let unit = TimeUnit::Microsecond;
        let target = DataType::Timestamp(unit, Some("UTC".into()));
        for text in [
            "1970-01-01 07:59:59.999999",
            "1969-12-31T23:59:59.999999Z",
            "1970-01-01T01:59:59.999999+02:00",
        ] {
            assert_eq!(parse_ltz(text, &target, None, &zone).unwrap(), -1, "{text}");
        }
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
    fn local_timestamps_use_declared_precision_and_java_dst_resolution() {
        let zone = TimeZone::get("America/New_York").unwrap();
        let unit = TimeUnit::Microsecond;
        let target = DataType::Timestamp(unit, Some("UTC".into()));
        let ty = PaimonType::LocalZonedTimestamp(LocalZonedTimestampType::new(4).unwrap());
        // LocalDateTime.atZone selects the earlier instant in an overlap.
        let first = parse_ltz("2024-11-03 01:30:00.123456", &target, Some(&ty), &zone).unwrap();
        assert_eq!(first, 1_730_611_800_123_400);
        assert_eq!(
            format_ltz(first, &unit, Some(&ty), &zone).unwrap(),
            "2024-11-03 01:30:00.1234"
        );
        assert_eq!(
            format_ltz(0, &unit, Some(&ty), &zone).unwrap(),
            "1969-12-31 19:00:00.0000"
        );
    }
}
