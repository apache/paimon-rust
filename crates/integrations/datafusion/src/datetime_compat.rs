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

use std::collections::{hash_map::Entry, HashMap};
use std::fmt::Write;
use std::sync::Arc;

use chrono::format::{parse_and_remainder, Fixed, Item, Parsed, StrftimeItems};
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, Offset, TimeZone, Timelike, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, Int64Builder, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::compute::kernels::cast_utils::string_to_datetime;
use datafusion::arrow::datatypes::{DataType, Int64Type, TimeUnit, TimestampMicrosecondType};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    lit, ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;

const DEFAULT_FORMAT: &str = "%Y-%m-%d %H:%M:%S";
pub(crate) const FORMAT_UNIXTIME_FUNCTION: &str = "__paimon_format_unixtime";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    UnixTimestamp,
    ToUnixTimestamp,
    FromTimestamp,
    FromUnixTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TimestampFunction {
    kind: Kind,
    signature: Signature,
}

pub(crate) fn register(ctx: &SessionContext) {
    for kind in [
        Kind::UnixTimestamp,
        Kind::ToUnixTimestamp,
        Kind::FromTimestamp,
        Kind::FromUnixTime,
    ] {
        ctx.register_udf(ScalarUDF::from(TimestampFunction {
            kind,
            signature: Signature::user_defined(Volatility::Stable),
        }));
    }
}

impl ScalarUDFImpl for TimestampFunction {
    fn name(&self) -> &str {
        match self.kind {
            Kind::UnixTimestamp => "unix_timestamp",
            Kind::ToUnixTimestamp => "to_unix_timestamp",
            Kind::FromTimestamp => "from_timestamp",
            Kind::FromUnixTime => FORMAT_UNIXTIME_FUNCTION,
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let size = types.len();
        let valid = match self.kind {
            Kind::UnixTimestamp => size <= 2,
            Kind::ToUnixTimestamp => matches!(size, 1 | 2),
            Kind::FromTimestamp | Kind::FromUnixTime => size == 2,
        };
        if !valid {
            return Err(DataFusionError::Plan(format!(
                "{} received an invalid number of arguments",
                self.name()
            )));
        }
        let Some(first) = types.first() else {
            return Ok(vec![]);
        };
        let mut input = first;
        while let DataType::Dictionary(_, value) = input {
            input = value;
        }
        let input = if self.kind == Kind::FromUnixTime {
            DataType::Int64
        } else {
            match input {
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) => input.clone(),
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null => {
                    DataType::Utf8
                }
                _ => {
                    return Err(DataFusionError::Plan(format!(
                        "{} requires a date, timestamp, or string",
                        self.name()
                    )))
                }
            }
        };
        Ok(if size == 1 {
            vec![input]
        } else {
            vec![input, DataType::Utf8]
        })
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        match self.kind {
            Kind::UnixTimestamp | Kind::ToUnixTimestamp => Ok(DataType::Int64),
            Kind::FromTimestamp | Kind::FromUnixTime => Ok(DataType::Utf8),
        }
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if args.is_empty() && self.kind == Kind::UnixTimestamp {
            if let Some(start) = info.query_execution_start_time() {
                return Ok(ExprSimplifyResult::Simplified(lit(start.timestamp())));
            }
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.is_empty() {
            return Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(
                Utc::now().timestamp(),
            ))));
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let input = &arrays[0];
        let output_text = matches!(self.kind, Kind::FromTimestamp | Kind::FromUnixTime);
        if !output_text {
            if let DataType::Timestamp(unit, _) = input.data_type() {
                let divisor = match unit {
                    TimeUnit::Second => 1,
                    TimeUnit::Millisecond => 1_000,
                    TimeUnit::Microsecond => 1_000_000,
                    TimeUnit::Nanosecond => 1_000_000_000,
                };
                let values = cast(input, &DataType::Int64)?;
                let seconds: Int64Array = values
                    .as_primitive::<Int64Type>()
                    .iter()
                    .map(|value| value.map(|value| value / divisor))
                    .collect();
                return columnar(&args, Arc::new(seconds));
            }
        }

        let naive_timestamp_output =
            output_text && matches!(input.data_type(), DataType::Timestamp(_, None));
        let zone = if naive_timestamp_output {
            "UTC".parse().expect("UTC is a built-in time zone")
        } else {
            session_time_zone(&args.config_options)?
        };
        // Only text input uses a parse pattern. Formatting always uses the supplied output pattern.
        let date_input = matches!(input.data_type(), DataType::Date32 | DataType::Date64);
        let formats = if output_text || !date_input {
            arrays.get(1).map(|array| array.as_string::<i32>())
        } else {
            None
        };
        let (micros, absolute) = match input.data_type() {
            DataType::Date32 | DataType::Date64 => (
                Some(cast(
                    input,
                    &DataType::Timestamp(TimeUnit::Microsecond, None),
                )?),
                false,
            ),
            DataType::Timestamp(_, time_zone) => (
                Some(cast(
                    input,
                    &DataType::Timestamp(TimeUnit::Microsecond, time_zone.clone()),
                )?),
                time_zone.is_some(),
            ),
            _ => (None, false),
        };
        let mut patterns = HashMap::<&str, DatetimePattern>::new();
        let mut strings = StringBuilder::new();
        let mut seconds = Int64Builder::new();
        for row in 0..input.len() {
            if input.is_null(row) || formats.is_some_and(|format| format.is_null(row)) {
                if output_text {
                    strings.append_null();
                } else {
                    seconds.append_null();
                }
                continue;
            }
            let pattern = if let Some(formats) = formats {
                let text = formats.value(row);
                Some(match patterns.entry(text) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry.insert(datetime_pattern(text)?),
                })
            } else {
                None
            };
            let instant = if let Some(micros) = &micros {
                let value = micros.as_primitive::<TimestampMicrosecondType>().value(row);
                DateTime::from_timestamp_micros(value).and_then(|time| {
                    if absolute || naive_timestamp_output {
                        Some(time)
                    } else {
                        local_timestamp(&zone, time.naive_utc(), date_input)
                    }
                })
            } else if self.kind == Kind::FromUnixTime {
                DateTime::from_timestamp(input.as_primitive::<Int64Type>().value(row), 0)
            } else {
                let text = input.as_string::<i32>().value(row);
                if output_text {
                    DateTime::parse_from_rfc3339(text)
                        .ok()
                        .map(|time| time.with_timezone(&Utc))
                        .or_else(|| parse_timestamp(text, "%Y-%m-%d %H:%M:%S%.f", &zone))
                        .or_else(|| parse_timestamp(text, "%Y-%m-%d", &zone))
                } else if let Some(pattern) = &pattern {
                    pattern.parse(text, &zone)
                } else {
                    parse_timestamp(text, DEFAULT_FORMAT, &zone)
                }
            };
            if output_text {
                strings.append_option(
                    instant
                        .zip(pattern)
                        .map(|(instant, pattern)| pattern.format(instant.with_timezone(&zone))),
                );
            } else {
                seconds
                    .append_option(instant.map(|instant| instant.timestamp_micros() / 1_000_000));
            }
        }
        let output: ArrayRef = if output_text {
            Arc::new(strings.finish())
        } else {
            Arc::new(seconds.finish())
        };
        columnar(&args, output)
    }
}

pub(crate) fn session_time_zone_name(options: &ConfigOptions) -> &str {
    options.execution.time_zone.as_deref().unwrap_or("UTC")
}

pub(crate) fn session_time_zone(options: &ConfigOptions) -> Result<Tz> {
    let zone = session_time_zone_name(options);
    zone.parse()
        .map_err(|_| DataFusionError::Execution(format!("Invalid session time zone '{zone}'")))
}

fn columnar(args: &ScalarFunctionArgs, output: ArrayRef) -> Result<ColumnarValue> {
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

pub(crate) fn local_timestamp(
    zone: &Tz,
    time: NaiveDateTime,
    date_start: bool,
) -> Option<DateTime<Utc>> {
    if let Some(local) = zone.from_local_datetime(&time).earliest() {
        return Some(local.with_timezone(&Utc));
    }
    let region = zone.to_string().parse::<chrono_tz::Tz>().ok()?;
    let gap = chrono_tz::GapInfo::new(&time, &region)?;
    if date_start {
        return gap.end.map(|first| first.with_timezone(&Utc));
    }
    // Applying the offset before the gap shifts the local time forward by the gap's duration.
    gap.begin?
        .1
        .fix()
        .from_local_datetime(&time)
        .single()
        .map(|local| local.with_timezone(&Utc))
}

pub(crate) fn parse_sql_timestamp(value: &str, zone: &Tz) -> Result<DateTime<Utc>> {
    match string_to_datetime(zone, value) {
        Ok(timestamp) => Ok(timestamp.with_timezone(&Utc)),
        Err(error) => {
            // A second parse in UTC recovers civil fields from a time that falls in a gap or overlap.
            string_to_datetime(&Utc, value)
                .ok()
                .and_then(|civil| local_timestamp(zone, civil.naive_utc(), false))
                .ok_or_else(|| error.into())
        }
    }
}

fn parse_timestamp(value: &str, format: &str, zone: &Tz) -> Option<DateTime<Utc>> {
    if let Ok(time) = DateTime::parse_from_str(value, format) {
        return Some(time.with_timezone(&Utc));
    }
    let time = NaiveDateTime::parse_from_str(value, format)
        .ok()
        .or_else(|| {
            NaiveDate::parse_from_str(value, format)
                .ok()?
                .and_hms_opt(0, 0, 0)
        })?;
    local_timestamp(zone, time, false)
}

enum PatternPart {
    Chrono(Vec<Item<'static>>),
    Fraction(usize),
}

struct DatetimePattern(Vec<PatternPart>);

impl DatetimePattern {
    fn parse(&self, mut value: &str, zone: &Tz) -> Option<DateTime<Utc>> {
        let mut parsed = Parsed::new();
        for part in &self.0 {
            value = match part {
                PatternPart::Chrono(items) => {
                    parse_and_remainder(&mut parsed, value, items.iter()).ok()?
                }
                PatternPart::Fraction(width) => {
                    let digits = value
                        .bytes()
                        .take(*width)
                        .take_while(u8::is_ascii_digit)
                        .count();
                    let (fraction, remainder) = value.split_at(digits);
                    let fraction: i64 = fraction.parse().ok()?;
                    parsed
                        .set_nanosecond(fraction * 10_i64.pow(9 - digits as u32))
                        .ok()?;
                    remainder
                }
            };
        }
        if !value.is_empty() {
            return None;
        }
        // Spark uses 1970 for a missing year and 2000 as the base for a two-digit year.
        let year = parsed
            .year()
            .unwrap_or_else(|| parsed.year_mod_100().map_or(1970, |year| 2000 + year));
        let date =
            NaiveDate::from_ymd_opt(year, parsed.month().unwrap_or(1), parsed.day().unwrap_or(1))?;
        let hour = parsed.hour_div_12().unwrap_or(0) * 12 + parsed.hour_mod_12().unwrap_or(0);
        let naive = date.and_hms_nano_opt(
            hour,
            parsed.minute().unwrap_or(0),
            parsed.second().unwrap_or(0),
            parsed.nanosecond().unwrap_or(0),
        )?;
        let offset = parsed.offset();
        match offset {
            Some(offset) => FixedOffset::east_opt(offset)?
                .from_local_datetime(&naive)
                .single()
                .map(|date| date.with_timezone(&Utc)),
            None => local_timestamp(zone, naive, false),
        }
    }

    fn format(&self, value: DateTime<Tz>) -> String {
        let mut output = String::new();
        for part in &self.0 {
            match part {
                PatternPart::Chrono(items) => {
                    write!(output, "{}", value.format_with_items(items.iter())).unwrap();
                }
                PatternPart::Fraction(width) => {
                    let fraction =
                        value.nanosecond() % 1_000_000_000 / 10_u32.pow(9 - *width as u32);
                    write!(output, "{fraction:0width$}", width = *width).unwrap();
                }
            }
        }
        output
    }
}

fn push_chrono(parts: &mut Vec<PatternPart>, format: &mut String) -> Result<()> {
    if !format.is_empty() {
        let items = StrftimeItems::new(format)
            .parse_to_owned()
            .map_err(|error| {
                DataFusionError::Execution(format!("Invalid datetime pattern: {error}"))
            })?;
        parts.push(PatternPart::Chrono(items));
        format.clear();
    }
    Ok(())
}

fn datetime_pattern(pattern: &str) -> Result<DatetimePattern> {
    let mut chars = pattern.chars().peekable();
    let mut format = String::with_capacity(pattern.len());
    let mut parts = Vec::new();
    let mut quoted = false;
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            if chars.next_if_eq(&'\'').is_some() {
                format.push('\'');
            } else {
                quoted = !quoted;
            }
        } else if ch == '%' {
            format.push_str("%%");
        } else if quoted || !ch.is_ascii_alphabetic() {
            format.push(ch);
        } else {
            let mut count = 1;
            while chars.next_if_eq(&ch).is_some() {
                count += 1;
            }
            if ch == 'S' && (1..=9).contains(&count) {
                push_chrono(&mut parts, &mut format)?;
                parts.push(PatternPart::Fraction(count));
                continue;
            }
            if ch == 'X' && matches!(count, 2 | 3) {
                push_chrono(&mut parts, &mut format)?;
                let offset = if count == 2 {
                    Fixed::TimezoneOffsetZ
                } else {
                    Fixed::TimezoneOffsetColonZ
                };
                parts.push(PatternPart::Chrono(vec![Item::Fixed(offset)]));
                continue;
            }
            format.push_str(match (ch, count) {
                ('y', 2) => "%y",
                ('y', 4) => "%Y",
                ('M', 1) => "%-m",
                ('M', 2) => "%m",
                ('M', 3) => "%b",
                ('M', 4) => "%B",
                ('d', 1) => "%-d",
                ('d', 2) => "%d",
                ('H', 1) => "%-H",
                ('H', 2) => "%H",
                ('h', 1) => "%-I",
                ('h', 2) => "%I",
                ('m', 1) => "%-M",
                ('m', 2) => "%M",
                ('s', 1) => "%-S",
                ('s', 2) => "%S",
                ('a', 1) => "%p",
                ('Z', 1..=3) | ('x', 2) => "%z",
                ('x', 3) => "%:z",
                _ => {
                    return Err(DataFusionError::Execution(format!(
                        "Unsupported datetime pattern field {ch} (width {count})"
                    )))
                }
            });
        }
    }
    if quoted {
        return Err(DataFusionError::Execution(
            "Unterminated literal in datetime pattern".to_string(),
        ));
    }
    push_chrono(&mut parts, &mut format)?;
    Ok(DatetimePattern(parts))
}
