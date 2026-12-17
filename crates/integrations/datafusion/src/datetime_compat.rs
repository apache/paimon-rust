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

use chrono::format::{
    parse, parse_and_remainder, Fixed, Item, Numeric, Pad, Parsed, StrftimeItems,
};
use chrono::{
    DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone, Timelike, Utc,
};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, Int64Builder, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type, TimeUnit, TimestampMicrosecondType};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    lit, ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;

const DEFAULT_PATTERN: &str = "yyyy-MM-dd HH:mm:ss";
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

        let zone = session_time_zone(&args.config_options)?;
        // Only text input uses a parse pattern. Formatting always uses the supplied output pattern.
        let date_input = matches!(input.data_type(), DataType::Date32 | DataType::Date64);
        let formats = if output_text || !date_input {
            arrays.get(1).map(|array| array.as_string::<i32>())
        } else {
            None
        };
        let default_pattern = (!output_text && !date_input && formats.is_none())
            .then(|| datetime_pattern(DEFAULT_PATTERN))
            .transpose()?;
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
            if input.is_null(row)
                || micros
                    .as_ref()
                    .is_some_and(|timestamps| timestamps.is_null(row))
                || formats.is_some_and(|format| format.is_null(row))
            {
                if output_text {
                    strings.append_null();
                } else {
                    seconds.append_null();
                }
                continue;
            }
            let pattern = if let Some(formats) = formats {
                let text = formats.value(row);
                let pattern = match patterns.entry(text) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry.insert(datetime_pattern(text)?),
                };
                Some(&*pattern)
            } else {
                default_pattern.as_ref()
            };
            let instant = if let Some(micros) = &micros {
                let value = micros.as_primitive::<TimestampMicrosecondType>().value(row);
                DateTime::from_timestamp_micros(value).and_then(|time| {
                    if absolute {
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
                    parse_sql_timestamp(text, &zone).ok()
                } else {
                    pattern.and_then(|pattern| pattern.parse(text, &zone))
                }
            };
            if output_text {
                strings.append_option(
                    instant.zip(pattern).and_then(|(instant, pattern)| {
                        pattern.format(instant.with_timezone(&zone))
                    }),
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
    spark_timestamp(value, zone)
        .ok_or_else(|| DataFusionError::Execution(format!("Invalid timestamp '{value}'")))
}

fn spark_timestamp(value: &str, session_zone: &Tz) -> Option<DateTime<Utc>> {
    let value = value.trim();
    let date_end = value.find([' ', 'T']).unwrap_or(value.len());
    let (date, clock) = if let Some(clock) = value.strip_prefix('T') {
        (None, clock)
    } else if value[..date_end].contains(':') {
        (None, value)
    } else {
        let year = value[..date_end]
            .trim_start_matches(['+', '-'])
            .split('-')
            .next()?;
        if year.len() > 6 {
            return None;
        }
        let date = parse_spark_date(value)?;
        if date_end == value.len() {
            return local_timestamp(session_zone, date.and_time(NaiveTime::MIN), false);
        }
        (Some(date), &value[date_end + 1..])
    };
    let (time, text_zone) = parse_spark_clock(clock)?;
    let text_zone = spark_zone_id(text_zone.trim());
    let offset_id = ["UTC", "GMT", "UT"]
        .into_iter()
        .find_map(|prefix| text_zone.strip_prefix(prefix))
        .unwrap_or(text_zone);
    if offset_id.starts_with(['+', '-']) {
        let offset = numeric_zone(offset_id)?;
        let date = date.unwrap_or_else(|| Utc::now().with_timezone(&offset).date_naive());
        return offset
            .from_local_datetime(&date.and_time(time))
            .single()
            .map(|timestamp| timestamp.with_timezone(&Utc));
    }
    let zone = if text_zone.is_empty() {
        *session_zone
    } else {
        text_zone.parse::<Tz>().ok()?
    };
    let date = date.unwrap_or_else(|| Utc::now().with_timezone(&zone).date_naive());
    local_timestamp(&zone, date.and_time(time), false)
}

fn parse_spark_clock(value: &str) -> Option<(NaiveTime, &str)> {
    let (hours, value) = clock_digits(value)?;
    let Some(value) = value.strip_prefix(':') else {
        return value
            .is_empty()
            .then_some((NaiveTime::from_hms_opt(hours, 0, 0)?, value));
    };
    let (minutes, value) = clock_digits(value)?;
    let Some(value) = value.strip_prefix(':') else {
        return value
            .is_empty()
            .then_some((NaiveTime::from_hms_opt(hours, minutes, 0)?, value));
    };
    let (seconds, mut rest) = clock_digits(value)?;
    let mut micros = 0;
    if let Some(fraction) = rest.strip_prefix('.') {
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        let used = digits.min(6);
        micros = decimal_field(&fraction[..used], 1, 6).unwrap_or_default()
            * 10_u32.pow(6 - used as u32);
        rest = &fraction[digits..];
    }
    Some((
        NaiveTime::from_hms_micro_opt(hours, minutes, seconds, micros)?,
        rest,
    ))
}

fn clock_digits(value: &str) -> Option<(u32, &str)> {
    let digits = value.bytes().take_while(u8::is_ascii_digit).count();
    let (number, rest) = value.split_at(digits);
    Some((decimal_field(number, 1, 2)?, rest))
}

fn spark_zone_id(value: &str) -> &str {
    // Spark recognizes Java's legacy short IDs in timestamp strings.
    match value {
        "Z" | "UT" => "UTC",
        "ACT" => "Australia/Darwin",
        "AET" => "Australia/Sydney",
        "AGT" => "America/Argentina/Buenos_Aires",
        "ART" => "Africa/Cairo",
        "AST" => "America/Anchorage",
        "BET" => "America/Sao_Paulo",
        "BST" => "Asia/Dhaka",
        "CAT" => "Africa/Harare",
        "CNT" => "America/St_Johns",
        "CST" => "America/Chicago",
        "CTT" => "Asia/Shanghai",
        "EAT" => "Africa/Addis_Ababa",
        "ECT" => "Europe/Paris",
        "EST" => "-05:00",
        "HST" => "-10:00",
        "IET" => "America/Indiana/Indianapolis",
        "IST" => "Asia/Kolkata",
        "JST" => "Asia/Tokyo",
        "MIT" => "Pacific/Apia",
        "MST" => "-07:00",
        "NET" => "Asia/Yerevan",
        "NST" => "Pacific/Auckland",
        "PLT" => "Asia/Karachi",
        "PNT" => "America/Phoenix",
        "PRT" => "America/Puerto_Rico",
        "PST" => "America/Los_Angeles",
        "SST" => "Pacific/Guadalcanal",
        "VST" => "Asia/Ho_Chi_Minh",
        _ => value,
    }
}

fn numeric_zone(value: &str) -> Option<FixedOffset> {
    let (sign, value) = if let Some(value) = value.strip_prefix('-') {
        (-1, value)
    } else {
        (1, value.strip_prefix('+')?)
    };
    let (hours, minutes, seconds) = if let Some((hours, rest)) = value.split_once(':') {
        let (minutes, seconds) = if let Some((minutes, seconds)) = rest.split_once(':') {
            (decimal_field(minutes, 2, 2)?, decimal_field(seconds, 2, 2)?)
        } else {
            (decimal_field(rest, 1, 2)?, 0)
        };
        (decimal_field(hours, 1, 2)?, minutes, seconds)
    } else {
        match value.len() {
            1 | 2 => (decimal_field(value, 1, 2)?, 0, 0),
            4 => (
                decimal_field(value.get(..2)?, 2, 2)?,
                decimal_field(value.get(2..)?, 2, 2)?,
                0,
            ),
            6 => (
                decimal_field(value.get(..2)?, 2, 2)?,
                decimal_field(value.get(2..4)?, 2, 2)?,
                decimal_field(value.get(4..)?, 2, 2)?,
            ),
            _ => return None,
        }
    };
    checked_offset(sign, hours, minutes, seconds)
}

fn checked_offset(sign: i32, hours: u32, minutes: u32, seconds: u32) -> Option<FixedOffset> {
    let offset = hours * 3600 + minutes * 60 + seconds;
    if minutes >= 60 || seconds >= 60 || offset > 18 * 3600 {
        return None;
    }
    FixedOffset::east_opt(sign * offset as i32)
}

pub(crate) fn parse_spark_date(value: &str) -> Option<NaiveDate> {
    let value = value.trim();
    let end = value.find([' ', 'T']).unwrap_or(value.len());
    let date = &value[..end];
    let negative = date.starts_with('-');
    let mut fields = date.strip_prefix(['-', '+']).unwrap_or(date).split('-');
    let year = decimal_field(fields.next()?, 4, 7)? as i32;
    let month = fields
        .next()
        .map_or(Some(1), |part| decimal_field(part, 1, 2))?;
    let day = fields.next();
    if fields.next().is_some() || (end < value.len() && day.is_none()) {
        return None;
    }
    let day = day.map_or(Some(1), |part| decimal_field(part, 1, 2))?;
    NaiveDate::from_ymd_opt(if negative { -year } else { year }, month, day)
}

fn decimal_field(text: &str, min: usize, max: usize) -> Option<u32> {
    if !(min..=max).contains(&text.len()) || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn parse_chrono_items<'a>(
    parsed: &mut Parsed,
    mut value: &'a str,
    items: &[Item<'static>],
) -> Option<&'a str> {
    for (index, item) in items.iter().enumerate() {
        value = match item {
            Item::Numeric(field, pad) => {
                // Chrono's parser ignores padding. Spark requires the width in the pattern.
                parse_numeric_item(parsed, value, field, pad, &items[index + 1..], item)?
            }
            Item::Literal(literal) => strip_pattern_literal(value, literal)?,
            Item::OwnedLiteral(literal) => strip_pattern_literal(value, literal)?,
            Item::Space(space) => value.strip_prefix(*space)?,
            Item::OwnedSpace(space) => value.strip_prefix(space.as_ref())?,
            Item::Fixed(Fixed::LongMonthName) => {
                let rest = parse_and_remainder(parsed, value, std::iter::once(item)).ok()?;
                let month = chrono::Month::try_from(parsed.month()? as u8).ok()?;
                if value.len() - rest.len() != month.name().len() {
                    return None;
                }
                rest
            }
            _ => parse_and_remainder(parsed, value, std::iter::once(item)).ok()?,
        };
    }
    Some(value)
}

fn parse_numeric_item<'a>(
    parsed: &mut Parsed,
    value: &'a str,
    field: &Numeric,
    pad: &Pad,
    following: &[Item<'static>],
    item: &Item<'static>,
) -> Option<&'a str> {
    let is_year = *field == Numeric::Year;
    let sign = usize::from(is_year && value.starts_with(['+', '-']));
    let min = if is_year {
        4 + usize::from(value.starts_with('+'))
    } else if *pad == Pad::Zero {
        2
    } else {
        1
    };
    let count = if is_year || *pad == Pad::None {
        // Adjacent fixed-width fields reserve their digits before a variable-width field parses.
        let reserved = following
            .iter()
            .take_while(
                |item| matches!(item, Item::Numeric(field, Pad::Zero) if *field != Numeric::Year),
            )
            .count()
            * 2;
        let run = value
            .bytes()
            .skip(sign)
            .take_while(u8::is_ascii_digit)
            .count();
        run.saturating_sub(reserved).min(19)
    } else {
        2
    };
    if count < min || (is_year && sign == 0 && count != 4) {
        return None;
    }
    let (number, rest) = value.split_at_checked(count + sign)?;
    if !number.as_bytes()[sign..].iter().all(u8::is_ascii_digit) {
        return None;
    }
    let number = if *pad == Pad::None {
        // A one-letter field can consume leading zeroes beyond Chrono's intrinsic width.
        let trimmed = number.trim_start_matches('0');
        if trimmed.is_empty() {
            "0"
        } else {
            trimmed
        }
    } else {
        number
    };
    parse(parsed, number, std::iter::once(item)).ok()?;
    Some(rest)
}

fn strip_pattern_literal<'a>(value: &'a str, literal: &str) -> Option<&'a str> {
    let (prefix, rest) = value.split_at_checked(literal.len())?;
    prefix.eq_ignore_ascii_case(literal).then_some(rest)
}

struct OffsetPattern {
    width: usize,
    zero_is_z: bool,
}

impl OffsetPattern {
    fn parse<'a>(&self, parsed: &mut Parsed, value: &'a str) -> Option<&'a str> {
        if self.zero_is_z && value.starts_with(['Z', 'z']) {
            parsed.set_offset(0).ok()?;
            return Some(&value[1..]);
        }
        let sign = match value.as_bytes().first()? {
            b'+' => 1,
            b'-' => -1,
            _ => return None,
        };
        let (hours, rest) = offset_digits(value.get(1..)?)?;
        let separator = self.separator();
        let (minutes, rest) = if self.width == 1 {
            offset_digits(rest).unwrap_or((0, rest))
        } else {
            offset_digits(rest.strip_prefix(separator)?)?
        };
        let (seconds, rest) = if self.width >= 4 {
            rest.strip_prefix(separator)
                .and_then(offset_digits)
                .unwrap_or((0, rest))
        } else {
            (0, rest)
        };
        let offset = checked_offset(sign, hours, minutes, seconds)?;
        parsed
            .set_offset(i64::from(offset.local_minus_utc()))
            .ok()?;
        Some(rest)
    }

    fn format(&self, output: &mut String, offset: i32) {
        let magnitude = offset.unsigned_abs();
        let hours = magnitude / 3600;
        let minutes = magnitude / 60 % 60;
        let seconds = if self.width >= 4 { magnitude % 60 } else { 0 };
        if self.zero_is_z && hours == 0 && minutes == 0 && seconds == 0 {
            output.push('Z');
            return;
        }
        let sign = if offset < 0 && hours + minutes + seconds != 0 {
            '-'
        } else {
            '+'
        };
        write!(output, "{sign}{hours:02}").unwrap();
        let separator = self.separator();
        if self.width != 1 || minutes != 0 {
            write!(output, "{separator}{minutes:02}").unwrap();
        }
        if seconds != 0 {
            write!(output, "{separator}{seconds:02}").unwrap();
        }
    }

    fn separator(&self) -> &'static str {
        if matches!(self.width, 3 | 5) {
            ":"
        } else {
            ""
        }
    }
}

fn offset_digits(value: &str) -> Option<(u32, &str)> {
    let (digits, rest) = value.split_at_checked(2)?;
    Some((decimal_field(digits, 2, 2)?, rest))
}

enum PatternPart {
    Chrono(Vec<Item<'static>>),
    Fraction(usize),
    Offset(OffsetPattern),
    OptionalStart { after: usize },
    OptionalEnd,
}

struct DatetimePattern(Vec<PatternPart>);

impl DatetimePattern {
    fn parse(&self, mut value: &str, zone: &Tz) -> Option<DateTime<Utc>> {
        let mut parsed = Parsed::new();
        let mut optional = Vec::new();
        let mut index = 0;
        while let Some(part) = self.0.get(index) {
            index += 1;
            let rest = match part {
                PatternPart::Chrono(items) => parse_chrono_items(&mut parsed, value, items),
                PatternPart::Fraction(width) => parse_fraction(&mut parsed, value, *width),
                PatternPart::Offset(pattern) => pattern.parse(&mut parsed, value),
                PatternPart::OptionalStart { after } => {
                    optional.push((*after, value, parsed.clone()));
                    continue;
                }
                PatternPart::OptionalEnd => {
                    optional.pop();
                    continue;
                }
            };
            if let Some(rest) = rest {
                value = rest;
            } else {
                (index, value, parsed) = optional.pop()?;
            }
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

    fn format(&self, value: DateTime<Tz>) -> Option<String> {
        value.naive_utc().checked_add_offset(value.offset().fix())?;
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
                PatternPart::Offset(pattern) => {
                    pattern.format(&mut output, value.offset().fix().local_minus_utc());
                }
                PatternPart::OptionalStart { .. } | PatternPart::OptionalEnd => {}
            }
        }
        Some(output)
    }
}

fn parse_fraction<'a>(parsed: &mut Parsed, value: &'a str, width: usize) -> Option<&'a str> {
    let digits = value
        .bytes()
        .take(width)
        .take_while(u8::is_ascii_digit)
        .count();
    let (fraction, remainder) = value.split_at(digits);
    let fraction: i64 = fraction.parse().ok()?;
    parsed
        .set_nanosecond(fraction * 10_i64.pow(9 - digits as u32))
        .ok()?;
    Some(remainder)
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
    let mut optional = Vec::new();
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
        } else if !quoted && matches!(ch, '[' | ']') {
            push_chrono(&mut parts, &mut format)?;
            if ch == '[' {
                optional.push(parts.len());
                parts.push(PatternPart::OptionalStart { after: 0 });
            } else {
                let start = optional.pop().ok_or_else(|| {
                    DataFusionError::Execution("Unmatched ']' in datetime pattern".to_string())
                })?;
                parts.push(PatternPart::OptionalEnd);
                parts[start] = PatternPart::OptionalStart { after: parts.len() };
            }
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
            if let Some((width, zero_is_z)) = match (ch, count) {
                ('X' | 'x', 1..=5) => Some((count, ch == 'X')),
                ('Z', 1..=3) => Some((2, false)),
                ('Z', 5) => Some((5, true)),
                _ => None,
            } {
                push_chrono(&mut parts, &mut format)?;
                parts.push(PatternPart::Offset(OffsetPattern { width, zero_is_z }));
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
    while let Some(start) = optional.pop() {
        parts.push(PatternPart::OptionalEnd);
        parts[start] = PatternPart::OptionalStart { after: parts.len() };
    }
    Ok(DatetimePattern(parts))
}
