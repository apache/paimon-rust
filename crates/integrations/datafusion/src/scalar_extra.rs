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

use chrono::{DateTime, Datelike, Months, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder, Int64Array, Int64Builder, NullArray,
    StringArray, StringBuilder, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, FieldRef, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use regex::{Regex, RegexBuilder};
use std::{collections::HashMap, sync::Arc};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Assert,
    Conv,
    DateDiff,
    TimestampDiff,
    ConvertTz,
    Like,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Extra {
    kind: Kind,
    signature: Signature,
}
fn error(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Execution(message.into())
}
pub(crate) fn register(ctx: &SessionContext) {
    for kind in [
        Kind::Assert,
        Kind::Conv,
        Kind::DateDiff,
        Kind::TimestampDiff,
        Kind::ConvertTz,
        Kind::Like,
    ] {
        ctx.register_udf(ScalarUDF::from(Extra {
            kind,
            signature: Signature::user_defined(if kind == Kind::TimestampDiff {
                Volatility::Stable
            } else {
                Volatility::Immutable
            }),
        }));
    }
}

pub(crate) fn is_timestampdiff(function: &ScalarUDF) -> bool {
    function
        .inner()
        .downcast_ref::<Extra>()
        .is_some_and(|function| function.kind == Kind::TimestampDiff)
}

fn result(args: &ScalarFunctionArgs, array: ArrayRef) -> Result<ColumnarValue> {
    if args
        .args
        .iter()
        .all(|a| matches!(a, ColumnarValue::Scalar(_)))
    {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            array.as_ref(),
            0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}
impl ScalarUDFImpl for Extra {
    fn name(&self) -> &str {
        match self.kind {
            Kind::Assert => "assert_true",
            Kind::Conv => "conv",
            Kind::DateDiff => "date_diff",
            Kind::TimestampDiff => "timestampdiff",
            Kind::ConvertTz => "convert_tz",
            Kind::Like => "__paimon_like",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(match (self.kind, types.len()) {
            (Kind::Assert, 1 | 2) => {
                if !matches!(types[0], DataType::Boolean | DataType::Null) {
                    return Err(DataFusionError::Plan(
                        "assert_true requires a boolean condition".into(),
                    ));
                }
                let mut out = vec![DataType::Boolean];
                if types.len() == 2 {
                    out.push(DataType::Utf8);
                }
                out
            }
            (Kind::Conv, 3) => vec![DataType::Utf8, DataType::Int64, DataType::Int64],
            (Kind::DateDiff, 2) => {
                let fields = types
                    .iter()
                    .map(|ty| Arc::new(Field::new("arg", ty.clone(), true)))
                    .collect::<Vec<_>>();
                fields_with_udf(
                    &fields,
                    datafusion_spark::function::datetime::date_diff().as_ref(),
                )?
                .iter()
                .map(|field| field.data_type().clone())
                .collect()
            }
            (Kind::DateDiff, 3) => vec![
                DataType::Utf8,
                DataType::Timestamp(TimeUnit::Microsecond, None),
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ],
            (Kind::TimestampDiff, 3) => vec![
                DataType::Utf8,
                timestamp_diff_operand_type(&types[1]),
                timestamp_diff_operand_type(&types[2]),
            ],
            (Kind::ConvertTz, 3) => {
                if matches!(types[0], DataType::Timestamp(_, Some(_))) {
                    return Err(DataFusionError::Plan(
                        "convert_tz expects a timezone-less datetime".into(),
                    ));
                }
                vec![DataType::Utf8; 3]
            }
            (Kind::Like, 4) => vec![
                DataType::Utf8,
                DataType::Utf8,
                DataType::Utf8,
                DataType::Boolean,
            ],
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "Invalid {} argument count",
                    self.name()
                )))
            }
        })
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(match self.kind {
            Kind::Assert => DataType::Null,
            Kind::Conv => DataType::Utf8,
            Kind::DateDiff if types.len() == 2 => DataType::Int32,
            Kind::DateDiff | Kind::TimestampDiff => DataType::Int64,
            Kind::ConvertTz => DataType::Timestamp(TimeUnit::Microsecond, None),
            Kind::Like => DataType::Boolean,
        })
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if self.kind == Kind::DateDiff && args.arg_fields.len() == 2 {
            return datafusion_spark::function::datetime::date_diff()
                .inner()
                .return_field_from_args(args);
        }
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&types)?,
            true,
        )))
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if self.kind == Kind::DateDiff && args.len() == 2 {
            datafusion_spark::function::datetime::date_diff()
                .inner()
                .simplify(args, info)
        } else {
            Ok(ExprSimplifyResult::Original(args))
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.kind == Kind::DateDiff && args.args.len() == 2 {
            return datafusion_spark::function::datetime::date_diff().invoke_with_args(args);
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let len = arrays[0].len();
        let out: ArrayRef = match self.kind {
            Kind::Assert => {
                let condition = arrays[0].as_any().downcast_ref::<BooleanArray>().unwrap();
                for row in 0..len {
                    if condition.is_null(row) || !condition.value(row) {
                        let message = arrays
                            .get(1)
                            .filter(|a| !a.is_null(row))
                            .map(|a| a.as_any().downcast_ref::<StringArray>().unwrap().value(row))
                            .unwrap_or("assertion failed");
                        return Err(error(message));
                    }
                }
                Arc::new(NullArray::new(len))
            }
            Kind::Conv => {
                let input = arrays[0].as_any().downcast_ref::<StringArray>().unwrap();
                let from = arrays[1].as_any().downcast_ref::<Int64Array>().unwrap();
                let to = arrays[2].as_any().downcast_ref::<Int64Array>().unwrap();
                let mut output = StringBuilder::new();
                for row in 0..len {
                    if arrays.iter().any(|a| a.is_null(row)) {
                        output.append_null();
                        continue;
                    }
                    match conv(input.value(row), from.value(row), to.value(row)) {
                        Some(v) => output.append_value(v),
                        None => output.append_null(),
                    }
                }
                Arc::new(output.finish())
            }
            Kind::DateDiff | Kind::TimestampDiff => {
                let mut output = Int64Builder::new();
                let unit = arrays[0].as_any().downcast_ref::<StringArray>().unwrap();
                let zone = (self.kind == Kind::TimestampDiff)
                    .then(|| crate::datetime_compat::session_time_zone(&args.config_options))
                    .transpose()?;
                for row in 0..len {
                    if arrays.iter().any(|a| a.is_null(row)) {
                        output.append_null();
                        continue;
                    }
                    output.append_value(date_diff(
                        unit.value(row),
                        civil_timestamp_micros(arrays[1].as_ref(), row, zone.as_ref())?,
                        civil_timestamp_micros(arrays[2].as_ref(), row, zone.as_ref())?,
                        self.kind == Kind::DateDiff,
                    )?);
                }
                Arc::new(output.finish())
            }
            Kind::ConvertTz => {
                let input = arrays[0].as_any().downcast_ref::<StringArray>().unwrap();
                let from = arrays[1].as_any().downcast_ref::<StringArray>().unwrap();
                let to = arrays[2].as_any().downcast_ref::<StringArray>().unwrap();
                let values = (0..len)
                    .map(|row| {
                        if arrays.iter().any(|a| a.is_null(row)) {
                            return None;
                        }
                        convert_tz(input.value(row), from.value(row), to.value(row))
                    })
                    .collect::<Vec<_>>();
                Arc::new(TimestampMicrosecondArray::from(values))
            }
            Kind::Like => {
                let input = arrays[0].as_any().downcast_ref::<StringArray>().unwrap();
                let pattern = arrays[1].as_any().downcast_ref::<StringArray>().unwrap();
                let escape = arrays[2].as_any().downcast_ref::<StringArray>().unwrap();
                let insensitive = arrays[3].as_any().downcast_ref::<BooleanArray>().unwrap();
                let mut cache: HashMap<(String, String, bool), Regex> = HashMap::new();
                let mut output = BooleanBuilder::new();
                for row in 0..len {
                    if arrays.iter().any(|a| a.is_null(row)) {
                        output.append_null();
                        continue;
                    }
                    let key = (
                        pattern.value(row).to_string(),
                        escape.value(row).to_string(),
                        insensitive.value(row),
                    );
                    if !cache.contains_key(&key) {
                        cache.insert(key.clone(), like_regex(&key.0, &key.1, key.2)?);
                    }
                    output.append_value(cache[&key].is_match(input.value(row)));
                }
                Arc::new(output.finish())
            }
        };
        result(&args, out)
    }
}
fn conv(input: &str, from: i64, to: i64) -> Option<String> {
    let base = to.checked_abs()?;
    if !(2..=36).contains(&from) || !(2..=36).contains(&base) {
        return None;
    }
    let input = input.trim_start();
    let negative = input.starts_with('-');
    let digits = input.strip_prefix(['-', '+']).unwrap_or(input);
    let mut bits = 0u64;
    for c in digits.chars() {
        let Some(d) = c.to_digit(from as u32) else {
            break;
        };
        bits = bits.saturating_mul(from as u64).saturating_add(d as u64);
    }
    if negative {
        bits = bits.wrapping_neg();
    }
    let negative = to < 0 && (bits as i64) < 0;
    let mut number = if negative {
        (bits as i64).unsigned_abs()
    } else {
        bits
    };
    let mut result = Vec::new();
    loop {
        result.push(b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"[(number % base as u64) as usize]);
        number /= base as u64;
        if number == 0 {
            break;
        }
    }
    if negative {
        result.push(b'-');
    }
    result.reverse();
    String::from_utf8(result).ok()
}
fn timestamp_diff_operand_type(ty: &DataType) -> DataType {
    match ty {
        DataType::Timestamp(_, zone) => DataType::Timestamp(TimeUnit::Microsecond, zone.clone()),
        DataType::Dictionary(_, value) => timestamp_diff_operand_type(value),
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
        DataType::Date32 | DataType::Date64 => DataType::Date32,
        _ => DataType::Timestamp(TimeUnit::Microsecond, None),
    }
}

fn civil_timestamp_micros(array: &dyn Array, row: usize, zone: Option<&Tz>) -> Result<i64> {
    use crate::datetime_compat::{local_timestamp, parse_sql_timestamp};

    let timestamp_value = || {
        array
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(row)
    };
    let Some(zone) = zone else {
        return Ok(timestamp_value());
    };
    let out_of_range = || error("timestampdiff timestamp out of range");
    let instant = match array.data_type() {
        DataType::Utf8 => parse_sql_timestamp(array.as_string::<i32>().value(row), zone)?,
        DataType::Date32 => {
            let date = Date32Type::to_naive_date_opt(array.as_primitive::<Date32Type>().value(row))
                .ok_or_else(out_of_range)?;
            local_timestamp(zone, date.and_time(NaiveTime::MIN), true).ok_or_else(out_of_range)?
        }
        DataType::Timestamp(_, time_zone) => {
            let time =
                DateTime::from_timestamp_micros(timestamp_value()).ok_or_else(out_of_range)?;
            if time_zone.is_some() {
                time
            } else {
                local_timestamp(zone, time.naive_utc(), false).ok_or_else(out_of_range)?
            }
        }
        ty => return Err(error(format!("timestampdiff cannot compare {ty}"))),
    };
    let offset = zone.offset_from_utc_datetime(&instant.naive_utc()).fix();
    instant
        .timestamp_micros()
        .checked_add(i64::from(offset.local_minus_utc()) * 1_000_000)
        .ok_or_else(out_of_range)
}

fn fixed_time_unit_micros(unit: &str) -> Option<i128> {
    match unit {
        "microsecond" => Some(1),
        "millisecond" => Some(1_000),
        "second" => Some(1_000_000),
        "minute" => Some(60_000_000),
        "hour" => Some(3_600_000_000),
        "day" => Some(86_400_000_000),
        "week" => Some(604_800_000_000),
        _ => None,
    }
}

pub(crate) fn is_timestampdiff_unit(unit: &str) -> bool {
    let unit = unit.to_ascii_lowercase();
    let unit = unit.trim_end_matches('s');
    fixed_time_unit_micros(unit).is_some() || matches!(unit, "month" | "quarter" | "year")
}

fn date_diff(unit: &str, start: i64, end: i64, clamp_month_end: bool) -> Result<i64> {
    let lowercase = unit.to_ascii_lowercase();
    let normalized = lowercase.trim_end_matches('s');
    if let Some(divisor) = fixed_time_unit_micros(normalized) {
        let duration = i128::from(end) - i128::from(start);
        return i64::try_from(duration / divisor).map_err(|_| error("date_diff overflow"));
    }
    let start = chrono::DateTime::from_timestamp_micros(start)
        .ok_or_else(|| error("date_diff timestamp out of range"))?
        .naive_utc();
    let end = chrono::DateTime::from_timestamp_micros(end)
        .ok_or_else(|| error("date_diff timestamp out of range"))?
        .naive_utc();
    let months = if clamp_month_end {
        let (earlier, later, sign) = if start <= end {
            (start, end, 1)
        } else {
            (end, start, -1)
        };
        let months = month_number(later.date()) - month_number(earlier.date());
        let candidate = earlier
            .checked_add_months(Months::new(
                u32::try_from(months).map_err(|_| error("date_diff calendar overflow"))?,
            ))
            .ok_or_else(|| error("date_diff calendar overflow"))?;
        (months - i64::from(candidate > later)) * sign
    } else {
        let start_date = start.date();
        let end_date = end.date();
        // Spark uses LocalDateTime.until, which adjusts the end date before counting months.
        let end_date = if end_date > start_date && end.time() < start.time() {
            end_date.pred_opt()
        } else if end_date < start_date && end.time() > start.time() {
            end_date.succ_opt()
        } else {
            Some(end_date)
        }
        .ok_or_else(|| error("timestampdiff calendar overflow"))?;
        let months = month_number(end_date) - month_number(start_date);
        (months * 32 + i64::from(end_date.day()) - i64::from(start_date.day())) / 32
    };
    match normalized {
        "month" => Ok(months),
        "quarter" => Ok(months / 3),
        "year" => Ok(months / 12),
        _ => Err(error(format!("Unsupported date_diff unit: {unit}"))),
    }
}

fn month_number(date: NaiveDate) -> i64 {
    i64::from(date.year()) * 12 + i64::from(date.month0())
}
fn convert_tz(input: &str, from: &str, to: &str) -> Option<i64> {
    let value = NaiveDateTime::parse_from_str(input, "%Y-%m-%d %H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(input, "%Y-%m-%dT%H:%M:%S%.f"))
        .ok()
        .or_else(|| {
            NaiveDate::parse_from_str(input, "%Y-%m-%d")
                .ok()?
                .and_hms_opt(0, 0, 0)
        })?;
    let from = timezone(from)?;
    let to = timezone(to)?;
    Some(
        from.from_local_datetime(&value)
            .single()?
            .with_timezone(&to)
            .naive_local()
            .and_utc()
            .timestamp_micros(),
    )
}
fn timezone(zone: &str) -> Option<Tz> {
    if let Some(offset) = zone.strip_prefix(['+', '-']) {
        let digits = match offset.as_bytes() {
            [h1, h2] => [*h1, *h2, b'0', b'0'],
            [h1, h2, m1, m2] | [h1, h2, b':', m1, m2] => [*h1, *h2, *m1, *m2],
            _ => return None,
        };
        // Arrow validates the total offset, but accepts minute fields such as 60.
        if !digits.iter().all(u8::is_ascii_digit)
            || (digits[0] - b'0') * 10 + digits[1] - b'0' >= 24
            || (digits[2] - b'0') * 10 + digits[3] - b'0' >= 60
        {
            return None;
        }
    }
    zone.parse().ok()
}
fn like_regex(pattern: &str, escape: &str, insensitive: bool) -> Result<Regex> {
    let mut esc = escape.chars();
    let escape = esc.next().ok_or_else(|| error("Empty LIKE escape"))?;
    if esc.next().is_some() {
        return Err(error("LIKE escape must be one character"));
    }
    let mut chars = pattern.chars();
    let mut regex = String::from("\\A");
    while let Some(c) = chars.next() {
        if c == escape {
            let next = chars
                .next()
                .ok_or_else(|| error("LIKE pattern ends with its escape character"))?;
            regex.push_str(&regex::escape(&next.to_string()));
        } else {
            match c {
                '%' => regex.push_str(".*"),
                '_' => regex.push('.'),
                _ => regex.push_str(&regex::escape(&c.to_string())),
            }
        }
    }
    regex.push_str("\\z");
    RegexBuilder::new(&regex)
        .case_insensitive(insensitive)
        .dot_matches_new_line(true)
        .build()
        .map_err(|e| error(e.to_string()))
}
