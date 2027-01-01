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

use crate::error::to_py_err;
use arrow::datatypes::{i256, DataType as ArrowType, TimeUnit};
use paimon::spec::{
    DataField, DataType, Datum, DecimalType, Predicate, PredicateBuilder, TableSchema,
};
use pyo3::exceptions::{PyAttributeError, PyNotImplementedError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDateTime, PyDict, PyInt, PyList, PyString, PyTime, PyTzInfo,
};
use pyo3::types::{PyType, PyTzInfoAccess};

/// Convert a single Python literal into a typed [`Datum`] driven by the target
/// [`DataType`].
///
/// Conversion is strictly DataType-driven (never inferred from the Python type):
/// the field's declared type decides how the literal is interpreted and validated.
///
/// Rules:
/// - `Boolean` accepts only a Python `bool`.
/// - Integer types (`TinyInt`/`SmallInt`/`Int`/`BigInt`) reject Python `bool`
///   (which is an `int` subclass) and enforce the target range.
/// - `Float`/`Double` accept Python `int` or `float` but reject `bool`.
/// - `Char`/`VarChar` accept only a Python `str` (no implicit stringification).
/// - `Date` accepts only a `datetime.date` that is not a `datetime.datetime`
///   (accepting the subclass would silently drop the time-of-day part).
/// - `Time` accepts only a naive `datetime.time` with whole-millisecond
///   microseconds (`Datum::Time` carries millis-of-day; sub-millisecond values
///   would be silently truncated).
/// - `Timestamp` accepts only a naive `datetime.datetime` (the type is
///   timezone-less); `LocalZonedTimestamp` accepts only a timezone-aware one
///   (converted to UTC). This mirrors the DataFusion pushdown path, which
///   refuses zoned literals for TIMESTAMP and naive ones for TIMESTAMP_LTZ.
/// - `Decimal` accepts a `decimal.Decimal` or an `int`, rescaled losslessly to
///   the column's scale; anything needing rounding, exceeding the column's
///   precision, non-finite, or a binary `float` is rejected.
/// - `Binary`/`VarBinary`/`Blob` accept Python `bytes` or `bytearray`, copied without
///   decoding or changing their length.
/// - Complex types are not supported yet and raise
///   `NotImplementedError`.
///
/// Errors:
/// - `ValueError` for type mismatches, out-of-range integers, zoned/naive
///   timestamp mismatches, and lossy decimal/time conversions.
/// - `NotImplementedError` for unsupported field types (message names the type).
pub(crate) fn py_to_datum(value: &Bound<'_, PyAny>, data_type: &DataType) -> PyResult<Datum> {
    match data_type {
        DataType::Boolean(_) => {
            let b = value
                .cast::<PyBool>()
                .map_err(|_| PyValueError::new_err("expected a bool literal for Boolean field"))?;
            Ok(Datum::Bool(b.is_true()))
        }
        DataType::TinyInt(_) => int_datum(value, i8::MIN as i64, i8::MAX as i64, |v| {
            Datum::TinyInt(v as i8)
        }),
        DataType::SmallInt(_) => int_datum(value, i16::MIN as i64, i16::MAX as i64, |v| {
            Datum::SmallInt(v as i16)
        }),
        DataType::Int(_) => int_datum(value, i32::MIN as i64, i32::MAX as i64, |v| {
            Datum::Int(v as i32)
        }),
        DataType::BigInt(_) => int_datum(value, i64::MIN, i64::MAX, Datum::Long),
        DataType::Float(_) => Ok(Datum::Float(float_val(value)? as f32)),
        DataType::Double(_) => Ok(Datum::Double(float_val(value)?)),
        DataType::Char(_) | DataType::VarChar(_) => {
            let s = value
                .cast::<PyString>()
                .map_err(|_| PyValueError::new_err("expected a str literal for String field"))?;
            Ok(Datum::String(s.to_str()?.to_string()))
        }
        DataType::Binary(_) | DataType::VarBinary(_) | DataType::Blob(_) => {
            let bytes = if let Ok(bytes) = value.cast::<PyBytes>() {
                bytes.as_bytes().to_vec()
            } else if let Ok(bytes) = value.cast::<PyByteArray>() {
                bytes.to_vec()
            } else {
                return Err(PyValueError::new_err(
                    "expected a bytes or bytearray literal for Binary field",
                ));
            };
            Ok(Datum::Bytes(bytes))
        }
        DataType::Date(_) => date_datum(value),
        DataType::Time(_) => time_datum(value),
        DataType::Timestamp(_) => timestamp_datum(value),
        DataType::LocalZonedTimestamp(_) => local_zoned_timestamp_datum(value),
        DataType::Decimal(dec) => decimal_datum(value, dec),
        other => Err(PyNotImplementedError::new_err(format!(
            "literal conversion for type {other:?} is not supported yet"
        ))),
    }
}

/// Extract an integer literal, rejecting Python `bool` (an `int` subclass) and
/// enforcing the inclusive `[lo, hi]` range before building the `Datum`.
fn int_datum(
    value: &Bound<'_, PyAny>,
    lo: i64,
    hi: i64,
    make: impl Fn(i64) -> Datum,
) -> PyResult<Datum> {
    if value.is_instance_of::<PyBool>() {
        return Err(PyValueError::new_err("bool is not a valid integer literal"));
    }
    let v: i64 = value
        .extract()
        .map_err(|_| PyValueError::new_err("expected an int literal"))?;
    if v < lo || v > hi {
        return Err(PyValueError::new_err(format!(
            "integer literal {v} out of range [{lo}, {hi}]"
        )));
    }
    Ok(make(v))
}

/// Extract a floating-point literal from a Python `int` or `float`, rejecting
/// `bool`.
fn float_val(value: &Bound<'_, PyAny>) -> PyResult<f64> {
    if value.is_instance_of::<PyBool>() {
        return Err(PyValueError::new_err("bool is not a valid float literal"));
    }
    value
        .extract::<f64>()
        .map_err(|_| PyValueError::new_err("expected a numeric literal"))
}

/// Convert a `datetime.date` into `Datum::Date` (epoch days).
///
/// `datetime.datetime` is a `date` subclass but is rejected: accepting it would
/// silently drop the time-of-day part.
fn date_datum(value: &Bound<'_, PyAny>) -> PyResult<Datum> {
    if value.is_instance_of::<PyDateTime>() {
        return Err(PyValueError::new_err(
            "expected a datetime.date literal for Date field, got datetime.datetime \
             (the time-of-day part would be dropped)",
        ));
    }
    let date: chrono::NaiveDate = value
        .extract()
        .map_err(|_| PyValueError::new_err("expected a datetime.date literal for Date field"))?;
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let days = date.signed_duration_since(epoch).num_days();
    let days = i32::try_from(days)
        .map_err(|_| PyValueError::new_err(format!("date literal {date} out of range")))?;
    Ok(Datum::Date(days))
}

/// Convert a naive `datetime.time` into `Datum::Time` (millis of day).
///
/// Timezone-aware times are rejected (TIME has no timezone), as are
/// sub-millisecond microseconds (`Datum::Time` carries millis; truncating
/// would silently change comparison semantics).
fn time_datum(value: &Bound<'_, PyAny>) -> PyResult<Datum> {
    let time = value
        .cast::<PyTime>()
        .map_err(|_| PyValueError::new_err("expected a datetime.time literal for Time field"))?;
    if time.get_tzinfo().is_some() {
        return Err(PyValueError::new_err(
            "expected a naive datetime.time literal for Time field (tzinfo must be None)",
        ));
    }
    let time: chrono::NaiveTime = value
        .extract()
        .map_err(|_| PyValueError::new_err("expected a datetime.time literal for Time field"))?;
    use chrono::Timelike;
    if !time.nanosecond().is_multiple_of(1_000_000) {
        return Err(PyValueError::new_err(
            "time literal has sub-millisecond microseconds, which TIME comparisons \
             cannot represent without truncation",
        ));
    }
    let millis = time.num_seconds_from_midnight() * 1_000 + time.nanosecond() / 1_000_000;
    Ok(Datum::Time(millis as i32))
}

/// Split epoch microseconds into `(millis, nanos-of-milli)` with a Euclidean
/// split so pre-epoch instants keep a non-negative nano remainder, matching
/// `BinaryRow::get_timestamp_raw` and the DataFusion pushdown conversion.
fn micros_to_millis_nanos(micros: i64) -> (i64, i32) {
    (
        micros.div_euclid(1_000),
        (micros.rem_euclid(1_000) * 1_000) as i32,
    )
}

fn submicrosecond_nanos(value: &Bound<'_, PyAny>) -> PyResult<i32> {
    // datetime itself has no nanosecond attribute. Arrow's pandas.Timestamp
    // subclass carries the remaining three digits outside its microseconds.
    let nanos = match value.getattr("nanosecond") {
        Ok(nanos) => nanos.extract::<i32>()?,
        Err(error) if error.is_instance_of::<PyAttributeError>(value.py()) => 0,
        Err(error) => return Err(error),
    };
    if !(0..1_000).contains(&nanos) {
        return Err(PyValueError::new_err(
            "datetime nanosecond remainder must be between 0 and 999",
        ));
    }
    Ok(nanos)
}

/// Convert a naive `datetime.datetime` into `Datum::Timestamp`.
///
/// TIMESTAMP (without time zone) is timezone-less, so timezone-aware datetimes
/// are rejected rather than silently reinterpreted — parity with the DataFusion
/// pushdown path, which refuses zoned literals for this type.
fn timestamp_datum(value: &Bound<'_, PyAny>) -> PyResult<Datum> {
    let dt = value.cast::<PyDateTime>().map_err(|_| {
        PyValueError::new_err("expected a datetime.datetime literal for Timestamp field")
    })?;
    if dt.get_tzinfo().is_some() {
        return Err(PyValueError::new_err(
            "expected a naive datetime.datetime literal for Timestamp field (tzinfo must \
             be None); TIMESTAMP has no timezone — use a TIMESTAMP WITH LOCAL TIME ZONE \
             column for zoned instants",
        ));
    }
    let naive: chrono::NaiveDateTime = value.extract().map_err(|_| {
        PyValueError::new_err("expected a datetime.datetime literal for Timestamp field")
    })?;
    let (millis, micros_nanos) = micros_to_millis_nanos(naive.and_utc().timestamp_micros());
    let nanos = micros_nanos + submicrosecond_nanos(value)?;
    Ok(Datum::Timestamp { millis, nanos })
}

/// Convert a timezone-aware `datetime.datetime` into `Datum::LocalZonedTimestamp`
/// (the UTC instant).
///
/// Aware follows Python's definition: `tzinfo` is set AND `utcoffset()` is not
/// `None`. A tzinfo whose `utcoffset()` returns `None` is naive — passing it to
/// `astimezone` would interpret the value as process-local time, normalizing
/// the same literal differently per machine. Naive datetimes are rejected
/// rather than assumed to be in any timezone — parity with the DataFusion
/// pushdown path, which refuses naive literals for TIMESTAMP WITH LOCAL TIME
/// ZONE.
fn local_zoned_timestamp_datum(value: &Bound<'_, PyAny>) -> PyResult<Datum> {
    let py = value.py();
    let dt = value.cast::<PyDateTime>().map_err(|_| {
        PyValueError::new_err("expected a datetime.datetime literal for LocalZonedTimestamp field")
    })?;
    // Python's aware/naive rule (datetime docs): aware iff tzinfo is not None
    // and utcoffset() does not return None.
    let aware =
        dt.get_tzinfo().is_some() && !dt.call_method0(pyo3::intern!(py, "utcoffset"))?.is_none();
    if !aware {
        return Err(PyValueError::new_err(
            "expected a timezone-aware datetime.datetime literal for LocalZonedTimestamp \
             field (naive datetimes, including tzinfo with utcoffset() = None, are \
             ambiguous)",
        ));
    }
    // Normalize through `astimezone(utc)` so any tzinfo implementation
    // (zoneinfo, pytz, fixed offsets) is handled by Python itself.
    let utc = PyTzInfo::utc(py)?;
    let as_utc = dt.call_method1(pyo3::intern!(py, "astimezone"), (utc,))?;
    let instant: chrono::DateTime<chrono::Utc> = as_utc.extract()?;
    let (millis, micros_nanos) = micros_to_millis_nanos(instant.timestamp_micros());
    let nanos = micros_nanos + submicrosecond_nanos(value)?;
    Ok(Datum::LocalZonedTimestamp { millis, nanos })
}

/// Convert a `decimal.Decimal` or `int` literal into a decimal datum at the
/// column's precision and scale.
///
/// The conversion is exact: values that would need rounding at the column's
/// scale, or whose unscaled magnitude exceeds the column's precision, are
/// rejected. Binary `float`s are rejected outright (they are not exact decimal
/// values), as are non-finite decimals (NaN/Infinity).
fn decimal_datum(value: &Bound<'_, PyAny>, dec: &DecimalType) -> PyResult<Datum> {
    let precision = dec.precision();
    let scale = dec.scale();
    if value.is_instance_of::<PyBool>() {
        return Err(PyValueError::new_err("bool is not a valid decimal literal"));
    }

    let decimal_cls = value.py().import("decimal")?.getattr("Decimal")?;
    let value = if value.is_instance_of::<PyInt>() {
        decimal_cls.call1((value,))?
    } else if value.is_instance(&decimal_cls)? {
        value.clone()
    } else {
        return Err(PyValueError::new_err(
            "expected a decimal.Decimal or int literal for Decimal field (float is not an exact decimal value)",
        ));
    };
    let unscaled = decimal_to_unscaled(&value, scale)?;
    decimal_coefficient(unscaled, precision, scale)
}

fn decimal_coefficient(unscaled: i256, precision: u32, scale: u32) -> PyResult<Datum> {
    let bound = i256::from(10).wrapping_pow(precision);
    if unscaled <= -bound || unscaled >= bound {
        return Err(PyValueError::new_err(format!(
            "decimal literal does not fit DECIMAL({precision}, {scale})"
        )));
    }
    if precision > DecimalType::MAX_DECIMAL128_PRECISION {
        Ok(Datum::Decimal256 {
            unscaled,
            precision,
            scale,
        })
    } else {
        Ok(Datum::Decimal {
            unscaled: unscaled.as_i128(),
            precision,
            scale,
        })
    }
}

static ARROW_SCALAR: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static TIMESTAMP_SCALAR: PyOnceLock<Py<PyType>> = PyOnceLock::new();

fn is_arrow_scalar(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    Ok(value.hasattr("as_py")?
        && value.is_instance(ARROW_SCALAR.import(value.py(), "pyarrow", "Scalar")?)?)
}

// Keep the integer ticks of encoded timestamps. A custom extension scalar
// can assign a different meaning to its storage, so only unwrap exact types.
fn unwrap_arrow_scalar(mut value: Bound<'_, PyAny>) -> PyResult<Bound<'_, PyAny>> {
    let arrow = value.py().import("pyarrow")?;
    while value.getattr("is_valid")?.is_truthy()? {
        let ty = value.get_type();
        let name = ty.name()?;
        let name = name.to_str()?;
        if !matches!(
            name,
            "DictionaryScalar" | "UnionScalar" | "ExtensionScalar" | "RunEndEncodedScalar"
        ) || !ty.is(arrow.getattr(name)?)
        {
            break;
        }
        value = value.getattr("value")?;
    }
    Ok(value)
}

fn is_timestamp_scalar(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    value.is_instance(TIMESTAMP_SCALAR.import(value.py(), "pyarrow", "TimestampScalar")?)
}

fn is_zoned(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    if let Ok(dt) = value.cast::<PyDateTime>() {
        return Ok(dt.get_tzinfo().is_some());
    }
    Ok(!value.is_none()
        && is_timestamp_scalar(value)?
        && !value.getattr("type")?.getattr("tz")?.is_none())
}

/// Predicate literals are values to compare, not values to store in the column.
/// Java Decimal.compareTo permits a different precision and scale. Keep the
/// strict column conversion above for partition writes and other stored values.
fn predicate_datum(value: &Bound<'_, PyAny>, data_type: &DataType) -> PyResult<Datum> {
    // Preserve fractional ticks without converting through Python datetime. SQL
    // literals use the field's Arrow unit and timezone, just like a typed scalar.
    if matches!(
        data_type,
        DataType::Timestamp(_) | DataType::LocalZonedTimestamp(_)
    ) && !value.is_instance_of::<PyDateTime>()
    {
        let zoned = matches!(data_type, DataType::LocalZonedTimestamp(_));
        let (ticks, unit) = if let Ok(text) = value.cast::<PyString>() {
            let ArrowType::Timestamp(unit, _) =
                paimon::arrow::paimon_type_to_arrow(data_type).map_err(to_py_err)?
            else {
                unreachable!()
            };
            let ticks = paimon::table::internal::parse_timestamp_text(text.to_str()?, &unit, zoned)
                .ok_or_else(|| PyValueError::new_err("invalid timestamp literal for field"))?;
            (ticks, unit)
        } else if is_timestamp_scalar(value)? {
            let ty = value.getattr("type")?;
            if ty.getattr("tz")?.is_none() == zoned {
                return Err(PyValueError::new_err(
                    "timestamp scalar timezone does not match field",
                ));
            }
            let unit = match ty.getattr("unit")?.extract::<String>()?.as_str() {
                "s" => TimeUnit::Second,
                "ms" => TimeUnit::Millisecond,
                "us" => TimeUnit::Microsecond,
                "ns" => TimeUnit::Nanosecond,
                _ => return Err(PyValueError::new_err("invalid timestamp unit")),
            };
            (value.getattr("value")?.extract::<i64>()?, unit)
        } else {
            return py_to_datum(value, data_type);
        };
        let (millis, nanos) = match unit {
            TimeUnit::Second => (
                ticks
                    .checked_mul(1000)
                    .ok_or_else(|| PyValueError::new_err("timestamp seconds overflow"))?,
                0,
            ),
            TimeUnit::Millisecond => (ticks, 0),
            TimeUnit::Microsecond => micros_to_millis_nanos(ticks),
            TimeUnit::Nanosecond => (
                ticks.div_euclid(1_000_000),
                ticks.rem_euclid(1_000_000) as i32,
            ),
        };
        return Ok(if zoned {
            Datum::LocalZonedTimestamp { millis, nanos }
        } else {
            Datum::Timestamp { millis, nanos }
        });
    }
    let DataType::Decimal(column) = data_type else {
        return py_to_datum(value, data_type);
    };
    if let Ok(value) = decimal_datum(value, column) {
        return Ok(value);
    }
    let decimal_class = value.py().import("decimal")?.getattr("Decimal")?;
    let value = if value.is_instance_of::<PyInt>() && !value.is_instance_of::<PyBool>() {
        decimal_class.call1((value,))?
    } else if value.is_instance(&decimal_class)? {
        value.clone()
    } else {
        return decimal_datum(value, column);
    };
    let tuple = value.call_method0("as_tuple")?;
    let sign: u8 = tuple.getattr("sign")?.extract()?;
    let mut exponent: i64 = tuple
        .getattr("exponent")?
        .extract()
        .map_err(|_| PyValueError::new_err("expected a finite decimal predicate literal"))?;
    let digits: Vec<u8> = tuple.getattr("digits")?.extract()?;
    let start = digits.iter().position(|d| *d != 0).unwrap_or(digits.len());
    let mut digits = &digits[start..];
    if digits.is_empty() {
        return decimal_coefficient(i256::ZERO, column.precision(), column.scale());
    }
    while digits.last() == Some(&0) {
        digits = &digits[..digits.len() - 1];
        exponent = exponent
            .checked_add(1)
            .ok_or_else(|| PyValueError::new_err("decimal exponent overflow"))?;
    }
    let scale = exponent.checked_neg().unwrap_or(i64::MAX).max(0);
    let precision = (digits.len() as i64)
        .saturating_add(exponent.max(0))
        .max(scale);
    if precision > i64::from(DecimalType::MAX_PRECISION) {
        return Err(PyValueError::new_err(
            "decimal predicate literal exceeds Java DECIMAL precision",
        ));
    }
    let magnitude = digits.iter().fold(i256::ZERO, |v, d| {
        v * i256::from(10) + i256::from(*d as i32)
    }) * i256::from(10).wrapping_pow(exponent.max(0) as u32);
    decimal_coefficient(
        if sign == 1 { -magnitude } else { magnitude },
        precision as u32,
        scale as u32,
    )
}

/// Rescale a finite `decimal.Decimal` to `scale` exactly via `as_tuple()`
/// (sign, digits, exponent), avoiding Decimal arithmetic whose context
/// precision could silently round.
fn decimal_to_unscaled(value: &Bound<'_, PyAny>, scale: u32) -> PyResult<i256> {
    let tuple = value.call_method0("as_tuple")?;
    let sign: u8 = tuple.getattr("sign")?.extract()?;
    // For NaN/Infinity the exponent is a string ('n'/'N'/'F') and extraction fails.
    let exponent: i64 = tuple.getattr("exponent")?.extract().map_err(|_| {
        PyValueError::new_err("non-finite Decimal (NaN/Infinity) is not a valid literal")
    })?;
    let digits: Vec<u32> = tuple.getattr("digits")?.extract()?;
    // Zero needs no rescaling. Keep the exponent limit for stored literals.
    if digits == [0] && exponent <= i64::from(DecimalType::MAX_PRECISION) {
        return Ok(i256::ZERO);
    }

    let overflow =
        || PyValueError::new_err("decimal literal out of supported range for Decimal field");
    let shift = exponent
        .checked_add(i64::from(scale))
        .ok_or_else(overflow)?;
    let mut digits = digits.as_slice();
    if shift < 0 {
        let kept = digits.len().saturating_sub(shift.unsigned_abs() as usize);
        if digits[kept..].iter().any(|d| *d != 0) {
            return Err(rounding_error(scale));
        }
        digits = &digits[..kept];
    }
    let zeros = u32::try_from(shift.max(0)).map_err(|_| overflow())?;
    if zeros > DecimalType::MAX_PRECISION
        || digits.len() > (DecimalType::MAX_PRECISION - zeros) as usize
    {
        return Err(overflow());
    }
    let magnitude = digits.iter().fold(i256::ZERO, |n, d| {
        n * i256::from(10) + i256::from(*d as i32)
    }) * i256::from(10).wrapping_pow(zeros);
    Ok(if sign == 1 { -magnitude } else { magnitude })
}

fn rounding_error(scale: u32) -> PyErr {
    PyValueError::new_err(format!(
        "decimal literal cannot be represented at scale {scale} without rounding"
    ))
}

/// Operators recognized by the lightweight dict format but not translatable to a
/// Rust [`Predicate`] for pushdown.
const METHOD_NOT_SUPPORTED: &[&str] = &["not"];

/// Recursively convert a lightweight dict predicate into a Rust [`Predicate`].
///
/// The dict shape mirrors the Python predicate tree:
/// - Constant: `{"method": "alwaysTrue"|"alwaysFalse"}`
/// - Leaf: `{"method": <op>, "field": <name>, "literals": [..]}`
/// - Compound: `{"method": "and"|"or", "children": [<dict>, ..]}`
/// - Nested ROW leaf: the same leaf dict with `field` naming the root and
///   `nested_path` containing separate descendant names (not a dotted string).
///
/// Field types are resolved authoritatively from `fields` (the table schema); any
/// `index`/`data_type` present in the dict is ignored. Literal conversion is
/// delegated to [`py_to_datum`], driven by the resolved [`DataType`].
///
/// There is no partial pushdown: in `and`/`or`, every child is converted and any
/// failure propagates, failing the whole predicate.
///
/// Errors:
/// - `ValueError` for unknown fields, missing keys, wrong literal counts, `None`
///   comparison literals outside IN/NOT IN, empty/missing `children`, non-dict children, or non-list
///   `literals`/`children`.
/// - `NotImplementedError` for unsupported operators or unsupported literal types.
fn dict_to_predicate(
    node: &Bound<'_, PyAny>,
    fields: &[DataField],
    case_sensitive: bool,
) -> PyResult<Predicate> {
    parse_predicate(node, fields, PredicateSource::Table { case_sensitive })
}

pub(crate) fn system_predicate(
    node: &Bound<'_, PyAny>,
    fields: &[DataField],
) -> PyResult<Predicate> {
    parse_predicate(node, fields, PredicateSource::System)
}

#[derive(Clone, Copy)]
enum PredicateSource<'a> {
    Partition(&'a [String]),
    Search(&'a [String], &'a std::cell::Cell<bool>),
    Table { case_sensitive: bool },
    System,
}

// SDK dictionaries and structured predicates share the same type resolution,
// pushdown checks and literal conversion. Objects store children in literals.
fn part<'py>(node: &Bound<'py, PyAny>, key: &str) -> PyResult<Option<Bound<'py, PyAny>>> {
    if let Ok(dict) = node.cast::<PyDict>() {
        return dict.get_item(key);
    }
    let name = if key == "children" { "literals" } else { key };
    Ok(node.getattr_opt(name)?.filter(|v| !v.is_none()))
}

fn parse_predicate(
    node: &Bound<'_, PyAny>,
    fields: &[DataField],
    source: PredicateSource<'_>,
) -> PyResult<Predicate> {
    let method: String = part(node, "method")?
        .ok_or_else(|| PyValueError::new_err("predicate dict missing 'method'"))?
        .extract()?;

    match method.as_str() {
        "alwaysTrue" | "alwaysFalse" => {
            if let Some(field) = part(node, "field")?.filter(|field| !field.is_none()) {
                validate_field(source, &field.extract::<String>()?)?;
            }
            ensure_no_literals(&method, part(node, "literals")?)?;
            Ok(if method == "alwaysTrue" {
                Predicate::AlwaysTrue
            } else {
                Predicate::AlwaysFalse
            })
        }
        "and" | "or" => {
            // Flatten long chains of the same connective without recursive calls.
            let mut preds = Vec::new();
            let mut pending = vec![node.clone()];
            while let Some(child) = pending.pop() {
                if !child.is_instance_of::<PyDict>() && !child.hasattr("method")? {
                    return Err(PyValueError::new_err(
                        "each child must be a dict or predicate",
                    ));
                }
                let op = part(&child, "method")?
                    .ok_or_else(|| PyValueError::new_err("predicate dict missing 'method'"))?;
                if !op.eq(method.as_str())? {
                    preds.push(parse_predicate(&child, fields, source)?);
                    continue;
                }
                let children = part(&child, "children")?.ok_or_else(|| {
                    PyValueError::new_err(format!("'{method}' requires 'children'"))
                })?;
                let list = children
                    .cast::<PyList>()
                    .map_err(|_| PyValueError::new_err("'children' must be a list"))?;
                if list.is_empty() {
                    return Err(PyValueError::new_err(format!(
                        "'{method}' requires non-empty 'children'"
                    )));
                }
                pending.extend(list.iter().rev());
            }
            Ok(if method == "and" {
                Predicate::and(preds)
            } else {
                Predicate::or(preds)
            })
        }
        m if METHOD_NOT_SUPPORTED.contains(&m) => Err(PyNotImplementedError::new_err(format!(
            "predicate operator '{m}' is not supported for Rust pushdown"
        ))),
        _ => leaf_to_predicate(&method, node, fields, source),
    }
}

/// Use the core read schema, including only metadata the table provides.
pub(crate) fn table_predicate(
    node: &Bound<'_, PyAny>,
    schema: &TableSchema,
    case_sensitive: bool,
) -> PyResult<Predicate> {
    dict_to_predicate(node, &schema.fields_with_read_metadata(), case_sensitive)
}

/// Classify PK filters before simplification. A hybrid query may add a
/// full-text route after the filter, including after it folds to a constant.
pub(crate) fn search_predicate(
    node: &Bound<'_, PyAny>,
    schema: &TableSchema,
) -> PyResult<(Predicate, bool)> {
    if schema.primary_keys().is_empty() {
        return Ok((table_predicate(node, schema, true)?, false));
    }
    let keys = schema.partition_keys();
    // Without partition keys Java treats every filter as a data filter.
    let data_filter = std::cell::Cell::new(keys.is_empty());
    let predicate = parse_predicate(
        node,
        &schema.fields_with_read_metadata(),
        PredicateSource::Search(keys, &data_filter),
    )?;
    Ok((predicate, data_filter.get()))
}

pub(crate) fn validate_full_text_filter(has_pk_data_filter: bool) -> PyResult<()> {
    if has_pk_data_filter {
        return Err(PyNotImplementedError::new_err(
            "Primary-key full-text search does not support non-partition filters yet.",
        ));
    }
    Ok(())
}

/// Validate each original field before IN/NOT IN or a compound expression
/// can fold away its references. A folded constant may still name its original field.
pub(crate) fn partition_predicate(
    node: &Bound<'_, PyAny>,
    schema: &TableSchema,
) -> PyResult<Predicate> {
    parse_predicate(
        node,
        schema.fields(),
        PredicateSource::Partition(schema.partition_keys()),
    )
}

fn validate_field(source: PredicateSource<'_>, field_name: &str) -> PyResult<bool> {
    let case_sensitive = match source {
        PredicateSource::Table { case_sensitive } => case_sensitive,
        PredicateSource::Search(keys, data_filter) => {
            if !keys.iter().any(|key| key == field_name) {
                data_filter.set(true);
            }
            true
        }
        PredicateSource::Partition(keys) if !keys.iter().any(|key| key == field_name) => {
            return Err(PyNotImplementedError::new_err(format!(
                "Partition filter must reference only partition keys, got non-partition field '{field_name}'"
            )));
        }
        PredicateSource::Partition(_) | PredicateSource::System => true,
    };
    Ok(case_sensitive)
}

/// Convert a single leaf (already known not to be `and`/`or`) into a
/// [`Predicate`], resolving the field type from the schema.
fn leaf_to_predicate(
    method: &str,
    node: &Bound<'_, PyAny>,
    fields: &[DataField],
    source: PredicateSource<'_>,
) -> PyResult<Predicate> {
    let structured = !node.is_instance_of::<PyDict>();
    let mut field_name: String = part(node, "field")?
        .ok_or_else(|| PyValueError::new_err(format!("'{method}' leaf requires 'field'")))?
        .extract()?;
    let values = part(node, "literals")?;
    if structured {
        // Comparisons to NULL are never true, including negated comparisons.
        let arity = match method {
            "between" | "notBetween" => 2,
            "equal" | "notEqual" | "lessThan" | "lessOrEqual" | "greaterThan"
            | "greaterOrEqual" | "startsWith" | "endsWith" | "contains" | "like" | "notLike" => 1,
            _ => 0,
        };
        if arity > 0 {
            let null = values.as_ref().map_or(Ok(true), |v| -> PyResult<bool> {
                let args = v.cast::<PyList>()?;
                Ok(args.len() < arity || args.iter().take(arity).any(|v| v.is_none()))
            })?;
            if null {
                validate_field(source, &field_name)?;
                return Ok(Predicate::AlwaysFalse);
            }
        }
    }
    let path = if structured {
        let mut path = part(node, "field_path")?
            .map(|v| v.extract::<Vec<String>>())
            .transpose()?
            .unwrap_or_default();
        if !path.is_empty() {
            field_name = path.remove(0);
        }
        (!path.is_empty()).then_some(path)
    } else {
        part(node, "nested_path")?
            .map(|v| v.extract::<Vec<String>>())
            .transpose()?
    };
    let case_sensitive = validate_field(source, &field_name)?;
    let pb = PredicateBuilder::new_with_case_sensitive(fields, case_sensitive);
    let field = if let Some(path) = &path {
        let names = path.iter().map(String::as_str).collect::<Vec<_>>();
        pb.nested_field(&field_name, &names)
    } else {
        pb.field(&field_name)
    }
    .map_err(to_py_err)?;
    let data_type = field.data_type().clone();
    let literal_type = match method {
        "arrayContains" | "arraysOverlap" | "arrayContainsAll" => {
            let DataType::Array(array) = &data_type else {
                return Err(PyValueError::new_err(format!(
                    "{method} requires an ARRAY field"
                )));
            };
            array.element_type()
        }
        _ => &data_type,
    };

    // Normalize Arrow scalars once, before converting to the field's type.
    // Keep TimestampScalar intact so sub-microsecond ticks are not truncated.
    let system = matches!(source, PredicateSource::System);
    let mut literals_obj = Vec::new();
    if let Some(values) = &values {
        let values = values
            .cast::<PyList>()
            .map_err(|_| PyValueError::new_err("'literals' must be a list"))?;
        literals_obj.reserve(values.len());
        for value in values.iter() {
            let value = if is_arrow_scalar(&value)? {
                let value = unwrap_arrow_scalar(value)?;
                if !value.getattr("is_valid")?.is_truthy()? {
                    node.py().None().into_bound(node.py())
                } else if is_timestamp_scalar(&value)? {
                    value
                } else {
                    value.call_method0("as_py")?
                }
            } else {
                value
            };
            // Only system tables short-circuit before parsing other literals.
            if system && method == "notIn" && value.is_none() {
                return Ok(Predicate::AlwaysFalse);
            }
            if system && matches!(literal_type, DataType::Timestamp(_)) && is_zoned(&value)? {
                if matches!(method, "in" | "notIn") {
                    continue;
                }
                return Ok(Predicate::AlwaysFalse);
            }
            literals_obj.push(value);
        }
    }

    let to_nullable_datums = |items: Vec<Bound<'_, PyAny>>| -> PyResult<Vec<Option<Datum>>> {
        items
            .into_iter()
            .map(|item| {
                if item.is_none() {
                    return Ok(None);
                }
                predicate_datum(&item, literal_type)
                    .map(Some)
                    .map_err(|e| with_field_context(e, &field_name, &data_type))
            })
            .collect()
    };
    let to_datums = |obj| -> PyResult<Vec<Datum>> {
        to_nullable_datums(obj)?
            .into_iter()
            .map(|value| {
                value.ok_or_else(|| {
                    PyValueError::new_err(
                        "None is not a valid comparison literal; use isNull/isNotNull",
                    )
                })
            })
            .collect()
    };

    let result = match method {
        "matchAny" | "matchAll" => {
            if path.is_some() {
                return Err(PyValueError::new_err("MATCH requires a direct text column"));
            }
            let items = to_datums(literals_obj)?;
            let (query, options) = match items.as_slice() {
                [Datum::String(query)] => (query, "{}"),
                [Datum::String(query), Datum::String(options)] => (query, options.as_str()),
                _ => {
                    return Err(PyValueError::new_err(
                        "MATCH requires a query and optional JSON options",
                    ))
                }
            };
            pb.text_match(&field_name, query, method == "matchAll", options)
        }
        // Match the null and empty set semantics of the REST predicate reader.
        "arrayContains" => {
            let items = to_nullable_datums(literals_obj)?;
            match items.as_slice() {
                [Some(value)] => pb.array_contains(&field, value.clone()),
                [None] => Ok(Predicate::AlwaysFalse),
                _ => return Err(PyValueError::new_err("arrayContains requires one literal")),
            }
        }
        "arraysOverlap" => {
            let items: Vec<_> = to_nullable_datums(literals_obj)?
                .into_iter()
                .flatten()
                .collect();
            if items.is_empty() {
                Ok(Predicate::AlwaysFalse)
            } else {
                pb.arrays_overlap(&field, items)
            }
        }
        "arrayContainsAll" => {
            let items = to_nullable_datums(literals_obj)?;
            if items.iter().any(Option::is_none) {
                Ok(Predicate::AlwaysFalse)
            } else {
                pb.array_contains_all(&field, items.into_iter().flatten().collect())
            }
        }
        "equal" => pb.equal(&field, one(to_datums(literals_obj)?)?),
        "notEqual" => pb.not_equal(&field, one(to_datums(literals_obj)?)?),
        "lessThan" => pb.less_than(&field, one(to_datums(literals_obj)?)?),
        "lessOrEqual" => pb.less_or_equal(&field, one(to_datums(literals_obj)?)?),
        "greaterThan" => pb.greater_than(&field, one(to_datums(literals_obj)?)?),
        "greaterOrEqual" => pb.greater_or_equal(&field, one(to_datums(literals_obj)?)?),
        "isNaN" => {
            ensure_no_literals(method, values)?;
            pb.is_nan(&field)
        }
        "isNull" => {
            ensure_no_literals(method, values)?;
            pb.is_null(&field)
        }
        "isNotNull" => {
            ensure_no_literals(method, values)?;
            pb.is_not_null(&field)
        }
        "in" => pb.is_in_with_nulls(&field, to_nullable_datums(literals_obj)?),
        "notIn" => pb.is_not_in_with_nulls(&field, to_nullable_datums(literals_obj)?),
        "startsWith" => pb.starts_with(&field, one(to_datums(literals_obj)?)?),
        "endsWith" => pb.ends_with(&field, one(to_datums(literals_obj)?)?),
        "contains" => pb.contains(&field, one(to_datums(literals_obj)?)?),
        "like" | "notLike" => {
            // 1 literal: pattern with the default '\' escape.
            // 2 literals: [pattern, escape] where escape is a single character
            // (SQL `LIKE .. ESCAPE ..`).
            let mut ds = to_datums(literals_obj)?;
            let escape = match ds.len() {
                1 => None,
                2 => Some(escape_char(ds.pop().unwrap())?),
                n => {
                    return Err(PyValueError::new_err(format!(
                        "'{method}' expects 1 or 2 literals (pattern[, escape]), got {n}"
                    )));
                }
            };
            let pattern = ds.pop().unwrap();
            if let Datum::String(value) = &pattern {
                if let Some(index) = paimon::spec::invalid_like_escape(value) {
                    return Err(PyValueError::new_err(format!(
                        "Invalid escape sequence '{value}' at position {index}"
                    )));
                }
            }
            let predicate = pb.like(&field, pattern, escape);
            if method == "notLike" {
                predicate.map(Predicate::negate)
            } else {
                predicate
            }
        }
        "between" => {
            let mut ds = to_datums(literals_obj)?;
            if ds.len() != 2 {
                return Err(PyValueError::new_err(format!(
                    "'between' expects exactly 2 literals (low, high), got {}",
                    ds.len()
                )));
            }
            let high = ds.pop().unwrap();
            let low = ds.pop().unwrap();
            pb.between(&field, low, high)
        }
        "notBetween" => {
            let mut ds = to_datums(literals_obj)?;
            if ds.len() != 2 {
                return Err(PyValueError::new_err(format!(
                    "'notBetween' expects exactly 2 literals (low, high), got {}",
                    ds.len()
                )));
            }
            let high = ds.pop().unwrap();
            let low = ds.pop().unwrap();
            pb.not_between(&field, low, high)
        }
        other => {
            return Err(PyNotImplementedError::new_err(format!(
                "unknown or unsupported predicate operator '{other}'"
            )));
        }
    };
    result.map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Extract exactly one literal for comparison/equality operators.
fn one(mut ds: Vec<Datum>) -> PyResult<Datum> {
    if ds.len() != 1 {
        return Err(PyValueError::new_err(format!(
            "expected exactly 1 literal, got {}",
            ds.len()
        )));
    }
    Ok(ds.pop().unwrap())
}

/// Validate that a constant or unary predicate carries exactly 0
/// literals. A missing `literals` key, or one present as an empty list `[]`, is
/// accepted; a non-empty list raises `ValueError` (count mismatch); a present
/// non-list value raises `ValueError` (mirroring how comparison ops reject a
/// non-list `literals`).
fn ensure_no_literals(method: &str, obj: Option<Bound<'_, PyAny>>) -> PyResult<()> {
    if let Some(obj) = obj {
        let list = obj
            .cast::<PyList>()
            .map_err(|_| PyValueError::new_err("'literals' must be a list"))?;
        if !list.is_empty() {
            return Err(PyValueError::new_err(format!(
                "{method} expects 0 literals, got {}",
                list.len()
            )));
        }
    }
    Ok(())
}

/// Re-wrap an unsupported-literal-type `NotImplementedError` from [`py_to_datum`]
/// with field-name context; pass other errors through unchanged.
fn with_field_context(err: PyErr, field: &str, data_type: &DataType) -> PyErr {
    Python::attach(|py| {
        if err.is_instance_of::<PyNotImplementedError>(py) {
            PyNotImplementedError::new_err(format!(
                "literal conversion for field '{field}' of type {data_type:?} is not supported yet"
            ))
        } else {
            err
        }
    })
}

/// Extract a single-character `like` ESCAPE literal from an already-converted
/// string `Datum`.
fn escape_char(datum: Datum) -> PyResult<char> {
    let Datum::String(s) = datum else {
        return Err(PyValueError::new_err("'like' escape must be a str literal"));
    };
    let mut chars = s.chars();
    match (chars.next(), chars.next()) {
        (Some(c), None) => Ok(c),
        _ => Err(PyValueError::new_err(format!(
            "'like' escape must be a single character, got {s:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use paimon::spec::{
        DataField, DataType, Datum, IntType, Predicate, PredicateOperator, VarCharType,
    };
    use pyo3::IntoPyObject;
    use pyo3::Python;

    fn test_fields() -> Vec<DataField> {
        vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "name".to_string(),
                DataType::VarChar(VarCharType::default()),
            ),
        ]
    }

    /// Build a leaf predicate dict: {"method": .., "field": .., "literals": [..]}.
    fn leaf_dict<'py>(
        py: Python<'py>,
        method: &str,
        field: &str,
        literals: &[i64],
    ) -> Bound<'py, PyDict> {
        let d = PyDict::new(py);
        d.set_item("method", method).unwrap();
        d.set_item("field", field).unwrap();
        let lits = PyList::empty(py);
        for v in literals {
            lits.append(*v).unwrap();
        }
        d.set_item("literals", lits).unwrap();
        d
    }

    #[test]
    fn equal_leaf_converts() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = leaf_dict(py, "equal", "id", &[1]);
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            match &pred {
                Predicate::Leaf {
                    column,
                    op,
                    literals,
                    ..
                } => {
                    assert_eq!(column, "id");
                    assert_eq!(*op, PredicateOperator::Eq);
                    assert_eq!(literals, &[Datum::Int(1)]);
                }
                other => panic!("expected Leaf, got {other:?}"),
            }
        });
    }

    #[test]
    fn blob_leaf_accepts_binary_literals() {
        Python::attach(|py| {
            let fields = vec![DataField::new(
                0,
                "payload".to_string(),
                DataType::Blob(paimon::spec::BlobType::new()),
            )];
            let dict = PyDict::new(py);
            dict.set_item("method", "equal").unwrap();
            dict.set_item("field", "payload").unwrap();
            dict.set_item("literals", vec![PyBytes::new(py, &[0, 255, 0])])
                .unwrap();
            let predicate = dict_to_predicate(&dict, &fields, true).unwrap();
            assert!(matches!(predicate, Predicate::Leaf { literals, .. }
                if literals == vec![Datum::Bytes(vec![0, 255, 0])]));

            dict.set_item("literals", vec!["not bytes"]).unwrap();
            assert!(dict_to_predicate(&dict, &fields, true).is_err());
        });
    }

    #[test]
    fn unsupported_operator_not_raises_not_implemented() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = leaf_dict(py, "not", "id", &[1]);
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyNotImplementedError>(py));
        });
    }

    // ---- string operators ----

    /// Build a leaf dict with string literals.
    fn str_leaf_dict<'py>(
        py: Python<'py>,
        method: &str,
        field: &str,
        literals: &[&str],
    ) -> Bound<'py, PyDict> {
        let d = PyDict::new(py);
        d.set_item("method", method).unwrap();
        d.set_item("field", field).unwrap();
        let lits = PyList::empty(py);
        for v in literals {
            lits.append(*v).unwrap();
        }
        d.set_item("literals", lits).unwrap();
        d
    }

    fn expect_leaf_op(pred: &Predicate, expected: PredicateOperator) {
        match pred {
            Predicate::Leaf { op, .. } => assert_eq!(*op, expected),
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn starts_with_leaf_converts() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = str_leaf_dict(py, "startsWith", "name", &["ab"]);
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            expect_leaf_op(&pred, PredicateOperator::StartsWith);
        });
    }

    #[test]
    fn ends_with_leaf_converts() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = str_leaf_dict(py, "endsWith", "name", &["ab"]);
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            expect_leaf_op(&pred, PredicateOperator::EndsWith);
        });
    }

    #[test]
    fn contains_leaf_converts() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = str_leaf_dict(py, "contains", "name", &["ab"]);
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            expect_leaf_op(&pred, PredicateOperator::Contains);
        });
    }

    /// Fields whose string column is spelled `Name` (mixed case).
    fn mixed_case_fields() -> Vec<DataField> {
        vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "Name".to_string(),
                DataType::VarChar(VarCharType::default()),
            ),
        ]
    }

    #[test]
    fn case_insensitive_leaf_resolves_differently_cased_field() {
        Python::attach(|py| {
            let fields = mixed_case_fields();
            // Request uses `name`; the schema field is `Name`.
            let dict = str_leaf_dict(py, "equal", "name", &["bob"]);

            // Case-sensitive (default): `name` != `Name` → column not found.
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));

            // Case-insensitive: resolves to the canonical `Name`.
            let pred = dict_to_predicate(&dict, &fields, false).unwrap();
            match &pred {
                Predicate::Leaf { column, op, .. } => {
                    assert_eq!(
                        column, "Name",
                        "canonical schema name is stored in the leaf"
                    );
                    assert_eq!(*op, PredicateOperator::Eq);
                }
                other => panic!("expected Leaf, got {other:?}"),
            }
        });
    }

    #[test]
    fn case_insensitive_ambiguous_field_raises_value_error() {
        Python::attach(|py| {
            let fields = vec![
                DataField::new(0, "Col".to_string(), DataType::Int(IntType::new())),
                DataField::new(1, "col".to_string(), DataType::Int(IntType::new())),
            ];
            let dict = leaf_dict(py, "equal", "COL", &[1]);
            let err = dict_to_predicate(&dict, &fields, false).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn like_prefix_pattern_optimizes_to_starts_with() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = str_leaf_dict(py, "like", "name", &["ab%"]);
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            expect_leaf_op(&pred, PredicateOperator::StartsWith);
        });
    }

    #[test]
    fn like_residual_pattern_stays_like() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = str_leaf_dict(py, "like", "name", &["a%b%c"]);
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            expect_leaf_op(&pred, PredicateOperator::Like);
        });
    }

    #[test]
    fn like_accepts_backslash_escape_literal() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = str_leaf_dict(py, "like", "name", &["100\\%%", "\\"]);
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            // Escaped-wildcard patterns are not rewritten by the core's LIKE
            // optimization; they stay as a residual Like leaf.
            expect_leaf_op(&pred, PredicateOperator::Like);
        });
    }

    #[test]
    fn like_rejects_non_backslash_escape() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = str_leaf_dict(py, "like", "name", &["100!%%", "!"]);
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn like_rejects_multi_char_escape() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = str_leaf_dict(py, "like", "name", &["a%", "ab"]);
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn like_rejects_three_literals() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = str_leaf_dict(py, "like", "name", &["a%", "\\", "x"]);
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn string_op_empty_pattern_preserves_java_operator() {
        Python::attach(|py| {
            let fields = test_fields();
            for (method, op) in [
                ("startsWith", PredicateOperator::StartsWith),
                ("endsWith", PredicateOperator::EndsWith),
                ("contains", PredicateOperator::Contains),
            ] {
                let dict = str_leaf_dict(py, method, "name", &[""]);
                let pred = dict_to_predicate(&dict, &fields, true).unwrap();
                expect_leaf_op(&pred, op);
            }
        });
    }

    #[test]
    fn like_empty_and_all_wildcard_patterns_stay_like() {
        Python::attach(|py| {
            let fields = test_fields();
            for pattern in ["", "%", "%%", "%%%"] {
                let dict = str_leaf_dict(py, "like", "name", &[pattern]);
                let pred = dict_to_predicate(&dict, &fields, true).unwrap();
                expect_leaf_op(&pred, PredicateOperator::Like);
            }
        });
    }

    #[test]
    fn string_op_on_non_string_column_raises_value_error() {
        Python::attach(|py| {
            let fields = test_fields();
            for method in ["startsWith", "endsWith", "contains", "like"] {
                let dict = str_leaf_dict(py, method, "id", &["a"]);
                let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
                assert!(err.is_instance_of::<PyValueError>(py), "{method}");
            }
        });
    }

    #[test]
    fn string_op_wrong_literal_count_raises_value_error() {
        Python::attach(|py| {
            let fields = test_fields();
            for method in ["startsWith", "endsWith", "contains", "like"] {
                let dict = str_leaf_dict(py, method, "name", &[]);
                let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
                assert!(err.is_instance_of::<PyValueError>(py), "{method} zero");
            }
            for method in ["startsWith", "endsWith", "contains"] {
                let dict = str_leaf_dict(py, method, "name", &["a", "b"]);
                let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
                assert!(err.is_instance_of::<PyValueError>(py), "{method} two");
            }
        });
    }

    #[test]
    fn string_op_unknown_field_raises_value_error() {
        Python::attach(|py| {
            let fields = test_fields();
            // Now that string operators are supported, they follow the normal
            // leaf path: field resolution happens first, so an unknown field is
            // a ValueError (not NotImplementedError as before).
            let dict = str_leaf_dict(py, "like", "nope", &["x"]);
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn unsupported_operator_not_without_field_raises_not_implemented() {
        Python::attach(|py| {
            let fields = test_fields();
            // 'not' with no 'field', only empty 'children': operator support is
            // decided before any shape validation.
            let dict = PyDict::new(py);
            dict.set_item("method", "not").unwrap();
            dict.set_item("children", PyList::empty(py)).unwrap();
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyNotImplementedError>(py));
        });
    }

    #[test]
    fn unknown_field_raises_value_error() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = leaf_dict(py, "equal", "nope", &[1]);
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn empty_children_raises_value_error() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = PyDict::new(py);
            dict.set_item("method", "and").unwrap();
            dict.set_item("children", PyList::empty(py)).unwrap();
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn compound_with_unsupported_child_fails() {
        Python::attach(|py| {
            let fields = test_fields();
            let ok = leaf_dict(py, "equal", "id", &[1]);
            let bad = leaf_dict(py, "not", "name", &[]);
            let children = PyList::empty(py);
            children.append(ok).unwrap();
            children.append(bad).unwrap();
            let dict = PyDict::new(py);
            dict.set_item("method", "and").unwrap();
            dict.set_item("children", children).unwrap();
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            // No partial pushdown: the unsupported child propagates.
            assert!(err.is_instance_of::<PyNotImplementedError>(py));
        });
    }

    #[test]
    fn and_compound_converts() {
        Python::attach(|py| {
            let fields = test_fields();
            let c1 = leaf_dict(py, "equal", "id", &[1]);
            let c2 = leaf_dict(py, "greaterThan", "id", &[0]);
            let children = PyList::empty(py);
            children.append(c1).unwrap();
            children.append(c2).unwrap();
            let dict = PyDict::new(py);
            dict.set_item("method", "and").unwrap();
            dict.set_item("children", children).unwrap();
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            match &pred {
                Predicate::And(ch) => assert_eq!(ch.len(), 2),
                other => panic!("expected And, got {other:?}"),
            }
        });
    }

    #[test]
    fn or_compound_converts() {
        Python::attach(|py| {
            let fields = test_fields();
            let c1 = leaf_dict(py, "equal", "id", &[1]);
            let c2 = leaf_dict(py, "equal", "id", &[2]);
            let children = PyList::empty(py);
            children.append(c1).unwrap();
            children.append(c2).unwrap();
            let dict = PyDict::new(py);
            dict.set_item("method", "or").unwrap();
            dict.set_item("children", children).unwrap();
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            match &pred {
                Predicate::Or(ch) => assert_eq!(ch.len(), 2),
                other => panic!("expected Or, got {other:?}"),
            }
        });
    }

    #[test]
    fn none_literal_raises_value_error() {
        Python::attach(|py| {
            let fields = test_fields();
            let d = PyDict::new(py);
            d.set_item("method", "equal").unwrap();
            d.set_item("field", "id").unwrap();
            let lits = PyList::empty(py);
            lits.append(py.None()).unwrap();
            d.set_item("literals", lits).unwrap();
            let err = dict_to_predicate(&d, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn nullable_and_empty_set_literals_use_core_semantics() {
        Python::attach(|py| {
            let fields = test_fields();
            let pb = PredicateBuilder::new(&fields);
            for method in ["in", "notIn"] {
                let dict = leaf_dict(py, method, "id", &[]);
                let expected = if method == "in" {
                    pb.is_in("id", vec![]).unwrap()
                } else {
                    pb.is_not_in("id", vec![]).unwrap()
                };
                assert_eq!(dict_to_predicate(&dict, &fields, true).unwrap(), expected);
                dict.set_item(
                    "literals",
                    PyList::new(
                        py,
                        [
                            py.None(),
                            1i32.into_pyobject(py).unwrap().into_any().unbind(),
                        ],
                    )
                    .unwrap(),
                )
                .unwrap();
                let expected = if method == "in" {
                    pb.is_in("id", vec![Datum::Int(1)]).unwrap()
                } else {
                    Predicate::AlwaysFalse
                };
                assert_eq!(dict_to_predicate(&dict, &fields, true).unwrap(), expected);
            }
        });
    }

    #[test]
    fn wrong_literal_count_raises_value_error() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = leaf_dict(py, "equal", "id", &[1, 2]);
            let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn null_check_with_literals_raises_value_error() {
        Python::attach(|py| {
            let fields = test_fields();
            for method in ["isNull", "isNotNull", "isNaN", "alwaysTrue", "alwaysFalse"] {
                let dict = leaf_dict(py, method, "name", &[1]);
                let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
                assert!(err.is_instance_of::<PyValueError>(py));
            }
        });
    }

    #[test]
    fn null_check_accepts_empty_and_missing_literals() {
        Python::attach(|py| {
            let fields = test_fields();
            // Empty literals list is accepted.
            let with_empty = leaf_dict(py, "isNull", "name", &[]);
            assert!(dict_to_predicate(&with_empty, &fields, true).is_ok());
            // Missing literals key is accepted.
            let no_lits = PyDict::new(py);
            no_lits.set_item("method", "isNotNull").unwrap();
            no_lits.set_item("field", "name").unwrap();
            assert!(dict_to_predicate(&no_lits, &fields, true).is_ok());
        });
    }

    #[test]
    fn int_field_accepts_in_range_int() {
        Python::attach(|py| {
            let v = 42i64.into_pyobject(py).unwrap();
            let d = py_to_datum(&v, &DataType::Int(Default::default())).unwrap();
            assert_eq!(d, Datum::Int(42));
        });
    }

    #[test]
    fn int_field_rejects_out_of_range() {
        Python::attach(|py| {
            let v = 9_999_999_999i64.into_pyobject(py).unwrap();
            assert!(py_to_datum(&v, &DataType::Int(Default::default())).is_err());
        });
    }

    #[test]
    fn int_field_rejects_bool() {
        Python::attach(|py| {
            let v = true.into_pyobject(py).unwrap();
            assert!(py_to_datum(v.as_any(), &DataType::Int(Default::default())).is_err());
        });
    }

    #[test]
    fn boolean_field_accepts_bool() {
        Python::attach(|py| {
            let v = true.into_pyobject(py).unwrap();
            let d = py_to_datum(v.as_any(), &DataType::Boolean(Default::default())).unwrap();
            assert_eq!(d, Datum::Bool(true));
        });
    }

    #[test]
    fn boolean_field_rejects_non_bool() {
        Python::attach(|py| {
            let v = 1i64.into_pyobject(py).unwrap();
            assert!(py_to_datum(&v, &DataType::Boolean(Default::default())).is_err());
        });
    }

    #[test]
    fn tinyint_range_enforced() {
        Python::attach(|py| {
            let ok = 127i64.into_pyobject(py).unwrap();
            assert_eq!(
                py_to_datum(&ok, &DataType::TinyInt(Default::default())).unwrap(),
                Datum::TinyInt(127)
            );
            let bad = 128i64.into_pyobject(py).unwrap();
            assert!(py_to_datum(&bad, &DataType::TinyInt(Default::default())).is_err());
        });
    }

    #[test]
    fn smallint_range_enforced() {
        Python::attach(|py| {
            let ok = (-32768i64).into_pyobject(py).unwrap();
            assert_eq!(
                py_to_datum(&ok, &DataType::SmallInt(Default::default())).unwrap(),
                Datum::SmallInt(-32768)
            );
            let bad = 32768i64.into_pyobject(py).unwrap();
            assert!(py_to_datum(&bad, &DataType::SmallInt(Default::default())).is_err());
        });
    }

    #[test]
    fn bigint_accepts_long() {
        Python::attach(|py| {
            let v = 9_999_999_999i64.into_pyobject(py).unwrap();
            assert_eq!(
                py_to_datum(&v, &DataType::BigInt(Default::default())).unwrap(),
                Datum::Long(9_999_999_999)
            );
        });
    }

    #[test]
    fn float_accepts_int_and_float_rejects_bool() {
        Python::attach(|py| {
            let from_int = 3i64.into_pyobject(py).unwrap();
            assert_eq!(
                py_to_datum(&from_int, &DataType::Float(Default::default())).unwrap(),
                Datum::Float(3.0)
            );
            let from_float = 2.5f64.into_pyobject(py).unwrap();
            assert_eq!(
                py_to_datum(&from_float, &DataType::Double(Default::default())).unwrap(),
                Datum::Double(2.5)
            );
            let b = true.into_pyobject(py).unwrap();
            assert!(py_to_datum(b.as_any(), &DataType::Double(Default::default())).is_err());
        });
    }

    #[test]
    fn string_field_accepts_str() {
        Python::attach(|py| {
            let v = "hello".into_pyobject(py).unwrap();
            assert_eq!(
                py_to_datum(v.as_any(), &DataType::VarChar(Default::default())).unwrap(),
                Datum::String("hello".to_string())
            );
        });
    }

    #[test]
    fn string_field_rejects_non_str() {
        Python::attach(|py| {
            let v = 5i64.into_pyobject(py).unwrap();
            assert!(py_to_datum(&v, &DataType::VarChar(Default::default())).is_err());
        });
    }

    #[test]
    fn timestamp_field_rejects_non_datetime() {
        Python::attach(|py| {
            let v = 0i64.into_pyobject(py).unwrap();
            let err = py_to_datum(&v, &DataType::Timestamp(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<pyo3::exceptions::PyValueError>(py));
        });
    }

    // ---- temporal literals ----

    /// `datetime.date(2024, 1, 1)` epoch days (1970-01-01 = 0).
    const D_2024_01_01: i32 = 19723;

    fn py_date<'py>(py: Python<'py>, y: i32, m: u8, d: u8) -> Bound<'py, PyAny> {
        pyo3::types::PyDate::new(py, y, m, d).unwrap().into_any()
    }

    fn py_time<'py>(
        py: Python<'py>,
        h: u8,
        min: u8,
        s: u8,
        micro: u32,
        tz: Option<&Bound<'py, pyo3::types::PyTzInfo>>,
    ) -> Bound<'py, PyAny> {
        pyo3::types::PyTime::new(py, h, min, s, micro, tz)
            .unwrap()
            .into_any()
    }

    #[allow(clippy::too_many_arguments)]
    fn py_datetime<'py>(
        py: Python<'py>,
        y: i32,
        mo: u8,
        d: u8,
        h: u8,
        mi: u8,
        s: u8,
        micro: u32,
        tz: Option<&Bound<'py, pyo3::types::PyTzInfo>>,
    ) -> Bound<'py, PyAny> {
        pyo3::types::PyDateTime::new(py, y, mo, d, h, mi, s, micro, tz)
            .unwrap()
            .into_any()
    }

    fn utc(py: Python<'_>) -> Bound<'_, pyo3::types::PyTzInfo> {
        pyo3::types::PyTzInfo::utc(py).unwrap().to_owned()
    }

    fn fixed_offset(py: Python<'_>, seconds: i32) -> Bound<'_, pyo3::types::PyTzInfo> {
        let delta = pyo3::types::PyDelta::new(py, 0, seconds, 0, false).unwrap();
        pyo3::types::PyTzInfo::fixed_offset(py, &delta).unwrap()
    }

    #[test]
    fn date_field_accepts_date() {
        Python::attach(|py| {
            let v = py_date(py, 2024, 1, 1);
            assert_eq!(
                py_to_datum(&v, &DataType::Date(Default::default())).unwrap(),
                Datum::Date(D_2024_01_01)
            );
        });
    }

    #[test]
    fn date_field_accepts_pre_epoch_date() {
        Python::attach(|py| {
            let v = py_date(py, 1969, 12, 31);
            assert_eq!(
                py_to_datum(&v, &DataType::Date(Default::default())).unwrap(),
                Datum::Date(-1)
            );
        });
    }

    #[test]
    fn date_field_rejects_datetime() {
        Python::attach(|py| {
            // datetime is a date subclass; accepting it would silently drop the
            // time-of-day part.
            let v = py_datetime(py, 2024, 1, 1, 0, 0, 0, 0, None);
            let err = py_to_datum(&v, &DataType::Date(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn date_field_rejects_str() {
        Python::attach(|py| {
            let v = "2024-01-01".into_pyobject(py).unwrap();
            let err = py_to_datum(v.as_any(), &DataType::Date(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn time_field_accepts_naive_time() {
        Python::attach(|py| {
            let v = py_time(py, 12, 34, 56, 789_000, None);
            assert_eq!(
                py_to_datum(&v, &DataType::Time(Default::default())).unwrap(),
                Datum::Time(45_296_789)
            );
        });
    }

    #[test]
    fn time_field_rejects_sub_millisecond() {
        Python::attach(|py| {
            // Datum::Time carries millis-of-day; silently truncating micros
            // would change equality semantics.
            let v = py_time(py, 0, 0, 0, 500, None);
            let err = py_to_datum(&v, &DataType::Time(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn time_field_rejects_aware_time() {
        Python::attach(|py| {
            let tz = utc(py);
            let v = py_time(py, 1, 2, 3, 0, Some(&tz));
            let err = py_to_datum(&v, &DataType::Time(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn timestamp_field_accepts_naive_datetime() {
        Python::attach(|py| {
            let v = py_datetime(py, 2024, 1, 1, 0, 0, 0, 123_456, None);
            assert_eq!(
                py_to_datum(&v, &DataType::Timestamp(Default::default())).unwrap(),
                Datum::Timestamp {
                    millis: 1_704_067_200_123,
                    nanos: 456_000,
                }
            );
        });
    }

    #[test]
    fn timestamp_field_pre_epoch_uses_euclidean_split() {
        Python::attach(|py| {
            // 1969-12-31 23:59:59.999999 = -1 µs from epoch
            // → floor millis -1, non-negative nanos remainder 999_000.
            let v = py_datetime(py, 1969, 12, 31, 23, 59, 59, 999_999, None);
            assert_eq!(
                py_to_datum(&v, &DataType::Timestamp(Default::default())).unwrap(),
                Datum::Timestamp {
                    millis: -1,
                    nanos: 999_000,
                }
            );
        });
    }

    #[test]
    fn timestamp_literals_preserve_nanosecond_tails() {
        Python::attach(|py| {
            // Arrow's pandas.Timestamp is a datetime subclass with a
            // nanosecond remainder. Keep this unit independent of pandas.
            let module = pyo3::types::PyModule::from_code(
                py,
                c"import datetime
def stamp(ticks, hours):
    class NanosecondDateTime(datetime.datetime):
        @property
        def nanosecond(self):
            return ticks % 1000
    base = datetime.datetime(1970, 1, 1) + datetime.timedelta(microseconds=ticks // 1000)
    value = NanosecondDateTime(base.year, base.month, base.day, base.hour, base.minute, base.second, base.microsecond)
    if hours is not None:
        value = value.replace(tzinfo=datetime.timezone.utc).astimezone(datetime.timezone(datetime.timedelta(hours=hours)))
    return value
",
                c"ns_literal.py",
                c"ns_literal",
            )
            .unwrap();
            for ticks in [
                i64::MIN + 1,
                i64::MIN + 807,
                1,
                2,
                -1,
                -1_000_001,
                999_999,
                1_000_001,
                i64::MAX,
            ] {
                for hours in [None, Some(0), Some(-5), Some(8)] {
                    let value = module
                        .getattr("stamp")
                        .unwrap()
                        .call1((ticks, hours))
                        .unwrap();
                    let millis = ticks.div_euclid(1_000_000);
                    let nanos = ticks.rem_euclid(1_000_000) as i32;
                    let (data_type, expected) = if hours.is_some() {
                        (
                            DataType::LocalZonedTimestamp(
                                paimon::spec::LocalZonedTimestampType::new(9).unwrap(),
                            ),
                            Datum::LocalZonedTimestamp { millis, nanos },
                        )
                    } else {
                        (
                            DataType::Timestamp(paimon::spec::TimestampType::new(9).unwrap()),
                            Datum::Timestamp { millis, nanos },
                        )
                    };
                    assert_eq!(py_to_datum(&value, &data_type).unwrap(), expected);
                }
            }
        });
    }

    #[test]
    fn timestamp_field_rejects_aware_datetime() {
        Python::attach(|py| {
            // TIMESTAMP is timezone-less; parity with the DataFusion path which
            // refuses zoned literals for it.
            let tz = utc(py);
            let v = py_datetime(py, 2024, 1, 1, 0, 0, 0, 0, Some(&tz));
            let err = py_to_datum(&v, &DataType::Timestamp(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn timestamp_field_rejects_date() {
        Python::attach(|py| {
            let v = py_date(py, 2024, 1, 1);
            let err = py_to_datum(&v, &DataType::Timestamp(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn local_zoned_timestamp_field_accepts_aware_datetime() {
        Python::attach(|py| {
            // 2024-01-01T08:00:00+08:00 == 2024-01-01T00:00:00Z.
            let tz = fixed_offset(py, 8 * 3600);
            let v = py_datetime(py, 2024, 1, 1, 8, 0, 0, 0, Some(&tz));
            assert_eq!(
                py_to_datum(&v, &DataType::LocalZonedTimestamp(Default::default())).unwrap(),
                Datum::LocalZonedTimestamp {
                    millis: 1_704_067_200_000,
                    nanos: 0,
                }
            );
        });
    }

    #[test]
    fn local_zoned_timestamp_field_rejects_naive_datetime() {
        Python::attach(|py| {
            let v = py_datetime(py, 2024, 1, 1, 0, 0, 0, 0, None);
            let err =
                py_to_datum(&v, &DataType::LocalZonedTimestamp(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    /// Build a datetime whose tzinfo subclass returns None from utcoffset() —
    /// naive by Python's definition (docs: "aware if tzinfo is not None AND
    /// utcoffset() does not return None") despite tzinfo being set.
    fn pseudo_naive_datetime(py: Python<'_>) -> Bound<'_, PyAny> {
        let ns = PyDict::new(py);
        py.run(
            c"import datetime
class FloatingTz(datetime.tzinfo):
    def utcoffset(self, dt): return None
    def dst(self, dt): return None
    def tzname(self, dt): return 'FLOATING'
value = datetime.datetime(2024, 1, 1, tzinfo=FloatingTz())",
            None,
            Some(&ns),
        )
        .unwrap();
        ns.get_item("value").unwrap().unwrap()
    }

    #[test]
    fn local_zoned_timestamp_field_rejects_pseudo_naive_tzinfo() {
        Python::attach(|py| {
            // tzinfo is set but utcoffset() is None: astimezone(utc) would
            // interpret the value as process-local time, so the same literal
            // would normalize differently per machine. Must be rejected.
            let v = pseudo_naive_datetime(py);
            let err =
                py_to_datum(&v, &DataType::LocalZonedTimestamp(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn timestamp_field_rejects_pseudo_naive_tzinfo() {
        Python::attach(|py| {
            // Timestamp deliberately rejects ANY tzinfo, even one whose
            // utcoffset() is None: stricter than Python's naive/aware
            // definition, but explicit — the caller strips tzinfo to state
            // wall-clock intent.
            let v = pseudo_naive_datetime(py);
            let err = py_to_datum(&v, &DataType::Timestamp(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    // ---- decimal literals ----

    fn py_decimal<'py>(py: Python<'py>, repr: &str) -> Bound<'py, PyAny> {
        py.import("decimal")
            .unwrap()
            .getattr("Decimal")
            .unwrap()
            .call1((repr,))
            .unwrap()
    }

    fn decimal_type(precision: u32, scale: u32) -> DataType {
        DataType::Decimal(paimon::spec::DecimalType::new(precision, scale).unwrap())
    }

    #[test]
    fn decimal_predicate_literals_preserve_comparison_value() {
        Python::attach(|py| {
            for (text, unscaled, precision, scale) in [
                ("1.235", 1235, 4, 3),
                ("-1.23500000000000000000000000000000000000000", -1235, 4, 3),
                ("123456789.12", 12345678912, 11, 2),
                ("1E-38", 1, 38, 38),
                ("1E+37", 10_i128.pow(37), 38, 0),
                ("0E+100", 0, 10, 2),
            ] {
                let value = py_decimal(py, text);
                assert_eq!(
                    predicate_datum(&value, &decimal_type(10, 2)).unwrap(),
                    Datum::Decimal {
                        unscaled,
                        precision,
                        scale
                    },
                    "{text}"
                );
                // A comparison literal must not relax stored partition values.
                assert!(py_to_datum(&value, &decimal_type(10, 2)).is_err(), "{text}");
            }
            let value = 123456789_i64.into_pyobject(py).unwrap();
            assert_eq!(
                predicate_datum(&value, &decimal_type(10, 2)).unwrap(),
                Datum::Decimal {
                    unscaled: 123456789,
                    precision: 9,
                    scale: 0
                }
            );
            for text in ["1E-76", "1E+75"] {
                assert!(matches!(
                    predicate_datum(&py_decimal(py, text), &decimal_type(10, 2)).unwrap(),
                    Datum::Decimal256 { .. }
                ));
            }
            let max = "9".repeat(76);
            assert_eq!(
                py_to_datum(&py_decimal(py, &max), &decimal_type(76, 0)).unwrap(),
                Datum::Decimal256 {
                    unscaled: max.parse().unwrap(),
                    precision: 76,
                    scale: 0
                }
            );
            for text in ["1E-77", "1E+76"] {
                assert!(predicate_datum(&py_decimal(py, text), &decimal_type(10, 2)).is_err());
            }
        });
    }

    #[test]
    fn decimal_comparison_and_membership_use_literal_scale() {
        Python::attach(|py| {
            let fields = vec![DataField::new(0, "amount".into(), decimal_type(10, 2))];
            for method in [
                "equal",
                "notEqual",
                "lessThan",
                "lessOrEqual",
                "greaterThan",
                "greaterOrEqual",
                "in",
                "notIn",
            ] {
                let node = leaf_dict(py, method, "amount", &[]);
                let literals = PyList::empty(py);
                literals.append(py_decimal(py, "1.235")).unwrap();
                node.set_item("literals", literals).unwrap();
                let predicate = dict_to_predicate(&node, &fields, true).unwrap();
                let Predicate::Leaf { literals, .. } = predicate else {
                    panic!("expected leaf")
                };
                assert_eq!(
                    literals,
                    vec![Datum::Decimal {
                        unscaled: 1235,
                        precision: 4,
                        scale: 3
                    }]
                );
            }
        });
    }

    #[test]
    fn decimal_field_accepts_exact_scale() {
        Python::attach(|py| {
            let v = py_decimal(py, "12.34");
            assert_eq!(
                py_to_datum(&v, &decimal_type(10, 2)).unwrap(),
                Datum::Decimal {
                    unscaled: 1234,
                    precision: 10,
                    scale: 2,
                }
            );
        });
    }

    #[test]
    fn decimal_field_rescales_losslessly() {
        Python::attach(|py| {
            let v = py_decimal(py, "1.5");
            assert_eq!(
                py_to_datum(&v, &decimal_type(10, 2)).unwrap(),
                Datum::Decimal {
                    unscaled: 150,
                    precision: 10,
                    scale: 2,
                }
            );
        });
    }

    #[test]
    fn decimal_field_accepts_scientific_notation() {
        Python::attach(|py| {
            let v = py_decimal(py, "1E+2");
            assert_eq!(
                py_to_datum(&v, &decimal_type(10, 2)).unwrap(),
                Datum::Decimal {
                    unscaled: 10_000,
                    precision: 10,
                    scale: 2,
                }
            );
        });
    }

    #[test]
    fn decimal_field_negative_value() {
        Python::attach(|py| {
            let v = py_decimal(py, "-12.34");
            assert_eq!(
                py_to_datum(&v, &decimal_type(10, 2)).unwrap(),
                Datum::Decimal {
                    unscaled: -1234,
                    precision: 10,
                    scale: 2,
                }
            );
        });
    }

    #[test]
    fn decimal_field_accepts_int_literal() {
        Python::attach(|py| {
            let v = 7i64.into_pyobject(py).unwrap();
            assert_eq!(
                py_to_datum(&v, &decimal_type(10, 2)).unwrap(),
                Datum::Decimal {
                    unscaled: 700,
                    precision: 10,
                    scale: 2,
                }
            );
        });
    }

    #[test]
    fn decimal_zero_fits_full_scale_partition_values() {
        Python::attach(|py| {
            let zero = 0i64.into_pyobject(py).unwrap();
            for precision in [38, 76] {
                let ty = decimal_type(precision, precision);
                let expected = decimal_coefficient(i256::ZERO, precision, precision).unwrap();
                assert_eq!(py_to_datum(&zero, &ty).unwrap(), expected);
                for text in ["0", "0E+1"] {
                    assert_eq!(py_to_datum(&py_decimal(py, text), &ty).unwrap(), expected);
                }
                assert!(py_to_datum(&py_decimal(py, "1"), &ty).is_err());
            }
        });
    }

    #[test]
    fn decimal_field_rejects_rounding() {
        Python::attach(|py| {
            // 0.005 cannot be represented at scale 2 without rounding.
            let v = py_decimal(py, "0.005");
            let err = py_to_datum(&v, &decimal_type(10, 2)).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn decimal_field_rejects_precision_overflow() {
        Python::attach(|py| {
            let v = py_decimal(py, "123.45");
            let err = py_to_datum(&v, &decimal_type(4, 2)).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn decimal_field_rejects_non_finite() {
        Python::attach(|py| {
            for repr in ["NaN", "Infinity", "-Infinity"] {
                let v = py_decimal(py, repr);
                let err = py_to_datum(&v, &decimal_type(10, 2)).unwrap_err();
                assert!(err.is_instance_of::<PyValueError>(py), "{repr}");
            }
        });
    }

    #[test]
    fn decimal_field_rejects_float() {
        Python::attach(|py| {
            // Binary floats are not exact decimal values; requiring
            // decimal.Decimal keeps the conversion lossless.
            let v = 1.5f64.into_pyobject(py).unwrap();
            let err = py_to_datum(&v, &decimal_type(10, 2)).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn decimal_field_rejects_bool() {
        Python::attach(|py| {
            let v = true.into_pyobject(py).unwrap();
            let err = py_to_datum(v.as_any(), &decimal_type(10, 2)).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn binary_fields_preserve_raw_bytes() {
        Python::attach(|py| {
            for dt in [
                DataType::Binary(Default::default()),
                DataType::VarBinary(Default::default()),
            ] {
                for bytes in [vec![], vec![0, 0x80, 0xff]] {
                    let value = PyBytes::new(py, &bytes);
                    assert_eq!(
                        py_to_datum(value.as_any(), &dt).unwrap(),
                        Datum::Bytes(bytes.clone())
                    );
                    let value = PyByteArray::new(py, &bytes);
                    assert_eq!(
                        py_to_datum(value.as_any(), &dt).unwrap(),
                        Datum::Bytes(bytes)
                    );
                }
            }
        });
    }

    #[test]
    fn binary_fields_reject_implicit_string_and_sequence_conversion() {
        Python::attach(|py| {
            for dt in [
                DataType::Binary(Default::default()),
                DataType::VarBinary(Default::default()),
            ] {
                let values = [
                    "text".into_pyobject(py).unwrap().into_any(),
                    42i32.into_pyobject(py).unwrap().into_any(),
                    PyList::new(py, [0, 128, 255]).unwrap().into_any(),
                ];
                for value in values {
                    let error = py_to_datum(&value, &dt).unwrap_err();
                    assert!(error.is_instance_of::<PyValueError>(py));
                    assert!(error.to_string().contains("bytes or bytearray"));
                }
            }
        });
    }

    #[test]
    fn unsupported_field_type_still_not_implemented() {
        Python::attach(|py| {
            // Complex types remain out of scope for literal conversion.
            let v = 0i64.into_pyobject(py).unwrap();
            let dt = DataType::Array(paimon::spec::ArrayType::new(DataType::Int(IntType::new())));
            let err = py_to_datum(&v, &dt).unwrap_err();
            assert!(err.is_instance_of::<pyo3::exceptions::PyNotImplementedError>(py));
        });
    }

    #[test]
    fn value_errors_use_pyvalueerror() {
        Python::attach(|py| {
            let v = 9_999_999_999i64.into_pyobject(py).unwrap();
            let err = py_to_datum(&v, &DataType::Int(Default::default())).unwrap_err();
            assert!(err.is_instance_of::<pyo3::exceptions::PyValueError>(py));
        });
    }

    // ---- between / notBetween ----

    #[test]
    fn between_leaf_converts() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = leaf_dict(py, "between", "id", &[10, 20]);
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            match &pred {
                Predicate::Leaf { op, literals, .. } => {
                    assert_eq!(*op, PredicateOperator::Between);
                    assert_eq!(literals, &[Datum::Int(10), Datum::Int(20)]);
                }
                other => panic!("expected Leaf, got {other:?}"),
            }
        });
    }

    #[test]
    fn not_between_leaf_converts() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = leaf_dict(py, "notBetween", "id", &[10, 20]);
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            match &pred {
                Predicate::Leaf { op, literals, .. } => {
                    assert_eq!(*op, PredicateOperator::NotBetween);
                    assert_eq!(literals, &[Datum::Int(10), Datum::Int(20)]);
                }
                other => panic!("expected Leaf, got {other:?}"),
            }
        });
    }

    #[test]
    fn between_rejects_wrong_literal_count() {
        Python::attach(|py| {
            let fields = test_fields();
            for n in [0, 1, 3] {
                let lits: Vec<i64> = (0..n).collect();
                let dict = leaf_dict(py, "between", "id", &lits);
                let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
                assert!(
                    err.is_instance_of::<PyValueError>(py),
                    "between with {n} lits"
                );
            }
        });
    }

    #[test]
    fn not_between_rejects_wrong_literal_count() {
        Python::attach(|py| {
            let fields = test_fields();
            for n in [0, 1, 3] {
                let lits: Vec<i64> = (0..n).collect();
                let dict = leaf_dict(py, "notBetween", "id", &lits);
                let err = dict_to_predicate(&dict, &fields, true).unwrap_err();
                assert!(
                    err.is_instance_of::<PyValueError>(py),
                    "notBetween with {n} lits"
                );
            }
        });
    }

    #[test]
    fn between_with_string_field_accepts_string_literals() {
        Python::attach(|py| {
            let fields = test_fields();
            let dict = str_leaf_dict(py, "between", "name", &["alpha", "omega"]);
            let pred = dict_to_predicate(&dict, &fields, true).unwrap();
            match &pred {
                Predicate::Leaf { op, literals, .. } => {
                    assert_eq!(*op, PredicateOperator::Between);
                    assert_eq!(
                        literals,
                        &[Datum::String("alpha".into()), Datum::String("omega".into())]
                    );
                }
                other => panic!("expected Leaf, got {other:?}"),
            }
        });
    }
}
