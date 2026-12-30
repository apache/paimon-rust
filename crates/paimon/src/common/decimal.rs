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

//! Decimal coefficients shared by the row, file and Arrow encodings.

use arrow_buffer::i256;

/// BigInteger.toByteArray removes redundant sign bytes, retaining at least one.
pub(crate) fn minimal_bytes(mut bytes: &[u8]) -> &[u8] {
    while bytes.len() > 1
        && ((bytes[0] == 0 && bytes[1] < 128) || (bytes[0] == 255 && bytes[1] >= 128))
    {
        bytes = &bytes[1..];
    }
    bytes
}

pub(crate) fn decode_decimal256(bytes: &[u8]) -> Option<i256> {
    let bytes = minimal_bytes(bytes);
    let mut padded = [if *bytes.first()? >= 128 { 255 } else { 0 }; 32];
    let start = padded.len().checked_sub(bytes.len())?;
    padded[start..].copy_from_slice(bytes);
    Some(i256::from_be_bytes(padded))
}

/// BigDecimal.toPlainString retains all fractional zeros, including for zero.
pub(crate) fn format_decimal_plain(value: impl ToString, scale: u32) -> String {
    let mut text = value.to_string();
    if scale == 0 {
        return text;
    }
    let sign_len = usize::from(text.starts_with('-'));
    let scale = scale as usize;
    if text.len() - sign_len <= scale {
        let zeros = "0".repeat(scale + 1 + sign_len - text.len());
        text.insert_str(sign_len, &zeros);
    }
    text.insert(text.len() - scale, '.');
    text
}

/// Parse only the digits needed by the target, so a long mantissa or exponent
/// never requires a large power of ten. Invalid text is an error; a valid
/// number exceeding target precision returns NULL, as Decimal.fromBigDecimal.
pub(crate) fn decimal_text(text: &str, precision: u32, scale: u32) -> crate::Result<Option<i256>> {
    // BigDecimal accepts BMP decimal digits; BinaryStringUtils integer casts
    // deliberately use a different ASCII-only grammar.
    let normalized;
    let text = if text.is_ascii() {
        text
    } else {
        normalized = text
            .chars()
            .map(|ch| {
                crate::common::number::java_decimal_digit(ch)
                    .map_or(ch, |digit| char::from(b'0' + digit))
            })
            .collect::<String>();
        &normalized
    };
    let invalid_text = || invalid(format!("Invalid decimal value: {text}"));
    let (mantissa, exponent) = text
        .split_once(['e', 'E'])
        .map_or(Ok((text, 0)), |(m, e)| {
            e.parse::<i64>().map(|e| (m, e)).map_err(|_| invalid_text())
        })?;
    let negative = mantissa.starts_with('-');
    let mantissa = mantissa.strip_prefix(['-', '+']).unwrap_or(mantissa);
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return Err(invalid_text());
    }
    // BigDecimal checks the adjusted input scale, rather than the exponent
    // alone: 0e2147483648 is valid, but 0e-2147483648 is not.
    let input_scale = (fraction.len() as i64)
        .checked_sub(exponent)
        .and_then(|scale| i32::try_from(scale).ok())
        .ok_or_else(invalid_text)?;
    let digits = format!("{whole}{fraction}");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Ok(Some(i256::ZERO));
    }
    let shift = i64::from(scale) - i64::from(input_scale);
    let power = shift.abs();
    // Match setScale's checkScale and BigInteger.TEN.pow supported-range
    // check. Java evaluates this before target precision, except for zero.
    let max_magnitude_length = i64::from(i32::MAX) / 32 + 1;
    if power > i64::from(i32::MAX) || 4 * power / 32 > max_magnitude_length {
        return Err(invalid(
            "Decimal scale conversion exceeds Java's supported range",
        ));
    }
    let kept = digits.len() as i64 + shift.min(0);
    if kept + shift.max(0) > i64::from(precision) {
        return Ok(None);
    }
    let (mut value, round) = if kept > 0 {
        let kept = kept as usize;
        (
            digits[..kept].parse::<i256>().map_err(|_| invalid_text())?,
            digits.as_bytes().get(kept).is_some_and(|b| *b >= b'5'),
        )
    } else {
        (i256::ZERO, kept == 0 && digits.as_bytes()[0] >= b'5')
    };
    if shift > 0 {
        value *= i256::from(10).wrapping_pow(shift as u32);
    }
    value += i256::from(i32::from(round));
    if !arrow_data::decimal::is_validate_decimal256_precision(value, precision as u8) {
        return Ok(None);
    }
    Ok(Some(if negative { -value } else { value }))
}

fn invalid(message: impl Into<String>) -> crate::Error {
    crate::Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}
