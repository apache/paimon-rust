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

//! File statistics indexed by ORC type id. Java's OrcSimpleStatsExtractor
//! looks up the physical id even for fields without comparable bounds.

use super::{nested::compress, write_error};
use crate::Result;
use arrow_arith::aggregate::{max, max_string, min, min_string};
use arrow_array::{cast::AsArray, types::*, Array, ArrayRef, ArrowPrimitiveType, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use orc_rust::{compression::CompressionType, proto};
use prost::Message;

#[derive(Default)]
pub(super) struct FileStatistics(pub Vec<proto::ColumnStatistics>);

impl FileStatistics {
    pub(super) fn flat(columns: usize) -> Self {
        Self(vec![
            proto::ColumnStatistics {
                number_of_values: Some(0),
                has_null: Some(false),
                ..Default::default()
            };
            columns + 1
        ])
    }

    pub(super) fn add_batch(&mut self, batch: &RecordBatch) {
        let root = &mut self.0[0];
        root.number_of_values = Some(root.number_of_values() + batch.num_rows() as u64);
        root.has_null = Some(false);
        for (index, array) in batch.columns().iter().enumerate() {
            self.add(index + 1, array);
        }
    }

    // Called before compacting this column's nulls, after compacting its parents.
    pub(super) fn add(&mut self, id: usize, array: &ArrayRef) {
        if id == self.0.len() {
            self.0.push(proto::ColumnStatistics::default());
        }
        let col = &mut self.0[id];
        let prior = col.number_of_values();
        let count = array.len() - array.null_count();
        col.number_of_values = Some(prior + count as u64);
        col.has_null = Some(col.has_null() || array.null_count() != 0);
        if count == 0 {
            return;
        }
        match array.data_type() {
            DataType::Boolean => {
                let buckets = col
                    .bucket_statistics
                    .get_or_insert_with(|| proto::BucketStatistics { count: vec![0] });
                buckets.count[0] += array.as_boolean().true_count() as u64;
            }
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                let (lo, hi, sum) = match array.data_type() {
                    DataType::Int8 => integer::<Int8Type>(array),
                    DataType::Int16 => integer::<Int16Type>(array),
                    DataType::Int32 => integer::<Int32Type>(array),
                    _ => integer::<Int64Type>(array),
                };
                let s = col.int_statistics.get_or_insert_default();
                s.minimum = Some(lo.min(s.minimum.unwrap_or(lo)));
                s.maximum = Some(hi.max(s.maximum.unwrap_or(hi)));
                s.sum = if prior == 0 {
                    sum
                } else {
                    s.sum.zip(sum).and_then(|(a, b)| a.checked_add(b))
                };
            }
            DataType::Date32 => {
                let (lo, hi): (i32, i32) = range::<Date32Type, _>(array);
                let s = col.date_statistics.get_or_insert_default();
                s.minimum = Some(lo.min(s.minimum.unwrap_or(lo)));
                s.maximum = Some(hi.max(s.maximum.unwrap_or(hi)));
            }
            DataType::Float32 | DataType::Float64 => {
                let (lo, hi, sum) = match array.data_type() {
                    DataType::Float32 => floating::<Float32Type>(array),
                    _ => floating::<Float64Type>(array),
                };
                // Arrow's total ordering puts NaNs at the extremes. Once we lose
                // trustworthy bounds, later stripes cannot re-establish them.
                if lo.is_nan() || hi.is_nan() || (prior != 0 && col.double_statistics.is_none()) {
                    col.double_statistics = None;
                    return;
                }
                let s = col.double_statistics.get_or_insert_default();
                if s.minimum.is_none_or(|old| lo.total_cmp(&old).is_lt()) {
                    s.minimum = Some(lo);
                }
                if s.maximum.is_none_or(|old| hi.total_cmp(&old).is_gt()) {
                    s.maximum = Some(hi);
                }
                s.sum = Some(s.sum() + sum);
            }
            DataType::Binary | DataType::LargeBinary => {
                let s = col.binary_statistics.get_or_insert_default();
                let bytes = match array.data_type() {
                    DataType::Binary => byte_count(array.as_binary::<i32>()),
                    _ => byte_count(array.as_binary::<i64>()),
                };
                s.sum = Some(s.sum() + bytes);
            }
            DataType::Utf8 | DataType::LargeUtf8 => {
                let (lo, hi, bytes) = match array.data_type() {
                    DataType::Utf8 => (
                        min_string(array.as_string::<i32>()),
                        max_string(array.as_string::<i32>()),
                        byte_count(array.as_string::<i32>()),
                    ),
                    _ => (
                        min_string(array.as_string::<i64>()),
                        max_string(array.as_string::<i64>()),
                        byte_count(array.as_string::<i64>()),
                    ),
                };
                let (lo, hi) = (lo.unwrap(), hi.unwrap());
                let s = col.string_statistics.get_or_insert_default();
                s.sum = Some(s.sum() + bytes);
                // Avoid unbounded footer growth and never publish a truncated
                // string as an exact bound.
                if lo.len().max(hi.len()) > 1024 || (prior != 0 && s.minimum.is_none()) {
                    s.minimum = None;
                    s.maximum = None;
                    return;
                }
                if s.minimum.as_deref().is_none_or(|old| lo < old) {
                    s.minimum = Some(lo.to_owned());
                }
                if s.maximum.as_deref().is_none_or(|old| hi > old) {
                    s.maximum = Some(hi.to_owned());
                }
            }
            DataType::Timestamp(unit, zone) => {
                let (lo, hi): (i64, i64) = match unit {
                    TimeUnit::Second => range::<TimestampSecondType, _>(array),
                    TimeUnit::Millisecond => range::<TimestampMillisecondType, _>(array),
                    TimeUnit::Microsecond => range::<TimestampMicrosecondType, _>(array),
                    TimeUnit::Nanosecond => range::<TimestampNanosecondType, _>(array),
                };
                let (Some(lo), Some(hi)) = (timestamp(lo, unit), timestamp(hi, unit)) else {
                    col.timestamp_statistics = None;
                    return;
                };
                // Java's extractor goes through java.sql.Timestamp, which uses
                // the Julian calendar before 1582-10-15. The row decoder uses
                // proleptic Gregorian dates. Preserve counts without unsafe bounds.
                if zone.is_none() && lo.0 < -12_219_292_800_000 {
                    col.timestamp_statistics = None;
                    return;
                }
                if prior > 0 && col.timestamp_statistics.is_none() {
                    return;
                }
                let s = col.timestamp_statistics.get_or_insert_default();
                if s.minimum_utc
                    .zip(s.minimum_nanos)
                    .is_none_or(|old| lo < old)
                {
                    s.minimum_utc = Some(lo.0);
                    s.minimum_nanos = Some(lo.1);
                }
                if s.maximum_utc
                    .zip(s.maximum_nanos)
                    .is_none_or(|old| hi > old)
                {
                    s.maximum_utc = Some(hi.0);
                    s.maximum_nanos = Some(hi.1);
                }
            }
            _ => {}
        }
    }

    // orc-rust 0.9 emits a footer without statistics. Repeated protobuf
    // fields can be appended to the existing message, and compressed ORC
    // blocks are independent. No need to re-read or rewrite earlier stripes.
    pub(super) fn finish_flat(
        self,
        mut bytes: Vec<u8>,
        codec: Option<CompressionType>,
    ) -> Result<Vec<u8>> {
        let end = bytes.len() - 1;
        let start = end - bytes[end] as usize;
        let mut ps = proto::PostScript::decode(&bytes[start..end])
            .map_err(|e| write_error(e, "Invalid ORC postscript"))?;
        let stats = proto::Footer {
            statistics: self.0,
            ..Default::default()
        };
        let extra = compress(codec, &stats.encode_to_vec())?;
        ps.footer_length = Some(ps.footer_length() + extra.len() as u64);
        bytes.truncate(start);
        bytes.extend(extra);
        bytes.extend(ps.encode_to_vec());
        bytes.push(ps.encoded_len() as u8);
        Ok(bytes)
    }
}

// Called only for arrays containing at least one non-null value.
fn range<T: ArrowPrimitiveType, V: From<T::Native>>(array: &ArrayRef) -> (V, V) {
    let array = array.as_primitive::<T>();
    (min(array).unwrap().into(), max(array).unwrap().into())
}

fn integer<T: ArrowPrimitiveType>(array: &ArrayRef) -> (i64, i64, Option<i64>)
where
    i64: From<T::Native>,
{
    let (lo, hi) = range::<T, i64>(array);
    let sum = array
        .as_primitive::<T>()
        .iter()
        .flatten()
        .try_fold(0i64, |acc, n| acc.checked_add(i64::from(n)));
    (lo, hi, sum)
}

fn floating<T: ArrowPrimitiveType>(array: &ArrayRef) -> (f64, f64, f64)
where
    f64: From<T::Native>,
{
    let (lo, hi) = range::<T, f64>(array);
    let sum = array
        .as_primitive::<T>()
        .iter()
        .flatten()
        .map(f64::from)
        .sum();
    (lo, hi, sum)
}

fn byte_count<T: ByteArrayType>(array: &arrow_array::GenericByteArray<T>) -> i64 {
    use arrow_buffer::ArrowNativeType;
    let offsets = array.value_offsets();
    if array.null_count() == 0 {
        return (offsets[array.len()] - offsets[0]).as_usize() as i64;
    }
    (0..array.len())
        .filter(|&i| array.is_valid(i))
        .map(|i| array.value_length(i).as_usize() as i64)
        .sum()
}

// ORC stores the sub-millisecond part plus one, distinguishing zero from absent.
fn timestamp(value: i64, unit: &TimeUnit) -> Option<(i64, i32)> {
    Some(match unit {
        TimeUnit::Second => (value.checked_mul(1000)?, 1),
        TimeUnit::Millisecond => (value, 1),
        TimeUnit::Microsecond => (
            value.div_euclid(1000),
            (value.rem_euclid(1000) * 1000 + 1) as i32,
        ),
        TimeUnit::Nanosecond => (
            value.div_euclid(1_000_000),
            (value.rem_euclid(1_000_000) + 1) as i32,
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        BinaryArray, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
    };
    use std::sync::Arc;

    #[test]
    fn orc_statistics_merge_only_visible_values_across_batches() {
        let mut stats = FileStatistics::default();
        for (float, n) in [(0.0, i64::MAX), (-0.0, 1), (1.0, -1)] {
            let string: ArrayRef =
                Arc::new(StringArray::from(vec![Some("skip"), Some("中"), None]));
            stats.add(0, &string.slice(1, 2));
            stats.add(
                1,
                &(Arc::new(BinaryArray::from(vec![Some(b"ab".as_slice()), None])) as ArrayRef),
            );
            stats.add(2, &(Arc::new(Float64Array::from(vec![float])) as ArrayRef));
            stats.add(3, &(Arc::new(Int64Array::from(vec![n])) as ArrayRef));
        }
        let cols = &stats.0;
        assert_eq!(cols[0].string_statistics.as_ref().unwrap().sum, Some(9));
        assert_eq!(cols[1].binary_statistics.as_ref().unwrap().sum, Some(6));
        let float = cols[2].double_statistics.as_ref().unwrap();
        assert!(float.minimum().is_sign_negative());
        assert_eq!(float.sum, Some(1.0));
        assert_eq!(cols[3].int_statistics.as_ref().unwrap().sum, None);
        for value in [f64::NAN, 10.0] {
            stats.add(2, &(Arc::new(Float64Array::from(vec![value])) as ArrayRef));
        }
        assert!(stats.0[2].double_statistics.is_none());
    }

    #[test]
    fn orc_timestamp_statistics_preserve_fraction_and_avoid_julian_bounds() {
        let mut stats = FileStatistics::default();
        let values = |us| Arc::new(TimestampMicrosecondArray::from(vec![us])) as ArrayRef;
        stats.add(0, &values(-1_000_001));
        stats.add(0, &values(123_456));
        let ts = stats.0[0].timestamp_statistics.as_ref().unwrap();
        assert_eq!((ts.minimum_utc(), ts.minimum_nanos()), (-1001, 999001));
        assert_eq!((ts.maximum_utc(), ts.maximum_nanos()), (123, 456001));
        stats.add(0, &values(-62_135_596_800_000_000));
        stats.add(0, &values(1_000_000));
        assert_eq!(stats.0[0].number_of_values(), 4);
        assert!(stats.0[0].timestamp_statistics.is_none());
    }
}
