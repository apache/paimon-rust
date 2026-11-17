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

use super::{FilePredicates, FormatFileReader, FormatFileWriter, FormatWriteResult};
use crate::arrow::shredding::{map::MapShreddingReadPlan, ShreddingReadPlan};
use crate::common::date_time::local_offset;
use crate::io::{FileRead, FileWrite, OutputFile};
use crate::spec::{
    is_row_tracking_column, DataField, DataType, Datum, Predicate, PredicateOperator,
};
use crate::table::{ArrowRecordBatchStream, RowRange};
use crate::Error;
use arrow_array::{
    Array, ArrayRef, GenericStringArray, LargeStringArray, ListArray, MapArray, OffsetSizeTrait,
    RecordBatch, RecordBatchOptions, StringArray, StructArray,
};
use arrow_schema::{DataType as ArrowDataType, SchemaRef};
use async_trait::async_trait;
use base64::Engine;
use bytes::Bytes;
use futures::{future::BoxFuture, StreamExt};
use jiff::tz::{TimeZone, TimeZoneDatabase};
use orc_rust::array_decoder::{array_decoder_factory, NaiveStripeDecoder};
use orc_rust::compression::CompressionType;
use orc_rust::predicate::PredicateValue;
use orc_rust::projection::ProjectionMask;
use orc_rust::reader::AsyncChunkReader;
use orc_rust::{ArrowReaderBuilder, RowSelection};
use std::collections::HashMap;
use std::error::Error as StdError;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

mod nested;
mod statistics;
use statistics::FileStatistics;

// Unlike a read failure, an encoding failure (e.g. an unrepresentable
// timestamp) identifies invalid input to the writer.
fn write_error<E: StdError + Send + Sync + 'static>(error: E, context: &str) -> Error {
    Error::DataInvalid {
        message: format!("{context}: {error}"),
        source: Some(Box::new(error)),
    }
}

const DEFAULT_BATCH_SIZE: usize = 8192;
const ORC_IN_PREDICATE_MAX_LITERALS: usize = 20;

pub(crate) struct OrcFormatReader {
    legacy_time_zone: Option<String>,
}

impl OrcFormatReader {
    pub(crate) fn with_options(options: &HashMap<String, String>) -> Self {
        // Java Paimon defaults to its legacy LTZ representation. The embedding
        // engine supplies the JVM's zone, not the SQL session's display zone.
        Self {
            legacy_time_zone: crate::spec::CoreOptions::new(options)
                .orc_legacy_ltz_zone()
                .map(str::to_owned),
        }
    }
}

// OpenJDK ZoneInfoFile starts its transition table at 1900-01-01T00:00:00Z.
// Before the first entry, java.util.TimeZone uses the zone's last standard offset.
const JAVA_ZONEINFO_START: i64 = -2_208_988_800;

fn java_raw_offset_seconds(zone: &TimeZone) -> i32 {
    // IANA models winter time in these zones as negative DST. The JDK
    // represents the same rules with winter as standard and nonnegative DST.
    match zone.iana_name() {
        Some("Europe/Dublin" | "Eire" | "Africa/Casablanca" | "Africa/El_Aaiun") => 0,
        Some("Africa/Windhoek") => 3600,
        _ => {
            let last = zone.to_offset_info(jiff::Timestamp::MAX);
            if last.dst().is_std() {
                return last.offset().seconds();
            }
            zone.preceding(jiff::Timestamp::MAX)
                .find(|transition| transition.dst().is_std())
                .map_or(last.offset(), |transition| transition.offset())
                .seconds()
        }
    }
}

/// TZif can express a weekday on/after the 24th as a fourth weekday plus
/// a clock past 24:00. OpenJDK ZoneInfoFile builds its final SimpleTimeZone
/// from the normalized weekday and interprets a day-of-month >= 24 as "last".
/// For example, the fourth Thursday at 50:00 becomes the last Saturday at 02:00.
fn java_recurring_rule(rule: &str) -> String {
    fn transition(rule: &str) -> Option<String> {
        let (date, clock) = rule.strip_prefix('M')?.split_once('/')?;
        let mut date = date.split('.');
        let month = date.next()?;
        let week: u32 = date.next()?.parse().ok()?;
        let weekday: u32 = date.next()?.parse().ok()?;
        let hours_end = clock.find(':').unwrap_or(clock.len());
        let hours: u32 = clock[..hours_end].parse().ok()?;
        let days = hours / 24;
        if !(1..=4).contains(&week) || (week - 1) * 7 + 1 + days < 24 {
            return None;
        }
        Some(format!(
            "M{month}.5.{}/{}{}",
            (weekday + days) % 7,
            hours % 24,
            &clock[hours_end..]
        ))
    }
    rule.split(',')
        .map(|part| transition(part).unwrap_or_else(|| part.to_owned()))
        .collect::<Vec<_>>()
        .join(",")
}

enum LegacyLtzZone {
    Zone {
        zone: TimeZone,
        raw_offset: i32,
        // Inclusive start as (epoch second, millisecond within the second).
        tail: Option<((i64, i64), TimeZone)>,
    },
    SystemVDaylight(i32),
    Fixed(i32),
}

impl LegacyLtzZone {
    fn parse(id: &str) -> crate::Result<Self> {
        let name = java_ltz_zone_id(id);
        let standard_hours = match name {
            "SystemV/AST4ADT" => Some(-4),
            "SystemV/EST5EDT" => Some(-5),
            "SystemV/CST6CDT" => Some(-6),
            "SystemV/MST7MDT" => Some(-7),
            "SystemV/PST8PDT" => Some(-8),
            "SystemV/YST9YDT" => Some(-9),
            _ => None,
        };
        if let Some(hours) = standard_hours {
            return Ok(Self::SystemVDaylight(hours * 3600));
        }
        if let Some(custom) = id.strip_prefix("GMT").filter(|s| s.starts_with(['+', '-'])) {
            let invalid = || Error::DataInvalid {
                message: format!("Invalid legacy ORC LTZ zone {id}"),
                source: None,
            };
            let digits = &custom[1..];
            let (hours, minutes) = match digits.split_once(':') {
                Some((h, m)) if h.len() <= 2 && m.len() == 2 => {
                    (if h.is_empty() { "0" } else { h }, m)
                }
                None if digits.len() > 2 && digits.is_ascii() => digits.split_at(digits.len() - 2),
                None => (digits, "00"),
                _ => return Err(invalid()),
            };
            let number = |s: &str| {
                if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid());
                }
                s.parse::<i32>().map_err(|_| invalid())
            };
            let (h, m) = (number(hours)?, number(minutes)?);
            if h > 23 || m > 59 {
                return Err(invalid());
            }
            let offset = (h * 3600 + m * 60) * if custom.starts_with('-') { -1 } else { 1 };
            return Ok(Self::Fixed(offset));
        }
        let zone = if name.starts_with(['+', '-']) {
            jiff::fmt::temporal::DateTimeParser::new().parse_time_zone(name)
        } else {
            TimeZoneDatabase::bundled().get(name)
        }
        .map_err(|error| Error::DataInvalid {
            message: format!("Invalid legacy ORC LTZ zone {id}: {error}"),
            source: None,
        })?;
        let raw_offset = java_raw_offset_seconds(&zone);
        // ZoneInfoFile retains explicit transitions through 2037. After its last
        // entry the JVM uses the final recurring rules, even if the IANA file
        // has more explicit transitions (e.g. Ramadan exceptions in Palestine).
        let end = jiff::Timestamp::from_second(2_145_916_800).expect("2038 is in range");
        let last = zone
            .preceding(end)
            .next()
            .map(|t| t.timestamp().as_second());
        let tail = if let (Some(last), Some((_, tzif))) = (last, jiff_tzdb::get(name)) {
            // TZif v2+ stores the POSIX rule between two final newlines.
            let rule = tzif
                .strip_suffix(b"\n")
                .and_then(|data| data.rsplit(|&b| b == b'\n').next())
                .and_then(|bytes| std::str::from_utf8(bytes).ok());
            if let Some(rule) = rule.filter(|rule| rule.contains(',')) {
                let recurring = TimeZone::posix(&java_recurring_rule(rule)).map_err(|error| {
                    Error::DataInvalid {
                        message: format!("Invalid TZif recurrence for {id}: {error}"),
                        source: None,
                    }
                })?;
                // ZoneInfo.getTransitionIndex uses the explicit offset for the
                // transition millisecond itself, then the final SimpleTimeZone.
                Some(((last, 1), recurring))
            } else {
                // For finite tables ending before 2037, ZoneInfoFile inserts a
                // raw-offset entry at the start of 2037 in local standard time.
                let raw_start = 2_114_380_800 - i64::from(raw_offset);
                let raw = jiff::tz::Offset::from_seconds(raw_offset).expect("valid zone offset");
                Some(((last, 1).max((raw_start, 0)), TimeZone::fixed(raw)))
            }
        } else {
            None
        };
        Ok(Self::Zone {
            zone,
            raw_offset,
            tail,
        })
    }

    fn offset(&self, value: i64, units_per_second: i64) -> i64 {
        // Match Java's millisecond lookup without overflowing on large seconds
        // or truncating negative, subsecond instants toward zero.
        let seconds = value.div_euclid(units_per_second);
        let millis = value.rem_euclid(units_per_second) * 1000 / units_per_second;
        i64::from(match self {
            Self::Fixed(offset) => *offset,
            Self::Zone { raw_offset, .. } if seconds < JAVA_ZONEINFO_START => *raw_offset,
            Self::Zone {
                tail: Some((start, rule)),
                ..
            } if (seconds, millis) >= *start => local_offset(seconds, rule),
            Self::Zone { zone, .. } => local_offset(seconds, zone),
            Self::SystemVDaylight(standard) if seconds < JAVA_ZONEINFO_START => *standard,
            Self::SystemVDaylight(standard) => {
                // OpenJDK's jdk11_backward defines one SystemV rule set in local
                // wall time for all six zones, with exceptions in 1974 and 1975.
                static RULES: std::sync::LazyLock<[TimeZone; 3]> = std::sync::LazyLock::new(|| {
                    [
                        "STD0DST,M4.5.0,M10.5.0",
                        "STD0DST,J6,M11.5.0",
                        "STD0DST,J54,M10.5.0",
                    ]
                    .map(|rule| TimeZone::posix(rule).expect("valid SystemV transition rule"))
                });
                let local_standard = seconds + i64::from(*standard);
                let rule = match local_standard {
                    126_230_400..157_766_400 => &RULES[1], // 1974
                    157_766_400..189_302_400 => &RULES[2], // 1975
                    _ => &RULES[0],
                };
                *standard + local_offset(local_standard, rule)
            }
        })
    }
}

// java.time.ZoneId.SHORT_IDS defines how the default JVM interprets three-letter IDs.
fn java_ltz_zone_id(zone: &str) -> &str {
    match zone {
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
        "IET" => "America/Indiana/Indianapolis",
        "IST" => "Asia/Kolkata",
        "JST" => "Asia/Tokyo",
        "MIT" => "Pacific/Apia",
        "NET" => "Asia/Yerevan",
        "NST" => "Pacific/Auckland",
        "PLT" => "Asia/Karachi",
        "PNT" => "America/Phoenix",
        "PRT" => "America/Puerto_Rico",
        "PST" => "America/Los_Angeles",
        "SST" => "Pacific/Guadalcanal",
        "VST" => "Asia/Ho_Chi_Minh",
        "SystemV/AST4" => "-04:00",
        "EST" | "SystemV/EST5" => "-05:00",
        "SystemV/CST6" => "-06:00",
        "MST" | "SystemV/MST7" => "-07:00",
        "SystemV/PST8" => "-08:00",
        "SystemV/YST9" => "-09:00",
        "HST" | "SystemV/HST10" => "-10:00",
        _ => zone,
    }
}

fn normalize_legacy_ltz(array: &ArrayRef, zone: &str) -> crate::Result<ArrayRef> {
    if zone == "UTC" {
        return Ok(Arc::clone(array));
    }
    // Arrow casts can merely relabel timezone metadata. Legacy Java Paimon
    // instead adds the JVM offset to the stored UTC instant's numeric value.
    if let ArrowDataType::Timestamp(unit, Some(_)) = array.data_type() {
        let tz = LegacyLtzZone::parse(zone)?;
        macro_rules! shift {
            ($array_type:ty, $factor:expr) => {{
                let input = array
                    .as_any()
                    .downcast_ref::<$array_type>()
                    .ok_or_else(|| Error::DataInvalid {
                        message: "Invalid ORC timestamp array".to_string(),
                        source: None,
                    })?;
                let values = input
                    .iter()
                    .map(|value| {
                        value
                            .map(|value| {
                                let offset = tz.offset(value, $factor);
                                value.checked_add(offset * $factor).ok_or_else(|| {
                                    Error::DataInvalid {
                                        message: "Legacy ORC LTZ timestamp overflow".to_string(),
                                        source: None,
                                    }
                                })
                            })
                            .transpose()
                    })
                    .collect::<crate::Result<Vec<_>>>()?;
                Ok(
                    Arc::new(<$array_type>::from(values).with_timezone_opt(input.timezone()))
                        as ArrayRef,
                )
            }};
        }
        return match unit {
            arrow_schema::TimeUnit::Second => shift!(arrow_array::TimestampSecondArray, 1),
            arrow_schema::TimeUnit::Millisecond => {
                shift!(arrow_array::TimestampMillisecondArray, 1_000)
            }
            arrow_schema::TimeUnit::Microsecond => {
                shift!(arrow_array::TimestampMicrosecondArray, 1_000_000)
            }
            arrow_schema::TimeUnit::Nanosecond => {
                shift!(arrow_array::TimestampNanosecondArray, 1_000_000_000)
            }
        };
    }
    let data = array.to_data();
    if data.child_data().is_empty() {
        return Ok(Arc::clone(array));
    }
    let children = data
        .child_data()
        .iter()
        .map(|child| {
            normalize_legacy_ltz(&arrow_array::make_array(child.clone()), zone).map(|a| a.to_data())
        })
        .collect::<crate::Result<Vec<_>>>()?;
    data.into_builder()
        .child_data(children)
        .build()
        .map(arrow_array::make_array)
        .map_err(|error| Error::DataInvalid {
            message: format!("Invalid nested legacy ORC LTZ array: {error}"),
            source: Some(Box::new(error)),
        })
}

/// Java/PyPaimon store field metadata in a base64 Arrow IPC schema in the ORC
/// user metadata. Keep ORC's physical types and use the IPC schema only for
/// field annotations, as the two formats have different nullability rules.
/// Like Java, ignore unusable optional schemas. Relevant shredding annotations
/// are validated separately by the MAP read plan.
fn with_arrow_field_metadata(
    physical: &SchemaRef,
    metadata: &HashMap<String, Vec<u8>>,
) -> SchemaRef {
    let Some(encoded) = metadata.get("ARROW:schema") else {
        return physical.clone();
    };
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .unwrap_or_else(|_| encoded.clone());
    let bytes = if decoded.starts_with(&[255; 4]) && decoded.len() >= 8 {
        &decoded[8..]
    } else {
        decoded.as_slice()
    };
    let Some(ipc_fields) = arrow_ipc::root_as_message(bytes)
        .ok()
        .and_then(|message| message.header_as_schema())
        .and_then(|schema| schema.fields())
    else {
        return physical.clone();
    };
    // Decoding Arrow types is unnecessary and can panic on a schema which is
    // structurally valid but has an unsupported or incomplete field type.
    let annotations = ipc_fields
        .iter()
        .filter_map(|field| {
            let name = field.name()?;
            let metadata = field
                .custom_metadata()?
                .iter()
                .filter_map(|entry| Some((entry.key()?.to_string(), entry.value()?.to_string())))
                .collect::<HashMap<_, _>>();
            Some((name, metadata))
        })
        .collect::<HashMap<_, _>>();
    let fields = physical
        .fields()
        .iter()
        .map(|field| match annotations.get(field.name().as_str()) {
            Some(metadata) => Arc::new(field.as_ref().clone().with_metadata(metadata.clone())),
            None => field.clone(),
        })
        .collect::<Vec<_>>();
    Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        physical.metadata().clone(),
    ))
}

fn orc_error<E>(error: E, context: &str) -> Error
where
    E: StdError + Send + Sync + 'static,
{
    if let Some(error) = find_fork_error(&error) {
        return error;
    }
    Error::UnexpectedError {
        message: format!("{context}: {error}"),
        source: Some(Box::new(error)),
    }
}

fn find_fork_error(error: &(dyn StdError + 'static)) -> Option<Error> {
    if let Some(Error::ProcessForkUnsupported { message }) = error.downcast_ref::<Error>() {
        return Some(Error::ProcessForkUnsupported {
            message: message.clone(),
        });
    }
    // `std::io::Error::source` does not expose the custom error stored by
    // `Error::other`, so inspect it explicitly before following normal sources.
    if let Some(io_error) = error.downcast_ref::<std::io::Error>() {
        if let Some(source) = io_error.get_ref() {
            if let Some(error) = find_fork_error(source) {
                return Some(error);
            }
        }
    }
    error.source().and_then(find_fork_error)
}

const ORC_STRIPE_SIZE: usize = 64 * 1024 * 1024;
const ORC_WORKER_COUNT: usize = 4;
static NEXT_ORC_WRITER_ID: AtomicU64 = AtomicU64::new(1);
static ORC_WORKER_POOL: Mutex<Option<Vec<mpsc::UnboundedSender<WriterCommand>>>> = Mutex::new(None);

/// `orc-rust` exposes a synchronous writer. Drain completed stripes into
/// Paimon's async FileWrite so a file does not retain every input batch.
pub(crate) struct OrcFormatWriter {
    schema: SchemaRef,
    physical_schema: SchemaRef,
    worker: mpsc::UnboundedSender<WriterCommand>,
    writer_id: u64,
    output: Box<dyn FileWrite>,
    pending_bytes: usize,
    pending_rows: usize,
    bytes_written: usize,
}

enum WriterCommand {
    Create(
        u64,
        SchemaRef,
        OrcWriteOptions,
        oneshot::Sender<crate::Result<()>>,
    ),
    Write(u64, RecordBatch, oneshot::Sender<crate::Result<()>>),
    Flush(u64, oneshot::Sender<crate::Result<Vec<u8>>>),
    Close(u64, oneshot::Sender<crate::Result<Vec<u8>>>),
    Drop(u64),
}

enum WorkerWriter {
    Flat(FlatWriter),
    Nested(nested::NestedWriter),
}

struct FlatWriter {
    writer: orc_rust::ArrowWriter<SharedBuffer>,
    encoded: Arc<Mutex<Vec<u8>>>,
    codec: Option<CompressionType>,
    statistics: FileStatistics,
}

impl FlatWriter {
    fn write(&mut self, batch: &RecordBatch) -> crate::Result<()> {
        self.writer
            .write(batch)
            .map_err(|e| write_error(e, "Failed to write ORC batch"))?;
        self.statistics.add_batch(batch);
        Ok(())
    }

    fn close(self) -> crate::Result<Vec<u8>> {
        self.writer
            .close()
            .map_err(|e| write_error(e, "Failed to close ORC writer"))?;
        let bytes = std::mem::take(&mut *self.encoded.lock().unwrap());
        self.statistics.finish_flat(bytes, self.codec)
    }
}

#[derive(Clone)]
struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Java's OrcWriterFactory uses the per-file codec only in the absence of orc.compress.
pub(crate) fn orc_compression<'a>(
    compression: &'a str,
    options: Option<&'a HashMap<String, String>>,
) -> &'a str {
    options
        .and_then(|options| options.get("orc.compress"))
        .map(String::as_str)
        .unwrap_or(compression)
}

pub(crate) fn validate_orc_compression(
    compression: &str,
    options: Option<&HashMap<String, String>>,
) -> crate::Result<Option<CompressionType>> {
    let compression = orc_compression(compression, options);
    let codec = match compression.to_ascii_lowercase().as_str() {
        "" | "none" | "uncompressed" => None,
        "zstd" => {
            // orc-rust 0.9 uses ZSTD level 0 (the library default) and
            // exposes no level setter. Never silently override an explicit level.
            if let Some((key, value)) = options.and_then(|options| {
                ["orc.compression.zstd.level", "file.compression.zstd-level"]
                    .into_iter()
                    .find_map(|key| options.get(key).map(|value| (key, value)))
            }) {
                if !matches!(
                    value.parse::<i32>(),
                    Ok(0 | zstd::DEFAULT_COMPRESSION_LEVEL)
                ) {
                    return Err(Error::Unsupported {
                        message: format!("ORC writer cannot honor {key}={value}, only the ZSTD library default is supported"),
                    });
                }
            }
            Some(CompressionType::Zstd)
        }
        "snappy" => Some(CompressionType::Snappy),
        "zlib" => Some(CompressionType::Zlib),
        "lz4" => Some(CompressionType::Lz4),
        "lzo" => Some(CompressionType::Lzo),
        _ => {
            return Err(Error::Unsupported {
                message: format!(
                    "ORC compression '{compression}' is not supported by the current writer"
                ),
            })
        }
    };
    Ok(codec)
}

#[derive(Clone, Copy)]
struct StringBound {
    length: u32,
    fixed: bool,
}

impl StringBound {
    fn of(ty: &DataType) -> Option<Self> {
        match ty {
            DataType::Char(t) => Some(Self {
                length: t.length() as u32,
                fixed: true,
            }),
            DataType::VarChar(t) if t.length() < crate::spec::VarCharType::MAX_LENGTH => {
                Some(Self {
                    length: t.length(),
                    fixed: false,
                })
            }
            _ => None,
        }
    }

    // Apply the declared width only when encoding the ORC leaf.
    fn apply(self, array: &ArrayRef) -> crate::Result<ArrayRef> {
        match array.data_type() {
            ArrowDataType::Utf8 => self.fit::<i32>(array),
            ArrowDataType::LargeUtf8 => self.fit::<i64>(array),
            _ => Err(Error::DataInvalid {
                message: format!("Expected an ORC string, got {}", array.data_type()),
                source: None,
            }),
        }
    }

    fn fit<O: OffsetSizeTrait>(self, array: &ArrayRef) -> crate::Result<ArrayRef> {
        use arrow_array::builder::GenericStringBuilder;
        let strings = array
            .as_any()
            .downcast_ref::<GenericStringArray<O>>()
            .unwrap();
        let width = self.length as usize;
        if self.fixed
            && (strings.len() - strings.null_count()).saturating_mul(width) > O::MAX_OFFSET
        {
            return Err(Error::DataInvalid {
                message: "Padded ORC CHAR column exceeds Arrow offset capacity".into(),
                source: None,
            });
        }
        // Allocate only when the first string actually changes. Count Unicode
        // code points and preserve trailing spaces in VARCHAR.
        let mut builder: Option<GenericStringBuilder<O>> = None;
        for (i, value) in strings.iter().enumerate() {
            let Some(s) = value else {
                if let Some(b) = &mut builder {
                    b.append_null();
                }
                continue;
            };
            let end = if s.len() > width {
                s.char_indices().nth(width).map_or(s.len(), |(i, _)| i)
            } else {
                s.len()
            };
            let text = &s[..end];
            let spaces = if self.fixed {
                width - text.chars().count()
            } else {
                0
            };
            if builder.is_none() && text.len() == s.len() && spaces == 0 {
                continue;
            }
            let b = builder.get_or_insert_with(|| {
                let mut b = GenericStringBuilder::<O>::with_capacity(strings.len(), 0);
                b.extend(strings.iter().take(i));
                b
            });
            if b.values_slice().len().saturating_add(text.len() + spaces) > O::MAX_OFFSET {
                return Err(Error::DataInvalid {
                    message: "Padded ORC CHAR column exceeds Arrow offset capacity".into(),
                    source: None,
                });
            }
            if spaces == 0 {
                b.append_value(text);
            } else {
                use std::fmt::Write;
                write!(b, "{text:<width$}").unwrap();
                b.append_value("");
            }
        }
        Ok(match builder {
            Some(mut b) => Arc::new(b.finish()),
            None => array.clone(),
        })
    }
}

pub(crate) struct OrcWriteOptions {
    codec: Option<CompressionType>,
    // Indexed by ORC column id, including the root but not Arrow's MAP entries wrapper.
    bounds: Vec<Option<StringBound>>,
}

fn field_type<'a>(fields: &'a [DataField], index: usize, name: &str) -> Option<&'a DataType> {
    fields
        .get(index)
        .filter(|f| f.name() == name)
        .or_else(|| fields.iter().find(|f| f.name() == name))
        .map(DataField::data_type)
}

// ORC ROW fields use names. MAP key/value names vary across Arrow producers.
fn child_type<'a>(parent: &'a DataType, index: usize, name: &str) -> Option<&'a DataType> {
    match parent {
        DataType::Row(row) => field_type(row.fields(), index, name),
        DataType::Array(array) => Some(array.element_type()),
        DataType::Map(map) if index == 0 => Some(map.key_type()),
        DataType::Map(map) => Some(map.value_type()),
        DataType::Multiset(set) if index == 0 => Some(set.element_type()),
        _ => None,
    }
}

/// Validate the codec and physical schema before opening any output. orc-rust
/// 0.9 still panics for unsupported leaf encoders.
pub(crate) fn validate_orc_writer<'a>(
    fields: impl IntoIterator<Item = &'a arrow_schema::FieldRef>,
    logical_fields: Option<&[DataField]>,
    compression: &str,
    options: Option<&HashMap<String, String>>,
) -> crate::Result<OrcWriteOptions> {
    let codec = validate_orc_compression(compression, options)?;
    let mut bounds = vec![None];
    for (i, field) in fields.into_iter().enumerate() {
        let logical = logical_fields.and_then(|fields| field_type(fields, i, field.name()));
        validate_field(field, logical, options, &mut bounds)?;
    }
    Ok(OrcWriteOptions { codec, bounds })
}

fn validate_field(
    field: &arrow_schema::FieldRef,
    logical: Option<&DataType>,
    options: Option<&HashMap<String, String>>,
    bounds: &mut Vec<Option<StringBound>>,
) -> crate::Result<()> {
    // These have ordinary Arrow representations, but Java's OrcTypeUtil
    // cannot construct a reader for the corresponding logical types.
    if let Some(
        ty @ (DataType::Vector(_)
        | DataType::Variant(_)
        | DataType::Geometry(_)
        | DataType::Geography(_)),
    ) = logical
    {
        return Err(Error::Unsupported {
            message: format!(
                "ORC writer does not support column '{}' ({ty})",
                field.name()
            ),
        });
    }
    // Deserialized schemas can contain lengths outside the constructor's range.
    match logical {
        Some(DataType::Char(t)) => {
            crate::spec::CharType::new(t.length())?;
        }
        Some(DataType::VarChar(t)) => {
            crate::spec::VarCharType::new(t.length())?;
        }
        _ => {}
    }
    bounds.push(logical.and_then(StringBound::of));
    let mut visit = |(i, child): (usize, &arrow_schema::FieldRef)| {
        let ty = logical.and_then(|parent| child_type(parent, i, child.name()));
        validate_field(child, ty, options, bounds)
    };
    let supported = match field.data_type() {
        ArrowDataType::Decimal256(_, _) => {
            return Err(Error::Unsupported {
                message: format!(
                    "ORC decimal precision cannot exceed 38 for column '{}'",
                    field.name()
                ),
            });
        }
        ArrowDataType::List(child) | ArrowDataType::LargeList(child) => return visit((0, child)),
        ArrowDataType::Map(entries, _) => {
            if let ArrowDataType::Struct(fields) = entries.data_type() {
                if fields.len() == 2 {
                    return fields.iter().enumerate().try_for_each(visit);
                }
            }
            false
        }
        ArrowDataType::Struct(fields) => {
            if fields.is_empty() {
                return Err(Error::Unsupported {
                    message: format!(
                        "ORC cannot round-trip empty ROW<> column '{}'",
                        field.name()
                    ),
                });
            }
            return fields.iter().enumerate().try_for_each(visit);
        }
        ArrowDataType::Float32
        | ArrowDataType::Float64
        | ArrowDataType::Int8
        | ArrowDataType::Int16
        | ArrowDataType::Int32
        | ArrowDataType::Int64
        | ArrowDataType::Utf8
        | ArrowDataType::LargeUtf8
        | ArrowDataType::Binary
        | ArrowDataType::LargeBinary
        | ArrowDataType::Boolean
        | ArrowDataType::Date32
        | ArrowDataType::Time32(arrow_schema::TimeUnit::Millisecond)
        | ArrowDataType::Timestamp(_, None) => true,
        ArrowDataType::Timestamp(_, Some(zone)) if zone.as_ref() == "UTC" => {
            // orc-rust writes TIMESTAMP_INSTANT as epoch time. Java's
            // default legacy reader adds the JVM's local time-zone offset.
            if !options
                .and_then(|options| options.get("orc.timestamp-ltz.legacy.type"))
                .is_some_and(|value| value.eq_ignore_ascii_case("false"))
            {
                return Err(Error::Unsupported {
                        message: format!("ORC TIMESTAMP_LTZ column '{}' requires orc.timestamp-ltz.legacy.type=false", field.name()),
                    });
            }
            true
        }
        _ => false,
    };
    if !supported {
        return Err(Error::Unsupported {
            message: format!(
                "ORC writer does not support column '{}' ({:?})",
                field.name(),
                field.data_type()
            ),
        });
    }
    Ok(())
}

// Java OrcTypeUtil stores TIME as an INT containing milliseconds since midnight.
// Both Arrow representations have the same buffers, including in nested columns.
fn orc_physical_field(field: &arrow_schema::FieldRef) -> arrow_schema::FieldRef {
    let ty = match field.data_type() {
        ArrowDataType::Time32(arrow_schema::TimeUnit::Millisecond) => ArrowDataType::Int32,
        ArrowDataType::List(child) => ArrowDataType::List(orc_physical_field(child)),
        ArrowDataType::Map(entries, sorted) => {
            ArrowDataType::Map(orc_physical_field(entries), *sorted)
        }
        ArrowDataType::Struct(fields) => {
            ArrowDataType::Struct(fields.iter().map(orc_physical_field).collect())
        }
        _ => return field.clone(),
    };
    Arc::new(field.as_ref().clone().with_data_type(ty))
}

impl OrcFormatWriter {
    pub(crate) async fn new(
        output: &OutputFile,
        schema: SchemaRef,
        compression: &str,
        logical_fields: Option<&[DataField]>,
        options: Option<&HashMap<String, String>>,
    ) -> crate::Result<Self> {
        let config = validate_orc_writer(schema.fields(), logical_fields, compression, options)?;
        let physical_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
            schema
                .fields()
                .iter()
                .map(orc_physical_field)
                .collect::<Vec<_>>(),
            schema.metadata().clone(),
        ));
        let output = output.writer().await?;
        let writer_id = NEXT_ORC_WRITER_ID.fetch_add(1, Ordering::Relaxed);
        let worker = orc_worker(writer_id)?;
        let (ready_tx, ready_rx) = oneshot::channel();
        worker
            .send(WriterCommand::Create(
                writer_id,
                physical_schema.clone(),
                config,
                ready_tx,
            ))
            .map_err(|_| worker_stopped())?;
        ready_rx.await.map_err(|_| worker_stopped())??;
        Ok(Self {
            schema,
            physical_schema,
            worker,
            writer_id,
            output,
            pending_bytes: 0,
            pending_rows: 0,
            bytes_written: 0,
        })
    }

    async fn publish_encoded(&mut self, encoded: Vec<u8>) -> crate::Result<()> {
        if !encoded.is_empty() {
            self.bytes_written += encoded.len();
            self.output.write(Bytes::from(encoded)).await?;
        }
        Ok(())
    }
}

impl Drop for OrcFormatWriter {
    fn drop(&mut self) {
        let _ = self.worker.send(WriterCommand::Drop(self.writer_id));
    }
}

fn orc_worker(writer_id: u64) -> crate::Result<mpsc::UnboundedSender<WriterCommand>> {
    let mut pool = ORC_WORKER_POOL.lock().map_err(|_| worker_stopped())?;
    if pool.is_none() {
        let count = std::thread::available_parallelism()
            .map(|count| count.get().min(ORC_WORKER_COUNT))
            .unwrap_or(1);
        let mut workers = Vec::with_capacity(count);
        for index in 0..count {
            let (sender, receiver) = mpsc::unbounded_channel();
            std::thread::Builder::new()
                .name(format!("paimon-orc-writer-{index}"))
                .spawn(move || run_orc_worker(receiver))
                .map_err(|error| Error::UnexpectedError {
                    message: format!("Failed to start ORC writer worker: {error}"),
                    source: Some(Box::new(error)),
                })?;
            workers.push(sender);
        }
        *pool = Some(workers);
    }
    let workers = pool.as_mut().unwrap();
    let index = (writer_id as usize) % workers.len();
    if workers[index].is_closed() {
        let (sender, receiver) = mpsc::unbounded_channel();
        std::thread::Builder::new()
            .name(format!("paimon-orc-writer-{index}"))
            .spawn(move || run_orc_worker(receiver))
            .map_err(|error| Error::UnexpectedError {
                message: format!("Failed to restart ORC writer worker: {error}"),
                source: Some(Box::new(error)),
            })?;
        workers[index] = sender;
    }
    Ok(workers[index].clone())
}

fn run_orc_worker(mut commands: mpsc::UnboundedReceiver<WriterCommand>) {
    let mut writers: HashMap<u64, WorkerWriter> = HashMap::new();
    while let Some(command) = commands.blocking_recv() {
        match command {
            WriterCommand::Create(id, schema, config, done) => {
                let OrcWriteOptions { codec, bounds } = config;
                if schema.fields().iter().any(|f| f.data_type().is_nested())
                    || matches!(codec, Some(CompressionType::Lzo))
                    || bounds.iter().any(Option::is_some)
                {
                    if done.send(Ok(())).is_ok() {
                        writers.insert(
                            id,
                            WorkerWriter::Nested(nested::NestedWriter::new(schema, codec, bounds)),
                        );
                    }
                    continue;
                }
                let encoded = Arc::new(Mutex::new(Vec::new()));
                let statistics = FileStatistics::flat(schema.fields().len());
                let mut builder =
                    orc_rust::ArrowWriterBuilder::new(SharedBuffer(encoded.clone()), schema)
                        .with_stripe_byte_size(usize::MAX);
                if let Some(codec) = codec {
                    builder = builder.with_compression(codec);
                }
                let result = builder.try_build().map_err(|error| Error::DataInvalid {
                    message: format!("Failed to create ORC writer: {error}"),
                    source: Some(Box::new(error)),
                });
                if done
                    .send(result.map(|writer| {
                        writers.insert(
                            id,
                            WorkerWriter::Flat(FlatWriter {
                                writer,
                                encoded,
                                codec,
                                statistics,
                            }),
                        );
                    }))
                    .is_err()
                {
                    writers.remove(&id);
                }
            }
            WriterCommand::Write(id, batch, done) => {
                let result = match writers.get_mut(&id) {
                    Some(WorkerWriter::Nested(writer)) => {
                        writer.write(&batch);
                        Ok(())
                    }
                    Some(WorkerWriter::Flat(state)) => state.write(&batch),
                    None => Err(worker_stopped()),
                };
                let _ = done.send(result);
            }
            WriterCommand::Flush(id, done) => {
                let result = match writers.get_mut(&id) {
                    Some(WorkerWriter::Nested(writer)) => writer.flush(),
                    Some(WorkerWriter::Flat(state)) => state
                        .writer
                        .flush_stripe()
                        .map_err(|e| write_error(e, "Failed to flush ORC stripe"))
                        .map(|_| std::mem::take(&mut *state.encoded.lock().unwrap())),
                    None => Err(worker_stopped()),
                };
                let _ = done.send(result);
            }
            WriterCommand::Close(id, done) => {
                let result = match writers.remove(&id) {
                    Some(WorkerWriter::Nested(writer)) => writer.close(),
                    Some(WorkerWriter::Flat(state)) => state.close(),
                    None => Err(worker_stopped()),
                };
                let _ = done.send(result);
            }
            WriterCommand::Drop(id) => {
                writers.remove(&id);
            }
        }
    }
}

fn worker_stopped() -> Error {
    Error::UnexpectedError {
        message: "ORC writer worker stopped unexpectedly".into(),
        source: None,
    }
}

#[async_trait]
impl FormatFileWriter for OrcFormatWriter {
    async fn write(&mut self, batch: &RecordBatch) -> crate::Result<()> {
        if batch.schema() != self.schema {
            return Err(Error::DataInvalid {
                message: "ORC batch schema differs from file schema".into(),
                source: None,
            });
        }
        let (done, result) = oneshot::channel();
        let encoded = if self.physical_schema != self.schema {
            OrcTemporalReadPlan::convert_batch(batch.clone(), &self.physical_schema)?
        } else {
            batch.clone()
        };
        self.worker
            .send(WriterCommand::Write(self.writer_id, encoded, done))
            .map_err(|_| worker_stopped())?;
        result.await.map_err(|_| worker_stopped())??;
        self.pending_bytes = self
            .pending_bytes
            .saturating_add(batch.get_array_memory_size());
        self.pending_rows = self.pending_rows.saturating_add(batch.num_rows());
        if self.pending_bytes >= ORC_STRIPE_SIZE {
            self.flush().await?;
        }
        Ok(())
    }

    fn num_bytes(&self) -> usize {
        self.bytes_written.saturating_add(self.pending_bytes)
    }
    fn in_progress_size(&self) -> usize {
        self.pending_bytes
    }
    fn pending_rows(&self) -> Option<usize> {
        Some(self.pending_rows)
    }
    async fn flush(&mut self) -> crate::Result<()> {
        if self.pending_rows > 0 {
            let (done, result) = oneshot::channel();
            self.worker
                .send(WriterCommand::Flush(self.writer_id, done))
                .map_err(|_| worker_stopped())?;
            let encoded = result.await.map_err(|_| worker_stopped())??;
            self.pending_bytes = 0;
            self.pending_rows = 0;
            self.publish_encoded(encoded).await?;
        }
        Ok(())
    }
    async fn close(mut self: Box<Self>) -> crate::Result<FormatWriteResult> {
        let (done, result) = oneshot::channel();
        self.worker
            .send(WriterCommand::Close(self.writer_id, done))
            .map_err(|_| worker_stopped())?;
        let encoded = result.await.map_err(|_| worker_stopped())??;
        self.publish_encoded(encoded).await?;
        self.output.close().await?;
        Ok(FormatWriteResult::new(self.bytes_written as u64))
    }
}

fn has_leaf(ty: &DataType, test: fn(&DataType) -> bool) -> bool {
    match ty {
        DataType::Array(a) => has_leaf(a.element_type(), test),
        DataType::Map(m) => has_leaf(m.key_type(), test) || has_leaf(m.value_type(), test),
        DataType::Multiset(m) => has_leaf(m.element_type(), test),
        DataType::Row(r) => r.fields().iter().any(|f| has_leaf(f.data_type(), test)),
        _ => test(ty),
    }
}

fn normalize_orc_char(array: &ArrayRef, logical_type: &DataType) -> crate::Result<ArrayRef> {
    // ORC CHAR pads on disk; the Java ORC reader removes trailing ASCII spaces.
    // Do not trim VARCHAR, Unicode whitespace, or leading spaces.
    let invalid = || Error::DataInvalid {
        message: format!(
            "Unexpected ORC array {} for {logical_type:?}",
            array.data_type()
        ),
        source: None,
    };
    let children = match logical_type {
        DataType::Char(_) => {
            if let Some(strings) = array.as_any().downcast_ref::<StringArray>() {
                return Ok(Arc::new(StringArray::from_iter(
                    strings
                        .iter()
                        .map(|value| value.map(|s| s.trim_end_matches(' '))),
                )));
            }
            if let Some(strings) = array.as_any().downcast_ref::<LargeStringArray>() {
                return Ok(Arc::new(LargeStringArray::from_iter(
                    strings
                        .iter()
                        .map(|value| value.map(|s| s.trim_end_matches(' '))),
                )));
            }
            return Err(invalid());
        }
        DataType::Array(ty) => {
            let values = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(invalid)?;
            vec![normalize_orc_char(values.values(), ty.element_type())?.to_data()]
        }
        DataType::Map(_) | DataType::Multiset(_) => {
            let count_type = DataType::Int(crate::spec::IntType::new());
            let (key_type, value_type) = match logical_type {
                DataType::Map(ty) => (ty.key_type(), ty.value_type()),
                DataType::Multiset(ty) => (ty.element_type(), &count_type),
                _ => unreachable!(),
            };
            let values = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(invalid)?;
            let entries = values
                .entries()
                .to_data()
                .into_builder()
                .child_data(vec![
                    normalize_orc_char(values.keys(), key_type)?.to_data(),
                    normalize_orc_char(values.values(), value_type)?.to_data(),
                ])
                .build()
                .map_err(|e| Error::DataInvalid {
                    message: format!("Invalid normalized ORC CHAR map: {e}"),
                    source: Some(Box::new(e)),
                })?;
            vec![entries]
        }
        DataType::Row(ty) => {
            let values = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(invalid)?;
            values
                .fields()
                .iter()
                .zip(values.columns())
                .map(|(field, column)| {
                    match ty.fields().iter().find(|f| f.name() == field.name()) {
                        Some(field) => {
                            normalize_orc_char(column, field.data_type()).map(|a| a.to_data())
                        }
                        None => Ok(column.to_data()),
                    }
                })
                .collect::<crate::Result<Vec<_>>>()?
        }
        _ => return Ok(Arc::clone(array)),
    };
    array
        .to_data()
        .into_builder()
        .child_data(children)
        .build()
        .map(arrow_array::make_array)
        .map_err(|e| Error::DataInvalid {
            message: format!("Invalid normalized ORC CHAR array: {e}"),
            source: Some(Box::new(e)),
        })
}

fn read_orc_selection(
    builder: ArrowReaderBuilder<OrcFileReader>,
    mut selection: RowSelection,
    batch_size: usize,
) -> ArrowRecordBatchStream {
    async_stream::try_stream! {
        let (factory, schema) = builder.build_async().into_parts();
        let mut factory = *factory.expect("an unpolled ORC stream owns its stripe factory");
        let read_error = |e| orc_error(e, "ORC read error");
        while selection.selects_any() {
            let (next, Some(stripe)) = factory.read_next_stripe().await.map_err(read_error)? else {
                break;
            };
            factory = next;
            let runs = selection.split_off(stripe.number_of_rows());
            if !runs.selects_any() {
                continue;
            }

            // orc-rust 0.9 repeats a partially consumed select run until the end
            // of its stripe. Only a subsequent skip in that same stripe is at risk.
            let needs_split = runs
                .selectors()
                .windows(2)
                .any(|pair| !pair[0].skip && pair[0].row_count > batch_size);
            if !needs_split {
                let decoder = NaiveStripeDecoder::new_with_selection(
                    stripe,
                    schema.clone(),
                    batch_size,
                    Some(runs),
                )
                .map_err(read_error)?;
                for batch in decoder {
                    yield batch.map_err(read_error)?;
                }
                continue;
            }

            // Drive the same column decoders in bounded steps. Skipping before
            // decoding avoids converting excluded values or retaining their
            // nested children in slices passed to CHAR normalization.
            let mut decoders = stripe
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(column, field)| array_decoder_factory(column, field.data_type(), &stripe))
                .collect::<Result<Vec<_>, _>>()
                .map_err(read_error)?;
            let mut runs = Vec::from(runs);
            if runs.last().is_some_and(|run| run.skip) {
                runs.pop();
            }
            for run in runs {
                // skip_values allocates scratch space for lengths and nulls.
                // Bound it independently of tiny output batches.
                let chunk_size = if run.skip { DEFAULT_BATCH_SIZE } else { batch_size };
                for offset in (0..run.row_count).step_by(chunk_size) {
                    let count = (run.row_count - offset).min(chunk_size);
                    if run.skip {
                        for decoder in &mut decoders {
                            decoder.skip_values(count, None).map_err(read_error)?;
                        }
                        continue;
                    }
                    let columns = decoders
                        .iter_mut()
                        .map(|decoder| decoder.next_batch(count, None))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(read_error)?;
                    yield RecordBatch::try_new_with_options(
                        schema.clone(),
                        columns,
                        &RecordBatchOptions::new().with_row_count(Some(count)),
                    )
                    .map_err(|e| orc_error(e, "Failed to build ORC batch"))?;
                }
            }
        }
    }
    .boxed()
}

/// ORC stores seconds and fractional nanoseconds separately. An i64 count of
/// nanoseconds overflows outside 1677..2262, while asking orc-rust for a
/// coarser unit rejects files with extra fractional digits. Its Decimal128(38,9)
/// decoder provides the full epoch nanoseconds for both timestamp kinds.
struct OrcTemporalReadPlan {
    decode_schema: SchemaRef,
    output_schema: SchemaRef,
}

impl OrcTemporalReadPlan {
    fn create(
        schema: impl FnOnce() -> SchemaRef,
        fields: &[DataField],
    ) -> crate::Result<Option<Self>> {
        use arrow_schema::SchemaBuilder;

        let mut temporal = fields
            .iter()
            .filter(|f| {
                has_leaf(f.data_type(), |t| {
                    matches!(
                        t,
                        DataType::Time(_)
                            | DataType::Timestamp(_)
                            | DataType::LocalZonedTimestamp(_)
                    )
                })
            })
            .peekable();
        if temporal.peek().is_none() {
            return Ok(None);
        }
        let projected = schema();
        let mut schemas = None;
        for column in temporal {
            let Some((index, field)) = projected.fields().find(column.name()) else {
                continue;
            };
            let ty = column.data_type();
            let decoded = Self::field(field, ty, true)?;
            let restored = Self::field(field, ty, false)?;
            if decoded != *field || restored != *field {
                let (decode, output) = schemas.get_or_insert_with(|| {
                    (
                        SchemaBuilder::from(projected.as_ref()),
                        SchemaBuilder::from(projected.as_ref()),
                    )
                });
                *decode.field_mut(index) = decoded;
                *output.field_mut(index) = restored;
            }
        }
        Ok(schemas.map(|(decode, output)| Self {
            decode_schema: Arc::new(decode.finish()),
            output_schema: Arc::new(output.finish()),
        }))
    }

    // Keep ORC's nested field names and nullability. The MAP entries Struct
    // has no corresponding logical type, so pass the MAP through to its children.
    fn field(
        field: &arrow_schema::FieldRef,
        logical: &DataType,
        decode: bool,
    ) -> crate::Result<arrow_schema::FieldRef> {
        use arrow_schema::TimeUnit;
        let ty = match (field.data_type(), logical) {
            (ArrowDataType::Int32, DataType::Time(_)) if !decode => {
                ArrowDataType::Time32(TimeUnit::Millisecond)
            }
            (ArrowDataType::Timestamp(_, zone), _) => {
                let precision = match logical {
                    DataType::Timestamp(t) => t.precision(),
                    DataType::LocalZonedTimestamp(t) => t.precision(),
                    _ => return Ok(field.clone()),
                };
                let unit = crate::arrow::timestamp_time_unit(precision)?;
                if unit == TimeUnit::Nanosecond {
                    return Ok(field.clone());
                }
                if decode {
                    ArrowDataType::Decimal128(38, 9)
                } else {
                    ArrowDataType::Timestamp(unit, zone.clone())
                }
            }
            (ArrowDataType::List(child), DataType::Array(array)) => {
                ArrowDataType::List(Self::field(child, array.element_type(), decode)?)
            }
            (ArrowDataType::Map(entries, sorted), DataType::Map(_) | DataType::Multiset(_)) => {
                ArrowDataType::Map(Self::field(entries, logical, decode)?, *sorted)
            }
            (ArrowDataType::Struct(fields), _) => {
                let children = fields
                    .iter()
                    .enumerate()
                    .map(|(i, child)| match child_type(logical, i, child.name()) {
                        Some(ty) => Self::field(child, ty, decode),
                        None => Ok(child.clone()),
                    })
                    .collect::<crate::Result<Vec<_>>>()?;
                ArrowDataType::Struct(children.into())
            }
            _ => return Ok(field.clone()),
        };
        Ok(Arc::new(field.as_ref().clone().with_data_type(ty)))
    }

    fn restore(&self, batch: RecordBatch) -> crate::Result<RecordBatch> {
        Self::convert_batch(batch, &self.output_schema)
    }

    fn convert_batch(batch: RecordBatch, schema: &SchemaRef) -> crate::Result<RecordBatch> {
        let (_, mut columns, _) = batch.into_parts();
        for (array, field) in columns.iter_mut().zip(schema.fields()) {
            if array.data_type() != field.data_type() {
                *array = arrow_array::make_array(Self::restore_data(
                    array.to_data(),
                    field.data_type(),
                )?);
            }
        }
        RecordBatch::try_new(schema.clone(), columns)
            .map_err(|e| orc_error(e, "Failed to restore ORC batch"))
    }

    fn restore_data(
        data: arrow_data::ArrayData,
        target: &ArrowDataType,
    ) -> crate::Result<arrow_data::ArrayData> {
        use arrow_array::{types::Int64Type, Decimal128Array};
        use arrow_schema::TimeUnit;
        if data.data_type() == target {
            return Ok(data);
        }
        let children = match target {
            ArrowDataType::Time32(TimeUnit::Millisecond)
                if data.data_type() == &ArrowDataType::Int32 =>
            {
                vec![]
            }
            ArrowDataType::Int32
                if data.data_type() == &ArrowDataType::Time32(TimeUnit::Millisecond) =>
            {
                vec![]
            }
            ArrowDataType::Timestamp(unit, _)
                if data.data_type() == &ArrowDataType::Decimal128(38, 9) =>
            {
                let divisor = match unit {
                    TimeUnit::Second => 1_000_000_000,
                    TimeUnit::Millisecond => 1_000_000,
                    TimeUnit::Microsecond => 1_000,
                    TimeUnit::Nanosecond => 1,
                };
                // Match Arrow casts, truncating toward zero before narrowing.
                let ticks = Decimal128Array::from(data)
                    .try_unary::<_, Int64Type, _>(|value| i64::try_from(value / divisor))
                    .map_err(|e| orc_error(e, "ORC timestamp is out of range"))?;
                return arrow_cast::cast(&ticks, target)
                    .map(|a| a.to_data())
                    .map_err(|e| orc_error(e, "Failed to restore ORC timestamp"));
            }
            ArrowDataType::List(child) | ArrowDataType::Map(child, _) => vec![Self::restore_data(
                data.child_data()[0].clone(),
                child.data_type(),
            )?],
            ArrowDataType::Struct(fields) => data
                .child_data()
                .iter()
                .zip(fields)
                .map(|(child, field)| Self::restore_data(child.clone(), field.data_type()))
                .collect::<crate::Result<Vec<_>>>()?,
            _ => {
                return Err(Error::DataInvalid {
                    message: format!(
                        "Unexpected ORC timestamp conversion from {} to {target}",
                        data.data_type()
                    ),
                    source: None,
                })
            }
        };
        data.into_builder()
            .data_type(target.clone())
            .child_data(children)
            .build()
            .map_err(|e| orc_error(e, "Failed to restore nested ORC timestamp"))
    }
}

#[async_trait]
impl FormatFileReader for OrcFormatReader {
    async fn read_batch_stream(
        &self,
        reader: Box<dyn FileRead>,
        file_size: u64,
        read_fields: &[DataField],
        predicates: Option<&FilePredicates>,
        batch_size: Option<usize>,
        row_selection: Option<Vec<RowRange>>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let orc_reader = OrcFileReader::new(file_size, reader);

        let builder = ArrowReaderBuilder::try_new_async(orc_reader)
            .await
            .map_err(|error| orc_error(error, "Failed to open ORC file"))?;

        // Widen the scan to include predicate columns so the residual filter can
        // see every column it references, even when a predicate column is not part
        // of the requested projection. DataFileReader projects the returned batch
        // to the requested output by name afterwards, so the extra columns are
        // harmless.
        let scan_fields = crate::arrow::residual::widen_scan_fields(read_fields, predicates);
        let file_schema = with_arrow_field_metadata(
            &builder.schema(),
            builder.file_metadata().user_custom_metadata(),
        );
        let missing = if predicates.is_some() {
            crate::arrow::residual::missing_scan_fields(&scan_fields, |name| {
                file_schema.index_of(name).is_ok()
            })?
        } else {
            Vec::new()
        };
        let map_read_plan = MapShreddingReadPlan::create(&scan_fields, &file_schema)?;
        let mut projected_names: Vec<String> =
            scan_fields.iter().map(|f| f.name().to_string()).collect();
        // Thick KV files have dedicated physical key columns. Thin files store
        // each key once in the user row, so retain that array before converting it.
        let stored_keys: Vec<_> = scan_fields
            .iter()
            .filter(|f| f.id() >= crate::spec::KEY_FIELD_ID_START)
            .filter_map(|f| {
                f.name()
                    .strip_prefix("_KEY_")
                    .map(|source| (f.name().to_string(), source.to_string()))
            })
            .collect();
        for (name, source) in &stored_keys {
            if file_schema.index_of(name).is_err() && !projected_names.contains(source) {
                projected_names.push(source.clone());
            }
        }
        // Timestamp comparisons are not pushed into ORC statistics (see
        // datum_to_orc_value). The exact residual runs on normalized values.
        let legacy_time_zone = self.legacy_time_zone.clone();
        let projection =
            ProjectionMask::named_roots(builder.file_metadata().root_data_type(), &projected_names);

        let mut builder = builder.with_projection(projection);

        // Shared-shredded maps store timestamps in both direct fields and
        // the overflow map. Decode the physical layout before assembly.
        let physical_fields = map_read_plan
            .as_ref()
            .map_or(scan_fields.as_slice(), |p| p.physical_fields());
        let temporal_plan = OrcTemporalReadPlan::create(|| builder.schema(), physical_fields)?;
        if let Some(plan) = &temporal_plan {
            builder = builder.with_schema(plan.decode_schema.clone());
        }

        let batch_size = batch_size.unwrap_or(DEFAULT_BATCH_SIZE).max(1);
        // Positional reads use physical row coordinates. Apply exact predicates
        // after selection, and keep predicate pruning for ordinary scans.
        let stream = if let Some(ranges) = row_selection {
            let total_rows: usize = builder
                .file_metadata()
                .stripe_metadatas()
                .iter()
                .map(|s| s.number_of_rows() as usize)
                .sum();
            let selection = build_range_row_selection(total_rows, &ranges);
            read_orc_selection(builder, selection, batch_size)
        } else {
            if let Some(predicate) = build_orc_predicate(predicates) {
                builder = builder.with_predicate(predicate);
            }
            builder
                .with_batch_size(batch_size)
                .build_async()
                .map(|r| r.map_err(|error| orc_error(error, "ORC read error")))
                .boxed()
        };
        // Stripe/row-group pruning above only skips whole stripes whose stats cannot
        // match; non-matching rows inside a selected stripe survive. Apply the exact
        // residual filter on each emitted batch so the reader returns exactly the rows
        // matching the pushed-down predicate. The batch is widened with predicate
        // columns; DataFileReader projects to the requested output by name afterwards.
        // Own the predicate context (scan_fields + cloned FilePredicates) for the
        // 'static stream.
        let char_fields = scan_fields
            .iter()
            .filter(|f| has_leaf(f.data_type(), |t| matches!(t, DataType::Char(_))))
            .filter(|f| file_schema.index_of(f.name()).is_ok())
            .map(|f| (f.name().to_owned(), f.data_type().clone()))
            .collect::<HashMap<_, _>>();
        let residual: Option<(FilePredicates, Vec<DataField>)> = predicates.map(|fp| {
            (
                FilePredicates {
                    predicates: fp.predicates.clone(),
                    row_filter_factory: None,
                    file_fields: fp.file_fields.clone(),
                },
                scan_fields,
            )
        });
        Ok(stream
            .map(move |r| {
                let batch = r?;
                let batch = match &temporal_plan {
                    Some(plan) => plan.restore(batch)?,
                    None => batch,
                };
                let mut batch = match &map_read_plan {
                    Some(plan) => plan.assemble_batch(&batch)?,
                    None => batch,
                };
                if let Some(zone) = &legacy_time_zone {
                    let schema = batch.schema();
                    let mut fields = schema.fields().to_vec();
                    let mut columns = schema
                        .fields()
                        .iter()
                        .zip(batch.columns())
                        .map(|(field, column)| {
                            if stored_keys.iter().any(|(name, _)| name == field.name()) {
                                Ok(column.clone())
                            } else {
                                normalize_legacy_ltz(column, zone)
                            }
                        })
                        .collect::<crate::Result<Vec<_>>>()?;
                    for (name, source) in &stored_keys {
                        if schema.index_of(name).is_err() {
                            if let Ok(i) = schema.index_of(source) {
                                fields.push(Arc::new(schema.field(i).clone().with_name(name)));
                                columns.push(batch.column(i).clone());
                            }
                        }
                    }
                    if columns.len() != batch.num_columns()
                        || columns
                            .iter()
                            .zip(batch.columns())
                            .any(|(a, b)| !Arc::ptr_eq(a, b))
                    {
                        let schema = Arc::new(arrow_schema::Schema::new_with_metadata(
                            fields,
                            schema.metadata().clone(),
                        ));
                        batch = RecordBatch::try_new(schema, columns).map_err(|e| {
                            Error::DataInvalid {
                                message: format!("Failed to rebuild legacy ORC batch: {e}"),
                                source: Some(Box::new(e)),
                            }
                        })?;
                    }
                }
                if !char_fields.is_empty() {
                    let schema = batch.schema();
                    let mut columns = batch.columns().to_vec();
                    for (field, column) in schema.fields().iter().zip(&mut columns) {
                        if let Some(ty) = char_fields.get(field.name()) {
                            *column = normalize_orc_char(column, ty)?;
                        }
                    }
                    batch =
                        RecordBatch::try_new(schema, columns).map_err(|e| Error::DataInvalid {
                            message: format!("Failed to rebuild ORC batch: {e}"),
                            source: Some(Box::new(e)),
                        })?;
                }
                match &residual {
                    Some((fp, scan_fields)) => {
                        crate::arrow::residual::filter_record_batch_with_missing_columns(
                            batch,
                            fp,
                            scan_fields,
                            &missing,
                        )
                    }
                    None => Ok(batch),
                }
            })
            .boxed())
    }
}

// ---------------------------------------------------------------------------
// Paimon predicates → orc-rust conservative row-group predicates.
//
// orc-rust evaluates these predicates against row-group statistics and may keep
// non-matching rows from a selected row group. Exact residual filtering remains
// the caller's responsibility.
// ---------------------------------------------------------------------------

fn build_orc_predicate(
    predicates: Option<&FilePredicates>,
) -> Option<orc_rust::predicate::Predicate> {
    let predicates = predicates?;
    let mut orc_predicates = Vec::new();
    for predicate in &predicates.predicates {
        if let Some(predicate) = build_orc_predicate_inner(
            predicate,
            &predicates.file_fields,
            CompoundPredicateMode::RootAnd,
        ) {
            orc_predicates.push(predicate);
        }
    }

    match orc_predicates.len() {
        0 => None,
        1 => orc_predicates.pop(),
        _ => Some(orc_rust::predicate::Predicate::and(orc_predicates)),
    }
}

fn build_orc_predicate_inner(
    predicate: &Predicate,
    file_fields: &[DataField],
    mode: CompoundPredicateMode,
) -> Option<orc_rust::predicate::Predicate> {
    match predicate {
        Predicate::NestedLeaf { .. } => None,
        Predicate::Leaf { .. } => build_orc_leaf_predicate(predicate, file_fields),
        Predicate::And(children) => build_orc_and_predicate(children, file_fields, mode),
        Predicate::Or(children) => build_orc_or_predicate(children, file_fields),
        Predicate::AlwaysTrue => None,
        Predicate::AlwaysFalse | Predicate::Not(_) => None,
    }
}

#[derive(Clone, Copy)]
enum CompoundPredicateMode {
    RootAnd,
    RequireExact,
}

fn build_orc_and_predicate(
    children: &[Predicate],
    file_fields: &[DataField],
    mode: CompoundPredicateMode,
) -> Option<orc_rust::predicate::Predicate> {
    let require_exact = matches!(mode, CompoundPredicateMode::RequireExact);

    let mut converted = Vec::with_capacity(children.len());
    for child in children {
        match build_orc_predicate_inner(child, file_fields, CompoundPredicateMode::RootAnd) {
            Some(predicate) => converted.push(predicate),
            None if require_exact => return None,
            None => {}
        }
    }

    match converted.len() {
        0 => None,
        1 => converted.pop(),
        _ => Some(orc_rust::predicate::Predicate::and(converted)),
    }
}

fn build_orc_or_predicate(
    children: &[Predicate],
    file_fields: &[DataField],
) -> Option<orc_rust::predicate::Predicate> {
    let mut converted = Vec::with_capacity(children.len());
    for child in children {
        converted.push(build_orc_predicate_inner(
            child,
            file_fields,
            CompoundPredicateMode::RequireExact,
        )?);
    }

    match converted.len() {
        0 => None,
        1 => converted.pop(),
        _ => Some(orc_rust::predicate::Predicate::or(converted)),
    }
}

fn build_orc_leaf_predicate(
    predicate: &Predicate,
    file_fields: &[DataField],
) -> Option<orc_rust::predicate::Predicate> {
    let Predicate::Leaf {
        column,
        index,
        op,
        literals,
        ..
    } = predicate
    else {
        return None;
    };
    // Not in the file, and its index would push the wrong column down.
    if is_row_tracking_column(column) {
        return None;
    }
    let file_field = file_fields.get(*index)?;
    let column = file_field.name();

    match op {
        PredicateOperator::IsNull | PredicateOperator::IsNotNull
            if data_type_supported_for_orc_predicate(file_field.data_type()) =>
        {
            Some(match op {
                PredicateOperator::IsNull => orc_rust::predicate::Predicate::is_null(column),
                PredicateOperator::IsNotNull => orc_rust::predicate::Predicate::is_not_null(column),
                _ => unreachable!(),
            })
        }
        PredicateOperator::Eq
        | PredicateOperator::Lt
        | PredicateOperator::LtEq
        | PredicateOperator::Gt
        | PredicateOperator::GtEq => {
            if *op == PredicateOperator::Eq
                && matches!(
                    file_field.data_type(),
                    DataType::Float(_) | DataType::Double(_)
                )
            {
                return None;
            }
            let literal = literals.first()?;
            let value = datum_to_orc_value(literal, file_field.data_type())?;
            Some(match op {
                PredicateOperator::Eq => orc_rust::predicate::Predicate::eq(column, value),
                PredicateOperator::Lt => orc_rust::predicate::Predicate::lt(column, value),
                PredicateOperator::LtEq => orc_rust::predicate::Predicate::lte(column, value),
                PredicateOperator::Gt => orc_rust::predicate::Predicate::gt(column, value),
                PredicateOperator::GtEq => orc_rust::predicate::Predicate::gte(column, value),
                _ => unreachable!(),
            })
        }
        PredicateOperator::In => {
            if literals.is_empty() || literals.len() > ORC_IN_PREDICATE_MAX_LITERALS {
                return None;
            }
            let mut values = Vec::with_capacity(literals.len());
            for literal in literals {
                values.push(orc_rust::predicate::Predicate::eq(
                    column,
                    datum_to_orc_value(literal, file_field.data_type())?,
                ));
            }
            Some(orc_rust::predicate::Predicate::or(values))
        }
        PredicateOperator::IsNull
        | PredicateOperator::IsNotNull
        | PredicateOperator::NotEq
        | PredicateOperator::NotIn => None,
        // String/range ops are not pushed into ORC; returning None falls open to
        // the outer stats-prune + arrow row-filter path.
        PredicateOperator::StartsWith
        | PredicateOperator::EndsWith
        | PredicateOperator::Contains
        | PredicateOperator::Like
        | PredicateOperator::Between
        | PredicateOperator::NotBetween
        | PredicateOperator::ArrayContains
        | PredicateOperator::ArraysOverlap
        | PredicateOperator::IsNaN
        | PredicateOperator::BBoxIntersects
        | PredicateOperator::MatchAny
        | PredicateOperator::MatchAll
        | PredicateOperator::ArrayContainsAll => None,
    }
}

fn data_type_supported_for_orc_predicate(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean(_)
            | DataType::TinyInt(_)
            | DataType::SmallInt(_)
            | DataType::Int(_)
            | DataType::BigInt(_)
            | DataType::Float(_)
            | DataType::Double(_)
            | DataType::Char(_)
            | DataType::VarChar(_)
    )
}

fn datum_to_orc_value(datum: &Datum, data_type: &DataType) -> Option<PredicateValue> {
    match (datum, data_type) {
        (Datum::Bool(value), DataType::Boolean(_)) => Some(PredicateValue::Boolean(Some(*value))),
        (Datum::TinyInt(value), DataType::TinyInt(_)) => Some(PredicateValue::Int8(Some(*value))),
        (Datum::SmallInt(value), DataType::SmallInt(_)) => {
            Some(PredicateValue::Int16(Some(*value)))
        }
        (Datum::Int(value), DataType::Int(_)) => Some(PredicateValue::Int32(Some(*value))),
        (Datum::Long(value), DataType::BigInt(_)) => Some(PredicateValue::Int64(Some(*value))),
        (Datum::Float(value), DataType::Float(_)) => Some(PredicateValue::Float32(Some(*value))),
        (Datum::Double(value), DataType::Double(_)) => Some(PredicateValue::Float64(Some(*value))),
        // CHAR values are normalized before residual evaluation; raw padded ORC
        // statistics must not exclude a matching unpadded value.
        (Datum::String(value), DataType::VarChar(_)) => {
            Some(PredicateValue::Utf8(Some(value.clone())))
        }
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Row ranges → orc_rust::RowSelection
// ---------------------------------------------------------------------------

fn build_range_row_selection(total_rows: usize, row_ranges: &[RowRange]) -> RowSelection {
    if total_rows == 0 {
        return RowSelection::default();
    }

    let file_end = total_rows as i64 - 1;
    let mut local_ranges: Vec<(usize, usize)> = row_ranges
        .iter()
        .filter_map(|r| {
            if r.to() < 0 || r.from() > file_end {
                return None;
            }
            let local_start = r.from().max(0) as usize;
            let local_end = (r.to().min(file_end) + 1) as usize;
            Some((local_start, local_end))
        })
        .collect();
    local_ranges.sort_by_key(|&(s, _)| s);

    // `from_consecutive_ranges` panics when a range starts before the previous one
    // ended, and split row ranges need not be disjoint.
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(local_ranges.len());
    for (start, end) in local_ranges {
        match merged.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }

    RowSelection::from_consecutive_ranges(merged.into_iter().map(|(s, e)| s..e), total_rows)
}

/// Rows in an ORC file, read from its footer alone.
pub(crate) async fn read_row_count(
    reader: Box<dyn FileRead>,
    file_size: u64,
) -> crate::Result<i64> {
    let builder = ArrowReaderBuilder::try_new_async(OrcFileReader::new(file_size, reader))
        .await
        .map_err(|error| orc_error(error, "Failed to open ORC file"))?;
    let rows = builder
        .file_metadata()
        .stripe_metadatas()
        .iter()
        .map(|stripe| stripe.number_of_rows())
        .sum::<u64>();
    i64::try_from(rows).map_err(|_| Error::DataInvalid {
        message: format!("ORC file holds {rows} rows, more than a row count can carry"),
        source: None,
    })
}

// ---------------------------------------------------------------------------
// OrcFileReader — adapts paimon FileRead to orc-rust AsyncChunkReader
// ---------------------------------------------------------------------------

struct OrcFileReader {
    file_size: u64,
    r: Box<dyn FileRead>,
}

impl OrcFileReader {
    fn new(file_size: u64, r: Box<dyn FileRead>) -> Self {
        Self { file_size, r }
    }
}

impl AsyncChunkReader for OrcFileReader {
    fn len(&mut self) -> BoxFuture<'_, std::io::Result<u64>> {
        Box::pin(std::future::ready(Ok(self.file_size)))
    }

    fn get_bytes(
        &mut self,
        offset_from_start: u64,
        length: u64,
    ) -> BoxFuture<'_, std::io::Result<Bytes>> {
        Box::pin(async move {
            self.r
                .read(offset_from_start..offset_from_start + length)
                .await
                .map_err(std::io::Error::other)
        })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::format::missing_column_tests;
    use arrow_array::{Array, Int32Array, RecordBatch, StringArray};

    #[tokio::test]
    async fn test_orc_missing_partition_column() {
        missing_column_tests::check_missing_partition_column("orc").await;
    }

    #[tokio::test]
    async fn test_orc_missing_column_empty_file() {
        missing_column_tests::check_empty_file("orc").await;
    }

    #[tokio::test]
    async fn test_orc_missing_column_predicates() {
        missing_column_tests::check_predicates("orc").await;
    }

    #[tokio::test]
    async fn test_orc_missing_columns_only() {
        missing_column_tests::check_all_missing("orc").await;
    }

    #[tokio::test]
    async fn test_orc_missing_struct_root() {
        missing_column_tests::check_missing_struct("orc").await;
    }

    #[tokio::test]
    async fn test_orc_missing_column_format_table() {
        missing_column_tests::check_format_table("orc").await;
    }

    #[tokio::test]
    async fn test_orc_missing_char_only() {
        use crate::spec::{CharType, PredicateBuilder};

        let file = missing_column_tests::TestFile::new("orc", false).await;
        let fields = [field(2, "score", DataType::Char(CharType::new(4).unwrap()))];
        let p = PredicateBuilder::new(&fields);
        let is_null = file_predicates(vec![p.is_null("score").unwrap()], fields.to_vec());
        let not_null = file_predicates(vec![p.is_not_null("score").unwrap()], fields.to_vec());
        for (ranges, count) in [(None, 5), (Some(missing_column_tests::selection()), 2)] {
            for (fp, rows) in [(None, count), (Some(&is_null), count), (Some(&not_null), 0)] {
                let batch = file.read(&fields, fp, ranges.clone()).await.unwrap();
                assert_eq!((batch.num_columns(), batch.num_rows()), (0, rows));
            }
        }
    }

    #[test]
    fn orc_char_padding_checks_arrow_offset_capacity_before_allocating() {
        // Use a synthetic width to exercise the same check as many CHAR(255) rows.
        let bound = StringBound {
            length: i32::MAX as u32,
            fixed: true,
        };
        let values: ArrayRef = Arc::new(StringArray::from(vec!["", ""]));
        assert!(matches!(
            bound.apply(&values),
            Err(Error::DataInvalid { .. })
        ));
    }

    #[test]
    fn orc_char_normalization_preserves_nulls_slices_and_non_padding_whitespace() {
        use crate::spec::{CharType, VarCharType};
        let input: ArrayRef = Arc::new(StringArray::from(vec![
            Some("unused"),
            Some(" AB  "),
            None,
            Some("    "),
            Some("中\t "),
            Some("x\u{a0} "),
        ]));
        let input = input.slice(1, 5);
        let output =
            normalize_orc_char(&input, &DataType::Char(CharType::new(8).unwrap())).unwrap();
        let output = output.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(
            output.iter().collect::<Vec<_>>(),
            vec![Some(" AB"), None, Some(""), Some("中\t"), Some("x\u{a0}")]
        );
        let unchanged =
            normalize_orc_char(&input, &DataType::VarChar(VarCharType::string_type())).unwrap();
        assert_eq!(unchanged.as_ref(), input.as_ref());
    }
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};
    use orc_rust::row_selection::RowSelector;
    use std::sync::Arc;

    use crate::spec::{DateType, DecimalType, DoubleType, FloatType, IntType};

    #[test]
    fn legacy_ltz_normalization_preserves_nulls_and_respects_dst() {
        use arrow_array::TimestampMicrosecondArray;
        let input: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![
                Some(-28_800_000_000),
                Some(1_699_971_200_123_456),
                None,
            ])
            .with_timezone("UTC"),
        );
        let output = normalize_legacy_ltz(&input, "Asia/Shanghai").unwrap();
        let values = output
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(values.value(0), 0);
        assert_eq!(values.value(1), 1_700_000_000_123_456);
        assert!(values.is_null(2));
        // New York: winter UTC-5, summer UTC-4. Never use a constant offset.
        let input: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![1_704_067_200_000_000, 1_719_792_000_000_000])
                .with_timezone("UTC"),
        );
        let output = normalize_legacy_ltz(&input, "America/New_York").unwrap();
        let values = output
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(values.value(0), 1_704_049_200_000_000);
        assert_eq!(values.value(1), 1_719_777_600_000_000);
        let modern = OrcFormatReader::with_options(&HashMap::from([
            (
                "orc.timestamp-ltz.legacy.type".to_string(),
                "false".to_string(),
            ),
            (
                "orc.timestamp-ltz.legacy.time-zone".to_string(),
                "Asia/Shanghai".to_string(),
            ),
        ]));
        assert!(modern.legacy_time_zone.is_none());
    }

    #[tokio::test]
    async fn reads_orc_ltz_with_java_time_zone_ids() {
        use crate::io::FileIOBuilder;
        use crate::spec::LocalZonedTimestampType;
        use arrow_array::TimestampNanosecondArray;

        const NANOS: i64 = 1_000_000_000;
        // 1890-01-01 UTC, the last second before the JDK transition table,
        // its first second, then winter and summer instants in 2024 and 2100.
        let seconds = [
            -2_524_521_600,
            -2_208_988_801,
            -2_208_988_800,
            1_704_067_200,
            1_719_792_000,
            4_103_699_400,
            4_118_128_200,
        ];
        for (zone, legacy, offsets) in [
            (
                "Asia/Shanghai",
                true,
                [28_800, 28_800, 29_143, 28_800, 28_800, 28_800, 28_800],
            ),
            ("Asia/Shanghai", false, [0; 7]),
            (
                "PST",
                true,
                [
                    -28_800, -28_800, -28_800, -28_800, -25_200, -28_800, -25_200,
                ],
            ),
            ("EST", true, [-18_000; 7]),
            ("SystemV/EST5", true, [-18_000; 7]),
            (
                "SystemV/EST5EDT",
                true,
                [
                    -18_000, -18_000, -18_000, -18_000, -14_400, -18_000, -14_400,
                ],
            ),
            (
                "America/New_York",
                true,
                [
                    -18_000, -18_000, -18_000, -18_000, -14_400, -18_000, -14_400,
                ],
            ),
            ("GMT+05:30", true, [19_800; 7]),
            ("GMT+5:30", true, [19_800; 7]),
            ("GMT+530", true, [19_800; 7]),
            ("GMT-3", true, [-10_800; 7]),
            ("GMT-03:30", true, [-12_600; 7]),
            ("+05:30", true, [19_800; 7]),
        ] {
            check(&seconds, zone, legacy, &offsets).await;
        }

        let end = 2_114_380_800 - 3600;
        check(
            &[end - 1, end, 2_145_916_800],
            "Africa/Windhoek",
            true,
            &[7200, 3600, 3600],
        )
        .await;

        // JDK 17 ZoneInfo uses recurring DST here; ZoneRules still sees
        // the explicit autumn 2038 transitions from the IANA table.
        for zone in ["Asia/Gaza", "Asia/Hebron"] {
            // At 2037-10-09T23:00Z the last explicit offset is +02:00.
            // java.util.TimeZone switches back to its +03:00 rule at .001Z.
            let last = 2_138_742_000 * NANOS;
            check_nanos(
                &[
                    last - 1,
                    last,
                    last + 999_999,
                    last + 1_000_000,
                    last + 500_000_000,
                    last + NANOS,
                ],
                zone,
                true,
                &[10800, 7200, 7200, 10800, 10800, 10800],
            )
            .await;

            // OpenJDK 17/21 TimeZone.getOffset: the fourth and last
            // Saturdays differ in March 2040 and October 2043. Check both
            // reviewer probes and the seconds on either side of the actual changes.
            check(
                &[
                    2_145_916_800,
                    2_169_504_000,
                    2_216_203_200,
                    2_216_764_799,
                    2_216_764_800,
                    2_329_300_800,
                    2_329_858_799,
                    2_329_858_800,
                ],
                zone,
                true,
                &[7200, 10800, 7200, 7200, 10800, 10800, 10800, 7200],
            )
            .await;
        }

        async fn check(seconds: &[i64], zone: &str, legacy: bool, offsets: &[i64]) {
            let nanos = seconds.iter().map(|s| s * NANOS).collect::<Vec<_>>();
            check_nanos(&nanos, zone, legacy, offsets).await;
        }

        async fn check_nanos(nanos: &[i64], zone: &str, legacy: bool, offsets: &[i64]) {
            let instants =
                TimestampNanosecondArray::from_iter(nanos.iter().copied().map(Some).chain([None]))
                    .with_timezone("UTC");
            let schema = Arc::new(Schema::new(vec![Field::new(
                "ts",
                instants.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(instants)]).unwrap();
            let bytes = Bytes::from(write_single_stripe_orc(schema, &batch));
            let size = bytes.len() as u64;
            let io = FileIOBuilder::new("memory").build().unwrap();
            let path = "memory:/historical-and-fixed-offsets.orc";
            io.new_output(path).unwrap().write(bytes).await.unwrap();
            let fields = [field(
                0,
                "ts",
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap()),
            )];

            let reader = OrcFormatReader::with_options(&HashMap::from([
                ("orc.timestamp-ltz.legacy.time-zone".into(), zone.into()),
                ("orc.timestamp-ltz.legacy.type".into(), legacy.to_string()),
            ]));
            let input = io.new_input(path).unwrap().reader().await.unwrap();
            let mut stream = reader
                .read_batch_stream(Box::new(input), size, &fields, None, None, None)
                .await
                .unwrap();
            let batch = stream.next().await.unwrap().unwrap();
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            let expected = nanos
                .iter()
                .zip(offsets)
                .map(|(value, offset)| Some(value + offset * NANOS))
                .chain([None])
                .collect::<Vec<_>>();
            assert_eq!(
                values.iter().collect::<Vec<_>>(),
                expected,
                "{zone} legacy={legacy}"
            );
        }
    }

    #[test]
    fn future_java_transitions_cover_a_gregorian_cycle() {
        use chrono::{NaiveDate, Weekday};
        // SimpleTimeZone uses the last Saturday at 02:00 local wall time.
        // A full cycle covers every arrangement of weekdays and leap years.
        for id in ["Asia/Gaza", "Asia/Hebron"] {
            let zone = LegacyLtzZone::parse(id).unwrap();
            for year in 2038..2438 {
                for (month, before, after) in [(3, 7200, 10800), (10, 10800, 7200)] {
                    let last_saturday =
                        NaiveDate::from_weekday_of_month_opt(year, month, Weekday::Sat, 5)
                            .or_else(|| {
                                NaiveDate::from_weekday_of_month_opt(year, month, Weekday::Sat, 4)
                            })
                            .unwrap();
                    let change = last_saturday
                        .and_hms_opt(2, 0, 0)
                        .unwrap()
                        .and_utc()
                        .timestamp()
                        - before;
                    assert_eq!(zone.offset(change - 1, 1), before, "{id} {last_saturday}");
                    assert_eq!(zone.offset(change, 1), after, "{id} {last_saturday}");
                }
            }
        }
    }

    #[test]
    fn system_v_daylight_changes_at_java_transition_instants() {
        let zone = LegacyLtzZone::parse("SystemV/EST5EDT").unwrap();
        for (transition, before, after) in [
            (126_687_600, -18_000, -14_400),   // 1974-01-06
            (154_504_800, -14_400, -18_000),   // 1974-11-24
            (162_370_800, -18_000, -14_400),   // 1975-02-23
            (1_714_287_600, -18_000, -14_400), // 2024-04-28
            (1_730_008_800, -14_400, -18_000), // 2024-10-27
        ] {
            assert_eq!(zone.offset(transition - 1, 1), before);
            assert_eq!(zone.offset(transition, 1), after);
        }
    }

    #[test]
    fn pre_1900_java_raw_offset_uses_standard_time() {
        use arrow_array::TimestampSecondArray;

        let seconds = -2_524_521_600;
        let input: ArrayRef =
            Arc::new(TimestampSecondArray::from(vec![seconds]).with_timezone("UTC"));
        for (zone, raw) in [
            ("America/New_York", -18_000),
            ("Australia/Sydney", 36_000),
            ("Europe/Dublin", 0),
            ("Africa/Casablanca", 0),
            ("Africa/Windhoek", 3600),
        ] {
            let output = normalize_legacy_ltz(&input, zone).unwrap();
            let values = output
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .unwrap();
            assert_eq!(values.value(0), seconds + raw, "{zone}");
        }
    }

    fn field(index: i32, name: &str, data_type: DataType) -> DataField {
        DataField::new(index, name.to_string(), data_type)
    }

    fn leaf(index: usize, op: PredicateOperator, literals: Vec<Datum>) -> Predicate {
        Predicate::Leaf {
            column: format!("c{index}"),
            index,
            data_type: DataType::Int(IntType::new()),
            op,
            literals,
        }
    }

    fn file_predicates(predicates: Vec<Predicate>, file_fields: Vec<DataField>) -> FilePredicates {
        FilePredicates {
            predicates,
            row_filter_factory: None,
            file_fields,
        }
    }

    #[test]
    fn orc_multiset_char_normalizes_keys_and_preserves_counts() {
        use crate::spec::{CharType, MultisetType};
        use arrow_array::builder::{Int32Builder, MapBuilder, StringBuilder};

        let mut builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        builder.keys().append_value("AB  ");
        builder.values().append_value(2);
        builder.keys().append_value(" C  ");
        builder.values().append_value(3);
        builder.append(true).unwrap();
        builder.append(false).unwrap();
        builder.append(true).unwrap();
        let source = builder.finish();
        let logical_type =
            DataType::Multiset(MultisetType::new(DataType::Char(CharType::new(4).unwrap())));
        let input: ArrayRef = Arc::new(source.clone());
        let result = normalize_orc_char(&input, &logical_type).unwrap();
        let result = result.as_any().downcast_ref::<MapArray>().unwrap();

        assert_eq!(result.keys().as_ref(), &StringArray::from(vec!["AB", " C"]));
        assert_eq!(result.values().as_ref(), &Int32Array::from(vec![2, 3]));
        assert_eq!(result.value_offsets(), source.value_offsets());
        assert_eq!(result.nulls(), source.nulls());
    }

    async fn read_orc_positions(
        bytes: Bytes,
        fields: &[DataField],
        batch_size: usize,
        ranges: Vec<RowRange>,
    ) -> Vec<RecordBatch> {
        use crate::io::FileIOBuilder;

        let size = bytes.len() as u64;
        let io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/selection.orc";
        io.new_output(path).unwrap().write(bytes).await.unwrap();
        let input = io.new_input(path).unwrap();
        let mut stream = OrcFormatReader::with_options(&HashMap::new())
            .read_batch_stream(
                Box::new(input.reader().await.unwrap()),
                size,
                fields,
                None,
                Some(batch_size),
                Some(ranges),
            )
            .await
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            assert!((1..=batch_size).contains(&batch.num_rows()));
            batches.push(batch);
        }
        batches
    }

    #[tokio::test]
    async fn orc_position_selection_resumes_skipping_after_a_multi_batch_run() {
        use arrow_array::{cast::AsArray, types::Int32Type};

        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int32Array::from_iter_values(0..9)) as ArrayRef,
        )])
        .unwrap();
        let bytes = Bytes::from(write_single_stripe_orc(batch.schema(), &batch));
        let fields = [field(0, "id", DataType::Int(IntType::new()))];
        let ranges = vec![RowRange::new(1, 3), RowRange::new(6, 7)];

        for batch_size in [1, 2, 3, 8] {
            let batches =
                read_orc_positions(bytes.clone(), &fields, batch_size, ranges.clone()).await;
            let ids = batches
                .iter()
                .flat_map(|b| b.column(0).as_primitive::<Int32Type>().iter())
                .collect::<Vec<_>>();
            assert_eq!(ids, [1, 2, 3, 6, 7].map(Some));
        }

        let batches = read_orc_positions(bytes, &[], 2, ranges).await;
        assert!(batches.iter().all(|b| b.num_columns() == 0));
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
    }

    #[tokio::test]
    async fn orc_position_selection_skips_unrepresentable_timestamps() {
        use crate::spec::TimestampType;
        use arrow_array::{
            cast::AsArray,
            types::{TimestampMillisecondType, TimestampNanosecondType},
            TimestampMillisecondArray,
        };

        // 9999-12-31 is valid in ORC but overflows Arrow nanoseconds. It must
        // never be decoded, even in the same batch as a selected timestamp.
        let timestamps =
            TimestampMillisecondArray::from(vec![0, 1000, 2000, 253_402_214_400_000, 4000]);
        let batch = RecordBatch::try_from_iter([("ts", Arc::new(timestamps) as ArrayRef)]).unwrap();
        let fields = |precision| {
            [field(
                0,
                "ts",
                DataType::Timestamp(TimestampType::new(precision).unwrap()),
            )]
        };
        for stripe_size in [1, 2, 4, 5] {
            let mut bytes = Vec::new();
            let mut writer = orc_rust::ArrowWriterBuilder::new(&mut bytes, batch.schema())
                .try_build()
                .unwrap();
            for offset in (0..batch.num_rows()).step_by(stripe_size) {
                let len = stripe_size.min(batch.num_rows() - offset);
                writer.write(&batch.slice(offset, len)).unwrap();
                writer.flush_stripe().unwrap();
            }
            writer.close().unwrap();
            let bytes = Bytes::from(bytes);
            let ranges = vec![RowRange::new(0, 2), RowRange::new(4, 4)];
            let batches = read_orc_positions(bytes.clone(), &fields(9), 2, ranges).await;
            let values = batches
                .iter()
                .flat_map(|b| b.column(0).as_primitive::<TimestampNanosecondType>().iter())
                .collect::<Vec<_>>();
            assert_eq!(values, [0, 1, 2, 4].map(|s| Some(s * 1_000_000_000_i64)));

            // The same file can select the wide timestamp at millisecond precision.
            let ranges = vec![RowRange::new(0, 1), RowRange::new(3, 3)];
            let batches = read_orc_positions(bytes, &fields(3), 1, ranges).await;
            let values = batches
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_primitive::<TimestampMillisecondType>()
                        .iter()
                })
                .collect::<Vec<_>>();
            assert_eq!(values, [0, 1000, 253_402_214_400_000].map(Some));
        }
    }

    #[tokio::test]
    async fn orc_position_selection_materializes_only_selected_nested_char_values() {
        use crate::spec::{ArrayType, CharType, MapType, RowType};
        use arrow_array::cast::AsArray;

        let bytes = Bytes::from_static(include_bytes!(
            "../../../testdata/nested_projection/nested.orc"
        ));
        let leaf = DataType::Row(RowType::new(vec![field(
            1,
            "unused",
            DataType::Char(CharType::new(7).unwrap()),
        )]));
        let map = DataType::Map(MapType::new(
            DataType::Char(CharType::new(1).unwrap()),
            leaf,
        ));
        let fields = [field(0, "array_maps", DataType::Array(ArrayType::new(map)))];
        let ranges = vec![RowRange::new(0, 2), RowRange::new(4, 4)];
        let batches = read_orc_positions(bytes, &fields, 2, ranges).await;

        // Row 2 is empty. Its batch must not carry or normalize the child
        // buffer of the skipped row 3 (key "z").
        let mut lengths = Vec::new();
        let mut keys = Vec::new();
        for batch in &batches {
            let lists = batch.column(0).as_list::<i32>();
            lengths.extend(lists.iter().map(|row| row.map(|maps| maps.len())));
            keys.extend(lists.values().as_map().keys().as_string::<i32>().iter());
        }
        assert_eq!(lengths, [Some(3), None, Some(0), Some(1)]);
        assert_eq!(keys, [Some("k"), Some("k")]);
    }

    #[test]
    fn test_build_range_row_selection_single_range() {
        let ranges = vec![RowRange::new(2, 4)];
        let sel = build_range_row_selection(6, &ranges);
        // rows 0,1 skip; 2,3,4 select; 5 skip
        let expected: orc_rust::row_selection::RowSelection = vec![
            RowSelector::skip(2),
            RowSelector::select(3),
            RowSelector::skip(1),
        ]
        .into();
        assert_eq!(sel, expected);
    }

    #[test]
    fn test_build_range_row_selection_with_offset() {
        let ranges = vec![RowRange::new(1, 3)];
        let sel = build_range_row_selection(5, &ranges);
        let expected: orc_rust::row_selection::RowSelection = vec![
            RowSelector::skip(1),
            RowSelector::select(3),
            RowSelector::skip(1),
        ]
        .into();
        assert_eq!(sel, expected);
    }

    #[test]
    fn test_build_range_row_selection_out_of_file() {
        let ranges = vec![RowRange::new(10, 20)];
        let sel = build_range_row_selection(5, &ranges);
        let expected: orc_rust::row_selection::RowSelection = vec![RowSelector::skip(5)].into();
        assert_eq!(sel, expected);
    }

    #[test]
    fn test_build_range_row_selection_overlapping_ranges() {
        let ranges = vec![RowRange::new(0, 2), RowRange::new(1, 3)];
        let sel = build_range_row_selection(10, &ranges);
        let expected: orc_rust::row_selection::RowSelection =
            vec![RowSelector::select(4), RowSelector::skip(6)].into();
        assert_eq!(sel, expected);
    }

    #[test]
    fn test_build_range_row_selection_duplicate_ranges() {
        let ranges = vec![RowRange::new(2, 4), RowRange::new(2, 4)];
        let sel = build_range_row_selection(6, &ranges);
        let expected: orc_rust::row_selection::RowSelection = vec![
            RowSelector::skip(2),
            RowSelector::select(3),
            RowSelector::skip(1),
        ]
        .into();
        assert_eq!(sel, expected);
    }

    #[test]
    fn test_build_range_row_selection_nested_ranges() {
        let ranges = vec![RowRange::new(0, 9), RowRange::new(2, 3)];
        let sel = build_range_row_selection(10, &ranges);
        let expected: orc_rust::row_selection::RowSelection = vec![RowSelector::select(10)].into();
        assert_eq!(sel, expected);
    }

    #[test]
    fn test_build_range_row_selection_unsorted_ranges() {
        let ranges = vec![RowRange::new(4, 5), RowRange::new(0, 1)];
        let sel = build_range_row_selection(6, &ranges);
        let expected: orc_rust::row_selection::RowSelection = vec![
            RowSelector::select(2),
            RowSelector::skip(2),
            RowSelector::select(2),
        ]
        .into();
        assert_eq!(sel, expected);
    }

    #[test]
    fn test_build_orc_predicate_supported_leaf() {
        let predicates = file_predicates(
            vec![leaf(0, PredicateOperator::GtEq, vec![Datum::Int(7)])],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        let predicate = build_orc_predicate(Some(&predicates)).unwrap();
        assert_eq!(
            predicate,
            orc_rust::predicate::Predicate::gte("id", PredicateValue::Int32(Some(7)))
        );
    }

    #[test]
    fn test_build_orc_predicate_type_mismatch_fails_open() {
        let predicates = file_predicates(
            vec![leaf(0, PredicateOperator::Eq, vec![Datum::Long(7)])],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        assert!(build_orc_predicate(Some(&predicates)).is_none());
    }

    #[test]
    fn test_build_orc_predicate_unsupported_type_fails_open() {
        let predicates = file_predicates(
            vec![Predicate::Leaf {
                column: "dt".to_string(),
                index: 0,
                data_type: DataType::Date(DateType::new()),
                op: PredicateOperator::Eq,
                literals: vec![Datum::Date(1)],
            }],
            vec![field(0, "dt", DataType::Date(DateType::new()))],
        );

        assert!(build_orc_predicate(Some(&predicates)).is_none());
    }

    #[test]
    fn test_build_orc_predicate_unsupported_operator_fails_open() {
        let predicates = file_predicates(
            vec![leaf(0, PredicateOperator::NotEq, vec![Datum::Int(7)])],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        assert!(build_orc_predicate(Some(&predicates)).is_none());
    }

    #[test]
    fn test_build_orc_predicate_float_eq_fails_open() {
        let float_predicates = file_predicates(
            vec![Predicate::Leaf {
                column: "f".to_string(),
                index: 0,
                data_type: DataType::Float(FloatType::new()),
                op: PredicateOperator::Eq,
                literals: vec![Datum::Float(1.5)],
            }],
            vec![field(0, "f", DataType::Float(FloatType::new()))],
        );
        let double_predicates = file_predicates(
            vec![Predicate::Leaf {
                column: "d".to_string(),
                index: 0,
                data_type: DataType::Double(DoubleType::new()),
                op: PredicateOperator::Eq,
                literals: vec![Datum::Double(2.5)],
            }],
            vec![field(0, "d", DataType::Double(DoubleType::new()))],
        );

        assert!(build_orc_predicate(Some(&float_predicates)).is_none());
        assert!(build_orc_predicate(Some(&double_predicates)).is_none());
    }

    #[test]
    fn test_build_orc_predicate_is_null_supported_leaf() {
        let predicates = file_predicates(
            vec![leaf(0, PredicateOperator::IsNull, vec![])],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        let predicate = build_orc_predicate(Some(&predicates)).unwrap();
        assert_eq!(predicate, orc_rust::predicate::Predicate::is_null("id"));
    }

    #[test]
    fn test_build_orc_predicate_is_null_requires_supported_type() {
        let decimal_type = DataType::Decimal(DecimalType::new(10, 2).unwrap());
        let predicates = file_predicates(
            vec![Predicate::Leaf {
                column: "amount".to_string(),
                index: 0,
                data_type: decimal_type.clone(),
                op: PredicateOperator::IsNull,
                literals: vec![],
            }],
            vec![field(0, "amount", decimal_type)],
        );

        assert!(build_orc_predicate(Some(&predicates)).is_none());
    }

    #[test]
    fn test_build_orc_predicate_is_not_null_requires_supported_type() {
        let decimal_type = DataType::Decimal(DecimalType::new(10, 2).unwrap());
        let predicates = file_predicates(
            vec![Predicate::Leaf {
                column: "amount".to_string(),
                index: 0,
                data_type: decimal_type.clone(),
                op: PredicateOperator::IsNotNull,
                literals: vec![],
            }],
            vec![field(0, "amount", decimal_type)],
        );

        assert!(build_orc_predicate(Some(&predicates)).is_none());
    }

    #[test]
    fn test_build_orc_predicate_index_out_of_bounds_fails_open() {
        let predicates = file_predicates(
            vec![leaf(1, PredicateOperator::Eq, vec![Datum::Int(7)])],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        assert!(build_orc_predicate(Some(&predicates)).is_none());
    }

    #[test]
    fn test_build_orc_predicate_and_pushes_supported_children() {
        let predicates = file_predicates(
            vec![Predicate::and(vec![
                leaf(0, PredicateOperator::Gt, vec![Datum::Int(1)]),
                leaf(0, PredicateOperator::NotEq, vec![Datum::Int(7)]),
            ])],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        let predicate = build_orc_predicate(Some(&predicates)).unwrap();
        assert_eq!(
            predicate,
            orc_rust::predicate::Predicate::gt("id", PredicateValue::Int32(Some(1)))
        );
    }

    #[test]
    fn test_build_orc_predicate_top_level_and_pushes_supported_predicates() {
        let predicates = file_predicates(
            vec![
                leaf(0, PredicateOperator::Gt, vec![Datum::Int(1)]),
                leaf(0, PredicateOperator::LtEq, vec![Datum::Int(9)]),
                leaf(0, PredicateOperator::NotEq, vec![Datum::Int(7)]),
            ],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        let predicate = build_orc_predicate(Some(&predicates)).unwrap();
        assert_eq!(
            predicate,
            orc_rust::predicate::Predicate::and(vec![
                orc_rust::predicate::Predicate::gt("id", PredicateValue::Int32(Some(1))),
                orc_rust::predicate::Predicate::lte("id", PredicateValue::Int32(Some(9))),
            ])
        );
    }

    #[test]
    fn test_build_orc_predicate_or_requires_all_children_supported() {
        let predicates = file_predicates(
            vec![Predicate::or(vec![
                leaf(0, PredicateOperator::Lt, vec![Datum::Int(1)]),
                Predicate::Not(Box::new(leaf(
                    0,
                    PredicateOperator::Eq,
                    vec![Datum::Int(7)],
                ))),
            ])],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        assert!(build_orc_predicate(Some(&predicates)).is_none());
    }

    #[test]
    fn test_build_orc_predicate_or_with_nested_and_requires_exact_children() {
        let predicates = file_predicates(
            vec![Predicate::or(vec![
                Predicate::and(vec![
                    leaf(0, PredicateOperator::Gt, vec![Datum::Int(1)]),
                    leaf(0, PredicateOperator::NotEq, vec![Datum::Int(7)]),
                ]),
                leaf(0, PredicateOperator::Lt, vec![Datum::Int(0)]),
            ])],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        assert!(build_orc_predicate(Some(&predicates)).is_none());
    }

    #[test]
    fn test_build_orc_predicate_in_limit() {
        let predicates = file_predicates(
            vec![leaf(
                0,
                PredicateOperator::In,
                (0..=ORC_IN_PREDICATE_MAX_LITERALS)
                    .map(|value| Datum::Int(value as i32))
                    .collect(),
            )],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        assert!(build_orc_predicate(Some(&predicates)).is_none());
    }

    #[test]
    fn test_build_orc_predicate_in_supported_literals() {
        let predicates = file_predicates(
            vec![leaf(
                0,
                PredicateOperator::In,
                vec![Datum::Int(1), Datum::Int(3)],
            )],
            vec![field(0, "id", DataType::Int(IntType::new()))],
        );

        let predicate = build_orc_predicate(Some(&predicates)).unwrap();
        assert_eq!(
            predicate,
            orc_rust::predicate::Predicate::or(vec![
                orc_rust::predicate::Predicate::eq("id", PredicateValue::Int32(Some(1))),
                orc_rust::predicate::Predicate::eq("id", PredicateValue::Int32(Some(3))),
            ])
        );
    }

    /// Encode a single-stripe ORC file (all rows in one stripe) into memory bytes.
    fn write_single_stripe_orc(schema: Arc<Schema>, batch: &RecordBatch) -> Vec<u8> {
        let mut buf: Vec<u8> = Vec::new();
        let mut writer = orc_rust::ArrowWriterBuilder::new(&mut buf, schema)
            // Large stripe byte size keeps all rows in a single stripe so stripe
            // stats cannot exclude the non-matching rows.
            .with_stripe_byte_size(64 * 1024 * 1024)
            .try_build()
            .unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        buf
    }

    #[derive(Clone)]
    struct SwitchableForkFailingFileRead {
        data: Bytes,
        fail: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait::async_trait]
    impl FileRead for SwitchableForkFailingFileRead {
        async fn read(&self, range: std::ops::Range<u64>) -> crate::Result<Bytes> {
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::ProcessForkUnsupported {
                    message: crate::error::JINDO_FORK_ERROR.to_string(),
                });
            }
            Ok(self.data.slice(range.start as usize..range.end as usize))
        }
    }

    #[tokio::test]
    async fn orc_read_paths_preserve_fork_safety_error() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int32,
            true,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let data = Bytes::from(write_single_stripe_orc(schema, &batch));
        let file_size = data.len() as u64;
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let file_read = SwitchableForkFailingFileRead {
            data,
            fail: Arc::clone(&fail),
        };
        let fields = vec![field(0, "id", DataType::Int(IntType::new()))];

        let error = match OrcFormatReader::with_options(&HashMap::new())
            .read_batch_stream(
                Box::new(file_read.clone()),
                file_size,
                &fields,
                None,
                None,
                None,
            )
            .await
        {
            Ok(_) => panic!("ORC metadata read should propagate the storage error"),
            Err(error) => error,
        };
        assert!(
            matches!(error, Error::ProcessForkUnsupported { .. }),
            "{error:?}"
        );

        let error = super::read_row_count(Box::new(file_read.clone()), file_size)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::ProcessForkUnsupported { .. }));

        fail.store(false, std::sync::atomic::Ordering::SeqCst);
        let mut stream = OrcFormatReader::with_options(&HashMap::new())
            .read_batch_stream(Box::new(file_read), file_size, &fields, None, None, None)
            .await
            .unwrap();
        fail.store(true, std::sync::atomic::Ordering::SeqCst);
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(matches!(error, Error::ProcessForkUnsupported { .. }));
    }

    #[tokio::test]
    async fn orc_footer_read_preserves_storage_permission_diagnostic() {
        struct PermissionDeniedFileRead;

        #[async_trait::async_trait]
        impl FileRead for PermissionDeniedFileRead {
            async fn read(&self, _: std::ops::Range<u64>) -> crate::Result<Bytes> {
                Err(opendal::Error::new(opendal::ErrorKind::PermissionDenied, "Test denial").into())
            }
        }

        let error = super::read_row_count(Box::new(PermissionDeniedFileRead), 1024)
            .await
            .unwrap_err();
        assert_eq!(
            error.diagnostic_code(),
            Some("PAIMON_STORAGE_PERMISSION_DENIED")
        );
    }

    #[tokio::test]
    async fn reads_shared_shredding_maps_before_filtering_and_selection() {
        use crate::io::FileIOBuilder;
        use crate::spec::{MapType, VarCharType};
        use arrow_array::MapArray;
        use std::collections::BTreeMap;

        let bytes =
            Bytes::from_static(include_bytes!("../../../testdata/map_shredding/shared.orc"));
        let io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/shared.orc";
        io.new_output(path)
            .unwrap()
            .write(bytes.clone())
            .await
            .unwrap();
        let id = field(0, "id", DataType::Int(IntType::new()));
        let tags = field(
            1,
            "tags",
            DataType::Map(MapType::new(
                DataType::VarChar(VarCharType::string_type())
                    .copy_with_nullable(false)
                    .unwrap(),
                DataType::Int(IntType::new()),
            )),
        );
        let selected = tags
            .clone()
            .with_description(Some("__PAIMON_MAP_SELECTED_KEYS:b;missing".into()));
        let predicates = file_predicates(
            vec![leaf(0, PredicateOperator::GtEq, vec![Datum::Int(2)])],
            vec![id.clone(), tags.clone()],
        );
        let map = |items: Vec<(&str, Option<i32>)>| {
            Some(
                items
                    .into_iter()
                    .map(|(key, value)| (key.to_string(), value))
                    .collect::<BTreeMap<_, _>>(),
            )
        };
        for (fields, filter, ranges, expected) in [
            (
                vec![tags.clone()],
                None,
                None,
                vec![
                    map(vec![("a", Some(10)), ("b", Some(20))]),
                    None,
                    map(vec![]),
                    map(vec![("a", Some(30)), ("b", None)]),
                ],
            ),
            (
                vec![tags.clone()],
                Some(&predicates),
                None,
                vec![map(vec![]), map(vec![("a", Some(30)), ("b", None)])],
            ),
            (
                vec![tags],
                Some(&predicates),
                Some(vec![RowRange::new(0, 2)]),
                vec![map(vec![])],
            ),
            (
                vec![selected],
                None,
                Some(vec![RowRange::new(1, 3)]),
                vec![None, map(vec![]), map(vec![("b", None)])],
            ),
            (vec![id], None, None, vec![]),
        ] {
            let input = io.new_input(path).unwrap();
            let mut stream = OrcFormatReader::with_options(&HashMap::new())
                .read_batch_stream(
                    Box::new(input.reader().await.unwrap()),
                    bytes.len() as u64,
                    &fields,
                    filter,
                    Some(2),
                    ranges,
                )
                .await
                .unwrap();
            let mut actual = Vec::new();
            let mut count = 0;
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                count += batch.num_rows();
                let Some(column) = batch.column_by_name("tags") else {
                    continue;
                };
                let maps = column.as_any().downcast_ref::<MapArray>().unwrap();
                for row in 0..maps.len() {
                    if maps.is_null(row) {
                        actual.push(None);
                    } else {
                        let entries = maps.value(row);
                        let keys = entries
                            .column(0)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap();
                        let values = entries
                            .column(1)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap();
                        actual.push(Some(
                            keys.iter()
                                .zip(values.iter())
                                .map(|(key, value)| (key.unwrap().to_string(), value))
                                .collect(),
                        ));
                    }
                }
            }
            assert_eq!(
                count,
                if expected.is_empty() {
                    4
                } else {
                    expected.len()
                }
            );
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn optional_orc_schema_without_fields_does_not_panic() {
        use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
        let mut bytes = IpcDataGenerator::default()
            .schema_to_bytes_with_dictionary_tracker(
                &Schema::empty(),
                &mut DictionaryTracker::new(false),
                &IpcWriteOptions::default(),
            )
            .ipc_message;
        let schema_table = arrow_ipc::root_as_message(&bytes)
            .unwrap()
            .header_as_schema()
            .unwrap()
            ._tab
            .loc();
        let distance =
            i32::from_le_bytes(bytes[schema_table..schema_table + 4].try_into().unwrap());
        let vtable = (schema_table as isize - distance as isize) as usize;
        let fields_slot = vtable + arrow_ipc::Schema::VT_FIELDS as usize;
        bytes[fields_slot..fields_slot + 2].fill(0);
        assert!(arrow_ipc::root_as_message(&bytes)
            .unwrap()
            .header_as_schema()
            .unwrap()
            .fields()
            .is_none());
        let physical = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int32,
            true,
        )]));
        let parsed =
            with_arrow_field_metadata(&physical, &HashMap::from([("ARROW:schema".into(), bytes)]));
        assert_eq!(parsed, physical);
    }

    #[test]
    fn orc_field_annotations_do_not_require_valid_unused_arrow_types() {
        use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
        let annotation = HashMap::from([("custom".into(), "preserved".into())]);
        let schema = Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, true).with_metadata(annotation.clone()),
            Field::new("unused", ArrowDataType::Int32, true),
        ]);
        let mut bytes = IpcDataGenerator::default()
            .schema_to_bytes_with_dictionary_tracker(
                &schema,
                &mut DictionaryTracker::new(false),
                &IpcWriteOptions::default(),
            )
            .ipc_message;
        let int_table = arrow_ipc::root_as_message(&bytes)
            .unwrap()
            .header_as_schema()
            .unwrap()
            .fields()
            .unwrap()
            .get(1)
            .type_as_int()
            .unwrap()
            ._tab
            .loc();
        let distance = i32::from_le_bytes(bytes[int_table..int_table + 4].try_into().unwrap());
        let vtable = (int_table as isize - distance as isize) as usize;
        let width_slot = vtable + arrow_ipc::Int::VT_BITWIDTH as usize;
        let width =
            u16::from_le_bytes(bytes[width_slot..width_slot + 2].try_into().unwrap()) as usize;
        bytes[int_table + width..int_table + width + 4].fill(0);
        assert!(arrow_ipc::root_as_message(&bytes).is_ok());
        let physical = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int32,
            true,
        )]));
        let parsed =
            with_arrow_field_metadata(&physical, &HashMap::from([("ARROW:schema".into(), bytes)]));
        assert_eq!(parsed.field(0).metadata(), &annotation);
    }

    #[test]
    fn malformed_optional_orc_arrow_metadata_is_ignored() {
        let schema = Arc::new(Schema::empty());
        let parsed = with_arrow_field_metadata(
            &schema,
            &HashMap::from([("ARROW:schema".into(), b"invalid IPC schema".to_vec())]),
        );
        assert_eq!(parsed, schema);
    }

    #[tokio::test]
    async fn orc_writer_flushes_stripes_and_accepts_more_rows() {
        use crate::io::FileIOBuilder;
        use crate::spec::IntType;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int32,
            true,
        )]));
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_orc_writer_flush.orc";
        let mut writer = OrcFormatWriter::new(
            &file_io.new_output(path).unwrap(),
            schema.clone(),
            "zstd",
            None,
            None,
        )
        .await
        .unwrap();
        for ids in [vec![1, 2], vec![3, 4]] {
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(ids))])
                .unwrap();
            writer.write(&batch).await.unwrap();
            assert_eq!(writer.pending_rows(), Some(2));
            writer.flush().await.unwrap();
            assert_eq!(writer.pending_rows(), Some(0));
            assert!(writer.num_bytes() > 0);
        }
        Box::new(writer).close().await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let size = input.metadata().await.unwrap().size;
        let mut bytes = input.read().await.unwrap();
        let footer = orc_rust::reader::metadata::read_metadata(&mut bytes).unwrap();
        let stats = footer.column_file_statistics();
        assert_eq!(stats.len(), 2);
        assert_eq!(stats[0].number_of_values(), 4);
        assert_eq!(stats[1].number_of_values(), 4);
        assert!(matches!(
            stats[1].type_statistics(),
            Some(orc_rust::statistics::TypeStatistics::Integer { min: 1, max: 4, .. })
        ));
        let read_fields = [field(0, "id", DataType::Int(IntType::new()))];
        let mut stream = OrcFormatReader::with_options(&HashMap::new())
            .read_batch_stream(
                Box::new(input.reader().await.unwrap()),
                size,
                &read_fields,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            actual.extend(values.values().iter().copied());
        }
        assert_eq!(actual, [1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn orc_workers_keep_multiple_open_files_independent() {
        use crate::io::FileIOBuilder;
        use crate::spec::IntType;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int32,
            true,
        )]));
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let mut open = Vec::new();
        for id in 0..(ORC_WORKER_COUNT * 2) {
            let path = format!("memory:/test_orc_worker_{id}.orc");
            let mut writer = OrcFormatWriter::new(
                &file_io.new_output(&path).unwrap(),
                schema.clone(),
                "zstd",
                None,
                None,
            )
            .await
            .unwrap();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from(vec![id as i32]))],
            )
            .unwrap();
            writer.write(&batch).await.unwrap();
            open.push((id, path, writer));
        }
        for (id, path, writer) in open {
            Box::new(writer).close().await.unwrap();
            let input = file_io.new_input(&path).unwrap();
            let size = input.metadata().await.unwrap().size;
            let fields = [field(0, "id", DataType::Int(IntType::new()))];
            let mut stream = OrcFormatReader::with_options(&HashMap::new())
                .read_batch_stream(
                    Box::new(input.reader().await.unwrap()),
                    size,
                    &fields,
                    None,
                    None,
                    None,
                )
                .await
                .unwrap();
            let batch = stream.next().await.unwrap().unwrap();
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(values.value(0), id as i32);
            assert!(stream.next().await.is_none());
        }
    }

    #[tokio::test]
    async fn orc_read_accepts_finer_timestamp_values_than_the_table_precision() {
        use arrow_array::{TimestampMicrosecondArray, TimestampMillisecondArray};
        let times = TimestampMicrosecondArray::from(vec![
            Some(1_123_456),
            None,
            Some(253_402_300_799_999_999),
        ]);
        let batch = RecordBatch::try_from_iter([
            (
                "other",
                Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
            ),
            ("event", Arc::new(times)),
        ])
        .unwrap();
        let data = Bytes::from(write_single_stripe_orc(batch.schema(), &batch));
        let size = data.len() as u64;
        let reader = SwitchableForkFailingFileRead {
            data,
            fail: Default::default(),
        };
        let fields = [field(
            0,
            "event",
            DataType::Timestamp(crate::spec::TimestampType::new(3).unwrap()),
        )];
        let mut stream = OrcFormatReader::with_options(&HashMap::new())
            .read_batch_stream(Box::new(reader), size, &fields, None, None, None)
            .await
            .unwrap();
        let actual = stream.next().await.unwrap().unwrap();
        let expected =
            TimestampMillisecondArray::from(vec![Some(1_123), None, Some(253_402_300_799_999)]);
        assert_eq!(actual.column(0).as_ref(), &expected as &dyn Array);
    }

    #[tokio::test]
    async fn test_orc_read_applies_exact_residual_filter() {
        use crate::io::FileIOBuilder;
        use crate::spec::{IntType, VarCharType};

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("age", ArrowDataType::Int32, true),
            Field::new("name", ArrowDataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50])),
                Arc::new(StringArray::from(vec![
                    "apple", "banana", "apricot", "cherry", "avocado",
                ])),
            ],
        )
        .unwrap();

        let orc_bytes = write_single_stripe_orc(arrow_schema, &batch);

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_orc_residual_filter.orc";
        let output = file_io.new_output(path).unwrap();
        output.write(Bytes::from(orc_bytes)).await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let file_size = input.metadata().await.unwrap().size;

        let read_fields = vec![
            field(0, "age", DataType::Int(IntType::new())),
            field(1, "name", DataType::VarChar(VarCharType::string_type())),
        ];

        // age > 25 -> [30, 40, 50]; single stripe means stripe pruning cannot drop
        // the non-matching rows, so the exact residual filter must do it.
        let predicates = file_predicates(
            vec![leaf(0, PredicateOperator::Gt, vec![Datum::Int(25)])],
            read_fields.clone(),
        );

        let reader_input = input.reader().await.unwrap();
        let reader = OrcFormatReader::with_options(&HashMap::new());
        let mut stream = reader
            .read_batch_stream(
                Box::new(reader_input),
                file_size,
                &read_fields,
                Some(&predicates),
                None,
                None,
            )
            .await
            .unwrap();

        let mut ages: Vec<i32> = Vec::new();
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            ages.extend(col.values().iter().copied());
        }

        assert_eq!(ages, vec![30, 40, 50]);
    }

    #[tokio::test]
    async fn orc_residual_checks_char_and_id_on_decoded_rows() {
        use crate::io::FileIOBuilder;
        use crate::spec::{CharType, PredicateBuilder};

        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![5, 11, 15])) as ArrayRef,
            ),
            (
                "code",
                Arc::new(StringArray::from(vec!["AB  ", "CD  ", "AB  "])) as ArrayRef,
            ),
        ])
        .unwrap();
        let bytes = Bytes::from(write_single_stripe_orc(batch.schema(), &batch));
        let size = bytes.len() as u64;
        let io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/padded-char.orc";
        io.new_output(path).unwrap().write(bytes).await.unwrap();
        let fields = vec![
            field(0, "id", DataType::Int(IntType::new())),
            field(1, "code", DataType::Char(CharType::new(4).unwrap())),
        ];
        let pb = PredicateBuilder::new(&fields);
        let predicates = file_predicates(
            vec![Predicate::and(vec![
                pb.equal("code", Datum::String("AB".into())).unwrap(),
                pb.greater_than("id", Datum::Int(10)).unwrap(),
            ])],
            fields.clone(),
        );
        let input = io.new_input(path).unwrap().reader().await.unwrap();
        let mut stream = OrcFormatReader::with_options(&HashMap::new())
            .read_batch_stream(
                Box::new(input),
                size,
                &fields[..1],
                Some(&predicates),
                None,
                None,
            )
            .await
            .unwrap();
        let mut ids = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let id = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            ids.extend(id.values().iter().copied());
        }
        assert_eq!(ids, [15]);
    }

    /// Encode a single-stripe ORC file with three columns (id, name, age).
    fn write_single_stripe_orc_three_cols(schema: Arc<Schema>, batch: &RecordBatch) -> Vec<u8> {
        write_single_stripe_orc(schema, batch)
    }

    #[tokio::test]
    async fn test_orc_read_filters_on_non_projected_predicate_column() {
        // Gap A: read only [name] but filter on the non-projected [age] column.
        // The reader must scan the predicate column, filter exactly, and still
        // return the matching rows. (DataFileReader later projects to [name] by
        // name; the reader-level batch may keep the extra `age` column.)
        use crate::io::FileIOBuilder;
        use crate::spec::{IntType, VarCharType};

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("name", ArrowDataType::Utf8, true),
            Field::new("age", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
                Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50])),
            ],
        )
        .unwrap();

        let orc_bytes = write_single_stripe_orc_three_cols(arrow_schema, &batch);

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_orc_non_projected_predicate.orc";
        let output = file_io.new_output(path).unwrap();
        output.write(Bytes::from(orc_bytes)).await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let file_size = input.metadata().await.unwrap().size;

        // Read only [name] (NOT age).
        let read_fields = vec![field(
            1,
            "name",
            DataType::VarChar(VarCharType::string_type()),
        )];

        // File-level schema for predicate resolution: (id, name, age).
        let file_fields = vec![
            field(0, "id", DataType::Int(IntType::new())),
            field(1, "name", DataType::VarChar(VarCharType::string_type())),
            field(2, "age", DataType::Int(IntType::new())),
        ];

        // age > 25 -> rows c, d, e. `age` is not in read_fields, so before the fix
        // the residual evaluator can't see it and silently returns all 5 names.
        let predicates = file_predicates(
            vec![leaf(2, PredicateOperator::Gt, vec![Datum::Int(25)])],
            file_fields,
        );

        let reader_input = input.reader().await.unwrap();
        let reader = OrcFormatReader::with_options(&HashMap::new());
        let mut stream = reader
            .read_batch_stream(
                Box::new(reader_input),
                file_size,
                &read_fields,
                Some(&predicates),
                None,
                None,
            )
            .await
            .unwrap();

        let mut names: Vec<String> = Vec::new();
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            let name_idx = batch.schema().index_of("name").unwrap();
            let col = batch
                .column(name_idx)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            names.extend((0..col.len()).map(|i| col.value(i).to_string()));
        }

        // Assert on FILTERED ROWS/values, not on an exact column set.
        assert_eq!(names, vec!["c", "d", "e"]);
    }

    #[tokio::test]
    async fn test_orc_read_applies_exact_residual_filter_like() {
        use crate::io::FileIOBuilder;
        use crate::spec::{IntType, VarCharType};

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("age", ArrowDataType::Int32, true),
            Field::new("name", ArrowDataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50])),
                Arc::new(StringArray::from(vec![
                    "apple", "banana", "apricot", "cherry", "avocado",
                ])),
            ],
        )
        .unwrap();

        let orc_bytes = write_single_stripe_orc(arrow_schema, &batch);

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/test_orc_residual_filter_like.orc";
        let output = file_io.new_output(path).unwrap();
        output.write(Bytes::from(orc_bytes)).await.unwrap();

        let input = file_io.new_input(path).unwrap();
        let file_size = input.metadata().await.unwrap().size;

        let read_fields = vec![
            field(0, "age", DataType::Int(IntType::new())),
            field(1, "name", DataType::VarChar(VarCharType::string_type())),
        ];

        // name like 'a%' -> apple, apricot, avocado (3 rows). `Like` is not pushed
        // into ORC stripe pruning, so this exercises the residual filter directly.
        let predicates = file_predicates(
            vec![Predicate::Leaf {
                column: "name".to_string(),
                index: 1,
                data_type: DataType::VarChar(VarCharType::string_type()),
                op: PredicateOperator::Like,
                literals: vec![Datum::String("a%".to_string())],
            }],
            read_fields.clone(),
        );

        let reader_input = input.reader().await.unwrap();
        let reader = OrcFormatReader::with_options(&HashMap::new());
        let mut stream = reader
            .read_batch_stream(
                Box::new(reader_input),
                file_size,
                &read_fields,
                Some(&predicates),
                None,
                None,
            )
            .await
            .unwrap();

        let mut names: Vec<String> = Vec::new();
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            let col = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            names.extend((0..col.len()).map(|i| col.value(i).to_string()));
        }

        assert_eq!(names, vec!["apple", "apricot", "avocado"]);
    }
}
