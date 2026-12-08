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

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD, Engine};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{
    new_empty_array, new_null_array, Array, ArrayRef, BooleanBuilder, LargeStringArray,
    ListBuilder, StringArray, StringBuilder, StringViewArray,
};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::{reader::Decoder, ReaderBuilder};
use datafusion::common::{config::ConfigOptions, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TypeSignature, Volatility,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::{
    ast::DataType as SqlType,
    dialect::{Dialect, GenericDialect, HiveDialect, SparkSqlDialect},
    parser::Parser,
    tokenizer::Token,
};
use paimon::variant::{GenericVariant, VariantKind, VariantRef};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use crate::datetime_compat::{parse_sql_timestamp, session_time_zone};
use crate::variant_functions::{variant_arrow_type, variant_children};

pub(crate) fn register_json_functions(ctx: &SessionContext) {
    for (name, kind, aliases) in [
        ("json_value", Kind::Scalar, vec!["json_extract_scalar"]),
        (
            "get_json_object",
            Kind::Fragment,
            vec!["get_json_string", "json_extract_string", "json_get_str"],
        ),
        ("json_valid", Kind::Valid, vec![]),
        ("json_format", Kind::Format, vec![]),
        ("json_extract", Kind::Raw, vec![]),
        ("json_keys", Kind::Keys, vec!["json_object_keys"]),
    ] {
        let signature = match kind {
            Kind::Scalar | Kind::Fragment | Kind::Raw => {
                Signature::string(2, Volatility::Immutable)
            }
            Kind::Keys => Signature::one_of(
                vec![TypeSignature::String(1), TypeSignature::String(2)],
                Volatility::Immutable,
            ),
            Kind::Valid => Signature::string(1, Volatility::Immutable),
            Kind::Format => Signature::user_defined(Volatility::Immutable),
        };
        ctx.register_udf(
            ScalarUDF::from(JsonFunction {
                name,
                kind,
                signature,
            })
            .with_aliases(aliases),
        );
    }
    ctx.register_udf(ScalarUDF::from(FromJson {
        signature: Signature::string(2, Volatility::Stable),
    }));
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Kind {
    Scalar,
    Fragment,
    Valid,
    Format,
    Raw,
    Keys,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct JsonFunction {
    name: &'static str,
    kind: Kind,
    signature: Signature,
}

impl ScalarUDFImpl for JsonFunction {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [input] = arg_types else {
            return Err(DataFusionError::Plan(
                "json_format expects one argument".into(),
            ));
        };
        let mut value = input;
        while let DataType::Dictionary(_, inner) = value {
            value = inner;
        }
        if matches!(
            value,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
        ) {
            return Ok(vec![value.clone()]);
        }
        if input == &variant_arrow_type() {
            return Ok(vec![input.clone()]);
        }
        Err(DataFusionError::Plan(
            "json_format expects JSON text or a VARIANT".into(),
        ))
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if self.kind == Kind::Format
            && !matches!(
                arg_types[0],
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
            )
            && arg_types[0] != variant_arrow_type()
        {
            return Err(DataFusionError::Plan(
                "json_format expects JSON text or a VARIANT".into(),
            ));
        }
        Ok(match self.kind {
            Kind::Valid => DataType::Boolean,
            Kind::Keys => DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            _ => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let input = arrays[0].as_ref();
        if self.kind == Kind::Keys {
            let mut output = ListBuilder::new(StringBuilder::new());
            for row in 0..input.len() {
                let json = (!input.is_null(row))
                    .then(|| string_at(input, row))
                    .transpose()?
                    .and_then(|text| GenericVariant::parse_json(text).ok());
                let path = match arrays.get(1) {
                    Some(path) if path.is_null(row) => None,
                    Some(path) => Some(string_at(path.as_ref(), row)?),
                    None => Some("$"),
                };
                let keys = json.as_ref().zip(path).and_then(|(json, path)| {
                    json.get_path(path)
                        .ok()
                        .flatten()?
                        .object_keys()
                        .ok()
                        .flatten()
                });
                if let Some(keys) = keys {
                    for key in keys {
                        output.values().append_value(key);
                    }
                    output.append(true);
                } else {
                    output.append(false);
                }
            }
            return columnar(&args, Arc::new(output.finish()));
        }
        let mut strings = StringBuilder::new();
        let mut booleans = BooleanBuilder::new();
        let variant = if self.kind == Kind::Format && input.data_type() == &variant_arrow_type() {
            variant_children(input)?
        } else {
            None
        };
        for row in 0..input.len() {
            if input.data_type() == &DataType::Null || input.is_null(row) {
                strings.append_null();
                booleans.append_null();
                continue;
            }
            if let Some((values, metadata)) = variant {
                let value = VariantRef::new(values.value(row), metadata.value(row), 0)
                    .and_then(|value| value.to_json())
                    .map_err(crate::to_datafusion_error)?;
                strings.append_value(value);
                continue;
            }
            let text = string_at(input, row)?;
            let parsed = GenericVariant::parse_json(text);
            if self.kind == Kind::Valid {
                booleans.append_value(parsed.is_ok());
                continue;
            }
            if self.kind == Kind::Format {
                let parsed = parsed.map_err(|error| {
                    DataFusionError::Execution(format!("Invalid JSON: {error}"))
                })?;
                strings.append_value(parsed.to_json().map_err(crate::to_datafusion_error)?);
                continue;
            }
            let path = arrays[1].as_ref();
            let extracted = if path.is_null(row) {
                None
            } else {
                parsed
                    .ok()
                    .and_then(|json| extract(&json, string_at(path, row).ok()?, &self.kind))
            };
            strings.append_option(extracted);
        }
        let output: ArrayRef = if self.kind == Kind::Valid {
            Arc::new(booleans.finish())
        } else {
            Arc::new(strings.finish())
        };
        columnar(&args, output)
    }
}

fn columnar(args: &ScalarFunctionArgs, output: ArrayRef) -> Result<ColumnarValue> {
    if args
        .args
        .iter()
        .all(|value| matches!(value, ColumnarValue::Scalar(_)))
    {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &output, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(output))
    }
}

fn extract(json: &GenericVariant, path: &str, kind: &Kind) -> Option<String> {
    let value = json.get_path(path).ok()??;
    if *kind == Kind::Raw {
        return value.to_json().ok();
    }
    match value.kind().ok()? {
        VariantKind::Null => None,
        VariantKind::Object | VariantKind::Array if *kind == Kind::Scalar => None,
        VariantKind::String => value.get_string().ok(),
        _ => value.to_json().ok(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FromJson {
    signature: Signature,
}

impl ScalarUDFImpl for FromJson {
    fn name(&self) -> &str {
        "from_json"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Err(DataFusionError::Plan(
            "from_json requires a literal schema".into(),
        ))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let schema = args
            .scalar_arguments
            .get(1)
            .and_then(|arg| arg.as_ref())
            .and_then(|arg| arg.try_as_str().flatten())
            .ok_or_else(|| {
                DataFusionError::Plan("from_json requires a non-NULL literal schema".into())
            })?;
        let sql_type = parse_json_schema(schema)?;
        let ty = crate::sql_context::sql_data_type_to_paimon_type(&sql_type, true)?;
        let field = paimon::arrow::paimon_type_to_arrow_field("from_json", &ty)
            .map_err(crate::to_datafusion_error)?;
        Ok(Arc::new(field))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let input = match &args.args[0] {
            ColumnarValue::Array(array) => Arc::clone(array),
            ColumnarValue::Scalar(value) => value.to_array()?,
        };
        let conversion = JsonConversion::for_type(args.return_type(), &args.config_options)?;
        let rows = (0..input.len())
            .map(|row| {
                if input.is_null(row) {
                    return Ok(Cow::Borrowed("null"));
                }
                let text = string_at(input.as_ref(), row)?;
                // IgnoredAny skips validating surrogate pairs in Unicode escapes.
                if text.contains("\\u") && serde_json::from_str::<serde_json::Value>(text).is_err()
                {
                    return Ok(Cow::Borrowed("null"));
                }
                if let Some(conversion) = &conversion {
                    let Ok(value) = serde_json::from_str::<&RawValue>(text) else {
                        return Ok(Cow::Borrowed("null"));
                    };
                    let mut normalized = String::with_capacity(text.len());
                    conversion.write(value, &mut normalized)?;
                    Ok(Cow::Owned(normalized))
                } else {
                    Ok(Cow::Borrowed(
                        if serde_json::from_str::<serde::de::IgnoredAny>(text).is_ok() {
                            text
                        } else {
                            "null"
                        },
                    ))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        columnar(&args, decode_json_array(&args.return_field, &rows)?)
    }
}

fn json_decoder(field: &FieldRef, batch_size: usize) -> std::result::Result<Decoder, ArrowError> {
    ReaderBuilder::new_with_field(Arc::clone(field))
        .with_batch_size(batch_size.max(1))
        .with_coerce_primitive(true)
        .with_ignore_type_conflicts(true)
        .build_decoder()
}

fn decode_json_rows(
    decoder: &mut Decoder,
    rows: &[Cow<'_, str>],
) -> std::result::Result<Option<ArrayRef>, ArrowError> {
    for row in rows {
        decoder.decode(row.as_bytes())?;
        decoder.decode(b"\n")?;
    }
    Ok(decoder.flush()?.map(|batch| Arc::clone(batch.column(0))))
}

fn decode_json_array(field: &FieldRef, rows: &[Cow<'_, str>]) -> Result<ArrayRef> {
    match decode_json_rows(&mut json_decoder(field, rows.len())?, rows) {
        Ok(Some(array)) => return Ok(array),
        Ok(None) => return Ok(new_empty_array(field.data_type())),
        Err(ArrowError::JsonError(_) | ArrowError::InvalidArgumentError(_)) => {}
        Err(error) => return Err(error.into()),
    }

    // Some values, such as invalid map keys, fail even with permissive
    // conversion. Retry the rows independently so the valid rows survive.
    let mut decoder = json_decoder(field, 1)?;
    let null = new_null_array(field.data_type(), 1);
    let mut arrays = Vec::with_capacity(rows.len());
    for row in rows {
        let array = match decode_json_rows(&mut decoder, std::slice::from_ref(row)) {
            Ok(array) => array.unwrap_or_else(|| Arc::clone(&null)),
            Err(ArrowError::JsonError(_) | ArrowError::InvalidArgumentError(_)) => {
                decoder = json_decoder(field, 1)?;
                Arc::clone(&null)
            }
            Err(error) => return Err(error.into()),
        };
        arrays.push(array);
    }
    let arrays = arrays.iter().map(AsRef::as_ref).collect::<Vec<_>>();
    Ok(concat(&arrays)?)
}

// Arrow's JSON decoder interprets binary leaves as hex and numeric timestamps in
// the array's physical unit. Normalize Spark's inputs and retain the result schema.
enum JsonConversion<'a> {
    Binary,
    Timestamp(TimeUnit, Tz),
    Array(Box<Self>),
    Map(Box<Self>),
    Struct(Vec<(&'a str, Self)>),
}

impl<'a> JsonConversion<'a> {
    fn for_type(ty: &'a DataType, options: &ConfigOptions) -> Result<Option<Self>> {
        match ty {
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => Ok(Some(Self::Binary)),
            DataType::Timestamp(unit, Some(_)) => {
                Ok(Some(Self::Timestamp(*unit, session_time_zone(options)?)))
            }
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
            | DataType::FixedSizeList(field, _) => Ok(Self::for_type(field.data_type(), options)?
                .map(|value| Self::Array(Box::new(value)))),
            DataType::Map(entries, _) => match entries.data_type() {
                DataType::Struct(fields) if fields.len() == 2 => {
                    Ok(Self::for_type(fields[1].data_type(), options)?
                        .map(|value| Self::Map(Box::new(value))))
                }
                _ => Ok(None),
            },
            DataType::Struct(fields) => {
                let mut children = Vec::new();
                for field in fields {
                    if let Some(conversion) = Self::for_type(field.data_type(), options)? {
                        children.push((field.name().as_str(), conversion));
                    }
                }
                Ok((!children.is_empty()).then_some(Self::Struct(children)))
            }
            _ => Ok(None),
        }
    }

    fn write(&self, raw: &RawValue, out: &mut String) -> Result<()> {
        let text = raw.get();
        match self {
            Self::Binary => {
                let bytes = serde_json::from_str::<String>(text)
                    .ok()
                    .and_then(|value| STANDARD.decode(value).ok());
                if let Some(bytes) = bytes {
                    let digits = b"0123456789abcdef";
                    out.push('"');
                    for byte in bytes {
                        out.push(char::from(digits[usize::from(byte >> 4)]));
                        out.push(char::from(digits[usize::from(byte & 0x0f)]));
                    }
                    out.push('"');
                } else {
                    out.push_str("null");
                }
            }
            Self::Timestamp(unit, zone) => {
                if let Some(value) = json_timestamp(text, unit, zone) {
                    out.push_str(&value.to_string());
                } else {
                    out.push_str("null");
                }
            }
            Self::Array(conversion) => {
                if let Ok(values) = serde_json::from_str::<Vec<&RawValue>>(text) {
                    out.push('[');
                    for (index, value) in values.into_iter().enumerate() {
                        if index != 0 {
                            out.push(',');
                        }
                        conversion.write(value, out)?;
                    }
                    out.push(']');
                } else {
                    out.push_str(text);
                }
            }
            Self::Map(_) | Self::Struct(_) => {
                if let Ok(RawObject(fields)) = serde_json::from_str(text) {
                    out.push('{');
                    for (index, (name, value)) in fields.into_iter().enumerate() {
                        if index != 0 {
                            out.push(',');
                        }
                        out.push_str(&serde_json::to_string(&name).map_err(|error| {
                            DataFusionError::Execution(format!(
                                "Could not encode JSON name: {error}"
                            ))
                        })?);
                        out.push(':');
                        let conversion = match self {
                            Self::Map(conversion) => Some(conversion.as_ref()),
                            Self::Struct(fields) => fields.iter().find_map(|(key, conversion)| {
                                (*key == name.as_str()).then_some(conversion)
                            }),
                            _ => None,
                        };
                        if let Some(conversion) = conversion {
                            conversion.write(value, out)?;
                        } else {
                            out.push_str(value.get());
                        }
                    }
                    out.push('}');
                } else {
                    out.push_str(text);
                }
            }
        }
        Ok(())
    }
}

fn json_timestamp(text: &str, unit: &TimeUnit, zone: &Tz) -> Option<i64> {
    if text.starts_with('"') {
        let text = serde_json::from_str::<String>(text).ok()?;
        let instant = parse_sql_timestamp(&text, zone).ok()?;
        match unit {
            TimeUnit::Second => Some(instant.timestamp()),
            TimeUnit::Millisecond => Some(instant.timestamp_millis()),
            TimeUnit::Microsecond => Some(instant.timestamp_micros()),
            TimeUnit::Nanosecond => instant.timestamp_nanos_opt(),
        }
    } else {
        let seconds = serde_json::from_str::<i64>(text).ok()?;
        seconds.checked_mul(match unit {
            TimeUnit::Second => 1,
            TimeUnit::Millisecond => 1_000,
            TimeUnit::Microsecond => 1_000_000,
            TimeUnit::Nanosecond => 1_000_000_000,
        })
    }
}

/// Retain map entry order and the exact text for unmodified JSON values.
struct RawObject<'a>(Vec<(String, &'a RawValue)>);

impl<'de> Deserialize<'de> for RawObject<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct ObjectVisitor;
        impl<'de> Visitor<'de> for ObjectVisitor {
            type Value = RawObject<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut fields = Vec::new();
                while let Some(field) = map.next_entry()? {
                    fields.push(field);
                }
                Ok(RawObject(fields))
            }
        }
        deserializer.deserialize_map(ObjectVisitor)
    }
}

fn parse_json_schema(schema: &str) -> Result<SqlType> {
    let struct_schema = format!("STRUCT<{schema}>");
    for input in [schema, struct_schema.as_str()] {
        for dialect in [
            &GenericDialect {} as &dyn Dialect,
            &HiveDialect {},
            &SparkSqlDialect,
        ] {
            let Ok(mut parser) = Parser::new(dialect).try_with_sql(input) else {
                continue;
            };
            if let Ok(ty @ (SqlType::Struct(..) | SqlType::Array(_) | SqlType::Map(..))) =
                parser.parse_data_type()
            {
                if parser.peek_token().token == Token::EOF {
                    return Ok(ty);
                }
            }
        }
    }
    Err(DataFusionError::Plan(
        "from_json schema must describe a STRUCT, ARRAY or MAP".into(),
    ))
}

fn string_at(array: &dyn Array, row: usize) -> Result<&str> {
    if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(array.value(row));
    }
    if let Some(array) = array.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(array.value(row));
    }
    if let Some(array) = array.as_any().downcast_ref::<StringViewArray>() {
        return Ok(array.value(row));
    }
    Err(DataFusionError::Execution(format!(
        "JSON function expected a string, got {}",
        array.data_type()
    )))
}
