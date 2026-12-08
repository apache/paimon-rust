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

use crate::table_function_args::list_scalar_values;
use crate::variant_functions::{variant_arrow_type, variant_children};
use base64::Engine;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Float64Array, MapArray, StringArray, StringBuilder,
    StructArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Float32Type, Float64Type};
use datafusion::arrow::util::display::{array_value_to_string, ArrayFormatter, FormatOptions};
use datafusion::common::{
    config::ConfigOptions, tree_node::Transformed, DFSchema, DataFusionError, Result, ScalarValue,
};
use datafusion::logical_expr::{
    expr::Cast, expr_rewriter::FunctionRewrite, registry::FunctionRegistry, ColumnarValue, Expr,
    ExprSchemable, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use paimon::spec::{decode_java_utf8, format_java_double, format_java_float};
use paimon::variant::{VariantKind, VariantRef};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Json,
    Object,
    Cast,
    TryCast,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Output {
    kind: Kind,
    signature: Signature,
}
fn error(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Execution(message.into())
}
fn udf(kind: Kind) -> ScalarUDF {
    let volatility = match kind {
        Kind::Json | Kind::Object => Volatility::Immutable,
        Kind::Cast | Kind::TryCast => Volatility::Stable,
    };
    ScalarUDF::from(Output {
        kind,
        signature: Signature::user_defined(volatility),
    })
}
pub(crate) fn register(ctx: &mut SessionContext) {
    SessionContext::register_udf(ctx, udf(Kind::Json));
    SessionContext::register_udf(ctx, udf(Kind::Object));
    let cast = Arc::new(udf(Kind::Cast));
    let try_cast = Arc::new(udf(Kind::TryCast));
    SessionContext::register_udf(ctx, (*cast).clone());
    SessionContext::register_udf(ctx, (*try_cast).clone());
    ctx.register_function_rewrite(Arc::new(PaimonStringCast { cast, try_cast }))
        .expect("register Paimon CAST rewrite");
}
#[derive(Debug)]
struct PaimonStringCast {
    cast: Arc<ScalarUDF>,
    try_cast: Arc<ScalarUDF>,
}
impl FunctionRewrite for PaimonStringCast {
    fn name(&self) -> &str {
        "paimon_string_cast"
    }
    fn rewrite(
        &self,
        expr: Expr,
        schema: &DFSchema,
        _: &ConfigOptions,
    ) -> Result<Transformed<Expr>> {
        let (input, target, try_cast) = match &expr {
            Expr::Cast(c) => (c.expr.as_ref(), &c.field, false),
            Expr::TryCast(c) => (c.expr.as_ref(), &c.field, true),
            _ => return Ok(Transformed::no(expr)),
        };
        if !matches!(
            target.data_type(),
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
        ) {
            return Ok(Transformed::no(expr));
        }
        let input_type = input.get_type(schema)?;
        let decoded = match &input_type {
            DataType::Dictionary(_, inner) => inner.as_ref(),
            other => other,
        };
        if !matches!(decoded, DataType::Map(..)) && decoded != &variant_arrow_type() {
            return Ok(Transformed::no(expr));
        }
        let func = if try_cast { &self.try_cast } else { &self.cast };
        let output = func.call(vec![input.clone()]);
        Ok(Transformed::yes(Expr::Cast(Cast::new_from_field(
            Box::new(output),
            Arc::clone(target),
        ))))
    }
}
impl ScalarUDFImpl for Output {
    fn name(&self) -> &str {
        match self.kind {
            Kind::Json => "to_json",
            Kind::Object => "json_object",
            Kind::Cast => "__paimon_variant_string",
            Kind::TryCast => "__paimon_try_variant_string",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if self.kind == Kind::Object {
            if !types.len().is_multiple_of(2) {
                return Err(DataFusionError::Plan(
                    "json_object requires key/value pairs".into(),
                ));
            }
            return Ok(types
                .iter()
                .enumerate()
                .map(|(i, t)| {
                    if i % 2 == 0 {
                        DataType::Utf8
                    } else {
                        t.clone()
                    }
                })
                .collect());
        }
        if types.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} expects one argument",
                self.name()
            )));
        }
        Ok(types.to_vec())
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?
            .iter()
            .map(decoded)
            .collect::<Result<Vec<_>>>()?;
        let len = arrays.first().map_or(args.number_rows.max(1), |a| a.len());
        let session_zone = crate::datetime_compat::session_time_zone_name(&args.config_options);
        let mut output = StringBuilder::new();
        for row in 0..len {
            if self.kind == Kind::Object {
                let mut fields = BTreeMap::new();
                for pair in arrays.as_chunks::<2>().0 {
                    if pair[0].is_null(row) {
                        return Err(error("json_object keys cannot be NULL"));
                    }
                    let key = pair[0]
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| error("json_object key must be a string"))?
                        .value(row);
                    fields.insert(key.to_string(), serialize(pair[1].as_ref(), row)?);
                }
                output.append_value(object(fields)?);
            } else if arrays[0].data_type() == &DataType::Null || arrays[0].is_null(row) {
                output.append_null();
            } else if self.kind == Kind::Json {
                output.append_value(serialize(arrays[0].as_ref(), row)?);
            } else {
                let input = &arrays[0];
                let value = if matches!(input.data_type(), DataType::Map(..)) {
                    spark_string(input.as_ref(), row, session_zone).map(Some)
                } else {
                    variant_string(input.as_ref(), row)
                };
                match value {
                    Ok(Some(value)) => output.append_value(value),
                    Ok(None) => output.append_null(),
                    Err(_) if self.kind == Kind::TryCast => output.append_null(),
                    Err(e) => return Err(e),
                }
            }
        }
        let output: ArrayRef = Arc::new(output.finish());
        if args
            .args
            .iter()
            .all(|v| matches!(v, ColumnarValue::Scalar(_)))
        {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                output.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
fn decoded(input: &ArrayRef) -> Result<ArrayRef> {
    match input.data_type() {
        DataType::Dictionary(_, inner) => Ok(cast(input, inner)?),
        _ => Ok(Arc::clone(input)),
    }
}

fn variant_string(input: &dyn Array, row: usize) -> Result<Option<String>> {
    let (values, metadata) =
        variant_children(input)?.ok_or_else(|| error("Expected Variant input"))?;
    let variant = VariantRef::new(values.value(row), metadata.value(row), 0)
        .map_err(crate::to_datafusion_error)?;
    if variant.kind().map_err(crate::to_datafusion_error)? == VariantKind::Null {
        return Ok(None);
    }
    crate::variant_functions::cast_to_string(variant).map(Some)
}

fn spark_string(input: &dyn Array, row: usize, session_zone: &str) -> Result<String> {
    if input.is_null(row) {
        return Ok("null".to_string());
    }
    if input.data_type() == &variant_arrow_type() {
        return Ok(variant_string(input, row)?.unwrap_or_else(|| "null".to_string()));
    }
    match input.data_type() {
        DataType::Dictionary(_, inner) => {
            spark_string(cast(&input.slice(row, 1), inner)?.as_ref(), 0, session_zone)
        }
        DataType::Map(..) => {
            let entries = input
                .as_any()
                .downcast_ref::<MapArray>()
                .unwrap()
                .value(row);
            let keys = entries.column(0);
            let values = entries.column(1);
            let fields = (0..entries.len())
                .map(|index| {
                    let key = spark_string(keys.as_ref(), index, session_zone)?;
                    let value = spark_string(values.as_ref(), index, session_zone)?;
                    Ok(format!("{key} -> {value}"))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(format!("{{{}}}", fields.join(", ")))
        }
        DataType::Struct(_) => {
            let array = input.as_any().downcast_ref::<StructArray>().unwrap();
            let values = array
                .columns()
                .iter()
                .map(|column| spark_string(column.as_ref(), row, session_zone))
                .collect::<Result<Vec<_>>>()?;
            Ok(format!("{{{}}}", values.join(", ")))
        }
        kind if kind.is_list() => {
            let values = list_elements(input, row)?;
            let elements = (0..values.len())
                .map(|i| spark_string(values.as_ref(), i, session_zone))
                .collect::<Result<Vec<_>>>()?;
            Ok(format!("[{}]", elements.join(", ")))
        }
        DataType::Binary => Ok(decode_java_utf8(input.as_binary::<i32>().value(row))),
        DataType::LargeBinary => Ok(decode_java_utf8(input.as_binary::<i64>().value(row))),
        DataType::BinaryView => Ok(decode_java_utf8(input.as_binary_view().value(row))),
        DataType::FixedSizeBinary(_) => {
            Ok(decode_java_utf8(input.as_fixed_size_binary().value(row)))
        }
        DataType::Float32 => Ok(format_java_float(
            input.as_primitive::<Float32Type>().value(row),
        )),
        DataType::Float64 => Ok(format_java_double(
            input.as_primitive::<Float64Type>().value(row),
        )),
        DataType::Timestamp(unit, timezone) => {
            let mut timestamp = input.slice(row, 1);
            if timezone.is_some() {
                let target = DataType::Timestamp(*unit, Some(session_zone.into()));
                timestamp = cast(timestamp.as_ref(), &target)?;
            }
            let format = Some("%Y-%m-%d %H:%M:%S%.f");
            let options = FormatOptions::default()
                .with_timestamp_format(format)
                .with_timestamp_tz_format(format);
            let mut value = ArrayFormatter::try_new(timestamp.as_ref(), &options)?
                .value(0)
                .try_to_string()?;
            if value.contains('.') {
                let len = value.trim_end_matches('0').trim_end_matches('.').len();
                value.truncate(len);
            }
            Ok(value)
        }
        _ => Ok(array_value_to_string(input, row)?),
    }
}

fn list_elements(input: &dyn Array, row: usize) -> Result<ArrayRef> {
    let scalar = ScalarValue::try_from_array(input, row)?;
    list_scalar_values(&scalar).ok_or_else(|| error("Expected list input"))
}

fn quoted(input: &str) -> Result<String> {
    serde_json::to_string(input).map_err(|e| error(e.to_string()))
}
fn object(fields: BTreeMap<String, String>) -> Result<String> {
    fields
        .into_iter()
        .map(|(key, value)| Ok(format!("{}:{value}", quoted(&key)?)))
        .collect::<Result<Vec<_>>>()
        .map(|fields| format!("{{{}}}", fields.join(",")))
}
fn serialize(input: &dyn Array, row: usize) -> Result<String> {
    if input.data_type() == &DataType::Null || input.is_null(row) {
        return Ok("null".into());
    }
    if input.data_type() == &variant_arrow_type() {
        let (values, metadata) =
            variant_children(input)?.ok_or_else(|| error("Expected Variant input"))?;
        return VariantRef::new(values.value(row), metadata.value(row), 0)
            .and_then(|v| v.to_json())
            .map_err(crate::to_datafusion_error);
    }
    match input.data_type() {
        DataType::Dictionary(_, inner) => serialize(cast(&input.slice(row, 1), inner)?.as_ref(), 0),
        DataType::Struct(fields) => {
            let array = input.as_any().downcast_ref::<StructArray>().unwrap();
            let mut output = BTreeMap::new();
            for (field, column) in fields.iter().zip(array.columns()) {
                output.insert(field.name().clone(), serialize(column.as_ref(), row)?);
            }
            object(output)
        }
        DataType::Map(_, _) => {
            let entries = input
                .as_any()
                .downcast_ref::<MapArray>()
                .unwrap()
                .value(row);
            let mut output = BTreeMap::new();
            let key_nulls = entries.column(0).logical_nulls();
            for index in 0..entries.len() {
                if key_nulls.as_ref().is_some_and(|nulls| nulls.is_null(index)) {
                    return Err(error("JSON map keys cannot be NULL"));
                }
                let key = array_value_to_string(entries.column(0).as_ref(), index)?;
                output.insert(key, serialize(entries.column(1).as_ref(), index)?);
            }
            object(output)
        }
        kind if kind.is_list() => {
            let values = list_elements(input, row)?;
            (0..values.len())
                .map(|i| serialize(values.as_ref(), i))
                .collect::<Result<Vec<_>>>()
                .map(|values| format!("[{}]", values.join(",")))
        }
        DataType::Binary
        | DataType::BinaryView
        | DataType::LargeBinary
        | DataType::FixedSizeBinary(_) => {
            let value = cast(&input.slice(row, 1), &DataType::Binary)?;
            quoted(
                &base64::engine::general_purpose::STANDARD.encode(
                    value
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .unwrap()
                        .value(0),
                ),
            )
        }
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => Ok(array_value_to_string(input, row)?),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let value = cast(&input.slice(row, 1), &DataType::Float64)?;
            if !value
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
                .is_finite()
            {
                return Err(error(
                    "Non-finite values cannot be represented as JSON numbers",
                ));
            }
            Ok(array_value_to_string(input, row)?)
        }
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _) => quoted(&array_value_to_string(input, row)?),
        other => Err(error(format!("to_json does not support {other}"))),
    }
}
