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

use std::cmp::Ordering;
use std::collections::{btree_map::Entry, BTreeMap};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BooleanBuilder, LargeStringArray, StringArray,
    StringBuilder, StringViewArray, StructArray,
};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, FieldRef, Fields};
use datafusion::common::{DataFusionError, Result as DFResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use paimon::variant::{GenericVariant, VariantDecimal, VariantKind, VariantRef};

pub fn register_variant_functions(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(ParseJsonFunc::new(false)));
    ctx.register_udf(ScalarUDF::from(ParseJsonFunc::new(true)));
    ctx.register_udf(ScalarUDF::from(IsVariantNullFunc::new()));
    ctx.register_udf(ScalarUDF::from(SchemaOfVariantFunc::new()));
    ctx.register_udf(ScalarUDF::from(VariantGetFunc::new(false)));
    ctx.register_udf(ScalarUDF::from(VariantGetFunc::new(true)));
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ParseJsonFunc {
    try_parse: bool,
    signature: Signature,
}

impl ParseJsonFunc {
    fn new(try_parse: bool) -> Self {
        Self {
            try_parse,
            signature: Signature::string(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ParseJsonFunc {
    fn is_strict(&self) -> bool {
        true
    }

    fn name(&self) -> &str {
        if self.try_parse {
            "try_parse_json"
        } else {
            "parse_json"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[ArrowDataType]) -> DFResult<ArrowDataType> {
        Ok(variant_arrow_type())
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> DFResult<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            variant_arrow_type(),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 1 {
            return plan_err(format!("{} expects 1 argument", self.name()));
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let input = arrays[0].as_ref();
        let mut values = Vec::with_capacity(input.len());
        for row in 0..input.len() {
            let Some(json) = string_at(input, row)? else {
                values.push(None);
                continue;
            };
            match GenericVariant::parse_json(&json) {
                Ok(variant) => values.push(Some(variant)),
                Err(e) if self.try_parse => {
                    let _ = e;
                    values.push(None);
                }
                Err(e) => return Err(to_df_error(e)),
            }
        }
        Ok(ColumnarValue::Array(variant_array(values)?))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct IsVariantNullFunc {
    signature: Signature,
}

impl IsVariantNullFunc {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for IsVariantNullFunc {
    fn name(&self) -> &str {
        "is_variant_null"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[ArrowDataType]) -> DFResult<ArrowDataType> {
        Ok(ArrowDataType::Boolean)
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> DFResult<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            ArrowDataType::Boolean,
            false,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 1 {
            return plan_err("is_variant_null expects 1 argument");
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let input = arrays[0].as_ref();
        let mut builder = BooleanBuilder::new();
        let Some((values, metadata)) = variant_children(input)? else {
            for _ in 0..input.len() {
                builder.append_value(false);
            }
            return Ok(ColumnarValue::Array(Arc::new(builder.finish())));
        };

        for row in 0..input.len() {
            if input.is_null(row) {
                builder.append_value(false);
            } else {
                let variant = VariantRef::new(values.value(row), metadata.value(row), 0)
                    .map_err(to_df_error)?;
                builder.append_value(variant.is_null().map_err(to_df_error)?);
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SchemaOfVariantFunc {
    signature: Signature,
}

impl SchemaOfVariantFunc {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SchemaOfVariantFunc {
    fn is_strict(&self) -> bool {
        true
    }

    fn name(&self) -> &str {
        "schema_of_variant"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[ArrowDataType]) -> DFResult<ArrowDataType> {
        internal_err("return_field_from_args should be used for schema_of_variant")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DFResult<FieldRef> {
        let [input] = args.arg_fields else {
            return plan_err("schema_of_variant expects 1 argument");
        };
        let dt = input.data_type();
        if dt != &ArrowDataType::Null && dt != &variant_arrow_type() {
            return plan_err(format!(
                "schema_of_variant expects a VARIANT argument, got {dt:?}"
            ));
        }
        Ok(Arc::new(Field::new(
            self.name(),
            ArrowDataType::Utf8,
            input.is_nullable() || dt == &ArrowDataType::Null,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 1 {
            return plan_err("schema_of_variant expects 1 argument");
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        eval_schema_of_variant(arrays[0].as_ref(), i32::MAX as usize).map(ColumnarValue::Array)
    }
}

fn eval_schema_of_variant(input: &dyn Array, max_output_bytes: usize) -> DFResult<ArrayRef> {
    if input.data_type() == &ArrowDataType::Null {
        return Ok(null_array(&ArrowDataType::Utf8, input.len()));
    }
    if input.data_type() != &variant_arrow_type() {
        return plan_err(format!(
            "schema_of_variant expects a VARIANT argument, got {:?}",
            input.data_type()
        ));
    }
    let Some((values, metadata)) = variant_children(input)? else {
        return internal_err("Expected Variant input");
    };
    let mut builder = StringBuilder::new();
    let mut schema = String::new();
    // Arrow Utf8 offsets span the whole batch, including repeated dictionary keys.
    let mut remaining = max_output_bytes;
    for row in 0..input.len() {
        if input.is_null(row) {
            builder.append_null();
            continue;
        }
        if values.is_null(row) || metadata.is_null(row) {
            return Err(DataFusionError::Execution("Null VARIANT child".to_string()));
        }
        let variant =
            VariantRef::new(values.value(row), metadata.value(row), 0).map_err(to_df_error)?;
        schema.clear();
        format_variant_sql_type(
            &infer_variant_sql_type(variant)?,
            &mut schema,
            &mut remaining,
        )?;
        builder.append_value(&schema);
    }
    Ok(Arc::new(builder.finish()))
}

// Spark orders field names with Java String.compareTo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Utf16Key<'a>(&'a str);

impl Ord for Utf16Key<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.encode_utf16().cmp(other.0.encode_utf16())
    }
}

impl PartialOrd for Utf16Key<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, PartialEq, Eq)]
enum VariantSqlType<'a> {
    Void,
    Boolean,
    BigInt,
    Float,
    Double,
    Decimal(u8, u8),
    String,
    Binary,
    Date,
    Timestamp,
    TimestampNtz,
    Uuid,
    Array(Box<VariantSqlType<'a>>),
    Object(BTreeMap<Utf16Key<'a>, VariantSqlType<'a>>),
    Variant,
}

fn infer_variant_sql_type(variant: VariantRef<'_>) -> DFResult<VariantSqlType<'_>> {
    use VariantSqlType::*;

    Ok(match variant.kind().map_err(to_df_error)? {
        VariantKind::Null => Void,
        VariantKind::Boolean => Boolean,
        VariantKind::Long => BigInt,
        VariantKind::Float => Float,
        VariantKind::Double => Double,
        VariantKind::Decimal => {
            let decimal = variant.get_decimal().map_err(to_df_error)?;
            let mut unscaled = decimal.unscaled;
            if unscaled == 0 {
                return Ok(Decimal(1, 0));
            }
            // Spark strips trailing zeros, then expands negative scales to zero.
            let mut scale = i32::from(decimal.scale);
            while unscaled % 10 == 0 {
                unscaled /= 10;
                scale -= 1;
            }
            let precision = i32::from(decimal_precision(unscaled));
            if scale < 0 {
                Decimal((precision - scale) as u8, 0)
            } else {
                Decimal(precision.max(scale) as u8, scale as u8)
            }
        }
        VariantKind::String => String,
        VariantKind::Binary => Binary,
        VariantKind::Date => Date,
        VariantKind::Timestamp => Timestamp,
        VariantKind::TimestampNtz => TimestampNtz,
        VariantKind::Uuid => Uuid,
        VariantKind::Array => {
            let mut element = Void;
            for child in variant.array_elements().map_err(to_df_error)? {
                element = merge_variant_sql_types(element, infer_variant_sql_type(child)?);
            }
            Array(Box::new(element))
        }
        VariantKind::Object => {
            let mut types = BTreeMap::new();
            for (name, child) in variant.fields().map_err(to_df_error)? {
                types.insert(Utf16Key(name), infer_variant_sql_type(child)?);
            }
            Object(types)
        }
    })
}

fn merge_variant_sql_types<'a>(
    left: VariantSqlType<'a>,
    right: VariantSqlType<'a>,
) -> VariantSqlType<'a> {
    use VariantSqlType::*;

    if left == right {
        return left;
    }
    match (left, right) {
        (Void, ty) | (ty, Void) => ty,
        (BigInt, Float) | (Float, BigInt) => Float,
        (BigInt | Float | Decimal(..), Double)
        | (Double, BigInt | Float | Decimal(..))
        | (Float, Decimal(..))
        | (Decimal(..), Float) => Double,
        (BigInt, decimal @ Decimal(..)) | (decimal @ Decimal(..), BigInt) => {
            merge_variant_sql_types(Decimal(20, 0), decimal)
        }
        (Decimal(p1, s1), Decimal(p2, s2)) => {
            let scale = s1.max(s2);
            let precision = (p1 - s1).max(p2 - s2) + scale;
            if precision <= 38 {
                Decimal(precision, scale)
            } else {
                Double
            }
        }
        (Date | TimestampNtz, Timestamp) | (Timestamp, Date | TimestampNtz) => Timestamp,
        (Date, TimestampNtz) | (TimestampNtz, Date) => TimestampNtz,
        (Array(a), Array(b)) => Array(Box::new(merge_variant_sql_types(*a, *b))),
        (Object(mut a), Object(mut b)) => {
            if a.len() < b.len() {
                std::mem::swap(&mut a, &mut b);
            }
            for (key, ty) in b {
                match a.entry(key) {
                    Entry::Vacant(entry) => {
                        entry.insert(ty);
                    }
                    Entry::Occupied(mut entry) => {
                        let previous = entry.insert(Void);
                        entry.insert(merge_variant_sql_types(previous, ty));
                    }
                }
            }
            Object(a)
        }
        _ => Variant,
    }
}

fn push_bounded(out: &mut String, s: &str, remaining: &mut usize) -> DFResult<()> {
    if s.len() > *remaining {
        return Err(DataFusionError::Execution(
            "schema_of_variant output exceeds Arrow Utf8 offset limit".to_string(),
        ));
    }
    out.push_str(s);
    *remaining -= s.len();
    Ok(())
}

fn format_variant_sql_type(
    ty: &VariantSqlType<'_>,
    out: &mut String,
    remaining: &mut usize,
) -> DFResult<()> {
    use VariantSqlType::*;

    let text = match ty {
        Void => "VOID",
        Boolean => "BOOLEAN",
        BigInt => "BIGINT",
        Float => "FLOAT",
        Double => "DOUBLE",
        Decimal(p, s) => return push_bounded(out, &format!("DECIMAL({p},{s})"), remaining),
        String => "STRING",
        Binary => "BINARY",
        Date => "DATE",
        Timestamp => "TIMESTAMP",
        TimestampNtz => "TIMESTAMP_NTZ",
        Uuid => "UUID",
        Array(element) => {
            push_bounded(out, "ARRAY<", remaining)?;
            format_variant_sql_type(element, out, remaining)?;
            ">"
        }
        Object(fields) => {
            push_bounded(out, "OBJECT<", remaining)?;
            for (i, (Utf16Key(name), field)) in fields.iter().enumerate() {
                if i > 0 {
                    push_bounded(out, ", ", remaining)?;
                }
                let mut bytes = name.bytes();
                if bytes
                    .next()
                    .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
                    && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
                {
                    push_bounded(out, name, remaining)?;
                } else {
                    push_bounded(out, "`", remaining)?;
                    for (j, part) in name.split('`').enumerate() {
                        if j > 0 {
                            push_bounded(out, "``", remaining)?;
                        }
                        push_bounded(out, part, remaining)?;
                    }
                    push_bounded(out, "`", remaining)?;
                }
                push_bounded(out, ": ", remaining)?;
                format_variant_sql_type(field, out, remaining)?;
            }
            ">"
        }
        Variant => "VARIANT",
    };
    push_bounded(out, text, remaining)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct VariantGetFunc {
    try_get: bool,
    signature: Signature,
}

impl VariantGetFunc {
    fn new(try_get: bool) -> Self {
        Self {
            try_get,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for VariantGetFunc {
    fn is_strict(&self) -> bool {
        true
    }

    fn name(&self) -> &str {
        if self.try_get {
            "try_variant_get"
        } else {
            "variant_get"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[ArrowDataType]) -> DFResult<ArrowDataType> {
        internal_err("return_field_from_args should be used for variant_get")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DFResult<FieldRef> {
        if args.arg_fields.len() != 2 && args.arg_fields.len() != 3 {
            return plan_err(format!("{} expects 2 or 3 arguments", self.name()));
        }
        let output = match args.arg_fields.len() {
            2 => variant_get_output_type(None)?,
            3 => {
                let Some(type_arg) = args.scalar_arguments.get(2).and_then(|v| *v) else {
                    return plan_err("variant_get type argument must be a string literal");
                };
                variant_get_output_type(Some(type_arg))?
            }
            _ => unreachable!("argument count checked above"),
        };
        Ok(Arc::new(Field::new(
            self.name(),
            output.arrow_type().clone(),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 2 && args.args.len() != 3 {
            return plan_err(format!("{} expects 2 or 3 arguments", self.name()));
        }
        let output = if args.return_type() == &variant_arrow_type() {
            VariantGetOutput::Variant
        } else {
            VariantGetOutput::Scalar(args.return_type().clone())
        };
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let variants = arrays[0].as_ref();
        let paths = arrays[1].as_ref();
        let Some((values, metadata)) = variant_children(variants)? else {
            return Ok(ColumnarValue::Array(null_array(
                output.arrow_type(),
                variants.len(),
            )));
        };

        match output {
            VariantGetOutput::Variant => {
                let mut result = Vec::with_capacity(variants.len());
                for row in 0..variants.len() {
                    result.push(self.variant_at_path(variants, values, metadata, paths, row)?);
                }
                Ok(ColumnarValue::Array(variant_array(result)?))
            }
            VariantGetOutput::Scalar(data_type) => {
                let mut scalars = Vec::with_capacity(variants.len());
                for row in 0..variants.len() {
                    match self.variant_at_path_ref(variants, values, metadata, paths, row)? {
                        Some(variant) => scalars.push(cast_variant_to_scalar(
                            variant,
                            &data_type,
                            !self.try_get,
                        )?),
                        None => scalars.push(ScalarValue::try_from(&data_type)?),
                    }
                }
                if scalars.is_empty() {
                    return Ok(ColumnarValue::Array(null_array(&data_type, 0)));
                }
                Ok(ColumnarValue::Array(ScalarValue::iter_to_array(scalars)?))
            }
        }
    }
}

impl VariantGetFunc {
    fn variant_at_path(
        &self,
        variants: &dyn Array,
        values: &BinaryArray,
        metadata: &BinaryArray,
        paths: &dyn Array,
        row: usize,
    ) -> DFResult<Option<GenericVariant>> {
        self.variant_at_path_ref(variants, values, metadata, paths, row)?
            .map(|variant| variant.to_owned_variant().map_err(to_df_error))
            .transpose()
    }

    fn variant_at_path_ref<'a>(
        &self,
        variants: &dyn Array,
        values: &'a BinaryArray,
        metadata: &'a BinaryArray,
        paths: &dyn Array,
        row: usize,
    ) -> DFResult<Option<VariantRef<'a>>> {
        if variants.is_null(row) || paths.is_null(row) {
            return Ok(None);
        }
        let path = string_at(paths, row)?;
        let Some(path) = path else {
            return Ok(None);
        };
        let variant =
            VariantRef::new(values.value(row), metadata.value(row), 0).map_err(to_df_error)?;
        match variant.get_path(&path) {
            Ok(value) => Ok(value),
            Err(e) if self.try_get => {
                let _ = e;
                Ok(None)
            }
            Err(e) => Err(to_df_error(e)),
        }
    }
}

#[derive(Clone, Debug)]
enum VariantGetOutput {
    Variant,
    Scalar(ArrowDataType),
}

impl VariantGetOutput {
    fn arrow_type(&self) -> &ArrowDataType {
        match self {
            Self::Variant => {
                static VARIANT_TYPE: std::sync::LazyLock<ArrowDataType> =
                    std::sync::LazyLock::new(variant_arrow_type);
                &VARIANT_TYPE
            }
            Self::Scalar(data_type) => data_type,
        }
    }
}

fn variant_get_output_type(type_arg: Option<&ScalarValue>) -> DFResult<VariantGetOutput> {
    let Some(type_arg) = type_arg else {
        return Ok(VariantGetOutput::Variant);
    };
    let type_name = match type_arg {
        ScalarValue::Utf8(Some(v))
        | ScalarValue::LargeUtf8(Some(v))
        | ScalarValue::Utf8View(Some(v)) => v,
        ScalarValue::Utf8(None) | ScalarValue::LargeUtf8(None) | ScalarValue::Utf8View(None) => {
            return plan_err("variant_get type argument must not be NULL");
        }
        _ => return plan_err("variant_get type argument must be a string literal"),
    };
    parse_variant_get_type(type_name)
}

fn parse_variant_get_type(type_name: &str) -> DFResult<VariantGetOutput> {
    let normalized = type_name.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "variant" => Ok(VariantGetOutput::Variant),
        "boolean" | "bool" => Ok(VariantGetOutput::Scalar(ArrowDataType::Boolean)),
        "byte" | "tinyint" => Ok(VariantGetOutput::Scalar(ArrowDataType::Int8)),
        "short" | "smallint" => Ok(VariantGetOutput::Scalar(ArrowDataType::Int16)),
        "int" | "integer" => Ok(VariantGetOutput::Scalar(ArrowDataType::Int32)),
        "long" | "bigint" => Ok(VariantGetOutput::Scalar(ArrowDataType::Int64)),
        "float" | "real" => Ok(VariantGetOutput::Scalar(ArrowDataType::Float32)),
        "double" => Ok(VariantGetOutput::Scalar(ArrowDataType::Float64)),
        "string" | "varchar" | "text" => Ok(VariantGetOutput::Scalar(ArrowDataType::Utf8)),
        "decimal" => Ok(VariantGetOutput::Scalar(ArrowDataType::Decimal128(10, 0))),
        _ if normalized.starts_with("decimal(") && normalized.ends_with(')') => {
            let inner = &normalized["decimal(".len()..normalized.len() - 1];
            let Some((precision, scale)) = inner.split_once(',') else {
                return plan_err(format!("Invalid decimal type for variant_get: {type_name}"));
            };
            let precision = precision
                .trim()
                .parse::<u8>()
                .map_err(|e| DataFusionError::Plan(format!("Invalid decimal precision: {e}")))?;
            let scale = scale
                .trim()
                .parse::<i8>()
                .map_err(|e| DataFusionError::Plan(format!("Invalid decimal scale: {e}")))?;
            Ok(VariantGetOutput::Scalar(ArrowDataType::Decimal128(
                precision, scale,
            )))
        }
        _ => plan_err(format!("Unsupported variant_get type: {type_name}")),
    }
}

fn cast_variant_to_scalar(
    variant: VariantRef<'_>,
    target: &ArrowDataType,
    fail_on_error: bool,
) -> DFResult<ScalarValue> {
    if variant.is_null().map_err(to_df_error)? {
        return ScalarValue::try_from(target);
    }
    let result = match target {
        ArrowDataType::Boolean => cast_to_boolean(variant),
        ArrowDataType::Int8 => cast_to_i64(variant).and_then(|v| {
            i8::try_from(v)
                .map(ScalarValue::from)
                .map_err(|_| invalid_cast())
        }),
        ArrowDataType::Int16 => cast_to_i64(variant).and_then(|v| {
            i16::try_from(v)
                .map(ScalarValue::from)
                .map_err(|_| invalid_cast())
        }),
        ArrowDataType::Int32 => cast_to_i64(variant).and_then(|v| {
            i32::try_from(v)
                .map(ScalarValue::from)
                .map_err(|_| invalid_cast())
        }),
        ArrowDataType::Int64 => cast_to_i64(variant).map(ScalarValue::from),
        ArrowDataType::Float32 => {
            cast_to_f64(variant).map(|v| ScalarValue::Float32(Some(v as f32)))
        }
        ArrowDataType::Float64 => cast_to_f64(variant).map(ScalarValue::from),
        ArrowDataType::Utf8 => cast_to_string(variant).map(ScalarValue::from),
        ArrowDataType::Decimal128(precision, scale) => cast_to_decimal(variant, *precision, *scale),
        _ => Err(invalid_cast()),
    };

    match result {
        Ok(value) => Ok(value),
        Err(e) if !fail_on_error => {
            let _ = e;
            ScalarValue::try_from(target)
        }
        Err(e) => Err(e),
    }
}

fn cast_to_boolean(variant: VariantRef<'_>) -> DFResult<ScalarValue> {
    match variant.kind().map_err(to_df_error)? {
        VariantKind::Boolean => Ok(ScalarValue::Boolean(Some(
            variant.get_boolean().map_err(to_df_error)?,
        ))),
        VariantKind::String => match variant
            .get_string()
            .map_err(to_df_error)?
            .to_ascii_lowercase()
            .as_str()
        {
            "true" => Ok(ScalarValue::Boolean(Some(true))),
            "false" => Ok(ScalarValue::Boolean(Some(false))),
            _ => Err(invalid_cast()),
        },
        _ => Err(invalid_cast()),
    }
}

fn cast_to_i64(variant: VariantRef<'_>) -> DFResult<i64> {
    match variant.kind().map_err(to_df_error)? {
        VariantKind::Long
        | VariantKind::Date
        | VariantKind::Timestamp
        | VariantKind::TimestampNtz => variant.get_long().map_err(to_df_error),
        VariantKind::String => variant
            .get_string()
            .map_err(to_df_error)?
            .parse::<i64>()
            .map_err(|_| invalid_cast()),
        VariantKind::Decimal => {
            let decimal = variant.get_decimal().map_err(to_df_error)?;
            decimal_to_i64_truncating(decimal.unscaled, decimal.scale)
        }
        VariantKind::Double => f64_to_i64_truncating(variant.get_double().map_err(to_df_error)?),
        VariantKind::Float => {
            f64_to_i64_truncating(variant.get_float().map_err(to_df_error)? as f64)
        }
        _ => Err(invalid_cast()),
    }
}

/// Cast a variant decimal to i64 the way Spark/Java `VariantGet` does: drop the fractional
/// digits toward zero (`RoundingMode.DOWN`), then require the result to fit. Rust integer
/// division truncates toward zero, so this matches Java `DOWN` for negatives too.
fn decimal_to_i64_truncating(unscaled: i128, scale: i8) -> DFResult<i64> {
    let integral = if scale <= 0 {
        let factor = 10_i128
            .checked_pow(-(scale as i32) as u32)
            .ok_or_else(invalid_cast)?;
        unscaled.checked_mul(factor).ok_or_else(invalid_cast)?
    } else {
        let factor = 10_i128.checked_pow(scale as u32).ok_or_else(invalid_cast)?;
        unscaled / factor
    };
    i64::try_from(integral).map_err(|_| invalid_cast())
}

/// Cast a variant float/double to i64 by truncating toward zero, rejecting NaN, infinity,
/// and out-of-range values -- mirroring Java `VariantGet`'s `RoundingMode.DOWN` plus its
/// integral-fit check.
fn f64_to_i64_truncating(value: f64) -> DFResult<i64> {
    let truncated = value.trunc();
    // The representable i64 range as f64 is [-2^63, 2^63); 2^63 is i64::MAX + 1.
    if truncated.is_finite()
        && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&truncated)
    {
        Ok(truncated as i64)
    } else {
        Err(invalid_cast())
    }
}

fn cast_to_f64(variant: VariantRef<'_>) -> DFResult<f64> {
    match variant.kind().map_err(to_df_error)? {
        VariantKind::Long
        | VariantKind::Date
        | VariantKind::Timestamp
        | VariantKind::TimestampNtz => Ok(variant.get_long().map_err(to_df_error)? as f64),
        VariantKind::Double => variant.get_double().map_err(to_df_error),
        VariantKind::Float => Ok(variant.get_float().map_err(to_df_error)? as f64),
        VariantKind::Decimal => {
            let decimal = variant.get_decimal().map_err(to_df_error)?;
            Ok(decimal.unscaled as f64 / 10f64.powi(decimal.scale as i32))
        }
        VariantKind::String => variant
            .get_string()
            .map_err(to_df_error)?
            .parse::<f64>()
            .map_err(|_| invalid_cast()),
        _ => Err(invalid_cast()),
    }
}

pub(crate) fn cast_to_string(variant: VariantRef<'_>) -> DFResult<String> {
    match variant.kind().map_err(to_df_error)? {
        VariantKind::Object | VariantKind::Array => variant.to_json().map_err(to_df_error),
        VariantKind::Boolean => Ok(variant.get_boolean().map_err(to_df_error)?.to_string()),
        VariantKind::Long
        | VariantKind::Date
        | VariantKind::Timestamp
        | VariantKind::TimestampNtz => Ok(variant.get_long().map_err(to_df_error)?.to_string()),
        VariantKind::String => variant.get_string().map_err(to_df_error),
        VariantKind::Double => Ok(variant.get_double().map_err(to_df_error)?.to_string()),
        VariantKind::Decimal => Ok(variant
            .get_decimal()
            .map_err(to_df_error)?
            .to_plain_string()),
        VariantKind::Float => Ok(variant.get_float().map_err(to_df_error)?.to_string()),
        _ => variant.to_json().map_err(to_df_error),
    }
}

fn cast_to_decimal(variant: VariantRef<'_>, precision: u8, scale: i8) -> DFResult<ScalarValue> {
    let unscaled = match variant.kind().map_err(to_df_error)? {
        VariantKind::Long
        | VariantKind::Date
        | VariantKind::Timestamp
        | VariantKind::TimestampNtz => {
            rescale_decimal(variant.get_long().map_err(to_df_error)? as i128, 0, scale)?
        }
        VariantKind::Decimal => {
            let decimal = variant.get_decimal().map_err(to_df_error)?;
            rescale_decimal(decimal.unscaled, decimal.scale, scale)?
        }
        VariantKind::String => {
            let parsed = parse_decimal_string(&variant.get_string().map_err(to_df_error)?)
                .ok_or_else(invalid_cast)?;
            rescale_decimal(parsed.unscaled, parsed.scale, scale)?
        }
        _ => return Err(invalid_cast()),
    };
    if decimal_precision(unscaled) > precision {
        return Err(invalid_cast());
    }
    Ok(ScalarValue::Decimal128(Some(unscaled), precision, scale))
}

fn rescale_decimal(unscaled: i128, from_scale: i8, to_scale: i8) -> DFResult<i128> {
    match to_scale.cmp(&from_scale) {
        std::cmp::Ordering::Equal => Ok(unscaled),
        std::cmp::Ordering::Greater => {
            let factor = 10_i128
                .checked_pow((to_scale - from_scale) as u32)
                .ok_or_else(invalid_cast)?;
            unscaled.checked_mul(factor).ok_or_else(invalid_cast)
        }
        std::cmp::Ordering::Less => {
            let factor = 10_i128
                .checked_pow((from_scale - to_scale) as u32)
                .ok_or_else(invalid_cast)?;
            if unscaled % factor == 0 {
                Ok(unscaled / factor)
            } else {
                Err(invalid_cast())
            }
        }
    }
}

fn parse_decimal_string(input: &str) -> Option<VariantDecimal> {
    let input = input.trim();
    if input.is_empty() || input.contains(['e', 'E']) {
        return None;
    }
    let negative = input.starts_with('-');
    let unsigned = input.strip_prefix('-').unwrap_or(input);
    if unsigned.is_empty()
        || unsigned.matches('.').count() > 1
        || !unsigned.bytes().all(|ch| ch == b'.' || ch.is_ascii_digit())
    {
        return None;
    }
    let scale = unsigned
        .split_once('.')
        .map(|(_, fraction)| fraction.len())
        .unwrap_or(0);
    let digits: String = unsigned
        .bytes()
        .filter(|ch| *ch != b'.')
        .map(char::from)
        .collect();
    let significant = digits.trim_start_matches('0');
    let precision = if significant.is_empty() {
        1
    } else {
        significant.len()
    };
    if precision > 38 || scale > 38 {
        return None;
    }
    let mut unscaled = digits.parse::<i128>().ok()?;
    if negative {
        unscaled = -unscaled;
    }
    Some(VariantDecimal {
        unscaled,
        precision: precision as u8,
        scale: scale as i8,
    })
}

fn decimal_precision(unscaled: i128) -> u8 {
    let mut value = unscaled.unsigned_abs();
    if value == 0 {
        return 1;
    }
    let mut precision = 0;
    while value > 0 {
        precision += 1;
        value /= 10;
    }
    precision
}

fn string_at(array: &dyn Array, row: usize) -> DFResult<Option<String>> {
    if array.is_null(row) {
        return Ok(None);
    }
    match array.data_type() {
        ArrowDataType::Utf8 => Ok(Some(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| DataFusionError::Internal("Expected Utf8 array".to_string()))?
                .value(row)
                .to_string(),
        )),
        ArrowDataType::LargeUtf8 => Ok(Some(
            array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| DataFusionError::Internal("Expected LargeUtf8 array".to_string()))?
                .value(row)
                .to_string(),
        )),
        ArrowDataType::Utf8View => Ok(Some(
            array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| DataFusionError::Internal("Expected Utf8View array".to_string()))?
                .value(row)
                .to_string(),
        )),
        other => plan_err(format!("Expected string array, got {other:?}")),
    }
}

pub(crate) fn variant_children(
    array: &dyn Array,
) -> DFResult<Option<(&BinaryArray, &BinaryArray)>> {
    let ArrowDataType::Struct(fields) = array.data_type() else {
        return Ok(None);
    };
    if fields.len() != 2
        || fields[0].name() != "value"
        || fields[0].data_type() != &ArrowDataType::Binary
        || fields[1].name() != "metadata"
        || fields[1].data_type() != &ArrowDataType::Binary
    {
        return Ok(None);
    }
    let array = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| DataFusionError::Internal("Expected Variant StructArray".to_string()))?;
    let values = array
        .column(0)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Expected Variant.value BinaryArray".to_string())
        })?;
    let metadata = array
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Expected Variant.metadata BinaryArray".to_string())
        })?;
    Ok(Some((values, metadata)))
}

fn variant_array(values: Vec<Option<GenericVariant>>) -> DFResult<ArrayRef> {
    let len = values.len();
    let mut value_builder = BinaryBuilder::new();
    let mut metadata_builder = BinaryBuilder::new();
    let mut validities = Vec::with_capacity(len);
    for value in values {
        match value {
            Some(variant) => {
                value_builder.append_value(variant.value());
                metadata_builder.append_value(variant.metadata());
                validities.push(true);
            }
            None => {
                value_builder.append_value(&[] as &[u8]);
                metadata_builder.append_value(&[] as &[u8]);
                validities.push(false);
            }
        }
    }
    let nulls = if validities.iter().all(|valid| *valid) {
        None
    } else {
        Some(NullBuffer::new(BooleanBuffer::from(validities)))
    };
    let array = StructArray::try_new(
        variant_fields(),
        vec![
            Arc::new(value_builder.finish()),
            Arc::new(metadata_builder.finish()),
        ],
        nulls,
    )?;
    Ok(Arc::new(array))
}

pub(crate) fn variant_arrow_type() -> ArrowDataType {
    paimon::arrow::variant_arrow_type()
}

fn variant_fields() -> Fields {
    match variant_arrow_type() {
        ArrowDataType::Struct(fields) => fields,
        _ => unreachable!("variant_arrow_type must be a struct"),
    }
}

fn null_array(data_type: &ArrowDataType, len: usize) -> ArrayRef {
    datafusion::arrow::array::new_null_array(data_type, len)
}

fn invalid_cast() -> DataFusionError {
    DataFusionError::Execution("Invalid Variant cast".to_string())
}

fn to_df_error(error: paimon::Error) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

fn plan_err<T>(message: impl Into<String>) -> DFResult<T> {
    Err(DataFusionError::Plan(message.into()))
}

fn internal_err<T>(message: impl Into<String>) -> DFResult<T> {
    Err(DataFusionError::Internal(message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{BooleanArray, Int32Array, StringArray};

    async fn collect_one(sql: &str) -> datafusion::arrow::record_batch::RecordBatch {
        let ctx = SessionContext::new();
        register_variant_functions(&ctx);
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        assert_eq!(batches.len(), 1);
        batches.into_iter().next().unwrap()
    }

    #[tokio::test]
    async fn parse_json_and_variant_get_scalars() {
        let batch = collect_one(
            r#"
            SELECT
              variant_get(parse_json('{"age":26,"city":"Beijing","nested":{"name":"Alice"},"arr":[1,2,3]}'), '$.age', 'int') AS age,
              variant_get(parse_json('{"age":26,"city":"Beijing","nested":{"name":"Alice"},"arr":[1,2,3]}'), '$.city', 'string') AS city,
              variant_get(parse_json('{"age":26,"city":"Beijing","nested":{"name":"Alice"},"arr":[1,2,3]}'), '$.nested.name', 'string') AS name,
              variant_get(parse_json('{"age":26,"city":"Beijing","nested":{"name":"Alice"},"arr":[1,2,3]}'), '$.arr[1]', 'int') AS arr_value
            "#,
        )
        .await;

        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            26
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "Beijing"
        );
        assert_eq!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "Alice"
        );
        assert_eq!(
            batch
                .column(3)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            2
        );
    }

    #[tokio::test]
    async fn schema_of_variant_matches_spark() {
        for (json, expected) in [
            ("null", "VOID"),
            ("1", "BIGINT"),
            ("1.0", "DECIMAL(1,0)"),
            ("0.01", "DECIMAL(2,2)"),
            ("1.00", "DECIMAL(1,0)"),
            ("10.00", "DECIMAL(2,0)"),
            ("10.10", "DECIMAL(3,1)"),
            ("0.0", "DECIMAL(1,0)"),
            ("-0.0", "DECIMAL(1,0)"),
            ("0.00", "DECIMAL(1,0)"),
            ("2147483647.999", "DECIMAL(13,3)"),
            ("9223372036854775808", "DECIMAL(19,0)"),
            ("-9223372036854775808.0", "DECIMAL(19,0)"),
            ("9999999999999999999.9999999999999999999", "DECIMAL(38,19)"),
            ("9999999999999999999.99999999999999999999", "DOUBLE"),
            ("1E0", "DOUBLE"),
            ("true", "BOOLEAN"),
            (r#""2000-01-01""#, "STRING"),
            ("{}", "OBJECT<>"),
            (r#"{"a":0}"#, "OBJECT<a: BIGINT>"),
            (
                r#"{"b":{"c":"c"},"a":["a"]}"#,
                "OBJECT<a: ARRAY<STRING>, b: OBJECT<c: STRING>>",
            ),
            ("[]", "ARRAY<VOID>"),
            ("[false]", "ARRAY<BOOLEAN>"),
            ("[null, 1, 1.0]", "ARRAY<DECIMAL(20,0)>"),
            ("[null, 1, 1.1]", "ARRAY<DECIMAL(21,1)>"),
            ("[123.456, 1]", "ARRAY<DECIMAL(23,3)>"),
            ("[123456.789, 123.456789]", "ARRAY<DECIMAL(12,6)>"),
            ("[1, 11111111111111111111111111111111111111]", "ARRAY<DECIMAL(38,0)>"),
            ("[1.1, 11111111111111111111111111111111111111]", "ARRAY<DOUBLE>"),
            ("[1, 1.1234567890123456789]", "ARRAY<DOUBLE>"),
            (r#"[1, "1"]"#, "ARRAY<VARIANT>"),
            ("[{}, true]", "ARRAY<VARIANT>"),
            ("[[], [1], [1E0]]", "ARRAY<ARRAY<DOUBLE>>"),
            (
                r#"[{"c":""},{"a":null},{"b":1}]"#,
                "ARRAY<OBJECT<a: VOID, b: BIGINT, c: STRING>>",
            ),
            (
                r#"[{"a":""},{"a":null},{"b":1}]"#,
                "ARRAY<OBJECT<a: STRING, b: BIGINT>>",
            ),
            (
                r#"[{"a":1,"b":null},{"b":true,"a":1E0}]"#,
                "ARRAY<OBJECT<a: DOUBLE, b: BOOLEAN>>",
            ),
            (
                r#"[{"a":{"x":[1]}},{"a":{"x":[true],"y":2}}]"#,
                "ARRAY<OBJECT<a: OBJECT<x: ARRAY<VARIANT>, y: BIGINT>>>",
            ),
            (
                r#"{"STRUCT":{"!special!":true}}"#,
                "OBJECT<STRUCT: OBJECT<`!special!`: BOOLEAN>>",
            ),
            (
                r#"{"it's":1,"1abc":2,"":3,"a`b":4,"a b":5,"_x2":6}"#,
                "OBJECT<``: BIGINT, `1abc`: BIGINT, _x2: BIGINT, `a b`: BIGINT, `a``b`: BIGINT, `it's`: BIGINT>",
            ),
            (
                r#"{"！":1,"😀":true}"#,
                "OBJECT<`😀`: BOOLEAN, `！`: BIGINT>",
            ),
            (
                r#"[{"！":1},{"😀":true,"！":1E0}]"#,
                "ARRAY<OBJECT<`😀`: BOOLEAN, `！`: DOUBLE>>",
            ),
        ] {
            let sql = format!("SELECT schema_of_variant(parse_json('{}'))", json.replace('\'', "''"));
            let batch = collect_one(&sql).await;
            let result = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(result.value(0), expected, "{json}");
        }
    }

    #[tokio::test]
    async fn schema_of_variant_merges_object_keys_case_sensitively() {
        for (json, expected) in [
            (
                r#"[{"id":1},{"ID":2}]"#,
                "ARRAY<OBJECT<ID: BIGINT, id: BIGINT>>",
            ),
            (
                r#"[{"ID":2},{"id":1}]"#,
                "ARRAY<OBJECT<ID: BIGINT, id: BIGINT>>",
            ),
            (
                r#"[{"id":1},{"ID":true}]"#,
                "ARRAY<OBJECT<ID: BOOLEAN, id: BIGINT>>",
            ),
            (
                r#"[{"a":{"id":1}},{"a":{"ID":2}}]"#,
                "ARRAY<OBJECT<a: OBJECT<ID: BIGINT, id: BIGINT>>>",
            ),
        ] {
            let sql = format!("SELECT schema_of_variant(parse_json('{json}'))");
            let batch = collect_one(&sql).await;
            let result = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(result.value(0), expected, "{json}");
        }
    }

    #[test]
    fn schema_of_variant_binary_primitives_and_merges() {
        fn schema(value: &[u8]) -> String {
            let variant = VariantRef::new(value, &[1, 0, 0], 0).unwrap();
            let mut out = String::new();
            let mut remaining = i32::MAX as usize;
            format_variant_sql_type(
                &infer_variant_sql_type(variant).unwrap(),
                &mut out,
                &mut remaining,
            )
            .unwrap();
            out
        }

        // Primitive type tags occupy the high six bits of the header.
        let decimal = [
            vec![10 << 2, 19],
            11_234_567_890_123_456_789_i128.to_le_bytes().to_vec(),
        ]
        .concat();
        let primitives: &[(&str, &[u8])] = &[
            ("VOID", &[0]),
            ("BOOLEAN", &[1 << 2]),
            ("BIGINT", &[3 << 2, 1]),
            ("DOUBLE", &[7 << 2, 0, 0, 0, 0, 0, 0, 0, 0]),
            ("DECIMAL(20,19)", &decimal),
            ("DATE", &[11 << 2, 0, 0, 0, 0]),
            ("TIMESTAMP", &[12 << 2, 0, 0, 0, 0, 0, 0, 0, 0]),
            ("TIMESTAMP_NTZ", &[13 << 2, 0, 0, 0, 0, 0, 0, 0, 0]),
            ("FLOAT", &[14 << 2, 0, 0, 0, 0]),
            ("BINARY", &[15 << 2, 1, 0, 0, 0, 42]),
            ("STRING", &[1]),
            (
                "UUID",
                &[20 << 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            ),
        ];
        for &(a, left) in primitives {
            assert_eq!(schema(left), a);
            for &(b, right) in primitives {
                let expected = match (a.min(b), a.max(b)) {
                    _ if a == b || b == "VOID" => a,
                    _ if a == "VOID" => b,
                    ("BIGINT", "FLOAT") => "FLOAT",
                    ("BIGINT", "DOUBLE" | "DECIMAL(20,19)")
                    | ("DECIMAL(20,19)", "DOUBLE" | "FLOAT")
                    | ("DOUBLE", "FLOAT") => "DOUBLE",
                    ("DATE", "TIMESTAMP") | ("TIMESTAMP", "TIMESTAMP_NTZ") => "TIMESTAMP",
                    ("DATE", "TIMESTAMP_NTZ") => "TIMESTAMP_NTZ",
                    _ => "VARIANT",
                };
                // Two elements with one-byte offsets.
                let offsets = [3, 2, 0, left.len() as u8, (left.len() + right.len()) as u8];
                let array = [offsets.as_slice(), left, right].concat();
                assert_eq!(schema(&array), format!("ARRAY<{expected}>"), "{a}, {b}");
            }
        }
    }

    #[tokio::test]
    async fn schema_of_variant_distinguishes_nulls() {
        let batch = collect_one(
            "SELECT schema_of_variant(NULL), schema_of_variant(parse_json(j))
             FROM (VALUES (1, NULL), (2, 'null'), (3, '1')) AS t(id, j) ORDER BY id",
        )
        .await;
        assert_eq!(batch.column(0).null_count(), 3);
        let schemas = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            schemas.iter().collect::<Vec<_>>(),
            [None, Some("VOID"), Some("BIGINT")]
        );
    }

    #[tokio::test]
    async fn schema_of_variant_rejects_invalid_arguments_at_plan_time() {
        let ctx = SessionContext::new();
        register_variant_functions(&ctx);
        let literal = ctx.sql("SELECT X'00'").await.unwrap();
        assert_eq!(
            literal.schema().field(0).data_type(),
            &ArrowDataType::Binary
        );
        for arg in [
            "CAST(1 AS INT)",
            "'text'",
            "named_struct('value', 1, 'metadata', 2)",
            "named_struct('value', X'00', 'metadata', X'010000')",
        ] {
            let sql = format!("SELECT schema_of_variant({arg})");
            let err = ctx.sql(&sql).await.unwrap_err();
            assert!(
                err.to_string()
                    .contains("schema_of_variant expects a VARIANT argument"),
                "{err}"
            );
        }
        for (args, expected) in [
            ("", "'schema_of_variant' does not support zero arguments"),
            (
                "NULL, NULL",
                "'schema_of_variant' expected 1 arguments but received 2",
            ),
        ] {
            let sql = format!("SELECT schema_of_variant({args})");
            let err = ctx.sql(&sql).await.unwrap_err();
            assert!(err.to_string().contains(expected), "{err}");
        }
    }

    #[test]
    fn schema_of_variant_rejects_binary_struct_without_field_ids() {
        let plain = StructArray::new(
            vec![
                Field::new("value", ArrowDataType::Binary, false),
                Field::new("metadata", ArrowDataType::Binary, false),
            ]
            .into(),
            vec![
                Arc::new(BinaryArray::from(vec![&[0][..]])),
                Arc::new(BinaryArray::from(vec![&[1, 0, 0][..]])),
            ],
            None,
        );
        let field = Arc::new(Field::new("v", plain.data_type().clone(), false));
        let plan_err = SchemaOfVariantFunc::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &[field],
                scalar_arguments: &[None],
            })
            .unwrap_err();
        let eval_err = eval_schema_of_variant(&plain, i32::MAX as usize).unwrap_err();
        for err in [plan_err, eval_err] {
            assert!(matches!(err, DataFusionError::Plan(msg)
                if msg.contains("schema_of_variant expects a VARIANT argument")));
        }
    }

    #[test]
    fn schema_of_variant_limits_utf8_bytes_per_batch() {
        let assert_overflow = |input: &dyn Array, limit| {
            let err = eval_schema_of_variant(input, limit).unwrap_err();
            assert!(matches!(err, DataFusionError::Execution(msg)
                if msg == "schema_of_variant output exceeds Arrow Utf8 offset limit"));
        };

        // One dictionary entry expands twice, including the escaped backtick.
        let value = GenericVariant::parse_json(r#"{"é`x":{"é`x":1}}"#).unwrap();
        let row = variant_array(vec![Some(value)]).unwrap();
        let expected = "OBJECT<`é``x`: OBJECT<`é``x`: BIGINT>>";
        let output = eval_schema_of_variant(row.as_ref(), expected.len()).unwrap();
        assert_eq!(
            output
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            expected
        );
        assert_overflow(row.as_ref(), expected.len() - 1);
        assert_overflow(row.as_ref(), "OBJECT<`é``x`: OBJECT<`é`".len());

        let value = GenericVariant::parse_json("1").unwrap();
        let batch = variant_array(vec![Some(value.clone()), None, Some(value)]).unwrap();
        let limit = 2 * "BIGINT".len();
        let output = eval_schema_of_variant(batch.as_ref(), limit).unwrap();
        assert_eq!(output.null_count(), 1);
        assert_overflow(batch.as_ref(), limit - 1);
    }

    #[test]
    fn schema_of_variant_merges_wide_object_array() {
        let objects = (0..2000)
            .rev()
            .map(|i| format!(r#"{{"k{i:04}":{i}}}"#))
            .collect::<Vec<_>>()
            .join(",");
        let fields = (0..2000)
            .map(|i| format!("k{i:04}: BIGINT"))
            .collect::<Vec<_>>()
            .join(", ");
        let value = GenericVariant::parse_json(&format!("[{objects}]")).unwrap();
        let input = variant_array(vec![Some(value)]).unwrap();
        let expected = format!("ARRAY<OBJECT<{fields}>>");
        let output = eval_schema_of_variant(input.as_ref(), expected.len()).unwrap();
        assert_eq!(
            output
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            expected
        );
    }

    #[test]
    fn schema_of_variant_empty_batch_and_invalid_payloads() {
        let udf = SchemaOfVariantFunc::new();
        let invoke = |input: ArrayRef| {
            let arg_fields = vec![Arc::new(Field::new("v", input.data_type().clone(), false))];
            let return_field = udf.return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None],
            })?;
            assert!(!return_field.is_nullable());
            udf.invoke_with_args(ScalarFunctionArgs {
                number_rows: input.len(),
                args: vec![ColumnarValue::Array(input)],
                arg_fields,
                return_field,
                config_options: Default::default(),
            })
        };
        let empty = invoke(variant_array(vec![]).unwrap()).unwrap();
        assert_eq!(empty.data_type(), ArrowDataType::Utf8);
        assert_eq!(empty.into_array(0).unwrap().len(), 0);

        let malformed = StructArray::try_new(
            variant_fields(),
            vec![
                Arc::new(BinaryArray::from(vec![&[0][..]])),
                Arc::new(BinaryArray::from(vec![&[0][..]])),
            ],
            None,
        )
        .unwrap();
        let err = invoke(Arc::new(malformed)).unwrap_err();
        assert!(
            err.to_string()
                .contains("Malformed Variant metadata version"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn variant_null_is_distinct_from_sql_null() {
        let batch = collect_one(
            "SELECT is_variant_null(parse_json('null')) AS variant_null, is_variant_null(NULL) AS sql_null",
        )
        .await;
        let variant_null = batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let sql_null = batch
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(variant_null.value(0));
        assert!(!sql_null.value(0));
    }

    #[tokio::test]
    async fn try_functions_return_null_on_invalid_input() {
        let batch = collect_one(
            r#"
            SELECT
              try_parse_json('{bad json') AS bad_json,
              try_variant_get(parse_json('{"age":"not an int"}'), '$.age', 'int') AS bad_cast,
              variant_get(parse_json('{}'), '$.missing', 'int') AS missing_path
            "#,
        )
        .await;
        assert!(batch.column(0).is_null(0));
        assert!(batch.column(1).is_null(0));
        assert!(batch.column(2).is_null(0));
    }

    #[tokio::test]
    async fn strict_functions_surface_errors() {
        let ctx = SessionContext::new();
        register_variant_functions(&ctx);
        let err = ctx
            .sql("SELECT parse_json('{bad json')")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Expected"));

        let err = ctx
            .sql("SELECT variant_get(parse_json('{\"age\":\"not an int\"}'), '$.age', 'int')")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Invalid Variant cast"));
    }

    #[tokio::test]
    async fn variant_get_rejects_non_literal_type_argument() {
        let ctx = SessionContext::new();
        register_variant_functions(&ctx);
        let sql = r#"
            SELECT variant_get(parse_json('{"age":26}'), '$.age', type_name)
            FROM (VALUES ('int')) AS t(type_name)
        "#;
        let err = match ctx.sql(sql).await {
            Ok(df) => df.collect().await.unwrap_err(),
            Err(err) => err,
        };
        assert!(err
            .to_string()
            .contains("variant_get type argument must be a string literal"));
    }

    #[tokio::test]
    async fn variant_get_int_truncates_decimals_and_floats_like_spark() {
        // Spark/Java cast a JSON number to an integer with RoundingMode.DOWN (truncate
        // toward zero). Rust previously rejected any decimal with a fractional part and
        // every float, so this whole query used to error / return NULL.
        let batch = collect_one(
            r#"SELECT
              variant_get(parse_json('{"a":19.99}'), '$.a', 'int') AS pos_dec,
              variant_get(parse_json('{"a":-3.9}'), '$.a', 'int') AS neg_dec,
              try_variant_get(parse_json('{"a":19.99}'), '$.a', 'int') AS try_dec,
              variant_get(parse_json('{"a":2.5e0}'), '$.a', 'int') AS flt
            "#,
        )
        .await;
        let col = |i: usize| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0)
        };
        assert_eq!(col(0), 19, "19.99 truncates to 19");
        assert_eq!(col(1), -3, "-3.9 truncates toward zero to -3, not -4");
        assert_eq!(col(2), 19, "try_variant_get truncates too");
        assert_eq!(col(3), 2, "a fractional number truncates to 2");
    }
}
