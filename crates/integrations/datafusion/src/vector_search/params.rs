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

use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};

use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;
use paimon::table::VectorDistanceRange;

use crate::table_function_args::extract_int_literal;

use super::FUNCTION_NAME;

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct VectorSearchParams {
    pub limit: Option<usize>,
    pub range: Option<VectorDistanceRange>,
    pub options: BTreeMap<String, String>,
}

impl Hash for VectorSearchParams {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.limit.hash(state);
        self.options.hash(state);
        // The validated endpoints are finite. Equal signed zeros must hash alike.
        let bits = |value: f64| if value == 0.0 { 0 } else { value.to_bits() };
        self.range
            .and_then(|r| r.min_distance())
            .map(bits)
            .hash(state);
        self.range
            .and_then(|r| r.max_distance())
            .map(bits)
            .hash(state);
    }
}

impl fmt::Display for VectorSearchParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.limit {
            Some(k) => write!(f, "{k}")?,
            None => write!(f, "unbounded")?,
        }
        if let Some(range) = self.range {
            write!(f, ", distance_range={range:?}")?;
        }
        Ok(())
    }
}

impl VectorSearchParams {
    pub(super) fn parse(name: &str, fourth: &Expr, fifth: Option<&Expr>) -> Result<Self> {
        let mut options = fifth.map(parse_options).transpose()?.unwrap_or_default();
        let (limit, range) = if name == FUNCTION_NAME {
            let limit = extract_int_literal(name, fourth, "limit")?;
            if limit <= 0 {
                return Err(DataFusionError::Plan(
                    "vector_search: limit must be positive".into(),
                ));
            }
            (Some(limit as usize), take_range(&mut options)?)
        } else {
            let mut bounds = parse_options(fourth)?;
            let range = take_range(&mut bounds)?;
            if range.is_none() || !bounds.is_empty() {
                return Err(DataFusionError::Plan(
                    "vector_range_search: expected min_distance, max_distance or both in distance_bounds".into(),
                ));
            }
            if options.contains_key("min_distance") || options.contains_key("max_distance") {
                return Err(DataFusionError::Plan(
                    "vector_range_search: specify bounds only in distance_bounds".into(),
                ));
            }
            (None, range)
        };
        Ok(Self {
            limit,
            range,
            options,
        })
    }
}

fn take_range(options: &mut BTreeMap<String, String>) -> Result<Option<VectorDistanceRange>> {
    let mut take = |key| {
        options
            .remove(key)
            .map(|text| {
                text.parse::<f64>()
                    .map_err(|_| DataFusionError::Plan(format!("{key} must be numeric")))
            })
            .transpose()
    };
    let range = match (take("min_distance")?, take("max_distance")?) {
        (Some(min), Some(max)) => VectorDistanceRange::closed(min, max),
        (Some(min), None) => VectorDistanceRange::at_least(min),
        (None, Some(max)) => VectorDistanceRange::at_most(max),
        (None, None) => return Ok(None),
    };
    range
        .map(Some)
        .map_err(|err| DataFusionError::Plan(err.to_string()))
}

// Table function arguments are constant-folded by DataFusion before planning.
fn parse_options(expr: &Expr) -> Result<BTreeMap<String, String>> {
    let invalid = || {
        DataFusionError::Plan(
            "vector search options must be a constant map or a 'key=value;...' string".into(),
        )
    };
    let mut options = BTreeMap::new();
    let mut insert = |key: &str, value: &str| {
        let key = key.trim();
        let value = value.trim();
        if key.is_empty()
            || value.is_empty()
            || options.insert(key.to_owned(), value.to_owned()).is_some()
        {
            return Err(DataFusionError::Plan(format!(
                "Empty or duplicate vector search option '{key}'"
            )));
        }
        Ok(())
    };
    let Expr::Literal(scalar, _) = expr else {
        return Err(invalid());
    };
    if let Some(text) = scalar.try_as_str().flatten() {
        for pair in text.split(';') {
            let (key, value) = pair.split_once('=').ok_or_else(invalid)?;
            insert(key, value)?;
        }
    } else if let ScalarValue::Map(map) = scalar {
        if map.is_null(0) {
            return Err(invalid());
        }
        let entries = map.value(0);
        let keys = entries.column(0);
        let values = entries.column(1);
        for i in 0..entries.len() {
            let key = ScalarValue::try_from_array(keys, i)?;
            let key = key.try_as_str().flatten().ok_or_else(invalid)?.trim();
            let value = ScalarValue::try_from_array(values, i)?;
            // Preserve the numeric bound when widening REAL to DOUBLE. Formatting a
            // REAL first may round the endpoint across a stored f32 distance.
            let value = match (key, &value) {
                (
                    "min_distance" | "max_distance",
                    ScalarValue::Float16(_) | ScalarValue::Float32(_),
                ) => value.cast_to(&DataType::Float64)?,
                _ => value,
            };
            let text = value.cast_to(&DataType::Utf8)?;
            insert(key, text.try_as_str().flatten().ok_or_else(invalid)?)?;
        }
    } else {
        return Err(invalid());
    }
    Ok(options)
}
