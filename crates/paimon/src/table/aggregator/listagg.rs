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

//! `listagg`: concatenate non-NULL string values for a key, separated by a
//! per-field delimiter (`fields.<col>.list-agg-delimiter`, defaulting to
//! `","`).
//!
//! Reference: Java `FieldListaggAgg` under
//! `org.apache.paimon.mergetree.compact.aggregate`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StringArray};

use super::FieldAggregator;
use crate::spec::{DataType, VarCharType};

const FIELDS_PREFIX: &str = "fields.";
const LIST_AGG_DELIMITER_SUFFIX: &str = ".list-agg-delimiter";
const DEFAULT_DELIMITER: &str = ",";

fn list_agg_delimiter<'a>(field_name: &str, options: &'a HashMap<String, String>) -> &'a str {
    options
        .get(&format!(
            "{FIELDS_PREFIX}{field_name}{LIST_AGG_DELIMITER_SUFFIX}"
        ))
        .map(String::as_str)
        .unwrap_or(DEFAULT_DELIMITER)
}

fn java_is_blank(value: &str) -> bool {
    value.chars().all(|ch| {
        matches!(
            ch,
            '\u{0009}'..='\u{000d}'
                | '\u{001c}'..='\u{0020}'
                | '\u{1680}'
                | '\u{2000}'..='\u{2006}'
                | '\u{2008}'..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{205f}'
                | '\u{3000}'
        )
    })
}

#[derive(Debug)]
pub(crate) struct ListaggAgg {
    field_name: String,
    delimiter: String,
    distinct: bool,
    /// The delimiter when distinct uses a one-char delimiter, which lets
    /// `tokens` be kept between inputs instead of re-split from `acc`.
    token_separator: Option<char>,
    acc: Option<String>,
    /// Tokens of `acc`, built on the first distinct merge into it.
    tokens: Option<HashSet<String>>,
}

fn merge_listagg(accumulator: &str, incoming: &str, delimiter: &str, distinct: bool) -> String {
    if java_is_blank(accumulator) {
        return incoming.to_string();
    }
    if !distinct {
        return format!("{accumulator}{delimiter}{incoming}");
    }
    let separator = if delimiter.is_empty() { " " } else { delimiter };
    let mut existing: HashSet<&str> = accumulator.split(separator).collect();
    let mut result = accumulator.to_string();
    for token in incoming.split(separator) {
        if java_is_blank(token) || !existing.insert(token) {
            continue;
        }
        result.push_str(delimiter);
        result.push_str(token);
    }
    result
}

impl ListaggAgg {
    pub(crate) fn new(
        field_name: &str,
        data_type: &DataType,
        table_options: &HashMap<String, String>,
    ) -> crate::Result<Self> {
        // Java `FieldListaggAggFactory` only accepts unbounded VARCHAR (STRING);
        // CHAR and bounded VARCHAR(n) are rejected so we never persist metadata
        // that Java would refuse to read.
        match data_type {
            DataType::VarChar(v) if v.length() == VarCharType::MAX_LENGTH => {}
            other => {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Aggregate function 'listagg' for field '{field_name}' requires an \
                         unbounded VARCHAR (STRING) column, but was {other:?}"
                    ),
                })
            }
        }
        let delimiter = list_agg_delimiter(field_name, table_options).to_string();
        let distinct = table_options
            .get(&format!("fields.{field_name}.distinct"))
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        let mut chars = delimiter.chars();
        let token_separator = match (distinct, chars.next(), chars.next()) {
            (true, Some(separator), None) => Some(separator),
            _ => None,
        };
        Ok(Self {
            field_name: field_name.to_string(),
            delimiter,
            distinct,
            token_separator,
            acc: None,
            tokens: None,
        })
    }

    fn input_value<'a>(
        &self,
        array: &'a dyn Array,
        row_idx: usize,
    ) -> crate::Result<Option<&'a str>> {
        if array.is_null(row_idx) {
            return Ok(None);
        }
        let arr = array
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: format!(
                    "listagg column '{}' received non-Utf8 Arrow array {:?}",
                    self.field_name,
                    array.data_type()
                ),
                source: None,
            })?;
        Ok(Some(arr.value(row_idx)))
    }
}

impl FieldAggregator for ListaggAgg {
    fn name(&self) -> &'static str {
        "listagg"
    }

    fn reset(&mut self) {
        self.acc = None;
        self.tokens = None;
    }

    /// `merge_listagg(acc, v)`, appending to `acc` in place so a key with many
    /// inputs does not copy the whole accumulator for each one.
    fn agg(&mut self, array: &dyn Array, row_idx: usize) -> crate::Result<()> {
        let Some(v) = self.input_value(array, row_idx)? else {
            return Ok(());
        };
        if java_is_blank(v) {
            return Ok(());
        }
        let Some(acc) = self.acc.as_mut() else {
            self.acc = Some(v.to_string());
            return Ok(());
        };
        if java_is_blank(acc) {
            acc.clear();
            acc.push_str(v);
            self.tokens = None;
        } else if !self.distinct {
            acc.push_str(&self.delimiter);
            acc.push_str(v);
        } else if let Some(separator) = self.token_separator {
            // A one-char separator cannot match across the joint, so the
            // tokens of `acc + separator + token` are those of `acc` plus
            // `token`.
            let tokens = self
                .tokens
                .get_or_insert_with(|| acc.split(separator).map(str::to_string).collect());
            for token in v.split(separator) {
                if java_is_blank(token) || tokens.contains(token) {
                    continue;
                }
                tokens.insert(token.to_string());
                acc.push(separator);
                acc.push_str(token);
            }
        } else {
            *acc = merge_listagg(acc, v, &self.delimiter, true);
        }
        Ok(())
    }

    fn replace_with_delete(&mut self, array: &dyn Array, row_idx: usize) -> crate::Result<()> {
        // AggregateMergeFunction.initRow copies the DELETE field verbatim.
        self.acc = self.input_value(array, row_idx)?.map(str::to_string);
        self.tokens = None;
        Ok(())
    }

    fn agg_reversed(&mut self, array: &dyn Array, row_idx: usize) -> crate::Result<()> {
        self.tokens = None;
        let older = self.input_value(array, row_idx)?.map(str::to_string);
        self.acc = match (older, self.acc.take()) {
            (older, None) => older,
            (older, Some(current)) if java_is_blank(&current) => older,
            (None, Some(current)) => Some(current),
            (Some(older), Some(current)) if java_is_blank(&older) => Some(current),
            (Some(older), Some(current)) => Some(merge_listagg(
                &older,
                &current,
                &self.delimiter,
                self.distinct,
            )),
        };
        Ok(())
    }

    fn result(&self) -> crate::Result<ArrayRef> {
        Ok(Arc::new(StringArray::from(vec![self.acc.clone()])))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{CharType, IntType, VarCharType};

    fn collect(arr: ArrayRef) -> Option<String> {
        let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
        if a.is_null(0) {
            None
        } else {
            Some(a.value(0).to_string())
        }
    }

    // listagg only accepts unbounded VARCHAR (STRING), matching Java.
    fn varchar_type() -> DataType {
        DataType::VarChar(VarCharType::string_type())
    }

    #[test]
    fn test_listagg_default_delimiter_skips_null() {
        let mut agg = ListaggAgg::new("v", &varchar_type(), &HashMap::new()).unwrap();
        let arr = StringArray::from(vec![Some("a"), None, Some(" "), Some("b"), Some("c")]);
        for i in 0..arr.len() {
            agg.agg(&arr, i).unwrap();
        }
        assert_eq!(collect(agg.result().unwrap()), Some("a,b,c".to_string()));
    }

    #[test]
    fn test_listagg_custom_delimiter() {
        let opts = HashMap::from([("fields.v.list-agg-delimiter".to_string(), "|".to_string())]);
        let mut agg = ListaggAgg::new("v", &varchar_type(), &opts).unwrap();
        let arr = StringArray::from(vec![Some("x"), Some("y")]);
        for i in 0..arr.len() {
            agg.agg(&arr, i).unwrap();
        }
        assert_eq!(collect(agg.result().unwrap()), Some("x|y".to_string()));
    }

    #[test]
    fn test_listagg_all_null_returns_null() {
        let mut agg = ListaggAgg::new("v", &varchar_type(), &HashMap::new()).unwrap();
        let arr = StringArray::from(vec![None::<&str>, None]);
        for i in 0..arr.len() {
            agg.agg(&arr, i).unwrap();
        }
        assert_eq!(collect(agg.result().unwrap()), None);
    }

    #[test]
    fn delete_replacement_keeps_blank_until_a_non_blank_input() {
        let mut agg = ListaggAgg::new("v", &varchar_type(), &HashMap::new()).unwrap();
        let arr = StringArray::from(vec![Some(" "), None, Some("new"), Some("old")]);
        agg.replace_with_delete(&arr, 0).unwrap();
        agg.agg(&arr, 1).unwrap();
        assert_eq!(collect(agg.result().unwrap()), Some(" ".into()));
        agg.agg(&arr, 2).unwrap();
        assert_eq!(collect(agg.result().unwrap()), Some("new".into()));

        agg.replace_with_delete(&arr, 0).unwrap();
        agg.agg_reversed(&arr, 3).unwrap();
        assert_eq!(collect(agg.result().unwrap()), Some("old".into()));
    }

    #[test]
    fn test_listagg_single_value_does_not_prepend_delimiter() {
        let mut agg = ListaggAgg::new("v", &varchar_type(), &HashMap::new()).unwrap();
        let arr = StringArray::from(vec![Some("only")]);
        agg.agg(&arr, 0).unwrap();
        assert_eq!(collect(agg.result().unwrap()), Some("only".to_string()));
    }

    #[test]
    fn test_listagg_rejects_non_string_type() {
        let err =
            ListaggAgg::new("v", &DataType::Int(IntType::new()), &HashMap::new()).unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { message } if message.contains("listagg"))
        );
    }

    #[test]
    fn test_listagg_rejects_char() {
        // CHAR is bounded; Java requires unbounded VARCHAR (STRING).
        let err = ListaggAgg::new(
            "v",
            &DataType::Char(CharType::new(10).unwrap()),
            &HashMap::new(),
        )
        .unwrap_err();
        assert!(
            matches!(&err, crate::Error::ConfigInvalid { message } if message.contains("listagg")),
            "expected listagg ConfigInvalid for CHAR, got {err:?}"
        );
    }

    #[test]
    fn test_listagg_rejects_bounded_varchar() {
        // Bounded VARCHAR(n) (n < MAX_LENGTH) is rejected; only STRING is allowed.
        let err = ListaggAgg::new(
            "v",
            &DataType::VarChar(VarCharType::new(255).unwrap()),
            &HashMap::new(),
        )
        .unwrap_err();
        assert!(
            matches!(&err, crate::Error::ConfigInvalid { message } if message.contains("listagg")),
            "expected listagg ConfigInvalid for bounded VARCHAR, got {err:?}"
        );
    }

    #[test]
    fn test_listagg_accepts_unbounded_string() {
        assert!(ListaggAgg::new("v", &varchar_type(), &HashMap::new()).is_ok());
    }

    #[test]
    fn test_reset_clears_state() {
        let mut agg = ListaggAgg::new("v", &varchar_type(), &HashMap::new()).unwrap();
        let arr = StringArray::from(vec![Some("keep_me")]);
        agg.agg(&arr, 0).unwrap();
        agg.reset();
        assert_eq!(collect(agg.result().unwrap()), None);
    }

    #[test]
    fn test_listagg_reversed_prepends_non_blank_value() {
        let mut agg = ListaggAgg::new("v", &varchar_type(), &HashMap::new()).unwrap();
        let arr = StringArray::from(vec![Some("b"), Some("a"), Some(" ")]);
        agg.agg(&arr, 0).unwrap();
        agg.agg_reversed(&arr, 1).unwrap();
        agg.agg_reversed(&arr, 2).unwrap();
        assert_eq!(collect(agg.result().unwrap()), Some("a,b".to_string()));
    }

    #[test]
    fn test_listagg_distinct_splits_existing_and_incoming_tokens() {
        let opts = HashMap::from([
            ("fields.v.list-agg-delimiter".to_string(), "|".to_string()),
            ("fields.v.distinct".to_string(), "true".to_string()),
        ]);
        let mut agg = ListaggAgg::new("v", &varchar_type(), &opts).unwrap();
        let values = StringArray::from(vec!["a|b", "b|c|c", "a|d"]);
        agg.agg(&values, 0).unwrap();
        agg.agg(&values, 1).unwrap();
        assert_eq!(collect(agg.result().unwrap()), Some("a|b|c".into()));
        agg.agg_reversed(&values, 2).unwrap();
        // Java's default aggReversed calls agg(older, accumulator), so the
        // older input establishes the token order for distinct listagg.
        assert_eq!(collect(agg.result().unwrap()), Some("a|d|b|c".into()));
    }

    #[test]
    fn distinct_tokens_follow_reversed_and_delete_inputs() {
        let opts = HashMap::from([("fields.v.distinct".to_string(), "true".to_string())]);
        let mut agg = ListaggAgg::new("v", &varchar_type(), &opts).unwrap();
        let values = StringArray::from(vec!["a", "b", "c", "x"]);
        agg.agg(&values, 0).unwrap();
        agg.agg(&values, 1).unwrap();
        agg.agg_reversed(&values, 2).unwrap();
        agg.agg(&values, 2).unwrap();
        assert_eq!(collect(agg.result().unwrap()), Some("c,a,b".into()));

        agg.replace_with_delete(&values, 3).unwrap();
        agg.agg(&values, 0).unwrap();
        assert_eq!(collect(agg.result().unwrap()), Some("x,a".into()));
    }

    /// In-place `agg` gives what folding `merge_listagg` over the inputs gives,
    /// including delimiters that can match across a joint.
    #[test]
    fn agg_matches_merge_listagg_fold() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let pieces = ["a", "b", "ab", "ba", " ", "", ",", "|", "aa"];
        for delimiter in [",", "|", "", "ab", "aa", "é"] {
            for distinct in [false, true] {
                let opts = HashMap::from([
                    (
                        "fields.v.list-agg-delimiter".to_string(),
                        delimiter.to_string(),
                    ),
                    ("fields.v.distinct".to_string(), distinct.to_string()),
                ]);
                let mut agg = ListaggAgg::new("v", &varchar_type(), &opts).unwrap();
                for _ in 0..200 {
                    let values: Vec<Option<String>> = (0..(next() % 12))
                        .map(|_| {
                            if next() % 8 == 0 {
                                return None;
                            }
                            let parts = 1 + next() % 4;
                            let mut value = String::new();
                            for _ in 0..parts {
                                value.push_str(pieces[(next() % pieces.len() as u64) as usize]);
                                if next() % 2 == 0 {
                                    value.push_str(delimiter);
                                }
                            }
                            Some(value)
                        })
                        .collect();
                    let array = StringArray::from(values.clone());
                    let mut expected: Option<String> = None;
                    agg.reset();
                    for (i, value) in values.iter().enumerate() {
                        agg.agg(&array, i).unwrap();
                        let Some(value) = value.as_deref().filter(|v| !java_is_blank(v)) else {
                            continue;
                        };
                        expected = Some(match expected {
                            None => value.to_string(),
                            Some(acc) => merge_listagg(&acc, value, delimiter, distinct),
                        });
                    }
                    assert_eq!(
                        collect(agg.result().unwrap()),
                        expected,
                        "delimiter {delimiter:?}, distinct {distinct}, inputs {values:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_listagg_java_blank_semantics_preserve_non_breaking_space() {
        let mut agg = ListaggAgg::new("v", &varchar_type(), &HashMap::new()).unwrap();
        let arr = StringArray::from(vec![Some(" "), Some("\u{00a0}")]);
        for i in 0..arr.len() {
            agg.agg(&arr, i).unwrap();
        }
        assert_eq!(collect(agg.result().unwrap()), Some("\u{00a0}".to_string()));
    }
}
