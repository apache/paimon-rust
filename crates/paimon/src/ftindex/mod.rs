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

//! Full-text index reader backed by the shared `paimon-ftindex-core` engine
//! (the same native core the Java/Python bindings use), reading the v1
//! archive format.

pub mod reader;

// Re-export the core I/O types that appear in this module's public API so that
// consumers can implement `SeekRead` (e.g. a remote range-reader) or name the
// in-memory reader while depending only on `paimon`, without pulling in
// `paimon-ftindex-core` directly.
use crate::spec::Datum;
use crate::{Error, Result};
use std::collections::HashMap;

pub use paimon_ftindex_core::io::{ReadRequest, SeekRead, SliceReader};
pub use paimon_ftindex_core::{FullTextMatcher, TokenizerConfig};
pub use reader::{BytesReader, FullTextArchiveReader, FullTextHits};

pub(crate) fn native_full_text_options(
    options: &HashMap<String, String>,
) -> HashMap<String, String> {
    options
        .iter()
        .filter_map(|(key, value)| {
            key.strip_prefix("full-text.")
                .map(|native_key| (native_key.to_string(), value.clone()))
        })
        .collect()
}

/// Resolve the tokenizer from a JSON object of native full-text options.
pub fn tokenizer_config(options: &str) -> Result<TokenizerConfig> {
    let options = serde_json::from_str(options).map_err(|error| Error::ConfigInvalid {
        message: format!("Invalid full-text options: {error}"),
    })?;
    TokenizerConfig::from_options(&options).map_err(|error| Error::ConfigInvalid {
        message: format!("Invalid full-text tokenizer: {error}"),
    })
}

pub(crate) fn term_match_literals(literals: &[Datum]) -> Result<(&str, &str)> {
    match literals {
        [Datum::String(query), Datum::String(options)] => Ok((query, options)),
        _ => Err(Error::ConfigInvalid {
            message: "MATCH predicates require a query and full-text options".into(),
        }),
    }
}

pub(crate) fn term_match_query(
    op: crate::spec::PredicateOperator,
    literals: &[Datum],
) -> Result<String> {
    let (query, _) = term_match_literals(literals)?;
    let operator = if op == crate::spec::PredicateOperator::MatchAll {
        "And"
    } else {
        "Or"
    };
    Ok(serde_json::json!({"match": {"query": query, "operator": operator}}).to_string())
}

pub(crate) fn build_options_json(bytes: &[u8]) -> Option<String> {
    let options =
        serde_json::from_slice::<std::collections::BTreeMap<String, String>>(bytes).ok()?;
    Some(serde_json::json!(options).to_string())
}

pub(crate) fn predicate_matcher(literals: &[Datum]) -> Result<FullTextMatcher> {
    let (query, options) = term_match_literals(literals)?;
    FullTextMatcher::new(&tokenizer_config(options)?, query).map_err(|error| Error::ConfigInvalid {
        message: format!("Invalid full-text matcher: {error}"),
    })
}
