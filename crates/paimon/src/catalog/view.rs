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

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::spec::DataField;

use super::Identifier;

/// Ordered changes to a persistent view, matching Java ViewChange.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "camelCase")]
pub enum ViewChange {
    SetOption { key: String, value: String },
    RemoveOption { key: String },
    UpdateComment { comment: Option<String> },
    AddDialect { dialect: String, query: String },
    UpdateDialect { dialect: String, query: String },
    DropDialect { dialect: String },
}

/// A persistent catalog view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct View {
    identifier: Identifier,
    schema: ViewSchema,
}

impl View {
    /// Create a catalog view from its identifier and stored schema.
    pub fn new(identifier: Identifier, schema: ViewSchema) -> Self {
        Self { identifier, schema }
    }

    /// View identifier.
    pub fn identifier(&self) -> &Identifier {
        &self.identifier
    }

    /// Unqualified view name.
    pub fn name(&self) -> &str {
        self.identifier.object()
    }

    /// Database-qualified view name.
    pub fn full_name(&self) -> String {
        self.identifier.full_name()
    }

    /// Stored schema and SQL representations.
    pub fn schema(&self) -> &ViewSchema {
        &self.schema
    }

    /// SQL representation for a dialect, falling back to the default query.
    pub fn query_for(&self, dialect: &str) -> &str {
        self.schema.query_for(dialect)
    }
}

/// Schema and SQL representations stored for a catalog view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ViewSchema {
    fields: Vec<DataField>,
    query: String,
    #[serde(default)]
    dialects: HashMap<String, String>,
    comment: Option<String>,
    #[serde(default)]
    options: HashMap<String, String>,
}

impl ViewSchema {
    /// Apply an ordered batch to an owned schema. A failed batch returns no partial schema.
    pub fn with_changes(
        mut self,
        identifier: &Identifier,
        changes: Vec<ViewChange>,
    ) -> crate::Result<Self> {
        let missing_dialect = |dialect: String| crate::Error::DialectNotExist {
            full_name: identifier.full_name(),
            dialect,
        };
        for change in changes {
            match change {
                ViewChange::SetOption { key, value } => {
                    self.options.insert(key, value);
                }
                ViewChange::RemoveOption { key } => {
                    self.options.remove(&key);
                }
                ViewChange::UpdateComment { comment } => self.comment = comment,
                ViewChange::AddDialect { dialect, query } => {
                    if self.dialects.contains_key(&dialect) {
                        return Err(crate::Error::DialectAlreadyExist {
                            full_name: identifier.full_name(),
                            dialect,
                        });
                    }
                    self.dialects.insert(dialect, query);
                }
                ViewChange::UpdateDialect { dialect, query } => {
                    *self
                        .dialects
                        .get_mut(&dialect)
                        .ok_or_else(|| missing_dialect(dialect))? = query;
                }
                ViewChange::DropDialect { dialect } => {
                    self.dialects
                        .remove(&dialect)
                        .ok_or_else(|| missing_dialect(dialect))?;
                }
            }
        }
        Ok(self)
    }

    /// Create a persistent view schema.
    pub fn new(
        fields: Vec<DataField>,
        query: String,
        dialects: HashMap<String, String>,
        comment: Option<String>,
        options: HashMap<String, String>,
    ) -> Self {
        Self {
            fields,
            query,
            dialects,
            comment,
            options,
        }
    }

    /// Declared output fields of the view.
    pub fn fields(&self) -> &[DataField] {
        &self.fields
    }

    /// Default SQL representation of the view.
    pub fn query(&self) -> &str {
        &self.query
    }

    /// SQL representation for a dialect, falling back to the default query.
    pub fn query_for(&self, dialect: &str) -> &str {
        self.dialects
            .get(dialect)
            .map(String::as_str)
            .unwrap_or(&self.query)
    }

    /// Optional view comment.
    pub fn comment(&self) -> Option<&str> {
        self.comment.as_deref()
    }

    /// View options.
    pub fn options(&self) -> &HashMap<String, String> {
        &self.options
    }
}
