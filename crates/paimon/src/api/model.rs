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

//! Model metadata shared by REST create, get and list.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use super::management::is_blank;
use crate::{Error, Result};

/// The create request and persisted model have the same wire representation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Model {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    pub definition: ModelDefinition,
}

/// Java's ModelDefinition uses an existing type field as the discriminator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ModelDefinition {
    Provider {
        provider: String,
        #[serde(rename = "providerModel")]
        provider_model: String,
        inputs: Vec<ModelField>,
        #[serde(skip_serializing_if = "Option::is_none")]
        outputs: Option<Vec<ModelField>>,
        #[serde(default, deserialize_with = "options_or_empty")]
        options: HashMap<String, String>,
    },
}

fn options_or_empty<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<HashMap<String, String>, D::Error> {
    Ok(Option::deserialize(d)?.unwrap_or_default())
}

/// The provider's data type and modality are opaque strings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelField {
    pub name: String,
    pub data_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modality: Option<String>,
}

impl Model {
    pub(super) fn validate(&self) -> Result<()> {
        let ModelDefinition::Provider {
            provider,
            provider_model,
            inputs,
            outputs,
            options,
        } = &self.definition;
        for (value, name) in [
            (&self.name, "name"),
            (provider, "provider"),
            (provider_model, "providerModel"),
        ] {
            non_blank(value, name)?;
        }
        if let Some(comment) = &self.comment {
            non_blank(comment, "comment")?;
        }
        if inputs.is_empty() {
            return Err(Error::ConfigInvalid {
                message: "inputs must be a non-empty list".into(),
            });
        }
        for fields in [inputs.as_slice(), outputs.as_deref().unwrap_or_default()] {
            let mut names = HashSet::new();
            for field in fields {
                non_blank(&field.name, "name")?;
                non_blank(&field.data_type, "dataType")?;
                if let Some(modality) = &field.modality {
                    non_blank(modality, "modality")?;
                }
                if !names.insert(&field.name) {
                    return Err(Error::ConfigInvalid {
                        message: format!("duplicate field '{}'", field.name),
                    });
                }
            }
        }
        for key in options.keys() {
            non_blank(key, "option name")?;
        }
        Ok(())
    }
}

fn non_blank(value: &str, name: &str) -> Result<()> {
    if is_blank(value) {
        return Err(Error::ConfigInvalid {
            message: format!("{name} must not be blank"),
        });
    }
    Ok(())
}
