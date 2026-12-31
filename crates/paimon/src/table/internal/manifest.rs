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

//! Physical columns for files returned by scans and commits.

use super::Table;
use std::collections::HashMap;
use std::sync::Arc;

/// Physical columns shared by files of the same schema version. Keep the raw
/// manifest column lists untouched, including omitted and empty projections.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FileColumns {
    pub keys: Vec<crate::spec::DataField>,
    pub values: Option<Vec<String>>,
    pub(super) fields: HashMap<String, crate::spec::DataField>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) shredded_maps: Vec<i32>,
}

impl FileColumns {
    /// A scan or manifest read resolves each schema version once.
    pub async fn resolve(
        table: &Table,
        schema_id: i64,
        schemas: &mut HashMap<i64, Option<Arc<Self>>>,
    ) -> crate::Result<Option<Arc<Self>>> {
        if let Some(columns) = schemas.get(&schema_id) {
            return Ok(columns.clone());
        }
        let columns = if table.schema().id() == schema_id {
            Some(Arc::new(Self::from_schema(table.schema())?))
        } else if let Some(schema) = table.schema_manager().schema_if_exists(schema_id).await? {
            Some(Arc::new(Self::from_schema(&schema)?))
        } else {
            Self::keys_only(table.schema())
        };
        schemas.insert(schema_id, columns.clone());
        Ok(columns)
    }

    // Primary-key types are stable across schema versions. Never infer historical
    // value columns from the scan schema when the file schema is unavailable.
    pub fn keys_only(schema: &crate::spec::TableSchema) -> Option<Arc<Self>> {
        let keys = schema.data_file_fields(Some(&schema.trimmed_primary_keys()));
        (!keys.is_empty()).then(|| {
            Arc::new(Self {
                keys,
                values: None,
                fields: HashMap::new(),
                shredded_maps: Vec::new(),
            })
        })
    }

    pub(super) fn from_schema(schema: &crate::spec::TableSchema) -> crate::Result<Self> {
        let mut fields = schema
            .fields()
            .iter()
            .map(|f| (f.name().to_owned(), f.clone()))
            .collect::<HashMap<_, _>>();
        let keys = schema.data_file_fields(Some(&schema.trimmed_primary_keys()));
        let mut values = schema.data_file_fields(None);
        if !schema.primary_keys().is_empty()
            && schema.core_options().merge_engine()? == crate::spec::MergeEngine::SparseUpdate
        {
            let metadata = super::super::sparse_update::storage_field();
            fields.insert(metadata.name().to_owned(), metadata.clone());
            values.push(metadata);
        }
        let shredded_maps = crate::arrow::shredding::map::detect_map_shredding_fields(
            schema.fields(),
            schema.options(),
        )?
        .iter()
        .map(|config| schema.fields()[config.field_index].id())
        .collect();
        Ok(Self {
            shredded_maps,
            fields,
            keys,
            values: Some(
                values
                    .into_iter()
                    .map(|field| field.name().to_owned())
                    .collect(),
            ),
        })
    }

    pub fn project(&self, names: Option<&[String]>) -> Vec<&crate::spec::DataField> {
        names
            .or(self.values.as_deref())
            .unwrap_or_default()
            .iter()
            .filter_map(|name| self.fields.get(name))
            .collect()
    }
}
