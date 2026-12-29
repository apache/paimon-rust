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

//! Read Paimon tables registered in the Hive Metastore.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use hive_metastore::{
    model::{Database as HiveDatabase, Table as HiveTable},
    Client,
};

use super::{Catalog, Database, Identifier, DB_LOCATION_PROP, DB_SUFFIX};
use crate::io::cache::{create_local_cache, LocalCache};
use crate::io::FileIO;
use crate::spec::{Schema, SchemaChange};
use crate::table::{SchemaManager, Table};
use crate::{CatalogOptions, Error, Options, Result};

const DEFAULT_TABLE_BATCH_SIZE: usize = 300;

/// Hive Metastore catalog for reading Paimon tables. Catalog DDL is unsupported.
/// Returned tables retain the storage credentials' permissions.
pub struct HiveCatalog {
    client: Client,
    warehouse: String,
    options: Options,
    cache: Option<Arc<LocalCache>>,
}

fn hms_error(e: hive_metastore::Error) -> Error {
    Error::UnexpectedError {
        message: format!("Hive Metastore request failed: {e}"),
        source: Some(Box::new(e)),
    }
}

fn database_error(name: &str, e: hive_metastore::Error) -> Error {
    if e.is_not_found() {
        Error::DatabaseNotExist {
            database: name.into(),
        }
    } else {
        hms_error(e)
    }
}

fn read_only() -> Result<()> {
    Err(Error::Unsupported {
        message: "Hive catalog is read-only".into(),
    })
}

fn table_location(path: &str) -> &str {
    match path.trim_end_matches('/') {
        "" => "/",
        location => location,
    }
}

fn is_paimon(table: &HiveTable) -> bool {
    table.sd.input_format == "org.apache.paimon.hive.mapred.PaimonInputFormat"
        && table.sd.output_format == "org.apache.paimon.hive.mapred.PaimonOutputFormat"
}

impl HiveCatalog {
    /// Configure a warehouse and one or more comma-separated Thrift URIs.
    pub fn new(options: Options) -> Result<Self> {
        let required = |key: &str| {
            options
                .get(key)
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| Error::ConfigInvalid {
                    message: format!("Missing required option: {key}"),
                })
        };
        let warehouse = super::filesystem::resolve_warehouse(required(CatalogOptions::WAREHOUSE)?)?;
        let uris = required(CatalogOptions::URI)?.split(',').map(str::trim);
        let client = Client::builder()
            .uris(uris)
            .build()
            .map_err(|e| Error::ConfigInvalid {
                message: format!("Invalid Hive Metastore configuration: {e}"),
            })?;
        let cache = create_local_cache(&options)?;
        Ok(Self {
            client,
            warehouse,
            options,
            cache,
        })
    }

    fn location(&self, property: Option<String>, default: Option<String>) -> Option<String> {
        property
            .filter(|s| {
                !s.is_empty()
                    && self
                        .options
                        .get("location-in-properties")
                        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
            })
            .or(default.filter(|s| !s.is_empty()))
    }

    fn resolve_database(&self, name: &str, db: HiveDatabase) -> Database {
        let mut props: HashMap<_, _> = db.parameters.into_iter().collect();
        if let Some(location) =
            self.location(props.get("paimon_location").cloned(), db.location_uri)
        {
            props.insert(DB_LOCATION_PROP.into(), location);
        }
        if let Some(owner) = db.owner_name {
            props.insert("owner".into(), owner);
        }
        if let Some(description) = &db.description {
            props.insert("comment".into(), description.clone());
        }
        Database::new(name.into(), props, db.description)
    }

    pub(crate) fn table_file_io(&self, path: &str) -> Result<FileIO> {
        let mut builder = FileIO::from_path(path)?.with_props(self.options.to_map().iter());
        if let Some(cache) = &self.cache {
            builder = builder.with_local_cache(cache.clone());
        }
        builder.build()
    }

    async fn open_table(&self, id: &Identifier, mut hms: HiveTable) -> Result<Table> {
        let missing = || Error::TableNotExist {
            full_name: id.full_name(),
        };
        if !is_paimon(&hms) {
            return Err(missing());
        }
        let parsed = id.parsed_object_name()?;
        let path = self
            .location(hms.parameters.remove("paimon_location"), hms.sd.location)
            .unwrap_or_else(|| {
                format!(
                    "{}/{}{DB_SUFFIX}/{}",
                    self.warehouse.trim_end_matches('/'),
                    id.database(),
                    parsed.table()
                )
            });
        let path = table_location(&path);
        let io = self.table_file_io(path)?;
        let mut manager = SchemaManager::new(io.clone(), path.to_owned());
        if parsed.branch_or_default() != super::DEFAULT_MAIN_BRANCH {
            manager = manager.with_branch(parsed.branch_or_default());
        }
        let schema = manager.latest().await?.ok_or_else(missing)?;
        let options = schema.core_options();
        options.ensure_type_paimon_served(&id.full_name())?;
        if options.blob_view_resolve_enabled() && !options.blob_view_fields().is_empty() {
            return Err(Error::Unsupported {
                message: "Hive catalog cannot resolve BLOB views. Set blob-view.resolve.enabled=false to read references.".into(),
            });
        }
        let mut table = Table::from_resolved_schema(
            io,
            Identifier::new(id.database(), parsed.table()),
            path.to_owned(),
            schema.as_ref().clone(),
            parsed.branch_or_default(),
        )?;
        table.hive_external = hms.table_type == "EXTERNAL_TABLE";
        Ok(table)
    }
}

#[async_trait]
impl Catalog for HiveCatalog {
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        let mut names = self.client.get_all_databases().await.map_err(hms_error)?;
        names.sort_unstable();
        Ok(names)
    }

    async fn get_database(&self, name: &str) -> Result<Database> {
        Identifier::validate_database_name(name)?;
        let db = self
            .client
            .get_database(name)
            .await
            .map_err(|e| database_error(name, e))?;
        Ok(self.resolve_database(name, db))
    }

    async fn list_tables(&self, database: &str) -> Result<Vec<String>> {
        self.get_database(database).await?;
        let names = self
            .client
            .get_all_tables(database)
            .await
            .map_err(|e| database_error(database, e))?;
        let mut tables = Vec::new();
        for chunk in names.chunks(DEFAULT_TABLE_BATCH_SIZE) {
            let batch = self
                .client
                .get_table_objects_by_name(database, chunk)
                .await
                .map_err(|e| database_error(database, e))?;
            tables.extend(batch.into_iter().filter(is_paimon).map(|t| t.table_name));
        }
        tables.sort_unstable();
        Ok(tables)
    }

    async fn get_table(&self, id: &Identifier) -> Result<Table> {
        id.validate()?;
        let parsed = id.parsed_object_name()?;
        if parsed.system_table().is_some() {
            return Err(Error::TableNotExist {
                full_name: id.full_name(),
            });
        }
        let table = self
            .client
            .get_table(id.database(), parsed.table())
            .await
            .map_err(|e| {
                if e.is_not_found() {
                    Error::TableNotExist {
                        full_name: id.full_name(),
                    }
                } else {
                    hms_error(e)
                }
            })?;
        self.open_table(id, table).await
    }

    async fn list_branches(&self, identifier: &Identifier) -> Result<Vec<String>> {
        self.get_table(identifier)
            .await?
            .filesystem_branch_manager()?
            .list_all()
            .await
    }

    async fn create_database(&self, _: &str, _: bool, _: HashMap<String, String>) -> Result<()> {
        read_only()
    }

    async fn drop_database(&self, _: &str, _: bool, _: bool) -> Result<()> {
        read_only()
    }

    async fn create_table(&self, _: &Identifier, _: Schema, _: bool) -> Result<()> {
        read_only()
    }

    async fn drop_table(&self, _: &Identifier, _: bool) -> Result<()> {
        read_only()
    }

    async fn drop_partitions(&self, _: &Identifier, _: Vec<HashMap<String, String>>) -> Result<()> {
        read_only()
    }

    async fn rename_table(&self, _: &Identifier, _: &Identifier, _: bool) -> Result<()> {
        read_only()
    }

    async fn alter_table(&self, _: &Identifier, _: Vec<SchemaChange>, _: bool) -> Result<()> {
        read_only()
    }
}

#[cfg(all(test, feature = "storage-fs"))]
mod tests;
