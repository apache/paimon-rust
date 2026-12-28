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

//! Filesystem catalog implementation for Apache Paimon.
//!
//! Reference: [org.apache.paimon.catalog.FileSystemCatalog](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/catalog/FileSystemCatalog.java)

use std::collections::HashMap;
use std::path::{Component, Path};

use crate::api::{GetTagResponse, PagedList};
use crate::catalog::{Catalog, Database, Identifier, DB_LOCATION_PROP, DB_SUFFIX};
use crate::common::{CatalogOptions, Options};
use crate::error::{ConfigInvalidSnafu, Error, Result};
use crate::io::cache::{create_local_cache, LocalCache};
use crate::io::FileIO;
use crate::spec::{
    CoreOptions, Schema, SchemaChange, Snapshot, TableSchema, TableType,
    INDEX_FILE_IN_DATA_FILE_DIR_OPTION, PRIMARY_KEY_NULLABLE_OPTION, TABLE_TYPE_OPTION,
};
use crate::table::{BranchManager, ObjectTable, SchemaManager, Table};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::TimeZone;
use opendal::raw::get_basename;
use snafu::OptionExt;

/// Name of the schema directory under each table path.
const SCHEMA_DIR: &str = "schema";
/// Prefix for schema files (under the schema directory).
const SCHEMA_PREFIX: &str = "schema-";

fn make_path(parent: &str, child: &str) -> String {
    let parent = parent.strip_suffix('/').unwrap_or(parent);
    format!("{parent}/{child}")
}

fn is_local_file_warehouse(warehouse: &str) -> bool {
    // Check the raw URI: URL parsing turns file:relative into file:///relative.
    // Keep localhost for PyPaimon, but reject other authorities like Java FileIO.
    match warehouse.strip_prefix("file://") {
        Some(rest) => {
            rest.is_empty()
                || rest.starts_with('/')
                || crate::io::localhost_file_uri_path(warehouse).is_some()
        }
        None => warehouse.starts_with("file:/"),
    }
}

pub(super) fn resolve_warehouse(warehouse: &str) -> Result<String> {
    let path = Path::new(warehouse);
    if path.is_absolute() {
        return Ok(warehouse.to_owned());
    }

    // Java Path(String) treats a colon before the first slash as a scheme
    // delimiter. Check the original spelling too, since URL parsing strips
    // leading spaces and embedded tabs.
    if let Some((scheme, _)) = warehouse
        .split_once(':')
        .filter(|(prefix, _)| !prefix.contains('/'))
    {
        if !url::Url::parse(warehouse).is_ok_and(|url| url.scheme().eq_ignore_ascii_case(scheme))
            || (scheme.eq_ignore_ascii_case("file") && !is_local_file_warehouse(warehouse))
        {
            return Err(Error::ConfigInvalid {
                message: format!("Invalid warehouse URI: {warehouse}"),
            });
        }
        return Ok(warehouse.to_owned());
    }

    // Java CatalogFactory rejects an empty normalized path (e.g. a/..).
    // Keep leading parents separate until we resolve against the working directory.
    let mut parents = 0;
    let mut parts = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if parts.pop().is_none() {
                    parents += 1;
                }
            }
            _ => parts.push(component),
        }
    }
    if parents == 0 && parts.is_empty() {
        return Err(Error::ConfigInvalid {
            message: "Warehouse path is empty after normalization".into(),
        });
    }

    let mut root = std::env::current_dir().map_err(|err| Error::ConfigInvalid {
        message: format!("Cannot resolve warehouse {warehouse}: {err}"),
    })?;
    for _ in 0..parents {
        root.pop();
    }
    root.extend(parts);
    root.into_os_string()
        .into_string()
        .map_err(|_| Error::ConfigInvalid {
            message: "Absolute warehouse path is not valid UTF-8".into(),
        })
}

/// Filesystem catalog implementation.
///
/// This catalog stores metadata on a filesystem with the following structure:
/// ```text
/// warehouse/
///   ├── database1.db/
///   │   ├── table1/
///   │   │   └── schema/
///   │   │       ├── schema-0
///   │   │       ├── schema-1
///   │   │       └── ...
///   │   └── table2/
///   │       └── schema/
///   │           ├── schema-0
///   │           └── ...
///   └── database2.db/
///       └── ...
/// ```
///
/// Reference: [org.apache.paimon.catalog.FileSystemCatalog](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/catalog/FileSystemCatalog.java)
#[derive(Clone, Debug)]
pub struct FileSystemCatalog {
    file_io: FileIO,
    warehouse: String,
    options: Options,
    local_cache: Option<std::sync::Arc<LocalCache>>,
}

impl FileSystemCatalog {
    /// Create a new filesystem catalog from configuration options.
    ///
    /// # Arguments
    /// * `options` - Configuration options containing warehouse path and storage configs (S3, OSS, etc.)
    ///
    /// # Required Options
    /// * `warehouse` - The root warehouse path (e.g., `./warehouse`, `s3://bucket/warehouse`).
    ///   Relative local paths are resolved when the catalog is created and must not
    ///   normalize to an empty path. File URIs must be absolute and may use `localhost`.
    ///
    /// # Example
    /// ```ignore
    /// use paimon::{FileSystemCatalog, Options, CatalogOptions};
    ///
    /// // Local filesystem
    /// let mut options = Options::new();
    /// options.set(CatalogOptions::WAREHOUSE, "/tmp/warehouse");
    /// let catalog = FileSystemCatalog::new(options)?;
    ///
    /// // S3 with credentials
    /// let mut options = Options::new();
    /// options.set(CatalogOptions::WAREHOUSE, "s3://bucket/warehouse");
    /// options.set("s3.access-key-id", "...");
    /// options.set("s3.secret-access-key", "...");
    /// let catalog = FileSystemCatalog::new(options)?;
    /// ```
    pub fn new(options: Options) -> crate::Result<Self> {
        let warehouse = options
            .get(CatalogOptions::WAREHOUSE)
            .context(ConfigInvalidSnafu {
                message: format!("Missing required option: {}", CatalogOptions::WAREHOUSE),
            })?;
        let warehouse = resolve_warehouse(warehouse)?;

        let local_cache = create_local_cache(&options)?;
        let mut file_io_builder =
            FileIO::from_path(&warehouse)?.with_props(options.to_map().iter());
        if let Some(local_cache) = &local_cache {
            file_io_builder = file_io_builder.with_local_cache(local_cache.clone());
        }
        let file_io = file_io_builder.build()?;

        Ok(Self {
            file_io,
            warehouse,
            options,
            local_cache,
        })
    }

    /// Get the warehouse path.
    pub fn warehouse(&self) -> &str {
        &self.warehouse
    }

    /// Get the FileIO instance.
    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    fn build_file_io(&self, path: &str) -> Result<FileIO> {
        let mut builder = FileIO::from_path(path)?
            .with_props(self.options.to_map().iter())
            .with_cache_context(self.file_io.cache_context());
        if let Some(local_cache) = &self.local_cache {
            builder = builder.with_local_cache(local_cache.clone());
        }
        builder.build()
    }

    /// Get the path for a database (warehouse / `name` + [DB_SUFFIX]).
    fn database_path(&self, database_name: &str) -> String {
        make_path(
            &self.warehouse,
            format!("{database_name}{DB_SUFFIX}").as_str(),
        )
    }

    /// Get the path for a table (warehouse / `database.db` / table).
    fn table_path(&self, identifier: &Identifier) -> String {
        make_path(
            &self.database_path(identifier.database()),
            identifier.object(),
        )
    }

    /// Path to the schema directory under a table path.
    fn schema_dir_path(&self, table_path: &str) -> String {
        make_path(table_path, SCHEMA_DIR)
    }

    /// Get the schema file path for a given version (table_path/schema/schema-{version}).
    fn schema_file_path(&self, table_path: &str, schema_id: i64) -> String {
        make_path(
            make_path(table_path, SCHEMA_DIR).as_str(),
            format!("{SCHEMA_PREFIX}{schema_id}").as_str(),
        )
    }

    /// List directories in the given path.
    async fn list_directories(&self, path: &str) -> Result<Vec<String>> {
        let statuses = self.file_io.list_status(path).await?;
        let mut dirs = Vec::new();
        for status in statuses {
            if status.is_dir {
                if let Some(p) = get_basename(status.path.as_str())
                    // opendal get_basename will contain "/" for directory,
                    // we need to strip suffix to get the real base name
                    .strip_suffix("/")
                {
                    dirs.push(p.to_string());
                }
            }
        }
        Ok(dirs)
    }

    /// Fetch the stored path and schema of an existing table, bypassing the
    /// engine-type guard in [`Self::build_table`]: routing and catalog servers
    /// need the declared type before deciding anything.
    pub async fn fetch_table_schema(
        &self,
        identifier: &Identifier,
    ) -> Result<(String, TableSchema)> {
        identifier.validate()?;

        let (table_path, manager) = self.schema_manager(identifier)?;
        let schema = manager
            .latest()
            .await?
            .ok_or_else(|| Error::TableNotExist {
                full_name: identifier.full_name(),
            })?;
        Ok((table_path, schema.as_ref().clone()))
    }

    fn schema_manager(&self, identifier: &Identifier) -> Result<(String, SchemaManager)> {
        let parsed = identifier.parsed_object_name()?;
        // Only a branch selector redirects to the base table. Keep literal
        // paths for legacy physical tables named e.g. "events$history".
        let path = match (parsed.branch(), parsed.system_table()) {
            (None, _) => self.table_path(identifier),
            (Some(_), None) => {
                let base = Identifier::new(identifier.database(), parsed.table());
                base.validate()?;
                self.table_path(&base)
            }
            (Some(_), Some(_)) => {
                return Err(Error::TableNotExist {
                    full_name: identifier.full_name(),
                });
            }
        };
        let mut manager = SchemaManager::new(self.file_io.clone(), path.clone());
        if parsed.branch_or_default() != crate::catalog::DEFAULT_MAIN_BRANCH {
            manager = manager.with_branch(parsed.branch_or_default());
        }
        Ok((path, manager))
    }

    fn build_table(
        &self,
        identifier: &Identifier,
        table_path: String,
        schema: TableSchema,
    ) -> Result<Table> {
        let options = schema.core_options();
        let declared = options.table_type()?;
        let parsed = identifier.parsed_object_name()?;
        if options.is_object_table() {
            return self.table_from_resolved_schema(
                identifier.clone(),
                table_path,
                schema,
                parsed.branch_or_default(),
            );
        }
        if declared.requires_table_engine() {
            return Err(Error::Unsupported {
                message: format!(
                    "table '{}' is declared '{declared}' and cannot be read as a Paimon \
                     table; only plain reads through a registered table engine are supported",
                    identifier.full_name()
                ),
            });
        }

        if let Some(branch) = parsed.branch() {
            return self.table_from_resolved_schema(
                Identifier::new(identifier.database(), parsed.table()),
                table_path,
                schema,
                branch,
            );
        }
        Ok(Table::new(
            self.file_io.clone(),
            identifier.clone(),
            table_path,
            schema,
            None,
        )
        .with_filesystem_catalog(self))
    }

    /// Restore a resolved view without reloading the latest schema. Keep this
    /// catalog's FileIO and allow BLOB views to look up their upstream tables.
    pub fn table_from_resolved_schema(
        &self,
        identifier: Identifier,
        location: String,
        schema: TableSchema,
        branch: impl Into<String>,
    ) -> Result<Table> {
        let options = schema.core_options();
        let file_io = if options.is_object_table() {
            let object_path = options
                .path()
                .filter(|path| !path.trim().is_empty())
                .unwrap_or(&location);
            self.build_file_io(object_path)?
        } else {
            self.file_io.clone()
        };
        Ok(
            Table::from_resolved_schema(file_io, identifier, location, schema, branch)?
                .with_filesystem_catalog(self),
        )
    }

    async fn table_for_branch_change(&self, identifier: &Identifier) -> Result<Table> {
        let table = self.get_table(identifier).await?;
        table
            .schema()
            .core_options()
            .ensure_type_paimon_served(&identifier.full_name())?;
        if table.is_format_table() {
            return Err(Error::Unsupported {
                message: "Format tables do not support branches.".into(),
            });
        }
        Ok(table)
    }

    // Catalog create/drop operations target main. The table API can also
    // use a selected branch as the source of a new sibling branch.
    async fn main_table_for_branch_change(&self, identifier: &Identifier) -> Result<Table> {
        let table = self.table_for_branch_change(identifier).await?;
        if !table.is_main_branch() {
            return Err(Error::Unsupported {
                message: format!(
                    "Creating or dropping a branch requires the main table, got '{}'",
                    identifier.full_name()
                ),
            });
        }
        Ok(table)
    }

    /// Publish a complete schema only if another writer hasn't claimed its id.
    async fn save_table_schema(&self, table_path: &str, schema: &TableSchema) -> Result<bool> {
        self.file_io
            .mkdirs_for_write(&self.schema_dir_path(table_path))
            .await?;
        self.publish_schema(&self.schema_file_path(table_path, schema.id()), schema)
            .await
    }

    async fn publish_schema(&self, path: &str, schema: &TableSchema) -> Result<bool> {
        let content = serde_json::to_vec(schema).map_err(|e| Error::DataInvalid {
            message: format!("Failed to serialize schema: {e}"),
            source: Some(Box::new(e)),
        })?;
        self.file_io
            .write_atomic_if_not_exists(path, Bytes::from(content))
            .await
    }

    /// Check if a database exists.
    async fn database_exists(&self, name: &str) -> Result<bool> {
        self.file_io.exists_dir(&self.database_path(name)).await
    }

    /// Check if a table exists.
    async fn table_exists(&self, identifier: &Identifier) -> Result<bool> {
        let table_path = self.table_path(identifier);
        let schema_manager = SchemaManager::new(self.file_io.clone(), table_path);

        if self.file_io.exists(&schema_manager.schema_path(0)).await? {
            return Ok(true);
        }

        Ok(!schema_manager.list_all_ids().await?.is_empty())
    }
}

#[async_trait]
impl Catalog for FileSystemCatalog {
    /// Opts in so that a failed downcast means "wrong catalog", not "never opted in".
    /// Do not delete: it is what makes the REST-only capability checks test what they claim.
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        let dirs = self.list_directories(&self.warehouse).await?;
        let mut databases: Vec<_> = dirs
            .into_iter()
            .filter_map(|name| name.strip_suffix(DB_SUFFIX).map(|s| s.to_string()))
            .collect();
        databases.sort_unstable();
        Ok(databases)
    }

    async fn create_database(
        &self,
        name: &str,
        ignore_if_exists: bool,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        Identifier::validate_database_name(name)?;

        if self.database_exists(name).await? {
            return if ignore_if_exists {
                Ok(())
            } else {
                Err(Error::DatabaseAlreadyExist {
                    database: name.to_string(),
                })
            };
        }

        if properties.contains_key(DB_LOCATION_PROP) {
            return Err(Error::ConfigInvalid {
                message: "Cannot specify location for a database when using fileSystem catalog."
                    .to_string(),
            });
        }

        self.file_io.mkdirs(&self.database_path(name)).await
    }

    async fn get_database(&self, name: &str) -> Result<Database> {
        Identifier::validate_database_name(name)?;

        if !self.database_exists(name).await? {
            return Err(Error::DatabaseNotExist {
                database: name.to_string(),
            });
        }

        Ok(Database::new(name.to_string(), HashMap::new(), None))
    }

    async fn drop_database(
        &self,
        name: &str,
        ignore_if_not_exists: bool,
        cascade: bool,
    ) -> Result<()> {
        Identifier::validate_database_name(name)?;

        let path = self.database_path(name);

        let database_exists = self.database_exists(name).await?;
        if !ignore_if_not_exists && !database_exists {
            return Err(Error::DatabaseNotExist {
                database: name.to_string(),
            });
        }

        if !database_exists {
            return Ok(());
        }

        if !cascade && !self.list_tables(name).await?.is_empty() {
            return Err(Error::DatabaseNotEmpty {
                database: name.to_string(),
            });
        }

        self.file_io.delete_dir(&path).await?;
        Ok(())
    }

    async fn get_table(&self, identifier: &Identifier) -> Result<Table> {
        let (table_path, schema) = self.fetch_table_schema(identifier).await?;
        self.build_table(identifier, table_path, schema)
    }

    async fn load_table(&self, identifier: &Identifier) -> Result<crate::catalog::LoadedTable> {
        let (table_path, schema) = self.fetch_table_schema(identifier).await?;
        let options = CoreOptions::new(schema.options());
        let declared = options.table_type()?;
        if declared.requires_table_engine() && declared != crate::spec::TableType::ObjectTable {
            return crate::catalog::LoadedTable::external_with_fields(
                declared,
                schema.fields().to_vec(),
                &options,
                &identifier.full_name(),
            );
        }
        self.build_table(identifier, table_path, schema)
            .map(Table::into_loaded_table)
    }

    async fn list_tables(&self, database_name: &str) -> Result<Vec<String>> {
        Identifier::validate_database_name(database_name)?;

        let path = self.database_path(database_name);

        if !self.database_exists(database_name).await? {
            return Err(Error::DatabaseNotExist {
                database: database_name.to_string(),
            });
        }

        let mut tables = Vec::new();
        for table_name in self.list_directories(&path).await? {
            let identifier = Identifier::new(database_name, &table_name);
            if self.table_exists(&identifier).await? {
                tables.push(table_name);
            }
        }
        tables.sort_unstable();
        Ok(tables)
    }

    async fn create_table(
        &self,
        identifier: &Identifier,
        creation: Schema,
        ignore_if_exists: bool,
    ) -> Result<()> {
        identifier.validate()?;
        identifier.validate_new_table_name()?;
        if !self.database_exists(identifier.database()).await? {
            return Err(Error::DatabaseNotExist {
                database: identifier.database().to_string(),
            });
        }

        let table_path = self.table_path(identifier);
        if !self.table_exists(identifier).await? {
            creation.validate_fields_for_create()?;
            let creation = creation.into_validated()?;
            let creation =
                if CoreOptions::new(creation.options()).table_type()? == TableType::ObjectTable {
                    ObjectTable::normalize_creation(&creation, &table_path)?
                } else {
                    creation
                };
            Schema::validate_merge_engine(creation.options())?;
            // A branch reopens the persisted field IDs through from_resolved_schema.
            // Reject collisions and reserved IDs before publishing the main schema.
            let schema = TableSchema::new(0, &creation);
            schema.validate_resolved_structure()?;
            self.file_io.mkdirs(&table_path).await?;
            if self.save_table_schema(&table_path, &schema).await? {
                return Ok(());
            }
        }
        if ignore_if_exists {
            Ok(())
        } else {
            Err(Error::TableAlreadyExist {
                full_name: identifier.full_name(),
            })
        }
    }

    async fn drop_table(&self, identifier: &Identifier, ignore_if_not_exists: bool) -> Result<()> {
        identifier.validate()?;

        let table_path = self.table_path(identifier);

        let table_exists = self.table_exists(identifier).await?;

        if !ignore_if_not_exists && !table_exists {
            return Err(Error::TableNotExist {
                full_name: identifier.full_name(),
            });
        }

        if !table_exists {
            return Ok(());
        }

        self.file_io.delete_dir(&table_path).await?;
        Ok(())
    }

    async fn rename_table(
        &self,
        from: &Identifier,
        to: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        from.validate()?;
        to.validate()?;
        to.validate_new_table_name()?;

        let from_path = self.table_path(from);
        let to_path = self.table_path(to);

        let table_exists = self.table_exists(from).await?;

        if !ignore_if_not_exists && !table_exists {
            return Err(Error::TableNotExist {
                full_name: from.full_name(),
            });
        }

        if !table_exists {
            return Ok(());
        }

        if self.table_exists(to).await? {
            return Err(Error::TableAlreadyExist {
                full_name: to.full_name(),
            });
        }

        self.file_io.rename(&from_path, &to_path).await?;
        Ok(())
    }

    async fn alter_table(
        &self,
        identifier: &Identifier,
        changes: Vec<crate::spec::SchemaChange>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        identifier.validate()?;
        let (path, manager) = self.schema_manager(identifier)?;
        // Match FileSystemSchemaManager.commitChanges. A concurrent change
        // wins the version, so re-apply against its result before publishing.
        loop {
            let Some(current) = manager.latest().await? else {
                return if ignore_if_not_exists {
                    Ok(())
                } else {
                    Err(Error::TableNotExist {
                        full_name: identifier.full_name(),
                    })
                };
            };
            // SchemaManagerUtils compares every SET with the pre-alter schema,
            // even after a SET or RESET of the same key in this batch.
            let mut has_option_changes = false;
            let mut batch = Vec::with_capacity(changes.len());
            for change in &changes {
                if let Some((key, value)) = option_change(change) {
                    if value.is_some_and(|v| unchanged_option(&current, key, v)) {
                        continue;
                    }
                    has_option_changes = true;
                }
                batch.push(change.clone());
            }
            if batch.is_empty() {
                return Ok(());
            }
            if has_option_changes {
                let mut snapshots =
                    crate::table::SnapshotManager::new(self.file_io.clone(), path.clone());
                let parsed = identifier.parsed_object_name()?;
                if parsed.branch_or_default() != crate::catalog::DEFAULT_MAIN_BRANCH {
                    snapshots = snapshots.with_branch(parsed.branch_or_default());
                }
                let has_snapshots = snapshots.get_latest_snapshot().await?.is_some();
                for (key, value) in batch.iter().filter_map(option_change) {
                    check_alter_option(current.options(), key, value, has_snapshots)?;
                }
            }
            let next = current
                .apply_changes(batch)
                .map_err(|e| fill_table_name(e, identifier))?;
            if (current.highest_field_id() == next.highest_field_id()
                && current.to_schema() == next.to_schema())
                || self
                    .publish_schema(&manager.schema_path(next.id()), &next)
                    .await?
            {
                return Ok(());
            }
        }
    }

    async fn create_tag(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        self.create_tag_with_retention(identifier, tag_name, snapshot_id, None, ignore_if_exists)
            .await
    }

    async fn create_tag_with_retention(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
        time_retained: Option<&str>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let table = self.get_table(identifier).await?;
        let manager = table.tag_manager();
        if manager.tag_exists(tag_name).await? {
            return if ignore_if_exists {
                Ok(())
            } else {
                Err(Error::TagAlreadyExist {
                    tag_name: tag_name.to_string(),
                })
            };
        }

        let snapshot = resolve_tag_snapshot(&table, snapshot_id).await?;
        manager
            .create_with_retention(tag_name, &snapshot, time_retained)
            .await
    }

    async fn get_tag(&self, identifier: &Identifier, tag_name: &str) -> Result<GetTagResponse> {
        let (snapshot, tag_create_time, tag_time_retained) = self
            .get_table(identifier)
            .await?
            .tag_manager()
            .get_with_raw_metadata(tag_name)
            .await?
            .ok_or_else(|| Error::TagNotExist {
                tag_name: tag_name.to_string(),
            })?;
        Ok(GetTagResponse {
            tag_name: tag_name.to_string(),
            snapshot,
            tag_create_time: tag_create_time
                .and_then(|value| local_datetime_to_millis(&chrono::Local, value)),
            tag_time_retained: tag_time_retained.and_then(format_tag_time_retained),
        })
    }

    async fn delete_tag(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let table = self.get_table(identifier).await?;
        let manager = table.tag_manager();
        // Match Java TagManager.deleteTag: delete the tag meta file only.
        // Referenced data files are left for orphan cleanup, and an expired
        // snapshot must not block deleting the tag.
        if manager.get(tag_name).await?.is_none() {
            return if ignore_if_not_exists {
                Ok(())
            } else {
                Err(Error::TagNotExist {
                    tag_name: tag_name.to_string(),
                })
            };
        }
        manager.delete(tag_name).await
    }

    async fn list_tags_paged(
        &self,
        identifier: &Identifier,
        max_results: Option<i32>,
        page_token: Option<&str>,
        tag_name_prefix: Option<&str>,
    ) -> Result<PagedList<String>> {
        let mut tags = self
            .get_table(identifier)
            .await?
            .tag_manager()
            .list_all_names()
            .await?;
        tags.retain(|name| {
            name.starts_with(tag_name_prefix.unwrap_or_default())
                && name.as_str() > page_token.unwrap_or_default()
        });
        // list_all_names is sorted. The last name remains a valid exclusive
        // cursor even if that tag is removed between page requests.
        let token = if let Some(size) = max_results.filter(|n| *n > 0 && (*n as usize) < tags.len())
        {
            tags.truncate(size as usize);
            tags.last().cloned()
        } else {
            None
        };
        Ok(PagedList::new(tags, token))
    }

    async fn create_branch(
        &self,
        identifier: &Identifier,
        branch_name: &str,
        from_tag: Option<&str>,
    ) -> Result<()> {
        let table = self.main_table_for_branch_change(identifier).await?;
        table.create_branch(branch_name, from_tag).await
    }

    async fn drop_branch(&self, identifier: &Identifier, branch_name: &str) -> Result<()> {
        if branch_name == crate::catalog::DEFAULT_MAIN_BRANCH {
            return Err(Error::DataInvalid {
                message: "The main branch cannot be deleted.".to_string(),
                source: None,
            });
        }
        BranchManager::validate_existing_branch_name(branch_name)?;
        let table = self.main_table_for_branch_change(identifier).await?;
        let manager = BranchManager::new(self.file_io.clone(), table.location().to_string());
        BranchManager::ensure_branch_deletable(table.schema().options(), branch_name)?;
        if !manager.branch_exists(branch_name).await? {
            return Err(Error::BranchNotExist {
                full_name: identifier.full_name(),
                branch_name: branch_name.to_string(),
            });
        }
        manager.drop_branch(branch_name).await
    }

    async fn fast_forward(&self, identifier: &Identifier, branch_name: &str) -> Result<()> {
        self.table_for_branch_change(identifier)
            .await?
            .fast_forward_from_filesystem(branch_name)
            .await
    }

    async fn list_branches(&self, identifier: &Identifier) -> Result<Vec<String>> {
        let table = self.get_table(identifier).await?;
        table
            .schema()
            .core_options()
            .ensure_type_paimon_served(&identifier.full_name())?;
        BranchManager::new(self.file_io.clone(), table.location().to_string())
            .list_all()
            .await
    }
}

pub(crate) async fn resolve_tag_snapshot(
    table: &Table,
    snapshot_id: Option<i64>,
) -> Result<Snapshot> {
    let snapshot_manager = table.snapshot_manager();
    let Some(snapshot_id) = snapshot_id else {
        return snapshot_manager
            .get_latest_snapshot()
            .await?
            .ok_or_else(|| Error::DataInvalid {
                message: "Cannot create tag because latest snapshot does not exist".to_string(),
                source: None,
            });
    };

    match snapshot_manager.get_snapshot(snapshot_id).await {
        Ok(snapshot) => Ok(snapshot),
        Err(Error::SnapshotNotExist { .. }) => table
            .tag_manager()
            .list_all()
            .await?
            .into_iter()
            .map(|(_, snapshot)| snapshot)
            .find(|snapshot| snapshot.id() == snapshot_id)
            .ok_or(Error::SnapshotNotExist { snapshot_id }),
        Err(error) => Err(error),
    }
}

fn format_tag_time_retained(seconds: serde_json::Number) -> Option<String> {
    // Java writes decimal seconds with nanosecond precision. Parse that decimal directly
    // before falling back to the existing float behavior for other JSON number forms.
    let duration = format!("PT{seconds}S")
        .parse::<jiff::SignedDuration>()
        .ok()
        .and_then(|duration| std::time::Duration::try_from(duration).ok())
        .or_else(|| std::time::Duration::try_from_secs_f64(seconds.as_f64()?).ok())?;
    let total_seconds = duration.as_secs();
    let hours = total_seconds / 3600;
    let minutes = total_seconds % 3600 / 60;
    let seconds = total_seconds % 60;
    let nanos = duration.subsec_nanos();

    let mut value = String::from("PT");
    if hours != 0 {
        value.push_str(&format!("{hours}H"));
    }
    if minutes != 0 {
        value.push_str(&format!("{minutes}M"));
    }
    if seconds != 0 || nanos != 0 || value == "PT" {
        value.push_str(&seconds.to_string());
        if nanos != 0 {
            let fraction = format!("{nanos:09}");
            value.push('.');
            value.push_str(fraction.trim_end_matches('0'));
        }
        value.push('S');
    }
    Some(value)
}

fn local_datetime_to_millis<Tz: TimeZone>(
    timezone: &Tz,
    value: chrono::NaiveDateTime,
) -> Option<i64> {
    timezone
        .from_local_datetime(&value)
        .earliest()
        .map(|value| value.timestamp_millis())
}

fn option_change(change: &SchemaChange) -> Option<(&str, Option<&str>)> {
    match change {
        SchemaChange::SetOption { key, value } => Some((key, Some(value))),
        SchemaChange::RemoveOption { key } => Some((key, None)),
        _ => None,
    }
}

// Primary/partition keys are stored in dedicated fields. Replaying those or
// the default table type must not add an option or publish a new schema.
fn unchanged_option(schema: &TableSchema, key: &str, value: &str) -> bool {
    let old = schema.options().get(key).map(String::as_str);
    if key == TABLE_TYPE_OPTION {
        return value.eq_ignore_ascii_case(old.unwrap_or(TableType::default().as_str()));
    }
    if let Some(old) = old {
        return value == old;
    }
    let keys = match key {
        "primary-key" => schema.primary_keys(),
        "partition" => schema.partition_keys(),
        _ => return false,
    };
    value
        .split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .eq(keys.iter().map(String::as_str))
}

/// Mirror SchemaManagerUtils.checkAlterTableOption and checkResetTableOption.
/// Type and physical file locations can already be in use without a snapshot.
fn check_alter_option(
    options: &HashMap<String, String>,
    key: &str,
    value: Option<&str>,
    has_snapshots: bool,
) -> Result<()> {
    let old = options.get(key).map(String::as_str);
    let unsupported = |message: String| Err(Error::Unsupported { message });
    // Java's template strategy changes how external paths are interpreted.
    // Switching to or from it is forbidden even before the first snapshot.
    if key == "data-file.external-paths.strategy" {
        let template = |strategy: Option<&str>| {
            strategy.is_some_and(|s| s.eq_ignore_ascii_case("entropy-inject-template"))
        };
        if template(old) != template(value) {
            return unsupported(
                "Switching to or from entropy-inject-template is not supported.".into(),
            );
        }
    }
    if key == TABLE_TYPE_OPTION
        || (matches!(
            key,
            INDEX_FILE_IN_DATA_FILE_DIR_OPTION | "data-file.path-directory"
        ) && (value.is_some() || old.is_some()))
    {
        return unsupported(format!("Change '{key}' is not supported yet."));
    }
    if !has_snapshots {
        return Ok(());
    }
    let enabled = |s: Option<&str>| s.is_some_and(|s| s.eq_ignore_ascii_case("true"));
    match key {
        "bucket-key"
        | "bucket-function.type"
        | "bucket-function.provider"
        | "merge-engine"
        | "sequence.snapshot-ordering"
        | "aggregation.remove-record-on-delete"
        | "partial-update.remove-record-on-sequence-group"
        | "rowkind.field"
        | "primary-key"
        | PRIMARY_KEY_NULLABLE_OPTION
        | "partition"
        | "dynamic-bucket.initial-buckets"
        | "force-lookup"
        | "row-tracking.enabled"
        | "data-evolution.enabled"
        | "blob-field"
        | "video-frame-field"
        | "blob-descriptor-field"
        | "blob-view-field"
        | "pk-clustering-override" => unsupported(format!("Change '{key}' is not supported yet.")),
        "bucket" if value.is_none() => unsupported("Cannot reset bucket.".into()),
        "bucket" if CoreOptions::new(options).bucket() == -1 => {
            unsupported("Cannot change bucket when it is -1.".into())
        }
        "bucket" if value.and_then(|v| v.parse::<i32>().ok()) == Some(-1) => {
            unsupported("Cannot change bucket to -1.".into())
        }
        "deletion-vectors.enabled"
            if enabled(old) != enabled(value)
                && !enabled(
                    options
                        .get("deletion-vectors.modifiable")
                        .map(String::as_str),
                ) =>
        {
            unsupported(format!(
                "Cannot change deletion vectors mode from {} to {}.",
                enabled(old),
                enabled(value)
            ))
        }
        "data-evolution.nested-field.enabled" if enabled(old) && !enabled(value) => {
            unsupported(format!("Cannot disable table option '{key}'."))
        }
        "ignore-delete" | "ignore-update-before" | "partial-update.remove-record-on-delete"
            if enabled(old) && !enabled(value) =>
        {
            unsupported(format!("Cannot change {key} from true to false."))
        }
        "clustering.columns" if options.contains_key("pk-clustering-override") => unsupported(
            "Cannot change clustering.columns when pk-clustering-override enabled.".into(),
        ),
        _ => Ok(()),
    }
}

/// `TableSchema::apply_changes` returns column errors without a table name;
/// fill in the identifier's full name so the message identifies the table.
fn fill_table_name(err: Error, identifier: &Identifier) -> Error {
    match err {
        Error::ColumnNotExist { column, .. } => Error::ColumnNotExist {
            full_name: identifier.full_name(),
            column,
        },
        Error::ColumnAlreadyExist { column, .. } => Error::ColumnAlreadyExist {
            full_name: identifier.full_name(),
            column,
        },
        other => other,
    }
}

#[cfg(test)]
// Skip on Windows: these tests list directories, and opendal's `fs` lister
// panics (`StripPrefixError`) when listing under a drive-rooted path with the
// `root="/"` operator setup. Single-file ops work after the drive-letter fix;
// directory listing needs the opendal root rework tracked in #397.
#[cfg(not(windows))]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tempfile::TempDir;

    /// Returns a temp dir guard (keep alive for test duration) and a catalog using it as warehouse.
    fn create_test_catalog() -> (TempDir, FileSystemCatalog) {
        let temp_dir = TempDir::new().unwrap();
        let warehouse = temp_dir.path().to_str().unwrap().to_string();
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, warehouse);
        let catalog = FileSystemCatalog::new(options).unwrap();
        (temp_dir, catalog)
    }

    fn create_memory_catalog() -> FileSystemCatalog {
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, "memory:/warehouse");
        FileSystemCatalog::new(options).unwrap()
    }

    #[tokio::test]
    async fn relative_warehouse_resolves_before_creating_tables() {
        for (input, expected) in [
            ("local warehouse", "local warehouse"),
            ("missing/../local:warehouse/", "local:warehouse"),
        ] {
            let dir = TempDir::new_in(std::env::current_dir().unwrap()).unwrap();
            let name = dir.path().file_name().unwrap().to_str().unwrap();
            let mut options = Options::new();
            options.set(CatalogOptions::WAREHOUSE, format!("./{name}/{input}"));
            let catalog = FileSystemCatalog::new(options).unwrap();
            let id = setup_table(&catalog, testing_schema()).await;
            let table = catalog.get_table(&id).await.unwrap();
            let root = dir.path().join(expected);
            assert_eq!(catalog.warehouse(), root.to_str().unwrap());
            assert_eq!(Path::new(table.location()), root.join("db.db/t"));
            assert!(root.join("db.db/t/schema/schema-0").is_file());
        }
    }

    #[test]
    fn relative_warehouse_resolves_leading_parent() {
        let cwd = std::env::current_dir().unwrap();
        let parent = cwd.parent().unwrap();
        let name = cwd.file_name().unwrap().to_str().unwrap();
        for (warehouse, expected) in [
            ("../warehouse".to_owned(), parent.join("warehouse")),
            ("../missing/..".to_owned(), parent.to_path_buf()),
            (format!("../{name}"), cwd.clone()),
        ] {
            let mut options = Options::new();
            options.set(CatalogOptions::WAREHOUSE, warehouse);
            let catalog = FileSystemCatalog::new(options).unwrap();
            assert_eq!(Path::new(catalog.warehouse()), expected);
        }
    }

    fn assert_invalid_warehouse(warehouse: &str) {
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, warehouse);
        assert!(
            matches!(
                FileSystemCatalog::new(options),
                Err(Error::ConfigInvalid { .. })
            ),
            "expected an invalid warehouse for {warehouse:?}"
        );
    }

    #[test]
    fn warehouse_must_not_normalize_to_an_empty_path() {
        for warehouse in ["", ".", "./", "a/..", "./a/b/../.."] {
            assert_invalid_warehouse(warehouse);
        }
    }

    #[test]
    fn malformed_warehouse_schemes_are_rejected() {
        for warehouse in [
            "s3 ://bucket/wh",
            "s3_storage://bucket/wh",
            "://bucket/wh",
            " file:///wh",
            "fi\tle:///wh",
        ] {
            assert_invalid_warehouse(warehouse);
        }
    }

    #[test]
    fn file_warehouse_requires_an_absolute_local_path() {
        for warehouse in [
            "file:",
            "file:warehouse",
            "file:./warehouse",
            "file:../warehouse",
            "FILE:relative",
            "file://myhost/path",
            "file://myhost",
            "file://localhost.example/warehouse",
            "file://localhost:1234/warehouse",
            "file://user@localhost/warehouse",
        ] {
            assert_invalid_warehouse(warehouse);
        }
    }

    #[test]
    fn warehouse_separator_is_not_part_of_the_object_key() {
        assert_eq!(make_path("oss://bucket/", "db.db"), "oss://bucket/db.db");
        assert_eq!(
            make_path("oss://bucket/wh/", "db.db"),
            "oss://bucket/wh/db.db"
        );
        assert_eq!(make_path("file:///", "db.db"), "file:///db.db");
    }

    #[test]
    fn warehouse_preserves_absolute_paths_and_uris() {
        for warehouse in [
            "/tmp/local warehouse",
            "file:/tmp/local warehouse",
            "file:///tmp/local warehouse",
            "file://localhost/tmp/warehouse",
            "file://LocalHost/tmp/warehouse",
            "memory:/warehouse",
            "s3://bucket/a/../warehouse",
        ] {
            assert_eq!(resolve_warehouse(warehouse).unwrap(), warehouse);
        }
    }

    #[test]
    fn test_filesystem_catalog_builds_local_cache_from_catalog_options() {
        let warehouse = TempDir::new().unwrap();
        let mut options = Options::new();
        options.set(
            CatalogOptions::WAREHOUSE,
            warehouse.path().to_string_lossy(),
        );
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");

        let catalog = FileSystemCatalog::new(options).unwrap();

        assert!(catalog.file_io().has_local_cache());
    }

    #[test]
    fn test_filesystem_catalog_derived_file_io_shares_metadata_caches() {
        let catalog = create_memory_catalog();
        let derived = catalog.build_file_io("memory:/objects").unwrap();

        assert!(Arc::ptr_eq(
            &catalog.file_io().file_format_metadata_cache(),
            &derived.file_format_metadata_cache()
        ));
        assert!(Arc::ptr_eq(
            &catalog.file_io().global_index_cache,
            &derived.global_index_cache
        ));
    }

    fn testing_schema() -> Schema {
        Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_database_operations() {
        let (_temp_dir, catalog) = create_test_catalog();

        // create and list
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        catalog
            .create_database("db2", false, HashMap::new())
            .await
            .unwrap();
        let databases = catalog.list_databases().await.unwrap();
        assert_eq!(databases.len(), 2);
        assert!(databases.contains(&"db1".to_string()));
        assert!(databases.contains(&"db2".to_string()));

        // create same db without ignore_if_exists -> error
        let result = catalog.create_database("db1", false, HashMap::new()).await;
        assert!(result.is_err());
        assert!(matches!(result, Err(Error::DatabaseAlreadyExist { .. })));

        // create same db with ignore_if_exists -> ok
        catalog
            .create_database("db1", true, HashMap::new())
            .await
            .unwrap();

        // create_database with location property -> error (filesystem catalog)
        let mut props = HashMap::new();
        props.insert(DB_LOCATION_PROP.to_string(), "/some/path".to_string());
        let result = catalog.create_database("dbx", false, props).await;
        assert!(result.is_err());
        assert!(matches!(result, Err(Error::ConfigInvalid { .. })));

        // drop empty database
        catalog.drop_database("db1", false, false).await.unwrap();
        let databases = catalog.list_databases().await.unwrap();
        assert_eq!(databases.len(), 1);
        assert!(databases.contains(&"db2".to_string()));

        // drop non-empty database without cascade -> error
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        catalog
            .create_table(&Identifier::new("db1", "table1"), testing_schema(), false)
            .await
            .unwrap();
        let result = catalog.drop_database("db1", false, false).await;
        assert!(result.is_err());
        assert!(matches!(result, Err(Error::DatabaseNotEmpty { .. })));

        // drop database with cascade
        catalog.drop_database("db1", false, true).await.unwrap();
        assert!(!catalog.database_exists("db1").await.unwrap());
    }

    #[tokio::test]
    async fn test_memory_database_directory_existence() {
        let catalog = create_memory_catalog();

        catalog
            .create_database("empty", false, HashMap::new())
            .await
            .unwrap();
        catalog.get_database("empty").await.unwrap();

        let result = catalog
            .create_database("empty", false, HashMap::new())
            .await;
        assert!(matches!(result, Err(Error::DatabaseAlreadyExist { .. })));

        catalog
            .file_io()
            .new_output("memory:/warehouse/markerless.db/table/data/file")
            .unwrap()
            .write(Bytes::from("data"))
            .await
            .unwrap();
        catalog.get_database("markerless").await.unwrap();
        assert!(catalog
            .list_databases()
            .await
            .unwrap()
            .contains(&"markerless".to_string()));
    }

    #[tokio::test]
    async fn test_drop_database_ignores_incomplete_table_directories() {
        let catalog = create_memory_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        catalog
            .file_io()
            .mkdirs("memory:/warehouse/db1.db/incomplete")
            .await
            .unwrap();

        assert!(catalog.list_tables("db1").await.unwrap().is_empty());
        catalog.drop_database("db1", false, false).await.unwrap();
        assert!(!catalog.database_exists("db1").await.unwrap());
    }

    #[tokio::test]
    async fn test_drop_table_keeps_tables_sharing_its_name_prefix() {
        // The memory backend deletes recursively by key prefix, as S3 and OSS do.
        let catalog = create_memory_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        for name in ["orders", "orders_bak", "orders2024"] {
            catalog
                .create_table(&Identifier::new("db1", name), testing_schema(), false)
                .await
                .unwrap();
        }

        catalog
            .drop_table(&Identifier::new("db1", "orders"), false)
            .await
            .unwrap();

        let mut tables = catalog.list_tables("db1").await.unwrap();
        tables.sort();
        assert_eq!(tables, ["orders2024", "orders_bak"]);
    }

    #[tokio::test]
    async fn branch_ddl_uses_its_own_schema_history() {
        let catalog = create_memory_catalog();
        let main = setup_table(&catalog, two_column_schema()).await;
        give_the_table_a_snapshot(&catalog, &main).await;
        catalog.create_branch(&main, "dev", None).await.unwrap();
        let dev = main.with_branch("dev").unwrap();
        let set = |key: &str, value: &str| SchemaChange::set_option(key.into(), value.into());
        let keys = vec![set("primary-key", "id,name"), set("partition", "name")];
        assert!(matches!(
            catalog.alter_table(&main, keys.clone(), false).await,
            Err(Error::Unsupported { .. })
        ));
        catalog.alter_table(&dev, keys, false).await.unwrap();
        let branch = catalog.get_table(&dev).await.unwrap();
        assert_eq!(branch.branch(), "dev");
        let schema = branch.schema();
        assert_eq!(schema.primary_keys(), &["id", "name"]);
        assert_eq!(schema.partition_keys(), &["name"]);
        assert!(!schema.fields()[0].data_type().is_nullable());
        for key in ["branch", "primary-key", "partition"] {
            assert!(!schema.options().contains_key(key));
        }
        assert_eq!(catalog.get_table(&main).await.unwrap().schema().id(), 0);
        catalog.drop_branch(&main, "dev").await.unwrap();
        assert!(matches!(
            catalog.get_table(&dev).await,
            Err(Error::TableNotExist { .. })
        ));
    }

    #[tokio::test]
    async fn format_tables_do_not_support_branch_changes() {
        let catalog = create_memory_catalog();
        let id = create_table_for_alter(
            &catalog,
            HashMap::from([("type".into(), "format-table".into())]),
        )
        .await;
        assert!(matches!(
            catalog.create_branch(&id, "dev", None).await,
            Err(Error::Unsupported { .. })
        ));
        assert!(matches!(
            catalog.drop_branch(&id, "dev").await,
            Err(Error::Unsupported { .. })
        ));
        assert!(matches!(
            catalog.fast_forward(&id, "dev").await,
            Err(Error::Unsupported { .. })
        ));
    }

    #[tokio::test]
    async fn resolved_readonly_tables_reject_branch_creation() {
        for kind in ["object-table", "lance-table", "iceberg-table"] {
            let catalog = create_memory_catalog();
            let options = HashMap::from([("type".into(), kind.into())]);
            let id = create_table_for_alter(&catalog, options).await;
            let (path, schema) = catalog.fetch_table_schema(&id).await.unwrap();
            let table =
                Table::from_resolved_schema(catalog.file_io.clone(), id, path, schema, "main")
                    .unwrap();

            for tag in [None, Some("missing")] {
                let result = table.create_branch("dev", tag).await;
                assert!(
                    matches!(result, Err(Error::Unsupported { .. })),
                    "{kind}: {result:?}"
                );
            }
            let branches = BranchManager::new(catalog.file_io.clone(), table.location().into());
            assert!(!branches.branch_exists("dev").await.unwrap());
        }
    }

    #[tokio::test]
    async fn fast_forward_publishes_schemas_and_snapshots_to_the_selected_branch() {
        let catalog = create_memory_catalog();
        let main = setup_table(&catalog, testing_schema()).await;
        give_the_table_a_snapshot(&catalog, &main).await;
        catalog
            .create_tag(&main, "base", Some(1), false)
            .await
            .unwrap();
        catalog
            .create_branch(&main, "dev", Some("base"))
            .await
            .unwrap();
        catalog.create_branch(&main, "staging", None).await.unwrap();
        let dev = main.with_branch("dev").unwrap();
        let staging = main.with_branch("staging").unwrap();
        catalog
            .alter_table(
                &dev,
                vec![SchemaChange::set_option("source".into(), "dev".into())],
                false,
            )
            .await
            .unwrap();
        let source = catalog.get_table(&dev).await.unwrap().snapshot_manager();
        let mut snapshot = serde_json::to_value(source.get_snapshot(1).await.unwrap()).unwrap();
        snapshot["schemaId"] = 1.into();
        snapshot["futureField"] = "kept".into();
        // Cross the Java snapshot batch boundary without updating LATEST.
        for id in 2..=1001 {
            snapshot["id"] = id.into();
            catalog
                .file_io
                .new_output(&source.snapshot_path(id))
                .unwrap()
                .write(Bytes::from(serde_json::to_vec(&snapshot).unwrap()))
                .await
                .unwrap();
        }

        catalog.fast_forward(&staging, "dev").await.unwrap();
        let table = catalog.get_table(&staging).await.unwrap();
        assert_eq!(table.schema().id(), 1);
        let copied = table.snapshot_manager();
        assert_eq!(copied.get_latest_snapshot_id().await.unwrap(), Some(1001));
        assert_eq!(copied.list_all_ids().await.unwrap().len(), 1001);
        assert_eq!(
            catalog
                .file_io
                .new_input(&copied.snapshot_path(1001))
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from(serde_json::to_vec(&snapshot).unwrap())
        );
        assert!(table.tag_manager().tag_exists("base").await.unwrap());
        let unchanged = catalog.get_table(&main).await.unwrap();
        assert_eq!(unchanged.schema().id(), 0);
        assert_eq!(
            unchanged.snapshot_manager().list_all_ids().await.unwrap(),
            [1]
        );
    }

    #[tokio::test]
    async fn create_branch_requires_main_even_when_the_tag_exists_on_both_branches() {
        let catalog = create_memory_catalog();
        let main = setup_table(&catalog, testing_schema()).await;
        give_the_table_a_snapshot(&catalog, &main).await;
        catalog
            .create_tag(&main, "release", Some(1), false)
            .await
            .unwrap();
        let explicit_main = Identifier::new("db", "t$branch_main");
        catalog
            .create_branch(&explicit_main, "dev", Some("release"))
            .await
            .unwrap();
        let dev = main.with_branch("dev").unwrap();
        for tag in [None, Some("release")] {
            assert!(matches!(
                catalog.create_branch(&dev, "child", tag).await,
                Err(Error::Unsupported { .. })
            ));
        }
        assert_eq!(catalog.list_branches(&main).await.unwrap(), ["dev"]);
    }

    #[tokio::test]
    async fn table_create_branch_reads_the_selected_schema_snapshot_and_tag() {
        let catalog = create_memory_catalog();
        let main = setup_table(&catalog, testing_schema()).await;
        give_the_table_a_snapshot(&catalog, &main).await;
        catalog
            .create_tag(&main, "release", Some(1), false)
            .await
            .unwrap();
        catalog.create_branch(&main, "dev", None).await.unwrap();
        let dev = main.with_branch("dev").unwrap();
        catalog
            .alter_table(
                &dev,
                vec![SchemaChange::set_option("source".into(), "dev".into())],
                false,
            )
            .await
            .unwrap();
        let source = catalog.get_table(&dev).await.unwrap();
        let mut snapshot = serde_json::to_value(
            catalog
                .get_table(&main)
                .await
                .unwrap()
                .snapshot_manager()
                .get_snapshot(1)
                .await
                .unwrap(),
        )
        .unwrap();
        // Both branches have snapshot 1 and tag "release", with different schemas.
        snapshot["schemaId"] = 1.into();
        let snapshot = serde_json::from_value(snapshot).unwrap();
        assert!(source
            .snapshot_manager()
            .commit_snapshot(&snapshot)
            .await
            .unwrap());
        catalog
            .create_tag(&dev, "release", Some(1), false)
            .await
            .unwrap();

        source.create_branch("empty", None).await.unwrap();
        source.create_branch("copy", Some("release")).await.unwrap();
        let empty = catalog
            .get_table(&main.with_branch("empty").unwrap())
            .await
            .unwrap();
        assert_eq!(empty.schema(), source.schema());
        assert!(empty
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .is_none());
        let copy = catalog
            .get_table(&main.with_branch("copy").unwrap())
            .await
            .unwrap();
        assert_eq!(copy.schema(), source.schema());
        assert_eq!(
            copy.snapshot_manager().get_snapshot(1).await.unwrap(),
            snapshot
        );
        assert_eq!(
            copy.tag_manager().get("release").await.unwrap().unwrap(),
            snapshot
        );
        assert_eq!(catalog.get_table(&main).await.unwrap().schema().id(), 0);
    }

    #[tokio::test]
    async fn drop_branch_cannot_use_a_branch_schema_to_skip_main_scan_options() {
        let catalog = create_memory_catalog();
        let main = setup_table(&catalog, testing_schema()).await;
        for name in ["dev", "prod"] {
            catalog.create_branch(&main, name, None).await.unwrap();
        }
        let fallback = SchemaChange::set_option("scan.fallback-branch".into(), "prod".into());
        catalog
            .alter_table(&main, vec![fallback], false)
            .await
            .unwrap();
        let dev = main.with_branch("dev").unwrap();
        assert!(matches!(
            catalog.drop_branch(&dev, "prod").await,
            Err(Error::Unsupported { .. })
        ));
        assert!(matches!(
            catalog.drop_branch(&main, "prod").await,
            Err(Error::DataInvalid { .. })
        ));
        let explicit_main = Identifier::new("db", "t$branch_main");
        catalog.drop_branch(&explicit_main, "dev").await.unwrap();
        assert_eq!(catalog.list_branches(&main).await.unwrap(), ["prod"]);
    }

    #[tokio::test]
    async fn system_table_suffixes_do_not_resolve_to_the_base_table() {
        let catalog = create_memory_catalog();
        catalog
            .create_database("d", false, HashMap::new())
            .await
            .unwrap();
        let main = Identifier::new("d", "t");
        catalog
            .create_table(&main, testing_schema(), false)
            .await
            .unwrap();
        catalog.create_branch(&main, "dev", None).await.unwrap();
        for name in ["t", "t$branch_dev"] {
            let system = Identifier::new("d", format!("{name}$snapshots"));
            assert!(matches!(
                catalog.get_table(&system).await,
                Err(Error::TableNotExist { .. })
            ));
            let change = SchemaChange::set_option("x".into(), "y".into());
            assert!(matches!(
                catalog.alter_table(&system, vec![change], false).await,
                Err(Error::TableNotExist { .. })
            ));
            let table = catalog
                .get_table(&Identifier::new("d", name))
                .await
                .unwrap();
            assert_eq!(table.schema().id(), 0);
        }
    }

    #[tokio::test]
    async fn concurrent_publications_do_not_overwrite_each_other() {
        let (_dir, catalog) = create_test_catalog();
        catalog
            .create_database("d", false, HashMap::new())
            .await
            .unwrap();
        let id = Identifier::new("d", "t");
        let schema = Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .build()
            .unwrap();

        let (a, b) = tokio::join!(
            catalog.create_table(&id, schema.clone(), false),
            catalog.create_table(&id, schema, false),
        );
        assert!(matches!(
            (a, b),
            (Ok(()), Err(Error::TableAlreadyExist { .. }))
                | (Err(Error::TableAlreadyExist { .. }), Ok(()))
        ));

        let set = |key: &str| vec![SchemaChange::set_option(key.to_string(), "yes".to_string())];
        let (a, b) = tokio::join!(
            catalog.alter_table(&id, set("a"), false),
            catalog.alter_table(&id, set("b"), false),
        );
        a.unwrap();
        b.unwrap();
        catalog.alter_table(&id, set("a"), false).await.unwrap();
        let table = catalog.get_table(&id).await.unwrap();
        assert_eq!(table.schema().id(), 2);
        assert_eq!(table.schema().options()["a"], "yes");
        assert_eq!(table.schema().options()["b"], "yes");
    }

    #[tokio::test]
    async fn test_create_database_should_reject_path_traversal_name() {
        let (temp_dir, catalog) = create_test_catalog();
        let escaped_path = temp_dir.path().join("escaped.db");

        let result = catalog
            .create_database("../escaped", false, HashMap::new())
            .await;

        assert!(matches!(result, Err(Error::IdentifierInvalid { .. })));
        assert!(!escaped_path.exists());
    }

    #[tokio::test]
    async fn test_drop_database_should_reject_path_traversal_name() {
        let (temp_dir, catalog) = create_test_catalog();
        let escaped_path = temp_dir.path().join("escaped.db");
        std::fs::create_dir(&escaped_path).unwrap();

        let result = catalog.drop_database("../escaped", false, true).await;

        assert!(matches!(result, Err(Error::IdentifierInvalid { .. })));
        assert!(escaped_path.exists());
    }

    #[tokio::test]
    async fn test_alter_table_cannot_change_the_declared_type() {
        use crate::spec::SchemaChange;

        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let schema = Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .build()
            .unwrap();
        let identifier = Identifier::new("db1", "t");
        catalog
            .create_table(&identifier, schema, false)
            .await
            .unwrap();

        for change in [
            SchemaChange::set_option("type".to_string(), "iceberg-table".to_string()),
            SchemaChange::set_option("type".to_string(), "delta-table".to_string()),
            SchemaChange::remove_option("type".to_string()),
        ] {
            let err = catalog
                .alter_table(&identifier, vec![change], false)
                .await
                .unwrap_err();
            assert!(matches!(err, Error::Unsupported { .. }), "{err:?}");
        }
        assert!(catalog
            .alter_table(
                &identifier,
                vec![SchemaChange::set_option(
                    "type".to_string(),
                    "TABLE".to_string(),
                )],
                false,
            )
            .await
            .is_ok());
        catalog.get_table(&identifier).await.unwrap();
    }

    fn merge_engine_schema(value: &str) -> Schema {
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("merge-engine", value)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn create_rejects_invalid_merge_engine_before_publishing_schema() {
        let catalog = create_memory_catalog();
        catalog
            .create_database("db", false, HashMap::new())
            .await
            .unwrap();
        let id = Identifier::new("db", "t");

        for value in ["PARTIAL_UPDATE", " partial-update "] {
            let error = catalog
                .create_table(&id, merge_engine_schema(value), false)
                .await
                .unwrap_err();
            assert!(
                matches!(error, Error::ConfigInvalid { message } if message.contains("merge-engine"))
            );
            assert!(!catalog.table_exists(&id).await.unwrap());
        }

        catalog
            .create_table(&id, merge_engine_schema("PARTIAL-UPDATE"), false)
            .await
            .unwrap();
        let table = catalog.get_table(&id).await.unwrap();
        assert_eq!(table.schema().options()["merge-engine"], "PARTIAL-UPDATE");
        table.new_write_builder().new_write().unwrap();
    }

    #[tokio::test]
    async fn alter_rejects_invalid_merge_engine_before_publishing_schema() {
        let catalog = create_memory_catalog();
        let id = setup_table(&catalog, merge_engine_schema("deduplicate")).await;

        for value in ["PARTIAL_UPDATE", " partial-update "] {
            let change = SchemaChange::set_option("merge-engine".into(), value.into());
            let error = catalog
                .alter_table(&id, vec![change], false)
                .await
                .unwrap_err();
            assert!(
                matches!(error, Error::ConfigInvalid { message } if message.contains("merge-engine"))
            );
            let table = catalog.get_table(&id).await.unwrap();
            assert_eq!(table.schema().id(), 0);
            assert_eq!(table.schema().options()["merge-engine"], "deduplicate");
        }
    }

    #[tokio::test]
    async fn format_table_preserves_merge_engine_on_create_and_alter() {
        let catalog = create_memory_catalog();
        let schema = || {
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("type", "format-table")
                .option("file.format", "parquet")
        };
        let altered = setup_table(&catalog, schema().build().unwrap()).await;
        let created = Identifier::new(altered.database(), "created");
        let value = "PARTIAL_UPDATE";
        let schema_with_option = schema().option("merge-engine", value).build().unwrap();
        let create_result = catalog
            .create_table(&created, schema_with_option, false)
            .await;
        let change = SchemaChange::set_option("merge-engine".into(), value.into());
        let alter_result = catalog.alter_table(&altered, vec![change], false).await;
        assert!(
            create_result.is_ok() && alter_result.is_ok(),
            "CREATE returned {create_result:?}, ALTER returned {alter_result:?}"
        );

        for id in [created, altered] {
            let table = catalog.get_table(&id).await.unwrap();
            assert_eq!(table.schema().options()["merge-engine"], value);
            table.new_write_builder().new_write().unwrap();
        }
    }

    #[tokio::test]
    async fn engine_tables_preserve_merge_engine_on_create_and_alter() {
        for table_type in [
            TableType::IcebergTable,
            TableType::LanceTable,
            TableType::ObjectTable,
        ] {
            let catalog = create_memory_catalog();
            let schema = || {
                Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .option("type", table_type.as_str())
            };
            let altered = setup_table(&catalog, schema().build().unwrap()).await;
            let created = Identifier::new(altered.database(), "created");
            let value = "PARTIAL_UPDATE";
            let schema_with_option = schema().option("merge-engine", value).build().unwrap();
            let create_result = catalog
                .create_table(&created, schema_with_option, false)
                .await;
            let change = SchemaChange::set_option("merge-engine".into(), value.into());
            let alter_result = catalog.alter_table(&altered, vec![change], false).await;
            assert!(
                create_result.is_ok() && alter_result.is_ok(),
                "{table_type} CREATE returned {create_result:?}, ALTER returned {alter_result:?}"
            );

            for id in [created, altered] {
                let (_, stored) = catalog.fetch_table_schema(&id).await.unwrap();
                assert_eq!(stored.options()["merge-engine"], value);
            }
        }
    }

    #[tokio::test]
    async fn legacy_merge_engine_allows_unrelated_changes_and_correction() {
        let catalog = create_memory_catalog();
        catalog
            .create_database("db", false, HashMap::new())
            .await
            .unwrap();
        let id = Identifier::new("db", "legacy");
        let legacy = TableSchema::new(0, &merge_engine_schema("PARTIAL_UPDATE"));
        catalog
            .save_table_schema(&catalog.table_path(&id), &legacy)
            .await
            .unwrap();

        let comment = SchemaChange::update_comment(Some("still accessible".into()));
        catalog
            .alter_table(&id, vec![comment], false)
            .await
            .unwrap();
        let table = catalog.get_table(&id).await.unwrap();
        assert_eq!(table.schema().comment(), Some("still accessible"));
        assert_eq!(table.schema().options()["merge-engine"], "PARTIAL_UPDATE");

        let change = SchemaChange::set_option("merge-engine".into(), "PARTIAL-UPDATE".into());
        catalog.alter_table(&id, vec![change], false).await.unwrap();
        let corrected = catalog.get_table(&id).await.unwrap();
        assert_eq!(
            corrected.schema().options()["merge-engine"],
            "PARTIAL-UPDATE"
        );
        corrected.new_write_builder().new_write().unwrap();
    }

    #[tokio::test]
    async fn nullable_key_policy_changes_only_before_first_snapshot() {
        use crate::spec::{DataType, IntType, SchemaChange};

        let catalog = create_memory_catalog();
        catalog
            .create_database("db", false, HashMap::new())
            .await
            .unwrap();
        for initial in [None, Some("false"), Some("true")] {
            let identifier = Identifier::new("db", initial.unwrap_or("default"));
            let mut schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("bucket", "1");
            if let Some(initial) = initial {
                schema = schema.option("primary-key.nullable", initial);
            }
            catalog
                .create_table(&identifier, schema.build().unwrap(), false)
                .await
                .unwrap();
            // As in Java, an empty table can change and reset this option.
            for value in ["true", "false", "true"] {
                catalog
                    .alter_table(
                        &identifier,
                        vec![SchemaChange::set_option(
                            "primary-key.nullable".into(),
                            value.into(),
                        )],
                        false,
                    )
                    .await
                    .unwrap();
                let table = catalog.get_table(&identifier).await.unwrap();
                assert_eq!(
                    table.schema().fields()[0].data_type().is_nullable(),
                    value == "true"
                );
            }
            catalog
                .alter_table(
                    &identifier,
                    vec![SchemaChange::remove_option("primary-key.nullable".into())],
                    false,
                )
                .await
                .unwrap();
            let table = catalog.get_table(&identifier).await.unwrap();
            assert!(!table.schema().fields()[0].data_type().is_nullable());
            if let Some(initial) = initial {
                catalog
                    .alter_table(
                        &identifier,
                        vec![SchemaChange::set_option(
                            "primary-key.nullable".into(),
                            initial.into(),
                        )],
                        false,
                    )
                    .await
                    .unwrap();
            }
            give_the_table_a_snapshot(&catalog, &identifier).await;
            let before = catalog
                .get_table(&identifier)
                .await
                .unwrap()
                .schema()
                .clone();
            for value in ["false", "true", "TRUE"] {
                let result = catalog
                    .alter_table(
                        &identifier,
                        vec![SchemaChange::set_option(
                            "primary-key.nullable".into(),
                            value.into(),
                        )],
                        false,
                    )
                    .await;
                if Some(value) == initial {
                    result.unwrap();
                } else {
                    assert!(
                        matches!(result, Err(Error::Unsupported { .. })),
                        "{initial:?}/{value}: {result:?}"
                    );
                }
            }
            let result = catalog
                .alter_table(
                    &identifier,
                    vec![SchemaChange::remove_option("primary-key.nullable".into())],
                    false,
                )
                .await;
            assert!(
                matches!(result, Err(Error::Unsupported { .. })),
                "{initial:?}: {result:?}"
            );
            let after = catalog.get_table(&identifier).await.unwrap();
            assert_eq!(after.schema().options(), before.options());
            assert_eq!(after.schema().fields(), before.fields());
        }
    }

    /// Give the table a first snapshot, so a test can assert that a rejection does
    /// not depend on whether one exists.
    async fn give_the_table_a_snapshot(catalog: &FileSystemCatalog, identifier: &Identifier) {
        use crate::spec::{CommitKind, Snapshot};
        use crate::table::SnapshotManager;
        let table_path = catalog.table_path(identifier);
        let snapshot = Snapshot::builder()
            .version(3)
            .id(1)
            .schema_id(0)
            .base_manifest_list("base-list".to_string())
            .delta_manifest_list("delta-list".to_string())
            .commit_user("test-user".to_string())
            .commit_identifier(0)
            .commit_kind(CommitKind::APPEND)
            .time_millis(1000)
            .build();
        assert!(
            SnapshotManager::new(catalog.file_io.clone(), table_path)
                .commit_snapshot(&snapshot)
                .await
                .unwrap(),
            "the fixture snapshot must be the table's first"
        );
    }

    #[tokio::test]
    async fn tag_pages_stay_on_the_branch_after_the_cursor_tag_is_deleted() {
        let catalog = create_memory_catalog();
        let main = setup_table(&catalog, testing_schema()).await;
        give_the_table_a_snapshot(&catalog, &main).await;
        for tag in ["base", "v2"] {
            catalog
                .create_tag(&main, tag, Some(1), false)
                .await
                .unwrap();
        }
        catalog
            .create_branch(&main, "dev", Some("base"))
            .await
            .unwrap();
        let dev = main.with_branch("dev").unwrap();
        for tag in ["v3", "v1", "z"] {
            catalog.create_tag(&dev, tag, Some(1), false).await.unwrap();
        }
        let first = catalog
            .list_tags_paged(&dev, Some(1), None, Some("v"))
            .await
            .unwrap();
        assert_eq!(first.elements, ["v1"]);
        assert_eq!(first.next_page_token.as_deref(), Some("v1"));
        catalog.delete_tag(&dev, "v1", false).await.unwrap();
        let last = catalog
            .list_tags_paged(&dev, Some(1), first.next_page_token.as_deref(), Some("v"))
            .await
            .unwrap();
        assert_eq!(last.elements, ["v3"]);
        assert!(last.next_page_token.is_none());
    }

    #[tokio::test]
    async fn test_tag_operations() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let identifier = Identifier::new("db1", "t");
        catalog
            .create_table(&identifier, testing_schema(), false)
            .await
            .unwrap();
        give_the_table_a_snapshot(&catalog, &identifier).await;

        catalog
            .create_tag(&identifier, "release-1", Some(1), false)
            .await
            .unwrap();
        assert_eq!(
            catalog
                .get_tag(&identifier, "release-1")
                .await
                .unwrap()
                .snapshot
                .id(),
            1
        );
        assert!(matches!(
            catalog
                .create_tag(&identifier, "release-1", Some(1), false)
                .await,
            Err(Error::TagAlreadyExist { .. })
        ));
        catalog
            .create_tag(&identifier, "release-1", Some(1), true)
            .await
            .unwrap();

        catalog
            .create_tag(&identifier, "latest", None, false)
            .await
            .unwrap();
        assert_eq!(
            catalog
                .get_tag(&identifier, "latest")
                .await
                .unwrap()
                .snapshot
                .id(),
            1
        );
        assert!(matches!(
            catalog
                .create_tag(&identifier, "missing", Some(2), false)
                .await,
            Err(Error::SnapshotNotExist { snapshot_id: 2 })
        ));

        catalog
            .delete_tag(&identifier, "release-1", false)
            .await
            .unwrap();
        assert!(matches!(
            catalog.get_tag(&identifier, "release-1").await,
            Err(Error::TagNotExist { .. })
        ));
        assert!(matches!(
            catalog.delete_tag(&identifier, "release-1", false).await,
            Err(Error::TagNotExist { .. })
        ));
        catalog
            .delete_tag(&identifier, "release-1", true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_create_tag_with_retention() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let identifier = Identifier::new("db1", "t");
        catalog
            .create_table(&identifier, testing_schema(), false)
            .await
            .unwrap();
        give_the_table_a_snapshot(&catalog, &identifier).await;
        let catalog: &dyn Catalog = &catalog;
        for (name, snapshot_id, retention, expected) in [
            ("explicit", Some(1), "1d", "PT24H"),
            ("latest", None, "12h", "PT12H"),
            ("micro", Some(1), "500micro", "PT0.0005S"),
            ("nano", Some(1), "1ns", "PT0.000000001S"),
            (
                "large-nano",
                Some(1),
                "9223372036854775807ns",
                "PT2562047H47M16.854775807S",
            ),
            (
                "max-seconds",
                Some(1),
                "9223372036854775807s",
                "PT2562047788015215H30M7S",
            ),
            ("zero", Some(1), "0", "PT0S"),
        ] {
            catalog
                .create_tag_with_retention(&identifier, name, snapshot_id, Some(retention), false)
                .await
                .unwrap();
            let tag = catalog.get_tag(&identifier, name).await.unwrap();
            assert_eq!(tag.snapshot.id(), 1);
            assert!(tag.tag_create_time.is_some());
            assert_eq!(tag.tag_time_retained.as_deref(), Some(expected));
        }
        catalog
            .create_tag_with_retention(&identifier, "plain", None, None, false)
            .await
            .unwrap();
        let plain = catalog.get_tag(&identifier, "plain").await.unwrap();
        assert!(plain.tag_create_time.is_none());
        assert!(plain.tag_time_retained.is_none());
    }

    #[tokio::test]
    async fn test_create_tag_with_retention_preserves_existing_tag() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let identifier = Identifier::new("db1", "t");
        catalog
            .create_table(&identifier, testing_schema(), false)
            .await
            .unwrap();
        give_the_table_a_snapshot(&catalog, &identifier).await;
        catalog
            .create_tag_with_retention(&identifier, "retained", Some(1), Some("1d"), false)
            .await
            .unwrap();
        let table = catalog.get_table(&identifier).await.unwrap();
        let input = table
            .file_io()
            .new_input(&table.tag_manager().tag_path("retained"))
            .unwrap();
        let before = input.read().await.unwrap();
        catalog
            .create_tag_with_retention(&identifier, "retained", Some(2), Some("invalid"), true)
            .await
            .unwrap();
        catalog
            .create_tag(&identifier, "retained", None, true)
            .await
            .unwrap();
        assert_eq!(input.read().await.unwrap(), before);
        assert!(matches!(
            catalog
                .create_tag_with_retention(&identifier, "retained", Some(2), Some("invalid"), false)
                .await,
            Err(Error::TagAlreadyExist { .. })
        ));
    }

    #[tokio::test]
    async fn test_create_tag_with_retention_errors_and_snapshot_fallback() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let identifier = Identifier::new("db1", "t");
        catalog
            .create_table(&identifier, testing_schema(), false)
            .await
            .unwrap();
        assert!(matches!(
            catalog
                .create_tag_with_retention(&identifier, "empty", None, Some("1d"), false)
                .await,
            Err(Error::DataInvalid { .. })
        ));
        give_the_table_a_snapshot(&catalog, &identifier).await;
        assert!(matches!(
            catalog
                .create_tag_with_retention(&identifier, "missing", Some(2), Some("1d"), false)
                .await,
            Err(Error::SnapshotNotExist { snapshot_id: 2 })
        ));
        assert!(matches!(
            catalog
                .create_tag_with_retention(&identifier, "invalid", Some(1), Some("-1d"), false)
                .await,
            Err(Error::ConfigInvalid { .. })
        ));
        assert!(matches!(
            catalog
                .create_tag_with_retention(&identifier, "nested/tag", Some(1), Some("1d"), false)
                .await,
            Err(Error::ConfigInvalid { .. })
        ));
        let table = catalog.get_table(&identifier).await.unwrap();
        assert!(table
            .tag_manager()
            .list_all_names()
            .await
            .unwrap()
            .is_empty());

        catalog
            .create_tag(&identifier, "source", Some(1), false)
            .await
            .unwrap();
        table.snapshot_manager().delete_snapshot(1).await.unwrap();
        catalog
            .create_tag_with_retention(&identifier, "from-tag", Some(1), Some("1d"), false)
            .await
            .unwrap();
        let tag = catalog.get_tag(&identifier, "from-tag").await.unwrap();
        assert_eq!(tag.snapshot.id(), 1);
        assert_eq!(tag.tag_time_retained.as_deref(), Some("PT24H"));
    }

    #[test]
    fn test_format_tag_time_retained() {
        for (seconds, expected) in [
            ("0.0", Some("PT0S")),
            ("90.0", Some("PT1M30S")),
            ("259200.0", Some("PT72H")),
            ("1.5", Some("PT1.5S")),
            ("1e-6", Some("PT0.000001S")),
            ("9223372036.854775807", Some("PT2562047H47M16.854775807S")),
            ("-1.0", None),
            ("1e100", None),
        ] {
            let number = serde_json::from_str(seconds).unwrap();
            assert_eq!(format_tag_time_retained(number).as_deref(), expected);
        }
    }

    #[test]
    fn test_tag_create_time_uses_catalog_timezone() {
        let value = chrono::NaiveDate::from_ymd_opt(2024, 1, 2)
            .unwrap()
            .and_hms_nano_opt(3, 4, 5, 123_000_000)
            .unwrap();
        let shanghai = chrono::FixedOffset::east_opt(8 * 60 * 60).unwrap();

        assert_eq!(
            local_datetime_to_millis(&shanghai, value),
            Some(1_704_135_845_123)
        );
    }

    async fn create_table_for_alter(
        catalog: &FileSystemCatalog,
        options: HashMap<String, String>,
    ) -> Identifier {
        catalog
            .create_database("db1", true, HashMap::new())
            .await
            .unwrap();
        let schema = Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .options(options)
            .build()
            .unwrap();
        let identifier = Identifier::new("db1", "t");
        catalog
            .create_table(&identifier, schema, false)
            .await
            .unwrap();
        identifier
    }

    #[test]
    fn alter_bucket_compares_parsed_counts() {
        for (old, new) in [("4", "-01"), ("-01", "4")] {
            let options = HashMap::from([("bucket".into(), old.into())]);
            assert!(matches!(
                check_alter_option(&options, "bucket", Some(new), true),
                Err(Error::Unsupported { .. })
            ));
        }
    }

    #[tokio::test]
    async fn alter_table_compares_each_set_with_the_original_options() {
        let catalog = create_memory_catalog();
        let id = create_table_for_alter(&catalog, HashMap::from([("x".into(), "a".into())])).await;
        let set = |value: &str| SchemaChange::set_option("x".into(), value.into());
        catalog
            .alter_table(&id, vec![set("b"), set("a")], false)
            .await
            .unwrap();
        let table = catalog.get_table(&id).await.unwrap();
        assert_eq!(table.schema().options()["x"], "b");
        assert_eq!(table.schema().id(), 1);

        catalog
            .alter_table(
                &id,
                vec![SchemaChange::remove_option("x".into()), set("b")],
                false,
            )
            .await
            .unwrap();
        let table = catalog.get_table(&id).await.unwrap();
        assert!(!table.schema().options().contains_key("x"));
        assert_eq!(table.schema().id(), 2);
    }

    #[tokio::test]
    async fn alter_table_cannot_switch_external_path_template_mode() {
        let key = "data-file.external-paths.strategy";
        let template = "entropy-inject-template";
        let set = |value: &str| SchemaChange::set_option(key.into(), value.into());
        for (old, change) in [
            ("none", set(template)),
            (template, set("round-robin")),
            (
                "ENTROPY-INJECT-TEMPLATE",
                SchemaChange::remove_option(key.into()),
            ),
        ] {
            let catalog = create_memory_catalog();
            let id =
                create_table_for_alter(&catalog, HashMap::from([(key.into(), old.into())])).await;
            assert!(matches!(
                catalog.alter_table(&id, vec![change], false).await,
                Err(Error::Unsupported { .. })
            ));
            assert_eq!(catalog.get_table(&id).await.unwrap().schema().id(), 0);
        }
    }

    #[tokio::test]
    async fn test_alter_table_cannot_change_where_index_files_live() {
        use crate::spec::SchemaChange;

        // The option selects the directory every bucket-local index file is written
        // to and read from, and an index manifest records only a file name, so the
        // layout is chosen at creation and not afterwards. Java gates the same
        // rejection on snapshot existence; that window is not safe while a writer
        // created before the alter can still publish the first snapshot under the
        // old layout.
        let (_temp_dir, catalog) = create_test_catalog();
        let identifier = create_table_for_alter(
            &catalog,
            HashMap::from([(
                "index-file-in-data-file-dir".to_string(),
                "true".to_string(),
            )]),
        )
        .await;

        // No snapshot yet, and still rejected.
        for change in [
            SchemaChange::set_option(
                "index-file-in-data-file-dir".to_string(),
                "false".to_string(),
            ),
            SchemaChange::remove_option("index-file-in-data-file-dir".to_string()),
        ] {
            let err = catalog
                .alter_table(&identifier, vec![change.clone()], false)
                .await
                .unwrap_err();
            assert!(matches!(err, Error::Unsupported { .. }), "{err:?}");
        }

        // Repeating the stored value moves nothing, so it stays idempotent.
        catalog
            .alter_table(
                &identifier,
                vec![SchemaChange::set_option(
                    "index-file-in-data-file-dir".to_string(),
                    "true".to_string(),
                )],
                false,
            )
            .await
            .unwrap();

        // Once written, the same rejections hold.
        give_the_table_a_snapshot(&catalog, &identifier).await;
        let err = catalog
            .alter_table(
                &identifier,
                vec![SchemaChange::set_option(
                    "index-file-in-data-file-dir".to_string(),
                    "false".to_string(),
                )],
                false,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Unsupported { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn test_alter_table_cannot_change_data_directory() {
        use crate::spec::SchemaChange;
        for stored in [None, Some("data/nested")] {
            let (_temp_dir, catalog) = create_test_catalog();
            let options = stored
                .map(|value| {
                    HashMap::from([("data-file.path-directory".to_string(), value.to_string())])
                })
                .unwrap_or_default();
            let identifier = create_table_for_alter(&catalog, options).await;
            give_the_table_a_snapshot(&catalog, &identifier).await;
            let key = "data-file.path-directory".to_string();
            let original = catalog.get_table(&identifier).await.unwrap();
            let mut changes = vec![SchemaChange::set_option(key.clone(), "other".to_string())];
            if stored.is_some() {
                changes.push(SchemaChange::remove_option(key.clone()));
            }
            for change in changes {
                let error = catalog
                    .alter_table(&identifier, vec![change], false)
                    .await
                    .unwrap_err();
                assert!(matches!(error, Error::Unsupported { .. }), "{error:?}");
            }
            let no_op = match stored {
                Some(value) => SchemaChange::set_option(key, value.to_string()),
                None => SchemaChange::remove_option(key),
            };
            catalog
                .alter_table(&identifier, vec![no_op], false)
                .await
                .unwrap();
            let reloaded = catalog.get_table(&identifier).await.unwrap();
            assert_eq!(
                reloaded.schema().core_options().data_file_path_directory(),
                stored
            );
            assert_eq!(reloaded.schema().options(), original.schema().options());
        }
    }

    #[tokio::test]
    async fn test_alter_table_index_layout_no_ops_are_allowed() {
        use crate::spec::SchemaChange;

        // A table that never stored the option: spelling out the default is still a
        // change, because the comparison is against the stored value and there is
        // none — the same literal comparison Java makes. Removing what is not there
        // moves nothing, so it passes.
        let (_temp_dir, catalog) = create_test_catalog();
        let identifier = create_table_for_alter(&catalog, HashMap::new()).await;

        let err = catalog
            .alter_table(
                &identifier,
                vec![SchemaChange::set_option(
                    "index-file-in-data-file-dir".to_string(),
                    "false".to_string(),
                )],
                false,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Unsupported { .. }), "{err:?}");

        catalog
            .alter_table(
                &identifier,
                vec![SchemaChange::remove_option(
                    "index-file-in-data-file-dir".to_string(),
                )],
                false,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_an_alter_cannot_strand_a_writer_that_started_before_it() {
        use crate::spec::{DataType, IntType, Schema, SchemaChange, VarCharType};

        // The interleaving the layout has to survive: a writer resolves the layout
        // when it is created and publishes its files later. If an ALTER could land in
        // between, the writer would place its hash index under the old layout while a
        // freshly loaded table resolved the manifest's file name under the new one.
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", true, HashMap::new())
            .await
            .unwrap();
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("index-file-in-data-file-dir", "true")
            .build()
            .unwrap();
        let identifier = Identifier::new("db1", "stale_writer");
        catalog
            .create_table(&identifier, schema, false)
            .await
            .unwrap();

        let table = catalog.get_table(&identifier).await.unwrap();
        let builder = table.new_write_builder();
        let mut write = builder.new_write().unwrap();
        let arrow_schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
        ]));
        let batch = arrow_array::RecordBatch::try_new(
            arrow_schema,
            vec![
                std::sync::Arc::new(arrow_array::Int32Array::from(vec![1, 2]))
                    as arrow_array::ArrayRef,
                std::sync::Arc::new(arrow_array::StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();
        write.write_arrow_batch(&batch).await.unwrap();

        // Between the writer resolving the layout and publishing it.
        for change in [
            SchemaChange::set_option(
                "index-file-in-data-file-dir".to_string(),
                "false".to_string(),
            ),
            SchemaChange::remove_option("index-file-in-data-file-dir".to_string()),
        ] {
            let err = catalog
                .alter_table(&identifier, vec![change], false)
                .await
                .unwrap_err();
            assert!(matches!(err, Error::Unsupported { .. }), "{err:?}");
        }

        let messages = write.prepare_commit().await.unwrap();
        let index_name = messages
            .iter()
            .flat_map(|message| message.new_index_files.iter())
            .map(|file| file.file_name.clone())
            .next()
            .expect("a dynamic-bucket write produces a hash index");
        builder.new_commit().commit(messages).await.unwrap();

        // A freshly loaded table must resolve the file where the writer put it.
        let reloaded = catalog.get_table(&identifier).await.unwrap();
        assert!(reloaded
            .schema()
            .core_options()
            .index_file_in_data_file_dir());
        let location = reloaded.location().trim_end_matches('/').to_string();
        assert!(
            catalog
                .file_io
                .exists(&format!("{location}/bucket-0/{index_name}"))
                .await
                .unwrap(),
            "the committed hash index must be in the bucket data-file directory"
        );
        assert!(
            !catalog
                .file_io
                .exists(&format!("{location}/index/{index_name}"))
                .await
                .unwrap(),
            "and not in the table index directory"
        );
    }

    #[tokio::test]
    async fn create_rejects_field_ids_that_branches_cannot_load() {
        let catalog = create_memory_catalog();
        catalog
            .create_database("db", false, HashMap::new())
            .await
            .unwrap();
        let id = Identifier::new("db", "t");
        let mut payload = serde_json::to_value(two_column_schema()).unwrap();
        for invalid in [0, i32::MAX / 2] {
            payload["fields"][1]["id"] = invalid.into();
            let schema = serde_json::from_value(payload.clone()).unwrap();
            assert!(matches!(
                catalog.create_table(&id, schema, false).await,
                Err(Error::DataInvalid { .. })
            ));
            assert!(!catalog.table_exists(&id).await.unwrap());
        }

        payload["fields"][1]["id"] = 42.into();
        let schema = serde_json::from_value(payload).unwrap();
        catalog.create_table(&id, schema, false).await.unwrap();
        catalog.create_branch(&id, "dev", None).await.unwrap();
        let dev = catalog
            .get_table(&id.with_branch("dev").unwrap())
            .await
            .unwrap();
        assert_eq!(dev.schema().fields()[1].id(), 42);
    }

    #[tokio::test]
    async fn test_create_table_rejects_an_unknown_type() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let valid = Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .build()
            .unwrap();
        let mut payload = serde_json::to_value(&valid).unwrap();
        payload["options"] = serde_json::json!({ "type": "delta-table" });
        let schema: Schema = serde_json::from_value(payload).unwrap();
        let identifier = Identifier::new("db1", "delta_t");

        let err = catalog
            .create_table(&identifier, schema, false)
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Unsupported { ref message } if message.contains("delta-table")),
            "{err:?}"
        );
        assert!(!catalog.table_exists(&identifier).await.unwrap());
    }

    #[tokio::test]
    async fn test_create_object_table_uses_fixed_schema_and_default_path() {
        use crate::catalog::LoadedTable;
        use crate::table::ObjectTable;

        let catalog = create_memory_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let identifier = Identifier::new("db1", "objects");
        let schema = Schema::builder()
            .column(
                "ignored",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .option("type", "object-table")
            .build()
            .unwrap();

        catalog
            .create_table(&identifier, schema, false)
            .await
            .unwrap();

        let expected_path = "memory:/warehouse/db1.db/objects";
        let (_, stored) = catalog.fetch_table_schema(&identifier).await.unwrap();
        assert_eq!(stored.fields(), ObjectTable::fields());
        assert_eq!(
            stored.options().get(crate::spec::PATH_OPTION),
            Some(&expected_path.to_string())
        );

        let loaded = catalog.load_table(&identifier).await.unwrap();
        let LoadedTable::Object(table) = loaded else {
            panic!("expected a native object table, got {loaded:?}");
        };
        assert_eq!(table.location(), expected_path);

        let explicit_identifier = Identifier::new("db1", "explicit_objects");
        let explicit_path = "memory:/external/objects";
        let explicit_schema = Schema::builder()
            .column(
                "also_ignored",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .option("type", "object-table")
            .option(crate::spec::PATH_OPTION, explicit_path)
            .build()
            .unwrap();
        catalog
            .create_table(&explicit_identifier, explicit_schema, false)
            .await
            .unwrap();
        let (_, stored) = catalog
            .fetch_table_schema(&explicit_identifier)
            .await
            .unwrap();
        assert_eq!(stored.fields(), ObjectTable::fields());
        assert_eq!(
            stored
                .options()
                .get(crate::spec::PATH_OPTION)
                .map(String::as_str),
            Some(explicit_path)
        );
        let loaded = catalog.load_table(&explicit_identifier).await.unwrap();
        let LoadedTable::Object(table) = loaded else {
            panic!("expected a native object table, got {loaded:?}");
        };
        assert_eq!(table.location(), explicit_path);
    }

    #[tokio::test]
    async fn test_load_legacy_object_table_without_path_uses_table_directory() {
        use crate::catalog::LoadedTable;

        let catalog = create_memory_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let identifier = Identifier::new("db1", "legacy_objects");
        let table_path = catalog.table_path(&identifier);
        catalog.file_io.mkdirs(&table_path).await.unwrap();
        let legacy = Schema::builder()
            .column(
                "ignored",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .option("type", "object-table")
            .build()
            .unwrap();
        catalog
            .save_table_schema(&table_path, &TableSchema::new(0, &legacy))
            .await
            .unwrap();

        let loaded = catalog.load_table(&identifier).await.unwrap();
        let LoadedTable::Object(table) = loaded else {
            panic!("expected a native object table, got {loaded:?}");
        };
        assert_eq!(table.location(), table_path);
        assert_eq!(
            table.schema().core_options().path(),
            Some(table_path.as_str())
        );

        let table = catalog.get_table(&identifier).await.unwrap();
        assert_eq!(table.schema().fields(), ObjectTable::fields());
        assert_eq!(table.location(), table_path);
        assert!(matches!(
            table.snapshot_manager().get_latest_snapshot().await,
            Err(Error::Unsupported { .. })
        ));
        assert!(matches!(
            table.tag_manager().list_all_names().await,
            Err(Error::Unsupported { .. })
        ));
        assert!(matches!(
            catalog.list_branches(&identifier).await,
            Err(Error::Unsupported { .. })
        ));
        assert!(matches!(
            table.new_stream_scan(),
            Err(Error::Unsupported { .. })
        ));
    }

    #[tokio::test]
    async fn time_travel_options_are_dynamic_only() {
        let catalog = create_memory_catalog();
        let id = setup_table(&catalog, testing_schema()).await;
        let invalid = Identifier::new("db", "invalid");
        for key in [
            "scan.snapshot-id",
            "scan.tag-name",
            "scan.watermark",
            "scan.timestamp",
            "scan.timestamp-millis",
            "log.scan.timestamp-millis",
            "scan.version",
        ] {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option(key, "1")
                .build()
                .unwrap();
            let change = SchemaChange::set_option(key.into(), "1".into());
            for result in [
                catalog.create_table(&invalid, schema, false).await,
                catalog.alter_table(&id, vec![change], false).await,
            ] {
                let error = result.unwrap_err();
                assert!(
                    matches!(error, Error::ConfigInvalid { ref message }
                        if message.contains(key) && message.contains("dynamic option")),
                    "{error}"
                );
            }
            assert!(!catalog.table_exists(&invalid).await.unwrap());
            assert_eq!(catalog.get_table(&id).await.unwrap().schema().id(), 0);
        }
    }

    #[tokio::test]
    async fn test_stored_scan_selectors_block_routing() {
        use crate::catalog::LoadedTable;

        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();

        for (name, key, value) in [
            ("ice_i", "incremental-between", "1,5"),
            ("ice_f", "scan.file-creation-time-millis", "1"),
        ] {
            let schema = Schema::builder()
                .column(
                    "id",
                    crate::spec::DataType::Int(crate::spec::IntType::new()),
                )
                .option("type", "iceberg-table")
                .option(key, value)
                .build()
                .unwrap();
            let identifier = Identifier::new("db1", name);
            catalog
                .create_table(&identifier, schema, false)
                .await
                .unwrap();

            let err = catalog.load_table(&identifier).await.unwrap_err();
            assert!(matches!(err, Error::Unsupported { .. }), "{key}: {err:?}");
        }

        let schema = Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .option("type", "iceberg-table")
            .build()
            .unwrap();
        let identifier = Identifier::new("db1", "ice_plain");
        catalog
            .create_table(&identifier, schema, false)
            .await
            .unwrap();
        let routed = catalog.load_table(&identifier).await.unwrap();
        assert!(matches!(routed, LoadedTable::External(_)), "{routed:?}");
    }

    #[tokio::test]
    async fn test_routing_cannot_skip_the_read_guards() {
        use crate::catalog::LoadedTable;
        use crate::spec::CoreOptions;

        // The only constructor of the `Engine` variant, so a third-party
        // catalog cannot route past these guards either.
        for (key, value) in [
            ("query-auth.enabled", "true"),
            ("scan.version", "1"),
            ("incremental-between", "1,5"),
        ] {
            let options = HashMap::from([(key.to_string(), value.to_string())]);
            let err = LoadedTable::external(
                TableType::IcebergTable,
                &CoreOptions::new(&options),
                "db1.t",
            )
            .unwrap_err();
            assert!(matches!(err, Error::Unsupported { .. }), "{key}: {err:?}");
        }

        let options = HashMap::new();
        assert!(LoadedTable::external(
            TableType::IcebergTable,
            &CoreOptions::new(&options),
            "db1.t",
        )
        .is_ok());
    }

    #[tokio::test]
    async fn test_types_without_a_paimon_reader_fail_closed() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();

        let schema = Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .option("type", "lance-table")
            .build()
            .unwrap();
        let identifier = Identifier::new("db1", "lance_t");
        catalog
            .create_table(&identifier, schema, false)
            .await
            .unwrap();

        let err = catalog.get_table(&identifier).await.unwrap_err();
        assert!(matches!(err, Error::Unsupported { ref message }
            if message.contains("cannot be read as a Paimon table")));
    }

    #[tokio::test]
    async fn test_declared_engine_type_routes_and_fails_closed() {
        use crate::catalog::LoadedTable;

        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let schema = Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .option("type", "iceberg-table")
            .build()
            .unwrap();
        let identifier = Identifier::new("db1", "ice_t");
        catalog
            .create_table(&identifier, schema, false)
            .await
            .unwrap();

        let routed = catalog.load_table(&identifier).await.unwrap();
        assert!(
            matches!(routed, LoadedTable::External(ref e) if e.declared() == TableType::IcebergTable),
            "{routed:?}"
        );

        let err = catalog.get_table(&identifier).await.unwrap_err();
        assert!(
            matches!(err, Error::Unsupported { ref message }
                if message.contains("cannot be read as a Paimon table")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn test_table_operations() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();

        // create and list tables
        let schema = testing_schema();
        catalog
            .create_table(&Identifier::new("db1", "table1"), schema.clone(), false)
            .await
            .unwrap();
        catalog
            .create_table(&Identifier::new("db1", "table2"), schema, false)
            .await
            .unwrap();
        let tables = catalog.list_tables("db1").await.unwrap();
        assert_eq!(tables.len(), 2);
        assert!(tables.contains(&"table1".to_string()));
        assert!(tables.contains(&"table2".to_string()));

        // get_table and check schema
        let schema_with_name = Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .column(
                "name",
                crate::spec::DataType::VarChar(crate::spec::VarCharType::string_type()),
            )
            .build()
            .unwrap();
        catalog
            .create_table(&Identifier::new("db1", "table3"), schema_with_name, false)
            .await
            .unwrap();
        let table = catalog
            .get_table(&Identifier::new("db1", "table3"))
            .await
            .unwrap();
        let table_schema = table.schema();
        assert_eq!(table_schema.id(), 0);
        assert_eq!(table_schema.fields().len(), 2);

        // drop table
        catalog
            .drop_table(&Identifier::new("db1", "table1"), false)
            .await
            .unwrap();
        let tables = catalog.list_tables("db1").await.unwrap();
        assert_eq!(tables.len(), 2);
        assert!(!tables.contains(&"table1".to_string()));
    }

    #[tokio::test]
    async fn test_memory_table_existence_requires_schema() {
        let catalog = create_memory_catalog();
        let valid_table = Identifier::new("db1", "valid");
        let invalid_table = Identifier::new("db1", "invalid");
        let table_schema = TableSchema::new(1, &testing_schema());

        catalog
            .file_io()
            .new_output("memory:/warehouse/db1.db/valid/schema/schema-1")
            .unwrap()
            .write(Bytes::from(serde_json::to_string(&table_schema).unwrap()))
            .await
            .unwrap();
        catalog
            .file_io()
            .mkdirs("memory:/warehouse/db1.db/invalid")
            .await
            .unwrap();

        assert!(catalog.table_exists(&valid_table).await.unwrap());
        let table = catalog.get_table(&valid_table).await.unwrap();
        assert_eq!(table.schema().id(), 1);
        let tables = catalog.list_tables("db1").await.unwrap();
        assert!(tables.contains(&"valid".to_string()));
        assert!(!tables.contains(&"invalid".to_string()));

        assert!(!catalog.table_exists(&invalid_table).await.unwrap());
        let result = catalog.get_table(&invalid_table).await;
        assert!(matches!(result, Err(Error::TableNotExist { .. })));
    }

    #[tokio::test]
    async fn test_create_table_should_reject_path_traversal_object_name() {
        let (temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let escaped_path = temp_dir.path().join("table_escape");

        let result = catalog
            .create_table(
                &Identifier::new("db1", "../../table_escape"),
                testing_schema(),
                false,
            )
            .await;

        assert!(matches!(result, Err(Error::IdentifierInvalid { .. })));
        assert!(!escaped_path.exists());
    }

    #[tokio::test]
    async fn test_rename_table_should_reject_path_traversal_target_name() {
        let (temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let source = Identifier::new("db1", "source");
        catalog
            .create_table(&source, testing_schema(), false)
            .await
            .unwrap();
        let escaped_path = temp_dir.path().join("renamed_escape");

        let result = catalog
            .rename_table(
                &source,
                &Identifier::new("db1", "../../renamed_escape"),
                false,
            )
            .await;

        assert!(matches!(result, Err(Error::IdentifierInvalid { .. })));
        assert!(!escaped_path.exists());
        assert!(catalog.get_table(&source).await.is_ok());
    }

    #[tokio::test]
    async fn test_create_table_rejects_reserved_table_names() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();

        for name in [
            "events$branch_dev",
            "events$branch_main",
            "events$snapshots",
            "events$branch_dev$snapshots",
            "events$malformed$snapshots",
        ] {
            let identifier = Identifier::new("db1", name);
            let result = catalog
                .create_table(&identifier, testing_schema(), true)
                .await;
            assert!(
                matches!(result, Err(Error::IdentifierInvalid { .. })),
                "{result:?}"
            );
            assert!(!catalog.table_exists(&identifier).await.unwrap());
        }
    }

    #[tokio::test]
    async fn test_rename_table_rejects_reserved_table_names_at_destination() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let source = Identifier::new("db1", "events");
        catalog
            .create_table(&source, testing_schema(), false)
            .await
            .unwrap();

        for name in ["events$branch_dev", "events$snapshots"] {
            let destination = Identifier::new("db1", name);
            let result = catalog.rename_table(&source, &destination, true).await;
            assert!(
                matches!(result, Err(Error::IdentifierInvalid { .. })),
                "{result:?}"
            );
            assert!(!catalog.table_exists(&destination).await.unwrap());
            assert!(catalog.table_exists(&source).await.unwrap());
        }
    }

    #[tokio::test]
    async fn test_legacy_reserved_table_names_can_be_renamed_or_dropped() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let rename_source = Identifier::new("db1", "events$branch_dev");
        let drop_source = Identifier::new("db1", "events$snapshots");
        let schema = TableSchema::new(0, &testing_schema());
        for identifier in [&rename_source, &drop_source] {
            catalog
                .save_table_schema(&catalog.table_path(identifier), &schema)
                .await
                .unwrap();
        }

        let destination = Identifier::new("db1", "events_from_legacy");
        catalog
            .rename_table(&rename_source, &destination, false)
            .await
            .unwrap();
        catalog.drop_table(&drop_source, false).await.unwrap();
        assert!(catalog.get_table(&destination).await.is_ok());
        for identifier in [&rename_source, &drop_source] {
            assert!(!catalog.table_exists(identifier).await.unwrap());
        }
    }

    #[tokio::test]
    async fn test_list_partitions_default_table_not_found_errors() {
        let (_temp_dir, catalog) = create_test_catalog();
        let id = Identifier::new("nope_db", "nope_table");
        let result = catalog.list_partitions(&id).await;
        assert!(
            matches!(
                result,
                Err(Error::DatabaseNotExist { .. } | Error::TableNotExist { .. })
            ),
            "expected TableNotExist/DatabaseNotExist, got {result:?}"
        );
    }

    #[tokio::test]
    async fn test_list_partitions_default_empty_table_returns_empty() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let id = Identifier::new("db1", "t1");
        catalog
            .create_table(&id, testing_schema(), false)
            .await
            .unwrap();
        let parts = catalog.list_partitions(&id).await.unwrap();
        assert!(
            parts.is_empty(),
            "table without snapshots should yield no partitions"
        );
    }

    #[tokio::test]
    async fn catalog_drop_partitions_resolves_typed_and_default_values() {
        use arrow_array::{Int32Array, RecordBatch};

        let (_dir, catalog) = create_test_catalog();
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("pt", DataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .option("partition.default-name", "unknown")
            .build()
            .unwrap();
        let id = setup_table(&catalog, schema).await;
        let table = catalog.get_table(&id).await.unwrap();
        let builder = table.new_write_builder();
        let mut writer = builder.new_write().unwrap();
        let batch = RecordBatch::try_new(
            crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![Some(10), Some(20), None])),
            ],
        )
        .unwrap();
        writer.write_arrow_batch(&batch).await.unwrap();
        builder
            .new_commit()
            .commit(writer.prepare_commit().await.unwrap())
            .await
            .unwrap();
        let spec = |v: &str| HashMap::from([("pt".to_string(), v.to_string())]);
        assert!(catalog
            .drop_partitions(&id, vec![spec("10"), spec("invalid")])
            .await
            .is_err());
        assert_eq!(catalog.list_partitions(&id).await.unwrap().len(), 3);
        catalog
            .drop_partitions(&id, vec![spec("10"), spec("unknown"), spec("99")])
            .await
            .unwrap();
        let remaining = catalog.list_partitions(&id).await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].spec, spec("20"));
    }

    /// Mirrors Java `CatalogTestBase.testListPartitionsPaged`: the default impl
    /// returns the same full result regardless of `max_results` / `page_token`.
    #[tokio::test]
    async fn test_list_partitions_paged_default_ignores_max_and_token() {
        let (_temp_dir, catalog) = create_test_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let id = Identifier::new("db1", "t1");
        catalog
            .create_table(&id, testing_schema(), false)
            .await
            .unwrap();
        for (max_results, page_token) in [
            (None, None),
            (Some(2), None),
            (Some(2), Some("dt=20250101")),
            (Some(8), None),
            (Some(8), Some("dt=20250101")),
        ] {
            let page = catalog
                .list_partitions_paged(&id, max_results, page_token)
                .await
                .unwrap();
            assert!(
                page.elements.is_empty(),
                "empty table → empty page for max_results={max_results:?}, page_token={page_token:?}"
            );
            assert!(
                page.next_page_token.is_none(),
                "default impl never paginates"
            );
        }
    }

    use crate::spec::{
        ColumnMove, DataField, DataType, IntType, RowType, SchemaChange, VarCharType,
    };

    /// Two-column table (id INT, name VARCHAR) used by the alter-table tests.
    fn two_column_schema() -> Schema {
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .build()
            .unwrap()
    }

    async fn setup_table(catalog: &FileSystemCatalog, schema: Schema) -> Identifier {
        catalog
            .create_database("db", false, HashMap::new())
            .await
            .unwrap();
        let id = Identifier::new("db", "t");
        catalog.create_table(&id, schema, false).await.unwrap();
        id
    }

    #[tokio::test]
    async fn test_legacy_schema_reset_format_survives_reload_and_write() {
        use arrow_array::{Int32Array, RecordBatch};
        use futures::TryStreamExt;

        async fn append(table: &Table, value: i32) {
            let builder = table.new_write_builder();
            let mut write = builder.new_write().unwrap();
            let batch = RecordBatch::try_new(
                crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
                vec![Arc::new(Int32Array::from(vec![value]))],
            )
            .unwrap();
            write.write_arrow_batch(&batch).await.unwrap();
            let messages = write.prepare_commit().await.unwrap();
            builder.new_commit().commit(messages).await.unwrap();
        }

        for version in [1, 2] {
            let (temp_dir, catalog) = create_test_catalog();
            let identifier = setup_table(&catalog, testing_schema()).await;
            let created = catalog.get_table(&identifier).await.unwrap();
            let schema_path = created.schema_manager().schema_path(0);
            let mut stored = serde_json::to_value(created.schema()).unwrap();
            stored["version"] = serde_json::json!(version);
            stored["options"]["file.format"] = serde_json::json!("parquet");
            if version == 1 {
                // The legacy default is a fixed bucket, which needs a routing key.
                stored["options"]["bucket-key"] = serde_json::json!("id");
            }
            let legacy_json = serde_json::to_vec(&stored).unwrap();
            catalog
                .file_io()
                .new_output(&schema_path)
                .unwrap()
                .write(Bytes::from(legacy_json.clone()))
                .await
                .unwrap();

            let legacy = catalog.get_table(&identifier).await.unwrap();
            assert_eq!(legacy.schema().version(), version);
            append(&legacy, 1).await;
            catalog
                .alter_table(
                    &identifier,
                    vec![SchemaChange::remove_option("file.format".into())],
                    false,
                )
                .await
                .unwrap();

            // A new catalog must read the persisted definition, not an in-memory copy.
            let mut options = Options::new();
            options.set(CatalogOptions::WAREHOUSE, temp_dir.path().to_string_lossy());
            let fresh = FileSystemCatalog::new(options).unwrap();
            let reloaded = fresh.get_table(&identifier).await.unwrap();
            assert_eq!(reloaded.schema().core_options().file_format(), "parquet");
            append(&reloaded, 2).await;

            let builder = reloaded.new_read_builder();
            let plan = builder.new_scan().plan().await.unwrap();
            let batches = builder
                .new_read()
                .unwrap()
                .to_arrow(plan.splits())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let mut values: Vec<i32> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect();
            values.sort_unstable();
            assert_eq!(values, vec![1, 2]);
            assert_eq!(reloaded.schema().id(), 1);
            assert_eq!(reloaded.schema().version(), TableSchema::CURRENT_VERSION);
            assert!(!reloaded.schema().options().contains_key("file.format"));
            assert_eq!(
                reloaded.schema().core_options().bucket(),
                legacy.schema().core_options().bucket()
            );
            // Evolution must not rewrite historical schema files or handles.
            assert_eq!(legacy.schema().version(), version);
            assert_eq!(
                fresh
                    .file_io()
                    .new_input(&schema_path)
                    .unwrap()
                    .read()
                    .await
                    .unwrap()
                    .as_ref(),
                legacy_json.as_slice()
            );
        }
    }

    #[tokio::test]
    async fn format_table_writes_with_a_stored_timestamp_default_with_offset() {
        use crate::spec::LocalZonedTimestampType;
        use arrow_array::{RecordBatch, TimestampMillisecondArray};
        use futures::TryStreamExt;

        let catalog = create_memory_catalog();
        let schema = Schema::builder()
            .column(
                "event_time",
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
            )
            .option("type", "format-table")
            .option("file.format", "parquet")
            .option(
                crate::spec::DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL_OPTION,
                "false",
            )
            .build()
            .unwrap();
        let id = setup_table(&catalog, schema).await;
        let created = catalog.get_table(&id).await.unwrap();
        let mut legacy_schema = serde_json::to_value(created.schema()).unwrap();
        let default = "'2026-01-02T00:00:00+08:00'";
        legacy_schema["fields"][0]["defaultValue"] = serde_json::json!(default);
        catalog
            .file_io()
            .new_output(&created.schema_manager().schema_path(0))
            .unwrap()
            .write(Bytes::from(serde_json::to_vec(&legacy_schema).unwrap()))
            .await
            .unwrap();

        let table = catalog.get_table(&id).await.unwrap();
        assert_eq!(table.schema().fields()[0].default_value(), Some(default));
        let batch = RecordBatch::try_new(
            crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
            vec![Arc::new(
                TimestampMillisecondArray::from(vec![None]).with_timezone("UTC"),
            )],
        )
        .unwrap();
        let builder = table.new_write_builder();
        let mut writer = builder.new_write().unwrap();
        writer.write_arrow_batch(&batch).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        builder.new_commit().commit(messages).await.unwrap();
        writer.close().await;

        let reader = table.new_read_builder();
        let plan = reader.new_scan().plan().await.unwrap();
        let batches = reader
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let actual = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        let expected = chrono::DateTime::parse_from_rfc3339("2026-01-01T16:00:00Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            actual,
            &TimestampMillisecondArray::from(vec![expected]).with_timezone("UTC")
        );

        let nullable_type = table.schema().fields()[0].data_type();
        let non_nullable_type = nullable_type.copy_with_nullable(false).unwrap();
        // Java rechecks stored defaults for every UpdateColumnType, even
        // when only nullability changes. Explicit nullability edits still work.
        for target in [nullable_type, &non_nullable_type] {
            assert!(catalog
                .alter_table(
                    &id,
                    vec![SchemaChange::update_column_type(
                        "event_time".into(),
                        target.clone()
                    )],
                    false,
                )
                .await
                .is_err());
            assert_eq!(catalog.get_table(&id).await.unwrap().schema().id(), 0);
        }
        catalog
            .alter_table(
                &id,
                vec![
                    SchemaChange::update_column_nullability("event_time".into(), false),
                    SchemaChange::update_comment(Some("retain the stored default".into())),
                ],
                false,
            )
            .await
            .unwrap();
        let changed = catalog.get_table(&id).await.unwrap();
        let field = &changed.schema().fields()[0];
        assert_eq!(changed.schema().id(), 1);
        assert_eq!(field.data_type(), &non_nullable_type);
        assert_eq!(field.default_value(), Some(default));
        changed.new_write_builder().new_write().unwrap();
    }

    #[tokio::test]
    async fn format_table_create_and_alter_validate_defaults_before_publication() {
        use crate::spec::{BigIntType, BooleanType, DoubleType, LocalZonedTimestampType, TimeType};

        let bigint = DataType::BigInt(BigIntType::new());
        let int = DataType::Int(IntType::new());
        let string = DataType::VarChar(VarCharType::string_type());
        let boolean = DataType::Boolean(BooleanType::new());
        let double = DataType::Double(DoubleType::new());
        let timestamp = DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap());
        let time = DataType::Time(TimeType::new(3).unwrap());
        for (source, target, default, valid) in [
            (&bigint, &int, "2147483648", false),
            (&bigint, &int, "-2147483649", false),
            (&bigint, &int, "'2147483648'", false),
            (&bigint, &int, "2147483647", true),
            (&bigint, &int, "'2147483647'", true),
            (&bigint, &int, "'42.9'", true),
            (&string, &boolean, "'on'", false),
            (&string, &boolean, "'YES'", true),
            (&string, &double, "'0x1.8p1'", true),
            (&string, &double, "'inf'", false),
            (&string, &timestamp, "'2026-01-02T00:00:00+08:00'", false),
            (&string, &time, "'00:00:00.0005'", true),
            (&string, &time, "'00:00:00.001'", true),
        ] {
            let catalog = create_memory_catalog();
            let schema = |data_type| {
                Schema::builder()
                    .field(
                        DataField::new(0, "value".into(), data_type)
                            .with_default_value(Some(default.into())),
                    )
                    .option("type", "format-table")
                    .option("file.format", "parquet")
                    .build()
                    .unwrap()
            };
            let id = setup_table(&catalog, schema(source.clone())).await;
            let new_id = Identifier::new(id.database(), "new_table");
            let create = catalog
                .create_table(&new_id, schema(target.clone()), false)
                .await;
            let original = catalog.get_table(&id).await.unwrap();
            original.new_write_builder().new_write().unwrap();
            let manager = SchemaManager::new(catalog.file_io.clone(), catalog.table_path(&id));
            let result = catalog
                .alter_table(
                    &id,
                    vec![SchemaChange::update_column_type(
                        "value".into(),
                        target.clone(),
                    )],
                    false,
                )
                .await;
            let current = catalog.get_table(&id).await.unwrap();
            if valid {
                create.unwrap();
                result.unwrap();
                assert_eq!(manager.list_all_ids().await.unwrap(), vec![0, 1]);
                assert_eq!(current.schema().id(), 1);
                assert_eq!(current.schema().fields()[0].data_type(), target);
                assert_eq!(current.schema().fields()[0].default_value(), Some(default));
            } else {
                assert!(
                    matches!(create, Err(Error::DataInvalid { .. })),
                    "{target} DEFAULT {default}: {create:?}"
                );
                assert!(matches!(
                    catalog.get_table(&new_id).await,
                    Err(Error::TableNotExist { .. })
                ));
                assert!(
                    matches!(result, Err(Error::DataInvalid { message, .. }) if message.contains("Unsupported default value")),
                    "default {default} must be rejected before schema publication"
                );
                assert_eq!(manager.list_all_ids().await.unwrap(), vec![0]);
                assert_eq!(current.schema(), original.schema());
            }
            current.new_write_builder().new_write().unwrap();
        }
    }

    #[tokio::test]
    async fn writers_apply_java_defaults_after_alter() {
        use arrow_array::{Int32Array, RecordBatch, Time32MillisecondArray};
        use futures::TryStreamExt;

        let int = DataType::Int(IntType::new());
        let time = DataType::Time(crate::spec::TimeType::new(3).unwrap());
        for (table_type, source, target, literal, input, expected) in [
            (
                "table",
                DataType::BigInt(crate::spec::BigIntType::new()),
                int,
                "42",
                Arc::new(Int32Array::from(vec![None, Some(7)])) as arrow_array::ArrayRef,
                Arc::new(Int32Array::from(vec![42, 7])) as arrow_array::ArrayRef,
            ),
            (
                "format-table",
                DataType::VarChar(VarCharType::string_type()),
                time,
                "'00:00:00.0005'",
                Arc::new(Time32MillisecondArray::from(vec![None, Some(7)])),
                Arc::new(Time32MillisecondArray::from(vec![1, 7])),
            ),
        ] {
            let catalog = create_memory_catalog();
            let creation = Schema::builder()
                .field(
                    DataField::new(0, "value".into(), source)
                        .with_default_value(Some(literal.into())),
                )
                .option("type", table_type)
                .option("file.format", "parquet")
                .option("write-only", "true")
                .build()
                .unwrap();
            let id = setup_table(&catalog, creation).await;
            catalog
                .alter_table(
                    &id,
                    vec![SchemaChange::update_column_type("value".into(), target)],
                    false,
                )
                .await
                .unwrap();
            let table = catalog.get_table(&id).await.unwrap();
            assert_eq!(table.schema().id(), 1);
            assert_eq!(table.schema().fields()[0].default_value(), Some(literal));
            let batch = RecordBatch::try_new(
                crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
                vec![input],
            )
            .unwrap();
            let builder = table.new_write_builder();
            let mut writer = builder.new_write().unwrap();
            writer.write_arrow_batch(&batch).await.unwrap();
            let messages = writer.prepare_commit().await.unwrap();
            builder.new_commit().commit(messages).await.unwrap();
            writer.close().await;

            let reader = table.new_read_builder();
            let plan = reader.new_scan().plan().await.unwrap();
            let batches = reader
                .new_read()
                .unwrap()
                .to_arrow(plan.splits())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].column(0).as_ref(), expected.as_ref());
        }
    }

    #[tokio::test]
    async fn native_defaults_route_projected_writes_to_the_default_partition() {
        use arrow_array::{Int32Array, RecordBatch};

        let catalog = create_memory_catalog();
        let int = DataType::Int(IntType::new());
        let schema = Schema::builder()
            .column("id", int.clone())
            .field(DataField::new(1, "pt".into(), int).with_default_value(Some("42".into())))
            .partition_keys(["pt"])
            .option("bucket", "1")
            .option("bucket-key", "id")
            .build()
            .unwrap();
        let id = setup_table(&catalog, schema).await;
        let table = catalog.get_table(&id).await.unwrap();
        let schema = crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![None])),
            ],
        )
        .unwrap();
        for bucket in [None, Some(0)] {
            let builder = table.new_write_builder();
            let mut writer = builder.new_write().unwrap();
            writer.with_write_type(vec!["id".into()]).unwrap();
            writer
                .write_arrow(std::slice::from_ref(&batch), bucket)
                .await
                .unwrap();
            let messages = writer.prepare_commit().await.unwrap();
            assert_eq!(messages.len(), 1);
            let partition =
                crate::spec::BinaryRow::from_serialized_bytes(&messages[0].partition).unwrap();
            assert_eq!(partition.get_int(0).unwrap(), 42);
            assert_eq!(messages[0].bucket, 0);
            assert_eq!(messages[0].new_files[0].write_cols, Some(vec!["id".into()]));
            builder.new_commit().commit(messages).await.unwrap();
            writer.close().await;
        }
    }

    #[tokio::test]
    async fn create_rejects_unchecked_generated_columns_before_publication() {
        let catalog = create_memory_catalog();
        catalog
            .create_database("db", false, HashMap::new())
            .await
            .unwrap();
        for (name, table_type, generated_type) in [
            (
                "mismatched",
                "table",
                DataType::VarChar(VarCharType::string_type()),
            ),
            ("matching", "table", DataType::Int(IntType::new())),
            ("format", "format-table", DataType::Int(IntType::new())),
            ("object", "object-table", DataType::Int(IntType::new())),
        ] {
            let id = Identifier::new("db", name);
            let manager = SchemaManager::new(catalog.file_io.clone(), catalog.table_path(&id));
            let schema = Schema::builder()
                .column("source", DataType::Int(IntType::new()))
                .field(
                    DataField::new(1, "generated".into(), generated_type)
                        .with_generation_expression(Some("source".into())),
                )
                .option("type", table_type)
                .build()
                .unwrap();
            for ignore_if_exists in [false, true] {
                assert!(matches!(
                    catalog.create_table(&id, schema.clone(), ignore_if_exists).await,
                    Err(Error::Unsupported { message }) if message.contains("generated")
                ));
                assert!(manager.list_all_ids().await.unwrap().is_empty());
            }
            assert!(matches!(
                catalog.get_table(&id).await,
                Err(Error::TableNotExist { .. })
            ));
            catalog
                .create_table(&id, testing_schema(), false)
                .await
                .unwrap();
            catalog.create_table(&id, schema, true).await.unwrap();
            assert_eq!(manager.list_all_ids().await.unwrap(), [0]);
        }
    }

    #[tokio::test]
    async fn invalid_generated_column_changes_do_not_publish_schema() {
        let ordinary = Schema::builder()
            .column("source", DataType::VarChar(VarCharType::string_type()))
            .build()
            .unwrap();
        let generated = DataField::new(
            1,
            "generated".into(),
            DataType::VarChar(VarCharType::string_type()),
        )
        .with_generation_expression(Some("UPPER(source)".into()));
        let with_generated = Schema::builder()
            .field(ordinary.fields()[0].clone())
            .field(generated.clone())
            .build()
            .unwrap();
        for (schema, change, message) in [
            (
                ordinary,
                SchemaChange::add_column(
                    "nested".into(),
                    DataType::Row(RowType::new(vec![generated])),
                ),
                "Generated columns must be top-level columns",
            ),
            (
                with_generated,
                SchemaChange::set_option("rowkind.field".into(), "generated".into()),
                "cannot be used as rowkind.field",
            ),
        ] {
            let catalog = create_memory_catalog();
            let id = Identifier::new("db", "existing");
            catalog
                .create_database("db", false, HashMap::new())
                .await
                .unwrap();
            catalog
                .save_table_schema(&catalog.table_path(&id), &TableSchema::new(0, &schema))
                .await
                .unwrap();
            let original = catalog.get_table(&id).await.unwrap();
            let manager = SchemaManager::new(catalog.file_io.clone(), catalog.table_path(&id));
            let error = catalog
                .alter_table(
                    &id,
                    vec![
                        SchemaChange::set_option("test.option".into(), "uncommitted".into()),
                        change,
                    ],
                    false,
                )
                .await
                .unwrap_err();
            assert!(
                matches!(&error, Error::ConfigInvalid { message: actual } if actual.contains(message)),
                "{error:?}"
            );
            assert_eq!(manager.list_all_ids().await.unwrap(), vec![0]);
            assert_eq!(
                catalog.get_table(&id).await.unwrap().schema(),
                original.schema()
            );
        }
    }

    #[tokio::test]
    async fn generated_columns_survive_catalog_evolution_and_reads() {
        use arrow_array::{Date32Array, Int32Array, RecordBatch};
        use futures::TryStreamExt;

        let catalog = create_memory_catalog();
        catalog
            .create_database("db", false, HashMap::new())
            .await
            .unwrap();
        let id = Identifier::new("db", "generated");
        let table_path = catalog.table_path(&id);
        catalog
            .file_io
            .mkdirs(&catalog.schema_dir_path(&table_path))
            .await
            .unwrap();
        catalog
            .file_io
            .new_output(&catalog.schema_file_path(&table_path, 0))
            .unwrap()
            .write(Bytes::from_static(include_bytes!(
                "../../tests/fixtures/generated_column_schema.json"
            )))
            .await
            .unwrap();
        let original = catalog.get_table(&id).await.unwrap();
        let manager = SchemaManager::new(catalog.file_io.clone(), table_path);
        assert_eq!(
            original.schema().fields()[1].generation_expression(),
            Some("YEAR(event_time)")
        );

        for name in ["event_year", "event_time"] {
            for changes in [
                vec![SchemaChange::rename_column(name.into(), "renamed".into())],
                vec![SchemaChange::drop_column(name.into())],
                vec![SchemaChange::update_column_type(
                    name.into(),
                    DataType::VarChar(VarCharType::string_type()),
                )],
                vec![SchemaChange::update_column_nullability(name.into(), false)],
                vec![
                    SchemaChange::drop_column(name.into()),
                    SchemaChange::add_column(name.into(), DataType::Int(IntType::new())),
                ],
            ] {
                let mut changes_with_option = vec![SchemaChange::set_option(
                    "test.option".into(),
                    "unpublished".into(),
                )];
                changes_with_option.extend(changes.clone());
                let error = catalog
                    .alter_table(&id, changes_with_option, false)
                    .await
                    .unwrap_err();
                assert!(
                    matches!(error, Error::Unsupported { ref message } if message.contains("generated column")),
                    "{changes:?}: {error}"
                );
                assert_eq!(manager.list_all_ids().await.unwrap(), vec![0]);
                assert_eq!(
                    catalog.get_table(&id).await.unwrap().schema(),
                    original.schema()
                );
            }
        }

        let batch = RecordBatch::try_new(
            crate::arrow::build_target_arrow_schema(original.schema().fields()).unwrap(),
            vec![
                Arc::new(Date32Array::from(vec![0, 1])),
                Arc::new(Int32Array::from(vec![Some(1900), None])),
                Arc::new(Int32Array::from(vec![7, 8])),
            ],
        )
        .unwrap();
        let builder = original.new_write_builder();
        let mut writer = builder.new_write().unwrap();
        writer.write_arrow_batch(&batch).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        builder.new_commit().commit(messages).await.unwrap();
        writer.close().await;

        catalog
            .alter_table(
                &id,
                vec![
                    SchemaChange::set_option("test.option".into(), "retained".into()),
                    SchemaChange::set_option("temporary.option".into(), "removed".into()),
                    SchemaChange::remove_option("temporary.option".into()),
                    SchemaChange::update_comment(Some("updated table".into())),
                    SchemaChange::update_column_comment("event_year".into(), "stored year".into()),
                    SchemaChange::update_column_position(ColumnMove::move_first(
                        "event_year".into(),
                    )),
                    SchemaChange::rename_column("event_time".into(), "temporary".into()),
                    SchemaChange::rename_column("temporary".into(), "event_time".into()),
                    SchemaChange::update_column_type(
                        "event_year".into(),
                        DataType::Int(IntType::new()),
                    ),
                    SchemaChange::update_column_nullability("event_year".into(), true),
                    SchemaChange::rename_column("note".into(), "renamed_note".into()),
                    SchemaChange::update_column_type(
                        "renamed_note".into(),
                        DataType::BigInt(crate::spec::BigIntType::new()),
                    ),
                    SchemaChange::drop_column("renamed_note".into()),
                    SchemaChange::add_column("note".into(), DataType::Int(IntType::new())),
                ],
                false,
            )
            .await
            .unwrap();

        let table = catalog.get_table(&id).await.unwrap();
        assert_eq!(manager.list_all_ids().await.unwrap(), vec![0, 1]);
        assert_eq!(
            table.schema().fields()[0].generation_expression(),
            Some("YEAR(event_time)")
        );
        assert_eq!(
            table.schema().fields()[0].description(),
            Some("stored year")
        );
        assert_eq!(table.schema().comment(), Some("updated table"));
        assert_eq!(table.schema().options()["test.option"], "retained");
        assert!(!table.schema().options().contains_key("temporary.option"));
        let json: serde_json::Value = serde_json::from_slice(
            &catalog
                .file_io
                .new_input(&manager.schema_path(1))
                .unwrap()
                .read()
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            json["fields"][0]["generationExpression"],
            "YEAR(event_time)"
        );
        assert!(json["fields"][1].get("generationExpression").is_none());
        assert!(json["fields"][2].get("generationExpression").is_none());

        let mut reader = table.new_read_builder();
        reader.with_projection(&["event_year"]).unwrap();
        let plan = reader.new_scan().plan().await.unwrap();
        let batches: Vec<RecordBatch> = reader
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut years = Vec::new();
        for batch in batches {
            let schema = batch.schema();
            let field = schema.field(0);
            assert_eq!(field.name(), "event_year");
            assert_eq!(
                field
                    .metadata()
                    .get("paimon:generationExpression")
                    .map(String::as_str),
                Some("YEAR(event_time)")
            );
            years.extend(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .iter(),
            );
        }
        years.sort_unstable();
        assert_eq!(years, vec![None, Some(1900)]);
    }

    #[tokio::test]
    async fn test_alter_table_column_changes() {
        let (_tmp, catalog) = create_test_catalog();
        let id = setup_table(&catalog, two_column_schema()).await;

        // Add a column at the end; it must take highest_field_id + 1.
        catalog
            .alter_table(
                &id,
                vec![SchemaChange::add_column(
                    "age".to_string(),
                    DataType::Int(IntType::new()),
                )],
                false,
            )
            .await
            .unwrap();
        let ts = catalog.get_table(&id).await.unwrap();
        let ts = ts.schema();
        let names: Vec<&str> = ts.fields().iter().map(|f| f.name()).collect();
        assert_eq!(names, vec!["id", "name", "age"]);
        let age = ts.fields().iter().find(|f| f.name() == "age").unwrap();
        assert_eq!(age.id(), 2, "new column gets highest_field_id + 1");
        assert_eq!(ts.id(), 1, "schema version bumped");

        // Add a column moved to the front.
        catalog
            .alter_table(
                &id,
                vec![SchemaChange::add_column_with_description_and_column_move(
                    "rowkey".to_string(),
                    DataType::Int(IntType::new()),
                    "primary".to_string(),
                    ColumnMove::move_first("rowkey".to_string()),
                )],
                false,
            )
            .await
            .unwrap();
        let ts = catalog.get_table(&id).await.unwrap();
        let ts = ts.schema();
        assert_eq!(ts.fields()[0].name(), "rowkey");
        assert_eq!(ts.fields()[0].description(), Some("primary"));

        // Converting nullable `id` to NOT NULL below is rejected by default;
        // allow it explicitly. The flag is read from the pre-alter options, so
        // it must be set in a separate alter.
        catalog
            .alter_table(
                &id,
                vec![SchemaChange::set_option(
                    "alter-column-null-to-not-null.disabled".to_string(),
                    "false".to_string(),
                )],
                false,
            )
            .await
            .unwrap();

        // Rename, update comment, update type, update nullability, drop.
        catalog
            .alter_table(
                &id,
                vec![
                    SchemaChange::rename_column("name".to_string(), "full_name".to_string()),
                    SchemaChange::update_column_comment("id".to_string(), "the id".to_string()),
                    SchemaChange::update_column_type(
                        "age".to_string(),
                        DataType::BigInt(crate::spec::BigIntType::new()),
                    ),
                    SchemaChange::update_column_nullability("id".to_string(), false),
                    SchemaChange::drop_column("rowkey".to_string()),
                ],
                false,
            )
            .await
            .unwrap();
        let ts = catalog.get_table(&id).await.unwrap();
        let ts = ts.schema();
        let names: Vec<&str> = ts.fields().iter().map(|f| f.name()).collect();
        assert_eq!(names, vec!["id", "full_name", "age"]);
        let id_field = ts.fields().iter().find(|f| f.name() == "id").unwrap();
        assert_eq!(id_field.description(), Some("the id"));
        assert!(!id_field.data_type().is_nullable());
        let age_field = ts.fields().iter().find(|f| f.name() == "age").unwrap();
        assert!(matches!(age_field.data_type(), DataType::BigInt(_)));
    }

    #[tokio::test]
    async fn test_alter_table_reposition_column() {
        let (_tmp, catalog) = create_test_catalog();
        let id = setup_table(&catalog, two_column_schema()).await;

        // Move `name` before `id`.
        catalog
            .alter_table(
                &id,
                vec![SchemaChange::update_column_position(
                    ColumnMove::move_first("name".to_string()),
                )],
                false,
            )
            .await
            .unwrap();
        let ts = catalog.get_table(&id).await.unwrap();
        let names: Vec<&str> = ts.schema().fields().iter().map(|f| f.name()).collect();
        assert_eq!(names, vec!["name", "id"]);
    }

    #[tokio::test]
    async fn test_alter_table_errors() {
        let (_tmp, catalog) = create_test_catalog();
        let id = setup_table(&catalog, two_column_schema()).await;

        // Add a duplicate column -> ColumnAlreadyExist.
        let err = catalog
            .alter_table(
                &id,
                vec![SchemaChange::add_column(
                    "name".to_string(),
                    DataType::Int(IntType::new()),
                )],
                false,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::ColumnAlreadyExist { .. }),
            "got {err:?}"
        );

        // Drop a missing column -> ColumnNotExist.
        let err = catalog
            .alter_table(
                &id,
                vec![SchemaChange::drop_column("ghost".to_string())],
                false,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ColumnNotExist { .. }), "got {err:?}");

        // Altering a missing table: ignored vs error.
        let missing = Identifier::new("db", "nope");
        catalog
            .alter_table(
                &missing,
                vec![SchemaChange::update_column_comment(
                    "id".to_string(),
                    "x".to_string(),
                )],
                true,
            )
            .await
            .unwrap();
        let err = catalog
            .alter_table(
                &missing,
                vec![SchemaChange::update_column_comment(
                    "id".to_string(),
                    "x".to_string(),
                )],
                false,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::TableNotExist { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn test_alter_table_drop_primary_key_column_rejected() {
        let (_tmp, catalog) = create_test_catalog();
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .build()
            .unwrap();
        let id = setup_table(&catalog, schema).await;

        let err = catalog
            .alter_table(
                &id,
                vec![SchemaChange::drop_column("id".to_string())],
                false,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Unsupported { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn test_alter_table_add_not_null_column_rejected() {
        let (_tmp, catalog) = create_test_catalog();
        let id = setup_table(&catalog, two_column_schema()).await;

        let err = catalog
            .alter_table(
                &id,
                vec![SchemaChange::add_column(
                    "age".to_string(),
                    DataType::Int(IntType::with_nullable(false)),
                )],
                false,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("cannot specify NOT NULL"),
            "got {err:?}"
        );
    }

    /// Collect the IDs of all fields nested inside row types.
    fn nested_row_field_ids(data_type: &DataType, ids: &mut Vec<i32>) {
        if let DataType::Row(row) = data_type {
            for f in row.fields() {
                ids.push(f.id());
                nested_row_field_ids(f.data_type(), ids);
            }
        }
    }

    #[tokio::test]
    async fn nested_add_rejects_duplicate_row_names_before_publication() {
        let catalog = create_memory_catalog();
        let schema = Schema::builder()
            .column(
                "v",
                DataType::Row(RowType::new(vec![DataField::new(
                    1,
                    "n".into(),
                    DataType::Int(IntType::new()),
                )])),
            )
            .build()
            .unwrap();
        let id = setup_table(&catalog, schema).await;
        let change: SchemaChange = serde_json::from_value(serde_json::json!({
            "action": "addColumn",
            "fieldNames": ["v", "child"],
            "dataType": {"type": "ROW", "fields": [
                {"id": 0, "name": "x", "type": "INT"},
                {"id": 1, "name": "x", "type": "STRING"}
            ]}
        }))
        .unwrap();
        let result = catalog.alter_table(&id, vec![change], false).await;
        assert!(
            matches!(result, Err(crate::Error::ConfigInvalid { message }) if message.contains("Duplicate field name 'x'"))
        );
        assert_eq!(catalog.get_table(&id).await.unwrap().schema().id(), 0);
    }

    #[tokio::test]
    async fn test_alter_table_add_nested_column_reassigns_field_ids() {
        let (_tmp, catalog) = create_test_catalog();
        // Existing columns take IDs 0 and 1.
        let id = setup_table(&catalog, two_column_schema()).await;

        // Nested field IDs as requested by the caller deliberately collide
        // with the existing columns; they must all be reassigned.
        let nested = DataType::Row(RowType::new(vec![
            DataField::new(0, "a".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "b".to_string(),
                DataType::Row(RowType::new(vec![DataField::new(
                    2,
                    "c".to_string(),
                    DataType::Int(IntType::new()),
                )])),
            ),
        ]));
        catalog
            .alter_table(
                &id,
                vec![SchemaChange::add_column("s".to_string(), nested)],
                false,
            )
            .await
            .unwrap();

        let table = catalog.get_table(&id).await.unwrap();
        let ts = table.schema();
        let s = ts.fields().iter().find(|f| f.name() == "s").unwrap();
        assert_eq!(s.id(), 2, "top-level column takes highest_field_id + 1");
        let mut ids = Vec::new();
        nested_row_field_ids(s.data_type(), &mut ids);
        ids.sort_unstable();
        assert_eq!(ids, vec![3, 4, 5], "nested IDs are fresh and unique");
        assert_eq!(ts.highest_field_id(), 5);
    }

    #[tokio::test]
    async fn test_alter_table_drop_all_columns_rejected() {
        let (_tmp, catalog) = create_test_catalog();
        let id = setup_table(&catalog, two_column_schema()).await;

        let err = catalog
            .alter_table(
                &id,
                vec![
                    SchemaChange::drop_column("id".to_string()),
                    SchemaChange::drop_column("name".to_string()),
                ],
                false,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Cannot drop all fields"),
            "got {err:?}"
        );
    }

    /// Partitioned primary-key table: dt VARCHAR (partition), id INT, v INT,
    /// primary key (dt, id).
    fn partitioned_pk_schema() -> Schema {
        Schema::builder()
            .column("dt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .column("v", DataType::Int(IntType::new()))
            .partition_keys(["dt"])
            .primary_key(["dt", "id"])
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_alter_table_key_column_guards() {
        let (_tmp, catalog) = create_test_catalog();
        let id = setup_table(&catalog, partitioned_pk_schema()).await;

        // Renaming a partition column is rejected.
        let err = catalog
            .alter_table(
                &id,
                vec![SchemaChange::rename_column(
                    "dt".to_string(),
                    "day".to_string(),
                )],
                false,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Cannot rename partition column"),
            "got {err:?}"
        );

        // Updating the type of a partition column is rejected.
        let err = catalog
            .alter_table(
                &id,
                vec![SchemaChange::update_column_type(
                    "dt".to_string(),
                    DataType::VarChar(VarCharType::string_type()),
                )],
                false,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Cannot update partition column"),
            "got {err:?}"
        );

        // Updating the type of a primary key column is rejected.
        let err = catalog
            .alter_table(
                &id,
                vec![SchemaChange::update_column_type(
                    "id".to_string(),
                    DataType::BigInt(crate::spec::BigIntType::new()),
                )],
                false,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Cannot update primary key"),
            "got {err:?}"
        );

        // Making a primary key column nullable is rejected ...
        let err = catalog
            .alter_table(
                &id,
                vec![SchemaChange::update_column_nullability(
                    "id".to_string(),
                    true,
                )],
                false,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Cannot change nullability of primary key"),
            "got {err:?}"
        );

        // ... while NOT NULL stays allowed (it is already non-nullable).
        catalog
            .alter_table(
                &id,
                vec![SchemaChange::update_column_nullability(
                    "id".to_string(),
                    false,
                )],
                false,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn alter_table_rejects_rebinding_a_primary_key_to_a_reused_alias() {
        let catalog = create_memory_catalog();
        let schema = Schema::builder()
            .column("k", DataType::Int(IntType::new()))
            .column("v", DataType::Int(IntType::new()))
            .primary_key(["k"])
            .option("bucket", "1")
            .build()
            .unwrap();
        let id = setup_table(&catalog, schema).await;
        let before = catalog.get_table(&id).await.unwrap();
        let changes = vec![
            SchemaChange::rename_column("k".into(), "tmp".into()),
            SchemaChange::rename_column("tmp".into(), "renamed_k".into()),
            SchemaChange::rename_column("v".into(), "tmp".into()),
        ];
        assert!(matches!(
            catalog.alter_table(&id, changes, false).await,
            Err(Error::ConfigInvalid { .. })
        ));
        assert_eq!(
            catalog.get_table(&id).await.unwrap().schema(),
            before.schema()
        );
    }

    #[tokio::test]
    async fn test_alter_table_rename_primary_key_column_propagates() {
        let (_tmp, catalog) = create_test_catalog();
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .column("v", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket-key", "id")
            .option("sequence.field", "v")
            .build()
            .unwrap();
        let id = setup_table(&catalog, schema).await;

        catalog
            .alter_table(
                &id,
                vec![
                    SchemaChange::rename_column("id".to_string(), "user_id".to_string()),
                    SchemaChange::rename_column("v".to_string(), "ver".to_string()),
                ],
                false,
            )
            .await
            .unwrap();

        let table = catalog.get_table(&id).await.unwrap();
        let ts = table.schema();
        assert_eq!(ts.primary_keys(), ["user_id".to_string()]);
        assert_eq!(
            ts.options().get("bucket-key").map(String::as_str),
            Some("user_id")
        );
        assert_eq!(
            ts.options().get("sequence.field").map(String::as_str),
            Some("ver")
        );
    }
}

/// Tag-cleanup coverage that must also run on Windows. Uses the in-memory
/// warehouse so it is not blocked by the local-fs directory listing skip above.
#[cfg(test)]
mod delete_expired_tag_tests {
    use super::*;
    use crate::spec::{CommitKind, Snapshot};
    use crate::table::SnapshotManager;
    use std::collections::HashMap;

    fn create_memory_catalog() -> FileSystemCatalog {
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, "memory:/warehouse-tag-cleanup");
        FileSystemCatalog::new(options).unwrap()
    }

    fn testing_schema() -> Schema {
        Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .build()
            .unwrap()
    }

    async fn give_the_table_a_snapshot(catalog: &FileSystemCatalog, identifier: &Identifier) {
        let table_path = catalog.table_path(identifier);
        let snapshot = Snapshot::builder()
            .version(3)
            .id(1)
            .schema_id(0)
            .base_manifest_list("base-list".to_string())
            .delta_manifest_list("delta-list".to_string())
            .commit_user("test-user".to_string())
            .commit_identifier(0)
            .commit_kind(CommitKind::APPEND)
            .time_millis(1000)
            .build();
        assert!(
            SnapshotManager::new(catalog.file_io.clone(), table_path)
                .commit_snapshot(&snapshot)
                .await
                .unwrap(),
            "the fixture snapshot must be the table's first"
        );
    }

    #[tokio::test]
    async fn test_delete_expired_tag_removes_tag_file() {
        let catalog = create_memory_catalog();
        catalog
            .create_database("db1", false, HashMap::new())
            .await
            .unwrap();
        let identifier = Identifier::new("db1", "t");
        catalog
            .create_table(&identifier, testing_schema(), false)
            .await
            .unwrap();
        give_the_table_a_snapshot(&catalog, &identifier).await;
        catalog
            .create_tag(&identifier, "release-1", Some(1), false)
            .await
            .unwrap();

        catalog
            .get_table(&identifier)
            .await
            .unwrap()
            .snapshot_manager()
            .delete_snapshot(1)
            .await
            .unwrap();
        // Java TagManager.deleteTag only removes the tag meta file; orphan data
        // cleanup is separate. Expired snapshots must not block tag deletion.
        catalog
            .delete_tag(&identifier, "release-1", false)
            .await
            .unwrap();
        assert!(matches!(
            catalog.get_tag(&identifier, "release-1").await,
            Err(Error::TagNotExist { .. })
        ));
    }
}
