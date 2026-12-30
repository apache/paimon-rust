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

//! Catalog API for Apache Paimon.
//!
//! Design aligns with [Paimon Java Catalog](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/catalog/Catalog.java)
//! and follows API patterns from Apache Iceberg Rust.

mod caching_catalog;
mod database;
mod factory;
mod filesystem;
mod function;
#[cfg(feature = "hive")]
mod hive;
#[cfg(feature = "jdbc")]
mod jdbc;
mod rest;
mod view;

use std::collections::HashMap;
use std::fmt;

use crate::{Error, Result};
pub use caching_catalog::CachingCatalog;
pub use database::*;
pub use factory::*;
pub use filesystem::*;
pub use function::*;
#[cfg(feature = "hive")]
pub use hive::HiveCatalog;
#[cfg(feature = "jdbc")]
pub use jdbc::JdbcCatalog;
pub use rest::*;
use serde::{Deserialize, Serialize};
pub use view::*;

/// Splitter for system table names (e.g. `table$snapshots`).
pub const SYSTEM_TABLE_SPLITTER: &str = "$";
/// Prefix for branch in object name (e.g. `table$branch_foo`).
pub const SYSTEM_BRANCH_PREFIX: &str = "branch_";
/// Default main branch name.
pub const DEFAULT_MAIN_BRANCH: &str = "main";
/// Database value when the database is not known; [`Identifier::full_name`] returns only the object.
pub const UNKNOWN_DATABASE: &str = "unknown";
/// Database property key for custom location. Not allowed for filesystem catalog.
/// See [Catalog.DB_LOCATION_PROP](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/catalog/Catalog.java).
pub const DB_LOCATION_PROP: &str = "location";
/// Suffix for database directory names in the filesystem (e.g. `mydb.db`).
/// See [Catalog.DB_SUFFIX](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/catalog/Catalog.java).
pub const DB_SUFFIX: &str = ".db";
/// Catalog options with this prefix supply missing options when a table is created.
const TABLE_DEFAULT_OPTION_PREFIX: &str = "table-default.";

// ======================= Identifier ===============================

/// Identifies a catalog object (e.g. a table) by database and object name.
///
/// Corresponds to [org.apache.paimon.catalog.Identifier](https://github.com/apache/paimon/blob/release-1.3/paimon-api/src/main/java/org/apache/paimon/catalog/Identifier.java).
/// The object name may be a table name or a qualified name like `table$branch_foo` or
/// `table$snapshots` for system tables.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Identifier {
    /// Database name.
    database: String,
    /// Object name (table name, or table$branch$system for system tables).
    object: String,
}

/// Parsed form of a Paimon object name.
///
/// Mirrors Java `Identifier.splitObjectName`: `table$branch_b1$snapshots`
/// resolves to table `table`, branch `b1`, and system table `snapshots`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedObjectName {
    table: String,
    branch: Option<String>,
    system_table: Option<String>,
}

impl ParsedObjectName {
    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn branch(&self) -> Option<&str> {
        self.branch.as_deref()
    }

    pub fn branch_or_default(&self) -> &str {
        self.branch.as_deref().unwrap_or(DEFAULT_MAIN_BRANCH)
    }

    pub fn system_table(&self) -> Option<&str> {
        self.system_table.as_deref()
    }
}

impl Identifier {
    /// Create an identifier from database and object name.
    pub fn new(database: impl Into<String>, object: impl Into<String>) -> Self {
        Self {
            database: database.into(),
            object: object.into(),
        }
    }

    /// Infer a physical table name as in Java SchemaManager.identifierFromPath.
    /// Directory names are literal, including any branch or system-table suffix.
    pub fn from_path(location: &str) -> Self {
        let mut parts = location.trim_end_matches('/').rsplit('/');
        let name = parts.next().unwrap_or_default();
        let database = parts
            .next()
            .and_then(|parent| parent.rsplit_once(DB_SUFFIX))
            .map_or(UNKNOWN_DATABASE, |(database, _)| database);
        Self::new(database, name)
    }

    /// Validate this identifier's database and object names.
    pub(crate) fn validate(&self) -> Result<()> {
        Self::validate_database_name(&self.database)?;
        Self::validate_object_name(&self.object)
    }

    /// Validate a database name for path-safe catalog use.
    pub(crate) fn validate_database_name(name: &str) -> Result<()> {
        validate_identifier_name("database", name)
    }

    /// Validate an object name for path-safe catalog use.
    pub(crate) fn validate_object_name(name: &str) -> Result<()> {
        validate_identifier_name("object", name)
    }

    /// A new physical table must be addressable without branch or system table syntax.
    pub(crate) fn validate_new_table_name(&self) -> Result<()> {
        let name = self.parsed_object_name()?;
        if name.branch().is_some() || name.system_table().is_some() {
            return Err(Error::IdentifierInvalid {
                message: format!(
                    "Table name '{}' uses a reserved branch or system table suffix",
                    self.full_name()
                ),
            });
        }
        Ok(())
    }

    /// Database name.
    pub fn database(&self) -> &str {
        &self.database
    }

    /// Full object name (table name, or with branch/system suffix).
    pub fn object(&self) -> &str {
        &self.object
    }

    /// Full name: when database is [`UNKNOWN_DATABASE`], returns only the object;
    /// otherwise returns `database.object`.
    pub fn full_name(&self) -> String {
        if self.database == UNKNOWN_DATABASE {
            self.object.clone()
        } else {
            format!("{}.{}", self.database, self.object)
        }
    }

    /// Parse the object name into table, branch, and system-table components.
    pub fn parsed_object_name(&self) -> Result<ParsedObjectName> {
        parse_object_name(&self.object)
    }

    pub fn table_name(&self) -> Result<String> {
        Ok(self.parsed_object_name()?.table)
    }

    pub fn branch_name(&self) -> Result<Option<String>> {
        Ok(self.parsed_object_name()?.branch)
    }

    pub fn branch_name_or_default(&self) -> Result<String> {
        Ok(self
            .branch_name()?
            .unwrap_or_else(|| DEFAULT_MAIN_BRANCH.to_string()))
    }

    /// Java's Identifier(database, tableName, branch) for branch-scoped metadata.
    pub fn with_branch(&self, branch: &str) -> Result<Self> {
        validate_branch_name(branch)?;
        let table = self.parsed_object_name()?.table;
        let object = if branch == DEFAULT_MAIN_BRANCH {
            table
        } else {
            format!("{table}$branch_{branch}")
        };
        Ok(Self::new(self.database(), object))
    }

    pub fn system_table_name(&self) -> Result<Option<String>> {
        Ok(self.parsed_object_name()?.system_table)
    }
}

/// Parse a Paimon object name into table, optional branch, and optional system table.
pub fn parse_object_name(object: &str) -> Result<ParsedObjectName> {
    let parts: Vec<&str> = object.split(SYSTEM_TABLE_SPLITTER).collect();
    let invalid = || Error::IdentifierInvalid {
        message: format!("Invalid object name: {object}"),
    };
    let branch_from = |part: &str| {
        let branch = part
            .strip_prefix(SYSTEM_BRANCH_PREFIX)
            .ok_or_else(invalid)?;
        if branch.trim().is_empty() {
            return Err(Error::IdentifierInvalid {
                message: format!("Branch name cannot be empty in object name: {object}"),
            });
        }
        validate_branch_name(branch)?;
        Ok(branch.to_string())
    };

    match parts.as_slice() {
        [table] => Ok(ParsedObjectName {
            table: (*table).to_string(),
            branch: None,
            system_table: None,
        }),
        [table, second] if second.starts_with(SYSTEM_BRANCH_PREFIX) => Ok(ParsedObjectName {
            table: (*table).to_string(),
            branch: Some(branch_from(second)?),
            system_table: None,
        }),
        [table, system_table] => Ok(ParsedObjectName {
            table: (*table).to_string(),
            branch: None,
            system_table: Some((*system_table).to_string()),
        }),
        [table, branch, system_table] if branch.starts_with(SYSTEM_BRANCH_PREFIX) => {
            Ok(ParsedObjectName {
                table: (*table).to_string(),
                branch: Some(branch_from(branch)?),
                system_table: Some((*system_table).to_string()),
            })
        }
        _ => Err(invalid()),
    }
}

pub(crate) fn validate_branch_name(name: &str) -> Result<()> {
    validate_identifier_name("branch", name)
}

fn validate_identifier_name(kind: &str, name: &str) -> Result<()> {
    let invalid = if name.trim().is_empty() {
        Some("cannot be empty or whitespace")
    } else if matches!(name, "." | "..") {
        Some("cannot be '.' or '..'")
    } else if name.contains('/') || name.contains('\\') {
        Some("cannot contain path separators")
    } else if name.chars().any(char::is_control) {
        Some("cannot contain control characters")
    } else {
        None
    };

    if let Some(reason) = invalid {
        return Err(Error::IdentifierInvalid {
            message: format!("{kind} name {reason}: {name:?}"),
        });
    }

    Ok(())
}

impl fmt::Display for Identifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.full_name())
    }
}

impl fmt::Debug for Identifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Identifier")
            .field("database", &self.database)
            .field("object", &self.object)
            .finish()
    }
}

// ======================= Catalog trait ===============================

use async_trait::async_trait;

use crate::api::{GetTagResponse, PagedList};
use crate::spec::{Partition, PartitionComputer, Schema, SchemaChange, TableType};
use crate::table::{ObjectTable, Table};

/// Outcome of [`Catalog::load_table`].
#[derive(Debug)]
#[non_exhaustive]
pub enum LoadedTable {
    /// A constructed Paimon table (boxed: far larger than the other variant).
    Paimon(Box<Table>),
    /// A native read-only object table.
    Object(ObjectTable),
    /// A table that needs a registered external engine.
    External(ExternalTableMetadata),
}

/// What a caller needs to pick an engine for a table Paimon cannot construct.
/// Only [`LoadedTable::external`] and [`LoadedTable::external_with_fields`] can
/// build one, so the stored-metadata checks always run before a caller sees it.
#[derive(Debug)]
pub struct ExternalTableMetadata {
    declared: TableType,
    fields: Option<Vec<crate::spec::DataField>>,
}

impl ExternalTableMetadata {
    /// The type the table's metadata declares.
    pub fn declared(&self) -> TableType {
        self.declared
    }

    /// The table fields returned by the catalog, when available.
    pub fn fields(&self) -> Option<&[crate::spec::DataField]> {
        self.fields.as_deref()
    }
}

/// List partitions from a table's scan, as in Java CatalogUtils.listPartitionsFromFileSystem.
pub async fn list_partitions_from_file_system(table: &Table) -> Result<Vec<Partition>> {
    list_with_spec(table).await
}

async fn list_with_spec<S: FromIterator<(String, String)>>(
    table: &Table,
) -> Result<Vec<Partition<S>>> {
    let schema = table.schema();
    let core = schema.core_options();
    let computer = PartitionComputer::new(
        schema.partition_keys(),
        schema.fields(),
        core.partition_default_name(),
        core.legacy_partition_name(),
    )?;
    table
        .new_read_builder()
        .new_scan()
        .with_all_levels()
        .list_partition_entries()
        .await?
        .iter()
        .map(|entry| entry.to_partition(&computer))
        .collect()
}

impl LoadedTable {
    /// Collect partition fields directly in schema order for clients that
    /// expose ordered maps, without opening the table a second time.
    #[cfg(feature = "internal-api")]
    pub async fn ordered_file_system_partitions(
        &self,
        identifier: &Identifier,
    ) -> Result<Vec<Partition<indexmap::IndexMap<String, String>>>> {
        self.file_system_partitions(identifier).await
    }

    async fn file_system_partitions<S: FromIterator<(String, String)>>(
        &self,
        identifier: &Identifier,
    ) -> Result<Vec<Partition<S>>> {
        match self {
            LoadedTable::Paimon(table) => list_with_spec(table).await,
            LoadedTable::Object(_) => Ok(Vec::new()),
            LoadedTable::External(external) => Err(Error::Unsupported {
                message: format!(
                    "table '{}' is declared '{}', so it has no Paimon partitions to list",
                    identifier.full_name(),
                    external.declared()
                ),
            }),
        }
    }

    /// Classify `full_name` as external, refusing options no engine can honor
    /// and reads this client cannot authorize.
    ///
    /// Errors if [`TableType::requires_table_engine`] rejects `declared`:
    /// classifying a Paimon-served type as external would skip the reader that
    /// can actually construct it.
    pub fn external(
        declared: TableType,
        options: &crate::spec::CoreOptions<'_>,
        full_name: &str,
    ) -> Result<Self> {
        Self::external_impl(declared, None, options, full_name)
    }

    /// Like [`Self::external`], preserving catalog metadata for schema-only
    /// consumers such as DataFusion's information schema.
    pub fn external_with_fields(
        declared: TableType,
        fields: Vec<crate::spec::DataField>,
        options: &crate::spec::CoreOptions<'_>,
        full_name: &str,
    ) -> Result<Self> {
        Self::external_impl(declared, Some(fields), options, full_name)
    }

    fn external_impl(
        declared: TableType,
        fields: Option<Vec<crate::spec::DataField>>,
        options: &crate::spec::CoreOptions<'_>,
        full_name: &str,
    ) -> Result<Self> {
        if !declared.requires_table_engine() {
            return Err(Error::Unsupported {
                message: format!(
                    "table '{full_name}' is declared '{declared}', which the Paimon reader serves"
                ),
            });
        }
        options.ensure_engine_can_serve(full_name)?;
        Ok(Self::External(ExternalTableMetadata { declared, fields }))
    }
}

/// Catalog API for reading and writing metadata (databases, tables) in Paimon.
///
/// Corresponds to [org.apache.paimon.catalog.Catalog](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/catalog/Catalog.java).
#[async_trait]
pub trait Catalog: Send + Sync {
    /// Hook for catalog-specific APIs that are not on this trait, as Java reaches `RESTCatalog`
    /// through `DelegateCatalog.rootCatalog(...) instanceof RESTCatalog`. Defaults to `None`;
    /// override as `Some(self)` in a catalog that has such APIs.
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }

    /// Discard metadata cached for a table before the next lookup.
    fn invalidate_table(&self, _identifier: &Identifier) {}

    // ======================= database methods ===============================

    /// List names of all databases in this catalog.
    ///
    /// # Errors
    /// Implementations may return other errors (e.g. I/O or backend-specific).
    async fn list_databases(&self) -> Result<Vec<String>>;

    /// Create a database.
    ///
    /// * `ignore_if_exists` - if true, do nothing when the database already exists;
    ///   if false, return [`crate::Error::DatabaseAlreadyExist`].
    ///
    /// # Errors
    /// * [`crate::Error::DatabaseAlreadyExist`] - database already exists when `ignore_if_exists` is false.
    async fn create_database(
        &self,
        name: &str,
        ignore_if_exists: bool,
        properties: HashMap<String, String>,
    ) -> Result<()>;

    /// Get a database by name.
    ///
    /// # Errors
    /// * [`crate::Error::DatabaseNotExist`] - database does not exist.
    async fn get_database(&self, name: &str) -> Result<Database>;

    /// Drop a database.
    ///
    /// * `ignore_if_not_exists` - if true, do nothing when the database does not exist.
    /// * `cascade` - if true, delete all tables in the database then delete the database;
    ///   if false, return [`crate::Error::DatabaseNotEmpty`] when not empty.
    ///
    /// # Errors
    /// * [`crate::Error::DatabaseNotExist`] - database does not exist when `ignore_if_not_exists` is false.
    /// * [`crate::Error::DatabaseNotEmpty`] - database is not empty when `cascade` is false.
    async fn drop_database(
        &self,
        name: &str,
        ignore_if_not_exists: bool,
        cascade: bool,
    ) -> Result<()>;

    // ======================= table methods ===============================

    /// Get table metadata for the given identifier.
    ///
    /// # Errors
    /// * [`crate::Error::DatabaseNotExist`] - database in identifier does not exist.
    /// * [`crate::Error::TableNotExist`] - table does not exist.
    async fn get_table(&self, identifier: &Identifier) -> Result<Table>;

    /// Reuse metadata already resolved by a language binding, including the
    /// catalog's client, token refresh, FileIO budgets and tag cache.
    #[cfg(feature = "internal-api")]
    async fn table_from_rest_metadata(
        &self,
        _metadata: crate::table::RestTableMetadata,
        _token: Option<RESTToken>,
    ) -> Result<Table> {
        Err(Error::Unsupported {
            message: "Expected a REST catalog".to_string(),
        })
    }

    /// Load a Paimon or native object table, or classify it as
    /// [`LoadedTable::External`] when this reader cannot construct it. One
    /// metadata round-trip either way, and the outcome depends only on the
    /// table's own metadata.
    ///
    /// The default implementation classifies from the constructed table, so a
    /// catalog that only implements [`Catalog::get_table`] still fails closed.
    /// Override it to classify before construction and skip the token and
    /// FileIO work an external table does not need.
    ///
    /// # Errors
    /// Everything [`Catalog::get_table`] returns, plus
    /// [`crate::Error::Unsupported`] for an unknown declared type, or for an
    /// external table whose stored options no engine can honor (query
    /// authorization, unsupported scan options, time travel).
    async fn load_table(&self, identifier: &Identifier) -> Result<LoadedTable> {
        let table = self.get_table(identifier).await?;
        if table.object_table().is_some() {
            return Ok(table.into_loaded_table());
        }
        let options = crate::spec::CoreOptions::new(table.schema().options());
        let declared = options.table_type()?;
        if declared == TableType::ObjectTable {
            return ObjectTable::try_new(
                table.file_io().clone(),
                identifier.clone(),
                table.schema(),
            )
            .map(LoadedTable::Object);
        }
        if declared.requires_table_engine() {
            return LoadedTable::external_with_fields(
                declared,
                table.schema().fields().to_vec(),
                &options,
                &identifier.full_name(),
            );
        }
        Ok(LoadedTable::Paimon(Box::new(table)))
    }

    /// List table names in a database. System tables are not listed.
    ///
    /// # Errors
    /// * [`crate::Error::DatabaseNotExist`] - database does not exist.
    async fn list_tables(&self, database_name: &str) -> Result<Vec<String>>;

    /// Create a physical table with a name that has no branch or system table suffix.
    ///
    /// * `ignore_if_exists` - if true, do nothing when the table already exists;
    ///   if false, return [`crate::Error::TableAlreadyExist`].
    ///
    /// # Errors
    /// * [`crate::Error::DatabaseNotExist`] - database in identifier does not exist.
    /// * [`crate::Error::TableAlreadyExist`] - table already exists when `ignore_if_exists` is false.
    async fn create_table(
        &self,
        identifier: &Identifier,
        creation: Schema,
        ignore_if_exists: bool,
    ) -> Result<()>;

    /// Drop a table. System tables cannot be dropped.
    ///
    /// # Errors
    /// * [`crate::Error::TableNotExist`] - table does not exist when `ignore_if_not_exists` is false.
    async fn drop_table(&self, identifier: &Identifier, ignore_if_not_exists: bool) -> Result<()>;

    /// Rename a table to a name that has no branch or system table suffix.
    ///
    /// # Errors
    /// * [`crate::Error::TableNotExist`] - source table does not exist when `ignore_if_not_exists` is false.
    /// * [`crate::Error::TableAlreadyExist`] - target table already exists.
    async fn rename_table(
        &self,
        from: &Identifier,
        to: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()>;

    /// Apply schema changes to a table.
    ///
    /// # Errors
    /// * [`crate::Error::TableNotExist`] - table does not exist when `ignore_if_not_exists` is false.
    /// * [`crate::Error::ColumnAlreadyExist`] - adding a column that already exists.
    /// * [`crate::Error::ColumnNotExist`] - altering or dropping a column that does not exist.
    async fn alter_table(
        &self,
        identifier: &Identifier,
        changes: Vec<SchemaChange>,
        ignore_if_not_exists: bool,
    ) -> Result<()>;

    /// Create a tag for a snapshot, or for the latest snapshot when `snapshot_id` is `None`.
    async fn create_tag(
        &self,
        _identifier: &Identifier,
        _tag_name: &str,
        _snapshot_id: Option<i64>,
        _ignore_if_exists: bool,
    ) -> Result<()> {
        Err(Error::Unsupported {
            message: "tag management is not supported by this catalog".to_string(),
        })
    }

    /// Create a tag with an optional retention, such as `"1d"`, `"12h"`, or `"500micro"`.
    ///
    /// `None` preserves [`Self::create_tag`] behavior. An explicit retention records the
    /// creation time and TTL; this method does not run tag expiration.
    /// Catalogs that do not support retention return [`Error::Unsupported`].
    async fn create_tag_with_retention(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
        time_retained: Option<&str>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        if time_retained.is_none() {
            return self
                .create_tag(identifier, tag_name, snapshot_id, ignore_if_exists)
                .await;
        }
        Err(Error::Unsupported {
            message: "tag retention is not supported by this catalog".to_string(),
        })
    }

    /// Return a tag and its snapshot metadata.
    async fn get_tag(&self, _identifier: &Identifier, _tag_name: &str) -> Result<GetTagResponse> {
        Err(Error::Unsupported {
            message: "tag management is not supported by this catalog".to_string(),
        })
    }

    /// Delete a tag.
    ///
    /// Deletes the tag meta file even when the tagged snapshot has already
    /// expired (Java `TagManager.deleteTag`). Referenced data files are left
    /// for orphan cleanup.
    async fn delete_tag(
        &self,
        _identifier: &Identifier,
        _tag_name: &str,
        _ignore_if_not_exists: bool,
    ) -> Result<()> {
        Err(Error::Unsupported {
            message: "tag management is not supported by this catalog".to_string(),
        })
    }

    /// Load the catalog's current snapshot and statistics, or None for an empty table.
    async fn load_snapshot(
        &self,
        _identifier: &Identifier,
    ) -> Result<Option<crate::api::TableSnapshot>> {
        Err(Error::Unsupported {
            message: "catalog snapshot loading is not supported by this catalog".to_string(),
        })
    }

    /// Roll back through the catalog, forwarding optional expected head and table identity.
    async fn rollback_to(
        &self,
        _identifier: &Identifier,
        _instant: &crate::table::Instant,
        _from_snapshot: Option<i64>,
        _table_uuid: Option<&str>,
    ) -> Result<()> {
        Err(Error::Unsupported {
            message: "catalog rollback is not supported by this catalog".to_string(),
        })
    }

    /// Fetch a page of tag names without scanning tag files on storage.
    async fn list_tags_paged(
        &self,
        _identifier: &Identifier,
        _max_results: Option<i32>,
        _page_token: Option<&str>,
        _tag_name_prefix: Option<&str>,
    ) -> Result<PagedList<String>> {
        Err(Error::Unsupported {
            message: "tag pagination is not supported by this catalog".to_string(),
        })
    }

    // ======================= branch methods =============================

    /// Create an empty branch, or create one from a tag when `from_tag` is set.
    /// Branch names and table capabilities are validated by the catalog.
    async fn create_branch(
        &self,
        _identifier: &Identifier,
        _branch_name: &str,
        _from_tag: Option<&str>,
    ) -> Result<()> {
        Err(Error::Unsupported {
            message: "branch management is not supported by this catalog".to_string(),
        })
    }

    /// Delete a branch's metadata. Shared data files must remain intact.
    async fn drop_branch(&self, _identifier: &Identifier, _branch_name: &str) -> Result<()> {
        Err(Error::Unsupported {
            message: "branch management is not supported by this catalog".to_string(),
        })
    }

    /// Replace the identifier's current branch metadata with that of `branch_name`.
    /// The REST catalog delegates the operation and its validation to the server.
    async fn fast_forward(&self, _identifier: &Identifier, _branch_name: &str) -> Result<()> {
        Err(Error::Unsupported {
            message: "branch management is not supported by this catalog".to_string(),
        })
    }

    /// List branches in the order supplied by the catalog, excluding no names locally.
    async fn list_branches(&self, _identifier: &Identifier) -> Result<Vec<String>> {
        Err(Error::Unsupported {
            message: "branch management is not supported by this catalog".to_string(),
        })
    }

    // ======================= view methods ===============================

    /// Create a persistent view.
    async fn create_view(
        &self,
        _identifier: &Identifier,
        _schema: ViewSchema,
        _ignore_if_exists: bool,
    ) -> Result<()> {
        Err(Error::Unsupported {
            message: "Catalog does not support views".to_string(),
        })
    }

    /// Apply option, comment and SQL dialect changes in order.
    /// `ignore_if_not_exists` applies only to the view, never to missing dialects.
    async fn alter_view(
        &self,
        _identifier: &Identifier,
        _changes: Vec<ViewChange>,
        _ignore_if_not_exists: bool,
    ) -> Result<()> {
        Err(Error::Unsupported {
            message: "Catalog does not support altering views".to_string(),
        })
    }

    /// Rename a persistent view, optionally moving it into another database.
    async fn rename_view(
        &self,
        _source: &Identifier,
        _destination: &Identifier,
        _ignore_if_not_exists: bool,
    ) -> Result<()> {
        Err(Error::Unsupported {
            message: "Catalog does not support renaming views".to_string(),
        })
    }

    /// Drop a persistent view.
    ///
    /// # Errors
    /// * [`crate::Error::ViewNotExist`] - view does not exist when
    ///   `ignore_if_not_exists` is false.
    async fn drop_view(&self, _identifier: &Identifier, _ignore_if_not_exists: bool) -> Result<()> {
        Err(Error::Unsupported {
            message: "Catalog does not support views".to_string(),
        })
    }

    /// List persistent view names in a database.
    async fn list_views(&self, _database_name: &str) -> Result<Vec<String>> {
        Err(Error::Unsupported {
            message: "Catalog does not support views".to_string(),
        })
    }

    /// Get a persistent view by identifier.
    async fn get_view(&self, _identifier: &Identifier) -> Result<View> {
        Err(Error::Unsupported {
            message: "Catalog does not support views".to_string(),
        })
    }

    // ======================= function methods ===============================

    /// Create a persistent function.
    ///
    /// * `ignore_if_exists` - if true, do nothing when the function already exists;
    ///   if false, return [`crate::Error::FunctionAlreadyExist`].
    ///
    /// # Errors
    /// * [`crate::Error::DatabaseNotExist`] - database in the function identifier does not exist.
    /// * [`crate::Error::FunctionAlreadyExist`] - function already exists when
    ///   `ignore_if_exists` is false.
    async fn create_function(&self, _function: &Function, _ignore_if_exists: bool) -> Result<()> {
        Err(Error::Unsupported {
            message: "Catalog does not support functions".to_string(),
        })
    }

    /// Drop a persistent function.
    ///
    /// # Errors
    /// * [`crate::Error::FunctionNotExist`] - function does not exist when
    ///   `ignore_if_not_exists` is false.
    async fn drop_function(
        &self,
        _identifier: &Identifier,
        _ignore_if_not_exists: bool,
    ) -> Result<()> {
        Err(Error::Unsupported {
            message: "Catalog does not support functions".to_string(),
        })
    }

    /// List persistent function names in a database.
    async fn list_functions(&self, _database_name: &str) -> Result<Vec<String>> {
        Err(Error::Unsupported {
            message: "Catalog does not support functions".to_string(),
        })
    }

    /// Get a persistent function by identifier.
    async fn get_function(&self, _identifier: &Identifier) -> Result<Function> {
        Err(Error::Unsupported {
            message: "Catalog does not support functions".to_string(),
        })
    }

    // ======================= partition methods ===============================

    /// Register table partition specs in the catalog.
    ///
    /// When `ignore_if_exists` is false, implementations must reject the
    /// entire request if any supplied spec already exists. When true, existing
    /// specs are ignored so callers can safely retry the request.
    async fn create_partitions(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        self.create_partitions_with_statistics(
            identifier,
            partition_specs,
            ignore_if_exists,
            None,
            false,
        )
        .await
    }

    /// Register partition specs and report statistics for them in the same call, so a partition
    /// is never registered by a request whose statistics failed on their own.
    ///
    /// Statistics are matched to `partition_specs` by spec and may cover only some of them.
    /// `replace_statistics` says whether they replace what the catalog holds or add to it. A field
    /// reported as [`Partition::UNKNOWN`] says nothing about itself and leaves the stored value as
    /// it was. Reporting never unregisters a partition.
    ///
    /// This is the method implementations provide, so that one forwarding only
    /// [`Self::create_partitions`] cannot drop every report without anyone noticing.
    async fn create_partitions_with_statistics(
        &self,
        _identifier: &Identifier,
        _partition_specs: Vec<HashMap<String, String>>,
        _ignore_if_exists: bool,
        _statistics: Option<Vec<crate::spec::PartitionStatistics>>,
        _replace_statistics: bool,
    ) -> Result<()> {
        Err(Error::Unsupported {
            message: "Catalog does not support creating partitions".to_string(),
        })
    }

    /// Drop matching partitions through a batch commit. Catalog-managed Format Table
    /// partitions are unregistered by their catalog instead.
    async fn drop_partitions(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
    ) -> Result<()> {
        if partition_specs.is_empty() {
            return Ok(());
        }
        truncate_partitions(self.load_table(identifier).await?, partition_specs).await
    }

    /// Return those of the given complete partition specs that are registered.
    ///
    /// Specs are compared with the registered values as they are, without normalizing them.
    /// The default impl filters [`Self::list_partitions`]; catalogs that can look partitions up
    /// by name (e.g. `RESTCatalog`) override it so a few specs never cost a full listing.
    async fn list_partitions_by_names(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
    ) -> Result<Vec<Partition>> {
        if partition_specs.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self
            .list_partitions(identifier)
            .await?
            .into_iter()
            .filter(|partition| partition_specs.contains(&partition.spec))
            .collect())
    }

    /// List partitions for a table.
    ///
    /// Default impl scans the table's manifest entries via
    /// [`list_partitions_from_file_system`], matching Java
    /// `AbstractCatalog.listPartitions`. Catalogs with metastore-tracked
    /// partitions (e.g. `RESTCatalog`) override to return audit fields too.
    async fn list_partitions(&self, identifier: &Identifier) -> Result<Vec<Partition>> {
        self.load_table(identifier)
            .await?
            .file_system_partitions(identifier)
            .await
    }

    /// Like [`Self::list_partitions`] but paged. Default impl ignores
    /// `max_results` and `page_token`, returning all partitions in a single page.
    /// Catalogs that need true pagination (e.g. `RESTCatalog`) override this.
    async fn list_partitions_paged(
        &self,
        identifier: &Identifier,
        _max_results: Option<u32>,
        _page_token: Option<&str>,
    ) -> Result<PagedList<Partition>> {
        Ok(PagedList::new(
            self.list_partitions(identifier).await?,
            None,
        ))
    }
}

/// Resolve the Java string specs against the same schema used for the commit.
async fn truncate_partitions(
    loaded: LoadedTable,
    specs: Vec<HashMap<String, String>>,
) -> Result<()> {
    let unsupported = |kind: TableType| Error::Unsupported {
        message: format!("drop_partitions is not supported for table type '{kind:?}'"),
    };
    let table = match loaded {
        LoadedTable::Paimon(table) => table,
        LoadedTable::Object(_) => return Err(unsupported(TableType::ObjectTable)),
        LoadedTable::External(external) => return Err(unsupported(external.declared())),
    };
    let options = crate::spec::CoreOptions::new(table.schema().options());
    let kind = options.table_type()?;
    if !matches!(kind, TableType::Table | TableType::MaterializedTable) {
        return Err(unsupported(kind));
    }
    let fields = table.schema().partition_fields();
    let mut partitions = Vec::with_capacity(specs.len());
    for spec in specs {
        let mut partition = HashMap::with_capacity(spec.len());
        for (key, value) in spec {
            let field = fields
                .iter()
                .find(|field| field.name() == key)
                .ok_or_else(|| Error::DataInvalid {
                    message: format!("Partition spec key '{key}' is not a partition column"),
                    source: None,
                })?;
            let datum = if value == options.partition_default_name() {
                None
            } else {
                crate::table::parse_partition_spec_value(&value, field.data_type())?
            };
            partition.insert(key, datum);
        }
        partitions.push(partition);
    }
    table
        .new_write_builder()
        .new_commit()
        .truncate_partitions(partitions)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_object_name() {
        let parsed = parse_object_name("orders").unwrap();
        assert_eq!(parsed.table(), "orders");
        assert_eq!(parsed.branch(), None);
        assert_eq!(parsed.branch_or_default(), DEFAULT_MAIN_BRANCH);
        assert_eq!(parsed.system_table(), None);
    }

    #[test]
    fn parses_branch_object_name() {
        let parsed = parse_object_name("orders$branch_b1").unwrap();
        assert_eq!(parsed.table(), "orders");
        assert_eq!(parsed.branch(), Some("b1"));
        assert_eq!(parsed.system_table(), None);
    }

    #[test]
    fn parses_branch_system_table_object_name() {
        let parsed = parse_object_name("orders$branch_b1$snapshots").unwrap();
        assert_eq!(parsed.table(), "orders");
        assert_eq!(parsed.branch(), Some("b1"));
        assert_eq!(parsed.system_table(), Some("snapshots"));
    }

    #[test]
    fn rejects_invalid_three_part_object_name() {
        assert!(parse_object_name("orders$foo$bar").is_err());
    }

    #[test]
    fn rejects_path_unsafe_branch_name() {
        assert!(parse_object_name("orders$branch_../../other").is_err());
        assert!(parse_object_name("orders$branch_nested/name").is_err());
        assert!(parse_object_name("orders$branch_..").is_err());
    }

    #[test]
    fn test_identifier_validate_should_reject_path_control_names() {
        for (database, object) in [
            ("", "table"),
            ("   ", "table"),
            (".", "table"),
            ("..", "table"),
            ("../escaped", "table"),
            ("db\\escaped", "table"),
            ("db\nescaped", "table"),
            ("db", ""),
            ("db", "   "),
            ("db", "."),
            ("db", ".."),
            ("db", "../escaped"),
            ("db", "nested/table"),
            ("db", "nested\\table"),
            ("db", "table\0name"),
        ] {
            let result = Identifier::new(database, object).validate();
            assert!(
                matches!(result, Err(Error::IdentifierInvalid { .. })),
                "expected invalid identifier for database={database:?}, object={object:?}, got {result:?}"
            );
        }
    }

    #[test]
    fn test_identifier_validate_should_allow_system_suffix_and_unicode_names() {
        let identifier = Identifier::new("analytics", "orders$snapshots");
        identifier.validate().unwrap();
        assert_eq!(identifier.database(), "analytics");
        assert_eq!(identifier.object(), "orders$snapshots");

        let identifier = Identifier::new("数据", "订单");
        identifier.validate().unwrap();
        assert_eq!(identifier.database(), "数据");
        assert_eq!(identifier.object(), "订单");
    }
}
