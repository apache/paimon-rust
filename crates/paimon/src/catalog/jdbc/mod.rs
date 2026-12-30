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

//! Java-compatible JDBC catalog. SQL owns the namespace, while schema
//! versions, snapshots and data live in the Paimon warehouse.

mod lock;
mod sql;
#[cfg(all(test, feature = "storage-fs", not(windows)))]
mod tests;

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use sqlx::any::AnyArguments;
use sqlx::query::Query;
use sqlx::{Any, AnyConnection, AnyPool, Row};

use self::lock::LockOptions;
use self::sql::{boolean, duplicate, invalid, positive, Dialect};
use super::{
    Catalog, Database, FileSystemCatalog, Identifier, LoadedTable, View, ViewChange, ViewSchema,
    DB_LOCATION_PROP, DB_SUFFIX, DEFAULT_MAIN_BRANCH,
};
use crate::api::PagedList;
use crate::spec::{CoreOptions, Schema, SchemaChange, TableSchema, TableType};
use crate::table::{SchemaManager, Table};
use crate::{CatalogOptions, Error, Options, Result};

/// Namespace in the JDBC metadata tables (default: "jdbc").
const CATALOG_KEY: &str = "catalog-key";

/// A Paimon JDBC metastore accessed through native SQLite, MySQL or PostgreSQL
/// drivers. Catalog clones share their SQL pool and warehouse storage.
#[derive(Clone)]
pub struct JdbcCatalog {
    fs: Arc<FileSystemCatalog>,
    pool: AnyPool,
    dialect: Dialect,
    key: String,
    sync: bool,
    locks: Option<LockOptions>,
    defaults: Arc<HashMap<String, String>>,
}

impl std::fmt::Debug for JdbcCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JdbcCatalog")
            .field("dialect", &self.dialect)
            .field("catalog_key", &self.key)
            .finish_non_exhaustive()
    }
}

fn check_database(name: &str) -> Result<()> {
    Identifier::validate_database_name(name)?;
    if name == "sys" {
        return Err(Error::Unsupported {
            message: "Cannot modify the system database".into(),
        });
    }
    Ok(())
}

fn check_object(id: &Identifier) -> Result<()> {
    check_database(id.database())?;
    id.validate()?;
    id.validate_new_table_name()
}

fn main_table(id: &Identifier) -> Result<Identifier> {
    id.validate()?;
    let name = id.parsed_object_name()?;
    if name.branch_or_default() != DEFAULT_MAIN_BRANCH {
        return Err(Error::Unsupported {
            message: "JDBC catalog only supports the main branch".into(),
        });
    }
    if name.system_table().is_some() {
        return Err(missing(id));
    }
    let base = Identifier::new(id.database(), name.table());
    base.validate()?;
    Ok(base)
}

fn missing(id: &Identifier) -> Error {
    Error::TableNotExist {
        full_name: id.full_name(),
    }
}

fn exists(id: &Identifier) -> Error {
    Error::TableAlreadyExist {
        full_name: id.full_name(),
    }
}

fn ignore_if(ignore: bool, error: Error) -> Result<()> {
    if ignore {
        Ok(())
    } else {
        Err(error)
    }
}

impl JdbcCatalog {
    /// Open or initialize the Java metadata tables. Requires a JDBC URI
    /// and a warehouse path. The default catalog-key is "jdbc".
    pub async fn new(options: Options) -> Result<Self> {
        let (dialect, url) = sql::connection_url(&options)?;
        let size = positive(&options, CatalogOptions::CLIENT_POOL_SIZE, 2)?;
        let sync = boolean(&options, CatalogOptions::SYNC_ALL_PROPERTIES, true)?;
        let key = options.get_or_default(CATALOG_KEY, "jdbc");
        let defaults = Arc::new(options.extract_prefix_map("table-default."));
        // Avoid propagating SQL credentials into FileIO or resolved tables.
        let storage = Options::from_map(
            options
                .to_map()
                .iter()
                .filter(|(k, _)| k.as_str() != CatalogOptions::URI && !k.starts_with("jdbc."))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        );
        let fs = tokio::task::spawn_blocking(move || FileSystemCatalog::new(storage))
            .await
            .map_err(|e| Error::UnexpectedError {
                message: "JDBC warehouse initialization failed".into(),
                source: Some(Box::new(e)),
            })??;
        let locks = LockOptions::parse(&options, fs.warehouse())?;
        let pool = sql::connect(dialect, url, size).await?;
        sql::initialize(&pool, sync, locks.as_ref().map(|l| l.length)).await?;
        Ok(Self {
            fs: Arc::new(fs),
            pool,
            dialect,
            key,
            sync,
            locks,
            defaults,
        })
    }

    pub fn catalog_key(&self) -> &str {
        &self.key
    }

    /// Shared storage for table schemas, data and snapshots.
    #[cfg(feature = "internal-api")]
    pub fn file_io(&self) -> &crate::io::FileIO {
        self.fs.file_io()
    }

    /// Restore a table captured by a worker without replacing its selected schema.
    #[cfg(feature = "internal-api")]
    pub fn table_from_resolved_schema(
        &self,
        id: Identifier,
        location: String,
        schema: TableSchema,
        branch: String,
    ) -> Result<Table> {
        Ok(self
            .fs
            .table_from_resolved_schema(id, location, schema, branch)?
            .with_jdbc_catalog(self))
    }

    fn query(&self, template: &'static str) -> Query<'static, Any, AnyArguments> {
        sqlx::query(self.dialect.sql(template)).bind(&self.key)
    }

    fn object_query(
        &self,
        template: &'static str,
        id: &Identifier,
    ) -> Query<'static, Any, AnyArguments> {
        self.query(template).bind(id.database()).bind(id.object())
    }

    async fn has_objects(&self, conn: &mut AnyConnection, db: &str) -> Result<bool> {
        Ok(self
            .query(
                "SELECT 1 FROM paimon_tables WHERE catalog_key=? AND database_name=?
            UNION ALL SELECT 1 FROM paimon_views WHERE catalog_key=? AND database_name=? LIMIT 1",
            )
            .bind(db)
            .bind(&self.key)
            .bind(db)
            .fetch_optional(conn)
            .await?
            .is_some())
    }

    async fn has_database(&self, conn: &mut AnyConnection, db: &str) -> Result<bool> {
        Ok(self
            .query(
                "SELECT 1 FROM paimon_database_properties
            WHERE catalog_key=? AND database_name=? LIMIT 1",
            )
            .bind(db)
            .fetch_optional(&mut *conn)
            .await?
            .is_some()
            || self.has_objects(conn, db).await?)
    }

    async fn require_database(&self, conn: &mut AnyConnection, db: &str) -> Result<()> {
        if !self.has_database(conn, db).await? {
            return Err(Error::DatabaseNotExist {
                database: db.into(),
            });
        }
        Ok(())
    }

    async fn has_table(&self, conn: &mut AnyConnection, id: &Identifier) -> Result<bool> {
        Ok(self
            .object_query(
                "SELECT 1 FROM paimon_tables
            WHERE catalog_key=? AND database_name=? AND table_name=?",
                id,
            )
            .fetch_optional(conn)
            .await?
            .is_some())
    }

    async fn has_view(&self, conn: &mut AnyConnection, id: &Identifier) -> Result<bool> {
        Ok(self
            .object_query(
                "SELECT 1 FROM paimon_views
            WHERE catalog_key=? AND database_name=? AND view_name=?",
                id,
            )
            .fetch_optional(conn)
            .await?
            .is_some())
    }

    async fn occupied(&self, conn: &mut AnyConnection, id: &Identifier) -> Result<bool> {
        self.require_database(conn, id.database()).await?;
        Ok(self.has_table(conn, id).await? || self.has_view(conn, id).await?)
    }

    async fn registered(&self, id: &Identifier) -> Result<Identifier> {
        let base = main_table(id)?;
        let mut conn = self.pool.acquire().await?;
        if !self.has_table(&mut conn, &base).await? {
            return Err(missing(id));
        }
        Ok(base)
    }

    async fn insert_database(
        &self,
        conn: &mut AnyConnection,
        name: &str,
        mut properties: HashMap<String, String>,
    ) -> Result<()> {
        // Insert the common marker first, so racing creators contend on the same key.
        self.query(
            "INSERT INTO paimon_database_properties
            (catalog_key,database_name,property_key,property_value) VALUES (?,?,'exists','true')",
        )
        .bind(name)
        .execute(&mut *conn)
        .await
        .map_err(|e| {
            if duplicate(&e) {
                Error::DatabaseAlreadyExist {
                    database: name.into(),
                }
            } else {
                e.into()
            }
        })?;
        properties.remove("exists");
        properties
            .entry(DB_LOCATION_PROP.into())
            .or_insert_with(|| self.fs.database_path(name));
        self.insert_database_properties(conn, name, properties)
            .await
    }

    async fn insert_database_properties(
        &self,
        conn: &mut AnyConnection,
        db: &str,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        for (key, value) in properties {
            self.query(
                "INSERT INTO paimon_database_properties
                (catalog_key,database_name,property_key,property_value) VALUES (?,?,?,?)",
            )
            .bind(db)
            .bind(key)
            .bind(value)
            .execute(&mut *conn)
            .await?;
        }
        Ok(())
    }

    /// Remove and set database properties in one transaction.
    pub async fn alter_database(
        &self,
        db: &str,
        removals: Vec<String>,
        updates: HashMap<String, String>,
    ) -> Result<()> {
        check_database(db)?;
        let mut tx = self.begin().await?;
        self.lock_database(&mut tx, db).await?;
        self.require_database(&mut tx, db).await?;
        for key in removals.iter().chain(updates.keys()) {
            self.query(
                "DELETE FROM paimon_database_properties
                WHERE catalog_key=? AND database_name=? AND property_key=?",
            )
            .bind(db)
            .bind(key)
            .execute(&mut *tx)
            .await?;
        }
        self.insert_database_properties(&mut tx, db, updates)
            .await?;
        Ok(tx.commit().await?)
    }

    async fn insert_table(&self, conn: &mut AnyConnection, id: &Identifier) -> Result<()> {
        self.object_query(
            "INSERT INTO paimon_tables
            (catalog_key,database_name,table_name) VALUES (?,?,?)",
            id,
        )
        .execute(conn)
        .await
        .map_err(|e| if duplicate(&e) { exists(id) } else { e.into() })?;
        Ok(())
    }

    async fn clear_properties(&self, conn: &mut AnyConnection, id: &Identifier) -> Result<()> {
        if self.sync {
            self.object_query(
                "DELETE FROM paimon_table_properties
                WHERE catalog_key=? AND database_name=? AND table_name=?",
                id,
            )
            .execute(conn)
            .await?;
        }
        Ok(())
    }

    async fn sync_properties(
        &self,
        conn: &mut AnyConnection,
        id: &Identifier,
        schema: &TableSchema,
    ) -> Result<()> {
        if !self.sync {
            return Ok(());
        }
        self.clear_properties(conn, id).await?;
        let mut properties = schema.options().clone();
        // Java TableSchema.bucketKeys() stops at trimmed primary keys. An
        // append table without an explicit bucket key has no such property.
        let bucket = schema
            .core_options()
            .bucket_key()
            .unwrap_or_else(|| schema.trimmed_primary_keys());
        for (name, keys) in [
            ("primary-key", schema.primary_keys()),
            ("partition", schema.partition_keys()),
            ("bucket-key", &bucket),
        ] {
            if !keys.is_empty() {
                properties.insert(name.into(), keys.join(","));
            }
        }
        for (k, v) in properties {
            self.object_query("INSERT INTO paimon_table_properties
                (catalog_key,database_name,table_name,property_key,property_value) VALUES (?,?,?,?,?)", id)
                .bind(k).bind(v).execute(&mut *conn).await?;
        }
        Ok(())
    }

    /// Register or refresh an existing warehouse table without rewriting its schema.
    pub async fn repair_table(&self, id: &Identifier) -> Result<()> {
        check_object(id)?;
        let mut write = self.write(&[id]).await?;
        // A concurrent ALTER or DROP may have completed while acquiring the lock.
        let (_, schema) = self.fs.fetch_table_schema(id).await?;
        if !self.has_database(&mut write.tx, id.database()).await? {
            self.insert_database(&mut write.tx, id.database(), HashMap::new())
                .await?;
        }
        if self.has_view(&mut write.tx, id).await? {
            return Err(exists(id));
        }
        if !self.has_table(&mut write.tx, id).await? {
            self.insert_table(&mut write.tx, id).await?;
        }
        self.sync_properties(&mut write.tx, id, &schema).await?;
        write.commit().await
    }

    /// Discover warehouse tables in a database, keeping existing registrations.
    pub async fn repair_database(&self, db: &str) -> Result<()> {
        check_database(db)?;
        let tables = self.fs.list_tables(db).await?;
        self.create_database(db, true, HashMap::new()).await?;
        for name in tables {
            match self.repair_table(&Identifier::new(db, name)).await {
                Err(Error::TableNotExist { .. }) => continue,
                result => result?,
            }
        }
        Ok(())
    }

    /// Discover databases and tables from the warehouse.
    pub async fn repair_catalog(&self) -> Result<()> {
        for db in self.fs.list_databases().await? {
            self.repair_database(&db).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Catalog for JdbcCatalog {
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(self.dialect.sql(
            "SELECT database_name FROM paimon_database_properties WHERE catalog_key=?
            UNION SELECT database_name FROM paimon_tables WHERE catalog_key=?
            UNION SELECT database_name FROM paimon_views WHERE catalog_key=? ORDER BY database_name"))
            .bind(&self.key).bind(&self.key).bind(&self.key).fetch_all(&self.pool).await?)
    }

    async fn create_database(
        &self,
        name: &str,
        ignore: bool,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        check_database(name)?;
        let mut tx = self.begin().await?;
        if self.has_database(&mut tx, name).await? {
            return ignore_if(
                ignore,
                Error::DatabaseAlreadyExist {
                    database: name.into(),
                },
            );
        }
        match self.insert_database(&mut tx, name, properties).await {
            Err(Error::DatabaseAlreadyExist { .. }) if ignore => return Ok(()),
            other => other?,
        }
        Ok(tx.commit().await?)
    }

    async fn get_database(&self, name: &str) -> Result<Database> {
        Identifier::validate_database_name(name)?;
        if name == "sys" {
            return Ok(Database::new(name.into(), HashMap::new(), None));
        }
        let mut conn = self.pool.acquire().await?;
        let mut props: HashMap<String, String> =
            sqlx::query_as::<_, (String, String)>(self.dialect.sql(
                "SELECT property_key,property_value FROM paimon_database_properties
             WHERE catalog_key=? AND database_name=?",
            ))
            .bind(&self.key)
            .bind(name)
            .fetch_all(&mut *conn)
            .await?
            .into_iter()
            .collect();
        if props.is_empty() && !self.has_objects(&mut conn, name).await? {
            return Err(Error::DatabaseNotExist {
                database: name.into(),
            });
        }
        props.remove("exists");
        props
            .entry(DB_LOCATION_PROP.into())
            .or_insert_with(|| format!("{name}{DB_SUFFIX}"));
        Ok(Database::new(name.into(), props, None))
    }

    async fn drop_database(&self, name: &str, ignore: bool, cascade: bool) -> Result<()> {
        check_database(name)?;
        let mut tx = self.begin().await?;
        self.lock_database(&mut tx, name).await?;
        if !self.has_database(&mut tx, name).await? {
            return ignore_if(
                ignore,
                Error::DatabaseNotExist {
                    database: name.into(),
                },
            );
        }
        if !cascade && self.has_objects(&mut tx, name).await? {
            return Err(Error::DatabaseNotEmpty {
                database: name.into(),
            });
        }
        // Java JdbcCatalog.dropDatabaseImpl only removes registrations.
        for statement in [
            "DELETE FROM paimon_tables WHERE catalog_key=? AND database_name=?",
            "DELETE FROM paimon_views WHERE catalog_key=? AND database_name=?",
            "DELETE FROM paimon_database_properties WHERE catalog_key=? AND database_name=?",
        ] {
            self.query(statement).bind(name).execute(&mut *tx).await?;
        }
        if self.sync {
            self.query(
                "DELETE FROM paimon_table_properties WHERE catalog_key=? AND database_name=?",
            )
            .bind(name)
            .execute(&mut *tx)
            .await?;
        }
        Ok(tx.commit().await?)
    }

    async fn list_tables(&self, db: &str) -> Result<Vec<String>> {
        Identifier::validate_database_name(db)?;
        let mut conn = self.pool.acquire().await?;
        self.require_database(&mut conn, db).await?;
        Ok(sqlx::query_scalar(self.dialect.sql(
            "SELECT table_name FROM paimon_tables
            WHERE catalog_key=? AND database_name=? ORDER BY table_name",
        ))
        .bind(&self.key)
        .bind(db)
        .fetch_all(&mut *conn)
        .await?)
    }

    async fn get_table(&self, id: &Identifier) -> Result<Table> {
        let id = self.registered(id).await?;
        Ok(self.fs.get_table(&id).await?.with_jdbc_catalog(self))
    }

    async fn load_table(&self, id: &Identifier) -> Result<LoadedTable> {
        let id = self.registered(id).await?;
        Ok(match self.fs.load_table(&id).await? {
            LoadedTable::Paimon(table) => {
                LoadedTable::Paimon(Box::new(table.with_jdbc_catalog(self)))
            }
            other => other,
        })
    }

    async fn create_table(&self, id: &Identifier, creation: Schema, ignore: bool) -> Result<()> {
        check_object(id)?;
        let creation = creation.with_table_defaults(&self.defaults);
        let opts = CoreOptions::new(creation.options());
        let kind = opts.table_type()?;
        if !matches!(
            kind,
            TableType::Table | TableType::MaterializedTable | TableType::ObjectTable
        ) {
            return Err(Error::Unsupported {
                message: format!("JDBC catalog cannot create a {kind}"),
            });
        }
        if opts.path().is_some() && !opts.is_object_table() {
            return Err(Error::Unsupported {
                message: "JDBC catalog does not support custom table paths".into(),
            });
        }
        if creation
            .options()
            .get("auto-create")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        {
            return Err(invalid("The value of auto-create should be false"));
        }
        let mut write = self.write(&[id]).await?;
        if self.occupied(&mut write.tx, id).await? {
            return ignore_if(ignore, exists(id));
        }
        if self.fs.table_exists(id).await? {
            // A different catalog-key can own this warehouse path.
            return Err(exists(id));
        }
        let schema = self.fs.initial_schema(id, creation)?;
        // Stage all SQL changes before publishing schema-0. SQL failures leave
        // no files and storage failures roll back the uncommitted registration.
        match self.insert_table(&mut write.tx, id).await {
            Err(Error::TableAlreadyExist { .. }) if ignore => return Ok(()),
            other => other?,
        }
        self.sync_properties(&mut write.tx, id, &schema).await?;
        let path = self.fs.table_path(id);
        self.fs.file_io().mkdirs(&path).await?;
        if !self.fs.save_table_schema(&path, &schema).await? {
            return Err(exists(id));
        }
        write.commit().await
    }

    async fn alter_table(
        &self,
        id: &Identifier,
        changes: Vec<SchemaChange>,
        ignore: bool,
    ) -> Result<()> {
        let id = main_table(id)?;
        check_object(&id)?;
        let mut write = self.write(&[&id]).await?;
        if !self.has_table(&mut write.tx, &id).await? {
            return ignore_if(ignore, missing(&id));
        }
        let manager = SchemaManager::new(self.fs.file_io().clone(), self.fs.table_path(&id));
        loop {
            let (schema, changed) = manager
                .prepare_changes(&changes)
                .await
                .map_err(|e| super::filesystem::fill_table_name(e, &id))?;
            self.sync_properties(&mut write.tx, &id, &schema).await?;
            if !changed || manager.publish_schema(&schema).await? {
                return write.commit().await;
            }
        }
    }

    async fn rename_table(&self, from: &Identifier, to: &Identifier, ignore: bool) -> Result<()> {
        check_object(from)?;
        check_object(to)?;
        let mut write = self.write(&[from, to]).await?;
        if !self.has_table(&mut write.tx, from).await? {
            return ignore_if(ignore, missing(from));
        }
        let (_, schema) = self.fs.fetch_table_schema(from).await?;
        if schema
            .options()
            .get("lakestream.enabled")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        {
            return Err(Error::Unsupported {
                message: "Cannot rename a table while lakestream.enabled is true".into(),
            });
        }
        if self.occupied(&mut write.tx, to).await? {
            return Err(exists(to));
        }
        let changed = sqlx::query(self.dialect.sql(
            "UPDATE paimon_tables SET database_name=?,table_name=?
            WHERE catalog_key=? AND database_name=? AND table_name=?",
        ))
        .bind(to.database())
        .bind(to.object())
        .bind(&self.key)
        .bind(from.database())
        .bind(from.object())
        .execute(&mut *write.tx)
        .await
        .map_err(|e| if duplicate(&e) { exists(to) } else { e.into() })?;
        if changed.rows_affected() == 0 {
            return ignore_if(ignore, missing(from));
        }
        if self.sync {
            sqlx::query(self.dialect.sql(
                "UPDATE paimon_table_properties SET database_name=?,table_name=?
                WHERE catalog_key=? AND database_name=? AND table_name=?",
            ))
            .bind(to.database())
            .bind(to.object())
            .bind(&self.key)
            .bind(from.database())
            .bind(from.object())
            .execute(&mut *write.tx)
            .await?;
        }
        self.fs
            .file_io()
            .mkdirs_for_write(&self.fs.database_path(to.database()))
            .await?;
        self.fs.rename_table(from, to, false).await?;
        write.commit().await
    }

    async fn drop_table(&self, id: &Identifier, ignore: bool) -> Result<()> {
        check_object(id)?;
        let mut write = self.write(&[id]).await?;
        let result = self
            .object_query(
                "DELETE FROM paimon_tables
            WHERE catalog_key=? AND database_name=? AND table_name=?",
                id,
            )
            .execute(&mut *write.tx)
            .await?;
        if result.rows_affected() == 0 {
            return ignore_if(ignore, missing(id));
        }
        self.clear_properties(&mut write.tx, id).await?;
        self.fs
            .file_io()
            .delete_dir(&self.fs.table_path(id))
            .await?;
        write.commit().await
    }

    async fn create_view(&self, id: &Identifier, schema: ViewSchema, ignore: bool) -> Result<()> {
        check_object(id)?;
        let mut write = self.write(&[id]).await?;
        let conflict = || {
            ignore_if(
                ignore,
                Error::ViewAlreadyExist {
                    full_name: id.full_name(),
                },
            )
        };
        if self.occupied(&mut write.tx, id).await? {
            return conflict();
        }
        let json = serde_json::to_string(&schema).map_err(view_error)?;
        let result = self
            .object_query(
                "INSERT INTO paimon_views
            (catalog_key,database_name,view_name,view_schema) VALUES (?,?,?,?)",
                id,
            )
            .bind(json)
            .execute(&mut *write.tx)
            .await;
        match result {
            Err(e) if duplicate(&e) => return conflict(),
            other => other?,
        };
        write.commit().await
    }

    async fn get_view(&self, id: &Identifier) -> Result<View> {
        id.validate()?;
        let mut conn = self.pool.acquire().await?;
        let schema = self.view_schema(&mut conn, id).await?;
        Ok(View::new(id.clone(), schema))
    }

    async fn drop_view(&self, id: &Identifier, ignore: bool) -> Result<()> {
        check_object(id)?;
        let mut write = self.write(&[id]).await?;
        let result = self
            .object_query(
                "DELETE FROM paimon_views
            WHERE catalog_key=? AND database_name=? AND view_name=?",
                id,
            )
            .execute(&mut *write.tx)
            .await?;
        if result.rows_affected() == 0 {
            return ignore_if(
                ignore,
                Error::ViewNotExist {
                    full_name: id.full_name(),
                },
            );
        }
        write.commit().await
    }

    async fn list_views(&self, db: &str) -> Result<Vec<String>> {
        Ok(self.list_views_paged(db, None, None, None).await?.elements)
    }
}

fn view_error(error: serde_json::Error) -> Error {
    Error::DataInvalid {
        message: "Invalid JDBC view schema".into(),
        source: Some(Box::new(error)),
    }
}

impl JdbcCatalog {
    async fn view_schema(&self, conn: &mut AnyConnection, id: &Identifier) -> Result<ViewSchema> {
        let row = self.object_query(
            "SELECT view_schema FROM paimon_views WHERE catalog_key=? AND database_name=? AND view_name=?", id)
            .fetch_optional(conn).await?
            .ok_or_else(|| Error::ViewNotExist { full_name: id.full_name() })?;
        serde_json::from_str(&row.try_get::<String, _>(0)?).map_err(view_error)
    }

    /// Apply option, comment and dialect changes as a single update.
    pub async fn alter_view(
        &self,
        id: &Identifier,
        changes: Vec<ViewChange>,
        ignore: bool,
    ) -> Result<()> {
        check_object(id)?;
        let mut write = self.write(&[id]).await?;
        let mut schema = match self.view_schema(&mut write.tx, id).await {
            Err(Error::ViewNotExist { .. }) if ignore => return Ok(()),
            result => result?,
        };
        schema.apply_changes(changes)?;
        sqlx::query(self.dialect.sql(
            "UPDATE paimon_views SET view_schema=?
            WHERE catalog_key=? AND database_name=? AND view_name=?",
        ))
        .bind(serde_json::to_string(&schema).map_err(view_error)?)
        .bind(&self.key)
        .bind(id.database())
        .bind(id.object())
        .execute(&mut *write.tx)
        .await?;
        write.commit().await
    }

    /// Rename a view, optionally moving it into another database.
    pub async fn rename_view(
        &self,
        from: &Identifier,
        to: &Identifier,
        ignore: bool,
    ) -> Result<()> {
        check_object(from)?;
        check_object(to)?;
        let mut write = self.write(&[from, to]).await?;
        let missing = || {
            ignore_if(
                ignore,
                Error::ViewNotExist {
                    full_name: from.full_name(),
                },
            )
        };
        let conflict = || Error::ViewAlreadyExist {
            full_name: to.full_name(),
        };
        if !self.has_view(&mut write.tx, from).await? {
            return missing();
        }
        if self.occupied(&mut write.tx, to).await? {
            return Err(conflict());
        }
        let result = sqlx::query(self.dialect.sql(
            "UPDATE paimon_views SET database_name=?,view_name=?
            WHERE catalog_key=? AND database_name=? AND view_name=?",
        ))
        .bind(to.database())
        .bind(to.object())
        .bind(&self.key)
        .bind(from.database())
        .bind(from.object())
        .execute(&mut *write.tx)
        .await
        .map_err(|e| if duplicate(&e) { conflict() } else { e.into() })?;
        if result.rows_affected() == 0 {
            return missing();
        }
        write.commit().await
    }

    /// Fetch view definitions for a page of names, ignoring concurrent drops.
    pub async fn list_view_details_paged(
        &self,
        db: &str,
        max_results: Option<u32>,
        token: Option<&str>,
        pattern: Option<&str>,
    ) -> Result<PagedList<View>> {
        let page = self
            .list_views_paged(db, max_results, token, pattern)
            .await?;
        let mut views = Vec::with_capacity(page.elements.len());
        for name in page.elements {
            match self.get_view(&Identifier::new(db, name)).await {
                Err(Error::ViewNotExist { .. }) => continue,
                view => views.push(view?),
            }
        }
        Ok(PagedList::new(views, page.next_page_token))
    }

    /// Page by the last returned name, with an optional SQL LIKE pattern.
    pub async fn list_views_paged(
        &self,
        db: &str,
        max_results: Option<u32>,
        token: Option<&str>,
        pattern: Option<&str>,
    ) -> Result<PagedList<String>> {
        Identifier::validate_database_name(db)?;
        if db == "sys" {
            return Ok(PagedList::new(Vec::new(), None));
        }
        let mut conn = self.pool.acquire().await?;
        self.require_database(&mut conn, db).await?;
        let limit = max_results
            .filter(|n| *n > 0)
            .map(i64::from)
            .unwrap_or(i64::MAX - 1);
        let pattern = pattern.filter(|s| !s.is_empty()).unwrap_or("%");
        let mut names: Vec<String> = sqlx::query_scalar(self.dialect.sql(
            "SELECT view_name FROM paimon_views
            WHERE catalog_key=? AND database_name=? AND view_name LIKE ? AND view_name>?
            ORDER BY view_name LIMIT ?",
        ))
        .bind(&self.key)
        .bind(db)
        .bind(pattern)
        .bind(token.unwrap_or(""))
        .bind(limit + 1)
        .fetch_all(&mut *conn)
        .await?;
        let next = if names.len() as i64 > limit {
            names.pop();
            names.last().cloned()
        } else {
            None
        };
        Ok(PagedList::new(names, next))
    }
}
