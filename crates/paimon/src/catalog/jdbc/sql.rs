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

//! Connection options, SQL dialect differences and the Java JdbcUtils schema.

use sqlx::any::AnyPoolOptions;
use sqlx::{AnyPool, AssertSqlSafe, SqlSafeStr, SqlStr};
use url::Url;

use crate::{CatalogOptions, Error, Options, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Dialect {
    Sqlite,
    Mysql,
    Postgres,
}

impl Dialect {
    pub(super) fn lock_contention(self, error: &sqlx::Error) -> bool {
        let Some(db) = error.as_database_error() else {
            return false;
        };
        match self {
            // SQLite reports extended codes. The low byte is BUSY or LOCKED.
            Self::Sqlite => db
                .code()
                .and_then(|s| s.parse::<u32>().ok())
                .is_some_and(|code| matches!(code & 0xff, 5 | 6)),
            Self::Mysql => db
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .is_some_and(|e| matches!(e.number(), 1205 | 1213)),
            Self::Postgres => matches!(db.code().as_deref(), Some("40P01" | "55P03")),
        }
    }

    // All statements are static templates where '?' denotes a bind parameter.
    // SQLx Any passes the placeholders through to the native driver unchanged.
    pub(super) fn sql(self, template: &'static str) -> SqlStr {
        if self != Self::Postgres {
            return template.into_sql_str();
        }
        let mut parts = template.split('?');
        let mut sql = parts.next().unwrap().to_owned();
        for (i, part) in parts.enumerate() {
            sql.push('$');
            sql.push_str(&(i + 1).to_string());
            sql.push_str(part);
        }
        AssertSqlSafe(sql).into_sql_str()
    }
}

pub(super) fn invalid(message: impl Into<String>) -> Error {
    Error::ConfigInvalid {
        message: message.into(),
    }
}

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Error::UnexpectedError {
            message: "JDBC catalog SQL operation failed".into(),
            source: Some(Box::new(error)),
        }
    }
}

pub(super) fn duplicate(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .is_some_and(|e| e.is_unique_violation())
}

pub(super) fn boolean(options: &Options, key: &str, default: bool) -> Result<bool> {
    match options.get(key) {
        None => Ok(default),
        Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
        Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
        _ => Err(invalid(format!("Expected true or false for '{key}'"))),
    }
}

pub(super) fn positive(options: &Options, key: &str, default: u32) -> Result<u32> {
    match options.get(key) {
        None => Ok(default),
        Some(value) => value
            .parse()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid(format!("Expected a positive integer for '{key}'"))),
    }
}

pub(super) fn connection_url(options: &Options) -> Result<(Dialect, Url)> {
    let uri = options
        .get(CatalogOptions::URI)
        .and_then(|s| s.strip_prefix("jdbc:"))
        .ok_or_else(|| invalid("JDBC catalog requires a 'uri' beginning with jdbc:"))?;
    let malformed = || invalid("Invalid JDBC connection URI");
    let mut url = Url::parse(uri).map_err(|_| malformed())?;
    let dialect = match url.scheme() {
        "sqlite" => {
            if url.path().is_empty() && url.host().is_none() {
                return Err(malformed());
            }
            // SQLite JDBC creates missing databases by default. SQLx opens
            // existing files only unless mode=rwc is specified.
            if !sqlite_memory(&url) && !url.query_pairs().any(|(k, _)| k == "mode") {
                url.query_pairs_mut().append_pair("mode", "rwc");
            }
            return Ok((Dialect::Sqlite, url));
        }
        "mysql" => Dialect::Mysql,
        "postgresql" => Dialect::Postgres,
        _ => {
            return Err(invalid(
                "Expected jdbc:sqlite:, jdbc:mysql: or jdbc:postgresql:",
            ))
        }
    };

    let mut props = options.extract_prefix_map("jdbc.");
    props.extend(url.query_pairs().into_owned());
    url.set_query(None);
    // Translate driver-specific JDBC spellings before SQLx silently ignores them.
    if dialect == Dialect::Postgres {
        if let Some(schema) = props.remove("currentSchema") {
            // SQLx escapes startup options, including spaces in a search path.
            props.insert("options[search_path]".into(), schema);
        }
        if let Some(ssl) = props.remove("ssl") {
            if (ssl.is_empty() || ssl.eq_ignore_ascii_case("true"))
                && !props.contains_key("ssl-mode")
            {
                props
                    .entry("sslmode".into())
                    .or_insert_with(|| "verify-full".into());
            }
        }
    } else if let Some(mode) = props.remove("sslMode") {
        props.remove("ssl-mode");
        props.insert("sslmode".into(), mode);
    }
    if let Some(host) = props.remove("host") {
        url.set_host(Some(&host)).map_err(|_| malformed())?;
    }
    if url.host().is_none() {
        return Err(malformed());
    }
    if let Some(port) = props.remove("port").filter(|_| url.port().is_none()) {
        url.set_port(Some(port.parse().map_err(|_| malformed())?))
            .map_err(|_| malformed())?;
    }
    if let Some(db) = props.remove("database").or(props.remove("dbname")) {
        if url.path().trim_matches('/').is_empty() {
            url.set_path(&db);
        }
    }
    // SQLx percent-decodes userinfo. Escape literal '%' before URL encoding.
    if let Some(user) = props.remove("user").or(props.remove("username")) {
        url.set_username(&user.replace('%', "%25"))
            .map_err(|_| malformed())?;
    }
    if let Some(password) = props.remove("password") {
        url.set_password(Some(&password.replace('%', "%25")))
            .map_err(|_| malformed())?;
    }
    if !props.is_empty() {
        url.query_pairs_mut().extend_pairs(props);
    }
    Ok((dialect, url))
}

fn sqlite_memory(url: &Url) -> bool {
    matches!(url.path(), ":memory:" | "file::memory:")
        || url.query_pairs().any(|(k, v)| k == "mode" && v == "memory")
}

pub(super) async fn connect(dialect: Dialect, url: Url, size: u32) -> Result<AnyPool> {
    sqlx::any::install_default_drivers();
    let pool = if dialect == Dialect::Sqlite && sqlite_memory(&url) {
        // Each new :memory: connection owns a different database.
        AnyPoolOptions::new()
            .max_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
    } else {
        AnyPoolOptions::new().max_connections(size)
    };
    Ok(pool.connect(url.as_str()).await?)
}

const TABLES: &str = "CREATE TABLE IF NOT EXISTS paimon_tables (
    catalog_key VARCHAR(255) NOT NULL, database_name VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL, PRIMARY KEY (catalog_key, database_name, table_name))";

const DATABASE_PROPERTIES: &str = "CREATE TABLE IF NOT EXISTS paimon_database_properties (
    catalog_key VARCHAR(255) NOT NULL, database_name VARCHAR(255) NOT NULL,
    property_key VARCHAR(255), property_value VARCHAR(1000),
    PRIMARY KEY (catalog_key, database_name, property_key))";

const TABLE_PROPERTIES: &str = "CREATE TABLE IF NOT EXISTS paimon_table_properties (
    catalog_key VARCHAR(255) NOT NULL, database_name VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL, property_key VARCHAR(255) NOT NULL,
    property_value VARCHAR(1000),
    PRIMARY KEY (catalog_key, database_name, table_name, property_key))";

// The DDL recommended by Paimon's JDBC catalog documentation for MySQL
// utf8mb4, where four VARCHAR(255) keys exceed InnoDB's 3072-byte limit.
const MYSQL_TABLE_PROPERTIES: &str = "CREATE TABLE IF NOT EXISTS paimon_table_properties (
    catalog_key VARCHAR(64) NOT NULL, database_name VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL, property_key VARCHAR(194) NOT NULL,
    property_value VARCHAR(1000),
    PRIMARY KEY (catalog_key, database_name, table_name, property_key))";

const VIEWS: &str = "CREATE TABLE IF NOT EXISTS paimon_views (
    catalog_key VARCHAR(255) NOT NULL, database_name VARCHAR(255) NOT NULL,
    view_name VARCHAR(255) NOT NULL, view_schema TEXT NOT NULL,
    PRIMARY KEY (catalog_key, database_name, view_name))";

pub(super) async fn initialize(pool: &AnyPool, sync: bool, lock_length: Option<u32>) -> Result<()> {
    // Existing Java catalogs can be opened by users without CREATE privileges.
    let mut conn = pool.acquire().await?;
    for (probe, ddl) in [
        ("SELECT 1 FROM paimon_tables WHERE 1=0", TABLES),
        (
            "SELECT 1 FROM paimon_database_properties WHERE 1=0",
            DATABASE_PROPERTIES,
        ),
        ("SELECT 1 FROM paimon_views WHERE 1=0", VIEWS),
    ] {
        if sqlx::query(probe).execute(&mut *conn).await.is_err() {
            sqlx::query(ddl).execute(&mut *conn).await?;
        }
    }
    if sync
        && sqlx::query("SELECT 1 FROM paimon_table_properties WHERE 1=0")
            .execute(&mut *conn)
            .await
            .is_err()
    {
        if let Err(err) = sqlx::query(TABLE_PROPERTIES).execute(&mut *conn).await {
            let key_too_long = err
                .as_database_error()
                .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                .is_some_and(|e| e.number() == 1071);
            if !key_too_long {
                return Err(Error::UnexpectedError {
                    message: "Cannot create paimon_table_properties. Set sync-all-properties=false to disable property sync".into(),
                    source: Some(Box::new(err)),
                });
            }
            sqlx::query(MYSQL_TABLE_PROPERTIES)
                .execute(&mut *conn)
                .await?;
        }
    }
    if let Some(length) = lock_length {
        if sqlx::query("SELECT 1 FROM paimon_distributed_locks WHERE 1=0")
            .execute(&mut *conn)
            .await
            .is_err()
        {
            sqlx::query(AssertSqlSafe(format!(
                "CREATE TABLE IF NOT EXISTS paimon_distributed_locks (
                lock_id VARCHAR({length}) NOT NULL PRIMARY KEY,
                acquired_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
                expire_time_seconds BIGINT DEFAULT 0 NOT NULL, lock_owner VARCHAR(36))"
            )))
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}
