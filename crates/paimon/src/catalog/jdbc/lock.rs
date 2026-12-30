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

//! Coordinate JDBC writers using the same keys and expiration rules as Java.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::{Any, Transaction};

use super::sql::{boolean, duplicate, invalid, positive, Dialect};
use super::JdbcCatalog;
use crate::catalog::Identifier;
use crate::spec::{parse_duration_millis, PartitionStatistics, Snapshot};
use crate::table::{RenamingSnapshotCommit, SnapshotCommit, SnapshotManager};
use crate::{Error, Options, Result};

#[derive(Clone, Debug)]
pub(super) struct LockOptions {
    pub length: u32,
    timeout: Duration,
    max_sleep: Duration,
}

impl LockOptions {
    pub(super) fn parse(options: &Options, warehouse: &str) -> Result<Option<Self>> {
        let object_store = warehouse
            .split_once("://")
            .is_some_and(|(scheme, _)| !matches!(scheme, "file" | "memory" | "hdfs"));
        if !boolean(options, "lock.enabled", object_store)? {
            return Ok(None);
        }
        if options.get("lock.type").is_some_and(|v| v != "jdbc") {
            return Err(invalid("JDBC catalog only supports lock.type=jdbc"));
        }
        let duration = |key, default| {
            parse_duration_millis(&options.get_or_default(key, default))
                .filter(|ms| *ms > 0)
                .map(Duration::from_millis)
                .ok_or_else(|| invalid(format!("Invalid positive duration for '{key}'")))
        };
        Ok(Some(Self {
            length: positive(options, "lock-key-max-length", 255)?,
            timeout: duration("lock-acquire-timeout", "8 min")?,
            max_sleep: duration("lock-check-max-sleep", "8 s")?,
        }))
    }
}

pub(super) struct Write {
    pub tx: Transaction<'static, Any>,
    dialect: Dialect,
    locks: Vec<String>,
}

impl Write {
    pub async fn commit(mut self) -> Result<()> {
        for key in self.locks {
            sqlx::query(
                self.dialect
                    .sql("DELETE FROM paimon_distributed_locks WHERE lock_id=?"),
            )
            .bind(key)
            .execute(&mut *self.tx)
            .await?;
        }
        self.tx.commit().await?;
        Ok(())
    }
}

impl JdbcCatalog {
    pub(super) async fn begin(&self) -> sqlx::Result<Transaction<'static, Any>> {
        // In SQLite's rollback journal mode IMMEDIATE still lets readers
        // block COMMIT after the warehouse files have already been changed.
        match self.dialect {
            Dialect::Sqlite => self.pool.begin_with("BEGIN EXCLUSIVE").await,
            _ => self.pool.begin().await,
        }
    }

    pub(super) async fn lock_database(
        &self,
        tx: &mut Transaction<'_, Any>,
        db: &str,
    ) -> Result<()> {
        if self.dialect == Dialect::Sqlite {
            return Ok(());
        }
        // A Java database may have no property rows at all. PostgreSQL row
        // locks cannot cover missing keys, so lock the same namespace even
        // when concurrent DDL inserts or deletes its first property.
        if self.dialect == Dialect::Postgres {
            self.query("SELECT 1 FROM pg_advisory_xact_lock(hashtext(?), hashtext(?))")
                .bind(db)
                .execute(&mut **tx)
                .await?;
            return Ok(());
        }
        // InnoDB gap locks on absent table/view rows can deadlock competing
        // creators. Lock the database marker with an upsert instead. Remove
        // only our own temporary marker before existence checks: InnoDB keeps
        // its exclusive record lock until the transaction ends.
        let marker = uuid::Uuid::new_v4().to_string();
        self.query(
            "INSERT INTO paimon_database_properties
             (catalog_key,database_name,property_key,property_value) VALUES (?,?,'exists',?)
             ON DUPLICATE KEY UPDATE property_value=property_value",
        )
        .bind(db)
        .bind(&marker)
        .execute(&mut **tx)
        .await?;
        self.query(
            "DELETE FROM paimon_database_properties
             WHERE catalog_key=? AND database_name=? AND property_key='exists' AND property_value=?",
        )
        .bind(db)
        .bind(&marker)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    pub(super) async fn write(&self, ids: &[&Identifier]) -> Result<Write> {
        let mut ids = ids.to_vec();
        ids.sort_unstable();
        ids.dedup();
        let mut write = self.lock(&ids).await?;
        let mut previous = None;
        for id in ids {
            if previous != Some(id.database()) {
                self.lock_database(&mut write.tx, id.database()).await?;
                previous = Some(id.database());
            }
        }
        Ok(write)
    }

    async fn lock(&self, ids: &[&Identifier]) -> Result<Write> {
        let Some(config) = &self.locks else {
            return Ok(Write {
                tx: self.begin().await?,
                dialect: self.dialect,
                locks: vec![],
            });
        };
        let mut keys: Vec<_> = ids
            .iter()
            .map(|id| format!("{}.{}.{}", self.key, id.database(), id.object()))
            .collect();
        // A rename's two identifiers can encode to the same dotted Java lock key.
        keys.dedup();
        let acquire = async {
            let mut sleep = Duration::from_millis(100);
            loop {
                match self.try_lock(&keys).await {
                    Ok(Some(tx)) => {
                        return Ok(Write {
                            tx,
                            dialect: self.dialect,
                            locks: keys,
                        })
                    }
                    Ok(None) => {}
                    Err(e) if self.dialect.lock_contention(&e) => {}
                    Err(e) => return Err(e.into()),
                }
                tokio::time::sleep(sleep.min(config.max_sleep)).await;
                sleep = sleep.saturating_mul(2).min(config.max_sleep);
            }
        };
        tokio::time::timeout(config.timeout, acquire)
            .await
            .map_err(|_| Error::UnexpectedError {
                message: format!("Timed out acquiring JDBC lock for {ids:?}"),
                source: None,
            })?
    }

    // Reserve the lock primary key until commit. A Java INSERT waits for
    // the same key, and disconnect/cancellation rolls back the reservation.
    // No committed Rust lease needs a background renewal worker.
    pub(super) async fn try_lock(
        &self,
        keys: &[String],
    ) -> sqlx::Result<Option<Transaction<'static, Any>>> {
        let mut tx = self.begin().await?;
        let expired = match self.dialect {
            Dialect::Sqlite => {
                "DELETE FROM paimon_distributed_locks WHERE lock_id=? AND
                strftime('%s','now') - strftime('%s',acquired_at) > expire_time_seconds"
            }
            Dialect::Postgres => {
                "DELETE FROM paimon_distributed_locks WHERE lock_id=? AND
                EXTRACT(EPOCH FROM (clock_timestamp() - acquired_at)) > expire_time_seconds"
            }
            Dialect::Mysql => {
                "DELETE FROM paimon_distributed_locks WHERE lock_id=? AND
                TIMESTAMPDIFF(SECOND, acquired_at, NOW()) > expire_time_seconds"
            }
        };
        for key in keys {
            sqlx::query(self.dialect.sql(expired))
                .bind(key)
                .execute(&mut *tx)
                .await?;
            let result = sqlx::query(self.dialect.sql(
                "INSERT INTO paimon_distributed_locks (lock_id, expire_time_seconds) VALUES (?, 0)",
            ))
            .bind(key)
            .execute(&mut *tx)
            .await;
            match result {
                Err(e) if duplicate(&e) => return Ok(None),
                other => other?,
            };
        }
        Ok(Some(tx))
    }

    pub(crate) fn snapshot_commit(
        self: &Arc<Self>,
        id: &Identifier,
        manager: &SnapshotManager,
    ) -> Arc<dyn SnapshotCommit> {
        let inner = RenamingSnapshotCommit::new(manager.clone());
        if self.locks.is_none() {
            return Arc::new(inner);
        }
        Arc::new(JdbcSnapshotCommit {
            catalog: self.clone(),
            id: id.clone(),
            inner,
        })
    }
}

struct JdbcSnapshotCommit {
    catalog: Arc<JdbcCatalog>,
    id: Identifier,
    inner: RenamingSnapshotCommit,
}

#[async_trait]
impl SnapshotCommit for JdbcSnapshotCommit {
    async fn commit(
        &self,
        base: Option<&str>,
        snapshot: &Snapshot,
        branch: &str,
        statistics: &[PartitionStatistics],
    ) -> Result<bool> {
        let lock = self.catalog.lock(&[&self.id]).await?;
        let published = self
            .inner
            .commit(base, snapshot, branch, statistics)
            .await?;
        // Once published the caller must not treat a failed unlock as a failed commit.
        if let Err(error) = lock.commit().await {
            log::warn!(
                "Failed to release JDBC snapshot lock for {}: {error}",
                self.id
            );
        }
        Ok(published)
    }
}
