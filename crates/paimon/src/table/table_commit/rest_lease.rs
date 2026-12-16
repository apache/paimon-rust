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

//! Retry leases for catalog-managed tables. The first publication is optimistic.
//! See Java RESTCatalogLock and FileStoreCommitImpl.

use super::TableCommit;
use crate::api::{rest_api::RESTApi, RestError};
use crate::catalog::Identifier;
use crate::{Error, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{timeout, Instant};

pub(super) struct CommitLock {
    api: Arc<RESTApi>,
    identifier: Identifier,
    uuid: String,
    user: String,
    started: Instant,
    budget: Duration,
}

pub(super) struct Lease {
    lock: Arc<CommitLock>,
    expires: watch::Receiver<Instant>,
    renewal: JoinHandle<()>,
}

fn invalid(message: &str) -> Error {
    Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

fn timed_out() -> Error {
    invalid("Timed out acquiring REST commit lease")
}

impl CommitLock {
    pub(super) fn new(commit: &TableCommit, user: &str) -> Result<Option<Arc<Self>>> {
        let options = commit.table.schema().options();
        let enabled = |key: &str| {
            options
                .get(key)
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
        };
        if !enabled("rest.commit.retry-acquire-lock") {
            return Ok(None);
        }
        if !enabled("rest.commit.lock-enabled") {
            return Err(invalid(
                "rest.commit.retry-acquire-lock requires rest.commit.lock-enabled on the table.",
            ));
        }
        let env = commit
            .table
            .rest_env()
            .ok_or_else(|| invalid("REST commit leases require a REST catalog."))?;
        if env.uuid().is_empty() || user.is_empty() {
            return Err(invalid(
                "A commit lease requires a table UUID and commit user.",
            ));
        }
        Ok(Some(Arc::new(Self {
            api: Arc::clone(env.api()),
            identifier: env.identifier().with_branch(commit.table.branch())?,
            uuid: env.uuid().to_owned(),
            user: user.to_owned(),
            started: Instant::now(),
            budget: Duration::from_millis(commit.commit_timeout_ms),
        })))
    }

    fn remaining(&self) -> Result<Duration> {
        self.budget
            .checked_sub(self.started.elapsed())
            .filter(|d| !d.is_zero())
            .ok_or_else(timed_out)
    }

    pub(super) async fn wait(&self, commit: &TableCommit, retry: u32) -> Result<()> {
        timeout(self.remaining()?, commit.commit_retry_wait(retry))
            .await
            .map_err(|_| timed_out())
    }

    async fn request(&self, renew: bool) -> Result<Option<Instant>> {
        let start = Instant::now();
        let suffix = if renew { "/renew" } else { "" };
        let grant = self
            .api
            .commit_lock(&self.identifier, &self.uuid, &self.user, suffix)
            .await?;
        if grant["acquired"].as_bool() == Some(false) {
            return Ok(None);
        }
        if grant["acquired"].as_bool() != Some(true)
            || grant["commitUser"].as_str() != Some(&self.user)
        {
            return Err(invalid("Invalid REST commit lease grant"));
        }
        // Include request latency in the lease lifetime. No clock synchronization is required.
        let expiry = grant["leaseMillis"]
            .as_i64()
            .filter(|v| *v > 0)
            .and_then(|v| start.checked_add(Duration::from_millis(v as u64)))
            .filter(|t| *t > Instant::now())
            .ok_or_else(|| invalid("Invalid or expired REST commit lease"))?;
        Ok(Some(expiry))
    }

    pub(super) async fn acquire(
        self: &Arc<Self>,
        commit: &TableCommit,
        retries: &mut u32,
    ) -> Result<Lease> {
        loop {
            let grant = timeout(self.remaining()?, self.request(false))
                .await
                .unwrap_or_else(|_| Err(timed_out()));
            let expiry = match grant {
                Ok(Some(expiry)) => expiry,
                Ok(None) => {
                    if *retries >= commit.commit_max_retries {
                        return Err(invalid("Retry limit reached acquiring REST commit lease"));
                    }
                    self.wait(commit, *retries).await?;
                    *retries += 1;
                    continue;
                }
                Err(error) => {
                    // A lost or malformed response may have followed a grant.
                    if !matches!(
                        error,
                        Error::RestApi {
                            source: RestError::BadRequest { .. }
                                | RestError::NotAuthorized { .. }
                                | RestError::Forbidden { .. }
                                | RestError::NoSuchResource { .. }
                                | RestError::AlreadyExists { .. }
                        }
                    ) {
                        self.release().await;
                    }
                    return Err(error);
                }
            };
            if let Err(error) = self.remaining() {
                self.release().await;
                return Err(error);
            }
            let (sender, expires) = watch::channel(expiry);
            let lock = Arc::clone(self);
            let renewal = tokio::spawn(async move {
                let mut until = expiry;
                loop {
                    let wait = until.saturating_duration_since(Instant::now()) / 3;
                    tokio::time::sleep(wait.max(Duration::from_millis(1))).await;
                    if Instant::now() >= until {
                        return;
                    }
                    let Ok(Ok(Some(next))) =
                        tokio::time::timeout_at(until, lock.request(true)).await
                    else {
                        return;
                    };
                    if Instant::now() >= until || sender.send(next).is_err() {
                        return;
                    }
                    until = next;
                }
            });
            return Ok(Lease {
                lock: Arc::clone(self),
                expires,
                renewal,
            });
        }
    }

    async fn release(&self) {
        // Cleanup must never turn a successful CAS into a publication retry.
        let request = self
            .api
            .commit_lock(&self.identifier, &self.uuid, &self.user, "/release");
        if !matches!(timeout(Duration::from_secs(1), request).await, Ok(Ok(_))) {
            log::warn!(
                "Failed to release REST commit lease for {}",
                self.identifier.full_name()
            );
        }
    }
}

impl Lease {
    pub(super) fn check(&self) -> Result<()> {
        if self.expires.has_changed().is_err() || Instant::now() >= *self.expires.borrow() {
            return Err(invalid("REST commit lease expired or renewal failed"));
        }
        Ok(())
    }

    pub(super) async fn close(lease: &mut Option<Self>) {
        if let Some(held) = lease.take() {
            held.renewal.abort();
            held.lock.release().await;
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        // A cancelled commit must never leave a task extending its lease.
        self.renewal.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::Options;
    use axum::{http::Uri, routing::post, Json, Router};
    use serde_json::{json, Value};
    use std::sync::Mutex;

    async fn server(replies: Vec<Value>) -> (Arc<CommitLock>, Arc<Mutex<Vec<String>>>) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let received = calls.clone();
        let router = Router::new().fallback(post(move |uri: Uri, Json(body): Json<Value>| {
            assert_eq!(body, json!({"tableId":"uuid", "commitUser":"writer"}));
            let reply = {
                let mut log = received.lock().unwrap();
                log.push(uri.path().to_owned());
                replies[log.len() - 1].clone()
            };
            async move { Json(reply) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut options = Options::new();
        options.set("uri", format!("http://{}", listener.local_addr().unwrap()));
        options.set("token.provider", "bear");
        options.set("token", "test_token");
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let lock = Arc::new(CommitLock {
            api: Arc::new(RESTApi::new(options, false).await.unwrap()),
            identifier: Identifier::new("default", "t").with_branch("dev").unwrap(),
            uuid: "uuid".to_owned(),
            user: "writer".to_owned(),
            started: Instant::now(),
            budget: Duration::from_secs(10),
        });
        (lock, calls)
    }

    fn writer() -> TableCommit {
        let mut commit = TableCommit::new(crate::table::query_auth_table(), "writer".into());
        commit.commit_max_retries = 2;
        commit.commit_min_retry_wait_ms = 1;
        commit
    }

    #[tokio::test]
    async fn busy_lease_consumes_retry_budget_without_releasing() {
        let (lock, calls) = server(vec![json!({"acquired": false}); 2]).await;
        let mut retries = 1;
        assert!(lock.acquire(&writer(), &mut retries).await.is_err());
        assert_eq!(retries, 2);
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(calls.iter().all(|path| path.ends_with("/commit-lock")));
    }

    #[tokio::test]
    async fn malformed_grant_is_released_and_never_used() {
        let (lock, calls) = server(vec![
            json!({"acquired":true, "commitUser":"writer", "leaseMillis":0}),
            json!({}),
        ])
        .await;
        let mut retries = 1;
        assert!(lock.acquire(&writer(), &mut retries).await.is_err());
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(calls[1].ends_with("/commit-lock/release"));
    }

    #[tokio::test]
    async fn lost_renewal_blocks_publication_and_releases_once() {
        let (lock, calls) = server(vec![
            json!({"acquired":true, "commitUser":"writer", "leaseMillis":1500}),
            json!({"acquired":false}),
            json!({}),
        ])
        .await;
        let mut retries = 1;
        let mut held = lock.acquire(&writer(), &mut retries).await.unwrap();
        held.check().unwrap();
        timeout(Duration::from_secs(5), &mut held.renewal)
            .await
            .unwrap()
            .unwrap();
        assert!(held.check().is_err());
        let mut lease = Some(held);
        Lease::close(&mut lease).await;
        Lease::close(&mut lease).await;
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(
            calls[0].ends_with("/databases/default/tables/t%24branch_dev/commit-lock"),
            "{calls:?}"
        );
        assert_eq!(calls[1], format!("{}/renew", calls[0]));
        assert_eq!(calls[2], format!("{}/release", calls[0]));
    }
}
