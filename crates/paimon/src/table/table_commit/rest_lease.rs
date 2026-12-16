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
use crate::api::rest_api::RESTApi;
use crate::catalog::Identifier;
use crate::{Error, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, watch};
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

struct Grant {
    duration: Duration,
    expires: Instant,
}

pub(super) struct Lease {
    expires: watch::Receiver<Option<Instant>>,
    worker: JoinHandle<()>,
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
        // Java installs RESTCatalogLockFactory only for catalog-managed tables.
        // Filesystem and external tables publish by rename, even if their
        // stored schema contains options from the REST catalog.
        let Some(env) = commit.table.rest_env() else {
            return Ok(None);
        };
        let options = commit.table.schema().options();
        let enabled = |key: &str| match options.get(key) {
            None => Ok(false),
            Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
            Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
            Some(value) => Err(Error::ConfigInvalid {
                message: format!("{key} must be true or false, got {value}"),
            }),
        };
        if !enabled("rest.commit.retry-acquire-lock")? {
            return Ok(None);
        }
        if !enabled("rest.commit.lock-enabled")? {
            return Err(invalid(
                "rest.commit.retry-acquire-lock requires rest.commit.lock-enabled on the table.",
            ));
        }
        // An invalid explicit timeout must not become an unbounded busy poll.
        if options.contains_key("commit.timeout") && commit.commit_timeout_ms > i64::MAX as u64 {
            return Err(Error::ConfigInvalid {
                message: "Invalid commit.timeout for REST commit leases".into(),
            });
        }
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

    async fn request(&self, renew: bool) -> Result<Option<Grant>> {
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
        let duration = grant["leaseMillis"]
            .as_i64()
            .filter(|v| *v > 0)
            .map(|v| Duration::from_millis(v as u64))
            .ok_or_else(|| invalid("Invalid REST commit lease duration"))?;
        let expires = start
            .checked_add(duration)
            .filter(|t| *t > Instant::now())
            .ok_or_else(|| invalid("Invalid or expired REST commit lease"))?;
        Ok(Some(Grant { duration, expires }))
    }

    async fn acquire(self: &Arc<Self>) -> Result<Lease> {
        // Keep the RPC and its cleanup in the same task. Cancellation can
        // happen after the server granted the lease but before the reply.
        let lock = Arc::clone(self);
        let (ready, pending) = oneshot::channel();
        let worker = tokio::spawn(async move {
            let grant = match lock.acquire_grant(|| ready.is_closed()).await {
                Ok(grant) => grant,
                Err(error) => {
                    let _ = ready.send(Err(error));
                    return;
                }
            };
            let (sender, expires) = watch::channel(Some(grant.expires));
            // Dropping the only receiver closes the scope even when the
            // caller is cancelled during preparation or publication.
            if ready.send(Ok(expires)).is_ok() {
                tokio::select! {
                    biased;
                    _ = sender.closed() => {}
                    _ = lock.renew(grant, &sender) => {
                        sender.send_replace(None);
                        sender.closed().await;
                    }
                }
            }
            lock.release().await;
        });
        let expires = pending
            .await
            .map_err(|_| invalid("REST commit lease worker stopped"))??;
        Ok(Lease { expires, worker })
    }

    async fn acquire_grant(&self, cancelled: impl Fn() -> bool) -> Result<Grant> {
        while !cancelled() {
            let grant = timeout(self.remaining()?, self.request(false))
                .await
                .unwrap_or_else(|_| Err(timed_out()));
            let grant = match grant {
                Ok(Some(grant)) => grant,
                Ok(None) => {
                    // Java polls within a single acquisition. A busy writer owns the
                    // lease, so neither release it nor spend a publication retry.
                    let wait = self.remaining()?.min(Duration::from_millis(100));
                    tokio::time::sleep(wait).await;
                    continue;
                }
                Err(error) => {
                    // As in RESTCatalogLock.acquire, clean up a possible
                    // partial acquisition while preserving the original error.
                    self.release().await;
                    return Err(error);
                }
            };
            if let Err(error) = self.remaining() {
                self.release().await;
                return Err(error);
            }
            return Ok(grant);
        }
        Err(invalid("REST commit lease acquisition cancelled"))
    }

    async fn renew(&self, mut grant: Grant, sender: &watch::Sender<Option<Instant>>) {
        loop {
            let wait = grant.expires.saturating_duration_since(Instant::now()) / 3;
            tokio::time::sleep(wait.max(Duration::from_millis(1))).await;
            if Instant::now() >= grant.expires {
                return;
            }
            // A successful renewal starts at the request time and may arrive
            // after the old deadline. Until it arrives, publication still checks
            // the old deadline. A changed duration invalidates the whole scope.
            let Ok(Ok(Some(next))) = timeout(grant.duration, self.request(true)).await else {
                return;
            };
            if next.duration != grant.duration || sender.send(Some(next.expires)).is_err() {
                return;
            }
            grant = next;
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

impl TableCommit {
    /// Called after a failed attempt with at least one retry left. Acquisition
    /// errors consume retries without replacing the previous publication state.
    pub(super) async fn wait_for_commit_retry(
        &self,
        lock: Option<&Arc<CommitLock>>,
        retries: &mut u32,
    ) -> Result<Option<Lease>> {
        let Some(lock) = lock else {
            self.commit_retry_wait(*retries).await;
            *retries += 1;
            return Ok(None);
        };
        loop {
            timeout(lock.remaining()?, self.commit_retry_wait(*retries))
                .await
                .map_err(|_| timed_out())?;
            *retries += 1;
            match lock.acquire().await {
                Ok(lease) => return Ok(Some(lease)),
                Err(error) if *retries >= self.commit_max_retries || lock.remaining().is_err() => {
                    return Err(error);
                }
                Err(error) => log::warn!("Failed to acquire REST commit lease: {error}"),
            }
        }
    }
}

impl Lease {
    pub(super) fn check(&self) -> Result<()> {
        if self.expires.has_changed().is_err()
            || self
                .expires
                .borrow()
                .is_none_or(|until| Instant::now() >= until)
        {
            return Err(invalid("REST commit lease expired or renewal failed"));
        }
        Ok(())
    }

    pub(super) async fn close(lease: &mut Option<Self>) {
        if let Some(Lease { expires, worker }) = lease.take() {
            drop(expires);
            let _ = worker.await;
        }
    }
}

#[cfg(test)]
mod publication_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RestError;
    use crate::common::Options;
    use axum::http::{StatusCode, Uri};
    use axum::{routing::post, Json, Router};
    use serde_json::{json, Value};
    use std::sync::Mutex;

    async fn server(replies: Vec<Value>) -> (Arc<CommitLock>, Arc<Mutex<Vec<String>>>) {
        server_with_delay(replies, "", Duration::ZERO).await
    }

    async fn server_with_delay(
        replies: Vec<Value>,
        suffix: &'static str,
        delay: Duration,
    ) -> (Arc<CommitLock>, Arc<Mutex<Vec<String>>>) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let received = calls.clone();
        let router = Router::new().fallback(post(move |uri: Uri, Json(body): Json<Value>| {
            assert_eq!(body, json!({"tableId":"uuid", "commitUser":"writer"}));
            let reply = {
                let mut log = received.lock().unwrap();
                log.push(uri.path().to_owned());
                replies[log.len() - 1].clone()
            };
            async move {
                if uri.path().ends_with(suffix) && !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let status = reply["code"].as_u64().unwrap_or(200) as u16;
                (StatusCode::from_u16(status).unwrap(), Json(reply))
            }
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

    #[tokio::test]
    async fn lease_options_are_validated_only_for_managed_tables() {
        let table = crate::table::rest_query_auth_table().await;
        let retry = "rest.commit.retry-acquire-lock";
        let capability = "rest.commit.lock-enabled";
        let enabled = std::collections::HashMap::from([
            (retry.into(), "TRUE".into()),
            (capability.into(), "True".into()),
        ]);
        for (option, value) in [
            (retry, "ture"),
            (retry, " true "),
            (capability, "1"),
            ("commit.timeout", "-1"),
        ] {
            let mut options = enabled.clone();
            options.insert(option.into(), value.into());
            let table = table.copy_with_options(options);
            let commit = TableCommit::new(table, "writer".into());
            assert!(matches!(
                CommitLock::new(&commit, "writer"),
                Err(Error::ConfigInvalid { message }) if message.contains(option)
            ));
        }
        let managed = TableCommit::new(table.copy_with_options(enabled.clone()), "writer".into());
        assert!(CommitLock::new(&managed, "writer").unwrap().is_some());
        assert!(CommitLock::new(&managed, "").is_err());
        let local = crate::table::query_auth_table().copy_with_options(enabled);
        let local = TableCommit::new(local, "writer".into());
        assert!(CommitLock::new(&local, "writer").unwrap().is_none());
        let commit = TableCommit::new(table, "writer".into());
        assert!(CommitLock::new(&commit, "writer").unwrap().is_none());
    }

    #[tokio::test]
    async fn busy_lease_polls_within_the_same_publication_retry() {
        let (lock, calls) = server(vec![
            json!({"acquired": false}),
            json!({"acquired":true, "commitUser":"writer", "leaseMillis":60000}),
            json!({}),
        ])
        .await;
        let mut commit = TableCommit::new(crate::table::query_auth_table(), "writer".into());
        commit.commit_max_retries = 1;
        let mut retries = 0;
        let mut lease = commit
            .wait_for_commit_retry(Some(&lock), &mut retries)
            .await
            .unwrap();
        assert_eq!(retries, 1);
        Lease::close(&mut lease).await;
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls[0].ends_with("/commit-lock"));
        assert_eq!(calls[1], calls[0]);
        assert_eq!(calls[2], format!("{}/release", calls[0]));
    }

    #[tokio::test]
    async fn failed_cleanup_preserves_the_acquisition_error() {
        let (lock, calls) = server(vec![
            json!({"code":403, "message":"denied"}),
            json!({"code":500, "message":"cleanup failed"}),
        ])
        .await;
        assert!(matches!(
            lock.acquire().await,
            Err(Error::RestApi {
                source: RestError::Forbidden { .. }
            })
        ));
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1], format!("{}/release", calls[0]));
    }

    #[tokio::test]
    async fn malformed_grant_is_released_and_never_used() {
        let (lock, calls) = server(vec![
            json!({"acquired":true, "commitUser":"writer", "leaseMillis":0}),
            json!({}),
        ])
        .await;
        assert!(lock.acquire().await.is_err());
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
        let mut held = lock.acquire().await.unwrap();
        held.check().unwrap();
        timeout(Duration::from_secs(5), held.expires.changed())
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

    #[tokio::test]
    async fn changed_duration_invalidates_the_lease() {
        let (lock, _) = server(vec![
            json!({"acquired":true, "commitUser":"writer", "leaseMillis":1500}),
            json!({"acquired":true, "commitUser":"writer", "leaseMillis":60000}),
            json!({}),
        ])
        .await;
        let mut held = lock.acquire().await.unwrap();
        timeout(Duration::from_secs(5), held.expires.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(held.check().is_err());
        Lease::close(&mut Some(held)).await;
    }

    #[tokio::test]
    async fn renewal_can_arrive_after_the_previous_deadline() {
        let grant = json!({"acquired":true, "commitUser":"writer", "leaseMillis":3000});
        let (lock, _) = server_with_delay(
            vec![grant.clone(), grant, json!({})],
            "/renew",
            Duration::from_millis(2200),
        )
        .await;
        let mut held = lock.acquire().await.unwrap();
        let old = held.expires.borrow().unwrap();
        timeout(Duration::from_secs(6), held.expires.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(Instant::now() >= old);
        held.check().unwrap();
        Lease::close(&mut Some(held)).await;
    }

    #[tokio::test]
    async fn cancellation_during_acquisition_releases_a_late_grant() {
        let (lock, calls) = server_with_delay(
            vec![
                json!({"acquired":true, "commitUser":"writer", "leaseMillis":60000}),
                json!({}),
            ],
            "/commit-lock",
            Duration::from_millis(500),
        )
        .await;
        let owner = tokio::spawn(async move { lock.acquire().await });
        wait_for_calls(&calls, 1).await;
        owner.abort();
        assert!(matches!(owner.await, Err(error) if error.is_cancelled()));
        wait_for_calls(&calls, 2).await;
        assert!(calls.lock().unwrap()[1].ends_with("/commit-lock/release"));
    }

    #[tokio::test]
    async fn cancelling_a_lease_holder_releases_without_waiting_for_expiry() {
        let (lock, calls) = server(vec![
            json!({"acquired":true, "commitUser":"writer", "leaseMillis":60000}),
            json!({}),
        ])
        .await;
        let held = lock.acquire().await.unwrap();
        let owner = tokio::spawn(async move {
            let _lease = held;
            std::future::pending::<()>().await;
        });
        owner.abort();
        assert!(owner.await.unwrap_err().is_cancelled());
        wait_for_calls(&calls, 2).await;
        assert!(calls.lock().unwrap()[1].ends_with("/commit-lock/release"));
    }

    async fn wait_for_calls(calls: &Mutex<Vec<String>>, count: usize) {
        timeout(Duration::from_secs(5), async {
            while calls.lock().unwrap().len() < count {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}
