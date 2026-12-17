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

//! Process-level HTTP I/O concurrency governance, fork-safe endpoint connection
//! pooling, and request/body timeouts.

use std::collections::HashMap;
#[cfg(all(
    test,
    any(
        feature = "storage-azdls",
        feature = "storage-cos",
        feature = "storage-gcs",
        feature = "storage-obs",
        feature = "storage-oss",
        feature = "storage-s3"
    )
))]
use std::sync::Arc;
use std::time::Duration;

use crate::common::options::CatalogOptions;
use crate::error::Error;
use crate::Result;

pub(crate) const ENV_IO_HTTP_GOVERNANCE_ENABLED: &str = "PAIMON_IO_HTTP_GOVERNANCE_ENABLED";
pub(crate) const ENV_IO_HTTP_READ_CONCURRENCY: &str = "PAIMON_IO_HTTP_READ_CONCURRENCY";
pub(crate) const ENV_IO_HTTP_WRITE_CONCURRENCY: &str = "PAIMON_IO_HTTP_WRITE_CONCURRENCY";
pub(crate) const ENV_IO_HTTP_TIMEOUT: &str = "PAIMON_IO_HTTP_TIMEOUT";
pub(crate) const ENV_IO_HTTP_IO_TIMEOUT: &str = "PAIMON_IO_HTTP_IO_TIMEOUT";

pub(crate) const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(300);
pub(crate) const DEFAULT_HTTP_IO_TIMEOUT: Duration = Duration::from_secs(60);

#[cfg(test)]
#[derive(Clone)]
pub(crate) struct TestForkSlot {
    pid: u32,
    #[cfg(any(
        feature = "storage-azdls",
        feature = "storage-cos",
        feature = "storage-gcs",
        feature = "storage-obs",
        feature = "storage-oss",
        feature = "storage-s3"
    ))]
    registry_ptr: Arc<std::sync::atomic::AtomicPtr<transport::ProcessPoolRegistry>>,
}

#[cfg(test)]
tokio::task_local! {
    static TEST_FORK_SLOT: TestForkSlot;
}

#[cfg_attr(
    not(any(
        feature = "storage-azdls",
        feature = "storage-cos",
        feature = "storage-gcs",
        feature = "storage-obs",
        feature = "storage-oss",
        feature = "storage-s3"
    )),
    allow(dead_code)
)]
pub(crate) fn current_process_id() -> u32 {
    #[cfg(test)]
    if let Ok(pid) = TEST_FORK_SLOT.try_with(|slot| slot.pid) {
        return pid;
    }
    std::process::id()
}

/// Parsed HTTP governance settings from catalog or table options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpGovernanceConfig {
    pub enabled: bool,
    /// `None` means unlimited (`0`).
    pub read_max_concurrency: Option<usize>,
    /// `None` means unlimited (`0`).
    pub write_max_concurrency: Option<usize>,
    /// Per-attempt HTTP request/header timeout (`None` disables).
    pub timeout: Option<Duration>,
    /// Per-chunk HTTP body I/O timeout (`None` disables).
    pub io_timeout: Option<Duration>,
}

impl Default for HttpGovernanceConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            read_max_concurrency: None,
            write_max_concurrency: None,
            timeout: Some(DEFAULT_HTTP_TIMEOUT),
            io_timeout: Some(DEFAULT_HTTP_IO_TIMEOUT),
        }
    }
}

impl HttpGovernanceConfig {
    pub fn from_props(props: &HashMap<String, String>) -> Result<Self> {
        Self::from_props_with_env(props, |name| std::env::var(name).ok())
    }

    pub(crate) fn from_props_with_env(
        props: &HashMap<String, String>,
        env_lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let lookup = |opt_key: &str, env_key: &str| -> Option<String> {
            props
                .get(opt_key)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .or_else(|| {
                    env_lookup(env_key)
                        .map(|v| v.trim().to_string())
                        .filter(|v| !v.is_empty())
                })
        };

        let enabled = match lookup(
            CatalogOptions::IO_HTTP_GOVERNANCE_ENABLED,
            ENV_IO_HTTP_GOVERNANCE_ENABLED,
        ) {
            Some(raw) => parse_bool_option(CatalogOptions::IO_HTTP_GOVERNANCE_ENABLED, &raw)?,
            None => true,
        };

        let read_max_concurrency = match lookup(
            CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY,
            ENV_IO_HTTP_READ_CONCURRENCY,
        ) {
            Some(raw) => {
                parse_concurrency_option(CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY, &raw)?
            }
            None => None,
        };

        let write_max_concurrency = match lookup(
            CatalogOptions::IO_HTTP_WRITE_MAX_CONCURRENCY,
            ENV_IO_HTTP_WRITE_CONCURRENCY,
        ) {
            Some(raw) => {
                parse_concurrency_option(CatalogOptions::IO_HTTP_WRITE_MAX_CONCURRENCY, &raw)?
            }
            None => None,
        };

        let timeout = match lookup(CatalogOptions::IO_HTTP_TIMEOUT, ENV_IO_HTTP_TIMEOUT) {
            Some(raw) => parse_duration_option(CatalogOptions::IO_HTTP_TIMEOUT, &raw)?,
            None => Some(DEFAULT_HTTP_TIMEOUT),
        };

        let io_timeout = match lookup(CatalogOptions::IO_HTTP_IO_TIMEOUT, ENV_IO_HTTP_IO_TIMEOUT) {
            Some(raw) => parse_duration_option(CatalogOptions::IO_HTTP_IO_TIMEOUT, &raw)?,
            None => Some(DEFAULT_HTTP_IO_TIMEOUT),
        };

        Ok(Self {
            enabled,
            read_max_concurrency,
            write_max_concurrency,
            timeout,
            io_timeout,
        })
    }
}

fn parse_bool_option(key: &str, raw: &str) -> Result<bool> {
    if raw.eq_ignore_ascii_case("true") || raw == "1" {
        Ok(true)
    } else if raw.eq_ignore_ascii_case("false") || raw == "0" {
        Ok(false)
    } else {
        Err(Error::ConfigInvalid {
            message: format!("Invalid boolean config {key}: '{raw}' (expected 'true' or 'false')"),
        })
    }
}

fn parse_concurrency_option(key: &str, raw: &str) -> Result<Option<usize>> {
    if raw.eq_ignore_ascii_case("auto") {
        return Ok(None);
    }
    let val = raw.parse::<usize>().map_err(|_| Error::ConfigInvalid {
        message: format!(
            "Invalid concurrency config {key}: '{raw}' (expected '0' or positive integer)"
        ),
    })?;
    if val == 0 {
        return Ok(None);
    }
    Ok(Some(val.min(tokio::sync::Semaphore::MAX_PERMITS)))
}

fn parse_duration_option(key: &str, raw: &str) -> Result<Option<Duration>> {
    let trimmed = raw.trim();
    let pos = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (num_str, unit_str) = trimmed.split_at(pos);
    let value = num_str.parse::<u64>().map_err(|_| Error::ConfigInvalid {
        message: format!(
            "Invalid duration config {key}: '{raw}' (expected e.g. '60s', '500ms', '5m', or '0')"
        ),
    })?;
    let duration = match unit_str.trim().to_ascii_lowercase().as_str() {
        "" | "s" | "sec" | "secs" | "second" | "seconds" => Duration::from_secs(value),
        "ms" | "millis" | "millisecond" | "milliseconds" => Duration::from_millis(value),
        "m" | "min" | "mins" | "minute" | "minutes" => {
            Duration::from_secs(value.saturating_mul(60))
        }
        "h" | "hr" | "hour" | "hours" => Duration::from_secs(value.saturating_mul(3600)),
        _ => {
            return Err(Error::ConfigInvalid {
                message: format!(
                    "Invalid duration unit in config {key}: '{raw}' (expected ms, s, m, or h)"
                ),
            })
        }
    };
    Ok((!duration.is_zero()).then_some(duration))
}

// ---------------------------------------------------------------------------
// Fork-safe SharedEndpointPool & GovernedHttpTransport (HTTP storage backends)
// ---------------------------------------------------------------------------

#[cfg(any(
    feature = "storage-azdls",
    feature = "storage-cos",
    feature = "storage-gcs",
    feature = "storage-obs",
    feature = "storage-oss",
    feature = "storage-s3"
))]
mod transport {
    use std::collections::hash_map::DefaultHasher;
    use std::collections::{HashMap, VecDeque};
    use std::future::Future;
    use std::hash::{Hash, Hasher};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicPtr, Ordering};
    use std::sync::{Arc, Mutex, Weak};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use futures::Stream;
    use http::header::{HeaderValue, USER_AGENT};
    use http::{Method, Request, Response};
    use opendal::{Buffer, ErrorKind, HttpBody, HttpTransport, HttpTransporter, OperationContext};
    use opendal_http_transport_reqwest::ReqwestTransport;
    use tokio::sync::{OwnedSemaphorePermit, Semaphore};

    use super::{current_process_id, HttpGovernanceConfig};
    use crate::io::user_agent::{default_user_agent, UserAgentTransport};

    const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
    // Evict idle sockets before typical OSS/S3/SLB 60s server-side close to avoid
    // stale-connection resets on reused keep-alive sockets.
    const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(50);
    // Retain up to 64 recently active pools per PID so short-lived FileIOs and
    // directly-reused post-fork Operators keep warm sockets and shared limiters.
    const MAX_RETAINED_POOLS: usize = 64;

    fn build_pooled_reqwest_transport() -> ReqwestTransport {
        // Keep reqwest's native defaults (`tcp_keepalive=15s`, `tcp_nodelay=true`,
        // `pool_max_idle_per_host=usize::MAX`) so high-concurrency bursts do not evict
        // warm sockets and trigger extra TLS handshakes, while adding a connect timeout
        // and proactively evicting idle sockets before OSS/S3/SLB's 60s close.
        match opendal_reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .pool_idle_timeout(Some(POOL_IDLE_TIMEOUT))
            .build()
        {
            Ok(client) => ReqwestTransport::new(client),
            Err(err) => {
                log::warn!(
                    "Failed to build tuned reqwest client ({err}); falling back to OpenDAL default transport"
                );
                ReqwestTransport::default()
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct PoolKey {
        scheme: String,
        endpoint: String,
        bucket: String,
        proxy_tls_env_hash: u64,
    }

    pub(crate) struct DirectionLimiter {
        sem: Option<Arc<Semaphore>>,
        limit: usize,
    }

    impl DirectionLimiter {
        fn new(max_concurrency: Option<usize>) -> Arc<Self> {
            Arc::new(Self {
                sem: max_concurrency.map(Semaphore::new).map(Arc::new),
                limit: max_concurrency.unwrap_or(0),
            })
        }
    }

    #[derive(Clone)]
    pub(crate) struct EndpointLimits {
        read: Arc<DirectionLimiter>,
        write: Arc<DirectionLimiter>,
    }

    pub(crate) struct SharedEndpointPool {
        pid: u32,
        transport: ReqwestTransport,
        read_limiters: Mutex<HashMap<Option<usize>, Weak<DirectionLimiter>>>,
        write_limiters: Mutex<HashMap<Option<usize>, Weak<DirectionLimiter>>>,
        config_logged: AtomicBool,
    }

    impl SharedEndpointPool {
        fn resolve_direction_limiter(
            map: &Mutex<HashMap<Option<usize>, Weak<DirectionLimiter>>>,
            max_concurrency: Option<usize>,
        ) -> Arc<DirectionLimiter> {
            let mut guard = map.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.retain(|_, weak| weak.strong_count() > 0);
            if let Some(existing) = guard.get(&max_concurrency).and_then(Weak::upgrade) {
                return existing;
            }
            let created = DirectionLimiter::new(max_concurrency);
            guard.insert(max_concurrency, Arc::downgrade(&created));
            created
        }

        fn resolve_limits(
            &self,
            read_max_concurrency: Option<usize>,
            write_max_concurrency: Option<usize>,
        ) -> EndpointLimits {
            EndpointLimits {
                read: Self::resolve_direction_limiter(&self.read_limiters, read_max_concurrency),
                write: Self::resolve_direction_limiter(&self.write_limiters, write_max_concurrency),
            }
        }
    }

    struct PoolRegistryState {
        pools: HashMap<PoolKey, Weak<SharedEndpointPool>>,
        retained: VecDeque<Arc<SharedEndpointPool>>,
    }

    impl PoolRegistryState {
        fn new() -> Self {
            Self {
                pools: HashMap::new(),
                retained: VecDeque::new(),
            }
        }

        fn retain_pool(&mut self, pool: &Arc<SharedEndpointPool>) {
            if self.retained.iter().any(|p| Arc::ptr_eq(p, pool)) {
                return;
            }
            if self.retained.len() >= MAX_RETAINED_POOLS {
                self.retained.pop_front();
            }
            self.retained.push_back(Arc::clone(pool));
        }
    }

    pub(super) struct ProcessPoolRegistry {
        pid: u32,
        state: Mutex<PoolRegistryState>,
    }

    static POOL_REGISTRY: AtomicPtr<ProcessPoolRegistry> = AtomicPtr::new(std::ptr::null_mut());

    fn current_process_registry_in(
        slot: &AtomicPtr<ProcessPoolRegistry>,
    ) -> &'static ProcessPoolRegistry {
        let pid = current_process_id();
        let mut current = slot.load(Ordering::Acquire);
        loop {
            if !current.is_null() {
                // SAFETY: Published registries are never freed.
                let state = unsafe { &*current };
                if state.pid == pid {
                    return state;
                }
            }

            let next = Box::into_raw(Box::new(ProcessPoolRegistry {
                pid,
                state: Mutex::new(PoolRegistryState::new()),
            }));
            match slot.compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return unsafe { &*next },
                Err(actual) => {
                    // SAFETY: `next` was never published; safe to drop.
                    unsafe { drop(Box::from_raw(next)) };
                    current = actual;
                }
            }
        }
    }

    /// Returns the pool registry for the current PID.
    ///
    /// If the process has `fork()`ed, the inherited pointer is intentionally leaked
    /// (never locking its `Mutex` or dropping parent sockets) and replaced with a
    /// fresh registry for the child PID.
    fn current_process_registry() -> &'static ProcessPoolRegistry {
        #[cfg(test)]
        if let Ok(slot) = super::TEST_FORK_SLOT.try_with(|s| Arc::clone(&s.registry_ptr)) {
            return current_process_registry_in(&slot);
        }
        current_process_registry_in(&POOL_REGISTRY)
    }

    fn proxy_tls_env_fingerprint() -> u64 {
        let mut hasher = DefaultHasher::new();
        for key in [
            "HTTP_PROXY",
            "http_proxy",
            "HTTPS_PROXY",
            "https_proxy",
            "ALL_PROXY",
            "all_proxy",
            "NO_PROXY",
            "no_proxy",
            "SSL_CERT_FILE",
            "SSL_CERT_DIR",
        ] {
            key.hash(&mut hasher);
            std::env::var_os(key).hash(&mut hasher);
        }
        hasher.finish()
    }

    fn normalize_endpoint(endpoint: &str) -> String {
        endpoint.trim().trim_end_matches('/').to_ascii_lowercase()
    }

    fn resolve_pool_and_limits_raw(
        scheme: &str,
        endpoint: &str,
        bucket: &str,
        read_max_concurrency: Option<usize>,
        write_max_concurrency: Option<usize>,
        timeout: Option<Duration>,
        io_timeout: Option<Duration>,
    ) -> (Arc<SharedEndpointPool>, EndpointLimits) {
        let key = PoolKey {
            scheme: scheme.to_ascii_lowercase(),
            endpoint: normalize_endpoint(endpoint),
            bucket: bucket.to_string(),
            proxy_tls_env_hash: proxy_tls_env_fingerprint(),
        };

        let registry = current_process_registry();
        let pool = {
            let mut guard = registry
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.pools.retain(|_, weak| weak.strong_count() > 0);
            let pool = if let Some(existing) = guard.pools.get(&key).and_then(Weak::upgrade) {
                existing
            } else {
                let created = Arc::new(SharedEndpointPool {
                    pid: registry.pid,
                    transport: build_pooled_reqwest_transport(),
                    read_limiters: Mutex::new(HashMap::new()),
                    write_limiters: Mutex::new(HashMap::new()),
                    config_logged: AtomicBool::new(false),
                });
                guard.pools.insert(key.clone(), Arc::downgrade(&created));
                created
            };
            guard.retain_pool(&pool);
            pool
        };

        let limits = pool.resolve_limits(read_max_concurrency, write_max_concurrency);

        if !pool.config_logged.swap(true, Ordering::Relaxed) {
            let read_desc = limits.read.sem.as_ref().map_or_else(
                || "unlimited".to_string(),
                |_| limits.read.limit.to_string(),
            );
            let write_desc = limits.write.sem.as_ref().map_or_else(
                || "unlimited".to_string(),
                |_| limits.write.limit.to_string(),
            );
            log::debug!(
                "Initialized governed HTTP pool: scheme={} bucket={} endpoint={} read_max_concurrency={} write_max_concurrency={} timeout={:?} io_timeout={:?}",
                key.scheme,
                if key.bucket.is_empty() { "-" } else { &key.bucket },
                if key.endpoint.is_empty() { "default" } else { &key.endpoint },
                read_desc,
                write_desc,
                timeout,
                io_timeout,
            );
        }

        (pool, limits)
    }

    fn sanitize_transport_error(
        err: opendal::Error,
        operation: &'static str,
        method: &str,
        host: &str,
    ) -> opendal::Error {
        // OpenDAL's ReqwestTransport attaches the full URI (including query parameters
        // such as Azure SAS tokens or presigned URL signatures) to error context, while
        // scrubbing the URL from the reqwest source error via `without_url()`. Rebuild
        // the error with only method + host while preserving kind and retry status.
        let mut sanitized = match std::error::Error::source(&err) {
            Some(src) => opendal::Error::new(err.kind(), format!("{operation}: {src}")),
            None => opendal::Error::new(err.kind(), operation),
        }
        .with_operation(operation)
        .with_context("method", method)
        .with_context("host", host);
        if err.is_temporary() {
            sanitized = sanitized.set_temporary();
        } else if err.is_persistent() {
            sanitized = sanitized.set_persistent();
        }
        sanitized
    }

    struct PermitGuardedStream {
        inner: Box<dyn Stream<Item = opendal::Result<Buffer>> + Send + Sync + Unpin + 'static>,
        method: String,
        host: String,
        io_timeout: Option<Duration>,
        sleep: Option<Pin<Box<tokio::time::Sleep>>>,
        sleep_armed: bool,
        // Keep both the endpoint pool and direction limiter strongly referenced for the
        // entire body stream so post-fork pools/semaphores cannot be dropped and recreated
        // before body transfer finishes (even for staggered follow-up requests).
        _pool: Option<Arc<SharedEndpointPool>>,
        _limiter: Option<Arc<DirectionLimiter>>,
        _permit: Option<OwnedSemaphorePermit>,
    }

    impl PermitGuardedStream {
        fn release_permit(&mut self) {
            self.sleep = None;
            self.sleep_armed = false;
            self._pool = None;
            self._limiter = None;
            self._permit = None;
        }
    }

    impl Stream for PermitGuardedStream {
        type Item = opendal::Result<Buffer>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let this = self.as_mut().get_mut();
            match Pin::new(&mut this.inner).poll_next(cx) {
                Poll::Ready(Some(Ok(buf))) => {
                    this.sleep_armed = false;
                    Poll::Ready(Some(Ok(buf)))
                }
                Poll::Ready(Some(Err(err))) => {
                    this.release_permit();
                    Poll::Ready(Some(Err(sanitize_transport_error(
                        err,
                        "http_governance::read_body",
                        &this.method,
                        &this.host,
                    ))))
                }
                Poll::Ready(None) => {
                    this.release_permit();
                    Poll::Ready(None)
                }
                Poll::Pending => {
                    if let Some(io_timeout) = this.io_timeout {
                        let sleep = match this.sleep.as_mut() {
                            Some(existing) => {
                                if !this.sleep_armed {
                                    existing
                                        .as_mut()
                                        .reset(tokio::time::Instant::now() + io_timeout);
                                    this.sleep_armed = true;
                                }
                                existing
                            }
                            None => {
                                this.sleep_armed = true;
                                this.sleep.insert(Box::pin(tokio::time::sleep(io_timeout)))
                            }
                        };
                        if sleep.as_mut().poll(cx).is_ready() {
                            this.release_permit();
                            return Poll::Ready(Some(Err(opendal::Error::new(
                                ErrorKind::Unexpected,
                                format!("http body stream io timed out after {io_timeout:?}"),
                            )
                            .with_operation("http_governance::read_body")
                            .with_temporary(true))));
                        }
                    }
                    Poll::Pending
                }
            }
        }
    }

    #[derive(Clone)]
    pub(crate) struct GovernedHttpTransport {
        user_agent: HeaderValue,
        scheme: String,
        endpoint: String,
        bucket: String,
        read_max_concurrency: Option<usize>,
        write_max_concurrency: Option<usize>,
        pool: Arc<SharedEndpointPool>,
        limits: EndpointLimits,
        timeout: Option<Duration>,
        io_timeout: Option<Duration>,
    }

    impl GovernedHttpTransport {
        pub(crate) fn new(
            user_agent: &str,
            scheme: &str,
            endpoint: &str,
            bucket: &str,
            config: &HttpGovernanceConfig,
        ) -> Self {
            let ua = HeaderValue::from_bytes(user_agent.as_bytes()).unwrap_or_else(|_| {
                log::warn!("Invalid object storage User-Agent {user_agent:?}, using the default");
                HeaderValue::from_str(&default_user_agent())
                    .expect("the default User-Agent is visible ASCII")
            });
            let (pool, limits) = resolve_pool_and_limits_raw(
                scheme,
                endpoint,
                bucket,
                config.read_max_concurrency,
                config.write_max_concurrency,
                config.timeout,
                config.io_timeout,
            );
            Self {
                user_agent: ua,
                scheme: scheme.to_string(),
                endpoint: endpoint.to_string(),
                bucket: bucket.to_string(),
                read_max_concurrency: config.read_max_concurrency,
                write_max_concurrency: config.write_max_concurrency,
                pool,
                limits,
                timeout: config.timeout,
                io_timeout: config.io_timeout,
            }
        }

        fn apply_user_agent(&self, req: &mut Request<Buffer>) {
            req.headers_mut()
                .entry(USER_AGENT)
                .or_insert_with(|| self.user_agent.clone());
        }

        #[cfg(test)]
        pub(crate) fn pool_ptr(&self) -> usize {
            Arc::as_ptr(&self.pool) as usize
        }

        #[cfg(test)]
        pub(crate) fn read_limiter_ptr(&self) -> usize {
            Arc::as_ptr(&self.limits.read) as usize
        }

        #[cfg(test)]
        pub(crate) fn write_limiter_ptr(&self) -> usize {
            Arc::as_ptr(&self.limits.write) as usize
        }

        #[cfg(all(test, feature = "storage-s3"))]
        pub(crate) fn acquire_read_permit_for_test(&self) -> Option<OwnedSemaphorePermit> {
            self.limits
                .read
                .sem
                .as_ref()
                .and_then(|sem| Arc::clone(sem).try_acquire_owned().ok())
        }
    }

    impl HttpTransport for GovernedHttpTransport {
        async fn fetch(&self, mut req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            self.apply_user_agent(&mut req);

            let current_pid = current_process_id();
            let (pool, limits) = if self.pool.pid == current_pid {
                (Arc::clone(&self.pool), self.limits.clone())
            } else {
                // Process forked while this transport/operator was cached: resolve a fresh
                // pool and semaphores for the child PID without touching parent state.
                resolve_pool_and_limits_raw(
                    &self.scheme,
                    &self.endpoint,
                    &self.bucket,
                    self.read_max_concurrency,
                    self.write_max_concurrency,
                    self.timeout,
                    self.io_timeout,
                )
            };

            let method = req.method().clone();
            let is_read = method == Method::GET || method == Method::HEAD;
            let is_head = method == Method::HEAD;

            let limiter = if is_read {
                Arc::clone(&limits.read)
            } else {
                Arc::clone(&limits.write)
            };

            let permit = match limiter.sem.as_ref() {
                Some(sem) => {
                    let acquired = Arc::clone(sem).acquire_owned().await.map_err(|_| {
                        opendal::Error::new(
                            ErrorKind::Unexpected,
                            "http governance semaphore closed",
                        )
                        .with_operation("http_governance::acquire")
                    })?;
                    Some(acquired)
                }
                None => None,
            };

            // Record only HTTP method and hostname in error context so query
            // parameters (e.g., Azure SAS tokens or presigned URL signatures) never leak
            // on either outer request timeouts or inner connect/transport failures.
            let host_for_err = req.uri().host().unwrap_or("<unknown>").to_string();
            let method_for_err = method.to_string();
            let resp = match self.timeout {
                Some(timeout) => {
                    match tokio::time::timeout(timeout, pool.transport.fetch(req)).await {
                        Ok(Ok(resp)) => resp,
                        Ok(Err(err)) => {
                            return Err(sanitize_transport_error(
                                err,
                                "http_governance::fetch",
                                &method_for_err,
                                &host_for_err,
                            ));
                        }
                        Err(_) => {
                            return Err(opendal::Error::new(
                                ErrorKind::Unexpected,
                                format!("http request timed out after {timeout:?}"),
                            )
                            .with_operation("http_governance::fetch")
                            .with_context("method", method_for_err)
                            .with_context("host", host_for_err)
                            .with_temporary(true));
                        }
                    }
                }
                None => pool.transport.fetch(req).await.map_err(|err| {
                    sanitize_transport_error(
                        err,
                        "http_governance::fetch",
                        &method_for_err,
                        &host_for_err,
                    )
                })?,
            };

            let zero_content_len = resp
                .headers()
                .get(http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.trim() == "0");

            if is_head || zero_content_len {
                // No body payload to stream: release permit immediately before returning.
                drop(permit);
                return Ok(resp);
            }

            let io_timeout = self.io_timeout;
            let (parts, body) = resp.into_parts();
            let wrapped = body.map_inner(move |stream| {
                Box::new(PermitGuardedStream {
                    inner: stream,
                    method: method_for_err,
                    host: host_for_err,
                    io_timeout,
                    sleep: None,
                    sleep_armed: false,
                    _pool: Some(pool),
                    _limiter: Some(limiter),
                    _permit: permit,
                })
            });
            Ok(Response::from_parts(parts, wrapped))
        }
    }

    pub(crate) fn with_governed_http_transport(
        op: opendal::Operator,
        user_agent: &str,
        scheme: &str,
        endpoint: &str,
        bucket: &str,
        config: &HttpGovernanceConfig,
    ) -> opendal::Operator {
        let transporter = if config.enabled {
            HttpTransporter::new(GovernedHttpTransport::new(
                user_agent, scheme, endpoint, bucket, config,
            ))
        } else {
            HttpTransporter::new(UserAgentTransport::new(user_agent))
        };
        op.with_context(OperationContext::new().with_http_transport(transporter))
    }

    #[cfg(test)]
    pub(crate) use GovernedHttpTransport as TestGovernedHttpTransport;
}

#[cfg(any(
    feature = "storage-azdls",
    feature = "storage-cos",
    feature = "storage-gcs",
    feature = "storage-obs",
    feature = "storage-oss",
    feature = "storage-s3"
))]
pub(crate) use transport::with_governed_http_transport;

#[cfg(all(test, any(feature = "storage-oss", feature = "storage-s3")))]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use axum::body::Body;
    use axum::extract::State;
    use axum::http::{Method, Request, Response, StatusCode};
    use axum::routing::any;
    use axum::Router;
    use opendal::{Configurator, Operator};
    use opendal_layer_retry::RetryLayer;

    use super::transport::TestGovernedHttpTransport;
    use super::*;

    #[cfg(feature = "storage-oss")]
    fn test_http_operator(endpoint: &str, bucket: &str, cfg: &HttpGovernanceConfig) -> Operator {
        let mut oss = opendal_service_oss::OssConfig::default();
        oss.endpoint = Some(endpoint.to_string());
        oss.addressing_style = Some("path".to_string());
        oss.skip_signature = true;
        let builder = oss.into_builder().bucket(bucket);
        let retry = RetryLayer::default()
            .with_min_delay(Duration::from_millis(5))
            .with_max_times(3)
            .with_jitter();
        with_governed_http_transport(
            Operator::new(builder).unwrap(),
            "paimon-rust/test",
            "oss",
            endpoint,
            bucket,
            cfg,
        )
        .layer(retry)
    }

    #[cfg(all(not(feature = "storage-oss"), feature = "storage-s3"))]
    #[allow(clippy::field_reassign_with_default)]
    fn test_http_operator(endpoint: &str, bucket: &str, cfg: &HttpGovernanceConfig) -> Operator {
        let mut s3 = opendal_service_s3::S3Config::default();
        s3.endpoint = Some(endpoint.to_string());
        s3.region = Some("us-east-1".to_string());
        s3.enable_virtual_host_style = false;
        s3.skip_signature = true;
        let builder = s3.into_builder().bucket(bucket);
        let retry = RetryLayer::default()
            .with_min_delay(Duration::from_millis(5))
            .with_max_times(3)
            .with_jitter();
        with_governed_http_transport(
            Operator::new(builder).unwrap(),
            "paimon-rust/test",
            "s3",
            endpoint,
            bucket,
            cfg,
        )
        .layer(retry)
    }

    #[test]
    fn test_config_parsing_defaults_and_overrides() {
        let cfg = HttpGovernanceConfig::from_props_with_env(&HashMap::new(), |_| None).unwrap();
        assert!(cfg.enabled);
        assert_eq!(cfg.read_max_concurrency, None);
        assert_eq!(cfg.write_max_concurrency, None);
        assert_eq!(cfg.timeout, Some(DEFAULT_HTTP_TIMEOUT));
        assert_eq!(cfg.io_timeout, Some(DEFAULT_HTTP_IO_TIMEOUT));

        let props = HashMap::from([
            (
                CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY.to_string(),
                "20".to_string(),
            ),
            (
                CatalogOptions::IO_HTTP_WRITE_MAX_CONCURRENCY.to_string(),
                "10".to_string(),
            ),
            (
                CatalogOptions::IO_HTTP_TIMEOUT.to_string(),
                "0s".to_string(),
            ),
        ]);
        let cfg = HttpGovernanceConfig::from_props_with_env(&props, |_| None).unwrap();
        assert_eq!(cfg.read_max_concurrency, Some(20));
        assert_eq!(cfg.write_max_concurrency, Some(10));
        assert_eq!(cfg.timeout, None);

        // Env fallback works when prop is absent; zero disables limits.
        let cfg = HttpGovernanceConfig::from_props_with_env(&HashMap::new(), |env| match env {
            ENV_IO_HTTP_READ_CONCURRENCY => Some("32".to_string()),
            ENV_IO_HTTP_WRITE_CONCURRENCY => Some("0".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(cfg.read_max_concurrency, Some(32));
        assert_eq!(cfg.write_max_concurrency, None);
    }

    #[test]
    fn test_pool_and_direction_limiters_shared_across_instances() {
        let default_cfg = HttpGovernanceConfig::default();
        let t1 = TestGovernedHttpTransport::new(
            "ua/1",
            "oss",
            "https://oss-cn-hangzhou.aliyuncs.com/",
            "bucket-a",
            &default_cfg,
        );
        let t2 = TestGovernedHttpTransport::new(
            "ua/2",
            "oss",
            "https://oss-cn-hangzhou.aliyuncs.com",
            "bucket-a",
            &default_cfg,
        );
        assert_eq!(t1.pool_ptr(), t2.pool_ptr());
        assert_eq!(t1.read_limiter_ptr(), t2.read_limiter_ptr());
        assert_eq!(t1.write_limiter_ptr(), t2.write_limiter_ptr());

        // Customizing read concurrency shares the same read limiter across instances
        // with the same effective limit, while still sharing the default write limiter.
        let mut custom_read_cfg = default_cfg.clone();
        custom_read_cfg.read_max_concurrency = Some(16);
        let t3 = TestGovernedHttpTransport::new(
            "ua/3",
            "oss",
            "https://oss-cn-hangzhou.aliyuncs.com",
            "bucket-a",
            &custom_read_cfg,
        );
        let t4 = TestGovernedHttpTransport::new(
            "ua/4",
            "oss",
            "https://oss-cn-hangzhou.aliyuncs.com",
            "bucket-a",
            &custom_read_cfg,
        );
        assert_eq!(
            t1.pool_ptr(),
            t3.pool_ptr(),
            "must share reqwest client pool"
        );
        assert_ne!(
            t1.read_limiter_ptr(),
            t3.read_limiter_ptr(),
            "different effective read limit gets its own shared limiter"
        );
        assert_eq!(
            t3.read_limiter_ptr(),
            t4.read_limiter_ptr(),
            "same custom read limit must share one process-wide limiter per bucket"
        );
        assert_eq!(
            t1.write_limiter_ptr(),
            t3.write_limiter_ptr(),
            "customizing read concurrency must not isolate the write limiter"
        );

        // Customizing ONLY write concurrency must still share the default read limiter.
        let mut custom_write_cfg = default_cfg.clone();
        custom_write_cfg.write_max_concurrency = Some(8);
        let t5 = TestGovernedHttpTransport::new(
            "ua/5",
            "oss",
            "https://oss-cn-hangzhou.aliyuncs.com",
            "bucket-a",
            &custom_write_cfg,
        );
        assert_eq!(t1.pool_ptr(), t5.pool_ptr());
        assert_eq!(
            t1.read_limiter_ptr(),
            t5.read_limiter_ptr(),
            "customizing write concurrency must not isolate the read limiter"
        );
        assert_ne!(t1.write_limiter_ptr(), t5.write_limiter_ptr());
    }

    #[cfg(feature = "storage-s3")]
    #[tokio::test]
    async fn test_multiple_file_ios_with_custom_concurrency_share_process_limit() {
        use crate::io::FileIOBuilder;

        #[derive(Clone)]
        struct ServerState {
            active_reads: Arc<AtomicUsize>,
            peak_reads: Arc<AtomicUsize>,
        }

        let state = ServerState {
            active_reads: Arc::new(AtomicUsize::new(0)),
            peak_reads: Arc::new(AtomicUsize::new(0)),
        };

        let app = Router::new()
            .fallback(any(|State(st): State<ServerState>| async move {
                let cur = st.active_reads.fetch_add(1, Ordering::SeqCst) + 1;
                st.peak_reads.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(35)).await;
                st.active_reads.fetch_sub(1, Ordering::SeqCst);
                Response::new(Body::from("shared-limit-payload"))
            }))
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let endpoint = format!("http://{addr}");
        let mut file_ios = Vec::new();
        for _ in 0..4 {
            file_ios.push(
                FileIOBuilder::new("s3")
                    .with_props([
                        ("s3.endpoint", endpoint.as_str()),
                        ("s3.region", "us-east-1"),
                        ("s3.path-style-access", "true"),
                        ("s3.anonymous", "true"),
                        (CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY, "2"),
                    ])
                    .build()
                    .unwrap(),
            );
        }

        let mut tasks = Vec::new();
        for (io_idx, file_io) in file_ios.into_iter().enumerate() {
            for req_idx in 0..3 {
                let io = file_io.clone();
                tasks.push(tokio::spawn(async move {
                    let data = io
                        .new_input(&format!("s3://shared-custom-bucket/obj-{io_idx}-{req_idx}"))
                        .unwrap()
                        .read()
                        .await
                        .unwrap();
                    assert_eq!(data.as_ref(), b"shared-limit-payload");
                }));
            }
        }
        for t in tasks {
            t.await.unwrap();
        }

        assert!(
            state.peak_reads.load(Ordering::SeqCst) <= 2,
            "multiple FileIO instances with the same custom read limit must share one process-wide cap (peak={})",
            state.peak_reads.load(Ordering::SeqCst)
        );
    }

    #[cfg(feature = "storage-s3")]
    #[tokio::test]
    async fn test_fork_rebuilds_cached_operator_and_direct_transport_without_blocking() {
        use crate::io::FileIOBuilder;

        let app = Router::new().fallback(any(|| async { Response::new(Body::from("post-fork")) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let endpoint = format!("http://{addr}");

        let parent_pid = 41_001;
        let child_pid = 41_002;
        let registry_ptr = Arc::new(std::sync::atomic::AtomicPtr::new(std::ptr::null_mut()));
        let parent_slot = TestForkSlot {
            pid: parent_pid,
            registry_ptr: Arc::clone(&registry_ptr),
        };
        let child_slot = TestForkSlot {
            pid: child_pid,
            registry_ptr,
        };

        let props = HashMap::from([(
            CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY.to_string(),
            "1".to_string(),
        )]);
        let cfg = HttpGovernanceConfig::from_props_with_env(&props, |_| None).unwrap();

        let (file_io, parent_op, _held_s3_permit, _held_oss_permit) = TEST_FORK_SLOT
            .scope(parent_slot, async {
                let file_io = FileIOBuilder::new("s3")
                    .with_props([
                        ("s3.endpoint", endpoint.as_str()),
                        ("s3.region", "us-east-1"),
                        ("s3.path-style-access", "true"),
                        ("s3.anonymous", "true"),
                        (CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY, "1"),
                    ])
                    .build()
                    .unwrap();

                // Populate Storage::S3 operator cache in the parent PID.
                let initial = file_io
                    .new_input("s3://fork-bucket/obj")
                    .unwrap()
                    .read()
                    .await
                    .unwrap();
                assert_eq!(initial.as_ref(), b"post-fork");

                // Hold the single read permit for the S3 bucket in the parent PID
                // (simulating an in-flight HTTP request at the moment of fork()).
                let s3_probe = TestGovernedHttpTransport::new(
                    "ua/probe",
                    "s3",
                    &endpoint,
                    "fork-bucket",
                    &cfg,
                );
                let held_s3_permit = s3_probe
                    .acquire_read_permit_for_test()
                    .expect("parent s3 permit must be available");

                // Also create a direct Operator (bypassing Storage::cached_operator) and
                // exhaust its single read permit in the parent PID.
                #[cfg(feature = "storage-oss")]
                const DIRECT_HTTP_SCHEME: &str = "oss";
                #[cfg(not(feature = "storage-oss"))]
                const DIRECT_HTTP_SCHEME: &str = "s3";

                let parent_op = test_http_operator(&endpoint, "fork-direct-bucket", &cfg);
                assert_eq!(parent_op.read("obj").await.unwrap().to_bytes(), "post-fork");
                let direct_probe = TestGovernedHttpTransport::new(
                    "ua/probe",
                    DIRECT_HTTP_SCHEME,
                    &endpoint,
                    "fork-direct-bucket",
                    &cfg,
                );
                let held_direct_permit = direct_probe
                    .acquire_read_permit_for_test()
                    .expect("parent direct permit must be available");

                (file_io, parent_op, held_s3_permit, held_direct_permit)
            })
            .await;

        // Child process inherits both `file_io` (with cached parent Operator) and
        // `parent_op` while parent's permits remain permanently held (0 available).
        TEST_FORK_SLOT
            .scope(child_slot, async {
                let cached_res = tokio::time::timeout(
                    Duration::from_secs(2),
                    file_io.new_input("s3://fork-bucket/obj").unwrap().read(),
                )
                .await
                .expect("reusing FileIO after fork must not deadlock on parent semaphore")
                .unwrap();
                assert_eq!(cached_res.as_ref(), b"post-fork");

                let direct_res = tokio::time::timeout(
                    Duration::from_secs(2),
                    parent_op.read("obj"),
                )
                .await
                .expect("reusing cloned Operator after fork must not deadlock on parent semaphore")
                .unwrap();
                assert_eq!(direct_res.to_bytes(), "post-fork");
            })
            .await;
    }

    #[tokio::test]
    async fn test_read_write_isolation_and_retry_releases_permit_during_503_backoff() {
        #[derive(Clone)]
        struct ServerState {
            active_reads: Arc<AtomicUsize>,
            peak_reads: Arc<AtomicUsize>,
            write_count: Arc<AtomicUsize>,
            flaky_attempts: Arc<AtomicUsize>,
        }

        let state = ServerState {
            active_reads: Arc::new(AtomicUsize::new(0)),
            peak_reads: Arc::new(AtomicUsize::new(0)),
            write_count: Arc::new(AtomicUsize::new(0)),
            flaky_attempts: Arc::new(AtomicUsize::new(0)),
        };

        let app = Router::new()
            .fallback(any(
                |State(st): State<ServerState>, req: Request<Body>| async move {
                    let path = req.uri().path().to_string();
                    if req.method() == Method::PUT {
                        st.write_count.fetch_add(1, Ordering::SeqCst);
                        return Response::builder()
                            .status(StatusCode::OK)
                            .header("content-length", "0")
                            .body(Body::empty())
                            .unwrap();
                    }
                    let cur = st.active_reads.fetch_add(1, Ordering::SeqCst) + 1;
                    st.peak_reads.fetch_max(cur, Ordering::SeqCst);
                    if path.ends_with("/flaky") {
                        let attempt = st.flaky_attempts.fetch_add(1, Ordering::SeqCst);
                        st.active_reads.fetch_sub(1, Ordering::SeqCst);
                        if attempt < 2 {
                            return Response::builder()
                                .status(StatusCode::SERVICE_UNAVAILABLE)
                                .body(Body::from(
                                    "<Error><Code>SlowDown</Code><Message>slow down</Message></Error>",
                                ))
                                .unwrap();
                        }
                        return Response::new(Body::from("recovered"));
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    st.active_reads.fetch_sub(1, Ordering::SeqCst);
                    Response::new(Body::from("payload-data"))
                },
            ))
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let props = HashMap::from([
            (
                CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY.to_string(),
                "2".to_string(),
            ),
            (
                CatalogOptions::IO_HTTP_WRITE_MAX_CONCURRENCY.to_string(),
                "2".to_string(),
            ),
        ]);
        let cfg = HttpGovernanceConfig::from_props_with_env(&props, |_| None).unwrap();
        let op = test_http_operator(&format!("http://{addr}"), "gov-bucket", &cfg);

        // Launch 8 slow reads (capped at 2 concurrent) + 1 flaky 503 read + 1 write.
        let mut read_tasks = Vec::new();
        for i in 0..8 {
            let op_cl = op.clone();
            read_tasks.push(tokio::spawn(async move {
                let data = op_cl.read(&format!("obj-{i}")).await.unwrap();
                assert_eq!(data.to_bytes(), "payload-data");
            }));
        }

        // While reads saturate the 2 read permits, writes must complete immediately without starvation.
        let write_start = std::time::Instant::now();
        op.write("commit-snapshot-1", "snap").await.unwrap();
        assert!(
            write_start.elapsed() < Duration::from_millis(120),
            "write must not wait behind queued reads"
        );

        let flaky = op.read("flaky").await.unwrap();
        assert_eq!(flaky.to_bytes(), "recovered");

        for t in read_tasks {
            t.await.unwrap();
        }

        assert!(
            state.peak_reads.load(Ordering::SeqCst) <= 2,
            "server must never observe more than 2 concurrent GETs"
        );
        assert_eq!(state.write_count.load(Ordering::SeqCst), 1);
        assert_eq!(state.flaky_attempts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_governance_disabled_bypasses_concurrency_cap() {
        #[derive(Clone)]
        struct ServerState {
            active: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
        }

        let state = ServerState {
            active: Arc::new(AtomicUsize::new(0)),
            peak: Arc::new(AtomicUsize::new(0)),
        };
        let app = Router::new()
            .fallback(any(|State(st): State<ServerState>| async move {
                let cur = st.active.fetch_add(1, Ordering::SeqCst) + 1;
                st.peak.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(40)).await;
                st.active.fetch_sub(1, Ordering::SeqCst);
                Response::new(Body::from("ok"))
            }))
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let props = HashMap::from([
            (
                CatalogOptions::IO_HTTP_GOVERNANCE_ENABLED.to_string(),
                "false".to_string(),
            ),
            (
                CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY.to_string(),
                "1".to_string(),
            ),
        ]);
        let cfg = HttpGovernanceConfig::from_props_with_env(&props, |_| None).unwrap();
        assert!(!cfg.enabled);
        let op = test_http_operator(&format!("http://{addr}"), "disabled-bucket", &cfg);

        let futs = (0..4).map(|i| {
            let op_cl = op.clone();
            async move { op_cl.read(&format!("obj-{i}")).await }
        });
        let results = futures::future::try_join_all(futs).await.unwrap();
        assert_eq!(results.len(), 4);
        assert!(
            state.peak.load(Ordering::SeqCst) > 1,
            "disabled governance must bypass concurrency cap"
        );
    }

    fn range_serving_router(payload: Arc<bytes::Bytes>) -> Router {
        Router::new().fallback(any(move |req: Request<Body>| {
            let payload = Arc::clone(&payload);
            async move {
                if let Some(range_hdr) = req
                    .headers()
                    .get(axum::http::header::RANGE)
                    .and_then(|v| v.to_str().ok())
                {
                    if let Some(spec) = range_hdr.strip_prefix("bytes=") {
                        let (s, e) = spec.split_once('-').unwrap();
                        let start: usize = s.parse().unwrap();
                        let end: usize = e
                            .parse::<usize>()
                            .map(|v| (v + 1).min(payload.len()))
                            .unwrap_or(payload.len());
                        let slice = payload.slice(start..end);
                        return Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(
                                "content-range",
                                format!("bytes {}-{}/{}", start, end - 1, payload.len()),
                            )
                            .header("content-length", slice.len().to_string())
                            .body(Body::from(slice))
                            .unwrap();
                    }
                }
                Response::new(Body::from((*payload).clone()))
            }
        }))
    }

    #[tokio::test]
    async fn test_many_open_readers_never_deadlock_under_tight_concurrency() {
        // Simulates 64-file LSM Merge-On-Read under extreme `read-max-concurrency = 2`.
        let app = range_serving_router(Arc::new(bytes::Bytes::from_static(b"0123456789abcdef")));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let props = HashMap::from([(
            CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY.to_string(),
            "2".to_string(),
        )]);
        let cfg = HttpGovernanceConfig::from_props_with_env(&props, |_| None).unwrap();
        let op = test_http_operator(&format!("http://{addr}"), "lsm-bucket", &cfg);

        // Keep 64 OpenDAL Readers simultaneously open and interleave reads across all 64.
        let mut readers = Vec::with_capacity(64);
        for i in 0..64 {
            readers.push(op.reader(&format!("sorted-run-{i}.parquet")).await.unwrap());
        }
        for round in 0..2 {
            let futs = readers.iter().map(|r| r.read(round * 4..(round + 1) * 4));
            let chunks = futures::future::try_join_all(futs).await.unwrap();
            assert_eq!(chunks.len(), 64);
        }
    }

    #[tokio::test]
    async fn test_http_timeout_redacts_query_credentials() {
        use opendal::{Buffer, HttpTransport};

        let app = Router::new().fallback(any(|| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Response::new(Body::from("too-late"))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let cfg = HttpGovernanceConfig {
            timeout: Some(Duration::from_millis(50)),
            ..Default::default()
        };
        let transport = TestGovernedHttpTransport::new(
            "paimon-rust/test",
            "azdls",
            &format!("http://{addr}"),
            "fs",
            &cfg,
        );

        let req = http::Request::builder()
            .method(Method::GET)
            .uri(format!(
                "http://{addr}/fs/data.parquet?sv=2024-11-04&sig=TOP_SECRET_SAS_TOKEN"
            ))
            .body(Buffer::new())
            .unwrap();
        let err = match transport.fetch(req).await {
            Err(err) => err,
            Ok(_) => panic!("request must time out"),
        };
        let rendered = format!("{err:?}");
        assert!(
            rendered.contains("127.0.0.1") && rendered.contains("GET"),
            "timeout error should preserve method and host: {rendered}"
        );
        assert!(
            !rendered.contains("TOP_SECRET_SAS_TOKEN") && !rendered.contains("sig="),
            "timeout error must not leak URL query credentials: {rendered}"
        );
    }

    #[tokio::test]
    async fn test_inner_transport_error_redacts_query_credentials_and_preserves_retry() {
        use opendal::{Buffer, HttpTransport};

        // Bind then immediately drop a loopback listener so connecting fails fast via reqwest::send.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let cfg = HttpGovernanceConfig::default();
        let transport = TestGovernedHttpTransport::new(
            "paimon-rust/test",
            "azdls",
            &format!("http://{addr}"),
            "fs",
            &cfg,
        );

        let req = http::Request::builder()
            .method(Method::GET)
            .uri(format!(
                "http://{addr}/fs/data.parquet?sv=2024-11-04&sig=INNER_SECRET_SAS_TOKEN"
            ))
            .body(Buffer::new())
            .unwrap();
        let err = match transport.fetch(req).await {
            Err(err) => err,
            Ok(_) => panic!("connect to closed port must fail"),
        };
        assert!(
            err.is_temporary(),
            "sanitized transport error must preserve temporary retry semantics: {err:?}"
        );
        let debug_str = format!("{err:?}");
        let display_str = format!("{err}");
        assert!(
            debug_str.contains("127.0.0.1") && debug_str.contains("GET"),
            "sanitized transport error should preserve method and host: {debug_str}"
        );
        assert!(
            !debug_str.contains("INNER_SECRET_SAS_TOKEN")
                && !debug_str.contains("sig=")
                && !display_str.contains("INNER_SECRET_SAS_TOKEN")
                && !display_str.contains("sig="),
            "inner transport error must not leak URL query credentials: {debug_str}"
        );
    }

    #[tokio::test]
    async fn test_fork_direct_operator_enforces_concurrency_cap_during_body_streaming() {
        #[derive(Clone)]
        struct ServerState {
            active: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
        }

        let state = ServerState {
            active: Arc::new(AtomicUsize::new(0)),
            peak: Arc::new(AtomicUsize::new(0)),
        };

        let app = Router::new()
            .fallback(any(|State(st): State<ServerState>| async move {
                let cur = st.active.fetch_add(1, Ordering::SeqCst) + 1;
                st.peak.fetch_max(cur, Ordering::SeqCst);
                let active_on_finish = Arc::clone(&st.active);
                let stream = async_stream::stream! {
                    yield Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"chunk-1-"));
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    active_on_finish.fetch_sub(1, Ordering::SeqCst);
                    yield Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"chunk-2"));
                };
                Response::builder()
                    .status(StatusCode::OK)
                    .header("content-length", "15")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }))
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let endpoint = format!("http://{addr}");

        let registry_ptr = Arc::new(std::sync::atomic::AtomicPtr::new(std::ptr::null_mut()));
        let parent_slot = TestForkSlot {
            pid: 42_001,
            registry_ptr: Arc::clone(&registry_ptr),
        };
        let child_slot = TestForkSlot {
            pid: 42_002,
            registry_ptr,
        };

        let props = HashMap::from([(
            CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY.to_string(),
            "1".to_string(),
        )]);
        let cfg = HttpGovernanceConfig::from_props_with_env(&props, |_| None).unwrap();

        let parent_op = TEST_FORK_SLOT
            .scope(parent_slot, async {
                test_http_operator(&endpoint, "fork-stream-cap-bucket", &cfg)
            })
            .await;

        TEST_FORK_SLOT
            .scope(child_slot, async {
                let futs = (0..4).map(|i| {
                    let op = parent_op.clone();
                    async move { op.read(&format!("obj-{i}")).await.unwrap().to_bytes() }
                });
                let results = futures::future::join_all(futs).await;
                for res in results {
                    assert_eq!(res, "chunk-1-chunk-2");
                }
            })
            .await;

        assert!(
            state.peak.load(Ordering::SeqCst) <= 1,
            "directly reused post-fork Operator must keep pool & semaphore alive during body streaming (peak={})",
            state.peak.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn test_fork_direct_operator_staggered_request_keeps_limiter_alive_during_body_streaming()
    {
        use futures::TryStreamExt;

        #[derive(Clone)]
        struct ServerState {
            active: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
            release_first_body: Arc<tokio::sync::Notify>,
            request_count: Arc<AtomicUsize>,
        }

        let state = ServerState {
            active: Arc::new(AtomicUsize::new(0)),
            peak: Arc::new(AtomicUsize::new(0)),
            release_first_body: Arc::new(tokio::sync::Notify::new()),
            request_count: Arc::new(AtomicUsize::new(0)),
        };

        let app = Router::new()
            .fallback(any(|State(st): State<ServerState>| async move {
                let req_no = st.request_count.fetch_add(1, Ordering::SeqCst);
                let cur = st.active.fetch_add(1, Ordering::SeqCst) + 1;
                st.peak.fetch_max(cur, Ordering::SeqCst);
                let active_on_finish = Arc::clone(&st.active);
                let release = Arc::clone(&st.release_first_body);
                let stream = async_stream::stream! {
                    yield Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"chunk-1-"));
                    if req_no == 0 {
                        release.notified().await;
                    }
                    active_on_finish.fetch_sub(1, Ordering::SeqCst);
                    yield Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"chunk-2"));
                };
                Response::builder()
                    .status(StatusCode::OK)
                    .header("content-length", "15")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }))
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let endpoint = format!("http://{addr}");

        let registry_ptr = Arc::new(std::sync::atomic::AtomicPtr::new(std::ptr::null_mut()));
        let parent_slot = TestForkSlot {
            pid: 43_001,
            registry_ptr: Arc::clone(&registry_ptr),
        };
        let child_slot = TestForkSlot {
            pid: 43_002,
            registry_ptr,
        };

        let props = HashMap::from([(
            CatalogOptions::IO_HTTP_READ_MAX_CONCURRENCY.to_string(),
            "1".to_string(),
        )]);
        let cfg = HttpGovernanceConfig::from_props_with_env(&props, |_| None).unwrap();

        let parent_op = TEST_FORK_SLOT
            .scope(parent_slot, async {
                test_http_operator(&endpoint, "fork-staggered-cap-bucket", &cfg)
            })
            .await;

        TEST_FORK_SLOT
            .scope(child_slot, async {
                let op_a = parent_op.clone();
                let op_b = parent_op.clone();
                let client_got_first_chunk = Arc::new(tokio::sync::Notify::new());
                let notify_b = Arc::clone(&client_got_first_chunk);
                let release_first = Arc::clone(&state.release_first_body);
                let req_count = Arc::clone(&state.request_count);
                let peak = Arc::clone(&state.peak);

                let req_a = async move {
                    let reader = op_a.reader("obj-a").await.unwrap();
                    let mut stream = reader.into_bytes_stream(..).await.unwrap();
                    let mut buf = Vec::new();
                    // Read until the client has definitely received response headers and the
                    // first chunk, so `fetch()` has returned and only `PermitGuardedStream`
                    // remains alive to pin the DirectionLimiter + permit.
                    while buf.len() < b"chunk-1-".len() {
                        let chunk = stream.try_next().await.unwrap().unwrap();
                        buf.extend_from_slice(&chunk);
                    }
                    assert_eq!(&buf[..b"chunk-1-".len()], b"chunk-1-");
                    client_got_first_chunk.notify_one();

                    // Wait briefly while Request B is queued on the semaphore, then verify B
                    // has not entered the server before releasing A's second chunk.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    assert_eq!(
                        req_count.load(Ordering::SeqCst),
                        1,
                        "staggered request B must remain queued until request A finishes streaming"
                    );
                    assert_eq!(peak.load(Ordering::SeqCst), 1);

                    release_first.notify_one();
                    while let Some(chunk) = stream.try_next().await.unwrap() {
                        buf.extend_from_slice(&chunk);
                    }
                    buf
                };

                let req_b = async move {
                    notify_b.notified().await;
                    op_b.read("obj-b").await.unwrap().to_bytes()
                };

                let (res_a, res_b) = tokio::join!(req_a, req_b);
                assert_eq!(res_a, b"chunk-1-chunk-2");
                assert_eq!(res_b, "chunk-1-chunk-2");
            })
            .await;

        assert_eq!(state.request_count.load(Ordering::SeqCst), 2);
        assert!(
            state.peak.load(Ordering::SeqCst) <= 1,
            "staggered post-fork request must share the live DirectionLimiter while request A streams (peak={})",
            state.peak.load(Ordering::SeqCst)
        );
    }
}
