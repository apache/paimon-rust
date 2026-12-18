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

//! Asynchronous HTTP client for REST API calls.

use super::auth::{RESTAuthFunction, RESTAuthParameter};
use super::rest_error::RestError;
use super::user_agent;
use crate::Error;
use crate::Result;
use rand::Rng;
use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};
use serde::de::DeserializeOwned;
use std::collections::HashMap;
use std::time::Duration;

type ExactPathClient = hyper_util::client::legacy::Client<
    hyper_tls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
    reqwest::Body,
>;

/// Asynchronous HTTP client for REST API calls.
pub struct HttpClient {
    client: reqwest::Client,
    exact_path_client: tokio::sync::OnceCell<ExactPathClient>,
    user_agent: String,
    base_url: String,
    auth_function: Option<RESTAuthFunction>,
}

impl HttpClient {
    /// Create a new HttpClient with the given base URL.
    ///
    /// # Arguments
    /// * `base_url` - The base URL for all HTTP requests.
    /// * `auth_function` - Optional authentication function for requests.
    ///
    /// # Returns
    /// A new HttpClient instance.
    pub fn new(base_url: &str, auth_function: Option<RESTAuthFunction>) -> Result<Self> {
        Self::with_user_agent(
            base_url,
            auth_function,
            &user_agent::default_rest_user_agent(),
        )
    }

    /// Like [`HttpClient::new`], sending `agent` unless a request sets its own User-Agent.
    pub(crate) fn with_user_agent(
        base_url: &str,
        auth_function: Option<RESTAuthFunction>,
        agent: &str,
    ) -> Result<Self> {
        Ok(HttpClient {
            client: Self::build_client(agent)?,
            exact_path_client: tokio::sync::OnceCell::new(),
            user_agent: agent.to_string(),
            base_url: Self::normalize_uri(base_url)?,
            auth_function,
        })
    }

    /// Replace the default User-Agent, e.g. after options are merged with the server config.
    pub(crate) fn set_user_agent(&mut self, agent: &str) -> Result<()> {
        self.client = Self::build_client(agent)?;
        self.user_agent = agent.to_string();
        Ok(())
    }

    fn build_client(agent: &str) -> Result<reqwest::Client> {
        let agent = HeaderValue::from_str(agent).unwrap_or_else(|_| {
            log::warn!("Invalid REST User-Agent {agent:?}, using the default");
            HeaderValue::from_str(&user_agent::default_rest_user_agent())
                .expect("the default User-Agent is visible ASCII")
        });
        reqwest::Client::builder()
            .use_native_tls()
            // Java and PyPaimon allow three minutes for connection and response
            // reads. A short total deadline aborts otherwise valid REST calls.
            .connect_timeout(Duration::from_secs(180))
            .read_timeout(Duration::from_secs(180))
            .user_agent(agent)
            .build()
            .map_err(|e| Error::ConfigInvalid {
                message: format!("Failed to create HTTP client: {e}"),
            })
    }

    /// Normalize and validate a URI.
    ///
    /// # Arguments
    /// * `uri` - The URI to normalize.
    ///
    /// # Returns
    /// A normalized URI string, or an error if the URI is invalid.
    fn normalize_uri(uri: &str) -> Result<String> {
        let uri = uri.trim();

        if uri.is_empty() {
            return Err(Error::ConfigInvalid {
                message: "uri is empty which must be defined".to_string(),
            });
        }

        // Add http:// prefix if missing
        let normalized_url = if uri.starts_with("http://") || uri.starts_with("https://") {
            uri.to_string()
        } else {
            format!("http://{uri}")
        };

        // Remove trailing slash
        Ok(normalized_url.trim_end_matches('/').to_string())
    }

    /// Perform a GET request with optional query parameters.
    ///
    /// # Arguments
    /// * `path` - The path to append to the base URL.
    /// * `params` - Optional query parameters as key-value pairs.
    ///
    /// # Returns
    /// The parsed JSON response.
    pub async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        params: Option<&[(impl AsRef<str>, impl AsRef<str>)]>,
    ) -> Result<T> {
        let url = self.request_url(path);
        let log_path = path.split(['?', '#']).next().unwrap_or("");

        let params_map: HashMap<String, String> = match params {
            Some(p) => p
                .iter()
                .map(|(k, v)| (k.as_ref().to_string(), v.as_ref().to_string()))
                .collect(),
            None => HashMap::new(),
        };

        // Rebuild and sign each GET; a failed response may have consumed its nonce.
        let mut connect_retries = 0;
        let mut remaining_wait = Duration::from_secs(64);
        for attempt in 0..=5 {
            let headers = self
                .build_auth_headers("GET", path, None, params_map.clone())
                .await?;
            let mut request = self.client.get(&url);
            if let Some(p) = params {
                for (key, value) in p {
                    request = request.query(&[(key.as_ref(), value.as_ref())]);
                }
            }
            let response = match Self::apply_headers(request, &headers)?.send().await {
                Ok(response) => response,
                Err(e) => {
                    if Self::retry_get_error(
                        &e,
                        &mut connect_retries,
                        attempt,
                        &mut remaining_wait,
                        log_path,
                    )
                    .await
                    {
                        continue;
                    }
                    return Err(Error::UnexpectedError {
                        message: "http get failed".to_string(),
                        source: Some(Box::new(e.without_url())),
                    });
                }
            };
            if attempt < 5 && matches!(response.status().as_u16(), 429 | 502 | 503 | 504) {
                let status = response.status();
                let retry_after = response
                    .headers()
                    .get(RETRY_AFTER)
                    .and_then(|value| value.to_str().ok());
                let delay = Self::retry_delay(retry_after, attempt, chrono::Utc::now());
                let jitter = Self::retry_jitter(delay);
                let Some(delay) = Self::bounded_retry_delay(delay, jitter, &mut remaining_wait)
                else {
                    return self.parse_response(response).await;
                };
                drop(response);
                log::warn!(
                    "Retrying REST GET {log_path} after HTTP {status} ({}/5), waiting {delay:?}",
                    attempt + 1
                );
                tokio::time::sleep(delay).await;
                continue;
            }
            if !response.status().is_success() {
                return self.parse_response(response).await;
            }
            match response.text().await {
                Ok(text) => return Self::parse_json(&text),
                Err(e) => {
                    if Self::retry_get_error(
                        &e,
                        &mut connect_retries,
                        attempt,
                        &mut remaining_wait,
                        log_path,
                    )
                    .await
                    {
                        continue;
                    }
                    return Err(Error::UnexpectedError {
                        message: "failed to read response".to_string(),
                        source: Some(Box::new(e.without_url())),
                    });
                }
            }
        }
        unreachable!("the final attempt returns its response")
    }

    fn bounded_retry_delay(
        delay: Duration,
        jitter: Duration,
        remaining_wait: &mut Duration,
    ) -> Option<Duration> {
        if delay > *remaining_wait {
            return None;
        }
        let delay = delay + jitter.min(*remaining_wait - delay);
        *remaining_wait -= delay;
        Some(delay)
    }

    async fn retry_get_error(
        error: &reqwest::Error,
        retries: &mut u32,
        attempt: u32,
        remaining_wait: &mut Duration,
        path: &str,
    ) -> bool {
        if attempt == 5 || error.is_timeout() || !Self::retryable_transport_error(error) {
            return false;
        }
        let (delay, jitter, retry_count, retry_limit) = if error.is_connect() {
            if *retries == 2 {
                return false;
            }
            let delay = Duration::from_millis(rand::thread_rng().gen_range(100..=200) << *retries);
            (delay, Duration::ZERO, *retries + 1, 2)
        } else {
            let delay = Duration::from_secs(1 << attempt);
            (delay, Self::retry_jitter(delay), attempt + 1, 5)
        };
        let Some(delay) = Self::bounded_retry_delay(delay, jitter, remaining_wait) else {
            return false;
        };
        if error.is_connect() {
            *retries = retry_count;
        }
        let reason = if error.is_connect() {
            "connect"
        } else if error.is_decode() {
            "decode"
        } else {
            "read"
        };
        log::warn!(
            "Retrying REST GET {path} after {reason} failure ({retry_count}/{retry_limit}), waiting {delay:?}"
        );
        tokio::time::sleep(delay).await;
        true
    }

    fn retry_jitter(delay: Duration) -> Duration {
        rand::thread_rng().gen_range(Duration::ZERO..=delay / 10)
    }

    fn retryable_transport_error(error: &(dyn std::error::Error + 'static)) -> bool {
        let mut retryable = error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|e| e.is_connect());
        let mut source = Some(error);
        while let Some(error) = source {
            if let Some(error) = error.downcast_ref::<native_tls::Error>() {
                #[cfg(not(any(target_os = "windows", target_vendor = "apple")))]
                {
                    // Follow TLS I/O causes. OpenSSL also reports a cause-less syscall EOF
                    // through native-tls's exact "unexpected EOF" display text.
                    retryable = std::error::Error::source(error).is_none()
                        && error.to_string() == "unexpected EOF";
                }
                #[cfg(target_vendor = "apple")]
                {
                    retryable = Self::retryable_apple_tls_error(&error.to_string());
                }
                #[cfg(target_os = "windows")]
                {
                    retryable = Self::retryable_windows_tls_error(&error.to_string());
                }
            }
            #[cfg(target_vendor = "apple")]
            if let Some(error) = error.downcast_ref::<security_framework::base::Error>() {
                retryable = Self::APPLE_TLS_TRANSPORT_CODES.contains(&error.code());
            }
            // OpenSSL 3 exposes a peer EOF as an SSL reason instead of a syscall error.
            #[cfg(not(any(target_os = "windows", target_vendor = "apple")))]
            if let Some(errors) = error.downcast_ref::<openssl::error::ErrorStack>() {
                retryable |= !errors.errors().is_empty()
                    && errors.errors().iter().all(|error| {
                        error.library() == Some("SSL routines")
                            && error.reason() == Some("unexpected eof while reading")
                    });
            }
            if let Some(error) = error.downcast_ref::<hyper::Error>() {
                if error.is_parse() || error.is_user() {
                    return false;
                }
                retryable |=
                    error.is_incomplete_message() || error.is_closed() || error.is_canceled();
            }
            if let Some(error) = error.downcast_ref::<std::io::Error>() {
                retryable |= matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::NotConnected
                );
            }
            // io::Error::source() may skip the wrapped error itself.
            source = error
                .downcast_ref::<std::io::Error>()
                .and_then(|error| error.get_ref())
                .map(|error| error as &(dyn std::error::Error + 'static))
                .or_else(|| error.source());
        }
        retryable
    }

    #[cfg(target_vendor = "apple")]
    const APPLE_TLS_TRANSPORT_CODES: [i32; 5] = {
        use security_framework_sys::secure_transport::{
            errSSLClosedAbort, errSSLClosedGraceful, errSSLClosedNoNotify, errSSLConnectionRefused,
        };
        [
            errSSLClosedGraceful,
            errSSLClosedAbort,
            errSSLClosedNoNotify,
            errSSLConnectionRefused,
            -9852, // errSSLTransportReset
        ]
    };

    #[cfg(target_vendor = "apple")]
    fn retryable_apple_tls_error(message: &str) -> bool {
        use security_framework::base::Error;

        // native-tls hides OSStatus and its source on Apple. Generate the same system
        // messages instead of depending on English text or private Debug formatting.
        Self::APPLE_TLS_TRANSPORT_CODES
            .iter()
            .any(|&code| message == Error::from_code(code).to_string())
    }

    #[cfg(any(target_os = "windows", test))]
    fn retryable_windows_tls_error(message: &str) -> bool {
        // Schannel's native-tls wrapper hides io::Error's kind and OS code.
        // Match its EOF literal or system-generated Winsock messages, including locale.
        message == "unexpected EOF during handshake"
            || [
                10052, // WSAENETRESET
                10053, // WSAECONNABORTED
                10054, // WSAECONNRESET
                10057, // WSAENOTCONN
                10058, // WSAESHUTDOWN
                10061, // WSAECONNREFUSED
            ]
            .iter()
            .any(|&code| message == std::io::Error::from_raw_os_error(code).to_string())
    }

    fn retry_delay(
        retry_after: Option<&str>,
        attempt: u32,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Duration {
        if let Some(value) = retry_after {
            let value = value.trim();
            let delay = value
                .parse::<u64>()
                .ok()
                .map(Duration::from_secs)
                .or_else(|| {
                    httpdate::parse_http_date(value)
                        .ok()
                        .and_then(|date| date.duration_since(now.into()).ok())
                });
            if let Some(delay) = delay.filter(|delay| !delay.is_zero()) {
                return delay;
            }
        }
        Duration::from_secs(1 << attempt.min(6))
    }

    /// Perform a POST request with a JSON body.
    ///
    /// # Arguments
    /// * `path` - The path to append to the base URL.
    /// * `body` - The JSON body to send.
    ///
    /// # Returns
    /// The parsed JSON response.
    pub async fn post<T: DeserializeOwned, B: serde::Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        self.parse_response(self.send_post(path, body).await?).await
    }

    /// Send a mutation whose successful response has no defined payload.
    pub(crate) async fn post_without_response<B: serde::Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<()> {
        Self::response_text(self.send_post(path, body).await?).await?;
        Ok(())
    }

    async fn send_post<B: serde::Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<reqwest::Response> {
        let url = self.request_url(path);
        let body_str = serde_json::to_string(body).ok();
        let headers = self
            .build_auth_headers("POST", path, body_str.as_deref(), HashMap::new())
            .await?;
        let request = self.client.post(&url).json(body);
        let request = Self::apply_headers(request, &headers)?;
        request.send().await.map_err(|e| Error::UnexpectedError {
            message: "http post failed".to_string(),
            source: Some(Box::new(e.without_url())),
        })
    }

    /// Perform a DELETE request with optional query parameters.
    ///
    /// # Arguments
    /// * `path` - The path to append to the base URL.
    /// * `params` - Optional query parameters as key-value pairs.
    ///
    /// # Returns
    /// The parsed JSON response.
    pub async fn delete<T: DeserializeOwned>(
        &self,
        path: &str,
        params: Option<&[(impl AsRef<str>, impl AsRef<str>)]>,
    ) -> Result<T> {
        self.parse_response(self.send_delete(path, params).await?)
            .await
    }

    /// Delete metadata, ignoring the successful payload as Java does.
    pub(crate) async fn delete_without_response(&self, path: &str) -> Result<()> {
        Self::response_text(self.send_delete(path, None::<&[(&str, &str)]>).await?).await?;
        Ok(())
    }

    async fn send_delete(
        &self,
        path: &str,
        params: Option<&[(impl AsRef<str>, impl AsRef<str>)]>,
    ) -> Result<reqwest::Response> {
        let url = self.request_url(path);

        let params_map: HashMap<String, String> = match params {
            Some(p) => p
                .iter()
                .map(|(k, v)| (k.as_ref().to_string(), v.as_ref().to_string()))
                .collect(),
            None => HashMap::new(),
        };

        let headers = self
            .build_auth_headers("DELETE", path, None, params_map)
            .await?;

        let mut request = self.client.delete(&url);
        if let Some(p) = params {
            for (key, value) in p {
                request = request.query(&[(key.as_ref(), value.as_ref())]);
            }
        }

        let request = Self::apply_headers(request, &headers)?;
        request.send().await.map_err(|e| Error::UnexpectedError {
            message: "http delete failed".to_string(),
            source: Some(Box::new(e.without_url())),
        })
    }

    /// The URL parser removes even percent-encoded dot segments. Use an HTTP URI
    /// directly for paths containing such names and mutations that must not redirect.
    /// The catalog still owns the transport, credentials and error handling.
    pub(super) async fn request_exact(
        &self,
        method: http::Method,
        path: &str,
        params: &[(&str, String)],
        body: Option<String>,
    ) -> Result<String> {
        // Normalize the gateway exactly as reqwest does, before appending opaque names.
        let base = reqwest::Url::parse(&self.base_url).map_err(|_| Error::ConfigInvalid {
            message: "Invalid REST base URI".into(),
        })?;
        let mut url = format!("{}{path}", base.as_str().trim_end_matches('/'));
        let read = method == http::Method::GET;
        if !params.is_empty() {
            url.push('?');
            url::form_urlencoded::Serializer::new(&mut url)
                .extend_pairs(params)
                .finish();
        }
        let params = params
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        let headers = self
            .build_auth_headers(method.as_str(), path, body.as_deref(), params)
            .await?;
        let mut builder = http::Request::builder().method(method).uri(url);
        if body.is_some() {
            builder = builder.header(http::header::CONTENT_TYPE, "application/json");
        }
        let mut request = builder
            .body(reqwest::Body::from(body.unwrap_or_default()))
            .map_err(|_| Error::ConfigInvalid {
                message: "Invalid REST URI".into(),
            })?;
        if let Ok(agent) = HeaderValue::from_str(&self.user_agent) {
            request
                .headers_mut()
                .insert(http::header::USER_AGENT, agent);
        }
        request.headers_mut().extend(Self::header_map(&headers)?);

        let client = self
            .exact_path_client
            .get_or_try_init(|| async {
                let mut http = hyper_util::client::legacy::connect::HttpConnector::new();
                http.enforce_http(false);
                let tls = native_tls::TlsConnector::new().map_err(|e| Error::UnexpectedError {
                    message: "Failed to initialize REST TLS".into(),
                    source: Some(Box::new(e)),
                })?;
                let connector = hyper_tls::HttpsConnector::from((http, tls.into()));
                Ok::<_, Error>(
                    hyper_util::client::legacy::Client::builder(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .retry_canceled_requests(false)
                    .build(connector),
                )
            })
            .await?;
        tokio::time::timeout(Duration::from_secs(180), async {
            let response = client
                .request(request)
                .await
                .map_err(|e| Error::UnexpectedError {
                    message: "REST request failed".into(),
                    source: Some(Box::new(e)),
                })?;
            let status = response.status();
            let response = reqwest::Response::from(response.map(reqwest::Body::wrap));
            if read && matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308) {
                // Re-sign a redirected GET within this catalog. Never forward credentials
                // to another origin or turn a redirected write into a successful read.
                let target = response
                    .headers()
                    .get(http::header::LOCATION)
                    .and_then(|h| h.to_str().ok())
                    .filter(|s| s.starts_with('/'))
                    .and_then(|s| base.join(s).ok())
                    .filter(|target| target.origin() == base.origin());
                if let Some(target) = target {
                    let params = target.query_pairs().into_owned().collect();
                    let headers = self
                        .build_auth_headers("GET", target.path(), None, params)
                        .await?;
                    let request = Self::apply_headers(self.client.get(target), &headers)?;
                    let redirected = request.send().await.map_err(|e| Error::UnexpectedError {
                        message: "REST redirect failed".into(),
                        source: Some(Box::new(e.without_url())),
                    })?;
                    return Self::response_text(redirected).await;
                }
            }
            // Java RESTUtil.isSuccessful accepts these three statuses. A redirect
            // body can contain a document or a signed URL and is never an error message.
            if !status.is_client_error()
                && !status.is_server_error()
                && !matches!(status.as_u16(), 200 | 202 | 204)
            {
                return Err(RestError::Unexpected {
                    code: status.as_u16().into(),
                    message: format!("HTTP {status}"),
                }
                .into());
            }
            Self::response_text(response).await
        })
        .await
        .map_err(|_| Error::UnexpectedError {
            message: "REST request timed out".into(),
            source: None,
        })?
    }

    /// Set the authentication function for this client.
    pub fn set_auth_function(&mut self, auth_function: RESTAuthFunction) {
        self.auth_function = Some(auth_function);
    }

    /// Build auth headers for a request.
    async fn build_auth_headers(
        &self,
        method: &str,
        path: &str,
        data: Option<&str>,
        params: HashMap<String, String>,
    ) -> Result<HashMap<String, String>> {
        if let Some(ref auth_fn) = self.auth_function {
            let parameter =
                RESTAuthParameter::new(method, path, data.map(|s| s.to_string()), params);
            auth_fn.apply(&parameter).await
        } else {
            Ok(HashMap::new())
        }
    }

    /// Apply headers to a request builder.
    fn apply_headers(
        request: reqwest::RequestBuilder,
        headers: &HashMap<String, String>,
    ) -> Result<reqwest::RequestBuilder> {
        // Replace JSON's default Content-Type rather than append a second value.
        Ok(request.headers(Self::header_map(headers)?))
    }

    fn header_map(headers: &HashMap<String, String>) -> Result<HeaderMap> {
        HeaderMap::try_from(headers).map_err(|error| Error::UnexpectedError {
            message: "Invalid REST request headers".to_string(),
            source: Some(Box::new(error)),
        })
    }

    fn request_url(&self, path: &str) -> String {
        if path.is_empty() || path == "/" {
            self.base_url.clone()
        } else if path.starts_with('/') {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}/{}", self.base_url, path)
        }
    }

    async fn response_text(resp: reqwest::Response) -> Result<String> {
        let status = resp.status();
        let text = match resp.text().await {
            Ok(text) => text,
            Err(error) if !status.is_success() => {
                let error = error.without_url();
                let mut message = format!("failed to read response: {error}");
                let mut source = std::error::Error::source(&error);
                while let Some(cause) = source {
                    message.push_str(&format!(": {cause}"));
                    source = cause.source();
                }
                message
            }
            Err(error) => {
                return Err(Error::UnexpectedError {
                    message: "failed to read response".to_string(),
                    source: Some(Box::new(error.without_url())),
                });
            }
        };
        if !status.is_success() {
            // Parse error response as ErrorResponse and map code to corresponding error
            let error_response: super::ErrorResponse =
                RestError::parse_error_response(&text, status.as_u16());
            let rest_error: RestError = RestError::from_error_response(error_response);
            return Err(Error::from(rest_error));
        }
        Ok(text)
    }

    async fn parse_response<T: DeserializeOwned>(&self, resp: reqwest::Response) -> Result<T> {
        let text = Self::response_text(resp).await?;
        Self::parse_json(&text)
    }

    pub(super) fn parse_json<T: DeserializeOwned>(text: &str) -> Result<T> {
        // Handle empty response body - return null as default for types like serde_json::Value
        if text.trim().is_empty() {
            return serde_json::from_str("null").map_err(|e| Error::UnexpectedError {
                message: "failed to parse empty response".to_string(),
                source: Some(Box::new(e)),
            });
        }

        serde_json::from_str(text).map_err(|e| Error::UnexpectedError {
            message: "failed to parse json".to_string(),
            source: Some(Box::new(e)),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use axum::extract::State;
    use axum::http::{header, HeaderMap, Uri};
    use axum::routing::get;
    use axum::{Json, Router};

    use super::*;
    use crate::api::auth::AuthProvider;

    struct NonceProvider(Arc<AtomicUsize>);

    #[async_trait]
    impl AuthProvider for NonceProvider {
        async fn merge_auth_header(
            &self,
            mut headers: HashMap<String, String>,
            _: &RESTAuthParameter,
        ) -> Result<HashMap<String, String>> {
            let nonce = self.0.fetch_add(1, Ordering::SeqCst);
            headers.insert("x-test-nonce".to_string(), nonce.to_string());
            Ok(headers)
        }
    }

    async fn flaky_server(
        actions: Vec<&'static str>,
        retry_after: &'static str,
    ) -> (
        HttpClient,
        Arc<Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let received = Arc::new(Mutex::new(Vec::new()));
        let requests = received.clone();
        let auth = RESTAuthFunction::new(
            HashMap::new(),
            Box::new(NonceProvider(Arc::new(AtomicUsize::new(0)))),
        );
        let mut client = HttpClient::new(
            &format!("http://{}", listener.local_addr().unwrap()),
            Some(auth),
        )
        .unwrap();
        client.client = reqwest::Client::builder().no_proxy().build().unwrap();
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 1024];
                while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                    let len = stream.read(&mut buffer).await.unwrap();
                    if len == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..len]);
                }
                let action = {
                    let mut requests = requests.lock().unwrap();
                    requests.push(String::from_utf8(request).unwrap());
                    actions[(requests.len() - 1).min(actions.len() - 1)]
                };
                if action == "disconnect" {
                    continue;
                }
                if action == "malformed" {
                    let _ = stream.write_all(b"not an HTTP response\r\n\r\n").await;
                    continue;
                }
                if action == "truncated_gzip" {
                    let _ = stream.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 19\r\nContent-Encoding: gzip\r\nConnection: close\r\n\r\n"
                    ).await;
                    let _ = stream
                        .write_all(&[
                            31, 139, 8, 0, 0, 0, 0, 0, 2, 3, 171, 174, 5, 0, 67, 191, 166, 163, 2,
                        ])
                        .await;
                    continue;
                }
                if matches!(
                    action,
                    "timeout_headers" | "timeout_body" | "timeout_error_body"
                ) {
                    if action != "timeout_headers" {
                        let status = if action == "timeout_error_body" {
                            503
                        } else {
                            200
                        };
                        let headers = format!(
                            "HTTP/1.1 {status} Test\r\nContent-Length: 100\r\nRetry-After: {retry_after}\r\nConnection: close\r\n\r\n"
                        );
                        stream.write_all(headers.as_bytes()).await.unwrap();
                    }
                    // Keep the socket open until the client times out, so a server
                    // timer cannot turn a read timeout into an unexpected EOF.
                    let _ = stream.read(&mut buffer).await;
                    continue;
                }
                let (status, length, body) = match action {
                    "truncated" => (200, 100, "{"),
                    "invalid" => (200, 2, "no"),
                    "ok" => (200, 2, "{}"),
                    code => {
                        let body = r#"{"message":"service temporarily unavailable"}"#;
                        let truncated = code.strip_prefix("truncated_");
                        (
                            truncated.unwrap_or(code).parse().unwrap(),
                            body.len() + if truncated.is_some() { 100 } else { 0 },
                            body,
                        )
                    }
                };
                let response = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Length: {length}\r\nConnection: close\r\nRetry-After: {retry_after}\r\n\r\n{body}"
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        (client, received, server)
    }

    #[tokio::test]
    async fn get_recovers_from_disconnect_and_resigns_each_attempt() {
        for action in [
            "disconnect",
            "truncated",
            "truncated_gzip",
            "429",
            "502",
            "503",
            "504",
        ] {
            let (client, received, server) = flaky_server(vec![action, "ok"], "1").await;
            let result = client
                .get::<serde_json::Value>("/v1/config", Some(&[("warehouse", "test")]))
                .await;
            server.abort();
            assert_eq!(result.unwrap(), serde_json::json!({}), "{action}");
            let requests = received.lock().unwrap();
            assert_eq!(requests.len(), 2, "{action}");
            for (nonce, request) in requests.iter().enumerate() {
                assert!(request.starts_with("GET /v1/config?warehouse=test HTTP/1.1\r\n"));
                assert!(request.contains(&format!("x-test-nonce: {nonce}\r\n")));
            }
        }
    }

    #[cfg(target_vendor = "apple")]
    #[test]
    fn apple_tls_retries_only_transport_statuses() {
        use security_framework::base::Error;

        // Include certificate, protocol, fatal peer alerts and network timeouts.
        for code in -9866..=-9800 {
            let expected = matches!(code, -9805 | -9806 | -9816 | -9844 | -9852);
            assert_eq!(
                HttpClient::retryable_apple_tls_error(&Error::from_code(code).to_string()),
                expected,
                "handshake OSStatus {code}"
            );
            assert_eq!(
                HttpClient::retryable_transport_error(&Error::from_code(code)),
                expected,
                "direct post-handshake OSStatus {code}"
            );
            let wrapped = std::io::Error::other(Error::from_code(code));
            assert_eq!(
                HttpClient::retryable_transport_error(&wrapped),
                expected,
                "wrapped post-handshake OSStatus {code}"
            );
        }
        assert!(!HttpClient::retryable_apple_tls_error("unknown TLS error"));
    }

    #[test]
    fn retries_transport_errors_wrapped_by_io_other() {
        for kind in [
            std::io::ErrorKind::ConnectionReset,
            std::io::ErrorKind::ConnectionAborted,
            std::io::ErrorKind::UnexpectedEof,
            std::io::ErrorKind::BrokenPipe,
        ] {
            let error = std::io::Error::other(std::io::Error::new(kind, "peer disconnected"));
            assert!(HttpClient::retryable_transport_error(&error), "{kind:?}");
        }
        for kind in [
            std::io::ErrorKind::InvalidData,
            std::io::ErrorKind::PermissionDenied,
            std::io::ErrorKind::TimedOut,
        ] {
            let error = std::io::Error::other(std::io::Error::new(kind, "permanent failure"));
            assert!(!HttpClient::retryable_transport_error(&error), "{kind:?}");
        }
    }

    #[test]
    fn windows_tls_retries_only_transport_errors() {
        assert!(HttpClient::retryable_windows_tls_error(
            "unexpected EOF during handshake"
        ));
        for code in [10052, 10053, 10054, 10057, 10058, 10061] {
            assert!(HttpClient::retryable_windows_tls_error(
                &std::io::Error::from_raw_os_error(code).to_string()
            ));
        }
        // Socket timeout plus Schannel protocol, certificate and hostname errors.
        for code in [
            10060,
            0x80090308u32 as i32,
            0x80090326u32 as i32,
            0x80090325u32 as i32,
            0x80090328u32 as i32,
            0x80090322u32 as i32,
            0x800B0109u32 as i32,
        ] {
            assert!(!HttpClient::retryable_windows_tls_error(
                &std::io::Error::from_raw_os_error(code).to_string()
            ));
        }
        assert!(!HttpClient::retryable_windows_tls_error(
            "unknown TLS error"
        ));
    }

    #[tokio::test]
    async fn tls_handshake_disconnects_use_connection_retries_but_protocol_errors_do_not() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for (action, expected) in [("eof", 3), ("reset", 3), ("protocol", 1)] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let connections = Arc::new(AtomicUsize::new(0));
            let accepted = connections.clone();
            let server = tokio::spawn(async move {
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    accepted.fetch_add(1, Ordering::SeqCst);
                    let mut header = [0; 5];
                    stream.read_exact(&mut header).await.unwrap();
                    let length = u16::from_be_bytes([header[3], header[4]]) as usize;
                    let mut hello = vec![0; length];
                    stream.read_exact(&mut hello).await.unwrap();
                    if action == "reset" {
                        stream.set_zero_linger().unwrap();
                    } else if action == "protocol" {
                        stream
                            .write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n")
                            .await
                            .unwrap();
                    }
                }
            });
            let signatures = Arc::new(AtomicUsize::new(0));
            let auth =
                RESTAuthFunction::new(HashMap::new(), Box::new(NonceProvider(signatures.clone())));
            let mut client = HttpClient::new(&format!("https://{address}"), Some(auth)).unwrap();
            client.client = reqwest::Client::builder()
                .use_native_tls()
                .no_proxy()
                .connect_timeout(Duration::from_secs(1))
                .build()
                .unwrap();
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                client.get::<serde_json::Value>("/v1/config", None::<&[(&str, &str)]>),
            )
            .await;
            server.abort();
            let error = result
                .expect("handshake failures must remain bounded")
                .unwrap_err();
            assert!(matches!(
                error,
                Error::UnexpectedError {
                    source: Some(_),
                    ..
                }
            ));
            assert_eq!(connections.load(Ordering::SeqCst), expected, "{action}");
            assert_eq!(signatures.load(Ordering::SeqCst), expected, "{action}");
        }
    }

    #[tokio::test]
    async fn get_retry_budgets_are_bounded() {
        let mut cases = tokio::task::JoinSet::new();
        for (actions, expected) in [
            (vec!["disconnect"], 6),
            (vec!["truncated"], 6),
            (vec!["503"], 6),
            (vec!["503", "disconnect", "truncated", "503"], 6),
        ] {
            cases.spawn(async move {
                let (client, received, server) = flaky_server(actions, "1").await;
                let result = tokio::time::timeout(
                    Duration::from_secs(45),
                    client.get::<serde_json::Value>("/v1/config", None::<&[(&str, &str)]>),
                )
                .await;
                server.abort();
                assert!(result.unwrap().is_err());
                assert_eq!(received.lock().unwrap().len(), expected);
            });
        }
        while let Some(result) = cases.join_next().await {
            result.unwrap();
        }
    }

    #[tokio::test]
    async fn get_does_not_retry_permanent_errors_or_invalid_json() {
        for action in ["400", "401", "403", "404", "500", "invalid", "malformed"] {
            let (client, received, server) = flaky_server(vec![action], "1").await;
            let result = client
                .get::<serde_json::Value>("/v1/config", None::<&[(&str, &str)]>)
                .await;
            server.abort();
            assert!(result.is_err());
            assert_eq!(received.lock().unwrap().len(), 1, "{action}");
        }
    }

    #[tokio::test]
    async fn get_does_not_repeat_request_or_body_timeouts() {
        for action in ["timeout_headers", "timeout_body"] {
            let (mut client, received, server) = flaky_server(vec![action], "1").await;
            client.client = reqwest::Client::builder()
                .no_proxy()
                .read_timeout(Duration::from_secs(1))
                .build()
                .unwrap();
            let result = tokio::time::timeout(
                Duration::from_secs(2),
                client
                    .get::<serde_json::Value>("/v1/config", Some(&[("token", "sensitive-value")])),
            )
            .await;
            server.abort();
            let error = result
                .expect("a timeout must fail without backoff")
                .unwrap_err();
            assert!(
                matches!(error, Error::UnexpectedError { source: Some(source), .. }
                if source.downcast_ref::<reqwest::Error>().is_some_and(|error| error.is_timeout() && error.url().is_none()))
            );
            assert_eq!(received.lock().unwrap().len(), 1, "{action}");
        }
    }

    #[tokio::test]
    async fn get_rejects_retry_after_exceeding_wait_budget() {
        for retry_after in [
            "3600",
            "Fri, 01 Jan 2100 00:00:00 GMT",
            "Fri Jan  1 00:00:00 2100",
        ] {
            for status in ["429", "502", "503", "504"] {
                let (client, received, server) = flaky_server(vec![status], retry_after).await;
                let result = tokio::time::timeout(
                    Duration::from_secs(3),
                    client.get::<serde_json::Value>("/v1/config", None::<&[(&str, &str)]>),
                )
                .await;
                server.abort();
                assert!(matches!(
                    result.unwrap(),
                    Err(Error::RestApi { source })
                        if source.to_string().contains("service temporarily unavailable")
                            && match source {
                                RestError::ServiceUnavailable { .. } => status == "503",
                                RestError::Unexpected { code, .. } => code.to_string() == status,
                                _ => false,
                            }
                ));
                assert_eq!(received.lock().unwrap().len(), 1);
            }
        }
    }

    #[tokio::test]
    async fn truncated_error_response_keeps_status_when_retries_stop() {
        let mut cases = tokio::task::JoinSet::new();
        for (retry_after, expected_requests) in [("1", 6), ("3600", 1)] {
            for (action, status) in [
                ("truncated_429", 429),
                ("truncated_502", 502),
                ("truncated_503", 503),
                ("truncated_504", 504),
            ] {
                cases.spawn(async move {
                    let (client, received, server) = flaky_server(vec![action], retry_after).await;
                    let result = tokio::time::timeout(
                        Duration::from_secs(10),
                        client.get::<serde_json::Value>("/v1/config", None::<&[(&str, &str)]>),
                    )
                    .await;
                    server.abort();
                    assert!(matches!(
                        result.unwrap(),
                        Err(Error::RestApi { source })
                            if source.to_string().contains("message length")
                                && match source {
                                    RestError::ServiceUnavailable { .. } => status == 503,
                                    RestError::Unexpected { code, .. } => code == status,
                                    _ => false,
                                }
                    ));
                    assert_eq!(received.lock().unwrap().len(), expected_requests);
                });
            }
        }
        while let Some(result) = cases.join_next().await {
            result.unwrap();
        }
    }

    #[tokio::test]
    async fn error_body_timeout_keeps_status_and_cause() {
        let (mut client, received, server) = flaky_server(vec!["timeout_error_body"], "3600").await;
        client.client = reqwest::Client::builder()
            .use_native_tls()
            .no_proxy()
            // The read timeout also covers receiving the initial 503 headers.
            .read_timeout(Duration::from_secs(1))
            .build()
            .unwrap();
        let error = client
            .get::<serde_json::Value>("/v1/config", None::<&[(&str, &str)]>)
            .await
            .unwrap_err();
        server.abort();
        assert!(
            matches!(&error, Error::RestApi {
                source: RestError::ServiceUnavailable { message }
            } if message.contains("timed out")),
            "{error:?}"
        );
        assert_eq!(received.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn exhausted_connection_budget_does_not_count_a_retry() {
        let (client, resolver) = dns_client(usize::MAX, "127.0.0.1:1".parse().unwrap());
        let error = client
            .client
            .get(client.request_url("/"))
            .send()
            .await
            .unwrap_err();
        assert!(error.is_connect());
        let mut retries = 0;
        let mut remaining = Duration::ZERO;
        assert!(!HttpClient::retry_get_error(&error, &mut retries, 0, &mut remaining, "/").await);
        assert_eq!(retries, 0);
        assert_eq!(remaining, Duration::ZERO);
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn retry_wait_budget_includes_jitter_and_previous_attempts() {
        let mut remaining = Duration::from_secs(64);
        let delay = Duration::from_secs(40);
        assert_eq!(
            HttpClient::bounded_retry_delay(delay, Duration::ZERO, &mut remaining).unwrap(),
            delay
        );
        assert!(HttpClient::bounded_retry_delay(delay, Duration::ZERO, &mut remaining).is_none());
        assert_eq!(remaining, Duration::from_secs(24));

        for seconds in [60, 64] {
            let mut remaining = Duration::from_secs(64);
            assert_eq!(
                HttpClient::bounded_retry_delay(
                    Duration::from_secs(seconds),
                    Duration::from_secs(6),
                    &mut remaining,
                )
                .unwrap(),
                Duration::from_secs(64)
            );
            assert_eq!(remaining, Duration::ZERO);
        }
    }

    #[tokio::test]
    async fn mutations_do_not_retry_disconnect_or_gateway_errors() {
        for action in ["disconnect", "truncated", "502", "503", "504"] {
            let (client, received, server) = flaky_server(vec![action], "1").await;
            assert!(client
                .post::<serde_json::Value, _>("/v1/commit", &serde_json::json!({}))
                .await
                .is_err());
            assert_eq!(received.lock().unwrap().len(), 1, "{action}");
            assert!(client
                .delete::<serde_json::Value>("/v1/table", None::<&[(&str, &str)]>)
                .await
                .is_err());
            server.abort();
            assert_eq!(received.lock().unwrap().len(), 2, "{action}");
        }
    }

    struct FlakyResolver {
        calls: AtomicUsize,
        failures: usize,
        address: std::net::SocketAddr,
    }

    impl reqwest::dns::Resolve for FlakyResolver {
        fn resolve(&self, _: reqwest::dns::Name) -> reqwest::dns::Resolving {
            let fail = self.calls.fetch_add(1, Ordering::SeqCst) < self.failures;
            let address = self.address;
            Box::pin(async move {
                if fail {
                    Err(std::io::Error::other("injected DNS failure").into())
                } else {
                    Ok(Box::new(std::iter::once(address)) as reqwest::dns::Addrs)
                }
            })
        }
    }

    fn dns_client(
        failures: usize,
        address: std::net::SocketAddr,
    ) -> (HttpClient, Arc<FlakyResolver>) {
        let resolver = Arc::new(FlakyResolver {
            calls: AtomicUsize::new(0),
            failures,
            address,
        });
        let mut client = HttpClient::new("http://retry.test", None).unwrap();
        client.client = reqwest::Client::builder()
            .no_proxy()
            .dns_resolver(resolver.clone())
            .connect_timeout(Duration::from_secs(180))
            .read_timeout(Duration::from_secs(180))
            .build()
            .unwrap();
        (client, resolver)
    }

    #[tokio::test]
    async fn get_recovers_from_dns_failure() {
        let app = Router::new().route("/", get(|| async { Json(serde_json::json!({"ok": true})) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, resolver) = dns_client(1, listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let result = client
            .get::<serde_json::Value>("/", None::<&[(&str, &str)]>)
            .await
            .unwrap();
        assert_eq!(result, serde_json::json!({"ok": true}));
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn dns_retry_preserves_slow_response_headers() {
        let app = Router::new().route(
            "/",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(6)).await;
                Json(serde_json::json!({"ok": true}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, resolver) = dns_client(1, listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            client.get::<serde_json::Value>("/", None::<&[(&str, &str)]>),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result, serde_json::json!({"ok": true}));
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn persistent_dns_failure_is_bounded() {
        let (client, resolver) = dns_client(usize::MAX, "127.0.0.1:1".parse().unwrap());
        let error = tokio::time::timeout(
            Duration::from_secs(3),
            client.get::<serde_json::Value>("/", None::<&[(&str, &str)]>),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(matches!(
            error,
            Error::UnexpectedError {
                source: Some(source),
                ..
            } if source.downcast_ref::<reqwest::Error>().is_some_and(|error| error.is_connect())
        ));
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn mutations_do_not_retry_dns_failure() {
        let (client, resolver) = dns_client(usize::MAX, "127.0.0.1:1".parse().unwrap());
        assert!(client
            .post::<serde_json::Value, _>("/", &serde_json::json!({}))
            .await
            .is_err());
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
        assert!(client
            .delete::<serde_json::Value>("/", None::<&[(&str, &str)]>)
            .await
            .is_err());
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn transport_errors_do_not_expose_request_urls() {
        let (client, resolver) = dns_client(usize::MAX, "127.0.0.1:1".parse().unwrap());
        let path = "/v1/config?token=sensitive-value";
        let errors = [
            client
                .get::<serde_json::Value>(path, None::<&[(&str, &str)]>)
                .await
                .unwrap_err(),
            client
                .post::<serde_json::Value, _>(path, &serde_json::json!({}))
                .await
                .unwrap_err(),
            client
                .delete::<serde_json::Value>(path, None::<&[(&str, &str)]>)
                .await
                .unwrap_err(),
        ];
        for error in errors {
            let Error::UnexpectedError {
                source: Some(source),
                ..
            } = error
            else {
                panic!("expected the original transport error");
            };
            let request = source.downcast_ref::<reqwest::Error>().unwrap();
            assert!(request.is_connect());
            assert!(request.url().is_none());
            assert!(!request.to_string().contains("sensitive-value"));
        }
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn retry_after_or_exponential_backoff_matches_java() {
        let now = chrono::DateTime::parse_from_rfc3339("2025-04-16T03:44:46Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        for (header, attempt, seconds) in [
            (Some("5"), 0, 5),
            (Some("Wed, 16 Apr 2025 03:44:49 GMT"), 0, 3),
            (Some("Wed, 16 Apr 2025 03:44:45 GMT"), 2, 4),
            (None, 0, 1),
            (Some("invalid"), 3, 8),
            (Some("0"), 1, 2),
        ] {
            assert_eq!(
                HttpClient::retry_delay(header, attempt, now),
                Duration::from_secs(seconds)
            );
        }
    }

    #[test]
    fn retry_after_accepts_all_http_date_formats() {
        let now = chrono::DateTime::parse_from_rfc3339("1994-11-06T08:49:34Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        assert_eq!(
            HttpClient::retry_delay(Some(" 3 "), 0, now),
            Duration::from_secs(3)
        );
        for header in [
            "Sun, 06 Nov 1994 08:49:37 GMT",
            "Sunday, 06-Nov-94 08:49:37 GMT",
            "Sun Nov  6 08:49:37 1994",
        ] {
            assert_eq!(
                HttpClient::retry_delay(Some(header), 0, now),
                Duration::from_secs(3)
            );
            assert_eq!(
                HttpClient::retry_delay(Some(header), 2, now + chrono::Duration::seconds(4)),
                Duration::from_secs(4)
            );
        }
    }

    #[tokio::test]
    async fn invalid_get_headers_fail_before_sending() {
        let auth = RESTAuthFunction::new(
            HashMap::from([("X-Invalid".to_string(), "line\nbreak".to_string())]),
            Box::new(RecordingProvider(Arc::new(Mutex::new(None)))),
        );
        let client = HttpClient::new("http://localhost:0", Some(auth)).unwrap();
        assert!(
            matches!(client.get::<serde_json::Value>("/", None::<&[(&str, &str)]>).await,
            Err(Error::UnexpectedError { message, .. }) if message == "Invalid REST request headers")
        );
    }

    struct RecordingProvider(Arc<Mutex<Option<HashMap<String, String>>>>);

    #[async_trait]
    impl AuthProvider for RecordingProvider {
        async fn merge_auth_header(
            &self,
            base_header: HashMap<String, String>,
            parameter: &RESTAuthParameter,
        ) -> Result<HashMap<String, String>> {
            *self.0.lock().unwrap() = Some(parameter.parameters.clone());
            Ok(base_header)
        }
    }

    async fn probe(
        State(query): State<Arc<Mutex<Option<String>>>>,
        uri: Uri,
    ) -> Json<serde_json::Value> {
        *query.lock().unwrap() = uri.query().map(str::to_string);
        Json(serde_json::json!({}))
    }

    async fn record_user_agents(
        State(user_agents): State<Arc<Mutex<Vec<Vec<String>>>>>,
        headers: HeaderMap,
    ) -> Json<serde_json::Value> {
        let values = headers
            .get_all(header::USER_AGENT)
            .iter()
            .map(|value| value.to_str().unwrap().to_string())
            .collect();
        user_agents.lock().unwrap().push(values);
        Json(serde_json::json!({"databases": [], "nextPageToken": null}))
    }

    /// The User-Agent headers a REST catalog sends to list databases, with `extra` catalog options.
    async fn sent_user_agents(extra: &[(&str, &str)]) -> Vec<String> {
        sent_user_agents_with_config(extra, None).await
    }

    /// Like [`sent_user_agents`], bootstrapping from a server returning `config` when set.
    async fn sent_user_agents_with_config(
        extra: &[(&str, &str)],
        config: Option<serde_json::Value>,
    ) -> Vec<String> {
        let user_agents = Arc::new(Mutex::new(Vec::new()));
        let config_required = config.is_some();
        let config = config.unwrap_or_else(|| serde_json::json!({}));
        let app = Router::new()
            .route("/v1/databases", get(record_user_agents))
            .route("/v1/config", get(move || async move { Json(config) }))
            .with_state(user_agents.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let _server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut options = crate::common::Options::new();
        options.set("uri", format!("http://{address}"));
        options.set("warehouse", "warehouse");
        options.set("token.provider", "bear");
        options.set("token", "token");
        for (key, value) in extra {
            options.set(*key, *value);
        }
        let api = crate::api::rest_api::RESTApi::new(options, config_required)
            .await
            .unwrap();
        api.list_databases().await.unwrap();

        let mut user_agents = user_agents.lock().unwrap();
        assert_eq!(user_agents.len(), 1);
        user_agents.pop().unwrap()
    }

    #[tokio::test]
    async fn test_default_user_agent_is_sent() {
        assert_eq!(
            sent_user_agents(&[]).await,
            vec![format!(
                "paimon-rust/{}(reqwest)",
                env!("CARGO_PKG_VERSION")
            )]
        );
    }

    #[tokio::test]
    async fn test_user_agent_options_are_sent() {
        let options = [
            ("user-agent.features", "Flink"),
            ("user-agent.extended", "vvr"),
        ];
        assert_eq!(
            sent_user_agents(&options).await,
            vec![format!(
                "paimon-rust/{}(reqwest;Flink) vvr",
                env!("CARGO_PKG_VERSION")
            )]
        );
    }

    #[tokio::test]
    async fn test_user_agent_header_option_wins() {
        let options = [
            ("header.User-Agent", "starrocks/user"),
            ("user-agent.features", "Flink"),
        ];
        assert_eq!(
            sent_user_agents(&options).await,
            vec!["starrocks/user".to_string()]
        );
    }

    #[tokio::test]
    async fn test_user_agent_options_from_server_config_are_sent() {
        let config = serde_json::json!({
            "defaults": {"user-agent.features": "ServerFeature"},
            "overrides": {"user-agent.extended": "catalog-tag"},
        });
        assert_eq!(
            sent_user_agents_with_config(&[], Some(config)).await,
            vec![format!(
                "paimon-rust/{}(reqwest;ServerFeature) catalog-tag",
                env!("CARGO_PKG_VERSION")
            )]
        );
    }

    #[tokio::test]
    async fn test_user_agent_header_option_wins_over_server_config() {
        let config = serde_json::json!({
            "defaults": {"user-agent.features": "ServerFeature"},
            "overrides": {"user-agent.extended": "catalog-tag"},
        });
        assert_eq!(
            sent_user_agents_with_config(&[("header.User-Agent", "starrocks/user")], Some(config))
                .await,
            vec!["starrocks/user".to_string()]
        );
    }

    fn canonical(pairs: impl Iterator<Item = String>) -> String {
        let mut parts: Vec<String> = pairs.collect();
        parts.sort();
        parts.join("&")
    }

    #[tokio::test]
    async fn test_query_parameters_are_signed_as_sent() {
        let sent_query = Arc::new(Mutex::new(None));
        let app = Router::new()
            .route("/probe", get(probe))
            .with_state(sent_query.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let _server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let signed_params = Arc::new(Mutex::new(None));
        let auth_function = RESTAuthFunction::new(
            HashMap::new(),
            Box::new(RecordingProvider(signed_params.clone())),
        );
        let client = HttpClient::new(&format!("http://{address}"), Some(auth_function)).unwrap();

        client
            .get::<serde_json::Value>(
                "/probe",
                Some(&[("principal", "acs:ram::1:role/Admin"), ("pattern", "db%")]),
            )
            .await
            .unwrap();

        let signed = signed_params.lock().unwrap().clone().unwrap();
        let sent = sent_query.lock().unwrap().clone().unwrap();

        assert_eq!(
            canonical(signed.iter().map(|(key, value)| format!("{key}={value}"))),
            canonical(sent.split('&').map(str::to_string)),
        );
        assert_eq!(
            signed.get("principal").map(String::as_str),
            Some("acs%3Aram%3A%3A1%3Arole%2FAdmin"),
        );
    }
}
