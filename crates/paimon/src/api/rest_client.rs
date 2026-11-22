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
use reqwest::StatusCode;
use serde::de::DeserializeOwned;
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::OnceCell;

/// Asynchronous HTTP client for REST API calls.
pub struct HttpClient {
    client: reqwest::Client,
    exclusive_create_client: OnceCell<reqwest::Client>,
    user_agent: HeaderValue,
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
        let user_agent = Self::user_agent_header(agent);
        Ok(HttpClient {
            client: Self::build_client(&user_agent, false)?,
            exclusive_create_client: OnceCell::new(),
            user_agent,
            base_url: Self::normalize_uri(base_url)?,
            auth_function,
        })
    }

    /// Replace the default User-Agent, e.g. after options are merged with the server config.
    pub(crate) fn set_user_agent(&mut self, agent: &str) -> Result<()> {
        let user_agent = Self::user_agent_header(agent);
        self.client = Self::build_client(&user_agent, false)?;
        self.user_agent = user_agent;
        self.exclusive_create_client = OnceCell::new();
        Ok(())
    }

    fn user_agent_header(agent: &str) -> HeaderValue {
        HeaderValue::from_str(agent).unwrap_or_else(|_| {
            log::warn!("Invalid REST User-Agent {agent:?}, using the default");
            HeaderValue::from_str(&user_agent::default_rest_user_agent())
                .expect("the default User-Agent is visible ASCII")
        })
    }

    fn build_client(agent: &HeaderValue, exclusive_create: bool) -> Result<reqwest::Client> {
        let builder = reqwest::Client::builder()
            // Java and PyPaimon allow three minutes for connection and response
            // reads. A short total deadline aborts otherwise valid REST calls.
            .connect_timeout(Duration::from_secs(180))
            .read_timeout(Duration::from_secs(180))
            .user_agent(agent.clone());
        let builder = if exclusive_create {
            builder
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
        } else {
            builder
        };
        builder.build().map_err(|error| Error::ConfigInvalid {
            message: format!("Failed to create HTTP client: {error}"),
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
        self.parse_response(self.send_get(path, params).await?)
            .await
    }

    pub(crate) async fn get_with_confirmed_not_found<T: DeserializeOwned>(
        &self,
        path: &str,
    ) -> Result<T> {
        let response = self.send_get(path, None::<&[(&str, &str)]>).await?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND
            && reqwest::Url::parse(&self.request_url(path)).as_ref() != Ok(response.url())
        {
            return Err(Error::UnexpectedError {
                message:
                    "REST table lookup returned HTTP 404 from a different URL after a redirect"
                        .to_string(),
                source: None,
            });
        }
        match self.parse_response(response).await {
            Err(Error::RestApi {
                source: RestError::NoSuchResource { message, .. },
            }) if status != StatusCode::NOT_FOUND => {
                let error = super::ErrorResponse::new(
                    None,
                    None,
                    Some(message),
                    Some(i32::from(status.as_u16())),
                );
                Err(RestError::from_error_response(error).into())
            }
            result => result,
        }
    }

    async fn send_get(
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
            .build_auth_headers("GET", path, None, params_map)
            .await?;

        let mut request = self.client.get(&url);
        if let Some(p) = params {
            for (key, value) in p {
                request = request.query(&[(key.as_ref(), value.as_ref())]);
            }
        }

        let request = Self::apply_headers(request, &headers)?
            .build()
            .map_err(|e| Error::UnexpectedError {
                message: "http get failed".to_string(),
                source: Some(Box::new(e)),
            })?;
        // Retry only idempotent reads. Connection failures include DNS failures.
        // A mutation may have been published before an intermediary returned an
        // error, so POST/DELETE must never enter this loop.
        let mut connect_retries = 0;
        for attempt in 0..=5 {
            let pending = request
                .try_clone()
                .expect("GET requests have no streaming body");
            let response = match self.client.execute(pending).await {
                Ok(response) => response,
                Err(e) => {
                    if e.is_connect() && connect_retries < 2 && attempt < 5 {
                        let delay = Duration::from_millis(
                            rand::thread_rng().gen_range(100..=200) << connect_retries,
                        );
                        connect_retries += 1;
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    return Err(Error::UnexpectedError {
                        message: "http get failed".to_string(),
                        source: Some(Box::new(e)),
                    });
                }
            };
            if attempt == 5 || !matches!(response.status().as_u16(), 429 | 503) {
                return Ok(response);
            }
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok());
            let delay = Self::retry_delay(retry_after, attempt, chrono::Utc::now());
            drop(response);
            tokio::time::sleep(delay).await;
        }
        unreachable!("the final attempt returns its response")
    }

    fn retry_delay(
        retry_after: Option<&str>,
        attempt: u32,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Duration {
        if let Some(value) = retry_after {
            let delay = value
                .parse::<u64>()
                .ok()
                .map(Duration::from_secs)
                .or_else(|| {
                    chrono::DateTime::parse_from_rfc2822(value)
                        .ok()
                        .and_then(|date| date.signed_duration_since(now).to_std().ok())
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
        self.parse_response(self.send_post(&self.client, path, body).await?)
            .await
    }

    /// Send a mutation whose successful response has no defined payload.
    pub(crate) async fn post_without_response<B: serde::Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<()> {
        Self::response_text(self.send_post(&self.client, path, body).await?).await?;
        Ok(())
    }

    pub(crate) async fn post_for_exclusive_create<T: DeserializeOwned, B: serde::Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let client = self
            .exclusive_create_client
            .get_or_try_init(|| async { Self::build_client(&self.user_agent, true) })
            .await?;
        let response = self.send_post(client, path, body).await?;
        let status = response.status();
        let unknown_outcome = || Error::UnexpectedError {
            message: format!(
                "REST create returned HTTP {}. The publication outcome is unknown",
                status.as_u16()
            ),
            source: None,
        };
        if matches!(status, StatusCode::OK | StatusCode::CREATED) {
            return self.parse_response(response).await.map_err(|error| {
                Error::UnexpectedError {
                    message: format!("REST exclusive create did not return the created table: {error}. The publication outcome is unknown"),
                    source: Some(Box::new(error)),
                }
            });
        }
        if status.is_redirection() || status.is_success() {
            return Err(unknown_outcome());
        }
        let result = Self::response_text(response).await;
        let endpoint_missing = status == StatusCode::NOT_FOUND
            && matches!(
                &result,
                Err(Error::RestApi {
                    source: RestError::NoSuchResource {
                        resource_type: None,
                        resource_name: None,
                        ..
                    },
                })
            );
        if endpoint_missing || status == StatusCode::METHOD_NOT_ALLOWED {
            return Err(Error::Unsupported {
                message: "The REST catalog does not support exclusive table creation".to_string(),
            });
        }
        if status != StatusCode::CONFLICT
            && matches!(
                result,
                Err(Error::RestApi {
                    source: RestError::AlreadyExists { .. },
                })
            )
        {
            return Err(unknown_outcome());
        }
        match result {
            Err(error) => Err(error),
            Ok(_) => Err(unknown_outcome()),
        }
    }

    async fn send_post<B: serde::Serialize>(
        &self,
        client: &reqwest::Client,
        path: &str,
        body: &B,
    ) -> Result<reqwest::Response> {
        let url = self.request_url(path);
        let body_str = serde_json::to_string(body).ok();
        let headers = self
            .build_auth_headers("POST", path, body_str.as_deref(), HashMap::new())
            .await?;
        let request = client.post(&url).json(body);
        let request = Self::apply_headers(request, &headers)?;
        request.send().await.map_err(|e| Error::UnexpectedError {
            message: "http post failed".to_string(),
            source: Some(Box::new(e)),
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
            source: Some(Box::new(e)),
        })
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
        let headers = HeaderMap::try_from(headers).map_err(|error| Error::UnexpectedError {
            message: "Invalid REST request headers".to_string(),
            source: Some(Box::new(error)),
        })?;
        // Replace JSON's default Content-Type rather than append a second value.
        Ok(request.headers(headers))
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
        let text = resp.text().await.map_err(|e| Error::UnexpectedError {
            message: "failed to read response".to_string(),
            source: Some(Box::new(e)),
        })?;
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

        // Handle empty response body - return null as default for types like serde_json::Value
        if text.trim().is_empty() {
            return serde_json::from_str("null").map_err(|e| Error::UnexpectedError {
                message: "failed to parse empty response".to_string(),
                source: Some(Box::new(e)),
            });
        }

        serde_json::from_str(&text).map_err(|e| Error::UnexpectedError {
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
                source: Some(_),
                ..
            }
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
