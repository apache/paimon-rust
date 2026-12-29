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

//! HTTP policy and sanitized errors for the IMDS and STS credential exchange.

use std::time::Duration;

use bytes::Bytes;
use http::{Request, Response};
use reqsign_core::HttpSend;

use super::invalid;
use crate::api::auth::dlf_provider::TransientRoleError;
use crate::api::user_agent;
use crate::{Error, Result};

// Reqsign may include the raw response or request URL in an error. Carry only
// classified failures across that boundary, including wrapped IMDS failures.
#[derive(Debug, Clone, Copy)]
pub(super) enum Failure {
    Timeout,
    Transport,
    Throttled,
    Unavailable,
    Denied,
    MissingExpiration,
    Rejected,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Timeout => "timeout",
            Self::Transport => "transport failure",
            Self::Throttled => "throttled",
            Self::Unavailable => "service unavailable",
            Self::Denied => "permission denied",
            Self::MissingExpiration => "missing expiration",
            Self::Rejected => "request rejected",
        })
    }
}

#[derive(Debug)]
struct ExchangeFailure {
    kind: Failure,
    request_id: Option<uuid::Uuid>,
}

impl std::fmt::Display for ExchangeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.kind)?;
        if let Some(id) = self.request_id {
            write!(f, " (request ID {id})")?;
        }
        Ok(())
    }
}

impl std::error::Error for ExchangeFailure {}

pub(super) fn exchange_error(error: reqsign_core::Error) -> Error {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    while let Some(err) = cause {
        if let Some(failure) = err.downcast_ref::<ExchangeFailure>() {
            let message = format!("DLF AssumeRole credential exchange failed: {failure}");
            if matches!(failure.kind, Failure::MissingExpiration) {
                return Error::DataInvalid {
                    message,
                    source: None,
                };
            }
            let transient = matches!(
                failure.kind,
                Failure::Timeout | Failure::Transport | Failure::Throttled | Failure::Unavailable
            );
            return Error::UnexpectedError {
                message,
                source: if transient {
                    Some(Box::new(TransientRoleError))
                } else {
                    None
                },
            };
        }
        cause = err.source();
    }
    Error::DataInvalid {
        message: "Invalid DLF AssumeRole credential response or expiration".into(),
        source: None,
    }
}

impl Failure {
    pub(super) fn error(self) -> reqsign_core::Error {
        self.with_request_id(None)
    }

    fn with_request_id(self, request_id: Option<uuid::Uuid>) -> reqsign_core::Error {
        reqsign_core::Error::unexpected("DLF credential exchange failed").with_source(
            ExchangeFailure {
                kind: self,
                request_id,
            },
        )
    }

    fn transport(err: reqwest::Error) -> reqsign_core::Error {
        if err.is_timeout() {
            Self::Timeout
        } else {
            Self::Transport
        }
        .error()
    }
}

pub(super) fn check_response(resp: Response<Bytes>) -> reqsign_core::Result<Response<Bytes>> {
    let status = resp.status().as_u16();
    let body = serde_json::from_slice::<serde_json::Value>(resp.body()).ok();
    let request_id = || {
        body.as_ref()
            .and_then(|v| v["RequestId"].as_str())
            .and_then(|id| uuid::Uuid::parse_str(id).ok())
            .or_else(|| {
                let id = resp.headers().get("x-acs-request-id")?.to_str().ok()?;
                uuid::Uuid::parse_str(id).ok()
            })
    };
    if status == 200 {
        // Reqsign otherwise reports a missing expiration as a generic parse failure.
        if body.as_ref().is_some_and(|v| {
            v["Credentials"].is_object()
                && v["Credentials"]["Expiration"]
                    .as_str()
                    .is_none_or(|s| s.trim().is_empty())
        }) {
            return Err(Failure::MissingExpiration.with_request_id(request_id()));
        }
        return Ok(resp);
    }
    let code = body
        .as_ref()
        .and_then(|v| v["Code"].as_str())
        .unwrap_or_default();
    let failure = match status {
        429 => Failure::Throttled,
        _ if code == "Throttling" || code.starts_with("Throttling.") => Failure::Throttled,
        408 | 504 => Failure::Timeout,
        500..=599 => Failure::Unavailable,
        401 | 403 => Failure::Denied,
        _ => Failure::Rejected,
    };
    Err(failure.with_request_id(request_id()))
}

#[derive(Debug, Clone)]
pub(super) struct RoleTransport(reqwest::Client);

impl RoleTransport {
    pub(super) fn new() -> Result<Self> {
        Self::build(reqwest::Client::builder(), Duration::from_secs(10))
    }

    fn build(builder: reqwest::ClientBuilder, timeout: Duration) -> Result<Self> {
        let client = builder
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .user_agent(user_agent::default_rest_user_agent())
            .connect_timeout(Duration::from_secs(3))
            .timeout(timeout)
            .build()
            .map_err(|_| invalid("Cannot create DLF AssumeRole client"))?;
        Ok(Self(client))
    }
}

impl HttpSend for RoleTransport {
    async fn http_send(&self, req: Request<Bytes>) -> reqsign_core::Result<Response<Bytes>> {
        let is_sts = req.uri().scheme_str() == Some("https");
        let request = reqwest::Request::try_from(req).map_err(|_| Failure::Rejected.error())?;
        let response = self.0.execute(request).await.map_err(Failure::transport)?;
        let status = response.status();
        // Retain only the request ID for diagnostics, never the entire header map.
        let mut builder = Response::builder().status(status);
        if let Some(id) = response.headers().get("x-acs-request-id") {
            builder = builder.header("x-acs-request-id", id.clone());
        }
        let body = response.bytes().await.map_err(Failure::transport)?;
        let response = builder.body(body).expect("valid HTTP status");
        if !is_sts && status == http::StatusCode::OK {
            return Ok(response);
        }
        check_response(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn transport_handles_http_without_following_redirects_or_exposing_secrets() {
        use axum::{http::HeaderMap, response::Redirect, routing::get, Router};

        let app = Router::new()
            .route(
                "/metadata",
                get(|headers: HeaderMap| async move {
                    assert_eq!(headers["x-aliyun-ecs-metadata-token"], "fixture");
                    "role-name"
                }),
            )
            .route(
                "/redirect",
                get(|| async { Redirect::temporary("/metadata") }),
            )
            .route(
                "/failure",
                get(|| async {
                    (
                        http::StatusCode::SERVICE_UNAVAILABLE,
                        [("x-acs-request-id", "12345678-0000-0000-0000-123456789012")],
                        "private-response",
                    )
                }),
            )
            .route(
                "/slow",
                get(|| async { std::future::pending::<()>().await }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let request = |path: &str| {
            Request::builder()
                .uri(format!("http://{addr}/{path}?token=private-query"))
                .header("x-aliyun-ecs-metadata-token", "fixture")
                .body(Bytes::new())
                .unwrap()
        };

        // An explicit proxy must be cleared just like environment proxies.
        let builder =
            reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:1").unwrap());
        let transport = RoleTransport::build(builder, Duration::from_secs(5)).unwrap();
        let response = transport.http_send(request("metadata")).await.unwrap();
        assert_eq!(response.body().as_ref(), b"role-name");
        for (path, reason) in [
            ("redirect", "request rejected"),
            ("failure", "service unavailable"),
            ("slow", "timeout"),
        ] {
            let client = if path == "slow" {
                RoleTransport::build(reqwest::Client::builder(), Duration::from_millis(100))
                    .unwrap()
            } else {
                transport.clone()
            };
            let err = exchange_error(client.http_send(request(path)).await.unwrap_err());
            assert!(err.to_string().contains(reason), "{err}");
            assert!(!format!("{err:?}").contains("private-"));
            if path == "failure" {
                assert!(err
                    .to_string()
                    .contains("12345678-0000-0000-0000-123456789012"));
            }
            assert_eq!(
                matches!(&err, Error::UnexpectedError { source: Some(cause), .. }
                if cause.is::<TransientRoleError>()),
                path != "redirect"
            );
        }
        server.abort();
    }

    #[test]
    fn request_ids_are_validated_and_body_takes_precedence() {
        let body_id = "12345678-0000-0000-0000-123456789012";
        let header_id = "87654321-0000-0000-0000-123456789012";
        for (body, header, expected) in [
            (
                json!({"RequestId": body_id}).to_string(),
                header_id,
                Some(body_id),
            ),
            (
                json!({"RequestId": "secret-sentinel"}).to_string(),
                header_id,
                Some(header_id),
            ),
            (
                "not JSON: secret-sentinel".into(),
                header_id,
                Some(header_id),
            ),
            ("not JSON: secret-sentinel".into(), "secret-sentinel", None),
        ] {
            let response = Response::builder()
                .status(503)
                .header("x-acs-request-id", header)
                .body(Bytes::from(body))
                .unwrap();
            let err = exchange_error(check_response(response).unwrap_err());
            let message = err.to_string();
            assert!(!format!("{err:?}").contains("secret-sentinel"));
            assert_eq!(message.contains(body_id), expected == Some(body_id));
            assert_eq!(message.contains(header_id), expected == Some(header_id));
            assert_eq!(message.contains("request ID"), expected.is_some());
        }
    }
}
