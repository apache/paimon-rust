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

//! REST resources whose path segments are opaque even when they are "." or "..".

use std::pin::Pin;
use std::task::{Context, Poll};

use http::{header, HeaderValue, Method, Request, Uri};
use hyper::rt::{Read, ReadBufCursor, Write};
use hyper_tls::HttpsConnector;
use hyper_util::client::legacy::connect::{proxy::Tunnel, Connected, Connection, HttpConnector};
use hyper_util::client::legacy::{self, Client};
use hyper_util::client::proxy::matcher::Matcher;
use hyper_util::rt::TokioExecutor;
use reqwest::{Body, Response, Url};
use serde::de::DeserializeOwned;
use tower::{util::BoxCloneSyncService, BoxError, ServiceExt};
use tower_http::{decompression::Decompression, timeout::TimeoutBody};
use url::Position;

use super::{HttpClient, RestError, SendError, SendResult, REST_TIMEOUT};
use crate::{Error, Result};

impl HttpClient {
    pub(in crate::api) async fn get_exact<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        self.get_with_retry(path, || self.send_exact(Method::GET, path, params, None))
            .await
    }

    pub(in crate::api) async fn mutate_exact(
        &self,
        method: Method,
        path: &str,
        body: Option<String>,
    ) -> Result<String> {
        match self.send_exact(method, path, &[], body).await {
            Ok(response) => Self::response_text(response).await,
            Err(SendError::Other(error)) => Err(error),
            Err(SendError::Transport(source)) => Err(request_error(source)),
        }
    }

    async fn send_exact(
        &self,
        method: Method,
        path: &str,
        params: &[(&str, String)],
        mut body: Option<String>,
    ) -> SendResult {
        // Normalize only the configured gateway, before appending the signed path.
        let base = Url::parse(&self.base_url).map_err(|_| invalid_uri())?;
        let gateway = base.path().trim_end_matches('/');
        let mut url = format!("{}{gateway}{path}", base.origin().ascii_serialization());
        if !params.is_empty() {
            url.push('?');
            let start = url.len();
            url::form_urlencoded::Serializer::for_suffix(&mut url, start)
                .extend_pairs(params)
                .finish();
        }
        let mut uri: Uri = url.parse().map_err(|_| invalid_uri())?;
        // Follow GETs explicitly so every hop preserves encoded dots and is signed
        // for its actual resource. A redirect must never confirm a mutation.
        for hop in 0..=10 {
            let path = uri
                .path()
                .strip_prefix(gateway)
                .filter(|path| path.starts_with('/'))
                .unwrap_or(uri.path());
            let params = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .into_owned()
                .collect();
            let headers = self
                .build_auth_headers(method.as_str(), path, body.as_deref(), params)
                .await?;
            let mut request = Request::builder().method(&method).uri(&uri);
            if body.is_some() {
                request = request.header(header::CONTENT_TYPE, "application/json");
            }
            let mut request = request
                .body(Body::from(body.take().unwrap_or_default()))
                .map_err(|_| invalid_uri())?;
            request.headers_mut().extend(Self::header_map(&headers)?);
            let response = if uri.path().split('/').any(is_encoded_dot) {
                request
                    .headers_mut()
                    .entry(header::USER_AGENT)
                    .or_insert_with(|| self.user_agent.clone());
                self.exact_path_client
                    .get_or_try_init(|| async { ExactPathClient::new(&uri) })
                    .await?
                    .send(request)
                    .await?
            } else {
                let client = self
                    .no_redirect
                    .get_or_try_init(|| async {
                        Self::build_client(&self.user_agent, reqwest::redirect::Policy::none())
                    })
                    .await?;
                let request = reqwest::Request::try_from(request).map_err(|_| invalid_uri())?;
                client.execute(request).await?
            };

            let status = response.status();
            if status.is_client_error()
                || status.is_server_error()
                || matches!(status.as_u16(), 200 | 202 | 204)
            {
                return Ok(response);
            }
            if method == Method::GET
                && hop < 10
                && matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308)
            {
                if let Some(target) = response
                    .headers()
                    .get(header::LOCATION)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|location| redirect(&uri, location))
                {
                    uri = target;
                    continue;
                }
            }
            // As in Java RESTUtil, reject other statuses without echoing a redirect body.
            return Err(Error::from(RestError::Unexpected {
                code: status.as_u16().into(),
                message: format!("HTTP {status}"),
            })
            .into());
        }
        unreachable!("the last redirect is rejected")
    }
}

fn invalid_uri() -> Error {
    Error::ConfigInvalid {
        message: "Invalid REST URI".into(),
    }
}

fn request_error(source: impl Into<BoxError>) -> Error {
    Error::UnexpectedError {
        message: "REST request failed".into(),
        source: Some(source.into()),
    }
}

fn is_encoded_dot(segment: &str) -> bool {
    ["%2E", "%2E%2E", ".%2E", "%2E."]
        .iter()
        .any(|dot| segment.eq_ignore_ascii_case(dot))
}

fn redirect(current: &Uri, location: &str) -> Option<Uri> {
    // Protect existing escapes while resolving relative references. Url::join
    // would otherwise treat %2E as navigation and discard a resource name.
    let current = Url::parse(&current.to_string().replace('%', "%25")).ok()?;
    let target = current.join(&location.replace('%', "%25")).ok()?;
    if target.origin() != current.origin()
        || !target.username().is_empty()
        || target.password().is_some()
    {
        return None;
    }
    target[..Position::AfterQuery]
        .replace("%25", "%")
        .parse()
        .ok()
}

/// Only encoded dot segments require an HTTP URI instead of a WHATWG URL.
/// A catalog and its same-origin redirects share one proxy decision and pool.
pub(super) struct ExactPathClient {
    client:
        BoxCloneSyncService<Request<Body>, http::Response<hyper::body::Incoming>, legacy::Error>,
    proxy_auth: Option<HeaderValue>,
}

impl ExactPathClient {
    fn new(uri: &Uri) -> Result<Self> {
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_connect_timeout(Some(REST_TIMEOUT));
        let tls = native_tls::TlsConnector::new().map_err(request_error)?;
        let connector = HttpsConnector::from((http, tls.clone().into()));
        let mut builder = Client::builder(TokioExecutor::new());
        builder.retry_canceled_requests(false);
        let mut proxy_auth = None;
        let client = match Matcher::from_system().intercept(uri) {
            None => BoxCloneSyncService::new(builder.build(connector)),
            Some(proxy) if uri.scheme_str() == Some("https") => {
                let mut tunnel = Tunnel::new(proxy.uri().clone(), connector);
                if let Some(auth) = proxy.basic_auth() {
                    tunnel = tunnel.with_auth(auth.clone());
                }
                BoxCloneSyncService::new(builder.build(HttpsConnector::from((tunnel, tls.into()))))
            }
            Some(proxy) => {
                proxy_auth = proxy.basic_auth().cloned();
                let forward = connector
                    .map_request(move |_: Uri| proxy.uri().clone())
                    .map_response(ForwardProxy);
                BoxCloneSyncService::new(builder.build(forward))
            }
        };
        Ok(Self { client, proxy_auth })
    }

    async fn send(&self, mut request: Request<Body>) -> SendResult {
        if let Some(auth) = &self.proxy_auth {
            request
                .headers_mut()
                .insert(header::PROXY_AUTHORIZATION, auth.clone());
        }
        // Use reqwest's decompression middleware before decoding success or error bodies.
        let service = Decompression::new(self.client.clone());
        let response = tokio::time::timeout(REST_TIMEOUT, service.oneshot(request))
            .await
            .map_err(request_error)?
            .map_err(|e| SendError::Transport(Box::new(e)))?;
        Ok(Response::from(response.map(|body| {
            Body::wrap(TimeoutBody::new(REST_TIMEOUT, body))
        })))
    }
}

// Tell Hyper to send an absolute request target on forward proxy connections.
struct ForwardProxy<T>(T);

impl<T: Connection> Connection for ForwardProxy<T> {
    fn connected(&self) -> Connected {
        self.0.connected().proxy(true)
    }
}

impl<T: Read + Unpin> Read for ForwardProxy<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: ReadBufCursor<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl<T: Write + Unpin> Write for ForwardProxy<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_redirect_keeps_names_and_never_forwards_auth_to_another_origin() {
        let current = "https://catalog.example/db/%2E/views/v".parse().unwrap();
        assert_eq!(
            redirect(&current, "../%2e%2E/%252E?token=a%2Bb#fragment").unwrap(),
            "https://catalog.example/db/%2E/%2e%2E/%252E?token=a%2Bb"
        );
        assert!(redirect(&current, "//other.example/view").is_none());
        assert!(redirect(&current, "http://catalog.example/view").is_none());
        assert!(redirect(&current, "https://user@catalog.example/view").is_none());
    }
}
