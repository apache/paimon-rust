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

use super::transport::{check_response, Failure};
use super::*;
use crate::api::auth::{DLFAuthProvider, RESTAuthFunction, RESTAuthParameter};
use crate::api::rest_api::RESTApi;
use crate::catalog::{Identifier, RESTTokenFileIO};
use crate::io::FileIOCacheContext;
use bytes::Bytes;
use http::{Request, Response};
use reqsign_core::HttpSend;
use serde_json::json;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

const ROLE: &str = "acs:ram::1234567890123456:role/dlf-reader";

fn options() -> Options {
    let mut opts = Options::new();
    for (key, value) in [
        (Opt::TOKEN_PROVIDER, "dlf"),
        (Opt::DLF_TOKEN_LOADER, "assume_role"),
        (Opt::DLF_ROLE_ARN, ROLE),
        (Opt::URI, "https://cn-hangzhou-vpc.dlf.aliyuncs.com"),
        (Opt::DLF_EXTERNAL_ID, "example-id"),
    ] {
        opts.set(key, value);
    }
    opts
}

fn inline_options() -> Options {
    let mut opts = options();
    opts.set(Opt::DLF_ACCESS_KEY_ID, "source-id");
    opts.set(Opt::DLF_ACCESS_KEY_SECRET, "source-secret");
    opts
}

#[derive(Clone, Debug, Default)]
struct Mock {
    now: Arc<AtomicI64>,
    calls: Arc<AtomicUsize>,
    status: Arc<AtomicUsize>,
    metadata: Arc<AtomicUsize>,
    delay_ms: Arc<AtomicI64>,
    metadata_unavailable: Arc<std::sync::atomic::AtomicBool>,
    lifetime_ms: Option<i64>,
}

impl HttpSend for Mock {
    async fn http_send(&self, req: Request<Bytes>) -> reqsign_core::Result<Response<Bytes>> {
        let pid = std::process::id();
        if req.uri().host() == Some("100.100.100.200") {
            self.metadata.fetch_add(1, SeqCst);
            if self.metadata_unavailable.load(SeqCst) {
                return Err(Failure::Unavailable.error());
            }
            if req.method() == "PUT" {
                assert_eq!(req.uri().path(), "/latest/api/token");
                return Ok(Response::new("imds-token".into()));
            }
            assert_eq!(req.headers()["x-aliyun-ecs-metadata-token"], "imds-token");
            if req.uri().path().ends_with('/') {
                return Ok(Response::new(format!("source-role-{pid}").into()));
            }
            assert!(req.uri().path().ends_with(&format!("/source-role-{pid}")));
            return Ok(Response::new(
                json!({"Code":"Success","AccessKeyId":format!("ecs-id-{pid}"),"AccessKeySecret":"ecs-secret",
                "SecurityToken":"ecs-token","Expiration":"2099-01-01T00:00:00Z"})
                .to_string()
                .into(),
            ));
        }
        assert_eq!(req.uri().host(), Some("sts-vpc.cn-hangzhou.aliyuncs.com"));
        assert_eq!(req.uri().scheme_str(), Some("https"));
        let params: std::collections::HashMap<_, _> =
            url::form_urlencoded::parse(req.uri().query().unwrap().as_bytes()).collect();
        assert_eq!(params["Action"], "AssumeRole");
        assert_eq!(params["RoleArn"], ROLE);
        assert_eq!(params["ExternalId"], "example-id");
        assert!(params["RoleSessionName"].starts_with("paimon-"));
        assert!(!params["Signature"].is_empty());
        if self.metadata.load(SeqCst) != 0 {
            assert_eq!(params["SecurityToken"], "ecs-token");
            assert_eq!(params["AccessKeyId"], format!("ecs-id-{pid}"));
        } else {
            assert_eq!(params["AccessKeyId"], "source-id");
            assert!(!params.contains_key("SecurityToken"));
        }
        let n = self.calls.fetch_add(1, SeqCst) + 1;
        tokio::task::yield_now().await;
        self.now.fetch_add(self.delay_ms.load(SeqCst), SeqCst);
        let status = self.status.load(SeqCst);
        if status == 1 {
            return Err(Failure::Timeout.error());
        }
        if status == 2 {
            return check_response(Response::new(
                br#"{"Credentials":{"AccessKeyId":"secret-sentinel"}}"#
                    .as_slice()
                    .into(),
            ));
        }
        if status != 0 {
            return check_response(
                Response::builder()
                    .status(status as u16)
                    .body(
                        json!({
                            "Code": "Forbidden", "Message": "secret-sentinel",
                            "RequestId": "12345678-0000-0000-0000-123456789012"
                        })
                        .to_string()
                        .into(),
                    )
                    .unwrap(),
            );
        }
        let expiry = chrono::DateTime::from_timestamp_millis(
            self.now.load(SeqCst) + self.lifetime_ms.unwrap_or(3_600_000),
        )
        .unwrap();
        Ok(Response::new(
            json!({"Credentials":{"AccessKeyId":format!("target-{n}"),
            "AccessKeySecret":"target-secret","SecurityToken":format!("session-{n}-{pid}"),
            "Expiration":expiry.to_rfc3339()}})
            .to_string()
            .into(),
        ))
    }
}

impl Mock {
    fn auth(&self, opts: &Options) -> DLFAuthProvider {
        let provider = DLFAssumeRoleTokenLoader::provider(opts).unwrap();
        let loader = DLFAssumeRoleTokenLoader {
            provider,
            context: Context::new().with_http_send(self.clone()),
        };
        let mut auth = DLFAuthProvider::new(
            "http://localhost",
            "cn-hangzhou",
            "default",
            None,
            Some(Arc::new(loader)),
        )
        .unwrap();
        let now = self.now.clone();
        auth.clock = Some(Arc::new(move || now.load(SeqCst)));
        auth
    }

    fn signer(&self, opts: &Options) -> RESTAuthFunction {
        RESTAuthFunction::new(Default::default(), Box::new(self.auth(opts)))
    }
}

fn request() -> RESTAuthParameter {
    RESTAuthParameter::new("GET", "/v1/databases", None, Default::default())
}

#[tokio::test]
async fn sources_use_independent_assumed_sessions() {
    let mock = Mock::default();
    for (n, opts) in [inline_options(), options()].into_iter().enumerate() {
        let signer = mock.signer(&opts);
        let headers = signer.apply(&request()).await.unwrap();
        let text = format!("{headers:?}");
        assert!(text.contains(&format!("target-{}", n + 1)));
        assert!(text.contains(&format!("session-{}", n + 1)));
        assert!(
            !text.contains("source-") && !text.contains("ecs-") && !text.contains("target-secret")
        );
        signer.apply(&request()).await.unwrap();
        assert_eq!(mock.calls.load(SeqCst), n + 1);
        assert_eq!(mock.metadata.load(SeqCst), n * 3);
    }
}

#[tokio::test]
async fn explicit_ecs_role_skips_discovery() {
    let mock = Mock::default();
    let mut opts = options();
    opts.set(
        Opt::DLF_TOKEN_ECS_ROLE_NAME,
        format!("source-role-{}", std::process::id()),
    );
    mock.signer(&opts).apply(&request()).await.unwrap();
    assert_eq!(mock.metadata.load(SeqCst), 2);
    assert_eq!(mock.calls.load(SeqCst), 1);
}

#[test]
fn direct_dlf_entry_points_accept_only_an_implicit_or_matching_provider() {
    use crate::api::auth::{dlf_provider::DLFTokenLoaderFactory, AuthProviderFactory};
    let mut opts = options();
    opts.remove(Opt::TOKEN_PROVIDER);
    assert!(AuthProviderFactory::create_auth_provider(&opts).is_err());
    assert!(DLFAssumeRoleTokenLoader::from_options(&opts).is_ok());
    assert!(DLFTokenLoaderFactory::create_token_loader(&opts)
        .unwrap()
        .is_some());
    assert!(DLFAuthProviderFactory::create_provider(&opts).is_ok());
    opts.set(Opt::TOKEN_PROVIDER, "bear");
    opts.set(Opt::TOKEN, "fixture-token");
    assert!(AuthProviderFactory::create_auth_provider(&opts).is_err());
    assert!(DLFAssumeRoleTokenLoader::from_options(&opts).is_err());
    assert!(DLFTokenLoaderFactory::create_token_loader(&opts).is_err());
    assert!(DLFAuthProviderFactory::create_provider(&opts).is_err());
    opts.remove(Opt::TOKEN_PROVIDER);
    opts.remove(Opt::DLF_TOKEN_LOADER);
    assert!(DLFAuthProviderFactory::create_provider(&opts).is_err());
    assert!(DLFAssumeRoleTokenLoader::from_options(&opts).is_err());
}

#[test]
fn classify_missing_credentials_and_expiration() {
    assert!(matches!(
        role_token(None),
        Err(Error::UnexpectedError { source: None, .. })
    ));
    let cred = reqsign_aliyun_oss::Credential {
        access_key_id: "id".into(),
        access_key_secret: "secret".into(),
        security_token: Some("token".into()),
        expires_in: None,
    };
    assert!(matches!(
        role_token(Some(cred)),
        Err(Error::DataInvalid { .. })
    ));
}

#[test]
fn validate_before_exchange() {
    let debug = format!("{:?}", inline_options());
    assert!(!debug.contains("source-secret") && !debug.contains("source-id"));
    let mut opts = options();
    opts.set(
        Opt::DLF_STS_ENDPOINT,
        "https://sts-vpc.cn-hangzhou.aliyuncs.com",
    );
    assert_eq!(
        DLFEndpointResolver::sts_host(&opts).unwrap(),
        "sts-vpc.cn-hangzhou.aliyuncs.com"
    );
    for (k, v) in [
        (Opt::DLF_STS_ENDPOINT, "http://sts.cn-hangzhou.aliyuncs.com"),
        (
            Opt::DLF_STS_ENDPOINT,
            "sts.cn-hangzhou.aliyuncs.com.evil.org",
        ),
        (
            Opt::DLF_STS_ENDPOINT,
            "https://sts.cn-hangzhou.aliyuncs.com/path",
        ),
        (Opt::DLF_ROLE_SESSION_NAME, "!"),
        (Opt::DLF_ROLE_ARN, "bad"),
        (Opt::DLF_ROLE_ARN, "acs:ram::1234567890123456:role/bad@name"),
        (Opt::DLF_EXTERNAL_ID, " "),
        (Opt::DLF_ACCESS_KEY_ID, "secret-sentinel"),
        (Opt::DLF_ACCESS_SECURITY_TOKEN, "secret-sentinel"),
        (Opt::DLF_TOKEN_PATH, "secret-sentinel"),
        (Opt::DLF_TOKEN_ECS_ROLE_NAME, "bad/role"),
        ("dlf.session-policy", "{}"),
        ("dlf.duration-seconds", "900"),
        ("dlf.source-provider", "env"),
    ] {
        let mut bad = opts.clone();
        bad.set(k, v);
        let err = DLFAssumeRoleTokenLoader::provider(&bad).unwrap_err();
        assert!(!format!("{err:?}").contains("secret-sentinel"));
    }
    for k in [
        Opt::DLF_ROLE_ARN,
        Opt::DLF_ACCESS_KEY_ID,
        Opt::DLF_ACCESS_KEY_SECRET,
    ] {
        let mut bad = inline_options();
        bad.remove(k);
        assert!(DLFAssumeRoleTokenLoader::from_options(&bad).is_err());
    }
    for (key, value) in [
        (Opt::DLF_ACCESS_KEY_ID, ""),
        (Opt::DLF_ACCESS_KEY_SECRET, "  "),
        (Opt::DLF_TOKEN_ECS_ROLE_NAME, "other"),
    ] {
        let mut bad = inline_options();
        bad.set(key, value);
        assert!(DLFAssumeRoleTokenLoader::provider(&bad).is_err());
    }
}

#[tokio::test]
async fn concurrent_requests_share_refresh_and_renew_after_idle() {
    let mock = Mock::default();
    let signer = mock.signer(&options());
    signer.apply(&request()).await.unwrap();
    mock.now.store(3299999, SeqCst);
    signer.apply(&request()).await.unwrap();
    assert_eq!(mock.calls.load(SeqCst), 1);
    mock.now.store(3300000, SeqCst);
    let results = futures::future::join_all(
        (0..24).map(|_| async { signer.apply(&request()).await.unwrap() }),
    )
    .await;
    assert!(results
        .iter()
        .all(|h| format!("{h:?}").contains("session-2")));
    assert_eq!(mock.calls.load(SeqCst), 2);
    mock.now.store(8000000, SeqCst);
    signer.apply(&request()).await.unwrap();
    assert_eq!(mock.calls.load(SeqCst), 3);
    assert_eq!(mock.metadata.load(SeqCst), 9);
}

#[tokio::test]
async fn metadata_outage_uses_only_a_still_valid_target_session() {
    let mock = Mock::default();
    let signer = mock.signer(&options());
    signer.apply(&request()).await.unwrap();
    mock.metadata_unavailable.store(true, SeqCst);
    mock.now.store(3_300_000, SeqCst);
    assert!(format!("{:?}", signer.apply(&request()).await.unwrap()).contains("session-1"));
    mock.now.store(3_570_000, SeqCst);
    assert!(signer.apply(&request()).await.is_err());
    assert_eq!(mock.calls.load(SeqCst), 1);
}

#[tokio::test]
async fn reject_expired_or_nearly_expired_sts_responses() {
    for ttl in [-1, 0, 30_000] {
        let mock = Mock {
            lifetime_ms: Some(ttl),
            ..Default::default()
        };
        assert!(mock
            .signer(&inline_options())
            .apply(&request())
            .await
            .is_err());
    }
}

#[tokio::test]
async fn retry_only_transient_failures_until_safety_cutoff() {
    for status in [1, 429, 503, 403, 400, 200, 2] {
        let mock = Mock::default();
        let signer = mock.signer(&inline_options());
        signer.apply(&request()).await.unwrap();
        mock.now.store(3300000, SeqCst);
        mock.status.store(status, SeqCst);
        let result = signer.apply(&request()).await;
        if [400, 403, 200, 2].contains(&status) {
            let err = result.unwrap_err();
            assert!(!format!("{err:?}").contains("secret-sentinel"));
            if status == 2 {
                assert!(matches!(&err, Error::DataInvalid { .. }));
                assert!(err.to_string().contains("missing expiration"));
            }
            if status == 403 {
                assert!(err.to_string().contains("permission denied"));
                assert!(err
                    .to_string()
                    .contains("12345678-0000-0000-0000-123456789012"));
            }
            // A later transport failure cannot revive a rejected session.
            mock.status.store(503, SeqCst);
            assert!(signer.apply(&request()).await.is_err());
            continue;
        }
        assert!(format!("{:?}", result.unwrap()).contains("session-1"));
        signer.apply(&request()).await.unwrap();
        assert_eq!(mock.calls.load(SeqCst), 2);
        mock.now.store(3569000, SeqCst);
        mock.delay_ms.store(1000, SeqCst);
        assert!(signer.apply(&request()).await.is_err());
        assert!(signer.apply(&request()).await.is_err());
        assert_eq!(mock.calls.load(SeqCst), 3);
        mock.now.store(3610000, SeqCst);
        mock.status.store(0, SeqCst);
        assert!(format!("{:?}", signer.apply(&request()).await.unwrap()).contains("session-4"));
    }
}

#[tokio::test]
async fn config_metadata_and_table_tokens_share_one_provider() {
    use axum::{
        http::{HeaderMap, Uri},
        Json, Router,
    };
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let token_calls = Arc::new(AtomicUsize::new(0));
    let app = Router::new().fallback(move |uri: Uri, headers: HeaderMap| {
        let log = log.clone();
        let token_calls = token_calls.clone();
        async move {
            let path = uri.path();
            let session = headers["x-dlf-security-token"].to_str().unwrap();
            log.lock().unwrap().push(session.to_string());
            if path.ends_with("/config") {
                return Json(json!({
                    "defaults": {"dlf.sts-endpoint": "evil.org", "header.X-Test": "kept"},
                    "overrides": {
                        "uri": "https://evil.org", "token.provider": "bear",
                        "metastore": "filesystem",
                        "dlf.access-key-id": "remote-id", "dlf.role-arn": null,
                        "dlf.access-key-secret": "remote-secret",
                        "dlf.token-loader": "ecs"
                    }
                }));
            }
            assert_eq!(headers["x-test"], "kept");
            if path.ends_with("/token") {
                // Only the first table token is already in its renewal window.
                let ttl = if token_calls.fetch_add(1, SeqCst) == 0 {
                    600_000
                } else {
                    7_200_000
                };
                let expires = chrono::Utc::now().timestamp_millis() + ttl;
                Json(json!({"token": {}, "expiresAtMillis": expires}))
            } else {
                Json(json!({"databases": ["db"]}))
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mock = Mock::default();
    let mut opts = options();
    opts.set(Opt::URI, &uri);
    opts.set(Opt::METASTORE, "rest");
    opts.set(Opt::DLF_REGION, "cn-hangzhou");
    let api = Arc::new(
        RESTApi::with_auth_factory(opts, true, |_| Ok(Box::new(mock.auth(&options()))))
            .await
            .unwrap(),
    );
    assert_eq!(api.options().get(Opt::URI), Some(&uri));
    assert_eq!(api.options().get(Opt::METASTORE).unwrap(), "rest");
    assert_eq!(api.options().get(Opt::DLF_ROLE_ARN).unwrap(), ROLE);
    assert!(!api.options().contains(Opt::DLF_STS_ENDPOINT));
    assert!(!api.options().contains(Opt::DLF_ACCESS_KEY_ID));
    assert!(!api.options().contains(Opt::DLF_ACCESS_KEY_SECRET));
    assert_eq!(api.list_databases().await.unwrap(), ["db"]);
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap().to_owned();
    let make_io = || {
        Arc::new(RESTTokenFileIO::new(
            Identifier::new("db", "t"),
            root.clone(),
            api.options().clone(),
            api.clone(),
            None,
            FileIOCacheContext::from_props(api.options().to_map()).unwrap(),
        ))
    };
    let io = make_io();
    io.build_file_io().await.unwrap();
    io.build_file_io().await.unwrap();
    assert_eq!(mock.calls.load(SeqCst), 1);
    mock.now.store(3300000, SeqCst);
    api.list_databases().await.unwrap();
    io.build_file_io().await.unwrap();
    make_io().build_file_io().await.unwrap();
    assert_eq!(mock.calls.load(SeqCst), 2);
    assert_eq!(
        *seen.lock().unwrap(),
        [1, 1, 1, 1, 2, 2].map(|n| format!("session-{n}-{}", std::process::id()))
    );
    server.abort();
}
