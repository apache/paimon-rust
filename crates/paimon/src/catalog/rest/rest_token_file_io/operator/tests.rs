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

//! Run with cargo test -p paimon --lib dlf_multipart -- --ignored --nocapture
//! Use a disposable managed table. Set DLF_URI, DLF_REGION, DLF_CATALOG,
//! DLF_DATABASE, DLF_TABLE, DLF_ACCESS_KEY_ID and DLF_ACCESS_KEY_SECRET.
//! For dlf_select_only, also set DLF_READER_ACCESS_KEY_ID and
//! DLF_READER_ACCESS_KEY_SECRET for a principal with only SELECT on that table.
use super::{RESTToken, RESTTokenFileIO, Scope, TOKEN_EXPIRATION_SAFE_TIME_MILLIS};
use crate::{
    catalog::{Catalog, Identifier, LoadedTable, RESTCatalog},
    common::Options,
    table::ObjectTable,
};
use bytes::Bytes;
use http::{Request, Response};
use opendal::{Buffer, HttpBody, HttpTransport, HttpTransporter, Operator};
use opendal_http_transport_reqwest::ReqwestTransport;
use std::{
    env, fmt,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const PART: usize = 8 * 1024 * 1024;

#[derive(Default)]
struct Evidence {
    initial: Option<(String, String)>,
    current: Option<(String, String)>,
    upload: Option<String>,
    deadline: Option<Instant>,
    events: Vec<(String, usize, u16)>,
}
type Trace = Arc<Mutex<Evidence>>;

// Inspect only the signed request actually sent by OpenDAL. Never log keys,
// token values, paths, signatures, or upload IDs.
#[derive(Clone)]
struct Observe(Trace, ReqwestTransport);
impl fmt::Debug for Observe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Observe")
    }
}

impl HttpTransport for Observe {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let query = req.uri().query().unwrap_or_default();
        let field = |name: &str| {
            query
                .split('&')
                .filter_map(|kv| kv.split_once('='))
                .find(|p| p.0 == name)
                .map(|p| p.1)
        };
        let step = if let Some(n) = field("partNumber") {
            format!("part-{n}")
        } else if req.method() == http::Method::DELETE {
            "abort".into()
        } else if field("uploadId").is_some() {
            "complete".into()
        } else {
            "init".into()
        };
        let (generation, wait_until) = {
            let mut t = self.0.lock().unwrap();
            let invalid = || {
                opendal::Error::new(
                    opendal::ErrorKind::Unexpected,
                    "unexpected multipart request identity",
                )
            };
            let ak = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("OSS "))
                .and_then(|v| v.split_once(':'))
                .map(|(k, _)| k)
                .filter(|k| !k.is_empty())
                .ok_or_else(invalid)?;
            let sts = req
                .headers()
                .get("x-oss-security-token")
                .and_then(|v| v.to_str().ok())
                .filter(|v| !v.is_empty())
                .ok_or_else(invalid)?;
            let pair = (ak.to_owned(), sts.to_owned());
            let first = t.initial.get_or_insert_with(|| pair.clone());
            let generation = if first == &pair {
                1
            } else if first.0 != ak && first.1 != sts {
                2
            } else {
                return Err(invalid());
            };
            if generation == 2 && t.current.as_ref().is_some_and(|old| old != &pair) {
                return Err(invalid());
            }
            if generation == 2 {
                t.current = Some(pair);
            }
            if let Some(id) = field("uploadId") {
                if id.is_empty() || id != t.upload.get_or_insert_with(|| id.to_owned()) {
                    return Err(invalid());
                }
            } else if step != "init" {
                return Err(invalid());
            }
            (generation, t.deadline)
        };
        let len = req.body().len();
        let resp = self.1.fetch(req).await?;
        let status = resp.status().as_u16();
        println!("OSS step={step} generation={generation} status={status} body_bytes={len}");
        self.0
            .lock()
            .unwrap()
            .events
            .push((step.clone(), generation, status));
        if step == "part-1" && status == 200 {
            if let Some(end) = wait_until {
                // Wait after the first successful request, even if the writer buffers parts.
                tokio::time::sleep_until(end.into()).await;
            }
        }
        Ok(resp)
    }
}

fn data() -> Bytes {
    (0..(2 * PART + 1_048_893))
        .map(|i| ((i * 31 + i / 251) % 253) as u8)
        .collect::<Vec<u8>>()
        .into()
}

#[tokio::test]
#[ignore = "requires a writable managed DLF Object Table"]
async fn dlf_multipart_control() -> Result<()> {
    run(true).await
}

#[tokio::test]
#[ignore = "requires a writable managed DLF Object Table and distinct STS grants"]
async fn dlf_multipart_rotation() -> Result<()> {
    run(false).await
}

async fn load_table(prefix: &str) -> Result<ObjectTable> {
    let uri = env::var("DLF_URI")?;
    if !uri.starts_with("https://") {
        return Err("DLF_URI must use HTTPS".into());
    }
    let id = Identifier::new(env::var("DLF_DATABASE")?, env::var("DLF_TABLE")?);
    let mut opts = Options::new();
    for (k, v) in [
        ("uri", uri.as_str()),
        ("token.provider", "dlf"),
        ("dlf.signing-algorithm", "openapi-v4"),
        ("data-token.enabled", "true"),
        ("fs.oss.impl", "legacy"),
    ] {
        opts.set(k, v);
    }
    opts.set("dlf.region", env::var("DLF_REGION")?);
    opts.set("warehouse", env::var("DLF_CATALOG")?);
    opts.set(
        "dlf.access-key-id",
        env::var(format!("{prefix}_ACCESS_KEY_ID"))?,
    );
    opts.set(
        "dlf.access-key-secret",
        env::var(format!("{prefix}_ACCESS_KEY_SECRET"))?,
    );
    let catalog = RESTCatalog::new(opts, true)
        .await
        .map_err(|_| "cannot open REST catalog")?;
    let LoadedTable::Object(table) = catalog
        .load_table(&id)
        .await
        .map_err(|_| "cannot load object table")?
    else {
        return Err("expected an Object Table".into());
    };
    Ok(table)
}

#[tokio::test]
#[ignore = "requires a disposable managed DLF Object Table and a SELECT-only DLF_READER identity"]
async fn dlf_select_only() -> Result<()> {
    let owner = load_table("DLF").await?.operator().await?;
    let table = load_table("DLF_READER").await?;
    let io = table
        .file_io()
        .provider_as::<RESTTokenFileIO>()
        .ok_or("missing token provider")?;
    let state = io.state.read().await;
    let token = &state.as_ref().ok_or("missing token")?.token;
    assert_eq!(
        token
            .token
            .get("fs.oss.token.access.type")
            .map(String::as_str),
        Some("READ_ONLY")
    );
    drop(state);
    let reader = table.operator().await?;
    let key = format!("sts-select/{}", uuid::Uuid::new_v4());
    let other = format!("{key}-denied");
    owner.write(&key, "test").await?;
    let read = reader.read(&key).await;
    let write = reader.write(&other, "test").await;
    let exists = owner.exists(&other).await;
    owner.delete(&key).await?;
    if exists? {
        owner.delete(&other).await?;
        return Err("unexpected object created".into());
    }
    assert_eq!(read?.to_bytes().as_ref(), b"test");
    assert_eq!(
        write.err().ok_or("write succeeded")?.kind(),
        opendal::ErrorKind::PermissionDenied
    );
    Ok(())
}

async fn run(control: bool) -> Result<()> {
    let table = load_table("DLF").await?;
    let key = format!("sts-rotation/{}.bin", uuid::Uuid::new_v4());
    let path = format!("{}/{}", table.location().trim_end_matches('/'), key);
    if !control {
        // Cross the FileIO refresh boundary ten seconds into the test.
        let io = table
            .file_io()
            .provider_as::<RESTTokenFileIO>()
            .ok_or("missing token provider")?;
        let mut state = io.state.write().await;
        let token = &mut state.as_mut().ok_or("missing token")?.token;
        let deadline =
            chrono::Utc::now().timestamp_millis() + TOKEN_EXPIRATION_SAFE_TIME_MILLIS + 10_000;
        if token.expire_at_millis <= deadline {
            return Err("short initial grant".into());
        }
        token.expire_at_millis = deadline;
    }
    let trace = Arc::new(Mutex::new(Evidence {
        deadline: Some(Instant::now() + Duration::from_secs(11)),
        ..Default::default()
    }));
    let transport = HttpTransporter::new(Observe(trace.clone(), ReqwestTransport::default()));
    let op = table
        .operator()
        .await
        .map_err(|_| "failed to build scoped operator")?;
    if control {
        check_conditional_write(&op).await?;
    }
    let context = op.context().clone().with_http_transport(transport);
    let op = op.with_context(context);
    let result = upload(&table, op, &key, control, trace).await;
    if result.is_ok()
        || table
            .file_io()
            .exists(&path)
            .await
            .map_err(|_| "test object cleanup check failed")?
    {
        table
            .file_io()
            .delete_file(&path)
            .await
            .map_err(|_| "test object cleanup failed")?;
    }
    result
}

async fn check_conditional_write(op: &Operator) -> Result<()> {
    let key = format!("sts-rotation/{}.marker", uuid::Uuid::new_v4());
    let first = op.write_with(&key, "first").if_not_exists(true).await?;
    let second = op.write_with(&key, "second").if_not_exists(true).await;
    let stat = op.stat(&key).await;
    let read = op.read(&key).await;
    op.delete(&key).await?;
    assert!(matches!(
        second.err().map(|e| e.kind()),
        Some(opendal::ErrorKind::ConditionNotMatch | opendal::ErrorKind::AlreadyExists)
    ));
    assert!(first.etag().is_some());
    assert_eq!(first.etag(), stat?.etag());
    assert_eq!(read?.to_bytes().as_ref(), b"first");
    Ok(())
}

async fn upload(
    table: &ObjectTable,
    op: Operator,
    key: &str,
    control: bool,
    trace: Trace,
) -> Result<()> {
    let bytes = data();
    let mut w = op
        .writer_with(key)
        .if_not_exists(true)
        .chunk(PART)
        .concurrent(1)
        .await
        .map_err(|_| "failed to open writer")?;
    let result: opendal::Result<()> = async {
        for part in bytes.chunks(PART) {
            w.write(Bytes::copy_from_slice(part)).await?;
        }
        let receipt = w.close().await?;
        assert!(receipt.etag().is_some());
        Ok(())
    }
    .await;
    if let Err(error) = result {
        println!("writer failed; abort success={}", w.abort().await.is_ok());
        return Err(format!("multipart write failed ({:?})", error.kind()).into());
    }
    let path = format!("{}/{}", table.location().trim_end_matches('/'), key);
    let read = table
        .file_io()
        .new_input(&path)
        .map_err(|_| "cannot open test object")?
        .read()
        .await
        .map_err(|_| "cannot read test object")?;
    if read != bytes {
        return Err("readback mismatch".into());
    }
    println!("Native OSS readback matched {} bytes", read.len());
    let t = trace.lock().unwrap();
    if t.upload.is_none() {
        return Err("missing upload ID".into());
    }
    let expected = if control { 1 } else { 2 };
    if t.events
        != [
            ("init".into(), 1, 200),
            ("part-1".into(), 1, 200),
            ("part-2".into(), expected, 200),
            ("part-3".into(), expected, 200),
            ("complete".into(), expected, 200),
        ]
    {
        return Err("unexpected request sequence or credential generation".into());
    }
    println!("one writer, same upload ID, distinct signing identities={expected}");
    Ok(())
}

fn grant() -> RESTToken {
    RESTToken::new(
        [
            ("fs.oss.region", "cn-hangzhou"),
            ("fs.oss.endpoint", "oss-cn-hangzhou.aliyuncs.com"),
            ("fs.oss.token.access.type", "ALL"),
            ("fs.oss.accessKeyId", "test"),
            ("fs.oss.accessKeySecret", "test"),
            ("fs.oss.securityToken", "test"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect(),
        chrono::Utc::now().timestamp_millis() + 2 * TOKEN_EXPIRATION_SAFE_TIME_MILLIS,
    )
}

#[test]
fn signer_cache_observes_file_io_refresh_window() {
    use reqsign_core::{time::Timestamp, SigningCredential};
    let mut token = grant();
    let scope = Scope::new(&token).unwrap();
    token.expire_at_millis = chrono::Utc::now().timestamp_millis() + 3_610_000;
    let long = super::for_signer_cache(scope.credential(&token).unwrap());
    assert!(long.is_valid());
    assert_eq!(
        long.expires_in.unwrap(),
        Timestamp::from_millisecond(token.expire_at_millis - 3_480_000).unwrap()
    );

    for remaining_ms in [3_590_000, 1_800_000, 900_000, 60_000] {
        token.expire_at_millis = chrono::Utc::now().timestamp_millis() + remaining_ms;
        let fresh = super::for_signer_cache(scope.credential(&token).unwrap());
        assert!(!fresh.is_valid());
        assert!(fresh.is_valid_at(Timestamp::now()));
        assert!(
            fresh.expires_in.unwrap()
                <= Timestamp::from_millisecond(token.expire_at_millis).unwrap()
        );
    }
}

#[test]
fn reject_invalid_grants() {
    let scope = Scope::new(&grant()).unwrap();
    assert!(scope.credential(&grant()).is_ok());
    for (key, value) in [
        ("fs.oss.endpoint", "oss-cn-hangzhou-internal.aliyuncs.com"),
        ("fs.oss.endpoint", "http://oss-cn-hangzhou.aliyuncs.com"),
        (
            "fs.oss.endpoint",
            "https://oss-cn-hangzhou.aliyuncs.com/path/",
        ),
        ("fs.oss.region", "cn-beijing"),
        ("fs.oss.securityToken", ""),
    ] {
        let mut token = grant();
        token.token.insert(key.into(), value.into());
        assert!(scope.credential(&token).is_err());
    }
    let mut expired = grant();
    expired.expire_at_millis = 0;
    assert!(scope.credential(&expired).is_err());
}

async fn mock_table(
    token_route: axum::routing::MethodRouter,
) -> (Arc<RESTTokenFileIO>, tokio::task::JoinHandle<()>) {
    use axum::{routing::get, Json, Router};
    let app = Router::new()
        .route("/v1/databases/db/tables/objects/token", token_route)
        .route("/v1/databases/db/tables/objects", get(|| async {
            Json(serde_json::json!({"id":"original","path":"oss://bucket/table","isExternal":false}))
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut options = Options::new();
    options.set("uri", format!("http://{}", listener.local_addr().unwrap()));
    options.set("token.provider", "bear");
    options.set("token", "test");
    options.set("dlf.oss-endpoint", "https://oss-cn-hangzhou.aliyuncs.com/");
    options.set("fs.oss.impl", "legacy");
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let io = RESTTokenFileIO::new(
        Identifier::new("db", "objects"),
        "oss://bucket/table".into(),
        options.clone(),
        Arc::new(crate::RESTApi::new(options.clone(), false).await.unwrap()),
        None,
        crate::io::FileIOCacheContext::from_props(options.to_map()).unwrap(),
    )
    .with_initial_token(grant());
    (Arc::new(io), server)
}

#[tokio::test]
async fn rejects_ambiguous_table_roots_before_building_operator() {
    let (mut io, server) = mock_table(axum::routing::get(|| async { "unused" })).await;
    for root in ["db/./table", "db/table/.", "db//table", "db/../table"] {
        Arc::get_mut(&mut io).unwrap().path = format!("oss://bucket/{root}");
        let err = io
            .object_operator(&io.identifier, &io.path, "original")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("dot segment")
                || err.to_string().contains("normalization")
                || err.to_string().contains("Invalid Object Table root")
        );
    }
    server.abort();
}

#[tokio::test]
async fn rejects_mismatched_token_paths_on_creation_and_refresh() {
    use axum::{routing::get, Json};
    let (io, server) = mock_table(get(|| async {
        let mut fresh = grant();
        fresh
            .token
            .insert("fs.oss.table.path".into(), "oss://bucket/other".into());
        Json(crate::api::GetTableTokenResponse {
            token: fresh.token,
            expires_at_millis: Some(fresh.expire_at_millis),
        })
    }))
    .await;
    io.build_file_io().await.unwrap();
    let mut initial = grant();
    initial
        .token
        .insert("fs.oss.table.path".into(), io.path.clone());
    let mut provider = super::TableCredentials {
        io: io.clone(),
        uuid: "original".into(),
        scope: Scope::new(&initial).unwrap(),
        cached: tokio::sync::Mutex::new(initial),
    };
    provider.credential_for(Duration::ZERO).await.unwrap();
    provider.cached.get_mut().expire_at_millis = 0;
    let err = provider.credential_for(Duration::ZERO).await.unwrap_err();
    assert!(err.to_string().contains("DLF token path"));
    assert_eq!(provider.cached.get_mut().expire_at_millis, 0);

    io.state.write().await.as_mut().unwrap().token.token.insert(
        "fs.oss.table.path".into(),
        "oss://bucket/table-other".into(),
    );
    let err = io
        .object_operator(&io.identifier, &io.path, "original")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("DLF token path"));
    server.abort();
}

#[tokio::test]
async fn first_presign_uses_real_expiry_and_refreshes_for_longer_urls() {
    use axum::{routing::get, Json};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let (io, server) = mock_table(get(move || {
        count.fetch_add(1, Ordering::SeqCst);
        async {
            let mut fresh = grant();
            fresh
                .token
                .insert("fs.oss.accessKeyId".into(), "renewed".into());
            Json(crate::api::GetTableTokenResponse {
                token: fresh.token,
                expires_at_millis: Some(fresh.expire_at_millis),
            })
        }
    }))
    .await;
    io.build_file_io().await.unwrap();
    io.state
        .write()
        .await
        .as_mut()
        .unwrap()
        .token
        .expire_at_millis = chrono::Utc::now().timestamp_millis() + 61 * 60_000;
    let op = io
        .object_operator(&io.identifier, &io.path, "original")
        .await
        .unwrap();
    let url = op
        .presign_read("key", Duration::from_secs(600))
        .await
        .unwrap();
    assert_eq!(url.uri().path(), "/table/key");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let url = op
        .presign_read("key", Duration::from_secs(70 * 60))
        .await
        .unwrap();
    assert!(url
        .uri()
        .query()
        .unwrap()
        .contains("OSSAccessKeyId=renewed"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(op
        .presign_read("key", Duration::from_secs(3 * 3600))
        .await
        .is_err());
    server.abort();
}

#[tokio::test]
async fn refresh_checks_table_identity_and_replaces_expiring_credentials() {
    use super::TableCredentials;
    use axum::{routing::get, Json};
    use reqsign_core::{Context, ProvideCredential};
    use std::error::Error as _;

    let (io, server) = mock_table(get(|| async {
        let mut token = grant();
        token
            .token
            .insert("fs.oss.token.access.type".into(), "READ_ONLY".into());
        token.token.insert(
            "fs.oss.endpoint".into(),
            "oss-cn-hangzhou-internal.aliyuncs.com".into(),
        );
        Json(crate::api::GetTableTokenResponse {
            token: token.token,
            expires_at_millis: Some(token.expire_at_millis),
        })
    }))
    .await;
    let id = io.identifier.clone();
    let location = io.path.as_str();
    let scope = Scope::new(&grant()).unwrap();
    let mut initial = grant();
    initial
        .token
        .insert("fs.oss.token.access.type".into(), "READ_ONLY".into());
    assert!(scope.credential(&initial).is_ok());
    initial.expire_at_millis = chrono::Utc::now().timestamp_millis() + 1_800_000;
    initial
        .token
        .insert("fs.oss.accessKeyId".into(), "old".into());
    let mut provider = TableCredentials {
        io: io.clone(),
        uuid: "original".into(),
        cached: tokio::sync::Mutex::new(initial),
        scope,
    };
    let ctx = Context::new();
    let fresh = provider.provide_credential(&ctx).await.unwrap().unwrap();
    assert_eq!(fresh.access_key_id, "test");
    assert!(reqsign_core::SigningCredential::is_valid(&fresh));
    provider.cached.get_mut().expire_at_millis = 0;
    provider.uuid = "recreated".into();
    let err = provider.provide_credential(&ctx).await.unwrap_err();
    assert!(err
        .source()
        .unwrap()
        .to_string()
        .contains("identity changed"));
    // An old table handle can see a fresh grant for a new table at the same path.
    // Ensure even a long-lived cached credential cannot bypass the UUID check.
    io.build_file_io().await.unwrap();
    io.object_operator(&id, location, "original").await.unwrap();
    let err = io
        .object_operator(&id, location, "old-uuid")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("identity changed"));
    server.abort();
}

#[tokio::test]
async fn operator_exposes_refresh_cause_without_rest_response_body() {
    use crate::{api::RestError, Error};
    use axum::routing::get;
    use std::error::Error as _;

    for status in [http::StatusCode::UNAUTHORIZED, http::StatusCode::FORBIDDEN] {
        let (io, server) = mock_table(get(
            move || async move { (status, "sensitive-response-body") },
        ))
        .await;
        io.build_file_io().await.unwrap();
        io.state
            .write()
            .await
            .as_mut()
            .unwrap()
            .token
            .expire_at_millis = 0;
        let op = io
            .object_operator(&io.identifier, &io.path, "original")
            .await
            .unwrap();
        let error = op.stat("checkpoint.bin").await.unwrap_err();
        server.abort();
        assert_eq!(error.kind(), opendal::ErrorKind::PermissionDenied);
        assert!(!format!("{error} {error:?}").contains("sensitive-response-body"));
        let mut current = error.source();
        let mut found = false;
        while let Some(cause) = current {
            assert!(!format!("{cause} {cause:?}").contains("sensitive-response-body"));
            if let Some(Error::RestApi { source }) = cause.downcast_ref::<Error>() {
                found = matches!(
                    (status, source),
                    (
                        http::StatusCode::UNAUTHORIZED,
                        RestError::NotAuthorized { .. }
                    ) | (http::StatusCode::FORBIDDEN, RestError::Forbidden { .. })
                );
            }
            current = cause.source();
        }
        assert!(
            found,
            "missing REST status in OpenDAL source chain: {error:?}"
        );
    }
}

#[test]
fn refresh_error_preserves_endpoint_change() {
    use std::error::Error as _;
    let scope = Scope::new(&grant()).unwrap();
    let mut token = grant();
    token.token.insert(
        "fs.oss.endpoint".into(),
        "oss-cn-hangzhou-internal.aliyuncs.com".into(),
    );
    let error = super::refresh_error(scope.credential(&token).unwrap_err());
    assert!(error
        .source()
        .unwrap()
        .to_string()
        .contains("endpoint changed"));
}

#[tokio::test]
async fn operator_honors_oss_retry_count() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Clone)]
    struct Fail(Arc<AtomicUsize>, bool);

    impl HttpTransport for Fail {
        async fn fetch(&self, _: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(
                opendal::Error::new(opendal::ErrorKind::Unexpected, "injected failure")
                    .with_temporary(self.1),
            )
        }
    }

    for (count, temporary, expected) in [
        (None, true, 11),
        (Some("2"), true, 3),
        (Some("0"), true, 1),
        (Some("2"), false, 1),
    ] {
        let (mut io, server) = mock_table(axum::routing::get(|| async { "unused" })).await;
        let options = &mut Arc::get_mut(&mut io).unwrap().catalog_options;
        options.set("fs.oss.retry.interval.millisecond", "1");
        if let Some(value) = count {
            options.set("fs.oss.retry.count", value);
        }
        io.build_file_io().await.unwrap();
        let op = io
            .object_operator(&io.identifier, &io.path, "original")
            .await
            .unwrap();
        assert_eq!(op.info().scheme(), "oss");
        assert!(op.info().capability().write_with_if_not_exists());
        let attempts = Arc::new(AtomicUsize::new(0));
        let transport = HttpTransporter::new(Fail(attempts.clone(), temporary));
        let context = op.context().clone().with_http_transport(transport);
        let error = op
            .with_context(context)
            .stat("checkpoint.bin")
            .await
            .unwrap_err();
        server.abort();
        assert_eq!(attempts.load(Ordering::SeqCst), expected, "count={count:?}");
        if count == Some("0") {
            assert!(error.is_temporary());
        }
    }
}
