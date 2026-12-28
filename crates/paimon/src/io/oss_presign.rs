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

//! Materialize independent, directly downloadable OSS objects. A signed range request
//! (BlobReader::presign_blob) still requires headers and exposes a different contract.
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use reqsign_aliyun_oss::{
    AssumeRoleWithOidcCredentialProvider, Credential, EcsRamRoleCredentialProvider,
    EnvCredentialProvider, RequestSigner, SigningVersion, StaticCredentialProvider,
};
use reqsign_core::{Context, OsEnv, ProvideCredentialChain, Signer};
use reqsign_file_read_tokio::TokioFileRead;
use reqwest::{Client, Response};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;
use uuid::Uuid;

use super::storage_oss::{
    OSS_ACCESS_KEY_ID, OSS_ACCESS_KEY_SECRET, OSS_ENDPOINT, OSS_SECURITY_TOKEN,
};
use super::FileIO;
use crate::catalog::RESTTokenFileIO;
use crate::spec::BlobDescriptor;
use crate::{Error, Result};

const FINGERPRINT: &str = "x-oss-meta-paimon-blob-descriptor-sha256";
const MARKER: &str = "x-oss-meta-paimon-blob-upload-id";
const BLOB: &str = "application/octet-stream";
const VERSION: &str = "x-oss-version-id";

fn invalid(message: &str) -> Error {
    Error::ConfigInvalid {
        message: message.into(),
    }
}

fn failure(message: &str) -> Error {
    Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

fn header_value(value: &str) -> Result<HeaderValue> {
    HeaderValue::from_str(value).map_err(|_| invalid("Invalid OSS header value"))
}

pub(super) struct SigningOptions {
    #[cfg(test)]
    test_server: Option<String>,
    endpoint: String,
    region: String,
    signer: Signer<Credential>,
    user_agent: HeaderValue,
    encryption: Result<HeaderMap>,
    client: OnceLock<reqwest::Result<Client>>,
}

fn endpoint_host(endpoint: &str) -> &str {
    endpoint
        .strip_prefix("https://")
        .unwrap_or(endpoint)
        .trim_end_matches('/')
}

impl SigningOptions {
    pub(super) fn new(props: &HashMap<String, String>) -> Self {
        let get = |k: &str| props.get(k).cloned().unwrap_or_default();
        let endpoint = get(OSS_ENDPOINT);
        let host = endpoint_host(&endpoint);
        let region = props
            .get("fs.oss.region")
            .map(String::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| host.strip_prefix("oss-")?.strip_suffix(".aliyuncs.com"))
            .unwrap_or_default()
            .trim_end_matches("-internal")
            .to_owned();
        // Match the OpenDAL OSS provider order. Cloning a reqsign Signer keeps
        // its credential cache and refresh coordination across buckets.
        let mut providers = ProvideCredentialChain::new();
        if let (Some(id), Some(secret)) = (
            props.get(OSS_ACCESS_KEY_ID),
            props.get(OSS_ACCESS_KEY_SECRET),
        ) {
            let mut provider = StaticCredentialProvider::new(id, secret);
            if let Some(token) = props.get(OSS_SECURITY_TOKEN).filter(|s| !s.is_empty()) {
                provider = provider.with_security_token(token);
            }
            providers = providers.push(provider);
        } else {
            providers = providers
                .push(EnvCredentialProvider::new())
                .push(AssumeRoleWithOidcCredentialProvider::new())
                .push(EcsRamRoleCredentialProvider::new());
        }
        let transport =
            super::user_agent::UserAgentTransport::new(&super::user_agent::oss_user_agent(props));
        let user_agent = transport.user_agent().clone();
        let context = Context::new()
            .with_env(OsEnv)
            .with_file_read(TokioFileRead)
            .with_http_send(opendal::HttpTransporter::new(transport));
        Self {
            #[cfg(test)]
            test_server: None,
            endpoint,
            region,
            user_agent,
            signer: Signer::new(context, providers, RequestSigner::new("")),
            encryption: encryption_headers(props),
            client: OnceLock::new(),
        }
    }
}

fn encryption_headers(props: &HashMap<String, String>) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    let method = props.get("fs.oss.server-side-encryption");
    let key = props.get("fs.oss.server-side-encryption-key-id");
    let data = props.get("fs.oss.server-side-data-encryption");
    let algorithm = if method.is_none() && key.is_none() && data.is_none() {
        let Some(algorithm) = props.get("fs.oss.server-side-encryption-algorithm") else {
            return Ok(headers);
        };
        algorithm.clone()
    } else {
        let algorithm = method.map_or("KMS", |s| s.trim()).to_ascii_uppercase();
        if !matches!(algorithm.as_str(), "AES256" | "KMS" | "SM4")
            || (algorithm != "KMS" && (key.is_some() || data.is_some()))
        {
            return Err(invalid("Invalid OSS server-side encryption settings"));
        }
        algorithm
    };
    headers.insert("x-oss-server-side-encryption", header_value(&algorithm)?);
    if let Some(key) = key {
        if key.trim().is_empty() || key.trim().contains(char::is_whitespace) {
            return Err(invalid("Invalid OSS KMS key id"));
        }
        headers.insert(
            "x-oss-server-side-encryption-key-id",
            header_value(key.trim())?,
        );
    }
    if let Some(data) = data {
        if !data.trim().eq_ignore_ascii_case("SM4") {
            return Err(invalid("Expected SM4 data encryption"));
        }
        headers.insert(
            "x-oss-server-side-data-encryption",
            HeaderValue::from_static("SM4"),
        );
    }
    Ok(headers)
}

#[derive(Clone)]
struct Object {
    bucket: String,
    key: String,
}

impl Object {
    fn parse(path: &str) -> Result<Self> {
        let (bucket, key) = path
            .strip_prefix("oss://")
            .and_then(|v| v.split_once('/'))
            .ok_or_else(|| invalid("Expected oss://bucket/path"))?;
        if !(3..=63).contains(&bucket.len())
            || bucket.starts_with('-')
            || bucket.ends_with('-')
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            || key.contains(['?', '#', '\\'])
            || key.split('/').any(|p| matches!(p, "." | ".."))
        {
            return Err(invalid("Invalid OSS path"));
        }
        super::file_io::validate_object_path(path, key)?;
        Ok(Self {
            bucket: bucket.into(),
            key: key.into(),
        })
    }

    fn source(root: &str, descriptor: &BlobDescriptor) -> Result<Self> {
        let root = Self::parse(&format!("{}/", root.trim_end_matches('/')))?;
        let source = Self::parse(descriptor.uri())?;
        let prefix = root.key.trim_end_matches('/');
        if source.bucket != root.bucket
            || source.key.is_empty()
            || source.key.ends_with('/')
            || (!prefix.is_empty() && !source.key.starts_with(&format!("{prefix}/")))
        {
            return Err(invalid("Blob descriptor URI must be under table root"));
        }
        if descriptor.offset() < 0 || descriptor.length() < 0 {
            return Err(invalid(
                "Blob descriptor must specify a non-negative byte range",
            ));
        }
        Ok(source)
    }

    fn sibling(&self, name: &str) -> Self {
        let parent = self.key.rfind('/').map_or(0, |p| p + 1);
        Self {
            bucket: self.bucket.clone(),
            key: format!("{}{name}", &self.key[..parent]),
        }
    }

    fn url(&self, endpoint: &str) -> Result<Url> {
        let endpoint = endpoint_host(endpoint);
        if endpoint.is_empty()
            || !endpoint
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        {
            return Err(invalid("OSS presigning requires an HTTPS endpoint"));
        }
        // Encode raw keys before URL parsing can strip tabs or newlines. Literal
        // percent signs include Paimon's already escaped partition values.
        let key = opendal::raw::percent_encode_path(&self.key);
        Url::parse(&format!("https://{}.{endpoint}/{key}", self.bucket))
            .map_err(|_| invalid("Invalid OSS endpoint"))
    }
}

struct Oss<'a> {
    io: &'a FileIO,
    root: &'a str,
    options: Arc<SigningOptions>,
    client: Client,
    encryption: HeaderMap,
    expiry: i64,
    validity: Duration,
}

impl FileIO {
    async fn oss_client<'a>(&'a self, root: &'a str, validity: Duration) -> Result<Oss<'a>> {
        if validity.is_zero() || validity.subsec_nanos() != 0 || validity.as_secs() > 604800 {
            return Err(invalid(
                "OSS validity must be positive whole seconds up to 604800",
            ));
        }
        let (io, expiry) = if let Some(rest) = self.provider_as::<RESTTokenFileIO>() {
            rest.signing_file_io(root, validity.as_millis() as i64)
                .await?
        } else {
            (self.clone(), i64::MAX)
        };
        let options = io.oss_signing.ok_or_else(|| Error::IoUnsupported {
            message: "Independent presigned URLs require OSS storage".into(),
        })?;
        if options.region.is_empty()
            || matches!(
                options.region.as_str(),
                "accelerate" | "accelerate-overseas"
            )
            || !options
                .region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(invalid("Set fs.oss.region for OSS V4 signing"));
        }
        let encryption = options
            .encryption
            .as_ref()
            .map_err(|e| invalid(&e.to_string()))?
            .clone();
        let client = options
            .client
            .get_or_init(|| {
                Client::builder()
                    .user_agent(options.user_agent.clone())
                    .redirect(reqwest::redirect::Policy::none())
                    // Ranges refer to stored bytes. Transparent decoding also
                    // removes Content-Length from encoded HEAD responses.
                    .no_gzip()
                    .no_deflate()
                    .no_brotli()
                    .no_zstd()
                    .build()
            })
            .as_ref()
            .map_err(|_| failure("Could not create OSS client"))?
            .clone();
        Ok(Oss {
            io: self,
            root,
            options,
            client,
            encryption,
            expiry,
            validity,
        })
    }

    /// Equivalent to Java FileIO.createBlobPresignedUrl. The URL needs no Range header.
    /// An optional download endpoint changes only the signed GET, so calls with
    /// different endpoints can reuse the same materialized range.
    pub async fn create_blob_presigned_url(
        &self,
        root: &str,
        descriptor: &BlobDescriptor,
        validity: Duration,
        endpoint: Option<&str>,
    ) -> Result<String> {
        self.check_writable()?;
        let source = Object::source(root, descriptor)?;
        let fingerprint = format!("{:x}", Sha256::digest(descriptor.serialize()));
        let target = source.sibling(&format!("_bloburl_{fingerprint}"));
        let oss = self.oss_client(root, validity).await?;
        let download_url = target.url(endpoint.unwrap_or(&oss.options.endpoint))?;
        oss.prepare_blob(&source, &target, descriptor, &fingerprint)
            .await?;
        oss.sign_materialized(&target, download_url).await
    }
}

impl Oss<'_> {
    // A long multipart copy can consume the remaining REST token lifetime.
    // Refresh only the signer, preserving the materialized object and endpoint.
    async fn sign_materialized(&self, target: &Object, download_url: Url) -> Result<String> {
        if self.covers(self.validity) {
            let url = self.sign(target, download_url.clone()).await?;
            if self.covers(self.validity) {
                return Ok(url);
            }
        }
        let fresh = self.io.oss_client(self.root, self.validity).await?;
        let url = fresh.sign(target, download_url).await?;
        if fresh.covers(self.validity) {
            return Ok(url);
        }
        Err(invalid(
            "REST credential expired while creating the presigned URL",
        ))
    }

    fn covers(&self, duration: Duration) -> bool {
        self.expiry
            .saturating_sub(chrono::Utc::now().timestamp_millis())
            >= duration.as_millis() as i64
    }

    async fn signed(
        &self,
        object: &Object,
        method: Method,
        url: Url,
        headers: HeaderMap,
        validity: Option<Duration>,
    ) -> Result<http::request::Parts> {
        let mut parts = http::Request::builder()
            .method(method)
            .uri(url.as_str())
            .body(())
            .map_err(|_| invalid("Invalid OSS request"))?
            .into_parts()
            .0;
        parts.headers = headers;
        // reqsign adds Host automatically only for query signatures. Without
        // it a HEAD request would emit an invalid empty AdditionalHeaders.
        parts
            .headers
            .insert(header::HOST, header_value(url.authority())?);
        self.options
            .signer
            .clone()
            .with_request_signer(
                RequestSigner::new(&object.bucket)
                    .with_region(&self.options.region)
                    .with_signing_version(SigningVersion::V4),
            )
            .sign(&mut parts, validity)
            .await
            .map_err(|_| failure("OSS V4 signing failed"))?;
        // The credential may come from a role. Check the resolved STS token
        // on the first HEAD (before copying) and again on the final URL.
        if self.validity.as_secs() > 43200
            && (parts.headers.contains_key("x-oss-security-token")
                || parts.uri.query().is_some_and(|query| {
                    query
                        .split('&')
                        .any(|p| p.starts_with("x-oss-security-token="))
                }))
        {
            return Err(invalid("OSS STS validity must not exceed 43200 seconds"));
        }
        Ok(parts)
    }

    async fn sign(&self, target: &Object, url: Url) -> Result<String> {
        let request = self
            .signed(
                target,
                Method::GET,
                url.clone(),
                HeaderMap::new(),
                Some(self.validity),
            )
            .await?;
        if request.uri.scheme_str() != Some("https")
            || request.uri.host() != url.host_str()
            || request.uri.path() != url.path()
            || request.uri.query().is_none()
        {
            return Err(failure("Invalid OSS presigned URL target"));
        }
        Ok(request.uri.to_string())
    }

    async fn request(
        &self,
        target: &Object,
        method: Method,
        query: &[(&str, &str)],
        headers: HeaderMap,
        body: &[u8],
    ) -> Result<Response> {
        // A multipart operation can outlive the REST token. Verification,
        // abort and cleanup still need credentials even if signing a new
        // full-lifetime download URL is no longer possible.
        let fresh;
        let storage = if self.covers(Duration::from_secs(1)) {
            self
        } else {
            fresh = self
                .io
                .oss_client(self.root, Duration::from_secs(1))
                .await?;
            &fresh
        };
        let mut url = target.url(&storage.options.endpoint)?;
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let parts = storage.signed(target, method, url, headers, None).await?;
        let allow_missing = matches!(parts.method, Method::HEAD | Method::DELETE);
        let url = parts.uri.to_string();
        #[cfg(test)]
        let url = match &storage.options.test_server {
            Some(server) => format!("{}{}", server, parts.uri.path_and_query().unwrap()),
            None => url,
        };
        let response = storage
            .client
            .request(parts.method, url)
            .headers(parts.headers)
            .body(body.to_vec())
            .send()
            .await
            .map_err(|_| failure("OSS storage request failed"))?;
        if !response.status().is_success()
            && !(response.status() == StatusCode::NOT_FOUND && allow_missing)
        {
            return Err(failure(&format!(
                "OSS storage request failed ({})",
                response.status()
            )));
        }
        Ok(response)
    }

    async fn head(&self, object: &Object) -> Result<Option<HeaderMap>> {
        let response = self
            .request(object, Method::HEAD, &[], HeaderMap::new(), &[])
            .await?;
        Ok((response.status() != StatusCode::NOT_FOUND).then(|| response.headers().clone()))
    }

    async fn check_source(&self, source: &Object, d: &BlobDescriptor) -> Result<HeaderMap> {
        let headers = self
            .head(source)
            .await?
            .ok_or_else(|| failure("OSS source does not exist"))?;
        let end = (d.offset() as u64) + (d.length() as u64);
        if size(&headers)? < end {
            return Err(invalid("Blob range is outside the source object"));
        }
        Ok(headers)
    }

    async fn prepare_blob(
        &self,
        source: &Object,
        target: &Object,
        d: &BlobDescriptor,
        fingerprint: &str,
    ) -> Result<()> {
        let mut metadata = self.encryption.clone();
        metadata.insert(header::CONTENT_TYPE, HeaderValue::from_static(BLOB));
        metadata.insert(FINGERPRINT, header_value(fingerprint)?);
        let matches = |h: &HeaderMap| {
            size(h).ok() == Some(d.length() as u64)
                && metadata.iter().all(|(k, v)| {
                    h.get(k).is_some_and(|actual| match k.as_str() {
                        "x-oss-server-side-encryption" | "x-oss-server-side-data-encryption" => {
                            actual.as_bytes().eq_ignore_ascii_case(v.as_bytes())
                        }
                        _ => actual == v,
                    })
                })
        };
        if self.head(target).await?.as_ref().is_some_and(matches) {
            return Ok(());
        }
        self.check_source(source, d).await?;
        self.materialize(target, metadata.clone(), source, d, &[], None)
            .await?;
        if !self.head(target).await?.as_ref().is_some_and(matches) {
            return Err(failure(
                "Materialized OSS metadata does not match blob descriptor",
            ));
        }
        Ok(())
    }
}

fn version(response: &Response) -> Option<String> {
    response
        .headers()
        .get(VERSION)?
        .to_str()
        .ok()
        .map(str::to_owned)
}

fn size(headers: &HeaderMap) -> Result<u64> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse().ok())
        .ok_or_else(|| failure("Missing OSS object length"))
}

#[derive(Deserialize)]
struct Initiated {
    #[serde(rename = "UploadId")]
    id: String,
}

#[derive(Deserialize)]
struct Copied {
    #[serde(rename = "ETag")]
    etag: String,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Part {
    part_number: usize,
    #[serde(rename = "ETag")]
    etag: String,
}

#[derive(Serialize)]
struct CompleteMultipartUpload {
    #[serde(rename = "Part")]
    parts: Vec<Part>,
}

async fn xml<T: serde::de::DeserializeOwned>(response: Response) -> Result<T> {
    let bytes = response
        .bytes()
        .await
        .map_err(|_| failure("OSS response read failed"))?;
    quick_xml::de::from_reader(bytes.as_ref())
        .map_err(|_| failure("Invalid OSS multipart response"))
}

impl Oss<'_> {
    async fn materialize(
        &self,
        target: &Object,
        mut metadata: HeaderMap,
        source: &Object,
        descriptor: &BlobDescriptor,
        prefix: &[u8],
        etag: Option<&HeaderValue>,
    ) -> Result<Option<String>> {
        let offset = descriptor.offset() as u64;
        let length = descriptor.length() as u64;
        let mut complete = HeaderMap::new();
        if etag.is_some() {
            complete.insert("x-oss-forbid-overwrite", HeaderValue::from_static("true"));
            complete.insert("x-oss-object-acl", HeaderValue::from_static("private"));
        }
        if length == 0 {
            metadata.extend(complete);
            let response = self
                .request(target, Method::PUT, &[], metadata, prefix)
                .await?;
            return Ok(version(&response));
        }
        let initiated: Initiated = xml(self
            .request(target, Method::POST, &[("uploads", "")], metadata, &[])
            .await?)
        .await?;
        let upload = [("uploadId", initiated.id.as_str())];
        let result = async {
            let mut parts = Vec::new();
            if !prefix.is_empty() {
                let response = self
                    .request(
                        target,
                        Method::PUT,
                        &[upload[0], ("partNumber", "1")],
                        HeaderMap::new(),
                        prefix,
                    )
                    .await?;
                let etag = response
                    .headers()
                    .get(header::ETAG)
                    .and_then(|e| e.to_str().ok())
                    .ok_or_else(|| failure("OSS did not return a part ETag"))?;
                parts.push(Part {
                    part_number: 1,
                    etag: etag.to_owned(),
                });
            }
            let mut headers = HeaderMap::new();
            let source_path = source.url(&self.options.endpoint)?;
            headers.insert(
                "x-oss-copy-source",
                header_value(&format!("/{}{}", source.bucket, source_path.path()))?,
            );
            if let Some(etag) = etag {
                headers.insert("x-oss-copy-source-if-match", etag.clone());
            }
            let available = 10000 - parts.len() as u64;
            let part_size = (100 * 1024 * 1024).max(length.div_ceil(available));
            let end = offset + length;
            let mut start = offset;
            while start < end {
                let next = (start + part_size).min(end);
                let part_number = parts.len() + 1;
                headers.insert(
                    "x-oss-copy-source-range",
                    header_value(&format!("bytes={start}-{}", next - 1))?,
                );
                let copied: Copied = xml(self
                    .request(
                        target,
                        Method::PUT,
                        &[upload[0], ("partNumber", &part_number.to_string())],
                        headers.clone(),
                        &[],
                    )
                    .await?)
                .await?;
                parts.push(Part {
                    part_number,
                    etag: copied.etag,
                });
                start = next;
            }
            let body = quick_xml::se::to_string(&CompleteMultipartUpload { parts })
                .map_err(|_| failure("Could not encode OSS part list"))?;
            let response = self
                .request(target, Method::POST, &upload, complete, body.as_bytes())
                .await?;
            let version = version(&response);
            // Completion can return HTTP 200 with an XML error instead of the final ETag.
            xml::<Copied>(response).await?;
            Ok(version)
        }
        .await;
        if result.is_err() {
            let _ = self
                .request(target, Method::DELETE, &upload, HeaderMap::new(), &[])
                .await;
        }
        result
    }
}

/// A private, temporary object. Call [`Self::close`] to remove it with fresh table credentials.
pub struct PresignedBlob {
    pub url: String,
    io: FileIO,
    root: String,
    target: Object,
    version: Option<String>,
}

impl PresignedBlob {
    pub async fn close(&self) -> Result<()> {
        let oss = self
            .io
            .oss_client(&self.root, Duration::from_secs(1))
            .await?;
        oss.remove(&self.target, self.version.as_deref()).await
    }
}

impl Oss<'_> {
    async fn remove(&self, target: &Object, version: Option<&str>) -> Result<()> {
        let query: Vec<_> = version.map(|id| ("versionId", id)).into_iter().collect();
        self.request(target, Method::DELETE, &query, HeaderMap::new(), &[])
            .await?;
        Ok(())
    }
}

impl FileIO {
    /// Sign a private copy of the descriptor range, optionally preceded by a header.
    /// A nonempty header is uploaded as the first OSS part and must meet its minimum
    /// part size if more bytes follow. The payload is copied entirely on OSS.
    /// The optional endpoint affects only the signed GET. All storage operations
    /// use the endpoint configured on this FileIO.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_temporary_presigned_blob(
        &self,
        root: &str,
        descriptor: &BlobDescriptor,
        validity: Duration,
        header: &[u8],
        content_type: &str,
        staging_prefix: Option<&str>,
        endpoint: Option<&str>,
    ) -> Result<PresignedBlob> {
        let source = Object::source(root, descriptor)?;
        if descriptor.length() > 0 && !header.is_empty() && header.len() < 100 * 1024 {
            return Err(invalid(
                "OSS multipart header must be at least 100 KiB when a payload follows",
            ));
        }
        let content_type = header_value(content_type)?;
        let name = format!("_tmp_bloburl_{}", Uuid::new_v4().simple());
        let target = if let Some(prefix) = staging_prefix {
            let mut object = Object::parse(prefix)?;
            if object.key.trim_matches('/').is_empty() {
                return Err(invalid("Expected a staging prefix directory"));
            }
            object.key = format!("{}/{name}", object.key.trim_end_matches('/'));
            object
        } else {
            source.sibling(&name)
        };
        let oss = self.oss_client(root, validity).await?;
        let download_url = target.url(endpoint.unwrap_or(&oss.options.endpoint))?;
        let head = oss.check_source(&source, descriptor).await?;
        let etag = head
            .get(header::ETAG)
            .ok_or_else(|| failure("Missing blob source ETag"))?;
        let marker = header_value(&Uuid::new_v4().simple().to_string())?;
        let mut metadata = oss.encryption.clone();
        metadata.insert(header::CONTENT_TYPE, content_type.clone());
        metadata.insert(MARKER, marker.clone());
        let version = match oss
            .materialize(&target, metadata, &source, descriptor, header, Some(etag))
            .await
        {
            Ok(version) => version,
            Err(error) => {
                // Ambiguous completion: never delete another writer's object.
                if let Ok(Some(h)) = oss.head(&target).await {
                    if h.get(MARKER) == Some(&marker) {
                        let _ = oss
                            .remove(&target, h.get(VERSION).and_then(|v| v.to_str().ok()))
                            .await;
                    }
                }
                return Err(error);
            }
        };
        let result = async {
            let head = oss
                .head(&target)
                .await?
                .ok_or_else(|| failure("Missing temporary blob"))?;
            if size(&head)? != header.len() as u64 + descriptor.length() as u64
                || head.get(header::CONTENT_TYPE) != Some(&content_type)
            {
                return Err(failure("Temporary blob size or type mismatch"));
            }
            oss.sign_materialized(&target, download_url).await
        }
        .await;
        match result {
            Ok(url) => Ok(PresignedBlob {
                url,
                io: self.clone(),
                root: root.to_owned(),
                target,
                version,
            }),
            Err(error) => {
                let _ = oss.remove(&target, version.as_deref()).await;
                Err(error)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, extract::State, response::IntoResponse, Router};
    use std::sync::Mutex;

    const ROOT: &str = "oss://bucket/data";
    const VALIDITY: Duration = Duration::from_secs(120);

    #[derive(Default)]
    struct Store {
        objects: HashMap<String, HeaderMap>,
        copies: Vec<HeaderMap>,
        prefix: Vec<u8>,
        aborted: bool,
        deleted: Option<String>,
        fail_copy: bool,
    }

    type Shared = Arc<Mutex<Store>>;

    async fn serve(
        State(state): State<Shared>,
        method: Method,
        uri: http::Uri,
        headers: HeaderMap,
        body: bytes::Bytes,
    ) -> axum::response::Response {
        let auth = headers[header::AUTHORIZATION].to_str().unwrap();
        assert!(auth.starts_with("OSS4-HMAC-SHA256 "));
        assert!(auth.contains("AdditionalHeaders=host,"));
        assert!(headers[header::USER_AGENT]
            .to_str()
            .unwrap()
            .ends_with(" test-tracking"));
        assert!(headers[header::HOST]
            .to_str()
            .unwrap()
            .ends_with(".aliyuncs.com"));
        let path = uri.path().to_owned();
        let query = uri.query().unwrap_or_default();
        let mut store = state.lock().unwrap();
        match method {
            Method::HEAD => {
                if path.ends_with("file.bin") {
                    return (
                        [
                            (header::CONTENT_LENGTH, "12"),
                            (header::CONTENT_ENCODING, "gzip"),
                            (header::ETAG, "source"),
                        ],
                        Body::empty(),
                    )
                        .into_response();
                }
                match store.objects.get(&path) {
                    Some(h) => (h.clone(), Body::empty()).into_response(),
                    None => StatusCode::NOT_FOUND.into_response(),
                }
            }
            Method::POST if query.starts_with("uploads") => {
                let mut meta = headers;
                // OSS sets the object ACL at completion.
                meta.remove("x-oss-object-acl");
                meta.insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
                store.objects.insert(path, meta);
                "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>".into_response()
            }
            Method::PUT if headers.contains_key("x-oss-copy-source") => {
                assert!(query.contains("uploadId=id"));
                let (start, end) = headers["x-oss-copy-source-range"]
                    .to_str()
                    .unwrap()
                    .strip_prefix("bytes=")
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                let meta = store.objects.get_mut(&path).unwrap();
                let length = size(meta).unwrap() + end.parse::<u64>().unwrap() + 1
                    - start.parse::<u64>().unwrap();
                meta.insert(header::CONTENT_LENGTH, length.into());
                store.copies.push(headers);
                if store.fail_copy {
                    return StatusCode::FORBIDDEN.into_response();
                }
                "<CopyPartResult><ETag>part</ETag></CopyPartResult>".into_response()
            }
            Method::PUT if query.contains("partNumber") => {
                assert!(query.contains("partNumber=1"));
                store
                    .objects
                    .get_mut(&path)
                    .unwrap()
                    .insert(header::CONTENT_LENGTH, body.len().into());
                store.prefix = body.to_vec();
                ([(header::ETAG, "header")], "").into_response()
            }
            Method::PUT => {
                let mut headers = headers;
                if headers.contains_key(MARKER) {
                    assert_eq!(headers["x-oss-object-acl"], "private");
                }
                headers.insert(header::CONTENT_LENGTH, body.len().into());
                store.objects.insert(path, headers);
                ([(VERSION, "version1")], "").into_response()
            }
            Method::POST => {
                let parts = std::str::from_utf8(&body).unwrap();
                assert!(parts.contains("<ETag>part</ETag>"));
                if parts.contains("<ETag>header</ETag>") {
                    assert!(parts.contains("<PartNumber>2</PartNumber>"));
                }
                if store.objects[&path].contains_key(MARKER) {
                    assert_eq!(headers["x-oss-forbid-overwrite"], "true");
                    assert_eq!(headers["x-oss-object-acl"], "private");
                    store
                        .objects
                        .get_mut(&path)
                        .unwrap()
                        .insert("x-oss-object-acl", headers["x-oss-object-acl"].clone());
                }
                ([(VERSION,"version1")], "<CompleteMultipartUploadResult><ETag>complete</ETag></CompleteMultipartUploadResult>").into_response()
            }
            Method::DELETE => {
                if query.contains("uploadId") {
                    store.aborted = true;
                } else {
                    store.deleted = Some(query.to_owned());
                }
                store.objects.remove(&path);
                StatusCode::NO_CONTENT.into_response()
            }
            _ => panic!("a ranged payload must never be downloaded"),
        }
    }

    async fn io(endpoint: &str) -> (FileIO, Shared) {
        test_io(endpoint, None).await
    }

    async fn test_io(endpoint: &str, env: Option<HashMap<String, String>>) -> (FileIO, Shared) {
        let store = Shared::default();
        let app = Router::new().fallback(serve).with_state(store.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut builder = FileIO::from_path(ROOT)
            .unwrap()
            .with_prop(OSS_ENDPOINT, endpoint)
            .with_prop("dlf.access-tracking.extended-info", "test-tracking")
            .with_prop("fs.oss.server-side-encryption", "KMS");
        if env.is_none() {
            builder = builder
                .with_prop(OSS_ACCESS_KEY_ID, "example")
                .with_prop(OSS_ACCESS_KEY_SECRET, "test")
                .with_prop(OSS_SECURITY_TOKEN, "session");
        }
        let mut io = builder.build().unwrap();
        let options = Arc::get_mut(io.oss_signing.as_mut().unwrap()).unwrap();
        if let Some(envs) = env {
            let ctx = Context::new()
                .with_env(reqsign_core::StaticEnv {
                    envs,
                    home_dir: None,
                })
                .with_http_send(opendal::HttpTransporter::new(
                    opendal_http_transport_reqwest::ReqwestTransport::default(),
                ));
            options.signer = options.signer.clone().with_context(ctx);
        }
        options.test_server = Some(server);
        (io, store)
    }

    fn blob() -> BlobDescriptor {
        BlobDescriptor::new(format!("{ROOT}/file.bin"), 2, 4)
    }

    #[tokio::test]
    async fn expired_copy_credentials_are_replaced_without_recopying() {
        let (io, store) = io("oss-cn-shanghai-internal.aliyuncs.com").await;
        let mut stale = io.oss_client(ROOT, VALIDITY).await.unwrap();
        stale.expiry = chrono::Utc::now().timestamp_millis() + 1000;
        let target = Object::parse("oss://staging/clips/_tmp_bloburl_test").unwrap();
        let download = target.url("download.example.com").unwrap();
        let url = stale.sign_materialized(&target, download).await.unwrap();
        assert!(url.starts_with("https://staging.download.example.com/clips/_tmp_bloburl_test?"));
        assert!(store.lock().unwrap().copies.is_empty());
        stale.expiry = 0;
        // The expired client must not be used for verification or cleanup.
        stale.options = test_io("oss-cn-shanghai.aliyuncs.com", None)
            .await
            .0
            .oss_signing
            .unwrap();
        stale.remove(&target, Some("version1")).await.unwrap();
        assert_eq!(
            store.lock().unwrap().deleted.as_deref(),
            Some("versionId=version1")
        );
    }

    #[tokio::test]
    async fn acceleration_endpoints_require_an_explicit_region() {
        for endpoint in [
            "oss-accelerate.aliyuncs.com",
            "oss-accelerate-overseas.aliyuncs.com",
        ] {
            let (io, _) = io(endpoint).await;
            assert!(matches!(
                io.oss_client(ROOT, VALIDITY).await,
                Err(Error::ConfigInvalid { .. })
            ));
        }
    }

    #[tokio::test]
    async fn encoded_keys_round_trip_through_copy_and_download() {
        let (io, store) = io("oss-cn-shanghai.aliyuncs.com").await;
        let descriptor = BlobDescriptor::new(format!("{ROOT}/zone=UTC+8/%2F \t/file.bin"), 2, 4);
        let url = io
            .create_blob_presigned_url(ROOT, &descriptor, VALIDITY, None)
            .await
            .unwrap();
        let url = Url::parse(&url).unwrap();
        let parent = "/data/zone%3DUTC%2B8/%252F%20%09/";
        assert!(url.path().starts_with(parent));
        let store = store.lock().unwrap();
        assert!(store.objects.contains_key(url.path()));
        assert_eq!(
            store.copies[0]["x-oss-copy-source"],
            format!("/bucket{parent}file.bin")
        );
    }

    #[tokio::test]
    async fn default_credentials_support_environment_and_enforce_sts_limit() {
        let env = HashMap::from([
            ("ALIBABA_CLOUD_ACCESS_KEY_ID".into(), "env-id".into()),
            ("ALIBABA_CLOUD_ACCESS_KEY_SECRET".into(), "test".into()),
            ("ALIBABA_CLOUD_SECURITY_TOKEN".into(), "session".into()),
        ]);
        let (io, store) = test_io("oss-cn-shanghai.aliyuncs.com", Some(env)).await;
        assert!(io
            .create_blob_presigned_url(ROOT, &blob(), Duration::from_secs(43201), None)
            .await
            .is_err());
        assert!(store.lock().unwrap().objects.is_empty());
        let url = io
            .create_blob_presigned_url(ROOT, &blob(), VALIDITY, None)
            .await
            .unwrap();
        assert!(url.contains("x-oss-credential=env-id%2F"));
        assert!(url.contains("x-oss-security-token=session"));
    }

    #[tokio::test]
    async fn role_credentials_refresh_for_the_requested_url_lifetime() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/latest/api/token", axum::routing::put(|| async { "test" }))
            .route("/latest/meta-data/ram/security-credentials/test-role",
                axum::routing::get(|State(calls): State<Arc<AtomicUsize>>| async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    let expiration = chrono::Utc::now() + chrono::Duration::minutes(if n == 0 { 10 } else { 60 });
                    axum::Json(serde_json::json!({
                        "Code":"Success", "AccessKeyId":format!("role-{n}"), "AccessKeySecret":"test",
                        "SecurityToken":"session", "Expiration":expiration.to_rfc3339()
                    }))
                }))
            .with_state(calls.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let env = HashMap::from([
            ("ALIBABA_CLOUD_ECS_METADATA".into(), "test-role".into()),
            (
                "ALIBABA_CLOUD_ECS_METADATA_SERVICE_ENDPOINT".into(),
                format!("http://{}", listener.local_addr().unwrap()),
            ),
        ]);
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (io, _) = test_io("oss-cn-shanghai.aliyuncs.com", Some(env)).await;
        let url = io
            .create_blob_presigned_url(ROOT, &blob(), VALIDITY, None)
            .await
            .unwrap();
        assert!(url.contains("x-oss-credential=role-0%2F"));
        let object = io
            .create_temporary_presigned_blob(
                ROOT,
                &blob(),
                Duration::from_secs(1800),
                &[],
                BLOB,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(object.url.contains("x-oss-credential=role-1%2F"));
        object.close().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn java_blob_layout_and_reuse() {
        let (io, store) = io("https://oss-cn-shanghai.aliyuncs.com").await;
        for (endpoint, expected) in [
            (None, "bucket.oss-cn-shanghai.aliyuncs.com"),
            (
                Some("https://oss-cn-shanghai-internal.aliyuncs.com"),
                "bucket.oss-cn-shanghai-internal.aliyuncs.com",
            ),
            (Some("download.example.com"), "bucket.download.example.com"),
            (None, "bucket.oss-cn-shanghai.aliyuncs.com"),
        ] {
            let url = io
                .create_blob_presigned_url(ROOT, &blob(), VALIDITY, endpoint)
                .await
                .unwrap();
            let url = Url::parse(&url).unwrap();
            assert_eq!(url.host_str(), Some(expected));
            let fingerprint = format!("{:x}", Sha256::digest(blob().serialize()));
            assert_eq!(url.path(), format!("/data/_bloburl_{fingerprint}"));
            let query = url.query_pairs().collect::<HashMap<_, _>>();
            assert_eq!(query["x-oss-expires"], "120");
            assert!(query.contains_key("x-oss-signature"));
            let state = store.lock().unwrap();
            assert_eq!(state.objects[url.path()][FINGERPRINT], fingerprint);
            assert_eq!(
                state.objects[url.path()]["x-oss-server-side-encryption"],
                "KMS"
            );
            assert_eq!(state.copies.len(), 1);
            assert_eq!(state.copies[0]["x-oss-copy-source-range"], "bytes=2-5");
        }
        let empty = BlobDescriptor::new(blob().uri().to_owned(), 12, 0);
        io.create_blob_presigned_url(ROOT, &empty, VALIDITY, None)
            .await
            .unwrap();
        assert_eq!(store.lock().unwrap().copies.len(), 1);
    }

    #[tokio::test]
    async fn validates_root_lifetime_and_source_before_upload_and_aborts_failure() {
        let (io, store) = io("https://oss-cn-shanghai.aliyuncs.com").await;
        for root in ["oss://other/data", "oss://bucket/dat"] {
            assert!(io
                .create_blob_presigned_url(root, &blob(), VALIDITY, None)
                .await
                .is_err());
        }
        for ttl in [
            Duration::ZERO,
            Duration::from_millis(10),
            Duration::from_secs(43201),
        ] {
            assert!(io
                .create_blob_presigned_url(ROOT, &blob(), ttl, None)
                .await
                .is_err());
        }
        assert!(io
            .create_blob_presigned_url(ROOT, &blob(), VALIDITY, Some("http://download.example.com"))
            .await
            .is_err());
        let outside = BlobDescriptor::new(blob().uri().to_owned(), 10, 4);
        let ambiguous = BlobDescriptor::new(format!("{ROOT}//file.bin"), 2, 4);
        assert!(io
            .create_blob_presigned_url(ROOT, &ambiguous, VALIDITY, None)
            .await
            .is_err());
        assert!(io
            .create_blob_presigned_url(ROOT, &outside, VALIDITY, None)
            .await
            .is_err());
        assert!(store.lock().unwrap().objects.is_empty());
        store.lock().unwrap().fail_copy = true;
        assert!(io
            .create_blob_presigned_url(ROOT, &blob(), VALIDITY, None)
            .await
            .is_err());
        assert!(store.lock().unwrap().aborted);
    }

    #[tokio::test]
    async fn short_header_is_only_valid_for_an_empty_payload() {
        let (io, store) = io("oss-cn-shanghai.aliyuncs.com").await;
        let short = vec![0; 100 * 1024 - 1];
        let result = io
            .create_temporary_presigned_blob(ROOT, &blob(), VALIDITY, &short, BLOB, None, None)
            .await;
        assert!(matches!(result, Err(Error::ConfigInvalid { .. })));
        assert!(store.lock().unwrap().copies.is_empty());
        let empty = BlobDescriptor::new(blob().uri().to_owned(), 12, 0);
        let object = io
            .create_temporary_presigned_blob(ROOT, &empty, VALIDITY, &short, BLOB, None, None)
            .await
            .unwrap();
        object.close().await.unwrap();
    }

    #[tokio::test]
    async fn temporary_blob_with_header_and_versioned_cleanup() {
        let (io, store) = io("https://oss-cn-shanghai-internal.aliyuncs.com").await;
        let prefix = vec![1; 100 * 1024];
        let object = io
            .create_temporary_presigned_blob(
                ROOT,
                &blob(),
                VALIDITY,
                &prefix,
                "application/example",
                Some("oss://staging/clips"),
                None,
            )
            .await
            .unwrap();
        assert!(object.url.starts_with(
            "https://staging.oss-cn-shanghai-internal.aliyuncs.com/clips/_tmp_bloburl_"
        ));
        {
            let state = store.lock().unwrap();
            assert_eq!(state.prefix, prefix);
            assert_eq!(state.copies[0]["x-oss-copy-source-if-match"], "source");
            assert_eq!(state.copies[0]["x-oss-copy-source-range"], "bytes=2-5");
            assert_eq!(
                state.copies[0]["x-oss-copy-source"],
                "/bucket/data/file.bin"
            );
            let metadata = state.objects.values().next().unwrap();
            assert_eq!(metadata["x-oss-object-acl"], "private");
            assert_eq!(metadata[header::CONTENT_TYPE], "application/example");
        }
        object.close().await.unwrap();
        let state = store.lock().unwrap();
        assert_eq!(state.deleted.as_deref(), Some("versionId=version1"));
        assert!(state.objects.is_empty());
    }

    #[tokio::test]
    async fn temporary_endpoint_is_scoped_to_the_signed_get() {
        let (io, store) = io("https://oss-cn-shanghai-internal.aliyuncs.com").await;
        let invalid = io
            .create_temporary_presigned_blob(
                ROOT,
                &blob(),
                VALIDITY,
                &[],
                BLOB,
                None,
                Some("http://download.example.com"),
            )
            .await;
        assert!(invalid.is_err());
        assert!(store.lock().unwrap().objects.is_empty());

        for (endpoint, expected) in [
            (
                Some("https://oss-cn-shanghai.aliyuncs.com"),
                "staging.oss-cn-shanghai.aliyuncs.com",
            ),
            (Some("download.example.com"), "staging.download.example.com"),
            (None, "staging.oss-cn-shanghai-internal.aliyuncs.com"),
        ] {
            let object = io
                .create_temporary_presigned_blob(
                    ROOT,
                    &blob(),
                    VALIDITY,
                    &[],
                    BLOB,
                    Some("oss://staging/clips"),
                    endpoint,
                )
                .await
                .unwrap();
            let url = Url::parse(&object.url).unwrap();
            assert_eq!(url.host_str(), Some(expected));
            assert!(url.path().starts_with("/clips/_tmp_bloburl_"));
            object.close().await.unwrap();
        }
        assert!(store.lock().unwrap().objects.is_empty());
    }

    #[tokio::test]
    async fn temporary_blobs_are_isolated_and_support_empty_ranges() {
        let (io, store) = io("https://oss-cn-shanghai.aliyuncs.com").await;
        let mut objects = Vec::new();
        for descriptor in [
            blob(),
            blob(),
            BlobDescriptor::new(blob().uri().to_owned(), 12, 0),
        ] {
            let object = io
                .create_temporary_presigned_blob(ROOT, &descriptor, VALIDITY, &[], BLOB, None, None)
                .await
                .unwrap();
            assert!(object
                .url
                .starts_with("https://bucket.oss-cn-shanghai.aliyuncs.com/data/_tmp_bloburl_"));
            objects.push(object);
        }
        assert_eq!(store.lock().unwrap().copies.len(), 2);
        assert!(store.lock().unwrap().prefix.is_empty());
        while let Some(object) = objects.pop() {
            object.close().await.unwrap();
            assert_eq!(store.lock().unwrap().objects.len(), objects.len());
        }
    }
}
