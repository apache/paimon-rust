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

use super::{Identifier, RESTToken, RESTTokenFileIO, RESTUtil, TOKEN_EXPIRATION_SAFE_TIME_MILLIS};
use crate::{Error, Result};
use opendal::Operator;
use opendal_service_oss::Oss;
use reqsign_aliyun_oss::Credential;
use reqsign_core::{time::Timestamp, Context, ProvideCredential};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

mod presign;

fn invalid(message: &str) -> Error {
    Error::ConfigInvalid {
        message: message.into(),
    }
}

fn field<'a>(token: &'a RESTToken, name: &str) -> Result<&'a str> {
    token
        .token
        .get(name)
        .filter(|v| !v.trim().is_empty())
        .map(String::as_str)
        .ok_or_else(|| invalid(&format!("Missing DLF token field {name}")))
}

struct Scope {
    region: String,
    endpoint: String,
}

impl Scope {
    fn new(token: &RESTToken) -> Result<Self> {
        let region = field(token, "fs.oss.region")?;
        let endpoint = field(token, "fs.oss.endpoint")?;
        let endpoint = endpoint
            .strip_prefix("https://")
            .unwrap_or(endpoint)
            .trim_end_matches('/');
        if !region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || (endpoint != format!("oss-{region}.aliyuncs.com")
                && endpoint != format!("oss-{region}-internal.aliyuncs.com"))
        {
            return Err(invalid("Expected a regional OSS HTTPS endpoint"));
        }
        Ok(Self {
            region: region.into(),
            endpoint: endpoint.into(),
        })
    }

    fn credential(&self, token: &RESTToken) -> Result<Credential> {
        let current = Self::new(token)?;
        if self.region != current.region || self.endpoint != current.endpoint {
            return Err(invalid("DLF token region or OSS endpoint changed"));
        }
        let expiry = Timestamp::from_millisecond(token.expire_at_millis)
            .map_err(|_| invalid("Invalid DLF token expiration"))?;
        let now = Timestamp::now();
        if expiry <= now {
            return Err(invalid("Expired DLF token"));
        }
        Ok(Credential {
            access_key_id: field(token, "fs.oss.accessKeyId")?.into(),
            access_key_secret: field(token, "fs.oss.accessKeySecret")?.into(),
            security_token: Some(field(token, "fs.oss.securityToken")?.into()),
            expires_in: Some(expiry),
        })
    }
}

struct TableCredentials {
    io: Arc<RESTTokenFileIO>,
    uuid: String,
    scope: Scope,
    cached: Mutex<RESTToken>,
}

impl std::fmt::Debug for TableCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TableCredentials")
    }
}

impl TableCredentials {
    async fn validate_identity(&self) -> Result<()> {
        let meta = self.io.api.get_table(&self.io.identifier).await?;
        if meta.id.as_deref() != Some(&self.uuid)
            || meta.path.as_deref() != Some(&self.io.path)
            || meta.is_external != Some(false)
        {
            return Err(invalid("Managed Object Table identity changed"));
        }
        Ok(())
    }

    // Cache the actual STS deadline. Presigned requests can outlive the
    // next scheduled refresh, but must never outlive the grant.
    async fn credential_for(&self, validity: Duration) -> Result<Credential> {
        let validity_ms =
            i64::try_from(validity.as_millis()).map_err(|_| invalid("Invalid presign duration"))?;
        let mut cached = self.cached.lock().await;
        if RESTTokenFileIO::expires_within(&cached, validity_ms) {
            let token = self.io.refresh_token().await?;
            self.io.validate_token_path(&token)?;
            self.validate_identity().await?;
            let credential = self.scope.credential(&token)?;
            *cached = token;
            return Ok(credential);
        }
        self.scope.credential(&cached)
    }
}

// REST messages may contain the entire response body. Preserve the typed
// error and status without forwarding those bytes to the signer's debug logs.
fn refresh_error(mut cause: Error) -> reqsign_core::Error {
    use crate::api::RestError;
    use reqsign_core::Error as SigningError;

    let error = match &mut cause {
        Error::RestApi { source } => {
            let status = match source {
                RestError::BadRequest { .. } => 400,
                RestError::NotAuthorized { .. } => 401,
                RestError::Forbidden { .. } => 403,
                RestError::NoSuchResource { .. } => 404,
                RestError::AlreadyExists { .. } => 409,
                RestError::ServiceFailure { .. } => 500,
                RestError::NotImplemented { .. } => 501,
                RestError::ServiceUnavailable { .. } => 503,
                RestError::Unexpected { code, .. } => *code,
            };
            let message = format!("DLF credential refresh failed (HTTP {status})");
            *source = RestError::from_error_response(crate::api::ErrorResponse::new(
                None,
                None,
                Some(message.clone()),
                Some(status),
            ));
            match status {
                401 | 403 => SigningError::permission_denied(message),
                _ => SigningError::unexpected(message),
            }
        }
        Error::ConfigInvalid { message } => {
            SigningError::config_invalid(format!("DLF credential refresh failed: {message}"))
        }
        _ => SigningError::unexpected("Failed to refresh DLF table credentials"),
    };
    error.with_source(cause)
}

impl ProvideCredential for TableCredentials {
    type Credential = Credential;

    async fn provide_credential(&self, _: &Context) -> reqsign_core::Result<Option<Credential>> {
        let credential = self
            .credential_for(Duration::ZERO)
            .await
            .map_err(refresh_error)?;
        Ok(Some(for_signer_cache(credential)))
    }
}

// Only the regular I/O signer needs an adjusted cache deadline.
fn for_signer_cache(mut credential: Credential) -> Credential {
    let expiry = credential.expires_in.expect("DLF grants always expire");
    let now = Timestamp::now();
    // reqsign subtracts 120s when deciding whether to reuse a credential.
    // Offset that margin so the cache follows FileIO's one-hour window.
    // Inside the window a fresh grant may sign this request only.
    const REQSIGN_MARGIN: Duration = Duration::from_secs(120);
    let refresh_at = expiry - Duration::from_millis(TOKEN_EXPIRATION_SAFE_TIME_MILLIS as u64);
    let local_expiry = expiry.min(refresh_at.max(now) + REQSIGN_MARGIN);
    credential.expires_in = Some(local_expiry);
    credential
}

impl RESTTokenFileIO {
    fn validate_token_path(&self, token: &RESTToken) -> Result<()> {
        if token
            .token
            .get("fs.oss.table.path")
            .is_some_and(|path| path != &self.path)
        {
            return Err(invalid("DLF token path does not match the Object Table"));
        }
        Ok(())
    }

    pub(crate) async fn object_operator(
        self: &Arc<Self>,
        id: &Identifier,
        location: &str,
        uuid: &str,
    ) -> Result<Operator> {
        if id != &self.identifier || location != self.path {
            return Err(invalid("Object Table does not match REST token scope"));
        }
        let (bucket, root) = location
            .strip_prefix("oss://")
            .and_then(|s| s.split_once('/'))
            .filter(|(bucket, root)| !bucket.is_empty() && !root.trim_matches('/').is_empty())
            .ok_or_else(|| invalid("Expected an OSS bucket and table prefix"))?;
        crate::io::validate_object_path(location, root)?;
        if root.split('/').any(|part| part == "..") {
            return Err(invalid("Invalid Object Table root"));
        }
        let token = self
            .state
            .read()
            .await
            .as_ref()
            .map(|s| s.token.clone())
            .ok_or_else(|| invalid("Missing REST table token"))?;
        self.validate_token_path(&token)?;
        let scope = Scope::new(&token)?;
        if !RESTTokenFileIO::expires_within(&token, 0) {
            scope.credential(&token)?;
        }
        let config = crate::io::storage_oss::oss_config_parse(RESTUtil::merge(
            Some(self.catalog_options.to_map()),
            Some(&token.token),
        ))?;
        let builder = Oss::default()
            .bucket(bucket)
            .root(root)
            .endpoint(&format!("https://{}", scope.endpoint));
        let provider = Arc::new(TableCredentials {
            io: self.clone(),
            uuid: uuid.into(),
            scope,
            cached: Mutex::new(token),
        });
        // The name-based FileIO may have refreshed its cache after table recreation.
        // Check the original UUID after capturing the grant, just as on renewal.
        provider.validate_identity().await?;
        // Replace the default chain so missing table grants cannot fall back to host credentials.
        let operator = Operator::new(builder.credential_provider(provider.clone()))?
            .layer(presign::PresignLayer(provider));
        Ok(config.configure_operator(operator))
    }
}

#[cfg(test)]
mod tests;
