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

//! Assume a RAM role without routing DLF requests through the OSS signer.

#[cfg(test)]
mod tests;
mod transport;

use async_trait::async_trait;
use regex::Regex;
use reqsign_aliyun_oss::{
    AssumeRoleCredentialProvider, EcsRamRoleCredentialProvider, StaticCredentialProvider,
};
use reqsign_core::{Context, ProvideCredential};

use self::transport::{exchange_error, RoleTransport};
use super::dlf_endpoint::DLFEndpointResolver;
use super::{DLFAuthProviderFactory, DLFToken, DLFTokenLoader, DLFTokenRefreshPolicy};
use crate::{CatalogOptions as Opt, Error, Options, Result};

fn invalid(message: &str) -> Error {
    Error::ConfigInvalid {
        message: message.into(),
    }
}

fn required<'a>(opts: &'a Options, key: &str) -> Result<&'a str> {
    opts.get(key)
        .map(String::as_str)
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| invalid(&format!("Missing {key} for DLF AssumeRole")))
}

/// Acquires one role session. The DLF authentication provider owns renewal.
pub struct DLFAssumeRoleTokenLoader {
    provider: AssumeRoleCredentialProvider,
    context: Context,
}

impl DLFAssumeRoleTokenLoader {
    /// Construct a loader from an explicit DLF AssumeRole configuration.
    /// Direct callers can omit `token.provider`. STS and IMDS requests bypass proxies.
    pub fn from_options(opts: &Options) -> Result<Self> {
        if !DLFAuthProviderFactory::uses_assume_role(opts) {
            return Err(invalid("Expected dlf.token-loader=assume_role"));
        }
        DLFAuthProviderFactory::validate_options(opts)?;
        let provider = Self::provider(opts)?;
        // No ambient environment or file providers. Only the selected source is used.
        let context = Context::new().with_http_send(RoleTransport::new()?);
        Ok(Self { provider, context })
    }

    fn provider(opts: &Options) -> Result<AssumeRoleCredentialProvider> {
        let arn = required(opts, Opt::DLF_ROLE_ARN)?;
        if !Regex::new(r"^acs:ram::[0-9]+:role/[A-Za-z0-9.-]{1,64}$")
            .unwrap()
            .is_match(arn)
        {
            return Err(invalid("Invalid RAM role ARN in dlf.role-arn"));
        }
        for key in DLFAuthProviderFactory::INCOMPATIBLE_ROLE_OPTIONS {
            if opts.contains(key) {
                return Err(invalid(&format!(
                    "{key} is incompatible with DLF AssumeRole"
                )));
            }
        }
        let name = opts
            .get(Opt::DLF_ROLE_SESSION_NAME)
            .cloned()
            .unwrap_or_else(|| format!("paimon-{}", uuid::Uuid::new_v4()));
        if !Regex::new(r"^[A-Za-z0-9.@_-]{2,64}$")
            .unwrap()
            .is_match(&name)
        {
            return Err(invalid("Invalid dlf.role-session-name"));
        }
        let mut provider = AssumeRoleCredentialProvider::new()
            .with_role_arn(arn)
            .with_role_session_name(name)
            .with_sts_endpoint(DLFEndpointResolver::sts_host(opts)?);
        if let Some(id) = opts.get(Opt::DLF_EXTERNAL_ID) {
            if !Regex::new(r"^[a-zA-Z0-9_+=,.@:/-]{2,1224}$")
                .unwrap()
                .is_match(id)
            {
                return Err(invalid("Invalid dlf.external-id"));
            }
            provider = provider.with_external_id(id);
        }
        // Presence of either option commits to an AccessKey pair. A missing
        // or blank value must never fall back to the host's instance role.
        if opts.contains(Opt::DLF_ACCESS_KEY_ID) || opts.contains(Opt::DLF_ACCESS_KEY_SECRET) {
            let id = required(opts, Opt::DLF_ACCESS_KEY_ID)?;
            let secret = required(opts, Opt::DLF_ACCESS_KEY_SECRET)?;
            if opts.contains(Opt::DLF_TOKEN_ECS_ROLE_NAME) {
                return Err(invalid(
                    "Cannot combine dlf.token-ecs-role-name with inline AccessKeys",
                ));
            }
            return Ok(provider.with_base_provider(StaticCredentialProvider::new(id, secret)));
        }

        let mut ecs = EcsRamRoleCredentialProvider::new().with_disable_imdsv1(true);
        if let Some(role) = opts.get(Opt::DLF_TOKEN_ECS_ROLE_NAME) {
            if !Regex::new(r"^[A-Za-z0-9.-]{1,64}$").unwrap().is_match(role) {
                return Err(invalid("Invalid dlf.token-ecs-role-name"));
            }
            ecs = ecs.with_role_name(role);
        }
        Ok(provider.with_base_provider(ecs))
    }
}

#[async_trait]
impl DLFTokenLoader for DLFAssumeRoleTokenLoader {
    fn description(&self) -> &str {
        "DLF AssumeRole"
    }
    fn refresh_policy(&self) -> DLFTokenRefreshPolicy {
        DLFTokenRefreshPolicy::AssumeRole
    }

    async fn load_token(&self) -> Result<DLFToken> {
        let cred = self
            .provider
            .provide_credential(&self.context)
            .await
            .map_err(exchange_error)?;
        role_token(cred)
    }
}

fn role_token(cred: Option<reqsign_aliyun_oss::Credential>) -> Result<DLFToken> {
    let cred = cred.ok_or_else(|| Error::UnexpectedError {
        message: "DLF AssumeRole source credentials unavailable".into(),
        source: None,
    })?;
    if cred.access_key_id.trim().is_empty()
        || cred.access_key_secret.trim().is_empty()
        || cred
            .security_token
            .as_ref()
            .is_none_or(|s| s.trim().is_empty())
    {
        return Err(Error::DataInvalid {
            message: "Incomplete DLF AssumeRole credentials".into(),
            source: None,
        });
    }
    let expiry = cred.expires_in.ok_or_else(|| Error::DataInvalid {
        message: "Missing DLF AssumeRole expiration".into(),
        source: None,
    })?;
    Ok(DLFToken::new(
        cred.access_key_id,
        cred.access_key_secret,
        cred.security_token,
        Some(expiry.as_second() * 1000 + i64::from(expiry.subsec_nanosecond()) / 1_000_000),
        None,
    ))
}
