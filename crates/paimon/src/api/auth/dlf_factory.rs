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

//! DLF provider configuration and construction.

use super::dlf_endpoint::DLFEndpointResolver;
use super::dlf_provider::DLFTokenLoaderFactory;
use super::dlf_signer::DLFDefaultSigner;
use super::{AuthProvider, DLFAuthProvider, DLFToken};
use crate::{CatalogOptions, Error, Options};

/// Factory for creating DLF authentication providers.
pub struct DLFAuthProviderFactory;

impl DLFAuthProviderFactory {
    const ROLE_OPTIONS: [&'static str; 4] = [
        CatalogOptions::DLF_ROLE_ARN,
        CatalogOptions::DLF_ROLE_SESSION_NAME,
        CatalogOptions::DLF_EXTERNAL_ID,
        CatalogOptions::DLF_STS_ENDPOINT,
    ];

    pub(super) const INCOMPATIBLE_ROLE_OPTIONS: [&'static str; 8] = [
        CatalogOptions::DLF_ACCESS_SECURITY_TOKEN,
        CatalogOptions::DLF_TOKEN_PATH,
        CatalogOptions::DLF_TOKEN_ECS_METADATA_URL,
        // Never silently switch a previously configured identity to ECS.
        "dlf.source-provider",
        "dlf.duration-seconds",
        "dlf.role-session-duration",
        "dlf.policy",
        "dlf.session-policy",
    ];

    // DLF storage and access-tracking settings remain server-configurable.
    pub(super) fn is_auth_option(key: &str) -> bool {
        Self::ROLE_OPTIONS.contains(&key)
            || Self::INCOMPATIBLE_ROLE_OPTIONS.contains(&key)
            || matches!(
                key,
                CatalogOptions::DLF_REGION
                    | CatalogOptions::DLF_SIGNING_ALGORITHM
                    | CatalogOptions::DLF_TOKEN_LOADER
                    | CatalogOptions::DLF_TOKEN_ECS_ROLE_NAME
                    | CatalogOptions::DLF_ACCESS_KEY_ID
                    | CatalogOptions::DLF_ACCESS_KEY_SECRET
            )
    }

    pub(super) fn is_role_setting(key: &str, value: Option<&str>) -> bool {
        Self::ROLE_OPTIONS.contains(&key)
            || (key == CatalogOptions::DLF_TOKEN_LOADER && value == Some("assume_role"))
    }

    pub(super) fn uses_assume_role(options: &Options) -> bool {
        options
            .get(CatalogOptions::DLF_TOKEN_LOADER)
            .is_some_and(|v| v == "assume_role")
    }

    pub(super) fn validate_options(options: &Options) -> crate::Result<()> {
        let enabled = Self::uses_assume_role(options);
        let has_settings = Self::ROLE_OPTIONS.iter().any(|k| options.contains(k));
        if has_settings && !enabled {
            return Err(Error::ConfigInvalid {
                message: "DLF role options require dlf.token-loader=assume_role".into(),
            });
        }
        // Direct DLF entry points already select the provider. The generic
        // dispatcher still requires an explicit token.provider.
        if enabled
            && options
                .get(CatalogOptions::TOKEN_PROVIDER)
                .is_some_and(|provider| provider != "dlf")
        {
            return Err(Error::ConfigInvalid {
                message: "DLF AssumeRole requires token.provider=dlf".into(),
            });
        }
        Ok(())
    }

    /// Parse the signing region from a DLF endpoint URI.
    pub fn parse_region_from_uri(uri: Option<&str>) -> Option<String> {
        DLFEndpointResolver::parse_region_from_uri(uri)
    }

    /// Select the DLF signing algorithm for a catalog URI.
    pub fn parse_signing_algo_from_uri(uri: Option<&str>) -> &'static str {
        DLFEndpointResolver::parse_signing_algo_from_uri(uri)
    }

    /// Create a DLF authentication provider from options.
    ///
    /// # Arguments
    /// * `options` - The configuration options.
    ///
    /// # Returns
    /// A boxed AuthProvider trait object.
    ///
    /// # Errors
    /// Returns an error if required configuration is missing.
    pub fn create_provider(options: &Options) -> Result<Box<dyn AuthProvider>, Error> {
        let uri = options
            .get(CatalogOptions::URI)
            .ok_or_else(|| Error::ConfigInvalid {
                message: "URI is required for DLF authentication".to_string(),
            })?
            .clone();

        let (region, _) = DLFEndpointResolver::resolve_region(options)?;

        // Get signing algorithm from options, or auto-detect from URI
        let signing_algorithm = options
            .get(CatalogOptions::DLF_SIGNING_ALGORITHM)
            .map(|s| s.as_str())
            .filter(|s| *s != DLFDefaultSigner::IDENTIFIER)
            .unwrap_or_else(|| Self::parse_signing_algo_from_uri(Some(&uri)))
            .to_string();

        let token_loader = DLFTokenLoaderFactory::create_token_loader(options)?;
        let token = token_loader
            .is_none()
            .then(|| DLFToken::from_options(options))
            .flatten();
        let dlf_provider =
            DLFAuthProvider::new(uri, region, signing_algorithm, token, token_loader)?;

        Ok(Box::new(dlf_provider))
    }
}

#[cfg(test)]
mod tests {
    use super::super::dlf_signer::DLFOpenApiSigner;
    use super::*;

    #[test]
    fn role_settings_are_client_owned_even_without_a_loader() {
        for key in DLFAuthProviderFactory::ROLE_OPTIONS {
            assert!(DLFAuthProviderFactory::is_auth_option(key));
            let mut options = Options::new();
            options.set(key, "value");
            assert!(DLFAuthProviderFactory::validate_options(&options).is_err());
        }
        assert!(!DLFAuthProviderFactory::is_auth_option(
            CatalogOptions::DLF_OSS_ENDPOINT
        ));
    }

    #[test]
    fn test_parse_region_from_uri() {
        let region = DLFAuthProviderFactory::parse_region_from_uri(Some(
            "http://cn-hangzhou-vpc.dlf.aliyuncs.com",
        ));
        assert_eq!(region, Some("cn-hangzhou".to_string()));
    }

    #[test]
    fn test_parse_signing_algo_from_uri() {
        let algo = DLFAuthProviderFactory::parse_signing_algo_from_uri(Some(
            "http://dlfnext.cn-hangzhou.aliyuncs.com",
        ));
        assert_eq!(algo, DLFOpenApiSigner::IDENTIFIER);

        let algo = DLFAuthProviderFactory::parse_signing_algo_from_uri(Some(
            "http://cn-hangzhou-vpc.dlf.aliyuncs.com",
        ));
        assert_eq!(algo, DLFDefaultSigner::IDENTIFIER);
    }

    #[test]
    fn test_parse_signing_algo_from_uri_defaults_when_missing() {
        let algo = DLFAuthProviderFactory::parse_signing_algo_from_uri(None);
        assert_eq!(algo, DLFDefaultSigner::IDENTIFIER);
    }
}
