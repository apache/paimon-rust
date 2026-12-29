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

//! DLF signing and STS endpoint resolution.

use regex::Regex;

use super::dlf_signer::{DLFDefaultSigner, DLFOpenApiSigner};
use crate::{CatalogOptions, Error, Options};

pub(super) struct DLFEndpointResolver;

impl DLFEndpointResolver {
    /// Region pattern for parsing from URI.
    const REGION_PATTERN: &'static str = r"(?:pre-)?([a-z]+-[a-z]+(?:-\d+)?)";

    /// Read the region and VPC flag from a standard DLF hostname. Only the
    /// hostname determines the network, even when the catalog URI has a path.
    fn parse_endpoint(uri: &str) -> Option<(String, bool)> {
        let url = if uri.contains("://") {
            url::Url::parse(uri)
        } else {
            url::Url::parse(&format!("https://{uri}"))
        }
        .ok()?;
        let host = url.host_str()?.trim_end_matches('.');
        if let Some(endpoint) = Self::regional_endpoint(host) {
            return Some(endpoint);
        }
        // Keep region discovery for custom hosts, without interpreting a path
        // or query string as a region or VPC marker.
        let re = Regex::new(Self::REGION_PATTERN).ok()?;
        let region = re.captures(host)?.get(1)?.as_str();
        Some((region.to_owned(), false))
    }

    fn regional_endpoint(host: &str) -> Option<(String, bool)> {
        let host = host.strip_suffix(".aliyuncs.com")?;
        let (first, second) = host.split_once('.')?;
        let (region, vpc) = match (first, second) {
            ("dlf-vpc" | "dlfnext-vpc", region) => (region, true),
            ("dlf" | "dlfnext", region) => (region, false),
            (label, "dlf") => match label.strip_suffix("-vpc") {
                Some(region) => (region, true),
                None => (label, false),
            },
            _ => return None,
        };
        let region = region.strip_prefix("pre-").unwrap_or(region);
        if !region.contains('-') || region.contains('.') {
            return None;
        }
        Some((region.to_owned(), vpc))
    }

    /// Parse region from DLF endpoint URI.
    pub(super) fn parse_region_from_uri(uri: Option<&str>) -> Option<String> {
        Self::parse_endpoint(uri?).map(|(region, _)| region)
    }

    /// Resolve the signing region and the default STS network together. A
    /// region override does not change whether the DLF host uses a VPC.
    pub(super) fn resolve_region(options: &Options) -> crate::Result<(String, bool)> {
        let endpoint = options
            .get(CatalogOptions::URI)
            .and_then(|uri| Self::parse_endpoint(uri));
        let vpc = matches!(endpoint, Some((_, true)));
        let region = options
            .get(CatalogOptions::DLF_REGION)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .or_else(|| endpoint.map(|(region, _)| region))
            .ok_or_else(|| Error::ConfigInvalid {
                message: "Set dlf.region or use a standard DLF endpoint URI".into(),
            })?;
        Ok((region, vpc))
    }

    /// Parse signing algorithm from URI.
    ///
    /// Returns "openapi" for public endpoints (dlfnext in host),
    /// otherwise returns "default".
    pub(super) fn parse_signing_algo_from_uri(uri: Option<&str>) -> &'static str {
        if let Some(uri) = uri {
            let host = uri.to_lowercase();
            let host = host
                .strip_prefix("http://")
                .unwrap_or(host.strip_prefix("https://").unwrap_or(&host));
            let host = host.split('/').next().unwrap_or("");
            let host = host.split(':').next().unwrap_or("");

            if host.starts_with("dlfnext") {
                return DLFOpenApiSigner::IDENTIFIER;
            }
        }
        DLFDefaultSigner::IDENTIFIER
    }

    // Never send a signed request or an ECS security token to an arbitrary URL.
    #[cfg(feature = "storage-oss")]
    pub(super) fn sts_host(opts: &Options) -> crate::Result<String> {
        let host = if let Some(endpoint) = opts.get(CatalogOptions::DLF_STS_ENDPOINT) {
            let endpoint = endpoint.trim().to_ascii_lowercase();
            let endpoint = endpoint.strip_prefix("https://").unwrap_or(&endpoint);
            endpoint.strip_suffix('/').unwrap_or(endpoint).to_owned()
        } else {
            let (region, vpc) = Self::resolve_region(opts)?;
            let service = if vpc { "sts-vpc" } else { "sts" };
            format!("{service}.{region}.aliyuncs.com")
        };
        if !Regex::new(r"^sts(?:-vpc)?\.[a-z0-9]+(?:-[a-z0-9]+)+\.aliyuncs\.com$")
            .unwrap()
            .is_match(&host)
        {
            let message = if opts.contains(CatalogOptions::DLF_STS_ENDPOINT) {
                "Expected a regional or VPC Alibaba Cloud HTTPS host for dlf.sts-endpoint"
            } else {
                "Cannot infer an STS endpoint from the DLF region. Check dlf.region or the DLF URI"
            };
            return Err(Error::ConfigInvalid {
                message: message.into(),
            });
        }
        Ok(host)
    }
}

#[cfg(all(test, feature = "storage-oss"))]
mod tests {
    use super::*;
    use crate::CatalogOptions as Opt;

    fn options() -> Options {
        let mut opts = Options::new();
        opts.set(Opt::URI, "https://cn-hangzhou-vpc.dlf.aliyuncs.com");
        opts
    }

    #[test]
    fn normalize_region_and_sts_host_without_allowing_paths() {
        let mut opts = options();
        for region in ["", "  ", " cn-hangzhou "] {
            opts.set(Opt::DLF_REGION, region);
            assert_eq!(
                DLFEndpointResolver::resolve_region(&opts).unwrap(),
                ("cn-hangzhou".into(), true)
            );
            assert_eq!(
                DLFEndpointResolver::sts_host(&opts).unwrap(),
                "sts-vpc.cn-hangzhou.aliyuncs.com"
            );
        }
        opts.set(Opt::DLF_REGION, "invalid");
        assert!(DLFEndpointResolver::sts_host(&opts)
            .unwrap_err()
            .to_string()
            .contains("dlf.region"));
        opts.set(Opt::DLF_REGION, "cn-hangzhou");
        for endpoint in [
            " HTTPS://STS-VPC.CN-BEIJING.ALIYUNCS.COM/ ",
            "sts-vpc.cn-beijing.aliyuncs.com/",
        ] {
            opts.set(Opt::DLF_STS_ENDPOINT, endpoint);
            assert_eq!(
                DLFEndpointResolver::sts_host(&opts).unwrap(),
                "sts-vpc.cn-beijing.aliyuncs.com"
            );
        }
        for suffix in ["//", "/foo", "/../", "?query", "#fragment", ":443"] {
            opts.set(
                Opt::DLF_STS_ENDPOINT,
                format!("https://sts.cn-beijing.aliyuncs.com{suffix}"),
            );
            assert!(DLFEndpointResolver::sts_host(&opts).is_err());
        }
    }

    #[test]
    fn infer_sts_network_from_dlf_hostname() {
        let mut opts = options();
        for (uri, expected) in [
            (
                "https://cn-hangzhou-vpc.dlf.aliyuncs.com",
                "sts-vpc.cn-hangzhou.aliyuncs.com",
            ),
            (
                "https://cn-hangzhou.dlf.aliyuncs.com",
                "sts.cn-hangzhou.aliyuncs.com",
            ),
            (
                "https://dlfnext.cn-beijing.aliyuncs.com",
                "sts.cn-beijing.aliyuncs.com",
            ),
            (
                "https://DLFNEXT-VPC.AP-SOUTHEAST-1.ALIYUNCS.COM:443/paimon",
                "sts-vpc.ap-southeast-1.aliyuncs.com",
            ),
            (
                "https://ap-southeast-1-vpc.dlf.aliyuncs.com:8443/path",
                "sts-vpc.ap-southeast-1.aliyuncs.com",
            ),
            (
                "https://dlf.cn-shanghai.aliyuncs.com/?target=cn-shanghai-vpc.dlf.aliyuncs.com",
                "sts.cn-shanghai.aliyuncs.com",
            ),
        ] {
            opts.set(Opt::URI, uri);
            assert_eq!(
                DLFEndpointResolver::sts_host(&opts).unwrap(),
                expected,
                "{uri}"
            );
            let region = DLFEndpointResolver::parse_region_from_uri(Some(uri)).unwrap();
            assert_eq!(region, expected.split('.').nth(1).unwrap());
        }

        opts.set(
            Opt::URI,
            "https://proxy.internal/cn-hangzhou-vpc.dlf.aliyuncs.com",
        );
        assert!(DLFEndpointResolver::sts_host(&opts).is_err());
        opts.set(Opt::DLF_REGION, "cn-beijing");
        for uri in [
            "https://proxy.internal/cn-hangzhou-vpc.dlf.aliyuncs.com",
            "https://cn-hangzhou-vpc.dlf.aliyuncs.com.example.org",
            "https://my-vpc.example.org",
        ] {
            opts.set(Opt::URI, uri);
            assert_eq!(
                DLFEndpointResolver::sts_host(&opts).unwrap(),
                "sts.cn-beijing.aliyuncs.com"
            );
        }
    }

    #[test]
    fn explicit_sts_endpoint_overrides_network_and_region() {
        let mut opts = options();
        opts.set(Opt::DLF_REGION, "cn-beijing");
        assert_eq!(
            DLFEndpointResolver::sts_host(&opts).unwrap(),
            "sts-vpc.cn-beijing.aliyuncs.com"
        );
        opts.set(
            Opt::DLF_STS_ENDPOINT,
            "https://sts.cn-shanghai.aliyuncs.com",
        );
        assert_eq!(
            DLFEndpointResolver::sts_host(&opts).unwrap(),
            "sts.cn-shanghai.aliyuncs.com"
        );
        opts.set(Opt::URI, "https://dlfnext.cn-beijing.aliyuncs.com");
        opts.set(Opt::DLF_STS_ENDPOINT, "sts-vpc.cn-hangzhou.aliyuncs.com");
        assert_eq!(
            DLFEndpointResolver::sts_host(&opts).unwrap(),
            "sts-vpc.cn-hangzhou.aliyuncs.com"
        );
        opts.set(Opt::DLF_STS_ENDPOINT, "http://sts.cn-beijing.aliyuncs.com");
        assert!(DLFEndpointResolver::sts_host(&opts).is_err());
    }
}
