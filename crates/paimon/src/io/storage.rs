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

use std::borrow::Cow;
use std::collections::HashMap;
#[cfg(any(
    all(windows, feature = "storage-fs"),
    feature = "storage-azdls",
    feature = "storage-cos",
    feature = "storage-gcs",
    feature = "storage-oss",
    feature = "storage-obs",
    feature = "storage-s3",
    feature = "storage-hdfs"
))]
use std::sync::Mutex;
#[cfg(any(
    all(windows, feature = "storage-fs"),
    feature = "storage-azdls",
    feature = "storage-cos",
    feature = "storage-gcs",
    feature = "storage-oss",
    feature = "storage-obs",
    feature = "storage-s3"
))]
use std::sync::MutexGuard;

#[cfg(feature = "storage-s3")]
use super::storage_s3::S3StorageConfig;
#[cfg(feature = "storage-azdls")]
use super::AzdlsStorageConfig;
#[cfg(feature = "storage-jindo")]
use super::JindoStorageConfig;
#[cfg(feature = "storage-oss-cpp")]
use super::OssCppStorageConfig;
#[cfg(feature = "storage-oss")]
use super::OssStorageConfig;
use opendal::Operator;
#[cfg(feature = "storage-cos")]
use opendal_service_cos::CosConfig;
#[cfg(feature = "storage-gcs")]
use opendal_service_gcs::GcsConfig;
#[cfg(feature = "storage-hdfs")]
use opendal_service_hdfs_native::HdfsNativeConfig;
#[cfg(feature = "storage-obs")]
use opendal_service_obs::ObsConfig;
#[cfg(any(
    feature = "storage-cos",
    feature = "storage-gcs",
    feature = "storage-oss",
    feature = "storage-obs",
    feature = "storage-s3"
))]
use url::Url;

use crate::error;

use super::FileIOBuilder;

/// Match only the authority of a localhost file URI. Keep the raw path so
/// partition escapes such as `%2F` stay literal when reading and listing.
pub(crate) fn localhost_file_uri_path(uri: &str) -> Option<&str> {
    let rest = uri.strip_prefix("file://")?;
    let (host, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    if !host.eq_ignore_ascii_case("localhost") {
        return None;
    }
    Some(if path.is_empty() { "/" } else { path })
}

/// The storage carries all supported storage services in paimon
#[derive(Debug)]
pub enum Storage {
    #[cfg(feature = "storage-oss-cpp")]
    OssCpp {
        config: Box<OssCppStorageConfig>,
        operators: Mutex<HashMap<String, Operator>>,
    },
    /// A caller-provided opendal operator, explicitly scoped to filesystem semantics
    /// (see `FileIOBuilder::with_fs_operator`).
    CustomFs { op: Operator },
    #[cfg(feature = "storage-memory")]
    Memory { op: Operator },
    #[cfg(feature = "storage-fs")]
    LocalFs {
        op: Operator,
        #[cfg(windows)]
        drive_operators: Mutex<HashMap<String, Operator>>,
    },
    #[cfg(feature = "storage-oss")]
    Oss {
        config: Box<OssStorageConfig>,
        operators: Mutex<HashMap<String, Operator>>,
    },
    #[cfg(feature = "storage-jindo")]
    Jindo {
        config: Box<JindoStorageConfig>,
        operators: Mutex<HashMap<String, Operator>>,
    },
    #[cfg(feature = "storage-s3")]
    S3 {
        config: Box<S3StorageConfig>,
        operators: Mutex<HashMap<String, Operator>>,
    },
    #[cfg(feature = "storage-cos")]
    Cos {
        config: Box<CosConfig>,
        user_agent: String,
        operators: Mutex<HashMap<String, Operator>>,
    },
    #[cfg(feature = "storage-azdls")]
    Azdls {
        config: Box<AzdlsStorageConfig>,
        user_agent: String,
        operators: Mutex<HashMap<String, Operator>>,
    },
    #[cfg(feature = "storage-obs")]
    Obs {
        config: Box<ObsConfig>,
        user_agent: String,
        operators: Mutex<HashMap<String, Operator>>,
    },
    #[cfg(feature = "storage-gcs")]
    Gcs {
        config: Box<GcsConfig>,
        user_agent: String,
        operators: Mutex<HashMap<String, Operator>>,
    },
    #[cfg(feature = "storage-hdfs")]
    Hdfs {
        config: Box<HdfsNativeConfig>,
        op: Mutex<Option<Operator>>,
    },
}

impl Storage {
    #[cfg(test)]
    pub(crate) fn build(file_io_builder: FileIOBuilder) -> crate::Result<Self> {
        Self::build_with_http_governance(file_io_builder).map(|(storage, _)| storage)
    }

    pub(crate) fn build_with_http_governance(
        file_io_builder: FileIOBuilder,
    ) -> crate::Result<(Self, super::HttpGovernanceConfig)> {
        let (scheme_str, props, operator) = file_io_builder.into_parts();
        if let Some(op) = operator {
            return Ok((
                Self::CustomFs { op },
                super::HttpGovernanceConfig::default(),
            ));
        }
        let scheme = scheme_str.to_ascii_lowercase();
        match scheme.as_str() {
            #[cfg(feature = "storage-memory")]
            "memory" => Ok((
                Self::Memory {
                    op: super::memory_config_build()?,
                },
                super::HttpGovernanceConfig::default(),
            )),
            #[cfg(feature = "storage-fs")]
            "file" | "fs" | "" => Ok((
                Self::LocalFs {
                    op: super::fs_config_build()?,
                    #[cfg(windows)]
                    drive_operators: Mutex::new(HashMap::new()),
                },
                super::HttpGovernanceConfig::default(),
            )),
            #[cfg(feature = "storage-oss")]
            "oss" => {
                if props
                    .get("fs.oss.impl")
                    .is_some_and(|v| v.eq_ignore_ascii_case("cpp"))
                {
                    #[cfg(feature = "storage-oss-cpp")]
                    return Ok((
                        Self::OssCpp {
                            config: Box::new(super::oss_cpp_config_parse(props)?),
                            operators: Mutex::new(HashMap::new()),
                        },
                        super::HttpGovernanceConfig::default(),
                    ));
                    #[cfg(not(feature = "storage-oss-cpp"))]
                    return Err(error::Error::IoUnsupported {
                        message: "OSS C++ SDK requires the storage-oss-cpp feature".to_string(),
                    });
                }
                #[cfg(feature = "storage-jindo")]
                if super::use_jindo(&props)? {
                    let config = super::jindo_config_parse(props)?;
                    return Ok((
                        Self::Jindo {
                            config: Box::new(config),
                            operators: Mutex::new(HashMap::new()),
                        },
                        super::HttpGovernanceConfig::default(),
                    ));
                }
                #[cfg(not(feature = "storage-jindo"))]
                if props
                    .get("fs.oss.impl")
                    .is_some_and(|value| value.eq_ignore_ascii_case("jindo"))
                {
                    return Err(error::Error::IoUnsupported {
                        message: "Jindo requires the storage-jindo feature".to_string(),
                    });
                }
                let config = super::oss_config_parse(props)?;
                Ok((
                    Self::Oss {
                        config: Box::new(config),
                        operators: Mutex::new(HashMap::new()),
                    },
                    super::HttpGovernanceConfig::default(),
                ))
            }
            #[cfg(feature = "storage-s3")]
            "s3" | "s3a" => {
                let config = super::s3_config_parse(props)?;
                Ok((
                    Self::S3 {
                        config: Box::new(config),
                        operators: Mutex::new(HashMap::new()),
                    },
                    super::HttpGovernanceConfig::default(),
                ))
            }
            #[cfg(feature = "storage-cos")]
            "cos" | "cosn" => {
                let user_agent = super::user_agent::storage_user_agent(&props);
                let governance = super::HttpGovernanceConfig::from_props(&props)?;
                let config = super::cos_config_parse(props)?;
                Ok((
                    Self::Cos {
                        config: Box::new(config),
                        user_agent,
                        operators: Mutex::new(HashMap::new()),
                    },
                    governance,
                ))
            }
            #[cfg(feature = "storage-azdls")]
            "abfs" | "abfss" | "az" | "azdfs" | "azdls" | "azure" => {
                let user_agent = super::user_agent::storage_user_agent(&props);
                let governance = super::HttpGovernanceConfig::from_props(&props)?;
                let config = super::azdls_config_parse(props)?;
                Ok((
                    Self::Azdls {
                        config: Box::new(config),
                        user_agent,
                        operators: Mutex::new(HashMap::new()),
                    },
                    governance,
                ))
            }
            #[cfg(feature = "storage-obs")]
            "obs" => {
                let user_agent = super::user_agent::storage_user_agent(&props);
                let governance = super::HttpGovernanceConfig::from_props(&props)?;
                let config = super::obs_config_parse(props)?;
                Ok((
                    Self::Obs {
                        config: Box::new(config),
                        user_agent,
                        operators: Mutex::new(HashMap::new()),
                    },
                    governance,
                ))
            }
            #[cfg(feature = "storage-gcs")]
            "gcs" | "gs" => {
                let user_agent = super::user_agent::storage_user_agent(&props);
                let governance = super::HttpGovernanceConfig::from_props(&props)?;
                let config = super::gcs_config_parse(props)?;
                Ok((
                    Self::Gcs {
                        config: Box::new(config),
                        user_agent,
                        operators: Mutex::new(HashMap::new()),
                    },
                    governance,
                ))
            }
            #[cfg(feature = "storage-hdfs")]
            "hdfs" | "hdfs-native" | "hdfs_native" => {
                let config = super::hdfs_config_parse(props)?;
                Ok((
                    Self::Hdfs {
                        config: Box::new(config),
                        op: Mutex::new(None),
                    },
                    super::HttpGovernanceConfig::default(),
                ))
            }
            _ => Err(error::Error::IoUnsupported {
                message: "Unsupported storage feature".to_string(),
            }),
        }
    }

    pub(crate) fn create_for_file_stat_with_governance<'a>(
        &self,
        path: &'a str,
        governance: &super::HttpGovernanceConfig,
    ) -> crate::Result<(Operator, Cow<'a, str>)> {
        #[cfg(feature = "storage-jindo")]
        if let Self::Jindo { config, operators } = self {
            let (bucket, relative_path) =
                Self::bucket_and_relative_path(path, "Jindo OSS", &["oss"])?;
            // A separate operator preserves filesystem stat and directory probing.
            let key = format!("file-only:{bucket}");
            let op = Self::cached_operator(operators, "Jindo OSS file", &key, || {
                super::jindo_file_config_build(config, &bucket)
            })?;
            return Ok((op, Cow::Borrowed(relative_path)));
        }
        self.create_with_governance(path, governance)
    }

    #[cfg(test)]
    pub(crate) fn create<'a>(&self, path: &'a str) -> crate::Result<(Operator, Cow<'a, str>)> {
        self.create_with_governance(path, &super::HttpGovernanceConfig::default())
    }

    pub(crate) fn create_with_governance<'a>(
        &self,
        path: &'a str,
        _governance: &super::HttpGovernanceConfig,
    ) -> crate::Result<(Operator, Cow<'a, str>)> {
        match self {
            Storage::CustomFs { op } => {
                // The custom operator is a *filesystem* operator: paths resolve with the
                // local-filesystem rules below. A scheme'd path would be silently mangled by
                // those rules (`s3://bucket/a` → `3://bucket/a`), so reject it instead —
                // object-store operators need the bucket/scheme resolution the built-in
                // backends perform, which this hook deliberately does not reimplement.
                if !path.starts_with("file:/") && path.contains("://") {
                    return Err(error::Error::ConfigInvalid {
                        message: format!(
                            "the custom operator is a filesystem operator and cannot resolve \
                             the scheme'd path: {path}"
                        ),
                    });
                }
                Ok((op.clone(), Self::fs_relative_path(path)?))
            }
            #[cfg(feature = "storage-memory")]
            Storage::Memory { op } => {
                Ok((op.clone(), Cow::Borrowed(Self::memory_relative_path(path)?)))
            }
            #[cfg(feature = "storage-fs")]
            Storage::LocalFs {
                op,
                #[cfg(windows)]
                drive_operators,
            } => {
                let relative = Self::fs_relative_path(path)?;
                #[cfg(windows)]
                if super::looks_like_windows_drive_path(&relative) {
                    // Joining a drive-qualified path replaces OpenDAL's canonical
                    // root, losing its Windows verbatim prefix. Keep the operator
                    // rooted at the drive and pass only the path within that drive.
                    let drive = relative[..2].to_ascii_uppercase();
                    let op = Self::cached_operator(drive_operators, "filesystem", &drive, || {
                        super::fs_config_build_with_root(&format!("{drive}/"))
                    })?;
                    return Ok((op, Cow::Owned(relative[3..].to_string())));
                }
                Ok((op.clone(), relative))
            }
            #[cfg(feature = "storage-oss")]
            Storage::Oss { config, operators } => {
                let (bucket, relative_path) =
                    Self::bucket_and_relative_path(path, "OSS", &["oss"])?;
                let op = Self::cached_oss_operator(config, operators, path, &bucket)?;
                Ok((op, Cow::Borrowed(relative_path)))
            }
            #[cfg(feature = "storage-oss-cpp")]
            Storage::OssCpp { config, operators } => {
                let (bucket, relative_path) =
                    Self::bucket_and_relative_path(path, "OSS C++", &["oss"])?;
                let op = Self::cached_operator(operators, "OSS C++", &bucket, || {
                    super::oss_cpp_config_build(config, &bucket)
                })?;
                Ok((op, Cow::Borrowed(relative_path)))
            }
            #[cfg(feature = "storage-jindo")]
            Storage::Jindo { config, operators } => {
                let (bucket, relative_path) =
                    Self::bucket_and_relative_path(path, "Jindo OSS", &["oss"])?;
                let op = Self::cached_operator(operators, "Jindo OSS", &bucket, || {
                    super::jindo_config_build(config, &bucket)
                })?;
                Ok((op, Cow::Borrowed(relative_path)))
            }
            #[cfg(feature = "storage-s3")]
            Storage::S3 { config, operators } => {
                let (bucket, relative_path) =
                    Self::bucket_and_relative_path(path, "S3", &["s3", "s3a"])?;
                let op = Self::cached_s3_operator(config, operators, path, &bucket)?;
                Ok((op, Cow::Borrowed(relative_path)))
            }
            #[cfg(feature = "storage-cos")]
            Storage::Cos {
                config,
                user_agent,
                operators,
            } => {
                let (bucket, relative_path) =
                    Self::bucket_and_relative_path(path, "COS", &["cos", "cosn"])?;
                let op = Self::cached_pid_scoped_operator(operators, "COS", &bucket, || {
                    super::cos_config_build(config, path, user_agent, _governance)
                })?;
                Ok((op, Cow::Borrowed(relative_path)))
            }
            #[cfg(feature = "storage-azdls")]
            Storage::Azdls {
                config,
                user_agent,
                operators,
            } => {
                let relative_path = super::azdls_relative_path(path)?;
                let cache_key = super::azdls_operator_cache_key(config, path)?;
                let op = Self::cached_pid_scoped_operator(operators, "Azure", &cache_key, || {
                    super::azdls_config_build(config, path, user_agent, _governance)
                })?;
                Ok((op, Cow::Borrowed(relative_path)))
            }
            #[cfg(feature = "storage-obs")]
            Storage::Obs {
                config,
                user_agent,
                operators,
            } => {
                let (bucket, relative_path) =
                    Self::bucket_and_relative_path(path, "OBS", &["obs"])?;
                let op = Self::cached_pid_scoped_operator(operators, "OBS", &bucket, || {
                    super::obs_config_build(config, path, user_agent, _governance)
                })?;
                Ok((op, Cow::Borrowed(relative_path)))
            }
            #[cfg(feature = "storage-gcs")]
            Storage::Gcs {
                config,
                user_agent,
                operators,
            } => {
                let (bucket, relative_path) =
                    Self::bucket_and_relative_path(path, "GCS", &["gcs", "gs"])?;
                let op = Self::cached_pid_scoped_operator(operators, "GCS", &bucket, || {
                    super::gcs_config_build(config, path, user_agent, _governance)
                })?;
                Ok((op, Cow::Borrowed(relative_path)))
            }
            #[cfg(feature = "storage-hdfs")]
            Storage::Hdfs { config, op } => {
                let relative_path = super::hdfs_relative_path(path)?;
                let mut guard = op.lock().map_err(|_| error::Error::UnexpectedError {
                    message: "Failed to lock HDFS operator".to_string(),
                    source: None,
                })?;
                // HDFS uses a single operator per Storage instance (unlike S3/OSS
                // which cache per bucket). The operator is lazily initialized from
                // the first path's NameNode if not set in config. One FileIO
                // instance should target exactly one HDFS cluster.
                if guard.is_none() {
                    *guard = Some(super::hdfs_config_build(config, path)?);
                }
                Ok((
                    guard.as_ref().unwrap().clone(),
                    Cow::Borrowed(relative_path),
                ))
            }
        }
    }

    #[cfg(feature = "storage-memory")]
    fn memory_relative_path(path: &str) -> crate::Result<&str> {
        if let Some(stripped) = path.strip_prefix("memory:/") {
            Ok(stripped)
        } else {
            path.get(1..).ok_or_else(|| error::Error::ConfigInvalid {
                message: format!("Invalid memory path: {path}"),
            })
        }
    }

    /// Turn an absolute local path into the relative path that opendal's `fs`
    /// service joins onto its `/` root.
    ///
    /// On POSIX an absolute path `/tmp/wh` becomes `tmp/wh`: dropping the single
    /// leading separator lets opendal rebuild `/tmp/wh` from its `/` root.
    ///
    /// Windows drive paths retain their drive here. LocalFs resolves them
    /// against a drive-scoped operator and removes the drive before IO.
    fn fs_relative_path(path: &str) -> crate::Result<Cow<'_, str>> {
        if let Some(stripped) = localhost_file_uri_path(path)
            .or_else(|| path.strip_prefix("file:"))
            .and_then(|path| path.strip_prefix('/'))
        {
            #[cfg(windows)]
            {
                let drive_path = stripped.trim_start_matches('/');
                if super::looks_like_windows_drive_path(drive_path) {
                    return Ok(Cow::Owned(drive_path.replace('\\', "/")));
                }
            }
            return Ok(if cfg!(windows) && stripped.contains('\\') {
                Cow::Owned(stripped.replace('\\', "/"))
            } else {
                Cow::Borrowed(stripped)
            });
        }
        if super::looks_like_windows_drive_path(path) {
            return Ok(Cow::Owned(path.replace('\\', "/")));
        }
        path.get(1..)
            .map(Cow::Borrowed)
            .ok_or_else(|| error::Error::ConfigInvalid {
                message: format!("Invalid file path: {path}"),
            })
    }

    #[cfg(any(
        feature = "storage-cos",
        feature = "storage-gcs",
        feature = "storage-jindo",
        feature = "storage-obs",
        feature = "storage-oss",
        feature = "storage-s3"
    ))]
    fn bucket_and_relative_path<'a>(
        path: &'a str,
        storage_name: &str,
        allowed_schemes: &[&str],
    ) -> crate::Result<(String, &'a str)> {
        let url = Url::parse(path).map_err(|_| error::Error::ConfigInvalid {
            message: format!("Invalid {storage_name} url: {path}"),
        })?;
        let bucket = url
            .host_str()
            .ok_or_else(|| error::Error::ConfigInvalid {
                message: format!("Invalid {storage_name} url: {path}, missing bucket"),
            })?
            .to_string();
        let scheme = url.scheme();
        if !allowed_schemes.contains(&scheme) {
            return Err(error::Error::ConfigInvalid {
                message: format!("Invalid {storage_name} url: {path}, unsupported scheme {scheme}"),
            });
        }
        let prefix = format!("{scheme}://{bucket}/");
        let relative_path =
            path.strip_prefix(&prefix)
                .ok_or_else(|| error::Error::ConfigInvalid {
                    message: format!(
                        "Invalid {storage_name} url: {path}, should start with {prefix}"
                    ),
                })?;
        Ok((bucket, relative_path))
    }

    #[cfg(any(
        all(windows, feature = "storage-fs"),
        feature = "storage-azdls",
        feature = "storage-cos",
        feature = "storage-gcs",
        feature = "storage-jindo",
        feature = "storage-oss",
        feature = "storage-obs",
        feature = "storage-s3"
    ))]
    fn lock_operator_cache<'a>(
        operators: &'a Mutex<HashMap<String, Operator>>,
        storage_name: &str,
    ) -> crate::Result<MutexGuard<'a, HashMap<String, Operator>>> {
        operators.lock().map_err(|_| error::Error::UnexpectedError {
            message: format!("Failed to lock {storage_name} operator cache"),
            source: None,
        })
    }

    #[cfg(any(
        all(windows, feature = "storage-fs"),
        feature = "storage-azdls",
        feature = "storage-cos",
        feature = "storage-gcs",
        feature = "storage-oss",
        feature = "storage-obs",
        feature = "storage-s3"
    ))]
    fn cached_operator(
        operators: &Mutex<HashMap<String, Operator>>,
        storage_name: &str,
        cache_key: &str,
        build: impl FnOnce() -> crate::Result<Operator>,
    ) -> crate::Result<Operator> {
        let mut operators = Self::lock_operator_cache(operators, storage_name)?;
        if let Some(op) = operators.get(cache_key) {
            return Ok(op.clone());
        }

        let op = build()?;
        operators.insert(cache_key.to_string(), op.clone());
        Ok(op)
    }

    #[cfg(any(
        feature = "storage-azdls",
        feature = "storage-cos",
        feature = "storage-gcs",
        feature = "storage-oss",
        feature = "storage-obs",
        feature = "storage-s3"
    ))]
    fn cached_pid_scoped_operator(
        operators: &Mutex<HashMap<String, Operator>>,
        storage_name: &str,
        cache_key: &str,
        build: impl FnOnce() -> crate::Result<Operator>,
    ) -> crate::Result<Operator> {
        let pid_key = format!(
            "{}:{cache_key}",
            super::http_governance::current_process_id()
        );
        Self::cached_operator(operators, storage_name, &pid_key, build)
    }

    #[cfg(feature = "storage-oss")]
    fn cached_oss_operator(
        config: &OssStorageConfig,
        operators: &Mutex<HashMap<String, Operator>>,
        path: &str,
        bucket: &str,
    ) -> crate::Result<Operator> {
        Self::cached_pid_scoped_operator(operators, "OSS", bucket, || {
            super::oss_config_build(config, path)
        })
    }

    #[cfg(feature = "storage-s3")]
    fn cached_s3_operator(
        config: &S3StorageConfig,
        operators: &Mutex<HashMap<String, Operator>>,
        path: &str,
        bucket: &str,
    ) -> crate::Result<Operator> {
        Self::cached_pid_scoped_operator(operators, "S3", bucket, || {
            super::s3_config_build(config, path)
        })
    }

    /// Whether writing a new file requires calling `create_dir` on its parent
    /// directory beforehand.
    ///
    /// Built-in flat object stores accept object keys directly without directory
    /// marker objects, and `Hdfs` (`hdfs-native`) creates missing parent
    /// directories by default (`create_parent = true`). Keep parent directory
    /// creation enabled for `LocalFs` and `Memory` (which have no remote PUT
    /// cost and preserve fail-fast / directory semantics), for `Azdls` (a
    /// hierarchical namespace whose auto-parent behavior is kept conservative
    /// until verified), and for `CustomFs` (which wraps an unclassified
    /// caller-supplied operator).
    pub(crate) fn requires_parent_dir_for_write(&self) -> bool {
        match self {
            Storage::CustomFs { .. } => true,
            #[cfg(feature = "storage-memory")]
            Storage::Memory { .. } => true,
            #[cfg(feature = "storage-fs")]
            Storage::LocalFs { .. } => true,
            #[cfg(feature = "storage-oss")]
            Storage::Oss { .. } => false,
            #[cfg(feature = "storage-oss-cpp")]
            Storage::OssCpp { .. } => false,
            #[cfg(feature = "storage-jindo")]
            Storage::Jindo { .. } => false,
            #[cfg(feature = "storage-s3")]
            Storage::S3 { .. } => false,
            #[cfg(feature = "storage-cos")]
            Storage::Cos { .. } => false,
            #[cfg(feature = "storage-azdls")]
            Storage::Azdls { .. } => true,
            #[cfg(feature = "storage-obs")]
            Storage::Obs { .. } => false,
            #[cfg(feature = "storage-gcs")]
            Storage::Gcs { .. } => false,
            #[cfg(feature = "storage-hdfs")]
            Storage::Hdfs { .. } => false,
        }
    }
}

#[cfg(test)]
mod scheme_tests {
    use crate::error::Error;
    use crate::io::{FileIOBuilder, Storage};

    fn build(scheme: &str) -> Storage {
        Storage::build(FileIOBuilder::new(scheme)).unwrap()
    }

    #[cfg(feature = "storage-memory")]
    #[test]
    fn memory_scheme_is_case_insensitive() {
        for scheme in ["memory", "MEMORY"] {
            assert!(matches!(build(scheme), Storage::Memory { .. }), "{scheme}");
        }
    }

    #[cfg(feature = "storage-fs")]
    #[test]
    fn local_fs_scheme_aliases_are_compatible() {
        for scheme in ["", "file", "FILE", "fs", "FS"] {
            assert!(matches!(build(scheme), Storage::LocalFs { .. }), "{scheme}");
        }
    }

    #[cfg(feature = "storage-oss")]
    #[test]
    fn oss_scheme_is_case_insensitive() {
        for scheme in ["oss", "OSS"] {
            let storage = Storage::build(FileIOBuilder::new(scheme).with_props([
                ("fs.oss.endpoint", "https://oss-cn-hangzhou.aliyuncs.com"),
                ("fs.oss.accessKeyId", "test-ak"),
                ("fs.oss.accessKeySecret", "test-sk"),
            ]))
            .unwrap();
            assert!(matches!(storage, Storage::Oss { .. }), "{scheme}");
        }
    }

    #[cfg(feature = "storage-jindo")]
    #[test]
    fn jindo_oss_implementation_is_selected() {
        let storage =
            Storage::build(FileIOBuilder::new("oss").with_prop("fs.oss.impl", "jindo")).unwrap();
        assert!(matches!(storage, Storage::Jindo { .. }));
    }

    #[cfg(feature = "storage-s3")]
    #[test]
    fn s3_scheme_aliases_are_compatible() {
        for scheme in ["s3", "S3", "s3a", "S3A"] {
            assert!(matches!(build(scheme), Storage::S3 { .. }), "{scheme}");
        }
    }

    #[cfg(feature = "storage-cos")]
    #[test]
    fn cos_scheme_aliases_are_compatible() {
        for scheme in ["cos", "COS", "cosn", "COSN"] {
            assert!(matches!(build(scheme), Storage::Cos { .. }), "{scheme}");
        }
    }

    #[cfg(feature = "storage-azdls")]
    #[test]
    fn azdls_scheme_aliases_are_compatible() {
        for scheme in [
            "azdls", "AZDLS", "azdfs", "AZDFS", "abfs", "ABFS", "abfss", "ABFSS", "az", "AZ",
            "azure", "AZURE",
        ] {
            assert!(matches!(build(scheme), Storage::Azdls { .. }), "{scheme}");
        }
    }

    #[cfg(feature = "storage-obs")]
    #[test]
    fn obs_scheme_is_case_insensitive() {
        for scheme in ["obs", "OBS"] {
            assert!(matches!(build(scheme), Storage::Obs { .. }), "{scheme}");
        }
    }

    #[cfg(feature = "storage-gcs")]
    #[test]
    fn gcs_scheme_aliases_are_compatible() {
        for scheme in ["gcs", "GCS", "gs", "GS"] {
            assert!(matches!(build(scheme), Storage::Gcs { .. }), "{scheme}");
        }
    }

    #[cfg(feature = "storage-hdfs")]
    #[test]
    fn hdfs_native_scheme_aliases_are_compatible() {
        for scheme in [
            "hdfs",
            "HDFS",
            "hdfs-native",
            "HDFS-NATIVE",
            "hdfs_native",
            "HDFS_NATIVE",
        ] {
            assert!(matches!(build(scheme), Storage::Hdfs { .. }), "{scheme}");
        }
    }

    #[test]
    fn unknown_scheme_is_rejected() {
        let error = FileIOBuilder::new("unknown").build().unwrap_err();
        assert!(matches!(error, Error::IoUnsupported { .. }));
    }
}

#[cfg(all(test, feature = "storage-fs"))]
mod fs_relative_path_tests {
    use super::Storage;

    fn rel(path: &str) -> String {
        Storage::fs_relative_path(path).unwrap().into_owned()
    }

    #[test]
    fn posix_absolute_path_drops_leading_separator() {
        // opendal joins the result onto its `/` root, rebuilding `/tmp/wh`.
        assert_eq!(rel("/tmp/wh"), "tmp/wh");
        assert_eq!(rel("/tmp/wh/db.db/t"), "tmp/wh/db.db/t");
    }

    #[test]
    fn file_scheme_is_stripped() {
        assert_eq!(rel("file:/tmp/wh"), "tmp/wh");
        assert_eq!(rel("file://localhost/tmp/wh/pt=a%2Fb"), "tmp/wh/pt=a%2Fb");
        assert_eq!(rel("file:/localhost/tmp/wh"), "localhost/tmp/wh");
        assert_eq!(rel("file:///localhost/tmp/wh"), "//localhost/tmp/wh");
        assert_eq!(rel("file://localhost.example/wh"), "/localhost.example/wh");
        // `file://` keeps the leading authority slash, matching prior behavior.
        assert_eq!(rel("file:///tmp/wh"), "//tmp/wh");
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn localhost_listing_round_trips_literal_partition_paths() {
        use crate::io::FileIO;

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("pt=a%2Fb"), b"data").unwrap();
        let root = format!("file://LocalHost{}", dir.path().display());
        let io = FileIO::from_path(&root).unwrap().build().unwrap();
        let entries = io.list_status(&root).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, format!("{root}/pt=a%2Fb"));
        let contents = io
            .new_input(&entries[0].path)
            .unwrap()
            .read()
            .await
            .unwrap();
        assert_eq!(&contents[..], b"data");
    }

    #[cfg(not(windows))]
    #[test]
    fn file_scheme_preserves_posix_backslashes() {
        assert_eq!(
            rel(r"file:///tmp/consumer/consumer-id\part"),
            r"//tmp/consumer/consumer-id\part"
        );
    }

    #[test]
    fn windows_drive_path_keeps_drive_and_normalizes_separators() {
        // Keep the drive available to LocalFs when selecting its operator.
        assert_eq!(rel(r"C:\Users\wh"), "C:/Users/wh");
        assert_eq!(rel("C:/Users/wh"), "C:/Users/wh");
        assert_eq!(rel(r"D:\a\b\c"), "D:/a/b/c");
    }

    #[test]
    fn windows_mixed_separators_are_normalized() {
        // make_path concatenates with `/`, so a Windows warehouse yields a
        // mixed-separator path that must still normalize cleanly.
        assert_eq!(rel(r"C:\Users\wh/db.db/t"), "C:/Users/wh/db.db/t");
    }
}

#[cfg(all(test, feature = "storage-memory"))]
mod tests {
    use super::*;

    #[cfg(all(feature = "storage-oss", not(feature = "storage-oss-cpp")))]
    #[test]
    fn oss_cpp_without_feature_does_not_fall_back() {
        let result = Storage::build(FileIOBuilder::new("oss").with_props(HashMap::from([(
            "fs.oss.impl".to_string(),
            "cpp".to_string(),
        )])));
        assert!(matches!(result, Err(error::Error::IoUnsupported { .. })));
    }

    fn memory_operator() -> Operator {
        Operator::from_config(opendal::services::MemoryConfig::default()).unwrap()
    }

    #[tokio::test]
    async fn localhost_with_or_without_trailing_slash_lists_the_operator_root() {
        let op = memory_operator();
        op.write("child", "data").await.unwrap();
        let io = FileIOBuilder::new("file")
            .with_fs_operator(op)
            .build()
            .unwrap();
        for root in ["file://localhost", "file://localhost/"] {
            let entries = io.list_status(root).await.unwrap();
            assert_eq!(entries.len(), 1, "{root}");
            assert_eq!(entries[0].path, "file://localhost/child");
            assert!(io.exists(&entries[0].path).await.unwrap());
        }
    }

    /// The filesystem operator resolves absolute paths and `file:` URLs with the
    /// local-filesystem rules, against the operator's own root.
    #[test]
    fn custom_fs_operator_resolves_filesystem_paths() {
        let storage = Storage::CustomFs {
            op: memory_operator(),
        };
        let (_, relative) = storage.create("/warehouse/db/table").unwrap();
        assert_eq!(relative, "warehouse/db/table");
        let (_, relative) = storage.create("file:/warehouse/db/table").unwrap();
        assert_eq!(relative, "warehouse/db/table");
    }

    /// A scheme'd path would be silently mangled by the filesystem rules
    /// (`s3://bucket/a` → `3://bucket/a`), so it is rejected instead.
    #[test]
    fn custom_fs_operator_rejects_schemed_paths() {
        let storage = Storage::CustomFs {
            op: memory_operator(),
        };
        for path in ["s3://bucket/a", "oss://bucket/a", "hdfs://nn/a"] {
            assert!(
                storage.create(path).is_err(),
                "expected {path} to be rejected by the filesystem operator"
            );
        }
    }

    #[test]
    fn requires_parent_dir_for_write_matches_storage_semantics() {
        let custom = Storage::CustomFs {
            op: memory_operator(),
        };
        assert!(custom.requires_parent_dir_for_write());

        let memory = Storage::build(FileIOBuilder::new("memory")).unwrap();
        assert!(memory.requires_parent_dir_for_write());

        #[cfg(feature = "storage-fs")]
        {
            let local = Storage::build(FileIOBuilder::new("file")).unwrap();
            assert!(local.requires_parent_dir_for_write());
        }

        #[cfg(feature = "storage-oss")]
        {
            let oss = Storage::build(FileIOBuilder::new("oss").with_props([
                ("fs.oss.endpoint", "https://oss-cn-shanghai.aliyuncs.com"),
                ("fs.oss.accessKeyId", "test-ak"),
                ("fs.oss.accessKeySecret", "test-sk"),
            ]))
            .unwrap();
            assert!(!oss.requires_parent_dir_for_write());
        }

        #[cfg(feature = "storage-s3")]
        {
            let s3 = Storage::build(FileIOBuilder::new("s3").with_props([
                ("s3.endpoint", "http://127.0.0.1:9000"),
                ("s3.region", "us-east-1"),
                ("s3.access-key", "test"),
                ("s3.secret-key", "test"),
            ]))
            .unwrap();
            assert!(!s3.requires_parent_dir_for_write());
        }

        #[cfg(feature = "storage-azdls")]
        {
            let azdls = Storage::build(FileIOBuilder::new("abfs")).unwrap();
            assert!(azdls.requires_parent_dir_for_write());
        }
    }
}
