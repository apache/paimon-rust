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

use super::index_cache::GlobalIndexCacheContext;
use super::metadata_cache::{FileMetadataCache, FormatKey};
use crate::common::options::{parse_memory_size, CatalogOptions};
use crate::error::*;
use lru::LruCache;
use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::SystemTime;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use opendal::raw::{new_std_io_error, normalize_path, normalize_root};
use opendal::{Buffer, Operator};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio_util::compat::FuturesAsyncWriteCompatExt;
use url::Url;

use super::cache::{CachedFileReader, LocalCache};
use super::Storage;

#[cfg(all(test, feature = "storage-memory"))]
mod provider_tests;

mod range_reader;

#[cfg(feature = "storage-fs")]
mod fuse;

/// An externally managed block cache used by [`FileIO`].
///
/// Implementations store immutable file ranges. Cache failures must be handled
/// as misses/no-ops so the storage backend remains the source of truth.
#[async_trait::async_trait]
pub trait FileBlockCache: std::fmt::Debug + Send + Sync + 'static {
    /// Return the exact requested range on a hit, or `None` on a miss.
    async fn get(&self, path: &str, range: Range<u64>) -> Option<Bytes>;

    /// Store a range. Implementations may silently decline the write.
    async fn put(&self, path: &str, offset: u64, data: Bytes);

    /// Remove all cached ranges for one file.
    async fn invalidate_path(&self, path: &str);

    /// Remove all cached ranges under a directory prefix.
    async fn invalidate_prefix(&self, prefix: &str);
}

/// Resolves original paths to application-managed OpenDAL operators.
///
/// Providers own scheme/bucket routing, operator reuse, and credential refresh.
/// Errors propagate without falling back to built-in storage or credentials.
/// Already-open readers and writers retain their operator, so its backend must
/// refresh credentials internally if those handles need to outlive credentials.
///
/// The local block cache requires a stable storage namespace. For immutable
/// data and index files, decoded caches can also use the original file path.
#[async_trait::async_trait]
pub trait FileIOProvider: std::fmt::Debug + Send + Sync + std::any::Any {
    /// Return an operator and its relative path, preserving literal object keys.
    ///
    /// Empty paths and `/` denote the operator root. For directory listings, the
    /// relative path must be an unchanged suffix of the original path starting
    /// at a component boundary; this permits reconstruction of reusable full URIs.
    /// FileIO rejects relative object paths that OpenDAL would trim or collapse.
    /// Providers must validate the original root before building the operator:
    /// OpenDAL removes standalone `.` segments before FileIO can inspect it.
    /// Rename requires both paths to resolve to the same shared service instance.
    async fn create(&self, path: &str) -> crate::Result<(Operator, String)>;

    /// Optionally publish a complete immutable file without replacing an existing file.
    ///
    /// Return `Some(true)` on success or `Some(false)` for a definite conflict.
    /// Return `None` only if no publication was attempted; FileIO then uses the
    /// resolved operator's safe publication primitives. An error may have an
    /// unknown outcome and is propagated without falling back to another write.
    async fn write_atomic_if_not_exists(
        &self,
        _path: &str,
        _bytes: Bytes,
    ) -> crate::Result<Option<bool>> {
        Ok(None)
    }

    /// Return a stable namespace for the resolved storage target. With `None`,
    /// immutable files use their full paths and the local block cache is bypassed.
    async fn create_with_cache_namespace(
        &self,
        path: &str,
    ) -> crate::Result<(Operator, String, Option<String>)> {
        let (op, relative_path) = self.create(path).await?;
        Ok((op, relative_path, None))
    }
}

#[derive(Clone, Debug)]
enum FileIOBackend {
    Storage(Arc<Storage>),
    Provider {
        provider: Arc<dyn FileIOProvider>,
        requires_parent_dir: bool,
    },
}

#[derive(Clone)]
pub struct FileIO {
    #[cfg(feature = "storage-oss")]
    pub(super) oss_signing: Option<Arc<super::oss_presign::SigningOptions>>,
    backend: FileIOBackend,
    cache_namespace: Arc<str>,
    cache: Option<Arc<LocalCache>>,
    file_format_metadata_cache: Arc<FileFormatMetadataCacheContext>,
    pub(crate) global_index_cache: Arc<GlobalIndexCacheContext>,
}

const DEFAULT_FILE_FORMAT_METADATA_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;
pub(super) const DEFAULT_GLOBAL_INDEX_METADATA_CACHE_MAX_BYTES: usize = 32 * 1024 * 1024;
pub(super) const DEFAULT_GLOBAL_INDEX_CONTENT_CACHE_MAX_BYTES: usize = 128 * 1024 * 1024;
const ROW_SIDECAR_SIZE_CACHE_MAX_ENTRIES: usize = 4096;

pub(crate) struct FileFormatMetadataCacheContext {
    cache: Arc<FileMetadataCache<FormatKey>>,
    process_id: u32,
    context_prefix: String,
    row_sidecar_sizes: OnceLock<Mutex<LruCache<String, u64>>>,
}

impl std::fmt::Debug for FileFormatMetadataCacheContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileFormatMetadataCacheContext")
            .field("max_bytes", &self.max_bytes())
            .finish_non_exhaustive()
    }
}

fn cache_size_bytes(
    props: &HashMap<String, String>,
    option: &str,
    default: usize,
) -> crate::Result<usize> {
    let Some(value) = props.get(option) else {
        return Ok(default);
    };
    parse_memory_size(value)
        .ok()
        .and_then(|bytes| usize::try_from(bytes).ok())
        .ok_or_else(|| Error::ConfigInvalid {
            message: format!("Invalid value for {option}: {value}"),
        })
}

impl GlobalIndexCacheContext {
    fn from_props(props: &HashMap<String, String>) -> crate::Result<Arc<Self>> {
        let metadata_bytes = cache_size_bytes(
            props,
            CatalogOptions::GLOBAL_INDEX_METADATA_CACHE_MAX_SIZE,
            DEFAULT_GLOBAL_INDEX_METADATA_CACHE_MAX_BYTES,
        )?;
        let content_bytes = cache_size_bytes(
            props,
            CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_MAX_SIZE,
            DEFAULT_GLOBAL_INDEX_CONTENT_CACHE_MAX_BYTES,
        )?;
        Ok(Arc::new(Self::new(metadata_bytes, content_bytes)))
    }
}

impl FileFormatMetadataCacheContext {
    pub(crate) fn from_props(props: &HashMap<String, String>) -> crate::Result<Arc<Self>> {
        let max_bytes = cache_size_bytes(
            props,
            CatalogOptions::FILE_FORMAT_METADATA_CACHE_MAX_SIZE,
            DEFAULT_FILE_FORMAT_METADATA_CACHE_MAX_BYTES,
        )?;
        Ok(Arc::new(Self {
            cache: Arc::new(FileMetadataCache::new(max_bytes)),
            process_id: std::process::id(),
            context_prefix: format!("{}:", uuid::Uuid::new_v4()),
            row_sidecar_sizes: OnceLock::new(),
        }))
    }

    pub(crate) fn max_bytes(&self) -> usize {
        self.cache.max_bytes()
    }

    pub(crate) fn scoped_key(&self, path: &str) -> String {
        format!("{}{path}", self.context_prefix)
    }

    fn row_sidecar_size(&self, key: &str) -> Option<u64> {
        if self.max_bytes() == 0 || self.process_id != std::process::id() {
            return None;
        }
        self.row_sidecar_sizes
            .get()?
            .lock()
            .unwrap()
            .get(key)
            .copied()
    }

    fn cache_row_sidecar_size(&self, key: String, size: u64) {
        if self.max_bytes() == 0 || self.process_id != std::process::id() {
            return;
        }
        self.row_sidecar_sizes
            .get_or_init(|| {
                Mutex::new(LruCache::new(
                    NonZeroUsize::new(ROW_SIDECAR_SIZE_CACHE_MAX_ENTRIES).unwrap(),
                ))
            })
            .lock()
            .unwrap()
            .put(key, size);
    }

    fn invalidate_row_sidecar_size(&self, key: &str) {
        if self.process_id == std::process::id() {
            if let Some(sizes) = self.row_sidecar_sizes.get() {
                sizes.lock().unwrap().pop(key);
            }
        }
    }

    fn invalidate_row_sidecar_prefix(&self, prefix: &str) {
        if self.process_id != std::process::id() {
            return;
        }
        let Some(sizes) = self.row_sidecar_sizes.get() else {
            return;
        };
        let mut sizes = sizes.lock().unwrap();
        let keys: Vec<_> = sizes
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            sizes.pop(&key);
        }
    }

    pub(crate) fn metadata_cache(&self) -> Option<Arc<FileMetadataCache<FormatKey>>> {
        (self.max_bytes() > 0 && self.process_id == std::process::id())
            .then(|| Arc::clone(&self.cache))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct FileIOCacheContext {
    file_format_metadata_cache: Arc<FileFormatMetadataCacheContext>,
    global_index_cache: Arc<GlobalIndexCacheContext>,
}

impl FileIOCacheContext {
    pub(crate) fn from_props(props: &HashMap<String, String>) -> crate::Result<Self> {
        Ok(Self {
            file_format_metadata_cache: FileFormatMetadataCacheContext::from_props(props)?,
            global_index_cache: GlobalIndexCacheContext::from_props(props)?,
        })
    }
}

impl std::fmt::Debug for FileIO {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileIO")
            .field("backend", &self.backend)
            .field("cache", &self.cache)
            .field(
                "file_format_metadata_cache_max_bytes",
                &self.file_format_metadata_cache.max_bytes(),
            )
            .field("global_index_cache", &self.global_index_cache)
            .finish()
    }
}

// Signers add the expiry to the current timestamp. Bound it before any
// storage access so even an arbitrary C duration cannot overflow that sum.
pub(crate) fn validate_presign_read(
    range: &std::ops::Range<u64>,
    expires: std::time::Duration,
) -> crate::Result<()> {
    use std::time::Duration;
    if !(Duration::from_secs(1)..=Duration::from_secs(7 * 24 * 60 * 60)).contains(&expires) {
        return Err(Error::DataInvalid {
            message: "Presigned read expiry must be between 1 second and 7 days".into(),
            source: None,
        });
    }
    if range.is_empty() {
        return Err(Error::DataInvalid {
            message: "Presigned reads require a nonempty range".into(),
            source: None,
        });
    }
    Ok(())
}

/// Resolve and validate the object once so metadata and signing use the same key.
pub(crate) struct PresignTarget {
    op: Operator,
    relative_path: String,
}

impl PresignTarget {
    pub(crate) async fn size(&self) -> crate::Result<u64> {
        Ok(self.op.stat(&self.relative_path).await?.content_length())
    }

    pub(crate) async fn sign(
        &self,
        range: std::ops::Range<u64>,
        expires: std::time::Duration,
    ) -> crate::Result<opendal::raw::PresignedRequest> {
        let started = Utc::now();
        let request = self
            .op
            .presign_read_options(
                &self.relative_path,
                expires,
                opendal::options::ReadOptions {
                    range: range.into(),
                    ..Default::default()
                },
            )
            .await
            .map_err(|err| match err.kind() {
                opendal::ErrorKind::Unsupported => Error::IoUnsupported {
                    message: err.message().to_owned(),
                },
                opendal::ErrorKind::ConfigInvalid => Error::ConfigInvalid {
                    message: err.message().to_owned(),
                },
                _ => err.into(),
            })?;
        // Anonymous operators advertise presigning but skip the signer.
        let scheme = self.op.info().scheme();
        let (signature, expiry) = match scheme {
            "oss" => ("Signature", "Expires"),
            "s3" => ("X-Amz-Signature", "X-Amz-Expires"),
            "gcs" => ("X-Goog-Signature", "X-Goog-Expires"),
            _ => return Ok(request),
        };
        let query = request.uri().query().unwrap_or_default();
        let param = |name: &str| {
            url::form_urlencoded::parse(query.as_bytes())
                .find(|(key, _)| key == name)
                .map(|(_, value)| value)
        };
        let valid_expiry = param(expiry)
            .and_then(|value| value.parse::<u64>().ok())
            .is_some_and(|value| {
                if scheme == "oss" {
                    // OSS V1 uses Unix seconds. Signing can cross a second boundary.
                    let earliest = (started + expires).timestamp() as u64;
                    let latest = (Utc::now() + expires).timestamp() as u64;
                    (earliest..=latest).contains(&value)
                } else {
                    value == expires.as_secs()
                }
            });
        if param(signature).is_none_or(|value| value.is_empty()) || !valid_expiry {
            return Err(Error::IoUnsupported {
                message: "Storage did not return a signed request with the requested expiry".into(),
            });
        }
        Ok(request)
    }
}

impl FileIO {
    /// Attach an externally managed block cache.
    ///
    /// `block_size` controls the aligned ranges presented to the cache.
    /// `whitelist` uses the same comma-separated values as
    /// `local-cache.whitelist`: `meta`, `global-index`, `bucket-index`, `data`,
    /// `structured-data`, and `file-index`, or `*` for all of them.
    pub fn with_file_block_cache(
        mut self,
        cache: Arc<dyn FileBlockCache>,
        block_size: u64,
        whitelist: &str,
    ) -> crate::Result<Self> {
        self.cache = Some(Arc::new(LocalCache::external(
            cache, block_size, whitelist,
        )?));
        Ok(self)
    }

    /// Replace the storage backend with a provider. The local block cache
    /// requires a stable storage namespace for each resolved path.
    ///
    /// Resolution is deferred to async operations, including for file handles
    /// subsequently created by [`Self::new_input`] and [`Self::new_output`].
    pub fn with_provider(self, provider: Arc<dyn FileIOProvider>) -> Self {
        self.with_internal_provider(provider, true)
    }

    #[cfg(any(feature = "internal-api", feature = "storage-oss"))]
    pub(crate) fn provider_as<T: 'static>(&self) -> Option<&T> {
        match &self.backend {
            FileIOBackend::Provider { provider, .. } => {
                (provider.as_ref() as &dyn std::any::Any).downcast_ref()
            }
            FileIOBackend::Storage(_) => None,
        }
    }

    pub(crate) fn with_internal_provider(
        mut self,
        provider: Arc<dyn FileIOProvider>,
        requires_parent_dir: bool,
    ) -> Self {
        #[cfg(feature = "storage-oss")]
        {
            self.oss_signing = None;
        }
        self.backend = FileIOBackend::Provider {
            provider,
            requires_parent_dir,
        };
        self
    }

    pub(crate) fn requires_parent_dir_for_write(&self) -> bool {
        match &self.backend {
            FileIOBackend::Storage(storage) => storage.requires_parent_dir_for_write(),
            FileIOBackend::Provider {
                requires_parent_dir,
                ..
            } => *requires_parent_dir,
        }
    }

    /// Whether both handles retain the same storage or provider instance.
    pub(crate) fn shares_backend(&self, other: &Self) -> bool {
        match (&self.backend, &other.backend) {
            (FileIOBackend::Storage(left), FileIOBackend::Storage(right)) => {
                Arc::ptr_eq(left, right)
            }
            (
                FileIOBackend::Provider { provider: left, .. },
                FileIOBackend::Provider {
                    provider: right, ..
                },
            ) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }

    pub(crate) fn file_format_metadata_cache(&self) -> Arc<FileFormatMetadataCacheContext> {
        Arc::clone(&self.file_format_metadata_cache)
    }

    pub(crate) fn cache_context(&self) -> FileIOCacheContext {
        FileIOCacheContext {
            file_format_metadata_cache: self.file_format_metadata_cache(),
            global_index_cache: Arc::clone(&self.global_index_cache),
        }
    }

    pub(crate) async fn presign_target(&self, path: &str) -> crate::Result<PresignTarget> {
        let (op, relative_path) = self.create(path).await?;
        validate_object_path(path, &relative_path)?;
        // Browsers resolve dot segments before sending the signed request.
        let info = op.info();
        if info
            .root()
            .split('/')
            .chain(relative_path.split('/'))
            .any(|part| matches!(part, "." | ".."))
        {
            return Err(Error::ConfigInvalid {
                message: "Cannot presign an object path with dot segments".into(),
            });
        }
        if !info.capability().presign_read() {
            return Err(Error::IoUnsupported {
                message: "Storage backend does not support presigned reads".into(),
            });
        }
        Ok(PresignTarget { op, relative_path })
    }

    pub(crate) fn create_static(&self, path: &str) -> crate::Result<(Operator, String)> {
        let FileIOBackend::Storage(storage) = &self.backend else {
            return Err(Error::IoUnsupported {
                message: "A FileIOProvider requires async path resolution".to_string(),
            });
        };
        let (op, relative_path) = storage.create(path)?;
        Ok((op, relative_path.into_owned()))
    }

    /// Resolve a built-in filesystem directory for operations that need verbatim
    /// entry names. Custom operators and providers must handle their own I/O.
    #[cfg(all(feature = "storage-fs", unix))]
    pub(crate) fn local_directory(&self, path: &str) -> Option<PathBuf> {
        let FileIOBackend::Storage(storage) = &self.backend else {
            return None;
        };
        if !matches!(storage.as_ref(), Storage::LocalFs { .. }) {
            return None;
        }
        let (op, relative) = self.create_static(path).ok()?;
        let relative = normalize_path(&relative);
        if relative.split('/').any(|part| part == "..") {
            return None;
        }
        Some(PathBuf::from(op.info().root()).join(relative))
    }

    async fn create(&self, path: &str) -> crate::Result<(Operator, String)> {
        match &self.backend {
            FileIOBackend::Provider { provider, .. } => {
                resolve_provider(provider.as_ref(), path).await
            }
            FileIOBackend::Storage(_) => self.create_static(path),
        }
    }

    async fn create_with_cache_namespace(
        &self,
        path: &str,
    ) -> crate::Result<(Operator, String, Option<String>)> {
        match &self.backend {
            FileIOBackend::Provider { provider, .. } => {
                let (op, relative_path, namespace) =
                    resolve_provider_with_cache_namespace(provider.as_ref(), path).await?;
                Ok((op, relative_path, namespace))
            }
            FileIOBackend::Storage(_) => {
                let (op, relative_path) = self.create_static(path)?;
                Ok((
                    op,
                    relative_path,
                    Some(self.cache_namespace_for_path(path)?),
                ))
            }
        }
    }

    async fn create_with_cache_path(
        &self,
        path: &str,
    ) -> crate::Result<(Operator, String, Option<String>)> {
        let (op, relative_path, namespace) = self.create_with_cache_namespace(path).await?;
        let cache_path =
            namespace.map(|namespace| cache_object_path(&namespace, &op, &relative_path));
        Ok((op, relative_path, cache_path))
    }

    fn file_source(&self, path: &str) -> crate::Result<FileSource> {
        match &self.backend {
            FileIOBackend::Provider { provider, .. } => Ok(FileSource::Provider(provider.clone())),
            FileIOBackend::Storage(storage) => {
                let (op, relative_path) = self.create_static(path)?;
                let namespace = self.cache_namespace_for_path(path)?;
                let cache_path = cache_object_path(&namespace, &op, &relative_path);
                #[cfg(feature = "storage-fs")]
                let local_fs = matches!(storage.as_ref(), Storage::LocalFs { .. });
                #[cfg(not(feature = "storage-fs"))]
                let local_fs = {
                    let _ = storage;
                    false
                };
                Ok(FileSource::Static {
                    op,
                    relative_path,
                    cache_path,
                    local_fs,
                })
            }
        }
    }

    pub(crate) fn cache_namespace_for_path(&self, _path: &str) -> crate::Result<String> {
        #[cfg(feature = "storage-azdls")]
        if let FileIOBackend::Storage(storage) = &self.backend {
            if let Storage::Azdls { config, .. } = storage.as_ref() {
                let identity = super::azdls_operator_cache_key(config, _path)?;
                return Ok(format!("{}\0{identity}", self.cache_namespace));
            }
        }
        #[cfg(feature = "storage-hdfs")]
        if let FileIOBackend::Storage(storage) = &self.backend {
            if let Storage::Hdfs { config, .. } = storage.as_ref() {
                let (identity, _) = super::hdfs_location(config, _path)?;
                return Ok(format!("{}\0{identity}", self.cache_namespace));
            }
        }
        Ok(self.cache_namespace.to_string())
    }

    pub(crate) fn local_cache(&self) -> Option<Arc<LocalCache>> {
        self.cache.clone()
    }

    #[cfg(test)]
    pub(crate) fn has_local_cache(&self) -> bool {
        self.cache.is_some()
    }

    /// Try to infer file io scheme from path.
    ///
    /// The input HashMap is paimon-java's [`Options`](https://github.com/apache/paimon/blob/release-0.8.2/paimon-common/src/main/java/org/apache/paimon/options/Options.java#L60)
    pub fn from_url(path: &str) -> crate::Result<FileIOBuilder> {
        let url = Url::parse(path).map_err(|_| Error::ConfigInvalid {
            message: format!("Invalid URL: {path}"),
        })?;

        Ok(FileIOBuilder::new(url.scheme()))
    }

    /// Try to infer file io scheme from path. See [`FileIO`] for supported schemes.
    ///
    /// - If it's a valid url, for example `s3://bucket/a`, url scheme will be used, and the rest of the url will be ignored.
    /// - If it's not a valid url, will try to detect if it's a file path.
    ///
    /// Otherwise will return parsing error.
    pub fn from_path(path: impl AsRef<str>) -> crate::Result<FileIOBuilder> {
        let path = path.as_ref();
        let url = if looks_like_windows_drive_path(path) {
            Url::from_file_path(path).map_err(|_| Error::ConfigInvalid {
                message: format!("Input {path} is neither a valid url nor path"),
            })?
        } else {
            Url::parse(path)
                .map_err(|_| Error::ConfigInvalid {
                    message: format!("Invalid URL: {path}"),
                })
                .or_else(|_| {
                    Url::from_file_path(path).map_err(|_| Error::ConfigInvalid {
                        message: format!("Input {path} is neither a valid url nor path"),
                    })
                })?
        };
        Ok(FileIOBuilder::new(url.scheme()))
    }

    /// Create a new input file to read data.
    /// With a provider, path resolution and its errors are deferred to async IO.
    ///
    /// Reference: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-common/src/main/java/org/apache/paimon/fs/FileIO.java#L76>
    pub fn new_input(&self, path: &str) -> crate::Result<InputFile> {
        Ok(InputFile {
            source: self.file_source(path)?,
            path: path.to_string(),
            file_format_metadata_cache: Arc::clone(&self.file_format_metadata_cache),
            cache: self
                .cache
                .as_ref()
                .filter(|cache| cache.is_cacheable(path))
                .cloned(),
        })
    }

    /// Create a new output file to write data.
    /// With a provider, path resolution and its errors are deferred to async IO.
    ///
    /// Reference: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-common/src/main/java/org/apache/paimon/fs/FileIO.java#L87>
    pub fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile {
            source: self.file_source(path)?,
            path: path.to_string(),
            file_format_metadata_cache: Arc::clone(&self.file_format_metadata_cache),
            cache: self
                .cache
                .as_ref()
                .filter(|cache| cache.is_cacheable(path))
                .cloned(),
        })
    }

    /// Return a file status object that represents the path.
    ///
    /// Reference: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-common/src/main/java/org/apache/paimon/fs/FileIO.java#L97>
    pub async fn get_status(&self, path: &str) -> Result<FileStatus> {
        let (op, relative_path) = self.create(path).await?;
        let meta = op.stat(relative_path.as_ref()).await.map_err(|error| {
            Error::from_opendal_with_context(
                error,
                format!("Failed to get file status for '{path}'"),
            )
        })?;

        Ok(FileStatus {
            size: meta.content_length(),
            is_dir: meta.is_dir(),
            last_modified: meta
                .last_modified()
                .map(|v| DateTime::<Utc>::from(SystemTime::from(v))),
            path: path.to_string(),
        })
    }

    /// Filesystem-style lookup for callers that do not distinguish object keys
    /// from directory prefixes. Prefer the exact file when both exist.
    #[cfg(any(test, feature = "internal-api"))]
    pub async fn get_file_or_dir_status(&self, path: &str) -> Result<FileStatus> {
        if !path.ends_with(char::is_whitespace) {
            match self.get_status(path).await {
                Err(e) if e.is_file_not_found() && !path.ends_with('/') => {}
                result => return result,
            }
        }
        let mut dir = self.get_status(&format!("{path}/")).await?;
        dir.path = path.to_owned();
        Ok(dir)
    }

    /// A missing path is a no-op. Resolve files and directories with the
    /// same precedence as status, including when a key also has children.
    #[cfg(any(test, feature = "internal-api"))]
    pub async fn delete_if_exists(&self, path: &str, recursive: bool) -> Result<bool> {
        let status = match self.get_file_or_dir_status(path).await {
            Err(e) if e.is_file_not_found() => return Ok(false),
            result => result?,
        };
        if !status.is_dir {
            self.delete_file(path).await?;
        } else if recursive {
            self.delete_dir(path).await?;
        } else {
            // Removing a directory marker alone would leave a nonempty
            // prefix visible. Stop at the first child (including a subdir).
            let dir = format!("{}/", path.trim_end_matches('/'));
            let (op, relative) = self.create(&dir).await?;
            let prefix = normalize_root(&relative);
            let mut entries = op.lister_with(&prefix).limit(2).await?;
            while let Some(entry) = entries.try_next().await? {
                if entry.path().trim_start_matches('/') != prefix.trim_start_matches('/') {
                    return Ok(false);
                }
            }
            self.delete_file(&dir).await?;
        }
        Ok(true)
    }

    /// OpenDAL's filesystem lister trims whitespace from entry names. Use
    /// native directory entries for the built-in local backend so that an
    /// unrepresentable filename never appears as a different, usable path.
    #[cfg(feature = "internal-api")]
    pub async fn list_status_verbatim(&self, path: &str) -> Result<Vec<FileStatus>> {
        #[cfg(all(feature = "storage-fs", unix))]
        if let Some(dir) = self.local_directory(&directory_path(path)) {
            let base = path.strip_suffix('/').unwrap_or(path).to_owned();
            return tokio::task::spawn_blocking(move || -> std::io::Result<_> {
                let mut entries = Vec::new();
                for entry in std::fs::read_dir(dir)? {
                    let entry = entry?;
                    let meta = match std::fs::metadata(entry.path()) {
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                        result => result?,
                    };
                    let name = entry.file_name().into_string().map_err(|_| {
                        std::io::Error::new(std::io::ErrorKind::InvalidData, "Non-UTF-8 filename")
                    })?;
                    let suffix = if meta.is_dir() { "/" } else { "" };
                    entries.push(FileStatus {
                        size: meta.len(),
                        is_dir: meta.is_dir(),
                        path: format!("{base}/{name}{suffix}"),
                        last_modified: meta.modified().ok().map(DateTime::from),
                    });
                }
                Ok(entries)
            })
            .await
            .map_err(|e| new_std_io_error(e.into()))?
            .map_err(|e| new_std_io_error(e).into());
        }
        self.list_status(&directory_path(path)).await
    }

    /// Return the size of an immutable ROW sidecar without repeating remote
    /// status requests for subsequent reads through the same cache context.
    pub(crate) async fn immutable_row_sidecar_size(&self, path: &str) -> Result<u64> {
        let (op, relative_path, cache_key) = self.create_with_cache_path(path).await?;
        let key = cache_key.unwrap_or_else(|| path.to_owned());
        if let Some(size) = self.file_format_metadata_cache.row_sidecar_size(&key) {
            return Ok(size);
        }
        let size = op
            .stat(relative_path.as_ref())
            .await
            .map_err(|error| {
                Error::from_opendal_with_context(
                    error,
                    format!("Failed to get file status for '{path}'"),
                )
            })?
            .content_length();
        self.file_format_metadata_cache
            .cache_row_sidecar_size(key, size);
        Ok(size)
    }

    /// List the statuses of the files/directories in the given path if the path is a directory.
    ///
    /// References: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-common/src/main/java/org/apache/paimon/fs/FileIO.java#L105>
    ///
    /// FIXME: how to handle large dir? Better to return a stream instead?
    pub async fn list_status(&self, path: &str) -> Result<Vec<FileStatus>> {
        let (op, relative_path) = self.create(path).await?;
        let base_path = listing_base_path(path, &relative_path)?;
        // Opendal list() expects directory path to end with `/`.
        // use normalize_root to make sure it end with `/`.
        let list_path = normalize_root(relative_path.as_ref());

        let entries = op.list_with(&list_path).await.map_err(|error| {
            Error::from_opendal_with_context(error, format!("Failed to list files in '{path}'"))
        })?;

        let mut statuses = Vec::new();
        let list_path_normalized = list_path.trim_start_matches('/');
        for entry in entries {
            let entry_path = entry.path();
            if matches!(self.backend, FileIOBackend::Provider { .. }) {
                validate_object_path(path, entry_path)?;
            }
            if entry_path.trim_start_matches('/') == list_path_normalized {
                continue;
            }
            let meta = entry.metadata();
            statuses.push(FileStatus {
                size: meta.content_length(),
                is_dir: meta.is_dir(),
                path: status_path(&base_path, entry_path),
                last_modified: meta
                    .last_modified()
                    .map(|v| DateTime::<Utc>::from(SystemTime::from(v))),
            });
        }

        Ok(statuses)
    }

    /// List all files recursively under the given directory path.
    pub async fn list_status_recursive(&self, path: &str) -> Result<Vec<FileStatus>> {
        self.list_status_recursive_with_limit(path, None).await
    }

    pub(crate) async fn list_status_recursive_with_limit(
        &self,
        path: &str,
        limit: Option<usize>,
    ) -> Result<Vec<FileStatus>> {
        self.list_status_recursive_stream(path, limit)
            .await?
            .try_collect()
            .await
    }

    pub(crate) async fn list_status_recursive_stream(
        &self,
        path: &str,
        limit: Option<usize>,
    ) -> Result<BoxStream<'static, Result<FileStatus>>> {
        if limit == Some(0) {
            return Ok(futures::stream::empty().boxed());
        }

        let (op, relative_path) = self.create(path).await?;
        let base_path = listing_base_path(path, &relative_path)?;
        let has_provider = matches!(self.backend, FileIOBackend::Provider { .. });
        let list_path = normalize_root(relative_path.as_ref());

        let entries = op
            .lister_with(&list_path)
            .recursive(true)
            .await
            .map_err(|error| {
                Error::from_opendal_with_context(
                    error,
                    format!("Failed to list files recursively in '{path}'"),
                )
            })?;

        let path = path.to_string();
        let list_path_normalized = list_path.trim_start_matches('/').to_string();
        Ok(Box::pin(async_stream::try_stream! {
            let mut entries = entries;
            let mut emitted = 0usize;
            while let Some(entry) = entries.try_next().await.map_err(|error| {
                Error::from_opendal_with_context(
                    error,
                    format!("Failed to list files recursively in '{path}'"),
                )
            })? {
                let entry_path = entry.path();
                if has_provider {
                    validate_object_path(&path, entry_path)?;
                }
                if entry_path.trim_start_matches('/') == list_path_normalized {
                    continue;
                }
                let meta = entry.metadata();
                if meta.is_dir() {
                    continue;
                }
                yield FileStatus {
                    size: meta.content_length(),
                    is_dir: false,
                    path: status_path(&base_path, entry_path),
                    last_modified: meta
                        .last_modified()
                        .map(|v| DateTime::<Utc>::from(SystemTime::from(v))),
                };
                emitted += 1;
                if limit.is_some_and(|limit| emitted >= limit) {
                    break;
                }
            }
        }))
    }

    /// Check if exists.
    ///
    /// References: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-common/src/main/java/org/apache/paimon/fs/FileIO.java#L128>
    pub async fn exists(&self, path: &str) -> Result<bool> {
        let (op, relative_path) = self.create(path).await?;

        op.exists(relative_path.as_ref()).await.map_err(|error| {
            Error::from_opendal_with_context(
                error,
                format!("Failed to check existence of '{path}'"),
            )
        })
    }

    /// Check for a regular file, without accepting a directory at the same path.
    pub(crate) async fn exists_file(&self, path: &str) -> Result<bool> {
        let (op, relative_path) = match &self.backend {
            FileIOBackend::Storage(storage) => {
                let (op, relative_path) = storage.create_for_file_stat(path)?;
                (op, relative_path.into_owned())
            }
            FileIOBackend::Provider { .. } => self.create(path).await?,
        };
        match op.stat(&relative_path).await {
            Ok(metadata) => Ok(metadata.is_file()),
            Err(error) if error.kind() == opendal::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(Error::from_opendal_with_context(
                error,
                format!("Failed to check file existence of '{path}'"),
            )),
        }
    }

    /// Check if a directory exists.
    pub async fn exists_dir(&self, path: &str) -> Result<bool> {
        let (op, relative_path) = self.create(&directory_path(path)).await?;
        let dir_path = normalize_root(relative_path.as_ref());

        op.exists(&dir_path).await.map_err(|error| {
            Error::from_opendal_with_context(
                error,
                format!("Failed to check existence of directory '{path}'"),
            )
        })
    }

    /// Delete a file.
    ///
    /// Reference: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-common/src/main/java/org/apache/paimon/fs/FileIO.java#L139>
    pub async fn delete_file(&self, path: &str) -> Result<()> {
        let (op, relative_path, cache_path) = self.create_with_cache_path(path).await?;

        op.delete(relative_path.as_ref()).await.map_err(|error| {
            Error::from_opendal_with_context(error, format!("Failed to delete file '{path}'"))
        })?;
        self.file_format_metadata_cache
            .invalidate_row_sidecar_size(cache_path.as_deref().unwrap_or(path));
        if let (Some(cache), Some(cache_path)) = (
            self.cache.as_ref().filter(|cache| cache.is_cacheable(path)),
            cache_path,
        ) {
            cache.invalidate_path(&cache_path).await?;
        }

        Ok(())
    }

    /// Delete a dir recursively.
    ///
    /// Reference: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-common/src/main/java/org/apache/paimon/fs/FileIO.java#L139>
    pub async fn delete_dir(&self, path: &str) -> Result<()> {
        let (op, relative_path, cache_path) =
            self.create_with_cache_path(&directory_path(path)).await?;
        // Without a trailing `/`, OpenDAL trims the path's surrounding whitespace,
        // and a recursive delete it emulates by listing removes every key with
        // this prefix.
        let dir_path = normalize_root(relative_path.as_ref());

        op.delete_with(&dir_path)
            .recursive(true)
            .await
            .map_err(|error| {
                Error::from_opendal_with_context(
                    error,
                    format!("Failed to delete directory '{path}'"),
                )
            })?;
        self.file_format_metadata_cache
            .invalidate_row_sidecar_prefix(cache_path.as_deref().unwrap_or(path));
        if let (Some(cache), Some(cache_path)) = (&self.cache, cache_path) {
            cache.invalidate_prefix(&cache_path).await?;
        }

        Ok(())
    }

    /// Make the given file and all non-existent parents into directories.
    ///
    /// Has the semantics of Unix 'mkdir -p'. Existence of the directory hierarchy is not an error.
    ///
    /// Reference: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-common/src/main/java/org/apache/paimon/fs/FileIO.java#L150>
    pub async fn mkdirs(&self, path: &str) -> Result<()> {
        let (op, relative_path) = self.create(&directory_path(path)).await?;
        // Opendal create_dir expects the path to end with `/` to indicate a directory.
        let dir_path = normalize_root(relative_path.as_ref());
        op.create_dir(&dir_path).await.map_err(|error| {
            Error::from_opendal_with_context(error, format!("Failed to create directory '{path}'"))
        })?;

        Ok(())
    }

    /// Ensure the parent directory exists before writing a file, skipping
    /// redundant directory marker operations on object stores and remote
    /// filesystems that do not require pre-creating parent directories.
    pub(crate) async fn mkdirs_for_write(&self, path: &str) -> Result<()> {
        if !self.requires_parent_dir_for_write() {
            return Ok(());
        }
        self.mkdirs(path).await
    }

    /// Copy a file from src to dst.
    ///
    /// Overwrites dst if it already exists.
    pub async fn copy_file(&self, src: &str, dst: &str) -> Result<()> {
        let (op, _) = self.create(dst).await?;
        if matches!(op.info().scheme(), "fs" | "azdls" | "hdfs-native") {
            // Position writers can truncate an alias of the source before
            // all ranges have been read. Publish a completed sibling instead.
            return self.copy_via_staging(src, dst, false).await.map(|_| ());
        }
        self.copy_file_streaming(src, dst).await
    }

    async fn copy_via_staging(&self, src: &str, dst: &str, no_replace: bool) -> Result<bool> {
        // A staged tag must not be discoverable as another tag. Avoid
        // appending to a destination component that may already be NAME_MAX.
        let parent = dst
            .rfind(['/', std::path::MAIN_SEPARATOR])
            .map_or("", |i| &dst[..=i]);
        let staging = format!("{parent}.tmp-{}", uuid::Uuid::new_v4());
        let result = async {
            self.copy_file_streaming(src, &staging).await?;
            self.rename_impl(&staging, dst, no_replace).await
        }
        .await;
        if !matches!(result, Ok(true)) {
            let _ = self.delete_file(&staging).await;
        }
        result
    }

    /// Publish a complete copy, returning false if another writer won the destination.
    #[cfg(feature = "internal-api")]
    pub async fn copy_file_if_not_exists(&self, src: &str, dst: &str) -> Result<bool> {
        let (op, relative, cache_path) = self.create_with_cache_path(dst).await?;
        if op.exists(&relative).await? {
            return Ok(false);
        }
        let info = op.info();
        let capability = info.capability();
        if info.scheme() == "fs" || capability.rename_with_if_not_exists() {
            return self.copy_via_staging(src, dst, true).await;
        }
        let (input, size) = self.copy_input(src).await?;
        // Memory already owns the complete object and publishes it as one
        // value. Single-chunk copies also use the provider's atomic write.
        if info.scheme() == "memory" || size <= FILE_WRITE_CHUNK_SIZE as u64 {
            return self
                .try_to_write_atomic(dst, input.read_with_size(size).await?)
                .await;
        }
        if !capability.write_with_if_not_exists() || !supports_conditional_upload(info.scheme()) {
            return Err(Error::IoUnsupported {
                message: format!(
                    "Storage '{}' cannot conditionally copy to '{dst}'",
                    info.scheme()
                ),
            });
        }
        // Keep the precondition on the final multipart publication too.
        let mut writer = op
            .writer_with(&relative)
            .if_not_exists(true)
            .chunk(FILE_WRITE_CHUNK_SIZE)
            .await?;
        let result = async {
            Self::copy_contents(src, input.reader_with_size(size).await?, size, &mut writer)
                .await?;
            FileWrite::close(&mut writer).await
        }
        .await;
        if let Err(error) = result {
            let _ = writer.abort().await;
            if matches!(&error, Error::IoUnexpected { source, .. } if matches!(source.kind(),
                opendal::ErrorKind::AlreadyExists | opendal::ErrorKind::ConditionNotMatch))
            {
                return Ok(false);
            }
            return Err(error);
        }
        self.invalidate_published_file(dst, cache_path).await?;
        Ok(true)
    }

    /// Publish without replacing another writer's completed file.
    #[cfg(feature = "internal-api")]
    pub async fn try_to_write_atomic(&self, dst: &str, bytes: Bytes) -> Result<bool> {
        let (op, relative, cache_path) = self.create_with_cache_path(dst).await?;
        // Memory stores directory markers separately from file keys. Do not
        // shadow an existing directory. OSS uses its conditional PUT directly.
        if relative.ends_with('/')
            || (op.info().scheme() == "memory" && op.exists(&normalize_root(&relative)).await?)
        {
            return Ok(false);
        }
        let published = self.write_atomic_if_not_exists(dst, bytes).await?;
        if published {
            self.invalidate_published_file(dst, cache_path).await?;
        }
        Ok(published)
    }

    #[cfg(feature = "internal-api")]
    async fn invalidate_published_file(&self, dst: &str, cache_path: Option<String>) -> Result<()> {
        self.file_format_metadata_cache
            .invalidate_row_sidecar_size(cache_path.as_deref().unwrap_or(dst));
        if let (Some(cache), Some(path)) = (
            self.cache.as_ref().filter(|c| c.is_cacheable(dst)),
            cache_path,
        ) {
            cache.invalidate_path(&path).await?;
        }
        Ok(())
    }

    /// Publish a complete immutable file only if the target does not exist.
    /// Returns `false` on a conditional conflict. A retry can conflict with
    /// its own successful write, so callers that need to identify the winner
    /// must verify the published contents. Never retry unconditionally.
    pub(crate) async fn write_atomic_if_not_exists(
        &self,
        path: &str,
        bytes: Bytes,
    ) -> Result<bool> {
        if let FileIOBackend::Provider { provider, .. } = &self.backend {
            if let Some(published) = provider
                .write_atomic_if_not_exists(path, bytes.clone())
                .await?
            {
                return Ok(published);
            }
        }
        let source = self.file_source(path)?;
        let (op, relative_path, _) = source.resolve(path).await?;

        #[cfg(feature = "storage-fs")]
        if matches!(source, FileSource::Static { local_fs: true, .. }) {
            return Self::write_local_atomic_if_not_exists(path, &op, &relative_path, bytes).await;
        }

        let info = op.info();
        let capability = info.capability();
        let result = if capability.rename_with_if_not_exists() {
            let staging_path = format!("{relative_path}.tmp-{}", uuid::Uuid::new_v4());
            op.write(&staging_path, bytes).await?;
            let result = op
                .rename_with(&staging_path, &relative_path)
                .if_not_exists(true)
                .await;
            if result.as_ref().is_err_and(|error| {
                matches!(
                    error.kind(),
                    opendal::ErrorKind::AlreadyExists | opendal::ErrorKind::ConditionNotMatch
                )
            }) {
                let _ = op.delete(&staging_path).await;
            }
            result
        } else if capability.write_with_if_not_exists()
            // Only known whole-object publishers are safe here: position
            // writers can expose incomplete files, and COS ignores conditional
            // puts on buckets that have ever enabled versioning. OSS requires
            // the bucket's default, never-enabled versioning configuration.
            && (info.scheme() == "memory" || supports_conditional_upload(info.scheme()))
        {
            op.write_with(&relative_path, bytes)
                .if_not_exists(true)
                .await
                .map(|_| ())
        } else {
            return Err(Error::IoUnsupported {
                message: format!(
                    "Storage '{}' cannot atomically publish a complete snapshot without overwriting '{path}'; use a catalog SnapshotCommit with concurrency control",
                    info.scheme()
                ),
            });
        };
        match result {
            Ok(()) => Ok(true),
            Err(error)
                if matches!(
                    error.kind(),
                    opendal::ErrorKind::AlreadyExists | opendal::ErrorKind::ConditionNotMatch
                ) =>
            {
                Ok(false)
            }
            Err(error) => Err(Error::from_opendal_with_context(
                error,
                format!("Failed to publish '{path}'"),
            )),
        }
    }

    #[cfg(feature = "storage-fs")]
    async fn write_local_atomic_if_not_exists(
        path: &str,
        op: &Operator,
        relative_path: &str,
        bytes: Bytes,
    ) -> Result<bool> {
        // OpenDAL's filesystem conditional write exposes the target before
        // its contents are complete. Stage locally, then publish without
        // replacing another process's snapshot.
        let relative = normalize_path(relative_path);
        if std::path::Path::new(&relative)
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir))
        {
            return Err(Error::IoUnsupported {
                message: format!("Cannot publish a snapshot through a parent path: '{path}'"),
            });
        }
        let target = std::path::Path::new(&op.info().root()).join(relative);
        tokio::task::spawn_blocking(move || -> opendal::Result<bool> {
            use std::io::Write;

            let parent = target.parent().ok_or_else(|| {
                opendal::Error::new(opendal::ErrorKind::IsADirectory, "target has no parent")
            })?;
            std::fs::create_dir_all(parent).map_err(new_std_io_error)?;
            let mut builder = tempfile::Builder::new();
            builder.prefix(".snapshot-");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                builder.permissions(std::fs::Permissions::from_mode(0o666));
            }
            let mut staged = builder.tempfile_in(parent).map_err(new_std_io_error)?;
            staged.write_all(&bytes).map_err(new_std_io_error)?;
            staged.as_file().sync_all().map_err(new_std_io_error)?;
            match staged.persist_noclobber(target) {
                Ok(_) => Ok(true),
                Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
                Err(error) => Err(new_std_io_error(error.error)),
            }
        })
        .await
        .map_err(|error| Error::UnexpectedError {
            message: format!("Failed to publish '{path}'"),
            source: Some(Box::new(error)),
        })?
        .map_err(|error| {
            Error::from_opendal_with_context(error, format!("Failed to publish '{path}'"))
        })
    }

    /// Copy a large file without materializing its entire contents in memory.
    /// Format Table publication uses this when a backend does not support
    /// rename, as is common for object stores and the in-memory test backend.
    pub async fn copy_file_streaming(&self, src: &str, dst: &str) -> Result<()> {
        let (input, size) = self.copy_input(src).await?;
        if src == dst {
            return Ok(());
        }
        let reader = input.reader_with_size(size).await?;
        let mut writer = self.new_output(dst)?.writer().await?;
        Self::copy_contents(src, reader, size, writer.as_mut()).await?;
        writer.close().await
    }

    async fn copy_input(&self, src: &str) -> Result<(InputFile, u64)> {
        let input = self.new_input(src)?;
        let status = input.metadata().await?;
        if status.is_dir {
            return Err(Error::DataInvalid {
                message: format!("Cannot copy directory '{src}' as a file"),
                source: None,
            });
        }
        Ok((input, status.size))
    }

    async fn copy_contents(
        src: &str,
        reader: impl FileRead,
        size: u64,
        writer: &mut dyn FileWrite,
    ) -> Result<()> {
        let mut position = 0;
        while position < size {
            let end = (position + FILE_WRITE_CHUNK_SIZE as u64).min(size);
            let bytes = reader.read(position..end).await?;
            if bytes.len() as u64 != end - position {
                return Err(Error::DataInvalid {
                    message: format!(
                        "Short read while copying '{src}': expected {} bytes, got {}",
                        end - position,
                        bytes.len()
                    ),
                    source: None,
                });
            }
            writer.write(bytes).await?;
            position = end;
        }
        Ok(())
    }

    /// Renames the file/directory src to dst.
    ///
    /// Reference: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-common/src/main/java/org/apache/paimon/fs/FileIO.java#L159>
    pub async fn rename(&self, src: &str, dst: &str) -> Result<()> {
        self.rename_impl(src, dst, false).await.map(|_| ())
    }

    /// Move into a local directory as in LocalFileIO, without replacing a file.
    #[cfg(feature = "internal-api")]
    pub async fn rename_if_not_exists(&self, src: &str, dst: &str) -> Result<bool> {
        if self.create(dst).await?.0.info().scheme() == "fs" {
            let target;
            let dst = match self.get_file_or_dir_status(dst).await {
                Ok(status) if status.is_dir => {
                    let base = src
                        .trim_end_matches('/')
                        .rsplit('/')
                        .next()
                        .unwrap_or_default();
                    target = format!("{}/{base}", dst.trim_end_matches('/'));
                    &target
                }
                Ok(_) => return Ok(false),
                Err(e) if e.is_file_not_found() => dst,
                Err(e) => return Err(e),
            };
            return self.rename_impl(src, dst, true).await;
        }
        self.rename_impl(src, dst, true).await
    }

    async fn rename_impl(&self, src: &str, dst: &str, no_replace: bool) -> Result<bool> {
        let (op_src, relative_path_src, cache_path_src) = self.create_with_cache_path(src).await?;
        let (op_dst, relative_path_dst, cache_path_dst) = self.create_with_cache_path(dst).await?;
        if (no_replace
            || op_src.info().scheme() == "hdfs-native"
            || matches!(self.backend, FileIOBackend::Provider { .. }))
            && !Arc::ptr_eq(op_src.service(), op_dst.service())
        {
            return Err(Error::IoUnsupported {
                message: "Rename requires the same shared storage service".to_string(),
            });
        }
        #[cfg(feature = "storage-fs")]
        let local = op_src.info().scheme() == "fs";
        #[cfg(not(feature = "storage-fs"))]
        let local = false;
        if no_replace && !local && !op_src.info().capability().rename_with_if_not_exists() {
            return Err(Error::IoUnsupported {
                message: format!(
                    "Storage '{}' cannot rename without replacing '{dst}'",
                    op_src.info().scheme()
                ),
            });
        }
        let shared_invalidation = if cache_path_src.is_some() || cache_path_dst.is_some() {
            match &self.cache {
                Some(cache) => cache.begin_shared_invalidation().await?,
                None => None,
            }
        } else {
            None
        };
        let shared_cache_fenced = shared_invalidation.is_some();
        let result = match no_replace {
            false => op_src.rename(&relative_path_src, &relative_path_dst).await,
            #[cfg(feature = "storage-fs")]
            true if local => {
                rename_local_exclusive(&op_src, &relative_path_src, &relative_path_dst).await
            }
            true => {
                op_src
                    .rename_with(&relative_path_src, &relative_path_dst)
                    .if_not_exists(true)
                    .await
            }
        };
        // A failed rename may still complete remotely. Leave the shared cache
        // fenced rather than publish data read while its outcome is uncertain.
        let renamed = match result {
            Ok(()) => true,
            Err(error) if no_replace && local && error.kind() == opendal::ErrorKind::NotFound => {
                false
            }
            Err(error)
                if no_replace
                    && matches!(
                        error.kind(),
                        opendal::ErrorKind::AlreadyExists | opendal::ErrorKind::ConditionNotMatch
                    ) =>
            {
                false
            }
            Err(error) => {
                return Err(Error::from_opendal_with_context(
                    error,
                    format!("Failed to rename '{src}' to '{dst}'"),
                ))
            }
        };
        if let Some(invalidation) = shared_invalidation {
            invalidation.finish().await;
        }
        if renamed && !shared_cache_fenced {
            if let Some(cache) = &self.cache {
                if let Some(cache_path) = cache_path_src {
                    cache.invalidate_prefix(&cache_path).await?;
                }
                if let Some(cache_path) = cache_path_dst {
                    cache.invalidate_prefix(&cache_path).await?;
                }
            }
        }

        Ok(renamed)
    }
}

#[cfg(feature = "storage-fs")]
async fn rename_local_exclusive(op: &Operator, src: &str, dst: &str) -> opendal::Result<()> {
    use std::path::{Component, Path};
    let resolve = |path: &str| {
        let relative = normalize_path(path);
        if !Path::new(&relative)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
        {
            return Err(opendal::Error::new(
                opendal::ErrorKind::ConfigInvalid,
                "Invalid local rename path",
            ));
        }
        Ok(Path::new(&op.info().root()).join(relative))
    };
    let (src, dst) = (resolve(src)?, resolve(dst)?);
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        if let Some(parent) = dst.parent() {
            std::fs::create_dir_all(parent)?;
        }
        #[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
        {
            use rustix::fs::{renameat_with, RenameFlags, CWD};
            renameat_with(CWD, src, CWD, dst, RenameFlags::NOREPLACE)?;
        }
        #[cfg(windows)]
        {
            use std::os::windows::ffi::OsStrExt;
            use windows_sys::Win32::Storage::FileSystem::MoveFileExW;
            let wide = |path: &Path| {
                path.as_os_str()
                    .encode_wide()
                    .chain(Some(0))
                    .collect::<Vec<_>>()
            };
            let (from, to) = (wide(&src), wide(&dst));
            if from[..from.len() - 1].contains(&0) || to[..to.len() - 1].contains(&0) {
                return Err(std::io::ErrorKind::InvalidInput.into());
            }
            // SAFETY: both paths are live NUL-terminated UTF-16 buffers.
            // Zero flags prohibit replacing an existing destination.
            if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), 0) } == 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        #[cfg(not(any(
            windows,
            target_os = "linux",
            target_os = "android",
            target_vendor = "apple"
        )))]
        return Err(std::io::ErrorKind::Unsupported.into());
        #[cfg(any(
            windows,
            target_os = "linux",
            target_os = "android",
            target_vendor = "apple"
        ))]
        Ok(())
    })
    .await
    .map_err(|error| new_std_io_error(error.into()))?
    .map_err(new_std_io_error)
}

async fn resolve_provider(
    provider: &dyn FileIOProvider,
    path: &str,
) -> crate::Result<(Operator, String)> {
    let (op, relative_path) = provider.create(path).await?;
    validate_object_path(path, &relative_path)?;
    Ok((op, relative_path))
}

async fn resolve_provider_with_cache_namespace(
    provider: &dyn FileIOProvider,
    path: &str,
) -> crate::Result<(Operator, String, Option<String>)> {
    let (op, relative_path, cache_namespace) = provider.create_with_cache_namespace(path).await?;
    validate_object_path(path, &relative_path)?;
    Ok((op, relative_path, cache_namespace))
}

pub(super) fn reject_dot_segments(relative_path: &str) -> Result<()> {
    // OpenDAL 0.60 removes standalone dot segments even for object keys.
    // Check before resolving the key so writes and deletes cannot alias it.
    if relative_path.split('/').any(|part| part == ".") {
        return Err(Error::ConfigInvalid {
            message: "Object path contains a standalone dot segment".into(),
        });
    }
    Ok(())
}

pub(super) fn validate_object_path(path: &str, relative_path: &str) -> Result<()> {
    if !path.starts_with("file:/") {
        reject_dot_segments(relative_path)?;
    }
    // Providers may represent a bucket root (s3://bucket) as "/".
    if relative_path == "/" && !path.ends_with("//") {
        return Ok(());
    }
    // Filesystem paths retain their existing separator normalization. Object
    // keys must not silently resolve to another object through OpenDAL's path
    // normalization (e.g. `a//b` -> `a/b` or `key ` -> `key`).
    if path.contains("://")
        && !path.starts_with("file:/")
        && !relative_path.is_empty()
        && (relative_path.starts_with('/')
            || relative_path.contains("//")
            || relative_path.trim() != relative_path)
    {
        return Err(Error::ConfigInvalid {
            message: "Object path would be changed by OpenDAL normalization".to_string(),
        });
    }
    Ok(())
}

// A trailing slash protects whitespace in a directory name before path
// resolution. File operations must reject the same ambiguous spelling.
fn directory_path(path: &str) -> std::borrow::Cow<'_, str> {
    if path.ends_with(char::is_whitespace) {
        format!("{path}/").into()
    } else {
        path.into()
    }
}

fn listing_base_path(path: &str, relative_path: &str) -> Result<String> {
    if relative_path.is_empty() || relative_path == "/" {
        return Ok(path.to_string());
    }
    if let Some(base) = path.strip_suffix(relative_path) {
        if base.is_empty() || base.ends_with('/') {
            return Ok(base.to_string());
        }
    }
    // Windows filesystem paths only change separators. Try the original path
    // first, since backslashes are literal filename characters on POSIX.
    if looks_like_windows_drive_path(path) || (cfg!(windows) && path.starts_with("file:/")) {
        let normalized = path.replace('\\', "/");
        if let Some(base) = normalized.strip_suffix(relative_path) {
            if base.is_empty() || base.ends_with('/') {
                return Ok(base.to_string());
            }
        }
    }
    Err(Error::ConfigInvalid {
        message: "Cannot list a path whose resolved relative path is not a component suffix"
            .to_string(),
    })
}

fn status_path(base_path: &str, entry_path: &str) -> String {
    if base_path.ends_with('/') || entry_path.starts_with('/') {
        format!("{base_path}{entry_path}")
    } else {
        format!("{base_path}/{entry_path}")
    }
}

// Only these object stores enforce create-only writes on both PUT and
// multipart completion. A check before opening a writer would race.
fn supports_conditional_upload(scheme: &str) -> bool {
    matches!(scheme, "s3" | "oss" | "jindo" | "oss-cpp" | "gcs")
}

fn cache_object_path(namespace: &str, op: &Operator, relative_path: &str) -> String {
    let info = op.info();
    format!(
        "{}\0{}\0{}\0{}\0{}",
        namespace,
        info.scheme(),
        info.name(),
        info.root(),
        relative_path.trim_start_matches('/')
    )
}

fn storage_cache_namespace(props: &HashMap<String, String>) -> Arc<str> {
    // Credentials may rotate while the storage namespace stays unchanged.
    // Endpoints identify storage without coupling cache reuse to credentials.
    // The complete cache key already includes the operator's canonical scheme;
    // hashing the builder scheme here would split equivalent storage aliases.
    let mut endpoints = props
        .iter()
        .filter(|(key, _)| key.to_ascii_lowercase().ends_with("endpoint"))
        .collect::<Vec<_>>();
    endpoints.sort_unstable_by_key(|(key, _)| *key);

    let mut digest = Sha256::new();
    for (key, value) in endpoints {
        let key = key.to_ascii_lowercase();
        let value = value.trim_end_matches('/');
        digest.update((key.len() as u64).to_le_bytes());
        digest.update(key);
        digest.update((value.len() as u64).to_le_bytes());
        digest.update(value);
    }
    Arc::from(hex::encode(digest.finalize()))
}

/// Whether `path` begins with a Windows drive specifier such as `C:\` or `C:/`.
pub(crate) fn looks_like_windows_drive_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'\\' | b'/')
}

#[derive(Debug)]
pub struct FileIOBuilder {
    scheme_str: Option<String>,
    props: HashMap<String, String>,
    // Unset uses properties; Some(None) preserves the caller's decision to disable caching.
    cache: Option<Option<Arc<LocalCache>>>,
    file_format_metadata_cache: Option<Arc<FileFormatMetadataCacheContext>>,
    global_index_cache: Option<Arc<GlobalIndexCacheContext>>,
    operator: Option<Operator>,
    provider: Option<Arc<dyn FileIOProvider>>,
}

impl FileIOBuilder {
    pub fn new(scheme_str: impl ToString) -> Self {
        Self {
            scheme_str: Some(scheme_str.to_string()),
            props: HashMap::default(),
            cache: None,
            file_format_metadata_cache: None,
            global_index_cache: None,
            operator: None,
            provider: None,
        }
    }

    pub(crate) fn into_parts(self) -> (String, HashMap<String, String>, Option<Operator>) {
        (
            self.scheme_str.unwrap_or_default(),
            self.props,
            self.operator,
        )
    }

    /// Uses a caller-provided opendal operator as a **filesystem** backend instead of building
    /// one from the scheme: embedders bring a customized local-filesystem service without
    /// registering a scheme. Paths are resolved with the local-filesystem rules — absolute
    /// paths, `file:` URLs, and Windows drive paths — and handed to the operator in relative
    /// form, so the operator's root decides what they resolve against. Scheme'd paths
    /// (`s3://…`, `oss://…`) are rejected rather than misresolved: an object-store operator
    /// needs bucket/scheme resolution this hook deliberately does not provide.
    /// Snapshot publication requires atomic no-replace publication from the operator.
    /// Filesystem conditional writes alone expose incomplete files; use the built-in
    /// `file` backend or a catalog SnapshotCommit when conditional rename is unavailable.
    pub fn with_fs_operator(mut self, operator: Operator) -> Self {
        self.operator = Some(operator);
        self
    }

    /// Use an application-managed provider instead of built-in storage.
    ///
    /// The provider receives original paths, regardless of the builder's scheme.
    /// Storage properties are not parsed and no built-in storage feature is
    /// required. Combining this with [`Self::with_fs_operator`] is an error.
    pub fn with_provider(mut self, provider: Arc<dyn FileIOProvider>) -> Self {
        self.provider = Some(provider);
        self
    }

    pub fn with_prop(mut self, key: impl ToString, value: impl ToString) -> Self {
        self.props.insert(key.to_string(), value.to_string());
        self
    }

    pub fn with_props(
        mut self,
        args: impl IntoIterator<Item = (impl ToString, impl ToString)>,
    ) -> Self {
        self.props
            .extend(args.into_iter().map(|e| (e.0.to_string(), e.1.to_string())));
        self
    }

    /// Use the caller's cache decision, including an explicitly disabled cache.
    pub(crate) fn with_local_cache(mut self, cache: impl Into<Option<Arc<LocalCache>>>) -> Self {
        self.cache = Some(cache.into());
        self
    }

    #[cfg(test)]
    pub(crate) fn with_file_format_metadata_cache(
        mut self,
        cache: Arc<FileFormatMetadataCacheContext>,
    ) -> Self {
        self.file_format_metadata_cache = Some(cache);
        self
    }

    pub(crate) fn with_cache_context(mut self, cache: FileIOCacheContext) -> Self {
        self.file_format_metadata_cache = Some(cache.file_format_metadata_cache);
        self.global_index_cache = Some(cache.global_index_cache);
        self
    }

    pub fn build(mut self) -> crate::Result<FileIO> {
        let cache = match &self.cache {
            Some(cache) => cache.clone(),
            None => super::cache::create_local_cache(&crate::common::Options::from_map(
                self.props.clone(),
            ))?,
        };
        let cache_namespace = storage_cache_namespace(&self.props);
        let file_format_metadata_cache = self
            .file_format_metadata_cache
            .take()
            .map(Ok)
            .unwrap_or_else(|| FileFormatMetadataCacheContext::from_props(&self.props))?;
        let global_index_cache = self
            .global_index_cache
            .take()
            .map(Ok)
            .unwrap_or_else(|| GlobalIndexCacheContext::from_props(&self.props))?;
        #[cfg(feature = "storage-oss")]
        let oss_signing = (self.provider.is_none()
            && self.operator.is_none()
            && self
                .scheme_str
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case("oss")))
        .then(|| Arc::new(super::oss_presign::SigningOptions::new(&self.props)));
        let backend = if let Some(provider) = self.provider.take() {
            if self.operator.is_some() {
                return Err(Error::ConfigInvalid {
                    message: "with_provider and with_fs_operator cannot be combined".to_string(),
                });
            }
            FileIOBackend::Provider {
                provider,
                requires_parent_dir: true,
            }
        } else {
            FileIOBackend::Storage(Arc::new(Storage::build(self)?))
        };
        Ok(FileIO {
            #[cfg(feature = "storage-oss")]
            oss_signing,
            backend,
            cache_namespace,
            cache,
            file_format_metadata_cache,
            global_index_cache,
        })
    }
}

#[async_trait::async_trait]
pub trait FileRead: Send + Sync + Unpin + 'static {
    async fn read(&self, range: Range<u64>) -> crate::Result<Bytes>;

    #[doc(hidden)]
    #[deprecated(note = "BLOB index caching no longer uses numeric FileIO namespaces")]
    fn cache_namespace(&self) -> Option<usize> {
        None
    }

    /// Stable identity of an immutable file within the catalog. Include the
    /// storage location so distinct files cannot collide.
    fn cache_key(&self) -> Option<&str> {
        None
    }

    #[doc(hidden)]
    fn file_format_metadata_cache(&self) -> Option<&(dyn Any + Send + Sync)> {
        None
    }
}

#[async_trait::async_trait]
impl FileRead for opendal::Reader {
    async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
        Ok(opendal::Reader::read(self, range).await?.to_bytes())
    }
}

enum InputFileReader {
    Direct {
        reader: opendal::Reader,
        cache_key: Option<String>,
        file_format_metadata_cache: Arc<FileFormatMetadataCacheContext>,
    },
    Cached {
        reader: CachedFileReader,
        source: opendal::Reader,
        cache_key: String,
        file_format_metadata_cache: Arc<FileFormatMetadataCacheContext>,
    },
}

#[async_trait::async_trait]
impl FileRead for InputFileReader {
    async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
        match self {
            Self::Direct { reader, .. } => FileRead::read(reader, range).await,
            Self::Cached { reader, .. } => FileRead::read(reader, range).await,
        }
    }

    fn cache_key(&self) -> Option<&str> {
        match self {
            Self::Direct { cache_key, .. } => cache_key.as_deref(),
            Self::Cached { cache_key, .. } => Some(cache_key),
        }
    }

    fn file_format_metadata_cache(&self) -> Option<&(dyn Any + Send + Sync)> {
        match self {
            Self::Direct {
                file_format_metadata_cache,
                ..
            }
            | Self::Cached {
                file_format_metadata_cache,
                ..
            } => Some(file_format_metadata_cache.as_ref()),
        }
    }
}

const FILE_WRITE_CHUNK_SIZE: usize = 8 * 1024 * 1024;

#[async_trait::async_trait]
pub trait FileWrite: Send + Unpin + 'static {
    async fn write(&mut self, bs: Bytes) -> crate::Result<()>;

    /// Write a borrowed slice. Outputs that buffer beyond this call can take
    /// ownership of a copy of the slice through the default implementation.
    fn write_slice<'a>(&'a mut self, bytes: &'a [u8]) -> BoxFuture<'a, crate::Result<()>> {
        self.write(Bytes::copy_from_slice(bytes))
    }

    /// Drain stream-level buffering without closing or publishing the file.
    /// Writers whose `write` already drains their stream need no extra work.
    async fn flush(&mut self) -> crate::Result<()> {
        Ok(())
    }

    async fn close(&mut self) -> crate::Result<()>;
}

#[async_trait::async_trait]
impl FileWrite for opendal::Writer {
    async fn write(&mut self, bs: Bytes) -> crate::Result<()> {
        Ok(opendal::Writer::write(self, bs).await?)
    }

    async fn close(&mut self) -> crate::Result<()> {
        opendal::Writer::close(self).await?;
        Ok(())
    }
}

struct CacheInvalidatingWriter {
    delegate: Box<dyn FileWrite>,
    cache: Arc<LocalCache>,
    path: String,
    delegate_closed: bool,
}

/// OpenDAL's local position writer retains its last write until close. Use a
/// flushable stream for the built-in local filesystem only; custom operators
/// and providers must continue to execute their own storage implementations.
struct LocalFileWriter {
    path: PathBuf,
    state: LocalFileWriteState,
    staged: Vec<Bytes>,
    staged_bytes: usize,
    buffer_capacity: usize,
}

enum LocalFileWriteState {
    Unopened,
    Opening(BoxFuture<'static, std::io::Result<tokio::fs::File>>),
    Open {
        file: tokio::io::BufWriter<tokio::fs::File>,
        pending: Buffer,
    },
    Closed,
}

impl LocalFileWriter {
    fn new(op: &Operator, relative_path: &str, buffer_capacity: usize) -> crate::Result<Self> {
        use std::path::{Component, Path};

        let relative_path = normalize_path(relative_path);
        if relative_path.ends_with('/') {
            return Err(opendal::Error::new(
                opendal::ErrorKind::IsADirectory,
                "write path is a directory",
            )
            .into());
        }
        let relative = Path::new(&relative_path);
        if relative.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        }) {
            return Err(opendal::Error::new(
                opendal::ErrorKind::NotFound,
                "path escapes the configured root",
            )
            .into());
        }
        Ok(Self {
            path: Path::new(&op.info().root()).join(relative),
            state: LocalFileWriteState::Unopened,
            staged: Vec::new(),
            staged_bytes: 0,
            buffer_capacity,
        })
    }

    async fn open_and_drain(
        &mut self,
    ) -> crate::Result<&mut tokio::io::BufWriter<tokio::fs::File>> {
        if matches!(self.state, LocalFileWriteState::Unopened) {
            let path = self.path.clone();
            // Retain the in-flight open if a caller cancels the drain and later retries.
            self.state = LocalFileWriteState::Opening(Box::pin(async move {
                if let Some(parent) = path.parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }
                tokio::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(path)
                    .await
            }));
        }
        if let LocalFileWriteState::Opening(open) = &mut self.state {
            self.state = match open.await {
                Ok(file) => {
                    self.staged_bytes = 0;
                    LocalFileWriteState::Open {
                        file: tokio::io::BufWriter::with_capacity(self.buffer_capacity, file),
                        pending: std::mem::take(&mut self.staged).into(),
                    }
                }
                Err(error) => {
                    self.state = LocalFileWriteState::Unopened;
                    return Err(new_std_io_error(error).into());
                }
            };
        }
        let LocalFileWriteState::Open { file, pending } = &mut self.state else {
            return Err(new_std_io_error(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "local BLOB writer is closed",
            ))
            .into());
        };
        if !pending.is_empty() {
            // The buffer advances after each write so a resumed drain keeps its position.
            file.get_mut()
                .write_all_buf(pending)
                .await
                .map_err(new_std_io_error)?;
            *pending = Buffer::default();
        }
        Ok(file)
    }

    fn can_stage(&self, length: usize) -> bool {
        // Keep a full chunk staged until the next nonempty write, like OpenDAL.
        matches!(self.state, LocalFileWriteState::Unopened)
            && length <= FILE_WRITE_CHUNK_SIZE - self.staged_bytes
    }

    fn stage(&mut self, bytes: Bytes) {
        if !bytes.is_empty() {
            self.staged_bytes += bytes.len();
            self.staged.push(bytes);
        }
    }

    async fn write_bytes(&mut self, bytes: &[u8]) -> crate::Result<()> {
        if !bytes.is_empty() {
            self.open_and_drain()
                .await?
                .write_all(bytes)
                .await
                .map_err(new_std_io_error)?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl FileWrite for LocalFileWriter {
    async fn write(&mut self, bytes: Bytes) -> crate::Result<()> {
        if self.can_stage(bytes.len()) {
            self.stage(bytes);
            Ok(())
        } else {
            self.write_bytes(&bytes).await
        }
    }

    fn write_slice<'a>(&'a mut self, bytes: &'a [u8]) -> BoxFuture<'a, crate::Result<()>> {
        Box::pin(async move {
            if self.can_stage(bytes.len()) {
                self.stage(Bytes::copy_from_slice(bytes));
                Ok(())
            } else {
                self.write_bytes(bytes).await
            }
        })
    }

    async fn flush(&mut self) -> crate::Result<()> {
        if matches!(self.state, LocalFileWriteState::Closed)
            || matches!(self.state, LocalFileWriteState::Unopened) && self.staged.is_empty()
        {
            return Ok(());
        }
        self.open_and_drain()
            .await?
            .flush()
            .await
            .map_err(new_std_io_error)?;
        Ok(())
    }

    async fn close(&mut self) -> crate::Result<()> {
        if !matches!(self.state, LocalFileWriteState::Closed) {
            let file = self.open_and_drain().await?;
            file.flush().await.map_err(new_std_io_error)?;
            file.get_ref().sync_all().await.map_err(new_std_io_error)?;
            self.state = LocalFileWriteState::Closed;
        }
        Ok(())
    }
}

/// Buffer outside OpenDAL's write generator so flush can drain the pending
/// stream without closing it. Backend multipart uploads still publish on close.
struct FlushableFileWriter {
    delegate: opendal::Writer,
    pending: Vec<Bytes>,
    pending_bytes: usize,
}

#[async_trait::async_trait]
impl FileWrite for FlushableFileWriter {
    async fn write(&mut self, bytes: Bytes) -> crate::Result<()> {
        // OpenDAL's non-contiguous buffer does not skip empty segments. Keep
        // empty collection indexes out so the backend can always advance.
        if bytes.is_empty() {
            return Ok(());
        }
        self.pending_bytes += bytes.len();
        self.pending.push(bytes);
        if self.pending_bytes >= FILE_WRITE_CHUNK_SIZE {
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> crate::Result<()> {
        if !self.pending.is_empty() {
            self.pending_bytes = 0;
            self.delegate
                .write(std::mem::take(&mut self.pending))
                .await?;
        }
        Ok(())
    }

    async fn close(&mut self) -> crate::Result<()> {
        self.flush().await?;
        self.delegate.close().await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl FileWrite for CacheInvalidatingWriter {
    async fn write(&mut self, bs: Bytes) -> crate::Result<()> {
        self.delegate.write(bs).await
    }

    fn write_slice<'a>(&'a mut self, bytes: &'a [u8]) -> BoxFuture<'a, crate::Result<()>> {
        self.delegate.write_slice(bytes)
    }

    async fn flush(&mut self) -> crate::Result<()> {
        self.delegate.flush().await?;
        self.cache.invalidate_path(&self.path).await?;
        Ok(())
    }

    async fn close(&mut self) -> crate::Result<()> {
        if !self.delegate_closed {
            self.delegate.close().await?;
            self.delegate_closed = true;
        }
        self.cache.invalidate_path(&self.path).await?;
        Ok(())
    }
}

/// Async streaming writer trait for format-level writers (e.g. parquet).
pub trait AsyncFileWrite: tokio::io::AsyncWrite + Unpin + Send {}

impl<T: tokio::io::AsyncWrite + Unpin + Send> AsyncFileWrite for T {}

struct CacheInvalidatingAsyncWriter {
    delegate: Box<dyn AsyncFileWrite>,
    cache: Arc<LocalCache>,
    path: String,
    delegate_shutdown: bool,
    invalidation: Option<Pin<Box<dyn Future<Output = crate::Result<()>> + Send>>>,
}

impl tokio::io::AsyncWrite for CacheInvalidatingAsyncWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut *self.delegate).poll_write(context, buffer)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.delegate).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        if !self.delegate_shutdown {
            match Pin::new(&mut *self.delegate).poll_shutdown(context) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {
                    self.delegate_shutdown = true;
                    let cache = self.cache.clone();
                    let path = self.path.clone();
                    self.invalidation =
                        Some(Box::pin(async move { cache.invalidate_path(&path).await }));
                }
            }
        }

        if let Some(invalidation) = &mut self.invalidation {
            match invalidation.as_mut().poll(context) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(())) => self.invalidation = None,
                Poll::Ready(Err(error)) => {
                    // A retry must retry invalidation, not report successful
                    // shutdown merely because the delegate is already closed.
                    let cache = self.cache.clone();
                    let path = self.path.clone();
                    self.invalidation =
                        Some(Box::pin(async move { cache.invalidate_path(&path).await }));
                    return Poll::Ready(Err(std::io::Error::other(error)));
                }
            }
        }
        Poll::Ready(Ok(()))
    }
}

#[derive(Clone, Debug)]
pub struct FileStatus {
    pub size: u64,
    pub is_dir: bool,
    pub path: String,
    pub last_modified: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug)]
enum FileSource {
    Static {
        op: Operator,
        relative_path: String,
        cache_path: String,
        local_fs: bool,
    },
    Provider(Arc<dyn FileIOProvider>),
}

impl FileSource {
    async fn resolve(&self, path: &str) -> crate::Result<(Operator, String, Option<String>)> {
        match self {
            Self::Provider(provider) => {
                let (op, relative_path, resolved_namespace) =
                    resolve_provider_with_cache_namespace(provider.as_ref(), path).await?;
                let cache_path = resolved_namespace
                    .map(|namespace| cache_object_path(&namespace, &op, &relative_path));
                Ok((op, relative_path, cache_path))
            }
            Self::Static {
                op,
                relative_path,
                cache_path,
                ..
            } => Ok((op.clone(), relative_path.clone(), Some(cache_path.clone()))),
        }
    }
}

#[derive(Debug)]
pub struct InputFile {
    source: FileSource,
    path: String,
    file_format_metadata_cache: Arc<FileFormatMetadataCacheContext>,
    cache: Option<Arc<LocalCache>>,
}

impl InputFile {
    pub fn location(&self) -> &str {
        &self.path
    }

    pub async fn exists(&self) -> crate::Result<bool> {
        let (op, relative_path, _) = self.source.resolve(&self.path).await?;
        Ok(op.exists(&relative_path).await?)
    }

    pub async fn metadata(&self) -> crate::Result<FileStatus> {
        let (op, relative_path, _) = self.source.resolve(&self.path).await?;
        let meta = op.stat(&relative_path).await?;

        Ok(FileStatus {
            size: meta.content_length(),
            is_dir: meta.is_dir(),
            path: self.path.clone(),
            last_modified: meta
                .last_modified()
                .map(|v| DateTime::<Utc>::from(SystemTime::from(v))),
        })
    }

    pub async fn read(&self) -> crate::Result<Bytes> {
        let (op, relative_path, cache_path) = self.source.resolve(&self.path).await?;
        let (Some(cache), Some(cache_path)) = (&self.cache, cache_path) else {
            return Ok(op.read(&relative_path).await?.to_bytes());
        };
        let read_token = cache.read_token(&cache_path);
        if let Some(bytes) = cache.read_cached_small_file(&cache_path, &read_token).await {
            return Ok(bytes);
        }
        let size = if let Some(size) = cache.file_size(&cache_path, &read_token).await {
            size
        } else {
            let size = op.stat(&relative_path).await?.content_length();
            cache.put_file_size(&cache_path, size, &read_token).await;
            size
        };
        let delegate = Arc::new(range_reader::open(&op, &relative_path).await?);
        CachedFileReader::new_with_token(delegate, &cache_path, size, cache.clone(), read_token)
            .read_full()
            .await
    }

    pub async fn reader(&self) -> crate::Result<impl FileRead> {
        self.reader_with_size_hint(None).await
    }

    /// Read an immutable file using its exact recorded length, as for data files.
    pub(crate) async fn read_with_size(&self, size: u64) -> crate::Result<Bytes> {
        let bytes = match self.reader_with_size_hint(Some(size)).await? {
            InputFileReader::Direct { reader, .. } => FileRead::read(&reader, 0..size).await?,
            InputFileReader::Cached { reader, .. } => reader.read_full().await?,
        };
        if bytes.len() as u64 != size {
            return Err(Error::DataInvalid {
                message: format!(
                    "File '{}' has length {}, expected {size}",
                    self.path,
                    bytes.len()
                ),
                source: None,
            });
        }
        Ok(bytes)
    }

    /// Reuse only complete objects published under immutable manifest names.
    /// The snapshot and applicable predicates are resolved by each reader.
    pub(crate) async fn read_manifest(&self, size: Option<u64>) -> crate::Result<Bytes> {
        // Providers can change namespaces between reads. Local and memory
        // stores allow replacing a manifest in place. An explicit block cache
        // must retain control of its own read policy.
        if let FileSource::Static {
            op,
            cache_path,
            local_fs: false,
            ..
        } = &self.source
        {
            if self.cache.is_none() && op.info().scheme() != "memory" {
                return self.read_cached_manifest(cache_path, size).await;
            }
        }
        self.read_manifest_object(size).await
    }

    async fn read_manifest_object(&self, size: Option<u64>) -> crate::Result<Bytes> {
        match size {
            Some(len) => self.read_with_size(len).await,
            None => self.read().await,
        }
    }

    async fn read_cached_manifest(
        &self,
        cache_path: &str,
        size: Option<u64>,
    ) -> crate::Result<Bytes> {
        let Some(cache) = self.file_format_metadata_cache.metadata_cache() else {
            return self.read_manifest_object(size).await;
        };
        if size.is_some_and(|len| len > cache.max_bytes() as u64) {
            return self.read_manifest_object(size).await;
        }
        let file = self.file_format_metadata_cache.scoped_key(cache_path);
        let key_bytes = file.capacity();
        let bytes = cache
            .get_or_try_insert_with(
                Some(FormatKey::Manifest { file, size }),
                key_bytes,
                || async { self.read_manifest_object(size).await.map(Arc::new) },
                Bytes::len,
            )
            .await?;
        Ok((*bytes).clone())
    }

    /// Open an immutable file using the length recorded in its manifest.
    pub(crate) async fn reader_with_size(&self, size: u64) -> crate::Result<impl FileRead> {
        self.reader_with_size_hint(Some(size)).await
    }

    /// Report the effective local block boundary for R-tree range planning.
    /// A configured cache may exclude this path or have no storage key for it.
    pub(crate) async fn reader_with_size_and_block_size(
        &self,
        size: u64,
    ) -> crate::Result<(impl FileRead, Option<u64>)> {
        let reader = self.reader_with_size_hint(Some(size)).await?;
        let block_size = match &reader {
            InputFileReader::Cached { reader, .. } => Some(reader.block_size()),
            InputFileReader::Direct { .. } => None,
        };
        Ok((reader, block_size))
    }

    /// Read up to `max_len` bytes from the start of an immutable file.
    /// On a cache miss, the cache entry covers only the prefix.
    pub(crate) async fn read_prefix_with_cache(
        &self,
        size: u64,
        max_len: u64,
    ) -> crate::Result<Bytes> {
        let length = size.min(max_len);
        match self.reader_with_size_hint(Some(size)).await? {
            InputFileReader::Direct { reader, .. } => FileRead::read(&reader, 0..length).await,
            InputFileReader::Cached { reader, .. } => reader.read_prefix(length).await,
        }
    }

    /// Read a range and return the size reported by storage, if present.
    /// Reuse cached bytes when available. On a miss, read just the range and leave the cache alone.
    pub(crate) async fn read_range_with_reported_size(
        &self,
        range: Range<u64>,
        size_hint: u64,
    ) -> crate::Result<(Bytes, Option<u64>)> {
        let reader = self.reader_with_size_hint(Some(size_hint)).await?;
        let source = match &reader {
            InputFileReader::Direct { reader, .. } => reader,
            InputFileReader::Cached { reader, source, .. } => {
                if let Some(bytes) = reader.read_cached_range(range.clone()).await {
                    return Ok((bytes, None));
                }
                source
            }
        };
        let bytes = FileRead::read(source, range).await?;
        let reported_size = source
            .metadata()
            .filter(|meta| meta.is_file())
            .map(opendal::Metadata::content_length);
        Ok((bytes, reported_size))
    }

    async fn reader_with_size_hint(&self, size: Option<u64>) -> crate::Result<InputFileReader> {
        let (op, relative_path, cache_path) = self.source.resolve(&self.path).await?;
        let cache_key = match &cache_path {
            Some(path) if op.info().scheme() == "memory" => {
                // OpenDAL's address-based Memory name can be recycled. Keep
                // parsed metadata context-local without changing block-cache
                // keys or invalidation for operators shared by several FileIOs.
                Some(self.file_format_metadata_cache.scoped_key(path))
            }
            Some(path) => Some(path.clone()),
            // Manifest-backed files have immutable names. Keep this fallback
            // separate from the storage keys used by the local block cache.
            None => size.map(|_| format!("path:{}", self.path)),
        };
        let reader = range_reader::open(&op, &relative_path).await?;
        let (Some(cache), Some(cache_path)) = (&self.cache, cache_path.as_ref()) else {
            return Ok(InputFileReader::Direct {
                reader,
                cache_key,
                file_format_metadata_cache: Arc::clone(&self.file_format_metadata_cache),
            });
        };
        let read_token = cache.read_token(cache_path);
        let size = if let Some(size) = size {
            size
        } else if let Some(size) = cache.file_size(cache_path, &read_token).await {
            size
        } else {
            let size = op.stat(&relative_path).await?.content_length();
            cache.put_file_size(cache_path, size, &read_token).await;
            size
        };
        Ok(InputFileReader::Cached {
            reader: CachedFileReader::new_with_token(
                Arc::new(reader.clone()),
                cache_path.as_str(),
                size,
                cache.clone(),
                read_token,
            ),
            source: reader,
            cache_key: cache_key.unwrap(),
            file_format_metadata_cache: Arc::clone(&self.file_format_metadata_cache),
        })
    }
}

#[derive(Debug, Clone)]
pub struct OutputFile {
    source: FileSource,
    path: String,
    file_format_metadata_cache: Arc<FileFormatMetadataCacheContext>,
    cache: Option<Arc<LocalCache>>,
}

impl OutputFile {
    pub fn location(&self) -> &str {
        &self.path
    }

    pub async fn exists(&self) -> crate::Result<bool> {
        let (op, relative_path, _) = self.source.resolve(&self.path).await?;
        Ok(op.exists(&relative_path).await?)
    }

    pub fn to_input_file(self) -> InputFile {
        let cache = self.cache.filter(|cache| cache.is_cacheable(&self.path));
        InputFile {
            source: self.source,
            path: self.path,
            file_format_metadata_cache: self.file_format_metadata_cache,
            cache,
        }
    }

    pub async fn write(&self, bs: Bytes) -> crate::Result<()> {
        let mut writer = self.writer().await?;
        writer.write(bs).await?;
        writer.close().await
    }

    pub async fn writer(&self) -> crate::Result<Box<dyn FileWrite>> {
        let (op, relative_path, cache_path) = self.source.resolve(&self.path).await?;
        let writer: Box<dyn FileWrite> = Box::new(
            op.writer_with(&relative_path)
                .chunk(FILE_WRITE_CHUNK_SIZE)
                .await?,
        );
        Ok(self.with_cache_invalidation(writer, cache_path))
    }

    /// Open a stream that can drain partial chunks before close.
    #[cfg(feature = "internal-api")]
    pub async fn flushable_writer(&self) -> crate::Result<Box<dyn FileWrite>> {
        self.blob_writer(true).await
    }

    /// Built-in local files can consume borrowed BLOB slices directly. A BLOB
    /// consumer needs a stream that can drain a partial chunk before close.
    pub(crate) async fn blob_writer(
        &self,
        require_flush: bool,
    ) -> crate::Result<Box<dyn FileWrite>> {
        let local = matches!(self.source, FileSource::Static { local_fs: true, .. });
        if !local && !require_flush {
            return self.writer().await;
        }
        let (op, relative_path, cache_path) = self.source.resolve(&self.path).await?;
        let writer: Box<dyn FileWrite> = if local {
            // Once open, batch small payloads with their record framing.
            // Larger payload slices can bypass the buffer.
            let capacity = if require_flush {
                FILE_WRITE_CHUNK_SIZE
            } else {
                256 * 1024
            };
            let mut writer = LocalFileWriter::new(&op, &relative_path, capacity)?;
            if require_flush {
                // A consumer can receive a descriptor before it requests a flush.
                writer.open_and_drain().await?;
            }
            Box::new(writer)
        } else {
            Box::new(FlushableFileWriter {
                delegate: op.writer(&relative_path).await?,
                pending: Vec::new(),
                pending_bytes: 0,
            })
        };
        Ok(self.with_cache_invalidation(writer, cache_path))
    }

    fn with_cache_invalidation(
        &self,
        writer: Box<dyn FileWrite>,
        cache_path: Option<String>,
    ) -> Box<dyn FileWrite> {
        let (Some(cache), Some(cache_path)) = (&self.cache, cache_path) else {
            return writer;
        };
        Box::new(CacheInvalidatingWriter {
            delegate: writer,
            cache: cache.clone(),
            path: cache_path,
            delegate_closed: false,
        })
    }

    /// Get an async streaming writer for format-level writes (e.g. parquet).
    pub(crate) async fn async_writer(&self) -> crate::Result<Box<dyn AsyncFileWrite>> {
        self.async_writer_with_concurrency(1).await
    }

    /// Streaming writer with an explicit multipart concurrency.
    ///
    /// Callers that do not pass a concurrency keep the historical single
    /// upload. Vector-index serialization uses eight so part uploads overlap
    /// while each chunk stays 8 MiB.
    pub(crate) async fn async_writer_with_concurrency(
        &self,
        concurrency: usize,
    ) -> crate::Result<Box<dyn AsyncFileWrite>> {
        let (op, relative_path, cache_path) = self.source.resolve(&self.path).await?;
        let writer: Box<dyn AsyncFileWrite> = Box::new(
            op.writer_with(&relative_path)
                .chunk(8 * 1024 * 1024)
                .concurrent(concurrency)
                .await?
                .into_futures_async_write()
                .compat_write(),
        );
        let (Some(cache), Some(cache_path)) = (&self.cache, cache_path) else {
            return Ok(writer);
        };
        Ok(Box::new(CacheInvalidatingAsyncWriter {
            delegate: writer,
            cache: cache.clone(),
            path: cache_path,
            delegate_shutdown: false,
            invalidation: None,
        }))
    }
}

#[cfg(test)]
pub(crate) mod multipart_test;

#[cfg(test)]
mod file_action_test {
    use std::collections::BTreeSet;
    use std::fs;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use tempfile::tempdir;

    use super::*;
    use bytes::Bytes;
    use opendal::raw::{
        oio, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite,
        RpCreateDir, RpPresign, RpRename, RpStat, Service, ServiceInfo, Servicer,
    };
    use opendal::{Capability, MetadataBuilder, OperationContext};

    #[cfg(feature = "storage-memory")]
    #[tokio::test]
    async fn dot_segments_cannot_overwrite_or_delete_an_object() -> Result<()> {
        let io = FileIO::from_path("memory:/")?.build()?;
        let key = "memory:/db/ckpt/READY";
        io.new_output(key)?
            .write(Bytes::from_static(b"old"))
            .await?;
        for alias in [
            "memory:/db/ckpt/./READY",
            "memory:/./db/ckpt/READY",
            "memory:///db/ckpt/./READY",
            "/db/ckpt/./READY",
        ] {
            let write = async {
                io.new_output(alias)?
                    .write(Bytes::from_static(b"new"))
                    .await
            }
            .await;
            assert!(matches!(write, Err(Error::ConfigInvalid { .. })));
            assert!(matches!(
                io.delete_file(alias).await,
                Err(Error::ConfigInvalid { .. })
            ));
            assert_eq!(io.new_input(key)?.read().await?, "old");
        }
        let hidden = "memory:///db/.hidden/file.parquet";
        io.new_output(hidden)?
            .write(Bytes::from_static(b"ok"))
            .await?;
        assert_eq!(io.new_input(hidden)?.read().await?, "ok");
        io.delete_file(hidden).await?;
        Ok(())
    }

    #[derive(Debug)]
    struct CountingListProvider {
        pulls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl FileIOProvider for CountingListProvider {
        async fn create(&self, _path: &str) -> crate::Result<(Operator, String)> {
            let service: Servicer = Arc::new(CountingListService {
                pulls: Arc::clone(&self.pulls),
                fork_error: None,
                stat_response: None,
            });
            Ok((
                Operator::from_parts(OperationContext::default(), service),
                "objects/".to_string(),
            ))
        }
    }

    #[derive(Debug)]
    struct CountingListService {
        pulls: Arc<AtomicUsize>,
        fork_error: Option<&'static str>,
        stat_response: Option<(Arc<AtomicUsize>, u64)>,
    }

    struct MetadataFreeReader;

    impl oio::Read for MetadataFreeReader {
        async fn open(
            &self,
            range: opendal::BytesRange,
        ) -> opendal::Result<(opendal::raw::RpRead, Box<dyn oio::ReadStreamDyn>)> {
            let (response, data) = self.read(range).await?;
            Ok((response, Box::new(data)))
        }

        async fn read(
            &self,
            range: opendal::BytesRange,
        ) -> opendal::Result<(opendal::raw::RpRead, opendal::Buffer)> {
            let data = Bytes::from_static(b"manifest");
            let range = range.to_content_range(data.len())?;
            Ok((opendal::raw::RpRead::default(), data.slice(range).into()))
        }
    }

    impl Service for CountingListService {
        type Reader = MetadataFreeReader;
        type Writer = ();
        type Lister = CountingLister;
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::with_scheme("counting")
        }

        fn hints(&self) -> opendal::Hints {
            opendal::Hints::new()
        }

        fn capability(&self) -> Capability {
            Capability::new()
                .with_read(true)
                .with_stat(true)
                .with_list(true)
                .with_list_with_recursive(true)
        }

        async fn create_dir(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpCreateDir,
        ) -> opendal::Result<RpCreateDir> {
            Err(unsupported_test_operation())
        }

        async fn stat(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpStat,
        ) -> opendal::Result<RpStat> {
            if let Some(message) = self.fork_error {
                return Err(fork_test_error(message));
            }
            if let Some((calls, size)) = &self.stat_response {
                calls.fetch_add(1, AtomicOrdering::SeqCst);
                return Ok(RpStat::new(MetadataBuilder::file(*size).build()));
            }
            Err(unsupported_test_operation())
        }

        fn read(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpRead,
        ) -> opendal::Result<Self::Reader> {
            Ok(MetadataFreeReader)
        }

        fn write(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpWrite,
        ) -> opendal::Result<Self::Writer> {
            Err(unsupported_test_operation())
        }

        fn delete(&self, _ctx: &OperationContext) -> opendal::Result<Self::Deleter> {
            Err(unsupported_test_operation())
        }

        fn list(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpList,
        ) -> opendal::Result<Self::Lister> {
            Ok(CountingLister {
                pulls: Arc::clone(&self.pulls),
                next: 0,
                fork_error: self.fork_error,
            })
        }

        fn copy(
            &self,
            _ctx: &OperationContext,
            _from: &str,
            _to: &str,
            _args: OpCopy,
        ) -> opendal::Result<Self::Copier> {
            Err(unsupported_test_operation())
        }

        async fn rename(
            &self,
            _ctx: &OperationContext,
            _from: &str,
            _to: &str,
            _args: OpRename,
        ) -> opendal::Result<RpRename> {
            Err(unsupported_test_operation())
        }

        async fn presign(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpPresign,
        ) -> opendal::Result<RpPresign> {
            Err(unsupported_test_operation())
        }
    }

    fn unsupported_test_operation() -> opendal::Error {
        opendal::Error::new(
            opendal::ErrorKind::Unsupported,
            "operation is not supported by the test service",
        )
    }

    fn fork_test_error(message: &'static str) -> opendal::Error {
        opendal::Error::new(opendal::ErrorKind::Unsupported, message)
    }

    struct CountingLister {
        pulls: Arc<AtomicUsize>,
        next: usize,
        fork_error: Option<&'static str>,
    }

    impl oio::List for CountingLister {
        async fn next(&mut self) -> opendal::Result<Option<oio::Entry>> {
            self.pulls.fetch_add(1, AtomicOrdering::SeqCst);
            if let Some(message) = self.fork_error {
                return Err(fork_test_error(message));
            }
            if self.next == 0 {
                self.next += 1;
                return Ok(Some(oio::Entry::new(
                    "objects/first.txt",
                    MetadataBuilder::file(1).build(),
                )));
            }

            Err(opendal::Error::new(
                opendal::ErrorKind::Unexpected,
                "limited listing polled past the requested row",
            ))
        }
    }

    #[tokio::test]
    async fn manifest_cache_respects_size_hints_budgets_and_failed_loads() {
        let path = "memory:/manifest-list-8ded1f09-fcda-489e-9167-582ac0f9f846-0";
        for (budget, cached) in [("0", false), ("1 b", false), ("1 mb", true)] {
            let io = FileIOBuilder::new("memory")
                .with_prop("cache.file-format-metadata.max-size", budget)
                .build()
                .unwrap();
            // Use the memory store to exercise the remote loader in isolation.
            let input = io.new_input(path).unwrap();
            assert!(input.read_cached_manifest(path, Some(3)).await.is_err());
            io.new_output(path)
                .unwrap()
                .write(Bytes::from_static(b"one"))
                .await
                .unwrap();
            assert_eq!(
                input.read_cached_manifest(path, Some(3)).await.unwrap(),
                "one"
            );
            io.delete_file(path).await.unwrap();
            let other = io.clone().new_input(path).unwrap();
            let again = other.read_cached_manifest(path, Some(3)).await;
            if cached {
                assert_eq!(again.unwrap(), "one");
            } else {
                assert!(again.is_err());
            }
            assert!(input.read_cached_manifest(path, Some(4)).await.is_err());
            let isolated = setup_memory_file_io().new_input(path).unwrap();
            assert!(isolated.read_cached_manifest(path, Some(3)).await.is_err());
        }
    }

    fn setup_memory_file_io() -> FileIO {
        FileIOBuilder::new("memory").build().unwrap()
    }

    #[test]
    fn presign_read_rejects_invalid_expiry_before_storage_access() {
        use std::time::Duration;
        for expires in [
            Duration::from_millis(999),
            Duration::from_secs(604_800) + Duration::from_nanos(1),
            Duration::MAX,
        ] {
            assert!(matches!(
                validate_presign_read(&(0..1), expires),
                Err(crate::Error::DataInvalid { .. })
            ));
        }
    }

    #[tokio::test]
    async fn test_read_with_size_rejects_truncated_files() {
        for mode in ["disabled", "memory", "disk", "shared"] {
            for block_size in [4, 16] {
                let directory = tempfile::tempdir().unwrap();
                let mut builder = FileIOBuilder::new("memory")
                    .with_prop(
                        CatalogOptions::LOCAL_CACHE_ENABLED,
                        (mode != "disabled").to_string(),
                    )
                    .with_prop(
                        CatalogOptions::LOCAL_CACHE_BLOCK_SIZE,
                        block_size.to_string(),
                    );
                if matches!(mode, "disk" | "shared") {
                    builder = builder.with_prop(
                        CatalogOptions::LOCAL_CACHE_DIR,
                        directory.path().to_str().unwrap(),
                    );
                }
                if mode == "shared" {
                    builder = builder
                        .with_prop(CatalogOptions::LOCAL_CACHE_SHARED, "true")
                        .with_prop(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "16 mb");
                }
                let io = builder.build().unwrap();
                let path = "memory:/known-size/manifest-test";
                io.new_output(path)
                    .unwrap()
                    .write(Bytes::from_static(b"manifest"))
                    .await
                    .unwrap();
                let input = io.new_input(path).unwrap();
                for state in ["cold", "warm"] {
                    assert!(input.read_with_size(9).await.is_err(), "{mode} {state}");
                    assert_eq!(input.read().await.unwrap(), "manifest");
                    assert_eq!(input.read_with_size(8).await.unwrap(), "manifest");
                }
            }
        }
    }

    #[tokio::test]
    async fn test_known_size_reads_without_response_metadata_skip_stat() {
        for block_size in ["4", "16"] {
            let calls = Arc::new(AtomicUsize::new(0));
            let service: Servicer = Arc::new(CountingListService {
                pulls: Arc::new(AtomicUsize::new(0)),
                fork_error: None,
                stat_response: Some((calls.clone(), 8)),
            });
            let io = FileIOBuilder::new("file")
                .with_fs_operator(Operator::from_parts(OperationContext::default(), service))
                .with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "true")
                .with_prop(CatalogOptions::LOCAL_CACHE_BLOCK_SIZE, block_size)
                .build()
                .unwrap();
            let input = io.new_input("file:///manifest-test").unwrap();
            assert_eq!(input.read_with_size(8).await.unwrap(), "manifest");
            assert_eq!(input.read().await.unwrap(), "manifest");
            assert_eq!(input.read_with_size(8).await.unwrap(), "manifest");

            let range_input = io.new_input("file:///manifest-range").unwrap();
            let reader = range_input.reader_with_size(8).await.unwrap();
            assert_eq!(reader.read(1..6).await.unwrap(), "anife");
            assert_eq!(calls.load(AtomicOrdering::SeqCst), 0);

            // Only a full read with no recorded or cached length needs a stat.
            assert_eq!(range_input.read().await.unwrap(), "manifest");
            assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn test_known_size_range_caches_partial_tail() {
        for block_size in ["4", "16"] {
            let io = FileIOBuilder::new("memory")
                .with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "true")
                .with_prop(CatalogOptions::LOCAL_CACHE_BLOCK_SIZE, block_size)
                .build()
                .unwrap();
            let path = "memory:/range/manifest-test";
            io.new_output(path)
                .unwrap()
                .write(Bytes::from_static(b"abcdef"))
                .await
                .unwrap();
            let input = io.new_input(path).unwrap();
            let reader = input.reader_with_size(6).await.unwrap();
            assert_eq!(reader.read(1..5).await.unwrap(), "bcde");
            let (bytes, reported_size) =
                input.read_range_with_reported_size(0..6, 6).await.unwrap();
            assert_eq!(bytes, "abcdef");
            assert_eq!(reported_size, None, "all blocks should be cache hits");
        }
    }

    #[tokio::test]
    async fn test_cached_prefix_does_not_establish_file_size() {
        let io = FileIOBuilder::new("memory")
            .with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "true")
            .with_prop(CatalogOptions::LOCAL_CACHE_BLOCK_SIZE, "4")
            .build()
            .unwrap();
        let path = "memory:/prefix/manifest-test";
        io.new_output(path)
            .unwrap()
            .write(Bytes::from_static(b"manifest"))
            .await
            .unwrap();
        let input = io.new_input(path).unwrap();
        assert_eq!(input.read_prefix_with_cache(8, 4).await.unwrap(), "mani");
        assert_eq!(input.read_with_size(4).await.unwrap(), "mani");
        assert_eq!(input.read().await.unwrap(), "manifest");
    }

    #[tokio::test]
    async fn test_range_reports_live_object_size_only_on_storage_reads() {
        let io = FileIOBuilder::new("memory")
            .with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "true")
            .with_prop(CatalogOptions::LOCAL_CACHE_BLOCK_SIZE, "4")
            .build()
            .unwrap();
        let path = "memory:/range-object-size/snapshot-1";
        let bytes = Bytes::from_static(b"abcdefgh");
        io.new_output(path)
            .unwrap()
            .write(bytes.clone())
            .await
            .unwrap();
        let input = io.new_input(path).unwrap();
        for _ in 0..2 {
            let (prefix, object_size) =
                input.read_range_with_reported_size(0..3, 12).await.unwrap();
            assert_eq!(prefix, bytes.slice(..3));
            assert_eq!(object_size, Some(8), "range misses must not fill the cache");
        }

        // Warm all blocks before checking the cache hit with a fresh reader.
        assert_eq!(input.read().await.unwrap(), bytes);
        let (prefix, object_size) = input.read_range_with_reported_size(2..6, 12).await.unwrap();
        assert_eq!(prefix, bytes.slice(2..6));
        assert_eq!(object_size, None);
    }

    #[tokio::test]
    async fn test_cached_prefix_obeys_file_invalidation() {
        let io = FileIOBuilder::new("memory")
            .with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "true")
            .with_prop(CatalogOptions::LOCAL_CACHE_BLOCK_SIZE, "4")
            .build()
            .unwrap();
        let path = "memory:/cached-prefix/snapshot-1";
        let input = io.new_input(path).unwrap();
        for bytes in [b"abcdefgh", b"12345678"] {
            io.new_output(path)
                .unwrap()
                .write(Bytes::from_static(bytes))
                .await
                .unwrap();
            let prefix = input.read_prefix_with_cache(8, 3).await.unwrap();
            assert_eq!(prefix.as_ref(), &bytes[..3]);
            let (exact, reported_size) =
                input.read_range_with_reported_size(0..3, 8).await.unwrap();
            assert_eq!(exact, prefix);
            assert_eq!(reported_size, Some(8));
        }
    }

    #[tokio::test]
    async fn test_known_size_shared_reader_preserves_invalidation() {
        use crate::common::Options;
        use crate::io::cache::LocalCacheConfig;
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new();
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        options.set("local-cache.shared", "true");
        options.set("local-cache.max-size", "16 mb");
        options.set(
            CatalogOptions::LOCAL_CACHE_DIR,
            dir.path().join("cache").to_string_lossy(),
        );
        options.set(CatalogOptions::LOCAL_CACHE_BLOCK_SIZE, "4");
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig::from_options(&options).unwrap().unwrap()).unwrap(),
        );
        let io = FileIOBuilder::new("file")
            .with_local_cache(cache)
            .build()
            .unwrap();
        let source_path = dir.path().join("snapshot-1");
        let path = local_file_path(&source_path);
        std::fs::write(&source_path, b"abcd").unwrap();
        let input = io.new_input(&path).unwrap();
        assert!(
            input.cache.is_some(),
            "the regression must exercise caching"
        );
        let reader = input.reader_with_size(4).await.unwrap();
        assert_eq!(reader.read(0..4).await.unwrap().as_ref(), b"abcd");
        // A hot read must not stat the source again.
        std::fs::rename(&source_path, dir.path().join("offline")).unwrap();
        assert!(input.reader().await.is_err());
        let reader = input.reader_with_size(4).await.unwrap();
        assert_eq!(reader.read(1..3).await.unwrap().as_ref(), b"bc");
        io.new_output(&path)
            .unwrap()
            .write(Bytes::from_static(b"wxyz"))
            .await
            .unwrap();
        let reader = input.reader_with_size(4).await.unwrap();
        assert_eq!(reader.read(1..3).await.unwrap().as_ref(), b"xy");
    }

    fn setup_fs_file_io() -> FileIO {
        FileIOBuilder::new("file").build().unwrap()
    }

    fn local_file_path(path: &std::path::Path) -> String {
        let normalized = path.to_string_lossy().replace('\\', "/");
        if normalized.starts_with('/') {
            format!("file:{normalized}")
        } else {
            format!("file:/{normalized}")
        }
    }

    async fn common_test_get_status(file_io: &FileIO, path: &str) {
        let output = file_io.new_output(path).unwrap();
        let mut writer = output.writer().await.unwrap();
        writer.write(Bytes::from("hello world")).await.unwrap();
        writer.close().await.unwrap();

        let status = file_io.get_status(path).await.unwrap();
        assert_eq!(status.size, 11);

        file_io.delete_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn test_exists_file_rejects_directories_and_missing_paths() {
        let directory = tempdir().unwrap();
        let io = FileIOBuilder::new("file").build().unwrap();
        let path = directory.path().join("empty");
        fs::write(&path, []).unwrap();
        assert!(io.exists_file(path.to_str().unwrap()).await.unwrap());
        assert!(!io
            .exists_file(directory.path().to_str().unwrap())
            .await
            .unwrap());
        assert!(io.exists(directory.path().to_str().unwrap()).await.unwrap());
        assert!(!io
            .exists_file(directory.path().join("missing").to_str().unwrap())
            .await
            .unwrap());
    }

    async fn common_test_exists(file_io: &FileIO, path: &str) {
        let output = file_io.new_output(path).unwrap();
        let mut writer = output.writer().await.unwrap();
        writer.write(Bytes::from("hello world")).await.unwrap();
        writer.close().await.unwrap();

        let exists = file_io.exists(path).await.unwrap();
        assert!(exists);

        file_io.delete_file(path).await.unwrap();
    }

    async fn common_test_delete_file(file_io: &FileIO, path: &str) {
        let output = file_io.new_output(path).unwrap();
        let mut writer = output.writer().await.unwrap();
        writer.write(Bytes::from("hello world")).await.unwrap();
        writer.close().await.unwrap();

        file_io.delete_file(path).await.unwrap();

        let exists = file_io.exists(path).await.unwrap();
        assert!(!exists);
    }

    async fn common_test_mkdirs(file_io: &FileIO, dir_path: &str) {
        file_io.mkdirs(dir_path).await.unwrap();

        let exists = file_io.exists(dir_path).await.unwrap();
        assert!(exists);

        let _ = fs::remove_dir_all(dir_path.strip_prefix("file:/").unwrap());
    }

    async fn common_test_rename(file_io: &FileIO, src: &str, dst: &str) {
        let output = file_io.new_output(src).unwrap();
        let mut writer = output.writer().await.unwrap();
        writer.write(Bytes::from("hello world")).await.unwrap();
        writer.close().await.unwrap();

        file_io.rename(src, dst).await.unwrap();

        let exists_old = file_io.exists(src).await.unwrap();
        let exists_new = file_io.exists(dst).await.unwrap();
        assert!(!exists_old);
        assert!(exists_new);

        file_io.delete_file(dst).await.unwrap();
    }

    async fn common_test_list_status_paths(file_io: &FileIO, dir_path: &str) {
        if let Some(local_dir) = dir_path.strip_prefix("file:/") {
            let _ = fs::remove_dir_all(local_dir);
        }

        file_io.mkdirs(dir_path).await.unwrap();

        let file_a = format!("{dir_path}a.txt");
        let file_b = format!("{dir_path}b.txt");
        for file in [&file_a, &file_b] {
            file_io
                .new_output(file)
                .unwrap()
                .write(Bytes::from("test data"))
                .await
                .unwrap();
        }

        let statuses = file_io.list_status(dir_path).await.unwrap();
        assert_eq!(statuses.len(), 2);

        let expected_paths: BTreeSet<String> =
            [file_a.clone(), file_b.clone()].into_iter().collect();
        let actual_paths: BTreeSet<String> =
            statuses.iter().map(|status| status.path.clone()).collect();
        assert_eq!(
            actual_paths, expected_paths,
            "list_status should return exact entry paths"
        );

        file_io.delete_dir(dir_path).await.unwrap();
    }

    #[tokio::test]
    async fn test_recursive_listing_stops_after_limit() {
        let pulls = Arc::new(AtomicUsize::new(0));
        let file_io = setup_memory_file_io().with_provider(Arc::new(CountingListProvider {
            pulls: Arc::clone(&pulls),
        }));

        let statuses = file_io
            .list_status_recursive_with_limit("counting:/objects/", Some(1))
            .await
            .unwrap();

        assert_eq!(statuses.len(), 1);
        assert_eq!(pulls.load(AtomicOrdering::SeqCst), 1);
    }

    #[tokio::test]
    async fn file_status_reads_preserve_fork_safety_error() {
        #[derive(Debug)]
        struct FixedProvider(Operator);

        #[async_trait::async_trait]
        impl FileIOProvider for FixedProvider {
            async fn create(&self, path: &str) -> crate::Result<(Operator, String)> {
                Ok((
                    self.0.clone(),
                    path.strip_prefix("counting:/").unwrap().to_string(),
                ))
            }
        }

        for message in [
            crate::error::JINDO_FORK_ERROR,
            crate::error::OSS_CPP_FORK_ERROR,
        ] {
            let service: Servicer = Arc::new(CountingListService {
                pulls: Arc::new(AtomicUsize::new(0)),
                fork_error: Some(message),
                stat_response: None,
            });
            let operator = Operator::from_parts(OperationContext::default(), service);
            let file_io = setup_memory_file_io().with_provider(Arc::new(FixedProvider(operator)));
            let error = file_io
                .get_status("counting:/objects/file")
                .await
                .unwrap_err();
            assert!(
                matches!(error, Error::ProcessForkUnsupported { .. }),
                "{error:?}"
            );

            let error = file_io.list_status("counting:/objects/").await.unwrap_err();
            assert!(matches!(error, Error::ProcessForkUnsupported { .. }));

            let snapshots =
                crate::table::SnapshotManager::new(file_io, "counting:/objects/table".to_string());
            let error = snapshots.get_latest_snapshot_id().await.unwrap_err();
            assert!(
                matches!(error, Error::ProcessForkUnsupported { .. }),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_recursive_listing_stream_yields_before_polling_next_entry() {
        let pulls = Arc::new(AtomicUsize::new(0));
        let file_io = setup_memory_file_io().with_provider(Arc::new(CountingListProvider {
            pulls: Arc::clone(&pulls),
        }));

        let mut statuses = file_io
            .list_status_recursive_stream("counting:/objects/", None)
            .await
            .unwrap();
        let first = statuses.try_next().await.unwrap().unwrap();

        assert!(first.path.ends_with("first.txt"));
        assert_eq!(pulls.load(AtomicOrdering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_delete_file_memory() {
        let file_io = setup_memory_file_io();
        common_test_delete_file(&file_io, "memory:/test_file_delete_mem").await;
    }

    #[tokio::test]
    async fn test_empty_path_should_return_error_for_exists_fs() {
        let file_io = setup_fs_file_io();
        let result = file_io.exists("").await;
        assert!(matches!(result, Err(Error::ConfigInvalid { .. })));
    }

    #[tokio::test]
    async fn test_empty_path_should_return_error_for_exists_memory() {
        let file_io = setup_memory_file_io();
        let result = file_io.exists("").await;
        assert!(matches!(result, Err(Error::ConfigInvalid { .. })));
    }

    #[tokio::test]
    async fn test_exists_dir_memory() {
        let file_io = setup_memory_file_io();

        file_io.mkdirs("memory:/empty").await.unwrap();
        assert!(file_io.exists_dir("memory:/empty").await.unwrap());

        file_io
            .new_output("memory:/markerless/child")
            .unwrap()
            .write(Bytes::from("data"))
            .await
            .unwrap();
        assert!(file_io.exists_dir("memory:/markerless").await.unwrap());

        assert!(!file_io.exists_dir("memory:/missing").await.unwrap());
    }

    #[tokio::test]
    async fn file_or_dir_status_recognizes_object_prefixes() {
        let io = setup_memory_file_io();
        assert!(io.new_output("memory:/dir/file ").is_err());
        assert!(io.new_output("memory:/ dir/file").is_err());
        io.mkdirs("memory:/empty").await.unwrap();
        io.new_output("memory:/implicit/child")
            .unwrap()
            .write(Bytes::from("data"))
            .await
            .unwrap();
        for path in ["memory:/empty", "memory:/implicit"] {
            let status = io.get_file_or_dir_status(path).await.unwrap();
            assert!(status.is_dir);
            assert_eq!(status.path, path);
        }
        assert!(io.delete_if_exists("memory:/empty", false).await.unwrap());
        assert!(!io.exists_dir("memory:/empty").await.unwrap());
        assert!(!io
            .delete_if_exists("memory:/implicit", false)
            .await
            .unwrap());
        assert!(io.exists("memory:/implicit/child").await.unwrap());
        io.new_output("memory:/implicit")
            .unwrap()
            .write(Bytes::from("file"))
            .await
            .unwrap();
        assert!(
            !io.get_file_or_dir_status("memory:/implicit")
                .await
                .unwrap()
                .is_dir
        );
        assert!(io
            .get_file_or_dir_status("memory:/missing")
            .await
            .unwrap_err()
            .is_file_not_found());
        assert!(io.delete_if_exists("memory:/implicit", true).await.unwrap());
        assert!(!io.exists("memory:/implicit").await.unwrap());
        assert!(io.exists("memory:/implicit/child").await.unwrap());
        assert!(io
            .delete_if_exists("memory:/implicit/", true)
            .await
            .unwrap());
        assert!(!io.exists("memory:/implicit/child").await.unwrap());
    }

    #[tokio::test]
    async fn test_memory_operator_reuse_across_file_io_calls() {
        let file_io = setup_memory_file_io();
        let path = "memory:/tmp/reuse_case";
        let dir = "memory:/tmp/";

        file_io
            .new_output(path)
            .unwrap()
            .write(Bytes::from("data"))
            .await
            .unwrap();

        assert!(file_io.exists(path).await.unwrap());
        assert_eq!(file_io.get_status(path).await.unwrap().size, 4);
        assert!(file_io
            .list_status(dir)
            .await
            .unwrap()
            .iter()
            .any(|status| status.path == path));

        file_io.delete_dir(dir).await.unwrap();
    }

    #[tokio::test]
    async fn test_memory_operator_not_shared_between_file_io_instances() {
        let file_io_1 = setup_memory_file_io();
        let file_io_2 = setup_memory_file_io();
        let path = "memory:/tmp/reuse_isolation_case";

        file_io_1
            .new_output(path)
            .unwrap()
            .write(Bytes::from("data"))
            .await
            .unwrap();

        assert!(file_io_1.exists(path).await.unwrap());
        assert!(!file_io_2.exists(path).await.unwrap());
    }

    #[tokio::test]
    async fn test_get_status_fs() {
        let file_io = setup_fs_file_io();
        common_test_get_status(&file_io, "file:/tmp/test_file_get_status_fs").await;
    }

    #[tokio::test]
    async fn test_exists_fs() {
        let file_io = setup_fs_file_io();
        common_test_exists(&file_io, "file:/tmp/test_file_exists_fs").await;
    }

    #[tokio::test]
    async fn test_delete_file_fs() {
        let file_io = setup_fs_file_io();
        common_test_delete_file(&file_io, "file:/tmp/test_file_delete_fs").await;
    }

    #[tokio::test]
    async fn test_mkdirs_fs() {
        let file_io = setup_fs_file_io();
        common_test_mkdirs(&file_io, "file:/tmp/test_fs_dir/").await;
    }

    #[cfg(feature = "storage-hdfs")]
    #[tokio::test]
    async fn hdfs_viewfs_keeps_listings_virtual_and_rejects_cross_mount_rename() {
        let io = FileIO::from_path("viewfs://prod/in")
            .unwrap()
            .with_props([
                ("fs.viewfs.mounttable.prod.link./in", "hdfs://nn1:8020/data"),
                (
                    "fs.viewfs.mounttable.prod.link./out",
                    "hdfs://nn2:8020/data",
                ),
            ])
            .build()
            .unwrap();
        let src = "viewfs://prod/in/partition";
        let dst = "viewfs://prod/out/partition";
        let (_, relative) = io.create(src).await.unwrap();
        let base = listing_base_path(src, &relative).unwrap();
        assert_eq!(
            status_path(&base, "partition/part-0"),
            "viewfs://prod/in/partition/part-0"
        );
        assert_ne!(
            io.cache_namespace_for_path(src).unwrap(),
            io.cache_namespace_for_path(dst).unwrap()
        );
        assert!(matches!(
            io.rename(src, dst).await,
            Err(Error::IoUnsupported { .. })
        ));
    }

    #[tokio::test]
    async fn test_rename_fs() {
        let file_io = setup_fs_file_io();
        common_test_rename(
            &file_io,
            "file:/tmp/test_file_fs_z",
            "file:/tmp/new_test_file_fs_o",
        )
        .await;
    }

    #[cfg(all(windows, feature = "storage-fs"))]
    #[tokio::test]
    async fn windows_drive_paths_and_file_uris_can_list_the_same_files() {
        let directory = tempdir().unwrap();
        let native = directory.path().to_string_lossy().into_owned();
        let forward = native.replace('\\', "/");
        let uri = url::Url::from_directory_path(directory.path()).unwrap();
        let file_io = FileIO::from_path(&native).unwrap().build().unwrap();
        file_io
            .new_output(&format!("{forward}/data"))
            .unwrap()
            .write(Bytes::from_static(b"value"))
            .await
            .unwrap();

        for root in [
            native,
            forward.clone(),
            uri.to_string(),
            format!("file:/{forward}"),
        ] {
            let entries = file_io.list_status(&root).await.unwrap();
            assert_eq!(entries.len(), 1, "{root}");
            let contents = file_io
                .new_input(&entries[0].path)
                .unwrap()
                .read()
                .await
                .unwrap();
            assert_eq!(contents, Bytes::from_static(b"value"), "{root}");
        }
    }

    #[tokio::test]
    async fn test_list_status_fs_should_return_entry_paths() {
        let file_io = setup_fs_file_io();
        common_test_list_status_paths(&file_io, "file:/tmp/test_list_status_paths_fs/").await;
    }

    #[test]
    fn test_from_path_detects_local_fs_path() {
        let dir = tempdir().unwrap();
        let file_io = FileIO::from_path(dir.path().to_string_lossy())
            .unwrap()
            .build()
            .unwrap();
        let path = local_file_path(&dir.path().join("from_path_detects_local_fs_path.txt"));

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            file_io
                .new_output(&path)
                .unwrap()
                .write(Bytes::from("data"))
                .await
                .unwrap();
            assert!(file_io.exists(&path).await.unwrap());
        });
    }

    #[tokio::test]
    async fn test_delete_dir_keeps_directories_sharing_its_prefix() {
        // The memory backend deletes recursively by key prefix, as S3 and OSS do.
        let file_io = setup_memory_file_io();
        let partitions = ["month=1", "month=10", "month=2"];
        for partition in partitions {
            file_io
                .new_output(&format!("memory:/delete_dir_prefix/{partition}/data"))
                .unwrap()
                .write(Bytes::from("data"))
                .await
                .unwrap();
        }

        file_io
            .delete_dir("memory:/delete_dir_prefix/month=1")
            .await
            .unwrap();

        let mut kept = Vec::new();
        for partition in partitions {
            let path = format!("memory:/delete_dir_prefix/{partition}/data");
            if file_io.exists(&path).await.unwrap() {
                kept.push(partition);
            }
        }
        assert_eq!(kept, ["month=10", "month=2"]);
    }

    // Windows drops trailing spaces from file names.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_delete_dir_keeps_the_name_without_its_trailing_space() {
        let dir = tempdir().unwrap();
        for name in ["t1", "t1 "] {
            fs::create_dir(dir.path().join(name)).unwrap();
            fs::write(dir.path().join(name).join("data"), b"data").unwrap();
        }
        let file_io = setup_fs_file_io();

        file_io
            .delete_dir(&local_file_path(&dir.path().join("t1 ")))
            .await
            .unwrap();

        assert!(dir.path().join("t1").exists());
        assert!(!dir.path().join("t1 ").exists());
    }

    #[tokio::test]
    async fn test_immutable_row_sidecar_size_cache_avoids_repeated_stat() {
        #[derive(Debug)]
        struct CountingStatProvider(Operator);

        #[async_trait::async_trait]
        impl FileIOProvider for CountingStatProvider {
            async fn create(&self, path: &str) -> crate::Result<(Operator, String)> {
                Ok((
                    self.0.clone(),
                    path.strip_prefix("counting:/").unwrap().to_string(),
                ))
            }

            async fn create_with_cache_namespace(
                &self,
                path: &str,
            ) -> crate::Result<(Operator, String, Option<String>)> {
                let (op, relative_path) = self.create(path).await?;
                Ok((op, relative_path, Some("counting-stat".to_string())))
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let service: Servicer = Arc::new(CountingListService {
            pulls: Arc::new(AtomicUsize::new(0)),
            fork_error: None,
            stat_response: Some((Arc::clone(&calls), 123)),
        });
        let provider = Arc::new(CountingStatProvider(Operator::from_parts(
            OperationContext::default(),
            service,
        )));
        let path = "counting:/objects/sidecar.row";

        let cached = FileIOBuilder::new("memory")
            .with_provider(provider.clone())
            .build()
            .unwrap();
        assert_eq!(cached.immutable_row_sidecar_size(path).await.unwrap(), 123);
        assert_eq!(
            cached
                .clone()
                .immutable_row_sidecar_size(path)
                .await
                .unwrap(),
            123
        );
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);

        let uncached = FileIOBuilder::new("memory")
            .with_provider(provider)
            .with_prop(CatalogOptions::FILE_FORMAT_METADATA_CACHE_MAX_SIZE, "0")
            .build()
            .unwrap();
        assert_eq!(
            uncached.immutable_row_sidecar_size(path).await.unwrap(),
            123
        );
        assert_eq!(
            uncached.immutable_row_sidecar_size(path).await.unwrap(),
            123
        );
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 3);
    }
}

#[cfg(all(
    test,
    any(
        feature = "storage-cos",
        feature = "storage-obs",
        feature = "storage-gcs",
        feature = "storage-azdls"
    )
))]
mod object_storage_path_test {
    use super::*;

    fn assert_relative_paths(file_io: &FileIO, path: &str, expected_relative_path: &str) {
        let input = file_io.new_input(path).unwrap();
        assert_eq!(input.location(), path);
        let FileSource::Static { relative_path, .. } = input.source else {
            panic!("expected static input")
        };
        assert_eq!(relative_path, expected_relative_path);

        let output = file_io.new_output(path).unwrap();
        assert_eq!(output.location(), path);
        let FileSource::Static { relative_path, .. } = output.source else {
            panic!("expected static output")
        };
        assert_eq!(relative_path, expected_relative_path);

        let (_op, relative_path) = file_io.create_static(path).unwrap();
        assert_eq!(relative_path, expected_relative_path);

        let base_path = &path[..path.len() - relative_path.len()];
        assert_eq!(format!("{base_path}{relative_path}"), path);
    }

    #[cfg(feature = "storage-azdls")]
    #[test]
    fn test_azdls_root_status_path_without_trailing_slash() {
        assert_eq!(
            status_path(
                "abfs://filesystem@account.dfs.core.windows.net",
                "warehouse/"
            ),
            "abfs://filesystem@account.dfs.core.windows.net/warehouse/"
        );
        assert_eq!(
            status_path(
                "abfs://filesystem@account.dfs.core.windows.net/",
                "warehouse/"
            ),
            "abfs://filesystem@account.dfs.core.windows.net/warehouse/"
        );
    }

    #[cfg(feature = "storage-cos")]
    #[test]
    fn test_cos_file_io_relative_paths_and_scheme_aliases() {
        for scheme in ["cosn", "cos"] {
            let path = format!("{scheme}://bucket/warehouse/table/data.parquet");
            let dir_path = format!("{scheme}://bucket/warehouse/table/");
            let file_io = FileIO::from_path(&path)
                .unwrap()
                .with_props([
                    ("fs.cosn.endpoint", "https://cos.ap-shanghai.myqcloud.com"),
                    ("fs.cosn.userinfo.secretId", "secret-id"),
                    ("fs.cosn.userinfo.secretKey", "secret-key"),
                    ("fs.cosn.disable-config-load", "true"),
                ])
                .build()
                .unwrap();

            assert_relative_paths(&file_io, &path, "warehouse/table/data.parquet");
            assert_relative_paths(&file_io, &dir_path, "warehouse/table/");
        }
    }

    #[cfg(feature = "storage-obs")]
    #[test]
    fn test_obs_file_io_relative_paths() {
        let file_io = FileIO::from_path("obs://bucket/warehouse")
            .unwrap()
            .with_props([
                (
                    "fs.obs.endpoint",
                    "https://obs.cn-north-4.myhuaweicloud.com",
                ),
                ("fs.obs.access.key", "access-key"),
                ("fs.obs.secret.key", "secret-key"),
            ])
            .build()
            .unwrap();

        assert_relative_paths(
            &file_io,
            "obs://bucket/warehouse/table/data.parquet",
            "warehouse/table/data.parquet",
        );
        assert_relative_paths(
            &file_io,
            "obs://bucket/warehouse/table/",
            "warehouse/table/",
        );
    }

    #[cfg(feature = "storage-gcs")]
    #[test]
    fn test_gcs_file_io_relative_paths_and_scheme_aliases() {
        for scheme in ["gs", "gcs"] {
            let path = format!("{scheme}://bucket/warehouse/table/data.parquet");
            let dir_path = format!("{scheme}://bucket/warehouse/table/");
            let file_io = FileIO::from_path(&path)
                .unwrap()
                .with_props([
                    ("gcs.allow-anonymous", "true"),
                    ("gcs.disable-config-load", "true"),
                    ("gcs.disable-vm-metadata", "true"),
                ])
                .build()
                .unwrap();

            assert_relative_paths(&file_io, &path, "warehouse/table/data.parquet");
            assert_relative_paths(&file_io, &dir_path, "warehouse/table/");
        }
    }

    #[cfg(feature = "storage-azdls")]
    #[tokio::test]
    async fn azure_cache_keys_follow_the_account_across_credential_changes() {
        async fn key(account: &str, option: &str, value: &str) -> String {
            let path = format!("abfs://fs@{account}.dfs.core.windows.net/data.parquet");
            let io = FileIOBuilder::new("abfs")
                .with_prop(option, value)
                .build()
                .unwrap();
            let reader = io.new_input(&path).unwrap().reader().await.unwrap();
            reader.cache_key().unwrap().to_owned()
        }
        for option in [
            "fs.azure.account.key.alpha.dfs.core.windows.net",
            "fs.azure.sas.fixed.token.alpha",
        ] {
            let first = key("alpha", option, "first").await;
            assert_eq!(first, key("alpha", option, "second").await);
            assert_ne!(first, key("other", option, "first").await);
        }
    }

    #[cfg(feature = "storage-azdls")]
    #[test]
    fn test_azdls_file_io_relative_paths_and_scheme_aliases() {
        for scheme in ["abfs", "abfss"] {
            let path = format!(
                "{scheme}://filesystem@account.dfs.core.windows.net/warehouse/data.parquet"
            );
            let dir_path = format!("{scheme}://filesystem@account.dfs.core.windows.net/warehouse/");
            let file_io = FileIO::from_path(&path)
                .unwrap()
                .with_prop("azure.account-key", "account-key")
                .build()
                .unwrap();

            assert_relative_paths(&file_io, &path, "warehouse/data.parquet");
            assert_relative_paths(&file_io, &dir_path, "warehouse/");
        }
    }
}

#[cfg(test)]
mod input_output_test {
    use std::sync::Arc;

    use super::*;
    use crate::common::{CatalogOptions, Options};
    use crate::io::cache::{LocalCache, LocalCacheConfig};
    use bytes::Bytes;

    fn setup_memory_file_io() -> FileIO {
        FileIOBuilder::new("memory").build().unwrap()
    }

    fn setup_fs_file_io() -> FileIO {
        FileIOBuilder::new("file").build().unwrap()
    }

    #[tokio::test]
    async fn test_local_blob_writer_rejects_directory_path() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("output.blob");
        let io = setup_fs_file_io();
        let output = io
            .new_output(&format!("{}/", path.to_string_lossy()))
            .unwrap();

        assert!(output.writer().await.is_err());
        assert!(output.blob_writer(false).await.is_err());
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn test_local_blob_writer_defers_open_until_drain_or_close() {
        let directory = tempfile::tempdir().unwrap();
        let io = setup_fs_file_io();
        let path = directory.path().join("buffered.blob");
        let mut writer = io
            .new_output(path.to_str().unwrap())
            .unwrap()
            .blob_writer(false)
            .await
            .unwrap();

        writer.flush().await.unwrap();
        assert!(!path.exists());

        let prefix = vec![1; 16 * 1024];
        writer.write_slice(&prefix).await.unwrap();
        assert!(!path.exists());

        let remaining = 8 * 1024 * 1024 - prefix.len();
        writer.write(Bytes::from(vec![2; remaining])).await.unwrap();
        assert!(!path.exists());
        writer.write_slice(b"tail").await.unwrap();
        assert!(path.is_file());
        writer.close().await.unwrap();

        let contents = std::fs::read(path).unwrap();
        assert_eq!(&contents[..prefix.len()], &prefix);
        let (middle, tail) = contents[prefix.len()..].split_at(remaining);
        assert!(middle.iter().all(|&byte| byte == 2));
        assert_eq!(tail, b"tail");

        for payload in [b"".as_slice(), b"small"] {
            let path = directory
                .path()
                .join(format!("close-{}.blob", payload.len()));
            let mut writer = io
                .new_output(path.to_str().unwrap())
                .unwrap()
                .blob_writer(false)
                .await
                .unwrap();
            writer.write_slice(payload).await.unwrap();
            assert!(!path.exists());
            writer.close().await.unwrap();
            writer.close().await.unwrap();
            assert_eq!(std::fs::read(path).unwrap(), payload);
        }
    }

    #[tokio::test]
    async fn test_local_blob_writer_keeps_buffer_after_open_error() {
        let directory = tempfile::tempdir().unwrap();
        let parent = directory.path().join("output");
        std::fs::write(&parent, b"blocking directory creation").unwrap();
        let path = parent.join("retry.blob");
        let io = setup_fs_file_io();
        let output = io.new_output(path.to_str().unwrap()).unwrap();
        assert!(output.blob_writer(true).await.is_err());
        let mut writer = output.blob_writer(false).await.unwrap();

        writer.write_slice(b"before").await.unwrap();
        assert!(writer.flush().await.is_err());
        std::fs::remove_file(parent).unwrap();
        writer.flush().await.unwrap();
        writer.write_slice(b"after").await.unwrap();
        writer.close().await.unwrap();
        assert_eq!(std::fs::read(path).unwrap(), b"beforeafter");
    }

    #[tokio::test]
    async fn test_flushable_local_output_drains_before_close_and_invalidates_cache() {
        for (cached, require_flush) in [(false, false), (true, false), (true, true)] {
            let directory = tempfile::tempdir().unwrap();
            let io = if cached {
                setup_cached_fs_file_io(&directory.path().join("cache"))
            } else {
                setup_fs_file_io()
            };
            let path = directory
                .path()
                .join("output.blob")
                .to_string_lossy()
                .into_owned();
            std::fs::write(&path, b"stale payload").unwrap();
            let input = io.new_input(&path).unwrap();
            assert_eq!(input.read().await.unwrap().as_ref(), b"stale payload");
            let mut writer = io
                .new_output(&path)
                .unwrap()
                .blob_writer(require_flush)
                .await
                .unwrap();
            writer.write(Bytes::new()).await.unwrap();
            writer.write(Bytes::from_static(b"first")).await.unwrap();
            if !require_flush {
                assert_eq!(std::fs::read(&path).unwrap(), b"stale payload");
            }
            writer.flush().await.unwrap();
            assert_eq!(input.read().await.unwrap().as_ref(), b"first");
            writer.write(Bytes::new()).await.unwrap();
            writer.write(Bytes::from_static(b"second")).await.unwrap();
            writer.flush().await.unwrap();
            assert_eq!(input.read().await.unwrap().as_ref(), b"firstsecond");
            writer.close().await.unwrap();
            assert_eq!(input.read().await.unwrap().as_ref(), b"firstsecond");
        }
    }

    fn setup_cached_fs_file_io(cache_directory: &std::path::Path) -> FileIO {
        let mut options = Options::new();
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        options.set(
            CatalogOptions::LOCAL_CACHE_DIR,
            cache_directory.to_string_lossy(),
        );
        options.set(CatalogOptions::LOCAL_CACHE_BLOCK_SIZE, "4");
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig::from_options(&options).unwrap().unwrap()).unwrap(),
        );
        FileIOBuilder::new("file")
            .with_local_cache(cache)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_builder_local_cache_options_and_injected_cache() {
        for mode in ["default", "disabled", "configured", "injected"] {
            let directory = tempfile::tempdir().unwrap();
            let source = directory.path().join("manifest-test");
            let path = source.to_string_lossy().into_owned();
            std::fs::write(&source, b"metadata").unwrap();
            let mut builder = FileIOBuilder::new("file");
            if mode == "configured" {
                builder = builder
                    .with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "true")
                    .with_prop(CatalogOptions::LOCAL_CACHE_WHITELIST, "meta")
                    .with_prop(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "1 MiB");
            } else if mode == "disabled" {
                builder = builder.with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "false");
            } else if mode == "injected" {
                let mut options = Options::new();
                options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
                options.set(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "1 MiB");
                let cache = crate::io::cache::create_local_cache(&options)
                    .unwrap()
                    .unwrap();
                builder = builder
                    .with_local_cache(cache)
                    .with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "false");
            }
            let io = builder.build().unwrap();
            assert_eq!(
                io.new_input(&path).unwrap().read().await.unwrap(),
                Bytes::from_static(b"metadata")
            );
            std::fs::remove_file(&source).unwrap();
            // A clone must share the populated cache, including an injected cache
            // whose settings take precedence over the builder's properties.
            let second = io.clone().new_input(&path).unwrap().read().await;
            if matches!(mode, "configured" | "injected") {
                assert_eq!(second.unwrap(), Bytes::from_static(b"metadata"), "{mode}");
                io.new_output(&path)
                    .unwrap()
                    .write(Bytes::from_static(b"new metadata"))
                    .await
                    .unwrap();
                assert_eq!(
                    io.new_input(&path).unwrap().read().await.unwrap(),
                    Bytes::from_static(b"new metadata"),
                    "{mode}"
                );
            } else {
                assert!(second.is_err(), "{mode} must not enable caching");
            }
        }
    }

    #[tokio::test]
    async fn test_builder_local_cache_does_not_cache_mutable_hints_or_payloads() {
        let directory = tempfile::tempdir().unwrap();
        let io = FileIOBuilder::new("file")
            .with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "true")
            .with_prop(CatalogOptions::LOCAL_CACHE_WHITELIST, "meta")
            .with_prop(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "1 MiB")
            .build()
            .unwrap();
        for name in ["LATEST", "image.blob"] {
            let source = directory.path().join(name);
            let path = source.to_string_lossy().into_owned();
            std::fs::write(&source, b"first").unwrap();
            assert_eq!(
                io.new_input(&path).unwrap().read().await.unwrap(),
                Bytes::from_static(b"first")
            );
            std::fs::write(&source, b"updated").unwrap();
            assert_eq!(
                io.new_input(&path).unwrap().read().await.unwrap(),
                Bytes::from_static(b"updated"),
                "{name}"
            );
        }
    }

    #[test]
    fn test_builder_local_cache_rejects_invalid_enabled_options() {
        let error = FileIOBuilder::new("memory")
            .with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "true")
            .with_prop(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "invalid")
            .build()
            .unwrap_err();
        assert!(error
            .to_string()
            .contains(CatalogOptions::LOCAL_CACHE_MAX_SIZE));
    }

    #[test]
    fn test_storage_cache_namespace_tracks_endpoint_not_credentials() {
        let first = HashMap::from([
            (
                "s3.endpoint".to_string(),
                "https://first.example".to_string(),
            ),
            ("s3.access-key".to_string(), "first-key".to_string()),
        ]);
        let rotated = HashMap::from([
            (
                "s3.endpoint".to_string(),
                "https://first.example".to_string(),
            ),
            ("s3.access-key".to_string(), "rotated-key".to_string()),
        ]);
        let second = HashMap::from([(
            "s3.endpoint".to_string(),
            "https://second.example".to_string(),
        )]);

        assert_eq!(
            storage_cache_namespace(&first),
            storage_cache_namespace(&rotated)
        );
        assert_ne!(
            storage_cache_namespace(&first),
            storage_cache_namespace(&second)
        );
    }

    #[cfg(feature = "storage-memory")]
    #[tokio::test]
    async fn test_memory_metadata_keys_are_context_scoped() {
        let first = setup_memory_file_io();
        let path = "memory:/metadata.parquet";
        let first_reader = first.new_input(path).unwrap().reader().await.unwrap();
        let clone = first.clone();
        let cloned_reader = clone.new_input(path).unwrap().reader().await.unwrap();
        assert_eq!(first_reader.cache_key(), cloned_reader.cache_key());
        let second = setup_memory_file_io();
        let second_reader = second.new_input(path).unwrap().reader().await.unwrap();
        assert_ne!(first_reader.cache_key(), second_reader.cache_key());

        let operator = Operator::from_config(opendal::services::MemoryConfig::default()).unwrap();
        let first = FileIOBuilder::new("file")
            .with_fs_operator(operator.clone())
            .build()
            .unwrap();
        let second = FileIOBuilder::new("file")
            .with_fs_operator(operator)
            .build()
            .unwrap();
        let path = "file:/metadata.parquet";
        let first_reader = first.new_input(path).unwrap().reader().await.unwrap();
        let second_reader = second.new_input(path).unwrap().reader().await.unwrap();
        assert_ne!(first_reader.cache_key(), second_reader.cache_key());
        assert_eq!(
            first.create_with_cache_path(path).await.unwrap().2,
            second.create_with_cache_path(path).await.unwrap().2,
        );
    }

    #[cfg(all(feature = "storage-fs", feature = "storage-memory"))]
    #[test]
    fn test_cache_object_path_distinguishes_storage_schemes() {
        let namespace = storage_cache_namespace(&HashMap::new());
        let (fs_op, _) = setup_fs_file_io()
            .create_static("file:/snapshot-1")
            .unwrap();
        let (memory_op, _) = setup_memory_file_io()
            .create_static("memory:/snapshot-1")
            .unwrap();
        assert_ne!(
            cache_object_path(&namespace, &fs_op, "snapshot-1"),
            cache_object_path(&namespace, &memory_op, "snapshot-1")
        );
    }

    #[cfg(feature = "storage-s3")]
    #[test]
    fn test_storage_cache_keys_match_for_s3_scheme_aliases() {
        let mut expected_key = None;
        for scheme in ["s3", "s3a", "S3", "S3A"] {
            let file_io = FileIOBuilder::new(scheme)
                .with_prop("s3.endpoint", "https://s3.example")
                .with_prop("s3.region", "us-east-1")
                .build()
                .unwrap();
            let FileSource::Static { cache_path, .. } =
                file_io.file_source("s3://bucket/snapshot-1").unwrap()
            else {
                panic!("expected built-in storage");
            };
            if let Some(expected_key) = &expected_key {
                assert_eq!(&cache_path, expected_key, "{scheme}");
            } else {
                expected_key = Some(cache_path);
            }
        }
    }

    #[tokio::test]
    async fn test_structured_data_cache_preserves_existing_selectors() {
        for disk in [false, true] {
            for whitelist in [
                "meta,global-index",
                "data",
                "structured-data",
                "meta,global-index,structured-data",
                "*",
            ] {
                let directory = tempfile::tempdir().unwrap();
                let mut options = Options::new();
                options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
                options.set(CatalogOptions::LOCAL_CACHE_WHITELIST, whitelist);
                options.set(CatalogOptions::LOCAL_CACHE_BLOCK_SIZE, "4");
                if disk {
                    options.set(
                        CatalogOptions::LOCAL_CACHE_DIR,
                        directory.path().to_string_lossy(),
                    );
                }
                let cache = Arc::new(
                    LocalCache::new(LocalCacheConfig::from_options(&options).unwrap().unwrap())
                        .unwrap(),
                );
                let file_io = FileIOBuilder::new("memory")
                    .with_local_cache(cache)
                    .build()
                    .unwrap();
                for name in [
                    "data.parquet",
                    "data.blob",
                    "data.orc",
                    "data.avro",
                    "data.row",
                    "data.mosaic",
                    "data.vortex",
                    "data.csv",
                    "data.json.zst",
                    "data.text.snappy",
                    "data.video",
                    "data.vector.vortex",
                    "data.PARQUET",
                    "data.unknown",
                    "data.parquet.index",
                    "snapshot-1",
                    "snapshot-1.blob",
                ] {
                    let path = format!("memory:/{name}");
                    file_io
                        .new_output(&path)
                        .unwrap()
                        .write(Bytes::from_static(b"abcdefgh"))
                        .await
                        .unwrap();
                    let input = file_io.new_input(&path).unwrap();
                    let reader = input.reader().await.unwrap();
                    assert_eq!(reader.read(1..7).await.unwrap(), b"bcdefg"[..]);
                    drop(reader);
                    let (op, relative_path, _) = input.source.resolve(&path).await.unwrap();
                    op.delete(&relative_path).await.unwrap();
                    let data_file = name.starts_with("data.") && !name.ends_with(".index");
                    let dedicated =
                        matches!(name, "data.blob" | "data.video" | "data.vector.vortex");
                    let cached = match whitelist {
                        "*" => true,
                        "data" => data_file,
                        "structured-data" => data_file && !dedicated,
                        "meta,global-index,structured-data" => {
                            name.starts_with("snapshot-") || (data_file && !dedicated)
                        }
                        _ => name.starts_with("snapshot-"),
                    };
                    let result = input.read().await;
                    if cached {
                        assert_eq!(result.unwrap(), b"abcdefgh"[..], "{whitelist}: {name}");
                        let reader = input.reader().await.unwrap();
                        assert_eq!(reader.read(1..7).await.unwrap(), b"bcdefg"[..]);
                    } else {
                        assert!(result.is_err(), "{whitelist}: {name}");
                    }
                }
            }
        }
    }

    async fn common_test_output_file_write_and_read(file_io: &FileIO, path: &str) {
        let output = file_io.new_output(path).unwrap();
        let mut writer = output.writer().await.unwrap();
        writer.write(Bytes::from("hello world")).await.unwrap();
        writer.close().await.unwrap();

        let input = output.to_input_file();
        let content = input.read().await.unwrap();

        assert_eq!(&content[..], b"hello world");

        file_io.delete_file(path).await.unwrap();
    }

    async fn common_test_output_file_exists(file_io: &FileIO, path: &str) {
        let output = file_io.new_output(path).unwrap();
        let mut writer = output.writer().await.unwrap();
        writer.write(Bytes::from("hello world")).await.unwrap();
        writer.close().await.unwrap();

        let exists = output.exists().await.unwrap();
        assert!(exists);

        file_io.delete_file(path).await.unwrap();
    }

    async fn common_test_input_file_metadata(file_io: &FileIO, path: &str) {
        let output = file_io.new_output(path).unwrap();
        let mut writer = output.writer().await.unwrap();
        writer.write(Bytes::from("hello world")).await.unwrap();
        writer.close().await.unwrap();

        let input = output.to_input_file();
        let metadata = input.metadata().await.unwrap();

        assert_eq!(metadata.size, 11);

        file_io.delete_file(path).await.unwrap();
    }

    async fn common_test_input_file_partial_read(file_io: &FileIO, path: &str) {
        let output = file_io.new_output(path).unwrap();
        let mut writer = output.writer().await.unwrap();
        writer.write(Bytes::from("hello world")).await.unwrap();
        writer.close().await.unwrap();

        let input = output.to_input_file();
        let reader = input.reader().await.unwrap();
        let partial_content = reader.read(0..5).await.unwrap(); // read "hello"

        assert_eq!(&partial_content[..], b"hello");

        file_io.delete_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn test_output_file_write_and_read_memory() {
        let file_io = setup_memory_file_io();
        common_test_output_file_write_and_read(&file_io, "memory:/test_file_rw_mem").await;
    }

    #[tokio::test]
    async fn test_output_file_exists_memory() {
        let file_io = setup_memory_file_io();
        common_test_output_file_exists(&file_io, "memory:/test_file_exist_mem").await;
    }

    #[tokio::test]
    async fn test_input_file_metadata_memory() {
        let file_io = setup_memory_file_io();
        common_test_input_file_metadata(&file_io, "memory:/test_file_meta_mem").await;
    }

    #[tokio::test]
    async fn test_input_file_partial_read_memory() {
        let file_io = setup_memory_file_io();
        common_test_input_file_partial_read(&file_io, "memory:/test_file_part_read_mem").await;
    }

    #[test]
    fn global_index_caches_use_independent_catalog_budgets() {
        let defaults = setup_memory_file_io();
        assert_eq!(
            defaults.global_index_cache.metadata.max_bytes(),
            32 * 1024 * 1024
        );
        assert_eq!(
            defaults.global_index_cache.content.entries.max_bytes(),
            128 * 1024 * 1024
        );
        for (metadata, content) in [(0, 1), (3, 0), (200, 1027)] {
            let io = FileIOBuilder::new("memory")
                .with_prop(
                    CatalogOptions::GLOBAL_INDEX_METADATA_CACHE_MAX_SIZE,
                    metadata.to_string(),
                )
                .with_prop(
                    CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_MAX_SIZE,
                    content.to_string(),
                )
                .build()
                .unwrap();
            assert_eq!(io.global_index_cache.metadata.max_bytes(), metadata);
            assert_eq!(io.global_index_cache.content.entries.max_bytes(), content);
        }
    }

    #[test]
    fn legacy_shared_options_keep_catalog_caches_independent() {
        let build = || {
            FileIOBuilder::new("memory")
                .with_prop("file-format.metadata-cache.shared", true)
                .with_prop("cache.file-format-metadata.shared", true)
                .with_prop("cache.global-index-metadata.shared", true)
                .with_prop("cache.global-index-content.shared", true)
                .build()
                .unwrap()
        };
        let first = build();
        let second = build();
        // The old registries shared the underlying pools across distinct contexts.
        assert!(!Arc::ptr_eq(
            &first.file_format_metadata_cache.cache,
            &second.file_format_metadata_cache.cache
        ));
        assert!(!Arc::ptr_eq(
            &first.global_index_cache.metadata,
            &second.global_index_cache.metadata
        ));
        assert!(!Arc::ptr_eq(
            &first.global_index_cache.content,
            &second.global_index_cache.content
        ));
    }

    #[test]
    fn test_global_index_cache_is_scoped_to_file_io_context() {
        let first = setup_memory_file_io();
        let sibling = FileIOBuilder::new("memory")
            .with_cache_context(first.cache_context())
            .build()
            .unwrap();
        assert!(Arc::ptr_eq(
            &first.global_index_cache,
            &sibling.global_index_cache
        ));
        assert!(!Arc::ptr_eq(
            &first.global_index_cache,
            &setup_memory_file_io().global_index_cache
        ));
    }

    #[tokio::test]
    async fn test_file_format_metadata_cache_is_scoped_to_file_io_context() {
        let path = "memory:/cache-key.parquet";
        let first = setup_memory_file_io();
        first
            .new_output(path)
            .unwrap()
            .write(Bytes::from_static(b"first"))
            .await
            .unwrap();
        let first_reader = first.new_input(path).unwrap().reader().await.unwrap();
        let first_key = first_reader.cache_key().unwrap().to_string();
        let first_cache = first_reader
            .file_format_metadata_cache()
            .unwrap()
            .downcast_ref::<FileFormatMetadataCacheContext>()
            .unwrap();
        let clone_reader = first
            .clone()
            .new_input(path)
            .unwrap()
            .reader()
            .await
            .unwrap();
        let clone_key = clone_reader.cache_key().unwrap().to_string();
        let clone_cache = clone_reader
            .file_format_metadata_cache()
            .unwrap()
            .downcast_ref::<FileFormatMetadataCacheContext>()
            .unwrap();

        let second = setup_memory_file_io();
        second
            .new_output(path)
            .unwrap()
            .write(Bytes::from_static(b"second"))
            .await
            .unwrap();
        let second_reader = second.new_input(path).unwrap().reader().await.unwrap();
        let second_key = second_reader.cache_key().unwrap().to_string();
        let second_cache = second_reader
            .file_format_metadata_cache()
            .unwrap()
            .downcast_ref::<FileFormatMetadataCacheContext>()
            .unwrap();

        assert_eq!(first_key, clone_key);
        assert_ne!(first_key, second_key);
        assert!(std::ptr::eq(first_cache, clone_cache));
        assert!(!std::ptr::eq(first_cache, second_cache));
    }

    #[tokio::test]
    async fn test_immutable_row_sidecar_size_cache_is_scoped_and_disabled_with_metadata_cache() {
        let path = "memory:/row-sidecar-size-cache.row";
        let first = setup_memory_file_io();
        assert!(first
            .file_format_metadata_cache
            .row_sidecar_sizes
            .get()
            .is_none());
        first
            .new_output(path)
            .unwrap()
            .write(Bytes::from_static(b"first"))
            .await
            .unwrap();
        assert!(first
            .file_format_metadata_cache
            .row_sidecar_sizes
            .get()
            .is_none());
        assert_eq!(first.immutable_row_sidecar_size(path).await.unwrap(), 5);
        assert!(first
            .file_format_metadata_cache
            .row_sidecar_sizes
            .get()
            .is_some());

        // The same context reuses the size. A different FileIO with the same
        // literal path has its own storage target and must not reuse it.
        assert_eq!(
            first
                .clone()
                .immutable_row_sidecar_size(path)
                .await
                .unwrap(),
            5
        );
        assert!(setup_memory_file_io()
            .immutable_row_sidecar_size(path)
            .await
            .is_err());
        first.delete_file(path).await.unwrap();
        assert!(first.immutable_row_sidecar_size(path).await.is_err());

        let nested = "memory:/row-sidecar-size-prefix/sidecar.row";
        first
            .new_output(nested)
            .unwrap()
            .write(Bytes::from_static(b"nested"))
            .await
            .unwrap();
        assert_eq!(first.immutable_row_sidecar_size(nested).await.unwrap(), 6);
        first
            .delete_dir("memory:/row-sidecar-size-prefix")
            .await
            .unwrap();
        assert!(first.immutable_row_sidecar_size(nested).await.is_err());

        let uncached = FileIOBuilder::new("memory")
            .with_prop(CatalogOptions::FILE_FORMAT_METADATA_CACHE_MAX_SIZE, "0")
            .build()
            .unwrap();
        uncached
            .new_output(path)
            .unwrap()
            .write(Bytes::from_static(b"data"))
            .await
            .unwrap();
        assert_eq!(uncached.immutable_row_sidecar_size(path).await.unwrap(), 4);
        uncached.delete_file(path).await.unwrap();
        assert!(uncached.immutable_row_sidecar_size(path).await.is_err());
        assert!(uncached
            .file_format_metadata_cache
            .row_sidecar_sizes
            .get()
            .is_none());
    }

    #[tokio::test]
    async fn test_file_format_metadata_cache_size_reaches_file_reader() {
        for (io, total) in [
            (setup_memory_file_io(), 64 * 1024 * 1024),
            (
                FileIOBuilder::new("memory")
                    .with_prop(CatalogOptions::FILE_FORMAT_METADATA_CACHE_MAX_SIZE, "1 mb")
                    .build()
                    .unwrap(),
                1024 * 1024,
            ),
        ] {
            let path = "memory:/metadata-cache-size.blob";
            io.new_output(path)
                .unwrap()
                .write(Bytes::from_static(b"data"))
                .await
                .unwrap();
            let reader = io.new_input(path).unwrap().reader().await.unwrap();
            let metadata = reader
                .file_format_metadata_cache()
                .unwrap()
                .downcast_ref::<FileFormatMetadataCacheContext>()
                .unwrap();
            assert_eq!(metadata.max_bytes(), total);
            assert_eq!(metadata.metadata_cache().unwrap().max_bytes(), total);
        }
    }

    #[test]
    fn test_file_format_metadata_cache_size_rejects_invalid_value() {
        let error = FileIOBuilder::new("memory")
            .with_prop(
                CatalogOptions::FILE_FORMAT_METADATA_CACHE_MAX_SIZE,
                "invalid",
            )
            .build()
            .unwrap_err();
        assert!(error
            .to_string()
            .contains(CatalogOptions::FILE_FORMAT_METADATA_CACHE_MAX_SIZE));
    }

    #[test]
    fn test_metadata_cache_bypasses_inherited_context() {
        let mut context = FileFormatMetadataCacheContext::from_props(&HashMap::new()).unwrap();
        assert!(context.metadata_cache().is_some());
        Arc::get_mut(&mut context).unwrap().process_id = 0;
        assert!(context.metadata_cache().is_none());
    }

    #[test]
    fn test_global_index_cache_options_reject_invalid_values() {
        for option in [
            CatalogOptions::GLOBAL_INDEX_METADATA_CACHE_MAX_SIZE,
            CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_MAX_SIZE,
        ] {
            let error = FileIOBuilder::new("memory")
                .with_prop(option, "invalid")
                .build()
                .unwrap_err();
            assert!(error.to_string().contains(option));
        }
    }

    #[tokio::test]
    async fn test_output_file_write_and_read_fs() {
        let file_io = setup_fs_file_io();
        common_test_output_file_write_and_read(&file_io, "file:/tmp/test_file_fs_rw").await;
    }

    #[tokio::test]
    async fn test_output_file_exists_fs() {
        let file_io = setup_fs_file_io();
        common_test_output_file_exists(&file_io, "file:/tmp/test_file_exists").await;
    }

    #[tokio::test]
    async fn test_input_file_metadata_fs() {
        let file_io = setup_fs_file_io();
        common_test_input_file_metadata(&file_io, "file:/tmp/test_file_meta").await;
    }

    #[tokio::test]
    async fn test_input_file_partial_read_fs() {
        let file_io = setup_fs_file_io();
        common_test_input_file_partial_read(&file_io, "file:/tmp/test_file_read_fs").await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_local_cache_serves_full_read_after_source_disappears() {
        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let source_path = source_directory.path().join("snapshot-1");
        std::fs::write(&source_path, b"cached metadata").unwrap();
        let location = format!("file:{}", source_path.display());
        let file_io = setup_cached_fs_file_io(cache_directory.path());

        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            Bytes::from_static(b"cached metadata")
        );
        std::fs::remove_file(&source_path).unwrap();
        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            Bytes::from_static(b"cached metadata")
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_local_cache_serves_range_after_source_disappears() {
        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let source_path = source_directory.path().join("snapshot-1");
        std::fs::write(&source_path, b"cached metadata").unwrap();
        let location = format!("file:{}", source_path.display());
        let file_io = setup_cached_fs_file_io(cache_directory.path());

        let reader = file_io
            .new_input(&location)
            .unwrap()
            .reader()
            .await
            .unwrap();
        assert_eq!(
            reader.read(1..7).await.unwrap(),
            Bytes::from_static(b"ached ")
        );
        std::fs::remove_file(&source_path).unwrap();
        let reader = file_io
            .new_input(&location)
            .unwrap()
            .reader()
            .await
            .unwrap();
        assert_eq!(
            reader.read(1..7).await.unwrap(),
            Bytes::from_static(b"ached ")
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_local_cache_invalidates_after_successful_write() {
        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let source_path = source_directory.path().join("snapshot-1");
        std::fs::write(&source_path, b"old metadata").unwrap();
        let location = format!("file:{}", source_path.display());
        let file_io = setup_cached_fs_file_io(cache_directory.path());

        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            Bytes::from_static(b"old metadata")
        );
        file_io
            .new_output(&location)
            .unwrap()
            .write(Bytes::from_static(b"new metadata"))
            .await
            .unwrap();
        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            Bytes::from_static(b"new metadata")
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_local_cache_invalidates_equivalent_local_path_alias() {
        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let source_path = source_directory.path().join("snapshot-1");
        std::fs::write(&source_path, b"old metadata").unwrap();
        let file_location = format!("file:{}", source_path.display());
        let absolute_location = source_path.to_string_lossy();
        let file_io = setup_cached_fs_file_io(cache_directory.path());

        assert_eq!(
            file_io
                .new_input(&file_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"old metadata")
        );
        file_io
            .new_output(absolute_location.as_ref())
            .unwrap()
            .write(Bytes::from_static(b"new metadata"))
            .await
            .unwrap();

        assert_eq!(
            file_io
                .new_input(&file_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"new metadata")
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_external_cache_invalidates_across_local_scheme_aliases() {
        #[derive(Debug, Default)]
        struct TestBlockCache(std::sync::Mutex<HashMap<(String, u64), Bytes>>);

        #[async_trait::async_trait]
        impl FileBlockCache for TestBlockCache {
            async fn get(&self, path: &str, range: Range<u64>) -> Option<Bytes> {
                self.0
                    .lock()
                    .unwrap()
                    .get(&(path.to_string(), range.start))
                    .filter(|data| data.len() as u64 == range.end - range.start)
                    .cloned()
            }

            async fn put(&self, path: &str, offset: u64, data: Bytes) {
                self.0
                    .lock()
                    .unwrap()
                    .insert((path.to_string(), offset), data);
            }

            async fn invalidate_path(&self, path: &str) {
                self.0.lock().unwrap().retain(|(key, _), _| key != path);
            }

            async fn invalidate_prefix(&self, prefix: &str) {
                self.0
                    .lock()
                    .unwrap()
                    .retain(|(key, _), _| !key.starts_with(prefix));
            }
        }

        for reader_scheme in ["", "file", "fs", "FILE", "FS"] {
            for writer_scheme in ["", "file", "fs", "FILE", "FS"] {
                let source_directory = tempfile::tempdir().unwrap();
                let source_path = source_directory.path().join("snapshot-1");
                std::fs::write(&source_path, b"old metadata").unwrap();
                let location = format!("file:{}", source_path.display());
                let cache = Arc::new(TestBlockCache::default());
                let reader_io = FileIOBuilder::new(reader_scheme)
                    .build()
                    .unwrap()
                    .with_file_block_cache(cache.clone(), 64, "meta")
                    .unwrap();
                let writer_io = FileIOBuilder::new(writer_scheme)
                    .build()
                    .unwrap()
                    .with_file_block_cache(cache.clone(), 64, "meta")
                    .unwrap();
                let input = reader_io.new_input(&location).unwrap();
                assert_eq!(
                    input
                        .read_prefix_with_cache(b"old metadata".len() as u64, 3)
                        .await
                        .unwrap(),
                    Bytes::from_static(b"old")
                );
                assert!(cache.0.lock().unwrap().is_empty());
                assert_eq!(
                    input.read().await.unwrap(),
                    Bytes::from_static(b"old metadata")
                );
                assert_eq!(cache.0.lock().unwrap().len(), 1);
                writer_io
                    .new_output(&location)
                    .unwrap()
                    .write(Bytes::from_static(b"new metadata"))
                    .await
                    .unwrap();
                assert!(
                    cache.0.lock().unwrap().is_empty(),
                    "reader={reader_scheme:?}, writer={writer_scheme:?}"
                );
                assert_eq!(std::fs::read(&source_path).unwrap(), b"new metadata");
                assert_eq!(
                    reader_io
                        .new_input(&location)
                        .unwrap()
                        .read()
                        .await
                        .unwrap(),
                    Bytes::from_static(b"new metadata"),
                    "reader={reader_scheme:?}, writer={writer_scheme:?}"
                );
            }
        }
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_local_cache_invalidates_after_delete() {
        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let source_path = source_directory.path().join("snapshot-1");
        std::fs::write(&source_path, b"old metadata").unwrap();
        let location = format!("file:{}", source_path.display());
        let file_io = setup_cached_fs_file_io(cache_directory.path());

        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            Bytes::from_static(b"old metadata")
        );
        file_io.delete_file(&location).await.unwrap();
        std::fs::write(&source_path, b"new metadata").unwrap();
        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            Bytes::from_static(b"new metadata")
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_shared_cache_delete_timeout_and_recreate() {
        use tokio::io::AsyncWriteExt;
        let source = tempfile::tempdir().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = source.path().join("snapshot-1");
        std::fs::write(&path, b"old metadata").unwrap();
        let location = format!("file:{}", path.display());
        let mut options = Options::new();
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        options.set(CatalogOptions::LOCAL_CACHE_SHARED, "true");
        options.set(
            CatalogOptions::LOCAL_CACHE_DIR,
            directory.path().to_string_lossy(),
        );
        options.set(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "1 MiB");
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig::from_options(&options).unwrap().unwrap()).unwrap(),
        );
        let file_io = FileIOBuilder::new("file")
            .with_local_cache(cache)
            .build()
            .unwrap();
        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            "old metadata"
        );
        let gate = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(
                directory
                    .path()
                    .join("paimon-shared-local-cache-v1/directory.lock"),
            )
            .unwrap();
        gate.lock().unwrap();
        let error = file_io.delete_file(&location).await.unwrap_err();
        assert!(error.to_string().contains("invalidation failed"));
        drop(gate);
        // The underlying delete may already have succeeded. Retrying the
        // idempotent delete must complete invalidation before path reuse.
        file_io.delete_file(&location).await.unwrap();
        std::fs::write(&path, b"new metadata").unwrap();
        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            "new metadata"
        );
        let mut writer = file_io
            .new_output(&location)
            .unwrap()
            .async_writer()
            .await
            .unwrap();
        writer.write_all(b"replacement!").await.unwrap();
        let gate = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(
                directory
                    .path()
                    .join("paimon-shared-local-cache-v1/directory.lock"),
            )
            .unwrap();
        gate.lock().unwrap();
        assert!(writer.shutdown().await.is_err());
        // A second shutdown cannot silently succeed while invalidation still fails.
        assert!(writer.shutdown().await.is_err());
        drop(gate);
        writer.shutdown().await.unwrap();
        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            "replacement!"
        );

        let gate = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(
                directory
                    .path()
                    .join("paimon-shared-local-cache-v1/directory.lock"),
            )
            .unwrap();
        gate.lock().unwrap();
        let directory_location = format!("file:{}", source.path().display());
        assert!(file_io.delete_dir(&directory_location).await.is_err());
        drop(gate);
        file_io.delete_dir(&directory_location).await.unwrap();
        std::fs::create_dir_all(source.path()).unwrap();
        std::fs::write(&path, b"recreated!!!").unwrap();
        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            "recreated!!!"
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_shared_cache_regular_close_retries_invalidation() {
        let source = tempfile::tempdir().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = source.path().join("snapshot-1");
        std::fs::write(&path, b"old").unwrap();
        let location = format!("file:{}", path.display());
        let mut options = Options::new();
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        options.set(CatalogOptions::LOCAL_CACHE_SHARED, "true");
        options.set(
            CatalogOptions::LOCAL_CACHE_DIR,
            directory.path().to_string_lossy(),
        );
        options.set(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "1 MiB");
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig::from_options(&options).unwrap().unwrap()).unwrap(),
        );
        let file_io = FileIOBuilder::new("file")
            .with_local_cache(cache)
            .build()
            .unwrap();
        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            "old"
        );
        let mut writer = file_io
            .new_output(&location)
            .unwrap()
            .writer()
            .await
            .unwrap();
        writer.write(Bytes::from_static(b"new")).await.unwrap();
        let gate = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(
                directory
                    .path()
                    .join("paimon-shared-local-cache-v1/directory.lock"),
            )
            .unwrap();
        gate.lock().unwrap();
        assert!(writer.close().await.is_err());
        assert!(writer.close().await.is_err());
        drop(gate);
        writer.close().await.unwrap();
        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            "new"
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_shared_cache_rename_waits_for_invalidation_fence() {
        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let source_path = source_directory.path().join("snapshot-1");
        let target_path = source_directory.path().join("snapshot-2");
        std::fs::write(&source_path, b"source value").unwrap();
        std::fs::write(&target_path, b"target value").unwrap();
        let source_location = format!("file:{}", source_path.display());
        let target_location = format!("file:{}", target_path.display());
        let mut options = Options::new();
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        options.set(CatalogOptions::LOCAL_CACHE_SHARED, "true");
        options.set(
            CatalogOptions::LOCAL_CACHE_DIR,
            cache_directory.path().to_string_lossy(),
        );
        options.set(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "1 MiB");
        let cache = Arc::new(
            LocalCache::new(LocalCacheConfig::from_options(&options).unwrap().unwrap()).unwrap(),
        );
        let file_io = FileIOBuilder::new("file")
            .with_local_cache(cache)
            .build()
            .unwrap();
        assert_eq!(
            file_io
                .new_input(&target_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            "target value"
        );

        let gate = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(
                cache_directory
                    .path()
                    .join("paimon-shared-local-cache-v1/directory.lock"),
            )
            .unwrap();
        gate.lock().unwrap();
        let rename_io = file_io.clone();
        let rename_source = source_location.clone();
        let rename_target = target_location.clone();
        let rename =
            tokio::spawn(async move { rename_io.rename(&rename_source, &rename_target).await });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!rename.is_finished());
        assert_eq!(std::fs::read(&source_path).unwrap(), b"source value");
        assert_eq!(std::fs::read(&target_path).unwrap(), b"target value");

        drop(gate);
        tokio::time::timeout(std::time::Duration::from_secs(5), rename)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!source_path.exists());
        assert_eq!(std::fs::read(&target_path).unwrap(), b"source value");
        assert_eq!(
            file_io
                .new_input(&target_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            "source value"
        );

        let missing_source = format!("file:{}", source_directory.path().join("missing").display());
        assert!(file_io
            .rename(&missing_source, &target_location)
            .await
            .is_err());
        assert!(cache_directory
            .path()
            .join("paimon-shared-local-cache-v1/mutation-pending")
            .exists());
        std::fs::write(&target_path, b"newer value").unwrap();
        assert_eq!(
            file_io
                .new_input(&target_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            "newer value"
        );
        let next_path = source_directory.path().join("snapshot-3");
        let next_location = format!("file:{}", next_path.display());
        file_io
            .rename(&target_location, &next_location)
            .await
            .unwrap();
        assert_eq!(
            file_io
                .new_input(&next_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            "newer value"
        );
        assert!(cache_directory
            .path()
            .join("paimon-shared-local-cache-v1/mutation-pending")
            .exists());
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_local_cache_invalidates_after_delete_directory() {
        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let snapshot_directory = source_directory.path().join("snapshot");
        std::fs::create_dir(&snapshot_directory).unwrap();
        let source_path = snapshot_directory.join("snapshot-1");
        std::fs::write(&source_path, b"old metadata").unwrap();
        let location = format!("file:{}", source_path.display());
        let directory_location = format!("file:{}", snapshot_directory.display());
        let file_io = setup_cached_fs_file_io(cache_directory.path());

        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            Bytes::from_static(b"old metadata")
        );
        file_io.delete_dir(&directory_location).await.unwrap();
        std::fs::create_dir(&snapshot_directory).unwrap();
        std::fs::write(&source_path, b"new metadata").unwrap();
        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            Bytes::from_static(b"new metadata")
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_local_cache_invalidates_copy_target() {
        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let source_path = source_directory.path().join("snapshot-1");
        let target_path = source_directory.path().join("snapshot-2");
        std::fs::write(&source_path, b"source value").unwrap();
        std::fs::write(&target_path, b"stale target").unwrap();
        let source_location = format!("file:{}", source_path.display());
        let target_location = format!("file:{}", target_path.display());
        let file_io = setup_cached_fs_file_io(cache_directory.path());

        assert_eq!(
            file_io
                .new_input(&target_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"stale target")
        );
        file_io
            .copy_file(&source_location, &target_location)
            .await
            .unwrap();

        assert_eq!(
            file_io
                .new_input(&target_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"source value")
        );
    }

    #[tokio::test]
    async fn test_streaming_copy_crosses_chunk_boundary() {
        let file_io = setup_memory_file_io();
        let source = "memory:/format-copy/source.parquet";
        let target = "memory:/format-copy/target.parquet";
        let mut payload = vec![0u8; 8 * 1024 * 1024 + 17];
        payload[0] = 3;
        payload[8 * 1024 * 1024 - 1] = 7;
        payload[8 * 1024 * 1024] = 11;
        payload[8 * 1024 * 1024 + 16] = 13;
        file_io
            .new_output(source)
            .unwrap()
            .write(Bytes::from(payload.clone()))
            .await
            .unwrap();

        file_io.copy_file_streaming(source, target).await.unwrap();
        assert_eq!(
            file_io.new_input(target).unwrap().read().await.unwrap(),
            Bytes::from(payload)
        );
        assert!(file_io.exists(source).await.unwrap());
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_local_cache_invalidates_source_and_target_after_rename() {
        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let source_path = source_directory.path().join("snapshot-1");
        let target_path = source_directory.path().join("snapshot-2");
        std::fs::write(&source_path, b"source value").unwrap();
        std::fs::write(&target_path, b"target value").unwrap();
        let source_location = format!("file:{}", source_path.display());
        let target_location = format!("file:{}", target_path.display());
        let file_io = setup_cached_fs_file_io(cache_directory.path());

        assert_eq!(
            file_io
                .new_input(&source_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"source value")
        );
        assert_eq!(
            file_io
                .new_input(&target_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"target value")
        );
        file_io
            .rename(&source_location, &target_location)
            .await
            .unwrap();
        std::fs::write(&source_path, b"new source!!").unwrap();

        assert_eq!(
            file_io
                .new_input(&target_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"source value")
        );
        assert_eq!(
            file_io
                .new_input(&source_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"new source!!")
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_local_cache_invalidates_directories_after_rename() {
        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let old_directory = source_directory.path().join("old");
        let new_directory = source_directory.path().join("new");
        std::fs::create_dir(&old_directory).unwrap();
        std::fs::create_dir(&new_directory).unwrap();
        let old_snapshot = old_directory.join("snapshot-1");
        let new_snapshot = new_directory.join("snapshot-1");
        std::fs::write(&old_snapshot, b"old directory").unwrap();
        std::fs::write(&new_snapshot, b"new directory").unwrap();
        let old_directory_location = format!("file:{}", old_directory.display());
        let new_directory_location = format!("file:{}", new_directory.display());
        let old_snapshot_location = format!("file:{}", old_snapshot.display());
        let new_snapshot_location = format!("file:{}", new_snapshot.display());
        let file_io = setup_cached_fs_file_io(cache_directory.path());

        assert_eq!(
            file_io
                .new_input(&old_snapshot_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"old directory")
        );
        assert_eq!(
            file_io
                .new_input(&new_snapshot_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"new directory")
        );
        std::fs::remove_dir_all(&new_directory).unwrap();
        file_io
            .rename(&old_directory_location, &new_directory_location)
            .await
            .unwrap();
        std::fs::create_dir(&old_directory).unwrap();
        std::fs::write(&old_snapshot, b"replacement!!").unwrap();

        assert_eq!(
            file_io
                .new_input(&new_snapshot_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"old directory")
        );
        assert_eq!(
            file_io
                .new_input(&old_snapshot_location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from_static(b"replacement!!")
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_file_io_local_cache_invalidates_after_streaming_write_shutdown() {
        use tokio::io::AsyncWriteExt;

        let source_directory = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let source_path = source_directory.path().join("snapshot-1");
        std::fs::write(&source_path, b"old metadata").unwrap();
        let location = format!("file:{}", source_path.display());
        let file_io = setup_cached_fs_file_io(cache_directory.path());

        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            Bytes::from_static(b"old metadata")
        );
        let mut writer = file_io
            .new_output(&location)
            .unwrap()
            .async_writer_with_concurrency(8)
            .await
            .unwrap();
        writer.write_all(b"new metadata").await.unwrap();
        writer.shutdown().await.unwrap();

        assert_eq!(
            file_io.new_input(&location).unwrap().read().await.unwrap(),
            Bytes::from_static(b"new metadata")
        );
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn test_atomic_publication_oss_has_one_winner() {
        use axum::body::Body;
        use axum::http::{HeaderMap, Response, StatusCode, Uri};
        use axum::Router;
        use opendal::Configurator;

        let objects = Arc::new(Mutex::new(HashMap::<String, Bytes>::new()));
        let stored = objects.clone();
        // An OSS bucket with default versioning atomically enforces this header.
        let app = Router::new().fallback(move |uri: Uri, headers: HeaderMap, body: Bytes| {
            let stored = stored.clone();
            async move {
                let mut objects = stored.lock().unwrap();
                if headers.get("x-oss-forbid-overwrite").is_some_and(|value| value == "true")
                    && objects.contains_key(uri.path())
                {
                    return Response::builder()
                        .status(StatusCode::CONFLICT)
                        .body(Body::from("<Error><Code>FileAlreadyExists</Code><Message>exists</Message></Error>"))
                        .unwrap();
                }
                objects.insert(uri.path().into(), body);
                Response::builder()
                    .header("etag", "\"mock-etag\"")
                    .body(Body::empty())
                    .unwrap()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut config = opendal_service_oss::OssConfig::default();
        config.endpoint = Some(endpoint);
        config.addressing_style = Some("path".into());
        config.skip_signature = true;
        let op = crate::io::with_http_transport(
            Operator::new(config.into_builder().bucket("bucket")).unwrap(),
            "paimon-atomic-publication-test",
        );
        let io = FileIOBuilder::new("file")
            .with_fs_operator(op)
            .build()
            .unwrap();
        let path = "/table/snapshot/snapshot-1";
        let first = Bytes::from_static(b"first snapshot");
        let second = Bytes::from_static(b"second snapshot");
        let (a, b) = tokio::join!(
            io.write_atomic_if_not_exists(path, first.clone()),
            io.write_atomic_if_not_exists(path, second.clone())
        );
        server.abort();
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_ne!(a, b, "exactly one conditional OSS PUT must win");
        assert_eq!(
            objects
                .lock()
                .unwrap()
                .get("/bucket/table/snapshot/snapshot-1"),
            Some(if a { &first } else { &second })
        );
    }
}
