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

//! REST token-based FileIO for Apache Paimon.
//!
//! This module provides a FileIO wrapper that supports getting data access
//! tokens from a REST Server. It handles token caching, expiration detection,
//! and automatic refresh.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{Mutex, RwLock};

use crate::api::rest_api::RESTApi;
use crate::api::rest_util::RESTUtil;
use crate::catalog::Identifier;
use crate::common::{CatalogOptions, Options};
use crate::io::cache::LocalCache;
use crate::io::{FileIO, FileIOCacheContext, FileIOProvider};
use crate::Result;

use super::rest_token::RESTToken;

/// Safe time margin (in milliseconds) before token expiration to trigger refresh.
const TOKEN_EXPIRATION_SAFE_TIME_MILLIS: i64 = 3_600_000;
const OSS_ENDPOINT: &str = "fs.oss.endpoint";
const OSS_IMPL: &str = "fs.oss.impl";

/// A FileIO wrapper that refreshes data access tokens from the REST server.
#[derive(Debug)]
struct TokenState {
    token: RESTToken,
    file_io: FileIO,
}

pub struct RESTTokenFileIO {
    identifier: Identifier,
    path: String,
    catalog_options: Options,
    api: Arc<RESTApi>,
    initial_token: Mutex<Option<RESTToken>>,
    state: RwLock<Option<TokenState>>,
    refresh_lock: Mutex<()>,
    local_cache: Option<Arc<LocalCache>>,
    file_io_cache: FileIOCacheContext,
}

impl std::fmt::Debug for RESTTokenFileIO {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RESTTokenFileIO")
            .field("identifier", &self.identifier)
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl RESTTokenFileIO {
    pub(crate) fn new(
        identifier: Identifier,
        path: String,
        catalog_options: Options,
        api: Arc<RESTApi>,
        local_cache: Option<Arc<LocalCache>>,
        file_io_cache: FileIOCacheContext,
    ) -> Self {
        Self {
            identifier,
            path,
            catalog_options,
            api,
            initial_token: Mutex::new(None),
            state: RwLock::new(None),
            refresh_lock: Mutex::new(()),
            local_cache,
            file_io_cache,
        }
    }

    /// Reuse a token already obtained by a caller for this table. Normal REST
    /// refresh remains available when that token approaches expiration.
    pub(crate) fn with_initial_token(mut self, token: RESTToken) -> Self {
        self.initial_token = Mutex::new(Some(token));
        self
    }

    pub(crate) async fn build_file_io(self: &Arc<Self>) -> Result<FileIO> {
        let file_io = self.current_file_io().await?;
        let requires_parent_dir = file_io.requires_parent_dir_for_write();
        Ok(file_io.with_internal_provider(self.clone(), requires_parent_dir))
    }

    async fn current_file_io(&self) -> Result<FileIO> {
        Ok(self.file_io_for(0).await?.0)
    }

    #[cfg(feature = "storage-oss")]
    pub(crate) async fn signing_file_io(
        &self,
        root: &str,
        validity_ms: i64,
    ) -> Result<(FileIO, i64)> {
        if self.path != root {
            return Err(crate::Error::ConfigInvalid {
                message: "Table root does not match RESTTokenFileIO bound table root".into(),
            });
        }
        let (io, expiry) = self.file_io_for(validity_ms).await?;
        if expiry.saturating_sub(chrono::Utc::now().timestamp_millis()) < validity_ms {
            return Err(crate::Error::ConfigInvalid {
                message: "Requested URL validity exceeds the remaining REST credential lifetime"
                    .into(),
            });
        }
        Ok((io, expiry))
    }

    // Keep the expiry paired with the operator selected under the same lock.
    async fn file_io_for(&self, minimum_validity_ms: i64) -> Result<(FileIO, i64)> {
        if let Some(file_io) = self.valid_file_io(minimum_validity_ms).await {
            return Ok(file_io);
        }

        let _refresh_guard = self.refresh_lock.lock().await;
        if let Some(file_io) = self.valid_file_io(minimum_validity_ms).await {
            return Ok(file_io);
        }

        let initial_token = self.initial_token.lock().await.take();
        let token = match initial_token.as_ref() {
            Some(token) if !Self::expires_within(token, minimum_validity_ms) => RESTToken::new(
                self.merge_token_with_catalog_options(token.token.clone()),
                token.expire_at_millis,
            ),
            _ => self.refresh_token().await?,
        };
        let file_io = self.build_static_file_io(&token)?;
        let expiry = token.expire_at_millis;
        *self.state.write().await = Some(TokenState {
            token,
            file_io: file_io.clone(),
        });
        Ok((file_io, expiry))
    }

    #[cfg(feature = "internal-api")]
    pub(crate) fn cached_token(&self) -> Option<RESTToken> {
        let state = self.state.try_read().ok()?;
        let token = &state.as_ref()?.token;
        (!Self::expires_within(token, 0)).then(|| token.clone())
    }

    async fn valid_file_io(&self, minimum_validity_ms: i64) -> Option<(FileIO, i64)> {
        self.state
            .read()
            .await
            .as_ref()
            .filter(|state| !Self::expires_within(&state.token, minimum_validity_ms))
            .map(|state| (state.file_io.clone(), state.token.expire_at_millis))
    }

    fn build_static_file_io(&self, token: &RESTToken) -> Result<FileIO> {
        let merged_props = RESTUtil::merge(Some(self.catalog_options.to_map()), Some(&token.token));
        let mut builder = FileIO::from_path(&self.path)?.with_props(merged_props);
        builder = builder.with_cache_context(self.file_io_cache.clone());
        builder = builder.with_local_cache(self.local_cache.clone());
        builder.build()
    }

    async fn refresh_token(&self) -> Result<RESTToken> {
        let response = self.api.load_table_token(&self.identifier).await?;
        let expires_at_millis =
            response
                .expires_at_millis
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: format!(
                        "Token response for table '{}' missing expires_at_millis",
                        self.identifier.full_name()
                    ),
                    source: None,
                })?;

        let merged_token = self.merge_token_with_catalog_options(response.token);
        Ok(RESTToken::new(merged_token, expires_at_millis))
    }

    fn expires_within(token: &RESTToken, minimum_validity_ms: i64) -> bool {
        let current_time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        token.expire_at_millis.saturating_sub(current_time)
            < TOKEN_EXPIRATION_SAFE_TIME_MILLIS.max(minimum_validity_ms)
    }

    fn merge_token_with_catalog_options(
        &self,
        token: HashMap<String, String>,
    ) -> HashMap<String, String> {
        let mut merged = token;
        // An OSS writer explicitly selects OpenDAL. A token hint for a read-only
        // SDK must not replace it on initial load or credential refresh.
        if self.path.starts_with("oss://")
            && self
                .catalog_options
                .get(OSS_IMPL)
                .is_some_and(|v| v.eq_ignore_ascii_case("legacy"))
            && merged
                .get(OSS_IMPL)
                .is_some_and(|v| v.eq_ignore_ascii_case("jindo") || v.eq_ignore_ascii_case("cpp"))
        {
            merged.remove(OSS_IMPL);
        }
        if let Some(dlf_oss_endpoint) = self.catalog_options.get(CatalogOptions::DLF_OSS_ENDPOINT) {
            if !dlf_oss_endpoint.trim().is_empty() {
                merged.insert(OSS_ENDPOINT.to_string(), dlf_oss_endpoint.clone());
            }
        }
        merged
    }
}

#[async_trait::async_trait]
impl FileIOProvider for RESTTokenFileIO {
    async fn create(&self, path: &str) -> Result<(opendal::Operator, String)> {
        self.current_file_io().await?.create_static(path)
    }

    async fn create_with_cache_namespace(
        &self,
        path: &str,
    ) -> Result<(opendal::Operator, String, Option<String>)> {
        let file_io = self.current_file_io().await?;
        let cache_namespace = file_io.cache_namespace_for_path(path)?;
        let (op, relative_path) = file_io.create_static(path)?;
        Ok((op, relative_path, Some(cache_namespace)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::extract::State;
    use axum::routing::get;
    use axum::{Json, Router};
    use bytes::Bytes;

    use super::*;
    use crate::api::GetTableTokenResponse;
    use crate::io::cache::create_local_cache;
    use crate::spec::BlobDescriptor;
    use crate::BlobReader;

    async fn token(State(requests): State<Arc<AtomicUsize>>) -> Json<GetTableTokenResponse> {
        let request = requests.fetch_add(1, Ordering::SeqCst);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let lifetime = if request == 0 {
            TOKEN_EXPIRATION_SAFE_TIME_MILLIS / 2
        } else {
            TOKEN_EXPIRATION_SAFE_TIME_MILLIS * 2
        };
        Json(GetTableTokenResponse {
            token: HashMap::new(),
            expires_at_millis: Some(now + lifetime),
        })
    }

    async fn token_api() -> (
        Options,
        Arc<RESTApi>,
        Arc<AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        let requests = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/v1/databases/database/tables/table/token", get(token))
            .with_state(requests.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let mut options = Options::new();
        options.set(CatalogOptions::URI, format!("http://{address}"));
        options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
        options.set(CatalogOptions::TOKEN, "test-token");
        let api = Arc::new(RESTApi::new(options.clone(), false).await.unwrap());
        (options, api, requests, server)
    }

    fn file_io_cache(options: &Options) -> FileIOCacheContext {
        FileIOCacheContext::from_props(options.to_map()).unwrap()
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn test_rest_token_keeps_explicit_writable_oss_backend() {
        let (mut options, api, _, server) = token_api().await;
        let path = "oss://bucket/table";
        options.set(OSS_IMPL, "legacy");
        let mut provider = RESTTokenFileIO::new(
            Identifier::new("database", "table"),
            path.into(),
            options.clone(),
            api,
            None,
            file_io_cache(&options),
        );
        let mut token = HashMap::from([
            (OSS_ENDPOINT.into(), "https://oss.example.com".into()),
            ("fs.oss.accessKeyId".into(), "test-id".into()),
            ("fs.oss.accessKeySecret".into(), "test-key".into()),
        ]);
        for sdk in ["jindo", "CPP"] {
            token.insert(OSS_IMPL.into(), sdk.into());
            token.insert("fs.oss.securityToken".into(), format!("sts-{sdk}"));
            let merged = provider.merge_token_with_catalog_options(token.clone());
            assert_eq!(merged["fs.oss.securityToken"], format!("sts-{sdk}"));
            let io = provider
                .build_static_file_io(&RESTToken::new(merged, i64::MAX))
                .unwrap();
            let (op, _) = io.create_static(path).unwrap();
            assert_eq!(op.info().scheme(), "oss");
            assert!(op.info().capability().write);
        }
        provider.catalog_options = Options::new();
        assert_eq!(
            provider.merge_token_with_catalog_options(token.clone()),
            token
        );
        server.abort();
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn test_rest_token_file_io_propagates_parent_dir_requirement() {
        let (options, api, _, server) = token_api().await;
        let oss_provider = Arc::new(
            RESTTokenFileIO::new(
                Identifier::new("database", "table"),
                "oss://bucket/table".into(),
                options.clone(),
                api.clone(),
                None,
                file_io_cache(&options),
            )
            .with_initial_token(RESTToken::new(
                HashMap::from([
                    (OSS_ENDPOINT.into(), "https://oss.example.com".into()),
                    ("fs.oss.accessKeyId".into(), "test-id".into()),
                    ("fs.oss.accessKeySecret".into(), "test-key".into()),
                ]),
                i64::MAX,
            )),
        );
        let oss_io = oss_provider.build_file_io().await.unwrap();
        assert!(!oss_io.requires_parent_dir_for_write());

        #[cfg(feature = "storage-fs")]
        {
            let dir = tempfile::tempdir().unwrap();
            let fs_provider = Arc::new(
                RESTTokenFileIO::new(
                    Identifier::new("database", "table"),
                    dir.path().to_string_lossy().into_owned(),
                    options.clone(),
                    api,
                    None,
                    file_io_cache(&options),
                )
                .with_initial_token(RESTToken::new(HashMap::new(), i64::MAX)),
            );
            let fs_io = fs_provider.build_file_io().await.unwrap();
            assert!(fs_io.requires_parent_dir_for_write());
        }

        server.abort();
    }

    // Separate table loads share the catalog caches but can have different grants.
    async fn cached_table_loads(
        dir: &std::path::Path,
        disk: Option<&std::path::Path>,
        budget: &str,
    ) -> impl Fn(i64) -> Arc<RESTTokenFileIO> {
        let mut options = Options::new();
        options.set(CatalogOptions::URI, "http://localhost:1");
        options.set(CatalogOptions::TOKEN_PROVIDER, "bear");
        options.set(CatalogOptions::TOKEN, "test-token");
        let api = Arc::new(RESTApi::new(options.clone(), false).await.unwrap());
        options.set(CatalogOptions::FILE_FORMAT_METADATA_CACHE_MAX_SIZE, budget);
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        if let Some(disk) = disk {
            options.set(CatalogOptions::LOCAL_CACHE_DIR, disk.to_string_lossy());
        }
        let local = create_local_cache(&options).unwrap();
        let context = file_io_cache(&options);
        let path = dir.to_string_lossy().into_owned();
        move |expiry| {
            Arc::new(
                RESTTokenFileIO::new(
                    Identifier::new("database", "table"),
                    path.clone(),
                    options.clone(),
                    api.clone(),
                    local.clone(),
                    context.clone(),
                )
                .with_initial_token(RESTToken::new(HashMap::new(), expiry)),
            )
        }
    }

    #[tokio::test]
    async fn rest_table_loads_invalidate_the_same_object() {
        let dir = tempfile::tempdir().unwrap();
        let disk = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot-1");
        let path = path.to_str().unwrap();
        for cache_dir in [None, Some(disk.path())] {
            let load = cached_table_loads(dir.path(), cache_dir, "1 MiB").await;
            let first = load(i64::MAX).build_file_io().await.unwrap();
            let second = load(i64::MAX - 1).build_file_io().await.unwrap();
            std::fs::write(path, b"old").unwrap();
            let input = first.new_input(path).unwrap();
            assert_eq!(input.read().await.unwrap().as_ref(), b"old");
            second.delete_file(path).await.unwrap();
            assert!(input.read().await.is_err());
            second
                .new_output(path)
                .unwrap()
                .write(Bytes::from_static(b"new"))
                .await
                .unwrap();
            assert_eq!(input.read().await.unwrap().as_ref(), b"new");
            second
                .new_output(path)
                .unwrap()
                .write(Bytes::from_static(b"longer"))
                .await
                .unwrap();
            assert_eq!(input.read().await.unwrap().as_ref(), b"longer");
            let destination = dir.path().join("snapshot-2");
            let destination = destination.to_str().unwrap();
            std::fs::write(destination, b"stale").unwrap();
            let target = first.new_input(destination).unwrap();
            assert_eq!(target.read().await.unwrap().as_ref(), b"stale");
            std::fs::remove_file(destination).unwrap();
            second.rename(path, destination).await.unwrap();
            assert!(input.read().await.is_err());
            assert_eq!(target.read().await.unwrap().as_ref(), b"longer");
        }
    }

    #[tokio::test]
    async fn rest_table_loads_reuse_disk_blocks_across_expiries() {
        let dir = tempfile::tempdir().unwrap();
        let disk = tempfile::tempdir().unwrap();
        let path = dir.path().join("manifest-1");
        std::fs::write(&path, b"manifest").unwrap();
        let load = cached_table_loads(dir.path(), Some(disk.path()), "1 MiB").await;
        for i in 0..4 {
            let io = load(i64::MAX - i).build_file_io().await.unwrap();
            let input = io.new_input(path.to_str().unwrap()).unwrap();
            assert_eq!(input.read().await.unwrap().as_ref(), b"manifest");
            if i == 0 {
                // Subsequent loads must find the same cached size and block.
                std::fs::remove_file(&path).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn rest_zero_metadata_budget_keeps_local_cache_reuse() {
        use crate::io::FileRead;
        let dir = tempfile::tempdir().unwrap();
        let load = cached_table_loads(dir.path(), None, "0").await;
        let path = dir.path().join("snapshot-1");
        std::fs::write(&path, b"data").unwrap();
        for expiry in [i64::MAX, i64::MAX - 1] {
            let io = load(expiry).build_file_io().await.unwrap();
            let input = io.new_input(path.to_str().unwrap()).unwrap();
            let reader = input.reader().await.unwrap();
            assert_eq!(reader.read(0..4).await.unwrap().as_ref(), b"data");
            if expiry == i64::MAX {
                std::fs::remove_file(&path).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn test_token_file_io_keeps_catalog_local_cache() {
        let table_directory = tempfile::tempdir().unwrap();
        let (mut options, api, _, server) = token_api().await;
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        let local_cache = create_local_cache(&options).unwrap();
        let file_io_cache = file_io_cache(&options);
        let token_file_io = Arc::new(RESTTokenFileIO::new(
            Identifier::new("database", "table"),
            table_directory.path().to_string_lossy().into_owned(),
            options,
            api,
            local_cache,
            file_io_cache,
        ));

        let file_io = token_file_io.build_file_io().await.unwrap();

        assert!(file_io.has_local_cache());
        server.abort();
    }

    #[tokio::test]
    async fn token_refresh_preserves_the_file_key_on_an_existing_input() {
        use crate::io::FileRead;

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("data.parquet");
        std::fs::write(&file, b"data").unwrap();
        let (options, api, requests, server) = token_api().await;
        let initial = HashMap::from([("fs.oss.accessKeyId".to_string(), "first".to_string())]);
        let provider = Arc::new(
            RESTTokenFileIO::new(
                Identifier::new("database", "table"),
                dir.path().to_string_lossy().into_owned(),
                options.clone(),
                api,
                None,
                file_io_cache(&options),
            )
            .with_initial_token(RESTToken::new(initial, i64::MAX)),
        );
        let io = provider.build_file_io().await.unwrap();
        let input = io.new_input(file.to_str().unwrap()).unwrap();
        let before = input.reader().await.unwrap();
        let before_index = io.global_index_cache.context().for_file(&before, 4);
        assert_eq!(requests.load(Ordering::SeqCst), 0);
        provider
            .state
            .write()
            .await
            .as_mut()
            .unwrap()
            .token
            .expire_at_millis = 0;
        let after = input.reader().await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(before.cache_key().unwrap(), after.cache_key().unwrap());
        let after_index = io.global_index_cache.context().for_file(&after, 4);
        assert_eq!(before_index.key, after_index.key);
        server.abort();
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn signing_requires_a_matching_root_and_sufficient_lifetime() {
        let (mut options, api, requests, server) = token_api().await;
        options.set(OSS_ENDPOINT, "https://oss.example.com");
        let root = "oss://bucket/table";
        let cache = file_io_cache(&options);
        let io = RESTTokenFileIO::new(
            Identifier::new("database", "table"),
            root.into(),
            options,
            api,
            None,
            cache,
        );
        assert!(io.signing_file_io("oss://bucket/other", 1).await.is_err());
        assert_eq!(requests.load(Ordering::SeqCst), 0);
        let hour = TOKEN_EXPIRATION_SAFE_TIME_MILLIS;
        // The first token only covers half an hour. Never hand it to a one-hour signer.
        assert!(io.signing_file_io(root, hour).await.is_err());
        io.signing_file_io(root, hour).await.unwrap();
        io.signing_file_io(root, hour).await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert!(io.signing_file_io(root, 3 * hour).await.is_err());
        assert_eq!(requests.load(Ordering::SeqCst), 3);
        server.abort();
    }

    #[tokio::test]
    async fn object_table_uploads_share_token_refresh() {
        use crate::spec::{Schema, TableSchema, PATH_OPTION};
        use crate::table::ObjectTable;

        let dir = tempfile::tempdir().unwrap();
        let location = dir.path().to_str().unwrap();
        let (options, api, requests, server) = token_api().await;
        let identifier = Identifier::new("database", "table");
        let provider = Arc::new(RESTTokenFileIO::new(
            identifier.clone(),
            location.into(),
            options.clone(),
            api,
            None,
            file_io_cache(&options),
        ));
        let schema = Schema::builder()
            .option("type", "object-table")
            .option(PATH_OPTION, location)
            .build()
            .unwrap();
        let table = ObjectTable::try_new(
            provider.build_file_io().await.unwrap(),
            identifier,
            &TableSchema::new(0, &schema),
        )
        .unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 1);

        // The initial token is already inside the refresh window.
        let mut uploads = tokio::task::JoinSet::new();
        for rank in 0..8u8 {
            let table = table.clone();
            uploads.spawn(async move {
                let mut writer = table.new_writer(&format!("step/rank_{rank}")).await?;
                writer.write(Bytes::from_static(b"part")).await?;
                writer.write(Bytes::from(vec![rank])).await?;
                writer.close().await
            });
        }
        while let Some(result) = uploads.join_next().await {
            result.unwrap().unwrap();
        }
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        for rank in 0..8u8 {
            let data = std::fs::read(dir.path().join(format!("step/rank_{rank}"))).unwrap();
            assert_eq!(data, [b'p', b'a', b'r', b't', rank]);
        }
        server.abort();
    }

    #[tokio::test]
    async fn test_file_io_refreshes_expiring_token() {
        let table_directory = tempfile::tempdir().unwrap();
        let file_path = table_directory.path().join("data");
        let (options, api, requests, server) = token_api().await;
        let file_io_cache = file_io_cache(&options);
        let token_file_io = Arc::new(RESTTokenFileIO::new(
            Identifier::new("database", "table"),
            table_directory.path().to_string_lossy().into_owned(),
            options,
            api,
            None,
            file_io_cache,
        ));

        let file_io = token_file_io.build_file_io().await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        let file_io = Arc::new(file_io);
        let mut checks = Vec::new();
        for _ in 0..8 {
            let file_io = file_io.clone();
            let path = file_path.to_string_lossy().into_owned();
            checks.push(tokio::spawn(async move { file_io.exists(&path).await }));
        }
        for check in checks {
            assert!(!check.await.unwrap().unwrap());
        }
        assert_eq!(requests.load(Ordering::SeqCst), 2);

        file_io
            .new_output(file_path.to_string_lossy().as_ref())
            .unwrap()
            .write(Bytes::from_static(b"data"))
            .await
            .unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 2);

        let bytes = file_io
            .new_input(file_path.to_string_lossy().as_ref())
            .unwrap()
            .read()
            .await
            .unwrap();
        assert_eq!(bytes, Bytes::from_static(b"data"));
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn test_initial_token_skips_first_request_and_still_refreshes() {
        let table_directory = tempfile::tempdir().unwrap();
        let file_path = table_directory.path().join("data");
        let (options, api, requests, server) = token_api().await;
        let file_io_cache = file_io_cache(&options);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let token_file_io = Arc::new(
            RESTTokenFileIO::new(
                Identifier::new("database", "table"),
                table_directory.path().to_string_lossy().into_owned(),
                options,
                api,
                None,
                file_io_cache,
            )
            .with_initial_token(RESTToken::new(
                HashMap::new(),
                now + TOKEN_EXPIRATION_SAFE_TIME_MILLIS * 2,
            )),
        );

        let file_io = token_file_io.build_file_io().await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 0);
        assert!(!file_io
            .exists(file_path.to_string_lossy().as_ref())
            .await
            .unwrap());
        assert_eq!(requests.load(Ordering::SeqCst), 0);

        token_file_io
            .state
            .write()
            .await
            .as_mut()
            .unwrap()
            .token
            .expire_at_millis = 0;
        assert!(!file_io
            .exists(file_path.to_string_lossy().as_ref())
            .await
            .unwrap());
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn test_blob_reader_reuses_refreshing_file_io() {
        let table_directory = tempfile::tempdir().unwrap();
        let file_path = table_directory.path().join("blob");
        std::fs::write(&file_path, b"abcdefghij").unwrap();
        let (options, api, requests, server) = token_api().await;
        let file_io_cache = file_io_cache(&options);
        let token_file_io = Arc::new(RESTTokenFileIO::new(
            Identifier::new("database", "table"),
            table_directory.path().to_string_lossy().into_owned(),
            options,
            api,
            None,
            file_io_cache,
        ));

        let file_io = token_file_io.build_file_io().await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        let uri = url::Url::from_file_path(file_path).unwrap().to_string();
        let descriptor = BlobDescriptor::new(uri, 2, 4).serialize();
        let values = BlobReader::from_file_io(file_io)
            .read_blobs(&[descriptor])
            .await
            .unwrap();

        assert_eq!(values, vec![b"cdef".to_vec()]);
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn test_blob_stream_reuses_refreshing_file_io() {
        let table_directory = tempfile::tempdir().unwrap();
        let file_path = table_directory.path().join("blob");
        std::fs::write(&file_path, b"abcdefghij").unwrap();
        let (options, api, requests, server) = token_api().await;
        let file_io_cache = file_io_cache(&options);
        let token_file_io = Arc::new(RESTTokenFileIO::new(
            Identifier::new("database", "table"),
            table_directory.path().to_string_lossy().into_owned(),
            options,
            api,
            None,
            file_io_cache,
        ));

        let file_io = token_file_io.build_file_io().await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        let uri = url::Url::from_file_path(file_path).unwrap().to_string();
        let descriptor = BlobDescriptor::new(uri, 2, 4).serialize();
        let mut stream = BlobReader::from_file_io(file_io)
            .open_blob(&descriptor)
            .unwrap();

        assert_eq!(stream.read(2).await.unwrap(), b"cd");
        assert_eq!(stream.read(2).await.unwrap(), b"ef");
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        server.abort();
    }
}
