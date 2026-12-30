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

//! Catalog factory for creating catalogs based on configuration options.
//!
//! This module provides a factory pattern for creating different catalog types
//! (filesystem, REST, etc.) based on the `metastore` option.
//!
//! # Example
//!
//! ```ignore
//! use std::collections::HashMap;
//! use paimon::{CatalogFactory, Options};
//!
//! // Create a filesystem catalog
//! let mut options = Options::new();
//! options.set("warehouse", "/path/to/warehouse");
//! let catalog = CatalogFactory::create(options).await?;
//!
//! // Create a REST catalog
//! let mut options = Options::new();
//! options.set("metastore", "rest");
//! options.set("uri", "http://localhost:8080");
//! options.set("warehouse", "my_warehouse");
//! let catalog = CatalogFactory::create(options).await?;
//! ```

use std::sync::Arc;

use crate::catalog::{Catalog, FileSystemCatalog, RESTCatalog};
use crate::common::{CatalogOptions, Options};
use crate::error::{ConfigInvalidSnafu, Result};

/// Supported catalog types.
const METASTORE_FILESYSTEM: &str = "filesystem";
const METASTORE_REST: &str = "rest";
const METASTORE_HIVE: &str = "hive";
const METASTORE_JDBC: &str = "jdbc";

/// Factory for creating Paimon catalogs.
///
/// The factory determines the catalog type based on the `metastore` option:
/// - `"filesystem"` (default): Creates a [`FileSystemCatalog`]
/// - `"rest"`: Creates a [`RESTCatalog`]
/// - `"hive"`: Reads Paimon tables registered in Hive (requires the `hive` feature)
/// - `"jdbc"`: Uses Java-compatible SQL metadata (requires the `jdbc` feature)
///
/// # Example
///
/// ```ignore
/// use paimon::{CatalogFactory, Options};
///
/// let mut options = Options::new();
/// options.set("warehouse", "/path/to/warehouse");
/// let catalog = CatalogFactory::create(options).await?;
/// ```
pub struct CatalogFactory;

impl CatalogFactory {
    /// Create a catalog based on the provided options.
    ///
    /// The catalog type is determined by the `metastore` option:
    /// - `"filesystem"` (default): Creates a filesystem-based catalog
    /// - `"rest"`: Creates a REST-based catalog
    ///
    /// # Arguments
    /// * `options` - Configuration options containing warehouse path, URI, etc.
    ///
    /// # Returns
    /// An `Arc<dyn Catalog>` that can be used for database and table operations.
    ///
    /// # Errors
    /// - Returns an error if required options are missing
    /// - Returns an error if the metastore type is unknown
    pub async fn create(options: Options) -> Result<Arc<dyn Catalog>> {
        let metastore = options
            .get(CatalogOptions::METASTORE)
            .map(|s| s.as_str())
            .unwrap_or(METASTORE_FILESYSTEM);

        match metastore {
            METASTORE_FILESYSTEM => Self::create_blocking(options, FileSystemCatalog::new).await,
            METASTORE_REST => Self::create_rest_catalog(options).await,
            #[cfg(feature = "hive")]
            METASTORE_HIVE => Self::create_blocking(options, super::HiveCatalog::new).await,
            #[cfg(not(feature = "hive"))]
            METASTORE_HIVE => ConfigInvalidSnafu {
                message: "Hive catalog requires the 'hive' feature",
            }.fail(),
            #[cfg(feature = "jdbc")]
            METASTORE_JDBC => Ok(Arc::new(super::JdbcCatalog::new(options).await?)),
            #[cfg(not(feature = "jdbc"))]
            METASTORE_JDBC => ConfigInvalidSnafu {
                message: "JDBC catalog requires the 'jdbc' feature",
            }.fail(),
            _ => ConfigInvalidSnafu {
                message: format!(
                    "Unknown metastore type: '{metastore}'. Available types: {METASTORE_FILESYSTEM}, {METASTORE_REST}, {METASTORE_HIVE}, {METASTORE_JDBC}"
                ),
            }
            .fail(),
        }
    }

    // Initializing the shared local cache can block on a file lock.
    async fn create_blocking<C: Catalog + 'static>(
        options: Options,
        create: fn(Options) -> Result<C>,
    ) -> Result<Arc<dyn Catalog>> {
        let catalog = tokio::task::spawn_blocking(move || create(options))
            .await
            .map_err(|error| crate::Error::UnexpectedError {
                message: "Catalog initialization task failed".into(),
                source: Some(Box::new(error)),
            })??;
        Ok(Arc::new(catalog))
    }

    /// Create a REST catalog.
    async fn create_rest_catalog(options: Options) -> Result<Arc<dyn Catalog>> {
        let catalog = RESTCatalog::new(options, true).await?;
        let options = catalog.options().clone();
        super::CachingCatalog::wrap(Arc::new(catalog), &options)
    }
}

#[cfg(test)]
// Skip on Windows: these tests use a hardcoded POSIX warehouse
// (`/tmp/test-warehouse`), which is not a valid absolute Windows path, so
// `FileIO::from_path` cannot derive a `file://` URL from it. See #397.
#[cfg(not(windows))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_create_filesystem_catalog() {
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, "/tmp/test-warehouse");

        let result = CatalogFactory::create(options).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_create_filesystem_catalog_explicit() {
        let mut options = Options::new();
        options.set(CatalogOptions::METASTORE, "filesystem");
        options.set(CatalogOptions::WAREHOUSE, "/tmp/test-warehouse");

        let result = CatalogFactory::create(options).await;
        assert!(result.is_ok());
    }

    #[test]
    fn test_shared_cache_factory_init_does_not_block_current_thread_runtime() {
        use std::fs::File;
        use std::sync::mpsc;
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let mut options = Options::new();
        options.set(
            CatalogOptions::WAREHOUSE,
            directory.path().join("warehouse").to_str().unwrap(),
        );
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        options.set(CatalogOptions::LOCAL_CACHE_SHARED, "true");
        options.set(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "1 MiB");
        options.set(
            CatalogOptions::LOCAL_CACHE_DIR,
            directory.path().to_str().unwrap(),
        );
        drop(FileSystemCatalog::new(options.clone()).unwrap());
        let gate = File::open(
            directory
                .path()
                .join("paimon-shared-local-cache-v1/directory.lock"),
        )
        .unwrap();
        gate.lock().unwrap();

        let (tx, rx) = mpsc::channel();
        let catalog_thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    tx.send(()).unwrap();
                });
                CatalogFactory::create(options).await.unwrap();
            });
        });
        let runtime_progressed = rx.recv_timeout(Duration::from_secs(2)).is_ok();
        drop(gate);
        catalog_thread.join().unwrap();
        assert!(runtime_progressed, "catalog factory blocked the runtime");
    }

    #[tokio::test]
    async fn test_missing_warehouse_option() {
        let options = Options::new();
        let result = CatalogFactory::create(options).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_unknown_metastore_type() {
        let mut options = Options::new();
        options.set(CatalogOptions::METASTORE, "unknown");
        options.set(CatalogOptions::WAREHOUSE, "/tmp/test");

        let result = CatalogFactory::create(options).await;
        assert!(result.is_err());
    }
}
