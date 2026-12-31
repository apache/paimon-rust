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

//! Java-style per-bucket file placement and manifest path resolution.

use super::external_path::ExternalPathProvider;
use super::Table;
use crate::spec::{
    bucket_path_under, data_file_path, relative_bucket_path, BinaryRow, CoreOptions, ManifestEntry,
    PartitionComputer, TableSchema,
};
use crate::Result;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// Match the textual path returned by Java Path for a URI without an authority.
pub(super) fn java_file_path(path: &str) -> String {
    if let Some((scheme, tail)) = path.split_once(":///") {
        format!("{scheme}:/{tail}")
    } else {
        path.to_string()
    }
}

impl Table {
    /// Resolve a batch in input order. Like Java DataFilePathFactories, reuse
    /// the parent directory for all files in the same partition and bucket.
    pub fn data_file_paths<'a>(
        &self,
        entries: impl IntoIterator<Item = &'a ManifestEntry>,
    ) -> Result<Vec<String>> {
        let paths = BucketPaths::for_schema(self.location(), self.schema())?;
        let mut parents = HashMap::new();
        entries
            .into_iter()
            .map(|entry| {
                let file = entry.file();
                if let Some(path) = &file.external_path {
                    return Ok(path.clone());
                }
                let partition = entry.partition();
                let bucket = entry.bucket();
                let parent = match parents.entry((partition, bucket)) {
                    Entry::Occupied(e) => e.into_mut(),
                    Entry::Vacant(e) => {
                        e.insert(java_file_path(&paths.resolve(partition, bucket)?))
                    }
                };
                Ok(file.data_file_path(parent))
            })
            .collect()
    }

    pub(super) fn data_file_bucket_path(&self, partition: &[u8], bucket: i32) -> Result<String> {
        BucketPaths::new(self.data_file_location(), self.schema())?.resolve(partition, bucket)
    }
}

/// The data directory and partition rules, independent of the table's FileIO.
#[derive(PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BucketPaths {
    location: String,
    computer: Option<PartitionComputer>,
}

pub(super) fn partition_computer(
    schema: &crate::spec::TableSchema,
) -> Result<Option<PartitionComputer>> {
    if schema.partition_keys().is_empty() {
        return Ok(None);
    }
    let options = schema.core_options();
    PartitionComputer::new(
        schema.partition_keys(),
        schema.fields(),
        options.partition_default_name(),
        options.legacy_partition_name(),
    )
    .map(Some)
}

/// Check serialized worker input before resolving a path or importing an unpartitioned commit.
#[cfg(feature = "internal-api")]
pub fn validate_unpartitioned_input(table: &Table, partition: &[u8]) -> Result<()> {
    if table.schema().partition_keys().is_empty() {
        validate_empty_partition(partition)?;
    }
    Ok(())
}

fn validate_empty_partition(partition: &[u8]) -> Result<()> {
    if !super::source::is_empty_partition(partition) {
        return Err(crate::Error::DataInvalid {
            message: "A non-empty partition requires a partitioned schema".into(),
            source: None,
        });
    }
    Ok(())
}

impl BucketPaths {
    pub fn for_schema(location: &str, schema: &TableSchema) -> Result<Self> {
        let root = data_file_path(location, schema.core_options().data_file_path_directory());
        Self::new(java_file_path(&root), schema)
    }

    fn new(location: String, schema: &TableSchema) -> Result<Self> {
        let computer = partition_computer(schema)?;
        Ok(Self { location, computer })
    }

    #[cfg(feature = "internal-api")]
    pub fn partition_fields(&self) -> &[crate::spec::DataField] {
        self.computer.as_ref().map_or(&[], |c| &c.partition_fields)
    }

    fn partition(&self, bytes: &[u8]) -> Result<Option<(&PartitionComputer, BinaryRow)>> {
        match &self.computer {
            Some(computer) => Ok(Some((computer, BinaryRow::from_serialized_bytes(bytes)?))),
            None => {
                validate_empty_partition(bytes)?;
                Ok(None)
            }
        }
    }

    #[cfg(feature = "internal-api")]
    pub fn location(&self) -> &str {
        &self.location
    }

    #[cfg(feature = "internal-api")]
    pub fn values(&self, partition: &[u8]) -> Result<Vec<(String, String)>> {
        match self.partition(partition)? {
            Some((computer, row)) => computer.generate_part_values(&row),
            None => Ok(Vec::new()),
        }
    }

    fn partition_path(&self, partition: &[u8]) -> Result<String> {
        match self.partition(partition)? {
            Some((computer, row)) => computer.generate_partition_path(&row),
            None => Ok(String::new()),
        }
    }

    #[cfg(feature = "internal-api")]
    pub fn relative(
        &self,
        partition: &[u8],
        bucket: i32,
        directory: Option<&str>,
    ) -> Result<String> {
        Ok(relative_bucket_path(
            &self.partition_path(partition)?,
            bucket,
            directory,
        ))
    }

    pub fn resolve(&self, partition: &[u8], bucket: i32) -> Result<String> {
        Ok(bucket_path_under(
            &self.location,
            &self.partition_path(partition)?,
            bucket,
        ))
    }
}

/// Java's DataFilePathFactory.formatIdentifier strips a Hadoop compression
/// extension but retains the original case of the format name.
pub(super) fn data_file_format_identifier(file_name: &str) -> Option<&str> {
    let (stem, extension) = file_name.rsplit_once('.')?;
    if ["gz", "bz2", "deflate", "snappy", "lz4", "zst"]
        .iter()
        .any(|known| extension.eq_ignore_ascii_case(known))
    {
        stem.rsplit_once('.').map(|(_, format)| format)
    } else {
        Some(extension)
    }
}

/// Select a location once per new data/changelog/Blob file. Sidecars use the
/// selected file's parent; they must never advance the external-path provider.
pub(super) struct DataFilePathFactory {
    bucket_path: String,
    file_uuid: uuid::Uuid,
    file_counter: AtomicU64,
    external: Option<Mutex<ExternalPathProvider>>,
}

pub(super) struct DataFilePath {
    pub path: String,
    pub external_path: Option<String>,
}

impl DataFilePath {
    pub fn parent(&self) -> &str {
        self.path
            .rsplit_once('/')
            .expect("data file has a parent")
            .0
    }
}

impl DataFilePathFactory {
    pub fn new(
        table: &str,
        partition: &str,
        bucket: i32,
        options: &HashMap<String, String>,
    ) -> Result<Self> {
        let options_view = CoreOptions::new(options);
        let directory = options_view.data_file_path_directory();
        let bucket_path = bucket_path_under(&data_file_path(table, directory), partition, bucket);
        let relative = relative_bucket_path(partition, bucket, directory);
        Ok(Self {
            bucket_path,
            file_uuid: uuid::Uuid::new_v4(),
            file_counter: AtomicU64::new(0),
            external: ExternalPathProvider::new(options, &relative)?.map(Mutex::new),
        })
    }

    pub fn bucket_path(&self) -> &str {
        &self.bucket_path
    }

    /// Java shares the UUID and counter across all physical column files.
    pub fn new_file_name(&self, prefix: &str, format: &str) -> String {
        let counter = self.file_counter.fetch_add(1, Ordering::Relaxed);
        format!("{prefix}{}-{counter}.{format}", self.file_uuid)
    }

    pub fn new_path(&self, name: &str) -> Result<DataFilePath> {
        let external_path = self
            .external
            .as_ref()
            .map(|provider| {
                provider
                    .lock()
                    .map_err(|_| crate::Error::UnexpectedError {
                        message: "External path provider lock is poisoned".into(),
                        source: None,
                    })
                    .map(|mut provider| provider.next_path(name))
            })
            .transpose()?;
        let path = external_path
            .clone()
            .unwrap_or_else(|| format!("{}/{name}", self.bucket_path));
        Ok(DataFilePath {
            path,
            external_path,
        })
    }
}
