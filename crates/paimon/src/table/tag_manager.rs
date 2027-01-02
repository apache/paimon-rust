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

//! Tag metadata stored in table files.
//!
//! Reference: [org.apache.paimon.utils.TagManager](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/utils/TagManager.java)
//! and [pypaimon.tag.tag_manager.TagManager](https://github.com/apache/paimon-rust/blob/main/paimon-python/pypaimon/tag/tag_manager.py).

use crate::catalog::DEFAULT_MAIN_BRANCH;
use crate::io::FileIO;
use crate::spec::Snapshot;
use crate::table::RESTEnv;
use chrono::{Datelike, Timelike};
use futures::stream::{self, StreamExt, TryStreamExt};
use opendal::raw::get_basename;
use std::time::Duration;

mod auto_tag;
mod cache;
use auto_tag::AutoTagFormat;
use cache::InvalidateOnDrop;
pub(crate) use cache::TagCache;

const TAG_DIR: &str = "tag";
const TAG_PREFIX: &str = "tag-";
// Bound concurrent reads when a table has many tags.
const TAG_READ_CONCURRENCY: usize = 32;

/// A tag's full snapshot, local creation timestamp and exact retention in seconds.
pub type TagMetadata = (
    Snapshot,
    Option<chrono::NaiveDateTime>,
    Option<serde_json::Number>,
);

/// Manager for tag metadata in table files.
///
/// Tags are named snapshots stored as JSON at `{table_path}/tag/tag-{name}`.
/// Tags without retention use Snapshot JSON. Retained tags also include Java-compatible
/// creation time and retention metadata.
///
/// Reference: [org.apache.paimon.utils.TagManager](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/utils/TagManager.java)
#[derive(Debug, Clone)]
pub struct TagManager {
    file_io: FileIO,
    table_path: String,
    branch: String,
    rest_env: Option<RESTEnv>,
    auto_tag_format: Result<Option<AutoTagFormat>, String>,
}

impl TagManager {
    pub fn new(file_io: FileIO, table_path: String) -> Self {
        Self {
            file_io,
            table_path,
            branch: DEFAULT_MAIN_BRANCH.to_string(),
            rest_env: None,
            auto_tag_format: Ok(None),
        }
    }

    pub(super) fn for_table(table: &super::Table) -> Self {
        Self {
            file_io: table.file_io.clone(),
            table_path: table.location.clone(),
            branch: table.branch.clone(),
            rest_env: table.rest_env.clone(),
            auto_tag_format: AutoTagFormat::from_options(table.schema.options()),
        }
    }

    fn invalidate_on_write(&self) -> Option<InvalidateOnDrop<'_>> {
        self.rest_env
            .as_ref()
            .and_then(RESTEnv::tag_cache)
            .map(TagCache::invalidate_on_drop)
    }

    /// Path to the tag directory (e.g. `table_path/tag`).
    pub fn tag_directory(&self) -> String {
        if self.branch == DEFAULT_MAIN_BRANCH {
            format!("{}/{}", self.table_path, TAG_DIR)
        } else {
            format!(
                "{}/branch/branch-{}/{}",
                self.table_path, self.branch, TAG_DIR
            )
        }
    }

    /// Create a TagManager for a branch of this table.
    pub fn with_branch(&self, branch_name: &str) -> Self {
        Self {
            branch: branch_name.to_string(),
            // Like Java copyWithBranch, this path has no schema for the other branch.
            auto_tag_format: Ok(None),
            ..self.clone()
        }
    }

    /// Path to the tag file for the given name (e.g. `tag/tag-my_tag`).
    pub fn tag_path(&self, tag_name: &str) -> String {
        format!("{}/{}{}", self.tag_directory(), TAG_PREFIX, tag_name)
    }

    /// Check if a tag exists.
    pub async fn tag_exists(&self, tag_name: &str) -> crate::Result<bool> {
        validate_tag_name(tag_name)?;
        let path = self.tag_path(tag_name);
        let input = self.file_io.new_input(&path)?;
        input.exists().await
    }

    /// Read the current tag file, or return `None` if it does not exist.
    pub async fn get(&self, tag_name: &str) -> crate::Result<Option<Snapshot>> {
        Ok(self
            .get_with_bytes(tag_name)
            .await?
            .map(|(snapshot, _)| snapshot))
    }

    /// Return the exact tag bytes that selected this snapshot, including retention metadata.
    pub(super) async fn get_with_bytes(
        &self,
        tag_name: &str,
    ) -> crate::Result<Option<(Snapshot, bytes::Bytes)>> {
        let Some(bytes) = self.read_tag_file(tag_name).await? else {
            return Ok(None);
        };
        let snapshot = serde_json::from_slice(&bytes).map_err(|e| invalid_tag_json(tag_name, e))?;
        Ok(Some((snapshot, bytes)))
    }

    /// Resolve a scan's tag selector using the cache for this loaded branch.
    pub(crate) async fn get_for_scan(&self, tag_name: &str) -> crate::Result<Option<Snapshot>> {
        let Some(env) = &self.rest_env else {
            return self.get(tag_name).await;
        };
        let Some(cache) = env.tag_cache() else {
            return self.get(tag_name).await;
        };
        let identifier = env.identifier().with_branch(&self.branch)?;
        if &identifier != env.identifier() {
            return self.get(tag_name).await;
        }
        cache
            .get(&identifier, env.uuid(), tag_name, || async {
                // A recreated table can reuse this storage path.
                env.current_table_identity_checked().await?;
                let snapshot = self.get(tag_name).await?;
                if snapshot.is_some() {
                    env.current_table_identity_checked().await?;
                }
                Ok(snapshot)
            })
            .await
    }

    /// Read the full tag JSON, retaining the original wall-clock time and duration precision.
    pub async fn read_tag_file(&self, tag_name: &str) -> crate::Result<Option<bytes::Bytes>> {
        validate_tag_name(tag_name)?;
        let path = self.tag_path(tag_name);
        let input = self.file_io.new_input(&path)?;
        match input.read().await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(crate::Error::IoUnexpected { ref source, .. })
                if source.kind() == opendal::ErrorKind::NotFound =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Get a tag's snapshot, creation time and retention in seconds.
    ///
    /// The file's local wall-clock time uses Arrow's timezone-less TIMESTAMP_MILLIS
    /// encoding. Returns `None` when the tag does not exist. Missing or unparsable
    /// metadata fields are `None`.
    pub async fn get_with_metadata(
        &self,
        tag_name: &str,
    ) -> crate::Result<Option<(Snapshot, Option<i64>, Option<f64>)>> {
        Ok(self.get_with_raw_metadata(tag_name).await?.map(
            |(snapshot, create_time, time_retained)| {
                (
                    snapshot,
                    create_time.map(|value| value.and_utc().timestamp_millis()),
                    time_retained.and_then(|value| value.as_f64()),
                )
            },
        ))
    }

    /// Read the local creation time and the exact decimal retention alongside the snapshot.
    pub async fn get_with_raw_metadata(
        &self,
        tag_name: &str,
    ) -> crate::Result<Option<TagMetadata>> {
        let Some(bytes) = self.read_tag_file(tag_name).await? else {
            return Ok(None);
        };
        let value: serde_json::Value =
            serde_json::from_slice(&bytes).map_err(|e| invalid_tag_json(tag_name, e))?;
        let create_time = value
            .get(FIELD_TAG_CREATE_TIME)
            .and_then(parse_tag_create_time);
        let time_retained = value
            .get(FIELD_TAG_TIME_RETAINED)
            .and_then(serde_json::Value::as_number)
            .cloned();
        let snapshot = serde_json::from_value(value).map_err(|e| invalid_tag_json(tag_name, e))?;
        Ok(Some((snapshot, create_time, time_retained)))
    }

    /// Like [`Self::list_all`], with the local creation time encoding and
    /// retention in seconds described by [`Self::get_with_metadata`].
    #[allow(clippy::type_complexity)]
    pub async fn list_all_with_metadata(
        &self,
    ) -> crate::Result<Vec<(String, Snapshot, Option<i64>, Option<f64>)>> {
        Ok(self
            .list_all_with_raw_metadata()
            .await?
            .into_iter()
            .map(|(name, (snapshot, create_time, retained))| {
                (
                    name,
                    snapshot,
                    create_time.map(|value| value.and_utc().timestamp_millis()),
                    retained.and_then(|value| value.as_f64()),
                )
            })
            .collect())
    }

    /// Load full tags without losing the sub-millisecond part of their creation time.
    pub async fn list_all_with_raw_metadata(&self) -> crate::Result<Vec<(String, TagMetadata)>> {
        let names = self.list_all_names().await?;
        stream::iter(names)
            .map(|name| async move {
                let metadata = self.get_with_raw_metadata(&name).await?.ok_or_else(|| {
                    crate::Error::DataInvalid {
                        message: format!("tag '{name}' disappeared during listing"),
                        source: None,
                    }
                })?;
                Ok::<_, crate::Error>((name, metadata))
            })
            .buffered(TAG_READ_CONCURRENCY)
            .try_collect()
            .await
    }

    /// List the tag files on this branch, sorted by name.
    pub async fn list_all_names(&self) -> crate::Result<Vec<String>> {
        let tag_dir = self.tag_directory();
        let statuses = match self.file_io.list_status(&tag_dir).await {
            Ok(s) => s,
            Err(crate::Error::IoUnexpected { ref source, .. })
                if source.kind() == opendal::ErrorKind::NotFound =>
            {
                return Ok(Vec::new());
            }
            Err(e) => return Err(e),
        };
        let mut names: Vec<String> = statuses
            .into_iter()
            .filter(|s| !s.is_dir)
            .filter_map(|s| {
                get_basename(&s.path)
                    .strip_prefix(TAG_PREFIX)
                    .map(str::to_string)
            })
            .collect();
        names.sort_unstable();
        Ok(names)
    }

    /// Create a tag by writing the snapshot JSON to the tag path.
    pub async fn create(&self, tag_name: &str, snapshot: &Snapshot) -> crate::Result<()> {
        self.create_with_retention(tag_name, snapshot, None).await
    }

    /// Create a tag with an optional retention in Java's `TimeUtils.parseDuration` format.
    /// A bare integer denotes milliseconds; units from days through nanoseconds are supported.
    pub async fn create_with_retention(
        &self,
        tag_name: &str,
        snapshot: &Snapshot,
        time_retained: Option<&str>,
    ) -> crate::Result<()> {
        validate_tag_name(tag_name)?;
        self.validate_no_auto_tag(tag_name, snapshot.id()).await?;
        let path = self.tag_path(tag_name);
        let serialize_error = |e| crate::Error::DataInvalid {
            message: format!("failed to serialize snapshot for tag '{tag_name}': {e}"),
            source: Some(Box::new(e)),
        };
        let json = if let Some(value) = time_retained {
            let duration =
                parse_tag_time_retained(value).ok_or_else(|| crate::Error::ConfigInvalid {
                    message: format!("Invalid tag retention: {value:?}"),
                })?;
            let now = chrono::Local::now();
            let tag = RetainedTag {
                snapshot,
                tag_create_time: [
                    i64::from(now.year()),
                    i64::from(now.month()),
                    i64::from(now.day()),
                    i64::from(now.hour()),
                    i64::from(now.minute()),
                    i64::from(now.second()),
                    i64::from(now.nanosecond()),
                ],
                // Decimal seconds preserve nanoseconds even when the duration is too large
                // for an f64 to represent its fractional part.
                tag_time_retained: serde_json::from_str(&format!(
                    "{}.{:09}",
                    duration.as_secs(),
                    duration.subsec_nanos()
                ))
                .map_err(&serialize_error)?,
            };
            serde_json::to_string(&tag)
        } else {
            serde_json::to_string(snapshot)
        }
        .map_err(serialize_error)?;
        let _invalidate = self.invalidate_on_write();
        self.file_io.mkdirs_for_write(&self.tag_directory()).await?;
        let output = self.file_io.new_output(&path)?;
        output.write(bytes::Bytes::from(json)).await
    }

    /// Replace an existing tag's snapshot and optional retention.
    ///
    /// An explicit retention resets the creation time. `None` removes both TTL fields.
    /// Validation completes before writing. The existence check and overwrite are not
    /// atomic; concurrent tag changes and rollback after storage failures are not supported.
    pub async fn replace(
        &self,
        tag_name: &str,
        snapshot: &Snapshot,
        time_retained: Option<&str>,
    ) -> crate::Result<()> {
        if !self.tag_exists(tag_name).await? {
            return Err(crate::Error::TagNotExist {
                tag_name: tag_name.to_string(),
            });
        }
        self.create_with_retention(tag_name, snapshot, time_retained)
            .await
    }

    /// Delete a tag file.
    pub async fn delete(&self, tag_name: &str) -> crate::Result<()> {
        validate_tag_name(tag_name)?;
        let _invalidate = self.invalidate_on_write();
        let path = self.tag_path(tag_name);
        self.file_io.delete_file(&path).await
    }

    /// Rename a tag, preserving its snapshot pointer and the `tagCreateTime` /
    /// `tagTimeRetained` metadata by moving the raw tag file. Errors if the
    /// source tag is missing or the target name already exists.
    ///
    /// Uses copy-then-delete rather than a native rename: object stores and the
    /// in-memory backend do not support rename.
    pub async fn rename(&self, tag_name: &str, target_tag_name: &str) -> crate::Result<()> {
        validate_tag_name(tag_name)?;
        validate_tag_name(target_tag_name)?;
        let src = self.tag_path(tag_name);
        let dst = self.tag_path(target_tag_name);
        if !self.file_io.new_input(&src)?.exists().await? {
            return Err(crate::Error::TagNotExist {
                tag_name: tag_name.to_owned(),
            });
        }
        if self.file_io.new_input(&dst)?.exists().await? {
            return Err(crate::Error::TagAlreadyExist {
                tag_name: target_tag_name.to_owned(),
            });
        }
        let _invalidate = self.invalidate_on_write();
        self.file_io.copy_file(&src, &dst).await?;
        self.file_io.delete_file(&src).await
    }

    /// Read the current tag files as `(name, snapshot)` pairs sorted by name.
    pub async fn list_all(&self) -> crate::Result<Vec<(String, Snapshot)>> {
        let names = self.list_all_names().await?;
        stream::iter(names)
            .map(|name| async move {
                let snapshot = self
                    .get(&name)
                    .await?
                    .ok_or_else(|| crate::Error::DataInvalid {
                        message: format!("tag '{name}' disappeared during listing"),
                        source: None,
                    })?;
                Ok::<_, crate::Error>((name, snapshot))
            })
            .buffered(TAG_READ_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Java Tag.trimToSnapshot, preserving snapshot fields unknown to Rust.
    pub(super) fn trim_to_snapshot(name: &str, bytes: &[u8]) -> crate::Result<bytes::Bytes> {
        let mut json: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(bytes).map_err(|e| invalid_tag_json(name, e))?;
        json.remove(FIELD_TAG_CREATE_TIME);
        json.remove(FIELD_TAG_TIME_RETAINED);
        serde_json::to_vec(&json)
            .map(bytes::Bytes::from)
            .map_err(|e| invalid_tag_json(name, e))
    }
}

/// Java `Tag` adds these two fields on top of the snapshot schema.
const FIELD_TAG_CREATE_TIME: &str = "tagCreateTime";
const FIELD_TAG_TIME_RETAINED: &str = "tagTimeRetained";

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct RetainedTag<'a> {
    #[serde(flatten)]
    snapshot: &'a Snapshot,
    tag_create_time: [i64; 7],
    tag_time_retained: serde_json::Number,
}

/// Match Java's unsigned integer syntax and signed 64-bit value/seconds limits.
pub fn parse_tag_time_retained(value: &str) -> Option<Duration> {
    let value = value.trim();
    let pos = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(pos);
    let number = number.parse::<i64>().ok()? as u64;
    let duration = match unit.trim().to_ascii_lowercase().as_str() {
        "d" | "day" | "days" => Duration::from_secs(number.checked_mul(86_400)?),
        "h" | "hour" | "hours" => Duration::from_secs(number.checked_mul(3_600)?),
        "m" | "min" | "minute" | "minutes" => Duration::from_secs(number.checked_mul(60)?),
        "s" | "sec" | "secs" | "second" | "seconds" => Duration::from_secs(number),
        "" | "ms" | "milli" | "millis" | "millisecond" | "milliseconds" => {
            Duration::from_millis(number)
        }
        "\u{b5}s" | "micro" | "micros" | "microsecond" | "microseconds" => {
            Duration::from_micros(number)
        }
        "ns" | "nano" | "nanos" | "nanosecond" | "nanoseconds" => Duration::from_nanos(number),
        _ => return None,
    };
    (duration.as_secs() <= i64::MAX as u64).then_some(duration)
}

fn invalid_tag_json(tag_name: &str, source: serde_json::Error) -> crate::Error {
    crate::Error::DataInvalid {
        message: format!("tag '{tag_name}' JSON invalid: {source}"),
        source: Some(Box::new(source)),
    }
}

fn validate_tag_name(tag_name: &str) -> crate::Result<()> {
    let invalid = tag_name.trim().is_empty()
        || tag_name.trim_end() != tag_name
        || tag_name.contains('/')
        || tag_name.contains('\\')
        || tag_name.chars().any(char::is_control);
    if invalid {
        return Err(crate::Error::ConfigInvalid {
            message: format!("Invalid tag name: {tag_name:?}"),
        });
    }
    Ok(())
}

/// Decode a Jackson-serialized `LocalDateTime`.
///
/// Jackson's `LocalDateTimeSerializer` emits
/// `[year, month, day, hour, minute, second, nanoOfSecond]` and omits trailing
/// zero components, so the array may hold as few as five items. Anything that is
/// not such an array -- or that does not describe a real instant -- yields
/// `None` so one odd tag file cannot fail the whole listing.
fn parse_tag_create_time(value: &serde_json::Value) -> Option<chrono::NaiveDateTime> {
    let items = value.as_array()?;
    if items.len() < 5 || items.len() > 7 {
        return None;
    }
    let mut parts = [0i64; 7];
    for (slot, item) in parts.iter_mut().zip(items) {
        *slot = item.as_i64()?;
    }
    let [year, month, day, hour, minute, second, nano] = parts;

    let date = chrono::NaiveDate::from_ymd_opt(
        i32::try_from(year).ok()?,
        u32::try_from(month).ok()?,
        u32::try_from(day).ok()?,
    )?;
    let time = chrono::NaiveTime::from_hms_nano_opt(
        u32::try_from(hour).ok()?,
        u32::try_from(minute).ok()?,
        u32::try_from(second).ok()?,
        u32::try_from(nano).ok()?,
    )?;
    Some(date.and_time(time))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIOBuilder;
    use crate::spec::CommitKind;
    use bytes::Bytes;

    fn test_file_io() -> FileIO {
        FileIOBuilder::new("memory").build().unwrap()
    }

    fn test_snapshot(id: i64) -> Snapshot {
        Snapshot::builder()
            .version(3)
            .id(id)
            .schema_id(0)
            .base_manifest_list("base-list".to_string())
            .delta_manifest_list("delta-list".to_string())
            .commit_user("test-user".to_string())
            .commit_identifier(0)
            .commit_kind(CommitKind::APPEND)
            .time_millis(1000 * id as u64)
            .build()
    }

    async fn write_tag(file_io: &FileIO, tm: &TagManager, name: &str, snapshot: &Snapshot) {
        let path = tm.tag_path(name);
        let json = serde_json::to_string(snapshot).unwrap();
        let output = file_io.new_output(&path).unwrap();
        output.write(Bytes::from(json)).await.unwrap();
    }

    #[tokio::test]
    async fn test_create_tag_without_retention_writes_plain_snapshot() {
        let file_io = test_file_io();
        let tm = TagManager::new(file_io.clone(), "memory:/test_tag_create_plain".to_string());
        let snapshot = test_snapshot(1);
        for name in ["legacy", "none"] {
            if name == "legacy" {
                tm.create(name, &snapshot).await.unwrap();
            } else {
                tm.create_with_retention(name, &snapshot, None)
                    .await
                    .unwrap();
            }
            let bytes = file_io
                .new_input(&tm.tag_path(name))
                .unwrap()
                .read()
                .await
                .unwrap();
            assert_eq!(bytes.as_ref(), serde_json::to_vec(&snapshot).unwrap());
        }
    }

    #[tokio::test]
    async fn test_replace_tag_changes_snapshot_and_requires_existing_tag() {
        let file_io = test_file_io();
        let tm = TagManager::new(file_io.clone(), "memory:/test_tag_replace".to_string());
        assert!(matches!(
            tm.replace("missing", &test_snapshot(2), None).await,
            Err(crate::Error::TagNotExist { tag_name }) if tag_name == "missing"
        ));
        assert!(!file_io.exists(&tm.tag_directory()).await.unwrap());

        tm.create("release", &test_snapshot(1)).await.unwrap();
        tm.replace("release", &test_snapshot(2), None)
            .await
            .unwrap();
        assert_eq!(tm.get("release").await.unwrap(), Some(test_snapshot(2)));
        assert_eq!(tm.list_all_names().await.unwrap(), vec!["release"]);
    }

    #[tokio::test]
    async fn test_replace_tag_resets_retention_metadata_and_clears_omitted_ttl() {
        let file_io = test_file_io();
        let tm = TagManager::new(file_io.clone(), "memory:/test_tag_replace_ttl".to_string());
        let snapshot = test_snapshot(1);
        let path = tm.tag_path("release");
        tm.create("release", &snapshot).await.unwrap();
        for (retention, seconds) in [("1d", "86400.000000000"), ("2d", "172800.000000000")] {
            if retention == "2d" {
                // Seed a known old time so the test does not depend on clock resolution.
                let bytes = file_io.new_input(&path).unwrap().read().await.unwrap();
                let mut value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                value[FIELD_TAG_CREATE_TIME] = serde_json::json!([2000, 1, 1, 0, 0, 0, 0]);
                file_io
                    .new_output(&path)
                    .unwrap()
                    .write(Bytes::from(serde_json::to_vec(&value).unwrap()))
                    .await
                    .unwrap();
            }
            let before = chrono::Local::now().naive_local();
            tm.replace("release", &snapshot, Some(retention))
                .await
                .unwrap();
            let after = chrono::Local::now().naive_local();
            let bytes = file_io.new_input(&path).unwrap().read().await.unwrap();
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                value[FIELD_TAG_TIME_RETAINED]
                    .as_number()
                    .unwrap()
                    .to_string(),
                seconds
            );
            let created = parse_tag_create_time(&value[FIELD_TAG_CREATE_TIME]).unwrap();
            assert!(before <= created && created <= after);
            assert_eq!(serde_json::from_value::<Snapshot>(value).unwrap(), snapshot);
        }
        tm.replace("release", &snapshot, None).await.unwrap();
        let bytes = file_io.new_input(&path).unwrap().read().await.unwrap();
        assert_eq!(bytes.as_ref(), serde_json::to_vec(&snapshot).unwrap());
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(value.get(FIELD_TAG_CREATE_TIME).is_none());
        assert!(value.get(FIELD_TAG_TIME_RETAINED).is_none());
    }

    #[tokio::test]
    async fn test_replace_tag_validation_preserves_original_bytes() {
        let file_io = test_file_io();
        let tm = TagManager::new(
            file_io.clone(),
            "memory:/test_tag_replace_invalid".to_string(),
        );
        tm.create_with_retention("release", &test_snapshot(1), Some("1d"))
            .await
            .unwrap();
        let path = tm.tag_path("release");
        let original = file_io.new_input(&path).unwrap().read().await.unwrap();
        for name in ["", " ", "release ", "../tag-release", "a/b", "a\\b", "a\nb"] {
            assert!(matches!(
                tm.replace(name, &test_snapshot(2), None).await,
                Err(crate::Error::ConfigInvalid { .. })
            ));
            assert_eq!(
                file_io.new_input(&path).unwrap().read().await.unwrap(),
                original
            );
        }
        for retention in [
            "",
            "bad",
            "-1d",
            "1.5h",
            "PT24H",
            "9223372036854775808ns",
            "106751991167301d",
        ] {
            assert!(matches!(
                tm.replace("release", &test_snapshot(2), Some(retention))
                    .await,
                Err(crate::Error::ConfigInvalid { .. })
            ));
            assert_eq!(
                file_io.new_input(&path).unwrap().read().await.unwrap(),
                original
            );
        }
        assert_eq!(tm.list_all_names().await.unwrap(), vec!["release"]);
    }

    #[tokio::test]
    async fn test_replace_tag_keeps_branch_managers_isolated() {
        let file_io = test_file_io();
        let main = TagManager::new(
            file_io.clone(),
            "memory:/test_tag_replace_branch".to_string(),
        );
        let branch = main.with_branch("dev");
        main.create("release", &test_snapshot(1)).await.unwrap();
        branch.create("release", &test_snapshot(10)).await.unwrap();
        let main_path = main.tag_path("release");
        let original_main = file_io.new_input(&main_path).unwrap().read().await.unwrap();
        branch
            .replace("release", &test_snapshot(20), Some("2d"))
            .await
            .unwrap();
        assert_eq!(
            file_io.new_input(&main_path).unwrap().read().await.unwrap(),
            original_main
        );
        assert_eq!(
            branch.get("release").await.unwrap(),
            Some(test_snapshot(20))
        );
        let branch_path = branch.tag_path("release");
        let original_branch = file_io
            .new_input(&branch_path)
            .unwrap()
            .read()
            .await
            .unwrap();
        main.replace("release", &test_snapshot(2), None)
            .await
            .unwrap();
        assert_eq!(
            file_io
                .new_input(&branch_path)
                .unwrap()
                .read()
                .await
                .unwrap(),
            original_branch
        );
        assert_eq!(main.get("release").await.unwrap(), Some(test_snapshot(2)));
        main.create("main_only", &test_snapshot(2)).await.unwrap();
        assert!(matches!(
            branch.replace("main_only", &test_snapshot(20), None).await,
            Err(crate::Error::TagNotExist { .. })
        ));
        assert!(!branch.tag_exists("main_only").await.unwrap());
    }

    #[tokio::test]
    async fn test_rename_tag_preserves_metadata() {
        let tm = TagManager::new(test_file_io(), "memory:/test_tag_rename".to_string());
        let snapshot = test_snapshot(7);
        tm.create_with_retention("v1", &snapshot, Some("1d"))
            .await
            .unwrap();
        let (_, before_create, before_retained) =
            tm.get_with_metadata("v1").await.unwrap().unwrap();
        assert!(before_create.is_some());
        assert!(before_retained.is_some());

        tm.rename("v1", "release").await.unwrap();

        // Source gone; target keeps the original snapshot and metadata verbatim.
        assert!(tm.get("v1").await.unwrap().is_none());
        let (snap, after_create, after_retained) =
            tm.get_with_metadata("release").await.unwrap().unwrap();
        assert_eq!(snap.id(), 7);
        assert_eq!(after_create, before_create);
        assert_eq!(after_retained, before_retained);

        // A missing source or an existing target is rejected.
        assert!(matches!(
            tm.rename("missing", "whatever").await,
            Err(crate::Error::TagNotExist { tag_name }) if tag_name == "missing"
        ));
        tm.create("other", &test_snapshot(8)).await.unwrap();
        assert!(matches!(
            tm.rename("release", "other").await,
            Err(crate::Error::TagAlreadyExist { tag_name }) if tag_name == "other"
        ));
    }

    #[tokio::test]
    async fn test_create_tag_with_retention_writes_java_metadata() {
        let file_io = test_file_io();
        let tm = TagManager::new(
            file_io.clone(),
            "memory:/test_tag_create_retained".to_string(),
        );
        let snapshot = test_snapshot(1);
        for (retention, expected) in [
            ("1d", "86400.000000000"),
            ("12h", "43200.000000000"),
            ("30m", "1800.000000000"),
            ("500micro", "0.000500000"),
            ("1ns", "0.000000001"),
            ("0", "0.000000000"),
            ("9223372036854775807ns", "9223372036.854775807"),
            ("9223372036854775807", "9223372036854775.807000000"),
            ("9223372036854775807s", "9223372036854775807.000000000"),
        ] {
            let before = chrono::Local::now().naive_local();
            tm.create_with_retention("retained", &snapshot, Some(retention))
                .await
                .unwrap();
            let after = chrono::Local::now().naive_local();
            let bytes = file_io
                .new_input(&tm.tag_path("retained"))
                .unwrap()
                .read()
                .await
                .unwrap();
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                value[FIELD_TAG_TIME_RETAINED]
                    .as_number()
                    .unwrap()
                    .to_string(),
                expected
            );
            assert_eq!(value[FIELD_TAG_CREATE_TIME].as_array().unwrap().len(), 7);
            let created = parse_tag_create_time(&value[FIELD_TAG_CREATE_TIME]).unwrap();
            assert!(before <= created && created <= after);
            assert_eq!(serde_json::from_value::<Snapshot>(value).unwrap(), snapshot);
            assert_eq!(tm.get("retained").await.unwrap(), Some(snapshot.clone()));
        }
    }

    #[test]
    fn test_parse_tag_retention_matches_java_units() {
        for (units, duration) in [
            (vec!["d", "day", "days"], Duration::from_secs(86_400)),
            (vec!["h", "hour", "hours"], Duration::from_secs(3_600)),
            (
                vec!["m", "min", "minute", "minutes"],
                Duration::from_secs(60),
            ),
            (
                vec!["s", "sec", "secs", "second", "seconds"],
                Duration::from_secs(1),
            ),
            (
                vec!["", "ms", "milli", "millis", "millisecond", "milliseconds"],
                Duration::from_millis(1),
            ),
            (
                vec!["\u{b5}s", "micro", "micros", "microsecond", "microseconds"],
                Duration::from_micros(1),
            ),
            (
                vec!["ns", "nano", "nanos", "nanosecond", "nanoseconds"],
                Duration::from_nanos(1),
            ),
        ] {
            for unit in units {
                assert_eq!(
                    parse_tag_time_retained(&format!(" 1 {} ", unit.to_ascii_uppercase())),
                    Some(duration)
                );
            }
        }
        assert_eq!(
            parse_tag_time_retained("106751991167300d"),
            Some(Duration::from_secs(106_751_991_167_300 * 86_400))
        );
    }

    #[tokio::test]
    async fn test_create_tag_with_invalid_retention_does_not_write() {
        let file_io = test_file_io();
        let tm = TagManager::new(
            file_io.clone(),
            "memory:/test_tag_create_invalid".to_string(),
        );
        let snapshot = test_snapshot(1);
        for value in [
            "",
            " ",
            "-1d",
            "+1d",
            "1.5h",
            "PT24H",
            "1fortnight",
            "1us",
            "9223372036854775808ns",
            "106751991167301d",
            "9223372036854775807h",
        ] {
            assert!(
                matches!(
                    tm.create_with_retention("invalid", &snapshot, Some(value))
                        .await,
                    Err(crate::Error::ConfigInvalid { .. })
                ),
                "{value:?}"
            );
            assert!(!tm.tag_exists("invalid").await.unwrap());
        }
        assert!(!file_io.exists(&tm.tag_directory()).await.unwrap());
    }

    #[tokio::test]
    async fn test_list_all_names_missing_dir_returns_empty() {
        let file_io = test_file_io();
        let tm = TagManager::new(file_io, "memory:/test_tag_missing".to_string());
        assert!(tm.list_all_names().await.unwrap().is_empty());
        assert!(tm.list_all().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_tag_operations_reject_unsafe_names() {
        let tm = TagManager::new(test_file_io(), "memory:/warehouse/table".to_string());
        let snapshot = test_snapshot(1);

        for name in ["", " ", "tag ", "nested/tag", "nested\\tag", "bad\nname"] {
            assert!(matches!(
                tm.create(name, &snapshot).await,
                Err(crate::Error::ConfigInvalid { .. })
            ));
            assert!(matches!(
                tm.tag_exists(name).await,
                Err(crate::Error::ConfigInvalid { .. })
            ));
            assert!(matches!(
                tm.get(name).await,
                Err(crate::Error::ConfigInvalid { .. })
            ));
            assert!(matches!(
                tm.delete(name).await,
                Err(crate::Error::ConfigInvalid { .. })
            ));
        }
    }

    #[tokio::test]
    async fn test_leading_whitespace_tag_name_compatibility() {
        let tm = TagManager::new(test_file_io(), "memory:/warehouse/table".to_string());
        let snapshot = test_snapshot(1);

        tm.create(" tag", &snapshot).await.unwrap();
        assert_eq!(tm.get(" tag").await.unwrap(), Some(snapshot));
        assert_eq!(tm.list_all().await.unwrap().len(), 1);
        assert_eq!(tm.list_all_with_metadata().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_trailing_whitespace_does_not_alias_tag() {
        let tm = TagManager::new(test_file_io(), "memory:/warehouse/table".to_string());
        let snapshot = test_snapshot(1);

        tm.create("tag", &snapshot).await.unwrap();
        assert!(matches!(
            tm.delete("tag ").await,
            Err(crate::Error::ConfigInvalid { .. })
        ));
        assert_eq!(tm.get("tag").await.unwrap(), Some(snapshot));
    }

    #[tokio::test]
    async fn test_list_all_names_sorted() {
        let file_io = test_file_io();
        let table_path = "memory:/test_tag_sorted".to_string();
        file_io.mkdirs(&format!("{table_path}/tag/")).await.unwrap();
        let tm = TagManager::new(file_io.clone(), table_path);
        for name in ["v3", "v1", "v2"] {
            write_tag(&file_io, &tm, name, &test_snapshot(1)).await;
        }
        assert_eq!(tm.list_all_names().await.unwrap(), vec!["v1", "v2", "v3"]);
    }

    /// Write a raw tag JSON built from a snapshot plus the two Java-only
    /// fields, so the on-disk shape matches what Flink/Spark produce.
    async fn write_tag_json(
        file_io: &FileIO,
        tm: &TagManager,
        name: &str,
        snapshot: &Snapshot,
        extra: &[(&str, serde_json::Value)],
    ) {
        let mut value = serde_json::to_value(snapshot).unwrap();
        let map = value.as_object_mut().unwrap();
        for (key, v) in extra {
            map.insert((*key).to_string(), v.clone());
        }
        let output = file_io.new_output(&tm.tag_path(name)).unwrap();
        output
            .write(Bytes::from(serde_json::to_vec(&value).unwrap()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_get_with_metadata_reads_java_fields() {
        let file_io = test_file_io();
        let table_path = "memory:/test_tag_meta".to_string();
        file_io.mkdirs(&format!("{table_path}/tag/")).await.unwrap();
        let tm = TagManager::new(file_io.clone(), table_path);

        // Jackson writes LocalDateTime as [y, mo, d, h, mi, s, nano] and omits
        // trailing zero components; Duration is decimal seconds.
        write_tag_json(
            &file_io,
            &tm,
            "full",
            &test_snapshot(1),
            &[
                (
                    "tagCreateTime",
                    serde_json::json!([2024, 1, 2, 3, 4, 5, 123_000_000]),
                ),
                ("tagTimeRetained", serde_json::json!(259_200.0)),
            ],
        )
        .await;

        let (snap, create_time, retained) = tm.get_with_metadata("full").await.unwrap().unwrap();
        assert_eq!(snap.id(), 1);
        // 2024-01-02T03:04:05.123 UTC
        assert_eq!(create_time, Some(1_704_164_645_123));
        assert_eq!(retained, Some(259_200.0));
    }

    #[tokio::test]
    async fn test_get_with_metadata_pads_truncated_time_array() {
        let file_io = test_file_io();
        let table_path = "memory:/test_tag_meta_short".to_string();
        file_io.mkdirs(&format!("{table_path}/tag/")).await.unwrap();
        let tm = TagManager::new(file_io.clone(), table_path);

        // Jackson drops the trailing zero second and nano, leaving five items.
        write_tag_json(
            &file_io,
            &tm,
            "short",
            &test_snapshot(2),
            &[("tagCreateTime", serde_json::json!([2024, 1, 2, 3, 4]))],
        )
        .await;

        let (_, create_time, retained) = tm.get_with_metadata("short").await.unwrap().unwrap();
        // 2024-01-02T03:04:00 UTC
        assert_eq!(create_time, Some(1_704_164_640_000));
        assert_eq!(retained, None, "absent retention stays absent");
    }

    #[tokio::test]
    async fn test_get_with_metadata_absent_fields_are_none() {
        let file_io = test_file_io();
        let table_path = "memory:/test_tag_meta_absent".to_string();
        file_io.mkdirs(&format!("{table_path}/tag/")).await.unwrap();
        let tm = TagManager::new(file_io.clone(), table_path);
        write_tag(&file_io, &tm, "plain", &test_snapshot(3)).await;

        let (snap, create_time, retained) = tm.get_with_metadata("plain").await.unwrap().unwrap();
        assert_eq!(snap.id(), 3);
        assert_eq!(create_time, None);
        assert_eq!(retained, None);
    }

    /// A malformed shape must not fail the whole read: the snapshot still loads
    /// and the unparsable field is reported as absent.
    #[tokio::test]
    async fn test_get_with_metadata_tolerates_bad_shapes() {
        let file_io = test_file_io();
        let table_path = "memory:/test_tag_meta_bad".to_string();
        file_io.mkdirs(&format!("{table_path}/tag/")).await.unwrap();
        let tm = TagManager::new(file_io.clone(), table_path);

        for (name, extra) in [
            (
                "iso_string",
                vec![("tagCreateTime", serde_json::json!("2024-01-02T03:04:05"))],
            ),
            (
                "too_short",
                vec![("tagCreateTime", serde_json::json!([2024, 1]))],
            ),
            (
                "impossible_date",
                vec![("tagCreateTime", serde_json::json!([2024, 13, 40, 3, 4]))],
            ),
            (
                "retained_string",
                vec![("tagTimeRetained", serde_json::json!("PT72H"))],
            ),
        ] {
            write_tag_json(&file_io, &tm, name, &test_snapshot(4), &extra).await;
            let (snap, create_time, retained) = tm.get_with_metadata(name).await.unwrap().unwrap();
            assert_eq!(snap.id(), 4, "{name}: snapshot must still load");
            assert!(
                create_time.is_none() && retained.is_none(),
                "{name}: unparsable metadata must be reported as absent"
            );
        }
    }

    #[tokio::test]
    async fn test_list_all_with_metadata_keeps_order() {
        let file_io = test_file_io();
        let table_path = "memory:/test_tag_meta_list".to_string();
        file_io.mkdirs(&format!("{table_path}/tag/")).await.unwrap();
        let tm = TagManager::new(file_io.clone(), table_path);

        write_tag_json(
            &file_io,
            &tm,
            "a",
            &test_snapshot(1),
            &[("tagTimeRetained", serde_json::json!(60.0))],
        )
        .await;
        write_tag(&file_io, &tm, "b", &test_snapshot(2)).await;

        let rows = tm.list_all_with_metadata().await.unwrap();
        let names: Vec<&str> = rows.iter().map(|(n, _, _, _)| n.as_str()).collect();
        assert_eq!(names, vec!["a", "b"]);
        assert_eq!(rows[0].3, Some(60.0));
        assert_eq!(rows[1].3, None);
    }

    #[tokio::test]
    async fn test_list_all_loads_pairs() {
        let file_io = test_file_io();
        let table_path = "memory:/test_tag_pairs".to_string();
        file_io.mkdirs(&format!("{table_path}/tag/")).await.unwrap();
        let tm = TagManager::new(file_io.clone(), table_path);
        write_tag(&file_io, &tm, "a", &test_snapshot(1)).await;
        write_tag(&file_io, &tm, "b", &test_snapshot(2)).await;
        let pairs = tm.list_all().await.unwrap();
        let names: Vec<&str> = pairs.iter().map(|(n, _)| n.as_str()).collect();
        let ids: Vec<i64> = pairs.iter().map(|(_, s)| s.id()).collect();
        assert_eq!(names, vec!["a", "b"]);
        assert_eq!(ids, vec![1, 2]);
    }
}
