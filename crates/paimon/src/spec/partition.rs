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

//! Mirrors Java [Partition](https://github.com/apache/paimon/blob/release-1.4/paimon-api/src/main/java/org/apache/paimon/partition/Partition.java)
//! and its [PartitionStatistics](https://github.com/apache/paimon/blob/release-1.4/paimon-api/src/main/java/org/apache/paimon/partition/PartitionStatistics.java) base.

use super::{BinaryRow, PartitionComputer};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// A partition row and its physical file statistics, as returned by TableScan.
#[derive(Debug, Clone)]
pub struct PartitionEntry {
    pub partition: BinaryRow,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub file_count: i64,
    /// Epoch instant, matching Java DataFileMeta.creationTimeEpochMillis.
    pub last_file_creation_time: Option<i64>,
    pub total_buckets: i32,
}

impl Default for PartitionEntry {
    fn default() -> Self {
        Self {
            partition: BinaryRow::from_datums(&[]),
            record_count: 0,
            file_size_in_bytes: 0,
            file_count: 0,
            last_file_creation_time: None,
            total_buckets: 0,
        }
    }
}

impl PartitionEntry {
    pub(crate) fn to_partition<S: FromIterator<(String, String)>>(
        &self,
        computer: &PartitionComputer,
    ) -> crate::Result<Partition<S>> {
        let spec = computer
            .generate_part_values(&self.partition)?
            .into_iter()
            .collect();
        Ok(Partition {
            spec,
            record_count: self.record_count,
            file_size_in_bytes: self.file_size_in_bytes,
            file_count: self.file_count,
            last_file_creation_time: self.last_file_creation_time.unwrap_or(0),
            total_buckets: self.total_buckets,
            done: false,
            created_at: None,
            created_by: None,
            updated_at: None,
            updated_by: None,
            options: None,
        })
    }
}

/// A partition with aggregate statistics and audit metadata, as tracked by the catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Partition<S = HashMap<String, String>> {
    pub spec: S,
    /// Statistics are optional on the wire: one the catalog leaves out was never reported, so it
    /// reads as [`Self::UNKNOWN`] rather than as an exact zero.
    #[serde(default = "unknown_statistic")]
    pub record_count: i64,
    #[serde(default = "unknown_statistic")]
    pub file_size_in_bytes: i64,
    #[serde(default = "unknown_statistic")]
    pub file_count: i64,
    #[serde(default = "unknown_statistic")]
    pub last_file_creation_time: i64,
    #[serde(default)]
    pub total_buckets: i32,
    #[serde(default)]
    pub done: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<HashMap<String, String>>,
}

impl Partition {
    /// A statistic the catalog never had reported to it.
    ///
    /// On this plane — what `list_partitions` observed — any negative value means the field was
    /// never measured, and `-1` is the canonical spelling. `0` is an exact zero and must stay
    /// distinguishable from it: a partition nobody reported on is not an empty partition. The
    /// counterpart for file-level counts is [`crate::spec::DataFileMeta::ROW_COUNT_UNKNOWN`].
    ///
    /// This says nothing about the delta plane used by snapshot commits, where a negative value is
    /// a decrement to apply rather than a missing measurement.
    pub const UNKNOWN: i64 = -1;

    /// A partition with no buckets, or none the catalog knows of. Format tables have no buckets.
    pub const UNKNOWN_TOTAL_BUCKETS: i32 = -1;

    /// Whether a statistic read off a partition is a measurement rather than [`Self::UNKNOWN`].
    pub fn is_known(value: i64) -> bool {
        value >= 0
    }
}

fn unknown_statistic() -> i64 {
    Partition::UNKNOWN
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_partition_roundtrip_minimal() {
        let original = Partition {
            spec: HashMap::from([("dt".to_string(), "2024-01-01".to_string())]),
            record_count: 100,
            file_size_in_bytes: 2048,
            file_count: 3,
            last_file_creation_time: 1700000000000,
            total_buckets: 4,
            done: false,
            created_at: None,
            created_by: None,
            updated_at: None,
            updated_by: None,
            options: None,
        };
        let json = serde_json::to_string(&original).unwrap();
        let decoded: Partition = serde_json::from_str(&json).unwrap();
        assert_eq!(original, decoded);
    }

    #[test]
    fn test_partition_roundtrip_full() {
        let original = Partition {
            spec: HashMap::from([
                ("dt".to_string(), "2024-01-01".to_string()),
                ("hr".to_string(), "12".to_string()),
            ]),
            record_count: 100,
            file_size_in_bytes: 2048,
            file_count: 3,
            last_file_creation_time: 1700000000000,
            total_buckets: 4,
            done: true,
            created_at: Some(1699000000000),
            created_by: Some("user-a".to_string()),
            updated_at: Some(1700000000000),
            updated_by: Some("user-b".to_string()),
            options: Some(HashMap::from([("k".to_string(), "v".to_string())])),
        };
        let json = serde_json::to_string(&original).unwrap();
        let decoded: Partition = serde_json::from_str(&json).unwrap();
        assert_eq!(original, decoded);
    }

    #[test]
    fn test_partition_decode_with_unknown_fields() {
        let json = r#"{
            "spec": {"dt": "2024-01-01"},
            "recordCount": 1,
            "fileSizeInBytes": 1,
            "fileCount": 1,
            "lastFileCreationTime": 0,
            "newField": "ignored"
        }"#;
        let decoded: Partition = serde_json::from_str(json).unwrap();
        assert_eq!(decoded.spec.get("dt"), Some(&"2024-01-01".to_string()));
    }

    #[test]
    fn test_absent_statistics_decode_as_unknown_and_zero_stays_exact() {
        let absent: Partition =
            serde_json::from_str(r#"{"spec": {"pt": "1"}, "done": true}"#).unwrap();
        for value in [
            absent.record_count,
            absent.file_size_in_bytes,
            absent.file_count,
            absent.last_file_creation_time,
        ] {
            assert_eq!(value, Partition::UNKNOWN);
        }

        let zero: Partition = serde_json::from_str(
            r#"{"spec": {"pt": "1"}, "recordCount": 0, "fileSizeInBytes": 0,
                "fileCount": 0, "lastFileCreationTime": 0}"#,
        )
        .unwrap();
        assert_eq!(
            (zero.record_count, zero.file_size_in_bytes, zero.file_count),
            (0, 0, 0)
        );
    }

    #[test]
    fn test_unknown_is_negative_and_zero_is_a_measurement() {
        assert_eq!(Partition::UNKNOWN, -1);
        assert_eq!(Partition::UNKNOWN_TOTAL_BUCKETS, -1);

        assert!(!Partition::is_known(Partition::UNKNOWN));
        assert!(!Partition::is_known(-42));

        // A partition nobody reported on is not an empty partition.
        assert!(Partition::is_known(0));
        assert!(Partition::is_known(1));
    }
}
