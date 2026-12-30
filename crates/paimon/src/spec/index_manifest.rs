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

use crate::io::FileIO;
use crate::spec::avro::DvReadMode;
use crate::spec::manifest_common::FileKind;
use crate::spec::IndexFileMeta;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};

use crate::{Error, Result};

/// Avro schema for IndexManifestEntry OCF serialization.
///
/// Must match the serde layout of `IndexManifestEntry`.
///
/// Note: `_FILE_SIZE` and `_ROW_COUNT` are Avro `long`s and Rust `i64`s,
/// matching Java Paimon's schema.
pub const INDEX_MANIFEST_ENTRY_SCHEMA: &str = r#"{
    "type": "record",
    "name": "org.apache.paimon.avro.generated.record",
    "fields": [
        {"name": "_VERSION", "type": "int"},
        {"name": "_KIND", "type": "int"},
        {"name": "_PARTITION", "type": "bytes"},
        {"name": "_BUCKET", "type": "int"},
        {"name": "_INDEX_TYPE", "type": "string"},
        {"name": "_FILE_NAME", "type": "string"},
        {"name": "_FILE_SIZE", "type": "long"},
        {"name": "_ROW_COUNT", "type": "long"},
        {
            "default": null,
            "name": "_DELETIONS_VECTORS_RANGES",
            "type": ["null", {
                "type": "array",
                "items": ["null", {
                    "type": "record",
                    "name": "org.apache.paimon.avro.generated.record__DELETIONS_VECTORS_RANGES",
                    "fields": [
                        {"name": "f0", "type": "string"},
                        {"name": "f1", "type": "int"},
                        {"name": "f2", "type": "int"},
                        {"name": "_CARDINALITY", "type": ["null", "long"], "default": null}
                    ]
                }]
            }]
        },
        {"name": "_EXTERNAL_PATH", "type": ["null", "string"], "default": null},
        {
            "default": null,
            "name": "_GLOBAL_INDEX",
            "type": ["null", {
                "type": "record",
                "name": "org.apache.paimon.avro.generated.record__GLOBAL_INDEX",
                "fields": [
                    {"name": "_ROW_RANGE_START", "type": "long"},
                    {"name": "_ROW_RANGE_END", "type": "long"},
                    {"name": "_INDEX_FIELD_ID", "type": "int"},
                    {"name": "_EXTRA_FIELD_IDS", "type": ["null", {"type": "array", "items": "int"}], "default": null},
                    {"name": "_INDEX_META", "type": ["null", "bytes"], "default": null},
                    {"name": "_SOURCE_META", "type": ["null", "bytes"], "default": null}
                ]
            }]
        }
    ]
}"#;

/// Manifest entry for index file.
///
/// Impl Reference: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-core/src/main/java/org/apache/paimon/manifest/IndexManifestEntry.java>
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexManifestEntry {
    // Keep serde field order aligned with Java's IndexManifestEntrySerializer.
    #[serde(rename = "_VERSION")]
    pub version: i32,

    #[serde(rename = "_KIND")]
    pub kind: FileKind,

    #[serde(rename = "_PARTITION", with = "serde_bytes")]
    pub partition: Vec<u8>,

    #[serde(rename = "_BUCKET")]
    pub bucket: i32,

    #[serde(flatten)]
    pub index_file: IndexFileMeta,
}

impl Display for IndexManifestEntry {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "IndexManifestEntry{{kind={:?}, partition={:?}, bucket={}, index_file={}}}",
            self.kind, self.partition, self.bucket, self.index_file,
        )
    }
}

/// Index manifest file reader (entries describing index files per partition/bucket).
///
/// Reference: [org.apache.paimon.index.IndexFileHandler](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/index/IndexFileHandler.java)
pub struct IndexManifest;

// Preserve the error kind and source while identifying the failed manifest.
// Byte-only decoders have no path and are also used on in-memory payloads.
pub(crate) fn with_manifest_path(path: &str, mut error: Error) -> Error {
    match &mut error {
        Error::UnexpectedError { message, .. }
        | Error::DataUnexpected { message, .. }
        | Error::DataInvalid { message, .. } => {
            *message = format!("Index manifest {path}: {message}");
        }
        _ => {}
    }
    error
}

impl IndexManifest {
    /// Read index manifest entries from a file.
    pub async fn read(file_io: &FileIO, path: &str) -> Result<Vec<IndexManifestEntry>> {
        Self::read_with_size(file_io, path)
            .await
            .map(|(entries, _)| entries)
    }

    /// Read index manifest entries and return their byte size.
    pub async fn read_with_size(
        file_io: &FileIO,
        path: &str,
    ) -> Result<(Vec<IndexManifestEntry>, i64)> {
        let input_file = file_io.new_input(path)?;
        let content = input_file.read().await?;
        let size = content.len() as i64;
        let entries =
            Self::read_from_bytes(&content).map_err(|err| with_manifest_path(path, err))?;
        Ok((entries, size))
    }

    /// Read index manifest entries from Avro-encoded bytes.
    pub fn read_from_bytes(bytes: &[u8]) -> Result<Vec<IndexManifestEntry>> {
        crate::spec::avro::from_avro_bytes_fast(bytes)
    }

    /// Read index manifest entries from a file without a row filter, decoding
    /// deletion-vector range maps in place in a single pass when `need_dv_ranges`
    /// is true or skipping them when false.
    pub(crate) async fn read_projected(
        file_io: &FileIO,
        path: &str,
        only_add: bool,
        need_dv_ranges: bool,
    ) -> Result<Vec<IndexManifestEntry>> {
        let input_file = file_io.new_input(path)?;
        let content = input_file.read().await?;
        Self::read_from_bytes_projected(&content, only_add, need_dv_ranges)
            .map_err(|err| with_manifest_path(path, err))
    }

    /// Read index manifest entries from Avro-encoded bytes without a row filter.
    pub(crate) fn read_from_bytes_projected(
        bytes: &[u8],
        only_add: bool,
        need_dv_ranges: bool,
    ) -> Result<Vec<IndexManifestEntry>> {
        let dv_mode = if need_dv_ranges {
            DvReadMode::Read
        } else {
            DvReadMode::Skip
        };
        crate::spec::avro::from_index_manifest_bytes_filtered::<
            fn(&crate::spec::avro::IndexManifestEntryCandidate<'_>) -> Result<bool>,
        >(bytes, only_add, dv_mode, None)
    }

    /// Read index manifest entries from a file with early filtering and optional
    /// skipping of deletion-vector range maps.
    pub(crate) async fn read_filtered<F>(
        file_io: &FileIO,
        path: &str,
        only_add: bool,
        dv_mode: DvReadMode,
        keep: F,
    ) -> Result<Vec<IndexManifestEntry>>
    where
        F: FnMut(&crate::spec::avro::IndexManifestEntryCandidate<'_>) -> Result<bool>,
    {
        let input_file = file_io.new_input(path)?;
        let content = input_file.read().await?;
        Self::read_from_bytes_filtered(&content, only_add, dv_mode, keep)
            .map_err(|err| with_manifest_path(path, err))
    }

    /// Read index manifest entries from Avro-encoded bytes with early filtering
    /// and optional skipping of deletion-vector range maps.
    pub(crate) fn read_from_bytes_filtered<F>(
        bytes: &[u8],
        only_add: bool,
        dv_mode: DvReadMode,
        mut keep: F,
    ) -> Result<Vec<IndexManifestEntry>>
    where
        F: FnMut(&crate::spec::avro::IndexManifestEntryCandidate<'_>) -> Result<bool>,
    {
        crate::spec::avro::from_index_manifest_bytes_filtered(
            bytes,
            only_add,
            dv_mode,
            Some(&mut keep),
        )
    }

    /// Write index manifest entries to a file.
    pub async fn write(file_io: &FileIO, path: &str, entries: &[IndexManifestEntry]) -> Result<()> {
        Self::write_with_compression(
            file_io,
            path,
            entries,
            crate::spec::DEFAULT_AVRO_COMPRESSION,
        )
        .await
    }

    /// Write index manifest entries with the configured Avro compression.
    pub async fn write_with_compression(
        file_io: &FileIO,
        path: &str,
        entries: &[IndexManifestEntry],
        compression: &str,
    ) -> Result<()> {
        let bytes = crate::spec::to_avro_bytes_with_compression(
            INDEX_MANIFEST_ENTRY_SCHEMA,
            entries,
            compression,
        )?;
        let output = file_io.new_output(path)?;
        output.write(bytes::Bytes::from(bytes)).await
    }
}

#[cfg(test)]
mod tests {
    use apache_avro::{from_avro_datum, from_value, to_avro_datum, to_value, types::Value, Schema};
    use indexmap::IndexMap;

    use super::*;
    use crate::spec::{DeletionVectorMeta, GlobalIndexMeta};
    use DvReadMode::{FilterByLocation, Read, Skip};

    #[tokio::test]
    async fn corrupt_index_manifest_reports_its_path() {
        let io = crate::io::FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:/warehouse/manifest/index-manifest-123";
        io.new_output(path)
            .unwrap()
            .write(b"broken".as_slice().into())
            .await
            .unwrap();

        let errors = [
            IndexManifest::read(&io, path).await.unwrap_err(),
            IndexManifest::read_projected(&io, path, true, false)
                .await
                .unwrap_err(),
            IndexManifest::read_filtered(&io, path, true, Skip, |_| Ok(true))
                .await
                .unwrap_err(),
        ];
        for err in errors {
            let message = err.to_string();
            assert!(message.contains(path), "{message}");
            assert!(message.contains("magic"), "{message}");
        }
    }

    #[test]
    fn test_deletion_vectors_follow_writer_item_schema() {
        for nullable_items in [false, true] {
            for has_cardinality in [false, true] {
                let mut schema: serde_json::Value =
                    serde_json::from_str(INDEX_MANIFEST_ENTRY_SCHEMA).unwrap();
                let items = &mut schema["fields"][8]["type"][1]["items"];
                let mut record = items[1].clone();
                if !has_cardinality {
                    record["fields"].as_array_mut().unwrap().pop();
                }
                *items = if nullable_items {
                    serde_json::json!(["null", record])
                } else {
                    record
                };
                let entry = IndexManifestEntry {
                    version: 1,
                    kind: FileKind::Add,
                    partition: vec![0; 12],
                    bucket: 0,
                    index_file: IndexFileMeta {
                        index_type: "DELETION_VECTORS".into(),
                        file_name: "index-0".into(),
                        file_size: 100,
                        row_count: 2,
                        deletion_vectors_ranges: Some(IndexMap::from([
                            (
                                "data-00000000-0000-0000-0000-000000000000-0.parquet".into(),
                                DeletionVectorMeta {
                                    offset: 1,
                                    length: 26,
                                    cardinality: has_cardinality.then_some(3),
                                },
                            ),
                            (
                                "data-1.parquet".into(),
                                DeletionVectorMeta {
                                    offset: 31,
                                    length: 22,
                                    cardinality: has_cardinality.then_some(4),
                                },
                            ),
                        ])),
                        external_path: Some("s3://bucket/index-0".into()),
                        global_index_meta: None,
                    },
                };
                // The second entry also catches cursor shifts and verifies that
                // unknown cardinalities retain their file-name mapping.
                let mut partially_unknown = entry.clone();
                partially_unknown
                    .index_file
                    .deletion_vectors_ranges
                    .as_mut()
                    .unwrap()
                    .insert(
                        "data-unknown.parquet".into(),
                        DeletionVectorMeta {
                            offset: 53,
                            length: 18,
                            cardinality: None,
                        },
                    );
                let entries = vec![entry, partially_unknown];
                let bytes = crate::spec::to_avro_bytes(&schema.to_string(), &entries).unwrap();
                assert_eq!(
                    IndexManifest::read_from_bytes(&bytes).unwrap(),
                    entries,
                    "nullable_items={nullable_items}, has_cardinality={has_cardinality}"
                );
                let mut seen = 0;
                crate::spec::avro::visit_slim_index_manifest_entries(
                    &bytes,
                    &crate::spec::avro::SharedSchemaCache::new(),
                    &mut |entry| {
                        let expected = &entries[seen];
                        assert_eq!(entry.bucket, expected.bucket);
                        assert_eq!(
                            entry.deletion_vector_cardinalities,
                            expected
                                .index_file
                                .deletion_vectors_ranges
                                .as_ref()
                                .unwrap()
                                .iter()
                                .map(|(name, meta)| (name.as_str(), meta.cardinality))
                                .collect()
                        );
                        seen += 1;
                        Ok(())
                    },
                )
                .unwrap();
                assert_eq!(seen, entries.len());
            }
        }
    }

    #[test]
    fn test_deletion_vector_records_allow_reordered_and_unknown_fields() {
        let mut schema: serde_json::Value =
            serde_json::from_str(INDEX_MANIFEST_ENTRY_SCHEMA).unwrap();
        let fields = schema["fields"][8]["type"][1]["items"][1]["fields"]
            .as_array_mut()
            .unwrap();
        fields.reverse();
        fields.insert(
            1,
            serde_json::json!({"name": "future", "type": {"type": "array", "items": "string"}}),
        );
        // The following field guards cursor alignment after the array.
        let entry = IndexManifestEntry {
            version: 1,
            kind: FileKind::Add,
            partition: vec![0; 12],
            bucket: 7,
            index_file: IndexFileMeta {
                index_type: "DELETION_VECTORS".into(),
                file_name: "index".into(),
                file_size: 256,
                row_count: 1,
                deletion_vectors_ranges: Some(IndexMap::from([(
                    "data.parquet".into(),
                    DeletionVectorMeta {
                        offset: 17,
                        length: 31,
                        cardinality: Some(-1),
                    },
                )])),
                external_path: Some("memory:/external/index".into()),
                global_index_meta: None,
            },
        };
        let schema = Schema::parse_str(&schema.to_string()).unwrap();
        let original =
            crate::spec::to_avro_bytes(INDEX_MANIFEST_ENTRY_SCHEMA, std::slice::from_ref(&entry))
                .unwrap();
        let mut value = apache_avro::Reader::new(original.as_slice())
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let Value::Record(fields) = &mut value else {
            panic!("record");
        };
        let (_, dv) = fields
            .iter_mut()
            .find(|(name, _)| name == "_DELETIONS_VECTORS_RANGES")
            .unwrap();
        let Value::Union(_, dv) = dv else {
            panic!("nullable ranges");
        };
        let Value::Array(items) = dv.as_mut() else {
            panic!("array");
        };
        let Value::Union(_, item) = &mut items[0] else {
            panic!("nullable item");
        };
        let Value::Record(fields) = item.as_mut() else {
            panic!("DV record");
        };
        fields.push((
            "future".into(),
            Value::Array(vec![Value::String("ignored".into())]),
        ));
        // Last duplicate wins: full decoding preserves the negative cardinality,
        // while slim decoding must report it as unknown, not retain the earlier 2.
        let last = Value::Union(1, Box::new(Value::Record(fields.clone())));
        fields
            .iter_mut()
            .find(|(name, _)| name == "_CARDINALITY")
            .unwrap()
            .1 = Value::Union(1, Box::new(Value::Long(2)));
        items.push(last);
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        writer.append(value.resolve(&schema).unwrap()).unwrap();
        let bytes = writer.into_inner().unwrap();
        assert_eq!(IndexManifest::read_from_bytes(&bytes).unwrap(), vec![entry]);

        let mut seen = 0;
        crate::spec::avro::visit_slim_index_manifest_entries(
            &bytes,
            &crate::spec::avro::SharedSchemaCache::new(),
            &mut |entry| {
                assert_eq!(entry.bucket, 7);
                assert_eq!(
                    entry.deletion_vector_cardinalities,
                    std::collections::HashMap::from([("data.parquet", None)])
                );
                seen += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(seen, 1);
    }

    #[test]
    fn test_global_index_records_allow_reordered_and_unknown_fields() {
        // Sibling of the deletion-vector test above, for the other nested record in
        // the same entry. `_GLOBAL_INDEX` has already grown once (`_SOURCE_META`), and
        // Java documents the record as appendable, so the decoder must not depend on
        // field order.
        let mut schema: serde_json::Value =
            serde_json::from_str(INDEX_MANIFEST_ENTRY_SCHEMA).unwrap();
        assert_eq!(schema["fields"][10]["name"], "_GLOBAL_INDEX");
        let fields = schema["fields"][10]["type"][1]["fields"]
            .as_array_mut()
            .unwrap();
        assert_eq!(
            fields.len(),
            6,
            "a seventh field means someone must confirm the walk handles it"
        );
        fields.reverse();
        fields.insert(
            1,
            serde_json::json!({"name": "future", "type": ["null", "bytes"], "default": null}),
        );

        let entry = global_index_entry(Some(vec![4, 5, 6]));
        let schema = Schema::parse_str(&schema.to_string()).unwrap();
        let original =
            crate::spec::to_avro_bytes(INDEX_MANIFEST_ENTRY_SCHEMA, std::slice::from_ref(&entry))
                .unwrap();
        let mut value = apache_avro::Reader::new(original.as_slice())
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let Value::Record(fields) = &mut value else {
            panic!("record");
        };
        let (_, global_index) = fields
            .iter_mut()
            .find(|(name, _)| name == "_GLOBAL_INDEX")
            .unwrap();
        let Value::Union(_, global_index) = global_index else {
            panic!("nullable global index");
        };
        let Value::Record(fields) = global_index.as_mut() else {
            panic!("global index record");
        };
        fields.push((
            "future".into(),
            Value::Union(1, Box::new(Value::Bytes(vec![9, 9]))),
        ));
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        writer.append(value.resolve(&schema).unwrap()).unwrap();
        let bytes = writer.into_inner().unwrap();
        assert_eq!(IndexManifest::read_from_bytes(&bytes).unwrap(), vec![entry]);
    }

    #[test]
    fn test_read_index_manifest_file() {
        let workdir =
            std::env::current_dir().unwrap_or_else(|err| panic!("current_dir must exist: {err}"));
        let path = workdir
            .join("tests/fixtures/manifest/index-manifest-7e816ed9-9f3b-4786-9985-8937d4e07b6e-0");
        let source = std::fs::read(path.to_str().unwrap()).unwrap();
        let res = IndexManifest::read_from_bytes(&source).unwrap();
        assert_eq!(
            res,
            vec![IndexManifestEntry {
                version: 1,
                kind: FileKind::Add,
                partition: vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                bucket: 0,
                index_file: IndexFileMeta {
                    index_type: "DELETION_VECTORS".into(),
                    file_name: "index-4326356b-aad7-4fd8-9d88-2bb6993c8ce9-0".into(),
                    file_size: 35,
                    row_count: 1,
                    deletion_vectors_ranges: Some(IndexMap::from([(
                        "data-a989fc44-a361-42c2-801f-e50baba95a92-0.parquet".into(),
                        DeletionVectorMeta {
                            offset: 1,
                            length: 26,
                            cardinality: Some(3),
                        }
                    )])),
                    external_path: None,
                    global_index_meta: None,
                }
            }]
        );
    }

    #[test]
    fn test_single_object_serde() {
        let sample = IndexManifestEntry {
            version: 1,
            kind: FileKind::Delete,
            partition: vec![0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6],
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: "DELETION_VECTORS".into(),
                file_name: "test1".into(),
                file_size: 33,
                row_count: 1,
                deletion_vectors_ranges: Some(IndexMap::from([(
                    "test1".into(),
                    DeletionVectorMeta {
                        offset: 1,
                        length: 24,
                        cardinality: Some(7),
                    },
                )])),
                external_path: None,
                global_index_meta: None,
            },
        };

        let schema = Schema::parse_str(r#"["null", {
            "type": "record", 
            "name": "org.apache.paimon.avro.generated.record", 
            "fields": [
                {"name": "_VERSION", "type": "int"}, 
                {"name": "_KIND", "type": "int"}, 
                {"name": "_PARTITION", "type": "bytes"}, 
                {"name": "_BUCKET", "type": "int"}, 
                {"name": "_INDEX_TYPE", "type": "string"}, 
                {"name": "_FILE_NAME", "type": "string"}, 
                {"name": "_FILE_SIZE", "type": "long"}, 
                {"name": "_ROW_COUNT", "type": "long"}, 
                {
                    "default": null, 
                    "name": "_DELETIONS_VECTORS_RANGES", 
                    "type": ["null", {
                        "type": "array", 
                        "items": ["null", {
                            "type": "record", 
                            "name": "org.apache.paimon.avro.generated.record__DELETIONS_VECTORS_RANGES", 
                            "fields": [
                                {"name": "f0", "type": "string"}, 
                                {"name": "f1", "type": "int"}, 
                                {"name": "f2", "type": "int"},
                                {"name": "_CARDINALITY", "type": ["null", "long"], "default": null}
                            ]
                        }]
                    }]
                }
            ]
            }]"#
        )
        .unwrap();

        let value = to_value(&sample).unwrap().resolve(&schema).unwrap();
        let encoded = to_avro_datum(&schema, value).unwrap();
        let decoded_value = from_avro_datum(&schema, &mut encoded.as_slice(), None).unwrap();
        let decoded: IndexManifestEntry = match decoded_value {
            Value::Union(_, inner) => from_value(inner.as_ref()).unwrap(),
            other => from_value(&other).unwrap(),
        };
        assert_eq!(sample, decoded);
    }

    fn global_index_entry(source_meta: Option<Vec<u8>>) -> IndexManifestEntry {
        IndexManifestEntry {
            version: 1,
            kind: FileKind::Add,
            partition: vec![0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6],
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: "GLOBAL_INDEX".into(),
                file_name: "gi-1".into(),
                file_size: 42,
                row_count: 7,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: Some(GlobalIndexMeta {
                    row_range_start: 10,
                    row_range_end: 20,
                    index_field_id: 3,
                    extra_field_ids: Some(vec![4, 5]),
                    index_meta: Some(vec![9, 8, 7]),
                    source_meta,
                }),
            },
        }
    }

    #[test]
    fn test_index_manifest_serializes_version_first() {
        let entry = global_index_entry(None);
        let json = serde_json::to_string(&entry).unwrap();
        assert!(json.starts_with(r#"{"_VERSION":1,"_KIND":0,"#), "{json}");
    }

    #[test]
    fn source_meta_round_trips_through_index_manifest() {
        // New-format writer schema carries _SOURCE_META; a Some(..) value must round-trip.
        let entry = global_index_entry(Some(vec![1, 2, 3]));
        let bytes = crate::spec::to_avro_bytes_with_compression(
            INDEX_MANIFEST_ENTRY_SCHEMA,
            std::slice::from_ref(&entry),
            crate::spec::DEFAULT_AVRO_COMPRESSION,
        )
        .unwrap();
        let decoded = IndexManifest::read_from_bytes(&bytes).unwrap();
        assert_eq!(decoded[0], entry);
        assert_eq!(
            decoded[0]
                .index_file
                .global_index_meta
                .as_ref()
                .unwrap()
                .source_meta,
            Some(vec![1, 2, 3])
        );

        // A None source_meta must also round-trip as None.
        let entry_none = global_index_entry(None);
        let bytes_none = crate::spec::to_avro_bytes_with_compression(
            INDEX_MANIFEST_ENTRY_SCHEMA,
            std::slice::from_ref(&entry_none),
            crate::spec::DEFAULT_AVRO_COMPRESSION,
        )
        .unwrap();
        let decoded_none = IndexManifest::read_from_bytes(&bytes_none).unwrap();
        assert_eq!(decoded_none[0], entry_none);
        assert_eq!(
            decoded_none[0]
                .index_file
                .global_index_meta
                .as_ref()
                .unwrap()
                .source_meta,
            None
        );
    }

    #[test]
    fn file_size_above_i32_max_round_trips_through_index_manifest() {
        let file_size = i64::from(i32::MAX) + 1;
        let entry: IndexManifestEntry = serde_json::from_value(serde_json::json!({
            "_VERSION": 1,
            "_KIND": 0,
            "_PARTITION": [0, 0, 0, 0],
            "_BUCKET": 0,
            "_INDEX_TYPE": "TEST",
            "_FILE_NAME": "index",
            "_FILE_SIZE": file_size,
            "_ROW_COUNT": 1
        }))
        .unwrap();

        let bytes = crate::spec::to_avro_bytes_with_compression(
            INDEX_MANIFEST_ENTRY_SCHEMA,
            std::slice::from_ref(&entry),
            crate::spec::DEFAULT_AVRO_COMPRESSION,
        )
        .unwrap();

        let decoded = IndexManifest::read_from_bytes(&bytes).unwrap();
        assert_eq!(decoded, vec![entry]);
    }

    #[test]
    fn row_count_above_i32_max_round_trips_through_index_manifest() {
        // _ROW_COUNT is an Avro `long`; a source-backed index over a large data
        // file can exceed i32::MAX. The decoder must not truncate it.
        let row_count = i64::from(i32::MAX) + 100;
        let entry: IndexManifestEntry = serde_json::from_value(serde_json::json!({
            "_VERSION": 1,
            "_KIND": 0,
            "_PARTITION": [0, 0, 0, 0],
            "_BUCKET": 0,
            "_INDEX_TYPE": "TEST",
            "_FILE_NAME": "index",
            "_FILE_SIZE": 42,
            "_ROW_COUNT": row_count
        }))
        .unwrap();

        let bytes = crate::spec::to_avro_bytes_with_compression(
            INDEX_MANIFEST_ENTRY_SCHEMA,
            std::slice::from_ref(&entry),
            crate::spec::DEFAULT_AVRO_COMPRESSION,
        )
        .unwrap();

        let decoded = IndexManifest::read_from_bytes(&bytes).unwrap();
        assert_eq!(decoded[0].index_file.row_count, row_count);
        assert_eq!(decoded, vec![entry]);
    }

    #[test]
    fn decodes_index_external_path_at_its_schema_position() {
        // `_EXTERNAL_PATH` (nullable string) is field 5 of Java `IndexFileMeta.SCHEMA`,
        // between `_DELETIONS_VECTORS_RANGES` and `_GLOBAL_INDEX`. A manifest written
        // for an externally-stored index file records the absolute path there; the
        // decoder must read it from that position rather than skip it.
        const SCHEMA_WITH_EXTERNAL_PATH: &str = r#"{
    "type": "record",
    "name": "org.apache.paimon.avro.generated.record",
    "fields": [
        {"name": "_VERSION", "type": "int"},
        {"name": "_KIND", "type": "int"},
        {"name": "_PARTITION", "type": "bytes"},
        {"name": "_BUCKET", "type": "int"},
        {"name": "_INDEX_TYPE", "type": "string"},
        {"name": "_FILE_NAME", "type": "string"},
        {"name": "_FILE_SIZE", "type": "long"},
        {"name": "_ROW_COUNT", "type": "long"},
        {
            "default": null,
            "name": "_DELETIONS_VECTORS_RANGES",
            "type": ["null", {
                "type": "array",
                "items": ["null", {
                    "type": "record",
                    "name": "org.apache.paimon.avro.generated.record__DELETIONS_VECTORS_RANGES",
                    "fields": [
                        {"name": "f0", "type": "string"},
                        {"name": "f1", "type": "int"},
                        {"name": "f2", "type": "int"},
                        {"name": "_CARDINALITY", "type": ["null", "long"], "default": null}
                    ]
                }]
            }]
        },
        {"name": "_EXTERNAL_PATH", "type": ["null", "string"], "default": null},
        {
            "default": null,
            "name": "_GLOBAL_INDEX",
            "type": ["null", {
                "type": "record",
                "name": "org.apache.paimon.avro.generated.record__GLOBAL_INDEX",
                "fields": [
                    {"name": "_ROW_RANGE_START", "type": "long"},
                    {"name": "_ROW_RANGE_END", "type": "long"},
                    {"name": "_INDEX_FIELD_ID", "type": "int"},
                    {"name": "_EXTRA_FIELD_IDS", "type": ["null", {"type": "array", "items": "int"}], "default": null},
                    {"name": "_INDEX_META", "type": ["null", "bytes"], "default": null},
                    {"name": "_SOURCE_META", "type": ["null", "bytes"], "default": null}
                ]
            }]
        }
    ]
}"#;

        let external = "s3://bucket/warehouse/db/tbl/index/idx-external-0";
        let entry: IndexManifestEntry = serde_json::from_value(serde_json::json!({
            "_VERSION": 1,
            "_KIND": 0,
            "_PARTITION": [0, 0, 0, 0],
            "_BUCKET": 0,
            "_INDEX_TYPE": "TEST",
            "_FILE_NAME": "idx-external-0",
            "_FILE_SIZE": 42,
            "_ROW_COUNT": 7,
            "_EXTERNAL_PATH": external
        }))
        .unwrap();

        let bytes = crate::spec::to_avro_bytes_with_compression(
            SCHEMA_WITH_EXTERNAL_PATH,
            std::slice::from_ref(&entry),
            crate::spec::DEFAULT_AVRO_COMPRESSION,
        )
        .unwrap();

        let decoded = IndexManifest::read_from_bytes(&bytes).unwrap();
        assert_eq!(
            decoded[0].index_file.external_path.as_deref(),
            Some(external)
        );
    }

    #[test]
    fn decodes_null_index_external_path_as_none() {
        // A manifest whose `_EXTERNAL_PATH` is present but null decodes to `None`.
        // The field being absent from the writer schema entirely is covered by
        // `legacy_schema_without_external_path_field_decodes_as_none`.
        let entry: IndexManifestEntry = serde_json::from_value(serde_json::json!({
            "_VERSION": 1,
            "_KIND": 0,
            "_PARTITION": [0, 0, 0, 0],
            "_BUCKET": 0,
            "_INDEX_TYPE": "TEST",
            "_FILE_NAME": "idx-local-0",
            "_FILE_SIZE": 42,
            "_ROW_COUNT": 7
        }))
        .unwrap();

        let bytes = crate::spec::to_avro_bytes_with_compression(
            INDEX_MANIFEST_ENTRY_SCHEMA,
            std::slice::from_ref(&entry),
            crate::spec::DEFAULT_AVRO_COMPRESSION,
        )
        .unwrap();

        let decoded = IndexManifest::read_from_bytes(&bytes).unwrap();
        assert_eq!(decoded[0].index_file.external_path, None);
    }

    #[test]
    fn legacy_schema_without_external_path_field_decodes_as_none() {
        // A writer schema from before either field existed: no `_SOURCE_META` inside
        // `_GLOBAL_INDEX` (pre-#8549), and no `_EXTERNAL_PATH` at all. The decoder
        // walks the writer's own field list, so both must simply be absent from the
        // decoded entry without misaligning the stream.
        const LEGACY_SCHEMA: &str = r#"{
    "type": "record",
    "name": "org.apache.paimon.avro.generated.record",
    "fields": [
        {"name": "_VERSION", "type": "int"},
        {"name": "_KIND", "type": "int"},
        {"name": "_PARTITION", "type": "bytes"},
        {"name": "_BUCKET", "type": "int"},
        {"name": "_INDEX_TYPE", "type": "string"},
        {"name": "_FILE_NAME", "type": "string"},
        {"name": "_FILE_SIZE", "type": "long"},
        {"name": "_ROW_COUNT", "type": "long"},
        {
            "default": null,
            "name": "_DELETIONS_VECTORS_RANGES",
            "type": ["null", {
                "type": "array",
                "items": ["null", {
                    "type": "record",
                    "name": "org.apache.paimon.avro.generated.record__DELETIONS_VECTORS_RANGES",
                    "fields": [
                        {"name": "f0", "type": "string"},
                        {"name": "f1", "type": "int"},
                        {"name": "f2", "type": "int"},
                        {"name": "_CARDINALITY", "type": ["null", "long"], "default": null}
                    ]
                }]
            }]
        },
        {
            "default": null,
            "name": "_GLOBAL_INDEX",
            "type": ["null", {
                "type": "record",
                "name": "org.apache.paimon.avro.generated.record__GLOBAL_INDEX",
                "fields": [
                    {"name": "_ROW_RANGE_START", "type": "long"},
                    {"name": "_ROW_RANGE_END", "type": "long"},
                    {"name": "_INDEX_FIELD_ID", "type": "int"},
                    {"name": "_EXTRA_FIELD_IDS", "type": ["null", {"type": "array", "items": "int"}], "default": null},
                    {"name": "_INDEX_META", "type": ["null", "bytes"], "default": null}
                ]
            }]
        }
    ]
}"#;

        // Written by a pre-#8549 writer (5-field record, source_meta absent).
        let entry = global_index_entry(None);
        let bytes = crate::spec::to_avro_bytes_with_compression(
            LEGACY_SCHEMA,
            std::slice::from_ref(&entry),
            crate::spec::DEFAULT_AVRO_COMPRESSION,
        )
        .unwrap();
        // Decoding with the current reader must not misalign the stream.
        let decoded = IndexManifest::read_from_bytes(&bytes).unwrap();
        assert_eq!(decoded[0], entry);
        assert_eq!(
            decoded[0]
                .index_file
                .global_index_meta
                .as_ref()
                .unwrap()
                .source_meta,
            None
        );
        assert_eq!(decoded[0].index_file.external_path, None);
    }

    #[test]
    fn test_read_from_bytes_filtered_all_dv_writer_schema_variants() {
        for nullable_items in [false, true] {
            for has_cardinality in [false, true] {
                let mut schema: serde_json::Value =
                    serde_json::from_str(INDEX_MANIFEST_ENTRY_SCHEMA).unwrap();
                let items = &mut schema["fields"][8]["type"][1]["items"];
                let mut record = items[1].clone();
                if !has_cardinality {
                    record["fields"].as_array_mut().unwrap().pop();
                }
                *items = if nullable_items {
                    serde_json::json!(["null", record])
                } else {
                    record
                };

                let deleted_dv = IndexManifestEntry {
                    version: 1,
                    kind: FileKind::Delete,
                    partition: vec![0; 12],
                    bucket: 0,
                    index_file: IndexFileMeta {
                        index_type: "DELETION_VECTORS".into(),
                        file_name: "index-del".into(),
                        file_size: 80,
                        row_count: 1,
                        deletion_vectors_ranges: Some(IndexMap::from([(
                            "data-del.parquet".into(),
                            DeletionVectorMeta {
                                offset: 1,
                                length: 12,
                                cardinality: has_cardinality.then_some(2),
                            },
                        )])),
                        external_path: None,
                        global_index_meta: None,
                    },
                };
                let add_dv_b0 = IndexManifestEntry {
                    version: 1,
                    kind: FileKind::Add,
                    partition: vec![0; 12],
                    bucket: 0,
                    index_file: IndexFileMeta {
                        index_type: "DELETION_VECTORS".into(),
                        file_name: "index-b0".into(),
                        file_size: 100,
                        row_count: 2,
                        deletion_vectors_ranges: Some(IndexMap::from([
                            (
                                "data-0.parquet".into(),
                                DeletionVectorMeta {
                                    offset: 1,
                                    length: 26,
                                    cardinality: has_cardinality.then_some(3),
                                },
                            ),
                            (
                                "data-1.parquet".into(),
                                DeletionVectorMeta {
                                    offset: 31,
                                    length: 22,
                                    cardinality: None,
                                },
                            ),
                        ])),
                        external_path: Some("s3://bucket/index-b0".into()),
                        global_index_meta: None,
                    },
                };
                let add_global = global_index_entry(Some(vec![1, 2, 3]));
                let add_dv_b1 = IndexManifestEntry {
                    version: 1,
                    kind: FileKind::Add,
                    partition: vec![0; 12],
                    bucket: 1,
                    index_file: IndexFileMeta {
                        index_type: "DELETION_VECTORS".into(),
                        file_name: "index-b1".into(),
                        file_size: 120,
                        row_count: 1,
                        deletion_vectors_ranges: Some(IndexMap::from([(
                            "data-b1.parquet".into(),
                            DeletionVectorMeta {
                                offset: 5,
                                length: 16,
                                cardinality: has_cardinality.then_some(5),
                            },
                        )])),
                        external_path: None,
                        global_index_meta: None,
                    },
                };
                let entries = vec![
                    deleted_dv.clone(),
                    add_dv_b0.clone(),
                    add_global.clone(),
                    add_dv_b1.clone(),
                ];
                let bytes = crate::spec::to_avro_bytes(&schema.to_string(), &entries).unwrap();

                // Skip Delete entries and omit DV ranges.
                let without_dv =
                    IndexManifest::read_from_bytes_filtered(&bytes, true, Skip, |_| Ok(true))
                        .unwrap();
                assert_eq!(without_dv.len(), 3);
                for (actual, expected) in
                    without_dv.iter().zip([&add_dv_b0, &add_global, &add_dv_b1])
                {
                    let mut expected_no_dv = expected.clone();
                    expected_no_dv.index_file.deletion_vectors_ranges = None;
                    assert_eq!(
                        actual, &expected_no_dv,
                        "nullable_items={nullable_items}, has_cardinality={has_cardinality}"
                    );
                }

                // Unfiltered single-pass projected decode preserves DV ranges when requested
                // and skips Delete entries.
                let projected_with_dv =
                    IndexManifest::read_from_bytes_projected(&bytes, true, true).unwrap();
                assert_eq!(
                    projected_with_dv,
                    vec![add_dv_b0.clone(), add_global.clone(), add_dv_b1.clone()],
                    "nullable_items={nullable_items}, has_cardinality={has_cardinality}"
                );
                let projected_without_dv =
                    IndexManifest::read_from_bytes_projected(&bytes, true, false).unwrap();
                assert_eq!(projected_without_dv, without_dv);

                // A general filter needs the global index field ID after the ranges.
                let only_global =
                    IndexManifest::read_from_bytes_filtered(&bytes, true, Read, |c| {
                        Ok(c.index_field_id.is_some())
                    })
                    .unwrap();
                assert_eq!(only_global, vec![add_global.clone()]);

                // A location filter runs exactly once per live entry, including
                // global indexes whose field ID is only known after the array.
                let mut seen = Vec::new();
                let selected =
                    IndexManifest::read_from_bytes_filtered(&bytes, true, FilterByLocation, |c| {
                        seen.push((c.bucket, c.index_field_id));
                        Ok(c.index_field_id == Some(3)
                            || (c.bucket == 1 && c.partition == add_dv_b1.partition.as_slice()))
                    })
                    .unwrap();
                assert_eq!(seen, [(0, None), (0, Some(3)), (1, None)]);
                assert_eq!(selected, vec![add_global, add_dv_b1]);

                // only_add=false exposes `kind` so callers can match or reject Delete entries.
                let only_delete =
                    IndexManifest::read_from_bytes_filtered(&bytes, false, Read, |c| {
                        Ok(c.kind == FileKind::Delete)
                    })
                    .unwrap();
                assert_eq!(only_delete, vec![deleted_dv]);

                // Errors returned by `keep` propagate immediately.
                let err = IndexManifest::read_from_bytes_filtered(&bytes, false, Read, |c| {
                    if c.kind == FileKind::Delete {
                        return Err(crate::Error::DataInvalid {
                            message: "unexpected delete".into(),
                            source: None,
                        });
                    }
                    Ok(true)
                })
                .unwrap_err();
                assert!(matches!(err, crate::Error::DataInvalid { .. }));
            }
        }
    }

    #[test]
    fn test_read_from_bytes_filtered_skips_dv_ranges_without_decoding_strings() {
        let marker = "BAD_DV_F0_MARKER";
        let dv_entry = IndexManifestEntry {
            version: 1,
            kind: FileKind::Add,
            partition: vec![0; 12],
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: "DELETION_VECTORS".into(),
                file_name: "index-dv".into(),
                file_size: 64,
                row_count: 1,
                deletion_vectors_ranges: Some(IndexMap::from([(
                    marker.into(),
                    DeletionVectorMeta {
                        offset: 1,
                        length: 10,
                        cardinality: Some(1),
                    },
                )])),
                external_path: None,
                global_index_meta: None,
            },
        };
        let global_entry = global_index_entry(None);
        let mut bytes = crate::spec::to_avro_bytes_with_compression(
            INDEX_MANIFEST_ENTRY_SCHEMA,
            &[dv_entry.clone(), global_entry.clone()],
            "null",
        )
        .unwrap();

        // Corrupt f0 string bytes in-place with invalid UTF-8 (same length so Avro framing stays valid).
        let pos = bytes
            .windows(marker.len())
            .position(|w| w == marker.as_bytes())
            .expect("marker must appear in uncompressed OCF block");
        bytes[pos..pos + marker.len()].fill(0xFF);

        // Full decode must fail on invalid UTF-8 inside f0.
        assert!(IndexManifest::read_from_bytes(&bytes).is_err());

        // Skipping ranges avoids decoding f0 strings (projected & filtered).
        let skipped_projected =
            IndexManifest::read_from_bytes_projected(&bytes, true, false).unwrap();
        assert_eq!(skipped_projected.len(), 2);
        assert_eq!(
            skipped_projected[0].index_file.deletion_vectors_ranges,
            None
        );
        assert_eq!(skipped_projected[1], global_entry);
        assert!(IndexManifest::read_from_bytes_projected(&bytes, true, true).is_err());

        let skipped =
            IndexManifest::read_from_bytes_filtered(&bytes, true, Skip, |_| Ok(true)).unwrap();
        assert_eq!(skipped.len(), 2);
        assert_eq!(skipped[0].index_file.deletion_vectors_ranges, None);
        assert_eq!(skipped[1], global_entry);

        // Requesting ranges still skips them on filtered-out entries.
        let global_only = IndexManifest::read_from_bytes_filtered(&bytes, true, Read, |c| {
            Ok(c.index_field_id.is_some())
        })
        .unwrap();
        assert_eq!(global_only, std::slice::from_ref(&global_entry));

        for mode in [Read, FilterByLocation] {
            assert!(
                IndexManifest::read_from_bytes_filtered(&bytes, true, mode, |c| {
                    Ok(c.index_type == "DELETION_VECTORS")
                })
                .is_err()
            );
            let skipped = IndexManifest::read_from_bytes_filtered(&bytes, true, mode, |c| {
                Ok(c.index_type != "DELETION_VECTORS")
            })
            .unwrap();
            assert_eq!(skipped, std::slice::from_ref(&global_entry));
        }
    }

    #[test]
    fn test_location_filter_defers_until_bucket_is_available() {
        let mut schema: serde_json::Value =
            serde_json::from_str(INDEX_MANIFEST_ENTRY_SCHEMA).unwrap();
        // The index type is known at the array, but the bucket is not.
        let fields = schema["fields"].as_array_mut().unwrap();
        let bucket = fields.remove(3);
        fields.push(bucket);
        let mut dv = global_index_entry(None);
        dv.index_file.index_type = "DELETION_VECTORS".into();
        dv.index_file.global_index_meta = None;
        dv.index_file.deletion_vectors_ranges = Some(IndexMap::new());
        dv.bucket = 7;
        let bytes =
            crate::spec::to_avro_bytes(&schema.to_string(), std::slice::from_ref(&dv)).unwrap();
        let kept = IndexManifest::read_from_bytes_filtered(&bytes, true, FilterByLocation, |c| {
            Ok(c.bucket == 7)
        })
        .unwrap();
        assert_eq!(kept, [dv]);
    }

    #[test]
    fn test_read_from_bytes_filtered_reordered_union_wrapped_and_multiblock() {
        let mut record_schema: serde_json::Value =
            serde_json::from_str(INDEX_MANIFEST_ENTRY_SCHEMA).unwrap();
        let fields = record_schema["fields"].as_array_mut().unwrap();
        // Reverse field order so `_GLOBAL_INDEX` precedes `_DELETIONS_VECTORS_RANGES`
        // and `_KIND` appears after `_DELETIONS_VECTORS_RANGES`, and add an unknown field.
        fields.reverse();
        fields.insert(
            2,
            serde_json::json!({"name": "_FUTURE_EXTRA", "type": ["null", "string"], "default": null}),
        );
        let union_schema = serde_json::json!(["null", record_schema]);
        let schema = Schema::parse_str(&union_schema.to_string()).unwrap();

        let dv_block1 = IndexManifestEntry {
            version: 1,
            kind: FileKind::Add,
            partition: vec![0; 12],
            bucket: 1,
            index_file: IndexFileMeta {
                index_type: "DELETION_VECTORS".into(),
                file_name: "dv-b1".into(),
                file_size: 40,
                row_count: 1,
                deletion_vectors_ranges: Some(IndexMap::from([(
                    "data-b1.parquet".into(),
                    DeletionVectorMeta {
                        offset: 2,
                        length: 14,
                        cardinality: Some(4),
                    },
                )])),
                external_path: None,
                global_index_meta: None,
            },
        };
        let del_block1 = IndexManifestEntry {
            kind: FileKind::Delete,
            index_file: IndexFileMeta {
                file_name: "dv-deleted".into(),
                ..dv_block1.index_file.clone()
            },
            ..dv_block1.clone()
        };
        let dv_block2 = IndexManifestEntry {
            bucket: 2,
            index_file: IndexFileMeta {
                file_name: "dv-b2".into(),
                deletion_vectors_ranges: Some(IndexMap::from([(
                    "data-b2.parquet".into(),
                    DeletionVectorMeta {
                        offset: 8,
                        length: 22,
                        cardinality: None,
                    },
                )])),
                ..dv_block1.index_file.clone()
            },
            ..dv_block1.clone()
        };
        let global_block2 = global_index_entry(Some(vec![7, 8]));

        let to_union_record = |entry: &IndexManifestEntry| {
            let mut val = to_value(entry).unwrap();
            match val {
                Value::Map(ref mut map) => {
                    map.insert(
                        "_FUTURE_EXTRA".into(),
                        Value::Union(1, Box::new(Value::String("ignored".into()))),
                    );
                }
                Value::Record(ref mut rec_fields) => {
                    rec_fields.push((
                        "_FUTURE_EXTRA".into(),
                        Value::Union(1, Box::new(Value::String("ignored".into()))),
                    ));
                }
                other => panic!("expected map or record, got {other:?}"),
            }
            Value::Union(1, Box::new(val)).resolve(&schema).unwrap()
        };

        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        writer.append(to_union_record(&dv_block1)).unwrap();
        writer.append(to_union_record(&del_block1)).unwrap();
        writer.flush().unwrap();
        writer.append(to_union_record(&dv_block2)).unwrap();
        writer.append(to_union_record(&global_block2)).unwrap();
        let bytes = writer.into_inner().unwrap();

        // Multi-block bookmark rewind and single-pass projected decode both skip Delete
        // even when `_KIND` trails DV ranges.
        let all_live_projected =
            IndexManifest::read_from_bytes_projected(&bytes, true, true).unwrap();
        assert_eq!(
            all_live_projected,
            vec![dv_block1.clone(), dv_block2.clone(), global_block2.clone()]
        );

        let all_live =
            IndexManifest::read_from_bytes_filtered(&bytes, true, Read, |_| Ok(true)).unwrap();
        assert_eq!(
            all_live,
            vec![dv_block1.clone(), dv_block2.clone(), global_block2.clone()]
        );

        let block2_dv =
            IndexManifest::read_from_bytes_filtered(&bytes, true, FilterByLocation, |c| {
                Ok(c.bucket == 2)
            })
            .unwrap();
        assert_eq!(block2_dv, vec![dv_block2]);

        let only_global = IndexManifest::read_from_bytes_filtered(&bytes, true, Read, |c| {
            Ok(c.index_field_id.is_some())
        })
        .unwrap();
        assert_eq!(only_global, vec![global_block2]);
    }
}
