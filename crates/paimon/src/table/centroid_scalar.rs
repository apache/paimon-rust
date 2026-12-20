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

//! Scalar predicates over the Bitmap and Full Text files of a centroid row-ID range.

use super::bitmap_global_index_reader::BitmapGlobalIndexReader;
use super::centroid_index::{self, Batch, Descriptor, Generation, ScalarKind};
use super::full_text_index_adapter::FullTextFilter;
use crate::btree::key_serde::normalize_key_literal;
use crate::io::index_cache::IndexReadContext;
use crate::spec::{
    validate_datum_matches_type, DataField, DataType, Datum, IndexManifestEntry, Predicate,
    PredicateOperator, TableSchema,
};
use crate::table::{index_file_path::IndexFileLocation, Table};
use crate::{Error, Result};
use futures::future::BoxFuture;
use roaring::RoaringTreemap;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::RangeInclusive;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) enum ScalarPredicate {
    Leaf(i32, DataType, PredicateOperator, Vec<Datum>),
    And(Vec<Self>),
    Or(Vec<Self>),
}

enum ScalarReader {
    Bitmap(BitmapGlobalIndexReader),
    FullText(FullTextFilter),
}

impl ScalarPredicate {
    /// The union of a Bitmap's null and non-null postings contains exactly
    /// the encoded positions of the vectors in this batch.
    pub(super) fn all_positions(field: &DataField) -> Self {
        Self::Or(
            [PredicateOperator::IsNull, PredicateOperator::IsNotNull]
                .into_iter()
                .map(|op| Self::Leaf(field.id(), field.data_type().clone(), op, vec![]))
                .collect(),
        )
    }

    fn bind(predicate: &Predicate, fields: &[DataField], group: &Generation<'_>) -> Option<Self> {
        match predicate {
            Predicate::Leaf {
                column,
                index,
                data_type,
                op,
                literals,
            } => {
                let field = fields.get(*index)?;
                if field.name() != column || !field.data_type().equals_ignore_nullable(data_type) {
                    return None;
                }
                let kind = group.scalar_fields.get(&field.id())?;
                if (*kind == ScalarKind::FullText) != op.is_text_match() {
                    return None;
                }
                let values = match op {
                    PredicateOperator::MatchAny | PredicateOperator::MatchAll => {
                        if !matches!(data_type, DataType::Char(_) | DataType::VarChar(_)) {
                            return None;
                        }
                        let (_, options) = crate::ftindex::term_match_literals(literals).ok()?;
                        // Excluding rows is safe only if every batch used the query analyzer.
                        for batch in group.batches.values() {
                            let file = &batch.scalars.get(&field.id())?.index_file;
                            let payload = Descriptor::parse(file).ok()??.payload?;
                            if crate::ftindex::build_options_json(payload)? != options {
                                return None;
                            }
                        }
                        literals.clone()
                    }
                    PredicateOperator::IsNull | PredicateOperator::IsNotNull
                        if literals.is_empty() =>
                    {
                        vec![]
                    }
                    PredicateOperator::NotEq | PredicateOperator::NotIn
                        if matches!(data_type, DataType::Float(_) | DataType::Double(_)) =>
                    {
                        return None;
                    }
                    PredicateOperator::Eq | PredicateOperator::NotEq if literals.len() == 1 => {
                        equality_literals(data_type, literals)?
                    }
                    PredicateOperator::In | PredicateOperator::NotIn => {
                        equality_literals(data_type, literals)?
                    }
                    _ => return None,
                };
                Some(Self::Leaf(
                    field.id(),
                    field.data_type().clone(),
                    *op,
                    values,
                ))
            }
            Predicate::And(children) | Predicate::Or(children) if !children.is_empty() => {
                let bound = children
                    .iter()
                    .map(|child| Self::bind(child, fields, group))
                    .collect::<Option<Vec<_>>>()?;
                Some(if matches!(predicate, Predicate::And(_)) {
                    Self::And(bound)
                } else {
                    Self::Or(bound)
                })
            }
            _ => None,
        }
    }

    fn matches_build_fields(&self, fields: &[DataField]) -> bool {
        match self {
            Self::Leaf(id, data_type, ..) => fields.iter().any(|field| {
                field.id() == *id && field.data_type().equals_ignore_nullable(data_type)
            }),
            Self::And(children) | Self::Or(children) => children
                .iter()
                .all(|child| child.matches_build_fields(fields)),
        }
    }

    async fn matches_build_schema(
        &self,
        table: &Table,
        schema_id: i64,
        catalog_schema: &mut Option<TableSchema>,
    ) -> Result<bool> {
        let error = match table.schema_manager().schema(schema_id).await {
            Ok(schema) => {
                return Ok(schema.id() == schema_id && self.matches_build_fields(schema.fields()));
            }
            Err(error) => error,
        };
        let Some(env) = table.rest_env() else {
            return Err(error);
        };
        if !matches!(&error, Error::IoUnexpected { source, .. } if source.kind() == opendal::ErrorKind::NotFound)
        {
            return Err(error);
        }
        // The REST catalog can serve the latest schema without a schema file.
        if env.identifier().parsed_object_name()?.branch_or_default() != table.branch() {
            return Ok(false);
        }
        let schema = match catalog_schema {
            Some(schema) => schema,
            None => {
                let response = env.current_table_identity_checked().await?;
                let (Some(id), Some(schema)) = (response.schema_id, response.schema) else {
                    return Err(centroid_index::invalid(
                        "REST table response is missing schema or schema ID",
                    ));
                };
                let schema = TableSchema::new(id, &schema);
                schema.validate_resolved_structure()?;
                table.schema_manager().cache_resolved_schema(schema.clone());
                catalog_schema.insert(schema)
            }
        };
        Ok(schema.id() == schema_id && self.matches_build_fields(schema.fields()))
    }

    pub(super) async fn for_generation(
        table: &Table,
        group: &Generation<'_>,
        predicate: &Predicate,
        catalog_schema: &mut Option<TableSchema>,
    ) -> Result<Option<Self>> {
        let Some(bound) = Self::bind(predicate, table.schema().fields(), group) else {
            return Ok(None);
        };
        let schemas: HashSet<_> = group
            .batches
            .values()
            .filter_map(|batch| batch.scalar_schema_id)
            .collect();
        if schemas.is_empty() {
            return Ok(None);
        }
        for schema_id in schemas {
            if schema_id != table.schema().id()
                && !bound
                    .matches_build_schema(table, schema_id, catalog_schema)
                    .await?
            {
                return Ok(None);
            }
        }
        Ok(Some(bound))
    }

    pub(super) async fn matching(
        &self,
        table: &Table,
        batch: &Batch<'_>,
        batch_size: u64,
    ) -> Result<RoaringTreemap> {
        let context = table.file_io().global_index_cache.context();
        let rows = self
            .evaluate(table, &batch.scalars, &mut HashMap::new(), &context)
            .await?;
        let count = rows.len();
        if count > batch.vector_count {
            return Err(centroid_index::invalid(
                "Centroid scalar index contains invalid row IDs",
            ));
        }
        if count != 0 {
            // Check the compressed cardinality inside populated shards without
            // expanding positions in centroids that the query may never probe.
            let covered = batch
                .shards
                .keys()
                .filter_map(|&centroid| position_range(batch_size, centroid))
                .map(|range| rows.range_cardinality(range))
                .sum::<u64>();
            if covered != count {
                return Err(centroid_index::invalid(
                    "Invalid centroid scalar index position",
                ));
            }
        }
        Ok(rows)
    }

    fn evaluate<'a>(
        &'a self,
        table: &'a Table,
        files: &'a BTreeMap<i32, &IndexManifestEntry>,
        readers: &'a mut HashMap<i32, ScalarReader>,
        context: &'a IndexReadContext,
    ) -> BoxFuture<'a, Result<RoaringTreemap>> {
        Box::pin(async move {
            match self {
                Self::Leaf(field, data_type, op, literals) => {
                    let reader = match readers.entry(*field) {
                        std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            let file = &files
                                .get(field)
                                .ok_or_else(|| {
                                    centroid_index::invalid("Missing centroid scalar field")
                                })?
                                .index_file;
                            let path = IndexFileLocation::Global {
                                table_path: table.location().trim_end_matches('/'),
                            }
                            .resolve(&file.file_name, file.external_path.as_deref());
                            let size = u64::try_from(file.file_size).map_err(|_| {
                                centroid_index::invalid("Invalid centroid scalar file size")
                            })?;
                            let input = table
                                .file_io()
                                .new_input(&path)?
                                .reader_with_size(size)
                                .await?;
                            entry.insert(if op.is_text_match() {
                                ScalarReader::FullText(
                                    FullTextFilter::open(Box::new(input), file.file_name.clone())
                                        .await?,
                                )
                            } else {
                                ScalarReader::Bitmap(
                                    BitmapGlobalIndexReader::open_with_context(
                                        Box::new(input),
                                        size,
                                        context,
                                    )
                                    .await
                                    .map_err(bitmap_error)?,
                                )
                            })
                        }
                    };
                    match reader {
                        ScalarReader::Bitmap(reader) => reader
                            .query(*op, literals, data_type)
                            .await
                            .map_err(bitmap_error),
                        ScalarReader::FullText(reader) => {
                            reader
                                .filter(vec![crate::ftindex::term_match_query(*op, literals)?])
                                .await
                        }
                    }
                }
                Self::And(children) | Self::Or(children) => {
                    let (first, rest) = children.split_first().ok_or_else(|| {
                        centroid_index::invalid("Empty centroid scalar predicate")
                    })?;
                    let mut rows = first.evaluate(table, files, readers, context).await?;
                    let intersection = matches!(self, Self::And(_));
                    for child in rest {
                        if intersection {
                            if rows.is_empty() {
                                break;
                            }
                            rows &= child.evaluate(table, files, readers, context).await?;
                        } else {
                            rows |= child.evaluate(table, files, readers, context).await?;
                        }
                    }
                    Ok(rows)
                }
            }
        })
    }
}

fn position_range(range_size: u64, centroid: usize) -> Option<RangeInclusive<u64>> {
    let start = (centroid as u64).checked_mul(range_size)?;
    let maximum = i64::MAX as u64;
    (start <= maximum).then(|| start..=start.saturating_add(range_size - 1).min(maximum))
}

pub(super) fn rows_for_centroid(
    rows: &RoaringTreemap,
    range_size: u64,
    centroid: usize,
) -> RoaringTreemap {
    let Some(range) = position_range(range_size, centroid) else {
        return RoaringTreemap::new();
    };
    relative_rows(rows, *range.start(), *range.end())
}

pub(super) fn relative_rows(rows: &RoaringTreemap, start: u64, end: u64) -> RoaringTreemap {
    let (first_partition, last_partition) = ((start >> 32) as u32, (end >> 32) as u32);
    let mut result = RoaringTreemap::new();
    for (partition, bitmap) in rows
        .bitmaps()
        .skip_while(|(partition, _)| *partition < first_partition)
        .take_while(|(partition, _)| *partition <= last_partition)
    {
        let from = if partition == first_partition {
            start as u32
        } else {
            0
        };
        let to = if partition == last_partition {
            end as u32
        } else {
            u32::MAX
        };
        let relative = |row| (u64::from(partition) << 32) + u64::from(row) - start;
        let mut selected = bitmap.range(from..=to);
        while let Some(range) = selected.next_range() {
            let from = relative(*range.start());
            let to = relative(*range.end());
            if from == to {
                result.insert(from);
            } else {
                result.insert_range(from..=to);
            }
        }
    }
    result
}

fn equality_literals(data_type: &DataType, literals: &[Datum]) -> Option<Vec<Datum>> {
    let mut normalized = literals.to_vec();
    for literal in &mut normalized {
        // Preserve signed zero for Arrow's value comparison. Non-finite
        // literals can have a different dictionary representation.
        let finite = match literal {
            Datum::Float(value) => value.is_finite(),
            Datum::Double(value) => value.is_finite(),
            _ => true,
        };
        if !finite
            || validate_datum_matches_type(literal, data_type).is_err()
            || !normalize_key_literal(literal, data_type)
        {
            return None;
        }
    }
    Some(normalized)
}

fn bitmap_error(error: std::io::Error) -> crate::Error {
    crate::Error::DataInvalid {
        message: format!("Cannot read centroid bitmap: {error}"),
        source: Some(Box::new(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Identifier;
    use crate::spec::{IntType, Schema};
    use axum::{routing::get, Json, Router};

    #[tokio::test]
    async fn unkeyed_centroid_fields_share_one_content_budget() {
        use crate::common::CatalogOptions;
        use crate::io::FileIOBuilder;
        use crate::spec::{FileKind, IndexFileMeta};

        let data_type = DataType::Int(IntType::new());
        let cols = ["a", "b", "c", "d"];
        let mut schema = Schema::builder();
        for name in cols {
            schema = schema.column(name, data_type.clone());
        }
        let schema = schema.build().unwrap();
        let bytes = BitmapGlobalIndexReader::test_bitmap_bytes().await;
        let budget = 1024usize;
        for unkeyed in [false, true] {
            let mut builder = FileIOBuilder::new("memory")
                .with_prop(CatalogOptions::GLOBAL_INDEX_CONTENT_CACHE_MAX_SIZE, "1 KiB");
            if unkeyed {
                builder = builder.with_provider(crate::io::index_cache::unkeyed_memory_provider());
            }
            let table = Table::new(
                builder.build().unwrap(),
                Identifier::new("db", "table"),
                "memory:/table".to_string(),
                TableSchema::new(0, &schema),
                None,
            );
            let mut entries = Vec::new();
            let mut predicates = Vec::new();
            for field in 0..cols.len() as i32 {
                let name = format!("global-index-{field}.index");
                table
                    .file_io()
                    .new_output(&format!("memory:/table/index/{name}"))
                    .unwrap()
                    .write(bytes.clone().into())
                    .await
                    .unwrap();
                entries.push(IndexManifestEntry {
                    version: 1,
                    kind: FileKind::Add,
                    partition: vec![],
                    bucket: 0,
                    index_file: IndexFileMeta {
                        index_type: "bitmap".into(),
                        file_name: name,
                        file_size: bytes.len() as i64,
                        row_count: 1,
                        deletion_vectors_ranges: None,
                        external_path: None,
                        global_index_meta: None,
                    },
                });
                predicates.push(ScalarPredicate::Leaf(
                    field,
                    data_type.clone(),
                    PredicateOperator::Eq,
                    vec![Datum::Int(42)],
                ));
            }
            let files = entries
                .iter()
                .enumerate()
                .map(|(i, e)| (i as i32, e))
                .collect::<BTreeMap<_, _>>();
            let mut readers = HashMap::new();
            let matches = ScalarPredicate::Or(predicates)
                .evaluate(
                    &table,
                    &files,
                    &mut readers,
                    &table.file_io().global_index_cache.context(),
                )
                .await
                .unwrap();
            assert_eq!(matches, RoaringTreemap::from([7u64]));
            assert_eq!(readers.len(), cols.len());
            let pools = readers
                .values()
                .map(|reader| match reader {
                    ScalarReader::Bitmap(reader) => reader.test_content_pool(),
                    ScalarReader::FullText(_) => unreachable!(),
                })
                .collect::<HashMap<usize, usize>>();
            let total: usize = pools.values().sum();
            assert_eq!(pools.len(), 1);
            assert!(
                total <= budget,
                "one centroid predicate retained more than the content budget"
            );
        }
    }

    #[test]
    fn centroid_bitmap_decodes_only_the_selected_64_bit_position_range() {
        let boundary = 1u64 << 32;
        let width = boundary + 10;
        let rows = RoaringTreemap::from([width - 1, width, 2 * boundary, 2 * width - 1, 2 * width]);
        assert_eq!(
            rows_for_centroid(&rows, width, 1),
            RoaringTreemap::from([0, boundary - 10, width - 1])
        );

        // The first 32-bit partition of centroid 2 is absent.
        let sparse_rows = RoaringTreemap::from([3 * boundary + 2, 3 * width]);
        assert_eq!(
            rows_for_centroid(&sparse_rows, width, 2),
            RoaringTreemap::from([boundary - 18])
        );
        assert!(rows_for_centroid(&sparse_rows, width, 1).is_empty());

        let limit = i64::MAX as u64;
        let limit_rows = RoaringTreemap::from([limit - 1, limit, limit + 1]);
        assert_eq!(
            rows_for_centroid(&limit_rows, limit, 1),
            RoaringTreemap::from([0])
        );
        assert!(rows_for_centroid(&limit_rows, limit, 2).is_empty());

        let mut dense = RoaringTreemap::new();
        dense.insert_range(boundary - 100_000..boundary + 100_000);
        dense.remove(boundary + 10);
        let mut expected = RoaringTreemap::new();
        expected.insert_range(0..100_001);
        expected.remove(50_010);
        assert_eq!(
            relative_rows(&dense, boundary - 50_000, boundary + 50_000),
            expected
        );
    }

    #[tokio::test]
    async fn centroid_bitmap_accepts_only_the_requested_catalog_schema() {
        let data_type = DataType::Int(IntType::new());
        let schema = Schema::builder()
            .column("key", data_type.clone())
            .build()
            .unwrap();
        let response = serde_json::json!({
            "database": "db", "name": "t", "id": "table-uuid", "schemaId": 0,
            "path": "memory:/catalog-bitmap-schema",
            "isExternal": false, "schema": schema,
        });
        let mut current = response.clone();
        current["schemaId"] = 1.into();
        let app = Router::new().route(
            "/v1/databases/db/tables/t",
            get(move || async move { Json(current) }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut options = crate::Options::new();
        options.set("uri", format!("http://{}", listener.local_addr().unwrap()));
        options.set("warehouse", "test");
        options.set("token.provider", "bear");
        options.set("token", "test-token");
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let predicate =
            ScalarPredicate::Leaf(0, data_type, PredicateOperator::Eq, vec![Datum::Int(1)]);
        // A loaded handle can be older after evolution or newer after rollback.
        for loaded_id in [0, 2] {
            let mut loaded = response.clone();
            loaded["schemaId"] = loaded_id.into();
            let table = Table::from_rest_response(
                Identifier::new("db", "t"),
                serde_json::from_value(loaded).unwrap(),
                options.clone(),
            )
            .await
            .unwrap();
            let mut catalog_schema = None;
            assert!(predicate
                .matches_build_schema(&table, 1, &mut catalog_schema)
                .await
                .unwrap());
            assert_eq!(table.schema_manager().cached_schema(1).unwrap().id(), 1);
            assert!(!predicate
                .matches_build_schema(&table, 3, &mut catalog_schema)
                .await
                .unwrap());
        }
        server.abort();
    }
}
