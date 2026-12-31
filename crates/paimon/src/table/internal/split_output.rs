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

//! Memory requirements for parallel Data Evolution reads.

use crate::spec::{DataField, DataType};
use crate::table::data_evolution_reader::data_evolution_scan_fields;
use crate::table::{DataSplit, TableRead};
use std::collections::{HashMap, HashSet};

/// Additional split output retained alongside scalar BLOBs. The caller must
/// account for BLOB payloads separately. The most restrictive field wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SplitOutputRequirements {
    /// Only fixed-width fields accompany the BLOBs.
    FixedWidth,
    /// The reader needs a budget for decoded strings and their offsets.
    Strings,
    /// BLOB and string accounting alone cannot cover this read.
    Unbudgeted,
}

/// Inspect the fields a split reader can retain, including filter operands.
/// Historical schemas must already be cached to verify their types.
/// The caller must check whether the file readers can enforce the required
/// budget, including for formats that decode more than the projection.
/// This neither selects a worker count nor opens any files.
pub fn split_output_requirements(
    read: &TableRead<'_>,
    splits: &[DataSplit],
) -> SplitOutputRequirements {
    let schema = read.table().schema();
    let options = schema.core_options();
    // Other readers and captured policies may introduce extra inputs.
    if !options.data_evolution_enabled()
        || options.is_format_table()
        || options.query_auth_enabled()
        || !schema.primary_keys().is_empty()
        || splits
            .iter()
            .any(|s| s.is_streaming() || s.query_auth_required())
    {
        return SplitOutputRequirements::Unbudgeted;
    }

    // A BLOB prescan starts with just _ROW_ID. Resolve its predicates
    // independently so a pruned output ROW cannot hide a full predicate ROW.
    let predicate_fields = data_evolution_scan_fields(&[], schema.fields(), read.data_predicates());
    let mut requirements =
        field_requirements(read.read_type()).max(field_requirements(&predicate_fields));
    if requirements == SplitOutputRequirements::Unbudgeted {
        return requirements;
    }
    let fields = read.read_type().iter().chain(&predicate_fields);
    // Keep paths in their original schema until exact top-level names
    // (which can contain dots) have been resolved.
    let mut paths_by_schema: HashMap<_, HashSet<_>> = HashMap::new();
    let mut reads_whole_rows = false;
    for file in splits.iter().flat_map(DataSplit::data_files) {
        let path = file.external_path.as_ref().unwrap_or(&file.file_name);
        // Only Parquet prunes nested fields. Dedicated payload files carry no ROWs.
        reads_whole_rows |= !path.rsplit_once('.').is_some_and(|(_, ext)| {
            ["parquet", "blob", "video"]
                .iter()
                .any(|kind| ext.eq_ignore_ascii_case(kind))
        });
        let paths = paths_by_schema.entry(file.schema_id).or_default();
        for path in file.write_cols.iter().flatten() {
            if path.contains('.') {
                paths.insert(path.as_str());
            }
        }
    }

    let sources: HashMap<_, _> = schema.fields().iter().map(|f| (f.id(), f)).collect();
    let mut partial_rows = HashSet::new();
    for (schema_id, paths) in paths_by_schema {
        let historical = if schema_id == schema.id() {
            None
        } else {
            let Some(source) = read.table().schema_manager().cached_schema(schema_id) else {
                return SplitOutputRequirements::Unbudgeted;
            };
            for field in fields.clone() {
                let Some(stored) = source.fields().iter().find(|f| f.id() == field.id()) else {
                    continue;
                };
                // Compare full types before checking projections. A cast such as
                // ARRAY to STRING can generate bytes absent from the stored input.
                let current = sources.get(&field.id()).copied().unwrap_or(field);
                if stored.data_type() != current.data_type() {
                    return SplitOutputRequirements::Unbudgeted;
                }
            }
            Some(source)
        };
        let file_fields = historical.as_deref().unwrap_or(schema).fields();
        // Match project_by_paths, then use IDs to follow renamed ROWs.
        for path in paths {
            if file_fields.iter().any(|field| field.name() == path) {
                continue;
            }
            if let Some((root, _)) = path.split_once('.') {
                if let Some(field) = file_fields.iter().find(|field| field.name() == root) {
                    partial_rows.insert(field.id());
                }
            }
        }
    }
    for field in fields {
        let Some(source) = sources.get(&field.id()) else {
            continue;
        };
        // An explicit read type can request a cast even for current files.
        // Pruning a ROW or widening nullability still preserves its leaves.
        if !crate::table::query_auth::contains_field(source, field) {
            return SplitOutputRequirements::Unbudgeted;
        }
        // A sibling provider can supply a hidden child for parent nullness.
        if reads_whole_rows || partial_rows.contains(&source.id()) {
            if let DataType::Row(row) = source.data_type() {
                requirements = requirements.max(field_requirements(row.fields()));
            }
        }
    }
    requirements
}

fn field_requirements(fields: &[DataField]) -> SplitOutputRequirements {
    use SplitOutputRequirements::*;

    fields
        .iter()
        .map(|field| match field.data_type() {
            // A fixed-width extraction can still decode a variable-width VARIANT.
            DataType::Row(row) if crate::spec::is_variant_extraction_row(row) => Unbudgeted,
            // The synthetic ROW omits the keys of the physical MAP.
            DataType::Row(_) if crate::spec::is_map_selected_keys_field(field) => Unbudgeted,
            DataType::Row(row) => field_requirements(row.fields()),
            DataType::Char(_) | DataType::VarChar(_) => Strings,
            // String accounting covers repeated strings and their offsets,
            // but not repeated numeric values or arbitrary MAP keys.
            DataType::Array(array) => match array.element_type() {
                DataType::Char(_) | DataType::VarChar(_) => Strings,
                _ => Unbudgeted,
            },
            DataType::Map(_)
            | DataType::Multiset(_)
            | DataType::Vector(_)
            | DataType::Binary(_)
            | DataType::VarBinary(_)
            | DataType::Geometry(_)
            | DataType::Geography(_)
            | DataType::Variant(_) => Unbudgeted,
            _ => FixedWidth,
        })
        .max()
        .unwrap_or(FixedWidth)
}

#[cfg(test)]
mod tests {
    use super::SplitOutputRequirements::*;
    use super::*;
    use crate::catalog::Identifier;
    use crate::io::FileIOBuilder;
    use crate::spec::{
        ArrayType, BlobType, FloatType, IntType, MapType, PredicateBuilder, RowType, Schema,
        SchemaChange, TableSchema, VarBinaryType, VarCharType,
    };
    use crate::table::table_read::tests::{file, split};
    use crate::table::Table;

    fn table(extra: DataType) -> Table {
        table_with_partitions(extra, &[])
    }

    fn table_with_partitions(extra: DataType, keys: &[&str]) -> Table {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("image", DataType::Blob(BlobType::new()))
            .column("extra", extra)
            .partition_keys(keys.iter().copied())
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("db", "t"),
            "memory:/t".into(),
            TableSchema::new(0, &schema),
            None,
        )
    }

    fn string() -> DataType {
        DataType::VarChar(VarCharType::string_type())
    }

    fn project_child<'a>(table: &'a Table, child: &str) -> TableRead<'a> {
        let root = table.schema().fields()[2].name();
        let fields = crate::spec::project_read_type(
            table.schema().fields(),
            &[vec!["image".into()], vec![root.into(), child.into()]],
        )
        .unwrap();
        table
            .new_read_builder()
            .with_read_type(fields)
            .new_read()
            .unwrap()
    }

    #[test]
    fn blob_prescan_reads_the_whole_row_for_a_parent_predicate() {
        let mut data = file("data.parquet", 0, None);
        data.first_row_id = Some(0);
        let mut image = file("image.blob", 0, None);
        image.first_row_id = Some(0);
        image.write_cols = Some(vec!["image".into()]);
        let splits = [split(vec![data, image], false)];
        for (ty, expected) in [
            (string(), Strings),
            (
                DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
                Unbudgeted,
            ),
        ] {
            let table = table(DataType::Row(RowType::new(vec![
                DataField::new(3, "score".into(), DataType::Int(IntType::new())),
                DataField::new(4, "details".into(), ty),
            ])));
            let predicates = PredicateBuilder::new(table.schema().fields());
            let read = project_child(&table, "score");
            let narrow = read
                .clone()
                .with_filter(predicates.is_not_null("id").unwrap());
            assert_eq!(split_output_requirements(&narrow, &splits), FixedWidth);
            let parent = read.with_filter(predicates.is_not_null("extra").unwrap());
            assert_eq!(split_output_requirements(&parent, &splits), expected);
        }
    }

    #[test]
    fn explicit_cast_in_the_current_schema_needs_separate_accounting() {
        let table = table(DataType::Array(ArrayType::new(DataType::Int(
            IntType::new(),
        ))));
        let fields = table.schema().fields();
        let read = table
            .new_read_builder()
            .with_read_type(vec![
                fields[1].clone(),
                fields[2].clone().with_data_type(string()),
            ])
            .new_read()
            .unwrap();
        let splits = [split(
            vec![file("data.parquet", 0, None), file("image.blob", 0, None)],
            false,
        )];
        assert_eq!(split_output_requirements(&read, &splits), Unbudgeted);
    }

    #[test]
    fn partition_strings_are_materialized_from_the_split() {
        let table = table_with_partitions(string(), &["id", "extra"]);
        let splits = [split(
            vec![file("data.parquet", 0, None), file("image.blob", 0, None)],
            false,
        )];
        let mut builder = table.new_read_builder();
        builder.with_projection(&["id", "image"]).unwrap();
        let narrow = builder.new_read().unwrap();
        assert_eq!(split_output_requirements(&narrow, &splits), FixedWidth);
        let fields = table.schema().fields();
        builder.with_read_type(vec![
            fields[1].clone(),
            fields[2].clone().with_name("alias".into()),
        ]);
        assert_eq!(
            split_output_requirements(&builder.new_read().unwrap(), &splits),
            Strings
        );
    }

    #[test]
    fn selected_blob_map_keys_still_read_the_complete_map() {
        let table = table(DataType::Map(MapType::new(
            string(),
            DataType::Blob(BlobType::new()),
        )));
        let mut map = file("extra.blob", 0, None);
        map.write_cols = Some(vec!["extra".into()]);
        let splits = [split(vec![file("data.parquet", 0, None), map], false)];
        assert_eq!(
            split_output_requirements(&project_child(&table, "wanted"), &splits),
            Unbudgeted
        );
    }

    #[test]
    fn partial_row_updates_can_supply_an_unprojected_nullness_anchor() {
        for (ty, expected) in [
            (string(), Strings),
            (
                DataType::VarBinary(VarBinaryType::new(4096).unwrap()),
                Unbudgeted,
            ),
        ] {
            let table = table(DataType::Row(RowType::new(vec![
                DataField::new(3, "score".into(), DataType::Int(IntType::new())),
                DataField::new(4, "caption".into(), ty),
            ])))
            .copy_with_options(
                [("data-evolution.nested-field.enabled".into(), "true".into())].into(),
            );
            let read = project_child(&table, "score");
            let mut base = file("base.parquet", 0, None);
            base.first_row_id = Some(0);
            let mut update = base.clone();
            update.file_name = "update.parquet".into();
            update.write_cols = Some(vec!["extra.caption".into()]);
            update.max_sequence_number = 1;
            let full = split(vec![base.clone()], false);
            assert_eq!(split_output_requirements(&read, &[full]), FixedWidth);
            let updated = [split(vec![base, update], false)];
            assert_eq!(split_output_requirements(&read, &updated), expected);

            // The historical write_cols still says "extra.caption" after a rename.
            let schema = table
                .schema()
                .apply_changes(vec![SchemaChange::rename_column(
                    "extra".into(),
                    "renamed".into(),
                )])
                .unwrap();
            let renamed = table.copy_with_resolved_schema(schema, "main").unwrap();
            renamed
                .schema_manager()
                .cache_resolved_schema(table.schema().clone());
            let read = project_child(&renamed, "score");
            assert_eq!(split_output_requirements(&read, &updated), expected);
        }
    }

    #[test]
    fn unrelated_schema_addition_preserves_nested_projection_requirements() {
        let old = table(DataType::Row(RowType::new(vec![
            DataField::new(3, "score".into(), DataType::Int(IntType::new())),
            DataField::new(4, "caption".into(), string()),
        ])));
        let schema = old
            .schema()
            .apply_changes(vec![SchemaChange::add_column(
                "unrelated".into(),
                DataType::Int(IntType::new()),
            )])
            .unwrap();
        let current = old.copy_with_resolved_schema(schema, "main").unwrap();
        let splits = [split(
            vec![file("data.parquet", 0, None), file("image.blob", 0, None)],
            false,
        )];
        let inspect = |table: &Table, child| {
            let predicate = PredicateBuilder::new(table.schema().fields())
                .is_not_null("id")
                .unwrap();
            let read = project_child(table, child).with_filter(predicate);
            split_output_requirements(&read, &splits)
        };
        assert_eq!(inspect(&old, "score"), FixedWidth);
        assert_eq!(inspect(&current, "score"), Unbudgeted);
        current
            .schema_manager()
            .cache_resolved_schema(old.schema().clone());
        assert_eq!(inspect(&current, "score"), FixedWidth);
        assert_eq!(inspect(&current, "caption"), Strings);
    }

    #[test]
    fn cached_schema_distinguishes_old_scalar_files_from_inline_blobs() {
        use crate::table::internal::{blob_read_layout, BlobReadLayout};

        let old = table(DataType::Int(IntType::new()));
        let schema = old
            .schema()
            .apply_changes(vec![SchemaChange::rename_column(
                "id".into(),
                "sample_id".into(),
            )])
            .unwrap();
        let current = old.copy_with_resolved_schema(schema, "main").unwrap();
        let read = current.new_read_builder().new_read().unwrap();
        let layout = |column: &str| {
            let mut parquet = file("data.parquet", 0, None);
            parquet.write_cols = Some(vec![column.into()]);
            let mut payload = file("image.blob", 0, None);
            payload.write_cols = Some(vec!["image".into()]);
            blob_read_layout(&read, &[split(vec![parquet, payload], false)])
        };
        assert!(matches!(layout("id"), BlobReadLayout::Unknown));
        current
            .schema_manager()
            .cache_resolved_schema(old.schema().clone());
        assert!(matches!(layout("id"), BlobReadLayout::Budgeted));
        assert!(matches!(layout("image"), BlobReadLayout::Unknown));
        assert!(matches!(layout("missing"), BlobReadLayout::Unknown));
    }

    #[test]
    fn historical_numeric_arrays_cast_to_strings_need_separate_accounting() {
        let old = table(DataType::Array(ArrayType::new(DataType::Int(
            IntType::new(),
        ))));
        let schema = old
            .schema()
            .apply_changes(vec![SchemaChange::update_column_type(
                "extra".into(),
                string(),
            )])
            .unwrap();
        let table = old.copy_with_resolved_schema(schema, "main").unwrap();
        let read = table.new_read_builder().new_read().unwrap();
        let mut current = file("new.parquet", 0, None);
        current.schema_id = table.schema().id();
        let mut splits = vec![split(vec![current], false)];
        assert_eq!(split_output_requirements(&read, &splits), Strings);
        splits.push(split(vec![file("old.parquet", 0, None)], false));
        assert_eq!(split_output_requirements(&read, &splits), Unbudgeted);
        table
            .schema_manager()
            .cache_resolved_schema(old.schema().clone());
        assert_eq!(split_output_requirements(&read, &splits), Unbudgeted);

        let mut builder = table.new_read_builder();
        builder.with_projection(&["id", "image"]).unwrap();
        let narrow = builder.new_read().unwrap();
        assert_eq!(split_output_requirements(&narrow, &splits), FixedWidth);
        let predicate = PredicateBuilder::new(table.schema().fields())
            .is_not_null("extra")
            .unwrap();
        assert_eq!(
            split_output_requirements(&narrow.with_filter(predicate), &splits),
            Unbudgeted
        );
    }

    #[test]
    fn account_for_predicate_columns_retained_by_merge_cursors() {
        let splits = [split(
            vec![file("data.parquet", 0, None), file("image.blob", 0, None)],
            false,
        )];
        for (ty, expected) in [
            (string(), Strings),
            (
                DataType::VarBinary(VarBinaryType::new(4096).unwrap()),
                Unbudgeted,
            ),
        ] {
            for descriptors in ["true", "false"] {
                let table = table(ty.clone())
                    .copy_with_options([("blob-as-descriptor".into(), descriptors.into())].into());
                let mut builder = table.new_read_builder();
                builder.with_projection(&["id", "image"]).unwrap();
                let read = builder.new_read().unwrap();
                assert_eq!(split_output_requirements(&read, &splits), FixedWidth);
                let predicate = PredicateBuilder::new(table.schema().fields())
                    .is_not_null("extra")
                    .unwrap();
                let filtered = read.with_filter(predicate);
                assert_eq!(split_output_requirements(&filtered, &splits), expected);
            }
        }
    }

    #[test]
    fn nested_filter_widens_the_whole_row() {
        let table = table(DataType::Row(RowType::new(vec![
            DataField::new(3, "score".into(), DataType::Int(IntType::new())),
            DataField::new(4, "caption".into(), string()),
        ])));
        let predicates = PredicateBuilder::new(table.schema().fields());
        let score = predicates.nested_field("extra", &["score"]).unwrap();
        let mut builder = table.new_read_builder();
        builder.with_projection(&["image"]).unwrap();
        builder.with_filter(predicates.is_not_null(&score).unwrap());
        let splits = [split(vec![file("data.parquet", 0, None)], false)];
        assert_eq!(
            split_output_requirements(&builder.new_read().unwrap(), &splits),
            Strings
        );
    }

    #[test]
    fn repeated_values_and_blob_map_keys_need_separate_accounting() {
        let requirements = |ty| field_requirements(&[DataField::new(0, "extra".into(), ty)]);
        let blob = DataType::Blob(BlobType::new());
        assert_eq!(
            requirements(DataType::Array(ArrayType::new(string()))),
            Strings
        );
        for ty in [
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
            DataType::Array(ArrayType::new(blob.clone())),
            DataType::Map(MapType::new(string(), blob)),
        ] {
            assert_eq!(requirements(ty), Unbudgeted);
        }
    }

    #[test]
    fn fixed_width_variant_extraction_still_needs_the_source_value() {
        let row = crate::spec::variant_extraction_row(
            true,
            [(
                DataType::Int(IntType::new()),
                "$.x".into(),
                false,
                "UTC".into(),
            )],
        )
        .unwrap();
        let field = DataField::new(0, "extra".into(), DataType::Row(row));
        assert_eq!(field_requirements(&[field]), Unbudgeted);
    }

    #[test]
    fn top_level_readers_decode_unselected_row_children() {
        for (sibling, expected) in [
            (DataType::Int(IntType::new()), FixedWidth),
            (string(), Strings),
            (
                DataType::VarBinary(VarBinaryType::new(4096).unwrap()),
                Unbudgeted,
            ),
        ] {
            let table = table(DataType::Row(RowType::new(vec![
                DataField::new(3, "score".into(), DataType::Int(IntType::new())),
                DataField::new(4, "details".into(), sibling),
            ])));
            let read = project_child(&table, "score");
            let requirements = |input| {
                split_output_requirements(
                    &read,
                    &[split(vec![input, file("image.blob", 0, None)], false)],
                )
            };
            let mut external = file("data.parquet", 0, None);
            assert_eq!(requirements(external.clone()), FixedWidth);
            for name in ["data.orc", "data.json", "data.json.gz", "data.json.zst"] {
                assert_eq!(requirements(file(name, 0, None)), expected, "{name}");
                external.external_path = Some(format!("memory:/{}", name.to_ascii_uppercase()));
                assert_eq!(requirements(external.clone()), expected, "{name}");
            }
        }
    }

    #[test]
    fn scalar_projection_ignores_unselected_top_level_fields() {
        let table = table(string());
        let mut builder = table.new_read_builder();
        builder.with_projection(&["id", "image"]).unwrap();
        let read = builder.new_read().unwrap();
        let with_strings = table.new_read_builder().new_read().unwrap();
        let parquet = file("data.parquet", 0, None);
        let mut sidecar = parquet.clone();
        sidecar.extra_files.push("data.parquet.row".into());
        let mut external = parquet.clone();
        external.external_path = Some("memory:/data.orc".into());
        for input in [
            parquet.clone(),
            sidecar,
            external,
            file("data.row", 0, None),
            file("data.vortex", 0, None),
            file("data.orc", 0, None),
        ] {
            let splits = [
                split(vec![parquet.clone()], false),
                split(vec![input], false),
            ];
            assert_eq!(split_output_requirements(&read, &splits), FixedWidth);
            assert_eq!(split_output_requirements(&with_strings, &splits), Strings);
        }
    }

    #[test]
    fn dotted_top_level_column_is_not_a_partial_row_update() {
        let base = table(DataType::Row(RowType::new(vec![
            DataField::new(3, "score".into(), DataType::Int(IntType::new())),
            DataField::new(
                4,
                "bytes".into(),
                DataType::VarBinary(VarBinaryType::new(4096).unwrap()),
            ),
        ])));
        let schema = base
            .schema()
            .apply_changes(vec![SchemaChange::add_column(
                "extra.flag".into(),
                DataType::Int(IntType::new()),
            )])
            .unwrap();
        let table = base.copy_with_resolved_schema(schema, "main").unwrap();
        let mut data = file("base.parquet", 0, None);
        data.schema_id = table.schema().id();
        data.write_cols = Some(vec!["id".into(), "extra".into(), "extra.flag".into()]);
        let splits = [split(vec![data], false)];
        assert_eq!(
            split_output_requirements(&project_child(&table, "score"), &splits),
            FixedWidth
        );

        // The exact top-level name must be checked in the file's schema.
        let schema = table
            .schema()
            .apply_changes(vec![SchemaChange::drop_column("extra.flag".into())])
            .unwrap();
        let current = table.copy_with_resolved_schema(schema, "main").unwrap();
        current
            .schema_manager()
            .cache_resolved_schema(table.schema().clone());
        assert_eq!(
            split_output_requirements(&project_child(&current, "score"), &splits),
            FixedWidth
        );
    }
}
