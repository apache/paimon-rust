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
use crate::table::dedicated_format_file_writer::is_blob_or_video_file_name;
use crate::table::{DataSplit, TableRead};
use std::collections::HashSet;

/// Additional split output retained alongside scalar BLOBs. The caller must
/// account for BLOB payloads separately. The most restrictive field wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SplitOutputRequirements {
    /// Only fixed-width fields accompany the BLOBs.
    FixedWidth,
    /// The reader needs a budget for expanded Parquet byte arrays.
    ParquetStrings,
    /// The BLOB and Parquet byte-array estimates cannot cover this read.
    Unbudgeted,
}

/// Inspect the fields a split reader can retain, including filter operands.
/// Historical Parquet schemas must already be cached to verify their types.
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

    let fields =
        data_evolution_scan_fields(read.read_type(), schema.fields(), read.data_predicates());
    let mut checked_schemas = HashSet::new();
    let mut partial_rows = HashSet::new();
    for file in splits.iter().flat_map(DataSplit::data_files) {
        // A sparse ROW sidecar can decode unprojected columns.
        if file.extra_files.iter().any(|name| name.ends_with(".row")) {
            return SplitOutputRequirements::Unbudgeted;
        }
        let path = file.external_path.as_deref().unwrap_or(&file.file_name);
        if is_blob_or_video_file_name(path) {
            continue;
        }
        if !path.ends_with(".parquet") {
            return SplitOutputRequirements::Unbudgeted;
        }
        // An evolved STRING can come from an ARRAY of numbers, for example.
        // Its rendered bytes are absent from the Parquet byte-array statistics.
        if file.schema_id != schema.id() && checked_schemas.insert(file.schema_id) {
            let Some(source) = read.table().schema_manager().cached_schema(file.schema_id) else {
                return SplitOutputRequirements::Unbudgeted;
            };
            for field in &fields {
                if let Some(stored) = source.fields().iter().find(|f| f.id() == field.id()) {
                    if stored.data_type() != field.data_type() {
                        return SplitOutputRequirements::Unbudgeted;
                    }
                }
            }
        }
        for path in file.write_cols.iter().flatten() {
            if let Some((root, _)) = path.split_once('.') {
                partial_rows.insert(root);
            }
        }
    }

    // Each sibling provider can contribute a physical child to determine
    // parent nullness. Bound the possible anchors by the complete source ROW.
    let mut requirements = field_requirements(&fields);
    for source in schema.fields() {
        if partial_rows.contains(source.name()) && fields.iter().any(|f| f.id() == source.id()) {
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
            DataType::Char(_) | DataType::VarChar(_) => ParquetStrings,
            // Parquet counts the expanded string elements and their offsets.
            // It cannot charge numeric arrays or MAP keys stored in .blob files.
            DataType::Array(array) => match array.element_type() {
                DataType::Char(_) | DataType::VarChar(_) => ParquetStrings,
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
        TableSchema, VarBinaryType, VarCharType,
    };
    use crate::table::table_read::tests::{file, split};
    use crate::table::Table;

    fn table(extra: DataType) -> Table {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("image", DataType::Blob(BlobType::new()))
            .column("extra", extra)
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
        let fields = crate::spec::project_read_type(
            table.schema().fields(),
            &[vec!["image".into()], vec!["extra".into(), child.into()]],
        )
        .unwrap();
        table
            .new_read_builder()
            .with_read_type(fields)
            .new_read()
            .unwrap()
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
            (string(), ParquetStrings),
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
            let updated = split(vec![base, update], false);
            assert_eq!(split_output_requirements(&read, &[updated]), expected);
        }
    }

    #[test]
    fn historical_numeric_arrays_cast_to_strings_have_no_parquet_byte_arrays() {
        let old = table(DataType::Array(ArrayType::new(DataType::Int(
            IntType::new(),
        ))));
        let schema = old
            .schema()
            .apply_changes(vec![crate::spec::SchemaChange::update_column_type(
                "extra".into(),
                string(),
            )])
            .unwrap();
        let table = old.copy_with_resolved_schema(schema, "main").unwrap();
        let read = table.new_read_builder().new_read().unwrap();
        let mut current = file("new.parquet", 0, None);
        current.schema_id = table.schema().id();
        let mut splits = vec![split(vec![current], false)];
        assert_eq!(split_output_requirements(&read, &splits), ParquetStrings);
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
            (string(), ParquetStrings),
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
            ParquetStrings
        );
    }

    #[test]
    fn repeated_values_and_blob_map_keys_need_separate_accounting() {
        let requirements = |ty| field_requirements(&[DataField::new(0, "extra".into(), ty)]);
        let blob = DataType::Blob(BlobType::new());
        assert_eq!(
            requirements(DataType::Array(ArrayType::new(string()))),
            ParquetStrings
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
    fn inspect_all_inputs_even_when_the_wide_column_is_not_projected() {
        let table = table(string());
        let mut builder = table.new_read_builder();
        builder.with_projection(&["id", "image"]).unwrap();
        let read = builder.new_read().unwrap();
        let parquet = file("data.parquet", 0, None);
        let mut sidecar = parquet.clone();
        sidecar.extra_files.push("data.parquet.row".into());
        for input in [
            sidecar,
            file("data.row", 0, None),
            file("data.vortex", 0, None),
        ] {
            let splits = [
                split(vec![parquet.clone()], false),
                split(vec![input], false),
            ];
            assert_eq!(split_output_requirements(&read, &splits), Unbudgeted);
        }
    }
}
