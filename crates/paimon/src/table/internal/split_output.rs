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
/// This neither selects a worker count nor opens any data files.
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

    // ROW can decode unprojected columns, including via a sparse sidecar.
    // Other formats can buffer whole files regardless of the projection.
    for file in splits.iter().flat_map(DataSplit::data_files) {
        let path = file.external_path.as_deref().unwrap_or(&file.file_name);
        if !(path.ends_with(".parquet") || is_blob_or_video_file_name(path))
            || file.extra_files.iter().any(|name| name.ends_with(".row"))
        {
            return SplitOutputRequirements::Unbudgeted;
        }
    }

    let fields =
        data_evolution_scan_fields(read.read_type(), schema.fields(), read.data_predicates());
    field_requirements(&fields)
}

fn field_requirements(fields: &[DataField]) -> SplitOutputRequirements {
    use SplitOutputRequirements::*;

    fields
        .iter()
        .map(|field| match field.data_type() {
            // A fixed-width extraction can still decode a variable-width VARIANT.
            DataType::Row(row) if crate::spec::is_variant_extraction_row(row) => Unbudgeted,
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
