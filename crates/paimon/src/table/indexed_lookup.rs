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

use super::global_index_freshness::stale_single_column_index_files;
use super::global_index_scanner::GlobalIndexScanner;
use super::global_index_schema::GlobalIndexSchema;
use super::global_index_types::sorted_run_type;
use super::source::exclude_row_ranges;
use super::{merge_row_ranges, GlobalIndexResult, Plan, RowRange, Table};
use crate::spec::avro::DvReadMode;
use crate::spec::{
    CoreOptions, DataEvolutionIndexSourceMeta, DataField, DataType, Datum, FileKind, IndexManifest,
    PredicateBuilder,
};
use crate::Result;

fn invalid(message: &str) -> crate::Error {
    crate::Error::DataInvalid {
        message: format!("{message}; use an ordinary join"),
        source: None,
    }
}

/// Reusable exact scalar lookups at a single Data Evolution snapshot.
///
/// Unlike a query scan, a lookup must never expand a gap to a data scan.
/// The caller still joins the returned rows with the input keys.
pub struct IndexedLookup {
    table: Table,
    snapshot: crate::spec::Snapshot,
    field: DataField,
    scanner: GlobalIndexScanner,
    required: Vec<RowRange>,
}

/// Validated index manifest selection for one table snapshot. Contains no readers or grants.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct IndexedLookupPlan {
    location: String,
    branch: String,
    snapshot: crate::spec::Snapshot,
    field: DataField,
    entries: Vec<crate::spec::IndexManifestEntry>,
    required: Vec<RowRange>,
}

impl IndexedLookupPlan {
    pub async fn capture(
        table: &Table,
        key: &str,
        head: Option<&super::ReadSnapshot>,
    ) -> Result<Self> {
        let schema = table.schema();
        let core = schema.core_options();
        core.ensure_read_authorized()?;
        if !schema.primary_keys().is_empty()
            || !core.data_evolution_enabled()
            || !core.row_tracking_enabled()
        {
            return Err(invalid(
                "Indexed lookup requires a data-evolution table with row tracking",
            ));
        }
        if !core.global_index_enabled() {
            return Err(invalid("Global indexes are disabled"));
        }
        let field = schema
            .fields()
            .iter()
            .find(|field| field.name() == key)
            .ok_or_else(|| invalid("Lookup key is not a table column"))?;
        if !matches!(
            field.data_type(),
            DataType::TinyInt(_)
                | DataType::SmallInt(_)
                | DataType::Int(_)
                | DataType::BigInt(_)
                | DataType::Char(_)
                | DataType::VarChar(_)
        ) {
            return Err(invalid(
                "Indexed lookup supports only integer or string keys",
            ));
        }
        let missing = || invalid("A complete single-column BTree or Bitmap index is required");
        let snapshot = match head {
            Some(head) => head.snapshot().cloned(),
            None => table.resolve_read_snapshot().await?,
        }
        .ok_or_else(missing)?;
        let name = snapshot.index_manifest().ok_or_else(missing)?;
        let mut entries = IndexManifest::read_filtered(
            table.file_io(),
            &table.snapshot_manager().manifest_path(name),
            true,
            DvReadMode::Skip,
            |entry| {
                Ok(entry.kind == FileKind::Add
                    && sorted_run_type(entry.index_type).is_some()
                    && entry.index_field_id == Some(field.id()))
            },
        )
        .await?;
        entries.retain(|entry| {
            entry
                .index_file
                .global_index_meta
                .as_ref()
                .is_some_and(|meta| meta.extra_field_ids.as_ref().is_none_or(Vec::is_empty))
        });
        // The IN predicate is built later in plan(), but only Bitmap shards
        // with a verified key encoding can count toward exact coverage.
        let mut index_schema = GlobalIndexSchema::new(table);
        index_schema.require_bitmap_schema(field.id());
        let entries = index_schema.filter_entries(entries, &[]).await;
        if entries.is_empty() {
            return Err(missing());
        }
        let mut coverage = Vec::with_capacity(entries.len());
        for entry in &entries {
            let meta = entry
                .index_file
                .global_index_meta
                .as_ref()
                .ok_or_else(missing)?;
            if meta.row_range_start < 0 || meta.row_range_end < meta.row_range_start {
                return Err(missing());
            }
            if !meta
                .source_meta
                .as_deref()
                .and_then(|bytes| DataEvolutionIndexSourceMeta::deserialize(bytes).ok())
                .is_some_and(|source| source.scan_snapshot_id() <= snapshot.id())
            {
                return Err(invalid(
                    "Lookup key index is stale or missing its source snapshot",
                ));
            }
            coverage.push(RowRange::new(meta.row_range_start, meta.row_range_end));
        }
        let data = table
            .new_read_builder()
            .new_scan()
            .with_scan_all_files()
            .plan_manifest_entries(&snapshot)
            .await?;
        let mut required = Vec::with_capacity(data.len());
        for entry in &data {
            if entry.file().row_count == 0 {
                continue;
            }
            let (from, to) = entry
                .file()
                .row_id_range()
                .ok_or_else(|| invalid("Missing lookup data row range"))?;
            required.push(RowRange::new(from, to));
        }
        let required = merge_row_ranges(required);
        if !exclude_row_ranges(&required, &merge_row_ranges(coverage)).is_empty() {
            return Err(invalid("Lookup index coverage is incomplete"));
        }
        // An earlier update may have set IGNORE only on the writer.
        let refs: Vec<_> = entries.iter().collect();
        if !stale_single_column_index_files(table, &data, &refs, field)
            .await?
            .is_empty()
        {
            return Err(invalid("Lookup key index is stale"));
        }
        Ok(Self {
            location: table.location().to_owned(),
            branch: table.branch().to_owned(),
            snapshot,
            field: field.clone(),
            entries,
            required,
        })
    }

    #[cfg(feature = "internal-api")]
    pub fn snapshot(&self) -> &crate::spec::Snapshot {
        &self.snapshot
    }

    pub fn open(&self, table: &Table) -> Result<IndexedLookup> {
        let schema = table.schema();
        let core = schema.core_options();
        core.ensure_read_authorized()?;
        if self.location != table.location()
            || self.branch != table.branch()
            || !schema.fields().contains(&self.field)
            || !core.global_index_enabled()
        {
            return Err(invalid("Lookup plan requires the original table and key"));
        }
        let entries = &self.entries;
        let resolved =
            GlobalIndexScanner::read_defaults(schema.options(), entries, schema.fields())?;
        let options = CoreOptions::new(&resolved);
        let scanner = GlobalIndexScanner::create_with_fm_options(
            table.file_io(),
            table.location(),
            options.global_index_thread_num()?,
            options.btree_index_fallback_scan_max_size()?,
            options.bitmap_index_fallback_scan_max_size()?,
            entries,
            schema.fields(),
            Default::default(),
        )?
        .ok_or_else(|| invalid("A complete single-column BTree or Bitmap index is required"))?
        .with_field_options(schema.options(), entries)?;
        Ok(IndexedLookup {
            table: table.clone(),
            snapshot: self.snapshot.clone(),
            field: self.field.clone(),
            scanner,
            required: self.required.clone(),
        })
    }
}

impl IndexedLookup {
    pub(super) async fn new(
        table: &Table,
        key: &str,
        head: Option<&super::ReadSnapshot>,
    ) -> Result<Self> {
        IndexedLookupPlan::capture(table, key, head)
            .await?
            .open(table)
    }

    pub fn snapshot(&self) -> &crate::spec::Snapshot {
        &self.snapshot
    }

    pub fn field(&self) -> &DataField {
        &self.field
    }

    /// Only the key index selects candidate rows. Additional filters belong to the reader.
    pub async fn plan(&self, keys: Vec<Datum>) -> Result<Plan> {
        let ranges = if keys.is_empty() {
            Vec::new()
        } else {
            let predicate = PredicateBuilder::new(self.table.schema().fields())
                .is_in(self.field.name(), keys)?;
            self.scanner
                .matching_exact_ranges(&predicate, &self.required)
                .await?
                .ok_or_else(|| invalid("Lookup index cannot evaluate these keys exactly"))?
        };
        self.table
            .new_read_builder()
            .with_snapshot(Some(&self.snapshot))
            .new_scan()
            .with_global_index_result(GlobalIndexResult::from_row_ranges(ranges))?
            .plan()
            .await
    }
}
