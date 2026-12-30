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

use super::incremental_scan::{IncrementalPlan, IncrementalScan, IncrementalScanMode};
use super::{ArrowRecordBatchStream, AuditLogRead, AuditLogScan, Table};
use crate::spec::{
    BigIntType, DataField, DataType, VarCharType, ROW_KIND_FIELD_ID, ROW_KIND_FIELD_NAME,
    SEQUENCE_NUMBER_FIELD_ID, SEQUENCE_NUMBER_FIELD_NAME,
};

pub(super) mod merge;

/// Wrapper that exposes table rows with a leading `rowkind` audit column.
///
/// Incremental reads produce:
/// - Delta: primary-key rows use physical `_VALUE_KIND`; append rows are `+I`
/// - Changelog: kinds come from physical `_VALUE_KIND` (`+I`/`-U`/`+U`/`-D`)
/// - Diff: before/after image comparison (`+I`/`-U`/`+U`/`-D`, equal keys skipped)
#[derive(Debug, Clone)]
pub struct AuditLogTable {
    wrapped: Table,
}

const TABLE_READ_SEQUENCE_NUMBER_ENABLED: &str = "table-read.sequence-number.enabled";

impl AuditLogTable {
    pub fn new(wrapped: Table) -> Self {
        Self { wrapped }
    }

    pub fn wrapped(&self) -> &Table {
        &self.wrapped
    }

    /// Logical fields: `rowkind` (+ optional `_SEQUENCE_NUMBER`) then table fields.
    pub fn fields(&self) -> crate::Result<Vec<DataField>> {
        let mut fields = Vec::with_capacity(self.wrapped.schema().fields().len() + 2);
        fields.push(DataField::new(
            ROW_KIND_FIELD_ID,
            ROW_KIND_FIELD_NAME.to_string(),
            DataType::VarChar(VarCharType::string_type()),
        ));
        if self.sequence_number_enabled() {
            fields.push(DataField::new(
                SEQUENCE_NUMBER_FIELD_ID,
                SEQUENCE_NUMBER_FIELD_NAME.to_string(),
                DataType::BigInt(BigIntType::new()),
            ));
        }
        // The schema is published before the other branch is resolved.
        // Branch compatibility permits different top-level nullability.
        let schema = self.wrapped.schema();
        let branch_read = ["scan.primary-branch", "scan.fallback-branch"]
            .iter()
            .any(|key| {
                schema
                    .options()
                    .get(*key)
                    .is_some_and(|name| !name.trim().is_empty())
            });
        for field in schema.fields() {
            fields.push(if branch_read && !field.data_type().is_nullable() {
                field
                    .clone()
                    .with_data_type(field.data_type().copy_with_nullable(true)?)
            } else {
                field.clone()
            });
        }
        Ok(fields)
    }

    fn sequence_number_enabled(&self) -> bool {
        self.wrapped
            .schema()
            .options()
            .get(TABLE_READ_SEQUENCE_NUMBER_ENABLED)
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    }

    pub fn new_incremental_scan(
        &self,
        mode: IncrementalScanMode,
        start_exclusive: i64,
        end_inclusive: i64,
    ) -> IncrementalScan<'_> {
        IncrementalScan::for_table(&self.wrapped, mode, start_exclusive, end_inclusive)
    }

    /// Plan a current-state audit read for [`Self::new_read`].
    pub fn new_scan(&self) -> AuditLogScan<'_> {
        self.wrapped.new_read_builder().new_audit_scan()
    }

    /// Creates an audit reader using the table's configured fields and options.
    pub fn new_read(&self) -> crate::Result<AuditLogRead<'_>> {
        AuditLogRead::new(
            self.wrapped
                .new_read_builder()
                .with_read_type(self.fields()?)
                .new_read()?,
        )
    }

    pub fn to_arrow(&self, plan: &IncrementalPlan) -> crate::Result<ArrowRecordBatchStream> {
        plan.validate()?;
        let read = self.wrapped.new_read_builder().new_read()?;
        read.to_audit_log_arrow(plan)
    }
}
