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

use crate::spec::{DataField, IndexManifestEntry};
pub(super) use crate::table::global_index_build_common::vector::{
    find_index_field, validate_vector_field,
};
use crate::table::global_index_build_common::vector::{find_metric_conflict, vector_field_id};
use crate::table::Table;
use crate::vindex::pkvector::metric::VectorSearchMetric;
use crate::{Error, Result};

// A mixed-metric index would fail on the first search after commit.
pub(super) async fn validate_incremental_metric<'a>(
    table: &Table,
    options: &crate::vindex::VindexVectorIndexOptions,
    field: &DataField,
    entries: impl Iterator<Item = &'a IndexManifestEntry>,
) -> Result<()> {
    let metric = VectorSearchMetric::parse(&options.native_options["metric"])?;
    let shards = entries
        .filter(|entry| vector_field_id(entry) == Some(field.id()))
        .collect::<Vec<_>>();
    if let Some(entry) = find_metric_conflict(table, &shards, Some(metric)).await? {
        return Err(Error::ConfigInvalid {
            message: format!(
                "Cannot change the metric of an existing {} index on {}",
                entry.index_file.index_type,
                field.name()
            ),
        });
    }
    Ok(())
}

pub(super) use crate::table::index_build::vector_validation::*;
