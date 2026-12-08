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

//! Validate R-tree manifest footers before file pruning or overlap checks.
use crate::rtree::{Metadata, RTreeFileMeta};
use crate::spec::IndexFileMeta;
use crate::{Error, Result};

pub(super) fn file_metadata(file: &IndexFileMeta) -> Result<(RTreeFileMeta, Metadata)> {
    let invalid = || Error::DataInvalid {
        message: format!("Invalid R-tree manifest for {}", file.file_name),
        source: None,
    };
    let shard = file.global_index_meta.as_ref().ok_or_else(invalid)?;
    let rows = shard
        .row_range_end
        .checked_sub(shard.row_range_start)
        .and_then(|n| n.checked_add(1))
        .filter(|n| *n > 0 && shard.row_range_start >= 0)
        .ok_or_else(invalid)? as u64;
    if shard
        .extra_field_ids
        .as_ref()
        .is_some_and(|ids| !ids.is_empty())
    {
        return Err(invalid());
    }
    let footer = shard
        .index_meta
        .as_deref()
        .ok_or_else(invalid)?
        .try_into()
        .map_err(|_| invalid())?;
    let parsed = Metadata::from_footer(&footer, rows).map_err(|e| Error::DataInvalid {
        message: format!("Invalid R-tree footer for {}", file.file_name),
        source: Some(Box::new(e)),
    })?;
    let file_size = u64::try_from(file.file_size).map_err(|_| invalid())?;
    if file_size != parsed.file_size().map_err(|_| invalid())?
        || (file.row_count >= 0 && file.row_count as u64 != parsed.row_count())
    {
        return Err(invalid());
    }
    Ok((
        RTreeFileMeta {
            name: file.file_name.clone(),
            file_size,
            row_count: parsed.row_count(),
            footer,
        },
        parsed,
    ))
}
