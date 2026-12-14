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

//! Java-compatible packed R-tree for planar GEOMETRY WKB.
//!
//! Table builds use `Table::new_global_index_build_builder` with index type `rtree`.
//! Use `PredicateBuilder::bbox_intersects` for inclusive XY envelope intersection.

mod bounds;
mod cache;
mod format;
mod options;
mod reader;
mod sort;
mod writer;

pub(crate) use cache::PageLoads;
pub(crate) use format::Metadata;

pub use bounds::BoundingBox;
pub use cache::RTreePageCache;
pub use format::RTreeFileMeta;
pub use reader::{RTreeFileSource, RTreeIndexReader};
pub use writer::{RTreeIndexWriter, RTreeOutput};

use std::io;

/// File layout and external sort budget for a single R-tree build shard.
#[derive(Clone, Debug)]
pub struct RTreeIndexOptions {
    pub block_size: usize,
    pub write_buffer_size: usize,
}

impl Default for RTreeIndexOptions {
    fn default() -> Self {
        Self {
            block_size: 64 << 10,
            write_buffer_size: 256 << 20,
        }
    }
}

impl RTreeIndexOptions {
    pub(crate) fn from_options(
        options: &std::collections::HashMap<String, String>,
    ) -> crate::Result<Self> {
        let result = Self {
            block_size: self::options::memory_size(
                options,
                "rtree-index.block-size",
                Self::default().block_size,
            )?,
            write_buffer_size: crate::spec::CoreOptions::new(options).write_buffer_size()?,
        };
        result
            .page_size()
            .map_err(|e| crate::Error::ConfigInvalid {
                message: e.to_string(),
            })?;
        Ok(result)
    }

    fn page_size(&self) -> io::Result<usize> {
        if !(format::page_bytes(2)..=i32::MAX as usize).contains(&self.block_size) {
            return Err(invalid(
                "rtree-index.block-size must be in [92 B, i32::MAX B]",
            ));
        }
        Ok((self.block_size - format::PAGE_OVERHEAD) / format::ENTRY_SIZE)
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests;
