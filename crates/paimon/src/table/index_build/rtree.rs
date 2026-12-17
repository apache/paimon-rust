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

//! Build immutable spatial files from the same snapshot-pinned DE stream as other scalar indexes.
use super::{error, IndexPayload};
use crate::io::{FileWrite, OutputFile};
use crate::rtree::{RTreeIndexOptions, RTreeIndexWriter, RTreeOutput};
use crate::table::{ArrowRecordBatchStream, RowRange};
use crate::{Error, Result};
use arrow_array::{BinaryArray, Int64Array};
use futures::TryStreamExt;
use std::io;

#[async_trait::async_trait]
impl RTreeOutput for OutputFile {
    async fn create(&mut self) -> io::Result<(String, Box<dyn FileWrite>)> {
        let writer = self.writer().await.map_err(io::Error::other)?;
        Ok((self.location().to_owned(), writer))
    }
}

pub(in crate::table) async fn write_payload(
    mut batches: ArrowRecordBatchStream,
    output: OutputFile,
    range: RowRange,
    options: &RTreeIndexOptions,
) -> Result<Option<IndexPayload>> {
    let mut writer = RTreeIndexWriter::new(output, options.clone()).map_err(error)?;
    let mut next = 0;
    while let Some(batch) = batches.try_next().await? {
        // The build projection is [geometry, _ROW_ID]. Geometry uses GeoArrow WKB binary storage.
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| Error::DataInvalid {
                message: "R-tree build requires binary WKB values".into(),
                source: None,
            })?;
        let ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::DataInvalid {
                message: "R-tree build requires Int64 _ROW_ID".into(),
                source: None,
            })?;
        for (wkb, id) in values.iter().zip(ids.iter()) {
            if id.and_then(|id| id.checked_sub(range.from())) != Some(next) {
                return Err(Error::DataInvalid {
                    message: format!(
                        "Non-contiguous row IDs in R-tree shard starting at {}",
                        range.from()
                    ),
                    source: None,
                });
            }
            writer.write(wkb, next as u64).await.map_err(error)?;
            next += 1;
        }
    }
    if next != super::row_count(&range)? {
        return Err(Error::DataInvalid {
            message: format!("R-tree shard has {next} rows in range {range:?}"),
            source: None,
        });
    }
    Ok(writer
        .finish()
        .await
        .map_err(error)?
        .map(|file| IndexPayload {
            row_count: next,
            index_meta: file.footer.to_vec(),
        }))
}
