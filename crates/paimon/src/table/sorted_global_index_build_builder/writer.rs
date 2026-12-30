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

//! Adapt a captured DE shard to the shared native index writer.
use super::extraction::build_read_splits_for_shard;
use super::planning::SortedGlobalIndexShard;
use super::{IndexBuildRead, ShardWriteOptions, SortedGlobalIndexBuildBuilder};
use crate::spec::{
    DataEvolutionIndexSourceMeta, DataField, GlobalIndexMeta, IndexFileMeta, ROW_ID_FIELD_NAME,
};
use crate::table::index_build::{rtree, scalar, IndexFileWriter};
use crate::table::index_file_path::{new_global_index_file_name, IndexFileLocation};
use crate::table::RowRange;
use crate::Result;

impl SortedGlobalIndexBuildBuilder<'_> {
    pub(super) async fn build_index_files(
        &self,
        read: &IndexBuildRead,
        shard: &SortedGlobalIndexShard,
        fields: &[&DataField],
        options: &ShardWriteOptions,
    ) -> Result<Vec<IndexFileMeta>> {
        let splits = build_read_splits_for_shard(shard)?;
        let mut projection = fields.iter().map(|f| f.name()).collect::<Vec<_>>();
        projection.push(ROW_ID_FIELD_NAME);
        let kind = match options {
            ShardWriteOptions::RTree(_) => "rtree",
            ShardWriteOptions::Scalar(options) => options.index_type(),
        };
        let mut builder = self.table.new_read_builder();
        builder.with_projection(&projection)?;
        let mut source = builder.new_read()?;
        if splits.len() > 1 && matches!(kind, "btree" | "bitmap") {
            let core = self.table.schema().core_options();
            if core.file_format() == "parquet" {
                // Splits cover disjoint row IDs. Read them within the scan budget,
                // but feed the sorter in physical row-ID order.
                let workers = splits.len().min(core.parquet_row_group_parallelism()?);
                source = source.with_parallelism(workers)?.with_ordered(true);
            }
        }
        let stream = read.to_arrow(source, splits)?;
        let range = RowRange::new(shard.row_range_start, shard.row_range_end);
        let meta = GlobalIndexMeta {
            row_range_start: range.from(),
            row_range_end: range.to(),
            index_field_id: fields[0].id(),
            extra_field_ids: (fields.len() > 1)
                .then(|| fields.iter().skip(1).map(|f| f.id()).collect()),
            source_meta: Some(
                DataEvolutionIndexSourceMeta::new_with_schema_id(
                    shard.snapshot_id,
                    self.table.schema().id(),
                )?
                .serialize(),
            ),
            index_meta: None,
        };
        IndexFileWriter::new(
            self.table,
            kind,
            new_global_index_file_name(kind),
            IndexFileLocation::Global {
                table_path: self.table.location().trim_end_matches('/'),
            },
            "",
            meta,
        )
        .await?
        .write(self.table, |output| async move {
            match options {
                ShardWriteOptions::RTree(options) => {
                    rtree::write_payload(stream, output, range, options).await
                }
                ShardWriteOptions::Scalar(options) => {
                    scalar::write_payload(stream, output, fields, range, options)
                        .await
                        .map(Some)
                }
            }
        })
        .await
        .map(|file| vec![file.expect("a scalar shard contains source rows")])
    }
}
