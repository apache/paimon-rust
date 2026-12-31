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

use pyo3::prelude::*;

mod arrow_input;
mod batch_shuffle;
mod bitmap;
mod blob;
mod blob_batch;
mod blob_uri_reader;
mod catalog;
mod catalog_version;
mod changelog;
mod commit_callback;
mod compact;
mod consumer;
mod context;
mod error;
mod evolution;
mod file_io;
mod full_text_search;
mod global_index_result;
mod hybrid_search;
mod index_build;
mod manifest;
mod merge_execution;
mod merge_into;
mod merge_plan;
mod merge_types;
mod oss_cpp;
mod output_projection;
mod predicate;
mod read;
mod row_input;
mod rows;
mod schema;
mod search_plan;
mod search_state;
mod search_task;
mod shard_update;
mod system_table;
mod table;
mod udf;
mod update_assignment;
mod variant;
mod vector_search;
mod video;
mod vindex;
mod window_index;
mod write;
mod write_routing;
// ---- #285: observability ----
mod partition;
mod paths;
mod snapshot;
mod tag;
mod temporal;
mod temporal_interpolation;

#[pymodule]
fn pypaimon_rust(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    error::register_module(py, m)?;
    register_native_classes(m)?;
    context::register_module(py, m)?;
    m.add_class::<temporal::TemporalGroups>()?;
    m.add_class::<temporal::TemporalWindows>()?;
    m.add_class::<temporal::TemporalGather>()?;
    m.add_function(wrap_pyfunction!(temporal::temporal_match, m)?)?;
    m.add_function(wrap_pyfunction!(
        temporal_interpolation::temporal_interpolate,
        m
    )?)?;
    variant::register_module(py, m)?;
    evolution::register_module(m)?;
    video::register_module(m)?;
    Ok(())
}

fn register_native_classes(m: &Bound<'_, PyModule>) -> PyResult<()> {
    catalog::register(m)?;
    m.add_class::<catalog_version::PyInstant>()?;
    m.add_class::<catalog_version::PyGetTagResponse>()?;
    m.add_class::<catalog_version::PyTableSnapshot>()?;
    m.add(
        "_TABLE_TYPES",
        paimon::spec::TableType::ALL.map(|kind| kind.as_str()),
    )?;
    m.add_class::<table::PyTable>()?;
    m.add_class::<paths::PyFileStorePathFactory>()?;
    m.add_class::<file_io::PyFileIO>()?;
    m.add_class::<file_io::PyFileStatus>()?;
    m.add_class::<file_io::PyPresignedBlob>()?;
    m.add_class::<read::PyIndexedLookup>()?;
    m.add_class::<blob_batch::PyBlobBatchReader>()?;
    m.add_class::<manifest::PyManifestFile>()?;
    m.add_class::<manifest::PyIndexManifestEntry>()?;
    m.add_class::<system_table::PySystemRead>()?;
    m.add_class::<index_build::PyGlobalIndexBuildBuilder>()?;
    m.add_class::<index_build::PyGlobalIndexBuildPlan>()?;
    m.add_class::<index_build::PyGlobalIndexBuildShard>()?;
    m.add_class::<index_build::PyGlobalIndexDropBuilder>()?;
    m.add_class::<full_text_search::PyFullTextSearchBuilder>()?;
    m.add_class::<full_text_search::PyFullTextScan>()?;
    m.add_class::<full_text_search::PyFullTextScanPlan>()?;
    m.add_class::<full_text_search::PyFullTextRead>()?;
    m.add_class::<hybrid_search::PyHybridSearchBuilder>()?;
    m.add_class::<hybrid_search::PyHybridSearchRoute>()?;
    m.add_class::<hybrid_search::PyHybridSearchRouteBuilder>()?;
    m.add_class::<hybrid_search::PyHybridSearchRouteResult>()?;
    m.add_class::<hybrid_search::PyHybridSearchWeightedResult>()?;
    m.add_class::<hybrid_search::PyHybridSearchRanker>()?;
    m.add_class::<vector_search::PyVectorSearchBuilder>()?;
    m.add_class::<vindex::PyScoredRowIds>()?;
    m.add_class::<vindex::PyVindexVectorGlobalIndexReader>()?;
    m.add_class::<vector_search::PyBatchVectorSearchBuilder>()?;
    m.add_class::<search_task::PySearchTask>()?;
    m.add_class::<search_task::PySearchTaskResult>()?;
    m.add_class::<vector_search::PyVectorScan>()?;
    m.add_class::<vector_search::PyVectorScanPlan>()?;
    m.add_class::<search_plan::PyIndexFileMeta>()?;
    m.add_class::<search_plan::PyGlobalIndexMeta>()?;
    m.add_class::<search_plan::PyDeletionVectorMeta>()?;
    m.add_class::<search_plan::PyIndexVectorSearchSplit>()?;
    m.add_class::<search_plan::PyRawVectorSearchSplit>()?;
    m.add_class::<search_plan::PyPrimaryKeyVectorSearchSplit>()?;
    m.add_class::<search_plan::PyIndexFullTextSearchSplit>()?;
    m.add_class::<search_plan::PyRawFullTextSearchSplit>()?;
    m.add_class::<search_plan::PyPrimaryKeyFullTextSearchSplit>()?;
    m.add_class::<vector_search::PyVectorRead>()?;
    m.add_class::<vector_search::PyBatchVectorRead>()?;
    m.add_class::<bitmap::PyBitmap>()?;
    m.add_class::<global_index_result::PyGlobalIndexResult>()?;
    m.add_class::<global_index_result::PyGlobalIndexResultReadBuilder>()?;
    m.add_class::<read::PyReadBuilder>()?;
    m.add_class::<read::PyTableScan>()?;
    m.add_class::<read::PyStreamTableScan>()?;
    m.add_class::<read::PyPlan>()?;
    m.add_class::<read::PyRangeGroup>()?;
    m.add_class::<read::plan_summary::PyPlanSummary>()?;
    m.add_class::<read::PyRowIdPlan>()?;
    m.add_class::<read::PyRowIdReadIndex>()?;
    m.add_class::<read::PyFileScanPlan>()?;
    m.add_class::<read::PyScanStats>()?;
    m.add_class::<read::PyTableRead>()?;
    m.add_class::<read::PyRecordBatchReader>()?;
    m.add_class::<read::PySplit>()?;
    m.add_class::<read::PyTableQueryAuthResult>()?;
    m.add_class::<read::PySplitFile>()?;
    m.add_class::<schema::PyTableSchema>()?;
    m.add_class::<table::PySchemaManager>()?;
    m.add_class::<table::metadata::PyTagManager>()?;
    m.add_class::<table::metadata::PySnapshotManager>()?;
    m.add_class::<table::metadata::PySnapshotCommit>()?;
    m.add_class::<table::metadata::PyBranchManager>()?;
    m.add_class::<schema::PyDataField>()?;
    m.add_class::<write::PyBatchWriteBuilder>()?;
    m.add_class::<changelog::PyChangelogManager>()?;
    m.add_class::<consumer::PyConsumer>()?;
    m.add_class::<consumer::PyConsumerManager>()?;
    m.add_class::<compact::PyCompactBuilder>()?;
    m.add_class::<write::PyPostponeFixedBucketWriteBuilder>()?;
    m.add_class::<write_routing::PyBucketRouter>()?;
    m.add_class::<write_routing::PyDynamicBucketAssignerRouter>()?;
    m.add_class::<write_routing::PyDynamicBucketAssigner>()?;
    m.add_class::<write_routing::PyPostponeBucketPlanner>()?;
    m.add_class::<write::PyStreamWriteBuilder>()?;
    m.add_class::<write::PyBatchTableWrite>()?;
    m.add_class::<write::PyBatchTableUpdate>()?;
    m.add_class::<write::PyTableUpdateByRowId>()?;
    m.add_class::<merge_execution::PyMergeBatchExecution>()?;
    m.add_class::<merge_plan::PyMergeActions>()?;
    m.add_class::<merge_plan::PyMergePlan>()?;
    m.add_class::<merge_plan::PyMergeProjection>()?;
    m.add_class::<merge_types::PyMergeAssignment>()?;
    m.add_class::<merge_types::PyWhenMatched>()?;
    m.add_class::<merge_types::PyWhenNotMatched>()?;
    m.add_class::<shard_update::PyShardTableUpdator>()?;
    m.add_class::<write::PyStreamTableUpdate>()?;
    m.add_class::<write::PyStreamTableWrite>()?;
    m.add_class::<write::PyRowIdRewriteGroup>()?;
    m.add_class::<write::PyRowIdRewritePlan>()?;
    m.add_class::<write::PyBatchTableCommit>()?;
    m.add_class::<write::PyStreamTableCommit>()?;
    m.add_class::<write::PyCommitMessage>()?;
    m.add_class::<write::PyWrittenFile>()?;
    m.add_class::<write::PyDataIncrement>()?;
    m.add_class::<write::PyCompactIncrement>()?;
    m.add_class::<write::PyTwoPhaseCommitMessage>()?;
    m.add_class::<commit_callback::PyCommitCallbackContext>()?;
    m.add_class::<commit_callback::PyManifestEntry>()?;
    m.add_class::<commit_callback::PyDataFileMeta>()?;
    m.add_class::<commit_callback::PyBinaryTableStats>()?;
    m.add_class::<snapshot::PySnapshot>()?;
    m.add_class::<tag::PyTag>()?;
    m.add_class::<partition::PyPartitionEntry>()?;
    m.add_class::<partition::PyPartitionStat>()?;
    Ok(())
}
