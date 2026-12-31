# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from os import PathLike
from typing import Any, Callable, Dict, List, Literal, Optional, Sequence, TypeAlias, Union

import pyarrow

# Compatibility re-exports for clients using the original DataFusion import path.
from . import (
    BatchTableCommit as BatchTableCommit,
    BatchTableUpdate as BatchTableUpdate,
    BatchTableWrite as BatchTableWrite,
    BatchVectorRead as BatchVectorRead,
    BatchVectorSearchBuilder as BatchVectorSearchBuilder,
    BatchWriteBuilder as BatchWriteBuilder,
    BinaryTableStats as BinaryTableStats,
    BucketRouter as BucketRouter,
    CatalogError as CatalogError,
    CommitCallbackContext as CommitCallbackContext,
    CommitMessage as CommitMessage,
    CompactIncrement as CompactIncrement,
    ChangelogManager as ChangelogManager,
    ConsumerManager as ConsumerManager,
    CompactBuilder as CompactBuilder,
    DataField as DataField,
    DataFileMeta as DataFileMeta,
    DataIncrement as DataIncrement,
    DeletionVectorMeta as DeletionVectorMeta,
    DynamicBucketAssigner as DynamicBucketAssigner,
    DynamicBucketAssignerRouter as DynamicBucketAssignerRouter,
    FileScanPlan as FileScanPlan,
    FullTextRead as FullTextRead,
    FullTextScan as FullTextScan,
    FullTextScanPlan as FullTextScanPlan,
    FullTextSearchBuilder as FullTextSearchBuilder,
    GetTagResponse as GetTagResponse,
    GlobalIndexBuildBuilder as GlobalIndexBuildBuilder,
    GlobalIndexBuildPlan as GlobalIndexBuildPlan,
    GlobalIndexBuildShard as GlobalIndexBuildShard,
    GlobalIndexDropBuilder as GlobalIndexDropBuilder,
    GlobalIndexResult as GlobalIndexResult,
    GlobalIndexMeta as GlobalIndexMeta,
    GlobalIndexResultReadBuilder as GlobalIndexResultReadBuilder,
    HybridSearchBuilder as HybridSearchBuilder,
    HybridSearchRanker as HybridSearchRanker,
    HybridSearchRoute as HybridSearchRoute,
    HybridSearchRouteBuilder as HybridSearchRouteBuilder,
    HybridSearchRouteResult as HybridSearchRouteResult,
    HybridSearchWeightedResult as HybridSearchWeightedResult,
    IndexFileMeta as IndexFileMeta,
    IndexFullTextSearchSplit as IndexFullTextSearchSplit,
    IndexVectorSearchSplit as IndexVectorSearchSplit,
    Instant as Instant,
    ManifestEntry as ManifestEntry,
    MergeAssignment as MergeAssignment,
    MergeBatchExecution as MergeBatchExecution,
    MergePlan as MergePlan,
    MergeProjection as MergeProjection,
    PaimonCatalog as PaimonCatalog,
    PartitionStat as PartitionStat,
    Plan as Plan,
    PlanSummary as PlanSummary,
    PostponeBucketPlanner as PostponeBucketPlanner,
    PostponeFixedBucketWriteBuilder as PostponeFixedBucketWriteBuilder,
    PrimaryKeyFullTextSearchSplit as PrimaryKeyFullTextSearchSplit,
    PrimaryKeyVectorSearchSplit as PrimaryKeyVectorSearchSplit,
    RawFullTextSearchSplit as RawFullTextSearchSplit,
    RawVectorSearchSplit as RawVectorSearchSplit,
    ReadBuilder as ReadBuilder,
    RecordBatchReader as RecordBatchReader,
    RowIdPlan as RowIdPlan,
    RowIdReadIndex as RowIdReadIndex,
    ScanStats as ScanStats,
    ScoredRowIds as ScoredRowIds,
    ShardTableUpdator as ShardTableUpdator,
    Snapshot as Snapshot,
    Split as Split,
    SplitFile as SplitFile,
    StreamTableCommit as StreamTableCommit,
    StreamTableScan as StreamTableScan,
    StreamTableUpdate as StreamTableUpdate,
    StreamTableWrite as StreamTableWrite,
    StreamWriteBuilder as StreamWriteBuilder,
    SystemRead as SystemRead,
    Table as Table,
    TableRead as TableRead,
    TableQueryAuthResult as TableQueryAuthResult,
    TableScan as TableScan,
    TableSchema as TableSchema,
    TableSnapshot as TableSnapshot,
    TableUpdateByRowId as TableUpdateByRowId,
    Tag as Tag,
    TwoPhaseCommitMessage as TwoPhaseCommitMessage,
    UriReader as UriReader,
    UriReaderFactory as UriReaderFactory,
    VectorRead as VectorRead,
    VectorScan as VectorScan,
    VectorScanPlan as VectorScanPlan,
    VectorSearchBuilder as VectorSearchBuilder,
    VindexVectorGlobalIndexReader as VindexVectorGlobalIndexReader,
    WhenMatched as WhenMatched,
    WhenNotMatched as WhenNotMatched,
    WrittenFile as WrittenFile,
)

ArrowTypeLike: TypeAlias = Union[pyarrow.DataType, pyarrow.Field, str]
InputFieldsLike: TypeAlias = Union[ArrowTypeLike, Sequence[ArrowTypeLike]]
VolatilityLike: TypeAlias = Union[str, Any]

class PythonScalarUDF:
    def __init__(
        self,
        name: str,
        func: Callable[..., pyarrow.Array],
        input_fields: InputFieldsLike,
        return_field: ArrowTypeLike,
        volatility: VolatilityLike,
    ) -> None: ...
    @staticmethod
    def udf(
        func: Callable[..., pyarrow.Array],
        input_fields: InputFieldsLike,
        return_field: ArrowTypeLike,
        volatility: VolatilityLike,
        name: Optional[str] = None,
    ) -> "PythonScalarUDF": ...
    @property
    def name(self) -> str: ...

def udf(
    func: Callable[..., pyarrow.Array],
    input_fields: InputFieldsLike,
    return_field: ArrowTypeLike,
    volatility: VolatilityLike,
    name: Optional[str] = None,
) -> PythonScalarUDF:
    """
    Create a scalar UDF.

    This mirrors DataFusion Python's function-style API:
    ``udf(func, input_fields, return_field, volatility, name)``.
    ``input_fields`` and ``return_field`` accept PyArrow DataType or Field
    values. String type names remain accepted for compatibility.
    """
    ...

class SQLOptions:
    def __init__(self) -> None: ...
    def with_allow_ddl(self, allow: bool = True) -> "SQLOptions": ...
    def with_allow_dml(self, allow: bool = True) -> "SQLOptions": ...
    def with_allow_statements(self, allow: bool = True) -> "SQLOptions": ...

class SQLContext:
    def __init__(
        self,
        *,
        memory_pool_type: Optional[Literal["fair", "greedy"]] = None,
        memory_pool_bytes: Optional[int] = None,
        temp_directory: Optional[Union[str, PathLike[str]]] = None,
        max_temp_directory_size_bytes: Optional[int] = None,
    ) -> None: ...
    def register_catalog(
        self,
        catalog_name: str,
        catalog_options: Dict[str, str],
        default_database: Optional[str] = None,
    ) -> None:
        """Register a Paimon catalog. ``default_database``: omitted or ``None`` uses
        ``"default"``; ``""`` skips default-database init; a name uses that database."""
        ...
    def set_current_catalog(self, catalog_name: str) -> None: ...
    def set_current_database(self, database_name: str) -> None: ...
    @property
    def table_options(self) -> Dict[str, str]:
        """A copy of session overrides set by SET 'paimon.key' = 'value'."""
        ...
    @property
    def current_namespace(self) -> Tuple[str, str]: ...
    def register_table(self, name: str, table: Table) -> None:
        """Register an existing table, retaining its FileIO and captured read view."""
        ...
    def register_batch(self, name: str, batch: pyarrow.RecordBatch) -> None: ...
    def register_udf(self, udf: PythonScalarUDF) -> None: ...
    def sql(self, sql: str) -> List[pyarrow.RecordBatch]: ...
    def sql_with_options(
        self, sql: str, options: SQLOptions
    ) -> List[pyarrow.RecordBatch]: ...
    def sql_stream(self, sql: str) -> RecordBatchReader:
        """Stream PyArrow batches; close the reader when stopping early."""
        ...
    def sql_stream_with_options(
        self, sql: str, options: SQLOptions
    ) -> RecordBatchReader:
        """Stream results with SQLOptions restrictions."""
        ...
