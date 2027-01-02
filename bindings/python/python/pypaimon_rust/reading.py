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

"""Integration contracts and Python conversions for native scans and readers."""

from collections.abc import Callable, Iterable, Mapping
from types import MethodType
from typing import Any, Protocol, runtime_checkable

from . import GlobalIndexResult, RecordBatchReader, Split, TableRead, TableScan


@runtime_checkable
class ScanContext(Protocol):
    """Rebuild a table-bound scan on a worker. The SDK restores its selectors."""

    def __call__(self) -> TableScan: ...

    def index_result(self, result: Any) -> GlobalIndexResult:
        """Convert a non-native index result for this table."""
        ...


@runtime_checkable
class ReadContext(Protocol):
    """Rebuild a reader on a worker and adapt splits and rows for an integration."""

    reader_methods: Mapping[str, Callable[..., Any]]
    """Extra methods bound to this reader. Each callable receives the reader first."""

    def __call__(self) -> TableRead: ...

    def read_split(self, split: Any) -> Split:
        """Convert one non-native split, preserving its selection."""
        ...

    def rows(self, batches: RecordBatchReader) -> Iterable[Any]:
        """Yield integration-specific rows from the native batch stream."""
        ...


def reader_method(read, name):
    """Bind integration methods only to the reader carrying their context."""
    methods = getattr(read._read_options, "reader_methods", {})
    if name not in methods:
        raise AttributeError(name)
    return MethodType(methods[name], read)


def reader_dir(read):
    return [*object.__dir__(read), *getattr(read._read_options, "reader_methods", ())]


def to_iterator(read, splits, *, parallelism=1):
    """Iterate lazily, retaining the physical row kind for row adapters."""
    context = read._read_options
    if read.limit == 0:
        return
    batches = read._row_batches(splits, parallelism)
    try:
        if context is not None:
            yield from context.rows(batches)
        else:
            from .data import iter_rows
            for batch in batches:
                yield from iter_rows(batch)
    except GeneratorExit:
        batches.close()
        raise
    except BaseException:
        # Keep the original read or row-conversion failure.
        try:
            batches.close()
        except BaseException:
            pass
        raise
    else:
        batches.close()


def to_pandas(read, splits, parallelism=None):
    return read.to_arrow(splits, parallelism=parallelism).to_pandas()


def to_duckdb(read, splits, table_name, connection=None, parallelism=None):
    if connection is None:
        import duckdb
        connection = duckdb.connect()
    connection.register(table_name, read.to_arrow(splits, parallelism=parallelism))
    return connection
