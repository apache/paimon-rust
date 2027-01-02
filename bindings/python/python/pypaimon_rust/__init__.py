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

from enum import Enum as _Enum

from .pypaimon_rust import *
from .pypaimon_rust import _TABLE_TYPES
from .pypaimon_rust import datafusion as datafusion
from . import reading as _reading
from .reading import ReadContext as ReadContext, ScanContext as ScanContext
from .row_input import PositionalRow as PositionalRow, UpdateRow as UpdateRow
from .search import SearchTaskExecutor as SearchTaskExecutor, VectorSearchSplit as VectorSearchSplit
from .uri_reader import UriReader as UriReader, UriReaderFactory as UriReaderFactory


class _TableType(_Enum):
    @classmethod
    def _missing_(cls, value):
        # Match the ASCII case-insensitive type option accepted by Rust.
        if isinstance(value, str) and value.isascii():
            return cls._value2member_map_.get(value.lower())


TableType = _TableType(
    "TableType",
    {value.upper().replace("-", "_"): value for value in _TABLE_TYPES},
    module=__name__,
)

# Preserve the original import paths for the Python stream protocols too.
datafusion.UriReader = UriReader
datafusion.UriReaderFactory = UriReaderFactory

# Keep the native reader as the single public type across all conversions.
TableRead.__getattr__ = _reading.reader_method
TableRead.__dir__ = _reading.reader_dir
TableRead.to_iterator = _reading.to_iterator
TableRead.to_pandas = _reading.to_pandas
TableRead.to_duckdb = _reading.to_duckdb
