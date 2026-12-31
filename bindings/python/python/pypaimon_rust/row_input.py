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

"""Row inputs for writing and incremental updates by row ID."""

from collections.abc import Callable
from typing import Any, Protocol, TypeAlias

from .uri_reader import UriReaderFactory

__all__ = ["PositionalRow", "UpdateRow", "BlobRowEncoder"]


class PositionalRow(Protocol):
    """Read selected fields by position.

    Projected rows expose field names through the name attribute of each
    item in row.fields. Otherwise the row must implement len() and follow
    the full table schema order.
    """

    def get_field(self, pos: int, /) -> Any: ...


UpdateRow: TypeAlias = dict[str, Any] | PositionalRow
BlobRowEncoder: TypeAlias = Callable[[list[dict[str, Any]]], UriReaderFactory | None]
