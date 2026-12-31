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

"""Types shared by search plans and custom task executors."""

from collections.abc import Iterable
from typing import Protocol, TypeAlias

from . import (
    IndexVectorSearchSplit, PrimaryKeyVectorSearchSplit, RawVectorSearchSplit,
    SearchTask, SearchTaskResult,
)

__all__ = ["SearchTaskExecutor", "VectorSearchSplit"]

VectorSearchSplit: TypeAlias = IndexVectorSearchSplit | RawVectorSearchSplit | PrimaryKeyVectorSearchSplit


class SearchTaskExecutor(Protocol):
    """Schedule the tasks of one search stage and return their input ordinals and results."""

    def map(self, tasks: list[SearchTask], *, ordered: bool) -> Iterable[tuple[int, SearchTaskResult]]: ...
