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

import pyarrow as pa
import pytest

from pypaimon_rust import TemporalGather


def test_gather():
    gather = TemporalGather(pa.array([7, 4, 7]), [pa.array([2, -1, 0]), pa.array([1, 2, -1])])
    assert gather.row_ids().to_pylist() == [7, 4]
    assert gather.take_indices().to_pylist() == [0, None, 0]
    assert gather.take_indices(1).to_pylist() == [1, 0, None]
    assert gather.source_positions().to_pylist() == [2, None, 0]
    with pytest.raises(ValueError):
        TemporalGather(pa.array([7]), [pa.array([1])])
    with pytest.raises(ValueError, match="endpoint"):
        gather.take_indices(2)
    with pytest.raises(ValueError, match="endpoint"):
        gather.source_positions(2)
