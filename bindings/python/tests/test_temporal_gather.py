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


def test_temporal_payload_batches():
    from pypaimon_rust import TemporalWindows

    ids = pa.array([7, 9])
    values = pa.table({"a": pa.chunked_array([[1], [5]]), "b": [2.0, 8.0]})
    single = TemporalGather(ids, [pa.array([0, 1, -1, 0])])
    assert single.take(values).to_pydict() == {"a": [1, 5, None, 1], "b": [2., 8., None, 2.]}
    with pytest.raises(ValueError, match="payload"):
        single.take(values.slice(0, 1))
    empty = TemporalGather(ids, [pa.array([-1])])
    assert empty.take(values.slice(0, 0)).to_pydict() == {"a": [None], "b": [None]}

    pair = TemporalGather(ids, [pa.array([0, -1]), pa.array([1, -1])])
    result = pair.interpolate(values, pa.array([10, 20]), pa.array([15, 30]))
    assert result.to_pydict() == {"a": [3., None], "b": [5., None]}
    windows = TemporalWindows(pa.array([0, 1]), pa.array([2, 2]), 2)
    batch = windows.aggregate_batch(values, [("x", "b", "mean"), ("y", "a", "first"), ("z", "b", "last")])
    assert batch.to_pydict() == {"x": [5., 8.], "y": [1, 5], "z": [8., 8.]}


@pytest.mark.skipif(not hasattr(pa, "uuid"), reason="PyArrow UUID extension required")
def test_asof_retains_extension_metadata():
    ids = pa.array([42])
    values = pa.table({"id": pa.array([b"x" * 16], type=pa.uuid())})
    result = TemporalGather(ids, [pa.array([0, -1])]).take(values)
    assert result.column(0).type == pa.uuid()
    assert result.column(0).null_count == 1
