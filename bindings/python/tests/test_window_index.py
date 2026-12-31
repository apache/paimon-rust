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

from pypaimon_rust.data import WindowIndex, WindowSelection


def test_absolute_anchors_and_repeated_offsets():
    ids = pa.array([9, 3, 8, 2]).slice(1)
    index = WindowIndex(ids, pa.array([5, 0, 2]).slice(1))
    selection = index.select([1, 2, 1], [-1, 0, 1, -1])
    assert isinstance(selection, WindowSelection)
    assert selection.row_ids.equals(pa.array([3, 8, 2]))
    assert selection.indices.equals(pa.array(
        [[0, 1, 1, 0], [2, 2, 2, 2], [0, 1, 1, 0]], type=pa.list_(pa.int64(), 4)))
    assert selection.is_pad.equals(pa.array([
        [False, False, True, False], [True, False, True, True], [False, False, True, False],
    ], type=pa.list_(pa.bool_(), 4)))

    constant = index.select([1, 2], [-1, 1], padding="constant")
    assert constant.row_ids.to_pylist() == [3]
    assert constant.indices.to_pylist() == [[0, None], [None, None]]
    assert constant.is_pad.to_pylist() == [[False, True], [True, True]]
    assert selection.row_ids.to_pylist() == [3, 8, 2]


def test_reuse_shared_ids_and_skip_constant_padding_reads():
    index = WindowIndex(pa.array([4, 7, 4]), pa.array([0, 2]))
    batch = index.select([2, 0, 1], [0], padding="edge")
    assert batch.row_ids.to_pylist() == [4, 7]
    assert batch.indices.to_pylist() == [[0], [0], [1]]
    padded = index.select([2, 0], [-(1 << 63), (1 << 63) - 1], padding="constant")
    assert len(padded.row_ids) == 0
    assert padded.indices.to_pylist() == [[None, None], [None, None]]
    assert padded.is_pad.to_pylist() == [[True, True], [True, True]]


def test_empty_index_and_invalid_inputs():
    empty = pa.array([], type=pa.int64())
    index = WindowIndex(empty, empty)
    batch = index.select([], [0, 1])
    assert len(batch.row_ids) == len(batch.indices) == len(batch.is_pad) == 0
    assert batch.indices.type == pa.list_(pa.int64(), 2)
    assert batch.is_pad.type == pa.list_(pa.bool_(), 2)
    with pytest.raises(IndexError):
        index.select([0], [0])

    ids = pa.array([3, 5, 7])
    for starts in ([], [1], [0, 0], [0, 2, 1], [0, 3], [0, None]):
        with pytest.raises(ValueError):
            WindowIndex(ids, pa.array(starts, type=pa.int64()))
    with pytest.raises(ValueError):
        WindowIndex(pa.array([1, None]), pa.array([0]))
    index = WindowIndex(ids, pa.array([0]))
    for anchor in (-1, 3):
        with pytest.raises(IndexError):
            index.select([anchor], [0])
    with pytest.raises(ValueError, match="offset"):
        index.select([0], [])
    with pytest.raises(ValueError, match="padding"):
        index.select([0], [0], padding="unknown")
