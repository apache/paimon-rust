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

from pypaimon_rust.data import window_indices


def test_window_groups_and_duplicate_anchors():
    ids = pa.array([9, 3, 8, 2]).slice(1)
    anchors = [(0, 2, 1), (2, 1, 0), (0, 2, 1)]
    rows, plans = window_indices(ids, anchors, [-1, 0, 1], False)
    assert rows == [3, 8, 2]
    assert plans[0] == plans[2] == ([0, 1, 1], [False, False, True])
    assert plans[1] == ([2, 2, 2], [True, False, True])
    rows, plans = window_indices(ids, anchors, [-1, 1], True)
    assert rows == [3]
    assert plans[0] == ([0, None], [False, True])
    assert plans[1] == ([None, None], [True, True])
    with pytest.raises(IndexError):
        window_indices(ids, [(2, 2, 1)], [0], False)
