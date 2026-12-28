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

from pypaimon_rust.data import iter_rows


def test_iter_rows():
    array = pa.array([None, [[("k", 2)]], None], pa.list_(pa.map_(pa.string(), pa.int64())))
    batch = pa.record_batch([array, pa.array([None, b"abc", b""]), pa.array([0, 1, None])], names=["x", "x", "v"])
    assert list(iter_rows(batch.slice(1))) == [([[{"key": "k", "value": 2}]], b"abc", 1), (None, b"", None)]
    assert list(iter_rows(batch.select([]))) == [(), (), ()]
