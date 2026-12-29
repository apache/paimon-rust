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

import random

import pyarrow as pa
import pytest

from pypaimon_rust.data import rebatch, shuffle_batches, shuffle_rows


def shuffled(values, size, seed):
    rng = random.Random(seed)
    buffer = list(values[:size])
    for value in values[size:]:
        slot = rng.randrange(size)
        yield buffer[slot]
        buffer[slot] = value
    rng.shuffle(buffer)
    yield from buffer


@pytest.mark.parametrize("seed", [0, -42, 2**100 + 3, "1000003:2"])
@pytest.mark.parametrize("size", [1, 3, 10, 24, 100])
def test_shuffle_uses_the_same_order_for_rows_and_batches(seed, size):
    rows = [{"id": i, "name": None if i % 3 == 0 else str(i),
             "nested": {"values": [i, None]}} for i in range(25)]
    table = pa.Table.from_pylist(rows).replace_schema_metadata({"source": "test"})
    batches = table.slice(1).to_batches(max_chunksize=5)
    batches.insert(0, table.to_batches()[0].slice(0, 0))
    expected = list(shuffled(rows[1:], size, seed))
    for batch_size in [None, 1, 4, 7, 24, 50]:
        actual = list(shuffle_batches(iter(batches), size, seed, batch_size=batch_size))
        if batch_size is None:
            assert all(0 < batch.num_rows <= size for batch in actual)
        else:
            assert [b.num_rows for b in actual] == [
                min(batch_size, len(expected) - i) for i in range(0, len(expected), batch_size)
            ]
        assert all(batch.schema.equals(table.schema, check_metadata=True) for batch in actual)
        assert pa.Table.from_batches(actual).to_pylist() == expected
    assert list(shuffle_rows(iter(rows[1:]), size, seed)) == expected


@pytest.mark.parametrize("shuffle", [shuffle_rows, shuffle_batches])
def test_shuffle_is_bounded_and_propagates_errors(shuffle):
    assert list(shuffle([], 5, 0)) == []
    with pytest.raises(ValueError, match="positive"):
        shuffle([], 0, 0)

    def source():
        for i in range(6):
            consumed.append(i)
            yield pa.record_batch({"id": [i, i, i]}) if shuffle is shuffle_batches else i
        raise RuntimeError("read failed")

    consumed = []
    output = shuffle(source(), 5, 0)
    next(output)
    assert len(consumed) == (4 if shuffle is shuffle_batches else 6)
    with pytest.raises(RuntimeError, match="read failed"):
        list(output)
    assert list(output) == []


@pytest.mark.parametrize("size", [2, 5, 12])
def test_output_sizing_limits_read_ahead(size):
    consumed = []

    def source():
        for i in range(100):
            consumed.append(i)
            yield pa.record_batch({"id": [i]})

    stream = shuffle_batches(source(), 5, 0, batch_size=size)
    assert next(stream).num_rows == size
    assert len(consumed) <= 5 + max(5, size)
    if size == 2:
        before = len(consumed)
        assert next(stream).num_rows == 2
        assert len(consumed) == before


def test_shuffle_rejects_zero_output_size():
    with pytest.raises(ValueError, match="batch_size must be positive"):
        shuffle_batches([], 5, 0, batch_size=0)


def test_shuffle_slices_and_interleaves_variable_width_columns():
    source = pa.record_batch({
        "id": range(18),
        "attributes": pa.array([[("key", i)] if i % 3 else None for i in range(18)],
                               type=pa.map_(pa.string(), pa.int64())),
        "data": pa.array([bytes([i]) * i for i in range(18)], type=pa.large_binary()),
    })
    batches = [source.slice(1, 8), source.slice(9, 8)]
    result = pa.Table.from_batches(shuffle_batches(batches, 3, 42, batch_size=5))
    assert result.to_pylist() == list(shuffled(source.slice(1, 16).to_pylist(), 3, 42))


def test_shuffle_preserves_zero_column_row_counts():
    batch = pa.record_batch({"id": range(11)}).select([])
    assert [b.num_rows for b in shuffle_batches([batch], 3, 1, batch_size=4)] == [4, 4, 3]


def test_shuffle_rejects_schema_changes():
    batches = [pa.record_batch({"id": [1]}), pa.record_batch({"id": ["x"]})]
    with pytest.raises(ValueError, match="schemas"):
        list(shuffle_batches(batches, 3, 1))


def test_rebatch_preserves_order_slices_and_empty_projection():
    batch = pa.record_batch({"v": [["a"], None, [], ["b"], ["c"], ["d"]]})
    for source in [batch, batch.select([])]:
        result = list(rebatch([source.slice(0, 0), source.slice(0, 3), source.slice(3)], 4))
        assert [b.num_rows for b in result] == [4, 2]
        assert pa.Table.from_batches(result).to_pylist() == source.to_pylist()
    assert list(rebatch([], 1)) == []
    with pytest.raises(ValueError, match="batch_size"):
        rebatch([], 0)


def test_rebatch_is_lazy_and_propagates_errors():
    def source():
        yield pa.record_batch({"k": [1, 2, 3, 4]})
        raise RuntimeError("upstream")

    stream = rebatch(source(), 2)
    assert next(stream).column(0).to_pylist() == [1, 2]
    assert next(stream).column(0).to_pylist() == [3, 4]
    with pytest.raises(RuntimeError, match="upstream"):
        next(stream)


def test_rebatch_splits_before_nested_offset_overflow():
    # Large logical offsets without allocating a multi-gigabyte value buffer.
    size = 1 << 30
    lists = pa.ListArray.from_arrays(pa.array([0, size], type=pa.int32()), pa.nulls(size))
    batch = pa.record_batch({"payload": pa.StructArray.from_arrays([lists], names=["items"])})
    result = list(rebatch([batch, batch], 2))
    assert [part.num_rows for part in result] == [1, 1]
    assert all(len(part.column(0).field(0).values) == size for part in result)
