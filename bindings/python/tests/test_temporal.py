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

import bisect
import random
import struct
from fractions import Fraction

import pyarrow as pa
import pytest
from pypaimon_rust import TemporalIndex, TemporalWindows, temporal_interpolate


def test_interpolate_gathered_columns():
    times = [pa.array([t, t, t]) for t in (2 ** 60, 2 ** 60 + 2, 2 ** 60 + 1)]
    x = pa.array([-(2 ** 63), None, 10])
    y = pa.array([2 ** 63 - 1, 2, 20])
    assert temporal_interpolate(*times, x, y).to_pylist() == [-0.5, None, 15.0]
    ty = pa.list_(pa.float32(), 2)
    left = pa.array([[1, 2], None, [4, None]], type=ty)
    right = pa.array([[2, 3], [2, 4], [0, 4]], type=ty)
    result = temporal_interpolate(*times, left, right)
    assert result.type == ty
    assert result.to_pylist() == [[1.5, 2.5], None, [2.0, None]]
    with pytest.raises(ValueError):
        temporal_interpolate(*times, x, y.slice(0, 1))


def test_interpolate_wide_span_floats():
    span = 2 ** 53 + 1
    before = pa.array([0, 0])
    after = pa.array([span, -span])
    targets = pa.array([2 ** 52, -(2 ** 52)])
    left = pa.array([-(2.0 ** 54)] * 2)
    right = pa.array([2.0 ** 54] * 2)
    assert temporal_interpolate(before, after, targets, left, right).to_pylist() == [-1.0, -1.0]


@pytest.mark.parametrize("dtype", [pa.int64(), pa.float64()])
def test_interpolate_list_rows(dtype):
    before = pa.array([0, 0, 0])
    after = pa.array([4, 4, 4])
    targets = pa.array([1, None, 3])
    ty = pa.list_(dtype, 2)
    left = pa.array([[0, 4], [0, 4], [None, 4]], type=ty)
    right = pa.array([[4, 12], [4, 12], [4, 12]], type=ty)
    result = temporal_interpolate(before, after, targets, left, right)
    assert result.to_pylist() == [[1.0, 6.0], [None, None], [None, 10.0]]


def groups(n):
    return pa.record_batch({"g": pa.array([0] * n, type=pa.int32())})


def call(times, targets, mode="nearest", dtype=pa.int64(), **kwargs):
    row_ids = pa.array(range(len(times)), type=pa.int64())
    index = TemporalIndex(groups(len(times)), pa.array(times, type=dtype), row_ids)
    return index.match_indices(groups(len(targets)), pa.array(targets, type=dtype), mode, **kwargs).to_pydict()


@pytest.mark.parametrize("mode", ["nearest", "backward", "forward", "interpolate", "window"])
@pytest.mark.parametrize("dtype, step", [(pa.int64(), 1), (pa.float32(), 0.25), (pa.float64(), 0.125)])
def test_random_matching(mode, dtype, step):
    rng = random.Random(42)
    for _ in range(30):
        times = sorted(step * rng.randrange(-20, 20) for _ in range(40))
        targets = [step * rng.randrange(-30, 30) for _ in range(50)]
        for exact in (False, True):
            for tolerance in (None, 0, 3 * step):
                actual = call(times, targets, mode, dtype=dtype, exact=exact, tolerance=tolerance,
                              preceding=3 * step, following=5 * step)
                for i, target in enumerate(targets):
                    left, right = bisect.bisect_left(times, target), bisect.bisect_right(times, target)
                    if mode == "window":
                        expected = (bisect.bisect_left(times, target - 3 * step),
                                    bisect.bisect_right(times, target + 5 * step))
                        if expected[0] == expected[1]:
                            expected = (0, 0)
                    elif mode == "interpolate":
                        if left < right:
                            expected = (right - 1, right - 1)
                        elif left == 0 or left == len(times):
                            expected = (-1, -1)
                        elif tolerance is not None and max(target-times[left-1], times[left]-target) > tolerance:
                            expected = (-1, -1)
                        else:
                            expected = (left - 1, left)
                    else:
                        candidates = [(j, value) for j, value in enumerate(times)
                                      if (exact or value != target)
                                      and (mode != "backward" or value <= target)
                                      and (mode != "forward" or value >= target)
                                      and (tolerance is None or abs(value-target) <= tolerance)]
                        if not candidates:
                            expected = (-1, -1)
                        elif mode == "backward":
                            expected = (candidates[-1][0], -1)
                        elif mode == "forward":
                            expected = (candidates[0][0], -1)
                        else:
                            value = min((value for _, value in candidates), key=lambda v: (abs(v-target), v))
                            indices = [j for j, v in candidates if v == value]
                            expected = (indices[-1] if value <= target else indices[0], -1)
                    assert (actual["first"][i], actual["second"][i]) == expected


@pytest.mark.parametrize("left", [False, True])
@pytest.mark.parametrize("right", [False, True])
def test_window_closure_and_limits(left, right):
    low, high = -(1 << 63), (1 << 63) - 1
    times = [low, -1, 0, 0, 1, high]
    for target in times:
        result = call(times, [target], "window", preceding=high, following=high,
                      closed={(True, True): "both", (True, False): "left",
                              (False, True): "right", (False, False): "neither"}[left, right])
        positions = [i for i, value in enumerate(times)
                     if (value >= target-high if left else value > target-high)
                     and (value <= target+high if right else value < target+high)]
        assert (result["first"][0], result["second"][0]) == (
            (positions[0], positions[-1]+1) if positions else (0, 0))


def test_sliced_arrays_and_group_bounds():
    times = pa.array([999, 1, 3, 0, 2, 999], type=pa.int64()).slice(1, 4)
    targets = pa.array([2, 1, 1], type=pa.int64())
    index = TemporalIndex(pa.record_batch({"g": [0, 0, 1, 1]}), times, pa.array([1, 2, 3, 4]))
    matches = index.match_indices(pa.record_batch({"g": [0, 1, 2]}), targets, "nearest")
    assert matches.column(0).to_pylist() == [0, 2, -1]
    assert call([], [], "nearest") == {"first": [], "second": []}


@pytest.mark.parametrize("unaligned_input", range(3))
def test_unaligned_int64_buffers(unaligned_input):
    values = ([1, 3, 5], [1], [3, 4, 5])
    arrays = [pa.array(items, type=pa.int64()) for items in values]
    items = values[unaligned_input]
    raw = bytearray(8 + 8 * len(items))
    buffer = pa.py_buffer(raw)
    offset = 1 if buffer.address % 8 == 0 else 0
    struct.pack_into("<{}q".format(len(items)), raw, offset, *items)
    buffer = buffer.slice(offset, 8 * len(items))
    assert buffer.address % 8 != 0
    arrays[unaligned_input] = pa.Array.from_buffers(
        pa.int64(), len(items), [None, buffer])
    arrays[unaligned_input].validate(full=True)

    index = TemporalIndex(groups(3), arrays[0], arrays[2])
    result = index.match_indices(groups(1), arrays[1], "nearest").to_pydict()
    assert result == {"first": [0], "second": [-1]}


@pytest.mark.parametrize("kwargs", [dict(tolerance=-1), dict(preceding=-1), dict(mode="invalid"),
                                    dict(closed="invalid")])
def test_invalid_arguments(kwargs):
    with pytest.raises(ValueError):
        call([0], [0], **kwargs)


def test_invalid_arrow_keys():
    good = pa.array([0], type=pa.int64())
    for invalid in (pa.array([None], type=pa.int64()), pa.array([0.0])):
        with pytest.raises(ValueError):
            TemporalIndex(groups(1), invalid, good).match_indices(groups(1), good, "nearest")
    for dtype in [pa.int32(), pa.timestamp("us")]:
        with pytest.raises(ValueError, match="time keys"):
            TemporalIndex(groups(1), pa.array([1], type=dtype), good)
    with pytest.raises(ValueError, match="equal lengths"):
        TemporalIndex(groups(1), good, good).match_indices(groups(2), good, "nearest")


@pytest.mark.parametrize("dtype", [pa.float32(), pa.float64()])
def test_fractional_time_groups(dtype):
    times = pa.array([99, 0.25, 1.25, 1.25, 2.5, 0.5, 1.5], type=dtype).slice(1)
    targets = pa.array([1.25, 1.875, 1.0, 0.25], type=dtype)
    index = TemporalIndex(pa.record_batch({"g": [0, 0, 0, 0, 1, 1]}), times, pa.array(range(6)))
    keys = pa.record_batch({"g": [0, 0, 1, 2]})

    def match(mode, **kwargs):
        result = index.match_indices(keys, targets, mode, **kwargs)
        return tuple(c.to_pylist() for c in result.columns)

    assert match("nearest")[0] == [2, 2, 4, -1]
    assert match("backward", exact=False)[0] == [0, 2, 4, -1]
    assert match("forward", tolerance=0.5)[0] == [1, -1, 5, -1]
    assert match("interpolate", tolerance=0.625) == ([2, 2, 4, -1], [2, 3, 5, -1])
    assert match("window", preceding=0.625, following=0.625, closed="right") == (
        [1, 3, 4, -1], [3, 4, 6, -1])
    with pytest.raises(ValueError, match="non-negative"):
        match("nearest", tolerance=-0.25)


def test_fractional_bounds_on_integer_ticks():
    # Open fractional endpoints still include the last whole tick. Neither
    # the group nor the fractional distance may round through float64.
    base = 1 << 60
    times = [base - 2, base - 1, base, base + 1, base + 2]
    result = call(times, [base], "window", preceding=1.5, following=Fraction(3, 2),
                  closed="neither")
    assert result == {"first": [1], "second": [4]}
    assert call([0], [base], tolerance=Fraction(2 * base - 1, 2))["first"] == [-1]
    assert call([0], [base], tolerance=base)["first"] == [0]
    with pytest.raises(ValueError, match="non-negative"):
        call([0], [0], tolerance=-0.25)


def test_distances_may_span_the_entire_timestamp_range():
    low, high = -(1 << 63), (1 << 63) - 1
    assert call([low], [high], tolerance=high - low)["first"] == [0]
    assert call([low], [high], tolerance=high - low - 1)["first"] == [-1]
    assert call([low, high], [low], "window", following=1 << 64,
                closed="left") == {"first": [0], "second": [2]}


def test_composite_temporal_groups():
    keys = pa.record_batch({"a": ["ab", "ab", "a"], "b": ["c", "c", "bc"]})
    index = TemporalIndex(keys, pa.array([1, 2, 3]), pa.array([10, 20, 30]))
    targets = pa.record_batch({"a": ["a", "x", "ab"], "b": ["bc", "z", "c"]})
    result = index.match_indices(targets, pa.array([3, 3, 1]), "nearest")
    assert [index.row_ids[i].as_py() if i >= 0 else None for i in result.column(0).to_pylist()] == [30, None, 10]


def test_temporal_groups_empty_keys():
    empty = pa.array([], type=pa.int64())
    keys = groups(0)
    with pytest.raises(ValueError):
        TemporalIndex(keys.select([]), empty, empty)
    index = TemporalIndex(keys, empty, empty)
    assert index.match_indices(keys, empty, "nearest").num_rows == 0
    assert index.match_indices(groups(2), pa.array([1, 2]), "nearest").column(0).to_pylist() == [-1, -1]
    with pytest.raises(ValueError):
        index.match_indices(keys.select([]), empty, "nearest")


def test_temporal_windows():
    windows = TemporalWindows(pa.array([5, 1, 2, -1, 1]), pa.array([6, 3, 4, -1, 4]), 6)
    assert windows.indices().to_pylist() == [1, 2, 3, 5]
    values = pa.array([4, None, 2, None])
    for op, expected in {
        'count': [0, 1, 1, 0, 2], 'mean': [None, 4., 2., None, 3.],
        'first': [None, 4, 2, None, 4], 'last': [None, 4, 2, None, 2],
        'min': [None, 4, 2, None, 2], 'max': [None, 4, 2, None, 4],
    }.items():
        assert windows.aggregate(values, op).to_pylist() == expected
    assert windows.aggregate(pa.array([[1], None, [2], None]), 'last').to_pylist()[-1] == [2]
    with pytest.raises(ValueError):
        TemporalWindows(pa.array([1]), pa.array([3]), 2)
    with pytest.raises(ValueError):
        windows.aggregate(values.slice(0, 2), "min")


@pytest.mark.parametrize("positions", [[], [0, -1]])
def test_empty_temporal_windows(positions):
    empty = pa.array([], type=pa.int64())
    bounds = pa.array(positions, type=pa.int64())
    windows = TemporalWindows(bounds, bounds, 0)
    assert windows.indices().to_pylist() == []
    assert windows.aggregate(empty, "count").to_pylist() == [0] * len(positions)
    for op in ("first", "last", "min", "max", "mean"):
        assert windows.aggregate(empty, op).to_pylist() == [None] * len(positions)


def test_temporal_window_count_nulls():
    windows = TemporalWindows(pa.array([0, 1, 2]), pa.array([3, 3, 2]), 3)
    assert windows.aggregate(pa.nulls(3), "count").to_pylist() == [0, 0, 0]
    values = pa.DictionaryArray.from_arrays(pa.array([0, 1, None]), pa.array(["a", None]))
    # Count valid keys even when the dictionary entry is null.
    assert windows.aggregate(values, "count").to_pylist() == [2, 1, 0]


@pytest.mark.parametrize("op", ["min", "max", "mean"])
@pytest.mark.parametrize("values", [
    pa.array(["10", "2"]),
    pa.array([1, 2], type=pa.decimal128(10, 0)),
    pa.array([1, 2], type=pa.timestamp("ns")),
    pa.array([True, False]),
    pa.array([2**60, 2**60 + 1]).dictionary_encode(),
])
def test_temporal_window_rejects_non_numeric_values(op, values):
    windows = TemporalWindows(pa.array([0]), pa.array([2]), 2)
    with pytest.raises(ValueError):
        windows.aggregate(values, op)


@pytest.mark.parametrize("values", [
    pa.array([2**64 - 1, 2**64 - 2], type=pa.uint64()),
    pa.array([1.5, 0.25], type=pa.float32()),
])
def test_temporal_window_extrema_preserve_type_and_precision(values):
    windows = TemporalWindows(pa.array([0]), pa.array([2]), 2)
    assert windows.aggregate(values, "min").equals(values.slice(1, 1))
    assert windows.aggregate(values, "max").equals(values.slice(0, 1))


@pytest.mark.parametrize("values, expected", [
    ([1, 2, 2], 5 / 3),
    ([2**53, 1, 0], 3002399751580331.0),
    ([2**53 + 1, 2**53 + 2], float(2**53 + 2)),
    ([-2**53, None, -1, -1], -(2**53 + 2) / 3),
    ([float(2**53), 1.0, 0.0], 3002399751580331.0),
    ([1e16, 1.0, None, -1e16], 1 / 3),
    ([1e18, 0.75, -1e18, -1.0, 0.0], -0.05),
])
def test_temporal_window_mean(values, expected):
    windows = TemporalWindows(pa.array([0]), pa.array([len(values)]), len(values))
    assert windows.aggregate(pa.array(values), "mean").to_pylist() == [expected]


def test_temporal_index_reuses_sorted_source_for_matches_and_windows():
    keys = pa.record_batch({"g": ["b", "a", "a", "a"]})
    index = TemporalIndex(keys, pa.array([3, 2, 1, 2]), pa.array([7, 9, 8, 4]))
    assert index.times.to_pylist() == [1, 2, 2, 3]
    assert index.row_ids.to_pylist() == [8, 4, 9, 7]
    keys = pa.record_batch({"g": ["a", "b", "c"]})
    targets = pa.array([2, 3, 1])
    assert index.match_indices(keys, targets, "backward").column(0).to_pylist() == [2, 3, -1]
    assert index.match_indices(keys, targets, "forward").column(0).to_pylist() == [1, 3, -1]
    window = index.match_indices(keys, targets, "window", preceding=1, closed="right")
    assert window.column(0).to_pylist()[:2] == [1, 3]
    assert window.column(1).to_pylist()[:2] == [3, 4]
    with pytest.raises(ValueError, match="equal lengths"):
        TemporalIndex(keys, targets, pa.array([1]))
