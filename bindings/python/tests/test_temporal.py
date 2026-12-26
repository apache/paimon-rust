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
from pypaimon_rust import TemporalGroups, TemporalWindows, temporal_match


def call(times, targets, mode="nearest", starts=None, ends=None, dtype=pa.int64(), **kwargs):
    arrays = [times, targets, starts if starts is not None else [0] * len(targets),
              ends if ends is not None else [len(times)] * len(targets)]
    types = [dtype, dtype, pa.int64(), pa.int64()]
    return temporal_match(*(pa.array(values, type=kind) for values, kind in zip(arrays, types)),
                          mode, **kwargs).to_pydict()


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
                      left_closed=left, right_closed=right)
        positions = [i for i, value in enumerate(times)
                     if (value >= target-high if left else value > target-high)
                     and (value <= target+high if right else value < target+high)]
        assert (result["first"][0], result["second"][0]) == (
            (positions[0], positions[-1]+1) if positions else (0, 0))


def test_sliced_arrays_and_group_bounds():
    times = pa.array([999, 1, 3, 0, 2, 999], type=pa.int64()).slice(1, 4)
    targets = pa.array([2, 1, 1], type=pa.int64())
    starts = pa.array([0, 2, 0], type=pa.int64())
    ends = pa.array([2, 4, 0], type=pa.int64())
    assert temporal_match(times, targets, starts, ends, "nearest").column(0).to_pylist() == [0, 2, -1]
    assert call([], [], "nearest") == {"first": [], "second": []}


@pytest.mark.parametrize("unaligned_input", range(4))
def test_unaligned_int64_buffers(unaligned_input):
    values = ([1, 3, 5], [1], [0], [3])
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

    result = temporal_match(*arrays, "nearest").to_pydict()
    assert result == {"first": [0], "second": [-1]}


@pytest.mark.parametrize("kwargs", [dict(starts=[-1]), dict(ends=[2]), dict(starts=[1], ends=[0]),
                                     dict(starts=[]), dict(tolerance=-1), dict(preceding=-1),
                                     dict(mode="invalid")])
def test_invalid_arguments(kwargs):
    with pytest.raises(ValueError):
        call([0], [0], **kwargs)


def test_invalid_arrow_keys():
    good = pa.array([0], type=pa.int64())
    for invalid in (pa.array([None], type=pa.int64()), pa.array([0.0])):
        with pytest.raises(ValueError):
            temporal_match(invalid, good, good, good, "nearest")


@pytest.mark.parametrize("dtype", [pa.float32(), pa.float64()])
def test_fractional_time_groups(dtype):
    times = pa.array([99, 0.25, 1.25, 1.25, 2.5, 0.5, 1.5], type=dtype).slice(1)
    targets = pa.array([1.25, 1.875, 1.0, 0.25], type=dtype)
    starts = pa.array([0, 0, 4, 4])
    ends = pa.array([4, 4, 6, 4])

    def match(mode, **kwargs):
        result = temporal_match(times, targets, starts, ends, mode, **kwargs)
        return tuple(c.to_pylist() for c in result.columns)

    assert match("nearest")[0] == [2, 2, 4, -1]
    assert match("backward", exact=False)[0] == [0, 2, 4, -1]
    assert match("forward", tolerance=0.5)[0] == [1, -1, 5, -1]
    assert match("interpolate", tolerance=0.625) == ([2, 2, 4, -1], [2, 3, 5, -1])
    assert match("window", preceding=0.625, following=0.625, left_closed=False) == (
        [1, 3, 4, -1], [3, 4, 6, -1])
    with pytest.raises(ValueError, match="non-negative"):
        match("nearest", tolerance=-0.25)


def test_fractional_bounds_on_integer_ticks():
    # Open fractional endpoints still include the last whole tick. Neither
    # the group nor the fractional distance may round through float64.
    base = 1 << 60
    times = [base - 2, base - 1, base, base + 1, base + 2]
    result = call(times, [base], "window", preceding=1.5, following=Fraction(3, 2),
                  left_closed=False, right_closed=False)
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
                right_closed=False) == {"first": [0], "second": [2]}


def test_composite_temporal_groups():
    keys = pa.record_batch({"a": ["ab", "ab", "a"], "b": ["c", "c", "bc"]})
    groups = TemporalGroups(keys)
    targets = pa.record_batch({"a": ["a", "x", "ab"], "b": ["bc", "z", "c"]})
    assert groups.bounds(targets).to_pydict() == {"start": [2, 0, 0], "end": [3, 0, 2]}
    with pytest.raises(ValueError):
        TemporalGroups(keys.take([0, 2, 1]))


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
