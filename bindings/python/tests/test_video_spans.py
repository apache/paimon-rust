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

from pypaimon_rust.data import VideoFrameDescriptor, lerobot_video_spans


def test_lerobot_video_spans():
    frames = [VideoFrameDescriptor("file:///video", 0, 42, i).serialize() for i in range(3)]
    data = pa.record_batch({"episode_index": [2, 2, 2], "frame_index": pa.array([3, 1, 0], pa.int32()),
                            "view": [frames[2], frames[1], frames[0]]})
    first, second = lerobot_video_spans(data, ["view"])
    assert (first.episode_index, first.frame_index, first.frame_count, first.first_frames) == (2, 0, 2, [frames[0]])
    assert (second.episode_index, second.frame_index, second.frame_count, second.first_frames) == (2, 3, 1, [frames[2]])
    with pytest.raises(ValueError, match="discontinuous"):
        lerobot_video_spans(data.set_column(2, "view", pa.array(frames)), ["view"])
