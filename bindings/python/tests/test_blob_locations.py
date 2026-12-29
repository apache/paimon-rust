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

import struct

import pyarrow as pa
import pytest

from pypaimon_rust.data import VideoFrameDescriptor, blob_locations, is_blob_descriptor


def _descriptor(uri, offset, length, version=2):
    raw = uri.encode()
    prefix = struct.pack('<BQ', version, 0x424C4F4244455343) if version > 1 else bytes([version])
    return prefix + struct.pack('<i', len(raw)) + raw + struct.pack('<qq', offset, length)


@pytest.mark.parametrize('kind', [pa.binary(), pa.large_binary()])
def test_locations(kind):
    uri = 'file:///片段'
    frame = VideoFrameDescriptor(uri, 0, 64, 3).serialize()
    first = _descriptor(uri, 4, -1)
    old = _descriptor('file:///empty', 7, 0, version=1)
    values = pa.array([b'inline', first, None, frame, old, first, b''], type=kind)
    assert is_blob_descriptor(values.slice(1)).to_pylist() == [True, False, True, False, True, False]
    result = blob_locations(values.slice(1, 5))
    assert result.field('file').dictionary.to_pylist() == [uri, 'file:///empty']
    assert result.to_pylist() == [
        {'file': uri, 'offset': 4, 'length': -1},
        None,
        {'file': uri, 'offset': 0, 'length': 64},
        {'file': 'file:///empty', 'offset': 7, 'length': 0},
        {'file': uri, 'offset': 4, 'length': -1},
    ]
    assert blob_locations(values.slice(2, 1)).to_pylist() == [None]
    assert blob_locations(values.slice(1, 0)).type == result.type


def test_header_detection_does_not_hide_broken_descriptors():
    values = pa.array([_descriptor('file:///test', 0, 5)[:-1]])
    assert is_blob_descriptor(values).to_pylist() == [True]
    with pytest.raises(ValueError, match='BlobDescriptor'):
        blob_locations(values)
    for operation in (is_blob_descriptor, blob_locations):
        with pytest.raises(TypeError, match='binary'):
            operation(pa.array([1]))
