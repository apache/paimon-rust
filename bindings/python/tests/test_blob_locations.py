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

from pypaimon_rust import PaimonCatalog
from pypaimon_rust.data import (
    VideoFrameDescriptor,
    blob_locations,
    contains_blob_descriptor,
    deserialize_blob_descriptors,
)


def _descriptor(uri, offset, length, version=2):
    raw = uri.encode()
    prefix = struct.pack('<BQ', version, 0x424C4F4244455343) if version > 1 else bytes([version])
    return prefix + struct.pack('<i', len(raw)) + raw + struct.pack('<qq', offset, length)


def test_ranges_preserve_physical_blob_paths(tmp_path):
    io = PaimonCatalog({'warehouse': tmp_path.as_uri()}).file_io()
    for name, payload in [('t x', b'111'), ('t%20x', b'222')]:
        directory = tmp_path / 'd.db' / name
        directory.mkdir(parents=True)
        (directory / 'payload').write_bytes(payload)

    uri = tmp_path.as_uri() + '/d.db/t%20x/payload'
    descriptor = _descriptor(uri, 0, -1)
    refs = blob_locations(pa.array([descriptor]))
    ref = refs[0].as_py()
    assert io.read_blobs([descriptor]) == [b'222']
    assert io.read_blobs(refs) == [b'222']
    assert io.read_ranges(refs).to_pylist() == [b'222']
    assert bytes(io.read_ranges([(ref['file'], ref['offset'], ref['length'])])[0]) == b'222'


@pytest.mark.parametrize('kind', [pa.binary(), pa.large_binary()])
def test_locations(kind):
    uri = 'file:///片段'
    frame = VideoFrameDescriptor(uri, 0, 64, 3).serialize()
    first = _descriptor(uri, 4, -1)
    old = _descriptor('file:///empty', 7, 0, version=1)
    values = pa.array([b'inline', first, None, frame, old, first, b''], type=kind)
    assert contains_blob_descriptor(values.slice(3, 1))
    assert not contains_blob_descriptor(values.slice(4, 1))
    assert not contains_blob_descriptor(values.slice(1, 0))
    mixed = blob_locations(values)
    assert mixed.is_valid().to_pylist() == [False, True, False, True, False, True, False]
    assert mixed[3].as_py() == {'file': uri, 'offset': 0, 'length': 64}
    result = deserialize_blob_descriptors(values.slice(1, 5))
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


def test_scalar_and_array_header_detection_agree():
    tagged = _descriptor("file:///payload", 0, 4)
    for value in (tagged, b"\x01" + tagged[1:], VideoFrameDescriptor("file:///video", 0, 64, 3).serialize()):
        assert contains_blob_descriptor(value)
        assert contains_blob_descriptor(pa.array([value]))
    for value in (b"", b"body", _descriptor("file:///payload", 0, 4, version=1)):
        assert not contains_blob_descriptor(value)
        assert not contains_blob_descriptor(pa.array([value]))


def test_header_detection_does_not_hide_broken_descriptors():
    values = pa.array([_descriptor('file:///test', 0, 5)[:-1]])
    assert contains_blob_descriptor(values)
    with pytest.raises(ValueError, match='BlobDescriptor'):
        blob_locations(values)
    with pytest.raises(ValueError, match='BlobDescriptor'):
        deserialize_blob_descriptors(values)
    with pytest.raises(ValueError, match='BlobDescriptor'):
        deserialize_blob_descriptors(pa.array([b'raw']))
    for operation in (contains_blob_descriptor, blob_locations, deserialize_blob_descriptors):
        with pytest.raises(TypeError, match='binary'):
            operation(pa.array([1]))


@pytest.mark.parametrize('version', [0, 1])
def test_read_mixed_and_known_descriptor_columns(tmp_path, version):
    catalog = PaimonCatalog({'warehouse': str(tmp_path)})
    io = catalog.file_io()
    path = tmp_path / 'payload'
    path.write_bytes(b'abcdef')
    uri = path.as_uri()
    legacy = _descriptor(uri, 1, 2, version=version)
    current = _descriptor(uri, 3, -1)
    frame = VideoFrameDescriptor(uri, 2, 3, 0).serialize()
    mixed = pa.array([current[:-1], None, legacy, b'', b'raw', current, frame]).slice(1)
    known = deserialize_blob_descriptors(pa.array([None, legacy], type=pa.large_binary()))
    other = pa.array([current, None, b'tail'], type=pa.large_binary())
    expected = [None, legacy, b'', b'raw', b'def', b'cde']
    assert io.read_blobs(mixed) == expected
    assert io.read_blobs([mixed, known, other], parallelism=2) == expected + [None, b'bc', b'def', None, b'tail']
    assert io.read_blobs(mixed.slice(0, 0)) == []
    assert io.read_blobs(mixed.slice(0, 4)) == expected[:4]
    assert io.read_blobs(blob_locations(mixed)) == [None, None, None, None, b'def', b'cde']
    with pytest.raises(ValueError, match='BlobDescriptor'):
        io.read_blobs(pa.array([b'raw', current[:-1]]))
    with pytest.raises(ValueError, match='unresolved blob-view'):
        io.read_blobs(pa.array([struct.pack('<BQ', 1, 0x424C4F4256494557)]))
    with pytest.raises(ValueError, match=r'input indices \[2\]'):
        io.read_blobs([pa.array([b'raw', None]), pa.array([_descriptor(uri, -1, 2)])])
