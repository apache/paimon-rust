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

import gc
import io
import multiprocessing
import struct
import sys
import threading
import uuid
import weakref
from urllib.parse import urlparse

import pyarrow as pa
import pytest

import pypaimon_rust
from pypaimon_rust import PaimonCatalog
from pypaimon_rust.datafusion import SQLContext


def _table(tmp_path, partitioned=False):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.consumer')
    partition = ', pt INT) PARTITIONED BY (pt)' if partitioned else ')'
    context.sql("""CREATE TABLE paimon.consumer.t (id INT, payload BLOB{} WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'blob.copy-buffer-size' = '2 B')""".format(partition))
    return context, PaimonCatalog({'warehouse': str(tmp_path)}).get_table('consumer.t')


def _batch(partition=None, first_id=1):
    columns = [pa.array(range(first_id, first_id + 3), type=pa.int32()),
               pa.array([b'payload', None, b''], type=pa.large_binary())]
    names = ['id', 'payload']
    if partition is not None:
        columns.append(pa.array([partition] * 3, type=pa.int32()))
        names.append('pt')
    return pa.record_batch(columns, names=names)


def _descriptor_payload(encoded):
    version, magic, length = struct.unpack_from('<BQi', encoded)
    assert (version, magic) == (2, 0x424C4F4244455343)
    uri = encoded[13:13 + length].decode('utf-8')
    offset, size = struct.unpack_from('<qq', encoded, 13 + length)
    assert uri.endswith('.blob') and size >= 0
    path = urlparse(uri).path if uri.startswith('file:') else uri
    with open(path, 'rb') as source:
        source.seek(offset)
        return source.read(size)


@pytest.mark.parametrize('stream', [False, True])
def test_blob_consumer_descriptor_bytes_and_nulls(tmp_path, stream):
    context, table = _table(tmp_path, partitioned=True)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    writer = builder.new_write()
    received = []

    def callback(name, encoded):
        received.append((name, encoded))
        return True

    try:
        assert writer.with_blob_consumer(callback) is writer
        writer.write_arrow(_batch(1))
        assert writer.with_blob_consumer(None) is writer
        # The first partition retains its callback, while the new partition
        # captures the cleared factory setting.
        writer.write_arrow(_batch(1, 4))
        writer.write_arrow(_batch(2, 7))
        messages = writer.prepare_commit(True, 1) if stream else writer.prepare_commit()
        commit = builder.new_commit()
        commit.commit(1, messages) if stream else commit.commit(messages)
        assert [name for name, _ in received] == ['payload'] * 6
        assert [_descriptor_payload(encoded) if encoded is not None else None
                for _, encoded in received] == [b'payload', None, b''] * 2
        assert pa.Table.from_batches(context.sql(
            'SELECT id, payload, pt FROM paimon.consumer.t ORDER BY id')).to_pydict() == {
            'id': list(range(1, 10)), 'payload': [b'payload', None, b''] * 3,
            'pt': [1] * 6 + [2] * 3}
    finally:
        writer.close()
    with pytest.raises(RuntimeError, match='closed'):
        writer.with_blob_consumer(None)


@pytest.mark.parametrize('stream', [False, True])
def test_blob_consumer_exception_is_not_wrapped_or_retried(tmp_path, stream):
    _, table = _table(tmp_path)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    writer = builder.new_write()
    calls = []
    failure = KeyError('callback failure')

    def callback(name, encoded):
        calls.append((name, encoded))
        raise failure

    try:
        writer.with_blob_consumer(callback)
        with pytest.raises(KeyError) as caught:
            writer.write_arrow(_batch())
        assert caught.value is failure
        assert [name for name, _ in calls] == ['payload']
        assert list(tmp_path.rglob('*.blob'))
        assert _descriptor_payload(calls[0][1]) == b'payload'
        assert not list(tmp_path.rglob('*.parquet'))
        with pytest.raises(ValueError, match='write failure'):
            writer.write_arrow(_batch())
        assert [name for name, _ in calls] == ['payload']
    finally:
        writer.close()


def test_blob_consumer_replacement_and_clear(tmp_path):
    _, table = _table(tmp_path)
    writer = table.new_batch_write_builder().new_write()
    try:
        writer.with_blob_consumer(lambda name, encoded: pytest.fail('cleared callback invoked'))
        with pytest.raises(TypeError, match='callable'):
            writer.with_blob_consumer(123)
        writer.with_blob_consumer(None)
        writer.write_arrow(_batch())
    finally:
        writer.close()


@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('captured', [False, True])
def test_writer_callback_cycles_are_collected_on_another_thread(
        tmp_path, monkeypatch, stream, captured):
    _, table = _table(tmp_path)
    finalized = []
    unraisable = []
    monkeypatch.setattr(sys, 'unraisablehook',
                        lambda event: unraisable.append(str(event.exc_value)))

    class Callback:
        def __init__(self, writer, label):
            self.writer = writer
            self.label = label

        def __call__(self, field, descriptor):
            return False

        def __del__(self):
            finalized.append((self.label, threading.get_ident()))

    def cycle():
        builder = (table.new_stream_write_builder() if stream
                   else table.new_batch_write_builder())
        writer = builder.new_write()
        callback = Callback(writer, 'first')
        writer.with_blob_consumer(callback)
        references = [weakref.ref(callback)]
        if captured:
            writer.write_arrow(_batch())
            replacement = Callback(writer, 'second')
            writer.with_blob_consumer(replacement)
            references.append(weakref.ref(replacement))
        return references

    gc.collect()
    enabled = gc.isenabled()
    gc.disable()
    try:
        references = cycle()
        collector = threading.Thread(target=gc.collect)
        collector.start()
        collector.join()
        assert unraisable == []
        assert all(reference() is None for reference in references)
        expected = ['first', 'second'] if captured else ['first']
        assert sorted(finalized) == [(label, collector.ident) for label in expected]
    finally:
        # Also clean up the original-thread-only implementation on failure.
        gc.collect()
        if enabled:
            gc.enable()


@pytest.mark.parametrize('stream', [False, True])
def test_writer_thread_handoff_keeps_exclusive_access(tmp_path, stream):
    context, table = _table(tmp_path)
    builder = (table.new_stream_write_builder() if stream
               else table.new_batch_write_builder())
    writer = builder.new_write()
    entered = threading.Event()
    release = threading.Event()
    failures = []

    def callback(field, descriptor):
        entered.set()
        assert release.wait(10)
        return False

    def write():
        try:
            writer.write_arrow(_batch())
        except BaseException as error:
            failures.append(str(error))

    writer.with_blob_consumer(callback)
    worker = threading.Thread(target=write)
    try:
        worker.start()
        assert entered.wait(10), failures
        with pytest.raises(RuntimeError, match='Already borrowed'):
            writer.close()
    finally:
        release.set()
        worker.join()
    try:
        assert failures == []
        messages = writer.prepare_commit(True, 1) if stream else writer.prepare_commit()
        commit = builder.new_commit()
        commit.commit(1, messages) if stream else commit.commit(messages)
        assert pa.Table.from_batches(context.sql(
            'SELECT id, payload FROM paimon.consumer.t ORDER BY id')).to_pydict() == {
                'id': [1, 2, 3], 'payload': [b'payload', None, b'']}
    finally:
        writer.close()


def test_read_blobs_from_projected_descriptors(tmp_path):
    _, table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.write_arrow(_batch())
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()

    scan = table.copy({'blob-as-descriptor': 'true'}).new_read_builder()
    splits = scan.new_scan().plan().splits()
    rows = pa.Table.from_batches(scan.new_read().read_arrow(splits)).to_pylist()
    by_id = {r['id']: r['payload'] for r in rows}
    assert by_id[2] is None
    assert _collect(table.file_io().stream_blobs([by_id[3], by_id[1]])) == [b'', b'payload']
    io = table.file_io()
    with io.open_blob(by_id[1]) as stream:
        assert stream.read() == b'payload'
    assert io.read_blobs([by_id[3], by_id[1], by_id[1]], parallelism=2) == [b'', b'payload', b'payload']
    assert table.file_io().read_blobs([]) == []
    assert table.file_io().read_blobs((by_id[3], by_id[1], by_id[1])) == [b'', b'payload', b'payload']
    with pytest.raises(TypeError):
        table.file_io().read_blobs([None])
    with pytest.raises(ValueError, match='input indices'):
        table.file_io().read_blobs([by_id[1], b'bad'])
    assert table.file_io().read_blobs([by_id[1]]) == [b'payload']


def _file_descriptor(path, offset=0, length=1):
    uri = path.as_uri().encode()
    return (struct.pack('<BQi', 2, 0x424C4F4244455343, len(uri))
            + uri + struct.pack('<qq', offset, length))


def test_file_io_presigning_rejects_cross_table_ranges(tmp_path):
    from datetime import timedelta

    _, table = _table(tmp_path)
    io = table.file_io()
    uri = b"oss://bucket/other/data.bin"
    descriptor = (struct.pack('<BQi', 2, 0x424C4F4244455343, len(uri))
                  + uri + struct.pack('<qq', 0, 4))
    with pytest.raises(ValueError, match="under table root"):
        io.create_blob_presigned_url("oss://bucket/data", descriptor, timedelta(seconds=60))
    with pytest.raises(ValueError, match="under table root"):
        io.create_blob_presigned_url(
            "oss://bucket/data", descriptor, timedelta(seconds=60), endpoint="download.example.com")
    with pytest.raises(ValueError, match="under table root"):
        io.create_temporary_presigned_blob("oss://bucket/data", descriptor, timedelta(seconds=60))
    with pytest.raises(ValueError, match="under table root"):
        io.create_temporary_presigned_blob(
            "oss://bucket/data", descriptor, timedelta(seconds=60),
            header=b"header", content_type="application/example",
            staging_prefix="oss://staging/tmp", endpoint="https://download.example.com",
        )


def test_file_io_read_ranges(tmp_path):
    _, table = _table(tmp_path)
    io = table.file_io()
    path = tmp_path / "ranges.bin"
    path.write_bytes(b"abcdefgh")
    ranges = [(str(path), 4, 2), (str(path), 0, 2), (str(path), 4, 2)]
    shared = io.read_ranges(ranges, max_retained_amplification=0)
    assert shared == [b"ef", b"ab", b"ef"]
    assert shared[0].obj is shared[1].obj is shared[2].obj
    sparse = io.read_ranges(ranges, max_retained_amplification=1)
    assert sparse == shared
    assert sparse[0].obj is not sparse[1].obj
    assert io.read_ranges([(str(path), 7, -1), (str(path), 0, 0)]) == [b"h", b""]
    with pytest.raises(ValueError):
        io.read_ranges([(str(path), -1, 2)])


def test_read_blob_locations(tmp_path):
    _, table = _table(tmp_path)
    io = table.file_io()
    path = tmp_path / "data.bin"
    path.write_bytes(b"abcdef")
    files = pa.array([str(path)] * 3).dictionary_encode()

    def locations(offsets):
        return pa.StructArray.from_arrays(
            [files, pa.array(offsets), pa.array([2, 0, 1])], names=["file", "offset", "length"])

    assert io.read_blobs(locations([3, 0, 1])) == [b"de", b"", b"b"]
    with pytest.raises(TypeError, match="BLOB locations"):
        io.read_blobs(locations([3, None, 1]))
    with pytest.raises(ValueError):
        io.read_blobs(locations([-1, 0, 1]))


def test_blob_locations_keep_input_positions_and_read_errors(tmp_path):
    _, table = _table(tmp_path)
    io = table.file_io()
    path = tmp_path / 'data.bin'
    path.write_bytes(b'abcdef')

    def locations(offsets, lengths):
        files = pa.array([str(path)] * len(offsets)).dictionary_encode()
        return pa.StructArray.from_arrays(
            [files, pa.array(offsets), pa.array(lengths)], names=['file', 'offset', 'length'],
            mask=pa.array([offset is None for offset in offsets]))

    refs = locations([0, None, 4, 2, 4, 6], [1, None, -1, 0, 2, -1])
    payloads = io.read_ranges(refs.slice(1), parallelism=2)
    assert payloads.equals(pa.array([None, b'ef', b'', b'ef', b''], type=pa.binary()))
    assert io.read_ranges(refs.slice(0, 0)).equals(pa.array([], type=pa.binary()))
    with pytest.raises(ValueError, match="offset must be non-negative"):
        io.read_ranges(locations([-1], [1]))
    for length in (-2, -1, 0):
        views = io.read_ranges([(str(path), 4, length)])
        assert io.read_ranges(locations([4], [length])).to_pylist() == [bytes(views[0])]
    with pytest.raises(TypeError, match="only to tuple ranges"):
        io.read_ranges(refs, max_retained_amplification=1.0)
    with pytest.raises(ValueError, match="length must be"):
        io.read_blobs(locations([4], [-2]))
    assert io.read_blobs(refs.slice(1), parallelism=2) == [None, b'ef', b'', b'ef', b'']
    assert io.read_blobs(refs.slice(1, 1)) == [None]
    for inputs in (locations([None, -1], [None, 1]), [_file_descriptor(path), _file_descriptor(path, -1, 1)]):
        with pytest.raises(ValueError, match=r'input indices \[1\].*offset must be non-negative'):
            io.read_blobs(inputs)


def test_open_blob_binary_io(tmp_path):
    _, table = _table(tmp_path)
    source = tmp_path / "lines.bin"
    source.write_bytes(b"_ab\ncd_")
    desc = _file_descriptor(source, 1, 5)
    with table.file_io().open_blob(desc) as stream:
        with pytest.raises(TypeError):
            stream.readinto(b"readonly")
        assert stream.tell() == 0
        assert stream.readline(1) == b"a"
        assert stream.readline() == b"b\n"
        assert stream.tell() == 3
        target = bytearray(b"----")
        assert stream.readinto(memoryview(target)[1:]) == 2
        assert target == b"-cd-"
        assert stream.readinto(target) == 0
        stream.seek(0)
        assert stream.read(None) == b"ab\ncd"
        stream.seek(0)
        assert list(stream) == [b"ab\n", b"cd"]
    with io.BufferedReader(table.file_io().open_blob(desc), 2) as buffered:
        assert buffered.read(3) == b"ab\n"
        assert buffered.read() == b"cd"
    with pytest.raises(ValueError):
        stream.readinto(target)


def test_open_blob_uses_descriptor_relative_offsets(tmp_path):
    _, table = _table(tmp_path)
    source = tmp_path / 'values.bin'
    source.write_bytes(b'abcdefgh')
    with table.file_io().open_blob(_file_descriptor(source, 2, 4)) as stream:
        assert stream.read(2) == b'cd'
        assert stream.tell() == 2
        assert stream.seek(-1, 2) == 3
        assert stream.read() == b'f'
        assert stream.read() == b''
    assert stream.closed
    with table.file_io().open_blob(_file_descriptor(source, 5, -1)) as stream:
        assert stream.read() == b'fgh'
    with pytest.raises(ValueError):
        table.file_io().open_blob(b'bad')


def _collect(reader):
    items = []
    for indices, bodies in reader:
        assert len(indices) == len(bodies) > 0
        items.extend(zip(indices, bodies))
    items.sort()
    assert [index for index, _ in items] == list(range(len(items)))
    return [body for _, body in items]


def test_video_frame_reads_the_encoded_payload(tmp_path):
    _, table = _table(tmp_path)
    source = tmp_path / "packed.video"
    source.write_bytes(b"__payload__")
    uri = source.as_uri().encode()
    header = struct.pack("<BQi", 1, 0x564944454F46524D, len(uri)) + uri
    frames = [header + struct.pack("<qqqqq", 2, 7, index, 2, 4) for index in (4, 5)]
    assert table.file_io().read_blobs(frames) == [b"payload"] * 2
    assert _collect(table.file_io().stream_blobs(frames)) == [b"payload"] * 2
    with table.file_io().open_blob(frames[0]) as stream:
        assert stream.read() == b"payload"
    with pytest.raises(ValueError):
        table.file_io().open_blob(frames[0][:-1])


def test_stream_blobs_groups_by_file_and_preserves_positions(tmp_path):
    _, table = _table(tmp_path)
    files = [tmp_path / name for name in ('a.bin', 'b.bin')]
    for path, data in zip(files, (b'abc', b'xyz')):
        path.write_bytes(data)
    inputs = [_file_descriptor(files[i % 2], (i // 2) % 3) for i in range(601)]
    expected = [b'axbycz'[i % 6:i % 6 + 1] for i in range(len(inputs))]
    assert table.file_io().read_blobs(inputs) == expected
    assert _collect(table.file_io().stream_blobs(inputs)) == expected
    for indices, bodies in table.file_io().stream_blobs(inputs, max_buffered_bytes=4):
        assert sum(map(len, bodies)) <= 4
        assert bodies == [expected[i] for i in indices]


@pytest.mark.skipif('fork' not in multiprocessing.get_all_start_methods(), reason='requires fork')
def test_stream_blobs_rejects_inherited_reader(tmp_path):
    _, table = _table(tmp_path)
    path = tmp_path / 'values.bin'
    path.write_bytes(b'ab')
    inputs = [_file_descriptor(path, i) for i in range(2)]
    reader = table.file_io().stream_blobs(inputs, max_buffered_bytes=1)
    assert next(reader) == ([0], [b'a'])

    def check_child():
        with pytest.raises(pypaimon_rust.ForkSafetyError):
            next(reader)
        with pytest.raises(pypaimon_rust.ForkSafetyError):
            reader.close()

    child = multiprocessing.get_context('fork').Process(target=check_child)
    child.start()
    try:
        child.join(10)
        assert child.exitcode == 0
    finally:
        if child.is_alive():
            child.kill()
            child.join(5)
        child.close()

    assert list(reader) == [([1], [b'b'])]
    reader.close()


def test_stream_blobs_boundaries_and_close(tmp_path):
    _, table = _table(tmp_path)
    source = tmp_path / 'values.bin'
    source.write_bytes(b'abcdefgh')

    def descriptor(offset, length):
        return _file_descriptor(source, offset, length)

    inputs = [descriptor(2, 2), descriptor(0, 2), descriptor(0, 2),
              descriptor(0, 5), descriptor(3, -1), descriptor(1, 0)]
    expected = [b'cd', b'ab', b'ab', b'abcde', b'defgh', b'']
    assert list(table.file_io().stream_blobs([])) == []
    assert table.file_io().read_blobs(inputs, parallelism=1) == expected
    assert _collect(table.file_io().stream_blobs(inputs, parallelism=2, max_buffered_bytes=4)) == expected
    for read in (table.file_io().read_blobs, table.file_io().stream_blobs):
        with pytest.raises(ValueError, match='parallelism'):
            read(inputs, parallelism=0)
    assert table.file_io().read_blobs(inputs) == expected
    assert _collect(table.file_io().stream_blobs(inputs, max_buffered_bytes=None)) == expected
    batches = list(table.file_io().stream_blobs(inputs, max_buffered_bytes=4))
    assert _collect(batches) == expected
    for indices, bodies in batches:
        if 3 in indices or 4 in indices:
            assert len(indices) == 1
        else:
            assert sum(map(len, bodies)) <= 4
    reader = table.file_io().stream_blobs(inputs * 10, max_buffered_bytes=1)
    assert isinstance(reader, pypaimon_rust.BlobBatchReader)
    assert iter(reader) is reader
    assert next(reader)[1]
    reader.close()
    reader.close()
    assert list(reader) == []
    with pytest.raises(ValueError, match='max_buffered_bytes'):
        table.file_io().stream_blobs(inputs, max_buffered_bytes=0)
    with pytest.raises(ValueError, match=r'input indices \[1\]'):
        table.file_io().stream_blobs([inputs[0], descriptor(-1, 1)])
    with pytest.raises(TypeError):
        table.file_io().stream_blobs([None])

    reader = table.file_io().stream_blobs(inputs)
    source.unlink()
    with pytest.raises(ValueError):
        list(reader)
    assert list(reader) == []


def test_stream_blobs_reports_original_input_indices(tmp_path):
    _, table = _table(tmp_path)
    source = tmp_path / 'values.bin'
    source.write_bytes(b'a')

    valid = _file_descriptor(source)
    missing = _file_descriptor(tmp_path / 'missing.bin')
    reader = table.file_io().stream_blobs([valid] * 256 + [missing, valid, missing])
    with pytest.raises(ValueError, match=r'input indices \[256, 258\]'):
        list(reader)
    assert list(reader) == []


def test_open_blob_http_uses_the_same_uri_reader_as_batch(tmp_path):
    from http.server import BaseHTTPRequestHandler, HTTPServer

    class Handler(BaseHTTPRequestHandler):
        requests = 0

        def do_GET(self):
            Handler.requests += 1
            # A server may ignore Range. Descriptor offsets still apply.
            self.send_response(200)
            self.send_header("Content-Length", "6")
            self.end_headers()
            self.wfile.write(b"abcdef")

    _, table = _table(tmp_path)
    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            uri = f"http://127.0.0.1:{server.server_port}/source".encode()
            header = struct.pack("<BQi", 2, 0x424C4F4244455343, len(uri)) + uri
            for length, expected in [(3, b"bcd"), (-1, b"bcdef")]:
                desc = header + struct.pack("<qq", 1, length)
                assert table.file_io().read_blobs([desc]) == [expected]
                with table.file_io().open_blob(desc) as stream:
                    assert stream.read(1) == b"b"
                    requests = Handler.requests
                    assert stream.read(1) == b"c"
                    assert Handler.requests == requests
                    assert stream.seek(-2, 2) == len(expected) - 2
                    assert stream.read() == expected[-2:]
        finally:
            server.shutdown()
            worker.join()


def test_nested_blob_rows_share_one_read_and_preserve_visible_entries(tmp_path):
    io = pypaimon_rust.FileIO.from_path(str(tmp_path))
    path = tmp_path / 'content'
    path.write_bytes(b'abc')
    ref = _file_descriptor(path, 1, 2)
    invalid = ref[:-1]
    arrays = pa.LargeListArray.from_arrays(
        [0, 1, 2, 5, 5], pa.array([invalid, invalid, ref, None, b'raw']),
        mask=pa.array([False, True, False, False]))
    maps = pa.array([[(1, invalid)], [], [(4, ref), (4, None)], None], type=pa.map_(pa.int64(), pa.binary()))
    fixed = pa.array([[invalid], [ref], None], type=pa.list_(pa.binary(), 1))
    assert io.read_blobs([arrays.slice(1), maps.slice(1), fixed.slice(1), pa.array([ref])], parallelism=2) == [
        None, [b'bc', None, b'raw'], [], [], [(4, b'bc'), (4, None)], None, [b'bc'], None, b'bc']
    assert io.read_blobs(pa.array([[], None], type=pa.list_(pa.null()))) == [[], None]
    with pytest.raises(ValueError, match='BlobDescriptor'):
        io.read_blobs(arrays)


@pytest.mark.skipif(not hasattr(pa, "uuid"), reason="requires Arrow UUID keys")
def test_blob_map_preserves_extension_keys(tmp_path):
    io = pypaimon_rust.FileIO.from_path(str(tmp_path))
    path = tmp_path / "content"
    path.write_bytes(b"abc")
    ref = _file_descriptor(path, 1, 2)
    first, second = uuid.UUID(int=1), uuid.UUID(int=2)
    keys = pa.array([first.bytes, second.bytes, second.bytes, first.bytes, first.bytes], type=pa.uuid())
    maps = pa.MapArray.from_arrays(
        [0, 1, 3, 4, 5], keys, pa.array([b"skip", ref, None, ref[:-1], b"inline"]),
        mask=pa.array([False, False, True, False]))
    expected = [(second, b"bc"), (second, None)]
    assert io.read_blobs(maps.slice(1, 1)) == [expected]
    assert io.read_blobs(maps.slice(1)) == [expected, None, [(first, b"inline")]]


def test_nested_descriptor_only_columns(tmp_path):
    io = pypaimon_rust.FileIO.from_path(str(tmp_path))
    path = tmp_path / 'content'
    path.write_bytes(b'abc')
    legacy = bytes([1]) + _file_descriptor(path)[9:]
    values = pa.array([[legacy], [], None])
    assert io.read_blobs([values, values], descriptor_columns=[1]) == [
        [legacy], [], None, [b'a'], [], None]
    with pytest.raises(ValueError, match='column index'):
        io.read_blobs(values, descriptor_columns=[1])


@pytest.mark.skipif(not hasattr(pa, 'ListViewArray'), reason='requires Arrow list views')
@pytest.mark.parametrize('large', [False, True])
def test_blob_list_views_preserve_overlapping_out_of_order_children(tmp_path, large):
    path = tmp_path / 'data'
    path.write_bytes(b'hi')
    ref = _file_descriptor(path, 0, 2)
    cls = pa.LargeListViewArray if large else pa.ListViewArray
    views = cls.from_arrays([2, 0, 1, 0], [1, 2, 2, 1], pa.array([ref, None, b'inline']),
                            mask=pa.array([False, False, False, True]))
    assert pypaimon_rust.FileIO.from_path(str(tmp_path)).read_blobs(views) == [
        [b'inline'], [b'hi', None], [None, b'inline'], None]
