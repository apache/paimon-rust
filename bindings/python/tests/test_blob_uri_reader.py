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
import struct
import sys
import threading
import weakref

import pyarrow as pa
import pytest

from test_blob_consumer import _table
from pypaimon_rust import MergeAssignment, PaimonCatalog, WhenMatched
from pypaimon_rust.datafusion import SQLContext


def descriptor(offset, length):
    uri = b'custom://source'
    return struct.pack('<BQi', 2, 0x424C4F4244455343, len(uri)) + uri + struct.pack('<qq', offset, length)


class ReaderFactory:
    def __init__(self, no_seek=False):
        self.no_seek = no_seek
        self.opens = self.closes = 0
        self.failure = None

    def create(self, uri):
        assert uri == 'custom://source'
        return self

    def new_input_stream(self, uri):
        self.opens += 1
        owner = self

        class Stream(io.BytesIO):
            def read(self, length=-1):
                if owner.failure:
                    raise owner.failure
                return super().read(min(length, 2))

            def seek(self, offset, whence=0):
                if owner.no_seek:
                    raise io.UnsupportedOperation('cannot seek')
                return super().seek(offset, whence)

            def close(self):
                if not self.closed:
                    owner.closes += 1
                super().close()

        return Stream(b'0123456789')


@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('no_seek', [False, True])
def test_custom_uri_streams_are_core_bounded_and_rewind_failures_recover(tmp_path, stream, no_seek):
    context, table = _table(tmp_path)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    writer = builder.new_write()
    factory = ReaderFactory(no_seek)
    try:
        assert writer.with_blob_uri_reader_factory(factory) is writer
        data = pa.record_batch([pa.array([1, 2, 3], type=pa.int32()),
                                pa.array([descriptor(0, 3), descriptor(3, 2), descriptor(0, 3)],
                                         type=pa.large_binary())], names=['id', 'payload'])
        writer.write_arrow(data)
        with pytest.raises(RuntimeError, match='before any write'):
            writer.with_blob_uri_reader_factory(None)
        messages = writer.prepare_commit(True, 1) if stream else writer.prepare_commit()
        commit = builder.new_commit()
        commit.commit(1, messages) if stream else commit.commit(messages)
        assert pa.Table.from_batches(context.sql(
            'SELECT id, payload FROM paimon.consumer.t ORDER BY id')).to_pydict() == {
                'id': [1, 2, 3], 'payload': [b'012', b'34', b'012']}
        assert factory.opens == factory.closes == (2 if no_seek else 1)
    finally:
        writer.close()


@pytest.mark.parametrize('stream', [False, True])
def test_live_rows_share_core_uri_copy_and_release_inputs(tmp_path, stream):
    context, table = _table(tmp_path)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    factory = ReaderFactory()
    calls = []

    class Payload:
        def __init__(self, body):
            self.body = body

        def new_input_stream(self):
            calls.append(self.body)
            return io.BytesIO(self.body)

    writer = builder.new_write().with_blob_uri_reader_factory(factory)
    commit = builder.new_commit()
    try:
        row = {'id': 1, 'payload': Payload(b'live')}
        ref = weakref.ref(row['payload'])
        writer.write_row(row)
        assert row['payload'] is ref()
        del row
        gc.collect()
        assert ref() is None
        writer.write_row({'id': 2, 'payload': descriptor(2, 3)})
        messages = writer.prepare_commit(1) if stream else writer.prepare_commit()
        commit.commit(1, messages) if stream else commit.commit(messages)

        update = builder.new_update().with_blob_uri_reader_factory(factory)
        source = [{'id': 1, 'payload': Payload(b'shadowed')},
                  {'id': 1, 'payload': Payload(b'matched')},
                  {'id': 3, 'payload': descriptor(0, 2)}]
        messages = update.upsert_by_key(source, ['id'])
        assert isinstance(source[1]['payload'], Payload)
        commit = builder.new_commit()
        commit.commit(2, messages) if stream else commit.commit(messages)
        assert calls == [b'live', b'matched']
        assert factory.opens == factory.closes == 2
        assert pa.Table.from_batches(context.sql(
            'SELECT id, payload FROM paimon.consumer.t ORDER BY id')).to_pydict() == {
                'id': [1, 2, 3], 'payload': [b'matched', b'234', b'01']}
    finally:
        writer.close()
        commit.close()


def test_custom_uri_read_error_preserves_original_exception_and_closes_once(tmp_path):
    _, table = _table(tmp_path)
    writer = table.new_batch_write_builder().new_write()
    factory = ReaderFactory()
    factory.failure = LookupError('opaque source failed')
    try:
        writer.with_blob_uri_reader_factory(factory)
        data = pa.record_batch([pa.array([1], type=pa.int32()),
                                pa.array([descriptor(0, 3)], type=pa.large_binary())],
                               names=['id', 'payload'])
        with pytest.raises(LookupError) as caught:
            writer.write_arrow(data)
        assert caught.value is factory.failure
        assert factory.opens == factory.closes == 1
    finally:
        writer.close()
    assert not list(tmp_path.rglob('*.blob'))


@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('source', ['unused', 'shared_reader', 'separate_reader'])
def test_uri_callback_cycles_release_every_reference_and_close_once(
        tmp_path, monkeypatch, stream, source):
    context, table = _table(tmp_path)
    references = []
    closes = []
    unraisable = []
    monkeypatch.setattr(sys, 'unraisablehook',
                        lambda event: unraisable.append(str(event.exc_value)))

    class Stream:
        def __init__(self):
            self.buffer = io.BytesIO(b'0123456789')

        def read(self, length):
            return self.buffer.read(length)

        def seek(self, offset):
            return self.buffer.seek(offset)

        def close(self):
            closes.append(threading.get_ident())
            # Cleanup callbacks may call Native without nesting its runtime.
            context.sql('SELECT 1')
            self.buffer.close()

    class Reader:
        def __init__(self, writer):
            self.writer = writer
            references.append(weakref.ref(self))

        def new_input_stream(self, uri):
            value = Stream()
            value.writer = self.writer
            references.append(weakref.ref(value))
            return value

    class Factory(Reader):
        def create(self, uri):
            return Reader(self.writer) if source == 'separate_reader' else self

    def cycle():
        builder = (table.new_stream_write_builder() if stream
                   else table.new_batch_write_builder())
        writer = builder.new_write()
        factory = Factory(writer)
        writer.with_blob_uri_reader_factory(factory)
        if source != 'unused':
            writer.write_arrow(_batch([1], [descriptor(0, 3)]))

    gc.collect()
    enabled = gc.isenabled()
    gc.disable()
    try:
        cycle()
        collector = threading.Thread(target=gc.collect)
        collector.start()
        collector.join()
        assert unraisable == []
        assert all(reference() is None for reference in references)
        assert closes == ([] if source == 'unused' else [collector.ident])
    finally:
        for reference in references:
            value = reference()
            if value is not None:
                value.writer.close()
        gc.collect()
        if enabled:
            gc.enable()


@pytest.mark.parametrize('stream', [False, True])
def test_uri_references_retire_after_prepare_and_rejected_replacement(tmp_path, stream):
    _, table = _table(tmp_path)
    builder = (table.new_stream_write_builder() if stream
               else table.new_batch_write_builder())
    writer = builder.new_write()
    readers = []
    streams = []

    class Reader(ReaderFactory):
        def new_input_stream(self, uri):
            value = super().new_input_stream(uri)
            streams.append(weakref.ref(value))
            return value

    class Factory:
        def create(self, uri):
            reader = Reader()
            readers.append(weakref.ref(reader))
            return reader

    factory = Factory()
    writer.with_blob_uri_reader_factory(factory)
    try:
        replacement = Factory()
        retired = weakref.ref(factory)
        del factory
        writer.with_blob_uri_reader_factory(replacement)
        assert retired() is None
        retired = weakref.ref(replacement)
        del replacement
        writer.with_blob_uri_reader_factory(None)
        assert retired() is None
        writer.with_blob_uri_reader_factory(Factory())
        writer.write_arrow(_batch([1], [descriptor(0, 3)]))
        assert readers[0]() is not None
        assert streams[0]() is not None
        rejected = Factory()
        retired = weakref.ref(rejected)
        with pytest.raises(RuntimeError, match='before any write'):
            writer.with_blob_uri_reader_factory(rejected)
        del rejected
        assert retired() is None
        writer.prepare_commit(True, 1) if stream else writer.prepare_commit()
        gc.collect()
        assert all(reference() is None for reference in readers + streams)
    finally:
        writer.close()
    rejected = Factory()
    retired = weakref.ref(rejected)
    with pytest.raises(RuntimeError, match='closed'):
        writer.with_blob_uri_reader_factory(rejected)
    del rejected
    assert retired() is None


def _update_table(tmp_path):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.blobs')
    context.sql("""CREATE TABLE paimon.blobs.t (id INT, payload BLOB) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'blob.copy-buffer-size' = '2 B')""")
    return context, PaimonCatalog({'warehouse': str(tmp_path)}).get_table('blobs.t')


@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('configure_on_writer', [False, True])
def test_row_updates_release_live_blobs_and_keep_configured_reader(tmp_path, stream, configure_on_writer):
    context, table = _update_table(tmp_path)
    builder = table.new_batch_write_builder()
    seed = builder.new_write()
    try:
        seed.write_arrow(_batch([0, 1], [b'old', b'old']))
        builder.new_commit().commit(seed.prepare_commit())
    finally:
        seed.close()
    ids = pa.Table.from_batches(context.sql(
        'SELECT "_ROW_ID" FROM paimon.blobs.t ORDER BY id')).column(0).to_pylist()
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    configured = ReaderFactory()
    update = builder.new_update()
    if not configure_on_writer:
        update.with_blob_uri_reader_factory(configured)
    writer = update.new_update_by_row_id(7) if stream else update.new_update_by_row_id()
    if configure_on_writer:
        writer.with_blob_uri_reader_factory(configured)

    class Payload:
        def __init__(self, body):
            self.body = body

        def new_input_stream(self):
            if self.body is None:
                raise OSError('live reader failed')
            return io.BytesIO(self.body)

    failing = Payload(None)
    failed = weakref.ref(failing)
    with pytest.raises(OSError, match='live reader failed'):
        writer.update_row_columns({'payload': failing}, [ids[0]], ['payload'])
    del failing
    gc.collect()
    assert failed() is None
    assert configured.opens == 0

    row = {'payload': Payload(b'live')}
    live = weakref.ref(row['payload'])
    messages = writer.update_rows_columns(
        [row, {'payload': descriptor(2, 4)}], [[ids[0]], [ids[1]]], ['payload'])
    assert row['payload'] is live()
    del row
    gc.collect()
    assert live() is None
    commit = builder.new_commit()
    try:
        commit.commit(7, messages) if stream else commit.commit(messages)
    finally:
        commit.close()
    assert configured.opens == configured.closes == 1
    assert _read(context) == {'id': [0, 1], 'payload': [b'live', b'2345']}


def _reference(uri, offset=0, length=-1):
    encoded = uri.encode('utf-8')
    return (struct.pack('<BQi', 2, 0x424C4F4244455343, len(encoded)) + encoded
            + struct.pack('<qq', offset, length))


def _batch(ids, values):
    return pa.record_batch([pa.array(ids, type=pa.int32()), pa.array(values, type=pa.large_binary())],
                           names=['id', 'payload'])


def _read(context):
    return pa.Table.from_batches(context.sql('SELECT id, payload FROM paimon.blobs.t ORDER BY id')).to_pydict()


@pytest.mark.parametrize('stream', [False, True])
def test_scoped_blob_factory_keeps_native_file_references(tmp_path, stream):
    context, table = _update_table(tmp_path)
    source = tmp_path / 'source'
    source.write_bytes(b'prefixREFERENCEDsuffix')
    streams = []
    selected = []

    class Reader:
        def new_input_stream(self, uri):
            assert uri == 'custom://object'
            value = io.BytesIO(b'OBJECT')
            streams.append(value)
            return value

    class Factory:
        def _supports_uri(self, uri):
            selected.append(uri)
            return uri.startswith('custom://')

        def create(self, uri):
            assert uri == 'custom://object', 'Native references must not be delegated to Python'
            return Reader()

    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.with_blob_uri_reader_factory(Factory())
        writer.write_arrow(_batch([0, 1], [_reference('custom://object'), _reference(source.as_uri(), 6, 10)]))
        assert len(streams) == 1 and streams[0].closed
        messages = writer.prepare_commit(True, 7) if stream else writer.prepare_commit()
        commit = builder.new_commit()
        commit.commit(7, messages) if stream else commit.commit(messages)
        assert selected == ['custom://object', source.as_uri()]
        assert _read(context) == {'id': [0, 1], 'payload': [b'OBJECT', b'REFERENCED']}
    finally:
        writer.close()


@pytest.mark.parametrize('stream, operation', [
    (False, 'merge'), (True, 'merge'), (False, 'row_id'), (True, 'row_id'),
    (False, 'grouped_row_id'), (False, 'incremental'), (True, 'incremental'),
    (False, 'upsert'), (True, 'upsert'),
    (False, 'predicate_scalar'), (True, 'predicate_scalar'),
    (False, 'predicate_array'), (True, 'predicate_array'),
])
@pytest.mark.parametrize('failure_stage', ['select', 'create'])
def test_update_factory_errors_keep_identity_and_existing_data(tmp_path, stream, operation, failure_stage):
    context, table = _update_table(tmp_path)
    seed_builder = table.new_batch_write_builder()
    seed = seed_builder.new_write()
    try:
        seed.write_arrow(_batch([0], [b'old']))
        seed_builder.new_commit().commit(seed.prepare_commit())
    finally:
        seed.close()
    row_id = context.sql('SELECT "_ROW_ID" FROM paimon.blobs.t')[0].column(0)[0].as_py()
    error = OSError('original factory failure')
    calls = []
    source_file = tmp_path / 'source'
    source_file.write_bytes(b'native-readable')

    class Factory:
        def _supports_uri(self, uri):
            calls.append('select')
            if failure_stage == 'select':
                raise error
            return True

        def create(self, uri):
            calls.append('create')
            if failure_stage == 'select':
                pytest.fail('Selection errors must not fall back to any reader')
            raise error

    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update()
    assert update.with_blob_uri_reader_factory(Factory()) is update
    reference = _reference(source_file.as_uri())
    source = pa.Table.from_batches([_batch([0], [reference])])
    data = pa.table({'_ROW_ID': [row_id], 'payload': pa.array([reference], type=pa.large_binary())})
    extra = {'commit_identifier': 7} if stream else {}
    with pytest.raises(OSError) as caught:
        if operation == 'merge':
            update.merge_into(source, on=[('id', 'id')], when_matched=[
                WhenMatched.update({'payload': MergeAssignment.source_column('payload')}),
            ], when_not_matched=[], **extra)
        elif operation == 'row_id':
            update.update_by_arrow_with_row_id(data, **extra)
        elif operation == 'grouped_row_id':
            update.update_by_arrow_batches_with_row_id([data], **extra)
        elif operation == 'incremental':
            update.new_update_by_row_id(**extra).update_columns(data, ['payload'])
        elif operation.startswith('predicate_'):
            value = (reference if operation == 'predicate_scalar'
                     else pa.array([reference], type=pa.large_binary()))
            update.update_by_predicate(None, {'payload': value}, **extra)
        else:
            update.with_update_type(['payload']).upsert_by_key(source, ['id'])
    assert caught.value is error
    assert calls == (['select'] if failure_stage == 'select' else ['select', 'create'])
    assert _read(context) == {'id': [0], 'payload': [b'old']}


@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('assignment', ['scalar', 'array', 'callable'])
def test_predicate_updates_share_blob_factory_across_matched_file_groups(tmp_path, stream, assignment):
    context, table = _update_table(tmp_path)
    for ids, values in [([0, 1], [b'old-0', b'old-1']), ([2], [b'old-2'])]:
        builder = table.new_batch_write_builder()
        seed = builder.new_write()
        try:
            seed.write_arrow(_batch(ids, values))
            builder.new_commit().commit(seed.prepare_commit())
        finally:
            seed.close()
    factory = ReaderFactory()
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update()
    assert update.with_blob_uri_reader_factory(factory) is update
    reference = descriptor(2, -1)
    read_columns = None
    if assignment == 'scalar':
        value = reference
    elif assignment == 'array':
        value = pa.array([reference, reference], type=pa.large_binary())
    else:
        def value(rows):
            assert rows.column_names == ['id', '_ROW_ID']
            return pa.array([reference] * rows.num_rows, type=pa.large_binary())
        read_columns = ['id']
    extra = {'commit_identifier': 7} if stream else {}
    messages = update.update_by_predicate(
        {'method': 'greaterOrEqual', 'field': 'id', 'literals': [1]},
        {'payload': value}, read_columns=read_columns, **extra)
    assert factory.opens == factory.closes == 2
    commit = builder.new_commit()
    commit.commit(7, messages) if stream else commit.commit(messages)
    assert _read(context) == {'id': [0, 1, 2], 'payload': [b'old-0', b'23456789', b'23456789']}
