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

import json
import math
import struct
from datetime import datetime, timezone

import pyarrow as pa
import pytest

from pypaimon_rust import PaimonCatalog, RowIdExistenceConflict, RowIdPlan, RowIdRewriteGroup


@pytest.fixture
def catalog(tmp_path):
    catalog = PaimonCatalog({'warehouse': str(tmp_path)})
    catalog.create_database('d')
    return catalog


def make_table(catalog, fields, options=None, name='t'):
    schema = {
        'fields': [dict(id=i, name=k, type=v) for i, (k, v) in enumerate(fields.items())],
        'primaryKeys': [],
        'partitionKeys': [],
        'options': {
            'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
            'compaction.min.file-num': '2', 'write-only': 'true', 'bucket': '-1',
            **(options or {}),
        },
    }
    catalog.create_table(f'd.{name}', json.dumps(schema))
    return catalog.get_table(f'd.{name}')


def ints(*values):
    return pa.array(values, pa.int32())


def blobs(*values):
    return pa.array(values, pa.large_binary())


def append(table, **columns):
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.write_arrow(pa.record_batch(columns))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()


def stage(table, *updates):
    builder = table.new_batch_write_builder()
    updater = builder.new_update().new_update_by_row_id()
    for row_id, fields in updates:
        messages = updater.update_columns(pa.table({'_ROW_ID': [row_id], **fields}), list(fields))
    return builder.new_commit(), messages


def compact(table):
    table.new_compact_builder().execute()
    assert len(RowIdPlan(table.new_read_builder().new_scan().plan(all_files=True)).groups()) == 1


def rows(table):
    builder = table.new_read_builder()
    stream = builder.new_read().read_arrow(builder.new_scan().plan().splits())
    return pa.Table.from_batches(list(stream)).sort_by('id').to_pylist()


def diff_ids(table, start, end):
    builder = table.new_read_builder().with_projection(['id'])
    plan = builder.new_incremental_scan(start, end, 'diff').plan()
    return [value for batch in builder.new_read().read(plan.splits())
            for value in batch.column('id').to_pylist()]


@pytest.mark.parametrize('has_plan', [True, False])
def test_de_diff_checks_reassignment_history_after_compaction(catalog, has_plan):
    from pathlib import Path
    from pypaimon_rust import Table

    table = make_table(catalog, {'id': 'INT'})
    append(table, id=ints(1))
    append(table, id=ints(2))
    compact(table)
    assert diff_ids(table, 1, 3) == [2]

    # The compacted file no longer shares a name with the original. Simulate
    # both forms of reassignment in the intermediate snapshot header.
    snapshots = Path(table.location()) / 'snapshot'
    path = snapshots / 'snapshot-2'
    snapshot = json.loads(path.read_text())
    if has_plan:
        snapshot['properties'] = {'row-id-reassign.plan': 'plan-file'}
    else:
        first = json.loads((snapshots / 'snapshot-1').read_text())
        snapshot.update(commitKind='OVERWRITE', deltaRecordCount=0,
                        deltaManifestList=first['baseManifestList'],
                        deltaManifestListSize=first.get('baseManifestListSize'))
    path.write_text(json.dumps(snapshot))
    with pytest.raises(ValueError, match='row ID reassignment'):
        diff_ids(Table.from_path(table.location(), options={}), 1, 3)


@pytest.mark.parametrize('nested', [False, True])
def test_de_diff_compares_map_entries_by_key(catalog, nested):
    kind = {'type': 'MAP', 'key': 'STRING NOT NULL', 'value': 'INT'}
    if nested:
        kind = {'type': 'ARRAY', 'element': kind}
    table = make_table(catalog, {'id': 'INT', 'm': kind})

    def as_map(*entries):
        dtype = pa.map_(pa.string(), pa.int32())
        if nested:
            return pa.array([[list(entries)]], pa.list_(dtype))
        return pa.array([list(entries)], dtype)

    append(table, id=ints(1), m=as_map(('a', 1), ('b', 2)))
    commit, messages = stage(table, (0, {'m': as_map(('b', 2), ('a', 1))}))
    commit.commit(messages)
    assert diff_ids(table, 1, 2) == []
    commit, messages = stage(table, (0, {'m': as_map(('b', 3), ('a', 1))}))
    commit.commit(messages)
    assert diff_ids(table, 1, 3) == [1]


def test_de_diff_compares_nested_map_keys(catalog):
    key = {'type': 'MAP', 'key': 'STRING NOT NULL', 'value': 'INT', 'nullable': False}
    table = make_table(catalog, {'id': 'INT', 'm': {'type': 'MAP', 'key': key, 'value': 'INT'}})

    def as_map(*entries):
        return pa.array([[(list(entries), 3)]], pa.map_(pa.map_(pa.string(), pa.int32()), pa.int32()))

    append(table, id=ints(1), m=as_map(('a', 1), ('b', 2)))
    commit, messages = stage(table, (0, {'m': as_map(('b', 2), ('a', 1))}))
    commit.commit(messages)
    assert diff_ids(table, 1, 2) == []
    commit, messages = stage(table, (0, {'m': as_map(('b', 5), ('a', 1))}))
    commit.commit(messages)
    assert diff_ids(table, 1, 3) == [1]


@pytest.mark.parametrize('change', ['drop', 'recreate', 'widen', 'add', 'rename'])
def test_de_diff_validates_schema_before_comparison_projection(catalog, change):
    table = make_table(catalog, {'id': 'INT', 'v': 'INT', 'old': 'INT'})
    append(table, id=ints(1), v=ints(10), old=ints(7))
    drop = dict(action='dropColumn', fieldNames=['old'])
    changes = {
        'drop': [drop],
        'recreate': [drop, dict(action='addColumn', fieldNames=['old'], dataType='INT')],
        'widen': [dict(action='updateColumnType', fieldNames=['old'], newDataType='BIGINT')],
        'add': [dict(action='addColumn', fieldNames=['new'], dataType='INT')],
        'rename': [dict(action='renameColumn', fieldNames=['old'], newName='new')],
    }
    catalog.alter_table('d.t', json.dumps(changes[change]))
    table = catalog.get_table('d.t')
    commit, messages = stage(table, (0, {'v': ints(11)}))
    commit.commit(messages)
    if change in ('add', 'rename'):
        assert diff_ids(table, 1, 2) == [1]
    else:
        with pytest.raises(ValueError, match='incompatible schemas'):
            diff_ids(table, 1, 2)


def _configured_diff(table, **options):
    builder = table.new_read_builder({'incremental-between-scan-mode': 'diff', **options}).with_projection(['id'])
    plan = builder.new_scan().plan()
    return sorted(row['id'] for batch in builder.new_read().read(plan.splits()) for row in batch.to_pylist())


def test_de_diff_timestamp_before_first_retained_snapshot(catalog):
    from pathlib import Path

    table = make_table(catalog, {'id': 'INT'})
    for i in (5, 7, 9):
        append(table, id=ints(i))
    window = {'incremental-between-timestamp': '0,4102444800000'}
    assert _configured_diff(table, **window) == [5, 7, 9]
    for empty in ('0,1', '0,0', '4102444800000,4102444801000'):
        assert _configured_diff(table, **{'incremental-between-timestamp': empty}) == []
    with pytest.raises(ValueError, match='out of available range'):
        diff_ids(table, 0, 3)
    snapshots = Path(table.location()) / 'snapshot'
    (snapshots / 'snapshot-1').unlink()
    (snapshots / 'EARLIEST').write_text('2')
    assert _configured_diff(table, **window) == [9]


def test_de_diff_rejects_external_index_for_implicit_tag_window(catalog):
    from pypaimon_rust import GlobalIndexResult

    table = make_table(catalog, {'id': 'INT'})
    append(table, id=ints(5))
    append(table, id=ints(7))
    table.create_tag('start_a', 1)
    table.create_tag('end_b', 2)
    builder = table.new_read_builder({'incremental-between': 'start_a,end_b'})
    for ranges in ([], [(0, 0)]):
        with pytest.raises(NotImplementedError, match='supplied index results'):
            builder.new_scan().with_global_index_result(GlobalIndexResult.from_row_ranges(ranges)).plan()
    # A deliberate row-ID selection remains valid.
    assert not builder.with_row_ranges([(0, 0)]).new_scan().plan().splits()


def test_de_diff_checks_updates_to_dropped_columns(catalog):
    table = make_table(catalog, {'id': 'INT', 'old': 'INT'})
    append(table, id=ints(1), old=ints(7))
    commit, messages = stage(table, (0, {'old': ints(8)}))
    commit.commit(messages)
    catalog.alter_table('d.t', json.dumps([dict(action='dropColumn', fieldNames=['old'])]))
    table = catalog.get_table('d.t')
    append(table, id=ints(2))
    with pytest.raises(ValueError, match='incompatible schemas'):
        diff_ids(table, 1, 3)


def test_de_diff_uses_historical_video_declaration(catalog):
    table = make_table(catalog, {'id': 'INT', 'v': 'INT'})
    append(table, id=ints(1), v=ints(7))
    commit, messages = stage(table, (0, {'v': ints(8)}))
    commit.commit(messages)
    catalog.alter_table('d.t', json.dumps([
        dict(action='dropColumn', fieldNames=['v']),
        dict(action='addColumn', fieldNames=['v'], dataType='BLOB', comment='__VIDEO_FRAME_FIELD'),
    ]))
    assert diff_ids(catalog.get_table('d.t'), 1, 2) == [1]


@pytest.mark.parametrize('as_descriptor', ['true', 'false'])
def test_de_diff_compares_external_descriptors_before_opening(catalog, as_descriptor):
    from test_blob_uri_reader import descriptor

    table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'},
                       {'blob-descriptor-field': 'payload'})
    append(table, id=ints(1), payload=blobs(descriptor(0, 4)))
    for length in (4, 5):
        commit, messages = stage(table, (0, {'payload': blobs(descriptor(0, length))}))
        commit.commit(messages)
    view = table.copy({'blob-as-descriptor': as_descriptor})
    assert diff_ids(view, 1, 2) == []
    assert diff_ids(view, 1, 3) == [1]


def test_de_diff_reads_equal_length_external_payloads(catalog, tmp_path):
    payload = tmp_path / 'payload.bin'
    payload.write_bytes(b'abcabcxyz')
    uri = payload.as_uri().encode()

    def at(offset):
        header = struct.pack('<BQi', 2, 0x424C4F4244455343, len(uri))
        return blobs(header + uri + struct.pack('<qq', offset, 3))

    table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'},
                       {'blob-descriptor-field': 'payload'})
    append(table, id=ints(1), payload=at(0))
    for offset in (3, 6):
        commit, messages = stage(table, (0, {'payload': at(offset)}))
        commit.commit(messages)
    assert diff_ids(table, 1, 2) == []
    assert diff_ids(table, 1, 3) == [1]


def test_de_diff_omitted_write_cols_exclude_dedicated_blob(catalog, tmp_path):
    table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'},
                       {'data-evolution.write-cols-optimization.enabled': 'true'})
    append(table, id=ints(1), payload=blobs(b'a'))
    commit, messages = stage(table, (0, {'id': ints(90)}))
    commit.commit(messages)
    # The normal file has no write_cols. It cannot have updated the dedicated BLOB.
    blob, = tmp_path.rglob('*.blob')
    blob.unlink()
    assert diff_ids(table, 1, 2) == [90]


def test_de_diff_tag_endpoints_survive_snapshot_expiration(catalog):
    from pathlib import Path

    table = make_table(catalog, {'id': 'INT'})
    append(table, id=ints(5))
    append(table, id=ints(7))
    table.create_tag('start_a', 1)
    table.create_tag('end_b', 2)
    window = {'incremental-between': 'start_a,end_b'}
    assert _configured_diff(table, **window) == [7]
    with pytest.raises(NotImplementedError, match='DIFF'):
        _configured_diff(table, **window, **{'incremental-between-tag-to-snapshot': 'true'})
    append(table, id=ints(9))
    snapshots = Path(table.location()) / 'snapshot'
    for i in (1, 2):
        (snapshots / f'snapshot-{i}').unlink()
    (snapshots / 'EARLIEST').write_text('3')
    assert _configured_diff(table, **window) == [7]


def test_de_diff_rejects_distinct_tags_with_same_id(catalog):
    from pathlib import Path

    table = make_table(catalog, {'id': 'INT'})
    append(table, id=ints(5))
    table.create_tag('first', 1)
    table.create_tag('second', 1)
    window = {'incremental-between': 'first,second'}
    assert _configured_diff(table, **window) == []
    builder = table.new_read_builder({**window, 'incremental-between-scan-mode': 'diff'})
    assert builder.new_scan().plan().snapshot_id() is None
    path = Path(table.location()) / 'tag/tag-second'
    tag = json.loads(path.read_text())
    tag['logOffsets'] = {'0': 42}
    path.write_text(json.dumps(tag))
    assert _configured_diff(table, **window) == []
    tag['commitUser'] = 'another-writer'
    path.write_text(json.dumps(tag))
    with pytest.raises(ValueError, match='different snapshots with the same ID'):
        _configured_diff(table, **window)


@pytest.mark.parametrize('ranges,expected', [([], []), ([(1, 1)], [2]), (None, [2])])
def test_de_diff_prunes_unrequested_blob_changes(catalog, ranges, expected):
    from test_blob_uri_reader import descriptor

    table = make_table(catalog, {'id': 'INT', 'v': 'INT', 'payload': 'BLOB'},
                       {'blob-descriptor-field': 'payload'})
    append(table, id=ints(1), v=ints(3), payload=blobs(descriptor(0, 4)))
    append(table, id=ints(2), v=ints(4), payload=blobs(descriptor(4, 4)))
    commit, messages = stage(table, (0, {'payload': blobs(descriptor(8, 4))}))
    commit.commit(messages)
    commit, messages = stage(table, (1, {'v': ints(8)}))
    commit.commit(messages)
    builder = table.new_read_builder().with_projection(['id'])
    if ranges is None:
        # End-group stats can exclude the inaccessible BLOB even without a row-ID selection.
        builder.with_filter({'method': 'equal', 'field': 'id', 'literals': [2]})
    else:
        builder.with_row_ranges(ranges)
    plan = builder.new_incremental_scan(2, 4, 'diff').plan()
    assert [row['id'] for b in builder.new_read().read(plan.splits()) for row in b.to_pylist()] == expected


@pytest.mark.parametrize('as_descriptor', ['true', 'false'])
def test_de_diff_compares_video_frames_through_blob_views(catalog, tmp_path, as_descriptor):
    from pypaimon_rust.data import VideoFrameDescriptor

    def view(row_id):
        return struct.pack('<BQi5siq', 1, 0x424C4F4256494557, 5, b'd.src', 1, row_id)

    schema = {'id': 'INT', 'payload': 'BLOB'}
    src = make_table(catalog, schema, {'video-frame-field': 'payload'}, name='src')
    frames = []
    for name, index, data in [('a', 0, b'abc'), ('a', 1, b'abc'), ('b', 1, b'abc'), ('c', 1, b'xyz')]:
        video = tmp_path / f'{name}.mp4'
        video.write_bytes(data)
        frames.append(VideoFrameDescriptor(video.as_uri(), 0, 3, index).serialize())
    append(src, id=ints(1, 2, 3, 4), payload=blobs(*frames))
    table = make_table(catalog, schema, {'blob-view-field': 'payload'})
    append(table, id=ints(1), payload=blobs(view(0)))
    for i, expected in [(1, [1]), (2, []), (3, [1])]:
        commit, messages = stage(table, (0, {'payload': blobs(view(i))}))
        commit.commit(messages)
        assert diff_ids(table.copy({'blob-as-descriptor': as_descriptor}), i, i + 1) == expected


def test_de_diff_avoids_unprojected_insert_payloads(catalog):
    from test_blob_uri_reader import descriptor

    table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'},
                       {'blob-descriptor-field': 'payload', 'deletion-vectors.enabled': 'true'})
    append(table, id=ints(1), payload=blobs(descriptor(0, 5)))
    append(table, id=ints(2, 3), payload=blobs(descriptor(5, 5), descriptor(10, 5)))
    assert diff_ids(table, 1, 2) == [2, 3]
    builder = table.new_batch_write_builder()
    builder.new_commit().commit(builder.new_update().delete_by_row_id([1]))
    assert diff_ids(table, 1, 3) == [3]
    # Only visibility changed. Comparing row IDs needs no payload reader.
    assert diff_ids(table, 2, 3) == []


@pytest.mark.parametrize('as_descriptor', ['true', 'false'])
def test_de_diff_skips_unchanged_blob_on_partial_update(catalog, as_descriptor):
    from test_blob_uri_reader import descriptor

    table = make_table(catalog, {'id': 'INT', 'v': 'INT', 'payload': 'BLOB'},
                       {'blob-descriptor-field': 'payload'})
    append(table, id=ints(1, 2), v=ints(10, 20),
           payload=blobs(descriptor(0, 5), descriptor(5, 5)))
    commit, messages = stage(table, (0, {'v': ints(11)}))
    commit.commit(messages)
    assert diff_ids(table.copy({'blob-as-descriptor': as_descriptor}), 1, 2) == [1]


def test_de_diff_compares_blob_values_before_descriptor_projection(catalog):
    table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'})
    append(table, id=ints(1), payload=blobs(b'abc'))
    commit, messages = stage(table, (0, {'payload': blobs(b'abc')}))
    commit.commit(messages)
    assert diff_ids(table.copy({'blob-as-descriptor': 'true'}), 1, 2) == []


def rewrite_text_column(catalog, tmp_path, fmt, kind, dtype, neighbors, update):
    table = make_table(catalog, {'id': 'INT', 'v': kind},
                       {'file.format': fmt, 'file.compression': 'none'})
    append(table, id=ints(1), v=pa.array([neighbors[0]], dtype))
    append(table, id=ints(*range(2, 2 + len(neighbors))), v=pa.array(neighbors, dtype))
    commit, messages = stage(table, (0, {'v': pa.array([update], dtype)}))
    compact(table)
    files = set(tmp_path.rglob(f'data-*.{fmt}'))
    commit.commit(messages)

    # Check the expanded partial file against Java's text representation.
    (replacement,) = set(tmp_path.rglob(f'data-*.{fmt}')) - files
    lines = replacement.read_text().removesuffix('\n').split('\n')[1:]
    tokens = [json.loads(line)['v'] for line in lines] if fmt == 'json' else lines
    return tokens, [row['v'] for row in rows(table)]


def test_rewrite_quotes_blank_csv_values(catalog, tmp_path):
    # The id keeps the original CSV line non-blank. The partial file only contains v.
    neighbors = ['  ', '\t', '\u001c', '', None]
    tokens, values = rewrite_text_column(catalog, tmp_path, 'csv', 'STRING', pa.string(),
                                         neighbors, 'new')
    assert tokens == ['"  "', '"\t"', '"\u001c"', '""', '']
    assert values == ['new', *neighbors]


CSV_NO_QUOTES = {'csv.quote-character': '\0', 'csv.escape-character': '\0'}


@pytest.mark.parametrize('fmt,options,neighbor,lossless', [
    ('text', {}, 'abc\ndef', False), ('text', {}, 'abc\rdef', False), ('text', {}, None, False),
    ('text', {'text.line-delimiter': '||'}, 'a||b', False),
    ('text', {'text.line-delimiter': '||'}, 'a|', False),
    ('text', {'text.line-delimiter': '||'}, 'abc\ndef', True), ('text', {}, '', True),
    ('csv', CSV_NO_QUOTES, 'a,b', False), ('csv', CSV_NO_QUOTES, '\0start', True),
    ('csv', {**CSV_NO_QUOTES, 'csv.null-literal': 'N,A'}, None, False),
    ('csv', {**CSV_NO_QUOTES, 'csv.null-literal': 'N\nA'}, None, False),
    ('csv', {**CSV_NO_QUOTES, 'csv.null-literal': 'v', 'csv.include-header': 'true'}, 'ok', True),
    ('json', {'json.line-delimiter': '||'}, 'a||b', False),
    ('json', {'json.line-delimiter': '||'}, 'a|', True),
    # The first match can start in the JSON string and end in the appended separator.
    ('json', {'json.line-delimiter': 'a"}a"}'}, 'a', False),
])
def test_rewrite_text_neighbors(catalog, fmt, options, neighbor, lossless):
    table = make_table(catalog, {'id': 'INT', 'v': 'STRING'}, options)
    append(table, id=ints(1), v=pa.array(['old']))
    append(table, id=ints(2, 3), v=pa.array([neighbor, 'xyz']))
    writer = table.copy({'file.format': fmt, 'file.compression': 'none'})
    commit, messages = stage(writer, (0, {'v': pa.array(['new'])}))
    compact(table)
    before = table.latest_snapshot().id()
    if lossless:
        commit.commit(messages)
        assert [row['v'] for row in rows(table)] == ['new', neighbor, 'xyz']
    else:
        with pytest.raises(ValueError, match=fmt.upper()):
            commit.commit(messages)
        assert table.latest_snapshot().id() == before
        assert [row['v'] for row in rows(table)] == ['old', neighbor, 'xyz']


@pytest.mark.parametrize('fmt,kind,values,lossless', [
    ('text', 'STRING', pa.array(['abc\ndef', 'tail']), False),
    ('text', 'STRING', pa.array([None, 'tail']), False),
    ('csv', 'TIMESTAMP(4)', pa.array([123456, 0], pa.timestamp('us')), False),
    ('json', 'TIMESTAMP_LTZ(4)', pa.array([123456, 0], pa.timestamp('us', tz='UTC')), False),
    ('csv', 'TIMESTAMP(6)', pa.array([-62135596800000001, 0], pa.timestamp('us')), False),
    ('csv', 'TIMESTAMP(4)', pa.array([123400, 0], pa.timestamp('us')), True),
])
def test_rewrite_validates_fully_staged_rows_after_format_change(catalog, fmt, kind, values, lossless):
    table = make_table(catalog, {'id': 'INT', 'v': kind}, {'file.format': 'parquet', 'file.compression': 'none'})
    for i in (1, 2):
        append(table, id=ints(i), v=pa.nulls(1, values.type))
    worker = table.new_batch_write_builder().with_commit_user('worker')
    updater = worker.new_update().new_update_by_row_id()
    messages = updater.update_columns(pa.table({'_ROW_ID': [0, 1], 'v': values}), ['v'])
    compact(table)
    before = table.latest_snapshot().id()
    # Every row was staged in Parquet. Recovery must re-encode both in the committer's format.
    writer = table.copy({'file.format': fmt})
    commit = writer.new_batch_write_builder().with_commit_user('worker').new_commit()
    if lossless:
        commit.commit(messages)
        assert [row['v'] for row in rows(table)] == values.to_pylist()
    else:
        with pytest.raises(ValueError, match='TEXT|TIMESTAMP'):
            commit.commit(messages)
        assert table.latest_snapshot().id() == before
        assert [row['v'] for row in rows(table)] == [None, None]


def test_staging_preserves_neighbors_already_in_the_same_group(catalog):
    table = make_table(catalog, {'id': 'INT', 'v': 'STRING'})
    append(table, id=ints(1, 2), v=pa.array(['old', None]))
    writer = table.copy({'file.format': 'text', 'file.compression': 'none'})
    with pytest.raises(ValueError, match='TEXT'):
        stage(writer, (0, {'v': pa.array(['new'])}))
    assert [row['v'] for row in rows(table)] == ['old', None]


@pytest.mark.parametrize('fmt', ['csv', 'json'])
@pytest.mark.parametrize('precision,unit,micros,suffix', [(2, 'ms', 120000, '.12'), (6, 'us', 987, '.000987')])
def test_rewrite_preserves_java_text_timestamp(catalog, tmp_path, fmt, precision, unit, micros, suffix):
    neighbor = datetime(2020, 1, 1, 0, 2, 0, micros, timezone.utc)
    tokens, values = rewrite_text_column(catalog, tmp_path, fmt, f'TIMESTAMP_LTZ({precision})',
                                         pa.timestamp(unit, tz='UTC'), [neighbor], None)
    assert tokens == [neighbor.astimezone().strftime('%Y-%m-%d %H:%M:%S') + suffix]
    assert values == [None, neighbor]


@pytest.mark.parametrize('fmt', ['csv', 'json'])
@pytest.mark.parametrize('kind,dtype', [('FLOAT', pa.float32()), ('DOUBLE', pa.float64())])
def test_rewrite_preserves_java_text_nonfinite(catalog, tmp_path, fmt, kind, dtype):
    tokens, values = rewrite_text_column(catalog, tmp_path, fmt, kind, dtype,
                                         [math.inf, -math.inf, math.nan], 55.0)
    assert tokens == ['Infinity', '-Infinity', 'NaN']
    assert values[:3] == [55.0, math.inf, -math.inf]
    assert math.isnan(values[3])


def test_rewrite_preserves_java_text_nested_json(catalog, tmp_path):
    kind = dict(type='ROW', fields=[dict(id=2, name='ts', type='TIMESTAMP_LTZ(4)'),
                                    dict(id=3, name='items', type=dict(type='ARRAY', element='DOUBLE'))])
    dtype = pa.struct([('ts', pa.timestamp('us', tz='UTC')), ('items', pa.list_(pa.float64()))])
    ts = datetime(2020, 1, 1, 0, 2, 0, 123400, timezone.utc)
    neighbor = {'ts': ts, 'items': [math.inf, None, -math.inf, math.nan, 1.5]}
    update = {'ts': None, 'items': None}
    tokens, values = rewrite_text_column(catalog, tmp_path, 'json', kind, dtype, [neighbor], update)
    assert tokens == [{'ts': ts.astimezone().strftime('%Y-%m-%d %H:%M:%S') + '.1234',
                       'items': ['Infinity', None, '-Infinity', 'NaN', 1.5]}]
    assert values[1]['ts'] == ts
    assert math.isnan(values[1]['items'][3])


def test_distributed_rewrite_tracks_renamed_column(catalog):
    table = make_table(catalog, {'id': 'INT', 'v': 'INT'})
    append(table, id=ints(1), v=ints(10))
    append(table, id=ints(2), v=ints(20))
    _, messages = stage(table, (0, {'v': ints(99)}))
    catalog.alter_table('d.t', json.dumps([
        dict(action='renameColumn', fieldNames=['v'], newName='renamed'),
        dict(action='addColumn', fieldNames=['v'], dataType='INT')]))
    table = catalog.get_table('d.t')
    compact(table)
    commit = table.new_batch_write_builder().new_commit()
    plan = commit.plan_row_id_rewrite(messages, table.latest_snapshot())
    [group] = plan.groups
    assert group.columns == ['renamed']
    read = table.new_read_builder().with_projection(group.columns).new_read()
    assert read.read(group.staged.splits())[0].to_pylist() == [{'renamed': 99}]
    commit.abort(messages)


def test_distributed_rewrite_plans_without_publishing(catalog):
    table = make_table(catalog, {'id': 'INT', 'v': 'INT'},
                       {'data-evolution.row-id-conflict-rewrite.max-size': '0 B'})
    append(table, id=ints(1), v=ints(10))
    append(table, id=ints(2), v=ints(20))
    commit, messages = stage(table, (0, {'v': ints(99)}))
    assert commit.plan_row_id_rewrite(messages, table.latest_snapshot()) is None
    compact(table)
    # A new group in the same bucket must not be sent to the executor.
    append(table, id=ints(3), v=ints(30))
    snapshot = table.latest_snapshot()
    compact(table)
    head = table.latest_snapshot()
    plan = commit.plan_row_id_rewrite(messages, snapshot)
    assert plan.rewritten_file_count == 1
    assert plan.remaining_messages == []
    [group] = plan.groups
    assert isinstance(group, RowIdRewriteGroup)
    assert group.columns == ['v']
    assert group.staged.snapshot_id() == group.current.snapshot_id() == snapshot.id()
    assert [(start, end) for start, end, _ in RowIdPlan(group.current).groups()] == [(0, 1)]
    read = table.new_read_builder().with_projection(['v', '_ROW_ID']).new_read()
    assert read.read(group.staged.splits())[0].to_pylist() == [{'v': 99, '_ROW_ID': 0}]
    assert table.latest_snapshot().id() == head.id()
    commit.abort(messages)


def test_distributed_rewrite_preserves_complete_target_groups(catalog):
    table = make_table(catalog, {'id': 'INT', 'v': 'INT', 'payload': 'BLOB'})
    append(table, id=ints(1), v=ints(10), payload=blobs(b'a'))
    append(table, id=ints(2), v=ints(20), payload=blobs(b'b'))
    commit, messages = stage(table, (0, {'v': ints(99)}))
    compact(table)
    append(table, id=ints(3), v=ints(30), payload=blobs(b'c'))
    plan = commit.plan_row_id_rewrite(messages, table.latest_snapshot())
    [group] = plan.groups
    read = table.new_read_builder().new_read()
    rows = pa.Table.from_batches(read.read(group.current.splits())).sort_by('id')
    assert rows.to_pydict() == {'id': [1, 2], 'v': [10, 20], 'payload': [b'a', b'b']}
    commit.abort(messages)


@pytest.mark.parametrize('other_id', [0, 1])
def test_rewrite_checks_history_on_the_original_ranges(catalog, other_id):
    table = make_table(catalog, {'id': 'INT', 'v': 'INT'})
    append(table, id=ints(1), v=ints(10))
    append(table, id=ints(2), v=ints(20))
    commit, messages = stage(table, (0, {'v': ints(99)}))

    other, changes = stage(table, (other_id, {'v': ints(88)}))
    other.commit(changes)
    compact(table)
    before = table.latest_snapshot().id()
    if other_id == 0:
        with pytest.raises((ValueError, RuntimeError), match='MERGE INTO'):
            commit.plan_row_id_rewrite(messages, table.latest_snapshot())
        with pytest.raises((ValueError, RuntimeError), match='MERGE INTO') as exc:
            commit.commit(messages)
        assert not isinstance(exc.value, RowIdExistenceConflict)
        assert table.latest_snapshot().id() == before
        assert rows(table) == [{'id': 1, 'v': 88}, {'id': 2, 'v': 20}]
    else:
        # Compaction adds the second row to the new file. Its value comes
        # from the compacted snapshot and must survive the first row's update.
        commit.commit(messages)
        assert table.latest_snapshot().id() == before + 1
        assert rows(table) == [{'id': 1, 'v': 99}, {'id': 2, 'v': 88}]


def test_overwrite_removing_rows_keeps_existence_conflict(catalog):
    table = make_table(catalog, {'id': 'INT', 'v': 'INT'})
    append(table, id=ints(1, 2), v=ints(10, 20))
    commit, messages = stage(table, (0, {'v': ints(99)}))
    table.new_batch_write_builder().with_overwrite().new_commit().commit([])
    append(table, id=ints(3), v=ints(30))
    before = table.latest_snapshot().id()
    with pytest.raises(RowIdExistenceConflict, match='firstRowId=0, rowCount=2'):
        commit.commit(messages)
    assert table.latest_snapshot().id() == before
    assert rows(table) == [{'id': 3, 'v': 30}]


@pytest.mark.parametrize('retries', [0, 1])
def test_rewrite_respects_commit_retry_limit(catalog, tmp_path, retries):
    table = make_table(catalog, {'id': 'INT', 'v': 'INT'}, {'commit.max-retries': str(retries)})
    append(table, id=ints(1), v=ints(10))
    append(table, id=ints(2), v=ints(20))
    commit, messages = stage(table, (0, {'v': ints(99)}))
    compact(table)
    before = table.latest_snapshot().id()
    if retries == 0:
        files = set(tmp_path.rglob('*.parquet'))
        assert files
        with pytest.raises(ValueError, match='with 0 retries'):
            commit.commit(messages)
        assert set(tmp_path.rglob('*.parquet')) == files
        assert table.latest_snapshot().id() == before
        assert rows(table) == [{'id': 1, 'v': 10}, {'id': 2, 'v': 20}]
    else:
        commit.commit(messages)
        assert table.latest_snapshot().id() == before + 1
        assert rows(table) == [{'id': 1, 'v': 99}, {'id': 2, 'v': 20}]


def test_rewrite_respects_commit_timeout(catalog):
    table = make_table(catalog, {'id': 'INT', 'v': 'INT'}, {'commit.timeout': '1 ms'})
    # Make the file rewrite span multiple batches and exceed the retry deadline.
    for start in (0, 20_000):
        values = pa.array(range(start, start + 20_000), pa.int32())
        append(table, id=values, v=values)
    commit, messages = stage(table, (0, {'v': ints(99)}))
    compact(table)
    before = table.latest_snapshot().id()
    with pytest.raises(ValueError, match='with 0 retries'):
        commit.commit(messages)
    assert table.latest_snapshot().id() == before


def test_rewrite_preserves_blob_view_pointing_to_null(catalog):
    def view(row_id):
        # BlobView v1, referencing field 1 of d.src.
        return struct.pack('<BQi5siq', 1, 0x424C4F4256494557, 5, b'd.src', 1, row_id)

    schema = {'id': 'INT', 'payload': 'BLOB'}
    src = make_table(catalog, schema, name='src')
    append(src, id=ints(1, 2), payload=blobs(b'first', None))
    table = make_table(catalog, schema, {'blob-view-field': 'payload'})
    for i in range(2):
        append(table, id=ints(i), payload=blobs(view(0)))
    commit, messages = stage(table, (0, {'payload': blobs(view(1))}))
    compact(table)
    commit.commit(messages)

    refs = table.copy({'blob-view.resolve.enabled': 'false', 'blob-as-descriptor': 'true'})
    assert [r['payload'] for r in rows(refs)] == [view(1), view(0)]
    update, new_values = stage(src, (1, {'payload': blobs(b'new')}))
    update.commit(new_values)
    assert [r['payload'] for r in rows(table)] == [b'new', b'first']


def test_rewrite_copies_descriptors_without_opening_the_payload(catalog):
    from test_blob_uri_reader import descriptor

    table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'}, {'blob-descriptor-field': 'payload'})
    for i in range(2):
        append(table, id=ints(i), payload=blobs(descriptor(i, 5)))
    commit, messages = stage(table, (0, {'payload': blobs(descriptor(8, 3))}))
    compact(table)
    commit.commit(messages)
    refs = table.copy({'blob-as-descriptor': 'true'})
    assert [r['payload'] for r in rows(refs)] == [descriptor(8, 3), descriptor(1, 5)]


def test_rewrite_infers_omitted_write_cols_for_normal_file(catalog):
    table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'},
                       {'data-evolution.write-cols-optimization.enabled': 'true'})
    for i in range(2):
        append(table, id=ints(i), payload=blobs(b'a'))
    commit, messages = stage(table, (0, {'id': ints(90)}))
    compact(table)
    commit.commit(messages)
    assert rows(table) == [{'id': 1, 'payload': b'a'}, {'id': 90, 'payload': b'a'}]


def test_rewrite_skips_true_full_schema_files(catalog):
    table = make_table(catalog, {'id': 'INT', 'v': 'INT'},
                       {'data-evolution.write-cols-optimization.enabled': 'true'})
    for i in range(2):
        append(table, id=ints(i), v=ints(i))
    commit, messages = stage(table, (0, {'id': ints(10), 'v': ints(11)}))
    compact(table)
    with pytest.raises(RowIdExistenceConflict):
        commit.commit(messages)
    assert rows(table) == [{'id': 0, 'v': 0}, {'id': 1, 'v': 1}]


@pytest.mark.parametrize('whole_row', [False, True])
def test_rewrite_nested_leaf_preserves_siblings_and_nulls(catalog, whole_row):
    profile = dict(type='ROW', fields=[dict(id=2, name='age', type='INT'),
                                       dict(id=3, name='score', type='INT')])
    table = make_table(catalog, {'id': 'INT', 'profile': profile},
                       {'data-evolution.nested-field.enabled': 'true'})
    for i in range(2):
        values = pa.StructArray.from_arrays([ints(5, None), ints(15, None)],
                                            names=['age', 'score'], mask=pa.array([False, True]))
        append(table, id=ints(2 * i, 2 * i + 1), profile=values)
    updates = [(0, {'profile.age': ints(None)})]
    if whole_row:
        profile = pa.StructArray.from_arrays([ints(7), ints(8)], names=['age', 'score'])
        updates.append((2, {'profile': profile}))
    commit, messages = stage(table, *updates)
    compact(table)
    commit.commit(messages)
    assert [r['profile'] for r in rows(table)] == [
        {'age': None, 'score': 15}, None,
        {'age': 7, 'score': 8} if whole_row else {'age': 5, 'score': 15}, None,
    ]


def test_rewrite_keeps_dotted_top_level_columns_separate(catalog):
    response = dict(type='ROW', fields=[dict(id=3, name='status', type='INT')])
    table = make_table(catalog, {'id': 'INT', 'http.response': response, 'http.response.status': 'INT'},
                       {'data-evolution.nested-field.enabled': 'true'})

    def status(value):
        return pa.StructArray.from_arrays([ints(value)], names=['status'])

    for i in range(2):
        append(table, id=ints(i), **{'http.response': status(10 + i), 'http.response.status': ints(20 + i)})
    commit, messages = stage(table, (0, {'http.response': status(90)}), (1, {'http.response.status': ints(80)}))
    compact(table)
    commit.commit(messages)
    assert rows(table) == [
        {'id': 0, 'http.response': {'status': 90}, 'http.response.status': 20},
        {'id': 1, 'http.response': {'status': 11}, 'http.response.status': 80},
    ]


def test_rewrite_skips_ambiguous_row_expansion(catalog):
    profile = dict(type='ROW', fields=[dict(id=3, name='age', type='INT'),
                                       dict(id=4, name='score.more', type='INT')])
    table = make_table(catalog, {'id': 'INT', 'profile': profile, 'profile.score.more': 'INT'},
                       {'data-evolution.nested-field.enabled': 'true'})

    def value(age, score):
        return pa.StructArray.from_arrays([ints(age), ints(score)], names=['age', 'score.more'])

    for i in range(2):
        append(table, id=ints(i), profile=value(5, 15), **{'profile.score.more': ints(150 + i)})
    commit, messages = stage(table, (0, {'profile': value(90, 91)}), (1, {'profile.age': ints(71)}))
    compact(table)
    before = rows(table)
    with pytest.raises(RowIdExistenceConflict):
        commit.commit(messages)
    assert rows(table) == before


def test_rewrite_overlapping_column_sets_from_adjacent_ranges(catalog):
    table = make_table(catalog, {'id': 'INT', 'x': 'INT', 'y': 'INT'})
    for i in range(2):
        append(table, id=ints(i), x=ints(i), y=ints(5))
    commit, messages = stage(table, (0, {'x': ints(90)}), (1, {'x': ints(70), 'y': ints(100)}))
    compact(table)
    commit.commit(messages)
    assert rows(table) == [{'id': 0, 'x': 90, 'y': 5}, {'id': 1, 'x': 70, 'y': 100}]


def test_rewrite_rejects_duplicate_updates_to_the_same_row(catalog):
    table = make_table(catalog, {'id': 'INT', 'x': 'INT', 'y': 'INT'})
    for i in range(2):
        append(table, id=ints(i), x=ints(i), y=ints(5))
    builder = table.new_batch_write_builder()

    def update(**values):
        updater = builder.new_update().new_update_by_row_id()
        return updater.update_columns(pa.table({'_ROW_ID': [0], **values}), list(values))

    first = update(x=ints(90))
    second = update(x=ints(70), y=ints(100))
    compact(table)
    before = table.latest_snapshot().id()
    with pytest.raises(ValueError, match='duplicate UPDATE'):
        builder.new_commit().commit(first + second)
    assert table.latest_snapshot().id() == before


@pytest.mark.parametrize('sidecars', ['both', 'before', 'after'])
@pytest.mark.parametrize('contents', ['plain', 'descriptor', 'equal'])
def test_de_diff_row_sidecar_blob_bytes(catalog, tmp_path, sidecars, contents):
    from test_blob_uri_reader import _reference

    source = tmp_path / 'source'
    source.write_bytes(b'abcabc')
    if contents == 'descriptor':
        # Distinct raw payloads which would point to identical data if decoded again.
        left, right = (_reference(source.as_uri(), offset, 3) for offset in (0, 3))
    else:
        left, right = b'abc', b'abc' if contents == 'equal' else b'def'
    payload = tmp_path / 'payload'
    payload.write_bytes(left + right)
    first, second = (_reference(payload.as_uri(), offset, len(left)) for offset in (0, len(left)))
    table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'}, {
        'blob-descriptor-field': 'payload', 'data-evolution.row-sidecar.enabled': 'true',
        'data-evolution.row-sidecar.max-selection-ratio': '1'})
    plain = table.copy({'data-evolution.row-sidecar.enabled': 'false'})
    append(plain if sidecars == 'after' else table, id=ints(1, 2), payload=blobs(first, first))
    commit, messages = stage(plain if sidecars == 'before' else table, (0, {'payload': blobs(second)}))
    commit.commit(messages)
    assert len(list(tmp_path.rglob('*.row'))) == (2 if sidecars == 'both' else 1)
    builder = table.new_read_builder().with_projection(['id']).with_row_ranges([(0, 0)])
    plan = builder.new_incremental_scan(1, 2, 'diff').plan()
    actual = [row['id'] for b in builder.new_read().read(plan.splits()) for row in b.to_pylist()]
    assert actual == ([] if contents == 'equal' else [1])


def test_de_diff_skips_unowned_bucket(catalog):
    from test_blob_uri_reader import descriptor

    table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'}, {'blob-descriptor-field': 'payload'})
    append(table, id=ints(1), payload=blobs(descriptor(0, 4)))
    commit, messages = stage(table, (0, {'payload': blobs(descriptor(4, 4))}))
    commit.commit(messages)
    builder = table.new_read_builder().with_projection(['id'])
    assert not builder.new_incremental_scan(1, 2, 'diff').with_shard(1, 2).plan().splits()


@pytest.mark.parametrize('same', [True, False])
def test_de_diff_unknown_length_opens_http_once(catalog, same):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from test_blob_uri_reader import _reference

    calls = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(404 if self.path in calls else 200)
            calls.append(self.path)
            self.end_headers()
            self.wfile.write(b'x' * (1024 * 1024 + 3))
            self.wfile.write(b'a' if same or self.path == '/a' else b'b')

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            a, b = (_reference(f'http://127.0.0.1:{server.server_port}/{name}', 3) for name in 'ab')
            table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'}, {'blob-descriptor-field': 'payload'})
            append(table, id=ints(1), payload=blobs(a))
            commit, messages = stage(table, (0, {'payload': blobs(b)}))
            commit.commit(messages)
            assert diff_ids(table, 1, 2) == ([] if same else [1])
            assert sorted(calls) == ['/a', '/b']
        finally:
            server.shutdown()
            thread.join()


def test_de_diff_counts_only_live_rows_in_inserted_group(catalog, tmp_path):
    from pypaimon_rust.datafusion import SQLContext

    table = make_table(catalog, {'id': 'INT', 'v': 'INT'}, {'deletion-vectors.enabled': 'true'})
    append(table, id=ints(1), v=ints(10))
    append(table, id=ints(2, 3), v=ints(20, 30))
    builder = table.new_batch_write_builder()
    builder.new_commit().commit(builder.new_update().delete_by_row_id([1]))
    assert diff_ids(table, 1, 3) == [3]

    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql("SET 'paimon.incremental-between' = '1,3'")
    ctx.sql("SET 'paimon.incremental-between-scan-mode' = 'diff'")
    # COUNT(*) alone can be folded to a constant from split statistics.
    result = pa.Table.from_batches(ctx.sql('SELECT COUNT(*) AS n FROM paimon.d.t'))
    assert result.column('n').to_pylist() == [1]


def test_de_diff_new_deletion_vector_does_not_open_unchanged_blobs(catalog, tmp_path):
    table = make_table(catalog, {'id': 'INT', 'payload': 'BLOB'}, {'deletion-vectors.enabled': 'true'})
    append(table, id=ints(1, 2), payload=blobs(b'a', b'b'))
    old, = tmp_path.rglob('*.blob')
    append(table, id=ints(3), payload=blobs(b'c'))
    builder = table.new_batch_write_builder()
    builder.new_commit().commit(builder.new_update().delete_by_row_id([0]))
    commit, messages = stage(table, (2, {'payload': blobs(b'd')}))
    commit.commit(messages)
    old.unlink()
    assert diff_ids(table, 2, 4) == [3]
