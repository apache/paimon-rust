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
import pickle
from pathlib import Path

import pyarrow as pa
import pytest

from pypaimon_rust import CommitMessage, TwoPhaseCommitMessage
from pypaimon_rust.datafusion import Table


def test_format_files_survive_worker_transfer(tmp_path):
    schema = {
        "version": 3,
        "id": 0,
        "fields": [{"id": 0, "name": "id", "type": "INT"}],
        "highestFieldId": 0,
        "partitionKeys": [],
        "primaryKeys": [],
        "options": {"type": "format-table", "file.format": "parquet"},
        "timeMillis": 1,
    }
    table = Table.from_resolved_schema(str(tmp_path), json.dumps(schema))
    builder = table.new_batch_write_builder().with_commit_user("writer")

    def prepare():
        writer = builder.new_write()
        writer.write_arrow(pa.record_batch([pa.array([42], pa.int32())], names=["id"]))
        messages = writer.prepare_commit()
        writer.close()
        assert len(messages) == 1
        message = messages[0]
        assert isinstance(message, CommitMessage)
        assert type(message) is TwoPhaseCommitMessage
        with pytest.raises(NotImplementedError, match="two-phase"):
            message.serialize()
        restored = pickle.loads(pickle.dumps(messages))
        assert type(restored[0]) is TwoPhaseCommitMessage
        assert restored[0].target_path() == message.target_path()
        rows, size = message.file_stats()
        assert rows == 1
        assert size > 0
        assert restored[0].file_stats() == (rows, size)
        written, = restored[0].written_files()
        assert written.file_name == Path(message.target_path()).name
        assert (written.row_count, written.file_size) == (rows, size)
        assert restored[0].new_files_row_count() == rows
        return restored

    messages = prepare()
    # Only the private pickle hook can reconstruct a staged file.
    _, state = messages[0].__reduce__()
    for cls in (CommitMessage, TwoPhaseCommitMessage):
        with pytest.raises(TypeError):
            cls(*state)
    path = Path(messages[0].target_path())
    assert not path.exists()
    wrong = table.new_batch_write_builder().with_commit_user("other").new_commit()
    with pytest.raises(ValueError, match="commit_user"):
        wrong.commit(messages)
    other = Table.from_resolved_schema(str(tmp_path / "other"), json.dumps(schema))
    with pytest.raises(ValueError, match="different table"):
        other.new_batch_write_builder().with_commit_user("writer").new_commit().abort(messages)
    builder.new_commit().commit(messages)
    assert path.stat().st_size == messages[0].file_stats()[1]
    another = prepare()
    builder.new_commit().abort(another)
    assert not Path(another[0].target_path()).exists()
    assert not list((tmp_path / "_temporary").rglob("*.parquet"))
    assert path.is_file()
