#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.

"""Tests for creating, listing and deleting savepoints from Python."""

import pyarrow as pa
import pytest

from hudi import HudiCoreError, HudiSavepoint, HudiTable, HudiUnsupportedError

SCHEMA = pa.schema([("id", pa.string()), ("city", pa.string()), ("ts", pa.int64())])


def rows(*items):
    ids, cities, ts = zip(*items)
    return pa.table({"id": ids, "city": cities, "ts": ts}, schema=SCHEMA)


@pytest.mark.parametrize("table_type", ["cow", "mor"])
def test_create_list_delete_savepoint(tmp_path, table_type):
    path = str(tmp_path / "trips")
    table = HudiTable.create(
        path,
        record_key="id",
        partition_by="city",
        ordering_fields="ts",
        table_type=table_type,
    )
    first = table.append(rows(("a", "sf", 1))).requested_time
    latest = table.upsert(rows(("a", "sf", 2), ("b", "nyc", 1))).requested_time

    savepoint = table.create_savepoint(user="alice", comments="before backfill")
    assert isinstance(savepoint, HudiSavepoint)
    assert savepoint.requested_time == latest
    assert (savepoint.user, savepoint.comments) == ("alice", "before backfill")
    assert savepoint.completion_time > latest
    assert savepoint.created_at_millis > 0
    older = table.create_savepoint(instant_time=first)
    assert (older.requested_time, older.user, older.comments) == (first, "", "")

    assert table.savepoints() == [older, savepoint]
    assert HudiTable(path).savepoints() == [older, savepoint]

    table.delete_savepoint(first)
    assert table.savepoints() == [savepoint]
    with pytest.raises(HudiCoreError, match="No savepoint"):
        table.delete_savepoint(first)


def test_create_savepoint_refusals(tmp_path):
    table = HudiTable.create(
        str(tmp_path / "trips"), record_key="id", ordering_fields="ts"
    )
    with pytest.raises(HudiCoreError, match="no completed commit"):
        table.create_savepoint()
    commit = table.append(rows(("a", "sf", 1))).requested_time
    with pytest.raises(HudiCoreError, match="not a completed commit"):
        table.create_savepoint(instant_time="29991231000000000")
    table.create_savepoint(commit)
    with pytest.raises(HudiCoreError, match="already has a savepoint"):
        table.create_savepoint(commit)
    concurrent = HudiTable(
        str(tmp_path / "trips"),
        options={"hoodie.write.concurrency.mode": "optimistic_concurrency_control"},
    )
    with pytest.raises(HudiUnsupportedError):
        concurrent.create_savepoint()
    with pytest.raises(HudiUnsupportedError):
        concurrent.delete_savepoint(commit)
