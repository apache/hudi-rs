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

"""Table history and reads as of a version."""

import shutil

import pyarrow as pa
import pytest

from hudi import HudiCoreError, HudiQueryType, HudiReadOptions, HudiTable
from hudi._internal import get_test_table_path

SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("city", pa.string()),
        ("ts", pa.int64()),
        ("fare", pa.float64()),
    ]
)


def trips(*rows):
    ids, cities, ts, fares = zip(*rows)
    return pa.table({"id": ids, "city": cities, "ts": ts, "fare": fares}, schema=SCHEMA)


def fares(table, options=None):
    read = pa.Table.from_batches(table.read(options))
    return dict(zip(read["id"].to_pylist(), read["fare"].to_pylist()))


# The rows after each write of `written_table`, the oracle for every version.
STATES = [
    {"t1": 30.0, "t2": 45.0, "t3": 20.0},
    {"t1": 30.0, "t2": 50.0, "t3": 20.0, "t4": 10.0},
    {"t1": 30.0, "t2": 50.0, "t4": 10.0},
]


def written_table(path, table_type, hudi_options=None):
    """Three writes: append, upsert (one update, one insert), delete. Returns their results."""
    table = HudiTable.create(
        str(path),
        record_key="id",
        partition_by="city",
        ordering_fields="ts",
        table_type=table_type,
        hudi_options=hudi_options,
    )
    results = [
        table.append(
            trips(("t1", "sf", 1, 30.0), ("t2", "sf", 1, 45.0), ("t3", "nyc", 1, 20.0))
        ),
        table.upsert(trips(("t2", "sf", 2, 50.0), ("t4", "nyc", 2, 10.0))),
        table.delete("id = 't3'"),
    ]
    return table, results


@pytest.mark.parametrize("table_type", ["cow", "mor"])
def test_history_lists_each_commit_newest_first(tmp_path, table_type):
    table, results = written_table(tmp_path / "trips", table_type)
    history = table.get_history()

    assert [entry["version"] for entry in history] == [2, 1, 0]
    action = "commit" if table_type == "cow" else "deltacommit"
    assert {entry["action"] for entry in history} == {action}
    assert [entry["operation_type"] for entry in history] == [
        "DELETE",
        "UPSERT",
        "INSERT",
    ]
    for entry, result in zip(history, reversed(results)):
        assert entry["requested_time"] == result.requested_time
        assert entry["completion_time"] == result.completion_time
        assert entry["completion_time"] is not None
        assert entry["num_inserts"] == result.num_inserts
        assert entry["num_updates"] == result.num_updates
        assert entry["num_deletes"] == result.num_deletes
        assert entry["bytes_written"] > 0
    # Rows written, for the writes that write rows (a delete's count differs by table type).
    assert [e["num_writes"] for e in history[1:]] == [
        r.num_writes for r in results[1::-1]
    ]
    # The delete rewrites or appends to t3's file group; nothing was there before the append.
    assert history[2]["files_added"] > 0 and history[2]["files_updated"] == 0
    assert history[0]["files_updated"] > 0
    assert history[0]["file_groups_replaced"] == 0

    assert table.get_history(limit=1) == history[:1]
    assert table.get_history(limit=10) == history
    assert pa.Table.from_pylist(history).num_rows == 3


@pytest.mark.parametrize("table_type", ["cow", "mor"])
def test_versions_read_what_their_timestamps_read(tmp_path, table_type):
    table, _ = written_table(tmp_path / "trips", table_type)
    for entry in table.get_history():
        version = entry["version"]
        by_version = HudiReadOptions().with_as_of_version(version)
        by_time = HudiReadOptions().with_as_of_timestamp(entry["requested_time"])
        assert fares(table, by_version) == STATES[version]
        assert fares(table, by_time) == STATES[version]
        slices = sorted(s.file_id for s in table.get_file_slices(by_version))
        assert slices == sorted(s.file_id for s in table.get_file_slices(by_time))

    options = HudiReadOptions().with_as_of_version(1)
    assert options.as_of_version() == 1
    assert "as_of_version=1" in repr(options)
    assert HudiReadOptions().as_of_version() is None
    stream = table.read_stream(options.with_projection(["id", "fare"]))
    streamed = pa.Table.from_batches(list(stream))
    assert (
        dict(zip(streamed["id"].to_pylist(), streamed["fare"].to_pylist())) == STATES[1]
    )


def test_compaction_is_a_version(tmp_path):
    table, _ = written_table(
        tmp_path / "trips", "mor", {"hoodie.compact.inline.max.delta.commits": "1"}
    )
    compaction = table.compact()
    history = table.get_history()

    assert len(history) == 4
    latest = history[0]
    assert latest["version"] == 3
    assert latest["action"] == "commit"
    assert latest["operation_type"] == "COMPACT"
    assert latest["requested_time"] == compaction.requested_time
    # Compaction rewrites the data without changing the rows.
    assert fares(table, HudiReadOptions().with_as_of_version(3)) == STATES[2]
    assert fares(table, HudiReadOptions().with_as_of_version(2)) == STATES[2]
    assert fares(table, HudiReadOptions().with_as_of_version(1)) == STATES[1]


@pytest.mark.parametrize("table_type", ["cow", "mor"])
def test_overwrite_is_a_version(tmp_path, table_type):
    table, _ = written_table(tmp_path / "trips", table_type)
    file_groups = {s.file_id for s in table.get_file_slices()}
    overwrite = table.overwrite(trips(("t1", "sf", 3, 35.0), ("t5", "la", 3, 60.0)))
    latest = table.get_history()[0]

    assert latest["version"] == 3
    assert latest["action"] == "replacecommit"
    assert latest["requested_time"] == overwrite.requested_time
    assert latest["file_groups_replaced"] == len(file_groups) > 0
    assert fares(table, HudiReadOptions().with_as_of_version(2)) == STATES[2]
    assert fares(table, HudiReadOptions().with_as_of_version(3)) == {
        "t1": 35.0,
        "t5": 60.0,
    }


def test_bad_versions_raise(tmp_path):
    table, _ = written_table(tmp_path / "trips", "cow")
    with pytest.raises(
        HudiCoreError, match="version 3 does not exist: the table has 3 versions"
    ):
        table.read(HudiReadOptions().with_as_of_version(3))
    both = (
        HudiReadOptions().with_as_of_version(0).with_as_of_timestamp("20200101000000")
    )
    with pytest.raises(HudiCoreError, match="both set"):
        table.read(both)

    # An incremental query ignores the version, like it ignores as_of_timestamp.
    incremental = HudiReadOptions().with_query_type(HudiQueryType.Incremental)
    assert fares(table, incremental.with_as_of_version(99)) == fares(table, incremental)


def test_archived_commits_leave_versions_uncounted(tmp_path):
    keep = {
        "hoodie.keep.min.commits": "1",
        "hoodie.keep.max.commits": "2",
        "hoodie.metadata.compact.max.delta.commits": "1",
    }
    table, results = written_table(tmp_path / "trips", "cow", keep)
    history = table.get_history()

    assert len(history) < 3
    assert history[0]["requested_time"] == results[-1].requested_time
    assert all(entry["version"] is None for entry in history)
    with pytest.raises(HudiCoreError, match="archived commits"):
        table.read(HudiReadOptions().with_as_of_version(0))
    as_of = HudiReadOptions().with_as_of_timestamp(history[0]["requested_time"])
    assert fares(table, as_of) == STATES[2]


def test_history_of_a_table_without_commits(tmp_path):
    table = HudiTable.create(str(tmp_path / "empty"), record_key="id")
    assert table.get_history() == []
    with pytest.raises(HudiCoreError, match="0 versions"):
        table.read(HudiReadOptions().with_as_of_version(0))


def test_version_6_archived_commits_leave_versions_uncounted(tmp_path):
    path = tmp_path / "v6"
    shutil.copytree(get_test_table_path("v6_nonpartitioned", "cow"), path)
    table = HudiTable(str(path))
    history = table.get_history()
    assert [entry["version"] for entry in history] == list(range(len(history)))[::-1]
    oldest = history[-1]
    by_version = table.read(HudiReadOptions().with_as_of_version(0))
    by_time = table.read(
        HudiReadOptions().with_as_of_timestamp(oldest["requested_time"])
    )
    assert pa.Table.from_batches(by_version).sort_by("_hoodie_record_key") == (
        pa.Table.from_batches(by_time).sort_by("_hoodie_record_key")
    )

    # Java archives a version-6 table's commits under .hoodie/<hoodie.archivelog.folder>.
    archived = path / ".hoodie" / "archived"
    archived.mkdir(exist_ok=True)
    (archived / ".commits_.archive.1_1-0-1").write_bytes(b"")
    table = HudiTable(str(path))
    assert [entry["version"] for entry in table.get_history()] == [None] * len(history)
    with pytest.raises(HudiCoreError, match="archived commits"):
        table.read(HudiReadOptions().with_as_of_version(0))
