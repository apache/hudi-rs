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

"""Tests for HudiTable accessor and stats APIs."""

import json
import shutil
from pathlib import Path

import pytest

from hudi import (
    HudiCoreError,
    HudiFileGroupReader,
    HudiQueryType,
    HudiReadOptions,
    HudiTable,
)
from hudi._internal import get_test_table_path


def test_core_errors_raise_hudi_core_error(tmp_path):
    assert issubclass(HudiCoreError, Exception)
    assert HudiCoreError.__module__ == "hudi._internal"
    with pytest.raises(HudiCoreError):
        HudiTable(str(tmp_path / "missing"))


def test_table_metadata_getters(v8_trips_table):
    """Table-level getters round-trip the values from hoodie.properties."""
    table = HudiTable(v8_trips_table)
    base_url = table.base_url
    assert base_url.startswith("file://")
    assert base_url.rstrip("/").endswith("v8_trips_8i3u1d")
    assert table.table_name == "v8_trips_8i3u1d"
    assert table.table_type == "MERGE_ON_READ"
    assert table.is_mor is True
    assert isinstance(table.timezone, str) and len(table.timezone) > 0
    assert isinstance(table.storage_options(), dict)
    assert isinstance(table.hudi_options(), dict)


def test_timezone_is_local_when_the_table_does_not_set_it(v8_trips_table):
    """Spark leaves the timeline timezone unset and mints local-time instants."""
    with open(f"{v8_trips_table}/.hoodie/hoodie.properties") as f:
        assert "hoodie.table.timeline.timezone" not in f.read()
    assert HudiTable(v8_trips_table).timezone == "local"


def test_file_slice_log_files_relative_paths(v8_trips_table):
    """The log-files accessor must mirror log_file_names with the partition prefix attached."""
    table = HudiTable(v8_trips_table)
    # Pick any slice with log files (V8Trips8I3U1D has updates → log files exist).
    slice_with_logs = next(
        (s for s in table.get_file_slices() if s.log_file_names),
        None,
    )
    assert slice_with_logs is not None, (
        "MOR fixture should have at least one slice with log files"
    )
    relative_paths = slice_with_logs.log_files_relative_paths()
    assert len(relative_paths) == len(slice_with_logs.log_file_names)
    for path in relative_paths:
        assert path.startswith(slice_with_logs.partition_path)


def test_file_group_reader_with_options_constructor(v8_trips_table):
    """HudiFileGroupReader must accept an options dict (PyO3-bound constructor)."""
    reader = HudiFileGroupReader(
        v8_trips_table,
        {"hoodie.read.use.read_optimized.mode": "true"},
    )
    table = HudiTable(v8_trips_table)
    sf_slices = table.get_file_slices(
        HudiReadOptions(filters=[("city", "=", "san_francisco")])
    )
    batch = reader.read_file_slice(sf_slices[0])
    # Read-optimized skips log merging; the result is still a valid batch with the table schema.
    assert batch.num_columns > 0


def test_get_incremental_file_slices():
    table_path = get_test_table_path("v9_txns_simple_nometa", "cow")
    table = HudiTable(table_path)
    commits = table.get_timeline().get_completed_commits()
    assert len(commits) >= 2

    slices = table.get_file_slices(
        HudiReadOptions()
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(commits[0].requested_time)
    )
    assert len(slices) >= 1


def test_file_slice_size_accessors_cow():
    table = HudiTable(get_test_table_path("v9_txns_simple_nometa", "cow"))
    slices = table.get_file_slices()
    assert len(slices) > 0
    fs = slices[0]
    assert fs.log_file_names == []
    assert fs.log_file_sizes == []
    assert fs.has_log_files() is False
    assert fs.total_size_bytes() == fs.base_file_size


def test_file_slice_read_optimized_strips_log_files(v8_trips_table):
    table = HudiTable(v8_trips_table)
    options = HudiReadOptions().with_hudi_option(
        "hoodie.read.use.read_optimized.mode", "true"
    )
    slices = table.get_file_slices(options)
    assert len(slices) > 0
    for fs in slices:
        assert fs.log_file_names == []
        assert fs.log_file_sizes == []
        assert fs.has_log_files() is False
        assert fs.total_size_bytes() == fs.base_file_size


def test_file_slice_size_accessors_mor(v8_trips_table):
    table = HudiTable(v8_trips_table)
    slices = table.get_file_slices()
    fs = next(s for s in slices if s.log_file_names)
    assert len(fs.log_file_sizes) == len(fs.log_file_names)
    assert fs.has_log_files() is True
    assert all(s > 0 for s in fs.log_file_sizes), (
        f"MDT-backed log file sizes should be non-zero, got {fs.log_file_sizes}"
    )
    assert fs.total_size_bytes() == fs.base_file_size + sum(fs.log_file_sizes)
    assert fs.total_size_bytes() > fs.base_file_size


def test_compute_table_stats(v8_trips_table):
    table = HudiTable(v8_trips_table)
    stats = table.compute_table_stats()
    assert stats is not None, "v8_trips fixture is MDT-enabled; stats must not be None"
    num_rows, byte_size = stats
    assert num_rows > 0
    assert byte_size > 0


def test_read_dispatches_on_query_type(v8_trips_table):
    table = HudiTable(v8_trips_table)

    # Default (Snapshot) returns the latest 6 rows.
    snapshot_rows = sum(b.num_rows for b in table.read(HudiReadOptions()))
    assert snapshot_rows == 6

    # Calling read() with no options uses the default Snapshot behavior.
    snapshot_via_default = sum(b.num_rows for b in table.read())
    assert snapshot_rows == snapshot_via_default


def test_read_stream_errors_on_incremental(v8_trips_table):
    table = HudiTable(v8_trips_table)
    with pytest.raises(HudiCoreError, match="not yet supported"):
        table.read_stream(HudiReadOptions().with_query_type(HudiQueryType.Incremental))


def test_read_options_hudi_options_plumbed_to_reader(v8_trips_table):
    """Per-read hudi_options should affect file-group reader behavior."""
    table = HudiTable(v8_trips_table)
    options = HudiReadOptions().with_hudi_option(
        "hoodie.read.use.read_optimized.mode", "true"
    )
    # Read-optimized snapshot just skips log merging — should still produce
    # valid batches; on this MOR table with deltacommits the row count differs
    # from the merged snapshot, but we only assert that the option flowed
    # through without error.
    batches = table.read(options)
    assert isinstance(batches, list)


def test_file_slice_creation_instant_time_is_deprecated_alias(v8_trips_table):
    fs = HudiTable(v8_trips_table).get_file_slices()[0]
    assert fs.base_instant_time
    with pytest.deprecated_call():
        assert fs.creation_instant_time == fs.base_instant_time


def test_timeline_get_latest_commit_timestamp_is_deprecated_alias(v8_trips_table):
    timeline = HudiTable(v8_trips_table).get_timeline()
    latest = timeline.get_latest_commit_time()
    assert latest
    with pytest.deprecated_call():
        assert timeline.get_latest_commit_timestamp() == latest


def test_instant_time_getters_and_deprecated_aliases(v8_trips_table):
    commits = HudiTable(v8_trips_table).get_timeline().get_completed_commits()
    assert len(commits) > 0
    instant = commits[-1]
    assert instant.requested_time
    # Table version 8 records a completion time on every completed instant.
    assert instant.completion_time is not None
    assert instant.completion_time >= instant.requested_time
    assert instant.epoch_millis > 0
    with pytest.deprecated_call():
        assert instant.timestamp == instant.requested_time
    with pytest.deprecated_call():
        assert instant.epoch_mills == instant.epoch_millis


ARCHIVE_FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "crates/core/tests/data/timeline/layout_one_archive"
)


def _v6_table_with_archive(tmp_path) -> str:
    """A version-6 table whose archive holds Java-written archive files."""
    table = tmp_path / "table"
    shutil.copytree(get_test_table_path("v6_nonpartitioned", "mor_parquet"), table)
    archive = table / ".hoodie" / "archived"
    archive.mkdir(exist_ok=True)
    for f in sorted(ARCHIVE_FIXTURE.glob("*/.commits_.archive.*")):
        shutil.copy(f, archive / f.name)
    return str(table)


def test_timeline_get_archived_instants(tmp_path):
    path = _v6_table_with_archive(tmp_path)
    golden = json.loads((ARCHIVE_FIXTURE / "java_archived_timeline.json").read_text())

    with pytest.raises(
        HudiCoreError, match="hoodie.internal.timeline.archived.enabled"
    ):
        HudiTable(path).get_timeline().get_archived_instants()

    timeline = HudiTable(
        path, {"hoodie.internal.timeline.archived.enabled": "true"}
    ).get_timeline()
    instants = timeline.get_archived_instants()
    states = {"REQUESTED": "requested", "INFLIGHT": "inflight", "COMPLETED": ""}
    assert sorted((i.requested_time, i.action, i.state) for i in instants) == sorted(
        (g["requested_time"], g["action"], states[g["state"]]) for g in golden
    )
    times = [i.requested_time for i in instants]
    assert times == sorted(times)
    assert [i.requested_time for i in timeline.get_archived_instants(desc=True)] == (
        times[::-1]
    )

    expected = next(
        g for g in golden if g["action"] == "deltacommit" and g["state"] == "COMPLETED"
    )
    instant = next(
        i
        for i in instants
        if (i.requested_time, i.action, i.state)
        == (expected["requested_time"], "deltacommit", "")
    )
    assert (
        json.loads(timeline.get_instant_metadata_in_json(instant))
        == (expected["metadata"])
    )


LSM_HISTORY_FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "crates/core/tests/data/timeline/layout_two_archive"
)


def test_timeline_get_archived_instants_of_lsm_history(tmp_path):
    table = tmp_path / "table"
    shutil.copytree(get_test_table_path("v9_txns_simple_nometa", "cow"), table)
    history = table / ".hoodie" / "timeline" / "history"
    shutil.rmtree(history, ignore_errors=True)
    shutil.copytree(LSM_HISTORY_FIXTURE / "v9_mor" / "history", history)
    golden = [
        g
        for g in json.loads(
            (LSM_HISTORY_FIXTURE / "java_archived_timeline.json").read_text()
        )
        if g["history"] == "v9_mor"
    ]

    timeline = HudiTable(
        str(table), {"hoodie.internal.timeline.archived.enabled": "true"}
    ).get_timeline()
    instants = timeline.get_archived_instants()
    assert [
        (i.requested_time, i.completion_time, i.action, i.state) for i in instants
    ] == [(g["requested_time"], g["completion_time"], g["action"], "") for g in golden]
    expected = next(g for g in golden if g["action"] == "clean")
    instant = next(
        i for i in instants if i.requested_time == expected["requested_time"]
    )
    assert (
        json.loads(timeline.get_instant_metadata_in_json(instant))
        == expected["metadata"]
    )


@pytest.mark.parametrize(
    "table_name, pending_clustering_action",
    [("v6_table_services", "replacecommit"), ("v9_table_services", "clustering")],
)
def test_timeline_lists_and_reads_table_service_instants(
    table_name, pending_clustering_action
):
    timeline = HudiTable(get_test_table_path(table_name, "mor_avro")).get_timeline()

    everything = timeline.get_instants()
    assert [i.requested_time for i in everything] == sorted(
        i.requested_time for i in everything
    )
    assert [i.requested_time for i in timeline.get_instants(desc=True)] == [
        i.requested_time for i in reversed(everything)
    ]

    (compaction,) = timeline.get_instants(actions=["compaction"])
    assert compaction.state == "requested"
    plan = json.loads(timeline.get_instant_metadata_in_json(compaction))
    assert plan["operations"]

    (clustering,) = timeline.get_instants(
        actions=[pending_clustering_action], states=["requested", "inflight"]
    )
    plan = json.loads(timeline.get_instant_metadata_in_json(clustering))
    assert plan["clusteringPlan"]["inputGroups"]

    (restore,) = timeline.get_instants(actions=["restore"])
    restored = json.loads(timeline.get_instant_metadata_in_json(restore))
    assert restored["instantsToRollback"]
    (rollback,) = timeline.get_instants(actions=["rollback"])
    rolled_back = json.loads(timeline.get_instant_metadata_in_json(rollback))
    assert rolled_back["commitsRollback"]
    (clean,) = timeline.get_instants(actions=["clean"], states=["completed"])
    cleaned = json.loads(timeline.get_instant_metadata_in_json(clean))
    assert cleaned["earliestCommitToRetain"]
    (savepoint,) = timeline.get_instants(actions=["savepoint"])
    assert savepoint.state == ""
    saved = json.loads(timeline.get_instant_metadata_in_json(savepoint))
    assert saved["partitionMetadata"]["p0"]["savepointDataFile"]


def test_timeline_get_instants_rejects_unknown_names():
    timeline = HudiTable(
        get_test_table_path("v9_table_services", "mor_avro")
    ).get_timeline()
    with pytest.raises(HudiCoreError, match="Invalid action: indexing"):
        timeline.get_instants(actions=["indexing"])
    with pytest.raises(HudiCoreError, match="Invalid state suffix: pending"):
        timeline.get_instants(states=["pending"])
