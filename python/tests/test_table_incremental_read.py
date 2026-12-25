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

"""Incremental read tests using v9_txns_simple_nometa (COW, partitioned by region).

SQL sequence: INSERT 8 rows, then UPDATE TXN-001 txn_type='reversal', etc.
The incremental read spanning the update commit should return the updated
TXN-001 row.

# Why the bounds are the *next* commit's timestamp

On timeline layout v2 — which every v9 table uses — a window bounds a commit's
COMPLETION time (Hudi 1.x parity), while `commit.requested_time` is its REQUESTED
time. The two interleave: the insert is requested at …657661 and completes at
…659468, the update is requested at …700696 and completes at …701669. So the
window `(commits[1].requested_time, commits[2].requested_time]` = `(…700696, …702545]`
admits exactly the update, whose completion sits between them — where
`(commits[0], commits[1]]` admits the insert instead.
"""

import pyarrow as pa
import pytest

from hudi import (
    HudiQueryType,
    HudiReadOptions,
    HudiTable,
    HudiUnsupportedError,
)
from hudi._internal import get_test_table_path


def _commits(table: HudiTable):
    return table.get_timeline().get_completed_commits()


def _window_around_the_update(table: HudiTable) -> tuple[str, str]:
    """Bounds admitting exactly the update commit. See the module docstring."""
    commits = _commits(table)
    assert len(commits) >= 3
    return commits[1].requested_time, commits[2].requested_time


def test_table_incremental_read_returns_correct_data():
    table = HudiTable(get_test_table_path("v9_txns_simple_nometa", "cow"))
    start, end = _window_around_the_update(table)

    options = (
        HudiReadOptions()
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(start)
        .with_end_timestamp(end)
    )
    batches = table.read(options)
    t = pa.Table.from_batches(batches)

    assert t.num_rows == 1
    assert t.column("txn_id").to_pylist() == ["TXN-001"]
    assert t.column("txn_type").to_pylist() == ["reversal"]


def test_incremental_read_with_partition_filter():
    table = HudiTable(get_test_table_path("v9_txns_simple_nometa", "cow"))
    start, end = _window_around_the_update(table)

    # TXN-001 lives in region 'us'; filtering to 'us' keeps it.
    options_us = (
        HudiReadOptions(filters=[("region", "=", "us")])
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(start)
        .with_end_timestamp(end)
    )
    batches = table.read(options_us)
    t = pa.Table.from_batches(batches)
    assert t.num_rows == 1
    assert t.column("txn_id").to_pylist() == ["TXN-001"]

    # Filtering to a non-matching region prunes the change away.
    options_eu = (
        HudiReadOptions(filters=[("region", "=", "eu")])
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(start)
        .with_end_timestamp(end)
    )
    batches = table.read(options_eu)
    assert sum(b.num_rows for b in batches) == 0


def test_get_incremental_file_slices_with_partition_filter():
    table = HudiTable(get_test_table_path("v9_txns_simple_nometa", "cow"))
    start, end = _window_around_the_update(table)

    slices_us = table.get_file_slices(
        HudiReadOptions(filters=[("region", "=", "us")])
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(start)
        .with_end_timestamp(end)
    )
    assert len(slices_us) == 1
    assert "region=us" in slices_us[0].base_file_relative_path()

    slices_eu = table.get_file_slices(
        HudiReadOptions(filters=[("region", "=", "eu")])
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(start)
        .with_end_timestamp(end)
    )
    assert len(slices_eu) == 0


def test_compute_table_stats_returns_none_for_incremental():
    table = HudiTable(get_test_table_path("v9_txns_simple_nometa", "cow"))
    commits = _commits(table)
    assert len(commits) >= 2

    options = (
        HudiReadOptions()
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(commits[0].requested_time)
        .with_end_timestamp(commits[1].requested_time)
    )
    assert table.compute_table_stats(options) is None


def test_compute_table_stats_snapshot_unchanged():
    table = HudiTable(get_test_table_path("v9_txns_simple_nometa", "cow"))
    assert table.compute_table_stats() == table.compute_table_stats(None)


def _ids_committed_after(table: HudiTable, start: str) -> list:
    batches = table.read(
        HudiReadOptions()
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(start)
    )
    return sorted(id_ for batch in batches for id_ in batch.column("id").to_pylist())


def test_incremental_checkpoint_from_the_timeline(tmp_path):
    table = HudiTable.create(str(tmp_path / "t"), record_key="id")
    table.append(pa.table({"id": ["a", "b"], "v": [1, 2]}))
    table.upsert(pa.table({"id": ["b", "c"], "v": [3, 4]}))

    timeline = table.get_timeline()
    previous, latest = timeline.get_completed_commits()[-2:]
    assert previous.requested_time < previous.completion_time < latest.completion_time
    assert timeline.get_latest_completion_time() == latest.completion_time

    # A read started from the checkpoint sees nothing until the next commit.
    assert _ids_committed_after(table, timeline.get_latest_completion_time()) == []
    assert _ids_committed_after(table, previous.completion_time) == ["b", "c"]
    # The requested time is not a checkpoint: it admits the commit itself.
    assert _ids_committed_after(table, latest.requested_time) == ["b", "c"]


def test_completion_time_on_table_version_6():
    table = HudiTable(get_test_table_path("v6_simplekeygen_nonhivestyle", "cow"))
    timeline = table.get_timeline()
    commits = timeline.get_completed_commits()
    assert commits
    assert all(commit.completion_time is None for commit in commits)
    # Incremental reads bound requested times on version 6.
    assert timeline.get_latest_completion_time() == commits[-1].requested_time


@pytest.mark.parametrize("table_type", ["cow", "mor"])
def test_incremental_read_of_an_archived_table_is_refused_with_default_settings(
    tmp_path, table_type
):
    """62 one-row upserts with default settings archive the early commits. A read
    starting after the first commit, or with no start, used to return only the
    rows of the active commits, with no error."""
    path = str(tmp_path / table_type)
    table = HudiTable.create(path, record_key="id", table_type=table_type)

    def incremental():
        return HudiReadOptions().with_query_type(HudiQueryType.Incremental)

    from_zero = incremental().with_start_timestamp("0")
    results = []
    for i in range(62):
        if i == 2:
            # Nothing is archived yet, so "0" reads from the first commit.
            batches = HudiTable(path).read(from_zero)
            assert sum(batch.num_rows for batch in batches) == 2
        results.append(table.upsert(pa.table({"id": [f"k{i}"], "v": [i]})))
    table = HudiTable(path)

    for options in (
        incremental().with_start_timestamp(results[0].completion_time),
        from_zero,
        incremental(),
    ):
        with pytest.raises(
            HudiUnsupportedError, match="before the active timeline begins"
        ):
            table.read(options)

    # The error names where the active timeline begins, and a window starting
    # there reads the active commits: the newest upserts, with none skipped.
    with pytest.raises(HudiUnsupportedError) as refused:
        table.read(incremental())
    boundary = str(refused.value).split("begins at '")[1].split("'")[0]
    assert f"start the window at '{boundary}'" in str(refused.value)
    batches = table.read(incremental().with_start_timestamp(boundary))
    ids = {i for b in batches for i in b.column("id").to_pylist()}
    assert 0 < len(ids) < 62
    assert ids == {f"k{i}" for i in range(62 - len(ids), 62)}
