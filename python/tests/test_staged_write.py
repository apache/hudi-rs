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

"""Tests for staged write handles and the HudiTable commit API."""

import json
import multiprocessing
import os
import pickle
from concurrent.futures import ProcessPoolExecutor

import pandas as pd
import pyarrow as pa
import pytest

from hudi import (
    HudiAppendHandle,
    HudiCoreError,
    HudiCreateHandle,
    HudiMergeHandle,
    HudiTable,
    HudiWriteConflictError,
    HudiWriteStatus,
)

SCHEMA = pa.schema([("id", pa.string()), ("value", pa.int64())])


def rows(*pairs, deleted=None):
    ids = [k for k, _ in pairs]
    columns = {
        "_hoodie_record_key": pa.array(ids, pa.string()),
        "id": pa.array(ids, pa.string()),
        "value": pa.array([v for _, v in pairs], pa.int64()),
    }
    if deleted is not None:
        columns["_hoodie_is_deleted"] = pa.array(deleted, pa.bool_())
    return pa.table(columns)


def snapshot(table):
    read = pa.Table.from_batches(table.read())
    return {r["id"]: r["value"] for r in read.select(["id", "value"]).to_pylist()}


def new_table(tmp_path, table_type="cow"):
    """A table whose metadata table indexes only files, as staged commits need."""
    table = HudiTable.create(
        str(tmp_path / "events"),
        record_key="id",
        ordering_fields="value",
        table_type=table_type,
        record_index_enabled=False,
        column_stats_enabled=False,
    )
    table.append(rows(("seed", 0)))
    return table


def handle_args(table, instant, file_id, token="0-1-0", task=0):
    """What a driver sends a worker: plain, picklable values only."""
    return dict(
        hudi_options=table.hudi_options(),
        storage_options=table.storage_options(),
        data_schema=table.get_schema(),
        instant=instant,
        partition_path="",
        file_id=file_id,
        write_token=token,
        task_partition_id=task,
    )


def stage_file(base_uri, args, data):
    """Worker task: stage one base file and return its status."""
    handle = HudiCreateHandle(base_uri, **args)
    handle.create_marker()
    handle.write(data)
    return handle.close()


def stage_in_worker(base_uri, args, data):
    return os.getpid(), stage_file(base_uri, args, data)


def stage_in_workers(table, instant, tasks):
    """Stage each task in a spawned process; statuses return pickled."""
    ctx = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=2, mp_context=ctx) as pool:
        futures = [
            pool.submit(
                stage_in_worker,
                table.base_url,
                handle_args(table, instant, file_id, token=f"{i}-1-0", task=i),
                data,
            )
            for i, (file_id, data) in enumerate(tasks)
        ]
        results = [f.result() for f in futures]
    assert os.getpid() not in [pid for pid, _ in results]
    return [status for _, status in results]


def table_file(table, relative):
    return os.path.join(table.base_url.removeprefix("file://"), relative)


def test_workers_stage_files_and_the_driver_commits(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("upsert")
    assert table.pending_commits() == [instant]

    statuses = stage_in_workers(
        table,
        instant,
        [("group-a", rows(("a", 1), ("b", 2))), ("group-b", rows(("c", 3)))],
    )
    assert [type(s) for s in statuses] == [HudiWriteStatus, HudiWriteStatus]
    assert [(s.file_id, s.partition_path, s.num_inserts) for s in statuses] == [
        ("group-a", "", 2),
        ("group-b", "", 1),
    ]
    assert statuses[0].path.startswith(f"group-a_0-1-0_{instant}")

    result = table.commit(instant, statuses, table.get_schema())
    assert (result.requested_time, result.num_inserts) == (instant, 3)
    assert table.pending_commits() == []
    assert snapshot(table) == {"seed": 0, "a": 1, "b": 2, "c": 3}


def test_merge_flushes_chain_within_an_instant(tmp_path):
    table = new_table(tmp_path)
    first = table.start_commit("INSERT")
    created = stage_file(
        table.base_url, handle_args(table, first, "group-0"), rows(("a", 1), ("b", 2))
    )
    table.commit(first, [created], table.get_schema())

    second = table.start_commit("upsert")
    args = handle_args(table, second, "group-0")
    statuses = []
    base = created.path
    for data in [rows(("a", 10)), rows(("b", 2), ("c", 3), deleted=[True, False])]:
        handle = HudiMergeHandle(table.base_url, base_file_path=base, **args)
        handle.create_marker()
        handle.write(data)
        status = handle.close()
        assert status is not None and status.prev_base_file == os.path.basename(base)
        statuses.append(status)
        base = status.path
    assert [(s.num_update_writes, s.num_inserts, s.num_deletes) for s in statuses] == [
        (1, 0, 0),
        (0, 1, 1),
    ]

    noop = HudiMergeHandle(table.base_url, base_file_path=base, **args)
    assert noop.close() is None
    missing = HudiMergeHandle(table.base_url, base_file_path=base, **args)
    missing.write(rows(("z", 0), deleted=[True]))
    assert missing.close() is None

    table.commit(second, statuses, table.get_schema())
    assert snapshot(table) == {"seed": 0, "a": 10, "c": 3}


def test_recommit_from_pickled_statuses_after_reopening(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("insert")
    statuses = stage_in_workers(table, instant, [("group-0", rows(("a", 1)))])
    checkpoint = pickle.dumps(statuses)
    schema = table.get_schema()
    base_uri = table.base_url
    del table

    reopened = HudiTable(base_uri)
    assert reopened.pending_commits() == [instant]
    restored = pickle.loads(checkpoint)
    assert [s.to_json() for s in restored] == [s.to_json() for s in statuses]
    result = reopened.recommit(instant, restored, schema)
    assert result.requested_time == instant
    assert reopened.pending_commits() == []
    assert snapshot(reopened) == {"seed": 0, "a": 1}

    # A completed instant keeps its commit on recommit; commit refuses it.
    reopened.recommit(instant, restored, schema)
    with pytest.raises(HudiCoreError, match="already completed"):
        reopened.commit(instant, restored, schema)
    assert snapshot(reopened) == {"seed": 0, "a": 1}


def test_rollback_deletes_staged_files_and_the_instant(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("insert")
    status = stage_file(
        table.base_url, handle_args(table, instant, "group-0"), rows(("a", 1))
    )
    staged = table_file(table, status.path)
    assert os.path.exists(staged)

    assert table.rollback(instant) is True
    assert not os.path.exists(staged)
    assert table.pending_commits() == []
    assert table.rollback(instant) is False
    assert snapshot(table) == {"seed": 0}


def test_commit_of_rolled_back_instant_raises_instant_lost(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("insert")
    status = stage_file(
        table.base_url, handle_args(table, instant, "group-0"), rows(("a", 1))
    )
    assert table.rollback(instant) is True

    with pytest.raises(HudiWriteConflictError) as conflict:
        table.commit(instant, [status], SCHEMA)
    assert conflict.value.reason == "instant_lost"
    assert table.pending_commits() == []
    assert snapshot(table) == {"seed": 0}


def test_commit_records_operation_and_extra_metadata(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("bulk_insert")
    status = stage_file(
        table.base_url, handle_args(table, instant, "group-0"), rows(("a", 1))
    )
    with pytest.raises(TypeError):
        table.commit(instant, [status], table.get_schema(), {"checkpoint": "42"})
    with pytest.raises(TypeError):
        table.recommit(instant, [status], table.get_schema(), {"checkpoint": "42"})
    table.commit(
        instant,
        [status],
        table.get_schema(),
        extra_metadata={"checkpoint": "42", "schema": "ignored"},
    )

    timeline = table.get_timeline()
    commit = timeline.get_completed_commits(desc=True)[0]
    assert commit.requested_time == instant
    metadata = json.loads(timeline.get_instant_metadata_in_json(commit))
    assert metadata["operationType"] == "BULK_INSERT"
    assert metadata["extraMetadata"]["checkpoint"] == "42"
    assert metadata["extraMetadata"]["schema"] != "ignored"


def test_start_commit_rejects_an_unknown_operation(tmp_path):
    table = new_table(tmp_path)
    with pytest.raises(ValueError, match="unknown write operation type 'merge'"):
        table.start_commit("merge")
    assert table.pending_commits() == []

    mor = new_table(tmp_path / "mor", table_type="mor")
    with pytest.raises(HudiCoreError, match="support COPY_ON_WRITE tables"):
        mor.start_commit("insert_overwrite")
    assert mor.pending_commits() == []


def test_write_status_json_round_trip(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("insert")
    status = stage_file(
        table.base_url, handle_args(table, instant, "group-0"), rows(("a", 1))
    )
    encoded = status.to_json()
    assert json.loads(encoded)["stat"]["fileId"] == "group-0"
    decoded = HudiWriteStatus.from_json(encoded)
    assert (decoded.path, decoded.num_writes, decoded.file_size_in_bytes) == (
        status.path,
        1,
        os.path.getsize(table_file(table, status.path)),
    )
    with pytest.raises(ValueError, match="invalid write status JSON"):
        HudiWriteStatus.from_json("{}")

    newer = json.loads(encoded)
    newer["added"] = 1
    newer["stat"]["addedField"] = "x"
    assert HudiWriteStatus.from_json(json.dumps(newer)).to_json() == encoded
    assert repr(status) == (
        f"HudiWriteStatus(file_id='group-0', partition_path='', path='{status.path}', "
        "num_writes=1, num_inserts=1, num_update_writes=0, num_deletes=0)"
    )


def test_create_handle_size_limit_and_closed_state(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("insert")
    args = handle_args(table, instant, "group-0")
    args["hudi_options"] = {
        **args["hudi_options"],
        "hoodie.parquet.max.file.size": "5",
    }
    handle = HudiCreateHandle(table.base_url, **args)
    assert handle.can_write()
    handle.create_marker()
    handle.write(rows(("a", 1)))
    assert not handle.can_write()
    handle.close()
    with pytest.raises(HudiCoreError, match="write handle is closed"):
        handle.write(rows(("b", 2)))
    with pytest.raises(HudiCoreError, match="write handle is closed"):
        handle.close()

    empty = HudiCreateHandle(table.base_url, **handle_args(table, instant, "group-1"))
    empty.create_marker()
    with pytest.raises(HudiCoreError, match="empty Parquet file"):
        empty.close()


def test_create_handle_rejects_rows_outside_the_schema(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("insert")
    handle = HudiCreateHandle(table.base_url, **handle_args(table, instant, "group-0"))
    with pytest.raises(HudiCoreError, match="unexpected write column 'extra'"):
        handle.write(rows(("a", 1)).append_column("extra", pa.array([1])))


def test_append_handle_stages_a_log_file(tmp_path):
    table = new_table(tmp_path, table_type="mor")
    instant = "20261201000000001"
    handle = HudiAppendHandle(
        table.base_url, log_version=1, **handle_args(table, instant, "group-0")
    )
    path = f".group-0_{instant}.log.1_0-1-0"
    assert handle.path() == path
    assert handle.can_write()
    handle.create_marker()
    handle.write(rows(("a", 1), ("b", 2), deleted=[False, True]))
    status = handle.close()
    assert (status.path, status.file_id) == (path, "group-0")
    assert os.path.getsize(table_file(table, path)) == status.file_size_in_bytes
    assert pickle.loads(pickle.dumps(status)).to_json() == status.to_json()


def test_large_string_schema_and_rows_are_written_as_string(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("insert")
    schema = pa.schema([("id", pa.large_string()), ("value", pa.int64())])
    args = {**handle_args(table, instant, "group-0"), "data_schema": schema}
    data = rows(("a", 1)).cast(
        pa.schema(
            [
                ("_hoodie_record_key", pa.large_string()),
                ("id", pa.large_string()),
                ("value", pa.int64()),
            ]
        )
    )
    status = stage_file(table.base_url, args, data)
    table.commit(instant, [status], schema)
    assert snapshot(table) == {"seed": 0, "a": 1}


def test_dictionary_and_string_view_input(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("insert")
    ids = pa.array(["a", "b"], pa.string_view())
    data = pa.table(
        {
            "_hoodie_record_key": ids,
            "id": pa.array(["a", "b"]).dictionary_encode(),
            "value": pa.array([1, 2], pa.int64()),
        }
    )
    status = stage_file(table.base_url, handle_args(table, instant, "group-0"), data)
    table.commit(instant, [status], table.get_schema())
    assert snapshot(table) == {"seed": 0, "a": 1, "b": 2}


def test_pandas_index_is_dropped_from_schema_and_rows(tmp_path):
    table = new_table(tmp_path)
    instant = table.start_commit("insert")
    frame = pd.DataFrame(
        {"_hoodie_record_key": ["a", "b"], "id": ["a", "b"], "value": [1, 2]},
        index=[10, 20],
    )
    schema = pa.Schema.from_pandas(frame[["id", "value"]])
    assert "__index_level_0__" in schema.names
    args = {**handle_args(table, instant, "group-0"), "data_schema": schema}
    status = stage_file(table.base_url, args, pa.Table.from_pandas(frame))
    table.commit(instant, [status], schema)
    assert snapshot(table) == {"seed": 0, "a": 1, "b": 2}
    assert "__index_level_0__" not in table.get_schema().names


CITY_SCHEMA = pa.schema(
    [("id", pa.string()), ("city", pa.string()), ("value", pa.int64())]
)


def city_rows(city, *pairs):
    ids = [k for k, _ in pairs]
    return pa.table(
        {
            "_hoodie_record_key": pa.array(ids, pa.string()),
            "id": pa.array(ids, pa.string()),
            "city": pa.array([city] * len(pairs), pa.string()),
            "value": pa.array([v for _, v in pairs], pa.int64()),
        }
    )


def stage_city(table, instant, city, file_id, *pairs):
    args = dict(
        hudi_options=table.hudi_options(),
        storage_options=table.storage_options(),
        data_schema=CITY_SCHEMA,
        instant=instant,
        partition_path=f"city={city}",
        file_id=file_id,
        write_token="0-1-0",
        task_partition_id=0,
    )
    return stage_file(table.base_url, args, city_rows(city, *pairs))


def city_table(tmp_path):
    """sf, nyc and la each hold one file group: group-0, group-1 and group-2."""
    table = HudiTable.create(
        str(tmp_path / "cities"),
        record_key="id",
        partition_by="city",
        ordering_fields="value",
        record_index_enabled=False,
        column_stats_enabled=False,
    )
    instant = table.start_commit("insert")
    statuses = [
        stage_city(table, instant, "sf", "group-0", ("a", 1), ("b", 2)),
        stage_city(table, instant, "nyc", "group-1", ("c", 3)),
        stage_city(table, instant, "la", "group-2", ("d", 4)),
    ]
    table.commit(instant, statuses, CITY_SCHEMA)
    return table


def replaced_file_groups(table, instant):
    timeline = table.get_timeline()
    commit = timeline.get_completed_replacecommits(desc=True)[0]
    assert commit.requested_time == instant
    metadata = json.loads(timeline.get_instant_metadata_in_json(commit))
    return metadata["operationType"], metadata["partitionToReplaceFileIds"]


def test_insert_overwrite_replaces_written_or_named_partitions(tmp_path):
    table = city_table(tmp_path)

    instant = table.start_commit("insert_overwrite")
    assert table.pending_commits() == [instant]
    status = stage_city(table, instant, "sf", "group-3", ("a", 10), ("e", 5))
    table.commit(instant, [status], CITY_SCHEMA)
    assert replaced_file_groups(table, instant) == (
        "INSERT_OVERWRITE",
        {"city=sf": ["group-0"]},
    )
    assert snapshot(table) == {"a": 10, "e": 5, "c": 3, "d": 4}

    # A static overwrite replaces only nyc; its sf file is a plain insert.
    instant = table.start_commit("insert_overwrite", partition_paths=["city=nyc"])
    status = stage_city(table, instant, "sf", "group-4", ("q", 8))
    table.commit(instant, [status], CITY_SCHEMA)
    assert replaced_file_groups(table, instant) == (
        "INSERT_OVERWRITE",
        {"city=nyc": ["group-1"]},
    )
    assert snapshot(table) == {"a": 10, "e": 5, "q": 8, "d": 4}


def test_recommit_from_a_new_table_replaces_the_partitions_given_at_start(tmp_path):
    table = city_table(tmp_path)
    instant = table.start_commit("insert_overwrite", partition_paths=["city=nyc"])
    checkpoint = pickle.dumps([stage_city(table, instant, "sf", "group-3", ("q", 8))])
    base_uri = table.base_url
    del table

    reopened = HudiTable(base_uri)
    reopened.recommit(instant, pickle.loads(checkpoint), CITY_SCHEMA)
    assert replaced_file_groups(reopened, instant) == (
        "INSERT_OVERWRITE",
        {"city=nyc": ["group-1"]},
    )
    assert snapshot(reopened) == {"a": 1, "b": 2, "q": 8, "d": 4}


def test_delete_partition_commits_named_partitions_without_statuses(tmp_path):
    table = city_table(tmp_path)
    with pytest.raises(HudiCoreError, match="names no partitions to delete"):
        table.start_commit("delete_partition")
    assert table.pending_commits() == []

    instant = table.start_commit(
        "delete_partition", partition_paths=["city=la", "city=sf"]
    )
    table.commit(instant, [], CITY_SCHEMA)
    assert table.pending_commits() == []
    assert replaced_file_groups(table, instant) == (
        "DELETE_PARTITION",
        {"city=la": ["group-2"], "city=sf": ["group-0"]},
    )
    assert snapshot(table) == {"c": 3}


def test_start_commit_refuses_partition_paths_that_do_not_fit(tmp_path):
    table = city_table(tmp_path)
    with pytest.raises(
        HudiCoreError,
        match="cannot start UPSERT: partition paths are for INSERT_OVERWRITE and "
        "DELETE_PARTITION",
    ):
        table.start_commit("upsert", partition_paths=["city=sf"])
    with pytest.raises(HudiCoreError, match="'city=sf/..' is not a partition path"):
        table.start_commit("insert_overwrite", partition_paths=["city=sf/.."])
    assert table.pending_commits() == []
