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

"""Tests for hudi.ray. Some compare a Ray read with the same read through HudiTable."""

import functools
import inspect
import os
import shutil
import subprocess
import sys

import pyarrow as pa
import pytest

from hudi import (
    HudiQueryType,
    HudiReadOptions,
    HudiSchemaMismatchError,
    HudiTable,
)
from hudi._internal import get_test_table_path

ray = pytest.importorskip("ray")

import hudi.ray  # noqa: E402

READ_OPTIMIZED = {"hoodie.read.use.read_optimized.mode": "true"}
COW_TABLES = [
    ("v6_nonpartitioned", "cow"),
    ("v8_nonpartitioned", "cow"),
    ("v9_txns_simple_nometa", "cow"),
]
MOR_TABLES = [
    ("v6_trips_8i3d", "mor_avro"),
    ("v8_trips_8i3u1d", "mor_avro"),
    ("table_log_only", "mor_avro"),
]


@pytest.fixture(scope="module", autouse=True)
def ray_cluster():
    # The Ray example in the docs tests may have started Ray already.
    ray.init(num_cpus=2, include_dashboard=False, ignore_reinit_error=True)
    yield
    ray.shutdown()


@pytest.fixture
def trips(tmp_path) -> HudiTable:
    """A merge-on-read table: b is updated in a log file, and c is deleted in one."""
    table = HudiTable.create(
        str(tmp_path / "trips"), record_key="id", partition_by="city", table_type="mor"
    )
    table.append(
        pa.table({"id": ["a", "b", "c"], "city": ["sf", "sf", "la"], "fare": [1, 2, 3]})
    )
    table.upsert(pa.table({"id": ["b"], "city": ["sf"], "fare": [20]}))
    table.delete_keys(["c"])
    return HudiTable(table.base_url)


def fares(dataset):
    return {row["id"]: row["fare"] for row in dataset.take_all()}


def completed_commits(table: HudiTable):
    timeline = table.get_timeline()
    commits = timeline.get_completed_commits() + timeline.get_completed_deltacommits()
    return sorted(commits, key=lambda commit: commit.requested_time)


def sorted_rows(table: pa.Table):
    return sorted(table.to_pylist(), key=repr)


def read_tasks_rows(tasks):
    return sorted_rows(pa.concat_tables(block for task in tasks for block in task()))


def assert_same_read(path, options: HudiReadOptions, **read_args):
    """Check the Ray read against the HudiTable read with ``options``; return its rows."""
    expected = HudiTable(path).to_pyarrow_table(options)

    dataset = hudi.ray.read_hudi(path, **read_args)

    # Count before reading the rows, to catch a wrong row count in the read tasks.
    assert dataset.count() == expected.num_rows > 0
    actual = pa.concat_tables(ray.get(dataset.to_arrow_refs()))
    assert actual.schema.equals(expected.schema)
    assert dataset.schema().base_schema.equals(expected.schema)
    assert sorted_rows(actual) == sorted_rows(expected)
    return sorted_rows(actual)


@pytest.mark.parametrize("name,table_type", COW_TABLES + MOR_TABLES)
def test_snapshot_read_matches_hudi_table(name, table_type):
    path = get_test_table_path(name, table_type)

    assert_same_read(path, HudiReadOptions())


@pytest.mark.parametrize("name", ["v6_trips_8i3d", "v8_trips_8i3u1d"])
def test_read_optimized_read_matches_hudi_table(name):
    path = get_test_table_path(name, "mor_avro")

    rows = assert_same_read(
        path, HudiReadOptions(hudi_options=READ_OPTIMIZED), hudi_options=READ_OPTIMIZED
    )

    assert rows != sorted_rows(HudiTable(path).to_pyarrow_table())


@pytest.mark.parametrize("name,table_type", COW_TABLES + MOR_TABLES[1:])
def test_incremental_read_matches_hudi_table(name, table_type):
    path = get_test_table_path(name, table_type)
    first = completed_commits(HudiTable(path))[0]
    start = first.completion_time or first.requested_time
    options = HudiReadOptions().with_query_type(HudiQueryType.Incremental)

    rows = assert_same_read(
        path,
        options.with_start_timestamp(start),
        query_type="incremental",
        hudi_options={"hoodie.read.start.timestamp": start},
    )

    assert rows != sorted_rows(HudiTable(path).to_pyarrow_table())


def test_as_of_timestamp_uses_the_schema_of_that_commit():
    path = get_test_table_path("table_evo_add_col", "mor_avro")
    table = HudiTable(path)
    first = completed_commits(table)[0].requested_time

    assert_same_read(
        path,
        HudiReadOptions().with_as_of_timestamp(first),
        hudi_options={"hoodie.read.as.of.timestamp": first},
    )

    assert "extra" in table.get_schema().names
    dataset = hudi.ray.read_hudi(
        path, hudi_options={"hoodie.read.as.of.timestamp": first}
    )
    assert "extra" not in dataset.schema().names


def test_merges_log_files(trips):
    assert fares(hudi.ray.read_hudi(trips.base_url)) == {"a": 1, "b": 20}
    assert fares(hudi.ray.read_hudi(trips.base_url, hudi_options=READ_OPTIMIZED)) == {
        "a": 1,
        "b": 2,
        "c": 3,
    }


def test_filters_skip_partitions(trips):
    dataset = hudi.ray.read_hudi(trips.base_url, filters=[("city", "=", "sf")])

    assert fares(dataset) == {"a": 1, "b": 20}
    input_files = dataset.input_files()
    assert len(input_files) == 2
    assert all("/city=sf/" in path for path in input_files)


@pytest.mark.parametrize(
    "filters,expected",
    [
        ([("fare", ">", "5")], {"b": 20, "d": 40}),
        # Files have b's old fare, 2, in the base file and its new fare in a log file.
        ([("fare", "<", "5")], {"a": 1}),
        ([("city", "=", "sf"), ("fare", ">", "5")], {"b": 20}),
        ([("id", "IN", ["a", "d", "x"])], {"a": 1, "d": 40}),
        ([("fare", ">", "100")], {}),
    ],
)
def test_filters_return_only_matching_rows(trips, filters, expected):
    trips.append(pa.table({"id": ["d", "e"], "city": ["la", "la"], "fare": [40, None]}))

    dataset = hudi.ray.read_hudi(trips.base_url, filters=filters)

    assert dataset.count() == len(expected)
    assert fares(dataset) == expected


@pytest.mark.parametrize("table_type", ["cow", "mor"])
def test_filters_apply_to_incremental_reads(tmp_path, table_type):
    path = str(tmp_path / "trips")
    table = HudiTable.create(path, record_key="id", table_type=table_type)
    table.append(pa.table({"id": ["a", "b"], "fare": [1, 2]}))
    first = HudiTable(path).get_timeline().get_latest_completion_time()
    table.upsert(pa.table({"id": ["a", "b", "c"], "fare": [10, 20, 30]}))

    dataset = hudi.ray.read_hudi(
        path,
        query_type="incremental",
        filters=[("fare", ">", "15")],
        hudi_options={"hoodie.read.start.timestamp": first},
    )

    assert fares(dataset) == {"b": 20, "c": 30}


def test_filter_on_an_unknown_column_fails(trips):
    with pytest.raises(HudiSchemaMismatchError, match="nope"):
        hudi.ray.read_hudi(trips.base_url, filters=[("nope", "=", "1")])


def test_datasource_runs_the_ray_base_class_constructor():
    # Ray's pushdown rules read this state, which that constructor sets.
    assert hudi.ray.HudiDatasource("/tmp/unused").get_current_predicate() is None


@pytest.mark.parametrize(
    "start,end",
    [
        ("hoodie.read.start.timestamp", "hoodie.read.end.timestamp"),
        (
            "hoodie.read.file_group.start_timestamp",
            "hoodie.read.file_group.end_timestamp",
        ),
    ],
)
def test_incremental_window(trips, start, end):
    # A fourth commit, so that a missing end bound shows.
    trips.append(pa.table({"id": ["d"], "city": ["sf"], "fare": [4]}))
    insert, update, _, _ = (c.completion_time for c in completed_commits(trips))

    dataset = hudi.ray.read_hudi(
        trips.base_url,
        query_type="incremental",
        hudi_options={start: insert, end: update},
    )

    assert fares(dataset) == {"b": 20}


def test_incremental_end_leaves_out_later_log_blocks():
    # A version 6 plan can't leave out the log file of a later commit; the reader has to.
    path = get_test_table_path("v6_trips_8i3d", "mor_avro")
    first = completed_commits(HudiTable(path))[0].requested_time
    options = HudiReadOptions().with_query_type(HudiQueryType.Incremental)

    rows = assert_same_read(
        path,
        options.with_end_timestamp(first),
        query_type="incremental",
        hudi_options={"hoodie.read.end.timestamp": first},
    )

    assert len(rows) == 8


def test_reads_every_batch_of_a_file_slice(tmp_path):
    table = HudiTable.create(str(tmp_path / "batches"), record_key="id")
    table.append(pa.table({"id": [str(i) for i in range(10)]}))
    options = {"hoodie.read.stream.batch_size": "4"}

    (task,) = hudi.ray.HudiDatasource(
        table.base_url, hudi_options=options
    ).get_read_tasks(1)

    assert [block.num_rows for block in task()] == [4, 4, 2]


@pytest.mark.parametrize("query_type", ["snapshot", "incremental"])
def test_ignores_commit_completed_after_planning(query_type, tmp_path):
    # Log files of a version 6 table are named by the base file's commit, so the plan
    # already lists the log files of a delta commit that is still inflight.
    path = str(tmp_path / "trips")
    # Fixtures are shared between tests, so change a copy.
    shutil.copytree(get_test_table_path("v6_trips_8i3d", "mor_avro"), path)
    timeline = os.path.join(path, ".hoodie")
    commit = max(name for name in os.listdir(timeline) if name.endswith("commit"))
    os.rename(os.path.join(timeline, commit), tmp_path / commit)
    tasks = hudi.ray.HudiDatasource(path, query_type).get_read_tasks(2)
    planned = read_tasks_rows(tasks)
    assert len(planned) == 8

    os.rename(tmp_path / commit, os.path.join(timeline, commit))

    assert HudiTable(path).to_pyarrow_table().num_rows == 5
    assert read_tasks_rows(tasks) == planned


def test_empty_read_keeps_the_schema(trips):
    latest = trips.get_timeline().get_latest_completion_time()

    dataset = hudi.ray.read_hudi(
        trips.base_url,
        query_type="incremental",
        hudi_options={"hoodie.read.start.timestamp": latest},
    )

    assert dataset.count() == 0
    assert dataset.schema().names == trips.get_schema_with_meta_fields().names


@pytest.mark.parametrize("query_type", ["snapshot", "incremental"])
def test_table_without_commits(tmp_path, query_type):
    table = HudiTable.create(str(tmp_path / "empty"), record_key="id")

    assert hudi.ray.read_hudi(table.base_url, query_type=query_type).count() == 0


@pytest.mark.parametrize("parallelism", [1, 2, 100])
def test_read_tasks_cover_every_file_slice_once(parallelism):
    path = get_test_table_path("v8_trips_8i3u1d", "mor_avro")
    slices = HudiTable(path).get_file_slices()
    assert len(slices) == 3

    tasks = hudi.ray.HudiDatasource(path + "/").get_read_tasks(parallelism)

    assert len(tasks) == min(parallelism, len(slices))
    files = [file for task in tasks for file in task.metadata.input_files]
    assert sorted(files) == sorted(
        os.path.join(path, file)
        for s in slices
        for file in [s.base_file_relative_path(), *s.log_files_relative_paths()]
    )
    assert all(os.path.isfile(file) for file in files)
    assert sum(task.metadata.size_bytes for task in tasks) == sum(
        s.total_size_bytes() for s in slices
    )
    assert read_tasks_rows(tasks) == sorted_rows(HudiTable(path).to_pyarrow_table())


def test_log_only_file_slice_has_no_base_file():
    path = get_test_table_path("table_log_only", "mor_avro")

    (task,) = hudi.ray.HudiDatasource(path).get_read_tasks(1)

    assert task.metadata.input_files
    assert all(".log." in file for file in task.metadata.input_files)
    assert all(os.path.isfile(file) for file in task.metadata.input_files)


def test_relative_path(tmp_path, monkeypatch):
    # The workers keep the directory in which Ray was started.
    monkeypatch.chdir(tmp_path)
    HudiTable.create("trips", record_key="id").append(pa.table({"id": ["a", "b"]}))

    assert hudi.ray.read_hudi("trips").count() == 2


def test_read_tasks_open_the_table_with_the_same_options(trips, monkeypatch):
    opened = []
    open_table = hudi.ray._open_table

    def record(table_uri, hudi_options, storage_options):
        opened.append((hudi_options, storage_options))
        return open_table(table_uri, hudi_options, storage_options)

    monkeypatch.setattr(hudi.ray, "_open_table", record)
    storage_options = {"aws_region": "us-west-2"}
    datasource = hudi.ray.HudiDatasource(
        trips.base_url, hudi_options=READ_OPTIMIZED, storage_options=storage_options
    )
    (task,) = datasource.get_read_tasks(1)
    list(task())

    assert opened == [(READ_OPTIMIZED, storage_options)] * 2


def test_passes_ray_arguments_on(monkeypatch):
    passed = {}
    read_datasource = ray.data.read_datasource

    @functools.wraps(read_datasource)
    def record(datasource, **kwargs):
        passed.update(kwargs)

    monkeypatch.setattr(ray.data, "read_datasource", record)
    supported = inspect.signature(read_datasource).parameters
    hudi_args = {"query_type", "filters", "hudi_options", "storage_options"}
    ray_args = {
        name: object()
        for name, parameter in inspect.signature(hudi.ray.read_hudi).parameters.items()
        if parameter.kind is parameter.KEYWORD_ONLY
        and name not in hudi_args
        and name in supported
    }
    assert {"num_cpus", "concurrency", "override_num_blocks"} <= ray_args.keys()

    hudi.ray.read_hudi("/tmp/unused", **ray_args)

    assert passed == ray_args


@pytest.mark.skipif(
    not hasattr(ray.data, "read_hudi"), reason="this Ray has no read_hudi"
)
def test_takes_the_arguments_of_ray_read_hudi():
    ours = inspect.signature(hudi.ray.read_hudi).parameters
    rays = inspect.signature(ray.data.read_hudi).parameters

    assert rays.keys() <= ours.keys()
    assert all(ours[name].kind == rays[name].kind for name in rays)
    assert all(ours[name].default == rays[name].default for name in rays)


def test_rejects_an_argument_ray_does_not_support(monkeypatch):
    # Ray before 2.59 has no `resources` argument and would ignore it.
    monkeypatch.setattr(ray.data, "read_datasource", lambda datasource, num_cpus: None)

    with pytest.raises(TypeError, match="does not support resources"):
        hudi.ray.read_hudi("/tmp/unused", num_cpus=1, resources={"disk": 1})


def test_unknown_query_type():
    with pytest.raises(ValueError, match="Supported types are"):
        hudi.ray.read_hudi("/tmp/unused", query_type="time_travel")


def test_hudi_does_not_need_ray():
    code = """
import sys
sys.modules["ray"] = None  # makes `import ray` fail
import hudi
try:
    import hudi.ray
except ImportError as e:
    print(e)
"""
    run = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)

    assert run.returncode == 0, run.stderr
    assert 'pip install "hudi[ray]"' in run.stdout
