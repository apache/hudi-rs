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

"""File group reader tests using v8_trips_8i3u1d (MOR, partitioned by city).

SQL: 8 inserts, 3 updates (A, J, G fare=0), 2 deletes (F, J).
Final: san_francisco(4 rows), sao_paulo(1), chennai(1).
"""

import glob
import os

import pyarrow as pa
import pytest

from hudi import HudiCoreError, HudiFileGroupReader, HudiTable
from hudi._internal import get_test_table_path


def test_file_group_api_read_file_slice(v8_trips_table):
    table = HudiTable(v8_trips_table)
    file_group_reader = HudiFileGroupReader(v8_trips_table)

    file_slices = table.get_file_slices()
    sf_slice = [
        f for f in file_slices if "san_francisco" in f.base_file_relative_path()
    ][0]

    batch = file_group_reader.read_file_slice(sf_slice)

    t = pa.Table.from_batches([batch]).select(["rider", "fare"]).sort_by("rider")
    rows = t.to_pylist()
    assert len(rows) == 4
    rider_fares = {r["rider"]: r["fare"] for r in rows}
    assert rider_fares == {
        "rider-A": 0.0,
        "rider-C": 27.7,
        "rider-D": 33.9,
        "rider-E": 93.5,
    }


def test_file_group_api_read_file_slice_from_paths(v8_trips_table):
    table = HudiTable(v8_trips_table)
    file_group_reader = HudiFileGroupReader(v8_trips_table)

    file_slices = table.get_file_slices()
    sf_slice = [
        f for f in file_slices if "san_francisco" in f.base_file_relative_path()
    ][0]
    sf_path = sf_slice.base_file_relative_path()

    batch = file_group_reader.read_file_slice_from_paths(sf_path, [])

    assert batch.num_rows == 4
    assert batch.num_columns > 0


def _log_files(table_path):
    return sorted(
        os.path.relpath(f, table_path)
        for f in glob.glob(f"{table_path}/**/.*.log.*", recursive=True)
        if "/.hoodie/" not in f
    )


def _keys_and_commit_times(batch):
    return sorted(
        zip(
            batch.column("_hoodie_record_key").to_pylist(),
            batch.column("_hoodie_commit_time").to_pylist(),
        )
    )


def test_merge_log_files_without_a_base_file():
    table_path = get_test_table_path("table_log_only", "mor_avro")
    reader = HudiTable(table_path).create_file_group_reader_with_options()

    batch = reader.read_file_slice_from_paths("", _log_files(table_path))

    # k1 is updated by the second log file and k3 deleted by the third.
    assert _keys_and_commit_times(batch) == [
        ("k1", "20260409030527298"),
        ("k2", "20260409030525348"),
    ]


@pytest.mark.parametrize(
    "table_name, expected",
    [
        # Below version 8 the log-block scan drops the uncommitted block of "b".
        ("table_uncommitted_log_v6", [("a", "20260815174512044")]),
        # From version 8 the given files are merged as they are.
        (
            "table_uncommitted_log_v9",
            [("a", "20260815174516261"), ("b", "20260815174515144")],
        ),
    ],
)
def test_merge_log_files_of_an_uncommitted_write(table_name, expected):
    table_path = get_test_table_path(table_name, "mor_avro")
    table = HudiTable(table_path)
    reader = table.create_file_group_reader_with_options()

    batch = reader.read_file_slice_from_paths("", _log_files(table_path))
    assert _keys_and_commit_times(batch) == expected

    (file_slice,) = table.get_file_slices()
    batch = reader.read_file_slice_from_paths("", file_slice.log_files_relative_paths())
    assert _keys_and_commit_times(batch) == [expected[0]]


def test_merge_log_files_without_the_table_schema_is_an_error():
    table_path = get_test_table_path("table_log_only", "mor_avro")
    reader = HudiFileGroupReader(table_path)

    with pytest.raises(HudiCoreError, match="needs the table's schema"):
        reader.read_file_slice_from_paths("", _log_files(table_path))
    with pytest.raises(HudiCoreError, match="needs the table's schema"):
        list(reader.read_file_slice_from_paths_stream("", _log_files(table_path)))
