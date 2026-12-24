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

"""Table read tests using v8_trips_8i3u1d (MOR, partitioned by city).

SQL: 8 inserts, UPDATE rider-A fare=0, DELETE rider-F,
UPDATE rider-J fare=0, DELETE rider-J, UPDATE rider-G fare=0.
Final state: 6 rows (riders A, C, D, E, G, I).
"""

import pyarrow as pa
import pytest

from hudi import HudiCoreError, HudiReadOptions, HudiTable


def test_read_table_has_correct_schema(v8_trips_table):
    table = HudiTable(v8_trips_table)

    assert table.get_schema_with_meta_fields().names == [
        "_hoodie_commit_time",
        "_hoodie_commit_seqno",
        "_hoodie_record_key",
        "_hoodie_partition_path",
        "_hoodie_file_name",
        "ts",
        "uuid",
        "rider",
        "driver",
        "fare",
        "city",
    ]


def test_read_table_has_correct_partition_schema(v8_trips_table):
    table = HudiTable(v8_trips_table)
    assert table.get_partition_schema().names == ["city"]


def test_read_table_returns_correct_file_slices(v8_trips_table):
    table = HudiTable(v8_trips_table)

    file_slices = table.get_file_slices()
    assert len(file_slices) == 3
    assert all(f.base_file_byte_size > 0 for f in file_slices)
    partition_prefixes = sorted(
        f.base_file_relative_path().split("/")[0] for f in file_slices
    )
    assert partition_prefixes == [
        "city=chennai",
        "city=san_francisco",
        "city=sao_paulo",
    ]


def test_read_table_can_read_from_batches(v8_trips_table):
    table = HudiTable(v8_trips_table)

    file_slices = table.get_file_slices()
    file_slice_paths = [f.base_file_relative_path() for f in file_slices]
    batch = table.create_file_group_reader_with_options().read_file_slice_from_paths(
        file_slice_paths[0], []
    )
    t = pa.Table.from_batches([batch])
    assert t.num_rows > 0
    assert t.num_columns == 11

    all_slices = table.get_file_slices()
    assert len(all_slices) == 3


def test_read_table_returns_correct_data(v8_trips_table):
    table = HudiTable(v8_trips_table)

    batches = table.read()
    t = (
        pa.Table.from_batches(batches)
        .select(["ts", "uuid", "rider", "fare"])
        .sort_by("ts")
    )
    rows = t.to_pylist()

    # 6 surviving rows (8 inserts - 2 deletes: rider-F, rider-J)
    assert len(rows) == 6

    rider_fares = {r["rider"]: r["fare"] for r in rows}
    assert rider_fares == {
        "rider-D": 33.9,
        "rider-C": 27.7,
        "rider-A": 0.0,  # updated fare=0
        "rider-I": 41.06,
        "rider-E": 93.5,
        "rider-G": 0.0,  # updated fare=0
    }

    assert "rider-F" not in rider_fares
    assert "rider-J" not in rider_fares

    uuid_riders = {r["uuid"]: r["rider"] for r in rows}
    assert uuid_riders["334e26e9-8355-45cc-97c6-c31daf0df330"] == "rider-A"
    assert uuid_riders["9909a8b1-2d15-4d3d-8ec9-efc48c536a00"] == "rider-D"
    assert uuid_riders["7a84095f-737f-40bc-b62f-6b69664712d2"] == "rider-G"


def test_read_table_for_partition(v8_trips_table):
    table = HudiTable(v8_trips_table)

    batches = table.read(HudiReadOptions(filters=[("city", "=", "san_francisco")]))
    t = (
        pa.Table.from_batches(batches)
        .select(["ts", "uuid", "rider", "fare"])
        .sort_by("ts")
    )
    rows = t.to_pylist()

    assert len(rows) == 4
    rider_fares = {r["rider"]: r["fare"] for r in rows}
    assert rider_fares == {
        "rider-D": 33.9,
        "rider-C": 27.7,
        "rider-A": 0.0,
        "rider-E": 93.5,
    }


def test_table_apis_as_of_timestamp(v8_trips_table):
    table = HudiTable(v8_trips_table)

    timeline = table.get_timeline()
    all_commits = timeline.get_completed_commits()
    first_commit = all_commits[0].requested_time

    options_at_first = HudiReadOptions().with_as_of_timestamp(first_commit)
    all_slices = table.get_file_slices(options_at_first)
    assert len(all_slices) == 3
    partition_prefixes = sorted(
        f.base_file_relative_path().split("/")[0] for f in all_slices
    )
    assert partition_prefixes == [
        "city=chennai",
        "city=san_francisco",
        "city=sao_paulo",
    ]

    # get_completed_commits() returns compaction commits for MOR tables.
    # The sole compaction commit predates the final deltacommit (rider-G update).
    batches = table.read(options_at_first)
    t = (
        pa.Table.from_batches(batches)
        .select(["ts", "uuid", "rider", "fare"])
        .sort_by("ts")
    )
    rows = t.to_pylist()
    assert len(rows) == 6

    rider_fares = {r["rider"]: r["fare"] for r in rows}
    assert rider_fares["rider-A"] == 0.0  # updated before compaction
    assert rider_fares["rider-D"] == 33.9
    assert rider_fares["rider-C"] == 27.7
    assert rider_fares["rider-G"] == 43.40  # not yet updated at compaction time


def test_convert_filters_valid(v8_trips_table):
    table = HudiTable(v8_trips_table)

    filters = [
        ("city", "=", "san_francisco"),
        ("city", ">", "san_francisco"),
        ("city", "<", "san_francisco"),
        ("city", "<=", "san_francisco"),
        ("city", ">=", "san_francisco"),
    ]

    expected = [1, 1, 1, 2, 2]

    for f, exp in zip(filters, expected):
        file_slices = table.get_file_slices(HudiReadOptions(filters=[f]))
        assert len(file_slices) == exp, (
            f"Filter {f} expected {exp} slices, got {len(file_slices)}"
        )


def test_read_snapshot_filters_apply_as_row_predicate(v8_trips_table):
    """Filters on a non-partition column drop rows during reading.

    'rider' is a non-partition column. Filtering on it does not prune any files
    (since stats may not exclude the file), but rows must still be filtered.
    """
    table = HudiTable(v8_trips_table)
    options = HudiReadOptions(filters=[("rider", "=", "rider-A")])
    batches = table.read(options)
    t = pa.Table.from_batches(batches)
    assert t.num_rows == 1
    assert t.column("rider").to_pylist() == ["rider-A"]


def test_read_snapshot_stream_filters_apply_as_row_predicate(v8_trips_table):
    table = HudiTable(v8_trips_table)
    options = HudiReadOptions(filters=[("rider", "=", "rider-A")])
    batches = list(table.read_stream(options))
    t = pa.Table.from_batches(batches)
    assert t.num_rows == 1
    assert t.column("rider").to_pylist() == ["rider-A"]


KEYS = [" a", "a", "b ", "b", "c,d"]


@pytest.fixture
def spaced_keys_table(tmp_path) -> HudiTable:
    table = HudiTable.create(str(tmp_path / "t"), record_key="id")
    table.append(pa.table({"id": KEYS, "tag": KEYS}))
    return table


def _ids(table: HudiTable, filters) -> list:
    batches = table.read(HudiReadOptions(filters=filters))
    return sorted(id_ for batch in batches for id_ in batch.column("id").to_pylist())


# "id" is the record key, so its IN filters also go through the record index;
# "tag" holds the same values and is filtered by the row mask alone.
@pytest.mark.parametrize("column", ["id", "tag"])
@pytest.mark.parametrize(
    "op, values, expected",
    [
        ("IN", [" a"], [" a"]),
        ("IN", ["b "], ["b "]),
        ("IN", ["c,d", "a"], ["a", "c,d"]),
        ("IN", (" a", "b"), [" a", "b"]),
        ("NOT IN", [" a", "c,d"], ["a", "b", "b "]),
        ("NOT IN", ["b"], [" a", "a", "b ", "c,d"]),
    ],
)
def test_in_filter_list_values_match_exactly(
    spaced_keys_table, column, op, values, expected
):
    assert _ids(spaced_keys_table, [(column, op, values)]) == expected


def test_in_filter_string_value_is_split_and_trimmed(spaced_keys_table):
    assert _ids(spaced_keys_table, [("id", "IN", " a")]) == ["a"]
    assert _ids(spaced_keys_table, [("id", "IN", "b , a")]) == ["a", "b"]
    assert _ids(spaced_keys_table, [("id", "IN", "c\\,d")]) == ["c,d"]


def test_in_filter_list_round_trips_through_options(spaced_keys_table):
    options = HudiReadOptions(filters=[("id", "IN", [" a", "c,d"]), ("tag", "=", "x")])
    assert options.filters == [("id", "IN", [" a", "c,d"]), ("tag", "=", "x")]
    assert HudiReadOptions().with_filters(options.filters).filters == options.filters
    assert '("id", "IN", [" a", "c,d"]), ("tag", "=", "x")' in repr(options)
    # A string value reads back as the list it was parsed into.
    assert HudiReadOptions(filters=[("id", "IN", " a,b ")]).filters == [
        ("id", "IN", ["a", "b"])
    ]


def test_in_filter_list_rejects_bad_cardinality():
    with pytest.raises(HudiCoreError, match="at least one value"):
        HudiReadOptions(filters=[("id", "IN", [])])


def test_in_filter_list_items_must_be_strings():
    with pytest.raises(TypeError):
        HudiReadOptions(filters=[("id", "IN", [1, 2])])
    with pytest.raises(TypeError):
        HudiReadOptions().with_filters([("id", "IN", ["a", None])])


@pytest.mark.parametrize("op", ["=", "!=", "<", ">="])
@pytest.mark.parametrize("value", [["a"], ["a", "b"]])
def test_list_filter_value_is_rejected_for_single_value_operators(op, value):
    with pytest.raises(HudiCoreError, match="only IN and NOT IN take a list"):
        HudiReadOptions(filters=[("id", op, value)])
    with pytest.raises(HudiCoreError, match="only IN and NOT IN take a list"):
        HudiReadOptions().with_filters([("id", op, tuple(value))])
