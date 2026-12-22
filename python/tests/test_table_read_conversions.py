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

"""Reads converted to Arrow tables, pandas, lazy datasets and Arrow C streams."""

import subprocess
import sys
import textwrap

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from hudi import (
    HudiDataset,
    HudiFileGroupReader,
    HudiQueryType,
    HudiReadOptions,
    HudiTable,
)

SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("city", pa.string()),
        ("ts", pa.int64()),
        ("fare", pa.float64()),
    ]
)
NO_MATCH = HudiReadOptions(filters=[("id", "=", "none")])


def trips(*rows):
    ids, cities, ts, fares = zip(*rows)
    return pa.table({"id": ids, "city": cities, "ts": ts, "fare": fares}, schema=SCHEMA)


class Trips:
    def __init__(self, table, first):
        self.table = table
        self.first = first


@pytest.fixture(params=["cow", "mor"])
def trips_table(request, tmp_path):
    """t1..t3 appended, then t2 updated, t3 deleted and t4 inserted in later commits.

    On MOR the later commits stay in log files, so only a merged read returns
    t2's new fare and drops t3.
    """
    table = HudiTable.create(
        str(tmp_path / "trips"),
        record_key="id",
        partition_by="city",
        ordering_fields="ts",
        table_type=request.param,
    )
    first = table.append(
        trips(("t1", "sf", 1, 30.0), ("t2", "sf", 1, 45.0), ("t3", "nyc", 1, 20.0))
    )
    table.upsert(trips(("t2", "sf", 2, 50.0), ("t4", "nyc", 2, 10.0)))
    table.delete("id = 't3'")
    if request.param == "mor":
        assert any(s.has_log_files() for s in table.get_file_slices())
    return Trips(table, first)


LATEST = {"t1": 30.0, "t2": 50.0, "t4": 10.0}
AT_FIRST_COMMIT = {"t1": 30.0, "t2": 45.0, "t3": 20.0}


def fares(arrow_table):
    return dict(zip(arrow_table["id"].to_pylist(), arrow_table["fare"].to_pylist()))


def test_to_pyarrow_table_returns_merged_rows_with_the_read_schema(trips_table):
    table = trips_table.table
    result = table.to_pyarrow_table()
    assert fares(result) == LATEST
    assert result.schema == table.get_read_schema()
    assert result.schema.names[:5] == [
        "_hoodie_commit_time",
        "_hoodie_commit_seqno",
        "_hoodie_record_key",
        "_hoodie_partition_path",
        "_hoodie_file_name",
    ]
    assert result.schema.names[5:] == SCHEMA.names


def test_to_pyarrow_table_without_matching_rows_keeps_the_schema(trips_table):
    table = trips_table.table
    # A list of no batches carries no schema, which is what to_pyarrow_table fixes.
    with pytest.raises(ValueError, match="Must pass schema"):
        pa.Table.from_batches(list(table.read_stream(NO_MATCH)))

    result = table.to_pyarrow_table(NO_MATCH)
    assert result.num_rows == 0
    assert result.schema == table.get_read_schema()

    projected = NO_MATCH.with_projection(["fare", "id"])
    result = table.to_pyarrow_table(projected)
    assert result.num_rows == 0
    assert result.schema == pa.schema([("fare", pa.float64()), ("id", pa.string())])


def test_to_pyarrow_table_passes_time_travel_and_incremental_options(trips_table):
    table = trips_table.table
    as_of = HudiReadOptions().with_as_of_timestamp(trips_table.first.requested_time)
    assert fares(table.to_pyarrow_table(as_of)) == AT_FIRST_COMMIT

    incremental = (
        HudiReadOptions()
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(trips_table.first.completion_time)
    )
    changed = table.to_pyarrow_table(incremental)
    assert sorted(changed["id"].to_pylist()) == ["t2", "t4"]


def test_get_read_schema_of_a_table_without_commits(tmp_path):
    table = HudiTable.create(str(tmp_path / "empty"), record_key="id")
    assert table.get_read_schema() == pa.schema([])
    assert table.to_pyarrow_table().num_rows == 0
    assert table.to_pyarrow_table().num_columns == 0

    # The table has no columns to check a projection against, and reads nothing.
    projected = HudiReadOptions(projection=["id"])
    assert table.get_read_schema(projected) == pa.schema([])
    assert table.read(projected) == []
    stream = pa.RecordBatchReader.from_stream(table.read_stream(projected))
    assert stream.read_all() == pa.table([])
    assert table.to_pyarrow_table(projected) == pa.table([])
    assert table.to_dataset(projected).to_table() == pa.table([])


def test_to_pandas(trips_table):
    table = trips_table.table
    pytest.importorskip("pandas")
    frame = table.to_pandas(HudiReadOptions(projection=["id", "fare"]))
    assert list(frame.columns) == ["id", "fare"]
    assert dict(zip(frame["id"], frame["fare"])) == LATEST
    assert list(table.to_pandas(NO_MATCH).columns) == table.get_read_schema().names


def test_read_stream_exports_an_arrow_c_stream(trips_table):
    table = trips_table.table
    reader = pa.RecordBatchReader.from_stream(table.read_stream())
    assert reader.schema == table.get_read_schema()
    assert fares(reader.read_all()) == LATEST

    empty = pa.RecordBatchReader.from_stream(table.read_stream(NO_MATCH))
    assert empty.schema == table.get_read_schema()
    assert empty.read_all().num_rows == 0

    # requested_schema goes through pyarrow's casts.
    requested = pa.schema([("id", pa.large_string()), ("fare", pa.float64())])
    stream = table.read_stream(HudiReadOptions(projection=["id", "fare"]))
    cast = pa.RecordBatchReader.from_stream(stream, schema=requested).read_all()
    assert cast.schema == requested
    assert fares(cast) == LATEST
    dataset = table.to_dataset(HudiReadOptions(projection=["id", "fare"]))
    cast = pa.RecordBatchReader.from_stream(dataset, schema=requested).read_all()
    assert cast.schema == requested
    assert fares(cast) == LATEST


def test_file_group_reader_stream_exports_the_schema_of_its_first_batch(trips_table):
    table = trips_table.table
    reader = HudiFileGroupReader(table.base_url, table.hudi_options())
    exported_rows = 0
    for file_slice in table.get_file_slices():
        stream = reader.read_file_slice_stream(file_slice)
        # An export dropped after reading only its schema leaves every batch on the stream.
        pa.RecordBatchReader.from_stream(stream).schema
        exported = pa.RecordBatchReader.from_stream(stream).read_all()
        # The export consumed the stream; asking again ends at once.
        assert list(stream) == []
        expected = reader.read_file_slice(file_slice)
        if expected.num_rows:
            assert exported.schema == expected.schema
            assert exported.to_pylist() == expected.to_pylist()
        else:
            # The delete emptied t3's slice: a stream without batches has no schema.
            assert exported.num_columns == 0 and exported.num_rows == 0
        exported_rows += exported.num_rows
    assert exported_rows == len(LATEST)


def test_stream_feeds_polars_and_duckdb(trips_table):
    table = trips_table.table
    pl = pytest.importorskip("polars")
    duckdb = pytest.importorskip("duckdb")
    options = HudiReadOptions(projection=["id", "fare"])

    frame = pl.DataFrame(table.read_stream(options))
    assert dict(zip(frame["id"], frame["fare"])) == LATEST
    # from_arrow reads a stream object as one struct column.
    frame = pl.from_arrow(table.read_stream(options)).struct.unnest()
    assert dict(zip(frame["id"], frame["fare"])) == LATEST

    relation = duckdb.from_arrow(table.read_stream(options))
    rows = relation.filter("fare > 20").order("id").fetchall()
    assert rows == [("t1", 30.0), ("t2", 50.0)]


class RecordingTable:
    """Delegates to a HudiTable and records the options of each streamed read."""

    def __init__(self, table):
        self._table = table
        self.reads = []

    def get_read_schema(self, options):
        return self._table.get_read_schema(options)

    def read_stream(self, options):
        self.reads.append(options)
        return self._table.read_stream(options)

    def to_pyarrow_table(self, options):
        self.reads.append(options)
        return self._table.to_pyarrow_table(options)


def test_dataset_is_lazy_and_rescannable(trips_table):
    table = trips_table.table
    recording = RecordingTable(table)
    dataset = HudiDataset(recording)
    assert recording.reads == []
    assert dataset.schema == table.get_read_schema()

    assert fares(dataset.to_table()) == LATEST
    assert fares(dataset.to_table()) == LATEST
    assert len(recording.reads) == 2
    assert isinstance(table.to_dataset(), HudiDataset)


def test_dataset_reads_from_a_thread_with_a_small_stack(trips_table):
    """DuckDB starts a dataset's read on one of its scan threads, which have 512 KiB of
    stack on macOS; the read must not run on that stack."""
    script = textwrap.dedent(
        f"""
        import threading
        import pyarrow as pa
        from hudi import HudiReadOptions, HudiTable

        table = HudiTable({trips_table.table.base_url!r})
        rows = []

        def scan():
            dataset = table.to_dataset()
            rows.append(pa.RecordBatchReader.from_stream(dataset).read_all().num_rows)
            rows.append(dataset.to_table(columns=["id"]).num_rows)
            rows.append(table.to_pyarrow_table(HudiReadOptions(projection=["id"])).num_rows)
            rows.append(sum(batch.num_rows for batch in table.read_stream()))

        threading.stack_size(256 * 1024)
        thread = threading.Thread(target=scan)
        thread.start()
        thread.join()
        print(rows)
        """
    )
    run = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=120
    )
    assert run.returncode == 0, run.stderr[-2000:]
    assert run.stdout.strip() == "[3, 3, 3, 3]"


def test_dataset_refuses_pyarrow_older_than_15(trips_table, monkeypatch):
    monkeypatch.setattr(pa, "__version__", "14.0.2")
    with pytest.raises(ImportError, match="pyarrow 15 or later; pyarrow 14.0.2"):
        trips_table.table.to_dataset()


def test_dataset_scan_reads_only_its_columns_and_applies_its_filter(trips_table):
    table = trips_table.table
    recording = RecordingTable(table)
    dataset = HudiDataset(recording)

    result = dataset.to_table(columns=["id", "fare"], filter=pc.field("fare") > 20)
    assert fares(result) == {"t1": 30.0, "t2": 50.0}
    assert recording.reads[-1].projection == ["id", "fare"]

    # A filter on a column the scan does not return needs every column read.
    result = dataset.to_table(columns=["id"], filter=pc.field("fare") > 20)
    assert sorted(result["id"].to_pylist()) == ["t1", "t2"]
    assert recording.reads[-1].projection is None

    assert dataset.count_rows() == 3
    assert recording.reads[-1].projection == ["_hoodie_commit_time"]
    assert dataset.count_rows(filter=pc.field("fare") < 40) == 2
    assert dataset.head(1, columns=["id"]).num_rows == 1
    batches = list(dataset.to_batches(columns=["fare"], batch_size=1))
    assert sorted(f for b in batches for f in b["fare"].to_pylist()) == [
        10.0,
        30.0,
        50.0,
    ]
    assert recording.reads[-1].batch_size() == 1

    with pytest.raises(pa.ArrowInvalid, match="no_such_column"):
        dataset.to_table(columns=["no_such_column"])


def test_dataset_scan_with_a_positional_filter_reads_every_column(trips_table):
    """``pc.field(0)`` is ``_hoodie_commit_time`` in the read schema but ``id`` in a read
    narrowed to the scan's columns, so the scan must not narrow the read."""
    table = trips_table.table
    recording = RecordingTable(table)
    dataset = HudiDataset(recording)
    first_commit = pc.field(0) == trips_table.first.requested_time

    result = dataset.to_table(columns=["id", "city"], filter=first_commit)
    assert result.to_pylist() == [{"id": "t1", "city": "sf"}]
    assert recording.reads[-1].projection is None


def test_dataset_options_pass_through(trips_table):
    table = trips_table.table
    as_of = HudiReadOptions().with_as_of_timestamp(trips_table.first.requested_time)
    assert fares(table.to_dataset(as_of).to_table()) == AT_FIRST_COMMIT

    partition = HudiReadOptions(
        filters=[("city", "=", "sf")], projection=["id", "fare"]
    )
    dataset = table.to_dataset(partition)
    assert dataset.schema.names == ["id", "fare"]
    assert fares(dataset.to_table()) == {"t1": 30.0, "t2": 50.0}

    empty = table.to_dataset(NO_MATCH)
    assert empty.to_table().num_rows == 0
    assert empty.to_table().schema == table.get_read_schema()

    incremental = (
        HudiReadOptions()
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(trips_table.first.completion_time)
    )
    changed = table.to_dataset(incremental).to_table(columns=["id"])
    assert sorted(changed["id"].to_pylist()) == ["t2", "t4"]


def test_incremental_dataset_export_falls_back_to_its_own_schema(
    trips_table, monkeypatch
):
    """A reader that cannot cast, as on pyarrow 15, exports the read's own schema."""
    asked = []

    class NoCasts:
        def __init__(self, reader):
            self.reader = reader

        def __arrow_c_stream__(self, requested_schema=None):
            asked.append(requested_schema is not None)
            if requested_schema is not None:
                raise NotImplementedError("Casting to requested_schema")
            return self.reader.__arrow_c_stream__()

    reader = HudiDataset._reader
    monkeypatch.setattr(
        HudiDataset, "_reader", lambda self, options: NoCasts(reader(self, options))
    )
    incremental = (
        HudiReadOptions(projection=["id", "fare"])
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(trips_table.first.completion_time)
    )
    dataset = trips_table.table.to_dataset(incremental)
    requested = pa.schema([("id", pa.large_string()), ("fare", pa.float64())])
    exported = pa.RecordBatchReader.from_stream(dataset, schema=requested).read_all()
    assert asked == [True, False]
    assert exported.schema == pa.schema([("id", pa.string()), ("fare", pa.float64())])
    assert fares(exported) == {"t2": 50.0, "t4": 10.0}


def test_polars_scans_the_dataset_with_pushdown(trips_table):
    table = trips_table.table
    pl = pytest.importorskip("polars")
    recording = RecordingTable(table)
    frame = (
        pl.scan_pyarrow_dataset(HudiDataset(recording))
        .filter(pl.col("fare") > 20)
        .select("id")
        .sort("id")
        .collect()
    )
    assert frame["id"].to_list() == ["t1", "t2"]
    assert set(recording.reads[-1].projection) == {"id", "fare"}

    empty = pl.scan_pyarrow_dataset(table.to_dataset(NO_MATCH)).collect()
    assert empty.height == 0
    assert empty.columns == table.get_read_schema().names


def test_duckdb_queries_the_dataset(trips_table):
    table = trips_table.table
    duckdb = pytest.importorskip("duckdb")
    recording = RecordingTable(table)
    trips = HudiDataset(recording)
    query = "select id, fare from trips where fare > 20 order by id"
    assert duckdb.sql(query).fetchall() == [("t1", 30.0), ("t2", 50.0)]
    assert duckdb.sql(query).fetchall() == [("t1", 30.0), ("t2", 50.0)]
    # Each query reads the table again.
    assert len(recording.reads) == 2

    con = duckdb.connect()
    con.register(
        "cheap", trips.scanner(columns=["id", "fare"], filter=pc.field("fare") < 40)
    )
    assert con.sql("select * from cheap order by id").fetchall() == [
        ("t1", 30.0),
        ("t4", 10.0),
    ]

    as_of = HudiReadOptions().with_as_of_timestamp(trips_table.first.requested_time)
    con.register("old", table.to_dataset(as_of))
    assert con.sql("select count(*) from old").fetchall() == [(3,)]

    con.register("empty", table.to_dataset(NO_MATCH))
    assert con.sql("select count(*) from empty").fetchall() == [(0,)]


def test_dataset_schema_follows_writes_through_its_table(tmp_path):
    table = HudiTable.create(str(tmp_path / "t"), record_key="id")
    dataset = table.to_dataset()
    assert dataset.schema == pa.schema([])

    table.append(trips(("t1", "sf", 1, 30.0)))
    assert dataset.schema == table.get_read_schema()
    assert dataset.to_table(columns=["id"])["id"].to_pylist() == ["t1"]


def test_import_hudi_without_the_pyarrow_dataset_module():
    script = textwrap.dedent(
        """
        import sys
        sys.modules["pyarrow.dataset"] = None
        import hudi
        try:
            hudi.HudiDataset(None)
        except ImportError:
            print("to_dataset needs pyarrow.dataset")
        """
    )
    run = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=120
    )
    assert run.returncode == 0, run.stderr[-2000:]
    assert run.stdout.strip() == "to_dataset needs pyarrow.dataset"
