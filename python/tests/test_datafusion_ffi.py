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

"""Reads through the FFI table provider, against the real DataFusion Python package.

This is the one path where a version skew between the `datafusion-ffi` this
crate is built against and the `datafusion` wheel installed alongside it shows
up, and it shows up as an ABI mismatch rather than a compile error, so nothing
else in the suite would catch it.
"""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

datafusion = pytest.importorskip("datafusion")

from hudi import HudiTable  # noqa: E402
from hudi._internal import HudiDataFusionDataSource, get_test_table_path  # noqa: E402


@pytest.fixture
def v6_table() -> str:
    return get_test_table_path("v6_simplekeygen_nonhivestyle", "cow")


def test_datafusion_ffi_reads_through_the_table_provider(v6_table):
    ctx = datafusion.SessionContext()
    ctx.register_table("hudi_t", HudiDataFusionDataSource(v6_table))

    rows = []
    for batch in ctx.sql(
        'SELECT id, name, "isActive" FROM hudi_t ORDER BY id'
    ).collect():
        columns = batch.to_pydict()
        for i in range(batch.num_rows):
            rows.append((columns["id"][i], columns["name"][i], columns["isActive"][i]))

    assert rows == [
        (1, "Alice", False),
        (2, "Bob", False),
        (3, "Carol", True),
        (4, "Diana", True),
    ]


def test_datafusion_ffi_pushes_the_filter_into_the_provider(v6_table):
    ctx = datafusion.SessionContext()
    ctx.register_table("hudi_t", HudiDataFusionDataSource(v6_table))

    batch = ctx.sql("SELECT count(*) AS n FROM hudi_t WHERE id % 2 = 0").collect()[0]
    assert batch.to_pydict()["n"] == [2]


def test_datafusion_ffi_strings_are_utf8_unless_view_types_are_requested(v6_table):
    pa = pytest.importorskip("pyarrow")

    def name_type(options=None):
        ctx = datafusion.SessionContext()
        ctx.register_table("hudi_t", HudiDataFusionDataSource(v6_table, options))
        return ctx.sql("SELECT name FROM hudi_t").collect()[0].schema.field("name").type

    assert name_type() == pa.string()
    view_types = [("datafusion.execution.parquet.schema_force_view_types", "true")]
    assert name_type(view_types) == pa.string_view()


def test_datafusion_ffi_plan_goes_through_the_ffi_boundary(v6_table):
    ctx = datafusion.SessionContext()
    ctx.register_table("hudi_t", HudiDataFusionDataSource(v6_table))

    plans = []
    for batch in ctx.sql("EXPLAIN SELECT id FROM hudi_t").collect():
        columns = batch.to_pydict()
        for i in range(batch.num_rows):
            if columns["plan_type"][i] == "physical_plan":
                plans.append(columns["plan"][i])

    assert any("FFI_ExecutionPlan" in plan for plan in plans), plans


def test_datafusion_ffi_reads_a_lance_table():
    # Lance's I/O scheduler spawns onto the current tokio runtime. The provider's
    # stream is polled from datafusion-python's runtime, which the binding's copy
    # of tokio cannot see, so without a handle on the FFI provider this read
    # aborted the interpreter. A local Parquet table never asks for a runtime,
    # which is why the tests above did not catch it.
    lance_table = get_test_table_path("v9_lance_nonpartitioned", "cow")
    expected = sorted(
        (row["id"], row["name"])
        for batch in HudiTable(lance_table).read()
        for row in batch.to_pylist()
    )
    assert expected, "fixture should hold rows"

    ctx = datafusion.SessionContext()
    ctx.register_table("lance_t", HudiDataFusionDataSource(lance_table))
    got = sorted(
        (row["id"], row["name"])
        for batch in ctx.sql("SELECT id, name FROM lance_t").collect()
        for row in batch.to_pylist()
    )
    assert got == expected


@pytest.mark.parametrize(
    "select",
    [
        "SELECT id, n FROM src",
        # The consumer round-robins the union's output under the sink.
        "SELECT id, n FROM src WHERE n < 20 UNION ALL SELECT id, n FROM src WHERE n >= 20",
    ],
)
def test_datafusion_ffi_insert_writes_every_source_partition(tmp_path, select):
    # The consumer sees the insert plan as a foreign plan, which does not ask
    # for its input to be merged, so the sink gets several partitions.
    pa = pytest.importorskip("pyarrow")
    schema = pa.schema([("id", pa.string()), ("n", pa.int64())])

    def rows(lo, hi):
        ids = [f"k{i:02}" for i in range(lo, hi)]
        return pa.record_batch([ids, list(range(lo, hi))], schema=schema)

    base_uri = str(tmp_path / "t")
    HudiTable.create(base_uri, record_key="id").append(
        pa.Table.from_batches([rows(0, 1)])
    )
    ctx = datafusion.SessionContext(
        datafusion.SessionConfig().with_target_partitions(4)
    )
    ctx.register_table("hudi_t", HudiDataFusionDataSource(base_uri))
    ctx.register_record_batches("src", [[rows(lo, lo + 10)] for lo in (10, 20, 30, 40)])

    inserted = ctx.sql(f"INSERT INTO hudi_t (id, n) {select}").collect()

    assert inserted[0].to_pydict()["count"] == [40]
    ids = sorted(
        row["id"] for batch in HudiTable(base_uri).read() for row in batch.to_pylist()
    )
    assert ids == [f"k{i:02}" for i in [0, *range(10, 50)]]


def test_datafusion_ffi_reports_scan_statistics():
    # The optimizer picks join sides and broadcasts from the row count.
    table = get_test_table_path("v9_txns_simple_meta", "cow")
    rows = sum(batch.num_rows for batch in HudiTable(table).read())
    config = datafusion.SessionConfig().set(
        "datafusion.explain.show_statistics", "true"
    )
    ctx = datafusion.SessionContext(config)
    ctx.register_table("t", HudiDataFusionDataSource(table))

    plan = ctx.sql("EXPLAIN SELECT txn_id FROM t").to_pydict()["plan"][-1]

    assert "DataSourceExec" in plan
    assert f"Rows=Inexact({rows})" in plan


@pytest.fixture
def s3_options(tmp_path, monkeypatch):
    """Options to read the directories under `tmp_path` as S3 buckets.

    The server is its own process: creating a data source holds the GIL.
    """
    for name in list(os.environ):
        if name.upper().startswith("AWS_") or name.upper().endswith("_PROXY"):
            monkeypatch.delenv(name)
    script = Path(__file__).parent / "s3_server.py"
    command = [sys.executable, str(script), str(tmp_path)]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as server:
        port = server.stdout.readline().strip()
        assert port, "the S3 server should print its port"
        yield [
            ("aws_endpoint", f"http://127.0.0.1:{port}"),
            ("aws_allow_http", "true"),
            ("aws_region", "us-east-1"),
            ("aws_access_key_id", "test"),
            ("aws_secret_access_key", "test"),
        ]
        server.terminate()


@pytest.mark.parametrize(
    ("table", "table_type"),
    [("v9_txns_simple_nometa", "cow"), ("v9_txns_simple_meta", "mor_avro")],
)
def test_datafusion_ffi_reads_from_an_object_store(
    tmp_path, s3_options, table, table_type
):
    # Planning finds the files, by listing or from the metadata table, and an object
    # store client needs a tokio runtime for that. A local table never asks for one.
    local = get_test_table_path(table, table_type)
    shutil.copytree(local, tmp_path / "bucket" / "t")
    expected = sorted(
        row["txn_id"] for batch in HudiTable(local).read() for row in batch.to_pylist()
    )
    assert expected, "fixture should hold rows"

    ctx = datafusion.SessionContext()
    ctx.register_table("t", HudiDataFusionDataSource("s3://bucket/t", s3_options))

    batches = ctx.sql("SELECT txn_id FROM t").collect()
    assert sorted(i for b in batches for i in b.to_pydict()["txn_id"]) == expected
