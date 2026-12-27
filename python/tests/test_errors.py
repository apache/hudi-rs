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

"""Each common failure raises its own HudiCoreError subclass."""

import shutil
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pyarrow as pa
import pytest

import hudi
from hudi import (
    HudiCoreError,
    HudiFileGroupReader,
    HudiInvalidConfigError,
    HudiReadOptions,
    HudiSchemaMismatchError,
    HudiStorageError,
    HudiTable,
    HudiTableNotFoundError,
    HudiUnsupportedError,
    HudiWriteConflictError,
)

SUBCLASSES = [
    HudiTableNotFoundError,
    HudiSchemaMismatchError,
    HudiUnsupportedError,
    HudiWriteConflictError,
    HudiInvalidConfigError,
    HudiStorageError,
]


def new_table(tmp_path, table_type="cow"):
    table = HudiTable.create(
        str(tmp_path / table_type),
        record_key="id",
        ordering_fields="ts",
        table_type=table_type,
    )
    table.append(pa.table({"id": ["a", "b"], "ts": [1, 1], "v": [1.0, 2.0]}))
    return table


def test_error_classes_share_the_base_and_are_exported():
    for cls in SUBCLASSES:
        assert issubclass(cls, HudiCoreError)
        assert getattr(hudi, cls.__name__) is cls
        assert cls.__name__ in hudi.__all__


def test_missing_table_raises_table_not_found(tmp_path):
    (tmp_path / "not_a_table").mkdir()
    for path in [tmp_path / "missing", tmp_path / "not_a_table"]:
        with pytest.raises(HudiTableNotFoundError, match="no Hudi table"):
            HudiTable(str(path))
    # Existing handlers of the base class keep working.
    with pytest.raises(HudiCoreError):
        HudiTable(str(tmp_path / "missing"))


def test_writes_with_other_columns_raise_schema_mismatch(tmp_path):
    table = new_table(tmp_path)
    with pytest.raises(HudiSchemaMismatchError, match="does not match"):
        table.upsert(pa.table({"id": ["a"], "ts": [2], "v": ["text"]}))
    missing_column = pa.table({"id": ["c"], "ts": [2]})
    extra_column = pa.table({"id": ["c"], "ts": [2], "v": [3.0], "w": [1]})
    for data in [missing_column, extra_column]:
        with pytest.raises(HudiSchemaMismatchError, match="append batch schema"):
            table.append(data)
    with pytest.raises(HudiSchemaMismatchError, match="'nope' not found"):
        table.read(HudiReadOptions(filters=[("nope", "=", "a")]))


def test_filter_value_of_another_type_is_not_a_storage_error(tmp_path):
    table = new_table(tmp_path)
    with pytest.raises(HudiCoreError, match="Unable to cast") as raised:
        table.read(HudiReadOptions(filters=[("v", "=", "abc")]))
    assert not isinstance(raised.value, HudiStorageError)


def test_damaged_or_missing_data_file_is_not_a_storage_error(tmp_path):
    fixture = (
        Path(__file__).resolve().parents[2] / "crates/test/data/hfile_base_file_table"
    )
    hfile_table = shutil.copytree(fixture, tmp_path / "hfile")
    base_file = next(hfile_table.glob("*.hfile"))
    with base_file.open("r+b") as f:
        f.write(b"\xff" * 8)  # the first data block's magic
    with pytest.raises(HudiCoreError, match="HFile data blocks") as damaged:
        HudiFileGroupReader(str(hfile_table)).read_file_slice_from_paths(
            base_file.name, []
        )
    new_table(tmp_path)
    next((tmp_path / "cow").glob("*.parquet")).unlink()
    with pytest.raises(HudiCoreError, match="NotFound") as missing:
        HudiTable(str(tmp_path / "cow")).read()
    assert type(damaged.value) is type(missing.value) is HudiCoreError


def test_partial_upsert_on_merge_on_read_raises_unsupported(tmp_path):
    table = new_table(tmp_path, "mor")
    with pytest.raises(HudiUnsupportedError, match="MERGE_ON_READ"):
        table.upsert(
            pa.table({"id": ["a"], "ts": [2], "v": [3.0]}), update_columns=["v"]
        )


def test_existing_instant_file_raises_write_conflict(tmp_path):
    # Creating a table commits its metadata table's first instant under a fixed
    # name, so a leftover file at that name is a write conflict.
    timeline = tmp_path / "t" / ".hoodie" / "metadata" / ".hoodie" / "timeline"
    timeline.mkdir(parents=True)
    (timeline / "00000000000000000.deltacommit.requested").touch()
    with pytest.raises(HudiWriteConflictError, match="already exists") as conflict:
        HudiTable.create(str(tmp_path / "t"), record_key="id", ordering_fields="ts")
    assert conflict.value.reason == "instant_lost"


class _ObjectCreatedByAnotherWriter(BaseHTTPRequestHandler):
    """An S3 endpoint where no object exists until a conditional PUT finds one."""

    def do_HEAD(self):
        self._reply(404)

    def do_GET(self):
        self._reply(404)

    def do_PUT(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self._reply(412)

    def _reply(self, status):
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


def test_create_that_loses_a_race_raises_what_an_existing_table_raises(tmp_path):
    server = ThreadingHTTPServer(("127.0.0.1", 0), _ObjectCreatedByAnotherWriter)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    options = {
        "aws_region": "us-east-1",
        "aws_access_key_id": "test",
        "aws_secret_access_key": "test",
        "aws_endpoint": f"http://127.0.0.1:{server.server_address[1]}",
        "aws_allow_http": "true",
    }
    try:
        with pytest.raises(HudiCoreError, match="already exists") as raced:
            HudiTable.create(
                "s3://example-bucket/t",
                record_key="id",
                ordering_fields="ts",
                storage_options=options,
            )
    finally:
        server.shutdown()
    new_table(tmp_path)
    with pytest.raises(HudiCoreError, match="already exists") as existing:
        HudiTable.create(str(tmp_path / "cow"), record_key="id", ordering_fields="ts")
    assert type(raced.value) is type(existing.value) is HudiCoreError


def test_bad_config_raises_invalid_config(tmp_path):
    empty_table = HudiTable.create(
        str(tmp_path / "empty"),
        record_key="id",
        ordering_fields="ts",
    )
    table = new_table(tmp_path)
    bad_batch_size = HudiReadOptions(
        hudi_options={"hoodie.read.stream.batch_size": "many"}
    )
    with pytest.raises(HudiInvalidConfigError, match="hoodie.read.stream.batch_size"):
        table.read(bad_batch_size)
    with pytest.raises(HudiInvalidConfigError, match="Conflicting user options"):
        HudiTable(str(tmp_path / "cow"), {"hoodie.table.name": "other"})
    for bad in ("abc", "0"):
        with pytest.raises(
            HudiInvalidConfigError, match="hoodie.memory.dfs.buffer.max.size"
        ) as raised:
            HudiTable(str(tmp_path / "cow"), {"hoodie.memory.dfs.buffer.max.size": bad})
        assert not isinstance(raised.value, HudiStorageError)
        for target in (table, empty_table):
            with pytest.raises(
                HudiInvalidConfigError, match="hoodie.memory.dfs.buffer.max.size"
            ) as raised:
                target.read(
                    HudiReadOptions(
                        hudi_options={"hoodie.memory.dfs.buffer.max.size": bad}
                    )
                )
            assert not isinstance(raised.value, HudiStorageError)


def test_unreachable_object_store_raises_storage_error():
    # Nothing listens on port 9 of localhost, so every request is refused.
    options = {
        "aws_region": "us-east-1",
        "aws_access_key_id": "test",
        "aws_secret_access_key": "test",
        "aws_endpoint": "http://127.0.0.1:9",
        "aws_allow_http": "true",
    }
    with pytest.raises(HudiStorageError, match="Error performing GET"):
        HudiTable("s3://example-bucket/table", options)
