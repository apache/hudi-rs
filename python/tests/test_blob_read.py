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

"""BLOB columns read through the Python binding."""

from pathlib import Path
from zipfile import ZipFile

import pyarrow as pa
import pytest

from hudi import HudiCoreError, HudiReadOptions, HudiTable


def _container(offset: int, length: int) -> bytes:
    return bytes(i % 251 for i in range(offset, offset + length))


@pytest.fixture
def blob_mor_table(tmp_path) -> HudiTable:
    fixtures = Path(__file__).resolve().parents[2] / "crates/test/data/blob"
    with ZipFile(fixtures / "blob_mor_avro.zip") as archive:
        archive.extractall(tmp_path)
    return HudiTable(str(tmp_path / "blob_mor_avro"))


def test_blob_column_is_tagged_and_its_bytes_are_read(blob_mor_table):
    batches = blob_mor_table.read(HudiReadOptions(projection=["id", "payload"]))
    result = pa.Table.from_batches(batches).sort_by("id")
    assert result.schema.field("payload").metadata == {b"hudi_type": b"BLOB"}

    payload = result.column("payload")
    assert isinstance(payload, pa.ChunkedArray)
    blobs = blob_mor_table.read_blob(payload)
    assert blobs.type == pa.large_binary()
    assert blobs.to_pylist() == [
        _container(200, 7),
        b"",
        b"now inline",
        _container(10, 20),
        b"whole-file blob",
        _container(0, 10),
        _container(1000, 3000),
        b"new row",
    ]
    assert blob_mor_table.read_blob(payload.combine_chunks()) == blobs


def test_read_blob_of_inline_rows_shares_the_read_buffer(tmp_path):
    fixtures = Path(__file__).resolve().parents[2] / "crates/test/data/blob"
    with ZipFile(fixtures / "blob_cow.zip") as archive:
        archive.extractall(tmp_path)
    table = HudiTable(str(tmp_path / "blob_cow"))
    options = HudiReadOptions(
        filters=[("id", "IN", "k1,k2,k6")], projection=["id", "payload"]
    )
    result = pa.Table.from_batches(table.read(options)).sort_by("id")
    payload = result.column("payload")
    assert payload.num_chunks == 1
    blobs = table.read_blob(payload)
    assert blobs.to_pylist() == [b"hello", b"", None]
    data = payload.chunk(0).field("data")
    assert blobs.buffers()[2].address == data.buffers()[2].address

    # A sliced column reads its own rows, from a combined copy.
    assert table.read_blob(payload.slice(1)).to_pylist() == [b"", None]

    # Several chunks are combined into one column first.
    chunk = payload.chunk(0)
    chunked = pa.chunked_array([chunk.slice(0, 1), chunk.slice(1)])
    assert chunked.num_chunks == 2
    assert table.read_blob(chunked).to_pylist() == [b"hello", b"", None]


def test_read_blob_rejects_a_column_that_is_not_a_blob(blob_mor_table):
    with pytest.raises(HudiCoreError, match="read_blob expects a BLOB column"):
        blob_mor_table.read_blob(pa.array(["x"]))
