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
"""Brute-force vector search over a table written from PyArrow."""

import math

import pyarrow as pa
import pytest

from hudi import HudiCoreError, HudiReadOptions, HudiTable

DOCS = [
    ("doc_1", [1.0, 0.0, 0.0], "x-axis"),
    ("doc_2", [0.0, 1.0, 0.0], "y-axis"),
    ("doc_3", [0.0, 0.0, 1.0], "z-axis"),
    ("doc_4", [0.5, 0.5, 0.0], "xy-diagonal"),
]


@pytest.fixture
def table(tmp_path):
    vector = pa.field(
        "embedding",
        pa.list_(pa.float32(), 3),
        metadata={"hudi_type": "VECTOR(3)"},
    )
    schema = pa.schema([("id", pa.string()), vector, ("label", pa.string())])
    data = pa.table(
        [[d[0] for d in DOCS], [d[1] for d in DOCS], [d[2] for d in DOCS]],
        schema=schema,
    )
    table = HudiTable.create(str(tmp_path / "docs"), record_key="id")
    table.append(data)
    return HudiTable(str(tmp_path / "docs"))


def test_vector_search_returns_nearest_rows(table):
    result = table.vector_search("embedding", [1.0, 0.0, 0.0], 2, metric="l2")
    assert result.column("id").to_pylist() == ["doc_1", "doc_4"]
    assert result.column("_hudi_distance").to_pylist() == pytest.approx(
        [0.0, math.sqrt(0.5)]
    )
    assert "embedding" not in result.schema.names

    filtered = table.vector_search(
        "embedding",
        [1.0, 0.0, 0.0],
        10,
        max_distance=0.9,
        options=HudiReadOptions(filters=[("label", "!=", "x-axis")]),
    )
    assert filtered.column("id").to_pylist() == ["doc_4"]

    with pytest.raises(HudiCoreError, match="Unsupported distance metric: 'manhattan'"):
        table.vector_search("embedding", [1.0, 0.0, 0.0], 1, metric="manhattan")
    with pytest.raises(HudiCoreError, match="k must be a positive integer, got -1"):
        table.vector_search("embedding", [1.0, 0.0, 0.0], -1)


def test_vector_search_batch_runs_each_query(table):
    queries = pa.table(
        {
            "id": ["q_x", "q_z"],
            "q": pa.array([[1.0, 0.0, 0.0], [0.0, 0.0, 1.0]], pa.list_(pa.float32())),
        }
    )
    result = table.vector_search_batch("embedding", queries, "q", 1)
    assert result.column("id").to_pylist() == ["doc_1", "doc_3"]
    assert result.column("_hudi_query_id").to_pylist() == ["q_x", "q_z"]
    assert result.column("_hudi_query_index").to_pylist() == [0, 1]


def test_vector_search_batch_without_rows(table):
    queries = pa.table(
        {"q": pa.array([], pa.list_(pa.float32()))},
    )
    result = table.vector_search_batch("embedding", queries, "q", 3)
    assert result.num_rows == 0
    assert result.schema.names[-2:] == ["_hudi_query_index", "_hudi_distance"]
