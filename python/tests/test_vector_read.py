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

"""Vector columns reach PyArrow as fixed-size lists with their Hudi type."""

from pathlib import Path
from zipfile import ZipFile

import pyarrow as pa
import pytest

from hudi import HudiReadOptions, HudiTable


@pytest.mark.parametrize("name", ["vector_cow", "vector_mor"])
def test_vector_read_preserves_type_and_values(tmp_path, name):
    fixtures = Path(__file__).resolve().parents[2] / "crates/test/data/vector"
    with ZipFile(fixtures / f"{name}.zip") as archive:
        archive.extractall(tmp_path)
    table = HudiTable(str(tmp_path / name))
    batches = table.read(
        HudiReadOptions(projection=["id", "embedding1", "embedding2", "embedding3"])
    )
    result = pa.Table.from_batches(batches).sort_by("id")
    assert result.column("id").to_pylist() == [1, 2]
    for column, element, descriptor, value in [
        ("embedding1", pa.float32(), b"VECTOR(128)", pytest.approx(0.1)),
        ("embedding2", pa.float64(), b"VECTOR(128, DOUBLE)", 0.2),
        ("embedding3", pa.int8(), b"VECTOR(128, INT8)", 3),
    ]:
        field = result.schema.field(column)
        assert field.type == pa.list_(pa.field("element", element, nullable=False), 128)
        assert field.nullable
        assert field.metadata[b"hudi_type"] == descriptor
        for vector in result.column(column).to_pylist():
            assert vector == [value] * 128
