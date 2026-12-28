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
"""Log record read tests using v8_trips_8i3u1d (MOR, partitioned by city).

SQL: 8 inserts, 3 updates (A, J, G fare=0), 2 deletes (F, J).
"""

import pyarrow as pa
import pytest

from hudi import HudiFileGroupReader, HudiStorageError, HudiTable


@pytest.fixture
def log_file(v8_trips_table):
    (path,) = [
        path
        for file_slice in HudiTable(v8_trips_table).get_file_slices()
        for path in file_slice.log_files_relative_paths()
    ]
    return path


def test_read_log_records_returns_the_stored_rows(v8_trips_table, log_file):
    (batch,) = HudiFileGroupReader(v8_trips_table).read_log_records([log_file])

    assert isinstance(batch, pa.RecordBatch)
    (row,) = batch.to_pylist()
    assert row["_hoodie_commit_time"] == "20251220210130911"
    assert row["rider"] == "rider-G"
    assert row["fare"] == 0.0


def test_read_log_records_does_not_merge_and_applies_the_limit(
    v8_trips_table, log_file
):
    reader = HudiFileGroupReader(v8_trips_table)

    assert len(reader.read_log_records([log_file, log_file])) == 2
    assert len(reader.read_log_records([log_file, log_file], limit=1)) == 1
    assert reader.read_log_records([log_file], limit=0) == []
    assert reader.read_log_records([]) == []


def test_read_log_records_raises_for_a_missing_file(v8_trips_table):
    with pytest.raises(HudiStorageError, match="missing.log"):
        HudiFileGroupReader(v8_trips_table).read_log_records(["missing.log"])
