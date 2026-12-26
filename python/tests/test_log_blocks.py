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
"""Log block listing tests using v8_trips_8i3u1d (MOR, partitioned by city).

SQL: 8 inserts, 3 updates (A, J, G fare=0), 2 deletes (F, J).
"""

from pathlib import Path

import pytest

from hudi import HudiFileGroupReader, HudiStorageError, HudiTable


def test_read_log_blocks_describes_a_data_block(v8_trips_table):
    paths = [
        path
        for file_slice in HudiTable(v8_trips_table).get_file_slices()
        for path in file_slice.log_files_relative_paths()
    ]
    assert len(paths) == 1

    blocks = HudiFileGroupReader(v8_trips_table).read_log_blocks(paths[0])

    assert len(blocks) == 1
    block = blocks[0]
    assert block.block_type == "AVRO_DATA_BLOCK"
    assert block.instant_time == "20251220210130911"
    assert block.target_instant_time is None
    assert block.record_count == 1
    assert block.offset == 0
    assert block.size == (Path(v8_trips_table) / paths[0]).stat().st_size
    assert block.header["INSTANT_TIME"] == block.instant_time
    assert '"rider"' in block.header["SCHEMA"]
    assert block.footer == {}


def test_read_log_blocks_reports_a_corrupt_block(v8_trips_table, tmp_path):
    hoodie_dir = tmp_path / ".hoodie"
    hoodie_dir.mkdir()
    properties = (Path(v8_trips_table) / ".hoodie/hoodie.properties").read_bytes()
    (hoodie_dir / "hoodie.properties").write_bytes(properties)
    log_file = ".f1-0_20250101000000000.log.1_0-1-1"
    (tmp_path / log_file).write_bytes(b"#HUDI#" + b"\xff" * 8 + b"\x00" * 6)

    (block,) = HudiFileGroupReader(str(tmp_path)).read_log_blocks(log_file)

    assert block.block_type == "CORRUPT_BLOCK"
    assert block.instant_time is None
    assert block.record_count is None
    assert block.header == {}
    assert (block.offset, block.size) == (0, 20)


def test_read_log_blocks_raises_for_a_missing_file(v8_trips_table):
    with pytest.raises(HudiStorageError, match="missing.log"):
        HudiFileGroupReader(v8_trips_table).read_log_blocks("missing.log")
