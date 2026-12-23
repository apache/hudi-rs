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

"""Which table versions the bindings read, and how a caller asks before opening."""

import os
import shutil

import pytest

from hudi import (
    READABLE_TABLE_VERSIONS,
    HudiCoreError,
    HudiTable,
    HudiTableNotFoundError,
    is_table_version_readable,
    read_table_version,
)
from hudi._internal import get_test_table_path

# (fixture, format, version, table type, latest slices carry log files)
CASES = [
    ("v6_nonpartitioned", "cow", 6, "COPY_ON_WRITE", False),
    ("v6_nonpartitioned", "mor_parquet", 6, "MERGE_ON_READ", True),
    ("v8_nonpartitioned", "cow", 8, "COPY_ON_WRITE", False),
    ("v8_txns_simple_meta", "cow", 8, "COPY_ON_WRITE", False),
    ("v8_trips_8i3u1d", "mor_avro", 8, "MERGE_ON_READ", True),
    ("v9_txns_simple_meta", "cow", 9, "COPY_ON_WRITE", False),
    ("v9_timebasedkeygen_nonhivestyle", "mor_avro", 9, "MERGE_ON_READ", True),
]


def test_readable_table_versions():
    assert READABLE_TABLE_VERSIONS == (6, 8, 9)
    for version in (6, 8, 9):
        assert is_table_version_readable(version)
    for version in (0, 5, 7, 10):
        assert not is_table_version_readable(version)


@pytest.mark.parametrize("name,fmt,version,table_type,has_logs", CASES)
def test_reads_each_supported_version(name, fmt, version, table_type, has_logs):
    path = get_test_table_path(name, fmt)
    assert read_table_version(path) == version

    table = HudiTable(path)
    options = table.hudi_options()
    assert options["hoodie.table.version"] == str(version)
    assert options["hoodie.timeline.layout.version"] == ("2" if version >= 8 else "1")
    assert table.table_type == table_type

    timeline = table.get_timeline()
    if table.is_mor:
        instants = timeline.get_completed_deltacommits()
    else:
        instants = timeline.get_completed_commits()
    assert instants

    slices = table.get_file_slices()
    assert slices
    assert any(s.has_log_files() for s in slices) == has_logs


def test_unsupported_version_is_read_but_not_opened(tmp_path):
    source = get_test_table_path("v9_txns_simple_meta", "cow")
    path = tmp_path / "v10"
    shutil.copytree(source, path)
    props = path / ".hoodie" / "hoodie.properties"
    text = props.read_text()
    assert "hoodie.table.version=9" in text
    props.write_text(text.replace("hoodie.table.version=9", "hoodie.table.version=10"))

    version = read_table_version(str(path))
    assert version == 10
    assert not is_table_version_readable(version)
    with pytest.raises(HudiCoreError, match="Found: 10"):
        HudiTable(str(path))


def test_read_table_version_without_table_raises_table_not_found(tmp_path):
    with pytest.raises(HudiTableNotFoundError, match="no Hudi table"):
        read_table_version(str(tmp_path))


def test_read_table_version_of_relative_path(monkeypatch):
    path = get_test_table_path("v9_txns_simple_meta", "cow")
    parent, name = os.path.split(path)
    monkeypatch.chdir(parent)
    assert read_table_version(name) == 9


def test_read_table_version_of_metadata_table():
    path = get_test_table_path("v9_txns_simple_meta", "cow")
    assert read_table_version(os.path.join(path, ".hoodie", "metadata")) == 9
