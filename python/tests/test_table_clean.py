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

"""Planning and running a clean through the Python binding."""

from pathlib import Path
from zipfile import ZipFile

import pytest

from hudi import (
    HudiCleanPlan,
    HudiCleanResult,
    HudiCoreError,
    HudiTableBuilder,
    HudiUnsupportedError,
)

FIXTURES = Path(__file__).resolve().parents[2] / "crates/core/tests/data/clean_plan"


@pytest.fixture
def v9_cow_table(tmp_path):
    """A copy-on-write table Java wrote, with a completed clean, a replaced
    partition and a deleted partition (see the fixture directory's README)."""
    with ZipFile(FIXTURES / "v9_cow.zip") as archive:
        archive.extractall(tmp_path)
    return tmp_path / "table"


def _build(table_dir, **options):
    builder = HudiTableBuilder.from_base_uri(str(table_dir))
    for key, value in options.items():
        builder = builder.with_hudi_option(key, value)
    return builder.build()


def test_plan_clean_keep_latest_commits(v9_cow_table):
    table = _build(v9_cow_table, **{"hoodie.clean.commits.retained": "2"})
    plan = table.plan_clean()
    assert isinstance(plan, HudiCleanPlan)
    assert plan.policy == "KEEP_LATEST_COMMITS"
    assert plan.earliest_instant_to_retain == "20261224103431698"
    assert plan.last_completed_commit_timestamp == "20261224103432078"
    assert plan.partitions_to_delete == ["c"]

    base = table.base_url.rstrip("/")
    names = {}
    for partition, paths in plan.files_to_delete.items():
        assert paths == sorted(paths)
        for path in paths:
            assert path.startswith(f"{base}/{partition}/"), path
        names[partition] = [path.rsplit("/", 1)[1] for path in paths]
    assert names == {
        "a": [
            "493cbf1d-e9f8-42ee-85b7-bd164e689ba4-0_0-31-39_20261223223427871.parquet",
            "493cbf1d-e9f8-42ee-85b7-bd164e689ba4-0_0-49-65_20261223223428978.parquet",
            "493cbf1d-e9f8-42ee-85b7-bd164e689ba4-0_0-72-103_20261223223429729.parquet",
            "493cbf1d-e9f8-42ee-85b7-bd164e689ba4-0_0-90-129_20261223223430197.parquet",
            "f3722347-0c42-499a-b5a6-870fe404dbfd-0_0-13-13_20261223223427516.parquet",
        ],
        "b": [
            "1709d82b-0df2-4f75-b5a0-a3e2e32b97b9-0_1-31-40_20261223223427871.parquet",
            "1709d82b-0df2-4f75-b5a0-a3e2e32b97b9-0_1-49-66_20261223223428978.parquet",
            "1709d82b-0df2-4f75-b5a0-a3e2e32b97b9-0_1-72-104_20261223223429729.parquet",
            "1709d82b-0df2-4f75-b5a0-a3e2e32b97b9-0_1-90-130_20261223223430197.parquet",
            "1709d82b-0df2-4f75-b5a0-a3e2e32b97b9-0_2-108-157_20261224103430625.parquet",
            "9c933ddb-f66f-456b-83ba-098abc3b6e50-0_1-13-14_20261223223427516.parquet",
        ],
        "c": [
            "0a376b44-a79b-4ce0-a0f9-9ae89f680dfe-0_2-6-7_20261223223425557.parquet",
        ],
    }
    assert "num_files_to_delete=12" in repr(plan)


def test_plan_clean_keep_latest_file_versions_has_no_earliest_instant(v9_cow_table):
    table = _build(
        v9_cow_table,
        **{
            "hoodie.clean.policy": "KEEP_LATEST_FILE_VERSIONS",
            "hoodie.clean.fileversions.retained": "1",
        },
    )
    plan = table.plan_clean()
    assert plan is not None
    assert plan.policy == "KEEP_LATEST_FILE_VERSIONS"
    assert plan.earliest_instant_to_retain is None
    assert plan.last_completed_commit_timestamp == "20261224103432078"
    assert plan.files_to_delete


def test_plan_clean_retaining_every_commit_returns_none(v9_cow_table):
    table = _build(v9_cow_table, **{"hoodie.clean.commits.retained": "100"})
    assert table.plan_clean() is None


@pytest.mark.parametrize(
    "key, value, error",
    [
        ("hoodie.clean.policy", "KEEP_SOME", HudiCoreError),
        ("hoodie.clean.partition.filter.regex", "a.*", HudiUnsupportedError),
    ],
)
def test_plan_clean_rejects_clean_options(v9_cow_table, key, value, error):
    table = _build(v9_cow_table, **{key: value})
    with pytest.raises(HudiCoreError) as raised:
        table.plan_clean()
    assert type(raised.value) is error


def test_schedule_then_run_clean_deletes_the_planned_files(v9_cow_table):
    retained = {"hoodie.clean.commits.retained": "2"}
    table = _build(v9_cow_table, **retained)
    plan = table.plan_clean()
    instant = table.schedule_clean()
    assert instant is not None
    timeline = v9_cow_table / ".hoodie" / "timeline"
    assert (timeline / f"{instant}.clean.requested").exists()
    assert not (timeline / f"{instant}.clean.inflight").exists()

    result = _build(v9_cow_table, **retained).run_clean(instant)
    assert isinstance(result, HudiCleanResult)
    assert result.requested_time == instant
    assert result.completion_time is not None
    assert result.num_files_deleted == 12
    assert result.num_partitions_deleted == 1
    assert result.earliest_commit_to_retain == plan.earliest_instant_to_retain
    assert not (v9_cow_table / "c").exists()
    for partition, paths in plan.files_to_delete.items():
        for path in paths:
            assert not (v9_cow_table / partition / path.rsplit("/", 1)[1]).exists()
    assert "num_files_deleted=12" in repr(result)
    with pytest.raises(HudiCoreError, match=instant):
        table.run_clean(instant)


def test_clean_with_nothing_due_completes_none(v9_cow_table):
    table = _build(v9_cow_table, **{"hoodie.clean.commits.retained": "2"})
    assert table.clean().requested_time is not None
    again = _build(v9_cow_table, **{"hoodie.clean.commits.retained": "2"})
    result = again.clean()
    assert result.requested_time is None and result.num_files_deleted == 0
    assert again.schedule_clean() is None
