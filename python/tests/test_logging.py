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

"""Rust log messages forwarded to Python's ``logging``."""

import logging
import shutil
import subprocess
import sys
import textwrap
import threading
import time

import pyarrow as pa
import pytest

from hudi import HudiDataFusionDataSource, HudiReadOptions, HudiTable


@pytest.fixture
def base_uri(tmp_path) -> str:
    """A table whose metadata table is gone, so every read warns and lists storage."""
    path = tmp_path / "t"
    table = HudiTable.create(str(path), record_key="id", table_type="mor")
    table.upsert(pa.table({"id": ["a", "b"], "n": [1, 1]}))
    table.upsert(pa.table({"id": ["b"], "n": [2]}))
    shutil.rmtree(path / ".hoodie" / "metadata")
    return str(path)


def test_core_warning_reaches_python_logging(base_uri, caplog):
    assert HudiTable(base_uri).to_pyarrow_table().num_rows == 2

    [record] = [r for r in caplog.records if r.name == "hudi_core.table"]
    assert record.levelno == logging.WARNING
    assert "falling back to storage listing" in record.getMessage()


def test_core_warning_is_turned_off_by_logger_name(base_uri, caplog):
    table = HudiTable(base_uri)
    table.to_pyarrow_table()
    assert "falling back to storage listing" in caplog.text

    # Raised after the module's first message, on the parent of the logger it used.
    caplog.clear()
    caplog.set_level(logging.ERROR, logger="hudi_core")
    table.to_pyarrow_table()
    assert caplog.records == []


@pytest.mark.parametrize(
    "call",
    [
        "table.to_pyarrow_table()",
        "list(table.read_stream())",
        # Pulls the exported Arrow stream while holding the GIL.
        "HudiTable.create(copy_uri, record_key='id').append(table.read_stream())",
    ],
)
def test_call_that_logs_from_a_worker_thread_finishes(base_uri, tmp_path, call):
    script = textwrap.dedent(
        f"""
        import logging.handlers
        import threading
        from hudi import HudiTable

        base_uri, copy_uri = {base_uri!r}, {str(tmp_path / "copy")!r}
        logs = logging.handlers.BufferingHandler(100_000)
        logging.getLogger().addHandler(logs)
        logging.getLogger().setLevel(logging.DEBUG)
        table = HudiTable(base_uri)
        logs.flush()
        {call}
        print(any(log.thread != threading.get_ident() for log in logs.buffer))
        """
    )
    run = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=60
    )
    assert run.returncode == 0, run.stderr[-2000:]
    assert run.stdout.strip() == "True"


def test_datafusion_source_opens_with_the_gil_released(tmp_path):
    HudiTable.create(str(tmp_path / "t"), record_key="id")
    turns, opened = 0, threading.Event()

    def take_turns():
        nonlocal turns
        while not opened.is_set():
            turns += 1
            time.sleep(0)

    thread = threading.Thread(target=take_turns)
    interval = sys.getswitchinterval()
    sys.setswitchinterval(60)  # no turn unless the call gives up the GIL
    try:
        thread.start()
        before = turns
        HudiDataFusionDataSource(str(tmp_path / "t"))
        after = turns
    finally:
        opened.set()
        sys.setswitchinterval(interval)
        thread.join()
    assert after > before


def test_stream_pulled_without_the_gil_does_not_wait_for_it(tmp_path):
    table = HudiTable.create(str(tmp_path / "t"), record_key="id")
    table.append(pa.table({"id": [str(i) for i in range(1000)]}))
    stream = table.read_stream(HudiReadOptions().with_batch_size(10))
    reader = pa.RecordBatchReader.from_stream(stream)
    pulled = threading.Event()

    def keep_the_gil():
        while not pulled.is_set():
            pass

    thread = threading.Thread(target=keep_the_gil)
    interval = sys.getswitchinterval()
    try:
        thread.start()
        sys.setswitchinterval(0.1)
        start = time.monotonic()
        batches = reader.read_all().column("id").num_chunks  # releases the GIL
        elapsed = time.monotonic() - start
    finally:
        pulled.set()
        sys.setswitchinterval(interval)
        thread.join()
    assert batches == 100
    assert elapsed < 5  # taking the GIL for each batch waits 0.1 s or more each time


def test_exit_waits_for_a_message_a_background_compaction_is_logging(tmp_path):
    script = textwrap.dedent(
        f"""
        import logging
        import threading
        import time
        import pyarrow as pa
        from hudi import HudiTable

        writes_done, in_message = threading.Event(), threading.Event()

        def pause_one_message(record):
            if writes_done.is_set() and not in_message.is_set():
                in_message.set()
                time.sleep(0.5)
                print("logged", flush=True)
            return True

        logging.basicConfig(level=logging.DEBUG)
        logging.getLogger().handlers[0].addFilter(pause_one_message)
        table = HudiTable.create(
            {str(tmp_path / "t")!r},
            record_key="id",
            partition_by="p",
            table_type="mor",
            hudi_options={{
                "hoodie.datasource.compaction.async.enable": "true",
                "hoodie.compact.inline.max.delta.commits": "2",
            }},
        )
        ids = [str(i) for i in range(20)]
        table.upsert(pa.table({{"id": ids, "p": ids, "n": [1] * 20}}))
        table.upsert(pa.table({{"id": ids, "p": ids, "n": [2] * 20}}))
        writes_done.set()
        assert in_message.wait(30), "the compaction logged nothing after the last write"
        """
    )
    run = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=60
    )
    assert run.returncode == 0, run.stderr[-2000:]
    assert run.stdout.strip() == "logged"
