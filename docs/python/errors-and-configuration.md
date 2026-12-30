<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Errors and configuration

## Errors

Errors from the Hudi core library raise `hudi.HudiCoreError`, a subclass of `Exception`.
Many messages start with the kind of failure, such as `Write error:`, `Storage error:` or
`Data type error:`.

```python
import tempfile

import pyarrow as pa
from hudi import HudiCoreError, HudiTable

base = tempfile.mkdtemp()
table = HudiTable.create(f"{base}/trips", record_key="uuid")
try:
    HudiTable.create(f"{base}/trips", record_key="uuid")
except HudiCoreError as e:
    print(type(e).__name__, str(e).startswith("Write error: Cannot create table"))
```

```text
HudiCoreError True
```

The binding raises built-in exceptions for invalid Python arguments:

| Exception | Raised for |
|---|---|
| `ValueError` | an unknown `table_type`; an `update` dict whose key is not a column or whose value does not fit the column |
| `TypeError` | an argument of the wrong Python type, such as a number in an `IN` filter list |
| `RuntimeError` | a call on a `HudiTable` another thread is writing through (see [Concurrency](concurrency.md#threads)) |

Some kinds of failure raise a subclass of `HudiCoreError`, such as `HudiWriteConflictError` when
another write on the table is still running (see
[One writer per table](concurrency.md#one-writer-per-table)). The docstrings in
[`_internal.pyi`](../../python/hudi/_internal.pyi) describe each one.

A write that fails before its last step leaves no commit behind: readers keep seeing the table
as before, and a later write rolls back the partial files (see
[Maintenance](maintenance.md#failed-writes), which covers the version 6 exception). The last
step stores the completed instant, and storage can report that write as failed after keeping
it, so the commit may be visible after all. Retrying an `upsert`, an `update`, an overwrite or
a delete leaves the same rows, but retrying an `append` stores its rows twice. Before each append, note the table's newest data
write; after a failed one, retry only if a new handle shows no newer one. On a merge-on-read
table, data writes complete as delta commits and compactions as commits, so count only the
delta commits there:

```python
def newest_data_write(base_uri):
    handle = HudiTable(base_uri)  # a new handle lists every stored commit
    timeline = handle.get_timeline()
    if handle.table_type == "MERGE_ON_READ":
        writes = timeline.get_completed_deltacommits()
    else:
        writes = timeline.get_completed_commits()
    return max((instant.requested_time for instant in writes), default=None)  # None on a new table

rows = pa.table({"uuid": ["a"]})
before = newest_data_write(table.base_url)
try:
    table.append(rows)
except HudiCoreError:
    if newest_data_write(table.base_url) == before:
        table.append(rows)
print(before, newest_data_write(table.base_url) != before)
```

```text
None True
```

## Logs

Since 0.8.0, hudi-rs sends its log messages to Python's
[`logging`](https://docs.python.org/3/library/logging.html) module. A logger is named after the
Rust module that logs, such as `hudi_core.table.builder`, so a level can be set for one module or
for everything under `hudi_core`:

<!-- docs-test: script -->
```python
import logging
import sys
import tempfile

from hudi import HudiTable

logging.basicConfig(stream=sys.stdout, format="%(levelname)s %(name)s: %(message)s")

uri = f"{tempfile.mkdtemp()}/trips"
HudiTable.create(uri, record_key="uuid")
options = {"hoodie.read.as.of.timestamp": "20260101000000000"}  # belongs on HudiReadOptions
HudiTable(uri, options)

logging.getLogger("hudi_core").setLevel(logging.ERROR)  # hide warnings, keep errors
HudiTable(uri, options)
```

```text
WARNING hudi_core.table.builder: ignoring 'hoodie.read.as.of.timestamp' set at table level: ...
```

| Logger | Messages from |
|---|---|
| `hudi_core` | reading and writing tables |
| `hudi_datafusion` | `HudiDataFusionDataSource` |
| the name of another Rust crate, such as `datafusion` | the libraries hudi-rs uses |

No logger is named `hudi`, so a level set on `logging.getLogger("hudi")` changes nothing. In a
program that does not set up `logging`, Python prints warnings and errors to stderr.

Set levels before the first call into `hudi`. A level raised later still applies, but one lowered
later, for example to `DEBUG`, may not: each logger keeps skipping the levels that were off when
it was first used.

## Configuration

Hudi settings are `hoodie.*` string keys. hudi-rs uses the same keys as Hudi's Java writers
and readers, which the [Hudi configuration reference](https://hudi.apache.org/docs/configurations)
describes; the tables below list the write configs hudi-rs reads, with its defaults.

They reach a table from these places:

- `.hoodie/hoodie.properties`, which `HudiTable.create` writes, including its `hudi_options`.
  These are the table's own settings: since 0.7.0, an option given when opening the table
  that conflicts with one of them raises `HudiCoreError` (`Conflicting user options with
  hoodie.properties`).
- The options given when opening the table: `HudiTable(uri, options)` or `HudiTableBuilder`.
- `hudi-defaults.conf` (see [Storage and credentials](storage-and-credentials.md#shared-hudi-configs)),
  for keys set in neither place above.
- For reads, the `hudi_options` of one `HudiReadOptions`, which override the table's read
  configs for that read.

### Typed config enums

`HudiTableConfig`, `HudiReadConfig` and `HudiPlanConfig` are string enums of the keys hudi-rs
defines, for use instead of raw strings:

```python
from hudi import HudiReadConfig, HudiReadOptions, HudiTableConfig, HudiTableBuilder

print(table.hudi_options()[HudiTableConfig.RECORD_KEY_FIELDS.value])

reopened = (
    HudiTableBuilder.from_base_uri(f"{base}/trips")
    .with_hudi_option(HudiReadConfig.FILE_SLICE_READ_CONCURRENCY, "2")
    .build()
)
print(reopened.hudi_options()[HudiReadConfig.FILE_SLICE_READ_CONCURRENCY.value])

options = HudiReadOptions().with_hudi_option(HudiReadConfig.USE_READ_OPTIMIZED_MODE.value, "true")
print(options.hudi_options)
```

```text
uuid
2
{'hoodie.read.use.read_optimized.mode': 'true'}
```

`HudiTableBuilder.with_hudi_option` and `with_option` take an enum member or a string;
`HudiReadOptions.with_hudi_option` and the dict arguments take strings, so pass `.value` there.

### Read configs

Listed by `list(HudiReadConfig)`; the [README](../../README.md#read-configs) gives each one's
default and scope. Those that pick which read to run (`hoodie.read.query.type` and the as-of,
start and end timestamps) belong on `HudiReadOptions` only, and are ignored with a warning (see
[Logs](#logs)) when given to the table. The rest can be set on the table and overridden per read.

### Write configs

Write configs have no enum yet; pass them as strings in `hudi_options` when creating the table,
or as options when opening it. The main ones hudi-rs reads:

| Key | Default | Effect |
|---|---|---|
| `hoodie.parquet.max.file.size` | 120 MB | largest Parquet file a write produces |
| `hoodie.parquet.small.file.limit` | 100 MB | upserts add new rows to files smaller than this first |
| `hoodie.parquet.compression.codec` | `zstd` | Parquet compression: `zstd`, `snappy`, `gzip`, `lz4`, `lz4_raw`, `brotli`, `uncompressed`, in any case. An unrecognized value logs a Rust warning and writes `zstd` without an error. Java readers need Parquet 1.13 or later to read `lz4_raw` files. |
| `hoodie.write.task.parallelism` | twice the CPU count | data files encoded and stored at once |
| `hoodie.compact.inline` | `false` | compact a merge-on-read table in the write call |
| `hoodie.datasource.compaction.async.enable` | `false` | compact a merge-on-read table on a background task |
| `hoodie.compact.inline.max.delta.commits` | `5` | delta commits that trigger either compaction |
| `hoodie.keep.max.commits` / `hoodie.keep.min.commits` | `30` / `20` | timeline archival bounds |

The full API reference, with every argument and return value, is in the docstrings of
[`python/hudi/_internal.pyi`](../../python/hudi/_internal.pyi).
