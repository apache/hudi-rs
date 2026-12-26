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

# Time travel

`HudiReadOptions().with_as_of_timestamp(ts)` reads the table as it was at a point on its
timeline: the latest state of every row written by commits up to `ts`.

```python
import tempfile

import pyarrow as pa
from hudi import HudiReadOptions, HudiTable

def rows(batches):
    table = pa.Table.from_batches(batches).select(["id", "v"])
    return table.sort_by("id").to_pylist()

table = HudiTable.create(f"{tempfile.mkdtemp()}/t", record_key="id")
first = table.append(pa.table({"id": ["a", "b"], "v": [1, 1]}))
second = table.upsert(pa.table({"id": ["a", "c"], "v": [2, 2]}))
third = table.overwrite(pa.table({"id": ["z"], "v": [3]}))

print(rows(table.read(HudiReadOptions().with_as_of_timestamp(first.requested_time))))
print(rows(table.read(HudiReadOptions().with_as_of_timestamp(second.requested_time))))
print(rows(table.read()))
```

```text
[{'id': 'a', 'v': 1}, {'id': 'b', 'v': 1}]
[{'id': 'a', 'v': 2}, {'id': 'b', 'v': 1}, {'id': 'c', 'v': 2}]
[{'id': 'z', 'v': 3}]
```

Time travel also works with filters, projection and `read_stream`.

## Timestamp formats

- Hudi timeline format: `yyyyMMddHHmmssSSS` or `yyyyMMddHHmmss`, in the table's timeline time
  zone. A shorter value is the start of that second: `20261213095523` comes before a commit
  at `20261213095523707`.
- Epoch time in seconds, milliseconds, microseconds or nanoseconds, such as `"1797184524"`.
- RFC 3339 with a time zone offset, such as `2026-12-13T17:55:24Z` or
  `2026-12-13T09:55:24.350-08:00`.

Epoch and RFC 3339 values are converted to the table's timeline time zone
(`hoodie.table.timeline.timezone`). hudi-rs creates tables with `LOCAL`, the writing machine's
local time, like the Spark writer. A table that does not set the property, as on tables Spark
creates, is in local time too. `HudiTable.timezone` reports the time zone used, `utc` or `local`. A
date alone (`2026-12-13`) or a time without an offset (`2026-12-13T10:00:00`) is refused:

```python
from hudi import HudiCoreError

try:
    table.read(HudiReadOptions().with_as_of_timestamp("2026-12-13"))
except HudiCoreError as e:
    print(str(e)[:52])
```

```text
Unable to parse timestamp: 2026-12-13 due to errors:
```

A timestamp before the table's first commit reads an empty table.

The rows have the columns and types the table had then: a column dropped later is still
there, and one added later is not. The exception is a timestamp before the active
timeline: the commits of that time are archived, so its rows have the current columns and
types.

Filters use the same columns and types as the rows, so a filter on a column added later is
an error.

## What the timestamp is compared with

Each commit has a requested time (when it started, the `requested_time` of a write result or
of a timeline instant) and, on table version 8 and later, a completion time.
Time travel compares the as-of timestamp with **requested** times: a commit is included when
it was requested at or before the timestamp, even if it completed after it. This differs from
[incremental reads](incremental-reads.md), which bound completion times on these tables.

## Find the timestamps to travel to

Write results carry the times of the commits you made. For commits made elsewhere, the
timeline lists the completed commits with their requested times:

```python
timeline = table.get_timeline()
commits = timeline.get_completed_commits() + timeline.get_completed_replacecommits()
print([c.action for c in sorted(commits, key=lambda c: c.requested_time)])
print(timeline.get_latest_commit_time() == third.requested_time)
```

```text
['commit', 'commit', 'replacecommit']
True
```

On a merge-on-read table, writes are `deltacommit` instants (`get_completed_deltacommits()`),
and compactions complete as `commit` instants.

## Table history

`get_history()` lists the completed commits on the active timeline, newest first, one dict per
commit. Each has the version, requested time, completion time, action, operation type and
totals such as rows inserted, updated and deleted. `get_history(limit=n)` returns only the
newest `n`.

```python
for commit in table.get_history():
    print(commit["version"], commit["action"], commit["operation_type"])
```

```text
2 replacecommit INSERT_OVERWRITE_TABLE
1 commit UPSERT
0 commit INSERT
```

## Read by version

`HudiReadOptions().with_as_of_version(n)` reads the table as of version `n`; version 0 is the
first commit. From table version 8, commits are numbered in the order they completed.

```python
print(rows(table.read(HudiReadOptions().with_as_of_version(0))))
```

```text
[{'id': 'a', 'v': 1}, {'id': 'b', 'v': 1}]
```

Once the table has archived commits, versions can no longer be counted: `get_history()` gives
`None` as the version, and a read by version raises `HudiCoreError`. Setting both a version and
an as-of timestamp also raises. The docstring of `with_as_of_version` in
[`_internal.pyi`](../../python/hudi/_internal.pyi) lists the other cases that are refused.

Reading by a named tag or savepoint is not yet available in Python.

## Limits

- The timeline lists only active instants. Once the timeline grows past
  `hoodie.keep.max.commits` (30 by default), the oldest commits are archived and no longer
  appear in `get_timeline()`, although their timestamps still work for time travel as long as
  their files are on storage. See [timeline archival](maintenance.md#timeline-archival).
- hudi-rs does not clean old file versions, so on a table only hudi-rs writes, every past
  commit's files stay on storage. A table that Spark cleans loses the file versions the cleaner
  removed; since 0.7.0 a time-travel read to a timestamp older than the latest clean retains
  fails instead of returning a partial table. A cleaner that keeps a number of file versions
  (`KEEP_LATEST_FILE_VERSIONS`) records no such timestamp, so only a timestamp before the
  first active commit fails, and a read at a later one can return a partial table.
- A handle reads the timeline it loaded when it was opened, plus its own writes. Open a new
  handle to see commits made elsewhere.
