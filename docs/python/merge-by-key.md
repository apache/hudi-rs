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

# Merge by key: upsert

`upsert` is the merge operation: input rows whose record key is already in the table replace
the stored rows, and the rest are inserted. It looks keys up in the record index (or scans the
table's keys when the index is off), so it does not create duplicate keys.

This relies on the record index having every key. Spark can store a row in a log file of a
merge-on-read table without adding its key to the index
([apache/hudi#21448](https://github.com/apache/hudi/issues/21448)), and `upsert` then adds a second
row for the key. It does not look for such rows, because each upsert with a new key would then
read the whole table. To replace such a row, delete the key first: a delete by key does look for
it. The delete is a commit of its own, and the new row is then stored whatever its ordering value.

```python
import tempfile

import pyarrow as pa
from hudi import HudiTable

def show(table):
    rows = pa.Table.from_batches(table.read())
    rows = rows.select([c for c in rows.column_names if not c.startswith("_hoodie_")])
    print(rows.sort_by("uuid").to_pylist())

base = tempfile.mkdtemp()
table = HudiTable.create(f"{base}/trips", record_key="uuid", ordering_fields="ts")
table.append(pa.table({"uuid": ["a", "b"], "ts": [1, 1], "fare": [10.0, 20.0], "tip": [1.0, 2.0]}))

result = table.upsert(pa.table({"uuid": ["b", "c"], "ts": [2, 2], "fare": [25.0, 30.0], "tip": [2.5, 3.0]}))
print(result.num_updates, result.num_inserts)
show(table)
```

```text
1 1
[{'uuid': 'a', 'ts': 1, 'fare': 10.0, 'tip': 1.0}, {'uuid': 'b', 'ts': 2, 'fare': 25.0, 'tip': 2.5}, {'uuid': 'c', 'ts': 2, 'fare': 30.0, 'tip': 3.0}]
```

The input must have the table's full schema (see [Write](write.md#append)). On a copy-on-write
table an upsert rewrites each Parquet file that holds a matched key; on a merge-on-read table
it appends the changes to log files.

If an upsert changes a row's partition field, the row moves: it is deleted from its old
partition and inserted into the new one.

## Keep the latest version

With `ordering_fields`, the row with the highest ordering value wins, whether the competing
rows arrive in one batch or in different commits. An input row with a lower value than the
stored row is dropped. The input is deduplicated by key first, so `num_updates` counts the
distinct input keys that matched a stored key, including ones that lost to the stored row.

```python
result = table.upsert(pa.table({
    "uuid": ["a", "a", "b"],
    "ts": [5, 4, 1],             # "a" twice in one batch; "b" older than the stored ts=2
    "fare": [15.0, 14.0, 0.0],
    "tip": [1.5, 1.4, 0.0],
}))
print(result.num_updates, result.num_inserts)
show(table)
```

```text
2 0
[{'uuid': 'a', 'ts': 5, 'fare': 15.0, 'tip': 1.5}, {'uuid': 'b', 'ts': 2, 'fare': 25.0, 'tip': 2.5}, {'uuid': 'c', 'ts': 2, 'fare': 30.0, 'tip': 3.0}]
```

Without `ordering_fields`, the latest write wins, and within one batch the last row for a key
wins.

```python
latest = HudiTable.create(f"{base}/latest", record_key="uuid")
latest.append(pa.table({"uuid": ["a"], "ts": [5]}))
latest.upsert(pa.table({"uuid": ["a", "a"], "ts": [3, 1]}))
show(latest)
```

```text
[{'uuid': 'a', 'ts': 1}]
```

## Update only some columns

`update_columns` makes matched rows take only the named columns from the input and keep their
other stored values. Unmatched input rows are inserted whole. It works on copy-on-write tables;
a merge-on-read table refuses it with `partial updates are not yet supported for
MERGE_ON_READ tables`.

```python
result = table.upsert(
    pa.table({"uuid": ["c", "d"], "ts": [9, 9], "fare": [33.0, 40.0], "tip": [None, 4.0]}),
    update_columns=["fare"],
)
print(result.num_updates, result.num_inserts)
show(table)
```

```text
1 1
[{'uuid': 'a', 'ts': 5, 'fare': 15.0, 'tip': 1.5}, {'uuid': 'b', 'ts': 2, 'fare': 25.0, 'tip': 2.5}, {'uuid': 'c', 'ts': 2, 'fare': 33.0, 'tip': 3.0}, {'uuid': 'd', 'ts': 9, 'fare': 40.0, 'tip': 4.0}]
```

The input still carries every column of the table: an input of just the key and the updated
columns is not yet accepted.

## Delete rows in the same upsert

A table whose schema has a boolean `_hoodie_is_deleted` column treats an input row with
`_hoodie_is_deleted=True` as a delete of its key, with these limits:

- The column must be part of the table schema from the first write; an upsert that adds it is
  refused as a schema change.
- A delete marker with a lower ordering value than the stored row is dropped, like any other
  older row.
- The result counts a deleted row in `num_updates`.

```python
events = HudiTable.create(f"{base}/events", record_key="uuid", ordering_fields="ts")
events.append(pa.table({"uuid": ["a", "b"], "ts": [1, 1], "_hoodie_is_deleted": [False, False]}))

result = events.upsert(pa.table({"uuid": ["a", "c"], "ts": [2, 2], "_hoodie_is_deleted": [True, False]}))
print(result.num_deletes, result.num_updates, result.num_inserts)
show(events)
```

```text
1 1 1
[{'uuid': 'b', 'ts': 1}, {'uuid': 'c', 'ts': 2}]
```

To delete without a marker column, use [`delete_records`, `delete_keys` or `delete`](update-and-delete.md).
