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

# Write: append, overwrite, overwrite partitions

Every write is one commit on the table's timeline and returns a `HudiWriteResult` with the
commit's `requested_time` and `completion_time` and its row counts. The write methods take a
pyarrow `Table`, `RecordBatch`, `RecordBatchReader` or list of `RecordBatch`, or any object
with `__arrow_c_stream__`, such as a pandas (2.2 or later) or Polars DataFrame.

```python
import tempfile

import pyarrow as pa
from hudi import HudiTable

def trips(uuids, cities, fares):
    return pa.table({
        "uuid": uuids,
        "city": cities,
        "fare": pa.array(fares, pa.float64()),
    })

def show(table):
    rows = pa.Table.from_batches(table.read()).select(["uuid", "city", "fare"])
    print(rows.sort_by("uuid").to_pylist())

table = HudiTable.create(f"{tempfile.mkdtemp()}/trips", record_key="uuid", partition_by="city")
```

## Append

`append` adds rows without looking up their keys. It does not check for keys already in the
table: appending a key twice stores two rows with that key.
Use [`upsert`](merge-by-key.md) when the input may hold keys the table already has.

```python
result = table.append(trips(["a", "b", "c"], ["sf", "sf", "nyc"], [10.0, 20.0, 30.0]))
print(result)
```

```text
HudiWriteResult(requested_time='...', completion_time='...', num_writes=3, num_updates=0, num_inserts=3, num_deletes=0)
```

pandas and Polars DataFrames are accepted as they are:

```python
import pandas as pd

result = table.append(pd.DataFrame({"uuid": ["d"], "city": ["la"], "fare": [40.0]}))
print(result.num_inserts)
show(table)
```

```text
1
[{'uuid': 'a', 'city': 'sf', 'fare': 10.0}, {'uuid': 'b', 'city': 'sf', 'fare': 20.0}, {'uuid': 'c', 'city': 'nyc', 'fare': 30.0}, {'uuid': 'd', 'city': 'la', 'fare': 40.0}]
```

The first write fixes the table's schema. Later writes must carry the same column names and
types in the same order; a column that is nullable in one and not in the other is accepted.
Adding, dropping or retyping a column on write is not yet supported and fails:

```python
from hudi import HudiCoreError

try:
    table.append(pa.table({"uuid": ["e"], "city": ["la"], "fare": [1.0], "tip": [0.5]}))
except HudiCoreError as e:
    print(e)
```

```text
Data type error: append batch schema does not match table schema (table fields=[("uuid", Utf8), ("city", Utf8), ("fare", Float64)], batch fields=[("uuid", Utf8), ("city", Utf8), ("fare", Float64), ("tip", Float64)])
```

An empty input fails with `append requires at least one RecordBatch` rather than making an
empty commit.

## Write columns with names Avro does not allow

By default a write rejects a column such as `observation.state` because the commit schema
uses Avro field names. To rename input columns, including fields inside structs, enable
the following option. Java Hudi applies it in HoodieStreamer. In hudi-rs it applies to
ordinary table writes.

```python
episodes = HudiTable.create(
    f"{tempfile.mkdtemp()}/episodes",
    record_key="episode__id",
    hudi_options={"hoodie.streamer.source.sanitize.invalid.schema.field.names": "true"},
)
episodes.append(pa.table({"episode.id": ["a"], "observation.state": [3]}))
print(pa.Table.from_batches(episodes.read())["observation__state"].to_pylist())
```

```text
[3]
```

Each invalid character, including a leading digit, is replaced with `__` by default.
Set `hoodie.streamer.source.sanitize.invalid.char.mask` to change the replacement.
Both settings apply only to this handle. To sanitize names after reopening the table,
pass the settings again in `HudiTable(path, options=...)`. Two fields at the same level
cannot end up with the same name, such as `a.b` and `a__b`.

Reads return the stored names. Use those names for record keys, partition columns and
ordering fields. For example, `meta__ts` is the stored name of a top-level column called
`meta.ts`. As an ordering field, `meta.ts` still refers to the child `ts` of a struct named
`meta`. For each batch of full records, Hudi first drops the metadata columns it manages.
Any ordering field that resolves in the remaining data must still resolve after renaming.
With `COMMIT_TIME_ORDERING`, the input can still omit the field.

## Overwrite the table

`overwrite` replaces every row in the table with the input, as one replace commit. The
replaced files stay on storage, so [time travel](time-travel.md) to a commit before the
overwrite still reads them.

```python
result = table.overwrite(trips(["x"], ["sf"], [99.0]))
print(result.num_writes)
show(table)
```

```text
1
[{'uuid': 'x', 'city': 'sf', 'fare': 99.0}]
```

## Overwrite only some partitions

`dynamic_partition_overwrite` replaces the partitions present in the input and leaves the
others as they are. It needs a partitioned table; on an unpartitioned table use `overwrite`.

```python
table.append(trips(["y"], ["nyc"], [50.0]))
table.dynamic_partition_overwrite(trips(["z"], ["sf"], [5.0]))
show(table)
```

```text
[{'uuid': 'y', 'city': 'nyc', 'fare': 50.0}, {'uuid': 'z', 'city': 'sf', 'fare': 5.0}]
```

## File sizes

Writes split their input into Parquet files of up to `hoodie.parquet.max.file.size`
(120 MB by default). On a copy-on-write table, upserts add new rows to existing file groups
under `hoodie.parquet.small.file.limit` (100 MB) before starting new ones; on a merge-on-read
table they always put new rows in new file groups. `append` always starts new files. Set
either config in `hudi_options` when creating the table.
