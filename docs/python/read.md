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

# Read

`table.read()` returns the latest snapshot as a list of `pyarrow.RecordBatch`, one per file
slice. `read_stream()` yields batches one at a time instead. Both take a `HudiReadOptions` for
columns, filters and the other read settings.

```python
import tempfile

import pyarrow as pa
from hudi import HudiReadOptions, HudiTable

table = HudiTable.create(f"{tempfile.mkdtemp()}/trips", record_key="uuid", partition_by="city")
table.append(pa.table({
    "uuid": ["a", "b", "c", "d"],
    "city": ["sf", "sf", "nyc", "la"],
    "fare": [10.0, 20.0, 30.0, 40.0],
}))

batches = table.read()
print(len(batches), sum(b.num_rows for b in batches))
print(batches[0].schema.names)
```

```text
3 4
['_hoodie_commit_time', '_hoodie_commit_seqno', '_hoodie_record_key', '_hoodie_partition_path', '_hoodie_file_name', 'uuid', 'city', 'fare']
```

Rows carry Hudi's five `_hoodie_*` meta columns first; select columns with a projection to
leave them out.

## To a pyarrow Table, pandas or Polars

There is no `to_pandas()` or `to_pyarrow()` method on the table yet: build a pyarrow `Table`
from the batches and convert that.

```python
arrow = pa.Table.from_batches(table.read(HudiReadOptions(projection=["uuid", "fare"])))
print(arrow.sort_by("uuid").to_pydict())

df = arrow.to_pandas()
print(df.sort_values("uuid")["fare"].tolist())
```

```text
{'uuid': ['a', 'b', 'c', 'd'], 'fare': [10.0, 20.0, 30.0, 40.0]}
[10.0, 20.0, 30.0, 40.0]
```

<!-- docs-test: requires polars -->
```python
import polars as pl

print(pl.from_arrow(arrow).sort("uuid")["fare"].to_list())
```

```text
[10.0, 20.0, 30.0, 40.0]
```

A read that matches no rows returns an empty list, and `pa.Table.from_batches([])` raises
`ValueError: Must pass schema, or at least one RecordBatch`. Pass the table's schema to get an
empty table instead; without a projection that is `get_schema_with_meta_fields()`:

```python
batches = table.read(HudiReadOptions(filters=[("city", "=", "paris")]))
empty = pa.Table.from_batches(batches, schema=table.get_schema_with_meta_fields())
print(len(batches), empty.num_rows, empty.num_columns)
```

```text
0 0 8
```

## Select columns

`projection` names the columns to return, in that order.

```python
batches = table.read(HudiReadOptions(projection=["fare", "uuid"]))
print(batches[0].schema.names)
```

```text
['fare', 'uuid']
```

## Filter rows

`filters` is a list of `(column, operator, value)` tuples, combined with AND. The column and
operator are strings, and so is the value, except that `IN` and `NOT IN` also take a list or
tuple of strings. The value is converted to the column's type. Filters on partition columns skip whole partitions;
on a copy-on-write table, or a read-optimized read, filters on other columns also skip files
whose column statistics rule them out; and every filter is applied to the rows returned.

```python
batches = table.read(HudiReadOptions(filters=[("city", "!=", "la"), ("fare", ">", "15")]))
print(sorted(pa.Table.from_batches(batches).column("uuid").to_pylist()))
```

```text
['b', 'c']
```

Operators: `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN` (case-insensitive). There is no
OR between tuples, no `LIKE` and no null test.

`IN` and `NOT IN` take a list or tuple of strings. Each item is matched exactly, with no
trimming and no escaping, so `["a", "c,d"]` matches the values `a` and `c,d`.

```python
batches = table.read(HudiReadOptions(filters=[("city", "IN", ["sf", "la"])]))
print(sorted(pa.Table.from_batches(batches).column("uuid").to_pylist()))
```

```text
['a', 'b', 'd']
```

They also take one comma-separated string. Each value in it is trimmed of surrounding
whitespace, so a value with leading or trailing spaces cannot be matched this way (use a list
for it); write a comma inside a value as `\,`.

```python
batches = table.read(HudiReadOptions(filters=[("city", "IN", "sf, la")]))
print(sorted(pa.Table.from_batches(batches).column("uuid").to_pylist()))
```

```text
['a', 'b', 'd']
```

A filter on a column the table does not have, or an unknown operator, raises
`HudiCoreError`.

## Stream batches

`read_stream` yields batches as the files are read instead of loading the whole result.
`with_batch_size` sets the target rows per batch (1024 by default), and the projection is
pushed down to the Parquet reader. Streaming reads snapshots and time travel; an incremental
query type raises `HudiCoreError`.

```python
options = HudiReadOptions(projection=["uuid", "fare"]).with_batch_size(2)
total = 0
for batch in table.read_stream(options):
    total += batch.num_rows
print(total)
```

```text
4
```

The stream is consumed once. A merge-on-read file slice with log files is merged a chunk at a
time.

## Read-optimized reads of a merge-on-read table

A merge-on-read table can be read from its Parquet base files only, skipping the log files.
Such a read returns only the rows in each file group's latest base file, without the changes
still in log files:

```python
from hudi import HudiReadConfig

mor = HudiTable.create(f"{tempfile.mkdtemp()}/trips_mor", record_key="uuid", table_type="mor")
mor.append(pa.table({"uuid": ["a"], "fare": [10.0]}))
mor.upsert(pa.table({"uuid": ["a"], "fare": [12.5]}))  # written to a log file

options = HudiReadOptions().with_hudi_option(HudiReadConfig.USE_READ_OPTIMIZED_MODE.value, "true")
print(pa.Table.from_batches(mor.read()).column("fare").to_pylist())
print(pa.Table.from_batches(mor.read(options)).column("fare").to_pylist())
```

```text
[12.5]
[10.0]
```

## Schema

`get_schema()` returns the table's Arrow schema without the meta columns,
`get_schema_with_meta_fields()` with them, and `get_partition_schema()` the partition columns.

```python
print(table.get_schema())
```

```text
uuid: string
city: string
fare: double
```

See [Time travel](time-travel.md) and [Incremental reads](incremental-reads.md) for the other
query types, and [Integrations](integrations.md) for DuckDB and DataFusion SQL.
