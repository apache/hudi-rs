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

# Update and delete

Four methods change or remove stored rows without an input of full rows:

| Method | Selects rows by | Since |
|---|---|---|
| `update(predicate, values)` | a predicate | 0.6.0 |
| `delete(predicate)` | a predicate | 0.6.0 |
| `delete_keys(keys)` | record keys, optionally with partition paths | 0.6.0 |
| `delete_records(data)` | the key columns of Arrow data | 0.7.0 |

Each is one commit. When nothing matches, no commit is made and the result's `requested_time`
and `completion_time` are `None`.

```python
import tempfile

import pyarrow as pa
from hudi import HudiTable

def show(table):
    rows = pa.Table.from_batches(table.read()).select(["uuid", "city", "fare"])
    print(rows.sort_by("uuid").to_pylist())

table = HudiTable.create(f"{tempfile.mkdtemp()}/trips", record_key="uuid", partition_by="city")
table.append(pa.table({
    "uuid": ["a", "b", "c", "d", "e"],
    "city": ["sf", "sf", "nyc", "la", "la"],
    "fare": [10.0, 20.0, 30.0, 40.0, 50.0],
}))
```

## Update by predicate

`update` sets the given columns on every row the predicate matches and keeps the other
columns. The values are a dict, or a one-row pyarrow table or batch holding only those
columns. A dict value must fit its column's type: a Python `int` fits integer and floating
columns, a `bool` only a boolean column, `datetime.date` a date column and
`datetime.datetime` a timestamp column.

```python
result = table.update("city = 'sf'", {"fare": 12.5})
print(result.num_updates)
show(table)
```

```text
2
[{'uuid': 'a', 'city': 'sf', 'fare': 12.5}, {'uuid': 'b', 'city': 'sf', 'fare': 12.5}, {'uuid': 'c', 'city': 'nyc', 'fare': 30.0}, {'uuid': 'd', 'city': 'la', 'fare': 40.0}, {'uuid': 'e', 'city': 'la', 'fare': 50.0}]
```

## Delete by predicate

```python
result = table.delete("fare >= 45")
print(result.num_deletes)
```

```text
1
```

A predicate on the record key with `=` or `IN` finds the rows through the record index; any
other predicate reads the table to find them.

## Predicate grammar

`update` and `delete` take one comparison of a column with a literal:

- `column = value`, `!=`, `<`, `<=`, `>`, `>=`
- `column IN ('v1', 'v2')` and `column NOT IN ('v1', 'v2')`; `IN` and `NOT IN` are upper
  case, and the parentheses are optional (`uuid IN a,b`).
- Values may be quoted with `'` or `"`; quotes are stripped and the value is converted to the
  column's type.

`AND`, `OR`, `BETWEEN`, `LIKE`, functions and expressions are not supported: a predicate that
holds more than one comparison raises `HudiCoreError`, as below. The column must be one word
and the value one literal, either quoted or without spaces or symbols, so quote a string value
that has them. To combine conditions, run several calls, or select the keys yourself and use
`delete_records`.

```python
from hudi import HudiCoreError

try:
    table.delete("city = 'sf' AND fare > 10")
except HudiCoreError as e:
    print(e)
```

```text
Write error: write filter must be a single comparison `<field> <op> <value>`, where <op> is one of =, !=, <, <=, >, >=, IN, NOT IN; AND/OR are not supported, so quote a value with spaces or symbols in it and use IN for several values of one field, got 'city = 'sf' AND fare > 10'
```

## Delete by key

`delete_keys` takes record keys, or `(record_key, partition_path)` tuples. A bare key is
deleted in whichever partition holds it; a partition path is the table-relative path as
stored, such as `city=sf` with hive-style partitioning. A key the table does not have is
skipped, and an empty list raises `HudiCoreError`.

```python
result = table.delete_keys(["a", ("c", "city=nyc"), "no-such-key"])
print(result.num_deletes)
show(table)
```

```text
2
[{'uuid': 'b', 'city': 'sf', 'fare': 12.5}, {'uuid': 'd', 'city': 'la', 'fare': 40.0}]
```

## Delete the rows named by Arrow data

Since 0.7.0, `delete_records` takes the same inputs as `append` and deletes the record named by
each row's key columns, so a table of keys from a query deletes without building key strings.
When the rows also carry every partition column, each key is deleted only in its row's
partition. Without partition columns, the key matches in any partition.

If you [sanitize column names](write.md#write-columns-with-names-avro-does-not-allow),
use the same options for `delete_records` or pass the stored names. For example, on a table
partitioned by `part__name`, a handle without those options would miss `part/name` and
delete across partitions. If all partition columns are missing, the delete fails when
another mask could turn an extra column name into a partition column. Unrelated columns
such as `count(1)` in this example are ignored.

```python
result = table.delete_records(pa.table({"uuid": ["b", "d"]}))
print(result.num_deletes)
show(table)
```

```text
2
[]
```

`delete_keys` needs the key as stored, and a key stored as `field:value` pairs does not match
its bare value. A composite key is stored that way, such as `region:us,order_id:1`, and so is
a single-field key on a table created with two or more partition fields: with
`record_key="uuid", partition_by=["year", "month"]`, the key `a` is stored as `uuid:a`, and
`delete_keys(["a"])` deletes nothing and returns 0 without an error. `delete_records` takes
the key columns and renders the key the way `upsert` stored it, so it deletes by key on every
table.
