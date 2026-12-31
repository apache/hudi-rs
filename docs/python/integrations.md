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

# Integrations: DuckDB, Polars, pandas, DataFusion, Ray, Daft

hudi-rs reads return Arrow record batches, and the write methods take any Arrow-compatible
input, so most Python data tools work with a Hudi table through Arrow without a dedicated
connector. Spark reads the tables hudi-rs writes and can write them too, since they are Hudi
tables at table version 8 or 9: version 8 needs a Hudi 1.0 or later Spark bundle, and version 9
needs Hudi 1.1 or later.

The examples share this table:

```python
import tempfile

import pyarrow as pa
from hudi import HudiTable

base_uri = f"{tempfile.mkdtemp()}/trips"
table = HudiTable.create(base_uri, record_key="uuid", partition_by="city")
table.append(pa.table({
    "uuid": ["a", "b", "c", "d"],
    "city": ["sf", "sf", "nyc", "la"],
    "fare": [10.0, 20.0, 30.0, 40.0],
}))
arrow = pa.Table.from_batches(table.read())
```

## DuckDB

Through Arrow: DuckDB queries a pyarrow table in scope by its variable name.

<!-- docs-test: requires duckdb -->
```python
import duckdb

print(duckdb.sql("SELECT city, sum(fare) AS total FROM arrow GROUP BY city ORDER BY city").fetchall())
```

```text
[('la', 40.0), ('nyc', 30.0), ('sf', 30.0)]
```

With the DuckDB `hudi` community extension, DuckDB reads the table itself with `read_hudi`
(not built for Windows):

<!-- docs-test: skip downloads the extension from the DuckDB community repository -->
```python
import duckdb

con = duckdb.connect()
con.sql("INSTALL hudi FROM community")
con.sql("LOAD hudi")
print(con.sql(f"SELECT city, sum(fare) AS total FROM read_hudi('{base_uri}') GROUP BY city ORDER BY city").fetchall())
```

```text
[('la', 40.0), ('nyc', 30.0), ('sf', 30.0)]
```

The extension is maintained outside hudi-rs and carries its own copy of it. Checked with
DuckDB 2.0.1 and extension build `bdd19db0e3`, it reads the copy-on-write and merge-on-read tables hudi-rs writes at table
versions 8 and 9, except a merge-on-read table in which a file group's log files delete every
row of the group: that read fails with an internal error. Read such a table through Arrow as
above, or compact it first.

## Polars

<!-- docs-test: requires polars -->
```python
import polars as pl

df = pl.from_arrow(arrow)
print(df.group_by("city").agg(pl.col("fare").sum()).sort("city").rows())

result = table.upsert(pl.DataFrame({"uuid": ["e"], "city": ["la"], "fare": [50.0]}))
print(result.num_inserts)
```

```text
[('la', 40.0), ('nyc', 30.0), ('sf', 30.0)]
1
```

## pandas

`append`, `upsert`, `overwrite`, `dynamic_partition_overwrite` and `delete_records` take a
pandas DataFrame directly with pandas 2.2 or later; reads convert through pyarrow.

```python
import pandas as pd

result = table.upsert(pd.DataFrame({"uuid": ["f"], "city": ["nyc"], "fare": [60.0]}))
print(result.num_inserts)

df = pa.Table.from_batches(table.read()).to_pandas()
print(df.groupby("city")["fare"].sum().to_dict())
```

```text
1
{'la': 90.0, 'nyc': 90.0, 'sf': 30.0}
```

## DataFusion SQL

`HudiDataFusionDataSource` is a DataFusion table provider: register it on a `SessionContext`
and query with SQL, with filters pushed down to the Hudi reader. Install the matching
`datafusion` package with `pip install "hudi[datafusion]"` (DataFusion 55 for hudi-rs 0.6 and
0.7).

<!-- docs-test: requires datafusion -->
```python
from datafusion import SessionContext
from hudi import HudiDataFusionDataSource

ctx = SessionContext()
ctx.register_table("trips", HudiDataFusionDataSource(base_uri))
result = ctx.sql("SELECT city, count(*) AS n FROM trips GROUP BY city ORDER BY city")
print(result.to_pydict())
```

```text
{'city': ['la', 'nyc', 'sf'], 'n': [2, 2, 2]}
```

## Ray

`hudi.ray.read_hudi` reads a table into a Ray `Dataset`. Install Ray 2.53 or later with
`pip install "hudi[ray]"`. It takes the same arguments as `ray.data.read_hudi`. It merges the log
files of a merge-on-read table. Commits that complete while the read runs are not included.

<!-- docs-test: requires ray -->
```python
import hudi.ray

ds = hudi.ray.read_hudi(base_uri)
print(ds.count())
```

```text
6
```

`filters` returns only the matching rows, as in [other reads](read.md#filter-rows), while
`ray.data.read_hudi` can return others too. Pass `query_type="incremental"` with
`hoodie.read.start.timestamp` in `hudi_options` for an [incremental read](incremental-reads.md), or
`hoodie.read.as.of.timestamp` for [time travel](time-travel.md).

Ray's own `ray.data.read_hudi` also uses the `hudi` package, but reads only the base files of a
merge-on-read table (checked with Ray 2.61).

## Daft

Daft's `daft.read_hudi` uses Daft's own reader, which takes snapshot reads of copy-on-write
tables at table versions 5 and 6 only (checked with Daft 0.7.26), so it does not read the
version 8 and 9 tables hudi-rs writes. Read with hudi-rs and hand Daft the Arrow table:

<!-- docs-test: requires daft -->
```python
import daft

df = daft.from_arrow(pa.Table.from_batches(table.read()))
print(df.where(df["city"] == "sf").select("uuid", "fare").sort("uuid").to_pydict())
```

```text
{'uuid': ['a', 'b'], 'fare': [10.0, 20.0]}
```
