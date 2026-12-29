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

# Create a table

`HudiTable.create(base_uri, record_key=..., ...)` writes a new table's `.hoodie` directory and
returns a handle that reads and writes it. It fails if a table already exists at `base_uri`.

```python
import tempfile

import pyarrow as pa
from hudi import HudiTable

base = tempfile.mkdtemp()
trips = HudiTable.create(
    f"{base}/trips",
    record_key="uuid",        # one field, or a list for a composite key
    partition_by="city",      # optional; a list for several fields
    ordering_fields="ts",     # optional; the highest value wins when an upsert meets a key twice
    table_type="cow",         # "cow" (default) or "mor"
)
print(trips.table_name, trips.table_type)
```

```text
trips COPY_ON_WRITE
```

`base_uri` is an absolute local path, a `file://` URI, or a cloud URI (`s3://`, `gs://`,
`az://`; see [Storage and credentials](storage-and-credentials.md)). A relative path such as
`"trips"` is not accepted and fails with `relative URL without a base`.

## Record key

Every table has a record key: upserts and deletes find rows by it. Key fields must be strings,
booleans or integers. Several fields form a composite key, stored as `field:value` pairs the
way Hudi's Java writers store it. A single field is stored as its bare value, except on a
table with two or more partition fields, where it is stored as `field:value` too (`uuid:a`);
there, delete by key with `delete_records`, since `delete_keys(["a"])` matches nothing (see
[Delete the rows named by Arrow data](update-and-delete.md#delete-the-rows-named-by-arrow-data)).

```python
orders = HudiTable.create(
    f"{base}/orders", record_key=["region", "order_id"], partition_by=["year", "month"]
)
orders.append(pa.table({
    "region": ["us", "eu"],
    "order_id": pa.array([1, 1], pa.int64()),
    "year": [2026, 2026],
    "month": [11, 12],
    "amount": [10.0, 20.0],
}))
rows = pa.Table.from_batches(orders.read())
print(sorted(rows.column("_hoodie_record_key").to_pylist()))
print(sorted(rows.column("_hoodie_partition_path").to_pylist()))
```

```text
['region:eu,order_id:1', 'region:us,order_id:1']
['year=2026/month=11', 'year=2026/month=12']
```

A date, timestamp, decimal or floating-point key field is refused when the first write arrives:

```python
from hudi import HudiCoreError

events = HudiTable.create(f"{base}/events", record_key="day")
try:
    events.append(pa.table({"day": pa.array([1.5]), "n": [1]}))
except HudiCoreError as e:
    print(e)
```

```text
record key field 'day' has type Float64, whose Java key rendering is not reproduced; supported record key types are strings, booleans, and integers
```

## Partitioning

`partition_by` names the fields that pick a row's directory. Paths are hive-style
(`city=sf`) by default; `hive_style_partitioning=False` writes the bare value (`sf`).
Without `partition_by` the table is unpartitioned. Partition filters on reads skip whole
directories, so partition by a field most queries filter on, with a modest number of distinct
values.

## Ordering fields and duplicate keys

`ordering_fields` decides which version of a key survives when an upsert meets the same key
more than once, in one batch or across commits. With ordering fields the table uses Hudi's
event-time ordering: the row with the highest value wins, even if it arrived earlier. Without
them the latest write wins (commit-time ordering). See [Keep the latest version](merge-by-key.md#keep-the-latest-version).
`append` does not look keys up, so appending a key that is already stored keeps both rows,
with or without ordering fields.

## Table type: copy-on-write or merge-on-read

| | Copy-on-write (`"cow"`, default) | Merge-on-read (`"mor"`) |
|---|---|---|
| Update or delete | rewrites the affected Parquet files | appends the changes to log files beside them |
| Read | reads Parquet files as they are | merges each file's log files on read |
| Maintenance | cleaning old file versions | [compaction](maintenance.md#compact-a-merge-on-read-table) folds log files back into Parquet; cleaning old file versions |

hudi-rs does not clean yet: on either table type, each rewrite leaves the previous file versions
on storage until Hudi's cleaner runs on the table from Spark (see
[Maintenance](maintenance.md#cleaning-old-file-versions-not-yet)).

Choose merge-on-read when updates and deletes are frequent and each touches a small part of
large files, so rewriting those files on every write costs more than merging logs on read.
Choose copy-on-write when the table is mostly appended to or mostly read. Partial-column
upserts (`update_columns`) work on copy-on-write tables only.

## Table version

New tables are written at table version 9 (Hudi 1.1). `table_version=8` writes version 8
(Hudi 1.0) for readers that do not read version 9 yet. Both have completion times on their
timeline, which [incremental reads](incremental-reads.md) use. hudi-rs reads tables at
versions 6, 8 and 9.

```python
v8 = HudiTable.create(f"{base}/trips_v8", record_key="uuid", table_version=8)
print(v8.hudi_options()["hoodie.table.version"])
```

```text
8
```

## Metadata table and record index

By default a new table has a metadata table holding file listings, column stats, partition stats and
the record-level index, all kept up to date by every write through this package. The record index
lets an upsert or delete find the file holding each key without scanning the table. It also lets a
read with an `=` or `IN` filter open only the files that hold those keys, when the record key is a
single string field and the filter is on it or on `_hoodie_record_key`.

The create arguments `metadata_table_enabled`, `record_index_enabled`,
`column_stats_enabled` and `partition_stats_enabled` turn these off. Turning the metadata
table off turns off the indexes stored in it; upserts then find keys by scanning the keys of
the latest file slices.

Spark drops the record index when it writes the table without enabling it. To keep the index on a
table that Spark also writes, set `hoodie.metadata.global.record.level.index.enable=true`
(`hoodie.metadata.record.index.enable=true` in Hudi 1.0) on every Spark write, or, from Hudi 1.2,
`hoodie.metadata.auto.delete.partitions=false`. Without the index, upserts and deletes still find
every key, by scanning.

## Other table settings

`hudi_options` takes `hoodie.*` table configs, which are written into
`.hoodie/hoodie.properties` and apply whenever the table is opened, for example the
[compaction triggers](maintenance.md#compact-automatically) or the
[archival bounds](maintenance.md#timeline-archival). `storage_options` takes cloud settings and
credentials; see [Storage and credentials](storage-and-credentials.md).

## Open an existing table

`HudiTable(base_uri)` opens a table that exists, whichever engine wrote it. `HudiTableBuilder`
does the same with options added one at a time.

```python
from hudi import HudiTableBuilder

same = HudiTable(f"{base}/trips")
also_same = HudiTableBuilder.from_base_uri(f"{base}/trips").build()
print(same.table_name, also_same.is_mor)
```

```text
trips False
```

A handle loads the timeline when it is opened. Its own writes refresh it, but commits made by
other handles or processes are visible only to a handle opened after them.
