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

# Variant writes

On a Hudi v9 table, pass logical Arrow Variant columns to `Table::append` for unshredded output.
Use `Table::append_with` and set `AppendOptions::variant_shredding` to map top-level Variant
column names to Arrow target types. Values that do not fit a target stay in the residual.
For COW or MOR upserts, pass logical Variant values to `Table::upsert`. To shred newly
written base files and Parquet log blocks, use `Table::upsert_with` and set
`UpsertOptions::variant_shredding`. Rust callers using exhaustive `UpsertOptions` literals
can omit the map with `..Default::default()`.

hudi-rs and Hudi Spark on Spark 4.1+ support shredded snapshots. Use unshredded output for
Spark 4.0, Hive and Flink readers. The native MOR writer can shred Parquet log blocks.
The Java writer keeps log blocks unshredded and shreds base files at compaction.

Shredding targets apply to one write. Native compaction, deletes that rewrite base files,
and later upserts without targets write the affected file groups unshredded.

# Staged file-group write handles

This proposal defines file writers for engines that already plan Hudi writes
and commit them. Each handle stages one file at an externally managed instant.
Create uses the Parquet writer, merge reuses the COW rewrite, and append
uses the existing data and delete block encoders.

| Handle | Output | Flink operations |
|---|---|---|
| `CreateHandle` | New Parquet base file | Plain inserts, inserts into new groups during upsert, and partition or table overwrite |
| `MergeHandle` | A base file rewritten from a caller-selected slice | COW upsert, `UPDATE`, and `DELETE` |
| `AppendHandle` | New log file with data and delete blocks | MOR `UPDATE` and `DELETE` |

## Shared contract

- `XHandle::builder(base_uri)` accepts the resolved table/write options,
  storage options, and an injected object store through the same methods as
  `FileGroupReader::builder`. The caller supplies the resolved schema, requested
  instant, partition path, file ID, attempt-specific write token, and task
  partition ID. The latter feeds `_hoodie_commit_seqno`.
- `build()` validates the inputs and derives the table-relative `path()` using
  Java Hudi naming rules. It does not create the output. The caller creates
  the appropriate marker and partition metafile before calling `write` or
  `close`. For append, the caller also supplies the base slice context and log
  version, which it advances when rolling over within the same instant.
- `write(&RecordBatch)` accepts rows already routed to the file group. The
  caller supplies `_hoodie_record_key` and `_hoodie_partition_path`. The
  handles populate the remaining metadata fields when enabled. For a COW
  merge, untouched rows keep their original commit time and sequence number.
- For merge and append, a Boolean `_hoodie_is_deleted` column marks deletes
  in the same batch as upserts. Missing, null, or false means upsert. Delete
  rows carry the key, partition, and any fields needed for ordering. Table
  merge settings govern which operation wins.
- `can_write()` on create and append uses the configured size limit and a
  size estimate before the next batch. The caller opens and marks a new
  handle when rolling over. `close().await` finalizes the file and returns
  its Java-compatible `HoodieWriteStat`. A write failure invalidates the
  handle and fails the flush.
- The caller owns checkpoint recovery, index updates, and commit publication.
  It uses a new token on retry and reconciles abandoned files against markers.
  For overwrite it sends the replacement scope to the coordinator separately
  from the stats, so a replace commit can retire file groups with zero new
  files. If the coordinator needs per-record index updates from the handle,
  those require a separate result contract.

## Create

A create handle takes inserts for a new file group and writes a base file with
the table's Parquet options and Bloom footer settings. An overwrite with no
replacement rows needs no create handle.

```rust,ignore
use hudi_core::write::CreateHandle;

let mut handle = CreateHandle::builder(base_uri)
    .with_resolved_options(options)
    .with_object_store(store)
    .with_schema(schema)
    .with_instant_time(instant)
    .with_partition_path(partition)
    .with_file_id(file_id)
    .with_write_token(token)
    .with_task_partition_id(task_partition_id)
    .build()?;
mark_create(handle.path())?;
handle.write(&inserts)?;
let stat = handle.close().await?;
```

## Merge

A merge handle reads the supplied slice, including a base file staged by an
earlier flush of the same instant. The caller replaces the earlier write
status when the merge writes a new file. A no-op returns `None`. Deleting
the last row is a rewrite and produces a stat.

```rust,ignore
use hudi_core::write::MergeHandle;

let mut handle = MergeHandle::builder(base_uri)
    .with_resolved_options(options)
    .with_object_store(store)
    .with_schema(schema)
    .with_instant_time(instant)
    .with_partition_path(partition)
    .with_file_id(file_id)
    .with_write_token(token)
    .with_task_partition_id(task_partition_id)
    .with_file_slice(slice)
    .build()?;
mark_merge(handle.path())?;
handle.write(&mutations)?;
let stat: Option<hudi_core::metadata::commit::HoodieWriteStat> =
    handle.close().await?;
```

## Append

An append handle writes Java-compatible data and delete blocks to a new log
file. It retains the order of incoming operations when framing the blocks.
The caller chooses a create handle for inserts that must land in a base file.

```rust,ignore
use hudi_core::write::AppendHandle;

let mut handle = AppendHandle::builder(base_uri)
    .with_resolved_options(options)
    .with_object_store(store)
    .with_schema(schema)
    .with_instant_time(instant)
    .with_partition_path(partition)
    .with_file_id(file_id)
    .with_write_token(token)
    .with_task_partition_id(task_partition_id)
    .with_file_slice(slice)
    .with_log_version(log_version)
    .build()?;
mark_create(handle.path())?;
handle.write(&mutations)?;
let stat = handle.close().await?;
```

The Rust snippets describe proposed APIs. Turn them into runnable doctests as
each handle lands. Verify compatibility by committing the resulting stats in
Java Flink and reading the files in Java Hudi, including a second flush and
retry in the same instant, deletes with ordering fields, and empty overwrite.
