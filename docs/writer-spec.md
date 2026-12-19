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

# Vector writes

Write a VECTOR column as an Arrow `FixedSizeList`, `List` or `LargeList` of `Float32`,
`Float64` or `Int8` whose field metadata sets `hudi_type` to the descriptor Spark uses, such
as `VECTOR(128)` or `VECTOR(128, DOUBLE)`; every row of a `List` must have the dimension.
Once a table has a vector column, an untagged list of the same name is written as that
vector. A vector may be null, but its elements may not, and the
list size and element type must match the descriptor. Vector columns are top-level only.

The commit schema declares each vector as Java does, an Avro `fixed` named like
`vector_float_128` with the `vector` logical type. Base files and Parquet log blocks store it
as a `FIXED_LEN_BYTE_ARRAY` of little-endian elements and list the vector columns in the
`hoodie.vector.columns` footer entry. Column statistics skip vector columns.

# Staged file-group write handles

Write handles stage files for engines that plan and commit Hudi writes. Each handle stages at most one file at an externally managed
instant. All three handles use the Parquet writer. Merge reuses the COW rewrite,
and append uses the existing log block framing. Runnable examples are in
[the Rust API documentation](../crates/core/src/write/rewrite/handles/mod.rs).

| Handle | Output | Flink operations |
|---|---|---|
| `CreateHandle` | New Parquet base file | Plain inserts, inserts into new groups during upsert, and partition or table overwrite |
| `MergeHandle` | A base file rewritten from a caller-selected slice | COW upsert, `UPDATE`, and `DELETE` |
| `AppendHandle` | New log file with data and delete blocks | MOR inserts into log files, `UPDATE`, and `DELETE` |

## Shared contract

- `XHandle::builder(base_uri)` accepts the resolved table/write options,
  storage options, and an injected object store through the same methods as
  `FileGroupReader::builder`. `with_data_schema(SchemaRef)` supplies the
  resolved table data schema before Hudi adds its generated metadata columns.
  The caller also supplies the requested instant, partition path, file ID,
  attempt-specific write token, and task partition ID. The task partition ID
  feeds `_hoodie_commit_seqno`.
- `build()` validates the inputs and derives the table-relative `path()` using
  Java Hudi naming rules. It does not create the output. The caller creates
  the appropriate marker and partition metafile before calling `write` or
  `close`. `build()` rejects an output path that matches any path in the
  supplied slice.
- The merge and append builders accept
  `with_file_slice(base_file_path: Option<&str>, log_file_paths: &[&str])`.
  All paths are relative to the table root. An earlier handle's `path()`
  can be passed directly as a base-file or log-file path.
- The initial builders support table versions 8 and 9 and require
  `hoodie.populate.meta.fields=true`. They reject
  `hoodie.allow.operation.metadata.field=true`, custom merge modes
  (`hoodie.record.merge.mode=CUSTOM` or a nonempty `hoodie.record.merger.impls`),
  custom delete markers, `hoodie.table.partial.update.mode`,
  `hoodie.metadata.streaming.write.enabled=true`,
  `hoodie.schema.on.read.enable=true`, and supplemental CDC.
- `write(&RecordBatch).await` accepts rows already routed to the file group.
  The caller supplies a UTF-8 `_hoodie_record_key` column. The handle fills
  `_hoodie_partition_path` from `with_partition_path` and rejects a supplied
  partition column if any value disagrees. The handles populate the remaining
  Hudi metadata fields. For a COW merge, untouched rows keep their original
  commit time and sequence number.
- A Boolean `_hoodie_is_deleted` column marks deletes in the same batch
  as upserts. Missing, null, or false means upsert. Delete
  rows carry the key and any fields needed for ordering. If the table data
  schema declares this column, it remains part of the data schema.
  Otherwise it is a control column and is removed from rows written to base
  files and data log blocks. Table merge settings govern which operation wins.
- `can_write()` on create and append uses the configured size limit and a
  size estimate before the next batch. The caller opens and marks a new
  handle when rolling over. `close().await` finalizes the file and returns
  a `WriteStatus` that wraps the existing Java-compatible `HoodieWriteStat`
  and exposes it through `stat()`. The wrapper leaves room to add per-record
  index changes later. A write failure invalidates the handle and fails the
  flush.
- The caller owns checkpoint recovery, index updates, and commit publication.
  It uses a new token on retry and reconciles abandoned files against markers.
  For overwrite it sends the replacement scope to the coordinator separately
  from the stats, so a replace commit can retire file groups with zero new
  files. If the coordinator needs per-record index updates from the handle,
  those require a separate result contract.

## Create

A create handle takes inserts for a new file group and writes a base file with
the table's Parquet options and Bloom footer settings. It uses the supplied
write token as-is. Delete-marked rows, including key-only deletes for fresh
buckets, are skipped and counted in `numDeletes`. A delete-only flush produces
an empty Parquet file with delete counts. An overwrite with no replacement
rows needs no create handle.

## Merge

A merge handle requires a base-file path and rejects a slice with log files.
The base may come from an earlier committed instant or from an earlier flush
in the same instant. For a same-instant rewrite, `build()` derives the
next output token from the base filename. A matching bare token becomes
`writeToken-0`. A matching `writeToken-N` becomes `writeToken-(N+1)`.
Any other same-instant token is rejected. A rewrite of an older base file
uses the supplied token as-is.

Each status describes a single flush against its supplied base file. It
reports the new path, the input filename as `prevBaseFile`, and that flush's
counts.
The caller sends all statuses in flush order to the Flink coordinator.
`WriteMetadataEvent#mergeWith` merges base-file statuses by partition and
file ID. It keeps the latest output path and the earliest `prevBaseFile`
and sums the insert, update, and delete counts.

`close().await` returns `Option<WriteStatus>`, with `None` for a no-op.
Deleting the last row is a rewrite and produces a status.

## Append

An append handle can open a new log file from a base-and-log slice, a
log-only slice, or without a slice for a new file group. A supplied slice can
have a base instant later than the delta instant, as with concurrent compaction.
The caller supplies
the log version and advances it when rolling over within the same instant.
Data blocks use Parquet. The caller chooses a create handle for inserts that
must land in a base file.

Across all batches in one handle, append reduces each key to its winning
operation using the table's merge mode and ordering rules, including
tie-breaking. It then emits at most one data block followed by at most one
delete block for the flush. Alternating operations on different keys go
into the same data and delete blocks.
