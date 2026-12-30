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

# hudi-rs Reader Spec

The public reader APIs hudi-rs exposes for Apache Hudi tables: the methods callers can call, the options they accept, and what callers can expect back.

For tutorials and end-to-end examples, see the [README](../README.md). Native Variant appends and upserts are documented in the [writer spec](writer-spec.md#variant-writes). Covers Rust core (`hudi`) and the Python bindings (`hudi`); writer APIs, DataFusion, and C++ bindings are out of scope here.

## Contents

1. [Query types](#1-query-types)
2. [`ReadOptions`](#2-readoptions)
3. [Filter expressions](#3-filter-expressions)
4. [Rust API](#4-rust-api)
5. [Python API](#5-python-api)
6. [Caller expectations](#6-caller-expectations)
7. [Stability and out of scope](#7-stability-and-out-of-scope)

## 1. Query types

The two `QueryType` variants on `ReadOptions`:

- **Snapshot** — latest table state at one commit (the latest by default; an explicit `as_of_timestamp` for time-travel).
- **Incremental** — records changed in the half-open range (`start_timestamp`, `end_timestamp`]. On timeline layout v2 (table version 8 and later) the bounds are commit completion times, so pass a write result's `completion_time` as the start; on layout v1 they are requested times.

Snapshot reads have an **eager** form returning all batches and a **streaming** form yielding batches as they're read. Incremental reads currently expose only the eager form.

Per-slice reads — reading a single `FileSlice` the caller already selected (typically obtained from `get_file_slices` with the right options) — are not a query type; they live on `FileGroupReader` and have both eager and streaming forms.

## 2. `ReadOptions`

`ReadOptions` (Rust) / `HudiReadOptions` (Python) is the single config object accepted by every reader API. The struct stores four fields: `filters`, `projection`, `as_of_version` and `hudi_options`. Convenience builders (`with_query_type`, `with_as_of_timestamp`, `with_start_timestamp`, `with_end_timestamp`, `with_batch_size`) translate into `hudi_options` under the matching `HudiReadConfig` key, so `hudi_options` is the single source of truth for per-read Hudi configs. Typed accessors (`query_type()`, `as_of_timestamp()`, `start_timestamp()`, `end_timestamp()`, `batch_size()`) read back from the bag.

| Stored field   | Type                          | Default | Notes                                              |
|----------------|-------------------------------|---------|----------------------------------------------------|
| `filters`      | `Vec<(field, op, value)>`     | empty   | pruning + row-level mask                           |
| `projection`   | `Option<Vec<String>>`         | None    | all columns when None                              |
| `as_of_version` | `Option<usize>`              | None    | snapshot version, see `with_as_of_version`         |
| `hudi_options` | `HashMap<String, String>`     | empty   | per-read `hoodie.*` overrides                      |

| Convenience builder        | Stored under `hudi_options` key                | Default at use time                       |
|----------------------------|------------------------------------------------|-------------------------------------------|
| `with_query_type(QueryType)` | `hoodie.read.query.type`                     | `snapshot`                                |
| `with_as_of_timestamp(ts)`   | `hoodie.read.as.of.timestamp`                | latest commit (Snapshot only)             |
| `with_start_timestamp(ts)`   | `hoodie.read.start.timestamp`                | `19700101000000000` (Incremental only)    |
| `with_end_timestamp(ts)`     | `hoodie.read.end.timestamp`                  | everything committed so far (Incremental only) |
| `with_batch_size(n)`         | `hoodie.read.stream.batch_size`              | `1024` (streaming, base-file-only slices) |

`with_batch_size` scope: it sizes the batches of a slice that has **no log files**, which is read straight from the base file. A slice **with** log files is merged. The merge by record key sizes its own chunks (`MERGE_CHUNK_ROWS`, 1024) so that one chunk of merging is a bounded amount of synchronous work; `hoodie.read.stream.batch_size` has no effect there. A merge that settles on the vectorized position-based merge reads the base in `hoodie.read.stream.batch_size` rows, never fewer than 1024, and puts the log rows that replace base rows at the end of each base batch, so the batch size also decides where those rows land. An eager read passes the batch size to the merge the same way, so it returns the rows in the order a streaming read with the same options emits them.

Timestamp resolution: all five public entry points (`read`, `read_stream`, `get_file_slices`, `get_file_slices_stream` and `create_file_group_reader_with_options`) go through a single `prepare_reader_options` step that (1) strips timestamps irrelevant to the query type (snapshot discards `start/end_timestamp`; incremental discards `as_of_timestamp` and `as_of_version`), (2) resolves `as_of_version` to an `as_of_timestamp` (the latest requested time among the versions up to it, which on layout 1 is the version's own requested time, plus the version itself, so slice planning treats exactly the commits up to it as completed), an error when both are set, the version does not exist or is not numbered, or the table has archived commits, and (3) resolves the remaining timestamps into the `EndTimestamp` / `StartTimestamp` that `FileGroupReader` needs for log-scan bounds and commit-time filtering. Archived commits are not read, so on a table with archived commits an incremental window that starts before the earliest active instant, or has no start, fails with `Unsupported` naming the earliest active instant. On timeline layout 2 a window starting there reads the active commits, and the error says so; because that boundary is a requested time and the window bounds completion times, a window starting at or after it is also refused when an archived commit that wrote rows completed inside the window, and the error names it; an archived compaction or log compaction (a `commit` or `deltacommit` whose plan the history holds), clean, rollback or savepoint adds no rows and does not count (a `replacecommit` always counts; as in Java, the lookup assumes that a transaction lasts at most about a day, so an archived instant that ran for longer may be missed without an error; the lookup's result is kept for as long as the handle's timeline listing); on layout 1 the window bounds requested times and its start is exclusive, so such a window would leave out the commit at that instant, and the error names only a snapshot read. On a table archived beyond a savepoint, archived and active commits interleave: an archived commit requested after the savepointed one is requested after the earliest active instant, so on either layout it is neither checked for nor treated as committed, and any read, snapshot reads included, can miss, or return earlier versions of, the rows it wrote, without an error (#1267). Callers may set all three for convenience; only the applicable ones take effect.

Which knobs each API consumes:

| API                                                              | query type | as-of | start/end | filters | projection | batch size | hudi_options pass-through |
|------------------------------------------------------------------|:----------:|:-----:|:---------:|:-------:|:----------:|:----------:|:-------------------------:|
| `read` / `read_stream`                                           | yes        | when Snapshot | when Incremental | yes | yes | streaming | yes |
| `get_file_slices` / `get_file_slices_stream`                     | yes        | when Snapshot | when Incremental | yes | — | — | — |
| `create_file_group_reader_with_options`                          | yes        | when Snapshot | when Incremental | — | — | — | yes |
| `FileGroupReader::read_file_slice` / `_from_paths`               | —          | — | — | yes | yes | — | — |
| `FileGroupReader::read_file_slice_stream` / `_from_paths_stream` | —          | — | — | yes | yes | yes | — |

Notes:

- `read_stream` errors with `Unsupported` for `query_type = Incremental` — incremental streaming is not yet implemented.
- An incremental query errors with `Unsupported` on a table with `hoodie.populate.meta.fields=false`, as in Spark, since `_hoodie_commit_time` is the only record of which rows a commit changed. A `FileGroupReader` built with `hoodie.read.start.timestamp` or a set of incremental instants refuses a slice read the same way. So does `read_changelog_stream`, which also takes the start timestamp from its `ReadOptions`; only a `skip_merge` read of log files alone is not refused.
- The `hudi_options` bag is a per-read override layer — set arbitrary `hoodie.read.*` configs (e.g. `hoodie.read.use.read_optimized.mode = true`) for this single read. Each read config declares a scope. A `ReadOnly` one — `hoodie.read.query.type` and the as-of/start/end timestamps — selects *which* read to perform, so it flows exclusively through `ReadOptions` and is dropped when set on the table. A `TableOrRead` one describes *how* to read, so it may be set on the table and overridden here. The full list is in the [README](../README.md#read-configs).
- Per-slice reads are exposed only by `FileGroupReader`. The `Table` type owns logical reads (snapshot, incremental); per-slice reads are physical and belong at the file-group layer. To read one slice with table-level configs, build a `FileGroupReader` via `Table::create_file_group_reader_with_options` and call its per-slice methods. The method resolves timestamps automatically (e.g. `AsOfTimestamp` → `EndTimestamp`), so callers can pass the same `ReadOptions` used for `get_file_slices`.
- For parallel reads, call `get_file_slices(...)` and bucket the result with `hudi::util::collection::split_into_chunks`, or consume `get_file_slices_stream(...)` directly as unordered partition plans become available. Storage-backed snapshots find all partitions first, as `get_file_slices` does, then stream slices with bounded in-flight partition listings. Metadata-enabled plans, plans as of a version and the incremental touched-file-group lookup are materialized eagerly.
- `get_file_groups` lists every retained file slice of each file group as of the latest commit, not only the latest one, from the metadata table's `files` partition when it is enabled and from storage otherwise. Only files of committed instants are listed, except on table version 6, where a log file's name carries only the base instant of its slice, so a log file that a delta commit which never completed appended to an existing slice is listed too. Like `get_file_slices`, it refuses a metadata table opened as a table. A file group a pending compaction plan names gets an extra slice at the compaction's instant holding the log files written after it, with no base file until the compaction commits, and carries `pending_compaction_instant`; a file group a pending clustering plan reads carries `pending_clustering_instant`; a file group a completed replace commit replaced is still listed and carries `replaced_instant`. This matches Java's `show fsview all --includeInflight true`, except that the files a pending compaction or clustering has written are not listed, and that on table versions 8 and 9 Java's storage listing also keeps the log file of a delta commit that never completed.

Timestamp formats are documented in [§6](#timestamps).

## 3. Filter expressions

A filter is a `(field, operator, value)` tuple of strings.

| Operator (case-insensitive)         | Cardinality |
|-------------------------------------|:-----------:|
| `=` `!=` `<` `<=` `>` `>=`          | 1           |
| `IN` `NOT IN`                       | ≥1          |

For `IN` / `NOT IN`, the value string is split on unescaped commas and trimmed: `("city", "IN", "sf,la,nyc")`. `\,` is a literal comma and `\\` is a literal backslash, so values that contain commas survive: `("name", "IN", "Smith\\, John,Jane")` parses to `["Smith, John", "Jane"]`.

To match `IN` / `NOT IN` values exactly, with no splitting or trimming, pass them as a list: in Python `("id", "IN", [" a", "c,d"])`, in Rust a `Filter` built with `Filter::new` or `col("id").in_list([...])`.

`with_filters` parses and cardinality-validates upfront; an unrecognized operator or empty `IN` / `NOT IN` value list errors at the builder rather than at read time.

The `field` may be any column. Filters drive these:

- **Partition pruning** when the field is a partition column. Always applied.
- **File-level stats pruning** when the field is a data column with min/max stats, from the metadata table's column stats, falling back to the parquet footer for a file without a stats record. Copy-on-write tables and read-optimized reads only, since a merged slice's rows are not described by its base file's stats. Snapshot/time-travel only — incremental file planning does not stats-prune.
- **Record-index file-group selection** when the record-level index is enabled and an `=` / `IN` filter names the record key: a latest-snapshot read (not time travel, not read-optimized) keeps only the file groups the index names.
- **Secondary-index file-group selection (experimental)** applies when `hoodie.read.use.secondary.index` is `true` (default `false`) and an `=` / `IN` filter names a string column with a secondary index. Like record-index selection, it needs the record-level index and applies only to a latest-snapshot read (not time travel, not read-optimized). It is used only when no record-key filter was looked up. The secondary index supplies the record keys for matching values, and the record index supplies their file groups.
  - The lookup is skipped for values that match more rows than are worth looking up, and for an index that is still building or was built after the snapshot.
  - It has no effect for a filter on a non-partition column of a copy-on-write Parquet table read through DataFusion, whose scan plans its files from partition filters alone, without consulting the record index. A table with a Variant column takes another scan, which does use the index.
  - Like Spark's data skipping, the read trusts the index to identify file groups and misses rows the index does not lead to. The table does not show whether an index misses rows, so turn this on only where none of these risks apply:
    - Hudi 1.1 to 1.2.1 leaves out of the index what the write that creates it through write options and a row-writer `bulk_insert` write ([apache/hudi#21122](https://github.com/apache/hudi/issues/21122)).
    - Hudi 1.2.1 updates only one of several secondary indexes with the log files of a merge-on-read table. The others stay stale even if that one is dropped.
    - The record index keeps one location per record key, so of the rows of a key that was inserted more than once only those of one file group are found.
- **Parquet pushdown** inside a base file: row groups that cannot match are skipped using the footer's statistics, and a row filter decodes the filter columns first and the rest only for rows that pass. A slice without log files pushes every filter; one that merges log files pushes only the record-key filters. Conservative: a row group or row that might match is kept.
- **Row-level mask** applied to every returned batch. This is the authoritative filter; pruning is best-effort.

Values are strings; they are cast to the target column's Arrow type at filter time. Unparseable values (e.g. `"abc"` against `Int64`) error.

A filter on an unknown column errors before any rows are returned. `Table` / `HudiTable` paths validate up front against the loaded schemas. `FileGroupReader` paths validate strictly against the read batch schema on the first batch — direct callers must not pass filters on columns absent from the parquet (notably partition columns when `hoodie.datasource.write.drop.partition.columns = true`); the table-level paths strip such filters automatically after using them for pruning.

## 4. Rust API

All public symbols are re-exported from the `hudi` crate.

### `Table`

| Method                                                                     | Returns                                              |
|----------------------------------------------------------------------------|------------------------------------------------------|
| `Table::new(base_uri)`                                                     | `Result<Table>`                                      |
| `Table::new_with_options(base_uri, options)`                               | `Result<Table>`                                      |
| `hudi_options()` / `storage_options()`                                     | `HashMap<String, String>`                            |
| `base_url()` / `table_name()` / `table_type()` / `is_mor()` / `timezone()` | `Url` / `String` / `String` / `bool` / `String`      |
| `get_schema()` / `get_schema_with_meta_fields()`                           | `Result<Schema>`                                     |
| `get_schema_in_avro_str()` / `get_schema_in_avro_str_with_meta_fields()`   | `Result<String>`                                     |
| `get_partition_schema()`                                                   | `Result<Schema>`                                     |
| `get_timeline()`                                                           | `&Timeline`                                          |
| `get_history(Option<usize>)`                                               | `Result<Vec<HistoryEntry>>`, completed commits newest first with their versions |
| `get_file_slices(&ReadOptions)`                                            | `Result<Vec<FileSlice>>` (dispatches on `query_type`) |
| `get_file_slices_stream(&ReadOptions)`                                     | `Result<BoxStream<'static, Result<FileSlice>>>` (unordered; dispatches on `query_type`) |
| `get_file_groups(Option<&str>)` / `get_file_group(partition_path, file_id)` | `Result<Vec<FileGroup>>` / `Result<Option<FileGroup>>`: every retained slice, see §2 |
| `create_file_group_reader_with_options(read_options, extra_storage_overrides)` | `Result<FileGroupReader>`                            |
| `read(&ReadOptions)`                                                       | `Result<Vec<RecordBatch>>` (dispatches on `query_type`) |
| `read_stream(&ReadOptions)`                                                | `Result<BoxStream<'static, Result<RecordBatch>>>` (errors on `Incremental`) |
| `get_read_schema(&ReadOptions)`                                            | `Result<Schema>`, the schema of the read's batches |
| `compute_table_stats(Option<&ReadOptions>)`                                | `Option<(u64, u64)>` — `(rows, byte_size)`; see §7   |
| `base_file_column_stats(&[FileSlice])`                                     | `Result<Option<Vec<HashMap<String, BaseFileColumnStats>>>>`: approximate, from the metadata table's `column_stats` partition |

### `FileGroupReader`

| Method                                                                  | Returns                                              |
|-------------------------------------------------------------------------|------------------------------------------------------|
| `FileGroupReader::new_with_options(base_uri, options)`                  | `Result<FileGroupReader>`                            |
| `FileGroupReader::new_with_resolved_options(base_uri, hudi_options, storage_options)` | `Result<FileGroupReader>` (from table properties the caller already holds; timestamp bounds are requested times, see below) |
| `with_data_schema(SchemaRef)`                                           | `FileGroupReader` (reads against the table schema)   |
| `read_file_slice(&FileSlice, &ReadOptions)`                             | `Result<RecordBatch>` (base + merge logs)            |
| `read_file_slice_from_paths(base_path, log_paths, &ReadOptions)`        | `Result<RecordBatch>` (pass empty log_paths for base-only) |
| `read_file_slice_stream(&FileSlice, &ReadOptions)`                      | `Result<BoxStream<'static, Result<RecordBatch>>>`    |
| `read_file_slice_from_paths_stream(base_path, log_paths, &ReadOptions)` | `Result<BoxStream<'static, Result<RecordBatch>>>`    |
| `read_log_blocks(log_path)`                                             | `Result<Vec<LogBlockSummary>>` (one per block, without decoding data records) |
| `read_log_records(log_paths, limit)`                                    | `Result<Vec<RecordBatch>>` (data blocks as written, unmerged, each in its own schema) |
| `is_metadata_table()`                                                   | `bool`                                               |

`new_with_resolved_options` takes `hoodie.read.start.timestamp` and `hoodie.read.end.timestamp` in `hudi_options` as *requested* instant times and does not translate them, while a `Table` read on timeline layout v2 takes them as completion times (§1). No requested-time range is exact for a completion-time window: a commit requested inside the range can complete after the window ends. So for a layout-v2 incremental read, the caller must also filter `_hoodie_commit_time` to the instants the completion-time window admits. `hoodie.read.as.of.timestamp` is rejected; pin a read to an instant by passing its requested time as `hoodie.read.end.timestamp`. Below table version 8, a reader built this way can return rows of a delta commit that never completed, since only the timeline knows which commits completed.

### Changelog reads of caller-planned splits

The caller selects completed instants and the files visible in its window.
Both file-group methods return `hudi_core::cdc::ChangelogBatch`, with Arrow row
images and a parallel array of `Operation` bytes in Flink row-kind order.
Both accept `&ReadOptions` for projection, batch size, and row filtering.

- `read_changelog_stream(&FileSlicePaths, &ReadOptions)` uses the file-group
  merger for base and log files. `FileGroupReader::with_emit_delete(true)` emits
  deletes. Key-only deletes require every configured primary-key field in the
  projection. `hoodie.datasource.merge.type=skip_merge` reads unmerged base rows
  followed by log rows and preserves the stored `_hoodie_operation`. Compaction
  can discard intermediate history. Select exact requested instants with
  `with_incremental_instant_times` when reading successive windows.
- `read_cdc_file_split_stream(instant, &CdcFileSplit, &ReadOptions)` handles
  supplemental CDC (`AsIs`), base-file inserts and deletes, replace commits, and
  changes inferred from an ordinary MOR delta log. The delta merger selects one
  record per key before the reader compares it to the before image. For supplemental CDC, supply
  both image slices for `OP_KEY_ONLY`, or the after slice for `DATA_BEFORE`.
  Supply the physical table schema with `with_data_schema` for log-only image
  slices.

The split contract works for a bounded set of commits or repeated polling.
Use a planner that tracks completion-time windows for timeline layout v2.

### `ReadOptions` builder

`with_filters` and `with_batch_size` validate eagerly and return `Result<Self>`; the others are infallible. Chains intermix with `?` propagation:

```rust
// Snapshot with time-travel
let options = ReadOptions::new()
    .with_query_type(QueryType::Snapshot)
    .with_filters([("city", "=", "san_francisco")])?
    .with_projection(["rider", "city", "ts", "fare"])
    .with_batch_size(4096)?
    .with_as_of_timestamp("20240101000000000")
    .with_hudi_option("hoodie.read.use.read_optimized.mode", "true");

// Incremental
let options = ReadOptions::new()
    .with_query_type(QueryType::Incremental)
    .with_start_timestamp("20240101000000000")
    .with_end_timestamp("20240201000000000");
```

`with_batch_size(0)` errors at the builder (a zero-row batch yields no batches at the parquet stream reader). `with_filters` parses + cardinality-validates upfront; an unrecognized operator or empty `IN` / `NOT IN` value list errors here rather than at read time.

### `TableBuilder`

```rust
use hudi::table::builder::TableBuilder as HudiTableBuilder;

let table = HudiTableBuilder::from_base_uri("/tmp/trips_table")
    .with_hudi_option("hoodie.metadata.enable", "true")
    .with_storage_option("aws_region", "us-west-2")
    .build()
    .await?;
```

Available pairs: `with_hudi_option` / `with_hudi_options`, `with_storage_option` / `with_storage_options`, `with_option` / `with_options` (the generic forms route by key prefix). A read config passed at table construction is kept when its scope is `TableOrRead` (`hoodie.read.file.group.reader.version`, `hoodie.read.use.read_optimized.mode`, `hoodie.read.stream.batch_size`, `hoodie.read.file.slice.read.concurrency`, `hoodie.read.scan.max.memory.size`, `hoodie.read.input.partitions`, `hoodie.merge.use.record.positions`) and dropped when it is `ReadOnly` (`hoodie.read.query.type`, `hoodie.read.as.of.timestamp`, `hoodie.read.start.timestamp`, `hoodie.read.end.timestamp`) — those belong in `ReadOptions` per-call.

`with_object_store(Arc<dyn ObjectStore>)` routes all of the table's reads and writes through a caller-supplied store instead of one built from the storage options. Only the Rust API exposes it.

### Filter, Timeline, FileSlice

| Item                                                                                                          | Notes                                                  |
|---------------------------------------------------------------------------------------------------------------|--------------------------------------------------------|
| `Filter { field, operator, values }`, `Filter::new(...)`, `Filter::negate()`                                  | One column predicate; cardinality-validated.           |
| `from_str_tuples(tuples)`                                                                                     | Parse `(&str, &str, &str)` tuples into `Vec<Filter>`.  |
| `enum ExprOperator { Eq, Ne, Lt, Lte, Gt, Gte, In, NotIn }`                                                   | Comparison operators.                                  |
| `col(name).eq / ne / lt / lte / gt / gte / in_list / not_in_list`                                             | DSL for building filters.                              |
| `Timeline::get_completed_commits(desc)` and `..._deltacommits` / `_replacecommits` / `_clustering_commits`    | Successful instants. `desc` reverses order.            |
| `Timeline::get_latest_commit_time()`                                                                          | Requested time of the latest completed commit.         |
| `Timeline::get_instant_metadata_in_json(&Instant)`                                                            | Commit metadata for one instant.                       |
| `Timeline::get_latest_avro_schema()` / `get_latest_schema()`                                                  | Latest schema (Avro string / Arrow `Schema`).          |
| `FileSlice::file_id()` / `base_instant_time()` / `has_log_file()`                                             | Slice identity / version / MOR-with-deltas flag.       |
| `FileSlice::base_file_relative_path()` / `log_file_relative_path(&LogFile)`                                   | Paths relative to the table base URI.                  |
| `FileSlice::total_size_bytes()`                                                                                | Sum of base + log file on-disk sizes. Missing metadata contributes 0. |
| `FileSlice::from_file_names(partition_path, base_file_name, log_file_names)`                                  | Rebuild a slice from its file names; an empty base file name gives a log-only slice. |

`FileSlice` uses the base file's `num_records` as the record count for the slice. Log file records are not counted separately because they merge into the base file record batch during reads — the base file count represents the materialized output. This applies to both snapshot and incremental stats. `total_size_bytes()` includes log file on-disk sizes since they contribute to I/O cost. A file slice without a base file (log-only group) is readable under file group reader version 2 (the default); having no base file, it contributes no base-file record count and only log sizes to `total_size_bytes()`.

## 5. Python API

All symbols are exported from the top-level `hudi` package.

### `HudiTableBuilder`

```python
from hudi import HudiTableBuilder

table = (
    HudiTableBuilder
    .from_base_uri("/tmp/trips_table")
    .with_hudi_option("hoodie.metadata.enable", "true")
    .with_storage_option("aws_region", "us-west-2")
    .build()
)
```

`with_hudi_option` and `with_option` accept a string key or a `HudiReadConfig` / `HudiTableConfig` enum member. The bulk variants (`with_hudi_options`, `with_options`) currently accept dicts of string keys. Read configs scoped `TableOrRead` are kept at table construction and overridden per read; the `ReadOnly` ones (`hoodie.read.query.type` and the as-of/start/end timestamps) are dropped there — pass them via `HudiReadOptions` per-call instead. See [§2](#2-readoptions).

### `HudiTable`

| Method / property                                                                                  | Returns                                  |
|----------------------------------------------------------------------------------------------------|------------------------------------------|
| `HudiTable(base_uri, options=None)`                                                                | `HudiTable`                              |
| `hudi_options()` / `storage_options()`                                                             | `Dict[str, str]`                         |
| properties: `table_name`, `table_type`, `is_mor`, `timezone`, `base_url`                           | table-level metadata                     |
| `get_schema()` / `get_schema_with_meta_fields()` / `get_partition_schema()`                        | `pyarrow.Schema`                         |
| `get_schema_in_avro_str()` / `get_schema_in_avro_str_with_meta_fields()`                           | `str`                                    |
| `get_timeline()`                                                                                   | `HudiTimeline`                           |
| `get_history(limit=None)`                                                                          | `List[Dict[str, Any]]`, completed commits newest first with their versions |
| `get_file_slices(options=None)`                                                                    | `List[HudiFileSlice]` (dispatches on `options.query_type`) |
| `get_file_groups(partition_path=None)` / `get_file_group(partition_path, file_id)`                 | `List[HudiFileGroup]` / `Optional[HudiFileGroup]` |
| `create_file_group_reader_with_options(read_options=None, extra_storage_overrides=None)` | `HudiFileGroupReader`                    |
| `read(options=None)`                                                                               | `List[pyarrow.RecordBatch]` (dispatches on `query_type`) |
| `read_stream(options=None)`                                                                        | `HudiRecordBatchStream` (errors on `Incremental`); exports `__arrow_c_stream__` with the read schema |
| `get_read_schema(options=None)`                                                                    | `pyarrow.Schema` of the batches a read returns |
| `to_pyarrow_table(options=None)` / `to_pandas(options=None)`                                      | `pyarrow.Table` / `pandas.DataFrame`, with the read schema when no row matches |
| `to_dataset(options=None)`                                                                         | `HudiDataset`: lazy; each scan is a new read, merged on MOR |
| `compute_table_stats(options=None)`                                                                | `Optional[Tuple[int, int]]`; see §7      |

### `HudiFileGroupReader`

| Method                                                                     | Returns                          |
|----------------------------------------------------------------------------|----------------------------------|
| `HudiFileGroupReader(base_uri, options=None)`                              | `HudiFileGroupReader`            |
| `read_file_slice(file_slice, options=None)`                                | `pyarrow.RecordBatch`            |
| `read_file_slice_from_paths(base_path, log_paths, options=None)`           | `pyarrow.RecordBatch` (pass empty log_paths for base-only) |
| `read_file_slice_stream(file_slice, options=None)`                         | `HudiRecordBatchStream`          |
| `read_file_slice_from_paths_stream(base_path, log_paths, options=None)`    | `HudiRecordBatchStream`          |
| property: `is_metadata_table`                                              | `bool`                           |

### `HudiReadOptions`

```python
from hudi import HudiQueryType, HudiReadOptions

# Snapshot with time-travel
options = (
    HudiReadOptions(
        filters=[("city", "=", "san_francisco")],
        projection=["rider", "city", "ts", "fare"],
        hudi_options={"hoodie.read.use.read_optimized.mode": "true"},
    )
    .with_query_type(HudiQueryType.Snapshot)
    .with_batch_size(4096)
    .with_as_of_timestamp("20240101000000000")
)

# Incremental
options = (
    HudiReadOptions()
    .with_query_type(HudiQueryType.Incremental)
    .with_start_timestamp("20240101000000000")
    .with_end_timestamp("20240201000000000")
)
```

All builders return a new `HudiReadOptions` for chaining. Typed accessors
(`query_type()`, `as_of_timestamp()`, `start_timestamp()`, `end_timestamp()`,
`batch_size()`) read back from the bag. Defaults match [§2](#2-readoptions).

`with_batch_size(0)` raises immediately, and `with_filters` parses + cardinality-validates upfront — an unrecognized operator or empty `IN` / `NOT IN` value list raises here rather than at read time. The constructor's `filters` argument has the same eager validation.

### `HudiRecordBatchStream`

A single-use iterator returned by streaming APIs. `for batch in stream:` or `next(stream)`. Each yielded value is a `pyarrow.RecordBatch`.

### `HudiTimeline`, `HudiInstant`, `HudiFileSlice`

| Item                                                                                             | Notes                                                  |
|--------------------------------------------------------------------------------------------------|--------------------------------------------------------|
| `HudiTimeline.get_completed_commits(desc=False)` and `..._deltacommits` / `_replacecommits` / `_clustering_commits` | `List[HudiInstant]`. `desc` reverses order. |
| `HudiTimeline.get_instant_metadata_in_json(instant)`                                             | `str`                                                  |
| `HudiTimeline.get_latest_commit_time()`                                                          | `str`                                                  |
| `HudiTimeline.get_latest_avro_schema()` / `get_latest_schema()`                                  | `str` / `pyarrow.Schema`                               |
| `HudiInstant` properties: `requested_time`, `completion_time`, `action`, `state`, `epoch_millis` | read-only                                              |
| `HudiFileSlice` attributes: `file_id`, `partition_path`, `base_instant_time`, `base_file_name`, `base_file_size`, `base_file_byte_size`, `log_file_names`, `log_file_sizes`, `num_records` | read-only |
| `HudiFileSlice.base_file_relative_path()` / `log_files_relative_paths()`                         | `str` (empty with no base file) / `List[str]`          |
| `HudiFileSlice.total_size_bytes()` / `has_log_files()`                                           | `int` / `bool`                                         |

## 6. Caller expectations

### Snapshot atomicity

A snapshot read is pinned to one completed commit timestamp; mid-read writes are not visible. The timeline is loaded once when `Table` / `HudiTable` is constructed and reused for every subsequent read on that instance. Writes, `compact`, and `await_compaction` through that instance refresh it; commits made by other writers or other instances after construction require building a new instance to observe. When `as_of_timestamp` is unset, "latest commit" means the latest commit in the cached timeline, not in storage at call time.

### Incremental semantics

The range is half-open: (`start_timestamp`, `end_timestamp`]. A record updated multiple times within the range yields its latest in-range state, not the full update history. Records updated only outside the range are not returned.

### MOR streaming fallback

Streaming yields true streaming batches when the slice is base-file-only or `hoodie.read.use.read_optimized.mode = true`. A MOR slice with log files is merged, and what the stream yields depends on which file group reader serves it: version 2, the default, merges a bounded chunk at a time and yields each chunk, while version 1 has no incremental form for its whole-batch sort and dedup, so it collects-and-merges and yields the result as a single batch.

### `batch_size` and `projection`

`batch_size` controls rows per batch for streaming reads (default 1024); eager reads return one merged batch per file slice, which `batch_size` does not split, with the rows in the order a streaming read with the same `batch_size` emits them. Streaming pushes `projection` down to the parquet reader; eager reads project after merging. When `projection` is combined with `filters` on data columns not in `projection`, the read transparently widens to read those columns, then projects back down after the filter mask runs.

### Timestamps

`as_of_timestamp`, `start_timestamp`, and `end_timestamp` accept:

- Hudi timeline format (highest precedence): `yyyyMMddHHmmssSSS` or `yyyyMMddHHmmss`.
- Unix epoch in seconds, milliseconds, microseconds, or nanoseconds.
- RFC 3339 with timezone offset: `2024-03-15T14:25:30Z`, `2024-03-15T14:25:30+00:00`, `2024-03-15T14:25:30.123Z`.

A timezone offset (`Z` or `±HH:MM`) is required for RFC 3339 inputs — naive `T`-separated strings and date-only strings are rejected. Inputs are normalized into `hoodie.table.timeline.timezone`.

### Empty results

A table with no completed commits yields empty `Vec` / `List` for eager reads and `get_file_slices`, and an empty stream for `read_stream` and `get_file_slices_stream`.

`get_read_schema` gives the schema a read's batches carry before any is read: the table's current schema, or for a snapshot as of a timestamp or version the schema of the last commit it includes that has one, with meta fields when the table populates them, narrowed to the projection in its order. It is empty for a table with no commit and no create schema, whatever the projection, as a read of that table returns no batches. Python's `to_pyarrow_table` and the stream export use it, so a read that matches no rows still has its columns. This holds for file group reader version 2, the default; with `hoodie.read.file.group.reader.version=1` a read can return a base file's own columns, which `to_pyarrow_table` and the stream export refuse.

### Errors

- Unknown filter column: schema error before any rows are returned. `Table` paths validate up front; `FileGroupReader` paths validate strictly on the first batch.
- Unparseable filter value (e.g. `"abc"` against `Int64`): schema error at filter evaluation.
- I/O failures (missing files, permission errors, malformed parquet): read errors.

## 7. Stability and out of scope

Reader APIs documented here are the supported public surface as of this release. The `FileGroupReader` direct-paths APIs are still labeled experimental in the README; expect minor signature evolution before they finalize.

`compute_table_stats(options)` returns `(estimated_num_rows, estimated_total_byte_size)` for **snapshot queries only**. The estimates are derived from base file on-disk sizes in the metadata table (MDT), scaled by a compression ratio and average row size sampled from one Parquet footer. Returns `None` when:

- The MDT is not enabled. A fallback to full table file listing is intentionally omitted — scanning every file to compute planning stats would cost as much as the read itself. Tables that want snapshot stats should enable the metadata table.
- The base file format is non-Parquet or footer sampling fails.
- The query type is **incremental**. Commit metadata does not reliably carry base file sizes for all commit types — MOR delta commits record the log file size in `fileSizeInBytes`, not the base file size. A mix of COW/compaction commits (with base file sizes) and delta commits (without) would produce misleading partial stats, so `None` is returned unconditionally for incremental queries.

For I/O cost estimation (on-disk base + log file sizes), use `FileSlice::total_size_bytes()` instead.

`Table` / `HudiTable` stores table configs (`HudiTableConfig`) and those read configs whose scope is `TableOrRead`; a per-read value overrides them. `ReadOnly` read configs — `hoodie.read.query.type` and the as-of/start/end timestamps — are filtered out during construction and flow exclusively through `ReadOptions` / `HudiReadOptions` per-call, so `hudi_options()` on the table never reflects them.

Out of scope for this version: writer APIs, internal architecture (timeline parsing, log-record merging, metadata table layout), the full configuration key glossary (`HudiReadConfig` / `HudiTableConfig` members), and the DataFusion and C++ bindings — separate spec follow-ups.

## Variant columns

COW and MOR reads reconstruct shredded values as Arrow `arrow.parquet.variant` structs and preserve the distinction between SQL null and Variant null.

Pass a `VariantScan` alongside `ReadOptions` in Rust, or register the DataFusion functions to query paths such as `variant_get_int64(v, 'price')`. Missing paths and failed casts return SQL null. MOR predicates evaluate the winning rows.
