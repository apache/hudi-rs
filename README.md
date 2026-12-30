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

<p align="center">
  <a href="https://hudi.apache.org/">
    <img src="https://hudi.apache.org/assets/images/hudi_logo_transparent_1400x600.png" alt="Hudi logo" height="120px">
  </a>
</p>
<p align="center">
  The native Rust implementation of Apache Hudi, with Python and C++ bindings.
  Reads and writes Apache Hudi tables from Python and Rust without a JVM: upserts, deletes,
  time travel and incremental reads, readable by Spark, and by DuckDB through Arrow.
  <br>
  <br>
  <a href="https://github.com/apache/hudi-rs/actions/workflows/ci.yml">
    <img alt="hudi-rs ci" src="https://github.com/apache/hudi-rs/actions/workflows/ci.yml/badge.svg">
  </a>
  <a href="https://codecov.io/github/apache/hudi-rs">
    <img alt="hudi-rs codecov" src="https://codecov.io/github/apache/hudi-rs/graph/badge.svg">
  </a>
  <a href="https://hudi.apache.org/slack">
    <img alt="join hudi slack" src="https://img.shields.io/badge/slack-%23hudi-72eff8?logo=slack&color=48c628">
  </a>
  <a href="https://x.com/apachehudi">
    <img alt="follow hudi x/twitter" src="https://img.shields.io/twitter/follow/apachehudi?label=apachehudi">
  </a>
  <a href="https://www.linkedin.com/company/apache-hudi">
    <img alt="follow hudi linkedin" src="https://img.shields.io/badge/apache%E2%80%93hudi-0077B5?logo=linkedin">
  </a>
</p>

hudi-rs is a native Rust implementation of [Apache Hudi](https://github.com/apache/hudi) with Python and C++
bindings. It creates, writes, and reads Hudi tables from Rust and Python in a single process, with no JVM.

| Source                  | Downloads                   | Installation Command |
|-------------------------|-----------------------------|----------------------|
| [**PyPi.org**][pypi]    | [![][pypi-badge]][pypi]     | `pip install hudi`   |
| [**Crates.io**][crates] | [![][crates-badge]][crates] | `cargo add hudi`     |

[pypi]: https://pypi.org/project/hudi/
[pypi-badge]: https://img.shields.io/pypi/dm/hudi?style=flat-square&color=51AEF3
[crates]: https://crates.io/crates/hudi
[crates-badge]: https://img.shields.io/crates/d/hudi?style=flat-square&color=163669

## Features

| Area              | Supported                                                                                                       |
|-------------------|-----------------------------------------------------------------------------------------------------------------|
| Table types       | Copy-on-Write (COW), Merge-on-Read (MOR)                                                                        |
| Table versions    | Read: 6, 8, 9 (Hudi 0.14 and later). Write: 8, 9 (Hudi 1.0 and later), plus a narrow append path on 6           |
| Queries           | Snapshot, time travel, incremental, read-optimized (MOR), streaming snapshot reads, column filters with pruning |
| Writes            | Create, append, upsert, update, delete (by predicate, key, or key columns), overwrite, dynamic partition overwrite |
| Table services    | Merge-on-read compaction (experimental: on demand, inline, or in the background), rollback of failed writes, timeline archival, savepoints |
| Metadata table    | File listings, column and partition stats, record-level index, kept up to date on every write and compacted as it grows (on by default) |
| Base file formats | Parquet (read and write), Lance (read, `lance` feature), HFile (metadata table)                                 |
| Variant columns   | Read, shredded or not, and append and upsert on version 9 tables; see the [reader spec](docs/reader-spec.md#variant-columns) and [writer spec](docs/writer-spec.md#variant-writes) |
| Storage           | Local file system, Amazon S3, Azure Blob Storage, Google Cloud Storage                                          |
| APIs              | Rust and Python (read and write); C++ and a C ABI (`hudi-ffi`) for file-slice reads                              |
| Query engines     | [Apache DataFusion](#apache-datafusion) (`datafusion` feature in Rust, included in Python); see [Other Integrations](#other-integrations) |

## Quick start

Create a table, upsert and delete rows, then read what changed after the first commit.

### Python

```python
import tempfile

import pyarrow as pa
from hudi import HudiQueryType, HudiReadOptions, HudiTable

def docs(ids, version):
    return pa.table({
        "doc_id": ids,
        "title": [f"{d} v{version}" for d in ids],
        "version": pa.array([version] * len(ids), pa.int64()),
    })

table = HudiTable.create(f"{tempfile.mkdtemp()}/docs", record_key="doc_id", ordering_fields="version")
first = table.append(docs(["doc1", "doc2", "doc3"], version=1))

result = table.upsert(docs(["doc2", "doc4"], version=2))
print(result.num_updates, result.num_inserts)  # 1 1

table.delete("doc_id = 'doc3'")

# Commits that completed after the first one.
changed = table.to_pyarrow_table(
    HudiReadOptions()
    .with_query_type(HudiQueryType.Incremental)
    .with_start_timestamp(first.completion_time)
)
print(sorted(changed.column("doc_id").to_pylist()))  # ['doc2', 'doc4']

snapshot = table.to_pyarrow_table()
print(sorted(snapshot.column("doc_id").to_pylist()))  # ['doc1', 'doc2', 'doc4']
```

### Rust

```shell
cargo add hudi
cargo add arrow@59
cargo add tokio@1 --features macros,rt-multi-thread
```

```rust
use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use hudi::error::Result;
use hudi::table::{QueryType, ReadOptions, Table};

fn docs(ids: &[&str], version: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("doc_id", DataType::Utf8, false),
        Field::new("title", DataType::Utf8, false),
        Field::new("version", DataType::Int64, false),
    ]));
    let titles: Vec<String> = ids.iter().map(|d| format!("{d} v{version}")).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(ids.to_vec())),
            Arc::new(StringArray::from(titles)),
            Arc::new(Int64Array::from(vec![version; ids.len()])),
        ],
    )
    .unwrap()
}

#[tokio::main]
async fn main() -> Result<()> {
    let base_uri = std::env::temp_dir().join(format!("docs_{}", std::process::id()));
    let mut table = Table::create(base_uri.to_str().unwrap())
        .with_table_name("docs")
        .with_record_key_fields(["doc_id"])
        .with_ordering_fields(["version"])
        .create()
        .await?;
    let first = table.append([docs(&["doc1", "doc2", "doc3"], 1)]).await?;

    let result = table.upsert([docs(&["doc2", "doc4"], 2)]).await?;
    println!("{} {}", result.num_updates, result.num_inserts); // 1 1

    table.delete("doc_id = 'doc3'").await?;

    // Commits that completed after the first one.
    let options = ReadOptions::new()
        .with_query_type(QueryType::Incremental)
        .with_start_timestamp(first.completion_time.unwrap());
    let changed = table.read(&options).await?;
    let snapshot = table.read(&ReadOptions::new()).await?;
    let num_rows = |batches: &[RecordBatch]| batches.iter().map(|b| b.num_rows()).sum::<usize>();
    println!("{} {}", num_rows(&changed), num_rows(&snapshot)); // 2 3
    Ok(())
}
```

See [Writing Tables](#writing-tables) for the full write API, and
[`crates/core/examples/table_writes.rs`](crates/core/examples/table_writes.rs)
(`cargo run -p hudi-core --example table_writes`) for a runnable Rust tour of it. The
[Python/Rust quick start guide](https://hudi.apache.org/docs/python-rust-quick-start-guide) on the
Hudi website goes further, with DuckDB, Polars, and DataFusion queries. API references are listed
under [Documentation](#documentation).

## Requirements

- Python 3.10 or later. Wheels are published to PyPI.
- Rust 1.95.0 or later.
- The `hudi` crate carries three features: `datafusion` (off by default, see
  [Apache DataFusion](#apache-datafusion)), `spill-rocksdb` (on by default), the merge map's
  on-disk tier, which a merge-on-read merge spills to when a file group's log records exceed
  `hoodie.memory.merge.max.size`, and `lance` (on by default), the Lance base file reader.
  RocksDB is built from source with `bindgen`, so it needs `libclang` and a C++ toolchain;
  `default-features = false` drops it, and a merge that would have spilled then fails instead.
  Lance needs `protoc`; without the feature, reading a Lance base file fails with an error naming
  it. A direct `hudi-core` dependency has `lance` off by default and must enable it to read Lance.

## Documentation

- Quick start: the [Python and Rust quick start guide](https://hudi.apache.org/docs/python-rust-quick-start-guide)
  on the Hudi website, and the shorter [quick start above](https://github.com/apache/hudi-rs#quick-start).
- Python user guide, one page per task (create, write, merge by key, update and delete, read,
  time travel, incremental reads, maintenance): [`docs/python`](https://github.com/apache/hudi-rs/blob/main/docs/python/README.md).
- Rust API reference: [docs.rs/hudi](https://docs.rs/hudi) (the `hudi` crate re-exports
  [`hudi-core`](https://docs.rs/hudi-core) and, with the `datafusion` feature,
  [`hudi-datafusion`](https://docs.rs/hudi-datafusion)).
- Python API reference: the package ships type stubs with docstrings
  ([`python/hudi/_internal.pyi`](https://github.com/apache/hudi-rs/blob/main/python/hudi/_internal.pyi)), which IDEs and
  type checkers read.
- Runnable Rust example: [`crates/core/examples/table_writes.rs`](https://github.com/apache/hudi-rs/blob/main/crates/core/examples/table_writes.rs).
- Reader semantics (read options, filters, guarantees): [`docs/reader-spec.md`](https://github.com/apache/hudi-rs/blob/main/docs/reader-spec.md).
- Writer design: [`docs/writer-design.md`](https://github.com/apache/hudi-rs/blob/main/docs/writer-design.md).
- Writer spec: [`docs/writer-spec.md`](https://github.com/apache/hudi-rs/blob/main/docs/writer-spec.md).
- Packages: [PyPI](https://pypi.org/project/hudi/) and [crates.io](https://crates.io/crates/hudi).
  Source: [github.com/apache/hudi-rs](https://github.com/apache/hudi-rs). Contributing: [`CONTRIBUTING.md`](https://github.com/apache/hudi-rs/blob/main/CONTRIBUTING.md).
- Hudi concepts (timeline, table types, query types): [hudi.apache.org/docs/overview](https://hudi.apache.org/docs/overview).

## Reading Tables

> [!NOTE]
> These examples expect a Hudi table exists at `/tmp/trips_table`, created using
> the [quick start guide](https://hudi.apache.org/docs/quick-start-guide).

For the full reader API reference (`ReadOptions`, filter expressions, behavioral guarantees), see [docs/reader-spec.md](docs/reader-spec.md).

### Snapshot Query

Snapshot query reads the latest version of the data from the table. The table API also accepts column filters that drive partition + file pruning and row-level filtering.

#### Python

```python
from hudi import HudiReadOptions, HudiTableBuilder

hudi_table = HudiTableBuilder.from_base_uri("/tmp/trips_table").build()
options = HudiReadOptions(filters=[("city", "=", "san_francisco")])

# A pyarrow.Table, with the read's columns even when no row matches; or to_pandas().
arrow_table = hudi_table.to_pyarrow_table(options)
result = arrow_table.select(["rider", "city", "ts", "fare"])
print(result)
```

`to_dataset(options)` returns a lazy `HudiDataset` that each query reads anew, merged on
merge-on-read tables. It is not a `pyarrow.dataset.Dataset`, but it has that class's scanning
methods and an Arrow C stream, which Polars `scan_pyarrow_dataset` and DuckDB scan (pyarrow 15
or later):

```python
import duckdb
import polars as pl

trips = hudi_table.to_dataset(options)
print(pl.scan_pyarrow_dataset(trips).filter(pl.col("fare") > 20).select("rider").collect())
print(duckdb.sql("select rider, fare from trips where fare > 20").fetchall())
```

#### Rust

```rust
use hudi::error::Result;
use hudi::table::ReadOptions;
use hudi::table::builder::TableBuilder as HudiTableBuilder;
use arrow::compute::concat_batches;

#[tokio::main]
async fn main() -> Result<()> {
    let hudi_table = HudiTableBuilder::from_base_uri("/tmp/trips_table").build().await?;
    let options = ReadOptions::new().with_filters([("city", "=", "san_francisco")])?;
    let batches = hudi_table.read(&options).await?;
    let batch = concat_batches(&batches[0].schema(), &batches)?;
    let columns = vec!["rider", "city", "ts", "fare"];
    for col_name in columns {
        let idx = batch.schema().index_of(col_name).unwrap();
        println!("{col_name}: {:?}", batch.column(idx));
    }
    Ok(())
}
```

To run read-optimized (RO) query on Merge-on-Read (MOR) tables, set `hoodie.read.use.read_optimized.mode` in `ReadOptions`.

#### Python

```python
from hudi import HudiReadOptions

batches = hudi_table.read(
    HudiReadOptions(hudi_options={"hoodie.read.use.read_optimized.mode": "true"})
)
```

#### Rust

```rust
let options = ReadOptions::new()
    .with_hudi_option("hoodie.read.use.read_optimized.mode", "true");
let batches = hudi_table.read(&options).await?;
```

### Time-Travel Query

Time-travel query reads the data at a specific timestamp from the table. The table API also accepts column filters that drive partition + file pruning and row-level filtering.

#### Python

```python
batches = hudi_table.read(
    HudiReadOptions(filters=[("city", "=", "san_francisco")])
    .with_as_of_timestamp("20241231123456789")
)

# Each completed commit, newest first, with its version and row counts.
for entry in hudi_table.get_history(limit=5):
    print(entry["version"], entry["requested_time"], entry["operation_type"], entry["num_writes"])

# The table after its first commit.
first = hudi_table.read(HudiReadOptions().with_as_of_version(0))
```

A version counts the table's completed commits from 0, compactions and clustering included.
From table version 8 commits are numbered in the order they completed, so a version keeps its
number and its rows until the table is restored, its latest commit is rolled back, or it is
archived. Table version 6 records no completion times, so its commits are numbered in requested
order, and commits requested after a still-pending one get no version until it completes. A
table whose old commits were archived (by default once it has more than 30) cannot count them,
and is read as of a timestamp instead.

#### Rust

```rust
let options = ReadOptions::new()
    .with_as_of_timestamp("20241231123456789")
    .with_filters([("city", "=", "san_francisco")])?;
let batches = hudi_table.read(&options).await?;
```

<details>
<summary>Supported timestamp formats</summary>

The supported formats for the timestamp argument are:
- Hudi Timeline format (highest matching precedence): `yyyyMMddHHmmssSSS` or `yyyyMMddHHmmss`.
- Unix epoch time in seconds, milliseconds, microseconds, or nanoseconds.
- RFC 3339 / ISO 8601 with timezone offset, including:
  - `yyyy-MM-dd'T'HH:mm:ss.SSS+00:00`
  - `yyyy-MM-dd'T'HH:mm:ss.SSSZ`
  - `yyyy-MM-dd'T'HH:mm:ss+00:00`
  - `yyyy-MM-dd'T'HH:mm:ssZ`

Timestamp strings without a timezone offset (for example `yyyy-MM-dd'T'HH:mm:ss`) and date-only strings (for example `yyyy-MM-dd`) are not accepted.
</details>

### Incremental Query

Incremental query reads the changed data from the table for a given time range, half-open
`(start, end]`. On table version 8 and later (timeline layout v2) the bounds are commit
completion times, so start from a write result's `completion_time`; on older tables they are
requested times. The end defaults to everything committed so far.

#### Python

```python
from hudi import HudiQueryType

# read the records between t1 (exclusive) and t2 (inclusive)
batches = hudi_table.read(
    HudiReadOptions()
    .with_query_type(HudiQueryType.Incremental)
    .with_start_timestamp(t1)
    .with_end_timestamp(t2)
)

# read the records after t1 (end defaults to everything committed so far)
batches = hudi_table.read(
    HudiReadOptions()
    .with_query_type(HudiQueryType.Incremental)
    .with_start_timestamp(t1)
)

# with column filters applied to the changed records
batches = hudi_table.read(
    HudiReadOptions(filters=[("city", "=", "san_francisco")])
    .with_query_type(HudiQueryType.Incremental)
    .with_start_timestamp(t1)
    .with_end_timestamp(t2)
)
```

#### Rust

```rust
use hudi::table::QueryType;

// read the records between t1 (exclusive) and t2 (inclusive)
let options = ReadOptions::new()
    .with_query_type(QueryType::Incremental)
    .with_start_timestamp(t1)
    .with_end_timestamp(t2);
let batches = hudi_table.read(&options).await?;

// read the records after t1 (end defaults to everything committed so far)
let options = ReadOptions::new()
    .with_query_type(QueryType::Incremental)
    .with_start_timestamp(t1);
let batches = hudi_table.read(&options).await?;

// with column filters applied to the changed records
let options = ReadOptions::new()
    .with_query_type(QueryType::Incremental)
    .with_start_timestamp(t1)
    .with_end_timestamp(t2)
    .with_filters([("city", "=", "san_francisco")])?;
let batches = hudi_table.read(&options).await?;
```

*Incremental queries support the same timestamp formats as time-travel queries.*

### Streaming Read

Streaming reads yield `RecordBatch`es one at a time without loading the full result into memory.
The same `ReadOptions` knobs apply, plus `batch_size` and `projection`.

#### Python

```python
options = (
    HudiReadOptions(
        filters=[("city", "=", "san_francisco")],
        projection=["rider", "city", "ts", "fare"],
    )
    .with_batch_size(4096)
)
for batch in hudi_table.read_stream(options):
    print(batch.num_rows)
```

#### Rust

```rust
use futures::StreamExt;

let options = ReadOptions::new()
    .with_filters([("city", "=", "san_francisco")])?
    .with_projection(["rider", "city", "ts", "fare"])
    .with_batch_size(4096)?;
let mut stream = hudi_table.read_stream(&options).await?;
while let Some(batch) = stream.next().await {
    let batch = batch?;
    println!("{}", batch.num_rows());
}
```

### File Group Reading (Experimental)

File group reading allows you to read data from a specific file slice. This is useful when integrating with query
engines, where the plan provides file paths.

#### Python

```python
from hudi import HudiFileGroupReader

reader = HudiFileGroupReader("/table/base/path")

# Returns a PyArrow RecordBatch
record_batch = reader.read_file_slice_from_paths("relative/path.parquet", [])
```

#### Rust

```rust,ignore
use hudi::config::util::empty_options;
use hudi::file_group::reader::FileGroupReader;
use hudi::table::ReadOptions;

// Inside an async context
let reader = FileGroupReader::new_with_options("/table/base/path", empty_options()).await?;

// Returns an Arrow RecordBatch
let record_batch = reader
    .read_file_slice_from_paths(
        "relative/path.parquet",
        Vec::<&str>::new(),
        &ReadOptions::new(),
    )
    .await?;
```

#### C++

```cpp
#include "cxx.h"
#include "src/lib.rs.h"
#include "arrow/c/abi.h"

// Functions may throw rust::Error on failure
auto reader = new_file_group_reader_with_options("/table/base/path", {});

// Returns an ArrowArrayStream pointer
std::vector<std::string> log_file_paths{};
ArrowArrayStream* stream_ptr = reader->read_file_slice_from_paths("relative/path.parquet", log_file_paths);
```

## Writing Tables

hudi-rs includes a native, single-node write path that is storage-compatible
with the Apache Hudi Spark writer: Spark reads tables written here and runs
its table services on them (compaction, clustering, cleaning), and hudi-rs reads
and writes tables Spark wrote.
Writes target COPY_ON_WRITE and MERGE_ON_READ tables at table version 9
(Hudi 1.1.x; version 8 via `with_table_version(8)`), and maintain the
metadata table (file listings, column/partition stats, record-level index) on
every commit. See [docs/writer-design.md](docs/writer-design.md) for the full
design.

Python exposes the same write APIs on `HudiTable`, accepting PyArrow tables,
record batches and readers, or any object implementing the Arrow PyCapsule
stream interface (`__arrow_c_stream__`, e.g. polars and pandas >= 2.2
DataFrames). Each write returns a `HudiWriteResult`. The C++ binding exposes
the read APIs only.

### Create a Table

#### Python

```python
from hudi import HudiTable

table = HudiTable.create(
    "/tmp/trips_table",
    record_key="uuid",
    partition_by="city",
    ordering_fields="ts",     # event-time ordering
    table_type="cow",         # or "mor"
)
```

#### Rust

```rust
use hudi::table::Table;
use hudi::config::table::TableTypeValue;

let mut table = Table::create("/tmp/trips_table")
    .with_table_name("trips")
    .with_table_type(TableTypeValue::MergeOnRead)   // or CopyOnWrite
    .with_record_key_fields(["uuid"])
    .with_partition_fields(["city"])
    .with_ordering_fields(["ts"])                   // event-time ordering
    .create()
    .await?;
```

### Append

`append` behaves like Hudi's bulk insert: it writes new file groups without
an index lookup, splitting input into files bounded by
`hoodie.parquet.max.file.size`. On tables below version 8 it takes a narrow
path: unpartitioned append-only tables with `hoodie.populate.meta.fields=false`
and no metadata table, one base file per call.

#### Python

```python
import pyarrow as pa

# `table` is the HudiTable created above; the input is plain Arrow data.
batch = pa.record_batch(
    {"uuid": ["a", "b"], "city": ["san_francisco"] * 2, "ts": [1, 1], "fare": [30.0, 45.0]}
)
table.append(batch)
```

#### Rust

```rust
use arrow::array::RecordBatch;

let batch: RecordBatch = todo!("columns: uuid, city, ts, fare, ...");
table.append([batch]).await?;
```

### Upsert

`upsert` tags incoming records against the table's index (the record-level
index when enabled, otherwise a scan of the base files' keys): existing keys
update their file group in place (a rewritten base file on COW, a log file on
MOR). On COW, new keys fill existing small files first and then form new file
groups; on MOR, they always form new file groups.

#### Python

```python
result = table.upsert(batch)
print(f"requested_time={result.requested_time} updates={result.num_updates} inserts={result.num_inserts}")

# Partial upsert (copy-on-write only): matched rows take only these columns from the input.
table.upsert(batch, update_columns=["fare"])
```

#### Rust

```rust
let result = table.upsert([batch]).await?;
println!(
    "requested_time={} updates={} inserts={}",
    result.requested_time.as_deref().unwrap_or("none"),
    result.num_updates,
    result.num_inserts
);
```

### Update and Delete

A write whose filter or keys match nothing succeeds without creating a commit
and reports zero rows.

#### Python

```python
# SQL-style update: each value must fit its column's type exactly.
table.update("city = 'san_francisco'", {"fare": 99.0})

# Three ways to delete the row with key "a"; each call below is an alternative.
# By predicate (single comparison, or IN for multiple keys).
table.delete("uuid IN ('a')")

# By key, optionally with the partition path.
table.delete_keys([("a", "city=san_francisco")])

# By the key columns of Arrow data; with the partition column present, each key
# is deleted in its row's partition.
table.delete_records(pa.table({"uuid": ["a"], "city": ["san_francisco"]}))
```

#### Rust

```rust
use hudi::table::HoodieKey;

// SQL-style update: set columns from a one-row batch on matching rows.
table.update("city = 'san_francisco'", updates_batch).await?;

// Delete by predicate (single comparison, or IN for multiple keys).
table.delete("uuid = 'e96c4396-3fad-413a-a942-4cb36106d721'").await?;
table.delete("uuid IN ('a', 'b')").await?;

// Delete by key.
table.delete_keys([HoodieKey {
    record_key: "a".to_string(),
    partition_path: "city=san_francisco".to_string(),
}]).await?;
// Or delete by the key columns of record batches, e.g. a batch of `uuid` and `city`.
table.delete_records([keys_batch]).await?;
```

### Overwrite

#### Python

```python
# INSERT_OVERWRITE_TABLE: replace all file groups.
table.overwrite(batch)

# INSERT_OVERWRITE: replace only the partitions present in the input.
table.dynamic_partition_overwrite(batch)
```

#### Rust

```rust
// INSERT_OVERWRITE_TABLE: replace all file groups.
table.overwrite([batch]).await?;

// INSERT_OVERWRITE: replace only the partitions present in the input.
table.dynamic_partition_overwrite([batch]).await?;
```

### Compaction (Experimental)

On a merge-on-read table, upserts, updates, and deletes land in log files. `compact` folds
them into new base files: every file group whose latest file slice has log files gets a new
base file of its merged rows, under one compaction commit. Rows keep their commit time, so
incremental reads see no new rows from a compaction. When no file group has log files,
nothing is written. A copy-on-write table has nothing to compact and returns an error.

Compaction can also run after delta commits once the number since the latest compaction
reaches `hoodie.compact.inline.max.delta.commits` (default 5): in the write call with
`hoodie.compact.inline=true`, or on a background task with
`hoodie.datasource.compaction.async.enable=true`, which `await_compaction` waits for. Both
are off by default. The metadata table compacts itself as commits accumulate.

#### Python

```python
mor = HudiTable.create(
    "/tmp/trips_mor",
    record_key="uuid",
    table_type="mor",
    # Optional: also compact in the write call every 5 delta commits.
    hudi_options={"hoodie.compact.inline": "true"},
)
mor.append(batch)
mor.upsert(batch)  # updates go to log files

result = mor.compact()
print(result.num_file_groups, result.num_log_files, result.num_writes)
```

#### Rust

```rust
let mut mor = Table::create("/tmp/trips_mor")
    .with_table_name("trips")
    .with_table_type(TableTypeValue::MergeOnRead)
    .with_record_key_fields(["uuid"])
    // Optional: also compact in the write call every 5 delta commits.
    .with_option("hoodie.compact.inline", "true")
    .create()
    .await?;
mor.append([batch.clone()]).await?;
mor.upsert([batch]).await?; // updates go to log files

let result = mor.compact().await?;
println!("{} {} {}", result.num_file_groups, result.num_log_files, result.num_writes);
```

### Savepoints

A savepoint pins the files of one completed commit, so that Spark's cleaner keeps them and
Spark's `CALL rollback_to_savepoint` can restore the table to that commit. It is written as
Java Hudi writes it, on table versions 8 and 9. Read the
[maintenance guide](https://github.com/apache/hudi-rs/blob/main/docs/python/maintenance.md#savepoints)
for its limits and before restoring to one.

```python
savepoint = table.create_savepoint(user="etl", comments="before backfill")  # latest commit
table.savepoints()  # completed savepoints as of this handle's timeline, whichever engine made them
table.delete_savepoint(savepoint.requested_time)
```

```rust
use hudi::table::SavepointOptions;

let savepoint = table.create_savepoint(SavepointOptions::default()).await?;
table.delete_savepoint(&savepoint.requested_time).await?;
```

### Behavior Notes

- Every write runs as a full Hudi transaction: instants are requested and
  completed with completion times, marker files enable automatic rollback of
  crashed writes, and the timeline is archived into the LSM history once it
  grows past `hoodie.keep.max.commits` and, with a metadata table, a compaction
  of that table covers the oldest commits.
- Writes update all metadata table partitions in the same transaction, so
  Spark readers with `hoodie.metadata.enable=true` see consistent listings
  and stats.
- Write parallelism is configurable with `hoodie.write.task.parallelism`
  (default `2 × cores`), passed via `with_option`.

## Query Engine Integration

Hudi-rs provides APIs to support integration with query engines. The sections below highlight some commonly used APIs.

### Table API

Create a Hudi table instance using its constructor or the `TableBuilder` API.

All read APIs accept a `ReadOptions` (Rust) / `HudiReadOptions` (Python) value. It stores four fields (`filters`, `projection`, `as_of_version` and `hudi_options`) and exposes chainable `with_*` builders for the rest. The available knobs:

- `query_type` (`with_query_type`) — `Snapshot` (default) or `Incremental`. Drives dispatch in `read`, `read_stream`, `get_file_slices`, and `get_file_slices_stream`.
- `filters` — column filters as `(field, op, value)` tuples. The field can be any column (partition or data). Used for partition pruning, file-level stats pruning (copy-on-write and read-optimized reads), file-group selection through the record-level index for `=`/`IN` filters on the record key, or through a secondary index for those on its string column if `hoodie.read.use.secondary.index` is set (latest snapshot, not read-optimized), predicate pushdown into the parquet reader, and row-level filtering.
- `projection` — columns to return. Streaming pushes the projection down to the parquet reader; eager reads project after merging.
- `batch_size` (`with_batch_size`) — rows per batch (streaming only; eager reads return one batch per file slice).
- `as_of_timestamp` (`with_as_of_timestamp`) — snapshot/time-travel timestamp (defaults to latest commit).
- `as_of_version` (`with_as_of_version`): the snapshot/time-travel version, the table after its `n`-th completed commit, numbered as `get_history` numbers them.
- `start_timestamp` / `end_timestamp` (`with_start_timestamp` / `with_end_timestamp`) — incremental range, bounding completion times on table version 8 and later (defaults to the first commit…everything committed so far). Once commits are archived, a window with no start, or one that starts before the active timeline, fails; [read a snapshot first](https://github.com/apache/hudi-rs/blob/main/docs/python/incremental-reads.md#read-the-whole-table-then-follow-changes).
- `hudi_options` — Hudi configs for this read (e.g. `hoodie.read.use.read_optimized.mode`). A config that selects *which* read to perform — `hoodie.read.query.type` and the as-of/start/end timestamps — is per-read only and is dropped when set on the table. The rest describe *how* to read: set them on the table and override them here. See [Read configs](#read-configs).

| Stage           | API                                                              | Description                                                                                              |
|-----------------|------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------|
| Query planning  | `get_file_slices(options)`                                       | Get the file slices the read targets, dispatched on `options.query_type`. To bucket for parallel reads, call `hudi::util::collection::split_into_chunks` on the result. |
|                 | `get_file_slices_stream(options)` (Rust)                         | Stream targeted file slices as partition planning completes. Global order is unspecified. Storage-backed snapshots find all partitions first, as `get_file_slices` does, then stream slices with bounded in-flight partition listings. Metadata-enabled plans, plans as of a version and the incremental touched-file-group lookup are materialized eagerly. |
|                 | `compute_table_stats(options)`                                   | Estimated `(num_rows, byte_size)` for scan planning, derived from the metadata table. Snapshot only. Returns `None` for incremental queries, and whenever the estimate cannot be computed (no metadata table, non-Parquet base files, footer sampling failure). |
| Query execution | `create_file_group_reader_with_options(read_options, extra_storage_overrides)` | Create a file group reader with the table's configs. In Python both args are optional; in Rust `read_options` is an `Option` and `extra_storage_overrides` takes a (possibly empty) iterator. Timestamps are resolved automatically (e.g. `AsOfTimestamp` → `EndTimestamp`), so callers can pass the same options used for `get_file_slices`. |
|                 | `read(options)` / `read_stream(options)`                         | Record-read APIs. Dispatch on `options.query_type`. `read_stream` errors on `Incremental` for now. Per-slice streaming lives on `FileGroupReader`. |

### Read configs

Read configs reach a read either through `ReadOptions` / `HudiReadOptions` or, for those scoped
`table or read`, through the table (`TableBuilder`, `hoodie.properties`, `hudi-defaults.conf`), where
a per-read value wins. A `per read` config set on the table is dropped: baked in there, it would
silently redirect every later read.

| Config                                                          | Default       | Scope         | Notes                                                                                                                    |
|-----------------------------------------------------------------|---------------|---------------|--------------------------------------------------------------------------------------------------------------------------|
| `hoodie.read.query.type`                                        | `snapshot`    | per read      | `snapshot` or `incremental`.                                                                                             |
| `hoodie.read.as.of.timestamp`                                   | latest commit | per read      | Snapshot time-travel point.                                                                                              |
| `hoodie.read.start.timestamp` / `hoodie.read.end.timestamp`     | earliest / latest | per read  | Incremental window, half-open `(start, end]`; completion times on table version 8 and later, requested times before. A start before the active timeline fails once commits are archived. |
| `hoodie.read.file.group.reader.version`                         | `2`           | table or read | Which file group reader merges a slice. Version 2 is the default; a read it cannot serve falls back to version 1. On MOR tables, version 1 is refused by compaction, by updates with a filter, and by deletes whose filter is not looked up by record key, such as one on another column. |
| `hoodie.read.use.read_optimized.mode`                           | `false`       | table or read | Read base files only, skipping the log files, on MOR tables.                                                             |
| `hoodie.read.stream.batch_size`                                 | `1024`        | table or read | Rows per batch for streaming reads.                                                                                      |
| `hoodie.read.file.slice.read.concurrency`                       | `4`           | table or read | File slices read concurrently per DataFusion partition; a `Table` read defaults to the available cores.                  |
| `hoodie.read.scan.max.memory.size`                              | unset         | table or read | Total bytes a whole scan may use for concurrent slice reads; when set, the concurrency is derived from it. Reaching the limit lowers throughput, it never fails the read. |
| `hoodie.read.input.partitions`                                  | `0`           | table or read | How many partitions the DataFusion table provider buckets the file slices into. `0` defers to DataFusion's `target_partitions`. On the parquet-source path (copy-on-write, read-optimized merge-on-read) DataFusion may split a bucket further once it exceeds `datafusion.optimizer.repartition_file_min_size`, unless `datafusion.optimizer.repartition_file_scans` is off. |
| `hoodie.merge.use.record.positions`                             | `false`       | table or read | Match a log record to the base row it updates by position rather than by record key. Honored by reader version 2 only; a log block written without positions is merged by key regardless. |
| `hoodie.read.use.secondary.index`                               | `false`       | table or read | **Experimental.** Skip file groups with the table's secondary indexes. The record index keeps one location per record key, so for a key that was inserted more than once, the read may find only its rows in one file group. As with Spark's data skipping, the read misses rows the index does not lead to: see [File-group selection](docs/reader-spec.md#3-filter-expressions) for details. |
| `hoodie.metadata.enable`                                        | unset         | table or read | `false` makes a read list storage instead of using the metadata table and its indexes, for example when that table is stale. Writes still update it. |

A table whose `hoodie.record.merge.mode` is `CUSTOM` needs a merger for its payload class. When
neither reader has one, the read fails rather than returning wrong rows; set
`hoodie.read.file.group.reader.version=1` to read it the way it was read before, unless its base
files are HFile, which version 1 cannot read.

Base files are read from Parquet, Lance (`hoodie.table.base.file.format=lance`, with the `lance`
feature), and HFile (metadata tables only).

### File Group API

Create a Hudi file group reader instance using its constructor or the Hudi table API `create_file_group_reader_with_options()`.

| Stage           | API                                     | Description                                                                                                                                                                        |
|-----------------|-----------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Query execution | `read_file_slice()`                     | Read records from a given file slice; based on the configs, read records from only base file, or from base file and log files, and merge records based on the configured strategy. |
|                 | `read_file_slice_from_paths()`          | Read records from an explicit base file path and a list of log file paths. Pass an empty log path list to read just the base file.                                                 |
|                 | `read_file_slice_stream()`              | Streaming version of `read_file_slice()`. A base-file-only or read-optimized slice streams straight from the base file. A MOR slice with log files streams merged chunks under file group reader version 2 (the default), and collapses to a single merged batch under version 1, whose merge has no incremental form. |
|                 | `read_file_slice_from_paths_stream()`   | Streaming version of `read_file_slice_from_paths()`.                                                                                                                               |
| Inspection      | `read_log_blocks()`                     | Describe the blocks of one log file in file order, corrupt and rollback blocks included, without decoding their records.                                                          |
|                 | `read_log_records()`                    | Read the records stored in log files as written, without merging them, up to an optional limit.                                                                                  |


### Apache DataFusion

Enabling the `hudi` crate with `datafusion` feature will provide a [DataFusion](https://datafusion.apache.org/)
extension to query Hudi tables. Its table provider also runs `INSERT INTO` and `INSERT OVERWRITE`;
name the data columns (`INSERT INTO t (id, city) VALUES ...`), since the writer assigns the
`_hoodie_*` meta columns.

Each hudi-rs release targets one DataFusion major, and with it one arrow major. The Rust `hudi`
crate's `TableProvider` and the Python `hudi[datafusion]` extra both have to match the DataFusion
version of the application they plug into, so pick the hudi-rs release that pairs with yours.
Readers that take Arrow data out through the C data interface (Python `read()`, the C++ and JVM
bindings) are not tied to these versions. The `hudi[datafusion]` extra first shipped in 0.5.

| hudi-rs | DataFusion | arrow | Python `datafusion` package |
|---------|------------|-------|-----------------------------|
| 0.7 | 55 | 59 | `>=55.0.0,<56` |
| 0.6 | 55 | 59 | `>=55.0.0,<56` |
| 0.5 | 54 | 58 | `>=54.0.0,<55` |
| 0.4 | 46 | 54 | not available |
| 0.3 | 43 | 53 | not available |

The table provider reads string and binary columns as `Utf8View` / `BinaryView` by default,
following `datafusion.execution.parquet.schema_force_view_types`. Code that downcasts these
columns to `StringArray` or `BinaryArray` should set that option to `false` (as a session `SET`
or a `CREATE EXTERNAL TABLE` option for `HudiTableFactory`, or through `new_with_options` for a
provider built directly, which does not see a session-level `SET`) or handle both array types.

<details>
<summary>Add crate hudi with datafusion feature to your application to query a Hudi table.</summary>

```shell
cargo new my_project --bin && cd my_project
cargo add tokio@1 datafusion@55  # the DataFusion major that pairs with the hudi release, see the table above
cargo add hudi --features datafusion
```

Update `src/main.rs` with the code snippet below then `cargo run`.

</details>

<details>
<summary>Add python hudi with datafusion feature to your application to query a Hudi table.</summary>

```shell
pip install hudi[datafusion]
```
</details>

#### Rust
```rust
use std::sync::Arc;

use datafusion::error::Result;
use datafusion::prelude::{DataFrame, SessionContext};
use hudi::HudiDataSource;

#[tokio::main]
async fn main() -> Result<()> {
    let ctx = SessionContext::new();
    let hudi = HudiDataSource::new_with_options(
        "/tmp/trips_table",
        [("hoodie.read.input.partitions", "5")]).await?;
    ctx.register_table("trips_table", Arc::new(hudi))?;
    let df: DataFrame = ctx.sql("SELECT * from trips_table where city = 'san_francisco'").await?;
    df.show().await?;
    Ok(())
}
```

#### Python
```python
from datafusion import SessionContext
from hudi import HudiDataFusionDataSource

table = HudiDataFusionDataSource(
    "/tmp/trips_table", [("hoodie.read.input.partitions", "5")]
)
ctx = SessionContext()
ctx.register_table("trips", table)
ctx.sql("SELECT max(fare), city from trips group by city order by 1 desc").show()
```

### Other Integrations

Hudi is also integrated with

- [Daft](https://docs.daft.ai/en/stable/connectors/hudi/)
- [Ray](https://docs.ray.io/en/latest/data/api/doc/ray.data.read_hudi.html#ray.data.read_hudi)

### Work with cloud storage

Ensure cloud storage credentials are set properly as environment variables, e.g., `AWS_*`, `AZURE_*`, or `GOOGLE_*`.
Relevant storage environment variables will then be picked up. The target table's base uri with schemes such
as `s3://`, `az://`, or `gs://` will be processed accordingly.

Alternatively, you can pass the storage configuration as options via Table APIs.

#### Python

```python
from hudi import HudiTableBuilder

hudi_table = (
    HudiTableBuilder
    .from_base_uri("s3://bucket/trips_table")
    .with_option("aws_region", "us-west-2")
    .build()
)
```

#### Rust

```rust
use hudi::error::Result;
use hudi::table::builder::TableBuilder as HudiTableBuilder;

#[tokio::main]
async fn main() -> Result<()> {
    let hudi_table = HudiTableBuilder::from_base_uri("s3://bucket/trips_table")
        .with_option("aws_region", "us-west-2")
        .build().await?;
    Ok(())
}
```

## Project layout

| Path                | Contents                                                                    |
|---------------------|-----------------------------------------------------------------------------|
| `crates/hudi`       | The `hudi` crate: re-exports `hudi-core`, and `hudi-datafusion` with the `datafusion` feature |
| `crates/core`       | `hudi-core`: tables, timeline, file groups, metadata table, readers, writers |
| `crates/datafusion` | `hudi-datafusion`: the DataFusion `TableProvider`                           |
| `crates/ffi`        | `hudi-ffi`: a C ABI for engines, over the Arrow C Data Interface             |
| `python`            | The `hudi` Python package (PyO3)                                            |
| `cpp`               | The C++ binding (`cxx`)                                                     |
| `crates/test`       | Shared test fixtures                                                        |
| `benchmark`         | Benchmark harnesses                                                         |
| `docs`              | Reader spec, writer design and spec, Python user guide                      |

## Contributing

Check out the [contributing guide](./CONTRIBUTING.md) for all the details about making contributions to the project.
