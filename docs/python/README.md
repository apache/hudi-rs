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

# hudi-rs Python user guide

hudi-rs (`pip install hudi` / `cargo add hudi`) reads and writes Apache Hudi tables from Python and Rust without a JVM: upserts, deletes, time travel and incremental reads, readable by Spark, and by DuckDB through Arrow.

This guide is organized by task: each page covers one operation, with code that runs as shown
and the output it prints. The Python blocks run in CI, which checks their output
([`python/tests/test_docs_snippets.py`](../../python/tests/test_docs_snippets.py)); blocks that
need cloud credentials, a download, or a package CI does not install (Ray, Daft) are not run
there. The API reference is the
docstrings in [`python/hudi/_internal.pyi`](../../python/hudi/_internal.pyi).

## Install

```shell
pip install hudi
```

Python 3.10 or later. The write API is in the `hudi` package since 0.6.0 (November 2026); 0.5
and earlier only read. `pip install "hudi[datafusion]"` adds the `datafusion` package for SQL
queries.

## Quick start

Create a table, upsert and delete rows, then read what changed after the first commit.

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
changed = table.read(
    HudiReadOptions()
    .with_query_type(HudiQueryType.Incremental)
    .with_start_timestamp(first.completion_time)
)
print(sorted(pa.Table.from_batches(changed).column("doc_id").to_pylist()))  # ['doc2', 'doc4']

snapshot = pa.Table.from_batches(table.read())
print(sorted(snapshot.column("doc_id").to_pylist()))  # ['doc1', 'doc2', 'doc4']
```

```text
1 1
['doc2', 'doc4']
['doc1', 'doc2', 'doc4']
```

## Find your task

| I want to | Page | API |
|---|---|---|
| Create a table, choose its key, partitioning and table type | [Create a table](create-a-table.md) | `HudiTable.create` |
| Open an existing table | [Create a table](create-a-table.md#open-an-existing-table) | `HudiTable(uri)`, `HudiTableBuilder` |
| Add rows, replace the table, replace some partitions | [Write](write.md) | `append`, `overwrite`, `dynamic_partition_overwrite` |
| Merge (upsert) rows by key, update some columns, keep the latest version | [Merge by key](merge-by-key.md) | `upsert`, `update_columns` |
| Update or delete rows by a predicate or by key | [Update and delete](update-and-delete.md) | `update`, `delete`, `delete_keys`, `delete_records` |
| Read to Arrow, pandas or Polars; select columns; filter; stream batches | [Read](read.md) | `read`, `read_stream`, `HudiReadOptions` |
| Read the table as it was at a point in time | [Time travel](time-travel.md) | `with_as_of_timestamp` |
| Read only what changed since a commit, checkpoint a consumer | [Incremental reads](incremental-reads.md) | `HudiQueryType.Incremental` |
| Compact a merge-on-read table, keep the timeline short | [Maintenance](maintenance.md) | `compact`, `await_compaction` |
| Write from several threads or processes | [Concurrency](concurrency.md) | |
| Use S3, GCS, Azure or local paths; pass credentials | [Storage and credentials](storage-and-credentials.md) | `storage_options`, `HudiTableBuilder` |
| Query with DuckDB, Polars, pandas, DataFusion SQL, Ray, Daft | [Integrations](integrations.md) | |
| Catch errors, find config keys | [Errors and configuration](errors-and-configuration.md) | `HudiCoreError`, `HudiReadConfig` |
| See, filter or hide log messages | [Logs](errors-and-configuration.md#logs) | `logging.getLogger("hudi_core")` |

## More resources

- [Python/Rust quick start guide](https://hudi.apache.org/docs/python-rust-quick-start-guide) on
  the Hudi website.
- Reader semantics: [`docs/reader-spec.md`](../reader-spec.md). Writer design:
  [`docs/writer-design.md`](../writer-design.md).
- Rust API reference: [docs.rs/hudi](https://docs.rs/hudi).
- Hudi concepts (timeline, table types, query types):
  [hudi.apache.org/docs/overview](https://hudi.apache.org/docs/overview).
