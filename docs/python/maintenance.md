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

# Maintenance: compaction, archival, cleaning

| Task | In hudi-rs | Since |
|---|---|---|
| Compact a merge-on-read table | `compact()`, or automatic after N delta commits | 0.6.0 |
| Archive old timeline instants | automatic on every write | 0.6.0 |
| Roll back a failed write | automatic on the next write | 0.6.0 |
| Compact the metadata table | automatic | 0.6.0 |
| Clean old file versions | not yet | |
| Pin a commit against cleaning | `create_savepoint()`, `delete_savepoint()` | 0.9.0 |
| Clustering | not yet | |

Tables hudi-rs writes are Hudi tables like any other, so Spark can run the services hudi-rs
does not have yet (cleaning, clustering) on them.

## Compact a merge-on-read table

On a merge-on-read table, upserts, updates and deletes write log files beside the Parquet base
files, and every read merges them. `compact()` folds the log files of every file group into a
new base file, as one compaction commit. Rows keep their commit time, so compaction adds
nothing to [incremental reads](incremental-reads.md). The compaction API is marked
experimental.

```python
import tempfile

import pyarrow as pa
from hudi import HudiTable

base = tempfile.mkdtemp()
table = HudiTable.create(f"{base}/trips", record_key="uuid", table_type="mor")
table.append(pa.table({"uuid": ["a", "b"], "fare": [10.0, 20.0]}))
table.upsert(pa.table({"uuid": ["a"], "fare": [11.0]}))
print([len(s.log_file_names) for s in table.get_file_slices()])

result = table.compact()
print(result.num_file_groups, result.num_log_files, result.num_writes)
print([len(s.log_file_names) for s in table.get_file_slices()])
```

```text
[1]
1 1 2
[0]
```

When no file group has log files, `compact()` writes nothing and returns a result whose
`requested_time` is `None`. A copy-on-write table has nothing to compact, and `compact()`
raises `HudiCoreError` there.

## Compact automatically

Two table configs compact once the delta commits since the last compaction reach
`hoodie.compact.inline.max.delta.commits` (default 5). Both are off by default.

- `hoodie.compact.inline=true` compacts inside the write call that reaches the count.
- `hoodie.datasource.compaction.async.enable=true` compacts on a background task while writes
  continue; `await_compaction()` waits for it and returns its result, or `None` when none was
  started since the last call.

Configs passed in `hudi_options` at create time are stored with the table and apply to every
handle that opens it.

```python
inline = HudiTable.create(
    f"{base}/inline",
    record_key="uuid",
    table_type="mor",
    hudi_options={"hoodie.compact.inline": "true", "hoodie.compact.inline.max.delta.commits": "2"},
)
inline.append(pa.table({"uuid": ["a"], "fare": [1.0]}))   # delta commit 1
inline.upsert(pa.table({"uuid": ["a"], "fare": [2.0]}))   # delta commit 2: compacts
print(len(inline.get_timeline().get_completed_commits()))

background = HudiTable.create(
    f"{base}/background",
    record_key="uuid",
    table_type="mor",
    hudi_options={
        "hoodie.datasource.compaction.async.enable": "true",
        "hoodie.compact.inline.max.delta.commits": "2",
    },
)
background.append(pa.table({"uuid": ["a"], "fare": [1.0]}))
background.upsert(pa.table({"uuid": ["a"], "fare": [2.0]}))
print(background.await_compaction().num_file_groups)
print(background.await_compaction())
```

```text
1
1
None
```

## Timeline archival

On table version 8 and later, every write ends by archiving the oldest completed instants once
the active timeline holds more than `hoodie.keep.max.commits` (default 30) completed commits,
down to the newest `hoodie.keep.min.commits` (default 20). Appends to a version 6 table do not
archive. Set `hoodie.archive.automatic` to `"false"` to skip archival on write entirely, leaving
completed commits on the active timeline past `hoodie.keep.max.commits`. Archival stops earlier in three cases:

- At the earliest replace commit, which `overwrite()`, `dynamic_partition_overwrite()` and
  Spark clustering write. hudi-rs has no cleaner to delete the files a replace commit retires,
  so once a table has one, its active timeline keeps growing until Spark cleans and archives
  the table.
- Before a write that is still pending, keeping the last completed commit before it.
- At a savepoint.

Archived instants move to the timeline history under
`.hoodie/timeline/history`, in the format Spark writes. Archival keeps the active timeline,
which every handle lists when it opens, short, and it bounds two features:

- `get_timeline()` lists active instants only.
- [Incremental reads](incremental-reads.md#limits) see commits on the active timeline only.

Set both configs in `hudi_options` to keep more or fewer commits active. The metadata table's
own timeline is not archived yet.

## Failed writes

On table version 8 and later, a write that crashes leaves an unfinished commit. The next write
on the table rolls it back from its marker files, deleting the partial files, before it starts.
Readers never see the partial data, since a commit is visible only once it completes.

An append to a version 6 table writes no markers and rolls nothing back. If it crashes after
storing its data file, the file stays on storage without a commit, and it reads as committed
once the active timeline starts after it, as when the crashed append was the table's first
write.

## Cleaning old file versions (not yet)

hudi-rs does not clean yet: updates, deletes, overwrites and compactions leave the replaced
Parquet and log files on storage, so storage grows with every rewrite and every past commit
stays readable with [time travel](time-travel.md). To reclaim the space, run Hudi's
cleaner from Spark on the table.

## Savepoints

A savepoint pins the files of one completed commit, so that Spark's cleaner keeps them and
Spark's `CALL rollback_to_savepoint` can restore the table to that commit. Table versions 8
and 9 take savepoints.

```python
savepoint = table.create_savepoint(user="etl", comments="before backfill")  # latest commit
table.savepoints()  # completed savepoints as of this handle's timeline, whichever engine made them
table.delete_savepoint(savepoint.requested_time)
```

- Pass `instant_time` to savepoint an older commit. It is refused once the latest clean
  retains only later commits, or when a file that commit needs is found to be gone.
- A missing file can go unnoticed if the commit that wrote it is archived by now. When the
  metadata table lists the files, those of the latest commit are not looked for on storage.
- A commit is refused while a write requested before it is unfinished, or when overlapping
  writes completed in another order than they were requested in. Savepoint a commit requested
  after those writes finished instead.
- A commit is refused while an unfinished rollback or restore is to undo it or an earlier
  commit. Complete that first.
- A savepoint does not extend time travel. Once the cleaner's retained commits have moved past
  it, hudi-rs and Spark refuse to read as of that commit, although its files are kept.
- Archival stops at a savepoint until it is deleted, so the active timeline grows meanwhile.
- Spark's cleaner can delete the whole directory of a dropped partition, savepointed files
  included.
- Before restoring to a savepoint, delete the savepoints of later commits. Otherwise Spark
  rolls back the commits after the latest savepoint, then fails and refuses writes. To
  recover, delete the later savepoints and run the same restore again.
- After a restore, `CREATE INDEX` in Spark can hide rows committed since
  ([apache/hudi#21452](https://github.com/apache/hudi/issues/21452)).
- With `hoodie.archive.beyond.savepoint=true`, Spark archives past savepoints and refuses to
  restore to one.
