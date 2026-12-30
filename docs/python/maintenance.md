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
| Roll back a failed write | automatic on a [later write](#failed-writes) | 0.6.0 |
| Compact the metadata table | automatic | 0.6.0 |
| Clean old file versions | not yet | |
| Pin a commit against cleaning | `create_savepoint()`, `delete_savepoint()` | 0.9.0 |
| Clustering | not yet | |

Tables hudi-rs writes are Hudi tables like any other, so Spark can run the services hudi-rs
does not have yet (cleaning, clustering) on them.

While a clustering Spark scheduled is pending, an upsert, update, delete or overwrite that would
change a file group in its plan is refused, as Spark refuses it: running the clustering would drop
the change. The error names the file group and the clustering instant; run or cancel that
clustering, then retry. New inserts and `compact()` go around the planned file groups.

## Compact a merge-on-read table

On a merge-on-read table, upserts, updates and deletes write log files beside the Parquet base
files, and every read merges them. `compact()` folds the log files of every file group into a
new base file, as one compaction commit, leaving out file groups a pending clustering plans. Rows keep their commit time, so compaction adds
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

Do not call `compact()` while another process writes to the table or compacts it. To compact beside
writes, use background compaction, described below; see
[Compaction beside writes](concurrency.md#compaction-beside-writes).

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
completed commits on the active timeline past `hoodie.keep.max.commits`. Archival stops earlier in four cases:

- At the earliest replace commit, which `overwrite()`, `dynamic_partition_overwrite()` and
  Spark clustering write. hudi-rs has no cleaner to delete the files a replace commit retires,
  so once a table has one, its active timeline keeps growing until Spark cleans and archives
  the table.
- Before a write that is still pending, keeping the last completed commit before it.
- At a savepoint.
- With a metadata table, at the first commit that completed after that table's latest completed
  compaction was requested. Nothing is archived before its first compaction.

Archived instants move to the timeline history under
`.hoodie/timeline/history`, in the format Spark writes. Archival keeps the active timeline,
which every handle lists when it opens, short, and it bounds two features:

- `get_timeline()` lists active instants only.
- [Incremental reads](incremental-reads.md#archived-commits) cannot read archived commits, so a
  window that reaches them fails.

Set both configs in `hudi_options` to keep more or fewer commits active. The metadata table's
own timeline is not archived yet.

## Failed writes

On table version 8 and later, a write that crashes leaves an unfinished commit. A later write
on the table rolls it back from its marker files, deleting the partial files, before it starts.
Readers never see the partial data, since a commit is visible only once it completes.

If the process was killed in the middle of a write, that write's last heartbeat still looks live for
10 minutes by default. Until it expires, new writes raise `HudiWriteConflictError`, because they
cannot tell the crashed write from a running one. Make sure the old process has stopped, then retry
after that time.

A write can also fail after the metadata table compacted its changes in. hudi-rs then refuses to
roll it back, because the metadata table would still list its files, and later writes raise an
error until the table is restored with Spark to an instant before the failed write. hudi-rs has no
restore yet.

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
print([s.comments for s in table.savepoints()])  # whichever engine made them
table.delete_savepoint(savepoint.requested_time)
```

```text
['before backfill']
```

The `create_savepoint` docstring lists every refusal. What to know before using one:

- Pass `instant_time` to savepoint an older commit. It is refused once the latest clean
  retains only later commits, or when a clean deletes a file that commit needs.
- If files were deleted by hand or by another tool, a savepoint can name files that are gone,
  or leave them out, with no warning.
- If you write to a partition again after dropping it, a Spark clean planned before that write
  can delete the new files too. A savepoint made after that can miss them without a warning.
- A commit is refused while a write or clustering requested before it is unfinished (a
  compaction does not count), or when overlapping writes completed in another order than they
  were requested in. Savepoint a commit requested after those finished instead.
- A commit is refused while an unfinished rollback or restore is to undo it or an earlier
  commit. Complete that first.
- A savepoint does not extend time travel. Once the cleaner's retained commits have moved past
  it, hudi-rs and Spark refuse to read as of that commit, although its files are kept.
- Archival stops at a savepoint until it is deleted, so the active timeline grows meanwhile.
- Do not create a savepoint while Spark cleans the table. A clean that Spark has planned but
  not yet written to the timeline can still delete its files.
- Spark's cleaner can delete the whole directory of a dropped partition, savepointed files
  included.
- Before restoring to a savepoint, delete the savepoints of later commits. Otherwise Spark
  rolls back the commits after the latest savepoint, then fails and refuses writes. To
  recover, delete the later savepoints and run the same restore again.
- After a restore, `CREATE INDEX` in Spark can hide rows committed since
  ([apache/hudi#21452](https://github.com/apache/hudi/issues/21452)).
- Do not set `hoodie.archive.beyond.savepoint=true` in Spark on a table you may restore. It
  archives commits after the savepoint, and Spark refuses a restore only when that session
  has it set too.
