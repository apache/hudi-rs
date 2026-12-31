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

# Maintenance: compaction, clustering, archival, cleaning

| Task | In hudi-rs | Since |
|---|---|---|
| Compact a merge-on-read table | `compact()`, or automatic after N delta commits | 0.6.0 |
| Archive old timeline instants | automatic on every write | 0.6.0 |
| Roll back a failed write | automatic on a [later write](#failed-writes) | 0.6.0 |
| Compact the metadata table | automatic | 0.6.0 |
| Clean old file versions | not yet | |
| Savepoints | not yet | |
| Schedule a clustering | [`schedule_clustering()`](#clustering) | unreleased |
| Run a clustering | [`cluster()`, `run_clustering()`](#clustering) | unreleased |

Tables hudi-rs writes are Hudi tables like any other, so Spark can run the services hudi-rs
does not have yet (cleaning) on them.

While a clustering is pending, whichever engine scheduled it, an upsert, update, delete or
overwrite that would change a file group in its plan is refused, as Spark refuses it: running the
clustering would drop the change. A commit of a write started with `start_commit()` is refused
the same way. The error names the file group and the clustering instant; run or cancel that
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

## Clustering

`schedule_clustering()` plans to rewrite small file groups together, as `plan_clustering()`
previews it, and stores the plan as a requested clustering instant. It returns the instant time,
or `None` when there is nothing to cluster. The clustering API is marked experimental.

`run_clustering(instant)` runs a pending plan, whichever engine scheduled it: it reads each
planned file slice merged, sorts the rows of each group by the plan's sort columns, writes them
into the plan's number of new file groups and completes the instant as a replace commit that
retires the planned file groups. Rows keep their commit time, so clustering adds nothing to
[incremental reads](incremental-reads.md). `cluster()` runs any clustering left pending, then
schedules one and runs it.

```python
instant = table.schedule_clustering(sort_columns=["uuid"])
result = table.run_clustering(instant)
print(result.num_replaced_file_groups, result.num_new_file_groups)

table.cluster(max_input_bytes=20 * 1024**3)
```

`plan_clustering()`, `schedule_clustering()` and `cluster()` take the same keyword arguments:

| Argument | Default | Meaning |
|---|---|---|
| `sort_columns` | none | Columns to sort each group's rows by |
| `partitions` | those written since the last clustering, and those it left out | Partitions to cluster, by relative path |
| `small_file_bytes` | 300 MiB | Take only file groups whose base file is smaller |
| `target_file_bytes` | 1 GiB | Size of the input each new file is written for |
| `max_input_bytes` | 100 GiB | The most stored bytes one clustering reads; `None` sets no limit |

When not everything fits `max_input_bytes`, a clustering takes the groups that do and records the
partitions of the rest, which the next one takes up, so calling `cluster()` again gets to the
rest until there is nothing left to merge. If there is, and no group of it fits, the call fails
before writing anything. With `partitions` or `sort_columns` set, each call may rewrite the same
files again. `cluster()` counts the pending plans it runs against `max_input_bytes` too, and
leaves one that does not fit pending. `run_clustering()` takes `max_input_bytes` as well and
refuses a plan that reads more.

The table's `hoodie.clustering.*` and `hoodie.layout.optimize.strategy` configs are not applied;
a warning names the ones that are set. Rows are always sorted linearly, also for a plan Spark
scheduled on a table set to another layout.

A clustering that crashed is rolled back and run again from its plan once its heartbeat
expires. A commit another process makes to one of the planned file groups after the plan was made,
such as by a write that started before it, does not stop the clustering, which drops that commit's
change, as Spark's does with a single writer. Only the default sort-and-size execution strategy is
implemented; a plan of another strategy is refused and stays pending
for Spark. Each output group is written as one Parquet file, where Spark rolls over to a new
file at its target file size.

## Timeline archival

On table version 8 and later, every write ends by archiving the oldest completed instants once
the active timeline holds more than `hoodie.keep.max.commits` (default 30) completed commits,
down to the newest `hoodie.keep.min.commits` (default 20). Appends to a version 6 table do not
archive. Set `hoodie.archive.automatic` to `"false"` to skip archival on write entirely, leaving
completed commits on the active timeline past `hoodie.keep.max.commits`. Archival stops earlier in four cases:

- At the earliest replace commit, which `overwrite()`, `dynamic_partition_overwrite()` and
  clustering write. hudi-rs has no cleaner to delete the files a replace commit retires,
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

Savepoints, which pin a commit against cleaning, are not yet available in hudi-rs either.
