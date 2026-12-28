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
| Clean old file versions | `clean()`, or `schedule_clean()` then `run_clean()` | unreleased |
| Savepoints | not yet | |
| Schedule a clustering | [`schedule_clustering()`](#clustering) | unreleased |
| Run a clustering | [`cluster()`, `run_clustering()`](#clustering) | unreleased |

Tables hudi-rs writes are Hudi tables like any other, so Spark can run the services hudi-rs
does not have yet (savepoints, log compaction, cleaning after each write) on them.

While a clustering is pending, whichever engine scheduled it, an upsert, update, delete or
overwrite that would change a file group in its plan is refused, as Spark refuses it: running the
clustering would drop the change. A commit of a write started with `start_commit()` is refused
the same way. The error names the file group and the clustering instant; run or cancel that
clustering, then retry. New inserts and `compact()` go around the planned file groups.

## Compact a merge-on-read table

On a merge-on-read table, upserts, updates and deletes write log files beside the Parquet base
files, and every read merges them. `compact()` works as Hudi's Java client does inline: it first
runs any compaction left pending (one another engine scheduled, or one that crashed), then
schedules a new compaction if one is due and runs it. A compaction folds the log files of the
file groups it plans into new base files, as one compaction commit, leaving out file groups a
pending clustering plans. Rows keep their commit time, so compaction adds nothing to
[incremental reads](incremental-reads.md). The compaction API is marked experimental.

A compaction is due once the delta commits since the last compaction reach
`hoodie.compact.inline.max.delta.commits` (default 5); `hoodie.compact.inline.trigger.strategy`
selects other triggers, as in Hudi's Java client. The example sets it to 1.

```python
import tempfile

import pyarrow as pa
from hudi import HudiTable

base = tempfile.mkdtemp()
table = HudiTable.create(
    f"{base}/trips",
    record_key="uuid",
    table_type="mor",
    hudi_options={"hoodie.compact.inline.max.delta.commits": "1"},
)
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

When no compaction is pending or due, `compact()` writes nothing and returns a result whose
`requested_time` is `None`. A copy-on-write table has nothing to compact, and `compact()`
raises `HudiCoreError` there.

`schedule_compaction()` and `run_compaction(instant)` split the two steps.
`schedule_compaction()` stores the plan as a requested compaction instant and returns its
instant time, or `None` when nothing is due. `run_compaction(instant)` runs a requested
compaction, including one Spark or Flink scheduled. If the compaction crashed partway, it first
rolls back what the crash left, then runs the same plan at the same instant.

Do not call `compact()` while another process writes to the table or compacts it. To compact beside
writes, use background compaction, described below; see
[Compaction beside writes](concurrency.md#compaction-beside-writes).

## Compact automatically

Two table configs compact after a write once a compaction is due, by the trigger described
above. Both are off by default.

- `hoodie.compact.inline=true` runs `compact()` inside the write call.
- `hoodie.datasource.compaction.async.enable=true` schedules the compaction inside the write
  call and runs it on a background task while writes continue; `await_compaction()` waits for it
  and returns its result, or `None` when none was started since the last call.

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

`schedule_clustering()` plans a clustering with Apache Hudi's default size-based strategy and
the table's `hoodie.clustering.*` options, as `plan_clustering()` previews it, and stores the plan
as a requested clustering instant. It returns the instant time, or `None` when there is nothing
to cluster. The clustering API is marked experimental.

`run_clustering(instant)` runs a pending plan, whichever engine scheduled it: it reads each
planned file slice merged, sorts the rows of each group by
`hoodie.clustering.plan.strategy.sort.columns` when set, writes them into the plan's number of
new file groups and completes the instant as a replace commit that retires the planned file
groups. Rows keep their commit time, so clustering adds nothing to
[incremental reads](incremental-reads.md). `cluster()` works as Hudi's Java client clusters
inline: it runs any clustering left pending, then schedules one and runs it.

```python
instant = table.schedule_clustering()
result = table.run_clustering(instant)
print(result.num_replaced_file_groups, result.num_new_file_groups)

table.cluster()
```

A clustering that crashed is rolled back and run again from its plan once its heartbeat
expires. A commit that wrote one of the planned file groups after the plan was made, such as a
write that started before it, stops the clustering from completing: it is rolled back with its
plan, and a later `cluster()` plans again. Only the default sort-and-size execution strategy is
implemented, with linear sort order; a plan of another strategy is refused and stays pending
for Spark. Each output group is written as one Parquet file, where Spark rolls over to a new
file at `hoodie.clustering.plan.strategy.target.file.max.bytes`.

## Timeline archival

On table version 8 and later, every write ends by archiving the oldest completed instants once
the active timeline holds more than `hoodie.keep.max.commits` (default 30) completed commits,
down to the newest `hoodie.keep.min.commits` (default 20). Appends to a version 6 table do not
archive. Set `hoodie.archive.automatic` to `"false"` to skip archival on write entirely, leaving
completed commits on the active timeline past `hoodie.keep.max.commits`. Archival stops earlier in four cases:

- At the earliest replace commit, which `overwrite()`, `dynamic_partition_overwrite()` and
  clustering write, until a clean retains from past it, as Java's archiver does: the
  replace commit is what hides the file groups it replaced, so it stays until a clean deleted
  them. With a completed clean, archival stops at the first replace commit at or after that
  clean's earliest commit to retain.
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

## Cleaning old file versions

Updates, deletes, overwrites and compactions leave the replaced Parquet and log files on
storage, so storage grows with every rewrite and every past commit stays readable with
[time travel](time-travel.md) until a clean deletes the old versions.

`plan_clean()` shows what a clean would delete, without writing or deleting anything. It
plans as Hudi's Java cleaner does, from the table's `hoodie.clean.*` configs:
`hoodie.clean.policy` is `KEEP_LATEST_COMMITS` (keeping the files the last
`hoodie.clean.commits.retained` commits read), `KEEP_LATEST_FILE_VERSIONS` or
`KEEP_LATEST_BY_HOURS`. When it is unset, the policy is inferred as Java infers it: the policy
of `hoodie.clean.hours.retained` or `hoodie.clean.fileversions.retained` when only that one
retention setting is set, and `KEEP_LATEST_COMMITS` otherwise. It returns `None` when there is nothing to clean.

```python
table = HudiTable.create(
    f"{base}/cleaned",
    record_key="uuid",
    hudi_options={"hoodie.clean.commits.retained": "1"},
)
table.append(pa.table({"uuid": ["a", "b"], "fare": [10.0, 20.0]}))
print(table.plan_clean())
table.upsert(pa.table({"uuid": ["a"], "fare": [11.0]}))
table.upsert(pa.table({"uuid": ["b"], "fare": [21.0]}))
plan = table.plan_clean()
print(plan.policy, {partition: len(files) for partition, files in plan.files_to_delete.items()})
```

```text
None
KEEP_LATEST_COMMITS {'': 1}
```

`clean()` (experimental) runs a clean as Java's table service client does. It schedules
one when `hoodie.clean.trigger.max.commits` commits (default 1) completed since the latest
clean, stores the plan as a `.clean.requested` instant, deletes the planned files and
partitions, updates the metadata table and completes the clean. A file already gone counts
as deleted. It first runs every clean still pending, oldest first, whichever engine scheduled
it, and schedules no other while one is pending unless `hoodie.clean.multiple.enabled` is
`true`. A clean that a crash left pending runs again from its plan the next time; a clean is
never rolled back.

```python
result = table.clean()
print(result.num_files_deleted, table.plan_clean())
```

```text
1 None
```

`schedule_clean()` stores the plan without running it, returning the instant time (or
`None` when nothing is due), and `run_clean(instant)` runs a pending clean, such as one Spark
scheduled. Both refuse a table version 6 table.

After a clean, a time travel read before its earliest commit to retain is refused, as in
Java, since the file versions it needs may be gone. hudi-rs does not clean on its own after
a write (`hoodie.clean.automatic`); call `clean()` when you want the space back.

Savepoints, which pin a commit against cleaning, are not yet available in hudi-rs, and
`plan_clean()` and `schedule_clean()` refuse a table that has one. So does `clean()` when it
plans a clean; when a clean is already pending, it runs that one without planning.
