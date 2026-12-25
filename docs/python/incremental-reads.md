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

# Incremental reads

An incremental read returns the rows written by the commits in a window
`(start, end]`: the start is exclusive, the end inclusive, and the end defaults to everything
committed so far. Use it to process only what changed since the last run.

```python
import tempfile

import pyarrow as pa
from hudi import HudiQueryType, HudiReadOptions, HudiTable

def changes(table, start, end=None):
    options = HudiReadOptions().with_query_type(HudiQueryType.Incremental).with_start_timestamp(start)
    if end is not None:
        options = options.with_end_timestamp(end)
    batches = table.read(options)
    if not batches:
        return []
    return sorted(pa.Table.from_batches(batches).select(["id", "v"]).to_pylist(), key=lambda r: r["id"])

table = HudiTable.create(f"{tempfile.mkdtemp()}/t", record_key="id", ordering_fields="v")
first = table.append(pa.table({"id": ["a", "b"], "v": [1, 1]}))
second = table.upsert(pa.table({"id": ["a", "c"], "v": [2, 2]}))
third = table.upsert(pa.table({"id": ["d"], "v": [3]}))

print(changes(table, first.completion_time))
print(changes(table, first.completion_time, second.completion_time))
print(changes(table, third.completion_time))
```

```text
[{'id': 'a', 'v': 2}, {'id': 'c', 'v': 2}, {'id': 'd', 'v': 3}]
[{'id': 'a', 'v': 2}, {'id': 'c', 'v': 2}]
[]
```

## Completion time, not requested time

On table version 8 and later (every table hudi-rs creates), the window bounds each commit's
**completion** time. Start from a write result's `completion_time` to read the commits after
that write. Passing its `requested_time` instead also returns the write itself, since the write
completed after it was requested. On version 6 tables, which record no completion times, the
window bounds requested times and `completion_time` is `None`.

The bounds accept the same formats as [time travel](time-travel.md#timestamp-formats).

## What a window returns

- Each row changed in the window, once, in its latest state as of the end of the window. A key
  updated three times in the window comes back once.
- Rows deleted in the window are not returned, and nothing marks them as deleted.
- Rows whose last change is outside the window are not returned.
- A [compaction](maintenance.md#compact-a-merge-on-read-table) keeps each row's commit time, so
  it adds nothing to incremental reads.

Incremental reads support `filters` (partition filters prune partitions) and `projection`;
`read_stream` does not take the incremental query type yet.

## Checkpoint a consumer

A consumer stores the end of the window it processed and starts the next read there. Fix the
end before opening the table, so the stored checkpoint is exactly the window that was read:

```python
import time
from datetime import datetime, timedelta

def consume(base_uri, checkpoint, lag=timedelta(seconds=5)):
    # A commit's completion time is minted just before its completed instant is stored, so end
    # the window a little in the past, and fix it before the handle lists the timeline.
    end = (datetime.now() - lag).strftime("%Y%m%d%H%M%S%f")[:17]
    table = HudiTable(base_uri)  # a new handle sees the commits made since the last run
    return changes(table, checkpoint, end), end

time.sleep(1.5)
rows, checkpoint = consume(table.base_url, first.completion_time, lag=timedelta(seconds=1))
print(rows)
rows, checkpoint = consume(table.base_url, checkpoint, lag=timedelta(seconds=1))
print(rows)
```

```text
[{'id': 'a', 'v': 2}, {'id': 'c', 'v': 2}, {'id': 'd', 'v': 3}]
[]
```

The end above is in local time, matching the `LOCAL` timeline time zone hudi-rs gives new tables,
so the consumer must run in the writer's time zone. Take the time in UTC only when the table's
`hoodie.table.timeline.timezone` property is `UTC`, which `HudiTable.timezone` reports as `utc`. A
table that does not set the property, as on tables Spark creates, is in the writer's local time,
and `HudiTable.timezone` reports `local`. The first checkpoint can be the `completion_time` of the
write the consumer starts after. A first checkpoint of `"0"` works only while no commit is
archived; after that the read raises `HudiUnsupportedError`, so start with a snapshot read, as
[below](#read-the-whole-table-then-follow-changes).

The lag must exceed the time a writer takes to store its completed instant after minting the
completion time, plus any amount by which the consumer's clock runs ahead of the writer's. A
commit that becomes visible later than that, with a completion time at or before a stored end,
is skipped by every later window. Where storage writes can stall for
longer, start each window some time before the stored checkpoint and drop the rows already
processed, by `_hoodie_record_key` and `_hoodie_commit_time`. On version 6 tables the window
bounds requested times, so a commit requested at or before the end and still running when the
handle lists the timeline is skipped the same way; overlap the windows there by more than the
longest commit takes.

The timeline lists each commit's completion time (`HudiInstant.completion_time`), but a
checkpoint taken from the latest of them can skip a commit that stores its completed instant
later with an earlier completion time; use an end bound you choose, as above, or the
`completion_time` of a write result.

## Read the whole table, then follow changes

An incremental read with no start returns every commit only while none is
[archived](maintenance.md#timeline-archival), which by default starts once the table has more than
30 commits. After that, the read raises `HudiUnsupportedError`, as does any window that starts
before the active timeline. To read the whole table and then follow its changes, take a snapshot
read and start the incremental reads at the latest completion time of the same handle:

```python
from hudi import HudiUnsupportedError

events = HudiTable.create(f"{tempfile.mkdtemp()}/events", record_key="id", ordering_fields="v")
for i in range(32):
    events.upsert(pa.table({"id": [f"k{i}"], "v": [i]}))

reader = HudiTable(events.base_url)
try:
    reader.read(HudiReadOptions().with_query_type(HudiQueryType.Incremental))
except HudiUnsupportedError as e:
    print("refused:", "has no start" in str(e))

checkpoint = reader.get_timeline().get_latest_completion_time()  # the snapshot handle
print(sum(batch.num_rows for batch in reader.read()))

events.upsert(pa.table({"id": ["k0", "k99"], "v": [100, 99]}))
print(changes(HudiTable(events.base_url), checkpoint))
```

```text
refused: True
32
[{'id': 'k0', 'v': 100}, {'id': 'k99', 'v': 99}]
```

The snapshot reads the commits the handle saw when it opened, and the checkpoint is the latest
completion time among the active commits, so the next window starts where the snapshot ends: the
commit made between the two reads comes back once, and nothing older comes back with it. On table
version 8 and later, a commit still running when the handle opened is not in the snapshot and
usually completes after the checkpoint, so the next window reads it, as long as the commit is still
in the active timeline then. A commit archived as soon as it completed can also leave the checkpoint
behind the snapshot, and a later window then fails (see [Archived commits](#archived-commits) and
[#1559](https://github.com/apache/hudi-rs/issues/1559)). On version 6 tables the window bounds
requested times, so overlap the windows as [Checkpoint a consumer](#checkpoint-a-consumer)
describes. Take the checkpoint from the handle that took the snapshot, not from a new one. With
several writers, the caveat at the end of [Checkpoint a consumer](#checkpoint-a-consumer) applies: a
commit that stores its completed instant after the handle opens, with a completion time at or before
the checkpoint, is skipped.

## Limits

- Archived commits are not read; see [Archived commits](#archived-commits).
- A table written without meta fields (`hoodie.populate.meta.fields=false`) refuses incremental
  reads, since its rows carry no commit time.

### Archived commits

The oldest commits are archived once the timeline passes `hoodie.keep.max.commits` (30 by
default) and, on a table with a metadata table, a compaction of that table covers them. Archived
commits are not read ([#429](https://github.com/apache/hudi-rs/issues/429),
[#1258](https://github.com/apache/hudi-rs/issues/1258)), so a read that could reach them raises
`HudiUnsupportedError` rather than return fewer changes than its window holds:

- A window that starts before the active timeline, or has no start. The error names the instant
  where the active timeline begins. To read the whole table, take a
  [snapshot read first](#read-the-whole-table-then-follow-changes). On table version 8 and later,
  a window that starts at the named instant reads only the active commits, accepting that
  archived changes are missing. Version 6 tables bound requested times, so there such a window
  would leave out the commit at that instant, and the error names only the snapshot read.
- On table version 8 and later, a window that starts at or after that instant, when an archived
  commit that wrote rows completed inside it. The error names that commit. An archived
  compaction, log compaction, clean, rollback, savepoint, restore or indexing does not count, and
  an empty window is never refused.

Some reads are refused although they miss nothing:

- A window that starts before the active timeline but at or after the last archived commit's
  completion.
- On version 6 tables, a window that starts at the earliest active commit leaves that commit out,
  and one that starts before it is refused, so once commits are archived no incremental read
  returns it. Any read reaching before the active timeline is also refused once only clean or
  rollback instants are archived.
- On version 8 and later, a window that an archived commit completed in which added no rows to
  this read: a clustering, an empty commit, a compaction whose plan was lost, or a write only to
  partitions the read prunes or to log files a read-optimized read skips.
- A read that could reach archived commits lists the archive folder (`.hoodie/timeline/history`,
  or `.hoodie/archived` on version 6 tables), also on a table that has archived nothing, so it
  needs list access there; on version 8 and later it can also read part of the history, and an
  unreadable history file in range fails it.

Some archived commits can still be missed without an error:

- As in Java, the lookup assumes that no commit runs for more than about a day, so one that ran
  for longer and completed inside the window may be missed. So may one in a history file whose
  in-order name does not cover all its rows, which an upgrade from table version 6 that copied
  unsorted rows, or a later compaction of such files, can write.
- On a table without a metadata table, a read with no end can miss a commit that was archived as
  soon as it completed, until an active commit completes after it
  ([#1559](https://github.com/apache/hudi-rs/issues/1559)).
- When the whole active timeline has been archived, nothing marks where it began, and the read is
  not refused.
- On a table archived beyond a savepoint (Java's `hoodie.archive.beyond.savepoint=true`), archived
  and active commits interleave, and any read, a snapshot read included, can miss, or return
  earlier versions of, the rows written by an archived commit requested after the savepointed
  one ([#1267](https://github.com/apache/hudi-rs/issues/1267)).

A consumer that reads after fewer than `hoodie.keep.min.commits` (20) new commits stays inside the
active timeline. See [timeline archival](maintenance.md#timeline-archival).
