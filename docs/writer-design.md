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

# hudi-rs Writer Design

hudi-rs implements a **single-node, Arrow-first native write path** for Apache
Hudi tables that is storage-compatible with the Apache Hudi Spark/Java writer:
tables written by hudi-rs are readable (and serviceable — compaction,
clustering, cleaning) by Spark, and vice versa. This document describes the
design as implemented in `crates/core/src/write/`.

## 1. Scope

**In scope**

- Table creation (`Table::create`) and write verbs: `append`,
  `upsert` / `upsert_with`, `update`, `delete` / `delete_keys`, `overwrite`,
  `dynamic_partition_overwrite`.
- `COPY_ON_WRITE` and `MERGE_ON_READ` (Parquet base files + Parquet-block log
  files), partitioned (hive-style) and non-partitioned tables.
- Table versions 8 (Hudi 1.0.x) and 9 (Hudi 1.1.x, the default), timeline
  layout v2 with completion-time instants. The one exception is
  `append` on a table below version 8 (timeline layout v1), which takes
  a narrow path in `write/append.rs`: unpartitioned append-only tables with
  `hoodie.populate.meta.fields=false` and no metadata table, one base file
  per call.
- Metadata table (MDT) with `files`, `column_stats`, `partition_stats`, and
  `record_index` partitions, all enabled by default.
- Marker-based rollback of failed writes, LSM timeline archival, in-process
  locking.
- Merge-on-read compaction (experimental), on demand or triggered after delta
  commits, and inline compaction of the metadata table (§5.1).
- DataFusion `INSERT INTO` and `INSERT OVERWRITE` through the `hudi-datafusion`
  table provider, which run `append` and `overwrite`.

**Not yet implemented**

- Write bindings for C++ (the read path covers it; Python has the full write
  API).
- Clustering and cleaning as *drivers* (hudi-rs interoperates with Spark-run
  clustering and cleaning, but does not schedule or execute them natively);
  log compaction; compaction strategies other than "every file slice with log
  files"; metadata table timeline archival.
- Multi-writer concurrency control beyond in-process locking; bootstrap
  tables; CDC-format writes; `delete_partition`.

## 2. Design principles

1. **Storage parity over class parity.** The unit of compatibility is bytes on
   storage — timeline file names and contents, `hoodie.properties`, MDT record
   encodings, marker files — not the Java class hierarchy.
2. **Arrow-first.** Batches stay `RecordBatch` end to end; Avro is used only
   where the format requires it (commit metadata, MDT payloads, log-block
   framing).
3. **Async, object-store native.** All I/O goes through `object_store` via the
   `Storage` abstraction; no local-filesystem assumptions.
4. **Fail loud.** Unknown merge strategies, unsupported filters, and schema
   mismatches error instead of degrading silently.

## 3. Write path anatomy

Every verb follows the same lifecycle:

```
lock ─► generate instant time ─► request instant (fencing files) ─► unlock
      write markers ─► write data files (parallel task pool)
      update MDT partitions ─► commit MDT deltacommit
lock ─► generate completion time ─► complete data instant
      bookkeeping: marker cleanup, timeline archival ─► unlock
```

On an object store a commit's time is mostly its requests, so a write makes
each one once and overlaps the ones that do not depend on each other:

- It lists the data timeline once to find failed writes and to reload its
  handle, and beside that listing opens the metadata table and lists the
  metadata partitions it reads, once each (again only when another commit
  completed while the write began). The index definitions are read while
  an upsert or a copy-on-write delete plans. A completed instant file is
  read once per table handle, kept once it reads as a whole Avro file, and
  the commit a write stores is not read back.
- A plan reads the logs of a metadata `files` partition slice all at once.
- An upsert, or a delete on a copy-on-write table, looks its keys up in the
  record index and plans its file slices together, while its instant is
  fenced. A merge-on-read delete looks its keys up first, so a compaction
  requested meanwhile sorts below it. The metadata delta commit's requested
  and inflight files are stored with the data instant's fencing, and all of
  them before any marker or data file.
- The markers are stored while the files are read and encoded; each data
  file put waits for them.
- The metadata partitions are updated together. A merge-on-read upsert or
  delete updates them while its data files are put, once every file is
  encoded, since the updates need only the files' sizes and column ranges.
  The index definitions file, which every instant shares and rollback does
  not restore, is stored only once the data files are. The completion section stores only the two completed instants.
- Archival and metadata compaction list a timeline only on the commit that
  makes one of them due, or when another instant, such as a compaction's
  beside the write, completed after the write listed its timelines.
- On a cloud store, a file of 32 MiB or more is uploaded in parts, or in one
  put when the store refuses to start a multipart upload.

`write/request_tests.rs` pins the requests one commit makes, by kind and
target, and how many of them wait for each other.

### 3.1 Instants and time generation

- `generate_instant_time` mints millisecond instants that are **monotonic
  across the process** (a static high-water mark plus a short skew wait guards
  against clock skew, mirroring Java's `TimeGenerator`).
- Instants are formatted in the table's declared
  `hoodie.table.timeline.timezone`. The default is `LOCAL`, matching the Spark
  writer, so interleaved writers on one host produce a correctly ordered
  timeline.
- Completed instants use the layout-v2 name
  `{requested}_{completion}.{action}`; every completed instant carries a
  completion time.
- The requested/inflight fencing files are written when the action is
  requested; inflight commit metadata carries the operation type, and
  `replacecommit.requested` carries the requested-replace plan.

### 3.2 Critical sections and locking

`LockProvider` (`write/lock.rs`) abstracts locking with a single
implementation, `InProcessLockProvider` (a per-base-path async mutex
registry). Two short critical sections per write:

1. **Request**: `lock → generate_instant_time → request_<action> → unlock`.
2. **Complete**: `lock → generate_completion_time → complete_<action> →
   marker cleanup + timeline archival → unlock`.

The data-writing work between the two sections runs outside any lock.

A table supports one writer handle at a time, including across `Table`
handles in the same process. A write refuses `hoodie.write.concurrency.mode`
other than `SINGLE_WRITER` and `hoodie.write.lock.provider` other than
`InProcessLockProvider`, which it cannot honor. The lock does not make
concurrent writers safe, since it spans one process and planning reads a
snapshot taken before the request section; a second writer is refused instead:

- **Heartbeat.** The request section stores an empty
  `.hoodie/.heartbeat/{instant}` object before the requested file, as Java's
  `HoodieHeartbeatClient` does, and a background task stores it again every
  `hoodie.client.heartbeat.interval_in_ms` (default 60000), or every half
  expiry when one tolerable miss makes the expiry a single interval. The write
  deletes it once its instant completes, or when it fails. It expires once
  older than the interval times `hoodie.client.heartbeat.tolerable.misses`
  (default 10). A writer judges another writer's heartbeat by its own
  settings, as Java does, so every writer of a table must use the same
  interval and tolerable misses: a writer with a shorter expiry rolls back a
  write that is still running.
- **Start guard.** Eager rollback (§3.4) does not roll back a pending write
  whose heartbeat is live; the write that found it fails with
  `CoreError::WriteConflict`.
- **Post-fence check.** Once its fencing files are stored, a write lists the
  timeline again and fails with `WriteConflict` when it shows another pending
  write, or a completed write the plan did not see (a compaction completing on
  a merge-on-read table aside), removing its own fencing files. An instant of
  another action at the write's own instant time is another write's. Of two
  writes that overlap, at least one sees the other this way; both may fail.
- **Same instant time.** Two processes can mint the same instant time, and
  the heartbeat is named by the instant time alone. A write that loses a
  fencing file to another write of the same instant time (the requested file
  to one of its action, the metadata table's to one of another), or that the
  post-fence check refuses for one, fails with `WriteConflict`, stops
  refreshing the heartbeat without deleting it, and removes only the fencing
  files it stored.
- **Own expiry.** A write whose own heartbeat has not been stored within the
  expiry fails before the complete section, since another writer may be
  rolling it back.
- **Completion check.** In the complete section, right before it stores its
  completed instant, a write verb or staged commit lists the timeline and
  fails with `WriteConflict` when its inflight file is gone or a pending
  rollback targets it. It rolls back what it wrote to the metadata table, and
  a write verb deletes the data files it stored, since a rollback planned from
  the markers before a file was stored does not delete it; a staged commit
  leaves its files to the caller's rollback. An instant another commit
  completed meanwhile is refused too, with the metadata table left as that
  commit wrote it. The check narrows the window rather than closing it:
  completion and rollback in different processes are not mutually excluded.

This covers the data writes of the verbs above on table version 8 and later.
An instant started with `Table::start_commit` keeps a heartbeat the same way,
from before its requested file until it is committed or rolled back, so the
verbs refuse to roll it back while its heartbeat is live. `start_commit` applies
the start guard, the post-fence check and the same-instant-time rule too, but
rolls back no failed write: it passes over pending writes whose heartbeats it
found missing or expired, and the other open instants of its own `Table`
handle, and counts a completed write only at its own instant time
(`writer-spec.md`, Commit).
It does not cover table services: a compaction of the table, or of its
metadata table, keeps no heartbeat and makes no post-fence check, so one run
by another process can still race a write. A writer killed without cleanup
leaves a heartbeat that blocks other writers until it expires. Writers that
keep no heartbeat (Java in `EAGER` mode, older hudi-rs) are still rolled back
by, and still roll back, the writers that do.

### 3.3 Ordering and fencing

Writes are ordered so that readers can always fence correctly:

```
fencing files → data files and MDT files → MDT deltacommit → data commit
```

The fencing files include the MDT deltacommit's requested and inflight
files, stored once the data instant's requested file is. A write may store
its MDT files while its data files are stored: no reader trusts the MDT files
before the MDT deltacommit completes, nor the data files before the data
commit, and the MDT deltacommit is completed only once both are stored.

MDT reads are **fenced by the data timeline** through the reader's
`Table::valid_instant_timestamps` (Java `getValidInstantTimestamps`). The
reader admits completed actions on the active data timeline, including cleans,
and completed MDT deltacommits whose data instant is not pending. It also
accounts for bootstrap, rollback and restore instants. A crash between the MDT
deltacommit and the data commit leaves the data instant pending, so the reader
ignores that MDT update.

The reader builds this set without opening either archive. A completed clean
on the active data timeline still makes its file deletions visible if another
writer archives its MDT deltacommit before compaction. Conversely, an active
MDT deltacommit can admit an archived data instant because archival only moves
completed instants. If both timelines have archived the instant, readers skip
its unmerged log blocks (§5.1).

### 3.4 Markers and rollback

- Markers use the timeline-server-based **format** without a server (single
  node): `.hoodie/.temp/{instant}/MARKERS{N}` files listing
  `{partition}/{file}.marker.{CREATE|MERGE}` entries, written before any data
  file.
- Failed writes are rolled back **eagerly** on the next table load for write.
  A pending write is failed when its heartbeat (§3.2) is missing or expired,
  checked against a second listing, since a write that completed meanwhile has
  deleted its heartbeat. Markers identify files to delete, orphan MDT
  deltacommits are removed, the heartbeat is deleted, and a
  rollback plan + metadata (Avro OCF) are written like the Java writer's
  rollback action. The plan takes Java's table-version-8 marker-based shape
  (one request per file, absolute paths) and is persisted before any delete;
  a delete that leaves its file behind fails the rollback, and a pending
  rollback is resumed on its own instant by the next write.

### 3.5 LSM timeline archival

After each completed action (inside the second critical section), the data
timeline is archived when completed commits exceed `hoodie.keep.max.commits`
(default 30), retaining `hoodie.keep.min.commits` (default 20): the oldest
instants move into `.hoodie/timeline/history/` as `HoodieLSMTimelineInstant`
parquet files tracked by `manifest_N` + `_version_` files. Archival keeps
the last completed commit before the earliest pending write instant (including
Spark-scheduled compaction and clustering), so the reader's archival boundary
never passes a pending instant. Commit visibility never opens the history: an
instant below the earliest active instant counts as committed (Java's
`isBeforeTimelineStarts`), since archival only moves completed instants, and
the same rule admits MDT base files whose instant the MDT timeline has
archived. The instants that build an MDT partition sort before every other, so
they do not count as the earliest, and a pending one is refused by name. Slice planning on layout 2 reads it only to place the log file of an
archived delta commit that a later base slice follows, when the plans of the
active compactions after it cannot: it then reads the completion times of those
instants from the history files whose range holds them. The MDT's own
timeline is *not* archived yet. Like Java's archiver, this one keeps every data
commit from the first that completed after the latest MDT compaction was
requested, and archives nothing before the first MDT compaction: Java's MDT
archiver goes as far as the active data timeline, and a reader skips the MDT log
blocks of an instant that is active on neither timeline (§3.3). Archival of the
data timeline stops at the first completed savepoint.

## 4. Writing data

### 4.1 Verbs

| Verb | Semantics |
|------|-----------|
| `append` | Bulk-insert-like: new file groups per call, no index lookup, size-split into `hoodie.parquet.max.file.size` buckets. Below version 8, one base file per call on unpartitioned append-only tables (see §1). |
| `upsert` / `upsert_with` | Index-tagged updates + inserts. Updates rewrite their file group (COW) or append log blocks to their file slice (MOR). Inserts pack into existing small files first on COW; on MOR they always form new file groups (§4.3). |
| `update` | SQL-style column update on rows matching a filter. |
| `delete` / `delete_keys` | Filter- or key-based deletes. A file group left empty still receives an empty base file version so the deletion is durable for all readers. |
| `overwrite` | `INSERT_OVERWRITE_TABLE`: replaces all file groups via a replacecommit. |
| `dynamic_partition_overwrite` | `INSERT_OVERWRITE`: replaces only the partitions present in the input. |
| `compact` | MOR only: every latest file slice with log files gets a new base file of its merged rows under one compaction instant (§4.6). |
| `create_savepoint` / `delete_savepoint` | Savepoint a completed commit, or delete its savepoint (§4.7). |

### 4.2 Indexing

- **Record-level index (RLI)** in the MDT (10 shards, Java-compatible key
  hashing) is written and used for tagging by default.
- **SimpleIndex** (scan-based) is the fallback when RLI is unavailable.
- Locations found by the index are validated against the live file-system
  view, so records moved by clustering land in their new file groups.
- A file group that a pending clustering plan reads takes no write, because
  the clustering rewrites it from the slice its plan names. An upsert,
  update, delete or overwrite that would write to or replace one is refused,
  with an error naming the partition, the file group and the clustering
  instant (Java's default `SparkRejectUpdateStrategy`). The planned group is
  never written; a copy-on-write update or delete by filter learns which
  groups match only as it merges them, so it removes what it wrote to other
  groups before it fails, and a refused write leaves no instant behind. New inserts skip it when packing small files
  (`UpsertPartitioner#filterSmallFilesInClustering`), and compaction leaves it
  out (`BaseHoodieCompactionPlanGenerator`). The plans are those of the
  timeline the write listed when it started: a clustering another writer
  schedules while the write runs is a concurrent writer, which this check does
  not cover. Staged commits keep the stricter check of the writer spec.
- An upsert whose partition value differs from the indexed location moves
  the record: it is deleted from the old partition and inserted into the new
  one, with either index. Tagging is always global: Java's default index
  (`hoodie.index.type=SIMPLE`) is non-global and leaves a copy in each
  partition when a record moves partitions, and Java's RLI keeps the record in
  its old partition by default (`hoodie.record.index.update.partition.path=false`),
  so the same upserts can leave a different layout than a Spark writer would.
  When `hoodie.index.type` names a non-global index (`SIMPLE`, `BLOOM`,
  `BUCKET`, `RECORD_LEVEL_INDEX`), writes emit a warning (`hoodie.index.type`
  only controls whether Parquet base files carry a bloom filter).

### 4.3 Small-file packing and sizing

Upsert inserts follow the Java `UpsertPartitioner` model: file groups under
`hoodie.parquet.small.file.limit` (default 100 MB) absorb new inserts up to
`hoodie.parquet.max.file.size` (default 120 MB), using the average record
size estimated from commit history; the remainder splits into new file groups
of `hoodie.copyonwrite.insert.split.size` records (or auto-computed). On MOR,
inserts always go to new base file groups, never to log files, since Java's
SIMPLE and BLOOM indexes do not read log files.

### 4.4 Parallel write tasks

Data files are written on a task pool: encode work runs on blocking threads
and uploads run concurrently, bounded by `hoodie.write.task.parallelism`
(default `2 × cores`). Plans are computed sequentially, executed in parallel,
and assembled in plan order, so results are deterministic. An `append` builds
its record index entries while its data files are encoded and stored, and
puts the index logs only once every data file is in, keeping the order of
§3.3.

### 4.5 Schema handling

- Commit metadata records the **data schema** (no `_hoodie_*` meta fields).
- Incoming batches may differ from the table schema in nullability only
  (Spark evolves table schemas to all-nullable); such batches are aligned
  rather than rejected. Fixed-size lists are written as lists and list item
  fields are named `element`, as Java's Avro conversion reads them back.
  Name/type/order changes still error.
- Record keys: one or more key fields of string, boolean, or integer type.
  Several fields form a composite key encoded as Java's complex key
  generator does (`field:value` pairs joined by commas). Date, decimal,
  timestamp, and floating-point key fields are rejected, since Java writers
  store them in more than one form (`keygen/record_key.rs`).
- Base file footers carry the record-key bloom filter only when
  `hoodie.parquet.bloom.filter.enabled=true` or `hoodie.index.type` names a
  bloom index: the record index locates keys without it. A Java writer that
  tags with a BLOOM or SIMPLE index needs it set on tables hudi-rs writes.

### 4.6 Compaction

`Table::compact` schedules and executes in one call, since a single writer has
nothing to interleave between the two. The `.compaction.requested` instant
carries Java's `HoodieCompactionPlan` (one operation per file slice with log
files), the inflight file is empty, and the instant completes as a `commit`
whose metadata is marked `compacted` with operation `COMPACT`. Each file group
is read through the file group reader and written as a new base file by the
same merge workers copy-on-write upserts use; rows keep their
`_hoodie_commit_time`, so incremental reads see nothing new. The record index
is untouched, since no record changes file group.

Two triggers run it after a merge-on-read delta commit once the completed delta
commits since the latest compaction reach
`hoodie.compact.inline.max.delta.commits` (default 5), both off by default:
`hoodie.compact.inline` compacts in the write call, and
`hoodie.datasource.compaction.async.enable` compacts on a background task with
its own table handle while writes continue (`Table::await_compaction` waits for
it). The background task takes the table lock only for its two critical
sections like any write.

The plan is built under the table lock: a delta commit completing between the
listing and the minting would complete below the compaction instant and stay
on the superseded slice. A compaction a crash left pending is rolled back from
its markers before the next compaction plans; Java would re-run the plan
instead. Only plans marked `compactor=hudi-rs` in their `extraMetadata` are
rolled back, and a pending plan another engine scheduled fails the compaction.
Each write's eager rollback leaves pending compactions alone, so a background
compaction is never rolled back by a concurrent write of the same process.

### 4.7 Savepoints

A savepoint of commit `T` (Java `SavepointActionExecutor`) is
`{T}.savepoint.inflight`, empty, then `{T}_{completion}.savepoint` holding
`HoodieSavepointMetadata`: per partition, the base and log file names of the
latest file slice at or before `T`, planned as a snapshot read as of `T`.
`T` must be a completed commit on the active timeline without a savepoint. It is
refused in these cases, of which Java refuses only the first:

- The latest clean's earliest retained commit is after `T`.
- A clean that is pending or completed after `T` deletes a file the table held
  as of `T`: a file of a slice at or before `T` whose file group has no newer slice
  at or before `T` left and was not replaced by then. A clean by file versions
  records no earliest retained commit, and a later clean can retain more than an
  earlier one did. A clean by commits that was requested after `T` and retains `T`
  deletes no such file, so its files are not looked at. One by hours can: Hudi 0.14.0
  and older do not keep the slice a read as of the earliest retained commit uses, and
  an upgraded table can still have such a clean on its timeline.
- A clean deletes the directory of a partition where a commit requested after `T`,
  and before that clean completed (any so far, while it is pending), replaced a file
  group, or a pending clean is to delete one that holds files of `T`.
  Partitions nested in that directory count too.
  Java's cleaner deletes the directory of a partition with no live file group
  left, such as a dropped one, savepointed files included. Only the clean's plan
  names it.
- A clean that is completed after `T` deleted the directory of a partition, and a
  file the metadata table lists for `T` under that directory is not on storage.
  When Java's cleaner deletes the directory, the metadata table can still list
  partitions nested in it, and that partition too if the plan names none of its
  files, as when savepoints hold them all. Only partitions under such a directory
  are listed.
- A write requested before `T`, other than a compaction, is pending. Once
  complete, a read as of `T` uses its files, which the savepoint does not pin.
- A pending rollback or restore is to undo `T` or a commit before it. Java rolls
  back no commit that has a savepoint, so one of `T` could not finish, and by
  default Spark retries a rollback before each write. One of an earlier commit
  can delete files the savepoint lists.
- A commit completed after `T` though it was requested before it, or before `T`
  though requested after it, other than a merge-on-read compaction. A savepoint
  goes by requested time and Java's restore by completion time, so the restore
  would delete files the savepoint pins or keep files it does not.
- A completed merge-on-read compaction was requested while `T` was being written. The log
  files of `T` can then be in its file slice, which the savepoint does not list.

The plan runs unlocked. Under the table lock the timeline is listed again, the
create starts over if any clean, rollback or restore, or any instant at or before
`T`, changed, and both files are put create-if-absent. A commit that completes
after `T` in between does not matter, so a `T` taken as the latest commit may no
longer be that. An inflight file left by a crash pins nothing and is replaced by
the next create or removed by the next delete. Delete removes the completed file,
then the inflight one. Neither writes to the metadata table, as in Java. The
change is durable once its files are, so a timeline reload that fails afterwards
is only logged. A store can keep the completed file and still report a failure, so
after one the timeline is listed for that file, whose name holds the completion
time of this attempt.

A create whose caller stops waiting still finishes while its runtime runs, and
the lock is held until it is done. A store can finish a put whose caller
is gone, and a create that took the lock before that would write a second
savepoint of `T`, which one Spark delete does not remove. That can still happen
when the process ends during the put, or when the file lands after the listing that
follows a failed one.

Details of these checks:

- A savepoint file in the timeline layout 1 name form counts as a savepoint of
  `T`, as in Java.
- An instant before the active timeline counts as committed, as for reads.
- A pending rollback whose plan does not parse is ignored. Java skips or deletes
  it.
- Commits completed at the same time are ordered by requested time, as in Java.
- A file group replaced by a commit that is since archived counts as not
  replaced, so a `T` can be refused that no clean cut into. So can one after which a
  file group was both written and replaced in a directory that a clean then deleted.
  The first does not happen with a clean by commits that was requested after `T` and
  retains `T`.

Nothing else looks for files that are gone, as in Java, so a savepoint is created
that names a missing file or leaves it out in these cases:

- Something other than a clean deleted the file.
- A clean planned to delete the directory of a dropped partition, a commit wrote
  to that partition before the clean ran, and the clean deleted the new files too.
  They go unnoticed when nothing lists them any more: without a metadata table, or
  when the plan named a file of that partition, so that the clean removed the
  partition from the metadata table. They also go unnoticed when the clean completed
  before `T`, as only later cleans are looked at. The table's reads have lost those
  rows as well.
- A clean deleted the directory of a dropped partition without naming its files, as
  when a savepoint held them, and a restore then undid the drop. Nothing lists the
  partition any more, since a restore also removes missing files from the metadata
  table. Reads have lost those rows as well.
- The second case, with the clean archived by now. If a later commit replaced those
  files, reads of the latest commit are right, and only the savepoint lacks them.

Savepoints are written on table versions 8 and 9 only, and not on a table with
several base file formats or with an instant archived after a commit that is still
active, since files of either are missing from the listing. Java leaves the second
state with `hoodie.archive.beyond.savepoint=true`. An archived clean counts too,
so a table upgraded from version 6 can be refused until its older commits are
archived. A create that runs while another process archives can be refused too, as
the history is written before the active files are deleted; calling it again
helps. History files are matched by the two instants in their names. One that
names its newer instant first, as that upgrade can write, does not bound its
instants, so its rows are read. One whose name looks ordered can still hold a
newer instant than it names, which goes unnoticed: a savepoint is then allowed
although a commit after a still active one is archived, and leaves out that
commit's files, as reads of the table leave out its rows. Finding it would take
reading every history file.

## 5. Metadata table

The MDT is a MOR table at `.hoodie/metadata` (HFile base files, HFile-block
log files) with `hoodie.record.merge.mode=CUSTOM` and the payload-based merge
strategy id. Written partitions:

- **files** — per-partition file listings plus `__all_partitions__`.
- **column_stats** — per file × column, V2 encoding at table version 9
  (typed primitive wrappers + `valueType`) unless the index definition records
  V1 (a table upgraded from version 8), tight-bound. Columns follow Java's
  AVRO-record-type rules per index version (decimals and binary included; V1
  skips decimals outside `decimal(30,15)`), honor
  `hoodie.metadata.index.column.stats.column.list` and
  `...max.columns.to.index`, and are listed in the `column_stats` definition
  in `.hoodie/.index_defs/index.json`, which Spark requires before it uses
  the stats for data skipping.
- **partition_stats** — per partition × column, recomputed tight-bound on
  each write. The recompute fails the write when a surviving stat cannot be
  converted to the column's current type, rather than writing a tight bound
  it cannot compute.
- **record_index** — record key → file group location, 10 shards. A write
  adds one log block per shard it touches, holding an HFile of 1 MiB data
  blocks (Java's default `hoodie.hfile.block.size`) that are compressed in
  parallel, so a lookup inflates only the blocks its keys can be in.

A write to a table whose metadata table lists any other partition, or holds a
partitioned record index, fails with `Unsupported` before it requests an
instant, since those partitions would go stale. Writes are likewise refused
while `hoodie.table.metadata.partitions.inflight` is non-empty, e.g. while a
Spark async index build is unfinished.

Reading merges base HFile records with log records using
`MetadataPayloadMerger` (`metadata/payload_merger.rs`), the native equivalent
of Java's `HoodieMetadataPayload`: files-partition maps merge with tombstone
semantics, column/partition stats union ranges and sum counts unless the newer
record is tight-bound or a tombstone, record-index entries take the newest.
The merger is resolved from the MDT's declared merge-strategy id and errors on
anything unknown. Records decode with the **writer schema of the container
they came from** (base HFile or log block), so mixed-writer tables decode
correctly. A file slice merges to its base file's schema, so the writer uses
Java's metadata table writer schema: `HoodieMetadataRecord` with the five
`_hoodie_*` meta fields prepended, always null.

Metadata HFiles (bootstrap base files, HFile log blocks and compacted bases)
compress every block with the codec the write option
`hoodie.hfile.compression.algorithm` (Java's HFile compression key) names,
parsed as Java parses it: `GZ` when the value is absent or empty, otherwise a
Java codec name (`gz`, `none`, `snappy`, ...) in any case. Only `gz` and
`none` are accepted; any other value fails a create or write of a table with a
metadata table before anything is stored, because this crate's HFile reader
and released Java readers decode only NONE and GZ. A table without a metadata
table writes no HFile and does not check the value, as in Java. A write
resolves the codec once and uses it for its metadata compaction too. The
option is never stored in `hoodie.properties`: readers take the codec from
each file's trailer, so files of different codecs can coexist in a file slice.

### 5.1 Metadata table compaction

After a data write completes, still inside its completion critical section,
the writer compacts the metadata table once it holds
`hoodie.metadata.compact.max.delta.commits` (default 20, twice Java's) delta
commits since its latest compaction, and only while no data instant is pending:
a pending instant's metadata delta commit may have completed already, and
merging its logs would put a write that can still fail into a base file, while
leaving them out would lose them, since a log belongs to the slice of the last
compaction before its delta commit completed. Java instead schedules the
compaction 1 ms below the earliest pending data instant whose metadata delta
commit completed; that rule is not yet implemented here.

The compaction takes its instant before it checks for pending data instants
and lists the slices. A write from another process that stores its requested
file after the check then completes after that instant, so its logs belong to
the new slice. This relies on timeline times that are comparable between the
two hosts: their clocks differ by less than such a write takes until it reads
the clock for its metadata commit's completion time, they use the same time
zone, and local time does not go back, as it does when daylight saving ends.
After the listing the compaction looks for pending data instants again and does
not run if it would merge the logs of one.

The plan and the merge take exactly the logs whose delta commit completed before
the instant, as in Java's planner. The completion time comes from the active
metadata timeline or else from its history. A commit can be archived from both
active timelines before a compaction has merged it, when a writer archives it
from the data timeline without waiting for one: Java archives the metadata
timeline up to the first active data commit. A log whose instant is in neither
stays out. A history entry that has no completion time counts as completed at
its requested time, as in Java. Java 1.2.1 also leaves out an archived log that
sorts above its first active instant, which the instant of a partition build can
hold back, because it does not look such a log up in the history. The set of
instants whose blocks a reader accepts does not apply here: it comes from the
active timelines, and a block that the compaction leaves out is lost with the
slice. Every slice of the `files`, `column_stats`, `partition_stats` and
`record_index` partitions with such log files gets a new base HFile (1 MiB data
blocks), under a `compaction` instant with a `HoodieCompactionPlan` that
completes as a `commit`.

A base record no log block touches is copied as its key and value bytes
without being decoded.
A touched record merges with `HoodieMetadataPayload` semantics; for
`record_index` that is the newest record's bytes, so a record index compaction
decodes nothing. A key whose last record is a delete-block tombstone is
dropped. A merged stats record decoded from a millisecond value type is
written back with that type, as Java's merge keeps the newer record's. Records
written with a schema other than the output schema are refused, since generic
Avro resolution would retype stats bounds whose union branches share a shape;
base files are checked from their file info first, so a table whose metadata
an older Java release wrote skips compaction before anything is fenced. Each
slice is compacted in memory, two slices at a time. A crashed metadata
compaction is rolled back (its base files and fencing files deleted) before
the next one runs.

## 6. Query semantics (writer-relevant)

- **Snapshot / time-travel** reads resolve file slices as of the requested
  instant, honoring the archival floor.
- **Incremental** reads follow Hudi 1.x completion-time semantics: instants
  are selected by *completion* time in `(start, end]`; rows and MOR log blocks
  are then filtered by membership in the exact selected instant set. The
  default `end` is the greatest completion time, so it covers everything
  committed so far. This matches the Spark reader,
  including the boundary case where an instant's request time equals `start`
  but its completion is later.

## 7. Testing

### 7.1 Unit and integration tests (`cargo test -p hudi-core`)

Colocated unit tests plus dedicated integration suites under
`crates/core/tests/`:

| Suite | Covers |
|-------|--------|
| `table_write_tests.rs` | Verb semantics: append/upsert/update/delete/overwrite happy paths and edge cases (key uniqueness, schema validation, empty-group deletes, RLI consistency). |
| `table_write_lifecycle_tests.rs` | End-to-end verb lifecycles across COW/MOR × partitioned/unpartitioned. |
| `table_write_mdt_stats_tests.rs` | MDT population matrix: files/column_stats/partition_stats defaults and contents, bootstrap deltacommits, column selection rules, stats recompute. |
| `table_write_timeline_tests.rs` | Instant naming, completion times, fencing files, inflight/requested metadata, MDT fencing by the data timeline. |
| `table_write_rollback_tests.rs` | Marker writing, eager rollback of failed writes, orphan MDT cleanup, rollback plan/metadata files. |
| `table_write_archival_tests.rs` | LSM archival trigger/layout (`manifest_N`, `_version_`, level-0 parquet), reads spanning archived instants, MDT archival skip. |
| `table_write_savepoint_tests.rs` | Savepoint file lists (COW, MOR, across compaction and overwrite, metadata table on and off), refused commits, delete and recreate, crash leftovers, archival stopping at a savepoint. |
| `table_write_tv9_tests.rs` | Table-version 9 specifics: property keys, ordering fields, V2 stats encoding; tv8 byte-stability. |
| `table_write_sizing_tests.rs` | Small-file packing, insert bucket assignment, parallel/sequential write equivalence. |
| `table_read_tests.rs` | Read semantics against checked-in fixture tables, including completion-time incremental queries and manual-reader/table-read agreement. |

### 7.2 Spark-in-the-loop parity harness (`make parity`)

The acceptance gate for interop lives in
`crates/core/tests/spark_parity_tests.rs` + `scripts/parity/` and runs real
`spark-submit` jobs against a local Spark + Hudi bundle (env-gated on
`HUDI_SPARK_PARITY=1`; see `scripts/parity/README.md`). Scenarios:

- **A — rs writes → Spark reads**: COW/MOR × partitioned/unpartitioned;
  Spark reads run twice (with and without `hoodie.metadata.enable`) and fail
  on mismatch, so MDT interop bugs surface as read differences.
- **B — Spark writes → rs reads**: the same matrix, written by Spark.
- **C — Spark table services on rs tables**: Spark compaction (MOR),
  clustering and cleaning (COW) on rs-written tables, verified by both
  readers, **followed by rs writes on top of the compacted/clustered table**
  (updates must land in post-service file groups).
- **D — interleaved writers**: rs and Spark alternating writes on one table.
- **E — mixed workload at scale**: 36 commits of
  append/update/insert/delete cycles over 5 partitions and 30+ file groups,
  enough for LSM archival to kick in; verified via snapshot, time-travel,
  and incremental (open-ended and bounded) queries in both engines.
- **F — CDC-enabled Spark table**: rs snapshot reads tolerate CDC artifacts;
  Spark CDC reads sanity-checked. (CDC-format incremental queries in rs are
  not yet implemented.)
- **G — data skipping on rs stats**: rs appends out-of-range values to a
  Spark-created and to an rs-created partitioned table; filtered Spark reads
  with data skipping (column_stats + partition_stats pruning) must match the
  same reads without it.
- **I — Spark indexes on rs tables**: Spark upserts with SIMPLE, BLOOM, and
  GLOBAL_BLOOM indexes on rs-written COW/MOR tables find every key rs wrote
  and re-insert a key rs deleted without duplicates. These tables set
  `hoodie.parquet.bloom.filter.enabled=true`, since rs leaves the footer
  bloom filter out by default.
- **J — Spark SQL DML on rs tables**: Spark SQL UPDATE/DELETE/INSERT on
  rs-written COW/MOR tables in a non-default database, then rs writes on top.
- **K — rs compaction**: rs compacts an rs-written MOR table, and its handles
  compact the metadata table inline every two delta commits; Spark reads the
  result (snapshot and time travel, with and without the metadata table),
  upserts on the new base files, and rs then compacts Spark's log files. A
  pending rs compaction plan is read through by both engines and rolled back
  by the next rs compaction.
- **M — rs writes around a pending Spark clustering**: Spark schedules a
  clustering on an rs-written COW/MOR table; rs updates and deletes into the
  planned file group are refused, other writes and rs compaction go around
  it, and after Spark runs the clustering both engines read every write rs
  made.
- **N — savepoints**: Spark lists an rs savepoint, keeps its files through
  cleaning and archival, and restores the table to it, with and without the
  metadata table rs wrote (COW and MOR); rs lists a Spark savepoint, stops
  archival at it, and deletes it.

## 8. Module map

```
crates/core/src/write/
  mod.rs        shared helpers: write task pool, fencing, bookkeeping,
                schema alignment, log/parquet file tasks
  create.rs     Table::create builder, hoodie.properties, MDT bootstrap
  append.rs     append verb, instant time generation, parquet writer props
  rewrite/      upsert/update/delete/overwrite engines: mod.rs (instant
                request/complete helpers), cow.rs (COW rewrite groups),
                mor.rs (MOR delta logs), rows.rs (row selection and merging),
                validate.rs (write preconditions)
  sizing.rs     small-file packing: SizingConfig, insert bucket assignment
  metadata.rs   MDT updates: files, record_index, column/partition stats
  metadata_compaction.rs
                inline MDT compaction with byte-copied untouched records
  rewrite/compaction.rs
                MOR compaction: plan, merge workers, inline/async triggers
  markers.rs    marker files (timeline-server-based format)
  rollback.rs   eager rollback of failed writes
  archival.rs   LSM timeline archival
  savepoint.rs  create and delete savepoints
  lock.rs       LockProvider + InProcessLockProvider, refused lock settings
  heartbeat.rs  writer heartbeats (Java HoodieHeartbeatClient)
  keygen.rs     record keys and partition paths for write batches
                (key encoding shared with readers: crates/core/src/keygen/)

crates/core/src/metadata/
  payload_merger.rs   HoodieMetadataPayload-equivalent record merger
  merger.rs           files-partition base/log merge
  table/              MDT read paths, record encode/decode
```
