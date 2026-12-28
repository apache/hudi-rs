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

# Staged file-group write handles

Write handles stage files for engines that plan and commit Hudi writes. Each handle stages at most one file at an externally managed
instant. All three handles use the Parquet writer. Merge reuses the COW rewrite,
and append uses the existing log block framing. Runnable examples are in
[the Rust API documentation](../crates/core/src/write/rewrite/handles/mod.rs).

| Handle | Output | Flink operations |
|---|---|---|
| `CreateHandle` | New Parquet base file | Plain inserts, inserts into new groups during upsert, and partition or table overwrite |
| `MergeHandle` | A base file for a caller-selected slice or a new COW group | COW upsert, `UPDATE`, and `DELETE` |
| `AppendHandle` | New log file with data and delete blocks | MOR inserts into log files, `UPDATE`, and `DELETE` |

## Shared contract

- `XHandle::builder(base_uri)` accepts the resolved table/write options,
  storage options, and an injected object store through the same methods as
  `FileGroupReader::builder`. `with_data_schema(SchemaRef)` supplies the
  resolved table data schema before Hudi adds its generated metadata columns.
  The caller also supplies the requested instant, partition path, file ID,
  attempt-specific write token, and task partition ID. The task partition ID
  feeds `_hoodie_commit_seqno`.
- The caller plans these with public helpers.
  `hudi_core::keygen::partition_path_column` renders each row's partition
  path with the code the table's own writes use.
  `hudi_core::index::for_table_checked(&table)` with `tag_location` is the
  lookup the table's writes run for the file group holding each key (Java
  `HoodieIndex#tagLocation`), and `Table::get_file_slices` gives that file
  group's latest slice. `hudi_core::write::new_file_id` mints the ID of a new
  file group as the table's writes do. `hudi_core::write::make_write_token`
  builds Java's `FSUtils.makeWriteToken` token; the table's own writes use
  the fixed token `0-0-0` instead.
- `build()` validates the inputs and derives the table-relative `path()` using
  Java Hudi naming rules. It does not create the output. `close` stores the
  handle's marker before the file, unless `create_marker()`, which any
  handle offers to fail before encoding, already stored it. `Table::commit`
  writes the partition metafile; a
  caller that commits on its own writes it too. `build()` rejects an output
  path that matches any path in the supplied slice.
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
  The caller supplies a UTF-8 `_hoodie_record_key` column, built with
  `hudi_core::keygen::record_key_column` from the table's configs
  (`table.hudi_configs`, or the handle builder's resolved options) so keys
  match the table's key generator. The handle fills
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
  size estimate before the next batch. The caller opens a new handle
  when rolling over. `close().await` finalizes the file and returns
  a `WriteStatus` that wraps the existing Java-compatible `HoodieWriteStat`
  and exposes it through `stat()`. When the handle's options list the
  `column_stats` metadata table partition, create and merge statuses also
  carry the file's footer column ranges through `column_ranges()`, as Java's
  `HoodieWriteStat#getColumnStats`. A write failure invalidates the handle and
  fails the flush.
- The caller owns checkpoint recovery, index updates, and commit publication.
  A COW caller can publish through the `Table` commit API below, which
  reconciles abandoned files against markers; a caller that commits on its
  own reconciles them itself. A retried flush uses a new write token.
  For overwrite it sends the replacement scope to the coordinator separately
  from the stats, so a replace commit can retire file groups with zero new
  files. A status carries no record keys; a coordinator that updates a
  record index itself reads them from the staged files, as `Table::commit`
  does.

## Create

A create handle takes inserts for a new file group and writes a base file with
the table's Parquet options and Bloom footer settings. It uses the supplied
write token as-is. Delete-marked rows, including key-only deletes for fresh
buckets, are skipped and counted in `numDeletes`. A delete-only flush produces
an empty Parquet file with delete counts. An overwrite with no replacement
rows needs no create handle.

## Merge

A merge handle rewrites a supplied base file and rejects a slice with log
files; `with_empty_file_group()` below covers a group with no base file. The
base may come from an earlier committed instant or from an earlier flush
in the same instant. For a same-instant rewrite, `build()` derives the
next output token from the base filename. A matching bare token becomes
`writeToken-0`. A matching `writeToken-N` becomes `writeToken-(N+1)`.
Any other same-instant token is rejected. A rewrite of an older base file
uses the supplied token as-is.

Each status describes a single flush against its supplied base file. It
reports the new path, the input filename as `prevBaseFile`, and that flush's
counts.
The caller passes all statuses in flush order to `Table::commit`, which
merges them by partition and file ID as Flink's `WriteMetadataEvent#mergeWith`
does. It keeps the latest output path and `prevCommit`, the earliest
`prevBaseFile`, and sums the insert, update, and delete counts.

`close().await` returns `Option<WriteStatus>`, with `None` for a no-op.
Deleting the last row is a rewrite and produces a status.

`with_empty_file_group()` applies the first flush of an instant to a COW group
with no committed base file, as Flink does for the first write into a new
bucket. The builder then rejects a base file and uses the supplied write token
as-is. The output is the group's first base file, so the handle stores a
CREATE marker for `path()`, matching the IOType of Java's `FlinkCreateHandle`.
Each key keeps its winning operation under the table's merge mode and
ordering rules. Winning deletes write nothing and are counted in `numDeletes`,
as with a create handle. A flush whose every key ends deleted returns `None`
with no file. The status reports every written row as an insert with
`prevCommit` `null` and no `prevBaseFile`. A later flush in the same instant
passes this output as its base file, or uses `with_empty_file_group()` again
if every earlier flush returned `None`.

For a new group, use a create handle when the flush holds plain inserts, at
most one per key. Use `with_empty_file_group()` when it can hold several
mutations of a key or deletes, which it reduces to one winner per key.

## Append

An append handle can open a new log file from a base-and-log slice, a
log-only slice, or without a slice for a new file group. A supplied slice can
have a base instant later than the delta instant, as with concurrent compaction.
The caller supplies
the log version and advances it when rolling over within the same instant.
Data blocks use Parquet. The caller chooses a create handle for inserts that
must land in a base file.

By default, append reduces each key to its winning operation across all
batches using the table's merge mode and ordering rules, including
tie-breaking. `with_precombine(false)` keeps every input mutation instead and
leaves the merge to readers, as Flink does with `write.precombine=false`.
That is Flink's default except for COW upserts; the handle keeps precombine on
by default. Either way a flush emits at most one data block followed by at
most one delete block, and the data and delete rows keep their input order.
Alternating operations on different keys go into the same data and delete
blocks.

Without precombine, a key's upserts and deletes in one flush land in
different blocks, and readers apply the delete block last, as with Java's
`HoodieAppendHandle`. Under commit-time ordering the key's delete wins over
its upserts from that flush. Under event-time ordering it also wins when its
ordering value equals a later upsert's, or when it has no ordering value,
where precombine would have kept the later upsert. This describes file group
reader version 2, the default; version 1 can resolve ties within a flush
differently.

## Commit

A caller that stages files with create and merge handles on a COW table, or
create and append handles on a MOR table, publishes them through `Table`,
following Java's write client:

1. `start_commit(operation)` mints an instant under the table lock and fences
   it as requested, then inflight (`BaseHoodieWriteClient#startCommit`),
   recording the `WriteOperationType` in the inflight commit metadata. The
   action follows `CommitUtils#getCommitActionType`: `INSERT_OVERWRITE`,
   `INSERT_OVERWRITE_TABLE` and `DELETE_PARTITION` start a replacecommit
   whose requested file is a `HoodieRequestedReplaceMetadata` naming the
   operation, as the overwrite verbs write it, and the other operations a
   commit on a COW table and a deltacommit on a MOR table.
   `start_commit_with_options` also takes the partition paths an
   `INSERT_OVERWRITE` or a `DELETE_PARTITION` replaces, recorded as a JSON
   array under the requested file's `extraMetadata` entry `partitionPaths`,
   so every commit and recommit of the instant replaces the same ones. Before
   anything is stored it refuses partition paths for any other operation, a
   `DELETE_PARTITION` with none, and a partition path with an empty, `.` or
   `..` segment, an empty one on a partitioned table, or a non-empty one on
   an unpartitioned table. It does
   not roll back other pending instants, so the caller can start the next
   instant before it commits the current one. The instant is open in this process
   until it is committed or rolled back, or the `Table` that started it and its
   clones are dropped. While it is open, a write verb on any handle of the
   process refuses to roll it back; after that, the next one rolls it back and
   deletes its staged files, once its heartbeat has expired if it keeps one.
   When the inflight file's store fails, it deletes both files. Unless
   `hoodie.clean.failed.writes.policy` is `LAZY`, it lists the timeline beside
   the inflight file, and fails with `WriteConflict` when another instant has its
   instant time. It then deletes both files, as when that listing fails.
   Under `hoodie.clean.failed.writes.policy=LAZY`, as in Java, it also stores
   the instant's heartbeat, `.hoodie/.heartbeat/<instant>`, before the
   requested file, and keeps refreshing it
   past the call, until the instant is committed or rolled back. A call that
   fails deletes the heartbeat, and one dropped before it returns abandons it.
   Under that policy, and when a write verb is running or another handle has an
   instant open in the process, it then, like a write verb, fails with
   `WriteConflict` when another writer's pending instant is open in the process
   or has a live heartbeat, and when the timeline, listed again once its
   fencing files are stored, shows another pending write; it then removes its
   fencing files. When this later listing fails, the call fails and leaves them:
   the instant stays pending, without a heartbeat, for the next write verb to
   roll back. Unlike a verb, it rolls back no failed write, since the
   caller may start an instant before it recommits the ones it checkpointed:
   pending writes that were not open in the process and whose heartbeats were
   missing or expired at the start, and the other open instants of the same
   `Table` handle, do not count, and as nothing is planned yet, writes
   completed meanwhile are not checked, except one at the call's own instant
   time. A call that loses its instant time to another writer that minted the
   same one, as two processes can, fails with `WriteConflict` and leaves the
   heartbeat, which is named by the instant time alone, to that writer.
2. Each handle stores a direct marker for its `path()` before the file, in
   `close` unless `create_marker()` already did: CREATE for create and append
   handles (Java `WriteMarkers#createLogMarkerIfNotExists` for log files),
   MERGE for merge handles, except CREATE with `with_empty_file_group()`.
3. `commit(instant, statuses, schema, options)` takes every flush's `WriteStatus` in
   flush order and merges a file group's statuses as above. Before any side
   effect it drops a repeated status and refuses a status of another
   instant, two different statuses of one file, statuses of a file group
   that do not chain (each later flush merged from the file the earlier one
   wrote), and a merge from a base file that is not older than the instant.
   Each log file keeps its own delta write stat, as the append handle
   reports it (Java's version 8 `HoodieAppendHandle`: `prevCommit` is the
   instant, `baseFile` is empty, and `logFiles` names the log). On a MOR
   table it refuses a status merged from a base file: Java merges into a
   small base file there, but the merge handle rewrites only COW base files.
   It then opens the instant on this `Table` handle if it is not, starting its
   heartbeat under the LAZY policy,
   and fails with `WriteConflict` if the heartbeat it keeps has expired
   (`WriterHeartbeatUtils#abortIfHeartbeatExpired`).
   Under the table lock it checks that the instant is inflight and that the
   table's files can be read as `schema`: against the schema of the latest
   completed commit that records one, as Java's `TableSchemaResolver` finds
   it, every column is kept, with the same type, an Avro promotion, or a
   struct or list whose children are (matched by exact name), and a new
   column is nullable. This is Java's `HoodieTable#validateSchema` with
   `hoodie.avro.schema.validate`; by default Java refuses only a dropped
   column. A refused schema stores nothing. A column the table declares
   nullable is recorded nullable. When the metadata table is enabled, it rolls back whatever an
   earlier attempt left on the metadata table for the instant, fenced or
   completed, and fences its
   deltacommit anew. It then deletes marked files that no merged status
   names (`HoodieTable#reconcileAgainstMarkers`), writes partition metafiles,
   and updates the metadata table `files` partition, log files included,
   and the other partitions the table keeps, as described below. Under the
   lock again it
   checks that the instant is still inflight, that no pending rollback
   targets it, that no completed replacecommit retired a file group it
   writes, and that each file group's
   latest completed base file is the status's `prevBaseFile`, or that a new
   file group has no completed base or log file. A log is checked only
   against replacecommits: on the version 8 timeline it attaches to the file
   slice its completion time falls in, so a compaction requested or completed
   since it started does not conflict with it. Nor does another open
   instant's log in the same file group, as under Java's NBCC; Java's OCC
   refuses that (`SimpleConcurrentFileWritesConflictResolutionStrategy`).
   On a COW table a log status is refused. A partition where it merges is
   listed on every commit. The file IDs of a partition where it only creates
   file groups are listed once per `Table` handle, then kept current from the
   base and log files in the commit metadata of commits, deltacommits and
   replacecommits that complete later; any other completed
   action, or any instant leaving the timeline, makes the next commit list
   again. A file a handle writes under an instant that has already
   completed is not in that commit's metadata, so once a handle has cached
   the partition it is not treated as a committed file group, as with Java's
   orphan files. On a refusal it rolls back what it wrote to the metadata
   table and leaves the instant inflight. Then it
   completes the metadata table deltacommit and the instant, and deletes the
   instant's markers and heartbeat. A commit that finds the instant completed
   or gone deletes the heartbeat too. The commit metadata records the operation from the
   inflight file, and `options.extra_metadata` under its `schema` entry, as
   `CommitUtils#buildMetadata` orders them. An inflight instant with no
   recorded operation is refused, and so is one a pending rollback targets,
   checked again under the lock before the commit completes and once more
   right before the completed instant is stored; that refusal fails with
   `WriteConflict` and also deletes the heartbeat, since the instant can no
   longer commit. A
   rollback plan that cannot be read fails the commit. An instant that a
   write verb on the same handle, or a clone of it, is still writing is
   refused with `WriteConflict`, and so is one whose instant time another
   action has too, before the commit deletes anything (`writer-design.md`).
4. A replacecommit records `partitionToReplaceFileIds`, read under the
   first table lock before the metadata table is touched, from the timeline
   as it is then: for `INSERT_OVERWRITE` the latest file groups of the
   recorded partition paths when given (Java's static overwrite,
   `SparkInsertOverwriteCommitActionExecutor#getPartitionToReplacedFileIds`),
   so an overwrite with no statuses still replaces them and a status in
   another partition stays a plain insert, and otherwise of the partitions
   the statuses write; for `INSERT_OVERWRITE_TABLE` those of every
   partition the table lists, from the metadata table when it is enabled
   and from storage otherwise (`FSUtils#getAllPartitionPaths`); and for
   `DELETE_PARTITION` those of the recorded partition paths
   (`SparkDeletePartitionCommitActionExecutor`). Only the named partitions
   are listed, except for `INSERT_OVERWRITE_TABLE`. Every such partition
   keeps an entry when it has no file group, as in Java. On a copy-on-write
   table (on a merge-on-read table every such group stays in and
   conflicts), a file group that a commit completed after the instant was
   requested created (its write stat's `prevCommit` is `null`, or that
   commit itself with no `prevBaseFile` when it merged into the group again)
   is left out:
   the overwrite did not read it, and it survives, as when Java lists the
   partition before that commit completes. A replacecommit's new file
   groups, the output of another overwrite or a clustering, stay in and
   conflict. Before any side effect it
   refuses a status merged from a base file or a log (an overwrite writes
   only new file groups), any status of a `DELETE_PARTITION`, and a
   `DELETE_PARTITION` whose requested file records no partition paths,
   including an empty or unreadable one another writer stored.
   Under the second lock it refuses the commit when a commit, deltacommit or
   replacecommit that completed after the instant was requested wrote or
   replaced a file group it replaces
   (`SimpleConcurrentFileWritesConflictResolutionStrategy`, with compactions
   left out on a merge-on-read table), whether that commit was requested
   before or after it. A file group created between the two locks is not
   among the replaced ones either, and survives. Replaced
   files stay listed in the metadata table's `files` partition until clean,
   as with the overwrite verbs.

   Under both locks, a replacecommit, or a commit with a status merged from
   a base file or a log status, is refused while any clustering is pending:
   Java refuses to replace or write a file group a pending clustering plan
   reads
   (`DeletePartitionUtils#checkForPendingTableServiceActions` and the
   pending clustering candidates of its conflict resolution), and a staged
   commit does not read clustering plans. A pending clustering is a
   `.clustering.*` instant.
5. `pending_commits()` lists inflight commit or deltacommit, and
   replacecommit, instants, including those other writers left behind.
   `has_live_heartbeat(instant)` tells whether one's heartbeat is live: stored
   and no older than the expiry, as Java's
   `HoodieHeartbeatClient#isHeartbeatExpired` judges it, negated. A missing
   heartbeat is not live, and a heartbeat the same handle keeps is judged by
   that handle's record of its last refresh. A writer, of this crate or Java,
   keeps a heartbeat only under the `LAZY` failed writes cleaning policy.
   Without one, the instant is live to the handles of the process that has it
   open, and to every other process it reads as not live, which does not mean
   that its writer has stopped.
6. `recommit(instant, statuses, schema, options)` completes an inflight instant
   from the statuses the caller checkpointed (`WriteStatus` serializes), as
   Flink's coordinator recommits an instant on restore. It first opens the
   instant on the handle and, under the LAZY policy, restarts its heartbeat, as
   the coordinator does (`restartHeartbeat`), so no write of this process, nor
   a writer that reads the heartbeat after that, rolls the instant back. It
   fails if a status's file is missing, before it touches the metadata table.
   On a completed instant, it reads the completed commit file, and when that
   holds every file of the statuses, deletes the markers and the heartbeat, and
   returns success. When no completed commit at the instant time holds them,
   another process completed a write of its own there, or the instant was
   committed with other statuses: it fails with `WriteConflict` and keeps the
   markers. On a table without a metadata table, readers count the files of the
   refused statuses, since their instant time is that of a completed commit, so
   a caller that writes the rows again can store them twice. Given no statuses,
   it takes the completed instant for its own without reading it. The table
   lock is in-process, so `recommit` requires the writer that started the
   instant to have stopped.
7. `rollback(instant)` rolls back one pending write instant
   (`BaseHoodieWriteClient#rollback`): it deletes the files its markers name
   and its metadata table writes, removes the instant, and completes a
   rollback instant. Like Java, it returns `false` when no write is pending
   at the instant. A rollback a crash left pending on the instant is
   resumed. Other open instants and their rollbacks are left as they are.
   Unlike Java, a completed instant is not rolled back. It stops the
   heartbeat it keeps for the instant and deletes the heartbeat file. As in
   Java, it does not read the heartbeat, so it can roll back an instant of a
   writer that stopped before its heartbeat expired; the table lock is
   in-process, so the writer that started the instant must have stopped. An
   instant that a write verb on the same handle, or a clone of it, is still
   writing is refused with `WriteConflict`, and so is one whose instant time
   another action has too, as when two processes start writes in the same
   millisecond: the markers may be the other write's. If neither write
   completes, the next write that rolls failed writes back removes the files of
   both. If the other completes, those of the refused one stay.

A caller that acknowledges files before the commit keeps their statuses
durable and calls `recommit` for each instant it checkpointed after a
restart, and rolls back the instants it did not checkpoint once their
writers have stopped, which `has_live_heartbeat` tells for another process's
instant when its writer keeps a heartbeat. The heartbeat is named by the instant alone, so a writer restarted
after a crash finds its own instants live until their heartbeats expire. A
failed commit
leaves the staged files in place. Two open instants that merge into, or
create, the same file group conflict: the second to commit fails and stays
inflight, and the caller rolls it back and merges again from the first one's
output under a newer instant, since an instant may only merge from a base
file older than itself. Two open instants that append logs to one file group
do not conflict (step 3). A refusal caused by another writer is a
`CoreError::WriteConflict` whose reason says whether the instant is still the
caller's, which the timeline cannot tell after a restart: `ConflictingWrite`
for a file group conflict, where the instant is the caller's to roll back,
and `InstantLost` when the instant is not inflight or a pending rollback
targets it, where the caller does not recommit it, finishes a pending
rollback with `rollback`, and writes again under a new instant; an instant
the caller completed itself is done, and `recommit` returns it.
This check is narrower than Java's OCC conflict resolution: it compares base
files, file IDs and replaced file groups only.

Besides `files`, a commit on a COW table updates `record_index`,
`column_stats` and `partition_stats` through the metadata table writer the
write verbs use, with records derived from the staged files as Java's
`BaseRecordIndexer#convertMetadataToRecordIndexRecords` derives them from
commit metadata. These records come from base files only, so a MOR table, and
a replacecommit, are refused before any side effect when the metadata table
holds any of the three partitions: a deltacommit's log files, and the file
groups a replacecommit replaces, would leave them stale. A new file group's
record keys are inserts. A merged file group's inserts and deletes are the
keys only its new or only its previous base file holds, read from the files'
`_hoodie_record_key` columns before any side effect; a merge that reports no
inserts and no deletes is not read. An
updated key writes no `record_index` record, as in Java, where the write verbs
write one at its unchanged location. A key deleted from one file group and
inserted into another keeps the insert, and a key inserted into two file
groups fails the commit. A key's delete and its insert elsewhere belong in one
commit: split over two instants that complete out of order, the delete wins.
Each file's column ranges come from its status, or from its footer for a
status whose ranges are missing, do not parse, or leave out an indexed column.
Partition stats are recomputed over the latest file slices once the commit
has reloaded its timeline, leaving out the base files the merges replaced.
Readers order metadata table records by requested instant, so a write that
completes while an earlier-requested commit, delta commit, replace commit,
compaction, clustering or log compaction is pending writes partition stats
that widen the records before them instead of replacing them. A staged commit
decides from the timeline it lists after fencing its metadata table
deltacommit; the write verbs and compaction decide from the timeline they list
as they start, before minting their instant, so an instant another writer
mints in between is not seen. Concurrent writers on one table are outside the
single-writer model (#1294).

While an instant is open, the Rust write verbs such as `append`, on any `Table`
handle of the process including the one that started the instant, fail with
`WriteConflict` rather than roll it back. A write verb in another process rolls
it back and deletes its staged files, and its commit then fails, unless the
instant keeps a heartbeat and it is live. So a caller that keeps instants open
while another hudi-rs process may write to the table sets
`hoodie.clean.failed.writes.policy=LAZY` in the options of its handles. A Java
writer under that policy neither rolls the instant back nor fails when it starts
(`writer-design.md` §3.2). The rest of this section is about
instants that keep a heartbeat. A Java writer with the EAGER failed-writes
cleaning policy ignores heartbeats and still rolls back every open instant.
A writer judges a heartbeat by its own `hoodie.client.heartbeat.interval_in_ms`
and `hoodie.client.heartbeat.tolerable.misses`, so every writer of a table must
use the same values; one with a shorter expiry rolls back a write that is still
running.
The heartbeat is refreshed on the Tokio runtime that started it: a
current-thread runtime left idle between calls refreshes nothing, so the
heartbeat expires, other writers roll the instant back, and its commit
fails. A `Table` dropped with instants open stops refreshing their
heartbeats and leaves their files, so other writers roll them back once the
heartbeats expire. Metadata table compaction is skipped while any instant is
pending, so a caller that always keeps an instant open defers it.

Staged commits support one writer process per table. The heartbeat lets a
restarted writer recover its own instant once the process that started it is
gone, and keeps a cleanup rollback off an instant that is still being written;
it does not make concurrent writer processes safe. The table lock is
in-process, and a commit checks its heartbeat under the lock right before its
completed instant is stored, but a process stalled past its heartbeat's expiry
after that check can still complete an instant another process has recovered
or rolled back meanwhile; only one process may recover a table's instants. A
heartbeat refresh that does not finish within an interval counts as one missed
beat rather than holding up the next. Completion fenced across processes is not
yet implemented.

A handle that finds an instant's heartbeat expired does not commit the
instant, as Java's `WriterHeartbeatUtils.abortIfHeartbeatExpired` aborts: another
writer may already be rolling it back. The instant is recovered with
`recommit`, as after a restart; while the handle still keeps the expired
heartbeat, which a refusal before the table lock leaves, only another handle
can, so a store stall longer than the expiry stops that handle's commits of
the instant.
