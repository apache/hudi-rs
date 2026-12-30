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

# hudi-rs Reader Design

hudi-rs implements a **native, Arrow-first read path** for Apache Hudi tables. It plans the file
slices of a read from the timeline and the file listing, merges log records over base files, and
returns Arrow record batches. This document explains why the read path in `crates/core/src/` and
`crates/datafusion/src/` is built the way it is: the rules it keeps, the reasons for them, and the
places that are easy to break. Section 17 maps each module to the section that explains it.

1. [Scope and principles](#1-scope-and-principles)
2. [Commit visibility](#2-commit-visibility)
3. [Snapshot, time travel and incremental windows](#3-snapshot-time-travel-and-incremental-windows)
4. [Listing files: storage and the metadata table](#4-listing-files-storage-and-the-metadata-table)
5. [Pruning](#5-pruning)
6. [Reader versions and merge mode](#6-reader-versions-and-merge-mode)
7. [Reading a base file](#7-reading-a-base-file)
8. [Scanning log files](#8-scanning-log-files)
9. [Record buffers](#9-record-buffers)
10. [Which record wins](#10-which-record-wins)
11. [Partial updates](#11-partial-updates)
12. [Memory: the spill map and admission](#12-memory-the-spill-map-and-admission)
13. [Schema on read](#13-schema-on-read)
14. [Streaming output and read statistics](#14-streaming-output-and-read-statistics)
15. [Storage reads](#15-storage-reads)
16. [Changelog reads and DataFusion](#16-changelog-reads-and-datafusion)
17. [Module map](#17-module-map)

## 1. Scope and principles

### 1.1 Scope

**In scope**

- Snapshot reads of the latest commit, time travel to a timestamp or a version, and incremental
  reads of a window (section 3).
- Changelog reads and change data capture splits, planned by a caller that owns the timeline
  (section 16).
- `COPY_ON_WRITE` and `MERGE_ON_READ` tables, and read-optimized reads, which ignore the log files.
- Table version 6 with timeline layout 1, and table versions 8 and 9 with timeline layout 2.
- Base files in Parquet, HFile and Lance (section 7). Lance needs the `lance` feature. ORC is
  refused.
- The two versions of the file group reader (section 6).
- The metadata table as the source of file listings and of the indexes that prune files (sections 4
  and 5).
- The DataFusion scan (section 16).

**Documented elsewhere**

- How to use the reader, with its options and its API: [`reader-spec.md`](reader-spec.md).
- Writes: [`writer-design.md`](writer-design.md).

**Refused**

- Bootstrap skeleton files (section 3.11).
- Schema-on-read evolution (section 13).
- A merge by a payload class that this crate has no merger for (section 6).

### 1.2 The merge-on-read engine follows Java Hudi

`file_group/reader_v2/` is file group reader version 2, the merge-on-read engine.
It mirrors Java's package `org.apache.hudi.common.table.read`.
`HoodieFileGroupReader` (`file_group/reader_v2/engine.rs`) is the counterpart of the Java class of
the same name.

Some items exist only to match Java, or have only tests as callers.
Each one carries its own `#[expect(dead_code, reason = ..)]` or `#[cfg(test)]`, and the module has
no blanket `allow(dead_code)`.
An item that is dead by mistake therefore still warns.
An item that gains a caller leaves an `expect` that is not fulfilled, and `make check` fails until
it is removed.

The engine differs from Java on purpose where Java's shape serves something that does not exist
here:

- `ReaderContext` (`file_group/reader_v2/reader_context.rs`) is a plain data struct, while Java's
  `HoodieReaderContext` is an abstract class that each engine extends. Java needs the engine there
  because its records are engine objects. Here every engine receives Arrow batches, so only the
  settings are left.
- The context is shared as an `Arc` and is not changed in place. Where Java calls
  `HoodieReaderContext#setSchemaHandler`, `HoodieFileGroupReader::new` clones the context, sets the
  prepared schema handler on the copy and shares that copy. The record buffer and the log scan
  therefore see the same schema handler, with its `DeleteContext`, as the engine does.

A reader serves one read.
`open_stream` and `read` take the output converter, and a merging read also moves the record buffer
into the returned stream, so a second read needs a new reader.

`HoodieFileGroupReader` has two callers.
`FileGroupReader` (`file_group/reader.rs`) reaches it through `file_group/reader_v2/adapter.rs`
(section 6), and the metadata table's reader constructs it directly (section 4).
The builder exists only for tests.

### 1.3 Refuse, or read and report

A read that asks for something this reader cannot do is refused with an error that names it, unless
the rows stay correct without it.
An error is better than wrong rows that nobody notices.

A read that succeeds but may differ from what another reader returns is reported.
`report_for_read` (`file_group/reader_v2/gaps.rs`) logs a warning for each variant of the `Gap` enum
that applies, so that the difference is visible.
The enum holds only gaps that are open: a gap that is closed loses its variant, and a new one gets a
variant and a test of how it is handled.
A behavior that is refused does not belong there, because its error already reports it.

Both gaps are about a merge by record position that a read asked for and did not get:

| Variant | Meaning |
|---|---|
| `PositionBasedMergeDeclined` | The setup chose a merge by key for the slice, for example because the base file's name gives no instant or the base file is not Parquet. |
| `PositionBasedMergeAbandonedMidScan` | The scan started by position and went over to keys at a log block whose positions were not usable (section 9). |

They are separate because the second has its cause in the data, where the setup check saw nothing
wrong.

A merge by key returns the same rows as a merge by position unless the file group holds duplicate
record keys.
Java's `PositionBasedFileGroupRecordBuffer` goes over to keys for the same blocks, so the change
during the scan is not a difference from Java in itself.
It is reported because the read does not do what it was asked to do, and with duplicate keys that
changes the rows.

When a gap is reported:

- After the log scan and before the first row, because only the state of the buffer after the scan
  tells the two gaps apart. The call is in `init_record_iterators`
  (`file_group/reader_v2/engine.rs`) and not in `read`, so that a streaming read reports as well.
- When either `ReaderParameters::use_record_position` or
  `ReaderContext::should_merge_use_record_position` is set. Both count as asking.
- Never for a slice without log files. Such a slice merges nothing, and the warning would otherwise
  appear on every base-only read of the table.

### 1.4 The metadata payload inside the reader

`file_group/reader_v2/metadata_merger.rs` holds what the engine knows about the metadata table's
payload class and its columns, such as `filesystemMetadata`.
Elsewhere the engine takes the merger from this module, or only tests whether a table is a metadata
table and whether the read is of its `files` partition.
The merge itself is not a special case elsewhere, because it implements the generic
`BufferedRecordMerger`, which a second custom payload would implement as well.

The module sits inside the reader because the merge mode and the schema are resolved before any
record is read, and both need to know the merger.
`file_group/reader_v2/resolver.rs` and `file_group/reader_v2/schema_handler.rs` call
`resolve_custom_merger` at that point.

Moving the module out would mean passing a merger into the reader at construction and through its
setup.
With one custom payload that buys only a moved file and one more parameter, and it becomes worth
doing when there is a second.
The cost of the present place is that a second payload cannot be added without a change in this
directory.

### 1.5 Bootstrap tables

A read that needs a bootstrap merge is refused. Section 3.11 gives the reason and the checks.

## 2. Commit visibility

### 2.1 The rule

A data file is readable only when the commit that wrote it is committed. An instant is committed
when its requested time is in the completed set of the active timeline, **or** when it sorts below
the archival boundary and is not pending. `CompletionTimeView::is_committed`
(`timeline/completion_time.rs`) states the rule and `TimelineView` (`timeline/view.rs`) implements
it. It has the shape of Java's `BaseHoodieTimeline#containsOrBeforeTimelineStarts`, which is
`containsInstant(ts) || isBeforeTimelineStarts(ts)`. Two details differ:

- **The boundary.** Java's file system view takes the first completed commit or pending compaction.
  hudi-rs takes the first commit in any state and leaves out partition builds (2.2).
- **The match.** Java's `containsInstant` also accepts a 17-digit time that ends in `000` for an
  instant that is listed with 14 digits. `TimelineView` compares the exact strings.

Both halves are needed:

- The completed set alone drops the files of every archived commit, which the active timeline does
  not list.
- The boundary alone admits the files of a commit that is active and never completed.

The second half is sound because archival moves only completed instants and never moves past the
oldest pending one.

Gotcha: a test for a completion time cannot replace the rule, for two reasons. Timeline layout 1
records no completion times. On layout 2 the map from requested to completion time is built from the
active timeline, so the test would also discard the files of archived commits. `TimelineView`
therefore fills its set of completed requested times on both layouts and keeps the completion map
apart from it.

Both ways of listing files apply the rule to the instant in the file name:
`file_groups_from_files_partition_records` (`file_group/builder.rs`) for the metadata table, and
`file_groups_from_listing` (`table/listing.rs`) for storage.

### 2.2 The archival boundary

The boundary is the smallest requested time of an active commit, delta commit or replace commit, in
**every** state. Over completed instants alone it would lie above a pending instant that sorts
first, and the files of that instant would read as archived and so as committed. This is why
`Timeline::new_from_storage` (`timeline/mod.rs`) lists the active timeline in every state.

`Timeline` holds two boundaries, both set in `set_active_instants`:

| Field | Taken over | Used by |
|---|---|---|
| `earliest_active_instant` | commits, delta commits, replace commits | the log-block gate (2.5), the refusals of incremental windows (3.7), the check that a metadata table is not past the snapshot (4.6) |
| `earliest_active_non_build` | the same, without the instants that build a metadata table partition | file visibility, through `create_view_as_of`, and the checks of index partitions (4.7) |

The instant of a partition build starts with `SOLO_COMMIT_TIMESTAMP` (`metadata/table/mod.rs`). It
sorts below every other instant whenever it was made, so an active build says nothing about how far
archival has come.

Gotcha: a pending partition build or compaction can sort below the file visibility boundary, which
leaves both out. `TimelineView::is_committed` therefore refuses the instants in `pending_instants`
and `pending_compactions` by name.

Gotcha: a pending clustering on layout 2 and a pending log compaction are in neither of these sets
and do not count for the boundary, because `Action` (`timeline/instant.rs`) has no `clustering` and
no `logcompaction`. When a plan lists storage and the view has a boundary, the files that such an
instant has written so far are kept out only while a commit requested before it is still active. The
metadata table does not list them (section 4.4).

A view without a boundary treats archived files as uncommitted. `TimelineView::new` builds such a
view, and so does a timeline with no active instant that sets the boundary. This is the conservative
direction: the other choice treats uncommitted files as archived.

`CommittedInstants` (`write/metadata.rs`) applies the same rule to the base files of a metadata
table partition. A crash before a compaction completes can leave a base file that nothing committed.
Admitting it would hide the committed slice and silently drop the log files of that slice that are
still live. Partition builds reuse their instants after archival, so the boundary does not order the
builds among themselves either.

### 2.3 One listing answers every question

One listing of the active timeline yields the completed commits, both boundaries, the pending
instants and `ListedInstants` (`timeline/mod.rs`). `is_committed` combines these values, and values
from different listings could disagree about one instant.

A reload refreshes all of them together (`Timeline::reload_completed_commits_from`). Archival that
runs inside a write raises the boundary. A reload that kept the old one would leave the newly
archived instants neither in the completed set nor below the boundary, and their file groups would
disappear from the next read without an error.

Pending means that an instant has no completed state, which `set_active_instants` computes by
subtraction. An instant is listed once for every state file it has, so without the subtraction every
committed instant would also read as inflight, and the log-block gate would reject the whole
timeline.

The timeline is loaded once when a `Table` is built, and every read of that handle is pinned to the
commits of that listing. A write that finishes while a read runs is not visible to it. Commits of
other writers need a new handle, while a write through the handle reloads its timeline.

The bytes of a completed instant file are safe to keep on layout 2 (`CompletedInstantFiles`,
`timeline/loader.rs`), because the file is created once, under a name that holds its completion
time, and is never written again. Gotcha: bytes are kept only when they end a whole Avro block
(`ends_a_whole_avro_block`), because a store can list a file before its writer has closed it.

### 2.4 Which actions count

`DEFAULT_LOADING_ACTIONS` (`timeline/mod.rs`) names the actions that commits are taken from: commit,
delta commit and replace commit. The list is a correctness decision, because
`Timeline::completion_gate_inputs` derives the committed set of the log scan from it. An action
outside the list that wrote data or delete log blocks would have its rows dropped from a
merge-on-read read silently, since the gate excludes and does not error.

- **The three names cover every action that writes such blocks.** A compaction completes as a
  commit, a clustering as a replace commit and a log compaction as a delta commit. Java builds its
  gate from the same actions, through `getCommitsTimeline()`, but with another boundary (2.5).
- **Rollbacks, restores, cleans and savepoints are left out on purpose.** They are not commits, and
  adding one would put it in `completed_commits` and change every read. They are loaded only through
  a selector that names them.
- **A pending compaction is listed but kept out of the commit sets.** It is in
  `pending_compactions`, apart from `pending_instants` and both boundaries, because those feed the
  log-block gate and Java's commits timeline does not contain a pending compaction.
  `Action::Compaction` (`timeline/instant.rs`) names only the pending states, since the completed
  instant is a commit that also keeps its requested and inflight `compaction` files.

`ListedInstants::pending` covers every action, unlike `Timeline::pending_instants`. The valid
instants of the metadata table need the wide set (section 4), while widening the narrow one would
make the log-block gate reject blocks it has to admit. `instant_file_times` (`timeline/loader.rs`)
reads the wide set from the structure of the file names, so an action without an `Action` in this
crate, such as indexing, counts too.

Gotcha: only a file with an exact completed extension ends the pending state. A leftover temporary
file such as `{ts}.clean.requested.<uuid>` must not make a clean look complete and expose its
metadata table update. A bare `{ts}.inflight` is the inflight file of a commit.

### 2.5 Log files and the blocks in them

A log file is readable when the instant in its name is committed **or is a pending compaction**
(`LogFile::is_readable`, `file_group/log_file/mod.rs`). Below table version 8 the log scan also
checks each data and delete block.

**Pending compactions.** Below table version 8 the instant in a log file's name is the base instant
of its slice. A scheduled compaction opens a new slice, so writes made while it is pending name the
compaction's instant. Java admits those files with `filterCompletedAndCompactionInstants` and merges
them into the slice before the compaction (`AbstractTableFileSystemView#fetchMergedFileSlice`),
which is also where `FileGroup::add_log_file` (`file_group/mod.rs`) puts them. A failed write among
them is excluded block by block in the log scan.

**The check per block, below version 8.** The file name does not say which delta commit wrote a
block, so an admitted file can hold blocks of a writer that never committed. When another writer
commits later, such a block sorts below the latest instant, and neither the check for later instants
nor the instant range excludes it. Without a rollback block in the log, only the completion gate
does. `Table::completion_gate_inputs` (`table/mod.rs`) supplies its inputs, `CompletionGateInputs`
(`file_group/reader_v2/reader_context.rs`). Java's `BaseHoodieLogRecordReader#scanInternal` runs the
same check, also only below version 8. Section 8 describes the gate itself. About its inputs:

- `archived_boundary` is `earliest_active_instant`. Without it an instant has to be in
  `completed_instants`. When both are empty the inputs count as missing, and the gate admits every
  block (section 8).
- `inflight_instants` matches Java's check of two sets, and decides no case for the inputs that
  `Timeline` builds: a pending instant is not in the completed set, and the boundary is a minimum
  that includes it. A producer whose two sets overlap would need it. Java needs its second set,
  because its boundary is the first completed commit, and a pending commit can sort below that. The
  set holds only inflight instants, so Java admits the blocks of a commit that is only requested and
  sorts below the boundary. The gate here excludes them.
- The gate covers incremental reads as well as snapshot reads. It only excludes blocks, so it cannot
  admit one that another check rejected.
- `CompletionGateInputs` is defined beside `ReaderContext`, which holds it as a field. Defined with
  the scanner, it would make the two modules import each other.

**From version 8 the file name decides.** The name carries the delta commit that wrote the file, and
the timeline records completion times, so a file of an uncommitted delta commit is dropped when the
slice is built, and the gate gets no inputs.

A table upgraded from version 6 can still have log files that are named by the base instant. Java's
upgrade first rolls back the failed writes and then compacts a merge-on-read table, before it
changes the version (`UpgradeDowngradeUtils#rollbackFailedWritesAndCompact`). The compaction takes
the latest slice of each file group, so that slice has no such log file afterwards. The plan
(`BaseHoodieCompactionPlanGenerator#generateCompactionPlan`) leaves out these, and their log files
keep their version 6 names:

- file groups in a pending compaction or a pending clustering, which the upgrade of a data table
  neither runs nor rolls back (`BaseHoodieTableServiceClient#getInstantsToRollback`);
- older slices and replaced file groups, which time travel can read until the cleaner removes them.

Gotcha: such a log file is admitted by its base instant, and nothing checks the instants of its
blocks. That no failed write is read from it rests on the rollback of that write, before the upgrade
or as its first step. On version 6 a rollback deletes a log file whose name carries the failed
instant, and appends a rollback block for the others (`RollbackHelperV1`), which the log scan
applies on every table version (8.3). The read does not verify that each of these files got its
rollback block. The upgrade of a data table does not roll back a pending log compaction, which is
not on Java's commits timeline, so nothing excludes a block that one has already written.

Where a pending commit has completed commits after it and no heartbeat, the rollback is refused
(`BaseRollbackActionExecutor#validateRollbackCommitSequence`) and the upgrade stops.

**Reads without the gate.** Below table version 8 these can return rows of a delta commit that never
completed:

- A slice that reader version 1 serves, because the gate is part of the version 2 log scan.
- A reader built without a `Table`, which has no timeline to take the inputs from:
  `FileGroupReader::new_with_options` and `new_with_resolved_options` (`file_group/reader.rs`), and
  a caller that was given only file paths, such as the C++ bridge.

Gotcha: every read path of `Table` has to go through `finish_reader` (`table/mod.rs`), which sets
both the data schema and the gate inputs. Without the schema an evolved table reads against the
schema of its base file, and without the gate inputs the scan admits uncommitted blocks. Both return
rows that look right.

### 2.6 Placing a log file in a slice

A log file with a completion time belongs to the slice with the largest base instant at or below
that completion time (`FileGroup::add_log_file`, `file_group/mod.rs`), as in Java's
`HoodieFileGroup#getBaseInstantTime`. The requested time cannot stand in for it: a delta commit can
be requested before a compaction and complete after it, and the compaction then does not hold its
changes. A log file without a completion time is placed by its requested time.

`FileGroup::add_log_files` sorts the log files first, by the instant in the name. Placement looks at
the slices already present, and a directory listing returns files in any order. A log file added
before an earlier one would open a slice of its own, which splits a file group without a base file
in two, and a read as of an instant would then see only the later half.

Gotcha: a file group with log files and no base file is a normal state, and dropping it loses every
record in the group (`assemble_file_groups`, `file_group/builder.rs`). Inserts that go straight to a
log file create one: Flink ingestion, the first write of a bucket index to a bucket, and any
merge-on-read file group before its first compaction.

### 2.7 Log files of archived delta commits

On layout 2, `TimelineView::place_archived_log_files` (`timeline/view.rs`) moves the log file of an
archived delta commit to the slice that its completion time falls in. The active timeline has no
completion time for it, and its requested time can put it in the wrong slice.

Archival orders instants by requested time, so a delta commit requested before a compaction of its
file group and completed after it can be archived while the compaction stays active. Placed by
requested time, its log file joins the slice before the compaction, and a read of the later slice
loses its rows. Java gets the right placement from the completion times that
`CompletionTimeQueryViewV2` reads out of the archived history.

Only a log file with no completion time, below the boundary, and followed by a slice with a base
file can move (`FileGroup::archived_log_files_to_place`). A read of base files alone skips the
placement.

**Compaction plans decide first**, because they are cheaper to read than the history
(`slice_by_compaction_plans`, `timeline/log_placement.rs`). A plan compacts the slice before its
base, and lists the log files of that slice that completed before the compaction was requested, as
Java's `BaseHoodieCompactionPlanGenerator` writes it. A listed log file therefore stays in that
slice. One that is not listed completed later and belongs to the plan's own slice or a later one, so
the walk goes on to the next plan and reads it only then.

**The history decides where the plans cannot.** The argument holds only while each plan compacted
the slice the walk is at. These break the chain:

- a slice that is not listed, for example one the cleaner removed while it kept an older slice;
- a plan without an operation for the file group;
- a plan that is gone;
- a base file that no active compaction wrote.

Only the history files whose names cover the instants left over are read, with the exception in 2.8.

`LogPlacementCache` is kept across timeline reloads and clones of the handle, because neither a plan
nor an archived completion time changes once it is written. It does not store that a plan was
missing, and `retain_plans` limits it to the compactions that are still active.

### 2.8 Reading the archived history

A read takes three things from the archive: whether it holds any archive file
(`TimelineLoader::has_archived_instants`, `timeline/loader.rs`), the completion times, and whether
an archived instant can add rows (3.7). Only `timeline/lsm_tree.rs` reads the content of the history
files.

Gotcha: `TimelineLoader::load_archived_instants` returns no instants on
either layout, and a caller must not read the empty result as "no archived instants in this range".
Layout 2 returns an empty list outright. Layout 1 tries to parse the names of the archive files as
instants, but Hudi stores archived instants as records inside those files, so nothing parses.

- **`_version_` can be missing or unreadable for a moment**, because Java deletes the file and
  writes it again. The reader then takes the highest `manifest_N` it can list, as
  `LSMTimeline#latestSnapshotVersion` does.
- **A failed read is tried once more when `_version_` has moved** (`read_current_history`), because
  a newer version may have removed the files of the older one.
- **An archived instant without a completion time** counts as completed at its requested time, as in
  `CompletionTimeQueryViewV2#setCompletionTime`.
- **The name of a history file is not always a range.** Java names a file by the first and last rows
  of its batch, and an upgrade from table version 6 can write the newer instant first. Such a name
  bounds nothing, so the file is read for every lookup (`file_range`, `lookup_range`). A name in the
  right order can still miss instants when the rows between are not sorted, and nothing in the name
  shows it.
- **A history column with an unknown string layout is an error.** Read as empty, it would look like
  a history without the instant.

### 2.9 Instants as strings

Instants are compared as strings, as in Java. The order of the timeline, the selection of commits by
requested time and `InstantRange::is_in_range` compare them through `instant_time_sort_key`
(`timeline/instant.rs`), which reads a time with only seconds (14 digits) as its first millisecond.
Java does not pad and compares the plain strings (`InstantComparison#compareTimestamps`). hudi-rs
does the same in other places, among them commit visibility, completion times and the check of a
time-travel timestamp (3.8).

Milliseconds since the epoch are not a safe order: a local time that a clock change skipped maps to
a time after the ones that follow the gap.

`local_to_utc` still has to resolve such times, so that a commit made then parses. It follows Java's
`LocalDateTime#atZone`: the earlier of two repeated hours, and for a skipped hour the offset from
before the gap.

Three instants are valid although they are not dates: `INIT_INSTANT_TS`,
`METADATA_BOOTSTRAP_INSTANT_TS` and `FULL_BOOTSTRAP_INSTANT_TS`, as in Java's `HoodieTimeline`. Java
admits them by name before it parses anything (`HoodieSqlCommonUtils#validateInstant`).
`Instant::parse_datetime` does too, and gives them the first milliseconds of the epoch.

Gotcha: the length check is not relaxed for other 14-digit values. One that is not a date is
malformed, and read as milliseconds since the epoch it would move by centuries without an error. The
metadata table uses epoch milliseconds with zeros in front to 17 digits, which parse as such.

## 3. Snapshot, time travel and incremental windows

### 3.1 One place resolves the options

Every public read of `Table` resolves its options in `prepare_reader_options` (`table/mod.rs`):
`read`, `read_stream`, `get_file_slices`, `get_file_slices_stream` and
`create_file_group_reader_with_options`. A direct read, a caller that plans slices by hand and the
DataFusion scan then give the same answer for the same options. A step done inside only one read
path would give them different answers for one window. Without options,
`create_file_group_reader_with_options` resolves nothing, and its reader has no end bound (3.10).

Options of the other query type are removed first (`ReadOptions::with_sanitized_timestamps`,
`config/read_options.rs`). `HudiInternalConfig::AsOfVersion` (`config/internal.rs`) is removed when
the caller set it, because only the resolution step may set it.

"Latest" is the latest requested time for a snapshot, and the greatest completion time for the
default end of an incremental window (`get_latest_completion_time_as_option`, `timeline/mod.rs`).
The maximum is taken over all completed commits, because commits need not complete in the order they
were requested. An end at the latest requested time would leave out the newest commit, which
completed later than it was requested. Layout 1 has no completion times, so there the default end is
the latest requested time.

### 3.2 What a window bounds

An incremental window is `(start, end]`. The start is exclusive, so a consumer can pass the greatest
completion time it has read as the next start and get only commits that complete later. The end is
inclusive, so the default end takes in the newest commit.

Which time of a commit the bounds compare with depends on the read and the timeline layout:

| Read | Layout 1 | Layout 2 |
|---|---|---|
| Incremental window | requested time | **completion time** |
| Snapshot, time travel | requested time | requested time |

**On layout 2 a window bounds completion times**, because a commit becomes visible when it
completes. A commit requested before the window that completes inside it is a change in that window,
and this is the usual shape of a slow or concurrent write. A window over requested times would skip
it, and a consumer that moves forward by completion time never comes back for it. Java does the same
in `IncrementalQueryAnalyzer` with `CompletionTimeQueryViewV2#getInstantTimes`.

**On layout 1 a window bounds requested times**, because layout 1 records no completion times.

**Snapshot and time-travel bounds are requested times on both layouts.** Ranging on completion time
would exclude the newest commit from a snapshot as of itself, and also the replace commit that takes
overwritten file groups out of the snapshot. `TimelineSelector` (`timeline/selector.rs`) therefore
ranges on completion time only for an incremental window.

`select_by_completion_time` scans all completed commits, because they are sorted by requested time.
The scan is short, since the archival settings bound the active timeline. A commit without a
completion time is judged by its requested time and is not dropped.

### 3.3 One translation of the window

`Table::resolve_incremental_window` (`table/mod.rs`) is the only place that translates a window to
requested times. The translation is needed because everything below the row mask, which base file
and which log blocks to read, is a decision about requested times: a file name and a block header
carry requested times. It produces three things:

1. **The set of requested times of the commits the window admits**
   (`HudiInternalConfig::IncrementalInstantTimes`). `_hoodie_commit_time` holds requested times, so
   rows are matched by membership in this set and not by comparing them with the caller's bounds.
   The set also filters log blocks before the merge.
2. **A start and an end over the requested times of those commits**, which choose base files.
3. **The end of the window as the caller gave it** (`HudiInternalConfig::IncrementalWindowEnd`), for
   planning the file slices (3.4).

Gotcha: translating a window twice selects nothing, because the second translation compares
requested times with completion times. The single translation point exists to prevent that. For the
same reason:

- `Timeline::get_file_groups_between` (`timeline/mod.rs`) selects commits by requested time, since
  its bounds are already translated.
- `Table::incremental_window_end` returns an error for options that were not resolved, and does not
  fall back to their start and end.

A window that admits no commit keeps its bounds as given and gets an empty set, which admits
nothing.

The translated start steps just below the first admitted commit, because the start is exclusive
(`instant_time_minus_one`). The step is taken on the time and not on the digits. Subtracting one
from the number can borrow across fields and give a second of 99, which sorts correctly but does not
parse, and some consumers of the bound parse it. An instant that is not a date, such as one in epoch
milliseconds, is decremented as a number, with zeros in front, because a change of width would
change how it sorts. A zero or a value that is not a number stays as it is.

### 3.4 Planning the slices of a window

The slices of a window are planned on a timeline cut at the end the caller gave
(`Timeline::as_of_completion_time`, `timeline/mod.rs`). A commit requested before the translated end
can complete after the window. The row mask drops its rows, so a slice built from its files would
lose the rows that it rewrote. The file groups that such a commit replaced are also still live at
the end of the window.

This cut is not a second translation, because it reads the caller's bound and not the translated
one. It limits only the completed commits. The pending instants and the listing stay those of the
handle, because the log-block gate and the valid instants of the metadata table have to see the full
timeline.

The commits in the window say which file groups changed, not which slices to read. A delta commit
that only appends names no base file, and a commit that wrote a base file does not know the log
files that came after it. The plan therefore takes, for every touched file group, the slice that is
live at the end of the window. This is why `file_groups_from_commit_metadata_with_estimator`
(`file_group/builder.rs`) reports a log file without a base file in the same commit as an
`UnattachedLogFile`, which carries only the identity of its file group. A file group that a commit
inside the window replaced is left out.

### 3.5 Base files, log blocks and rows

An incremental read narrows at three levels, each with its own test. In reader version 2 they are:

| Level | Test | When |
|---|---|---|
| Base file | the instant in the file name against the translated bounds | before the merge |
| Log block | the instant in the block header against the exact set | before the merge |
| Row | `_hoodie_commit_time` against the exact set | after the merge |

**A base file is kept or dropped as a whole** (`base_file_in_range`,
`file_group/reader_v2/engine.rs`), because it belongs to one commit. When the read has a required
schema the test comes before the file is opened, so an excluded file costs no request for its data.

- Java decides per row: when the read has an instant range,
  `HoodieReaderContext#applyInstantRangeFilter` compares each base row's `_hoodie_commit_time` with
  it before the merge. That column is null on a table with `hoodie.populate.meta.fields=false`, so
  the same test here would drop every base row of a file whose instant is in range, without an
  error.
- The metadata table is exempt, as in Java.
- A base file whose instant is not known is kept, because there is nothing to compare.
- An instant that does not parse is compared as a string (`InstantRange::is_in_range_lexicographic`,
  `timeline/selector.rs`), as Java's `InstantComparison` compares every instant. Instants have a
  fixed numeric format, so the string order is the time order. Keeping the file without a comparison
  would let rows from outside the window into the read.

**Log blocks use the exact set and base files keep the bounds**, which `ReaderContext`
(`file_group/reader_v2/reader_context.rs`) holds apart as `log_instant_range` and `instant_range`. A
compacted base file holds records of earlier instants, so testing its own instant against an exact
set would drop records that belong to the read. The log scan falls back to `instant_range` when
there is no exact set (`Builder::build`, `file_group/reader_v2/merged_log_record_reader.rs`), unless
its caller sets a range itself.

**Rows are filtered after the merge** (`apply_commit_time_filter`, `file_group/reader.rs`), in both
reader versions, by the exact set when there is one and by the bounds otherwise. A base file written
by a compaction holds the rows of every commit it merged, and the commit time of a merged row is the
one of the winning record, so it is final only then. A record updated several times in the window
therefore gives its latest state in the window and not its history.

Some base rows are also filtered by commit time before that. Version 1 has no test on the base file
and filters the base rows before the merge (`read_base_file_eager`, `file_group/reader.rs`). A
`skip_merge` read, which merges nothing, filters them in the engine (`open_unmerged`,
`file_group/reader_v2/engine.rs`).

**`_hoodie_commit_time` joins the required schema only when the range has a start or admits by
membership** (`InstantRange::is_bounded_below`). The resolver sets a range on every read, but a
snapshot's range has only an end and excludes nothing that the file slice holds, so reading the
column for it would decode a string per row for no use.

**An incremental read is refused on a table without meta fields** (`require_commit_metadata`,
`file_group/incremental.rs`), because `_hoodie_commit_time` is the only record of which rows of a
rewritten file a commit changed. Java's `IncrementalRelationV1`, `IncrementalRelationV2` and the two
merge-on-read relations refuse it too. `FileGroupReader` makes the same check, because a reader
built without a `Table` would otherwise answer a window with every row.

### 3.6 Exact sets and ranges

`InstantRange` (`timeline/selector.rs`) can hold an exact set of instants in place of bounds, like
Java's `RangeType.EXACT_MATCH`. A set is needed wherever the admitted instants have holes.

The valid instants of the metadata table (section 4) are such a set. They leave out a pending
instant that has valid ones on both sides, and contain indexing delta commits that the data timeline
does not have. Bounds over them would admit the blocks of the pending instant. In a partition such
as `column_stats` those blocks carry wrong statistics, which prune files that match, and the read
returns a wrong result without an error.

When a set is present the bounds are ignored, and membership is tested before anything is parsed.
Without a set, `is_in_range` parses an instant only to refuse malformed input and compares by
`instant_time_sort_key` (section 2).

Gotcha: a start at or below `EARLIEST_START_TIMESTAMP` means "from the beginning" and is not a bound
(`lower_bound`). The bootstrap instants sort below that value, so a literal bound would leave them
out. A start of any other width stays a bound and is compared as a string.

### 3.7 Refusals below the active timeline

A window that starts below the active timeline is refused when the table has archived instants
(`refuse_window_predating_active_timeline`, `table/mod.rs`). Archived instants are not read, so such
a window would return only the changes of the active commits, and the consumer could not see that
some are missing. Java's `IncrementalQueryAnalyzer` reads the archived timeline for this case, and
its Spark relations can fall back to a scan of the whole table. Neither is implemented here.

**The refusal does not fire when nothing can be missing.** An empty window misses nothing wherever
it lies, and it is judged with the same comparison as the selector uses. A table that never archived
misses nothing either, although a window without a start begins below every instant.

**Some windows are refused although they miss nothing**, because the boundary is a requested time
and this check does not read archived completion times:

- a window that starts at or after the completion of the last archived commit;
- any window that starts before the active timeline of a version 6 table whose archive holds only
  cleans or rollbacks, since Java archives those on their own schedule.

The error names the way out: a snapshot read, followed by incremental reads from the latest
completion time. On layout 2 it also offers a window that starts at the boundary. On layout 1 it
does not, because the start is exclusive and bounds requested times, so that window would leave out
the commit at the boundary.

**On layout 2 a window that starts at or after the boundary can still miss an archived commit.** The
window bounds completion times and the boundary is a requested time, so an instant requested before
every active one can complete after some of them. `refuse_window_an_archived_instant_completed_in`
refuses the window when an archived instant that can add rows completed inside it (`adds_rows`,
`timeline/lsm_tree.rs`):

| Archived action | Adds rows |
|---|---|
| clean, rollback, savepoint, restore, indexing, compaction, log compaction | no |
| `commit`, `deltacommit` | only when the instant has no plan |
| `replacecommit` | yes: an insert overwrite adds rows and looks the same as a clustering here |
| unknown action, or a history without the action column | yes |

The plan decides because Java archives an instant under its completed action
(`MetadataConversionUtils#createLSMTimelineInstant`), so an archived `commit` or `deltacommit` is a
compaction or a log compaction exactly when its plan is set.

Gotcha: the lookup assumes that an instant runs for at most about a day (`archive_lookup_start`),
and one that ran for longer can be missed without an error. `CompletionTimeQueryViewV2` makes the
same assumption. Two hours are added here for clock changes.

The result of the lookup is kept with the listing of the timeline. Everything a listing shows as
archived was in the history before it left the active timeline, so a later history adds nothing that
a window on this listing can miss. A reload can raise the boundary, so it starts with an empty
result. The lookup reads nothing when the window is empty or starts more than the assumed day after
the boundary. Otherwise the first window on a listing pays for the read: the archive listing, the
version file and manifest, and the time and action columns of the history files in question. The
plan column is read only for a file with a `commit` or `deltacommit` that completed past the
boundary.

Gotcha: none of these checks covers a table archived beyond a savepoint. Its archived and active
commits interleave, so an archived commit requested after the savepointed one sorts above the
earliest active instant. It is then neither looked for nor treated as committed, and any read, a
snapshot included, can miss its rows without an error
([#1267](https://github.com/apache/hudi-rs/issues/1267)).

### 3.8 Time travel

A time-travel timestamp is refused when the latest completed clean may have deleted data it needs
(`Timeline::validate_timestamp_as_of`, `timeline/mod.rs`). Without the check the read would skip
every file group the clean emptied and return the rest as if it were the whole table.

The bound is the clean's earliest commit to retain. A clean with `KEEP_LATEST_FILE_VERSIONS` records
none, and the first completed commit of the active timeline is then the bound. Java's
`TimelineUtils#validateTimestampAsOf` takes the same two bounds from the latest clean. Java also
refuses a timestamp at or after the first incomplete commit that is not a clustering, and hudi-rs
does not.

The clean comes from the listing the handle was opened on, so the check and the plan see the same
timeline. A read of the latest commit skips the check, because a clean always keeps what the latest
commit needs.

A time-travel read uses the schema of the last commit it includes that has one (`schema_instants`,
`data_schema_at`, `table/mod.rs`). Earlier commits are tried in turn, then the create schema, then
the current schema.

### 3.9 Reading as of a version

A version is a position in the order of the completed commits (`commits_in_version_order`,
`table/mod.rs`). `Table::get_history` numbers the commits as `resolve_as_of_version` counts them.

- **On layout 2 the order is by completion time**, so an async compaction that completes late takes
  the next number and no earlier version moves.
- **On layout 1 the order is by requested time**, and only commits before the earliest pending
  instant get a number. A pending instant takes a place below the later commits once it completes,
  which would renumber them. Gotcha: a pending log compaction is not counted as pending there, so
  its completion as a delta commit at its requested time does renumber the versions after it.
- **A version is refused when the table has archived instants of any action**, because the number of
  commits before the active timeline is then not known. The archive is not read to tell whether it
  holds commits.

A read as of a version is resolved to a timestamp and the version itself. The timestamp is the
greatest requested time among the versions up to it. It cannot stand in for the version, because it
bounds requested times, and a commit requested earlier can complete after the version. The version
makes the plan treat exactly the commits up to it as completed.

Such a read leaves out every commit after the version, which changes two decisions in
`get_snapshot_file_slices`:

- **The check against the cleaner.** The cleaner keeps the newest slice of each file group from
  before its earliest commit to retain. When the earliest left-out commit was requested before the
  timestamp, it must therefore be no earlier than the retained one, and the bound for the check
  moves down to it. A clean that recorded no commit to retain kept only the newest file versions it
  saw, so the read is refused when the earliest left-out commit was requested before that clean.
- **The record index and the secondary index.** They already reflect the left-out commits, so
  neither is used for any version but the latest.

### 3.10 File group readers without a table

A reader built with `FileGroupReader::new_with_resolved_options` (`file_group/reader.rs`) takes its
bounds as **requested times on every layout** and translates nothing. It has no timeline, so it
cannot know which commits a completion-time window admits.

- **On layout 1** the bounds are exact.
- **On layout 2** no range of requested times is exact, because a commit requested inside the range
  can complete after the window ends. The caller passes the admitted instants with
  `with_incremental_instant_times`, or filters `_hoodie_commit_time` itself.
- **`hoodie.read.as.of.timestamp` is rejected**, because nothing in the reader would honor it.
- **A snapshot read has to pass its instant as the end bound**, or the log scan admits the blocks of
  a delta commit that is still being written.

For a caller of `FileGroupReader` an absent end means unbounded (6.6).

### 3.11 Bootstrap skeletons

A read that needs a bootstrap merge is refused. The skeleton file of a metadata-only bootstrap holds
only the Hudi meta fields, and the data columns are in the source file. Read alone, it gives rows
with null data columns. For the merge, Java's `FileGroupReaderSchemaHandler#prepareRequiredSchema`
puts the meta columns before the data columns, and that reordering is not implemented here.

There are three checks, for three kinds of caller:

- `refuse_bootstrap_skeletons` (`table/mod.rs`) refuses the file slices that `Table` plans when one
  has a skeleton as its base file.
- `FileGroupReader::refuse_bootstrap_skeleton` (`file_group/reader.rs`) refuses a read of a skeleton
  by its path, before it reaches the engine. The engine would not refuse it, because
  `resolve_reader_context` (`file_group/reader_v2/resolver.rs`) always sets `needs_bootstrap_merge`
  and `has_bootstrap_base_file` to false.
- `HoodieFileGroupReader::new` (`file_group/reader_v2/engine.rs`) refuses a context with
  `needs_bootstrap_merge`, which protects against a caller that builds its own context.

The first two share one test, `is_bootstrap_skeleton` (`table/mod.rs`). It needs a bootstrap base
path in the table config as well as the reserved instant.

## 4. Listing files: storage and the metadata table

### 4.1 Which source lists the files

A read lists files from the metadata table when the table has one, and from storage otherwise. The
table has one (`is_metadata_table_enabled`, `metadata/table/mod.rs`) when its version is 8 or higher
and either `hoodie.metadata.enable` is true or `hoodie.table.metadata.partitions` contains `files`.
Log files from either listing are placed into slices by the rule in section 2.6.

`hoodie.metadata.enable=false` turns the metadata table off for reads only. `for_read`
(`table/mod.rs`) works on a copy of the configs, so a write through the same handle still keeps the
metadata table up to date.

A metadata table that cannot be opened, or that has moved past the snapshot (section 4.6), costs
speed and not correctness: the plan logs a warning and lists storage. An error while reading `files`
records is returned. An error in `column_stats` makes the plan read footers instead, and an error in
an index costs it only pruning (sections 5.4 and 5.7).

The metadata table and its valid instants (section 4.4) travel together as one `MetadataListing`
(`table/fs_view.rs`). Passed apart, a caller could supply the table without the set, and an empty
set admits no log block: the strongest filter there is, although it looks like no filter. The data
table builds the set, because it holds both timelines and the file system view holds only the
metadata table.

### 4.2 Finding partitions in storage

A directory is a partition when it holds a partition metadata file (`partitions_from`,
`table/listing.rs`). One without the file is still a partition when it has no subdirectories and is
not inside a partition or inside a metadata directory of another table format.

- `_delta_log` and `metadata` can be such metadata directories and can also be the names of real
  partitions, so they need the file to count.
- The top-level `.hoodie` directory is never a partition.
- Java's `FileSystemBackedTableMetadata` requires the file and does not look below a partition, so
  it misses `2024/01` when `2024` is a partition too.

One parallelism limit holds for the whole walk, because a limit for each top-level directory would
multiply the listings in flight. A permit is held only around the listing itself, so a parent never
holds budget that its children need. Results are collected as they finish and sorted afterwards,
which keeps the order and lets a failed listing end the read at once.

A file name that is neither a base file nor parses as a log file is skipped with a warning, because
change data log files are not supported here.

### 4.3 Slice order, streaming and the schema history

`Table::get_file_slices` (`table/mod.rs`) returns slices sorted by partition and file id, since the
order of the maps that hold them is not stable.

`Table::get_file_slices_stream` promises no order. It finds all partitions in storage first and then
yields slices as the partition listings finish. Two plans are complete before the first slice
instead: one from the metadata table, so that the use of an index stays the same, and one as of a
version, because it needs the commits of that version.

`ensure_readable_schema_history` (`table/mod.rs`) refuses a table whose columns were renamed or
whose names were used again. Older base files keep the old names, so a read by name would return
null or the values of another column. In a snapshot plan the check runs beside the plan, and its
refusal is reported before an error of the plan, because it names the real reason.

### 4.4 Which metadata log blocks are valid

The metadata table commits before the data table does, so a completed metadata delta commit does not
prove that its data commit completed. A read therefore takes log blocks only from an exact set of
instants (`collect_valid_instants`, `metadata/table/mod.rs`), as Java's
`HoodieTableMetadataUtil#getValidInstantTimestamps` does. The set has holes, and members outside the
data timeline, so a range cannot replace it. It has five sources:

1. Every completed instant of the data timeline, of every action. A clean is part of it, because it
   can stay on the data timeline after its metadata delta commit is archived.
2. Every completed metadata delta commit whose instant is not pending on the data timeline
   (`valid_from_mdt_delta_commits`). A pending data instant means that the data write failed after
   its metadata commit, and those blocks must not be read. An indexing delta commit has no data
   instant and is valid. An archived data instant leaves its blocks readable, because archival never
   moves a pending instant.
3. The commits that rollbacks and restores of the data table rolled back. Their blocks were written,
   rolled back and applied again, so leaving them out drops records that are there.
4. The rollbacks and restores of the metadata table itself.
5. The metadata delta commits outside the data timeline, whose instants start with
   `SOLO_COMMIT_TIMESTAMP`.

Gotcha: the pending instants of source 2 must cover every action. A compaction or a clean that
crashed leaves a `.compaction.inflight` or `.clean.inflight` file, and a pending set of only
commits, delta commits and replace commits would admit its metadata.

When both the data instant and the metadata delta commit are archived, blocks that no compaction has
merged are skipped.

### 4.5 Reading what a rollback rolled back

Source 3 costs one request for each rollback, so the files are read concurrently, and only for
rollbacks newer than the earliest valid instant: an older one cannot have rolled back an instant
that still has a block. Java starts at the later of that instant and the latest compaction of the
metadata table.

`commits_rolled_back_by` (`metadata/table/mod.rs`) takes the commits from the completed file. The
other cases:

| Case | Result |
|---|---|
| A completed rollback does not parse, or names no commit | The plan in its `.requested` file |
| A restore, which consists of several rollbacks | The union of their commits |
| The file is gone, so it was archived after the listing | No commits |
| The instant cannot be read at all | The read fails, as in Java |

The last case is an error because an empty answer would drop valid blocks and return a listing with
files missing.

### 4.6 The snapshot and the metadata table

The valid set belongs to the snapshot of the handle and not to the present
(`valid_instant_timestamps`, `metadata/table/mod.rs`). It comes from the listing that the handle's
timeline was loaded from, so an instant that was pending then stays excluded after it completes.

The set is also capped at the latest instant of that listing. Java needs no cap, because it loads
the timeline of the metadata table together with the one of the data table, while this handle lists
the metadata timeline when it reads. A data timeline without instants leaves only the commits of
source 5.

No instant filter can take a change back out of a base file. A metadata table whose base files may
hold a commit that the snapshot cannot see is therefore not used (`metadata_table_past_snapshot`). A
plan then lists storage, while a public read of the metadata table returns an error
(`metadata_table_as_of_snapshot`). An unseen instant is one created after the handle listed its
timeline, or one that was pending then (`is_unseen`). There are three cases:

- **A compaction requested after the earliest completion among the unseen instants**, since a
  compaction folds in what completed before it. Its own instant cannot decide alone: hudi-rs
  compacts the metadata table after the data commit that triggers it completes, so a compaction that
  folded in nothing new often sorts above every instant of the snapshot.
- **A replace commit that is itself unseen**, because it swaps file groups at its own instant.
- **An unseen instant that was archived off the metadata timeline** (`archived_past_snapshot`). Its
  changes are in a base file, and nothing is left to compare them with.

A clean removes only slices older than the latest one, and a rollback removes only log blocks, so
neither changes a base file that a read takes.

### 4.7 Index partitions past the snapshot

An index partition needs two more checks (`metadata/table/mod.rs`), because an index that misses a
key loses the row, while a read without the index is only slower.

**Compacted past the snapshot** (`partition_compacted_past_snapshot`). An active partition build
sorts first on the metadata timeline and hides the archived case of section 4.6, so this check uses
the archival boundary without builds.

**Built past the snapshot** (`partition_built_past_snapshot`). A build reads the data table as it is
at that moment, so a build that finished after an unseen commit may hold its changes. Only the
completion of the build tells, and not its instant.

- A build that is complete on the timeline listed before the partition is compared with the unseen
  commits on that timeline.
- A build that is not complete there may be past the snapshot, and the partition may have been
  listed before all of its files existed.
- A build that was archived has no completion time and counts as finished after any unseen commit. A
  build instant sorts below every data instant, so the timeline is listed again to tell an archived
  build from a new one.

### 4.8 Early listings and the cached snapshot

The metadata partitions are listed while the metadata table opens, so such a listing can be older
than the timeline. One that finds a partition empty is taken again (`partition_reader_listed`,
`metadata/table/mod.rs`). One that finds files is safe, because the timeline decides which of them
are committed.

What a plan of the whole table read is kept, and used again only for the same listing of the
timeline (`cached_metadata_snapshot`, `table/mod.rs`). Every listing is a new allocation, so the
identity of the pointer tells listings apart.

### 4.9 Reading a metadata partition

A metadata table cannot be read like a user table, because its record key, merge rule and partition
come from its own configuration. The supported way is `read_metadata_table_partition_arrow` on the
data table. Two places refuse the others:

- `refuse_metadata_table_read` (`metadata/table/mod.rs`): the properties of a metadata table name no
  partition field, so a plan would find no slices and the read would return no rows and no error.
- `refuse_reason` (`file_group/reader_v2/adapter.rs`): on the path of ordinary tables the read would
  fail later with a less clear error. The HFile format is not the reason, since this reader supports
  it for base files and log blocks.

The name of a partition that the table does not declare is an error, because an empty result would
look the same as an empty partition.

What is special about the metadata table stays in `MetadataTableV2Reader`
(`metadata/table/v2_reader.rs`) and out of `file_group/reader_v2/`, as Java's
`HoodieBackedTableMetadata` sits above the general reader:

- The record key is the `key` column, because the metadata table does not populate the meta fields
  (`rebuild_record_context`, `file_group/reader_v2/reader_context.rs`).
- The instants are an exact set in place of a window.
- The keys of a lookup narrow the HFile blocks of the base file and of the log files, and the block
  readers drop the other keys of a selected block (section 15.10). Decoding `files` records checks
  the key once more (`records_from_batch`), against the key as stored, before `.` becomes the empty
  partition path. A read that returns Arrow batches has no second check.

The merge type is set for this read (`partition_reader_listed`). A merge type in
`hudi-defaults.conf` is meant for user tables, and without a merge the metadata records are
incomplete or out of date.

When `files` records are decoded, a map entry without a value is left out: a default value would
invent a file of size zero, and the read would go to a path that does not exist. File names stay as
they are, and only the record that lists all partitions gets its names normalized. A partition type
that is not known gives a record of unknown type and not an error.

The slices of a partition are read concurrently up to a limit. A key is in one slice only, so the
results are combined without a merge.

### 4.10 Finding the file group of a key

The reader has to hash a key exactly as the writer did (`java_string_hash` and `file_group_index`,
`metadata/table/routing.rs`). Gotcha: a different hash fails without an error, because the lookup
reads the wrong file group and finds nothing.

- The hash is Java's `String#hashCode`, over UTF-16 units and with 32-bit overflow.
  `HoodieTableMetadataUtil#mapRecordKeyToFileGroupIndex` takes the group from it.
- The absolute value is taken twice, because the absolute value of the smallest 32-bit integer is
  still negative.
- `slices_for_keys` sorts the slices by file id first, because the number of the file group is part
  of the id.
- The hash covers the whole key, except in a version 2 secondary index, where it covers the escaped
  value and its separator (section 5.8). `slices_for_keys` hashes the whole key in every partition.
- A lookup by prefix in any other partition must not use `slices_for_keys`, because any file group
  can hold a match. Java's `HoodieBackedTableMetadata#getRecordsByKeyPrefixes` also reads every file
  group.

Index lookups and writes refuse a gap in the numbers of the file groups (`shard_count_from_slices`,
`write/metadata.rs`). Keys are placed by the hash modulo the number of groups, so with one group
missing the smaller count would send most keys to intact groups that do not hold them.
`slices_for_keys` does not check for a gap. A missing last group cannot be told from a partition
with fewer groups, because nothing on disk records the count.

A log file of a metadata partition belongs to the slice of the last base file compacted before its
delta commit completed (`latest_slices_of`, `write/metadata.rs`). The instant of the delta commit
cannot decide: Java compacts the metadata table inside a data commit, so that compaction sorts above
the instant of the data commit without holding its changes.

### 4.11 Choosing the metadata merger

The metadata table sets the merge mode `CUSTOM` and names `HoodieMetadataPayload` as its payload
class. `resolve_custom_merger` (`file_group/reader_v2/metadata_merger.rs`) selects the merger by the
payload class and not by the merge strategy id. From table version 8 on, every payload-based custom
table has the same id of zeros (`HoodieRecordMerger.PAYLOAD_BASED_MERGE_STRATEGY_UUID`), which says
that the payload decides and not which payload it is.

- From version 8 on the id is still checked. One that names a merger of its own does not defer to
  the payload, so it selects no merger and the table is refused.
- Below version 8, or when the version is missing, a payload class wins over the id, because Hudi
  0.15 writes the event-time strategy id beside the metadata payload class.
- A missing id defers to the payload in every version.
- A table that names any other payload class is refused, because merging it by the wrong rule would
  return wrong rows.

`CustomMerger::required_field_names` names the columns that a merger reads, and the schema handler
keeps them in the required schema whatever the caller projects. Only the merger knows its inputs, so
a merger that is added later declares them in the same place and the schema handler needs no change.
For the metadata payload these are `type`, which selects the merge rule, and `key`. `key` is also
the record key that the config names, but listing it makes the merge independent of that config
being right, and a name that the schema already has is not added twice.

### 4.12 Merging metadata records

The merge mirrors Java's `HoodieMetadataPayload#preCombine` and
`MetadataPartitionType#combineMetadataPayloads`. A delete on either side ends it before any rule for
the type, and the newer record is taken as it is. Otherwise the `type` column of the newer record
decides:

| Records | Rule |
|---|---|
| `files`, and the record that lists all partitions | Fold the two file maps |
| Column statistics, partition statistics | One shared rule that combines the statistics |
| Bloom filters | The newer record, whole: Java treats them as additive |
| Record index, secondary index | The newer record, whole: the default of `combineMetadataPayloads` |

Gotcha: two types are named `MetadataPayloadMerger`. The one in
`file_group/reader_v2/metadata_merger.rs` merges Arrow rows in the file group reader. The one in
`metadata/payload_merger.rs` merges decoded records, and the column statistics lookup of a plan uses
it. The rules below hold for both, except where two bounds differ in type.

**File lists** (`fold_filesystem_metadata`, Java's
`HoodieTableMetadataUtil#combineFileSystemMetadata`):

- A file on both sides keeps the larger size, which is not the same as taking the newer entry. The
  size of a file only grows, and metadata records can be out of order with the writes that they
  describe, so the larger size is the later one.
- A tombstone over a live entry removes both, so the file is not in the result at all. A tombstone
  over a tombstone keeps the newer one. A live entry over a tombstone brings the file back.
- A tombstone for a file that the older record does not list is kept. The log records are merged
  with each other first and with the base file afterwards, so the tombstone may still have to remove
  an entry of the base file.
- When the projection has no `filesystemMetadata` column there is nothing to fold, and the newer row
  is returned.

**Statistics** (`fold_column_stats`, Java's `HoodieTableMetadataUtil#mergeColumnStatsRecords`),
checked in Java's order:

1. When either record is marked deleted, the newer record replaces the older.
2. A newer record with tight bounds replaces the older one, so its bounds are not widened and its
   counters are not summed.
3. Otherwise the lower `minValue` and the higher `maxValue` are kept, the four counters are summed,
   and every other field comes from the newer record. Taking only the newest record would narrow the
   bounds that writers without tight bounds wrote.

`isDeleted` and `isTightBound` read as false when they are missing or null, so that a missing field
never ends the merge early. A counter is null in the result only when it is null on both sides.

A bound is an Avro union of typed wrappers. `pick_bound` returns the winning union array whole, so
its branch layout stays as the writer produced it. A null bound loses to a value and does not make
the merged bound null. Bounds of different types are an error: Java converts the merged bound to the
value type of the newer record (`ValueMetadata#standardizeJavaTypeAndPromote`), which this crate
does not implement, and taking one side would report a bound of the wrong type. The merger of
decoded records does not refuse them, it takes the newer bound.

## 5. Pruning

### 5.1 What pruning may do

Pruning is best effort, and the row mask is the filter that decides. A partition, file, row group or
file group is skipped only when it provably has no matching row, and anything that cannot be decided
is kept. There are two exceptions:

- The record index holds one location for each key. On a table where a key occurs in more than one
  file group, a filter on that key returns the rows of only one of them (section 5.7).
- A secondary index can miss rows, and a read has to ask for it (section 5.8).

Filters are checked against the table schema, with the meta fields included, and the partition
schema before any file is planned. Without the check a misspelled column would prune nothing and
look like a filter that worked.

Partition pruning covers every read. The other two depend on the read:

| Read | File statistics | Record index |
|---|---|---|
| Latest snapshot, copy-on-write | Yes | Yes |
| Latest snapshot, merge-on-read | No | Yes |
| Latest snapshot, merge-on-read, read-optimized | Yes | No |
| Older snapshot, or incremental | Only when base files alone are read | No |

### 5.2 Partitions

The partition schema follows the order of `hoodie.table.partition.fields` and not the column order
of the files (`project_partition_schema`, `table/partition.rs`), because it has to match the
segments of a partition path. A declared field that the table schema lacks is an error. Dropping it
would make the schema shorter than the path, every path would then fail to parse, and pruning would
turn into a full scan.

A partition whose path does not parse, or whose value cannot be compared, is kept.

`PartitionPruner` reports what it could not apply. `unapplied_filters` lists the filters that did
not bind to the partition schema, and `is_keygen_config_unavailable` says that the key generator
could not be reproduced. Neither is an error, so a caller could not otherwise tell "no partition
matches" from "the predicate was dropped and every partition was scanned".

Two key generators limit pruning:

- **Timestamp-based.** It is used only when its configuration is known. The
  `hoodie.keygen.timebased.*` options belong to the writer and may be missing from
  `hoodie.properties`, and the class name does not say which granularity the paths have, so pruning
  is skipped and reported. An output format that cannot be reproduced has the same result.
- **`CustomKeyGenerator` with a `TIMESTAMP` field.** A filter on that field prunes nothing. The path
  holds the formatted timestamp, and a comparison with the raw literal of the filter would drop
  partitions with matching rows.

The default partition name stands for a null value (`parse_segments`). Java writes nulls there and,
for a string field, empty strings as well, so a string field is evaluated as the empty string and
any other field as null. A null satisfies no comparison, except that an empty `NOT IN` list excludes
nothing. Gotcha: the decision has to be right here, because the row mask cannot correct it when the
partition columns are dropped from the files.

Filters on dropped partition columns are removed after partition pruning (`options_for_file_group`,
`table/mod.rs`), because the files cannot answer them.

### 5.3 File statistics

Min/max statistics of base files prune only when base files alone are read: a copy-on-write table,
or a merge-on-read table in read-optimized mode. A log file can add rows that contradict the bounds
of the base file. Incremental planning follows the same rule as a snapshot. The rule is written
twice in `table/mod.rs`, in `get_file_slices_in_view` and in `get_file_slices_stream_inner`, and
both have to change together.

`FilePruner` (`table/file_pruner.rs`) drops a file when one of its filters cannot match, since all
filters have to hold.

- A column without statistics does not rule a file out.
- Equality and `IN` rule a file out when every value is outside the bounds.
- Inequality and `NOT IN` rule it out only when the minimum, the maximum and the excluded value are
  the same.
- Filters on floating point columns do not prune files (`without_float_filters`). Parquet and the
  metadata table can leave NaN out of the bounds, so the bounds do not cover every value.

### 5.4 Column statistics of the metadata table, or footers

The `column_stats` partition of the metadata table is used before the Parquet footers
(`apply_stats_pruning_from_mdt_column_stats`, `table/fs_view.rs`), because one lookup of all files
and filter columns replaces a footer read for every file. It needs the metadata table with its valid
instants, because the log blocks of the partition could not be checked otherwise.

Footers are the fallback for the whole plan, never for one file. They are read when there is no such
lookup to make, when it fails, or when it finds no record at all. Gotcha: when it finds some, a file
without a record for a filter column is not pruned by that column, and its footer is not read.

The statistics are read while the `files` partition is read, because only the lookup keys depend on
the files and the reads do not (`ColumnStatsSource`, `write/metadata.rs`). The price is memory: such
a source holds every base file of the partition at once until its one lookup, so its peak is the sum
of those files and not the largest one. A plan whose filters keep no file drops the read.

### 5.5 When a bound can be trusted

A bound is used only when its order is the order of the column's values.

**Metadata table** (`stat_value_to_array`, `metadata/table/column_stats.rs`). A cast between bytes
or text and another type gives no bound, because it would change the order. A float bound is widened
to double through its decimal text, as the values of the rows are, so that both sides round alike. A
cast that yields null gives no bound and must not prune.

**Parquet footers** (`statistics/mod.rs`). A text column is bounded only by a byte array that is not
a decimal: the bytes of a decimal, read as a string, do not order like its text. Bytes that are not
UTF-8 bound nothing under a text column, and `Int96` has no usable order. Nested columns are not
tracked.

The bounds of a file come from its row groups, and an unknown bound of one row group makes the bound
of the file unknown (`ColumnStatistics::merge`), because a bound built from the others would not
cover its values. A row group without rows, or with only nulls, has no values to cover and is left
out.

**Variant paths** (`statistics/variant.rs`). A Variant path is pruned only when its typed column
covers every row of the row group. A null in the typed column can stand for a value that is kept in
the residual column and that matches, even when all typed values are out of range. The leaf must not
be repeated, its order must be the one its type defines, and the bounds must be exact.

**Statistics given to callers.** `BaseFileColumnStats` (`statistics/mod.rs`) is approximate:

- A writer may have truncated the bounds of long values, which keeps them valid but loose.
- The null count can be too low, because a column chunk without a null count counts as none.
- The statistics describe the base file and say nothing about the log files of its slice.

`Table::base_file_column_stats` (`table/mod.rs`) returns none, and not an error, when the metadata
table has moved past the snapshot, because it never moves back.

### 5.6 Row groups and pages

Row-group pruning and page pruning remove base rows before a merge can see them, so both are under
the gate of section 7.4. Section 7.8 says how the page selector follows it.

A refused selector and one that was never installed both show zero in `row_group_selector_calls`
(`ReadVolume`, `storage/mod.rs`). Section 14.12 lists the counters that tell the causes apart.

### 5.7 The record index

The record index narrows a plan only for a snapshot of the latest commit (`KeyLookup`,
`table/mod.rs`). The index reflects every completed commit, so for an older snapshot or a window it
can drop a file group that the read needs. An incremental read with a filter on the key therefore
plans every touched file group, a choice of correctness over speed. A read-optimized read of a
merge-on-read table does not use the index either, because the index describes merged rows.

`is_record_index_enabled` (`index/record.rs`) asks `hoodie.table.metadata.partitions` and not the
config that requests an index. The property is written after the partition is built, so it means
that the index exists, and a lookup in an index that was never built would miss every key. Java uses
the same property (`HoodieTableConfig#isMetadataPartitionAvailable`).

A filter is looked up only when its text is the text the index holds:

- The index stores keys as text, so a filter on a key column of another type is not looked up.
- A complex key generator stores `field:value` from table version 9 on. Below that the form depends
  on the release of the writer, so the index is not asked.

An error of the lookup leads to a plan without the index.

A file group that the index names and the plan lacks leaves the plan as it is. Either another filter
ruled the file group out, or the index disagrees with the snapshot. In the first case a record key
that occurs twice can have a row in a file group that the index does not name.

When the plan has every file group that the index names, it keeps only those. The index holds one
location for each key, so the rows that a repeated key has in other file groups are not returned,
and there is no error.

**States that look like "the key does not exist"** (`lookup_as_of` and `index_slices`,
`index/record.rs`). For a write that wrong answer would turn an update into a second insert. A
lookup for a snapshot returns `None`, and the plan is not narrowed, in three of them:

- The partition is empty.
- A build has not filled its file groups. It creates each one with an empty log file before the
  commit that fills them.
- The partition was built or compacted past the snapshot (section 4).

A missing file group is an error. One listing gives both the number of file groups and the files, so
that the two cannot disagree.

Data records are narrowed to the requested keys when they are read. A delete block arrives whole,
because it names every key its commit removed, so its other keys are dropped while the entries are
combined.

### 5.8 Secondary indexes

A secondary index narrows a plan only when the read asks for it with
`hoodie.read.use.secondary.index`. The read then trusts the index, as Spark's data skipping does,
and misses every row the index does not lead to. Nothing in the table shows whether an index misses
rows. Three cases are known:

- Hudi 1.1 to 1.2.1 leaves out of the index what two kinds of write wrote: the write that creates
  the index through write options, and a row-writer `bulk_insert`
  ([apache/hudi#21122](https://github.com/apache/hudi/issues/21122)).
- Hudi 1.2.1 updates only one of several secondary indexes with the log files of a merge-on-read
  table. The others stay stale even when that one is dropped.
- The record index keeps one location for each record key, so of the rows of a key that was inserted
  more than once only those of one file group are found.

The lookup has two steps (`locate_file_groups_by_value`, `index/secondary.rs`). The secondary index
gives the record keys of a value, and the record index gives their file groups. Every key must be
found in the record index, or the plan is not narrowed. A named file group that only the statistics
ruled out does not stop the narrowing, as long as the snapshot lists it. This is looser than the
rule in section 5.7, because a read that asked for a secondary index accepts that rows can be
missing.

An index key is the escaped value, a separator and the escaped record key, as Java's
`SecondaryIndexKeyUtils` builds it. The separator ends the prefix, so no other value shares it. Hudi
1.0 wrote the null character without an escape, and the reader accepts both forms. A version 2 index
places entries by the value, so one file group answers a value. In the other versions the record key
is part of the hash, and every file group has to be read.

A lookup follows a limited number of keys: 8 for each planned slice (`KEYS_PER_FILE_SLICE`), and at
least 1024. A value with more rows is in nearly every file group, so the lookup would cost a read
and save none. An index that matches too many rows is left out, and another index can still narrow
the plan. A plan with at most one slice is not looked up.

The DataFusion scan of the base files of a copy-on-write Parquet table plans from the partition
filters alone (`crates/datafusion/src/lib.rs`), so an index does not change it.

### 5.9 Estimated sizes and row counts

Estimates come from the footer of one sampled base file (`get_or_init_estimator`, `table/mod.rs`;
`FileStatsEstimator`, `statistics/estimator.rs`). There is no estimate when the base files are not
Parquet, when no sample is found, or when its footer cannot be read. Only a success is kept, so that
an early timestamp without a base file does not fix "no sample" for later reads.

- The sample is searched backwards from the last commit at or before the read's timestamp, because
  the latest commit of a merge-on-read table may hold only log files.
- The smallest path of a commit is taken, so that the choice does not depend on the order of a map.
- The bytes outside the row groups are taken as fixed for each file and are excluded before the
  division by the row size.
- A file counts at least one row, because zero stands for "no estimate".
- The plan of a write skips the estimate, because it uses neither number.

`Table::compute_table_stats` answers only from the metadata table and only for a snapshot. A listing
of every file would cost as much as the read the numbers are for. An incremental read gets no
numbers, because a delta commit records the size of its log file in `fileSizeInBytes` and a
compaction the size of its base file, and a sum over both would mislead.

## 6. Reader versions and merge mode

### 6.1 Which version serves a read

`FileGroupReader` (`file_group/reader.rs`) has two implementations, and
`hoodie.read.file.group.reader.version` selects one:

| Version | Implementation | A slice with log files, streamed |
|---|---|---|
| 2, the default | `file_group/reader_v2/` | Merges in bounded chunks and yields each merged chunk. |
| 1 | `LogFileScanner` (`file_group/log_file/scanner.rs`) and `RecordMerger` (`merge/record_merger.rs`) | Sorts and deduplicates the whole slice as one batch and yields that batch, because the sort has no incremental form. |

A streamed slice without log files, and a streamed read-optimized read, come from the base file
reader under either version.

`serve_with_version_two` combines the setting with the capability check of section 6.2 in one place,
so that the eager and the streaming path cannot decide differently.

A value that does not parse is an error (`file_group_reader_version`).
Gotcha: the usual accessor, `get_or_default`, returns the default for such a value.
A typing error would then read with the other version, while the caller believes that the chosen one
ran.

A metadata table is always read by version 1 when it reaches `FileGroupReader`.
The reason is not HFile support, which version 2 has.
The record key, merge rule and partition of a metadata table come from its own configuration, and
the version 2 path that has them is `MetadataTableV2Reader` (`metadata/table/v2_reader.rs`,
section 4).

### 6.2 What version 2 does not serve

Whether version 2 serves a read is decided from the configuration before any I/O
(`version_two_unsupported_reason`, `file_group/reader.rs`).
An error inside version 2 is returned and is not retried on version 1.
A retry would make a defect look like a success, and the rows would depend on which reader won.

| Read | Outcome |
|---|---|
| The table drops its partition columns from the files | Version 1 |
| The slice merges, and the merge mode is `CUSTOM` without a merger in this crate | Error |
| No table schema was given or found (`refuse_reason`, `file_group/reader_v2/adapter.rs`) | Error |
| `skip_merge`, which only version 2 implements, while version 1 is selected | Error |

**Dropped partition columns.**
Neither version rebuilds the columns from the path.
Version 1 fails the projection.
Version 2 would take the column for one that a later writer added and fill it with nulls, which is a
wrong value and not a refusal.
`Table` rejects this configuration unless its validation is skipped, so the check covers that case.
The fallback is logged, at debug level, because a fallback that nobody can see looks the same as a
reader that is never used.

**`CUSTOM` without a merger.**
This is an error and not a fallback.
Version 1 would merge with a rule of its own, which drops deletes on a table ordered by commit time,
and wrong rows are worse than a refusal.
The error names the way back, which is to select version 1.
That does not help when the base file is HFile, because version 1 cannot read one.

The refusal applies only when there is something to merge.
A copy-on-write slice, a read-optimized read and a `skip_merge` read consult no merger, so a merge
mode that they never reach must not refuse them.
`resolve_reader_context` (`file_group/reader_v2/resolver.rs`) follows the same rule for a slice
without log files and for `skip_merge`: when the mode cannot be served, it puts commit-time ordering
in its place, as a mode that nothing reads.

**No table schema.**
Version 2 needs the schema before it opens a file, so this check follows the lookup of the slice's
schema.
The adapter does not guess one. It returns an error, because a silent fallback would hide that the
reader the caller asked for is not the one that ran.
Section 13 says where the schema of a reader without a table comes from.

HFile has no gate, because a fallback would turn a slice that version 2 can read into an error.

### 6.3 The merge mode of a table

`resolve_merge_mode` (`file_group/reader_v2/resolver.rs`) uses the mode that the table states in
`hoodie.record.merge.mode`.
A table written before that property existed states none, and `infer_merge_mode` infers it as Java's
`HoodieTableConfig#inferMergingConfigsForPreV9Table` does:

- Without a payload class and a merge strategy id, a table with an ordering field merges by event
  time, and a table without one by commit time. A missing ordering field does not mean that the
  table cannot be merged.
- Otherwise the payload class or the strategy id implies the mode. One that is not built in is a
  merger of the table's own, `CUSTOM`.
- When both are present, the strategy id decides from table version 8, and the payload class decides
  below it.

Java's method also fails for a table of version 8 or later when the payload class and a built-in
strategy id imply different modes. hudi-rs takes the strategy id.

Whether the meta fields are populated says nothing about how records merge, so a table with virtual
keys follows the same rules.

Gotcha: the properties have more than one spelling.
`RECORD_MERGE_STRATEGY_ID_KEYS` holds two, the newer first, and `PAYLOAD_CLASS_KEYS` holds three.
Tables below version 8 write `hoodie.compaction.record.merger.strategy`, and most tables whose mode
has to be inferred are of that kind.
With only the newer key, the strategy id would be empty for the very tables that the inference
exists for.

`MergeMode` (`file_group/reader_v2/reader_context.rs`) is the resolver's type.
`ReaderContext::merge_mode` carries its string form, with Java's names.
The loader compares the string without regard to case, as Java's `RecordMergeMode#getValue` does,
and converts it to upper case once, so that its gate and the merger factory see one spelling.
It reads an empty string as `COMMIT_TIME_ORDERING`.

### 6.4 `CUSTOM` tables

A read of a `CUSTOM` table that merges is served only when `resolve_custom_merger`
(`file_group/reader_v2/metadata_merger.rs`) finds a merger for the table's payload class.
The one merger is that for `HoodieMetadataPayload` (section 4).

The merge strategy id cannot select the merger, because every payload-based table carries the same
all-zeros id, Java's `HoodieRecordMerger#PAYLOAD_BASED_MERGE_STRATEGY_UUID`.
Section 4 says what the id is still checked for.
The merge mode alone cannot select it either, so `BufferedRecordMergerFactory::create_with`
(`file_group/reader_v2/record_merger.rs`) takes the table config as well.

Any other merge of a `CUSTOM` table is refused, whether the mode is stated or inferred.
A merge by key and ordering value cannot reproduce what an unknown payload does.
For a payload that marks deletes in its own way it would drop the deletes without any sign.
An engine that knows such a payload to be equal to a built-in ordering says so by setting the merge
mode, which is read before any inference.

The check is made in several places, and all of them call `resolve_custom_merger`, so that they
agree on which payload classes have a merger:

| Place | Why it is needed there |
|---|---|
| `version_two_unsupported_reason` (`file_group/reader.rs`) | Refuses before any I/O. It sees only a stated mode. |
| `resolve_merge_mode` (`file_group/reader_v2/resolver.rs`) | Also refuses an inferred `CUSTOM`. |
| `generate_required_schema` (`file_group/reader_v2/schema_handler.rs`) | The mode string of the context reaches the schema handler before the loader. |
| `get_record_buffer` (`file_group/reader_v2/buffer/loader.rs`) | Every merging read passes through it, so no buffer is built for a mode that cannot be applied. The error names the mode. |
| `create_with` (`file_group/reader_v2/record_merger.rs`) | Picks the merger, and has none to return. |

### 6.5 The adapter

`file_group/reader_v2/adapter.rs` lets `FileGroupReader` call the version 2 engine.
`FileGroupReader` has a base file path, log file paths and read options for each call.
The engine wants a context, an input split, parameters and schemas before it starts, and one
instance reads one slice.
Both entry points, `read_file_slice` and `read_file_slice_stream`, go through `build_reader`, so
they cannot resolve a slice differently.

The filter pushdown and the requested schema that the adapter passes only save work.
The caller applies its filters and its projection again to whatever comes back, with the same code
as for version 1, so the version cannot change what a filter means or which rows come back.

`resolve_reader_context` sets neither the filter pushdown nor the completion gate.
`build_reader` installs them on the context afterwards, from what its caller supplies.
Two details of that step:

- `repair_risk_columns` stays empty even with a pushdown. The pushdown gives nothing to a file that
  stores a filter column in another type than the table has, and that covers every file that the
  logical timestamp repair would reinterpret (section 13).
- An empty base file path becomes `None`, because the engine recognizes a log-only slice by `None`,
  and an empty path names no file format.

### 6.6 Settings without a safe default

`resolve_reader_context` (`file_group/reader_v2/resolver.rs`) does not fall back silently where a
default would change the rows or the way they are read.

**The end of the read.**
`hoodie.read.end.timestamp` is required.
A default would silently widen a read whose caller meant a point in time and did not say so.
`Table::prepare_reader_options` (`table/mod.rs`) resolves the bound for reads through a table.
A `FileGroupReader` built from a base URI never loads the timeline, and for a read without a bound
`with_unbounded_end_timestamp` (`file_group/reader_v2/adapter.rs`) states the open end as
`MAX_INSTANT_TIME` (`file_group/reader_v2/mod.rs`).
Instant times are zero-padded and of fixed width, so they compare as text, and every real instant
sorts before that value.
A read bounded by it sees the whole snapshot, and no log block counts as later than the read.

**The base file format.**
It comes from the table's config, then from the file extension, then from the default, Parquet.
The path is needed because a table may name no format.
The config alone would then call an HFile or Lance file Parquet, and the read would fail on its
footer.
A log-only slice has no path and takes the config or the default.

**Record positions.**
`resolve_use_record_position` reads `hoodie.merge.use.record.positions` with `try_get` and not with
`get_or_default`.
`get_or_default` returns the default for a value that does not parse, so a typing error would
silently merge by key and return rows that look ordinary.

### 6.7 Bounds of the log scan

Both versions bound the log scan by the same window.
Without an exact set of instants, `resolve_instant_range` (`file_group/reader_v2/resolver.rs`) gives
the same bounds as `create_instant_range_for_log_file_scan` (`file_group/reader.rs`), which version
1 and the changelog reads use: exclusive at the start and inclusive at the end.
With an exact set, that function returns the set, and version 2 takes it from `log_instant_range`
(3.5).

Gotcha: the bounds are built in two places, and only the test
`instant_range_matches_file_group_reader_version_one` keeps them equal.
The test compares the `Debug` output, because the fields of `InstantRange` are private, and a field
added later is then compared as well.

### 6.8 Table properties and per-read options

`partition_configs` (`file_group/reader_v2/resolver.rs`) splits the merged configs into
`table_config` and `hoodie_reader_config`, so that the merge code can tell what the table declares
from what one read asks for:

| Key | Goes to |
|---|---|
| `hoodie.read.*`, or listed in `READER_CONFIG_KEYS` | `hoodie_reader_config` |
| `hoodie.internal.*`, `hoodie.plan.*` | Neither. These steer this crate, and a reader could not tell them from a property of the table. |
| Any other | `table_config` |

Gotcha: a key that code looks up on `hoodie_reader_config` without meeting the first condition reads
as unset, and nothing reports it.
`READER_CONFIG_KEYS` therefore lists the per-read keys that Hudi does not spell `hoodie.read.*`.
Without the list, the merge budget would be at its default of 1 GiB, the spill directory at `/tmp`
and the hard memory cap off, whatever the caller set, and a read that asks for `skip_merge` would
get merged rows.
The list refers to the constants that the consumers use, so a renamed key cannot leave it behind.

### 6.9 When the merge is by record position

A read can ask for a merge by record position in place of a merge by key.
Section 9.2 gives the conditions under which it gets one.
One of them is that the instant of the base file is known, and `base_file_commit_time`
(`file_group/reader_v2/adapter.rs`) takes it from the file name.

**No filter runs before a merge by position.**
`build_reader` clears `mor_pk_safe` when the read is set to merge by position.
Positions are matched to the records of a log block by index, and a decode that drops records would
break that pairing.
The position buffer also compares the number of records with the number of positions (9.6), so a
filter that got through would cause an error and not wrong rows.

### 6.10 Options of a reader without a table

`new_with_overrides` (`file_group/reader.rs`) does not load the table properties, so the configs it
is given have to be complete.

`hoodie.read.scan.max.memory.size` is refused by the constructors that take options
(`reject_scan_budget`).
The budget is shared among slices that are read at the same time, and a reader that serves one slice
for each call has no such group to limit.
An option that is accepted and does nothing is worse than an error, because the caller believes that
the bound applies.
`Table` applies the budget one level up (section 12), so the readers it builds skip the check.

A custom delete marker that is half configured is refused when a reader is built and not when the
table is opened.
The table can then still be inspected, and Java also fails only when it reads or writes.

### 6.11 Where a read option may be set

Each `HudiReadConfig` declares a scope (`ReadConfigScope`, `config/read.rs`):

| Scope | Kind of option | Where it may be set |
|---|---|---|
| `TableOrRead` | Says how to read, such as the reader version or the batch size | On the table, and overridden for one read |
| `ReadOnly` | Selects which read to perform: the query type and the timestamps | For one read only |

Set on the table, a query type or a timestamp would silently redirect every later read.
`TableBuilder::keep_at_table_level` (`table/builder.rs`) drops such an option with a warning.
It is not an error, because the options are merged from the caller, `hoodie.properties` and
`hudi-defaults.conf`, and an error would make a table impossible to open because of a file that the
caller may not control.

The options of the first kind must reach the table.
A rule that dropped every `hoodie.read.` key would keep the reader version from the check that
rejects a wrong value.
`HudiReadConfig::scope` matches every variant, so a new option has to choose its scope.

## 7. Reading a base file

### 7.1 One reader trait for all formats

`BaseFileReader` (`file_group/base_file/reader.rs`) hides the file format from the read path, and
`create_base_file_reader` builds the Parquet, HFile or Lance reader behind it. `base_file_reader`
(`file_group/reader_v2/engine.rs`) builds the Parquet reader itself, because that one carries the
page selector (7.8). An empty `ReaderContext::base_file_format` means Parquet.

An option that a format cannot honour is ignored, not refused. `row_filter`, `row_index_column` and
`row_group_selector` act on Parquet only, and `key_predicate` on HFile only. Ignoring a filter
option is safe because each one only narrows what is read, and the caller applies its own filter
afterwards.

A build without the `lance` feature fails on a Lance file with an error that names the feature,
because an unknown-format error would send the reader of the message to the wrong place.

### 7.2 One open per read

One read opens a base file once, and the caller chooses its options inside the open.
`read_stream_with_schema` (`file_group/base_file/reader.rs`) hands the file's schemas to a callback,
because asking for the schema first and the stream second is two footer fetches on an object store.
The known size and the row position column come from the options given at the open, whatever the
callback returns, since the file is already open by then.

`FooterSchemas` carries two schemas because they can differ:

- `stream` honours an Arrow schema embedded in the file. It is what the batches carry, so it decides
  whether they need reconciling with the table.
- `file` is the plain conversion of the Parquet schema. `open_base_source`
  (`file_group/reader_v2/engine.rs`) works on this one, because the timestamp repair check (7.6) is
  defined on the file's own schema and not on one that a writer embedded.

`BaseSource` carries the schema next to the stream of batches, because the merge needs it before the
first batch, to settle the merge schema and to describe a base file that yields no batch.

A read without a required schema reads the file as one batch. Its schema is known only after the
read, so the instant range is also applied only then. The metadata table's reader passes no schemas
to the engine and takes this path.

A listed file size saves a metadata request, but it is trusted only once. `open_with_known_size`
(`file_group/base_file/parquet.rs`) retries a failed open one time at the size the store reports.
`fetch_metadata_with_size_fallback` does the same for the row count estimate: some writers record
more than the file's size when a file is written in several small batches, and on their tables the
fallback is the normal path. There a missing file fails without the fallback, since the store has
already given the final answer.

### 7.3 Projection and schema evolution

The Parquet read asks only for the required columns that the file has, under the file's own names
and types. `project_batch_to_schema` (`schema/batch_evolution.rs`) then evolves each batch, so every
batch that reaches the merge has the required schema. It fills a missing nullable column with nulls
and converts promoted types. A float becomes a double through its decimal string, so that the value
is the one that was written.

Names are matched exactly first and then without regard to case, as Java and Spark resolve them. A
case-sensitive match would leave a column such as `ID` out of the projection and then null-fill
`id`, which loses the stored values without an error. A name without an exact match that matches
several columns of the file is an error.

### 7.4 When a predicate may be pushed down

A predicate may be pushed into the base read only when no log merge can change its outcome:

| Read | Push | Why |
|---|---|---|
| No log files | Any predicate | Nothing merges, so the base rows are final. |
| Log files, predicate on record key columns only (`mor_pk_safe`) | Yes | A key does not change across upserts, so the outcome is the same before and after the merge. |
| Log files, predicate on any other column | No | A log record can change the column. |
| Log files, set to merge by row position | No | Records are paired by position, see below. |

`base_read_pushdown_is_safe` (`file_group/reader_v2/engine.rs`) holds the first three rows.
`build_reader` (`file_group/reader_v2/adapter.rs`) applies the last one by clearing `mor_pk_safe`,
so a caller that builds its own `ReaderContext` has to clear it too.

**What a wrong push does.** A predicate on another column can drop a base row that the merge needs:

- A log record that should have lost to that base row meets no base row, and comes out of the merge
  as an insert. The read returns a stale version of the row.
- A partial update comes out without the columns that only the base row had.

A filter above the reader cannot repair this, since it can only remove rows and cannot restore what
the merge did not see. Declining a push costs only work, because the caller still applies its
filters to the merged rows.

**Key filters.** The filter does not reach Avro log blocks, so a key that it removed from the base
file can still come out of the merge from its log record. The caller's own filter then removes it.

**The split decides, not the table type.** A copy-on-write slice has no log files, so it takes the
first case by itself, and so does a merge-on-read slice that has only a base file. Java does the
same: `SparkFileFormatInternalRowReaderContext#getSchemaAndFiltersForRead` uses `allFilters` without
log files and `morFilters` with them. `morFilters` holds the filters that pass
`filterIsSafeForPrimaryKey`. Both also hold `requiredFilters`, which Java pushes into every base
file read and which have no counterpart here.

**The split's own list, not a flag.** The rule reads `InputSplit::log_file_paths` and not
`ReaderContext::has_log_files`, which is set by whoever built the context and is not derived from
the split. If the flag were ever false for a slice that has logs, a predicate on a non-key column
would reach the base read and make the merge wrong without an error. `use_record_position` reads the
split too, so the gate and the merge cannot disagree about whether a split has log files.

**One verdict for the row filter and the row group selector.** `open_base_source` evaluates the rule
once and uses the result for both, so an edit cannot change the condition for one and leave the
other behind. The selector is the one that must not be left behind, because a pruned row group is
dropped before anything can look at its rows.

**Log blocks.** A Parquet log block takes the row filter only when `mor_pk_safe` is true
(`block_decoder` in `file_group/reader_v2/log_record_reader.rs`). A log block exists only in a slice
that merges, so the first case never applies to it. Java pushes the key filters into Parquet log
files as well, through the same `getFileRecordIterator`. Release 1.2.1 does so even when it merges
by position, while Java master then pushes no filter into a log file.

**Merge by position.** In a merge by position (9.2), a filter on a log block would break the pairing
of its records with the positions in its header (6.9). Dropping base rows does not disturb the
pairing, because each base row carries its true position (7.9), but `mor_pk_safe` is one flag for
both sides, so nothing is pushed into either. **Difference from Java.** Java still pushes the key
filters into the base file of such a merge.

**The key predicate needs no gate.** `ReaderContext::key_predicate` names the keys that a caller
above the reader wants, such as the metadata table's reader, and is `None` for an ordinary table
read. A merge is per key, so leaving out the keys that nobody asked for cannot change what the
requested keys merge to. Only HFile, which can seek by key, uses it. The other formats return every
row.

`base_read_options` attaches everything that is pushed in one place, except the page selector (7.8).
A read that lost a pushed predicate would return the right rows more slowly, or extra rows to a
caller that relies on the push, and neither raises an error.

### 7.5 Bootstrap files and the gate

The gate of 7.4 has no bootstrap case, while Java's has two. When a bootstrap merge is needed, Java
pairs the rows of a skeleton file with those of a data file by position, and pushes
`bootstrapSafeFilters` or `requiredFilters` instead, because a filter that drops records from only
one of the two files would misalign them. Here `HoodieFileGroupReader::new`
(`file_group/reader_v2/engine.rs`) refuses a read that needs that merge, so it never reaches the
gate.

Without a bootstrap merge the gate is safe for a bootstrap slice, for two independent reasons:

1. The row position column is each row's true position in the file and does not shift when row
   groups are pruned or a row filter drops rows (7.9).
2. The column is requested only for a split with log files, so a split without them has no pairing
   by position to misalign.

Gotcha: lifting the refusal means checking both reasons again, because that is how Java's hazard
would arrive here.

`FileGroupReader::refuse_bootstrap_skeleton` (`file_group/reader.rs`) refuses a METADATA_ONLY
bootstrap skeleton. Its data columns stay in the bootstrap source, and reading the skeleton alone
would return null for each of them.

### 7.6 Mislabelled timestamps

A pushed predicate is evaluated on the values as the file stores them, before
`project_batch_to_schema` (`schema/batch_evolution.rs`) runs. That is sound only while the physical
type says what the value means.

The logical type repair for [apache/hudi#18132](https://github.com/apache/hudi/issues/18132) is the
case where it does not. Some legacy files label a tz-aware timestamp column as microseconds while
the stored integers are milliseconds, and the table declares milliseconds. A pushed predicate reads
those rows as dates in 1970, so the scan drops rows that match, and a filter after the scan cannot
restore them.

No production read uses the check described here, because `filter_pushdown` (7.7) already covers the
filters that the adapter installs. It serves a caller that installs a `RowFilterBuilder` of its own.
The check has two steps, so that an ordinary scan does not pay for it:

1. `repair_risk_columns` is meant to run once per scan, on the predicate's columns and the table
   schema. Its result is empty unless the predicate reads a tz-aware millisecond column, so a
   mislabelled column that the predicate does not read costs no pushdown.
2. Only when the result is not empty does `open_base_source` (`file_group/reader_v2/engine.rs`)
   compare each file's footer with the table schema, through `reinterpreted_columns`.

The comparison uses the table schema and not the required schema. A row filter builds its own
`ProjectionMask` from the Parquet schema, so a filter column outside the projection is still decoded
and still misread. A conflict withdraws the row filter and the row group selector together, for that
file only.

Gotcha: `ReaderContext::repair_risk_columns` is empty by default, and empty means no check. The
reader cannot find the columns of a predicate inside an opaque `RowFilterBuilder`, so whoever
installs a filter has to supply them. The adapter leaves the list empty on purpose, because
`filter_pushdown` pushes no filter into a file that stores a filter column in another type than the
table's, and that covers every mislabelled file.

### 7.7 What is compiled from the caller's filters

`filter_pushdown` (`file_group/pushdown.rs`) compiles the caller's filters into a row group selector
over the footer's statistics, a page selector over the page index, and a row filter that decodes the
filter columns first. All three are conservative: a column missing from the file means no row
filter, a missing statistic keeps the row group or the page, and the row mask applied after the read
decides.

- **A slice that merges pushes only filters on the record key**, for the reasons in 7.4.
- **A file that stores a filter column in another type than the table's gets none of these filters
  pushed.** Such a file was written before the column was widened, and a literal compared in the
  narrow type can disagree with the comparison in the table's type. The check uses the schema the
  reader decodes with, an embedded Arrow schema included, because that is what the predicate sees.
  Variant predicates can still prune the row groups of such a file (`variant_row_groups`).
- **Float columns take no part in statistics pruning.** Parquet statistics leave out NaN, so a bound
  can miss a value that the filter keeps. When every filter is on a float column, no page selector
  is built.
- **Pages are judged per column** (`page_selection`), because every column cuts its pages at
  different rows. A row is kept only when every filter column keeps it.
- **One judge for three levels.** The same `FilePruner` judges files, row groups and pages, so the
  levels cannot disagree about what a filter means.
- **Variant paths prune base-only reads only** (`with_variant_predicates`). The bounds of a shredded
  Variant column describe the base file and say nothing about a log record that replaces the value.

The eager read and the merged stream push filters this way. The streamed read of a slice without log
files does not: `read_base_file_stream` (`file_group/reader.rs`) installs a row group selector for
Variant predicates only, and applies the ordinary filters as a mask on each batch, after file-level
pruning.

### 7.8 Row groups, pages and rows

Row group pruning saves I/O, and the row filter saves decoding. A row group that
`row_group_selector` leaves out is never fetched, and the selector costs no request, since it runs
over the footer that is already in memory. A Parquet row filter decides per row after the filter
columns are decoded, so it can be installed on every file and still read every filter column byte.

Pruning carries the stronger safety obligation, because nothing downstream sees what it removes. The
caller installs a selector only where 7.4 allows it, and the selector must keep a row group that it
cannot rule out: keeping one too many costs time, while dropping one that matches loses rows that
nothing can restore.

`RowFilterBuilder` (`storage/mod.rs`) is a builder and not a filter, because the predicate has to be
resolved against the file's own schema, which exists only once the footer is open. A builder that
returns `None` means that every row is read. That is the answer for a file that lacks a column the
predicate names, since guessing there would drop rows.

The page selector is a field of `ParquetBaseFileReader` (`file_group/base_file/parquet.rs`) and not
of `BaseFileReadOptions`, because the options struct has public fields and adding one is a breaking
change. It is honoured only when the options also carry a row group selector (`selects_pages`), so
every gate that withdraws row group pruning withdraws page pruning with it. `select_pages` runs only
when the row group selector gave an answer and kept a group, so the page index is not fetched for a
read it cannot help.

`select_row_groups` counts every call of the selector, whether or not it pruned. Without that count,
a selector that ran and found nothing looks the same as one that was never installed. A selector
that names a row group the file does not have is a bug in the selector. The Parquet reader panics on
it, and a `debug_assert!` only makes the message name the cause.

### 7.9 Row positions

A row position is the row's physical index in the file, whatever the read skips.
`arrow_reader_options` (`file_group/base_file/parquet.rs`) asks the Parquet reader for its
`RowNumber` virtual column, so a row filter or a pruned row group leaves gaps and does not renumber
the rows that remain. The merge by position depends on this, because a log block records positions
against the unfiltered file.

Gotcha: a projected stream reports a schema without the column, although its batches carry it. The
Parquet reader builds that schema from the projection mask, which has entries only for the file's
own leaves. `schema_with_row_index` puts the field back, copied from the builder's schema, because
one built by hand would lack the extension metadata and compare unequal to the batches' field.
Projection matching leaves the column out, since there is no Parquet column to select and the reader
always emits it.

### 7.10 Overlap with the log scan

A merging read opens its base file after the log scan when the merge schema is known
(`defers_base_open` in `file_group/reader_v2/engine.rs`), because only the scan can say which base
columns the merge does not need (7.11). Without a merge schema there is nothing to leave out, so the
base file is opened alongside the scan.

For a deferred Parquet base file `base_footer_prefetch` fetches the footer alongside the scan, with
the page index when there is a page selector, so that the open is not one more round trip after it.
`read_stream_with_footer` (`file_group/base_file/parquet.rs`) opens the file from that footer. A
failed prefetch yields nothing, and the open then fetches the footer itself and reports what goes
wrong.

The prefetch also fetches the first row group's chunks of the columns that the read will certainly
decode (`seed_row_group`):

- A merge by position decodes the caller's columns whatever the scan decides, so only the requested
  columns are fetched.
- A merge by key also reads the merge columns, such as the record key and the ordering field. They
  are fetched with the others so that the read stays one request.
- Nothing is seeded when a selector or a row filter will be used. A pruned row group is never read,
  and a row group in which no row passes the filter never needs its output columns.

A failed seed costs only the overlap. `SeededRowGroup` records the file size, so that a file
reopened at another size, which has another footer, does not use it, and a request outside the row
group's span drops it. Its bytes go through the same splitting and counting readers as the rest
(7.13), so they count as data read.

The prefetch runs as its own task on a multi-thread runtime. Joined with the scan on one task it
would progress only while the scan waits, and the scan's decoding would hold back the chunk fetch
that the footer makes possible. When the scan fails, the prefetch is dropped and thereby aborted.

### 7.11 Columns left unread

A base column is left unread when the merge does not need it, the output does not carry it, and
nothing is pushed into the read. `base_columns_unneeded` on the record buffer
(`file_group/reader_v2/buffer/mod.rs`) names the candidates. The vectorized merge by position names
the record key, unless a key field is also an ordering field. Any row filter, row group selector or
key predicate turns this off, because a filter may read any merge column.

The merge still expects the column in its schema, so `stand_in_columns`
(`file_group/reader_v2/engine.rs`) fills it: with nulls if it is nullable, and with empty strings if
it is a non-nullable string. A column of any other type is read as usual (`can_stand_in`).

### 7.12 The footer fetch

One request normally covers the footer. Without a hint a footer read costs two round trips, one for
its length and one for the footer, so `FOOTER_SIZE_HINT` (`file_group/base_file/parquet.rs`) asks
for a tail of the file instead. The hint is far larger than a plain Parquet file needs, because a
Hudi base file can carry its record key bloom filter as a key-value entry of the footer. A footer
larger than the hint costs one more request and nothing else.

The hint applies only to files of at least `FOOTER_HINT_MIN_FILE_SIZE`, four times the hint, so that
the bytes fetched past the footer stay a small share of the file. A smaller file would be fetched
almost whole by the hint and fetched again chunk by chunk by the read. Opens that need only a schema
or statistics read the footer by its length, because no data read follows to pay for the extra
bytes. The row count estimate (`fetch_metadata_with_size_fallback`) does use the hint when it has a
recorded file size, although no data read follows it either.

The page index rides with a hinted footer. Writers place it just before the footer, so it is usually
among the bytes the hint has already fetched, and `load_footer` parses it from there without a
request. After a footer read by length, `with_page_index` fetches the page index only once the row
group selector has kept something. A page index that fails to load leaves the read unpruned and does
not fail it.

### 7.13 The stack of byte readers

A Parquet read goes through four readers, assembled in `builder_for`
(`file_group/base_file/parquet.rs`): `PrefetchingReader` over `CountingReader` over
`SplittingReader` over `ObjectStoreReader`. The order matters: counting sits above splitting, so a
range fetched in parts still counts as one call.

**Counting** is kept per `Storage` in `ReadVolume` and not in the object store, because the store is
shared by many readers and its counts would be everyone's. Footer and page index bytes are left out
(`UncountedStoreFetch`), because the counters measure the data read. One `get_byte_ranges` call
counts once with all its bytes, so `io_calls` counts calls and not ranges. The file's row group and
row counts are recorded once per read of the data (`apply_options`), so a schema-only open does not
inflate what `row_groups_read` and `rows_out` are compared with.

**Splitting** turns a large range into concurrent requests (section 15.3). For a Parquet call,
`SplittingReader` first coalesces the requested ranges that lie close together, and then splits each
coalesced range that is longer than one part. A call whose coalesced ranges all fit in one part
passes through unchanged, with the ranges as they were requested.

**Prefetching** overlaps the fetch of the next row group with the decoding of the current one. The
Parquet stream asks for a row group only when it is done with the previous one, so without this the
two never overlap.

- The reader learns which columns to prefetch from the requests themselves, by mapping each one back
  to a row group and a leaf column. That covers the filter columns and the projection without
  resolving either mask.
- With a row filter it learns only the first request of each group, the filter stage that every
  group fetches, because later stages are fetched only when a row survives.
- A row group that a page selection reads in part is not prefetched, since whole chunks are exactly
  the bytes that page skipping saves.
- A prefetched chunk is used only when it holds the whole requested range, so page-level requests
  stay correct.
- A prefetch that fails or returns the wrong size is dropped and the range is fetched normally, so
  an error can surface only through the real fetch.
- At most the current and the next group are held, and dropping the reader aborts the task.
- The prefetch is a spawned task and not a stored future, because a stored future makes no progress
  while the consumer decodes. On a current-thread runtime it progresses only when the consumer
  yields, and without a runtime the read runs without a prefetch.

### 7.14 Two-level lists of maps

A Parquet file with a two-level `array<map>` column has its footer rewritten before the Arrow schema
is built (`schema/parquet_list_norm.rs`). `ObjectStoreReader::get_metadata`
(`file_group/base_file/parquet.rs`) does this for base files, and `file_group/log_file/content.rs`
for Parquet log blocks.

The Avro writer for Parquet writes this shape by default (`write-old-list-structure`): the list's
element is a REPEATED map group. The Parquet crate parses such a footer but refuses to convert it to
Arrow with "Map cannot be repeated". Java Hudi reads these files, so tables already written this way
have to stay readable.

The rewrite inserts a REPEATED `list` wrapper around the map and makes the map REQUIRED. The
repeated level moves to the wrapper and REQUIRED adds none, so the definition levels, the repetition
levels and the order and number of the leaves stay the same. The same data bytes therefore decode to
the same values, and the row group metadata and page indexes are used as they are.

Gotcha: the wrapper must not be named `array` or `<list>_tuple`, because the Parquet crate takes a
group of either name as the element itself.

### 7.15 HFile base files

An HFile value is an Avro datum without a schema, and the file info block carries the writer schema.
`HFileBaseFileReader` (`file_group/base_file/hfile.rs`) decodes against that schema, which gives a
base file and a log block of one table the same columns, so that they can merge.

**Decoders.** `decoded_schema` returns the unused decoder and the schema registration along with the
schema. Building a decoder parses the writer schema again, and that parse dominates the read of a
small HFile, so the first window uses the returned decoder. Later windows build a new one from the
registration, because `arrow-avro` does not fully reset a union decoder's state on flush.

**Keys.** A key predicate selects data blocks through the block index (`blocks_for_predicate`), and
a block is the smallest unit that can be read. `decode_window` therefore drops the entries of keys
nobody asked for before it decodes them. This saves the decoding and keeps the entry keys aligned by
position with the decoded rows for `fill_empty_entry_keys` (8.10). `KeyPredicate::matcher` hashes
the wanted keys once per window, because a linear search would cost records times keys. A window in
which no key matches still yields a batch with the decoded schema.

**Failures.** After a window fails, no later window is returned, so a caller cannot mistake the rest
of the file for the whole.

**Counts.** A request for the row count alone is answered from the trailer, which stores it. With a
key predicate it is not, since the trailer counts the whole file. An open for statistics is always
ranged, since the length and the row count come from the trailer.

### 7.16 Lance base files

`LanceBaseFileReader` (`file_group/base_file/lance.rs`) uses one I/O scheduler per reader and opens
its store under a built-in URL scheme, `file` or `memory`, with no options. The store registry of
the Lance library is global, so a foreign scheme or cloud options would be warned about or validated
there, while the built-in schemes are enough to choose the block size for local or remote reads.

`LanceObjectStoreAdapter` (`file_group/base_file/lance_object_store.rs`) bridges two major versions
of the `object_store` crate, whose traits are unrelated types to the compiler. It is read only:
writes return `NotImplemented`. It keeps the `NotFound` variant, because callers decide on it.

Limits of the format and its library:

- The library refuses a projection of zero columns, so a request for the row count alone returns one
  batch with an empty schema from the file's metadata.
- The decoders do not evaluate filters, so callers apply row predicates to the batches.
- The files expose no minimum and maximum per column, so their statistics have empty bounds and
  pruning keeps the file.
- Column names are matched case-sensitively.
- Version 2.0 of the format stores no validity for a struct, so a null struct and a struct whose
  children are all null read back the same. `restore_struct_nulls` restores struct nulls only under
  a BLOB column. A valid BLOB value always has a non-null child, which makes the difference
  recoverable there and nowhere else.

### 7.17 The completion time of a base file

`BaseFile::completion_time` (`file_group/base_file/mod.rs`) does not say whether the file may be
read. Below table version 8 it is never set, and from version 8 a file without one is either pending
or archived. `CompletionTimeView::is_committed` decides (section 2).

## 8. Scanning log files

### 8.1 Which log files are read, and in which order

Log files are scanned oldest first: by the instant in the name, then log version, then write token,
as Java's `HoodieLogFile#getLogFileComparator` orders them. `LogFile` (`file_group/log_file/mod.rs`)
breaks a remaining tie by extension and file ID. Java 1.2.1 breaks it by the file's suffix, and Java
master first by the kind of log file (data, deletes, CDC, archive) and then by the suffix.
Completion time is not part of the order, because an archived delta commit has none and its files
still have to sort among the active ones.

The instant in a log file's name means different things by table version. Below version 8 it is the
base instant of the file slice, and from version 8 it is the requested time of the delta commit that
wrote the file. Java's `HoodieLogFile#getDeltaCommitTime` returns the same name part for both.

`InputSplit::new` (`file_group/reader_v2/input_split.rs`) sorts the files itself, because a caller
may pass them newest first, which is the order in which Java's `FileSlice` keeps them. The sort
looks at the file name and not at the partition path before it, and it compares two paths as text
when one of the names does not parse.

`InputSplit::new` also drops the change-data-capture log files, whose names end in `.cdc`, as the
constructor of Java's `InputSplit` does. They hold change records, and a merged read must not take
them for rows of the table.

Section 2.5 says which log files are readable. Below table version 8 an admitted file can still hold
blocks of a failed write, which the scan excludes block by block (8.4).

### 8.2 The three passes

`BaseHoodieLogRecordReader::scan_internal` (`file_group/reader_v2/log_record_reader.rs`) mirrors
Java's `BaseHoodieLogRecordReader#scanInternal`. It first walks the block headers of all files
(8.6), and then:

| Pass | Function | Purpose |
|---|---|---|
| 1 | `forward_scan_pass1` | Goes through the headers in log order and decides which blocks are admitted. |
| 2 | `reverse_scan_pass2` | Puts the admitted blocks in merge order and resolves log compaction. |
| 3 | `fetch_and_merge_windows` | Fetches, decodes and merges the blocks. Does not run when `scan_internal` is called with `skip_processing_blocks`. |

`select_log_blocks` runs the first two passes, and merged, unmerged and changelog reads all use it,
so they select the same blocks.

Passes 1 and 2 need only the header of a block, so content is fetched and decoded only for a block
that was admitted. An excluded block costs no fetch of its own, and one whose content cannot be
decoded does not fail the read. The walk applies no instant range of its own, so there is one set of
rules that excludes blocks.

### 8.3 Pass 1: the gates

Every block goes through these gates in `forward_scan_pass1`
(`file_group/reader_v2/log_record_reader.rs`), in this order:

1. A corrupt block is skipped and counted.
2. A block whose instant is later than the latest instant of the read is skipped.
3. A block whose instant is not committed, or is inflight, is skipped. This is the completion gate
   (8.4), and it is a no-op when its inputs are absent.
4. A block outside the instant range is skipped.
5. A rollback command block removes the blocks of its target instant.

Gates 2 to 4 do not apply to command blocks. A rollback block has to work even when its own instant
is out of range or not committed. Before gate 2, a block without an instant in its header is
skipped, and a rollback block without one therefore removes nothing.

**Difference from Java.** A command block that is not a rollback, and a block of a type that the
scan does not merge, such as CDC data, are ignored. Java fails the read
(`BaseHoodieLogRecordReader#scanInternal`).

A rollback removes only the blocks that came before it, so Pass 1 needs the blocks in log order.
This is why `walk_log_headers` returns the walks in file order.

Gotcha: an empty `latest_commit_time` means that there is no upper bound, and must not reach gate 2
as it is. The gate compares instants as strings, and every instant is greater than the empty string,
so an empty bound would drop all log records and return the base file alone, without an error.
`scan_log_files` and `load_unmerged_logs` (`file_group/reader_v2/buffer/loader.rs`) replace it with
`MAX_INSTANT_TIME`.

### 8.4 The completion gate

`CompletionGate::admits` (`file_group/reader_v2/log_record_reader.rs`) admits a block when its
instant is in the set of completed instants or sorts before the archived boundary, and is not
inflight. Section 2.5 explains why the gate exists, where its inputs come from, and which reads have
none: those of a table from version 8 on, and those of a caller without a timeline. Without inputs
every block passes the gate.

**An unpopulated gate admits every block.** A gate with no completed instant and no archived
boundary cannot tell whether any instant is committed. Excluding every block would drop committed
changes and return the rows of the base file without an error. An inflight set alone does not change
this, while an archived boundary alone is enough for the gate to work. A table that has log files to
read has instants on its timeline, so an unpopulated gate means that the inputs were lost before the
scan, and `forward_scan_pass1` logs one warning for it. The check in Java has no such fallback.

`allow_inflight_instants` has no effect in this reader. The field mirrors Java's
`allowInflightInstants`, and `ReaderParameters` never sets it.

### 8.5 Pass 2: merge order and log compaction

Pass 3 has to merge the oldest instant first, and the blocks of one instant in the order in which
they are in the log. A later block overwrites an earlier one for the same key under commit-time
ordering, so this order decides the result. `reverse_scan_pass2`
(`file_group/reader_v2/log_record_reader.rs`) goes from the newest instant to the oldest and appends
the blocks of each to a deque, in reverse order within the instant. Draining the deque from the back
undoes both reversals.

The pass runs from the newest instant because a log-compacted block has to be seen before the
instants it replaces. The block names them in its `COMPACTED_BLOCK_TIMES` header. Pass 2 maps those
instants to the compacted one, and follows the mapping when a compacted block was compacted again.
When it reaches an original instant, it queues the blocks of the compacted instant in its place.

Three things hold after Pass 2:

- Each instant is queued at most once, so a compacted block that replaces several instants is merged
  once.
- `instant_times_included` and `valid_block_instants` hold the same instants, one as a set and one
  as a list. The list is newest first. Java reverses its list, so there it is oldest first.
- These are exactly the instants whose blocks are in the deque.

### 8.6 Walking the headers

The walk reads the block headers and leaves the content where it is
(`LogFileReader::read_next_block_metadata_only` in `file_group/log_file/reader.rs`,
`LogBlockContentLocation` in `file_group/log_file/log_block.rs`). It can then walk a large file
without holding it.

**Concurrency.** `walk_log_headers` (`file_group/reader_v2/log_record_reader.rs`) walks up to
`LOG_FILE_WALK_CONCURRENCY` log files of a slice at the same time, so that their requests overlap. A
walk holds at most one fetch window while it runs, so this number also bounds the memory of the
walks. The results come back in file order whatever order the walks finish in.

A slice of the `files` partition of the metadata table uses the higher
`FILES_PARTITION_LOG_FILE_WALK_CONCURRENCY`. Each of its log files holds the file listing of one
commit and is small, and compaction of the metadata table keeps them few
(`hoodie.metadata.compact.max.delta.commits` is 10 by default). Query planning waits for them, so
they are all read at once. Other metadata partitions keep the ordinary bound, because one log file
of the record index can hold the keys of a whole load.

**Content already in hand is kept, not decoded.** A log file smaller than one window arrives whole
with the first request, so deferring its content would only cost a second request. The walk keeps a
whole block that lies inside the fetch window, and the start of a block that runs past it. The kept
bytes are copied, because a `Bytes` slice would keep the whole window in memory.

The window budget of Pass 3 does not cover these bytes, so all walks of a scan reserve them from one
shared `ResidentBudget`. The bound then holds for the scan and not per file. Its size is one window
for each walk of the ordinary bound. With a single window for the whole scan, only the first of
several large log files could keep the start of its block.

**One yield per file.** Each walk yields once to the scheduler after its file. A small log file
needs a single request, which can complete before the task is ever suspended, and Pass 3 then
decodes bytes that are already in memory. Without the yield nothing in the scan is certain to reach
the scheduler, and on a runtime with one worker every other task would wait for the whole scan.

**The trailer is read beside the window** (`BLOCK_TAIL_PREFETCH_SIZE`, `StorageReader::fetch_beside`
in `storage/reader.rs`). Reading the trailer, the footer and the next magic through the window would
replace the window, and the next header read would fetch it again.

The content range starts at the content length field and not after it. The decoder reads that field
itself, so the deferred and the immediate path decode the same bytes.

### 8.7 Corrupt blocks

A corrupt block costs its own span and not the rest of the file. A log block records its length
twice, in the header and in a trailing pointer. `is_block_corrupted`
(`file_group/log_file/reader.rs`) requires the two to agree, the pointer to lie inside the file, and
a magic or the end of the file to follow.

- Gotcha: the trailing pointer also counts the magic, which the header's length does not.
- The arithmetic is checked, so a garbage length gives a corrupt block and not a panic or a huge
  allocation.
- A file that ends right after the magic holds a corrupt block too.

The check runs while the headers are walked, because a corrupt block cannot be trusted to say where
the next one starts. `scan_for_next_block_offset` searches for the next magic, starting past the bad
block's own. Its windows overlap by one byte less than the magic, so that a magic across a window
edge is found.

The check runs on every storage scheme. Java skips it where `StorageSchemes#isWriteTransactional`
holds, on the ground that such a store never shows a partial write.

A content length that disagrees with a sound block span is an error and not a corrupt block. The
block is whole, so skipping it would drop its records, or bring back rows that a delete block
removes. Only the header walk compares the two lengths, and the scanner of 8.18 does not.

### 8.8 Pass 3: fetch windows

`fetch_and_merge_windows` (`file_group/reader_v2/log_record_reader.rs`) fetches the content of one
window, merges it and drops it before it fetches the next. The content that is fetched and not yet
merged is therefore bounded by one window, or by one block that is larger than a window, and not by
the size of the slice. The window size is `hoodie.memory.dfs.buffer.max.size`, which also sets the
fetch window of the header walk.

`plan_content_windows` builds a window from blocks that follow each other in merge order, are in the
same file and fit the budget:

- It must not reorder blocks to batch more of them. A window is merged before the next one is
  fetched, so an older record would then overwrite a newer one.
- A window never spans files, because a `LogBlockFetcher` reads one file.
- A block larger than the budget gets a window of its own, because its content has to be whole to be
  decoded.
- A block whose start the walk kept is also fetched alone, so that only the rest is read.
- A block with nothing to fetch is in no window. It is still merged in its place, because the merge
  runs through every block up to the last one of the window that was just fetched.

`fetch_window` reads the ranges of a window in one `get_ranges` call. The default `get_ranges` of
the `object_store` crate merges ranges that are close together into one request, and on object
storage the number of round trips costs more than the bytes. A block alone in its window goes
through `read_content_with_prefix`, which can split a large read into parallel parts.

The fetch is the only await in Pass 3. `process_data_block` on the record buffer is a synchronous
trait method, so the buffer is not borrowed across an await.

`queued_block_content` refuses a block that has neither fetched bytes nor content of its own. The
prefetch covers exactly the block types that Pass 3 decodes, so such a block never recorded where
its content is, and passing it on would drop its records without an error. The bytes that the walk
kept are taken out of the block when it is decoded, so they are released during the merge and not at
its end. `merge_blocks` releases them for command and corrupt blocks as well.

`load_content` and `decode_fetched` (`file_group/log_file/log_block.rs`) check the number of bytes
received. A ranged read past the end of a file is clamped, and a short buffer would fail deep inside
a format decoder with a message that says nothing about the cause.

A block drops its content location once it is decoded, as Java's `HoodieLogBlock#deflate` drops the
content bytes. A block that decodes to nothing, such as a command block, keeps it, since a second
call would otherwise be an error.

### 8.9 The key filter, the row filter and the projection

`block_decoder` (`file_group/reader_v2/log_record_reader.rs`) builds one `Decoder`
(`file_group/log_file/content.rs`) for the scan, because its schemas and filters are the same for
every block. What each block type honours differs:

| Setting | Applied when | Used by |
|---|---|---|
| Key filter (`with_key_predicate`) | Always | HFile blocks. Others return every record. |
| Row filter (`with_row_filter`) | `mor_pk_safe` holds, and a table schema is given | Parquet blocks that need no timestamp repair. |
| `log_projection` (`with_projection`) | Always for Parquet blocks, and without a reader schema for Avro blocks | Full Avro blocks, to choose the columns decoded. Parquet blocks, to choose the columns promoted (8.11). |

**The key filter needs no condition**, because the merge is per key: a record of another key cannot
change what the requested keys merge to.

**The row filter needs the record key.** `mor_pk_safe` means that the filter uses nothing but record
key columns. The base file read has a second case, that the slice has no log files, but a log block
exists only on a slice that has them (7.4). `Decoder::with_row_filter` leaves this question to the
caller. The decoder itself withholds the filter from a block that needs the logical timestamp repair
(section 13), because a pushed predicate sees the stored values, which the labels misdescribe.
Without a table schema to check against, the repair cannot be ruled out, so the filter is withheld
from every Parquet block. The required schema is not used as a substitute.

**The projection keeps the fields that mark a delete.** `log_projection` keeps the columns of the
merge schema and `_hoodie_is_deleted`, `_hoodie_operation` and the field of the custom delete
marker. A log record can carry these fields although the merge schema does not have them, and
without them a delete would be decoded as an ordinary row. The marker field comes from the
`DeleteContext` and not from the config, because below table version 9 it is derived from a legacy
payload class and no config key names it.

### 8.10 HFile log blocks

`Decoder::with_key_predicate` (`file_group/log_file/content.rs`) narrows an HFile log block to the
data blocks that can hold the wanted keys. The block's content is an HFile with its own block index.
The content is already in memory, so this saves decoding and merging, not I/O.

The selected data blocks are decoded on several threads (`decode_blocks_in_parallel`). A metadata
table log block written by a bulk load can hold a whole shard of the record index, so one lookup may
have to inflate many blocks, and on one thread that is the longest step of the lookup. The threads
come from one process-wide `ThreadBudget`, so concurrent lookups share the cores.
`MIN_BLOCKS_PER_THREAD` keeps a small lookup on the calling thread. When a thread fails to start,
the caller decodes its part.

`Decoder::with_hfile_as_records` chooses the shape of the result, because only the caller knows
which one it needs. Set to true, it gives Arrow batches, the only shape the record buffer takes.
Left false, it gives raw keys and values, which the metadata table decodes with its own schema.

The writer of an HFile log block may leave the record's key column empty, because the HFile entry
already holds the key. The decoder fills the column from the entry key (`fill_empty_entry_keys` in
`hfile/record_key.rs`). Otherwise updated rows would come out with an empty key, next to base rows
that hold theirs.

### 8.11 Parquet log blocks

Promoted and Variant columns are converted to the table's types before the merge
(`file_group/log_file/content.rs`), and only the columns the read needs are promoted. Columns that a
partial-update block lacks stay missing. `ensure_promotions_kept_values` fails the read when a
conversion added a null, for example for bytes that are not UTF-8 read as a string, because a null
there would be silent loss.

### 8.12 Avro records and the schema they are decoded to

Hudi frames each Avro record of a data block with a four-byte length and nothing else, while the
Arrow Avro decoder expects a single object encoding prefix: a two-byte marker and the writer
schema's fingerprint. `AvroBlockDecoder` (`file_group/log_file/avro.rs`) registers the schema once
and puts the ten bytes that result in front of every record body.

**Full blocks** are decoded at their writer schema, because no production caller supplies a reader
schema (13.3). In a merging read, `with_projection` (`file_group/log_file/content.rs`) narrows the
writer schema to the wanted columns (`narrow_avro_record`). A named type that is defined inside a
dropped field moves to its first remaining use, since later fields refer to it by name.

With a reader schema, the Avro decoder resolves a full block up to it, and promoted columns arrive
in the promoted type. A block is instead decoded at its writer schema and converted afterwards when
it lacks a field of the reader schema, needs a promotion that the Avro decoder is not used for
(13.9), or holds a shredded Variant. The conversion fills a missing nullable column with nulls and
fails on a missing non-nullable one. It does not use the defaults of the reader schema.

**Partial-update blocks** are decoded at their own schema. Resolving one would invent the columns
that the writer left out, and the merge has to know which ones those were (section 11). The value of
the `IS_PARTIAL` header decides, not its presence (`is_partial_update_block`), as Java's
`HoodieDataBlock` parses it as a boolean. A block with `IS_PARTIAL=false` is a full block. The
batches of a partial block are marked with `PARTIAL_UPDATE_SCHEMA_KEY`, because a record that
happens to carry every projected column still has to merge as a partial update.

**Rebuilding the decoder.** The inner decoder is rebuilt after each full batch, because its union
decoder does not reset the per-branch counts on flush. The rebuild is lazy, so a block that ends on
a full batch does not build a decoder in vain, and the kept registration spares it one of the two
schema parses. Data blocks are decoded in batches of the block's record count, up to
`AVRO_DATA_BATCH_ROWS_MAX`, and not in batches of the read's batch size, so that most blocks need no
rebuild.

**The setup cache.** `avro_block_setup` caches the registered schema and the way a block is
resolved, for the whole process. A slice reads several log files, each with its own `Decoder`, and
the blocks of recent commits usually share one schema. The key compares the full inputs and not a
hash, since a collision would decode with the wrong schema. The decoder itself is built per block,
because it holds stream state. The cache is cleared when it reaches `AVRO_BLOCK_SETUPS_MAX`.

### 8.13 Delete blocks

The ordering value of a delete record is stored as a union of wrapper records, one per type, and
`unwrap_ordering_values` (`file_group/log_file/content.rs`) turns that into the plain column the
merge compares:

- A null branch becomes a null cell, which is a delete without an ordering value.
- The union is kept as it is when any row holds an `ArrayWrapper`, which is how several ordering
  fields are stored, because only a decode per row can represent such a composite.
- Otherwise the block may use one scalar type, and mixed types are an error.
- Gotcha: `IntWrapper(0)` is the exception, because Java writes it for a delete without an ordering
  value whatever the ordering column's type is. It becomes a null when the other rows use another
  wrapper.
- A timestamp wrapper keeps its unit, so that a timestamp does not look like a plain long.

### 8.14 Damaged content fails the read

The number of rows decoded is compared with the number the block stores (`check_decoded_rows`,
`check_content_ends` and `parquet_row_count` in `file_group/log_file/content.rs`). Records can go
missing without an error: the Avro decoder takes an empty body without yielding a row, an HFile
index can leave out a block, and a Parquet file whose total row count alone is damaged reads as
empty. For an HFile block, `HFileReader::collect_records` (`hfile/reader.rs`) compares the entries
it read with the count in the trailer. The comparison with the stored number is left out for a
Parquet block with a pushed row filter and for an HFile block read with a key predicate, which
return fewer rows on purpose.

A frame's declared length is trusted for at most `MAX_PREALLOCATED_FRAME` of allocation, so a
damaged length cannot reserve memory the block does not have. `panic_as_error` turns a panic of the
Parquet crate on a damaged page, footer or Variant value into an error, so that one bad block fails
its read and not the process.

### 8.15 Block versions

Log block versions 2 and 3 lay out Avro data blocks the same way, so both are read
(`file_group/log_file/content.rs`). A delete block is accepted at version 3 only. Delete blocks of
versions 1 and 2 hold Java objects written with the Kryo library, which this reader cannot decode
(`HoodieDeleteBlock#serializeV2` against `HoodieDeleteBlock#serializeV3`). An HFile block has no
version prefix in its content.

Gotcha: `LogBlockVersion` (`file_group/log_file/log_block.rs`) is not `LogFormatVersion`
(`file_group/log_file/log_format.rs`). The first describes a block's content and the second the
frame around it.

### 8.16 Skip-merge reads

A skip-merge read does not use a record buffer. `load_unmerged_logs`
(`file_group/reader_v2/buffer/loader.rs`) streams the rows of the selected log blocks one block at a
time, oldest block first, and keeps the rows and the operations as they were stored. It leaves out
delete blocks, because they hold no rows, as Java's
`UnmergedFileGroupRecordBuffer#processDeleteBlock` does.

### 8.17 Eager and lazy scans

Reads always scan eagerly. `HoodieMergedLogRecordReader`
(`file_group/reader_v2/merged_log_record_reader.rs`) mirrors Java's class of the same name, and
wraps the base reader where Java extends it. `Builder::build` runs the scan at once when
`force_full_scan` is on, which is the default as in Java, and a later `scan_with_skip` then does
nothing. The lazy form and point lookups (`should_lookup_records`) exist for parity with Java, and
nothing uses them.

### 8.18 The scanner that reads whole files

`LogFileScanner` (`file_group/log_file/scanner.rs`) serves file group reader version 1, the metadata
table and the record index. It returns the records of the blocks in path order, refuses a mix of
Arrow and HFile data blocks, and leaves CDC blocks out of a row merge. A rollback block removes all
blocks of its target instant, and not only the earlier ones as in 8.3.

`scan_hfile_records` reads a log file with delete blocks alone as tombstones, because a write that
only deletes leaves such a file after a metadata compaction. It groups records with their own
block's writer schema, since another writer's blocks may use another schema than the base file.

### 8.19 Block summaries

`FileGroupReader::read_log_blocks` (`file_group/reader.rs`) reports what each block holds without
decoding the data (`file_group/log_file/summary.rs`). The record count comes from a fixed place in
the content: the count field of an Avro block, the trailer of an HFile block, the footer of a
Parquet block. Only delete blocks are decoded. A corrupt block, a delete block below version 3 and
an unknown content version give no count. A command block that has content is an error, because it
is a data block with a damaged type.

## 9. Record buffers

A record buffer holds the log records of one file slice and merges base rows against them. Section
10 covers which record wins, section 11 partial updates, and section 12 memory.

### 9.1 The trait and its implementations

`HoodieFileGroupRecordBuffer` (`file_group/reader_v2/buffer/mod.rs`) mirrors Java's interface of the
same name. It has two implementations: `KeyBasedFileGroupRecordBuffer`, the default, and
`PositionBasedFileGroupRecordBuffer`. The main differences from Java are:

- `FileGroupRecordBuffer` (`file_group/reader_v2/buffer/record_buffer.rs`) is an abstract class in
  Java and a struct here. The key-based buffer holds it as a field, and the position-based buffer
  holds a key-based buffer, where Java's class extends it.
- Java's `SortedKeyBasedFileGroupRecordBuffer` has no counterpart. `load_unmerged_logs`
  (`file_group/reader_v2/buffer/loader.rs`) does the work of `UnmergedFileGroupRecordBuffer` without
  a buffer.
- A block is decoded before it reaches the buffer, where Java's buffer triggers the decoding
  (`FileGroupRecordBuffer#getRecordsIterator`). `process_data_block` and `process_delete_block` take
  the content out of the block, so Java's separate deflate step is not needed.
- `BufferedRecordConverter` (`file_group/reader_v2/buffered_record_converter.rs`) has no
  implementation, and no caller sets the engine's `Option` of it. Java's
  `BufferedRecordConverter#createConverter` picks one by `IteratorMode`. Here the `OutputConverter`
  projects the output.

The trait requires `Send` and not `Sync`, because a buffer can hold a boxed `RecordBatchReader` as
its base source, which is not `Sync`. A buffer is always owned or used through `&mut`, so nothing
needs to share it between threads.

The constructor of the key-based buffer returns an error when the schema handler carries no delete
context. `prepare_required_schema` always stores one, so its absence can only be a mistake in how
the reader was put together, and library code must not panic on it.

### 9.2 Which buffer a read gets

`get_record_buffer` (`file_group/reader_v2/buffer/loader.rs`) builds the position-based buffer when
every condition below holds, and the key-based buffer otherwise.

| Condition | Why |
| --- | --- |
| the read asks for a merge by position (`use_record_position`) | as in Java |
| the read does not emit deletes | such a read has to rebuild the original key fields |
| the split has a base file | positions are positions in that file |
| the commit time of the base file is known | a block names the base file of its positions by it |
| the base file is Parquet, or its format is unset | the row-position column is Parquet's virtual row number |

An unknown commit time is not an error, because a merge by key does not need it. A skip-merge read
and a slice without log files never get here, since the reader handles both without a buffer. A read
that asks for sorted output is refused before the choice, because neither buffer would give the
order it asked for.

Gotcha: `HoodieFileGroupReader::use_record_position` (`file_group/reader_v2/engine.rs`) has to state
the same condition, because it decides whether the base read carries the row-position column. If the
loader alone chose the position-based buffer, the buffer would look for a column that the base
batches do not have. The engine spells out the log files and the skip-merge read as well, and both
call `base_file_is_parquet`.

The rule follows the `HoodieReaderContext#setShouldMergeUseRecordPosition` call in Java's
`HoodieFileGroupReader`: positions requested, no skip-merge, log files present, and a Parquet base
file. The conditions on emitted deletes and on the commit time are added here.

The choice is not final: a block without usable positions turns the read into a merge by key (9.10).

### 9.3 The contract with the stream

The buffer merges, and the stream owns the base file. `MergeSource::Buffered`
(`file_group/reader_v2/merge_iterator.rs`) passes base batches one at a time to `merge_base_batch`,
then calls `drain_log_only_inserts`. The base file can then be read asynchronously while the buffer
stays synchronous, because nothing it owns has to be awaited. Only the holder of the source can say
that the base is exhausted.

**`merge_base_batch`.** `Ok(None)` or an empty batch means that this base batch contributed no rows,
not that the base file has ended. Gotcha: treating the two as the same would stop the scan at the
first base batch that log deletes remove in full, and every later base row would be lost.

**`drain_log_only_inserts`.** It returns the records that no base row matched, at most
`DEFAULT_BATCH_SIZE` rows per call, and has to be called until it returns `Ok(None)`. Stopping
sooner would drop the remaining inserts, so the stream stays in `BufferedState::DrainingLogInserts`
until then. The bound keeps a spilled map from being loaded back into memory in one piece, which is
what the spill is there to prevent. In the key-based buffer:

- The first call moves the map into a `SpillDrainIter`. Nothing may add records after that, because
  they would go to a new, empty map. The stream keeps to this, since the drain is the last state it
  enters.
- An error ends the drain and drops the iterator. A retry on the same iterator would skip the record
  that failed and return the rest as if nothing was missing.
- The iterator is dropped as soon as it is exhausted. It owns the RocksDB handle and the spill
  directory, which would otherwise stay until the whole buffer is dropped.

**The row-at-a-time path.** As in Java, the buffer can also own the base source and be driven
through `has_next` and `next`, `merge_and_collect_with_stats` or `next_merged_base_batch`. Only
tests do this. The fields `base_file_source`, `current_base_batch`, `base_row_idx` and
`log_record_iter` of `FileGroupRecordBuffer` belong to it. Its `has_next_log_record` collects all
remaining records at once, without the bound of the drain. Every error on this path is returned,
because reporting one as the end of the input would cut the output short with no sign that rows are
missing.

### 9.4 The key-based buffer

`KeyBasedFileGroupRecordBuffer` (`file_group/reader_v2/buffer/key_based.rs`) merges every log record
into a map by record key while the logs are scanned, then merges the base file against that map.

The first base row that matches a log record removes it from the map. A second base row with the
same key passes through unchanged, as in `KeyBasedFileGroupRecordBuffer#hasNextBaseRecord` of Hudi
1.2. Gotcha: when a base file has several rows with one key, a delete therefore removes only the
first of them. Java's master remembers the deletes it has applied (`appliedDeletes`) and merges each
later row of the key with them.

Log records merge into the map through `merge_in_place` and `merge_in_place_owned`, which look up a
key that is already buffered only once. A read followed by an insert would hash the key again and
clone the record. Two cases still pay for that: a map that has a disk tier, and the fill for
`IGNORE_DEFAULTS` and `FILL_UNAVAILABLE` between two full records (section 11).

`get_log_records` returns only the in-memory tier, because its callers need the schema of any one
record and loading the spilled entries would have no bound. Gotcha: a map whose entries have all
been spilled gives no schema this way. That matters only for a read without a required schema and
without a base file.

### 9.5 The batch kernel

`merge_one_base_batch_kernel` (`file_group/reader_v2/buffer/key_based.rs`) merges a whole base batch
at a time, so that a base row without a log record costs one lookup and one bit, and no record is
built for it. Even its ordering value stays unread (section 10.8). The kept rows are filtered in one
Arrow call and the changed rows are appended. The output is therefore not in base file order:
replaced rows move to the end of their batch.

- A batch in which no row was dropped or replaced is returned as it is, which is the common case.
  The log map and the update counts are up to date at that point, so the shortcut loses nothing.
- A log record is sliced out of its batch only when it is partial or the table has a partial-update
  rule. A slice costs one `Arc` clone per column, and a full record that wins can stay a reference
  into its batch.

The position-based buffer reuses these kernels, because only the lookup differs. `BaseMatch` says
whether a base row finds its log record by record key or by row position, which is looked up as its
decimal string. In a match by position the kernel also uses that string as the `record_key` of the
base records it builds. The key column in the row is not touched, and the row-at-a-time path keeps
the real key.

`position_filter` holds the base positions that have a buffered log record. Almost no base row has
one, so one bitmap probe replaces a string and a hash lookup per row, and a base batch with no
position in the filter skips the row loop. Without a filter (`None`) every row is looked up, which
is the safe state when a position is not known. `note_position_key`
(`file_group/reader_v2/buffer/position_based.rs`) drops the filter when a map key from outside the
block loops is not a number, because leaving the key out would hide its log record.

### 9.6 Record positions in a log block

Positions are valid only for the base file that they were computed against, so every block is
checked before its positions are used. The header `RECORD_POSITIONS` holds the base row positions of
the block's records, and `BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS` holds the commit time of that
base file.

As in Java's `PositionBasedFileGroupRecordBuffer#extractRecordPositions`, a block has no usable
positions when the instant is missing, empty or not the commit time of the slice's base file, or
when the bitmap is missing or empty (`extract_positions`,
`file_group/reader_v2/buffer/position_based.rs`). Gotcha: an empty bitmap must not be read as
"nothing to match", because the records of the block would then be lost.

In an inline log block, `RECORD_POSITIONS` is a 64-bit Roaring bitmap in the portable format, in
Base64 with the standard alphabet (`decode_record_positions`,
`file_group/reader_v2/buffer/record_positions.rs`). Java's `LogReaderUtils#encodePositions` calls
`runOptimize()` before it serializes, so contiguous rows arrive as run containers, which the
`roaring` crate's `RoaringTreemap` reads. For its native log files, Java's master writes an ordered
list instead (`LogReaderUtils#encodePositionsAsLongList`), which this reader does not decode.

Gotcha: a bitmap has no order of its own and is read back in ascending order. The n-th position
belongs to the n-th record only because the writer sorts the records of a block by position first
(Java's `HoodieLogBlock#addRecordPositionsIfRequired`). `ingest_data_records`,
`ingest_delete_records` and the vectorized merge all rely on this.

A block whose number of records differs from its number of positions is refused
(`record_count_mismatch`). Every pairing would be a guess, and an update or a delete could be
applied to the wrong base row.

### 9.7 The row-position column

The base read adds the internal `Int64` column `_tmp_metadata_row_index`
(`ROW_INDEX_TEMPORARY_COLUMN_NAME`, `file_group/reader_v2/buffer/record_positions.rs`), named as in
Java. It holds each row's position in the whole base file and not in its batch, so a log record
finds its row whatever batch or row group the row is in.

The column must not reach a caller. It is added to the schema of the base source only, never to the
required schema, and the merge drops it when it brings a batch to the merge schema. When the merge
schema is taken from the base source, `without_row_index` (`file_group/reader_v2/engine.rs`) removes
it.

`base_row_position_array` returns an error when the column is missing or has another type. The
buffer cannot switch to a merge by key at that point, because its log records are already held by
position.

### 9.8 When the vectorized merge applies

The position-based buffer merges in one of two forms. The vectorized merge keeps whole log blocks
and never builds single records. The other form uses the record map and the kernels of 9.5, with
positions as map keys.

The vectorized merge applies when each log record either replaces its base row whole, removes it, or
has no effect, and when arrival order or ordering values alone decide which.
`vectorized_merge_applies` (`file_group/reader_v2/buffer/position_based.rs`) requires all of these:

- the merge mode is `COMMIT_TIME_ORDERING` or `EVENT_TIME_ORDERING`, since a `CUSTOM` merge needs
  the full rows of both sides;
- the table has no partial-update rule;
- `_hoodie_is_deleted` is the only delete marker in data blocks: no custom marker and no
  `_hoodie_operation` column;
- the read does not emit deletes.

The buffer leaves the vectorized merge for the record map (`leave_position_merge`) when one of these
happens:

- a block is marked as a partial update;
- a block has no usable positions, which also ends the merge by position;
- a data block lacks a column of the merge schema, which makes it partial even without the mark;
- the kept blocks outgrow their memory budget (section 12);
- the caller uses the row-at-a-time path or adds single records.

Leaving replays the kept blocks into the record map in the order in which they arrived. Gotcha: once
the blocks are folded into the position list there is nothing left to replay, so leaving is then an
error.

### 9.9 How the vectorized merge works

`build_position_merge_index` (`file_group/reader_v2/buffer/position_based.rs`) folds the kept
blocks, in log order, into one list sorted by position, whose entries say that a base row is
replaced by a given log row or is removed. `vectorized_position_merge` then costs one filter and one
gather per base batch: it masks out the base rows that the log wins, and appends the log rows that
replace them.

Positions within a batch are normally ascending and are found by binary search. A batch with
unordered or null positions is searched row by row, and a null position never matches. An update
that meets no base row is emitted when the base is exhausted (`drain_position_merge`), in chunks of
at most `DEFAULT_BATCH_SIZE` rows.

`gather` passes only the batches it uses to Arrow when there are at least eight batches and the
picked rows can touch at most half of them. Arrow visits every input batch once per output column,
so a sparse gather over many log batches would mostly visit batches without a picked row. A small or
dense gather takes all batches as they are, because remapping the row references costs more than it
saves.

### 9.10 Falling back to a merge by record key

A block without usable positions ends the merge by position for the rest of the read.
`fallback_to_key_based` (`file_group/reader_v2/buffer/position_based.rs`) moves the buffered records
from their positions to their record keys, and later blocks are merged by key, as in Java's
`PositionBasedFileGroupRecordBuffer#fallbackToKeyBasedBuffer`. The record map holds only one kind of
key at a time, so a position string is never confused with a record key.

Gotcha: the record key of a data record is read from its row and not from its `record_key` field,
because the disk tier rebuilds that field from the map key, which is the position string here. A
delete has no row to read, but its `record_key` field is reliable, because delete blocks always
carry record keys and the disk tier keeps them (section 12.8).

Two cases are errors here and not in Java:

- **Two buffered records with one record key** (`reinsert_rekeyed`), which happens when the base
  file has one key at more than one position. A merge by position updates both rows, but a map by
  record key has room for only one of the two updates, and the order of the map would decide which
  one is lost. Java overwrites the first record. The user can act on the error, by compacting the
  file group or by setting `hoodie.merge.use.record.positions` to false, and nobody can act on rows
  that are missing without a sign.
- **A delete without a record key.** Dropping it would bring a deleted row back. Java keeps it under
  its position and checks base rows against both kinds of key, which its code calls the hybrid
  strategy. That needs the position of the delete, and `drain_iter` does not return map keys.

The code for the hybrid strategy exists here (`needs_hybrid_strategy`, `hybrid_deletes`,
`apply_hybrid_delete`), but nothing turns it on. It works row by row on a base source that the
buffer owns. `merge_base_batch` has no such source, so it refuses the strategy with an error, since
a merge without it would return deleted rows.

### 9.11 What the reader asks after the log scan

Two questions are answered after the logs are scanned and before the base file is opened, because
the scan decides how the base is merged. Both calls fold the kept log blocks into the position list
if that has not been done yet.

- `base_columns_unneeded` names the merge columns that the buffer does not need from the base file.
  The vectorized merge names the record key fields, because it finds base rows by position alone,
  but not a key field that is also an ordering field, because event-time ordering compares the base
  row's value. Every other merge needs all columns.
- `merges_base_by_position` says whether base batches go through the vectorized merge. A batch then
  costs no lookup per row, so the base may be read in larger batches (section 14).

### 9.12 Record keys

`RecordContext::record_key_array` (`file_group/reader_v2/record_context.rs`) builds the merge key
for base rows and for log rows alike. The merge matches the two sides by string, so a key that is
rendered in one place cannot differ between them.

**Which columns form the key.** The key is `_hoodie_record_key` when the table populates meta
fields. With `hoodie.populate.meta.fields=false` (virtual keys) it is every field in
`hoodie.table.recordkey.fields`, or `_hoodie_record_key` when none is configured.
`RecordContext::record_key_fields_from` is the only parser of that list, and `ReaderContext`
(`file_group/reader_v2/reader_context.rs`) calls it, because two parsers could disagree. It drops
empty entries, so a trailing comma does not add a field without a name. The required schema is built
from the same list, as in Java's `FileGroupReaderSchemaHandler#getMandatoryFieldsForMerging`, so
every key column is present in the batches of a merge. Gotcha: `record_key_field` returns only the
first field and is not enough for a composite key.

**How a key is rendered.** `_hoodie_record_key` is `Utf8`, so its keys are the column itself with
shared buffers and no string per row. A virtual key column can have another type. `render_key_field`
(`keygen/record_key.rs`) renders it as the Java key generators do, and the writer uses the same
function. A type that it does not support is an error, because a key in a form that the writer did
not use would match nothing, and the log record would silently miss its base row.

**A key of several fields** is rebuilt as `field:value,field:value`, as in Java's
`KeyGenerator#constructRecordKey`. Keying on the first field alone would merge records that differ
only in a later field. A null value becomes `__null__` and an empty string `__empty__`, so the two
stay apart. A key whose fields are all null or empty is an error, as in Java, because it would merge
unrelated records. The same holds for a key of one field that is stored as `field:value`. Gotcha: a
null in a bare key of one field is not checked and reads as the empty key, where Java's
`RecordContext#virtualKeyExtractor` throws.

**A virtual key of one field** can also be stored as `field:value`. Java's complex key generators do
that by the rule in `KeyGenUtils#encodeSingleKeyFieldNameForComplexKeyGen`: always from table
version 9 on, and below it unless `hoodie.write.complex.keygen.new.encoding` is true. The reader has
to build the same shape, or a delete keyed `id:42` would not match a base row keyed `42` and the
deleted row would come back. `should_encode_single_complex_key_field` therefore applies the writer's
own rule (`encodes_single_key_field_name`, `keygen/mod.rs`), which takes the generator from the
class, then from the type, then from the field lists. With meta fields the rule does not apply,
since `_hoodie_record_key` already holds the encoded key.

This is the writer's rule of Hudi 1.2, and Java's own reader does not use it.
`RecordContext#virtualKeyExtractor` takes the bare value of a single key field, and on Java's master
it takes `field:value` when the table has more than one partition field. Java's master also lets the
table property `hoodie.table.complex.keygenerator.encoding` override the writer's rule, and that
property is not read here.

### 9.13 Record payloads

The merge map holds a log row as a `RecordPayload::BatchRef`
(`file_group/reader_v2/buffered_record.rs`): a shared pointer to the decoded batch and a row index.
Nothing is copied or serialized per row while the logs are scanned. Arrow IPC is used only for a
spill, for many rows at a time. That is why `RecordPayload` has no binary variant, and why Java's
`RecordContext#toBinaryRow` and `RecordContext#seal` have their counterparts in
`file_group/reader_v2/row_serde.rs` and not on `RecordContext`.

Gotcha: every decoded batch must be wrapped in exactly one `Arc` before `batch_to_buffered_records`
turns it into records (section 12.1).

`RecordPayload::Owned` holds a one-row batch, for a row without a shared source batch: a blended
partial update, a folded metadata record or a row read back from disk.

A delete normally carries no row. `DeleteWithImage` keeps the original row for changelog reads, but
`get_record` and `schema` still return `None` for it, so the merge treats it like any other delete.

### 9.14 Turning records back into a batch

`records_to_batch` (`file_group/reader_v2/buffer/row_extraction.rs`) gathers the surviving records
with one Arrow `interleave` call. `interleave` needs all its inputs to have one schema, so every
source batch is reconciled to the target schema first. Records that share a source batch are grouped
by `Arc::as_ptr`, so that happens once per distinct batch, where slicing and concatenating rows
would repeat it for each record.

On the row-at-a-time path, `merge_and_collect_with_stats` has to find the output schema itself. It
takes the reader schema when there is one, because base and log batches are both reconciled to it,
then the schema of the base source, which is known without decoding a batch, then that of any
buffered data record. Gotcha: this last step has to search the in-memory records until it finds one
with a schema, because map order is arbitrary and the first one can be a delete, which has none.

## 10. Which record wins

Two records with the same key meet twice: log against log during the scan, and base against log at
the merge. The merge mode decides how the winner is picked. A `CUSTOM` merge is decided by its
merger (section 6). This section gives the rules of the two ordering modes, the values they compare,
and what counts as a delete.

### 10.1 The rules

**`COMMIT_TIME_ORDERING`** never compares ordering values. In `CommitTimeRecordMerger`
(`file_group/reader_v2/record_merger.rs`) the newer log record or delete always wins, and a log
record always wins over the base row.

**`EVENT_TIME_ORDERING`** keeps the record with the higher ordering value, and a tie goes to the
newer record. `should_keep_newer_ordering` holds the rule, and the first line that applies decides:

| Case | Winner |
| --- | --- |
| either side is a delete with the default or no ordering value | the newer record |
| either side has no ordering value (`None`) | the newer record |
| the two values are of different comparison classes (10.3) | the newer record |
| the newer value is equal or higher | the newer record |
| the newer value is lower | the older record |

`EventTimeRecordMerger::delta_merge` and `final_merge` both use it, as Java uses
`BufferedRecordMergerFactory#shouldKeepNewerRecord` for both. For `final_merge` the base row is the
older record. Its ordering value has to be read as well, with the same type rules as for log records
(`OrderingAccessor::from_column`, 10.8), or the comparison would always fall to the log.

**The record of a delete block** follows its own rule when it meets a buffered record,
`delta_merge_delete`, which mirrors `BufferedRecordMergerFactory#deltaMergeDeleteRecord` of Hudi
1.2. Under event-time ordering the first line that applies decides:

| Case | Result |
| --- | --- |
| nothing is buffered for the key | the delete is buffered |
| the buffered record is a delete with the default or no ordering value | the buffered delete stays |
| the new delete has the default or no ordering value | the new delete applies |
| the values share a class and the buffered one is strictly higher | the buffered record survives |
| anything else: a tie, a lower or missing buffered value, different classes | the new delete applies |

A row that a data block marks as deleted goes through `delta_merge` instead. The two rules differ
after an earlier delete with the default ordering value: a later deleted row replaces that delete,
and a later delete block's record does not. Java's master sends the records of delete blocks through
`shouldKeepNewerRecord` like any other record, so there a later delete block's record replaces it
too.

### 10.2 Null, zero and absent ordering values

`OrderingValue::Default` (`file_group/reader_v2/buffered_record.rs`) stands for Java's default
ordering value, `Integer(0)`. `None` means that there is no value at all.
`OrderingAccessor::value_at` and `scalar_ordering_value` (`file_group/reader_v2/record_context.rs`)
decide what each input becomes:

| Input | Data row | Delete block record |
| --- | --- | --- |
| null | `Default` | `Default` in a plain column, `None` in a wrapper union |
| zero, `Int32` column or `IntWrapper` | `Default` | `Default` |
| zero, `Int64` column or `LongWrapper` | `Long(0)`, a real zero | `Long(0)`, a real zero |
| zero of any other type | a real zero | a real zero |
| no ordering column in the batch | `None` | `None` |
| unsupported type (10.4) | `None` | an error |

- A null becomes `Default` because Java's `RecordContext#getOrderingValue` replaces it with
  `OrderingValues#getDefault`.
- An `Int32` zero is `Default` because Java boxes it as `Integer(0)`, and `OrderingValues#isDefault`
  tests for equality with that object. Zeros of `bigint`, floating point, decimal and string columns
  box to other classes, so Java compares them as real values. Spark also holds a date as an
  `Integer`, so there a deleted row with the epoch date counts as a default delete, while the date
  is a real zero here.
- Java gives a field that is absent from the record the default value, as it does for a null, so an
  older record with a positive `int` value wins there. Here such a row has no value, and the newer
  record wins.
- The `Default` variant is needed because integers, dates, timestamps and booleans all become `Long`
  here. Without it a null and a `bigint` zero could not be told apart. Gotcha: `Default` and
  `Long(0)` are equal under `==` and `cmp`. Only `OrderingValue::is_default` separates them.

**On a delete, `Default` and `None` mean the same:** the delete counts by its place in the commit
order and not by a value, as in Java's `BufferedRecord#isCommitTimeOrderingDelete`. It removes any
older record, whatever that record's ordering value is, and a newer data row replaces it. A delete
statement carries a constant zero that says nothing about the table's ordering field and may not
match its type. A delete whose `bigint` value is 0 is not such a delete. It is compared like any
other value and loses to a higher one.

**On a data row they differ.** `Default` compares as zero, so a data row with a null ordering field
does not win just because it is newer. Gotcha: that holds only for integer-backed ordering fields.
Against a `Double`, `Decimal` or `String` value the classes differ, and the newer record wins.

A delete's ordering value must never be left out. `delete_batch_to_keys_with_ordering` reads it
along with the key, because a delete without a value always wins, and a late delete would then
remove a row with a higher ordering value.

### 10.3 Comparison classes

Values are compared only when `OrderingValue::is_same_class` holds. `Ord` across classes only ranks
the classes, so letting it decide would pick a winner by type. Such a pair arises when the type of
the ordering field changes between commits, and when one of the two values in a floating point,
decimal or string column is null (10.2).

| Class | Variants | Comparison |
| --- | --- | --- |
| integer-backed | `Long`, `FractionalTimestamp`, `Default` | ticks, then remainder; `Default` is zero |
| floating point | `Double` | `f64::total_cmp`, because `f64` has no total order of its own |
| decimal | `Decimal` | by value, whatever the scales |
| string | `String` | string order |
| composite | `Composite` | field by field, the first difference decides |

When the classes differ the newer record wins, and for `delta_merge_delete` that is the delete.
Java's `shouldKeepNewerRecord` has no such guard: it relies on `compareTo`, which throws for values
of different types.

The classes are wider than Java's. `OrderingValues#isSameClass` compares the Java classes, so an
`Integer` and a `Long` differ there and share a class here. For a composite Java also compares the
class of each element, and here it is enough that both are composite. Gotcha: two elements of
different classes inside a composite are therefore ordered by the rank of their classes.

`PartialEq` for `OrderingValue` is written by hand so that `==` agrees with `cmp`. A derived one
would tell apart two decimals of equal value at different scales, and would not agree with
`total_cmp` for doubles.

### 10.4 Types that can order records

`OrderingAccessor::from_column` (`file_group/reader_v2/record_context.rs`) is the one list of column
types with an ordering value, for base rows, log rows and the plain ordering column of a delete
block.

| Arrow type | `OrderingValue` |
| --- | --- |
| `Int8` to `Int64`, `Boolean`, `Date32`, `Date64`, `Timestamp` of any unit | `Long`, in the column's own unit |
| `Float32`, `Float64` | `Double` |
| `Decimal128` with a scale from 0 to 38 | `Decimal` |
| `Utf8`, `LargeUtf8` | `String` |
| any other type | none |

Gotcha: `scalar_ordering_value` repeats the list for the wrapper union of a delete block, because an
unsupported type is an error there and a null is `None`. A type added to one has to be added to the
other.

**A data row with an unsupported type gets no value, and the read does not fail.**
`batch_to_buffered_records` extracts the values without looking at the merge mode, so an error would
fail a commit-time table that never uses them.

**A delete with an unsupported type is an error** (`CoreError::Unsupported`). Without its value it
would count as a default delete and win over a row with a higher ordering value.

### 10.5 Timestamps

A data row is ordered by its timestamp in the ticks of its column. Java writes a delete's timestamp
as a `LongWrapper` by default. It writes a `TimestampMicrosWrapper`, always in microseconds, for
Avro records when `hoodie.datasource.write.keygenerator.consistent.logical.timestamp.enabled` is
true. `delete_timestamp_ordering` (`file_group/reader_v2/record_context.rs`) converts the second
form to the unit of the table column. `bind_ordering_units` takes the units from the table schema
and keeps them by position in the ordering field list, because a composite value can hold a
timestamp in any position.

A delete that falls between two ticks of a second or millisecond column becomes an
`OrderingValue::FractionalTimestamp`, and one on a whole tick stays a `Long`. The remainder is
compared before the next field of a composite value, so a delete that is later than the row within
the same tick is not taken for a tie. The remainder is never negative, also before the epoch
(`delete_timestamp_parts`, `schema/delete.rs`), so comparing ticks and then remainder gives time
order. A delete timestamp that overflows nanoseconds is an error.

Gotcha: a `LongWrapper` is an Avro long as well, but carries no unit. Only the union branch, or the
timestamp type of the plain column, says that a value is in microseconds. A `LongWrapper` is
therefore compared as ticks of the column, which is what Java's Avro records write. Java's
`HoodieSparkRecord` writes microseconds whatever the unit of the column is, and for a millisecond
column that value is not converted here. For a millisecond column, Java's Spark reader brings both
kinds of `LongWrapper` value to microseconds, and tells them apart by their size
(`OrderingValueEngineTypeConverter#formatAsMicros`).

### 10.6 Decimals

Decimals compare by value and not by scale, as Java's `BigDecimal#compareTo` does, so `1.0` equals
`1.00`. The two sides of a merge often differ in scale: the column has the scale of the table, while
a delete carries a `DecimalWrapper`, whose scale is fixed at 15.

`cmp_decimal` (`file_group/reader_v2/buffered_record.rs`) scales the value with the smaller scale up
and compares in `i256`. A 38-digit value times a power of ten overflows `i128`, but for scales from
0 to 38 the product always fits in `i256`. A column with a scale outside that range counts as an
unsupported type, because the result could be inexact and pick the wrong winner. `cmp_decimal`
itself does not panic for any scale: the difference of the scales is computed in `i32`, and the
multiplication wraps.

### 10.7 Several ordering fields

Several ordering fields give one `OrderingValue::Composite` per row, compared field by field, as
Java's `ArrayComparable` is.

- **A null field** becomes `Default` inside the composite of a data row, as in Java's
  `OrderingValues#create`, so the row keeps an ordering value. The composite itself is never the
  default, even when every field is.
- **A field that is absent from the batch or has an unsupported type** leaves every row of the batch
  without an ordering value. A shorter composite would be compared with full ones and pick the wrong
  winner. Java puts the default value in the place of an absent field instead (10.2).
- **In a delete block** the value is an `ArrayWrapper`, whose `wrappedValues` list holds one wrapper
  per field. `decode_composite_wrapper_ordering` (`file_group/reader_v2/record_context.rs`) decodes
  each with the same function as a single value. A null component gives `None` for the whole value,
  and the delete then counts as a default delete.

The ordering column of a delete batch therefore has one of two shapes. Normally the block decoder
(`unwrap_ordering_values`, `file_group/log_file/content.rs`) has unwrapped it into a plain column.
If any row of the block has a composite value, the wrapper union arrives as it is and is decoded row
by row.

### 10.8 Lazy extraction for base rows

Only a base row that meets a log record needs its ordering value. `ordering_accessor`
(`file_group/reader_v2/record_context.rs`) resolves and downcasts the column once per batch and
builds a value only for the row it is asked for, so a batch without conflicts allocates none, not
even a string per row. Log rows use `get_ordering_values`, which builds them all, since every log
record carries its value into the merge map.

Both go through `OrderingAccessor::from_column`, so the two sides cannot disagree on a type. A type
that had a value on the log side and none on the base side would turn an event-time merge into one
where the log always wins.

Two cases are built for the whole batch even on the base side. A composite value has no single
column to borrow from. A nested field such as `meta.ts` needs the nulls of its struct applied to a
copy of the child column when the struct has null rows. Without null rows it is borrowed like a
top-level column.

### 10.9 Where the rule is repeated

The event-time rule lives in `file_group/reader_v2/record_merger.rs` and is repeated where building
a record per row would cost too much. Gotcha: a change to the rule has to be made in all of these.

| Function | File | Decides |
| --- | --- | --- |
| `pick_winner` | `file_group/reader_v2/buffer/key_based.rs` | base against log in the batch kernel |
| `newer_log_wins` | `file_group/reader_v2/buffer/position_based.rs` | log against log in the vectorized position merge |
| `log_beats_base` | `file_group/reader_v2/buffer/position_based.rs` | base against log in the vectorized position merge |

`newer_log_wins` needs to know which kind of block a record came from (`LogSource`), because a data
block's record follows `should_keep_newer_record` and a delete block's record follows
`delta_merge_delete`, as in Hudi 1.2 and not as in Java's master (10.1). The tests in the `wide`
module and `vectorized_merge_event_time_matches_position_and_key_merges` hold the vectorized merge
to the answers of the other two merges.

`pick_winner` has to agree with `final_merge` and uses the same class guard. It treats a log delete
apart: under event-time ordering the delete is obsolete only when it has a non-default ordering
value and the base value is of the same class and strictly higher. The plain test, log value at
least the base value, would be wrong here. A delete that carries the default value would lose to
every positive base value and leave a deleted row in the result.

`pick_winner_decides` limits `pick_winner` to the two ordering modes. A `CUSTOM` merge goes through
`BufferedRecordMerger::final_merge`, because its result depends on what the records contain and can
be a fold of the two. Taking the log record whole would lose what the base row held. For a record of
the metadata table's files partition that would be every file the base record lists. The two
functions sit next to each other so that a mode added to one is seen to be missing from the other.

The writers do not repeat the rule. They call `should_keep_newer_ordering` to pick the winner among
incoming rows with one key (`winning_rows`, `write/rewrite/rows.rs`) and to decide whether an update
may move a record to another partition (`moved_keys_rejected_by_event_time`,
`write/rewrite/mor.rs`).

### 10.10 What counts as a delete

Every record of a delete block is a delete. A row of a data block is a delete when any of these
holds, as in Java's `RecordContext#isDeleteRecord`:

- `_hoodie_is_deleted` is true;
- `_hoodie_operation` holds a delete operation;
- the field of the custom delete marker holds the marker's value.

**Where the columns are found.** `DeleteContext` (`file_group/reader_v2/delete_context.rs`) says
which markers apply, and is built in two phases, as in Java. The schema handler calls
`DeleteContext::new` with the table config and the table schema, because the required schema has to
include the columns that mark deletes. The record buffer then calls `with_reader_schema`, because
the position of `_hoodie_operation` is known only in the reader schema. `DeleteMarkers`
(`file_group/reader_v2/record_context.rs`) looks the columns up in each decoded batch. Gotcha: a log
block can be decoded with the field order of its writer, so the reader schema's position of
`_hoodie_operation` is used only when the batch has that field there, and otherwise the field is
found by name.

**`_hoodie_is_deleted`** applies only when the reader schema has the field. `built_in_delete_column`
is the one place that decides this, and the record map and the vectorized position merge both call
it, so they cannot disagree. A log block can carry the column when the reader schema does not, and
both merges then treat the row as an update. `with_reader_schema` recomputes
`has_built_in_delete_field`, which Java's `DeleteContext#withReaderSchema` does not. It replaces the
guess that `from_props` makes when the read has no table schema. That guess is that the column
exists, because detection copes with its absence, while the opposite guess would skip the check and
miss deletes.

**`_hoodie_operation`** stores the short names of Java's `HoodieOperation`: `I`, `-U`, `U` and `D`.
`D` and `-U` (update before) are deletes. Gotcha: comparing with the names of the enum constants
would match nothing, and the deleted rows would come back.

**The custom delete marker** matches when the column's value, written as a string, equals the
marker. `CustomDeleteMarker` parses the marker once, so that integer and boolean columns are
compared without building strings. A marker such as `03` or `+3` matches no integer, because no
integer is written that way. Only top-level `Utf8`, `Boolean`, `Int32` and `Int64` columns are
supported. Gotcha: with a column of another type, or with a nested field, no row matches and nothing
reports it, while Java compares the value of any column and resolves a nested field.

The marker comes from the properties `hoodie.payload.delete.field` and
`hoodie.payload.delete.marker`, which the table config stores under the prefix
`hoodie.record.merge.property.`. The form without the prefix is accepted for a caller that has
already removed it. `DeleteContext::get_custom_delete_marker` reads the raw table config, so it also
has to do what Java's `HoodieTableConfig#getTableMergeProperties` does before Java's `DeleteContext`
sees the properties:

- Below table version 9 the marker of a legacy payload class is not stored, so
  `synthesize_legacy_delete_marker` derives it from the class. `AWSDmsAvroPayload` gives `Op` and
  `D`. `MySqlDebeziumAvroPayload` and `PostgresDebeziumAvroPayload` give `_change_operation_type`
  and `d`.
- From version 9 on the marker is stored as a merge property and nothing is derived. Nothing is
  derived either when the table version is missing or cannot be parsed.
- The class is matched by the end of its name, so a relocated (shaded) package still matches, while
  Java compares the full name.
- A complete pair in the config wins over the derived one, while Java overwrites the configured pair
  below version 9.
- Half a pair is an error, as in Java, because ignoring it would leave the rows that were meant as
  deletes visible. It is accepted when a legacy payload class supplies the whole pair.

### 10.11 Variant columns that a merge rule reads

`ReaderContext::can_project_variant` (`file_group/reader_v2/reader_context.rs`) allows a scalar to
be extracted from a Variant column before the merge only when no merge rule reads that column. A
rule that depends on a value has to see the original Variant, including whether it is null.

## 11. Partial updates

A partial update takes some columns of the winner from the record it was merged with. The rules are
in `file_group/reader_v2/buffer/key_based.rs`.

### 11.1 Three ways to say that a column was not updated

| Kind | What a column that was not updated looks like | Where it is set |
| --- | --- | --- |
| `KEEP_VALUES` | the record does not have it | per log block, by the `IS_PARTIAL` header |
| `IGNORE_DEFAULTS` | it holds its default value | `hoodie.table.partial.update.mode` |
| `FILL_UNAVAILABLE` | it holds a marker value | the marker property below |

A `KEEP_VALUES` record lacks columns and is folded or overlaid (11.5, 11.6). The other two are the
partial update modes of a table: the record has every column, and single values are replaced.
From table version 9 on, `PartialUpdateAvroPayload` tables use `IGNORE_DEFAULTS`. `FILL_UNAVAILABLE`
is for a value that the source could not capture, and from the same version on
`PostgresDebeziumAvroPayload` tables use it for large (TOAST) columns.

`ReaderContext::partial_update_rules` reads both modes from the reader config first and then from
the table config. The marker is the property
`hoodie.record.merge.property.hoodie.write.partial.update.unavailable.value`, which is Java's
`HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX` followed by `PARTIAL_UPDATE_UNAVAILABLE_VALUE`. An
empty marker turns `FILL_UNAVAILABLE` off. A table with neither setting skips both rules and pays
nothing for them.

Java selects both modes by `hoodie.table.partial.update.mode`, and only from table version 9 on
(`HoodieTableConfig#getPartialUpdateMode`). Here a marker that is not empty turns `FILL_UNAVAILABLE`
on by itself, the mode value `FILL_UNAVAILABLE` is not read, and the table version is not checked.

### 11.2 The winner is filled from the loser, in both directions

The merge first decides the winner (section 10) and then fills it from the loser, whichever of the
two is newer or comes from the log. Filling only a newer record from an older one is not enough
under event-time ordering. The record with the higher ordering value can arrive first and hold a
default or the marker, and a later record with a lower value can hold the real value. That later
record loses, and its value has to reach the winner before it is discarded. The same holds for a
base row that beats the log record.

The rule applies in four places: log against log and base against log, each with the newer or the
older record as the winner. `reconcile_defaults_from_prior` and `fill_unavailable_from_base` serve
all of them. Gotcha: despite their names, their first argument is always the winner and the row to
fill from is always the loser. Java does the same: `PartialUpdateHandler#partialMerge` gets the
higher and the lower record, and `EventTimePartialRecordMerger` (in `BufferedRecordMergerFactory`)
calls it from both branches of `deltaMerge` and `finalMerge`.

A delete on either side stops the fill, because a tombstone has no columns. The fill leaves
`ordering_value` as it is, so it cannot change which record wins, neither here nor in a later merge.
Both functions report whether any column changed, so that a winning base row that did not change
stays in its batch and is not rebuilt.

### 11.3 Which columns a fill replaces

- **Exempt:** the record key columns and the `_hoodie_` meta columns (`is_key_or_meta_column`). The
  two rows were matched by key, so filling a key column could not change it in any case.
- **Only a matching column fills.** The loser must have a column of the same name and the same type.
  Otherwise the winner keeps its default or marker, because a column of another type would not fit
  the schema of the batch.
- **`FILL_UNAVAILABLE` covers string and binary columns only** (`array_value_equals_sentinel`), and
  a binary column is compared with the UTF-8 bytes of the marker. This matches
  `containsStringToastedValues` and `containsBytesToastedValues` in Java's
  `PostgresDebeziumAvroPayload`.

Gotcha: a log record that holds the marker keeps it when no base row and no earlier log record
exists for its key (`drain_log_only_inserts`). There is no value to put in its place, and Java's
`FileGroupRecordBuffer#hasNextLogRecord` returns such a record unchanged as well. An incremental
read whose window holds only the update's commit reaches this case, so it can return the marker as
the column's value.

### 11.4 What counts as a default

`IGNORE_DEFAULTS` copies the result of a reference comparison in Java, not a comparison of values.
`PartialUpdateHandler#reconcileDefaultValues` tests `defaultValue == newValue` on two objects, where
the default comes from `HoodieSchemaUtils#toJavaDefaultValue`. A column is therefore filled only
when both sides are the same object, and `DefaultRetain` writes down when that is the case:

| Declared default | The column is filled when |
| --- | --- |
| none, or null | the value is null |
| `int` or `long` from -128 to 127 | the value equals it: the JVM caches the boxed objects of that range |
| boolean | the value equals it: boxed booleans are always cached |
| date, time or timestamp | never. Java's Spark reader fills it when the value equals a default from -128 to 127, as for `int` and `long` |
| string, bytes, float, double, enum, record, array, map, other integers | never: the two sides are different objects |

`parse_default_retains` reads the defaults from the Avro JSON of the data schema, which is where the
table declares them, and from the reader schema JSON when there is no data schema JSON. A field
without a rule is treated as having no default, and so is every field when there is no JSON or it
cannot be parsed.

### 11.5 Telling a partial record from a full one

`schema_is_partial` has two tests, and either one is enough.

1. **The mark** that the decoder puts on every batch of an `IS_PARTIAL` block
   (`PARTIAL_UPDATE_SCHEMA_KEY`, `file_group/log_file/content.rs`). A projected read needs it: a
   record can hold every column the read asks for and still have to take the columns it left out
   from the record it merges with.
2. **A field of the target schema that the record lacks.** This catches the result of an earlier
   fold that is still missing a column, and a full block written before a column was added and
   decoded at its writer schema.

Gotcha: the second test compares field names and not the number of fields. An `IS_PARTIAL` block
also carries meta columns that a projection usually leaves out, so a partial record can have as many
fields as the target, or more, and still lack a data column. A comparison of counts would take it
for a full record, skip the overlay, and fail later in `reconcile_batch_to_schema` on the missing
column.

The rule is narrower than Java's `SparkRecordMergingUtils#isPartial`, which calls a record partial
when its schema differs from the merged schema of both records. Here extra meta columns do not make
a record partial. A delete is never partial, whatever the schema of its block.

**The target schema** for log against log (`log_partial_target`) depends on how the blocks were
decoded:

- With an Avro reader schema, it is the required schema. A full Avro or HFile block is resolved to
  that schema, so a full record has all of its fields. Judged against the data schema, a full record
  under a projection would look partial, take the fold and miss the `IGNORE_DEFAULTS` fill. A
  Parquet block is still decoded at its writer schema, so one written before a column was added is
  judged against the projection.
- Without one, it is the data schema. A block written before a column was added is then judged the
  same under a projection as in a full read.

Base against log uses the target schema of the merge, because the result has to fill exactly that
schema.

Partiality belongs to the source batch, so it is worked out once per batch or schema and not per
record. The batch kernel remembers the answer by the address of the schema. Gotcha: it also holds
the schema's `Arc`, because a record read back from the spill can have a schema of its own, and a
freed address could be reused by the next one.

### 11.6 Folding and overlaying a partial record

**Log against log.** When an incoming partial log record meets a buffered data record,
`process_data_record` folds the two into one record with the columns of both. The winner supplies
every column it carries, and the loser only those the winner lacks. This mirrors Java's
`DefaultSparkRecordMerger#partialMerge`, which also folds when the newer record loses. The result
takes the winner's ordering value. With the loser's value, a later update between the two would beat
a record that it should lose to. The result can still be narrower than the reader schema: the
missing columns come from a later partial log record or from the base row, and only then from null.
Without a buffered record, or when either side is a delete, there is nothing to fold and the merger
alone decides.

Gotcha: the fold happens only when the incoming record is partial. A full record that loses to a
buffered partial one is not folded into it, and the columns that the winner lacks come from the
sources above. In Java, every data record after the first partial block goes through `partialMerge`,
so there the winner takes those columns from the full record.

**Base against log.** `overlay_partial_over_prior` builds a full row: the partial record's column
when it has one, else the prior row's column, else null. It corresponds to Java's
`SparkRecordMergingUtils#mergePartialRecords`. A field is missing from both when the prior row was
itself written with an older schema.

**No prior row.** `pad_partial_to_target` widens a partial record that is a log-only insert. The
columns it lacks have no earlier value, so null is correct.

A column that the partial record carries is never lost to a type mismatch. The mismatch is an error,
because a null in its place would drop a value that was written. A prior column with a different
type becomes null.

In the overlay, a nested column may differ in the names of its child fields, since Avro and Parquet
name list elements and map entries differently. `is_name_reconcilable` accepts exactly that
difference: the names of struct fields are user data and have to match, a map's sorted flag has to
match, and any type it does not know counts as different. Gotcha: the check has to come before
`reconcile_batch_to_schema`, which accepts more than new names and also casts the promotions that
Hudi allows.

### 11.7 When rules combine

A partial record can hold the `FILL_UNAVAILABLE` marker in a column that it carries, so the order of
the two steps matters.

- Base against log: a winning log record is filled from the base row before the overlay, because the
  overlay would copy the marker into the result.
- Log against log: the fill runs after the fold. A marker in the result came from the winner, or the
  loser holds it too, so filling from the loser is right in both cases.

`IGNORE_DEFAULTS` is not applied in a fold or an overlay, because a partial record already says
which columns it updated.

## 12. Memory: the spill map and admission

Two mechanisms bound the memory of a read. Each merge has a budget for its merge map, and a scan
limits how many merges are open at once. No setting expresses the product of the two directly.

| Config key | Default | What it does |
|---|---|---|
| `hoodie.memory.merge.max.size` | 1 GiB | Budget of one merge map. The map evicts at 0.8 of it. |
| `hoodie.memory.merge.max.peak.size` | unset | Hard cap on the tracked footprint of one merge map. The read fails when eviction cannot bring the map below it. |
| `hoodie.memory.spillable.map.path` | `/tmp` | Parent directory of the spill files. |
| `hoodie.common.spillable.diskmap.type` | RocksDB | Spill backend. `ROCKS_DB` and `BITCASK` both select RocksDB. |
| `hoodie.read.file.slice.read.concurrency` | differs by read (12.13) | Most file slices read at once. |
| `hoodie.read.scan.max.memory.size` | unset | Memory for a whole scan. It can only lower the number of slices read at once. |

### 12.1 A buffered record is a reference into its source batch

The merge map holds a log row as `RecordPayload::BatchRef`: a shared pointer to the decoded batch
and a row index (`file_group/reader_v2/buffered_record.rs`). Buffering a log row therefore copies
nothing, and a record is serialized only when it is spilled. A row that the merge builds, such as a
partial update, is a one-row batch of its own (`RecordPayload::Owned`).

The cost is that one surviving record keeps its whole source batch in memory, however few of its
rows are still live. A slice of one row would do the same, because it shares its parent's buffers.
When the survivors are spread thinly over many batches, the map holds far more memory than its rows
need.

Invariant: each decoded batch is wrapped in exactly one `Arc`, because the address of the `Arc`
identifies the source batch. `process_data_block` (`file_group/reader_v2/buffer/key_based.rs`) and
`ingest_data_records` (`file_group/reader_v2/buffer/position_based.rs`) do this for a log batch, and
`next_base_row` (`file_group/reader_v2/buffer/record_buffer.rs`) for a base batch in the
row-at-a-time merge. A second `Arc` around the same rows would count the batch twice and split its
group at eviction. A batch from which no record survives is freed when its block has been processed.

### 12.2 Two tiers

`SpillableRecordMap` (`file_group/reader_v2/buffer/spillable_map.rs`) is modelled on Java's
`ExternalSpillableMap`. It has a hash map in memory and a disk tier in RocksDB, which is created on
the first spill. A key lives in one tier at a time. `drain_iter` returns the in-memory entries and
then the disk entries, as Java's `ExternalSpillableMap#iterator` does.

The map differs from Java's in what can leave memory. In Java an entry that is in memory stays
there, and only new entries go to disk. Here eviction also moves entries that are already in memory,
because a reference into a batch holds far more memory than its own row.

### 12.3 What counts against the budget

The budget is compared with the bytes that the in-memory tier really retains (`true_retained_bytes`,
`file_group/reader_v2/buffer/spillable_map.rs`), and not with an estimate per row as in Java. It is
the sum of:

- Pinned source batches. `PinnedBatches` counts each distinct batch once, at its full
  `get_array_memory_size`, for as long as one in-memory entry refers to it.
- Owned bytes and overhead. Every entry adds its key length and `ENTRY_OVERHEAD_BYTES`. An `Owned`
  payload or the retained row of a delete adds its array bytes.

Charging each entry `batch bytes / rows` would undercount a map whose survivors are spread over many
batches by a large factor, and the budget would not trigger.

Gotcha: the overhead constant is a rough allowance and is below the real size of an entry. A map of
many small entries, for example deletes, holds more memory than is counted.

`PinnedBatches` stores the address of the `Arc` as a `usize`, because holding a second `Arc` for the
accounting would itself keep the batch alive.

These are not counted, so neither the budget nor the hard cap bounds them:

- the record key that each entry holds beside its map key (`BufferedRecord::record_key`), and the
  heap bytes of string and composite ordering values
- RocksDB's own memory, for which 12.4 sets a reserve aside
- the disk tier's index from key to ordering value and location, which stays in memory
- records staged for the next flush of the disk tier, including any source batch that a staged
  `BatchRef` pins
- the decoded batches that the disk tier caches
- the output batch

### 12.4 The soft budget and the RocksDB reserve

The map evicts once its retained bytes reach 0.8 times `hoodie.memory.merge.max.size`
(`SPILL_TRIGGER_FRACTION`, `file_group/reader_v2/buffer/spillable_map.rs`). Both the factor and the
default size are Java's (`ExternalSpillableMap`, `HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE`). The
remaining 20% is headroom for other objects and for errors in the estimate.

RocksDB's memory comes out of the same budget, but only while the disk tier exists.
`in_memory_allowance` then subtracts `ROCKSDB_RESERVED_BYTES`, which is 40 MiB: two memtables of 16
MiB and a block cache of 8 MiB. Subtracting it from the start would charge every read for a tier
that most reads never open. It would also leave no in-memory allowance for a merge size of 50 MiB or
less, so such a read would spill from the first insert. Java reserves nothing for its disk map.

Gotcha: a merge size of 50 MiB or less is accepted with a warning (`SpillConfig::from_parts`). The
read works, but once it spills its in-memory allowance is zero, and RocksDB alone can use as much
memory as the whole spill budget or more.

Gotcha: an engine that computes its own budget can lose it on the way to the reader, and the default
of 1 GiB then applies silently. The constructor of the key-based buffer logs the threshold at debug
level together with `budget_key_present`. A value of false means that the key did not reach the
reader config.

### 12.5 Eviction by whole source batch

`enforce_memory_limits` (`file_group/reader_v2/buffer/spillable_map.rs`) runs after every insert or
merge into the in-memory tier. Over the soft budget, it evicts whole source batches, the largest
first (`evict_source_batches_until`). Spilling single entries would free nothing until the last
entry of a batch had left.

The share of a batch's rows that are still live decides how it is evicted (`COMPACTION_LIVE_RATIO`,
0.5):

| Live rows | Action | Reason |
|---|---|---|
| Below the ratio | Compact: copy the live rows into a new small batch, point the entries at it, release the original | Needs no I/O and frees most of the bytes |
| At or above the ratio | Spill: write the live entries to disk, release the whole batch | Compaction would free little |

A slice of the live rows would not help, because it keeps its parent's buffers alive. The survivors
of one batch share its schema, so the copy needs no reconciliation, and the entries remain
`BatchRef`s, into the compact batch.

Eviction goes down to 80% of the allowance (`EVICTION_LOW_WATER_FRACTION`) and not just below it.
The grouping scan visits the whole in-memory tier, and the margin lets many later inserts fit before
the next scan.

Eviction cannot free `Owned` payloads, deletes or keys, because they have no source batch to
release. A new entry of that kind therefore goes straight to the disk tier while the map is over
budget (`insert`). Entries of that kind that are already in memory stay there, and the soft budget
tolerates what is left above it. A new `BatchRef` is added first and evicted afterwards, and its own
batch may be the one that goes.

`spill_victim_batch` flushes the disk tier before it returns. The disk tier stages records as they
are, and a staged `BatchRef` still pins its source batch. Without the flush, a victim with fewer
than `SPILL_BATCH_ROWS` live rows would keep its batch in memory until some later flush. The cost is
a small batch on disk, which is acceptable on a path that runs only over budget.

The same ratio is applied once more after the log scan and before the base file is merged. The
loader calls `compact_pinned_batches` (`file_group/reader_v2/buffer/loader.rs`), which ends in
`SpillableRecordMap::compact_sparse_batches`. Eviction handles only a map that goes over its budget,
and this pass releases the sparse batches of a map that never did. The map does the work and not the
buffer, because the map keeps the count of pinned bytes.

### 12.6 The hard cap

`hoodie.memory.merge.max.peak.size` is an absolute limit on the tracked footprint, and it is unset
by default. The soft budget only decides when to evict, so a map can stay above it. With a cap set,
`enforce_peak_cap` (`file_group/reader_v2/buffer/spillable_map.rs`) evicts source batches down to
80% of the cap, and the insert fails with `CoreError::MemoryLimitExceeded` if the footprint is still
above the cap.

An error that names the setting is easier to act on than a process that is killed for its memory
use. An engine that relies on this protection has to set the key, because the merge size alone only
makes the map spill.

What the cap does not promise:

- It does not spill every byte that could be spilled, so it can fail while the disk tier has room.
  Eviction does not move `Owned` payloads that are already in memory, and a new one goes to disk
  only over the soft budget. A sparse batch whose live rows alone exceed the cap after compaction
  fails in the same way.
- It is not a limit on the process. The check runs after the entry has been added, and it covers
  only what the map tracks (12.3).

### 12.7 Merging in place, and the hasher

`merge_in_place` (`file_group/reader_v2/buffer/spillable_map.rs`) finds the slot of a key once,
merges, and overwrites the slot. A `get` followed by an `insert` would hash the key several times
and clone the record, on the path that handles most log records in a table with many updates. After
a spill the method falls back to `get` and `insert`, which know about both tiers.
`merge_in_place_owned` takes the key by value, so a new key is stored without a copy.

The map hashes with `foldhash` in its `fast` mode (`MergeHasher`), because a short string key is
hashed for every log record and every base row that is looked up. It is faster than the standard
library's SipHash on such keys, and it does not depend on the CPU's AES instructions for that. It
has no protection against crafted keys, which is accepted because the keys are the table's own data
within one read.

The seed is fixed and not random per map. Records that exist only in the logs are returned in drain
order, so a random seed would return the rows of the in-memory tier in a different order on every
read of the same file slice.

### 12.8 The disk tier

`RocksDbDiskMap` (`file_group/reader_v2/buffer/spillable_map.rs`) packs spilled records into Arrow
batches of up to `SPILL_BATCH_ROWS` (1024) rows, stores each batch under a batch id, and keeps an
index in memory from key to ordering value and row. One RocksDB operation and one encode or decode
is thereby shared by many rows. An overwrite or a removal only changes the index and leaves a dead
row in its batch.

- The write-ahead log is off, because the content can be rebuilt from the log files.
- Compression is off, because the data is short-lived and already compact.
- Index and filter blocks count against the block cache, so that the engine's memory stays bounded.

The tier keeps the last `SPILL_BATCH_CACHE` (8) decoded batches, in the order in which they were
loaded. That is up to 8,192 decoded rows on top of the merge budget, which is bounded but can be
large for a wide schema.

The cost of merging a base batch against a spilled map is set by how many distinct spilled batches
its keys touch, and not by its number of rows. Base keys in the order of the spilled records use up
one spilled batch before the next. Base keys scattered over the key space touch another spilled
batch on almost every row and push each other out of the cache. The scattered order is therefore the
one to judge the length of a poll by. Section 14.3 describes the test that measures it.

`into_drain_iter` returns the rows in the order of their batches and not in key order, so each batch
is read and decoded once. Delete tombstones come last. The merge has already picked one version per
key, so a snapshot read does not depend on the order.

Gotcha: a tombstone stores its own record key in the index (`DiskLoc::Delete`). In a position-based
merge the map key is a position in the base file. A tombstone rebuilt from the map key would miss
its row after the buffer falls back to a merge by record key, and the deleted row would come back.

### 12.9 What is written to disk

A batch is normally written without its schema (`to_binary_row_body`,
`file_group/reader_v2/row_serde.rs`), because the schema framing would be a large part of a small
blob. The disk tier keeps the schemas it has seen in a list, and each blob starts with the index of
its schema. A flush writes one batch per distinct schema, so the narrow records of a partial update
and full records can be spilled together, and each decodes against its own schema. Java does the
same per record, with `BufferedRecord#schemaId` and `RecordContext#encodeSchema`.

A batch with dictionary columns cannot be written that way, since its dictionaries would need
messages of their own. It is written as a self-describing IPC stream (`to_binary_row`), and a tag
byte says which form a blob has.

`to_binary_row` panics on an encoding error. It writes to a `Vec`, which cannot fail, and its input
was decoded by this reader, so a failure would be a bug in the reader and not bad input.

`to_binary_row` and `seal` stand for Java's `RecordContext#toBinaryRow` and `RecordContext#seal`,
and are free functions because they use no reader state. `seal` does nothing, since the encoded
bytes are already an owned copy.

### 12.10 The spill backend and its files

RocksDB is the only backend, and `DiskMapType::parse`
(`file_group/reader_v2/buffer/spillable_map.rs`) accepts `BITCASK` as an alias for it. `BITCASK` is
Java's default for the key, so refusing it would fail reads whose options come from a Java engine.
The backend only stores spilled entries and has no effect on the rows that are returned. The alias
is logged at debug level, because a warning would appear on many reads. Any other value is an error,
as an unknown name is in Java's `DiskMapType#valueOf`.

Without the `spill-rocksdb` feature there is no disk tier, and a merge that has to spill fails with
`CoreError::Unsupported` (`ensure_disk`). Growing past the budget instead would lead to the memory
exhaustion that the map exists to prevent. The stand-in types in `no_disk_tier` are empty enums, so
the compiler guarantees that a disk tier cannot exist in such a build.

Each map creates its own temporary directory on its first spill. The directory is removed when the
map or its drain iterator is dropped, also on a panic that unwinds.

Gotcha: the parent directory defaults to `/tmp`, which is the last fallback of Java's
`FileIOUtils#getDefaultSpillableMapBasePath`. On many systems and in containers `/tmp` is backed by
RAM, so spilling there frees no memory and can exhaust it sooner. The first spill to the bare
default therefore logs a warning, while a configured directory below `/tmp` is taken as a deliberate
choice.

### 12.11 Memory of the vectorized position merge

The log blocks that the vectorized merge by position keeps (section 9) cannot spill. The buffer
counts their bytes and gives them up when they outgrow the budget (`keep_or_ingest`,
`file_group/reader_v2/buffer/position_based.rs`). The budget is the soft budget of the merge map, or
the hard cap when that is lower. Past it the blocks go to the record map, which spills or fails as
in any other merge.

The count is meant to cover everything that this merge holds:

- the bytes of each kept batch
- for each record, its position and twice the size of its entry in the position list
  (`POSITION_MERGE_ENTRY_BYTES`), because the list is largest while it is being built
- under event-time ordering, the ordering values that the list copies out of the batches
  (`owned_ordering_bytes`): the bytes of string values and the elements of composite values
- the columns that are copied when a batch is brought to the merge schema (`reconcile_copy_bytes`),
  for example an `int` column that is read as `long`

The reconciled copies are counted before the position list is built, because a kept batch and its
copy exist side by side. `reconcile_copy_bytes` is an estimate made from the types. A number that is
read as a string is charged an offset and 40 characters, since its text is longer than the number
itself.

The record map does not know about the kept bytes, so the position-based buffer reports the larger
of the two as `merge_map_peak_in_memory_bytes`.

### 12.12 How many slices a scan opens

A scan memory budget (`hoodie.read.scan.max.memory.size`) sets the number of slices in flight, and
not the size of each merge (`slices_in_flight`, `file_group/admission.rs`). Memory is bounded per
merge. The peak of a scan is that bound times the slices open in one engine partition times the
partitions running at once, and no setting states the product. Lowering the budget of each merge
does not lower the peak, because the disk tier that it pushes work into needs memory of its own.

`estimated_slice_bytes` prices a slice by its log bytes and not by its size: a fixed working set
(`STREAMING_WORKING_SET_BYTES`) plus a multiple of the log bytes (`LOG_EXPANSION`). The base file is
streamed, and the merge map is built from log records. The working set is a row group with its
decode buffers and the next row group that the reader prefetches. The coefficients are estimates and
are rounded up. They move with record width, compression and how many log records share a key.
Over-estimating admits fewer slices and costs throughput, while under-estimating breaks the bound.

The rules of `slices_in_flight`:

- It divides one partition's share of the budget by the most expensive slice, since an average would
  let two large slices meet.
- It only lowers the ceiling that the caller gives.
- It returns at least one, because a scan may get slower and may not fail.
- It returns one when the log size of any slice is unknown. For this, `FileSlice::log_size_bytes`
  (`file_group/file_slice.rs`) returns `None` for an unmeasured log file where `total_size_bytes`
  counts zero. Counting zero would admit most freely the slice about which least is known.

### 12.13 One place derives the concurrency

The fan-out over data file slices in an eager `Table` read, and the one over the slices of a
metadata table read, get their width from `bounded_read_concurrency` or
`bounded_read_concurrency_for` (`table/mod.rs`), which share one derivation. The lookup of
`hoodie.read.file.slice.read.concurrency` lives inside it, so that these reads cannot take the
ceiling and miss the budget.

Gotcha: the record index lookup does not go through it. `record_index_lookup_concurrency`
(`index/record.rs`) reads the key itself and ignores the scan memory budget.

The default ceiling differs by caller, and a configured value replaces it in all of them except the
streamed read:

| Read | Default | Reason |
|---|---|---|
| `Table::read` | available cores | It is the whole scan, and nobody divides it further. |
| DataFusion scan | 4 in each partition | The partitions already spread the scan over cores. The budget is shared between them, and the memory pool can lower the number again (section 16). |
| Metadata table read of a few slices | 4 | It is polled on the caller's own task, where a wider fan-out opens more readers and adds no cores. The budget is sized over the slices that the keys route to. |
| Record index lookup | available cores, at most 16 | Each index shard is decoded on its own task. Each also holds its own read window, so the core count alone is no safe bound on a large host. |
| Streamed `Table` read | one slice, whatever is configured | See section 14.6. |

`read_file_slices_bounded` (`table/mod.rs`) spawns each slice of an eager read on its own runtime
task. Decoding is CPU work, and futures polled on one task share one thread, however many are in
flight. The results come back in input order, so the row order does not change with scheduling. One
failing slice aborts the read, because a partly read table is not a useful answer.

## 13. Schema on read

Files and log blocks keep the schema they were written with. The read brings every batch to the
table's schema by column name, with a fixed list of allowed type changes, and refuses what it cannot
convert without loss.

### 13.1 The table's schema decides, not the base file's

A read resolves files against the table's schema and not against the schema of the base file it
opens (`FileGroupReader::resolved_data_schema`, `file_group/reader.rs`). A base file's schema is out
of date as soon as a later writer widens or adds a column. Resolving against it forces the newer
values of the log files into the old shape, and that gives wrong values and not an error.

A reader built from paths alone has no table schema to use. It then reads the footer of the base
file, which costs a request. For a slice without a base file it takes the writer schema of the
newest log data block (`newest_log_block_schema`), which needs only the block headers.

`Table::data_schema_for_read` (`table/mod.rs`) includes the meta fields only when the table
populates them, because naming columns that the files lack fails the evolution step.

`Table::get_read_schema` (`table/mod.rs`) exists because a read that matches no rows returns no
batches, so its caller has no other place to find the columns. The Python conversions to an Arrow
table and to an Arrow stream use it for that. A table with no commit and no create schema has no
columns, so its read schema is empty.

### 13.2 Finding the table's schema

The current schema comes from the latest commit's metadata, or from a base file that the commit
names when the metadata holds none. The create schema in the table config is used when there is no
completed commit (`resolve_data_schema`, `schema/resolver.rs`).

A read as of a past instant takes the schema of the last commit it includes that has one, since a
column added later must not appear in it (`data_schema_at`, `table/mod.rs`). When none of them has
one, the create schema is used, and without that the current schema. The current schema is also used
when the read includes no commit.

`resolve_data_schema_of_commit` finds the schema of one commit. When the commit recorded none, it
opens a data file that the commit wrote, but not the base file that a log write names. That file is
older than the commit and can lack a column the commit added.

### 13.3 The required schema

`generate_required_schema` (`file_group/reader_v2/schema_handler.rs`) starts from the requested
schema and appends the columns that the read itself needs, as Java's
`FileGroupReaderSchemaHandler#generateRequiredSchema` does.

**Difference from Java.** A needed column that the table schema lacks is left out without an error.
Java throws.

A read that does not merge needs only what was requested, except that a read whose instant range
has a start or an exact set of instants also needs `_hoodie_commit_time` to filter the rows of the
base file (section 3.5). A read that merges also needs:

- `_hoodie_commit_time`, if the instant range has a start or an exact set
- every record key field
- the ordering fields, for `EVENT_TIME_ORDERING` only
- `_hoodie_is_deleted` and `_hoodie_operation`, if the table has them
- the field of the custom delete marker, if one is configured
- the columns that the table's custom merger names

The custom merger names its columns itself (`CustomMerger::required_field_names`,
`file_group/reader_v2/metadata_merger.rs`), because a projection must not remove what the merge
reads. Java asks a projection compatible `CUSTOM` merger in the same way
(`HoodieRecordMerger#getMandatoryFieldsForMerging`), but its answer replaces the list above. For a
merger that is not projection compatible, Java reads the whole table schema.

A nested column such as an ordering field `meta.ts` is added as its whole top-level struct, when the
request does not hold that struct.

**Difference from Java.** If the request holds the struct without the nested field, nothing is
added, and the required schema lacks the field. Java adds the nested field to the requested struct.

The handler does not check the requested columns against the table schema, and an unknown column
passes through. Resolving the requested columns is the job of the query planner.

`prepare_required_schema` stores the delete context and the custom merger on the handler together
with the required schema. The record buffer and the log scanner take the delete context from there,
so that they cannot build a different one.

**Avro reader schema.** If the caller gives Avro JSON for the data schema and the requested schema,
`prepare_required_schema` appends the same columns to the requested JSON and stores the result as
`reader_schema_json`, which the log block decoder uses as its Avro reader schema. The Arrow required
schema is then derived from that JSON, so the decoded blocks and the merge work with the same schema
by construction. No production caller supplies the JSON yet, and the path runs only in tests.

Without the JSON, log blocks are decoded at their writer schema. A failure to compute
`reader_schema_json` from JSON that was given is therefore an error and not a fallback: the decoder
could not tell it from a caller without JSON, and would silently decode the blocks at another
schema.

### 13.4 Projecting the output

The merge works on the required schema, which holds more columns than the caller asked for.
`ProjectionConverter` (`file_group/reader_v2/output_converter.rs`) projects each merged chunk to the
requested schema, by name and in the requested order. The counterparts in Java are
`FileGroupReaderSchemaHandler#getOutputConverter` and `RecordContext#projectRecord`.

The projection also narrows and reorders the fields of a struct, at any depth of structs inside
structs. A consumer that asked for a pruned struct checks the type of the column against the schema
it declared, and rejects a struct with more fields. A struct inside a list or a map is not narrowed,
and a requested type that differs there is an error. A column that holds a Variant goes through
`evolve_array` (`schema/batch_evolution.rs`) instead.

`narrow_array_to_field` refuses any other difference in type itself, because the error of
`RecordBatch` would not name the column.

Gotcha: a projection to no columns must keep the row count. An engine that asks only for partition
columns, which it fills in itself, requests an empty schema and still needs the number of rows.
Arrow refuses a batch without columns unless the row count is given, so `apply` sets it.

### 13.5 Matching and converting columns

`project_batch_to_schema` (`schema/batch_evolution.rs`) matches top-level columns by name, first
exactly and then ignoring ASCII case. An ambiguous match is an error. The children of a struct are
matched by exact name only. A missing nullable column is filled with nulls, and a missing
non-nullable one is an error.

`evolve_array` converts values the way Java Hudi's record rewrite does, because a base file and a
log block of one table must give the same value for the same record:

- A float becomes a double through its decimal string, as `HoodieAvroUtils` does with
  `Double.valueOf(oldValue + "")`. So 0.1 becomes 0.1 and not 0.10000000149011612, which a direct
  widening of the 32-bit value gives.
- A float or double becomes a string in the format of Java's `toString` (`java_float_repr`,
  `java_double_repr`), with scientific notation outside the range from 1e-3 to 1e7.
- A shredded Variant is reassembled before anything else, because projecting its struct by field
  name would drop `typed_value` and the values in it.
- Structs, lists and maps are converted recursively. A list that should become a map, or any other
  change of container, is an error, because `arrow_cast` would accept some of them and skip the
  rules above.
- Timestamps follow 13.8. Everything else goes through `arrow_cast`.

`is_promotion` is an allowlist of the type changes that a log row or a Parquet log block may go
through on its way to the table's type. The conversion itself would accept more: a safe cast to a
narrower type turns a value that does not fit into a null, which is silent loss. A narrowing pair
can only mean that the target schema is out of date, so the callers that check the list refuse it.
Allowed are:

- the forward steps of int, long, float and double
- integers, floats and doubles to string
- string and bytes, in both directions
- a larger decimal precision at the same scale

`promotion_only` applies the list to every leaf of a nested type.

### 13.6 Eager and streaming reads return the same schema

A streamed read of a base file reconciles each batch to the table's types (`stream_target_schema`
and `read_base_file_stream`, `file_group/reader.rs`). Otherwise it would return the file's types
where the eager read returns the table's. A consumer that declared the table's schema before the
read, as a DataFusion scan does, would get batches that do not match it.

The projection is chosen inside the open, so one footer serves both the schema and the read. A
column the file lacks cannot be selected, so it is left out of the projection and filled with nulls
afterwards. Reconciliation comes first, then the commit time mask, then the filters, then the
caller's projection, so that masks compare the table's types.

`stream_target_schema` gives `None` when the reader was given no table schema, or when the file
already matches. The batches then pass through unchanged. What counts as a match:

- Nullability counts, because the table schema declares the meta fields non-nullable while files
  store them as nullable.
- Without a projection, the order and the set of columns count too.
- Metadata does not count, because files routinely carry writer metadata that the table schema
  lacks. The exception is the Variant extension type of a field.

The filter columns are checked against the first batch, so a misspelled filter column is an error
and not a filter that does nothing. A Variant column that is read only for one scalar path keeps its
physical layout until the scalar is taken out, since reconstructing the whole value first would
waste the shredded columns. `read_projection` leaves a partition column that is filtered on out of
the file read only when the table drops partition columns from its files.

### 13.7 Reconciling a batch to the merge schema

`reconcile_batch_to_schema` (`file_group/reader_v2/buffer/row_extraction.rs`) brings a source batch
to the merge schema. It is not where schema evolution is meant to happen. Base batches, and the
promoted columns of a Parquet log block, are evolved before they reach the merge. What is left is
mainly the names of nested fields, and the promotions in an Avro log block that was decoded at its
writer schema (13.3). The Avro decoder names a list's child `item` and a map's entries `entries`,
while Parquet uses `element` and `key_value`. The Avro decoder also adds `avro.name` and
`avro.namespace` metadata to nested fields. These differences are part of the Arrow `DataType` but
not of the buffers, so the column is rebuilt under the target type without copying values.

The first rule that fits a column applies:

1. A column of the target type is used as it is.
2. A Variant column goes to `evolve_array`, because a Parquet log block can arrive in its physical
   schema, and the logical value has to be rebuilt before any field is renamed.
3. A promotion on the `is_promotion` list also goes to `evolve_array`, because a block written
   before the column was promoted holds values that need a real conversion.
4. Everything else goes to `rebuild_array_data_to_type`, which renames nested fields and applies the
   timestamp repair of 13.8.

A missing column or any other type difference is an error. It means that an earlier step failed to
evolve the batch.

Gotcha: rule 3 looks at the type of the whole column. A promotion inside a struct, list or map is
therefore refused in an Avro log block that was decoded at its writer schema, although a base file
and a Parquet log block with the same change are read. A field added to a struct is refused in both
kinds of log block, although a base file without it is read.

`rebuild_array_data_to_type` descends to every nesting level. Arrow checks that each child's own
type equals the type that the parent expects, so replacing only the outer type is rejected when the
difference is in a child field. The number of children has to match exactly, because a mismatch is
an evolution error and not a naming difference.

Gotcha: a leaf is never given another type tag, apart from the timestamp repair. Names and metadata
belong to the parent's fields, so a leaf that differs holds different values and has to be
converted. Arrow's validation would not catch the mistake: it rejects a buffer that is too small for
its type but accepts one that is too large. An `i64` buffer tagged as `i32` would be read in steps
of four bytes, so the rows would be the low and high halves of the first values. With 5000000000 in
the first row, the first two rows would read as 705032704 and 1, without an error.

### 13.8 Mislabelled timestamps

Some writers stored timestamps under a label that does not say what the integer means. The read then
changes the label and keeps the stored `i64`. The first two pairs below are treated this way
(`needs_logical_type_repair`, `schema/batch_evolution.rs`), and are those of Java's
`SchemaRepair#needsLogicalTypeRepair` for Parquet. `SchemaRepair` leaves the third pair alone:

| File type | Table type | Action | Reason |
|---|---|---|---|
| Microseconds with a time zone | Milliseconds with a time zone | Relabel | The writer put the wrong label on millisecond values ([apache/hudi#18132](https://github.com/apache/hudi/issues/18132)). With a time zone on both sides, `SchemaRepair` always takes this pair as a wrong label. |
| Plain long | Milliseconds or microseconds without a time zone | Relabel | Writers without support for local timestamps store them that way. |
| Microseconds without a time zone | Milliseconds without a time zone | Convert: divide by 1000, rounding down | `SchemaRepair` repairs the unit only when both sides are adjusted to UTC, so this pair is taken as a real change of unit. |

A difference between the two time zones of the first pair does not stop the repair, because Arrow
stores such timestamps as UTC instants. It is logged for a base file and not for a log block.

**Difference from Java.** Java's repair on Avro schemas
(`HoodieSchemaRepair#needsLogicalTypeRepair`) serves Avro log blocks, the Avro Parquet reader and
the Hive reader. Its case from microseconds to milliseconds does not ask whether the timestamps are
adjusted to UTC, so it relabels the third pair as well. This reader never relabels that pair. It
converts it in a base file, and refuses it in a log block that takes part in a merge, because the
merge does not convert units.

The division rounds down as Java's `DateTimeUtils#microsToMillis` does with `Math.floorDiv`.
`arrow_cast` rounds toward zero, which differs by one millisecond before 1970.

A base file is repaired in `evolve_array`. In a Parquet log block only the promoted and the Variant
columns are converted when it is decoded (8.11). A mislabelled timestamp reaches the merge under the
file's type, so `rebuild_array_data_to_type` applies the same relabelling there, also inside
structs, lists and maps. The result equals what `project_batch_to_schema` gives for a base file with
the same file schema. Any other pair of timestamp types is refused there, because it needs a
conversion of the values.

**Filters.** A pushed filter compares the stored values, and where the label is wrong the comparison
is wrong by a factor of a thousand. Section 7 describes the check of a base file, which starts from
the filter's own columns (`repair_risk_columns`) and which no production read sets (section 7.6).
A Parquet log block is checked by `schema_needs_logical_type_repair`, over all its columns and for
both relabelled pairs. In both, a column that matches the table ambiguously counts as at risk:
reporting too much costs pushdown, reporting too little drops rows.

### 13.9 Promotions that Avro resolution does not cover

There are two ways to bring an Avro log block to the reader schema. Either the Avro decoder resolves
the two schemas while it decodes, or the block is decoded at its writer schema and rewritten
afterwards (`AvroBlockDecoder::with_rewrite_to`, `file_group/log_file/avro.rs`). Hudi allows more
promotions than the Avro specification does, such as a number to a string, so the first way alone is
not enough. The choice arises only when the decoder has a reader schema (13.3).

A block is rewritten when its writer schema holds a shredded Variant, or when
`record_needs_rewrite_for_extended_promotion` (`schema/extended_promotion.rs`) says so. The answer
is cached with the rest of the block setup (8.12).

The function follows `HoodieAvroUtils#recordNeedsRewriteForExtendedAvroTypePromotion` of Java
release 1.2.1 branch for branch, odd cases included, so that both readers give the same values for
the same block:

- A reader record with more fields than the writer's takes the rewrite.
- A reader array against a writer that is not an array, and a reader map against one that is not a
  map, do not.
- Bytes to string takes the rewrite although Avro allows the promotion.
- Float to double takes the rewrite although Avro allows it, because Java converts through the
  decimal string.
- When the reader type is a union, both sides are unwrapped to their one non-null branch, and any
  other union is an error.

`schemas_equal` compares the schemas itself, because neither ready-made comparison is right. The
canonical form drops logical types. The equality of record schemas in the `apache-avro` crate
ignores field names, so a renamed field would look the same. A logical type is a schema variant of
its own in that crate, so `physical_type` recovers the base type where Java would call `getType()`.

**Differences from Java.**

- A reference to a named type is not followed, and two references count as the same type. Java
  follows them, and has no guard against a cycle.
- Java master also rewrites a decimal that is stored differently, as bytes or as a fixed, at the
  same precision and scale. That is not yet implemented here.

### 13.10 References to Avro types without a namespace

`resolve_null_namespace_references` (`schema/avro_names.rs`) rewrites a schema that refers by bare
name to a type without a namespace. The Avro specification resolves a bare name in the enclosing
namespace, while Java falls back to the type without a namespace. Hudi depends on Java's behaviour:
a record with two Variant columns defines the first in the empty namespace and refers to it as
`variant` for the second. The Rust Avro crates refuse that schema.

The rewrite moves the types without a namespace to a stand-in namespace and turns the references
into full names. The writer and the reader schema are each rewritten only when they hold such a
reference. They still match when only one of them is, because the rewrite keeps the simple names and
schema resolution compares those.

### 13.11 Making log batches and base batches alike

Arrow compares types exactly, so a decoded log batch has to take the Arrow types of a base batch
before the two can be concatenated.

- `normalize_utc_timestamps` (`file_group/log_file/avro.rs`) relabels the time zone `+00:00` as
  `UTC`, because Arrow compares time zones as strings. It works on top-level columns only. A
  timestamp with a time zone inside a struct, list or map keeps `+00:00`. The merge refuses such a
  block when the table's type says `UTC`, unless 13.8 relabels the column.
- `unpack_dictionaries` (same file) turns an Avro enum, which the decoder returns as a dictionary,
  into strings, because the table schema and Parquet files hold it as `Utf8`.
- `avro_to_arrow/schema.rs` converts Avro schemas to the Arrow shapes that the Parquet reader
  produces. It names the entries of a map `key_value`, makes map keys non-nullable, and makes map
  values nullable only when the Avro type is a union with null.
- The same file refuses a recursive type, because Arrow has none.
- A record becomes a Variant only when it has the logical type `variant` and the fields of one, so
  an ordinary record that happens to have such fields stays a struct.

### 13.12 Evolution that is not supported

Java also evolves columns through `InternalSchema`: it maps them by ID and applies renames and type
changes from the table's schema history. That is not yet implemented here. This reader maps columns
by name, which returns wrong rows once a name has meant two different columns. Two checks refuse
such tables:

- `HoodieFileGroupReader::new` (`file_group/reader_v2/engine.rs`) returns an `Unsupported` error
  when `hoodie.schema.on.read.enable` is true, since ignoring the setting could misread evolved
  data.
- `find_unsupported_schema_evolution` (`schema/history.rs`), which a `Table` runs when it plans file
  slices, refuses a table whose schema history holds a rename or a reused name.

Only history files of completed commits on the active timeline count, and the newest of them holds
every version. Every version counts, even one that no file was written under, so some tables that
could be read are refused on purpose.

### 13.13 Ordering values

**Of deletes.** A delete's ordering value arrives in the type its writer chose and not in the
column's type, because the wrapper is picked from the value: a long column can carry an
`IntWrapper`. Version 2 of the file group reader, the default, does not cast it to the column's
type. It compares `OrderingValue`s (sections 10.2, 10.3 and 10.5).

Version 1 casts it to the ordering column's type before the merge, which compares values of the data
batch's types (`transform_delete_record_batch_with_remainders`, `schema/delete.rs`). An int of 0
means that there is no ordering value and becomes a null before the cast.

Version 1 splits a timestamp ordering value finer than the column's unit into the column's unit and
a remainder. The remainder is reported to the merge, so an event that is later by less than one unit
is not taken for a tie. The division gives a non-negative remainder, so the order also holds before
1970. The extra values are allocated only when some delete has a remainder.

**In nested fields.** `nested_field_indices` (`util/arrow.rs`) follows a dotted path through
structs, as Java's `HoodieUnsafeRowUtils#composeNestedFieldPath` does. A top-level column with
exactly that name wins, because version 1 of the file group reader names the flat ordering column of
its delete batch by the full path. A row whose enclosing struct is null has a null ordering value,
since the child's own validity does not say so (`nested_column`).

### 13.14 Variant values

`visit_logical_values` (`schema/variant.rs`) trusts the validity bitmap over the bytes, because a
null row may hold placeholder bytes that are not a valid Variant. Rows that share a metadata
dictionary reuse the parsed one, and every value is still validated against it.

## 14. Streaming output and read statistics

### 14.1 One chunk per base batch

`FileGroupMergeStream` (`file_group/reader_v2/merge_iterator.rs`) produces the merged output of a
file group one chunk per `next_chunk`, so a consumer can free a chunk before the next one is built.
Nothing is merged until the consumer asks, so the memory added over the merge map is one chunk. The
counterpart in Java 1.2.1 is `HoodieFileGroupReader#getClosableIterator`, which returns single
records. Java master adds `HoodieFileGroupReader#getClosableBatchIterator`, which merges the log
records into batches of the base file, as this stream does.

There are two sources:

- `MergeSource::Eager` serves a file group without log files. Each base batch passes through the
  `OutputConverter` as its own chunk, without a log scan or a buffer.
- `MergeSource::Buffered` serves a merge. Each base batch that keeps any row becomes a chunk, and
  then the log-only inserts are drained in chunks of at most `DEFAULT_BATCH_SIZE` rows.

`HoodieFileGroupReader::read` and `open_stream` (`file_group/reader_v2/engine.rs`) run the same
merge over the same base batches and return the same rows in the same order. `read` concatenates the
chunks at the end, so its peak memory grows with the whole result.

A skip-merge read of a slice with log files uses neither source. It chains the base batches and the
log batches (`open_unmerged`).

### 14.2 Rows per batch

The stream has no chunk size setting of its own. A merged chunk follows the base batch it came from,
and the engine sets the rows of a base batch (`base_batch_rows`, `file_group/reader_v2/engine.rs`):

| Read | Rows per base batch | Reason |
|---|---|---|
| Merge by key | `MERGE_CHUNK_ROWS`, whatever the caller asks for | One lookup per row. The number of rows bounds how long one poll holds its executor (14.3). |
| Vectorized merge by position | the caller's `hoodie.read.stream.batch_size`, but at least `MERGE_CHUNK_ROWS` | The cost per batch is a filter and a gather, not a lookup per row. |
| Skip-merge | the caller's `hoodie.read.stream.batch_size` | Nothing is merged. Log rows come one block at a time. |
| No log files | `MERGE_CHUNK_ROWS` | Only the eager read takes this path, and it concatenates the batches. A streamed read of such a slice uses `read_base_file_stream` (`file_group/reader.rs`), which follows the caller's batch size. |

When the caller sets no `hoodie.read.stream.batch_size`, or one that is not a positive number, its
size counts as `MERGE_CHUNK_ROWS` here.

`MERGE_CHUNK_ROWS` equals the `parquet` crate's default and is still set explicitly. A larger
default in a later version of the crate would lengthen every poll, and nothing would fail to show
it.

The configured batch size reaches the merge on the eager and the streamed path alike, so both return
rows in the same order for the same options. This matters for a position-based merge, which appends
the log rows that replace base rows at the end of each base batch: the batch size decides where they
land.

### 14.3 The merge runs on the polling task

The base file pull is the only await in `next_chunk` (`file_group/reader_v2/merge_iterator.rs`). The
merge, the drain and the output projection are synchronous work on the task that polls the stream. A
lookup in a spilled merge map can also read from disk there.

This work is deliberately not handed to a blocking pool. `spawn_blocking` would cost a task hop per
chunk and bring a crossing between sync and async code into the stream, to save a short poll of the
kind any scan or join operator has.

What keeps the poll short is the number of rows in a base batch, since the cost of a chunk grows
with its rows and its columns. A runtime worker thread should not be blocked for more than tens of
microseconds, while a thread of the blocking pool may be held for as long as the work takes. How
long one chunk takes therefore decides which thread the merge may run on, and two ignored tests
measure it:

- `merge_cpu_per_chunk` (`file_group/reader_v2/merge_cpu_bench.rs`) times the merge alone. Compare
  the time per chunk of two versions on the same machine.
- `spilled_merge_blocking_duration` (`file_group/reader_v2/buffer/key_based.rs`) times a chunk
  against a spilled merge map, with keys in ascending and in scattered order. A spilled map makes
  the same chunk several times more expensive, so a larger `MERGE_CHUNK_ROWS` has to be judged by
  this test. It reads a spill file it has just written, so the page cache is warm, and a cold spill
  file would be slower.

Three choices keep `merge_cpu_per_chunk` honest, and a change to it has to preserve them:

- The base file is a stream of batches in memory, so no I/O is counted.
- The log updates are spread evenly over the base keys. Updates at the start of the key space would
  give all the work to the first chunks, and the median would measure chunks that merged nothing.
- Every log key exists in the base file, so the output has exactly as many rows as the base. The
  benchmark asserts that, because a fixture that stopped merging would report a very low cost for
  doing nothing.

Its result is a lower bound. The merge map stays far below its budget, so no spill is counted. In a
real read the Parquet decode, the schema evolution and the output projection run on the same thread.

### 14.4 Output schema

Every chunk has the schema that is settled when the stream is built, before any chunk exists, so the
stream has a schema even when it yields no chunk (`init_record_iterators`,
`file_group/reader_v2/engine.rs`). It is `OutputConverter::target_schema` when there is a converter,
and the merge schema otherwise. The merge schema is the required schema when the read has one.
Otherwise it is the schema of the base file, or of a buffered log record when there is no base file.

### 14.5 Errors and the end of the stream

The stream ends for good after an error or after the last chunk (the `done` flag of
`FileGroupMergeStream`, `file_group/reader_v2/merge_iterator.rs`), and `into_stream` is fused.
`FileGroupReader` (`file_group/reader.rs`) fuses every slice stream again, so a poll after the end
returns `None` whichever reader produced it.

Gotcha: an error from the base source must be returned as an error and never treated as the end of
the base. The chunks already emitted would otherwise make a truncated read look like a complete one.
In a merge it is reported as a `ReadFileSliceError` that names the base file source, while an error
from the merge itself is returned unchanged. A read without log files and a skip-merge read return
an error of the base source unchanged.

### 14.6 A streamed table read opens one slice at a time

`read_snapshot_stream_inner` (`table/mod.rs`) keeps exactly one slice in flight, and
`hoodie.read.file.slice.read.concurrency` does not apply to it. The reason to stream is that the
result is never in memory at once, and a fan-out would hold a batch of each open slice. The peak
therefore does not grow with the number of slices, and the scan memory budget (section 12) has
nothing to bound there.

It yields to the scheduler once per slice. Every await in the open of a small slice can resolve
without suspending, so one slice after another could run without any other task getting a turn.

The caller's filters stay in the options that reach the row level, because planning has pruned only
partitions and files. The exception is a filter on a partition column that the table drops from its
files, which the slice reader could not find.

Streaming an incremental read is not yet supported (`Table::read_stream`).

### 14.7 What a slice stream yields

With version 2 of the file group reader, a slice with log files streams its merge, and each batch
goes through the same steps as in the eager read: commit time, filters, projection (`stream_via_v2`,
`file_group/reader.rs`). Both therefore return the same rows, and a `LIMIT` does not pay for the
whole merge. Version 1 yields one batch, because it sorts and dedups whole batches and has no
incremental form of either.

The commit time mask is applied after the merge. The commit time that decides is the one of the
record that won, and a compacted base file holds rows of many commits.

A projection that lacks a filter column is widened for the read and narrowed again after the filter,
because the filter needs the column and the caller did not ask for it.

### 14.8 Counting inserts, updates and deletes

`UpdateProcessor` (`file_group/reader_v2/update_processor.rs`) gets a key that the logs hold, counts
it, and returns the record to emit or nothing. `StandardUpdateProcessor` is the counterpart of
Java's class of the same name.

| Key found in | Counted as |
|---|---|
| Base file and logs | delete when a delete wins, and otherwise update, also when the base row wins |
| Logs only | insert, or delete |
| Base file only | not counted, as in Java's `FileGroupRecordBuffer#hasNextBaseRecord` |

There are two exceptions. The vectorized merge by position does not count a delete that meets no
base row. A changelog read under commit-time or event-time ordering does not count a key whose base
row wins.

**Difference from Java.** Java's `StandardUpdateProcessor#handleNonDeletes` counts an update only
when the merge changed the row, so a key whose base row wins unchanged is not counted. Java also
counts every delete that meets no base row, whichever buffer it uses.

A delete is counted and dropped, except in a changelog read, which gets a row for it (section 16).

The merge of a whole base batch has to call the processor itself, because it does not go through
`FileGroupRecordBuffer::has_next_base_record` (`file_group/reader_v2/buffer/record_buffer.rs`). The
position-based buffer adds the counts of the vectorized merge to those of the key-based buffer it
wraps.

Java's `UpdateProcessor` writes the counts into `HoodieReadStats` as a side effect. Here the buffer
returns them, and the reader writes them into its statistics. `update_stats_snapshot`
(`file_group/reader_v2/buffer/mod.rs`) reads the counts without consuming the buffer, because the
stream still owns the buffer when it asks for them. The counters are atomic because `process_update`
takes `&self`: the buffer calls the processor while it holds it by reference.

### 14.9 When the statistics are complete

`HoodieReadStats` (`file_group/reader_v2/read_stats.rs`) is complete after `read` and only partly
filled after `open_stream`.

The stream owns the buffer, so it collects the merge statistics itself while it is consumed
(`StreamReadStats`, `file_group/reader_v2/merge_iterator.rs`): `final_merge_us`, `output_build_us`
and the insert, update and delete counts. `read` copies them into `HoodieReadStats` when the stream
is exhausted. After `open_stream` the caller owns the stream and the reader cannot know when it
ends, so nothing copies them back. The statistics of the log scan, `merge_map_peak_entries`
included, and of the base open are filled in both cases. A skip-merge read fills none of them.

Gotcha: a zero after `open_stream` does not mean that nothing happened. A streamed read that removes
deleted rows reports `num_deletes` as zero, although the rows are the same as those of a `read` that
reports the real count.

The insert, update and delete counts are copied from the buffer once, when a merging stream is
exhausted. A stream that fails or is dropped early therefore reports no counts.

The statistics sit behind an `Arc<Mutex<_>>` because the stream is boxed as a `BoxStream`, which has
to be `Send`. The lock is taken about once per chunk, which is small next to the merge of a chunk.

### 14.10 What the counters cover

The time counters in `HoodieReadStats` (`file_group/reader_v2/read_stats.rs`) are always on and
change nothing in the read. They are added up per block or per batch and never per row, so their
cost is small. They are in microseconds because a metadata table read can finish in a few
milliseconds, where stages counted in milliseconds would round to zero.

| Counter | Covers | Does not cover |
|---|---|---|
| `base_read_us` | Opening the base file. Without a required schema (7.2), also reading and decoding all of it | Decoding row groups as the stream is driven. The footer and the first row group's chunks when they are prefetched during the log scan (7.10) |
| `log_block_read_us` | The walk over the log headers, with any block content that its read window already holds | Content fetched later |
| `merge_insert_us` | The whole last pass of the log scan: fetching the admitted blocks, decoding them, adding their records to the merge map | |
| `log_block_fetch_us`, `log_block_decode_us`, `merge_upsert_us` | The three parts of `merge_insert_us` | The dispatch around the blocks |
| `final_merge_us` | The merge of base batches and the drain, including building a batch from log-only records | Waiting for base batches |
| `output_build_us` | The `OutputConverter` | |

- The three parts add up to less than `merge_insert_us`. What is left of it after fetch and decode
  is therefore not the time of the upsert alone.
- A `log_block_fetch_us` of zero is normal for a small log file, and does not mean that the content
  cost nothing to read. When the window of the header walk already covers a block's content, the
  walk keeps those bytes and the last pass has nothing to fetch. The transfer then counts in
  `log_block_read_us`, so the two counters have to be compared together.
- Timing the wait for base batches in `final_merge_us` would add the read latency of the base file
  to a figure that is meant to measure merging.
- `merge_map_peak_in_memory_bytes` counts each pinned source batch whole, for the reason given in
  section 12: a share per row would understate by far what is resident.

### 14.11 One way to time a stage

`profile_once!` and `profile_add!` (`file_group/reader_v2/profiling.rs`) time a stage whose result
goes straight into a field. They are macros because a guard that writes the time when it is dropped
would hold `&mut self.field` across the body, and many bodies need `&mut self` themselves. A macro
ends the borrow of the body before it writes the field.

- `profile_once!` assigns, so inside a loop it would keep only the last round. A stage that runs per
  block or per window uses `profile_add!`.
- The `?` belongs outside the macro. An early return from inside the body skips the write and loses
  the time of a failed stage. The walk over the log headers in `scan_internal`
  (`file_group/reader_v2/log_record_reader.rs`) has it inside, so a failed walk records no time.

Three places read the clock directly: `next_chunk` (`file_group/reader_v2/merge_iterator.rs`), which
adds up several rounds before it takes the lock on the statistics, `perform_scan`
(`file_group/reader_v2/merged_log_record_reader.rs`), and the open of a base file that runs
alongside the log scan (`init_record_iterators`, `file_group/reader_v2/engine.rs`), which does not
hold the statistics while it runs.

### 14.12 What a read fetched

`ReadVolume` (`storage/mod.rs`) counts what a read fetched and decoded, because installing a filter
does not say what it saved. A row filter can be installed and the read can still fetch every byte.

Bytes and calls are counted where the Parquet reader asks for data, so they do not depend on the
operating system's page cache, as a wall clock does. Footer fetches and log file reads are not
counted.

A selector's calls are counted apart from its result, because "all row groups read" looks the same
whether a selector found nothing or was never installed:

| `row_group_selector_calls` | `row_group_selector_suppressed` | Meaning |
|---|---|---|
| above 0 | | The selector ran. |
| 0 | above 0 | A gate refused it: the merge, or the timestamp repair. `pushdown_suppressed_by_repair` tells them apart. |
| 0 | 0 | No selector was installed, or no Parquet base file was read. |

`pushdown_suppressed_by_repair` counts every base file whose pushdown was withdrawn because of a
mislabelled timestamp column (section 7.6), also when the read had a row filter and no selector, a
case that `row_group_selector_suppressed` cannot report.

The counters belong to a `Storage`, so they accumulate over everything read through it, which for a
`FileGroupReader` is all its slices. They are relaxed atomics, and a caller sees final values only
after it has drained the stream.

## 15. Storage reads

### 15.1 Reading a log file through a window

`StorageReader::new_streaming` (`storage/reader.rs`) keeps one window of the file in memory,
whatever the file's size. It is made for walking block headers: small reads that skip the content
between them, so one window serves many headers.

The window size is `hoodie.memory.dfs.buffer.max.size`, with Java's default of 16 MiB
(`stream_window_size`). Java passes the value to the filesystem client and here the window belongs
to the reader, but for the user it means the same: the memory that reading one log file may take.
The cost is multiplied by the files read at once, which is why Java lowers its default to 1 MiB for
MapReduce readers. A value that is not a positive integer is an error and not a fallback, because
its user is tuning memory and would not notice.

- A read longer than the window, such as a block's content, fetches exactly its range and leaves the
  window alone. Content has to be contiguous to be decoded, and it must not enlarge what stays in
  memory. Bytes already in the window are handed out without a copy.
- A read past the end of the file returns `UnexpectedEof` and consumes nothing, which is how a walk
  over the blocks recognises the end. A seek does no I/O and may go past the end; the next read
  fails there.
- A fetched window shorter than its range means that the file was truncated during the read, and it
  is an error.
- `fetch_beside` keeps a small range next to the window for a read far ahead, such as a block's
  trailer. Read through the window, those few bytes would replace it, and the next read at the old
  position would fetch the whole window again. The next side range replaces the last.

The read methods are async functions and not an implementation of `std::io::Read`. A synchronous
read over an object store has to block a thread of a runtime, a condition the compiler cannot check.

### 15.2 Opening from the start of a file

`Storage::get_streaming_storage_reader_from_start` (`storage/mod.rs`) fetches the first window by
range and takes the file size from the response, which saves the metadata request. A caller that
starts at the end of a file, as an HFile reader does, would pay for a window it does not read, and
uses `get_streaming_storage_reader`.

Gotcha: the size is trusted only when the response covers the start of the file and names a size
other than the window's, because a store that reports the range's length as the file size returns
exactly that. An empty file, a refused range or any other failure falls back to the size lookup. A
missing file fails at once.

### 15.3 Splitting large reads

Two reads are split when they are longer than `PART_SIZE`: the content of a log block that is read
alone (`LogBlockFetcher::read_content_with_prefix`, `storage/reader.rs`) and a Parquet range
(section 7.13). They are cut into near-equal ranges fetched at the same time, at most
`MAX_PARTS_IN_FLIGHT` of them (`split_range`, `fill_range`), because one ranged GET runs at the rate
of one connection. The part size is large enough that the transfer outweighs the request's latency,
and small enough to spread a block over several connections. The cap bounds the connections that one
read takes from the shared pool. A window fetch (section 15.1) and a batch of ranges
(`read_contents`, section 15.4) are not split.

Each part is written into its slice of one buffer, so the peak is the range itself. A response of
another length than requested fails the read, because it would leave a part of the buffer unwritten.

Reads of the local filesystem are not split (`Storage::splits_large_reads`, `storage/mod.rs`):

- The local filesystem has no throughput per connection to gain.
- Its streamed body delivers small chunks, which makes a split read slower than one buffered range.
- A split Parquet read also reads the gaps between the ranges that it joins, while an unsplit one
  reads exactly the requested ranges.
- Gotcha: the streamed body of a local file that is truncated during the read yields empty chunks
  without end, so the length check would never run. A buffered read fails at the end of the file.

### 15.4 Fetching block content

`LogBlockFetcher` (`storage/reader.rs`) holds the store, the path and at most the start of the
content that the header walk already fetched, so a block can keep one at little cost and later fetch
only the rest. `read_contents` hands several ranges to the store's `get_ranges`, which joins ranges
that lie close together, so a run of adjacent blocks costs one round trip.

Gotcha: `FetchCounts` counts the bytes returned and the calls made, not the bytes transferred and
the requests sent. Joining close ranges also reads the gaps between them, so selecting fewer blocks
lowers the transfer from object storage only where the selected blocks lie further apart than the
store's joining distance.

### 15.5 One object store per table, and paths

`Storage::derive` (`storage/mod.rs`) reuses the object store for another path of the same table,
because the store holds the resolved credentials and the connection pool. It does so only under the
same store root, and only when the options are equal or the caller injected the store.

`store_root` is the scheme and the authority, plus the first path segment where the bucket is part
of the path, so two buckets never share a store. A URL of an unknown form never shares, except for
an injected store, whose scheme the caller chose.

- `list_relative_paths_stream` streams a recursive listing, so that a directory with many files is
  not held in memory whole.
- `absolute_base_uri` (`storage/util.rs`) resolves a relative base path once, so a later change of
  the working directory does not move the table.
- Path segments are joined with `/` on every platform, since they are object keys and not local
  paths.

### 15.6 HFile: read whole or by range

`HFileReader::open_sized` (`hfile/reader.rs`) reads a file whole at or below a bound, and by range
above it. A ranged open pays for the size lookup, the trailer and the index before the first data
byte, while a whole read pays for every byte.

- **A scan** touches every byte anyway. Its bound is Java's key
  `hoodie.metadata.file.cache.max.size.mb`, with Java's default of 50 and Java's rule
  (`HFileReaderFactory#createInputStream`). Zero means that every read is ranged.
- **A read of selected keys** touches few blocks. Its bound is the same key capped at
  `HFILE_WHOLE_READ_WITH_KEYS_MAX_SIZE` (`storage/reader.rs`), which is much lower, so a configured
  value below the cap applies to lookups too.

The cap differs from Java on purpose. Java's single bound pays off when one reader serves many
lookups from the bytes it downloaded, and here each lookup opens its own reader. The cap comes from
comparing both ways on a local disk, so it is conservative for object storage, where a round trip
costs more. The scan bound is not set from such a comparison for the same reason: it would come out
far too low.

The ignored test `the_threshold_picks_the_faster_strategy_across_sizes` (`hfile/reader.rs`) repeats
the comparison over the HFiles in the directory that `HFILE_SWEEP_DIR` names.

### 15.7 HFile: opening by range

A ranged open (`HFileReader::open_ranged`, `hfile/reader.rs`) fetches the trailer, which is always
the last `TRAILER_SIZE` bytes and can be parsed alone, and then the section it points to: the root
index, the meta index and the file info. That section stays in memory for the life of the reader.
Data blocks are fetched when they are read, so the peak follows what is read and not the file's
size.

The leaf blocks of a multi-level index lie among the data blocks. They are fetched one level at a
time, in batches bounded by the window size of section 15.1 (`load_multi_level_index_batched`,
`plan_windows`). A block larger than that is fetched alone, because a block has to be whole to be
decoded.

### 15.8 HFile: bytes are not trusted

Every length and offset in an HFile is checked before it is used, because a damaged file must give
an error and not a panic, a huge allocation or missing records (`hfile/reader.rs`,
`hfile/block.rs`).

- The offset of the load-on-open section is checked against the file's length.
- The number of index levels is capped (`MAX_INDEX_LEVELS`), because each level multiplies the
  entries.
- The blocks of one index level must be in order, apart from each other and inside the file
  (`check_index_level`), because two entries for one block would repeat its records and lose
  another's.
- The buffer for a compressed block is reserved only up to what its compressed bytes can inflate to,
  and never more than a fixed cap (`inflated_capacity`, `hfile/compression.rs`).
- `DataBlock::checked` walks all entries before the unchecked accessors use their lengths.
- An entry whose key or value runs past its block is an error, and so is an empty data block,
  because a lookup that quietly stopped there would report existing keys as absent. A full scan also
  refuses leftover bytes at the end of a block (`DataBlock::checked`). A keyed read does not: it
  ends without an error when fewer bytes than an entry header are left.
- A key's content length longer than the key reads as an empty key and does not run into the value.
- `collect_records` compares the number of records with the trailer's count.

Files with MVCC timestamps and compression other than gzip or none are refused. Block checksums are
not verified yet.

### 15.9 HFile: selecting blocks by key

Block selection returns every block that can hold a wanted key, and the caller filters the entries
(`blocks_for_keys`, `blocks_for_prefix`, `blocks_for_predicate`, `hfile/reader.rs`). An index key is
only a lower bound of its block's first key, since a writer may shorten it, so a selected block can
hold nothing that was asked for.

Gotcha: keys may repeat, and copies of one key can lie in two blocks. The index key of the second
block then equals the wanted key, so an exact hit takes every block that starts with the key and
also the block before the first of them. That is one block read too many in the common case, against
losing rows silently in the other. For the same reason the index is a list sorted by first key and
offset, and not a map by first key.

- A wanted key too long for the two-byte length prefix selects every block, because a slow answer is
  better than a wrong one.
- The upper bound of a prefix is the prefix with its last byte below 0xFF incremented and the bytes
  after it dropped. A prefix of 0xFF bytes alone selects everything from its start to the end.
- Blocks are returned in file order, so that the store can join their ranges.

### 15.10 HFile: decoding only the wanted records

A keyed read compares keys inside the block's bytes and copies out only the entries it admits
(`records_in_block_matching`, `read_admitted_records_batched`, `hfile/reader.rs`).

`records_in_block_matching` merges sorted keys against the block's entries and stops after the last
wanted key. A gzip block is kept only up to that entry (`InflatingEntries`, `hfile/block.rs`); the
rest is inflated and dropped, so that its checksum and length are still checked.

Every copy of a repeated key is returned, and `lookup_records` picks the last one. A key that is not
valid UTF-8 matches no predicate, since the wanted keys are strings.

### 15.11 HFile: keys, values and the schema

- An HFile key starts with a two-byte content length, and only the content takes part in ordering
  and equality (`hfile/key.rs`). `Key::from_content` adds that prefix to a lookup key, because
  without it the first two bytes of the key would be read as a length.
- `Key` and `KeyValue` own a copy of their own bytes and not of the block, since copying the block
  for each key makes a scan quadratic in the block's size.
- `avro_schema_json` (`hfile/reader.rs`) returns the writer's schema as it is stored. The canonical
  form rewrites the references to named types, and a decoder could not resolve them.
- A record with an empty value is a deleted metadata record.
- `fill_empty_entry_keys` (`hfile/record_key.rs`) fills an empty `key` field from the entry's key
  (section 8.10 says why). A value that is already set stays. Rows and entries are matched by
  position, so their numbers must be equal. The field name belongs to the metadata table's schema
  and not to HFiles in general, and Java couples the two in the same place
  (`HoodieAvroHFileReaderImplBase#KEY_FIELD_NAME`).

### 15.12 Bounded concurrency

The helpers in `util/concurrency.rs` bound how much runs at once.

- `bounded_in_order` runs a list in chunks and waits for each chunk before the next. A sliding
  window would keep the reads slightly busier, but over futures that borrow their item it cannot be
  proven `Send`. The width is at least one, because a width of zero would read nothing and look like
  an empty table. The order of the input is kept, and one failure ends the run.
- `spawn_aborting` runs a future on its own task and aborts it when the caller drops the result, so
  an abandoned read does not keep running. Without a multi-threaded runtime it awaits the future in
  place, because a task would add no parallelism there. A panic of the task comes back as an error.
- `run_cpu_jobs` limits the blocking CPU jobs of writes to one per core for the whole process. No
  read uses it, and `map_batches_ordered` does not count against it. The permit moves into the
  blocking closure, because aborting the task does not stop a closure that has started, and
  releasing the permit early would let too many run.
- `map_batches_ordered` overlaps two CPU-bound transforms of a batch stream and keeps the order.
  Reads that rebuild or extract Variant values use it.

`util::boxed` (`util/mod.rs`) erases the type of a large future, so that a caller's `Send` check
does not exceed the compiler's recursion limit.

## 16. Changelog reads and DataFusion

### 16.1 The caller plans a changelog read

The two changelog methods of `FileGroupReader`, `read_changelog_stream`
(`file_group/reader/changelog.rs`) and `read_cdc_file_split_stream`
(`file_group/reader/changelog/cdc.rs`), read splits that the caller has planned. The caller owns the
timeline, selects the completed instants and lists the files visible in its window. It passes the
exact instants of a poll with `with_incremental_instant_times`, or a range of requested times.

Gotcha: on timeline layout version 2 the planner has to track windows of completion time, because a
commit requested inside an earlier window can complete after it.

The blocks of data log files are selected by the same function as for a merged read
(`select_log_blocks`, `file_group/reader_v2/log_record_reader.rs`), so the rules for instants,
rollbacks and compacted blocks are those of section 8. A supplemental `.cdc` file (section 16.4)
does not go through it. `read_supplemental_file` takes the blocks of the requested instant and skips
command blocks, so neither a rollback block nor the completion gate applies, and the caller has to
name a completed instant.

`finish_changelog` applies the filters, the projection and the batch size after the rows are
classified, because classification needs the operation and key columns that the projection may leave
out.

### 16.2 Unmerged and merged changes

The merge type of the read (`hoodie.datasource.merge.type`) decides between every stored change and
one change per key.

- `skip_merge` returns the base rows and then the log rows in log order, with the stored
  `_hoodie_operation`, so all four operations come through, the image before an update included. A
  delete block with keys alone holds no row image and is skipped; Java's
  `RealtimeUnmergedRecordReader` skips it too, since it registers no callback for deletes.
- `payload_combine`, the default, goes through the same merger as a snapshot read and gives one row
  per key. `with_emit_delete` adds the deleted keys. Every field of the output is then nullable,
  because a delete that carries only a key has values only for the key fields. Such a row is filled
  in only when the projection holds every record key field.

A row without an operation is an insert. When log files are read from a table without an operation
column, the read adds one and removes it from the output, because the merger reports deletes through
it.

Compaction can discard intermediate history: once a log file is compacted, only the surviving rows
remain in the base file.

### 16.3 Filtering changelog rows by commit time

A merged changelog read filters rows by commit time when the window is bounded and the table
populates the meta fields. A `skip_merge` read filters only its base rows this way and selects log
rows by block, since each block names its instant.

A window with a lower bound that has to filter rows fails on a table without meta fields
(`require_commit_metadata`, `file_group/incremental.rs`), because its rows cannot be told apart by
commit. A `skip_merge` read over log files alone needs no meta fields. Gotcha: that holds for a
range of requested times only, since `with_incremental_instant_times` refuses such a table for every
read.

In a merged read with `with_emit_delete`, the row filter keeps every row whose operation is a
delete, whatever its commit time. A delete built from a key alone has no commit time to test, and
its block has already passed the instant selection.

### 16.4 Change data capture splits

`CdcFileSplit` (`cdc.rs`) names how a commit's changes can be read.

- `BaseFileInsert` is a new base file, and every row is an insert.
- `BaseFileDelete` and `ReplaceCommit` read the slice as it was before the commit, and every row is
  a delete.
- `AsIs` reads supplemental CDC files, which hold both images, the image before, or only the key.
  The images left out come from the slices the caller supplies. When a slice holds several copies of
  a key, the last one is its image (`KeyedImage`). A missing image or key is an error, because a
  change without its image would be reported wrong. The output fields are nullable, because the
  embedded images can leave out metadata columns that a snapshot carries.
- `LogFile` has no CDC files, and the changes are inferred (section 16.5).

The slice before a commit is read as of one millisecond before the commit's instant
(`previous_instant`, `file_group/reader/changelog/cdc.rs`). Below table version 8 a log file is
appended in place, so the slice before can name a file that already holds the commit's own blocks,
and the bound keeps them out.

`cdc_snapshot_reader` removes the window, the read-optimized mode and the merge type from the
options and ends the read at the given instant, because an image has to be a plain snapshot whatever
the changelog read was asked for.

### 16.5 Inferring changes from a delta log

`read_cdc_delta` (`file_group/reader/changelog/cdc.rs`) first combines the changes within the delta
and then compares the result with the image before, because one key can change several times in one
delta and the output holds one change per key. Both sides are keyed maps that can spill to disk. A
separate list keeps the order of the keys, because the maps iterate in no fixed order.

- A delete in the delta removes the image before, whatever its ordering value is relative to that
  image. Without an image before it gives no change.
- A row that loses the merge to its image before gives no change. Gotcha: `same_image` tests whether
  the merge returned the very record it was given and does not compare values, so an update that
  writes the same values is still reported.
- A partial row is laid over the image before, or filled with nulls when there is none.

A new file group without a base file can start with a delete. Unless the caller gives a data schema,
the ordering value of that delete is read in the Arrow types of the first data batch, since no base
file gives them.

### 16.6 DataFusion: one provider, one snapshot

`HudiDataSource` (`crates/datafusion/src/lib.rs`) reads the table as it was when the provider was
created or when it last wrote, and its clones share that snapshot. `TableProvider::schema` and the
filter pushdown question are synchronous, so the schema, the partition schema and the table
statistics have to be ready before a plan is made.

A write that may have committed without a reload marks the snapshot stale, and the next scan reloads
the table or fails (`crates/datafusion/src/sink.rs`). Serving the old snapshot there would hide the
session's own write.

The first open accepts a table whose schema cannot be read and gives an empty one with a warning,
because a table may have no commit yet. A reload after a write does not, since the table has a
commit then.

`register_storage` runs in every scan, because `TableProvider` has no hook at registration where the
object store could be added to the session.

### 16.7 DataFusion: which scan

A scan goes to DataFusion's own Parquet source when no Hudi step is needed on the rows, and to
`HudiScanExec` otherwise (`use_parquet_source_without_file_slices`, `scan_uses_parquet_source`,
`crates/datafusion/src/lib.rs`). Copy-on-write tables with Parquet files and read-optimized reads of
merge-on-read tables take the first way, which brings DataFusion's row group and page pruning and
its Parquet settings.

These go to `HudiScanExec`:

- A snapshot read of a merge-on-read table, which has to merge.
- Base files in another format.
- A table with a Variant column at any depth, because the Parquet source's schema adapter can drop
  `typed_value` before Hudi has reassembled the value.
- A scan with a base file of unknown size, because DataFusion looks for the footer at the size it is
  given and assigns a file of size zero to no partition.
- A scan with no file slices, when the table config records no base file format to decide by.

A read-optimized scan gives no file for a slice that has only log files, as the read-optimized view
has no base file for it.

### 16.8 DataFusion: what a scan pushes down

The provider translates expressions, divides slices over partitions and holds caches. Planning the
file slices, pruning them, merging log files, reassembling Variant values and reading the metadata
table are left to hudi-core.

| Pushed | Parquet source | `HudiScanExec` |
|---|---|---|
| Partition filters | Hudi planning, and DataFusion's pushdown rule unless the filter is `Exact` | Hudi planning, and the slice reader when the files hold the columns |
| Other filters | DataFusion's pushdown rule | Hudi planning and slice reader |
| Variant predicates | Does not occur | Slice reader, per row group and per row |
| Projection | Yes | Yes, and one Variant path |
| Limit | Yes, per partition | Yes, per partition |

Hudi planning gets only the partition filters for the Parquet source. On a table without
`column_stats`, pruning by file statistics would read every footer just before DataFusion reads it
again. The choice does not look at whether the table has `column_stats` or an index, so a filter on
another column narrows this scan through neither. The filters are also not installed on that source
by hand: DataFusion's rule delivers them, and doing both would evaluate each one twice.

For `HudiScanExec`, `read_options_for_hudi_exec` removes the filters on partition columns that the
table drops from its files, because the slice reader checks the filter columns against its batches
and would not find them.

**Exactness.** `supports_filters_pushdown` reports `Inexact` for most filters, so DataFusion keeps
its own filter above the scan. Pruning keeps every partition and file that it cannot rule out; the
default partition, for example, holds null and the empty string together. Equality on a partition
column that the table drops from its files is `Exact`, because the files hold no such column to
filter again. Integer and boolean predicates on a Variant path are `Exact`, since Hudi evaluates
them per row with the same kernels.

**Expressions.** `scan` splits conjunctions before `exprs_to_filters`
(`crates/datafusion/src/util/expr.rs`) converts them, so the parts that can be pushed prune even
when others cannot. An `OR` has no form in the filter model and is skipped, which leaves a weaker
constraint. `NOT BETWEEN` is skipped as well.

**Literals.** A Hudi filter carries its value as text, so only a literal that survives the trip is
pushed (`literal_survives_text`).

- Binary, timestamp, time, duration, interval, nested and null literals stay with DataFusion.
- A decimal is formatted explicitly, because its default text is the unscaled integer.
- An `IN` list with an empty string, or one with leading or trailing blanks, is not pushed, because
  the list parser trims its items.
- A NaN in a Variant predicate is not pushed, since its text loses the sign and the payload.

### 16.9 DataFusion: caches and statistics

`FileSliceCache` (`crates/datafusion/src/lib.rs`) keeps the planned file slices for each set of
pushed filters. It needs no invalidation while the snapshot is fixed. The entry without filters is
the full listing, so the cache holds a small number of entries (`FILE_SLICE_CACHE_CAPACITY`) and
drops the oldest. Its lock covers only the lookup and the insert, so two queries with different
filters list at the same time.

`BaseFileStatisticsCache` keeps statistics per file and not per set of slices, so a new filter set
reads only the files not seen before. A failed read is not cached, while a file that has no
statistics is remembered. A scan uses either the statistics of all its files or none, so it never
mixes files with and without them.

- The statistics are `Inexact`. They are written beside the data, their bounds can be loose, and
  DataFusion drops files only on exact ones, so they inform the plan and never the result.
- The total byte size is left out, because it cannot be narrowed to a projection.
- Slices with log files alone contribute no entry, because an unknown one would erase the statistics
  of the whole scan when they are combined.
- DataFusion's `collect_statistics` setting governs these reads. Without them a Parquet scan reports
  only the table-level estimate.

`FooterCachingReaderFactory` (`crates/datafusion/src/footer_cache.rs`) puts the footers in the
session's file metadata cache, so each is fetched once per session.

- It removes the record key bloom filter from the cached footer, because a scan never reads it and
  it can be most of the footer's size.
- The cache key starts with the store's URL, since the cache is shared by all stores of the session.
- Only a request for the footer alone is cached, so a cached footer never has to supply a page
  index.
- An entry is valid when the size, the modification time, the e-tag and the version agree, because
  the first two can survive a rewrite. Gotcha: `scan_parquet` fills in only the size, so for its
  files the size alone decides. That is enough because base files are never rewritten in place.
- The file's location is decoded from its percent-encoded URL first, since the store encodes it
  again.

### 16.10 DataFusion: `HudiScanExec`

`HudiScanExec` (`crates/datafusion/src/hudi_exec.rs`) shares the list of slices between its
partitions, each of which holds a range of it. A scan without slices has one empty partition,
because planners cannot handle a plan with none. The number of partitions is fixed in `scan`, and
the plan does not offer to repartition itself.

The number of slices open at once is decided twice. At planning, `slices_in_flight` divides the scan
memory budget over the partitions (section 12). At execution, `reserve_for_slices` asks the memory
pool for the estimated bytes and lowers the number to what the pool grants, but never below one, so
a scan under memory pressure gets slower and does not fail. The reservation lives as long as the
stream. `planned_slices` plans one slice at a time when any log size is unknown, as
`slices_in_flight` does, because counting an unknown size as zero would understate the reservation.

The same number caps the slices being opened and the slices being read. The output is unordered, and
a query that needs an order gets it from a sort.

A projection can be pushed into the scan with one Variant path, unless the whole Variant column is
selected too, since the scan returns the column in one of the two forms
(`try_swapping_with_projection`). `with_fetch` starts new metrics, so that the copy does not add to
the original's.

### 16.11 DataFusion: string types

The provider declares top-level string and binary columns as view types when
`schema_force_view_types` is on, as DataFusion does for its own Parquet tables. The slice reader
returns the storage types, so `cast_batch_to_schema` (`crates/datafusion/src/hudi_exec.rs`) casts
those columns by position. Before a cast it checks the number of columns and the names of the ones
it casts, because a cast would hide columns in the wrong place.

Gotcha: a provider built without a session cannot see the session's setting and takes it only from
its own options.

## 17. Module map

One row for each module of the read path, sorted by path. The last column names the sections that
explain the module: "none" marks a module with no reasoning of its own in this document, and "tests"
marks code that is built only for tests. Modules that only the write path uses, error types and
files that only list modules are left out.

### 17.1 `crates/core/src/`

| Module | What it holds | Section |
|---|---|---|
| `avro_to_arrow/schema.rs` | Avro schemas as Arrow schemas. | 13 |
| `cdc.rs` | `ChangelogBatch` and `CdcFileSplit`, the input and output of changelog reads. | 16 |
| `config/internal.rs` | Options of the crate itself, such as the resolved window of an incremental read. | 3 |
| `config/mod.rs` | `HudiConfigs`, with `try_get`, which reports a value that does not parse, and `get_or_default`, which does not. | 6 |
| `config/plan.rs` | `HudiPlanConfig`, the options of planning, such as the listing parallelism. | none |
| `config/properties.rs` | The codec of `hoodie.properties`, matching Java's `Properties`. | none |
| `config/read.rs` | `HudiReadConfig`, the read options with their scope, and `FileGroupReaderVersion`. | 6 |
| `config/read_options.rs` | `ReadOptions`, the options of one read. | 3 |
| `config/table.rs` | `HudiTableConfig`, the properties of a table, and the base file format. | 6 |
| `config/util.rs` | Helpers that split and parse option maps. | none |
| `expr/filter.rs` | `Filter`, and the row masks that filters evaluate to. | 5 |
| `expr/mod.rs` | `ExprOperator`, the operators of a filter. | none |
| `expr/variant.rs` | `VariantScan` and `VariantProjection`, typed reads of Variant paths. | 13 |
| `file_group/admission.rs` | How many slices a scan may open under a memory budget. | 12 |
| `file_group/base_file/hfile.rs` | HFile base files as Arrow batches. | 7 |
| `file_group/base_file/lance.rs` | Lance base files (feature `lance`). | 7 |
| `file_group/base_file/lance_object_store.rs` | The adapter between two versions of the `object_store` crate (feature `lance`). | 7 |
| `file_group/base_file/mod.rs` | `BaseFile` and its file name. | 7 |
| `file_group/base_file/parquet.rs` | The Parquet reader with its stack of byte readers. | 7 |
| `file_group/base_file/reader.rs` | The `BaseFileReader` trait, its options and the choice of format. | 7 |
| `file_group/builder.rs` | File groups built from commit metadata and from the metadata table's file listing. | 2, 3 |
| `file_group/file_slice.rs` | `FileSlice` and `FileSlicePaths`, the unit that one reader reads. | 2, 12 |
| `file_group/incremental.rs` | The instants that an incremental read selects. | 3 |
| `file_group/log_file/avro.rs` | `AvroBlockDecoder`, from Avro records without framing to Arrow. | 8, 13 |
| `file_group/log_file/content.rs` | `Decoder`, from a block's content to batches or records. | 7, 8 |
| `file_group/log_file/log_block.rs` | `LogBlock`, its header metadata and its deferred content. | 8 |
| `file_group/log_file/log_format.rs` | The format version and flags of the frame around a block. | 8 |
| `file_group/log_file/memory_bench.rs` | A measurement of the memory that reading a log file takes. | tests |
| `file_group/log_file/mod.rs` | `LogFile`, its file name, its order and whether it may be read. | 2, 8 |
| `file_group/log_file/reader.rs` | `LogFileReader`, the walk over the blocks of one file. | 8 |
| `file_group/log_file/scanner.rs` | `LogFileScanner`, several log files read whole. | 8 |
| `file_group/log_file/summary.rs` | The blocks of a log file, described without decoding the data. | 8 |
| `file_group/mod.rs` | `FileGroup`, its slices, and the placement of log files in them. | 2, 8 |
| `file_group/pushdown.rs` | Compiles filters into row group, page and row selection. | 7 |
| `file_group/reader.rs` | `FileGroupReader`, the public entry for one slice, and the choice between the reader versions. | 6 |
| `file_group/reader/changelog.rs` | Changelog reads of splits planned by the caller. | 16 |
| `file_group/reader/changelog/cdc.rs` | Change data capture splits, and changes inferred from a delta log. | 16 |
| `file_group/reader/changelog/tests.rs` | Tests of changelog reads. | tests |
| `file_group/reader_v2/adapter.rs` | The entry points through which `FileGroupReader` calls the version 2 reader. | 6 |
| `file_group/reader_v2/buffer/key_based.rs` | `KeyBasedFileGroupRecordBuffer`: the merge map filled from the log, the kernels that merge base batches against it, and the partial-update rules. | 9, 10, 11 |
| `file_group/reader_v2/buffer/loader.rs` | The choice of the record buffer, the log scan that fills it, and the log stream of a skip-merge read. | 6, 9 |
| `file_group/reader_v2/buffer/mod.rs` | The `HoodieFileGroupRecordBuffer` trait and `BufferType`. | 9 |
| `file_group/reader_v2/buffer/position_based.rs` | `PositionBasedFileGroupRecordBuffer`: the vectorized merge by row position, and the fallback to a merge by record key. | 9, 10 |
| `file_group/reader_v2/buffer/record_buffer.rs` | `FileGroupRecordBuffer`: the state that the buffers share, and the row-at-a-time iteration over base rows and log-only records. | 9, 12 |
| `file_group/reader_v2/buffer/record_positions.rs` | Decoding of the `RECORD_POSITIONS` header, and access to the row-position column of a base batch. | 9 |
| `file_group/reader_v2/buffer/row_extraction.rs` | Turning buffered records back into a batch, and reconciling a batch to the merge schema. | 9, 13 |
| `file_group/reader_v2/buffer/spillable_map.rs` | `SpillableRecordMap`: the merge map with its budget, eviction and hard cap, its RocksDB tier, and `SpillConfig`. | 12 |
| `file_group/reader_v2/buffered_record.rs` | `BufferedRecord`, the record in the merge map with its payload, and `OrderingValue` with its comparison rules. | 9, 10 |
| `file_group/reader_v2/buffered_record_converter.rs` | The `BufferedRecordConverter` trait, Java's counterpart by the same name, without an implementation. | 9 |
| `file_group/reader_v2/delete_context.rs` | `DeleteContext`, which says how a row is recognized as a delete, and the custom delete marker config. | 10 |
| `file_group/reader_v2/engine.rs` | `HoodieFileGroupReader`, which opens the base file, decides what may be pushed into it, runs the log scan and builds the merge stream. | 1, 3, 7, 9, 14 |
| `file_group/reader_v2/gaps.rs` | `Gap` and `report_for_read`, the warnings for reads that succeed but may differ from another reader. | 1 |
| `file_group/reader_v2/harness.rs` | Test support that runs one declarative case (fixture, read config, expected data) against `HoodieFileGroupReader`. | tests |
| `file_group/reader_v2/harness_tests.rs` | The end-to-end cases that run through the harness, on fixtures from `crates/test/data/`. | tests |
| `file_group/reader_v2/input_split.rs` | `InputSplit`: the base file, the sorted log files and the partition of one read. | 8 |
| `file_group/reader_v2/iterator_mode.rs` | `IteratorMode`, Java's three output forms, of which only Arrow batches (`EngineRecord`) are implemented. | none |
| `file_group/reader_v2/log_record_reader.rs` | The log scan: the header walk, the gates, the merge order, the fetch windows and the block decoder settings. | 8 |
| `file_group/reader_v2/memory_limit_tests.rs` | Tests of the spill budget and the hard cap as set through the reader config. | tests |
| `file_group/reader_v2/merge_cpu_bench.rs` | An ignored test that measures the CPU time of one merged chunk. | 14 |
| `file_group/reader_v2/merge_iterator.rs` | `FileGroupMergeStream`, which drives the merge a chunk at a time, and the statistics it collects. | 9, 14 |
| `file_group/reader_v2/merged_log_record_reader.rs` | The builder and timing around the log scan, and the scan statistics. | 8 |
| `file_group/reader_v2/metadata_merger.rs` | The merge rules of the metadata table, and the choice of a merger for a `CUSTOM` table. | 4 |
| `file_group/reader_v2/mod.rs` | The module list of reader version 2, and `MAX_INSTANT_TIME`. | 6 |
| `file_group/reader_v2/output_converter.rs` | `OutputConverter` and `ProjectionConverter`, which project merged chunks to the requested schema. | 13 |
| `file_group/reader_v2/profiling.rs` | `profile_once!` and `profile_add!`, the macros that time a stage. | 14 |
| `file_group/reader_v2/read_stats.rs` | `HoodieReadStats`, the counters and stage times of one read. | 14 |
| `file_group/reader_v2/reader_context.rs` | `ReaderContext`, the settings that the whole reader stack shares, with `CompletionGateInputs` and `MergeMode`. | 1, 2, 6 |
| `file_group/reader_v2/reader_parameters.rs` | `ReaderParameters`, the flags of one read and the columns of a changelog read. | 1, 8 |
| `file_group/reader_v2/record_context.rs` | `RecordContext`, which reads record keys and ordering values from Arrow batches and finds the deletes in them, and `OrderingAccessor`, which holds the list of ordering types. | 9, 10 |
| `file_group/reader_v2/record_merger.rs` | The `BufferedRecordMerger` trait, the commit-time and event-time mergers, the shared event-time comparison, and the factory. | 6, 10 |
| `file_group/reader_v2/resolver.rs` | Turns the configs into a `ReaderContext`: merge mode, base file format, log scan bounds and the split of the configs. | 6 |
| `file_group/reader_v2/row_serde.rs` | Arrow IPC encoding and decoding of spilled batches (feature `spill-rocksdb`). | 12 |
| `file_group/reader_v2/schema_handler.rs` | `FileGroupReaderSchemaHandler`, which builds the required schema of a read and holds the delete context and the custom merger. | 13 |
| `file_group/reader_v2/update_processor.rs` | `UpdateProcessor`, which counts each merged record and decides what is emitted, with the delete rows of a changelog read. | 14 |
| `file_group/record_batches.rs` | `RecordBatches`, the data and delete batches decoded from log blocks, which version 1 merges as a whole. | none |
| `hfile/block.rs` | The blocks and the block index of an HFile. | 15 |
| `hfile/block_type.rs` | The block types. | none |
| `hfile/compression.rs` | The compression codecs of blocks. | 15 |
| `hfile/key.rs` | Keys and key-value entries. | 15 |
| `hfile/proto.rs` | The protobuf messages of the trailer and the file info. | none |
| `hfile/reader.rs` | `HFileReader`, which reads a file whole or by range. | 15 |
| `hfile/record.rs` | Owned records. | 15 |
| `hfile/record_key.rs` | The metadata table's key field, filled from the HFile entry. | 8, 15 |
| `hfile/trailer.rs` | The trailer. | 15 |
| `index/record.rs` | Lookups in the record index. | 5 |
| `index/secondary.rs` | Lookups in the secondary indexes. | 5 |
| `keygen/mod.rs` | Which key generator a table uses, and its partition fields. | 9 |
| `keygen/record_key.rs` | The encoding of record keys, shared with the writer. | 9 |
| `keygen/timestamp_based.rs` | The timestamp-based key generator. | 5 |
| `merge/ordering.rs` | The largest ordering value per key, for the merge of version 1. | none |
| `merge/record_merger.rs` | `RecordMerger`, the whole-slice merge of version 1. | 6 |
| `metadata/clean.rs` | The content of a clean instant. | none |
| `metadata/commit.rs` | The content of a commit: its write statistics and its schema. | none |
| `metadata/compaction.rs` | The plan of a compaction. | 2 |
| `metadata/merger.rs` | `FilesPartitionMerger`, the merge of HFile records of the metadata table. | none |
| `metadata/meta_field.rs` | The names of the meta fields, and `Operation`. | none |
| `metadata/payload_merger.rs` | The rule that merges two payloads of the metadata table. | 4 |
| `metadata/replace_commit.rs` | The content of a replace commit and of its plan. | none |
| `metadata/rollback.rs` | Which commits a rollback or a restore undid. | 4 |
| `metadata/table/column_stats.rs` | Column ranges, and the values of column statistics as Arrow arrays. | 5 |
| `metadata/table/encode.rs` | The Avro encoding of metadata table records, and the decoders of index entries. | none |
| `metadata/table/hash.rs` | The keys of column statistics, hashed as in Java's `HashID`. | none |
| `metadata/table/mod.rs` | Reads of the metadata table: file listings, statistics and valid log blocks. | 2, 4 |
| `metadata/table/reader.rs` | `MetadataTableFileGroupReader`, which reads a slice of the metadata table from HFile records. | none |
| `metadata/table/records.rs` | The decoded records of the metadata table. | 4 |
| `metadata/table/routing.rs` | Which file group of a metadata partition holds a key. | 4 |
| `metadata/table/v2_reader.rs` | `MetadataTableV2Reader`, which reads the metadata table through the version 2 engine. | 4 |
| `record/mod.rs` | Record keys and ordering values as rows, for the merge of version 1. | none |
| `schema/avro_names.rs` | References to Avro types without a namespace. | 13 |
| `schema/avro_schema_utils.rs` | Comparison of schemas for a projection, and appending of fields. | none |
| `schema/avsc.rs` | Avro schemas copied from Java Hudi, which have to stay in step with it. | none |
| `schema/batch_evolution.rs` | Batches converted to the table's schema, and the timestamp repair. | 7, 13 |
| `schema/delete.rs` | The delete record schema and the ordering values of deletes. | 10, 13 |
| `schema/extended_promotion.rs` | Whether a log block needs a rewrite after decoding. | 13 |
| `schema/history.rs` | The schema history, checked for evolution that is not supported. | 13 |
| `schema/mod.rs` | Adding the meta fields to a schema. | none |
| `schema/parquet_list_norm.rs` | The rewrite of two-level lists in Parquet footers. | 7 |
| `schema/resolver.rs` | The table's schema from commit metadata, base files or the create schema. | 13 |
| `schema/variant.rs` | Variant columns, shredded and not. | 13 |
| `statistics/estimator.rs` | Estimated sizes and row counts. | 5 |
| `statistics/mod.rs` | Column statistics of row groups and files, and when their bounds can be trusted. | 5 |
| `statistics/variant.rs` | Row group bounds of Variant paths. | 5 |
| `storage/counting.rs` | An object store that counts requests. | tests |
| `storage/fault.rs` | Object stores that fail or change chosen requests. | tests |
| `storage/file_metadata.rs` | The name and size of a file. | none |
| `storage/mod.rs` | `Storage` over an object store, `ReadVolume`, and the selector types that a base file read takes. | 7, 14, 15 |
| `storage/reader.rs` | `StorageReader` with its window, and `LogBlockFetcher`. | 15 |
| `storage/recording.rs` | An object store that records when requests start and end. | tests |
| `storage/util.rs` | Path and URL helpers. | 15 |
| `table/builder.rs` | `TableBuilder`, which resolves the options of a table and opens it. | 6 |
| `table/file_pruner.rs` | Pruning of files by column statistics. | 5 |
| `table/fs_view.rs` | `FileSystemView`, the file slices of a read after pruning. | 4, 5 |
| `table/history.rs` | The table's versions, as `Table::get_history` lists them. | 3 |
| `table/listing.rs` | `FileLister`, the listing of partitions and files from storage. | 2, 4 |
| `table/mod.rs` | `Table`: the resolution of read options, the planning of slices, and the eager and streaming reads. | 2, 3, 4, 5, 14 |
| `table/partition.rs` | Pruning of partitions, and partition paths. | 5 |
| `table/validation.rs` | The checks on the properties of a table when it is opened. | none |
| `timeline/builder.rs` | `TimelineBuilder`, which loads a timeline. | none |
| `timeline/completion_time.rs` | `CompletionTimeView`, and with it `is_committed`. | 2 |
| `timeline/instant.rs` | `Instant`, its file names and its order. | 2 |
| `timeline/loader.rs` | Loading of the active and the archived timeline, for both layouts. | 2 |
| `timeline/log_placement.rs` | Placing the log files of archived delta commits in slices. | 2 |
| `timeline/lsm_tree.rs` | The archived history of timeline layout 2. | 2, 3 |
| `timeline/mod.rs` | `Timeline`, with its completed and pending instants and its boundaries. | 2 |
| `timeline/selector.rs` | `InstantRange` and the selection of instants. | 3 |
| `timeline/util.rs` | The formats of instant times and timestamps. | none |
| `timeline/view.rs` | `TimelineView`, what planning slices needs from the timeline. | 2 |
| `util/arrow.rs` | Helpers for Arrow data, such as nested columns. | 13 |
| `util/collection.rs` | Helpers for collections. | none |
| `util/concurrency.rs` | Bounded and spawned work. | 15 |
| `util/path.rs` | Whether a path is that of a metadata table. | none |

### 17.2 `crates/datafusion/src/`

| Module | What it holds | Section |
|---|---|---|
| `footer_cache.rs` | Parquet footers in the session's metadata cache. | 16 |
| `hudi_exec.rs` | `HudiScanExec`, the scan that runs Hudi's own reader. | 16 |
| `lib.rs` | `HudiDataSource`, the choice of scan, and the caches of slices and statistics. | 16 |
| `util/expr.rs` | DataFusion expressions as Hudi filters. | 16 |
| `variant.rs` | Variant paths in SQL and their predicates. | 16 |
