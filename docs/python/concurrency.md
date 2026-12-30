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

# Concurrency: writers, readers, threads and processes

## One writer per table

hudi-rs supports one writer per table at a time. Writers in separate processes or on separate
machines, including Spark jobs writing the same table, are not coordinated, and running them at
the same time is not supported. By default nothing detects it:

- When two processes write at once, both writes can report success although the rows of one are
  lost.
- A write rolls back every pending write it finds from another process, also one still running
  there, whose commit then usually raises `HudiWriteConflictError`. If that commit was already
  finishing, it can report success and still lose its rows, because the rollback deletes its files.
  A Spark or Flink writer that sees a running hudi-rs write does the same.

Writes that overlap in one process are detected on a table of version 8 or later: through separate
handles on the same path, at least one of them raises `HudiWriteConflictError`.

Run the writes of one table from one process, one after another. Hudi's Spark writer has the same
default.

### Detect a second writer

If a second hudi-rs process might write to the table by mistake, set
`hoodie.clean.failed.writes.policy` to `LAZY` in the options of every `HudiTable` that writes, in
every process:

```python
import tempfile

from hudi import HudiTable

uri = tempfile.mkdtemp() + "/trips"
HudiTable.create(uri, record_key="id")  # or use a table that exists already

table = HudiTable(uri, {"hoodie.clean.failed.writes.policy": "LAZY"})
```

The setting is not saved with the table. `HudiTable.create` accepts it in `hudi_options`, but it then
applies only to the table object that `create` returns, so pass it each time you open the table to
write.

**Do not add it to `.hoodie/hoodie.properties` of a table that Spark also writes.** Spark reads it
from there and then uses `LAZY` too. Spark under `LAZY` does not stop for a hudi-rs write
that is running, so both can report success while the rows of one are lost. With its default
setting, Spark rolls the hudi-rs write back, and that write usually fails with an error.

On a table of version 8 or later, a handle with this setting behaves as follows:

- A write that finds another write still running raises `HudiWriteConflictError`. When two writes
  overlap, both can fail.
- Each write keeps a heartbeat, a file under `.hoodie/.heartbeat`, and refreshes it while it runs.
  A pending write whose heartbeat is missing, or older than 10 minutes by default, is rolled back as
  failed. That includes a write still running in a hudi-rs process that did not set `LAZY`, in Spark
  with its default settings or in hudi-rs before 0.8.0, since those keep no heartbeat.
- Each write waits for a few more storage requests: on S3, one to store the heartbeat and one to
  list the timeline again.

The setting also has an older key, `hoodie.cleaner.policy.failed.writes`, and the current key above
wins when both are set. If the table stores one value and you pass another, opening it therefore
depends on the keys:

- Both use the same key, current or older: any difference, except in upper and lower case, raises an
  error that names both values.
- The table stores the current key and you pass the older one: opening raises that error only when
  one of the two values is `LAZY`. Otherwise the table opens, since every other value leaves the
  detection off.
- The table stores the older key and you pass the current one: the table opens and your value is
  used.

This is rare: a table stores the setting only when someone added it to the table's properties, or
passed it to `HudiTable.create` in hudi-rs 0.7.0 or earlier.

Check the spelling: any value other than `LAZY`, in either case, leaves the detection off without an
error. hudi-rs logs a warning for a value it does not know, but Python and C++ do not show it today.

This makes hudi-rs refuse to write beside a writer that keeps a heartbeat. It does not make Spark
refuse, and it does not let two processes write at once.

## Compaction beside writes

Compaction can run beside writes. Within one process,
[background compaction](maintenance.md#compact-automatically) runs while the handle that started it
keeps writing, one write at a time.

Compacting from a different process than the one that writes is not supported yet. It needs a lock
that works across processes, which hudi-rs does not have yet
([#1294](https://github.com/apache/hudi-rs/issues/1294)). Java Hudi needs such a lock for the same
setup too. Without the lock:

- An upsert that completes while the other process plans the compaction can be missing from the
  plan. The update can then disappear from reads, although both calls report success. A commit from
  either process can also compact the metadata table, which can lose track of an upsert's files in
  the same way.
- When two processes compact one table at once, the later one can delete files that the earlier one
  then commits, and reads of the table can fail.

To compact from a separate job, run it when no other process writes to or compacts the table. If the
job can run longer than its interval, make the next run wait for it to finish.

## Several handles or tables

Within one process, writes through any number of `HudiTable` handles of the same table are
serialized for their short commit steps only; that does not make concurrent writes safe
either, so keep to one write at a time per table there as well.

Writing to different tables concurrently is safe, from separate processes or from one process.
Each table mints its instant times in its own `hoodie.table.timeline.timezone`, whatever zone
the other tables written in the same process use.

## Readers alongside the writer

Reads are safe while a write runs, from any process. A read is pinned to the latest commit its
handle knows, and a commit becomes visible only once it completes, so a reader never sees a
partial write. A handle knows the commits that existed when it was opened, plus its own writes;
open a new handle to see later commits.

## Threads

A `HudiTable` must not be used from two threads while one of them writes: the write takes the
handle exclusively, and a call from another thread raises `RuntimeError` (`Already mutably
borrowed` for a read, `Already borrowed` for a write). Give each thread its own handle. Reads
and writes release the GIL while they run, so threads reading different handles run in parallel.

## Processes

`HudiTable`, `HudiReadOptions` and the other hudi objects cannot be pickled, so pass the table
URI to worker processes and open the table in each worker.

Start workers with the `spawn` or `forkserver` start method. A worker created with `fork`
after the parent has read or written a table hangs on its first hudi call, because the child
gets a copy of the binding's async runtime without the worker threads that run it. `fork` is the
default start method on Linux before Python 3.14, so set the method explicitly:

<!-- docs-test: script -->
```python
import multiprocessing as mp
import tempfile

import pyarrow as pa
from hudi import HudiReadOptions, HudiTable


def count_rows(args):
    base_uri, city = args
    table = HudiTable(base_uri)  # each worker opens its own handle
    batches = table.read(HudiReadOptions(filters=[("city", "=", city)]))
    return city, sum(b.num_rows for b in batches)


if __name__ == "__main__":
    base_uri = f"{tempfile.mkdtemp()}/trips"
    table = HudiTable.create(base_uri, record_key="uuid", partition_by="city")
    table.append(pa.table({"uuid": ["a", "b", "c"], "city": ["sf", "sf", "nyc"]}))
    print(len(table.read()))  # the parent has used hudi before starting workers

    with mp.get_context("spawn").Pool(2) as pool:
        print(sorted(pool.map(count_rows, [(base_uri, "sf"), (base_uri, "nyc")])))
```

```text
2
[('nyc', 1), ('sf', 2)]
```
