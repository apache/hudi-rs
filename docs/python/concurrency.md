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
the same time is not supported: each write rolls back every pending write it finds as failed,
including one that is still running in another process. Run the writes of one table from one
process, one after another.

Within one process, writes through any number of `HudiTable` handles of the same table are
serialized for their short commit steps only; that does not make concurrent writes safe
either, so keep to one write at a time per table there as well.

Writing to different tables concurrently is safe from separate processes, or from one process
for tables that share a `hoodie.table.timeline.timezone`. Each write and each table creation
sets the zone instant times are minted in for the whole process, so a write to a `LOCAL` table
can make a concurrent write in the same process to a `UTC` table mint its instant times in
local time.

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
