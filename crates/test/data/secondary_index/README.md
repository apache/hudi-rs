<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.

-->

# Secondary index fixtures

Tables that Spark wrote with secondary indexes, for the reads that skip files
through them. [generate.py](generate.py) writes them:

```sh
pip install pyspark==3.5.8
python generate.py hudi-spark3.5-bundle_2.12-1.2.1.jar <new directory> cow mor mor_two_indexes cow_rebuilt cow_rebuilt_async no_meta_fields
python generate.py hudi-spark3.5-bundle_2.12-1.0.2.jar <new directory> v8_cow
```

| ZIP | Hudi | Table version | Indexed columns |
| --- | --- | --- | --- |
| `cow` | 1.2.1 | 9 | `city`, `note` |
| `mor` | 1.2.1 | 9 | `city` |
| `mor_two_indexes` | 1.2.1 | 9 | `city`, `note` |
| `v8_cow` | 1.0.2 | 8 | `city`, `note` |
| `cow_rebuilt` | 1.2.1 | 9 | `city` |
| `cow_rebuilt_async` | 1.2.1 | 9 | `city` |
| `no_meta_fields` | 1.2.1 | 9 | none |

`cow`, `mor`, `mor_two_indexes`, and `v8_cow` have four file groups and the same
history: three inserts, `create index`, then an update of `b1`'s city, a delete
of `c1`, an insert of `d0` and an update of `a1`'s note. The metadata table is
compacted during it, so the entries are in both HFiles and log files.

`no_meta_fields` is a copy-on-write table written with
`hoodie.populate.meta.fields=false` and an enabled record index. It retains
the initial inserts without subsequent updates or deletes, to test fallback
behaviour when the record index has no entries.

The index on `note` in `mor_two_indexes` lacks the update of `a1`: Hudi 1.2.1 does
not see the change when it updates the second index of a merge-on-read table.

`cow_rebuilt` has the three inserts, `create index` and the update of `b1`'s city;
then the index is dropped and created again.

`cow_rebuilt_async` also has the delete of `c1`, and then both the record index
and the index are dropped and created again with `hoodie.metadata.index.async`.
