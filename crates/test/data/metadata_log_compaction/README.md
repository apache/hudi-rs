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

# Metadata table log compaction fixture

`cow.zip` is a table of version 9 whose metadata table Spark log-compacted twice
(`hoodie.metadata.log.compaction.enable`). [generate.py](generate.py) writes it:

```sh
pip install pyspark==3.5.5
python generate.py hudi-spark3.5-bundle_2.12-1.1.1.jar <new directory>
```

| Write | Rows |
| --- | --- |
| 1 | `a`, `b`, `c` and `d` in partition `x`; `v` of `d` is null |
| 2 | `e` in `x` |
| 3 | `b` moves to `y` |
| 4 | `c` moves to `y` |

Spark log-compacts the metadata table inside writes 3 and 4, before they add their
own entries. The compacted blocks so have a later instant than the entries of the
write, but older content. The second log compaction covers the first.
