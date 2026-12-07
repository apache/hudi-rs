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
