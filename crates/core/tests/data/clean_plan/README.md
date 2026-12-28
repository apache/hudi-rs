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

# `clean_plan`

Clean plans Java scheduled, for checking `write::clean` against. One zip per
table version (6, 8, 9) and type (`cow`, `mor`), each holding:

- `table/`: the table before the clean, partitioned by `p` into `a`, `b` and
  `c`, with the metadata table off. Its timeline has inserts, upserts that
  rewrite file groups, a completed clean (so the planned one scans
  incrementally), an `insert_overwrite` of `b` and a `delete_partition` of `c`
  (replaced file groups, and a partition left empty), and on merge-on-read
  inline compactions every two delta commits and a pending compaction. The
  first commits are minted 12 hours behind the rest, so that
  `KEEP_LATEST_BY_HOURS` splits the timeline.
- `<POLICY>.clean.requested`: the `HoodieCleanerPlan` Java wrote when asked to
  schedule a clean of a copy of `table/` with `hoodie.clean.policy=<POLICY>`
  and `hoodie.clean.commits.retained=2`, `hoodie.clean.fileversions.retained=1`
  or `hoodie.clean.hours.retained=4`.
- `<POLICY>.instant`: the clean's instant time. Java plans a moment after
  minting it, so the test plans as of it.

`generate.scala` writes one case: run it in `spark-shell` (Spark 3.5) with a
`hudi-spark3.5-bundle_2.12` jar, `OUT` set to an output directory and `CASE`
to the case (`v6_cow`, ..., `v9_mor`), one JVM per case, then zip
`$OUT/$CASE` without `.crc` files or `work_*` directories. The checked-in
zips came from Spark 3.5.5 and a bundle built from apache/hudi master at
`60f77e9`, whose clean planning (`CleanPlanner`, `CleanPlanActionExecutor`,
`CleanerUtils`) is unchanged on master since.
