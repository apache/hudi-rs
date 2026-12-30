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
# Legacy payload fixtures

Merge-on-read tables of versions 6 and 8 written with three payload classes that Hudi maps to a
standard merge mode on version 9, written by [generate.scala](generate.scala) with Spark 3.5.9 and
the `hudi-spark3.5-bundle_2.12` 1.1.1 jar (`hoodie.write.table.version` 6 or 8, no auto upgrade).

Each table starts with an insert of (`a`, 1, 1) and (`b`, 1, 2), as (`id`, `ts`, `n`), with `Op` set
to `I`, and orders by `ts`. Each upsert below is one commit, so the table has two log files.

| Tables | Payload | Upserts | Spark reads |
| --- | --- | --- | --- |
| `partial_update_v6`, `partial_update_v8` | `PartialUpdateAvroPayload` | (`a`, 2, null), then (`b`, 0, 9) | (`a`, 2, 1), (`b`, 1, 2) |
| `overwrite_non_defaults_v6`, `overwrite_non_defaults_v8` | `OverwriteNonDefaultsWithLatestAvroPayload` | (`a`, 0, null), then (`b`, 2, 20) | (`a`, 0, 1), (`b`, 2, 20) |
| `aws_dms_v6`, `aws_dms_v8` | `AWSDmsAvroPayload` | (`a`, 0, 10), then (`b`, 2, 2) with `Op` = `D` | (`a`, 0, 10) |

A null in a partial update keeps the stored value. `PartialUpdateAvroPayload` orders by event time,
so `b`'s older update loses; the other two order by commit time, so `a`'s older update wins.

Reader version 2 does not serve two of the payloads on these versions yet, and their tables check
that the read is still refused:

- `PartialUpdateAvroPayload`: before version 9 it applies a delete in the order the records were
  written, whatever its ordering value.
- `OverwriteNonDefaultsWithLatestAvroPayload`: a null does not yet keep the stored value when log
  records have fewer columns than the table (#1577).
