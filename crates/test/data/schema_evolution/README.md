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
# Schema-on-write evolution fixtures

`int_to_string_cow.zip` is a version 9 copy-on-write table written by [generate.scala](generate.scala)
with Spark 3.5.5 and the `hudi-spark3.5-bundle_2.12` 1.2.1 jar, with the metadata table's
`column_stats` partition indexing `v`.

| Commit | File group | `v` type | Rows (`id`: `v`) |
| --- | --- | --- | --- |
| 1 | first | `int` | `k1`: 9, `k2`: 50, `k3`: 100 |
| 2 | second | `string` | `k4`: "7" |

Java's default write widens `v` from `int` to `string` at the second commit, and the first file
group keeps its `int` column stats (min 9, max 100). A snapshot reads `v` as the strings
"9", "50", "100" and "7".
