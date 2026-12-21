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
# Hudi BLOB fixtures

[generate.py](generate.py) writes these tables with Spark 4.0 and a Hudi 1.3.0-SNAPSHOT bundle. Its inputs are the expected values in `crates/core/tests/blob_read_tests.rs`.

| ZIP | Table | Log blocks |
| --- | --- | --- |
| `blob_cow.zip` | COW, one insert | none |
| `blob_mor_avro.zip` | MOR, insert then upsert and delete | Avro |
| `blob_mor_parquet.zip` | MOR, insert then upsert and delete | Parquet |

Each table has a top-level BLOB `payload` and a BLOB `attachment.thumb` inside a struct, mixing inline rows, null rows, a whole-file reference and ranges of a shared container file. Out-of-line references are relative to the table base path, under `.hoodie_blobs/`.
