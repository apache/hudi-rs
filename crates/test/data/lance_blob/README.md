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
# Hudi tables with Lance base files

[generate.py](generate.py) writes the `lance_blob_vec_cow` table with Spark 4.1, the Hudi 1.2.1 Spark 4.1 bundle and
Lance 4.0.0 (`--packages org.lance:lance-core:4.0.0,org.lance:lance-spark-4.1_2.13:0.4.0`), run with the output
directory `/tmp/hudi-lance-fixtures` and `cow`; `lance_blob_vec_cow.zip` is that table directory zipped without
`*.crc`, with the host comment lines dropped from `hoodie.properties`. The base files are Lance 2.0 files, which store
no struct nulls.

The table has a BLOB column `payload` and a `VECTOR(8)` column `emb`. Rows `k1`, `k2`, `k5` and `k6` are inline
blobs (5, 0, 2048 and 300 bytes), whose null `reference` comes back from the file as a struct of nulls; `k3`, `k4`
and `k7` are out-of-line references to `/tmp/hudi-lance-fixtures/lance_blob_vec_cow/.hoodie_blobs/container.bin`.
