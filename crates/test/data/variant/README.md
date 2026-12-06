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

# Hudi Variant fixtures

Four ZIPs come from [Apache Hudi’s Variant fixtures (Apache-2.0)](https://github.com/apache/hudi/tree/d1ec4d3b043d19487b6b8a2ab4bb44665863bc5a/hudi-common/src/test/resources/variant_backward_compat).
`variant_cow`, `variant_mor_avro` and `variant_mor_spark` cover v9 table reads with different Variant child orders.
For the v10 `variant_shredded_mixed_cow` fixture, tests read the Parquet files directly to check mixed shredded and unshredded values.

[generate.py](generate.py) reproduces the four v9 COW/MOR tables below. Its inputs supply the expected values for top-level, struct and array Variant reads.

| ZIPs | Producer | Layout |
| --- | --- | --- |
| `variant_multi_{cow,mor}.zip` | Hudi 1.2.1 / Spark 4.0 | Unshredded |
| `variant_shredded_{cow,mor}.zip` | Hudi 1.3.0-SNAPSHOT (`fa803594`) / Spark 4.2 | Every base file shreds `v` and `s.nv` |
