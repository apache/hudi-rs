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
# Postgres Debezium fixture

`postgres_debezium_mor.zip` is a version 9 merge-on-read table with `PostgresDebeziumAvroPayload`,
written by [generate.scala](generate.scala) with Spark 3.5.9 and the `hudi-spark3.5-bundle_2.12`
1.1.1 jar.

| Commit | Operation | Rows (`id`, `n`, `big`) |
| --- | --- | --- |
| 1 | insert | (`a`, 1, `x`), (`b`, 2, `y`) |
| 2 | upsert | (`b`, 20, `__debezium_unavailable_value`) |

Debezium sends `__debezium_unavailable_value` for a large (TOAST) column that an update did not
change, so the stored value is kept. Spark reads the table as (`a`, 1, `x`) and (`b`, 20, `y`).
