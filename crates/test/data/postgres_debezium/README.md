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
# Postgres Debezium fixtures

Version 9 merge-on-read tables with `PostgresDebeziumAvroPayload`, written by
[generate.scala](generate.scala) with Spark 3.5.9 and the `hudi-spark3.5-bundle_2.12` 1.1.1 jar.

Debezium sends `__debezium_unavailable_value` for a large (TOAST) column that an update did not
change, so the stored value is kept. Each table starts with an insert of (`a`, 1, `x`) and
(`b`, 2, `y`), as (`id`, `n`, `big`). Each upsert below is one commit.

| Table | Upserts | Spark reads |
| --- | --- | --- |
| `postgres_debezium_mor` | (`b`, 20, placeholder) | (`a`, 1, `x`), (`b`, 20, `y`) |
| `postgres_debezium_two_updates` | (`b`, 20, `y2`), then (`b`, 30, placeholder) | (`a`, 1, `x`), (`b`, 30, `y2`) |
| `postgres_debezium_added_column` | (`b`, 20, placeholder), then (`a`, 10, `x2`) with a new column `extra` | (`a`, 10, `x2`), (`b`, 20, `y`) |
