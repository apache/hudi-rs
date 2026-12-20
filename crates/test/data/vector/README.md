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

# Hudi VECTOR fixtures

`vector_cow.zip` and `vector_mor.zip` come from [Apache Hudi's cross-engine VECTOR fixtures (Apache-2.0)](https://github.com/apache/hudi/tree/6bd2ace52ad0caea656831c589e9ca2b3d8e7eb4/hudi-common/src/test/resources/vector_cross_engine_validation).
They are v9 tables written by Hudi on Spark 3.5 with columns `embedding1 VECTOR(128)`, `embedding2 VECTOR(128, DOUBLE)` and `embedding3 VECTOR(128, INT8)`; every element of a row's vectors is `0.1`, `0.2` and `3`, as Hudi's `ITTestVectorCrossEngineCompatibility` asserts.

[generate.py](generate.py) writes the `vector_gen_*` tables with Hudi 1.3.0-SNAPSHOT (`fa803594`) on Spark 4.0. Each holds `VECTOR(4)`, `VECTOR(3, DOUBLE)` and `VECTOR(5, INT8)` columns with distinct element values, null vectors, an upsert and a delete; its inputs supply the expected values.

| ZIP | Table type | Log blocks |
| --- | --- | --- |
| `vector_gen_cow.zip` | COW | none |
| `vector_gen_mor_avro.zip` | MOR | Avro |
| `vector_gen_mor_parquet.zip` | MOR | Parquet |
