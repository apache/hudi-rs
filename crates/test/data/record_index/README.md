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

# Record index fixture

`mor_missing_key` is a merge-on-read table that Spark wrote with Hudi 1.2.1, whose record
index lacks the key of two stored rows ([apache/hudi#21448](https://github.com/apache/hudi/issues/21448)).
[generate.py](generate.py) writes it:

```sh
pip install pyspark==3.5.8
python generate.py hudi-spark3.5-bundle_2.12-1.2.1.jar <new directory>
```

It inserts `k1` and `k2` in partition `x`, and `k1` and `k3` in partition `y`. Then it deletes
`k1` in both partitions and inserts it again in both. Those two rows are in log files, and the
record index has only `k2` and `k3`.
