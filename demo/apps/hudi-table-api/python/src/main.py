#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.

import pyarrow as pa

from hudi import HudiTableBuilder

V6_COLUMNS = [
    "_hoodie_commit_time",
    "_hoodie_commit_seqno",
    "_hoodie_record_key",
    "_hoodie_partition_path",
    "_hoodie_file_name",
    "id",
    "name",
    "isActive",
    "intField",
    "longField",
    "floatField",
    "doubleField",
    "decimalField",
    "dateField",
    "timestampField",
    "binaryField",
    "arrayField",
    "mapField",
    "structField",
    "byteField",
    "shortField",
]

V9_LANCE_COLUMNS = [
    "_hoodie_commit_time",
    "_hoodie_commit_seqno",
    "_hoodie_record_key",
    "_hoodie_partition_path",
    "_hoodie_file_name",
    "id",
    "name",
    "category",
    "score",
    "tags",
    "updated_at",
]

for url, expected_columns, expected_rows in [
    ("s3://hudi-demo/cow/v6_complexkeygen_hivestyle", V6_COLUMNS, 4),
    ("s3://hudi-demo/mor/parquet/v6_complexkeygen_hivestyle", V6_COLUMNS, 4),
    ("s3://hudi-demo/cow/v9_lance_nonpartitioned", V9_LANCE_COLUMNS, 9),
    ("s3a://hudi-demo/cow/v9_lance_nonpartitioned", V9_LANCE_COLUMNS, 9),
]:
    hudi_table = HudiTableBuilder.from_base_uri(url).build()
    batches = hudi_table.read()

    arrow_table = pa.Table.from_batches(batches)
    assert arrow_table.schema.names == expected_columns, f"unexpected schema for {url}"
    assert arrow_table.num_rows == expected_rows, f"unexpected row count for {url}"

print("Table API (Python): read snapshot successfully!")
