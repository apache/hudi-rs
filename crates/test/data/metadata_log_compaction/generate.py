# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Writes `cow`, a table whose metadata table Spark log-compacted.

usage: python generate.py <hudi-spark3.5-bundle jar> <new directory>
"""

import os
import sys

from pyspark.sql import SparkSession

jar, out = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])

spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.jars", jar)
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)
options = {
    "hoodie.table.name": "metadata_log_compaction",
    "hoodie.datasource.write.recordkey.field": "id",
    "hoodie.datasource.write.precombine.field": "ts",
    "hoodie.datasource.write.partitionpath.field": "p",
    "hoodie.index.type": "RECORD_INDEX",
    "hoodie.record.index.update.partition.path": "true",
    "hoodie.metadata.record.index.enable": "true",
    "hoodie.metadata.record.index.min.filegroup.count": "1",
    "hoodie.metadata.record.index.max.filegroup.count": "1",
    "hoodie.metadata.index.column.stats.enable": "true",
    "hoodie.metadata.log.compaction.enable": "true",
    "hoodie.metadata.log.compaction.blocks.threshold": "3",
    "hoodie.parquet.small.file.limit": "0",
}
# The third write log-compacts the metadata table before it adds its own entries,
# so the compacted blocks have a later instant than the move of `b` to `y`. The
# fourth write does so again before it moves `c`.
for i, rows in enumerate(
    [
        "('a', 1, 1, 'x'), ('b', 1, 2, 'x'), ('c', 1, 3, 'x'), ('d', 1, null, 'x')",
        "('e', 2, 4, 'x')",
        "('b', 3, 5, 'y')",
        "('c', 4, 6, 'y')",
    ]
):
    (
        spark.sql(
            f"select id, cast(ts as bigint) ts, cast(v as bigint) v, p from values {rows} t(id, ts, v, p)"
        )
        .write.format("hudi")
        .options(**options)
        .mode("overwrite" if i == 0 else "append")
        .save(f"{out}/cow")
    )
