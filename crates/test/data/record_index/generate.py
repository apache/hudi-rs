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
"""Writes the merge-on-read table whose record index lacks a key.

usage: python generate.py <hudi-spark3.5-bundle jar> <new directory>
"""

import os
import subprocess
import sys

from pyspark.sql import SparkSession

jar, out = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
name = "mor_missing_key"

spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.jars", jar)
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)


def write(rows, operation="upsert"):
    (
        spark.createDataFrame(rows, "id string, v string, ts bigint, p string")
        .coalesce(1)
        .write.format("hudi")
        .option("hoodie.table.name", name)
        .option("hoodie.datasource.write.table.type", "MERGE_ON_READ")
        .option("hoodie.datasource.write.recordkey.field", "id")
        .option("hoodie.datasource.write.precombine.field", "ts")
        .option("hoodie.datasource.write.partitionpath.field", "p")
        .option("hoodie.datasource.write.operation", operation)
        .option("hoodie.index.type", "SIMPLE")
        .option("hoodie.metadata.global.record.level.index.enable", "true")
        .option("hoodie.metadata.global.record.level.index.min.filegroup.count", "1")
        .option("hoodie.metadata.index.column.stats.enable", "false")
        .option("hoodie.metadata.index.partition.stats.enable", "false")
        .option("hoodie.compact.inline", "false")
        .mode("append")
        .save(f"{out}/{name}")
    )


write([("k1", "a", 1, "x"), ("k2", "b", 1, "x")])
write([("k1", "a", 1, "y"), ("k3", "c", 1, "y")])
write([("k1", "a", 2, "x"), ("k1", "a", 2, "y")], operation="delete")
# The base files still have `k1`, so the simple index tags the rows as updates,
# and their key is not added to the record index again.
write([("k1", "again", 3, "x"), ("k1", "again", 3, "y")])
spark.stop()

for root, _, files in os.walk(f"{out}/{name}"):
    for file in files:
        if file.endswith(".crc"):
            os.remove(os.path.join(root, file))
subprocess.run(["zip", "-qrX", f"{out}/{name}.zip", name], cwd=out, check=True)
