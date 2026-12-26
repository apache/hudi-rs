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
"""Writes the tables of this directory; see README.md.

usage: python generate.py <hudi-spark3.5-bundle jar> <new directory> <table>...
"""

import os
import subprocess
import sys

from pyspark.sql import SparkSession

jar, out = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])

# Name of each table: its type and its indexed columns, in order of creation.
TABLES = {
    "cow": ("cow", ["city", "note"]),
    "no_meta_fields": ("cow", []),
    "mor": ("mor", ["city"]),
    "mor_two_indexes": ("mor", ["city", "note"]),
    "v8_cow": ("cow", ["city", "note"]),
    "cow_rebuilt": ("cow", ["city"]),
    "cow_rebuilt_async": ("cow", ["city"]),
}

# One file each, in the partition of the first element. The cities `!` and `~`
# give every file the same range, so that column statistics skip none of them.
FILES = {
    "a": ("x", [("rare", "n1"), ("x$y", "n2"), ("z\\w", "n3"), (None, "n4")]),
    "b": ("x", [("old", "n1"), ("shared", "n2"), ("", "n3"), ("Z\u00fcrich", "n4")]),
    "c": ("y", [("gone", "n1"), ("shared", "n2"), ("ol", "n3"), ("nul\0l", "n4")]),
}

spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.jars", jar)
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
    .config(
        "spark.sql.extensions",
        "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
    )
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)

for conf in (
    "hoodie.write.lock.provider=org.apache.hudi.client.transaction.lock.InProcessLockProvider",
    "hoodie.write.concurrency.mode=optimistic_concurrency_control",
    "hoodie.metadata.index.secondary.enable=true",
    # For the session, not only for the tables: `create index` does not read the
    # properties of the table, and an index built while the two disagree is empty.
    "hoodie.metadata.index.column.stats.enable=false",
    "hoodie.metadata.index.partition.stats.enable=false",
):
    spark.sql(f"set {conf}")

for name in sys.argv[3:]:
    kind, indexed = TABLES[name]
    table, path = f"secondary_index_{name}", f"{out}/{name}"
    meta_fields = "false" if name == "no_meta_fields" else "true"

    spark.sql(
        f"""create table {table} (id string, city string, note string, ts bigint, p string)
        using hudi partitioned by (p) location '{path}'
        tblproperties (type = '{kind}', primaryKey = 'id', preCombineField = 'ts',
        'hoodie.metadata.enable' = 'true',
        'hoodie.metadata.record.index.enable' = 'true',
        'hoodie.metadata.global.record.level.index.enable' = 'true',
        'hoodie.populate.meta.fields' = '{meta_fields}',
        'hoodie.table.timeline.timezone' = 'UTC',
        'hoodie.metadata.compact.max.delta.commits' = '3',
        'hoodie.parquet.small.file.limit' = '0',
        'hoodie.compact.inline' = 'false')"""
    )

    for file, (partition, rows) in FILES.items():
        rows = [("!", "!"), *rows, ("~", "~")]
        spark.createDataFrame(
            [
                (f"{file}{i}", city, note, 1, partition)
                for i, (city, note) in enumerate(rows)
            ],
            "id string, city string, note string, ts bigint, p string",
        ).coalesce(1).createOrReplaceTempView("batch")
        spark.sql(f"insert into {table} select * from batch")

    for column in indexed:
        spark.sql(f"create index idx_{column} on {table} ({column})")

    # Keep this fixture as Spark's initial write with meta fields disabled.
    # Subsequent updates/deletes could themselves depend on the unavailable
    # Record Index, which is the behaviour this fixture is intended to test.
    if name != "no_meta_fields":
        spark.sql(f"update {table} set city = 'new', ts = 2 where id = 'b1'")

        if name == "cow_rebuilt":
            spark.sql(f"drop index idx_city on {table}")
            spark.sql(f"create index idx_city on {table} (city)")
        elif name == "cow_rebuilt_async":
            spark.sql(f"delete from {table} where id = 'c1'")
            spark.sql("set hoodie.metadata.index.async=true")
            for index, column in (("record_index", "id"), ("idx_city", "city")):
                spark.sql(f"drop index {index} on {table}")
                spark.sql(f"create index {index} on {table} ({column})")
            spark.sql("set hoodie.metadata.index.async=false")
        else:
            spark.sql(f"delete from {table} where id = 'c1'")
            spark.sql(f"insert into {table} values ('d0', 'shared', 'n5', 3, 'y')")
            spark.sql(f"update {table} set note = 'n6', ts = 4 where id = 'a1'")

    for root, _, files in os.walk(path):
        for file in files:
            if file.endswith(".crc"):
                os.remove(os.path.join(root, file))

    subprocess.run(["zip", "-qrX", f"{path}.zip", name], cwd=out, check=True)

spark.stop()
