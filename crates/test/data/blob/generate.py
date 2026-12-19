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

"""Write the BLOB fixture tables.

  spark-submit --jars hudi-spark4.0-bundle_2.13-1.3.0.jar generate.py <out dir>

Each table goes to <out dir>/<name>; zip it from <out dir> leaving out `*.crc`.
Out-of-line references are relative to the table base path, so the tables can move.
"""
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (BinaryType, BooleanType, LongType,
                               StringType, StructField, StructType)

OUT = sys.argv[1]

spark = (
    SparkSession.builder.appName("hudi-rs-blob-fixtures")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.sql.warehouse.dir", os.path.join(OUT, "warehouse"))
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

BLOB_META = {"hudi_type": "BLOB"}
REFERENCE = StructType([
    StructField("external_path", StringType(), True),
    StructField("offset", LongType(), True),
    StructField("length", LongType(), True),
    StructField("managed", BooleanType(), True),
])
BLOB = StructType([
    StructField("type", StringType(), True),
    StructField("data", BinaryType(), True),
    StructField("reference", REFERENCE, True),
])
SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("ts", LongType(), False),
    StructField("payload", BLOB, True, metadata=BLOB_META),
    StructField("attachment", StructType([
        StructField("name", StringType(), True),
        StructField("thumb", BLOB, True, metadata=BLOB_META),
    ]), True),
])

CONTAINER = ".hoodie_blobs/container.bin"
# Byte i of the container is i % 251, so any range's bytes can be computed by the tests.
CONTAINER_SIZE = 4096
WHOLE = ".hoodie_blobs/whole.bin"
WHOLE_BYTES = b"whole-file blob"


def inline(data):
    return ("INLINE", data, None)


def ranged(offset, length):
    return ("OUT_OF_LINE", None, (CONTAINER, offset, length, True))


def whole():
    return ("OUT_OF_LINE", None, (WHOLE, None, None, True))


# Keep in step with the expected values in crates/core/tests/blob_read_tests.rs.
INSERTS = [
    ("k1", 1, inline(b"hello"), ("a1", inline(b"t1"))),
    ("k2", 1, inline(b""), None),
    ("k3", 1, ranged(0, 10), ("a3", ranged(100, 5))),
    ("k4", 1, ranged(10, 20), ("a4", None)),
    ("k5", 1, whole(), ("a5", inline(b"t5"))),
    ("k6", 1, None, None),
    ("k7", 1, ranged(0, 10), None),
    ("k8", 1, ranged(1000, 3000), None),
]
# MOR only: k1 moves out of line, k3 moves inline, k6 is deleted and k9 is new.
UPSERTS = [
    ("k1", 2, ranged(200, 7), ("a1", ranged(300, 3))),
    ("k3", 2, inline(b"now inline"), ("a3", inline(b"t3"))),
    ("k9", 2, inline(b"new row"), None),
]
DELETES = ["k6"]


def write_blob_files(base):
    os.makedirs(os.path.join(base, ".hoodie_blobs"), exist_ok=True)
    with open(os.path.join(base, CONTAINER), "wb") as f:
        f.write(bytes(i % 251 for i in range(CONTAINER_SIZE)))
    with open(os.path.join(base, WHOLE), "wb") as f:
        f.write(WHOLE_BYTES)


def options(name, table_type, log_format=None):
    opts = {
        "hoodie.table.name": name,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.recordkey.field": "id",
        "hoodie.datasource.write.precombine.field": "ts",
        "hoodie.datasource.write.partitionpath.field": "",
        "hoodie.datasource.write.keygenerator.class":
            "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        "hoodie.write.table.version": "9",
        "hoodie.compact.inline": "false",
        "hoodie.parquet.small.file.limit": "0",
    }
    if log_format:
        opts["hoodie.logfile.data.block.format"] = log_format
    return opts


def write(name, table_type, log_format=None):
    base = os.path.join(OUT, name)
    opts = options(name, table_type, log_format)
    spark.createDataFrame(INSERTS, SCHEMA).write.format("hudi").options(**opts) \
        .option("hoodie.datasource.write.operation", "insert").mode("overwrite").save(base)
    if table_type == "MERGE_ON_READ":
        spark.createDataFrame(UPSERTS, SCHEMA).write.format("hudi").options(**opts) \
            .option("hoodie.datasource.write.operation", "upsert").mode("append").save(base)
        deletes = spark.read.format("hudi").load(base).where(F.col("id").isin(DELETES))
        deletes.select(*[f.name for f in SCHEMA.fields]).write.format("hudi").options(**opts) \
            .option("hoodie.datasource.write.operation", "delete").mode("append").save(base)
    write_blob_files(base)
    spark.read.format("hudi").load(base).select("id", "ts", "payload", "attachment") \
        .orderBy("id").show(truncate=False)


write("blob_cow", "COPY_ON_WRITE")
write("blob_mor_avro", "MERGE_ON_READ")
write("blob_mor_parquet", "MERGE_ON_READ", "parquet")
