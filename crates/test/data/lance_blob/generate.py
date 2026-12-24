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
"""Write Hudi tables with LANCE base files carrying a BLOB and a VECTOR(8) column.

  spark-submit --jars hudi-spark4.1-bundle_2.13-1.2.1.jar \
    --packages org.lance:lance-core:4.0.0,org.lance:lance-spark-4.1_2.13:0.4.0 \
    generate.py /tmp/hudi-lance-fixtures [cow|mor]

Out-of-line references are absolute paths into <out dir>/<table>/.hoodie_blobs/container.bin.
"""
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, BinaryType, BooleanType, FloatType, LongType,
                               StringType, StructField, StructType)

OUT = os.path.abspath(sys.argv[1])

spark = (
    SparkSession.builder.appName("lance-blob-vector-fixtures")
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
    StructField("emb", ArrayType(FloatType(), containsNull=False), False,
                metadata={"hudi_type": "VECTOR(8)"}),
])

CONTAINER_SIZE = 4096  # byte i is i % 251


def container(base):
    return os.path.join(base, ".hoodie_blobs", "container.bin")


def vec(i):
    return [float(i) + j / 10.0 for j in range(8)]


def rows(base, spec):
    out = []
    for key, ts, blob, v in spec:
        if blob is None:
            payload = None
        elif blob[0] == "in":
            payload = ("INLINE", blob[1], None)
        else:
            payload = ("OUT_OF_LINE", None, (container(base), blob[1], blob[2], False))
        out.append((key, ts, payload, vec(v)))
    return out


INSERTS = [
    ("k1", 1, ("in", b"hello"), 1),
    ("k2", 1, ("in", b""), 2),
    ("k3", 1, ("ref", 0, 10), 3),
    ("k4", 1, ("ref", 10, 20), 4),
    ("k5", 1, ("in", bytes(range(256)) * 8), 5),  # 2 KiB inline
    ("k6", 1, ("in", bytes(i % 7 for i in range(300))), 6),
    ("k7", 1, ("ref", 1000, 3000), 7),
]
# MOR only: k1 moves out of line, k3 moves inline, k9 is new.
UPSERTS = [
    ("k1", 2, ("ref", 200, 7), 11),
    ("k3", 2, ("in", b"now inline"), 13),
    ("k9", 2, ("in", b"new row"), 19),
]


def write_container(base):
    os.makedirs(os.path.dirname(container(base)), exist_ok=True)
    with open(container(base), "wb") as f:
        f.write(bytes(i % 251 for i in range(CONTAINER_SIZE)))


def options(name, table_type):
    return {
        "hoodie.table.name": name,
        "hoodie.table.base.file.format": "LANCE",
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.recordkey.field": "id",
        "hoodie.datasource.write.precombine.field": "ts",
        "hoodie.datasource.write.partitionpath.field": "",
        "hoodie.datasource.write.keygenerator.class":
            "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        "hoodie.compact.inline": "false",
        "hoodie.parquet.small.file.limit": "0",
        # The Avro record path has no Lance writer; Lance tables need the Spark record merger.
        "hoodie.write.record.merge.custom.implementation.classes":
            "org.apache.hudi.DefaultSparkRecordMerger",
    }


def show(base, mode):
    df = spark.read.format("hudi").option("hoodie.read.blob.inline.mode", mode).load(base)
    print(f"=== {base} schema (mode={mode})")
    df.printSchema()
    for f in df.schema.fields:
        if f.metadata:
            print("   field", f.name, "metadata", f.metadata)
    df.select("id", "ts", "payload.type", "payload.reference", F.length("payload.data").alias("dlen"),
              F.substring(F.hex("payload.data"), 1, 16).alias("dhead"), "emb").orderBy("id").show(truncate=False)
    view = os.path.basename(base) + "_" + mode
    df.createOrReplaceTempView(view)
    try:
        out = spark.sql(f"SELECT id, length(read_blob(payload)) AS n, "
                        f"substring(hex(read_blob(payload)), 1, 24) AS head FROM {view} ORDER BY id")
        out.show(truncate=False)
    except Exception as e:  # noqa: BLE001
        print(f"read_blob failed under {mode}: {type(e).__name__}: {str(e)[:600]}")
    print("ROWCOUNT", base, mode, df.count())


def write(name, table_type):
    base = os.path.join(OUT, name)
    write_container(base)
    opts = options(name, table_type)
    spark.createDataFrame(rows(base, INSERTS), SCHEMA).coalesce(1).write.format("hudi") \
        .options(**opts).option("hoodie.datasource.write.operation", "insert") \
        .mode("overwrite").save(base)
    if table_type == "MERGE_ON_READ":
        spark.createDataFrame(rows(base, UPSERTS), SCHEMA).coalesce(1).write.format("hudi") \
            .options(**opts).option("hoodie.datasource.write.operation", "upsert") \
            .mode("append").save(base)
    show(base, "CONTENT")
    show(base, "DESCRIPTOR")


which = sys.argv[2:] or ["cow", "mor"]
if "cow" in which:
    write("lance_blob_vec_cow", "COPY_ON_WRITE")
if "mor" in which:
    write("lance_blob_vec_mor", "MERGE_ON_READ")
spark.stop()
