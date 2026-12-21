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

"""Verify hudi-rs BLOB writes with Spark: the BLOB type and read_blob bytes.

  spark-submit ... spark_read_blob.py <table path> <cow|mor>
"""

import sys
from pathlib import Path

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("hudi-rs-blob-writer-check")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
    .config(
        "spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
    )
    .getOrCreate()
)
jvm = spark.sparkContext._jvm
try:
    jvm.org.apache.hudi.common.schema.HoodieSchemaType.valueOf("BLOB")
except Exception:
    print("Skipping BLOB parity: the Hudi bundle has no BLOB type (requires 1.2+)")
    spark.stop()
    sys.exit(0)

base = Path(sys.argv[1]).resolve()
kind = sys.argv[2]


def container(offset: int, length: int) -> bytes:
    return bytes(i % 251 for i in range(offset, offset + length))


frame = spark.read.format("hudi").load(str(base))
for field in (frame.schema["payload"], frame.schema["attachment"].dataType["thumb"]):
    assert field.metadata.get("hudi_type") == "BLOB", (kind, field)
frame.createOrReplaceTempView("blobs")
# read_blob() takes a top-level column only; the nested BLOB is checked as a struct.
rows = spark.sql(
    "SELECT id, read_blob(payload) AS payload, attachment.thumb AS thumb "
    "FROM blobs ORDER BY id"
).collect()


def thumb(value):
    if value is None:
        return None
    if value.type == "INLINE":
        return ("INLINE", bytes(value.data))
    ref = value.reference
    return ("OUT_OF_LINE", ref.offset, ref.length)


actual = [(r.id, r.payload and bytes(r.payload), thumb(r.thumb)) for r in rows]
# Keep in step with rs_writes_spark_reads_blob in crates/core/tests/spark_parity_tests.rs.
expected = [
    ("k1", container(20, 5), None),
    ("k2", b"b", ("INLINE", b"u")),
    ("k3", b"whole-file blob", ("OUT_OF_LINE", 100, 3)),
    ("k4", None, None),
    ("k5", b"", None),
] + [
    (f"m{i:02}", bytes((i * 7 + j * 13) % 251 for j in range(4096)), None)
    for i in range(64)
]
assert actual == expected, (kind, actual)
print(f"PASS: {kind} BLOB type and {len(rows)} rows of read_blob bytes")
spark.stop()
