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

"""Verify native VECTOR writes with Spark and the Java schema parser.

Usage: spark_read_vector.py <table path> <expected rows as JSON [[id, e1, e2, e3], ...]>
"""

import json
import struct
import sys
from pathlib import Path

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("hudi-rs-vector-writer-check")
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

base = Path(sys.argv[1]).resolve()
expected = json.loads(sys.argv[2])
columns = [
    ("e1", "VECTOR(4)", "array<float>"),
    ("e2", "VECTOR(3, DOUBLE)", "array<double>"),
    ("e3", "VECTOR(5, INT8)", "array<tinyint>"),
    ("e4", "VECTOR(4)", "array<float>"),
]

# Every commit schema parses in Java with the columns as VECTOR types.
jvm = spark.sparkContext._jvm
HoodieSchema = jvm.org.apache.hudi.common.schema.HoodieSchema
commits = sorted(
    p
    for pattern in ("*_*.commit", "*_*.deltacommit")
    for p in (base / ".hoodie/timeline").glob(pattern)
)
assert len(commits) >= 2, commits
parsed = 0
for path in commits:
    datum = jvm.org.apache.avro.generic.GenericDatumReader()
    datum.setExpected(
        jvm.org.apache.hudi.avro.model.HoodieCommitMetadata.getClassSchema()
    )
    reader = jvm.org.apache.avro.file.DataFileReader(jvm.java.io.File(str(path)), datum)
    try:
        metadata = reader.next().get("extraMetadata")
    finally:
        reader.close()
    if metadata.get("schema") is None:
        continue
    parsed += 1
    schema = HoodieSchema.parse(str(metadata.get("schema")))
    for name, descriptor, _ in columns:
        vector = schema.getField(name).get().schema().getNonNullType()
        assert str(vector.getType()) == "VECTOR", (path, name, vector)
        assert vector.toTypeDescriptor() == descriptor, (path, name, vector)

assert parsed >= 2, parsed

frame = spark.read.format("hudi").load(str(base))
for name, descriptor, spark_type in columns:
    field = frame.schema[name]
    assert field.dataType.simpleString() == spark_type, field
    assert not field.dataType.containsNull, field
    assert field.metadata.get("hudi_type") == descriptor, field.metadata


def as_float(values):
    return (
        None
        if values is None
        else [struct.unpack("<f", struct.pack("<f", v))[0] for v in values]
    )


def negated(values):
    return None if values is None else [-v for v in values]


# e4 shares e1's type and holds e1's values negated.
rows = frame.select("id", "e1", "e2", "e3", "e4").orderBy("id").collect()
actual = [[r.id, as_float(r.e1), r.e2, r.e3, as_float(r.e4)] for r in rows]
expected = [
    [i, as_float(e1), e2, e3, as_float(negated(e1))] for i, e1, e2, e3 in expected
]
assert actual == expected, (actual, expected)
print(f"PASS: Java parses {parsed} commit schemas; Spark reads {len(rows)} rows")
spark.stop()
