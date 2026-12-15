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

"""Write the Variant fixture tables.

Unshredded (variant_multi_*), with Spark 4.0 and Hudi 1.2.1:
  spark-submit --jars hudi-spark4.0-bundle_2.13-1.2.1.jar generate.py <out dir>
Shredded (variant_shredded_*), with Spark 4.2 and a Hudi 1.3 bundle, since shredded
writes need a Spark 4.1+ writer:
  spark-submit --jars hudi-spark4.2-bundle_2.13-1.3.0.jar generate.py <out dir> shredded

Each table goes to <out dir>/<name>; zip it from <out dir> leaving out `*.crc`.
"""
import os
import sys

from pyspark.sql import SparkSession

OUT = sys.argv[1]
SHREDDED = len(sys.argv) > 2 and sys.argv[2] == "shredded"
# Table version 9 is the newest hudi-rs reads. Shredding is forced so that every
# base file shreds the top-level and struct-member Variants; array elements stay
# unshredded, as the writer leaves them.
EXTRA_PROPS = {
    "hoodie.write.table.version": "9",
    "hoodie.parquet.variant.force.shredding.schema.for.test":
        "a int, b string, big decimal(38, 3), neg int, u string",
} if SHREDDED else {}

spark = (
    SparkSession.builder.appName("hudi-rs-variant-fixtures")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.sql.warehouse.dir", os.path.join(OUT, "warehouse"))
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

# Keep in step with the expected values in crates/core/tests/variant_read_tests.rs.
INSERTS = {
    1: '{"a":1,"b":"x","c":[1,2,3]}',
    2: '"plain string"',
    3: "123",
    4: "1.5",
    5: "true",
    6: "null",
    7: '{"big":12345678901234567890.123,"neg":-7}',
    8: '{"deep":{"x":{"y":{"z":[{"k":"v"},null,[]]}}},"u":"héllo ☃"}',
    9: None,
    10: "[]",
    11: "{}",
}
UPSERTS = {
    1: '{"a":2,"b":"y","added":{"n":null}}',
    2: '[1,"two",3.0,false]',
    9: '{"was":"null"}',
    12: '{"inserted":"later"}',
}


def write(name, rows, ts):
    data = [(k, ts, "p1" if k % 2 else "p2", j) for k, j in rows.items()]
    spark.createDataFrame(data, "id INT, ts BIGINT, part STRING, j STRING").createOrReplaceTempView("src")
    exprs = {
        "id": "id",
        "ts": "ts",
        "part": "part",
        "v": "parse_json(j)",
        "s": "named_struct('n', id, 'nv', parse_json(j))",
        # parquet-avro cannot write a null array element, so SQL NULL becomes a Variant null.
        "arr": """array(parse_json(coalesce(j, 'null')), parse_json(concat('{"i":', id, '}')))""",
    }
    # Spark rejects an INSERT column list that names a struct holding a VARIANT, so
    # insert by position.
    cols = [c for c in spark.table(name).columns if not c.startswith("_hoodie")]
    spark.sql(f"INSERT INTO {name} SELECT {', '.join(exprs[c] for c in cols)} FROM src")


for k, v in EXTRA_PROPS.items():
    spark.sql(f"SET {k}={v}")
extra = "".join(f",\n        '{k}' = '{v}'" for k, v in EXTRA_PROPS.items())

for table_type in ["cow", "mor"]:
    name = f"variant_{'shredded' if SHREDDED else 'multi'}_{table_type}"
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    spark.sql(f"""
      CREATE TABLE {name} (
        id INT, ts BIGINT, part STRING,
        v VARIANT, s STRUCT<n: INT, nv: VARIANT>, arr ARRAY<VARIANT>
      ) USING hudi
      PARTITIONED BY (part)
      LOCATION '{os.path.join(OUT, name)}'
      TBLPROPERTIES (
        type = '{table_type}', primaryKey = 'id', preCombineField = 'ts',
        'hoodie.compact.inline' = 'false'{extra}
      )""")
    spark.sql("SET hoodie.spark.sql.insert.into.operation=insert")
    write(name, INSERTS, 1)
    # Upsert so that a MOR table writes its updates to log files.
    spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
    write(name, UPSERTS, 2)
    spark.sql(f"DELETE FROM {name} WHERE id = 3")

spark.stop()
