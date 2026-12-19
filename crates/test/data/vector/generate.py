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

"""Write the generated VECTOR fixture tables.

With Spark 4.0 and a Hudi 1.3.0-SNAPSHOT bundle:
  spark-submit --jars hudi-spark4.0-bundle_2.13-1.3.0-SNAPSHOT.jar generate.py <out dir>

Each table goes to <out dir>/<name>; zip it from <out dir> leaving out `*.crc`.
"""
import os
import sys

from pyspark.sql import SparkSession

OUT = sys.argv[1]

spark = (
    SparkSession.builder.appName("hudi-rs-vector-fixtures")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.sql.warehouse.dir", os.path.join(OUT, "warehouse"))
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)


# Keep in step with the expected values in crates/core/tests/vector_read_tests.rs.
def f32s(k):
    return [k + 0.25 * i for i in range(4)]


def f64s(k):
    return [k * 1.5 - i for i in range(3)]


def i8s(k):
    return [((k * 61 + i * 67) + 128) % 256 - 128 for i in range(5)]


# id -> (vectors key or None for null vectors, ts). id 3 is deleted afterwards.
INSERTS = {1: (1, 1), 2: (2, 1), 3: (3, 1), 4: (None, 1)}
UPSERTS = {1: (11, 2), 2: (None, 2), 4: (4, 2), 5: (5, 2)}

TABLES = {
    "vector_gen_cow": ("cow", {}),
    "vector_gen_mor_avro": ("mor", {"hoodie.logfile.data.block.format": "avro"}),
    "vector_gen_mor_parquet": ("mor", {"hoodie.logfile.data.block.format": "parquet"}),
}


def sql_array(values, element_type):
    return "array(" + ", ".join(f"cast({v} as {element_type})" for v in values) + ")"


def write(name, rows):
    selects = []
    for k, (key, ts) in rows.items():
        part = "p1" if k % 2 else "p2"
        if key is None:
            vectors = "cast(null as array<float>), cast(null as array<double>), cast(null as array<tinyint>)"
        else:
            vectors = ", ".join([
                sql_array(f32s(key), "float"),
                sql_array(f64s(key), "double"),
                sql_array(i8s(key), "tinyint"),
            ])
        selects.append(f"SELECT {k} AS id, 'doc-{k}' AS name, {vectors}, {ts} AS ts, '{part}' AS part")
    spark.sql(f"INSERT INTO {name} " + " UNION ALL ".join(selects))


spark.sql("SET hoodie.write.table.version=9")
for name, (table_type, props) in TABLES.items():
    for k, v in props.items():
        spark.sql(f"SET {k}={v}")
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    spark.sql(f"""
      CREATE TABLE {name} (
        id INT, name STRING,
        embedding1 VECTOR(4), embedding2 VECTOR(3, DOUBLE), embedding3 VECTOR(5, INT8),
        ts BIGINT, part STRING
      ) USING hudi
      PARTITIONED BY (part)
      LOCATION '{os.path.join(OUT, name)}'
      TBLPROPERTIES (
        type = '{table_type}', primaryKey = 'id', preCombineField = 'ts',
        'hoodie.write.table.version' = '9', 'hoodie.compact.inline' = 'false'
      )""")
    spark.sql("SET hoodie.spark.sql.insert.into.operation=insert")
    write(name, INSERTS)
    # Upsert so that a MOR table writes its updates to log files.
    spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
    write(name, UPSERTS)
    spark.sql(f"DELETE FROM {name} WHERE id = 3")
    spark.sql(f"SELECT id, embedding1, embedding2, embedding3 FROM {name} ORDER BY id").show(truncate=False)

spark.stop()
