/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Tables written by Hudi 0.15.0 and upgraded to table version 9 by one Hudi 1.1.1 upsert.
// Run twice in one directory with Spark 3.5 and Java 17, STEP=create with
// hudi-spark3.5-bundle_2.12-0.15.0.jar, then STEP=upgrade with the 1.1.1 bundle:
//
//   spark-shell --master 'local[2]' --jars <bundle> \
//     --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
//     --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension \
//     --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog \
//     --conf spark.kryo.registrator=org.apache.spark.HoodieSparkKryoRegistrar -i <this file>
//
// Then zip each table as v9_upgraded_from_0_15 with its snapshot as gold_data, both without .crc files.
import org.apache.spark.sql.SaveMode
import spark.implicits._

val indexes = Map("hoodie.metadata.index.column.stats.enable" -> "true",
  "hoodie.metadata.record.index.enable" -> "true", "hoodie.index.type" -> "RECORD_INDEX",
  "hoodie.metadata.record.index.min.filegroup.count" -> "4", "hoodie.metadata.record.index.max.filegroup.count" -> "4")

def write(table: String, tableType: String, extra: Map[String, String], rows: (String, String, Long, Double)*) =
  rows.toDF("id", "city", "ts", "fare").coalesce(1).write.format("hudi").options(Map(
    "hoodie.table.name" -> "trips", "hoodie.datasource.write.table.type" -> tableType,
    "hoodie.datasource.write.recordkey.field" -> "id", "hoodie.datasource.write.partitionpath.field" -> "city",
    "hoodie.datasource.write.precombine.field" -> "ts", "hoodie.bloom.index.parallelism" -> "1",
    "hoodie.index.bloom.num_entries" -> "100") ++ extra).
    mode(SaveMode.Append).save("file://" + new java.io.File(table).getAbsolutePath)

def cow(rows: (String, String, Long, Double)*) = write("cow", "COPY_ON_WRITE", indexes, rows: _*)
def mor(rows: (String, String, Long, Double)*) = write("mor", "MERGE_ON_READ", Map(), rows: _*)

sys.env("STEP") match {
  case "create" =>
    cow(("1", "sf", 1, 10.0), ("2", "nyc", 1, 20.0))
    cow(("1", "sf", 2, 11.0))
    // Inserts only: an update would make the upgrade compact the data table first,
    // which leaves the metadata table's base files in the new schema.
    mor(("1", "sf", 1, 10.0), ("2", "nyc", 1, 20.0))
    mor(("4", "la", 2, 40.0))
  case "upgrade" =>
    cow(("3", "sf", 3, 30.0))
    mor(("3", "sf", 3, 30.0))
    // What Spark reads from each table, for the gold parity tests.
    for (table <- Seq("cow", "mor"))
      spark.read.format("hudi").load("file://" + new java.io.File(table).getAbsolutePath).coalesce(1).
        write.mode("overwrite").parquet("file://" + new java.io.File(s"${table}_gold_data").getAbsolutePath)
}
System.exit(0)
