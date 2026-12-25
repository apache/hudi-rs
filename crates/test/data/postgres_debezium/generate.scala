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
// spark-shell --jars hudi-spark3.5-bundle_2.12-1.1.1.jar \
//   --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
//   --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension \
//   -i generate.scala
// with OUT set to the parent directory of the table; zip the table without its .crc files.
val path = s"${sys.env("OUT")}/postgres_debezium_mor"
val options = Map(
  "hoodie.table.name" -> "postgres_debezium_mor",
  "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
  "hoodie.datasource.write.recordkey.field" -> "id",
  "hoodie.datasource.write.precombine.field" -> "_event_lsn",
  "hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.debezium.PostgresDebeziumAvroPayload")

def write(rows: Seq[(String, Int, String, String, Long)], operation: String, mode: String): Unit =
  rows.toDF("id", "n", "big", "_change_operation_type", "_event_lsn")
    .write.format("hudi").options(options)
    .option("hoodie.datasource.write.operation", operation).mode(mode).save(path)

write(Seq(("a", 1, "x", "c", 10L), ("b", 2, "y", "c", 11L)), "insert", "overwrite")
write(Seq(("b", 20, "__debezium_unavailable_value", "u", 21L)), "upsert", "append")
println(spark.read.format("hudi").load(path).select("id", "n", "big").orderBy("id").collect().mkString(" "))
System.exit(0)
