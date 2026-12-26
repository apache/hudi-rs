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
// with OUT set to the parent directory of the tables; zip each table without its .crc files.
import org.apache.spark.sql.DataFrame

val options = Map(
  "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
  "hoodie.datasource.write.recordkey.field" -> "id",
  "hoodie.datasource.write.precombine.field" -> "_event_lsn",
  "hoodie.datasource.write.payload.class" -> "org.apache.hudi.common.model.debezium.PostgresDebeziumAvroPayload")

val unavailable = "__debezium_unavailable_value"
val columns = Seq("id", "n", "big", "_change_operation_type", "_event_lsn")

def row(id: String, n: Int, big: String, lsn: Long): DataFrame =
  Seq((id, n, big, "u", lsn)).toDF(columns: _*)

// Inserts `a` and `b`, then writes one commit for each update.
def generate(table: String, updates: DataFrame*): Unit = {
  val path = s"${sys.env("OUT")}/$table"
  def write(rows: DataFrame, operation: String, mode: String): Unit =
    rows.write.format("hudi").options(options).option("hoodie.table.name", table)
      .option("hoodie.datasource.write.operation", operation).mode(mode).save(path)

  write(Seq(("a", 1, "x", "c", 10L), ("b", 2, "y", "c", 11L)).toDF(columns: _*), "insert", "overwrite")
  updates.foreach(write(_, "upsert", "append"))
  println(s"$table " + spark.read.format("hudi").load(path).select("id", "n", "big").orderBy("id").collect().mkString(" "))
}

generate("postgres_debezium_mor", row("b", 20, unavailable, 21L))
generate("postgres_debezium_two_updates", row("b", 20, "y2", 21L), row("b", 30, unavailable, 31L))
generate("postgres_debezium_added_column",
  row("b", 20, unavailable, 21L),
  Seq(("a", 10, "x2", "u", 31L, "e")).toDF(columns :+ "extra": _*))
System.exit(0)
