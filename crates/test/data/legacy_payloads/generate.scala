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

val model = "org.apache.hudi.common.model"
val columns = Seq("id", "ts", "n", "Op")

def rows(values: (String, Long, Option[Int], String)*): DataFrame = values.toDF(columns: _*)

// Inserts `a` and `b` into a merge-on-read table of `version`, then writes one
// commit for each update, so each update is a log file.
def generate(name: String, payload: String, version: String, updates: DataFrame*): Unit = {
  val table = s"${name}_v$version"
  val path = s"${sys.env("OUT")}/$table"
  val options = Map(
    "hoodie.table.name" -> table,
    "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
    "hoodie.datasource.write.recordkey.field" -> "id",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.datasource.write.payload.class" -> s"$model.$payload",
    "hoodie.write.table.version" -> version,
    "hoodie.write.auto.upgrade" -> "false",
    "hoodie.compact.inline" -> "false")
  def write(data: DataFrame, operation: String, mode: String): Unit =
    data.write.format("hudi").options(options)
      .option("hoodie.datasource.write.operation", operation).mode(mode).save(path)

  write(rows(("a", 1L, Some(1), "I"), ("b", 1L, Some(2), "I")), "insert", "overwrite")
  updates.foreach(write(_, "upsert", "append"))
  println(s"$table " + spark.read.format("hudi").load(path).select("id", "ts", "n", "Op").orderBy("id").collect().mkString(" "))
}

for (version <- Seq("6", "8")) {
  // The null leaves `n` as stored; the second update is older than `b`'s stored
  // row, so event time ordering keeps the stored row.
  generate("partial_update", "PartialUpdateAvroPayload", version,
    rows(("a", 2L, None, "U")),
    rows(("b", 0L, Some(9), "U")))
  // Commit time ordering: the older update still wins, and its null keeps `n`.
  generate("overwrite_non_defaults", "OverwriteNonDefaultsWithLatestAvroPayload", version,
    rows(("a", 0L, None, "U")),
    rows(("b", 2L, Some(20), "U")))
  // Op = D deletes `b`; the update of `a` replaces it whole.
  generate("aws_dms", "AWSDmsAvroPayload", version,
    rows(("a", 0L, Some(10), "U")),
    rows(("b", 2L, Some(2), "D")))
}
System.exit(0)
