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
// spark-shell --jars hudi-spark3.5-bundle_2.12-1.2.1.jar \
//   --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
//   --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension \
//   -i generate.scala
// with OUT set to the parent directory of the table; zip the table without its .crc files.
import org.apache.spark.sql.SaveMode

val path = s"${sys.env("OUT")}/int_to_string_cow"
val options = Map(
  "hoodie.table.name" -> "int_to_string_cow",
  "hoodie.datasource.write.table.type" -> "COPY_ON_WRITE",
  "hoodie.datasource.write.recordkey.field" -> "id",
  "hoodie.datasource.write.precombine.field" -> "ts",
  "hoodie.datasource.write.partitionpath.field" -> "",
  "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
  "hoodie.metadata.enable" -> "true",
  "hoodie.metadata.index.column.stats.enable" -> "true",
  "hoodie.metadata.index.column.stats.column.list" -> "v",
  // A new file group per commit, so the first commit's file keeps its int stats.
  "hoodie.parquet.small.file.limit" -> "0",
  "hoodie.datasource.write.operation" -> "insert")
spark.sql("select 'k1' as id, 1L as ts, 9 as v union all select 'k2', 1L, 50 union all select 'k3', 1L, 100")
  .write.format("hudi").options(options).mode(SaveMode.Overwrite).save(path)
spark.sql("select 'k4' as id, 2L as ts, '7' as v")
  .write.format("hudi").options(options).mode(SaveMode.Append).save(path)
System.exit(0)
