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

import org.apache.spark.sql.SaveMode
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration
import scala.collection.JavaConverters._

val out = sys.env("OUT")
val base = s"file://$out/table"
val opts = Map(
  "hoodie.table.name" -> "lsm_history",
  "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
  "hoodie.datasource.write.recordkey.field" -> "id",
  "hoodie.datasource.write.precombine.field" -> "ts",
  "hoodie.datasource.write.partitionpath.field" -> "city",
  "hoodie.datasource.write.operation" -> "upsert",
  "hoodie.metadata.enable" -> "false",
  "hoodie.compact.inline" -> "true",
  "hoodie.compact.inline.max.delta.commits" -> "3",
  "hoodie.clean.commits.retained" -> "1",
  "hoodie.cleaner.commits.retained" -> "1",
  "hoodie.keep.min.commits" -> "2",
  "hoodie.keep.max.commits" -> "3",
  "hoodie.upsert.shuffle.parallelism" -> "1",
  "hoodie.insert.shuffle.parallelism" -> "1"
)
for (i <- 1 to 12) {
  val df = Seq(("a", "sf", i.toLong, i * 10), ("b", "sf", i.toLong, i * 10 + 1), ("c", "ny", i.toLong, i * 10 + 2))
    .toDF("id", "city", "ts", "value")
  df.write.format("hudi").options(opts).mode(if (i == 1) SaveMode.Overwrite else SaveMode.Append).save(base)
}
val metaClient = HoodieTableMetaClient.builder()
  .setConf(new HadoopStorageConfiguration(spark.sparkContext.hadoopConfiguration))
  .setBasePath(base).build()
val archived = metaClient.getArchivedTimeline().getInstants.asScala
  .map(i => s"${i.requestedTime} ${i.getCompletionTime} ${i.getAction}")
java.nio.file.Files.write(java.nio.file.Paths.get(s"$out/archived.txt"), (archived.mkString("\n") + "\n").getBytes)
System.exit(0)
