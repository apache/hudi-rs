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

// Writes v6_table_services and v9_table_services: merge-on-read tables whose
// active timeline holds an instant of every table service and recovery action.
//
// Generated with Spark 3.5.5 and the Hudi 1.1.1 Spark bundle, once per table
// version. The SQL procedures build their own write client, which does not see
// per-write options, so the table version is pinned in a hudi-defaults.conf:
//
//   printf 'hoodie.write.table.version=6\nhoodie.write.auto.upgrade=false\n%s\n%s\n' \
//     hoodie.metadata.enable=false hoodie.compact.inline.max.delta.commits=1 \
//     > conf/hudi-defaults.conf
//   HUDI_CONF_DIR=conf SVC_ROOT=<output dir>/v6 SVC_VER=6 spark-shell \
//     --jars hudi-spark3.5-bundle_2.12-1.1.1.jar \
//     --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
//     --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension \
//     --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog \
//     -i table_services.scala
//
// The timeline, in order:
//   deltacommits 1-2, a savepoint of commit 2, deltacommits 3-6,
//   a restore to the savepoint, deltacommit 7 and a rollback of it,
//   deltacommit 8, a compaction (completed), deltacommits 9-11,
//   a clustering (completed), deltacommits 12-13, a compaction (scheduled only),
//   deltacommits 14-15, a clustering (scheduled only); cleans run after commits.
//
// After the table is written, the script reads it back with Hudi's Java
// timeline into SVC_ROOT/gold_timeline/: instants.tsv from
// HoodieTableMetaClient.getActiveTimeline().getInstants(), and files.jsonl from
// each timeline file, its first Avro record rendered by GenericData.toString.
// The fixture zip holds the table and gold_timeline/, without the .crc files
// and the empty .hoodie/.aux and .hoodie/.temp folders.

import org.apache.spark.sql.SaveMode
import spark.implicits._
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import org.apache.spark.api.java.JavaSparkContext
import org.apache.avro.file.{DataFileReader, SeekableByteArrayInput}
import org.apache.avro.generic.{GenericDatumReader, GenericRecord}
import scala.collection.JavaConverters._

val root = sys.env("SVC_ROOT")
val ver = sys.env("SVC_VER")
val jsc = new JavaSparkContext(spark.sparkContext)
val name = s"v${ver}_table_services"
val path = s"$root/$name"
val opts = Map(
  "hoodie.table.name" -> name,
  "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
  "hoodie.datasource.write.recordkey.field" -> "id",
  "hoodie.datasource.write.precombine.field" -> "ts",
  "hoodie.table.ordering.fields" -> "ts",
  "hoodie.datasource.write.partitionpath.field" -> "part",
  "hoodie.write.table.version" -> ver,
  "hoodie.write.auto.upgrade" -> "false",
  "hoodie.metadata.enable" -> "false",
  "hoodie.keep.min.commits" -> "50",
  "hoodie.keep.max.commits" -> "60",
  "hoodie.clean.commits.retained" -> "1",
  "hoodie.compact.inline" -> "false",
  "hoodie.parquet.small.file.limit" -> "0",
  "hoodie.clustering.plan.strategy.small.file.limit" -> "1073741824",
  "hoodie.archive.automatic" -> "false")

def step(label: String)(f: => Any): Unit = {
  val result = f
  println(s"STEP_OK $name $label $result")
}

def write(i: Int, op: String, keys: Seq[String]): Unit = {
  keys.map(k => (k, i.toLong, s"p${k.hashCode.abs % 2}", s"v$i")).toDF("id", "ts", "part", "val")
    .write.format("hudi").options(opts).option("hoodie.datasource.write.operation", op)
    .mode(if (i == 1) SaveMode.Overwrite else SaveMode.Append).save(path)
}

def lastCommit(): String = {
  val mc = HoodieTableMetaClient.builder()
    .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
    .setBasePath(path).build()
  mc.getActiveTimeline.getCommitsTimeline.filterCompletedInstants.lastInstant.get.requestedTime
}

// The rollback procedure takes a catalog table name, so the rollback goes
// through a write client on the path instead.
def rollback(instant: String): Boolean = {
  val props = new java.util.Properties()
  opts.foreach { case (k, v) => props.setProperty(k, v) }
  val config = HoodieWriteConfig.newBuilder().withPath(path).withProps(props).build()
  val client = new SparkRDDWriteClient[Nothing](new HoodieSparkEngineContext(jsc), config)
  try client.rollback(instant) finally client.close()
}

val base = Seq("a", "b", "c", "d")
write(1, "upsert", base); write(2, "upsert", base)
val savepointed = lastCommit()
step("savepoint") { spark.sql(s"call create_savepoint(path => '$path', commit_time => '$savepointed', user => 'u', comments => 'sp')").collect().toSeq }
write(3, "upsert", base); write(4, "upsert", base); write(5, "upsert", base); write(6, "upsert", base)
step("restore") { spark.sql(s"call rollback_to_savepoint(path => '$path', instant_time => '$savepointed')").collect().toSeq }
write(7, "upsert", base)
val rolledBack = lastCommit()
step("rollback") { rollback(rolledBack) }
write(8, "upsert", base)
step("compaction") { spark.sql(s"call run_compaction(op => 'scheduleandexecute', path => '$path')").collect().toSeq }
write(9, "insert", Seq("e", "f")); write(10, "insert", Seq("g", "h")); write(11, "upsert", base)
step("clustering") { spark.sql(s"call run_clustering(path => '$path', op => 'scheduleandexecute')").collect().toSeq }
write(12, "upsert", base); write(13, "insert", Seq("i", "j"))
step("pending compaction") { spark.sql(s"call run_compaction(op => 'schedule', path => '$path')").collect().toSeq }
write(14, "insert", Seq("k", "l")); write(15, "insert", Seq("m", "n"))
step("pending clustering") { spark.sql(s"call run_clustering(path => '$path', op => 'schedule')").collect().toSeq }

// A JSON string literal escaped as Python's json.dumps escapes it, which is
// how files.jsonl was first written.
def jsonString(s: String): String = {
  val out = new StringBuilder("\"")
  s.foreach {
    case '"' => out.append("\\\"")
    case '\\' => out.append("\\\\")
    case '\n' => out.append("\\n")
    case '\r' => out.append("\\r")
    case '\t' => out.append("\\t")
    case '\b' => out.append("\\b")
    case '\f' => out.append("\\f")
    case c if c < ' ' || c > '~' => out.append(f"\\u${c.toInt}%04x")
    case c => out.append(c)
  }
  out.append('"').toString
}

def writeGoldTimeline(table: String, gold: String): Unit = {
  new java.io.File(gold).mkdirs()
  val mc = HoodieTableMetaClient.builder()
    .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
    .setBasePath(table).build()
  val instants = new java.io.PrintWriter(s"$gold/instants.tsv")
  try mc.getActiveTimeline.getInstants.asScala.foreach { i =>
    instants.println(s"${i.requestedTime}\t${i.getAction}\t${i.getState.toString.toLowerCase}")
  } finally instants.close()
  // Layout 2 keeps instants in .hoodie/timeline, layout 1 in .hoodie itself.
  val timeline = Seq(s"$table/.hoodie/timeline", s"$table/.hoodie")
    .map(new java.io.File(_)).find(_.isDirectory).get
  val files = new java.io.PrintWriter(s"$gold/files.jsonl")
  try timeline.listFiles.filter(f => f.isFile && f.getName.matches("^\\d.*"))
    .sortBy(_.getName).foreach { f =>
      val bytes = java.nio.file.Files.readAllBytes(f.toPath)
      val (kind, body) =
        if (bytes.isEmpty) ("empty", "")
        else if (bytes.length >= 4 && bytes(0) == 'O' && bytes(1) == 'b' && bytes(2) == 'j' && bytes(3) == 1) {
          val reader = new DataFileReader[GenericRecord](
            new SeekableByteArrayInput(bytes), new GenericDatumReader[GenericRecord]())
          try { ("avro", reader.next().toString) } finally reader.close()
        } else ("text", new String(bytes, "UTF-8"))
      files.println(s"""{"body": ${jsonString(body)}, "file": ${jsonString(f.getName)}, "kind": ${jsonString(kind)}}""")
    } finally files.close()
}

step("gold timeline") { writeGoldTimeline(path, s"$root/gold_timeline") }
System.exit(0)
