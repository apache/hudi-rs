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

// Writes v6_pending_writes (copy-on-write) and v9_pending_writes
// (merge-on-read): tables with the metadata table on, whose active timeline
// ends with writes that never completed.
//
// Generated with Spark 3.5.5 and the Hudi 1.1.1 Spark bundle, once per table
// version. As in table_services.scala, the table version is also pinned in a
// hudi-defaults.conf, so a write client Hudi builds for itself, which does not
// see the options below, cannot upgrade the table:
//
//   printf 'hoodie.write.table.version=6\nhoodie.write.auto.upgrade=false\n' \
//     > conf/hudi-defaults.conf
//   HUDI_CONF_DIR=conf PEND_ROOT=<output dir>/v6 PEND_VER=6 PEND_TYPE=COPY_ON_WRITE spark-shell \
//     --jars hudi-spark3.5-bundle_2.12-1.1.1.jar \
//     --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
//     --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension \
//     -i pending_writes.scala
//
// and with version 9 in the conf, PEND_VER=9 PEND_TYPE=MERGE_ON_READ, for
// v9_pending_writes.
//
// The timeline: three completed upserts, then an upsert left inflight, an
// insert_overwrite (a replace commit) left inflight, and a write only
// requested. Failed writes are cleaned lazily, under an in-process lock, so
// starting each write does not roll back the one before it.
//
// After the table is written, the script reads it back with Hudi's Java
// timeline into PEND_ROOT/gold_timeline/: instants.tsv and
// metadata_instants.tsv from HoodieTableMetaClient.getActiveTimeline() of the
// table and of its metadata table, and files.jsonl from each timeline file of
// the table, its first Avro record rendered by GenericData.toString. Each
// instants line is the instant time, action, state and HoodieInstant
// getCompletionTime(), which on layout 2 is empty for a pending instant. On
// layout 1 Java takes the completion time from the file's modification time,
// pending instants included, so a rerun gives other values there. The
// fixture zip holds the table and gold_timeline/, without the .crc files and
// the empty .hoodie/.aux and .hoodie/.temp folders.

import org.apache.spark.sql.SaveMode
import spark.implicits._
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.common.model.HoodieRecord
import org.apache.hudi.common.table.timeline.HoodieTimeline
import org.apache.spark.api.java.JavaSparkContext
import org.apache.hudi.common.model.{HoodieAvroRecord, HoodieKey, OverwriteWithLatestAvroPayload}
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.file.{DataFileReader, SeekableByteArrayInput}
import org.apache.avro.generic.{GenericDatumReader, GenericRecord}
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.hadoop.fs.HadoopFSUtils
import scala.collection.JavaConverters._

val root = sys.env("PEND_ROOT")
val ver = sys.env("PEND_VER")
val jsc = new JavaSparkContext(spark.sparkContext)

def writeTable(): Unit = {
  val tt = sys.env("PEND_TYPE")
  val name = s"v${ver}_pending_writes"
  val path = s"$root/$name"
  val opts = Map(
    "hoodie.table.name" -> name,
    "hoodie.datasource.write.table.type" -> tt,
    "hoodie.datasource.write.recordkey.field" -> "id",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.table.ordering.fields" -> "ts",
    "hoodie.datasource.write.partitionpath.field" -> "part",
    "hoodie.write.table.version" -> ver,
    "hoodie.write.auto.upgrade" -> "false",
    "hoodie.metadata.enable" -> "true",
    "hoodie.write.concurrency.mode" -> "optimistic_concurrency_control",
    "hoodie.write.lock.provider" -> "org.apache.hudi.client.transaction.lock.InProcessLockProvider",
    "hoodie.cleaner.policy.failed.writes" -> "LAZY",
    "hoodie.compact.inline" -> "false",
    "hoodie.archive.automatic" -> "false")
  try {
    for (i <- 1 to 3) {
      Seq("a", "b", "c", "d").map(k => (k, i.toLong, s"p${k.hashCode.abs % 2}", s"v$i")).toDF("id", "ts", "part", "val")
        .write.format("hudi").options(opts).option("hoodie.datasource.write.operation", "upsert")
        .mode(if (i == 1) SaveMode.Overwrite else SaveMode.Append).save(path)
    }
    val schemaJson = """{"type":"record","name":"r","fields":[{"name":"id","type":"string"},{"name":"ts","type":"long"},{"name":"part","type":"string"},{"name":"val","type":"string"}]}"""
    val props = new java.util.Properties(); opts.foreach { case (k, v) => props.setProperty(k, v) }
    props.setProperty("hoodie.avro.schema", schemaJson)
    val client = new SparkRDDWriteClient[Nothing](new HoodieSparkEngineContext(jsc),
      HoodieWriteConfig.newBuilder().withPath(path).withProps(props).build())
    def records(i: Long) = {
      val schema = new Schema.Parser().parse(schemaJson)
      val recs = Seq("a", "b").map { k =>
        val r = new GenericData.Record(schema)
        val part = s"p${k.hashCode.abs % 2}"
        r.put("id", k); r.put("ts", i); r.put("part", part); r.put("val", s"v$i")
        new HoodieAvroRecord(new HoodieKey(k, part), new OverwriteWithLatestAvroPayload(r, java.lang.Long.valueOf(i))).asInstanceOf[HoodieRecord[Nothing]]
      }
      jsc.parallelize(scala.collection.JavaConverters.seqAsJavaList(recs), 1)
    }
    // A write left inflight: an upsert whose commit is never called.
    val inflight = client.startCommit()
    client.upsert(records(10), inflight).collect()
    // An insert_overwrite left inflight, a replace commit.
    val replace = client.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION)
    client.insertOverwrite(records(11), replace).getWriteStatuses.collect()
    // A write only requested.
    val requested = client.startCommit()
    client.close()
    println(s"PEND_OK $name inflight=$inflight replace=$replace requested=$requested")
  } catch { case e: Throwable => println(s"PEND_FAIL $name $e"); var c = e.getCause; while (c != null) { println(s"  CAUSE $c"); c = c.getCause }; System.exit(1) }
}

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

def writeInstants(basePath: String, out: String): Unit = {
  val mc = HoodieTableMetaClient.builder()
    .setConf(HadoopFSUtils.getStorageConfWithCopy(spark.sparkContext.hadoopConfiguration))
    .setBasePath(basePath).build()
  val lines = new java.io.PrintWriter(out)
  try mc.getActiveTimeline.getInstants.asScala.foreach { i =>
    val completion = Option(i.getCompletionTime).getOrElse("")
    lines.println(s"${i.requestedTime}\t${i.getAction}\t${i.getState.toString.toLowerCase}\t$completion")
  } finally lines.close()
}

def writeGoldTimeline(table: String, gold: String): Unit = {
  new java.io.File(gold).mkdirs()
  writeInstants(table, s"$gold/instants.tsv")
  writeInstants(s"$table/.hoodie/metadata", s"$gold/metadata_instants.tsv")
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

writeTable()
writeGoldTimeline(s"$root/v${ver}_pending_writes", s"$root/gold_timeline")
System.exit(0)
