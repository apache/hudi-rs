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

// Writes the table of case `$CASE` (`v6_cow` ... `v9_mor`) under
// `$OUT/$CASE/table` and has Java schedule a clean on
// a copy of it for every policy, keeping the plan Java wrote as
// `$OUT/<case>/<policy>.clean.requested` and the instant it scheduled the
// clean at as `$OUT/<case>/<policy>.instant`. Run in spark-shell with a
// hudi-spark3.5-bundle_2.12 jar; see README.md.

import java.nio.file.{Files, Paths, StandardCopyOption}
import java.util.TimeZone
import org.apache.commons.io.FileUtils
import org.apache.hudi.HoodieCLIUtils
import org.apache.hudi.common.model.TableServiceType
import org.apache.hudi.common.util.Option
import org.apache.spark.sql.{DataFrame, SaveMode}

val out = sys.env("OUT")

def setTimezone(table: String, tz: String): Unit = {
  val props = Paths.get(s"$table/.hoodie/hoodie.properties")
  val kept = new String(Files.readAllBytes(props)).split("\n")
    .filterNot(_.startsWith("hoodie.table.timeline.timezone="))
  Files.write(props, (kept :+ s"hoodie.table.timeline.timezone=$tz").mkString("", "\n", "\n").getBytes)
  // The local file system checks the edited file against its stale checksum.
  Files.deleteIfExists(Paths.get(s"$table/.hoodie/.hoodie.properties.crc"))
}

def rows(ids: Seq[(String, String)], ts: Long): DataFrame =
  ids.map { case (id, p) => (id, p, ts, id.hashCode % 1000) }.toDF("id", "p", "ts", "v").repartition(1)

def runCase(name: String, version: Int, tableType: String): Unit = {
  val table = s"$out/$name/table"
  val base = s"file://$table"
  val opts = Map(
    "hoodie.table.name" -> name,
    "hoodie.datasource.write.table.type" -> tableType,
    "hoodie.datasource.write.recordkey.field" -> "id",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.datasource.write.partitionpath.field" -> "p",
    "hoodie.write.table.version" -> version.toString,
    "hoodie.metadata.enable" -> "false",
    "hoodie.clean.automatic" -> "false",
    "hoodie.archive.automatic" -> "false",
    "hoodie.parquet.small.file.limit" -> "0",
    "hoodie.index.type" -> "SIMPLE",
    "hoodie.index.bloom.num_entries" -> "10",
    "hoodie.upsert.shuffle.parallelism" -> "1",
    "hoodie.insert.shuffle.parallelism" -> "1",
    "hoodie.delete.shuffle.parallelism" -> "1"
  ) ++ (if (tableType == "MERGE_ON_READ") Map(
    "hoodie.compact.inline" -> "true",
    "hoodie.compact.inline.max.delta.commits" -> "2") else Map.empty)
  var ts = 0L
  def write(op: String, ids: Seq[(String, String)], extra: Map[String, String] = Map.empty): Unit = {
    ts += 1
    rows(ids, ts).write.format("hudi").options(opts ++ extra)
      .option("hoodie.datasource.write.operation", op)
      .mode(if (ts == 1) SaveMode.Overwrite else SaveMode.Append).save(base)
  }
  def a(i: Int) = (s"a$i", "a")
  def b(i: Int) = (s"b$i", "b")
  def c(i: Int) = (s"c$i", "c")

  // The first commits are minted in the LOCAL timeline zone while the JVM's
  // zone is UTC-12, the rest in UTC, so the first sort before the rest and
  // look 12 hours older. Java formats the KEEP_LATEST_BY_HOURS cutoff in the
  // JVM's zone (UTC by then), so 4 hours retained splits the timeline.
  TimeZone.setDefault(TimeZone.getTimeZone("Etc/GMT+12"))
  write("insert", (1 to 4).map(a) ++ (1 to 4).map(b) ++ (1 to 2).map(c))
  write("insert", (5 to 8).map(a) ++ (5 to 8).map(b))
  write("upsert", Seq(a(1), a(2), b(1)))
  write("upsert", Seq(a(1), b(1)))
  // A completed clean, so that the planned one runs in incremental mode.
  val midClient = HoodieCLIUtils.createHoodieWriteClient(spark, base,
    opts ++ Map("hoodie.clean.policy" -> "KEEP_LATEST_COMMITS", "hoodie.clean.commits.retained" -> "1"), None)
  midClient.clean()
  midClient.close()
  // More versions before the cutoff, for KEEP_LATEST_BY_HOURS to clean.
  write("upsert", Seq(a(1), a(2), b(1)))
  write("upsert", Seq(a(1), b(1)))
  if (version < 8) {
    // Layout 1 records no completion time; Java reads it from the instant
    // file's modification time, formatted in the JVM's zone, and places log
    // files by it. Stamp the files written so far a second after their
    // instant time read as UTC, the zone Java plans in below, so that the
    // zone switch does not move the logs to later file slices.
    val format = new java.text.SimpleDateFormat("yyyyMMddHHmmssSSS")
    format.setTimeZone(TimeZone.getTimeZone("UTC"))
    for (file <- new java.io.File(s"$table/.hoodie").listFiles if file.getName.matches("\\d{17}\\..*")) {
      file.setLastModified(format.parse(file.getName.take(17)).getTime + 1000)
    }
  }
  setTimezone(table, "UTC")
  TimeZone.setDefault(TimeZone.getTimeZone("UTC"))
  write("upsert", Seq(a(1), a(3), b(2), a(5)))
  write("insert_overwrite", Seq(b(9), b(10)))
  write("delete_partition", Seq(c(1)), Map("hoodie.datasource.write.partitions.to.delete" -> "c"))
  write("upsert", Seq(a(1), a(6)))
  write("upsert", Seq(a(2)))
  if (tableType == "MERGE_ON_READ") {
    // Scheduled but not run: a pending compaction the clean must leave alone.
    val scheduleOnly = Map("hoodie.compact.inline" -> "false", "hoodie.compact.schedule.inline" -> "true")
    write("upsert", Seq(a(1), a(7)), scheduleOnly)
    write("upsert", Seq(a(1), a(8)), scheduleOnly)
  }

  val policies = Seq(
    "KEEP_LATEST_COMMITS" -> Map("hoodie.clean.commits.retained" -> "2"),
    "KEEP_LATEST_FILE_VERSIONS" -> Map("hoodie.clean.fileversions.retained" -> "1"),
    "KEEP_LATEST_BY_HOURS" -> Map("hoodie.clean.hours.retained" -> "4"))
  for ((policy, conf) <- policies) {
    val copy = s"$out/$name/work_$policy"
    FileUtils.copyDirectory(new java.io.File(table), new java.io.File(copy))
    val client = HoodieCLIUtils.createHoodieWriteClient(spark, s"file://$copy",
      opts ++ conf + ("hoodie.clean.policy" -> policy), None)
    val instant = client.scheduleTableService(Option.empty(), TableServiceType.CLEAN)
    client.close()
    require(instant.isPresent, s"$name: Java planned no clean under $policy")
    val ts = instant.get
    val timeline = if (version >= 8) s"$copy/.hoodie/timeline" else s"$copy/.hoodie"
    Files.copy(Paths.get(s"$timeline/$ts.clean.requested"), Paths.get(s"$out/$name/$policy.clean.requested"),
      StandardCopyOption.REPLACE_EXISTING)
    Files.write(Paths.get(s"$out/$name/$policy.instant"), (ts + "\n").getBytes)
    FileUtils.deleteDirectory(new java.io.File(copy))
  }
}

// One case per JVM: the instant generator never goes back in time within a
// JVM, so a second case starting in UTC-12 would wait out the 12 hours.
val Array(version, kind) = sys.env("CASE").stripPrefix("v").split("_")
runCase(sys.env("CASE"), version.toInt, if (kind == "mor") "MERGE_ON_READ" else "COPY_ON_WRITE")
System.exit(0)
