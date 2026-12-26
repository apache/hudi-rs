// spark-shell with the Hudi bundle, OUT set to the parent directory of the table.
// The SQL writer refuses TimestampBasedKeyGenerator, so this table is written
// with the DataFrame writer.
import org.apache.spark.sql.SaveMode

val path = s"${sys.env("OUT")}/tskeygen"
Seq(("a", 1L, 1704844800000L), ("b", 1L, 1740009600000L)).toDF("id", "ts", "ems")
  .write.format("hudi").options(Map(
    "hoodie.table.name" -> "tskeygen",
    "hoodie.datasource.write.recordkey.field" -> "id",
    "hoodie.datasource.write.precombine.field" -> "ts",
    "hoodie.datasource.write.partitionpath.field" -> "ems",
    "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
    "hoodie.keygen.timebased.timestamp.type" -> "EPOCHMILLISECONDS",
    "hoodie.keygen.timebased.output.dateformat" -> "yyyy/MM/dd",
    "hoodie.keygen.timebased.timezone" -> "UTC",
    "hoodie.datasource.write.drop.partition.columns" -> "true",
    "hoodie.datasource.write.operation" -> "insert"))
  .mode(SaveMode.Overwrite).save(path)

// A log block that holds the partition column, with a value the path does not have.
val logPath = s"${sys.env("OUT")}/tslog"
val logOptions = Map(
  "hoodie.table.name" -> "tslog",
  "hoodie.datasource.write.table.type" -> "MERGE_ON_READ",
  "hoodie.datasource.write.recordkey.field" -> "id",
  "hoodie.datasource.write.precombine.field" -> "ts",
  "hoodie.datasource.write.partitionpath.field" -> "ts_str",
  "hoodie.datasource.write.keygenerator.class" -> "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
  "hoodie.keygen.timebased.timestamp.type" -> "DATE_STRING",
  "hoodie.keygen.timebased.input.dateformat" -> "yyyy-MM-dd HH:mm:ss",
  "hoodie.keygen.timebased.output.dateformat" -> "yyyy/MM/dd",
  "hoodie.keygen.timebased.timezone" -> "UTC",
  "hoodie.datasource.write.drop.partition.columns" -> "true")
Seq(("a", 1L, "2024-01-10 08:00:00"), ("b", 1L, "2025-02-20 08:00:00"), ("c", 1L, "2024-01-10 09:00:00"))
  .toDF("id", "ts", "ts_str")
  .write.format("hudi").options(logOptions)
  .option("hoodie.datasource.write.operation", "bulk_insert")
  .mode(SaveMode.Overwrite).save(logPath)
Seq(("a", 2L, "2024-01-10 10:00:00")).toDF("id", "ts", "ts_str")
  .write.format("hudi").options(logOptions)
  .option("hoodie.datasource.write.operation", "upsert")
  .mode(SaveMode.Append).save(logPath)
System.exit(0)
