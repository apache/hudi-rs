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
System.exit(0)
