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
