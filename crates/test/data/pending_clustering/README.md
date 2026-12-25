# `pending_clustering`

Two tables (`cow.zip`, `mor.zip`) that Spark 3.5 with the Hudi 1.1.1 bundle
wrote, table version 9, record key `id`, ordering field `ts`, partition field
`p`. Each has keys `a` and `b` in one file group of `p1` and keys `c` and `d` in
one file group of `p2`. The merge-on-read table also has a second delta commit
that logs `a` and `c`, so each group has a log file.

Clustering of `p1` was then scheduled and not run, so its `.clustering.requested`
plan names the `p1` file group and nothing else:

```scala
def opts(name: String, tableType: String) = Map(
  "hoodie.table.name" -> name,
  "hoodie.datasource.write.table.type" -> tableType,
  "hoodie.datasource.write.recordkey.field" -> "id",
  "hoodie.datasource.write.precombine.field" -> "ts",
  "hoodie.datasource.write.partitionpath.field" -> "p")
Seq(("a", 1L, 1L, "p1"), ("b", 1L, 2L, "p1"), ("c", 1L, 3L, "p2"), ("d", 1L, 4L, "p2"))
  .toDF("id", "ts", "v", "p").write.format("hudi").options(opts("b3_cow", "COPY_ON_WRITE"))
  .mode("overwrite").save(cow)
spark.sql(s"call run_clustering(path => '$cow', op => 'schedule', selected_partitions => 'p1')")
// merge-on-read: the same first write with MERGE_ON_READ, then
// Seq(("a", 2L, 11L, "p1"), ("c", 2L, 33L, "p2")) upserted, then the same schedule call.
```

`.crc` files are left out of the archives. The plans' absolute `dataFilePath` and
`deltaFilePaths` were rewritten under `/tmp/b3_cow` and `/tmp/b3_mor`, keeping the
writer schema and codec; the file ids and partition paths the plans name are as Spark
wrote them.
