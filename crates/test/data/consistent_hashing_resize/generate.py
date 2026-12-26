# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Write a merge-on-read table whose bucket resize was rolled back while log files named for it stay on storage.

Usage: spark-submit --jars <hudi-spark3.5-bundle_2.12-1.2.1.jar> generate.py <last v>
  5 leaves the rollback active; 23 leaves it in the archived timeline only.
"""
import sys
from pyspark.sql import SparkSession

path = "/tmp/hudi_resize_rollback"
last = int(sys.argv[1])
spark = (SparkSession.builder.master("local[2]")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.sql.warehouse.dir", path + "_wh").config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "1").config("spark.hoodie.metadata.enable", "false").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
spark.sql("SET hoodie.spark.sql.insert.into.operation = upsert")
spark.sql(f"""CREATE TABLE t (id INT, v INT) USING hudi LOCATION '{path}' TBLPROPERTIES (
  type = 'mor', primaryKey = 'id', preCombineField = 'v',
  'hoodie.index.type' = 'BUCKET', 'hoodie.index.bucket.engine' = 'CONSISTENT_HASHING',
  'hoodie.bucket.index.num.buckets' = '2', 'hoodie.bucket.index.max.num.buckets' = '8',
  'hoodie.clustering.plan.strategy.class' = 'org.apache.hudi.client.clustering.plan.strategy.SparkConsistentBucketClusteringPlanStrategy',
  'hoodie.clustering.execution.strategy.class' = 'org.apache.hudi.client.clustering.run.strategy.SparkConsistentBucketClusteringExecutionStrategy',
  'hoodie.clustering.updates.strategy' = 'org.apache.hudi.client.clustering.update.strategy.SparkConsistentBucketDuplicateUpdateStrategy',
  'hoodie.parquet.max.file.size' = '1024', 'hoodie.parquet.small.file.limit' = '0',
  'hoodie.index.bloom.num_entries' = '100', 'hoodie.bloom.index.filter.dynamic.max.entries' = '100',
  'hoodie.compact.inline.max.delta.commits' = '1', 'hoodie.clean.commits.retained' = '1',
  'hoodie.keep.min.commits' = '3', 'hoodie.keep.max.commits' = '4')""")

def show(step):
    spark.sql("REFRESH TABLE t")
    print(step, spark.sql("SELECT count(*) AS n, count(DISTINCT id) AS ids FROM t").collect()[0])

spark.sql("INSERT INTO t SELECT CAST(id AS INT), 1 FROM range(100)")
spark.sql("INSERT INTO t SELECT CAST(id AS INT), 2 FROM range(10)")
spark.sql("CALL run_clustering(table => 't', op => 'schedule')").collect()
instant = spark.sql("CALL show_clustering(table => 't')").collect()[0][0]
print("resize", instant)
spark.sql("INSERT INTO t SELECT CAST(id AS INT), 3 FROM range(100)")
show("written while the resize is pending:")
spark.sql(f"CALL rollback_to_instant(table => 't', instant_time => '{instant}')")
show("resize rolled back:")
for v in range(4, last + 1):
    spark.sql(f"INSERT INTO t SELECT CAST(id AS INT), {v} FROM range(10)")
show(f"written up to v={last}:")
print("rows by v:", spark.sql("SELECT v, count(*) AS n, min(id) AS low, max(id) AS high FROM t GROUP BY v ORDER BY v").collect())
print("greatest v by id:", spark.sql("SELECT v, count(*) AS n, min(id) AS low, max(id) AS high FROM (SELECT id, max(v) AS v FROM t GROUP BY id) GROUP BY v ORDER BY v").collect())
spark.stop()
