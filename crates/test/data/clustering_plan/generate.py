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
"""Generate the clustering-plan parity fixtures with Spark and released Hudi.

Each table gets several small commits, then Java schedules (only schedules) a
clustering, so its pending plan is on the timeline for hudi-rs to compare
against. `*_limits` schedules twice with small group limits, so its first plan
leaves a partition out and its second plan excludes the first plan's file
groups. `*_mor_pending_compaction` schedules a compaction first, whose file
groups the clustering plan excludes. `*_cow_incremental` executes a
clustering that leaves a partition out, writes one other partition, then
schedules again, so the plan covers only those two partitions.

Generated with Spark 3.5.5 on Python 3.12, with hudi-spark3.5-bundle_2.12
1.1.1, except `*_cow_incremental`, generated with a bundle built from Hudi's
master branch, whose plan strategy matches release 1.2.1: 1.1 iterates an
incremental window's partitions in hash order, which 1.2 sorts.

    PYSPARK_SUBMIT_ARGS="--jars <hudi-spark3.5-bundle_2.12-1.1.1.jar> pyspark-shell" \
      python generate.py <output dir> 6,8,9

then, from the output directory, each table is zipped with its directory as
the top-level entry and `.crc` files removed:
`find . -name '*.crc' -delete; for t in */; do zip -9 -qr "${t%/}.zip" "$t"; done`.
"""

import os
import shutil
import sys

from pyspark.sql import SparkSession

OUT = sys.argv[1]
VERSIONS = [int(v) for v in sys.argv[2].split(",")] if len(sys.argv) > 2 else [6, 8, 9]

spark = (
    SparkSession.builder.appName("clustering-fixtures")
    .master("local[2]")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.default.parallelism", "2")
    .getOrCreate()
)

CITIES = ["sf", "nyc", "chennai"]


def rows(start, n, partitioned, fare=1.0):
    out = []
    for i in range(start, start + n):
        out.append((f"id-{i:06d}", i, f"rider-{i % 97}", fare * i, CITIES[i % 3] if partitioned else "x"))
    return out


def write(path, name, table_type, version, data, op, partitioned):
    df = spark.createDataFrame(data, ["uuid", "ts", "rider", "fare", "city"])
    if not partitioned:
        df = df.drop("city")
    opts = {
        "hoodie.table.name": name,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.recordkey.field": "uuid",
        "hoodie.datasource.write.precombine.field": "ts",
        "hoodie.datasource.write.operation": op,
        "hoodie.write.table.version": str(version),
        "hoodie.write.auto.upgrade": "false",
        # One new file group per partition per insert commit.
        "hoodie.parquet.small.file.limit": "0",
        "hoodie.insert.shuffle.parallelism": "1",
        "hoodie.upsert.shuffle.parallelism": "1",
        "hoodie.metadata.enable": "true",
        "hoodie.compact.inline": "false",
        "hoodie.clean.automatic": "false",
        "hoodie.archive.automatic": "false",
        # Keep the parquet files small: the default bloom filter dominates them.
        "hoodie.index.bloom.num_entries": "100",
        "hoodie.metadata.index.column.stats.enable": "false",
        "hoodie.metadata.index.partition.stats.enable": "false",
    }
    if partitioned:
        opts["hoodie.datasource.write.partitionpath.field"] = "city"
        opts["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.SimpleKeyGenerator"
    else:
        opts["hoodie.datasource.write.partitionpath.field"] = ""
        opts["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
    mode = "overwrite" if op == "init" else "append"
    if op == "init":
        opts["hoodie.datasource.write.operation"] = "insert"
    df.write.format("hudi").options(**opts).mode(mode).save(path)


def build(version, name, table_type, partitioned, upsert, pending_compaction, cluster_opts, schedule_twice=False,
          incremental=False):
    path = os.path.join(OUT, name)
    shutil.rmtree(path, ignore_errors=True)
    start = 0
    # Different row counts give distinct file sizes, so the size order is total.
    for i, n in enumerate([3, 90, 15, 240]):
        write(path, name, table_type, version, rows(start, n, partitioned), "init" if i == 0 else "insert", partitioned)
        start += n
    if upsert:
        # Updates in the first two commits' file groups: log files on MOR.
        write(path, name, table_type, version, rows(0, 3, partitioned, 2.0) + rows(3, 20, partitioned, 2.0), "upsert", partitioned)
        write(path, name, table_type, version, rows(1, 2, partitioned, 3.0), "upsert", partitioned)
    if pending_compaction:
        spark.sql(f"CALL run_compaction(op => 'schedule', path => '{path}')").show(truncate=False)
    opt = ",".join(f"{k}={v}" for k, v in cluster_opts.items())
    if incremental:
        # A completed clustering whose plan leaves a partition out, then a
        # commit to one other partition: the next schedule's window is those two.
        spark.sql(f"CALL run_clustering(path => '{path}', op => 'scheduleandexecute', options => '{opt}')").show(truncate=False)
        nyc = [r for r in rows(start, 60, partitioned) if r[4] == "nyc"]
        write(path, name, table_type, version, nyc, "insert", partitioned)
    q = f"CALL run_clustering(path => '{path}', op => 'schedule'" + (f", options => '{opt}'" if opt else "") + ")"
    print(q)
    spark.sql(q).show(truncate=False)
    if schedule_twice:
        spark.sql(q).show(truncate=False)
    neutralize_plan_paths(path)


def neutralize_plan_paths(path):
    """Java writes absolute paths into a clustering plan; replace the output
    directory with /data/hudi/ so the fixtures do not carry the machine's
    paths, re-encoding with Java's own writer."""
    jvm = spark._jvm
    cls = jvm.org.apache.hudi.avro.model.HoodieRequestedReplaceMetadata().getClass()
    old = os.path.dirname(os.path.abspath(path)) + "/"
    timeline = os.path.join(path, ".hoodie")
    for dirpath, _, names in os.walk(timeline):
        if "metadata" in os.path.relpath(dirpath, timeline).split(os.sep):
            continue
        for name in names:
            if not name.endswith((".clustering.requested", ".replacecommit.requested")):
                continue
            f = os.path.join(dirpath, name)
            if os.path.getsize(f) == 0:
                continue
            data = jvm.java.nio.file.Files.readAllBytes(jvm.java.io.File(f).toPath())
            reader = jvm.org.apache.avro.file.DataFileReader(
                jvm.org.apache.avro.file.SeekableByteArrayInput(data),
                jvm.org.apache.avro.specific.SpecificDatumReader(cls))
            metadata = reader.next()
            reader.close()
            plan = metadata.getClusteringPlan()
            if plan is None:
                continue
            groups = plan.getInputGroups()
            for gi in range(groups.size()):
                slices = groups.get(gi).getSlices()
                for si in range(slices.size()):
                    s = slices.get(si)
                    if s.getDataFilePath():
                        s.setDataFilePath(s.getDataFilePath().replace(old, "/data/hudi/"))
                    deltas = jvm.java.util.ArrayList()
                    src = s.getDeltaFilePaths()
                    for di in range(src.size()):
                        deltas.add(src.get(di).replace(old, "/data/hudi/"))
                    s.setDeltaFilePaths(deltas)
            out = jvm.org.apache.hudi.common.table.timeline.TimelineMetadataUtils.serializeAvroMetadata(metadata, cls).get()
            with open(f, "wb") as fh:
                fh.write(bytes(out))


LIMITS = {
    "hoodie.clustering.plan.strategy.max.bytes.per.group": "11500",
    "hoodie.clustering.plan.strategy.target.file.max.bytes": "5000",
    "hoodie.clustering.plan.strategy.max.num.groups": "4",
}

for v in VERSIONS:
    build(v, f"v{v}_cow", "COPY_ON_WRITE", True, False, False, {})
    build(v, f"v{v}_cow_nonpart", "COPY_ON_WRITE", False, False, False, {})
    build(v, f"v{v}_cow_limits", "COPY_ON_WRITE", True, False, False, LIMITS, schedule_twice=True)
    build(v, f"v{v}_mor", "MERGE_ON_READ", True, True, False, {})
    build(v, f"v{v}_mor_pending_compaction", "MERGE_ON_READ", True, True, True, {})
    build(v, f"v{v}_cow_incremental", "COPY_ON_WRITE", True, False, False, LIMITS, incremental=True)

spark.stop()
