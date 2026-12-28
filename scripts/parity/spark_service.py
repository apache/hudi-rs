#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
"""Run a Hudi table service via Spark SQL CALL procedures (parity harness)."""
import argparse
import sys

from pyspark.sql import SparkSession

# A Spark write that compacts the metadata table inline fails with the 1.2.1
# Hudi bundle specifically (in `HoodieMetadataPayload`), on a Spark-only table
# too, so the clustering procedures keep the metadata table from compacting.
NO_INLINE_METADATA_COMPACTION = "hoodie.metadata.compact.max.delta.commits=1000"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", required=True)
    parser.add_argument(
        "--service",
        required=True,
        choices=[
            "compact",
            "compact-schedule",
            "compact-execute",
            "cluster",
            "cluster-schedule",
            "cluster-execute",
            "clean",
            "clean-pending",
        ],
    )
    parser.add_argument(
        "--instant", help="the pending instant compact-execute or cluster-execute runs"
    )
    parser.add_argument(
        "--partitions", help="partition paths a scheduled clustering selects, comma-separated"
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("parity-service")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        )
        .getOrCreate()
    )
    if args.service == "compact":
        spark.sql(
            f"CALL run_compaction(op => 'scheduleandexecute', path => '{args.path}')"
        ).show(truncate=False)
    elif args.service == "compact-schedule":
        # One delta commit is enough to plan, as the rs side's tests configure.
        spark.sql(
            f"CALL run_compaction(op => 'schedule', path => '{args.path}', "
            "options => 'hoodie.compact.inline.max.delta.commits=1')"
        ).show(truncate=False)
    elif args.service == "compact-execute":
        spark.sql(
            f"CALL run_compaction(op => 'execute', path => '{args.path}', "
            f"instants => '{args.instant}')"
        ).show(truncate=False)
    elif args.service == "cluster":
        spark.sql(
            f"CALL run_clustering(path => '{args.path}', op => 'scheduleandexecute', "
            f"options => '{NO_INLINE_METADATA_COMPACTION}')"
        ).show(truncate=False)
    elif args.service == "cluster-schedule":
        selected = f", selected_partitions => '{args.partitions}'" if args.partitions else ""
        spark.sql(
            f"CALL run_clustering(path => '{args.path}', op => 'schedule'{selected}, "
            f"options => '{NO_INLINE_METADATA_COMPACTION}')"
        ).show(truncate=False)
    elif args.service == "cluster-execute":
        instants = f", instants => '{args.instant}'" if args.instant else ""
        spark.sql(
            f"CALL run_clustering(path => '{args.path}', op => 'execute'{instants}, "
            f"options => '{NO_INLINE_METADATA_COMPACTION}')"
        ).show(truncate=False)
    elif args.service == "clean":
        # run_clean requires a catalog table name; register the path first.
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS parity_clean_target USING hudi LOCATION '{args.path}'"
        )
        spark.sql("CALL run_clean(table => 'parity_clean_target')").show(truncate=False)
        spark.sql("DROP TABLE IF EXISTS parity_clean_target")
    elif args.service == "clean-pending":
        # Runs the pending cleans only, without scheduling one.
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS parity_clean_target USING hudi LOCATION '{args.path}'"
        )
        spark.sql(
            "CALL run_clean(table => 'parity_clean_target', schedule_in_line => false)"
        ).show(truncate=False)
        spark.sql("DROP TABLE IF EXISTS parity_clean_target")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
