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
"""Run Hudi savepoint procedures via Spark SQL CALL (parity harness).

--op create fails the run when the procedure returns false.
"""

import argparse
import sys

from pyspark.sql import SparkSession


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", required=True)
    parser.add_argument("--op", required=True, choices=["create"])
    parser.add_argument("--instant", default="")
    parser.add_argument("--user", default="")
    parser.add_argument("--comments", default="")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("parity-savepoint")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config(
            "spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        )
        .getOrCreate()
    )
    path = args.path
    result = spark.sql(
        f"CALL create_savepoint(path => '{path}', commit_time => '{args.instant}', "
        f"user => '{args.user}', comments => '{args.comments}')"
    ).collect()[0][0]
    spark.stop()
    if not result:
        print(f"savepoint {args.op} returned false", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
