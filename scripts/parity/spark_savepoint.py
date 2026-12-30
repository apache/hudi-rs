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

--op show writes the completed savepoint times as a JSON array to --out;
create, rollback and delete fail the run when the procedure returns false.
"""

import argparse
import json
import sys

from pyspark.sql import SparkSession


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", required=True)
    parser.add_argument(
        "--op", required=True, choices=["show", "create", "rollback", "delete"]
    )
    parser.add_argument("--instant", default="")
    parser.add_argument("--user", default="")
    parser.add_argument("--comments", default="")
    parser.add_argument("--out")
    parser.add_argument(
        "--auto-upgrade",
        action="store_true",
        help="let rollback_to_savepoint upgrade a version 8 table, as it does by default",
    )
    parser.add_argument(
        "--record-index",
        action="store_true",
        help="enable the record index in the session; a rollback drops it otherwise",
    )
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
        .config("hoodie.write.auto.upgrade", str(args.auto_upgrade).lower())
        .config(
            "hoodie.metadata.global.record.level.index.enable",
            str(args.record_index).lower(),
        )
        .getOrCreate()
    )
    path = args.path
    if args.op == "show":
        rows = spark.sql(f"CALL show_savepoints(path => '{path}')").collect()
        with open(args.out, "w") as f:
            json.dump(sorted(row[0] for row in rows), f)
        result = True
    elif args.op == "create":
        result = spark.sql(
            f"CALL create_savepoint(path => '{path}', commit_time => '{args.instant}', "
            f"user => '{args.user}', comments => '{args.comments}')"
        ).collect()[0][0]
    elif args.op == "rollback":
        result = spark.sql(
            f"CALL rollback_to_savepoint(path => '{path}', instant_time => '{args.instant}')"
        ).collect()[0][0]
    else:
        result = spark.sql(
            f"CALL delete_savepoint(path => '{path}', instant_time => '{args.instant}')"
        ).collect()[0][0]
    spark.stop()
    if not result:
        print(f"savepoint {args.op} returned false", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
