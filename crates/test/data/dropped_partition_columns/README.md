# `dropped_partition_columns`

Tables that Spark 3.5.10 with the Hudi 1.1.1 bundle wrote with
`hoodie.datasource.write.drop.partition.columns=true`, table version 9. Spark
reads every partition column back as a string.

| Table | Partition paths | Rows Spark returns |
| --- | --- | --- |
| `cow`, `mor` | `yr=2024/dt=2024-01-10`, `yr=2025/dt=2025-02-20` | `a, 2, 2024, 2024-01-10` and `b, 1, 2025, 2025-02-20` |
| `nulls` | `yr=2024`, `yr=__HIVE_DEFAULT_PARTITION__` | `a, 1, 2024` and `b, 1, NULL` |
| `slash` | `2024/01/10`, `2025/02/20` | `a, 1, 2024/01/10` and `b, 1, 2025/02/20` |
| `custom` | `ems=20240110`, `ems=20250220` | `a, 1, 20240110` and `b, 1, 20250220` |
| `tskeygen` | `2024/01/10`, `2025/02/20` | `a, 1, 2024/01/10` and `b, 1, 2025/02/20` |
| `slashdate` | `2024/01/10`, `2025/02/20` | `a, 1, 2024-01-10` and `b, 1, 2025-02-20` |
| `tslog` | `2024/01/10`, `2025/02/20` | `a, 2, 2024/01/10`, `b, 1, 2025/02/20` and `c, 1, 2024/01/10` |

`mor` has a log file in the 2024 partition. So has `tslog`, where the log block
holds `ts_str` of `a` as `2024-01-10 10:00:00`. `slashdate` and `tslog` are from
the Hudi 1.2.1 bundle, which reads a slash separated date back with dashes.
[generate.sql](generate.sql) wrote the tables with `spark-sql`, except `tskeygen`
and `tslog`, which [generate.scala](generate.scala) wrote with `spark-shell`.
`.crc` files are left out of the archives.
