# `lsm_history_spark`

The LSM history (`.hoodie/timeline/history`) of a merge-on-read table that
Spark 3.5.5 with Hudi 1.1.1 wrote: twelve upserts with inline compaction every
three delta commits, one retained commit and archival keeping two to three
instants, so delta commits, compaction commits and cleans are archived across
six history files. `archived.txt` lists the archived instants as Java's
`HoodieArchivedTimeline` reads them back: requested time, completion time and
action.

`generate.scala` regenerates both: run it in `spark-shell` with the
`hudi-spark3.5-bundle_2.12` 1.1.1 jar and `OUT` set to an empty directory, then
copy `$OUT/table/.hoodie/timeline/history` (without the `.crc` files) to
`history/` and `$OUT/archived.txt` here.
