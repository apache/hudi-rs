# `v6_upgraded_history`

A merge-on-read table (record key `id`, ordering field `ts`) that Spark 3.5 wrote at table version
6 with Hudi 0.15.0: 24 upserts with `hoodie.keep.min.commits=4`, `hoodie.keep.max.commits=6`,
`hoodie.commits.archival.batch=2`, `hoodie.archive.merge.enable=false`,
`hoodie.clean.commits.retained=2` and `hoodie.logfile.max.size=1024`, leaving four archive files.
Hudi 1.1.1 then upserted once (the upgrade) and nine more times with inline compaction every two
delta commits, `hoodie.keep.min.commits=4`, `hoodie.keep.max.commits=5` and cleaning off.

The upgrade copies the version 6 archive into the LSM history newest archive file first, in
batches, and names each history file by its batch's first and last rows. A batch that spans two
archive files can get a name that is neither its minimum nor its maximum:
`20261225102408064_20261225102355118_0.parquet` holds instants from `20261225102340123` to
`20261225102413313`.

Spark reads the table as `k0 209 209.0`, `k1 207 207.0`, `k2 208 208.0`, `k9 100 9.0`
(`id ts fare`). `.crc` files are left out of the archive.
