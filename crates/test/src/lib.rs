/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

use arrow_array::{BooleanArray, Float64Array, Int32Array, RecordBatch};
use std::collections::hash_map::DefaultHasher;
use std::fs;
use std::hash::{Hash, Hasher};
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::UNIX_EPOCH;
use strum_macros::{AsRefStr, EnumIter, EnumString};
use tempfile::{Builder as TempDirBuilder, tempdir};
use url::Url;
use zip::ZipArchive;

pub mod gold;
pub mod gold_options;
pub mod util;
pub mod variant;

#[cfg(feature = "datafusion")]
pub mod v9_verification;

static EXTRACT_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum TableFormat {
    Cow,
    MorParquet,
    MorAvro,
}

impl TableFormat {
    fn table_type(self) -> &'static str {
        match self {
            Self::Cow => "cow",
            Self::MorParquet | Self::MorAvro => "mor",
        }
    }

    fn log_format(self) -> Option<&'static str> {
        match self {
            Self::Cow => None,
            Self::MorParquet => Some("parquet"),
            Self::MorAvro => Some("avro"),
        }
    }
}

const COW: &[TableFormat] = &[TableFormat::Cow];
const MOR_AVRO: &[TableFormat] = &[TableFormat::MorAvro];
const MOR_PARQUET: &[TableFormat] = &[TableFormat::MorParquet];
const COW_AND_MOR_AVRO: &[TableFormat] = &[TableFormat::Cow, TableFormat::MorAvro];
const COW_AND_MOR_PARQUET: &[TableFormat] = &[TableFormat::Cow, TableFormat::MorParquet];

pub fn extract_test_table(zip_path: &Path) -> PathBuf {
    let _lock = EXTRACT_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .expect("fixture extraction lock should not be poisoned");

    let target_dir = cached_extract_dir(zip_path);
    if target_dir.exists() {
        return target_dir;
    }

    let cache_root = target_dir
        .parent()
        .expect("fixture cache path should have a parent");
    fs::create_dir_all(cache_root)
        .unwrap_or_else(|e| panic!("create fixture cache {}: {e}", cache_root.display()));
    let temp_dir = TempDirBuilder::new()
        .prefix("extract-")
        .tempdir_in(cache_root)
        .unwrap_or_else(|e| panic!("create temp fixture dir in {}: {e}", cache_root.display()));

    extract_zip_to_dir(zip_path, temp_dir.path());

    match fs::rename(temp_dir.path(), &target_dir) {
        Ok(()) => target_dir,
        Err(_) if target_dir.exists() => target_dir,
        Err(e) => panic!(
            "move extracted fixture {} to {}: {e}",
            temp_dir.path().display(),
            target_dir.display()
        ),
    }
}

/// Extracts a fixture into a unique temp directory.
///
/// Use this only for tests that mutate the extracted table in place. Normal
/// readers should use [`extract_test_table`], which reuses a bounded fixture
/// cache keyed by zip path and metadata.
///
/// The returned [`FreshTable`] owns the temp directory and deletes it on drop,
/// so a test that keeps the value for its lifetime leaves nothing behind. Bind
/// it to a variable that lives as long as the table it points at.
pub fn extract_test_table_fresh(zip_path: &Path) -> FreshTable {
    let temp_dir = tempdir().expect("create temp fixture dir");
    let target_dir = temp_dir.path().to_path_buf();
    extract_zip_to_dir(zip_path, &target_dir);
    FreshTable {
        _dir: std::sync::Arc::new(temp_dir),
        path: target_dir,
    }
}

/// A fresh fixture extraction that deletes its temp directory when dropped.
///
/// Dereferences to the directory path, so it can stand in wherever the path
/// string was used before. Keep it alive for as long as the extracted table is
/// read or written; dropping the last clone removes the files. [`Self::join`]
/// returns a path into the same extraction while keeping it alive.
#[derive(Debug, Clone)]
pub struct FreshTable {
    _dir: std::sync::Arc<tempfile::TempDir>,
    path: PathBuf,
}

impl FreshTable {
    /// A path inside this extraction, keeping the directory alive as long as the
    /// returned value is held.
    pub fn join<P: AsRef<Path>>(&self, path: P) -> FreshTable {
        FreshTable {
            _dir: self._dir.clone(),
            path: self.path.join(path),
        }
    }

    /// The extracted directory, as a string, matching what the fixture path
    /// helpers returned before this type existed.
    pub fn as_str(&self) -> &str {
        self.path.to_str().expect("fixture path is valid UTF-8")
    }

    /// The extracted directory as a [`Path`].
    pub fn as_path(&self) -> &Path {
        &self.path
    }
}

impl std::ops::Deref for FreshTable {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<Path> for FreshTable {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<std::ffi::OsStr> for FreshTable {
    fn as_ref(&self) -> &std::ffi::OsStr {
        self.path.as_os_str()
    }
}

impl std::fmt::Display for FreshTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A fresh copy of a table that Spark (Hudi 1.1.1) wrote and then scheduled,
/// but did not run, a clustering of partition `p1` on: keys `a` and `b` in the
/// planned file group of `p1`, keys `c` and `d` in the one file group of `p2`.
/// `mor` selects the merge-on-read copy, which also has a log file in each
/// group. See `data/pending_clustering/README.md`.
///
/// The returned [`FreshTable`] owns the temp copy and deletes it on drop.
pub fn pending_clustering_table_fresh(mor: bool) -> FreshTable {
    let (zip, table) = if mor {
        ("mor.zip", "b3_mor")
    } else {
        ("cow.zip", "b3_cow")
    };
    let zip_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("data")
        .join("pending_clustering")
        .join(zip);
    extract_test_table_fresh(&zip_path).join(table)
}

/// The wall-clock time each file of a fixture zip was last modified at, where
/// it was written: `[year, month, day, hour, minute, second]`, keyed by the
/// file's path inside the zip. Extraction does not restore modification times.
///
/// The extended-timestamp field gives the instant to the second and the DOS
/// field the writer's local time to two seconds; their difference, rounded to
/// a quarter hour, is the writer's UTC offset. A layout 1 timeline takes an
/// instant's completion time from that wall-clock time, so a test that sets
/// it as the host's local time reproduces the writer's timeline on any host.
pub fn zip_modification_wall_clock_times(zip_path: &Path) -> Vec<(PathBuf, [u32; 6])> {
    let archive =
        fs::read(zip_path).unwrap_or_else(|e| panic!("read fixture {}: {e}", zip_path.display()));
    let mut zip = ZipArchive::new(Cursor::new(archive))
        .unwrap_or_else(|e| panic!("open fixture zip {}: {e}", zip_path.display()));
    let mut times = Vec::new();
    for index in 0..zip.len() {
        let entry = zip
            .by_index(index)
            .unwrap_or_else(|e| panic!("read entry {index} of {}: {e}", zip_path.display()));
        if entry.is_dir() {
            continue;
        }
        let (Some(path), Some(dos)) = (entry.enclosed_name(), entry.last_modified()) else {
            continue;
        };
        let Some(utc) = entry.extra_data_fields().find_map(|field| match field {
            zip::ExtraField::ExtendedTimestamp(ts) => ts.mod_time(),
            _ => None,
        }) else {
            continue;
        };
        let utc = i64::from(utc);
        let dos_seconds = days_from_civil(
            i64::from(dos.year()),
            i64::from(dos.month()),
            i64::from(dos.day()),
        ) * 86_400
            + i64::from(dos.hour()) * 3_600
            + i64::from(dos.minute()) * 60
            + i64::from(dos.second());
        let offset = ((dos_seconds - utc) as f64 / 900.0).round() as i64 * 900;
        let wall = utc + offset;
        let (year, month, day) = civil_from_days(wall.div_euclid(86_400));
        let second_of_day = wall.rem_euclid(86_400) as u32;
        times.push((
            path,
            [
                year as u32,
                month,
                day,
                second_of_day / 3_600,
                second_of_day / 60 % 60,
                second_of_day % 60,
            ],
        ));
    }
    times
}

/// Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's
/// `days_from_civil`).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The inverse of [`days_from_civil`].
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_index + 2) / 5 + 1) as u32;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    } as u32;
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// A merge-on-read table Spark wrote at table version 6 with Hudi 0.15.0,
/// upgraded by Hudi 1.1.1, then written nine more times. The upgrade left a
/// history file named by its first and last rows, newer first. See
/// `data/v6_upgraded_history/README.md`.
pub fn v6_upgraded_history_table() -> PathBuf {
    let zip_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("data")
        .join("v6_upgraded_history")
        .join("mor.zip");
    extract_test_table(&zip_path).join("v6_upgraded_mor")
}

fn cached_extract_dir(zip_path: &Path) -> PathBuf {
    let zip_path = zip_path
        .canonicalize()
        .unwrap_or_else(|e| panic!("canonicalize fixture {}: {e}", zip_path.display()));
    let metadata = fs::metadata(&zip_path)
        .unwrap_or_else(|e| panic!("stat fixture {}: {e}", zip_path.display()));
    let modified = metadata
        .modified()
        .ok()
        .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();

    let mut hasher = DefaultHasher::new();
    zip_path.hash(&mut hasher);
    metadata.len().hash(&mut hasher);
    modified.hash(&mut hasher);

    std::env::temp_dir()
        .join("hudi-rs-test-fixtures")
        .join(format!("{:016x}", hasher.finish()))
}

fn extract_zip_to_dir(zip_path: &Path, target_dir: &Path) {
    let archive =
        fs::read(zip_path).unwrap_or_else(|e| panic!("read fixture {}: {e}", zip_path.display()));
    let mut zip = ZipArchive::new(Cursor::new(archive))
        .unwrap_or_else(|e| panic!("open fixture zip {}: {e}", zip_path.display()));
    zip.extract(target_dir).unwrap_or_else(|e| {
        panic!(
            "extract fixture {} to {}: {e}",
            zip_path.display(),
            target_dir.display()
        )
    });
}

#[allow(dead_code)]
#[derive(Debug, EnumString, AsRefStr, EnumIter)]
pub enum QuickstartTripsTable {
    #[strum(serialize = "v6_trips_8i1u")]
    V6Trips8I1U,
    #[strum(serialize = "v6_trips_8i3d")]
    V6Trips8I3D,
    #[strum(serialize = "v8_trips_8i3u1d")]
    V8Trips8I3U1D,
    #[strum(serialize = "v9_trips_lance")]
    V9TripsLance,
    /// v9 MOR table, 8 inserts + 4 updates, COMMIT_TIME_ORDERING.
    /// Schema: id INT, name STRING, age INT, ts STRING, city STRING (partitioned by city)
    /// Commit 1: INSERT 8 rows → base .parquet per partition
    /// Commit 2: UPSERT 4 rows (ids 1,3,5,7) → .log files
    #[strum(serialize = "v9_mor_8i4u_commit_time")]
    V9Mor8I4UCommitTime,
    /// v9 MOR non-partitioned table, 3 commits (insert + merge-delete + merge-update).
    /// Schema: id INT, name STRING, price DOUBLE, ts LONG (non-partitioned)
    /// Commit 1: INSERT 7 rows (ids 0-6) → base .parquet
    /// Commit 2: MERGE INTO DELETE 3 rows (ids 0,1,2) → .log file 1 (delete block)
    /// Commit 3: MERGE INTO UPDATE 3 rows (ids 4,5,6) → .log file 2 (avro data block)
    #[strum(serialize = "v9_mor_nonpart_3commits")]
    V9MorNonpart3Commits,
    /// v9 MOR non-partitioned, base file written by COMPACTION so it carries
    /// records from three commits at once.
    ///
    /// Schema: ts LONG, uuid STRING, rider STRING, fare DOUBLE (non-partitioned).
    /// Timeline (see the sibling `.sql`):
    ///   `20260807223522627` deltacommit — INSERT a, b, c, d
    ///   `20260807223526409` deltacommit — UPDATE a  → log
    ///   `20260807223528666` deltacommit — UPDATE b  → log
    ///   `20260807223529164` **commit**  — inline COMPACTION; the base file it
    ///       writes holds a@…526409, b@…528666, c@…522627, d@…522627
    ///   `20260807223530452` deltacommit — UPDATE c  → log
    ///   `20260807223531562` deltacommit — UPDATE d  → log
    ///
    /// Exists so an incremental read has a base file whose records span the
    /// window boundary: admitting the file must not admit every record in it.
    #[strum(serialize = "v9_mor_compacted_incremental")]
    V9MorCompactedIncremental,
    /// v8 MOR non-partitioned, four delta commits, for incremental windows whose
    /// bounds land on a commit's requested or completion time.
    ///
    /// Schema: ts LONG, uuid STRING, rider STRING, fare DOUBLE (non-partitioned).
    /// Table version 8, timeline layout v2 — so every completed instant is named
    /// `{requested}_{completion}` and the two differ. That is what makes the
    /// boundary cases expressible; a v6 table has no completion time to disagree
    /// about.
    ///
    ///   `20260808010716256_20260808010719396` INSERT a, b, c, d
    ///   `20260808010720902_20260808010722082` UPDATE a
    ///   `20260808010723246_20260808010723734` UPDATE b   <- the pivot
    ///   `20260808010724567_20260808010724916` UPDATE c
    ///
    /// `gold_incremental/` holds what Hudi returns for four windows placed
    /// around that third commit: between commits, starting on its requested
    /// time, starting on its completion time, and spanning requested to
    /// completion.
    #[strum(serialize = "v8_mor_boundary_windows")]
    V8MorBoundaryWindows,
    /// v9 MOR non-partitioned, log-only with compacted log block (5 log files).
    #[strum(serialize = "table_log_compaction")]
    MorLayoutLogCompaction,
    /// v9 MOR non-partitioned, log-only (3 log files: insert + update + delete).
    #[strum(serialize = "table_log_only")]
    MorLayoutLogOnly,
    /// v9 MOR non-partitioned, base + 2 log files (update + delete), all column types.
    #[strum(serialize = "table_column_projection")]
    MorLayoutColumnProjection,
    /// v9 MOR non-partitioned, base + 3 log files (update + delete + update), all data types.
    #[strum(serialize = "table_all_data_types")]
    MorLayoutAllDataTypes,
    /// v9 MOR non-partitioned, base + 1 log file containing NULL container elements.
    /// Schema: id INT, arr_null_elem ARRAY<INT>, map_null_val MAP<STRING,INT>,
    /// st_null_field STRUCT<a INT, b STRING>, arr_empty ARRAY<STRING>,
    /// map_empty MAP<STRING,INT>, emptyinit_arr ARRAY<INT>, ts LONG
    /// Commit 1: INSERT 12 rows (ids 1-12) → base .parquet
    /// Commit 2: UPDATE id=1 SET arr_null_elem = array(1, NULL, 3), ts = 101 → .log file
    /// (avro data block whose array carries a NULL element)
    #[strum(serialize = "table_null_containers")]
    MorLayoutNullContainers,
    /// v9 MOR non-partitioned, base + 2 AVRO log files with a CORRUPT tail block.
    ///
    /// Provenance: hudi-internal `TestMORFileSliceLayoutsFixturesV2`
    /// (commit 309a0b287e), self-validating generator that asserts the log
    /// layout before dumping gold.
    /// Schema: key STRING, ts LONG, value STRING, num INT (non-partitioned).
    /// Layout: base .parquet + log.1 (AVRO data block) + log.2 (AVRO data block
    /// followed by appended garbage bytes forming a CORRUPT tail block).
    /// Semantics: the corrupt tail block is skipped during log scan
    /// (`total_corrupt_log_blocks >= 1`) and the valid data is read intact.
    /// gold_data = Spark `SELECT *` snapshot, 4 rows.
    #[strum(serialize = "table_corrupt_tail_block")]
    MorLayoutCorruptTailBlock,
    /// v9 MOR non-partitioned, base + 3 PARQUET-format log files.
    ///
    /// Provenance: hudi-internal `TestMORFileSliceLayoutsFixturesV2`
    /// (commit 309a0b287e); written with `hoodie.logfile.data.block.format=parquet`.
    /// Schema: key STRING, ts LONG, value STRING, num INT (non-partitioned).
    /// Layout: base .parquet + log.1/log.2 (PARQUET_DATA_BLOCK) + log.3
    /// (DELETE block).
    /// Semantics: parquet log blocks are decoded and merged, delete block
    /// applied. gold_data = Spark `SELECT *` snapshot, 3 rows.
    #[strum(serialize = "table_parquet_log_block")]
    MorLayoutParquetLogBlock,
    /// v9 MOR non-partitioned, base + 1 AVRO log file carrying a PARTIAL-update
    /// data block (`IS_PARTIAL=true` block header).
    ///
    /// Provenance: hudi-internal `TestMORFileSliceLayoutsFixturesV2`
    /// (commit 309a0b287e); MERGE INTO updating a column subset with partial
    /// updates enabled.
    /// Schema: key STRING, ts LONG, value STRING, num INT (non-partitioned).
    /// Layout: base .parquet + log.1 (AVRO data block, `IS_PARTIAL=true`).
    /// Semantics: hudi-rs applies IS_PARTIAL / KEEP_VALUES blocks by overlaying
    /// the updated column subset onto the prior record (the D7 refuse-loudly gap
    /// is now closed). gold_data = Spark `SELECT *` snapshot, 4 rows (the
    /// merge-correct truth the applied result must match).
    #[strum(serialize = "table_partial_update")]
    MorLayoutPartialUpdate,
    /// v9 MOR non-partitioned, EVENT_TIME_ORDERING, where two PARTIAL-update log
    /// blocks touch the same key and the second one LOSES the ordering.
    ///
    /// Provenance: `table_partial_update_event_time.sql` beside this zip
    /// (Spark 3.5.3 / Hudi 1.2.0-SNAPSHOT). MERGE INTO writes a partial block
    /// when the table is MOR, the operation is an upsert, and the update touches
    /// a strict subset of the columns.
    /// Schema: id INT, ts LONG, a STRING, b STRING (non-partitioned).
    /// Layout: base .parquet (2 rows at ts 100) + log.1 (partial update of
    /// `ts`,`a`) + log.1 (partial update of `ts`,`b`).
    /// Semantics: each key folds in the opposite direction. `id=1` takes its
    /// second update BELOW the first (200 < 300), so the earlier record wins and
    /// still absorbs `b` from the loser; `id=2` takes its second update above
    /// (300 > 200), so the later record wins and absorbs `a`. Either way the
    /// column only the LOSING record carries must survive, which is what
    /// distinguishes a both-direction fold from one that keeps the winner whole.
    /// `table_partial_update` cannot show this: it is COMMIT_TIME_ORDERING,
    /// where the incoming record always wins and the fold is one-directional.
    /// gold_data = Spark `SELECT *` snapshot, 2 rows.
    #[strum(serialize = "table_partial_update_event_time")]
    MorPartialUpdateEventTime,
    /// v9 MOR non-partitioned, base + 1 HFILE-format log file
    /// (`HFILE_DATA_BLOCK`).
    ///
    /// Provenance: hudi-internal `TestMORFileSliceLayoutsFixturesV2`
    /// (commit 309a0b287e); written with `hoodie.logfile.data.block.format=hfile`.
    /// Schema: key STRING, ts LONG, value STRING, num INT (non-partitioned).
    /// Layout: base .parquet + log.1 (HFILE_DATA_BLOCK). The fixture carries no
    /// gold_data: it was dumped against a reader with no HFile support, where
    /// the expectation was a loud failure. This crate does read HFile (for the
    /// metadata table), so what this fixture should assert here is an open
    /// question — hence no case wired up for it yet.
    #[strum(serialize = "table_hfile_log_block")]
    MorLayoutHfileLogBlock,
    /// v9 MOR non-partitioned, one file group holding the same record key more
    /// than once — the only fixture where merging by record position and
    /// merging by record key give different answers.
    ///
    /// Provenance: `table_duplicate_keys.scala` beside this zip
    /// (Spark 3.5.3 / Hudi 1.1.1), written with `hoodie.write.record.positions`
    /// on so the log blocks carry `RECORD_POSITIONS` headers.
    /// Schema: id STRING, val STRING, ts LONG (non-partitioned).
    /// Layout: base .parquet (6 rows — k1 ×2, k2 ×3, k3 ×1, inserted in one
    /// commit without combining) + log.1 (AVRO data block, one UPSERT of k1
    /// expanded to one record per matched base row) + log.2 (DELETE block, one
    /// delete of k2 expanded to three).
    /// Semantics: Hudi's writer tags an incoming record with *every* base row
    /// its index matches. Keyed by record key those expansions collapse to one
    /// entry per key and only the first base row of each key is merged, leaving
    /// a stale k1 row and two live k2 rows (5 rows). Keyed by position each base
    /// row is merged on its own (3 rows).
    /// Two golds, both Hudi's own output: `gold_data` is the default read,
    /// `gold_positions` the same read with
    /// `hoodie.merge.use.record.positions=true`.
    #[strum(serialize = "table_duplicate_keys")]
    MorLayoutDuplicateKeys,
    /// v9 MOR non-partitioned, EVENT_TIME_ORDERING, where a log update and a
    /// delete each LOSE to the live row on ordering value.
    ///
    /// Provenance: `table_event_time_stale.sql` beside this zip
    /// (Spark 3.5.3 / Hudi 1.2.0-SNAPSHOT).
    /// Schema: ts LONG, uuid STRING, rider STRING, fare DOUBLE (non-partitioned).
    /// Layout: base .parquet (4 rows, all at ts 100) + one log file per write:
    /// `a` updated at ts 50, `b` updated at ts 200, `c` deleted at ts 50,
    /// `d` deleted at ts 300.
    /// Semantics: `a` keeps the base row and `c` survives its delete, both
    /// because the log side's ordering value sits below the live row; `b` takes
    /// its update and `d` is removed, because theirs sit above. Everywhere else
    /// the corpus only ever writes at or above the live ordering value, so
    /// nothing else in it notices if event-time ordering degrades to
    /// last-writer-wins. Both directions of both shapes live in this one
    /// fixture, so inverting a comparison does not pass either.
    /// gold_data = Spark `SELECT *` snapshot, 3 rows.
    #[strum(serialize = "table_event_time_stale")]
    MorEventTimeStale,

    // -------------------------------------------------------------------------
    // A delta commit that wrote log blocks and never completed: what a writer
    // killed mid-commit leaves behind. Its blocks must not reach the merge.
    //
    // The two versions take different routes to that answer, which is why both
    // are here. Below table version 8 the timeline records no completion times,
    // so the log-block scan itself has to check the instant's state. From
    // version 8 the completion times exist and the log file is dropped when the
    // file slice is built, so the per-block check is redundant and Java skips it
    // (`BaseHoodieLogRecordReader`, `tableVersion.lesserThan(EIGHT)`). A fixture
    // for only one version would leave the other route unexercised.
    //
    // Provenance: `table_uncommitted_log.sql` beside these zips (Spark 3.5.3 /
    // Hudi 1.2.0-SNAPSHOT). Generated normally — a base write then two updates —
    // after which the *middle* delta commit's completed timeline file was
    // deleted, leaving its `.inflight` and `.requested` and its log file behind.
    // gold_data is Spark reading the table in that state, so it is Hudi's own
    // answer to the doctored layout.
    //
    // The middle one, not the last: an orphan at the end sorts above the latest
    // committed instant, so the future-block gate discards it and the
    // completed/inflight gate is never reached. The first attempt at this
    // fixture orphaned the last commit and passed with the gate disarmed —
    // regenerate it that way and the sweep goes green proving nothing.
    //
    // Schema: ts LONG, uuid STRING, rider STRING, fare DOUBLE (non-partitioned).
    // Layout: base .parquet, 4 rows at ts 100, then two log files — the orphaned
    // update of `b` at ts 300, then the committed update of `a` at ts 200. The
    // versions name those files differently, which is the whole point: on v6
    // both are `.log.1`/`.log.2` carrying the *base* instant, so no file-level
    // check can attribute either to a delta commit and only the per-block gate
    // can exclude the orphan; on v9 each is a `.log.1` carrying its own delta
    // commit, so the orphan's file is dropped when the slice is built.
    // Semantics: `a` takes its update, `b` keeps the base row. gold_data = 4 rows.
    // The orphan's ts 300 outranks every other row, so an admitted orphan would
    // win under `preCombineField = 'ts'` — the fixture fails loudly, not silently.
    // -------------------------------------------------------------------------
    /// Table version 6: the orphaned blocks are excluded by the log-block scan's
    /// completed/inflight gate.
    #[strum(serialize = "table_uncommitted_log_v6")]
    MorUncommittedLogV6,
    /// Table version 9: the orphaned blocks are excluded when the file slice is
    /// built, with no per-block gate involved.
    #[strum(serialize = "table_uncommitted_log_v9")]
    MorUncommittedLogV9,
    /// Table version 6 MOR non-partitioned, metadata table on, with delta
    /// commits written while a compaction is scheduled and not executed.
    ///
    /// Provenance: `table_pending_compaction_v6.sql` beside this zip
    /// (Spark 3.5.5 / Hudi 1.1.1).
    /// Schema: ts LONG, uuid STRING, rider STRING, fare DOUBLE (non-partitioned).
    ///   `20261107230645098` deltacommit, INSERT a, b, c, d: base .parquet
    ///   `20261107230652758` deltacommit, UPDATE a: log on the base instant
    ///   `20261107230653491` compaction, requested only
    ///   `20261107230654610` deltacommit, UPDATE b: log on the compaction instant
    ///   `20261107230656022` deltacommit, UPDATE c: log on the compaction instant
    /// gold_data = Spark `SELECT *` snapshot: every update applied, 4 rows.
    #[strum(serialize = "table_pending_compaction_v6")]
    MorPendingCompactionV6,

    // -------------------------------------------------------------------------
    // Delete-block orderingVal wrapper-type fixtures (Task 7).
    // Each table: v9 MOR, COMMIT_TIME_ORDERING, NON_PARTITIONED, 4 rows inserted
    // (ids 1-4), ids 3 and 4 deleted via upsert with `_hoodie_is_deleted=true`.
    // After applying the DELETE log block: ids 1 and 2 remain.
    // Schema: id INT32, val STRING, ts <type-under-test> (non-partitioned).
    // Generated by gold Hudi Spark; provenance: hudi-rs-delete-fixtures.
    // -------------------------------------------------------------------------
    /// DELETE block orderingVal type: IntWrapper (Avro int).
    /// ts column is INT32; precombine values in delete block: [4, 3].
    #[strum(serialize = "table_delete_ord_int")]
    MorDeleteOrdInt,
    /// DELETE block orderingVal type: LongWrapper (Avro long).
    /// ts column is INT64; precombine values in delete block: [4000, 3000].
    #[strum(serialize = "table_delete_ord_long")]
    MorDeleteOrdLong,
    /// DELETE block orderingVal type: DoubleWrapper (Avro double).
    /// ts column is FLOAT64; precombine values in delete block: [6.0, 4.5].
    #[strum(serialize = "table_delete_ord_double")]
    MorDeleteOrdDouble,
    /// DELETE block orderingVal type: StringWrapper (Avro string).
    /// ts column is UTF8; precombine values in delete block: ["ord_4", "ord_3"].
    #[strum(serialize = "table_delete_ord_string")]
    MorDeleteOrdString,
    /// DELETE block orderingVal type: DecimalWrapper (precision=30, scale=15).
    /// ts column is DECIMAL(20,4); precombine values in delete block: [4.0, 3.0].
    #[strum(serialize = "table_delete_ord_decimal")]
    MorDeleteOrdDecimal,
    /// DELETE block orderingVal type: TimestampMicrosWrapper (Avro long / epoch µs).
    /// ts column is TIMESTAMP[us, UTC]; precombine values stored as Long (epoch
    /// micros). adjacent: unwrapAvroValueWrapper returns Long, not
    /// Instant — but the delete block IS written and can be decoded.
    #[strum(serialize = "table_delete_ord_timestamp")]
    MorDeleteOrdTimestamp,

    // -------------------------------------------------------------------------
    // Schema-on-write evolution fixtures (0610 review).
    // Provenance: hudi-internal `TestMORFileSliceLayoutsSchemaEvo` (self-
    // validating generator: asserts v9/MOR/COMMIT_TIME, 1 base + 2 avro logs,
    // and the two data blocks carrying DIFFERENT writer schemas).
    // -------------------------------------------------------------------------
    /// v9 MOR non-partitioned, base + 2 AVRO logs written under DIFFERENT
    /// writer schemas (added column).
    ///
    /// Schema v1: key STRING, ts LONG, val STRING; v2 adds extra STRING.
    /// c1 INSERT k1-k4 (base @ v1) → c2 UPDATE k1 (log1 @ v1, no `extra`)
    /// → ALTER TABLE ADD COLUMNS (extra STRING)
    /// → c3 UPDATE k2 SET val,extra (log2 @ v2).
    /// Merged truth: k1 v1_upd/NULL, k2 v2_upd/x2, k3 v3/NULL, k4 v4/NULL.
    /// gold_data = Spark `SELECT *` snapshot, 4 rows.
    #[strum(serialize = "table_evo_add_col")]
    MorEvoAddCol,
    /// v9 MOR non-partitioned, base + 2 AVRO logs written under DIFFERENT
    /// writer schemas (type promotion int→long and float→double).
    ///
    /// Schema v1: key STRING, ts LONG, num INT, fnum FLOAT; v2 promotes num
    /// to LONG and fnum to DOUBLE (schema-on-write DataFrame upsert).
    /// c1 INSERT k1-k4 (base @ v1) → c2 UPDATE k1 num=11 (log1 @ INT/FLOAT)
    /// → c3 upsert k2 num=5000000000 (beyond i32), fnum=2.25 (log2 @ LONG/DOUBLE).
    /// Merged truth: k1 11/1.25, k2 5000000000/2.25, k3 3/3.75, k4 4/5.0.
    /// gold_data = path-based snapshot (the SQL catalog keeps the
    /// pre-promotion types), 4 rows.
    #[strum(serialize = "table_evo_promotion")]
    MorEvoPromotion,
}

impl QuickstartTripsTable {
    pub fn uuid_rider_and_fare(record_batch: &RecordBatch) -> Vec<(String, String, f64)> {
        let uuids = util::str_values(record_batch.column_by_name("uuid").unwrap().as_ref());
        let riders = util::str_values(record_batch.column_by_name("rider").unwrap().as_ref());
        let fares = record_batch
            .column_by_name("fare")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        uuids
            .into_iter()
            .zip(riders)
            .zip(fares.iter())
            .map(|((uuid, rider), fare)| (uuid.to_string(), rider.to_string(), fare.unwrap()))
            .collect()
    }
    fn zip_path(&self, table_type: &str, log_format: Option<&str>) -> Box<Path> {
        let dir = env!("CARGO_MANIFEST_DIR");
        let data_path = Path::new(dir)
            .join("data/quickstart_trips_table")
            .join(table_type.to_lowercase())
            .join(log_format.unwrap_or_default())
            .join(format!("{}.zip", self.as_ref()));
        data_path.into_boxed_path()
    }

    fn zip_path_for(&self, format: TableFormat) -> Box<Path> {
        self.zip_path(format.table_type(), format.log_format())
    }

    pub fn available_formats(&self) -> &'static [TableFormat] {
        match self {
            Self::V9TripsLance => COW_AND_MOR_AVRO,
            // Everything else is a merge-on-read fixture with Avro log blocks.
            // The layout fixtures in particular exist to exercise log-block
            // shapes, so they have no copy-on-write counterpart.
            _ => MOR_AVRO,
        }
    }

    pub fn path(&self, format: TableFormat) -> String {
        let zip_path = self.zip_path_for(format);
        let path_buf = extract_test_table(zip_path.as_ref()).join(self.as_ref());
        path_buf.to_str().unwrap().to_string()
    }

    pub fn path_fresh(&self, format: TableFormat) -> FreshTable {
        let zip_path = self.zip_path_for(format);
        extract_test_table_fresh(zip_path.as_ref()).join(self.as_ref())
    }

    /// Where this fixture's Spark snapshot lives.
    ///
    /// Beside the table directory, never inside it: a full-table read lists the
    /// table's own directory, and a stray parquet under it is picked up as a
    /// base file (or a partition) and fails the read.
    pub fn gold_dir(&self, format: TableFormat) -> String {
        let zip_path = self.zip_path_for(format);
        extract_test_table(zip_path.as_ref())
            .join("gold_data")
            .to_str()
            .unwrap()
            .to_string()
    }

    /// Where this fixture's per-read-option snapshots live, one subdirectory per
    /// case plus the manifest naming them. Beside the table directory for the
    /// same reason [`Self::gold_dir`] is. See [`crate::gold_options`].
    pub fn option_cases_dir(&self, format: TableFormat) -> String {
        let zip_path = self.zip_path_for(format);
        extract_test_table(zip_path.as_ref())
            .join("gold_options")
            .to_str()
            .unwrap()
            .to_string()
    }

    /// Where this fixture's Spark snapshot taken with
    /// `hoodie.merge.use.record.positions=true` lives, if it ships one.
    ///
    /// Only a fixture whose file group holds duplicate record keys needs a
    /// second snapshot: everywhere else the two merge strategies agree and
    /// [`Self::gold_dir`] is the answer for both.
    pub fn gold_positions_dir(&self, format: TableFormat) -> Option<String> {
        let zip_path = self.zip_path_for(format);
        let dir = extract_test_table(zip_path.as_ref()).join("gold_positions");
        dir.is_dir().then(|| dir.to_str().unwrap().to_string())
    }

    pub fn path_to_cow(&self) -> String {
        self.path(TableFormat::Cow)
    }

    pub fn url_to_cow(&self) -> Url {
        let path = self.path_to_cow();
        Url::from_file_path(path).unwrap()
    }

    pub fn path_to_mor_avro(&self) -> String {
        self.path(TableFormat::MorAvro)
    }

    pub fn url(&self, format: TableFormat) -> Url {
        let path = self.path(format);
        Url::from_file_path(path).unwrap()
    }

    pub fn url_to_mor_avro(&self) -> Url {
        let path = self.path_to_mor_avro();
        Url::from_file_path(path).unwrap()
    }
}

#[allow(dead_code)]
#[derive(Debug, EnumString, AsRefStr, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum SampleTable {
    V6CleanKeepLatestCommits,
    V6ComplexkeygenHivestyle,
    V6Empty,
    V6MetadataTable,
    V6Nonpartitioned,
    V6NonpartitionedRollback,
    V6SchemaOnReadAddColumn,
    V6SchemaOnReadRename,
    V6SimplekeygenHivestyleNoMetafields,
    V6SimplekeygenNonhivestyle,
    V6SimplekeygenNonhivestyleOverwritetable,
    V6TimebasedkeygenNonhivestyle,
    V6TimebasedkeygenHivestyleDay,
    V6TimebasedkeygenHivestyleHour,
    V6CustomkeygenHivestyle,
    V8ComplexkeygenHivestyle,
    V8Empty,
    V8Nonpartitioned,
    V8SimplekeygenHivestyleNoMetafields,
    V8SimplekeygenNonhivestyle,
    /// v8 COW partitioned by `region`, with a metadata table (files, column
    /// stats and partition stats). Written by Hudi 1.1 with
    /// `hoodie.write.table.version` = 8.
    V8TxnsSimpleMeta,
    V9MetadataOnlyBootstrap,
    V9CleanKeepLatestCommits,
    V9CleanKeepLatestFileVersions,
    V9NestedOrderingField,
    V9NonpartitionedRollback,
    V9TimebasedkeygenEpochmillis,
    V9TimebasedkeygenNonhivestyle,
    V9TimebasedkeygenUnixtimestamp,
    V9CustomkeygenHivestyle,
    V9TxnsComplexMeta,
    V9TxnsComplexNometa,
    V9TxnsNonpartMeta,
    V9TxnsNonpartNometa,
    V9TxnsSimpleMeta,
    V9TxnsSimpleNometa,
    V9TxnsSimpleOverwrite,
    V9LanceNonpartitioned,
    V9LanceNonhivestyle,
    V9LanceTxnsNonpart,
    V9LanceTxnsSimple,
}

impl SampleTable {
    /// Return rows of columns (id, name, isActive) for the given [RecordBatch] order by id.
    pub fn sample_data_order_by_id(record_batch: &RecordBatch) -> Vec<(i32, &str, bool)> {
        let ids = record_batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = util::str_values(record_batch.column_by_name("name").unwrap().as_ref());
        let is_actives = record_batch
            .column_by_name("isActive")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();

        let mut data: Vec<(i32, &str, bool)> = ids
            .iter()
            .zip(names)
            .zip(is_actives.iter())
            .map(|((id, name), is_active)| (id.unwrap(), name, is_active.unwrap()))
            .collect();
        data.sort_unstable_by_key(|(id, _, _)| *id);
        data
    }

    fn zip_path(&self, table_type: &str, log_format: Option<&str>) -> Box<Path> {
        let dir = env!("CARGO_MANIFEST_DIR");
        let data_path = Path::new(dir)
            .join("data/sample_table")
            .join(table_type.to_lowercase())
            .join(log_format.unwrap_or_default())
            .join(format!("{}.zip", self.as_ref()));
        data_path.into_boxed_path()
    }

    fn zip_path_for(&self, format: TableFormat) -> Box<Path> {
        self.zip_path(format.table_type(), format.log_format())
    }

    pub fn available_formats(&self) -> &'static [TableFormat] {
        match self {
            Self::V6CleanKeepLatestCommits
            | Self::V6MetadataTable
            | Self::V6SchemaOnReadAddColumn
            | Self::V6TimebasedkeygenNonhivestyle
            | Self::V6TimebasedkeygenHivestyleDay
            | Self::V6TimebasedkeygenHivestyleHour
            | Self::V6CustomkeygenHivestyle
            | Self::V9CustomkeygenHivestyle
            | Self::V8ComplexkeygenHivestyle
            | Self::V8Empty
            | Self::V8Nonpartitioned
            | Self::V8SimplekeygenHivestyleNoMetafields
            | Self::V8SimplekeygenNonhivestyle
            | Self::V8TxnsSimpleMeta
            | Self::V9CleanKeepLatestCommits
            | Self::V9CleanKeepLatestFileVersions
            | Self::V9TimebasedkeygenEpochmillis
            | Self::V9TimebasedkeygenUnixtimestamp
            | Self::V9LanceNonpartitioned
            | Self::V9LanceTxnsNonpart
            | Self::V9LanceTxnsSimple => COW,

            Self::V6NonpartitionedRollback => MOR_PARQUET,

            Self::V9NestedOrderingField
            | Self::V9NonpartitionedRollback
            | Self::V9LanceNonhivestyle => MOR_AVRO,

            Self::V9MetadataOnlyBootstrap
            | Self::V6SchemaOnReadRename
            | Self::V9TimebasedkeygenNonhivestyle
            | Self::V9TxnsComplexMeta
            | Self::V9TxnsComplexNometa
            | Self::V9TxnsNonpartMeta
            | Self::V9TxnsNonpartNometa
            | Self::V9TxnsSimpleMeta
            | Self::V9TxnsSimpleNometa
            | Self::V9TxnsSimpleOverwrite => COW_AND_MOR_AVRO,

            Self::V6ComplexkeygenHivestyle
            | Self::V6Empty
            | Self::V6Nonpartitioned
            | Self::V6SimplekeygenHivestyleNoMetafields
            | Self::V6SimplekeygenNonhivestyle
            | Self::V6SimplekeygenNonhivestyleOverwritetable => COW_AND_MOR_PARQUET,
        }
    }

    pub fn path(&self, format: TableFormat) -> String {
        let zip_path = self.zip_path_for(format);
        let path_buf = extract_test_table(zip_path.as_ref()).join(self.as_ref());
        path_buf.to_str().unwrap().to_string()
    }

    /// Where this fixture's Spark snapshot lives.
    ///
    /// Beside the table directory, never inside it: a full-table read lists the
    /// table's own directory, and a stray parquet under it is picked up as a
    /// base file (or a partition) and fails the read.
    pub fn gold_dir(&self, format: TableFormat) -> String {
        let zip_path = self.zip_path_for(format);
        extract_test_table(zip_path.as_ref())
            .join("gold_data")
            .to_str()
            .unwrap()
            .to_string()
    }

    /// Where this fixture's per-read-option snapshots live, one subdirectory per
    /// case plus the manifest naming them. Beside the table directory for the
    /// same reason [`Self::gold_dir`] is. See [`crate::gold_options`].
    pub fn option_cases_dir(&self, format: TableFormat) -> String {
        let zip_path = self.zip_path_for(format);
        extract_test_table(zip_path.as_ref())
            .join("gold_options")
            .to_str()
            .unwrap()
            .to_string()
    }

    pub fn path_fresh(&self, format: TableFormat) -> FreshTable {
        let zip_path = self.zip_path_for(format);
        extract_test_table_fresh(zip_path.as_ref()).join(self.as_ref())
    }

    pub fn path_to_cow(&self) -> String {
        self.path(TableFormat::Cow)
    }

    pub fn path_to_cow_fresh(&self) -> FreshTable {
        self.path_fresh(TableFormat::Cow)
    }

    pub fn path_to_mor_parquet(&self) -> String {
        self.path(TableFormat::MorParquet)
    }

    pub fn path_to_mor_parquet_fresh(&self) -> FreshTable {
        self.path_fresh(TableFormat::MorParquet)
    }

    pub fn url_to_cow(&self) -> Url {
        let path = self.path_to_cow();
        Url::from_file_path(path).unwrap()
    }

    pub fn path_to_mor_avro(&self) -> String {
        self.path(TableFormat::MorAvro)
    }

    pub fn url(&self, format: TableFormat) -> Url {
        let path = self.path(format);
        Url::from_file_path(path).unwrap()
    }

    pub fn url_to_mor_parquet(&self) -> Url {
        let path = self.path_to_mor_parquet();
        Url::from_file_path(path).unwrap()
    }

    pub fn url_to_mor_avro(&self) -> Url {
        let path = self.path_to_mor_avro();
        Url::from_file_path(path).unwrap()
    }

    pub fn urls(&self) -> Vec<Url> {
        self.available_formats()
            .iter()
            .map(|format| self.url(*format))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use strum::IntoEnumIterator;

    use crate::{QuickstartTripsTable, SampleTable, extract_test_table};

    fn collect_regular_files(dir: &std::path::Path, files: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                collect_regular_files(&path, files);
            } else {
                files.push(path);
            }
        }
    }

    #[test]
    fn quickstart_trips_table_zip_file_should_exist() {
        for t in QuickstartTripsTable::iter() {
            for format in t.available_formats() {
                let path = t.zip_path_for(*format);
                assert!(
                    path.exists(),
                    "missing fixture {path:?} for {t:?} {format:?}"
                );
            }
        }
    }

    #[test]
    fn sample_table_zip_file_should_exist() {
        for t in SampleTable::iter() {
            for format in t.available_formats() {
                let path = t.zip_path_for(*format);
                assert!(
                    path.exists(),
                    "missing fixture {path:?} for {t:?} {format:?}"
                );
            }
        }
    }

    #[test]
    fn a_joined_fresh_table_keeps_the_extraction_until_dropped() {
        let extraction = crate::pending_clustering_table_fresh(false);
        let extraction_root = extraction
            .as_path()
            .parent()
            .expect("a joined fixture has the extraction as its parent")
            .to_path_buf();

        // The helper dropped the extraction it joined from; the joined value
        // keeps it alive.
        assert!(
            extraction
                .as_path()
                .join(".hoodie/hoodie.properties")
                .is_file()
        );
        assert!(extraction_root.is_dir());

        // Dropping the last value holding the extraction removes the folder.
        drop(extraction);
        assert!(!extraction_root.exists());
    }

    fn assert_lance_fixture_valid(table_dir: &std::path::Path) {
        let mut files = Vec::new();
        collect_regular_files(table_dir, &mut files);

        assert!(
            files.iter().any(|path| path
                .extension()
                .is_some_and(|extension| extension == "lance")),
            "Lance fixture should contain .lance base files"
        );
        assert!(
            files.iter().all(|path| path
                .extension()
                .is_none_or(|extension| extension != "parquet")),
            "Lance fixture should not contain .parquet files"
        );
        assert!(
            files.iter().all(|path| path.file_name().is_none_or(|name| {
                let name = name.to_string_lossy();
                !matches!(name.as_ref(), ".DS_Store") && !name.ends_with(".crc")
            })),
            "Lance fixture should not contain local checksum or platform files"
        );

        let props = std::fs::read_to_string(table_dir.join(".hoodie/hoodie.properties")).unwrap();
        assert!(
            props
                .lines()
                .any(|line| line == "hoodie.table.base.file.format=LANCE")
        );
    }

    #[test]
    fn v9_lance_nonpartitioned_fixture_contains_only_lance_base_files() {
        let zip_path = SampleTable::V9LanceNonpartitioned.zip_path("cow", None);
        let table_dir =
            extract_test_table(zip_path.as_ref()).join(SampleTable::V9LanceNonpartitioned.as_ref());
        assert_lance_fixture_valid(&table_dir);
    }

    #[test]
    fn v9_lance_cow_fixtures_are_valid() {
        for table in [
            SampleTable::V9LanceTxnsSimple,
            SampleTable::V9LanceTxnsNonpart,
        ] {
            let zip_path = table.zip_path("cow", None);
            let table_dir = extract_test_table(zip_path.as_ref()).join(table.as_ref());
            assert_lance_fixture_valid(&table_dir);
        }
    }

    #[test]
    fn v9_lance_mor_fixtures_are_valid() {
        let table = SampleTable::V9LanceNonhivestyle;
        let zip_path = table.zip_path("mor", Some("avro"));
        let table_dir = extract_test_table(zip_path.as_ref()).join(table.as_ref());
        assert_lance_fixture_valid(&table_dir);

        let mut files = Vec::new();
        collect_regular_files(&table_dir, &mut files);
        let has_log_files = files
            .iter()
            .any(|path| path.to_string_lossy().contains(".log."));
        assert!(
            has_log_files,
            "MOR Lance fixture {table:?} should contain .log files"
        );
    }

    #[test]
    fn v9_trips_lance_cow_and_mor_fixtures_are_valid() {
        // V9TripsLance lives under QuickstartTripsTable because it has the
        // trips schema, but the fixture itself is still a Lance-format Hudi
        // table — same shape checks apply.
        let table = QuickstartTripsTable::V9TripsLance;

        let cow_dir = extract_test_table(table.zip_path("cow", None).as_ref()).join(table.as_ref());
        assert_lance_fixture_valid(&cow_dir);

        let mor_dir =
            extract_test_table(table.zip_path("mor", Some("avro")).as_ref()).join(table.as_ref());
        assert_lance_fixture_valid(&mor_dir);
        let mut files = Vec::new();
        collect_regular_files(&mor_dir, &mut files);
        assert!(
            files
                .iter()
                .any(|path| path.to_string_lossy().contains(".log.")),
            "MOR Lance trips fixture should contain .log files"
        );
    }
}
