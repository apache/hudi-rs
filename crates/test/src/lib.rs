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

/// Extracts a fixture into its own temp directory, for tests that change the table in place.
/// Other tests use [`extract_test_table`], which reuses a cached extraction.
pub fn extract_test_table_fresh(zip_path: &Path) -> FreshTable {
    let temp_dir = tempdir().expect("create temp fixture dir");
    let target_dir = temp_dir.path().to_path_buf();
    extract_zip_to_dir(zip_path, &target_dir);
    FreshTable {
        _dir: std::sync::Arc::new(temp_dir),
        path: target_dir,
    }
}

/// A fixture extraction that dereferences to its path. Keep it as long as the table is in use:
/// dropping the last clone or [`Self::join`] result deletes the temp directory.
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

/// A v9 table written by Spark (Hudi 1.1.1) with a clustering of partition `p1` scheduled and not
/// run; `mor` adds a log file to each file group. See `data/pending_clustering/README.md`.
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

/// A MOR table written at version 6 (Hudi 0.15.0) and upgraded by Hudi 1.1.1, which left a
/// history file named newer instant first. See `data/v6_upgraded_history/README.md`.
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
    /// v9 MOR partitioned by `city`, COMMIT_TIME_ORDERING: 8 inserts in base files, then an
    /// upsert of 4 (ids 1, 3, 5, 7) in log files.
    #[strum(serialize = "v9_mor_8i4u_commit_time")]
    V9Mor8I4UCommitTime,
    /// v9 MOR non-partitioned: 7 inserts (ids 0-6) in the base file, then one log file that
    /// deletes ids 0-2 and one that updates ids 4-6.
    #[strum(serialize = "v9_mor_nonpart_3commits")]
    V9MorNonpart3Commits,
    /// v9 MOR non-partitioned: compaction wrote the base file, so its rows `a` to `d` come from
    /// three commits; log updates of `c` and `d` follow.
    #[strum(serialize = "v9_mor_compacted_incremental")]
    V9MorCompactedIncremental,
    /// v8 MOR non-partitioned, four delta commits whose requested and completion times differ.
    /// `gold_incremental/` holds Hudi's results for windows placed around the third.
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
    /// v9 MOR non-partitioned, base + 1 log file that updates id 1 with an array holding a NULL
    /// element. Other columns cover null map values, null struct fields and empty containers.
    #[strum(serialize = "table_null_containers")]
    MorLayoutNullContainers,
    /// v9 MOR non-partitioned, base + 2 Avro log files; garbage bytes after the second one's data
    /// block form a corrupt tail block, which a scan skips.
    #[strum(serialize = "table_corrupt_tail_block")]
    MorLayoutCorruptTailBlock,
    /// v9 MOR non-partitioned, base + 2 log files with parquet data blocks
    /// (`hoodie.logfile.data.block.format=parquet`) + 1 with a delete block.
    #[strum(serialize = "table_parquet_log_block")]
    MorLayoutParquetLogBlock,
    /// v9 MOR non-partitioned, COMMIT_TIME_ORDERING, base + 1 Avro log file whose data block is a
    /// partial update (`IS_PARTIAL=true`) of some columns.
    #[strum(serialize = "table_partial_update")]
    MorLayoutPartialUpdate,
    /// v9 MOR non-partitioned, EVENT_TIME_ORDERING, base + 2 partial updates of different
    /// columns: the second loses the ordering for `k1` and wins it for `k2`.
    #[strum(serialize = "table_partial_update_event_time")]
    MorPartialUpdateEventTime,
    /// v9 MOR non-partitioned, COMMIT_TIME_ORDERING, base + 1 log file with an HFile data block
    /// that updates `k1` and `k2`. It ships no `gold_data`.
    #[strum(serialize = "table_hfile_log_block")]
    MorLayoutHfileLogBlock,
    /// v9 MOR non-partitioned, base file with `k1` twice and `k2` three times, so merging by key
    /// (`gold_data`) and by record position (`gold_positions`) give different rows.
    #[strum(serialize = "table_duplicate_keys")]
    MorLayoutDuplicateKeys,
    /// v9 MOR non-partitioned, EVENT_TIME_ORDERING: an update of `a` and a delete of `c` order
    /// below the base row and lose; an update of `b` and a delete of `d` order above it and win.
    #[strum(serialize = "table_event_time_stale")]
    MorEventTimeStale,

    /// v6 MOR non-partitioned whose middle delta commit, an update of `b`, never completed. Its
    /// log file name has the base instant, so only the log scan can drop the orphaned blocks.
    #[strum(serialize = "table_uncommitted_log_v6")]
    MorUncommittedLogV6,
    /// The v9 form of `MorUncommittedLogV6`: a log file name has its own delta commit's instant, so
    /// the orphaned file is dropped when the file slice is built.
    #[strum(serialize = "table_uncommitted_log_v9")]
    MorUncommittedLogV9,
    /// Table version 6 MOR non-partitioned, metadata table on. `b` and `c` are updated while a
    /// compaction is pending, so their log files are named by the compaction's instant.
    #[strum(serialize = "table_pending_compaction_v6")]
    MorPendingCompactionV6,

    /// v9 MOR, COMMIT_TIME_ORDERING, ids 1-4 inserted, 3 and 4 deleted; DELETE block orderingVal
    /// type: IntWrapper (Avro int). The `MorDeleteOrd*` tables differ in that type.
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
    /// DELETE block orderingVal type: TimestampMicrosWrapper (Avro long / epoch µs). ts column is
    /// TIMESTAMP[us, UTC]; precombine values in delete block are epoch micros.
    #[strum(serialize = "table_delete_ord_timestamp")]
    MorDeleteOrdTimestamp,

    /// v9 MOR non-partitioned, base + 2 Avro log files: an update of `k1`, then, after
    /// `ADD COLUMNS (extra STRING)`, an update of `k2` whose writer schema has `extra`.
    #[strum(serialize = "table_evo_add_col")]
    MorEvoAddCol,
    /// v9 MOR non-partitioned, base + 2 Avro log files, the second after `num` went int to long and
    /// `fnum` float to double. Gold was loaded by path: the SQL catalog keeps the old types.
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
            // Merge-on-read only, stored under `mor/avro` whatever the format of the log blocks.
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

    /// The fixture's Spark snapshot, beside the table directory: inside it, a read could take the
    /// parquet file for a base file or its directory for a partition.
    pub fn gold_dir(&self, format: TableFormat) -> String {
        let zip_path = self.zip_path_for(format);
        extract_test_table(zip_path.as_ref())
            .join("gold_data")
            .to_str()
            .unwrap()
            .to_string()
    }

    /// The fixture's snapshots per read option, beside the table directory like
    /// [`Self::gold_dir`]. See [`crate::gold_options`].
    pub fn option_cases_dir(&self, format: TableFormat) -> String {
        let zip_path = self.zip_path_for(format);
        extract_test_table(zip_path.as_ref())
            .join("gold_options")
            .to_str()
            .unwrap()
            .to_string()
    }

    /// The fixture's Spark snapshot read with `hoodie.merge.use.record.positions=true`, if it
    /// ships one. Only a file group with duplicate record keys needs it.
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

    /// The fixture's Spark snapshot, beside the table directory: inside it, a read could take the
    /// parquet file for a base file or its directory for a partition.
    pub fn gold_dir(&self, format: TableFormat) -> String {
        let zip_path = self.zip_path_for(format);
        extract_test_table(zip_path.as_ref())
            .join("gold_data")
            .to_str()
            .unwrap()
            .to_string()
    }

    /// The fixture's snapshots per read option, beside the table directory like
    /// [`Self::gold_dir`]. See [`crate::gold_options`].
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
        // A Lance-format table with the trips schema, so it is listed in `QuickstartTripsTable`.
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
