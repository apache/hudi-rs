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

//! The LSM timeline history of timeline layout 2: the published files Java's
//! `LSMTimeline` reads, and the completion times they record.

use crate::Result;
use crate::config::HudiConfigs;
use crate::config::table::HudiTableConfig::{TimelineHistoryPath, TimelinePath};
use crate::error::CoreError;
use crate::file_group::base_file::parquet::ObjectStoreReader;
use crate::metadata::HUDI_METADATA_DIR;
use crate::metadata::rollback::RollbackMetadata;
use crate::storage::Storage;
use crate::storage::error::StorageError;
use crate::storage::util::join_url_segments;
use crate::util::concurrency::{TIMELINE_READ_CONCURRENCY, bounded_in_order};
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, LargeBinaryArray, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use object_store::path::Path as ObjPath;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::arrow::ProjectionMask;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Bound;
use std::sync::Arc;

#[cfg(not(tarpaulin_include))]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimelineManifest {
    pub version: i64,
    pub entries: Vec<ManifestEntry>,
}

/// Entry in an LSM timeline manifest.
/// Each entry describes a compacted timeline file covering a time range
/// in the LSM history directory.
/// - `file_name`: relative path of the compacted timeline file under history
/// - `min_instant`/`max_instant`: smallest/largest instant timestamps covered
/// - `level`: LSM level where this file resides
/// - `file_size`: size in bytes of the file
#[cfg(not(tarpaulin_include))]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub file_name: String,
    pub min_instant: String,
    pub max_instant: String,
    pub level: i32,
    pub file_size: i64,
}

/// LSM tree for v8+ timeline history management.
/// The paths are resolved from configs on-the-fly via `hoodie.timeline.path` and `hoodie.timeline.history.path`.
#[cfg(not(tarpaulin_include))]
pub struct LSMTree {
    storage: Arc<Storage>,
}

#[cfg(not(tarpaulin_include))]
impl LSMTree {
    pub fn new(storage: Arc<Storage>) -> Self {
        Self { storage }
    }

    /// Returns the timeline directory path, resolved from configs.
    pub fn timeline_dir(&self) -> String {
        let timeline_path: String = self
            .storage
            .hudi_configs
            .get_or_default(TimelinePath)
            .into();
        format!("{HUDI_METADATA_DIR}/{timeline_path}")
    }

    /// Returns the history directory path, resolved from configs.
    pub fn history_dir(&self) -> String {
        let timeline_path: String = self
            .storage
            .hudi_configs
            .get_or_default(TimelinePath)
            .into();
        let history_path: String = self
            .storage
            .hudi_configs
            .get_or_default(TimelineHistoryPath)
            .into();
        format!("{HUDI_METADATA_DIR}/{timeline_path}/{history_path}")
    }

    pub async fn read_manifest(&self) -> Result<Option<TimelineManifest>> {
        let history_dir = self.history_dir();
        let version_path = format!("{history_dir}/_version_");
        if let Ok(data) = self.storage.get_file_data(&version_path).await {
            let version_str =
                String::from_utf8(data.to_vec()).map_err(|e| CoreError::Timeline(e.to_string()))?;
            let version = version_str
                .trim()
                .parse::<i64>()
                .map_err(|e| CoreError::Timeline(e.to_string()))?;
            let manifest_path = format!("{history_dir}/manifest_{version}");
            let data = self.storage.get_file_data(&manifest_path).await?;
            let manifest: TimelineManifest =
                serde_json::from_slice(&data).map_err(|e| CoreError::Timeline(e.to_string()))?;
            Ok(Some(manifest))
        } else {
            Ok(None)
        }
    }
}

/// Bytes fetched from the end of a history file to read its footer in one
/// request: the footer of a file holding a few hundred instants is far smaller.
const FOOTER_SIZE_HINT: usize = 64 * 1024;

/// The history directory, shared by the reader and the archiver so both
/// resolve the same folder.
pub(crate) fn history_dir(hudi_configs: &HudiConfigs) -> String {
    let timeline_path: String = hudi_configs.get_or_default(TimelinePath).into();
    let history_path: String = hudi_configs.get_or_default(TimelineHistoryPath).into();
    format!("{HUDI_METADATA_DIR}/{timeline_path}/{history_path}")
}

/// Java `HoodieLSMTimelineManifest`: `{"files":[{"fileName":..,"fileLen":..}]}`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct LsmManifest {
    pub files: Vec<LsmFileEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LsmFileEntry {
    pub file_name: String,
    pub file_len: i64,
}

/// Arrow shape of Java `HoodieLSMTimelineInstant.avsc`.
pub(crate) fn lsm_instant_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("instantTime", DataType::Utf8, true),
        Field::new("completionTime", DataType::Utf8, true),
        Field::new("action", DataType::Utf8, true),
        Field::new("metadata", DataType::Binary, true),
        Field::new("plan", DataType::Binary, true),
        Field::new("version", DataType::Int32, false),
    ]))
}

/// The version `_version_` names, 0 when nothing has been published.
///
/// Java's archiver publishes a version by deleting `_version_` and writing it
/// again, so a `_version_` that cannot be read or parsed falls back to the
/// latest `manifest_N` listed, as Java's `LSMTimeline.latestSnapshotVersion`
/// does.
pub(crate) async fn read_version(storage: &Storage, history_dir: &str) -> Result<i64> {
    let path = format!("{history_dir}/_version_");
    match storage.get_file_data(&path).await {
        Ok(bytes) => match String::from_utf8_lossy(&bytes).trim().parse() {
            Ok(version) => return Ok(version),
            Err(error) => log::warn!("Error parsing version file {path}: {error}"),
        },
        Err(StorageError::ObjectStoreError(object_store::Error::NotFound { .. })) => {}
        Err(error) => log::warn!("Error reading version file {path}: {error}"),
    }
    Ok(storage
        .list_files(Some(history_dir))
        .await?
        .iter()
        .filter_map(|file| file.name.strip_prefix("manifest_")?.parse().ok())
        .max()
        .unwrap_or(0))
}

async fn read_manifest_at(
    storage: &Storage,
    history_dir: &str,
    version: i64,
) -> Result<LsmManifest> {
    if version == 0 {
        return Ok(LsmManifest::default());
    }
    let bytes = storage
        .get_file_data(&format!("{history_dir}/manifest_{version}"))
        .await?;
    serde_json::from_slice(&bytes)
        .map_err(|e| CoreError::Timeline(format!("invalid LSM manifest: {e}")))
}

/// The current version and the manifest it names.
pub(crate) async fn read_manifest(
    storage: &Storage,
    history_dir: &str,
) -> Result<(i64, LsmManifest)> {
    let version = read_version(storage, history_dir).await?;
    Ok((
        version,
        read_manifest_at(storage, history_dir, version).await?,
    ))
}

/// Completion times, keyed by requested time, of the archived instants in
/// `requested`, read from the current history files whose name range holds
/// one of them, and from every file whose name lists the newer instant first
/// ([`file_range`]). An instant the history does not hold, or no history, is
/// left out. Retried as [`read_current_history`] says.
pub(crate) async fn read_archived_completion_times(
    storage: &Storage,
    history_dir: &str,
    requested: &BTreeSet<String>,
) -> Result<HashMap<String, String>> {
    read_current_history(storage, history_dir, |manifest| async move {
        let files: Vec<&LsmFileEntry> = manifest
            .files
            .iter()
            .filter(|entry| {
                file_range(entry).is_some_and(|(file_min, file_max)| {
                    requested
                        .range::<str, _>((Bound::Included(file_min), Bound::Included(file_max)))
                        .next()
                        .is_some()
                })
            })
            .collect();
        let mut times = completion_times_in_files(storage, history_dir, &files).await?;
        times.retain(|instant, _| requested.contains(instant));
        Ok(times)
    })
    .await
}

/// The archived instants requested before `boundary` that completed after it,
/// as `(requested, completion)`, kept only when they can add rows to an
/// incremental window (see [`adds_rows`]). Only history files whose name range
/// reaches from [`archive_lookup_start`] of `boundary` to `boundary` are read:
/// their two time columns and `action`, and, for a file holding a `commit` or
/// `deltacommit` that qualifies, its `plan` column. Retried as
/// [`read_current_history`] says.
pub(crate) async fn archived_instants_completed_after(
    storage: &Storage,
    history_dir: &str,
    boundary: &str,
) -> Result<Vec<(String, String)>> {
    let earliest = &archive_lookup_start(boundary);
    read_current_history(storage, history_dir, |manifest| async move {
        let files: Vec<&LsmFileEntry> = manifest
            .files
            .iter()
            .filter(|entry| {
                lookup_range(entry).is_some_and(|(file_min, file_max)| {
                    file_max >= earliest.as_str() && file_min < boundary
                })
            })
            .collect();
        let per_file = bounded_in_order(&files, TIMELINE_READ_CONCURRENCY, |entry| {
            history_rows_in(storage, history_dir, entry, true)
        })
        .await?;
        let mut kept = Vec::new();
        // A `commit` or `deltacommit` is a compaction or a log compaction when
        // its plan is set, which only the files holding one are read for.
        let mut to_check: Vec<(&LsmFileEntry, Vec<HistoryRow>)> = Vec::new();
        for (entry, rows) in files.iter().zip(per_file) {
            let mut unknown = Vec::new();
            for row in rows {
                if row.requested.as_str() >= boundary || row.completion.as_str() <= boundary {
                    continue;
                }
                match adds_rows(row.action.as_deref()) {
                    Some(true) => kept.push((row.requested, row.completion)),
                    Some(false) => {}
                    None => unknown.push(row),
                }
            }
            if !unknown.is_empty() {
                to_check.push((entry, unknown));
            }
        }
        let planned = bounded_in_order(&to_check, TIMELINE_READ_CONCURRENCY, |(entry, rows)| {
            planned_instants_in(storage, history_dir, entry, rows)
        })
        .await?;
        for ((_, rows), planned) in to_check.into_iter().zip(planned) {
            kept.extend(
                rows.into_iter()
                    .filter(|row| !planned.contains(&row.requested))
                    .map(|row| (row.requested, row.completion)),
            );
        }
        Ok(kept)
    })
    .await
}

/// The instant range of a history file that a lookup for archived instants
/// trusts: [`file_range`], except that a name with its newer instant first, as
/// an upgrade from table version 6 can write (Java names a file by its batch's
/// first and last rows), bounds nothing, so the file is read for every lookup.
/// An ordered name can still miss some instants, when the upgrade copied
/// unsorted rows or Java compacted such files, which this cannot tell.
fn lookup_range(entry: &LsmFileEntry) -> Option<(&str, &str)> {
    let (first, second) = file_range(entry)?;
    Some(if first <= second {
        (first, second)
    } else {
        ("", "~")
    })
}

/// Whether an archived instant with this completed `action` can add rows to an
/// incremental window: `Some(false)` for one that only rewrites, removes or
/// marks what earlier commits wrote, `None` for a `commit` or `deltacommit`,
/// which is a compaction or a log compaction when its plan is set (Java's
/// `MetadataConversionUtils.createLSMTimelineInstant` archives the completed
/// action), and `Some(true)` otherwise. A `replacecommit` counts, since an
/// insert overwrite adds rows, and so does an action this reader does not know,
/// or a history without the `action` column.
fn adds_rows(action: Option<&str>) -> Option<bool> {
    match action {
        Some("commit" | "deltacommit") => None,
        Some(
            "clean" | "rollback" | "savepoint" | "restore" | "indexing" | "compaction"
            | "logcompaction",
        ) => Some(false),
        _ => Some(true),
    }
}

/// The earliest requested time an archived instant completing after `after`
/// is looked for at, in the 17-digit form, or `""` (every instant) when `after`
/// does not parse.
///
/// Like Java's `CompletionTimeQueryViewV2`, which "assumes any
/// instant/transaction lasts at most 1 day", an archived instant requested more
/// than a day before `after` need not be looked for, so one that ran longer and
/// completed inside a window may be missed without an error. The day is measured
/// on the instant times themselves, without the timeline's time zone, so two
/// hours are added for a clock change on a local-time timeline.
pub(crate) fn archive_lookup_start(after: &str) -> String {
    let format = if after.len() == 14 {
        "%Y%m%d%H%M%S"
    } else {
        "%Y%m%d%H%M%S%3f"
    };
    chrono::NaiveDateTime::parse_from_str(after, format)
        .ok()
        .and_then(|time| time.checked_sub_signed(chrono::TimeDelta::hours(26)))
        .map(|earlier| earlier.format("%Y%m%d%H%M%S%3f").to_string())
        .unwrap_or_default()
}

/// Run `read` over the manifest `_version_` names. A manifest or file that the
/// current version names can be gone by the time it is read, when another
/// writer publishes a newer version and removes what the old one named. A
/// failed read is therefore retried once if `_version_` has moved since.
async fn read_current_history<T, F, Fut>(storage: &Storage, history_dir: &str, read: F) -> Result<T>
where
    F: Fn(LsmManifest) -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut version = read_version(storage, history_dir).await?;
    let mut retried = false;
    loop {
        let result = match read_manifest_at(storage, history_dir, version).await {
            Ok(manifest) => read(manifest).await,
            Err(error) => Err(error),
        };
        match result {
            Err(error) if !retried => {
                let latest = read_version(storage, history_dir).await?;
                if latest == version {
                    return Err(error);
                }
                version = latest;
                retried = true;
            }
            result => return result,
        }
    }
}

/// Completion times, keyed by requested time, of the instants held by the
/// files of `manifest` whose name range (`{min}_{max}_{level}.parquet`)
/// overlaps `[min, max]`. An instant archived without a completion time maps
/// to its requested time, as Java's `CompletionTimeQueryViewV2.setCompletionTime`
/// maps it.
///
/// Only the two time columns are fetched, by range, a bounded number of files
/// at a time.
pub(crate) async fn archived_completion_times(
    storage: &Storage,
    history_dir: &str,
    manifest: &LsmManifest,
    min: &str,
    max: &str,
) -> Result<HashMap<String, String>> {
    let files: Vec<&LsmFileEntry> = manifest
        .files
        .iter()
        .filter(|entry| {
            file_name_parts(entry)
                .is_some_and(|(file_min, file_max)| file_max >= min && file_min <= max)
        })
        .collect();
    completion_times_in_files(storage, history_dir, &files).await
}

/// The two instants a history file's name gives, in name order. Archival
/// compares them as written, which never fails, so it selects the files it
/// always did.
fn file_name_parts(entry: &LsmFileEntry) -> Option<(&str, &str)> {
    let mut range = entry.file_name.splitn(3, '_');
    Some((range.next()?, range.next()?))
}

/// The `{min}_{max}` instant range a history file's name gives. Java names a
/// file by its batch's first and last rows, and an upgrade from table
/// version 6 can name one newer instant first, a range that need not bound
/// its instants: such a name gives the widest range, so every lookup reads
/// that file. An ordered name can still miss some instants, when the upgrade
/// copied unsorted rows or Java compacted such files, which this cannot tell.
fn file_range(entry: &LsmFileEntry) -> Option<(&str, &str)> {
    let mut range = entry.file_name.splitn(3, '_');
    let (first, second) = (range.next()?, range.next()?);
    Some(if first <= second {
        (first, second)
    } else {
        ("", "~")
    })
}

async fn completion_times_in_files(
    storage: &Storage,
    history_dir: &str,
    files: &[&LsmFileEntry],
) -> Result<HashMap<String, String>> {
    let per_file = bounded_in_order(files, TIMELINE_READ_CONCURRENCY, |entry| {
        history_rows_in(storage, history_dir, entry, false)
    })
    .await?;
    Ok(per_file
        .into_iter()
        .flatten()
        .map(|row| (row.requested, row.completion))
        .collect())
}

/// One archived instant as a history file holds it.
struct HistoryRow {
    requested: String,
    completion: String,
    /// `None` when not read, or when the file has no `action` column.
    action: Option<String>,
}

/// Open a history file for reading, its footer in one request.
async fn open_history_file(
    storage: &Storage,
    history_dir: &str,
    entry: &LsmFileEntry,
) -> Result<ParquetRecordBatchStreamBuilder<ObjectStoreReader>> {
    let url = join_url_segments(
        &storage.base_url,
        &[&format!("{history_dir}/{}", entry.file_name)],
    )?;
    let path =
        ObjPath::from_url_path(url.path()).map_err(|e| CoreError::Timeline(e.to_string()))?;
    let file_size = match u64::try_from(entry.file_len) {
        Ok(size) if size > 0 => size,
        _ => {
            object_store::ObjectStoreExt::head(storage.object_store.as_ref(), &path)
                .await
                .map_err(|e| {
                    CoreError::Timeline(format!("read LSM file {}: {e}", entry.file_name))
                })?
                .size
        }
    };
    let reader = ObjectStoreReader::new(storage.object_store.clone(), path, file_size)
        .with_footer_size_hint(FOOTER_SIZE_HINT);
    ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(|e| CoreError::Timeline(format!("read LSM file {}: {e}", entry.file_name)))
}

/// The requested times among `rows` whose plan the history file `entry` holds:
/// the compactions and log compactions among them.
async fn planned_instants_in(
    storage: &Storage,
    history_dir: &str,
    entry: &LsmFileEntry,
    rows: &[HistoryRow],
) -> Result<HashSet<String>> {
    let read_error = |e: parquet::errors::ParquetError| {
        CoreError::Timeline(format!("read LSM file {}: {e}", entry.file_name))
    };
    let wanted: HashSet<&str> = rows.iter().map(|row| row.requested.as_str()).collect();
    let builder = open_history_file(storage, history_dir, entry).await?;
    let columns = ProjectionMask::columns(builder.parquet_schema(), ["instantTime", "plan"]);
    let mut batches = builder
        .with_projection(columns)
        .build()
        .map_err(read_error)?;
    let mut planned = HashSet::new();
    while let Some(batch) = batches.try_next().await.map_err(read_error)? {
        let Some(requested_times) = string_column(&batch, "instantTime", entry)? else {
            return Err(CoreError::Timeline(format!(
                "read LSM file {}: it has no 'instantTime' column",
                entry.file_name
            )));
        };
        // Without a plan column nothing is known to be a compaction, so every
        // instant counts.
        let Some(plans) = batch.column_by_name("plan") else {
            continue;
        };
        for (row, requested) in requested_times.iter().enumerate() {
            if let Some(requested) = requested
                && wanted.contains(requested)
                && plan_is_set(plans.as_ref(), row)
            {
                planned.insert(requested.to_string());
            }
        }
    }
    Ok(planned)
}

/// Whether row `row` of a `plan` column holds a non-empty plan.
fn plan_is_set(plans: &dyn Array, row: usize) -> bool {
    if !plans.is_valid(row) {
        return false;
    }
    if let Some(binary) = plans.as_any().downcast_ref::<BinaryArray>() {
        return !binary.value(row).is_empty();
    }
    if let Some(binary) = plans.as_any().downcast_ref::<LargeBinaryArray>() {
        return !binary.value(row).is_empty();
    }
    if let Some(binary) = plans.as_any().downcast_ref::<BinaryViewArray>() {
        return !binary.value(row).is_empty();
    }
    // A plan stored in a form this reader does not know is not trusted to mark
    // a compaction, so the instant counts.
    false
}

async fn history_rows_in(
    storage: &Storage,
    history_dir: &str,
    entry: &LsmFileEntry,
    with_action: bool,
) -> Result<Vec<HistoryRow>> {
    let read_error = |e: parquet::errors::ParquetError| {
        CoreError::Timeline(format!("read LSM file {}: {e}", entry.file_name))
    };
    let builder = open_history_file(storage, history_dir, entry).await?;
    let names: &[&str] = if with_action {
        &["instantTime", "completionTime", "action"]
    } else {
        &["instantTime", "completionTime"]
    };
    let columns = ProjectionMask::columns(builder.parquet_schema(), names.iter().copied());
    let mut batches = builder
        .with_projection(columns)
        .build()
        .map_err(read_error)?;
    let mut rows = Vec::new();
    while let Some(batch) = batches.try_next().await.map_err(read_error)? {
        let Some(requested_times) = string_column(&batch, "instantTime", entry)? else {
            return Err(CoreError::Timeline(format!(
                "read LSM file {}: it has no 'instantTime' column",
                entry.file_name
            )));
        };
        let completions = string_column(&batch, "completionTime", entry)?;
        let actions = if with_action {
            string_column(&batch, "action", entry)?
        } else {
            None
        };
        for (row, requested) in requested_times.iter().enumerate() {
            let Some(requested) = requested else {
                continue;
            };
            let completion = completions
                .as_ref()
                .filter(|c| c.is_valid(row))
                .map_or(requested, |c| c.value(row));
            let action = actions
                .as_ref()
                .filter(|a| a.is_valid(row))
                .map(|a| a.value(row).to_string());
            rows.push(HistoryRow {
                requested: requested.to_string(),
                completion: completion.to_string(),
                action,
            });
        }
    }
    Ok(rows)
}

/// The string column `name` of `batch`, or `None` when the file has none. A
/// layout this reader does not know fails the read, rather than reading as if
/// the history held none of its instants.
fn string_column(
    batch: &RecordBatch,
    name: &str,
    entry: &LsmFileEntry,
) -> Result<Option<StringArray>> {
    let Some(column) = batch.column_by_name(name) else {
        return Ok(None);
    };
    match column.data_type() {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => {
            // Not the safe cast, which reads invalid UTF-8 as null.
            let strict = arrow_cast::CastOptions {
                safe: false,
                ..Default::default()
            };
            let strings =
                arrow_cast::cast_with_options(column, &DataType::Utf8, &strict).map_err(|e| {
                    CoreError::Timeline(format!(
                        "read LSM file {}: column '{name}': {e}",
                        entry.file_name
                    ))
                })?;
            Ok(strings.as_any().downcast_ref::<StringArray>().cloned())
        }
        other => Err(CoreError::Timeline(format!(
            "read LSM file {}: column '{name}' is {other}, not a string",
            entry.file_name
        ))),
    }
}

/// Subset of `requested` that has a completed entry in any file of the LSM
/// history at `version`, ignoring file-name ranges (which can omit older rows
/// after a Hudi 0.15 -> 1.x upgrade). Retries once if `_version_` moves.
pub(crate) async fn read_archived_completed_instants_in_any_file(
    storage: &Storage,
    history_dir: &str,
    mut version: i64,
    requested: &HashSet<String>,
) -> Result<HashSet<String>> {
    if requested.is_empty() || version == 0 {
        return Ok(HashSet::new());
    }
    let mut retried = false;
    loop {
        let read = async {
            let manifest = read_manifest_at(storage, history_dir, version).await?;
            let times = archived_completion_times(storage, history_dir, &manifest, "", "~").await?;
            Ok(requested
                .iter()
                .filter(|instant| times.contains_key(*instant))
                .cloned()
                .collect())
        };
        match read.await {
            Err(error) if !retried => {
                let latest = read_version(storage, history_dir).await?;
                if latest == version {
                    return Err(error);
                }
                version = latest;
                retried = true;
            }
            result => return result,
        }
    }
}

/// Subset of `targets` rolled back with action `clustering` or `replacecommit`
/// by any completed rollback in the LSM history at `version`, stopping once
/// every target is matched (retrying once if the published manifest version
/// moves mid-read).
pub(crate) async fn read_archived_rolled_back_clustering_instants(
    storage: &Storage,
    history_dir: &str,
    version: i64,
    targets: &HashSet<String>,
) -> Result<HashSet<String>> {
    if targets.is_empty() || version == 0 {
        return Ok(HashSet::new());
    }
    read_current_history(storage, history_dir, |manifest| async move {
        let mut matched = HashSet::new();
        for entry in &manifest.files {
            // Do not prune by file-name range: upgraded history files can
            // hold instants later than both timestamps in their names.
            let found = rolled_back_clustering_in(storage, history_dir, entry).await?;
            for instant in found {
                if targets.contains(&instant) {
                    matched.insert(instant);
                }
            }
            if matched.len() == targets.len() {
                break;
            }
        }
        Ok(matched)
    })
    .await
}

async fn rolled_back_clustering_in(
    storage: &Storage,
    history_dir: &str,
    entry: &LsmFileEntry,
) -> Result<Vec<String>> {
    let read_error = |e: parquet::errors::ParquetError| {
        CoreError::Timeline(format!("read LSM file {}: {e}", entry.file_name))
    };
    let builder = open_history_file(storage, history_dir, entry).await?;
    let cols = ProjectionMask::columns(builder.parquet_schema(), ["action", "metadata"]);
    let mut batches = builder.with_projection(cols).build().map_err(read_error)?;
    let mut instants = Vec::new();
    while let Some(batch) = batches.try_next().await.map_err(read_error)? {
        let Some(actions) = string_column(&batch, "action", entry)? else {
            return Err(CoreError::Timeline(format!(
                "read LSM file {}: it has no 'action' column",
                entry.file_name
            )));
        };
        let Some(metadatas) = batch.column_by_name("metadata") else {
            return Err(CoreError::Timeline(format!(
                "read LSM file {}: it has no 'metadata' column",
                entry.file_name
            )));
        };
        let strict = arrow_cast::CastOptions {
            safe: false,
            ..Default::default()
        };
        let metadatas = arrow_cast::cast_with_options(metadatas, &DataType::Binary, &strict)
            .map_err(|e| {
                CoreError::Timeline(format!(
                    "read LSM file {}: column 'metadata': {e}",
                    entry.file_name
                ))
            })?;
        let Some(metadatas) = metadatas.as_any().downcast_ref::<BinaryArray>() else {
            continue;
        };
        for row in 0..batch.num_rows() {
            if !actions.is_valid(row) || actions.value(row) != "rollback" {
                continue;
            }
            if !metadatas.is_valid(row) || metadatas.value(row).is_empty() {
                continue;
            }
            let bytes = metadatas.value(row);
            // Hudi 1.0.2 upgrades from table version 6 store archived rollback
            // metadata as a bare Avro record without the `Obj\x01` container header.
            let meta = if bytes.starts_with(b"Obj\x01") {
                RollbackMetadata::from_avro_bytes(bytes)?
            } else {
                RollbackMetadata::from_bare_avro_bytes(bytes)?
            };
            instants.extend(meta.rolled_back_clustering_instants().map(str::to_string));
        }
    }
    Ok(instants)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::storage::fault::BeforeRequestStore;
    use arrow_array::{ArrayRef, BinaryArray, Int32Array, RecordBatch};
    use object_store::ObjectStore;
    use object_store::local::LocalFileSystem;
    use std::path::Path;

    const HISTORY: &str = "history";

    /// A day of elapsed time on a local-time timeline can span 25 hours of
    /// instant time across a clock change; the lookup reaches past both.
    #[test]
    fn archive_lookup_start_covers_a_day_across_a_clock_change() {
        // 2026-03-08 03:30 PDT is 24 elapsed hours after 2026-03-07 02:30 PST.
        assert!(archive_lookup_start("20260308033000000").as_str() <= "20260307023000000");
        assert_eq!(archive_lookup_start("20260308033000"), "20260307013000000");
        assert_eq!(archive_lookup_start("not an instant"), "");
    }

    pub(crate) fn history_file(rows: &[(&str, Option<&str>)]) -> Vec<u8> {
        let rows: Vec<_> = rows
            .iter()
            .map(|&(requested, completion)| (requested, completion, "deltacommit", None))
            .collect();
        history_file_with_actions(&rows)
    }

    /// One history row: `(requested, completion, action, plan)`.
    pub(crate) type HistoryRowSpec<'a> = (&'a str, Option<&'a str>, &'a str, Option<&'a [u8]>);

    /// A history file of [`HistoryRowSpec`] rows.
    pub(crate) fn history_file_with_actions(rows: &[HistoryRowSpec<'_>]) -> Vec<u8> {
        let schema = lsm_instant_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>; rows.len()])),
                Arc::new(BinaryArray::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
                Arc::new(Int32Array::from(vec![1; rows.len()])),
            ],
        )
        .unwrap();
        let mut parquet = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut parquet, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        parquet
    }

    /// Write `files` and publish `version` naming the ones in `manifest`.
    fn publish(base: &Path, version: i64, files: &[(&str, Vec<u8>)], manifest: &[&str]) {
        let history = base.join(HISTORY);
        std::fs::create_dir_all(&history).unwrap();
        for (name, bytes) in files {
            std::fs::write(history.join(name), bytes).unwrap();
        }
        let entries: Vec<LsmFileEntry> = manifest
            .iter()
            .map(|name| LsmFileEntry {
                file_name: name.to_string(),
                file_len: std::fs::metadata(history.join(name)).unwrap().len() as i64,
            })
            .collect();
        std::fs::write(
            history.join(format!("manifest_{version}")),
            serde_json::to_vec(&LsmManifest { files: entries }).unwrap(),
        )
        .unwrap();
        std::fs::write(history.join("_version_"), version.to_string()).unwrap();
    }

    fn storage_over(base: &Path, store: Arc<dyn ObjectStore>) -> Arc<Storage> {
        Storage::new_with_object_store(
            url::Url::from_directory_path(base).unwrap(),
            store,
            Arc::new(HudiConfigs::empty()),
        )
    }

    const A: &str = "20260101000000100_20260101000000100_0.parquet";
    const B: &str = "20260101000000200_20260101000000300_0.parquet";

    fn instants(instants: &[&str]) -> BTreeSet<String> {
        instants.iter().map(|i| i.to_string()).collect()
    }

    /// History files Java wrote (`crates/test/data/lsm_history_spark`, by
    /// Spark 3.5.5 with Hudi 1.1.1) read to the completion times Java's
    /// archived timeline reads back, delta commits, compactions and cleans
    /// alike.
    #[tokio::test]
    async fn test_read_history_written_by_java() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../test/data/lsm_history_spark")
            .canonicalize()
            .unwrap();
        let archived = std::fs::read_to_string(fixture.join("archived.txt")).unwrap();
        let archived: Vec<Vec<&str>> = archived
            .lines()
            .map(|line| line.split(' ').collect())
            .collect();
        let expected: HashMap<String, String> = archived
            .iter()
            .map(|fields| (fields[0].to_string(), fields[1].to_string()))
            .collect();
        let delta_commits: BTreeSet<String> = archived
            .iter()
            .filter(|fields| fields[2] == "deltacommit")
            .map(|fields| fields[0].to_string())
            .collect();
        assert!(delta_commits.len() > 1);

        let storage = storage_over(&fixture, Arc::new(LocalFileSystem::new()));
        let (version, manifest) = read_manifest(&storage, HISTORY).await.unwrap();
        assert_eq!(version, 6);
        assert_eq!(manifest.files.len(), 6);
        let all = archived_completion_times(&storage, HISTORY, &manifest, "0", "9")
            .await
            .unwrap();
        assert_eq!(all, expected);
        let read = read_archived_completion_times(&storage, HISTORY, &delta_commits)
            .await
            .unwrap();
        let expected_delta_commits: HashMap<String, String> = expected
            .into_iter()
            .filter(|(instant, _)| delta_commits.contains(instant))
            .collect();
        assert_eq!(read, expected_delta_commits);
    }

    /// A history file whose instant time column is missing or not a string
    /// fails the read, rather than reading as no archived instants.
    #[tokio::test]
    async fn test_read_history_file_of_unknown_layout_fails() {
        let instant_times = |field: Field, column: ArrayRef| {
            let schema = Arc::new(Schema::new(vec![
                field,
                Field::new("completionTime", DataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    column,
                    Arc::new(StringArray::from(vec![Some("20260101000000150")])),
                ],
            )
            .unwrap();
            let mut parquet = Vec::new();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(&mut parquet, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            parquet
        };
        let cases = [
            (
                instant_times(
                    Field::new("instantTime", DataType::Int64, false),
                    Arc::new(arrow_array::Int64Array::from(vec![20260101000000100])),
                ),
                "column 'instantTime' is Int64, not a string",
            ),
            (
                instant_times(
                    Field::new("requestedTime", DataType::Utf8, false),
                    Arc::new(StringArray::from(vec!["20260101000000100"])),
                ),
                "it has no 'instantTime' column",
            ),
        ];
        for (file, reason) in cases {
            let dir = tempfile::tempdir().unwrap();
            publish(dir.path(), 1, &[(A, file)], &[A]);
            let storage = storage_over(dir.path(), Arc::new(LocalFileSystem::new()));
            let error = read_archived_completion_times(
                &storage,
                HISTORY,
                &instants(&["20260101000000100"]),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(&error, CoreError::Timeline(message) if message.contains(reason)),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn test_archived_instants_completed_after_keeps_only_row_bearing_ones() {
        // All requested before the boundary and completed after it, so only the
        // action and the plan decide.
        let boundary = "20260101000001000";
        let completion = Some("20260101000002000");
        let plan: Option<&[u8]> = Some(b"plan");
        let rows = [
            ("20260101000000100", completion, "deltacommit", None),
            ("20260101000000200", completion, "commit", None),
            ("20260101000000300", completion, "replacecommit", plan),
            ("20260101000000400", completion, "commit", plan),
            ("20260101000000500", completion, "deltacommit", plan),
            ("20260101000000600", completion, "clean", plan),
            ("20260101000000700", completion, "rollback", None),
            ("20260101000000800", completion, "savepoint", None),
            ("20260101000000900", completion, "a_future_action", None),
            ("20260101000000910", completion, "restore", None),
            ("20260101000000920", completion, "indexing", None),
            ("20260101000000930", completion, "compaction", None),
            ("20260101000000940", completion, "logcompaction", None),
            // Outside: completed before the boundary, requested at it.
            (
                "20260101000000950",
                Some("20260101000000990"),
                "deltacommit",
                None,
            ),
            ("20260101000001000", completion, "deltacommit", None),
        ];
        let name = "20260101000000100_20260101000001000_0.parquet";
        // Named newer first, as an upgrade from table version 6 can name a
        // file, with both name parts over a day before the boundary: its rows
        // are read all the same.
        let reversed = "20251230000000020_20251230000000010_0.parquet";
        let reversed_rows = [("20260101000000150", completion, "deltacommit", None)];
        let dir = tempfile::tempdir().unwrap();
        publish(
            dir.path(),
            1,
            &[
                (name, history_file_with_actions(&rows)),
                (reversed, history_file_with_actions(&reversed_rows)),
            ],
            &[name, reversed],
        );
        let storage = storage_over(dir.path(), Arc::new(LocalFileSystem::new()));
        let mut kept: Vec<String> = archived_instants_completed_after(&storage, HISTORY, boundary)
            .await
            .unwrap()
            .into_iter()
            .map(|(requested, _)| requested)
            .collect();
        kept.sort();
        assert_eq!(
            kept,
            [
                "20260101000000100",
                "20260101000000150",
                "20260101000000200",
                "20260101000000300",
                "20260101000000900",
            ],
            "data writes, a replacecommit and an unknown action count, from a file of any \
             name; compactions (a commit or deltacommit with a plan), cleans, rollbacks, \
             savepoints, restores and indexing do not"
        );
    }

    /// What this reader cannot interpret counts the instant, so the read is
    /// refused rather than missing it: a history without an `action` column,
    /// and a plan stored as something other than binary.
    #[tokio::test]
    async fn test_archived_instants_completed_after_counts_what_it_cannot_read() {
        let write = |columns: Vec<(&str, ArrayRef)>| {
            let batch = RecordBatch::try_from_iter(columns).unwrap();
            let mut parquet = Vec::new();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(&mut parquet, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            parquet
        };
        let strings = |values: &[&str]| Arc::new(StringArray::from(values.to_vec())) as ArrayRef;
        let completion = "20260101000002000";
        let no_action = write(vec![
            ("instantTime", strings(&["20260101000000100"])),
            ("completionTime", strings(&[completion])),
        ]);
        let text_plan = write(vec![
            ("instantTime", strings(&["20260101000000200"])),
            ("completionTime", strings(&[completion])),
            ("action", strings(&["commit"])),
            ("plan", strings(&["a plan"])),
        ]);
        let (first, second) = (
            "20260101000000100_20260101000000100_0.parquet",
            "20260101000000200_20260101000000200_0.parquet",
        );
        let dir = tempfile::tempdir().unwrap();
        publish(
            dir.path(),
            1,
            &[(first, no_action), (second, text_plan)],
            &[first, second],
        );
        let storage = storage_over(dir.path(), Arc::new(LocalFileSystem::new()));
        let mut kept: Vec<String> =
            archived_instants_completed_after(&storage, HISTORY, "20260101000001000")
                .await
                .unwrap()
                .into_iter()
                .map(|(requested, _)| requested)
                .collect();
        kept.sort();
        assert_eq!(kept, ["20260101000000100", "20260101000000200"]);
    }

    /// Completion times come from the files whose range holds an instant
    /// asked for, and an instant archived without one maps to its requested
    /// time.
    #[tokio::test]
    async fn test_read_archived_completion_times() {
        let dir = tempfile::tempdir().unwrap();
        publish(
            dir.path(),
            1,
            &[
                (
                    A,
                    history_file(&[("20260101000000100", Some("20260101000000150"))]),
                ),
                (
                    B,
                    history_file(&[
                        ("20260101000000200", None),
                        ("20260101000000300", Some("20260101000000350")),
                    ]),
                ),
            ],
            &[A, B],
        );
        let storage = storage_over(dir.path(), Arc::new(LocalFileSystem::new()));
        let times = read_archived_completion_times(
            &storage,
            HISTORY,
            &instants(&[
                "20260101000000200",
                "20260101000000250",
                "20260101000000300",
            ]),
        )
        .await
        .unwrap();
        assert_eq!(
            times,
            HashMap::from([
                (
                    "20260101000000200".to_string(),
                    "20260101000000200".to_string()
                ),
                (
                    "20260101000000300".to_string(),
                    "20260101000000350".to_string()
                ),
            ])
        );
        assert!(
            read_archived_completion_times(&storage, "missing", &instants(&["20260101000000100"]))
                .await
                .unwrap()
                .is_empty(),
            "no history reads as none"
        );

        assert_eq!(
            read_archived_completion_times(&storage, HISTORY, &instants(&["20260101000000200"]))
                .await
                .unwrap(),
            HashMap::from([(
                "20260101000000200".to_string(),
                "20260101000000200".to_string()
            )]),
            "only the instants asked for"
        );

        std::fs::remove_file(dir.path().join(HISTORY).join(B)).unwrap();
        assert_eq!(
            read_archived_completion_times(
                &storage,
                HISTORY,
                &instants(&["20260101000000100", "20260101000000400"])
            )
            .await
            .unwrap()
            .len(),
            1,
            "a file whose range holds no instant asked for is not read, though it lies between them"
        );
    }

    /// A history file named newer instant first, as the upgrade from table
    /// version 6 can name a batch by its first and last rows, need not bound
    /// its instants: a read finds an instant below both name parts and one
    /// above both without failing on the name, and archival selects files by
    /// the name parts as written.
    #[tokio::test]
    async fn test_reversed_history_file_name_is_read_for_any_instant() {
        const REVERSED: &str = "20260101000000500_20260101000000300_0.parquet";
        let dir = tempfile::tempdir().unwrap();
        publish(
            dir.path(),
            1,
            &[
                (
                    A,
                    history_file(&[("20260101000000100", Some("20260101000000150"))]),
                ),
                (
                    REVERSED,
                    history_file(&[
                        ("20260101000000500", Some("20260101000000550")),
                        ("20260101000000600", Some("20260101000000650")),
                        ("20260101000000200", Some("20260101000000250")),
                        ("20260101000000300", Some("20260101000000350")),
                    ]),
                ),
            ],
            &[A, REVERSED],
        );
        let storage = storage_over(dir.path(), Arc::new(LocalFileSystem::new()));
        // Each alone, so a range open on one side only cannot pass.
        for (instant, completed) in [
            ("20260101000000200", "20260101000000250"),
            ("20260101000000600", "20260101000000650"),
        ] {
            let times = read_archived_completion_times(&storage, HISTORY, &instants(&[instant]))
                .await
                .unwrap();
            assert_eq!(
                times,
                HashMap::from([(instant.to_string(), completed.to_string())]),
                "{instant}"
            );
        }
        // Archival compares the name parts as written, as it did: a range
        // spanning both reads the file, a single instant between or above them
        // does not.
        let (_, manifest) = read_manifest(&storage, HISTORY).await.unwrap();
        let times = archived_completion_times(
            &storage,
            HISTORY,
            &manifest,
            "20260101000000100",
            "20260101000000600",
        )
        .await
        .unwrap();
        for (instant, completed) in [
            ("20260101000000100", "20260101000000150"),
            ("20260101000000200", "20260101000000250"),
            ("20260101000000600", "20260101000000650"),
        ] {
            assert_eq!(
                times.get(instant).map(String::as_str),
                Some(completed),
                "{instant}"
            );
        }
        for instant in ["20260101000000400", "20260101000000600"] {
            let times = archived_completion_times(&storage, HISTORY, &manifest, instant, instant)
                .await
                .unwrap();
            assert!(times.is_empty(), "{instant}: {times:?}");
        }
    }

    /// A `_version_` that is missing or does not parse, as a Java archiver can
    /// leave it while it publishes, reads as the highest `manifest_N` listed.
    #[tokio::test]
    async fn test_read_manifest_without_a_readable_version_takes_the_latest_listed() {
        let dir = tempfile::tempdir().unwrap();
        let a = history_file(&[("20260101000000100", None)]);
        for version in [1, 2, 10] {
            publish(dir.path(), version, &[(A, a.clone())], &[A]);
        }
        let storage = storage_over(dir.path(), Arc::new(LocalFileSystem::new()));
        let version_file = dir.path().join(HISTORY).join("_version_");
        std::fs::write(&version_file, "2").unwrap();
        assert_eq!(read_manifest(&storage, HISTORY).await.unwrap().0, 2);
        std::fs::write(&version_file, "not a version").unwrap();
        assert_eq!(read_manifest(&storage, HISTORY).await.unwrap().0, 10);
        std::fs::remove_file(&version_file).unwrap();
        assert_eq!(read_manifest(&storage, HISTORY).await.unwrap().0, 10);
    }

    /// A manifest or file the current version names that another writer
    /// removes after publishing a newer version is read again from that
    /// version; one that is gone with no newer version fails the read.
    #[tokio::test]
    async fn test_read_archived_completion_times_follows_a_newer_version() {
        for gone in ["manifest_1", A] {
            let dir = tempfile::tempdir().unwrap();
            let a = history_file(&[("20260101000000100", Some("20260101000000150"))]);
            publish(dir.path(), 1, &[(A, a.clone())], &[A]);
            let base = dir.path().to_path_buf();
            let gone_path = base.join(HISTORY).join(gone);
            let store = BeforeRequestStore::before_get(
                Arc::new(LocalFileSystem::new()),
                move |path| path.as_ref().ends_with(gone),
                Box::pin(async move {
                    // Version 2 holds A's instant and B's, in a file of its own.
                    publish(
                        &base,
                        2,
                        &[(
                            B,
                            history_file(&[
                                ("20260101000000100", Some("20260101000000150")),
                                ("20260101000000200", Some("20260101000000250")),
                            ]),
                        )],
                        &[B],
                    );
                    std::fs::remove_file(gone_path).unwrap();
                }),
            );
            let storage = storage_over(dir.path(), store.clone());
            let times = read_archived_completion_times(
                &storage,
                HISTORY,
                &instants(&["20260101000000100", "20260101000000200"]),
            )
            .await
            .unwrap();
            assert!(!store.is_armed(), "{gone} was read");
            assert_eq!(times.len(), 2, "{gone}: {times:?}");
        }

        let dir = tempfile::tempdir().unwrap();
        publish(
            dir.path(),
            1,
            &[(A, history_file(&[("20260101000000100", None)]))],
            &[A],
        );
        std::fs::remove_file(dir.path().join(HISTORY).join(A)).unwrap();
        let storage = storage_over(dir.path(), Arc::new(LocalFileSystem::new()));
        assert!(
            read_archived_completion_times(&storage, HISTORY, &instants(&["20260101000000100"]))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_read_archived_rolled_back_clustering_instants_reads_bare_avro_record() {
        use crate::schema::avsc::hoodie_rollback_metadata_schema;
        use apache_avro::types::Value;

        let target = "20260101000000100";
        let schema = hoodie_rollback_metadata_schema().unwrap();
        let record = Value::Record(vec![
            (
                "startRollbackTime".to_string(),
                Value::String("20260101000000200".to_string()),
            ),
            ("timeTakenInMillis".to_string(), Value::Long(10)),
            ("totalFilesDeleted".to_string(), Value::Int(1)),
            (
                "commitsRollback".to_string(),
                Value::Array(vec![Value::String(target.to_string())]),
            ),
            ("partitionMetadata".to_string(), Value::Map(HashMap::new())),
            (
                "version".to_string(),
                Value::Union(0, Box::new(Value::Int(1))),
            ),
            (
                "instantsRollback".to_string(),
                Value::Array(vec![Value::Record(vec![
                    ("commitTime".to_string(), Value::String(target.to_string())),
                    (
                        "action".to_string(),
                        Value::String("clustering".to_string()),
                    ),
                ])]),
            ),
        ]);
        let bare = apache_avro::to_avro_datum(schema, record).unwrap();
        assert!(!bare.starts_with(b"Obj\x01"));

        let lsm_schema = lsm_instant_schema();
        let batch = RecordBatch::try_new(
            lsm_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["20260101000000200"])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("20260101000000250")])),
                Arc::new(StringArray::from(vec!["rollback"])),
                Arc::new(BinaryArray::from(vec![Some(bare.as_slice())])),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>])),
                Arc::new(Int32Array::from(vec![1])),
            ],
        )
        .unwrap();
        let mut parquet = Vec::new();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut parquet, lsm_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let dir = tempfile::tempdir().unwrap();
        publish(dir.path(), 1, &[(A, parquet)], &[A]);
        let storage = storage_over(dir.path(), Arc::new(LocalFileSystem::new()));
        let targets = HashSet::from([target.to_string()]);
        let found = read_archived_rolled_back_clustering_instants(&storage, HISTORY, 1, &targets)
            .await
            .unwrap();
        assert_eq!(found, targets);
    }
}
