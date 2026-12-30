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
//! Inline compaction of the metadata table (Java
//! `HoodieBackedTableMetadataWriter.compactIfNecessary`).
//!
//! Runs inside a data write's completion critical section once the metadata
//! table holds `hoodie.metadata.compact.max.delta.commits` delta commits since
//! its latest compaction. Every file slice with log files that completed before
//! the compaction's instant gets a new base HFile. A base record no log block
//! touches is copied as its key and value bytes, never decoded; a touched
//! record is merged with Java's `HoodieMetadataPayload` semantics, which for
//! `record_index` is the newer record's bytes as they are.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use apache_avro::Schema as AvroSchema;

use crate::Result;
use crate::error::CoreError;
use crate::file_group::log_file::scanner::{HFileRecordGroup, LogFileScanner};
use crate::hfile::{CompressionCodec, HFileBuilder, HFileReader, HFileRecord};
use crate::metadata::commit::{HoodieCommitMetadata, HoodieWriteStat};
use crate::metadata::compaction::{CompactionOperation, CompactionPlan};
use crate::metadata::payload_merger::MetadataPayloadMerger;
use crate::metadata::table::encode::{
    ColumnStatsMetadata, FilesMetadataEntry, StatsIndexVersion, decode_column_stats_entry,
    encode_column_stats, encode_files_record, encode_partition_stats, hoodie_metadata_schema_json,
    metadata_schema,
};
use crate::metadata::table::records::{
    FilesPartitionRecord, MetadataPartitionType, MetadataRecordType,
    decode_files_partition_record_with_schema,
};
use crate::storage::Storage;
use crate::table::Table;
use crate::timeline::instant::Action;
use crate::timeline::selector::InstantRange;
use crate::write::rollback::PendingInstant;

const METADATA_BASE: &str = ".hoodie/metadata";
pub(crate) const MDT_TIMELINE: &str = ".hoodie/metadata/.hoodie/timeline";
const MAX_DELTA_COMMITS: &str = "hoodie.metadata.compact.max.delta.commits";
/// Twice Java's default: each compaction rewrites every metadata file group
/// with log files under the write's lock, so fewer, larger ones cost writes less.
const DEFAULT_MAX_DELTA_COMMITS: usize = 20;
/// Java's default `hoodie.hfile.block.size`.
const HFILE_BLOCK_SIZE: usize = 1024 * 1024;
/// Slices compacted at once. Each holds its whole base file and its output in
/// memory, so this keeps the peak near two record index shards however many
/// cores the writer has.
const MAX_CONCURRENT_SLICES: usize = 2;
/// Java `HoodieAvroHFileWriter` records a base file's key range in its file info.
const MIN_RECORD_KEY: &str = "minRecordKey";
const MAX_RECORD_KEY: &str = "maxRecordKey";

/// How a metadata partition combines successive records of one key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MergeKind {
    /// `combineFileSystemMetadata`.
    Files,
    /// `mergeColumnStatsRecords`; `partition_stats` encodes with its own type.
    Stats { partition_stats: bool },
    /// The newer record replaces the older one.
    NewerWins,
}

impl MergeKind {
    /// The partitions this writer knows the payload semantics of; others are
    /// left for the engine that created them.
    fn of(partition: &str) -> Option<Self> {
        if partition == MetadataPartitionType::Files.partition_name() {
            Some(Self::Files)
        } else if partition == MetadataPartitionType::ColumnStats.partition_name() {
            Some(Self::Stats {
                partition_stats: false,
            })
        } else if partition == MetadataPartitionType::PartitionStats.partition_name() {
            Some(Self::Stats {
                partition_stats: true,
            })
        } else if partition == MetadataPartitionType::RecordIndex.partition_name() {
            Some(Self::NewerWins)
        } else {
            None
        }
    }
}

/// One metadata file slice to compact.
struct SliceToCompact {
    partition: String,
    file_id: String,
    kind: MergeKind,
    /// Relative to the data table base, like the log paths.
    base_path: Option<String>,
    log_paths: Vec<String>,
}

impl SliceToCompact {
    fn base_instant(&self) -> Option<String> {
        let name = self.base_path.as_deref().map(file_name)?;
        name.rsplit_once('_')
            .map(|(_, rest)| rest.trim_end_matches(".hfile").to_string())
    }
}

fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn max_delta_commits(table: &Table) -> usize {
    table
        .hudi_configs
        .as_options()
        .get(MAX_DELTA_COMMITS)
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|n| *n >= 1)
        .unwrap_or(DEFAULT_MAX_DELTA_COMMITS)
}

/// Whether [`compact_metadata_table_if_needed`] would find nothing to do
/// after a write that has just added its metadata delta commit, judged by
/// the metadata timeline that write opened: it listed no pending instant, so
/// there is no compaction to roll back, and its delta commits since the
/// latest compaction, with the one the write added, stay under the threshold.
///
/// `false` when the write opened no metadata table, and whenever the
/// timeline has to be listed to decide. Only for a handle whose metadata
/// table was opened by the write that is completing.
pub(crate) fn metadata_compaction_not_due(table: &Table) -> bool {
    let max_delta_commits = max_delta_commits(table);
    let Some(metadata_table) = table.opened_metadata_table() else {
        return false;
    };
    let timeline = &metadata_table.timeline;
    if !timeline.listed.pending.is_empty() {
        return false;
    }
    let delta_commits =
        delta_commits_to_compact(timeline.completed_commits.iter().map(|instant| {
            (
                instant.action.as_ref(),
                instant.requested_time.as_str(),
                instant.completion_time.as_deref(),
            )
        }));
    delta_commits + 1 < max_delta_commits
}

/// How many delta commits completed after the latest compaction was requested,
/// among the completed instants of the metadata timeline, each as its action,
/// requested time and completion time. Java counts the same ones
/// (`CompactionUtils.getDeltaCommitsSinceLatestCompaction`): the log files of a
/// delta commit requested before the compaction and completed after it are left
/// for the next one.
fn delta_commits_to_compact<'a>(
    completed: impl Iterator<Item = (&'a str, &'a str, Option<&'a str>)> + Clone,
) -> usize {
    let latest_compaction = completed
        .clone()
        .filter(|(action, ..)| *action == "commit")
        .map(|(_, requested, _)| requested)
        .max();
    completed
        .filter(|(action, requested, completion)| {
            *action == "deltacommit"
                && latest_compaction.is_none_or(|latest| completion.unwrap_or(requested) > latest)
        })
        .count()
}

/// Compact the metadata table when its delta commits since the latest
/// compaction reach the threshold. Called with the table lock held, after
/// the data instant completed; returns the compaction instant, if one ran.
///
/// Skips while a data instant is pending whose metadata delta commit has
/// completed. Merging that delta commit's log files would put a write that can
/// still fail into a base file. Leaving them out would lose them, because a log
/// file belongs to the slice of the last compaction before its delta commit
/// completed. A pending write, compaction or clustering or a running index build
/// is about to complete one, and a pending rollback may still take one back, so
/// these hold the compaction back either way; any other pending instant, such as
/// a clean that no one finishes, does not. Java
/// does not skip: it schedules the compaction 1 ms below the earliest pending
/// data instant whose metadata delta commit completed, and its planner leaves
/// out log files that completed after that time.
pub(crate) async fn compact_metadata_table_if_needed(
    table: &mut Table,
    codec: CompressionCodec,
) -> Result<Option<String>> {
    if !table.is_metadata_table_enabled() {
        return Ok(None);
    }
    let max_delta_commits = max_delta_commits(table);
    let storage = table.file_system_view.storage.clone();
    let instant = crate::write::append::generate_instant_time(
        &crate::write::metadata::timeline_timezone(&table.hudi_configs),
    )
    .await;
    let timeline = crate::write::rollback::list_timeline(storage.as_ref(), MDT_TIMELINE).await?;
    let mut blocked = false;
    for pending in &timeline.pending {
        if pending.action == "compaction" {
            rollback_metadata_compaction(
                storage.as_ref(),
                &pending.timestamp,
                &pending.fencing_files,
            )
            .await?;
        } else {
            blocked = true;
        }
    }
    if blocked {
        return Ok(None);
    }
    let delta_commits = delta_commits_to_compact(timeline.completed.iter().map(|instant| {
        (
            instant.action.as_str(),
            instant.timestamp.as_str(),
            instant.completion_time.as_deref(),
        )
    }));
    if delta_commits < max_delta_commits {
        return Ok(None);
    }
    let data_timeline_dir = crate::write::append::timeline_dir(table);
    let data_timeline =
        crate::write::rollback::list_timeline(storage.as_ref(), &data_timeline_dir).await?;
    if data_timeline
        .pending
        .iter()
        .any(holds_back_metadata_compaction)
    {
        return Ok(None);
    }

    let (slices, archived) = slices_to_compact(storage.as_ref(), &instant).await?;
    if slices.is_empty() || !base_schemas_match(storage.as_ref(), &slices).await? {
        return Ok(None);
    }
    // Not the instants a reader accepts: those come from the active timelines,
    // and what the compaction leaves out here is lost with the slice.
    let merged: HashSet<String> = slices
        .iter()
        .flat_map(|slice| &slice.log_paths)
        .filter_map(|path| crate::write::metadata::mdt_file_instant(path))
        .collect();
    // An instant that the check above lets pass, such as a clean, or a write that
    // stored its requested file after it and whose host's clock is far behind.
    // Either can still fail.
    let pending = table.timeline.all_pending_instant_times().await?;
    if pending.iter().any(|instant| merged.contains(instant)) {
        return Ok(None);
    }
    let range = InstantRange::exact_match(merged, "UTC");
    let version = crate::write::metadata::current_stats_index_version(table).await?;
    let plan = compaction_plan(&slices);
    crate::write::fence_timeline_instant(
        storage.as_ref(),
        MDT_TIMELINE,
        &instant,
        Action::Compaction,
        plan.to_avro_bytes()?,
        Vec::new(),
    )
    .await?;
    match write_compacted_slices(table, &slices, &range, version, &instant, codec).await {
        Ok(stats) => {
            let timezone = crate::write::metadata::timeline_timezone(&table.hudi_configs);
            complete_metadata_compaction(storage.as_ref(), &instant, stats, &timezone).await?;
            let archived = merged_archived_commits(&slices, &archived);
            if !archived.is_empty() {
                log::warn!(
                    "metadata table compaction {instant} merged commits that were archived \
                     before any compaction had merged them, by metadata partition: {archived:?}. \
                     Rows of these commits that reads left out can be back, including old copies \
                     of keys written or deleted since. To find and remove those copies, see \
                     https://github.com/apache/hudi-rs/issues/1531"
                );
            }
            Ok(Some(instant))
        }
        Err(error) => {
            let fencing = [
                format!("{instant}.compaction.inflight"),
                format!("{instant}.compaction.requested"),
            ];
            let _ = rollback_metadata_compaction(storage.as_ref(), &instant, &fencing).await;
            Err(error)
        }
    }
}

fn holds_back_metadata_compaction(pending: &PendingInstant) -> bool {
    match pending.action.as_str() {
        "clean" | "savepoint" => false,
        "indexing" => pending
            .fencing_files
            .iter()
            .any(|name| name.ends_with(".inflight")),
        _ => true,
    }
}

/// Delete what a compaction that never completed wrote: its base files, then
/// its fencing files. Its base files are not read before the commit
/// completes, and a slice's log files stay where they were.
async fn rollback_metadata_compaction(
    storage: &Storage,
    instant: &str,
    fencing: &[String],
) -> Result<()> {
    let suffix = format!("_{instant}.hfile");
    for partition in list_metadata_partitions(storage).await? {
        let dir = format!("{METADATA_BASE}/{partition}");
        for file in storage.list_files(Some(&dir)).await? {
            if file.name.ends_with(&suffix) {
                storage.delete_file(&format!("{dir}/{}", file.name)).await?;
            }
        }
    }
    for name in fencing
        .iter()
        .filter(|name| name.ends_with(".inflight"))
        .chain(fencing.iter().filter(|name| name.ends_with(".requested")))
    {
        match storage.delete_file(&format!("{MDT_TIMELINE}/{name}")).await {
            Ok(()) => {}
            Err(crate::storage::error::StorageError::ObjectStoreError(
                object_store::Error::NotFound { .. },
            )) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

async fn list_metadata_partitions(storage: &Storage) -> Result<Vec<String>> {
    match storage.list_dirs(Some(METADATA_BASE)).await {
        Ok(dirs) => Ok(dirs.into_iter().filter(|dir| dir != ".hoodie").collect()),
        Err(crate::storage::error::StorageError::ObjectStoreError(
            object_store::Error::NotFound { .. },
        )) => Ok(Vec::new()),
        Err(error) => Err(error.into()),
    }
}

/// The slices a compaction at `instant` merges, and the instants of listed files
/// that were found in the metadata timeline's history.
async fn slices_to_compact(
    storage: &Storage,
    instant: &str,
) -> Result<(Vec<SliceToCompact>, HashSet<String>)> {
    let mut partitions = list_metadata_partitions(storage).await?;
    partitions.sort();
    let (partitions, kinds): (Vec<String>, Vec<MergeKind>) = partitions
        .into_iter()
        .filter_map(|partition| MergeKind::of(&partition).map(|kind| (partition, kind)))
        .unzip();
    let (latest, archived) =
        crate::write::metadata::mdt_slices_to_compact(storage, &partitions, instant).await?;
    let mut slices = Vec::new();
    for ((partition, kind), latest) in partitions.iter().zip(kinds).zip(latest) {
        for (file_id, base_path, log_paths) in latest {
            slices.push(SliceToCompact {
                partition: partition.clone(),
                file_id,
                kind,
                base_path,
                log_paths,
            });
        }
    }
    Ok((slices, archived))
}

/// The commits among `archived` whose log files `slices` merge, by metadata
/// partition.
fn merged_archived_commits<'a>(
    slices: &'a [SliceToCompact],
    archived: &HashSet<String>,
) -> BTreeMap<&'a str, BTreeSet<String>> {
    let mut merged: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
    for slice in slices {
        for path in &slice.log_paths {
            if let Some(commit) = crate::write::metadata::mdt_file_instant(path)
                && archived.contains(&commit)
            {
                merged.entry(&slice.partition).or_default().insert(commit);
            }
        }
    }
    merged
}

/// Whether every slice's base file was written with the output schema, read
/// from its file info alone. [`compact_slice`] refuses a base written with
/// another schema (one an older Java release wrote, before `valueType`);
/// found here, the compaction is skipped before anything is fenced or read
/// whole, which every write past the threshold would otherwise repeat.
async fn base_schemas_match(storage: &Storage, slices: &[SliceToCompact]) -> Result<bool> {
    let hfile_error = |e: crate::hfile::HFileError| CoreError::HFile(e.to_string());
    let output = metadata_schema()?.canonical_form();
    for path in slices.iter().filter_map(|slice| slice.base_path.as_deref()) {
        let reader = HFileReader::open_ranged(storage, path)
            .await
            .map_err(hfile_error)?;
        if let Some(schema) = reader.get_avro_schema().map_err(hfile_error)?
            && schema.canonical_form() != output
        {
            log::debug!("metadata table compaction skipped: {path} has another schema");
            return Ok(false);
        }
    }
    Ok(true)
}

fn compaction_plan(slices: &[SliceToCompact]) -> CompactionPlan {
    let operations = slices
        .iter()
        .map(|slice| CompactionOperation {
            base_instant_time: slice.base_instant().or_else(|| {
                slice
                    .log_paths
                    .first()
                    .and_then(|path| file_name(path).split('_').nth(1))
                    .map(|instant| instant.split('.').next().unwrap_or(instant).to_string())
            }),
            delta_file_paths: Some(
                slice
                    .log_paths
                    .iter()
                    .map(|path| file_name(path).to_string())
                    .collect(),
            ),
            data_file_path: slice
                .base_path
                .as_deref()
                .map(|path| file_name(path).to_string()),
            file_id: Some(slice.file_id.clone()),
            partition_path: Some(slice.partition.clone()),
            metrics: None,
            bootstrap_file_path: None,
        })
        .collect();
    CompactionPlan {
        operations: Some(operations),
        extra_metadata: Some(HashMap::new()),
        version: Some(CompactionPlan::LATEST_VERSION),
        strategy: None,
        preserve_hoodie_metadata: Some(false),
        missing_schedule_partitions: None,
    }
}

/// Writes every slice's new base file on the write task pool and returns
/// their write stats. On a failure the caller's rollback deletes what was
/// written.
async fn write_compacted_slices(
    table: &Table,
    slices: &[SliceToCompact],
    range: &InstantRange,
    version: StatsIndexVersion,
    instant: &str,
    codec: CompressionCodec,
) -> Result<Vec<HoodieWriteStat>> {
    let storage = table.file_system_view.storage.clone();
    let tasks = slices
        .iter()
        .map(|slice| {
            let storage = storage.clone();
            let scanner = LogFileScanner::new(table.hudi_configs.clone(), storage.clone());
            let range = range.clone();
            let instant = instant.to_string();
            let (partition, file_id, kind) =
                (slice.partition.clone(), slice.file_id.clone(), slice.kind);
            let (base_path, log_paths) = (slice.base_path.clone(), slice.log_paths.clone());
            let prev_commit = slice.base_instant().unwrap_or_else(|| "null".to_string());
            let task: futures::future::BoxFuture<'static, Result<HoodieWriteStat>> =
                Box::pin(async move {
                    let base = match &base_path {
                        Some(path) => Some(storage.get_file_data(path).await?.to_vec()),
                        None => None,
                    };
                    let num_log_files = log_paths.len() as i64;
                    let groups = scanner.scan_hfile_records(log_paths, &range).await?;
                    let (bytes, num_records) = tokio::task::spawn_blocking(move || {
                        compact_slice(kind, base, groups, version, codec)
                    })
                    .await
                    .map_err(|e| {
                        CoreError::Write(format!("metadata compaction task failed: {e}"))
                    })??;
                    let name = format!("{file_id}_0-0-0_{instant}.hfile");
                    let relative = format!("{partition}/{name}");
                    let size = bytes.len() as i64;
                    storage
                        .put_file(&format!("{METADATA_BASE}/{relative}"), bytes)
                        .await?;
                    Ok(HoodieWriteStat {
                        file_id: Some(file_id),
                        path: Some(relative),
                        base_file: Some(name),
                        prev_commit: Some(prev_commit),
                        num_writes: Some(num_records as i64),
                        total_write_bytes: Some(size),
                        file_size_in_bytes: Some(size),
                        partition_path: Some(partition),
                        total_log_files_compacted: Some(num_log_files),
                        ..Default::default()
                    })
                });
            task
        })
        .collect();
    let parallelism = MAX_CONCURRENT_SLICES.min(crate::write::write_task_parallelism(table));
    crate::write::run_write_tasks(tasks, parallelism)
        .await
        .into_iter()
        .collect()
}

async fn complete_metadata_compaction(
    storage: &Storage,
    instant: &str,
    stats: Vec<HoodieWriteStat>,
    timezone: &str,
) -> Result<()> {
    let metadata = HoodieCommitMetadata {
        version: Some(1),
        operation_type: Some("COMPACT".to_string()),
        partition_to_write_stats: Some(crate::write::stats_by_partition(stats)),
        compacted: Some(true),
        extra_metadata: Some(HashMap::from([(
            "schema".to_string(),
            hoodie_metadata_schema_json()?.to_string(),
        )])),
        partition_to_replace_file_ids: None,
    };
    let completion = crate::write::append::generate_instant_time(timezone).await;
    storage
        .put_file_if_absent(
            &format!("{MDT_TIMELINE}/{instant}_{completion}.commit"),
            metadata.to_avro_bytes()?,
        )
        .await?;
    Ok(())
}

/// A key's state after the records merged into it so far.
enum Merged {
    /// A delete block removed the key.
    Deleted,
    /// Record bytes as written, with the schema they were written with.
    Raw {
        value: Vec<u8>,
        schema: Option<Arc<AvroSchema>>,
    },
    Files(FilesPartitionRecord),
    Stats(ColumnStatsMetadata),
}

/// Whether bytes written with `schema` read as they are under the output
/// schema; cached by schema identity, since a slice's blocks share a few.
struct SchemaCheck {
    output_canonical: String,
    known: HashMap<*const AvroSchema, bool>,
}

impl SchemaCheck {
    fn matches(&mut self, schema: Option<&Arc<AvroSchema>>) -> bool {
        let Some(schema) = schema else {
            return true;
        };
        let output = &self.output_canonical;
        *self
            .known
            .entry(Arc::as_ptr(schema))
            .or_insert_with(|| schema.canonical_form() == *output)
    }
}

/// Bytes of `value`, written with `schema`, under the output schema: the
/// bytes themselves, which requires the schemas to agree.
///
/// Records from another schema are refused rather than resolved: the
/// metadata schema's stats unions hold several wrappers of one shape (date and
/// int, timestamp-micros and long), and generic resolution picks the first,
/// which would retype every such bound.
fn output_bytes(
    check: &mut SchemaCheck,
    value: Vec<u8>,
    schema: Option<&Arc<AvroSchema>>,
) -> Result<Vec<u8>> {
    if check.matches(schema) {
        Ok(value)
    } else {
        Err(schema_mismatch())
    }
}

fn schema_mismatch() -> CoreError {
    CoreError::Unsupported(
        "metadata table compaction requires records written with the metadata schema this \
         writer uses"
            .to_string(),
    )
}

fn decode_files(key: &str, value: &[u8], schema: &AvroSchema) -> Result<FilesPartitionRecord> {
    decode_files_partition_record_with_schema(
        &HFileRecord::from_str_key(key, value.to_vec()),
        schema,
    )
}

/// Merge `next` onto `prev` with `HoodieMetadataPayload.preCombine`: a delete
/// on either side resets the key, and otherwise the partition's combine rule
/// applies.
fn merge(
    kind: MergeKind,
    key: &str,
    prev: Merged,
    next: Merged,
    output: &AvroSchema,
) -> Result<Merged> {
    if matches!(prev, Merged::Deleted) || matches!(next, Merged::Deleted) {
        return Ok(next);
    }
    match kind {
        MergeKind::NewerWins => Ok(next),
        MergeKind::Files => {
            let mut prev = into_files(key, prev, output)?;
            let next = into_files(key, next, output)?;
            MetadataPayloadMerger.merge_file_infos(&mut prev.files, &next.files);
            Ok(Merged::Files(prev))
        }
        MergeKind::Stats { .. } => match (into_stats(&prev, output)?, into_stats(&next, output)?) {
            (Some(prev), Some(next)) => Ok(Merged::Stats(
                MetadataPayloadMerger.merge_column_stats(&prev, &next),
            )),
            _ => Ok(next),
        },
    }
}

fn into_files(key: &str, merged: Merged, output: &AvroSchema) -> Result<FilesPartitionRecord> {
    match merged {
        Merged::Files(record) => Ok(record),
        Merged::Raw { value, schema } => {
            decode_files(key, &value, schema.as_deref().unwrap_or(output))
        }
        Merged::Stats(_) | Merged::Deleted => Err(CoreError::MetadataTable(format!(
            "metadata files record '{key}' merged with a non-files record"
        ))),
    }
}

fn into_stats(merged: &Merged, output: &AvroSchema) -> Result<Option<ColumnStatsMetadata>> {
    match merged {
        Merged::Stats(stats) => Ok(Some(stats.clone())),
        Merged::Raw { value, schema } => {
            decode_column_stats_entry(value, Some(schema.as_deref().unwrap_or(output)))
        }
        Merged::Files(_) | Merged::Deleted => Ok(None),
    }
}

/// The bytes a merged key is written as, or `None` when it is deleted.
fn encode_merged(
    kind: MergeKind,
    key: &str,
    merged: Merged,
    check: &mut SchemaCheck,
    version: StatsIndexVersion,
) -> Result<Option<Vec<u8>>> {
    Ok(match merged {
        Merged::Deleted => None,
        Merged::Raw { value, schema } => Some(output_bytes(check, value, schema.as_ref())?),
        Merged::Files(record) => {
            let is_all_partitions = record.record_type == MetadataRecordType::AllPartitions;
            let entries = record.files.into_values().map(|info| FilesMetadataEntry {
                // The decoder spells a non-partitioned table's partition as
                // empty; on disk it is `.`.
                name: if is_all_partitions && info.name.is_empty() {
                    FilesPartitionRecord::NON_PARTITIONED_NAME.to_string()
                } else {
                    info.name
                },
                size: info.size,
                is_deleted: info.is_deleted,
            });
            Some(encode_files_record(key, record.record_type, entries)?)
        }
        Merged::Stats(stats) => Some(match kind {
            MergeKind::Stats {
                partition_stats: true,
            } => encode_partition_stats(&stats, version)?,
            _ => encode_column_stats(&stats, version)?,
        }),
    })
}

/// Build the compacted base HFile of one slice from its base file bytes and
/// its log blocks in log order. Returns the file and its record count.
fn compact_slice(
    kind: MergeKind,
    base: Option<Vec<u8>>,
    groups: Vec<HFileRecordGroup>,
    version: StatsIndexVersion,
    codec: CompressionCodec,
) -> Result<(Vec<u8>, u64)> {
    let hfile_error = |e: crate::hfile::HFileError| CoreError::HFile(e.to_string());
    let output = metadata_schema()?;
    let mut check = SchemaCheck {
        output_canonical: output.canonical_form(),
        known: HashMap::new(),
    };
    let mut base = base
        .map(HFileReader::new)
        .transpose()
        .map_err(hfile_error)?;
    let base_schema: Option<Arc<AvroSchema>> = match &base {
        Some(reader) => reader
            .get_avro_schema()
            .map_err(hfile_error)?
            .cloned()
            .map(Arc::new),
        None => None,
    };
    if !check.matches(base_schema.as_ref()) {
        return Err(schema_mismatch());
    }

    // Keys the logs touch, merged in log order onto their base record where
    // the partition's combine rule reads it.
    let mut touched: HashMap<String, Merged> = HashMap::new();
    if kind != MergeKind::NewerWins
        && let Some(reader) = base.as_mut()
    {
        let mut keys: Vec<&str> = groups
            .iter()
            .flat_map(|group| group.records.iter().filter_map(HFileRecord::key_as_str))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        keys.sort_unstable();
        for (key, record) in reader.lookup_records(&keys).map_err(hfile_error)? {
            if let Some(record) = record {
                touched.insert(
                    key,
                    Merged::Raw {
                        value: record.value,
                        schema: base_schema.clone(),
                    },
                );
            }
        }
    }
    for group in groups {
        for record in group.records {
            let key = record
                .key_as_str()
                .ok_or_else(|| {
                    CoreError::MetadataTable("metadata record key is not UTF-8".to_string())
                })?
                .to_string();
            let next = if record.is_deleted() {
                Merged::Deleted
            } else {
                Merged::Raw {
                    value: record.value,
                    schema: group.schema.clone(),
                }
            };
            let merged = match touched.remove(&key) {
                Some(prev) => merge(kind, &key, prev, next, output)?,
                None => next,
            };
            touched.insert(key, merged);
        }
    }
    let mut touched: Vec<(String, Merged)> = touched.into_iter().collect();
    touched.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let mut touched = touched.into_iter().peekable();

    let mut out = CompactedFile::new(codec)?;
    if let Some(reader) = base.as_mut() {
        for kv in reader.iter().map_err(hfile_error)? {
            let kv = kv.map_err(hfile_error)?;
            let key = kv.key().content();
            while let Some((next, merged)) = touched.next_if(|(next, _)| next.as_bytes() < key) {
                out.push_merged(kind, next, merged, &mut check, version)?;
            }
            if let Some((next, merged)) = touched.next_if(|(next, _)| next.as_bytes() == key) {
                out.push_merged(kind, next, merged, &mut check, version)?;
                continue;
            }
            out.push(key, kv.value())?;
        }
    }
    for (key, merged) in touched {
        out.push_merged(kind, key, merged, &mut check, version)?;
    }
    out.finish()
}

/// The compacted base file being built, with the key range Java records in
/// its file info.
struct CompactedFile {
    builder: HFileBuilder,
    min_key: Option<Vec<u8>>,
    max_key: Vec<u8>,
}

impl CompactedFile {
    fn new(codec: CompressionCodec) -> Result<Self> {
        Ok(Self {
            builder: HFileBuilder::new(HFILE_BLOCK_SIZE)
                .with_compression(codec)
                .map_err(|e| CoreError::HFile(e.to_string()))?,
            min_key: None,
            max_key: Vec::new(),
        })
    }

    fn push(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.builder
            .append(key, value)
            .map_err(|e| CoreError::HFile(e.to_string()))?;
        if self.min_key.is_none() {
            self.min_key = Some(key.to_vec());
        }
        self.max_key.clear();
        self.max_key.extend_from_slice(key);
        Ok(())
    }

    fn push_merged(
        &mut self,
        kind: MergeKind,
        key: String,
        merged: Merged,
        check: &mut SchemaCheck,
        version: StatsIndexVersion,
    ) -> Result<()> {
        match encode_merged(kind, &key, merged, check, version)? {
            Some(value) => self.push(key.as_bytes(), &value),
            None => Ok(()),
        }
    }

    /// The file's bytes and record count.
    fn finish(self) -> Result<(Vec<u8>, u64)> {
        let num_records = self.builder.entry_count();
        let mut file_info = BTreeMap::from([(
            "schema".to_string(),
            hoodie_metadata_schema_json()?.as_bytes().to_vec(),
        )]);
        if let Some(min_key) = self.min_key {
            file_info.insert(MIN_RECORD_KEY.to_string(), min_key);
            file_info.insert(MAX_RECORD_KEY.to_string(), self.max_key);
        }
        let bytes = self
            .builder
            .finish(file_info)
            .map_err(|e| CoreError::HFile(e.to_string()))?;
        Ok((bytes, num_records))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::table::TableTypeValue;
    use crate::metadata::table::encode::encode_all_partitions;
    use crate::metadata::table::records::{decode_avro_value, extract_filesystem_metadata};
    use crate::storage::fault::BeforeRequestStore;
    use crate::table::ReadOptions;
    use crate::write::append::generate_instant_time;
    use crate::write::metadata::{
        DEFAULT_METADATA_HFILE_CODEC, HFILE_COMPRESSION_ALGORITHM, update_files_partition_entries,
        write_metadata_commit,
    };
    use arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use futures::FutureExt;
    use std::path::Path;
    use tokio::sync::oneshot;

    fn schema_info() -> BTreeMap<String, Vec<u8>> {
        BTreeMap::from([(
            "schema".to_string(),
            hoodie_metadata_schema_json().unwrap().as_bytes().to_vec(),
        )])
    }

    fn hfile(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let entries: Vec<(String, Vec<u8>)> = entries
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_vec()))
            .collect();
        crate::hfile::HFileWriter::write(&entries, schema_info()).unwrap()
    }

    fn group(records: &[(&str, &[u8])]) -> HFileRecordGroup {
        HFileRecordGroup {
            schema: Some(Arc::new(metadata_schema().unwrap().clone())),
            records: records
                .iter()
                .map(|(key, value)| HFileRecord::from_str_key(key, value.to_vec()))
                .collect(),
        }
    }

    fn cells(bytes: Vec<u8>) -> Vec<(String, Vec<u8>)> {
        HFileReader::new(bytes)
            .unwrap()
            .collect_records()
            .unwrap()
            .into_iter()
            .map(|r| (r.key_as_str().unwrap().to_string(), r.value))
            .collect()
    }

    /// Base values no log block touches are copied without being decoded,
    /// which bytes that are not Avro at all prove; touched keys take the
    /// newest record's bytes and a delete drops the key.
    #[test]
    fn test_compact_slice_copies_untouched_base_bytes() {
        let not_avro: &[u8] = b"\xff\xfe not an avro record";
        let base = hfile(&[("a", not_avro), ("b", b"b-base"), ("c", b"c-base")]);
        let groups = vec![
            group(&[("b", b"b-1"), ("d", b"d-1")]),
            group(&[("b", b"b-2")]),
            group(&[("c", b"")]),
        ];
        let (bytes, count) = compact_slice(
            MergeKind::NewerWins,
            Some(base),
            groups,
            StatsIndexVersion::V2,
            DEFAULT_METADATA_HFILE_CODEC,
        )
        .unwrap();
        assert_eq!(count, 3);
        let reader = HFileReader::new(bytes.clone()).unwrap();
        assert_eq!(
            reader.read_min_max_record_keys(),
            Some(("a".into(), "d".into()))
        );
        assert_eq!(
            cells(bytes),
            vec![
                ("a".to_string(), not_avro.to_vec()),
                ("b".to_string(), b"b-2".to_vec()),
                ("d".to_string(), b"d-1".to_vec()),
            ]
        );
    }

    /// Records written with another schema are refused rather than resolved
    /// into the metadata schema, whether they sit in the base or in a log.
    #[test]
    fn test_compact_slice_refuses_another_schema() {
        let other = r#"{"type":"record","name":"HoodieMetadataRecord","fields":[{"name":"key","type":"string"}]}"#;
        let base = crate::hfile::HFileWriter::write(
            &[("k".to_string(), b"v".to_vec())],
            BTreeMap::from([("schema".to_string(), other.as_bytes().to_vec())]),
        )
        .unwrap();
        let error = compact_slice(
            MergeKind::NewerWins,
            Some(base),
            vec![group(&[("j", b"w")])],
            StatsIndexVersion::V2,
            DEFAULT_METADATA_HFILE_CODEC,
        )
        .unwrap_err();
        assert!(matches!(error, CoreError::Unsupported(_)), "{error}");
        let foreign = HFileRecordGroup {
            schema: Some(Arc::new(AvroSchema::parse_str(other).unwrap())),
            records: vec![HFileRecord::from_str_key("j", b"w".to_vec())],
        };
        let error = compact_slice(
            MergeKind::NewerWins,
            Some(hfile(&[("k", b"v")])),
            vec![foreign],
            StatsIndexVersion::V2,
            DEFAULT_METADATA_HFILE_CODEC,
        )
        .unwrap_err();
        assert!(matches!(error, CoreError::Unsupported(_)), "{error}");
    }

    /// A base file written with another schema is found from its file info,
    /// before any compaction is fenced.
    #[tokio::test]
    async fn test_base_schemas_match_reads_the_file_info() {
        let dir = tempfile::tempdir().unwrap();
        let storage =
            Storage::new_with_base_url(url::Url::from_directory_path(dir.path()).unwrap()).unwrap();
        let other = r#"{"type":"record","name":"HoodieMetadataRecord","fields":[{"name":"key","type":"string"}]}"#;
        let foreign = crate::hfile::HFileWriter::write(
            &[("k".to_string(), b"v".to_vec())],
            BTreeMap::from([("schema".to_string(), other.as_bytes().to_vec())]),
        )
        .unwrap();
        let slice = |file_id: &str, base: Option<&str>| SliceToCompact {
            partition: "record_index".to_string(),
            file_id: file_id.to_string(),
            kind: MergeKind::NewerWins,
            base_path: base.map(str::to_string),
            log_paths: vec![format!(
                "{METADATA_BASE}/record_index/.{file_id}_2.log.1_0-0-0"
            )],
        };
        let ours = format!("{METADATA_BASE}/record_index/a_0-0-0_1.hfile");
        let theirs = format!("{METADATA_BASE}/record_index/b_0-0-0_1.hfile");
        storage
            .put_file(&ours, hfile(&[("k", b"v")]))
            .await
            .unwrap();
        storage.put_file(&theirs, foreign).await.unwrap();

        let matching = [slice("a", Some(&ours)), slice("c", None)];
        assert!(base_schemas_match(&storage, &matching).await.unwrap());
        let mixed = [slice("a", Some(&ours)), slice("b", Some(&theirs))];
        assert!(!base_schemas_match(&storage, &mixed).await.unwrap());
    }

    /// A log-only slice and a slice whose every key is deleted both compact.
    #[test]
    fn test_compact_slice_without_base_and_to_empty() {
        let (bytes, count) = compact_slice(
            MergeKind::NewerWins,
            None,
            vec![group(&[("k", b"v")])],
            StatsIndexVersion::V2,
            DEFAULT_METADATA_HFILE_CODEC,
        )
        .unwrap();
        assert_eq!(
            (cells(bytes), count),
            (vec![("k".to_string(), b"v".to_vec())], 1)
        );
        let (bytes, count) = compact_slice(
            MergeKind::NewerWins,
            Some(hfile(&[("k", b"v")])),
            vec![group(&[("k", b"")])],
            StatsIndexVersion::V2,
            DEFAULT_METADATA_HFILE_CODEC,
        )
        .unwrap();
        assert_eq!((cells(bytes), count), (Vec::new(), 0));
    }

    /// Files records merge with the base record (a later tombstone cancels a
    /// file the base lists), and the non-partitioned `.` partition keeps its
    /// on-disk spelling through the decode and re-encode.
    #[test]
    fn test_compact_slice_merges_files_records() {
        let files = |entries: Vec<(&str, i64, bool)>| {
            encode_files_record(
                "",
                MetadataRecordType::Files,
                entries
                    .into_iter()
                    .map(|(name, size, is_deleted)| FilesMetadataEntry {
                        name: name.to_string(),
                        size,
                        is_deleted,
                    }),
            )
            .unwrap()
        };
        let all_partitions = encode_all_partitions([".".to_string()]).unwrap();
        let base = hfile(&[
            (".", &files(vec![("f1", 100, false), ("f2", 50, false)])),
            ("__all_partitions__", &all_partitions),
        ]);
        let groups = vec![
            group(&[(".", &files(vec![("f3", 300, false)]))]),
            group(&[
                (".", &files(vec![("f1", 0, true)])),
                ("__all_partitions__", &all_partitions),
            ]),
        ];
        let (bytes, _) = compact_slice(
            MergeKind::Files,
            Some(base),
            groups,
            StatsIndexVersion::V2,
            DEFAULT_METADATA_HFILE_CODEC,
        )
        .unwrap();
        let schema = metadata_schema().unwrap();
        let decoded: HashMap<String, Vec<(String, i64, bool)>> = cells(bytes)
            .into_iter()
            .map(|(key, value)| {
                let mut entries: Vec<_> =
                    extract_filesystem_metadata(&decode_avro_value(&value, schema).unwrap())
                        .into_values()
                        .map(|info| (info.name, info.size, info.is_deleted))
                        .collect();
                entries.sort();
                (key, entries)
            })
            .collect();
        assert_eq!(
            decoded["."],
            vec![
                ("f2".to_string(), 50, false),
                ("f3".to_string(), 300, false)
            ]
        );
        assert_eq!(
            decoded["__all_partitions__"],
            vec![(".".to_string(), 0, false)]
        );
    }

    fn batch(rows: &[(&str, &str, i64, i64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    /// A table handle whose writes compact the metadata table at `threshold`
    /// delta commits; the threshold is a write option, not a table property.
    async fn indexed_table(path: &Path, table_type: TableTypeValue, threshold: &str) -> Table {
        Table::create(path.to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_record_index_enabled(true)
            .with_column_stats_enabled(true)
            .with_partition_stats_enabled(true)
            .create()
            .await
            .unwrap();
        Table::new_with_options(path.to_str().unwrap(), [(MAX_DELTA_COMMITS, threshold)])
            .await
            .unwrap()
    }

    /// Every metadata partition's merged records, as sorted rendered rows.
    async fn metadata_views(path: &Path) -> BTreeMap<String, Vec<String>> {
        let table = Table::new(path.to_str().unwrap()).await.unwrap();
        let mut views = BTreeMap::new();
        for partition in table.get_metadata_table_partitions() {
            if partition == MetadataPartitionType::Files.partition_name() {
                // Map entries carry no order, so the records are compared decoded.
                let pruner = crate::table::partition::PartitionPruner::new(
                    &[],
                    &table.get_partition_schema().await.unwrap(),
                    table.hudi_configs.as_ref(),
                )
                .unwrap();
                let mut rows: Vec<String> = table
                    .read_metadata_table_files_partition(&pruner)
                    .await
                    .unwrap()
                    .into_values()
                    .map(|record| {
                        let mut files: Vec<String> = record
                            .files
                            .into_values()
                            .map(|f| format!("{}:{}:{}", f.name, f.size, f.is_deleted))
                            .collect();
                        files.sort();
                        format!(
                            "{}|{:?}|{}",
                            record.key,
                            record.record_type,
                            files.join(",")
                        )
                    })
                    .collect();
                rows.sort();
                views.insert(partition, rows);
                continue;
            }
            let batch = table
                .read_metadata_table_partition_arrow(&partition, &[])
                .await
                .unwrap();
            let formatters: Vec<_> = batch
                .columns()
                .iter()
                .map(|column| {
                    arrow::util::display::ArrayFormatter::try_new(
                        column.as_ref(),
                        &arrow::util::display::FormatOptions::default(),
                    )
                    .unwrap()
                })
                .collect();
            let mut rows: Vec<String> = (0..batch.num_rows())
                .map(|row| {
                    formatters
                        .iter()
                        .map(|f| f.value(row).to_string())
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect();
            rows.sort();
            views.insert(partition, rows);
        }
        views
    }

    async fn data_rows(path: &Path) -> Vec<(String, String, i64, i64)> {
        let table = Table::new(path.to_str().unwrap()).await.unwrap();
        let mut rows = Vec::new();
        for batch in table.read(&ReadOptions::new()).await.unwrap() {
            let s = |n: &str| {
                batch
                    .column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .clone()
            };
            let i = |n: &str| {
                batch
                    .column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .clone()
            };
            let (id, city, ts, v) = (s("id"), s("city"), i("ts"), i("v"));
            for row in 0..batch.num_rows() {
                rows.push((
                    id.value(row).into(),
                    city.value(row).into(),
                    ts.value(row),
                    v.value(row),
                ));
            }
        }
        rows.sort();
        rows
    }

    fn metadata_timeline_files(path: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(path.join(MDT_TIMELINE))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .filter(|n| n.starts_with(|c: char| c.is_ascii_digit()))
            .collect();
        names.sort();
        names
    }

    async fn write_history(table: &mut Table) {
        table
            .append([batch(&[
                ("a", "sf", 1, 10),
                ("b", "sf", 1, 20),
                ("c", "ny", 1, 30),
                ("d", "ny", 1, 40),
            ])])
            .await
            .unwrap();
        table
            .upsert([batch(&[("a", "sf", 2, 11), ("e", "la", 2, 50)])])
            .await
            .unwrap();
        table.delete("id = 'b'").await.unwrap();
        table
            .upsert([batch(&[("c", "ny", 3, 31), ("a", "sf", 3, 12)])])
            .await
            .unwrap();
    }

    /// Compaction leaves every metadata partition's merged view as it was,
    /// for both table types, and later writes land on the new base files.
    #[tokio::test]
    async fn test_metadata_compaction_preserves_every_partition() {
        for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path();
            let mut table = indexed_table(path, table_type.clone(), "1000").await;
            write_history(&mut table).await;
            let before = metadata_views(path).await;
            let rows = data_rows(path).await;
            assert!(before.values().all(|rows| !rows.is_empty()), "{before:?}");

            let mut handle =
                Table::new_with_options(path.to_str().unwrap(), [(MAX_DELTA_COMMITS, "1")])
                    .await
                    .unwrap();
            let instant =
                compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
                    .await
                    .unwrap()
                    .expect("delta commits are above the threshold");
            let timeline = metadata_timeline_files(path);
            assert!(timeline.contains(&format!("{instant}.compaction.requested")));
            assert!(
                timeline
                    .iter()
                    .any(|n| n.starts_with(&format!("{instant}_")) && n.ends_with(".commit"))
            );
            let storage = handle.file_system_view.storage.clone();
            for partition in handle.get_metadata_table_partitions() {
                let slices = crate::write::metadata::mdt_partition_latest_slices(
                    storage.as_ref(),
                    &partition,
                )
                .await
                .unwrap();
                assert!(
                    slices.iter().any(|(_, base, _)| base
                        .as_deref()
                        .is_some_and(|b| b.ends_with(&format!("_{instant}.hfile")))),
                    "{partition} got no compacted base"
                );
                for (file_id, _, logs) in slices {
                    assert!(logs.is_empty(), "{partition}/{file_id} kept {logs:?}");
                }
            }
            assert_eq!(metadata_views(path).await, before, "[{table_type:?}]");
            assert_eq!(data_rows(path).await, rows);

            // Writes after the compaction log onto the new base files.
            let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
            table
                .upsert([batch(&[("d", "ny", 4, 41), ("f", "sf", 4, 60)])])
                .await
                .unwrap();
            table.delete("id = 'e'").await.unwrap();
            let mut expected = rows.clone();
            expected.retain(|r| r.0 != "d" && r.0 != "e");
            expected.push(("d".into(), "ny".into(), 4, 41));
            expected.push(("f".into(), "sf".into(), 4, 60));
            expected.sort();
            assert_eq!(data_rows(path).await, expected);
            let table = Table::new(path.to_str().unwrap()).await.unwrap();
            use crate::index::HoodieIndex;
            let keys: Vec<crate::index::HoodieKey> = ["a", "b", "d", "e", "f"]
                .iter()
                .map(|k| crate::index::HoodieKey {
                    record_key: k.to_string(),
                    partition_path: String::new(),
                })
                .collect();
            let located = crate::index::for_table_checked(&table)
                .await
                .tag_location(&table, &keys)
                .await
                .unwrap();
            let found: Vec<&str> = keys
                .iter()
                .filter(|key| located.get(*key).is_some_and(Option::is_some))
                .map(|key| key.record_key.as_str())
                .collect();
            assert_eq!(found, vec!["a", "d", "f"], "[{table_type:?}]");
        }
    }

    /// With the default threshold, writes compact the metadata table on their
    /// own once twenty delta commits accumulate, and reads stay correct.
    #[tokio::test]
    async fn test_writes_compact_the_metadata_table_inline() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut table = Table::create(path.to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_record_index_enabled(true)
            .create()
            .await
            .unwrap();
        let mut expected = BTreeMap::new();
        for round in 0..24i64 {
            let id = format!("k{}", round % 5);
            table
                .upsert([batch(&[(id.as_str(), "sf", round, round)])])
                .await
                .unwrap();
            expected.insert(id, round);
        }
        let timeline = metadata_timeline_files(path);
        let commits: Vec<&String> = timeline.iter().filter(|n| n.ends_with(".commit")).collect();
        assert_eq!(commits.len(), 1, "{commits:?}");
        let compaction = &commits[0][..17];
        let before = timeline
            .iter()
            .filter(|n| n.ends_with(".deltacommit") && n[..17] < *compaction)
            .count();
        assert_eq!(before, 20, "{timeline:?}");
        let rows = data_rows(path).await;
        let got: BTreeMap<String, i64> = rows.into_iter().map(|r| (r.0, r.3)).collect();
        assert_eq!(got, expected);
    }

    /// An append to an unpartitioned table without partition stats never
    /// opens the metadata table, so its write lists the metadata timeline to
    /// find the compaction due rather than going by what it opened.
    #[tokio::test]
    async fn test_appends_compact_the_metadata_table_they_never_open() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        Table::create(uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        let completed = |suffix: &str| {
            metadata_timeline_files(dir.path())
                .iter()
                .filter(|n| n.contains('_') && n.ends_with(suffix))
                .count()
        };
        // Three more delta commits reach the threshold.
        let threshold = (completed(".deltacommit") + 3).to_string();
        let mut table = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, threshold.as_str())])
            .await
            .unwrap();
        for round in 0..3i64 {
            assert_eq!(completed(".commit"), 0);
            let id = format!("k{round}");
            table
                .append([batch(&[(id.as_str(), "sf", round, round)])])
                .await
                .unwrap();
        }
        assert_eq!(
            completed(".commit"),
            1,
            "{:?}",
            metadata_timeline_files(dir.path())
        );
    }

    /// A pending data instant holds compaction back; a compaction a crash
    /// left pending is rolled back before the next one runs.
    #[tokio::test]
    async fn test_metadata_compaction_waits_for_pending_writes_and_rolls_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut table = indexed_table(path, TableTypeValue::MergeOnRead, "1000").await;
        write_history(&mut table).await;
        let mut handle =
            Table::new_with_options(path.to_str().unwrap(), [(MAX_DELTA_COMMITS, "1")])
                .await
                .unwrap();
        let storage = handle.file_system_view.storage.clone();

        let pending = crate::write::append::generate_instant_time("local").await;
        crate::write::fence_timeline_instant(
            storage.as_ref(),
            &crate::write::append::timeline_dir(&handle),
            &pending,
            Action::DeltaCommit,
            Vec::new(),
            Vec::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
                .await
                .unwrap(),
            None
        );
        for state in ["deltacommit.inflight", "deltacommit.requested"] {
            storage
                .delete_file(&format!(".hoodie/timeline/{pending}.{state}"))
                .await
                .unwrap();
        }

        let crashed = crate::write::append::generate_instant_time("local").await;
        crate::write::fence_timeline_instant(
            storage.as_ref(),
            MDT_TIMELINE,
            &crashed,
            Action::Compaction,
            CompactionPlan::default().to_avro_bytes().unwrap(),
            Vec::new(),
        )
        .await
        .unwrap();
        let orphan = path.join(format!(
            ".hoodie/metadata/files/files-0000-0_0-0-0_{crashed}.hfile"
        ));
        std::fs::write(&orphan, b"half a base file").unwrap();
        let before = metadata_views(path).await;
        let instant = compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
            .await
            .unwrap()
            .expect("the crashed compaction no longer blocks");
        assert!(!orphan.exists());
        assert!(
            metadata_timeline_files(path)
                .iter()
                .all(|n| !n.starts_with(&crashed))
        );
        assert!(instant > crashed);
        assert_eq!(metadata_views(path).await, before);
    }

    /// Store a pending instant's `file` (its action and state) on the data
    /// timeline, as another engine would, and return the instant.
    async fn leave_pending(path: &Path, file: &str) -> String {
        let instant = generate_instant_time("local").await;
        let pending = path.join(format!(".hoodie/timeline/{instant}.{file}"));
        std::fs::write(pending, b"").unwrap();
        instant
    }

    /// The base files of partition `city=sf` in storage, oldest first.
    fn stored_files(path: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(path.join("city=sf"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".parquet"))
            .collect();
        names.sort_by_key(|n| n.rsplit_once('_').unwrap().1.to_string());
        names
    }

    /// The files of partition `city=sf` in the metadata table, as [`stored_files`].
    async fn indexed_files(path: &Path) -> Vec<String> {
        let table = Table::new(path.to_str().unwrap()).await.unwrap();
        let pruner = crate::table::partition::PartitionPruner::new(
            &[],
            &table.get_partition_schema().await.unwrap(),
            table.hudi_configs.as_ref(),
        )
        .unwrap();
        let mut records = table
            .read_metadata_table_files_partition(&pruner)
            .await
            .unwrap();
        let mut names: Vec<String> = records
            .remove("city=sf")
            .unwrap()
            .files
            .into_values()
            .filter(|file| !file.is_deleted)
            .map(|file| file.name)
            .collect();
        names.sort_by_key(|n| n.rsplit_once('_').unwrap().1.to_string());
        names
    }

    /// Delete the oldest base file of partition `city=sf` as the clean at `instant`,
    /// which updates the metadata table before it completes.
    async fn clean_oldest_file(path: &Path, instant: &str) {
        let table = Table::new(path.to_str().unwrap()).await.unwrap();
        let oldest = stored_files(path).remove(0);
        std::fs::remove_file(path.join("city=sf").join(&oldest)).unwrap();
        let stats = update_files_partition_entries(
            &table.storage,
            instant,
            &[("city=sf".to_string(), oldest, 0, true)],
            DEFAULT_METADATA_HFILE_CODEC,
        )
        .await
        .unwrap();
        let stats = HashMap::from([("files".to_string(), stats)]);
        write_metadata_commit(&table.storage, instant, stats, "local")
            .await
            .unwrap();
    }

    /// Complete the data instant that [`leave_pending`] stored as `file`.
    async fn complete(path: &Path, instant: &str, file: &str) {
        let action = match file.split('.').next().unwrap() {
            "inflight" | "compaction" => "commit",
            "logcompaction" => "deltacommit",
            "clustering" => "replacecommit",
            action => action,
        };
        let metadata = HoodieCommitMetadata::default().to_avro_bytes().unwrap();
        let completion = generate_instant_time("local").await;
        let completed = format!(".hoodie/timeline/{instant}_{completion}.{action}");
        std::fs::write(path.join(completed), metadata).unwrap();
    }

    /// A pending clean that no one finishes holds back neither the metadata
    /// table compaction nor, through it, archival. When the clean finishes after
    /// all, below the compactions that ran meanwhile, its deletion still counts.
    #[tokio::test]
    async fn test_a_pending_clean_does_not_hold_back_metadata_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let uri = path.to_str().unwrap();
        indexed_table(path, TableTypeValue::CopyOnWrite, "3").await;
        let options = [
            (MAX_DELTA_COMMITS, "3"),
            ("hoodie.keep.min.commits", "2"),
            ("hoodie.keep.max.commits", "3"),
        ];
        let mut table = Table::new_with_options(uri, options).await.unwrap();
        let mut clean = String::new();
        for round in 0..15i64 {
            table
                .upsert([batch(&[("a", "sf", round, round)])])
                .await
                .unwrap();
            if round == 1 {
                clean = leave_pending(path, "clean.requested").await;
            }
        }
        let count = |dir: &str, suffix: &str| {
            std::fs::read_dir(path.join(dir))
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
                .filter(|n| n.contains('_') && n.ends_with(suffix))
                .count()
        };
        assert!(count(MDT_TIMELINE, ".commit") >= 4);
        assert!(count(".hoodie/timeline", ".commit") <= 6);

        assert_eq!(indexed_files(path).await, stored_files(path));
        clean_oldest_file(path, &clean).await;
        complete(path, &clean, "clean").await;
        assert_eq!(indexed_files(path).await, stored_files(path));
        let mut handle = Table::new(uri).await.unwrap();
        handle
            .upsert([batch(&[("a", "sf", 20, 20)])])
            .await
            .unwrap();
        let mut handle = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, "1")])
            .await
            .unwrap();
        compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
            .await
            .unwrap()
            .expect("the clean has completed");
        assert_eq!(indexed_files(path).await, stored_files(path));
        assert_eq!(
            data_rows(path).await,
            [("a".to_string(), "sf".to_string(), 20, 20)]
        );
    }

    #[test]
    fn test_delta_commits_count_from_the_request_of_the_latest_compaction() {
        let compactions = [("commit", "1", Some("2")), ("commit", "4", Some("6"))];
        for (requested, completion, counts) in [
            ("2", Some("3"), false),
            ("2", Some("5"), true),
            ("5", Some("7"), true),
            ("3", None, false),
            ("5", None, true),
        ] {
            let delta_commit = ("deltacommit", requested, completion);
            let case = format!("{delta_commit:?}");
            let timeline = compactions.into_iter().chain([delta_commit]);
            assert_eq!(
                delta_commits_to_compact(timeline),
                usize::from(counts),
                "{case}"
            );
            assert_eq!(
                delta_commits_to_compact([delta_commit].into_iter()),
                1,
                "{case}"
            );
        }
    }

    /// The delta commit of a clean that finishes after a compaction requested
    /// later counts towards the next compaction, which merges its log file.
    #[tokio::test]
    async fn test_a_delta_commit_that_outlives_a_compaction_counts_towards_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let uri = path.to_str().unwrap();
        let mut table = indexed_table(path, TableTypeValue::CopyOnWrite, "1000").await;
        for round in 0..2 {
            let rows = batch(&[("a", "sf", round, round)]);
            table.upsert([rows]).await.unwrap();
        }
        let clean = leave_pending(path, "clean.requested").await;
        let mut handle = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, "1")])
            .await
            .unwrap();
        let compaction =
            compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
                .await
                .unwrap()
                .unwrap();
        assert!(clean < compaction);
        clean_oldest_file(path, &clean).await;
        complete(path, &clean, "clean").await;

        // The clean's delta commit and the upsert's reach the threshold.
        let mut writer = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, "2")])
            .await
            .unwrap();
        writer.upsert([batch(&[("a", "sf", 9, 9)])]).await.unwrap();
        assert!(latest_metadata_compaction(path) > compaction);
        assert_eq!(indexed_files(path).await, stored_files(path));
    }

    /// What a pending data instant has written to the metadata table.
    #[derive(Debug, PartialEq)]
    enum Update {
        None,
        /// A completed delta commit with a log file that deletes an entry.
        Log,
        /// A completed delta commit whose files are gone, as an index build that
        /// Java aborted leaves with its requested file.
        Aborted,
    }

    /// The compaction waits for a pending instant that is about to update the
    /// metadata table, and for any whose metadata delta commit has completed.
    #[tokio::test]
    async fn test_which_pending_instants_hold_back_metadata_compaction() {
        for (file, update, compacts) in [
            ("clean.requested", Update::None, true),
            ("clean.inflight", Update::None, true),
            ("clean.inflight", Update::Log, false),
            ("indexing.requested", Update::None, true),
            ("indexing.requested", Update::Aborted, true),
            ("indexing.inflight", Update::None, false),
            ("commit.requested", Update::None, false),
            ("inflight", Update::None, false),
            ("deltacommit.inflight", Update::None, false),
            ("replacecommit.requested", Update::None, false),
            ("compaction.requested", Update::None, false),
            ("logcompaction.requested", Update::None, false),
            ("clustering.requested", Update::None, false),
            ("rollback.requested", Update::None, false),
            ("rollback.inflight", Update::None, false),
            ("restore.requested", Update::None, false),
            ("restore.inflight", Update::None, false),
            ("savepoint.inflight", Update::None, true),
        ] {
            let case = format!("{file} {update:?}");
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path();
            let mut table = indexed_table(path, TableTypeValue::CopyOnWrite, "1000").await;
            for round in 0..2 {
                let rows = batch(&[("a", "sf", round, round)]);
                table.upsert([rows]).await.unwrap();
            }
            let instant = leave_pending(path, file).await;
            match update {
                Update::None => {}
                Update::Log => clean_oldest_file(path, &instant).await,
                Update::Aborted => {
                    let stats = HashMap::from([("files".to_string(), vec![Default::default()])]);
                    write_metadata_commit(&table.storage, &instant, stats, "local")
                        .await
                        .unwrap();
                }
            }

            let mut handle =
                Table::new_with_options(path.to_str().unwrap(), [(MAX_DELTA_COMMITS, "1")])
                    .await
                    .unwrap();
            let codec = DEFAULT_METADATA_HFILE_CODEC;
            let compacted = compact_metadata_table_if_needed(&mut handle, codec).await;
            assert_eq!(compacted.unwrap().is_some(), compacts, "{case}");
            if compacts {
                continue;
            }
            complete(path, &instant, file).await;
            let compacted = compact_metadata_table_if_needed(&mut handle, codec).await;
            assert!(compacted.unwrap().is_some(), "{case}, completed");
            if file.starts_with("clean") {
                assert_eq!(indexed_files(path).await, stored_files(path), "{case}");
            }
        }
    }

    /// Send every request of `table` through `store`, over the timeline as it is
    /// in storage now.
    async fn with_store(table: &mut Table, store: Arc<BeforeRequestStore>) {
        let storage = Storage::new_with_object_store(
            table.storage.base_url.as_ref().clone(),
            store,
            table.storage.hudi_configs.clone(),
        );
        table.storage = storage.clone();
        table.timeline = crate::timeline::Timeline::new_from_storage(
            table.hudi_configs.clone(),
            storage.clone(),
            None,
        )
        .await
        .unwrap();
        table.file_system_view.storage = storage;
    }

    /// An upsert of `a` and `g` that has taken its instant and stores its
    /// requested file once the sender is used.
    async fn upsert_with_its_instant_taken(
        uri: &str,
    ) -> (oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
        let (resume, resumed) = oneshot::channel::<()>();
        let (paused, reached) = oneshot::channel::<()>();
        let mut writer = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, "1000")])
            .await
            .unwrap();
        let store = BeforeRequestStore::before_put(
            writer.storage.object_store.clone(),
            |location| location.as_ref().ends_with(".requested"),
            async move {
                paused.send(()).unwrap();
                resumed.await.unwrap();
            }
            .boxed(),
        );
        with_store(&mut writer, store).await;
        let write = tokio::spawn(async move {
            writer
                .upsert([batch(&[("a", "sf", 9, 90), ("g", "sf", 9, 91)])])
                .await
                .unwrap();
        });
        reached.await.unwrap();
        (resume, write)
    }

    /// `rows` after [`upsert_with_its_instant_taken`] completes.
    fn with_upserted(mut rows: Vec<(String, String, i64, i64)>) -> Vec<(String, String, i64, i64)> {
        rows.retain(|row| row.0 != "a");
        rows.push(("a".into(), "sf".into(), 9, 90));
        rows.push(("g".into(), "sf".into(), 9, 91));
        rows.sort();
        rows
    }

    /// The log files that the plan of the compaction at `instant` lists. It
    /// lists no slice without one.
    fn planned_log_files(path: &Path, instant: &str) -> HashSet<String> {
        let plan = path
            .join(MDT_TIMELINE)
            .join(format!("{instant}.compaction.requested"));
        let operations = CompactionPlan::from_avro_bytes(&std::fs::read(plan).unwrap())
            .unwrap()
            .operations
            .unwrap();
        let logs: Vec<Vec<String>> = operations
            .into_iter()
            .map(|operation| operation.delta_file_paths.unwrap())
            .collect();
        assert!(logs.iter().all(|logs| !logs.is_empty()), "{logs:?}");
        logs.into_iter().flatten().collect()
    }

    /// A write from another process that overlaps the compaction keeps its
    /// changes, and the plan leaves them to the new slices, whichever of the
    /// compaction's listings the write completes before. The write takes its
    /// instant before the compaction starts and stores its requested file later.
    #[tokio::test]
    async fn test_metadata_compaction_keeps_overlapping_writes() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let mut lost = Vec::new();
        let mut checked_pending = false;
        // The first LIST opens the timeline.
        for nth in 1.. {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path();
            let uri = path.to_str().unwrap();
            let mut table = indexed_table(path, TableTypeValue::MergeOnRead, "1000").await;
            write_history(&mut table).await;
            let expected = with_upserted(data_rows(path).await);

            let (resume, write) = upsert_with_its_instant_taken(uri).await;
            let unfinished = write.abort_handle();

            let mut handle = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, "1")])
                .await
                .unwrap();
            let listed = AtomicUsize::new(0);
            let before_check = Arc::new(AtomicBool::new(false));
            let is_check = before_check.clone();
            let store = BeforeRequestStore::before_list(
                handle.storage.object_store.clone(),
                move |prefix| {
                    let chosen = listed.fetch_add(1, Ordering::Relaxed) == nth;
                    let prefix = prefix.as_ref();
                    if chosen
                        && prefix.ends_with(".hoodie/timeline")
                        && !prefix.ends_with(MDT_TIMELINE)
                    {
                        is_check.store(true, Ordering::Relaxed);
                    }
                    chosen
                },
                async move {
                    resume.send(()).unwrap();
                    write.await.unwrap();
                }
                .boxed(),
            );
            with_store(&mut handle, store.clone()).await;
            let instant =
                compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
                    .await
                    .unwrap()
                    .expect("no write is pending when the compaction checks");
            if store.is_armed() {
                assert!(nth > 1, "the compaction listed nothing");
                unfinished.abort();
                break;
            }

            // A write can also be past its metadata commit and still pending
            // when the compaction looks for pending writes, so the instant has
            // to be older than that listing, not only than the ones after it.
            let completed = metadata_timeline_files(path)
                .iter()
                .filter_map(|name| name.strip_suffix(".deltacommit")?.split_once('_'))
                .map(|(_, completion)| completion.to_string())
                .max()
                .unwrap();
            if before_check.load(Ordering::Relaxed) {
                checked_pending = true;
                if completed <= instant {
                    lost.push(format!("LIST {nth}: instant taken after the check"));
                }
            }
            if data_rows(path).await != expected {
                lost.push(format!("LIST {nth}: rows"));
            }
            // A log file the plan lists counts as merged, so the plan must not
            // list one that is still on a slice. Only the overlapping write's are.
            let planned = planned_log_files(path, &instant);
            let (slices, _) = slices_to_compact(&handle.storage, "99999999999999999")
                .await
                .unwrap();
            let unmerged: Vec<&str> = slices
                .iter()
                .flat_map(|slice| &slice.log_paths)
                .map(|log| file_name(log))
                .collect();
            if unmerged.is_empty() != (completed < instant)
                || unmerged.iter().any(|log| planned.contains(*log))
            {
                lost.push(format!("LIST {nth}: plan"));
            }
            let compacted = metadata_views(path).await;
            // Without the compaction, the log files alone say what the merged
            // records are.
            for name in metadata_timeline_files(path) {
                if name.starts_with(&instant) {
                    std::fs::remove_file(path.join(MDT_TIMELINE).join(name)).unwrap();
                }
            }
            if compacted != metadata_views(path).await {
                lost.push(format!("LIST {nth}: metadata records"));
            }
        }
        assert!(checked_pending, "no listing looked for pending writes");
        assert!(lost.is_empty(), "{lost:#?}");
    }

    #[tokio::test]
    async fn test_metadata_compaction_keeps_a_clean_that_updates_the_metadata_table_meanwhile() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut table = indexed_table(path, TableTypeValue::CopyOnWrite, "1000").await;
        for round in 0..2 {
            let rows = batch(&[("a", "sf", round, round)]);
            table.upsert([rows]).await.unwrap();
        }
        let clean = leave_pending(path, "clean.inflight").await;

        let mut handle =
            Table::new_with_options(path.to_str().unwrap(), [(MAX_DELTA_COMMITS, "1")])
                .await
                .unwrap();
        let (listing, listed) = oneshot::channel();
        let store = BeforeRequestStore::before_list(
            handle.storage.object_store.clone(),
            |prefix| prefix.as_ref().ends_with(MDT_TIMELINE),
            async move { listing.send(generate_instant_time("local").await).unwrap() }.boxed(),
        );
        with_store(&mut handle, store).await;
        compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
            .await
            .unwrap()
            .expect("a pending clean does not hold the compaction back");

        // The clean read its completion time at the listing and stores it now.
        let completion = listed.await.unwrap();
        clean_oldest_file(path, &clean).await;
        let stored = metadata_timeline_files(path)
            .into_iter()
            .find(|name| name.starts_with(&format!("{clean}_")))
            .unwrap();
        std::fs::rename(
            path.join(MDT_TIMELINE).join(stored),
            path.join(MDT_TIMELINE)
                .join(format!("{clean}_{completion}.deltacommit")),
        )
        .unwrap();
        complete(path, &clean, "clean.inflight").await;
        assert_eq!(indexed_files(path).await, stored_files(path));
    }

    /// The compaction does not run when a write whose log files it would merge
    /// turns out to be pending after the first look for pending writes, as one
    /// from a host whose clock is far behind can.
    #[tokio::test]
    async fn test_metadata_compaction_merges_no_write_found_pending_late() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut table = indexed_table(path, TableTypeValue::MergeOnRead, "1000").await;
        write_history(&mut table).await;
        let before = metadata_timeline_files(path);
        let last = before
            .iter()
            .filter_map(|name| name.strip_suffix(".deltacommit")?.split_once('_'))
            .map(|(requested, _)| requested.to_string())
            .max()
            .unwrap();

        let mut handle =
            Table::new_with_options(path.to_str().unwrap(), [(MAX_DELTA_COMMITS, "1")])
                .await
                .unwrap();
        let timeline = path.join(".hoodie/timeline");
        let store = BeforeRequestStore::before_list(
            handle.storage.object_store.clone(),
            |prefix| prefix.as_ref().ends_with(".hoodie/metadata/files"),
            async move {
                for file in std::fs::read_dir(timeline).unwrap() {
                    let file = file.unwrap();
                    let name = file.file_name().to_string_lossy().to_string();
                    if name.starts_with(&format!("{last}_")) {
                        std::fs::remove_file(file.path()).unwrap();
                    }
                }
            }
            .boxed(),
        );
        with_store(&mut handle, store.clone()).await;
        let compacted = compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
            .await
            .unwrap();
        assert!(!store.is_armed());
        assert_eq!(compacted, None);
        assert_eq!(metadata_timeline_files(path), before);
    }

    /// The compaction merges a log file whose delta commit completed after the
    /// previous compaction and was then archived, with its data commit, from
    /// both active timelines. Its requested time is below that compaction. A log
    /// file on the latest slice stays out when no timeline has its completion
    /// time, although it sorts below the active timelines. The instants that
    /// built the metadata partitions sort below every other and stay active in
    /// the first case, as after Java builds a partition.
    #[tokio::test]
    async fn test_metadata_compaction_merges_archived_delta_commits() {
        const DATA_TIMELINE: &str = ".hoodie/timeline";

        for committed in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path();
            let uri = path.to_str().unwrap();
            let mut table = indexed_table(path, TableTypeValue::MergeOnRead, "1000").await;
            write_history(&mut table).await;
            let before = data_rows(path).await;
            let mut expected = with_upserted(before.clone());

            let compact = async || {
                let mut handle = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, "1")])
                    .await
                    .unwrap();
                compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
                    .await
                    .unwrap()
                    .expect("delta commits are above the threshold")
            };
            let (first, write) = if committed {
                let (resume, write) = upsert_with_its_instant_taken(uri).await;
                let first = compact().await;
                resume.send(()).unwrap();
                (first, write)
            } else {
                let first = compact().await;
                let (resume, write) = upsert_with_its_instant_taken(uri).await;
                resume.send(()).unwrap();
                (first, write)
            };
            write.await.unwrap();
            let upserted = metadata_timeline_files(path)
                .into_iter()
                .filter_map(|name| {
                    let (requested, completion) =
                        name.strip_suffix(".deltacommit")?.split_once('_')?;
                    (completion > first.as_str()).then(|| requested.to_string())
                })
                .next()
                .unwrap();
            assert_eq!(upserted < first, committed);

            let mut table = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, "1000")])
                .await
                .unwrap();
            table
                .upsert([batch(&[("d", "ny", 10, 100)])])
                .await
                .unwrap();
            expected.retain(|row| row.0 != "d");
            expected.push(("d".into(), "ny".into(), 10, 100));
            expected.sort();
            assert_eq!(data_rows(path).await, expected);
            let merged = metadata_views(path).await;
            let mut builds = Vec::new();
            for name in metadata_timeline_files(path) {
                if committed && name.starts_with("00000") {
                    let file = path.join(MDT_TIMELINE).join(&name);
                    builds.push((file.clone(), std::fs::read(file).unwrap()));
                }
            }
            assert_ne!(builds.is_empty(), committed);
            if !committed {
                expected.retain(|row| row.0 == "d");
                expected.extend(before.into_iter().filter(|row| row.0 != "d"));
                expected.sort();
            }

            // Each timeline keeps the last write only, so the first compaction
            // is archived too, and its base files are committed by the history.
            for timeline in [DATA_TIMELINE, MDT_TIMELINE] {
                if !committed {
                    for file in std::fs::read_dir(path.join(timeline)).unwrap() {
                        let file = file.unwrap();
                        if file.file_name().to_string_lossy().starts_with(&upserted) {
                            std::fs::remove_file(file.path()).unwrap();
                        }
                    }
                }
                crate::write::archival::archive_timeline_if_needed(
                    &table.storage,
                    timeline,
                    &format!("{timeline}/history"),
                    None,
                    1,
                    1,
                )
                .await
                .unwrap();
                let mut active = std::fs::read_dir(path.join(timeline)).unwrap();
                assert!(
                    active.all(|file| {
                        let name = file.unwrap().file_name().to_string_lossy().to_string();
                        !name.starts_with(&upserted)
                    }),
                    "{timeline} still has {upserted}"
                );
            }

            for (file, bytes) in &builds {
                std::fs::write(file, bytes).unwrap();
            }

            // What the compaction's warning names.
            let (slices, archived) = slices_to_compact(&table.storage, "99999999999999999")
                .await
                .unwrap();
            let named = merged_archived_commits(&slices, &archived);
            assert_eq!(named.contains_key("files"), committed, "{named:?}");
            assert!(named.values().flatten().all(|commit| *commit == upserted));

            // Without the history, what completed is not known, so nothing is
            // compacted and nothing is written.
            let manifest = std::fs::read_dir(path.join(MDT_TIMELINE).join("history"))
                .unwrap()
                .map(|file| file.unwrap().path())
                .filter(|file| file.to_string_lossy().contains("manifest_"))
                .max()
                .unwrap();
            let readable = std::fs::read(&manifest).unwrap();
            std::fs::write(&manifest, b"{").unwrap();
            let timeline = metadata_timeline_files(path);
            let mut handle = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, "1")])
                .await
                .unwrap();
            compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
                .await
                .unwrap_err();
            assert_eq!(metadata_timeline_files(path), timeline);
            std::fs::write(&manifest, readable).unwrap();

            let instant = compact().await;
            assert_eq!(data_rows(path).await, expected, "committed: {committed}");
            let planned = planned_log_files(path, &instant);
            assert_eq!(planned.iter().any(|log| log.contains(&upserted)), committed);
            if committed {
                assert_eq!(metadata_views(path).await, merged);
            }
        }
    }

    async fn assert_metadata_codec(table: &Table, gzip: bool, logs: bool, instant: Option<&str>) {
        let storage = table.file_system_view.storage.as_ref();
        let mut total = 0;
        for partition in table.get_metadata_table_partitions() {
            let slices = crate::write::metadata::mdt_partition_latest_slices(storage, &partition)
                .await
                .unwrap();
            let mut checked = 0;
            for (_, base, log_paths) in slices {
                let paths = if logs {
                    log_paths
                } else {
                    base.into_iter().collect()
                };
                for path in paths {
                    if instant.is_some_and(|instant| !path.ends_with(&format!("_{instant}.hfile")))
                    {
                        continue;
                    }
                    let bytes = storage.get_file_data(&path).await.unwrap();
                    // The fixture's values contain no block magic. Delete-only
                    // logs have no HFile payload and are deliberately skipped.
                    for offset in bytes
                        .windows(8)
                        .enumerate()
                        .filter_map(|(offset, magic)| (magic == b"DATABLK*").then_some(offset))
                    {
                        assert_eq!(
                            &bytes[offset + 33..offset + 35] == b"\x1f\x8b",
                            gzip,
                            "{path}"
                        );
                        checked += 1;
                    }
                }
            }
            if instant.is_none() {
                assert!(checked > 0, "no HFile checked in {partition}, logs={logs}");
            }
            total += checked;
        }
        // Compaction leaves groups without new logs on their existing bases.
        assert!(total > 0, "no metadata HFiles checked");
    }

    /// The default writes GZ bootstrap bases and log blocks, and a compaction
    /// whose base file put fails rolls back and then compacts into GZ bases.
    #[tokio::test]
    async fn test_gzip_metadata_compaction_recovers_failed_base_put() {
        use crate::storage::fault::{FaultyPutStore, PutFault};
        for fault in [PutFault::NotLanded, PutFault::LandedThenError] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path();
            let mut table = indexed_table(path, TableTypeValue::MergeOnRead, "1000").await;
            assert_metadata_codec(&table, true, false, None).await;
            write_history(&mut table).await;
            assert_metadata_codec(&table, true, true, None).await;
            let before = metadata_views(path).await;
            let rows = data_rows(path).await;
            let mut handle =
                Table::new_with_options(path.to_str().unwrap(), [(MAX_DELTA_COMMITS, "1")])
                    .await
                    .unwrap();
            let storage = handle.file_system_view.storage.clone();
            let faulty =
                FaultyPutStore::new_for_any_put(storage.object_store.clone(), fault, |path| {
                    path.as_ref().ends_with(".hfile")
                });
            handle.file_system_view.storage = Storage::new_with_object_store(
                storage.base_url.as_ref().clone(),
                faulty.clone(),
                storage.hudi_configs.clone(),
            );
            assert!(
                compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
                    .await
                    .is_err()
            );
            assert!(!faulty.is_armed());
            assert_eq!(metadata_views(path).await, before);
            assert_eq!(data_rows(path).await, rows);
            let instant =
                compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
                    .await
                    .unwrap()
                    .expect("retry must compact metadata");
            assert_metadata_codec(&handle, true, false, Some(&instant)).await;
            assert_eq!(metadata_views(path).await, before);
            assert_eq!(data_rows(path).await, rows);
        }
    }

    /// Requested time of the latest completed metadata table compaction.
    fn latest_metadata_compaction(path: &Path) -> String {
        let name = metadata_timeline_files(path)
            .into_iter()
            .rfind(|name| name.ends_with(".commit"))
            .expect("a completed metadata compaction");
        name[..name.find('_').unwrap()].to_string()
    }

    /// With the option at NONE, create, writes and inline compaction write
    /// uncompressed metadata HFiles and the option stays out of
    /// hoodie.properties. A later handle without it writes onto those slices,
    /// which read back and compact into GZ bases.
    #[tokio::test]
    async fn test_metadata_hfile_compression_none_then_default() {
        for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path();
            let uri = path.to_str().unwrap();
            let mut table = Table::create(uri)
                .with_table_name("t")
                .with_table_type(table_type)
                .with_record_key_fields(["id"])
                .with_partition_fields(["city"])
                .with_ordering_fields(["ts"])
                .with_record_index_enabled(true)
                .with_column_stats_enabled(true)
                .with_partition_stats_enabled(true)
                .with_option(HFILE_COMPRESSION_ALGORITHM, "none")
                .create()
                .await
                .unwrap();
            let properties =
                std::fs::read_to_string(path.join(".hoodie/hoodie.properties")).unwrap();
            assert!(!properties.contains(HFILE_COMPRESSION_ALGORITHM));
            assert_metadata_codec(&table, false, false, None).await;
            write_history(&mut table).await;
            assert_metadata_codec(&table, false, true, None).await;

            let mut handle = Table::new_with_options(
                uri,
                [
                    (MAX_DELTA_COMMITS, "1"),
                    (HFILE_COMPRESSION_ALGORITHM, "None"),
                ],
            )
            .await
            .unwrap();
            handle.upsert([batch(&[("a", "sf", 4, 13)])]).await.unwrap();
            let none_compaction = latest_metadata_compaction(path);
            assert_metadata_codec(&handle, false, false, Some(&none_compaction)).await;
            let mut rows = data_rows(path).await;
            assert!(rows.contains(&("a".to_string(), "sf".to_string(), 4, 13)));

            let mut handle = Table::new(uri).await.unwrap();
            handle.upsert([batch(&[("f", "ny", 5, 60)])]).await.unwrap();
            rows.push(("f".to_string(), "ny".to_string(), 5, 60));
            rows.sort();
            assert_eq!(data_rows(path).await, rows);
            let before = metadata_views(path).await;
            let mut handle = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, "1")])
                .await
                .unwrap();
            let instant =
                compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
                    .await
                    .unwrap()
                    .expect("metadata compaction must run");
            assert_metadata_codec(&handle, true, false, Some(&instant)).await;
            assert_eq!(metadata_views(path).await, before);
            assert_eq!(data_rows(path).await, rows);
        }
    }

    /// Without a metadata table no HFile is written, so, as in Java, any
    /// value is accepted.
    #[tokio::test]
    async fn test_unsupported_hfile_compression_accepted_without_metadata_table() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = Table::create(uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_metadata_table_enabled(false)
            .with_option(HFILE_COMPRESSION_ALGORITHM, "snappy")
            .create()
            .await
            .unwrap();
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        let mut handle = Table::new_with_options(uri, [(HFILE_COMPRESSION_ALGORITHM, "zstd")])
            .await
            .unwrap();
        handle.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        assert_eq!(
            data_rows(dir.path()).await,
            vec![("a".to_string(), "sf".to_string(), 2, 11)]
        );
    }

    /// A codec Hudi's HFile readers cannot decode fails create and writes
    /// before anything is stored.
    #[tokio::test]
    async fn test_unsupported_metadata_hfile_compression_fails_before_mutation() {
        fn files_under(dir: &Path) -> Vec<std::path::PathBuf> {
            let mut files = Vec::new();
            let mut dirs = vec![dir.to_path_buf()];
            while let Some(dir) = dirs.pop() {
                for entry in std::fs::read_dir(dir).unwrap() {
                    let path = entry.unwrap().path();
                    if path.is_dir() {
                        dirs.push(path);
                    } else {
                        files.push(path);
                    }
                }
            }
            files.sort();
            files
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t");
        let uri = path.to_str().unwrap();
        let mut table = indexed_table(&path, TableTypeValue::MergeOnRead, "1").await;
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        let before = files_under(&path);
        for value in ["SNAPPY", "zstd", "Lz4", "BZIP2", "lzo", "brotli"] {
            let mut handle = Table::new_with_options(
                uri,
                [
                    (MAX_DELTA_COMMITS, "1"),
                    (HFILE_COMPRESSION_ALGORITHM, value),
                ],
            )
            .await
            .unwrap();
            let error = handle
                .upsert([batch(&[("a", "sf", 2, 11)])])
                .await
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(&format!("{HFILE_COMPRESSION_ALGORITHM}={value}"))
                    && error.contains("only NONE and GZ"),
                "{error}"
            );
            assert_eq!(files_under(&path), before, "{value}");

            let other = dir.path().join(value);
            let error = Table::create(other.to_str().unwrap())
                .with_table_name("t")
                .with_record_key_fields(["id"])
                .with_option(HFILE_COMPRESSION_ALGORITHM, value)
                .create()
                .await
                .unwrap_err();
            assert!(error.to_string().contains("only NONE and GZ"), "{error}");
            assert!(!other.exists(), "{value}");
        }
    }
}
