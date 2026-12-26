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
//! `record_index` is the newer record's bytes as they are. A record written
//! with the schema of Hudi 1.0.x is decoded with it and encoded again; any
//! other schema is refused.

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
    let latest_compaction = timeline
        .completed_commits
        .iter()
        .filter(|instant| instant.action == Action::Commit)
        .map(|instant| instant.requested_time.as_str())
        .max();
    let delta_commits = timeline
        .completed_commits
        .iter()
        .filter(|instant| {
            instant.action == Action::DeltaCommit
                && latest_compaction.is_none_or(|latest| instant.requested_time.as_str() > latest)
        })
        .count();
    delta_commits + 1 < max_delta_commits
}

/// Compact the metadata table when its delta commits since the latest
/// compaction reach the threshold. Called with the table lock held, after
/// the data instant completed; returns the compaction instant, if one ran.
///
/// Skips while any data instant is pending, because its metadata delta commit may
/// have completed already. Merging that delta commit's log files would put a
/// write that can still fail into a base file. Leaving them out would lose them,
/// because a log file belongs to the slice of the last compaction before its
/// delta commit completed. Java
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
    let latest_compaction = timeline
        .completed
        .iter()
        .filter(|(_, action)| action == "commit")
        .map(|(instant, _)| instant.as_str())
        .max();
    let delta_commits = timeline
        .completed
        .iter()
        .filter(|(instant, action)| {
            action == "deltacommit"
                && latest_compaction.is_none_or(|latest| instant.as_str() > latest)
        })
        .count();
    if delta_commits < max_delta_commits {
        return Ok(None);
    }
    // Taken before the check below: a write in another process that stores its
    // requested file after the check then completes after this instant, so its
    // log files belong to the slices this compaction creates.
    let instant = crate::write::append::generate_instant_time(
        &crate::write::metadata::timeline_timezone(&table.hudi_configs),
    )
    .await;
    if !table.timeline.all_pending_instant_times().await?.is_empty() {
        return Ok(None);
    }

    let (slices, archived) = slices_to_compact(storage.as_ref(), &instant).await?;
    if slices.is_empty() || !base_schemas_convertible(storage.as_ref(), &slices).await? {
        return Ok(None);
    }
    // Not the instants a reader accepts: those come from the active timelines,
    // and what the compaction leaves out here is lost with the slice.
    let merged: HashSet<String> = slices
        .iter()
        .flat_map(|slice| &slice.log_paths)
        .filter_map(|path| crate::write::metadata::mdt_file_instant(path))
        .collect();
    // A write that stored its requested file after the check above can only be
    // in `merged` if its host's clock is far behind. It can still fail.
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

/// Whether every slice's base file was written with a schema compaction
/// converts, read from its file info alone. [`compact_slice`] refuses a base
/// written with any other; found here, the compaction is skipped before
/// anything is fenced or read whole, which every write past the threshold
/// would otherwise repeat.
async fn base_schemas_convertible(storage: &Storage, slices: &[SliceToCompact]) -> Result<bool> {
    let hfile_error = |e: crate::hfile::HFileError| CoreError::HFile(e.to_string());
    let convertible = convertible_schemas()?;
    for path in slices.iter().filter_map(|slice| slice.base_path.as_deref()) {
        let reader = HFileReader::open_ranged(storage, path)
            .await
            .map_err(hfile_error)?;
        if let Some(schema) = reader.get_avro_schema().map_err(hfile_error)?
            && !convertible.contains(&schema.canonical_form())
        {
            log::debug!("metadata table compaction skipped: {path} has another schema");
            return Ok(false);
        }
    }
    Ok(true)
}

/// Canonical forms of the metadata record schemas compaction writes under the
/// output schema without losing anything: the output schema, and those Hudi
/// 1.0.1 and 1.0.2 write, which lack `valueType` and the `ArrayWrapper` bound,
/// and Hudi 1.0.0, which also lacks the `LocalDateWrapper` bound. Each carries
/// the five `_hoodie_*` meta fields, as the files Java writes do.
///
/// Every other schema is refused. One a later release extends would lose the
/// fields it adds, and Hudi 0.15's lacks fields the output schema requires
/// (`position`, `isTightBound`, `SecondaryIndexMetadata`), which re-encoding a
/// `record_index` record does not fill in.
fn convertible_schemas() -> Result<&'static HashSet<String>> {
    static FORMS: std::sync::OnceLock<std::result::Result<HashSet<String>, String>> =
        std::sync::OnceLock::new();
    FORMS
        .get_or_init(|| {
            let output = hoodie_metadata_schema_json().map_err(|e| e.to_string())?;
            let mut forms = HashSet::new();
            for (fields, branches) in [
                (&[][..], &[][..]),
                (&["valueType"][..], &["ArrayWrapper"][..]),
                (
                    &["valueType"][..],
                    &["ArrayWrapper", "LocalDateWrapper"][..],
                ),
            ] {
                let mut schema: serde_json::Value =
                    serde_json::from_str(output).map_err(|e| e.to_string())?;
                strip_schema(&mut schema, fields, branches);
                let parsed =
                    AvroSchema::parse_str(&schema.to_string()).map_err(|e| e.to_string())?;
                forms.insert(parsed.canonical_form());
            }
            Ok(forms)
        })
        .as_ref()
        .map_err(|e| CoreError::MetadataTable(format!("metadata record schemas: {e}")))
}

/// Remove the record `fields` and the union `branches`, by name, from a
/// schema's JSON, wherever they appear.
fn strip_schema(value: &mut serde_json::Value, fields: &[&str], branches: &[&str]) {
    let names = |name: &str| {
        branches
            .iter()
            .any(|branch| name == *branch || name.ends_with(&format!(".{branch}")))
    };
    match value {
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::Array(record_fields)) = map.get_mut("fields") {
                record_fields
                    .retain(|field| !field["name"].as_str().is_some_and(|n| fields.contains(&n)));
            }
            map.values_mut()
                .for_each(|value| strip_schema(value, fields, branches));
        }
        serde_json::Value::Array(items) => {
            items.retain(|item| {
                !item.as_str().is_some_and(names) && !item["name"].as_str().is_some_and(names)
            });
            items
                .iter_mut()
                .for_each(|item| strip_schema(item, fields, branches));
        }
        _ => {}
    }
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

/// How bytes written with a schema stand to the output schema.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SchemaFit {
    /// They read as they are.
    Output,
    /// They are decoded and encoded again; see [`convertible_schemas`].
    Convertible,
    Unknown,
}

/// The [`SchemaFit`] of each schema, cached by schema identity, since a
/// slice's blocks share a few.
struct SchemaCheck {
    output_canonical: String,
    convertible: &'static HashSet<String>,
    known: HashMap<*const AvroSchema, SchemaFit>,
}

impl SchemaCheck {
    fn fit(&mut self, schema: Option<&Arc<AvroSchema>>) -> SchemaFit {
        let Some(schema) = schema else {
            return SchemaFit::Output;
        };
        let (output, convertible) = (&self.output_canonical, self.convertible);
        *self.known.entry(Arc::as_ptr(schema)).or_insert_with(|| {
            let canonical = schema.canonical_form();
            if canonical == *output {
                SchemaFit::Output
            } else if convertible.contains(&canonical) {
                SchemaFit::Convertible
            } else {
                SchemaFit::Unknown
            }
        })
    }

    fn matches(&mut self, schema: Option<&Arc<AvroSchema>>) -> bool {
        self.fit(schema) == SchemaFit::Output
    }
}

fn schema_mismatch() -> CoreError {
    CoreError::Unsupported(
        "metadata table compaction requires records written with the metadata schema this \
         writer uses or one it converts"
            .to_string(),
    )
}

/// A record written with one of the [`convertible_schemas`] other than the
/// output schema, decoded with that schema so it can be encoded under the
/// output schema.
///
/// Stats records go through their typed decoder rather than generic Avro
/// resolution: the stats unions hold several wrappers of one shape (date and
/// int, timestamp-micros and long), and resolution picks the first, which
/// would retype every such bound. A `record_index` record keeps every union
/// branch as written.
fn rewrite(kind: MergeKind, key: &str, value: &[u8], schema: &AvroSchema) -> Result<Merged> {
    match kind {
        MergeKind::Files => Ok(Merged::Files(decode_files(key, value, schema)?)),
        MergeKind::Stats { .. } => decode_column_stats_entry(value, Some(schema))?
            .map(Merged::Stats)
            .ok_or_else(|| {
                CoreError::MetadataTable(format!(
                    "metadata stats record '{key}' carries no column stats"
                ))
            }),
        MergeKind::NewerWins => {
            let record = apache_avro::from_avro_datum(schema, &mut &value[..], None)?;
            Ok(Merged::Raw {
                value: apache_avro::to_avro_datum(metadata_schema()?, record)?,
                schema: None,
            })
        }
    }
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
        Merged::Raw { value, schema } => match schema {
            Some(schema) if !check.matches(Some(&schema)) => {
                let rewritten = rewrite(kind, key, &value, &schema)?;
                return encode_merged(kind, key, rewritten, check, version);
            }
            _ => Some(value),
        },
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
        convertible: convertible_schemas()?,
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
    if std::iter::once(base_schema.as_ref())
        .chain(groups.iter().map(|group| group.schema.as_ref()))
        .any(|schema| check.fit(schema) == SchemaFit::Unknown)
    {
        return Err(schema_mismatch());
    }
    let base_matches = check.matches(base_schema.as_ref());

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
            if base_matches {
                out.push(key, kv.value())?;
            } else {
                let key = std::str::from_utf8(key)
                    .map_err(|_| {
                        CoreError::MetadataTable("metadata record key is not UTF-8".to_string())
                    })?
                    .to_string();
                let value = Merged::Raw {
                    value: kv.value().to_vec(),
                    schema: base_schema.clone(),
                };
                out.push_merged(kind, key, value, &mut check, version)?;
            }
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
    use crate::metadata::table::encode::{
        ColumnStatValue, RecordIndexEntry, encode_all_partitions, encode_record_index_entry,
    };
    use crate::metadata::table::records::{decode_avro_value, extract_filesystem_metadata};
    use crate::storage::fault::BeforeRequestStore;
    use crate::table::ReadOptions;
    use crate::write::metadata::{DEFAULT_METADATA_HFILE_CODEC, HFILE_COMPRESSION_ALGORITHM};
    use apache_avro::types::Value as AvroValue;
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

    /// The `HoodieMetadataRecord` schema of Hudi 1.0.1 and 1.0.2: the current
    /// one without `valueType` and the `ArrayWrapper` bound, which is all 1.1
    /// added.
    fn schema_1_0() -> String {
        schema_without(&["ArrayWrapper"])
    }

    /// The schema of Hudi 1.0.0, which also lacks the `LocalDateWrapper` bound.
    fn schema_1_0_0() -> String {
        schema_without(&["ArrayWrapper", "LocalDateWrapper"])
    }

    fn schema_without(branches: &[&str]) -> String {
        let mut schema: serde_json::Value =
            serde_json::from_str(hoodie_metadata_schema_json().unwrap()).unwrap();
        strip_schema(&mut schema, &["valueType"], branches);
        schema.to_string()
    }

    /// The current schema with a field a later release might add to the
    /// column stats record.
    fn schema_with_a_later_field() -> String {
        let mut schema: serde_json::Value =
            serde_json::from_str(hoodie_metadata_schema_json().unwrap()).unwrap();
        fn add(value: &mut serde_json::Value) {
            match value {
                serde_json::Value::Object(map) => {
                    if map.get("name").and_then(|n| n.as_str()) == Some("HoodieMetadataColumnStats")
                        && let Some(serde_json::Value::Array(fields)) = map.get_mut("fields")
                    {
                        fields.push(serde_json::json!(
                            {"name": "laterField", "type": ["null", "long"], "default": null}
                        ));
                    }
                    map.values_mut().for_each(add);
                }
                serde_json::Value::Array(items) => items.iter_mut().for_each(add),
                _ => {}
            }
        }
        add(&mut schema);
        let json = schema.to_string();
        assert!(json.contains("laterField"));
        json
    }

    /// A current-schema record as a 1.0.x writer would have written it.
    fn encode_1_0(bytes: &[u8], old: &AvroSchema) -> Vec<u8> {
        fn strip(value: AvroValue) -> AvroValue {
            match value {
                AvroValue::Record(fields) => AvroValue::Record(
                    fields
                        .into_iter()
                        .filter(|(name, _)| name != "valueType")
                        .map(|(name, value)| (name, strip(value)))
                        .collect(),
                ),
                AvroValue::Union(branch, value) => {
                    AvroValue::Union(branch, Box::new(strip(*value)))
                }
                AvroValue::Map(entries) => AvroValue::Map(
                    entries
                        .into_iter()
                        .map(|(key, value)| (key, strip(value)))
                        .collect(),
                ),
                AvroValue::Array(items) => AvroValue::Array(items.into_iter().map(strip).collect()),
                other => other,
            }
        }
        let value = decode_avro_value(bytes, metadata_schema().unwrap()).unwrap();
        apache_avro::to_avro_datum(old, strip(value)).unwrap()
    }

    /// Records written with a 1.0.x schema, in the base or in a log, come
    /// out as the current encoders write them. A date bound stays a date,
    /// though its wrapper has the same shape as an int's.
    #[test]
    fn test_compact_slice_rewrites_records_of_the_1_0_schema() {
        for schema in [schema_1_0(), schema_1_0_0()] {
            compact_slice_rewrites_records_of(&schema);
        }
    }

    fn compact_slice_rewrites_records_of(schema: &str) {
        let old = AvroSchema::parse_str(schema).unwrap();
        let old_base = |entries: &[(&str, &[u8])]| {
            let entries: Vec<(String, Vec<u8>)> = entries
                .iter()
                .map(|(key, value)| (key.to_string(), encode_1_0(value, &old)))
                .collect();
            crate::hfile::HFileWriter::write(
                &entries,
                BTreeMap::from([("schema".to_string(), schema.as_bytes().to_vec())]),
            )
            .unwrap()
        };
        let old_group = |records: &[(&str, &[u8])]| HFileRecordGroup {
            schema: Some(Arc::new(old.clone())),
            records: records
                .iter()
                .map(|(key, value)| HFileRecord::from_str_key(key, encode_1_0(value, &old)))
                .collect(),
        };
        let compact = |kind, base, groups| {
            let (bytes, _) = compact_slice(
                kind,
                Some(base),
                groups,
                StatsIndexVersion::V1,
                DEFAULT_METADATA_HFILE_CODEC,
            )
            .unwrap();
            cells(bytes)
        };

        let files = |key: &str, name: &str| {
            let entry = FilesMetadataEntry {
                name: name.to_string(),
                size: 100,
                is_deleted: false,
            };
            encode_files_record(key, MetadataRecordType::Files, [entry]).unwrap()
        };
        let (p, q) = (files("p", "f1"), files("q", "f2"));
        assert_eq!(
            compact(
                MergeKind::Files,
                old_base(&[("p", &p)]),
                vec![old_group(&[("q", &q)])]
            ),
            vec![("p".to_string(), p), ("q".to_string(), q)]
        );

        let date = |file: &str, day: i32| {
            encode_column_stats(
                &ColumnStatsMetadata {
                    file_name: file.to_string(),
                    column_name: "d".to_string(),
                    min_value: Some(ColumnStatValue::Date(day)),
                    max_value: Some(ColumnStatValue::Date(day + 1)),
                    value_count: 2,
                    null_count: 0,
                    total_size: 1,
                    total_uncompressed_size: 1,
                    is_deleted: false,
                    is_tight_bound: false,
                    decoded_value_type_ordinal: None,
                },
                StatsIndexVersion::V1,
            )
            .unwrap()
        };
        let (a, c) = (date("a", 10), date("c", 20));
        assert_ne!(encode_1_0(&a, &old), a);
        assert_eq!(
            compact(
                MergeKind::Stats {
                    partition_stats: false
                },
                old_base(&[("a", &a)]),
                vec![old_group(&[("c", &c)])]
            ),
            vec![("a".to_string(), a), ("c".to_string(), c)]
        );

        let location = |file_id: &str| {
            encode_record_index_entry(&RecordIndexEntry {
                record_key: String::new(),
                partition_path: "sf".to_string(),
                file_id: file_id.to_string(),
                instant_time_millis: 1,
                is_deleted: false,
            })
            .unwrap()
        };
        let (j, k) = (location("f-0"), location("f-1"));
        assert_eq!(
            compact(
                MergeKind::NewerWins,
                old_base(&[("j", &j)]),
                vec![old_group(&[("k", &k)])]
            ),
            vec![("j".to_string(), j), ("k".to_string(), k)]
        );
    }

    /// A column stats key in both the base file and a log block of a slice
    /// reads merged whichever of the two a 1.0.x writer wrote, also when the
    /// older record's bound wins: the log block is read at the current schema,
    /// as the base file is, so both records' bound unions are of one type.
    #[tokio::test]
    async fn test_a_stats_key_in_a_1_0_base_and_log_block_reads_merged() {
        use crate::file_group::FileGroup;
        use crate::metadata::table::test_support::{hfile_log_block, metadata_table_configs};
        use crate::metadata::table::v2_reader::MetadataTableV2Reader;
        use arrow::array::{Int32Array, StructArray, UnionArray};

        let current = hoodie_metadata_schema_json().unwrap().to_string();
        let old = schema_1_0();
        let stats_hfile = |schema: &str, min: i32, max: i32| {
            let stats = ColumnStatsMetadata {
                file_name: "f1.parquet".to_string(),
                column_name: "n".to_string(),
                min_value: Some(ColumnStatValue::Int(min)),
                max_value: Some(ColumnStatValue::Int(max)),
                value_count: 2,
                null_count: 0,
                total_size: 1,
                total_uncompressed_size: 1,
                is_deleted: false,
                is_tight_bound: false,
                decoded_value_type_ordinal: None,
            };
            let mut value = encode_column_stats(&stats, StatsIndexVersion::V1).unwrap();
            if schema != current {
                value = encode_1_0(&value, &AvroSchema::parse_str(schema).unwrap());
            }
            crate::hfile::HFileWriter::write(
                &[("k".to_string(), value)],
                BTreeMap::from([("schema".to_string(), schema.as_bytes().to_vec())]),
            )
            .unwrap()
        };
        let bound = |stats: &StructArray, name: &str| {
            let union = stats
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<UnionArray>()
                .unwrap()
                .value(0);
            let wrapper = union.as_any().downcast_ref::<StructArray>().unwrap();
            let value = wrapper.column_by_name("value").unwrap();
            value
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0)
        };

        for (base_schema, log_schema) in [(&old, &old), (&current, &old), (&old, &current)] {
            let case = format!(
                "base 1.0={}, log 1.0={}",
                base_schema == &old,
                log_schema == &old
            );
            let tmp = tempfile::tempdir().unwrap();
            let part = tmp.path().join("column_stats");
            std::fs::create_dir_all(&part).unwrap();
            let base_name = "col-stats-0000-0_0-1-1_00000000000000000.hfile";
            let log_name = ".col-stats-0000-0_00000000000000000.log.1_0-2-2";
            std::fs::write(part.join(base_name), stats_hfile(base_schema, 1, 5)).unwrap();
            std::fs::write(
                part.join(log_name),
                hfile_log_block(
                    &stats_hfile(log_schema, 3, 9),
                    log_schema,
                    "20250101000000000",
                ),
            )
            .unwrap();
            let base_url =
                url::Url::from_directory_path(std::fs::canonicalize(tmp.path()).unwrap()).unwrap();
            let configs = metadata_table_configs(base_url.as_str());
            let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
            let mut group =
                FileGroup::new("col-stats-0000-0".to_string(), "column_stats".to_string());
            group.add_base_file_from_name(base_name).unwrap();
            group.add_log_files_from_names(vec![log_name]).unwrap();
            let slice = group
                .get_file_slice_as_of(crate::file_group::reader_v2::MAX_INSTANT_TIME)
                .unwrap()
                .clone();

            let batch = MetadataTableV2Reader::new(configs, storage)
                .read_partition_batch(&slice, &[], "column_stats")
                .await
                .unwrap_or_else(|e| panic!("{case}: {e}"));
            assert_eq!(batch.num_rows(), 1, "{case}");
            let stats = batch
                .column_by_name("ColumnStatsMetadata")
                .unwrap()
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            assert_eq!(bound(stats, "minValue"), 1, "{case}");
            assert_eq!(bound(stats, "maxValue"), 9, "{case}");
            let counts = stats.column_by_name("valueCount").unwrap();
            let counts = counts.as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(counts.value(0), 4, "{case}");
        }
    }

    /// A base or a log block written with a schema compaction does not know
    /// is refused before anything merges: one the metadata schema cannot
    /// hold, and one a later release extends, whose added field the rewrite
    /// would drop.
    #[test]
    fn test_compact_slice_refuses_a_schema_it_does_not_convert() {
        let other = r#"{"type":"record","name":"HoodieMetadataRecord","fields":[{"name":"key","type":"string"}]}"#;
        for schema in [other.to_string(), schema_with_a_later_field()] {
            let parsed = Arc::new(AvroSchema::parse_str(&schema).unwrap());
            let foreign = HFileRecordGroup {
                schema: Some(parsed),
                records: vec![HFileRecord::from_str_key("j", b"\x02w".to_vec())],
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
            let base = crate::hfile::HFileWriter::write(
                &[("k".to_string(), b"v".to_vec())],
                BTreeMap::from([("schema".to_string(), schema.into_bytes())]),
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
        }
    }

    /// A base file written with a schema compaction does not convert is found
    /// from its file info, before any compaction is fenced; the current and
    /// 1.0.x schemas pass.
    #[tokio::test]
    async fn test_base_schemas_convertible_reads_the_file_info() {
        let dir = tempfile::tempdir().unwrap();
        let storage =
            Storage::new_with_base_url(url::Url::from_directory_path(dir.path()).unwrap()).unwrap();
        let other = r#"{"type":"record","name":"HoodieMetadataRecord","fields":[{"name":"key","type":"string"}]}"#;
        let slice = |file_id: &str, base: Option<&str>| SliceToCompact {
            partition: "record_index".to_string(),
            file_id: file_id.to_string(),
            kind: MergeKind::NewerWins,
            base_path: base.map(str::to_string),
            log_paths: vec![format!(
                "{METADATA_BASE}/record_index/.{file_id}_2.log.1_0-0-0"
            )],
        };
        let mut bases = Vec::new();
        for (file_id, schema) in [
            ("a", hoodie_metadata_schema_json().unwrap().to_string()),
            ("b", schema_1_0()),
            ("c", schema_1_0_0()),
            ("d", other.to_string()),
            ("e", schema_with_a_later_field()),
        ] {
            let path = format!("{METADATA_BASE}/record_index/{file_id}_0-0-0_1.hfile");
            let bytes = crate::hfile::HFileWriter::write(
                &[("k".to_string(), b"v".to_vec())],
                BTreeMap::from([("schema".to_string(), schema.into_bytes())]),
            )
            .unwrap();
            storage.put_file(&path, bytes).await.unwrap();
            bases.push((file_id, path));
        }
        let known: Vec<SliceToCompact> = bases[..3]
            .iter()
            .map(|(file_id, path)| slice(file_id, Some(path)))
            .chain([slice("f", None)])
            .collect();
        assert!(base_schemas_convertible(&storage, &known).await.unwrap());
        for (file_id, path) in &bases[3..] {
            let mixed = [slice("a", Some(&bases[0].1)), slice(file_id, Some(path))];
            assert!(
                !base_schemas_convertible(&storage, &mixed).await.unwrap(),
                "{file_id}"
            );
        }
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

    /// Rewrite every metadata base file under the 1.0.x schema, as a table
    /// Hudi 1.0.x wrote carries until a newer writer compacts it. Returns how
    /// many records were rewritten.
    fn relabel_bases_with_schema_1_0(path: &Path) -> usize {
        let old = AvroSchema::parse_str(&schema_1_0()).unwrap();
        let mut records = 0;
        for partition in std::fs::read_dir(path.join(METADATA_BASE)).unwrap() {
            let dir = partition.unwrap().path();
            if !dir.is_dir() || dir.ends_with(".hoodie") {
                continue;
            }
            for file in std::fs::read_dir(&dir).unwrap() {
                let file = file.unwrap().path();
                if file
                    .extension()
                    .is_none_or(|extension| extension != "hfile")
                {
                    continue;
                }
                let mut reader = HFileReader::new(std::fs::read(&file).unwrap()).unwrap();
                let mut info = BTreeMap::from([("schema".to_string(), schema_1_0().into_bytes())]);
                for key in [MIN_RECORD_KEY, MAX_RECORD_KEY] {
                    if let Some(value) = reader.get_file_info(key) {
                        info.insert(key.to_string(), value.to_vec());
                    }
                }
                let entries: Vec<(String, Vec<u8>)> = reader
                    .collect_records()
                    .unwrap()
                    .into_iter()
                    .map(|r| {
                        (
                            r.key_as_str().unwrap().to_string(),
                            encode_1_0(&r.value, &old),
                        )
                    })
                    .collect();
                records += entries.len();
                let bytes = crate::hfile::HFileWriter::write(&entries, info).unwrap();
                std::fs::write(&file, bytes).unwrap();
            }
        }
        records
    }

    /// Base files with the 1.0.x schema read together with the log blocks a
    /// current writer appends, and the next compaction rewrites them with the
    /// current schema, leaving every partition's view as it was.
    #[tokio::test]
    async fn test_metadata_bases_with_the_1_0_schema_read_and_compact() {
        for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path();
            let mut table = indexed_table(path, table_type.clone(), "1000").await;
            write_history(&mut table).await;
            let before = metadata_views(path).await;
            let rows = data_rows(path).await;
            assert!(relabel_bases_with_schema_1_0(path) > 0);
            assert_eq!(metadata_views(path).await, before, "[{table_type:?}]");
            assert_eq!(data_rows(path).await, rows);

            let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
            table.upsert([batch(&[("f", "sf", 4, 60)])]).await.unwrap();
            let before = metadata_views(path).await;
            let rows = data_rows(path).await;
            assert!(rows.iter().any(|row| row.0 == "f"));

            let mut handle =
                Table::new_with_options(path.to_str().unwrap(), [(MAX_DELTA_COMMITS, "1")])
                    .await
                    .unwrap();
            let instant =
                compact_metadata_table_if_needed(&mut handle, DEFAULT_METADATA_HFILE_CODEC)
                    .await
                    .unwrap()
                    .expect("a 1.0.x base does not hold the compaction back");
            let storage = handle.file_system_view.storage.clone();
            let mut compacted = 0;
            for partition in handle.get_metadata_table_partitions() {
                let slices = crate::write::metadata::mdt_partition_latest_slices(
                    storage.as_ref(),
                    &partition,
                )
                .await
                .unwrap();
                for base in slices.into_iter().filter_map(|(_, base, _)| base) {
                    if base.ends_with(&format!("_{instant}.hfile")) {
                        let bytes = storage.get_file_data(&base).await.unwrap().to_vec();
                        let reader = HFileReader::new(bytes).unwrap();
                        assert_eq!(
                            reader.avro_schema_json().unwrap(),
                            Some(hoodie_metadata_schema_json().unwrap()),
                            "{base}"
                        );
                        compacted += 1;
                    }
                }
            }
            assert!(compacted > 0);
            assert_eq!(metadata_views(path).await, before, "[{table_type:?}]");
            assert_eq!(data_rows(path).await, rows);
        }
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
            // While a build instant is active, a reader leaves out the base files
            // of an archived compaction, so the contents are compared without it.
            for (file, _) in &builds {
                std::fs::remove_file(file).unwrap();
            }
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
