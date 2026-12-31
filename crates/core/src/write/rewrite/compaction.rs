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

//! Merge-on-read compaction: every latest file slice that carries log files
//! is folded into a new base file under one compaction instant.
//!
//! The plan is written into the `.compaction.requested` instant as Java's
//! `HoodieCompactionPlan`, so a crashed compaction is recognizable to either
//! engine, and the instant completes as a `commit` whose metadata is marked
//! compacted, as Java's does. Scheduling and execution happen in one call:
//! with one writer there is nothing to interleave between them.

use super::*;
use crate::config::table::BaseFileFormatValue;
use crate::file_group::base_file::BaseFile;
use crate::file_group::base_file::reader::create_base_file_reader;
use crate::file_group::file_slice::FileSlice;
use crate::file_group::log_file::LogFile;
use crate::metadata::compaction::{CompactionOperation, CompactionPlan, CompactionStrategy};
use crate::table::builder::TableBuilder;
use crate::write::lock::table_base_path;
use crate::write::markers::Marker;

/// Result of a compaction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompactionResult {
    /// Requested time of the compaction commit's instant, or `None` when no
    /// file group carried log files and nothing was written.
    pub requested_time: Option<String>,
    /// Completion time of the instant on timeline layout v2; `None` on
    /// layout v1 and when nothing was written.
    pub completion_time: Option<String>,
    /// File groups that received a new base file.
    pub num_file_groups: usize,
    /// Log files folded into those base files.
    pub num_log_files: usize,
    /// Rows written to the new base files.
    pub num_writes: usize,
}

/// Java `hoodie.compact.inline`: compact in the write call once the delta
/// commit threshold is reached.
const INLINE_COMPACT: &str = "hoodie.compact.inline";
/// Spark's `hoodie.datasource.compaction.async.enable`: compact on a
/// background task once the threshold is reached, while writes continue.
const ASYNC_COMPACT: &str = "hoodie.datasource.compaction.async.enable";
/// Java `hoodie.compact.inline.max.delta.commits`: the threshold both modes
/// share, as in Java's `ScheduleCompactionActionExecutor`.
const COMPACT_NUM_DELTA_COMMITS: &str = "hoodie.compact.inline.max.delta.commits";
const DEFAULT_COMPACT_NUM_DELTA_COMMITS: usize = 5;

type CompactionHandle = tokio::task::JoinHandle<Result<CompactionResult>>;

/// A registered background compaction.
struct AsyncCompaction {
    handle: CompactionHandle,
    /// The injected store's address is part of the entry's key. A weak
    /// reference keeps the store's allocation, and so that address, from going
    /// to a later store while the entry is registered, without keeping the
    /// store itself alive once its compaction has finished.
    _injected_store: Option<std::sync::Weak<dyn object_store::ObjectStore>>,
}

type AsyncCompactions = HashMap<String, AsyncCompaction>;

/// Background compactions by table base path, one at most per table.
fn async_compactions() -> &'static std::sync::Mutex<AsyncCompactions> {
    static REGISTRY: std::sync::OnceLock<std::sync::Mutex<AsyncCompactions>> =
        std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// The table's entry in the background-compaction registry: its base path,
/// and its store when that was injected, since handles over different injected
/// stores at one URI are different tables to their callers. A store built from
/// options is told apart by the endpoint or account it connects to, which the
/// URL leaves out. These go in this key only: one endpoint can be written in
/// several ways, which in the lock's key could give one table two locks.
fn async_compaction_key(table: &Table) -> String {
    registry_key(table_base_path(table), &table.storage)
}

/// [`async_compaction_key`] for a table at `base_path` over `storage`.
fn registry_key(base_path: String, storage: &crate::storage::Storage) -> String {
    if storage.object_store_injected {
        let store = std::sync::Arc::as_ptr(&storage.object_store) as *const ();
        format!("{base_path}#{store:p}")
    } else {
        match store_endpoint(&storage.base_url, &storage.options) {
            Some(endpoint) => format!("{base_path}#{endpoint}"),
            None => base_path,
        }
    }
}

/// The endpoint or account the store connects to, under its canonical option
/// name. As in `object_store`, an S3-specific endpoint wins over the general
/// one. For S3 URLs, keep the regional endpoint even when implicit:
/// the same bucket name can exist in different AWS partitions. An account
/// named in the URL needs no option, and a trailing `/` doesn't count.
fn store_endpoint(
    url: &url::Url,
    options: &std::collections::HashMap<String, String>,
) -> Option<String> {
    use object_store::ObjectStoreScheme;
    use object_store::aws::AmazonS3ConfigKey;
    use object_store::azure::AzureConfigKey;

    let value_of = |value: &String| value.trim().trim_end_matches('/').to_string();
    let pairs: Vec<String> = match ObjectStoreScheme::parse(url).ok()?.0 {
        ObjectStoreScheme::AmazonS3 => {
            let (mut s3_endpoint, mut endpoint) = (None, None);
            let mut region = None;
            let (mut virtual_hosted, mut express) = (false, false);
            let enabled = |value: &str| {
                matches!(
                    value.to_ascii_lowercase().as_str(),
                    "true" | "1" | "on" | "yes" | "y"
                )
            };
            for (key, value) in options {
                match key.to_ascii_lowercase().parse::<AmazonS3ConfigKey>() {
                    Ok(AmazonS3ConfigKey::S3Endpoint) => s3_endpoint = Some(value_of(value)),
                    Ok(AmazonS3ConfigKey::Endpoint) => endpoint = Some(value_of(value)),
                    Ok(AmazonS3ConfigKey::Region) => region = Some(value.as_str()),
                    Ok(AmazonS3ConfigKey::DefaultRegion) if region.is_none() => {
                        region = Some(value.as_str());
                    }
                    Ok(AmazonS3ConfigKey::VirtualHostedStyleRequest) => {
                        virtual_hosted = enabled(value)
                    }
                    Ok(AmazonS3ConfigKey::S3Express) => express = enabled(value),
                    _ => {}
                }
            }
            let name = AmazonS3ConfigKey::Endpoint.as_ref();
            let Some(endpoint) = s3_endpoint.or(endpoint) else {
                if express || !matches!(url.scheme(), "s3" | "s3a") {
                    return None;
                }
                // Both addressing styles reach the same bucket at the regional default.
                let region = region.unwrap_or("us-east-1");
                return Some(format!("{name}=https://s3.{region}.amazonaws.com"));
            };
            let mut pairs = vec![format!("{name}={endpoint}")];
            // With virtual hosting, object_store uses an explicit endpoint without appending the bucket.
            if virtual_hosted {
                let style = AmazonS3ConfigKey::VirtualHostedStyleRequest.as_ref();
                pairs.push(format!("{style}=true"));
            }
            pairs
        }
        ObjectStoreScheme::MicrosoftAzure => {
            // `az://container` names no account; `abfss://container@account.dfs...`
            // and `https://account.blob...` name it in the host.
            let url_names_account = url.host_str().is_some_and(|host| host.contains('.'));
            let mut pairs: Vec<String> = options
                .iter()
                .filter_map(|(key, value)| {
                    match key.to_ascii_lowercase().parse::<AzureConfigKey>().ok()? {
                        AzureConfigKey::AccountName if url_names_account => None,
                        key @ (AzureConfigKey::AccountName | AzureConfigKey::Endpoint) => {
                            Some(format!("{}={}", key.as_ref(), value_of(value)))
                        }
                        _ => None,
                    }
                })
                .collect();
            pairs.sort();
            pairs.dedup();
            pairs
        }
        _ => return None,
    };
    (!pairs.is_empty()).then(|| pairs.join(","))
}

/// Whether a background compaction of the table is still running, through
/// any handle's store.
fn async_compaction_running(base_path: &str) -> bool {
    let registry = async_compactions()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    registry.iter().any(|(key, entry)| {
        key.strip_prefix(base_path)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('#'))
            && !entry.handle.is_finished()
    })
}

/// Waits for the table's background compaction, if one was started, and
/// returns its outcome.
pub(crate) async fn await_async_compaction(table: &Table) -> Result<Option<CompactionResult>> {
    let handle = async_compactions()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(&async_compaction_key(table))
        .map(|entry| entry.handle);
    match handle {
        Some(handle) => handle
            .await
            .map_err(|e| CoreError::Write(format!("background compaction failed: {e}")))?
            .map(Some),
        None => Ok(None),
    }
}

pub(crate) async fn compact_table(table: &mut Table) -> Result<CompactionResult> {
    if !table.is_mor() {
        return Err(CoreError::Unsupported(format!(
            "compaction applies to MERGE_ON_READ tables; '{}' is {}",
            table.table_name(),
            table.table_type()
        )));
    }
    ensure_mor_merge_supported(table)?;
    ensure_merging_reader_version(table, "compaction")?;
    // Two compactions of one table would each read the other's pending
    // instant as crashed and roll it back.
    let _running = CompactionInProgress::acquire(table_base_path(table))?;
    table.reload_timeline_for_compaction().await?;
    match request_compaction(table).await? {
        Some((instant, slices)) => {
            let result = execute_compaction(table, &instant, slices).await;
            // Java stops the heartbeat of a compaction that failed: it is
            // not running, so the next compaction may roll it back at once.
            if result.is_err() {
                table.heartbeats.stop(&instant).await;
            }
            result
        }
        None => Ok(CompactionResult::default()),
    }
}

/// Tables with a compaction in progress in this process; the guard releases
/// on drop.
struct CompactionInProgress(String);

impl CompactionInProgress {
    fn acquire(base_path: String) -> Result<Self> {
        let mut guard = Self::registry()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !guard.insert(base_path.clone()) {
            return Err(CoreError::Write(format!(
                "a compaction of table '{base_path}' is already running"
            )));
        }
        drop(guard);
        Ok(Self(base_path))
    }

    fn registry() -> &'static std::sync::Mutex<HashSet<String>> {
        static IN_PROGRESS: std::sync::OnceLock<std::sync::Mutex<HashSet<String>>> =
            std::sync::OnceLock::new();
        IN_PROGRESS.get_or_init(|| std::sync::Mutex::new(HashSet::new()))
    }
}

impl Drop for CompactionInProgress {
    fn drop(&mut self) {
        Self::registry()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.0);
    }
}

/// After a merge-on-read delta commit, compact when a trigger is configured
/// and the completed delta commits since the latest compaction reach the
/// threshold: in the write call under `hoodie.compact.inline`, or on a
/// background task under `hoodie.datasource.compaction.async.enable`, which
/// the next write skips while the previous one still runs. Both are off by
/// default. The delta commit is already durable, so an inline failure is
/// logged rather than returned and the next delta commit tries again; a
/// background failure surfaces from [`await_async_compaction`].
pub(crate) async fn maybe_compact_inline(table: &mut Table) {
    let options = table.hudi_configs.as_options();
    let is_on = |key: &str| {
        options
            .get(key)
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
    };
    let (inline, background) = (is_on(INLINE_COMPACT), is_on(ASYNC_COMPACT));
    if !inline && !background {
        return;
    }
    let max_delta_commits = options
        .get(COMPACT_NUM_DELTA_COMMITS)
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|n| *n >= 1)
        .unwrap_or(DEFAULT_COMPACT_NUM_DELTA_COMMITS);
    if delta_commits_since_last_compaction(table) < max_delta_commits {
        return;
    }
    if inline {
        match compact_table(table).await {
            Ok(CompactionResult {
                requested_time: Some(instant),
                num_file_groups,
                num_log_files,
                ..
            }) => log::info!(
                "inline compaction {instant} folded {num_log_files} log files of {num_file_groups} file groups"
            ),
            Ok(_) => {}
            Err(error) => log::warn!("inline compaction failed: {error}"),
        }
        return;
    }
    if async_compaction_running(&table_base_path(table)) {
        return;
    }
    let key = async_compaction_key(table);
    // The task gets its own handle: this one goes back to the caller, whose
    // next write must not see the compaction's half-built state.
    let options: Vec<(String, String)> = table
        .hudi_options()
        .into_iter()
        .chain(table.storage_options())
        .collect();
    // The path as configured: the registry's key can't always be opened, as at the root of a store.
    let task_base_path: String = table
        .hudi_configs
        .get_or_default(crate::config::table::HudiTableConfig::BasePath)
        .into();
    // Options cannot carry an injected store, so the task derives from it.
    let injected = table
        .storage
        .object_store_injected
        .then(|| table.storage.clone());
    let injected_store = injected
        .as_ref()
        .map(|storage| std::sync::Arc::downgrade(&storage.object_store));
    let handle = tokio::spawn(async move {
        // `options` are this table's resolved configs, so skip the conflict check against
        // `hoodie.properties`; a persisted change since opening must not fail the compaction.
        let mut builder = TableBuilder::from_base_uri(&task_base_path).with_options(options);
        if let Some(storage) = injected {
            builder = builder.with_shared_storage(storage);
        }
        let mut table = builder.build_with_resolved_options().await?;
        compact_table(&mut table).await
    });
    let previous = async_compactions()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(
            key,
            AsyncCompaction {
                handle,
                _injected_store: injected_store,
            },
        );
    // A finished compaction nobody awaited: its outcome is only logged.
    if let Some(Some(outcome)) =
        previous.map(|entry| futures::FutureExt::now_or_never(entry.handle))
    {
        match outcome {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => log::warn!("background compaction failed: {error}"),
            Err(error) => log::warn!("background compaction failed: {error}"),
        }
    }
}

/// Completed delta commits after the latest completed compaction, which on
/// a merge-on-read table is the latest `commit` (Java
/// `getDeltaCommitsSinceLatestCompaction`).
fn delta_commits_since_last_compaction(table: &Table) -> usize {
    table
        .timeline
        .completed_commits
        .iter()
        .rev()
        .take_while(|instant| instant.action != Action::Commit)
        .filter(|instant| instant.action == Action::DeltaCommit)
        .count()
}

fn compaction_plan(slices: &[FileSlice]) -> CompactionPlan {
    let operations = slices
        .iter()
        .map(|slice| {
            let mut metrics =
                HashMap::from([("TOTAL_LOG_FILES".to_string(), slice.log_files.len() as f64)]);
            if let Some(size) = slice.log_size_bytes() {
                metrics.insert("TOTAL_LOG_FILES_SIZE".to_string(), size as f64);
            }
            CompactionOperation {
                base_instant_time: Some(slice.base_instant_time().to_string()),
                delta_file_paths: Some(slice.log_files.iter().map(LogFile::file_name).collect()),
                data_file_path: slice.base_file.as_ref().map(BaseFile::file_name),
                file_id: Some(slice.file_id().to_string()),
                partition_path: Some(slice.partition_path.clone()),
                metrics: Some(metrics),
                bootstrap_file_path: None,
            }
        })
        .collect();
    CompactionPlan {
        operations: Some(operations),
        extra_metadata: Some(HashMap::from([(
            CompactionPlan::COMPACTOR_KEY.to_string(),
            CompactionPlan::HUDI_RS_COMPACTOR.to_string(),
        )])),
        version: Some(CompactionPlan::LATEST_VERSION),
        strategy: Some(CompactionStrategy {
            compactor_class_name: None,
            strategy_params: Some(HashMap::new()),
            version: Some(1),
        }),
        // Rows keep the commit time and sequence number of the delta commit
        // that wrote them, as Java's compactor preserves them.
        preserve_hoodie_metadata: Some(true),
        missing_schedule_partitions: None,
    }
}

/// Critical section 1 for a compaction: list the file slices to compact,
/// mint the instant and write the plan into its requested file, as Java
/// writes it. `None` when no slice has log files.
///
/// The listing happens under the lock: a delta commit completing between it
/// and the minting would complete below the compaction instant, attach its
/// log file to the superseded slice, and drop out of every later read.
async fn request_compaction(table: &mut Table) -> Result<Option<(String, Vec<FileSlice>)>> {
    let storage = table.file_system_view.storage.clone();
    let schedule = crate::write::table_service::lock_for_schedule(table).await?;
    // A file group in pending clustering is left out, as Java's
    // `BaseHoodieCompactionPlanGenerator` leaves it out.
    let clustering = crate::write::clustering::PendingClustering::of_listed(table).await?;
    let mut slices: Vec<FileSlice> = table
        .plan_file_slices(&ReadOptions::new())
        .await?
        .into_iter()
        .filter(FileSlice::has_log_file)
        .filter(|slice| {
            clustering
                .instant_of(&slice.partition_path, slice.file_id())
                .is_none()
        })
        .collect();
    if slices.is_empty() {
        return Ok(None);
    }
    slices.sort_by(|a, b| {
        (a.partition_path.as_str(), a.file_id()).cmp(&(b.partition_path.as_str(), b.file_id()))
    });
    // Refused before the instant is written, or a failed compaction leaves it pending.
    for slice in &slices {
        if let Some(path) = slice.base_file_relative_path()? {
            let format =
                BaseFileFormatValue::resolve_from_configs(&table.hudi_configs, Some(&path))?;
            create_base_file_reader(&storage, &format)?;
        }
    }
    let instant = schedule
        .request(
            table,
            Action::Compaction,
            compaction_plan(&slices).to_avro_bytes()?,
        )
        .await?;
    Ok(Some((instant, slices)))
}

/// What the driver keeps about a file group while its merge worker runs.
struct CompactedGroup {
    partition: String,
    file_id: String,
    out_name: String,
    prev_commit: String,
    /// The slice's files, relative to the table base, which the new base
    /// file supersedes.
    replaced_paths: Vec<String>,
    num_log_files: usize,
    log_size: Option<u64>,
}

/// Run the requested compaction `instant` over `slices`: move it to
/// inflight, as Java's compactor does before it merges, merge each slice into
/// a new base file, and complete it as a `commit`.
async fn execute_compaction(
    table: &mut Table,
    instant: &str,
    slices: Vec<FileSlice>,
) -> Result<CompactionResult> {
    crate::write::table_service::start(table, instant, Action::Compaction).await?;
    let storage = table.file_system_view.storage.clone();
    let ctx = MergeCtx {
        hudi_configs: table.hudi_configs.clone(),
        storage: storage.clone(),
        reader: Some(std::sync::Arc::new(
            table.create_file_group_reader_for_write().await?,
        )),
        instant: instant.to_string(),
        props: crate::write::file::parquet_writer_props(&table.hudi_configs),
        bloom: crate::write::file::base_file_bloom_filter_config(&table.hudi_configs),
        collect_ranges: is_column_stats_enabled(table),
        event_time: uses_event_time_merge(&table.hudi_configs)?,
        collect_rli_deletes: false,
        pending_clustering: None,
        variant_shredding: Default::default(),
    };

    let mut groups = Vec::with_capacity(slices.len());
    let mut plans = Vec::with_capacity(slices.len());
    let mut planned_markers = Vec::with_capacity(slices.len());
    for slice in slices {
        let file_id = slice.file_id().to_string();
        let out_name = format!("{file_id}_0-0-0_{instant}.parquet");
        let base_path = slice.base_file_relative_path()?;
        // Java merges into an existing base file and creates one for a
        // log-only group, and names the previous commit accordingly.
        let (marker, prev_commit) = match &base_path {
            Some(_) => (
                Marker::merge(&slice.partition_path, &out_name),
                slice.base_instant_time().to_string(),
            ),
            None => (
                Marker::create(&slice.partition_path, &out_name),
                "null".to_string(),
            ),
        };
        planned_markers.push(marker);
        let replaced_paths = base_path
            .into_iter()
            .chain(
                slice
                    .log_files
                    .iter()
                    .map(|log| slice.log_file_relative_path(log))
                    .collect::<Result<Vec<_>>>()?,
            )
            .collect();
        groups.push(CompactedGroup {
            partition: slice.partition_path.clone(),
            file_id: file_id.clone(),
            out_name: out_name.clone(),
            prev_commit: prev_commit.clone(),
            replaced_paths,
            num_log_files: slice.log_files.len(),
            log_size: slice.log_size_bytes(),
        });
        plans.push(MergePlan {
            partition: slice.partition_path.clone(),
            file_id,
            out_name,
            prev_commit,
            slice,
            op: GroupOp::Compact,
        });
    }
    crate::write::markers::write_markers(storage.as_ref(), instant, &planned_markers).await?;

    let tasks = plans
        .into_iter()
        .map(|plan| merge_file_group_task(ctx.clone(), plan, None))
        .collect();
    let results =
        crate::write::run_write_tasks(tasks, crate::write::write_task_parallelism(table)).await;

    let mut additions = Vec::new();
    let mut partition_to_write_stats = HashMap::<String, Vec<HoodieWriteStat>>::new();
    let mut written_paths = Vec::new();
    let mut stats_updates = Vec::new();
    let mut replaced_paths = Vec::new();
    let mut num_writes = 0usize;
    let mut num_log_files = 0usize;
    let mut first_error = None;
    for (group, result) in groups.iter().zip(results) {
        let output = match result {
            Ok(output) => output,
            Err(error) => {
                first_error.get_or_insert(error);
                continue;
            }
        };
        let path = relative_data_path(&group.partition, &group.out_name);
        written_paths.push(path.clone());
        if let Some(ranges) = output.ranges {
            stats_updates.push(crate::write::metadata::StatsFileUpdate {
                partition_path: group.partition.clone(),
                file_name: group.out_name.clone(),
                ranges,
            });
        }
        additions.push((
            group.partition.clone(),
            group.out_name.clone(),
            output.size,
            false,
        ));
        replaced_paths.extend(group.replaced_paths.iter().cloned());
        num_writes += output.num_rows;
        num_log_files += group.num_log_files;
        partition_to_write_stats
            .entry(group.partition.clone())
            .or_default()
            .push(HoodieWriteStat {
                file_id: Some(group.file_id.clone()),
                path: Some(path),
                base_file: Some(group.out_name.clone()),
                prev_commit: Some(group.prev_commit.clone()),
                num_writes: Some(output.num_rows as i64),
                total_write_bytes: Some(output.size),
                file_size_in_bytes: Some(output.size),
                partition_path: Some(group.partition.clone()),
                total_log_files_compacted: Some(group.num_log_files as i64),
                total_log_size_compacted: group.log_size.map(|size| size as i64),
                ..Default::default()
            });
    }
    if let Some(error) = first_error {
        let mut all_deleted = true;
        for path in &written_paths {
            if storage.delete_file(path).await.is_err() {
                all_deleted = false;
            }
        }
        // As in the copy-on-write driver: the fencing files and markers are
        // the trail a rollback follows, so they stay while a data file does.
        if all_deleted {
            let _ = abort_requested_instant(table, instant, Action::Compaction).await;
        }
        return Err(error);
    }

    let schema = table.data_schema_for_read().await?;
    let commit_bytes =
        crate::write::compaction_commit_metadata_bytes(table, partition_to_write_stats, &schema)?;
    let completed = crate::write::table_service::complete(
        table,
        instant,
        Action::Compaction,
        Action::Commit,
        commit_bytes,
        &schema,
        crate::write::MetadataTableUpdates {
            files: additions,
            // Compaction keeps every record in its file group, so the record
            // index has nothing to learn.
            record_index: Vec::new(),
            record_index_inserts: Vec::new(),
            record_index_stats: None,
            column_stats: stats_updates,
            replaced_paths,
            metadata_commit_fenced: false,
        },
        &written_paths,
    )
    .await?;
    Ok(CompactionResult {
        requested_time: Some(instant.to_string()),
        completion_time: completed.completion_time,
        num_file_groups: groups.len(),
        num_log_files,
        num_writes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::read::QueryType;
    use crate::config::table::TableTypeValue;
    use crate::metadata::commit::HoodieCommitMetadata;
    use crate::timeline::instant::INSTANT_TIME_FORMAT;
    use arrow::array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::path::Path;
    use std::sync::Arc;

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

    async fn mor_table(path: &Path, options: &[(&str, &str)]) -> Table {
        let mut builder = Table::create(path.to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"]);
        for (key, value) in options {
            builder = builder.with_option(*key, *value);
        }
        builder.create().await.unwrap()
    }

    /// `(id, city, ts, v, _hoodie_commit_time, _hoodie_file_name)` by id.
    async fn snapshot(table: &Table) -> Vec<(String, String, i64, i64, String, String)> {
        snapshot_with(table, &ReadOptions::new()).await
    }

    async fn snapshot_with(
        table: &Table,
        options: &ReadOptions,
    ) -> Vec<(String, String, i64, i64, String, String)> {
        let mut rows = Vec::new();
        for batch in table.read(options).await.unwrap() {
            let strings = |name: &str| {
                batch
                    .column_by_name(name)
                    .unwrap_or_else(|| panic!("missing column {name}"))
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .clone()
            };
            let ints = |name: &str| {
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .clone()
            };
            let (id, city, ts, v) = (strings("id"), strings("city"), ints("ts"), ints("v"));
            let (commit_time, file_name) = (
                strings(MetaField::CommitTime.as_ref()),
                strings(MetaField::FileName.as_ref()),
            );
            for row in 0..batch.num_rows() {
                rows.push((
                    id.value(row).to_string(),
                    city.value(row).to_string(),
                    ts.value(row),
                    v.value(row),
                    commit_time.value(row).to_string(),
                    file_name.value(row).to_string(),
                ));
            }
        }
        rows.sort();
        rows
    }

    fn data_only<T: Clone>(
        rows: &[(String, String, i64, i64, T, T)],
    ) -> Vec<(String, String, i64, i64)> {
        rows.iter()
            .map(|r| (r.0.clone(), r.1.clone(), r.2, r.3))
            .collect()
    }

    fn timeline_files(path: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(path.join(".hoodie/timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.chars().next().is_some_and(|c| c.is_ascii_digit()))
            .collect();
        names.sort();
        names
    }

    fn completed_commits(path: &Path) -> Vec<String> {
        timeline_files(path)
            .into_iter()
            .filter(|name| name.ends_with(".commit"))
            .collect()
    }

    async fn latest_slices(table: &Table) -> Vec<FileSlice> {
        let mut slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        slices.sort_by(|a, b| a.file_id().cmp(b.file_id()));
        slices
    }

    /// Every file group with log files gets a new base file under one
    /// compaction instant whose plan and commit take Java's shape, rows keep
    /// their delta commit's lineage, and later writes land on the new base.
    #[tokio::test]
    async fn test_compact_folds_log_files_into_new_base_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path(), &[]).await;
        table
            .append([batch(&[
                ("a", "sf", 1, 10),
                ("b", "sf", 1, 20),
                ("c", "ny", 1, 30),
            ])])
            .await
            .unwrap();
        let upsert = table
            .upsert([batch(&[("a", "sf", 2, 11), ("d", "ny", 2, 40)])])
            .await
            .unwrap();
        let delete = table.delete("id = 'c'").await.unwrap();
        let before = snapshot(&table).await;
        assert_eq!(before.len(), 3);
        assert!(
            completed_commits(dir.path()).is_empty(),
            "no compaction runs unless configured or requested"
        );
        let mut with_logs: Vec<_> = latest_slices(&table)
            .await
            .into_iter()
            .filter(FileSlice::has_log_file)
            .collect();
        with_logs.sort_by(|a, b| {
            (a.partition_path.as_str(), a.file_id()).cmp(&(b.partition_path.as_str(), b.file_id()))
        });
        assert_eq!(with_logs.len(), 2, "a's group in sf and c's group in ny");

        let result = table.compact().await.unwrap();
        let instant = result
            .requested_time
            .as_deref()
            .expect("compaction commits");
        assert!(result.completion_time.is_some());
        assert_eq!(result.num_file_groups, 2);
        assert_eq!(result.num_log_files, 2);
        assert_eq!(
            result.num_writes, 2,
            "a and b; c's group is empty after its delete"
        );

        let after = snapshot(&table).await;
        assert_eq!(data_only(&after), data_only(&before));
        let row_a = after.iter().find(|r| r.0 == "a").unwrap();
        assert_eq!(
            Some(row_a.4.clone()),
            upsert.requested_time,
            "compaction preserves commit time"
        );
        assert_eq!(
            row_a.5,
            format!(
                "{}_0-0-0_{}.parquet",
                with_logs
                    .iter()
                    .find(|s| s.partition_path == "city=sf")
                    .unwrap()
                    .file_id(),
                instant
            ),
            "compaction stamps the new base file name"
        );
        let slices = latest_slices(&table).await;
        assert!(slices.iter().all(|s| !s.has_log_file()));
        assert_eq!(
            slices
                .iter()
                .filter(|s| s.base_instant_time() == instant)
                .count(),
            2
        );

        // Timeline: plan in the requested file, empty inflight, compacted commit.
        let timeline = dir.path().join(".hoodie/timeline");
        let plan = CompactionPlan::from_avro_bytes(
            &std::fs::read(timeline.join(format!("{}.compaction.requested", instant))).unwrap(),
        )
        .unwrap();
        let operations = plan.operations.clone().unwrap();
        assert_eq!(operations.len(), 2);
        for (operation, slice) in operations.iter().zip(&with_logs) {
            assert_eq!(operation.file_id.as_deref(), Some(slice.file_id()));
            assert_eq!(
                operation.partition_path.as_deref(),
                Some(slice.partition_path.as_str())
            );
            assert_eq!(
                operation.delta_file_paths.as_deref().unwrap(),
                slice
                    .log_files
                    .iter()
                    .map(LogFile::file_name)
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                operation.data_file_path,
                slice.base_file.as_ref().map(BaseFile::file_name)
            );
        }
        assert_eq!(plan.preserve_hoodie_metadata, Some(true));
        assert!(plan.is_scheduled_by_hudi_rs());
        assert!(
            std::fs::read(timeline.join(format!("{}.compaction.inflight", instant)))
                .unwrap()
                .is_empty()
        );
        let commit_name = format!(
            "{}_{}.commit",
            instant,
            result.completion_time.as_deref().unwrap()
        );
        assert_eq!(completed_commits(dir.path()), vec![commit_name.clone()]);
        assert!(
            !dir.path()
                .join(crate::write::heartbeat::heartbeat_path(instant))
                .exists(),
            "the heartbeat goes once the compaction completes"
        );
        let markers = dir.path().join(".hoodie/.temp").join(instant);
        assert!(
            !markers.exists() || std::fs::read_dir(&markers).unwrap().next().is_none(),
            "the markers go once the compaction completes"
        );
        let metadata = HoodieCommitMetadata::from_avro_bytes(
            &std::fs::read(timeline.join(commit_name)).unwrap(),
        )
        .unwrap();
        assert_eq!(metadata.compacted, Some(true));
        assert_eq!(metadata.operation_type.as_deref(), Some("COMPACT"));
        let stats: Vec<_> = metadata.iter_write_stats().map(|(_, s)| s).collect();
        assert_eq!(stats.len(), 2);
        assert!(stats.iter().all(|s| s.total_log_files_compacted == Some(1)));
        assert_eq!(stats.iter().map(|s| s.num_writes.unwrap()).sum::<i64>(), 2);

        // Incremental: the range holding only the compaction yields no rows,
        // since every row keeps its delta commit's time.
        let incremental = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(delete.completion_time.as_deref().unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(
            incremental.iter().map(RecordBatch::num_rows).sum::<usize>(),
            0
        );

        // A later update is a log on the compacted base, found through the index.
        let later = table.upsert([batch(&[("b", "sf", 3, 21)])]).await.unwrap();
        assert_eq!(later.num_updates, 1);
        let sf = latest_slices(&table)
            .await
            .into_iter()
            .find(|s| s.partition_path == "city=sf")
            .unwrap();
        assert_eq!(
            Some(sf.base_instant_time()),
            result.requested_time.as_deref()
        );
        assert_eq!(sf.log_files.len(), 1);
        let row_b = snapshot(&table)
            .await
            .into_iter()
            .find(|r| r.0 == "b")
            .unwrap();
        assert_eq!((row_b.3, row_b.4), (21, later.requested_time.unwrap()));
    }

    #[tokio::test]
    async fn test_compact_without_log_files_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path(), &[]).await;
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        let files = timeline_files(dir.path());
        assert_eq!(table.compact().await.unwrap(), CompactionResult::default());
        assert_eq!(timeline_files(dir.path()), files);
    }

    #[tokio::test]
    async fn test_compact_rejects_copy_on_write() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let error = table.compact().await.unwrap_err();
        assert!(
            matches!(error, CoreError::Unsupported(ref message) if message.contains("COPY_ON_WRITE")),
            "{error}"
        );
    }

    /// A compaction a crash left pending is rolled back from its markers
    /// before the next one plans, and that one still compacts everything.
    #[tokio::test]
    async fn test_compact_rolls_back_a_crashed_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path(), &[]).await;
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let slice = latest_slices(&table).await.remove(0);
        let storage = table.file_system_view.storage.clone();
        let crashed = generate_instant_time("local").await;
        crate::write::fence_timeline_instant(
            storage.as_ref(),
            &timeline_dir(&table),
            &crashed,
            Action::Compaction,
            compaction_plan(std::slice::from_ref(&slice))
                .to_avro_bytes()
                .unwrap(),
            Vec::new(),
        )
        .await
        .unwrap();
        let dangling = format!("{}_0-0-0_{crashed}.parquet", slice.file_id());
        crate::write::markers::write_markers(
            storage.as_ref(),
            &crashed,
            &[Marker::merge("city=sf", &dangling)],
        )
        .await
        .unwrap();
        let dangling_path = dir.path().join("city=sf").join(&dangling);
        std::fs::write(&dangling_path, b"half a base file").unwrap();

        let result = table.compact().await.unwrap();
        assert_eq!(result.num_file_groups, 1);
        assert!(
            !dangling_path.exists(),
            "the crashed compaction's file is gone"
        );
        let files = timeline_files(dir.path());
        assert!(files.iter().all(|f| !f.starts_with(&crashed)));
        assert!(files.iter().any(|f| f.ends_with(".rollback")));
        assert_eq!(completed_commits(dir.path()).len(), 1);
        assert_eq!(
            data_only(&snapshot(&table).await),
            vec![("a".into(), "sf".into(), 2, 11)]
        );
    }

    /// A compaction that crashed after storing its plan, before it started,
    /// leaves only the requested file and no live heartbeat: the next
    /// compaction rolls it back and compacts.
    #[tokio::test]
    async fn test_compact_rolls_back_a_compaction_crashed_before_it_started() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path(), &[]).await;
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let (crashed, _) = request_compaction(&mut table).await.unwrap().unwrap();
        // The crashed process's heartbeat stopped and expired.
        table.heartbeats.stop(&crashed).await;
        assert_eq!(
            timeline_files(dir.path())
                .into_iter()
                .filter(|f| f.starts_with(&crashed))
                .collect::<Vec<_>>(),
            vec![format!("{crashed}.compaction.requested")]
        );

        let result = table.compact().await.unwrap();
        assert_eq!(result.num_file_groups, 1);
        assert!(
            timeline_files(dir.path())
                .iter()
                .all(|f| !f.starts_with(&crashed))
        );
        assert_eq!(completed_commits(dir.path()).len(), 1);
        assert_eq!(
            data_only(&snapshot(&table).await),
            vec![("a".into(), "sf".into(), 2, 11)]
        );
    }

    /// A compaction running in another handle keeps its heartbeat live, so a
    /// second compaction refuses rather than rolling it back, and the first
    /// still completes.
    #[tokio::test]
    async fn test_compact_does_not_roll_back_a_compaction_with_a_live_heartbeat() {
        let dir = tempfile::tempdir().unwrap();
        let mut running = mor_table(dir.path(), &[]).await;
        running
            .append([batch(&[("a", "sf", 1, 10)])])
            .await
            .unwrap();
        running
            .upsert([batch(&[("a", "sf", 2, 11)])])
            .await
            .unwrap();
        let (instant, slices) = request_compaction(&mut running).await.unwrap().unwrap();
        let files = timeline_files(dir.path());

        let mut other = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let error = other.compact().await.unwrap_err();
        assert!(
            matches!(error, CoreError::WriteConflict { ref message, .. } if message.contains(&instant)),
            "{error}"
        );
        assert_eq!(timeline_files(dir.path()), files);

        let result = execute_compaction(&mut running, &instant, slices)
            .await
            .unwrap();
        assert_eq!(result.requested_time.as_deref(), Some(instant.as_str()));
        assert_eq!(completed_commits(dir.path()).len(), 1);
    }

    /// The files under `path`, relative to it.
    fn files_under(path: &Path) -> Vec<std::path::PathBuf> {
        let mut files = Vec::new();
        let mut dirs = vec![path.to_path_buf()];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap().path();
                if entry.is_dir() {
                    dirs.push(entry);
                } else {
                    files.push(entry.strip_prefix(path).unwrap().to_path_buf());
                }
            }
        }
        files.sort();
        files
    }

    fn copy_files(from: &Path, to: &Path) {
        for file in files_under(from) {
            std::fs::create_dir_all(to.join(&file).parent().unwrap()).unwrap();
            std::fs::copy(from.join(&file), to.join(&file)).unwrap();
        }
    }

    /// A compaction of another process completes, deleting its heartbeat,
    /// after the timeline was listed and before its heartbeat is read. It is
    /// not taken for a crashed one, and neither is one scheduled since. The
    /// other process runs on a copy of the table, so the two share no lock.
    #[tokio::test]
    async fn test_compactions_completed_or_scheduled_after_the_listing_are_not_rolled_back() {
        for schedules_another in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (theirs, ours) = (dir.path().join("theirs"), dir.path().join("ours"));
            let mut running = mor_table(&theirs, &[]).await;
            running
                .append([batch(&[("a", "sf", 1, 10)])])
                .await
                .unwrap();
            running
                .upsert([batch(&[("a", "sf", 2, 11)])])
                .await
                .unwrap();
            let (instant, slices) = request_compaction(&mut running).await.unwrap().unwrap();
            copy_files(&theirs, &ours);
            let heartbeat = crate::write::heartbeat::heartbeat_path(&instant);
            let expected = Arc::new(std::sync::Mutex::new(Vec::new()));
            let store = crate::storage::fault::BeforeRequestStore::before_head(
                Arc::new(object_store::local::LocalFileSystem::new()),
                {
                    let heartbeat = heartbeat.clone();
                    move |location| location.as_ref().ends_with(&heartbeat)
                },
                Box::pin({
                    let (ours, expected) = (ours.clone(), expected.clone());
                    async move {
                        execute_compaction(&mut running, &instant, slices)
                            .await
                            .unwrap();
                        if schedules_another {
                            running
                                .upsert([batch(&[("a", "sf", 3, 12)])])
                                .await
                                .unwrap();
                            request_compaction(&mut running).await.unwrap().unwrap();
                        }
                        copy_files(&theirs, &ours);
                        std::fs::remove_file(ours.join(&heartbeat)).unwrap();
                        *expected.lock().unwrap() = files_under(&ours);
                    }
                }),
            );
            let table = crate::table::builder::TableBuilder::from_base_uri(ours.to_str().unwrap())
                .with_object_store(store.clone())
                .build()
                .await
                .unwrap();
            crate::write::rollback::rollback_pending_compactions(&table)
                .await
                .unwrap();
            assert!(!store.is_armed());
            assert_eq!(files_under(&ours), *expected.lock().unwrap());
            assert_eq!(completed_commits(&ours).len(), 1);
            let table = Table::new(ours.to_str().unwrap()).await.unwrap();
            let (ts, v) = if schedules_another { (3, 12) } else { (2, 11) };
            assert_eq!(
                data_only(&snapshot(&table).await),
                vec![("a".into(), "sf".into(), ts, v)]
            );
        }
    }

    /// A background compaction runs on its own handle, outside any write
    /// verb, so nothing but its failure path stops its heartbeat. Once it
    /// fails, no heartbeat of it is left to hold off the next compaction.
    #[tokio::test]
    async fn test_compact_table_background_failure_removes_heartbeat() {
        use crate::storage::fault::{FaultyPutStore, PutFault};
        use object_store::local::LocalFileSystem;

        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path(), &[]).await;
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        // The base file put of the compaction fails; the delta commit before
        // it writes only a log file.
        let store = FaultyPutStore::new_for_any_put(
            Arc::new(LocalFileSystem::new()),
            PutFault::NotLanded,
            |location| location.as_ref().ends_with(".parquet"),
        );
        let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_hudi_options([
                ("hoodie.datasource.compaction.async.enable", "true"),
                ("hoodie.compact.inline.max.delta.commits", "2"),
            ])
            .with_object_store(store.clone())
            .build()
            .await
            .unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();

        await_async_compaction(&table).await.unwrap_err();
        assert!(!store.is_armed(), "the compaction's base file put failed");
        let heartbeats: Vec<_> = std::fs::read_dir(dir.path().join(".hoodie/.heartbeat"))
            .into_iter()
            .flatten()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert!(heartbeats.is_empty(), "{heartbeats:?}");
    }

    /// A compaction whose inflight file another writer removed while it ran
    /// (as Java's revert to requested does) is refused when it completes, in
    /// the task that holds the lock, and removes the base files it wrote. A
    /// write's completion check would let it complete: on a merge-on-read
    /// table a compaction's commit is not a staged action.
    #[tokio::test]
    async fn test_compact_refuses_to_complete_once_its_inflight_file_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = mor_table(dir.path(), &[]).await;
        writer.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        writer.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        let store = crate::storage::fault::BeforeRequestStore::before_put(
            Arc::new(object_store::local::LocalFileSystem::new()),
            |location| location.as_ref().ends_with(".parquet"),
            Box::pin({
                let timeline = timeline.clone();
                async move {
                    let inflight = std::fs::read_dir(&timeline)
                        .unwrap()
                        .map(|entry| entry.unwrap().path())
                        .find(|path| path.to_string_lossy().ends_with(".compaction.inflight"))
                        .unwrap();
                    std::fs::remove_file(inflight).unwrap();
                }
            }),
        );
        let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_object_store(store.clone())
            .build()
            .await
            .unwrap();

        let error = table.compact().await.unwrap_err();
        assert!(!store.is_armed(), "the compaction wrote a base file");
        let requested: Vec<String> = timeline_files(dir.path())
            .into_iter()
            .filter(|name| name.ends_with(".compaction.requested"))
            .collect();
        assert_eq!(requested.len(), 1, "{requested:?}");
        let instant = requested[0].split('.').next().unwrap().to_string();
        assert!(
            matches!(error, CoreError::WriteConflict { .. })
                && error.to_string().contains(&instant),
            "{error}"
        );
        assert!(completed_commits(dir.path()).is_empty());
        let compacted: Vec<_> = std::fs::read_dir(dir.path().join("city=sf"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.ends_with(&format!("_{instant}.parquet")))
            .collect();
        assert!(compacted.is_empty(), "{compacted:?}");
    }

    /// Compact a table whose compaction stalls past its heartbeat's expiry
    /// as it stores its files log, so before it takes the lock to complete.
    /// `held_elsewhere` leaves a live heartbeat file, as a runner that claimed
    /// the instant since stores; otherwise there is none. Returns the rows
    /// before, the compaction's instant, and the files named by it that are
    /// left in the table's partition and its metadata table's files partition.
    async fn compaction_expired_before_completing(
        path: &Path,
        held_elsewhere: bool,
    ) -> (Vec<(String, String, i64, i64)>, String, Vec<String>) {
        let mut writer = mor_table(path, &[]).await;
        writer.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        writer.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let before = data_only(&snapshot(&writer).await);

        let heartbeats = Arc::new(std::sync::Mutex::new(None));
        let instant = Arc::new(std::sync::Mutex::new(String::new()));
        let compacting = path.to_path_buf();
        let store = crate::storage::fault::BeforeRequestStore::before_put(
            Arc::new(object_store::local::LocalFileSystem::new()),
            {
                let (instant, timeline) = (instant.clone(), compacting.join(".hoodie/timeline"));
                move |location| {
                    let compaction = std::fs::read_dir(&timeline)
                        .unwrap()
                        .filter_map(|entry| {
                            let name = entry.unwrap().file_name().into_string().unwrap();
                            name.strip_suffix(".compaction.inflight").map(String::from)
                        })
                        .next();
                    let Some(compaction) = compaction else {
                        return false;
                    };
                    let stalls = location.as_ref().contains("/.hoodie/metadata/files/")
                        && location.as_ref().contains(&compaction);
                    *instant.lock().unwrap() = compaction;
                    stalls
                }
            },
            Box::pin({
                let (heartbeats, instant) = (heartbeats.clone(), instant.clone());
                async move {
                    let heartbeats: Arc<crate::write::heartbeat::HeartbeatClient> =
                        heartbeats.lock().unwrap().clone().unwrap();
                    let instant = instant.lock().unwrap().clone();
                    heartbeats.expire_for_test(&instant);
                    let file = compacting.join(crate::write::heartbeat::heartbeat_path(&instant));
                    if held_elsewhere {
                        std::fs::write(file, b"").unwrap();
                    } else {
                        std::fs::remove_file(file).unwrap();
                    }
                }
            }),
        );
        let mut table = TableBuilder::from_base_uri(path.to_str().unwrap())
            .with_object_store(store.clone())
            .build()
            .await
            .unwrap();
        *heartbeats.lock().unwrap() = Some(table.heartbeats.clone());

        let error = table.compact().await.unwrap_err();
        assert!(!store.is_armed(), "the compaction stored its files log");
        assert!(
            matches!(&error, CoreError::WriteConflict { message, .. } if message.contains("expired")),
            "{error}"
        );
        assert!(completed_commits(path).is_empty());
        let instant = instant.lock().unwrap().clone();
        let mut left: Vec<String> = ["city=sf", ".hoodie/metadata/files"]
            .iter()
            .flat_map(|dir| std::fs::read_dir(path.join(dir)).unwrap())
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.contains(&format!("_{instant}.")))
            .collect();
        left.sort();
        (before, instant, left)
    }

    /// A compaction whose heartbeat expired before it reached completion is
    /// refused and removes its base files and metadata table logs, and the
    /// next compaction rolls it back.
    #[tokio::test]
    async fn test_compact_expired_before_completing_removes_what_it_wrote() {
        let dir = tempfile::tempdir().unwrap();
        let (before, instant, left) = compaction_expired_before_completing(dir.path(), false).await;
        assert!(left.is_empty(), "{left:?}");

        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let result = table.compact().await.unwrap();
        assert_ne!(result.requested_time.unwrap(), instant);
        assert_eq!(data_only(&snapshot(&table).await), before);
    }

    /// Once another runner holds the instant, what is stored under it may be
    /// that runner's: the expired compaction is refused and removes nothing,
    /// the runner's heartbeat included.
    #[tokio::test]
    async fn test_compact_expired_before_completing_keeps_the_files_of_a_runner_holding_it() {
        let dir = tempfile::tempdir().unwrap();
        let (_, instant, left) = compaction_expired_before_completing(dir.path(), true).await;
        assert_eq!(left.len(), 2, "a base file and a files log: {left:?}");
        assert!(
            dir.path()
                .join(crate::write::heartbeat::heartbeat_path(&instant))
                .exists()
        );
    }

    /// A store over `dir` that, before the first put of a compaction's
    /// inflight file, records the instant in `instant` and runs `task`.
    fn pause_at_inflight(
        instant: Arc<std::sync::Mutex<Option<String>>>,
        task: futures::future::BoxFuture<'static, ()>,
    ) -> Arc<crate::storage::fault::BeforeRequestStore> {
        crate::storage::fault::BeforeRequestStore::before_put(
            Arc::new(object_store::local::LocalFileSystem::new()),
            move |location| {
                let Some(name) = location.as_ref().strip_suffix(".compaction.inflight") else {
                    return false;
                };
                let name = name.rsplit('/').next().unwrap_or_default();
                *instant.lock().unwrap() = Some(name.to_string());
                true
            },
            task,
        )
    }

    /// `Table::compact` keeps its instant's heartbeat in the call's write
    /// scope, never unscoped, so the live-heartbeat check that names an open
    /// staged instant of this handle cannot report a compaction.
    #[tokio::test]
    async fn test_compact_runs_its_heartbeat_in_the_write_scope() {
        let dir = tempfile::tempdir().unwrap();
        mor_table(dir.path(), &[]).await;
        let instant = Arc::new(std::sync::Mutex::new(None::<String>));
        let seen = Arc::new(std::sync::Mutex::new(None::<(bool, bool)>));
        let heartbeats_slot = Arc::new(std::sync::Mutex::new(None));
        let store = pause_at_inflight(instant.clone(), {
            let (instant, seen, heartbeats_slot) =
                (instant.clone(), seen.clone(), heartbeats_slot.clone());
            Box::pin(async move {
                let instant = instant.lock().unwrap().clone().unwrap();
                let heartbeats: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats_slot.lock().unwrap().clone().unwrap();
                *seen.lock().unwrap() = Some((
                    heartbeats.runs_scoped(&instant),
                    heartbeats.runs_unscoped(&instant),
                ));
            })
        });
        let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_object_store(store.clone())
            .build()
            .await
            .unwrap();
        *heartbeats_slot.lock().unwrap() = Some(table.heartbeats.clone());
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();

        table.compact().await.unwrap();
        assert!(!store.is_armed());
        assert_eq!(*seen.lock().unwrap(), Some((true, false)));
    }

    /// The only compaction whose heartbeat runs unscoped is a background
    /// one, on a handle of its own. The handle whose write started it does not
    /// run that heartbeat, and a compaction there is refused as already
    /// running before any live-heartbeat check.
    #[tokio::test]
    async fn test_compact_during_background_compaction_refuses_as_running() {
        let dir = tempfile::tempdir().unwrap();
        mor_table(dir.path(), &[]).await;
        let instant = Arc::new(std::sync::Mutex::new(None::<String>));
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
        let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
        let store = pause_at_inflight(
            instant.clone(),
            Box::pin(async move {
                ready_tx.send(()).unwrap();
                go_rx.await.unwrap();
            }),
        );
        let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_hudi_options([
                ("hoodie.datasource.compaction.async.enable", "true"),
                ("hoodie.compact.inline.max.delta.commits", "2"),
            ])
            .with_object_store(store.clone())
            .build()
            .await
            .unwrap();
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        // A background compaction that fails before its inflight put never
        // fires the hook, so bound the wait rather than hang.
        tokio::time::timeout(std::time::Duration::from_secs(60), ready_rx)
            .await
            .expect("background compaction did not reach its inflight put")
            .unwrap();

        let instant = instant.lock().unwrap().clone().unwrap();
        assert!(
            dir.path()
                .join(crate::write::heartbeat::heartbeat_path(&instant))
                .exists(),
            "the background compaction's heartbeat is live"
        );
        assert!(!table.heartbeats.runs_unscoped(&instant));
        assert!(!table.heartbeats.runs_scoped(&instant));
        let error = table.compact().await.unwrap_err();
        assert!(error.to_string().contains("already running"), "{error}");

        go_tx.send(()).unwrap();
        let result = await_async_compaction(&table).await.unwrap().unwrap();
        assert_eq!(result.requested_time.as_deref(), Some(instant.as_str()));
    }

    /// A pending plan another engine scheduled is neither rolled back nor
    /// compacted over.
    #[tokio::test]
    async fn test_compact_refuses_a_foreign_pending_plan() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path(), &[]).await;
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let storage = table.file_system_view.storage.clone();
        let foreign = generate_instant_time("local").await;
        let mut plan = compaction_plan(&latest_slices(&table).await);
        plan.extra_metadata = Some(HashMap::new());
        crate::write::fence_timeline_instant(
            storage.as_ref(),
            &timeline_dir(&table),
            &foreign,
            Action::Compaction,
            plan.to_avro_bytes().unwrap(),
            Vec::new(),
        )
        .await
        .unwrap();
        let files = timeline_files(dir.path());
        let error = table.compact().await.unwrap_err();
        assert!(
            matches!(error, CoreError::Unsupported(ref message) if message.contains(&foreign)),
            "{error}"
        );
        assert_eq!(timeline_files(dir.path()), files);
    }

    /// Append `rows` to `slice` as a completed delta commit, without the
    /// table lock a write would take: stands in for a write that completes
    /// while a compaction waits for the lock.
    async fn complete_delta_commit_unlocked(table: &Table, slice: &FileSlice, rows: RecordBatch) {
        let pending = start_delta_commit_unlocked(table, slice, rows).await;
        finish_delta_commit_unlocked(table, pending).await;
    }

    /// A delta commit whose log file is written and whose instant is not yet
    /// completed.
    struct PendingDeltaCommit {
        instant: String,
        stat: HoodieWriteStat,
        schema: arrow_schema::SchemaRef,
    }

    /// Mint a delta commit and write `rows` to a log file of `slice`, leaving
    /// the instant pending.
    async fn start_delta_commit_unlocked(
        table: &Table,
        slice: &FileSlice,
        rows: RecordBatch,
    ) -> PendingDeltaCommit {
        let storage = table.file_system_view.storage.clone();
        let instant = generate_instant_time("local").await;
        crate::write::fence_timeline_instant(
            storage.as_ref(),
            &timeline_dir(table),
            &instant,
            Action::DeltaCommit,
            Vec::new(),
            crate::write::inflight_commit_metadata_bytes("UPSERT", true).unwrap(),
        )
        .await
        .unwrap();
        let file_id = slice.file_id().to_string();
        let log_name = format!(".{file_id}_{instant}.log.1_0-0-0");
        let path = relative_data_path(&slice.partition_path, &log_name);
        let prepared =
            prepare_batches_for_write(&table.hudi_configs, &[rows], &instant, &file_id).unwrap();
        let schema = prepared[0].schema();
        crate::write::log_file_task(
            storage.clone(),
            crate::write::file::parquet_writer_props(&table.hudi_configs),
            move || Ok(prepared),
            path.clone(),
            instant.clone(),
            crate::write::append::arrow_schema_to_avro_json(schema.as_ref()).unwrap(),
            false,
            None,
        )
        .await
        .unwrap();
        let stat = HoodieWriteStat {
            file_id: Some(file_id),
            path: Some(path),
            base_file: slice.base_file.as_ref().map(BaseFile::file_name),
            log_files: Some(vec![log_name]),
            prev_commit: Some(slice.base_instant_time().to_string()),
            partition_path: Some(slice.partition_path.clone()),
            num_writes: Some(1),
            ..Default::default()
        };
        PendingDeltaCommit {
            instant,
            stat,
            schema,
        }
    }

    /// Complete a delta commit started by [`start_delta_commit_unlocked`].
    async fn finish_delta_commit_unlocked(table: &Table, pending: PendingDeltaCommit) {
        let storage = table.file_system_view.storage.clone();
        let bytes = crate::write::commit_metadata_bytes(
            table,
            "UPSERT",
            crate::write::stats_by_partition(vec![pending.stat]),
            None,
            pending.schema.as_ref(),
        )
        .unwrap();
        let completed = crate::timeline::instant::Instant::new_completed(
            pending.instant,
            Action::DeltaCommit,
            Some(generate_instant_time("local").await),
        )
        .unwrap();
        storage
            .put_file_if_absent(
                &completed
                    .relative_path_with_base(&timeline_dir(table))
                    .unwrap(),
                bytes,
            )
            .await
            .unwrap();
    }

    /// A delta commit completing while a compaction waits for the lock is in
    /// its plan: listed after it, it would complete below the compaction
    /// instant, stay on the superseded slice and drop out of reads.
    #[tokio::test]
    async fn test_compaction_plans_after_waiting_for_the_lock() {
        let dir = tempfile::tempdir().unwrap();
        // File listing comes from storage, so the unlocked delta commit needs
        // no metadata table entry to be seen.
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let slice = latest_slices(&table).await.remove(0);

        let lock = crate::write::lock::lock_provider_for(&table);
        let held = lock.lock().await.unwrap();
        let mut compacting = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let task = tokio::spawn(async move { compacting.compact().await });
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        complete_delta_commit_unlocked(&table, &slice, batch(&[("a", "sf", 3, 12)])).await;
        drop(held);

        let result = task.await.unwrap().unwrap();
        assert_eq!(result.num_log_files, 2);
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(
            data_only(&snapshot(&reader).await),
            vec![("a".into(), "sf".into(), 3, 12)]
        );
    }

    /// Delta commits completing while a compaction is pending, as they do
    /// beside a background compaction, attach to its new slice by completion
    /// time: one minted before the plan (named below the compaction instant)
    /// and one minted after. Both survive the compaction's completion.
    #[tokio::test]
    async fn test_writes_while_a_compaction_is_pending_survive_it() {
        let dir = tempfile::tempdir().unwrap();
        // The unlocked delta commit writes no metadata table entry, so file
        // listing must come from storage.
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
            .await
            .unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let slice = latest_slices(&table).await.remove(0);

        let before =
            start_delta_commit_unlocked(&table, &slice, batch(&[("a", "sf", 3, 12)])).await;
        let (instant, slices) = request_compaction(&mut table).await.unwrap().unwrap();
        assert!(before.instant < instant);
        assert_eq!(slices[0].log_files.len(), 1, "a pending log is not planned");
        finish_delta_commit_unlocked(&table, before).await;
        let during = table.upsert([batch(&[("b", "sf", 2, 21)])]).await.unwrap();
        assert!(during.requested_time.unwrap() > instant);
        execute_compaction(&mut table, &instant, slices)
            .await
            .unwrap();

        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let slice = latest_slices(&reader).await.remove(0);
        assert_eq!(slice.base_instant_time(), instant);
        assert_eq!(slice.log_files.len(), 2);
        assert_eq!(
            data_only(&snapshot(&reader).await),
            vec![
                ("a".into(), "sf".into(), 3, 12),
                ("b".into(), "sf".into(), 2, 21)
            ]
        );
    }

    /// `(id, city, ts, v)` of a read as of `version`, by id.
    async fn as_of_version(table: &Table, version: usize) -> Vec<(String, String, i64, i64)> {
        data_only(&snapshot_with(table, &ReadOptions::new().with_as_of_version(version)).await)
    }

    async fn history_times(table: &Table) -> Vec<(Option<usize>, String)> {
        let history = table.get_history(None).await.unwrap();
        history
            .into_iter()
            .map(|entry| (entry.version, entry.requested_time))
            .collect()
    }

    /// Appends `a` and `b`, updates `a`, requests a compaction and updates `b`
    /// while it is pending. Returns the compaction's requested time and plan,
    /// and the second update's requested time.
    async fn update_during_a_compaction(table: &mut Table) -> (String, Vec<FileSlice>, String) {
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
            .await
            .unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let (compaction, slices) = request_compaction(table).await.unwrap().unwrap();
        let during = table
            .upsert([batch(&[("b", "sf", 2, 21)])])
            .await
            .unwrap()
            .requested_time
            .unwrap();
        assert!(compaction < during);
        (compaction, slices, during)
    }

    /// A compaction requested before a delta commit and completing after it,
    /// as a background compaction does, takes the next version; the delta
    /// commit's version keeps its number and its rows, read from the slice
    /// before the compaction and the delta commit's log on the compaction's.
    #[tokio::test]
    async fn test_a_compaction_completing_late_takes_the_next_version() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path(), &[]).await;
        let (compaction, slices, during) = update_during_a_compaction(&mut table).await;
        let rows = vec![
            ("a".into(), "sf".into(), 2, 11),
            ("b".into(), "sf".into(), 2, 21),
        ];
        assert_eq!(history_times(&table).await[0], (Some(2), during.clone()));
        assert_eq!(as_of_version(&table, 2).await, rows);

        execute_compaction(&mut table, &compaction, slices)
            .await
            .unwrap();
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(
            history_times(&reader).await[..2],
            [(Some(3), compaction), (Some(2), during)]
        );
        assert_eq!(as_of_version(&reader, 2).await, rows);
        assert_eq!(as_of_version(&reader, 3).await, rows);
    }

    /// A clean that retains from the delta commit completed during a late
    /// compaction keeps only the compaction's slice, so the delta commit's
    /// version, which reads the slice before the compaction, is refused rather
    /// than read without the rows the clean removed; one retaining from the
    /// compaction keeps that slice, so the version reads. hudi-rs writes no
    /// clean, so the test writes the clean instants and deletes the slice as
    /// `KEEP_LATEST_COMMITS` does.
    #[tokio::test]
    async fn test_a_version_whose_slice_a_clean_removed_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        // Listed from storage, a deleted file is left out of the plan.
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();
        let (compaction, slices, during) = update_during_a_compaction(&mut table).await;
        execute_compaction(&mut table, &compaction, slices)
            .await
            .unwrap();

        let latest = timeline_files(dir.path())
            .iter()
            .flat_map(|name| name.split(['_', '.']).next())
            .max()
            .unwrap()
            .to_string();
        let after = crate::timeline::instant::Instant::parse_datetime(&latest, "UTC").unwrap();
        let at = |seconds| {
            (after + chrono::TimeDelta::seconds(seconds))
                .format(INSTANT_TIME_FORMAT)
                .to_string()
        };
        let rows = vec![
            ("a".into(), "sf".into(), 2, 11),
            ("b".into(), "sf".into(), 2, 21),
        ];
        // A clean retaining from the compaction itself keeps the slice before
        // it, the newest one older than the commit it retains from.
        std::fs::write(
            dir.path()
                .join(".hoodie/timeline")
                .join(format!("{}_{}.clean", at(1), at(2))),
            crate::metadata::clean::tests::encode(&compaction),
        )
        .unwrap();
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(as_of_version(&reader, 2).await, rows);

        std::fs::write(
            dir.path()
                .join(".hoodie/timeline")
                .join(format!("{}_{}.clean", at(3), at(4))),
            crate::metadata::clean::tests::encode(&during),
        )
        .unwrap();
        let partition = dir.path().join("city=sf");
        for entry in std::fs::read_dir(&partition).unwrap() {
            let name = entry.unwrap().file_name().to_string_lossy().to_string();
            if !name.starts_with(".hoodie")
                && !name.contains(&compaction)
                && !name.contains(&during)
            {
                std::fs::remove_file(partition.join(name)).unwrap();
            }
        }

        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        match reader.read(&ReadOptions::new().with_as_of_version(2)).await {
            Err(CoreError::InvalidValue(message)) => assert!(
                message.starts_with(&format!(
                    "Cannot read as of version 2. It leaves out commit {compaction}, which \
                     was requested before it and completed no earlier than it"
                )),
                "{message}"
            ),
            Ok(batches) => panic!(
                "version 2 read {} of its 2 rows",
                batches.iter().map(RecordBatch::num_rows).sum::<usize>()
            ),
            Err(e) => panic!("{e}"),
        }
        assert_eq!(as_of_version(&reader, 3).await, rows);
    }

    /// A delta commit requested before another and completing after it takes
    /// the later version, and the earlier version, read as of its completion,
    /// does not see it.
    #[tokio::test]
    async fn test_a_version_leaves_out_a_commit_that_completed_after_it() {
        let dir = tempfile::tempdir().unwrap();
        // The unlocked delta commits write no metadata table entry, so file
        // listing must come from storage.
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
            .await
            .unwrap();
        let slice = latest_slices(&table).await.remove(0);
        let late = start_delta_commit_unlocked(&table, &slice, batch(&[("a", "sf", 3, 12)])).await;
        let early = start_delta_commit_unlocked(&table, &slice, batch(&[("b", "sf", 2, 21)])).await;
        let (late_time, early_time) = (late.instant.clone(), early.instant.clone());
        assert!(late_time < early_time);
        finish_delta_commit_unlocked(&table, early).await;
        let version_1 = vec![
            ("a".into(), "sf".into(), 1, 10),
            ("b".into(), "sf".into(), 2, 21),
        ];
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(as_of_version(&reader, 1).await, version_1);

        finish_delta_commit_unlocked(&table, late).await;
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(
            history_times(&reader).await[..2],
            [(Some(2), late_time), (Some(1), early_time)]
        );
        assert_eq!(as_of_version(&reader, 1).await, version_1);
        assert_eq!(
            as_of_version(&reader, 2).await,
            vec![
                ("a".into(), "sf".into(), 3, 12),
                ("b".into(), "sf".into(), 2, 21)
            ]
        );
    }

    #[tokio::test]
    async fn test_inline_compaction_runs_at_the_delta_commit_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(
            dir.path(),
            &[
                ("hoodie.compact.inline", "true"),
                ("hoodie.compact.inline.max.delta.commits", "2"),
            ],
        )
        .await;
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        assert!(
            completed_commits(dir.path()).is_empty(),
            "one delta commit is below the threshold"
        );
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        assert_eq!(completed_commits(dir.path()).len(), 1);
        assert!(
            latest_slices(&table)
                .await
                .iter()
                .all(|s| !s.has_log_file())
        );
        // The count restarts at the compaction.
        table.upsert([batch(&[("a", "sf", 3, 12)])]).await.unwrap();
        assert_eq!(completed_commits(dir.path()).len(), 1);
        assert_eq!(
            data_only(&snapshot(&table).await),
            vec![("a".into(), "sf".into(), 3, 12)]
        );
    }

    #[tokio::test]
    async fn test_async_compaction_runs_in_the_background() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(
            dir.path(),
            &[
                ("hoodie.datasource.compaction.async.enable", "true"),
                ("hoodie.compact.inline.max.delta.commits", "2"),
            ],
        )
        .await;
        assert_eq!(table.await_compaction().await.unwrap(), None);
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let result = table
            .await_compaction()
            .await
            .unwrap()
            .expect("a compaction was started");
        assert_eq!((result.num_file_groups, result.num_log_files), (1, 1));
        assert_eq!(completed_commits(dir.path()).len(), 1);
        assert!(
            latest_slices(&table)
                .await
                .iter()
                .all(|s| !s.has_log_file())
        );
        assert_eq!(table.await_compaction().await.unwrap(), None);
        assert_eq!(
            data_only(&snapshot(&table).await),
            vec![("a".into(), "sf".into(), 2, 11)]
        );
    }

    /// Compaction of a Lance table is refused before it schedules anything, so
    /// no pending compaction instant is left behind: the writer produces Parquet
    /// base files only, whether or not the `lance` feature is built.
    #[cfg(not(feature = "lance"))]
    #[tokio::test]
    async fn lance_compaction_is_refused_before_scheduling_without_the_lance_feature() {
        use hudi_test::{SampleTable, TableFormat};

        let path = SampleTable::V9LanceNonhivestyle.path_fresh(TableFormat::MorAvro);
        let mut table = Table::new(&path).await.unwrap();
        let err = table
            .compact()
            .await
            .expect_err("compacting Lance base files needs the feature");
        assert!(
            err.to_string()
                .contains("writing a table whose base file format is lance is not supported"),
            "{err}"
        );

        let hoodie = Path::new(&path).join(".hoodie");
        let pending: Vec<String> = [hoodie.clone(), hoodie.join("timeline")]
            .iter()
            .filter_map(|dir| std::fs::read_dir(dir).ok())
            .flatten()
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .filter(|name| name.contains(".compaction."))
            .collect();
        assert!(pending.is_empty(), "left behind: {pending:?}");
    }

    /// A handle opened on another spelling of the base path is a handle on the
    /// same table, so it waits for the compaction the first one started.
    #[tokio::test]
    async fn test_async_compaction_is_shared_by_spellings_of_the_base_path() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(
            dir.path(),
            &[
                ("hoodie.datasource.compaction.async.enable", "true"),
                ("hoodie.compact.inline.max.delta.commits", "2"),
            ],
        )
        .await;
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let mut other = Table::new(&format!("file://{}/", dir.path().display()))
            .await
            .unwrap();
        let result = other
            .await_compaction()
            .await
            .unwrap()
            .expect("the first handle's compaction");
        assert_eq!((result.num_file_groups, result.num_log_files), (1, 1));
        assert_eq!(table.await_compaction().await.unwrap(), None);
    }

    /// Stores at one URL on two endpoints or accounts are two tables, so neither
    /// gets the other's compaction. `s3a://` on one endpoint and `s3://` on
    /// another share a base path key, so only the endpoint tells them apart.
    #[test]
    fn test_store_endpoint_tells_stores_at_one_url_apart() {
        let endpoint = |url: &str, options: &[(&str, &str)]| {
            let options = options
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            store_endpoint(&url::Url::parse(url).unwrap(), &options)
        };
        let one = endpoint("s3://bucket/t", &[("aws_endpoint", "http://one:9000")]);
        let two = endpoint("s3a://bucket/t", &[("aws_endpoint", "http://two:9000")]);
        assert!(one.is_some());
        assert_ne!(one, two);
        assert_eq!(
            one,
            endpoint("s3a://bucket/t", &[("endpoint", "http://one:9000")])
        );
        assert_ne!(
            endpoint("az://container/t", &[("azure_storage_account_name", "one")]),
            endpoint("az://container/t", &[("azure_storage_account_name", "two")]),
        );
        assert_eq!(
            endpoint(
                "abfss://c@acct.dfs.core.windows.net/t",
                &[("azure_storage_account_name", "acct")]
            ),
            None
        );
        assert_eq!(
            endpoint("s3://bucket/t", &[]).as_deref(),
            Some("aws_endpoint=https://s3.us-east-1.amazonaws.com")
        );
        assert_eq!(
            endpoint(
                "s3://bucket--use1-az1--x-s3/t",
                &[("aws_s3_express", "true")]
            ),
            None
        );
        assert_eq!(
            endpoint("file:///t", &[("aws_endpoint", "http://one:9000")]),
            None
        );
    }

    /// Two tables at one URL whose stores connect to different endpoints get
    /// separate entries; building their storage makes no request.
    #[test]
    fn test_registry_key_tells_endpoints_apart() {
        let key = |base_path: &str, options: &[(&str, &str)]| {
            let options: std::collections::HashMap<String, String> = options
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            let configs = crate::config::HudiConfigs::new([(
                crate::config::table::HudiTableConfig::BasePath.as_ref(),
                base_path,
            )]);
            let storage =
                crate::storage::Storage::new(Arc::new(options), Arc::new(configs)).unwrap();
            registry_key(crate::write::lock::table_lock_key(base_path), &storage)
        };
        let one = key("s3://bucket/t", &[("aws_endpoint", "http://one:9000")]);
        assert_ne!(
            one,
            key("s3://bucket/t", &[("aws_endpoint", "http://two:9000")])
        );
        assert_ne!(one, key("s3://bucket/t", &[]));
        // Every way of naming the endpoint `one` is one entry.
        for options in [
            &[("aws_endpoint", "http://one:9000/")][..],
            &[("aws_endpoint_url", "http://one:9000")],
            &[("AWS_ENDPOINT_URL", "http://one:9000")],
            &[("aws_endpoint_url_s3", "http://one:9000")],
            &[
                ("AWS_ENDPOINT_URL_S3", "http://one:9000"),
                ("aws_endpoint", "http://two:9000"),
            ],
        ] {
            assert_eq!(one, key("s3://bucket/t", options), "{options:?}");
        }
        for options in [
            &[("AWS_ENDPOINT_URL", "http://two:9000")][..],
            &[("aws_endpoint_url_s3", "http://two:9000")],
            &[
                ("aws_endpoint_url_s3", "http://two:9000"),
                ("aws_endpoint", "http://one:9000"),
            ],
        ] {
            assert_ne!(one, key("s3://bucket/t", options), "{options:?}");
        }
        let path = "s3://bucket/t";
        let region = ("aws_region", "us-east-1");
        let endpoint = ("aws_endpoint", "https://s3.us-east-1.amazonaws.com");
        let implicit = key(path, &[region]);
        assert_eq!(implicit, key(path, &[region, endpoint]));
        assert_eq!(implicit, key(path, &[endpoint]));
        let s3a = "s3a://bucket/t";
        assert_eq!(implicit, key(s3a, &[region]));
        let gov = ("aws_region", "us-gov-west-1");
        let gov_endpoint = ("aws_endpoint", "https://s3.us-gov-west-1.amazonaws.com");
        assert_ne!(implicit, key(s3a, &[gov]));
        assert_eq!(key(s3a, &[gov]), key(path, &[gov, gov_endpoint]));
        assert_ne!(
            key(path, &[region, endpoint]),
            key(s3a, &[gov, gov_endpoint])
        );
        let west = ("AWS_DEFAULT_REGION", "us-west-2");
        let west_endpoint = ("AWS_ENDPOINT_URL_S3", "https://s3.us-west-2.amazonaws.com/");
        assert_eq!(
            key(path, &[west]),
            key(path, &[west, endpoint, west_endpoint])
        );
        assert_ne!(key(path, &[west]), key(path, &[west, endpoint]));
        assert_eq!(implicit, key(path, &[west, endpoint]));
        assert_eq!(implicit, key(path, &[west, region]));
        let virtual_hosted = ("aws_virtual_hosted_style_request", "true");
        let path_style = ("aws_virtual_hosted_style_request", "false");
        assert_eq!(implicit, key(path, &[virtual_hosted]));
        assert_eq!(implicit, key(s3a, &[path_style]));
        assert_eq!(implicit, key(path, &[path_style, endpoint]));
        assert_eq!(key(path, &[gov]), key(s3a, &[virtual_hosted, gov]));
        assert_ne!(implicit, key(path, &[virtual_hosted, endpoint]));

        let abfss = "abfss://c@acct.dfs.core.windows.net/t";
        assert_eq!(
            key(abfss, &[]),
            key(abfss, &[("azure_storage_account_name", "acct")])
        );
    }

    /// The background compaction opens the table by its configured base path. At
    /// the root of a store, the registry's key is no path that can be opened.
    #[tokio::test]
    async fn test_async_compaction_at_the_root_of_an_injected_store() {
        use object_store::local::LocalFileSystem;

        let dir = tempfile::tempdir().unwrap();
        mor_table(dir.path(), &[]).await;
        let store = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
        let mut table = TableBuilder::from_base_uri("custom:///")
            .with_hudi_options([
                ("hoodie.datasource.compaction.async.enable", "true"),
                ("hoodie.compact.inline.max.delta.commits", "2"),
            ])
            .with_object_store(Arc::new(store))
            .build()
            .await
            .unwrap();
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let result = table
            .await_compaction()
            .await
            .unwrap()
            .expect("a compaction was started");
        assert_eq!((result.num_file_groups, result.num_log_files), (1, 1));
    }

    /// Two handles over different injected stores at one URI are different
    /// tables to this process: the background compaction one starts is awaited
    /// through that handle, never handed to the other.
    #[tokio::test(flavor = "current_thread")]
    async fn test_async_compaction_is_not_shared_across_injected_stores() {
        use object_store::local::LocalFileSystem;

        let dir = tempfile::tempdir().unwrap();
        mor_table(dir.path(), &[]).await;
        let mut handles = Vec::new();
        for _ in 0..2 {
            let table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
                .with_hudi_options([
                    ("hoodie.datasource.compaction.async.enable", "true"),
                    ("hoodie.compact.inline.max.delta.commits", "2"),
                ])
                .with_object_store(Arc::new(LocalFileSystem::new()))
                .build()
                .await
                .unwrap();
            handles.push(table);
        }
        let b = handles.pop().unwrap();
        let mut a = handles.pop().unwrap();
        a.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        a.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();

        assert!(
            await_async_compaction(&b).await.unwrap().is_none(),
            "the other store's handle started no compaction"
        );
        assert!(
            await_async_compaction(&a).await.unwrap().is_some(),
            "a compaction was started"
        );
    }

    /// A finished background compaction that nobody awaited stays registered
    /// under its store's address after the store is dropped. The entry keeps
    /// the store's allocation, so no later store can take that address and be
    /// handed the dropped store's outcome.
    #[tokio::test(flavor = "current_thread")]
    async fn test_a_registered_compaction_keeps_its_store_address_from_reuse() {
        use object_store::local::LocalFileSystem;

        let dir = tempfile::tempdir().unwrap();
        mor_table(dir.path(), &[]).await;
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(LocalFileSystem::new());
        let address = Arc::as_ptr(&store) as *const ();
        let probe = Arc::downgrade(&store);
        let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_hudi_options([
                ("hoodie.datasource.compaction.async.enable", "true"),
                ("hoodie.compact.inline.max.delta.commits", "2"),
            ])
            .with_object_store(store)
            .build()
            .await
            .unwrap();
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let key = async_compaction_key(&table);
        while !async_compactions().lock().unwrap()[&key]
            .handle
            .is_finished()
        {
            tokio::task::yield_now().await;
        }
        drop(table);

        let entry = async_compactions().lock().unwrap().remove(&key).unwrap();
        assert_eq!(probe.strong_count(), 0, "the store itself is dropped");
        assert_eq!(
            entry
                ._injected_store
                .as_ref()
                .map(|store| store.as_ptr() as *const ()),
            Some(address),
            "the entry holds the store's allocation"
        );
    }

    /// A write skips its background compaction while one of the same table runs
    /// through another handle's store: the two would contend for the table, and
    /// the second would fail on the in-progress guard.
    #[tokio::test]
    async fn test_a_compaction_through_another_store_counts_as_running() {
        let base = "file:///compaction-registry-test/t";
        let key = format!("{base}#0x1");
        let pending = tokio::spawn(futures::future::pending::<Result<CompactionResult>>());
        async_compactions().lock().unwrap().insert(
            key.clone(),
            AsyncCompaction {
                handle: pending,
                _injected_store: None,
            },
        );
        let running = async_compaction_running(base);
        let other_table_running = async_compaction_running("file:///compaction-registry-test/t2");
        if let Some(entry) = async_compactions().lock().unwrap().remove(&key) {
            entry.handle.abort();
        }
        assert!(running);
        assert!(!other_table_running);
    }

    /// On the current-thread runtime the spawned compaction runs only once the
    /// test awaits it, on the test's thread, so the store counts taken around
    /// that await are the compaction's alone and the thread-local build
    /// counter sees the task's stores too.
    #[tokio::test(flavor = "current_thread")]
    async fn test_async_compaction_with_injected_store_uses_only_that_store() {
        use crate::storage::counting::CountingObjectStore;
        use crate::storage::object_stores_built;
        use object_store::local::LocalFileSystem;

        let dir = tempfile::tempdir().unwrap();
        mor_table(dir.path(), &[]).await;
        let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
        let before = object_stores_built();
        let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_hudi_options([
                ("hoodie.datasource.compaction.async.enable", "true"),
                ("hoodie.compact.inline.max.delta.commits", "2"),
            ])
            .with_object_store(store)
            .build()
            .await
            .unwrap();
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();

        let (gets, puts) = (counts.gets(), counts.puts());
        let result = await_async_compaction(&table)
            .await
            .unwrap()
            .expect("a compaction was started");
        assert_eq!((result.num_file_groups, result.num_log_files), (1, 1));
        assert!(counts.gets() > gets, "the compaction reads the log file");
        assert!(
            counts.puts() > puts,
            "the compaction writes its plan, base file and commit"
        );
        assert_eq!(completed_commits(dir.path()).len(), 1);
        assert_eq!(
            object_stores_built(),
            before,
            "a table with an injected store builds no store of its own"
        );
    }

    /// Archival down to two commits once more than four are active.
    const ARCHIVING: [(&str, &str); 2] = [
        ("hoodie.keep.min.commits", "2"),
        ("hoodie.keep.max.commits", "4"),
    ];

    /// A merge-on-read table that archives under `options` and keeps no
    /// metadata table, so plans list the files that tests rename.
    async fn archiving_mor_table(path: &Path, options: [(&str, &str); 2]) -> Table {
        let mut builder = Table::create(path.to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_metadata_table_enabled(false);
        for (key, value) in options {
            builder = builder.with_option(key, value);
        }
        builder.create().await.unwrap()
    }

    /// A handle on the table at `path` whose requests `counts` counts.
    async fn counted_table(path: &Path) -> (Table, Arc<crate::storage::counting::RequestCounts>) {
        let (store, counts) = crate::storage::counting::CountingObjectStore::new(Arc::new(
            object_store::local::LocalFileSystem::new(),
        ));
        let table = TableBuilder::from_base_uri(path.to_str().unwrap())
            .with_object_store(store)
            .build()
            .await
            .unwrap();
        (table, counts)
    }

    fn plus_millis(instant: &str, millis: i64) -> String {
        let time = chrono::NaiveDateTime::parse_from_str(instant, INSTANT_TIME_FORMAT).unwrap();
        (time + chrono::Duration::milliseconds(millis))
            .format(INSTANT_TIME_FORMAT)
            .to_string()
    }

    fn rename_files_named_for(dir: &Path, from: &str, to: &str) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                rename_files_named_for(&path, from, to);
                continue;
            }
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if name.contains(from) {
                std::fs::rename(&path, path.with_file_name(name.replace(from, to))).unwrap();
            }
        }
    }

    /// Move compaction `compaction` to request time `to`, completing at
    /// `completed`: its timeline files and base files are renamed, and the
    /// plans that compacted its slice name `to` as their base instant.
    fn move_compaction(path: &Path, compaction: &CompactionResult, to: &str, completed: &str) {
        let (requested, completion) = (
            compaction.requested_time.as_deref().unwrap(),
            compaction.completion_time.as_deref().unwrap(),
        );
        let timeline = path.join(".hoodie/timeline");
        std::fs::rename(
            timeline.join(format!("{requested}_{completion}.commit")),
            timeline.join(format!("{requested}_{completed}.commit")),
        )
        .unwrap();
        rename_files_named_for(path, requested, to);
        for name in timeline_files(path) {
            if !name.ends_with(".compaction.requested") {
                continue;
            }
            let plan_path = timeline.join(name);
            let mut plan =
                CompactionPlan::from_avro_bytes(&std::fs::read(&plan_path).unwrap()).unwrap();
            for operation in plan.operations.iter_mut().flatten() {
                if operation.base_instant_time.as_deref() == Some(requested) {
                    operation.base_instant_time = Some(to.to_string());
                }
            }
            std::fs::write(plan_path, plan.to_avro_bytes().unwrap()).unwrap();
        }
    }

    /// Make delta commit `requested` complete at `completed`.
    fn complete_delta_commit_at(path: &Path, requested: &str, completed: &str) {
        let timeline = path.join(".hoodie/timeline");
        let name = timeline_files(path)
            .into_iter()
            .find(|name| name.starts_with(&format!("{requested}_")))
            .unwrap();
        std::fs::rename(
            timeline.join(name),
            timeline.join(format!("{requested}_{completed}.deltacommit")),
        )
        .unwrap();
    }

    fn history_files(path: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(path.join(".hoodie/timeline/history"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.ends_with(".parquet"))
            .collect();
        names.sort();
        names
    }

    /// `(id, city, ts, v)` of a read of `table` as of `timestamp`.
    async fn rows_as_of(table: &Table, timestamp: &str) -> Vec<(String, String, i64, i64)> {
        data_only(&snapshot_with(table, &ReadOptions::new().with_as_of_timestamp(timestamp)).await)
    }

    /// [`rows_as_of`] in `city=sf` alone: the later write to `ny` can be
    /// requested before the instants these tests move compactions to.
    async fn sf_rows_as_of(table: &Table, timestamp: &str) -> Vec<(String, String, i64, i64)> {
        let mut rows = rows_as_of(table, timestamp).await;
        rows.retain(|row| row.1 == "sf");
        rows
    }

    fn row(id: &str, city: &str, ts: i64, v: i64) -> (String, String, i64, i64) {
        (id.to_string(), city.to_string(), ts, v)
    }

    /// A table whose delta commit D on `b` was requested before a compaction
    /// C of b's file group and completed after it, then archived while C
    /// stays active. Returns `(D, D's completion time, C)`.
    ///
    /// One writer cannot interleave the two, so C runs before D and is then
    /// moved to 2 ms after D's requested time, completing 1 ms later, with D
    /// completing 1 ms after that. Moving C renames its timeline files and
    /// base file; the commit metadata and plan inside them keep naming the old
    /// base file, which nothing that plans a read from a listing consults.
    async fn table_with_archived_delta_commit_completed_after_compaction(
        path: &Path,
    ) -> (String, String, String) {
        let mut table = archiving_mor_table(path, ARCHIVING).await;
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
            .await
            .unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let compaction = table.compact().await.unwrap();
        let delta_commit = table
            .upsert([batch(&[("b", "sf", 2, 21)])])
            .await
            .unwrap()
            .requested_time
            .unwrap();

        let moved = plus_millis(&delta_commit, 2);
        let moved_completion = plus_millis(&delta_commit, 3);
        move_compaction(path, &compaction, &moved, &moved_completion);
        let delta_commit_completion = plus_millis(&delta_commit, 4);
        complete_delta_commit_at(path, &delta_commit, &delta_commit_completion);

        // The fifth commit archives the three oldest by requested time: the
        // insert, the first upsert and D.
        let mut table = Table::new_with_options(path.to_str().unwrap(), ARCHIVING)
            .await
            .unwrap();
        table.append([batch(&[("c", "ny", 1, 30)])]).await.unwrap();
        let active = timeline_files(path);
        assert!(
            active.iter().all(|name| !name.starts_with(&delta_commit)),
            "D must be archived: {active:?}"
        );
        assert!(
            active.contains(&format!("{moved}_{moved_completion}.commit")),
            "C must stay active: {active:?}"
        );
        assert!(!path.join(".hoodie/metadata").exists());
        (delta_commit, delta_commit_completion, moved)
    }

    /// A compaction C requested before a delta commit D, completed after D was
    /// requested, and archived while D stays active: an async compaction that
    /// ran beside the writes. Returns D's requested time and C's completion.
    async fn table_with_archived_compaction_completed_after_active_delta_commit(
        path: &Path,
    ) -> (String, String) {
        let mut table = archiving_mor_table(path, ARCHIVING).await;
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
            .await
            .unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let compaction = table.compact().await.unwrap();
        let compaction_requested = compaction.requested_time.clone().unwrap();
        let delta_commit = table
            .upsert([batch(&[("b", "sf", 2, 21)])])
            .await
            .unwrap()
            .requested_time
            .unwrap();

        let compaction_completion = plus_millis(&delta_commit, 1);
        move_compaction(
            path,
            &compaction,
            &compaction_requested,
            &compaction_completion,
        );
        complete_delta_commit_at(path, &delta_commit, &plus_millis(&delta_commit, 2));

        // The fifth commit archives the three oldest by requested time: the
        // insert, the first upsert and C.
        let mut table = Table::new_with_options(path.to_str().unwrap(), ARCHIVING)
            .await
            .unwrap();
        table.append([batch(&[("c", "ny", 1, 30)])]).await.unwrap();
        let active = timeline_files(path);
        assert!(
            active
                .iter()
                .all(|name| !name.starts_with(&compaction_requested)),
            "C must be archived: {active:?}"
        );
        assert!(
            active
                .iter()
                .any(|name| name.starts_with(&format!("{delta_commit}_"))),
            "D must stay active: {active:?}"
        );
        (delta_commit, compaction_completion)
    }

    /// A poll whose window an archived compaction completed in reads the rows
    /// the window's commits wrote: the compaction adds none.
    #[tokio::test]
    async fn test_window_an_archived_compaction_completed_in_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let (delta_commit, compaction_completion) =
            table_with_archived_compaction_completed_after_active_delta_commit(dir.path()).await;
        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(
            table.timeline.earliest_active_instant.as_deref(),
            Some(delta_commit.as_str())
        );
        // From the boundary: the window holds C's completion.
        assert!(compaction_completion > delta_commit);
        let incremental = snapshot_with(
            &table,
            &ReadOptions::new()
                .with_query_type(QueryType::Incremental)
                .with_start_timestamp(&delta_commit),
        )
        .await;
        // The rows written by commits requested from D on, as a snapshot shows
        // them.
        let snapshot = snapshot(&table).await;
        let changed: Vec<_> = snapshot
            .iter()
            .filter(|row| row.4 >= delta_commit)
            .cloned()
            .collect();
        assert_eq!(
            data_only(&changed),
            vec![row("b", "sf", 2, 21), row("c", "ny", 1, 30)]
        );
        assert_eq!(data_only(&incremental), data_only(&changed));
    }

    /// The log of an archived delta commit that completed after a compaction
    /// of its file group belongs to the compaction's slice, so reads return
    /// its rows from then on. The compaction's plan, which does not list it,
    /// says so without reading the LSM history.
    #[tokio::test]
    async fn test_log_of_archived_delta_commit_completed_after_compaction_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let (delta_commit, delta_commit_completion, compaction) =
            table_with_archived_delta_commit_completed_after_compaction(dir.path()).await;

        let (table, counts) = counted_table(dir.path()).await;
        let expected = vec![
            row("a", "sf", 2, 11),
            row("b", "sf", 2, 21),
            row("c", "ny", 1, 30),
        ];
        assert_eq!(data_only(&snapshot(&table).await), expected);

        let slices = latest_slices(&table).await;
        let sf = slices
            .iter()
            .find(|slice| slice.partition_path == "city=sf")
            .unwrap();
        assert_eq!(sf.base_instant_time(), compaction);
        assert_eq!(
            sf.log_files
                .iter()
                .map(|log_file| log_file.delta_commit_time.as_str())
                .collect::<Vec<_>>(),
            vec![delta_commit.as_str()],
            "D's log joins the slice its completion time falls in"
        );
        let mut streamed: Vec<FileSlice> = futures::TryStreamExt::try_collect(
            table
                .get_file_slices_stream(&ReadOptions::new())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        streamed.sort_by(|a, b| a.file_id().cmp(b.file_id()));
        let placement = |slices: &[FileSlice]| -> Vec<(String, String, Vec<String>)> {
            slices
                .iter()
                .map(|slice| {
                    (
                        slice.file_id().to_string(),
                        slice.base_instant_time().to_string(),
                        slice
                            .log_files
                            .iter()
                            .map(|log_file| log_file.file_name())
                            .collect(),
                    )
                })
                .collect()
        };
        assert_eq!(
            placement(&streamed),
            placement(&slices),
            "the streamed slices place D's log as the listed ones do"
        );

        let latest = table.timeline.get_latest_commit_time().unwrap();
        assert_eq!(rows_as_of(&table, &latest).await, expected);
        // Before C, D's update is not visible; from C on, it is, though D
        // completed later: time travel bounds requested times.
        assert_eq!(
            sf_rows_as_of(&table, &plus_millis(&delta_commit, 1)).await,
            vec![row("a", "sf", 2, 11), row("b", "sf", 1, 20)]
        );
        assert_eq!(
            sf_rows_as_of(&table, &plus_millis(&delta_commit, 3)).await,
            vec![row("a", "sf", 2, 11), row("b", "sf", 2, 21)]
        );
        assert_eq!(counts.requests_to("history/_version_"), (0, 0));
        // An incremental window checks whether an archived instant, such as D,
        // completed inside it, so it reads the history. D completed at the start.
        let incremental = snapshot_with(
            &table,
            &ReadOptions::new()
                .with_query_type(QueryType::Incremental)
                .with_start_timestamp(&delta_commit_completion),
        )
        .await;
        assert_eq!(data_only(&incremental), expected[2..].to_vec());
        // A window D completed in would miss its update, though it starts
        // inside the active timeline.
        let before_d = plus_millis(&delta_commit_completion, -1);
        assert!(before_d.as_str() >= table.timeline.earliest_active_instant.as_deref().unwrap());
        let err = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(&before_d),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CoreError::Unsupported(message) if message.contains(&delta_commit)),
            "{err}"
        );
        assert_eq!(
            counts.requests_to(&format!("{compaction}.compaction.requested")),
            (0, 1),
            "C's plan is read once per handle"
        );
    }

    /// Compaction plans from the slice the log of an archived delta commit
    /// belongs to, so it folds D's update into the new base file.
    #[tokio::test]
    async fn test_compact_folds_the_log_of_an_archived_delta_commit() {
        let dir = tempfile::tempdir().unwrap();
        let (delta_commit, _, _) =
            table_with_archived_delta_commit_completed_after_compaction(dir.path()).await;
        let mut table = Table::new_with_options(dir.path().to_str().unwrap(), ARCHIVING)
            .await
            .unwrap();
        let result = table.compact().await.unwrap();
        let instant = result
            .requested_time
            .expect("D's log is in the latest slice");
        assert_eq!(result.num_log_files, 1);
        let b = snapshot(&table)
            .await
            .into_iter()
            .find(|r| r.0 == "b")
            .unwrap();
        assert_eq!((b.2, b.3, b.4.as_str()), (2, 21, delta_commit.as_str()));
        assert!(b.5.ends_with(&format!("_{instant}.parquet")), "{}", b.5);
        let sf = latest_slices(&table)
            .await
            .into_iter()
            .find(|slice| slice.partition_path == "city=sf")
            .unwrap();
        assert_eq!(sf.base_instant_time(), instant);
        assert!(sf.log_files.is_empty(), "{:?}", sf.log_files);
    }

    /// [`table_with_archived_delta_commit_completed_after_compaction`] with
    /// the compaction C archived too. Returns `(D, C)`.
    async fn table_with_archived_compaction(path: &Path) -> (String, String) {
        let (delta_commit, _, compaction) =
            table_with_archived_delta_commit_completed_after_compaction(path).await;
        let mut table = Table::new_with_options(path.to_str().unwrap(), ARCHIVING)
            .await
            .unwrap();
        for (id, v) in [("d", 40), ("e", 50), ("f", 60)] {
            table.append([batch(&[(id, "ny", 1, v)])]).await.unwrap();
        }
        assert!(
            timeline_files(path)
                .iter()
                .all(|name| !name.starts_with(&compaction)),
            "C must be archived"
        );
        (delta_commit, compaction)
    }

    /// The rows of [`table_with_archived_compaction`], with D's update to `b`
    /// read or not.
    fn rows_with_archived_compaction(d_read: bool) -> Vec<(String, String, i64, i64)> {
        vec![
            row("a", "sf", 2, 11),
            if d_read {
                row("b", "sf", 2, 21)
            } else {
                row("b", "sf", 1, 20)
            },
            row("c", "ny", 1, 30),
            row("d", "ny", 1, 40),
            row("e", "ny", 1, 50),
            row("f", "ny", 1, 60),
        ]
    }

    /// Once the compaction is archived too, its plan is gone and the
    /// completion time comes from the LSM history: one read of `_version_`, of
    /// the manifest and of the two time columns of the history file holding
    /// D, for every read of the handle.
    #[tokio::test]
    async fn test_log_of_archived_delta_commit_is_placed_from_history_once_compaction_is_archived()
    {
        let dir = tempfile::tempdir().unwrap();
        let (delta_commit, _) = table_with_archived_compaction(dir.path()).await;

        let (table, counts) = counted_table(dir.path()).await;
        let expected = rows_with_archived_compaction(true);
        assert_eq!(data_only(&snapshot(&table).await), expected);
        let sf = latest_slices(&table)
            .await
            .into_iter()
            .find(|slice| slice.partition_path == "city=sf")
            .unwrap();
        assert_eq!(
            sf.log_files
                .iter()
                .map(|log_file| log_file.delta_commit_time.clone())
                .collect::<Vec<_>>(),
            vec![delta_commit.clone()]
        );

        assert_eq!(counts.requests_to("history/_version_"), (0, 1));
        assert_eq!(counts.requests_to("history/manifest_2"), (0, 1));
        for file in history_files(dir.path()) {
            let mut range = file.splitn(3, '_');
            let (min, max) = (range.next().unwrap(), range.next().unwrap());
            let holds_d = (min..=max).contains(&delta_commit.as_str());
            assert_eq!(
                counts.requests_to(&file),
                (0, if holds_d { 2 } else { 0 }),
                "{file}: footer and columns of the file holding D only"
            );
        }
    }

    /// A history whose `_version_` a Java archiver has removed to publish the
    /// next one is read from the latest manifest listed, as Java's
    /// `LSMTimeline.latestSnapshotVersion` reads it, so D's completion time
    /// still places its log. With no manifest either, D is not found and its
    /// log stays where its requested time put it.
    #[tokio::test]
    async fn test_history_without_version_file_is_read_from_the_latest_manifest() {
        let dir = tempfile::tempdir().unwrap();
        table_with_archived_compaction(dir.path()).await;
        let history = dir.path().join(".hoodie/timeline/history");
        let latest = std::fs::read_to_string(history.join("_version_")).unwrap();
        std::fs::remove_file(history.join("_version_")).unwrap();
        // Only the latest manifest names D's history file.
        for version in 1..latest.trim().parse::<i64>().unwrap() {
            std::fs::write(
                history.join(format!("manifest_{version}")),
                r#"{"files":[]}"#,
            )
            .unwrap();
        }
        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(
            data_only(&snapshot(&table).await),
            rows_with_archived_compaction(true)
        );

        for entry in std::fs::read_dir(&history).unwrap() {
            let name = entry.unwrap().file_name().to_string_lossy().to_string();
            if name.starts_with("manifest_") {
                std::fs::remove_file(history.join(name)).unwrap();
            }
        }
        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(
            data_only(&snapshot(&table).await),
            rows_with_archived_compaction(false)
        );
    }

    /// A table under commit-time ordering whose `a` is updated to 11 by an
    /// upsert U1, compacted by C1, updated to 12 by U2 and compacted by C2;
    /// U1 is archived and C1 stays active. Returns `(U2, C1, C2)`.
    async fn table_compacted_twice(path: &Path, metadata_table: bool) -> (String, String, String) {
        let mut table = Table::create(path.to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_metadata_table_enabled(metadata_table)
            .with_option("hoodie.record.merge.mode", "COMMIT_TIME_ORDERING")
            .with_option("hoodie.keep.min.commits", "4")
            .with_option("hoodie.keep.max.commits", "5")
            .with_option("hoodie.metadata.compact.max.delta.commits", "1")
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
            .await
            .unwrap();
        let upsert = table.upsert([batch(&[("a", "sf", 3, 11)])]).await.unwrap();
        let first = table.compact().await.unwrap().requested_time.unwrap();
        let second_upsert = table
            .upsert([batch(&[("a", "sf", 2, 12)])])
            .await
            .unwrap()
            .requested_time
            .unwrap();
        let second = table.compact().await.unwrap().requested_time.unwrap();
        table.append([batch(&[("c", "ny", 1, 30)])]).await.unwrap();
        let active = timeline_files(path);
        assert!(
            active
                .iter()
                .all(|name| !name.starts_with(upsert.requested_time.as_deref().unwrap())),
            "the first upsert must be archived: {active:?}"
        );
        assert!(active.iter().any(|name| name.starts_with(&first)));
        (second_upsert, first, second)
    }

    /// The archived log of a compacted file group, listed by the first
    /// compaction after it, stays in the slice before it: one read of that
    /// plan per handle, none of a later compaction's, and none of the LSM
    /// history, with the metadata table listing the files or not. Merging by
    /// commit time, the log re-applied in a later slice would bring back its
    /// older value.
    #[tokio::test]
    async fn test_archived_logs_listed_by_a_compaction_plan_read_no_history() {
        for metadata_table in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (_, first, second) = table_compacted_twice(dir.path(), metadata_table).await;

            let (table, counts) = counted_table(dir.path()).await;
            for _ in 0..2 {
                assert_eq!(
                    data_only(&snapshot(&table).await),
                    vec![
                        row("a", "sf", 2, 12),
                        row("b", "sf", 1, 20),
                        row("c", "ny", 1, 30)
                    ],
                    "metadata table: {metadata_table}"
                );
            }
            let sf = latest_slices(&table)
                .await
                .into_iter()
                .find(|slice| slice.partition_path == "city=sf")
                .unwrap();
            assert_eq!(sf.base_instant_time(), second);
            assert!(sf.log_files.is_empty(), "{:?}", sf.log_files);
            assert_eq!(counts.requests_to("history/_version_"), (0, 0));
            assert_eq!(
                counts.requests_to(&format!("{first}.compaction.requested")),
                (0, 1),
                "metadata table: {metadata_table}"
            );
            assert_eq!(
                counts.requests_to(&format!("{second}.compaction.requested")),
                (0, 0)
            );
        }
    }

    /// With the slice C1 wrote gone, as a cleaner retaining a savepointed
    /// older slice leaves it, C2's plan compacted a slice that is not listed
    /// and says nothing of the archived U1's log: the history keeps it before
    /// C1, so U1's older value does not return over C2's base.
    #[tokio::test]
    async fn test_plan_of_a_compaction_after_a_missing_slice_does_not_place_logs() {
        let dir = tempfile::tempdir().unwrap();
        let (second_upsert, first, second) = table_compacted_twice(dir.path(), false).await;
        let sf = dir.path().join("city=sf");
        for entry in std::fs::read_dir(&sf).unwrap() {
            let name = entry.unwrap().file_name().to_string_lossy().to_string();
            if name.ends_with(&format!("_{first}.parquet")) || name.contains(&second_upsert) {
                std::fs::remove_file(sf.join(name)).unwrap();
            }
        }

        let (table, counts) = counted_table(dir.path()).await;
        assert_eq!(
            data_only(&snapshot(&table).await),
            vec![
                row("a", "sf", 2, 12),
                row("b", "sf", 1, 20),
                row("c", "ny", 1, 30)
            ]
        );
        let sf = latest_slices(&table)
            .await
            .into_iter()
            .find(|slice| slice.partition_path == "city=sf")
            .unwrap();
        assert_eq!(sf.base_instant_time(), second);
        assert!(sf.log_files.is_empty(), "{:?}", sf.log_files);
        assert_eq!(counts.requests_to("history/_version_"), (0, 1));
    }

    /// A delta commit requested before compaction C1 and completed before C2
    /// is in neither C1's plan nor C2's base slice: C2's plan lists it, so it
    /// belongs to C1's slice.
    #[tokio::test]
    async fn test_log_of_archived_delta_commit_between_two_compactions_joins_the_first() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let options = [
            ("hoodie.keep.min.commits", "3"),
            ("hoodie.keep.max.commits", "5"),
        ];
        let mut table = archiving_mor_table(path, options).await;
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
            .await
            .unwrap();
        table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
        let first = table.compact().await.unwrap();
        let delta_commit = table
            .upsert([batch(&[("b", "sf", 2, 21)])])
            .await
            .unwrap()
            .requested_time
            .unwrap();
        let second = table.compact().await.unwrap();
        // C2 moves first: its real time is later than D's and could equal one
        // of the times the others move to.
        let (c1, c2) = (plus_millis(&delta_commit, 2), plus_millis(&delta_commit, 6));
        move_compaction(path, &second, &c2, &plus_millis(&delta_commit, 7));
        complete_delta_commit_at(path, &delta_commit, &plus_millis(&delta_commit, 4));
        move_compaction(path, &first, &c1, &plus_millis(&delta_commit, 3));

        // The sixth commit archives the insert, the first upsert and D.
        let mut table = Table::new_with_options(path.to_str().unwrap(), options)
            .await
            .unwrap();
        table.append([batch(&[("c", "ny", 1, 30)])]).await.unwrap();
        let active = timeline_files(path);
        assert!(active.iter().all(|name| !name.starts_with(&delta_commit)));
        assert!(active.iter().any(|name| name.starts_with(&c1)));

        let (table, counts) = counted_table(path).await;
        let sf_as_of = |slices: Vec<FileSlice>| {
            slices
                .into_iter()
                .find(|slice| slice.partition_path == "city=sf")
                .unwrap()
        };
        let at_c1 = sf_as_of(
            table
                .get_file_slices(
                    &ReadOptions::new().with_as_of_timestamp(plus_millis(&delta_commit, 3)),
                )
                .await
                .unwrap(),
        );
        assert_eq!(at_c1.base_instant_time(), c1);
        assert_eq!(
            at_c1
                .log_files
                .iter()
                .map(|log_file| log_file.delta_commit_time.clone())
                .collect::<Vec<_>>(),
            vec![delta_commit.clone()]
        );
        let latest = sf_as_of(latest_slices(&table).await);
        assert_eq!(latest.base_instant_time(), c2);
        assert!(latest.log_files.is_empty());
        assert_eq!(
            sf_rows_as_of(&table, &plus_millis(&delta_commit, 3)).await,
            vec![row("a", "sf", 2, 11), row("b", "sf", 2, 21)]
        );
        assert_eq!(counts.requests_to("history/_version_"), (0, 0));
        for compaction in [&c1, &c2] {
            assert_eq!(
                counts.requests_to(&format!("{compaction}.compaction.requested")),
                (0, 1)
            );
        }
    }

    /// A compaction plan that archival removes after the handle listed it
    /// leaves the LSM history to decide, and is not remembered as missing.
    #[tokio::test]
    async fn test_plan_removed_after_listing_falls_back_to_history() {
        let dir = tempfile::tempdir().unwrap();
        let (delta_commit, _, compaction) =
            table_with_archived_delta_commit_completed_after_compaction(dir.path()).await;
        let plan_name = format!("{compaction}.compaction.requested");
        let plan_path = dir.path().join(".hoodie/timeline").join(&plan_name);
        let suffix = plan_name.clone();
        let removing = crate::storage::fault::BeforeRequestStore::before_get(
            Arc::new(object_store::local::LocalFileSystem::new()),
            move |path| path.as_ref().ends_with(&suffix),
            Box::pin(async move { std::fs::remove_file(plan_path).unwrap() }),
        );
        let (store, counts) = crate::storage::counting::CountingObjectStore::new(removing);
        let table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_object_store(store)
            .build()
            .await
            .unwrap();
        for _ in 0..2 {
            assert_eq!(
                data_only(&snapshot(&table).await),
                vec![
                    row("a", "sf", 2, 11),
                    row("b", "sf", 2, 21),
                    row("c", "ny", 1, 30)
                ]
            );
        }
        let sf = latest_slices(&table)
            .await
            .into_iter()
            .find(|slice| slice.partition_path == "city=sf")
            .unwrap();
        assert_eq!(
            sf.log_files
                .iter()
                .map(|log_file| log_file.delta_commit_time.clone())
                .collect::<Vec<_>>(),
            vec![delta_commit]
        );
        assert_eq!(counts.requests_to("history/_version_"), (0, 1));
        assert_eq!(
            counts.requests_to(&plan_name),
            (0, 3),
            "asked again each plan"
        );
    }

    /// Archived delta commits whose file group starts no slice after them land
    /// in the same slice by requested time, so a read leaves the LSM history
    /// unread.
    #[tokio::test]
    async fn test_archived_logs_without_a_later_slice_read_no_history() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = archiving_mor_table(dir.path(), ARCHIVING).await;
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
            .await
            .unwrap();
        for v in 11..15 {
            table.upsert([batch(&[("a", "sf", v, v)])]).await.unwrap();
        }
        assert!(
            dir.path()
                .join(".hoodie/timeline/history/_version_")
                .exists(),
            "archival must have run"
        );

        let (table, counts) = counted_table(dir.path()).await;
        assert_eq!(
            data_only(&snapshot(&table).await),
            vec![row("a", "sf", 14, 14), row("b", "sf", 1, 20)]
        );
        assert_eq!(counts.requests_to("history/_version_"), (0, 0));
    }
}
