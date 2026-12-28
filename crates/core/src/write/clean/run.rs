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
//! Scheduling, running and completing a clean in the steps of Java's table
//! service client (`scheduleCleaning`, `CleanActionExecutor`).
//!
//! [`schedule_clean`] plans outside the table lock, as Java does, then mints
//! the instant and stores the plan as `{t}.clean.requested` under it.
//! [`run_clean`] claims a pending clean, whichever engine scheduled it, moves
//! it to inflight unless it is already, deletes the plan's files and
//! partitions outside the lock, and completes it under the lock with the
//! metadata table update and `{t}_{c}.clean`. A clean is idempotent: one a
//! crash left pending runs again from its plan, never rolled back, and a file
//! already gone counts as deleted.

use std::collections::{BTreeMap, HashMap, HashSet};

use futures::StreamExt;

use crate::Result;
use crate::error::CoreError;
use crate::metadata::clean::{
    CleanMetadata, CleanerPlan, HoodieCleanMetadata, HoodieCleanPartitionMetadata,
};
use crate::table::Table;
use crate::table::partition::is_table_partitioned;
use crate::timeline::instant::Action;
use crate::write::append::timeline_dir;
use crate::write::clean::CleanConfig;
use crate::write::metadata::LogPut;

/// Result of a clean.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CleanResult {
    /// Requested time of the latest clean completed, or `None` when none was.
    pub requested_time: Option<String>,
    /// Its completion time; `None` when no clean was completed.
    pub completion_time: Option<String>,
    /// Files it deleted, counting those already gone.
    pub num_files_deleted: usize,
    /// Partitions it deleted.
    pub num_partitions_deleted: usize,
    /// Its earliest commit to retain, if its plan had one.
    pub earliest_commit_to_retain: Option<String>,
}

/// [`Table::schedule_clean`](crate::table::Table::schedule_clean).
pub(crate) async fn schedule_clean(table: &mut Table) -> Result<Option<String>> {
    table.reload_timeline_for_clean().await?;
    let scheduled = schedule(table).await?;
    // Nothing runs the plan yet, and a live heartbeat would hold off the run
    // that takes it up.
    if let Some(instant) = &scheduled {
        table.heartbeats.stop(instant).await;
    }
    Ok(scheduled)
}

/// [`Table::run_clean`](crate::table::Table::run_clean).
pub(crate) async fn run_clean(table: &mut Table, instant: &str) -> Result<CleanResult> {
    table.reload_timeline_for_clean().await?;
    run_pending(table, instant, Claim::Pending, false)
        .await?
        .ok_or_else(|| CoreError::Write(format!("clean {instant} was not run")))
}

/// [`Table::clean`](crate::table::Table::clean), as Java's
/// `BaseHoodieTableServiceClient.clean`: schedule a clean when none is
/// pending (or always, with `hoodie.clean.multiple.enabled`), then run every
/// pending clean oldest first, as `CleanActionExecutor.execute` does. A
/// pending clean another runner holds, or whose plan this build cannot run,
/// is left pending, and one another runner completed while this one ran it
/// is left to that runner, as Java's `checkIfOtherWriterCommitted` does.
pub(crate) async fn clean_table(table: &mut Table) -> Result<CleanResult> {
    table.reload_timeline_for_clean().await?;
    let config = CleanConfig::from_configs(&table.hudi_configs)?;
    let pending = crate::write::rollback::pending_table_services(table, &Action::Clean).await?;
    let scheduled = if config.allow_multiple || pending.is_empty() {
        schedule(table).await?
    } else {
        None
    };
    let mut result = CleanResult::default();
    for (instant, _) in pending {
        if let Some(ran) = run_pending(table, &instant, Claim::Pending, true).await? {
            result = ran;
        }
    }
    if let Some(instant) = scheduled
        && let Some(ran) = run_pending(table, &instant, Claim::Scheduled, true).await?
    {
        result = ran;
    }
    Ok(result)
}

/// Java `scheduleCleaning`: when the trigger is met, plan from the timeline
/// listed now, outside the table lock, and store a plan that deletes
/// something (or an empty one, see [`CleanConfig::empty_clean_interval_hours`])
/// at an instant minted under the lock. Planning needs no lock: a commit
/// completing after it only adds newer slices, which the plan never names,
/// and leaves the slices it names superseded. `None`, with nothing stored,
/// when nothing is due.
async fn schedule(table: &mut Table) -> Result<Option<String>> {
    let config = CleanConfig::from_configs(&table.hudi_configs)?;
    if table.timeline.completed_commits.is_empty() || !trigger_met(table, &config).await? {
        return Ok(None);
    }
    let now = chrono::Utc::now().timestamp_millis();
    let input = crate::write::clean::clean_plan_input(table, now).await?;
    let mut plan = crate::write::clean::plan_clean(&input)?;
    if !plan.has_work() && !empty_clean_due(table, &config, &mut plan, now).await? {
        return Ok(None);
    }
    // Refused before the instant is stored, or the plan would stay pending.
    planned_clean(table, &plan)?;
    let schedule = crate::write::table_service::lock_for_schedule(table).await?;
    let instant = schedule.new_instant_time(table).await;
    schedule
        .request(table, &instant, Action::Clean, plan.to_avro_bytes()?)
        .await?;
    Ok(Some(instant))
}

/// The latest completed clean's metadata, `None` without one or for an
/// empty clean file.
async fn latest_clean_metadata(table: &Table) -> Result<Option<CleanMetadata>> {
    let Some(clean) = table.timeline.listed.latest_clean.as_ref() else {
        return Ok(None);
    };
    let bytes = table.timeline.load_instant_bytes(clean).await?;
    if bytes.is_empty() {
        return Ok(None);
    }
    CleanMetadata::from_avro_bytes(&bytes).map(Some)
}

/// Java `CleanPlanActionExecutor.needsCleaning` under `NUM_COMMITS`: the
/// commits completed after the latest clean's last completed commit, or all
/// of them without a clean, reach `hoodie.clean.trigger.max.commits`.
async fn trigger_met(table: &Table, config: &CleanConfig) -> Result<bool> {
    let after = latest_clean_metadata(table).await?.map(|clean| {
        clean
            .last_completed_commit_timestamp()
            .unwrap_or_default()
            .to_string()
    });
    let commits = table
        .timeline
        .completed_commits
        .iter()
        .filter(|instant| {
            after
                .as_deref()
                .is_none_or(|after| instant.requested_time.as_str() > after)
        })
        .count();
    Ok(commits as u64 >= config.trigger_max_commits)
}

/// Java `CleanPlanActionExecutor.requestClean`'s empty clean: with an
/// incremental scan and an earliest commit to retain, a plan that deletes
/// nothing is scheduled once `hoodie.write.empty.clean.interval.hours` passed
/// since the latest clean, with its earliest commit to retain kept from going
/// back past the latest clean's.
async fn empty_clean_due(
    table: &Table,
    config: &CleanConfig,
    plan: &mut CleanerPlan,
    now_millis: i64,
) -> Result<bool> {
    if !config.incremental || config.empty_clean_interval_hours <= 0 {
        return Ok(false);
    }
    let Some(earliest) = plan.earliest_instant_to_retain.as_mut() else {
        return Ok(false);
    };
    let Some(latest) = table.timeline.listed.latest_clean.as_ref() else {
        return Ok(true);
    };
    let timezone = crate::write::metadata::timeline_timezone(&table.hudi_configs);
    let latest_millis =
        crate::write::metadata::instant_to_epoch_millis_in(&latest.requested_time, &timezone)?;
    if now_millis - latest_millis <= config.empty_clean_interval_hours * 3_600_000 {
        return Ok(false);
    }
    if let Some(previous) = latest_clean_metadata(table)
        .await?
        .and_then(|clean| clean.earliest_commit_to_retain().map(str::to_string))
        && !earliest.timestamp.is_empty()
        && earliest.timestamp < previous
    {
        earliest.timestamp = previous;
    }
    Ok(true)
}

/// One file of a plan.
struct PlannedDelete {
    partition: String,
    /// Its path relative to the table base.
    relative: String,
    /// Its file name, which the clean metadata records.
    name: String,
}

/// What a plan deletes: its files, and on a partitioned table its
/// partitions, each as the plan names it and as a path relative to the base.
struct PlannedClean {
    files: Vec<PlannedDelete>,
    partitions: Vec<(String, String)>,
}

/// The files and partitions of `plan`, refused before anything of it changes
/// when it deletes a bootstrap source file, which lives outside the table,
/// names a path outside the table or under `.hoodie`, or names a partition
/// that resolves to the table base itself, whose deletion would delete the
/// table.
fn planned_clean(table: &Table, plan: &CleanerPlan) -> Result<PlannedClean> {
    let base = table.base_url();
    let mut files = Vec::new();
    for (partition, planned) in plan.file_paths_to_be_deleted_per_partition.iter().flatten() {
        for file in planned {
            let path = file.file_path.as_deref().ok_or_else(|| {
                CoreError::InvalidValue(format!(
                    "the clean plan names a file without a path in partition '{partition}'"
                ))
            })?;
            if file.is_bootstrap_base_file == Some(true) {
                return Err(CoreError::Unsupported(format!(
                    "the clean plan deletes bootstrap source file '{path}', which is not yet \
                     supported"
                )));
            }
            let relative = crate::write::rollback::relative_to_base(&base, path)
                .map_err(|e| CoreError::InvalidValue(e.to_string()))
                .and_then(|relative| safe_relative(&base, &relative))
                .map_err(|e| {
                    CoreError::InvalidValue(format!("the clean plan deletes '{path}': {e}"))
                })?;
            let name = relative.rsplit('/').next().unwrap_or(&relative).to_string();
            files.push(PlannedDelete {
                partition: partition.clone(),
                relative,
                name,
            });
        }
    }
    // Java deletes partitions only on a partitioned table, so a plan of a
    // table without partitions may name its one partition, the base.
    let partitions = if is_table_partitioned(&table.hudi_configs)? {
        plan.partitions_to_be_deleted
            .iter()
            .flatten()
            .map(|partition| {
                let dir = safe_relative(&base, partition).map_err(|e| {
                    CoreError::InvalidValue(format!(
                        "the clean plan deletes partition '{partition}': {e}"
                    ))
                })?;
                Ok((partition.clone(), dir))
            })
            .collect::<Result<_>>()?
    } else {
        Vec::new()
    };
    Ok(PlannedClean { files, partitions })
}

/// `relative`, a path a plan names under the base, normalized, refused unless
/// it names something strictly under the base and outside `.hoodie`. Storage
/// paths skip empty, `.` and `..` segments and the URL parser strips tab and
/// newline characters, so a name such as `.`, `"\t"` or `".\t."` would
/// otherwise resolve to the base or above it, whose deletion deletes the
/// table or more. As in Java's table listing, table metadata is the
/// `.hoodie` segment, not other names that start with it, but a segment a
/// file system may take for it counts too: it is compared upper-cased in
/// full, without trailing dots and spaces and without the code points HFS+
/// ignores. On a Win32 file path only, an 8.3 short name `.hoodie` may get,
/// such as `HOODIE~1` or `HO1A2B~1`, counts as well; `HOME~2` does not.
fn safe_relative(base: &url::Url, relative: &str) -> Result<String> {
    safe_relative_for(base, relative, cfg!(windows) && base.scheme() == "file")
}

/// [`safe_relative`], with `windows_paths` when the path resolves to a Win32
/// file path, which also takes `\` as a separator and `:` as a stream name,
/// and drops trailing dots and spaces from a segment, so a segment of only
/// those is empty. Elsewhere those are literal names: Java leaves dots,
/// spaces and `:` in a partition value unescaped unless
/// `hoodie.datasource.write.partitionpath.urlencode` is on (off by default;
/// it never escapes dots or spaces), so a table Java wrote may hold them. A
/// segment that a file system may take for `.hoodie` is refused on every
/// scheme.
pub(super) fn safe_relative_for(
    base: &url::Url,
    relative: &str,
    windows_paths: bool,
) -> Result<String> {
    let refused = |why: &str| Err(CoreError::InvalidValue(why.to_string()));
    if relative.chars().any(char::is_control) {
        return refused("it holds a control character");
    }
    if windows_paths && relative.contains('\\') {
        return refused("it holds a backslash, a separator in a Windows path");
    }
    // `name::$INDEX_ALLOCATION` opens the directory `name` on NTFS.
    if windows_paths && relative.contains(':') {
        return refused("it holds a colon, which names a stream in a Windows path");
    }
    let segments: Vec<&str> = relative
        .split('/')
        .filter(|segment| !segment.is_empty() && *segment != ".")
        .collect();
    if segments.is_empty() {
        return refused("it is the table base path");
    }
    if segments.contains(&"..") {
        return refused("it is not under the table base path");
    }
    let is_metadata = |segment: &str| {
        // Some file systems drop these when they compare names: HFS+ ignores
        // the code points, and FAT, exFAT and Azure drop trailing dots (Win32
        // spaces too). Short names are refused only on Win32 file paths,
        // where NTFS and FAT keep them; elsewhere a raw partition value may
        // look like one.
        let segment: String = segment
            .chars()
            .filter(|c| !is_ignored_in_names(*c))
            .collect();
        // An up-case table may map a non-ASCII letter, such as U+0131, to
        // an ASCII one, so the name is compared upper-cased in full too.
        let segment = segment.trim_end_matches(['.', ' ']).to_uppercase();
        segment == HOODIE_DIR.to_uppercase() || (windows_paths && is_hoodie_short_name(&segment))
    };
    if windows_paths
        && segments
            .iter()
            .any(|segment| segment.trim_end_matches(['.', ' ']).is_empty())
    {
        return refused("a segment of it is empty in a Windows path");
    }
    if segments.iter().any(|segment| is_metadata(segment)) {
        return refused("it is table metadata");
    }
    let normalized = segments.join("/");
    // The checks above as storage resolves the path: a strict descendant of
    // the base, outside `.hoodie`.
    let resolved = crate::storage::util::join_url_segments(base, &[&normalized])?;
    let base_path = base.path().trim_end_matches('/');
    let under_base = resolved
        .path()
        .strip_prefix(base_path)
        .and_then(|rest| rest.strip_prefix('/'))
        .filter(|rest| !rest.is_empty());
    match under_base {
        Some(rest) if !rest.split('/').any(is_metadata) => Ok(normalized),
        Some(_) => refused("it resolves to table metadata"),
        None => refused("it does not resolve to a path under the table base path"),
    }
}

/// The table metadata directory under the base.
const HOODIE_DIR: &str = ".hoodie";

/// Whether `upper`, an upper-cased segment, may be an 8.3 short name of
/// `.hoodie` on the NTFS and FAT file systems of a Win32 file path.
fn is_hoodie_short_name(upper: &str) -> bool {
    // The stems `.hoodie` gets: `HOODIE` cut to make room for the number
    // (`HOODIE~1`, `HOODI~10`), or `HO` and four hex digits once hashed, cut the
    // same way when the number has more digits (`HO1A2~10`).
    upper.split_once('~').is_some_and(|(stem, number)| {
        let truncated = (2..=6).contains(&stem.len()) && "HOODIE".starts_with(stem);
        let hashed = (3..=6).contains(&stem.len())
            && stem.starts_with("HO")
            && stem[2..].chars().all(|c| c.is_ascii_hexdigit());
        (truncated || hashed) && !number.is_empty() && number.chars().all(|c| c.is_ascii_digit())
    })
}

/// The code points HFS+ ignores when it compares names.
fn is_ignored_in_names(c: char) -> bool {
    matches!(
        c,
        '\u{200C}'..='\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{206A}'..='\u{206F}' | '\u{FEFF}'
    )
}

/// How a run comes to hold its clean instant.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Claim {
    /// This handle just scheduled it and holds its heartbeat since.
    Scheduled,
    /// It was pending when listed, so it is claimed under the table lock.
    Pending,
}

/// Java `runPendingClean`: claim the clean and run its plan. With
/// `skip_unrunnable`, a clean another runner holds, one no longer pending,
/// and a plan this build cannot run are logged and give `None`; without, they
/// fail the call.
pub(super) async fn run_pending(
    table: &mut Table,
    instant: &str,
    claim: Claim,
    skip_unrunnable: bool,
) -> Result<Option<CleanResult>> {
    let started_here = match claim {
        Claim::Scheduled => true,
        Claim::Pending => {
            match crate::write::rollback::claim_pending_table_service(
                table,
                instant,
                &Action::Clean,
            )
            .await
            {
                Ok(started) => started,
                Err(refusal @ (CoreError::WriteConflict { .. } | CoreError::InvalidValue(_)))
                    if skip_unrunnable =>
                {
                    log::info!("pending clean {instant} is not run here: {refusal}");
                    return Ok(None);
                }
                Err(error) => return Err(error),
            }
        }
    };
    let mut result = run_claimed(table, instant, skip_unrunnable).await;
    // Java's `checkIfOtherWriterCommitted`: a run that failed because another
    // runner completed the clean meanwhile leaves it to that runner's result.
    // A listing that fails leaves the run's own error to report.
    if skip_unrunnable
        && let Err(error) = &result
        && completed_elsewhere(table, instant)
            .await
            .unwrap_or_else(|listing| {
                log::warn!(
                    "cannot tell whether another runner completed clean {instant}: {listing}"
                );
                false
            })
    {
        log::info!("clean {instant} was completed by another runner: {error}");
        result = Ok(None);
    }
    // A heartbeat this handle did not start belongs to whoever did, and so
    // does the file of one that expired, once another runner has claimed it.
    if started_here && !matches!(result, Ok(Some(_))) {
        table.heartbeats.stop_if_unexpired(instant).await;
    }
    result
}

/// Whether the timeline holds a completed clean at `instant`.
async fn completed_elsewhere(table: &Table, instant: &str) -> Result<bool> {
    let listing = crate::write::rollback::list_timeline(
        table.file_system_view.storage.as_ref(),
        &timeline_dir(table),
    )
    .await?;
    Ok(listing
        .completed
        .iter()
        .any(|(ts, action)| ts == instant && action == "clean"))
}

async fn run_claimed(
    table: &mut Table,
    instant: &str,
    skip_unrunnable: bool,
) -> Result<Option<CleanResult>> {
    let storage = table.file_system_view.storage.clone();
    let timeline = timeline_dir(table);
    let requested = crate::write::requested_instant(instant, &Action::Clean)?
        .relative_path_with_base(&timeline)?;
    let plan =
        CleanerPlan::from_avro_bytes(&storage.get_file_data(&requested).await?).map_err(|e| {
            CoreError::Timeline(format!(
                "cannot read the plan of clean {instant} in '{requested}': {e}"
            ))
        })?;
    let planned = match plan
        .upgraded(&table.base_url())
        .and_then(|plan| Ok((planned_clean(table, &plan)?, plan)))
    {
        Ok(planned) => planned,
        Err(CoreError::Unsupported(reason)) if skip_unrunnable => {
            log::warn!("pending clean {instant} is skipped and stays pending: {reason}");
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let (
        PlannedClean {
            files: deletes,
            partitions,
        },
        plan,
    ) = planned;
    let started = std::time::Instant::now();
    let inflight = crate::write::inflight_instant(instant, &Action::Clean)?
        .relative_path_with_base(&timeline)?;
    if storage.exists(&inflight).await? {
        // A run that crashed after its metadata table write left logs and a
        // metadata delta commit under the instant, which this run writes anew.
        if table.is_metadata_table_enabled() {
            crate::write::rollback::rollback_orphan_mdt_writes(storage.as_ref(), instant).await?;
        }
    } else {
        crate::write::table_service::start(table, instant, Action::Clean).await?;
    }

    let deleted = delete_files(table, &deletes).await?;
    for (_, dir) in &partitions {
        storage.delete_dir(dir).await?;
    }
    let partitions_deleted: Vec<String> = partitions
        .into_iter()
        .map(|(partition, _)| partition)
        .collect();

    let config = CleanConfig::from_configs(&table.hudi_configs)?;
    let metadata = clean_metadata(
        instant,
        &plan,
        &deletes,
        &deleted,
        &partitions_deleted,
        config.policy.as_str(),
        i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX),
    )?;
    let completed = complete(table, instant, &metadata).await?;
    Ok(Some(CleanResult {
        requested_time: Some(instant.to_string()),
        completion_time: completed.completion_time,
        num_files_deleted: metadata.total_files_deleted as usize,
        num_partitions_deleted: partitions_deleted.len(),
        earliest_commit_to_retain: Some(metadata.earliest_commit_to_retain.clone())
            .filter(|ts| !ts.is_empty()),
    }))
}

/// Delete each planned file, as Java's `CleanActionExecutor
/// .deleteAndGetResult` does: one already gone counts as deleted; one whose
/// delete failed fails the clean while it still exists, and counts as a
/// failed delete once it does not. Returns whether each was deleted, in plan
/// order.
async fn delete_files(table: &Table, deletes: &[PlannedDelete]) -> Result<Vec<bool>> {
    let storage = table.file_system_view.storage.clone();
    let parallelism = crate::write::write_task_parallelism(table).max(1);
    // Built up front, owning what they use: a stream mapping borrowed items
    // through a closure makes the caller's future fail to be `Send`.
    let tasks: Vec<_> = deletes
        .iter()
        .map(|delete| {
            let storage = storage.clone();
            let relative = delete.relative.clone();
            async move {
                match storage.delete_file(&relative).await {
                    Ok(()) => Ok(true),
                    Err(error) => {
                        if storage.exists(&relative).await? {
                            return Err(CoreError::Write(format!(
                                "failed to delete '{relative}' during clean: {error}"
                            )));
                        }
                        log::warn!("delete of '{relative}' failed but it does not exist: {error}");
                        Ok(false)
                    }
                }
            }
        })
        .collect();
    let results: Vec<Result<bool>> = futures::stream::iter(tasks)
        .buffered(parallelism)
        .collect()
        .await;
    results.into_iter().collect()
}

/// The clean's metadata, as Java's `CleanerUtils.convertCleanMetadata` builds
/// it from the per-partition clean stats, or `createEmptyCleanMetadata` when
/// the plan names no file. A partition is recorded only when the plan names
/// files in it, so a deleted partition in which the plan names no file is
/// recorded nowhere, as in Java.
fn clean_metadata(
    instant: &str,
    plan: &CleanerPlan,
    deletes: &[PlannedDelete],
    deleted: &[bool],
    partitions_deleted: &[String],
    policy: &str,
    time_taken_millis: i64,
) -> Result<HoodieCleanMetadata> {
    let earliest = plan
        .earliest_instant_to_retain
        .as_ref()
        .map(|instant| instant.timestamp.clone());
    let planned_partitions: Vec<&String> = plan
        .file_paths_to_be_deleted_per_partition
        .iter()
        .flatten()
        .map(|(partition, _)| partition)
        .collect();
    let mut metadata = HoodieCleanMetadata {
        start_clean_time: instant.to_string(),
        time_taken_in_millis: time_taken_millis,
        total_files_deleted: 0,
        earliest_commit_to_retain: earliest.clone().unwrap_or_default(),
        last_completed_commit_timestamp: plan.last_completed_commit_timestamp.clone(),
        partition_metadata: BTreeMap::new(),
        version: Some(HoodieCleanMetadata::VERSION_2),
        bootstrap_partition_metadata: Some(BTreeMap::new()),
        extra_metadata: plan.extra_metadata.clone(),
    };
    if planned_partitions.is_empty() {
        if earliest.is_none() {
            return Err(CoreError::InvalidValue(format!(
                "clean {instant} deletes no file and has no earliest instant to retain, which \
                 an empty clean must have"
            )));
        }
        return Ok(metadata);
    }
    let partitions_deleted: HashSet<&str> = partitions_deleted.iter().map(String::as_str).collect();
    let mut by_partition: HashMap<&str, Vec<(&PlannedDelete, bool)>> = HashMap::new();
    for (delete, &ok) in deletes.iter().zip(deleted) {
        by_partition
            .entry(delete.partition.as_str())
            .or_default()
            .push((delete, ok));
    }
    for partition in planned_partitions {
        let mut stat = HoodieCleanPartitionMetadata {
            partition_path: partition.clone(),
            policy: policy.to_string(),
            delete_path_patterns: Vec::new(),
            success_delete_files: Vec::new(),
            failed_delete_files: Vec::new(),
            is_partition_deleted: Some(partitions_deleted.contains(partition.as_str())),
        };
        for (delete, ok) in by_partition.remove(partition.as_str()).unwrap_or_default() {
            stat.delete_path_patterns.push(delete.name.clone());
            if ok {
                stat.success_delete_files.push(delete.name.clone());
            } else {
                stat.failed_delete_files.push(delete.name.clone());
            }
        }
        metadata.partition_metadata.insert(partition.clone(), stat);
    }
    let total: usize = metadata
        .partition_metadata
        .values()
        .map(|stat| stat.success_delete_files.len())
        .sum();
    metadata.total_files_deleted = i32::try_from(total).map_err(|_| {
        CoreError::InvalidValue(format!("clean {instant} deleted too many files to record"))
    })?;
    Ok(metadata)
}

/// Complete the clean: its metadata table update, then under the lock the
/// metadata delta commit at the clean's instant and `{t}_{c}.clean`, refused
/// once the clean is no longer inflight or its heartbeat expired, as for any
/// table service.
async fn complete(
    table: &mut Table,
    instant: &str,
    metadata: &HoodieCleanMetadata,
) -> Result<crate::write::CompletedWrite> {
    crate::write::table_service::ensure_still_inflight(table, instant, &Action::Clean, &[], false)
        .await?;
    // The logs are named by the instant alone, so a runner another one
    // overtook must not write over that runner's.
    let created_logs = std::sync::Mutex::new(Vec::new());
    let updated =
        match update_metadata_table(table, instant, metadata, LogPut::CreateOnly(&created_logs))
            .await
        {
            Ok(mut updated) => {
                updated.created_logs = created_logs
                    .into_inner()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                updated
            }
            Err(error) => {
                let created_logs = created_logs
                    .into_inner()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Err(cleanup) = crate::write::table_service::remove_refused_metadata_logs(
                    table,
                    instant,
                    &created_logs,
                )
                .await
                {
                    log::warn!(
                        "the metadata table logs {instant} stored before it was refused were \
                         not removed: {cleanup}"
                    );
                }
                return Err(error);
            }
        };
    crate::write::complete_updated_write(
        table,
        instant,
        Action::Clean,
        metadata.to_avro_bytes()?,
        updated,
        &[],
        crate::write::CompletionCheck::TableService(Action::Clean),
    )
    .await
}

/// The clean's metadata table update, as Java's
/// `HoodieTableMetadataUtil.convertMetadataToRecords(HoodieCleanMetadata)`:
/// `files` deletes and `column_stats` deletes. A clean leaves
/// `partition_stats` and the record index as they are.
async fn update_metadata_table(
    table: &Table,
    instant: &str,
    metadata: &HoodieCleanMetadata,
    log_put: LogPut<'_>,
) -> Result<crate::write::UpdatedMetadataTable> {
    let storage = table.file_system_view.storage.clone();
    let codec = crate::write::metadata::metadata_hfile_codec_for(table)?;
    let enabled = table.is_metadata_table_enabled();
    let files: Vec<(String, Vec<String>, bool)> = metadata
        .partition_metadata
        .values()
        .map(|stat| {
            (
                stat.partition_path.clone(),
                stat.delete_path_patterns.clone(),
                stat.is_partition_deleted == Some(true),
            )
        })
        .collect();
    let fences_metadata_commit = enabled && !files.is_empty();
    let mut stats = HashMap::new();
    if enabled {
        let column_stats_deletes: Vec<(String, String)> = metadata
            .partition_metadata
            .values()
            .flat_map(|stat| {
                stat.delete_path_patterns
                    .iter()
                    .map(|name| (stat.partition_path.clone(), name.clone()))
            })
            .collect();
        let schema = if crate::write::metadata::is_column_stats_enabled(table)
            && !column_stats_deletes.is_empty()
        {
            Some(table.data_schema_for_read().await?)
        } else {
            None
        };
        let files_update = crate::write::metadata::update_files_partition_for_clean(
            storage.as_ref(),
            instant,
            &files,
            codec,
            log_put,
        );
        let column_stats_update = async {
            match &schema {
                Some(schema) => {
                    crate::write::metadata::delete_column_stats(
                        table,
                        instant,
                        &column_stats_deletes,
                        schema,
                        codec,
                        log_put,
                    )
                    .await
                }
                None => Ok(HashMap::new()),
            }
        };
        let fence = async {
            if fences_metadata_commit {
                crate::write::metadata::fence_metadata_commit(storage.as_ref(), instant).await?;
            }
            Ok::<_, CoreError>(())
        };
        // Every update is awaited before a failure is reported, so no put is
        // dropped while in flight.
        let (files_stats, column_stats, fenced) =
            futures::join!(files_update, column_stats_update, fence);
        fenced?;
        let files_stats = files_stats?;
        let column_stats = column_stats?;
        if !files_stats.is_empty() {
            stats.insert("files".to_string(), files_stats);
        }
        stats.extend(column_stats);
    }
    Ok(crate::write::UpdatedMetadataTable {
        stats,
        index_definitions: None,
        codec,
        fences_metadata_commit,
        fenced_with_instant: false,
        created_logs: Vec::new(),
    })
}
