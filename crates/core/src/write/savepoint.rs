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
//! Savepoints (Java `SavepointActionExecutor` and `SavepointHelpers`).
//!
//! A savepoint of commit `T` is `{T}.savepoint.inflight` (empty) followed by
//! `{T}_{completion}.savepoint`, which holds `HoodieSavepointMetadata`: every
//! file of the latest file slice at or before `T`, by partition. Java's
//! cleaner keeps any slice holding a listed file, its archiver stops at the
//! first completed savepoint unless `hoodie.archive.beyond.savepoint` is set,
//! and its restore, without that config, rolls the table back to one.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::str::FromStr;

use crate::Result;
use crate::error::{CoreError, WriteConflictReason};
use crate::file_group::base_file::BaseFile;
use crate::file_group::file_slice::FileSlice;
use crate::file_group::log_file::LogFile;
use crate::metadata::clean::CleanerPlan;
use crate::metadata::commit::{HoodieCommitMetadata, HoodieWriteStat};
use crate::metadata::rollback::{HoodieRollbackMetadata, RestorePlan};
use crate::metadata::savepoint::SavepointMetadata;
use crate::storage::file_metadata::FileMetadata;
use crate::table::Table;
use crate::timeline::instant::{Action, Instant, State};
use crate::timeline::lsm_tree;
use crate::util::concurrency::{TIMELINE_READ_CONCURRENCY, bounded_in_order};
use crate::write::rollback::{pending_rollback_targets, timeline_listing};
use crate::write::{append, lock};

/// How often [`create_savepoint`] plans when the instants its plan depends on
/// change before its critical section.
const MAX_PLAN_ATTEMPTS: usize = 3;

const MULTIPLE_BASE_FILE_FORMATS_KEY: &str = "hoodie.table.multiple.base.file.formats.enable";

/// Options of [`Table::create_savepoint`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SavepointOptions {
    /// Requested time of the completed commit to savepoint; the latest
    /// completed commit when `None`.
    pub instant_time: Option<String>,
    /// Who made the savepoint; empty when `None`.
    pub user: Option<String>,
    /// Free-text comments; empty when `None`.
    pub comments: Option<String>,
}

/// A completed savepoint on the active timeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Savepoint {
    /// Requested time of the savepointed commit, which the savepoint instant
    /// shares.
    pub requested_time: String,
    /// When the savepoint instant completed; `None` on timeline layout 1,
    /// which records no completion times.
    pub completion_time: Option<String>,
    /// Who made the savepoint (Java `savepointedBy`).
    pub user: String,
    /// Epoch milliseconds when the savepoint was made.
    pub created_at_millis: i64,
    /// Free-text comments the savepoint was made with.
    pub comments: String,
}

impl Savepoint {
    fn new(instant: &Instant, metadata: SavepointMetadata) -> Self {
        Self {
            requested_time: instant.requested_time.clone(),
            completion_time: instant.completion_time.clone(),
            user: metadata.savepointed_by,
            created_at_millis: metadata.savepointed_at,
            comments: metadata.comments,
        }
    }
}

fn ensure_savepoints_writable(table: &Table) -> Result<()> {
    lock::ensure_supported_concurrency(&table.hudi_configs)?;
    crate::write::ensure_writable_table_version(table)
}

/// Refuse to savepoint a table whose files this crate cannot list in full: the
/// savepoint would not name the missing ones, and a clean could delete them.
///
/// Those are a table with several base file formats, where only one is listed,
/// and one with commits archived while an older commit is still active, whose
/// files are taken for uncommitted. Java leaves the second when it archives with
/// `hoodie.archive.beyond.savepoint=true`. Any archived instant counts, so a
/// table is also refused over an archived clean, which a table upgraded from
/// version 6 can have, until its older commits are archived too.
async fn ensure_every_file_is_listed(table: &Table) -> Result<()> {
    let options = table.hudi_configs.as_options();
    if options
        .get(MULTIPLE_BASE_FILE_FORMATS_KEY)
        .is_some_and(|enabled| enabled.eq_ignore_ascii_case("true"))
    {
        return Err(CoreError::Unsupported(format!(
            "Cannot savepoint a table with {MULTIPLE_BASE_FILE_FORMATS_KEY}=true"
        )));
    }
    let Some(earliest) = &table.timeline.earliest_active_instant else {
        return Ok(());
    };
    let history = lsm_tree::history_dir(&table.hudi_configs);
    if lsm_tree::has_archived_after(&table.file_system_view.storage, &history, earliest).await? {
        return Err(CoreError::Unsupported(format!(
            "Cannot savepoint: instants requested after {earliest} are archived while it is still \
             active. Archive it first, after deleting its savepoint if it has one"
        )));
    }
    Ok(())
}

fn active_files_of(files: &[FileMetadata], action: &Action) -> Vec<Instant> {
    let mut instants: Vec<Instant> = files
        .iter()
        .filter_map(|file| Instant::from_str(&file.name).ok())
        .filter(|instant| &instant.action == action)
        .collect();
    instants.sort_by(|a, b| {
        a.requested_time
            .cmp(&b.requested_time)
            .then_with(|| a.state.cmp(&b.state))
    });
    instants
}

/// The completed savepoints on the timeline `table` listed when it opened or
/// last wrote, oldest commit first.
pub(crate) async fn list_savepoints(table: &Table) -> Result<Vec<Savepoint>> {
    let instants = &table.timeline.listed.savepoints;
    // Each read keeps the summary alone: the file lists of every savepoint
    // together can outgrow memory.
    bounded_in_order(instants, TIMELINE_READ_CONCURRENCY, |instant| async move {
        let bytes = table.timeline.load_instant_bytes(instant).await?;
        let metadata = SavepointMetadata::from_avro_bytes(&bytes).map_err(|e| {
            CoreError::Timeline(format!(
                "Failed to read savepoint {}: {e}",
                instant.file_name()
            ))
        })?;
        Ok(Savepoint::new(instant, metadata))
    })
    .await
}

/// Refuse to savepoint `instant_time` unless it is a completed commit on the
/// active timeline that has no savepoint, and return that commit. A savepoint
/// in the file name form of timeline layout 1, which an upgrade can leave behind
/// and Java accepts, counts too.
fn validate_savepoint_target<'a>(
    table: &'a Table,
    instant_time: &str,
    timeline_files: &[FileMetadata],
) -> Result<&'a Instant> {
    let timeline = &table.timeline;
    let Some(target) = timeline
        .completed_commits
        .iter()
        .find(|commit| commit.requested_time == instant_time)
    else {
        let reason = if timeline.pending_instants.contains(instant_time)
            || timeline.pending_compactions.contains(instant_time)
        {
            "it has not completed"
        } else if timeline
            .earliest_active_instant
            .as_deref()
            .is_some_and(|earliest| instant_time < earliest)
        {
            "it is older than the active timeline"
        } else {
            "it is not a completed commit on the active timeline"
        };
        return Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {instant_time}: {reason}"
        )));
    };
    if active_files_of(timeline_files, &Action::Savepoint)
        .iter()
        .any(|savepoint| {
            savepoint.state == State::Completed && savepoint.requested_time == instant_time
        })
    {
        return Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {instant_time}: it already has a savepoint"
        )));
    }
    Ok(target)
}

/// Refuse to savepoint `instant_time` while a write requested before it is
/// pending.
///
/// Once that write completes, a read as of `instant_time` includes it, and the
/// savepoint does not pin its files: after a clean of those, the read loses
/// their rows. A pending compaction or log compaction is allowed, because it
/// only rewrites rows of the slices that are pinned.
///
/// Java creates the savepoint.
fn ensure_no_earlier_pending_write(
    instant_time: &str,
    timeline_files: &[FileMetadata],
) -> Result<()> {
    match timeline_listing(timeline_files)
        .pending
        .into_iter()
        .find(|pending| {
            let is_write = matches!(
                pending.action.as_str(),
                "commit" | "deltacommit" | "replacecommit" | "clustering"
            );
            is_write && pending.timestamp.as_str() < instant_time
        }) {
        Some(pending) => Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {instant_time}: {} {} was requested before it and has not \
             completed. Complete it or roll it back first",
            pending.action, pending.timestamp
        ))),
        None => Ok(()),
    }
}

/// Refuse to savepoint `instant_time` while a pending rollback or restore is to
/// undo it, or an earlier commit, whose files the savepoint can list. An instant
/// before the active timeline counts as a commit, as it does for reads.
///
/// Java creates the savepoint, but then rolls back no commit that has one, so
/// the rollback of `instant_time` cannot finish. By default Spark retries it
/// before each write, so those fail too until the savepoint is deleted.
///
/// A rollback whose plan does not parse is ignored; Java skips or deletes it.
async fn ensure_not_being_undone(
    table: &Table,
    instant_time: &str,
    timeline_files: &[FileMetadata],
) -> Result<()> {
    let listing = timeline_listing(timeline_files);
    let restores: Vec<String> = listing
        .pending
        .iter()
        .filter(|pending| pending.action == "restore")
        .map(|pending| pending.timestamp.clone())
        .collect();
    let mut undone = pending_rollback_targets(table, listing).await?;
    for restore in restores {
        let path = format!(
            "{}/{restore}.restore.requested",
            append::timeline_dir(table)
        );
        let plan = table.file_system_view.storage.get_file_data(&path).await?;
        let plan = RestorePlan::from_avro_bytes(&plan)
            .map_err(|e| CoreError::Timeline(format!("Failed to read {path}: {e}")))?;
        let instants = plan.instants_to_rollback.into_iter();
        undone.extend(instants.map(|instant| instant.commit_time));
    }
    let is_committed = committed_instants(table);
    match undone
        .iter()
        .find(|undone| undone.as_str() <= instant_time && is_committed(undone))
    {
        Some(undone) => Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {instant_time}: a rollback or restore that undoes commit {undone} \
             has not completed. Complete it first"
        ))),
        None => Ok(()),
    }
}

/// Whether an instant committed: it completed, or is archived, which only
/// completed instants are.
fn committed_instants(table: &Table) -> impl Fn(&str) -> bool + '_ {
    let earliest_active = table.timeline.earliest_active_instant.as_deref();
    let completed: HashSet<&str> = table
        .timeline
        .completed_commits
        .iter()
        .map(|commit| commit.requested_time.as_str())
        .collect();
    move |instant| {
        completed.contains(instant) || earliest_active.is_some_and(|earliest| instant < earliest)
    }
}

/// Whether `action` undoes other instants.
fn is_undo(action: &str) -> bool {
    matches!(action, "rollback" | "restore")
}

/// Refuse to savepoint `target` when a commit in `completed` was requested
/// before it and completed after it, or the reverse.
///
/// A savepoint takes the commits requested up to `target`, while Java's restore
/// rolls back those completed after it (`RestorePlanActionExecutor`), so a
/// restore would delete files the savepoint pins, or keep files it does not. On
/// a merge-on-read table, Java compares each compaction with the target by
/// requested time (`RestoreInstantComparatorFactory`), so one never disagrees,
/// unless it is the target itself. But a compaction requested while the target
/// was being written takes the target's log files into its own file slice, which
/// a savepoint of the target does not list. Java creates a savepoint in every
/// case.
fn ensure_completed_in_requested_order(
    target: &Instant,
    completed: &[Instant],
    is_mor: bool,
) -> Result<()> {
    let is_compaction = |instant: &Instant| is_mor && instant.action == Action::Commit;
    // As in Java, commits completed at the same time go by requested time.
    let by_completion = |instant: &Instant| {
        (
            instant.completion_time.clone(),
            instant.requested_time.clone(),
        )
    };
    if let Some(compaction) = completed.iter().find(|commit| {
        is_compaction(commit)
            && commit.requested_time > target.requested_time
            && Some(&commit.requested_time) <= target.completion_time.as_ref()
    }) {
        return Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {}: the compaction at {} was requested before it completed and may \
             hold its log files. Savepoint a commit requested after both have completed",
            target.requested_time, compaction.requested_time
        )));
    }
    match completed.iter().find(|commit| {
        !is_compaction(commit)
            && commit.requested_time.cmp(&target.requested_time)
                != by_completion(commit).cmp(&by_completion(target))
    }) {
        Some(commit) => Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {}: it and commit {} completed in the reverse of the order they \
             were requested in, so a restore to it would not give the version it names. Savepoint \
             a commit requested after both have completed",
            target.requested_time, commit.requested_time
        ))),
        None => Ok(()),
    }
}

/// The file group id and the instant a data file's name carries.
fn file_group_and_instant(name: &str) -> Result<(String, String)> {
    if name.starts_with('.') {
        let file = LogFile::from_str(name)?;
        Ok((file.file_id, file.delta_commit_time))
    } else {
        let file = BaseFile::from_str(name)?;
        Ok((file.file_id, file.commit_time))
    }
}

/// The names of every file in `slices`, by partition path.
fn file_names(slices: &[FileSlice]) -> HashMap<String, Vec<String>> {
    let mut files: HashMap<String, Vec<String>> = HashMap::new();
    for slice in slices {
        let names = files.entry(slice.partition_path.clone()).or_default();
        names.extend(slice.base_file.iter().map(BaseFile::file_name));
        names.extend(slice.log_files.iter().map(|log_file| log_file.file_name()));
    }
    files
}

/// Refuse to savepoint `instant_time` when a clean deleted, or is about to
/// delete, a file the table held as of that commit: `slices`, the latest ones
/// that are left, would then not be the version the savepoint names.
///
/// As in Java, a commit before the latest clean's earliest retained commit is
/// refused. That alone is not enough: `KEEP_LATEST_FILE_VERSIONS` records none,
/// and a later clean can retain more than an earlier one did. So the files every
/// clean completed after the commit deleted, and every pending one is to delete,
/// are compared with the slice their file group has left. A file was needed when
/// it is not older than that slice, or no slice is left, unless the file group
/// was already replaced.
///
/// A clean also deletes the whole directory of a partition that had no live file
/// group left when it was planned, savepointed files included. The commit is
/// refused when such a partition had a file group replaced after the commit,
/// even if that file group is newer than the commit, or when a pending clean is
/// yet to delete one of `slices` with it. Partitions nested in it go too.
///
/// What else such a directory held is left to [`ensure_written_files_are_left`],
/// as is a clean that is archived although it completed after the commit.
///
/// A file group replaced by a commit that is since archived counts as not
/// replaced, so a commit can be refused that nothing was cut from.
async fn ensure_not_cleaned(
    table: &Table,
    instant_time: &str,
    slices: &[FileSlice],
    replaced: &HashSet<(String, String)>,
    timeline_files: &[FileMetadata],
) -> Result<()> {
    // The listing orders the states of one instant, so the last one wins.
    let cleans: Vec<Instant> = active_files_of(timeline_files, &Action::Clean)
        .into_iter()
        .map(|clean| (clean.requested_time.clone(), clean))
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .filter(|clean| {
            let completion = clean.completion_time.as_deref();
            completion.is_none_or(|completion| completion > instant_time)
        })
        .collect();
    if cleans.is_empty() {
        return Ok(());
    }
    let plans = bounded_in_order(&cleans, TIMELINE_READ_CONCURRENCY, |clean| {
        cleaner_plan(table, clean)
    })
    .await?;

    if let Some((clean, retained)) = cleans
        .last()
        .zip(plans.last().and_then(CleanerPlan::earliest_retained))
        .filter(|(_, retained)| instant_time < *retained)
    {
        return Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {instant_time}: the clean at {} retains commits from {retained} on",
            clean.requested_time
        )));
    }

    for (clean, plan) in cleans.iter().zip(&plans) {
        if clean.state == State::Completed {
            continue;
        }
        let deleted = plan.deleted_partitions();
        if let Some(slice) = slices
            .iter()
            .find(|slice| is_in_any(&slice.partition_path, &deleted))
        {
            return Err(CoreError::InvalidValue(format!(
                "Cannot savepoint {instant_time}: the pending clean at {} deletes the directory \
                 of partition '{}', which the table needs as of that commit",
                clean.requested_time, slice.partition_path
            )));
        }
    }

    let starts: HashMap<(&str, &str), &str> = slices
        .iter()
        .map(|slice| {
            let file_group = (slice.partition_path.as_str(), slice.file_id());
            (file_group, slice.base_instant_time())
        })
        .collect();
    let mut needed = Vec::new();
    let mut deletes_partitions = false;
    for (clean, plan) in cleans.iter().zip(&plans) {
        for (partition, name) in plan.deleted_files() {
            let (file_id, instant) = file_group_and_instant(&name)?;
            let left = starts.get(&(partition.as_str(), file_id.as_str()));
            if instant.as_str() <= instant_time
                && left.is_none_or(|start| *start <= instant.as_str())
            {
                needed.push((clean, (partition, file_id), name));
            }
        }
        deletes_partitions |= !plan.deleted_partitions().is_empty();
    }
    if needed.is_empty() && !deletes_partitions {
        return Ok(());
    }
    if let Some((clean, (partition, _), name)) = needed
        .into_iter()
        .find(|(_, file_group, _)| !replaced.contains(file_group))
    {
        return Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {instant_time}: the clean at {} deletes '{name}' in partition \
             '{partition}', which the table needs as of that commit",
            clean.requested_time
        )));
    }
    if !deletes_partitions {
        return Ok(());
    }
    let latest = table.timeline.get_latest_commit_time()?;
    let replaced_later: HashSet<String> = replaced_as_of(table, &latest)
        .await?
        .into_iter()
        .filter(|file_group| !replaced.contains(file_group))
        .map(|(partition, _)| partition)
        .collect();
    for (clean, plan) in cleans.iter().zip(&plans) {
        let deleted = plan.deleted_partitions();
        if let Some(partition) = replaced_later
            .iter()
            .find(|partition| is_in_any(partition, &deleted))
        {
            return Err(CoreError::InvalidValue(format!(
                "Cannot savepoint {instant_time}: the clean at {} deletes partition \
                 '{partition}', which a commit after that one replaced",
                clean.requested_time
            )));
        }
    }
    Ok(())
}

/// Refuse to savepoint `instant_time` when a file that the table held as of that
/// commit is not in `slices`, whatever deleted it.
///
/// The files are those the commits still on the active timeline say they wrote
/// or appended to. Those of archived commits are not looked up.
async fn ensure_written_files_are_left(
    table: &Table,
    instant_time: &str,
    slices: &[FileSlice],
    replaced: &HashSet<(String, String)>,
) -> Result<()> {
    let left: SlicesLeft = slices
        .iter()
        .map(|slice| ((slice.partition_path.as_str(), slice.file_id()), slice))
        .collect();
    let is_committed = committed_instants(table);
    let Some(mut missing) =
        first_missing_file(table, instant_time, &left, replaced, &is_committed).await?
    else {
        return Ok(());
    };
    let rolled_back = rolled_back_clusterings(table).await?;
    if !rolled_back.is_empty() {
        let is_committed = |instant: &str| is_committed(instant) && !rolled_back.contains(instant);
        match first_missing_file(table, instant_time, &left, replaced, &is_committed).await? {
            Some(needed) => missing = needed,
            None => return Ok(()),
        }
    }
    let (partition, name) = missing;
    Err(needed_file_is_gone(instant_time, &partition, &name))
}

/// The partition and name of a file that a commit up to `instant_time` wrote and
/// that is not among the slices `left`.
async fn first_missing_file(
    table: &Table,
    instant_time: &str,
    left: &SlicesLeft<'_>,
    replaced: &HashSet<(String, String)>,
    is_committed: &impl Fn(&str) -> bool,
) -> Result<Option<(String, String)>> {
    let commits: Vec<&Instant> = table
        .timeline
        .completed_commits
        .iter()
        .filter(|commit| commit.requested_time.as_str() <= instant_time)
        .collect();
    let missing = bounded_in_order(&commits, TIMELINE_READ_CONCURRENCY, |commit| async move {
        let metadata = table.timeline.get_instant_metadata(commit).await?;
        let metadata = HoodieCommitMetadata::from_json_map(&metadata)?;
        for (partition, stat) in metadata.iter_write_stats() {
            if let Some((file_id, name)) =
                missing_file(commit, partition, stat, left, is_committed)?
                && !replaced.contains(&(partition.clone(), file_id))
            {
                return Ok(Some((partition.clone(), name)));
            }
        }
        Ok(None)
    })
    .await?;
    Ok(missing.into_iter().flatten().next())
}

/// The clusterings older than the active timeline that were rolled back and did
/// not complete. [`committed_instants`] counts them as committed.
///
/// Java archives a rollback only after the commits requested before it, so it is
/// still active while a commit written during the clustering is. A clustering
/// can also complete after a rollback of its first attempt; the history then
/// holds it.
async fn rolled_back_clusterings(table: &Table) -> Result<BTreeSet<String>> {
    let Some(earliest_active) = table.timeline.earliest_active_instant.as_deref() else {
        return Ok(BTreeSet::new());
    };
    let rollbacks: Vec<&Instant> = table
        .timeline
        .listed
        .rollbacks_and_restores
        .iter()
        .filter(|instant| instant.action == Action::Rollback)
        .collect();
    let undone = bounded_in_order(
        &rollbacks,
        TIMELINE_READ_CONCURRENCY,
        |rollback| async move {
            let bytes = table.timeline.load_instant_bytes(rollback).await?;
            Ok::<_, CoreError>(HoodieRollbackMetadata::from_avro_bytes(&bytes)?.instants_rollback)
        },
    )
    .await?;
    let mut clusterings: BTreeSet<String> = undone
        .into_iter()
        .flatten()
        .filter(|undone| matches!(undone.action.as_str(), "clustering" | "replacecommit"))
        .map(|undone| undone.commit_time)
        .filter(|instant| instant.as_str() < earliest_active)
        .collect();
    if !clusterings.is_empty() {
        let history = lsm_tree::history_dir(&table.hudi_configs);
        let storage = &table.file_system_view.storage;
        let completed =
            lsm_tree::read_archived_completion_times(storage, &history, &clusterings).await?;
        clusterings.retain(|instant| !completed.contains_key(instant));
    }
    Ok(clusterings)
}

/// File slices by partition path and file id.
type SlicesLeft<'a> = HashMap<(&'a str, &'a str), &'a FileSlice>;

/// The file group and name of a file that `stat` of `commit` names and that is
/// not among the slices `left`, unless a later base file in them replaces it.
///
/// While a consistent hashing bucket is resized, Java names a log file written
/// to the new bucket for the clustering. If that is rolled back, the log file is
/// not needed: the commit also wrote its rows to the old bucket.
fn missing_file(
    commit: &Instant,
    partition: &str,
    stat: &HoodieWriteStat,
    left: &SlicesLeft,
    is_committed: &impl Fn(&str) -> bool,
) -> Result<Option<(String, String)>> {
    let file_name = |path: &'_ String| path.rsplit('/').next().unwrap_or(path).to_string();
    let written = stat.path.as_ref().map(file_name);
    let others = stat.base_file.iter().chain(stat.log_files.iter().flatten());
    let names = written.clone().into_iter().chain(others.map(file_name));
    for name in names.filter(|name| !name.is_empty()) {
        let (file_id, is_left) = if LogFile::is_log_file_name(&name) {
            let log_file = LogFile::from_str(&name)?;
            let named_for_commit = log_file.delta_commit_time == commit.requested_time;
            // Java also names the log files that were there before.
            let is_inherited = !named_for_commit && written.as_ref() != Some(&name);
            if is_inherited || !is_committed(&log_file.delta_commit_time) {
                continue;
            }
            // Before table version 8 a log file is named for its base file.
            let replaced_after = if named_for_commit {
                commit.completion_time.as_ref()
            } else {
                Some(&log_file.delta_commit_time)
            };
            let slice = left.get(&(partition, log_file.file_id.as_str()));
            let is_left = slice.is_some_and(|slice| {
                let base = slice.base_file.as_ref().map(|base| &base.commit_time);
                base > replaced_after || slice.log_files.iter().any(|left| left.file_name() == name)
            });
            (log_file.file_id, is_left)
        } else {
            let base_file = BaseFile::from_str(&name)?;
            // Another attempt of the same commit can have left a file that
            // differs only in its write token.
            let is_left = left
                .get(&(partition, base_file.file_id.as_str()))
                .and_then(|slice| slice.base_file.as_ref())
                .is_some_and(|left| {
                    left.commit_time > base_file.commit_time || left.file_name() == name
                });
            (base_file.file_id, is_left)
        };
        if !is_left {
            return Ok(Some((file_id, name)));
        }
    }
    Ok(None)
}

/// Refuse to savepoint `instant_time` when a file of `slices` is not on storage.
///
/// The metadata table can still list it. When Java's cleaner deletes the
/// directory of a partition, the metadata table can keep the files of partitions
/// nested in it, and those of that partition too if the plan names none of them,
/// as when savepoints hold them all.
async fn ensure_on_storage(table: &Table, instant_time: &str, slices: &[FileSlice]) -> Result<()> {
    let partitions: Vec<(String, Vec<String>)> = file_names(slices).into_iter().collect();
    let storage = &table.file_system_view.storage;
    let missing = bounded_in_order(
        &partitions,
        TIMELINE_READ_CONCURRENCY,
        |(partition, names)| async move {
            let listed = storage.list_files(Some(partition)).await?;
            let listed: HashSet<&str> = listed.iter().map(|file| file.name.as_str()).collect();
            let missing = names.iter().find(|name| !listed.contains(name.as_str()));
            Ok(missing.map(|name| (partition, name)))
        },
    )
    .await?;
    match missing.into_iter().flatten().next() {
        Some((partition, name)) => Err(needed_file_is_gone(instant_time, partition, name)),
        None => Ok(()),
    }
}

fn needed_file_is_gone(instant_time: &str, partition: &str, name: &str) -> CoreError {
    CoreError::InvalidValue(format!(
        "Cannot savepoint {instant_time}: the table needs '{name}' in partition '{partition}' as \
         of that commit, but it is gone"
    ))
}

/// Whether `partition` is one of `directories` or nested in one.
fn is_in_any(partition: &str, directories: &[String]) -> bool {
    directories.iter().any(|directory| {
        partition
            .strip_prefix(directory.as_str())
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    })
}

/// Partition path and id of the file groups replaced as of `timestamp`.
async fn replaced_as_of(table: &Table, timestamp: &str) -> Result<HashSet<(String, String)>> {
    Ok(table
        .timeline
        .get_replaced_file_groups_as_of(timestamp)
        .await?
        .into_iter()
        .map(|file_group| (file_group.partition_path, file_group.file_id))
        .collect())
}

/// The plan of `clean`, which stays in its requested file once it is inflight or
/// completed. It names every file the clean deletes, and only it names the
/// partitions.
async fn cleaner_plan(table: &Table, clean: &Instant) -> Result<CleanerPlan> {
    let requested = Instant {
        completion_time: None,
        state: State::Requested,
        ..clean.clone()
    };
    let read = async {
        CleanerPlan::from_avro_bytes(&table.timeline.load_instant_bytes(&requested).await?)
    };
    read.await.map_err(|e| {
        CoreError::Timeline(format!(
            "Failed to read clean {}: {e}",
            requested.file_name()
        ))
    })
}

/// Names of the timeline files a savepoint of `instant_time` is planned from:
/// those of every clean, rollback and restore, and of every instant at or before
/// that commit.
fn planned_from(files: &[FileMetadata], instant_time: &str) -> BTreeSet<String> {
    files
        .iter()
        .filter(|file| {
            // By name, as `Instant` parses no clustering or log compaction.
            let Some((times, suffix)) = file.name.split_once('.') else {
                return false;
            };
            let requested = times.split('_').next().unwrap_or(times);
            let action = suffix.split('.').next().unwrap_or_default();
            requested.starts_with(|c: char| c.is_ascii_digit())
                && (requested <= instant_time || action == "clean" || is_undo(action))
        })
        .map(|file| file.name.clone())
        .collect()
}

/// A savepoint checked and ready to write.
struct SavepointPlan {
    instant_time: String,
    metadata: SavepointMetadata,
    /// [`planned_from`] of the listing it was checked against.
    planned_from: BTreeSet<String>,
}

pub(crate) async fn create_savepoint(
    table: &mut Table,
    options: SavepointOptions,
) -> Result<Savepoint> {
    ensure_savepoints_writable(table)?;
    for _ in 0..MAX_PLAN_ATTEMPTS {
        let plan = plan_savepoint(table, &options).await?;
        if let Some(savepoint) = write_savepoint(table, plan).await? {
            refresh(table).await;
            return Ok(savepoint);
        }
    }
    Err(CoreError::WriteConflict {
        reason: WriteConflictReason::InstantLost,
        message: format!(
            "Cannot savepoint: the timeline changed while the savepoint was planned, in each of \
             {MAX_PLAN_ATTEMPTS} attempts"
        ),
    })
}

async fn plan_savepoint(table: &mut Table, options: &SavepointOptions) -> Result<SavepointPlan> {
    let listed = table.timeline.list_active_timeline().await?;
    let timeline_files = listed.files.clone();
    table
        .timeline
        .reload_completed_commits_from(Some(listed))
        .await?;
    table.clear_read_caches();
    ensure_every_file_is_listed(table).await?;
    let instant_time = match &options.instant_time {
        Some(instant_time) => instant_time.clone(),
        None => table.timeline.get_latest_commit_time()?,
    };
    let target = validate_savepoint_target(table, &instant_time, &timeline_files)?;
    ensure_completed_in_requested_order(target, &table.timeline.completed_commits, table.is_mor())?;
    ensure_no_earlier_pending_write(&instant_time, &timeline_files)?;
    ensure_not_being_undone(table, &instant_time, &timeline_files).await?;
    let slices = table.savepoint_slices(&instant_time).await?;
    let replaced = replaced_as_of(table, &instant_time).await?;
    ensure_not_cleaned(table, &instant_time, &slices, &replaced, &timeline_files).await?;
    ensure_written_files_are_left(table, &instant_time, &slices, &replaced).await?;
    if table.is_metadata_table_enabled()
        && instant_time < table.timeline.get_latest_commit_time()?
    {
        ensure_on_storage(table, &instant_time, &slices).await?;
    }
    Ok(SavepointPlan {
        planned_from: planned_from(&timeline_files, &instant_time),
        metadata: SavepointMetadata::new(
            options.user.clone().unwrap_or_default(),
            chrono::Utc::now().timestamp_millis(),
            options.comments.clone().unwrap_or_default(),
            file_names(&slices),
        ),
        instant_time,
    })
}

/// Write the savepoint, or nothing and return `None` when the instants it was
/// planned from have changed: a clean planned against a timeline without this
/// savepoint may delete what it lists, and the commit may since be archived,
/// rolled back or savepointed.
///
/// A caller that stops waiting does not stop this, as long as its runtime keeps
/// running, and the lock is held until it is done: a store can finish a put
/// whose caller is gone, and a create that took the lock before that would write
/// a second savepoint of the commit, which one Spark delete does not remove.
async fn write_savepoint(table: &Table, plan: SavepointPlan) -> Result<Option<Savepoint>> {
    let SavepointPlan {
        instant_time,
        metadata,
        planned_from: planned,
    } = plan;
    let bytes = metadata.to_avro_bytes()?;
    let timezone = crate::write::metadata::timeline_timezone(&table.hudi_configs);
    let timeline_dir = append::timeline_dir(table);
    let storage = table.file_system_view.storage.clone();
    let lock = lock::lock_provider_for(table);
    let critical_section = lock.lock().await?;
    let write = async move {
        let _critical_section = critical_section;
        let files = storage.list_files(Some(&timeline_dir)).await?;
        if planned_from(&files, &instant_time) != planned {
            return Ok(None);
        }
        let inflight = Instant {
            requested_time: instant_time.clone(),
            completion_time: None,
            action: Action::Savepoint,
            state: State::Inflight,
            epoch_millis: 0,
        };
        let inflight_path = inflight.relative_path_with_base(&timeline_dir)?;
        // An inflight file without a completed one is a create or delete that
        // crashed halfway; it pins nothing, so it is redone.
        if active_files_of(&files, &Action::Savepoint)
            .iter()
            .any(|instant| instant.requested_time == instant_time)
        {
            storage.delete_file(&inflight_path).await?;
        }
        storage
            .put_file_if_absent(&inflight_path, Vec::<u8>::new())
            .await?;
        let completion = append::generate_instant_time(&timezone).await;
        let completed = Instant::new_completed(instant_time, Action::Savepoint, Some(completion))?;
        storage
            .put_file_if_absent(&completed.relative_path_with_base(&timeline_dir)?, bytes)
            .await?;
        Ok(Some(Savepoint::new(&completed, metadata)))
    };
    tokio::spawn(write)
        .await
        .map_err(|e| CoreError::Write(format!("savepoint task failed: {e}")))?
}

/// Delete the savepoint of `instant_time`: its completed file, then its
/// inflight file (Java `SavepointHelpers.deleteSavepoint`).
///
/// An inflight file alone is what a delete that crashed between the two leaves,
/// so it is deleted too.
pub(crate) async fn delete_savepoint(table: &mut Table, instant_time: &str) -> Result<()> {
    ensure_savepoints_writable(table)?;
    let timeline_dir = append::timeline_dir(table);
    let storage = table.file_system_view.storage.clone();
    let lock = lock::lock_provider_for(table);
    let critical_section = lock.lock().await?;
    let files = storage.list_files(Some(&timeline_dir)).await?;
    let (completed, pending): (Vec<Instant>, Vec<Instant>) =
        active_files_of(&files, &Action::Savepoint)
            .into_iter()
            .filter(|instant| instant.requested_time == instant_time)
            .partition(|instant| instant.state == State::Completed);
    if completed.is_empty() && pending.is_empty() {
        return Err(CoreError::InvalidValue(format!(
            "No savepoint at {instant_time}"
        )));
    }
    for savepoint in completed.iter().chain(&pending) {
        storage
            .delete_file(&savepoint.relative_path_with_base(&timeline_dir)?)
            .await?;
    }
    drop(critical_section);
    refresh(table).await;
    Ok(())
}

/// List the timeline again after a savepoint is written or deleted. That change
/// is durable, so a failure here does not fail it: the handle keeps its earlier
/// listing until the next write or open.
async fn refresh(table: &mut Table) {
    if let Err(error) = table.timeline.reload_completed_commits().await {
        log::warn!("listing the timeline after a savepoint change failed: {error}");
    }
    table.clear_read_caches();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    fn rows(value: i64) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("value", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(Int64Array::from(vec![value])),
            ],
        )
        .unwrap()
    }

    /// A table without a metadata table, and the requested time of each of its
    /// `commits` upserts.
    async fn table_with_commits(dir: &std::path::Path, commits: usize) -> (Table, Vec<String>) {
        let mut table = Table::create(dir.to_str().unwrap())
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();
        let mut times = Vec::new();
        for i in 0..commits {
            let result = table.upsert([rows(i as i64)]).await.unwrap();
            times.push(result.requested_time.unwrap());
        }
        (table, times)
    }

    /// Whatever changes at or before the commit, and any clean, between the
    /// plan and the lock leaves the savepoint unwritten. A later commit does not.
    #[tokio::test]
    async fn test_write_savepoint_only_on_the_timeline_it_was_planned_from() {
        let dir = tempfile::tempdir().unwrap();
        let (mut table, commits) = table_with_commits(dir.path(), 2).await;
        let timeline = dir.path().join(".hoodie/timeline");
        let target = &commits[1];
        let before_first = commits[0].parse::<u64>().unwrap() - 1;
        let options = SavepointOptions {
            instant_time: Some(target.clone()),
            ..Default::default()
        };
        let savepoint_files = || {
            std::fs::read_dir(&timeline)
                .unwrap()
                .filter(|e| {
                    let name = e.as_ref().unwrap().file_name();
                    name.to_string_lossy().contains(".savepoint")
                })
                .count()
        };
        for landed in [
            "29990101000000001.clean.requested".to_string(),
            "29990101000000001.rollback.requested".to_string(),
            format!("{before_first}.clustering.requested"),
            format!("{target}.savepoint.inflight"),
        ] {
            let before = savepoint_files();
            let plan = plan_savepoint(&mut table, &options).await.unwrap();
            let landed = timeline.join(landed);
            std::fs::write(&landed, b"").unwrap();
            let changed = savepoint_files();
            assert_eq!(write_savepoint(&table, plan).await.unwrap(), None);
            assert_eq!(savepoint_files(), changed, "{landed:?}: nothing is written");
            std::fs::remove_file(landed).unwrap();
            assert_eq!(savepoint_files(), before);
        }

        // The commit itself archived: its files leave the active timeline.
        let plan = plan_savepoint(&mut table, &options).await.unwrap();
        let completed = std::fs::read_dir(&timeline)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|path| {
                let name = path.file_name().unwrap().to_string_lossy();
                name.starts_with(&format!("{target}_"))
            })
            .unwrap();
        let bytes = std::fs::read(&completed).unwrap();
        std::fs::remove_file(&completed).unwrap();
        assert_eq!(write_savepoint(&table, plan).await.unwrap(), None);
        std::fs::write(&completed, bytes).unwrap();

        let plan = plan_savepoint(&mut table, &options).await.unwrap();
        std::fs::write(timeline.join("29990101000000001.commit.requested"), b"").unwrap();
        let savepoint = write_savepoint(&table, plan).await.unwrap().unwrap();
        assert_eq!(&savepoint.requested_time, target);
        assert_eq!(savepoint_files(), 2);
    }

    /// Each case is a commit's action, requested and completion time against a
    /// target requested at 20 and completed at 30.
    #[test]
    fn test_savepoint_target_completed_in_requested_order() {
        let instant = |action: &Action, requested: &str, completion: &str| {
            Instant::new_completed(
                format!("202401010000000{requested}"),
                action.clone(),
                Some(format!("202401010000000{completion}")),
            )
            .unwrap()
        };
        use Action::{Commit, DeltaCommit, ReplaceCommit};
        for (is_mor, target, commit, requested, completion, refused) in [
            (false, Commit, Commit, "10", "15", false),
            (false, Commit, Commit, "10", "40", true),
            (false, Commit, ReplaceCommit, "10", "40", true),
            (false, Commit, Commit, "25", "28", true),
            (false, Commit, Commit, "40", "50", false),
            (false, Commit, Commit, "10", "30", false),
            (true, DeltaCommit, DeltaCommit, "10", "40", true),
            (true, DeltaCommit, ReplaceCommit, "10", "40", true),
            (true, DeltaCommit, Commit, "10", "40", false),
            (true, DeltaCommit, Commit, "25", "28", true),
            (true, DeltaCommit, Commit, "25", "40", true),
            (true, DeltaCommit, Commit, "35", "40", false),
            (true, Commit, DeltaCommit, "10", "15", false),
            (true, Commit, DeltaCommit, "10", "40", true),
            (true, Commit, DeltaCommit, "25", "28", true),
        ] {
            let target = instant(&target, "20", "30");
            let commit = instant(&commit, requested, completion);
            let result = ensure_completed_in_requested_order(
                &target,
                &[commit.clone(), target.clone()],
                is_mor,
            );
            assert_eq!(result.is_err(), refused, "{is_mor} {target:?} {commit:?}");
        }
    }

    /// Two commits open at once complete in the reverse order: the later one is
    /// refused, and the next commit can be savepointed.
    #[tokio::test]
    async fn test_create_savepoint_refused_after_commits_completed_out_of_order() {
        use crate::write::{CommitOptions, WriteOperationType};
        let dir = tempfile::tempdir().unwrap();
        let (mut table, _) = table_with_commits(dir.path(), 1).await;
        let first = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let second = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        for instant in [&second, &first] {
            table
                .commit(
                    instant,
                    vec![],
                    &rows(0).schema(),
                    &CommitOptions::default(),
                )
                .await
                .unwrap();
        }
        let options = SavepointOptions::default();
        let error = create_savepoint(&mut table, options.clone())
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("Cannot savepoint {second}")) && error.contains(&first),
            "{error}"
        );
        let next = table.upsert([rows(1)]).await.unwrap().requested_time;
        let savepoint = create_savepoint(&mut table, options).await.unwrap();
        assert_eq!(Some(savepoint.requested_time), next);
    }

    /// The next create waits for a put that lands after its caller stopped
    /// waiting, so the commit gets one savepoint.
    #[tokio::test]
    async fn test_create_savepoint_after_a_cancelled_one_whose_put_still_lands() {
        use crate::storage::Storage;
        use crate::storage::fault::LateLandingPutStore;

        let dir = tempfile::tempdir().unwrap();
        let (mut table, commits) = table_with_commits(dir.path(), 1).await;
        let received = Arc::new(tokio::sync::Notify::new());
        let mut storage = Storage::clone(&table.file_system_view.storage);
        let notify = received.clone();
        storage.object_store = LateLandingPutStore::new(
            storage.object_store.clone(),
            std::time::Duration::from_millis(200),
            move |path| {
                let completed = path.as_ref().ends_with(".savepoint");
                if completed {
                    notify.notify_one();
                }
                completed
            },
        );
        table.file_system_view.storage = Arc::new(storage);
        tokio::select! {
            created = create_savepoint(&mut table, SavepointOptions::default()) => {
                panic!("completed before it was cancelled: {created:?}")
            }
            () = received.notified() => {}
        }

        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let retried = create_savepoint(&mut table, SavepointOptions::default()).await;
        let error = retried.unwrap_err().to_string();
        assert!(error.contains("already has a savepoint"), "{error}");
        let savepoints = table.savepoints().await.unwrap();
        assert_eq!(savepoints.len(), 1);
        assert_eq!(savepoints[0].requested_time, commits[0]);
    }

    /// The savepoint is on storage once its completed file is, so a listing that
    /// fails after that does not fail the create.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_create_savepoint_succeeds_when_the_refresh_fails() {
        use std::os::unix::fs::PermissionsExt;

        use crate::storage::Storage;
        use crate::storage::fault::BeforeRequestStore;
        use futures::FutureExt;

        let dir = tempfile::tempdir().unwrap();
        let (mut table, commits) = table_with_commits(dir.path(), 1).await;
        let timeline = dir.path().join(".hoodie/timeline");
        let set_mode = |path: &std::path::Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        // Files can still be written there, but not listed.
        let unlistable = timeline.clone();
        let mut storage = Storage::clone(&table.file_system_view.storage);
        let store = BeforeRequestStore::before_put(
            storage.object_store.clone(),
            |path| path.as_ref().ends_with(".savepoint"),
            async move { set_mode(&unlistable, 0o300) }.boxed(),
        );
        storage.object_store = store.clone();
        table.file_system_view.storage = Arc::new(storage);

        let created = create_savepoint(&mut table, SavepointOptions::default()).await;
        let unlisted = table.timeline.list_active_timeline().await.is_err();
        set_mode(&timeline, 0o755);
        assert!(!store.is_armed());
        if !unlisted {
            return; // Listed despite the mode, as root does.
        }
        assert_eq!(created.unwrap().requested_time, commits[0]);
        let reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(reopened.savepoints().await.unwrap().len(), 1);
    }

    /// A log file is named for its commit, or on a table upgraded from version 6
    /// for its base file, and then only the stat's path tells it from the log
    /// files that were there before.
    #[test]
    fn test_missing_file_knows_both_log_file_names() {
        let base = "f1-0_0-1-1_20260101000000100.parquet";
        // Requested before the commit completed.
        let base_during = "f1-0_0-5-5_20260101000000205.parquet";
        let later_base = "f1-0_0-9-9_20260101000000300.parquet";
        let commit = Instant::from_str("20260101000000200_20260101000000210.deltacommit").unwrap();
        for (written, before, replaced_during) in [
            (
                ".f1-0_20260101000000200.log.1_0-2-2",
                ".f1-0_20260101000000150.log.1_0-2-1",
                false,
            ),
            (
                ".f1-0_20260101000000100.log.2_0-2-2",
                ".f1-0_20260101000000100.log.1_0-2-1",
                true,
            ),
        ] {
            let stat = HoodieWriteStat {
                path: Some(format!("sf/{written}")),
                base_file: Some(base.to_string()),
                log_files: Some(vec![before.to_string(), written.to_string()]),
                ..Default::default()
            };
            let missing = |base: Option<&str>, logs: &[&str]| {
                let Some(base) = base else {
                    return missing_file(&commit, "sf", &stat, &HashMap::new(), &|_| true).unwrap();
                };
                let base = BaseFile::from_str(base).unwrap();
                let mut slice = FileSlice::new(base, "sf".to_string());
                for log in logs {
                    slice.log_files.insert(LogFile::from_str(log).unwrap());
                }
                let left = HashMap::from([(("sf", "f1-0"), &slice)]);
                missing_file(&commit, "sf", &stat, &left, &|_| true).unwrap()
            };
            let gone = |name: &str| Some(("f1-0".to_string(), name.to_string()));
            assert_eq!(missing(Some(base), &[before, written]), None);
            assert_eq!(missing(Some(base), &[written]), None, "{before}");
            assert_eq!(missing(Some(base), &[before]), gone(written));
            assert_eq!(missing(Some(later_base), &[]), None, "{written}");
            assert_eq!(missing(Some(base_during), &[]).is_none(), replaced_during);
            assert_eq!(missing(None, &[]), gone(written));
        }

        // The log file of a bucket resize that was rolled back.
        let stat = HoodieWriteStat {
            path: Some("sf/.f1-0_20260101000000170.log.1_0-2-2".to_string()),
            ..Default::default()
        };
        let is_missing = |is_committed: bool| {
            missing_file(&commit, "sf", &stat, &HashMap::new(), &|_| is_committed)
                .unwrap()
                .is_some()
        };
        assert!(is_missing(true) && !is_missing(false));
    }

    /// A slice starts at its base file, not at a log file whose delta commit
    /// was requested before the base file and completed after it: the previous
    /// base file, newer than that log file, is not needed.
    #[tokio::test]
    async fn test_ensure_not_cleaned_takes_a_slice_to_start_at_its_base_file() {
        use apache_avro::types::{Record, Value};
        let dir = tempfile::tempdir().unwrap();
        let (table, commits) = table_with_commits(dir.path(), 4).await;
        let base = |instant: &str| format!("f1-0_0-1-1_{instant}.parquet");
        let encode = |schema: &str, fields: Vec<(&str, Value)>| {
            let schema = apache_avro::Schema::parse_str(schema).unwrap();
            let mut record = Record::new(&schema).unwrap();
            for (name, value) in fields {
                record.put(name, value);
            }
            let mut writer = apache_avro::Writer::new(&schema, Vec::new());
            writer.append(record).unwrap();
            writer.into_inner().unwrap()
        };
        let plan = encode(
            r#"{"type": "record", "name": "HoodieCleanerPlan", "fields": [
                {"name": "filesToBeDeletedPerPartition", "type": ["null", {"type": "map",
                    "values": {"type": "array", "items": "string"}}]}]}"#,
            vec![(
                "filesToBeDeletedPerPartition",
                Value::Union(
                    1,
                    Box::new(Value::Map(
                        [(
                            String::new(),
                            Value::Array(vec![Value::String(base(&commits[1]))]),
                        )]
                        .into(),
                    )),
                ),
            )],
        );
        let name = "29990101000000001.clean.requested";
        std::fs::write(dir.path().join(".hoodie/timeline").join(name), plan).unwrap();
        let timeline_files = table.timeline.list_active_timeline().await.unwrap().files;

        let delayed_log = format!(".f1-0_{}.log.1_0-1-1", commits[0]);
        let current = FileSlice::from_file_names("", &base(&commits[2]), [&delayed_log]).unwrap();
        ensure_not_cleaned(
            &table,
            &commits[2],
            &[current],
            &HashSet::new(),
            &timeline_files,
        )
        .await
        .unwrap();
        // The slice left is older than the deleted file, which was the latest.
        let older = FileSlice::from_file_names("", &base(&commits[0]), [""; 0]).unwrap();
        let error = ensure_not_cleaned(
            &table,
            &commits[2],
            &[older],
            &HashSet::new(),
            &timeline_files,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains(&base(&commits[1])), "{error}");
    }
}
