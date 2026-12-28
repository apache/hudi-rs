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
//! Listing, creating and deleting savepoints: `docs/writer-design.md`, section 4.7.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::str::FromStr;

use crate::Result;
use crate::error::{CoreError, WriteConflictReason};
use crate::file_group::base_file::BaseFile;
use crate::file_group::file_slice::FileSlice;
use crate::file_group::log_file::LogFile;
use crate::metadata::clean::CleanerPlan;
use crate::metadata::rollback::RestorePlan;
use crate::metadata::savepoint::SavepointMetadata;
use crate::storage::file_metadata::FileMetadata;
use crate::table::Table;
use crate::timeline::completion_time::CompletionTimeView;
use crate::timeline::instant::{Action, Instant, State};
use crate::timeline::lsm_tree;
use crate::timeline::view::TimelineView;
use crate::util::concurrency::{TIMELINE_READ_CONCURRENCY, bounded_in_order};
use crate::write::rollback::{pending_rollback_targets, timeline_listing};
use crate::write::{append, lock};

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

async fn ensure_not_being_undone(
    table: &Table,
    view: &TimelineView,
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
    match undone
        .iter()
        .find(|undone| undone.as_str() <= instant_time && view.is_committed(undone))
    {
        Some(undone) => Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {instant_time}: a rollback or restore that undoes commit {undone} \
             has not completed. Complete it first"
        ))),
        None => Ok(()),
    }
}

fn is_undo(action: &str) -> bool {
    matches!(action, "rollback" | "restore")
}

fn ensure_completed_in_requested_order(
    target: &Instant,
    completed: &[Instant],
    is_mor: bool,
) -> Result<()> {
    let is_compaction = |instant: &Instant| is_mor && instant.action == Action::Commit;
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

fn file_group_and_instant(name: &str) -> Result<(String, String)> {
    if name.starts_with('.') {
        let file = LogFile::from_str(name)?;
        Ok((file.file_id, file.delta_commit_time))
    } else {
        let file = BaseFile::from_str(name)?;
        Ok((file.file_id, file.commit_time))
    }
}

fn file_names<'a>(slices: impl IntoIterator<Item = &'a FileSlice>) -> HashMap<String, Vec<String>> {
    let mut files: HashMap<String, Vec<String>> = HashMap::new();
    for slice in slices {
        let names = files.entry(slice.partition_path.clone()).or_default();
        names.extend(slice.base_file.iter().map(BaseFile::file_name));
        names.extend(slice.log_files.iter().map(|log_file| log_file.file_name()));
    }
    files
}

async fn cleans_after(
    table: &Table,
    instant_time: &str,
    timeline_files: &[FileMetadata],
) -> Result<Vec<(Instant, CleanerPlan)>> {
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
    let plans = bounded_in_order(&cleans, TIMELINE_READ_CONCURRENCY, |clean| {
        cleaner_plan(table, clean)
    })
    .await?;
    let cleans: Vec<(Instant, CleanerPlan)> = cleans.into_iter().zip(plans).collect();
    if let Some((clean, plan)) = cleans.last()
        && let Some(retained) = plan.earliest_retained()
        && instant_time < retained
    {
        return Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {instant_time}: the clean at {} retains commits from {retained} on",
            clean.requested_time
        )));
    }
    Ok(cleans)
}

async fn ensure_not_cleaned(
    table: &Table,
    instant_time: &str,
    slices: &[FileSlice],
    cleans: &[(Instant, CleanerPlan)],
) -> Result<()> {
    for (clean, plan) in cleans {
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
    let retains_the_commit = |clean: &Instant, plan: &CleanerPlan| {
        plan.retains_by_commits()
            && instant_time < clean.requested_time.as_str()
            && plan
                .earliest_retained()
                .is_some_and(|retained| retained <= instant_time)
    };
    let mut needed = Vec::new();
    let mut deleted_partitions = Vec::new();
    for (clean, plan) in cleans {
        deleted_partitions.extend(plan.deleted_partitions());
        if retains_the_commit(clean, plan) {
            continue;
        }
        for (partition, name) in plan.deleted_files() {
            let (file_id, instant) = file_group_and_instant(&name)?;
            let left = starts.get(&(partition.as_str(), file_id.as_str()));
            if instant.as_str() <= instant_time
                && left.is_none_or(|start| *start <= instant.as_str())
            {
                needed.push((clean, (partition, file_id), name));
            }
        }
    }
    if needed.is_empty() && deleted_partitions.is_empty() {
        return Ok(());
    }
    let replaced = replaced_as_of(table, instant_time).await?;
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
    let latest = table.timeline.get_latest_commit_time()?;
    for (clean, plan) in cleans {
        let deleted = plan.deleted_partitions();
        if deleted.is_empty() {
            continue;
        }
        let ran_until = clean.completion_time.as_deref().unwrap_or(&latest);
        if let Some((partition, _)) = replaced_as_of(table, ran_until)
            .await?
            .into_iter()
            .filter(|file_group| !replaced.contains(file_group))
            .find(|(partition, _)| is_in_any(partition, &deleted))
        {
            return Err(CoreError::InvalidValue(format!(
                "Cannot savepoint {instant_time}: the clean at {} deletes the directory of \
                 partition '{partition}', which a commit after that one replaced",
                clean.requested_time
            )));
        }
    }
    let in_deleted = slices
        .iter()
        .filter(|slice| is_in_any(&slice.partition_path, &deleted_partitions));
    ensure_on_storage(table, instant_time, in_deleted).await
}

async fn ensure_on_storage(
    table: &Table,
    instant_time: &str,
    slices: impl IntoIterator<Item = &FileSlice>,
) -> Result<()> {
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
        Some((partition, name)) => Err(CoreError::InvalidValue(format!(
            "Cannot savepoint {instant_time}: the table needs '{name}' in partition '{partition}' \
             as of that commit, but it is gone"
        ))),
        None => Ok(()),
    }
}

fn is_in_any(partition: &str, directories: &[String]) -> bool {
    directories.iter().any(|directory| {
        partition
            .strip_prefix(directory.as_str())
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    })
}

async fn replaced_as_of(table: &Table, timestamp: &str) -> Result<HashSet<(String, String)>> {
    Ok(table
        .timeline
        .get_replaced_file_groups_as_of(timestamp)
        .await?
        .into_iter()
        .map(|file_group| (file_group.partition_path, file_group.file_id))
        .collect())
}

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

fn planned_from(files: &[FileMetadata], instant_time: &str) -> BTreeSet<String> {
    files
        .iter()
        .filter(|file| {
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

struct SavepointPlan {
    instant_time: String,
    metadata: SavepointMetadata,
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
    let cleans = cleans_after(table, &instant_time, &timeline_files).await?;
    let view = table.timeline.create_view_as_of(&instant_time).await?;
    ensure_not_being_undone(table, &view, &instant_time, &timeline_files).await?;
    let slices = table.savepoint_slices(&view).await?;
    ensure_not_cleaned(table, &instant_time, &slices, &cleans).await?;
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
        let completed_path = completed.relative_path_with_base(&timeline_dir)?;
        if let Err(error) = storage.put_file_if_absent(&completed_path, bytes).await {
            let name = completed.file_name();
            let files = storage.list_files(Some(&timeline_dir)).await;
            if !files.is_ok_and(|files| files.iter().any(|file| file.name == name)) {
                return Err(error.into());
            }
        }
        Ok(Some(Savepoint::new(&completed, metadata)))
    };
    tokio::spawn(write)
        .await
        .map_err(|e| CoreError::Write(format!("savepoint task failed: {e}")))?
}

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
            "29990101000000001.restore.requested".to_string(),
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

    /// A timeline that changes before the lock is taken is planned again, up to
    /// three times.
    #[tokio::test]
    async fn test_create_savepoint_plans_again_when_the_timeline_changes() {
        use crate::storage::Storage;
        use crate::storage::fault::BeforeRequestStore;
        use futures::FutureExt;
        use std::sync::atomic::{AtomicUsize, Ordering};

        for changes in [1, MAX_PLAN_ATTEMPTS] {
            let dir = tempfile::tempdir().unwrap();
            let (mut table, commits) = table_with_commits(dir.path(), 1).await;
            let first = commits[0].parse::<u64>().unwrap();
            let mut storage = Storage::clone(&table.file_system_view.storage);
            // Only the listing under the lock goes through this storage.
            for change in 1..=changes {
                let name = format!("{}.compaction.requested", first - change as u64);
                let landed = dir.path().join(".hoodie/timeline").join(name);
                let listings = AtomicUsize::new(0);
                storage.object_store = BeforeRequestStore::before_list(
                    storage.object_store.clone(),
                    move |path| {
                        path.as_ref().ends_with(".hoodie/timeline")
                            && listings.fetch_add(1, Ordering::SeqCst) + 1 == change
                    },
                    async move { std::fs::write(landed, b"").unwrap() }.boxed(),
                );
            }
            table.file_system_view.storage = Arc::new(storage);

            let created = create_savepoint(&mut table, SavepointOptions::default()).await;
            let listed = table.savepoints().await.unwrap();
            if changes < MAX_PLAN_ATTEMPTS {
                assert_eq!(listed, vec![created.unwrap()]);
            } else {
                let error = created.unwrap_err();
                assert!(matches!(error, CoreError::WriteConflict { .. }), "{error}");
                assert!(listed.is_empty());
            }
        }
    }

    /// A savepoint names files and reads no rows, so a renamed column, which
    /// reads refuse, does not matter.
    #[tokio::test]
    async fn test_create_savepoint_on_a_table_with_a_renamed_column() {
        let dir = tempfile::tempdir().unwrap();
        let (_, commits) = table_with_commits(dir.path(), 1).await;
        let version = |id: i64, name: &str| {
            serde_json::json!({"version_id": id, "type": "record", "fields": [
                {"id": 0, "name": name, "optional": true, "type": "long"}]})
        };
        let history = serde_json::json!({"schemas": [version(1, "price"), version(2, "value")]});
        let schemas = dir.path().join(crate::schema::history::SCHEMA_HISTORY_DIR);
        std::fs::create_dir_all(&schemas).unwrap();
        let name = format!("{0}_{0}.schemacommit", commits[0]);
        std::fs::write(schemas.join(name), history.to_string()).unwrap();

        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert!(table.ensure_readable_schema_history().await.is_err());
        let created = create_savepoint(&mut table, SavepointOptions::default()).await;
        assert_eq!(created.unwrap().requested_time, commits[0]);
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

    /// The latest commit is before the commits a clean retains after a restore
    /// past them. As in Java, the clean counts while pending too, and only the
    /// latest one does.
    #[tokio::test]
    async fn test_create_savepoint_refused_when_the_latest_clean_retains_later_commits() {
        use apache_avro::types::{Record, Value};
        let schema = apache_avro::Schema::parse_str(
            r#"{"type": "record", "name": "HoodieCleanerPlan", "fields": [
                {"name": "earliestInstantToRetain", "type": ["null", {"type": "record",
                 "name": "HoodieActionInstant", "fields": [
                    {"name": "timestamp", "type": "string"},
                    {"name": "action", "type": "string"},
                    {"name": "state", "type": "string"}]}], "default": null}]}"#,
        )
        .unwrap();
        let plan = |retained: Option<&str>| {
            let retained = match retained {
                Some(retained) => Value::Union(
                    1,
                    Box::new(Value::Record(vec![
                        ("timestamp".into(), retained.into()),
                        ("action".into(), "commit".into()),
                        ("state".into(), "COMPLETED".into()),
                    ])),
                ),
                None => Value::Union(0, Box::new(Value::Null)),
            };
            let mut record = Record::new(&schema).unwrap();
            record.put("earliestInstantToRetain", retained);
            let mut writer = apache_avro::Writer::new(&schema, Vec::new());
            writer.append(record).unwrap();
            writer.into_inner().unwrap()
        };
        const LATER: &str = "29990101000000000";
        for is_completed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (mut table, commits) = table_with_commits(dir.path(), 1).await;
            let timeline = dir.path().join(".hoodie/timeline");
            let clean = |instant: &str, retained: Option<&str>| {
                let requested = timeline.join(format!("{instant}.clean.requested"));
                std::fs::write(requested, plan(retained)).unwrap();
                if is_completed {
                    let completed = timeline.join(format!("{instant}_{instant}.clean"));
                    std::fs::write(completed, b"").unwrap();
                }
            };
            clean("29990101000000001", Some(LATER));
            let refused = create_savepoint(&mut table, SavepointOptions::default()).await;
            let error = refused.unwrap_err();
            assert!(matches!(error, CoreError::InvalidValue(_)), "{error:?}");
            assert!(error.to_string().contains(LATER), "{error}");
            assert!(table.savepoints().await.unwrap().is_empty());

            for (instant, retained) in [
                ("29990101000000002", Some(commits[0].as_str())),
                ("29990101000000003", None),
            ] {
                clean(instant, retained);
                create_savepoint(&mut table, SavepointOptions::default())
                    .await
                    .unwrap();
                delete_savepoint(&mut table, &commits[0]).await.unwrap();
            }
        }
    }

    /// A completed file that is stored although its put reports a failure is a
    /// savepoint, and one that is not stored leaves nothing a retry trips over.
    #[tokio::test]
    async fn test_create_savepoint_when_the_put_of_the_completed_file_fails() {
        use crate::storage::Storage;
        use crate::storage::fault::{FaultyPutStore, PutFault};
        for (fault, is_stored) in [
            (PutFault::LandedThenError, true),
            (PutFault::LandedThenAlreadyExists, true),
            (PutFault::NotLanded, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (mut table, commits) = table_with_commits(dir.path(), 1).await;
            let mut storage = Storage::clone(&table.file_system_view.storage);
            let store = FaultyPutStore::new(storage.object_store.clone(), fault, |path| {
                path.as_ref().ends_with(".savepoint")
            });
            storage.object_store = store.clone();
            table.file_system_view.storage = Arc::new(storage);

            let created = create_savepoint(&mut table, SavepointOptions::default()).await;
            assert!(!store.is_armed());
            assert_eq!(created.is_ok(), is_stored, "{fault:?}: {created:?}");
            let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
            let listed = table.savepoints().await.unwrap();
            match created {
                Ok(savepoint) => assert_eq!(listed, vec![savepoint], "{fault:?}"),
                Err(_) => {
                    assert!(listed.is_empty(), "{fault:?}");
                    let retried = create_savepoint(&mut table, SavepointOptions::default()).await;
                    assert_eq!(retried.unwrap().requested_time, commits[0]);
                }
            }
        }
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

    /// With no clean that deletes a directory, a savepoint of an older commit
    /// lists no partition and reads no more commits than one.
    #[tokio::test]
    async fn test_create_savepoint_requests_do_not_grow_with_the_table() {
        use crate::storage::counting::CountingObjectStore;
        use object_store::local::LocalFileSystem;

        for partitions in [4, 8] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().to_str().unwrap();
            let mut table = Table::create(path)
                .with_table_name("trips")
                .with_record_key_fields(["id"])
                .with_partition_fields(["value"])
                .create()
                .await
                .unwrap();
            let mut commits = Vec::new();
            for value in 0..partitions {
                let written = table.append([rows(value)]).await.unwrap();
                commits.push(written.requested_time.unwrap());
            }
            let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
            let mut table = crate::table::builder::TableBuilder::from_base_uri(path)
                .with_object_store(store)
                .build()
                .await
                .unwrap();
            let options = SavepointOptions {
                instant_time: Some(commits[partitions as usize - 2].clone()),
                ..Default::default()
            };
            create_savepoint(&mut table, options).await.unwrap();
            let (_, commit_reads) = counts.requests_to(".commit");
            let listed = counts.listed_prefixes();
            let partition_lists = listed.iter().filter(|p| !p.contains(".hoodie")).count();
            assert_eq!(
                (partition_lists, commit_reads <= 1),
                (0, true),
                "{partitions} partitions and commits: {partition_lists} partition listings, \
                 {commit_reads} commit reads"
            );
        }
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

        let cleans = cleans_after(&table, &commits[2], &timeline_files)
            .await
            .unwrap();

        let delayed_log = format!(".f1-0_{}.log.1_0-1-1", commits[0]);
        let current = FileSlice::from_file_names("", &base(&commits[2]), [&delayed_log]).unwrap();
        ensure_not_cleaned(&table, &commits[2], &[current], &cleans)
            .await
            .unwrap();
        // The slice left is older than the deleted file, which was the latest.
        let older = FileSlice::from_file_names("", &base(&commits[0]), [""; 0]).unwrap();
        let error = ensure_not_cleaned(&table, &commits[2], &[older], &cleans)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(&base(&commits[1])), "{error}");
    }
}
