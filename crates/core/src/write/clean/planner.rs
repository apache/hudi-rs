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
//! The clean planner proper: a pure function from a [`CleanPlanInput`] to a
//! [`CleanerPlan`], ported rule for rule from Java's `CleanerUtils
//! .getEarliestCommitToRetain`, `CleanPlanner` and `CleanPlanActionExecutor
//! .requestClean`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::Result;
use crate::error::CoreError;
use crate::metadata::clean::{ActionInstant, CleanFileInfo, CleanerPlan, SAVEPOINTED_TIMESTAMPS};
use crate::write::clean::{CleanConfig, CleaningPolicy};
use crate::write::metadata::epoch_millis_to_instant_in;

/// One instant of Java's commits-and-compaction timeline: a commit,
/// deltacommit, replacecommit, clustering or compaction, in any state.
///
/// A completed compaction is a `commit` and a completed clustering a
/// `replacecommit`, as their completed instant files are named.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineInstant {
    /// The instant's requested time.
    pub requested_time: String,
    /// The action its instant files name, such as `commit` or `compaction`.
    pub action: String,
    /// Whether the instant has completed.
    pub completed: bool,
}

/// One committed file slice, by file name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceSnapshot {
    /// The slice's base instant time.
    pub base_instant_time: String,
    /// The base file's name; `None` for a log-only slice.
    pub base_file: Option<String>,
    /// The log files' names.
    pub log_files: Vec<String>,
}

/// A file group and its committed file slices, in any order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileGroupSnapshot {
    /// The file group's id.
    pub file_id: String,
    /// Its committed file slices.
    pub slices: Vec<SliceSnapshot>,
    /// Requested time of the completed replacecommit that replaced the group,
    /// if one on the active timeline did.
    pub replaced_at: Option<String>,
}

/// A partition the plan considers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSnapshot {
    /// Every file group with a committed slice, replaced or not.
    pub file_groups: Vec<FileGroupSnapshot>,
    /// Whether the partition holds a data file of a group no replacecommit
    /// replaced, committed or not (Java `CleanPlanner.hasPendingFiles`). Only
    /// consulted when it has no committed group left, to decide whether the
    /// partition itself may be deleted.
    pub has_pending_files: bool,
}

/// The savepoints a clean must honor and the data files they pin.
///
/// [`Table::savepoints`](crate::table::Table::savepoints) lists the completed
/// savepoints and the crate's savepoint metadata decodes the files each pins,
/// but the snapshot the table builds is not yet wired to them: it refuses a
/// table with a completed savepoint instead of planning with this empty.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Savepoints {
    /// Requested times of the completed savepoints.
    pub timestamps: Vec<String>,
    /// Names of the base and log files any savepoint lists.
    pub file_names: HashSet<String>,
}

/// What the latest completed clean recorded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PreviousClean {
    /// The earliest commit it retained; `None` under
    /// `KEEP_LATEST_FILE_VERSIONS`.
    pub earliest_commit_to_retain: Option<String>,
    /// The savepoints it honored.
    pub savepointed_timestamps: Vec<String>,
}

/// Everything a clean plan is computed from.
#[derive(Debug, Clone)]
pub struct CleanPlanInput {
    /// The table's base path; plans name files by absolute path.
    pub base_path: String,
    /// Whether the table is copy-on-write.
    pub copy_on_write: bool,
    /// Whether the table is partitioned.
    pub is_partitioned: bool,
    /// The clean settings.
    pub config: CleanConfig,
    /// The commits-and-compaction timeline, in any order.
    pub timeline: Vec<TimelineInstant>,
    /// The latest completed clean, if any.
    pub previous_clean: Option<PreviousClean>,
    /// Every partition of the table, for a full scan.
    pub all_partitions: Vec<String>,
    /// For each completed instant an incremental scan covers, keyed by
    /// requested time, the partitions in which it can have left a slice to
    /// clean (Java `CleanPlanner.getPartitionsForInstants`); see
    /// [`partitions_written_by`].
    pub partitions_written: BTreeMap<String, Vec<String>>,
    /// The partitions [`partitions_to_clean`] selects, by path.
    pub partitions: BTreeMap<String, PartitionSnapshot>,
    /// Base instant time of the pending compaction or log compaction
    /// operation on each `(partition, file id)`.
    pub pending_compactions: HashMap<(String, String), String>,
    /// The savepoints to honor.
    pub savepoints: Savepoints,
    /// Epoch millis of the moment the plan is made, for
    /// `KEEP_LATEST_BY_HOURS`.
    pub now_millis: i64,
    /// The zone the `KEEP_LATEST_BY_HOURS` cutoff is formatted in, `UTC` or
    /// `LOCAL`. Java formats it in the JVM's default zone, not the table's
    /// timeline zone (`HoodieInstantTimeGenerator.formatDate`), so a table
    /// built from a [`Table`](crate::table::Table) passes `LOCAL`.
    pub timezone: String,
}

impl CleanPlanInput {
    fn sorted_timeline(&self) -> Vec<&TimelineInstant> {
        let mut instants: Vec<&TimelineInstant> = self.timeline.iter().collect();
        instants.sort_by(|a, b| a.requested_time.cmp(&b.requested_time));
        instants
    }

    /// Java `getCompletedCommitsTimeline`: completed commits, deltacommits
    /// and replacecommits, in requested-time order.
    fn completed_commits(&self) -> Vec<&TimelineInstant> {
        self.sorted_timeline()
            .into_iter()
            .filter(|i| i.completed && is_commit_action(&i.action))
            .collect()
    }

    /// Java `getCommitsTimeline().isBeforeTimelineStarts(ts)`: below the
    /// first instant of the commits timeline, which leaves out pending
    /// compactions.
    fn is_before_timeline_starts(&self, timestamp: &str) -> bool {
        self.timeline
            .iter()
            .filter(|i| i.action != "compaction")
            .map(|i| i.requested_time.as_str())
            .min()
            .is_some_and(|first| timestamp < first)
    }

    /// Java `CleanPlanner.savepointedTimestamps`: recorded in the plan only for
    /// a partitioned table.
    fn recorded_savepoints(&self) -> &[String] {
        if self.is_partitioned {
            &self.savepoints.timestamps
        } else {
            &[]
        }
    }

    fn file_path(&self, partition: &str, file_name: &str) -> String {
        let base = self.base_path.trim_end_matches('/');
        if partition.is_empty() {
            format!("{base}/{file_name}")
        } else {
            format!("{base}/{partition}/{file_name}")
        }
    }
}

fn is_commit_action(action: &str) -> bool {
    matches!(action, "commit" | "deltacommit" | "replacecommit")
}

/// The partitions in which a completed instant can have left a slice to
/// clean, from its commit metadata (Java `CleanPlanner
/// .getPartitionsForInstants`): for a replacecommit the partitions it
/// replaced groups in or wrote to; for a copy-on-write upsert or plain insert
/// committed as `commit` only the partitions where it rewrote an existing file
/// group; otherwise every partition it wrote to.
pub fn partitions_written_by(
    action: &str,
    copy_on_write: bool,
    metadata: &crate::metadata::commit::HoodieCommitMetadata,
) -> Vec<String> {
    let stats = metadata.partition_to_write_stats.as_ref();
    let written = || {
        stats
            .map(|stats| stats.keys().cloned().collect::<Vec<_>>())
            .unwrap_or_default()
    };
    if action == "replacecommit" {
        let mut partitions = metadata.get_partitions_with_replacements();
        partitions.extend(written());
        return partitions;
    }
    let rewrites_only = copy_on_write
        && action == "commit"
        && matches!(
            metadata
                .operation_type
                .as_deref()
                .map(str::to_ascii_lowercase)
                .as_deref(),
            Some(
                "upsert"
                    | "upsert_prepped"
                    | "insert"
                    | "insert_prepped"
                    | "bulk_insert"
                    | "bulk_insert_prepped"
            )
        );
    if !rewrites_only {
        return written();
    }
    stats
        .into_iter()
        .flatten()
        .filter(|(_, stats)| {
            stats.iter().any(|stat| {
                stat.prev_commit
                    .as_deref()
                    .is_some_and(|prev| !prev.eq_ignore_ascii_case("null"))
            })
        })
        .map(|(partition, _)| partition.clone())
        .collect()
}

/// Java `CleanerUtils.getEarliestCommitToRetain`.
pub fn earliest_commit_to_retain(input: &CleanPlanInput) -> Option<TimelineInstant> {
    let timeline = input.sorted_timeline();
    let completed: Vec<&TimelineInstant> =
        timeline.iter().copied().filter(|i| i.completed).collect();
    let config = &input.config;
    let computed = match config.policy {
        CleaningPolicy::KeepLatestCommits if completed.len() > config.commits_retained => {
            let nth = completed
                .get(completed.len() - config.commits_retained)
                .copied();
            match timeline.iter().find(|i| !i.completed) {
                // Never retain from past the earliest pending instant, whose
                // output a retained slice may still be needed to read past.
                Some(pending) => nth.and_then(|nth| {
                    if nth.requested_time <= pending.requested_time {
                        Some(nth)
                    } else {
                        completed
                            .iter()
                            .copied()
                            .rfind(|i| i.requested_time < pending.requested_time)
                    }
                }),
                None => nth,
            }
        }
        CleaningPolicy::KeepLatestByHours => {
            let cutoff = epoch_millis_to_instant_in(
                input.now_millis - config.hours_retained * 3_600_000,
                &input.timezone,
            );
            completed
                .iter()
                .copied()
                .find(|i| i.requested_time.as_str() >= cutoff.as_str())
        }
        _ => None,
    }?;
    // Java caps only against the previous clean's earliest commit to retain,
    // which it reads only when a cap is configured.
    let capped = match (
        config.max_commits_to_clean,
        input
            .previous_clean
            .as_ref()
            .and_then(|clean| clean.earliest_commit_to_retain.as_deref()),
    ) {
        (Some(max), Some(previous)) => {
            let eligible: Vec<&TimelineInstant> = completed
                .iter()
                .copied()
                .filter(|i| {
                    i.requested_time < computed.requested_time
                        && i.requested_time.as_str() >= previous
                })
                .collect();
            usize::try_from(max)
                .ok()
                .and_then(|max| (eligible.len() > max).then(|| eligible[max]))
                .unwrap_or(computed)
        }
        _ => computed,
    };
    Some(capped.clone())
}

/// Java `CleanPlanner.getPartitionPathsToClean`.
pub fn partitions_to_clean(
    input: &CleanPlanInput,
    earliest: Option<&TimelineInstant>,
) -> Result<Vec<String>> {
    match input.config.policy {
        CleaningPolicy::KeepLatestCommits | CleaningPolicy::KeepLatestByHours => {
            let Some(earliest) = earliest else {
                return Ok(Vec::new());
            };
            if input.config.incremental
                && let Some(previous) = input.previous_clean.as_ref().filter(|clean| {
                    clean
                        .earliest_commit_to_retain
                        .as_deref()
                        .is_some_and(|ts| !input.is_before_timeline_starts(ts))
                })
            {
                let current: HashSet<&str> = input
                    .savepoints
                    .timestamps
                    .iter()
                    .map(String::as_str)
                    .collect();
                let savepoint_removed = previous
                    .savepointed_timestamps
                    .iter()
                    .any(|ts| !current.contains(ts.as_str()));
                if !savepoint_removed {
                    let from = previous.earliest_commit_to_retain.as_deref().unwrap_or("");
                    let mut partitions = BTreeSet::new();
                    for instant in input.completed_commits() {
                        let ts = instant.requested_time.as_str();
                        if ts >= from && ts < earliest.requested_time.as_str() {
                            let written = input.partitions_written.get(ts).ok_or_else(|| {
                                CoreError::InvalidValue(format!(
                                    "clean plan input lacks the partitions instant {ts} wrote"
                                ))
                            })?;
                            partitions.extend(written.iter().cloned());
                        }
                    }
                    return Ok(partitions.into_iter().collect());
                }
            }
            full_scan_partitions(input)
        }
        CleaningPolicy::KeepLatestFileVersions => full_scan_partitions(input),
    }
}

/// Java `CleanPlanner.getPartitionPathsForFullCleaning`.
fn full_scan_partitions(input: &CleanPlanInput) -> Result<Vec<String>> {
    let Some(selected) = input.config.partition_filter_selected.as_ref() else {
        return Ok(input.all_partitions.clone());
    };
    if input.config.incremental {
        return Err(CoreError::InvalidValue(
            "hoodie.clean.partition.filter.selected cannot be used with incremental cleaning \
             (hoodie.clean.incremental.enabled)"
                .to_string(),
        ));
    }
    Ok(input
        .all_partitions
        .iter()
        .filter(|partition| selected.contains(partition))
        .cloned()
        .collect())
}

struct PartitionPlan {
    delete_partition: bool,
    files: Vec<CleanFileInfo>,
}

impl CleanPlanInput {
    fn is_savepointed(&self, slice: &SliceSnapshot) -> bool {
        slice
            .base_file
            .iter()
            .chain(slice.log_files.iter())
            .any(|name| self.savepoints.file_names.contains(name))
    }

    /// Java `isFileSliceNeededForPendingMajorOrMinorCompaction`: a slice at or
    /// after the base instant of its group's pending (log) compaction.
    fn is_needed_for_pending_compaction(
        &self,
        partition: &str,
        file_id: &str,
        slice: &SliceSnapshot,
    ) -> bool {
        self.pending_compactions
            .get(&(partition.to_string(), file_id.to_string()))
            .is_some_and(|base| slice.base_instant_time.as_str() >= base.as_str())
    }

    fn slice_files(&self, partition: &str, slice: &SliceSnapshot) -> Vec<CleanFileInfo> {
        slice
            .base_file
            .iter()
            .chain(slice.log_files.iter())
            .map(|name| CleanFileInfo {
                file_path: Some(self.file_path(partition, name)),
                is_bootstrap_base_file: Some(false),
            })
            .collect()
    }

    /// Java `getReplacedFilesEligibleToClean`: every slice of a group replaced
    /// before `before` (any replaced group when `None`) that no savepoint pins.
    fn replaced_files(
        &self,
        partition: &str,
        snapshot: &PartitionSnapshot,
        before: Option<&str>,
    ) -> Vec<CleanFileInfo> {
        snapshot
            .file_groups
            .iter()
            .filter(|group| {
                group
                    .replaced_at
                    .as_deref()
                    .is_some_and(|at| before.is_none_or(|before| at < before))
            })
            .flat_map(|group| sorted_slices(group))
            .filter(|slice| !self.is_savepointed(slice))
            .flat_map(|slice| self.slice_files(partition, slice))
            .collect()
    }
}

/// A group's slices newest first, as Java's file group iterates them.
fn sorted_slices(group: &FileGroupSnapshot) -> Vec<&SliceSnapshot> {
    let mut slices: Vec<&SliceSnapshot> = group.slices.iter().collect();
    slices.sort_by(|a, b| b.base_instant_time.cmp(&a.base_instant_time));
    slices
}

fn active_groups(snapshot: &PartitionSnapshot) -> impl Iterator<Item = &FileGroupSnapshot> {
    snapshot
        .file_groups
        .iter()
        .filter(|group| group.replaced_at.is_none())
}

/// Java `getFilesToCleanKeepingLatestCommits`, which `KEEP_LATEST_BY_HOURS`
/// also runs, with no commits retained.
fn keeping_latest_commits(
    input: &CleanPlanInput,
    partition: &str,
    snapshot: &PartitionSnapshot,
    commits_retained: usize,
    earliest: Option<&TimelineInstant>,
) -> PartitionPlan {
    let mut plan = PartitionPlan {
        delete_partition: false,
        files: Vec::new(),
    };
    let Some(earliest) = earliest else {
        return plan;
    };
    if input.completed_commits().len() <= commits_retained {
        return plan;
    }
    let earliest = earliest.requested_time.as_str();
    plan.files
        .extend(input.replaced_files(partition, snapshot, Some(earliest)));
    for group in active_groups(snapshot) {
        let slices = sorted_slices(group);
        let Some(latest) = slices.first().map(|s| s.base_instant_time.as_str()) else {
            continue;
        };
        // The version a query that started before the earliest retained
        // commit may still be reading.
        let latest_before_earliest = slices
            .iter()
            .map(|s| s.base_instant_time.as_str())
            .find(|base| *base < earliest);
        for slice in &slices {
            let base = slice.base_instant_time.as_str();
            if input.is_savepointed(slice) || base == latest || Some(base) == latest_before_earliest
            {
                continue;
            }
            if !input.is_needed_for_pending_compaction(partition, &group.file_id, slice)
                && base < earliest
            {
                plan.files.extend(input.slice_files(partition, slice));
            }
        }
    }
    plan.delete_partition = active_groups(snapshot).next().is_none()
        && !snapshot.has_pending_files
        && !snapshot.file_groups.iter().any(|group| {
            group
                .replaced_at
                .as_deref()
                .is_some_and(|at| at >= earliest)
        });
    plan
}

/// Java `getFilesToCleanKeepingLatestVersions`.
fn keeping_latest_versions(
    input: &CleanPlanInput,
    partition: &str,
    snapshot: &PartitionSnapshot,
) -> PartitionPlan {
    // A replaced group is eligible in full, whatever its version count.
    let mut files = input.replaced_files(partition, snapshot, None);
    for group in active_groups(snapshot) {
        let mut keep = input.config.file_versions_retained as i64;
        if input
            .pending_compactions
            .contains_key(&(partition.to_string(), group.file_id.clone()))
        {
            // The slice the pending compaction reads is kept on top of these.
            keep -= 1;
        }
        let slices = sorted_slices(group).into_iter().filter(|slice| {
            !input.is_needed_for_pending_compaction(partition, &group.file_id, slice)
        });
        for slice in slices.skip(keep.max(0) as usize) {
            if !input.is_savepointed(slice) {
                files.extend(input.slice_files(partition, slice));
            }
        }
    }
    PartitionPlan {
        delete_partition: active_groups(snapshot).next().is_none() && !snapshot.has_pending_files,
        files,
    }
}

fn plan_partition(
    input: &CleanPlanInput,
    partition: &str,
    earliest: Option<&TimelineInstant>,
) -> Result<PartitionPlan> {
    let snapshot = input.partitions.get(partition).ok_or_else(|| {
        CoreError::InvalidValue(format!("clean plan input lacks partition '{partition}'"))
    })?;
    Ok(match input.config.policy {
        CleaningPolicy::KeepLatestCommits => keeping_latest_commits(
            input,
            partition,
            snapshot,
            input.config.commits_retained,
            earliest,
        ),
        CleaningPolicy::KeepLatestByHours => {
            keeping_latest_commits(input, partition, snapshot, 0, earliest)
        }
        CleaningPolicy::KeepLatestFileVersions => {
            keeping_latest_versions(input, partition, snapshot)
        }
    })
}

/// Plan a clean of the table `input` describes, as Java's
/// `CleanPlanActionExecutor.requestClean` does.
///
/// The plan is returned whether or not it deletes anything; Java writes only
/// one that does ([`CleanerPlan::has_work`]).
pub fn plan_clean(input: &CleanPlanInput) -> Result<CleanerPlan> {
    let earliest = earliest_commit_to_retain(input);
    let partitions = partitions_to_clean(input, earliest.as_ref())?;
    let mut extra_metadata = HashMap::new();
    if !input.recorded_savepoints().is_empty() {
        extra_metadata.insert(
            SAVEPOINTED_TIMESTAMPS.to_string(),
            input.recorded_savepoints().join(","),
        );
    }
    let earliest_instant = earliest.as_ref().map(|instant| ActionInstant {
        timestamp: instant.requested_time.clone(),
        action: instant.action.clone(),
        state: "COMPLETED".to_string(),
    });
    let last_completed = input
        .completed_commits()
        .last()
        .map(|instant| instant.requested_time.clone())
        .unwrap_or_default();
    if partitions.is_empty() {
        // Java's empty plan leaves the deprecated map and the partitions to
        // delete unset, and records the last completed commit only alongside
        // an earliest commit to retain.
        return Ok(CleanerPlan {
            last_completed_commit_timestamp: if earliest_instant.is_some() {
                last_completed
            } else {
                String::new()
            },
            earliest_instant_to_retain: earliest_instant,
            policy: input.config.policy.as_str().to_string(),
            files_to_be_deleted_per_partition: None,
            version: Some(CleanerPlan::LATEST_VERSION),
            file_paths_to_be_deleted_per_partition: Some(BTreeMap::new()),
            partitions_to_be_deleted: None,
            extra_metadata: Some(extra_metadata),
        });
    }
    let mut files_per_partition = BTreeMap::new();
    let mut partitions_to_delete = Vec::new();
    for partition in &partitions {
        let plan = plan_partition(input, partition, earliest.as_ref())?;
        if !plan.files.is_empty() {
            let mut files = plan.files;
            files.sort();
            files_per_partition.insert(partition.clone(), files);
        }
        if plan.delete_partition {
            partitions_to_delete.push(partition.clone());
        }
    }
    Ok(CleanerPlan {
        earliest_instant_to_retain: earliest_instant,
        last_completed_commit_timestamp: last_completed,
        policy: input.config.policy.as_str().to_string(),
        files_to_be_deleted_per_partition: Some(HashMap::new()),
        version: Some(CleanerPlan::LATEST_VERSION),
        file_paths_to_be_deleted_per_partition: Some(files_per_partition),
        partitions_to_be_deleted: Some(partitions_to_delete),
        extra_metadata: Some(extra_metadata),
    })
}
