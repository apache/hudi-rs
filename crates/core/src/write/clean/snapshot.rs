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
//! Building a [`CleanPlanInput`] from a table: its timeline, the previous
//! clean, pending compaction plans and the file groups of the partitions the
//! plan scans.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::str::FromStr;

use crate::Result;
use crate::error::CoreError;
use crate::file_group::base_file::BaseFile;
use crate::file_group::log_file::LogFile;
use crate::metadata::clean::CleanMetadata;
use crate::metadata::commit::HoodieCommitMetadata;
use crate::metadata::compaction::CompactionPlan;
use crate::table::Table;
use crate::table::listing::FileLister;
use crate::table::partition::{PartitionPruner, is_table_partitioned};
use crate::timeline::instant::Instant;
use crate::write::append::timeline_dir;
use crate::write::clean::planner::{
    CleanPlanInput, FileGroupSnapshot, PartitionSnapshot, PreviousClean, Savepoints, SliceSnapshot,
    TimelineInstant, earliest_commit_to_retain, partitions_to_clean, partitions_written_by,
};
use crate::write::clean::{CleanConfig, CleaningPolicy};
use crate::write::rollback::list_timeline;

/// Actions of Java's commits-and-compaction timeline whose pending instants
/// bound the earliest commit to retain.
const PENDING_WRITE_ACTIONS: &[&str] = &[
    "commit",
    "deltacommit",
    "replacecommit",
    "clustering",
    "compaction",
];

/// Actions whose completed instants are the commits of the table's loaded
/// timeline.
const COMPLETED_WRITE_ACTIONS: &[&str] = &["commit", "deltacommit", "replacecommit"];

/// The input to plan a clean of `table` at `now_millis`, reading only what
/// the plan needs: the commit metadata of the instants an incremental scan
/// covers and the file groups of the partitions it selects.
///
/// # Errors
///
/// Refused, rather than planned unsafely, when the table has a completed
/// savepoint (savepoint metadata is not yet read, so its files could not be
/// kept), a pending log compaction (whose plans are not yet read), or a
/// pending clean (which runs before another is planned). Fails when a commit
/// completed or was removed after the table was loaded, or when the previous clean an
/// incremental scan reads does not decode.
pub(crate) async fn clean_plan_input(table: &Table, now_millis: i64) -> Result<CleanPlanInput> {
    let config = CleanConfig::from_configs(&table.hudi_configs)?;
    let storage = table.storage.clone();
    let timeline_path = timeline_dir(table);
    let listing = list_timeline(&storage, &timeline_path).await?;

    if let Some((ts, _)) = listing
        .completed
        .iter()
        .find(|(_, action)| action == "savepoint")
    {
        return Err(CoreError::Unsupported(format!(
            "cannot plan a clean while savepoint {ts} exists: reading savepoints is not yet \
             implemented, so the files it pins could not be kept"
        )));
    }
    for pending in &listing.pending {
        match pending.action.as_str() {
            "logcompaction" => {
                return Err(CoreError::Unsupported(format!(
                    "cannot plan a clean while log compaction {} is pending: log compaction \
                     plans are not yet read",
                    pending.timestamp
                )));
            }
            "clean" => {
                return Err(CoreError::Unsupported(format!(
                    "clean {} is pending; it must complete before another is planned",
                    pending.timestamp
                )));
            }
            _ => {}
        }
    }

    let completed_commits = &table.timeline.completed_commits;
    let completed_times: HashSet<&str> = completed_commits
        .iter()
        .map(|instant| instant.requested_time.as_str())
        .collect();
    let mut timeline: Vec<TimelineInstant> = completed_commits
        .iter()
        .map(|instant| TimelineInstant {
            requested_time: instant.requested_time.clone(),
            action: instant.action.as_ref().to_string(),
            completed: true,
        })
        .collect();
    timeline.extend(
        listing
            .pending
            .iter()
            .filter(|pending| {
                PENDING_WRITE_ACTIONS.contains(&pending.action.as_str())
                    && !completed_times.contains(pending.timestamp.as_str())
            })
            .map(|pending| TimelineInstant {
                requested_time: pending.timestamp.clone(),
                action: pending.action.clone(),
                completed: false,
            }),
    );

    // Java reads the previous clean only for an incremental scan or a
    // commit cap. The cap reads it leniently, planning uncapped when it does
    // not decode; the incremental scan, reached only with an earliest commit
    // to retain, fails on it. An empty file is read as no previous clean: it
    // only disables the incremental shortcut, so the scan covers more.
    let incremental_reads_clean =
        config.incremental && config.policy != CleaningPolicy::KeepLatestFileVersions;
    let (previous_clean, previous_clean_error) = match table.timeline.listed.latest_clean.as_ref() {
        Some(clean) if incremental_reads_clean || config.max_commits_to_clean.is_some() => {
            match read_previous_clean(table, clean).await {
                Ok(previous) => (previous, None),
                Err(error) => (None, Some(error)),
            }
        }
        _ => (None, None),
    };
    // The plan counts the loaded completed commits, so the timeline must not
    // have gained or lost one since: a commit rolled back or restored away
    // after loading would move the earliest commit to retain later than Java
    // puts it. Archival removes only the oldest, so a loaded commit older than
    // every listed one was archived, not removed.
    let listed_commits: Vec<(&str, &str)> = listing
        .completed
        .iter()
        .filter(|(_, action)| COMPLETED_WRITE_ACTIONS.contains(&action.as_str()))
        .map(|(ts, action)| (ts.as_str(), action.as_str()))
        .collect();
    if let Some((ts, action)) = listed_commits
        .iter()
        .find(|(ts, _)| !completed_times.contains(ts))
    {
        return Err(CoreError::InvalidValue(format!(
            "{action} {ts} completed after the table was loaded; reload the table to plan a \
             clean from one timeline"
        )));
    }
    let listed_times: HashSet<&str> = listed_commits.iter().map(|(ts, _)| *ts).collect();
    // With no commit listed, every loaded one was removed.
    let earliest_listed = listed_times.iter().min().copied();
    if let Some(removed) = completed_commits.iter().find(|instant| {
        !listed_times.contains(instant.requested_time.as_str())
            && earliest_listed.is_none_or(|earliest| instant.requested_time.as_str() > earliest)
    }) {
        return Err(CoreError::InvalidValue(format!(
            "{} {} was removed from the timeline after the table was loaded; reload the \
             table to plan a clean from one timeline",
            removed.action.as_ref(),
            removed.requested_time
        )));
    }

    let mut pending_compactions = HashMap::new();
    for pending in listing.pending.iter().filter(|p| p.action == "compaction") {
        let path = format!("{timeline_path}/{}.compaction.requested", pending.timestamp);
        let plan = CompactionPlan::from_avro_bytes(&storage.get_file_data(&path).await?)?;
        for op in plan.operations.unwrap_or_default() {
            if let (Some(partition), Some(file_id), Some(base)) =
                (op.partition_path, op.file_id, op.base_instant_time)
            {
                pending_compactions.insert((partition, file_id), base);
            }
        }
    }

    let lister = FileLister::new(
        table.hudi_configs.clone(),
        storage.clone(),
        PartitionPruner::empty(),
    );
    let mut input = CleanPlanInput {
        base_path: table.base_url().as_str().to_string(),
        copy_on_write: !table.is_mor(),
        is_partitioned: is_table_partitioned(&table.hudi_configs)?,
        config,
        timeline,
        previous_clean,
        all_partitions: table.all_partition_paths().await?,
        partitions_written: BTreeMap::new(),
        partitions: BTreeMap::new(),
        pending_compactions,
        savepoints: Savepoints::default(),
        now_millis,
        // Java formats the cutoff in the JVM's zone whatever
        // `hoodie.table.timeline.timezone` says; see the field's doc.
        timezone: "LOCAL".to_string(),
    };

    let earliest = earliest_commit_to_retain(&input);
    if let Some(error) = previous_clean_error
        && incremental_reads_clean
        && earliest.is_some()
    {
        return Err(error);
    }
    // The instants an incremental scan reads, from the previous clean's
    // earliest retained commit to this one's.
    if let (Some(earliest), Some(from)) = (
        earliest.as_ref(),
        input
            .previous_clean
            .as_ref()
            .and_then(|clean| clean.earliest_commit_to_retain.clone()),
    ) && input.config.incremental
        && input.config.policy != CleaningPolicy::KeepLatestFileVersions
    {
        for instant in completed_commits.iter().filter(|instant| {
            instant.requested_time >= from && instant.requested_time < earliest.requested_time
        }) {
            let metadata = HoodieCommitMetadata::from_json_map(
                &*table.timeline.get_instant_metadata(instant).await?,
            )?;
            input.partitions_written.insert(
                instant.requested_time.clone(),
                partitions_written_by(instant.action.as_ref(), input.copy_on_write, &metadata),
            );
        }
    }

    let partitions = partitions_to_clean(&input, earliest.as_ref())?;
    if partitions.is_empty() {
        return Ok(input);
    }

    // The group each completed replacecommit replaced, under its latest one.
    let mut replaced_at: HashMap<(String, String), String> = HashMap::new();
    for instant in completed_commits.iter().filter(|i| i.is_replacecommit()) {
        let metadata = HoodieCommitMetadata::from_json_map(
            &*table.timeline.get_instant_metadata(instant).await?,
        )?;
        for (partition, file_id) in metadata.iter_replace_file_ids() {
            replaced_at.insert(
                (partition.clone(), file_id.clone()),
                instant.requested_time.clone(),
            );
        }
    }

    let Some(latest) = completed_commits.last() else {
        return Ok(input);
    };
    let view = table
        .timeline
        .create_view_as_of(&latest.requested_time)
        .await?;
    for partition in partitions {
        let listed = storage.list_files(Some(&partition)).await?;
        // A data file name that does not parse here counts as pending, so it
        // keeps its partition rather than letting it be deleted with it.
        let has_pending_files = listed.iter().any(|file| match data_file_id(&file.name) {
            DataFileId::Parsed(file_id) => !replaced_at.contains_key(&(partition.clone(), file_id)),
            DataFileId::Unparsed => true,
            DataFileId::NotData => false,
        });
        let mut groups = lister.file_groups_from_listing(&partition, listed, &view, None)?;
        view.place_archived_log_files(groups.iter_mut()).await?;
        let file_groups = groups
            .into_iter()
            .map(|group| FileGroupSnapshot {
                replaced_at: replaced_at
                    .get(&(partition.clone(), group.file_id.clone()))
                    .cloned(),
                slices: group
                    .file_slices
                    .values()
                    .map(|slice| SliceSnapshot {
                        base_instant_time: slice.base_instant_time().to_string(),
                        base_file: slice.base_file.as_ref().map(BaseFile::file_name),
                        log_files: slice.log_files.iter().map(LogFile::file_name).collect(),
                    })
                    .collect(),
                file_id: group.file_id,
            })
            .collect();
        input.partitions.insert(
            partition,
            PartitionSnapshot {
                file_groups,
                has_pending_files,
            },
        );
    }
    Ok(input)
}

/// What a partition directory entry is to [`data_file_id`].
#[derive(Debug, PartialEq, Eq)]
pub(super) enum DataFileId {
    /// A base or log file, with its file id.
    Parsed(String),
    /// Named like a data file, but its name does not parse.
    Unparsed,
    /// Anything else, such as the partition metadata file.
    NotData,
}

/// Extensions of Java's `HoodieFileFormat`, which its pending-files check
/// counts as data files.
const JAVA_DATA_FILE_EXTENSIONS: &[&str] =
    &[".parquet", ".log", ".hfile", ".orc", ".lance", ".vortex"];

/// The file id of a data file name, as Java's
/// `FSUtils.getAllDataFilesInPartition` selects them: a name containing
/// `.log`, or one whose last extension is a Hudi file format's.
pub(super) fn data_file_id(name: &str) -> DataFileId {
    let file_id = if name.contains(".log") {
        LogFile::from_str(name).map(|file| file.file_id)
    } else if name
        .rfind('.')
        .is_some_and(|dot| JAVA_DATA_FILE_EXTENSIONS.contains(&&name[dot..]))
    {
        BaseFile::from_str(name).map(|file| file.file_id)
    } else {
        return DataFileId::NotData;
    };
    file_id.map_or(DataFileId::Unparsed, DataFileId::Parsed)
}

/// The previous clean's earliest commit to retain and savepoints; `None`
/// for an empty clean file.
async fn read_previous_clean(table: &Table, clean: &Instant) -> Result<Option<PreviousClean>> {
    let bytes = table.timeline.load_instant_bytes(clean).await?;
    if bytes.is_empty() {
        return Ok(None);
    }
    let metadata = CleanMetadata::from_avro_bytes(&bytes)?;
    Ok(Some(PreviousClean {
        earliest_commit_to_retain: metadata.earliest_commit_to_retain().map(str::to_string),
        savepointed_timestamps: metadata.savepointed_timestamps(),
    }))
}
