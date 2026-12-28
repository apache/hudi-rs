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
//! Timeline archival into the LSM history timeline (Java `TimelineArchiverV2`
//! + `LSMTimelineWriter`).
//!
//! When the active timeline holds more than `hoodie.keep.max.commits`
//! completed commits, the oldest are archived down to `hoodie.keep.min.commits`:
//! written as one level-0 parquet of `HoodieLSMTimelineInstant` rows under
//! `{timeline}/{hoodie.timeline.history.path}/`, registered in a new `manifest_{N}` (JSON) pointed at
//! by `_version_`, then removed from the active timeline (pending fencing
//! files first, completed files after — Java's ordering). Runs inside the
//! completion critical section (user design; Java runs it post-commit).
//!
//! LSM level compaction (merging L0 files into L1+) is not yet implemented —
//! readers are unaffected since every file stays manifest-listed.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, Int32Array, RecordBatch, StringArray};

use crate::Result;
use crate::error::CoreError;
use crate::storage::Storage;
use crate::timeline::lsm_tree::{
    LsmFileEntry, LsmManifest, archived_completion_times, lsm_instant_schema, read_manifest,
};
use crate::util::concurrency::{TIMELINE_READ_CONCURRENCY, bounded_in_order};
use crate::write::rollback::action_from_fencing_name;

/// Java `hoodie.keep.min.commits` default.
const DEFAULT_KEEP_MIN_COMMITS: usize = 20;
/// Java `hoodie.keep.max.commits` default.
const DEFAULT_KEEP_MAX_COMMITS: usize = 30;

/// `hoodie.keep.min.commits` and `hoodie.keep.max.commits`. Min must be at
/// least 1, or archival would take the commit that just completed and leave no
/// active commit for readers to admit files by, and max must not be below min.
pub(crate) fn validated_keep_range(
    hudi_configs: &crate::config::HudiConfigs,
) -> Result<(usize, usize)> {
    let options = hudi_configs.as_options();
    let parse = |key: &str, default: usize| -> Result<usize> {
        options.get(key).map_or(Ok(default), |value| {
            value
                .parse()
                .map_err(|_| CoreError::Write(format!("{key}={value} is not a commit count")))
        })
    };
    let min_keep = parse("hoodie.keep.min.commits", DEFAULT_KEEP_MIN_COMMITS)?;
    let max_keep = parse("hoodie.keep.max.commits", DEFAULT_KEEP_MAX_COMMITS)?;
    if min_keep == 0 || max_keep < min_keep {
        return Err(CoreError::Write(format!(
            "hoodie.keep.min.commits={min_keep} must be at least 1 and at most hoodie.keep.max.commits={max_keep}"
        )));
    }
    Ok((min_keep, max_keep))
}

/// Java `hoodie.archive.automatic` (default `true`): when `false`, writes
/// skip timeline archival entirely (Java's `autoArchiveOnCommit` early
/// return), so completed commits stay on the active timeline past
/// `hoodie.keep.max.commits` until archival is run some other way.
pub(crate) fn archive_automatic_enabled(hudi_configs: &crate::config::HudiConfigs) -> bool {
    // Java semantics: unset defaults to true; when set, the value is
    // compared case-insensitively and anything other than "true" is false
    // (as in write/create.rs), so e.g. "True" still enables archival
    // instead of erroring after the commit is written.
    match hudi_configs.as_options().get("hoodie.archive.automatic") {
        None => true,
        Some(value) => value.trim().eq_ignore_ascii_case("true"),
    }
}

/// The earliest replacecommit or clustering instant archival keeps (Java
/// `ClusteringUtils.getEarliestInstantToRetainForClustering`). A replace
/// instant's metadata is what hides the file groups it replaced, so it may be
/// archived only once a clean deleted them: that is, below the latest clean's
/// earliest commit to retain (or, with no such commit under
/// `KEEP_LATEST_FILE_VERSIONS`, the clean's own instant), or below the
/// earliest savepoint that clean kept replaced files for. With no completed
/// clean, the earliest replace instant is kept. Pending replace and clustering
/// instants count too.
async fn earliest_replace_to_retain(
    storage: &Storage,
    timeline_dir: &str,
    completed: &[CompletedInstant],
    fencing_by_instant: &HashMap<String, Vec<String>>,
    keeps_latest_file_versions: bool,
) -> Result<Option<String>> {
    let mut replace_times: Vec<&str> = completed
        .iter()
        .filter(|c| c.action == "replacecommit")
        .map(|c| c.requested.as_str())
        .chain(
            fencing_by_instant
                .iter()
                .filter(|(ts, names)| {
                    names.iter().any(|name| {
                        matches!(
                            action_from_fencing_name(name, ts).as_str(),
                            "replacecommit" | "clustering"
                        )
                    })
                })
                .map(|(ts, _)| ts.as_str()),
        )
        .collect();
    replace_times.sort_unstable();
    let Some(&first_replace) = replace_times.first() else {
        return Ok(None);
    };
    let Some(clean) = completed
        .iter()
        .filter(|c| c.action == "clean")
        .max_by(|a, b| a.requested.cmp(&b.requested))
    else {
        return Ok(Some(first_replace.to_string()));
    };
    // Java reads the plan of the clean, not its completed metadata.
    let plan_path = format!("{timeline_dir}/{}.clean.requested", clean.requested);
    let plan = crate::metadata::clean::CleanerPlan::from_avro_bytes(
        &storage.get_file_data(&plan_path).await?,
    )
    .map_err(|e| {
        CoreError::Timeline(format!(
            "cannot read the plan of clean {} in '{plan_path}': {e}",
            clean.requested
        ))
    })?;
    let earliest_to_retain = plan
        .earliest_instant_to_retain
        .as_ref()
        .map(|instant| instant.timestamp.as_str())
        .filter(|ts| !ts.is_empty());
    // Only the earliest commit to retain and the extra metadata are read, so
    // a plan whose files this build would refuse to delete still bounds
    // archival. Java's upgrade of a version 1 plan drops its extra metadata.
    let earliest_savepoint = plan
        .extra_metadata
        .as_ref()
        .filter(|_| plan.version != Some(1))
        .and_then(|metadata| metadata.get(crate::metadata::clean::SAVEPOINTED_TIMESTAMPS))
        .and_then(|timestamps| timestamps.split(',').min())
        .filter(|ts| !ts.is_empty());
    let replaced_savepoint = match (earliest_to_retain, earliest_savepoint) {
        (Some(retain), Some(savepoint)) if !keeps_latest_file_versions && retain > savepoint => {
            completed
                .iter()
                .any(|c| {
                    c.action == "replacecommit"
                        && c.requested.as_str() >= savepoint
                        && c.requested.as_str() <= retain
                })
                .then_some(savepoint)
        }
        _ => None,
    };
    let lower_bound = replaced_savepoint
        .or(earliest_to_retain)
        .unwrap_or(clean.requested.as_str());
    Ok(replace_times
        .into_iter()
        .find(|ts| *ts >= lower_bound)
        .map(str::to_string))
}

/// Java `hoodie.timeline.manifest.retained.versions` default.
const RETAINED_MANIFEST_VERSIONS: i64 = 3;

#[derive(Debug, Clone)]
struct CompletedInstant {
    requested: String,
    completion: String,
    action: String,
    file_name: String,
}

/// Archive the timeline at `timeline_dir` into `history_dir` if it exceeds
/// `max_keep` completed commits, retaining the newest `min_keep`.
/// `metadata_timeline_dir` is the metadata table's active timeline, when the
/// table has one.
#[cfg(test)]
pub(crate) async fn archive_timeline_if_needed(
    storage: &Storage,
    timeline_dir: &str,
    history_dir: &str,
    metadata_timeline_dir: Option<&str>,
    min_keep: usize,
    max_keep: usize,
) -> Result<()> {
    archive_timeline_for_policy(
        storage,
        timeline_dir,
        history_dir,
        metadata_timeline_dir,
        min_keep,
        max_keep,
        false,
    )
    .await
}

/// Whether the table's `hoodie.clean.policy` is `KEEP_LATEST_FILE_VERSIONS`,
/// which decides whether archival honors a savepoint a clean kept replaced
/// files for (Java `ClusteringUtils.getEarliestReplacedSavepointInClean`).
pub(crate) fn keeps_latest_file_versions(hudi_configs: &crate::config::HudiConfigs) -> bool {
    // A policy that does not parse fails the clean that reads it; archival
    // then has no clean of that policy to honor.
    crate::write::clean::resolved_policy(hudi_configs)
        .is_ok_and(|policy| policy == crate::write::clean::CleaningPolicy::KeepLatestFileVersions)
}

/// [`archive_timeline_if_needed`] for a table whose clean policy is
/// `KEEP_LATEST_FILE_VERSIONS` when `keeps_latest_file_versions`.
pub(crate) async fn archive_timeline_for_policy(
    storage: &Storage,
    timeline_dir: &str,
    history_dir: &str,
    metadata_timeline_dir: Option<&str>,
    min_keep: usize,
    max_keep: usize,
    keeps_latest_file_versions: bool,
) -> Result<()> {
    let listed = match storage.list_files(Some(timeline_dir)).await {
        Ok(files) => files,
        Err(crate::storage::error::StorageError::ObjectStoreError(
            object_store::Error::NotFound { .. },
        )) => return Ok(()),
        Err(error) => return Err(error.into()),
    };

    let mut completed: Vec<CompletedInstant> = Vec::new();
    let mut fencing_by_instant: HashMap<String, Vec<String>> = HashMap::new();
    let mut earliest_pending: Option<String> = None;
    for file in &listed {
        let name = &file.name;
        let Some(first) = name.chars().next() else {
            continue;
        };
        if !first.is_ascii_digit() {
            continue;
        }
        let requested: String = name.chars().take_while(char::is_ascii_digit).collect();
        if name.ends_with(".requested") || name.ends_with(".inflight") {
            fencing_by_instant
                .entry(requested.clone())
                .or_default()
                .push(name.clone());
            continue;
        }
        // Completed layout-v2 name: `{req}_{comp}.{action}`.
        let Some((stem, action)) = name.rsplit_once('.') else {
            continue;
        };
        let Some((req, comp)) = stem.split_once('_') else {
            continue;
        };
        completed.push(CompletedInstant {
            requested: req.to_string(),
            completion: comp.to_string(),
            action: action.to_string(),
            file_name: name.clone(),
        });
        let _ = requested;
    }
    // Pending = fenced without a completed file. Only write actions count
    // (Java's `getWriteTimeline`): a pending clean or rollback writes no data
    // files a reader could mistake for committed.
    let completed_set: std::collections::HashSet<&str> =
        completed.iter().map(|c| c.requested.as_str()).collect();
    for (ts, names) in &fencing_by_instant {
        let is_write_action = names.iter().any(|name| {
            matches!(
                action_from_fencing_name(name, ts).as_str(),
                "" | "commit"
                    | "deltacommit"
                    | "compaction"
                    | "logcompaction"
                    | "replacecommit"
                    | "clustering"
            )
        });
        if is_write_action
            && !completed_set.contains(ts.as_str())
            && earliest_pending.as_ref().is_none_or(|e| ts < e)
        {
            earliest_pending = Some(ts.clone());
        }
    }

    completed.sort_by(|a, b| a.requested.cmp(&b.requested));
    let is_commit_action =
        |action: &str| matches!(action, "commit" | "deltacommit" | "replacecommit");
    // Retain the last completed commit before the earliest pending instant
    // (Java `completedCommitBeforeEarliestPendingInstant`): the reader treats
    // everything below the earliest active commit as committed, and pending
    // compaction/clustering instants do not count as commits there, so
    // archiving up to the pending instant would make its partial output
    // readable.
    let retain_from_pending = earliest_pending.map(|pending| {
        completed
            .iter()
            .filter(|c| is_commit_action(&c.action) && c.requested < pending)
            .map(|c| c.requested.clone())
            .next_back()
            .unwrap_or(pending)
    });
    // A savepoint pins its commit and everything after it: archiving past one
    // would discard the very files the savepoint exists to retain (Java's
    // TimelineArchiverV2 stops at the first savepoint unless
    // hoodie.archive.beyond.savepoint, default false).
    let earliest_savepoint = completed
        .iter()
        .filter(|c| c.action == "savepoint")
        .map(|c| c.requested.clone())
        .min();
    let commit_count = completed
        .iter()
        .filter(|c| is_commit_action(&c.action))
        .count();
    if commit_count <= max_keep {
        return Ok(());
    }
    let retain_for_replace = earliest_replace_to_retain(
        storage,
        timeline_dir,
        &completed,
        &fencing_by_instant,
        keeps_latest_file_versions,
    )
    .await?;
    // Java's metadata archiver keeps only the instants of active data commits,
    // and both readers skip a log block whose instant is on neither active
    // timeline. A commit that completed after the latest metadata compaction
    // has its records in log files only, so it stays (Java TimelineArchiverV2).
    let retain_from_metadata = match metadata_timeline_dir {
        Some(dir) => {
            let Some(compaction) = latest_metadata_compaction(storage, dir).await? else {
                return Ok(());
            };
            completed
                .iter()
                .find(|c| {
                    is_commit_action(&c.action)
                        && c.completion > compaction
                        && c.requested != compaction
                })
                .map(|c| c.requested.clone())
        }
        None => None,
    };
    let retain_from = [
        retain_from_pending,
        retain_for_replace,
        earliest_savepoint,
        retain_from_metadata,
    ]
    .into_iter()
    .flatten()
    .min();

    // Archive the oldest commits down to `min_keep`, but never at or past
    // `retain_from`; sweep along non-commit actions (rollbacks) up to the
    // newest archived commit.
    let mut commits_to_archive = commit_count - min_keep;
    let mut max_archived_commit: Option<String> = None;
    let mut to_archive: Vec<CompletedInstant> = Vec::new();
    for instant in &completed {
        if let Some(bound) = &retain_from
            && instant.requested.as_str() >= bound.as_str()
        {
            break;
        }
        if is_commit_action(&instant.action) {
            if commits_to_archive == 0 {
                break;
            }
            commits_to_archive -= 1;
            max_archived_commit = Some(instant.requested.clone());
            to_archive.push(instant.clone());
        } else if instant.action == "savepoint" {
            // A savepoint must never be swept along as an incidental
            // non-commit action; it also shares its commit's instant time, so
            // the fencing-file deletion below must not reach it.
            break;
        } else {
            to_archive.push(instant.clone());
        }
    }
    // Trim trailing non-commit instants newer than the last archived commit.
    if let Some(max_commit) = &max_archived_commit {
        to_archive.retain(|i| i.requested.as_str() <= max_commit.as_str());
    } else {
        return Ok(());
    }
    if to_archive.is_empty() {
        return Ok(());
    }

    // A retry after the active files failed to go finds some of its instants
    // already in the history; publish only the rest, so none appears twice.
    let (current_version, mut manifest) = read_manifest(storage, history_dir).await?;
    let archived = archived_completion_times(
        storage,
        history_dir,
        &manifest,
        &to_archive[0].requested,
        &to_archive[to_archive.len() - 1].requested,
    )
    .await?;
    let to_publish: Vec<&CompletedInstant> = to_archive
        .iter()
        .filter(|instant| !archived.contains_key(&instant.requested))
        .collect();

    // The reads run under the commit lock. Bound the in-flight requests while
    // keeping archive rows in instant order.
    let contents = bounded_in_order(&to_publish, TIMELINE_READ_CONCURRENCY, |&instant| {
        let fencing = fencing_by_instant
            .get(&instant.requested)
            .map(Vec::as_slice)
            .unwrap_or_default();
        read_archival_instant(storage, timeline_dir, instant, fencing)
    })
    .await?;

    let mut instant_times = Vec::new();
    let mut completion_times = Vec::new();
    let mut actions = Vec::new();
    let mut metadata_bytes = Vec::new();
    let mut plan_bytes = Vec::new();
    for (instant, (metadata, plan)) in to_publish.iter().zip(contents) {
        instant_times.push(instant.requested.clone());
        completion_times.push(instant.completion.clone());
        actions.push(instant.action.clone());
        metadata_bytes.push(Some(metadata));
        plan_bytes.push(plan);
    }

    if let (Some(first), Some(last)) = (to_publish.first(), to_publish.last()) {
        let parquet_name = format!("{}_{}_0.parquet", first.requested, last.requested);
        publish_lsm_file(
            storage,
            history_dir,
            current_version,
            &mut manifest,
            parquet_name,
            write_lsm_parquet(
                &instant_times,
                &completion_times,
                &actions,
                &metadata_bytes,
                &plan_bytes,
            )?,
        )
        .await?;
    }

    // Remove archived instants from the active timeline: every fencing file
    // first, in one batch, completed files after. Fencing files may go in any
    // order, since each archived instant keeps its completed file meanwhile and
    // reads as completed. A fencing file that survives stops archival before
    // any completed file goes, since an instant with fencing files and no
    // completed file reads as a failed write to roll back.
    let fencing_files = to_archive
        .iter()
        .filter_map(|instant| fencing_by_instant.get(&instant.requested))
        .flatten()
        .map(|fencing| format!("{timeline_dir}/{fencing}"))
        .collect();
    storage.delete_files(fencing_files).await?;
    // Completed files go in ascending order and stop at the first failure
    // (Java TimelineArchiverV2), so the survivors are the newest instants and
    // a retry never archives a set that skips a published instant.
    for instant in &to_archive {
        storage
            .delete_file(&format!("{timeline_dir}/{}", instant.file_name))
            .await?;
    }
    Ok(())
}

/// The requested time of the latest compaction completed on the metadata
/// table's timeline, a `commit` on this merge-on-read table.
async fn latest_metadata_compaction(
    storage: &Storage,
    metadata_timeline_dir: &str,
) -> Result<Option<String>> {
    let listed = match storage.list_files(Some(metadata_timeline_dir)).await {
        Ok(files) => files,
        Err(crate::storage::error::StorageError::ObjectStoreError(
            object_store::Error::NotFound { .. },
        )) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    Ok(latest_completed_compaction(
        listed.iter().map(|file| file.name.as_str()),
    ))
}

/// The requested time of the latest completed compaction among the metadata
/// table's timeline file names.
pub(crate) fn latest_completed_compaction<'a>(
    names: impl IntoIterator<Item = &'a str>,
) -> Option<String> {
    let is_instant_time =
        |time: &str| matches!(time.len(), 14 | 17) && time.bytes().all(|b| b.is_ascii_digit());
    names
        .into_iter()
        .filter_map(|name| {
            let (stem, action) = name.rsplit_once('.')?;
            let (requested, completed) = stem.split_once('_')?;
            (matches!(action, "commit" | "replacecommit")
                && is_instant_time(requested)
                && is_instant_time(completed))
            .then(|| requested.to_string())
        })
        .max()
}

// The plan belongs to the action the instant was requested as. Replace and
// clustering prefer the inflight plan, like Java's createLSMTimelineInstant.
async fn read_archival_instant(
    storage: &Storage,
    timeline_dir: &str,
    instant: &CompletedInstant,
    fencing: &[String],
) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
    let metadata = storage
        .get_file_data(&format!("{timeline_dir}/{}", instant.file_name))
        .await?;
    let requested = fencing.iter().find(|name| name.ends_with(".requested"));
    let inflight = fencing.iter().find(|name| name.ends_with(".inflight"));
    let pending_action = requested
        .or(inflight)
        .map(|name| action_from_fencing_name(name, &instant.requested))
        .unwrap_or_default();
    let plan_files = match pending_action.as_str() {
        "replacecommit" | "clustering" => vec![inflight, requested],
        "clean" | "compaction" | "logcompaction" => vec![requested],
        _ => Vec::new(),
    };
    // The plan's file is deleted once archived, so only a missing file
    // may archive without it; any other read error aborts for a retry.
    let mut plan = None;
    for name in plan_files.into_iter().flatten() {
        match storage
            .get_file_data(&format!("{timeline_dir}/{name}"))
            .await
        {
            Ok(bytes) if !bytes.is_empty() => {
                plan = Some(bytes.to_vec());
                break;
            }
            Ok(_)
            | Err(crate::storage::error::StorageError::ObjectStoreError(
                object_store::Error::NotFound { .. },
            )) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok((metadata.to_vec(), plan))
}

/// Writes one level-0 file, then publishes it: manifest_{N+1}, then
/// `_version_` (Java order).
async fn publish_lsm_file(
    storage: &Storage,
    history_dir: &str,
    current_version: i64,
    manifest: &mut LsmManifest,
    parquet_name: String,
    parquet: Vec<u8>,
) -> Result<()> {
    let parquet_len = parquet.len() as i64;
    storage
        .put_file(&format!("{history_dir}/{parquet_name}"), parquet)
        .await?;
    manifest.files.push(LsmFileEntry {
        file_name: parquet_name,
        file_len: parquet_len,
    });
    let next_version = current_version + 1;
    let manifest_json = serde_json::to_vec(&manifest)
        .map_err(|e| CoreError::Timeline(format!("serialize LSM manifest: {e}")))?;
    storage
        .put_file(
            &format!("{history_dir}/manifest_{next_version}"),
            manifest_json,
        )
        .await?;
    storage
        .put_file(
            &format!("{history_dir}/_version_"),
            next_version.to_string().into_bytes(),
        )
        .await?;
    // Retain only the last N manifest versions; each publish retires one, so
    // older ones went in earlier runs. A failed delete only leaves a stale
    // manifest that `_version_` no longer names.
    let stale = next_version - RETAINED_MANIFEST_VERSIONS;
    if stale > 0 {
        let _ = storage
            .delete_file(&format!("{history_dir}/manifest_{stale}"))
            .await;
    }
    Ok(())
}

fn write_lsm_parquet(
    instant_times: &[String],
    completion_times: &[String],
    actions: &[String],
    metadata: &[Option<Vec<u8>>],
    plans: &[Option<Vec<u8>>],
) -> Result<Vec<u8>> {
    let schema = lsm_instant_schema();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(
                instant_times.iter().map(String::as_str).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                completion_times
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                actions.iter().map(String::as_str).collect::<Vec<_>>(),
            )),
            Arc::new(BinaryArray::from(
                metadata
                    .iter()
                    .map(|m| m.as_deref())
                    .collect::<Vec<Option<&[u8]>>>(),
            )),
            Arc::new(BinaryArray::from(
                plans
                    .iter()
                    .map(|p| p.as_deref())
                    .collect::<Vec<Option<&[u8]>>>(),
            )),
            Arc::new(Int32Array::from(vec![1; instant_times.len()])),
        ],
    )?;
    let mut out = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut out, schema, None)
        .map_err(|e| CoreError::Timeline(format!("create LSM parquet writer: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| CoreError::Timeline(format!("write LSM parquet: {e}")))?;
    writer
        .close()
        .map_err(|e| CoreError::Timeline(format!("close LSM parquet: {e}")))?;
    Ok(out)
}

#[cfg(test)]
mod lifecycle_tests {
    use crate::table::Table;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn batch(id: &str, v: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![id])) as ArrayRef,
                Arc::new(Int64Array::from(vec![v])),
            ],
        )
        .unwrap()
    }

    /// Java `ClusteringUtils.getEarliestInstantToRetainForClustering`: the
    /// earliest replace instant is kept without a clean; with one, the first
    /// at or after the clean's earliest commit to retain, or after the
    /// earliest savepoint it kept replaced files for unless the policy is
    /// `KEEP_LATEST_FILE_VERSIONS`.
    #[tokio::test]
    async fn test_earliest_replace_to_retain_follows_the_latest_clean() {
        use super::{CompletedInstant, earliest_replace_to_retain};
        use crate::config::HudiConfigs;
        use crate::metadata::clean::{ActionInstant, CleanerPlan, SAVEPOINTED_TIMESTAMPS};
        use crate::storage::Storage;
        use object_store::local::LocalFileSystem;
        use std::collections::HashMap;
        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        let storage = Storage::new_with_object_store(
            url::Url::from_directory_path(dir.path()).unwrap(),
            Arc::new(LocalFileSystem::new()),
            Arc::new(HudiConfigs::empty()),
        );
        let ts = |i: u32| format!("2026010100000000{i}");
        let instant = |i: u32, action: &str| CompletedInstant {
            requested: ts(i),
            completion: ts(i),
            action: action.to_string(),
            file_name: format!("{0}_{0}.{action}", ts(i)),
        };
        let mut completed = vec![
            instant(1, "commit"),
            instant(3, "replacecommit"),
            instant(5, "commit"),
            instant(7, "replacecommit"),
        ];
        let none = HashMap::new();
        let retain = |completed: &[CompletedInstant], file_versions: bool| {
            let storage = storage.clone();
            let completed = completed.to_vec();
            let none = none.clone();
            async move {
                earliest_replace_to_retain(
                    &storage,
                    ".hoodie/timeline",
                    &completed,
                    &none,
                    file_versions,
                )
                .await
                .unwrap()
            }
        };
        assert_eq!(retain(&completed, false).await, Some(ts(3)));

        let plan = |savepoints: Option<&str>| CleanerPlan {
            earliest_instant_to_retain: Some(ActionInstant {
                timestamp: ts(6),
                action: "commit".to_string(),
                state: "COMPLETED".to_string(),
            }),
            last_completed_commit_timestamp: ts(7),
            policy: "KEEP_LATEST_COMMITS".to_string(),
            files_to_be_deleted_per_partition: None,
            version: Some(2),
            file_paths_to_be_deleted_per_partition: None,
            partitions_to_be_deleted: None,
            extra_metadata: savepoints.map(|savepoints| {
                HashMap::from([(SAVEPOINTED_TIMESTAMPS.to_string(), savepoints.to_string())])
            }),
        };
        completed.push(instant(8, "clean"));
        let requested = timeline.join(format!("{}.clean.requested", ts(8)));
        std::fs::write(&requested, plan(None).to_avro_bytes().unwrap()).unwrap();
        assert_eq!(retain(&completed, false).await, Some(ts(7)));

        let savepoints = format!("{},{}", ts(4), ts(2));
        std::fs::write(&requested, plan(Some(&savepoints)).to_avro_bytes().unwrap()).unwrap();
        assert_eq!(retain(&completed, false).await, Some(ts(3)));
        assert_eq!(retain(&completed, true).await, Some(ts(7)));

        // A plan whose files a clean would refuse still bounds archival, and a
        // version 1 plan's extra metadata is dropped, as Java's upgrade does.
        let legacy = |version| CleanerPlan {
            files_to_be_deleted_per_partition: Some(HashMap::from([(
                "p".to_string(),
                vec!["f.parquet".to_string()],
            )])),
            version: Some(version),
            ..plan(Some(&savepoints))
        };
        std::fs::write(&requested, legacy(2).to_avro_bytes().unwrap()).unwrap();
        assert_eq!(retain(&completed, false).await, Some(ts(3)));
        std::fs::write(&requested, legacy(1).to_avro_bytes().unwrap()).unwrap();
        assert_eq!(retain(&completed, false).await, Some(ts(7)));

        std::fs::write(&requested, b"not a plan").unwrap();
        let error =
            earliest_replace_to_retain(&storage, ".hoodie/timeline", &completed, &none, false)
                .await
                .unwrap_err();
        assert!(
            error.to_string().contains("cannot read the plan of clean"),
            "{error}"
        );
    }

    /// A savepoint pins its commit: archival must not cross it, and must not
    /// sweep the `.savepoint` instant off the active timeline.
    #[tokio::test]
    async fn test_archival_stops_at_savepoint() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option("hoodie.keep.min.commits", "2")
            .with_option("hoodie.keep.max.commits", "3")
            .with_option("hoodie.metadata.compact.max.delta.commits", "1")
            .create()
            .await
            .unwrap();
        for i in 0..3 {
            table.append([batch(&format!("k{i}"), i)]).await.unwrap();
        }
        let timeline = dir.path().join(".hoodie/timeline");
        // Savepoint the OLDEST commit, the one archival would take first.
        let mut completed: Vec<String> = std::fs::read_dir(&timeline)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".commit") || n.ends_with(".deltacommit"))
            .collect();
        completed.sort();
        let oldest = completed.first().expect("a completed commit").clone();
        let requested = oldest.split('_').next().unwrap().to_string();
        std::fs::write(
            timeline.join(format!("{requested}_{requested}.savepoint")),
            b"{}",
        )
        .unwrap();

        for i in 3..10 {
            table.append([batch(&format!("k{i}"), i)]).await.unwrap();
        }

        let names: Vec<String> = std::fs::read_dir(&timeline)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert!(
            names.iter().any(|n| n.ends_with(".savepoint")),
            "the savepoint instant must stay on the active timeline: {names:?}"
        );
        assert!(
            names.iter().any(|n| n.starts_with(&format!("{requested}_"))
                && (n.ends_with(".commit") || n.ends_with(".deltacommit"))),
            "the savepointed commit must not be archived: {names:?}"
        );
    }

    fn completed_commit_count(timeline: &std::path::Path) -> usize {
        std::fs::read_dir(timeline)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".commit") || n.ends_with(".deltacommit"))
            .count()
    }

    fn history_file_count(dir: &std::path::Path) -> usize {
        let history = dir.join(".hoodie/timeline/history");
        std::fs::read_dir(&history).map_or(0, |entries| {
            entries
                .filter_map(|e| e.ok())
                .filter(|e| e.file_name().to_string_lossy().ends_with(".parquet"))
                .count()
        })
    }

    /// `hoodie.archive.automatic=false` (issue #1475 row 10): writes past
    /// `hoodie.keep.max.commits` archive nothing, so every completed commit
    /// stays on the active timeline and no history files are written.
    #[tokio::test]
    async fn test_archive_automatic_false_keeps_all_commits_active() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option("hoodie.keep.min.commits", "3")
            .with_option("hoodie.keep.max.commits", "4")
            .with_option("hoodie.metadata.compact.max.delta.commits", "1")
            .with_option("hoodie.archive.automatic", "false")
            .create()
            .await
            .unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        // Capture the oldest completed instants before writing past
        // `hoodie.keep.max.commits`, so the assertions below check that
        // those exact `.commit`/`.deltacommit` files survive, not merely
        // that no archived history file was written.
        for i in 0..2 {
            table.append([batch(&format!("k{i}"), i)]).await.unwrap();
        }
        let oldest_instants: Vec<String> = std::fs::read_dir(&timeline)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".commit") || n.ends_with(".deltacommit"))
            .collect();
        assert_eq!(oldest_instants.len(), 2);
        for i in 2..8 {
            table.append([batch(&format!("k{i}"), i)]).await.unwrap();
        }
        assert_eq!(completed_commit_count(&timeline), 8);
        for instant in &oldest_instants {
            assert!(
                timeline.join(instant).exists(),
                "oldest instant {instant} must survive writes past keep.max when hoodie.archive.automatic=false"
            );
        }
        assert_eq!(history_file_count(dir.path()), 0);
    }

    /// Control for the test above: `hoodie.archive.automatic=True` (capital
    /// T) still archives, matching Java's case-insensitive comparison;
    /// `parse::<bool>()` would reject it and silently skip archival.
    #[tokio::test]
    async fn test_archive_automatic_true_capital_t_still_archives() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option("hoodie.keep.min.commits", "3")
            .with_option("hoodie.keep.max.commits", "4")
            .with_option("hoodie.metadata.compact.max.delta.commits", "1")
            .with_option("hoodie.archive.automatic", "True")
            .create()
            .await
            .unwrap();
        for i in 0..8 {
            table.append([batch(&format!("k{i}"), i)]).await.unwrap();
        }
        let timeline = dir.path().join(".hoodie/timeline");
        assert!(
            completed_commit_count(&timeline) < 8,
            "\"True\" must enable archival and move old commits off the active timeline"
        );
        assert!(history_file_count(dir.path()) >= 1);
    }

    /// Drives repeated archival from inside the crate: manifest rotation,
    /// retention, and reads across the boundary on the writing handle.
    #[tokio::test]
    async fn test_archival_rotation_in_crate() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option("hoodie.keep.min.commits", "4")
            .with_option("hoodie.keep.max.commits", "6")
            .with_option("hoodie.metadata.compact.max.delta.commits", "1")
            .create()
            .await
            .unwrap();
        for i in 0..12 {
            table.append([batch(&format!("k{i}"), i)]).await.unwrap();
        }
        let history = dir.path().join(".hoodie/timeline/history");
        let names: Vec<String> = std::fs::read_dir(&history)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert!(names.iter().filter(|n| n.ends_with(".parquet")).count() >= 2);
        assert!(names.iter().filter(|n| n.starts_with("manifest_")).count() <= 3);
        let rows: usize = table
            .read(&crate::table::ReadOptions::new())
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, 12);
    }

    /// Archival that finds `_version_` missing, as a Java archiver leaves it
    /// between deleting and writing it again, continues from the latest
    /// manifest: the next one keeps every history file and adds its own.
    #[tokio::test]
    async fn test_archival_without_version_file_continues_from_the_latest_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option("hoodie.keep.min.commits", "2")
            .with_option("hoodie.keep.max.commits", "3")
            .create()
            .await
            .unwrap();
        let history = dir.path().join(".hoodie/timeline/history");
        let version = || {
            std::fs::read_to_string(history.join("_version_"))
                .ok()
                .map(|v| v.trim().parse::<i64>().unwrap())
        };
        let files = |version: i64| -> Vec<String> {
            let manifest: serde_json::Value = serde_json::from_slice(
                &std::fs::read(history.join(format!("manifest_{version}"))).unwrap(),
            )
            .unwrap();
            manifest["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["fileName"].as_str().unwrap().to_string())
                .collect()
        };
        let mut i = 0;
        while version().is_none_or(|v| v < 2) {
            assert!(i < 20, "archival must publish twice");
            table.append([batch(&format!("k{i}"), i)]).await.unwrap();
            i += 1;
        }
        let published = version().unwrap();
        let earlier = files(published);
        std::fs::remove_file(history.join("_version_")).unwrap();

        while version().is_none() {
            assert!(i < 40, "archival must publish again");
            table.append([batch(&format!("k{i}"), i)]).await.unwrap();
            i += 1;
        }
        assert_eq!(version(), Some(published + 1));
        let next = files(published + 1);
        assert_eq!(next.len(), earlier.len() + 1, "{next:?}");
        assert!(earlier.iter().all(|file| next.contains(file)), "{next:?}");
    }
}

#[cfg(test)]
mod delete_failure_tests {
    use super::archive_timeline_if_needed;
    use crate::config::HudiConfigs;
    use crate::storage::Storage;
    use crate::storage::fault::{DeleteFails, GetFails};
    use object_store::local::LocalFileSystem;
    use std::sync::Arc;

    /// A fencing file archival cannot delete must stop it before any
    /// completed file goes: an archived instant left with fencing files and
    /// no completed file reads as a failed write, which the next write's
    /// eager rollback would undo.
    #[tokio::test]
    async fn test_archival_keeps_completed_files_when_fencing_delete_fails() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        let instants: Vec<String> = (1..=4).map(|i| format!("2026010100000000{i}")).collect();
        for ts in &instants {
            std::fs::write(timeline.join(format!("{ts}.commit.requested")), b"").unwrap();
            std::fs::write(timeline.join(format!("{ts}.inflight")), b"").unwrap();
            std::fs::write(timeline.join(format!("{ts}_{ts}.commit")), b"{}").unwrap();
        }
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let store = Arc::new(DeleteFails(Arc::new(LocalFileSystem::new()), |path| {
            path.ends_with(".inflight")
        }));
        let storage =
            Storage::new_with_object_store(base_url, store, Arc::new(HudiConfigs::empty()));

        let result = archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            2,
        )
        .await;

        for ts in &instants {
            assert!(
                !timeline.join(format!("{ts}.inflight")).exists()
                    || timeline.join(format!("{ts}_{ts}.commit")).exists(),
                "{ts} is left looking pending"
            );
        }
        assert!(result.is_err());
    }

    fn archived_batches(timeline: &std::path::Path) -> Vec<arrow_array::RecordBatch> {
        let history = timeline.join("history");
        let version = std::fs::read_to_string(history.join("_version_")).unwrap();
        let manifest: serde_json::Value = serde_json::from_slice(
            &std::fs::read(history.join(format!("manifest_{}", version.trim()))).unwrap(),
        )
        .unwrap();
        let mut batches = Vec::new();
        for entry in manifest["files"].as_array().unwrap() {
            let bytes = std::fs::read(history.join(entry["fileName"].as_str().unwrap())).unwrap();
            let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                bytes::Bytes::from(bytes),
            )
            .unwrap()
            .build()
            .unwrap();
            batches.extend(reader.map(Result::unwrap));
        }
        batches
    }

    fn archived_instants(timeline: &std::path::Path) -> Vec<String> {
        use arrow_array::{Array, StringArray};
        let mut instants = Vec::new();
        for batch in archived_batches(timeline) {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            instants.extend((0..column.len()).map(|i| column.value(i).to_string()));
        }
        instants.sort();
        instants
    }

    #[tokio::test]
    async fn test_archival_reads_concurrently_in_instant_order() {
        use crate::config::table::HudiTableConfig;
        use crate::storage::recording::{RequestKind, record_storage_requests};
        use arrow_array::{BinaryArray, StringArray};
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        let instants = [
            "20260101000000001",
            "20260101000000002",
            "20260101000000003",
            "20260101000000004",
        ];
        for instant in instants {
            std::fs::write(
                timeline.join(format!("{instant}_{instant}.commit")),
                instant.as_bytes(),
            )
            .unwrap();
        }
        let recording = record_storage_requests(Duration::from_millis(20), false);
        let storage = Storage::new(
            Arc::default(),
            Arc::new(HudiConfigs::new([(
                HudiTableConfig::BasePath,
                dir.path().to_str().unwrap(),
            )])),
        )
        .unwrap();

        archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            3,
        )
        .await
        .unwrap();

        let reads = recording.log.matching(RequestKind::Get, ".commit");
        assert_eq!(reads.len(), 3);
        assert!(
            reads.iter().enumerate().any(|(index, read)| {
                reads[index + 1..]
                    .iter()
                    .any(|other| read.start < other.end && other.start < read.end)
            }),
            "archival metadata GETs did not overlap: {reads:?}"
        );

        let batches = archived_batches(&timeline);
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        let times = batch
            .column_by_name("instantTime")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let metadata = batch
            .column_by_name("metadata")
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let archived = times.iter().zip(metadata.iter()).collect::<Vec<_>>();
        let expected = instants[..3]
            .iter()
            .map(|&instant| (Some(instant), Some(instant.as_bytes())))
            .collect::<Vec<_>>();
        assert_eq!(archived, expected);
    }

    /// Archived compaction, log-compaction and clean instants keep their
    /// requested plans; a plain commit has none.
    #[tokio::test]
    async fn test_archival_keeps_table_service_plans() {
        use arrow_array::{Array, BinaryArray, StringArray};
        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        let ts = |i: u32| format!("2026010100000000{i}");
        let write =
            |name: String, bytes: &[u8]| std::fs::write(timeline.join(name), bytes).unwrap();
        for i in [1, 5, 6] {
            write(format!("{}.commit.requested", ts(i)), b"");
            write(format!("{}.inflight", ts(i)), b"");
            write(format!("{0}_{0}.commit", ts(i)), b"{}");
        }
        write(
            format!("{}.compaction.requested", ts(2)),
            b"compaction plan",
        );
        write(format!("{}.compaction.inflight", ts(2)), b"");
        write(format!("{0}_{0}.commit", ts(2)), b"{}");
        write(format!("{}.clean.requested", ts(3)), b"clean plan");
        write(format!("{}.clean.inflight", ts(3)), b"clean inflight");
        write(format!("{0}_{0}.clean", ts(3)), b"{}");
        write(
            format!("{}.logcompaction.requested", ts(4)),
            b"log compaction plan",
        );
        write(format!("{}.logcompaction.inflight", ts(4)), b"");
        write(format!("{0}_{0}.deltacommit", ts(4)), b"{}");
        let storage = Storage::new_with_object_store(
            url::Url::from_directory_path(dir.path()).unwrap(),
            Arc::new(LocalFileSystem::new()),
            Arc::new(HudiConfigs::empty()),
        );

        archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            2,
            3,
        )
        .await
        .unwrap();

        let mut plans = Vec::new();
        for batch in archived_batches(&timeline) {
            let instants = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let plan = batch.column_by_name("plan").unwrap();
            let plan = plan.as_any().downcast_ref::<BinaryArray>().unwrap();
            for row in 0..batch.num_rows() {
                let bytes = (!plan.is_null(row)).then(|| plan.value(row).to_vec());
                plans.push((instants.value(row).to_string(), bytes));
            }
        }
        plans.sort();
        let plan = |i: u32, bytes: Option<&[u8]>| (ts(i), bytes.map(<[u8]>::to_vec));
        assert_eq!(
            plans,
            vec![
                plan(1, None),
                plan(2, Some(b"compaction plan")),
                plan(3, Some(b"clean plan")),
                plan(4, Some(b"log compaction plan")),
            ]
        );
    }

    /// A plan that cannot be read aborts archival with its file intact, so a
    /// retry archives the plan instead of losing it.
    #[tokio::test]
    async fn test_archival_aborts_when_a_plan_read_fails() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        let ts = |i: u32| format!("2026010100000000{i}");
        let write =
            |name: String, bytes: &[u8]| std::fs::write(timeline.join(name), bytes).unwrap();
        write(format!("{}.clean.requested", ts(1)), b"clean plan");
        write(format!("{}.clean.inflight", ts(1)), b"");
        write(format!("{0}_{0}.clean", ts(1)), b"{}");
        for i in 2..=4 {
            write(format!("{}.commit.requested", ts(i)), b"");
            write(format!("{}.inflight", ts(i)), b"");
            write(format!("{0}_{0}.commit", ts(i)), b"{}");
        }
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let failing = Arc::new(GetFails(Arc::new(LocalFileSystem::new()), |path| {
            path.ends_with(".clean.requested")
        }));
        let storage = Storage::new_with_object_store(
            base_url.clone(),
            failing,
            Arc::new(HudiConfigs::empty()),
        );
        let result = archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            2,
        )
        .await;
        assert!(result.is_err());
        assert!(timeline.join(format!("{}.clean.requested", ts(1))).exists());

        let storage = Storage::new_with_object_store(
            base_url,
            Arc::new(LocalFileSystem::new()),
            Arc::new(HudiConfigs::empty()),
        );
        archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            2,
        )
        .await
        .unwrap();
        use arrow_array::Array;
        let plans: Vec<Option<Vec<u8>>> = archived_batches(&timeline)
            .iter()
            .flat_map(|batch| {
                let plan = batch
                    .column_by_name("plan")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow_array::BinaryArray>()
                    .unwrap()
                    .clone();
                (0..plan.len())
                    .map(move |row| (!plan.is_null(row)).then(|| plan.value(row).to_vec()))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert!(plans.contains(&Some(b"clean plan".to_vec())));
    }

    /// Completed files are deleted in instant order and archival stops at the
    /// first failure, as in Java, and a retry does not rewrite a level-0 file
    /// the manifest already lists. Otherwise a retry that archives only the
    /// survivors can replace a published file and lose the instants deleted
    /// in between.
    #[tokio::test]
    async fn test_archival_retry_after_completed_delete_failure_keeps_history() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        let instants: Vec<String> = (1..=4).map(|i| format!("2026010100000000{i}")).collect();
        for ts in &instants {
            std::fs::write(timeline.join(format!("{ts}.commit.requested")), b"").unwrap();
            std::fs::write(timeline.join(format!("{ts}.inflight")), b"").unwrap();
            std::fs::write(timeline.join(format!("{ts}_{ts}.commit")), b"{}").unwrap();
        }
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let failing = Arc::new(DeleteFails(Arc::new(LocalFileSystem::new()), |path| {
            path.ends_with("20260101000000001_20260101000000001.commit")
                || path.ends_with("20260101000000003_20260101000000003.commit")
        }));
        let storage = Storage::new_with_object_store(
            base_url.clone(),
            failing,
            Arc::new(HudiConfigs::empty()),
        );
        let _ = archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            2,
        )
        .await;
        for ts in &instants {
            assert!(
                timeline.join(format!("{ts}_{ts}.commit")).exists(),
                "{ts}: deletes must stop at the first failure"
            );
        }

        let storage = Storage::new_with_object_store(
            base_url,
            Arc::new(LocalFileSystem::new()),
            Arc::new(HudiConfigs::empty()),
        );
        archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            2,
        )
        .await
        .unwrap();

        assert_eq!(archived_instants(&timeline), instants[..3].to_vec());
        for ts in &instants[..3] {
            assert!(!timeline.join(format!("{ts}_{ts}.commit")).exists(), "{ts}");
        }
        assert!(
            timeline
                .join(format!("{0}_{0}.commit", instants[3]))
                .exists()
        );
    }

    /// A `_version_` write that lands and then errors leaves the active files
    /// in place; the retry must not publish the same file a second time.
    #[tokio::test]
    async fn test_archival_retry_after_version_put_error_publishes_once() {
        use crate::storage::fault::{FaultyPutStore, PutFault};
        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        let instants: Vec<String> = (1..=4).map(|i| format!("2026010100000000{i}")).collect();
        for ts in &instants {
            std::fs::write(timeline.join(format!("{ts}_{ts}.commit")), b"{}").unwrap();
        }
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let faulty = FaultyPutStore::new_for_any_put(
            Arc::new(LocalFileSystem::new()),
            PutFault::LandedThenError,
            |path| path.as_ref().ends_with("history/_version_"),
        );
        let storage = Storage::new_with_object_store(
            base_url.clone(),
            faulty.clone(),
            Arc::new(HudiConfigs::empty()),
        );
        let result = archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            2,
        )
        .await;
        assert!(result.is_err() && !faulty.is_armed());

        let storage = Storage::new_with_object_store(
            base_url,
            Arc::new(LocalFileSystem::new()),
            Arc::new(HudiConfigs::empty()),
        );
        archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            2,
        )
        .await
        .unwrap();
        assert_eq!(archived_instants(&timeline), instants[..3].to_vec());
    }

    /// A retry whose range is wider than the published file's archives only
    /// the instants the history does not already hold.
    #[tokio::test]
    async fn test_archival_retry_over_wider_range_archives_each_instant_once() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        let instants: Vec<String> = (1..=5).map(|i| format!("2026010100000000{i}")).collect();
        for ts in &instants[..4] {
            std::fs::write(timeline.join(format!("{ts}_{ts}.commit")), b"{}").unwrap();
        }
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let failing = Arc::new(DeleteFails(Arc::new(LocalFileSystem::new()), |path| {
            path.ends_with("20260101000000002_20260101000000002.commit")
        }));
        let storage = Storage::new_with_object_store(
            base_url.clone(),
            failing,
            Arc::new(HudiConfigs::empty()),
        );
        let _ = archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            2,
        )
        .await;
        assert!(
            !timeline
                .join(format!("{0}_{0}.commit", instants[0]))
                .exists()
        );

        let ts = &instants[4];
        std::fs::write(timeline.join(format!("{ts}_{ts}.commit")), b"{}").unwrap();
        let storage = Storage::new_with_object_store(
            base_url,
            Arc::new(LocalFileSystem::new()),
            Arc::new(HudiConfigs::empty()),
        );
        archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            2,
        )
        .await
        .unwrap();
        assert_eq!(archived_instants(&timeline), instants[..4].to_vec());
    }

    /// Commits `1`..=`5`, each completed 5 ms after its request, and the
    /// metadata compactions `compactions` requested at the given offsets.
    /// Returns the commits left active by archival keeping 1 of more than 2.
    async fn active_after_archival(compactions: Option<&[u32]>) -> Vec<String> {
        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        let metadata_timeline = dir.path().join(".hoodie/metadata/.hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        for i in 1..=5 {
            let name = format!("202601010000000{i}0_202601010000000{i}5.commit");
            std::fs::write(timeline.join(name), b"{}").unwrap();
        }
        if let Some(offsets) = compactions {
            std::fs::create_dir_all(&metadata_timeline).unwrap();
            let delta = "20260101000000010_20260101000000014.deltacommit";
            std::fs::write(metadata_timeline.join(delta), b"{}").unwrap();
            // Not an instant, like a copy someone left next to the timeline.
            let copy = "copy_20260101000000099.commit";
            std::fs::write(metadata_timeline.join(copy), b"{}").unwrap();
            for offset in offsets {
                let name = format!("202601010000000{offset}_202601010000000{offset}.commit");
                std::fs::write(metadata_timeline.join(name), b"{}").unwrap();
            }
        }
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_object_store(
            base_url,
            Arc::new(LocalFileSystem::new()),
            Arc::new(HudiConfigs::empty()),
        );
        archive_timeline_if_needed(
            storage.as_ref(),
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            compactions.map(|_| ".hoodie/metadata/.hoodie/timeline"),
            1,
            2,
        )
        .await
        .unwrap();
        let mut active: Vec<String> = std::fs::read_dir(&timeline)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter_map(|name| Some(name.split_once('_')?.0[15..].to_string()))
            .collect();
        active.sort();
        active
    }

    #[tokio::test]
    async fn test_archival_keeps_commits_completed_after_the_latest_metadata_compaction() {
        // Requested inside commit 3, as Java compacts during a data commit.
        assert_eq!(
            active_after_archival(Some(&[12, 32])).await,
            ["30", "40", "50"]
        );
        // Between commits 3 and 4: commit 3 is in the compacted base files.
        assert_eq!(active_after_archival(Some(&[37])).await, ["40", "50"]);
    }

    #[tokio::test]
    async fn test_archival_waits_for_the_first_metadata_compaction() {
        assert_eq!(
            active_after_archival(Some(&[])).await,
            ["10", "20", "30", "40", "50"]
        );
        assert_eq!(active_after_archival(None).await, ["50"]);
    }
}
