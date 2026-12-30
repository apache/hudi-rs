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

/// The cleaner setting that archival keeps commits for (Java `HoodieCleanConfig`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum CleanerRetention {
    /// `KEEP_LATEST_FILE_VERSIONS`: the cleaner names no commit to retain.
    #[default]
    None,
    /// `KEEP_LATEST_COMMITS` with `hoodie.clean.commits.retained`.
    Commits(usize),
    /// `KEEP_LATEST_BY_HOURS` with `hoodie.clean.hours.retained`, instant times
    /// read in UTC or in local time (`hoodie.table.timeline.timezone`).
    Hours { hours: i64, utc: bool },
}

/// Java `hoodie.clean.policy` with the retention it reads, under the current
/// keys or their `hoodie.cleaner.*` alternatives. Without a policy, Java infers
/// it from the one retention setting that is set, and takes
/// `KEEP_LATEST_COMMITS` when none or several are.
pub(crate) fn cleaner_retention(
    hudi_configs: &crate::config::HudiConfigs,
) -> Result<CleanerRetention> {
    let options = hudi_configs.raw_options();
    let get = |key: &str, alternative: &str| options.get(key).or_else(|| options.get(alternative));
    // Read as `i32`, as Java does, which also keeps the hours in range of a date.
    let count = |key: &str, alternative: &str, default: i32| -> Result<i64> {
        get(key, alternative).map_or(Ok(default.into()), |value| {
            value
                .trim()
                .parse::<i32>()
                .ok()
                .filter(|n| *n >= 0)
                .map(i64::from)
                .ok_or_else(|| CoreError::Write(format!("{key}={value} is not a count")))
        })
    };
    let is_set = |key: &str, alternative: &str| get(key, alternative).is_some();
    let inferred = match (
        is_set(
            "hoodie.clean.commits.retained",
            "hoodie.cleaner.commits.retained",
        ),
        is_set(
            "hoodie.clean.hours.retained",
            "hoodie.cleaner.hours.retained",
        ),
        is_set(
            "hoodie.clean.fileversions.retained",
            "hoodie.cleaner.fileversions.retained",
        ),
    ) {
        (false, true, false) => "KEEP_LATEST_BY_HOURS",
        (false, false, true) => "KEEP_LATEST_FILE_VERSIONS",
        _ => "KEEP_LATEST_COMMITS",
    };
    let policy =
        get("hoodie.clean.policy", "hoodie.cleaner.policy").map_or(inferred, |value| value.trim());
    match policy {
        "KEEP_LATEST_COMMITS" => Ok(CleanerRetention::Commits(count(
            "hoodie.clean.commits.retained",
            "hoodie.cleaner.commits.retained",
            10,
        )? as usize)),
        "KEEP_LATEST_BY_HOURS" => {
            let timezone: String = hudi_configs
                .get_or_default(crate::config::table::HudiTableConfig::TimelineTimezone)
                .into();
            Ok(CleanerRetention::Hours {
                hours: count(
                    "hoodie.clean.hours.retained",
                    "hoodie.cleaner.hours.retained",
                    24,
                )?,
                utc: timezone.eq_ignore_ascii_case("utc"),
            })
        }
        "KEEP_LATEST_FILE_VERSIONS" => Ok(CleanerRetention::None),
        other => Err(CoreError::Write(format!(
            "hoodie.clean.policy={other} is not KEEP_LATEST_COMMITS, KEEP_LATEST_BY_HOURS or KEEP_LATEST_FILE_VERSIONS"
        ))),
    }
}

/// The commit the cleaner keeps everything from (Java
/// `CleanerUtils.getEarliestCommitToRetain`, without a cap on commits to
/// clean). `commits` are the completed commits' instant times in order.
fn earliest_commit_to_retain<'a>(
    commits: &[&'a str],
    earliest_pending: Option<&str>,
    cleaner: CleanerRetention,
) -> Option<&'a str> {
    match cleaner {
        CleanerRetention::None => None,
        CleanerRetention::Commits(retained) => {
            if commits.len() <= retained {
                return None;
            }
            // With 0 retained there is no such commit, as Java's `nthInstant`
            // past the last instant is empty.
            let nth = *commits.get(commits.len() - retained)?;
            match earliest_pending {
                // Never later than the earliest pending commit.
                Some(pending) if nth > pending => commits.iter().copied().rfind(|c| *c < pending),
                _ => Some(nth),
            }
        }
        CleanerRetention::Hours { hours, utc } => {
            let latest = commits.last()?;
            let earliest_time = hours_before(latest, hours, utc)?;
            commits
                .iter()
                .copied()
                .find(|c| *c >= earliest_time.as_str())
        }
    }
}

/// The instant time `hours` before `instant` (`yyyyMMddHHmmss` with optional
/// milliseconds), in the timeline's zone; `None` for a time that does not
/// parse, as Java skips it.
fn hours_before(instant: &str, hours: i64, utc: bool) -> Option<String> {
    use chrono::{Local, NaiveDateTime, TimeZone};
    let (seconds, millis) = instant.split_at(instant.len().min(14));
    let naive = NaiveDateTime::parse_from_str(seconds, "%Y%m%d%H%M%S").ok()?;
    let naive = naive + chrono::Duration::milliseconds(millis.parse::<i64>().unwrap_or(0));
    let hours = chrono::Duration::try_hours(hours)?;
    let shifted = if utc {
        naive.checked_sub_signed(hours)?
    } else {
        Local
            .from_local_datetime(&naive)
            .earliest()?
            .checked_sub_signed(hours)?
            .naive_local()
    };
    Some(shifted.format("%Y%m%d%H%M%S%3f").to_string())
}

/// `min_keep` and `max_keep` raised so archival keeps every commit the
/// cleaner retains, and the one before it (Java
/// `ArchivalUtils.getMinAndMaxInstantsToKeep`): with archival configured
/// below the cleaner, Java raises both by the same amount and logs a warning.
fn keep_range_for_cleaner(
    commits: &[&str],
    earliest_pending: Option<&str>,
    cleaner: CleanerRetention,
    min_keep: usize,
    max_keep: usize,
) -> (usize, usize) {
    let Some(earliest) = earliest_commit_to_retain(commits, earliest_pending, cleaner) else {
        return (min_keep, max_keep);
    };
    let min_for_cleaning = commits.iter().filter(|c| **c > earliest).count() + 2;
    if min_keep >= min_for_cleaning {
        return (min_keep, max_keep);
    }
    log::warn!(
        "hoodie.keep.min.commits={min_keep} is more aggressive than the cleaning configs ({cleaner:?}), \
         whose earliest commit to retain is {earliest}; archival keeps \
         hoodie.keep.min.commits={min_for_cleaning} and hoodie.keep.max.commits={}",
        min_for_cleaning + max_keep - min_keep
    );
    (min_for_cleaning, min_for_cleaning + max_keep - min_keep)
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
/// `max_keep` completed commits, retaining the newest `min_keep`, both raised
/// to keep the commits `cleaner` retains. `metadata_timeline_dir` is the
/// metadata table's active timeline, when the table has one.
pub(crate) async fn archive_timeline_if_needed(
    storage: &Storage,
    timeline_dir: &str,
    history_dir: &str,
    metadata_timeline_dir: Option<&str>,
    min_keep: usize,
    max_keep: usize,
    cleaner: CleanerRetention,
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
    let mut earliest_pending_commit: Option<String> = None;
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
        // The cleaner looks at Java's commits timeline, which has no compaction.
        let is_commit = names.iter().any(|name| {
            matches!(
                action_from_fencing_name(name, ts).as_str(),
                "" | "commit" | "deltacommit" | "replacecommit" | "clustering"
            )
        });
        if is_commit
            && !completed_set.contains(ts.as_str())
            && earliest_pending_commit.as_ref().is_none_or(|e| ts < e)
        {
            earliest_pending_commit = Some(ts.clone());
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
    let retain_from_pending = earliest_pending.clone().map(|pending| {
        completed
            .iter()
            .filter(|c| is_commit_action(&c.action) && c.requested < pending)
            .map(|c| c.requested.clone())
            .next_back()
            .unwrap_or(pending)
    });
    // A replacecommit's partitionToReplaceFileIds is what hides the file
    // groups it replaced; until a cleaner physically deletes those groups,
    // archiving it resurrects their rows. Java blocks archival at the first
    // uncleaned replace instant; with no cleaner implemented, that means
    // never archiving at or past the earliest active replacecommit.
    let earliest_replace = completed
        .iter()
        .filter(|c| c.action == "replacecommit")
        .map(|c| c.requested.clone())
        .min();
    // A savepoint pins its commit and everything after it: archiving past one
    // would discard the very files the savepoint exists to retain (Java's
    // TimelineArchiverV2 stops at the first savepoint unless
    // hoodie.archive.beyond.savepoint, default false).
    let earliest_savepoint = completed
        .iter()
        .filter(|c| c.action == "savepoint")
        .map(|c| c.requested.clone())
        .min();
    let commits: Vec<&str> = completed
        .iter()
        .filter(|c| is_commit_action(&c.action))
        .map(|c| c.requested.as_str())
        .collect();
    let commit_count = commits.len();
    let (min_keep, max_keep) = keep_range_for_cleaner(
        &commits,
        earliest_pending_commit.as_deref(),
        cleaner,
        min_keep,
        max_keep,
    );
    if commit_count <= max_keep {
        return Ok(());
    }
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
        earliest_replace,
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

    /// With archival configured below the cleaner, archival keeps the commits
    /// the cleaner retains and the one before them, as Java raises
    /// `hoodie.keep.min.commits` and `hoodie.keep.max.commits` (issue #1535).
    #[tokio::test]
    async fn test_archival_keeps_the_commits_the_cleaner_retains() {
        async fn commits_left(cleaner: (&str, &str)) -> usize {
            let dir = tempfile::tempdir().unwrap();
            let mut table = Table::create(dir.path().to_str().unwrap())
                .with_table_name("t")
                .with_record_key_fields(["id"])
                .with_option("hoodie.keep.min.commits", "2")
                .with_option("hoodie.keep.max.commits", "6")
                .with_option("hoodie.metadata.compact.max.delta.commits", "1")
                .with_option(cleaner.0, cleaner.1)
                .create()
                .await
                .unwrap();
            for i in 0..12 {
                table.append([batch(&format!("k{i}"), i)]).await.unwrap();
            }
            completed_commit_count(&dir.path().join(".hoodie/timeline"))
        }
        // Past 6 commits the cleaner names the earliest of the last 5 to retain:
        // archival keeps those and the one before (6), and starts again only
        // past 6 + (6 - 2). Archiving down to 2 at the 7th commit would leave 2.
        let kept = commits_left(("hoodie.clean.commits.retained", "5")).await;
        assert!((6..=7).contains(&kept), "kept {kept} commits, not 6 or 7");
        // The alternative key reads the same.
        let kept = commits_left(("hoodie.cleaner.commits.retained", "5")).await;
        assert!((6..=7).contains(&kept), "kept {kept} commits, not 6 or 7");
        // A cleaner that keeps file versions names no commit to retain.
        let kept = commits_left(("hoodie.clean.policy", "KEEP_LATEST_FILE_VERSIONS")).await;
        assert!(
            kept <= 6,
            "kept {kept} commits, more than hoodie.keep.max.commits=6"
        );
    }

    /// An invalid cleaner setting fails before anything is written: at create,
    /// and at a write before its commit, rather than in archival after it.
    #[tokio::test]
    async fn test_an_invalid_cleaner_setting_fails_before_anything_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let created = Table::create(path)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option("hoodie.clean.commits.retained", "ten")
            .create()
            .await;
        assert!(created.is_err());
        assert!(!dir.path().join(".hoodie").exists());

        Table::create(path)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let mut table = Table::new_with_options(path, [("hoodie.cleaner.policy", "KEEP_NOTHING")])
            .await
            .unwrap();
        let error = table.append([batch("k", 1)]).await.unwrap_err();
        assert!(error.to_string().contains("KEEP_NOTHING"), "{error}");
        assert_eq!(
            completed_commit_count(&dir.path().join(".hoodie/timeline")),
            0
        );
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
    use super::{CleanerRetention, archive_timeline_if_needed};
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
            CleanerRetention::None,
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
            CleanerRetention::None,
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
            CleanerRetention::None,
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

    /// A pending compaction doesn't hold back the cleaner's earliest commit to
    /// retain, as Java's commits timeline has no compaction; archival still
    /// stops at the last commit before it.
    #[tokio::test]
    async fn test_a_pending_compaction_does_not_move_the_cleaners_commit() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        let ts = |i: u32| format!("20260101000000{i:03}");
        let write = |name: String| std::fs::write(timeline.join(name), b"{}").unwrap();
        for i in (10..=200).step_by(10) {
            write(format!("{}.commit.requested", ts(i)));
            write(format!("{}.inflight", ts(i)));
            write(format!("{0}_{0}.commit", ts(i)));
        }
        // Pending after the 12th commit.
        write(format!("{}.compaction.requested", ts(125)));
        write(format!("{}.compaction.inflight", ts(125)));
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
            6,
            CleanerRetention::Commits(5),
        )
        .await
        .unwrap();

        // The cleaner keeps the last 5 commits; the pending compaction keeps
        // the 12th commit on, so the 11 before it are archived.
        let archived = archived_instants(&timeline);
        let expected: Vec<String> = (10..=110).step_by(10).map(ts).collect();
        assert_eq!(archived, expected);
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
            CleanerRetention::None,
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
            CleanerRetention::None,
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
            CleanerRetention::None,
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
            CleanerRetention::None,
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
            CleanerRetention::None,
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
            CleanerRetention::None,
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
            CleanerRetention::None,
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
            CleanerRetention::None,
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
            CleanerRetention::None,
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

#[cfg(test)]
mod cleaner_tests {
    use super::{
        CleanerRetention, cleaner_retention, earliest_commit_to_retain, hours_before,
        keep_range_for_cleaner,
    };
    use crate::config::HudiConfigs;

    fn instants(count: usize) -> Vec<String> {
        (0..count)
            .map(|i| format!("202601011{i:02}000000"))
            .collect()
    }

    #[test]
    fn test_keep_range_is_raised_to_the_commits_the_cleaner_retains() {
        let owned = instants(12);
        let commits: Vec<&str> = owned.iter().map(String::as_str).collect();
        // The cleaner retains the last 10, from commits[2]: 9 commits after it, plus 2.
        assert_eq!(
            keep_range_for_cleaner(&commits, None, CleanerRetention::Commits(10), 2, 3),
            (11, 12)
        );
        // Settings already above the cleaner's stay as they are (the defaults).
        assert_eq!(
            keep_range_for_cleaner(&commits, None, CleanerRetention::Commits(10), 20, 30),
            (20, 30)
        );
        // Too few commits for the cleaner to name one: nothing changes.
        assert_eq!(
            keep_range_for_cleaner(&commits[..10], None, CleanerRetention::Commits(10), 2, 3),
            (2, 3)
        );
        assert_eq!(
            keep_range_for_cleaner(&commits, None, CleanerRetention::None, 2, 3),
            (2, 3)
        );
    }

    #[test]
    fn test_earliest_commit_to_retain_is_not_later_than_a_pending_commit() {
        let owned = instants(12);
        let commits: Vec<&str> = owned.iter().map(String::as_str).collect();
        assert_eq!(
            earliest_commit_to_retain(&commits, None, CleanerRetention::Commits(3)),
            Some(commits[9])
        );
        // A commit pending since before commits[5]: the last completed one before it.
        let pending = "20260101104500000";
        assert_eq!(
            earliest_commit_to_retain(&commits, Some(pending), CleanerRetention::Commits(3)),
            Some(commits[4])
        );
        // A pending commit after the nth changes nothing.
        assert_eq!(
            earliest_commit_to_retain(
                &commits,
                Some("20260101999999999"),
                CleanerRetention::Commits(3)
            ),
            Some(commits[9])
        );
    }

    #[test]
    fn test_earliest_commit_to_retain_by_hours() {
        let commits = [
            "20260101000000000",
            "20260101010000000",
            "20260101020000000",
            "20260101033000000",
            "20260101040000000",
        ];
        // Two hours before the latest is 02:00: the first commit at or after it.
        assert_eq!(
            earliest_commit_to_retain(
                &commits,
                None,
                CleanerRetention::Hours {
                    hours: 2,
                    utc: true
                }
            ),
            Some("20260101020000000")
        );
        assert_eq!(
            hours_before("20260101040000123", 5, true).as_deref(),
            Some("20251231230000123")
        );
        // Second-precision instants parse too; a time that does not parse names none.
        assert_eq!(
            hours_before("20260101040000", 1, true).as_deref(),
            Some("20260101030000000")
        );
        assert_eq!(hours_before("00000000000000", 1, true), None);
    }

    #[test]
    fn test_cleaner_retention_reads_the_policy_and_its_retention() {
        let read = |pairs: &[(&str, &str)]| {
            cleaner_retention(&HudiConfigs::new(
                pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())),
            ))
        };
        assert_eq!(read(&[]).unwrap(), CleanerRetention::Commits(10));
        assert_eq!(
            read(&[("hoodie.cleaner.commits.retained", "4")]).unwrap(),
            CleanerRetention::Commits(4)
        );
        assert_eq!(
            read(&[
                ("hoodie.clean.policy", "KEEP_LATEST_BY_HOURS"),
                ("hoodie.table.timeline.timezone", "UTC")
            ])
            .unwrap(),
            CleanerRetention::Hours {
                hours: 24,
                utc: true
            }
        );
        assert_eq!(
            read(&[("hoodie.cleaner.policy", "KEEP_LATEST_FILE_VERSIONS")]).unwrap(),
            CleanerRetention::None
        );
        assert!(read(&[("hoodie.clean.policy", "KEEP_NOTHING")]).is_err());
        assert!(read(&[("hoodie.clean.commits.retained", "-1")]).is_err());
        // Counts are Java ints.
        assert!(read(&[("hoodie.clean.hours.retained", "2147483648")]).is_err());
        assert_eq!(
            read(&[
                ("hoodie.clean.hours.retained", "2147483647"),
                ("hoodie.table.timeline.timezone", "UTC")
            ])
            .unwrap(),
            CleanerRetention::Hours {
                hours: i64::from(i32::MAX),
                utc: true
            }
        );
    }

    /// The largest count of hours still names a time, so every commit is kept.
    #[test]
    fn test_hours_before_takes_the_largest_count() {
        let owned = instants(3);
        let commits: Vec<&str> = owned.iter().map(String::as_str).collect();
        for utc in [true, false] {
            let hours = i64::from(i32::MAX);
            assert!(hours_before(commits[2], hours, utc).is_some());
            assert_eq!(
                earliest_commit_to_retain(&commits, None, CleanerRetention::Hours { hours, utc }),
                Some(commits[0])
            );
        }
    }

    /// Without a policy, Java infers it from the one retention setting that is
    /// set (`HoodieCleanConfig.CLEANER_POLICY`), and keeps the default when
    /// several are.
    #[test]
    fn test_cleaner_policy_is_inferred_from_the_retention_set() {
        let read = |pairs: &[(&str, &str)]| {
            cleaner_retention(&HudiConfigs::new(
                pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())),
            ))
            .unwrap()
        };
        assert_eq!(
            read(&[
                ("hoodie.cleaner.hours.retained", "5"),
                ("hoodie.table.timeline.timezone", "UTC")
            ]),
            CleanerRetention::Hours {
                hours: 5,
                utc: true
            }
        );
        assert_eq!(
            read(&[("hoodie.clean.fileversions.retained", "3")]),
            CleanerRetention::None
        );
        assert_eq!(
            read(&[
                ("hoodie.clean.commits.retained", "4"),
                ("hoodie.clean.hours.retained", "5")
            ]),
            CleanerRetention::Commits(4)
        );
        // A policy that is set wins over the inference.
        assert_eq!(
            read(&[
                ("hoodie.clean.policy", "KEEP_LATEST_COMMITS"),
                ("hoodie.clean.hours.retained", "5")
            ]),
            CleanerRetention::Commits(10)
        );
    }

    /// With 0 commits retained, Java's `nthInstant` past the last commit is
    /// empty: the cleaner names no commit, and archival keeps its own range.
    #[test]
    fn test_zero_commits_retained_names_no_commit() {
        let owned = instants(5);
        let commits: Vec<&str> = owned.iter().map(String::as_str).collect();
        assert_eq!(
            earliest_commit_to_retain(&commits, None, CleanerRetention::Commits(0)),
            None
        );
        assert_eq!(
            earliest_commit_to_retain(&commits, Some(commits[2]), CleanerRetention::Commits(0)),
            None
        );
        assert_eq!(
            keep_range_for_cleaner(&commits, None, CleanerRetention::Commits(0), 2, 3),
            (2, 3)
        );
    }
}
