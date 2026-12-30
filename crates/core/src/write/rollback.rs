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
//! Eager marker-based rollback of failed writes (Java `EAGER` cleaning policy).
//!
//! At write start, any pending data instant (fenced but never completed) is
//! rolled back: a `rollback` plan listing its marker-listed base/log files is
//! persisted, those files are deleted (tv8+ rollback is deletion-only), its
//! MDT log files and any orphaned MDT deltacommit are removed, the failed
//! instant's fencing files are deleted, the rollback completes, and the
//! marker dir is cleaned up. A rollback interrupted after its plan was
//! persisted is resumed from that plan.
//!
//! A clustering a crash left inflight is rolled back the same way when it is
//! next run, but keeps its requested file and the heartbeat of the runner that
//! claimed it, so it runs again from the same plan (Java
//! `HoodieTable#rollbackInflightClustering`). A compaction is rolled back with
//! its plan before a new one is planned.
//!
//! A pending instant whose heartbeat is live belongs to a write still running
//! in another handle or process. Nothing is rolled back then, and the write
//! that found it is refused.

use std::collections::{HashMap, HashSet};

use crate::Result;
use crate::error::CoreError;
use crate::metadata::rollback::{
    HoodieInstantInfo, HoodieRollbackMetadata, HoodieRollbackPartitionMetadata, HoodieRollbackPlan,
    HoodieRollbackRequest,
};
use crate::storage::Storage;
use crate::storage::file_metadata::FileMetadata;
use crate::table::Table;
use crate::timeline::instant::Action;
use crate::util::concurrency::bounded_in_order;
use crate::write::append::{generate_instant_time, timeline_dir};
use crate::write::heartbeat::{HeartbeatSettings, heartbeat_age, heartbeat_path};
use crate::write::markers::{delete_marker_dir, parse_marker_name, read_markers};

use super::metadata::MAX_CONCURRENT_LISTS;

const METADATA_BASE: &str = ".hoodie/metadata";

/// A pending (fenced, never completed) instant on a timeline.
#[derive(Debug, Clone)]
pub(crate) struct PendingInstant {
    pub(crate) timestamp: String,
    pub(crate) action: String,
    /// Fencing file names present on the timeline, deleted before the
    /// rollback completes.
    pub(crate) fencing_files: Vec<String>,
}

/// A timeline directory's instants by state, from one listing.
#[derive(Clone, Default)]
pub(crate) struct TimelineListing {
    /// Instants of every action with fencing files and no completed file,
    /// in timestamp order.
    pub(crate) pending: Vec<PendingInstant>,
    /// `(timestamp, action)` of completed instants.
    pub(crate) completed: Vec<(String, String)>,
}

/// A rollback whose plan was persisted but which never completed.
struct PendingRollback {
    timestamp: String,
    plan: HoodieRollbackPlan,
    inflight: bool,
}

/// Which pending instants a rollback pass targets.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingKind {
    /// Commits, delta commits and replace commits: the data writes.
    DataWrite,
    /// Compactions, which belong to the compaction verb rather than to the
    /// eager rollback every write runs.
    Compaction,
    /// Clusterings, which belong to their verb too: one that reached inflight
    /// is rolled back and reverted to requested, and a requested one is left
    /// as is.
    Clustering,
}

impl PendingKind {
    fn matches(self, action: &str) -> bool {
        match self {
            PendingKind::DataWrite => {
                matches!(action, "commit" | "deltacommit" | "replacecommit")
            }
            PendingKind::Compaction => action == "compaction",
            PendingKind::Clustering => action == "clustering",
        }
    }
}

/// Whether a rollback of a target of `action` that a crash left pending is
/// resumed keeping the target's plan: a clustering's.
fn reverts_to_requested(action: &str) -> bool {
    action == "clustering"
}

/// Roll back all pending data instants (Java `rollbackFailedWrites`, EAGER).
///
/// Single-writer: a pending instant whose heartbeat is missing or expired
/// belongs to a failed write and is rolled back. One whose heartbeat is live
/// belongs to a write still running, and fails the call with
/// [`CoreError::WriteConflict`] before anything is rolled back.
/// A rollback left pending by a crash is resumed on its own instant and plan
/// (Java `getPendingRollbackInfos`), whether its target is still pending or
/// already gone; MDT-internal instants are never targets.
///
/// `active_files` is a listing of the active timeline. Returns whether any
/// instant was rolled back, which leaves that listing out of date.
pub(crate) async fn rollback_failed_writes(
    table: &Table,
    active_files: &[FileMetadata],
) -> Result<bool> {
    let listing = timeline_listing(active_files);
    let (initial_pending, initial_rollbacks, initial_completed) = find_pending_instants(listing);
    let has_candidates = !initial_rollbacks.is_empty()
        || initial_pending
            .iter()
            .any(|instant| PendingKind::DataWrite.matches(&instant.action));
    if !has_candidates {
        return Ok(false);
    }
    // Wait for any in-flight commit completion task to finish and release the
    // table lock, then re-list so we never delete files of an instant that just
    // completed.
    table.heartbeats.settle_all().await;
    let _critical_section = crate::write::lock::lock_provider_for(table).lock().await?;
    let relisted = list_timeline(
        table.file_system_view.storage.as_ref(),
        &timeline_dir(table),
    )
    .await?;
    let relisted_completed: std::collections::HashSet<&str> = relisted
        .completed
        .iter()
        .map(|(timestamp, _)| timestamp.as_str())
        .collect();
    let initial_completed_refs: std::collections::HashSet<&str> =
        initial_completed.iter().map(String::as_str).collect();
    let completed_changed = relisted_completed != initial_completed_refs;
    let rolled_back =
        rollback_pending_instants(table, PendingKind::DataWrite, relisted, None).await?;
    // When a commit completed while waiting for the lock, the caller's initial
    // timeline listing is stale; signal true so `reload_timeline_for_write`
    // reloads from storage instead of reusing it.
    Ok(rolled_back || completed_changed)
}

/// [`rollback_failed_writes`] for the one pending data instant `instant`,
/// with any rollback a crash left pending on it. Returns whether there was
/// one to roll back. The caller named the instant as failed, so its heartbeat
/// is not read (Java `BaseHoodieWriteClient#rollback`).
pub(crate) async fn rollback_pending_write(
    table: &Table,
    active_files: &[FileMetadata],
    instant: &str,
) -> Result<bool> {
    rollback_pending_instants(
        table,
        PendingKind::DataWrite,
        timeline_listing(active_files),
        Some(instant),
    )
    .await
}

/// Roll back a compaction a crash left pending, deleting the base files its
/// markers list, before a new one is planned.
///
/// A compaction whose heartbeat is live is running elsewhere, and fails the
/// call with [`CoreError::WriteConflict`] before anything is rolled back.
///
/// Java keeps the plan and reverts the instant to requested so the same plan
/// runs again; this writer plans afresh from the latest file slices, which
/// under its single-writer model names the same log files plus any appended
/// since. A plan another engine scheduled is left alone and fails the call:
/// that engine may be executing it, and expects to find it.
pub(crate) async fn rollback_pending_compactions(table: &Table) -> Result<()> {
    // Wait for any cancelled compaction's commit task to finish and release
    // the table lock before listing, so we never roll back a compaction whose
    // commit file is still being stored. Released on return before
    // `request_compaction` takes the lock.
    table.heartbeats.settle_all().await;
    let _critical_section = crate::write::lock::lock_provider_for(table).lock().await?;
    let storage = table.file_system_view.storage.clone();
    let timeline = timeline_dir(table);
    let listing = list_timeline(storage.as_ref(), &timeline).await?;
    let (pending, _, _) = find_pending_instants(listing.clone());
    for instant in pending.iter().filter(|i| i.action == "compaction") {
        let requested = format!("{timeline}/{}.compaction.requested", instant.timestamp);
        let ours = match storage.get_file_data(&requested).await {
            Ok(bytes) => crate::metadata::compaction::CompactionPlan::from_avro_bytes(&bytes)
                .is_ok_and(|plan| plan.is_scheduled_by_hudi_rs()),
            Err(_) => false,
        };
        if !ours {
            return Err(CoreError::Unsupported(format!(
                "compaction {} is pending and was not scheduled by hudi-rs; complete it with \
                 the engine that scheduled it before compacting here",
                instant.timestamp
            )));
        }
    }
    // A compaction keeps a heartbeat while it runs, so one that is live is
    // running in another handle or process, not crashed.
    let compactions: Vec<&PendingInstant> = pending
        .iter()
        .filter(|instant| instant.action == "compaction")
        .collect();
    ensure_no_live_heartbeat(table, storage.as_ref(), &compactions).await?;
    rollback_pending_instants(table, PendingKind::Compaction, listing, None).await?;
    Ok(())
}

/// The pending table services of `action` on the timeline, oldest first, each
/// with whether its heartbeat looks live now. Only a hint, for ordering and for
/// deciding whether to start a runner: [`claim_pending_table_service`] decides,
/// and this reads the heartbeats without consuming what the handle records
/// about them.
///
/// A table service keeps a heartbeat while it runs, so one whose heartbeat is
/// live is running in another handle or process, not crashed.
pub(crate) async fn pending_table_services(
    table: &Table,
    action: &Action,
) -> Result<Vec<(String, bool)>> {
    ensure_planned_table_service(action)?;
    let storage = table.file_system_view.storage.clone();
    let listing = list_timeline(storage.as_ref(), &timeline_dir(table)).await?;
    let expiry = HeartbeatSettings::from_configs(&table.hudi_configs)?.expiry();
    let mut services = Vec::new();
    for instant in listing
        .pending
        .iter()
        .filter(|i| i.action == action.as_ref())
    {
        table.heartbeats.settle(&instant.timestamp).await;
        let live = match table.heartbeats.is_live_here(&instant.timestamp) {
            Some(live) => live,
            None => heartbeat_age(storage.as_ref(), &instant.timestamp)
                .await?
                .is_some_and(|age| age <= expiry),
        };
        services.push((instant.timestamp.clone(), live));
    }
    Ok(services)
}

/// Refuse an action that is not a table service run from a plan in its
/// requested file. A replace commit in particular is also an insert
/// overwrite's, a data write whose requested file is no plan to claim.
fn ensure_planned_table_service(action: &Action) -> Result<()> {
    match action {
        Action::Compaction | Action::Clean | Action::Clustering => Ok(()),
        other => Err(CoreError::InvalidValue(format!(
            "{} is not a table service that runs from a plan",
            other.as_ref()
        ))),
    }
}

/// Claim the pending table service `instant` of `action` for this handle to
/// run (Java `BaseHoodieTableServiceClient#compact` and its peers): under the
/// table lock, refuse it when it is not pending with a plan, or when its
/// heartbeat is live because another handle or process runs it, and start its
/// heartbeat. Checking and starting in one critical section keeps two runners
/// from both taking it. Returns whether this call started the heartbeat, which
/// only then is this handle's to stop.
///
/// Fails with [`CoreError::InvalidValue`] when `instant` is not a pending
/// `action` with a plan, and with [`CoreError::WriteConflict`] when its
/// heartbeat is live.
pub(crate) async fn claim_pending_table_service(
    table: &Table,
    instant: &str,
    action: &Action,
) -> Result<bool> {
    ensure_planned_table_service(action)?;
    let action = action.as_ref();
    // A stop of this handle's dropped run of the instant can wait on a slow
    // refresh; waited for under the lock, it would hold up every writer.
    table.heartbeats.settle(instant).await;
    let _lease = crate::write::lock::lock_provider_for(table).lock().await?;
    let storage = table.file_system_view.storage.clone();
    let listing = list_timeline(storage.as_ref(), &timeline_dir(table)).await?;
    if let Some((_, completed_action)) = listing.completed.iter().find(|(ts, _)| ts == instant) {
        return Err(CoreError::InvalidValue(format!(
            "{service} {instant} cannot run: {completed} {instant} is already completed",
            service = action,
            completed = completed_action
        )));
    }
    let pending = listing
        .pending
        .iter()
        .find(|pending| pending.timestamp == instant && pending.action == action)
        .filter(|pending| {
            pending
                .fencing_files
                .iter()
                .any(|name| name.ends_with(".requested"))
        })
        .ok_or_else(|| {
            CoreError::InvalidValue(format!(
                "{action} {instant} cannot run: the timeline holds no requested {action} \
                 at that instant"
            ))
        })?;
    ensure_no_live_heartbeat(table, storage.as_ref(), &[pending]).await?;
    table
        .heartbeats
        .start(
            storage.clone(),
            instant,
            HeartbeatSettings::from_configs(&table.hudi_configs)?,
            table.current_write_scope(),
        )
        .await
}

/// Make the pending clustering `instant`, which this handle has claimed, ready
/// to run from its plan (Java `HoodieTable#rollbackInflightClustering`): one a
/// crash left inflight is rolled back from its markers by a rollback instant
/// and reverted to requested, keeping the plan; a rollback a crash left
/// pending on it is resumed. A requested one is left as is.
///
/// It runs under the table lock, where claims and completions run, and only
/// while this handle's heartbeat of `instant` has not expired: another runner
/// may have claimed the instant since, and the markers and the inflight file
/// are then that runner's. The heartbeat is read again right before the
/// deletes. The lock spans one process, so a runner that stalls past its
/// expiry between that read and the deletes can still delete the files of a
/// runner in another process.
pub(crate) async fn revert_clustering_to_requested(table: &Table, instant: &str) -> Result<()> {
    let _critical_section = crate::write::lock::lock_provider_for(table).lock().await?;
    table.heartbeats.ensure_not_expired(instant)?;
    let storage = table.file_system_view.storage.clone();
    let listing = list_timeline(storage.as_ref(), &timeline_dir(table)).await?;
    rollback_pending_instants(table, PendingKind::Clustering, listing, Some(instant)).await?;
    Ok(())
}

/// Resume the pending rollbacks of clusterings whose plans are gone, as an
/// interrupted rollback that also deleted its target's requested file leaves
/// them: nothing runs that clustering again, so nothing else would finish what
/// the rollback started. One whose target completed is left, with a warning,
/// for the engine that scheduled it.
pub(crate) async fn resume_orphaned_clustering_rollbacks(table: &Table) -> Result<()> {
    let storage = table.file_system_view.storage.clone();
    let timeline = timeline_dir(table);
    let listing = list_timeline(storage.as_ref(), &timeline).await?;
    let (pending, pending_rollbacks, completed) = find_pending_instants(listing.clone());
    let mut orphaned = Vec::new();
    for rollback in pending_rollbacks {
        let rollback_ts = rollback.timestamp.clone();
        let Some(rollback) =
            load_pending_rollback(storage.as_ref(), &timeline, rollback, false, false).await?
        else {
            continue;
        };
        let Some(target) = rollback.plan.instant_to_rollback else {
            continue;
        };
        if !PendingKind::Clustering.matches(&target.action)
            || pending.iter().any(|p| p.timestamp == target.commit_time)
        {
            continue;
        }
        if completed.contains(&target.commit_time) {
            log::warn!(
                "pending rollback {rollback_ts} targets completed {} {}; it is left for the \
                 engine that scheduled it",
                target.action,
                target.commit_time
            );
            continue;
        }
        orphaned.push(target.commit_time);
    }
    for target in orphaned {
        rollback_pending_instants(
            table,
            PendingKind::Clustering,
            listing.clone(),
            Some(&target),
        )
        .await?;
    }
    Ok(())
}

/// Roll back the pending instants of `kind` in `listing`, or only the one
/// at `only` when given, and resume the pending rollbacks that target one. Returns
/// whether there was any.
async fn rollback_pending_instants(
    table: &Table,
    kind: PendingKind,
    listing: TimelineListing,
    only: Option<&str>,
) -> Result<bool> {
    let storage = table.file_system_view.storage.clone();
    let timeline = timeline_dir(table);
    let (mut pending, pending_rollbacks, completed) = find_pending_instants(listing);
    pending.retain(|instant| {
        kind.matches(&instant.action)
            && only.is_none_or(|only| instant.timestamp == only)
            // A requested clustering wrote nothing, so it runs as it is.
            && (kind != PendingKind::Clustering
                || instant.fencing_files.iter().any(|n| n.ends_with(".inflight")))
    });
    let mut resumable = HashMap::new();
    for rollback in pending_rollbacks {
        // A rollback of one instant leaves other rollbacks' plans alone.
        let Some(rollback) =
            load_pending_rollback(storage.as_ref(), &timeline, rollback, only.is_none(), false)
                .await?
        else {
            continue;
        };
        let Some(target) = rollback.plan.instant_to_rollback.clone() else {
            continue;
        };
        // A rollback follows its target: a data write's to the eager pass
        // every write runs, a table service's to its verb.
        if !kind.matches(&target.action) || only.is_some_and(|only| target.commit_time != only) {
            continue;
        }
        // Java reverts a completed target to inflight before deleting its
        // files; deleting them under a published commit would corrupt it.
        if completed.contains(&target.commit_time) {
            return Err(CoreError::Unsupported(format!(
                "pending rollback {} targets completed instant {}; complete the rollback \
                 with the engine that scheduled it",
                rollback.timestamp, target.commit_time
            )));
        }
        resumable.entry(target.commit_time).or_insert(rollback);
    }
    if kind == PendingKind::DataWrite && only.is_none() {
        pending = failed_writes(table, storage.as_ref(), &timeline, pending, &resumable).await?;
    }
    let mut targets: Vec<(String, Option<PendingInstant>)> = pending
        .into_iter()
        .map(|instant| (instant.timestamp.clone(), Some(instant)))
        .collect();
    targets.extend(
        resumable
            .keys()
            .filter(|ts| !targets.iter().any(|(t, _)| t == *ts))
            .map(|ts| (ts.clone(), None))
            .collect::<Vec<_>>(),
    );
    targets.sort_by(|a, b| a.0.cmp(&b.0));
    let rolled_back = !targets.is_empty();
    for (failed_ts, instant) in targets {
        let rollback = resumable.remove(&failed_ts);
        rollback_instant(
            table,
            storage.as_ref(),
            &timeline,
            &failed_ts,
            instant.as_ref(),
            rollback,
        )
        .await?;
    }
    Ok(rolled_back)
}

/// Fail with [`CoreError::WriteConflict`] when one of `candidates` has a
/// live heartbeat: a write still running, in another handle or process, or an
/// instant this handle keeps open.
async fn ensure_no_live_heartbeat(
    table: &Table,
    storage: &Storage,
    candidates: &[&PendingInstant],
) -> Result<()> {
    let expiry = HeartbeatSettings::from_configs(&table.hudi_configs)?.expiry();
    let ages = futures::future::try_join_all(candidates.iter().map(|instant| async {
        table.heartbeats.settle(&instant.timestamp).await;
        if table.heartbeats.take_abandoned(&instant.timestamp) {
            return Ok(None);
        }
        heartbeat_age(storage, &instant.timestamp).await
    }))
    .await?;
    let Some((instant, age)) = candidates
        .iter()
        .zip(&ages)
        .find_map(|(instant, age)| age.filter(|age| *age <= expiry).map(|age| (instant, age)))
    else {
        return Ok(());
    };
    if table.heartbeats.runs_unscoped(&instant.timestamp) {
        return Err(CoreError::instant_lost(format!(
            "{} {} is open on this table handle, started with start_commit; commit or \
             roll it back before another write",
            instant.action, instant.timestamp
        )));
    }
    Err(CoreError::instant_lost(format!(
        "{} {} is pending and its heartbeat is live, last stored {} ms ago (it expires \
         after {} ms): another writer is writing to the table",
        instant.action,
        instant.timestamp,
        age.as_millis(),
        expiry.as_millis()
    )))
}

/// The start guard of a write that rolls nothing back
/// (`Table::start_commit`): fails with [`CoreError::WriteConflict`] when a
/// pending data write in `listing` has a live heartbeat, other than an open
/// instant this handle keeps, so several staged instants of one handle may
/// stay open together. Returns the other pending data writes, which are
/// failed: their heartbeats are missing or expired.
pub(crate) async fn ensure_no_other_live_writer(
    table: &Table,
    listing: TimelineListing,
) -> Result<std::collections::HashSet<String>> {
    let (pending, _, _) = find_pending_instants(listing);
    let candidates: Vec<&PendingInstant> = pending
        .iter()
        .filter(|instant| {
            PendingKind::DataWrite.matches(&instant.action)
                && !table.heartbeats.runs_unscoped(&instant.timestamp)
        })
        .collect();
    let storage = table.file_system_view.storage.clone();
    ensure_no_live_heartbeat(table, storage.as_ref(), &candidates).await?;
    Ok(candidates
        .into_iter()
        .map(|instant| instant.timestamp.clone())
        .collect())
}

/// The pending data writes among `pending` that failed, judged by their
/// heartbeats (Java `getInstantsToRollbackForLazyCleanPolicy`). A target of a
/// rollback being resumed was judged before. One whose heartbeat is live is a
/// write still running, and refuses the write that found it. The others are
/// checked against a fresh listing, since a write that completed after
/// `pending` was listed has deleted its heartbeat by now.
async fn failed_writes(
    table: &Table,
    storage: &Storage,
    timeline_dir: &str,
    pending: Vec<PendingInstant>,
    resumable: &HashMap<String, PendingRollback>,
) -> Result<Vec<PendingInstant>> {
    let candidates: Vec<&PendingInstant> = pending
        .iter()
        .filter(|instant| !resumable.contains_key(&instant.timestamp))
        .collect();
    if candidates.is_empty() {
        return Ok(pending);
    }
    ensure_no_live_heartbeat(table, storage, &candidates).await?;
    let still_pending: std::collections::HashSet<String> = list_timeline(storage, timeline_dir)
        .await?
        .pending
        .into_iter()
        .map(|instant| instant.timestamp)
        .collect();
    Ok(pending
        .into_iter()
        .filter(|instant| {
            resumable.contains_key(&instant.timestamp) || still_pending.contains(&instant.timestamp)
        })
        .collect())
}

/// Reads a pending rollback's plan. An unreadable plan on a rollback that
/// never reached inflight is deleted when `delete_unreadable` (nothing ran
/// yet); one that did is skipped, as Java does. With `fail_on_read_error`, a
/// failed read of a plan that exists fails the call instead of counting as
/// unreadable.
async fn load_pending_rollback(
    storage: &Storage,
    timeline_dir: &str,
    rollback: PendingInstant,
    delete_unreadable: bool,
    fail_on_read_error: bool,
) -> Result<Option<PendingRollback>> {
    let requested = format!("{}.rollback.requested", rollback.timestamp);
    let inflight = rollback
        .fencing_files
        .iter()
        .any(|n| n.ends_with(".inflight"));
    let plan = match storage
        .get_file_data(&format!("{timeline_dir}/{requested}"))
        .await
    {
        Ok(bytes) => HoodieRollbackPlan::from_avro_bytes(&bytes).ok(),
        Err(crate::storage::error::StorageError::ObjectStoreError(
            object_store::Error::NotFound { .. },
        )) => None,
        Err(error) if fail_on_read_error => return Err(error.into()),
        Err(_) => None,
    };
    match plan {
        Some(plan) => Ok(Some(PendingRollback {
            timestamp: rollback.timestamp,
            plan,
            inflight,
        })),
        None => {
            if !inflight && delete_unreadable {
                storage
                    .delete_file(&format!("{timeline_dir}/{requested}"))
                    .await?;
            }
            Ok(None)
        }
    }
}

/// The instants that pending rollbacks in `listing` target, from their
/// readable plans. Reads only; a plan that does not parse, or is gone, is
/// skipped, and one that cannot be read fails the call, so a commit is not
/// completed under a rollback it could not see.
pub(crate) async fn pending_rollback_targets(
    table: &Table,
    listing: TimelineListing,
) -> Result<std::collections::HashSet<String>> {
    let storage = table.file_system_view.storage.clone();
    let timeline = timeline_dir(table);
    let (_, pending_rollbacks, _) = find_pending_instants(listing);
    let mut targets = std::collections::HashSet::new();
    for rollback in pending_rollbacks {
        if let Some(rollback) =
            load_pending_rollback(storage.as_ref(), &timeline, rollback, false, true).await?
            && let Some(target) = rollback.plan.instant_to_rollback
        {
            targets.insert(target.commit_time);
        }
    }
    Ok(targets)
}

/// The action infix of a fencing file name: `{ts}.{action}.requested|inflight`
/// or the bare COW forms `{ts}.inflight` / `{ts}.requested` (empty action).
///
/// Must not depend on which of an instant's fencing files is listed first —
/// directory listing order is filesystem-specific (ext4 returns hash order,
/// so `.inflight` can precede `.commit.requested`).
pub(crate) fn action_from_fencing_name(name: &str, timestamp: &str) -> String {
    let rest = name.trim_start_matches(timestamp).trim_start_matches('.');
    match rest {
        "inflight" | "requested" => String::new(),
        other => other
            .trim_end_matches(".requested")
            .trim_end_matches(".inflight")
            .to_string(),
    }
}

/// Pending data, compaction and clustering instants, pending rollback instants, and the
/// timestamps of completed instants.
fn find_pending_instants(
    listing: TimelineListing,
) -> (
    Vec<PendingInstant>,
    Vec<PendingInstant>,
    std::collections::HashSet<String>,
) {
    let mut pending = Vec::new();
    let mut rollbacks = Vec::new();
    for instant in listing.pending {
        match instant.action.as_str() {
            "commit" | "deltacommit" | "replacecommit" | "compaction" | "clustering" => {
                pending.push(instant)
            }
            "rollback" => rollbacks.push(instant),
            // Other table services (clean, indexing) belong to the engine
            // that scheduled them.
            _ => {}
        }
    }
    let completed = listing
        .completed
        .into_iter()
        .map(|(timestamp, _)| timestamp)
        .collect();
    (pending, rollbacks, completed)
}

/// List a timeline directory's pending and completed instants. A missing
/// directory is an empty timeline.
pub(crate) async fn list_timeline(
    storage: &Storage,
    timeline_dir: &str,
) -> Result<TimelineListing> {
    let files = match storage.list_files(Some(timeline_dir)).await {
        Ok(files) => files,
        Err(crate::storage::error::StorageError::ObjectStoreError(
            object_store::Error::NotFound { .. },
        )) => return Ok(TimelineListing::default()),
        Err(error) => return Err(error.into()),
    };
    Ok(timeline_listing(&files))
}

/// The pending and completed instants among a timeline directory's `files`.
pub(crate) fn timeline_listing(files: &[FileMetadata]) -> TimelineListing {
    let mut completed = Vec::new();
    let mut fenced: HashMap<String, (String, Vec<String>)> = HashMap::new();
    for file in files {
        let name = &file.name;
        let Some(first) = name.chars().next() else {
            continue;
        };
        if !first.is_ascii_digit() {
            continue;
        }
        let timestamp: String = name.chars().take_while(char::is_ascii_digit).collect();
        if name.ends_with(".requested") || name.ends_with(".inflight") {
            let action = action_from_fencing_name(name, &timestamp);
            let entry = fenced
                .entry(timestamp)
                .or_insert_with(|| (action.clone(), Vec::new()));
            // Prefer the action-bearing name (COW inflight has no action infix).
            if entry.0.is_empty() && !action.is_empty() {
                entry.0 = action;
            }
            entry.1.push(name.clone());
        } else if let Some((_, action)) = name.split_once('.') {
            completed.push((timestamp, action.to_string()));
        }
    }
    let completed_timestamps: std::collections::HashSet<&str> = completed
        .iter()
        .map(|(timestamp, _)| timestamp.as_str())
        .collect();
    let mut pending: Vec<PendingInstant> = fenced
        .into_iter()
        .filter(|(timestamp, _)| !completed_timestamps.contains(timestamp.as_str()))
        .map(|(timestamp, (action, fencing_files))| PendingInstant {
            timestamp,
            action: if action.is_empty() {
                "commit".to_string()
            } else {
                action
            },
            fencing_files,
        })
        .collect();
    pending.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
    TimelineListing { pending, completed }
}

/// Java `MarkerBasedRollbackStrategy` at table version 8+: one request per
/// marker, deleting the file whether base or log, by absolute path.
async fn rollback_requests_from_markers(
    table: &Table,
    storage: &Storage,
    failed_ts: &str,
) -> Result<Vec<HoodieRollbackRequest>> {
    // Markers tell us exactly what the failed write intended to put. A crash
    // before markers means no data or MDT files were written (markers are
    // written first), so an empty list still produces a valid rollback.
    let markers = read_markers(storage, failed_ts).await?;
    let base = table.base_url();
    let base = base.as_str().trim_end_matches('/');
    let mut requests = Vec::new();
    for marker in &markers {
        let Some((file_path, _io_type)) = parse_marker_name(marker) else {
            continue;
        };
        let (partition, file_name) = match file_path.rsplit_once('/') {
            Some((partition, name)) => (partition, name),
            None => ("", file_path.as_str()),
        };
        let file_id = file_name
            .trim_start_matches('.')
            .split('_')
            .next()
            .unwrap_or_default();
        requests.push(HoodieRollbackRequest {
            partition_path: partition.to_string(),
            file_id: Some(file_id.to_string()),
            latest_base_instant: Some(failed_ts.to_string()),
            files_to_be_deleted: vec![format!("{base}/{file_path}")],
            log_blocks_to_be_deleted: Some(HashMap::new()),
        });
    }
    Ok(requests)
}

/// The table-relative form of a path in a rollback plan, matched on the path
/// so the scheme spelling a plan's writer used does not matter (Java
/// `FSUtils.getRelativePartitionPath`). Java writes these paths unescaped
/// (`StoragePath.toString`), so they are split as text rather than parsed as
/// URLs, which would escape them a second time.
fn relative_to_base(base: &url::Url, path: &str) -> Result<String> {
    if let Some(relative) = path
        .strip_prefix(base.as_str().trim_end_matches('/'))
        .and_then(|rest| rest.strip_prefix('/'))
    {
        return Ok(relative.to_string());
    }
    let not_under_base = || {
        CoreError::Unsupported(format!(
            "rollback plan path {path} is not under the table base path {base}"
        ))
    };
    let raw_path = match path.split_once(':') {
        Some((scheme, rest))
            if scheme.starts_with(|c: char| c.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c)) =>
        {
            match rest.strip_prefix("//") {
                Some(rest) => {
                    let (authority, raw_path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
                    if bucket_of(authority) != bucket_of(base.authority()) {
                        return Err(not_under_base());
                    }
                    raw_path
                }
                None => rest,
            }
        }
        _ if !path.starts_with('/') => return Ok(path.to_string()),
        _ => path,
    };
    let base_path = percent_encoding::percent_decode_str(base.path())
        .decode_utf8()
        .map_err(|_| not_under_base())?;
    raw_path
        .strip_prefix(base_path.trim_end_matches('/'))
        .and_then(|rest| rest.strip_prefix('/'))
        .map(str::to_string)
        .ok_or_else(not_under_base)
}

/// The bucket or container an authority names, so spellings of one store
/// compare equal: `abfss://container@account...` and `az://container` share a
/// container, and `hdfs://nn` and `hdfs://nn:8020` share a namenode.
fn bucket_of(authority: &str) -> &str {
    if let Some((container, _)) = authority.split_once('@') {
        return container;
    }
    authority
        .rsplit_once(':')
        .filter(|(_, port)| port.chars().all(|c| c.is_ascii_digit()))
        .map_or(authority, |(host, _)| host)
}

async fn rollback_instant(
    table: &Table,
    storage: &Storage,
    timeline_dir: &str,
    failed_ts: &str,
    pending: Option<&PendingInstant>,
    resumed: Option<PendingRollback>,
) -> Result<()> {
    let start_time = std::time::Instant::now();
    if table.is_metadata_table_enabled() {
        ensure_metadata_rollback_allowed(storage, failed_ts).await?;
    }

    // Persist the plan before deleting anything, so a rollback interrupted
    // midway is resumed from the same plan and instant.
    let (rollback_ts, plan) = match resumed {
        Some(rollback) => {
            if !rollback.inflight {
                storage
                    .put_file_if_absent(
                        &format!("{timeline_dir}/{}.rollback.inflight", rollback.timestamp),
                        Vec::new(),
                    )
                    .await?;
            }
            (rollback.timestamp, rollback.plan)
        }
        None => {
            let action = pending.map_or("commit", |p| p.action.as_str());
            let plan = HoodieRollbackPlan {
                instant_to_rollback: Some(HoodieInstantInfo {
                    commit_time: failed_ts.to_string(),
                    action: action.to_string(),
                }),
                rollback_requests: Some(
                    rollback_requests_from_markers(table, storage, failed_ts).await?,
                ),
                version: Some(1),
            };
            let rollback_ts = generate_instant_time(&crate::write::metadata::timeline_timezone(
                &table.hudi_configs,
            ))
            .await;
            storage
                .put_file_if_absent(
                    &format!("{timeline_dir}/{rollback_ts}.rollback.requested"),
                    plan.to_avro_bytes()?,
                )
                .await?;
            storage
                .put_file_if_absent(
                    &format!("{timeline_dir}/{rollback_ts}.rollback.inflight"),
                    Vec::new(),
                )
                .await?;
            (rollback_ts, plan)
        }
    };
    let target = plan.instant_to_rollback.unwrap_or(HoodieInstantInfo {
        commit_time: failed_ts.to_string(),
        action: "commit".to_string(),
    });

    let base = table.base_url();
    let mut partition_meta: HashMap<String, HoodieRollbackPartitionMetadata> = HashMap::new();
    let mut total_deleted = 0i32;
    // Validate the whole plan before deleting anything. A later request can
    // contain an unsupported log block or a path outside the table.
    let mut paths = Vec::new();
    for request in plan.rollback_requests.into_iter().flatten() {
        if request
            .log_blocks_to_be_deleted
            .as_ref()
            .is_some_and(|blocks| !blocks.is_empty())
        {
            return Err(CoreError::Unsupported(format!(
                "rollback {rollback_ts} appends rollback blocks to log files, which table \
                 version 8+ does not use"
            )));
        }
        for file in request.files_to_be_deleted {
            paths.push(relative_to_base(&base, &file)?);
            let meta = partition_meta
                .entry(request.partition_path.clone())
                .or_insert_with(|| HoodieRollbackPartitionMetadata {
                    partition_path: request.partition_path.clone(),
                    ..Default::default()
                });
            total_deleted += 1;
            meta.success_delete_files.push(file);
        }
    }
    // The runner that claimed the clustering reverts it, so it must hold it
    // still: see `revert_clustering_to_requested`.
    if reverts_to_requested(&target.action) {
        table.heartbeats.ensure_not_expired(failed_ts)?;
    }
    // A surviving file must fail the rollback before the instant is unfenced.
    // Otherwise it can appear committed once archival passes the instant.
    storage.delete_files(paths).await?;

    // Remove what the crashed write left in the MDT. Required: once the failed
    // instant's fencing files are gone, the valid-instants fence would start
    // trusting an orphaned MDT deltacommit.
    if table.is_metadata_table_enabled() {
        rollback_orphan_mdt_writes(storage, failed_ts).await?;
    }

    // Java order: inflight first, then requested, before the rollback
    // completes (`finishRollback`). A failure leaves the rollback pending, so
    // the next write resumes it instead of planning a second one. A
    // clustering keeps both until the rollback completes, and then only its
    // plan (`rollbackInflightInstant` then
    // `revertInstantFromInflightToRequested`).
    let fencing_files = pending
        .map(|p| p.fencing_files.as_slice())
        .unwrap_or_default();
    let reverts_to_requested = reverts_to_requested(&target.action);
    if !reverts_to_requested {
        for fencing in fencing_files
            .iter()
            .filter(|n| n.ends_with(".inflight"))
            .chain(fencing_files.iter().filter(|n| n.ends_with(".requested")))
        {
            storage
                .delete_file(&format!("{timeline_dir}/{fencing}"))
                .await?;
        }
    }

    let metadata = HoodieRollbackMetadata {
        start_rollback_time: rollback_ts.clone(),
        time_taken_in_millis: start_time.elapsed().as_millis() as i64,
        total_files_deleted: total_deleted,
        commits_rollback: vec![failed_ts.to_string()],
        partition_metadata: partition_meta,
        version: Some(1),
        instants_rollback: vec![target],
    };
    // Rollback runs only on timeline layout 2 (enforced by
    // `ensure_writable_table_version`), so completed rollbacks always carry a
    // distinct completion timestamp.
    let completion = generate_instant_time(&crate::write::metadata::timeline_timezone(
        &table.hudi_configs,
    ))
    .await;
    storage
        .put_file_if_absent(
            &format!("{timeline_dir}/{rollback_ts}_{completion}.rollback"),
            metadata.to_avro_bytes()?,
        )
        .await?;

    if reverts_to_requested {
        for fencing in fencing_files.iter().filter(|n| n.ends_with(".inflight")) {
            storage
                .delete_file(&format!("{timeline_dir}/{fencing}"))
                .await?;
        }
    }

    delete_marker_dir(storage, failed_ts).await;
    // A reverted clustering stays pending and the runner that claimed it
    // holds its heartbeat; deleting that would let another runner take the
    // instant. One whose plan is gone has no runner, so its heartbeat goes.
    if reverts_to_requested && pending.is_some() {
        return Ok(());
    }
    // Java `WriterHeartbeatUtils.deleteHeartbeatFile`: never fatal, since the
    // rollback is complete and no write reads the heartbeat of an instant that
    // is not pending.
    if let Err(error) = storage.delete_file(&heartbeat_path(failed_ts)).await {
        log::warn!("Unable to delete heartbeat for instant {failed_ts}: {error}");
    }
    Ok(())
}

/// The file names on the MDT's active timeline, none when it has no timeline.
async fn mdt_timeline_names(storage: &Storage) -> Result<Vec<String>> {
    let mdt_timeline = format!("{METADATA_BASE}/.hoodie/timeline");
    match storage.list_files(Some(&mdt_timeline)).await {
        Ok(files) => Ok(files.into_iter().map(|file| file.name).collect()),
        Err(crate::storage::error::StorageError::ObjectStoreError(
            object_store::Error::NotFound { .. },
        )) => Ok(Vec::new()),
        Err(error) => Err(error.into()),
    }
}

/// Refuse to roll back `failed_ts` once the latest MDT compaction folded its
/// completed MDT deltacommit in (Java
/// `HoodieBackedTableMetadataWriter.validateRollback`). Deleting the
/// deltacommit would leave the compacted base file listing the failed write's
/// files, which read as committed once archival passes the instant.
pub(crate) async fn ensure_metadata_rollback_allowed(
    storage: &Storage,
    failed_ts: &str,
) -> Result<()> {
    refuse_rollback_folded_into_compaction(&mdt_timeline_names(storage).await?, failed_ts)
}

fn refuse_rollback_folded_into_compaction(
    timeline_names: &[String],
    failed_ts: &str,
) -> Result<()> {
    let completed = |name: &str, action: &str| -> Option<(String, String)> {
        let (requested, completion) = name.strip_suffix(action)?.split_once('_')?;
        Some((requested.to_string(), completion.to_string()))
    };
    let Some(completion) = timeline_names
        .iter()
        .filter_map(|name| completed(name, ".deltacommit"))
        .find(|(requested, _)| requested == failed_ts)
        .map(|(_, completion)| completion)
    else {
        return Ok(());
    };
    let Some(compaction) = crate::write::archival::latest_completed_compaction(
        timeline_names.iter().map(String::as_str),
    ) else {
        return Ok(());
    };
    if completion <= compaction {
        return Err(CoreError::Write(format!(
            "cannot roll back {failed_ts}: its metadata table deltacommit completed at \
             {completion}, so the latest metadata table compaction {compaction} includes it; \
             restore the table with Spark to an instant before {failed_ts}, as hudi-rs has no \
             restore yet"
        )));
    }
    Ok(())
}

/// The log files named by `instant` in every metadata table partition, as
/// paths from the table's base.
pub(crate) async fn metadata_logs_of(storage: &Storage, instant: &str) -> Result<Vec<String>> {
    let mut partitions = match storage.list_dirs(Some(METADATA_BASE)).await {
        Ok(partitions) => partitions,
        Err(crate::storage::error::StorageError::ObjectStoreError(
            object_store::Error::NotFound { .. },
        )) => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    // Only the listings are independent.
    let log_pattern = &format!("_{instant}.log.");
    partitions.retain(|partition| partition != ".hoodie");
    let logs = bounded_in_order(&partitions, MAX_CONCURRENT_LISTS, |partition| async move {
        let dir = format!("{METADATA_BASE}/{partition}");
        let files = match storage.list_files(Some(&dir)).await {
            Ok(files) => files,
            Err(crate::storage::error::StorageError::ObjectStoreError(
                object_store::Error::NotFound { .. },
            )) => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        // MDT log files embed the data instant: `.{fileId}_{ts}.log.N_...`.
        Ok(files
            .into_iter()
            .filter(|file| file.name.contains(log_pattern))
            .map(|file| format!("{dir}/{}", file.name))
            .collect::<Vec<_>>())
    })
    .await?;
    Ok(logs.into_iter().flatten().collect())
}

/// Delete the logs of `instant` in the metadata table that its delta commit
/// does not name, `named` holding the paths its write stats give, from the
/// metadata table's base (Java `HoodieTable#reconcileAgainstMarkers`, which
/// deletes files a marker records and no write stat names). A table service
/// runner another one overtook can store such a log in a file group the
/// completing runner never writes, which the completed instant would
/// otherwise hand to readers.
pub(crate) async fn remove_unnamed_metadata_logs(
    storage: &Storage,
    instant: &str,
    named: &HashSet<String>,
) -> Result<()> {
    for path in metadata_logs_of(storage, instant).await? {
        let relative = path
            .strip_prefix(&format!("{METADATA_BASE}/"))
            .unwrap_or(&path);
        if !named.contains(relative) {
            log::warn!("removing metadata table log {path}, which {instant} does not commit");
            storage.delete_file(&path).await?;
        }
    }
    Ok(())
}

/// Delete what a failed data instant wrote to the MDT: its instant-named log
/// files in every MDT partition, then its MDT timeline files. The log files
/// are written while the MDT instant is fenced, and a write can fail with
/// either done first, so each is deleted whether or not the other exists.
/// (Java rolls the MDT deltacommit back via the MDT write client; deletion is
/// the single-writer equivalent, since the log files are per-instant and never
/// shared.)
pub(crate) async fn rollback_orphan_mdt_writes(storage: &Storage, failed_ts: &str) -> Result<()> {
    let mdt_timeline = format!("{METADATA_BASE}/.hoodie/timeline");
    let timeline_names = mdt_timeline_names(storage).await?;
    refuse_rollback_folded_into_compaction(&timeline_names, failed_ts)?;
    let mdt_instant_files: Vec<String> = timeline_names
        .into_iter()
        .filter(|name| {
            name.starts_with(&format!("{failed_ts}_")) || name.starts_with(&format!("{failed_ts}."))
        })
        .collect();
    // Every log goes before the MDT instant files do, so they stay in place
    // for a retry if any log deletion fails.
    storage
        .delete_files(metadata_logs_of(storage, failed_ts).await?)
        .await?;
    for name in mdt_instant_files {
        storage
            .delete_file(&format!("{mdt_timeline}/{name}"))
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        action_from_fencing_name, refuse_rollback_folded_into_compaction, relative_to_base,
    };

    /// A completed MDT deltacommit is refused once a compaction requested at or
    /// after its completion folded it in, and allowed otherwise.
    #[test]
    fn test_rollback_refused_once_the_latest_mdt_compaction_includes_it() {
        // Instant `n` of a timeline whose instants are one millisecond apart.
        let t = |n: u32| format!("2026010100000{n:04}");
        let refuse = |names: &[String], failed: u32| {
            refuse_rollback_folded_into_compaction(names, &t(failed))
        };
        let completed = |requested: u32, completion: u32, action: &str| {
            format!("{}_{}.{action}", t(requested), t(completion))
        };

        let folded = vec![completed(2, 3, "deltacommit"), completed(4, 5, "commit")];
        let error = refuse(&folded, 2).unwrap_err();
        assert!(
            error.to_string().contains("restore the table with Spark"),
            "{error}"
        );
        let at_request = vec![completed(2, 4, "deltacommit"), completed(4, 5, "commit")];
        assert!(refuse(&at_request, 2).is_err());

        // Completed after the compaction was requested: not in its base file.
        let after = vec![completed(2, 5, "deltacommit"), completed(4, 6, "commit")];
        assert!(refuse(&after, 2).is_ok());
        // Not completed, or no compaction: nothing was folded in.
        let pending = vec![
            format!("{}.deltacommit.inflight", t(2)),
            completed(4, 5, "commit"),
        ];
        assert!(refuse(&pending, 2).is_ok());
        let uncompacted = vec![completed(2, 3, "deltacommit")];
        assert!(refuse(&uncompacted, 2).is_ok());
    }

    /// Plan paths written by either engine resolve to the same table-relative
    /// path, whatever scheme spelling the writer used.
    #[test]
    fn test_relative_to_base_accepts_any_scheme_spelling() {
        let base = url::Url::parse("file:///tmp/t/").unwrap();
        for path in [
            "file:///tmp/t/city=sf/f.parquet",
            "file:/tmp/t/city=sf/f.parquet",
            "/tmp/t/city=sf/f.parquet",
            "city=sf/f.parquet",
        ] {
            assert_eq!(relative_to_base(&base, path).unwrap(), "city=sf/f.parquet");
        }
        let s3 = url::Url::parse("s3://bucket/t").unwrap();
        assert_eq!(
            relative_to_base(&s3, "s3a://bucket/t/f.parquet").unwrap(),
            "f.parquet"
        );
        for (base, path) in [
            (
                "az://container/t",
                "abfss://container@acct.dfs.core.windows.net/t/f.parquet",
            ),
            (
                "abfss://container@acct.dfs.core.windows.net/t",
                "az://container/t/f.parquet",
            ),
            ("hdfs://nn/t", "hdfs://nn:8020/t/f.parquet"),
            ("hdfs://nn:8020/t", "hdfs://nn/t/f.parquet"),
        ] {
            let base = url::Url::parse(base).unwrap();
            assert_eq!(
                relative_to_base(&base, path).unwrap(),
                "f.parquet",
                "{path}"
            );
        }
        let az = url::Url::parse("az://container/t").unwrap();
        assert!(
            relative_to_base(&az, "abfss://other@acct.dfs.core.windows.net/t/f.parquet").is_err()
        );
        let hdfs = url::Url::parse("hdfs://nn/t").unwrap();
        assert!(relative_to_base(&hdfs, "hdfs://nn2:8020/t/f.parquet").is_err());
        assert!(relative_to_base(&base, "file:///tmp/other/f.parquet").is_err());
        assert!(relative_to_base(&base, "file:///tmp/t2/f.parquet").is_err());
    }

    /// Java writes plan paths unescaped, so they are matched as raw text: a
    /// literal `%` stays literal, and the bucket must be the table's.
    #[test]
    fn test_relative_to_base_takes_java_paths_verbatim() {
        let base = url::Url::parse("file:///tmp/t/").unwrap();
        for (path, relative) in [
            ("file:/tmp/t/city=a b/f.parquet", "city=a b/f.parquet"),
            (
                "file:/tmp/t/city=caf\u{e9}/f.parquet",
                "city=caf\u{e9}/f.parquet",
            ),
            (
                "file:/tmp/t/city=2024%2F01/f.parquet",
                "city=2024%2F01/f.parquet",
            ),
        ] {
            assert_eq!(relative_to_base(&base, path).unwrap(), relative);
        }
        let (spaced_dir, spaced_file) = if cfg!(windows) {
            (r"C:\tmp\my t", "file:/C:/tmp/my t/f.parquet")
        } else {
            ("/tmp/my t", "file:/tmp/my t/f.parquet")
        };
        let spaced = url::Url::from_directory_path(spaced_dir).unwrap();
        assert_eq!(relative_to_base(&spaced, spaced_file).unwrap(), "f.parquet");
        let s3 = url::Url::parse("s3://bucket/t").unwrap();
        assert!(relative_to_base(&s3, "s3a://other-bucket/t/f.parquet").is_err());
        assert!(relative_to_base(&s3, "s3a://bucket/t/f.parquet").is_ok());
    }

    /// Regression: on ext4 the bare COW inflight can be listed before the
    /// action-bearing requested file; "inflight" must never leak out as an
    /// action name or the instant is silently skipped by rollback.
    #[test]
    fn test_action_from_fencing_name_all_forms() {
        let ts = "30000101000000000";
        assert_eq!(
            action_from_fencing_name("30000101000000000.commit.requested", ts),
            "commit"
        );
        assert_eq!(
            action_from_fencing_name("30000101000000000.inflight", ts),
            ""
        );
        assert_eq!(
            action_from_fencing_name("30000101000000000.deltacommit.inflight", ts),
            "deltacommit"
        );
        assert_eq!(
            action_from_fencing_name("30000101000000000.replacecommit.requested", ts),
            "replacecommit"
        );
        assert_eq!(
            action_from_fencing_name("30000101000000000.rollback.requested", ts),
            "rollback"
        );
    }
}

#[cfg(test)]
mod table_service_tests {
    use super::{claim_pending_table_service, pending_table_services};
    use crate::config::table::TableTypeValue;
    use crate::error::CoreError;
    use crate::table::Table;
    use crate::timeline::instant::Action;

    async fn table_with_pending(path: &std::path::Path, names: &[&str]) -> Table {
        let table = Table::create(path.to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_ordering_fields(["ts"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();
        for name in names {
            std::fs::write(path.join(".hoodie/timeline").join(name), b"plan").unwrap();
        }
        table
    }

    /// The listing reads every pending action, not only those the eager
    /// rollback of failed writes considers.
    #[tokio::test]
    async fn test_pending_table_services_lists_only_the_given_action() {
        let dir = tempfile::tempdir().unwrap();
        let table = table_with_pending(
            dir.path(),
            &[
                "20260101000000001.clean.requested",
                "20260101000000002.compaction.requested",
                "20260101000000003.clean.requested",
                "20260101000000003.clean.inflight",
            ],
        )
        .await;
        let instants = |listed: Vec<(String, bool)>| -> Vec<String> {
            listed.into_iter().map(|(instant, _)| instant).collect()
        };
        assert_eq!(
            instants(
                pending_table_services(&table, &Action::Clean)
                    .await
                    .unwrap()
            ),
            ["20260101000000001", "20260101000000003"]
        );
        assert_eq!(
            instants(
                pending_table_services(&table, &Action::Compaction)
                    .await
                    .unwrap()
            ),
            ["20260101000000002"]
        );
        assert!(
            claim_pending_table_service(&table, "20260101000000001", &Action::Clean)
                .await
                .unwrap()
        );
    }

    /// A pending clustering is listed by its own action and claimed through
    /// the generic claim, which starts its heartbeat.
    #[tokio::test]
    async fn test_a_pending_clustering_is_a_planned_table_service() {
        let dir = tempfile::tempdir().unwrap();
        let instant = "20260101000000001";
        let table = table_with_pending(
            dir.path(),
            &[
                &format!("{instant}.clustering.requested"),
                "20260101000000002.replacecommit.requested",
            ],
        )
        .await;
        let listed = pending_table_services(&table, &Action::Clustering)
            .await
            .unwrap();
        assert_eq!(listed, [(instant.to_string(), false)]);
        assert!(
            claim_pending_table_service(&table, instant, &Action::Clustering)
                .await
                .unwrap()
        );
        assert!(dir.path().join(".hoodie/.heartbeat").join(instant).exists());
        table.heartbeats.stop(instant).await;
    }

    /// A pending insert overwrite is a replace commit too: neither the listing
    /// nor the claim takes a replace commit, so no runner claims a data write.
    #[tokio::test]
    async fn test_a_replace_commit_is_not_a_planned_table_service() {
        let dir = tempfile::tempdir().unwrap();
        let instant = "20260101000000001";
        let table =
            table_with_pending(dir.path(), &[&format!("{instant}.replacecommit.requested")]).await;
        let listed = pending_table_services(&table, &Action::ReplaceCommit).await;
        assert!(
            matches!(listed, Err(CoreError::InvalidValue(_))),
            "{listed:?}"
        );
        let claimed = claim_pending_table_service(&table, instant, &Action::ReplaceCommit).await;
        assert!(
            matches!(claimed, Err(CoreError::InvalidValue(_))),
            "{claimed:?}"
        );
        assert!(!dir.path().join(".hoodie/.heartbeat").join(instant).exists());
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use crate::table::Table;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn batch(id: &str) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![id])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1i64])),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_rollback_validates_all_requests_before_deleting_files() {
        use super::{HoodieRollbackPlan, HoodieRollbackRequest, PendingRollback, rollback_instant};
        let dir = tempfile::tempdir().unwrap();
        let table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let storage = &table.file_system_view.storage;
        let path = "first.parquet";
        storage.put_file(path, vec![1]).await.unwrap();
        for invalid in [
            HoodieRollbackRequest {
                log_blocks_to_be_deleted: Some([("file.log".to_string(), 1)].into()),
                ..Default::default()
            },
            HoodieRollbackRequest {
                files_to_be_deleted: vec!["file:///outside-table/second.parquet".to_string()],
                ..Default::default()
            },
        ] {
            let first = HoodieRollbackRequest {
                files_to_be_deleted: vec![path.to_string()],
                ..Default::default()
            };
            let resumed = PendingRollback {
                timestamp: "30000101000000001".to_string(),
                inflight: true,
                plan: HoodieRollbackPlan {
                    rollback_requests: Some(vec![first, invalid]),
                    ..Default::default()
                },
            };
            let error = rollback_instant(
                &table,
                storage,
                ".hoodie/timeline",
                "30000101000000000",
                None,
                Some(resumed),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(error, crate::error::CoreError::Unsupported(_)),
                "{error}"
            );
            assert!(storage.exists(path).await.unwrap());
        }
    }

    /// Fabricated crashed write (fencing + markers + partial file + orphan MDT
    /// deltacommit) rolled back by the next write, from inside the crate.
    #[tokio::test]
    async fn test_eager_rollback_in_crate() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.append([batch("a")]).await.unwrap();

        let ts = "30000101000000000";
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::write(timeline.join(format!("{ts}.commit.requested")), b"").unwrap();
        std::fs::write(timeline.join(format!("{ts}.inflight")), b"").unwrap();
        let partial = format!("00000000-1111-2222-3333-444444444444-0_0-0-0_{ts}.parquet");
        std::fs::write(dir.path().join(&partial), b"partial").unwrap();
        let marker_dir = dir.path().join(".hoodie/.temp").join(ts);
        std::fs::create_dir_all(&marker_dir).unwrap();
        std::fs::write(marker_dir.join("MARKERS.type"), b"TIMELINE_SERVER_BASED").unwrap();
        std::fs::write(
            marker_dir.join("MARKERS0"),
            format!("{partial}.marker.CREATE\n"),
        )
        .unwrap();
        let mdt_timeline = dir.path().join(".hoodie/metadata/.hoodie/timeline");
        std::fs::write(
            mdt_timeline.join(format!("{ts}.deltacommit.requested")),
            b"",
        )
        .unwrap();
        std::fs::write(mdt_timeline.join(format!("{ts}.deltacommit.inflight")), b"").unwrap();
        std::fs::write(mdt_timeline.join(format!("{ts}_{ts}.deltacommit")), b"x").unwrap();

        table.append([batch("b")]).await.unwrap();

        assert!(!dir.path().join(&partial).exists());
        assert!(!timeline.join(format!("{ts}.commit.requested")).exists());
        assert!(!timeline.join(format!("{ts}.inflight")).exists());
        let leftovers = std::fs::read_dir(&marker_dir)
            .map(|entries| entries.count())
            .unwrap_or(0);
        assert_eq!(leftovers, 0, "marker dir must be emptied");
        assert!(!mdt_timeline.join(format!("{ts}_{ts}.deltacommit")).exists());
        let rollbacks = std::fs::read_dir(&timeline)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                let n = e.file_name().to_string_lossy().to_string();
                n.contains(".rollback") && !n.ends_with(".requested") && !n.ends_with(".inflight")
            })
            .count();
        assert_eq!(rollbacks, 1, "one completed rollback instant");
    }
}
