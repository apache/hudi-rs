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
//! The commit protocol of a table service, in the three steps Java's table
//! service client takes:
//!
//! 1. [`lock_for_schedule`], [`ScheduleLock::new_instant_time`] then
//!    [`ScheduleLock::request`]: under the table lock, list the timeline
//!    again, mint the instant, let the caller plan for it from that listing
//!    and store `{t}.{action}.requested` with the plan.
//! 2. [`start`]: store the empty `{t}.{action}.inflight`, as Java's
//!    `transition*RequestedToInflight` does on both timeline layouts.
//! 3. [`complete`]: the metadata table update, then under the lock the
//!    metadata delta commit and the completed instant, refused when the
//!    instant is no longer inflight.
//!
//! Each instant keeps a heartbeat from the moment its requested file is
//! stored until it completes, so another process tells a service that is
//! running from one that crashed and does not roll it back.

use crate::Result;
use crate::error::CoreError;
use crate::storage::Storage;
use crate::storage::error::StorageError;
use crate::table::Table;
use crate::timeline::instant::Action;
use crate::write::append::timeline_dir;
use crate::write::heartbeat::HeartbeatSettings;
use crate::write::lock::{LockLease, lock_provider_for};
use crate::write::{
    CompletedWrite, CompletionCheck, MetadataTableUpdates, complete_write_checked,
    inflight_instant, instant_conflict, requested_instant,
};

/// The table lock a table service holds while it plans, from
/// [`lock_for_schedule`] until [`Self::request`] has stored the plan. A plan
/// made under it sees every instant completed before it, and no instant
/// minted after it can complete below the one it requests.
pub(crate) struct ScheduleLock {
    _lease: LockLease,
}

/// Take the table lock and list the timeline again, for a table service to
/// plan from what is committed now.
pub(crate) async fn lock_for_schedule(table: &mut Table) -> Result<ScheduleLock> {
    let lease = lock_provider_for(table).lock().await?;
    table.timeline.reload_completed_commits().await?;
    table.clear_read_caches();
    Ok(ScheduleLock { _lease: lease })
}

impl ScheduleLock {
    /// Mint the service's instant time, for the caller to plan for before
    /// [`Self::request`] stores the plan: a plan depends on its instant time,
    /// as Java's planner reads which delta commits completed before it.
    ///
    /// The future borrows neither the lock nor the table, so a caller's future
    /// holding it stays `Send`.
    pub(crate) fn new_instant_time(
        &self,
        table: &Table,
    ) -> impl Future<Output = String> + Send + use<> {
        let timezone = crate::write::metadata::timeline_timezone(&table.hudi_configs);
        async move { crate::write::append::generate_instant_time(&timezone).await }
    }

    /// Start the heartbeat of `instant`, minted by [`Self::new_instant_time`],
    /// and store its requested file of `action` holding `plan`, then release
    /// the lock. Dropping the lock instead schedules nothing.
    ///
    /// A requested file already at the instant time is another writer's,
    /// and is refused with [`CoreError::WriteConflict`].
    pub(crate) async fn request(
        self,
        table: &Table,
        instant: &str,
        action: Action,
        plan: Vec<u8>,
    ) -> Result<()> {
        let storage = table.file_system_view.storage.clone();
        let started = table
            .heartbeats
            .start(
                storage.clone(),
                instant,
                HeartbeatSettings::from_configs(&table.hudi_configs)?,
                table.current_write_scope(),
            )
            .await?;
        let path =
            requested_instant(instant, &action)?.relative_path_with_base(&timeline_dir(table))?;
        // Moved before the put, which can land and still report a failure, and
        // after it, so a write that read the count while the put was under way
        // finds it moved on. Only a clustering plan refuses writes.
        let scheduled = (action == Action::Clustering)
            .then(|| crate::write::lock::scheduled_clustering_count(table));
        if let Some(scheduled) = &scheduled {
            scheduled.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        let put = storage.put_file_if_absent(&path, plan).await;
        if let Some(scheduled) = &scheduled {
            scheduled.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        if let Err(error) = put {
            if started {
                match error {
                    // The heartbeat, named by the instant time alone, is the
                    // other writer's too when it holds the same instant time.
                    StorageError::AlreadyExists(..) => table.heartbeats.release(instant),
                    _ => table.heartbeats.stop_if_unexpired(instant).await,
                }
            }
            return Err(instant_conflict(error));
        }
        Ok(())
    }
}

/// Move the service's `instant` from requested to inflight: store its empty
/// inflight file of `action`, with its heartbeat running.
///
/// Refused when the requested file is gone, as Java's transition checks the
/// state it moves from: another writer rolled the instant back.
pub(crate) async fn start(table: &Table, instant: &str, action: Action) -> Result<()> {
    let storage = table.file_system_view.storage.clone();
    table
        .heartbeats
        .start(
            storage.clone(),
            instant,
            HeartbeatSettings::from_configs(&table.hudi_configs)?,
            table.current_write_scope(),
        )
        .await?;
    let timeline = timeline_dir(table);
    let requested = requested_instant(instant, &action)?.relative_path_with_base(&timeline)?;
    if !storage.exists(&requested).await? {
        return Err(CoreError::instant_lost(format!(
            "{} {instant} cannot start: its requested file is gone, so another writer rolled \
             it back",
            action.as_ref()
        )));
    }
    if action == Action::Clustering {
        // A run of a plan this process did not schedule, such as one Spark
        // stored, counts as a schedule here: writes that listed before it
        // re-check their file groups at completion, whether the run is still
        // inflight then or has completed. A write that completed after the
        // plan was stored but before the run started is not re-checked, as in
        // Java's single writer.
        crate::write::lock::scheduled_clustering_count(table)
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    let inflight = inflight_instant(instant, &action)?.relative_path_with_base(&timeline)?;
    storage
        .put_file_if_absent(&inflight, Vec::new())
        .await
        .map_err(instant_conflict)
}

/// Complete the service's inflight `instant` of `pending_action` as a
/// `completed_action` instant holding `commit_bytes`, as
/// [`crate::write::complete_write`] completes a write. Under the lock, before
/// the completed file is stored, the instant must still be inflight with no
/// pending rollback targeting it and its heartbeat unexpired; otherwise
/// `written_paths` are removed and the call fails with
/// [`CoreError::WriteConflict`]. Its metadata table writes are removed only
/// when no other runner completed the instant or holds it again (see
/// [`ensure_still_inflight`]).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn complete(
    table: &mut Table,
    instant: &str,
    pending_action: Action,
    completed_action: Action,
    commit_bytes: Vec<u8>,
    schema: &arrow_schema::Schema,
    updates: MetadataTableUpdates,
    written_paths: &[String],
) -> Result<CompletedWrite> {
    complete_write_checked(
        table,
        instant,
        completed_action,
        commit_bytes,
        schema,
        updates,
        written_paths,
        CompletionCheck::TableService(pending_action),
    )
    .await
}

/// The check [`complete`] runs before it writes to the metadata table and
/// again under the lock before the metadata delta commit: `instant` is still an
/// inflight `pending_action` instant, no pending rollback targets it, and its
/// heartbeat has not expired. On any failure, one to read what it checks
/// included, `written_paths` are removed: each attempt names its own files,
/// and this one, which has not committed, can no longer.
///
/// The metadata table logs under `instant` are removed, with the heartbeat,
/// only when `wrote_metadata` and no other runner holds the instant: they are
/// named by the instant alone, so those of another runner that completed it,
/// or that claimed it again after this one's heartbeat expired, are that
/// runner's. Such a runner's heartbeat file is left too. The call under the
/// lock is the one that removes them, since a runner claims under the lock.
pub(crate) async fn ensure_still_inflight(
    table: &Table,
    instant: &str,
    pending_action: &Action,
    written_paths: &[String],
    wrote_metadata: bool,
) -> Result<()> {
    let checked = check_still_inflight(table, instant, pending_action, wrote_metadata).await;
    if checked.is_err() {
        let storage = table.file_system_view.storage.clone();
        for path in written_paths {
            let _ = storage.delete_file(path).await;
        }
    }
    checked
}

async fn check_still_inflight(
    table: &Table,
    instant: &str,
    pending_action: &Action,
    wrote_metadata: bool,
) -> Result<()> {
    let storage = table.file_system_view.storage.clone();
    let listing =
        crate::write::rollback::list_timeline(storage.as_ref(), &timeline_dir(table)).await?;
    if let Some((_, action)) = listing.completed.iter().find(|(ts, _)| ts == instant) {
        table.heartbeats.stop_if_unexpired(instant).await;
        return Err(CoreError::instant_lost(format!(
            "{} {instant} was not completed because {action} {instant} completed it already",
            pending_action.as_ref()
        )));
    }
    let inflight = inflight_instant(instant, pending_action)?.file_name();
    let is_inflight = listing
        .pending
        .iter()
        .any(|pending| pending.timestamp == instant && pending.fencing_files.contains(&inflight));
    let refusal = if !is_inflight {
        "it is no longer inflight, so another writer rolled it back"
    } else if crate::write::rollback::pending_rollback_targets(table, listing)
        .await?
        .contains(instant)
    {
        "a pending rollback of another writer targets it"
    } else if table.heartbeats.ensure_not_expired(instant).is_err() {
        "its heartbeat expired, so another writer may roll it back"
    } else {
        return Ok(());
    };
    // The heartbeat first, then the timeline: a runner completes its instant
    // before it deletes its heartbeat, so one gone by the first read is
    // completed by the second.
    let held_elsewhere = held_by_another_runner(table, storage.as_ref(), instant).await?
        || completed(table, storage.as_ref(), instant).await?;
    if held_elsewhere {
        table.heartbeats.release(instant);
    } else {
        // Without the lock another runner can claim between the read above
        // and this stop, which then must not delete its file.
        table.heartbeats.stop_if_unexpired(instant).await;
    }
    if wrote_metadata && !held_elsewhere && table.is_metadata_table_enabled() {
        crate::write::rollback::rollback_orphan_mdt_writes(storage.as_ref(), instant).await?;
    }
    Err(CoreError::instant_lost(format!(
        "{} {instant} was not completed because {refusal}",
        pending_action.as_ref()
    )))
}

/// Whether the timeline, listed now, has `instant` completed.
async fn completed(table: &Table, storage: &Storage, instant: &str) -> Result<bool> {
    let listing = crate::write::rollback::list_timeline(storage, &timeline_dir(table)).await?;
    Ok(listing.completed.iter().any(|(ts, _)| ts == instant))
}

/// Whether a runner other than this handle holds `instant`: a live
/// heartbeat file this handle's own heartbeat cannot account for was stored by
/// a runner that claimed the instant after this one expired.
async fn held_by_another_runner(table: &Table, storage: &Storage, instant: &str) -> Result<bool> {
    if table.heartbeats.is_live_here(instant) == Some(true) {
        return Ok(false);
    }
    let expiry = HeartbeatSettings::from_configs(&table.hudi_configs)?.expiry();
    Ok(crate::write::heartbeat::heartbeat_age(storage, instant)
        .await?
        .is_some_and(|age| age <= expiry))
}

/// Remove the metadata table `logs` a table service runner of `instant`
/// stored before it was refused.
///
/// - While no other runner completed or holds the instant, all of them.
/// - Once another runner completed it, those its metadata delta commit does
///   not name. One it names is that runner's, even with the very bytes this
///   runner stored; one it does not name is a log this runner stored after
///   that runner's claim rolled its earlier ones back, in a file group that
///   runner never wrote.
/// - While another runner holds it, none: that runner may still store a log
///   at any of these paths, and removes at its completion every log of the
///   instant its delta commit does not name.
///
/// It runs under the table lock, where claims run, so no runner can claim the
/// instant, and roll back and store logs, between the check and the removal.
/// A stop of this handle's heartbeat under way is waited for first, outside
/// the lock, as a claim waits for one.
pub(crate) async fn remove_refused_metadata_logs(
    table: &Table,
    instant: &str,
    logs: &[crate::write::metadata::CreatedLog],
) -> Result<()> {
    if logs.is_empty() {
        return Ok(());
    }
    table.heartbeats.settle(instant).await;
    let _lease = crate::write::lock::lock_provider_for(table).lock().await?;
    let storage = table.file_system_view.storage.clone();
    // In this order for a runner that completes meanwhile, as above.
    let held_elsewhere = held_by_another_runner(table, storage.as_ref(), instant).await?;
    if completed(table, storage.as_ref(), instant).await? {
        return crate::write::metadata::remove_uncommitted_created_logs(
            storage.as_ref(),
            instant,
            logs,
        )
        .await;
    }
    if held_elsewhere {
        return Ok(());
    }
    crate::write::metadata::remove_created_logs(storage.as_ref(), logs).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::table::TableTypeValue;
    use crate::metadata::rollback::{HoodieInstantInfo, HoodieRollbackPlan};
    use std::path::Path;

    async fn mor_table(path: &Path) -> Table {
        Table::create(path.to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_ordering_fields(["ts"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap()
    }

    fn timeline(path: &Path) -> std::path::PathBuf {
        path.join(".hoodie/timeline")
    }

    /// Mint an instant under `schedule` and request it with `plan`.
    async fn request(schedule: ScheduleLock, table: &Table, plan: &[u8]) -> Result<String> {
        let instant = schedule.new_instant_time(table).await;
        schedule
            .request(table, &instant, Action::Compaction, plan.to_vec())
            .await
            .map(|()| instant)
    }

    /// Request then start an instant, returning its time, with a data file
    /// standing in for what the service wrote.
    async fn started(table: &mut Table, path: &Path) -> (String, String) {
        let schedule = lock_for_schedule(table).await.unwrap();
        let instant = request(schedule, table, b"plan").await.unwrap();
        start(table, &instant, Action::Compaction).await.unwrap();
        let written = format!("{instant}.parquet");
        std::fs::write(path.join(&written), b"data").unwrap();
        (instant, written)
    }

    fn is_instant_lost(error: &CoreError) -> bool {
        matches!(
            error,
            CoreError::WriteConflict {
                reason: crate::error::WriteConflictReason::InstantLost,
                ..
            }
        )
    }

    /// Requesting stores the plan and the heartbeat; starting adds the empty
    /// inflight file Java's transition stores.
    #[tokio::test]
    async fn test_request_then_start_stores_java_instant_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path()).await;
        let schedule = lock_for_schedule(&mut table).await.unwrap();
        let instant = request(schedule, &table, b"plan").await.unwrap();
        let requested = timeline(dir.path()).join(format!("{instant}.compaction.requested"));
        let inflight = timeline(dir.path()).join(format!("{instant}.compaction.inflight"));
        assert_eq!(std::fs::read(&requested).unwrap(), b"plan");
        assert!(!inflight.exists());
        assert!(
            dir.path()
                .join(crate::write::heartbeat::heartbeat_path(&instant))
                .exists()
        );

        start(&table, &instant, Action::Compaction).await.unwrap();
        assert!(std::fs::read(&inflight).unwrap().is_empty());
        assert_eq!(std::fs::read(&requested).unwrap(), b"plan");
    }

    fn set_store(table: &mut Table, store: std::sync::Arc<dyn object_store::ObjectStore>) {
        let storage = table.file_system_view.storage.clone();
        table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            store,
            storage.hudi_configs.clone(),
        );
    }

    fn heartbeat_files(path: &Path) -> Vec<String> {
        std::fs::read_dir(path.join(".hoodie/.heartbeat"))
            .into_iter()
            .flatten()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    }

    /// A requested put that fails as `fault` makes it, on a table whose
    /// requested file of the instant is put through a faulty store.
    async fn refused_request(path: &Path, fault: crate::storage::fault::PutFault) -> CoreError {
        let mut table = mor_table(path).await;
        let store = crate::storage::fault::FaultyPutStore::new(
            table.file_system_view.storage.object_store.clone(),
            fault,
            |location| location.as_ref().ends_with(".compaction.requested"),
        );
        set_store(&mut table, store);
        let schedule = lock_for_schedule(&mut table).await.unwrap();
        request(schedule, &table, b"plan").await.unwrap_err()
    }

    /// A requested file already at the instant time is another writer's:
    /// refused, and the heartbeat, named by the instant time alone and so
    /// that writer's too, is left in place.
    #[tokio::test]
    async fn test_request_losing_its_instant_time_keeps_the_heartbeat() {
        let dir = tempfile::tempdir().unwrap();
        let error = refused_request(
            dir.path(),
            crate::storage::fault::PutFault::LandedThenAlreadyExists,
        )
        .await;
        assert!(is_instant_lost(&error), "{error}");
        assert_eq!(heartbeat_files(dir.path()).len(), 1);
    }

    /// A requested put that fails for any other reason stores nothing of
    /// another writer's, so its heartbeat goes.
    #[tokio::test]
    async fn test_request_failing_to_store_its_plan_removes_the_heartbeat() {
        let dir = tempfile::tempdir().unwrap();
        let error = refused_request(dir.path(), crate::storage::fault::PutFault::NotLanded).await;
        assert!(!is_instant_lost(&error), "{error}");
        assert!(heartbeat_files(dir.path()).is_empty());
    }

    /// A requested put that fails once the heartbeat expired, as when the
    /// schedule stalled past it, leaves the file, which another writer may
    /// have stored since.
    #[tokio::test]
    async fn test_request_failing_after_its_heartbeat_expired_keeps_the_heartbeat() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path()).await;
        let heartbeats = table.heartbeats.clone();
        let faulty = crate::storage::fault::FaultyPutStore::new(
            table.file_system_view.storage.object_store.clone(),
            crate::storage::fault::PutFault::NotLanded,
            |location| location.as_ref().ends_with(".compaction.requested"),
        );
        let store = crate::storage::fault::BeforeRequestStore::before_put(
            faulty,
            |location| location.as_ref().ends_with(".compaction.requested"),
            Box::pin(async move { heartbeats.expire_all_for_test() }),
        );
        set_store(&mut table, store.clone());
        let schedule = lock_for_schedule(&mut table).await.unwrap();
        let error = request(schedule, &table, b"plan").await.unwrap_err();
        assert!(!store.is_armed());
        assert!(!is_instant_lost(&error), "{error}");
        assert_eq!(heartbeat_files(dir.path()).len(), 1);
    }

    /// An instant whose own heartbeat expired, with its heartbeat file older
    /// than the expiry and so no other runner's, refused by
    /// [`ensure_still_inflight`]; `completed` completes it elsewhere first.
    async fn refused_after_expiry(path: &Path, completed: bool) -> CoreError {
        let mut table = mor_table(path).await;
        let (instant, written) = started(&mut table, path).await;
        if completed {
            let completion = crate::write::append::generate_instant_time("local").await;
            std::fs::write(
                timeline(path).join(format!("{instant}_{completion}.commit")),
                b"",
            )
            .unwrap();
        }
        table.heartbeats.expire_for_test(&instant);
        let heartbeat = path.join(crate::write::heartbeat::heartbeat_path(&instant));
        std::fs::File::options()
            .write(true)
            .open(&heartbeat)
            .unwrap()
            .set_modified(std::time::SystemTime::UNIX_EPOCH)
            .unwrap();
        let error = ensure_still_inflight(
            &table,
            &instant,
            &Action::Compaction,
            std::slice::from_ref(&written),
            true,
        )
        .await
        .unwrap_err();
        assert!(!path.join(&written).exists());
        assert!(heartbeat.exists(), "an expired heartbeat's file is left");
        assert_eq!(table.heartbeats.is_live_here(&instant), None);
        error
    }

    #[tokio::test]
    async fn test_ensure_still_inflight_expired_keeps_the_heartbeat_file() {
        let dir = tempfile::tempdir().unwrap();
        let error = refused_after_expiry(dir.path(), false).await;
        assert!(error.to_string().contains("heartbeat expired"), "{error}");
    }

    #[tokio::test]
    async fn test_ensure_still_inflight_completed_elsewhere_after_expiry_keeps_the_heartbeat_file()
    {
        let dir = tempfile::tempdir().unwrap();
        let error = refused_after_expiry(dir.path(), true).await;
        assert!(
            error.to_string().contains("completed it already"),
            "{error}"
        );
    }

    /// The instant's own heartbeat expired, as when the service stalled past
    /// it: another writer may roll it back, so completion is refused and what
    /// it wrote goes. Tokio's clock is paused, so time moves only when the
    /// test moves it.
    #[tokio::test(start_paused = true)]
    async fn test_ensure_still_inflight_refuses_an_instant_whose_heartbeat_expired() {
        let dir = tempfile::tempdir().unwrap();
        mor_table(dir.path()).await;
        let mut table = Table::new_with_options(
            dir.path().to_str().unwrap(),
            [
                ("hoodie.client.heartbeat.interval_in_ms", "60000"),
                ("hoodie.client.heartbeat.tolerable.misses", "2"),
            ],
        )
        .await
        .unwrap();
        let (instant, written) = started(&mut table, dir.path()).await;
        tokio::time::advance(std::time::Duration::from_secs(180)).await;

        let error = ensure_still_inflight(
            &table,
            &instant,
            &Action::Compaction,
            std::slice::from_ref(&written),
            true,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, CoreError::WriteConflict { message, .. } if message.contains("heartbeat expired")),
            "{error}"
        );
        assert!(!dir.path().join(written).exists());
    }

    /// An instant whose own heartbeat expired, with an MDT log under it, as a
    /// runner leaves it once it wrote to the metadata table. `held_elsewhere`
    /// keeps a live heartbeat file, as another runner that claimed the instant
    /// again stores it; otherwise there is none.
    async fn expired_with_metadata_log(
        path: &Path,
        held_elsewhere: bool,
    ) -> (CoreError, String, std::path::PathBuf, std::path::PathBuf) {
        let mut table = Table::create(path.to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        let (instant, written) = started(&mut table, path).await;
        let log = path.join(format!(
            ".hoodie/metadata/files/.files-0000-0_{instant}.log.1_0-0-0"
        ));
        std::fs::create_dir_all(log.parent().unwrap()).unwrap();
        std::fs::write(&log, b"log").unwrap();
        table.heartbeats.expire_for_test(&instant);
        let heartbeat = path.join(crate::write::heartbeat::heartbeat_path(&instant));
        if held_elsewhere {
            std::fs::write(&heartbeat, b"").unwrap();
        } else {
            std::fs::remove_file(&heartbeat).unwrap();
        }
        let error = ensure_still_inflight(
            &table,
            &instant,
            &Action::Compaction,
            std::slice::from_ref(&written),
            true,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, CoreError::WriteConflict { message, .. } if message.contains("heartbeat expired")),
            "{error}"
        );
        assert!(!path.join(&written).exists());
        (error, written, log, heartbeat)
    }

    /// With no runner holding the instant, the metadata table writes under
    /// it are this runner's, and go.
    #[tokio::test]
    async fn test_ensure_still_inflight_removes_the_metadata_writes_of_an_expired_instant() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, log, _) = expired_with_metadata_log(dir.path(), false).await;
        assert!(!log.exists());
    }

    /// Another runner claimed the instant again after this one's heartbeat
    /// expired, and wrote its metadata table logs under it: they stay, and so
    /// does its heartbeat.
    #[tokio::test]
    async fn test_ensure_still_inflight_keeps_the_metadata_writes_of_a_runner_holding_the_instant()
    {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, log, heartbeat) = expired_with_metadata_log(dir.path(), true).await;
        assert_eq!(std::fs::read(&log).unwrap(), b"log");
        assert!(heartbeat.exists());
    }

    /// The schedule lock is the table lock: a second schedule waits for the
    /// first to store its plan, so their instants are minted in order.
    #[tokio::test]
    async fn test_schedule_lock_excludes_another_schedule() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path()).await;
        let schedule = lock_for_schedule(&mut table).await.unwrap();
        let mut other = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let waiting = tokio::spawn(async move {
            let schedule = lock_for_schedule(&mut other).await.unwrap();
            request(schedule, &other, b"second").await.unwrap()
        });
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !waiting.is_finished(),
            "the second schedule waits for the lock"
        );
        let first = request(schedule, &table, b"first").await.unwrap();
        let second = waiting.await.unwrap();
        assert!(first < second);
    }

    /// An instant whose requested file another writer removed cannot start,
    /// and no inflight file is left behind.
    #[tokio::test]
    async fn test_start_refuses_an_instant_without_its_requested_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path()).await;
        let schedule = lock_for_schedule(&mut table).await.unwrap();
        let instant = request(schedule, &table, b"plan").await.unwrap();
        std::fs::remove_file(timeline(dir.path()).join(format!("{instant}.compaction.requested")))
            .unwrap();

        let error = start(&table, &instant, Action::Compaction)
            .await
            .unwrap_err();
        assert!(is_instant_lost(&error), "{error}");
        assert!(
            !timeline(dir.path())
                .join(format!("{instant}.compaction.inflight"))
                .exists()
        );
    }

    #[tokio::test]
    async fn test_ensure_still_inflight_passes_an_inflight_instant() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path()).await;
        let (instant, written) = started(&mut table, dir.path()).await;
        ensure_still_inflight(
            &table,
            &instant,
            &Action::Compaction,
            std::slice::from_ref(&written),
            true,
        )
        .await
        .unwrap();
        assert!(dir.path().join(written).exists());
    }

    /// Another writer rolled the instant back: its inflight file is gone. The
    /// written files go, and so does the heartbeat.
    #[tokio::test]
    async fn test_ensure_still_inflight_refuses_a_rolled_back_instant() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path()).await;
        let (instant, written) = started(&mut table, dir.path()).await;
        std::fs::remove_file(timeline(dir.path()).join(format!("{instant}.compaction.inflight")))
            .unwrap();

        let error = ensure_still_inflight(
            &table,
            &instant,
            &Action::Compaction,
            std::slice::from_ref(&written),
            true,
        )
        .await
        .unwrap_err();
        assert!(is_instant_lost(&error), "{error}");
        assert!(!dir.path().join(written).exists());
        assert!(
            !dir.path()
                .join(crate::write::heartbeat::heartbeat_path(&instant))
                .exists()
        );
    }

    /// A pending rollback of another writer targets the instant: refused
    /// before the rollback's own plan is undermined by a completed instant.
    #[tokio::test]
    async fn test_ensure_still_inflight_refuses_an_instant_a_pending_rollback_targets() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path()).await;
        let (instant, written) = started(&mut table, dir.path()).await;
        let rollback = crate::write::append::generate_instant_time("local").await;
        let plan = HoodieRollbackPlan {
            instant_to_rollback: Some(HoodieInstantInfo {
                commit_time: instant.clone(),
                action: "compaction".to_string(),
            }),
            rollback_requests: Some(Vec::new()),
            version: Some(1),
        };
        std::fs::write(
            timeline(dir.path()).join(format!("{rollback}.rollback.requested")),
            plan.to_avro_bytes().unwrap(),
        )
        .unwrap();

        let error = ensure_still_inflight(
            &table,
            &instant,
            &Action::Compaction,
            std::slice::from_ref(&written),
            true,
        )
        .await
        .unwrap_err();
        assert!(is_instant_lost(&error), "{error}");
        assert!(!dir.path().join(written).exists());
    }

    /// Another runner completed the instant: refused, and this attempt's
    /// files, which that commit does not name, are removed.
    #[tokio::test]
    async fn test_ensure_still_inflight_removes_the_files_of_an_instant_completed_elsewhere() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path()).await;
        let (instant, written) = started(&mut table, dir.path()).await;
        let completion = crate::write::append::generate_instant_time("local").await;
        std::fs::write(
            timeline(dir.path()).join(format!("{instant}_{completion}.commit")),
            b"",
        )
        .unwrap();

        let error = ensure_still_inflight(
            &table,
            &instant,
            &Action::Compaction,
            std::slice::from_ref(&written),
            true,
        )
        .await
        .unwrap_err();
        assert!(is_instant_lost(&error), "{error}");
        assert!(!dir.path().join(written).exists());
    }

    /// Another runner completes the instant and deletes its heartbeat after
    /// the refused runner listed the timeline: its metadata table logs stay.
    #[tokio::test]
    async fn test_ensure_still_inflight_keeps_the_logs_of_an_instant_completed_as_it_checks() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        let (instant, written) = started(&mut table, dir.path()).await;
        let log = dir.path().join(format!(
            ".hoodie/metadata/files/.files-0000-0_{instant}.log.1_0-0-0"
        ));
        std::fs::write(&log, b"log").unwrap();
        table.heartbeats.expire_for_test(&instant);
        let completion = crate::write::append::generate_instant_time("local").await;
        let heartbeat = crate::write::heartbeat::heartbeat_path(&instant);
        let store = crate::storage::fault::BeforeRequestStore::before_head(
            table.file_system_view.storage.object_store.clone(),
            {
                let heartbeat = heartbeat.clone();
                move |location| location.as_ref().ends_with(&heartbeat)
            },
            Box::pin({
                let completed = timeline(dir.path()).join(format!("{instant}_{completion}.commit"));
                let heartbeat = dir.path().join(heartbeat);
                async move {
                    std::fs::write(completed, b"").unwrap();
                    std::fs::remove_file(heartbeat).unwrap();
                }
            }),
        );
        set_store(&mut table, store.clone());

        let error = ensure_still_inflight(
            &table,
            &instant,
            &Action::Compaction,
            std::slice::from_ref(&written),
            true,
        )
        .await
        .unwrap_err();
        assert!(!store.is_armed());
        assert!(is_instant_lost(&error), "{error}");
        assert!(!dir.path().join(written).exists());
        assert!(log.exists());
    }

    /// A check that cannot read what it checks, here the plan of a pending
    /// rollback, does not tell whose the instant is; the attempt's own files go.
    #[tokio::test]
    async fn test_ensure_still_inflight_failing_to_check_removes_the_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = mor_table(dir.path()).await;
        let (instant, written) = started(&mut table, dir.path()).await;
        let rollback = crate::write::append::generate_instant_time("local").await;
        std::fs::write(
            timeline(dir.path()).join(format!("{rollback}.rollback.requested")),
            b"plan",
        )
        .unwrap();
        let inner = table.file_system_view.storage.object_store.clone();
        set_store(
            &mut table,
            std::sync::Arc::new(crate::storage::fault::GetFails(inner, |path| {
                path.ends_with(".rollback.requested")
            })),
        );

        let error = ensure_still_inflight(
            &table,
            &instant,
            &Action::Compaction,
            std::slice::from_ref(&written),
            false,
        )
        .await
        .unwrap_err();
        assert!(!is_instant_lost(&error), "{error}");
        assert!(!dir.path().join(written).exists());
    }
}
