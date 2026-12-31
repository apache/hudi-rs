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
//! Writer heartbeats (Java `HoodieHeartbeatClient`).
//!
//! A data write keeps an empty object at `.hoodie/.heartbeat/<instant>` from
//! just before its requested file is stored until its instant completes or the
//! write fails, and stores it again every
//! `hoodie.client.heartbeat.interval_in_ms`, or twice per expiry when that is
//! sooner. Another writer reads the object's
//! last-modified time: a pending instant whose heartbeat is missing, or older
//! than the interval times `hoodie.client.heartbeat.tolerable.misses`, belongs
//! to a failed write; any other belongs to a write still running.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures::future::Either;
use tokio::time::Instant;

use crate::Result;
use crate::config::HudiConfigs;
use crate::error::CoreError;
use crate::storage::Storage;
use crate::util::concurrency::AbortOnDrop;

/// Java `HoodieTableMetaClient.HEARTBEAT_FOLDER_NAME`.
const HEARTBEAT_DIR: &str = ".hoodie/.heartbeat";

const INTERVAL_KEY: &str = "hoodie.client.heartbeat.interval_in_ms";
const DEFAULT_INTERVAL_MS: u32 = 60_000;
/// Java `HoodieHeartbeatClient` refuses a shorter interval.
const MIN_INTERVAL_MS: u32 = 1_000;
const TOLERABLE_MISSES_KEY: &str = "hoodie.client.heartbeat.tolerable.misses";
const DEFAULT_TOLERABLE_MISSES: u32 = 10;

/// The heartbeat object of `instant`, relative to the table base path.
pub(crate) fn heartbeat_path(instant: &str) -> String {
    format!("{HEARTBEAT_DIR}/{instant}")
}

/// How often a heartbeat is stored, and how many intervals it may miss before
/// it expires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HeartbeatSettings {
    interval: Duration,
    tolerable_misses: u32,
}

impl HeartbeatSettings {
    /// The settings in `configs`, with Java's defaults. Both keys are Java
    /// `Integer`s. Zero misses is refused: every heartbeat would be expired, so
    /// every write would fail at its commit.
    pub(crate) fn from_configs(configs: &HudiConfigs) -> Result<Self> {
        let options = configs.as_options();
        let parse = |key: &str, default: u32| match options.get(key) {
            None => Ok(default),
            Some(value) => value
                .parse::<i32>()
                .ok()
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| {
                    CoreError::InvalidValue(format!(
                        "{key} '{value}' is not a non-negative integer"
                    ))
                }),
        };
        let interval_ms = parse(INTERVAL_KEY, DEFAULT_INTERVAL_MS)?;
        if interval_ms < MIN_INTERVAL_MS {
            return Err(CoreError::InvalidValue(format!(
                "{INTERVAL_KEY} is {interval_ms}: cannot set heartbeat lower than 1 second"
            )));
        }
        let tolerable_misses = parse(TOLERABLE_MISSES_KEY, DEFAULT_TOLERABLE_MISSES)?;
        if tolerable_misses == 0 {
            return Err(CoreError::InvalidValue(format!(
                "{TOLERABLE_MISSES_KEY} is 0: a heartbeat must be allowed at least one miss"
            )));
        }
        Ok(Self {
            interval: Duration::from_millis(interval_ms.into()),
            tolerable_misses,
        })
    }

    /// How long a heartbeat stays live after it was last stored (Java
    /// `maxAllowableHeartbeatIntervalInMs`).
    pub(crate) fn expiry(&self) -> Duration {
        self.interval.saturating_mul(self.tolerable_misses)
    }

    /// How often a running heartbeat is stored: every interval, or every half
    /// expiry when one tolerable miss makes the expiry a single interval, so
    /// a refresh that runs late still lands before the writer's own expiry.
    fn refresh_period(&self) -> Duration {
        self.interval.min(self.expiry() / 2)
    }
}

/// How long ago the heartbeat of `instant` was last stored, from the store's
/// last-modified time and this host's clock (Java
/// `HoodieHeartbeatUtils.getLastHeartbeatTime`), or `None` when it has none.
pub(crate) async fn heartbeat_age(storage: &Storage, instant: &str) -> Result<Option<Duration>> {
    let Some(stored) = storage.last_modified(&heartbeat_path(instant)).await? else {
        return Ok(None);
    };
    // A store clock ahead of this one makes the heartbeat look fresh, as in Java.
    Ok(Some(
        (chrono::Utc::now() - stored)
            .to_std()
            .unwrap_or(Duration::ZERO),
    ))
}

/// The heartbeats of the instants one table handle writes (Java
/// `HoodieHeartbeatClient`), shared by its clones.
///
/// A heartbeat is started once its instant is minted, before the instant's
/// requested file is stored, and is refreshed by a background task until it is
/// stopped or the client is dropped. A write verb stops the heartbeats it
/// started when it ends, so one that started an instant and failed lets the
/// next write roll the instant back at once.
#[derive(Debug, Default)]
pub(crate) struct HeartbeatClient {
    state: Arc<Mutex<ClientState>>,
}

/// The background stop of a dropped write's heartbeat, for whoever must see
/// what it decided.
type PendingStop = futures::future::Shared<futures::future::BoxFuture<'static, ()>>;

#[derive(Default)]
struct ClientState {
    running: HashMap<String, Heartbeat>,
    /// Instants whose write was dropped before it ended and whose heartbeat
    /// files this handle deleted, which it reads as expired.
    abandoned: HashSet<String>,
    /// Instants whose write was dropped and whose heartbeat is being stopped
    /// in the background; [`HeartbeatClient::settle`] waits for it.
    stopping: HashMap<String, PendingStop>,
}

impl std::fmt::Debug for ClientState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientState")
            .field("running", &self.running)
            .field("abandoned", &self.abandoned)
            .field("stopping", &self.stopping.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// When a heartbeat was last stored.
#[derive(Clone, Copy)]
struct Beat {
    monotonic: Instant,
    wall: SystemTime,
}

impl Beat {
    fn now() -> Self {
        Self {
            monotonic: Instant::now(),
            wall: SystemTime::now(),
        }
    }

    /// The longer of the times the two clocks measured. The monotonic clock can
    /// stop while the host is suspended, but other writers judge expiry by the
    /// wall clock, which in turn can be set back.
    fn elapsed(&self) -> Duration {
        self.monotonic
            .elapsed()
            .max(self.wall.elapsed().unwrap_or_default())
    }
}

struct Heartbeat {
    storage: Arc<Storage>,
    expiry: Duration,
    refresh_period: Duration,
    last_beat: Arc<Mutex<Beat>>,
    stop: tokio::sync::watch::Sender<bool>,
    refresher: AbortOnDrop<()>,
    /// The write verb that started the heartbeat, if any.
    scope: Option<Weak<()>>,
    /// Whether the instant has entered its completion task, so dropping the
    /// write future leaves its heartbeat running until that task finishes.
    completing: bool,
}

impl std::fmt::Debug for Heartbeat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Heartbeat")
            .field("expiry", &self.expiry)
            .finish_non_exhaustive()
    }
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl HeartbeatClient {
    /// Store the heartbeat of `instant` and refresh it every interval (Java
    /// `start`), returning whether this call started it. One `scope` already
    /// runs for `instant` is left as is, and one another write verb on a clone
    /// of this handle ran is replaced. `scope` is the write verb that owns
    /// the instant, which stops the heartbeat when it ends; with `None` the
    /// heartbeat runs until [`Self::stop`] or until the client is dropped,
    /// which stops refreshing and leaves the file to expire, as Java's `close`
    /// does.
    pub(crate) async fn start(
        &self,
        storage: Arc<Storage>,
        instant: &str,
        settings: HeartbeatSettings,
        scope: Option<Weak<()>>,
    ) -> Result<bool> {
        // A dropped write's background stop of the same instant could
        // otherwise delete the file stored here.
        self.settle(instant).await;
        {
            let mut state = locked(&self.state);
            match state.running.get(instant) {
                Some(heartbeat) if heartbeat.owned_by(scope.as_ref()) => return Ok(false),
                // A clone's run, which lost the instant to this claim.
                Some(_) => drop(state.running.remove(instant)),
                None => {}
            }
            // Started again, the instant is no longer the dropped write's.
            state.abandoned.remove(instant);
        }
        let path = heartbeat_path(instant);
        let started = Beat::now();
        storage.put_file(&path, Bytes::new()).await.map_err(|e| {
            CoreError::Write(format!(
                "Unable to generate heartbeat for instant {instant}: {e}"
            ))
        })?;
        let last_beat = Arc::new(Mutex::new(started));
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let refresher = AbortOnDrop(tokio::spawn(refresh(
            storage.clone(),
            instant.to_string(),
            settings,
            last_beat.clone(),
            stopped,
        )));
        locked(&self.state).running.insert(
            instant.to_string(),
            Heartbeat {
                storage,
                expiry: settings.expiry(),
                refresh_period: settings.refresh_period(),
                last_beat,
                stop,
                refresher,
                scope,
                completing: false,
            },
        );
        Ok(true)
    }

    /// Stop refreshing the heartbeat of `instant` and leave its file, for a
    /// write that lost its instant time to another writer: the file is the
    /// other writer's heartbeat too, since it is named by the instant time
    /// alone.
    pub(crate) fn release(&self, instant: &str) {
        if let Some(heartbeat) = locked(&self.state).running.remove(instant) {
            let _ = heartbeat.stop.send(true);
        }
    }

    /// Fail when the heartbeat this handle runs for `instant` has expired
    /// (Java `WriterHeartbeatUtils.abortIfHeartbeatExpired`): another writer
    /// may already be rolling the instant back. An instant with no heartbeat
    /// here passes. Reads only this handle's record of its last refresh.
    pub(crate) fn ensure_not_expired(&self, instant: &str) -> Result<()> {
        let state = locked(&self.state);
        state
            .running
            .get(instant)
            .map_or(Ok(()), |heartbeat| heartbeat.ensure_not_expired(instant))
    }

    /// Fail unless `owner`, the write verb running a table service, still
    /// runs the heartbeat of `instant` and it has not expired. The clones of a
    /// handle share this client, so a record may be another verb's that has
    /// claimed the instant since.
    pub(crate) fn ensure_held(&self, instant: &str, owner: Option<&Weak<()>>) -> Result<()> {
        match locked(&self.state).running.get(instant) {
            Some(heartbeat) if heartbeat.owned_by(owner) => heartbeat.ensure_not_expired(instant),
            _ => Err(CoreError::instant_lost(format!(
                "this run no longer holds the heartbeat of instant {instant}"
            ))),
        }
    }

    /// Whether the heartbeat of `instant` is live by this handle's own
    /// record, as Java's `isHeartbeatExpired` reads its in-memory map first:
    /// for one it runs, whether its last refresh is within the expiry, and
    /// `false` for one it abandoned and deleted the file of. `None` for any
    /// other, which only its file tells. Call [`Self::settle`] first, so a
    /// background stop under way has decided.
    pub(crate) fn is_live_here(&self, instant: &str) -> Option<bool> {
        let state = locked(&self.state);
        if state.abandoned.contains(instant) {
            return Some(false);
        }
        state
            .running
            .get(instant)
            .map(|heartbeat| heartbeat.since_last_beat() <= heartbeat.expiry)
    }

    /// Whether this handle runs the heartbeat of `instant` outside any write
    /// verb, as for an instant started with `Table::start_commit`.
    pub(crate) fn runs_unscoped(&self, instant: &str) -> bool {
        self.runs(instant, false)
    }

    /// Whether a write verb running on this handle, or a clone of it, runs
    /// the heartbeat of `instant`.
    pub(crate) fn runs_scoped(&self, instant: &str) -> bool {
        self.runs(instant, true)
    }

    fn runs(&self, instant: &str, scoped: bool) -> bool {
        locked(&self.state)
            .running
            .get(instant)
            .is_some_and(|heartbeat| heartbeat.scope.is_some() == scoped)
    }

    /// Mark the heartbeat of `instant` as completing so dropping the write
    /// future leaves it running for the completion task.
    pub(crate) fn mark_completing(&self, instant: &str) {
        if let Some(heartbeat) = locked(&self.state).running.get_mut(instant) {
            heartbeat.completing = true;
        }
    }

    /// Stop refreshing the heartbeat of `instant` and delete it (Java `stop`).
    /// A refresh under way is awaited first, so it cannot store the heartbeat
    /// again after the delete. A failed delete is logged: the heartbeat then
    /// expires on its own. The stop runs as its own task, so it finishes
    /// even if the caller is dropped while it waits.
    pub(crate) async fn stop(&self, instant: &str) {
        let heartbeat = locked(&self.state).running.remove(instant);
        Self::stop_deleting(heartbeat, instant, Delete::Always).await;
    }

    /// [`Self::stop`] for a table service instant, which another runner claims
    /// again once it finds the heartbeat expired, storing the same file, since
    /// it is named by the instant alone. An expired heartbeat's file may then
    /// be that runner's, so it is left; within the expiry no one can have
    /// claimed over it, so it is this handle's to delete. A heartbeat `owner`
    /// does not run is left running.
    pub(crate) async fn stop_if_unexpired(&self, instant: &str, owner: Option<&Weak<()>>) {
        let heartbeat = {
            let mut state = locked(&self.state);
            let owned = |heartbeat: &Heartbeat| heartbeat.owned_by(owner);
            state
                .running
                .get(instant)
                .is_some_and(owned)
                .then(|| state.running.remove(instant))
                .flatten()
        };
        Self::stop_deleting(heartbeat, instant, Delete::UnlessExpired).await;
    }

    async fn stop_deleting(heartbeat: Option<Heartbeat>, instant: &str, delete: Delete) {
        if let Some(heartbeat) = heartbeat {
            let _ = tokio::spawn(heartbeat.stop_and_delete(instant.to_string(), delete)).await;
        }
    }

    /// [`Self::stop`] for every heartbeat the write verb `scope` started.
    pub(crate) async fn stop_started_in(&self, scope: &Weak<()>) {
        let stops: Vec<_> = self
            .take_started_in(scope, false)
            .into_iter()
            .map(|(instant, heartbeat)| {
                tokio::spawn(heartbeat.stop_and_delete(instant, Delete::Always))
            })
            .collect();
        for stop in stops {
            let _ = stop.await;
        }
    }

    /// Stop the heartbeats of a write verb whose future was dropped before it
    /// ended, in the background, since nothing awaits here. Until their files
    /// are gone this handle reads them as expired; without a runtime to
    /// delete them on, they expire on their own.
    pub(crate) fn abandon_started_in(&self, scope: &Weak<()>) {
        self.abandon_all(self.take_started_in(scope, true));
    }

    /// [`Self::abandon_started_in`] for the heartbeat of `instant`, whose
    /// start was dropped before it finished.
    pub(crate) fn abandon(&self, instant: &str) {
        let taken = locked(&self.state).running.remove_entry(instant);
        self.abandon_all(taken.into_iter().collect());
    }

    fn abandon_all(&self, abandoned: Vec<(String, Heartbeat)>) {
        if abandoned.is_empty() {
            return;
        }
        let runtime = tokio::runtime::Handle::try_current().ok();
        // Held while the stops are registered, so none records its outcome
        // before it is registered.
        let mut state = locked(&self.state);
        for (instant, heartbeat) in abandoned {
            // A write dropped after its heartbeat expired may be a table
            // service another runner has claimed again: its file is left, and
            // the instant is forgotten rather than read as expired here, so
            // this handle judges it by that file as any other would. Whether
            // it expired is decided once its refresher has stopped, since a
            // refresh under way can outlast the expiry.
            let Some(runtime) = &runtime else {
                // Nothing deletes the file; the refresher stops as the
                // heartbeat is dropped.
                if heartbeat.owns_file() {
                    state.abandoned.insert(instant);
                }
                continue;
            };
            let shared = Arc::downgrade(&self.state);
            let stopped = instant.clone();
            let stop = runtime.spawn(async move {
                let deleted = heartbeat
                    .stop_and_delete(stopped.clone(), Delete::UnlessExpired)
                    .await;
                if let Some(shared) = shared.upgrade() {
                    let mut state = locked(&shared);
                    state.stopping.remove(&stopped);
                    if deleted {
                        state.abandoned.insert(stopped);
                    }
                }
            });
            let pending = futures::FutureExt::shared(futures::FutureExt::boxed(async move {
                let _ = stop.await;
            }));
            state.stopping.insert(instant, pending);
        }
    }

    /// Wait for the background stop of a dropped write's heartbeat of
    /// `instant`, if one is under way, so this handle's record of it holds
    /// what that stop decided.
    pub(crate) async fn settle(&self, instant: &str) {
        let pending = locked(&self.state).stopping.get(instant).cloned();
        if let Some(pending) = pending {
            pending.await;
        }
    }

    /// [`Self::settle`] for every instant, for a caller about to take the
    /// table lock: a stop can wait on a slow refresh, which would hold up
    /// every writer waiting on the lock.
    pub(crate) async fn settle_all(&self) {
        let pending: Vec<PendingStop> = locked(&self.state).stopping.values().cloned().collect();
        futures::future::join_all(pending).await;
    }

    /// Make this handle's record of the heartbeat of `instant` older than its
    /// expiry, as when the writer stalled, so its refresher stops at its next
    /// tick. The heartbeat file is left as it is.
    #[cfg(test)]
    pub(crate) fn expire_for_test(&self, instant: &str) {
        let state = locked(&self.state);
        if let Some(heartbeat) = state.running.get(instant) {
            heartbeat.age_for_test(heartbeat.expiry * 2 + Duration::from_secs(1));
        }
    }

    /// [`Self::expire_for_test`] for every heartbeat this handle runs.
    #[cfg(test)]
    pub(crate) fn expire_all_for_test(&self) {
        for heartbeat in locked(&self.state).running.values() {
            heartbeat.age_for_test(heartbeat.expiry * 2 + Duration::from_secs(1));
        }
    }

    /// Whether `instant` belongs to a write of this handle that was dropped
    /// before it ended, forgetting it.
    pub(crate) fn take_abandoned(&self, instant: &str) -> bool {
        locked(&self.state).abandoned.remove(instant)
    }

    fn take_started_in(&self, scope: &Weak<()>, skip_completing: bool) -> Vec<(String, Heartbeat)> {
        let mut state = locked(&self.state);
        let instants: Vec<String> = state
            .running
            .iter()
            .filter(|(_, heartbeat)| {
                heartbeat.scope.as_ref().is_some_and(|s| s.ptr_eq(scope))
                    && !(skip_completing && heartbeat.completing)
            })
            .map(|(instant, _)| instant.clone())
            .collect();
        instants
            .into_iter()
            .filter_map(|instant| state.running.remove_entry(&instant))
            .collect()
    }
}

fn owns_file(last_beat: &Mutex<Beat>, expiry: Duration, refresh_period: Duration) -> bool {
    locked(last_beat).elapsed() + refresh_period / 2 < expiry
}

/// Whether stopping a heartbeat deletes its file when the heartbeat expired.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Delete {
    Always,
    UnlessExpired,
}

impl Heartbeat {
    /// Whether the write verb `owner` runs the heartbeat, or, with `None`, no
    /// verb does.
    fn owned_by(&self, owner: Option<&Weak<()>>) -> bool {
        match (&self.scope, owner) {
            (Some(scope), Some(owner)) => scope.ptr_eq(owner),
            (None, None) => true,
            _ => false,
        }
    }

    fn ensure_not_expired(&self, instant: &str) -> Result<()> {
        let since = self.since_last_beat();
        if since > self.expiry {
            return Err(CoreError::instant_lost(format!(
                "Heartbeat for instant {instant} has expired, last heartbeat {} ms ago, \
                 more than the {} ms another writer waits before rolling the instant back",
                since.as_millis(),
                self.expiry.as_millis()
            )));
        }
        Ok(())
    }

    /// How long ago this heartbeat was last stored.
    fn since_last_beat(&self) -> Duration {
        locked(&self.last_beat).elapsed()
    }

    /// Whether the heartbeat file is still this writer's to delete, judged
    /// once its refresher has stopped. Another
    /// writer claims the instant only once the file is older than the expiry,
    /// so it is while the last beat is within the expiry; half a refresh
    /// period short of it leaves the delete that follows time to land before
    /// a claim could store the file again, while a heartbeat refreshed on
    /// time, at most a refresh period old, still qualifies.
    fn owns_file(&self) -> bool {
        owns_file(&self.last_beat, self.expiry, self.refresh_period)
    }

    #[cfg(test)]
    fn age_for_test(&self, by: Duration) {
        let mut beat = locked(&self.last_beat);
        beat.monotonic = beat.monotonic.checked_sub(by).unwrap_or(beat.monotonic);
        beat.wall -= by;
    }

    /// Stop refreshing, then delete the file as `delete` says, returning
    /// whether it was deleted or tried to be.
    async fn stop_and_delete(self, instant: String, delete: Delete) -> bool {
        let _ = self.stop.send(true);
        let _ = self.refresher.await;
        if delete == Delete::UnlessExpired
            && !owns_file(&self.last_beat, self.expiry, self.refresh_period)
        {
            log::warn!(
                "Heartbeat for instant {instant} expired before it was stopped; leaving its file"
            );
            return false;
        }
        let path = heartbeat_path(&instant);
        let deleting = self.storage.delete_file(&path);
        if delete == Delete::UnlessExpired {
            // Owned means more than half a refresh period remains before the
            // expiry; a delete still under way after that, as one the store
            // retries, could remove the file of a runner that has claimed the
            // instant since, so it is given up and the file left to expire.
            match tokio::time::timeout(self.refresh_period / 2, deleting).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    log::warn!("Unable to delete heartbeat for instant {instant}: {error}")
                }
                Err(_) => {
                    log::warn!(
                        "Deleting heartbeat for instant {instant} took longer than {} ms; \
                         leaving its file to expire",
                        (self.refresh_period / 2).as_millis()
                    );
                    return false;
                }
            }
        } else if let Err(error) = deleting.await {
            log::warn!("Unable to delete heartbeat for instant {instant}: {error}");
        }
        true
    }
}

/// Store the heartbeat every interval until `stopped` changes. A refresh that
/// finds the last one older than the expiry stops refreshing, as Java's
/// `updateHeartbeat` does, but before it stores the heartbeat rather than
/// after, so a writer another may already be rolling back does not store it
/// again.
async fn refresh(
    storage: Arc<Storage>,
    instant: String,
    settings: HeartbeatSettings,
    last_beat: Arc<Mutex<Beat>>,
    mut stopped: tokio::sync::watch::Receiver<bool>,
) {
    let path = heartbeat_path(&instant);
    let period = settings.refresh_period();
    let mut ticks = tokio::time::interval_at(Instant::now() + period, period);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        {
            let tick = std::pin::pin!(ticks.tick());
            let stop = std::pin::pin!(stopped.changed());
            if let Either::Right(_) = futures::future::select(tick, stop).await {
                return;
            }
        }
        // A tick missed during a slow store is ready at once and wins the
        // select even once stopped; storing then would refresh a heartbeat
        // whose stop is about to judge it.
        if *stopped.borrow() {
            return;
        }
        let now = Beat::now();
        if locked(&last_beat).elapsed() > settings.expiry() {
            log::error!(
                "Missed generating heartbeat for instant {instant} within allowable interval {} \
                 ms; stopping heartbeat refresh",
                settings.expiry().as_millis()
            );
            return;
        }
        // Bounded by the refresh period, so a hung request costs one missed
        // beat and the next tick tries again, rather than outlasting the expiry.
        let bound = settings.refresh_period();
        match tokio::time::timeout(bound, storage.put_file(&path, Bytes::new())).await {
            Ok(Ok(())) => {
                // A last beat that expired during the store, as when the host
                // was suspended, is kept, so the next tick stops.
                let mut last_beat = locked(&last_beat);
                if last_beat.elapsed() <= settings.expiry() {
                    *last_beat = now;
                }
            }
            Ok(Err(error)) => log::warn!(
                "Failed to update heartbeat for instant {instant}; will retry on next tick: \
                 {error}"
            ),
            Err(_) => log::warn!(
                "Updating heartbeat for instant {instant} took longer than {} ms; will retry \
                 on next tick",
                bound.as_millis()
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use object_store::local::LocalFileSystem;

    use super::*;
    use crate::storage::fault::BeforeRequestStore;

    /// A host suspend stops the monotonic clock but not the wall clock, so only
    /// the wall time of the last beat is moved back here.
    #[tokio::test(start_paused = true)]
    async fn test_heartbeat_expires_across_a_host_suspend() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let settings = HeartbeatSettings {
            interval: Duration::from_secs(60),
            tolerable_misses: 5,
        };
        let client = HeartbeatClient::default();
        for (suspended, expired) in [(240, false), (360, true)] {
            let instant = format!("20260101000000{suspended}");
            client
                .start(storage.clone(), &instant, settings, None)
                .await
                .unwrap();
            let file = dir.path().join(heartbeat_path(&instant));
            std::fs::remove_file(&file).unwrap();
            locked(&locked(&client.state).running[&instant].last_beat).wall -=
                Duration::from_secs(suspended);

            assert_eq!(client.ensure_not_expired(&instant).is_err(), expired);
            assert_eq!(client.is_live_here(&instant), Some(!expired));

            tokio::time::sleep(settings.refresh_period() * 3 / 2).await;
            assert_eq!(file.exists(), !expired);
        }
    }

    /// Two misses: a 120 s expiry, refreshed every 60 s, so a heartbeat
    /// stopped within 90 s of its last beat deletes its file.
    const TWO_MISSES: HeartbeatSettings = HeartbeatSettings {
        interval: Duration::from_secs(60),
        tolerable_misses: 2,
    };

    async fn started_aged(client: &HeartbeatClient, dir: &Path, instant: &str, age: u64) {
        let storage =
            Storage::new_with_base_url(url::Url::from_directory_path(dir).unwrap()).unwrap();
        client
            .start(storage, instant, TWO_MISSES, None)
            .await
            .unwrap();
        locked(&client.state).running[instant].age_for_test(Duration::from_secs(age));
    }

    /// A table service heartbeat stopped too close to its expiry for the
    /// delete to land before another runner could claim the instant leaves
    /// its file, as one past the expiry does; one refreshed on time deletes
    /// it.
    #[tokio::test]
    async fn test_stop_if_unexpired_deletes_only_well_within_the_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let client = HeartbeatClient::default();
        for (age, deleted) in [(55, true), (100, false), (150, false)] {
            let instant = format!("20260101000000{age}");
            started_aged(&client, dir.path(), &instant, age).await;
            client.stop_if_unexpired(&instant, None).await;
            assert_eq!(
                dir.path().join(heartbeat_path(&instant)).exists(),
                !deleted,
                "{age}"
            );
            assert_eq!(client.is_live_here(&instant), None);
        }
    }

    /// A write dropped while its heartbeat is its own reads as expired here
    /// while its file is deleted; one dropped once the file may be another
    /// runner's leaves the file and forgets the instant, so the file decides.
    #[tokio::test]
    async fn test_abandon_after_the_expiry_leaves_the_file_and_forgets_the_instant() {
        let dir = tempfile::tempdir().unwrap();
        let client = HeartbeatClient::default();
        for (age, owned) in [(0, true), (100, false)] {
            let instant = format!("20260101000000{age}");
            started_aged(&client, dir.path(), &instant, age).await;
            client.abandon(&instant);
            client.settle(&instant).await;
            assert_eq!(client.is_live_here(&instant), owned.then_some(false));
            assert_eq!(dir.path().join(heartbeat_path(&instant)).exists(), !owned);
            assert_eq!(client.take_abandoned(&instant), owned);
        }
    }

    /// A write dropped while its heartbeat looks its own, with a refresh hung
    /// until past the expiry, decides once that refresh has given up: by then
    /// the file may be another runner's, so it is left and the instant
    /// forgotten. Tokio's clock is paused, so time moves only as the test
    /// waits.
    #[tokio::test(start_paused = true)]
    async fn test_abandon_decides_after_a_hung_refresh_gives_up() {
        let dir = tempfile::tempdir().unwrap();
        let puts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // The first refresh, after the put that starts the heartbeat, hangs.
        let store = BeforeRequestStore::before_put(
            Arc::new(LocalFileSystem::new()),
            move |_| puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1,
            Box::pin(std::future::pending()),
        );
        let storage = Storage::new_with_object_store(
            url::Url::from_directory_path(dir.path()).unwrap(),
            store.clone(),
            Arc::new(HudiConfigs::empty()),
        );
        let client = HeartbeatClient::default();
        let instant = "20260101000000000";
        client
            .start(storage, instant, TWO_MISSES, None)
            .await
            .unwrap();
        // The refresh at 60 s hangs until its 60 s bound; at 85 s the last
        // beat still looks owned.
        tokio::time::sleep(Duration::from_secs(85)).await;
        assert!(!store.is_armed());
        client.abandon(instant);
        tokio::time::sleep(Duration::from_secs(20)).await;
        // Another runner stores the file before the hung refresh gives up.
        let file = dir.path().join(heartbeat_path(instant));
        std::fs::write(&file, b"theirs").unwrap();

        client.settle(instant).await;
        assert_eq!(std::fs::read(&file).unwrap(), b"theirs");
        assert_eq!(client.is_live_here(instant), None);
        assert!(!client.take_abandoned(instant));
    }

    /// A delete of a dropped write's heartbeat still under way half a refresh
    /// period on, past which another runner could claim the instant, is
    /// given up: the file is left and the instant forgotten. Tokio's clock is
    /// paused, so time moves only as the test waits.
    #[tokio::test(start_paused = true)]
    async fn test_abandon_gives_up_a_delete_that_outlasts_the_margin() {
        let dir = tempfile::tempdir().unwrap();
        let store = BeforeRequestStore::before_delete(
            Arc::new(LocalFileSystem::new()),
            |_| true,
            Box::pin(std::future::pending()),
        );
        let storage = Storage::new_with_object_store(
            url::Url::from_directory_path(dir.path()).unwrap(),
            store.clone(),
            Arc::new(HudiConfigs::empty()),
        );
        let client = HeartbeatClient::default();
        let instant = "20260101000000000";
        client
            .start(storage, instant, TWO_MISSES, None)
            .await
            .unwrap();
        client.abandon(instant);
        tokio::time::timeout(TWO_MISSES.expiry(), client.settle(instant))
            .await
            .expect("the delete is bounded");
        assert!(!store.is_armed());
        assert!(dir.path().join(heartbeat_path(instant)).exists());
        assert_eq!(client.is_live_here(instant), None);
        assert!(!client.take_abandoned(instant));
    }

    /// Starting the heartbeat of an instant again on the handle that dropped
    /// its write waits for that write's background stop, so the stop cannot
    /// delete the file the new start stores.
    #[tokio::test]
    async fn test_start_after_abandon_keeps_the_new_heartbeat() {
        let dir = tempfile::tempdir().unwrap();
        let client = HeartbeatClient::default();
        let instant = "20260101000000000";
        started_aged(&client, dir.path(), instant, 0).await;
        client.abandon(instant);
        started_aged(&client, dir.path(), instant, 0).await;
        assert_eq!(client.is_live_here(instant), Some(true));
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert!(dir.path().join(heartbeat_path(instant)).exists());
    }

    /// The host is suspended while a refresh is being stored, so the last beat
    /// expires before the store finishes.
    #[tokio::test(start_paused = true)]
    async fn test_refresh_stored_after_the_last_beat_expired_does_not_revive_it() {
        let dir = tempfile::tempdir().unwrap();
        let settings = HeartbeatSettings {
            interval: Duration::from_secs(60),
            tolerable_misses: 5,
        };
        let instant = "20260101000000000";
        let last_beat = Arc::new(Mutex::new(Beat::now()));
        let suspended = last_beat.clone();
        let store = BeforeRequestStore::before_put(
            Arc::new(LocalFileSystem::new()),
            |_| true,
            Box::pin(async move { locked(&suspended).wall -= Duration::from_secs(360) }),
        );
        let storage = Storage::new_with_object_store(
            url::Url::from_directory_path(dir.path()).unwrap(),
            store.clone(),
            Arc::new(HudiConfigs::empty()),
        );
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let refresher = tokio::spawn(refresh(
            storage,
            instant.to_string(),
            settings,
            last_beat.clone(),
            stopped,
        ));

        tokio::time::sleep(settings.refresh_period() * 5 / 2).await;
        assert!(!store.is_armed());
        assert!(dir.path().join(heartbeat_path(instant)).exists());
        assert!(locked(&last_beat).elapsed() > settings.expiry());
        assert!(refresher.is_finished());
    }
}
