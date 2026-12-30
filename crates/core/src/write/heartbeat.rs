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
//! See "Writes of one process" and "Heartbeat" in `docs/writer-design.md` §3.2.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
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

const DETECT_WRITERS_KEYS: [&str; 2] = [
    "hoodie.clean.failed.writes.policy",
    "hoodie.cleaner.policy.failed.writes",
];

#[cfg(test)]
pub(crate) const DETECT_WRITERS: (&str, &str) = (DETECT_WRITERS_KEYS[0], "LAZY");

/// Adds `key=value` to the properties of the table at `base`, which
/// `Table::create` does not store but a table can carry.
#[cfg(test)]
pub(crate) fn store_policy(base: &std::path::Path, (key, value): (&str, &str)) {
    let path = base.join(".hoodie/hoodie.properties");
    let properties = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, format!("{}\n{key}={value}\n", properties.trim_end())).unwrap();
}

pub(crate) fn is_failed_writes_policy_key(key: &str) -> bool {
    DETECT_WRITERS_KEYS.contains(&key)
}

fn failed_writes_policy(options: &HashMap<String, String>) -> Option<(&'static str, &str)> {
    DETECT_WRITERS_KEYS
        .iter()
        .find_map(|key| Some((*key, options.get(*key)?.as_str())))
}

pub(crate) fn overridden_policy<'a>(
    passed: &'a HashMap<String, String>,
    stored: &'a HashMap<String, String>,
) -> Option<[(&'static str, &'a str); 2]> {
    let used = failed_writes_policy(passed)?;
    let [current, _] = DETECT_WRITERS_KEYS;
    let stored = (current, stored.get(current)?.as_str());
    (used.0 != current && is_lazy(used.1) != is_lazy(stored.1)).then_some([used, stored])
}

fn detects_other_writers(options: &HashMap<String, String>) -> bool {
    failed_writes_policy(options).is_some_and(|(_, value)| is_lazy(value))
}

fn is_lazy(policy: &str) -> bool {
    policy.eq_ignore_ascii_case("LAZY")
}

pub(crate) fn unsupported_policy_warning(configs: &HudiConfigs) -> Option<String> {
    let options = configs.as_options();
    let (key, value) = failed_writes_policy(&options)?;
    let supported = ["EAGER", "LAZY"]
        .iter()
        .any(|policy| value.eq_ignore_ascii_case(policy));
    (!supported).then(|| {
        format!(
            "{key}={value} is not supported and is treated as EAGER: writers in other processes \
             are not detected, and their running writes can be rolled back"
        )
    })
}

type Clients = HashMap<String, Vec<Weak<HeartbeatClient>>>;

fn clients() -> &'static Mutex<Clients> {
    static CLIENTS: OnceLock<Mutex<Clients>> = OnceLock::new();
    CLIENTS.get_or_init(Mutex::default)
}

fn clients_on(base_path: &str) -> Vec<Arc<HeartbeatClient>> {
    locked(clients())
        .get(base_path)
        .into_iter()
        .flatten()
        .filter_map(Weak::upgrade)
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OpenedBy {
    StartCommit,
    WriteVerb,
}

pub(crate) fn opened_in_process(base_path: &str, instant: &str) -> Option<OpenedBy> {
    clients_on(base_path).iter().find_map(|client| {
        let state = locked(&client.state);
        let heartbeat = state.running.get(instant)?;
        (matches!(heartbeat.kept, Kept::InProcess) && heartbeat.is_live()).then_some(
            if heartbeat.scope.is_some() {
                OpenedBy::WriteVerb
            } else {
                OpenedBy::StartCommit
            },
        )
    })
}

/// How often a heartbeat is stored, and how many intervals it may miss before
/// it expires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HeartbeatSettings {
    interval: Duration,
    tolerable_misses: u32,
    detect_writers: bool,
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
            detect_writers: detects_other_writers(&options),
        })
    }

    pub(crate) fn detect_writers(&self) -> bool {
        self.detect_writers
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
    state: Mutex<ClientState>,
}

#[derive(Debug, Default)]
struct ClientState {
    running: HashMap<String, Heartbeat>,
    /// Instants whose write was dropped before it ended. Their heartbeat files
    /// are deleted in the background; until then this handle reads them as
    /// expired.
    abandoned: HashSet<String>,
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
    kept: Kept,
    /// The write verb that started the heartbeat, if any.
    scope: Option<Weak<()>>,
    completing: Option<Weak<()>>,
}

enum Kept {
    InProcess,
    Stored(StoredHeartbeat),
}

struct StoredHeartbeat {
    storage: Arc<Storage>,
    expiry: Duration,
    last_beat: Arc<Mutex<Beat>>,
    stop: tokio::sync::watch::Sender<bool>,
    refresher: AbortOnDrop<()>,
}

impl std::fmt::Debug for Heartbeat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Heartbeat")
            .field("stored", &matches!(self.kept, Kept::Stored(_)))
            .finish_non_exhaustive()
    }
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl HeartbeatClient {
    /// Open `instant` and, when `settings` detect other writers, store its
    /// heartbeat and refresh it every interval (Java `start`), returning
    /// whether this call started it. A heartbeat already
    /// running for `instant` is left as is. `scope` is the write verb that owns
    /// the instant, which stops the heartbeat when it ends; with `None` the
    /// heartbeat runs until [`Self::stop`] or until the client is dropped,
    /// which stops refreshing and leaves the file to expire, as Java's `close`
    /// does.
    pub(crate) async fn start(
        self: &Arc<Self>,
        storage: Arc<Storage>,
        base_path: &str,
        instant: &str,
        settings: HeartbeatSettings,
        scope: Option<Weak<()>>,
    ) -> Result<bool> {
        if locked(&self.state).running.contains_key(instant) {
            return Ok(false);
        }
        self.register(base_path);
        if !settings.detect_writers {
            self.insert(instant, Kept::InProcess, scope);
            return Ok(true);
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
        let stored = StoredHeartbeat {
            storage,
            expiry: settings.expiry(),
            last_beat,
            stop,
            refresher,
        };
        self.insert(instant, Kept::Stored(stored), scope);
        Ok(true)
    }

    fn register(self: &Arc<Self>, base_path: &str) {
        let mut clients = locked(clients());
        let clients = clients.entry(base_path.to_string()).or_default();
        clients.retain(|client| client.strong_count() > 0);
        let this = Arc::downgrade(self);
        if !clients.iter().any(|client| client.ptr_eq(&this)) {
            clients.push(this);
        }
    }

    pub(crate) fn others_open(
        self: &Arc<Self>,
        base_path: &str,
        instant: Option<&str>,
        staged: bool,
    ) -> bool {
        clients_on(base_path).iter().any(|client| {
            let own = staged && Arc::ptr_eq(client, self);
            locked(&client.state)
                .running
                .iter()
                .any(|(other, heartbeat)| {
                    Some(other.as_str()) != instant
                        && !(own && heartbeat.scope.is_none())
                        && heartbeat.is_live()
                })
        })
    }

    fn insert(&self, instant: &str, kept: Kept, scope: Option<Weak<()>>) {
        let heartbeat = Heartbeat {
            kept,
            scope,
            completing: None,
        };
        locked(&self.state)
            .running
            .insert(instant.to_string(), heartbeat);
    }

    /// Stop refreshing the heartbeat of `instant` and leave its file, for a
    /// write that lost its instant time to another writer: the file is the
    /// other writer's heartbeat too, since it is named by the instant time
    /// alone.
    pub(crate) fn release(&self, instant: &str) {
        let removed = locked(&self.state).running.remove(instant);
        if let Some(Heartbeat {
            kept: Kept::Stored(stored),
            ..
        }) = removed
        {
            let _ = stored.stop.send(true);
        }
    }

    /// Fail when the heartbeat this handle runs for `instant` has expired
    /// (Java `WriterHeartbeatUtils.abortIfHeartbeatExpired`): another writer
    /// may already be rolling the instant back. An instant with no heartbeat
    /// here passes. Reads only this handle's record of its last refresh.
    pub(crate) fn ensure_not_expired(&self, instant: &str) -> Result<()> {
        let state = locked(&self.state);
        let Some(Kept::Stored(heartbeat)) = state.running.get(instant).map(|h| &h.kept) else {
            return Ok(());
        };
        let since = heartbeat.since_last_beat();
        if since > heartbeat.expiry {
            return Err(CoreError::instant_lost(format!(
                "Heartbeat for instant {instant} has expired, last heartbeat {} ms ago, \
                 more than the {} ms another writer waits before rolling the instant back",
                since.as_millis(),
                heartbeat.expiry.as_millis()
            )));
        }
        Ok(())
    }

    /// Whether the heartbeat of `instant` is live by this handle's own
    /// record, as Java's `isHeartbeatExpired` reads its in-memory map first:
    /// for one it runs, whether its last refresh is within the expiry, and
    /// `false` for one it abandoned, as its next write reads it while the
    /// file is deleted. `None` for any other, which only its file tells.
    pub(crate) fn is_live_here(&self, instant: &str) -> Option<bool> {
        let state = locked(&self.state);
        if state.abandoned.contains(instant) {
            return Some(false);
        }
        state.running.get(instant).map(Heartbeat::is_live)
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
            .is_some_and(|heartbeat| {
                let closed = matches!(heartbeat.kept, Kept::InProcess) && !heartbeat.is_live();
                heartbeat.scope.is_some() == scoped && !closed
            })
    }

    /// Mark the heartbeat of `instant` as completing so dropping the write
    /// future leaves it running for the completion task, which holds the
    /// returned value.
    pub(crate) fn mark_completing(&self, instant: &str) -> Arc<()> {
        let completing = Arc::new(());
        if let Some(heartbeat) = locked(&self.state).running.get_mut(instant) {
            heartbeat.completing = Some(Arc::downgrade(&completing));
        }
        completing
    }

    /// Stop refreshing the heartbeat of `instant` and delete it (Java `stop`).
    /// A refresh under way is awaited first, so it cannot store the heartbeat
    /// again after the delete. A failed delete is logged: the heartbeat then
    /// expires on its own. The stop runs as its own task, so it finishes
    /// even if the caller is dropped while it waits.
    pub(crate) async fn stop(&self, instant: &str) {
        let heartbeat = locked(&self.state).running.remove(instant);
        if let Some(heartbeat) = heartbeat {
            let _ = tokio::spawn(heartbeat.stop_and_delete(instant.to_string())).await;
        }
    }

    /// [`Self::stop`] for every heartbeat the write verb `scope` started.
    pub(crate) async fn stop_started_in(&self, scope: &Weak<()>) {
        let stops: Vec<_> = self
            .take_started_in(scope, false)
            .into_iter()
            .map(|(instant, heartbeat)| tokio::spawn(heartbeat.stop_and_delete(instant)))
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
        let mut state = locked(&self.state);
        for (instant, heartbeat) in abandoned {
            if matches!(heartbeat.kept, Kept::InProcess) {
                continue;
            }
            state.abandoned.insert(instant.clone());
            if let Some(runtime) = &runtime {
                runtime.spawn(heartbeat.stop_and_delete(instant));
            }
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
                    && !(skip_completing && heartbeat.completing.is_some())
            })
            .map(|(instant, _)| instant.clone())
            .collect();
        instants
            .into_iter()
            .filter_map(|instant| state.running.remove_entry(&instant))
            .collect()
    }
}

impl StoredHeartbeat {
    /// How long ago this heartbeat was last stored.
    fn since_last_beat(&self) -> Duration {
        locked(&self.last_beat).elapsed()
    }
}

impl Heartbeat {
    fn is_live(&self) -> bool {
        match &self.kept {
            Kept::InProcess => {
                self.scope.is_none()
                    || self
                        .completing
                        .as_ref()
                        .is_none_or(|task| task.strong_count() > 0)
            }
            Kept::Stored(stored) => stored.since_last_beat() <= stored.expiry,
        }
    }

    async fn stop_and_delete(self, instant: String) {
        let Kept::Stored(stored) = self.kept else {
            return;
        };
        let _ = stored.stop.send(true);
        let _ = stored.refresher.await;
        if let Err(error) = stored.storage.delete_file(&heartbeat_path(&instant)).await {
            log::warn!("Unable to delete heartbeat for instant {instant}: {error}");
        }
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
        let tick = std::pin::pin!(ticks.tick());
        let stop = std::pin::pin!(stopped.changed());
        if let Either::Right(_) = futures::future::select(tick, stop).await {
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
    use object_store::local::LocalFileSystem;

    use super::*;
    use crate::storage::fault::BeforeRequestStore;

    #[test]
    fn test_detection_is_off_unless_the_policy_is_lazy() {
        let read = |options: &[(&str, &str)]| {
            let configs = HudiConfigs::new(options.iter().copied());
            let settings = HeartbeatSettings::from_configs(&configs).unwrap();
            (
                settings.detect_writers(),
                unsupported_policy_warning(&configs),
            )
        };
        assert_eq!(read(&[]), (false, None));
        for key in DETECT_WRITERS_KEYS {
            assert_eq!(read(&[(key, "eager")]), (false, None), "{key}");
            assert_eq!(read(&[(key, "lazy")]), (true, None), "{key}");
            for value in ["NEVER", "never", "", "true"] {
                let (detects, warning) = read(&[(key, value)]);
                assert!(!detects, "{key}={value}");
                let named = format!("{key}={value} is not supported");
                assert!(warning.unwrap().starts_with(&named), "{named}");
            }
        }
        // As in Java, the current name wins over the older one.
        let [current, older] = DETECT_WRITERS_KEYS;
        assert_eq!(read(&[(current, "EAGER"), (older, "LAZY")]), (false, None));
        assert_eq!(read(&[(current, "LAZY"), (older, "EAGER")]), (true, None));
    }

    /// An instant whose completion task died, as when its runtime shut down,
    /// is no longer open, though the client that opened it lives on.
    #[tokio::test]
    async fn test_instant_closes_when_its_completion_task_dies() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let settings = HeartbeatSettings::from_configs(&HudiConfigs::empty()).unwrap();
        let client = Arc::new(HeartbeatClient::default());
        let (table, instant) = ("completion-task", "20260101000000000");
        let verb = Arc::new(());
        let scope = Some(Arc::downgrade(&verb));
        client
            .start(storage, table, instant, settings, scope)
            .await
            .unwrap();
        let completing = client.mark_completing(instant);
        assert_eq!(opened_in_process(table, instant), Some(OpenedBy::WriteVerb));
        assert!(client.others_open(table, None, true));
        assert!(client.runs_scoped(instant));
        drop(completing);
        assert!(!client.runs_scoped(instant));
        assert_eq!(opened_in_process(table, instant), None);
        assert!(!client.others_open(table, None, true));
    }

    /// A host suspend stops the monotonic clock but not the wall clock, so only
    /// the wall time of the last beat is moved back here.
    #[tokio::test(start_paused = true)]
    async fn test_heartbeat_expires_across_a_host_suspend() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let settings = HeartbeatSettings {
            detect_writers: true,
            interval: Duration::from_secs(60),
            tolerable_misses: 5,
        };
        let client = Arc::new(HeartbeatClient::default());
        for (suspended, expired) in [(240, false), (360, true)] {
            let instant = format!("20260101000000{suspended}");
            client
                .start(storage.clone(), "t", &instant, settings, None)
                .await
                .unwrap();
            let file = dir.path().join(heartbeat_path(&instant));
            std::fs::remove_file(&file).unwrap();
            let last_beat = match &locked(&client.state).running[&instant].kept {
                Kept::Stored(stored) => stored.last_beat.clone(),
                Kept::InProcess => panic!("the heartbeat must be stored"),
            };
            locked(&last_beat).wall -= Duration::from_secs(suspended);

            assert_eq!(client.ensure_not_expired(&instant).is_err(), expired);
            assert_eq!(client.is_live_here(&instant), Some(!expired));

            tokio::time::sleep(settings.refresh_period() * 3 / 2).await;
            assert_eq!(file.exists(), !expired);
        }
    }

    /// The host is suspended while a refresh is being stored, so the last beat
    /// expires before the store finishes.
    #[tokio::test(start_paused = true)]
    async fn test_refresh_stored_after_the_last_beat_expired_does_not_revive_it() {
        let dir = tempfile::tempdir().unwrap();
        let settings = HeartbeatSettings {
            detect_writers: true,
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
