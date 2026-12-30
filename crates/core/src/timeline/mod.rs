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
pub mod builder;
pub mod completion_time;
pub mod instant;
pub mod loader;
pub(crate) mod log_placement;
pub mod lsm_tree;
pub(crate) mod selector;
pub(crate) mod util;
pub mod view;

// `LogFileScanner::scan` takes an `InstantRange`; export it so external callers
// can actually invoke that public API.
pub use selector::InstantRange;

use crate::Result;
use crate::config::HudiConfigs;
use crate::error::CoreError;
use crate::file_group::FileGroup;
use crate::file_group::builder::replaced_file_groups_from_replace_commit;
use crate::file_group::reader_v2::reader_context::CompletionGateInputs;
use crate::metadata::clean::CleanMetadata;
use crate::metadata::table::SOLO_COMMIT_TIMESTAMP;
use crate::schema::resolver::{
    resolve_avro_schema_from_commit_metadata, resolve_data_schema_from_commit_metadata,
    resolve_data_schema_of_commit,
};
use crate::statistics::estimator::FileStatsEstimator;
use crate::storage::Storage;
use crate::storage::error::StorageError;
use crate::timeline::builder::TimelineBuilder;
use crate::timeline::instant::{Action, State, instant_time_sort_key};
use crate::timeline::loader::{PrelistedTimeline, TimelineLoader};
use crate::timeline::log_placement::{LogPlacementCache, LogPlacementReader};
use crate::timeline::selector::TimelineSelector;
use crate::timeline::view::TimelineView;
use arrow_schema::{Schema, SchemaRef};
use futures::FutureExt;
use instant::Instant;

use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::sync::{Arc, Mutex, PoisonError};

/// A [Timeline] contains transaction logs of all actions performed on the table at different [Instant]s of time.
#[derive(Clone, Debug)]
pub struct Timeline {
    hudi_configs: Arc<HudiConfigs>,
    pub(crate) storage: Arc<Storage>,
    active_loader: TimelineLoader,
    archived_loader: Option<TimelineLoader>,
    pub completed_commits: Vec<Instant>,
    /// Request timestamp of the earliest instant still in the active timeline,
    /// in any state — the archival boundary.
    ///
    /// A data file whose instant sorts *below* this was written by a commit that
    /// has since been archived, and archived instants are committed by
    /// definition: archival only ever moves completed ones, and never moves past
    /// the oldest pending instant. `None` means the active timeline is empty, so
    /// nothing can be treated as archived.
    pub(crate) earliest_active_instant: Option<String>,
    /// As [`Self::earliest_active_instant`], leaving out the instants that build
    /// a metadata table partition: they sort first whenever they are from, so
    /// they do not show how far archival has come. `None` also when only builds
    /// are active. It is the second half of [`CompletionTimeView::is_committed`],
    /// as in Java's `containsInstant(ts) || isBeforeTimelineStarts(ts)`
    /// (`BaseHoodieTimeline.java:494`), which does not leave the builds out.
    pub(crate) earliest_active_non_build: Option<String>,
    /// Request timestamps of the active instants that have NOT completed —
    /// requested or inflight.
    ///
    /// Read from the same listing that yields [`Self::completed_commits`] and
    /// the archival boundary, so retaining it costs nothing. The log-block scan
    /// needs it: a log file admitted at listing time on its own committed
    /// instant can still carry blocks appended by a later instant that never
    /// completed, and only the instant's state can tell.
    pub(crate) pending_instants: HashSet<String>,
    /// Request timestamps of compactions that are scheduled and have not
    /// completed (requested or inflight).
    ///
    /// Kept apart from [`Self::pending_instants`] and the archival boundary
    /// because those feed the log-block gate, which Java's
    /// `BaseHoodieLogRecordReader` builds from `getCommitsTimeline()`, and a
    /// pending compaction is not on that timeline.
    pub(crate) pending_compactions: HashSet<String>,
    /// Request timestamps of the compactions completed on the active timeline,
    /// whose plans say which log files each compacted.
    completed_compactions: Arc<HashSet<String>>,
    /// What placing log files of archived delta commits has read; kept across
    /// reloads, since none of it changes once written.
    log_placement_cache: Arc<LogPlacementCache>,
    /// The listing [`Self::completed_commits`] came from, as the metadata
    /// table's valid-instant set needs it: pending and completed instants of every action,
    /// completed rollbacks and restores, and the latest instant time listed.
    /// Each listing is a new allocation, so its identity tells listings apart.
    pub(crate) listed: Arc<ListedInstants>,
}

/// What a read of the metadata table takes from the data timeline, read from
/// the same listing as [`Timeline::completed_commits`] so that the read sees
/// the metadata table as of the snapshot the handle opened on.
#[derive(Clone, Debug, Default)]
pub(crate) struct ListedInstants {
    /// Request times of instants of any action with no completed file, unlike
    /// [`Timeline::pending_instants`], which covers only
    /// [`DEFAULT_LOADING_ACTIONS`].
    pub pending: HashSet<String>,
    /// Completed request times across all actions, including cleans whose
    /// metadata delta commits may already have been archived.
    pub completed: HashSet<String>,
    /// Request times of [`Self::pending`] instants of the actions that write
    /// metadata table index records: commits, delta commits, replace commits,
    /// compactions, clusterings and log compactions.
    pub pending_writes: HashSet<String>,
    /// Request times of [`Self::pending`] clustering instants, ascending.
    pub pending_clusterings: Vec<String>,
    /// Completed rollback and restore instants.
    pub rollbacks_and_restores: Vec<Instant>,
    /// The greatest requested or completion time listed, across every action.
    /// An instant created after the listing sorts above it.
    pub latest: Option<String>,
    /// The latest completed clean, which bounds how far back time travel can
    /// read.
    pub latest_clean: Option<Instant>,
    /// [`Self::latest_clean`]'s earliest commit to retain, decoded once: a
    /// DataFusion scan plans more than once per query.
    pub retained_by_latest_clean: Arc<tokio::sync::OnceCell<Option<String>>>,
    /// Completed savepoints, in requested-time order.
    pub savepoints: Vec<Instant>,
    /// The latest completed commit in this listing, which is also the last of
    /// [`Timeline::completed_commits`] unless a timeline narrowed that set
    /// while sharing the listing.
    latest_commit: Option<Instant>,
    /// [`Self::latest_commit`]'s metadata, read once per listing: a read
    /// resolves the schema and samples a base file from it more than once.
    latest_commit_metadata: Arc<tokio::sync::OnceCell<Arc<Map<String, Value>>>>,
    /// The data schema resolved from [`Self::latest_commit_metadata`].
    latest_data_schema: Arc<tokio::sync::OnceCell<SchemaRef>>,
    /// The archived instants that can add rows to an incremental window, as
    /// `(requested, completion)`, that ran past this listing's archival
    /// boundary; see [`Timeline::archived_instant_completed_in`].
    ///
    /// Read once per listing: everything a listing shows as archived was in the
    /// history before it left the active timeline, so later history adds
    /// nothing a window on this listing can miss. A reload, which can raise the
    /// boundary, starts over with its own listing.
    archived_past_boundary: Arc<tokio::sync::OnceCell<Vec<(String, String)>>>,
    /// The data schema of each earlier commit a time-travel read asked for, by
    /// requested time. Planning and reading both need it.
    data_schemas: Arc<Mutex<HashMap<String, CommitSchemaCell>>>,
}

/// A commit's data schema once resolved, `None` inside for one without any.
type CommitSchemaCell = Arc<tokio::sync::OnceCell<Option<SchemaRef>>>;

pub const EARLIEST_START_TIMESTAMP: &str = "19700101000000000";

/// The actions a read takes its commits from.
///
/// Narrowing this is no longer only a listing decision: `Timeline::completion_gate_inputs`
/// derives the log scan's committed set from these, so an action that completes outside this
/// list and wrote data or delete log blocks would have its rows dropped from a merge-on-read
/// read — silently, since the gate excludes rather than errors. The three here cover every
/// action that writes such blocks (compaction completes as `commit`, clustering as
/// `replacecommit`, log compaction as `deltacommit`), which is also the set Java's gate is
/// built from via `getCommitsTimeline()`.
///
/// The listing of the active timeline also loads [`Action::Compaction`] for
/// the pending compactions, which `Timeline::set_active_instants` keeps out of
/// the gate's inputs.
pub const DEFAULT_LOADING_ACTIONS: &[Action] =
    &[Action::Commit, Action::DeltaCommit, Action::ReplaceCommit];

/// Selects the active timeline in every state: the instants of
/// [`DEFAULT_LOADING_ACTIONS`] plus the pending compactions.
fn active_instants_selector(hudi_configs: Arc<HudiConfigs>) -> Result<TimelineSelector> {
    let actions: Vec<Action> = DEFAULT_LOADING_ACTIONS
        .iter()
        .cloned()
        .chain([Action::Compaction])
        .collect();
    TimelineSelector::actions_in_range(
        &actions,
        &[State::Requested, State::Inflight, State::Completed],
        hudi_configs,
        None,
        None,
    )
}

/// The action `action` compares as in Java's `InstantComparatorV2.getComparableAction`:
/// a table service that completes under another action compares as that action.
fn comparable_action(action: &Action) -> &Action {
    match action {
        Action::Compaction => &Action::Commit,
        Action::LogCompaction => &Action::DeltaCommit,
        Action::Clustering => &Action::ReplaceCommit,
        action => action,
    }
}

/// Java's `InstantComparatorV2` order: by requested time, then comparable
/// action, then state. Instants share a requested time when a savepoint
/// shares the time of the commit it saves, and the action comes before the
/// state, so a pending savepoint follows its completed commit.
fn java_instant_order(a: &Instant, b: &Instant) -> std::cmp::Ordering {
    instant_time_sort_key(&a.requested_time)
        .cmp(&instant_time_sort_key(&b.requested_time))
        .then_with(|| {
            comparable_action(&a.action)
                .as_ref()
                .cmp(comparable_action(&b.action).as_ref())
        })
        .then_with(|| a.state.cmp(&b.state))
}

/// The file of each instant in its latest state, in the order of `instants`.
///
/// Java's `TimelineLayout.filterHoodieInstantsByLatestState`: one instant per
/// requested time and comparable action, where a compaction compares as a
/// commit, a log compaction as a delta commit and a clustering as a replace
/// commit (`InstantComparatorV2.getComparableAction`). Distinct actions can
/// share a requested time, as a savepoint shares the time of the commit it
/// saves, so the action is part of the key.
fn latest_state_of_each(instants: Vec<Instant>) -> Vec<Instant> {
    let mut latest: HashMap<(&str, &str), usize> = HashMap::new();
    for (index, instant) in instants.iter().enumerate() {
        let key = (
            instant.requested_time.as_str(),
            comparable_action(&instant.action).as_ref(),
        );
        match latest.get(&key) {
            Some(&kept) if instants[kept].state >= instant.state => {}
            _ => {
                latest.insert(key, index);
            }
        }
    }
    let mut kept: Vec<usize> = latest.into_values().collect();
    kept.sort_unstable();
    let mut instants: Vec<Option<Instant>> = instants.into_iter().map(Some).collect();
    kept.into_iter()
        .filter_map(|index| instants[index].take())
        .collect()
}

impl Timeline {
    pub(crate) fn new(
        hudi_configs: Arc<HudiConfigs>,
        storage: Arc<Storage>,
        active_loader: TimelineLoader,
        archived_loader: Option<TimelineLoader>,
    ) -> Self {
        Self {
            hudi_configs,
            storage,
            active_loader,
            archived_loader,
            completed_commits: Vec::new(),
            earliest_active_instant: None,
            earliest_active_non_build: None,
            pending_instants: HashSet::new(),
            listed: Arc::default(),
            pending_compactions: HashSet::new(),
            completed_compactions: Arc::default(),
            log_placement_cache: Arc::default(),
        }
    }

    /// Builds the timeline and loads its active instants, using `prelisted`
    /// in place of listing the active timeline when it covers the same
    /// directory (see [`TimelineLoader::list_active_files_with`]).
    pub(crate) async fn new_from_storage(
        hudi_configs: Arc<HudiConfigs>,
        storage: Arc<Storage>,
        prelisted: Option<PrelistedTimeline>,
    ) -> Result<Self> {
        let mut timeline = TimelineBuilder::new(hudi_configs, storage).build().await?;
        // Every state, not just completed: one listing then yields both the
        // completed commits and the archival boundary. See
        // `Timeline::earliest_active_instant` for why the boundary needs the
        // pending ones.
        let selector = active_instants_selector(timeline.hudi_configs.clone())?;
        let all_active = timeline.load_active_listing(&selector, prelisted).await?;
        timeline.set_active_instants(all_active);
        Ok(timeline)
    }

    /// The active instants `selector` admits, from one listing that also sets
    /// [`Self::listed`].
    async fn load_active_listing(
        &mut self,
        selector: &TimelineSelector,
        prelisted: Option<PrelistedTimeline>,
    ) -> Result<Vec<Instant>> {
        let files = self.active_loader.list_active_files_with(prelisted).await?;
        let rollbacks_and_restores = TimelineSelector::actions_in_range(
            &[Action::Rollback, Action::Restore],
            &[State::Completed],
            self.hudi_configs.clone(),
            None,
            None,
        )?;
        let cleans = TimelineSelector::actions_in_range(
            &[Action::Clean],
            &[State::Completed],
            self.hudi_configs.clone(),
            None,
            None,
        )?;
        let savepoints = TimelineSelector::actions_in_range(
            &[Action::Savepoint],
            &[State::Completed],
            self.hudi_configs.clone(),
            None,
            None,
        )?;
        let admitted = TimelineLoader::instants_from_files(&files, selector, false);
        let (pending, completed) = TimelineLoader::instant_times(&files);
        self.listed = Arc::new(ListedInstants {
            pending_writes: TimelineLoader::pending_write_instant_times(&files, &pending),
            pending_clusterings: TimelineLoader::pending_clustering_instant_times(&files, &pending),
            pending,
            completed,
            rollbacks_and_restores: TimelineLoader::instants_from_files(
                &files,
                &rollbacks_and_restores,
                false,
            ),
            latest: TimelineLoader::latest_instant_time(&files),
            latest_clean: TimelineLoader::instants_from_files(&files, &cleans, true)
                .into_iter()
                .next(),
            retained_by_latest_clean: Arc::default(),
            savepoints: TimelineLoader::instants_from_files(&files, &savepoints, false),
            // The same instant `set_active_instants` ends `completed_commits` with.
            latest_commit: admitted
                .iter()
                .rev()
                .find(|i| i.state == State::Completed && i.action != Action::Compaction)
                .cloned(),
            latest_commit_metadata: Arc::default(),
            latest_data_schema: Arc::default(),
            archived_past_boundary: Arc::default(),
            data_schemas: Arc::default(),
        });
        Ok(admitted)
    }

    /// Set the completed commits, the pending instants and the archival
    /// boundary from one listing of the active timeline in every state.
    fn set_active_instants(&mut self, all_active: Vec<Instant>) {
        let (compactions, all_active): (Vec<Instant>, Vec<Instant>) = all_active
            .into_iter()
            .partition(|instant| instant.action == Action::Compaction);
        self.earliest_active_instant = all_active
            .iter()
            .map(|instant| instant.requested_time.clone())
            .min();
        self.earliest_active_non_build = all_active
            .iter()
            .map(|instant| &instant.requested_time)
            .filter(|timestamp| !timestamp.starts_with(SOLO_COMMIT_TIMESTAMP))
            .min()
            .cloned();
        let (completed, pending): (Vec<Instant>, Vec<Instant>) = all_active
            .into_iter()
            .partition(|instant| instant.state == State::Completed);
        // An instant is listed once per state file it has, so a completed one
        // also appears as requested and inflight. Pending means it reached NO
        // completed state — subtracting is what makes that true, and without the
        // subtraction every committed instant reads as inflight and the gate
        // rejects the whole timeline.
        let completed_times: HashSet<String> = completed
            .iter()
            .map(|instant| instant.requested_time.clone())
            .collect();
        self.pending_instants = pending
            .into_iter()
            .map(|instant| instant.requested_time)
            .filter(|timestamp| !completed_times.contains(timestamp))
            .collect();
        // A completed compaction is listed as a `commit` and also keeps its
        // `compaction` requested and inflight files.
        let (completed_compactions, pending_compactions): (HashSet<String>, HashSet<String>) =
            compactions
                .into_iter()
                .map(|instant| instant.requested_time)
                .partition(|timestamp| completed_times.contains(timestamp));
        self.pending_compactions = pending_compactions;
        self.log_placement_cache
            .retain_plans(&completed_compactions);
        self.completed_compactions = Arc::new(completed_compactions);
        self.completed_commits = completed;
    }

    /// Whether instants have been archived out of the active timeline, so the
    /// completed commits it holds do not start at the table's first.
    pub(crate) async fn has_archived_instants(&self) -> Result<bool> {
        self.active_loader.has_archived_instants().await
    }

    /// The archived instant that can add rows and completed last inside the
    /// window (`after`, `up_to`], as `(requested, completion)`: one that ran
    /// alongside instants the active timeline still holds. A compaction, log
    /// compaction, clean, rollback, savepoint, restore or indexing does not
    /// count. `after` is at or after the archival boundary,
    /// [`Self::earliest_active_instant`]. Layout 1 records no completion times,
    /// so there is none.
    ///
    /// Nothing is read when the window is empty or
    /// [`lsm_tree::archive_lookup_start`] of `after` is at or after the
    /// boundary. The first other window on a listing costs one listing of the
    /// archive folder, and when it holds a history, the `_version_` and
    /// manifest reads plus the two time columns and `action` of each history
    /// file from about a day before the boundary on, and the `plan` column of
    /// a file holding a `commit` or `deltacommit` past the boundary. Later
    /// windows on that listing are answered from memory.
    pub(crate) async fn archived_instant_completed_in(
        &self,
        after: &str,
        up_to: &str,
    ) -> Result<Option<(String, String)>> {
        let Some(boundary) = self.earliest_active_instant.as_deref() else {
            return Ok(None);
        };
        // Compared as strings, as the selector compares completion times.
        if !self.is_layout_two()
            || after >= up_to
            || lsm_tree::archive_lookup_start(after).as_str() >= boundary
        {
            return Ok(None);
        }
        let past_boundary = self
            .listed
            .archived_past_boundary
            .get_or_try_init(|| async {
                if !self.has_archived_instants().await? {
                    return Ok(Vec::new());
                }
                Box::pin(lsm_tree::archived_instants_completed_after(
                    &self.storage,
                    &lsm_tree::history_dir(&self.hudi_configs),
                    boundary,
                ))
                .await
            })
            .await?;
        Ok(past_boundary
            .iter()
            .filter(|(_, completion)| completion.as_str() > after && completion.as_str() <= up_to)
            .max_by(|a, b| a.1.cmp(&b.1))
            .cloned())
    }

    /// Whether this timeline is on layout 2, which records completion times.
    pub(crate) fn is_layout_two(&self) -> bool {
        self.active_loader.is_layout_two()
    }

    /// The earliest requested time of an active commit or compaction that has
    /// not completed.
    pub(crate) fn earliest_pending_instant(&self) -> Option<&str> {
        self.pending_instants
            .iter()
            .chain(&self.pending_compactions)
            .map(String::as_str)
            .min()
    }

    /// The inputs the log-block scan needs to tell a committed instant from one
    /// that never finished.
    ///
    /// A log file is admitted to a slice on its own instant, but blocks inside
    /// it carry their own — including a writer that was still inflight when a
    /// later writer committed. Without these sets that block merges as if it
    /// were committed, because it sorts below the latest instant and so passes
    /// every other gate.
    pub(crate) fn completion_gate_inputs(&self) -> CompletionGateInputs {
        CompletionGateInputs {
            completed_instants: self
                .completed_commits
                .iter()
                .map(|instant| instant.requested_time.clone())
                .collect(),
            inflight_instants: self.pending_instants.clone(),
            archived_boundary: self.earliest_active_instant.clone(),
        }
    }

    /// Instant times with a requested or inflight file and no completed one,
    /// across every action rather than only the three in
    /// [`DEFAULT_LOADING_ACTIONS`].
    ///
    /// Separate from [`Self::pending_instants`], which this deliberately does
    /// not widen: that field also feeds [`Self::completion_gate_inputs`], where
    /// a wider inflight set would start rejecting log blocks the gate admits
    /// today. Listed afresh, for a write and for a read that has to tell
    /// whether an instant pending when the handle opened has completed since;
    /// a read otherwise takes the set from the listing the handle opened on,
    /// [`ListedInstants::pending`].
    pub(crate) async fn all_pending_instant_times(&self) -> Result<HashSet<String>> {
        self.active_loader.list_pending_instant_times().await
    }

    /// A listing of the active timeline for
    /// [`Self::reload_completed_commits_from`].
    pub(crate) async fn list_active_timeline(&self) -> Result<PrelistedTimeline> {
        Ok(PrelistedTimeline {
            base_url: self.storage.base_url.clone(),
            dir: self.active_loader.get_timeline_dir(),
            files: self.active_loader.list_active_files().await?,
        })
    }

    /// Reload completed commits from storage after a write.
    pub(crate) async fn reload_completed_commits(&mut self) -> Result<()> {
        self.reload_completed_commits_from(None).await
    }

    /// [`Self::reload_completed_commits`], from `listed` when it is a listing
    /// of this timeline that nothing has changed since.
    pub(crate) async fn reload_completed_commits_from(
        &mut self,
        listed: Option<PrelistedTimeline>,
    ) -> Result<()> {
        // Same listing as `new_from_storage`: every state, so the archival
        // boundary and the pending instants are refreshed together with the
        // completed commits.
        // Archival (running inside writes) raises the boundary; a reload that
        // kept the old one would leave newly-archived instants neither in the
        // completed set nor below the boundary — read as uncommitted, silently
        // hiding their file groups from this handle's later reads and writes.
        let selector = active_instants_selector(self.hudi_configs.clone())?;
        let all_active = self.load_active_listing(&selector, listed).await?;
        self.set_active_instants(all_active);
        Ok(())
    }

    /// Load instants from the timeline based on the selector criteria.
    ///
    /// # Archived Timeline Loading
    ///
    /// Archived instants are loaded only when BOTH conditions are met:
    /// 1. The selector has a time filter (start or end timestamp)
    /// 2. `TimelineArchivedReadEnabled` config is set to `true`
    ///
    /// This double-gate design ensures:
    /// - Queries without time filters only read active timeline (optimization)
    /// - Historical time-range queries can include archived data when explicitly enabled
    ///
    /// # Arguments
    ///
    /// * `selector` - The criteria for selecting instants (actions, states, time range)
    /// * `desc` - If true, return instants in descending order by timestamp
    pub async fn load_instants(
        &self,
        selector: &TimelineSelector,
        desc: bool,
    ) -> Result<Vec<Instant>> {
        // If a time filter is present and we have an archived loader, include archived as well.
        if selector.has_time_filter() {
            let mut instants = self.active_loader.load_instants(selector, desc).await?;
            if let Some(archived_loader) = &self.archived_loader {
                let mut archived = archived_loader
                    .load_archived_instants(selector, desc)
                    .await?;
                if !archived.is_empty() {
                    // Each side is sorted, but archived instants are OLDER than
                    // active ones, so appending leaves the whole vector unsorted.
                    // `TimelineSelector::select` binary-searches this with
                    // `partition_point`, which silently returns nonsense on
                    // unsorted input — so re-sort rather than merely concatenate.
                    instants.append(&mut archived);
                    instants.sort_unstable();
                    if desc {
                        instants.reverse();
                    }
                }
            }
            Ok(instants)
        } else {
            self.active_loader.load_instants(selector, desc).await
        }
    }

    async fn load_instants_inner(
        &self,
        selector: &TimelineSelector,
        desc: bool,
    ) -> Result<Vec<Instant>> {
        // For now, just load active. Archived support will be added internally later
        // based on selector ranges.
        self.active_loader.load_instants(selector, desc).await
    }

    /// Get the completed commit [Instant]s in the timeline.
    ///
    /// * For Copy-on-write tables, this includes commit instants.
    /// * For Merge-on-read tables, this includes compaction commit instants.
    ///
    /// # Arguments
    ///
    /// * `desc` - If true, the [Instant]s are sorted in descending order.
    pub async fn get_completed_commits(&self, desc: bool) -> Result<Vec<Instant>> {
        let selector =
            TimelineSelector::completed_commits_in_range(self.hudi_configs.clone(), None, None)?;
        self.load_instants_inner(&selector, desc).await
    }

    /// Get the completed deltacommit [Instant]s in the timeline.
    ///
    /// Only applicable for Merge-on-read tables. Empty vector will be returned for Copy-on-write tables.
    ///
    /// # Arguments
    ///
    /// * `desc` - If true, the [Instant]s are sorted in descending order.
    pub async fn get_completed_deltacommits(&self, desc: bool) -> Result<Vec<Instant>> {
        let selector = TimelineSelector::completed_deltacommits_in_range(
            self.hudi_configs.clone(),
            None,
            None,
        )?;
        self.load_instants_inner(&selector, desc).await
    }

    /// Get the completed replacecommit [Instant]s in the timeline.
    ///
    /// # Arguments
    ///
    /// * `desc` - If true, the [Instant]s are sorted in descending order.
    pub async fn get_completed_replacecommits(&self, desc: bool) -> Result<Vec<Instant>> {
        let selector = TimelineSelector::completed_replacecommits_in_range(
            self.hudi_configs.clone(),
            None,
            None,
        )?;
        self.load_instants_inner(&selector, desc).await
    }

    /// Get the completed clustering commit [Instant]s in the timeline.
    ///
    /// # Arguments
    ///
    /// * `desc` - If true, the [Instant]s are sorted in descending order.
    pub async fn get_completed_clustering_commits(&self, desc: bool) -> Result<Vec<Instant>> {
        let selector = TimelineSelector::completed_replacecommits_in_range(
            self.hudi_configs.clone(),
            None,
            None,
        )?;
        let instants = self.load_instants_inner(&selector, desc).await?;
        let mut clustering_instants = Vec::new();
        for instant in instants {
            let metadata = self.get_instant_metadata(&instant).await?;
            let op_type = metadata
                .get("operationType")
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    CoreError::CommitMetadata("Failed to get operation type".to_string())
                })?;
            // Java writes the `WriteOperationType` enum name, not its lower-case value.
            if op_type == "CLUSTER" {
                clustering_instants.push(instant);
            }
        }
        Ok(clustering_instants)
    }

    /// Get the [Instant]s of the active timeline with any of `actions`, in any
    /// of `states`. An empty slice admits every action, or every state.
    ///
    /// Each instant is listed once, in the latest state it reached, as Java's
    /// active timeline lists it. A table service that completes under another
    /// action counts as one instant with it: a compaction completes as a
    /// commit, a log compaction as a delta commit, and a clustering as a
    /// replace commit, so only a pending one is listed under its own action.
    /// On timeline layout 1 a pending clustering is a pending replace commit:
    /// asking for [`Action::Clustering`] there lists each pending replace
    /// commit whose requested file plans a clustering, as Java's
    /// `filterPendingClusteringTimeline` does, under its replace commit action.
    /// One that is rolled back, or completed and archived, before that file is
    /// read is left out.
    /// Timeline files of actions [`Action`] does not name, such as indexing,
    /// are not listed. To read the plan of a pending table service, see
    /// [`Self::get_instant_plan_in_json`].
    ///
    /// # Arguments
    ///
    /// * `actions` - The actions to list, or every action when empty.
    /// * `states` - The states to list, or every state when empty.
    /// * `desc` - If true, the [Instant]s are sorted in descending order.
    pub async fn get_instants(
        &self,
        actions: &[Action],
        states: &[State],
        desc: bool,
    ) -> Result<Vec<Instant>> {
        // Every action and state: an instant's latest state, and the action a
        // table service completed under, are only known from all its files.
        let selector =
            TimelineSelector::actions_in_range(&[], &[], self.hudi_configs.clone(), None, None)?;
        let instants = self.load_instants_inner(&selector, desc).await?;
        // Layout 1 has no clustering action: Java's `filterPendingClusteringTimeline`
        // there reads each pending replace commit's requested file to tell a
        // clustering from an insert overwrite.
        let clusterings_are_replace_commits =
            !self.is_layout_two() && actions.contains(&Action::Clustering);
        let mut admitted = Vec::new();
        let mut missing_plans = Vec::new();
        for instant in latest_state_of_each(instants) {
            if !(states.is_empty() || states.contains(&instant.state)) {
                continue;
            }
            if actions.is_empty() || actions.contains(&instant.action) {
                admitted.push(instant);
            } else if clusterings_are_replace_commits
                && instant.action == Action::ReplaceCommit
                && instant.state != State::Completed
            {
                match self
                    .active_loader
                    .is_clustering_replace_commit(&instant)
                    .await
                {
                    Ok(true) => admitted.push(instant),
                    Ok(false) => {}
                    Err(
                        error @ CoreError::Storage(StorageError::ObjectStoreError(
                            object_store::Error::NotFound { .. },
                        )),
                    ) => missing_plans.push((instant, error)),
                    Err(error) => return Err(error),
                }
            }
        }
        // As Java's `ClusteringUtils.getClusteringPlan` does, tell an instant
        // another writer removed after the listing from a plan that is lost.
        // Unlike Java, one that only moved from requested to inflight is still
        // pending, so its missing plan is an error. One listing taken after
        // every read settles them all. An instant that has completed since is
        // no longer a pending clustering either.
        if !missing_plans.is_empty() {
            let relisted = latest_state_of_each(self.load_instants_inner(&selector, desc).await?);
            for (instant, error) in missing_plans {
                let still_pending = relisted.iter().any(|listed| {
                    listed.requested_time == instant.requested_time
                        && listed.action == instant.action
                        && listed.state != State::Completed
                });
                if still_pending {
                    return Err(error);
                }
            }
        }
        let mut instants = admitted;
        instants.sort_by(|a, b| {
            let order = java_instant_order(a, b);
            if desc { order.reverse() } else { order }
        });
        Ok(instants)
    }

    /// The commit metadata of `instant`, served from the listing's cache when
    /// it is the listing's latest completed commit.
    pub(crate) async fn get_instant_metadata(
        &self,
        instant: &Instant,
    ) -> Result<Arc<Map<String, Value>>> {
        let load = || async {
            self.active_loader
                .load_instant_metadata(instant)
                .await
                .map(Arc::new)
        };
        // Boxed and type-erased: inline, the cached load deepens every
        // caller's future past the compiler's layout and auto-trait depth
        // limits in the integration tests.
        if self.listed.latest_commit.as_ref() != Some(instant) {
            return load().boxed().await;
        }
        let metadata = self
            .listed
            .latest_commit_metadata
            .get_or_try_init(load)
            .boxed()
            .await?;
        Ok(metadata.clone())
    }

    /// The raw bytes of one instant file, for readers that decode a record
    /// other than commit metadata — a rollback, a restore, or a rollback plan.
    ///
    pub(crate) async fn load_instant_bytes(&self, instant: &Instant) -> Result<Vec<u8>> {
        self.active_loader.load_instant_bytes(instant).await
    }

    /// Keep the contents a write stored as `instant`'s file; see
    /// [`TimelineLoader::keep_written_instant_file`].
    pub(crate) fn keep_written_instant_file(
        &self,
        instant: &Instant,
        bytes: bytes::Bytes,
    ) -> Result<()> {
        self.active_loader.keep_written_instant_file(instant, bytes)
    }

    /// Get the instant metadata in JSON format.
    pub async fn get_instant_metadata_in_json(&self, instant: &Instant) -> Result<String> {
        self.active_loader
            .load_instant_metadata_as_json(instant)
            .await
    }

    /// Get the plan the table service `instant` was requested with, as JSON,
    /// in any state.
    ///
    /// Java keeps a table service's plan in its requested file and leaves the
    /// inflight file empty, so once a compaction, log compaction, clustering,
    /// clean, rollback or restore has started, [`Self::get_instants`] lists an
    /// instant whose own file holds nothing. This reads the requested file of
    /// the same requested time instead, as Java's plan readers do. On timeline
    /// layout 1 a pending clustering is a replace commit, whose requested file
    /// holds the plan too.
    ///
    /// A completed instant is read from the requested file of the action it
    /// was requested with: a commit's is a compaction's, a delta commit's a log
    /// compaction's, and on layout 2 a replace commit's a clustering's when
    /// there is one, else its own. An Avro plan is decoded through the schema
    /// its file carries, with every field it holds (a layout-1 requested file
    /// that is not Avro is returned as its text), and returned as stored: Java's
    /// readers upgrade an older plan version to the latest, which this does
    /// not. An empty requested file gives an empty string. An instant with no
    /// such file, such as a savepoint, or a commit that was not a compaction,
    /// is an error.
    pub async fn get_instant_plan_in_json(&self, instant: &Instant) -> Result<String> {
        self.active_loader.load_instant_plan_as_json(instant).await
    }

    pub(crate) async fn get_latest_commit_metadata(&self) -> Result<Arc<Map<String, Value>>> {
        match self.completed_commits.iter().next_back() {
            Some(instant) => self.get_instant_metadata(instant).await,
            None => Err(CoreError::TimelineNoCommit),
        }
    }

    pub(crate) fn get_latest_commit_time_as_option(&self) -> Option<&str> {
        self.completed_commits
            .iter()
            .next_back()
            .map(|instant| instant.requested_time.as_str())
    }

    /// The greatest completion time across completed commits — "everything
    /// committed so far", expressed the way an incremental window is bounded.
    ///
    /// Not the completion time of the latest-*requested* commit: completion order
    /// need not follow requested order, so the maximum has to be taken over the
    /// completion times themselves. Falls back to the latest requested time
    /// on timeline layout v1, which records no completion times.
    pub(crate) fn get_latest_completion_time_as_option(&self) -> Option<&str> {
        self.completed_commits
            .iter()
            .filter_map(|instant| instant.completion_time.as_deref())
            .max()
            .or_else(|| self.get_latest_commit_time_as_option())
    }

    /// Get the requested time of the latest completed commit on the [Timeline].
    ///
    /// Only completed commits are considered, and the latest is the one with the
    /// greatest requested time. On table version 8 and above, commits can complete
    /// out of requested order, so this can differ from the latest completion time.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::TimelineNoCommit`] if the timeline has no completed commit.
    pub fn get_latest_commit_time(&self) -> Result<String> {
        self.get_latest_commit_time_as_option()
            .map_or_else(|| Err(CoreError::TimelineNoCommit), |t| Ok(t.to_string()))
    }

    /// Get the requested time of the latest completed commit on the [Timeline].
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::TimelineNoCommit`] if the timeline has no completed commit.
    #[deprecated(since = "0.8.0", note = "use `get_latest_commit_time` instead")]
    pub fn get_latest_commit_timestamp(&self) -> Result<String> {
        self.get_latest_commit_time()
    }

    /// Get the greatest completion time across the completed commits of the [Timeline].
    ///
    /// Used as the exclusive start of an incremental read, it admits only commits that
    /// complete later. On timeline layout v1, which records no completion times, returns
    /// the latest requested time, which is what incremental reads bound there.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::TimelineNoCommit`] when the timeline has no completed commit.
    pub fn get_latest_completion_time(&self) -> Result<String> {
        self.get_latest_completion_time_as_option()
            .map_or_else(|| Err(CoreError::TimelineNoCommit), |t| Ok(t.to_string()))
    }

    /// Create a [TimelineView] as of the given timestamp.
    pub async fn create_view_as_of(&self, timestamp: &str) -> Result<TimelineView> {
        let excludes = self.get_replaced_file_groups_as_of(timestamp).await?;
        let view = TimelineView::new_with_archival_boundary(
            timestamp.to_string(),
            None,
            &self.completed_commits,
            excludes,
            &self.hudi_configs,
            self.earliest_active_non_build.clone(),
        )
        .with_pending_instants(self.pending_instants.clone())
        .with_pending_compactions(self.pending_compactions.clone());
        // Timeline layout 1 records no completion times, archived or active.
        if !self.active_loader.is_layout_two_active() {
            return Ok(view);
        }
        Ok(view.with_log_placement(LogPlacementReader::new(
            self.storage.clone(),
            self.active_loader.clone(),
            lsm_tree::history_dir(&self.hudi_configs),
            self.completed_compactions.clone(),
            self.log_placement_cache.clone(),
        )))
    }

    /// Refuse a time-travel timestamp the latest completed clean may have
    /// deleted data for, as Java's `TimelineUtils.validateTimestampAsOf` does.
    ///
    /// The bound is the clean's earliest commit to retain. A clean that records
    /// none (`KEEP_LATEST_FILE_VERSIONS`) bounds the timestamp by the active
    /// timeline's first completed commit instead. Without the check a read at a
    /// cleaned instant skips every file group the clean emptied and returns the
    /// rest as if it were the whole table.
    ///
    /// A read as of a version passes `left_out`, the earliest commit it leaves
    /// out, and is held to more under such a clean: it is refused when that
    /// commit was requested before the clean, which kept only the newest file
    /// versions it saw and so may have removed the ones the read needs.
    ///
    /// The clean comes from the listing the handle opened on, so the check and
    /// the plan it guards see the same timeline.
    pub(crate) async fn validate_timestamp_as_of(
        &self,
        timestamp: &str,
        left_out: Option<&str>,
    ) -> Result<()> {
        let Some(clean) = &self.listed.latest_clean else {
            return Ok(());
        };
        let retained = self
            .listed
            .retained_by_latest_clean
            .get_or_try_init(|| async {
                self.load_instant_bytes(clean)
                    .await
                    .and_then(|bytes| CleanMetadata::from_avro_bytes(&bytes))
                    .map(|metadata| metadata.earliest_commit_to_retain().map(str::to_string))
                    .map_err(|e| {
                        CoreError::Timeline(format!(
                            "Failed to read clean instant {}: {e}",
                            clean.requested_time
                        ))
                    })
            })
            .await?;
        match retained.as_deref() {
            Some(retained) if timestamp < retained => Err(CoreError::InvalidValue(format!(
                "Cleaner cleaned up the timestamp of interest: '{timestamp}' is earlier than \
                 '{retained}', the earliest commit retained by clean {}. Please ensure \
                 sufficient commits are retained with the cleaner for a time travel query \
                 to work.",
                clean.requested_time
            ))),
            Some(_) => Ok(()),
            None if left_out.is_some_and(|commit| commit < clean.requested_time.as_str()) => {
                Err(CoreError::InvalidValue(format!(
                    "Cleaner may have cleaned up the file versions of interest: clean {} \
                     records no earliest commit to retain, and the read leaves out commit \
                     '{}', which was requested before it.",
                    clean.requested_time,
                    left_out.unwrap_or_default()
                )))
            }
            None => match self.completed_commits.first() {
                Some(first) if timestamp < first.requested_time.as_str() => {
                    Err(CoreError::InvalidValue(format!(
                        "Please ensure sufficient commits are retained (uncleaned and \
                         un-archived) for a time travel query to work: '{timestamp}' is \
                         earlier than the first active commit '{}'.",
                        first.requested_time
                    )))
                }
                _ => Ok(()),
            },
        }
    }

    /// Get the latest [apache_avro::schema::Schema] as [String] from the [Timeline].
    ///
    /// ### Note
    /// This API behaves differently from [crate::table::Table::get_schema_in_avro_str],
    /// which additionally looks for [HudiTableConfig::CreateSchema](crate::config::table::HudiTableConfig::CreateSchema) in the table config.
    pub async fn get_latest_avro_schema(&self) -> Result<String> {
        let commit_metadata = self.get_latest_commit_metadata().await?;
        resolve_avro_schema_from_commit_metadata(&commit_metadata)
    }

    /// Get the latest data [arrow_schema::Schema] from the [Timeline], without Hudi meta fields.
    ///
    /// ### Note
    /// This API behaves differently from [crate::table::Table::get_schema],
    /// which additionally looks for [HudiTableConfig::CreateSchema](crate::config::table::HudiTableConfig::CreateSchema) in the table config.
    pub async fn get_latest_schema(&self) -> Result<Schema> {
        let latest = self
            .completed_commits
            .last()
            .ok_or(CoreError::TimelineNoCommit)?;
        let resolve = || async {
            let commit_metadata = self.get_instant_metadata(latest).await?;
            resolve_data_schema_from_commit_metadata(&commit_metadata, self.storage.clone())
                .await
                .map(SchemaRef::new)
        };
        // Boxed for the same layout-depth reason as `get_instant_metadata`.
        let schema = if self.listed.latest_commit.as_ref() == Some(latest) {
            self.listed
                .latest_data_schema
                .get_or_try_init(resolve)
                .boxed()
                .await?
                .clone()
        } else {
            resolve().boxed().await?
        };
        Ok(schema.as_ref().clone())
    }

    /// The data schema `instant` recorded, or that of a data file it wrote,
    /// without Hudi meta fields. `None` when it has neither.
    ///
    /// Resolved once per listing.
    pub(crate) async fn get_schema_at(&self, instant: &Instant) -> Result<Option<SchemaRef>> {
        let cell = self
            .listed
            .data_schemas
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(instant.requested_time.clone())
            .or_default()
            .clone();
        let resolve = || async {
            let commit_metadata = self.get_instant_metadata(instant).await?;
            let schema =
                resolve_data_schema_of_commit(&commit_metadata, self.storage.clone()).await?;
            Ok::<_, CoreError>(schema.map(SchemaRef::new))
        };
        // Boxed for the same layout-depth reason as `get_instant_metadata`.
        cell.get_or_try_init(resolve).boxed().await.cloned()
    }

    /// Get all completed instants (commit/deltacommit/replacecommit) whose
    /// request timestamp is ≤ `timestamp`, sorted ascending by timestamp.
    pub(crate) fn get_completed_instants_at_or_before(
        &self,
        timestamp: &str,
    ) -> Result<Vec<Instant>> {
        let selector = TimelineSelector::completed_actions_in_range(
            DEFAULT_LOADING_ACTIONS,
            self.hudi_configs.clone(),
            None,
            Some(timestamp),
        )?;
        selector.select(self)
    }

    pub(crate) async fn get_replaced_file_groups_as_of(
        &self,
        timestamp: &str,
    ) -> Result<HashSet<FileGroup>> {
        let mut file_groups: HashSet<FileGroup> = HashSet::new();
        let selector = TimelineSelector::completed_replacecommits_in_range(
            self.hudi_configs.clone(),
            None,
            Some(timestamp),
        )?;
        for instant in selector.select(self)? {
            let commit_metadata = self.get_instant_metadata(&instant).await?;
            file_groups.extend(replaced_file_groups_from_replace_commit(&commit_metadata)?);
        }

        // TODO: return file group and instants, and handle multi-writer fg id conflicts

        Ok(file_groups)
    }

    /// Get file groups from commit metadata for commits in a time range.
    ///
    /// This is used for incremental queries where we only want file groups
    /// that were modified in the time range (start, end].
    ///
    /// # Arguments
    /// * `start_timestamp` - Start of the time range (exclusive), None means no lower bound
    /// * `end_timestamp` - End of the time range (inclusive), None means no upper bound
    ///
    /// # Returns
    /// File groups that were modified in the time range, excluding replaced file groups.
    /// The completed commits an incremental window `(start, end]` admits, in
    /// requested-time order.
    ///
    /// Which timestamp the window bounds depends on the timeline layout — see
    /// [`TimelineSelector::select`].
    pub(crate) fn get_completed_commits_in_range(
        &self,
        start_timestamp: Option<&str>,
        end_timestamp: Option<&str>,
    ) -> Result<Vec<Instant>> {
        let selector = TimelineSelector::completed_actions_in_completion_time_range(
            DEFAULT_LOADING_ACTIONS,
            self.hudi_configs.clone(),
            start_timestamp,
            end_timestamp,
        )?;
        selector.select(self)
    }

    /// This timeline as it stood at `completion_time`: a commit that completed
    /// after it no longer counts as completed, even if it was requested before.
    ///
    /// On layout v1, which records no completion times, `completion_time`
    /// bounds requested times instead, as in
    /// [`Self::get_completed_commits_in_range`].
    ///
    /// Only the completed commits are truncated, which is what planning file
    /// slices reads. The pending instants and the listing are the handle's, so
    /// the log-block gate and the metadata table's valid instants must keep
    /// reading the untruncated timeline.
    pub(crate) fn as_of_completion_time(&self, completion_time: &str) -> Result<Self> {
        Ok(self.with_completed_commits(
            self.get_completed_commits_in_range(None, Some(completion_time))?,
        ))
    }

    /// This timeline with only `completed_commits`, a subset of its own, counted
    /// as completed; see [`Self::as_of_completion_time`] for what stays the
    /// handle's.
    pub(crate) fn with_completed_commits(&self, completed_commits: Vec<Instant>) -> Self {
        Self {
            hudi_configs: self.hudi_configs.clone(),
            storage: self.storage.clone(),
            active_loader: self.active_loader.clone(),
            archived_loader: self.archived_loader.clone(),
            completed_commits,
            earliest_active_instant: self.earliest_active_instant.clone(),
            earliest_active_non_build: self.earliest_active_non_build.clone(),
            pending_instants: self.pending_instants.clone(),
            pending_compactions: self.pending_compactions.clone(),
            completed_compactions: self.completed_compactions.clone(),
            log_placement_cache: self.log_placement_cache.clone(),
            listed: self.listed.clone(),
        }
    }

    /// The requested time of the earliest commit this timeline holds completed
    /// that `narrowed`, a timeline derived from it, does not.
    pub(crate) fn earliest_commit_left_out_of(&self, narrowed: &Self) -> Option<&str> {
        let kept: HashSet<&str> = narrowed
            .completed_commits
            .iter()
            .map(|commit| commit.requested_time.as_str())
            .collect();
        self.completed_commits
            .iter()
            .map(|commit| commit.requested_time.as_str())
            .filter(|timestamp| !kept.contains(timestamp))
            .min()
    }

    pub(crate) async fn get_file_groups_between(
        &self,
        start_timestamp: Option<&str>,
        end_timestamp: Option<&str>,
        estimator: Option<&FileStatsEstimator>,
    ) -> Result<HashSet<FileGroup>> {
        use crate::file_group::builder::{
            FileGroupMerger, file_groups_from_commit_metadata_with_estimator,
            replaced_file_groups_from_replace_commit,
        };

        // Requested-time bounds by this point: an incremental window is
        // translated once, in `Table::resolve_incremental_window`, which resolves
        // the user's (possibly completion-time) window into the instant times it
        // admits and re-expresses the bounds over those commits' requested times.
        // Interpreting them as completion times again here would translate twice
        // and select nothing.
        let selector = TimelineSelector::completed_actions_in_range(
            DEFAULT_LOADING_ACTIONS,
            self.hudi_configs.clone(),
            start_timestamp,
            end_timestamp,
        )?;
        let commits = selector.select(self)?;
        if commits.is_empty() {
            return Ok(HashSet::new());
        }

        // Build completion time view from selected commits only.
        let completion_time_view = TimelineView::new(
            commits.last().unwrap().requested_time.clone(),
            Some(commits.first().unwrap().requested_time.clone()),
            &commits,
            HashSet::new(),
            &self.hudi_configs,
        );

        let mut file_groups: HashSet<FileGroup> = HashSet::new();
        let mut replaced_file_groups: HashSet<FileGroup> = HashSet::new();

        for commit in commits {
            let commit_metadata = self.get_instant_metadata(&commit).await?;
            let contribution = file_groups_from_commit_metadata_with_estimator(
                &commit_metadata,
                &completion_time_view,
                estimator,
            )?;
            file_groups.merge(contribution.file_groups)?;

            // A delta commit that only appends names no base file, so it
            // contributes no slice — but the file group it touched still
            // changed in the range, and the caller reads it as of the range's
            // end. Carry the identity alone.
            for unattached in contribution.unattached_log_files {
                let touched = FileGroup::new(unattached.file_id, unattached.partition);
                if !file_groups.contains(&touched) {
                    file_groups.insert(touched);
                }
            }

            if commit.is_replacecommit() {
                replaced_file_groups
                    .extend(replaced_file_groups_from_replace_commit(&commit_metadata)?);
            }
        }

        Ok(file_groups
            .difference(&replaced_file_groups)
            .cloned()
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::fs::canonicalize;
    use std::path::Path;
    use std::str::FromStr;
    use std::sync::Arc;

    use url::Url;

    use hudi_test::{SampleTable, assert_arrow_field_names_eq, assert_avro_field_names_eq};

    use crate::config::table::HudiTableConfig;
    use crate::metadata::meta_field::MetaField;
    use crate::timeline::instant::{Action, State};
    #[tokio::test]
    async fn test_timeline_v8_nonpartitioned() {
        let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
        let timeline = create_test_timeline(base_url).await;
        assert_eq!(timeline.completed_commits.len(), 2);
        assert!(timeline.active_loader.is_layout_two_active());
        // Archived loader should be None when TimelineArchivedReadEnabled is false (default)
        assert!(timeline.archived_loader.is_none());
    }

    #[tokio::test]
    async fn test_timeline_v8_with_archived_enabled() {
        let timeline =
            create_test_timeline_with_archived_reads(SampleTable::V8Nonpartitioned.url_to_cow())
                .await;

        // When TimelineArchivedReadEnabled is true, archived loader should be created
        assert!(timeline.active_loader.is_layout_two_active());
        assert!(
            timeline
                .archived_loader
                .as_ref()
                .map(|l| l.is_layout_two_archived())
                .unwrap_or(false)
        );
    }

    /// An empty `hoodie.archivelog.folder` puts Java's archive logs in `.hoodie`
    /// itself, next to the active timeline's instant files.
    #[tokio::test]
    async fn test_v6_archive_folder_at_meta_folder_returns_active_commits_once() {
        let path = SampleTable::V6Nonpartitioned.path_to_cow_fresh();
        let props_path = Path::new(&path).join(".hoodie/hoodie.properties");
        let props = std::fs::read_to_string(&props_path).unwrap();
        assert!(props.contains("hoodie.archivelog.folder=archived\n"));
        std::fs::write(
            &props_path,
            props.replace(
                "hoodie.archivelog.folder=archived\n",
                "hoodie.archivelog.folder=\n",
            ),
        )
        .unwrap();

        let timeline =
            create_test_timeline_with_archived_reads(Url::from_file_path(&path).unwrap()).await;
        let selector = TimelineSelector::completed_commits_in_range(
            timeline.hudi_configs.clone(),
            Some("20240101000000000"),
            Some("20250101000000000"),
        )
        .unwrap();
        let instants = timeline.load_instants(&selector, false).await.unwrap();
        let times: Vec<&str> = instants.iter().map(|i| i.requested_time.as_str()).collect();
        assert_eq!(times, vec!["20240418173550988", "20240418173551906"]);
    }

    async fn create_test_timeline_with_archived_reads(base_url: Url) -> Timeline {
        use crate::config::internal::HudiInternalConfig::TimelineArchivedReadEnabled;

        let mut options_map = HashMap::new();
        options_map.insert(
            HudiTableConfig::BasePath.as_ref().to_string(),
            base_url.to_string(),
        );
        options_map.insert(
            TimelineArchivedReadEnabled.as_ref().to_string(),
            "true".to_string(),
        );

        let storage = Storage::new(
            Arc::new(HashMap::new()),
            Arc::new(HudiConfigs::new(options_map.clone())),
        )
        .unwrap();

        let table_properties = crate::config::properties::parse_properties(
            &storage
                .get_file_data(".hoodie/hoodie.properties")
                .await
                .unwrap(),
        )
        .unwrap();
        options_map.extend(table_properties);
        let hudi_configs = Arc::new(HudiConfigs::new(options_map));

        TimelineBuilder::new(hudi_configs, storage)
            .build()
            .await
            .unwrap()
    }

    async fn create_test_timeline(base_url: Url) -> Timeline {
        let storage = Storage::new(
            Arc::new(HashMap::new()),
            Arc::new(HudiConfigs::new([(
                HudiTableConfig::BasePath,
                base_url.to_string(),
            )])),
        )
        .unwrap();

        let hudi_configs = HudiConfigs::new([(HudiTableConfig::BasePath, base_url.to_string())]);
        let table_properties = crate::config::properties::parse_properties(
            &storage
                .get_file_data(".hoodie/hoodie.properties")
                .await
                .unwrap(),
        )
        .unwrap();
        let mut hudi_configs_map = hudi_configs.as_options();
        hudi_configs_map.extend(table_properties);
        let hudi_configs = Arc::new(HudiConfigs::new(hudi_configs_map));

        let mut timeline = TimelineBuilder::new(hudi_configs, storage)
            .build()
            .await
            .unwrap();

        let selector = TimelineSelector::completed_actions_in_range(
            DEFAULT_LOADING_ACTIONS,
            timeline.hudi_configs.clone(),
            None,
            None,
        )
        .unwrap();
        timeline.completed_commits = timeline.load_instants(&selector, false).await.unwrap();
        timeline
    }

    /// Only timeline layout 2 records completion times, so only its views
    /// read archived ones.
    #[tokio::test]
    async fn test_create_view_as_of_places_archived_log_files_only_on_layout_two() {
        for (table, layout_two) in [
            (SampleTable::V6Nonpartitioned, false),
            (SampleTable::V8Nonpartitioned, true),
        ] {
            let timeline = create_test_timeline(table.url_to_cow()).await;
            let latest = timeline.get_latest_commit_time().unwrap();
            let view = timeline.create_view_as_of(&latest).await.unwrap();
            assert_eq!(view.places_archived_log_files(), layout_two, "{table:?}");
        }
    }

    /// A reload keeps only the compaction plans of compactions still on the
    /// active timeline.
    #[tokio::test]
    async fn test_reload_drops_plans_of_archived_compactions() {
        use crate::config::table::TableTypeValue;
        use crate::table::{ReadOptions, Table};
        use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema as ArrowSchema};

        let batch = |id: &str, v: i64| {
            let schema = Arc::new(ArrowSchema::new(vec![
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
        };
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_metadata_table_enabled(false)
            .with_option("hoodie.keep.min.commits", "3")
            .with_option("hoodie.keep.max.commits", "4")
            .create()
            .await
            .unwrap();
        table.append([batch("a", 1)]).await.unwrap();
        table.upsert([batch("a", 2)]).await.unwrap();
        let compaction = table.compact().await.unwrap().requested_time.unwrap();
        for v in 3..5 {
            table.upsert([batch("a", v)]).await.unwrap();
        }
        // The first upsert is archived below the compaction, whose plan the
        // read needs.
        table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(
            table.timeline.log_placement_cache.plan_instants(),
            vec![compaction.clone()]
        );

        for v in 5..7 {
            table.upsert([batch("a", v)]).await.unwrap();
        }
        table.timeline.reload_completed_commits().await.unwrap();
        assert!(!table.timeline.completed_compactions.contains(&compaction));
        assert!(
            table
                .timeline
                .log_placement_cache
                .plan_instants()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn timeline_read_latest_schema() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let timeline = create_test_timeline(base_url).await;
        let table_schema = timeline.get_latest_schema().await.unwrap();
        // get_latest_schema returns data schema without meta fields
        assert_eq!(table_schema.fields.len(), 16)
    }

    #[tokio::test]
    async fn timeline_read_latest_schema_from_empty_table() {
        let base_url = SampleTable::V6Empty.url_to_cow();
        let timeline = create_test_timeline(base_url).await;
        let table_schema = timeline.get_latest_schema().await;
        assert!(table_schema.is_err());
        assert!(matches!(
            table_schema.unwrap_err(),
            CoreError::TimelineNoCommit
        ))
    }

    #[tokio::test]
    async fn init_commits_timeline() {
        let base_url = Url::from_file_path(
            canonicalize(Path::new("tests/data/timeline/commits_stub")).unwrap(),
        )
        .unwrap();
        let timeline = create_test_timeline(base_url).await;
        assert_eq!(
            timeline.completed_commits,
            vec![
                Instant::try_from_file_name_and_timezone("20240402123035233.commit", "local")
                    .unwrap(),
                Instant::try_from_file_name_and_timezone("20240402144910683.commit", "local")
                    .unwrap(),
            ]
        )
    }

    /// Only the listing's latest commit is cached: a timeline narrowed below
    /// it while sharing the listing reads its own latest commit uncached and
    /// leaves the cache to the listing's.
    #[tokio::test]
    async fn only_the_listings_latest_commit_metadata_is_cached() -> Result<()> {
        let table = crate::table::Table::new(&SampleTable::V9TxnsSimpleMeta.path_to_cow()).await?;
        let timeline = &table.timeline;
        let commits = &timeline.completed_commits;
        assert!(commits.len() > 1);
        let previous = &commits[commits.len() - 2];
        let narrowed =
            timeline.as_of_completion_time(previous.completion_time.as_deref().unwrap())?;
        assert_eq!(narrowed.completed_commits.last(), Some(previous));

        let expected = timeline
            .active_loader
            .load_instant_metadata(previous)
            .await?;
        assert_eq!(*narrowed.get_latest_commit_metadata().await?, expected);
        narrowed.get_latest_schema().await?;
        assert!(!timeline.listed.latest_commit_metadata.initialized());
        assert!(!timeline.listed.latest_data_schema.initialized());

        let latest = timeline.get_latest_commit_metadata().await?;
        assert_ne!(*latest, expected);
        assert!(Arc::ptr_eq(
            &latest,
            &timeline.get_latest_commit_metadata().await?
        ));
        assert!(Arc::ptr_eq(
            &latest,
            &narrowed
                .get_instant_metadata(commits.last().unwrap())
                .await?
        ));
        Ok(())
    }

    #[tokio::test]
    async fn get_commit_metadata_returns_error() {
        let base_url = Url::from_file_path(
            canonicalize(Path::new(
                "tests/data/timeline/commits_with_invalid_content",
            ))
            .unwrap(),
        )
        .unwrap();
        let timeline = create_test_timeline(base_url).await;
        let instant = Instant::from_str("20240402123035233.commit").unwrap();

        // Test error when reading empty commit metadata file
        let result = timeline.get_instant_metadata(&instant).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, CoreError::Timeline(_)));
        // Error message changed to be more specific about JSON parsing
        assert!(
            err.to_string()
                .contains("Failed to parse JSON commit metadata")
                || err.to_string().contains("EOF while parsing")
        );

        let instant = Instant::from_str("20240402144910683.commit").unwrap();

        // Test error when reading a commit metadata file with invalid JSON
        let result = timeline.get_instant_metadata(&instant).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, CoreError::Timeline(_)));
        // Error message changed to be more specific about JSON parsing
        assert!(
            err.to_string()
                .contains("Failed to parse JSON commit metadata")
                || err.to_string().contains("expected value")
        );
    }

    #[tokio::test]
    async fn timeline_get_schema_returns_error_for_no_schema_and_write_stats() {
        let base_url = Url::from_file_path(
            canonicalize(Path::new(
                "tests/data/timeline/commits_with_no_schema_and_write_stats",
            ))
            .unwrap(),
        )
        .unwrap();
        let timeline = create_test_timeline(base_url).await;

        // Check Arrow schema
        let arrow_schema = timeline.get_latest_schema().await;
        assert!(arrow_schema.is_err());
        assert!(
            matches!(arrow_schema.unwrap_err(), CoreError::CommitMetadata(_)),
            "Getting Arrow schema includes base file lookup, therefore expect CommitMetadata error when write stats are missing"
        );

        // Check Avro schema
        let avro_schema = timeline.get_latest_avro_schema().await;
        assert!(avro_schema.is_err());
        assert!(
            matches!(avro_schema.unwrap_err(), CoreError::SchemaNotFound(_)),
            "Getting Avro schema does not include base file lookup, therefore expect SchemaNotFound error when `extraMetadata.schema` is missing"
        );
    }

    #[tokio::test]
    async fn timeline_get_schema_from_commit_metadata() {
        let base_url = Url::from_file_path(
            canonicalize(Path::new(
                "tests/data/timeline/commits_with_valid_schema_in_commit_metadata",
            ))
            .unwrap(),
        )
        .unwrap();
        let timeline = create_test_timeline(base_url).await;

        // Check Arrow schema — get_latest_schema returns data schema without meta fields
        let arrow_schema = timeline.get_latest_schema().await;
        assert!(arrow_schema.is_ok());
        let arrow_schema = arrow_schema.unwrap();
        assert_arrow_field_names_eq!(
            arrow_schema,
            vec!["ts", "uuid", "rider", "driver", "fare", "city"]
        );

        // Check Avro schema
        let avro_schema = timeline.get_latest_avro_schema().await;
        assert!(avro_schema.is_ok());
        let avro_schema = avro_schema.unwrap();
        assert_avro_field_names_eq!(
            &avro_schema,
            ["ts", "uuid", "rider", "driver", "fare", "city"]
        );
    }

    #[tokio::test]
    async fn timeline_get_schema_from_empty_commit_metadata() {
        let base_url = Url::from_file_path(
            canonicalize(Path::new(
                "tests/data/timeline/commits_with_empty_commit_metadata",
            ))
            .unwrap(),
        )
        .unwrap();
        let timeline = create_test_timeline(base_url).await;

        // Check Arrow schema
        let result = timeline.get_latest_schema().await;
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), CoreError::CommitMetadata(_)));

        // Check Avro schema
        let result = timeline.get_latest_avro_schema().await;
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), CoreError::CommitMetadata(_)));
    }

    #[tokio::test]
    async fn timeline_get_schema_from_base_file() {
        let timeline_base_urls = [
            "tests/data/timeline/commits_load_schema_from_base_file_cow",
            "tests/data/timeline/commits_load_schema_from_base_file_mor",
        ];
        for base_url in timeline_base_urls {
            let base_url = Url::from_file_path(canonicalize(Path::new(base_url)).unwrap()).unwrap();
            let timeline = create_test_timeline(base_url).await;

            let arrow_schema = timeline.get_latest_schema().await;
            assert!(arrow_schema.is_ok());
            let arrow_schema = arrow_schema.unwrap();
            assert_arrow_field_names_eq!(
                arrow_schema,
                [
                    MetaField::field_names(),
                    vec!["ts", "uuid", "rider", "driver", "fare", "city"]
                ]
                .concat()
            );
        }
    }

    #[tokio::test]
    async fn test_get_completed_commits() {
        let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
        let timeline = create_test_timeline(base_url).await;

        let commits = timeline.get_completed_commits(false).await.unwrap();
        assert!(!commits.is_empty());
        // All should be commits in completed state
        for instant in &commits {
            assert_eq!(instant.action, Action::Commit);
            assert_eq!(instant.state, State::Completed);
        }
    }

    #[tokio::test]
    async fn test_get_completed_deltacommits() {
        let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
        let timeline = create_test_timeline(base_url).await;

        let deltacommits = timeline.get_completed_deltacommits(false).await.unwrap();
        // All should be deltacommits (or empty if none exist)
        for instant in &deltacommits {
            assert_eq!(instant.action, Action::DeltaCommit);
            assert_eq!(instant.state, State::Completed);
        }
    }

    #[tokio::test]
    async fn test_get_completed_replacecommits() {
        let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
        let timeline = create_test_timeline(base_url).await;

        let replacecommits = timeline.get_completed_replacecommits(false).await.unwrap();
        // All should be replacecommits (or empty if none exist)
        for instant in &replacecommits {
            assert!(instant.action.is_replacecommit());
            assert_eq!(instant.state, State::Completed);
        }
    }

    #[tokio::test]
    async fn test_get_completed_replacecommits_v9_overwrite() {
        let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
        let timeline = create_test_timeline(base_url).await;

        let commits = timeline.get_completed_commits(false).await.unwrap();
        assert_eq!(commits.len(), 2);
        for instant in &commits {
            assert_eq!(instant.action, Action::Commit);
            assert_eq!(instant.state, State::Completed);
        }

        let replacecommits = timeline.get_completed_replacecommits(false).await.unwrap();
        assert_eq!(replacecommits.len(), 1);
        for instant in &replacecommits {
            assert_eq!(instant.action, Action::ReplaceCommit);
            assert_eq!(instant.state, State::Completed);
        }
    }

    #[tokio::test]
    async fn test_get_completed_clustering_commits_v9() {
        let base_url = SampleTable::V9TxnsSimpleNometa.url_to_mor_avro();
        let timeline = create_test_timeline(base_url).await;
        let clustering = timeline
            .get_completed_clustering_commits(false)
            .await
            .unwrap();
        let timestamps: Vec<_> = clustering
            .iter()
            .map(|i| i.requested_time.as_str())
            .collect();
        assert_eq!(timestamps, ["20260307135840454"]);

        // An insert-overwrite replacecommit is not a clustering.
        let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
        let timeline = create_test_timeline(base_url).await;
        assert_eq!(
            timeline
                .get_completed_replacecommits(false)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            timeline
                .get_completed_clustering_commits(false)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn test_get_completed_deltacommits_v9_nonpartitioned_rollback() {
        let base_url = SampleTable::V9NonpartitionedRollback.url_to_mor_avro();
        let timeline = create_test_timeline(base_url).await;

        let commits = timeline.get_completed_commits(false).await.unwrap();
        assert!(
            commits.is_empty(),
            "Rollback MOR fixture should not contain completed commit instants"
        );

        let deltacommits = timeline.get_completed_deltacommits(false).await.unwrap();
        assert_eq!(deltacommits.len(), 2);
        for instant in &deltacommits {
            assert_eq!(instant.action, Action::DeltaCommit);
            assert_eq!(instant.state, State::Completed);
        }
    }

    #[tokio::test]
    async fn test_get_commits_descending_order() {
        let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
        let timeline = create_test_timeline(base_url).await;

        let commits_asc = timeline.get_completed_commits(false).await.unwrap();
        let commits_desc = timeline.get_completed_commits(true).await.unwrap();

        assert_eq!(commits_asc.len(), commits_desc.len());
        if !commits_asc.is_empty() {
            // Verify descending order is reverse of ascending
            assert_eq!(commits_asc.first(), commits_desc.last());
            assert_eq!(commits_asc.last(), commits_desc.first());
        }
    }

    #[tokio::test]
    async fn test_get_instant_metadata_in_json() {
        let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
        let timeline = create_test_timeline(base_url).await;

        let commits = timeline.get_completed_commits(false).await.unwrap();
        if let Some(instant) = commits.first() {
            let json = timeline
                .get_instant_metadata_in_json(instant)
                .await
                .unwrap();
            // Should be valid JSON
            assert!(serde_json::from_str::<serde_json::Value>(&json).is_ok());
        }
    }

    #[tokio::test]
    async fn test_get_latest_commit_time() {
        let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
        let timeline = create_test_timeline(base_url).await;

        let timestamp = timeline.get_latest_commit_time().unwrap();
        assert!(!timestamp.is_empty());
        // Should be in timeline timestamp format
        assert!(timestamp.len() >= 14);
    }

    #[tokio::test]
    async fn test_get_latest_commit_time_as_option() {
        let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
        let timeline = create_test_timeline(base_url).await;

        let timestamp = timeline.get_latest_commit_time_as_option();
        assert!(timestamp.is_some());
        assert!(!timestamp.unwrap().is_empty());
    }

    #[tokio::test]
    #[expect(deprecated)]
    async fn test_get_latest_commit_timestamp_deprecated_alias_returns_latest_commit_time() {
        let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
        let timeline = create_test_timeline(base_url).await;

        assert_eq!(
            timeline.get_latest_commit_timestamp().unwrap(),
            timeline.get_latest_commit_time().unwrap()
        );
    }

    /// On layout v2 a commit requested before the bound but completed after it
    /// is dropped; layout v1 records no completion times and keeps every commit
    /// requested by the bound.
    #[tokio::test]
    async fn test_as_of_completion_time_drops_commits_completed_after_it() {
        for (base_url, file_names, kept) in [
            (
                SampleTable::V8Nonpartitioned.url_to_cow(),
                [
                    "20240101000001000_20240101000002000.commit",
                    "20240101000003000_20240101000009000.commit",
                    "20240101000004000_20240101000005000.commit",
                ],
                vec!["20240101000001000", "20240101000004000"],
            ),
            (
                SampleTable::V6Nonpartitioned.url_to_cow(),
                [
                    "20240101000001000.commit",
                    "20240101000003000.commit",
                    "20240101000006000.commit",
                ],
                vec!["20240101000001000", "20240101000003000"],
            ),
        ] {
            let mut timeline = create_test_timeline(base_url).await;
            timeline.completed_commits = file_names
                .iter()
                .map(|name| Instant::try_from_file_name_and_timezone(name, "local").unwrap())
                .collect();

            let as_of = timeline.as_of_completion_time("20240101000005000").unwrap();
            let requested: Vec<&str> = as_of
                .completed_commits
                .iter()
                .map(|instant| instant.requested_time.as_str())
                .collect();
            assert_eq!(requested, kept);
        }
    }

    /// The latest completion time is the maximum over completion times, not the completion
    /// time of the latest-requested commit; layout v1 falls back to the requested time.
    #[tokio::test]
    async fn test_get_latest_completion_time_takes_max_completion() {
        for (base_url, file_names, expected) in [
            (
                SampleTable::V8Nonpartitioned.url_to_cow(),
                [
                    "20240101000001000_20240101000002000.commit",
                    "20240101000003000_20240101000009000.commit",
                    "20240101000004000_20240101000005000.commit",
                ],
                "20240101000009000",
            ),
            (
                SampleTable::V6Nonpartitioned.url_to_cow(),
                [
                    "20240101000001000.commit",
                    "20240101000003000.commit",
                    "20240101000006000.commit",
                ],
                "20240101000006000",
            ),
        ] {
            let mut timeline = create_test_timeline(base_url).await;
            timeline.completed_commits = file_names
                .iter()
                .map(|name| Instant::try_from_file_name_and_timezone(name, "local").unwrap())
                .collect();
            assert_eq!(timeline.get_latest_completion_time().unwrap(), expected);

            timeline.completed_commits.clear();
            assert!(matches!(
                timeline.get_latest_completion_time(),
                Err(CoreError::TimelineNoCommit)
            ));
        }
    }

    /// Regression test: a completed instant is not also reported as pending.
    ///
    /// The active timeline lists an instant once per state file it has, so a
    /// completed one appears as requested and inflight too. Reading pending
    /// straight off the non-completed rows therefore marks every committed
    /// instant inflight, and the log-scan gate — which admits only
    /// `committed && !inflight` — then rejects the whole timeline and returns
    /// base-file-only data. That is silent: no error, just missing log deltas.
    #[tokio::test]
    async fn test_completion_gate_inputs_do_not_report_completed_instants_as_pending() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
        let hudi_configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath,
            base_url.to_string(),
        )]));
        let storage = Storage::new(Arc::new(HashMap::new()), hudi_configs.clone()).unwrap();
        let timeline = Timeline::new_from_storage(hudi_configs, storage, None)
            .await
            .unwrap();

        let inputs = timeline.completion_gate_inputs();
        assert!(
            !inputs.completed_instants.is_empty(),
            "the fixture has completed commits"
        );
        let both: Vec<&String> = inputs
            .inflight_instants
            .iter()
            .filter(|t| inputs.completed_instants.contains(*t))
            .collect();
        assert!(
            both.is_empty(),
            "an instant cannot be both completed and pending, got {both:?}"
        );
    }

    /// Pending compactions are tracked on their own, and stay out of the
    /// pending instants and the archival boundary the log-block gate reads.
    #[tokio::test]
    async fn test_pending_compactions_are_kept_apart_from_the_gate_inputs() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
        let mut timeline = create_test_timeline(base_url).await;
        let instant = |timestamp: &str, action: Action, state: State| Instant {
            requested_time: timestamp.to_string(),
            completion_time: None,
            action,
            state,
            epoch_millis: 0,
        };
        timeline.set_active_instants(vec![
            instant("20240101000000000", Action::Compaction, State::Requested),
            instant("20240102000000000", Action::DeltaCommit, State::Requested),
            instant("20240102000000000", Action::DeltaCommit, State::Completed),
            // An executing compaction is still pending.
            instant("20240104000000000", Action::Compaction, State::Requested),
            instant("20240104000000000", Action::Compaction, State::Inflight),
            // A completed compaction keeps its requested and inflight files.
            instant("20240103000000000", Action::Compaction, State::Requested),
            instant("20240103000000000", Action::Compaction, State::Inflight),
            instant("20240103000000000", Action::Commit, State::Completed),
        ]);

        assert_eq!(
            timeline.pending_compactions,
            HashSet::from([
                "20240101000000000".to_string(),
                "20240104000000000".to_string()
            ])
        );
        assert!(timeline.pending_instants.is_empty());
        assert_eq!(
            timeline.earliest_active_instant.as_deref(),
            Some("20240102000000000")
        );
        let completed: Vec<&str> = timeline
            .completed_commits
            .iter()
            .map(|i| i.requested_time.as_str())
            .collect();
        assert_eq!(completed, vec!["20240102000000000", "20240103000000000"]);
    }

    /// The instants Java's active timeline lists for a table-services
    /// fixture, as `(instant time, action, state)`.
    fn java_active_instants(table: &SampleTable) -> Vec<(String, String, String)> {
        let dir = table.gold_timeline_dir(hudi_test::TableFormat::MorAvro);
        std::fs::read_to_string(Path::new(&dir).join("instants.tsv"))
            .unwrap()
            .lines()
            .map(|line| {
                let fields: Vec<&str> = line.split('\t').collect();
                (
                    fields[0].to_string(),
                    fields[1].to_string(),
                    fields[2].to_string(),
                )
            })
            .collect()
    }

    /// `value` without its null object fields and write-stat `runtimeStats`,
    /// at every depth.
    fn comparable_to_java(value: Value) -> Value {
        match value {
            Value::Object(fields) => Value::Object(
                fields
                    .into_iter()
                    .filter(|(name, value)| !value.is_null() && name != "runtimeStats")
                    .map(|(name, value)| (name, comparable_to_java(value)))
                    .collect(),
            ),
            Value::Array(items) => {
                Value::Array(items.into_iter().map(comparable_to_java).collect())
            }
            value => value,
        }
    }

    fn as_rows(instants: &[Instant]) -> Vec<(String, String, String)> {
        instants
            .iter()
            .map(|instant| {
                let state = match instant.state {
                    State::Completed => "completed",
                    ref state => state.as_ref(),
                };
                (
                    instant.requested_time.clone(),
                    instant.action.as_ref().to_string(),
                    state.to_string(),
                )
            })
            .collect()
    }

    /// Every instant, once, in the latest state it reached: the listing Java's
    /// active timeline gives, in its order, on timeline layouts 1 and 2,
    /// savepoints included. The fixtures hold completed compactions and
    /// clusterings whose requested files carry another action than their
    /// completed one.
    #[tokio::test]
    async fn test_get_instants_lists_what_java_lists() {
        for table in [SampleTable::V6TableServices, SampleTable::V9TableServices] {
            let timeline = create_test_timeline(table.url(hudi_test::TableFormat::MorAvro)).await;
            let expected = java_active_instants(&table);
            assert!(
                expected.iter().any(|(_, action, _)| action == "savepoint"),
                "{table:?}: no savepoint to list"
            );
            let ascending = timeline.get_instants(&[], &[], false).await.unwrap();
            // Java's order, savepoints after the commit whose time they share.
            assert_eq!(as_rows(&ascending), expected, "{table:?}");
            let descending = timeline.get_instants(&[], &[], true).await.unwrap();
            assert!(descending.iter().rev().eq(ascending.iter()), "{table:?}");
        }
    }

    /// A log compaction completes as a delta commit, which no fixture writes;
    /// the files of one instant also arrive in descending order when listed so.
    #[test]
    fn test_latest_state_of_each_folds_log_compaction_into_its_delta_commit() {
        let instant = |requested_time: &str, action: Action, state: State| Instant {
            requested_time: requested_time.to_string(),
            completion_time: None,
            action,
            state,
            epoch_millis: 0,
        };
        let latest = latest_state_of_each(vec![
            instant("20240102000000000", Action::LogCompaction, State::Inflight),
            instant("20240102000000000", Action::LogCompaction, State::Requested),
            instant("20240101000000000", Action::DeltaCommit, State::Completed),
            instant("20240101000000000", Action::LogCompaction, State::Inflight),
            instant("20240101000000000", Action::LogCompaction, State::Requested),
        ]);
        assert_eq!(
            latest,
            vec![
                instant("20240102000000000", Action::LogCompaction, State::Inflight),
                instant("20240101000000000", Action::DeltaCommit, State::Completed),
            ]
        );
    }

    /// Instants that share a requested time are ordered by comparable action
    /// before state, as Java orders them: an inflight savepoint follows the
    /// completed delta commit it saves, and a pending compaction compares as a
    /// commit, before a delta commit.
    #[test]
    fn test_java_instant_order_compares_action_before_state() {
        let instant = |requested_time: &str, action: Action, state: State| Instant {
            requested_time: requested_time.to_string(),
            completion_time: None,
            action,
            state,
            epoch_millis: 0,
        };
        let mut instants = vec![
            instant("20240102000000000", Action::Clean, State::Requested),
            instant("20240101000000000", Action::Savepoint, State::Inflight),
            instant("20240101000000000", Action::DeltaCommit, State::Completed),
            instant("20240101000000000", Action::Compaction, State::Requested),
        ];
        instants.sort_by(java_instant_order);
        assert_eq!(
            instants,
            vec![
                instant("20240101000000000", Action::Compaction, State::Requested),
                instant("20240101000000000", Action::DeltaCommit, State::Completed),
                instant("20240101000000000", Action::Savepoint, State::Inflight),
                instant("20240102000000000", Action::Clean, State::Requested),
            ]
        );
    }

    /// The filters apply to an instant's latest state and the action it holds
    /// in it, so a completed compaction or clustering is not pending.
    #[tokio::test]
    async fn test_get_instants_filters_by_latest_state_and_action() {
        for (table, pending_clustering_action) in [
            (SampleTable::V6TableServices, Action::ReplaceCommit),
            (SampleTable::V9TableServices, Action::Clustering),
        ] {
            let timeline = create_test_timeline(table.url(hudi_test::TableFormat::MorAvro)).await;
            let java = java_active_instants(&table);
            let expect = |actions: &[Action], states: &[&str]| -> Vec<(String, String, String)> {
                java.iter()
                    .filter(|(_, action, state)| {
                        actions.iter().any(|a| a.as_ref() == action)
                            && states.contains(&state.as_str())
                    })
                    .cloned()
                    .collect()
            };
            let get = |actions: Vec<Action>, states: Vec<State>| {
                let timeline = &timeline;
                async move {
                    let mut rows = as_rows(
                        &timeline
                            .get_instants(&actions, &states, false)
                            .await
                            .unwrap(),
                    );
                    rows.sort();
                    rows
                }
            };

            let pending = [State::Requested, State::Inflight];
            let compactions = get(vec![Action::Compaction], vec![]).await;
            assert_eq!(compactions.len(), 1, "{table:?}: {compactions:?}");
            assert_eq!(
                compactions,
                expect(
                    &[Action::Compaction],
                    &["requested", "inflight", "completed"]
                )
            );
            let clusterings = get(vec![pending_clustering_action.clone()], pending.to_vec()).await;
            assert_eq!(clusterings.len(), 1, "{table:?}: {clusterings:?}");
            assert_eq!(
                clusterings,
                expect(&[pending_clustering_action], &["requested", "inflight"])
            );

            let services = [Action::Clean, Action::Rollback, Action::Restore];
            let completed = get(services.to_vec(), vec![State::Completed]).await;
            assert_eq!(completed.len(), 3, "{table:?}: {completed:?}");
            assert_eq!(completed, expect(&services, &["completed"]));
            assert!(
                get(services.to_vec(), pending.to_vec()).await.is_empty(),
                "{table:?}"
            );
        }
    }

    /// Each timeline file reads as Java reads it: an Avro record with every
    /// field it holds, a layout-1 commit as its stored JSON, and a requested or
    /// inflight file with no contents as an empty string. Commit metadata on
    /// layout 2 goes through a typed decoder that writes `null` for fields the
    /// file does not hold and does not read a write stat's `runtimeStats`, so
    /// both are dropped before the values are compared.
    #[tokio::test]
    async fn test_get_instant_metadata_in_json_reads_every_file_as_java_does() {
        for table in [SampleTable::V6TableServices, SampleTable::V9TableServices] {
            let format = hudi_test::TableFormat::MorAvro;
            let timeline = create_test_timeline(table.url(format)).await;
            let gold = Path::new(&table.gold_timeline_dir(format)).join("files.jsonl");
            let mut compared = HashMap::<String, usize>::new();
            for line in std::fs::read_to_string(gold).unwrap().lines() {
                let java: Value = serde_json::from_str(line).unwrap();
                let file = java["file"].as_str().unwrap();
                let body = java["body"].as_str().unwrap();
                let instant = Instant::from_str(file).unwrap();
                let json = timeline
                    .get_instant_metadata_in_json(&instant)
                    .await
                    .unwrap_or_else(|e| panic!("{table:?} {file}: {e}"));
                let kind = java["kind"].as_str().unwrap();
                match kind {
                    "empty" => assert_eq!(json, "", "{table:?} {file}"),
                    "text" => assert_eq!(json, body, "{table:?} {file}"),
                    _ => {
                        let actual: Value = serde_json::from_str(&json).unwrap();
                        let expected: Value = serde_json::from_str(body).unwrap();
                        assert_eq!(
                            comparable_to_java(actual),
                            comparable_to_java(expected),
                            "{table:?} {file}"
                        );
                    }
                }
                let action = instant.action.as_ref().to_string();
                *compared.entry(format!("{action}.{kind}")).or_default() += 1;
            }
            // Every table service and plan was among the files compared.
            for key in [
                "clean.avro",
                "rollback.avro",
                "restore.avro",
                "compaction.avro",
                "clean.empty",
                "deltacommit.empty",
                "savepoint.avro",
                "savepoint.empty",
            ] {
                assert!(compared.contains_key(key), "{table:?}: no {key} file");
            }
            let clustering_plan = if table.as_ref().starts_with("v6") {
                "replacecommit.avro"
            } else {
                "clustering.avro"
            };
            assert!(compared.contains_key(clustering_plan), "{table:?}");
        }
    }

    /// Java's reading of each timeline file of a table-services fixture, as
    /// `file name -> (kind, body)`.
    fn java_timeline_files(table: &SampleTable) -> HashMap<String, (String, String)> {
        let dir = table.gold_timeline_dir(hudi_test::TableFormat::MorAvro);
        std::fs::read_to_string(Path::new(&dir).join("files.jsonl"))
            .unwrap()
            .lines()
            .map(|line| {
                let java: Value = serde_json::from_str(line).unwrap();
                let field = |name: &str| java[name].as_str().unwrap().to_string();
                (field("file"), (field("kind"), field("body")))
            })
            .collect()
    }

    /// Java's reading of each requested file that holds a plan (the Avro
    /// requested files of table services and replace commits), by instant
    /// time, with the file's name.
    fn java_plans_by_time(table: &SampleTable) -> HashMap<String, (String, Value)> {
        java_timeline_files(table)
            .into_iter()
            .filter(|(file, (kind, _))| file.ends_with(".requested") && kind == "avro")
            .map(|(file, (_, body))| {
                let time = file.split('.').next().unwrap().to_string();
                (time, (file, serde_json::from_str(&body).unwrap()))
            })
            .collect()
    }

    /// A fresh copy of a table-services fixture: its base path and its
    /// timeline directory.
    fn fresh_table_services_copy(
        table: &SampleTable,
    ) -> (hudi_test::FreshTable, std::path::PathBuf) {
        let base = table.path_fresh(hudi_test::TableFormat::MorAvro);
        let dir = if table.as_ref().starts_with("v6") {
            Path::new(&base).join(".hoodie")
        } else {
            Path::new(&base).join(".hoodie/timeline")
        };
        (base, dir)
    }

    /// Delete the completed file of each instant requested at one of `times`,
    /// which leaves it inflight, as a table service that has not finished.
    fn delete_completed_files(timeline_dir: &Path, times: &[&str]) {
        for entry in std::fs::read_dir(timeline_dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap().to_string();
            let time = name.split(['.', '_']).next().unwrap();
            let pending = name.ends_with(".requested") || name.ends_with(".inflight");
            if path.is_file() && times.contains(&time) && !pending {
                std::fs::remove_file(&path).unwrap();
            }
        }
    }

    /// The plan of a table service is read from its requested file in every
    /// state the instant is listed in, as Java's `CompactionUtils.getCompactionPlan`,
    /// `ClusteringUtils.getClusteringPlan`, `CleanerUtils.getCleanerPlan`,
    /// `RollbackUtils.getRollbackPlan` and `RestoreUtils.getRestorePlan` read
    /// it: requested, completed (a compaction as a commit and a clustering as
    /// a replace commit), and inflight, whose own file is empty, on a copy of
    /// the fixture whose completed files are deleted.
    #[tokio::test]
    async fn test_get_instant_plan_in_json_reads_the_requested_file_in_every_state() {
        for table in [SampleTable::V6TableServices, SampleTable::V9TableServices] {
            let plans = java_plans_by_time(&table);
            let times: Vec<&str> = plans.keys().map(String::as_str).collect();
            let (base, dir) = fresh_table_services_copy(&table);
            delete_completed_files(&dir, &times);
            // Neither fixture holds a log compaction, which keeps the same
            // plan schema as a compaction: an inflight one is made from the
            // pending compaction's requested file, as Java's reading of it.
            let mut plans = plans.clone();
            let (compaction_file, compaction_plan) = plans
                .values()
                .filter(|(file, _)| file.ends_with(".compaction.requested"))
                .max_by_key(|(file, _)| file.clone())
                .cloned()
                .unwrap();
            let log_compaction = "20261221170000300";
            std::fs::copy(
                dir.join(&compaction_file),
                dir.join(format!("{log_compaction}.logcompaction.requested")),
            )
            .unwrap();
            std::fs::write(
                dir.join(format!("{log_compaction}.logcompaction.inflight")),
                "",
            )
            .unwrap();
            plans.insert(
                log_compaction.to_string(),
                (compaction_file, compaction_plan),
            );
            let completed = create_test_timeline(table.url(hudi_test::TableFormat::MorAvro)).await;
            let inflight = create_test_timeline(Url::from_file_path(&base).unwrap()).await;
            let mut read = Vec::new();
            for timeline in [&completed, &inflight] {
                for instant in timeline.get_instants(&[], &[], false).await.unwrap() {
                    let Some((file, java)) = plans.get(&instant.requested_time) else {
                        continue;
                    };
                    let json = timeline
                        .get_instant_plan_in_json(&instant)
                        .await
                        .unwrap_or_else(|e| panic!("{table:?} {instant:?}: {e}"));
                    let actual: Value = serde_json::from_str(&json).unwrap();
                    assert_eq!(
                        comparable_to_java(actual),
                        comparable_to_java(java.clone()),
                        "{table:?} {instant:?} against Java's {file}"
                    );
                    let (_, action, state) = as_rows(std::slice::from_ref(&instant)).remove(0);
                    read.push(format!("{action}.{state}"));
                }
            }
            read.sort();
            read.dedup();
            let clustering = if table.as_ref().starts_with("v6") {
                "replacecommit"
            } else {
                "clustering"
            };
            let mut expected = vec![
                "clean.completed".to_string(),
                "clean.inflight".to_string(),
                "commit.completed".to_string(),
                "compaction.inflight".to_string(),
                "compaction.requested".to_string(),
                "logcompaction.inflight".to_string(),
                format!("{clustering}.inflight"),
                format!("{clustering}.requested"),
                "replacecommit.completed".to_string(),
                "restore.completed".to_string(),
                "restore.inflight".to_string(),
                "rollback.completed".to_string(),
                "rollback.inflight".to_string(),
            ];
            expected.sort();
            expected.dedup();
            assert_eq!(read, expected, "{table:?}");
        }
    }

    /// A delta commit that is not a log compaction, or a savepoint, has no
    /// plan to read.
    #[tokio::test]
    async fn test_get_instant_plan_in_json_refuses_an_instant_without_a_plan() {
        for table in [SampleTable::V6TableServices, SampleTable::V9TableServices] {
            let timeline = create_test_timeline(table.url(hudi_test::TableFormat::MorAvro)).await;
            let instants = timeline
                .get_instants(&[Action::DeltaCommit, Action::Savepoint], &[], false)
                .await
                .unwrap();
            assert!(instants.iter().any(|i| i.action == Action::Savepoint));
            for instant in instants {
                let result = timeline.get_instant_plan_in_json(&instant).await;
                assert!(result.is_err(), "{table:?} {instant:?}: {result:?}");
            }
        }
    }

    /// Asked for clustering, layout 1 lists each pending replace commit whose
    /// requested file plans a clustering, as Java's v1
    /// `filterPendingClusteringTimeline` does through
    /// `ClusteringUtils.isClusteringInstant`: by the requested file's
    /// operation type, so an inflight one is classified too, and an insert
    /// overwrite or an empty requested file is left out. The instant keeps its
    /// replace commit action. Layout 2 lists only clustering instants, as
    /// Java's v2 does, whatever a replace commit's requested file holds.
    #[tokio::test]
    async fn test_get_instants_lists_pending_clustering_as_java_does_on_both_layouts() {
        use crate::metadata::replace_commit::HoodieRequestedReplaceMetadata;

        let pending = [State::Requested, State::Inflight];
        for table in [SampleTable::V6TableServices, SampleTable::V9TableServices] {
            let layout_one = table.as_ref().starts_with("v6");
            let java = java_active_instants(&table);
            let files = java_timeline_files(&table);
            let java_operation = |time: &str| -> Option<String> {
                let (_, body) = files.get(&format!("{time}.replacecommit.requested"))?;
                let plan: Value = serde_json::from_str(body).ok()?;
                plan["operationType"].as_str().map(str::to_string)
            };
            let java_pending_clusterings: Vec<_> = java
                .iter()
                .filter(|(time, action, state)| {
                    state != "completed"
                        && (action == "clustering"
                            || (layout_one
                                && action == "replacecommit"
                                && java_operation(time).as_deref() == Some("CLUSTER")))
                })
                .cloned()
                .collect();
            assert_eq!(java_pending_clusterings.len(), 1, "{table:?}");

            let timeline = create_test_timeline(table.url(hudi_test::TableFormat::MorAvro)).await;
            let listed = timeline
                .get_instants(&[Action::Clustering], &[], false)
                .await
                .unwrap();
            assert_eq!(as_rows(&listed), java_pending_clusterings, "{table:?}");
            let completed = timeline
                .get_instants(&[Action::Clustering], &[State::Completed], false)
                .await
                .unwrap();
            assert!(completed.is_empty(), "{table:?}: {completed:?}");

            // The completed clustering goes back to inflight, and three
            // replace commits are requested after it: an insert overwrite, an
            // empty requested file, and one whose operation type is CLUSTER.
            let (completed_clustering, _, _) = java
                .iter()
                .find(|(_, action, state)| action == "replacecommit" && state == "completed")
                .unwrap();
            let (base, dir) = fresh_table_services_copy(&table);
            delete_completed_files(&dir, &[completed_clustering.as_str()]);
            let requested = |operation: &str| {
                HoodieRequestedReplaceMetadata::for_operation(operation)
                    .to_avro_bytes()
                    .unwrap()
            };
            let insert_overwrite = "20261221170000000";
            let empty = "20261221170000100";
            let cluster = "20261221170000200";
            for (time, bytes) in [
                (insert_overwrite, requested("INSERT_OVERWRITE")),
                (empty, Vec::new()),
                (cluster, requested("CLUSTER")),
            ] {
                std::fs::write(dir.join(format!("{time}.replacecommit.requested")), bytes).unwrap();
            }
            let timeline = create_test_timeline(Url::from_file_path(&base).unwrap()).await;
            let times = |instants: Vec<Instant>| -> Vec<(String, Action, State)> {
                instants
                    .into_iter()
                    .map(|i| (i.requested_time, i.action, i.state))
                    .collect()
            };
            let listed = times(
                timeline
                    .get_instants(&[Action::Clustering], &pending, false)
                    .await
                    .unwrap(),
            );
            let pending_clustering = java_pending_clusterings[0].0.clone();
            let expected = if layout_one {
                vec![
                    (
                        completed_clustering.clone(),
                        Action::ReplaceCommit,
                        State::Inflight,
                    ),
                    (pending_clustering, Action::ReplaceCommit, State::Requested),
                    (cluster.to_string(), Action::ReplaceCommit, State::Requested),
                ]
            } else {
                vec![
                    (
                        completed_clustering.clone(),
                        Action::Clustering,
                        State::Inflight,
                    ),
                    (pending_clustering, Action::Clustering, State::Requested),
                ]
            };
            assert_eq!(listed, expected, "{table:?}");
            let descending = times(
                timeline
                    .get_instants(&[Action::Clustering], &pending, true)
                    .await
                    .unwrap(),
            );
            assert!(descending.iter().rev().eq(listed.iter()), "{table:?}");

            // Replace commits are listed under their own action as before, and
            // asking for both actions lists each instant once, in time order.
            let replace_commits = times(
                timeline
                    .get_instants(&[Action::ReplaceCommit], &pending, false)
                    .await
                    .unwrap(),
            );
            let synthetic = [insert_overwrite, empty, cluster]
                .map(|time| (time.to_string(), Action::ReplaceCommit, State::Requested));
            let expected = if layout_one {
                let mut expected = expected.clone();
                expected.truncate(2);
                expected.extend(synthetic.clone());
                expected
            } else {
                synthetic.to_vec()
            };
            assert_eq!(replace_commits, expected, "{table:?}");
            let both = times(
                timeline
                    .get_instants(
                        &[Action::Clustering, Action::ReplaceCommit],
                        &pending,
                        false,
                    )
                    .await
                    .unwrap(),
            );
            let expected_both = if layout_one {
                expected
            } else {
                listed.iter().cloned().chain(expected).collect()
            };
            assert_eq!(both, expected_both, "{table:?}");
        }
    }

    /// `timeline` read through the store `wrap` builds around its own.
    async fn with_wrapped_store(
        timeline: &Timeline,
        wrap: impl FnOnce(Arc<dyn object_store::ObjectStore>) -> Arc<dyn object_store::ObjectStore>,
    ) -> Timeline {
        let storage = Storage::new_with_object_store(
            timeline.storage.base_url.as_ref().clone(),
            wrap(timeline.storage.object_store.clone()),
            timeline.hudi_configs.clone(),
        );
        TimelineBuilder::new(timeline.hudi_configs.clone(), storage)
            .build()
            .await
            .unwrap()
    }

    fn is_not_found(error: &CoreError) -> bool {
        matches!(
            error,
            CoreError::Storage(StorageError::ObjectStoreError(
                object_store::Error::NotFound { .. }
            ))
        )
    }

    /// A pending replace commit whose requested file is gone when layout 1
    /// reads it for a clustering listing: one that is no longer pending is left
    /// out and the others are still listed, at the cost of one more listing
    /// however many are gone, while one still pending fails the call.
    #[tokio::test]
    async fn test_get_instants_leaves_out_a_clustering_removed_before_its_plan_is_read() {
        use crate::metadata::replace_commit::HoodieRequestedReplaceMetadata;
        use crate::storage::counting::CountingObjectStore;
        use crate::storage::fault::BeforeRequestStore;

        let (requested, inflight, kept) = (
            "20261221170000000",
            "20261221170000100",
            "20261221170000200",
        );
        let requested_file = |time: &str| format!("{time}.replacecommit.requested");
        let inflight_file = |time: &str| format!("{time}.replacecommit.inflight");
        let completed_file = |time: &str| format!("{time}.replacecommit");
        let both_requested = vec![requested_file(requested), requested_file(inflight)];
        let mut rolled_back = both_requested.clone();
        rolled_back.push(inflight_file(inflight));

        // What another writer removes and adds before the first plan is read,
        // and the instant whose missing plan fails the listing, if any.
        let cases = [
            ("rolled back", rolled_back, vec![], None),
            (
                "completed, and archival has removed the requested files",
                both_requested.clone(),
                vec![completed_file(requested), completed_file(inflight)],
                None,
            ),
            (
                "still inflight",
                vec![requested_file(inflight)],
                vec![],
                Some(inflight),
            ),
            (
                "went inflight after the listing",
                vec![requested_file(requested)],
                vec![inflight_file(requested)],
                Some(requested),
            ),
        ];
        for (case, removed, added, lost) in cases {
            let (base, dir) = fresh_table_services_copy(&SampleTable::V6TableServices);
            let plan = HoodieRequestedReplaceMetadata::for_operation("CLUSTER")
                .to_avro_bytes()
                .unwrap();
            for time in [requested, inflight, kept] {
                std::fs::write(dir.join(requested_file(time)), &plan).unwrap();
            }
            std::fs::write(dir.join(inflight_file(inflight)), b"").unwrap();
            let timeline = create_test_timeline(Url::from_file_path(&base).unwrap()).await;
            let times = |instants: Vec<Instant>| -> Vec<String> {
                instants.into_iter().map(|i| i.requested_time).collect()
            };
            let before = times(
                timeline
                    .get_instants(&[Action::Clustering], &[], false)
                    .await
                    .unwrap(),
            );
            assert!(
                before.ends_with(&[requested, inflight, kept].map(str::to_string)),
                "{case}: {before:?}"
            );

            let mut counts = None;
            let timeline = with_wrapped_store(&timeline, |inner| {
                let (counting, requests) = CountingObjectStore::new(inner);
                counts = Some(requests);
                BeforeRequestStore::before_get(
                    counting,
                    |path| path.as_ref().ends_with(".replacecommit.requested"),
                    Box::pin(async move {
                        for file in removed {
                            std::fs::remove_file(dir.join(file)).unwrap();
                        }
                        for file in added {
                            std::fs::write(dir.join(file), b"{}").unwrap();
                        }
                    }),
                )
            })
            .await;
            let counts = counts.unwrap();
            let lists_before = counts.lists();
            let listed = timeline
                .get_instants(&[Action::Clustering], &[], false)
                .await;
            let lists = counts.lists() - lists_before;
            match lost {
                None => {
                    let mut expected = before;
                    expected.retain(|time| time != requested && time != inflight);
                    assert_eq!(times(listed.unwrap()), expected, "{case}");
                }
                Some(time) => {
                    let error = listed.unwrap_err();
                    assert!(is_not_found(&error), "{case}: {error:?}");
                    assert!(format!("{error:?}").contains(time), "{case}: {error:?}");
                }
            }
            assert_eq!(lists, 2, "{case}");
        }
    }

    /// Only a missing file is checked against a new listing: any other failed
    /// read fails the clustering listing, even of an instant that is gone. A
    /// plan asked for by its instant fails when the instant was rolled back.
    #[tokio::test]
    async fn test_a_failed_plan_read_still_fails() {
        use crate::storage::fault::{BeforeRequestStore, GetFails};

        let (base, dir) = fresh_table_services_copy(&SampleTable::V6TableServices);
        let timeline = create_test_timeline(Url::from_file_path(&base).unwrap()).await;
        let clusterings = timeline
            .get_instants(&[Action::Clustering], &[], false)
            .await
            .unwrap();
        assert_eq!(clusterings.len(), 1);
        let requested = dir.join(clusterings[0].file_name());

        let failing = with_wrapped_store(&timeline, |inner| {
            BeforeRequestStore::before_get(
                Arc::new(GetFails(inner, |path| {
                    path.ends_with(".replacecommit.requested")
                })),
                |path| path.as_ref().ends_with(".replacecommit.requested"),
                Box::pin(async move { std::fs::remove_file(requested).unwrap() }),
            )
        })
        .await;
        let error = failing
            .get_instants(&[Action::Clustering], &[], false)
            .await
            .unwrap_err();
        assert!(!is_not_found(&error), "{error:?}");

        let error = timeline
            .get_instant_plan_in_json(&clusterings[0])
            .await
            .unwrap_err();
        assert!(is_not_found(&error), "{error:?}");
    }

    /// An active partition build of the metadata table does not hide archived
    /// instants. What has not completed is not committed, and neither is a commit
    /// left out of a derived timeline.
    #[tokio::test]
    async fn test_view_counts_archived_instants_as_committed_beside_a_partition_build() {
        use crate::timeline::completion_time::CompletionTimeView;
        let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
        let mut timeline = create_test_timeline(base_url).await;
        let instant = |timestamp: &str, action: Action, state: State| Instant {
            requested_time: timestamp.to_string(),
            completion_time: None,
            action,
            state,
            epoch_millis: 0,
        };
        let (build, archived) = ("00000000000000000", "20240101000000000");
        let compaction = "20240102000000000";
        let (first, second) = ("20240103000000000", "20240104000000000");
        timeline.set_active_instants(vec![
            instant(build, Action::DeltaCommit, State::Requested),
            instant(compaction, Action::Compaction, State::Requested),
            instant(first, Action::DeltaCommit, State::Completed),
            instant(second, Action::DeltaCommit, State::Completed),
        ]);

        let view = timeline.create_view_as_of(second).await.unwrap();
        for committed in [archived, first, second] {
            assert!(view.is_committed(committed), "{committed}");
        }
        for pending in [build, compaction] {
            assert!(!view.is_committed(pending), "{pending}");
        }

        let derived = timeline.with_completed_commits(vec![timeline.completed_commits[1].clone()]);
        let view = derived.create_view_as_of(second).await.unwrap();
        assert!(view.is_committed(archived));
        assert!(!view.is_committed(first));
    }
}
