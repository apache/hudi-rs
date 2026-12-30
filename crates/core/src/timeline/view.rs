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

//! Timeline view for filtering file slices.
//!
//! This module provides the [`TimelineView`] struct which encapsulates all
//! timeline-derived context needed for file slice queries:
//! - Query timestamp (as of)
//! - Start timestamp (for incremental queries)
//! - Completion time mappings
//! - File groups to be excluded (e.g., replaced by clustering)
//!
//! [`TimelineView`] implements [`CompletionTimeView`] trait and is the main
//! type used for completion time lookups throughout the codebase.

use crate::Result;
use crate::config::HudiConfigs;
use crate::config::table::HudiTableConfig::TimelineLayoutVersion;
use crate::file_group::FileGroup;
use crate::file_group::log_file::LogFile;
use crate::timeline::completion_time::CompletionTimeView;
use crate::timeline::instant::Instant;
use crate::timeline::log_placement::{
    LogPlacementReader, PlanEntry, PlanKey, PlanVerdict, slice_by_compaction_plans,
};

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// Timeline view for filtering file slices.
///
/// See module-level documentation for details.
#[derive(Debug)]
pub struct TimelineView {
    /// The "as of" timestamp for the snapshot query.
    /// It is also the end timestamp for incremental queries.
    as_of_timestamp: String,

    /// The start timestamp when the view is used for incremental queries.
    #[expect(
        dead_code,
        reason = "`TimelineView::new` is public API and takes it; incremental windows are bounded in `Table::resolve_incremental_window` instead"
    )]
    start_timestamp: Option<String>,

    /// File groups to exclude from the query result.
    ///
    /// These are file groups that have been replaced by clustering
    /// or insert overwrite operations before the query timestamp.
    excluding_file_groups: HashSet<FileGroup>,

    /// Map from request timestamp to completion timestamp.
    ///
    /// Populated for timeline layout v2. Empty for v1.
    request_to_completion: HashMap<String, String>,

    /// Request timestamps of every completed commit in the active timeline.
    ///
    /// Populated for both layouts, unlike [`Self::request_to_completion`] —
    /// layout v1 records no completion timestamps, so membership is the only
    /// thing that can answer "did this commit complete?" there.
    completed_requests: HashSet<String>,

    /// The archival boundary: a request timestamp below this belongs to an
    /// archived — hence completed — commit. See
    /// [`Timeline::earliest_active_non_build`](crate::timeline::Timeline).
    earliest_active_instant: Option<String>,

    /// Request timestamps of the active commits, delta commits and replace
    /// commits that have not completed.
    pending_instants: HashSet<String>,

    /// Request timestamps of compactions that are scheduled and have not
    /// completed.
    pending_compactions: HashSet<String>,

    /// What placing log files of archived delta commits reads, on timeline
    /// layout 2.
    log_placement: Option<LogPlacementReader>,

    /// Whether [`Self::place_archived_log_files`] drops abandoned rolled-back
    /// clustering/replacecommit log files. True for reads; false for
    /// replace-commit listings so overwrites still name those file groups.
    drop_abandoned_resize_logs: bool,
}

impl TimelineView {
    /// Create a new timeline view.
    ///
    /// # Arguments
    /// * `as_of_timestamp` - The "as of" timestamp for the snapshot and time-travel query; also the end timestamp for incremental queries
    /// * `start_timestamp` - The start timestamp for incremental queries
    /// * `completed_commits` - Iterator over completed commit instants to build the view from
    /// * `excluding_file_groups` - File groups to exclude (e.g., replaced by clustering)
    /// * `hudi_configs` - The shared Hudi configurations
    pub fn new<'a, I>(
        as_of_timestamp: String,
        start_timestamp: Option<String>,
        completed_commits: I,
        excluding_file_groups: HashSet<FileGroup>,
        hudi_configs: &Arc<HudiConfigs>,
    ) -> Self
    where
        I: IntoIterator<Item = &'a Instant>,
    {
        Self::new_with_archival_boundary(
            as_of_timestamp,
            start_timestamp,
            completed_commits,
            excluding_file_groups,
            hudi_configs,
            None,
        )
    }

    /// As [`Self::new`], plus the archival boundary that
    /// [`CompletionTimeView::is_committed`] needs to tell an archived commit from
    /// one that never completed.
    ///
    /// `None` disables the archived half of that test, which is the conservative
    /// direction — a caller without the boundary treats archived files as
    /// uncommitted rather than treating uncommitted files as archived.
    pub fn new_with_archival_boundary<'a, I>(
        as_of_timestamp: String,
        start_timestamp: Option<String>,
        completed_commits: I,
        excluding_file_groups: HashSet<FileGroup>,
        hudi_configs: &Arc<HudiConfigs>,
        earliest_active_instant: Option<String>,
    ) -> Self
    where
        I: IntoIterator<Item = &'a Instant>,
    {
        // Only build completion time map for timeline layout v2
        let timeline_layout_version: isize = hudi_configs
            .get(TimelineLayoutVersion)
            .map(|v| v.into())
            .unwrap_or(0);

        let is_timeline_layout_v2 = timeline_layout_version >= 2;
        let mut request_to_completion = HashMap::new();
        let mut completed_requests = HashSet::new();
        for instant in completed_commits {
            completed_requests.insert(instant.requested_time.clone());
            if is_timeline_layout_v2 && let Some(completion_ts) = instant.completion_time.as_ref() {
                request_to_completion.insert(instant.requested_time.clone(), completion_ts.clone());
            }
        }

        Self {
            as_of_timestamp,
            start_timestamp,
            excluding_file_groups,
            request_to_completion,
            completed_requests,
            earliest_active_instant,
            pending_instants: HashSet::new(),
            pending_compactions: HashSet::new(),
            log_placement: None,
            drop_abandoned_resize_logs: true,
        }
    }

    /// Keep abandoned rolled-back clustering/replacecommit log files so
    /// replace-commit listings still name their file groups.
    pub(crate) fn with_abandoned_resize_logs(mut self) -> Self {
        self.drop_abandoned_resize_logs = false;
        self
    }

    /// Set the active instants that have not completed.
    pub(crate) fn with_pending_instants(mut self, pending_instants: HashSet<String>) -> Self {
        self.pending_instants = pending_instants;
        self
    }

    /// Set the compactions that are scheduled and have not completed.
    pub(crate) fn with_pending_compactions(mut self, pending_compactions: HashSet<String>) -> Self {
        self.pending_compactions = pending_compactions;
        self
    }

    /// Read what [`Self::place_archived_log_files`] needs through `reader`.
    pub(crate) fn with_log_placement(mut self, reader: LogPlacementReader) -> Self {
        self.log_placement = Some(reader);
        self
    }

    /// Place, in the slice their delta commit's completion time falls in, the
    /// log files of `file_groups` that requested time placed only because
    /// their delta commit is archived.
    ///
    /// Archival orders instants by requested time, so a delta commit requested
    /// before a compaction of its file group and completed after it can be
    /// archived while the compaction stays active; placed by requested time,
    /// its log file joins the slice before the compaction. Java places log
    /// files by completion time (`HoodieFileGroup.getBaseInstantTime`), reading
    /// archived ones from the LSM history (`CompletionTimeQueryViewV2`).
    ///
    /// Only a log file with no completion time, below the archival boundary,
    /// and followed by a slice with a base file can move. The plans of the
    /// compactions after it decide first, read in order until one does
    /// ([`slice_by_compaction_plans`]). The LSM history is read only for the
    /// completion times of the log files the plans cannot place, and only the
    /// history files whose names cover those instants (and every file whose
    /// name lists the newer instant first).
    pub(crate) async fn place_archived_log_files<'a>(
        &self,
        file_groups: impl IntoIterator<Item = &'a mut FileGroup>,
    ) -> Result<()> {
        let (Some(reader), Some(boundary)) = (&self.log_placement, &self.earliest_active_instant)
        else {
            return Ok(());
        };
        let mut file_groups: Vec<&mut FileGroup> = file_groups.into_iter().collect();

        // On timeline layout 2, drop abandoned rolled-back clustering/replacecommit
        // log files in slices without a base file (see docs/writer-design.md §3.5).
        // `hoodie.fail.on.timeline.archiving=false` must be passed as a table
        // option (it has no effect in `ReadOptions`).
        if self.drop_abandoned_resize_logs && reader.trust_archived_history() {
            let candidates: Vec<(usize, LogFile)> = file_groups
                .iter()
                .enumerate()
                .flat_map(|(index, fg)| {
                    fg.archived_log_files_below(boundary)
                        .map(move |log_file| (index, log_file.clone()))
                })
                .collect();
            if !candidates.is_empty() {
                let requested: BTreeSet<String> = candidates
                    .iter()
                    .map(|(_, log_file)| log_file.delta_commit_time.clone())
                    .collect();
                let archived = reader.archived_completion_times(&requested).await?;
                let missing: Vec<(usize, LogFile)> = candidates
                    .into_iter()
                    .filter(|(_, log_file)| {
                        archived
                            .get(&log_file.delta_commit_time)
                            .and_then(Option::as_deref)
                            .is_none()
                    })
                    .collect();
                if !missing.is_empty() {
                    let targets: HashSet<String> = missing
                        .iter()
                        .map(|(_, log_file)| log_file.delta_commit_time.clone())
                        .collect();
                    let rolled_back = reader.rolled_back_clustering_instants(&targets).await?;
                    // After a Hudi 0.15 -> 1.x upgrade, a completed resize can
                    // be older than both parts of its history file's name.
                    // Check every history file before dropping anything.
                    let completed_anywhere = if rolled_back.is_empty() {
                        HashSet::new()
                    } else {
                        reader.archived_completed_in_any_file(&rolled_back).await?
                    };
                    for (index, log_file) in missing {
                        if rolled_back.contains(&log_file.delta_commit_time)
                            && !completed_anywhere.contains(&log_file.delta_commit_time)
                        {
                            file_groups[index].remove_log_file(&log_file);
                        }
                    }
                }
            }
        }

        let mut file_groups: Vec<&mut FileGroup> = file_groups
            .into_iter()
            .filter(|fg| fg.archived_log_files_to_place(boundary).next().is_some())
            .collect();
        if file_groups.is_empty() {
            return Ok(());
        }

        // Plans are read in rounds, each compaction only once some log file
        // needs it: one that the first later compaction lists, or proves
        // moved past it, stops there.
        let is_active_compaction = |instant: &str| reader.is_active_compaction(instant);
        let mut plans: HashMap<PlanKey, PlanEntry> = HashMap::new();
        let mut moves: Vec<(usize, LogFile, String)> = Vec::new();
        let mut undecided: Vec<(usize, LogFile)> = Vec::new();
        loop {
            let mut needed = BTreeSet::new();
            for fg in &file_groups {
                for log_file in fg.archived_log_files_to_place(boundary) {
                    if let PlanVerdict::Read(key) =
                        slice_by_compaction_plans(fg, log_file, &plans, is_active_compaction)
                    {
                        needed.insert(key);
                    }
                }
            }
            if needed.is_empty() {
                break;
            }
            plans.extend(reader.plan_entries(&needed).await?);
        }
        for (index, fg) in file_groups.iter().enumerate() {
            for log_file in fg.archived_log_files_to_place(boundary) {
                match slice_by_compaction_plans(fg, log_file, &plans, is_active_compaction) {
                    PlanVerdict::Slice(Some(slice)) => moves.push((index, log_file.clone(), slice)),
                    PlanVerdict::Slice(None) => {}
                    PlanVerdict::History | PlanVerdict::Read(_) => {
                        undecided.push((index, log_file.clone()))
                    }
                }
            }
        }
        if !undecided.is_empty() {
            let requested: BTreeSet<String> = undecided
                .iter()
                .map(|(_, log_file)| log_file.delta_commit_time.clone())
                .collect();
            let archived = reader.archived_completion_times(&requested).await?;
            for (index, log_file) in undecided {
                if let Some(slice) = archived
                    .get(&log_file.delta_commit_time)
                    .and_then(Option::as_deref)
                    .and_then(|completion| file_groups[index].slice_starting_by(completion))
                {
                    let slice = slice.to_string();
                    moves.push((index, log_file, slice));
                }
            }
        }
        for (index, log_file, slice) in moves {
            file_groups[index].move_log_file(&log_file, &slice);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn places_archived_log_files(&self) -> bool {
        self.log_placement.is_some()
    }

    /// Get the "as of" timestamp for this view.
    #[inline]
    pub fn as_of_timestamp(&self) -> &str {
        &self.as_of_timestamp
    }

    /// Get the file groups to exclude from the query.
    #[inline]
    pub fn excluding_file_groups(&self) -> &HashSet<FileGroup> {
        &self.excluding_file_groups
    }
}

impl CompletionTimeView for TimelineView {
    fn get_completion_time(&self, requested_time: &str) -> Option<&str> {
        self.request_to_completion
            .get(requested_time)
            .map(|s| s.as_str())
    }

    fn is_committed(&self, requested_time: &str) -> bool {
        if self.completed_requests.contains(requested_time) {
            return true;
        }
        // Below where the active timeline starts, so archived — and archival only
        // moves completed instants, and never past the oldest pending one. The
        // boundary leaves out compactions and partition builds, so a pending one
        // can sort below it.
        match &self.earliest_active_instant {
            Some(boundary) => {
                requested_time < boundary.as_str()
                    && !self.pending_instants.contains(requested_time)
                    && !self.pending_compactions.contains(requested_time)
            }
            None => false,
        }
    }

    fn is_pending_compaction(&self, requested_time: &str) -> bool {
        self.pending_compactions.contains(requested_time)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HudiConfigs;
    use crate::timeline::instant::{Action, State};
    fn create_instant(request_ts: &str, completion_ts: Option<&str>) -> Instant {
        Instant {
            requested_time: request_ts.to_string(),
            completion_time: completion_ts.map(|s| s.to_string()),
            action: Action::Commit,
            state: State::Completed,
            epoch_millis: 0,
        }
    }

    fn create_layout_v1_configs() -> Arc<HudiConfigs> {
        Arc::new(HudiConfigs::new([("hoodie.timeline.layout.version", "1")]))
    }

    fn create_layout_v2_configs() -> Arc<HudiConfigs> {
        Arc::new(HudiConfigs::new([("hoodie.timeline.layout.version", "2")]))
    }

    #[test]
    fn test_snapshot_view_creation_layout_v2() {
        let instants = vec![
            create_instant("20240101120000000", Some("20240101120005000")),
            create_instant("20240101130000000", Some("20240101130010000")),
        ];
        let configs = create_layout_v2_configs();

        let view = TimelineView::new(
            "20240101130000000".to_string(),
            None,
            &instants,
            HashSet::new(),
            &configs,
        );

        assert_eq!(view.as_of_timestamp(), "20240101130000000");
        assert!(view.excluding_file_groups().is_empty());
        // Layout v2 should have completion time map populated
        assert_eq!(
            view.get_completion_time("20240101120000000"),
            Some("20240101120005000")
        );
    }

    #[test]
    fn test_snapshot_view_creation_layout_v1() {
        let instants = vec![
            create_instant("20240101120000000", Some("20240101120005000")),
            create_instant("20240101130000000", Some("20240101130010000")),
        ];
        let configs = create_layout_v1_configs();

        let view = TimelineView::new(
            "20240101130000000".to_string(),
            None,
            &instants,
            HashSet::new(),
            &configs,
        );

        assert_eq!(view.as_of_timestamp(), "20240101130000000");
        // Layout v1 tracks no completion times...
        assert!(view.get_completion_time("20240101120000000").is_none());
        // ...but must still know the commit completed.
        assert!(view.is_committed("20240101120000000"));
    }

    #[test]
    fn test_completion_time_lookup_layout_v2() {
        let instants = vec![
            create_instant("20240101120000000", Some("20240101120005000")),
            create_instant("20240101130000000", Some("20240101130010000")),
            create_instant("20240101140000000", None), // Pending
        ];
        let configs = create_layout_v2_configs();

        let view = TimelineView::new(
            "20240101140000000".to_string(),
            None,
            &instants,
            HashSet::new(),
            &configs,
        );

        // Completed instants have completion time
        assert_eq!(
            view.get_completion_time("20240101120000000"),
            Some("20240101120005000")
        );
        assert_eq!(
            view.get_completion_time("20240101130000000"),
            Some("20240101130010000")
        );

        // Pending instant has no completion time
        assert!(view.get_completion_time("20240101140000000").is_none());

        // Unknown timestamp returns None
        assert!(view.get_completion_time("unknown").is_none());
    }

    /// Regression test: uncommitted files must be filtered on BOTH timeline layouts.
    ///
    /// The predicate used to be `should_filter_uncommitted() && completion_time
    /// .is_none()`, gated on layout v2 — so on a v1 table nothing was filtered
    /// and a snapshot read returned rows from a commit that never completed
    /// (a crashed writer, a concurrent writer mid-flight, or the window inside a
    /// rollback). Layout v1 records no completion times, so membership in the
    /// completed set is the only thing that can answer the question there.
    #[test]
    fn test_is_committed_filters_pending_commits_on_both_layouts() {
        let instants = vec![
            create_instant("20240101120000000", Some("20240101120005000")),
            create_instant("20240101140000000", Some("20240101140005000")),
        ];

        for configs in [create_layout_v1_configs(), create_layout_v2_configs()] {
            let view = TimelineView::new_with_archival_boundary(
                "20240101140000000".to_string(),
                None,
                &instants,
                HashSet::new(),
                &configs,
                Some("20240101120000000".to_string()),
            );

            assert!(view.is_committed("20240101120000000"), "completed commit");
            assert!(view.is_committed("20240101140000000"), "completed commit");
            // Between two completed commits and absent from the set: in flight.
            assert!(
                !view.is_committed("20240101130000000"),
                "a commit that never completed must not be readable"
            );
            // Above the newest commit: also in flight.
            assert!(!view.is_committed("20240101150000000"), "in flight");
        }
    }

    /// Regression test: a file whose commit was ARCHIVED is still committed.
    ///
    /// The completion map is built from the ACTIVE timeline, so testing for a
    /// completion timestamp discarded files from commits that had merely been
    /// archived — silent row loss on any table old enough to have archived,
    /// which is routine maintenance rather than an edge case. Java admits them
    /// via the second half of `containsInstant(ts) || isBeforeTimelineStarts(ts)`.
    #[test]
    fn test_is_committed_admits_archived_commits() {
        let instants = vec![create_instant(
            "20240101120000000",
            Some("20240101120005000"),
        )];

        for configs in [create_layout_v1_configs(), create_layout_v2_configs()] {
            let view = TimelineView::new_with_archival_boundary(
                "20240101120000000".to_string(),
                None,
                &instants,
                HashSet::new(),
                &configs,
                Some("20240101120000000".to_string()),
            );

            // Below where the active timeline starts => archived => committed.
            assert!(
                view.is_committed("20231231000000000"),
                "an archived commit's files must stay readable"
            );
            // At or above the boundary and not in the set => in flight.
            assert!(!view.is_committed("20240101130000000"));
        }
    }

    /// A pending partition build of the metadata table and a pending compaction
    /// can sort below the boundary.
    #[test]
    fn test_is_committed_refuses_pending_instants_below_the_boundary() {
        let (build, archived) = ("00000000000000000", "20231231000000000");
        let compaction = "20240101110000000";
        let view = TimelineView::new_with_archival_boundary(
            "20240101120000000".to_string(),
            None,
            &[],
            HashSet::new(),
            &create_layout_v2_configs(),
            Some("20240101120000000".to_string()),
        );
        assert!(view.is_committed(build) && view.is_committed(compaction));
        let view = view
            .with_pending_instants(HashSet::from([build.to_string()]))
            .with_pending_compactions(HashSet::from([compaction.to_string()]));
        assert!(!view.is_committed(build));
        assert!(!view.is_committed(compaction));
        assert!(view.is_committed(archived));
    }

    /// Without a boundary the archived half is disabled, and the failure has to
    /// land on the safe side: treat archived files as uncommitted (lose rows)
    /// rather than treating uncommitted files as archived (read dirty rows).
    #[test]
    fn test_is_committed_without_a_boundary_is_conservative() {
        let instants = vec![create_instant(
            "20240101120000000",
            Some("20240101120005000"),
        )];
        let configs = create_layout_v2_configs();
        let view = TimelineView::new(
            "20240101120000000".to_string(),
            None,
            &instants,
            HashSet::new(),
            &configs,
        );

        assert!(view.is_committed("20240101120000000"));
        assert!(!view.is_committed("20231231000000000"));
    }

    #[test]
    fn test_excluding_file_groups() {
        let instants: Vec<Instant> = vec![];
        let configs = create_layout_v2_configs();
        let mut excludes = HashSet::new();
        excludes.insert(FileGroup::new("file-id-1".to_string(), "p1".to_string()));
        excludes.insert(FileGroup::new("file-id-2".to_string(), "p2".to_string()));

        let view = TimelineView::new(
            "20240101120000000".to_string(),
            None,
            &instants,
            excludes,
            &configs,
        );

        assert_eq!(view.excluding_file_groups().len(), 2);
    }

    #[tokio::test]
    async fn test_place_archived_log_files_drops_only_abandoned_rolled_back_clustering() {
        use crate::config::table::HudiTableConfig::{
            BasePath, TimelineHistoryPath, TimelineLayoutVersion, TimelinePath,
        };
        use crate::file_group::log_file::LogFile;
        use crate::metadata::rollback::{HoodieInstantInfo, HoodieRollbackMetadata};
        use crate::storage::Storage;
        use crate::timeline::loader::TimelineLoader;
        use crate::timeline::log_placement::{LogPlacementCache, LogPlacementReader};
        use crate::timeline::lsm_tree::lsm_instant_schema;
        use arrow_array::{ArrayRef, BinaryArray, Int32Array, RecordBatch, StringArray};
        use parquet::arrow::ArrowWriter;
        use std::str::FromStr;
        use url::Url;

        const FILE_ID: &str = "7483a08a-02f1-4510-bc1d-1317924f4189-0";
        const BOUNDARY: &str = "20240105000000000";
        const ACTIVE_RB_CLUSTERING: &str = "20240101000000000";
        const ARCHIVED_RB_REPLACE: &str = "20240102000000000";
        const RB_THEN_COMPLETED: &str = "20240103000000000";
        const RB_DELTACOMMIT: &str = "20240103500000000";
        const NO_RB_MISSING: &str = "20240104000000000";
        const ACTIVE_RB_INSTANT: &str = "20240105000000000";
        const ACTIVE_RB_COMPLETION: &str = "20240105000001000";
        const ARCHIVED_RB_INSTANT: &str = "20240104500000000";

        let dir = tempfile::tempdir().unwrap();
        let timeline_dir = dir.path().join(".hoodie/timeline");
        let history_dir = timeline_dir.join("history");
        std::fs::create_dir_all(&history_dir).unwrap();

        // Active completed rollback naming ACTIVE_RB_CLUSTERING (clustering) and RB_DELTACOMMIT (deltacommit).
        let active_rb_bytes = HoodieRollbackMetadata {
            start_rollback_time: ACTIVE_RB_INSTANT.to_string(),
            instants_rollback: vec![
                HoodieInstantInfo {
                    commit_time: ACTIVE_RB_CLUSTERING.to_string(),
                    action: "clustering".to_string(),
                },
                HoodieInstantInfo {
                    commit_time: RB_DELTACOMMIT.to_string(),
                    action: "deltacommit".to_string(),
                },
            ],
            ..Default::default()
        }
        .to_avro_bytes()
        .unwrap();
        std::fs::write(
            timeline_dir.join(format!(
                "{ACTIVE_RB_INSTANT}_{ACTIVE_RB_COMPLETION}.rollback"
            )),
            active_rb_bytes,
        )
        .unwrap();

        // Archived LSM history:
        // - ARCHIVED_RB_INSTANT: completed rollback naming ARCHIVED_RB_REPLACE (replacecommit) and RB_THEN_COMPLETED (clustering).
        // - RB_THEN_COMPLETED: completed replacecommit entry (rolled back, then completed at same instant).
        let archived_rb_bytes = HoodieRollbackMetadata {
            start_rollback_time: ARCHIVED_RB_INSTANT.to_string(),
            instants_rollback: vec![
                HoodieInstantInfo {
                    commit_time: ARCHIVED_RB_REPLACE.to_string(),
                    action: "replacecommit".to_string(),
                },
                HoodieInstantInfo {
                    commit_time: RB_THEN_COMPLETED.to_string(),
                    action: "clustering".to_string(),
                },
            ],
            ..Default::default()
        }
        .to_avro_bytes()
        .unwrap();

        let schema = lsm_instant_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![
                    RB_THEN_COMPLETED,
                    ARCHIVED_RB_INSTANT,
                ])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("20240103000001000"),
                    Some("20240104500001000"),
                ])),
                Arc::new(StringArray::from(vec!["replacecommit", "rollback"])),
                Arc::new(BinaryArray::from(vec![
                    None,
                    Some(archived_rb_bytes.as_slice()),
                ])),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>, None::<&[u8]>])),
                Arc::new(Int32Array::from(vec![2, 2])),
            ],
        )
        .unwrap();
        let lsm_name = format!("{RB_THEN_COMPLETED}_{ARCHIVED_RB_INSTANT}_0.parquet");
        let mut lsm_buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut lsm_buf, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let lsm_len = lsm_buf.len() as i64;
        std::fs::write(history_dir.join(&lsm_name), &lsm_buf).unwrap();
        std::fs::write(history_dir.join("_version_"), "1").unwrap();
        std::fs::write(
            history_dir.join("manifest_1"),
            format!(r#"{{"files":[{{"fileName":"{lsm_name}","fileLen":{lsm_len}}}]}}"#),
        )
        .unwrap();

        // Active empty .rollback file left by a crash (must be skipped cleanly).
        const EMPTY_RB_INSTANT: &str = "20240105000002000";
        const EMPTY_RB_COMPLETION: &str = "20240105000003000";
        std::fs::write(
            timeline_dir.join(format!("{EMPTY_RB_INSTANT}_{EMPTY_RB_COMPLETION}.rollback")),
            b"",
        )
        .unwrap();

        let base_url = Url::from_directory_path(dir.path()).unwrap();
        let hudi_configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), base_url.as_str()),
            (TimelineLayoutVersion.as_ref(), "2"),
            (TimelinePath.as_ref(), "timeline"),
            (TimelineHistoryPath.as_ref(), "history"),
        ]));
        let storage = Storage::new(Arc::new(HashMap::new()), hudi_configs.clone()).unwrap();
        let loader = TimelineLoader::new_layout_two_active(hudi_configs.clone(), storage.clone());
        let active_rb = Instant::from_str(&format!(
            "{ACTIVE_RB_INSTANT}_{ACTIVE_RB_COMPLETION}.rollback"
        ))
        .unwrap();
        let empty_rb = Instant::from_str(&format!(
            "{EMPTY_RB_INSTANT}_{EMPTY_RB_COMPLETION}.rollback"
        ))
        .unwrap();

        let run = |trust_archived_history: bool, keep_abandoned: bool| {
            let mut fgs: Vec<FileGroup> = [
                ACTIVE_RB_CLUSTERING,
                ARCHIVED_RB_REPLACE,
                RB_THEN_COMPLETED,
                RB_DELTACOMMIT,
                NO_RB_MISSING,
            ]
            .into_iter()
            .enumerate()
            .map(|(i, ts)| {
                let mut fg = FileGroup::new(format!("{FILE_ID}-{i}"), "p=1".to_string());
                let lf = LogFile::from_str(&format!(".{FILE_ID}-{i}_{ts}.log.1_0-1-1")).unwrap();
                fg.add_log_files([lf]).unwrap();
                fg
            })
            .collect();
            let mut view = TimelineView::new_with_archival_boundary(
                BOUNDARY.to_string(),
                None,
                &[],
                HashSet::new(),
                &hudi_configs,
                Some(BOUNDARY.to_string()),
            )
            .with_log_placement(LogPlacementReader::new(
                storage.clone(),
                loader.clone(),
                ".hoodie/timeline/history".to_string(),
                Arc::new(HashSet::new()),
                vec![empty_rb.clone(), active_rb.clone()],
                trust_archived_history,
                Arc::new(LogPlacementCache::default()),
            ));
            if keep_abandoned {
                view = view.with_abandoned_resize_logs();
            }
            async move {
                view.place_archived_log_files(fgs.iter_mut()).await.unwrap();
                fgs.into_iter()
                    .map(|fg| fg.file_slices.is_empty())
                    .collect::<Vec<_>>()
            }
        };

        // Default (trust_archived_history = true):
        // drop only ACTIVE_RB_CLUSTERING and ARCHIVED_RB_REPLACE.
        assert_eq!(
            run(true, false).await,
            vec![true, true, false, false, false]
        );
        // Replace-commit listings keep all file groups even when trusting history.
        assert_eq!(
            run(true, true).await,
            vec![false, false, false, false, false]
        );
        // With hoodie.fail.on.timeline.archiving=false: keep everything.
        assert_eq!(
            run(false, false).await,
            vec![false, false, false, false, false]
        );

        // A base-less file group carrying both a rolled-back resize log file
        // and a committed delta commit's log file drops only the resize file,
        // even when the history file's name range starts after the committed
        // instant (as Hudi 0.15 -> 1.x upgrades can write).
        let unindexed_history_dir = timeline_dir.join("history-narrow-range");
        std::fs::create_dir_all(&unindexed_history_dir).unwrap();
        let narrow_name = format!("{NO_RB_MISSING}_{ARCHIVED_RB_INSTANT}_0.parquet");
        std::fs::write(unindexed_history_dir.join(&narrow_name), &lsm_buf).unwrap();
        std::fs::write(unindexed_history_dir.join("_version_"), "1").unwrap();
        std::fs::write(
            unindexed_history_dir.join("manifest_1"),
            format!(r#"{{"files":[{{"fileName":"{narrow_name}","fileLen":{lsm_len}}}]}}"#),
        )
        .unwrap();
        let mut mixed = FileGroup::new(format!("{FILE_ID}-mixed"), "p=1".to_string());
        let resize_lf = LogFile::from_str(&format!(
            ".{FILE_ID}-mixed_{ACTIVE_RB_CLUSTERING}.log.1_0-1-1"
        ))
        .unwrap();
        let committed_lf =
            LogFile::from_str(&format!(".{FILE_ID}-mixed_{RB_THEN_COMPLETED}.log.1_0-1-1"))
                .unwrap();
        mixed.add_log_files([resize_lf, committed_lf]).unwrap();
        let mixed_view = TimelineView::new_with_archival_boundary(
            BOUNDARY.to_string(),
            None,
            &[],
            HashSet::new(),
            &hudi_configs,
            Some(BOUNDARY.to_string()),
        )
        .with_log_placement(LogPlacementReader::new(
            storage.clone(),
            loader.clone(),
            ".hoodie/timeline/history-narrow-range".to_string(),
            Arc::new(HashSet::new()),
            vec![active_rb.clone()],
            true,
            Arc::new(LogPlacementCache::default()),
        ));
        mixed_view
            .place_archived_log_files(std::iter::once(&mut mixed))
            .await
            .unwrap();
        let remaining: Vec<_> = mixed
            .file_slices
            .values()
            .flat_map(|slice| {
                slice
                    .log_files
                    .iter()
                    .map(|lf| lf.delta_commit_time.as_str())
            })
            .collect();
        assert_eq!(remaining, vec![RB_THEN_COMPLETED]);

        // Slice with both a base file and a log file of a rolled-back instant
        // missing from history is kept without reading the history.
        let mut with_base = FileGroup::new(format!("{FILE_ID}-base"), "p=1".to_string());
        with_base
            .add_base_file_from_name(&format!(
                "{FILE_ID}-base_0-1-1_{ACTIVE_RB_CLUSTERING}.parquet"
            ))
            .unwrap();
        with_base
            .add_log_files([LogFile::from_str(&format!(
                ".{FILE_ID}-base_{ACTIVE_RB_CLUSTERING}.log.1_0-1-1"
            ))
            .unwrap()])
            .unwrap();
        let no_history_view = TimelineView::new_with_archival_boundary(
            BOUNDARY.to_string(),
            None,
            &[],
            HashSet::new(),
            &hudi_configs,
            Some(BOUNDARY.to_string()),
        )
        .with_log_placement(LogPlacementReader::new(
            storage.clone(),
            loader.clone(),
            ".hoodie/timeline/nonexistent-history".to_string(),
            Arc::new(HashSet::new()),
            vec![active_rb.clone()],
            true,
            Arc::new(LogPlacementCache::default()),
        ));
        no_history_view
            .place_archived_log_files(std::iter::once(&mut with_base))
            .await
            .unwrap();
        assert_eq!(
            with_base.file_slices[ACTIVE_RB_CLUSTERING].log_files.len(),
            1
        );

        // Log-only file group whose instant has a completed entry in history
        // is kept without reading any rollback record.
        let mut completed_only = FileGroup::new(format!("{FILE_ID}-done"), "p=1".to_string());
        completed_only
            .add_log_files([LogFile::from_str(&format!(
                ".{FILE_ID}-done_{RB_THEN_COMPLETED}.log.1_0-1-1"
            ))
            .unwrap()])
            .unwrap();
        let corrupt_rb_path = timeline_dir.join("20240105000004000_20240105000005000.rollback");
        std::fs::write(&corrupt_rb_path, b"not-valid-avro").unwrap();
        let corrupt_rb = Instant::from_str("20240105000004000_20240105000005000.rollback").unwrap();
        let completed_view = TimelineView::new_with_archival_boundary(
            BOUNDARY.to_string(),
            None,
            &[],
            HashSet::new(),
            &hudi_configs,
            Some(BOUNDARY.to_string()),
        )
        .with_log_placement(LogPlacementReader::new(
            storage.clone(),
            loader.clone(),
            ".hoodie/timeline/history".to_string(),
            Arc::new(HashSet::new()),
            vec![corrupt_rb],
            true,
            Arc::new(LogPlacementCache::default()),
        ));
        completed_view
            .place_archived_log_files(std::iter::once(&mut completed_only))
            .await
            .unwrap();
        assert_eq!(completed_only.file_slices.len(), 1);
        let _ = std::fs::remove_file(&corrupt_rb_path);
    }
}
