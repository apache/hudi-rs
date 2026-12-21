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

//! Completion time query view for looking up completion timestamps from request timestamps.
//!
//! This module provides the [`CompletionTimeView`] trait for mapping request timestamps
//! to completion timestamps. This is essential for timeline layout v2 where file names contain
//! request timestamps but file ordering and association must be based on completion timestamps.
//!
//! # Timeline Layout Differences
//!
//! - **Timeline layout v1**: Completion timestamps are not tracked. The completion time map is empty
//!   and `get_completion_time()` always returns `None`.
//!
//! - **Timeline layout v2**: Completion timestamps are tracked in completed instants. The completion timestamp
//!   is stored in the timeline instant filename as `{request}_{completion}.{action}`.
//!   The completion time map is populated from timeline instants.
//!
//! # Implementation
//!
//! [`TimelineView`] is the main implementation of this trait. It checks
//! [`HudiTableConfig::TimelineLayoutVersion`] to determine whether to build the completion time map.
//!
//! [`TimelineView`]: crate::timeline::view::TimelineView
//! [`HudiTableConfig::TimelineLayoutVersion`]: crate::config::table::HudiTableConfig::TimelineLayoutVersion

use crate::Result;
use crate::error::CoreError;
use crate::metadata::compaction::CompactionPlan;
use crate::storage::Storage;
use crate::storage::error::StorageError;
use crate::timeline::instant::Instant;
use crate::timeline::loader::TimelineLoader;
use crate::timeline::lsm_tree::read_archived_completion_times;
use crate::util::concurrency::{TIMELINE_READ_CONCURRENCY, bounded_in_order};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;

/// A view for querying completion timestamps from request timestamps.
///
/// This trait abstracts the completion time lookup logic to support both
/// V1 and V2 timeline layouts.
pub trait CompletionTimeView {
    /// Get the completion timestamp for a given request timestamp.
    ///
    /// Returns `Some(completion_timestamp)` if the request timestamp corresponds
    /// to a completed commit, `None` if the commit is pending/unknown or if
    /// completion time is not tracked.
    fn get_completion_time(&self, request_timestamp: &str) -> Option<&str>;

    /// Whether the commit that wrote `request_timestamp` has committed, and so
    /// whether the files it wrote may be read.
    ///
    /// Mirrors Java's `containsInstant(ts) || isBeforeTimelineStarts(ts)`
    /// (`BaseHoodieTimeline.java:494`) — a commit counts as committed if it is a
    /// completed instant in the active timeline, **or** if it sorts before the
    /// active timeline starts, which means it was archived and archived instants
    /// are completed by definition.
    ///
    /// This deliberately does not key off whether a completion timestamp is
    /// available. Timeline layout v1 records none at all, so a
    /// completion-timestamp test can only ever be applied to layout v2 — which
    /// left v1 tables reading files from commits that never completed. And on
    /// layout v2 the completion map is built from the *active* timeline, so the
    /// same test discarded files from commits that had merely been archived.
    fn is_committed(&self, request_timestamp: &str) -> bool;

    /// Whether `request_timestamp` is a compaction that is scheduled and has
    /// not completed. The default reports none.
    fn is_pending_compaction(&self, _request_timestamp: &str) -> bool {
        false
    }
}

/// The log file names a compaction plan compacts, by file id.
pub(crate) type CompactedLogFiles = HashMap<String, HashSet<String>>;

/// What placing log files of archived delta commits has read: compaction plans
/// and archived completion times. Neither changes once written, so a table
/// handle keeps them across timeline reloads and shares them with its clones.
#[derive(Debug, Default)]
pub(crate) struct LogPlacementCache {
    plans: std::sync::Mutex<HashMap<String, Arc<CompactedLogFiles>>>,
    archived: tokio::sync::Mutex<ArchivedCompletionTimes>,
}

impl LogPlacementCache {
    /// Keep only the plans of `compactions`, the ones a listing can still ask
    /// for, so the cache stays bounded by the active timeline.
    pub(crate) fn retain_plans(&self, compactions: &HashSet<String>) {
        self.plans
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|instant, _| compactions.contains(instant));
    }

    #[cfg(test)]
    pub(crate) fn plan_instants(&self) -> Vec<String> {
        let mut instants: Vec<String> = self
            .plans
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        instants.sort();
        instants
    }
}

/// Completion times of archived instants, loaded from the LSM history over
/// the range of requested times reads have needed, the way Java's
/// `CompletionTimeQueryViewV2` loads them below its cursor
/// (`loadCompletionTimeIncrementally`).
#[derive(Debug, Default)]
pub(crate) struct ArchivedCompletionTimes {
    times: HashMap<String, String>,
    /// Every instant archived with a requested time in this range is loaded.
    loaded: Option<(String, String)>,
}

impl ArchivedCompletionTimes {
    /// Completion times by requested time.
    pub(crate) fn times(&self) -> &HashMap<String, String> {
        &self.times
    }
}

/// Reads, for one timeline listing, what placing log files of archived delta
/// commits needs, through the table handle's [`LogPlacementCache`].
#[derive(Clone, Debug)]
pub(crate) struct LogPlacementReader {
    storage: Arc<Storage>,
    active_loader: TimelineLoader,
    history_dir: String,
    /// Compactions completed on the active timeline: their plans are readable.
    completed_compactions: Arc<HashSet<String>>,
    cache: Arc<LogPlacementCache>,
}

impl LogPlacementReader {
    pub(crate) fn new(
        storage: Arc<Storage>,
        active_loader: TimelineLoader,
        history_dir: String,
        completed_compactions: Arc<HashSet<String>>,
        cache: Arc<LogPlacementCache>,
    ) -> Self {
        Self {
            storage,
            active_loader,
            history_dir,
            completed_compactions,
            cache,
        }
    }

    /// Whether `instant` is a compaction completed on the active timeline.
    pub(crate) fn is_active_compaction(&self, instant: &str) -> bool {
        self.completed_compactions.contains(instant)
    }

    /// The log files each of `instants`, compactions completed on the active
    /// timeline, compacts: one read of each plan per table handle. `None` for
    /// a plan that is gone, as archival removes it once the compaction is in
    /// the history; that answer is not kept, since the history now decides.
    pub(crate) async fn compacted_log_files(
        &self,
        instants: &[String],
    ) -> Result<HashMap<String, Option<Arc<CompactedLogFiles>>>> {
        let mut found: HashMap<String, Option<Arc<CompactedLogFiles>>> = HashMap::new();
        let mut missing = Vec::new();
        {
            let plans = self.cache.plans.lock().unwrap_or_else(|p| p.into_inner());
            for instant in instants {
                match plans.get(instant) {
                    Some(plan) => {
                        found.insert(instant.clone(), Some(plan.clone()));
                    }
                    None => missing.push(instant.clone()),
                }
            }
        }
        let loaded = bounded_in_order(&missing, TIMELINE_READ_CONCURRENCY, |instant| {
            self.read_compacted_log_files(instant)
        })
        .await?;
        let mut plans = self.cache.plans.lock().unwrap_or_else(|p| p.into_inner());
        for (instant, log_files) in missing.into_iter().zip(loaded) {
            let plan = log_files.map(|log_files| {
                plans
                    .entry(instant.clone())
                    .or_insert_with(|| Arc::new(log_files))
                    .clone()
            });
            found.insert(instant, plan);
        }
        Ok(found)
    }

    async fn read_compacted_log_files(&self, instant: &str) -> Result<Option<CompactedLogFiles>> {
        let requested = Instant::from_str(&format!("{instant}.compaction.requested"))?;
        let bytes = match self.active_loader.load_instant_bytes(&requested).await {
            Ok(bytes) => bytes,
            Err(CoreError::Storage(StorageError::ObjectStoreError(
                object_store::Error::NotFound { .. },
            ))) => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut compacted = CompactedLogFiles::new();
        for operation in CompactionPlan::from_avro_bytes(&bytes)?
            .operations
            .unwrap_or_default()
        {
            let Some(file_id) = operation.file_id else {
                continue;
            };
            compacted.entry(file_id).or_default().extend(
                operation
                    .delta_file_paths
                    .unwrap_or_default()
                    .iter()
                    .map(|path| path.rsplit('/').next().unwrap_or(path).to_string()),
            );
        }
        Ok(Some(compacted))
    }

    /// The archived completion times, with every instant archived with a
    /// requested time in `[from, until)` loaded. Only the part of the range not
    /// loaded before is read.
    pub(crate) async fn archived_completion_times(
        &self,
        from: &str,
        until: &str,
    ) -> Result<tokio::sync::MutexGuard<'_, ArchivedCompletionTimes>> {
        let mut cache = self.cache.archived.lock().await;
        let missing: Vec<(String, String)> = match &cache.loaded {
            None => vec![(from.to_string(), until.to_string())],
            Some((loaded_from, loaded_until)) => {
                let mut missing = Vec::new();
                if from < loaded_from.as_str() {
                    missing.push((from.to_string(), loaded_from.clone()));
                }
                if until > loaded_until.as_str() {
                    missing.push((loaded_until.clone(), until.to_string()));
                }
                missing
            }
        };
        for (min, max) in missing {
            let loaded = Box::pin(read_archived_completion_times(
                &self.storage,
                &self.history_dir,
                &min,
                &max,
            ))
            .await?;
            for (requested, completion) in loaded {
                cache.times.entry(requested).or_insert(completion);
            }
            let (loaded_from, loaded_until) =
                cache.loaded.take().unwrap_or((min.clone(), max.clone()));
            cache.loaded = Some((loaded_from.min(min), loaded_until.max(max)));
        }
        Ok(cache)
    }
}
