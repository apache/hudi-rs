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

//! Merge-on-read compaction planning with Java's trigger and plan strategies.
//!
//! [`plan_compaction`] is a pure function from a [`CompactionSnapshot`] of the
//! table to the `HoodieCompactionPlan` Java's `ScheduleCompactionActionExecutor`
//! would write for the same table state and configs: the trigger
//! (`hoodie.compact.inline.trigger.strategy`), the incremental partitions of
//! `BaseTableServicePlanActionExecutor#getPartitions`, the file group filter of
//! `BaseHoodieCompactionPlanGenerator`, and the order and filter of the
//! configured `CompactionStrategy`. The snapshot is built from a table by
//! [`Table::plan_compaction`](crate::table::Table::plan_compaction).

mod snapshot;

#[cfg(test)]
mod parity_tests;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};

use chrono::NaiveDateTime;

use crate::Result;
use crate::error::CoreError;
use crate::file_group::file_slice::FileSlice;
use crate::file_group::log_file::LogFile;
use crate::metadata::compaction::{CompactionOperation, CompactionPlan};

const TRIGGER_STRATEGY: &str = "hoodie.compact.inline.trigger.strategy";
const MAX_DELTA_COMMITS: &str = "hoodie.compact.inline.max.delta.commits";
const MAX_DELTA_SECONDS: &str = "hoodie.compact.inline.max.delta.seconds";
const STRATEGY: &str = "hoodie.compaction.strategy";
const TARGET_IO_MB: &str = "hoodie.compaction.target.io";
const LOG_FILE_SIZE_THRESHOLD: &str = "hoodie.compaction.logfile.size.threshold";
const LOG_FILE_NUM_THRESHOLD: &str = "hoodie.compaction.logfile.num.threshold";
const PARQUET_MAX_FILE_SIZE: &str = "hoodie.parquet.max.file.size";
const INCREMENTAL_TABLE_SERVICES: &str = "hoodie.table.services.incremental.enabled";
const CONCURRENCY_MODE: &str = "hoodie.write.concurrency.mode";
const FAILED_WRITES_CLEAN_POLICY: &str = "hoodie.clean.failed.writes.policy";

/// Java `FileSliceMetricUtils` metric names, as the plan's operations carry them.
pub(crate) const TOTAL_IO_READ_MB: &str = "TOTAL_IO_READ_MB";
pub(crate) const TOTAL_IO_WRITE_MB: &str = "TOTAL_IO_WRITE_MB";
pub(crate) const TOTAL_IO_MB: &str = "TOTAL_IO_MB";
pub(crate) const TOTAL_LOG_FILES_SIZE: &str = "TOTAL_LOG_FILES_SIZE";
pub(crate) const TOTAL_LOG_FILES: &str = "TOTAL_LOG_FILES";

const BYTES_PER_MB: u64 = 1024 * 1024;

/// When a compaction is due (Java `CompactionTriggerStrategy`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CompactionTriggerStrategy {
    /// At least `hoodie.compact.inline.max.delta.commits` delta commits
    /// completed since the latest compaction completed.
    NumCommits,
    /// At least that many delta commits, in any state, requested after the
    /// latest compaction was requested.
    NumCommitsAfterLastRequest,
    /// At least `hoodie.compact.inline.max.delta.seconds` elapsed since the
    /// latest compaction, or since the first delta commit without one.
    TimeElapsed,
    /// Either of [`Self::NumCommits`] and [`Self::TimeElapsed`].
    NumOrTime,
    /// Both of [`Self::NumCommits`] and [`Self::TimeElapsed`].
    NumAndTime,
}

/// Which file groups a plan takes, and in which order (Java
/// `CompactionStrategy` subclasses).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CompactionStrategyKind {
    /// Java `LogFileSizeBasedCompactionStrategy`, the default: groups whose
    /// log files total at least `hoodie.compaction.logfile.size.threshold`
    /// bytes, largest first, bounded by `hoodie.compaction.target.io`.
    LogFileSize,
    /// Java `LogFileNumBasedCompactionStrategy`: groups with at least
    /// `hoodie.compaction.logfile.num.threshold` log files, most first,
    /// bounded by `hoodie.compaction.target.io`.
    LogFileNum,
    /// Java `BoundedIOCompactionStrategy`: groups in listing order, bounded
    /// by `hoodie.compaction.target.io`.
    BoundedIo,
    /// Java `UnBoundedCompactionStrategy`: every group with a log file.
    UnBounded,
}

impl CompactionStrategyKind {
    fn from_class_name(value: &str) -> Result<Self> {
        // A strategy class of another package is a custom one, which Java
        // loads by reflection and this crate cannot run.
        let value = value.trim();
        let simple = value
            .strip_prefix("org.apache.hudi.table.action.compact.strategy.")
            .unwrap_or(value);
        match simple {
            "LogFileSizeBasedCompactionStrategy" => Ok(Self::LogFileSize),
            "LogFileNumBasedCompactionStrategy" => Ok(Self::LogFileNum),
            "BoundedIOCompactionStrategy" => Ok(Self::BoundedIo),
            "UnBoundedCompactionStrategy" => Ok(Self::UnBounded),
            _ => Err(CoreError::Unsupported(format!(
                "compaction strategy '{value}' ({STRATEGY}) is not supported; supported: \
                 LogFileSizeBasedCompactionStrategy, LogFileNumBasedCompactionStrategy, \
                 BoundedIOCompactionStrategy, UnBoundedCompactionStrategy"
            ))),
        }
    }
}

/// The configs Java's compaction scheduling reads, with Java's defaults.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CompactionScheduleConfig {
    pub(crate) trigger: CompactionTriggerStrategy,
    pub(crate) max_delta_commits: i64,
    pub(crate) max_delta_seconds: i64,
    pub(crate) strategy: CompactionStrategyKind,
    pub(crate) target_io_mb: i64,
    pub(crate) log_file_size_threshold: i64,
    pub(crate) log_file_num_threshold: i64,
    pub(crate) parquet_max_file_size: i64,
    pub(crate) incremental: bool,
    /// Whether a table below version 8 skips scheduling while a write older
    /// than the compaction instant is pending: Java's single-writer check,
    /// which it runs for the Spark engine only, off under multi-writer
    /// concurrency or a lazy failed-writes policy.
    pub(crate) skip_behind_pending_writes: bool,
}

impl Default for CompactionScheduleConfig {
    fn default() -> Self {
        Self {
            trigger: CompactionTriggerStrategy::NumCommits,
            max_delta_commits: 5,
            max_delta_seconds: 60 * 60,
            strategy: CompactionStrategyKind::LogFileSize,
            target_io_mb: 500 * 1024,
            log_file_size_threshold: 0,
            log_file_num_threshold: 0,
            parquet_max_file_size: 120 * 1024 * 1024,
            incremental: true,
            skip_behind_pending_writes: true,
        }
    }
}

fn parse_option<T: std::str::FromStr>(
    options: &HashMap<String, String>,
    key: &str,
    default: T,
) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    match options.get(key) {
        None => Ok(default),
        Some(value) => value.trim().parse().map_err(|e| {
            CoreError::InvalidValue(format!("invalid value '{value}' for {key}: {e}"))
        }),
    }
}

impl CompactionScheduleConfig {
    /// The schedule configs among `options`, Java's defaults for the rest.
    ///
    /// # Errors
    ///
    /// [`CoreError::InvalidValue`] when a value does not parse, and
    /// [`CoreError::Unsupported`] for a trigger or strategy this crate does not
    /// implement.
    pub(crate) fn from_options(options: &HashMap<String, String>) -> Result<Self> {
        let default = Self::default();
        let trigger = match options
            .get(TRIGGER_STRATEGY)
            .map(|v| v.trim().to_ascii_uppercase())
        {
            None => default.trigger,
            Some(value) => match value.as_str() {
                "NUM_COMMITS" => CompactionTriggerStrategy::NumCommits,
                "NUM_COMMITS_AFTER_LAST_REQUEST" => {
                    CompactionTriggerStrategy::NumCommitsAfterLastRequest
                }
                "TIME_ELAPSED" => CompactionTriggerStrategy::TimeElapsed,
                "NUM_OR_TIME" => CompactionTriggerStrategy::NumOrTime,
                "NUM_AND_TIME" => CompactionTriggerStrategy::NumAndTime,
                _ => {
                    return Err(CoreError::Unsupported(format!(
                        "compaction trigger strategy '{value}' ({TRIGGER_STRATEGY}) is not supported"
                    )));
                }
            },
        };
        let strategy = match options.get(STRATEGY) {
            None => default.strategy,
            Some(value) => CompactionStrategyKind::from_class_name(value)?,
        };
        let multi_writer = options.get(CONCURRENCY_MODE).is_some_and(|mode| {
            matches!(
                mode.trim().to_ascii_uppercase().as_str(),
                "OPTIMISTIC_CONCURRENCY_CONTROL" | "NON_BLOCKING_CONCURRENCY_CONTROL"
            )
        });
        let lazy_clean = options
            .get(FAILED_WRITES_CLEAN_POLICY)
            .is_some_and(|policy| policy.trim().eq_ignore_ascii_case("LAZY"));
        Ok(Self {
            trigger,
            max_delta_commits: parse_option(options, MAX_DELTA_COMMITS, default.max_delta_commits)?,
            max_delta_seconds: parse_option(options, MAX_DELTA_SECONDS, default.max_delta_seconds)?,
            strategy,
            target_io_mb: parse_option(options, TARGET_IO_MB, default.target_io_mb)?,
            log_file_size_threshold: parse_option(
                options,
                LOG_FILE_SIZE_THRESHOLD,
                default.log_file_size_threshold,
            )?,
            log_file_num_threshold: parse_option(
                options,
                LOG_FILE_NUM_THRESHOLD,
                default.log_file_num_threshold,
            )?,
            parquet_max_file_size: parse_option(
                options,
                PARQUET_MAX_FILE_SIZE,
                default.parquet_max_file_size,
            )?,
            // Java `Boolean.parseBoolean`: `true` in any case, untrimmed; anything else is false.
            incremental: options
                .get(INCREMENTAL_TABLE_SERVICES)
                .map_or(default.incremental, |value| {
                    value.eq_ignore_ascii_case("true")
                }),
            skip_behind_pending_writes: !multi_writer && !lazy_clean,
        })
    }
}

/// One instant of the active timeline, in its latest state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotInstant {
    pub(crate) requested_time: String,
    /// The action of the latest state's file: a completed compaction is a
    /// `commit`, a pending one a `compaction`.
    pub(crate) action: String,
    pub(crate) completed: bool,
    /// Present on timeline layout 2 for completed instants.
    pub(crate) completion_time: Option<String>,
}

impl SnapshotInstant {
    /// The time this instant counts as completed at: its completion time, or
    /// on layout 1, which records none, its requested time.
    fn completed_at(&self) -> &str {
        self.completion_time
            .as_deref()
            .unwrap_or(&self.requested_time)
    }
}

/// What the incremental partitions of a plan are computed from.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct IncrementalInputs {
    /// Partition paths in the write stats of each completed deltacommit and
    /// replacecommit that completed at or after the latest compaction was
    /// requested and before the instant being planned, by requested time.
    pub(crate) partitions_written: HashMap<String, Vec<String>>,
    /// `missingSchedulePartitions` of the latest completed compaction's plan.
    pub(crate) last_compaction_missing_partitions: Vec<String>,
}

/// The table state a compaction plan is computed from.
#[derive(Clone, Debug, Default)]
pub(crate) struct CompactionSnapshot {
    pub(crate) table_version: isize,
    /// Active timeline instants of the commit, deltacommit, replacecommit,
    /// clustering and compaction actions, ordered by requested time.
    pub(crate) instants: Vec<SnapshotInstant>,
    /// The latest file slice of every file group, with the sizes of its files.
    pub(crate) file_slices: Vec<FileSlice>,
    /// `(partition path, file id)` of file groups under a pending compaction
    /// or clustering.
    pub(crate) pending_file_groups: HashSet<(String, String)>,
    /// `None` when they could not be read, in which case Java falls back to
    /// every partition.
    pub(crate) incremental: Option<IncrementalInputs>,
}

/// Seconds since the epoch of an instant time, read as a naive date-time:
/// both sides of a difference share the timeline's timezone, except the
/// initial and bootstrap instants, which Java reads as the epoch.
fn instant_seconds(instant: &str) -> Result<i64> {
    // Java `TimelineUtils#parseDateFromInstantTimeSafely` reads the initial
    // and bootstrap instants as that many milliseconds since the epoch.
    if matches!(
        instant,
        "00000000000000" | "00000000000001" | "00000000000002"
    ) {
        return Ok(0);
    }
    let digits: &str = instant.get(..14).unwrap_or(instant);
    NaiveDateTime::parse_from_str(digits, "%Y%m%d%H%M%S")
        .map(|time| time.and_utc().timestamp())
        .map_err(|e| {
            CoreError::TimestampParsingError(format!(
                "failed to parse instant time '{instant}': {e}"
            ))
        })
}

/// Java `CompactionUtils#getCompletedDeltaCommitsSinceLatestCompaction`: the
/// number of completed delta commits since the latest completed compaction,
/// and the instant the time trigger measures from.
fn delta_commits_since_latest_compaction(instants: &[SnapshotInstant]) -> Option<(usize, &str)> {
    let last_compaction = instants
        .iter()
        .rev()
        .find(|instant| instant.completed && instant.action == "commit");
    let delta_commits = instants
        .iter()
        .filter(|instant| instant.action == "deltacommit");
    match last_compaction {
        Some(compaction) => {
            let since = compaction.requested_time.as_str();
            let count = delta_commits
                .filter(|instant| {
                    instant.completed
                        && instant.requested_time != since
                        && instant.completed_at() > since
                })
                .count();
            Some((count, since))
        }
        None => {
            let first = instants
                .iter()
                .find(|instant| instant.action == "deltacommit")?;
            let count = delta_commits.filter(|instant| instant.completed).count();
            Some((count, first.requested_time.as_str()))
        }
    }
}

/// Java `CompactionUtils#getDeltaCommitsSinceLatestCompactionRequest`: delta
/// commits in any state requested after the latest pending compaction, or
/// without one the latest completed compaction.
fn delta_commits_since_latest_request(instants: &[SnapshotInstant]) -> Option<usize> {
    let last_request = instants
        .iter()
        .rev()
        .find(|instant| !instant.completed && instant.action == "compaction")
        .or_else(|| {
            instants
                .iter()
                .rev()
                .find(|instant| instant.completed && instant.action == "commit")
        });
    let delta_commits = instants
        .iter()
        .filter(|instant| instant.action == "deltacommit");
    match last_request {
        Some(request) => Some(
            delta_commits
                .filter(|instant| instant.requested_time > request.requested_time)
                .count(),
        ),
        None => {
            let count = delta_commits.count();
            (count > 0).then_some(count)
        }
    }
}

/// Java `ScheduleCompactionActionExecutor#needCompact`.
fn is_compaction_due(
    instants: &[SnapshotInstant],
    instant_time: &str,
    config: &CompactionScheduleConfig,
) -> Result<bool> {
    let Some((num_since_compaction, measured_from)) =
        delta_commits_since_latest_compaction(instants)
    else {
        return Ok(false);
    };
    let enough_commits = |count: usize| config.max_delta_commits <= count as i64;
    let enough_time = || -> Result<bool> {
        Ok(config.max_delta_seconds
            <= instant_seconds(instant_time)? - instant_seconds(measured_from)?)
    };
    Ok(match config.trigger {
        CompactionTriggerStrategy::NumCommits => enough_commits(num_since_compaction),
        CompactionTriggerStrategy::NumCommitsAfterLastRequest => {
            delta_commits_since_latest_request(instants).is_some_and(enough_commits)
        }
        CompactionTriggerStrategy::TimeElapsed => enough_time()?,
        CompactionTriggerStrategy::NumOrTime => {
            enough_commits(num_since_compaction) || enough_time()?
        }
        CompactionTriggerStrategy::NumAndTime => {
            enough_commits(num_since_compaction) && enough_time()?
        }
    })
}

/// Java `BaseTableServicePlanActionExecutor#getPartitions` for compaction:
/// the partitions written since the latest completed compaction was
/// requested, plus those its plan left out, or every partition without such a
/// compaction or with incremental table services off. `Some(empty)` means
/// nothing was written since, and Java schedules nothing.
fn partitions_to_scan(
    snapshot: &CompactionSnapshot,
    instant_time: &str,
    config: &CompactionScheduleConfig,
) -> Option<Vec<String>> {
    let all = || {
        let mut partitions: Vec<String> = snapshot
            .file_slices
            .iter()
            .map(|slice| slice.partition_path.clone())
            .collect();
        partitions.sort();
        partitions.dedup();
        partitions
    };
    if !config.incremental {
        return Some(all());
    }
    let Some(last_compaction) = snapshot
        .instants
        .iter()
        .rev()
        .find(|instant| instant.completed && instant.action == "commit")
    else {
        return Some(all());
    };
    let Some(inputs) = &snapshot.incremental else {
        return Some(all());
    };
    let left = last_compaction.requested_time.as_str();
    let mut partitions: HashSet<String> = snapshot
        .instants
        .iter()
        .filter(|instant| {
            instant.completed
                && matches!(instant.action.as_str(), "deltacommit" | "replacecommit")
                && instant.completed_at() >= left
                && instant.completed_at() < instant_time
        })
        .flat_map(|instant| {
            inputs
                .partitions_written
                .get(&instant.requested_time)
                .into_iter()
                .flatten()
                .cloned()
        })
        .collect();
    partitions.extend(inputs.last_compaction_missing_partitions.iter().cloned());
    let mut partitions: Vec<String> = partitions.into_iter().collect();
    partitions.sort();
    Some(partitions)
}

/// Whether a log file's delta commit completed before the compaction
/// instant (Java `CompletionTimeQueryView#isCompletedBefore`). On layout 1
/// a log file carries its slice's base instant, which completed before.
fn completed_before(log: &LogFile, instant_time: &str) -> bool {
    match &log.completion_time {
        Some(completion) => completion.as_str() < instant_time,
        None => log.delta_commit_time.as_str() < instant_time,
    }
}

/// Java `FileSliceMetricUtils#addFileSliceCommonMetrics`.
fn slice_metrics(
    base_size: u64,
    logs: &[&LogFile],
    log_sizes: u64,
    parquet_max_file_size: i64,
) -> HashMap<String, f64> {
    let io_read = (base_size + log_sizes) / BYTES_PER_MB;
    let io_write = if base_size > 0 {
        base_size / BYTES_PER_MB
    } else {
        u64::try_from(parquet_max_file_size).unwrap_or(0) / BYTES_PER_MB
    };
    HashMap::from([
        (TOTAL_IO_READ_MB.to_string(), io_read as f64),
        (TOTAL_IO_WRITE_MB.to_string(), io_write as f64),
        (TOTAL_IO_MB.to_string(), (io_read + io_write) as f64),
        (TOTAL_LOG_FILES_SIZE.to_string(), log_sizes as f64),
        (TOTAL_LOG_FILES.to_string(), logs.len() as f64),
    ])
}

fn metric(operation: &CompactionOperation, name: &str) -> f64 {
    operation
        .metrics
        .as_ref()
        .and_then(|metrics| metrics.get(name))
        .copied()
        .unwrap_or(0.0)
}

fn num_log_files(operation: &CompactionOperation) -> usize {
    operation.delta_file_paths.as_ref().map_or(0, Vec::len)
}

fn partition_of(operation: &CompactionOperation) -> String {
    operation.partition_path.clone().unwrap_or_default()
}

/// The compaction operation of one file slice, or `None` when no log file
/// completed before the compaction instant.
fn operation_for(
    slice: &FileSlice,
    instant_time: &str,
    config: &CompactionScheduleConfig,
) -> Result<Option<CompactionOperation>> {
    // `log_files` is ordered as Java's `HoodieLogFile#getLogFileComparator`.
    let logs: Vec<&LogFile> = slice
        .log_files
        .iter()
        .filter(|log| completed_before(log, instant_time))
        .collect();
    let Some(first_log) = logs.first() else {
        return Ok(None);
    };
    let sized = |name: String, size: Option<u64>| {
        size.ok_or_else(|| {
            CoreError::FileGroup(format!(
                "cannot plan compaction of file group '{}' in partition '{}': no size for '{name}'",
                slice.file_id(),
                slice.partition_path
            ))
        })
    };
    let mut log_sizes = 0u64;
    for log in &logs {
        log_sizes += sized(log.file_name(), log.file_metadata.as_ref().map(|m| m.size))?;
    }
    let base_size = match &slice.base_file {
        Some(base) => {
            if base.is_metadata_bootstrap_skeleton() {
                return Err(CoreError::Unsupported(format!(
                    "cannot plan compaction of file group '{}' in partition '{}': its base file \
                     is a METADATA_ONLY bootstrap skeleton",
                    slice.file_id(),
                    slice.partition_path
                )));
            }
            sized(
                base.file_name(),
                base.file_metadata.as_ref().map(|m| m.size),
            )?
        }
        None => 0,
    };
    Ok(Some(CompactionOperation {
        base_instant_time: Some(match &slice.base_file {
            Some(base) => base.commit_time.clone(),
            None => first_log.delta_commit_time.clone(),
        }),
        delta_file_paths: Some(logs.iter().map(|log| log.file_name()).collect()),
        data_file_path: slice.base_file.as_ref().map(|base| base.file_name()),
        file_id: Some(slice.file_id().to_string()),
        partition_path: Some(slice.partition_path.clone()),
        metrics: Some(slice_metrics(
            base_size,
            &logs,
            log_sizes,
            config.parquet_max_file_size,
        )),
        bootstrap_file_path: None,
    }))
}

/// Java `BoundedIOCompactionStrategy#orderAndFilter`.
fn bound_io(
    operations: Vec<CompactionOperation>,
    config: &CompactionScheduleConfig,
    missing: &mut Vec<String>,
) -> Vec<CompactionOperation> {
    let mut remaining = config.target_io_mb;
    let mut selected = Vec::new();
    for operation in operations {
        if remaining > 0 {
            // Java takes the metric's `longValue`.
            remaining -= metric(&operation, TOTAL_IO_MB) as i64;
            selected.push(operation);
        } else if config.incremental {
            missing.push(partition_of(&operation));
        } else {
            break;
        }
    }
    selected
}

/// The configured strategy's `orderAndFilter`: the operations to plan, and
/// the partitions of those it left out (recorded only with incremental table
/// services on).
fn order_and_filter(
    operations: Vec<CompactionOperation>,
    config: &CompactionScheduleConfig,
) -> (Vec<CompactionOperation>, Vec<String>) {
    let mut missing = Vec::new();
    let mut keep_at_least =
        |operations: Vec<CompactionOperation>, passes: &dyn Fn(&CompactionOperation) -> bool| {
            operations
                .into_iter()
                .filter(|operation| {
                    let keep = passes(operation);
                    if !keep && config.incremental {
                        missing.push(partition_of(operation));
                    }
                    keep
                })
                .collect::<Vec<_>>()
        };
    let selected = match config.strategy {
        CompactionStrategyKind::UnBounded => operations,
        CompactionStrategyKind::BoundedIo => operations,
        CompactionStrategyKind::LogFileSize => {
            let threshold = config.log_file_size_threshold as f64;
            let mut kept = keep_at_least(operations, &|operation| {
                metric(operation, TOTAL_LOG_FILES_SIZE) >= threshold
            });
            // A stable sort, as Java's `sorted`, on the metric's `longValue`.
            kept.sort_by_key(|operation| {
                std::cmp::Reverse(metric(operation, TOTAL_LOG_FILES_SIZE) as i64)
            });
            kept
        }
        CompactionStrategyKind::LogFileNum => {
            let threshold = config.log_file_num_threshold;
            let mut kept = keep_at_least(operations, &|operation| {
                num_log_files(operation) as i64 >= threshold
            });
            kept.sort_by_key(|operation| std::cmp::Reverse(num_log_files(operation)));
            kept
        }
    };
    let selected = match config.strategy {
        CompactionStrategyKind::UnBounded => selected,
        _ => bound_io(selected, config, &mut missing),
    };
    (selected, missing)
}

/// The plan Java's `ScheduleCompactionActionExecutor` writes for `snapshot`
/// at `instant_time`, or `None` when it schedules nothing: the trigger is not
/// met, a write older than the instant is pending on a table below version 8,
/// no file group has a log file to compact, or the strategy left none.
///
/// `extra_metadata` is the caller's, as Java's `scheduleCompaction(extraMetadata)`
/// takes it.
///
/// Operations of equal strategy weight keep the scan order, which is by
/// partition path then file id; Java's follows its listing order there.
pub(crate) fn plan_compaction(
    snapshot: &CompactionSnapshot,
    instant_time: &str,
    config: &CompactionScheduleConfig,
    extra_metadata: Option<&HashMap<String, String>>,
) -> Result<Option<CompactionPlan>> {
    if snapshot.table_version < 8 && config.skip_behind_pending_writes {
        let earliest_pending_write = snapshot.instants.iter().find(|instant| {
            !instant.completed
                && matches!(
                    instant.action.as_str(),
                    "commit" | "deltacommit" | "replacecommit" | "clustering"
                )
        });
        if earliest_pending_write.is_some_and(|write| write.requested_time.as_str() <= instant_time)
        {
            return Ok(None);
        }
    }
    if !is_compaction_due(&snapshot.instants, instant_time, config)? {
        return Ok(None);
    }
    let Some(partitions) = partitions_to_scan(snapshot, instant_time, config) else {
        return Ok(None);
    };
    if partitions.is_empty() {
        return Ok(None);
    }
    let partitions: HashSet<&str> = partitions.iter().map(String::as_str).collect();
    let mut slices: Vec<&FileSlice> = snapshot
        .file_slices
        .iter()
        .filter(|slice| partitions.contains(slice.partition_path.as_str()))
        .filter(|slice| {
            !snapshot
                .pending_file_groups
                .contains(&(slice.partition_path.clone(), slice.file_id().to_string()))
        })
        .collect();
    slices.sort_by(|a, b| {
        (a.partition_path.as_str(), a.file_id()).cmp(&(b.partition_path.as_str(), b.file_id()))
    });
    let mut operations = Vec::new();
    for slice in slices {
        if let Some(operation) = operation_for(slice, instant_time, config)? {
            operations.push(operation);
        }
    }
    if operations.is_empty() {
        return Ok(None);
    }
    let (operations, mut missing) = order_and_filter(operations, config);
    if operations.is_empty() {
        return Ok(None);
    }
    let missing_schedule_partitions = config.incremental.then(|| {
        let mut seen = HashSet::new();
        missing.retain(|partition| seen.insert(partition.clone()));
        missing
    });
    Ok(Some(CompactionPlan {
        operations: Some(operations),
        extra_metadata: Some(extra_metadata.cloned().unwrap_or_default()),
        version: Some(CompactionPlan::LATEST_VERSION),
        strategy: None,
        preserve_hoodie_metadata: Some(false),
        missing_schedule_partitions,
    }))
}
