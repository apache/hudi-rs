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

//! Merge-on-read compaction planning.
//!
//! [`plan_compaction`] is a pure function from a [`CompactionSnapshot`] of the
//! table and the caller's [`CompactionOptions`] to a `HoodieCompactionPlan` any
//! engine can run. With default options it is the plan Java's default strategy
//! (`LogFileSizeBasedCompactionStrategy`) makes of the same file slices, but
//! for Java's default limit of 500 GB read and written. The
//! snapshot is built from a table by
//! [`Table::plan_compaction`](crate::table::Table::plan_compaction).

mod snapshot;

#[cfg(test)]
mod parity_tests;
#[cfg(test)]
mod tests;

use std::collections::{BTreeSet, HashMap, HashSet};

use crate::Result;
use crate::error::CoreError;
use crate::file_group::file_slice::FileSlice;
use crate::file_group::log_file::LogFile;
use crate::metadata::compaction::{CompactionOperation, CompactionPlan};

/// Java `FileSliceMetricUtils` metric names, as the plan's operations carry them.
pub(crate) const TOTAL_IO_READ_MB: &str = "TOTAL_IO_READ_MB";
pub(crate) const TOTAL_IO_WRITE_MB: &str = "TOTAL_IO_WRITE_MB";
pub(crate) const TOTAL_IO_MB: &str = "TOTAL_IO_MB";
pub(crate) const TOTAL_LOG_FILES_SIZE: &str = "TOTAL_LOG_FILES_SIZE";
pub(crate) const TOTAL_LOG_FILES: &str = "TOTAL_LOG_FILES";

const BYTES_PER_MB: u64 = 1024 * 1024;
/// The write size the metrics count for a file group without a base file,
/// Java's default maximum base file size.
const NEW_BASE_FILE_MB: u64 = 120;

/// Options controlling which file groups a compaction takes.
///
/// The default takes every file group that has a log file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompactionOptions {
    /// Compact only these partitions, by relative path (`""` on an
    /// unpartitioned table). `None` means every partition.
    pub partitions: Option<Vec<String>>,
    /// Leave out file groups with fewer log files.
    pub min_log_files: Option<usize>,
    /// Leave out file groups whose log files total fewer bytes.
    pub min_log_bytes: Option<u64>,
    /// The most bytes of base and log files, as stored, that the compaction
    /// reads. File groups are taken by log size, largest first, while they
    /// fit. `None` sets no limit.
    pub max_input_bytes: Option<u64>,
}

/// One instant of the active timeline, in its latest state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotInstant {
    pub(crate) requested_time: String,
    pub(crate) action: String,
    pub(crate) completed: bool,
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
}

/// A file group with log files to compact.
struct Candidate {
    partition: String,
    num_logs: usize,
    log_bytes: u64,
    /// Bytes on storage of the base file and the log files.
    input_bytes: u64,
    operation: CompactionOperation,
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
fn slice_metrics(base_size: u64, logs: &[&LogFile], log_sizes: u64) -> HashMap<String, f64> {
    let io_read = (base_size + log_sizes) / BYTES_PER_MB;
    let io_write = if base_size > 0 {
        base_size / BYTES_PER_MB
    } else {
        NEW_BASE_FILE_MB
    };
    HashMap::from([
        (TOTAL_IO_READ_MB.to_string(), io_read as f64),
        (TOTAL_IO_WRITE_MB.to_string(), io_write as f64),
        (TOTAL_IO_MB.to_string(), (io_read + io_write) as f64),
        (TOTAL_LOG_FILES_SIZE.to_string(), log_sizes as f64),
        (TOTAL_LOG_FILES.to_string(), logs.len() as f64),
    ])
}

/// The compaction operation of one file slice, or `None` when no log file
/// completed before the compaction instant.
fn operation_for(slice: &FileSlice, instant_time: &str) -> Result<Option<Candidate>> {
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
    let operation = CompactionOperation {
        base_instant_time: Some(match &slice.base_file {
            Some(base) => base.commit_time.clone(),
            None => first_log.delta_commit_time.clone(),
        }),
        delta_file_paths: Some(logs.iter().map(|log| log.file_name()).collect()),
        data_file_path: slice.base_file.as_ref().map(|base| base.file_name()),
        file_id: Some(slice.file_id().to_string()),
        partition_path: Some(slice.partition_path.clone()),
        metrics: Some(slice_metrics(base_size, &logs, log_sizes)),
        bootstrap_file_path: None,
    };
    Ok(Some(Candidate {
        partition: slice.partition_path.clone(),
        num_logs: logs.len(),
        log_bytes: log_sizes,
        input_bytes: base_size + log_sizes,
        operation,
    }))
}

/// The candidates `options` takes, by log size, largest first, and the
/// partitions of those it leaves out.
///
/// # Errors
///
/// [`CoreError::InvalidValue`] when candidates pass the filters and none fits
/// `max_input_bytes`.
fn select(
    candidates: Vec<Candidate>,
    options: &CompactionOptions,
) -> Result<(Vec<CompactionOperation>, BTreeSet<String>)> {
    let mut left_out = BTreeSet::new();
    let (mut eligible, filtered): (Vec<_>, Vec<_>) =
        candidates.into_iter().partition(|candidate| {
            options
                .partitions
                .as_ref()
                .is_none_or(|partitions| partitions.contains(&candidate.partition))
                && options
                    .min_log_files
                    .is_none_or(|min| candidate.num_logs >= min)
                && options
                    .min_log_bytes
                    .is_none_or(|min| candidate.log_bytes >= min)
        });
    left_out.extend(filtered.into_iter().map(|candidate| candidate.partition));
    // Stable, so file groups of equal log size keep the scan order.
    eligible.sort_by_key(|candidate| std::cmp::Reverse(candidate.log_bytes));

    let mut remaining = options.max_input_bytes.unwrap_or(u64::MAX);
    let mut smallest = None;
    let mut selected = Vec::new();
    for candidate in eligible {
        if candidate.input_bytes <= remaining {
            remaining -= candidate.input_bytes;
            selected.push(candidate.operation);
        } else {
            smallest = Some(smallest.map_or(candidate.input_bytes, |bytes: u64| {
                bytes.min(candidate.input_bytes)
            }));
            left_out.insert(candidate.partition);
        }
    }
    if let Some(smallest) = smallest
        && selected.is_empty()
    {
        return Err(CoreError::InvalidValue(format!(
            "no file group to compact fits max_input_bytes {}: the smallest reads {smallest} \
             bytes; raise the limit, or compact with a distributed engine",
            options.max_input_bytes.unwrap_or_default()
        )));
    }
    Ok((selected, left_out))
}

/// The compaction plan of `snapshot` at `instant_time`, or `None` when there
/// is nothing to compact: no file group `options` takes has a log file, or a
/// write older than the instant is pending on a table below version 8, whose
/// log files a compaction would hide.
///
/// The partitions of file groups with log files that `options` leaves out are
/// recorded as `missingSchedulePartitions`, so an engine that plans only the
/// partitions written since the last compaction still comes back to them.
///
/// File groups of equal log size keep the scan order, which is by partition
/// path then file id; Java's follows its listing order there.
///
/// # Errors
///
/// [`CoreError::FileGroup`] for a file whose size is not known,
/// [`CoreError::Unsupported`] for a bootstrap skeleton, and
/// [`CoreError::InvalidValue`] when no file group fits the size limit.
pub(crate) fn plan_compaction(
    snapshot: &CompactionSnapshot,
    instant_time: &str,
    options: &CompactionOptions,
) -> Result<Option<CompactionPlan>> {
    if snapshot.table_version < 8
        && snapshot.instants.iter().any(|instant| {
            !instant.completed
                && instant.action != "compaction"
                && instant.requested_time.as_str() <= instant_time
        })
    {
        return Ok(None);
    }
    let mut slices: Vec<&FileSlice> = snapshot
        .file_slices
        .iter()
        .filter(|slice| {
            !snapshot
                .pending_file_groups
                .contains(&(slice.partition_path.clone(), slice.file_id().to_string()))
        })
        .collect();
    slices.sort_by(|a, b| {
        (a.partition_path.as_str(), a.file_id()).cmp(&(b.partition_path.as_str(), b.file_id()))
    });
    let mut candidates = Vec::new();
    for slice in slices {
        candidates.extend(operation_for(slice, instant_time)?);
    }
    let (operations, left_out) = select(candidates, options)?;
    if operations.is_empty() {
        return Ok(None);
    }
    Ok(Some(CompactionPlan {
        operations: Some(operations),
        extra_metadata: Some(HashMap::new()),
        version: Some(CompactionPlan::LATEST_VERSION),
        strategy: None,
        preserve_hoodie_metadata: Some(false),
        missing_schedule_partitions: Some(left_out.into_iter().collect()),
    }))
}
