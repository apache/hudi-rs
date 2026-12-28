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
//! Clean planning: which superseded file slices a clean deletes under the
//! table's retention policy, as Java's `CleanPlanner` decides it.
//!
//! [`plan_clean`] is a pure function from a [`CleanPlanInput`] to a
//! [`CleanerPlan`](crate::metadata::clean::CleanerPlan), the record Java writes
//! to `.clean.requested`. [`Table::plan_clean`](crate::table::Table::plan_clean)
//! builds the input from a table and plans without writing anything.
//!
//! [`schedule_clean`], [`run_clean`] and [`clean_table`] write a clean's
//! instants and delete its files, as Java's table service client does.

mod planner;
mod run;
#[cfg(test)]
mod run_tests;
mod snapshot;
#[cfg(test)]
mod tests;

pub use planner::{
    CleanPlanInput, FileGroupSnapshot, PartitionSnapshot, PreviousClean, Savepoints, SliceSnapshot,
    TimelineInstant, earliest_commit_to_retain, partitions_to_clean, partitions_written_by,
    plan_clean,
};
pub use run::CleanResult;
pub(crate) use run::{clean_table, run_clean, schedule_clean};
pub(crate) use snapshot::clean_plan_input;

use crate::Result;
use crate::config::HudiConfigs;
use crate::error::CoreError;

/// Java `HoodieCleaningPolicy`, chosen by `hoodie.clean.policy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleaningPolicy {
    /// Keep every slice a query over the last `hoodie.clean.commits.retained`
    /// commits may read, and the one before them. Java's default.
    KeepLatestCommits,
    /// Keep the newest `hoodie.clean.fileversions.retained` slices of each
    /// file group.
    KeepLatestFileVersions,
    /// Keep every slice a query over the last `hoodie.clean.hours.retained`
    /// hours may read.
    KeepLatestByHours,
}

impl CleaningPolicy {
    /// The name Java writes in a plan's `policy` field.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::KeepLatestCommits => "KEEP_LATEST_COMMITS",
            Self::KeepLatestFileVersions => "KEEP_LATEST_FILE_VERSIONS",
            Self::KeepLatestByHours => "KEEP_LATEST_BY_HOURS",
        }
    }
}

impl std::str::FromStr for CleaningPolicy {
    type Err = CoreError;

    fn from_str(value: &str) -> Result<Self> {
        // Case-sensitive, as Java's `HoodieCleaningPolicy.valueOf` is.
        match value.trim() {
            "KEEP_LATEST_COMMITS" => Ok(Self::KeepLatestCommits),
            "KEEP_LATEST_FILE_VERSIONS" => Ok(Self::KeepLatestFileVersions),
            "KEEP_LATEST_BY_HOURS" => Ok(Self::KeepLatestByHours),
            _ => Err(CoreError::InvalidValue(format!(
                "hoodie.clean.policy '{value}' is not one of KEEP_LATEST_COMMITS, \
                 KEEP_LATEST_FILE_VERSIONS, KEEP_LATEST_BY_HOURS"
            ))),
        }
    }
}

/// The clean settings a plan depends on, read with Java's keys, alternative
/// keys and defaults (`HoodieCleanConfig`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CleanConfig {
    /// `hoodie.clean.policy`, default `KEEP_LATEST_COMMITS`.
    pub policy: CleaningPolicy,
    /// `hoodie.clean.commits.retained`, default 10.
    pub commits_retained: usize,
    /// `hoodie.clean.hours.retained`, default 24.
    pub hours_retained: i64,
    /// `hoodie.clean.fileversions.retained`, default 3.
    pub file_versions_retained: usize,
    /// `hoodie.clean.incremental.enabled`, default true: scan only the
    /// partitions written since the previous clean's earliest retained commit.
    pub incremental: bool,
    /// `hoodie.clean.max.commits.to.clean`, unset by default (Java's
    /// `Long.MAX_VALUE`).
    pub max_commits_to_clean: Option<u64>,
    /// `hoodie.clean.partition.filter.selected`, comma-separated.
    pub partition_filter_selected: Option<Vec<String>>,
    /// `hoodie.clean.trigger.max.commits`, default 1: a clean is scheduled
    /// once this many commits completed after the latest clean's last
    /// completed commit (Java's `NUM_COMMITS` trigger, its only strategy).
    pub trigger_max_commits: u64,
    /// `hoodie.clean.multiple.enabled`, default false: schedule a clean while
    /// another is pending.
    pub allow_multiple: bool,
    /// `hoodie.write.empty.clean.interval.hours`, default -1 (off): with an
    /// incremental scan, schedule a clean that deletes nothing once this many
    /// hours passed since the latest clean, so the next scan starts later.
    pub empty_clean_interval_hours: i64,
}

impl Default for CleanConfig {
    fn default() -> Self {
        Self {
            policy: CleaningPolicy::KeepLatestCommits,
            commits_retained: 10,
            hours_retained: 24,
            file_versions_retained: 3,
            incremental: true,
            max_commits_to_clean: None,
            partition_filter_selected: None,
            trigger_max_commits: 1,
            allow_multiple: false,
            empty_clean_interval_hours: -1,
        }
    }
}

/// `hoodie.clean.policy`, or, when it is unset, the policy Java's
/// `HoodieCleanConfig.CLEANER_POLICY` infers: the policy of the one retention
/// setting among commits, hours and file versions that is set, and
/// `KEEP_LATEST_COMMITS` when none or several are.
///
/// # Errors
///
/// A policy value that does not parse.
pub(crate) fn resolved_policy(hudi_configs: &HudiConfigs) -> Result<CleaningPolicy> {
    let options = hudi_configs.as_options();
    let set = |key: &str, alternative: &str| {
        options.contains_key(key) || options.contains_key(alternative)
    };
    if let Some(value) = options
        .get("hoodie.clean.policy")
        .or_else(|| options.get("hoodie.cleaner.policy"))
    {
        return value.trim().parse();
    }
    let commits = set(
        "hoodie.clean.commits.retained",
        "hoodie.cleaner.commits.retained",
    );
    let hours = set(
        "hoodie.clean.hours.retained",
        "hoodie.cleaner.hours.retained",
    );
    let versions = set(
        "hoodie.clean.fileversions.retained",
        "hoodie.cleaner.fileversions.retained",
    );
    Ok(match (commits, hours, versions) {
        (false, true, false) => CleaningPolicy::KeepLatestByHours,
        (false, false, true) => CleaningPolicy::KeepLatestFileVersions,
        _ => CleaningPolicy::KeepLatestCommits,
    })
}

impl CleanConfig {
    /// Read the clean settings from the table's options.
    ///
    /// # Errors
    ///
    /// A value that does not parse, a `hoodie.clean.max.commits.to.clean`
    /// below 1, or `hoodie.clean.partition.filter.regex` or
    /// `hoodie.clean.delete.bootstrap.base.file=true`, which are not yet
    /// supported.
    pub fn from_configs(hudi_configs: &HudiConfigs) -> Result<Self> {
        let options = hudi_configs.as_options();
        let get = |key: &str, alternative: &str| {
            options
                .get(key)
                .or_else(|| options.get(alternative))
                .map(|value| (key.to_string(), value.trim().to_string()))
        };
        fn parse<T: std::str::FromStr>((key, value): (String, String)) -> Result<T> {
            value
                .parse()
                .map_err(|_| CoreError::InvalidValue(format!("{key}={value} is not valid")))
        }
        let defaults = Self::default();
        let max_commits_to_clean = match get(
            "hoodie.clean.max.commits.to.clean",
            "hoodie.clean.max.commits.to.clean",
        ) {
            Some(entry) => {
                let max: u64 = parse(entry)?;
                if max == 0 {
                    return Err(CoreError::InvalidValue(
                        "hoodie.clean.max.commits.to.clean must be at least 1".to_string(),
                    ));
                }
                // Java's default, which turns the cap off.
                (max != i64::MAX as u64).then_some(max)
            }
            None => None,
        };
        if get(
            "hoodie.clean.partition.filter.regex",
            "hoodie.cleaner.partition.filter.regex",
        )
        .is_some_and(|(_, value)| !value.is_empty())
        {
            return Err(CoreError::Unsupported(
                "hoodie.clean.partition.filter.regex is not yet supported".to_string(),
            ));
        }
        // Java then also deletes each cleaned skeleton file's bootstrap source
        // file, which a plan here does not list.
        if get(
            "hoodie.clean.delete.bootstrap.base.file",
            "hoodie.cleaner.delete.bootstrap.base.file",
        )
        .map_or(Ok(false), parse::<bool>)?
        {
            return Err(CoreError::Unsupported(
                "hoodie.clean.delete.bootstrap.base.file=true is not yet supported".to_string(),
            ));
        }
        if let Some((key, value)) = get(
            "hoodie.clean.trigger.strategy",
            "hoodie.clean.trigger.strategy",
        ) && value != "NUM_COMMITS"
        {
            return Err(CoreError::InvalidValue(format!(
                "{key} '{value}' is not NUM_COMMITS, the only clean trigger strategy"
            )));
        }
        let empty_clean_interval_hours = get(
            "hoodie.write.empty.clean.interval.hours",
            "hoodie.write.empty.clean.interval.hours",
        )
        .map_or(Ok(defaults.empty_clean_interval_hours), parse)?;
        if empty_clean_interval_hours != -1 && empty_clean_interval_hours < 1 {
            return Err(CoreError::InvalidValue(format!(
                "hoodie.write.empty.clean.interval.hours must be -1 (disabled) or at least 1, \
                 but was {empty_clean_interval_hours}"
            )));
        }
        Ok(Self {
            trigger_max_commits: get(
                "hoodie.clean.trigger.max.commits",
                "hoodie.clean.max.commits",
            )
            .map_or(Ok(defaults.trigger_max_commits), parse)?,
            allow_multiple: get(
                "hoodie.clean.multiple.enabled",
                "hoodie.clean.allow.multiple",
            )
            .map_or(Ok(defaults.allow_multiple), parse)?,
            empty_clean_interval_hours,
            policy: resolved_policy(hudi_configs)?,
            commits_retained: get(
                "hoodie.clean.commits.retained",
                "hoodie.cleaner.commits.retained",
            )
            .map_or(Ok(defaults.commits_retained), parse)?,
            hours_retained: get(
                "hoodie.clean.hours.retained",
                "hoodie.cleaner.hours.retained",
            )
            .map_or(Ok(defaults.hours_retained), parse)?,
            file_versions_retained: get(
                "hoodie.clean.fileversions.retained",
                "hoodie.cleaner.fileversions.retained",
            )
            .map_or(Ok(defaults.file_versions_retained), parse)?,
            incremental: get(
                "hoodie.clean.incremental.enabled",
                "hoodie.cleaner.incremental.mode",
            )
            .map_or(Ok(defaults.incremental), parse)?,
            max_commits_to_clean,
            partition_filter_selected: get(
                "hoodie.clean.partition.filter.selected",
                "hoodie.cleaner.partition.filter.selected",
            )
            .filter(|(_, value)| !value.is_empty())
            .map(|(_, value)| value.split(',').map(str::to_string).collect()),
        })
    }
}
