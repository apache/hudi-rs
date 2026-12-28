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
//! Clustering plans with Java's default plan strategy,
//! `SparkSizeBasedClusteringPlanStrategy` over
//! `PartitionAwareClusteringPlanStrategy`.
//!
//! [`build_clustering_plan`] is a pure function from what the strategy reads
//! of a table, a [`ClusteringSnapshot`], to the plan Java would schedule.
//! [`ClusteringSnapshot::from_table`] gathers that from a table.
//! [`Table::schedule_clustering`] stores the plan on the timeline.
//!
//! The behavior is Java 1.2's, which agrees with 1.1 under default settings.
//! Where they differ, 1.2 sorts the partitions it schedules, applies the
//! single-group rule to every group rather than to the last one of a
//! partition, and counts the window partitions a selection leaves out as
//! missing.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::Result;
use crate::config::table::HudiTableConfig;
use crate::error::CoreError;
use crate::file_group::file_slice::FileSlice;
use crate::metadata::clustering::{
    ClusteringGroup, ClusteringPlan, ClusteringSliceInfo, ClusteringStrategy,
};
use crate::metadata::commit::HoodieCommitMetadata;
use crate::metadata::compaction::CompactionPlan;
use crate::table::{ReadOptions, Table};
use crate::timeline::instant::{Action, Instant};
use crate::write::append::timeline_dir;
use crate::write::rollback::timeline_listing;

mod pending;
#[cfg(test)]
mod tests;

pub(crate) use pending::{PendingClustering, refusal};

const PARAM_PREFIX: &str = "hoodie.clustering.plan.strategy.";
const PLAN_STRATEGY_CLASS: &str = "hoodie.clustering.plan.strategy.class";
const EXECUTION_STRATEGY_CLASS: &str = "hoodie.clustering.execution.strategy.class";
const PARTITION_FILTER_MODE: &str = "hoodie.clustering.plan.partition.filter.mode";
const INCREMENTAL_TABLE_SERVICES: &str = "hoodie.table.services.incremental.enabled";
/// Java `HoodieClusteringConfig.PLAN_STRATEGY_SORT_COLUMNS`, which the plan
/// carries to the execution strategy.
pub const SORT_COLUMNS: &str = "hoodie.clustering.plan.strategy.sort.columns";

/// The plan strategies this module implements: Java's default and the Java
/// engine's equivalent, which plans the same way.
const SIZE_BASED_STRATEGIES: [&str; 2] = [
    "org.apache.hudi.client.clustering.plan.strategy.SparkSizeBasedClusteringPlanStrategy",
    "org.apache.hudi.client.clustering.plan.strategy.JavaSizeBasedClusteringPlanStrategy",
];
/// Java `HoodieClusteringConfig.EXECUTION_STRATEGY_CLASS_NAME` default.
const DEFAULT_EXECUTION_STRATEGY: &str =
    "org.apache.hudi.client.clustering.run.strategy.SparkSortAndSizeExecutionStrategy";

const MIB: i64 = 1024 * 1024;

/// How file slices are ordered before a partition's slices are packed into
/// groups (Java `ClusteringFileSliceSortByField`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileSliceSortBy {
    /// Base file commit time, ascending; a slice without a base file first.
    InstantTime,
    /// Base file size, descending; a slice without a base file counts as
    /// `hoodie.parquet.max.file.size`.
    Size,
}

/// The plan strategy's settings, Java `HoodieClusteringConfig` and the write
/// configs it reads, with Java's defaults.
#[derive(Clone, Debug, PartialEq)]
pub struct ClusteringPlanConfig {
    /// `hoodie.clustering.plan.strategy.small.file.limit`: only slices whose
    /// base file is smaller are clustered (300 MiB).
    pub small_file_limit: i64,
    /// `hoodie.clustering.plan.strategy.max.bytes.per.group` (2 GiB).
    pub max_bytes_per_group: i64,
    /// `hoodie.clustering.plan.strategy.max.num.groups` (30).
    pub max_num_groups: usize,
    /// `hoodie.clustering.plan.strategy.target.file.max.bytes`: sets a
    /// group's number of output file groups (1 GiB).
    pub target_file_max_bytes: i64,
    /// `hoodie.clustering.plan.strategy.single.group.clustering.enabled`:
    /// whether a group of one slice that writes one file group is kept (true).
    pub single_group_clustering_enabled: bool,
    /// `hoodie.clustering.plan.strategy.file.slices.sort.by` (`SIZE`).
    pub file_slices_sort_by: Vec<FileSliceSortBy>,
    /// `hoodie.parquet.max.file.size`: the size assumed for a slice without a
    /// base file (120 MiB).
    pub parquet_max_file_size: i64,
    /// `hoodie.clustering.plan.strategy.sort.columns`, passed to the
    /// execution strategy.
    pub sort_columns: Option<String>,
    /// `hoodie.clustering.execution.strategy.class`, recorded in the plan.
    pub execution_strategy_class: String,
    /// `hoodie.clustering.plan.strategy.partition.selected`: schedule only
    /// these partitions.
    pub partition_selected: Option<Vec<String>>,
    /// `hoodie.table.services.incremental.enabled` (true): schedule only the
    /// partitions written since the last clustering, and record the ones left
    /// out.
    pub incremental: bool,
    /// `hoodie.clustering.inline` (false): when set, nothing is scheduled
    /// until `inline_max_commits` commits have completed since the last
    /// clustering.
    pub inline: bool,
    /// `hoodie.clustering.inline.max.commits` (4).
    pub inline_max_commits: usize,
    /// `hoodie.clustering.async.enabled` or `hoodie.clustering.schedule.inline`
    /// (both false): when set, nothing is scheduled until `async_max_commits`
    /// commits have completed since the last clustering.
    pub async_or_schedule_inline: bool,
    /// `hoodie.clustering.async.max.commits` (4).
    pub async_max_commits: usize,
}

impl Default for ClusteringPlanConfig {
    fn default() -> Self {
        Self {
            small_file_limit: 300 * MIB,
            max_bytes_per_group: 2 * 1024 * MIB,
            max_num_groups: 30,
            target_file_max_bytes: 1024 * MIB,
            single_group_clustering_enabled: true,
            file_slices_sort_by: vec![FileSliceSortBy::Size],
            parquet_max_file_size: 120 * MIB,
            sort_columns: None,
            execution_strategy_class: DEFAULT_EXECUTION_STRATEGY.to_string(),
            partition_selected: None,
            incremental: true,
            inline: false,
            inline_max_commits: 4,
            async_or_schedule_inline: false,
            async_max_commits: 4,
        }
    }
}

impl ClusteringPlanConfig {
    /// Read the settings from table or write options.
    ///
    /// # Errors
    ///
    /// [`CoreError::InvalidValue`] for a value Java would not parse, and
    /// [`CoreError::Unsupported`] for a plan strategy other than the
    /// size-based one, a partition filter mode other than `NONE`, a
    /// partition regex pattern, or a consistent hashing bucket index, which
    /// are not implemented. [`CoreError::InvalidValue`] also when inline
    /// clustering and inline scheduling are both enabled, as Java refuses.
    pub fn from_options(options: &HashMap<String, String>) -> Result<Self> {
        let get = |key: &str| {
            options
                .get(key)
                .map(|value| value.trim())
                .filter(|value| !value.is_empty())
        };
        let mut config = Self::default();

        if let Some(class) = get(PLAN_STRATEGY_CLASS)
            && !SIZE_BASED_STRATEGIES.contains(&class)
        {
            return Err(CoreError::Unsupported(format!(
                "clustering plan strategy '{class}' is not implemented; only the \
                 size-based strategy is"
            )));
        }
        if let Some(mode) = get(PARTITION_FILTER_MODE)
            && !mode.eq_ignore_ascii_case("NONE")
        {
            return Err(CoreError::Unsupported(format!(
                "clustering partition filter mode '{mode}' is not implemented"
            )));
        }
        // Java defaults such a table to the consistent bucket strategy and
        // rejects the size-based one.
        if get("hoodie.index.type").is_some_and(|t| t.eq_ignore_ascii_case("BUCKET"))
            && get("hoodie.index.bucket.engine")
                .is_some_and(|e| e.eq_ignore_ascii_case("CONSISTENT_HASHING"))
        {
            return Err(CoreError::Unsupported(
                "clustering a table with a consistent hashing bucket index is not implemented"
                    .to_string(),
            ));
        }
        let regex_key = format!("{PARAM_PREFIX}partition.regex.pattern");
        if let Some(pattern) = get(&regex_key) {
            return Err(CoreError::Unsupported(format!(
                "{regex_key} '{pattern}' is not implemented"
            )));
        }

        let long = |key: &str, default: i64| -> Result<i64> {
            match get(key) {
                Some(value) => value.parse().map_err(|e| {
                    CoreError::InvalidValue(format!("{key} '{value}' is not a number: {e}"))
                }),
                None => Ok(default),
            }
        };
        config.small_file_limit = long(
            &format!("{PARAM_PREFIX}small.file.limit"),
            config.small_file_limit,
        )?;
        let max_bytes_key = format!("{PARAM_PREFIX}max.bytes.per.group");
        config.max_bytes_per_group = long(&max_bytes_key, config.max_bytes_per_group)?;
        // The runner reads it as a byte budget, which cannot be negative.
        if config.max_bytes_per_group < 0 {
            return Err(CoreError::InvalidValue(format!(
                "{max_bytes_key} '{}' is not a count",
                config.max_bytes_per_group
            )));
        }
        config.target_file_max_bytes = long(
            &format!("{PARAM_PREFIX}target.file.max.bytes"),
            config.target_file_max_bytes,
        )?;
        config.parquet_max_file_size =
            long("hoodie.parquet.max.file.size", config.parquet_max_file_size)?;
        if config.target_file_max_bytes <= 0 {
            return Err(CoreError::InvalidValue(format!(
                "{PARAM_PREFIX}target.file.max.bytes must be positive, got {}",
                config.target_file_max_bytes
            )));
        }

        let boolean = |key: &str, default: bool| -> Result<bool> {
            match get(key) {
                Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
                Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
                Some(value) => Err(CoreError::InvalidValue(format!(
                    "{key} '{value}' is not true or false"
                ))),
                None => Ok(default),
            }
        };
        config.single_group_clustering_enabled = boolean(
            &format!("{PARAM_PREFIX}single.group.clustering.enabled"),
            config.single_group_clustering_enabled,
        )?;
        config.incremental = boolean(INCREMENTAL_TABLE_SERVICES, config.incremental)?;
        // Java reads the older key only when the current one is absent.
        let aliased =
            |key: &str, alias: &str| boolean(if get(key).is_some() { key } else { alias }, false);
        config.inline = aliased(
            "hoodie.clustering.inline",
            "hoodie.datasource.clustering.inline.enable",
        )?;
        let schedule_inline = boolean("hoodie.clustering.schedule.inline", false)?;
        if config.inline && schedule_inline {
            return Err(CoreError::InvalidValue(
                "hoodie.clustering.inline and hoodie.clustering.schedule.inline cannot both \
                 be true"
                    .to_string(),
            ));
        }
        config.async_or_schedule_inline = aliased(
            "hoodie.clustering.async.enabled",
            "hoodie.datasource.clustering.async.enable",
        )? || schedule_inline;
        let count = |key: &str, default: usize| -> Result<usize> {
            match get(key) {
                Some(value) => value.parse().map_err(|e| {
                    CoreError::InvalidValue(format!(
                        "{key} '{value}' is not a non-negative number: {e}"
                    ))
                }),
                None => Ok(default),
            }
        };
        config.inline_max_commits = count("hoodie.clustering.inline.max.commits", 4)?;
        config.async_max_commits = count("hoodie.clustering.async.max.commits", 4)?;

        let sort_by_key = format!("{PARAM_PREFIX}file.slices.sort.by");
        if let Some(fields) = get(&sort_by_key) {
            config.file_slices_sort_by = fields
                .split(',')
                .map(|field| match field.trim().to_ascii_uppercase().as_str() {
                    "SIZE" => Ok(FileSliceSortBy::Size),
                    "INSTANT_TIME" => Ok(FileSliceSortBy::InstantTime),
                    other => Err(CoreError::InvalidValue(format!(
                        "{sort_by_key} names unknown field '{other}'"
                    ))),
                })
                .collect::<Result<_>>()?;
        }

        config.max_num_groups = count(
            &format!("{PARAM_PREFIX}max.num.groups"),
            config.max_num_groups,
        )?;
        config.sort_columns = get(SORT_COLUMNS).map(str::to_string);
        if let Some(class) = get(EXECUTION_STRATEGY_CLASS) {
            config.execution_strategy_class = class.to_string();
        }
        config.partition_selected =
            get(&format!("{PARAM_PREFIX}partition.selected")).map(|selected| {
                // Java's `split(",")`, which drops trailing empty strings.
                let mut paths: Vec<String> = selected.split(',').map(str::to_string).collect();
                while paths.last().is_some_and(String::is_empty) {
                    paths.pop();
                }
                paths
            });
        Ok(config)
    }

    /// The plan settings of `table`'s options.
    ///
    /// # Errors
    ///
    /// As [`Self::from_options`].
    pub fn from_table(table: &Table) -> Result<Self> {
        Self::from_options(&table.hudi_configs.as_options())
    }
}

/// What the plan strategy reads of a table.
#[derive(Clone, Debug, Default)]
pub struct ClusteringSnapshot {
    /// The table's base path, which prefixes the paths in the plan.
    pub base_path: String,
    /// The latest file slices of committed file groups that are not replaced.
    pub file_slices: Vec<FileSlice>,
    /// The scheduling window: the partitions written since the last
    /// completed clustering plus those its plan left out, or every partition
    /// when incremental scheduling is off or no clustering is on the active
    /// timeline.
    pub window_partitions: Vec<String>,
    /// `(partition, file id)` of file groups under a pending compaction, log
    /// compaction or clustering, which are not eligible.
    pub excluded_file_groups: HashSet<(String, String)>,
    /// Completed commits requested after the latest clustering in any state,
    /// or all of them without one; compared with the inline and async
    /// clustering thresholds.
    pub commits_since_last_clustering: usize,
}

/// The base file size the strategy counts for a slice.
fn counted_size(slice: &FileSlice, config: &ClusteringPlanConfig) -> i64 {
    if slice.base_file.is_some() {
        base_file_size(slice).unwrap_or(0)
    } else {
        config.parquet_max_file_size
    }
}

/// A `java.util.HashSet<String>` (a `HashMap` underneath) reduced to what
/// decides its iteration order: buckets by spread hash code, insertion order
/// within a bucket, and order-keeping splits on resize. A bucket that grows
/// past eight keys in a table of 64 or more becomes a tree in Java, which is
/// not modelled; with hashed file ids it does not happen at these sizes.
struct JavaHashSet<'a> {
    buckets: Vec<Vec<(u32, &'a str)>>,
    len: usize,
}

impl<'a> JavaHashSet<'a> {
    /// `new HashMap<>(initial_capacity)`; the default constructor is 16.
    fn with_capacity(initial_capacity: usize) -> Self {
        let capacity = initial_capacity.max(1).next_power_of_two();
        Self {
            buckets: vec![Vec::new(); capacity],
            len: 0,
        }
    }

    fn hash(key: &str) -> u32 {
        let h = key.encode_utf16().fold(0i32, |h, unit| {
            h.wrapping_mul(31).wrapping_add(i32::from(unit))
        }) as u32;
        h ^ (h >> 16)
    }

    /// `HashMap.put`: appends to the bucket, then resizes past the threshold.
    fn insert(&mut self, key: &'a str) {
        let hash = Self::hash(key);
        let capacity = self.buckets.len();
        let bucket = &mut self.buckets[hash as usize & (capacity - 1)];
        if bucket.iter().any(|(_, existing)| *existing == key) {
            return;
        }
        bucket.push((hash, key));
        // `treeifyBin` resizes instead while the table is under 64.
        let treeify_resize = bucket.len() > 8 && capacity < 64;
        self.len += 1;
        if treeify_resize {
            self.resize();
        }
        if self.len > self.threshold() {
            self.resize();
        }
    }

    /// `HashMap.computeIfAbsent`, which `Collectors.groupingBy` uses: resizes
    /// first if already past the threshold, then puts the key at the head of
    /// its bucket.
    fn compute_if_absent(&mut self, key: &'a str) {
        let hash = Self::hash(key);
        if self.len > self.threshold() {
            self.resize();
        }
        let capacity = self.buckets.len();
        let bucket = &mut self.buckets[hash as usize & (capacity - 1)];
        if bucket.iter().any(|(_, existing)| *existing == key) {
            return;
        }
        let treeify_resize = bucket.len() >= 7 && capacity < 64;
        bucket.insert(0, (hash, key));
        self.len += 1;
        if treeify_resize {
            self.resize();
        }
    }

    fn threshold(&self) -> usize {
        self.buckets.len() * 3 / 4
    }

    fn resize(&mut self) {
        let capacity = self.buckets.len() * 2;
        let mut buckets = vec![Vec::new(); capacity];
        for (hash, key) in self.buckets.drain(..).flatten() {
            buckets[hash as usize & (capacity - 1)].push((hash, key));
        }
        self.buckets = buckets;
    }

    fn iter(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.buckets.iter().flatten().map(|(_, key)| *key)
    }
}

/// The order Java `AbstractTableFileSystemView.buildFileGroups` returns a
/// partition's file groups in: `baseFiles` and `logFiles` are `groupingBy`
/// hash maps over the listed files, and the file ids go through
/// `new HashSet<>(baseFiles.keySet())` then `addAll(logFiles.keySet())`.
/// `base_ids` and `log_ids` are in listing order.
///
/// The result is Java's order only for the same listing. Java lists every
/// file of the partition, older slices and replaced file groups included,
/// by default through the metadata table, which yields files in the order of
/// a hash map of file names; callers here pass the snapshot's latest slices
/// in file id order. Ids that share a bucket keep listing order, and a
/// different count of listed ids can size Java's hash sets differently, so
/// slices with equal sort keys can come out in a different order than
/// Java's even in small partitions.
fn java_file_group_order<'a>(base_ids: &[&'a str], log_ids: &[&'a str]) -> Vec<&'a str> {
    let mut base_files = JavaHashSet::with_capacity(16);
    base_ids
        .iter()
        .for_each(|id| base_files.compute_if_absent(id));
    let mut log_files = JavaHashSet::with_capacity(16);
    log_ids
        .iter()
        .for_each(|id| log_files.compute_if_absent(id));
    let mut file_ids =
        JavaHashSet::with_capacity(((base_files.len as f32 / 0.75) as usize + 1).max(16));
    base_files.iter().for_each(|id| file_ids.insert(id));
    log_files.iter().for_each(|id| file_ids.insert(id));
    file_ids.iter().collect()
}

fn base_file_size(slice: &FileSlice) -> Option<i64> {
    slice
        .base_file
        .as_ref()
        .and_then(|base| base.file_metadata.as_ref())
        .map(|metadata| metadata.size as i64)
}

/// Java `ClusteringFileSliceComparator`; ties keep their input order, as
/// Java's stable sort does.
fn compare_slices(
    a: &FileSlice,
    b: &FileSlice,
    config: &ClusteringPlanConfig,
) -> std::cmp::Ordering {
    let commit_time = |slice: &FileSlice| {
        slice
            .base_file
            .as_ref()
            .map(|base| base.commit_time.clone())
            .unwrap_or_default()
    };
    for field in &config.file_slices_sort_by {
        let ordering = match field {
            FileSliceSortBy::InstantTime => commit_time(a).cmp(&commit_time(b)),
            FileSliceSortBy::Size => counted_size(b, config).cmp(&counted_size(a, config)),
        };
        if ordering.is_ne() {
            return ordering;
        }
    }
    std::cmp::Ordering::Equal
}

/// Java `PartitionAwareClusteringPlanStrategy.getNumberOfOutputFileGroups`.
fn number_of_output_file_groups(group_size: i64, target_file_size: i64) -> i32 {
    (group_size as f64 / target_file_size as f64).ceil() as i32
}

fn file_path(base_path: &str, partition: &str, file_name: &str) -> String {
    if partition.is_empty() {
        format!("{base_path}/{file_name}")
    } else {
        format!("{base_path}/{partition}/{file_name}")
    }
}

/// Java `ClusteringPlanStrategy.getFileSliceInfo`.
fn slice_info(base_path: &str, slice: &FileSlice) -> ClusteringSliceInfo {
    let partition = slice.partition_path.as_str();
    ClusteringSliceInfo {
        data_file_path: Some(
            slice
                .base_file
                .as_ref()
                .map(|base| file_path(base_path, partition, &base.file_name()))
                .unwrap_or_default(),
        ),
        delta_file_paths: Some(
            slice
                .log_files
                .iter()
                .rev()
                .map(|log| file_path(base_path, partition, &log.file_name()))
                .collect(),
        ),
        file_id: Some(slice.file_id().to_string()),
        partition_path: Some(partition.to_string()),
        // Bootstrap base files are not read by this crate's file slices.
        bootstrap_file_path: Some(String::new()),
        version: Some(1),
    }
}

/// Java `FileSliceMetricUtils.addFileSliceCommonMetrics`.
fn group_metrics(slices: &[&FileSlice], config: &ClusteringPlanConfig) -> BTreeMap<String, f64> {
    let (mut num_logs, mut log_bytes, mut read_bytes, mut write_bytes) = (0i64, 0i64, 0i64, 0i64);
    for slice in slices {
        num_logs += slice.log_files.len() as i64;
        log_bytes += slice
            .log_files
            .iter()
            .filter_map(|log| log.file_metadata.as_ref())
            .map(|metadata| metadata.size as i64)
            .sum::<i64>();
        let base = base_file_size(slice).unwrap_or(0);
        read_bytes += base;
        write_bytes += if base > 0 {
            base
        } else {
            config.parquet_max_file_size
        };
    }
    let read_mb = (read_bytes + log_bytes) / MIB;
    let write_mb = write_bytes / MIB;
    BTreeMap::from([
        ("TOTAL_IO_READ_MB".to_string(), read_mb as f64),
        ("TOTAL_IO_WRITE_MB".to_string(), write_mb as f64),
        ("TOTAL_IO_MB".to_string(), (read_mb + write_mb) as f64),
        ("TOTAL_LOG_FILES_SIZE".to_string(), log_bytes as f64),
        ("TOTAL_LOG_FILES".to_string(), num_logs as f64),
    ])
}

/// One partition's groups, and whether the max-groups limit stopped the
/// packing before every eligible slice was placed (Java
/// `buildClusteringGroupsForPartition`).
fn groups_for_partition(
    base_path: &str,
    slices: Vec<&FileSlice>,
    config: &ClusteringPlanConfig,
) -> (Vec<ClusteringGroup>, bool) {
    let mut sorted = slices;
    sorted.sort_by(|a, b| compare_slices(a, b, config));

    let mut packed: Vec<(Vec<&FileSlice>, i32)> = Vec::new();
    let mut current: Vec<&FileSlice> = Vec::new();
    let mut size_so_far = 0i64;
    let mut partial = false;
    for slice in sorted {
        let size = counted_size(slice, config);
        if size_so_far + size > config.max_bytes_per_group && !current.is_empty() {
            let outputs = number_of_output_file_groups(size_so_far, config.target_file_max_bytes);
            packed.push((std::mem::take(&mut current), outputs));
            size_so_far = 0;
            if packed.len() >= config.max_num_groups {
                partial = true;
                break;
            }
        }
        current.push(slice);
        size_so_far += size;
    }
    if !current.is_empty() {
        let outputs = number_of_output_file_groups(size_so_far, config.target_file_max_bytes);
        packed.push((current, outputs));
    }

    let groups = packed
        .into_iter()
        .filter(|(slices, outputs)| {
            slices.len() > 1 || *outputs > 1 || config.single_group_clustering_enabled
        })
        .map(|(slices, outputs)| ClusteringGroup {
            slices: Some(
                slices
                    .iter()
                    .map(|slice| slice_info(base_path, slice))
                    .collect(),
            ),
            metrics: Some(group_metrics(&slices, config)),
            num_output_file_groups: Some(outputs),
            extra_metadata: None,
            version: Some(1),
        })
        .collect();
    (groups, partial)
}

/// The clustering plan Java's default strategy schedules for `snapshot`, or
/// `None` when it schedules none (Java
/// `PartitionAwareClusteringPlanStrategy.generateClusteringPlan`).
pub fn build_clustering_plan(
    snapshot: &ClusteringSnapshot,
    config: &ClusteringPlanConfig,
) -> Option<ClusteringPlan> {
    // Java `ClusteringPlanActionExecutor.createClusteringPlan`.
    let commits = snapshot.commits_since_last_clustering;
    if (config.inline && commits < config.inline_max_commits)
        || (config.async_or_schedule_inline && commits < config.async_max_commits)
    {
        return None;
    }
    let base_path = snapshot.base_path.trim_end_matches('/');
    let mut window_missing: Vec<String> = Vec::new();
    let mut partitions: Vec<String> = match &config.partition_selected {
        None => snapshot.window_partitions.clone(),
        Some(selected) => {
            if config.incremental {
                let chosen: HashSet<&String> = selected.iter().collect();
                window_missing = snapshot
                    .window_partitions
                    .iter()
                    .filter(|partition| !chosen.contains(partition))
                    .cloned()
                    .collect();
            }
            selected.clone()
        }
    };
    partitions.sort();
    if partitions.is_empty() {
        return None;
    }

    let mut by_partition: HashMap<&str, Vec<&FileSlice>> = HashMap::new();
    let mut listed: HashMap<&str, (Vec<&str>, Vec<&str>)> = HashMap::new();
    for slice in &snapshot.file_slices {
        let (base_ids, log_ids) = listed.entry(slice.partition_path.as_str()).or_default();
        if slice.base_file.is_some() {
            base_ids.push(slice.file_id());
        }
        if slice.has_log_file() {
            log_ids.push(slice.file_id());
        }
        let excluded = snapshot
            .excluded_file_groups
            .contains(&(slice.partition_path.clone(), slice.file_id().to_string()));
        let small = base_file_size(slice).unwrap_or(0) < config.small_file_limit;
        if !excluded && small {
            by_partition
                .entry(slice.partition_path.as_str())
                .or_default()
                .push(slice);
        }
    }
    for (partition, slices) in by_partition.iter_mut() {
        // Java's stable sort keeps equal keys in the order its file system view
        // built the file groups in, a hash set's; approximate it.
        let (mut base_ids, mut log_ids) = listed.remove(partition).unwrap_or_default();
        base_ids.sort_unstable();
        log_ids.sort_unstable();
        let position: HashMap<&str, usize> = java_file_group_order(&base_ids, &log_ids)
            .into_iter()
            .enumerate()
            .map(|(index, id)| (id, index))
            .collect();
        slices.sort_by_key(|slice| position.get(slice.file_id()).copied());
    }

    let mut skipped: BTreeSet<String> = BTreeSet::new();
    let mut collected: Vec<ClusteringGroup> = Vec::new();
    for partition in &partitions {
        let slices = by_partition.remove(partition.as_str()).unwrap_or_default();
        let (mut groups, partial) = groups_for_partition(base_path, slices, config);
        if groups.len() > config.max_num_groups {
            groups.truncate(config.max_num_groups);
            skipped.insert(partition.clone());
        } else if partial {
            skipped.insert(partition.clone());
        }
        collected.extend(groups);
    }

    // Groups past the limit leave their partition for the next schedule.
    for group in collected.iter().skip(config.max_num_groups) {
        if let Some((partition, _)) = group.file_group_ids().next() {
            skipped.insert(partition);
        }
    }
    let mut groups = collected;
    groups.truncate(config.max_num_groups);
    if groups.is_empty() {
        return None;
    }

    let missing = config.incremental.then(|| {
        skipped.extend(window_missing);
        skipped.into_iter().collect::<Vec<_>>()
    });
    let strategy_params = config
        .sort_columns
        .iter()
        .map(|columns| (SORT_COLUMNS.to_string(), columns.clone()))
        .collect();
    Some(ClusteringPlan {
        input_groups: Some(groups),
        strategy: Some(ClusteringStrategy {
            strategy_class_name: Some(config.execution_strategy_class.clone()),
            strategy_params: Some(strategy_params),
            version: Some(1),
        }),
        extra_metadata: Some(BTreeMap::new()),
        version: Some(ClusteringPlan::VERSION_1),
        preserve_hoodie_metadata: Some(true),
        missing_schedule_partitions: missing,
    })
}

/// A pending or completed instant's requested clustering plan, if it is a
/// clustering: `.clustering.requested` on table version 8 and later, else
/// `.replacecommit.requested`, which an insert overwrite also writes.
async fn requested_clustering_plan(
    table: &Table,
    timestamp: &str,
    timeline_files: &HashSet<&str>,
) -> Result<Option<ClusteringPlan>> {
    let dir = timeline_dir(table);
    for action in ["clustering", "replacecommit"] {
        let name = format!("{timestamp}.{action}.requested");
        if !timeline_files.contains(name.as_str()) {
            continue;
        }
        let bytes = table
            .file_system_view
            .storage
            .get_file_data(&format!("{dir}/{name}"))
            .await?;
        return ClusteringPlan::from_requested_avro_bytes(&bytes).map_err(|e| {
            CoreError::CommitMetadata(format!("cannot read the clustering plan in {name}: {e}"))
        });
    }
    Ok(None)
}

impl ClusteringSnapshot {
    /// What the plan strategy reads of `table`: its latest file slices as the
    /// handle loaded the timeline, and the pending table services listed now.
    ///
    /// `instant_time` is the instant the plan would be scheduled at, which
    /// bounds the incremental window; `None` admits every completed commit.
    ///
    /// # Errors
    ///
    /// [`CoreError::Unsupported`] for a table with bootstrap skeleton base
    /// files, whose bootstrap sources are not read; otherwise when the file
    /// slices, the timeline or a pending plan cannot be read.
    pub async fn from_table(
        table: &Table,
        config: &ClusteringPlanConfig,
        instant_time: Option<&str>,
    ) -> Result<Self> {
        let base_path: String = table
            .hudi_configs
            .get_or_default(HudiTableConfig::BasePath)
            .into();
        let file_slices = table.plan_file_slices(&ReadOptions::new()).await?;
        if let Some(skeleton) = file_slices.iter().find(|slice| {
            slice
                .base_file
                .as_ref()
                .is_some_and(|base| base.is_metadata_bootstrap_skeleton())
        }) {
            return Err(CoreError::Unsupported(format!(
                "clustering a bootstrapped table is not implemented: file group {} in \
                 partition '{}' has a bootstrap skeleton base file",
                skeleton.file_id(),
                skeleton.partition_path
            )));
        }
        let listing = table.timeline.list_active_timeline().await?;
        let names: HashSet<&str> = listing.files.iter().map(|f| f.name.as_str()).collect();

        let mut excluded_file_groups = HashSet::new();
        let mut last_pending_clustering: Option<String> = None;
        let dir = timeline_dir(table);
        for pending in timeline_listing(&listing.files).pending {
            match pending.action.as_str() {
                "compaction" | "logcompaction" => {
                    let name = format!("{}.{}.requested", pending.timestamp, pending.action);
                    if !names.contains(name.as_str()) {
                        continue;
                    }
                    let bytes = table
                        .file_system_view
                        .storage
                        .get_file_data(&format!("{dir}/{name}"))
                        .await?;
                    let plan = CompactionPlan::from_avro_bytes(&bytes).map_err(|e| {
                        CoreError::CommitMetadata(format!(
                            "cannot read the compaction plan in {name}: {e}"
                        ))
                    })?;
                    for operation in plan.operations.unwrap_or_default() {
                        if let Some(file_id) = operation.file_id {
                            excluded_file_groups
                                .insert((operation.partition_path.unwrap_or_default(), file_id));
                        }
                    }
                }
                "clustering" | "replacecommit" => {
                    if let Some(plan) =
                        requested_clustering_plan(table, &pending.timestamp, &names).await?
                    {
                        excluded_file_groups.extend(plan.planned_file_groups().map_err(|e| {
                            CoreError::CommitMetadata(format!(
                                "cannot read the plan of pending clustering {}: {e}",
                                pending.timestamp
                            ))
                        })?);
                        last_pending_clustering = Some(pending.timestamp);
                    }
                }
                _ => {}
            }
        }

        let last_completed = last_completed_clustering(table, &names).await?;
        // Java's scheduling threshold counts from the latest clustering in any
        // state, its incremental window from the latest completed one.
        let last_any = match (&last_completed, &last_pending_clustering) {
            (Some((completed, _)), Some(pending)) => Some(std::cmp::max(
                completed.requested_time.as_str(),
                pending.as_str(),
            )),
            (Some((completed, _)), None) => Some(completed.requested_time.as_str()),
            (None, Some(pending)) => Some(pending.as_str()),
            (None, None) => None,
        };
        let commits_since_last_clustering = table
            .timeline
            .completed_commits
            .iter()
            .filter(|instant| last_any.is_none_or(|last| instant.requested_time.as_str() > last))
            .count();

        let window = match (&last_completed, config.incremental) {
            (Some((instant, plan)), true) => {
                match incremental_window(table, instant, plan, instant_time).await {
                    Ok(window) => Some(window),
                    // Java falls back to every partition when the incremental
                    // lookup fails.
                    Err(error) => {
                        log::warn!(
                            "cannot read the incremental clustering window, planning over \
                             every partition: {error}"
                        );
                        None
                    }
                }
            }
            _ => None,
        };
        let window_partitions = match window {
            Some(window) => window,
            None => table.all_partition_paths().await?,
        };

        Ok(Self {
            base_path,
            file_slices,
            window_partitions,
            excluded_file_groups,
            commits_since_last_clustering,
        })
    }
}

/// The latest completed clustering on the active timeline and its plan
/// (Java `getLastClusteringInstant` over completed instants).
async fn last_completed_clustering(
    table: &Table,
    timeline_files: &HashSet<&str>,
) -> Result<Option<(Instant, ClusteringPlan)>> {
    for instant in table.timeline.completed_commits.iter().rev() {
        if instant.action != Action::ReplaceCommit {
            continue;
        }
        if let Some(plan) =
            requested_clustering_plan(table, &instant.requested_time, timeline_files).await?
        {
            return Ok(Some((instant.clone(), plan)));
        }
    }
    Ok(None)
}

/// When `instant` completed, and its commit metadata. Layout 1 records no
/// completion time; Java takes the completed file's modification time in
/// the process's local time zone, and so does this.
async fn completion_and_metadata(
    table: &Table,
    instant: &Instant,
) -> Result<(String, HoodieCommitMetadata)> {
    let parse = |bytes: &[u8]| {
        HoodieCommitMetadata::from_avro_bytes(bytes)
            .or_else(|_| HoodieCommitMetadata::from_json_bytes(bytes))
            .map_err(|e| {
                CoreError::CommitMetadata(format!(
                    "cannot read the commit metadata of {}: {e}",
                    instant.requested_time
                ))
            })
    };
    match &instant.completion_time {
        Some(completion) => {
            let bytes = table.timeline.load_instant_bytes(instant).await?;
            Ok((completion.clone(), parse(&bytes)?))
        }
        None => {
            let path = instant.relative_path_with_base(&timeline_dir(table))?;
            let (bytes, modified) = table
                .file_system_view
                .storage
                .get_file_data_and_last_modified(&path)
                .await?;
            // Java's `HoodieInstantTimeGenerator.formatDate` formats in the
            // JVM's default zone, whatever the timeline time zone is.
            let completion = modified
                .with_timezone(&chrono::Local)
                .format("%Y%m%d%H%M%S%3f")
                .to_string();
            Ok((completion, parse(&bytes)?))
        }
    }
}

/// Java `BaseTableServicePlanActionExecutor.getIncrementalPartitions`: the
/// partitions that commits completed in `[last.requested, instant_time)`
/// wrote, plus the partitions `last`'s plan left out.
async fn incremental_window(
    table: &Table,
    last: &Instant,
    plan: &ClusteringPlan,
    instant_time: Option<&str>,
) -> Result<Vec<String>> {
    let left = last.requested_time.as_str();
    let data_action = if table.is_mor() {
        Action::DeltaCommit
    } else {
        Action::Commit
    };
    let mut partitions: BTreeSet<String> = plan
        .missing_schedule_partitions
        .iter()
        .flatten()
        .cloned()
        .collect();
    for instant in &table.timeline.completed_commits {
        if instant.requested_time == last.requested_time
            || !(instant.action == data_action || instant.action == Action::ReplaceCommit)
            // A recorded completion is no earlier than the request, so this
            // is past the window. Layout 1 reads completion from a file's
            // modification time, which carries no such guarantee.
            || (instant.completion_time.is_some()
                && instant_time.is_some_and(|right| instant.requested_time.as_str() >= right))
        {
            continue;
        }
        let (completed, metadata) = completion_and_metadata(table, instant).await?;
        if completed.as_str() < left
            || instant_time.is_some_and(|right| completed.as_str() >= right)
        {
            continue;
        }
        partitions.extend(
            metadata
                .iter_write_stats()
                .filter_map(|(_, stat)| stat.partition_path.clone()),
        );
    }
    Ok(partitions.into_iter().collect())
}

/// Preview the clustering plan Java's default strategy would schedule on
/// `table` now, with the table's clustering options, or `None` when it would
/// schedule none. Nothing is written.
///
/// # Errors
///
/// As [`ClusteringPlanConfig::from_options`] for unsupported or invalid
/// options, and when the timeline or a pending plan cannot be read.
///
/// # Example
///
/// ```no_run
/// # async fn example() -> hudi_core::error::Result<()> {
/// use hudi_core::table::Table;
/// use hudi_core::write::clustering::plan_clustering;
///
/// let table = Table::new("/tmp/trips").await?;
/// if let Some(plan) = plan_clustering(&table).await? {
///     println!("{} groups", plan.input_groups.unwrap_or_default().len());
/// }
/// # Ok(())
/// # }
/// ```
pub async fn plan_clustering(table: &Table) -> Result<Option<ClusteringPlan>> {
    let config = ClusteringPlanConfig::from_table(table)?;
    // Java plans at the instant it is about to create, which bounds the
    // incremental window on the right.
    let instant_time = crate::write::append::generate_instant_time(
        &crate::write::metadata::timeline_timezone(&table.hudi_configs),
    )
    .await;
    let snapshot = ClusteringSnapshot::from_table(table, &config, Some(&instant_time)).await?;
    Ok(build_clustering_plan(&snapshot, &config))
}
