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
//! of a table, a [`ClusteringSnapshot`], and the caller's [`ClusteringOptions`]
//! to a plan. While everything fits the size limit, it is the plan Java
//! schedules with the configs the options stand for.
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

/// Java `HoodieClusteringConfig.PLAN_STRATEGY_SORT_COLUMNS`, which the plan
/// carries to the execution strategy.
pub(crate) const SORT_COLUMNS: &str = "hoodie.clustering.plan.strategy.sort.columns";

/// The execution strategy a plan names, by which Spark picks how to run it:
/// Java `HoodieClusteringConfig.EXECUTION_STRATEGY_CLASS_NAME` default.
const EXECUTION_STRATEGY: &str =
    "org.apache.hudi.client.clustering.run.strategy.SparkSortAndSizeExecutionStrategy";

const MIB: i64 = 1024 * 1024;

/// The most base file bytes one group reads, Java's default
/// `max.bytes.per.group`. A group is rewritten in memory.
pub(crate) const MAX_GROUP_BYTES: i64 = 2 * 1024 * MIB;
/// The size counted for a file slice without a base file, Java's default
/// maximum base file size.
const NEW_BASE_FILE_BYTES: i64 = 120 * MIB;

/// Options controlling which file groups a clustering takes and how it lays
/// their rows out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusteringOptions {
    /// Columns to sort each group's rows by, ascending with nulls first.
    /// Empty keeps the rows in the order they are read.
    pub sort_columns: Vec<String>,
    /// Cluster only these partitions, by relative path (`""` on an
    /// unpartitioned table). `None` means the partitions written since the
    /// last clustering and those it left out, or every partition without one.
    pub partitions: Option<Vec<String>>,
    /// Take only file groups whose base file is smaller than this, or that have
    /// only log files. Defaults to 300 MiB.
    pub small_file_bytes: u64,
    /// The size of the input each new file is written for. Defaults to 1 GiB.
    pub target_file_bytes: u64,
    /// The most bytes of base and log files, as stored, that the clustering
    /// reads. Defaults to 100 GiB; `None` sets no limit.
    pub max_input_bytes: Option<u64>,
}

impl Default for ClusteringOptions {
    fn default() -> Self {
        const MIB: u64 = 1024 * 1024;
        Self {
            sort_columns: Vec::new(),
            partitions: None,
            small_file_bytes: 300 * MIB,
            target_file_bytes: 1024 * MIB,
            max_input_bytes: Some(100 * 1024 * MIB),
        }
    }
}

impl ClusteringOptions {
    /// Refuse options no plan can carry.
    fn validate(&self) -> Result<()> {
        if self.target_file_bytes == 0 {
            return Err(CoreError::InvalidValue(
                "target_file_bytes must be positive".to_string(),
            ));
        }
        // The plan joins the names with commas.
        if let Some(column) = self
            .sort_columns
            .iter()
            .find(|column| column.trim().is_empty() || column.contains(','))
        {
            return Err(CoreError::InvalidValue(format!(
                "clustering sort column '{column}' is empty or holds a comma"
            )));
        }
        Ok(())
    }
}

/// Refuse options no plan can carry, a sort column the table does not have,
/// and what [`check_configs`] refuses.
pub(crate) async fn check_options(table: &Table, clustering: &ClusteringOptions) -> Result<()> {
    clustering.validate()?;
    check_configs(table)?;
    // A table without commits has no schema, and nothing to cluster.
    if !table.timeline.completed_commits.is_empty() {
        crate::write::resolve_sort_columns(table, &clustering.sort_columns, "cannot cluster")
            .await?;
    }
    Ok(())
}

/// Refuse a table with a consistent hashing bucket index, whose bucket
/// metadata a clustering would have to rewrite, and warn about clustering
/// configs set on the table, which are not read.
pub(crate) fn check_configs(table: &Table) -> Result<()> {
    let options = table.hudi_configs.as_options();
    let is = |key: &str, value: &str| {
        options
            .get(key)
            .is_some_and(|set| set.trim().eq_ignore_ascii_case(value))
    };
    if is("hoodie.index.type", "BUCKET") && is("hoodie.index.bucket.engine", "CONSISTENT_HASHING") {
        return Err(CoreError::Unsupported(
            "clustering a table with a consistent hashing bucket index is not implemented"
                .to_string(),
        ));
    }
    let unread = unread_configs(options.keys().map(String::as_str));
    if !unread.is_empty() {
        log::warn!(
            "clustering does not apply these configs, pass its options instead: {}",
            unread.join(", ")
        );
    }
    Ok(())
}

/// The clustering configs of other engines among `keys`, sorted.
fn unread_configs<'a>(keys: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    let mut unread: Vec<&str> = keys
        .filter(|key| {
            key.starts_with("hoodie.clustering.")
                || key.starts_with("hoodie.datasource.clustering.")
                || matches!(
                    *key,
                    "hoodie.layout.optimize.strategy" | "hoodie.table.services.incremental.enabled"
                )
        })
        .collect();
    unread.sort_unstable();
    unread
}

/// What the plan strategy reads of a table.
#[derive(Clone, Debug, Default)]
pub(crate) struct ClusteringSnapshot {
    /// The table's base path, which prefixes the paths in the plan.
    pub base_path: String,
    /// The latest file slices of committed file groups that are not replaced.
    pub file_slices: Vec<FileSlice>,
    /// The scheduling window: the partitions written since the last
    /// completed clustering plus those its plan left out, or every partition
    /// when no clustering is on the active timeline.
    pub window_partitions: Vec<String>,
    /// `(partition, file id)` of file groups under a pending compaction, log
    /// compaction or clustering, which are not eligible.
    pub excluded_file_groups: HashSet<(String, String)>,
}

/// The base file size the strategy counts for a slice.
fn counted_size(slice: &FileSlice) -> i64 {
    if slice.base_file.is_some() {
        base_file_size(slice).unwrap_or(0)
    } else {
        NEW_BASE_FILE_BYTES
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
fn group_metrics(slices: &[&FileSlice]) -> BTreeMap<String, f64> {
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
        write_bytes += if base > 0 { base } else { NEW_BASE_FILE_BYTES };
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

/// A group of one partition's file slices, rewritten together.
struct PackedGroup<'a> {
    partition: &'a str,
    slices: Vec<&'a FileSlice>,
    num_outputs: i32,
}

impl PackedGroup<'_> {
    /// Bytes on storage of the files the group reads.
    fn input_bytes(&self) -> u64 {
        self.slices
            .iter()
            .map(|slice| slice.total_size_bytes())
            .sum()
    }

    /// Whether rewriting the group unsorted leaves fewer files: logs merged
    /// into base files, or fewer base files than before.
    fn reduces_files(&self) -> bool {
        self.slices.iter().any(|slice| slice.has_log_file())
            || (self.num_outputs as usize) < self.slices.len()
    }

    fn to_plan(&self, base_path: &str) -> ClusteringGroup {
        ClusteringGroup {
            slices: Some(
                self.slices
                    .iter()
                    .map(|slice| slice_info(base_path, slice))
                    .collect(),
            ),
            metrics: Some(group_metrics(&self.slices)),
            num_output_file_groups: Some(self.num_outputs),
            extra_metadata: None,
            version: Some(1),
        }
    }
}

/// One partition's groups: its slices, largest base file first, packed until
/// the next one would take a group past `max_group_bytes` (Java
/// `buildClusteringGroupsForPartition`), or past `max_input_bytes` counting
/// the files on storage, logs included.
fn pack_partition<'a>(
    partition: &'a str,
    mut slices: Vec<&'a FileSlice>,
    max_group_bytes: i64,
    max_input_bytes: u64,
    target_file_bytes: i64,
) -> Vec<PackedGroup<'a>> {
    // Stable, as Java's sort is: ties keep their input order.
    slices.sort_by_key(|slice| std::cmp::Reverse(counted_size(slice)));
    let mut groups = Vec::new();
    let mut current: Vec<&FileSlice> = Vec::new();
    let mut size_so_far = 0i64;
    let mut input_so_far = 0u64;
    let mut close = |slices: Vec<&'a FileSlice>, size: i64| {
        groups.push(PackedGroup {
            partition,
            slices,
            num_outputs: number_of_output_file_groups(size, target_file_bytes),
        });
    };
    for slice in slices {
        let size = counted_size(slice);
        let input = slice.total_size_bytes();
        if !current.is_empty()
            && (size_so_far + size > max_group_bytes || input_so_far + input > max_input_bytes)
        {
            close(std::mem::take(&mut current), size_so_far);
            (size_so_far, input_so_far) = (0, 0);
        }
        current.push(slice);
        size_so_far += size;
        input_so_far += input;
    }
    if !current.is_empty() {
        close(current, size_so_far);
    }
    groups
}

/// The groups `pack` makes that fit `max_input_bytes`, in order, and the
/// partitions of those that do not. `pack` takes the most bytes on storage a
/// group may read.
///
/// When not everything fits, an unsorted group whose rewrite would not leave
/// fewer files is left out too: its output would be planned again by the next
/// clustering, so repeated calls would not come to an end. When there is no
/// other group, nothing is taken.
///
/// # Errors
///
/// [`CoreError::InvalidValue`] when there is something to gain and no group
/// fits.
fn fit_groups<'a>(
    pack: impl Fn(u64) -> Vec<PackedGroup<'a>>,
    max_input_bytes: Option<u64>,
    sorted: bool,
) -> Result<(Vec<PackedGroup<'a>>, BTreeSet<String>)> {
    let groups = pack(u64::MAX);
    let total: u64 = groups.iter().map(PackedGroup::input_bytes).sum();
    let limit = max_input_bytes.unwrap_or(u64::MAX);
    if total <= limit || !(sorted || groups.iter().any(PackedGroup::reduces_files)) {
        let taken = if total <= limit { groups } else { Vec::new() };
        return Ok((taken, BTreeSet::new()));
    }
    let mut remaining = limit;
    let mut left_out = BTreeSet::new();
    let mut taken = Vec::new();
    for group in pack(limit) {
        let bytes = group.input_bytes();
        if bytes <= remaining && (sorted || group.reduces_files()) {
            remaining -= bytes;
            taken.push(group);
        } else {
            left_out.insert(group.partition.to_string());
        }
    }
    if taken.is_empty() {
        return Err(CoreError::InvalidValue(format!(
            "no group of small files fits max_input_bytes {limit}, of {total} bytes to cluster; \
             raise the limit, or cluster with a distributed engine"
        )));
    }
    Ok((taken, left_out))
}

/// The clustering plan of `snapshot`, or `None` when no file group is to be
/// clustered (Java `PartitionAwareClusteringPlanStrategy.generateClusteringPlan`).
/// A group reads at most `max_group_bytes` of base files, unless one file is
/// larger.
///
/// The partitions `options` leaves out are recorded as
/// `missingSchedulePartitions`, which the next clustering, of any engine,
/// takes up.
///
/// # Errors
///
/// [`CoreError::InvalidValue`] for options no plan can carry, and when no
/// group fits [`ClusteringOptions::max_input_bytes`].
pub(crate) fn build_clustering_plan(
    snapshot: &ClusteringSnapshot,
    options: &ClusteringOptions,
    max_group_bytes: i64,
) -> Result<Option<ClusteringPlan>> {
    options.validate()?;
    let signed = |bytes: u64| i64::try_from(bytes).unwrap_or(i64::MAX);
    let small_file_bytes = signed(options.small_file_bytes);
    let target_file_bytes = signed(options.target_file_bytes);

    let base_path = snapshot.base_path.trim_end_matches('/');
    let mut missing: BTreeSet<String> = BTreeSet::new();
    let partitions: BTreeSet<&String> = match &options.partitions {
        None => snapshot.window_partitions.iter().collect(),
        Some(selected) => {
            let selected: BTreeSet<&String> = selected.iter().collect();
            missing.extend(
                snapshot
                    .window_partitions
                    .iter()
                    .filter(|partition| !selected.contains(partition))
                    .cloned(),
            );
            selected
        }
    };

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
        let small = base_file_size(slice).unwrap_or(0) < small_file_bytes;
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

    let pack = |max_input_bytes: u64| -> Vec<PackedGroup<'_>> {
        partitions
            .iter()
            .filter_map(|partition| by_partition.get(partition.as_str()).map(|s| (partition, s)))
            .flat_map(|(partition, slices)| {
                pack_partition(
                    partition,
                    slices.clone(),
                    max_group_bytes,
                    max_input_bytes,
                    target_file_bytes,
                )
            })
            .collect()
    };
    let (groups, left_out) = fit_groups(
        pack,
        options.max_input_bytes,
        !options.sort_columns.is_empty(),
    )?;
    if groups.is_empty() {
        return Ok(None);
    }
    missing.extend(left_out);

    let mut strategy_params = BTreeMap::new();
    if !options.sort_columns.is_empty() {
        strategy_params.insert(SORT_COLUMNS.to_string(), options.sort_columns.join(","));
    }
    Ok(Some(ClusteringPlan {
        input_groups: Some(
            groups
                .iter()
                .map(|group| group.to_plan(base_path))
                .collect(),
        ),
        strategy: Some(ClusteringStrategy {
            strategy_class_name: Some(EXECUTION_STRATEGY.to_string()),
            strategy_params: Some(strategy_params),
            version: Some(1),
        }),
        extra_metadata: Some(BTreeMap::new()),
        version: Some(ClusteringPlan::VERSION_1),
        preserve_hoodie_metadata: Some(true),
        missing_schedule_partitions: Some(missing.into_iter().collect()),
    }))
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
    /// What the plan strategy reads of `table` now. One listing of the active
    /// timeline gives the latest file slices and the pending table services, so
    /// a clustering that completed since the handle was opened is seen by both.
    ///
    /// `instant_time` is the instant the plan would be scheduled at, which
    /// bounds the incremental window.
    ///
    /// # Errors
    ///
    /// [`CoreError::Unsupported`] for a table with bootstrap skeleton base
    /// files, whose bootstrap sources are not read; otherwise when the file
    /// slices, the timeline or a pending plan cannot be read.
    pub(crate) async fn from_table(table: &mut Table, instant_time: &str) -> Result<Self> {
        let base_path: String = table
            .hudi_configs
            .get_or_default(HudiTableConfig::BasePath)
            .into();
        let listing = table.timeline.list_active_timeline().await?;
        let names: HashSet<String> = listing.files.iter().map(|f| f.name.clone()).collect();
        let names: HashSet<&str> = names.iter().map(String::as_str).collect();
        let pending_instants = timeline_listing(&listing.files).pending;
        table
            .timeline
            .reload_completed_commits_from(Some(listing))
            .await?;
        table.clear_read_caches();
        let table = &*table;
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
        let mut excluded_file_groups = HashSet::new();
        let dir = timeline_dir(table);
        for pending in pending_instants {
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
                    }
                }
                _ => {}
            }
        }

        let last_completed = last_completed_clustering(table, &names).await?;
        let window = match &last_completed {
            Some((instant, plan)) => {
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
            None => None,
        };
        let window_partitions = match window {
            Some(window) => window,
            None => table.all_partition_paths().await?,
        };

        Ok(Self {
            // Readers of the plan take its paths literally.
            base_path: crate::storage::util::literal_base_uri(&base_path),
            file_slices,
            window_partitions,
            excluded_file_groups,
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
    instant_time: &str,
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
                && instant.requested_time.as_str() >= instant_time)
        {
            continue;
        }
        let (completed, metadata) = completion_and_metadata(table, instant).await?;
        if completed.as_str() < left || completed.as_str() >= instant_time {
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

impl Table {
    /// The clustering plan of this table now, without writing it; `None` when
    /// no file group is to be clustered.
    ///
    /// The plan rewrites small file groups together, a partition at a time,
    /// into files of about [`ClusteringOptions::target_file_bytes`]. File
    /// groups under a pending compaction or clustering are left out. This
    /// reloads the table's timeline.
    ///
    /// # Errors
    ///
    /// [`CoreError::InvalidValue`] for a zero target file size, a sort column
    /// that is empty or holds a comma, and when no group fits
    /// [`ClusteringOptions::max_input_bytes`]; [`CoreError::Unsupported`] for a
    /// table with a consistent hashing bucket index or bootstrap skeleton base
    /// files; and errors reading the timeline, a pending plan or the file
    /// slices.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example() -> hudi_core::error::Result<()> {
    /// use hudi_core::table::{ClusteringOptions, Table};
    ///
    /// let mut table = Table::new("/tmp/trips").await?;
    /// let options = ClusteringOptions {
    ///     sort_columns: vec!["city".to_string()],
    ///     ..Default::default()
    /// };
    /// if let Some(plan) = table.plan_clustering(&options).await? {
    ///     println!("{} groups", plan.input_groups.unwrap_or_default().len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn plan_clustering(
        &mut self,
        options: &ClusteringOptions,
    ) -> Result<Option<ClusteringPlan>> {
        // The instant the plan would be stored at, which bounds the
        // incremental window on the right.
        let instant_time = crate::write::append::generate_instant_time(
            &crate::write::metadata::timeline_timezone(&self.hudi_configs),
        )
        .await;
        check_options(self, options).await?;
        plan_clustering_at(self, &instant_time, options).await
    }
}

/// [`Table::plan_clustering`] for the clustering instant `instant_time`, with
/// options [`check_options`] accepted.
pub(crate) async fn plan_clustering_at(
    table: &mut Table,
    instant_time: &str,
    options: &ClusteringOptions,
) -> Result<Option<ClusteringPlan>> {
    let snapshot = ClusteringSnapshot::from_table(table, instant_time).await?;
    build_clustering_plan(&snapshot, options, MAX_GROUP_BYTES)
}
