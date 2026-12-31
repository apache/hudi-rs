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

//! Clustering in the steps of Java's table service client.
//!
//! [`schedule_clustering`] plans under the table lock and stores the plan in a
//! `.clustering.requested` instant, as Java's `ClusteringPlanActionExecutor`
//! does on timeline layout 2.
//! [`run_clustering`] runs a requested plan, whichever engine scheduled it, as
//! Java's `SparkSortAndSizeExecutionStrategy` does: it moves the instant to
//! inflight, reads each planned file slice merged, sorts each group's rows by
//! the plan's sort columns, writes them into the plan's number of new file
//! groups and completes the instant as a `replacecommit` that replaces the
//! planned file groups. A clustering a crash left inflight is rolled back and
//! reverted to requested first, then runs again from the same plan.

use super::*;
use crate::file_group::file_slice::FileSlice;
use crate::metadata::clustering::{ClusteringPlan, ClusteringSliceInfo};
use crate::storage::file_metadata::FileMetadata;
use crate::write::clustering::{
    ClusteringOptions, MAX_GROUP_BYTES, SORT_COLUMNS, check_configs, check_options,
    plan_clustering_at,
};
use crate::write::markers::Marker;

/// Result of a clustering.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClusteringResult {
    /// Requested time of the clustering's instant, or `None` when no
    /// clustering was completed.
    pub requested_time: Option<String>,
    /// Completion time of its `replacecommit`.
    pub completion_time: Option<String>,
    /// File groups the clustering replaced.
    pub num_replaced_file_groups: usize,
    /// File groups it wrote.
    pub num_new_file_groups: usize,
    /// Rows written to the new file groups.
    pub num_writes: usize,
}

/// The execution strategies whose rewrite this module implements: Java's
/// default and the Java engine's equivalent.
const SORT_AND_SIZE_STRATEGIES: [&str; 2] = [
    "org.apache.hudi.client.clustering.run.strategy.SparkSortAndSizeExecutionStrategy",
    "org.apache.hudi.client.clustering.run.strategy.JavaSortAndSizeExecutionStrategy",
];

/// Refuse a clustering this crate cannot run on `table`.
fn ensure_clusterable(table: &Table) -> Result<()> {
    if table.is_mor() {
        ensure_mor_merge_supported(table)?;
        ensure_merging_reader_version(table, "clustering")?;
    }
    // The rewrite keeps each row's meta fields, as Java's plans ask
    // (`preserveHoodieMetadata`); a table that does not populate them has
    // none to keep and keys its rows another way.
    if !populates_meta_fields(&table.hudi_configs) {
        return Err(CoreError::Unsupported(
            "clustering a table with hoodie.populate.meta.fields=false is not yet implemented"
                .to_string(),
        ));
    }
    Ok(())
}

/// [`Table::schedule_clustering`].
pub(crate) async fn schedule_clustering(
    table: &mut Table,
    options: &ClusteringOptions,
) -> Result<Option<String>> {
    ensure_clusterable(table)?;
    table.reload_timeline_for_clustering().await?;
    // A plan no run could take would be skipped by every run, so its options
    // are refused before anything is stored.
    check_options(table, options).await?;
    let scheduled = schedule(table, options).await?;
    // Nothing runs the plan yet, and a live heartbeat would hold off the run
    // that takes it up; Java keeps none for a requested clustering.
    if let Some(instant) = &scheduled {
        table.stop_holding(instant).await;
    }
    Ok(scheduled)
}

/// Java `ClusteringPlanActionExecutor`: under the table lock, mint the
/// instant, plan for it from the timeline listed now and store the plan.
/// `None`, with no instant stored, when nothing is to be clustered.
///
/// The plan leaves out the file groups of pending compactions and
/// clusterings, and its incremental window ends at the instant, so both the
/// listing and the minting happen under the lock: a plan made from an older
/// listing could read a file group another service planned since.
pub(super) async fn schedule(
    table: &mut Table,
    options: &ClusteringOptions,
) -> Result<Option<String>> {
    let schedule = crate::write::table_service::lock_for_schedule(table).await?;
    let instant = schedule.new_instant_time(table).await;
    let Some(plan) = plan_clustering_at(table, &instant, options).await? else {
        return Ok(None);
    };
    schedule
        .request(
            table,
            &instant,
            Action::Clustering,
            plan.to_requested_avro_bytes()?,
        )
        .await?;
    Ok(Some(instant))
}

/// Java's inline clustering (`runAnyPendingClustering`, then
/// `inlineClustering`): finish any rollback of a clustering whose plan is
/// gone, run the pending clusterings oldest first, leaving one that another
/// handle or process runs and one this build cannot run, then schedule one and
/// run it. Returns the result of the latest clustering run.
///
/// `max_input_bytes` of `options` is what all of them read between them: a
/// pending plan over what is left stays pending.
pub(crate) async fn cluster_table(
    table: &mut Table,
    options: &ClusteringOptions,
) -> Result<ClusteringResult> {
    ensure_clusterable(table)?;
    table.reload_timeline_for_clustering().await?;
    check_options(table, options).await?;
    let mut result = ClusteringResult::default();
    let outcome = cluster_pending_then_new(table, options.clone(), &mut result).await;
    if let (Err(_), Some(completed)) = (&outcome, &result.requested_time) {
        log::warn!("clustering {completed} completed before a later one failed");
    }
    outcome.map(|()| result)
}

/// The body of [`cluster_table`]; `result` is that of the latest clustering
/// completed, also when a later one fails.
async fn cluster_pending_then_new(
    table: &mut Table,
    mut options: ClusteringOptions,
    result: &mut ClusteringResult,
) -> Result<()> {
    crate::write::rollback::resume_orphaned_clustering_rollbacks(table).await?;
    // The listing only orders the candidates: each is claimed again before it
    // runs, since another runner may take one meanwhile.
    for instant in crate::write::rollback::pending_clusterings(table).await? {
        let limit = options.max_input_bytes;
        if let Some((ran, input_bytes)) =
            run_pending(table, &instant, Claim::Pending, limit, true).await?
        {
            *result = ran;
            options.max_input_bytes = limit.map(|limit| limit.saturating_sub(input_bytes));
        }
    }
    let scheduled = match schedule(table, &options).await {
        // The pending clusterings left no room for another group.
        Err(CoreError::InvalidValue(reason)) if result.requested_time.is_some() => {
            log::info!("no clustering is scheduled after the pending ones: {reason}");
            None
        }
        scheduled => scheduled?,
    };
    if let Some(instant) = scheduled
        && let Some((ran, _)) = run_pending(table, &instant, Claim::Scheduled, None, true).await?
    {
        *result = ran;
    }
    Ok(())
}

/// [`Table::run_clustering`].
pub(crate) async fn run_clustering(
    table: &mut Table,
    instant: &str,
    max_input_bytes: Option<u64>,
) -> Result<ClusteringResult> {
    ensure_clusterable(table)?;
    check_configs(table)?;
    table.reload_timeline_for_clustering().await?;
    run_pending(table, instant, Claim::Pending, max_input_bytes, false)
        .await?
        .map(|(ran, _)| ran)
        .ok_or_else(|| CoreError::Write(format!("clustering {instant} was not run")))
}

/// How a run comes to hold its clustering instant.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Claim {
    /// This handle just scheduled it and holds its heartbeat since.
    Scheduled,
    /// It was pending when listed, so it is claimed under the table lock.
    Pending,
}

/// Java `cluster(instant)`: claim the clustering, revert it to requested when
/// a crash left it inflight, then run its plan. With `skip_unrunnable`, a
/// clustering another runner holds, one that is no longer pending, and a plan
/// this build cannot run or that reads more than `max_input_bytes` are logged
/// and give `None`; without, they fail the call. Returns the result with the
/// bytes on storage the plan read.
async fn run_pending(
    table: &mut Table,
    instant: &str,
    claim: Claim,
    max_input_bytes: Option<u64>,
    skip_unrunnable: bool,
) -> Result<Option<(ClusteringResult, u64)>> {
    if claim == Claim::Pending {
        match crate::write::rollback::claim_pending_clustering(table, instant).await {
            Ok(()) => {}
            Err(refusal @ (CoreError::WriteConflict { .. } | CoreError::InvalidValue(_)))
                if skip_unrunnable =>
            {
                log::info!("pending clustering {instant} is not run here: {refusal}");
                return Ok(None);
            }
            Err(error) => return Err(error),
        }
    }
    // Like Java's default conflict resolution strategy, whose
    // `isPreCommitRequired` is false, a clustering is not checked against the
    // commits that completed since it was planned: writers into its file
    // groups are refused instead (`PendingClustering`).
    let result = run_claimed(table, instant, max_input_bytes, skip_unrunnable).await;
    // As for a compaction: the heartbeat of a clustering that failed stops, so
    // the next run may roll it back at once, unless another runner holds it.
    if !matches!(result, Ok(Some(_))) {
        table.stop_holding(instant).await;
    }
    result
}

async fn run_claimed(
    table: &mut Table,
    instant: &str,
    max_input_bytes: Option<u64>,
    skip_unrunnable: bool,
) -> Result<Option<(ClusteringResult, u64)>> {
    let storage = table.file_system_view.storage.clone();
    let requested = crate::write::requested_instant(instant, &Action::Clustering)?
        .relative_path_with_base(&timeline_dir(table))?;
    let plan = ClusteringPlan::from_requested_avro_bytes(&storage.get_file_data(&requested).await?)
        .map_err(|e| {
            CoreError::Timeline(format!(
                "cannot read the plan of clustering {instant} in '{requested}': {e}"
            ))
        })?
        .ok_or_else(|| {
            CoreError::Timeline(format!(
                "'{requested}' holds no clustering plan for clustering {instant}"
            ))
        })?;
    // Checked before the revert, so a plan this build cannot run keeps what
    // was written for it, for a runner that can.
    let runnable = match planned_groups(table, instant, &plan, max_input_bytes).await {
        Ok(runnable) => runnable,
        Err(
            CoreError::Unsupported(reason)
            | CoreError::FileGroup(reason)
            | CoreError::InvalidValue(reason),
        ) if skip_unrunnable => {
            log::warn!("pending clustering {instant} is skipped and stays pending: {reason}");
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    crate::write::rollback::revert_clustering_to_requested(table, instant).await?;
    table.timeline.reload_completed_commits().await?;
    table.clear_read_caches();
    let input_bytes = runnable.input_bytes;
    let ran = execute_clustering(table, instant, &plan, runnable).await?;
    Ok(Some((ran, input_bytes)))
}

/// One planned group: the slices it reads, all of one partition, and how
/// many file groups it writes.
struct PlannedGroup {
    partition: String,
    slices: Vec<FileSlice>,
    num_output_file_groups: usize,
}

impl PlannedGroup {
    /// Bytes on storage of the files the group reads.
    fn input_bytes(&self) -> u64 {
        self.slices.iter().map(FileSlice::total_size_bytes).sum()
    }
}

/// How `plan` is run: its sort columns and each group's file slices, with
/// their files sized from storage. Refused with [`CoreError::Unsupported`]
/// for an execution strategy, sort column or slice this build cannot run, with
/// [`CoreError::FileGroup`] for a slice whose files are gone, and with
/// [`CoreError::InvalidValue`] when they hold more than `max_input_bytes`.
async fn planned_groups(
    table: &Table,
    instant: &str,
    plan: &ClusteringPlan,
    max_input_bytes: Option<u64>,
) -> Result<RunnablePlan> {
    let refusal = |reason: String| {
        CoreError::Unsupported(format!("clustering {instant} cannot run: {reason}"))
    };
    let strategy = plan.strategy.clone().unwrap_or_default();
    let class = strategy.strategy_class_name.as_deref().unwrap_or_default();
    if !SORT_AND_SIZE_STRATEGIES.contains(&class) {
        return Err(refusal(format!(
            "its execution strategy '{class}' is not implemented; only the sort and size \
             strategy is"
        )));
    }
    let sort_columns: Vec<String> = strategy
        .strategy_params
        .as_ref()
        .and_then(|params| params.get(SORT_COLUMNS))
        .map(|columns| {
            columns
                .split(',')
                .map(str::trim)
                .filter(|column| !column.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let context = format!("clustering {instant} cannot run");
    let sort_columns = resolve_sort_columns(table, &sort_columns, &context).await?;
    let storage = table.file_system_view.storage.clone();
    let mut sizes: HashMap<String, HashMap<String, u64>> = HashMap::new();
    let mut groups = Vec::new();
    for group in plan.input_groups.iter().flatten() {
        let infos = group.slices.as_deref().unwrap_or_default();
        let Some(partition) = infos
            .first()
            .map(|info| info.partition_path.clone().unwrap_or_default())
        else {
            continue;
        };
        let mut slices = Vec::with_capacity(infos.len());
        for info in infos {
            if info.partition_path.clone().unwrap_or_default() != partition {
                return Err(refusal(format!(
                    "a group reads partitions '{partition}' and '{}'",
                    info.partition_path.clone().unwrap_or_default()
                )));
            }
            if let std::collections::hash_map::Entry::Vacant(entry) = sizes.entry(partition.clone())
            {
                let listed = storage
                    .list_files((!partition.is_empty()).then_some(partition.as_str()))
                    .await?;
                entry.insert(listed.into_iter().map(|f| (f.name, f.size)).collect());
            }
            slices.push(planned_slice(
                instant,
                info,
                &partition,
                &sizes[&partition],
            )?);
        }
        let num_output_file_groups = group.num_output_file_groups.unwrap_or(1).max(1) as usize;
        groups.push(PlannedGroup {
            partition,
            slices,
            num_output_file_groups,
        });
    }
    let input_bytes = groups.iter().map(PlannedGroup::input_bytes).sum();
    if let Some(limit) = max_input_bytes
        && input_bytes > limit
    {
        return Err(CoreError::InvalidValue(format!(
            "clustering {instant} reads {input_bytes} bytes, over max_input_bytes {limit}; \
             raise the limit, or run it with a distributed engine"
        )));
    }
    Ok(RunnablePlan {
        groups,
        sort_columns,
        input_bytes,
    })
}

/// The table's columns that `columns` name.
///
/// # Errors
///
/// [`CoreError::Unsupported`], starting with `context`, for one that names no
/// single top-level column; and errors reading the table's schema.
pub(crate) async fn resolve_sort_columns(
    table: &Table,
    columns: &[String],
    context: &str,
) -> Result<Vec<String>> {
    if columns.is_empty() {
        return Ok(Vec::new());
    }
    let schema = table.data_schema_for_read().await?;
    columns
        .iter()
        .map(|column| {
            resolve_sort_column(&schema, column)
                .map_err(|reason| CoreError::Unsupported(format!("{context}: {reason}")))
        })
        .collect()
}

/// The table column the plan's sort column `column` names, resolved as
/// Spark resolves `new Column(name)` with its default
/// `spark.sql.caseSensitive=false`: case-insensitively, and a dotted name as a
/// nested field, which is not implemented here.
pub(super) fn resolve_sort_column(
    schema: &arrow_schema::Schema,
    column: &str,
) -> std::result::Result<String, String> {
    if column.contains('.') {
        return Err(format!(
            "its sort column '{column}' names a nested field, which is not implemented; \
             only top-level columns are"
        ));
    }
    let mut matched = schema
        .fields()
        .iter()
        .filter(|field| field.name().eq_ignore_ascii_case(column))
        .map(|field| field.name().clone());
    match (matched.next(), matched.next()) {
        (Some(name), None) => Ok(name),
        (Some(first), Some(second)) => Err(format!(
            "its sort column '{column}' is ambiguous between columns '{first}' and '{second}'"
        )),
        (None, _) => Err(format!(
            "its sort column '{column}' is not a column of the table"
        )),
    }
}

/// What [`planned_groups`] found runnable in a plan.
struct RunnablePlan {
    groups: Vec<PlannedGroup>,
    /// The plan's sort columns, named as the table's columns are.
    sort_columns: Vec<String>,
    /// Bytes on storage of the files the plan reads.
    input_bytes: u64,
}

/// The file slice `info` names, with its files sized from `listed`.
fn planned_slice(
    instant: &str,
    info: &ClusteringSliceInfo,
    partition: &str,
    listed: &HashMap<String, u64>,
) -> Result<FileSlice> {
    let file_id = info.file_id.as_deref().unwrap_or_default();
    if let Some(bootstrap) = info
        .bootstrap_file_path
        .as_deref()
        .filter(|p| !p.is_empty())
    {
        return Err(CoreError::Unsupported(format!(
            "clustering {instant} cannot run: file group {file_id} reads bootstrap file \
             '{bootstrap}'"
        )));
    }
    // Java writes absolute paths; the slice is named by file names.
    let name = |path: &str| path.rsplit('/').next().unwrap_or_default().to_string();
    let base = name(info.data_file_path.as_deref().unwrap_or_default());
    let logs: Vec<String> = info
        .delta_file_paths
        .iter()
        .flatten()
        .map(|path| name(path))
        .collect();
    let mut slice = FileSlice::from_file_names(partition, &base, &logs)?;
    if slice.file_id() != file_id {
        return Err(CoreError::FileGroup(format!(
            "clustering {instant} plans file group {file_id} with files of file group '{}'",
            slice.file_id()
        )));
    }
    let sized = |name: String| {
        let size = listed.get(&name).copied().ok_or_else(|| {
            CoreError::FileGroup(format!(
                "clustering {instant} plans '{}', which is not on storage",
                relative_data_path(partition, &name)
            ))
        })?;
        Ok::<_, CoreError>(FileMetadata::new(name, size))
    };
    if let Some(base) = slice.base_file.as_mut() {
        base.file_metadata = Some(sized(base.file_name())?);
    }
    slice.log_files = std::mem::take(&mut slice.log_files)
        .into_iter()
        .map(|mut log| {
            log.file_metadata = Some(sized(log.file_name())?);
            Ok(log)
        })
        .collect::<Result<_>>()?;
    Ok(slice)
}

/// A file a group's rewrite writes.
#[derive(Clone)]
struct OutputFile {
    file_id: String,
    name: String,
    /// The write task number in its name, unique within the clustering.
    task: u32,
}

/// What a group's rewrite wrote to one of its output files.
struct WrittenFile {
    partition: String,
    file_id: String,
    name: String,
    size: i64,
    num_rows: usize,
    ranges: Option<Vec<crate::metadata::table::column_stats::ColumnRangeStats>>,
}

/// What every group's rewrite reads and writes with.
#[derive(Clone)]
struct RewriteCtx {
    table: Table,
    instant: String,
    reader: std::sync::Arc<crate::file_group::reader::FileGroupReader>,
    props: parquet::file::properties::WriterProperties,
    bloom: Option<crate::bloom::BloomFilterConfig>,
    collect_ranges: bool,
    sort_columns: Vec<String>,
    /// `Some(instant)` when the plan does not preserve the rows' meta fields,
    /// so their commit time and sequence number are the clustering's.
    restamp: Option<String>,
}

/// Run the requested clustering `instant` over `groups`: move it to
/// inflight, rewrite each group into its new file groups, and complete it as
/// a `replacecommit` (Java `SparkSortAndSizeExecutionStrategy` and
/// `completeClustering`).
///
/// A failure leaves the instant inflight with its markers, for the next run
/// to roll back what it wrote and revert it to requested, as Java does.
async fn execute_clustering(
    table: &mut Table,
    instant: &str,
    plan: &ClusteringPlan,
    runnable: RunnablePlan,
) -> Result<ClusteringResult> {
    let RunnablePlan {
        groups,
        sort_columns,
        input_bytes: _,
    } = runnable;
    crate::write::table_service::start(table, instant, Action::Clustering).await?;
    let storage = table.file_system_view.storage.clone();
    // Reader version 1, which a copy-on-write table may set, returns each base
    // file's own columns, so files of different schemas would not concatenate.
    // Version 2 returns the table's.
    let options = Table::read_options_for_write().with_hudi_option(
        crate::config::read::HudiReadConfig::FileGroupReaderVersion.as_ref(),
        "2",
    );
    let reader = table
        .create_file_group_reader_with_options(Some(&options), std::iter::empty::<(&str, String)>())
        .await?;
    let ctx = RewriteCtx {
        table: table.clone(),
        instant: instant.to_string(),
        reader: std::sync::Arc::new(reader),
        props: crate::write::file::parquet_writer_props(&table.hudi_configs),
        bloom: crate::write::file::base_file_bloom_filter_config(&table.hudi_configs),
        collect_ranges: is_column_stats_enabled(table),
        sort_columns,
        restamp: (plan.preserve_hoodie_metadata == Some(false)).then(|| instant.to_string()),
    };

    let schema = table.data_schema_for_read().await?;

    // Java's write token, `{task partition}-{stage}-{task attempt}`: a re-run
    // after a crash names its files apart from the crashed run's, which a
    // paused runner could otherwise overwrite or delete.
    let attempt = super::next_attempt_id();
    let mut markers = Vec::new();
    let mut outputs: Vec<Vec<OutputFile>> = Vec::with_capacity(groups.len());
    let mut task = 0u32;
    for group in &groups {
        let mut files = Vec::with_capacity(group.num_output_file_groups);
        for _ in 0..group.num_output_file_groups {
            let file_id = crate::write::new_file_id();
            let name = format!("{file_id}_{task}-0-{attempt}_{instant}.parquet");
            markers.push(Marker::create(&group.partition, &name));
            files.push(OutputFile {
                file_id,
                name,
                task,
            });
            task += 1;
        }
        outputs.push(files);
    }
    // Every output's marker is stored before any data file, so a crash leaves
    // nothing a rollback from the markers does not find. A group with fewer
    // rows than outputs leaves some unwritten, which the rollback skips.
    crate::write::markers::write_attempt_markers(storage.as_ref(), instant, attempt, &markers)
        .await?;

    // Every file a group may have stored, whichever group fails.
    let planned_paths: Vec<String> = groups
        .iter()
        .zip(&outputs)
        .flat_map(|(group, files)| {
            files
                .iter()
                .map(|file| relative_data_path(&group.partition, &file.name))
        })
        .collect();

    let mut replaced_paths = Vec::new();
    let mut partition_to_replace_file_ids: HashMap<String, Vec<String>> = HashMap::new();
    let mut tasks = Vec::with_capacity(groups.len());
    for (group, files) in groups.into_iter().zip(outputs) {
        for slice in &group.slices {
            partition_to_replace_file_ids
                .entry(group.partition.clone())
                .or_default()
                .push(slice.file_id().to_string());
            replaced_paths.extend(slice.base_file_relative_path()?);
            for log in &slice.log_files {
                replaced_paths.push(slice.log_file_relative_path(log)?);
            }
        }
        let weight = group_weight(group.input_bytes());
        tasks.push((weight, rewrite_group_task(ctx.clone(), group, files)));
    }
    let num_replaced_file_groups = partition_to_replace_file_ids.values().map(Vec::len).sum();
    let parallelism = crate::write::write_task_parallelism(table);
    let results = run_within_budget(tasks, GROUP_BUDGET_KIB, parallelism).await;

    let mut written = Vec::new();
    let mut failure = None;
    for result in results {
        match result {
            Ok(files) => written.extend(files),
            Err(error) => {
                failure.get_or_insert(error);
            }
        }
    }
    if let Some(error) = failure {
        return Err(failed_run(table, instant, &planned_paths, error).await);
    }

    let mut additions = Vec::new();
    let mut stats = Vec::new();
    let mut stats_updates = Vec::new();
    let mut written_paths = Vec::new();
    let mut num_writes = 0usize;
    for file in &written {
        let path = relative_data_path(&file.partition, &file.name);
        written_paths.push(path.clone());
        additions.push((file.partition.clone(), file.name.clone(), file.size, false));
        if let Some(ranges) = file.ranges.clone() {
            stats_updates.push(crate::write::metadata::StatsFileUpdate {
                partition_path: file.partition.clone(),
                file_name: file.name.clone(),
                ranges,
            });
        }
        num_writes += file.num_rows;
        stats.push(HoodieWriteStat {
            file_id: Some(file.file_id.clone()),
            path: Some(path),
            prev_commit: Some("null".to_string()),
            num_writes: Some(file.num_rows as i64),
            num_deletes: Some(0),
            num_update_writes: Some(0),
            num_inserts: Some(file.num_rows as i64),
            total_write_bytes: Some(file.size),
            total_write_errors: Some(0),
            partition_path: Some(file.partition.clone()),
            file_size_in_bytes: Some(file.size),
            num_updates: Some(0),
            ..Default::default()
        });
    }
    // Keys move to the new file groups; Java reads them back from the new
    // base files (`convertMetadataToRecordIndexRecords`), as this does.
    let (record_index_inserts, record_index) =
        match crate::write::metadata::record_index_updates_from_base_files(table, instant, &stats)
            .await
        {
            Ok(updates) => updates,
            Err(error) => {
                // A runner that overtook this one rolls back its files, so a
                // file gone here may be that rather than a failed read.
                return Err(failed_run(table, instant, &planned_paths, error).await);
            }
        };
    let commit_bytes = match crate::write::commit_metadata_bytes(
        table,
        "CLUSTER",
        crate::write::stats_by_partition(stats),
        Some(partition_to_replace_file_ids),
        &schema,
    ) {
        Ok(commit_bytes) => commit_bytes,
        Err(error) => return Err(failed_run(table, instant, &planned_paths, error).await),
    };
    let completed = crate::write::table_service::complete(
        table,
        instant,
        Action::Clustering,
        Action::ReplaceCommit,
        commit_bytes,
        &schema,
        crate::write::MetadataTableUpdates {
            files: additions,
            record_index,
            record_index_inserts,
            record_index_stats: None,
            column_stats: stats_updates,
            // The replaced file groups stay listed until a clean removes them,
            // as in Java: readers leave them out by the replacecommit.
            replaced_paths,
            metadata_commit_fenced: false,
        },
        &written_paths,
    )
    .await?;
    Ok(ClusteringResult {
        requested_time: Some(instant.to_string()),
        completion_time: completed.completion_time,
        num_replaced_file_groups,
        num_new_file_groups: written.len(),
        num_writes,
    })
}

/// What a run of clustering `instant` that failed with `error`, after its
/// groups' rewrites ended, fails with: `error` while the instant is still this
/// runner's, whose markers the next run rolls its files back from.
///
/// A runner that overtook this one has rolled back from those markers and
/// deleted them, so nothing else would remove a file stored since. Unless the
/// instant is known to be this runner's, `planned_paths` are removed here, and
/// a refusal is returned.
async fn failed_run(
    table: &Table,
    instant: &str,
    planned_paths: &[String],
    error: CoreError,
) -> CoreError {
    let refusal = crate::write::table_service::ensure_still_inflight(
        table,
        instant,
        &Action::Clustering,
        planned_paths,
        false,
    )
    .await;
    match refusal {
        Ok(()) => error,
        Err(refusal @ CoreError::WriteConflict { .. }) => {
            log::warn!("clustering {instant} failed before it was refused: {error}");
            refusal
        }
        Err(check) => {
            log::warn!("whether another runner holds clustering {instant} is unknown: {check}");
            error
        }
    }
}

const KIB: u64 = 1024;
/// The KiB of files on storage that the groups rewritten at once read between
/// them.
///
/// A group is held in memory whole while it is sorted, where Java spreads its
/// groups' jobs over executors. So the groups at once read at most what a plan
/// lets one group read; a larger group runs alone.
const GROUP_BUDGET_KIB: u32 = (MAX_GROUP_BYTES as u64 / KIB) as u32;

/// The share of [`GROUP_BUDGET_KIB`] a group reading `input_bytes` takes while
/// it is rewritten: at least one, at most all of it.
pub(super) fn group_weight(input_bytes: u64) -> u32 {
    input_bytes
        .div_ceil(KIB)
        .clamp(1, u64::from(GROUP_BUDGET_KIB)) as u32
}

/// Run `tasks`, at most `parallelism` at once, those running at once weighing
/// at most `budget` between them. Results come back in input order.
pub(super) async fn run_within_budget<T: Send + 'static>(
    tasks: Vec<(u32, futures::future::BoxFuture<'static, Result<T>>)>,
    budget: u32,
    parallelism: usize,
) -> Vec<Result<T>> {
    let admitted = std::sync::Arc::new(tokio::sync::Semaphore::new(budget as usize));
    let tasks = tasks
        .into_iter()
        .map(|(weight, task)| {
            let admitted = admitted.clone();
            Box::pin(async move {
                let _admitted = admitted
                    .acquire_many_owned(weight)
                    .await
                    .map_err(|e| CoreError::Write(format!("clustering group not admitted: {e}")))?;
                task.await
            }) as futures::future::BoxFuture<'static, Result<T>>
        })
        .collect();
    crate::write::run_write_tasks(tasks, parallelism).await
}

/// Rewrite one group: read each of its slices merged, as the file group
/// reader serves a snapshot, sort the rows by the sort columns, and write them
/// in contiguous runs over the group's output files, as Java sorts then
/// coalesces into the plan's number of output groups.
fn rewrite_group_task(
    ctx: RewriteCtx,
    group: PlannedGroup,
    files: Vec<OutputFile>,
) -> futures::future::BoxFuture<'static, Result<Vec<WrittenFile>>> {
    Box::pin(async move {
        let mut batches = Vec::with_capacity(group.slices.len());
        for slice in &group.slices {
            let batch = ctx
                .reader
                .read_file_slice(slice, &ReadOptions::new())
                .await?;
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
        let Some(first) = batches.first() else {
            return Ok(Vec::new());
        };
        let schema = first.schema();
        let aligned = batches
            .into_iter()
            .map(|batch| {
                crate::write::align_batch_to_schema(&batch, &schema).ok_or_else(|| {
                    CoreError::Schema(format!(
                        "the file slices of a clustering group in partition '{}' have \
                         schemas that do not align",
                        group.partition
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let order = sort_order(&aligned, &ctx.sort_columns)?;
        let total: usize = aligned.iter().map(RecordBatch::num_rows).sum();
        let per_file = total.div_ceil(files.len());
        let mut written = Vec::new();
        for (index, file) in files.into_iter().enumerate() {
            let start = index * per_file;
            if start >= total {
                break;
            }
            let num_rows = per_file.min(total - start);
            let mut chunks = Vec::with_capacity(num_rows.div_ceil(CHUNK_ROWS));
            let mut first_row = 0;
            for chunk in rows_in_order(&aligned, order.as_ref(), start, num_rows)? {
                let rows = chunk.num_rows();
                // Numbered per output file, as each Spark task numbers what it
                // writes: `{instant}_{task}_{n}`.
                let chunk = match &ctx.restamp {
                    Some(instant) => {
                        let all = BooleanArray::from(vec![true; rows]);
                        restamp_matched_rows_of_task(&chunk, &all, instant, file.task, first_row)?
                    }
                    None => chunk,
                };
                chunks.push(restamp_file_name(&chunk, &file.name)?);
                first_row += rows;
            }
            let encoded = crate::write::file::encode_parquet(
                ctx.props.clone(),
                ctx.bloom,
                chunks,
                ctx.collect_ranges,
            )
            .await?;
            let size = encoded.bytes.len() as i64;
            let ranges = encoded.column_ranges.clone();
            // A runner another one overtook adds no file: that runner has
            // rolled back what this one's markers name already.
            ctx.table.ensure_holds(&ctx.instant)?;
            let storage = &ctx.table.file_system_view.storage;
            storage
                .put_file(
                    &relative_data_path(&group.partition, &file.name),
                    encoded.bytes,
                )
                .await?;
            written.push(WrittenFile {
                partition: group.partition.clone(),
                file_id: file.file_id,
                name: file.name,
                size,
                num_rows,
                ranges,
            });
        }
        Ok(written)
    })
}

/// The most rows in one batch of a group's output. A group's rows are never in
/// one batch: its strings can pass the 2 GiB one array holds.
pub(super) const CHUNK_ROWS: usize = 8 * 1024;

/// The order of the rows of `batches`, counted through all of them, by
/// `columns`, ascending with nulls first as Spark sorts; `None`, the order they
/// are in, without sort columns.
pub(super) fn sort_order(
    batches: &[RecordBatch],
    columns: &[String],
) -> Result<Option<arrow::array::UInt32Array>> {
    if columns.is_empty() {
        return Ok(None);
    }
    let sort_columns = columns
        .iter()
        .map(|column| {
            let parts = batches
                .iter()
                .map(|batch| {
                    // Resolved against the table's columns before the run started.
                    let values = batch.column_by_name(column).ok_or_else(|| {
                        CoreError::Schema(format!(
                            "clustering sort column '{column}' is not a column of the rows read"
                        ))
                    })?;
                    // Offsets of 64 bits, as the column is in one array here.
                    Ok(match values.data_type() {
                        DataType::Utf8 => arrow::compute::cast(values, &DataType::LargeUtf8)?,
                        DataType::Binary => arrow::compute::cast(values, &DataType::LargeBinary)?,
                        _ => values.clone(),
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let parts: Vec<&dyn arrow::array::Array> = parts.iter().map(AsRef::as_ref).collect();
            Ok(arrow::compute::SortColumn {
                values: arrow::compute::concat(&parts)?,
                options: Some(arrow::compute::SortOptions {
                    descending: false,
                    nulls_first: true,
                }),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Some(arrow::compute::lexsort_to_indices(
        &sort_columns,
        None,
    )?))
}

/// Rows `start..start + len` of `batches` in `order`, in batches of at most
/// [`CHUNK_ROWS`].
pub(super) fn rows_in_order(
    batches: &[RecordBatch],
    order: Option<&arrow::array::UInt32Array>,
    start: usize,
    len: usize,
) -> Result<Vec<RecordBatch>> {
    // The first row of each batch, counted through all of them.
    let firsts: Vec<usize> = batches
        .iter()
        .scan(0, |next, batch| {
            let first = *next;
            *next += batch.num_rows();
            Some(first)
        })
        .collect();
    let locate = |row: usize| {
        let batch = firsts.partition_point(|first| *first <= row) - 1;
        (batch, row - firsts[batch])
    };
    let end = start + len;
    let mut chunks = Vec::new();
    let mut next = start;
    while next < end {
        let most = CHUNK_ROWS.min(end - next);
        let chunk = match order {
            Some(order) => {
                let refs: Vec<&RecordBatch> = batches.iter().collect();
                let rows: Vec<(usize, usize)> = order.values()[next..next + most]
                    .iter()
                    .map(|row| locate(*row as usize))
                    .collect();
                arrow_select::interleave::interleave_record_batch(&refs, &rows)?
            }
            None => {
                let (batch, row) = locate(next);
                batches[batch].slice(row, most.min(batches[batch].num_rows() - row))
            }
        };
        next += chunk.num_rows();
        chunks.push(chunk);
    }
    Ok(chunks)
}
