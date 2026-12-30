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
//! [`schedule_clustering`] plans with Java's default plan strategy under the
//! table lock and stores the plan in a `.clustering.requested` instant, as
//! Java's `ClusteringPlanActionExecutor` does on timeline layout 2.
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
    ClusteringPlanConfig, ClusteringSnapshot, SORT_COLUMNS, build_clustering_plan,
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

/// Java `hoodie.layout.optimize.strategy`, how sort columns order rows.
const LAYOUT_OPTIMIZE_STRATEGY: &str = "hoodie.layout.optimize.strategy";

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
pub(crate) async fn schedule_clustering(table: &mut Table) -> Result<Option<String>> {
    ensure_clusterable(table)?;
    // A plan stored with settings its run cannot read would be skipped by
    // every run, so they are refused before anything is stored.
    group_admission(table, 1)?;
    table.reload_timeline_for_clustering().await?;
    let scheduled = schedule(table).await?;
    // Nothing runs the plan yet, and a live heartbeat would hold off the run
    // that takes it up; Java keeps none for a requested clustering.
    if let Some(instant) = &scheduled {
        table.heartbeats.stop(instant).await;
    }
    Ok(scheduled)
}

/// Java `ClusteringPlanActionExecutor`: under the table lock, mint the
/// instant, plan for it from the timeline listed now and store the plan.
/// `None`, with no instant stored, when the strategy plans nothing.
///
/// The plan leaves out the file groups of pending compactions and
/// clusterings, and its incremental window ends at the instant, so both the
/// listing and the minting happen under the lock: a plan made from an older
/// listing could read a file group another service planned since.
pub(super) async fn schedule(table: &mut Table) -> Result<Option<String>> {
    let config = ClusteringPlanConfig::from_table(table)?;
    let schedule = crate::write::table_service::lock_for_schedule(table).await?;
    let instant = schedule.new_instant_time(table).await;
    let snapshot = ClusteringSnapshot::from_table(table, &config, Some(&instant)).await?;
    let Some(plan) = build_clustering_plan(&snapshot, &config) else {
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
pub(crate) async fn cluster_table(table: &mut Table) -> Result<ClusteringResult> {
    ensure_clusterable(table)?;
    group_admission(table, 1)?;
    table.reload_timeline_for_clustering().await?;
    crate::write::rollback::resume_orphaned_clustering_rollbacks(table).await?;
    let mut result = ClusteringResult::default();
    // The listing only orders the candidates: each is claimed again before it
    // runs, since another runner may take one meanwhile.
    for (instant, _) in
        crate::write::rollback::pending_table_services(table, &Action::Clustering).await?
    {
        if let Some(ran) = run_pending(table, &instant, Claim::Pending, true).await? {
            result = ran;
        }
    }
    if let Some(instant) = schedule(table).await?
        && let Some(ran) = run_pending(table, &instant, Claim::Scheduled, true).await?
    {
        result = ran;
    }
    Ok(result)
}

/// [`Table::run_clustering`].
pub(crate) async fn run_clustering(table: &mut Table, instant: &str) -> Result<ClusteringResult> {
    ensure_clusterable(table)?;
    table.reload_timeline_for_clustering().await?;
    run_pending(table, instant, Claim::Pending, false)
        .await?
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
/// this build cannot run are logged and give `None`; without, they fail the
/// call.
async fn run_pending(
    table: &mut Table,
    instant: &str,
    claim: Claim,
    skip_unrunnable: bool,
) -> Result<Option<ClusteringResult>> {
    let started_here = match claim {
        Claim::Scheduled => true,
        Claim::Pending => {
            match crate::write::rollback::claim_pending_table_service(
                table,
                instant,
                &Action::Clustering,
            )
            .await
            {
                Ok(started) => started,
                Err(refusal @ (CoreError::WriteConflict { .. } | CoreError::InvalidValue(_)))
                    if skip_unrunnable =>
                {
                    log::info!("pending clustering {instant} is not run here: {refusal}");
                    return Ok(None);
                }
                Err(error) => return Err(error),
            }
        }
    };
    // Like Java's default conflict resolution strategy, whose
    // `isPreCommitRequired` is false, a clustering is not checked against the
    // commits that completed since it was planned: writers into its file
    // groups are refused instead (`PendingClustering`).
    let result = run_claimed(table, instant, skip_unrunnable).await;
    // As for a compaction: the heartbeat of a clustering that failed stops, so
    // the next run may roll it back at once, unless another runner holds it.
    if started_here && !matches!(result, Ok(Some(_))) {
        table.heartbeats.stop_if_unexpired(instant).await;
    }
    result
}

async fn run_claimed(
    table: &mut Table,
    instant: &str,
    skip_unrunnable: bool,
) -> Result<Option<ClusteringResult>> {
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
    let runnable = match planned_groups(table, instant, &plan).await {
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
    execute_clustering(table, instant, &plan, runnable)
        .await
        .map(Some)
}

/// One planned group: the slices it reads, all of one partition, and how
/// many file groups it writes.
struct PlannedGroup {
    partition: String,
    slices: Vec<FileSlice>,
    num_output_file_groups: usize,
}

/// How `plan` is run: its sort columns and each group's file slices, with
/// their files sized from storage. Refused with [`CoreError::Unsupported`]
/// for an execution strategy, layout, sort column or slice this build cannot
/// run, with [`CoreError::FileGroup`] for a slice whose files are gone, and
/// with [`CoreError::InvalidValue`] for a clustering parallelism or group size
/// that does not parse.
async fn planned_groups(
    table: &Table,
    instant: &str,
    plan: &ClusteringPlan,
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
    let sorts = !sort_columns.is_empty();
    if let Some(layout) = table
        .hudi_configs
        .as_options()
        .get(LAYOUT_OPTIMIZE_STRATEGY)
        && sorts
        && !layout.trim().eq_ignore_ascii_case("linear")
    {
        return Err(refusal(format!(
            "{LAYOUT_OPTIMIZE_STRATEGY} '{layout}' is not implemented; only linear is"
        )));
    }
    let sort_columns = if sorts {
        let schema = table.data_schema_for_read().await?;
        sort_columns
            .iter()
            .map(|column| resolve_sort_column(&schema, column).map_err(refusal))
            .collect::<Result<Vec<_>>>()?
    } else {
        sort_columns
    };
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
    // Read here, before the instant moves to inflight, so a value that does
    // not parse leaves the plan requested rather than failing every run.
    let (parallelism, budget) = group_admission(table, groups.len())?;
    Ok(RunnablePlan {
        groups,
        sort_columns,
        parallelism,
        budget,
    })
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
    /// How many groups are rewritten at once, and the KiB of files on storage
    /// those groups read between them ([`group_admission`]).
    parallelism: usize,
    budget: u32,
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
    storage: std::sync::Arc<crate::storage::Storage>,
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
        parallelism,
        budget,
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
        storage: storage.clone(),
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
    let admitted = std::sync::Arc::new(tokio::sync::Semaphore::new(budget as usize));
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
        let weight = group_weight(&group, budget);
        let admitted = admitted.clone();
        let rewrite = rewrite_group_task(ctx.clone(), group, files);
        tasks.push(Box::pin(async move {
            let _admitted = admitted
                .acquire_many_owned(weight)
                .await
                .map_err(|e| CoreError::Write(format!("clustering group not admitted: {e}")))?;
            rewrite.await
        })
            as futures::future::BoxFuture<'static, Result<Vec<WrittenFile>>>);
    }
    let num_replaced_file_groups = partition_to_replace_file_ids.values().map(Vec::len).sum();
    let results = crate::write::run_write_tasks(tasks, parallelism).await;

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
                let error = failed_run(table, instant, &planned_paths, error).await;
                for path in &written_paths {
                    let _ = storage.delete_file(path).await;
                }
                return Err(error);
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
/// deleted them, so nothing else would remove a file stored since: those of
/// `planned_paths` are removed here, and the refusal is returned.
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
const MAX_PARALLELISM: &str = "hoodie.clustering.max.parallelism";
const MAX_BYTES_PER_GROUP: &str = "hoodie.clustering.plan.strategy.max.bytes.per.group";

/// How many of `groups` groups are rewritten at once, and the budget, in KiB
/// of their files on storage, that the groups rewritten at once share.
///
/// A group is held in memory whole while it is sorted, where Java spreads its
/// groups' jobs over executors. So beside Java's `max.parallelism` (default
/// 15) and the write task parallelism, the groups at once read at most as
/// many bytes as the plan let one group read (`max.bytes.per.group`, default
/// 2 GiB); a larger group runs alone.
fn group_admission(table: &Table, groups: usize) -> Result<(usize, u32)> {
    let options = table.hudi_configs.as_options();
    let parse = |key: &str, default: u64| -> Result<u64> {
        options.get(key).map_or(Ok(default), |value| {
            value.trim().parse::<u64>().map_err(|e| {
                CoreError::InvalidValue(format!("{key} '{value}' is not a count: {e}"))
            })
        })
    };
    let parallelism = (parse(MAX_PARALLELISM, 15)?.max(1) as usize)
        .min(crate::write::write_task_parallelism(table))
        .min(groups.max(1));
    let budget = parse(MAX_BYTES_PER_GROUP, 2 * 1024 * 1024 * KIB)?
        .div_ceil(KIB)
        .clamp(1, u64::from(u32::MAX)) as u32;
    Ok((parallelism, budget))
}

/// The share of `budget` the group takes while it is rewritten: its files'
/// size on storage in KiB, at least one and at most the whole budget.
fn group_weight(group: &PlannedGroup, budget: u32) -> u32 {
    let bytes: u64 = group.slices.iter().map(FileSlice::total_size_bytes).sum();
    bytes.div_ceil(KIB).clamp(1, u64::from(budget)) as u32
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
        // The slices' batches go once concatenated, and the concatenation
        // once sorted, so a group is held about twice at its peak.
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
        let rows = concat_batches(&schema, &aligned)?;
        drop(aligned);
        let rows = sort_rows(rows, &ctx.sort_columns)?;
        let total = rows.num_rows();
        let per_file = total.div_ceil(files.len());
        let mut written = Vec::new();
        for (index, file) in files.into_iter().enumerate() {
            let offset = index * per_file;
            if offset >= total {
                break;
            }
            let chunk = rows.slice(offset, per_file.min(total - offset));
            // Numbered per output file, as each Spark task numbers what it
            // writes: `{instant}_{task}_{n}`.
            let chunk = match &ctx.restamp {
                Some(instant) => {
                    let all = BooleanArray::from(vec![true; chunk.num_rows()]);
                    restamp_matched_rows_of_task(&chunk, &all, instant, file.task)?
                }
                None => chunk,
            };
            let chunk = restamp_file_name(&chunk, &file.name)?;
            let num_rows = chunk.num_rows();
            let encoded = crate::write::file::encode_parquet(
                ctx.props.clone(),
                ctx.bloom,
                vec![chunk],
                ctx.collect_ranges,
            )
            .await?;
            let size = encoded.bytes.len() as i64;
            let ranges = encoded.column_ranges.clone();
            ctx.storage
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

/// `rows` ordered by `columns`, ascending with nulls first as Spark sorts;
/// unchanged without sort columns.
fn sort_rows(rows: RecordBatch, columns: &[String]) -> Result<RecordBatch> {
    if columns.is_empty() || rows.num_rows() < 2 {
        return Ok(rows);
    }
    let sort_columns = columns
        .iter()
        .map(|column| {
            // Resolved against the table's columns before the run started.
            let values = rows.column_by_name(column).ok_or_else(|| {
                CoreError::Schema(format!(
                    "clustering sort column '{column}' is not a column of the rows read"
                ))
            })?;
            Ok(arrow::compute::SortColumn {
                values: values.clone(),
                options: Some(arrow::compute::SortOptions {
                    descending: false,
                    nulls_first: true,
                }),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let indices = arrow::compute::lexsort_to_indices(&sort_columns, None)?;
    Ok(arrow::compute::take_record_batch(&rows, &indices)?)
}
