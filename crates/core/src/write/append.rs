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

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use arrow::array::{ArrayRef, StringArray, UInt32Array};
use arrow::record_batch::RecordBatch;
use arrow_select::take::take;
use chrono::Utc;

use crate::Result;
use crate::config::table::HudiTableConfig::{
    MetadataTablePartitions, PartitionFields, PopulatesMetaFields, RecordMergeStrategy, TableType,
    TableVersion, TimelineLayoutVersion, TimelinePath,
};
use crate::config::table::TableTypeValue;
use crate::error::CoreError;
use crate::index::HoodieKey;
use crate::keygen::record_key::configured_record_key_fields;
use crate::merge::RecordMergeStrategyValue;
use crate::metadata::HUDI_METADATA_DIR;
use crate::metadata::commit::{HoodieCommitMetadata, HoodieWriteStat};
use crate::metadata::meta_field::MetaField;
use crate::table::Table;
use crate::timeline::instant::Action;
use crate::write::file::{
    DEFAULT_RECORD_SIZE_ESTIMATE, base_file_bloom_filter_config, encode_parquet,
    max_parquet_file_size, parquet_writer_props,
};
use crate::write::keygen::{
    VALIDATION_INSTANT, hoodie_keys_for_batch, hoodie_keys_for_batch_with_offset,
    relative_data_path,
};
use crate::write::metadata::{RecordIndexInserts, is_column_stats_enabled};
use crate::write::{WriteResult, table_version};

static LAST_EPOCH_MILLIS: AtomicI64 = AtomicI64::new(0);

/// The last instant time minted in UTC and in local time, guarded by
/// `generate_instant_time`'s lock. Instants order by their time strings, and a local
/// time can go back when clocks do, so each zone's strings must rise on their own.
static LAST_MINTED: std::sync::Mutex<[String; 2]> =
    std::sync::Mutex::new([String::new(), String::new()]);

/// Append one or more record batches as a single INSERT commit.
pub async fn append_batches(
    table: &mut Table,
    batches: &[RecordBatch],
    options: super::AppendOptions,
) -> Result<WriteResult> {
    // Ahead of the version dispatch: the version 6 path never reaches the
    // checks every other write takes.
    crate::write::ensure_parquet_base_file_format(table)?;
    crate::file_group::reader_v2::delete_context::DeleteContext::get_custom_delete_marker(
        table.hudi_configs.raw_options(),
    )?;
    let version = table_version(table);
    let batches = &crate::write::normalize_for_write(table, batches)?;
    if version < 9 && !options.variant_shredding.is_empty() {
        return Err(CoreError::Unsupported(
            "Variant writes require table version 9".into(),
        ));
    }
    if version < 8 {
        return append_version_6(table, batches).await;
    }
    crate::write::ensure_supported_key_generator(&table.hudi_configs)?;
    table.reload_timeline_for_write().await?;
    if !table.is_mor() {
        ensure_insert_allowed(table)?;
    }
    ensure_supported_table_type(table)?;

    ensure_batches_share_schema(batches)?;
    let batches = match_table_schema(table, batches).await?;
    let schema = batches[0].schema();
    // Must be expressible in commit metadata (Avro JSON) before fencing.
    arrow_schema_to_avro_json(&strip_meta_fields_from_schema(schema.as_ref()))?;
    let num_rows = ensure_rows_present(&batches)?;

    // Deriving the keys is the validation; with configured key fields they do
    // not depend on the instant, so they are kept for the meta columns and the
    // record index instead of being derived again per file.
    let mut batch_keys = derive_batch_keys(&table.hudi_configs, &batches).await?;

    let batches = super::variant::encode_batches(batches, &options.variant_shredding)?;
    let layout_two = is_layout_two(table);
    let action = if table.is_mor() {
        Action::DeltaCommit
    } else {
        Action::Commit
    };
    let storage = table.file_system_view.storage.clone();
    let fence = crate::write::WriteFence::new(table, false)?;
    let inflight_bytes = crate::write::inflight_commit_metadata_bytes("INSERT", layout_two)?;
    let lock = crate::write::lock::lock_provider_for(table);
    // Critical section 1: mint the instant and fence it, then work unlocked.
    let cs1 = lock.lock().await?;
    let request_instant = generate_instant_time(&crate::write::metadata::timeline_timezone(
        &table.hudi_configs,
    ))
    .await;
    fence
        .fence(
            &request_instant,
            action.clone(),
            Vec::new(),
            inflight_bytes,
            cs1,
            async { Ok(()) },
        )
        .await?;

    // Group rows across batches by partition path: per partition, each batch's
    // rows in batch order.
    let mut partition_rows: HashMap<String, Vec<(usize, Vec<u32>)>> = HashMap::new();
    for (batch_idx, keys) in batch_keys.iter().enumerate() {
        let Some(first) = keys.first() else {
            continue;
        };
        if keys
            .iter()
            .all(|key| key.partition_path == first.partition_path)
        {
            partition_rows
                .entry(first.partition_path.clone())
                .or_default()
                .push((batch_idx, (0..keys.len() as u32).collect()));
            continue;
        }
        let mut by_partition: HashMap<&str, Vec<u32>> = HashMap::new();
        for (row_idx, key) in keys.iter().enumerate() {
            by_partition
                .entry(key.partition_path.as_str())
                .or_default()
                .push(row_idx as u32);
        }
        for (partition_path, rows) in by_partition {
            partition_rows
                .entry(partition_path.to_string())
                .or_default()
                .push((batch_idx, rows));
        }
    }

    let mut write_stats: HashMap<String, Vec<HoodieWriteStat>> = HashMap::new();
    let mut files_mdt = Vec::new();
    let rli_instant_millis = if crate::index::is_record_index_enabled(table) {
        Some(crate::write::metadata::instant_millis(
            &table.hudi_configs,
            &request_instant,
        )?)
    } else {
        None
    };
    let mut stats_updates = Vec::new();
    let mut written_paths: Vec<String> = Vec::new();
    let max_records = max_records_per_file(table);
    // Monotonic auto-key row id across partitions and size-split chunks in this commit.
    let mut auto_key_row_offset = 0usize;
    let mut auto_key_partition_id = 0u32;

    // Stable partition iteration so partition_id assignment is deterministic.
    let mut partition_rows_sorted: Vec<_> = partition_rows.into_iter().collect();
    partition_rows_sorted.sort_by(|a, b| a.0.cmp(&b.0));

    // The partition metadata checks run together (bounded) rather than one per
    // partition in the planning loop below, so their round trips do not grow
    // with the partitions this write touches (#1444). They still land before
    // any data file is put.
    crate::write::ensure_partition_metadata_bulk(
        storage.as_ref(),
        partition_rows_sorted
            .iter()
            .map(|(partition, _)| partition.clone()),
        &request_instant,
        crate::write::write_task_parallelism(table),
    )
    .await?;

    // Plan every output file name up front and write markers before any data
    // file is put — rollback of a crashed write is driven by these markers.
    let mut file_plan: HashMap<String, std::collections::VecDeque<(String, String)>> =
        HashMap::new();
    let mut planned_markers = Vec::new();
    for (partition_path, batch_rows) in &partition_rows_sorted {
        let rows: usize = batch_rows.iter().map(|(_, rows)| rows.len()).sum();
        let chunks = rows.div_ceil(max_records).max(1);
        let entries = file_plan.entry(partition_path.clone()).or_default();
        for _ in 0..chunks {
            let file_id = crate::write::new_file_id();
            let file_name = format!("{file_id}_0-0-0_{request_instant}.parquet");
            planned_markers.push(crate::write::markers::Marker::create(
                partition_path,
                &file_name,
            ));
            entries.push_back((file_id, file_name));
        }
    }
    crate::write::markers::write_markers(storage.as_ref(), &request_instant, &planned_markers)
        .await?;

    // Phase 1 (sequential): slice every chunk and take its record keys,
    // keeping table borrows out of the parallel phases.
    struct ChunkPlan {
        partition_path: String,
        file_id: String,
        file_name: String,
        base_file_path: String,
        row_count: i64,
        /// The chunk's record keys, for its meta columns and the record index.
        record_keys: Vec<String>,
        prepared: Vec<RecordBatch>,
    }
    let auto_keys = configured_record_key_fields(&table.hudi_configs)?.is_empty();
    let mut chunk_plans: Vec<ChunkPlan> = Vec::new();
    let mut chunk_offsets: Vec<(usize, u32)> = Vec::new();
    for (partition_path, batch_rows) in partition_rows_sorted {
        let pieces = batch_rows
            .iter()
            .map(|(batch_idx, rows)| take_rows(&batches[*batch_idx], rows))
            .collect::<Result<Vec<_>>>()?;
        // The partition's record keys, in the order its pieces hold the rows,
        // moved out of the derived keys file by file. Made after the await: a
        // borrowing iterator held across it defeats the future's Send check.
        let mut key_rows = batch_rows
            .iter()
            .flat_map(|(batch_idx, rows)| rows.iter().map(move |&row| (*batch_idx, row as usize)));

        // Split oversized partitions into multiple base files (Java max.file.size).
        for chunk in split_into_files(&pieces, max_records) {
            let row_count: usize = chunk.iter().map(RecordBatch::num_rows).sum();
            let chunk_row_offset = auto_key_row_offset;
            let record_keys = if auto_keys {
                let mut keys = Vec::with_capacity(row_count);
                let mut offset = chunk_row_offset;
                for batch in &chunk {
                    keys.extend(
                        hoodie_keys_for_batch_with_offset(
                            &table.hudi_configs,
                            batch,
                            Some(&request_instant),
                            offset,
                            auto_key_partition_id,
                        )?
                        .into_iter()
                        .map(|key| key.record_key),
                    );
                    offset += batch.num_rows();
                }
                keys
            } else {
                key_rows
                    .by_ref()
                    .take(row_count)
                    .map(|(batch_idx, row)| {
                        std::mem::take(&mut batch_keys[batch_idx][row].record_key)
                    })
                    .collect()
            };
            auto_key_row_offset += row_count;
            let (file_id, file_name) = file_plan
                .get_mut(&partition_path)
                .and_then(std::collections::VecDeque::pop_front)
                .ok_or_else(|| {
                    CoreError::Write(format!(
                        "file plan exhausted for partition '{partition_path}'"
                    ))
                })?;
            let base_file_path = relative_data_path(&partition_path, &file_name);
            chunk_offsets.push((chunk_row_offset, auto_key_partition_id));
            chunk_plans.push(ChunkPlan {
                partition_path: partition_path.clone(),
                file_id,
                file_name,
                base_file_path,
                row_count: row_count as i64,
                record_keys,
                prepared: chunk,
            });
        }
        auto_key_partition_id = auto_key_partition_id.saturating_add(1);
    }

    // Phase 1b (parallel): add the meta columns to every chunk.
    let jobs = chunk_plans
        .iter_mut()
        .zip(chunk_offsets)
        .map(|(plan, (row_offset, partition_id))| {
            let configs = table.hudi_configs.clone();
            let batches = std::mem::take(&mut plan.prepared);
            let record_keys = std::mem::take(&mut plan.record_keys);
            let instant = request_instant.clone();
            let file_name = plan.file_name.clone();
            let partition_path = plan.partition_path.clone();
            move || {
                let prepared = prepare_batches_with_keys(
                    &configs,
                    &batches,
                    &record_keys,
                    &partition_path,
                    &instant,
                    &file_name,
                    row_offset,
                    partition_id,
                )?;
                Ok((prepared, record_keys))
            }
        })
        .collect();
    for (plan, (prepared, record_keys)) in
        chunk_plans.iter_mut().zip(run_blocking_jobs(jobs).await?)
    {
        plan.prepared = prepared;
        plan.record_keys = record_keys;
    }

    // Phase 2 (parallel): encode + put each file on the write task pool.
    let props = parquet_writer_props(&table.hudi_configs);
    let bloom = base_file_bloom_filter_config(&table.hudi_configs);
    let collect_ranges = is_column_stats_enabled(table);
    let tasks = chunk_plans
        .iter()
        .map(|plan| {
            let batches = plan.prepared.clone();
            crate::write::parquet_file_task(
                storage.clone(),
                props.clone(),
                bloom,
                move || Ok(batches),
                plan.base_file_path.clone(),
                collect_ranges,
                None,
            )
        })
        .collect();
    // A file's record index entries need only its keys and file group, so
    // the record index is built while the data files are stored; its logs are
    // put after them, as every metadata file is.
    let rli_inserts: Vec<RecordIndexInserts> = match rli_instant_millis {
        Some(instant_time_millis) if table.is_metadata_table_enabled() => chunk_plans
            .iter_mut()
            .map(|plan| RecordIndexInserts {
                partition_path: plan.partition_path.clone(),
                file_id: plan.file_id.clone(),
                instant_time_millis,
                record_keys: std::mem::take(&mut plan.record_keys),
            })
            .collect(),
        _ => Vec::new(),
    };
    let parallelism = crate::write::write_task_parallelism(table);
    let codec = crate::write::metadata::metadata_hfile_codec_for(table)?;
    let (data_files_stored, gate) = futures::channel::oneshot::channel::<bool>();
    let data_files = async {
        let results = crate::write::run_write_tasks(tasks, parallelism).await;
        let _ = data_files_stored.send(results.iter().all(Result::is_ok));
        results
    };
    let record_index = async {
        if rli_inserts.is_empty() {
            return Ok(None);
        }
        crate::write::metadata::update_record_index_behind(
            storage.as_ref(),
            &request_instant,
            Vec::new(),
            rli_inserts,
            crate::write::metadata::record_index_num_file_groups_for_write(table).await?,
            parallelism,
            codec,
            Some(futures::FutureExt::shared(gate)),
        )
        .await
        .map(Some)
    };
    let (results, record_index_stats) = futures::join!(data_files, record_index);

    // Phase 3 (sequential): assemble outputs in plan order; clean up on error.
    let mut first_error = None;
    for (plan, result) in chunk_plans.into_iter().zip(results) {
        match result {
            Ok(output) => {
                written_paths.push(plan.base_file_path.clone());
                if let Some(ranges) = output.ranges {
                    stats_updates.push(crate::write::metadata::StatsFileUpdate {
                        partition_path: plan.partition_path.clone(),
                        file_name: plan.file_name.clone(),
                        ranges,
                    });
                }
                write_stats
                    .entry(plan.partition_path.clone())
                    .or_default()
                    .push(HoodieWriteStat {
                        file_id: Some(plan.file_id.clone()),
                        path: Some(plan.base_file_path.clone()),
                        // Basename only — FileGroup builder joins partition_path + name.
                        base_file: Some(plan.file_name.clone()),
                        prev_commit: Some("null".to_string()),
                        num_writes: Some(plan.row_count),
                        num_inserts: Some(plan.row_count),
                        total_write_bytes: Some(output.size),
                        file_size_in_bytes: Some(output.size),
                        partition_path: Some(plan.partition_path.clone()),
                        ..Default::default()
                    });
                files_mdt.push((
                    plan.partition_path.clone(),
                    plan.file_name.clone(),
                    output.size,
                ));
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    let record_index_stats = match (first_error, record_index_stats) {
        (None, Ok(stats)) => stats,
        (Some(error), _) | (None, Err(error)) => {
            for path in &written_paths {
                let _ = storage.delete_file(path).await;
            }
            return Err(error);
        }
    };

    let commit_bytes =
        crate::write::commit_metadata_bytes(table, "INSERT", write_stats, None, schema.as_ref())?;
    let is_delta_commit = action == Action::DeltaCommit;
    let completed = crate::write::complete_write(
        table,
        &request_instant,
        action,
        commit_bytes,
        schema.as_ref(),
        crate::write::MetadataTableUpdates {
            files: files_mdt
                .into_iter()
                .map(|(partition, file_name, size)| (partition, file_name, size, false))
                .collect(),
            record_index: Vec::new(),
            record_index_inserts: Vec::new(),
            record_index_stats,
            column_stats: stats_updates,
            metadata_commit_fenced: false,
            replaced_paths: Vec::new(),
        },
        &written_paths,
    )
    .await?;
    if is_delta_commit {
        crate::write::maybe_compact_inline(table).await;
    }

    Ok(WriteResult {
        requested_time: Some(request_instant),
        completion_time: completed.completion_time,
        num_writes: num_rows,
        num_inserts: num_rows,
        ..Default::default()
    })
}

/// `batches` cut into runs of at most `max_rows` rows, where a partition's
/// rows are cut into base files. Runs are slices of `batches`, not copies.
fn split_into_files(batches: &[RecordBatch], max_rows: usize) -> Vec<Vec<RecordBatch>> {
    let mut files = Vec::new();
    let mut current = Vec::new();
    let mut rows = 0;
    for batch in batches {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let len = (batch.num_rows() - offset).min(max_rows - rows);
            current.push(batch.slice(offset, len));
            offset += len;
            rows += len;
            if rows == max_rows {
                files.push(std::mem::take(&mut current));
                rows = 0;
            }
        }
    }
    if !current.is_empty() {
        files.push(current);
    }
    files
}

fn take_rows(batch: &RecordBatch, indices: &[u32]) -> Result<RecordBatch> {
    // A batch's rows for one partition form a contiguous run when the input is
    // non-partitioned or sorted by partition; a view avoids copying it.
    if let Some(first) = indices.first()
        && indices
            .windows(2)
            .all(|w| w[0].checked_add(1) == Some(w[1]))
    {
        return Ok(batch.slice(*first as usize, indices.len()));
    }
    let indices = UInt32Array::from(indices.to_vec());
    let columns = batch
        .columns()
        .iter()
        .map(|column| take(column.as_ref(), &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    RecordBatch::try_new(batch.schema(), columns).map_err(Into::into)
}

fn ensure_insert_allowed(table: &Table) -> Result<()> {
    let strategy: String = table
        .hudi_configs
        .get_or_default(RecordMergeStrategy)
        .into();
    // Insert/append is valid for both append-only and upsertable (commit/event-time) tables.
    match RecordMergeStrategyValue::from_str(&strategy)? {
        RecordMergeStrategyValue::AppendOnly | RecordMergeStrategyValue::OverwriteWithLatest => {
            Ok(())
        }
    }
}

pub(crate) fn ensure_copy_on_write(table: &Table) -> Result<()> {
    let table_type: String = table.hudi_configs.get(TableType)?.into();
    if TableTypeValue::from_str(&table_type)? != TableTypeValue::CopyOnWrite {
        return Err(CoreError::Unsupported(format!(
            "append is currently only supported for COPY_ON_WRITE tables. Found '{table_type}'"
        )));
    }
    Ok(())
}

fn ensure_supported_table_type(table: &Table) -> Result<()> {
    let table_type: String = table.hudi_configs.get(TableType)?.into();
    match TableTypeValue::from_str(&table_type)? {
        TableTypeValue::CopyOnWrite | TableTypeValue::MergeOnRead => Ok(()),
    }
}

fn ensure_batches_share_schema(batches: &[RecordBatch]) -> Result<()> {
    let Some(first) = batches.first() else {
        return Err(CoreError::Write(
            "append requires at least one RecordBatch".to_string(),
        ));
    };
    let schema = first.schema();
    if batches
        .iter()
        .skip(1)
        .any(|batch| batch.schema().as_ref() != schema.as_ref())
    {
        return Err(CoreError::Write(
            "All RecordBatches in append must share the same schema".to_string(),
        ));
    }
    Ok(())
}

fn ensure_rows_present(batches: &[RecordBatch]) -> Result<usize> {
    let num_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    if num_rows == 0 {
        return Err(CoreError::Write(
            "append requires at least one row".to_string(),
        ));
    }
    Ok(num_rows)
}

/// The narrow path for tables below version 8: one base file for an
/// unpartitioned append-only table with `hoodie.populate.meta.fields=false`
/// and no metadata table, in the layout 0.x readers expect. It fences and
/// marks the write before storing data, and recovers failed writes on the
/// next append; neither the metadata table nor archival runs on this path.
async fn append_version_6(table: &mut Table, batches: &[RecordBatch]) -> Result<WriteResult> {
    crate::write::lock::ensure_supported_concurrency(&table.hudi_configs)?;
    ensure_version_6_append_only(table)?;
    ensure_unpartitioned(table)?;
    ensure_no_meta_fields(table)?;
    ensure_no_metadata_table(table).await?;
    ensure_batches_share_schema(batches)?;

    let num_rows = ensure_rows_present(batches)?;
    let listed = table.timeline.list_active_timeline().await?;
    let rolled_back = super::rollback::rollback_failed_writes(table, &listed.files).await?;
    table
        .timeline
        .reload_completed_commits_from((!rolled_back).then_some(listed))
        .await?;
    table.clear_read_caches();
    // Validate against the same timeline snapshot used by the write fence.
    let batches = &match_table_schema(table, batches).await?;
    let schema = batches[0].schema();
    let schema_json = arrow_schema_to_avro_json(schema.as_ref())?;
    let encoded = encode_parquet(
        parquet_writer_props(&table.hudi_configs),
        base_file_bloom_filter_config(&table.hudi_configs),
        batches.to_vec(),
        false,
    )
    .await?;

    let fence = super::WriteFence::for_legacy_append(table)?;
    let lock = crate::write::lock::lock_provider_for(table);
    let cs1 = lock.lock().await?;
    let instant =
        generate_instant_time(&super::metadata::timeline_timezone(&table.hudi_configs)).await;
    let file_id = format!("bulk-insert-{instant}");
    let base_file_path = format!("{file_id}_0-0-0_{instant}.parquet");
    let storage = table.file_system_view.storage.clone();
    let file_size = encoded.bytes.len() as i64;
    let write_stat = HoodieWriteStat {
        file_id: Some(file_id),
        path: Some(base_file_path.clone()),
        num_writes: Some(num_rows as i64),
        num_deletes: Some(0),
        num_update_writes: Some(0),
        num_inserts: Some(num_rows as i64),
        total_write_bytes: Some(file_size),
        total_write_errors: Some(0),
        partition_path: Some(String::new()),
        file_size_in_bytes: Some(file_size),
        num_updates: Some(0),
        ..Default::default()
    };
    let commit = HoodieCommitMetadata {
        version: Some(1),
        operation_type: Some("BULK_INSERT".to_string()),
        partition_to_write_stats: Some(HashMap::from([(String::new(), vec![write_stat])])),
        compacted: Some(false),
        // Spark reads a null extraMetadata as a null map and fails on it.
        extra_metadata: Some(HashMap::from([("schema".to_string(), schema_json)])),
        partition_to_replace_file_ids: None,
    };
    let commit_bytes = commit.to_json_bytes()?;
    let inflight = super::inflight_commit_metadata_bytes("BULK_INSERT", false)?;
    fence
        .fence(&instant, Action::Commit, Vec::new(), inflight, cs1, async {
            Ok(())
        })
        .await?;
    super::markers::write_markers(
        storage.as_ref(),
        &instant,
        &[super::markers::Marker::create("", &base_file_path)],
    )
    .await?;
    super::complete_updated_write(
        table,
        &instant,
        Action::Commit,
        commit_bytes,
        super::UpdatedMetadataTable::default(),
        std::slice::from_ref(&base_file_path),
        super::WriteCompletion::LegacyAppend {
            path: base_file_path.clone(),
            bytes: encoded.bytes,
        },
    )
    .await?;
    Ok(WriteResult {
        requested_time: Some(instant),
        num_writes: num_rows,
        num_inserts: num_rows,
        ..Default::default()
    })
}

fn ensure_version_6_append_only(table: &Table) -> Result<()> {
    let strategy: String = table
        .hudi_configs
        .get_or_default(RecordMergeStrategy)
        .into();
    if RecordMergeStrategyValue::from_str(&strategy)? != RecordMergeStrategyValue::AppendOnly {
        return Err(CoreError::Unsupported(
            "append below table version 8 requires hoodie.table.record.merge.strategy=append_only"
                .to_string(),
        ));
    }
    Ok(())
}

fn ensure_unpartitioned(table: &Table) -> Result<()> {
    let partition_fields: Vec<String> = table.hudi_configs.get_or_default(PartitionFields).into();
    if !partition_fields.is_empty() {
        return Err(CoreError::Unsupported(
            "append below table version 8 supports only unpartitioned append-only tables"
                .to_string(),
        ));
    }
    Ok(())
}

/// The written base file carries only the batch's columns, so a table that
/// populates the `_hoodie_*` meta fields would get a file without them.
fn ensure_no_meta_fields(table: &Table) -> Result<()> {
    let populates_meta_fields: bool = table
        .hudi_configs
        .get_or_default(PopulatesMetaFields)
        .into();
    if populates_meta_fields {
        return Err(CoreError::Unsupported(
            "append below table version 8 supports only tables with hoodie.populate.meta.fields=false"
                .to_string(),
        ));
    }
    Ok(())
}

/// The metadata table is not updated, so its file listings would miss the
/// new base file.
async fn ensure_no_metadata_table(table: &Table) -> Result<()> {
    let partitions: Vec<String> = table
        .hudi_configs
        .get_or_default(MetadataTablePartitions)
        .into();
    let has_metadata_dir = table
        .file_system_view
        .storage
        .list_dirs(Some(HUDI_METADATA_DIR))
        .await?
        .iter()
        .any(|dir| dir == "metadata");
    if partitions.iter().any(|p| !p.is_empty()) || has_metadata_dir {
        return Err(CoreError::Unsupported(
            "append below table version 8 supports only tables without a metadata table"
                .to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn is_layout_two(table: &Table) -> bool {
    let table_version: isize = match table.hudi_configs.get(TableVersion) {
        Ok(v) => v.into(),
        Err(_) => return false,
    };
    let layout_version: isize = match table.hudi_configs.get(TimelineLayoutVersion) {
        Ok(v) => v.into(),
        Err(_) => return false,
    };
    table_version >= 8 && layout_version == 2
}

pub(crate) fn timeline_dir(table: &Table) -> String {
    if is_layout_two(table) {
        let timeline_path: String = table.hudi_configs.get_or_default(TimelinePath).into();
        format!("{HUDI_METADATA_DIR}/{timeline_path}")
    } else {
        HUDI_METADATA_DIR.to_string()
    }
}

/// Java `HoodieTimeGeneratorConfig` infers a 1 ms max expected clock skew when
/// the (default) `InProcessLockProvider` is used — the single-writer case.
const MAX_EXPECTED_CLOCK_SKEW_MS: u64 = 1;

/// Skew-adjusting monotonic instant time generator (Java
/// `SkewAdjustingTimeGenerator` + `HoodieInstantTimeGenerator.createNewInstantTime`).
///
/// Under a process-wide lock: capture the clock, wait out the max expected
/// clock skew, and return the captured time — retrying (never bumping +1) until
/// it exceeds every previously minted instant, both as epoch millis and as a
/// time string in its zone. Java compares the strings: after clocks go back, a
/// local time string falls below the ones minted before the change, and the
/// mint waits until local time passes them again, up to the hour the clocks
/// repeat. The lock is released between attempts, so a mint waiting for its
/// zone's clock does not hold up mints in the other zone. Used for both
/// requested and completion timestamps, so completion times are strictly
/// greater than the requested times minted before them. Format
/// `yyyyMMddHHmmssSSS`, in `timezone`: the table's `hoodie.table.timeline.timezone` as
/// [`crate::write::metadata::timeline_timezone`] resolves it, so each table's
/// instants follow its own zone even when tables in other zones are written in
/// the same process.
pub(crate) async fn generate_instant_time(timezone: &str) -> String {
    let local = !timezone.eq_ignore_ascii_case("utc");
    static TIME_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    loop {
        // Tokio's mutex is fair, so a mint queued behind a rejected attempt
        // runs before that attempt's retry.
        let _guard = TIME_LOCK.lock().await;
        let now = Utc::now();
        tokio::time::sleep(std::time::Duration::from_millis(MAX_EXPECTED_CLOCK_SKEW_MS)).await;
        let candidate_millis = now.timestamp_millis();
        let format = "%Y%m%d%H%M%S%3f";
        let minted = if local {
            now.with_timezone(&chrono::Local).format(format).to_string()
        } else {
            now.format(format).to_string()
        };
        // Stores are race-free: all mints serialize through TIME_LOCK. The guard is
        // dropped before the next await, so the write futures stay `Send`.
        {
            let mut last = LAST_MINTED.lock().unwrap_or_else(|e| e.into_inner());
            let last_in_zone = &mut last[usize::from(local)];
            if candidate_millis > LAST_EPOCH_MILLIS.load(Ordering::Acquire)
                && minted.as_str() > last_in_zone.as_str()
            {
                LAST_EPOCH_MILLIS.store(candidate_millis, Ordering::Release);
                *last_in_zone = minted.clone();
                return minted;
            }
        }
    }
}

pub(crate) fn max_records_per_file(table: &Table) -> usize {
    let max_file_size = max_parquet_file_size(&table.hudi_configs);
    let record_size = table
        .hudi_configs
        .as_options()
        .get("hoodie.copyonwrite.record.size.estimate")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(DEFAULT_RECORD_SIZE_ESTIMATE)
        .max(1);
    ((max_file_size / record_size) as usize).max(1)
}

/// Arrow→Avro schema JSON for `HoodieCommitMetadata.extraMetadata.schema`.
///
/// Unmapped Arrow types error out — silent `"string"` fallback corrupts Spark's
/// TableSchemaResolver (Parquet types diverge from commit schema).
pub(crate) fn arrow_schema_to_avro_json(schema: &arrow_schema::Schema) -> Result<String> {
    let fields: Vec<String> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, f)| {
            ensure_legal_avro_name(f.name())?;
            // Field INDEX, not name: a name-derived path is not injective
            // (`a.b` and `a_b` collide), and Avro refuses a redefined record.
            let avro_type = arrow_field_to_avro_type_json(f, &format!("hoodie_record_f{index}"))?;
            let ty = if f.is_nullable() {
                format!("[\"null\",{avro_type}]")
            } else {
                avro_type
            };
            Ok(format!(
                "{{\"name\":\"{}\",\"type\":{}}}",
                f.name().replace('\"', "\\\""),
                ty
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(format!(
        "{{\"type\":\"record\",\"name\":\"hoodie_record\",\"fields\":[{}]}}",
        fields.join(",")
    ))
}

/// Avro field names must match [A-Za-z_][A-Za-z0-9_]*. A name that does not is
/// rejected rather than renamed: renaming would diverge from the parquet column
/// and silently mislabel the data, while an unparseable commit schema makes the
/// table unreadable by every engine (including this one).
fn ensure_legal_avro_name(name: &str) -> Result<()> {
    let mut chars = name.chars();
    let legal = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if legal {
        return Ok(());
    }
    Err(CoreError::Unsupported(format!(
        "column name '{name}' is not a legal Avro name ([A-Za-z_][A-Za-z0-9_]*), \
         so it cannot be written into Hudi commit metadata"
    )))
}

/// `path` makes every nested Avro record name unique: Avro forbids redefining
/// a named type, so a fixed name breaks any schema with two structs — Java's
/// `Schema.Parser` rejects the whole commit schema.
fn arrow_field_to_avro_type_json(field: &arrow_schema::Field, path: &str) -> Result<String> {
    use arrow_schema::DataType;
    if field.has_valid_extension_type::<parquet::variant::VariantType>() {
        return Ok(serde_json::json!({
            "type": "record",
            "name": format!("{path}_variant"),
            "logicalType": "variant",
            "fields": [
                {"name": "metadata", "type": "bytes"},
                {"name": "value", "type": "bytes"}
            ]
        })
        .to_string());
    }
    match field.data_type() {
        DataType::Boolean => Ok("\"boolean\"".to_string()),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => Ok("\"int\"".to_string()),
        DataType::Int64 => Ok("\"long\"".to_string()),
        DataType::Float32 => Ok("\"float\"".to_string()),
        DataType::Float64 => Ok("\"double\"".to_string()),
        DataType::Utf8 | DataType::LargeUtf8 => {
            Ok("{\"type\":\"string\",\"avro.java.string\":\"String\"}".to_string())
        }
        DataType::Binary | DataType::LargeBinary => Ok("\"bytes\"".to_string()),
        DataType::Date32 => Ok("{\"type\":\"int\",\"logicalType\":\"date\"}".to_string()),
        DataType::Timestamp(unit, tz) => {
            // A timezone-less Arrow timestamp is Spark's TimestampNTZType,
            // which maps to Avro local-timestamp-*; mapping it to the
            // UTC-adjusted logical type shifts values on read.
            let local = tz.is_none();
            let logical = match unit {
                arrow_schema::TimeUnit::Millisecond if local => "local-timestamp-millis",
                arrow_schema::TimeUnit::Microsecond if local => "local-timestamp-micros",
                arrow_schema::TimeUnit::Millisecond => "timestamp-millis",
                arrow_schema::TimeUnit::Microsecond => "timestamp-micros",
                other => {
                    return Err(CoreError::Unsupported(format!(
                        "commit schema does not support Arrow timestamp unit {other:?}"
                    )));
                }
            };
            Ok(format!(
                "{{\"type\":\"long\",\"logicalType\":\"{logical}\"}}"
            ))
        }
        DataType::Decimal256(precision, _) if *precision > 38 => {
            Err(CoreError::Unsupported(format!(
                "decimal precision {precision} exceeds the maximum of 38 a table can read back"
            )))
        }
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            Ok(format!(
                "{{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":{precision},\"scale\":{scale}}}"
            ))
        }
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            let item = arrow_field_to_avro_type_json(field, &format!("{path}_item"))?;
            let item = if field.is_nullable() {
                format!("[\"null\",{item}]")
            } else {
                item
            };
            Ok(format!("{{\"type\":\"array\",\"items\":{item}}}"))
        }
        DataType::Map(entries, _) => {
            let (key, value) = match entries.data_type() {
                DataType::Struct(kv) if kv.len() == 2 => (&kv[0], &kv[1]),
                other => {
                    return Err(CoreError::Schema(format!(
                        "map entries must be a key-value struct, got {other}"
                    )));
                }
            };
            // Avro map keys are strings; Spark rejects other key types the same way.
            if !matches!(key.data_type(), DataType::Utf8 | DataType::LargeUtf8) {
                return Err(CoreError::Unsupported(format!(
                    "cannot map Arrow map key type {} to Avro, whose map keys are strings",
                    key.data_type()
                )));
            }
            let values = arrow_field_to_avro_type_json(value, &format!("{path}_value"))?;
            let values = if value.is_nullable() {
                format!("[\"null\",{values}]")
            } else {
                values
            };
            Ok(format!("{{\"type\":\"map\",\"values\":{values}}}"))
        }
        DataType::Struct(fields) => {
            let nested: Vec<String> = fields
                .iter()
                .enumerate()
                .map(|(index, f)| {
                    ensure_legal_avro_name(f.name())?;
                    let avro_type = arrow_field_to_avro_type_json(f, &format!("{path}f{index}"))?;
                    let ty = if f.is_nullable() {
                        format!("[\"null\",{avro_type}]")
                    } else {
                        avro_type
                    };
                    Ok(format!(
                        "{{\"name\":\"{}\",\"type\":{}}}",
                        f.name().replace('\"', "\\\""),
                        ty
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(format!(
                "{{\"type\":\"record\",\"name\":\"{path}_record\",\"fields\":[{}]}}",
                nested.join(",")
            ))
        }
        other => Err(CoreError::Unsupported(format!(
            "cannot map Arrow type {other:?} to Avro for commit metadata schema"
        ))),
    }
}

/// Checks the batches against the table schema and returns them with every
/// column the table declares nullable made nullable.
async fn match_table_schema(table: &Table, batches: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    if table.timeline.completed_commits.is_empty() {
        return Ok(batches.to_vec());
    }
    let table_schema = table.get_schema().await?;
    ensure_batch_schema_matches(
        &table_schema,
        &strip_meta_fields_from_schema(batches[0].schema().as_ref()),
    )?;
    crate::write::widen_to_table_nullability(batches, &table_schema)
}

/// The batch is already normalized to the types its commit schema reads back
/// (see [`crate::write::normalize_for_write`]), so it matches only when its
/// names and types equal the table's.
fn ensure_batch_schema_matches(
    table_schema: &arrow_schema::Schema,
    batch_data: &arrow_schema::Schema,
) -> Result<()> {
    if schemas_equal_by_fields(table_schema, batch_data) {
        return Ok(());
    }
    Err(CoreError::Schema(format!(
        "append batch schema does not match table schema (table fields={:?}, batch fields={:?})",
        table_schema
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect::<Vec<_>>(),
        batch_data
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect::<Vec<_>>(),
    )))
}

pub(crate) fn strip_meta_fields_from_schema(schema: &arrow_schema::Schema) -> arrow_schema::Schema {
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .filter(|f| !crate::metadata::meta_field::MetaField::is_meta_field(f.name()))
        .cloned()
        .collect();
    arrow_schema::Schema::new(fields)
}

/// Prepend the Hudi meta fields to a data schema when absent — written files
/// always carry them, so index bookkeeping must consider them.
pub(crate) fn schema_with_meta_fields(schema: &arrow_schema::Schema) -> arrow_schema::Schema {
    // Match the meta fields by exact name: a data column may legitimately
    // begin with `_hoodie_` (Hudi's own `_hoodie_is_deleted` marker does), and
    // treating it as proof the meta fields are present would silently skip
    // them.
    let meta: std::collections::HashSet<&str> =
        crate::metadata::meta_field::MetaField::field_names()
            .into_iter()
            .collect();
    if schema
        .fields()
        .iter()
        .any(|f| meta.contains(f.name().as_str()))
    {
        return schema.clone();
    }
    let mut fields: Vec<arrow_schema::FieldRef> =
        crate::metadata::meta_field::MetaField::field_names()
            .into_iter()
            .map(|name| {
                std::sync::Arc::new(arrow_schema::Field::new(
                    name,
                    arrow_schema::DataType::Utf8,
                    true,
                ))
            })
            .collect();
    fields.extend(schema.fields().iter().cloned());
    arrow_schema::Schema::new(fields)
}

fn schemas_equal_by_fields(a: &arrow_schema::Schema, b: &arrow_schema::Schema) -> bool {
    if a.fields().len() != b.fields().len() {
        return false;
    }
    a.fields()
        .iter()
        .zip(b.fields())
        .all(|(x, y)| write_fields_match(x, y))
}

pub(super) fn write_fields_match(a: &arrow_schema::Field, b: &arrow_schema::Field) -> bool {
    use arrow_schema::DataType;
    use parquet::variant::VariantType;
    if a.name() != b.name() {
        return false;
    }
    let variant = a.has_valid_extension_type::<VariantType>();
    if variant != b.has_valid_extension_type::<VariantType>() {
        return false;
    }
    if a.data_type() == b.data_type() {
        return true;
    }
    let nested = |x: &arrow_schema::Field, y: &arrow_schema::Field| {
        x.is_nullable() == y.is_nullable()
            && x.metadata() == y.metadata()
            && write_fields_match(x, y)
    };
    match (a.data_type(), b.data_type()) {
        // Java orders value before metadata and adds Avro docs to both children.
        // Compare the logical storage roles by name, also inside containers.
        (DataType::Struct(x), DataType::Struct(y)) if variant => {
            let logical_storage = |fields: &arrow_schema::Fields| {
                fields.len() == 2
                    && ["metadata", "value"].iter().all(|name| {
                        fields
                            .find(name)
                            .is_some_and(|(_, child)| child.data_type() == &DataType::Binary)
                    })
            };
            logical_storage(x) && logical_storage(y)
        }
        (DataType::Struct(x), DataType::Struct(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(l, r)| nested(l, r))
        }
        (DataType::List(x), DataType::List(y)) => nested(x, y),
        (DataType::Map(x, x_sorted), DataType::Map(y, y_sorted)) => {
            x_sorted == y_sorted && nested(x, y)
        }
        _ => false,
    }
}

/// `_hoodie_commit_seqno` for `rows` rows numbered from `row_id_offset`, in Java's
/// `HoodieRecord.generateSequenceId` form, written straight into the array's buffer.
pub(crate) fn commit_seqnos(
    instant: &str,
    partition_id: u32,
    row_id_offset: usize,
    rows: usize,
) -> StringArray {
    use std::fmt::Write;
    let prefix = format!("{instant}_{partition_id}_");
    let mut builder = arrow::array::StringBuilder::with_capacity(rows, rows * (prefix.len() + 10));
    for row in row_id_offset..row_id_offset + rows {
        // The builder's `fmt::Write` appends to its value buffer and never fails.
        let _ = write!(builder, "{prefix}{row}");
        builder.append_value("");
    }
    builder.finish()
}

/// A string column holding `value` in each of its `rows` rows.
pub(crate) fn repeated_strings(value: &str, rows: usize) -> Result<StringArray> {
    if value
        .len()
        .checked_mul(rows)
        .is_none_or(|bytes| i32::try_from(bytes).is_err())
    {
        return Err(CoreError::Write(format!(
            "{rows} copies of a {}-byte value overflow a string column",
            value.len()
        )));
    }
    Ok(StringArray::try_new(
        arrow::buffer::OffsetBuffer::from_repeated_length(value.len(), rows),
        arrow::buffer::Buffer::from_vec(value.repeat(rows).into_bytes()),
        None,
    )?)
}

pub(crate) fn prepare_batches_for_write(
    hudi_configs: &crate::config::HudiConfigs,
    batches: &[RecordBatch],
    instant: &str,
    file_name: &str,
) -> Result<Vec<RecordBatch>> {
    prepare_batches_for_write_with_offset(hudi_configs, batches, instant, file_name, 0, 0)
}

pub(crate) fn prepare_batches_for_write_with_offset(
    hudi_configs: &crate::config::HudiConfigs,
    batches: &[RecordBatch],
    instant: &str,
    file_name: &str,
    row_id_offset: usize,
    partition_id: u32,
) -> Result<Vec<RecordBatch>> {
    let populates_meta_fields: bool = hudi_configs.get_or_default(PopulatesMetaFields).into();
    if !populates_meta_fields {
        return Ok(batches.to_vec());
    }

    // Rows are numbered across all batches of the call, so auto keys and
    // sequence numbers stay unique within the commit.
    let mut batch_offset = row_id_offset;
    batches
        .iter()
        .map(|batch| {
            let row_id_offset = batch_offset;
            batch_offset += batch.num_rows();
            if batch
                .column_by_name(MetaField::RecordKey.as_ref())
                .is_some()
            {
                return Ok(batch.clone());
            }
            let keys = hoodie_keys_for_batch_with_offset(
                hudi_configs,
                batch,
                Some(instant),
                row_id_offset,
                partition_id,
            )?;
            with_meta_columns(
                batch,
                Arc::new(StringArray::from_iter_values(
                    keys.iter().map(|key| key.record_key.as_str()),
                )),
                Arc::new(StringArray::from_iter_values(
                    keys.iter().map(|key| key.partition_path.as_str()),
                )),
                instant,
                file_name,
                row_id_offset,
                partition_id,
            )
        })
        .collect()
}

/// [`prepare_batches_for_write`] for one batch whose rows' keys, `keys`, are
/// already derived.
pub(crate) fn prepare_batch_for_write_with_keys(
    hudi_configs: &crate::config::HudiConfigs,
    batch: &RecordBatch,
    keys: &[&HoodieKey],
    instant: &str,
    file_name: &str,
) -> Result<RecordBatch> {
    let populates_meta_fields: bool = hudi_configs.get_or_default(PopulatesMetaFields).into();
    if !populates_meta_fields
        || batch
            .column_by_name(MetaField::RecordKey.as_ref())
            .is_some()
    {
        return Ok(batch.clone());
    }
    if keys.len() != batch.num_rows() {
        return Err(CoreError::Write(format!(
            "{} keys were derived for a batch of {} rows",
            keys.len(),
            batch.num_rows()
        )));
    }
    with_meta_columns(
        batch,
        Arc::new(StringArray::from_iter_values(
            keys.iter().map(|key| key.record_key.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            keys.iter().map(|key| key.partition_path.as_str()),
        )),
        instant,
        file_name,
        0,
        0,
    )
}

/// Rows whose keys one job derives, so a few large batches still spread
/// over every core.
const KEY_JOB_ROWS: usize = 32 * 1024;

/// Each batch's keys, derived on every core. Auto-generated record keys
/// depend on the instant and on each row's place in the commit, so for them
/// only the partition paths are meaningful.
async fn derive_batch_keys(
    hudi_configs: &Arc<crate::config::HudiConfigs>,
    batches: &[RecordBatch],
) -> Result<Vec<Vec<HoodieKey>>> {
    let mut owners = Vec::new();
    let mut jobs = Vec::new();
    for (index, batch) in batches.iter().enumerate() {
        let mut offset = 0;
        loop {
            let len = (batch.num_rows() - offset).min(KEY_JOB_ROWS);
            let configs = hudi_configs.clone();
            let slice = batch.slice(offset, len);
            owners.push(index);
            jobs.push(move || hoodie_keys_for_batch(&configs, &slice, Some(VALIDATION_INSTANT)));
            offset += len;
            if offset >= batch.num_rows() {
                break;
            }
        }
    }
    let mut keys: Vec<Vec<HoodieKey>> = vec![Vec::new(); batches.len()];
    for (owner, part) in owners.into_iter().zip(run_blocking_jobs(jobs).await?) {
        keys[owner].extend(part);
    }
    Ok(keys)
}

/// Run CPU-bound `jobs` on the blocking pool, at most one per core at a
/// time, and return their results in job order. The first error is returned.
async fn run_blocking_jobs<T, F>(jobs: Vec<F>) -> Result<Vec<T>>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    use futures::{StreamExt, TryStreamExt};
    let cores = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
    futures::stream::iter(jobs.into_iter().map(|job| async move {
        tokio::task::spawn_blocking(job)
            .await
            .map_err(|e| CoreError::Write(format!("append job failed: {e}")))?
    }))
    .buffered(cores)
    .try_collect()
    .await
}

/// [`prepare_batches_for_write_with_offset`] for batches of one partition,
/// `partition_path`, whose rows' record keys, `record_keys` across all of
/// them in order, are already derived.
#[allow(clippy::too_many_arguments)]
fn prepare_batches_with_keys(
    hudi_configs: &crate::config::HudiConfigs,
    batches: &[RecordBatch],
    record_keys: &[String],
    partition_path: &str,
    instant: &str,
    file_name: &str,
    row_id_offset: usize,
    partition_id: u32,
) -> Result<Vec<RecordBatch>> {
    let populates_meta_fields: bool = hudi_configs.get_or_default(PopulatesMetaFields).into();
    if !populates_meta_fields {
        return Ok(batches.to_vec());
    }
    let mut row_offset = 0usize;
    batches
        .iter()
        .map(|batch| {
            let rows = row_offset..row_offset + batch.num_rows();
            row_offset = rows.end;
            if batch
                .column_by_name(MetaField::RecordKey.as_ref())
                .is_some()
            {
                return Ok(batch.clone());
            }
            let keys = record_keys.get(rows.clone()).ok_or_else(|| {
                CoreError::Write(format!(
                    "{} keys were derived for at least {} rows",
                    record_keys.len(),
                    rows.end
                ))
            })?;
            with_meta_columns(
                batch,
                Arc::new(StringArray::from_iter_values(keys)),
                Arc::new(repeated_strings(partition_path, keys.len())?),
                instant,
                file_name,
                row_id_offset + rows.start,
                partition_id,
            )
        })
        .collect()
}

/// `batch` with the `_hoodie_*` meta columns ahead of its own, given its
/// record key and partition path columns.
pub(super) fn with_meta_columns(
    batch: &RecordBatch,
    record_keys: ArrayRef,
    partition_paths: ArrayRef,
    instant: &str,
    file_name: &str,
    row_id_offset: usize,
    partition_id: u32,
) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let mut fields = MetaField::schema().fields().to_vec();
    fields.extend(batch.schema().fields().iter().cloned());
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(repeated_strings(instant, rows)?),
        Arc::new(commit_seqnos(instant, partition_id, row_id_offset, rows)),
        record_keys,
        partition_paths,
        Arc::new(repeated_strings(file_name, rows)?),
    ];
    columns.extend(batch.columns().iter().cloned());
    RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns)
        .map_err(CoreError::ArrowError)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};

    #[test]
    fn test_take_rows_slices_a_contiguous_run_and_gathers_the_rest() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow::array::Int64Array::from_iter_values(0..10))],
        )?;
        let values = |b: &RecordBatch| -> Vec<i64> {
            b.column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        };
        let values_ptr = |b: &RecordBatch| b.column(0).to_data().buffers()[0].as_ptr();
        let run = take_rows(&batch, &[3, 4, 5])?;
        assert_eq!(values(&run), [3, 4, 5]);
        assert_eq!(values_ptr(&run), values_ptr(&batch).wrapping_add(3 * 8));
        assert_eq!(values(&take_rows(&batch, &[0])?), [0]);
        assert_eq!(values(&take_rows(&batch, &[9, 2, 2])?), [9, 2, 2]);
        assert_eq!(values(&take_rows(&batch, &[1, 3])?), [1, 3]);
        assert_eq!(take_rows(&batch, &[])?.num_rows(), 0);
        Ok(())
    }

    #[test]
    fn test_commit_seqnos_number_rows_from_the_offset() {
        use arrow::array::Array;
        let seqnos = commit_seqnos("20260101000000000", 3, 98, 3);
        let got: Vec<&str> = seqnos.iter().map(Option::unwrap).collect();
        assert_eq!(
            got,
            [
                "20260101000000000_3_98",
                "20260101000000000_3_99",
                "20260101000000000_3_100",
            ]
        );
        assert_eq!(commit_seqnos("20260101000000000", 0, 0, 0).len(), 0);
    }

    #[test]
    fn test_repeated_strings_matches_a_column_of_copies() -> Result<()> {
        for (value, rows) in [("p=1", 3), ("p=1", 1), ("p=1", 0), ("", 4)] {
            assert_eq!(
                repeated_strings(value, rows)?,
                StringArray::from(vec![value; rows])
            );
        }
        let wide = "x".repeat(1 << 16);
        let error = repeated_strings(&wide, 1 << 15).unwrap_err();
        assert!(error.to_string().contains("overflow"), "{error}");
        Ok(())
    }

    #[test]
    fn test_arrow_schema_to_avro_json_type_matrix() {
        let schema = Schema::new(vec![
            Field::new("b", DataType::Boolean, false),
            Field::new("i8", DataType::Int8, false),
            Field::new("i16", DataType::Int16, true),
            Field::new("i32", DataType::Int32, false),
            Field::new("i64", DataType::Int64, false),
            Field::new("f32", DataType::Float32, false),
            Field::new("f64", DataType::Float64, false),
            Field::new("s", DataType::Utf8, true),
            Field::new("ls", DataType::LargeUtf8, false),
            Field::new("bin", DataType::Binary, false),
            Field::new("d", DataType::Date32, false),
            Field::new(
                "ts_ms",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "ts_us",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("dec", DataType::Decimal128(10, 2), false),
            Field::new(
                "list",
                DataType::List(std::sync::Arc::new(Field::new(
                    "item",
                    DataType::Int64,
                    true,
                ))),
                false,
            ),
        ]);
        let json = arrow_schema_to_avro_json(&schema).unwrap();
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        let fields = value["fields"].as_array().unwrap();
        assert_eq!(fields.len(), 15);
        let type_of = |name: &str| -> serde_json::Value {
            fields
                .iter()
                .find(|f| f["name"] == name)
                .unwrap_or_else(|| panic!("missing field {name}"))["type"]
                .clone()
        };
        assert_eq!(type_of("b"), serde_json::json!("boolean"));
        assert_eq!(type_of("i32"), serde_json::json!("int"));
        // Nullable fields become ["null", T] unions.
        assert_eq!(type_of("i16")[0], serde_json::json!("null"));
        assert_eq!(type_of("i64"), serde_json::json!("long"));
        assert_eq!(type_of("d")["logicalType"], "date");
        // Timezone-less == Spark TimestampNTZType == Avro local-timestamp-*.
        assert_eq!(type_of("ts_ms")["logicalType"], "local-timestamp-millis");
        assert_eq!(type_of("ts_us")["logicalType"], "timestamp-micros");
        assert_eq!(type_of("dec")["logicalType"], "decimal");
        assert_eq!(type_of("dec")["precision"], 10);
        assert_eq!(type_of("list")["type"], "array");
    }

    #[test]
    fn test_arrow_schema_to_avro_json_names_each_record_uniquely() {
        // Avro forbids redefining a named type: two struct columns sharing one
        // record name make Java's Schema.Parser reject the whole commit schema.
        let member = |name: &str| {
            std::sync::Arc::new(Field::new(name, DataType::Int64, false)) as arrow_schema::FieldRef
        };
        let schema = Schema::new(vec![
            Field::new("first", DataType::Struct(vec![member("x")].into()), false),
            Field::new("second", DataType::Struct(vec![member("y")].into()), false),
        ]);
        let json = arrow_schema_to_avro_json(&schema).unwrap();
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        let names: Vec<&str> = value["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["type"]["name"].as_str().unwrap())
            .collect();
        assert_eq!(names.len(), 2);
        assert_ne!(names[0], names[1], "nested record names must be unique");
    }

    #[test]
    fn test_arrow_schema_to_avro_json_name_paths_cannot_collide() {
        // `a.b` and `a_b` collide under any name-derived path; record names
        // are built from field indexes precisely so they cannot.
        let long = std::sync::Arc::new(Field::new("x", DataType::Int64, false));
        let inner = DataType::Struct(vec![long.clone()].into());
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Struct(vec![std::sync::Arc::new(Field::new("b", inner, false))].into()),
                false,
            ),
            Field::new("a_b", DataType::Struct(vec![long].into()), false),
        ]);
        let json = arrow_schema_to_avro_json(&schema).unwrap();
        let mut names: Vec<String> = Vec::new();
        fn collect(value: &serde_json::Value, out: &mut Vec<String>) {
            match value {
                serde_json::Value::Object(map) => {
                    if let Some(serde_json::Value::String(name)) = map.get("name")
                        && map.get("type").is_some_and(|t| t == "record")
                    {
                        out.push(name.clone());
                    }
                    for v in map.values() {
                        collect(v, out);
                    }
                }
                serde_json::Value::Array(items) => items.iter().for_each(|v| collect(v, out)),
                _ => {}
            }
        }
        collect(&serde_json::from_str(&json).unwrap(), &mut names);
        let unique: std::collections::HashSet<&String> = names.iter().collect();
        assert_eq!(
            unique.len(),
            names.len(),
            "record names collided: {names:?}"
        );
    }

    #[test]
    fn test_arrow_schema_to_avro_json_rejects_illegal_field_name() {
        // Renaming would diverge from the parquet column; an unparseable
        // commit schema would make the table unreadable. Reject instead.
        let schema = Schema::new(vec![Field::new("a-b", DataType::Int64, false)]);
        let error = arrow_schema_to_avro_json(&schema).unwrap_err();
        assert!(
            error.to_string().contains("legal Avro name"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_arrow_schema_to_avro_json_rejects_unsupported() {
        // Nanosecond timestamps have no Avro logical type in commit metadata.
        let schema = Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        )]);
        assert!(arrow_schema_to_avro_json(&schema).is_err());
    }

    fn map_schema(key: DataType, value: Field) -> Schema {
        let entries = Field::new(
            "entries",
            DataType::Struct(vec![Field::new("keys", key, false), value].into()),
            false,
        );
        Schema::new(vec![Field::new(
            "m",
            DataType::Map(std::sync::Arc::new(entries), false),
            true,
        )])
    }

    #[test]
    fn test_arrow_schema_to_avro_json_maps_map_columns() {
        let schema = map_schema(DataType::Utf8, Field::new("values", DataType::Int64, true));
        let value: serde_json::Value =
            serde_json::from_str(&arrow_schema_to_avro_json(&schema).unwrap()).unwrap();
        assert_eq!(
            value["fields"][0],
            serde_json::json!({
                "name": "m",
                "type": ["null", {"type": "map", "values": ["null", "long"]}]
            })
        );
        let schema = map_schema(
            DataType::LargeUtf8,
            Field::new("values", DataType::Utf8, false),
        );
        let value: serde_json::Value =
            serde_json::from_str(&arrow_schema_to_avro_json(&schema).unwrap()).unwrap();
        assert_eq!(
            value["fields"][0]["type"][1],
            serde_json::json!({"type": "map", "values": {"type": "string", "avro.java.string": "String"}})
        );

        let schema = map_schema(DataType::Int32, Field::new("values", DataType::Utf8, true));
        let error = arrow_schema_to_avro_json(&schema).unwrap_err();
        assert!(
            matches!(&error, CoreError::Unsupported(msg) if msg.contains("map key type Int32")),
            "unexpected error: {error}"
        );

        let entries = Field::new("entries", DataType::Utf8, false);
        let schema = Schema::new(vec![Field::new(
            "m",
            DataType::Map(std::sync::Arc::new(entries), false),
            true,
        )]);
        let error = arrow_schema_to_avro_json(&schema).unwrap_err();
        assert!(
            matches!(&error, CoreError::Schema(msg) if msg.contains("key-value struct")),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_strip_meta_fields_from_schema() {
        let schema = Schema::new(vec![
            Field::new("_hoodie_commit_time", DataType::Utf8, true),
            Field::new("_hoodie_record_key", DataType::Utf8, true),
            Field::new("_hoodie_operation", DataType::Utf8, true),
            Field::new("id", DataType::Utf8, false),
            Field::new("_hoodie_is_deleted", DataType::Boolean, true),
        ]);
        let stripped = strip_meta_fields_from_schema(&schema);
        assert_eq!(
            stripped
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>(),
            vec!["id", "_hoodie_is_deleted"]
        );
    }

    #[test]
    fn test_write_fields_match_java_variant_layout_in_containers() {
        use parquet::variant::VariantType;
        use std::sync::Arc;
        let binary = |name: &str| Field::new(name, DataType::Binary, false);
        let doc = |f: Field| f.with_metadata([("avro::doc".into(), "d".into())].into());
        let variant = |children: Vec<Field>| {
            Field::new("v", DataType::Struct(children.into()), true)
                .with_extension_type(VariantType)
        };
        let ours = variant(vec![binary("metadata"), binary("value")]);
        let java = variant(vec![doc(binary("value")), doc(binary("metadata"))]);
        let list = |v: &Field| {
            let element = Arc::new(v.clone().with_name("element"));
            Field::new("c", DataType::List(element), true)
        };
        let map = |v: &Field, sorted: bool| {
            let kv = vec![
                Field::new("key", DataType::Utf8, false),
                v.clone().with_name("value"),
            ];
            let entries = Field::new("key_value", DataType::Struct(kv.into()), false);
            Field::new("c", DataType::Map(Arc::new(entries), sorted), true)
        };
        assert!(write_fields_match(&ours, &java));
        assert!(write_fields_match(&list(&ours), &list(&java)));
        assert!(write_fields_match(&map(&ours, false), &map(&java, false)));
        assert!(!write_fields_match(&map(&ours, true), &map(&java, false)));
        let plain = Field::new("v", DataType::Struct(vec![binary("value")].into()), true);
        assert!(!write_fields_match(&map(&ours, false), &map(&plain, false)));
    }

    fn id_batch(n: usize) -> arrow_array::RecordBatch {
        use arrow_array::{ArrayRef, Int64Array, StringArray};
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        arrow_array::RecordBatch::try_new(
            schema,
            vec![
                std::sync::Arc::new(StringArray::from(
                    (0..n).map(|i| format!("k{i:04}")).collect::<Vec<_>>(),
                )) as ArrayRef,
                std::sync::Arc::new(Int64Array::from((0..n as i64).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    }

    /// Size-split path: a small max-file-size forces multiple base files in
    /// one append commit, with unique auto-incrementing sequence metadata.
    #[tokio::test]
    async fn test_append_size_split_multiple_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = crate::table::Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option("hoodie.parquet.max.file.size", "4096")
            .with_option("hoodie.copyonwrite.record.size.estimate", "1024")
            .create()
            .await
            .unwrap();
        table.append([id_batch(64)]).await.unwrap();
        let files = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".parquet"))
            .count();
        assert!(files > 1, "expected a size split, got {files} file(s)");
        let rows: usize = table
            .read(&crate::table::ReadOptions::new())
            .await
            .unwrap()
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, 64);
    }

    /// Append with a batch whose schema does not match the table's: rejected.
    #[tokio::test]
    async fn test_append_schema_mismatch_rejected() {
        use arrow_array::{ArrayRef, Int64Array};
        let dir = tempfile::tempdir().unwrap();
        let mut table = crate::table::Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.append([id_batch(2)]).await.unwrap();
        let other = arrow_array::RecordBatch::try_new(
            std::sync::Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
            vec![std::sync::Arc::new(Int64Array::from(vec![1])) as ArrayRef],
        )
        .unwrap();
        assert!(table.append([other]).await.is_err());
        // Mixed schemas within one call are also rejected.
        let other = arrow_array::RecordBatch::try_new(
            std::sync::Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
            vec![std::sync::Arc::new(Int64Array::from(vec![1])) as ArrayRef],
        )
        .unwrap();
        assert!(table.append([id_batch(1), other]).await.is_err());
    }

    /// A local-time mint that waits for local time to pass its last instant,
    /// as after clocks go back, must not hold up mints in UTC.
    #[tokio::test]
    async fn test_generate_instant_time_local_wait_does_not_block_utc() {
        // Seconds ahead only: other tests in this binary mint local times too,
        // and they wait out the seed as well.
        let ahead = (Utc::now() + chrono::Duration::seconds(3))
            .with_timezone(&chrono::Local)
            .format("%Y%m%d%H%M%S%3f")
            .to_string();
        {
            let mut last = LAST_MINTED.lock().unwrap_or_else(|e| e.into_inner());
            if last[1] < ahead {
                last[1] = ahead.clone();
            }
        }
        let local = tokio::spawn(generate_instant_time("local"));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!local.is_finished(), "the local mint must wait for {ahead}");

        let utc = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            generate_instant_time("UTC"),
        )
        .await
        .expect("a UTC mint must not wait for a local-time mint");
        assert_eq!(utc.len(), 17);

        let local = tokio::time::timeout(std::time::Duration::from_secs(30), local)
            .await
            .expect("the local mint must finish once local time passes the seed")
            .unwrap();
        assert!(local > ahead, "{local} must follow {ahead}");
    }
}

#[cfg(test)]
mod version_6_tests {
    use std::sync::Arc;

    use arrow::array::Int32Array;
    use arrow::record_batch::RecordBatch;
    use arrow_schema::{DataType, Field, Schema};

    use crate::storage::Storage;
    use crate::storage::fault::{FaultyPutStore, PutFault};
    use crate::table::{ReadOptions, Table};

    async fn version_6_table(base_dir: &std::path::Path) -> Table {
        let hoodie_dir = base_dir.join(".hoodie");
        std::fs::create_dir_all(&hoodie_dir).unwrap();
        let properties = [
            "hoodie.table.name=t",
            "hoodie.table.type=COPY_ON_WRITE",
            "hoodie.table.version=6",
            "hoodie.timeline.layout.version=1",
            "hoodie.populate.meta.fields=false",
            "hoodie.base.file.format=parquet",
        ]
        .join("\n");
        std::fs::write(hoodie_dir.join("hoodie.properties"), properties).unwrap();
        Table::new(base_dir.to_str().unwrap()).await.unwrap()
    }

    async fn row_count(base_uri: &str) -> usize {
        Table::new(base_uri)
            .await
            .unwrap()
            .read(&ReadOptions::new())
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum()
    }

    fn id_batch(ids: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(ids))],
        )
        .unwrap()
    }

    /// Seed a real Parquet file, then model Java reverting that completed
    /// commit to inflight before persisting its listing-based rollback plan.
    /// Use an injected store so both S3 URL layouts run without credentials.
    async fn version_6_pending_java_rollback(
        uri: &str,
        plan_authority: &str,
        readable_plan: bool,
    ) -> (Table, String, String, String) {
        use crate::metadata::rollback::{
            HoodieInstantInfo, HoodieRollbackPlan, HoodieRollbackRequest,
        };
        use crate::table::builder::TableBuilder;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;

        let store = Arc::new(InMemory::new());
        let url = url::Url::parse(uri).unwrap();
        let prefix = url.path().trim_matches('/');
        let properties = [
            "hoodie.table.name=t",
            "hoodie.table.type=COPY_ON_WRITE",
            "hoodie.table.version=6",
            "hoodie.timeline.layout.version=1",
            "hoodie.populate.meta.fields=false",
            "hoodie.base.file.format=parquet",
        ]
        .join("\n");
        let properties_path = [prefix, ".hoodie/hoodie.properties"]
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("/");
        store
            .put(&Path::from(properties_path), properties.into())
            .await
            .unwrap();
        let mut table = TableBuilder::from_base_uri(uri)
            .with_object_store(store)
            .build()
            .await
            .unwrap();
        let failed = table
            .append([id_batch(vec![1])])
            .await
            .unwrap()
            .requested_time
            .unwrap();
        let file_id = format!("bulk-insert-{failed}");
        let file = format!("{file_id}_0-0-0_{failed}.parquet");
        let storage = table.file_system_view.storage.clone();
        assert!(storage.exists(&file).await.unwrap());

        storage
            .delete_file(&format!(".hoodie/{failed}.commit"))
            .await
            .unwrap();
        storage
            .put_file(&format!(".hoodie/{failed}.commit.requested"), Vec::new())
            .await
            .unwrap();
        storage
            .put_file(&format!(".hoodie/{failed}.inflight"), Vec::new())
            .await
            .unwrap();
        let rollback = super::generate_instant_time(&crate::write::metadata::timeline_timezone(
            &table.hudi_configs,
        ))
        .await;
        let path = [plan_authority, prefix, &file]
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("/");
        let plan = HoodieRollbackPlan {
            instant_to_rollback: Some(HoodieInstantInfo {
                commit_time: failed.clone(),
                action: "commit".to_string(),
            }),
            rollback_requests: Some(vec![HoodieRollbackRequest {
                partition_path: String::new(),
                file_id: Some(file_id),
                latest_base_instant: Some(failed.clone()),
                files_to_be_deleted: vec![format!("//{path}")],
                log_blocks_to_be_deleted: Some(Default::default()),
            }]),
            version: Some(1),
        };
        let plan_bytes = if readable_plan {
            plan.to_avro_bytes().unwrap()
        } else {
            b"not avro".to_vec()
        };
        storage
            .put_file(
                &format!(".hoodie/{rollback}.rollback.requested"),
                plan_bytes,
            )
            .await
            .unwrap();
        storage
            .put_file(&format!(".hoodie/{rollback}.rollback.inflight"), Vec::new())
            .await
            .unwrap();
        (table, file, failed, rollback)
    }

    async fn assert_scheme_less_rollback_is_recovered(uri: &str) {
        use crate::table::builder::TableBuilder;
        let (mut table, file, failed, rollback) =
            version_6_pending_java_rollback(uri, "bucket", true).await;
        let storage = table.file_system_view.storage.clone();
        table.append([id_batch(vec![2])]).await.unwrap();

        let reopened = TableBuilder::from_base_uri(uri)
            .with_object_store(storage.object_store.clone())
            .build()
            .await
            .unwrap();
        let mut ids = Vec::new();
        for batch in reopened.read(&ReadOptions::new()).await.unwrap() {
            ids.extend_from_slice(
                batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values(),
            );
        }
        ids.sort_unstable();
        assert_eq!(ids, [2]);
        assert!(!storage.exists(&file).await.unwrap());
        assert!(
            !storage
                .exists(&format!(".hoodie/{failed}.inflight"))
                .await
                .unwrap()
        );
        assert!(
            storage
                .exists(&format!(".hoodie/{rollback}.rollback"))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn test_version_6_append_resumes_scheme_less_rollback_at_bucket_root() {
        assert_scheme_less_rollback_is_recovered("s3://bucket").await;
    }

    #[tokio::test]
    async fn test_version_6_append_resumes_scheme_less_rollback_under_prefix() {
        assert_scheme_less_rollback_is_recovered("s3://bucket/t").await;
    }

    #[tokio::test]
    async fn test_version_6_append_refuses_scheme_less_rollback_for_another_bucket() {
        let (mut table, file, failed, rollback) =
            version_6_pending_java_rollback("s3://bucket", "other-bucket", true).await;
        let storage = table.file_system_view.storage.clone();
        let error = table.append([id_batch(vec![2])]).await.unwrap_err();
        assert!(
            matches!(&error, crate::error::CoreError::Unsupported(message) if message.contains("is not under the table base path")),
            "{error}"
        );
        assert!(storage.exists(&file).await.unwrap());
        assert!(
            storage
                .exists(&format!(".hoodie/{failed}.inflight"))
                .await
                .unwrap()
        );
        assert!(
            storage
                .exists(&format!(".hoodie/{rollback}.rollback.inflight"))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn test_version_6_append_refuses_unreadable_inflight_rollback_plan() {
        let (mut table, file, failed, rollback) =
            version_6_pending_java_rollback("s3://bucket/t", "bucket", false).await;
        let storage = table.file_system_view.storage.clone();
        let error = table.append([id_batch(vec![2])]).await.unwrap_err();
        assert!(
            matches!(&error, crate::error::CoreError::Unsupported(message)
            if message.contains(&rollback) && message.contains("cannot read the inflight rollback plan")),
            "{error}"
        );
        assert!(storage.exists(&file).await.unwrap());
        assert!(
            storage
                .exists(&format!(".hoodie/{failed}.inflight"))
                .await
                .unwrap()
        );
        assert!(
            storage
                .exists(&format!(".hoodie/{rollback}.rollback.inflight"))
                .await
                .unwrap()
        );
        assert_eq!(
            storage
                .get_file_data(&format!(".hoodie/{rollback}.rollback.requested"))
                .await
                .unwrap()
                .as_ref(),
            b"not avro"
        );
    }

    /// Layout 1 represents planned clustering as a pending replacecommit.
    #[tokio::test]
    async fn test_version_6_append_preserves_pending_clustering() {
        use crate::metadata::replace_commit::HoodieRequestedReplaceMetadata;
        use crate::metadata::rollback::{HoodieInstantInfo, HoodieRollbackPlan};

        for inflight in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            let mut table = version_6_table(dir.path()).await;
            table.append([id_batch(vec![1])]).await.unwrap();
            let instant = super::generate_instant_time(&crate::write::metadata::timeline_timezone(
                &table.hudi_configs,
            ))
            .await;
            let requested = dir
                .path()
                .join(format!(".hoodie/{instant}.replacecommit.requested"));
            let mut metadata = HoodieRequestedReplaceMetadata::for_operation("CLUSTER");
            metadata.clustering_plan = Some(serde_json::json!({}));
            let plan = metadata.to_avro_bytes().unwrap();
            std::fs::write(&requested, &plan).unwrap();
            let inflight_path = dir
                .path()
                .join(format!(".hoodie/{instant}.replacecommit.inflight"));
            let heartbeat = dir
                .path()
                .join(super::super::heartbeat::heartbeat_path(&instant));
            let rollback_instant = super::generate_instant_time(
                &crate::write::metadata::timeline_timezone(&table.hudi_configs),
            )
            .await;
            let rollback_path = dir
                .path()
                .join(format!(".hoodie/{rollback_instant}.rollback.requested"));
            let rollback_plan = HoodieRollbackPlan {
                instant_to_rollback: Some(HoodieInstantInfo {
                    commit_time: instant.clone(),
                    action: "replacecommit".to_string(),
                }),
                rollback_requests: Some(Vec::new()),
                version: Some(1),
            }
            .to_avro_bytes()
            .unwrap();
            if inflight {
                std::fs::write(&inflight_path, []).unwrap();
                std::fs::create_dir_all(heartbeat.parent().unwrap()).unwrap();
                std::fs::write(&heartbeat, []).unwrap();
                std::fs::write(&rollback_path, &rollback_plan).unwrap();
            }

            table.append([id_batch(vec![2])]).await.unwrap();
            assert_eq!(row_count(uri).await, 2);
            assert_eq!(std::fs::read(&requested).unwrap(), plan);
            assert_eq!(inflight_path.exists(), inflight);
            assert_eq!(heartbeat.exists(), inflight);
            if inflight {
                assert_eq!(std::fs::read(&rollback_path).unwrap(), rollback_plan);
            }
            assert!(
                !dir.path()
                    .join(format!(".hoodie/{rollback_instant}.rollback"))
                    .exists()
            );
        }
    }

    #[tokio::test]
    async fn test_version_6_append_rolls_back_data_replacecommit() {
        use crate::metadata::replace_commit::HoodieRequestedReplaceMetadata;

        // Java also creates empty requested replacecommit files for some data writes.
        for plan in [
            HoodieRequestedReplaceMetadata::for_operation("INSERT_OVERWRITE")
                .to_avro_bytes()
                .unwrap(),
            Vec::new(),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            let mut table = version_6_table(dir.path()).await;
            table.append([id_batch(vec![1])]).await.unwrap();
            let instant = super::generate_instant_time(&crate::write::metadata::timeline_timezone(
                &table.hudi_configs,
            ))
            .await;
            let requested = dir
                .path()
                .join(format!(".hoodie/{instant}.replacecommit.requested"));
            std::fs::write(&requested, plan).unwrap();

            table.append([id_batch(vec![2])]).await.unwrap();
            assert_eq!(row_count(uri).await, 2);
            assert!(!requested.exists());
            assert_layout_one_rollback(dir.path(), &instant);
        }
    }

    #[tokio::test]
    async fn test_version_6_append_preserves_unreadable_replacecommit() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = version_6_table(dir.path()).await;
        table.append([id_batch(vec![1])]).await.unwrap();
        let instant = super::generate_instant_time(&crate::write::metadata::timeline_timezone(
            &table.hudi_configs,
        ))
        .await;
        let requested = dir
            .path()
            .join(format!(".hoodie/{instant}.replacecommit.requested"));
        std::fs::write(&requested, b"not avro").unwrap();

        assert!(table.append([id_batch(vec![2])]).await.is_err());
        assert_eq!(row_count(uri).await, 1);
        assert_eq!(std::fs::read(&requested).unwrap(), b"not avro");
    }

    /// Legacy log APPEND markers may name files containing committed blocks.
    /// The append must refuse recovery rather than delete the shared log.
    #[tokio::test]
    async fn test_version_6_append_refuses_legacy_log_append_marker() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = version_6_table(dir.path()).await;
        let previous = table
            .append([id_batch(vec![1])])
            .await
            .unwrap()
            .requested_time
            .unwrap();
        let instant = super::generate_instant_time(&crate::write::metadata::timeline_timezone(
            &table.hudi_configs,
        ))
        .await;
        let timeline = dir.path().join(".hoodie");
        let requested = timeline.join(format!("{instant}.deltacommit.requested"));
        let inflight = timeline.join(format!("{instant}.deltacommit.inflight"));
        std::fs::write(&requested, []).unwrap();
        std::fs::write(&inflight, []).unwrap();

        let log = format!(".bulk-insert-{previous}_{previous}.log.1_0-0-0");
        // The refusal must happen before reading or deleting the log.
        let contents = b"committed and uncommitted log blocks";
        std::fs::write(dir.path().join(&log), contents).unwrap();
        let marker_dir = timeline.join(".temp").join(&instant);
        std::fs::create_dir_all(&marker_dir).unwrap();
        std::fs::write(marker_dir.join("MARKERS.type"), b"TIMELINE_SERVER_BASED").unwrap();
        let marker = format!("{log}.marker.APPEND");
        let marker_body = format!("{marker}\n");
        std::fs::write(marker_dir.join("MARKERS0"), &marker_body).unwrap();
        let timeline_entries = || {
            let mut entries: Vec<_> = std::fs::read_dir(&timeline)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            entries.sort_unstable();
            entries
        };
        let before = timeline_entries();

        let error = table.append([id_batch(vec![2])]).await.unwrap_err();
        assert!(
            matches!(&error, crate::error::CoreError::Unsupported(message)
                if message.contains(&marker) && message.contains("requires the writer that created it")),
            "{error}"
        );
        assert_eq!(std::fs::read(dir.path().join(&log)).unwrap(), contents);
        assert_eq!(
            std::fs::read_to_string(marker_dir.join("MARKERS0")).unwrap(),
            marker_body
        );
        assert!(requested.exists() && inflight.exists());
        assert_eq!(timeline_entries(), before);
        assert_eq!(read_ids(uri).await, [1]);
    }

    /// The schema and the fence must come from the same timeline snapshot.
    /// A commit arriving during schema resolution must not be folded into a
    /// newer fence listing that accepts the older schema.
    #[tokio::test]
    async fn test_version_6_append_refuses_schema_change_during_planning() {
        use crate::metadata::commit::HoodieCommitMetadata;
        use crate::storage::fault::BeforeRequestStore;
        use crate::table::builder::TableBuilder;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut original = version_6_table(dir.path()).await;
        let prior = original
            .append([id_batch(vec![1])])
            .await
            .unwrap()
            .requested_time
            .unwrap();
        let external = super::generate_instant_time(&crate::write::metadata::timeline_timezone(
            &original.hudi_configs,
        ))
        .await;
        let evolved_schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("note", DataType::Utf8, true),
        ]);
        let metadata = HoodieCommitMetadata {
            version: Some(1),
            operation_type: Some("BULK_INSERT".to_string()),
            partition_to_write_stats: Some(Default::default()),
            compacted: Some(false),
            extra_metadata: Some(std::collections::HashMap::from([(
                "schema".to_string(),
                super::arrow_schema_to_avro_json(&evolved_schema).unwrap(),
            )])),
            ..Default::default()
        };
        let external_path = dir
            .path()
            .join(".hoodie")
            .join(format!("{external}.commit"));
        let external_commit = metadata.to_json_bytes().unwrap();
        let prior_suffix = format!("{prior}.commit");
        let enabled = Arc::new(AtomicBool::new(false));
        let armed = enabled.clone();
        let path = external_path.clone();
        let store = BeforeRequestStore::before_get(
            original.file_system_view.storage.object_store.clone(),
            move |path| armed.load(Ordering::SeqCst) && path.as_ref().ends_with(&prior_suffix),
            Box::pin(async move {
                // Publish the schema-only commit of an independent writer
                // after our listing, just as the old schema is being read.
                std::fs::write(path, external_commit).unwrap();
            }),
        );
        let mut table = TableBuilder::from_base_uri(uri)
            .with_object_store(store.clone())
            .build()
            .await
            .unwrap();
        enabled.store(true, Ordering::SeqCst);

        let error = table.append([id_batch(vec![2])]).await.unwrap_err();
        assert!(!store.is_armed());
        assert!(
            matches!(&error, crate::error::CoreError::WriteConflict {
                reason: crate::error::WriteConflictReason::InstantLost, message
            } if message.contains("completed after this write listed the timeline")),
            "{error}"
        );
        assert!(external_path.exists());
        let reopened = Table::new(uri).await.unwrap();
        assert_eq!(
            reopened.timeline.get_latest_commit_time().unwrap(),
            external
        );
        assert_eq!(reopened.get_schema().await.unwrap(), evolved_schema);
        assert_eq!(
            std::fs::read_dir(dir.path())
                .unwrap()
                .filter(|entry| entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".parquet"))
                .count(),
            1
        );
    }

    fn fault_commit_put(table: &mut Table, fault: PutFault) -> Arc<FaultyPutStore> {
        let storage = table.file_system_view.storage.clone();
        let store = FaultyPutStore::new_for_any_put(storage.object_store.clone(), fault, |path| {
            path.as_ref().ends_with(".commit")
        });
        table.file_system_view.storage = Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            store.clone(),
            storage.hudi_configs.clone(),
        );
        store
    }

    /// A commit PUT that errors may still have stored the commit, so the base
    /// file it references must survive the error.
    #[tokio::test]
    async fn test_failed_commit_put_keeps_written_base_file() {
        for (fault, rows_after_error) in [(PutFault::LandedThenError, 2), (PutFault::NotLanded, 0)]
        {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            let mut table = version_6_table(dir.path()).await;
            let store = fault_commit_put(&mut table, fault);

            let result = table.append([id_batch(vec![1, 2])]).await;
            assert!(result.is_err(), "{fault:?}: the faulted PUT must surface");
            assert!(!store.is_armed(), "{fault:?}: the commit PUT was not hit");
            assert_eq!(row_count(uri).await, rows_after_error, "{fault:?}");
        }
    }

    /// A later commit moves the timeline start past the failed instant, so a
    /// base file left without its commit would then read as committed.
    #[tokio::test]
    async fn test_failed_commit_put_then_append_reads_only_committed_rows() {
        for (fault, rows_after_retry) in [(PutFault::LandedThenError, 5), (PutFault::NotLanded, 3)]
        {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            let mut table = version_6_table(dir.path()).await;
            fault_commit_put(&mut table, fault);
            assert!(table.append([id_batch(vec![1, 2])]).await.is_err());

            let mut retry = Table::new(uri).await.unwrap();
            retry.append([id_batch(vec![3, 4, 5])]).await.unwrap();
            assert_eq!(row_count(uri).await, rows_after_retry, "{fault:?}");
        }
    }

    async fn read_ids(base_uri: &str) -> Vec<i32> {
        let mut ids = Vec::new();
        for batch in Table::new(base_uri)
            .await
            .unwrap()
            .read(&ReadOptions::new())
            .await
            .unwrap()
        {
            let column = batch.column_by_name("id").unwrap();
            ids.extend_from_slice(
                column
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values(),
            );
        }
        ids.sort_unstable();
        ids
    }

    fn set_store(table: &mut Table, store: Arc<dyn object_store::ObjectStore>) {
        let storage = table.file_system_view.storage.clone();
        table.file_system_view.storage = Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            store,
            storage.hudi_configs.clone(),
        );
    }

    async fn failed_cleanup_is_rolled_back(failed_head: bool) {
        use crate::storage::fault::{DeleteFails, GetFails};

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = version_6_table(dir.path()).await;
        let inner = table.file_system_view.storage.object_store.clone();
        let inner: Arc<dyn object_store::ObjectStore> = if failed_head {
            Arc::new(GetFails(inner, |path| path.ends_with(".commit")))
        } else {
            Arc::new(DeleteFails(inner, |path| path.ends_with(".parquet")))
        };
        let store = FaultyPutStore::new_for_any_put(inner, PutFault::NotLanded, |path| {
            path.as_ref().ends_with(".commit")
        });
        set_store(&mut table, store.clone());
        assert!(table.append([id_batch(vec![1, 2])]).await.is_err());
        assert!(!store.is_armed());
        let orphan = std::fs::read_dir(dir.path())
            .unwrap()
            .find_map(|entry| {
                let name = entry.unwrap().file_name().into_string().unwrap();
                name.ends_with(".parquet").then_some(name)
            })
            .unwrap();
        let failed = orphan
            .rsplit_once('_')
            .unwrap()
            .1
            .strip_suffix(".parquet")
            .unwrap();
        let timeline = dir.path().join(".hoodie");
        assert!(timeline.join(format!("{failed}.commit.requested")).exists());
        assert!(timeline.join(format!("{failed}.inflight")).exists());
        let markers = timeline.join(".temp").join(failed);
        assert!(
            std::fs::read_to_string(markers.join("MARKERS0"))
                .unwrap()
                .contains(&orphan)
        );
        let mut retry = Table::new(uri).await.unwrap();
        retry.append([id_batch(vec![3, 4, 5])]).await.unwrap();
        assert_eq!(read_ids(uri).await, [3, 4, 5]);
        assert!(!dir.path().join(&orphan).exists());
        assert!(!timeline.join(format!("{failed}.commit.requested")).exists());
        assert!(!timeline.join(format!("{failed}.inflight")).exists());
        assert!(!markers.join("MARKERS0").exists());
        assert_layout_one_rollback(dir.path(), failed);
    }

    fn assert_layout_one_rollback(dir: &std::path::Path, failed: &str) {
        let completed: Vec<_> = std::fs::read_dir(dir.join(".hoodie"))
            .unwrap()
            .filter_map(|entry| {
                let entry = entry.unwrap();
                entry
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".rollback")
                    .then_some(entry.path())
            })
            .collect();
        assert_eq!(completed.len(), 1);
        let name = completed[0].file_name().unwrap().to_string_lossy();
        assert!(!name.contains('_'), "{name}");
        let metadata = crate::metadata::rollback::HoodieRollbackMetadata::from_avro_bytes(
            &std::fs::read(&completed[0]).unwrap(),
        )
        .unwrap();
        assert_eq!(metadata.commits_rollback, [failed]);
    }

    #[tokio::test]
    async fn test_version_6_append_failed_delete_is_rolled_back() {
        failed_cleanup_is_rolled_back(false).await;
    }

    #[tokio::test]
    async fn test_version_6_append_failed_head_is_rolled_back() {
        failed_cleanup_is_rolled_back(true).await;
    }

    async fn wait_for_heartbeat_to_stop(dir: &std::path::Path) {
        let heartbeat_dir = dir.join(".hoodie/.heartbeat");
        for _ in 0..1000 {
            if std::fs::read_dir(&heartbeat_dir)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(true)
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        panic!("the writer's heartbeat did not stop");
    }

    /// Stop waiting for a commit that cannot land. If the writer keeps the
    /// PUT running, let it finish with a definite failure. Its base file
    /// remains (the HEAD fails too), for the next writer to roll back.
    async fn dropped_before_commit_is_rolled_back(prior_commit: bool) {
        use crate::storage::fault::{BeforeRequestStore, GetFails};

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = version_6_table(dir.path()).await;
        let prior = if prior_commit {
            table
                .append([id_batch(vec![10])])
                .await
                .unwrap()
                .requested_time
        } else {
            None
        };
        let inner = Arc::new(GetFails(
            table.file_system_view.storage.object_store.clone(),
            |path| path.ends_with(".commit"),
        ));
        let fault = FaultyPutStore::new_for_any_put(inner, PutFault::NotLanded, |path| {
            path.as_ref().ends_with(".commit")
        });
        let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let store = BeforeRequestStore::before_put(
            fault,
            |path| path.as_ref().ends_with(".commit"),
            Box::pin(async move {
                reached_tx.send(()).unwrap();
                release_rx.await.unwrap();
            }),
        );
        set_store(&mut table, store.clone());
        {
            let append = std::pin::pin!(table.append([id_batch(vec![1, 2])]));
            match futures::future::select(append, reached_rx).await {
                futures::future::Either::Right((reached, _)) => reached.unwrap(),
                futures::future::Either::Left((result, _)) => panic!("not dropped: {result:?}"),
            }
        }
        assert!(!store.is_armed());
        let _ = release_tx.send(());
        wait_for_heartbeat_to_stop(dir.path()).await;
        drop(table);
        let mut retry = Table::new(uri).await.unwrap();
        retry.append([id_batch(vec![3, 4, 5])]).await.unwrap();
        let expected = if let Some(prior) = prior {
            assert_eq!(read_ids(uri).await, [3, 4, 5, 10]);
            // A Java writer may archive the older data commit, including
            // its requested and inflight files.
            for suffix in ["commit", "commit.requested", "inflight"] {
                let instant = dir.path().join(".hoodie").join(format!("{prior}.{suffix}"));
                if instant.exists() {
                    std::fs::remove_file(instant).unwrap();
                }
            }
            vec![3, 4, 5, 10]
        } else {
            vec![3, 4, 5]
        };
        assert_eq!(read_ids(uri).await, expected);
    }

    #[tokio::test]
    async fn test_version_6_append_dropped_before_first_commit_is_rolled_back() {
        dropped_before_commit_is_rolled_back(false).await;
    }

    #[tokio::test]
    async fn test_version_6_append_dropped_before_commit_stays_rolled_back_after_archival() {
        dropped_before_commit_is_rolled_back(true).await;
    }

    /// A rollback whose data DELETE fails must leave both its plan and the
    /// target's fencing in place, to resume before any later commit.
    #[tokio::test]
    async fn test_version_6_append_resumes_failed_rollback() {
        use crate::storage::fault::DeleteFails;
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = version_6_table(dir.path()).await;
        let inner = Arc::new(DeleteFails(
            table.file_system_view.storage.object_store.clone(),
            |path| path.ends_with(".parquet"),
        ));
        let store = FaultyPutStore::new_for_any_put(inner, PutFault::NotLanded, |path| {
            path.as_ref().ends_with(".commit")
        });
        set_store(&mut table, store.clone());
        assert!(table.append([id_batch(vec![1, 2])]).await.is_err());
        assert!(!store.is_armed());
        let failed = std::fs::read_dir(dir.path().join(".hoodie"))
            .unwrap()
            .find_map(|entry| {
                entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .strip_suffix(".commit.requested")
                    .map(str::to_string)
            })
            .unwrap();

        let mut retry = Table::new(uri).await.unwrap();
        let store = Arc::new(DeleteFails(
            retry.file_system_view.storage.object_store.clone(),
            |path| path.ends_with(".parquet"),
        ));
        set_store(&mut retry, store);
        assert!(retry.append([id_batch(vec![3])]).await.is_err());
        assert!(
            dir.path()
                .join(".hoodie")
                .join(format!("{failed}.inflight"))
                .exists()
        );
        assert_eq!(row_count(uri).await, 0);
        let mut recovered = Table::new(uri).await.unwrap();
        recovered.append([id_batch(vec![3, 4, 5])]).await.unwrap();
        assert_eq!(read_ids(uri).await, [3, 4, 5]);
        assert_layout_one_rollback(dir.path(), &failed);
    }

    /// A legacy append uses the commit action even on MOR. It must not
    /// complete if another process rolls it back before its base PUT lands.
    #[tokio::test]
    async fn test_version_6_mor_append_refuses_rolled_back_instant() {
        use crate::storage::fault::BeforeRequestStore;

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        version_6_table(dir.path()).await;
        let properties = dir.path().join(".hoodie/hoodie.properties");
        let contents = std::fs::read_to_string(&properties)
            .unwrap()
            .replace("COPY_ON_WRITE", "MERGE_ON_READ");
        std::fs::write(&properties, contents).unwrap();
        let mut table = Table::new(uri).await.unwrap();
        assert!(table.is_mor());
        table.append([id_batch(vec![1])]).await.unwrap();

        let rolled_back = Arc::new(std::sync::Mutex::new(None));
        let (slot, other_uri) = (rolled_back.clone(), uri.to_string());
        let store = BeforeRequestStore::before_put(
            table.file_system_view.storage.object_store.clone(),
            |path| path.as_ref().ends_with(".parquet"),
            Box::pin(async move {
                // Simulate another process's rollback: its lock is independent
                // of the in-process lock held by this append's completion task.
                let other = Table::new(&other_uri).await.unwrap();
                let listed = other.timeline.list_active_timeline().await.unwrap();
                let pending = crate::write::rollback::timeline_listing(&listed.files).pending;
                assert_eq!(pending.len(), 1);
                let instant = &pending[0].timestamp;
                assert_eq!(pending[0].action, "commit");
                assert!(
                    crate::write::rollback::rollback_pending_write(&other, &listed.files, instant)
                        .await
                        .unwrap()
                );
                *slot.lock().unwrap() = Some(instant.clone());
            }),
        );
        set_store(&mut table, store.clone());

        let error = table.append([id_batch(vec![2])]).await.unwrap_err();
        let instant = rolled_back.lock().unwrap().take().unwrap();
        assert!(!store.is_armed());
        assert!(
            matches!(&error, crate::error::CoreError::WriteConflict {
                reason: crate::error::WriteConflictReason::InstantLost, message
            } if message.contains("rolled it back")),
            "{error}"
        );
        assert!(
            !dir.path()
                .join(".hoodie")
                .join(format!("{instant}.commit"))
                .exists()
        );
        assert!(!std::fs::read_dir(dir.path()).unwrap().any(|entry| {
            let name = entry.unwrap().file_name();
            let name = name.to_string_lossy();
            name.ends_with(".parquet") && name.contains(&instant)
        }));
        assert_layout_one_rollback(dir.path(), &instant);
        assert_eq!(read_ids(uri).await, [1]);
    }

    /// A dropped caller must not let another writer roll back a base or
    /// commit PUT that can still land.
    #[tokio::test]
    async fn test_version_6_append_keeps_puts_fenced_after_caller_drops() {
        use crate::storage::fault::BeforeRequestStore;
        for suffix in [".parquet", ".commit"] {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            let mut table = version_6_table(dir.path()).await;
            let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
            let store = BeforeRequestStore::before_put(
                table.file_system_view.storage.object_store.clone(),
                move |path| path.as_ref().ends_with(suffix),
                Box::pin(async move {
                    reached_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                }),
            );
            set_store(&mut table, store.clone());
            {
                let append = std::pin::pin!(table.append([id_batch(vec![1, 2])]));
                match futures::future::select(append, reached_rx).await {
                    futures::future::Either::Right((reached, _)) => reached.unwrap(),
                    futures::future::Either::Left((result, _)) => panic!("not dropped: {result:?}"),
                }
            }
            assert!(!store.is_armed());
            let mut other = Table::new(uri).await.unwrap();
            let attempted = tokio::time::timeout(
                std::time::Duration::from_millis(30),
                other.append([id_batch(vec![3])]),
            )
            .await;
            assert!(
                !matches!(attempted, Ok(Ok(_))),
                "{suffix} completed too early"
            );
            release_tx.send(()).unwrap();
            wait_for_heartbeat_to_stop(dir.path()).await;
            assert_eq!(read_ids(uri).await, [1, 2]);
            let committed = Table::new(uri)
                .await
                .unwrap()
                .timeline
                .get_latest_commit_time()
                .unwrap();
            let markers = dir.path().join(".hoodie/.temp").join(committed);
            assert!(!markers.join("MARKERS0").exists());
            assert!(!markers.join("MARKERS.type").exists());
            other.append([id_batch(vec![3])]).await.unwrap();
            assert_eq!(read_ids(uri).await, [1, 2, 3]);
        }
    }

    /// Shared completion must not start layout-2 archival or metadata work
    /// for the legacy append, even past the configured retention threshold.
    #[tokio::test]
    async fn test_version_6_append_does_not_archive() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        version_6_table(dir.path()).await;
        let properties = dir.path().join(".hoodie/hoodie.properties");
        let mut contents = std::fs::read_to_string(&properties).unwrap();
        contents.push_str("\nhoodie.keep.min.commits=1\nhoodie.keep.max.commits=1\n");
        std::fs::write(&properties, contents).unwrap();
        let mut table = Table::new(uri).await.unwrap();
        assert_eq!(
            crate::write::archival::validated_keep_range(&table.hudi_configs).unwrap(),
            (1, 1)
        );
        for id in 1..=3 {
            table.append([id_batch(vec![id])]).await.unwrap();
        }
        let commits = std::fs::read_dir(dir.path().join(".hoodie"))
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".commit")
            })
            .count();
        assert_eq!(commits, 3);
        assert!(!dir.path().join(".hoodie/timeline/history").exists());
        assert!(!dir.path().join(".hoodie/metadata").exists());
        assert_eq!(read_ids(uri).await, [1, 2, 3]);
    }

    #[tokio::test]
    async fn test_fixed_size_list_appends_as_list() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = version_6_table(dir.path()).await;
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "embedding",
                DataType::FixedSizeList(item.clone(), 2),
                true,
            )])),
            vec![Arc::new(arrow::array::FixedSizeListArray::new(
                item,
                2,
                Arc::new(arrow::array::Float32Array::from(vec![1.0, 2.0, 3.0, 4.0])),
                None,
            ))],
        )
        .unwrap();
        table.append([batch.clone()]).await.unwrap();
        table.append([batch]).await.unwrap();
        assert_eq!(row_count(uri).await, 4);
        let element = DataType::List(Arc::new(Field::new("element", DataType::Float32, true)));
        // Reader version 1 hands back each file's own schema.
        let options = ReadOptions::new().with_hudi_option(
            crate::config::read::HudiReadConfig::FileGroupReaderVersion.as_ref(),
            "1",
        );
        let batches = table.read(&options).await.unwrap();
        assert_eq!(batches.len(), 2);
        for batch in batches {
            assert_eq!(batch.schema().field(0).data_type(), &element);
        }
    }

    /// The commit records the write schema as Avro, so a batch whose schema
    /// Avro cannot express is refused before any file is written.
    #[tokio::test]
    async fn test_schema_without_avro_form_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = version_6_table(dir.path()).await;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "ts",
                DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, None),
                false,
            )])),
            vec![Arc::new(arrow::array::TimestampNanosecondArray::from(
                vec![1],
            ))],
        )
        .unwrap();
        assert!(table.append([batch]).await.is_err());
        let written: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name())
            .filter(|name| name != ".hoodie")
            .collect();
        assert!(written.is_empty(), "unexpected files: {written:?}");
    }
}
