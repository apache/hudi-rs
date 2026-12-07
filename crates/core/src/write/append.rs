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

use arrow::array::{ArrayRef, AsArray, StringArray, UInt32Array};
use arrow::record_batch::RecordBatch;
use arrow_select::take::take;
use chrono::Utc;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::{ArrowColumnChunk, ArrowColumnWriter, compute_leaves};
use parquet::file::metadata::KeyValue;
use parquet::file::writer::SerializedFileWriter;

use crate::Result;
use crate::bloom::{BloomFilterConfig, BloomFilterType, RecordKeyFooter};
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
use crate::metadata::table::column_stats::{ColumnRangeStats, column_ranges_from_parquet_metadata};
use crate::table::Table;
use crate::timeline::instant::{Action, Instant};
use crate::util::concurrency::{cpu_job_slots, run_cpu_job_groups, run_cpu_jobs};
use crate::write::keygen::{
    VALIDATION_INSTANT, hoodie_keys_for_batch, hoodie_keys_for_batch_with_offset,
    relative_data_path,
};
use crate::write::metadata::{RecordIndexInserts, is_column_stats_enabled};
use crate::write::{WriteResult, table_version};

static LAST_EPOCH_MILLIS: AtomicI64 = AtomicI64::new(0);

/// Append one or more record batches as a single INSERT commit.
pub async fn append_batches(
    table: &mut Table,
    batches: &[RecordBatch],
    options: super::AppendOptions,
) -> Result<WriteResult> {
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
    let timeline_dir = timeline_dir(table);
    let storage = table.file_system_view.storage.clone();
    let lock = crate::write::lock::lock_provider_for(table);
    // Critical section 1: mint the instant and fence it, then work unlocked.
    let cs1 = lock.lock().await?;
    let request_instant = generate_instant_time().await;
    crate::write::fence_timeline_instant(
        storage.as_ref(),
        &timeline_dir,
        &request_instant,
        action.clone(),
        Vec::new(),
        crate::write::inflight_commit_metadata_bytes("INSERT", layout_two)?,
    )
    .await?;
    drop(cs1);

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
    let rli_instant_millis = crate::index::is_record_index_enabled(table)
        .then(|| crate::write::metadata::instant_millis(&table.hudi_configs, &request_instant));
    let mut stats_updates = Vec::new();
    let mut written_paths: Vec<String> = Vec::new();
    let max_records = max_records_per_file(table);
    // Monotonic auto-key row id across partitions and size-split chunks in this commit.
    let mut auto_key_row_offset = 0usize;
    let mut auto_key_partition_id = 0u32;

    // Stable partition iteration so partition_id assignment is deterministic.
    let mut partition_rows_sorted: Vec<_> = partition_rows.into_iter().collect();
    partition_rows_sorted.sort_by(|a, b| a.0.cmp(&b.0));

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
        crate::write::ensure_partition_metadata(
            storage.as_ref(),
            &partition_path,
            &request_instant,
        )
        .await?;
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
    let props = parquet_writer_props(table);
    let bloom = base_file_bloom_filter_config(table);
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
/// and no metadata table, in the layout 0.x readers expect.
///
/// The completed commit is the only timeline file it writes. It takes no
/// lock, fences no requested or inflight instant, rolls back no earlier
/// failed write, and writes no markers and no archival, so it does not share
/// `complete_write` with the version 8 path, and a crashed write leaves
/// nothing on the timeline for a later writer to roll back.
async fn append_version_6(table: &mut Table, batches: &[RecordBatch]) -> Result<WriteResult> {
    ensure_batches_share_schema(batches)?;
    let batches = &match_table_schema(table, batches).await?;
    let schema = batches[0].schema();
    let num_rows = ensure_rows_present(batches)?;
    ensure_version_6_append_only(table)?;
    ensure_unpartitioned(table)?;
    ensure_no_meta_fields(table)?;
    ensure_no_metadata_table(table).await?;
    // The commit records the write schema as Avro; refuse before any file is written.
    let schema_json = arrow_schema_to_avro_json(schema.as_ref())?;

    set_commit_timezone(&crate::write::metadata::timeline_timezone(
        &table.hudi_configs,
    ));
    let instant = generate_instant_time().await;
    let file_id = format!("bulk-insert-{instant}");
    let base_file_path = format!("{file_id}_0-0-0_{instant}.parquet");
    let storage = table.file_system_view.storage.clone();
    let (bytes, _) = write_parquet_bytes_with_props(
        parquet_writer_props(table),
        base_file_bloom_filter_config(table),
        batches.to_vec(),
        false,
    )
    .await?;
    let file_size = bytes.len() as i64;
    storage.put_file(&base_file_path, bytes).await?;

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
    let commit_relative_path = Instant::new_completed(instant.clone(), Action::Commit, None)?
        .relative_path_with_base(HUDI_METADATA_DIR)?;
    if let Err(error) = storage
        .put_file(&commit_relative_path, commit.to_json_bytes()?)
        .await
    {
        // An errored PUT may still have stored the commit, which needs the
        // base file. Without the commit the file must go: no requested
        // instant marks it pending, so it reads as committed once a later
        // commit starts the timeline after this instant.
        if let Ok(false) = storage.exists(&commit_relative_path).await {
            let _ = storage.delete_file(&base_file_path).await;
        }
        return Err(error.into());
    }
    // The commit is durable; a failed refresh must not turn it into an error.
    let _ = table.timeline.reload_completed_commits().await;
    table.clear_read_caches();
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
/// it exceeds every previously minted instant. Used for both requested and
/// completion timestamps, so completion times are strictly greater than the
/// requested times minted before them. Format `yyyyMMddHHmmssSSS` (UTC).
/// Whether instants are formatted in local time (Java's
/// `HoodieTimelineTimeZone.LOCAL`, the Hudi default) or UTC. Process-wide,
/// mirroring `HoodieInstantTimeGenerator.setCommitTimeZone`; set from the
/// table's `hoodie.table.timeline.timezone` when a table is created or
/// loaded for writes. Spark writers mint LOCAL-time instants by default, so
/// matching the table's declared zone keeps mixed-writer timelines ordered.
static COMMIT_TIME_IS_LOCAL: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);

pub(crate) fn set_commit_timezone(timezone: &str) {
    COMMIT_TIME_IS_LOCAL.store(
        !timezone.eq_ignore_ascii_case("utc"),
        std::sync::atomic::Ordering::Release,
    );
}

pub(crate) async fn generate_instant_time() -> String {
    static TIME_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _guard = TIME_LOCK.lock().await;
    loop {
        let now = Utc::now();
        tokio::time::sleep(std::time::Duration::from_millis(MAX_EXPECTED_CLOCK_SKEW_MS)).await;
        let candidate_millis = now.timestamp_millis();
        // Store is race-free: all mints serialize through TIME_LOCK.
        if candidate_millis > LAST_EPOCH_MILLIS.load(Ordering::Acquire) {
            LAST_EPOCH_MILLIS.store(candidate_millis, Ordering::Release);
            let format = "%Y%m%d%H%M%S%3f";
            return if COMMIT_TIME_IS_LOCAL.load(std::sync::atomic::Ordering::Acquire) {
                now.with_timezone(&chrono::Local).format(format).to_string()
            } else {
                now.format(format).to_string()
            };
        }
    }
}

/// Default max base-file size (Java `hoodie.parquet.max.file.size` = 120 MiB).
pub(crate) const DEFAULT_MAX_FILE_SIZE_BYTES: i64 = 120 * 1024 * 1024;
/// Default record size estimate used for insert splits.
pub(crate) const DEFAULT_RECORD_SIZE_ESTIMATE: i64 = 1024;

pub(crate) fn max_records_per_file(table: &Table) -> usize {
    let max_file_size = table
        .hudi_configs
        .as_options()
        .get("hoodie.parquet.max.file.size")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(DEFAULT_MAX_FILE_SIZE_BYTES)
        .max(1);
    let record_size = table
        .hudi_configs
        .as_options()
        .get("hoodie.copyonwrite.record.size.estimate")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(DEFAULT_RECORD_SIZE_ESTIMATE)
        .max(1);
    ((max_file_size / record_size) as usize).max(1)
}

/// The parquet codec `hoodie.parquet.compression.codec` names, zstd when it
/// is unset or unrecognized.
///
/// The default is zstd rather than Java's gzip, at level 1: a rewrite encodes
/// every row of the file groups it touches, and level 1 compresses nearly as
/// tightly as level 3 for much less CPU.
fn parquet_compression(codec: Option<&str>) -> parquet::basic::Compression {
    use parquet::basic::{Compression, GzipLevel, ZstdLevel};
    match codec.unwrap_or("zstd").to_ascii_lowercase().as_str() {
        "uncompressed" | "none" => Compression::UNCOMPRESSED,
        "snappy" => Compression::SNAPPY,
        "gzip" | "gz" => Compression::GZIP(GzipLevel::try_new(6).unwrap_or_default()),
        "lz4" => Compression::LZ4,
        "brotli" => Compression::BROTLI(Default::default()),
        _ => Compression::ZSTD(ZstdLevel::try_new(1).unwrap_or_default()),
    }
}

/// Parquet `WriterProperties` resolved from `hoodie.parquet.*` configs.
pub(crate) fn parquet_writer_props(table: &Table) -> parquet::file::properties::WriterProperties {
    use parquet::file::properties::WriterProperties;

    let options = table.hudi_configs.as_options();
    let page_size = options
        .get("hoodie.parquet.page.size")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(1024 * 1024)
        .max(1);
    let block_size = options
        .get("hoodie.parquet.block.size")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(DEFAULT_MAX_FILE_SIZE_BYTES)
        .max(1);
    let record_size = options
        .get("hoodie.copyonwrite.record.size.estimate")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(DEFAULT_RECORD_SIZE_ESTIMATE)
        .max(1);
    // parquet-rs row-group limit is row-count; approximate Java's byte block size.
    let max_row_group_rows = ((block_size / record_size) as usize).max(1);
    let dictionary_enabled = options
        .get("hoodie.parquet.dictionary.enabled")
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(true);
    let compression = parquet_compression(
        options
            .get("hoodie.parquet.compression.codec")
            .map(String::as_str),
    );

    let builder = WriterProperties::builder()
        .set_compression(compression)
        .set_dictionary_enabled(dictionary_enabled)
        .set_data_page_size_limit(page_size)
        .set_dictionary_page_size_limit(page_size)
        .set_max_row_group_row_count(Some(max_row_group_rows));
    // Reading the key field list only fails for an unparsable value, and a
    // record key field list is split on commas, so it parses whatever it holds.
    let record_key_fields =
        crate::keygen::record_key::configured_record_key_fields(&table.hudi_configs)
            .unwrap_or_default();
    without_dictionary_for_record_keys(builder, &record_key_fields).build()
}

/// Turn dictionary encoding off for the columns that hold one value per
/// record: `_hoodie_record_key`, `_hoodie_commit_seqno`, and the record key
/// field when the key is a single field. A dictionary of such a column is
/// probed and grown for every value until it outgrows its page, and is then
/// abandoned for the plain encoding these columns start with instead.
fn without_dictionary_for_record_keys(
    mut builder: parquet::file::properties::WriterPropertiesBuilder,
    record_key_fields: &[String],
) -> parquet::file::properties::WriterPropertiesBuilder {
    use parquet::schema::types::ColumnPath;
    for column in [MetaField::RecordKey, MetaField::CommitSeqno] {
        builder = builder.set_column_dictionary_enabled(ColumnPath::from(column.as_ref()), false);
    }
    if let [field] = record_key_fields {
        let path = field.split('.').map(str::to_string).collect();
        builder = builder.set_column_dictionary_enabled(ColumnPath::new(path), false);
    }
    builder
}

/// The record-key bloom filter a base file footer carries, sized as Java's
/// `HoodieFileWriterFactory#createBloomFilter` does. Off unless
/// `hoodie.parquet.bloom.filter.enabled` is true or the index type is a bloom
/// index: the record index locates keys without it, and hashing every key
/// costs a large share of a bulk load.
pub(crate) fn base_file_bloom_filter_config(table: &Table) -> Option<BloomFilterConfig> {
    let populates_meta_fields: bool = table
        .hudi_configs
        .get_or_default(PopulatesMetaFields)
        .into();
    let options = table.hudi_configs.as_options();
    let enabled = options
        .get("hoodie.parquet.bloom.filter.enabled")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        || options
            .get("hoodie.index.type")
            .is_some_and(|v| v.contains("BLOOM"));
    if !populates_meta_fields || !enabled {
        return None;
    }
    let defaults = BloomFilterConfig::default();
    let positive_int = |key: &str, default: i32| {
        options
            .get(key)
            .and_then(|v| v.parse::<i32>().ok())
            .filter(|v| *v > 0)
            .unwrap_or(default)
    };
    Some(BloomFilterConfig {
        filter_type: options
            .get("hoodie.bloom.index.filter.type")
            .and_then(|v| BloomFilterType::parse(v))
            .unwrap_or(defaults.filter_type),
        num_entries: positive_int("hoodie.index.bloom.num_entries", defaults.num_entries),
        fpp: options
            .get("hoodie.index.bloom.fpp")
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| *v > 0.0 && *v < 1.0)
            .unwrap_or(defaults.fpp),
        max_entries: positive_int(
            "hoodie.bloom.index.filter.dynamic.max.entries",
            defaults.max_entries,
        ),
    })
}

/// A parquet file with fewer cells than this is encoded as one job: its
/// columns are too small to be worth handing out one by one.
const PARALLEL_ENCODE_MIN_CELLS: usize = 1 << 16;

/// A file whose full row groups hold fewer rows than this is also encoded as
/// one job: each column of a row group would be a job too small to pay for
/// handing it out.
const PARALLEL_ENCODE_MIN_ROWS_PER_ROW_GROUP: usize = 8192;

/// At most this many leaf column writers are live at once in a file encoded
/// column by column. Each holds its column's encoded pages until its row
/// group is appended, so a schema with many leaves gets fewer row groups in
/// flight; a schema of up to 1,024 leaves still gets two.
const PARALLEL_ENCODE_MAX_LIVE_LEAF_WRITERS: usize = 2048;

/// Whether the file is written by `ArrowWriter` in one job. Besides small
/// files and small row groups, that covers a byte limit on row groups and
/// content-defined chunking, which cut row groups and pages by what was
/// encoded and so cannot be cut up front.
fn encodes_in_one_job(
    props: &parquet::file::properties::WriterProperties,
    rows: usize,
    fields: usize,
) -> bool {
    let max_rows = props.max_row_group_row_count().unwrap_or(usize::MAX).max(1);
    props.max_row_group_bytes().is_some()
        || props.content_defined_chunking().is_some()
        || rows * fields < PARALLEL_ENCODE_MIN_CELLS
        || rows.min(max_rows) < PARALLEL_ENCODE_MIN_ROWS_PER_ROW_GROUP
}

/// How many row groups may be encoding or waiting to be appended at once:
/// enough that, with the front one done and waiting to be appended, the rest
/// still have a job for every core, within the leaf writer budget, and never
/// fewer than two so that encoding goes on while a row group is appended.
fn encode_window(slots: usize, fields: usize, leaves: usize) -> usize {
    (slots.div_ceil(fields.max(1)) + 1)
        .min(PARALLEL_ENCODE_MAX_LIVE_LEAF_WRITERS / leaves.max(1))
        .max(2)
}

/// Encode batches to parquet bytes with pre-resolved properties. With `bloom`,
/// the footer also carries the bloom filter and range of the batches'
/// `_hoodie_record_key`s. With `collect_ranges`, the file's column ranges come
/// back with the bytes.
///
/// Row groups are cut where `ArrowWriter` cuts them and hold the same pages;
/// each column of a row group is encoded as a job of its own, so a file's
/// columns encode side by side on the cores other files leave idle. Only a
/// few row groups are encoding or waiting to be appended at a time, so the
/// writers and encoded chunks held at once do not grow with the file.
pub(crate) async fn write_parquet_bytes_with_props(
    props: parquet::file::properties::WriterProperties,
    bloom: Option<BloomFilterConfig>,
    batches: Vec<RecordBatch>,
    collect_ranges: bool,
) -> Result<(Vec<u8>, Option<Vec<ColumnRangeStats>>)> {
    let schema = batches
        .first()
        .ok_or_else(|| CoreError::Write("no batches to encode".to_string()))?
        .schema();
    let max_rows = props.max_row_group_row_count().unwrap_or(usize::MAX).max(1);
    let num_fields = schema.fields().len();
    let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    let one_job = encodes_in_one_job(&props, rows, num_fields);
    let mut writer = ArrowWriter::try_new_with_options(
        Vec::new(),
        schema.clone(),
        super::variant::writer_options(schema.as_ref(), props)?,
    )?;
    if one_job {
        let encode = move || {
            for batch in &batches {
                writer.write(batch)?;
            }
            let (file, _) = writer.into_serialized_writer()?;
            finish_parquet_file(file, bloom, &batches, &schema, collect_ranges)
        };
        return run_cpu_jobs(vec![encode])
            .await?
            .pop()
            .ok_or_else(|| CoreError::Write("parquet file was not encoded".to_string()));
    }
    let (file, column_writers) = writer.into_serialized_writer()?;
    let mut leaves_per_field = vec![0usize; num_fields];
    for leaf in 0..file.schema_descr().num_columns() {
        leaves_per_field[file.schema_descr().get_column_root_idx(leaf)] += 1;
    }
    let fields = schema.fields().clone();
    let row_groups = split_into_row_groups(&batches, max_rows)
        .into_iter()
        .enumerate()
        .map(move |(index, row_group)| -> Result<Vec<_>> {
            let mut writers = column_writers.create_column_writers(index)?.into_iter();
            Ok(fields
                .iter()
                .enumerate()
                .map(|(column, field)| {
                    let encode = ColumnEncode {
                        writers: writers.by_ref().take(leaves_per_field[column]).collect(),
                        field: field.clone(),
                        arrays: row_group
                            .iter()
                            .map(|batch| batch.column(column).clone())
                            .collect(),
                    };
                    move || encode.run()
                })
                .collect())
        });
    let window = encode_window(
        cpu_job_slots(),
        num_fields,
        file.schema_descr().num_columns(),
    );
    let file = run_cpu_job_groups(row_groups, window, file, append_row_group).await?;
    let finish = move || finish_parquet_file(file, bloom, &batches, &schema, collect_ranges);
    run_cpu_jobs(vec![finish])
        .await?
        .pop()
        .ok_or_else(|| CoreError::Write("parquet file was not assembled".to_string()))
}

fn append_row_group(
    file: &mut SerializedFileWriter<Vec<u8>>,
    columns: Vec<Vec<ArrowColumnChunk>>,
) -> Result<()> {
    let mut row_group = file.next_row_group()?;
    for chunk in columns.into_iter().flatten() {
        chunk.append_to_row_group(&mut row_group)?;
    }
    row_group.close()?;
    Ok(())
}

fn finish_parquet_file(
    mut file: SerializedFileWriter<Vec<u8>>,
    bloom: Option<BloomFilterConfig>,
    batches: &[RecordBatch],
    schema: &arrow_schema::Schema,
    collect_ranges: bool,
) -> Result<(Vec<u8>, Option<Vec<ColumnRangeStats>>)> {
    if let Some(config) = bloom {
        for (key, value) in record_key_footer(&config, batches)? {
            file.append_key_value_metadata(KeyValue::new(key.to_string(), value));
        }
    }
    let metadata = file.finish()?;
    let ranges = collect_ranges.then(|| column_ranges_from_parquet_metadata(&metadata, schema));
    // The footer is written; taking the buffer leaves nothing to flush.
    Ok((std::mem::take(file.inner_mut()), ranges))
}

/// The slices of `batches` that make up each row group of at most `max_rows`
/// rows, cut as `ArrowWriter` cuts them.
fn split_into_row_groups(batches: &[RecordBatch], max_rows: usize) -> Vec<Vec<RecordBatch>> {
    let mut row_groups = Vec::new();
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
                row_groups.push(std::mem::take(&mut current));
                rows = 0;
            }
        }
    }
    if !current.is_empty() {
        row_groups.push(current);
    }
    row_groups
}

/// One top-level column of one row group, with the writers of its leaves.
struct ColumnEncode {
    writers: Vec<ArrowColumnWriter>,
    field: arrow_schema::FieldRef,
    arrays: Vec<ArrayRef>,
}

impl ColumnEncode {
    fn run(mut self) -> Result<Vec<ArrowColumnChunk>> {
        for array in &self.arrays {
            let leaves = compute_leaves(self.field.as_ref(), array)?;
            if leaves.len() != self.writers.len() {
                return Err(CoreError::Write(format!(
                    "column '{}' has {} leaf columns for {} writers",
                    self.field.name(),
                    leaves.len(),
                    self.writers.len()
                )));
            }
            for (writer, leaf) in self.writers.iter_mut().zip(&leaves) {
                writer.write(leaf)?;
            }
        }
        self.writers
            .into_iter()
            .map(|writer| writer.close().map_err(CoreError::from))
            .collect()
    }
}

fn record_key_footer(
    config: &BloomFilterConfig,
    batches: &[RecordBatch],
) -> Result<Vec<(&'static str, String)>> {
    let mut footer = RecordKeyFooter::new(config);
    let field = MetaField::RecordKey.as_ref();
    for batch in batches {
        let keys = batch
            .column_by_name(field)
            .ok_or_else(|| CoreError::Write(format!("base file batch is missing '{field}'")))?;
        let keys = arrow::compute::cast(keys, &arrow_schema::DataType::Utf8)?;
        for key in keys.as_string::<i32>() {
            footer
                .add(key.ok_or_else(|| CoreError::Write(format!("'{field}' cannot be null")))?)?;
        }
    }
    Ok(footer.finish())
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
    Err(CoreError::Write(format!(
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
                Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                    partition_path,
                    keys.len(),
                ))),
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
fn with_meta_columns(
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
        Arc::new(StringArray::from(vec![instant; rows])),
        Arc::new(commit_seqnos(instant, partition_id, row_id_offset, rows)),
        record_keys,
        partition_paths,
        Arc::new(StringArray::from(vec![file_name; rows])),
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

    /// The ranges that come back with the bytes are the ones a reader of the
    /// file's footer works out.
    #[tokio::test]
    async fn test_write_parquet_bytes_returns_the_ranges_its_footer_holds() -> Result<()> {
        use arrow::array::{
            BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
            TimestampMicrosecondArray,
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("long", DataType::Int64, true),
            Field::new("text", DataType::Utf8, false),
            Field::new("double", DataType::Float64, true),
            Field::new("all_null", DataType::Int32, true),
            Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("amount", DataType::Decimal128(10, 2), false),
            Field::new("flag", DataType::Boolean, false),
            Field::new("day", DataType::Date32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(5),
                    None,
                    Some(-3),
                    Some(9),
                    None,
                ])),
                Arc::new(StringArray::from(vec!["m", "a", "z", "k", "b"])),
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    Some(-2.5),
                    None,
                    Some(0.0),
                    Some(7.25),
                ])),
                Arc::new(Int32Array::from(vec![None::<i32>; 5])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![3_000_000, 1_000_000, 2, 9, 4])
                        .with_timezone("UTC"),
                ),
                Arc::new(
                    Decimal128Array::from(vec![10_100_i128, -250, 10_300, 0, 1])
                        .with_precision_and_scale(10, 2)?,
                ),
                Arc::new(BooleanArray::from(vec![true, false, true, true, false])),
                Arc::new(Date32Array::from(vec![20_000, 19_000, 21_000, 20_500, 1])),
            ],
        )?;
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let (bytes, ranges) =
            write_parquet_bytes_with_props(props, None, vec![batch], true).await?;
        let ranges = ranges.expect("ranges were asked for");
        assert_eq!(ranges.len(), 8);
        let from_bytes =
            crate::metadata::table::column_stats::column_ranges_from_parquet_bytes(&bytes)?;
        assert_eq!(format!("{ranges:?}"), format!("{from_bytes:?}"));

        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            bytes::Bytes::from(bytes),
        )?;
        assert_eq!(reader.metadata().num_row_groups(), 3);
        assert_eq!(reader.metadata().file_metadata().num_rows(), 5);
        Ok(())
    }

    /// Encoding column by column writes, byte for byte, the file `ArrowWriter`
    /// writes from the same batches.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_write_parquet_bytes_matches_arrow_writer_bytes() -> Result<()> {
        use arrow::array::{Int32Array, Int64Array, ListArray, StructArray};
        use arrow::datatypes::Float32Type;
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let inner = vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("b", DataType::Utf8, false)),
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("text", DataType::Utf8, true),
            Field::new("vector", DataType::List(item), true),
            Field::new("pair", DataType::Struct(inner.clone().into()), false),
        ]));
        let batch = |start: usize, rows: usize| -> Result<RecordBatch> {
            let range = start..start + rows;
            let pair = StructArray::from(vec![
                (
                    inner[0].clone(),
                    Arc::new(Int32Array::from_iter(
                        range.clone().map(|i| (i % 7 != 0).then_some(i as i32)),
                    )) as ArrayRef,
                ),
                (
                    inner[1].clone(),
                    Arc::new(StringArray::from_iter_values(
                        range.clone().map(|i| format!("b{}", i % 13)),
                    )) as ArrayRef,
                ),
            ]);
            Ok(RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        range.clone().map(|i| i as i64),
                    )),
                    Arc::new(StringArray::from_iter(
                        range
                            .clone()
                            .map(|i| (i % 5 != 0).then(|| format!("text-{i}"))),
                    )),
                    Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(
                        range.clone().map(|i| {
                            (i % 11 != 0).then(|| {
                                (0..i % 4).map(|j| Some((i + j) as f32)).collect::<Vec<_>>()
                            })
                        }),
                    )),
                    Arc::new(pair),
                ],
            )?)
        };
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(12_000))
            .set_data_page_size_limit(4096)
            .set_compression(parquet::basic::Compression::SNAPPY)
            .build();
        // One file large enough to encode its columns as separate jobs, with
        // row groups that end inside a batch, and one small enough not to.
        let large = vec![batch(0, 25_000)?, batch(25_000, 1)?, batch(25_001, 14_999)?];
        let small = vec![batch(0, 10)?, batch(10, 90)?];
        assert!(40_000 * schema.fields().len() >= PARALLEL_ENCODE_MIN_CELLS);
        for (batches, row_groups) in [(large, 4), (small, 1)] {
            let written = assert_encodes_like_arrow_writer(&props, batches, None).await?;
            assert_eq!(written, row_groups);
        }
        Ok(())
    }

    /// `columns` Int64 columns after a `_hoodie_record_key` column.
    fn record_key_batch(columns: usize, rows: usize) -> Result<RecordBatch> {
        use arrow::array::Int64Array;
        let mut fields = vec![Field::new(
            MetaField::RecordKey.as_ref(),
            DataType::Utf8,
            false,
        )];
        fields.extend((0..columns).map(|c| Field::new(format!("c{c}"), DataType::Int64, false)));
        let mut arrays: Vec<ArrayRef> = vec![Arc::new(StringArray::from_iter_values(
            (0..rows).map(|r| format!("key{r}")),
        ))];
        arrays.extend((0..columns as i64).map(|c| {
            Arc::new(Int64Array::from_iter_values(
                (0..rows as i64).map(|r| r * c % 977),
            )) as ArrayRef
        }));
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
    }

    /// A file with many more row groups than are encoded at a time comes out
    /// byte for byte as `ArrowWriter` writes it, with the same record key
    /// footer and column ranges, whether its row groups are large enough to
    /// encode column by column or so small (1,024 row groups of 64 rows) that
    /// the file is encoded as one job.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_write_parquet_bytes_with_many_row_groups_matches_arrow_writer_bytes() -> Result<()>
    {
        for (columns, row_groups, rows_per_group, one_job) in
            [(8, 64, 8192, false), (32, 1024, 64, true)]
        {
            let rows = row_groups * rows_per_group;
            let batch = record_key_batch(columns, rows)?;
            let props = parquet::file::properties::WriterProperties::builder()
                .set_max_row_group_row_count(Some(rows_per_group))
                .build();
            assert_eq!(encodes_in_one_job(&props, rows, columns + 1), one_job);
            let bloom = Some(BloomFilterConfig::default());
            let written = assert_encodes_like_arrow_writer(&props, vec![batch], bloom).await?;
            assert_eq!(written, row_groups);
        }
        Ok(())
    }

    /// A byte limit on row groups or content-defined chunking sends a file
    /// that would otherwise be encoded column by column to `ArrowWriter`,
    /// which honours them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_write_parquet_bytes_honours_a_row_group_byte_limit_and_chunking() -> Result<()> {
        use parquet::file::properties::{CdcOptions, WriterProperties};
        let rows = 64 * 8192;
        let by_rows = WriterProperties::builder().set_max_row_group_row_count(Some(8192));
        assert!(!encodes_in_one_job(&by_rows.clone().build(), rows, 9));
        let by_bytes = by_rows
            .clone()
            .set_max_row_group_bytes(Some(256 * 1024))
            .build();
        let chunked = by_rows
            .set_content_defined_chunking(Some(CdcOptions::default()))
            .build();
        for props in [by_bytes, chunked] {
            assert!(encodes_in_one_job(&props, rows, 9));
            let batch = record_key_batch(8, rows)?;
            assert_encodes_like_arrow_writer(&props, vec![batch], None).await?;
        }
        Ok(())
    }

    #[test]
    fn test_encodes_in_one_job_when_the_file_or_its_row_groups_are_small() {
        let min_rows = PARALLEL_ENCODE_MIN_ROWS_PER_ROW_GROUP;
        let one_job = |rows: usize, fields: usize, max_rows: Option<usize>| {
            let props = parquet::file::properties::WriterProperties::builder()
                .set_max_row_group_row_count(max_rows)
                .build();
            encodes_in_one_job(&props, rows, fields)
        };
        // Few cells in the whole file.
        assert!(one_job(1000, 4, None));
        // Many cells, row groups at and above the minimum.
        assert!(!one_job(min_rows * 64, 8, Some(min_rows)));
        assert!(!one_job(1 << 22, 32, Some(1 << 20)));
        assert!(!one_job(min_rows * 8, 32, None));
        // Many cells, row groups below the minimum.
        assert!(one_job(1 << 18, 32, Some(256)));
        assert!(one_job((min_rows - 1) * 64, 32, Some(min_rows - 1)));
        assert!(one_job(min_rows - 1, 32, None));
        // A short last row group does not count against full ones.
        assert!(!one_job(min_rows * 100 + 1, 32, Some(min_rows)));
        assert!(!one_job(min_rows * 2 + 1, 32, Some(min_rows * 2)));
    }

    #[test]
    fn test_encode_window_keeps_cores_busy_within_the_leaf_writer_budget() {
        // One job per core with the front row group set aside.
        assert_eq!(encode_window(16, 4, 4), 5);
        assert_eq!(encode_window(64, 1, 1), 65);
        // Wide schemas get the floor of two.
        assert_eq!(encode_window(16, 32, 32), 2);
        // One struct of 400 leaves on 64 cores: the budget, not the core
        // count, sets the window.
        assert_eq!(encode_window(64, 1, 400), 5);
        assert!(encode_window(64, 1, 400) * 400 <= PARALLEL_ENCODE_MAX_LIVE_LEAF_WRITERS);
        // More leaves than the budget still gets two.
        assert_eq!(encode_window(64, 1, 5000), 2);
    }

    /// Asserts the file and its column ranges match `ArrowWriter`'s, and
    /// returns how many row groups it has.
    async fn assert_encodes_like_arrow_writer(
        props: &parquet::file::properties::WriterProperties,
        batches: Vec<RecordBatch>,
        bloom: Option<BloomFilterConfig>,
    ) -> Result<usize> {
        let schema = batches[0].schema();
        let mut reference = ArrowWriter::try_new_with_options(
            Vec::new(),
            schema.clone(),
            crate::write::variant::writer_options(schema.as_ref(), props.clone())?,
        )?;
        for batch in &batches {
            reference.write(batch)?;
        }
        if let Some(config) = &bloom {
            for (key, value) in record_key_footer(config, &batches)? {
                reference.append_key_value_metadata(KeyValue::new(key.to_string(), value));
            }
        }
        let metadata = reference.finish()?;
        let row_groups = metadata.num_row_groups();
        let (bytes, ranges) =
            write_parquet_bytes_with_props(props.clone(), bloom, batches, true).await?;
        assert!(
            bytes == *reference.inner(),
            "the file with {row_groups} row groups differs from the reference"
        );
        assert_eq!(
            format!("{:?}", ranges.expect("ranges were asked for")),
            format!(
                "{:?}",
                column_ranges_from_parquet_metadata(&metadata, schema.as_ref())
            )
        );
        Ok(row_groups)
    }

    #[test]
    fn test_split_into_row_groups_cuts_every_max_rows() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = |rows: std::ops::Range<i64>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(arrow::array::Int64Array::from_iter_values(rows))],
            )
        };
        let batches = [batch(0..5)?, batch(5..5)?, batch(5..6)?, batch(6..12)?];
        let sizes = |max_rows| -> Vec<Vec<usize>> {
            split_into_row_groups(&batches, max_rows)
                .iter()
                .map(|group| group.iter().map(RecordBatch::num_rows).collect())
                .collect()
        };
        assert_eq!(sizes(4), [vec![4], vec![1, 1, 2], vec![4]]);
        assert_eq!(sizes(6), [vec![5, 1], vec![6]]);
        assert_eq!(sizes(usize::MAX), [vec![5, 1, 6]]);
        assert!(split_into_row_groups(&[batch(0..0)?], 4).is_empty());
        Ok(())
    }

    #[test]
    fn test_parquet_compression_defaults_to_zstd_level_1() {
        use parquet::basic::{Compression, GzipLevel, ZstdLevel};
        let zstd1 = Compression::ZSTD(ZstdLevel::try_new(1).unwrap());
        assert_eq!(parquet_compression(None), zstd1);
        assert_eq!(parquet_compression(Some("zstd")), zstd1);
        assert_eq!(parquet_compression(Some("ZSTD")), zstd1);
        // A named codec wins over the default.
        assert_eq!(parquet_compression(Some("snappy")), Compression::SNAPPY);
        assert_eq!(parquet_compression(Some("SNAPPY")), Compression::SNAPPY);
        assert_eq!(parquet_compression(Some("none")), Compression::UNCOMPRESSED);
        assert_eq!(
            parquet_compression(Some("gzip")),
            Compression::GZIP(GzipLevel::try_new(6).unwrap())
        );
        assert_eq!(parquet_compression(Some("lz4")), Compression::LZ4);
    }

    #[test]
    fn test_record_key_columns_are_written_without_a_dictionary() {
        use parquet::file::properties::WriterProperties;
        use parquet::schema::types::ColumnPath;
        let props = |record_key_fields: &[&str]| {
            let fields: Vec<String> = record_key_fields.iter().map(|f| f.to_string()).collect();
            without_dictionary_for_record_keys(WriterProperties::builder(), &fields).build()
        };
        let dictionary = |props: &WriterProperties, column: &str| {
            let path = column.split('.').map(str::to_string).collect();
            props.dictionary_enabled(&ColumnPath::new(path))
        };

        let single = props(&["id"]);
        assert!(!dictionary(&single, "_hoodie_record_key"));
        assert!(!dictionary(&single, "_hoodie_commit_seqno"));
        assert!(!dictionary(&single, "id"));
        assert!(dictionary(&single, "_hoodie_commit_time"));
        assert!(dictionary(&single, "_hoodie_partition_path"));
        assert!(dictionary(&single, "_hoodie_file_name"));
        assert!(dictionary(&single, "city"));

        // Each part of a composite key repeats across records.
        let composite = props(&["order", "item"]);
        assert!(!dictionary(&composite, "_hoodie_record_key"));
        assert!(dictionary(&composite, "order"));
        assert!(dictionary(&composite, "item"));

        assert!(!dictionary(&props(&["key.id"]), "key.id"));
        assert!(!dictionary(&props(&[]), "_hoodie_commit_seqno"));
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

        let schema = Schema::new(vec![Field::new(
            "m",
            DataType::Map(
                std::sync::Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("keys", DataType::Utf8, false),
                            Field::new("values", DataType::Int64, true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            false,
        )]);
        // Either a mapped type or a hard error is acceptable long-term; today
        // unmapped compound types must error rather than degrade to string.
        assert!(arrow_schema_to_avro_json(&schema).is_err());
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

    /// The base file bloom filter is off by default, on when asked for or when
    /// the index type needs it, and sized by Java's configs.
    #[tokio::test]
    async fn test_base_file_bloom_filter_config_resolution() {
        async fn config(options: &[(&str, &str)]) -> Option<BloomFilterConfig> {
            let dir = tempfile::tempdir().unwrap();
            let mut builder = crate::table::Table::create(dir.path().to_str().unwrap())
                .with_table_name("t")
                .with_record_key_fields(["id"]);
            for (key, value) in options {
                builder = builder.with_option(key, *value);
            }
            base_file_bloom_filter_config(&builder.create().await.unwrap())
        }
        assert_eq!(config(&[]).await, None);
        let enabled = ("hoodie.parquet.bloom.filter.enabled", "true");
        assert_eq!(config(&[enabled]).await, Some(BloomFilterConfig::default()));
        let disabled = ("hoodie.parquet.bloom.filter.enabled", "false");
        assert_eq!(config(&[disabled]).await, None);
        assert_eq!(
            config(&[disabled, ("hoodie.index.type", "GLOBAL_BLOOM")]).await,
            Some(BloomFilterConfig::default())
        );
        assert_eq!(
            config(&[
                enabled,
                ("hoodie.bloom.index.filter.type", "simple"),
                ("hoodie.index.bloom.num_entries", "100"),
                ("hoodie.index.bloom.fpp", "0.01"),
                ("hoodie.bloom.index.filter.dynamic.max.entries", "500"),
            ])
            .await,
            Some(BloomFilterConfig {
                filter_type: BloomFilterType::Simple,
                num_entries: 100,
                fpp: 0.01,
                max_entries: 500,
            })
        );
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
