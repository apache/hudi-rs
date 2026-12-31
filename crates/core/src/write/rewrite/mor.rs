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

//! Merge-on-read upsert, update and delete: log blocks appended to the file
//! groups the index locates, with inserts written to new base file groups.

use super::*;
use crate::file_group::reader_v2::record_context::RecordContext;
use crate::file_group::reader_v2::record_merger::should_keep_newer_ordering;
use std::sync::Arc;

pub(super) struct MorFileLocation {
    pub(super) file_id: String,
    pub(super) partition_path: String,
    /// `None` for a log-only file group (e.g. a Spark delta commit that
    /// appended logs before any base file existed).
    pub(super) base_file_path: Option<String>,
    pub(super) base_instant: String,
}

/// Locations by record key, for callers whose keys are unique per batch.
pub(super) async fn mor_file_locations(
    table: &Table,
    keys: &[HoodieKey],
) -> Result<HashMap<String, Arc<MorFileLocation>>> {
    Ok(mor_key_locations(table, keys)
        .await?
        .into_iter()
        .map(|(key, location)| (key.record_key, location))
        .collect())
}

/// The location of each latest slice, by partition then file id.
type SliceFiles = HashMap<String, HashMap<String, Arc<MorFileLocation>>>;

async fn latest_slice_files(table: &Table) -> Result<SliceFiles> {
    let mut slices_by_file_id = SliceFiles::new();
    for slice in table.plan_file_slices(&ReadOptions::new()).await? {
        let location = MorFileLocation {
            file_id: slice.file_id().to_string(),
            partition_path: slice.partition_path.clone(),
            base_file_path: slice.base_file_relative_path()?,
            base_instant: slice.base_instant_time().to_string(),
        };
        slices_by_file_id
            .entry(slice.partition_path.clone())
            .or_default()
            .insert(slice.file_id().to_string(), Arc::new(location));
    }
    Ok(slices_by_file_id)
}

/// `None` when the file group has no latest slice, as for a stale index entry
/// (group replaced, row gone): callers treat the copy as absent, so an
/// incoming record inserts instead of erroring.
fn mor_location(
    partition_path: &str,
    file_id: &str,
    slices: &SliceFiles,
) -> Option<Arc<MorFileLocation>> {
    slices.get(partition_path)?.get(file_id).cloned()
}

/// Locations by requested key: a key stored in several partitions resolves
/// per requested partition.
async fn mor_key_locations(
    table: &Table,
    keys: &[HoodieKey],
) -> Result<HashMap<HoodieKey, Arc<MorFileLocation>>> {
    let index = crate::index::for_table_checked(table).await;
    let (tagged, slices) = index
        .lookup_with_plan(index.tag_location(table, keys), latest_slice_files(table))
        .await?;
    Ok(tagged
        .into_iter()
        .filter_map(|(key, location)| {
            let location = location?;
            let location = mor_location(&location.partition_path, &location.file_id, &slices)?;
            Some((key, location))
        })
        .collect())
}

pub(super) async fn mor_upsert_batches(
    table: &mut Table,
    batches: &[RecordBatch],
    options: UpsertOptions,
) -> Result<WriteResult> {
    mor_upsert_rows(table, batches, options, None).await
}

/// The file groups that rows selected by their values were read from.
struct RowGroups {
    /// The (partition path, file id) of each row.
    of_rows: Vec<(String, String)>,
    /// The [`keys_stored_twice`] of those file groups, empty without a record index.
    stored_twice: HashSet<(String, String, String)>,
}

/// Upserts each row to the file group its key is located in or, when
/// `row_groups` names the one each row was read from, to that one. Rows that
/// share a key are then not deduplicated, as each updates its own copy.
async fn mor_upsert_rows(
    table: &mut Table,
    batches: &[RecordBatch],
    options: UpsertOptions,
    row_groups: Option<&RowGroups>,
) -> Result<WriteResult> {
    ensure_mor_merge_supported(table)?;
    if options.update_columns.is_some() {
        return Err(CoreError::Unsupported(
            "partial updates are not yet supported for MERGE_ON_READ tables".to_string(),
        ));
    }
    if batches.is_empty() {
        return Err(CoreError::Write(
            "upsert requires at least one RecordBatch".to_string(),
        ));
    }

    let batches = &validate_write_input(table, batches, "upsert").await?;
    let incoming = concat(batches)?;
    let ordering_fields = event_time_ordering_fields(&table.hudi_configs)?;
    // Derived before the instant is fenced, so input the key generator
    // refuses leaves no timeline trace.
    let (incoming, tagged_keys) = if row_groups.is_some() {
        let keys = hoodie_keys_for_batch(&table.hudi_configs, &incoming, None)?;
        (incoming, keys)
    } else {
        deduplicate_and_key(table, &incoming, &ordering_fields)?
    };
    let clustering = PendingClustering::of_listed(table).await?;
    let (instant, fencing) = begin_deltacommit(table, "UPSERT").await?;
    let instant_time_millis = if is_record_index_enabled(table) {
        Some(crate::write::metadata::instant_millis(
            &table.hudi_configs,
            &instant,
        )?)
    } else {
        None
    };
    let incoming_keys: Vec<String> = tagged_keys.iter().map(|k| k.record_key.clone()).collect();
    // The instant is fenced while the write looks its keys up and plans.
    let locate = async {
        let Some(row_groups) = row_groups else {
            let mut by_key = mor_file_locations(table, &tagged_keys).await?;
            return Ok(incoming_keys.iter().map(|key| by_key.remove(key)).collect());
        };
        let slices = latest_slice_files(table).await?;
        row_groups
            .of_rows
            .iter()
            .map(|(partition_path, file_id)| {
                mor_location(partition_path, file_id, &slices)
                    .map(Some)
                    .ok_or_else(|| {
                        CoreError::Write(format!(
                            "missing latest file slice for file group '{file_id}' in '{partition_path}'"
                        ))
                    })
            })
            .collect()
    };
    let locations: Vec<Option<Arc<MorFileLocation>>> =
        planned_while_fencing(table, locate, fencing).await?;
    let mut update_indices: HashMap<(String, String), Vec<u32>> = HashMap::new();
    let mut insert_indices_by_partition: HashMap<String, Vec<u32>> = HashMap::new();
    let mut updates = 0;
    let mut inserts = 0;
    // Update-partition-path (global index): a key whose incoming partition
    // differs from its located one moves — tombstoned in the old group via a
    // delete log block, inserted into its new partition.
    let mut moved_tombstones: HashMap<(String, String), Vec<HoodieKey>> = HashMap::new();
    // Merge-before-move (Java parity, see the COW path): a cross-partition
    // update that loses the event-time merge is appended to the OLD group as
    // a plain update; the reader-side merge keeps the old row.
    let mut moved_candidates: HashMap<String, Vec<HoodieKey>> = HashMap::new();
    let mut mor_slice_by_file_id: HashMap<String, crate::file_group::file_slice::FileSlice> =
        HashMap::new();
    for slice in table.plan_file_slices(&ReadOptions::new()).await? {
        mor_slice_by_file_id.insert(slice.file_id().to_string(), slice);
    }
    for (index, key) in incoming_keys.iter().enumerate() {
        let incoming_partition = tagged_keys
            .get(index)
            .map(|k| k.partition_path.clone())
            .unwrap_or_default();
        if let Some(location) = &locations[index]
            && location.partition_path != incoming_partition
        {
            moved_candidates
                .entry(location.file_id.clone())
                .or_default()
                .push(HoodieKey {
                    record_key: key.clone(),
                    partition_path: location.partition_path.clone(),
                });
        }
    }
    let rejected_moves = moved_keys_rejected_by_event_time(
        table,
        &incoming,
        &moved_candidates,
        &mor_slice_by_file_id,
        &ordering_fields,
    )
    .await?;
    // Delete markers follow Java's append handle: one that would land as a
    // new row writes nothing, a partition move only tombstones the stored
    // row, and an in-place marker is logged for the reader to merge. The
    // record index forgets every key whose stored row the marker removes.
    let delete_markers = delete_marker_rows(&incoming);
    let mut index_deletes: Vec<HoodieKey> = Vec::new();
    let mut in_place_deletes: HashMap<String, HashMap<String, Vec<usize>>> = HashMap::new();
    let mut in_place_index_deletes: Vec<(usize, &MorFileLocation)> = Vec::new();
    for (index, key) in incoming_keys.iter().enumerate() {
        let incoming_partition = tagged_keys
            .get(index)
            .map(|k| k.partition_path.clone())
            .unwrap_or_default();
        match &locations[index] {
            Some(location)
                if location.partition_path == incoming_partition
                    || rejected_moves.contains(key) =>
            {
                update_indices
                    .entry((location.partition_path.clone(), location.file_id.clone()))
                    .or_default()
                    .push(index as u32);
                if !delete_markers[index] {
                    updates += 1;
                }
                if delete_markers[index] {
                    in_place_deletes
                        .entry(location.file_id.clone())
                        .or_default()
                        .entry(key.clone())
                        .or_default()
                        .push(index);
                    in_place_index_deletes.push((index, location.as_ref()));
                }
            }
            Some(location) => {
                let doomed = HoodieKey {
                    record_key: key.clone(),
                    partition_path: location.partition_path.clone(),
                };
                if delete_markers[index] {
                    index_deletes.push(doomed.clone());
                } else {
                    insert_indices_by_partition
                        .entry(incoming_partition)
                        .or_default()
                        .push(index as u32);
                }
                moved_tombstones
                    .entry((location.partition_path.clone(), location.file_id.clone()))
                    .or_default()
                    .push(doomed);
                if !delete_markers[index] {
                    updates += 1;
                }
            }
            None if delete_markers[index] => {}
            None => {
                insert_indices_by_partition
                    .entry(incoming_partition)
                    .or_default()
                    .push(index as u32);
                inserts += 1;
            }
        }
    }
    // A stale in-place marker loses the reader's event-time merge and leaves
    // the stored row, and its index entry, in place.
    let stale_deletes = rows_rejected_by_event_time(
        table,
        &incoming,
        &in_place_deletes,
        &mor_slice_by_file_id,
        &ordering_fields,
    )
    .await?;
    in_place_index_deletes.retain(|(row, _)| !stale_deletes.contains(row));
    let delete_count = index_deletes.len() + in_place_index_deletes.len();
    if let Some(row_groups) = row_groups
        && instant_time_millis.is_some()
        && !in_place_index_deletes.is_empty()
    {
        // Rows selected by their values, not through the index: an entry goes
        // only with the copy of its key that it names.
        let deleted_keys: Vec<&str> = in_place_index_deletes
            .iter()
            .map(|(row, _)| incoming_keys[*row].as_str())
            .collect();
        if let Some(indexed) =
            indexed_file_groups_to_empty(table, &deleted_keys, &row_groups.stored_twice).await?
        {
            in_place_index_deletes.retain(|(row, location)| {
                names_file_group(
                    &indexed,
                    &incoming_keys[*row],
                    &location.partition_path,
                    &location.file_id,
                )
            });
        }
    }
    index_deletes.extend(
        in_place_index_deletes
            .into_iter()
            .map(|(row, location)| HoodieKey {
                record_key: incoming_keys[row].clone(),
                partition_path: location.partition_path.clone(),
            }),
    );

    let storage = table.file_system_view.storage.clone();
    // Inserts go to new base file groups of ~max.file.size records each, never
    // to log files: Java's SIMPLE and BLOOM indexes read only base files, so a
    // key inserted into a log would be inserted again by a Java writer.
    let sizing = crate::write::sizing::SizingConfig::from_table(table);
    let avg_record_size = crate::write::sizing::average_record_size(table, &sizing).await;
    let slices_by_partition = crate::write::sizing::latest_slices_by_partition(table).await?;
    let mut new_group_inserts: Vec<(String, String, String, Vec<u32>)> = Vec::new();
    for (partition, indices) in insert_indices_by_partition {
        let assignments = crate::write::sizing::assign_insert_buckets(
            indices.len(),
            &[],
            avg_record_size,
            &sizing,
        );
        let mut cursor = 0usize;
        for (_, count) in assignments {
            let chunk = indices[cursor..cursor + count].to_vec();
            cursor += count;
            let file_id = crate::write::new_file_id();
            let file_name = format!("{file_id}_0-0-0_{instant}.parquet");
            new_group_inserts.push((partition.clone(), file_id, file_name, chunk));
        }
    }
    // Log-append targets: tagged updates, per file group.
    let log_tasks: HashMap<(String, String), Vec<u32>> = update_indices;
    refuse_pending_clustering(
        table,
        &instant,
        Action::DeltaCommit,
        &clustering,
        "upsert",
        log_tasks
            .keys()
            .chain(moved_tombstones.keys())
            .map(|(partition, file_id)| (partition.as_str(), file_id.as_str())),
    )
    .await?;
    // (partition, file_id) -> (base file name, base instant) from latest slices.
    let mut base_by_group: HashMap<(String, String), (String, String)> = HashMap::new();
    for (partition, slices) in &slices_by_partition {
        for slice in slices {
            base_by_group.insert(
                (partition.clone(), slice.file_id().to_string()),
                (
                    // Empty for log-only groups; the delta write stat's
                    // `baseFile` is empty in that case, matching Java.
                    slice
                        .base_file
                        .as_ref()
                        .map(|base_file| base_file.file_name())
                        .unwrap_or_default(),
                    slice.base_instant_time().to_string(),
                ),
            );
        }
    }

    // Plan markers before any data file is put: new base files and (tv8+)
    // new log files are both CREATE markers.
    let mut planned_markers = Vec::new();
    for (partition_path, _, file_name, _) in &new_group_inserts {
        planned_markers.push(crate::write::markers::Marker::create(
            partition_path,
            file_name,
        ));
    }
    // Moved-key tombstones write their own delete log (version 1); a group
    // also receiving data this commit rolls its data log to version 2.
    for (partition_path, file_id) in moved_tombstones.keys() {
        let log_name = format!(".{file_id}_{instant}.log.1_0-0-0");
        planned_markers.push(crate::write::markers::Marker::create(
            partition_path,
            &log_name,
        ));
    }
    for (partition_path, file_id) in log_tasks.keys() {
        let version = if moved_tombstones.contains_key(&(partition_path.clone(), file_id.clone())) {
            2
        } else {
            1
        };
        let log_name = format!(".{file_id}_{instant}.log.{version}_0-0-0");
        planned_markers.push(crate::write::markers::Marker::create(
            partition_path,
            &log_name,
        ));
    }
    // Stored while the files are prepared and encoded; each put waits for them.
    let markers =
        crate::write::markers::MarkersGate::new(storage.clone(), instant.clone(), planned_markers);

    let mut stats = Vec::new();
    let mut written_paths = Vec::<String>::new();
    let mut files_mdt = Vec::new();
    let mut rli_entries: Vec<RecordIndexEntry> =
        if let Some(instant_time_millis) = instant_time_millis {
            index_deletes
                .into_iter()
                .map(|key| RecordIndexEntry {
                    record_key: key.record_key,
                    partition_path: key.partition_path,
                    file_id: String::new(),
                    instant_time_millis,
                    is_deleted: true,
                })
                .collect()
        } else {
            Vec::new()
        };
    let mut stats_updates = Vec::new();
    // Delete log blocks for keys that moved partitions.
    for ((partition_path, file_id), moved) in &moved_tombstones {
        let log_name = format!(".{file_id}_{instant}.log.1_0-0-0");
        let log_file = relative_data_path(partition_path, &log_name);
        crate::write::ensure_partition_metadata(storage.as_ref(), partition_path, &instant).await?;
        let pairs: Vec<(String, String)> = moved
            .iter()
            .map(|key| (key.record_key.clone(), key.partition_path.clone()))
            .collect();
        // Ordering value 0 is Java's DEFAULT_ORDERING_VALUE, which readers
        // treat as "natural order": the delete wins regardless of the doomed
        // row's event-time ordering (BufferedRecordMergerFactory
        // deltaMergeDeleteRecord). Required for partition moves, where the
        // evicted row may carry a higher ordering value than the mover.
        let content = crate::write::build_delete_log_block(&instant, &pairs, 0)?;
        let size = content.len() as i64;
        markers.stored().await?;
        storage.put_file(&log_file, content).await?;
        written_paths.push(log_file.clone());
        files_mdt.push((partition_path.clone(), log_name.clone(), size, false));
        stats.push(HoodieWriteStat {
            file_id: Some(file_id.clone()),
            path: Some(log_file),
            base_file: Some(String::new()),
            log_files: Some(vec![log_name]),
            num_writes: Some(0),
            num_deletes: Some(moved.len() as i64),
            total_write_bytes: Some(size),
            file_size_in_bytes: Some(size),
            total_log_records: Some(moved.len() as i64),
            total_log_files: Some(1),
            total_log_blocks: Some(1),
            partition_path: Some(partition_path.clone()),
            ..Default::default()
        });
    }
    let props = crate::write::file::parquet_writer_props(&table.hudi_configs);
    let bloom = crate::write::file::base_file_bloom_filter_config(&table.hudi_configs);
    let collect_ranges = is_column_stats_enabled(table);
    let parallelism = crate::write::write_task_parallelism(table);

    // New base file groups: prepare sequentially.
    let targets = std::sync::Arc::new(options.variant_shredding);
    let encode = |batches| {
        let targets = targets.clone();
        move || crate::write::variant::encode_batches(batches, &targets)
    };
    let mut insert_prepared: Vec<(usize, Vec<RecordBatch>, String)> = Vec::new();
    for (index, (partition_path, _, file_name, insert_indices)) in
        new_group_inserts.iter().enumerate()
    {
        let insert_batch = take_batch(&incoming, insert_indices)?;
        crate::write::ensure_partition_metadata(storage.as_ref(), partition_path, &instant).await?;
        let keys: Vec<&HoodieKey> = insert_indices
            .iter()
            .map(|row| &tagged_keys[*row as usize])
            .collect();
        let prepared = vec![prepare_batch_for_write_with_keys(
            &table.hudi_configs,
            &insert_batch,
            &keys,
            &instant,
            file_name,
        )?];
        let base_file_path = relative_data_path(partition_path, file_name);
        insert_prepared.push((index, prepared, base_file_path));
    }
    // Each file task reports its file once encoded, for the metadata updates.
    let mut encoded = Vec::new();
    let mut before_put = || {
        let (sender, receiver) = futures::channel::oneshot::channel();
        encoded.push(receiver);
        Some(crate::write::BeforePut {
            markers: markers.clone(),
            encoded: Some(sender),
        })
    };
    let insert_tasks: Vec<
        futures::future::BoxFuture<'static, Result<crate::write::FileTaskOutput>>,
    > = insert_prepared
        .iter()
        .map(|(_, prepared, path)| {
            crate::write::parquet_file_task(
                storage.clone(),
                props.clone(),
                bloom,
                encode(prepared.clone()),
                path.clone(),
                collect_ranges,
                before_put(),
            )
        })
        .collect();
    // Log-append tasks: prepare sequentially.
    struct LogTaskPlan {
        partition_path: String,
        file_id: String,
        log_name: String,
        log_file: String,
        base_basename: String,
        base_instant: String,
        update_count: usize,
        delete_marker_count: usize,
        prepared: Vec<RecordBatch>,
    }
    let mut log_plans: Vec<LogTaskPlan> = Vec::new();
    for ((partition_path, file_id), update_rows) in log_tasks {
        let (base_basename, base_instant) = base_by_group
            .get(&(partition_path.clone(), file_id.clone()))
            .cloned()
            .ok_or_else(|| {
                CoreError::Write(format!(
                    "missing latest file slice for file group '{file_id}' in '{partition_path}'"
                ))
            })?;
        let version = if moved_tombstones.contains_key(&(partition_path.clone(), file_id.clone())) {
            2
        } else {
            1
        };
        let log_name = format!(".{file_id}_{instant}.log.{version}_0-0-0");
        let log_file = relative_data_path(&partition_path, &log_name);
        crate::write::ensure_partition_metadata(storage.as_ref(), &partition_path, &instant)
            .await?;
        let update_batch = take_batch(&incoming, &update_rows)?;
        let keys: Vec<&HoodieKey> = update_rows
            .iter()
            .map(|row| &tagged_keys[*row as usize])
            .collect();
        let delete_marker_count = update_rows
            .iter()
            .filter(|row| delete_markers[**row as usize])
            .count();
        // Java's append handle stamps log records with the file group id.
        let prepared = vec![prepare_batch_for_write_with_keys(
            &table.hudi_configs,
            &update_batch,
            &keys,
            &instant,
            &file_id,
        )?];
        log_plans.push(LogTaskPlan {
            partition_path,
            file_id,
            log_name,
            log_file,
            base_basename,
            base_instant,
            update_count: update_rows.len(),
            delete_marker_count,
            prepared,
        });
    }
    let log_write_tasks = log_plans
        .iter()
        .map(|plan| -> Result<_> {
            let schema_json = crate::write::append::arrow_schema_to_avro_json(
                plan.prepared[0].schema().as_ref(),
            )?;
            Ok(crate::write::log_file_task(
                storage.clone(),
                props.clone(),
                encode(plan.prepared.clone()),
                plan.log_file.clone(),
                instant.clone(),
                schema_json,
                collect_ranges,
                before_put(),
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    // The new base files and the logs are encoded and put on one pool.
    let num_insert_tasks = insert_tasks.len();
    let mut file_tasks = insert_tasks;
    file_tasks.extend(log_write_tasks);
    // The metadata partitions are updated while the files are put, once
    // every file is encoded: the updates need only the files' sizes and
    // column ranges, and the metadata delta commit, completed after both,
    // keeps them from readers till then.
    let schema = incoming.schema();
    let metadata_commit_fenced = crate::write::metadata::fences_metadata_commit_with_instant(table);
    let updated = async {
        let mut outputs = Vec::with_capacity(encoded.len());
        for receiver in encoded {
            // A task that failed before encoding its file reports why itself.
            let Ok(output) = receiver.await else {
                return None;
            };
            outputs.push(output);
        }
        let (insert_outputs, log_outputs) = outputs.split_at(insert_prepared.len());
        for ((index, _, _), output) in insert_prepared.iter().zip(insert_outputs) {
            let (partition_path, file_id, file_name, insert_indices) = &new_group_inserts[*index];
            if let Some(ranges) = &output.ranges {
                stats_updates.push(crate::write::metadata::StatsFileUpdate {
                    partition_path: partition_path.clone(),
                    file_name: file_name.clone(),
                    ranges: ranges.clone(),
                });
            }
            files_mdt.push((
                partition_path.clone(),
                file_name.clone(),
                output.size,
                false,
            ));
            if let Some(instant_time_millis) = instant_time_millis {
                rli_entries.extend(insert_indices.iter().map(|row| {
                    let key = &tagged_keys[*row as usize];
                    RecordIndexEntry {
                        record_key: key.record_key.clone(),
                        partition_path: partition_path.clone(),
                        file_id: file_id.clone(),
                        instant_time_millis,
                        is_deleted: false,
                    }
                }));
            }
        }
        for (plan, output) in log_plans.iter().zip(log_outputs) {
            // Java HoodieAppendHandle collects column ranges for log
            // appends; keyed by the log file name in column_stats.
            if let Some(ranges) = &output.ranges {
                stats_updates.push(crate::write::metadata::StatsFileUpdate {
                    partition_path: plan.partition_path.clone(),
                    file_name: plan.log_name.clone(),
                    ranges: ranges.clone(),
                });
            }
            files_mdt.push((
                plan.partition_path.clone(),
                plan.log_name.clone(),
                output.size,
                false,
            ));
        }
        let updates = crate::write::MetadataTableUpdates {
            files: files_mdt,
            record_index: std::mem::take(&mut rli_entries),
            record_index_inserts: Vec::new(),
            record_index_stats: None,
            column_stats: std::mem::take(&mut stats_updates),
            replaced_paths: Vec::new(),
            metadata_commit_fenced,
        };
        Some(crate::write::update_metadata_table(table, &instant, schema.as_ref(), updates).await)
    };
    let (stored, mut insert_results, updated) = futures::join!(
        markers.finish(),
        crate::write::run_write_tasks(file_tasks, parallelism),
        updated
    );
    let log_results = insert_results.split_off(num_insert_tasks);
    let mut first_error = stored.err();
    for ((index, _, path), result) in insert_prepared.iter().zip(insert_results) {
        let (partition_path, file_id, file_name, insert_indices) = &new_group_inserts[*index];
        match result {
            Ok(output) => {
                written_paths.push(path.clone());
                stats.push(HoodieWriteStat {
                    file_id: Some(file_id.clone()),
                    path: Some(path.clone()),
                    // Basename only — FileGroup builder joins partition_path + name.
                    base_file: Some(file_name.clone()),
                    prev_commit: Some("null".to_string()),
                    num_writes: Some(insert_indices.len() as i64),
                    num_inserts: Some(insert_indices.len() as i64),
                    total_write_bytes: Some(output.size),
                    file_size_in_bytes: Some(output.size),
                    partition_path: Some(partition_path.clone()),
                    ..Default::default()
                });
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    for (plan, result) in log_plans.iter().zip(log_results) {
        match result {
            Ok(output) => {
                written_paths.push(plan.log_file.clone());
                let total = plan.update_count as i64;
                stats.push(HoodieWriteStat {
                    file_id: Some(plan.file_id.clone()),
                    path: Some(plan.log_file.clone()),
                    base_file: Some(plan.base_basename.clone()),
                    log_files: Some(vec![plan.log_name.clone()]),
                    prev_commit: Some(plan.base_instant.clone()),
                    num_writes: Some(
                        (plan.update_count as i64 - plan.delete_marker_count as i64).max(0),
                    ),
                    num_update_writes: Some(
                        (plan.update_count as i64 - plan.delete_marker_count as i64).max(0),
                    ),
                    num_inserts: Some(0),
                    num_deletes: Some(plan.delete_marker_count as i64),
                    total_write_bytes: Some(output.size),
                    file_size_in_bytes: Some(output.size),
                    total_log_records: Some(total),
                    total_log_files: Some(1),
                    total_log_blocks: Some(1),
                    partition_path: Some(plan.partition_path.clone()),
                    ..Default::default()
                });
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    let updated = match (updated, first_error) {
        (Some(Ok(updated)), None) => Ok(updated),
        (_, Some(error)) | (Some(Err(error)), None) => Err(error),
        (None, None) => Err(CoreError::Write(
            "a file task ended without encoding its file".to_string(),
        )),
    };
    let updated = match updated {
        Ok(updated) => updated,
        Err(error) => {
            for path in &written_paths {
                let _ = storage.delete_file(path).await;
            }
            return Err(error);
        }
    };
    let commit_bytes = crate::write::commit_metadata_bytes(
        table,
        "UPSERT",
        crate::write::stats_by_partition(stats),
        None,
        schema.as_ref(),
    )?;
    let completed = crate::write::complete_updated_write(
        table,
        &instant,
        Action::DeltaCommit,
        commit_bytes,
        updated,
        &written_paths,
        None,
    )
    .await?;
    crate::write::maybe_compact_inline(table).await;
    Ok(WriteResult {
        requested_time: Some(instant),
        completion_time: completed.completion_time,
        num_writes: updates + inserts,
        num_updates: updates,
        num_inserts: inserts,
        num_deletes: delete_count,
    })
}

/// Writes each matched row to the file group it was read from, so copies of its
/// key in other file groups change only if they match too.
pub(super) async fn mor_update_filter(
    table: &mut Table,
    filter: Filter,
    updates: RecordBatch,
) -> Result<WriteResult> {
    crate::write::ensure_supported_key_generator(&table.hudi_configs)?;
    ensure_mor_merge_supported(table)?;
    ensure_merging_reader_version(table, "predicate update")?;
    ensure_configured_record_key(table)?;
    let Some((old, _, _, row_file_ids)) = data_for_filter_matches(table, &filter).await? else {
        return Ok(WriteResult::default());
    };
    let mask = filters_to_row_mask(&[filter], &old)?;
    let (merged, num_updates) = apply_set_updates(&old, &mask, &updates)?;
    if num_updates == 0 {
        return Ok(WriteResult::default());
    }
    let matched_indices = mask
        .iter()
        .enumerate()
        .filter_map(|(index, matches)| matches.unwrap_or(false).then_some(index as u32))
        .collect::<Vec<_>>();
    let updated_rows = take_batch(&merged, &matched_indices)?;
    let of_rows = partition_paths_for_batch(&updated_rows)
        .into_iter()
        .zip(&matched_indices)
        .map(|(partition_path, &row)| (partition_path, row_file_ids[row as usize].clone()))
        .collect();
    // Only the entries of a record index depend on it.
    let stored_twice = if is_record_index_enabled(table) {
        keys_stored_twice(
            &batch_record_keys(table, &old)?,
            &partition_paths_for_batch(&old),
            &row_file_ids,
        )
    } else {
        HashSet::new()
    };
    let row_groups = RowGroups {
        of_rows,
        stored_twice,
    };
    // Drop meta so prepare_batches_for_write stamps the new commit instant.
    let data_only = crate::write::strip_meta_columns(&updated_rows)?;
    mor_upsert_rows(
        table,
        &[data_only],
        UpsertOptions::default(),
        Some(&row_groups),
    )
    .await
}

pub(super) async fn mor_delete_keys(
    table: &mut Table,
    delete_keys: &[HoodieKey],
) -> Result<WriteResult> {
    ensure_mor_merge_supported(table)?;
    // Every stored copy each key names, as a delete must reach all of them.
    // The keys are looked up before the instant is minted, so a compaction
    // requested meanwhile sorts below the delete: once archival drops the
    // delete's completion time, its log attaches to a slice by requested time.
    let index = crate::index::for_table_checked(table).await;
    let (groups, slices) = index
        .lookup_with_plan(
            index.stored_copy_groups(table, delete_keys),
            latest_slice_files(table),
        )
        .await?;
    let record_keys: Vec<&str> = delete_keys
        .iter()
        .map(|key| key.record_key.as_str())
        .collect();
    mor_delete_copies(table, &slices, &groups, &record_keys, None).await
}

/// Deletes each matched row's key only from the file group the row was read
/// from: a filter on a non-key column selects rows, so other stored copies of
/// the key stay, and so does the key's record index entry when it names one
/// of them or a file group that holds the key twice.
pub(super) async fn mor_delete_rows(
    table: &mut Table,
    rows: &[(HoodieKey, String)],
    stored_twice: &HashSet<(String, String, String)>,
) -> Result<WriteResult> {
    let mut grouper = crate::index::CopyGrouper::with_capacity(rows.len());
    for (position, (key, file_id)) in rows.iter().enumerate() {
        grouper.add(&key.record_key, position, &key.partition_path, file_id);
    }
    let groups = grouper.finish();
    let record_keys: Vec<&str> = rows
        .iter()
        .map(|(key, _)| key.record_key.as_str())
        .collect();
    let (slices, indexed) = futures::try_join!(
        latest_slice_files(table),
        Box::pin(indexed_file_groups_to_empty(
            table,
            &record_keys,
            stored_twice
        ))
    )?;
    mor_delete_copies(table, &slices, &groups, &record_keys, indexed.as_ref()).await
}

/// Writes one delete log block per file group in `groups` that has a latest
/// slice in `slices`, deleting the record keys at its positions in `record_keys`.
/// With `indexed`, the file group that the record index names for each key, the
/// index entry of a key is deleted only with the copy in that file group.
async fn mor_delete_copies(
    table: &mut Table,
    slices: &SliceFiles,
    groups: &[crate::index::CopyGroup],
    record_keys: &[&str],
    indexed: Option<&IndexedFileGroups>,
) -> Result<WriteResult> {
    let grouped: Vec<(Arc<MorFileLocation>, Vec<&str>)> = groups
        .iter()
        .filter_map(|group| {
            let location = mor_location(&group.partition_path, &group.file_id, slices)?;
            let keys = group
                .positions
                .iter()
                .map(|&position| record_keys[position])
                .collect();
            Some((location, keys))
        })
        .collect();
    if grouped.is_empty() {
        return Ok(WriteResult::default());
    }
    PendingClustering::of_listed(table)
        .await?
        .ensure_untouched(
            "delete",
            grouped
                .iter()
                .map(|(location, _)| (location.partition_path.as_str(), location.file_id.as_str())),
        )?;

    let instant = request_deltacommit(table, "DELETE").await?;
    let storage = table.file_system_view.storage.clone();
    // Markers for the delete log blocks before any data file is put.
    let log_name =
        |location: &MorFileLocation| format!(".{}_{instant}.log.1_0-0-0", location.file_id);
    let planned_markers: Vec<_> = grouped
        .iter()
        .map(|(location, _)| {
            crate::write::markers::Marker::create(&location.partition_path, &log_name(location))
        })
        .collect();
    // Stored while the delete blocks are built; each put waits for them.
    let markers =
        crate::write::markers::MarkersGate::new(storage.clone(), instant.clone(), planned_markers);

    let mut stats = Vec::new();
    let mut written_paths = Vec::<String>::new();
    let mut files_mdt = Vec::new();
    let mut deleted = 0;
    let instant_time_millis = if is_record_index_enabled(table) {
        Some(crate::write::metadata::instant_millis(
            &table.hudi_configs,
            &instant,
        )?)
    } else {
        None
    };
    let mut record_index = Vec::new();
    // One delete log per file group. Each task encodes its block and puts it,
    // so no more blocks than the task parallelism are held at once.
    struct DeleteLog {
        partition_path: String,
        file_id: String,
        log_name: String,
        log_file: String,
        location: Arc<MorFileLocation>,
        keys: std::sync::Arc<Vec<String>>,
    }
    let mut logs = Vec::with_capacity(grouped.len());
    let mut puts: Vec<futures::future::BoxFuture<'static, Result<()>>> =
        Vec::with_capacity(grouped.len());
    let mut sizes = Vec::with_capacity(grouped.len());
    let partitions: HashSet<&str> = grouped
        .iter()
        .map(|(location, _)| location.partition_path.as_str())
        .collect();
    crate::write::ensure_partition_metadata_bulk(
        storage.as_ref(),
        partitions,
        &instant,
        crate::write::write_task_parallelism(table),
    )
    .await?;
    for (location, keys) in grouped {
        let partition_path = location.partition_path.clone();
        let file_id = location.file_id.clone();
        let log_name = log_name(&location);
        let log_file = relative_data_path(&partition_path, &log_name);
        let keys: std::sync::Arc<Vec<String>> =
            std::sync::Arc::new(keys.into_iter().map(str::to_string).collect());
        let (size_sender, size) = futures::channel::oneshot::channel();
        sizes.push(size);
        let (put_storage, put_path, put_keys, put_partition, put_instant, put_markers) = (
            storage.clone(),
            log_file.clone(),
            keys.clone(),
            partition_path.clone(),
            instant.clone(),
            markers.clone(),
        );
        puts.push(Box::pin(async move {
            let pairs: Vec<(&str, &str)> = put_keys
                .iter()
                .map(|key| (key.as_str(), put_partition.as_str()))
                .collect();
            // orderingVal=0: Java commit-time / unknown-ordering fallback (not i64::MAX).
            let content = crate::write::build_delete_log_block(&put_instant, &pairs, 0)?;
            drop(pairs);
            let _ = size_sender.send(content.len() as i64);
            #[cfg(test)]
            encoded_delete_logs::encoded();
            // The block is built while the markers are stored; the put waits
            // for them.
            let put = async {
                put_markers.stored().await?;
                put_storage.put_file(&put_path, content).await?;
                Ok::<_, CoreError>(())
            }
            .await;
            #[cfg(test)]
            encoded_delete_logs::released();
            put
        }));
        logs.push(DeleteLog {
            partition_path,
            file_id,
            log_name,
            log_file,
            location,
            keys,
        });
    }
    let schema = table.get_schema_with_meta_fields().await?;
    let parallelism = crate::write::write_task_parallelism(table);
    let log_files: Vec<String> = logs.iter().map(|log| log.log_file.clone()).collect();
    // The metadata partitions are updated while the delete logs are put, once
    // every block is built: they need only the blocks' sizes, and the metadata
    // delta commit, completed after both, keeps the updates from readers till
    // then.
    let metadata = async {
        // A task that fails before its block is built reports its own error.
        let sizes = futures::future::try_join_all(sizes).await.ok()?;
        for (
            DeleteLog {
                partition_path,
                file_id,
                log_name,
                log_file,
                location,
                keys,
            },
            size,
        ) in logs.into_iter().zip(sizes)
        {
            deleted += keys.len();
            if let Some(instant_time_millis) = instant_time_millis {
                let removed = keys.iter().filter(|key| {
                    indexed.is_none_or(|indexed| {
                        names_file_group(indexed, key, &partition_path, &file_id)
                    })
                });
                record_index.extend(removed.map(|key| RecordIndexEntry {
                    record_key: key.clone(),
                    partition_path: partition_path.clone(),
                    file_id: String::new(),
                    instant_time_millis,
                    is_deleted: true,
                }));
            }
            files_mdt.push((partition_path.clone(), log_name.clone(), size, false));
            // Empty when the file group is log-only: Java's delta write stat
            // leaves `baseFile` empty in that case and the file-group builder
            // treats it as an unattached log file.
            let base_basename = location
                .base_file_path
                .as_deref()
                .map(|path| {
                    std::path::Path::new(path)
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or(path)
                        .to_string()
                })
                .unwrap_or_default();
            stats.push(HoodieWriteStat {
                file_id: Some(file_id),
                path: Some(log_file),
                base_file: Some(base_basename),
                log_files: Some(vec![log_name]),
                prev_commit: Some(location.base_instant.clone()),
                num_writes: Some(0),
                num_deletes: Some(keys.len() as i64),
                total_write_bytes: Some(size),
                file_size_in_bytes: Some(size),
                total_log_records: Some(keys.len() as i64),
                total_log_files: Some(1),
                total_log_blocks: Some(1),
                partition_path: Some(partition_path),
                ..Default::default()
            });
        }
        let updates = crate::write::MetadataTableUpdates {
            files: files_mdt,
            record_index,
            record_index_inserts: Vec::new(),
            record_index_stats: None,
            column_stats: Vec::new(),
            replaced_paths: Vec::new(),
            metadata_commit_fenced: crate::write::metadata::fences_metadata_commit_with_instant(
                table,
            ),
        };
        Some(crate::write::update_metadata_table(table, &instant, &schema, updates).await)
    };
    let (stored, put_results, updated) = futures::join!(
        markers.finish(),
        crate::write::run_write_tasks(puts, parallelism),
        metadata
    );
    let mut first_error = stored.err();
    for (log_file, result) in log_files.into_iter().zip(put_results) {
        match result {
            Ok(()) => written_paths.push(log_file),
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    let updated = match (first_error, updated) {
        (None, Some(Ok(updated))) => updated,
        (Some(error), _) | (None, Some(Err(error))) => {
            for path in written_paths {
                let _ = storage.delete_file(&path).await;
            }
            return Err(error);
        }
        (None, None) => {
            for path in written_paths {
                let _ = storage.delete_file(&path).await;
            }
            return Err(CoreError::Write(
                "a delete log task ended before its block was built".to_string(),
            ));
        }
    };
    let commit_bytes = crate::write::commit_metadata_bytes(
        table,
        "DELETE",
        crate::write::stats_by_partition(stats),
        None,
        &schema,
    )?;
    let completed = crate::write::complete_updated_write(
        table,
        &instant,
        Action::DeltaCommit,
        commit_bytes,
        updated,
        &written_paths,
        None,
    )
    .await?;
    crate::write::maybe_compact_inline(table).await;
    Ok(WriteResult {
        requested_time: Some(instant),
        completion_time: completed.completion_time,
        num_writes: 0,
        num_updates: 0,
        num_inserts: 0,
        num_deletes: deleted,
    })
}

/// Java merges the incoming record with the existing one BEFORE deciding a
/// partition move (HoodieIndexUtils.mergeForPartitionUpdatesAndDeletionsIfNeeded):
/// a cross-partition update that loses the event-time merge keeps the old row
/// in its old partition. Returns the record keys whose incoming rows LOSE
/// against the located slices (strictly lower ordering; ties move).
pub(super) async fn moved_keys_rejected_by_event_time<K: Clone + Eq + std::hash::Hash + Sync>(
    table: &Table,
    incoming: &RecordBatch,
    moved: &HashMap<K, Vec<HoodieKey>>, // group -> record keys moved from it
    slices: &HashMap<K, crate::file_group::file_slice::FileSlice>,
    ordering_fields: &[String],
) -> Result<HashSet<String>> {
    if moved.is_empty() || ordering_fields.is_empty() {
        return Ok(HashSet::new());
    }
    let incoming_keys = hoodie_keys_for_batch(&table.hudi_configs, incoming, None)?;
    let incoming_row_by_key: HashMap<&str, usize> = incoming_keys
        .iter()
        .enumerate()
        .map(|(row, key)| (key.record_key.as_str(), row))
        .collect();
    let moved_rows = moved
        .iter()
        .map(|(group, moved_keys)| {
            let rows_by_key = moved_keys
                .iter()
                .filter_map(|key| {
                    let row = incoming_row_by_key.get(key.record_key.as_str())?;
                    Some((key.record_key.clone(), vec![*row]))
                })
                .collect();
            (group.clone(), rows_by_key)
        })
        .collect();
    let rejected =
        rows_rejected_by_event_time(table, incoming, &moved_rows, slices, ordering_fields).await?;
    Ok(rejected
        .into_iter()
        .map(|row| incoming_keys[row].record_key.clone())
        .collect())
}

/// The rows of `incoming` that LOSE the event-time merge against the stored
/// copy of their key in the file group they are written to (strictly lower
/// ordering). `rows_by_group` maps a file group and record key to those rows; the
/// rows of one key in one file group win or lose together.
async fn rows_rejected_by_event_time<K: Eq + std::hash::Hash + Sync>(
    table: &Table,
    incoming: &RecordBatch,
    rows_by_group: &HashMap<K, HashMap<String, Vec<usize>>>,
    slices: &HashMap<K, crate::file_group::file_slice::FileSlice>,
    ordering_fields: &[String],
) -> Result<HashSet<usize>> {
    let mut rejected = HashSet::new();
    if rows_by_group.is_empty() || ordering_fields.is_empty() {
        return Ok(rejected);
    }
    let reader = table.create_file_group_reader_for_write().await?;
    for (group, rows_by_key) in rows_by_group {
        let Some(slice) = slices.get(group) else {
            continue;
        };
        let old = reader.read_file_slice(slice, &ReadOptions::new()).await?;
        if old.num_rows() == 0 {
            continue;
        }
        let old_keys = keys(&old, MetaField::RecordKey.as_ref())?;
        let ctx = RecordContext {
            ordering_field_names: ordering_fields.to_vec(),
            ..Default::default()
        };
        let (Some(old_ordering), Some(new_ordering)) = (
            ctx.get_ordering_values(&old)?,
            ctx.get_ordering_values(incoming)?,
        ) else {
            continue;
        };
        let (old_delete_markers, new_delete_markers) =
            (delete_marker_rows(&old), delete_marker_rows(incoming));
        for (old_row, old_key) in old_keys.iter().enumerate() {
            let Some(new_rows) = rows_by_key.get(old_key) else {
                continue;
            };
            if new_rows.iter().all(|&new_row| {
                !should_keep_newer_ordering(
                    (old_delete_markers[old_row], old_ordering[old_row].as_ref()),
                    (new_delete_markers[new_row], new_ordering[new_row].as_ref()),
                )
            }) {
                rejected.extend(new_rows);
            }
        }
    }
    Ok(rejected)
}

/// Merge-on-read delete log blocks encoded and not yet put, and the most held
/// at once. The count is thread-local, so it sees every write task only on a
/// current-thread runtime, as `#[tokio::test]` gives by default.
#[cfg(test)]
pub(super) mod encoded_delete_logs {
    use std::cell::Cell;

    thread_local! {
        static HELD: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    }

    pub(crate) fn encoded() {
        HELD.with(|held| {
            let (now, peak) = held.get();
            held.set((now + 1, peak.max(now + 1)));
        });
    }

    pub(crate) fn released() {
        HELD.with(|held| {
            let (now, peak) = held.get();
            held.set((now - 1, peak));
        });
    }

    /// The most held at once since the last call, which resets the count.
    pub(crate) fn take_peak() -> usize {
        HELD.with(|held| held.replace((0, 0)).1)
    }
}
