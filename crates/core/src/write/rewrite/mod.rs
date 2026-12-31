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

use std::collections::{HashMap, HashSet};
use std::str::FromStr;

use arrow::array::{Array, ArrayRef, BooleanArray, StringArray, UInt32Array};
use arrow::compute::{concat_batches, filter_record_batch};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use arrow_select::take::take;
use arrow_select::zip::zip;

use crate::Result;
use crate::config::table::HudiTableConfig::{OrderingFields, RecordMergeStrategy};
use crate::error::CoreError;
use crate::expr::ExprOperator;
use crate::expr::filter::{
    Filter, filters_to_row_mask, filters_to_row_mask_strict, validate_fields_against_schemas,
};
use crate::index::{HoodieIndex, HoodieKey, RecordLocation, is_record_index_enabled};
use crate::keygen::encodes_single_key_field_name;
use crate::keygen::record_key::{
    configured_record_key_fields, record_keys_for_batch, render_key_field,
};
use crate::merge::RecordMergeStrategyValue;
use crate::metadata::commit::HoodieWriteStat;
use crate::metadata::meta_field::MetaField;
use crate::metadata::table::encode::RecordIndexEntry;
use crate::table::{ReadOptions, Table};
use crate::timeline::instant::Action;
use crate::util::arrow::nested_column;
use crate::write::WriteResult;
use crate::write::append::{
    ensure_copy_on_write, generate_instant_time, is_layout_two, prepare_batch_for_write_with_keys,
    prepare_batches_for_write, timeline_dir,
};
use crate::write::clustering::PendingClustering;
use crate::write::keygen::{hoodie_keys_for_batch, relative_data_path};
use crate::write::metadata::is_column_stats_enabled;

mod compaction;
mod cow;
pub(crate) mod handles;
#[cfg(test)]
mod lifecycle_tests;
mod mor;
mod rows;
mod validate;

pub use compaction::CompactionResult;
pub(crate) use compaction::{await_async_compaction, compact_table, maybe_compact_inline};
use cow::*;
use mor::*;
use rows::*;
use validate::*;
pub(crate) use validate::{ensure_parquet_base_file_format, ensure_writable_table_version};

/// Options controlling an upsert.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UpsertOptions {
    /// Data columns to overwrite for matched rows. `None` replaces complete rows.
    ///
    /// On an event-time ordered table, matched rows merge by ordering value
    /// only when these columns include every ordering field. Otherwise the
    /// update wins as under commit-time ordering and the row keeps its stored
    /// ordering value.
    pub update_columns: Option<Vec<String>>,
    /// Shredding target types for top-level Variant columns in newly written
    /// base files and Parquet log blocks. Unlisted columns use unshredded storage.
    pub variant_shredding: std::collections::BTreeMap<String, arrow_schema::DataType>,
}

/// How a COW rewrite commits: same file-group slice vs replacecommit overwrite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RewriteKind {
    /// New base file slice in the same file group(s); timeline action = commit.
    Commit,
    /// Replace file groups; timeline action = replacecommit (overwrite only for now).
    Replace,
}

/// The fencing of a minted instant: stores its requested and inflight files,
/// with the metadata delta commit's when the table has a metadata table, and
/// then releases the table lock.
type Fencing = futures::future::BoxFuture<'static, Result<()>>;

/// Critical section 1: request the action. Mints the instant time under the
/// table lock and returns it with the [`Fencing`] that starts its heartbeat,
/// stores its fencing files (requested + inflight), releases the lock and
/// refuses the write when the timeline shows another writer (see
/// [`crate::write::WriteFence`]); the write's heavy work runs unlocked.
///
/// A caller may read and plan while the instant is fenced, and awaits the
/// fencing before it stores a marker or a data file. `kind` picks the
/// timeline action.
async fn begin_rewrite_instant(
    table: &Table,
    operation: &str,
    kind: RewriteKind,
) -> Result<(String, Fencing)> {
    let action = match kind {
        RewriteKind::Commit => Action::Commit,
        RewriteKind::Replace => Action::ReplaceCommit,
    };
    let requested_bytes = if kind == RewriteKind::Replace {
        crate::metadata::replace_commit::HoodieRequestedReplaceMetadata::for_operation(operation)
            .to_avro_bytes()?
    } else {
        Vec::new()
    };
    begin_instant(table, operation, action, requested_bytes).await
}

/// [`begin_rewrite_instant`] for MOR deltacommits.
async fn begin_deltacommit(table: &Table, operation: &str) -> Result<(String, Fencing)> {
    begin_instant(table, operation, Action::DeltaCommit, Vec::new()).await
}

async fn begin_instant(
    table: &Table,
    operation: &str,
    action: Action,
    requested_bytes: Vec<u8>,
) -> Result<(String, Fencing)> {
    let storage = table.file_system_view.storage.clone();
    let inflight_bytes =
        crate::write::inflight_commit_metadata_bytes(operation, is_layout_two(table))?;
    let fences_metadata_commit = crate::write::metadata::fences_metadata_commit_with_instant(table);
    let fence = crate::write::WriteFence::new(table, fences_metadata_commit)?;
    let lock = crate::write::lock::lock_provider_for(table);
    let critical_section = lock.lock().await?;
    let instant = generate_instant_time(&crate::write::metadata::timeline_timezone(
        &table.hudi_configs,
    ))
    .await;
    let fenced = instant.clone();
    let fencing = Box::pin(async move {
        fence
            .fence(
                &fenced,
                action,
                requested_bytes,
                inflight_bytes,
                critical_section,
                async {
                    if fences_metadata_commit {
                        crate::write::metadata::fence_metadata_commit(storage.as_ref(), &fenced)
                            .await?;
                    }
                    Ok(())
                },
            )
            .await
    });
    Ok((instant, fencing))
}

/// Run `plan`, which only reads, while `fencing` stores a minted instant's
/// files. The fencing is awaited even when the plan fails, so its puts are
/// never dropped in flight to land behind a later rollback, and its failure
/// is the one reported.
///
/// The index definitions the commit reads with column stats are read here
/// too; a failed read is left for the commit to take again and report.
async fn planned_while_fencing<T>(
    table: &Table,
    plan: impl Future<Output = Result<T>>,
    fencing: Fencing,
) -> Result<T> {
    let (planned, fenced, _) = futures::join!(plan, fencing, async {
        if is_column_stats_enabled(table) {
            let _ = table.index_definitions_for_write().await;
        }
    });
    fenced?;
    planned
}

/// Abort an instant [`begin_instant`] fenced that turned out to write
/// nothing. The metadata delta commit's fencing files go first: a rollback
/// finds them only through the pending data instant.
async fn abort_begun_instant(table: &Table, instant: &str, action: Action) -> Result<()> {
    if crate::write::metadata::fences_metadata_commit_with_instant(table) {
        crate::write::metadata::abort_metadata_commit(
            table.file_system_view.storage.as_ref(),
            instant,
        )
        .await?;
    }
    abort_requested_instant(table, instant, action).await
}

/// Refuse a fenced write that would write to or replace any of `groups`, given
/// as (partition path, file id), while a clustering plan reads it. The
/// instant is aborted first, so the refusal leaves nothing on the timeline.
async fn refuse_pending_clustering<'a>(
    table: &Table,
    instant: &str,
    action: Action,
    clustering: &PendingClustering,
    operation: &str,
    groups: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<()> {
    if let Err(refused) = clustering.ensure_untouched(operation, groups) {
        abort_begun_instant(table, instant, action).await?;
        return Err(refused);
    }
    Ok(())
}

/// The guard that refuses a merge worker's rewrite of a planned file group:
/// a filter-driven update or delete finds its matches only as it merges.
fn clustering_guard(
    clustering: &std::sync::Arc<PendingClustering>,
    operation: &'static str,
) -> Option<PendingClusteringGuard> {
    (!clustering.is_empty()).then(|| PendingClusteringGuard {
        planned: clustering.clone(),
        operation,
    })
}

/// [`begin_rewrite_instant`], fenced before it returns.
async fn request_rewrite_instant(
    table: &Table,
    operation: &str,
    kind: RewriteKind,
) -> Result<String> {
    let (instant, fencing) = begin_rewrite_instant(table, operation, kind).await?;
    fencing.await?;
    Ok(instant)
}

/// [`begin_deltacommit`], fenced before it returns.
async fn request_deltacommit(table: &Table, operation: &str) -> Result<String> {
    let (instant, fencing) = begin_deltacommit(table, operation).await?;
    fencing.await?;
    Ok(instant)
}

// A file id identifies a group only within its partition.
type FileGroupKey = (String, String);

fn file_group_key(location: &RecordLocation) -> FileGroupKey {
    (location.partition_path.clone(), location.file_id.clone())
}

pub async fn upsert_batches(
    table: &mut Table,
    batches: &[RecordBatch],
    mut options: UpsertOptions,
) -> Result<WriteResult> {
    crate::write::ensure_supported_key_generator(&table.hudi_configs)?;
    table.reload_timeline_for_write().await?;
    let batches = &crate::write::normalize_for_write(table, batches)?;
    ensure_configured_record_key(table)?;
    if let Some(batch) = batches
        .first()
        .filter(|_| !options.variant_shredding.is_empty())
    {
        // Check the targets before creating any timeline artifacts.
        crate::write::variant::encode_batches(vec![batch.slice(0, 0)], &options.variant_shredding)?;
    }
    if table.is_mor() {
        return mor_upsert_batches(table, batches, options).await;
    }
    ensure_rewrite_supported(table)?;
    ensure_cow_upsert_ordering_supported(table)?;
    if batches.is_empty() {
        return Err(CoreError::Write(
            "upsert requires at least one RecordBatch".to_string(),
        ));
    }
    let batches = &validate_write_input(table, batches, "upsert").await?;
    if let Some(columns) = &options.update_columns {
        let schema = batches[0].schema();
        for column in columns {
            if schema.field_with_name(column).is_err() {
                return Err(CoreError::Schema(format!(
                    "update column '{column}' is not in the write batch schema"
                )));
            }
            if MetaField::field_names_with_operation().contains(&column.as_str()) {
                return Err(CoreError::Write(format!(
                    "update column '{column}' is a Hudi meta field"
                )));
            }
        }
    }
    // The input row's delete marker applies whatever columns a partial upsert
    // selects; Java checks the incoming record for a delete before merging.
    if let Some(columns) = options.update_columns.as_mut()
        && batches[0]
            .schema()
            .field_with_name("_hoodie_is_deleted")
            .is_ok()
        && !columns.iter().any(|column| column == "_hoodie_is_deleted")
    {
        columns.push("_hoodie_is_deleted".to_string());
    }
    let input = concat(batches)?;
    // Derived before the instant is fenced, so input the key generator
    // refuses leaves no timeline trace.
    let input_keys = hoodie_keys_for_batch(&table.hudi_configs, &input, None)?;
    let clustering = std::sync::Arc::new(PendingClustering::of_listed(table).await?);
    let (instant, fencing) = begin_rewrite_instant(table, "UPSERT", RewriteKind::Commit).await?;
    let incoming = prepare_batch_for_write_with_keys(
        &table.hudi_configs,
        &input,
        &input_keys.iter().collect::<Vec<_>>(),
        &instant,
        "pending",
    )?;
    // Java dedupes the batch through the merge-mode merger
    // (BaseWriteHelper.reduceRecords), so commit-time ordering keeps the last
    // occurrence here too.
    let ordering_fields =
        upsert_ordering_fields(&table.hudi_configs, options.update_columns.as_deref())?;
    let deduplicated = deduplicate_input(&incoming, &input_keys, &ordering_fields)?;
    let incoming_hoodie_keys = if deduplicated.num_rows() == incoming.num_rows() {
        input_keys
    } else {
        hoodie_keys_for_batch(&table.hudi_configs, &deduplicated, None)?
    };
    let incoming = deduplicated;
    let delete_markers = delete_marker_rows(&incoming);
    // Small-file packing (Java UpsertPartitioner.assignInserts): assign insert
    // rows to existing small file groups first; chosen groups join the read
    // set so their rows are preserved through the rewrite.
    let sizing = crate::write::sizing::SizingConfig::from_table(table);
    let index = crate::index::for_table_checked(table).await;
    // The instant is fenced while the write looks its keys up and plans.
    let ((locations, avg_record_size), slices_by_partition) = planned_while_fencing(
        table,
        index.lookup_with_plan(
            async {
                futures::try_join!(index.tag_location(table, &incoming_hoodie_keys), async {
                    Ok(crate::write::sizing::average_record_size(table, &sizing).await)
                })
            },
            crate::write::sizing::latest_slices_by_partition(table),
        ),
        fencing,
    )
    .await?;
    let mut insert_rows_by_partition: HashMap<String, Vec<usize>> = HashMap::new();
    for (index, hoodie_key) in incoming_hoodie_keys.iter().enumerate() {
        if !delete_markers[index] && locations.get(hoodie_key).and_then(Option::as_ref).is_none() {
            insert_rows_by_partition
                .entry(hoodie_key.partition_path.clone())
                .or_default()
                .push(index);
        }
    }
    let mut insert_target_by_row: HashMap<usize, Option<FileGroupKey>> = HashMap::new();
    for (partition, rows) in &insert_rows_by_partition {
        // A group in pending clustering takes no inserts (Java
        // `UpsertPartitioner#filterSmallFilesInClustering`).
        let slices: Vec<&crate::file_group::file_slice::FileSlice> = slices_by_partition
            .get(partition)
            .map(|v| {
                v.iter()
                    .filter(|slice| clustering.instant_of(partition, slice.file_id()).is_none())
                    .collect()
            })
            .unwrap_or_default();
        let small = crate::write::sizing::small_file_groups(&slices, &sizing);
        let assignments = crate::write::sizing::assign_insert_buckets(
            rows.len(),
            &small,
            avg_record_size,
            &sizing,
        );
        let mut cursor = 0usize;
        for (bucket, count) in assignments {
            for row in &rows[cursor..cursor + count] {
                match &bucket {
                    crate::write::sizing::InsertBucket::Existing { file_id } => {
                        insert_target_by_row
                            .insert(*row, Some((partition.clone(), file_id.clone())));
                    }
                    crate::write::sizing::InsertBucket::New => {
                        insert_target_by_row.insert(*row, None);
                    }
                }
            }
            cursor += count;
        }
    }
    // MergeHandle model: route each input row to its target file group, then
    // per-group workers read+merge+write. The driver only holds the input and
    // plan metadata.
    let mut slice_by_group: HashMap<FileGroupKey, crate::file_group::file_slice::FileSlice> =
        HashMap::new();
    for (partition, slices) in &slices_by_partition {
        for slice in slices {
            slice_by_group.insert(
                (partition.clone(), slice.file_id().to_string()),
                slice.clone(),
            );
        }
    }
    // Every stored copy the input updates, deletes or moves, by the partition
    // and file id the index located it at. Inserts never reach a planned
    // group: packing skipped them.
    refuse_pending_clustering(
        table,
        &instant,
        Action::Commit,
        &clustering,
        "upsert",
        locations
            .values()
            .flatten()
            .filter(|location| slice_by_group.contains_key(&file_group_key(location)))
            .map(|location| (location.partition_path.as_str(), location.file_id.as_str())),
    )
    .await?;

    let mut updates = 0usize;
    let mut inserts = 0usize;
    let mut rows_by_group: HashMap<FileGroupKey, Vec<u32>> = HashMap::new();
    let mut new_rows_by_partition: HashMap<String, Vec<u32>> = HashMap::new();
    let mut row_target: Vec<Option<FileGroupKey>> = Vec::with_capacity(incoming.num_rows());
    // Update-partition-path (global index): a key upserted with a different
    // partition value MOVES — evicted from the group in its old partition and
    // inserted where its values say. Anything else leaves rows whose stored
    // partition columns disagree with the path they physically live in.
    let mut evictions_by_group: HashMap<FileGroupKey, HashMap<String, EvictionKind>> =
        HashMap::new();
    // Merge-before-move (Java parity): find the cross-partition updates whose
    // incoming row loses the event-time merge; they stay in their old group.
    let mut moved_candidates: HashMap<FileGroupKey, Vec<HoodieKey>> = HashMap::new();
    for hoodie_key in &incoming_hoodie_keys {
        if let Some(location) = locations.get(hoodie_key).and_then(Option::as_ref)
            && location.partition_path != hoodie_key.partition_path
        {
            let group = file_group_key(location);
            if slice_by_group.contains_key(&group) {
                moved_candidates
                    .entry(group)
                    .or_default()
                    .push(hoodie_key.clone());
            }
        }
    }
    let rejected_moves = moved_keys_rejected_by_event_time(
        table,
        &incoming,
        &moved_candidates,
        &slice_by_group,
        &ordering_fields,
    )
    .await?;
    // The keys rows are routed by: those of a partial move resolved against
    // the stored row, the incoming keys otherwise.
    let (incoming, resolved_keys) = match &options.update_columns {
        Some(columns) if !moved_candidates.is_empty() => {
            let (incoming, route_keys) = resolve_partial_moves(
                table,
                &incoming,
                &incoming_hoodie_keys,
                &moved_candidates,
                &slice_by_group,
                &rejected_moves,
                columns,
            )
            .await?;
            (incoming, Some(route_keys))
        }
        _ => (incoming, None),
    };
    let route_keys = resolved_keys.as_deref().unwrap_or(&incoming_hoodie_keys);
    let mut moved_deletes = Vec::new();
    for (index, (hoodie_key, route_key)) in incoming_hoodie_keys.iter().zip(route_keys).enumerate()
    {
        // A location whose file group has no live slice is a stale index
        // entry (its group was replaced); the row no longer exists, so the
        // incoming record is an insert (Java re-validates tags the same way).
        let located = locations
            .get(hoodie_key)
            .and_then(Option::as_ref)
            .filter(|location| slice_by_group.contains_key(&file_group_key(location)));
        // A delete marker that would land as a new row writes nothing (Java's
        // create handle skips it); on a partition move it only evicts the
        // stored row. In-place markers are resolved by the group merge.
        if delete_markers[index]
            && !located.is_some_and(|location| {
                location.partition_path == route_key.partition_path
                    || rejected_moves.contains(&hoodie_key.record_key)
            })
        {
            if let Some(location) = located {
                evictions_by_group
                    .entry(file_group_key(location))
                    .or_default()
                    .insert(hoodie_key.record_key.clone(), EvictionKind::DeleteMarker);
                moved_deletes.push((
                    hoodie_key.record_key.clone(),
                    location.partition_path.clone(),
                ));
            }
            row_target.push(None);
            continue;
        }
        let target = match located {
            Some(location) if location.partition_path == route_key.partition_path => {
                if !delete_markers[index] {
                    updates += 1;
                }
                Some(file_group_key(location))
            }
            // Losing cross-partition update: route to the OLD group as a
            // plain update; the event-time merge keeps the old row.
            Some(location) if rejected_moves.contains(&hoodie_key.record_key) => {
                if !delete_markers[index] {
                    updates += 1;
                }
                Some(file_group_key(location))
            }
            Some(location) => {
                updates += 1;
                evictions_by_group
                    .entry(file_group_key(location))
                    .or_default()
                    .insert(hoodie_key.record_key.clone(), EvictionKind::PartitionMove);
                insert_target_by_row.get(&index).cloned().flatten()
            }
            None => {
                inserts += 1;
                insert_target_by_row.get(&index).cloned().flatten()
            }
        };
        match &target {
            Some(group) => {
                rows_by_group
                    .entry(group.clone())
                    .or_default()
                    .push(index as u32);
            }
            None => new_rows_by_partition
                .entry(route_key.partition_path.clone())
                .or_default()
                .push(index as u32),
        }
        row_target.push(target);
    }

    let mut plans = Vec::new();
    let mut sorted_groups: Vec<_> = rows_by_group.into_iter().collect();
    sorted_groups.sort_by(|a, b| a.0.cmp(&b.0));
    for (group, rows) in sorted_groups {
        let (partition, file_id) = &group;
        let slice = slice_by_group.get(&group).cloned().ok_or_else(|| {
            CoreError::Write(format!(
                "missing latest file slice for file group '{file_id}' in partition '{partition}'"
            ))
        })?;
        let out_name = format!("{file_id}_0-0-0_{instant}.parquet");
        let evictions = std::sync::Arc::new(evictions_by_group.remove(&group).unwrap_or_default());
        let (partition, file_id) = group;
        plans.push(MergePlan {
            partition,
            file_id,
            out_name,
            prev_commit: slice.base_instant_time().to_string(),
            slice,
            op: GroupOp::Upsert {
                incoming: take_batch(&incoming, &rows)?,
                partial_columns: options.update_columns.clone(),
                evictions,
                by_event_time: !ordering_fields.is_empty(),
            },
        });
    }
    // Groups that only lose rows (every touched key moved away).
    let mut evict_only: Vec<_> = evictions_by_group.into_iter().collect();
    evict_only.sort_by(|a, b| a.0.cmp(&b.0));
    for (group, evicted) in evict_only {
        let (partition, file_id) = &group;
        let slice = slice_by_group.get(&group).cloned().ok_or_else(|| {
            CoreError::Write(format!(
                "missing latest file slice for file group '{file_id}' in partition '{partition}'"
            ))
        })?;
        let out_name = format!("{file_id}_0-0-0_{instant}.parquet");
        let (partition, file_id) = group;
        plans.push(MergePlan {
            partition,
            file_id,
            out_name,
            prev_commit: slice.base_instant_time().to_string(),
            slice,
            op: GroupOp::DeleteKeys {
                exact: std::sync::Arc::new(HashMap::new()),
                keys_only: std::sync::Arc::new(HashSet::new()),
                evictions: std::sync::Arc::new(evicted),
            },
        });
    }

    // Untargeted inserts open new file groups, sized by the insert bucket.
    let per_bucket = sizing.insert_records_per_bucket(avg_record_size);
    let mut new_groups = Vec::new();
    let mut new_group_by_row: HashMap<u32, FileGroupKey> = HashMap::new();
    let mut sorted_new: Vec<_> = new_rows_by_partition.into_iter().collect();
    sorted_new.sort_by(|a, b| a.0.cmp(&b.0));
    for (partition, rows) in sorted_new {
        for chunk in rows.chunks(per_bucket.max(1)) {
            let file_id = crate::write::new_file_id();
            let out_name = format!("{file_id}_0-0-0_{instant}.parquet");
            for row in chunk {
                new_group_by_row.insert(*row, (partition.clone(), file_id.clone()));
            }
            let batch = restamp_file_name(&take_batch(&incoming, chunk)?, &out_name)?;
            new_groups.push(NewGroupWrite {
                partition: partition.clone(),
                file_id,
                out_name,
                prepared: vec![batch],
            });
        }
    }

    let instant_time_millis = if is_record_index_enabled(table) {
        Some(crate::write::metadata::instant_millis(
            &table.hudi_configs,
            &instant,
        )?)
    } else {
        None
    };
    // RLI adds: every input row's final location is known from the plan. A
    // REJECTED cross-partition move keeps the old row, so its index entry
    // must carry the old partition, not the losing incoming value.
    let rli_entries = if let Some(instant_time_millis) = instant_time_millis {
        incoming_hoodie_keys
            .iter()
            .zip(row_target)
            .enumerate()
            .filter_map(|(row, (key, target))| {
                let (partition_path, file_id) =
                    target.or_else(|| new_group_by_row.get(&(row as u32)).cloned())?;
                Some(RecordIndexEntry {
                    record_key: key.record_key.clone(),
                    partition_path,
                    file_id,
                    instant_time_millis,
                    is_deleted: false,
                })
            })
            .chain(
                moved_deletes
                    .into_iter()
                    .map(|(record_key, partition_path)| RecordIndexEntry {
                        record_key,
                        partition_path,
                        file_id: String::new(),
                        instant_time_millis,
                        is_deleted: true,
                    }),
            )
            .collect()
    } else {
        Vec::new()
    };

    let schema = incoming.schema();
    commit_merge_plans(
        table,
        &instant,
        "UPSERT",
        plans,
        new_groups,
        schema,
        rli_entries,
        updates,
        inserts,
        MergeCommitOptions {
            variant_shredding: options.variant_shredding,
            // Check the actual merge group as well as the indexed locations.
            // Both checks use the partition path and file id together.
            pending_clustering: clustering_guard(&clustering, "upsert"),
            ..Default::default()
        },
    )
    .await
}

/// The (partition path, file id) of the file group that the record index names for each record key.
type IndexedFileGroups = HashMap<String, (String, String)>;

/// [`crate::index::indexed_file_groups`] without the keys that the file group named for them holds
/// twice, going by `stored_twice` of [`keys_stored_twice`]: a merge-on-read delete leaves one of
/// their rows there, so their entries stay.
async fn indexed_file_groups_to_empty(
    table: &Table,
    record_keys: &[&str],
    stored_twice: &HashSet<(String, String, String)>,
) -> Result<Option<IndexedFileGroups>> {
    let mut indexed = crate::index::indexed_file_groups(table, record_keys).await?;
    if let Some(indexed) = &mut indexed {
        for (key, partition_path, file_id) in stored_twice {
            if names_file_group(indexed, key, partition_path, file_id) {
                indexed.remove(key);
            }
        }
    }
    Ok(indexed)
}

/// Whether `indexed` names the file group `file_id` of `partition_path` for `record_key`.
fn names_file_group(
    indexed: &IndexedFileGroups,
    record_key: &str,
    partition_path: &str,
    file_id: &str,
) -> bool {
    indexed
        .get(record_key)
        .is_some_and(|(partition, file)| partition == partition_path && file == file_id)
}

pub async fn delete_filter(table: &mut Table, filter: Filter) -> Result<WriteResult> {
    table.reload_timeline_for_write().await?;
    // Key equality / IN on the record key (or meta record key) → RLI/SimpleIndex path.
    if let Some(keys) = keys_from_record_key_filter(table, &filter).await?
        && !keys.is_empty()
    {
        return delete_keys(table, &keys).await;
    }

    if table.is_mor() {
        ensure_mor_merge_supported(table)?;
        ensure_merging_reader_version(table, "predicate delete")?;
        let Some((old, _, _, row_file_ids)) = data_for_filter_matches(table, &filter).await? else {
            return Ok(WriteResult::default());
        };
        let mask = filters_to_row_mask(&[filter], &old)?;
        let record_keys = batch_record_keys(table, &old)?;
        let partitions = partition_paths_for_batch(&old);
        let matched_rows = mask
            .iter()
            .enumerate()
            .filter(|(_, matches)| matches.unwrap_or(false))
            .map(|(index, _)| {
                let key = HoodieKey {
                    record_key: record_keys[index].clone(),
                    partition_path: partitions[index].clone(),
                };
                (key, row_file_ids[index].clone())
            })
            .collect::<Vec<_>>();
        if matched_rows.is_empty() {
            return Ok(WriteResult::default());
        }
        // Only the entries of a record index depend on it.
        let stored_twice = if is_record_index_enabled(table) {
            keys_stored_twice(&record_keys, &partitions, &row_file_ids)
        } else {
            HashSet::new()
        };
        return mor_delete_rows(table, &matched_rows, &stored_twice).await;
    }

    // COW scan path — any column; no configured record key required. Each
    // file group's worker evaluates the filter itself; groups without matches
    // write nothing, and a zero-match delete aborts the fenced instant.
    ensure_rewrite_supported(table)?;
    // The columns a read returns: a table that does not populate meta fields has
    // no `_hoodie_*` column to match.
    let schema = table.data_schema_for_read().await?;
    validate_fields_against_schemas(std::slice::from_ref(&filter), [&schema])?;
    let clustering = std::sync::Arc::new(PendingClustering::of_listed(table).await?);
    let instant = request_rewrite_instant(table, "DELETE", RewriteKind::Commit).await?;
    let plans = merge_plans_for_slices(
        table,
        &instant,
        |_| true,
        |_| GroupOp::DeleteWhere {
            filter: filter.clone(),
        },
    )
    .await?;
    let schema = table.data_schema_for_read().await?;
    commit_merge_plans(
        table,
        &instant,
        "DELETE",
        plans,
        Vec::new(),
        std::sync::Arc::new(schema),
        Vec::new(),
        0,
        0,
        MergeCommitOptions {
            matched_slot: MatchedSlot::Deletes,
            abort_on_noop: true,
            indexed_copies: IndexedCopies::Lookup,
            pending_clustering: clustering_guard(&clustering, "delete"),
            ..Default::default()
        },
    )
    .await
}

/// UPDATE: set columns from a single-row `updates` batch on rows matching `filter`.
pub async fn update_filter(
    table: &mut Table,
    filter: Filter,
    updates: RecordBatch,
) -> Result<WriteResult> {
    table.reload_timeline_for_write().await?;
    let updates =
        crate::write::normalize_write_batch(&updates, crate::write::table_version(table))?;
    if updates.num_rows() != 1 {
        return Err(CoreError::Write(
            "update requires a single-row RecordBatch of SET values".to_string(),
        ));
    }
    ensure_set_columns_updatable(table, &updates)?;
    if table.is_mor() {
        return mor_update_filter(table, filter, updates).await;
    }
    ensure_rewrite_supported(table)?;
    validate_fields_against_schemas(
        std::slice::from_ref(&filter),
        [&table.data_schema_for_read().await?],
    )?;
    let schema = table.get_schema_with_meta_fields().await?;
    let meta: HashSet<&str> = MetaField::field_names_with_operation()
        .into_iter()
        .collect();
    let mut has_data_column = false;
    for field in updates.schema().fields() {
        let name = field.name();
        let Some((_, table_field)) = schema.column_with_name(name) else {
            return Err(CoreError::Schema(format!(
                "update column '{name}' is not in the table schema"
            )));
        };
        if meta.contains(name.as_str()) {
            continue;
        }
        has_data_column = true;
        if field.data_type() != table_field.data_type() {
            return Err(CoreError::Schema(format!(
                "update column '{name}' has type {} but the table column is {}",
                field.data_type(),
                table_field.data_type()
            )));
        }
    }
    if !has_data_column {
        return Err(CoreError::Write(
            "update requires at least one data column to set".to_string(),
        ));
    }
    let clustering = std::sync::Arc::new(PendingClustering::of_listed(table).await?);
    let instant = request_rewrite_instant(table, "UPSERT", RewriteKind::Commit).await?;
    let plans = merge_plans_for_slices(
        table,
        &instant,
        |_| true,
        |_| GroupOp::UpdateWhere {
            filter: filter.clone(),
            set: updates.clone(),
        },
    )
    .await?;
    let schema = table.data_schema_for_read().await?;
    commit_merge_plans(
        table,
        &instant,
        "UPSERT",
        plans,
        Vec::new(),
        std::sync::Arc::new(schema),
        Vec::new(),
        0,
        0,
        MergeCommitOptions {
            matched_slot: MatchedSlot::Updates,
            abort_on_noop: true,
            indexed_copies: IndexedCopies::Lookup,
            pending_clustering: clustering_guard(&clustering, "update"),
            ..Default::default()
        },
    )
    .await
}

/// Deletes the records named by the rows of `batches`, whose key columns render the record keys
/// as an upsert would (`keygen::delete_keys_for_batch`).
pub async fn delete_records(table: &mut Table, batches: &[RecordBatch]) -> Result<WriteResult> {
    let mut keys = Vec::with_capacity(batches.iter().map(RecordBatch::num_rows).sum());
    for batch in batches {
        keys.extend(crate::write::keygen::delete_keys_for_batch(
            &table.hudi_configs,
            batch,
        )?);
    }
    delete_keys(table, &keys).await
}

pub async fn delete_keys(table: &mut Table, delete_keys: &[HoodieKey]) -> Result<WriteResult> {
    ensure_configured_record_key(table)?;
    if delete_keys.is_empty() {
        // Nothing to write, but a table a delete is refused on still refuses it.
        table.validate_configs_for_write()?;
        ensure_parquet_base_file_format(table)?;
        if table.is_mor() {
            ensure_mor_merge_supported(table)?;
        } else {
            ensure_rewrite_supported(table)?;
        }
        return Ok(WriteResult::default());
    }
    table.reload_timeline_for_write().await?;
    if table.is_mor() {
        return mor_delete_keys(table, delete_keys).await;
    }
    ensure_rewrite_supported(table)?;
    let clustering = std::sync::Arc::new(PendingClustering::of_listed(table).await?);
    let (instant, fencing) = begin_rewrite_instant(table, "DELETE", RewriteKind::Commit).await?;
    // The instant is fenced while the keys are looked up.
    let index = crate::index::for_table_checked(table).await;
    let lookup = async {
        match index {
            // The plan the merge plans below are built from is read with the
            // lookup.
            crate::index::TableIndex::Record(_) => Ok(index
                .lookup_with_plan(
                    index.stored_copies(table, delete_keys),
                    table.plan_file_slices(&ReadOptions::new()),
                )
                .await?
                .0),
            // A simple index plans the file slices itself; without a metadata
            // table a plan beside it would only list the data files again.
            crate::index::TableIndex::Simple(_) => index.stored_copies(table, delete_keys).await,
        }
    };
    let copies = planned_while_fencing(table, lookup, fencing).await?;
    let indexed_copies = match index {
        // A requested key may also have a copy that the index does not name, in a file group
        // rewritten for another key.
        crate::index::TableIndex::Record(_) => IndexedCopies::Located(
            copies
                .iter()
                .flat_map(|(key, locations)| locations.iter().map(move |location| (key, location)))
                .map(|(key, location)| {
                    let group = (location.partition_path.clone(), location.file_id.clone());
                    (key.record_key.clone(), group)
                })
                .collect(),
        ),
        crate::index::TableIndex::Simple(_) => IndexedCopies::Removed,
    };
    refuse_pending_clustering(
        table,
        &instant,
        Action::Commit,
        &clustering,
        "delete",
        copies
            .values()
            .flatten()
            .map(|location| (location.partition_path.as_str(), location.file_id.as_str())),
    )
    .await?;
    let affected_file_ids = copies
        .values()
        .flatten()
        .map(|location| location.file_id.clone())
        .collect::<HashSet<_>>();
    if affected_file_ids.is_empty() {
        abort_begun_instant(table, &instant, Action::Commit).await?;
        return Ok(WriteResult::default());
    }
    let mut requested_exact: HashMap<String, HashSet<String>> = HashMap::new();
    for key in delete_keys
        .iter()
        .filter(|key| !key.partition_path.is_empty())
    {
        requested_exact
            .entry(key.record_key.clone())
            .or_default()
            .insert(key.partition_path.clone());
    }
    let requested_exact = std::sync::Arc::new(requested_exact);
    let requested_keys_only = std::sync::Arc::new(
        delete_keys
            .iter()
            .filter(|key| key.partition_path.is_empty())
            .map(|key| key.record_key.clone())
            .collect::<HashSet<_>>(),
    );
    let plans = merge_plans_for_slices(
        table,
        &instant,
        |slice| affected_file_ids.contains(slice.file_id()),
        |_| GroupOp::DeleteKeys {
            exact: requested_exact.clone(),
            keys_only: requested_keys_only.clone(),
            evictions: std::sync::Arc::new(HashMap::new()),
        },
    )
    .await?;
    let schema = table.data_schema_for_read().await?;
    commit_merge_plans(
        table,
        &instant,
        "DELETE",
        plans,
        Vec::new(),
        std::sync::Arc::new(schema),
        Vec::new(),
        0,
        0,
        MergeCommitOptions {
            matched_slot: MatchedSlot::Deletes,
            abort_on_noop: true,
            indexed_copies,
            // Candidates are picked by file id alone, so when two partitions share
            // one a group the lookup did not name can match a requested key.
            pending_clustering: clustering_guard(&clustering, "delete"),
            ..Default::default()
        },
    )
    .await
}

/// Enumerate the latest file slices' (file id, base path) pairs — the
/// metadata a replace commit needs — without reading any data. `partitions`
/// limits the listing; `None` covers the whole table.
#[allow(clippy::type_complexity)]
async fn replaced_groups_from_listing(
    table: &Table,
    partitions: Option<&HashSet<String>>,
) -> Result<(
    Vec<String>,
    Vec<String>,
    Vec<(String, String)>,
    Vec<crate::file_group::file_slice::FileSlice>,
    Vec<String>,
)> {
    let slices = table.plan_file_slices(&ReadOptions::new()).await?;
    let mut file_ids = Vec::new();
    let mut old_paths = Vec::new();
    // Log-only MOR slices have no base path but must still be excluded by
    // the replace commit, or their records outlive the overwrite.
    let mut log_only = Vec::new();
    let mut replaced_log_paths = Vec::new();
    let mut replaced_slices = Vec::new();
    for slice in slices {
        if let Some(partitions) = partitions
            && !partitions.contains(&slice.partition_path)
        {
            continue;
        }
        match slice.base_file_relative_path()? {
            Some(path) => {
                file_ids.push(slice.file_id().to_string());
                old_paths.push(path);
            }
            None => log_only.push((slice.partition_path.clone(), slice.file_id().to_string())),
        }
        // Log files of replaced slices are replaced too, but they must stay
        // OUT of `old_paths`, which is positionally zipped with `file_ids`.
        for log in &slice.log_files {
            replaced_log_paths.push(relative_data_path(&slice.partition_path, &log.file_name()));
        }
        replaced_slices.push(slice);
    }
    Ok((
        file_ids,
        old_paths,
        log_only,
        replaced_slices,
        replaced_log_paths,
    ))
}

/// The (partition, file id) of each latest file slice of the table that
/// [`replaced_groups_from_listing`] lists: the file groups an overwrite of
/// the whole table replaces.
pub(crate) async fn latest_file_groups(table: &Table) -> Result<Vec<(String, String)>> {
    let (.., slices, _) = replaced_groups_from_listing(table, None).await?;
    Ok(slices
        .into_iter()
        .map(|slice| (slice.partition_path.clone(), slice.file_id().to_string()))
        .collect())
}

/// RLI tombstones for keys that a replace commit drops.
///
/// Java emits these at replacecommit time (BaseRecordIndexer's left-anti-join
/// of the replaced groups' keys against the commit's upserts): without them the
/// index keeps pointing at replaced file groups forever — there is no cleaner
/// to remove them — and a Java writer, whose tagging does no live-slice
/// validation, routes updates into dead groups.
///
/// Reads one replaced slice at a time, projected to the record-key column, so
/// no file group's data columns are ever materialized. The returned tombstone
/// list is still proportional to the number of dropped keys, which is inherent
/// to the operation: Java does the same work spread across a Spark job, while
/// this writer is single-node (see docs/gaps.md).
async fn rli_deletes_for_replaced_groups(
    table: &Table,
    replaced: &[crate::file_group::file_slice::FileSlice],
    surviving_keys: &HashSet<String>,
    instant: &str,
) -> Result<Vec<RecordIndexEntry>> {
    if !is_record_index_enabled(table) || replaced.is_empty() {
        return Ok(Vec::new());
    }
    let populates_meta_fields = cow::populates_meta_fields(&table.hudi_configs);
    // Record keys only: never materialize a replaced group's data columns.
    // Without populated meta fields the keys are derived from the configured
    // record key fields, as the rows were keyed when they were written.
    let options = if populates_meta_fields {
        ReadOptions::new().with_projection([MetaField::RecordKey.as_ref()])
    } else {
        ReadOptions::new().with_projection(crate::keygen::record_key::configured_record_key_fields(
            &table.hudi_configs,
        )?)
    };
    let reader = table.create_file_group_reader_for_write().await?;
    let millis = crate::write::metadata::instant_millis(&table.hudi_configs, instant)?;
    let mut entries = Vec::new();
    for slice in replaced {
        let keys = if populates_meta_fields {
            // A slice whose files carry no record keys has nothing to tombstone.
            let Some(keys) =
                crate::write::metadata::record_keys_of_slice(&reader, slice, &options).await?
            else {
                continue;
            };
            keys
        } else {
            let batch = reader.read_file_slice(slice, &options).await?;
            cow::row_record_keys(&table.hudi_configs, &batch)?
                .iter()
                .flatten()
                .map(str::to_string)
                .collect()
        };
        for key in keys {
            if surviving_keys.contains(&key) {
                continue;
            }
            entries.push(RecordIndexEntry {
                record_key: key,
                // update_record_index shards by record key and writes into the
                // MDT partition, so the data partition path is not consulted
                // for deletes; reading it here would fail tables that do not
                // carry the column.
                partition_path: slice.partition_path.clone(),
                file_id: String::new(),
                instant_time_millis: millis,
                is_deleted: true,
            });
        }
    }
    Ok(entries)
}

/// Build merge plans for the latest slices matching `include`, with `op`
/// chosen per slice. Metadata-scale: no file group data is read here.
async fn merge_plans_for_slices<F, O>(
    table: &Table,
    instant: &str,
    include: F,
    mut op: O,
) -> Result<Vec<MergePlan>>
where
    F: Fn(&crate::file_group::file_slice::FileSlice) -> bool,
    O: FnMut(&crate::file_group::file_slice::FileSlice) -> GroupOp,
{
    let slices = table.plan_file_slices(&ReadOptions::new()).await?;
    let mut plans = Vec::new();
    for slice in slices {
        if !include(&slice) {
            continue;
        }
        let file_id = slice.file_id().to_string();
        let out_name = format!("{file_id}_0-0-0_{instant}.parquet");
        plans.push(MergePlan {
            partition: slice.partition_path.clone(),
            file_id,
            out_name,
            prev_commit: slice.base_instant_time().to_string(),
            op: op(&slice),
            slice,
        });
    }
    plans.sort_by(|a, b| a.file_id.cmp(&b.file_id));
    Ok(plans)
}

pub async fn overwrite_batches(table: &mut Table, batches: &[RecordBatch]) -> Result<WriteResult> {
    crate::write::ensure_supported_key_generator(&table.hudi_configs)?;
    table.reload_timeline_for_write().await?;
    let batches = &crate::write::normalize_for_write(table, batches)?;
    // Insert-overwrite writes new BASE file groups + a replacecommit on both
    // COW and MOR (Java uses the same executor for either table type).
    ensure_supported_merge_configs(table)?;
    if batches.is_empty() {
        return Err(CoreError::Write(
            "overwrite requires at least one RecordBatch".to_string(),
        ));
    }
    let batches = &validate_write_input(table, batches, "overwrite").await?;
    // Listing enumerates the replaced groups; their record keys are read
    // (key column only) afterwards to tombstone dropped index entries.
    crate::write::keygen::validate_keygen_inputs(&table.hudi_configs, batches)?;
    let (file_ids, old_paths, log_only, replaced_slices, replaced_log_paths) =
        replaced_groups_from_listing(table, None).await?;
    // Refused before the instant exists: the replaced groups are known.
    PendingClustering::of_listed(table)
        .await?
        .ensure_untouched(
            "overwrite",
            replaced_slices
                .iter()
                .map(|slice| (slice.partition_path.as_str(), slice.file_id())),
        )?;
    let instant =
        request_rewrite_instant(table, "INSERT_OVERWRITE_TABLE", RewriteKind::Replace).await?;
    let file_id = crate::write::new_file_id();
    let file_name = format!("{file_id}_0-0-0_{instant}.parquet");
    let batches = prepare_batches_for_write(&table.hudi_configs, batches, &instant, &file_name)?;
    let replacement = concat(&batches)?;
    let surviving: HashSet<String> = cow::row_record_keys(&table.hudi_configs, &replacement)?
        .iter()
        .flatten()
        .map(str::to_string)
        .collect();
    let rli_deletes =
        rli_deletes_for_replaced_groups(table, &replaced_slices, &surviving, &instant).await?;
    rewrite(
        table,
        &instant,
        &replacement,
        file_ids,
        old_paths,
        log_only,
        replaced_log_paths,
        "INSERT_OVERWRITE_TABLE",
        replacement.num_rows(),
        rli_deletes,
    )
    .await
}

pub async fn dynamic_partition_overwrite_batches(
    table: &mut Table,
    batches: &[RecordBatch],
) -> Result<WriteResult> {
    crate::write::ensure_supported_key_generator(&table.hudi_configs)?;
    table.reload_timeline_for_write().await?;
    let batches = &crate::write::normalize_for_write(table, batches)?;
    // Works on COW and MOR alike (see overwrite_batches).
    ensure_supported_merge_configs(table)?;
    if batches.is_empty() {
        return Err(CoreError::Write(
            "dynamic_partition_overwrite requires at least one RecordBatch".to_string(),
        ));
    }
    // Validate before fencing so misuse leaves no pending instant behind.
    let partition_fields: Vec<String> = table
        .hudi_configs
        .get_or_default(crate::config::table::HudiTableConfig::PartitionFields)
        .into();
    if partition_fields.is_empty() {
        return Err(CoreError::Unsupported(
            "dynamic_partition_overwrite requires a partitioned table; use overwrite() for unpartitioned tables"
                .to_string(),
        ));
    }
    let batches = &validate_write_input(table, batches, "dynamic_partition_overwrite").await?;
    // Partition paths depend only on the input batches; derive and validate
    // them before fencing so bad input leaves no timeline trace.
    let raw = concat(batches)?;
    let partition_paths = hoodie_keys_for_batch(
        &table.hudi_configs,
        &raw,
        Some(crate::write::keygen::VALIDATION_INSTANT),
    )?
    .into_iter()
    .map(|key| key.partition_path)
    .collect::<HashSet<_>>();
    if partition_paths.is_empty() || partition_paths.iter().all(|path| path.is_empty()) {
        return Err(CoreError::Unsupported(
            "dynamic_partition_overwrite requires a partitioned table; use overwrite() for unpartitioned tables"
                .to_string(),
        ));
    }
    let clustering = PendingClustering::of_listed(table).await?;
    let instant = request_rewrite_instant(table, "INSERT_OVERWRITE", RewriteKind::Replace).await?;
    let prepared = prepare_batches_for_write(&table.hudi_configs, batches, &instant, "pending")?;
    let replacement = concat(&prepared)?;
    let (file_ids, old_paths, log_only, replaced_slices, replaced_log_paths) =
        replaced_groups_from_listing(table, Some(&partition_paths)).await?;
    refuse_pending_clustering(
        table,
        &instant,
        Action::ReplaceCommit,
        &clustering,
        "dynamic_partition_overwrite",
        replaced_slices
            .iter()
            .map(|slice| (slice.partition_path.as_str(), slice.file_id())),
    )
    .await?;
    let replacement = if !file_ids.is_empty() {
        // A table without populated meta fields writes no meta columns, so the
        // replacement aligns to the data schema alone.
        let table_schema =
            std::sync::Arc::new(if cow::populates_meta_fields(&table.hudi_configs) {
                table.get_schema_with_meta_fields().await?
            } else {
                table.get_schema().await?
            });
        crate::write::align_batch_to_schema(&replacement, &table_schema).ok_or_else(|| {
            CoreError::Schema(
                "overwrite batch schema does not match the current table schema".to_string(),
            )
        })?
    } else {
        replacement
    };
    let surviving: HashSet<String> = cow::row_record_keys(&table.hudi_configs, &replacement)?
        .iter()
        .flatten()
        .map(str::to_string)
        .collect();
    let rli_deletes =
        rli_deletes_for_replaced_groups(table, &replaced_slices, &surviving, &instant).await?;
    rewrite(
        table,
        &instant,
        &replacement,
        file_ids,
        old_paths,
        log_only,
        replaced_log_paths,
        "INSERT_OVERWRITE",
        replacement.num_rows(),
        rli_deletes,
    )
    .await
}
