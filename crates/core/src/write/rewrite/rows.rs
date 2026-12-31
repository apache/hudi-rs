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

//! Row and batch helpers shared by the copy-on-write and merge-on-read paths.

use super::*;
use crate::file_group::reader_v2::record_context::RecordContext;
use crate::file_group::reader_v2::record_merger::should_keep_newer_ordering;

/// Select winners in input order. Java takes the newer row on a tie, or
/// whenever either version is a delete with natural (commit-time) ordering.
pub(super) fn winning_rows(batch: &RecordBatch, fields: &[String]) -> Result<Vec<u32>> {
    u32::try_from(batch.num_rows())
        .map_err(|_| CoreError::Write("too many rows for one file-group merge".into()))?;
    let keys = string_column(batch, MetaField::RecordKey.as_ref())?;
    let markers = delete_marker_rows(batch);
    let ctx = RecordContext {
        ordering_field_names: fields.to_vec(),
        ..Default::default()
    };
    let orderings = ctx.get_ordering_values(batch)?;
    if !fields.is_empty() && orderings.is_none() {
        return Err(CoreError::Write(format!(
            "invalid event-time ordering columns: {fields:?}"
        )));
    }
    let mut winners: HashMap<_, _, foldhash::fast::RandomState> =
        HashMap::with_capacity_and_hasher(batch.num_rows(), Default::default());
    for (row, key) in keys.iter().flatten().enumerate() {
        let winner = winners.entry(key).or_insert(row);
        if let Some(orderings) = &orderings
            && !should_keep_newer_ordering(
                (markers[*winner], orderings[*winner].as_ref()),
                (markers[row], orderings[row].as_ref()),
            )
        {
            continue;
        }
        *winner = row;
    }
    let mut rows: Vec<u32> = winners.into_values().map(|row| row as u32).collect();
    rows.sort_unstable();
    Ok(rows)
}

/// Load only the file groups holding rows that match `filter`, with per-row
/// origin file ids parallel to the concatenated batch (P1-2: expression
/// update/delete must rewrite the affected groups, not the whole table).
///
/// Scans slice by slice, so peak memory holds the affected groups plus one
/// transient slice. A slice whose rows lack `filter`'s column is an error, not a
/// match on every row. Base paths are `None` for log-only MOR groups. Returns
/// `Ok(None)` when no row matches (no commit).
#[allow(clippy::type_complexity)]
pub(super) async fn data_for_filter_matches(
    table: &Table,
    filter: &Filter,
) -> Result<Option<(RecordBatch, Vec<String>, Vec<Option<String>>, Vec<String>)>> {
    let slices = table.plan_file_slices(&ReadOptions::new()).await?;
    let reader = table.create_file_group_reader_for_write().await?;
    let mut batches = Vec::new();
    let mut kept_ids = Vec::new();
    let mut kept_paths = Vec::new();
    let mut row_file_ids = Vec::new();
    for slice in slices {
        let batch = reader.read_file_slice(&slice, &ReadOptions::new()).await?;
        if batch.num_rows() == 0 {
            continue;
        }
        let mask = filters_to_row_mask_strict(std::slice::from_ref(filter), &batch)?;
        if !mask.iter().any(|m| m.unwrap_or(false)) {
            continue;
        }
        kept_ids.push(slice.file_id().to_string());
        kept_paths.push(slice.base_file_relative_path()?);
        row_file_ids.extend(std::iter::repeat_n(
            slice.file_id().to_string(),
            batch.num_rows(),
        ));
        batches.push(batch);
    }
    if batches.is_empty() {
        return Ok(None);
    }
    Ok(Some((
        concat(&batches)?,
        kept_ids,
        kept_paths,
        row_file_ids,
    )))
}

pub(super) fn concat(batches: &[RecordBatch]) -> Result<RecordBatch> {
    let first = batches
        .first()
        .ok_or_else(|| CoreError::Write("no batches to concatenate".to_string()))?;
    concat_batches(&first.schema(), batches).map_err(Into::into)
}

/// `batch` without its duplicate keys, as [`deduplicate_last_by_key`] leaves
/// it. A key is the batch's `_hoodie_record_key` when it carries one,
/// otherwise the record key of `keys`, the keys derived for its rows.
pub(super) fn deduplicate_input(
    batch: &RecordBatch,
    keys: &[HoodieKey],
    ordering_fields: &[String],
) -> Result<RecordBatch> {
    match batch.column_by_name(MetaField::RecordKey.as_ref()) {
        Some(_) => deduplicate_last_by_key(
            batch,
            string_column(batch, MetaField::RecordKey.as_ref())?
                .iter()
                .flatten(),
            ordering_fields,
        ),
        None => deduplicate_last_by_key(
            batch,
            keys.iter().map(|key| key.record_key.as_str()),
            ordering_fields,
        ),
    }
}

/// `batch` without its duplicate keys, as [`deduplicate_input`] leaves it, and
/// the keys of the rows it keeps. Partition paths are derived for the kept rows
/// only: a replaced row is never written, so a partition value the key
/// generator refuses on it does not fail the write.
pub(super) fn deduplicate_and_key(
    table: &Table,
    batch: &RecordBatch,
    ordering_fields: &[String],
) -> Result<(RecordBatch, Vec<HoodieKey>)> {
    if batch
        .column_by_name(MetaField::RecordKey.as_ref())
        .is_some()
    {
        let deduplicated = deduplicate_last_by_key(
            batch,
            string_column(batch, MetaField::RecordKey.as_ref())?
                .iter()
                .flatten(),
            ordering_fields,
        )?;
        let keys = hoodie_keys_for_batch(&table.hudi_configs, &deduplicated, None)?;
        return Ok((deduplicated, keys));
    }
    let mut record_keys = batch_record_keys(table, batch)?;
    let (deduplicated, record_keys) = match winner_rows(
        batch,
        record_keys.iter().map(String::as_str),
        ordering_fields,
    )? {
        None => (batch.clone(), record_keys),
        Some(rows) => (
            take_batch(batch, &rows)?,
            rows.iter()
                .map(|row| std::mem::take(&mut record_keys[*row as usize]))
                .collect(),
        ),
    };
    let keys = crate::write::keygen::keys_with_partition_paths(
        &table.hudi_configs,
        &deduplicated,
        record_keys,
    )?;
    Ok((deduplicated, keys))
}

/// Record keys of `batch`: `_hoodie_record_key` when the batch carries it,
/// otherwise derived from the configured record key fields.
pub(super) fn batch_record_keys(table: &Table, batch: &RecordBatch) -> Result<Vec<String>> {
    if batch
        .column_by_name(MetaField::RecordKey.as_ref())
        .is_some()
    {
        return keys(batch, MetaField::RecordKey.as_ref());
    }
    if configured_record_key_fields(&table.hudi_configs)?.is_empty() {
        return Err(CoreError::Unsupported(
            "upsert/delete require a record key field (or _hoodie_record_key in the batch); auto-generated keys are insert-only"
                .to_string(),
        ));
    }
    record_keys_for_batch(&table.hudi_configs, batch)
}

/// If `filter` is `=` / `IN` on `_hoodie_record_key`, or on the record key
/// field of a single-field key, return keys for the RLI/SimpleIndex delete
/// path. A filter on one field of a composite key does not name whole keys.
pub(super) async fn keys_from_record_key_filter(
    table: &Table,
    filter: &Filter,
) -> Result<Option<Vec<HoodieKey>>> {
    if !matches!(filter.operator, ExprOperator::Eq | ExprOperator::In) {
        return Ok(None);
    }
    let to_keys = |record_keys: Vec<String>| {
        record_keys
            .into_iter()
            .map(|record_key| HoodieKey {
                record_key,
                partition_path: String::new(),
            })
            .collect()
    };
    if filter.field == MetaField::RecordKey.as_ref() {
        return Ok(Some(to_keys(filter.values.clone())));
    }
    if configured_record_key_fields(&table.hudi_configs)? != [filter.field.as_str()] {
        return Ok(None);
    }
    let key_type = match table.get_schema().await {
        Ok(schema) => schema
            .field_with_name(&filter.field)
            .map(|field| field.data_type().clone())
            .unwrap_or(DataType::Utf8),
        Err(_) => DataType::Utf8,
    };
    // The index matches stored key text, so a value names a key only when it
    // renders back to itself: `id = 07` matches row 7, whose key is `7`.
    let Ok(values) = arrow_cast::cast(&StringArray::from(filter.values.clone()), &key_type) else {
        return Ok(None);
    };
    let renders_as_given = render_key_field(values.as_ref(), &filter.field).is_ok_and(|rendered| {
        rendered
            .iter()
            .zip(&filter.values)
            .all(|(rendered, given)| rendered == Some(given.as_str()))
    });
    // An empty value names no key, as the writer refuses to store one.
    if !renders_as_given || filter.values.iter().any(String::is_empty) {
        return Ok(None);
    }
    // A filter on the key column holds column values, which the complex key
    // generator stores as `field:value`. A generator the writer cannot
    // reproduce falls back to the scan path.
    let Ok(encode_field_name) = encodes_single_key_field_name(&table.hudi_configs) else {
        return Ok(None);
    };
    Ok(Some(to_keys(
        filter
            .values
            .iter()
            .map(|value| {
                if encode_field_name {
                    format!("{}:{value}", filter.field)
                } else {
                    value.clone()
                }
            })
            .collect(),
    )))
}

pub(super) fn partition_paths_for_batch(batch: &RecordBatch) -> Vec<String> {
    match batch.column_by_name(MetaField::PartitionPath.as_ref()) {
        Some(column) => column
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|array| {
                (0..array.len())
                    .map(|i| {
                        if array.is_null(i) {
                            String::new()
                        } else {
                            array.value(i).to_string()
                        }
                    })
                    .collect()
            })
            .unwrap_or_else(|| vec![String::new(); batch.num_rows()]),
        None => vec![String::new(); batch.num_rows()],
    }
}

/// Rows carrying a true `_hoodie_is_deleted` delete marker, read as the file
/// group reader reads it (a null or non-boolean marker is not a delete).
pub(super) fn delete_marker_rows(batch: &RecordBatch) -> Vec<bool> {
    batch
        .column_by_name("_hoodie_is_deleted")
        .and_then(|column| column.as_any().downcast_ref::<BooleanArray>())
        .map(|markers| {
            (0..batch.num_rows())
                .map(|row| markers.is_valid(row) && markers.value(row))
                .collect()
        })
        .unwrap_or_else(|| vec![false; batch.num_rows()])
}

/// Overlay single-row SET values onto rows where `matched` is true.
pub(super) fn apply_set_updates(
    old: &RecordBatch,
    matched: &BooleanArray,
    updates: &RecordBatch,
) -> Result<(RecordBatch, usize)> {
    if updates.num_rows() != 1 {
        return Err(CoreError::Write(
            "update requires a single-row RecordBatch of SET values".to_string(),
        ));
    }

    let meta: HashSet<&str> = MetaField::field_names_with_operation()
        .into_iter()
        .collect();
    let mut set_names = Vec::new();
    for field in updates.schema().fields() {
        let name = field.name();
        if meta.contains(name.as_str()) {
            continue;
        }
        if old.column_by_name(name).is_none() {
            return Err(CoreError::Schema(format!(
                "update column '{name}' is not in the table schema"
            )));
        }
        set_names.push(name.clone());
    }
    if set_names.is_empty() {
        return Err(CoreError::Write(
            "update requires at least one data column to set".to_string(),
        ));
    }
    let num_updates = matched.iter().filter(|v| v.unwrap_or(false)).count();
    if num_updates == 0 {
        return Ok((old.clone(), 0));
    }
    let zeros = UInt32Array::from(vec![0u32; old.num_rows()]);
    let mut columns = Vec::with_capacity(old.num_columns());
    for field in old.schema().fields() {
        let old_col = old
            .column_by_name(field.name())
            .ok_or_else(|| CoreError::Schema(format!("missing column '{}'", field.name())))?;
        if set_names.iter().any(|n| n == field.name()) {
            let update_col = updates.column_by_name(field.name()).ok_or_else(|| {
                CoreError::Schema(format!("missing update column '{}'", field.name()))
            })?;
            if update_col.data_type() != old_col.data_type() {
                return Err(CoreError::Schema(format!(
                    "update column '{}' type {:?} does not match table type {:?}",
                    field.name(),
                    update_col.data_type(),
                    old_col.data_type()
                )));
            }
            let broadcast = take(update_col.as_ref(), &zeros, None)?;
            columns.push(zip(matched, &broadcast, old_col)?);
        } else {
            columns.push(old_col.clone());
        }
    }
    Ok((RecordBatch::try_new(old.schema(), columns)?, num_updates))
}

/// Upsert/delete need a configured `hoodie.table.recordkey.fields` (Java auto keys are insert-only).
pub(super) fn ensure_configured_record_key(table: &Table) -> Result<()> {
    if configured_record_key_fields(&table.hudi_configs)?.is_empty() {
        return Err(CoreError::Unsupported(
            "upsert/delete require hoodie.table.recordkey.fields; auto-generated keys are insert-only"
                .to_string(),
        ));
    }
    Ok(())
}

pub(super) fn keys(batch: &RecordBatch, field: &str) -> Result<Vec<String>> {
    string_values(batch, field)
}

/// Keep the final occurrence of each key, in original relative order.
/// Deduplicate a write batch by record key.
///
/// The row with the highest value across `ordering_fields` wins (ties: later
/// occurrence), and null is below every value. A delete marker without an
/// ordering value has no place in that order: it applies to the rows before it
/// and gives way to the rows after it, as it does against stored rows. With no
/// ordering fields the last occurrence wins.
pub(super) fn deduplicate_last_by_key<'a>(
    batch: &RecordBatch,
    keys: impl Iterator<Item = &'a str>,
    ordering_fields: &[String],
) -> Result<RecordBatch> {
    match winner_rows(batch, keys, ordering_fields)? {
        None => Ok(batch.clone()),
        Some(rows) => take_batch(batch, &rows),
    }
}

/// The rows of `batch` that [`deduplicate_last_by_key`] keeps, in input order,
/// or `None` when it keeps every row.
fn winner_rows<'a>(
    batch: &RecordBatch,
    keys: impl Iterator<Item = &'a str>,
    ordering_fields: &[String],
) -> Result<Option<Vec<u32>>> {
    // One comparator per ordering field, hoisted out of the duplicate loop;
    // fields compare lexicographically (first field breaks ties via the next).
    let columns = ordering_fields
        .iter()
        .map(|name| nested_column(batch, name))
        .collect::<Result<Vec<_>>>()?;
    let comparators = columns
        .iter()
        .flatten()
        .map(|column| {
            arrow_ord::ord::make_comparator(
                column.as_ref(),
                column.as_ref(),
                arrow_schema::SortOptions::default(),
            )
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let markers = delete_marker_rows(batch);
    let ctx = RecordContext {
        ordering_field_names: ordering_fields.to_vec(),
        ..Default::default()
    };
    let orderings = ctx.ordering_accessor(batch)?;
    let is_unordered_delete = |row: usize| {
        markers[row]
            && match orderings.value_at(row) {
                Some(ordering) => ordering.is_default(),
                // Also a type the comparators order but `OrderingValue` does not.
                None => columns.iter().flatten().all(|column| column.is_null(row)),
            }
    };
    let mut winners: HashMap<&str, u32> = HashMap::with_capacity(batch.num_rows());
    for (index, key) in keys.enumerate() {
        let index = index as u32;
        match winners.entry(key) {
            std::collections::hash_map::Entry::Vacant(winner) => {
                winner.insert(index);
            }
            std::collections::hash_map::Entry::Occupied(mut winner) => {
                let existing = *winner.get();
                let keep_new = is_unordered_delete(existing as usize)
                    || is_unordered_delete(index as usize)
                    || comparators
                        .iter()
                        .map(|cmp| cmp(index as usize, existing as usize))
                        .find(|ordering| *ordering != std::cmp::Ordering::Equal)
                        .unwrap_or(std::cmp::Ordering::Greater)
                        != std::cmp::Ordering::Less;
                if keep_new {
                    winner.insert(index);
                }
            }
        }
    }
    if winners.len() == batch.num_rows() {
        return Ok(None);
    }
    let mut indices = winners.into_values().collect::<Vec<_>>();
    indices.sort_unstable();
    Ok(Some(indices))
}

pub(super) fn string_values(batch: &RecordBatch, field: &str) -> Result<Vec<String>> {
    Ok(string_column(batch, field)?
        .iter()
        .flatten()
        .map(str::to_string)
        .collect())
}

/// The Utf8 column `field` of `batch`, which must hold no null.
pub(super) fn string_column<'a>(batch: &'a RecordBatch, field: &str) -> Result<&'a StringArray> {
    let array = batch
        .column_by_name(field)
        .ok_or_else(|| CoreError::Schema(format!("field '{field}' is missing")))?;
    let array = array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| CoreError::Unsupported(format!("field '{field}' must be Utf8")))?;
    if array.null_count() > 0 {
        return Err(CoreError::Write(format!("field '{field}' cannot be null")));
    }
    Ok(array)
}

pub(super) fn take_batch(batch: &RecordBatch, indices: &[u32]) -> Result<RecordBatch> {
    let indices = UInt32Array::from(indices.to_vec());
    let columns = batch
        .columns()
        .iter()
        .map(|column| take(column.as_ref(), &indices, None).map_err(Into::into))
        .collect::<Result<Vec<ArrayRef>>>()?;
    RecordBatch::try_new(batch.schema(), columns).map_err(Into::into)
}

pub(super) fn partial_merge(
    combined: &RecordBatch,
    old_by_key: &HashMap<String, u32>,
    selected: &[u32],
    update_columns: &[String],
) -> Result<RecordBatch> {
    let key_column = if combined
        .column_by_name(MetaField::RecordKey.as_ref())
        .is_some()
    {
        MetaField::RecordKey.as_ref()
    } else {
        return Err(CoreError::Unsupported(
            "partial updates require populated Hudi meta fields".to_string(),
        ));
    };
    let combined_keys = keys(combined, key_column)?;
    let update_columns = update_columns
        .iter()
        .collect::<std::collections::HashSet<_>>();
    let mut columns = Vec::with_capacity(combined.num_columns());
    for field in combined.schema().fields() {
        let indices = selected
            .iter()
            .map(|index| {
                let key = &combined_keys[*index as usize];
                if update_columns.contains(field.name()) || !old_by_key.contains_key(key) {
                    *index
                } else {
                    *old_by_key.get(key).unwrap_or(index)
                }
            })
            .collect::<Vec<_>>();
        columns.push(take(
            combined
                .column_by_name(field.name())
                .ok_or_else(|| CoreError::Schema(format!("missing column '{}'", field.name())))?
                .as_ref(),
            &UInt32Array::from(indices),
            None,
        )?);
    }
    RecordBatch::try_new(combined.schema(), columns).map_err(Into::into)
}

/// Merges each partial-upsert row that would change partition with its stored
/// row before routing, as Java merges before deciding a partition move:
/// unselected columns come from the stored row and the key is derived again
/// from the merged values. A row whose merged partition is its stored one
/// keeps its input values and is keyed to that partition, so the group merge
/// resolves it as an in-place update. Keys in `rejected` are left as input.
#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve_partial_moves(
    table: &Table,
    incoming: &RecordBatch,
    tagged_keys: &[HoodieKey],
    moved: &HashMap<FileGroupKey, Vec<HoodieKey>>,
    slices: &HashMap<FileGroupKey, crate::file_group::file_slice::FileSlice>,
    rejected: &HashSet<String>,
    update_columns: &[String],
) -> Result<(RecordBatch, Vec<HoodieKey>)> {
    let wanted: HashSet<&str> = moved
        .values()
        .flatten()
        .map(|key| key.record_key.as_str())
        .filter(|key| !rejected.contains(*key))
        .collect();
    let mut route_keys = tagged_keys.to_vec();
    if wanted.is_empty() {
        return Ok((incoming.clone(), route_keys));
    }
    let reader = table.create_file_group_reader_for_write().await?;
    let mut stored = Vec::new();
    for group in moved.keys() {
        let Some(slice) = slices.get(group) else {
            continue;
        };
        let old = reader.read_file_slice(slice, &ReadOptions::new()).await?;
        let rows: Vec<u32> = keys(&old, MetaField::RecordKey.as_ref())?
            .iter()
            .enumerate()
            .filter(|(_, key)| wanted.contains(key.as_str()))
            .map(|(row, _)| row as u32)
            .collect();
        stored.push(take_batch(&old, &rows)?);
    }
    let stored = concat(&stored)?;
    let stored = deduplicate_last_by_key(
        &stored,
        string_column(&stored, MetaField::RecordKey.as_ref())?
            .iter()
            .flatten(),
        &event_time_ordering_fields(&table.hudi_configs)?,
    )?;
    let stored_keys = keys(&stored, MetaField::RecordKey.as_ref())?;
    let stored_partitions = string_values(&stored, MetaField::PartitionPath.as_ref())?;
    let stored_partition: HashMap<&str, &str> = stored_keys
        .iter()
        .map(String::as_str)
        .zip(stored_partitions.iter().map(String::as_str))
        .collect();
    let old_by_key: HashMap<String, u32> = stored_keys
        .iter()
        .enumerate()
        .map(|(row, key)| (key.clone(), row as u32))
        .collect();

    let combined = concat_batches(&incoming.schema(), [&stored, incoming])?;
    let selected: Vec<u32> = (0..incoming.num_rows())
        .map(|row| (stored.num_rows() + row) as u32)
        .collect();
    let mut merge_columns = update_columns.to_vec();
    merge_columns.extend(
        MetaField::field_names_with_operation()
            .into_iter()
            .map(String::from),
    );
    let merged = partial_merge(&combined, &old_by_key, &selected, &merge_columns)?;
    let merged_keys = hoodie_keys_for_batch(&table.hudi_configs, &merged, None)?;

    let mut take = Vec::with_capacity(incoming.num_rows());
    for (row, merged_key) in merged_keys.into_iter().enumerate() {
        match stored_partition.get(merged_key.record_key.as_str()) {
            Some(&partition) if merged_key.partition_path == partition => {
                route_keys[row].partition_path = partition.to_string();
                take.push(row as u32);
            }
            Some(_) => {
                route_keys[row] = merged_key;
                take.push((incoming.num_rows() + row) as u32);
            }
            None => take.push(row as u32),
        }
    }
    let resolved = take_batch(
        &concat_batches(&incoming.schema(), [incoming, &merged])?,
        &take,
    )?;
    let (index, _) = resolved
        .schema()
        .column_with_name(MetaField::PartitionPath.as_ref())
        .ok_or_else(|| CoreError::Write("partial upsert requires meta fields".to_string()))?;
    let mut columns = resolved.columns().to_vec();
    columns[index] = std::sync::Arc::new(StringArray::from_iter_values(
        route_keys.iter().map(|key| key.partition_path.as_str()),
    ));
    Ok((
        RecordBatch::try_new(resolved.schema(), columns)?,
        route_keys,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BinaryArray, Decimal128Array, Float64Array, Int32Array, Int64Array};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    /// Rows are `(commit time, key, ts)`; the seqno is unique per row.
    fn combined(rows: &[(&str, &str, i64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new(MetaField::CommitTime.as_ref(), DataType::Utf8, false),
            Field::new(MetaField::CommitSeqno.as_ref(), DataType::Utf8, false),
            Field::new(MetaField::RecordKey.as_ref(), DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
        ]));
        let seqnos: Vec<String> = rows
            .iter()
            .enumerate()
            .map(|(index, (commit, _, _))| format!("{commit}_0-{index}-0"))
            .collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from(seqnos)),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_merge_with_event_time_merges_only_the_candidates() {
        // Incoming: lower (a), equal (b) and higher (c) ordering than stored,
        // two versions of d, and a new key f twice; e is untouched.
        let incoming = [
            ("002", "a", 50),
            ("002", "b", 100),
            ("002", "c", 150),
            ("002", "d", 120),
            ("002", "d", 130),
            ("002", "f", 10),
            ("002", "f", 20),
        ];
        let unique = vec![
            ("001", "e", 100),
            ("001", "a", 100),
            ("001", "b", 100),
            ("001", "c", 100),
            ("001", "d", 100),
        ];
        let mut repeated = unique.clone();
        repeated.extend([("001", "e", 90), ("001", "a", 110)]);
        for old in [unique, repeated] {
            let rows: Vec<_> = old.iter().chain(incoming.iter()).copied().collect();
            let combined = combined(&rows);
            let num_old = old.len() as u32;
            // Every stored row except e's is touched.
            let (untouched, touched): (Vec<u32>, Vec<u32>) =
                (0..num_old).partition(|&index| old[index as usize].1 == "e");
            let candidates = touched
                .into_iter()
                .chain(num_old..combined.num_rows() as u32)
                .collect::<Vec<_>>();
            let mut selected: Vec<_> =
                winning_rows(&take_batch(&combined, &candidates).unwrap(), &["ts".into()])
                    .unwrap()
                    .into_iter()
                    .map(|row| candidates[row as usize])
                    .collect();
            selected.extend(untouched);
            selected.sort_unstable();
            if num_old == 5 {
                // e and a stored; b, c, the later d and the later f incoming.
                assert_eq!(selected, vec![0, 1, 6, 7, 9, 11]);
            } else {
                // Both stored e rows stay; the later stored a wins over both.
                assert_eq!(selected, vec![0, 5, 6, 8, 9, 11, 13]);
            }
        }
    }

    /// Among live rows null is the lowest ordering value whatever the column
    /// type, and only a delete marker without an ordering value skips the
    /// comparison. An `Int32` 0 counts as no value for a delete marker, as it
    /// does against stored rows.
    #[test]
    fn test_winner_rows_orders_null_by_row_kind() {
        let low_high_null: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![Some(-5), Some(10), None])),
            Arc::new(Int64Array::from(vec![Some(-5), Some(10), None])),
            Arc::new(Float64Array::from(vec![Some(-5.0), Some(10.0), None])),
            Arc::new(Decimal128Array::from(vec![Some(-5), Some(10), None])),
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
            Arc::new(BinaryArray::from(vec![Some(&b"a"[..]), Some(b"b"), None])),
        ];
        const LOW: u32 = 0;
        const HIGH: u32 = 1;
        const NULL: u32 = 2;
        // The ordering value and delete marker of two rows of one key, and the
        // position of the one that stays.
        let cases = [
            ([(LOW, false), (NULL, false)], 0),
            ([(NULL, false), (LOW, false)], 1),
            ([(NULL, false), (NULL, false)], 1),
            ([(HIGH, false), (LOW, false)], 0),
            ([(LOW, false), (HIGH, false)], 1),
            ([(HIGH, false), (NULL, true)], 1),
            ([(NULL, true), (LOW, false)], 1),
            ([(NULL, true), (NULL, false)], 1),
            ([(HIGH, false), (LOW, true)], 0),
            ([(LOW, true), (NULL, false)], 0),
            ([(NULL, false), (LOW, true)], 1),
        ];
        let winner = |values: &ArrayRef, versions: [(u32, bool); 2]| {
            let indices = UInt32Array::from_iter_values(versions.map(|version| version.0));
            let batch = RecordBatch::try_from_iter_with_nullable([
                ("ts", take(values, &indices, None).unwrap(), true),
                (
                    "_hoodie_is_deleted",
                    Arc::new(BooleanArray::from(versions.map(|v| v.1).to_vec())) as ArrayRef,
                    true,
                ),
            ])
            .unwrap();
            winner_rows(&batch, ["k", "k"].into_iter(), &["ts".to_string()]).unwrap()
        };
        for values in &low_high_null {
            for (versions, expected) in cases {
                assert_eq!(
                    winner(values, versions),
                    Some(vec![expected]),
                    "{:?}: {versions:?}",
                    values.data_type()
                );
            }
        }

        let high_zero_null: ArrayRef = Arc::new(Int32Array::from(vec![Some(10), Some(0), None]));
        for (versions, expected) in [
            ([(0, false), (1, true)], 1),
            ([(0, false), (1, false)], 0),
            ([(1, false), (2, false)], 0),
        ] {
            assert_eq!(
                winner(&high_zero_null, versions),
                Some(vec![expected]),
                "zero: {versions:?}"
            );
        }
    }
}
