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

use arrow::array::StringArray;

use crate::Result;
use crate::error::CoreError;
use crate::file_group::file_slice::FileSlice;
use crate::file_group::reader_v2::reader_context::MergeMode;
use crate::file_group::reader_v2::resolver::resolve_merge_mode;
use crate::index::{HoodieIndex, HoodieKey, RecordLocation};
use crate::keygen::record_key::record_keys_for_batch;
use crate::metadata::meta_field::MetaField;
use crate::table::{ReadOptions, Table};
use crate::util::boxed;

/// A single-node index that scans latest file slices to locate record keys.
#[derive(Clone, Debug, Default)]
pub struct SimpleIndex;

/// Java `HoodieKeyLocationFetchHandle` tags a key with its base file's commit
/// time, which is the slice's base instant.
fn slice_location(slice: &FileSlice, is_deleted: bool) -> RecordLocation {
    RecordLocation {
        file_id: slice.file_id().to_string(),
        instant_time: slice.base_instant_time().to_string(),
        partition_path: slice.partition_path.clone(),
        is_deleted,
    }
}

impl SimpleIndex {
    /// Every stored copy of each key's record key, in any partition.
    pub(super) async fn stored_copies(
        &self,
        table: &Table,
        keys: &[HoodieKey],
    ) -> Result<HashMap<HoodieKey, Vec<RecordLocation>>> {
        let by_record_key = self.copies_by_record_key(table, keys).await?;
        Ok(keys
            .iter()
            .map(|key| {
                let copies = by_record_key
                    .get(&key.record_key)
                    .cloned()
                    .unwrap_or_default();
                (key.clone(), copies)
            })
            .collect())
    }

    async fn copies_by_record_key(
        &self,
        table: &Table,
        keys: &[HoodieKey],
    ) -> Result<HashMap<String, Vec<RecordLocation>>> {
        let requested = keys
            .iter()
            .map(|key| key.record_key.clone())
            .collect::<HashSet<_>>();
        let mut by_record_key: HashMap<String, Vec<RecordLocation>> = HashMap::new();
        if requested.is_empty() {
            return Ok(by_record_key);
        }
        let slices = table.plan_file_slices(&ReadOptions::new()).await?;
        if slices.is_empty() {
            return Ok(by_record_key);
        }
        let reader = table.create_file_group_reader_for_write().await?;
        for slice in slices {
            let batch = reader.read_file_slice(&slice, &ReadOptions::new()).await?;
            let location = slice_location(&slice, false);
            let mut tag = |key: &str| {
                if requested.contains(key) {
                    by_record_key
                        .entry(key.to_string())
                        .or_default()
                        .push(location.clone());
                }
            };
            match batch.column_by_name(MetaField::RecordKey.as_ref()) {
                Some(column) => column
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        CoreError::Unsupported(format!(
                            "record key field '{}' must be Utf8",
                            MetaField::RecordKey.as_ref()
                        ))
                    })?
                    .iter()
                    .flatten()
                    .for_each(tag),
                None => record_keys_for_batch(&table.hudi_configs, &batch)?
                    .iter()
                    .for_each(|key| tag(key)),
            }
        }
        Ok(by_record_key)
    }

    /// The file group in each key's own partition whose log files delete the
    /// key with an ordering value, on a table that merges by event time.
    ///
    /// Java's simple index finds a deleted key in the base file instead. That
    /// also finds a key deleted without an ordering value, whose next row then
    /// loses to the deleted row in the base file when it is ordered before it.
    async fn deleted_copies(
        &self,
        table: &Table,
        keys: &[HoodieKey],
    ) -> Result<HashMap<HoodieKey, RecordLocation>> {
        let mut deleted = HashMap::new();
        if keys.is_empty()
            || !table.is_mor()
            || !matches!(
                resolve_merge_mode(&table.hudi_configs),
                Ok(MergeMode::EventTimeOrdering)
            )
        {
            return Ok(deleted);
        }
        let mut by_partition: HashMap<&str, Vec<&HoodieKey>> = HashMap::new();
        for key in keys {
            by_partition
                .entry(&key.partition_path)
                .or_default()
                .push(key);
        }
        let mut slices = table.plan_file_slices(&ReadOptions::new()).await?;
        slices.retain(|slice| {
            slice.has_log_file() && by_partition.contains_key(slice.partition_path.as_str())
        });
        if slices.is_empty() {
            return Ok(deleted);
        }
        // A key that left the partition and came back was deleted from two file
        // groups. Its last row was in the one with the newer base file, which
        // replaces the other below.
        slices.sort_by(|a, b| {
            (a.base_instant_time(), a.file_id()).cmp(&(b.base_instant_time(), b.file_id()))
        });
        let reader = table.create_file_group_reader_for_write().await?;
        for slice in &slices {
            let keys = &by_partition[slice.partition_path.as_str()];
            let record_keys: Vec<&str> = keys.iter().map(|key| key.record_key.as_str()).collect();
            let found = boxed(reader.deleted_by_ordering(slice, &record_keys)).await?;
            for (key, _) in keys.iter().zip(found).filter(|(_, found)| *found) {
                deleted.insert((*key).clone(), slice_location(slice, true));
            }
        }
        Ok(deleted)
    }
}

impl HoodieIndex for SimpleIndex {
    async fn tag_location(
        &self,
        table: &Table,
        keys: &[HoodieKey],
    ) -> Result<HashMap<HoodieKey, Option<RecordLocation>>> {
        let by_record_key = self.copies_by_record_key(table, keys).await?;
        let mut locations = keys
            .iter()
            .cloned()
            .map(|key| (key, None))
            .collect::<HashMap<_, _>>();
        // A key stored in several partitions (a non-global Java index allows
        // it) resolves to the copy in the incoming record's partition. With no
        // copy there the lookup stays global, as for a single copy: the record
        // moves from the copy with the greatest partition path and the others
        // stay. Ties break on file id, since slice listing order varies
        // between processes.
        for (hoodie_key, slot) in locations.iter_mut() {
            if let Some(candidates) = by_record_key.get(&hoodie_key.record_key) {
                *slot = candidates
                    .iter()
                    .filter(|location| location.partition_path == hoodie_key.partition_path)
                    .max_by_key(|location| &location.file_id)
                    .or_else(|| {
                        candidates
                            .iter()
                            .max_by_key(|location| (&location.partition_path, &location.file_id))
                    })
                    .cloned();
            }
        }
        let missing: Vec<HoodieKey> = locations
            .iter()
            .filter(|(_, location)| location.is_none())
            .map(|(key, _)| key.clone())
            .collect();
        for (key, location) in self.deleted_copies(table, &missing).await? {
            locations.insert(key, Some(location));
        }
        Ok(locations)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};
    use arrow::record_batch::RecordBatch;

    use super::*;
    use crate::config::table::TableTypeValue;

    fn row(ts: i64) -> RecordBatch {
        RecordBatch::try_from_iter([
            ("id", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
            ("ts", Arc::new(Int64Array::from(vec![ts])) as ArrayRef),
        ])
        .unwrap()
    }

    /// Spark logs a delete marker as a delete block that carries the row's
    /// ordering value; a delete by key carries 0, which orders nothing.
    #[tokio::test]
    async fn test_tag_location_of_a_key_in_a_delete_block_follows_its_ordering_value() {
        for (ordering, is_ordered) in [(10, true), (0, false)] {
            let dir = tempfile::tempdir().unwrap();
            let mut table = Table::create(dir.path().to_str().unwrap())
                .with_table_name("t")
                .with_table_type(TableTypeValue::MergeOnRead)
                .with_record_key_fields(["id"])
                .with_ordering_fields(["ts"])
                .with_metadata_table_enabled(false)
                .create()
                .await
                .unwrap();
            table.append([row(1)]).await.unwrap();
            let key = HoodieKey {
                record_key: "a".to_string(),
                partition_path: String::new(),
            };
            let deleted = table.delete_keys([key.clone()]).await.unwrap();
            let log_file = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| path.to_string_lossy().contains(".log."))
                .unwrap();
            let instant = deleted.requested_time.unwrap();
            let block =
                crate::write::build_delete_log_block(&instant, &[("a", "")], ordering).unwrap();
            std::fs::write(log_file, block).unwrap();

            let locations = SimpleIndex
                .tag_location(&table, std::slice::from_ref(&key))
                .await
                .unwrap();
            let location = locations[&key].as_ref();
            assert_eq!(location.is_some_and(|l| l.is_deleted), is_ordered);
            assert_eq!(location.is_some(), is_ordered);

            table.upsert([row(5)]).await.unwrap();
            let rows: usize = table
                .read(&ReadOptions::new())
                .await
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum();
            assert_eq!(rows, usize::from(!is_ordered), "ordering value {ordering}");
        }
    }
}
