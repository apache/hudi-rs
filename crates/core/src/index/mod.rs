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
//! Record-location indexes used by write operations.

mod record;
mod secondary;
mod simple;

pub use record::{RecordIndex, is_record_index_enabled};
pub(crate) use record::{locate_file_groups, record_index_lookup_concurrency};
pub(crate) use secondary::{locate_file_groups_by_value, secondary_indexes};
pub use simple::SimpleIndex;

use std::collections::{HashMap, HashSet};

use crate::Result;
use crate::config::HudiConfigs;
use crate::table::Table;

/// A record key and its partition path.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct HoodieKey {
    /// The record key as stored, such as `a:1,b:x` for a composite key.
    pub record_key: String,
    /// The partition path relative to the table base, such as `city=sf`; empty for an
    /// unpartitioned table.
    ///
    /// [`Table::delete_keys`](crate::table::Table::delete_keys) locates keys by record key. An empty
    /// `partition_path` there deletes the key in any partition and a non-empty one only in that
    /// partition.
    pub partition_path: String,
}

/// Location of a record in the latest visible file slice, Java
/// `HoodieRecordGlobalLocation`.
///
/// To write to the file group, take the latest slice of `file_id` from the
/// same `Table` snapshot, [`Table::get_file_slices`], and pass its
/// [`FileSlice::base_file_relative_path`](crate::file_group::file_slice::FileSlice::base_file_relative_path)
/// and [`FileSlice::log_file_relative_path`](crate::file_group::file_slice::FileSlice::log_file_relative_path)
/// paths to the handle's `with_file_slice`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RecordLocation {
    /// The file group holding the record.
    pub file_id: String,
    /// The simple index reports the base instant of the file group's latest
    /// slice: the base file's commit time, as Java's simple index reports it,
    /// or the earliest log's instant for a slice without a base file (Java
    /// `FileSlice#getBaseInstantTime`). The record index reports the instant it
    /// recorded when the key was inserted, which is older than the latest slice
    /// once the file group is rewritten or compacted, so this never selects the
    /// slice to write to.
    pub instant_time: String,
    /// The partition holding the file group.
    pub partition_path: String,
    /// Whether the file group's log files delete the record, with an ordering value that a new
    /// row has to be merged with: append it to this file group. Only the simple index sets it.
    pub is_deleted: bool,
}

/// A file group holding stored copies of requested keys: the positions, in the requested keys,
/// of those whose copy it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CopyGroup {
    pub partition_path: String,
    pub file_id: String,
    pub positions: Vec<usize>,
}

/// Collects keys' stored copies into [`CopyGroup`]s, a record key at most once per group.
#[derive(Default)]
pub(crate) struct CopyGrouper<'a> {
    groups: Vec<CopyGroup>,
    group_of: HashMap<(&'a str, &'a str), usize, foldhash::fast::RandomState>,
    seen: HashSet<(&'a str, usize), foldhash::fast::RandomState>,
}

impl<'a> CopyGrouper<'a> {
    /// A grouper sized for `keys` requested keys.
    pub(crate) fn with_capacity(keys: usize) -> Self {
        Self {
            groups: Vec::new(),
            group_of: HashMap::default(),
            seen: HashSet::with_capacity_and_hasher(keys, Default::default()),
        }
    }

    pub(crate) fn add(
        &mut self,
        record_key: &'a str,
        position: usize,
        partition_path: &'a str,
        file_id: &'a str,
    ) {
        let groups = &mut self.groups;
        let group = *self
            .group_of
            .entry((partition_path, file_id))
            .or_insert_with(|| {
                groups.push(CopyGroup {
                    partition_path: partition_path.to_string(),
                    file_id: file_id.to_string(),
                    positions: Vec::new(),
                });
                groups.len() - 1
            });
        if self.seen.insert((record_key, group)) {
            self.groups[group].positions.push(position);
        }
    }

    pub(crate) fn finish(self) -> Vec<CopyGroup> {
        self.groups
    }
}

/// Tags incoming record keys with their latest visible location.
#[allow(async_fn_in_trait)]
pub trait HoodieIndex {
    /// Java `HoodieIndex#tagLocation`: the location of each of `keys`, `None`
    /// for a key the table does not hold. Both indexes look a key up by its
    /// record key in every partition. The simple index resolves a key stored in
    /// several partitions to the copy in the key's own partition, or with no
    /// copy there to a copy in another partition. With no copy at all, it
    /// returns the file group in the key's own partition whose log files delete
    /// the key with an ordering value, as [`RecordLocation::is_deleted`], on a
    /// table that merges by event time. The record index is global
    /// and holds one location per record key, which it returns whatever
    /// partition the key names.
    async fn tag_location(
        &self,
        table: &Table,
        keys: &[HoodieKey],
    ) -> Result<HashMap<HoodieKey, Option<RecordLocation>>>;
}

/// Selected write-path index: RLI when enabled, otherwise SimpleIndex.
#[non_exhaustive]
pub enum TableIndex {
    Record(RecordIndex),
    Simple(SimpleIndex),
}

impl HoodieIndex for TableIndex {
    async fn tag_location(
        &self,
        table: &Table,
        keys: &[HoodieKey],
    ) -> Result<HashMap<HoodieKey, Option<RecordLocation>>> {
        match self {
            Self::Record(index) => index.tag_location(table, keys).await,
            Self::Simple(index) => index.tag_location(table, keys).await,
        }
    }
}

impl TableIndex {
    /// Every stored copy each key names, for a delete that must reach all of
    /// them: in any partition for an empty `partition_path`, otherwise only in
    /// that partition. The record index is global, so it holds at most one per
    /// key.
    pub(crate) async fn stored_copies(
        &self,
        table: &Table,
        keys: &[HoodieKey],
    ) -> Result<HashMap<HoodieKey, Vec<RecordLocation>>> {
        let mut copies: HashMap<HoodieKey, Vec<RecordLocation>> = match self {
            Self::Record(index) => index
                .tag_location(table, keys)
                .await?
                .into_iter()
                .map(|(key, location)| (key, location.into_iter().collect()))
                .collect(),
            Self::Simple(index) => index.stored_copies(table, keys).await?,
        };
        for (key, locations) in &mut copies {
            if !key.partition_path.is_empty() {
                locations.retain(|location| location.partition_path == key.partition_path);
            }
        }
        Ok(copies)
    }
}

impl TableIndex {
    /// [`Self::stored_copies`] grouped by the file group holding each copy.
    pub(crate) async fn stored_copy_groups(
        &self,
        table: &Table,
        keys: &[HoodieKey],
    ) -> Result<Vec<CopyGroup>> {
        if let Self::Record(_) = self {
            return record::stored_copy_groups(table, keys).await;
        }
        let copies = self.stored_copies(table, keys).await?;
        let mut grouper = CopyGrouper::with_capacity(keys.len());
        for (position, key) in keys.iter().enumerate() {
            for location in copies.get(key).into_iter().flatten() {
                grouper.add(
                    &key.record_key,
                    position,
                    &location.partition_path,
                    &location.file_id,
                );
            }
        }
        Ok(grouper.finish())
    }

    /// Run a write's `lookup` in this index and its `plan` of the table's
    /// file slices, which read different metadata partitions, together. A
    /// simple index scans the file slices itself, so its lookup runs after
    /// the plan and reuses what the plan read.
    ///
    /// Boxed: the two futures held together would otherwise sit inline in
    /// every write future, which then outgrows a test thread's stack in a
    /// debug build.
    pub(crate) fn lookup_with_plan<'a, L: Send + 'a, P: Send + 'a>(
        &'a self,
        lookup: impl Future<Output = Result<L>> + Send + 'a,
        plan: impl Future<Output = Result<P>> + Send + 'a,
    ) -> futures::future::BoxFuture<'a, Result<(L, P)>> {
        Box::pin(async move {
            match self {
                Self::Record(_) => futures::try_join!(lookup, plan),
                Self::Simple(_) => {
                    let planned = plan.await?;
                    Ok((lookup.await?, planned))
                }
            }
        })
    }
}

/// Select the write-path index: RLI when enabled, otherwise SimpleIndex.
#[deprecated(
    note = "use `for_table_checked`: a record index the table advertises but has not built \
            answers every key as missing, so its writes would insert duplicates"
)]
pub fn for_table(table: &Table) -> TableIndex {
    if is_record_index_enabled(table) {
        TableIndex::Record(RecordIndex)
    } else {
        TableIndex::Simple(SimpleIndex)
    }
}

/// Like [`for_table`], but also confirms the record index actually has file
/// groups before choosing it — an advertised-but-unpopulated index answers
/// every lookup with "not found", which turns updates into duplicate inserts.
/// Java applies the same two-part check before tagging.
///
/// This is the index the table's writes tag keys with. A writer that routes
/// rows to the write handles itself looks keys up the same way, all keys of a
/// commit in one [`HoodieIndex::tag_location`] call: the simple index reads
/// every latest file slice once per call, and again the log files of a
/// partition with keys it did not find, and the record index reads only the
/// shards the keys hash to.
///
/// # Example
///
/// ```
/// use std::sync::Arc;
///
/// use arrow::array::{ArrayRef, Int64Array, StringArray};
/// use arrow::record_batch::RecordBatch;
/// use hudi_core::index::{HoodieIndex, for_table_checked};
/// use hudi_core::keygen::{partition_path_column, record_key_column};
/// use hudi_core::table::Table;
/// use hudi_core::HoodieKey;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let dir = tempfile::tempdir()?;
/// # let mut table = Table::create(dir.path().to_str().unwrap())
/// #     .with_table_name("events")
/// #     .with_record_key_fields(["id"])
/// #     .create()
/// #     .await?;
/// # table
/// #     .append([RecordBatch::try_from_iter([
/// #         ("id", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
/// #         ("value", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
/// #     ])?])
/// #     .await?;
/// let batch = RecordBatch::try_from_iter([
///     ("id", Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef),
///     ("value", Arc::new(Int64Array::from(vec![2, 3])) as ArrayRef),
/// ])?;
/// let record_keys = record_key_column(&table.hudi_configs, &batch)?;
/// let partition_paths = partition_path_column(&table.hudi_configs, &batch)?;
/// let keys: Vec<HoodieKey> = record_keys
///     .iter()
///     .zip(partition_paths.iter())
///     .map(|(record_key, partition_path)| HoodieKey {
///         record_key: record_key.unwrap_or_default().to_string(),
///         partition_path: partition_path.unwrap_or_default().to_string(),
///     })
///     .collect();
/// let locations = for_table_checked(&table).await.tag_location(&table, &keys).await?;
/// // "a" updates its file group; "b" is an insert.
/// assert!(locations[&keys[0]].is_some());
/// assert!(locations[&keys[1]].is_none());
/// # Ok(())
/// # }
/// ```
pub async fn for_table_checked(table: &Table) -> TableIndex {
    if record::record_index_has_file_groups(table).await {
        TableIndex::Record(RecordIndex)
    } else {
        TableIndex::Simple(SimpleIndex)
    }
}

/// Return whether `index_type` names a non-global Java Hudi index type.
pub(crate) fn is_non_global_index_type(index_type: &str) -> bool {
    matches!(
        index_type.trim().to_ascii_uppercase().as_str(),
        "SIMPLE" | "BLOOM" | "BUCKET" | "RECORD_LEVEL_INDEX"
    )
}

/// Warn when `hoodie.index.type` names a non-global Java Hudi index.
///
/// Tagging in `hudi-rs` is always global and moves an existing record to its
/// new partition on upsert; `hoodie.index.type` only selects whether Parquet
/// base files carry a bloom filter.
pub(crate) fn warn_non_global_index_type(configs: &HudiConfigs) {
    let Some(raw) = configs
        .get_raw("hoodie.index.type")
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return;
    };
    if is_non_global_index_type(raw) {
        log::warn!(
            "hoodie.index.type={raw} is non-global in Java Hudi, but hudi-rs always tags \
             globally and moves updated keys to their new partition"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_non_global_index_type() {
        for non_global in [
            "SIMPLE",
            "simple",
            "BLOOM",
            "BUCKET",
            "RECORD_LEVEL_INDEX",
            " record_level_index ",
        ] {
            assert!(
                is_non_global_index_type(non_global),
                "expected {non_global:?} to be recognized as a non-global index type"
            );
        }

        for global_or_unknown in [
            "",
            "   ",
            "GLOBAL_SIMPLE",
            "GLOBAL_BLOOM",
            "RECORD_INDEX",
            "GLOBAL_RECORD_LEVEL_INDEX",
            "SIMPLE_BUCKET",
            "CONSISTENT_HASHING_BUCKET",
        ] {
            assert!(
                !is_non_global_index_type(global_or_unknown),
                "did not expect {global_or_unknown:?} to be flagged as non-global"
            );
        }
    }

    #[test]
    fn test_copy_grouper_keeps_a_record_key_once_per_group() {
        let mut grouper = CopyGrouper::default();
        grouper.add("a", 0, "p1", "f1");
        grouper.add("b", 1, "p1", "f2");
        // The same record key again, from another requested position.
        grouper.add("a", 2, "p1", "f1");
        // A second copy of `b` in another group is its own delete.
        grouper.add("b", 1, "p2", "f2");
        grouper.add("c", 3, "p1", "f1");
        let group = |partition_path: &str, file_id: &str, positions: Vec<usize>| CopyGroup {
            partition_path: partition_path.to_string(),
            file_id: file_id.to_string(),
            positions,
        };
        assert_eq!(
            grouper.finish(),
            vec![
                group("p1", "f1", vec![0, 3]),
                group("p1", "f2", vec![1]),
                group("p2", "f2", vec![1]),
            ]
        );
    }
}
