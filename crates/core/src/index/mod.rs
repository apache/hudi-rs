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
mod simple;

pub(crate) use record::{
    KeptReads, RecordIndexReads, locate_file_groups, record_index_lookup_concurrency,
};
pub use record::{RecordIndex, is_record_index_enabled};
pub use simple::SimpleIndex;

use std::collections::{HashMap, HashSet};

use crate::Result;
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

/// Location of a record in the latest visible file slice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordLocation {
    pub file_id: String,
    pub instant_time: String,
    pub partition_path: String,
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
    async fn tag_location(
        &self,
        table: &Table,
        keys: &[HoodieKey],
    ) -> Result<HashMap<HoodieKey, Option<RecordLocation>>>;
}

/// Selected write-path index: RLI when enabled, otherwise SimpleIndex.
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
pub async fn for_table_checked(table: &Table) -> TableIndex {
    if record::record_index_has_file_groups(table).await {
        TableIndex::Record(RecordIndex)
    } else {
        TableIndex::Simple(SimpleIndex)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
