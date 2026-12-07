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

pub use record::{RecordIndex, is_record_index_enabled};
pub(crate) use record::{locate_file_groups, record_index_lookup_concurrency};
pub use simple::SimpleIndex;

use std::collections::HashMap;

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
