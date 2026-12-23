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
//! The completed commits of a table, as [`Table::get_history`](super::Table::get_history) lists them.

use crate::metadata::commit::HoodieCommitMetadata;
use crate::timeline::instant::Instant;

/// One completed commit, deltacommit or replacecommit on the active timeline,
/// with totals over its commit metadata's write stats, as Java's `show_commits`
/// procedure reports them (`ShowCommitsProcedure.scala`, `getCommits`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct HistoryEntry {
    /// The version a read as of this commit uses
    /// ([`ReadOptions::with_as_of_version`](crate::table::ReadOptions::with_as_of_version)),
    /// or `None` when it has none: the table has archived commits, so versions
    /// cannot be counted, or, on timeline layout 1, the commit was requested
    /// after an instant that is still pending.
    pub version: Option<usize>,
    /// When the commit was requested: its instant time.
    pub requested_time: String,
    /// When the commit completed; `None` on timeline layout 1, which records none.
    pub completion_time: Option<String>,
    /// The timeline action: `commit`, `deltacommit` or `replacecommit`.
    pub action: String,
    /// The write operation as recorded, such as `INSERT`, `UPSERT`, `DELETE` or `COMPACT`.
    pub operation_type: Option<String>,
    /// Rows written to data files (`numWrites`).
    pub num_writes: u64,
    /// Rows inserted (`numInserts`).
    pub num_inserts: u64,
    /// Rows updated (`numUpdateWrites`).
    pub num_updates: u64,
    /// Rows deleted (`numDeletes`).
    pub num_deletes: u64,
    /// Files written for new file groups (`prevCommit` of `"null"`).
    pub files_added: u64,
    /// Files written onto existing file groups.
    pub files_updated: u64,
    /// File groups a replacecommit replaced.
    pub file_groups_replaced: u64,
    /// Bytes written (`totalWriteBytes`).
    pub bytes_written: u64,
}

impl HistoryEntry {
    pub(crate) fn new(
        version: Option<usize>,
        instant: &Instant,
        metadata: &HoodieCommitMetadata,
    ) -> Self {
        let mut entry = Self {
            version,
            requested_time: instant.requested_time.clone(),
            completion_time: instant.completion_time.clone(),
            action: instant.action.as_ref().to_string(),
            operation_type: metadata.operation_type.clone(),
            num_writes: 0,
            num_inserts: 0,
            num_updates: 0,
            num_deletes: 0,
            files_added: 0,
            files_updated: 0,
            file_groups_replaced: metadata.iter_replace_file_ids().count() as u64,
            bytes_written: 0,
        };
        let count = |value: Option<i64>| value.map_or(0, |v| v.max(0) as u64);
        for (_, stat) in metadata.iter_write_stats() {
            entry.num_writes += count(stat.num_writes);
            entry.num_inserts += count(stat.num_inserts);
            entry.num_updates += count(stat.num_update_writes);
            entry.num_deletes += count(stat.num_deletes);
            entry.bytes_written += count(stat.total_write_bytes);
            // As Java's `HoodieCommitMetadata.fetchTotalFilesInsert` and
            // `fetchTotalFilesUpdated` count them (HoodieCommitMetadata.java:289-313).
            match stat.prev_commit.as_deref() {
                Some(prev) if prev.eq_ignore_ascii_case("null") => entry.files_added += 1,
                Some(_) => entry.files_updated += 1,
                None => {}
            }
        }
        entry
    }
}
