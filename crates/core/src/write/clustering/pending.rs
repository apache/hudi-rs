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

//! The file groups that pending clustering plans read. Java refuses a write
//! that updates, deletes from or replaces one of them
//! (`SparkRejectUpdateStrategy`, the default `hoodie.clustering.updates.strategy`),
//! sends new inserts elsewhere (`UpsertPartitioner#filterSmallFilesInClustering`)
//! and leaves them out of compaction plans (`BaseHoodieCompactionPlanGenerator`):
//! the clustering rewrites each group from the file slice its plan names, so
//! anything written to the group after the plan would be dropped.
//!
//! A write checks the plans of the timeline it listed when it started, and
//! again under the completion lock when this process scheduled, started or
//! completed a clustering since, whichever process stored its plan: then it is
//! also refused for a group a replacecommit completed since retired. A write
//! that completes after another process stored a plan but before this process
//! starts running it is not re-checked, and the run then drops its update. A plan
//! another process stores and runs while the write runs is not seen. Both are
//! as in Java, whose single-writer commit runs no conflict check and
//! whose `SparkRejectUpdateStrategy` checks only when the write starts;
//! catching it takes a multi-writer concurrency mode, not yet implemented.

use std::collections::HashMap;

use crate::Result;
use crate::error::CoreError;
use crate::metadata::replace_commit::HoodieRequestedReplaceMetadata;
use crate::table::Table;
use crate::timeline::instant::Action;

/// File groups in pending clustering, by (partition path, file id), with the
/// clustering instant that plans each.
#[derive(Debug, Default)]
pub(crate) struct PendingClustering {
    planned: HashMap<(String, String), String>,
}

impl PendingClustering {
    /// Read the plans of the clusterings pending in the table's last listing.
    /// Free when none is pending; otherwise one read per plan. A plan that
    /// cannot be read refuses the write, which cannot tell what it covers.
    pub(crate) async fn of_listed(table: &Table) -> Result<Self> {
        Self::read(table, &table.timeline.listed.pending_clusterings).await
    }

    /// [`Self::of_listed`] for the clusterings pending in `files`, a listing
    /// of the timeline directory taken now, such as under the table lock.
    pub(crate) async fn of_timeline_files(
        table: &Table,
        files: &[crate::storage::file_metadata::FileMetadata],
    ) -> Result<Self> {
        let instants: Vec<String> = crate::write::rollback::timeline_listing(files)
            .pending
            .into_iter()
            .filter(|pending| pending.action == Action::Clustering.as_ref())
            .map(|pending| pending.timestamp)
            .collect();
        Self::read(table, &instants).await
    }

    async fn read(table: &Table, instants: &[String]) -> Result<Self> {
        let mut planned = HashMap::new();
        let timeline_dir = crate::write::append::timeline_dir(table);
        for instant in instants {
            let path = format!("{timeline_dir}/{instant}.clustering.requested");
            // As Java's `ClusteringUtils#getClusteringPlan` reads it: an empty
            // requested file, or one of another operation type, holds no plan.
            let groups = async {
                let bytes = table.file_system_view.storage.get_file_data(&path).await?;
                if bytes.is_empty() {
                    return Ok(Vec::new());
                }
                let metadata = HoodieRequestedReplaceMetadata::from_avro_bytes(&bytes)?;
                if !metadata.is_clustering() {
                    return Ok(Vec::new());
                }
                metadata.clustering_file_groups()
            }
            .await
            .map_err(|e| {
                CoreError::Write(format!(
                    "cannot read the plan of pending clustering {instant}, so the write cannot \
                     tell which file groups it covers: {e}"
                ))
            })?;
            for group in groups {
                planned.entry(group).or_insert_with(|| instant.clone());
            }
        }
        Ok(Self { planned })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.planned.is_empty()
    }

    /// The clustering instant whose plan reads the file group, if any.
    pub(crate) fn instant_of(&self, partition: &str, file_id: &str) -> Option<&str> {
        if self.planned.is_empty() {
            return None;
        }
        self.planned
            .get(&(partition.to_string(), file_id.to_string()))
            .map(String::as_str)
    }

    /// Refuse `operation` if it would write to or replace any of `groups`,
    /// given as (partition path, file id).
    pub(crate) fn ensure_untouched<'a>(
        &self,
        operation: &str,
        groups: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<()> {
        let mut refused: Vec<(&str, &str, &str)> = groups
            .into_iter()
            .filter_map(|(partition, file_id)| {
                self.instant_of(partition, file_id)
                    .map(|instant| (partition, file_id, instant))
            })
            .collect();
        refused.sort_unstable();
        match refused.first() {
            Some(&(partition, file_id, instant)) => {
                Err(refusal(operation, partition, file_id, instant))
            }
            None => Ok(()),
        }
    }
}

/// The error for a write into a file group in pending clustering.
pub(crate) fn refusal(operation: &str, partition: &str, file_id: &str, instant: &str) -> CoreError {
    CoreError::Write(format!(
        "{operation} refused: file group {file_id} in partition '{partition}' is in pending \
         clustering {instant}, which would drop this write when it runs; run or cancel that \
         clustering, then retry"
    ))
}
