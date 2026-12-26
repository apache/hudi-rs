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
//! The plans are those of the timeline a write listed when it started. A
//! clustering another writer schedules while the write runs is not seen.

use std::collections::HashMap;

use crate::Result;
use crate::error::CoreError;
use crate::metadata::replace_commit::HoodieRequestedReplaceMetadata;
use crate::table::Table;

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
        let mut planned = HashMap::new();
        let timeline_dir = crate::write::append::timeline_dir(table);
        for instant in &table.timeline.listed.pending_clusterings {
            let path = format!("{timeline_dir}/{instant}.clustering.requested");
            let groups = async {
                let bytes = table.file_system_view.storage.get_file_data(&path).await?;
                HoodieRequestedReplaceMetadata::from_avro_bytes(&bytes)?.clustering_file_groups()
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
