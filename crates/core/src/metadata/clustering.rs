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
//! The clustering plan a pending clustering instant carries: Java's
//! `HoodieClusteringPlan.avsc` and the records it nests, held in the
//! `clusteringPlan` field of `HoodieRequestedReplaceMetadata`.
//!
//! Table version 8 and later write the plan to `<instant>.clustering.requested`;
//! version 6 writes it to `<instant>.replacecommit.requested`, where only the
//! operation type tells a clustering apart from an insert overwrite.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::Result;
use crate::error::CoreError;
use crate::metadata::replace_commit::HoodieRequestedReplaceMetadata;

/// Java `HoodieSliceInfo`: one file slice a clustering group rewrites.
///
/// Paths are as Java writes them: absolute, under the table's base path. A
/// slice without a base file has an empty `data_file_path`, and one without a
/// bootstrap source an empty `bootstrap_file_path`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ClusteringSliceInfo {
    /// The base file, or empty for a slice without one.
    pub data_file_path: Option<String>,
    /// The slice's log files, newest first, as Java's `FileSlice` orders them.
    pub delta_file_paths: Option<Vec<String>>,
    /// The file group id.
    pub file_id: Option<String>,
    /// The partition path relative to the table base, empty when unpartitioned.
    pub partition_path: Option<String>,
    /// The bootstrap source of the base file, or empty.
    pub bootstrap_file_path: Option<String>,
    /// Record version, 1.
    pub version: Option<i32>,
}

/// Java `HoodieClusteringGroup`: file slices of one partition rewritten
/// together into `num_output_file_groups` new file groups.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ClusteringGroup {
    /// The slices to rewrite, all of one partition.
    pub slices: Option<Vec<ClusteringSliceInfo>>,
    /// Java `FileSliceMetricUtils` metrics: IO in MiB, log file count and bytes.
    pub metrics: Option<BTreeMap<String, f64>>,
    /// How many file groups the rewrite writes.
    pub num_output_file_groups: Option<i32>,
    /// Metadata for the execution strategy; none from the default strategy.
    pub extra_metadata: Option<BTreeMap<String, String>>,
    /// Record version, 1.
    pub version: Option<i32>,
}

impl ClusteringGroup {
    /// `(partition path, file id)` of every slice in the group.
    pub fn file_group_ids(&self) -> impl Iterator<Item = (String, String)> + '_ {
        self.slices.iter().flatten().filter_map(|slice| {
            Some((
                slice.partition_path.clone().unwrap_or_default(),
                slice.file_id.clone()?,
            ))
        })
    }
}

/// Java `HoodieClusteringStrategy`: which execution strategy runs the plan,
/// and the parameters the scheduler passes to it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ClusteringStrategy {
    /// The execution strategy class Java instantiates to run the plan.
    pub strategy_class_name: Option<String>,
    /// Parameters for it, such as the sort columns.
    pub strategy_params: Option<BTreeMap<String, String>>,
    /// Record version, 1.
    pub version: Option<i32>,
}

/// Java `HoodieClusteringPlan`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ClusteringPlan {
    /// The groups to rewrite.
    pub input_groups: Option<Vec<ClusteringGroup>>,
    /// How to run the plan.
    pub strategy: Option<ClusteringStrategy>,
    /// Plan metadata; empty from the default strategy.
    pub extra_metadata: Option<BTreeMap<String, String>>,
    /// [`Self::VERSION_1`].
    pub version: Option<i32>,
    /// Whether the rewrite keeps the rows' meta fields; true from every Java
    /// plan strategy.
    pub preserve_hoodie_metadata: Option<bool>,
    /// Partitions of the scheduling window this plan left out, which the next
    /// incremental schedule picks up. Absent when incremental table services
    /// are off.
    pub missing_schedule_partitions: Option<Vec<String>>,
}

impl ClusteringPlan {
    /// Java `ClusteringPlanStrategy.CLUSTERING_PLAN_VERSION_1`, the version
    /// every Java plan strategy writes.
    pub const VERSION_1: i32 = 1;

    /// `(partition path, file id)` of every file group the plan rewrites.
    pub fn file_group_ids(&self) -> impl Iterator<Item = (String, String)> + '_ {
        self.input_groups
            .iter()
            .flatten()
            .flat_map(ClusteringGroup::file_group_ids)
    }

    /// `(partition path, file id)` of every file slice the plan reads, refused
    /// when the plan has no input groups, a group has no slices, or a slice
    /// does not name both. Java reads both lists without a null check
    /// (`ClusteringUtils#getFileGroupsFromClusteringPlan`), so such a plan is
    /// one whose coverage cannot be told; every reader that excludes or
    /// refuses planned file groups uses this rather than
    /// [`Self::file_group_ids`].
    pub fn planned_file_groups(&self) -> Result<Vec<(String, String)>> {
        let missing =
            |what: &str| CoreError::CommitMetadata(format!("a clustering plan has no {what}"));
        let mut groups = Vec::new();
        for group in self
            .input_groups
            .as_ref()
            .ok_or_else(|| missing("input groups"))?
        {
            for slice in group
                .slices
                .as_ref()
                .ok_or_else(|| missing("slices in an input group"))?
            {
                match (&slice.partition_path, &slice.file_id) {
                    (Some(partition), Some(file_id)) => {
                        groups.push((partition.clone(), file_id.clone()))
                    }
                    _ => {
                        return Err(CoreError::CommitMetadata(
                            "a clustering plan slice names no partition path or file id"
                                .to_string(),
                        ));
                    }
                }
            }
        }
        Ok(groups)
    }

    /// The requested-instant content that carries this plan, as Java's
    /// `ClusteringPlanActionExecutor` builds it.
    pub fn into_requested_replace_metadata(self) -> HoodieRequestedReplaceMetadata {
        HoodieRequestedReplaceMetadata {
            operation_type: Some(HoodieRequestedReplaceMetadata::CLUSTER_OPERATION.to_string()),
            clustering_plan: Some(self),
            extra_metadata: Some(Default::default()),
            version: Some(1),
        }
    }

    /// Serialize as the Avro content of a requested clustering instant.
    pub fn to_requested_avro_bytes(&self) -> Result<Vec<u8>> {
        self.clone()
            .into_requested_replace_metadata()
            .to_avro_bytes()
    }

    /// The plan in a requested clustering or replacecommit instant's content,
    /// or `None` when the content is not a clustering: an empty file, or an
    /// insert overwrite's requested metadata.
    pub fn from_requested_avro_bytes(bytes: &[u8]) -> Result<Option<Self>> {
        if bytes.is_empty() {
            return Ok(None);
        }
        let metadata = HoodieRequestedReplaceMetadata::from_avro_bytes(bytes)?;
        Ok(if metadata.is_clustering() {
            metadata.clustering_plan
        } else {
            None
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_plan() -> ClusteringPlan {
        ClusteringPlan {
            input_groups: Some(vec![ClusteringGroup {
                slices: Some(vec![
                    ClusteringSliceInfo {
                        data_file_path: Some("/t/sf/f1-0_0-1-1_001.parquet".to_string()),
                        delta_file_paths: Some(vec![
                            "/t/sf/.f1-0_003.log.1_0-1-1".to_string(),
                            "/t/sf/.f1-0_002.log.1_0-1-1".to_string(),
                        ]),
                        file_id: Some("f1-0".to_string()),
                        partition_path: Some("sf".to_string()),
                        bootstrap_file_path: Some(String::new()),
                        version: Some(1),
                    },
                    ClusteringSliceInfo {
                        data_file_path: Some(String::new()),
                        delta_file_paths: Some(vec![]),
                        file_id: Some("f2-0".to_string()),
                        partition_path: Some("sf".to_string()),
                        bootstrap_file_path: Some(String::new()),
                        version: Some(1),
                    },
                ]),
                metrics: Some(BTreeMap::from([
                    ("TOTAL_LOG_FILES".to_string(), 2.0),
                    ("TOTAL_IO_MB".to_string(), 0.0),
                ])),
                num_output_file_groups: Some(3),
                extra_metadata: None,
                version: Some(1),
            }]),
            strategy: Some(ClusteringStrategy {
                strategy_class_name: Some("org.example.Strategy".to_string()),
                strategy_params: Some(BTreeMap::from([(
                    "hoodie.clustering.plan.strategy.sort.columns".to_string(),
                    "rider".to_string(),
                )])),
                version: Some(1),
            }),
            extra_metadata: Some(BTreeMap::new()),
            version: Some(ClusteringPlan::VERSION_1),
            preserve_hoodie_metadata: Some(true),
            missing_schedule_partitions: Some(vec!["nyc".to_string()]),
        }
    }

    /// Every field a plan strategy writes survives the Java schema, including
    /// the double-valued metrics and the nested unions.
    #[test]
    fn test_clustering_plan_round_trips_through_requested_metadata() {
        let plan = sample_plan();
        let bytes = plan.to_requested_avro_bytes().unwrap();
        assert_eq!(&bytes[..4], b"Obj\x01");
        let metadata = HoodieRequestedReplaceMetadata::from_avro_bytes(&bytes).unwrap();
        assert_eq!(metadata.operation_type.as_deref(), Some("CLUSTER"));
        assert_eq!(metadata.version, Some(1));
        assert_eq!(metadata.clustering_plan.as_ref(), Some(&plan));
        assert_eq!(
            ClusteringPlan::from_requested_avro_bytes(&bytes).unwrap(),
            Some(plan.clone())
        );
        assert_eq!(
            plan.file_group_ids().collect::<Vec<_>>(),
            vec![
                ("sf".to_string(), "f1-0".to_string()),
                ("sf".to_string(), "f2-0".to_string())
            ]
        );
    }

    /// An insert overwrite's requested metadata and an empty requested file
    /// are not clusterings.
    #[test]
    fn test_requested_content_without_a_clustering_has_no_plan() {
        let overwrite = HoodieRequestedReplaceMetadata::for_operation("insert_overwrite")
            .to_avro_bytes()
            .unwrap();
        assert_eq!(
            ClusteringPlan::from_requested_avro_bytes(&overwrite).unwrap(),
            None
        );
        assert_eq!(
            ClusteringPlan::from_requested_avro_bytes(&[]).unwrap(),
            None
        );
        assert!(ClusteringPlan::from_requested_avro_bytes(b"not avro").is_err());
    }
}
